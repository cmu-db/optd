use crate::TableRef;
use crate::physical::{CostError, CostResult};
use std::{collections::BTreeMap, num::NonZeroUsize};

/// Whole-table estimates before filters or division among workers.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PgRelationStats {
    pub pages: f64,
    pub rows: f64,
}

/// Storage inputs for a valid, single-column, unique B-tree. PostgreSQL's
/// tree height excludes the leaf level. A catalog-only export lacks this value.
#[derive(Debug, Clone, PartialEq)]
pub struct PgUniqueBTree {
    pub column: String,
    pub pages: f64,
    pub rows: f64,
    /// `None` means unknown. A leaf-only tree has height `Some(0)`.
    pub tree_height: Option<u32>,
}

/// Source of a probe's descent cost. Estimates never replace catalog data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgTreeHeight {
    Measured(u32),
    Estimated(u32),
}

/// Evidence about a single base column used as an inner hash key.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PgHashKeyStats {
    /// An enforced single-column key, not an inferred distinct count.
    Unique,
    /// Largest non-null value frequency as a fraction of all base rows.
    MostCommon(f64),
    /// ANALYZE supplied a histogram but no MCV list. Not a uniqueness proof.
    HistogramOnly,
}

/// Planner inputs for a PostgreSQL 19 snapshot. Defaults are server defaults,
/// with no relations. Scans require an explicit entry for their table.
#[derive(Debug, Clone)]
pub struct PgPlanningMetadata {
    pub relations: BTreeMap<TableRef, PgRelationStats>,
    /// Optional PG19 skew evidence by table and stored column name.
    pub hash_keys: BTreeMap<TableRef, BTreeMap<String, PgHashKeyStats>>,
    pub unique_btrees: BTreeMap<TableRef, BTreeMap<String, PgUniqueBTree>>,
    /// Sum of heap pages for this query's range table, not the whole catalog.
    /// Needed to prorate cache capacity across repeated probes.
    pub total_table_pages: Option<f64>,
    /// At least one block, in whole blocks.
    pub effective_cache_bytes: u64,
    pub cpu_index_tuple_cost: f64,
    pub seq_page_cost: f64,
    pub random_page_cost: f64,
    pub cpu_tuple_cost: f64,
    pub cpu_operator_cost: f64,
    /// At least 64 KiB, in whole KiB.
    pub work_mem_bytes: u64,
    /// Multiplier for each hash operation's memory budget (1 to 1000).
    pub hash_mem_multiplier: f64,
    /// Power of two between 1 KiB and 32 KiB inclusive.
    pub block_size_bytes: u64,
    /// Background workers, excluding the leader. Zero disables parallel plans.
    pub max_parallel_workers_per_gather: usize,
    pub parallel_leader_participation: bool,
    pub parallel_setup_cost: f64,
    pub parallel_tuple_cost: f64,
}

impl Default for PgPlanningMetadata {
    fn default() -> Self {
        Self {
            relations: BTreeMap::new(),
            hash_keys: BTreeMap::new(),
            unique_btrees: BTreeMap::new(),
            total_table_pages: None,
            effective_cache_bytes: 4 * 1024 * 1024 * 1024,
            cpu_index_tuple_cost: 0.005,
            seq_page_cost: 1.0,
            random_page_cost: 4.0,
            cpu_tuple_cost: 0.01,
            cpu_operator_cost: 0.0025,
            work_mem_bytes: 4 * 1024 * 1024,
            hash_mem_multiplier: 2.0,
            block_size_bytes: 8192,
            max_parallel_workers_per_gather: 2,
            parallel_leader_participation: true,
            parallel_setup_cost: 1000.0,
            parallel_tuple_cost: 0.1,
        }
    }
}

impl PgUniqueBTree {
    pub(super) fn estimated_height(&self, block_size_bytes: u64) -> Option<u32> {
        if !self.rows.is_finite()
            || self.rows < 1.0
            || !(2.0..=f64::from(u32::MAX)).contains(&self.pages)
            || self.pages.fract() != 0.0
        {
            return None;
        }
        // Approximate internal fanout at 70% occupancy: 40 bytes of page
        // overhead and 20 per pivot (tuple header, aligned key, line pointer).
        let fanout = (block_size_bytes - 40) * 7 / (10 * 20);
        let mut capacity = 1;
        let mut height = 0;
        // Exclude the metapage. Each additional level adds a new root over
        // fanout subtrees of the previous capacity.
        while capacity < self.pages as u64 - 1 {
            capacity = 1 + fanout * capacity;
            height += 1;
        }
        Some(height)
    }
}

impl PgPlanningMetadata {
    pub(super) fn validate(&self) -> CostResult<()> {
        let costs = [
            self.cpu_index_tuple_cost,
            self.seq_page_cost,
            self.random_page_cost,
            self.cpu_tuple_cost,
            self.cpu_operator_cost,
            self.parallel_setup_cost,
            self.parallel_tuple_cost,
        ];
        if costs.iter().any(|v| !v.is_finite() || *v < 0.0) {
            return Err(CostError::InvalidContext(
                "invalid PostgreSQL unit cost".into(),
            ));
        }
        if !(1.0..=1000.0).contains(&self.hash_mem_multiplier)
            || !(64..=i32::MAX as u64).contains(&(self.work_mem_bytes / 1024))
            || !self.work_mem_bytes.is_multiple_of(1024)
            || !self.block_size_bytes.is_power_of_two()
            || !(1024..=32768).contains(&self.block_size_bytes)
            || !self
                .effective_cache_bytes
                .is_multiple_of(self.block_size_bytes)
            || !(1..=i32::MAX as u64)
                .contains(&(self.effective_cache_bytes / self.block_size_bytes))
            || self.max_parallel_workers_per_gather > 1024
        {
            return Err(CostError::InvalidContext(
                "invalid PostgreSQL memory or worker settings".into(),
            ));
        }
        if self
            .hash_keys
            .values()
            .flat_map(|keys| keys.values())
            .any(|stats| matches!(stats, PgHashKeyStats::MostCommon(f) if !(*f > 0.0 && *f <= 1.0)))
        {
            return Err(CostError::InvalidContext(
                "invalid PostgreSQL MCV frequency".into(),
            ));
        }
        let valid_size = |v: f64| v.is_finite() && v >= 0.0;
        if self
            .total_table_pages
            .is_some_and(|pages| !valid_size(pages))
            || self
                .relations
                .values()
                .any(|r| !valid_size(r.pages) || !valid_size(r.rows))
            || self
                .unique_btrees
                .values()
                .flat_map(|indexes| indexes.values())
                .any(|i| !valid_size(i.pages) || !valid_size(i.rows))
        {
            return Err(CostError::InvalidContext(
                "invalid PostgreSQL relation or index size".into(),
            ));
        }
        Ok(())
    }

    /// PostgreSQL's `get_parallel_divisor` discounts the leader's CPU share
    /// as it spends more time collecting tuples from background workers.
    pub fn parallel_divisor(&self, workers: NonZeroUsize) -> f64 {
        let workers = workers.get() as f64;
        if self.parallel_leader_participation {
            workers + (1.0 - 0.3 * workers).max(0.0)
        } else {
            workers
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn height_estimation_requires_whole_pages_and_preserves_measurements() {
        use PgTreeHeight::{Estimated, Measured};
        let pg = PgPlanningMetadata::default();
        let model = super::super::PostgresCostModel::new(&pg).unwrap();
        let mut index = PgUniqueBTree {
            column: "id".into(),
            pages: 16.0,
            rows: 1024.0,
            tree_height: None,
        };
        assert_eq!(model.probe_height(&index), None);
        let model = model.with_estimated_heights();
        for (pages, expected) in [
            (1.0, None),
            (1.5, None),
            (2.0, Some(Estimated(0))),
            (2.5, None),
            (287.0, Some(Estimated(1))),
            (288.0, Some(Estimated(2))),
            (f64::INFINITY, None),
        ] {
            index.pages = pages;
            assert_eq!(model.probe_height(&index), expected);
        }
        index.pages = 16.0;
        index.rows = 0.0;
        assert_eq!(model.probe_height(&index), None);
        index.rows = 1024.0;
        for height in [0, 3] {
            index.tree_height = Some(height);
            assert_eq!(model.probe_height(&index), Some(Measured(height)));
        }
    }

    #[test]
    fn leader_contribution_disappears_at_four_workers() {
        let mut settings = PgPlanningMetadata::default();
        let two = NonZeroUsize::new(2).unwrap();
        assert_eq!(settings.parallel_divisor(two), 2.4);
        assert_eq!(
            settings.parallel_divisor(NonZeroUsize::new(4).unwrap()),
            4.0
        );
        settings.parallel_leader_participation = false;
        assert_eq!(settings.parallel_divisor(two), 2.0);
        assert_eq!(settings.parallel_divisor(NonZeroUsize::MIN), 1.0);
    }
}
