//! Owned PostgreSQL-oriented cost approximation. No claim of PG cost parity/timing.
use crate::postgres_import::PgSettings;
use serde::{Deserialize, Serialize};

const PAGE_BYTES: f64 = 8192.0;
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct PathCost {
    pub startup: f64,
    pub total: f64,
    pub io: f64,
    pub cpu: f64,
}
impl PathCost {
    pub fn new(startup: f64, io: f64, cpu: f64) -> Self {
        Self {
            startup,
            total: io + cpu,
            io,
            cpu,
        }
    }
    pub fn score(self, rows: f64, limit: Option<f64>) -> f64 {
        let fraction = limit
            .map(|limit| (limit / rows.max(1.0)).clamp(0.0, 1.0))
            .unwrap_or(1.0);
        self.startup + (self.total - self.startup).max(0.0) * fraction
    }
    pub fn dominates(self, other: Self) -> bool {
        self.startup <= other.startup && self.total <= other.total
    }
}
#[derive(Debug, Clone, Copy)]
pub struct RelationWork {
    pub rows: f64,
    pub pages: f64,
    pub all_visible: f64,
}
pub fn sequential(table: RelationWork, quals: usize, settings: &PgSettings) -> PathCost {
    let io = table.pages * settings.seq_page_cost;
    let cpu = table.rows * (settings.cpu_tuple_cost + quals as f64 * settings.cpu_operator_cost);
    PathCost::new(0.0, io, cpu)
}
/// Inputs distinguish index tuples traversed from returned tuples. Full-table row
/// counts are estimates; correlation is physical order, not a multicolumn statistic.
pub fn index(
    table: RelationWork,
    index_pages: f64,
    tuples: f64,
    correlation: f64,
    covering: bool,
    quals: usize,
    settings: &PgSettings,
) -> PathCost {
    let index_pages = index_pages.max(1.0);
    let levels = (index_pages.log(128.0).ceil() + 1.0).max(1.0);
    let touched = (index_pages * (tuples / table.rows.max(1.0)))
        .ceil()
        .clamp(1.0, index_pages);
    let random_heap = if table.pages > 0.0 {
        table.pages * (1.0 - (-tuples / table.pages).exp())
    } else {
        0.0
    };
    let sequential_heap = (table.pages * (tuples / table.rows.max(1.0)))
        .ceil()
        .min(table.pages);
    let clustered = correlation.abs().clamp(0.0, 1.0).powi(2);
    let heap_pages = random_heap * (1.0 - clustered) + sequential_heap * clustered;
    let heap_fraction = if covering {
        1.0 - table.all_visible.clamp(0.0, 1.0)
    } else {
        1.0
    };
    let cache_fraction = (settings.effective_cache_bytes as f64
        / ((table.pages + index_pages) * PAGE_BYTES).max(PAGE_BYTES))
    .clamp(0.0, 1.0);
    // Cached random distinct-page access is not cheaper than sequential access;
    // otherwise full uncorrrelated index walks spuriously beat sequential scans.
    let cached_random = settings.random_page_cost * (1.0 - cache_fraction)
        + settings.seq_page_cost * cache_fraction;
    let descent_cpu = table.rows.max(2.0).log2() * settings.cpu_operator_cost;
    let descent_io = levels * cached_random;
    let startup = descent_io + descent_cpu;
    let io = descent_io
        + touched * cached_random
        + heap_pages
            * heap_fraction
            * (cached_random * (1.0 - clustered) + settings.seq_page_cost * clustered);
    let cpu = descent_cpu
        + tuples
            * (settings.cpu_index_tuple_cost
                + settings.cpu_tuple_cost * heap_fraction
                + quals as f64 * settings.cpu_operator_cost);
    PathCost::new(startup, io, cpu)
}
#[derive(Clone, Copy)]
pub struct JoinWork {
    pub outer_rows: f64,
    pub inner_rows: f64,
    pub outer_width: f64,
    pub inner_width: f64,
    pub output_rows: f64,
    pub keys: usize,
}
pub fn hash(outer: PathCost, inner: PathCost, work: JoinWork, settings: &PgSettings) -> PathCost {
    let JoinWork {
        outer_rows,
        inner_rows,
        outer_width,
        inner_width,
        output_rows,
        keys,
    } = work;
    let bytes = inner_rows * (inner_width + 32.0);
    let memory = settings.work_mem_bytes.max(1) as f64;
    let batches = (bytes / memory).ceil().max(1.0);
    // Grace-hash spill approximation: write/read participating pages once per
    // partitioning level. No parallel/multibatch executor parity is claimed.
    let spill = if batches > 1.0 {
        2.0 * ((bytes + outer_rows * (outer_width + 16.0)) / PAGE_BYTES)
            * batches.log2().ceil()
            * settings.seq_page_cost
    } else {
        0.0
    };
    let cpu = outer.cpu
        + inner.cpu
        + (outer_rows + inner_rows)
            * (settings.cpu_tuple_cost + keys.max(1) as f64 * settings.cpu_operator_cost)
        + output_rows * settings.cpu_operator_cost;
    let startup = inner.total + inner_rows * settings.cpu_operator_cost * keys.max(1) as f64;
    PathCost::new(startup, outer.io + inner.io + spill, cpu)
}
pub fn nested_loop(
    outer: PathCost,
    inner: PathCost,
    work: JoinWork,
    parameterized: bool,
    distinct_probes: f64,
    settings: &PgSettings,
) -> PathCost {
    let JoinWork {
        outer_rows,
        inner_rows,
        inner_width,
        output_rows,
        ..
    } = work;
    let loops = outer_rows.max(0.0);
    if loops == 0.0 {
        return outer;
    }
    let (io, cpu) = if parameterized {
        let unique = distinct_probes.clamp(0.0, loops);
        let reusable = if loops > 0.0 {
            (loops - unique) / loops
        } else {
            0.0
        };
        // Repeated probes reuse buffers, not tuple/index comparison CPU.
        (
            outer.io + inner.io * loops * (1.0 - 0.75 * reusable),
            outer.cpu + inner.cpu * loops + output_rows * settings.cpu_operator_cost,
        )
    } else {
        // The unparameterized inner may be materialized; charge spill/rescan I/O
        // when its estimated output cannot fit work_mem.
        let spill = if inner_rows * (inner_width + 16.0) > settings.work_mem_bytes as f64 {
            inner.io * loops
        } else {
            inner.io
        };
        (
            outer.io + spill,
            outer.cpu + inner.cpu + loops * inner_rows * settings.cpu_operator_cost,
        )
    };
    // Fractional cardinalities represent expected invocations. Do not charge an
    // unconditional inner startup beyond the complete expected cost.
    PathCost::new(
        (outer.startup + inner.startup * loops.min(1.0)).min(io + cpu),
        io,
        cpu,
    )
}
pub fn sort(input: PathCost, rows: f64, width: f64, settings: &PgSettings) -> PathCost {
    let bytes = rows * width;
    let cpu = rows * rows.max(2.0).log2() * settings.cpu_operator_cost;
    let spill = if bytes > settings.work_mem_bytes.max(1) as f64 {
        2.0 * bytes / PAGE_BYTES * settings.seq_page_cost
    } else {
        0.0
    };
    let total = input.total + cpu + spill;
    PathCost {
        startup: total,
        total,
        io: input.io + spill,
        cpu: input.cpu + cpu,
    }
}
