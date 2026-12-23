use super::super::{equalities, probe::ProbeInput};
use super::{PostgresCostModel, repeat};
use crate::physical::{
    BTreeScan, Cost, CostContext, CostError, CostResult, ExecutionCost, ScanMethod,
};
use crate::{BinaryOp, Execution, Expr, ExprData, Join, OperatorData, QueryContext, Scan};

/// The scan uses base columns, but the join still names the renamed occurrence.
pub(super) fn exact_join_bound(query: &QueryContext, join: &Join) -> Option<Expr> {
    let input = ProbeInput::new(query, join.inner)?;
    let bound = exact_bound(input.scan.get(query))?;
    if input.wrappers.is_empty() {
        return Some(bound);
    }
    let ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    } = *bound.get(query)
    else {
        return None;
    };
    if !matches!(
        (left.get(query), right.get(query)),
        (ExprData::ColumnRef(_), ExprData::ColumnRef(_))
    ) {
        return None;
    }
    equalities(query, join.on).find_map(|(clause, l, r)| {
        if clause == bound {
            return Some(clause);
        }
        let (_, value, column) = input.binding(query, l, r)?;
        let key = ExprData::ColumnRef(column);
        ((value == right && *left.get(query) == key) || (value == left && *right.get(query) == key))
            .then_some(clause)
    })
}

/// Exact bound clauses have already paid the index operator charge.
pub(super) fn exact_bound(input: &OperatorData) -> Option<Expr> {
    let OperatorData::Scan(Scan {
        execution:
            Execution::Physical {
                method: ScanMethod::BTree(path),
                ..
            },
        ..
    }) = input
    else {
        return None;
    };
    path.bounds
        .first()
        .filter(|bound| !bound.recheck)
        .map(|bound| bound.predicate)
}

/// Mackert and Lohman, `index_pages_fetched`, for one page per unique probe.
fn fetched(probes: f64, pages: f64, cache_share: f64) -> f64 {
    let cache = (cache_share * pages).ceil().max(1.0);
    let uniform = 2.0 * pages * probes / (2.0 * pages + probes);
    if pages <= cache {
        return uniform.ceil().min(pages);
    }
    let limit = 2.0 * pages * cache / (2.0 * pages - cache);
    if probes <= limit {
        uniform.ceil()
    } else {
        (cache + (probes - limit) * (pages - cache) / pages).ceil()
    }
}

impl PostgresCostModel<'_> {
    /// `btcostestimate` and `cost_index` for a non-covering unique equality
    /// lookup. One row touches one leaf and one heap page before cache reuse.
    pub(super) fn point_probe(
        &self,
        scan: &Scan,
        path: &BTreeScan,
        context: &CostContext<'_>,
    ) -> CostResult<ExecutionCost> {
        let ([key], [bound]) = (path.index.keys.as_slice(), path.bounds.as_slice()) else {
            return Err(CostError::Unsupported(
                "expected one B-tree key and one bound".into(),
            ));
        };
        if path.index_only || path.parallel_aware || bound.key != 0 || key.collation.is_some() {
            return Err(CostError::Unsupported(
                "only serial non-covering B-tree probes are modeled".into(),
            ));
        }
        let query = context.query;
        let (
            ExprData::ColumnRef(column),
            ExprData::Binary {
                op: BinaryOp::Eq,
                left,
                right,
            },
        ) = (key.order.expr.get(query), bound.predicate.get(query))
        else {
            return Err(CostError::Unsupported("expected a B-tree equality".into()));
        };
        let value = if left.get(query) == key.order.expr.get(query) {
            right
        } else if right.get(query) == key.order.expr.get(query) {
            left
        } else {
            return Err(CostError::InvalidContext(
                "B-tree bound does not constrain its key".into(),
            ));
        };
        match value.get(query) {
            ExprData::Literal(_) => (),
            ExprData::ColumnRef(other) if !scan.columns.contains(other) => (),
            _ => {
                return Err(CostError::Unsupported(
                    "computed or local B-tree probe key".into(),
                ));
            }
        }
        let pg = self.metadata;
        let heap = self.relation(scan)?;
        let index = pg
            .unique_btrees
            .get(&scan.table)
            .and_then(|by_name| by_name.get(&path.index.name))
            .ok_or_else(|| CostError::Unsupported("missing unique B-tree metadata".into()))?;
        if !scan.columns.contains(column)
            || column.get(query).name != index.column
            || index.pages < 1.0
            || heap.pages < 1.0
            || index.rows < 1.0
        {
            return Err(CostError::InvalidContext(
                "invalid B-tree key or size".into(),
            ));
        }
        use super::super::PgTreeHeight::{Estimated, Measured};
        let (Measured(height) | Estimated(height)) = self.probe_height(index).ok_or_else(|| {
            CostError::InvalidContext("B-tree height is not in the catalog export".into())
        })?;
        let startup =
            (index.rows.log2().ceil() + (f64::from(height) + 1.0) * 50.0) * pg.cpu_operator_cost;
        let loops = context.expected_loops;
        let pages = if loops > 1.0 {
            let total = pg
                .total_table_pages
                .filter(|pages| *pages >= heap.pages)
                .ok_or_else(|| {
                    CostError::InvalidContext("repeated probes need total query heap pages".into())
                })?;
            let share = pg.effective_cache_bytes as f64
                / pg.block_size_bytes as f64
                / (total + index.pages);
            (fetched(loops, index.pages, share) + fetched(loops, heap.pages, share)) / loops
        } else {
            2.0
        };
        Ok(repeat(Cost {
            startup,
            total: startup
                + pages * pg.random_page_cost
                + pg.cpu_index_tuple_cost
                + pg.cpu_operator_cost
                + pg.cpu_tuple_cost,
        }))
    }
}
