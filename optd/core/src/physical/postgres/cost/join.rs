use super::super::{PgHashKeyStats, probe::ProbeInput};
use super::{PostgresCostModel, QualCost, clamp_rows, partial, repeat, upper::aligned};
use crate::physical::{
    Cost, CostContext, CostError, CostResult, ExecutionCost, HashBuild, InputEstimate, JoinMethod,
};
use crate::{
    CardinalityProfile, EstimateSource, Execution, Expr, ExprData, Join, JoinType, Operator,
    OperatorData, QueryContext,
};

impl PostgresCostModel<'_> {
    fn hash_frequency(
        &self,
        query: &QueryContext,
        inner: Operator,
        key: Expr,
        rows: f64,
    ) -> Option<f64> {
        let input = ProbeInput::new(query, inner)?;
        let column = input.resolve(query, key)?;
        let OperatorData::Scan(scan) = input.scan.get(query) else {
            unreachable!()
        };
        let name = &column.get(query).name;
        let pg = self.metadata;
        if pg
            .unique_btrees
            .get(&scan.table)
            .is_some_and(|indexes| indexes.values().any(|i| i.column == *name))
        {
            return Some(1.0 / rows.max(1.0));
        }
        match *pg.hash_keys.get(&scan.table)?.get(name)? {
            PgHashKeyStats::Unique => Some(1.0 / rows.max(1.0)),
            PgHashKeyStats::MostCommon(frequency) => Some(frequency),
            PgHashKeyStats::HistogramOnly => {
                let base_rows = pg.relations.get(&scan.table)?.rows;
                (base_rows > 0.0).then(|| 1.0 / base_rows.max(1.0))
            }
        }
    }

    /// Normal inner joins only. PostgreSQL's early-stop paths require separate
    /// semi/anti match estimates, which are not derivable from output rows.
    pub(super) fn join_cost(
        &self,
        join: &Join,
        inputs: &[InputEstimate<'_>],
        output: &CardinalityProfile,
        context: &CostContext<'_>,
    ) -> CostResult<ExecutionCost> {
        let Execution::Physical { method, .. } = &join.execution else {
            return Err(CostError::LogicalOperator);
        };
        if join.join_type != JoinType::Inner {
            return Err(CostError::Unsupported(
                "only inner joins are modeled".into(),
            ));
        }
        let pg = self.metadata;
        let query = context.query;
        let (outer, inner) = (inputs[0], inputs[1]);
        let shared = matches!(
            method,
            JoinMethod::Hash {
                build: HashBuild::Shared,
                ..
            }
        );
        if partial(join.inner.get(query), query) != shared
            || (shared && !partial(join.outer.get(query), query))
        {
            return Err(CostError::InvalidContext(
                "join method disagrees with input delivery".into(),
            ));
        }
        match method {
            JoinMethod::NestedLoop => {
                let qual = QualCost::predicate(
                    query,
                    join.on,
                    pg.cpu_operator_cost,
                    super::index::exact_join_bound(query, join),
                )?;
                let probes = outer.rows.max(1.0);
                let pairs = probes * inner.rows.max(1.0);
                Ok(repeat(Cost {
                    startup: outer.cost.first.startup + inner.cost.first.startup + qual.startup,
                    total: outer.cost.first.total
                        + inner.cost.first.total
                        + (probes - 1.0) * inner.cost.rescan.total
                        + qual.startup
                        + pairs * (pg.cpu_tuple_cost + qual.per_tuple),
                }))
            }
            JoinMethod::Hash { keys, .. } => {
                let [(outer_key, inner_key)] = keys.as_slice() else {
                    return Err(CostError::Unsupported("expected one hash key".into()));
                };
                let (clause, _, _) = super::super::equalities(query, join.on)
                    .find(|&(_, l, r)| {
                        (l, r) == (*outer_key, *inner_key) || (r, l) == (*outer_key, *inner_key)
                    })
                    .ok_or_else(|| {
                        CostError::InvalidContext("hash key is not a join conjunct".into())
                    })?;
                let residual =
                    QualCost::predicate(query, join.on, pg.cpu_operator_cost, Some(clause))?;
                let (ExprData::ColumnRef(outer_column), ExprData::ColumnRef(inner_column)) =
                    (outer_key.get(query), inner_key.get(query))
                else {
                    return Err(CostError::Unsupported(
                        "hash expressions other than columns".into(),
                    ));
                };
                let Some(profile) = inner
                    .statistics
                    .columns
                    .get(inner_column)
                    .filter(|_| outer.statistics.columns.contains_key(outer_column))
                else {
                    return Err(CostError::InvalidContext("unbound hash key".into()));
                };
                let divisor = self.divisor(join.outer.get(query), context)?;
                let build_rows = if shared {
                    inner.rows * divisor
                } else {
                    inner.rows
                };
                let workers = if shared {
                    context.workers_planned.map_or(0, |w| w.get())
                } else {
                    0
                };
                let layout = pg.hash_layout(build_rows, inner.width, workers);
                let buckets = layout.buckets * layout.batches;
                // PG19 estimate_hash_bucket_stats floors bucket CPU at the
                // base MCV fraction, assuming filters scale it uniformly.
                let mcv = self.hash_frequency(query, join.inner, *inner_key, build_rows);
                if !profile.distinct.value.is_finite() || profile.distinct.value < 0.0 {
                    return Err(CostError::InvalidContext("invalid hash key NDV".into()));
                }
                let fraction = if profile.distinct.source == EstimateSource::Default {
                    0.1
                } else {
                    1.0 / profile.distinct.value.clamp(1.0, buckets)
                };
                let fraction = fraction.max(mcv.unwrap_or(0.0));
                let comparisons = outer.rows * clamp_rows(inner.rows * fraction) * 0.5;
                let matches = clamp_rows(clamp_rows(output.rows.value) / divisor);
                let mut startup = residual.startup
                    + outer.cost.first.startup
                    + inner.cost.first.total
                    + (pg.cpu_operator_cost + pg.cpu_tuple_cost) * inner.rows;
                // final_cost_hashjoin leaves innermcvfreq at one when no
                // clause supplies a positive frequency. Batching cannot split
                // a single oversize group, so PostgreSQL adds disable_cost.
                let largest_group = clamp_rows(inner.rows * mcv.unwrap_or(1.0));
                if largest_group * (24.0 + aligned(inner.width))
                    > pg.work_mem_bytes as f64 * pg.hash_mem_multiplier
                {
                    startup += 1.0e10;
                }
                let mut run = outer.cost.first.total - outer.cost.first.startup
                    + pg.cpu_operator_cost * (outer.rows + comparisons)
                    + (pg.cpu_tuple_cost + residual.per_tuple) * matches;
                if layout.batches > 1.0 {
                    let inner_pages = pg.pages(&inner).ceil();
                    startup += pg.seq_page_cost * inner_pages;
                    run += pg.seq_page_cost * (inner_pages + 2.0 * pg.pages(&outer).ceil());
                    return Ok(repeat(Cost {
                        startup,
                        total: startup + run,
                    }));
                }
                Ok(ExecutionCost {
                    first: Cost {
                        startup,
                        total: startup + run,
                    },
                    rescan: Cost {
                        startup: 0.0,
                        total: run,
                    },
                })
            }
        }
    }
}
