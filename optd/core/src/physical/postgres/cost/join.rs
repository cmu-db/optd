use super::super::{PgHashKeyStats, equalities, probe::ProbeInput};
use super::{PostgresCostModel, QualCost, clamp_rows, partial, repeat};
use crate::physical::{
    Cost, CostContext, CostError, CostResult, ExecutionCost, HashBuild, InputEstimate, JoinMethod,
};
use crate::{
    CardinalityProfile, Column, EstimateSource, Execution, Expr, ExprData, Join, JoinType,
    Operator, OperatorData, QueryContext, Scan,
};
use arrow_schema::DataType;

fn integer_pair(query: &QueryContext, left: Column, right: Column) -> bool {
    let ty = &left.get(query).ty;
    matches!(ty, DataType::Int32 | DataType::Int64) && *ty == right.get(query).ty
}

// A failed resolution on one side need not mean absence: e.g. a rename
// can give one output handle two sources. Check visible handles separately.
fn disjoint_outputs(query: &QueryContext, inputs: [Operator; 3]) -> bool {
    let mut seen = std::collections::HashSet::new();
    inputs.into_iter().all(|mut input| {
        loop {
            match input.get(query) {
                OperatorData::Selection(s) => input = s.input,
                OperatorData::Scan(s) => break s.columns.iter().all(|&c| seen.insert(c)),
                OperatorData::Projection(p) => break p.columns.iter().all(|&c| seen.insert(c)),
                OperatorData::Rename(r) => break r.defs.iter().all(|&(c, _)| seen.insert(c)),
                _ => break false,
            }
        }
    })
}

impl PostgresCostModel<'_> {
    fn unique_btree(&self, scan: &Scan, name: &str) -> bool {
        self.metadata
            .unique_btrees
            .get(&scan.table)
            .is_some_and(|indexes| indexes.values().any(|i| i.column == name))
    }

    // In the single-heap, built-in equality model, R.id stays unique through
    // R JOIN S ON R.f = S.k when S.k is unique. NULLs cannot match ordinary Eq.
    fn preserves_hash_key(
        &self,
        query: &QueryContext,
        probe: Operator,
        mut build: Operator,
        probe_key: Expr,
        key: Expr,
    ) -> bool {
        // Both live-column pruning and ordinal restoration preserve a retained key.
        while let OperatorData::Projection(projection) = build.get(query) {
            if self.column_widths.is_none() && !query.is_reversed_probe_projection(build) {
                return false;
            }
            let ExprData::ColumnRef(column) = key.get(query) else {
                return false;
            };
            if !projection.columns.contains(column) {
                return false;
            }
            build = projection.input;
        }
        let OperatorData::Join(child) = build.get(query) else {
            return false;
        };
        if child.join_type != JoinType::Inner
            || ProbeInput::new(query, probe)
                .and_then(|input| input.resolve(query, probe_key))
                .is_none()
        {
            return false;
        }
        let (Some(left), Some(right)) = (
            ProbeInput::new(query, child.outer),
            ProbeInput::new(query, child.inner),
        ) else {
            return false;
        };
        let unique = |input: &ProbeInput, column: Column| {
            let OperatorData::Scan(scan) = input.scan.get(query) else {
                unreachable!()
            };
            self.unique_btree(scan, &column.get(query).name)
        };
        let (retained, opposite, id) = match (left.resolve(query, key), right.resolve(query, key)) {
            (Some(id), None) => (&left, &right, id),
            (None, Some(id)) => (&right, &left, id),
            _ => return false,
        };
        if !unique(retained, id) || !disjoint_outputs(query, [probe, child.outer, child.inner]) {
            return false;
        }
        equalities(query, child.on).any(|(_, a, b)| {
            [(a, b), (b, a)].into_iter().any(|(f, k)| {
                let (Some(f_col), Some(k_col)) =
                    (retained.resolve(query, f), opposite.resolve(query, k))
                else {
                    return false;
                };
                integer_pair(query, f_col, k_col) && unique(opposite, k_col)
            })
        })
    }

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
        if self.unique_btree(scan, name) {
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

    pub(super) fn build_layout(
        &self,
        rows: f64,
        width: f64,
        shared: bool,
        divisor: f64,
        context: &CostContext<'_>,
    ) -> super::hash::HashLayout {
        let workers = if shared {
            context.workers_planned.map_or(0, |w| w.get())
        } else {
            0
        };
        self.metadata
            .hash_layout(if shared { rows * divisor } else { rows }, width, workers)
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
                let (clause, _, _) = equalities(query, join.on)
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
                let layout = self.build_layout(inner.rows, inner.width, shared, divisor, context);
                let buckets = layout.buckets * layout.batches;
                // PG19 estimate_hash_bucket_stats floors bucket CPU at the
                // base MCV fraction, assuming filters scale it uniformly.
                let mcv = if !outer.statistics.columns.contains_key(inner_column)
                    && !inner.statistics.columns.contains_key(outer_column)
                    && integer_pair(query, *outer_column, *inner_column)
                    && self
                        .preserves_hash_key(query, join.outer, join.inner, *outer_key, *inner_key)
                {
                    Some(1.0 / build_rows.max(1.0))
                } else {
                    self.hash_frequency(query, join.inner, *inner_key, build_rows)
                };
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
                if pg.hash_group_overflows(largest_group, inner.width) {
                    startup += 1.0e10;
                }
                let probe_work = |input: f64| {
                    input
                        + pg.cpu_operator_cost * (outer.rows + comparisons)
                        + (pg.cpu_tuple_cost + residual.per_tuple) * matches
                };
                let mut run = probe_work(outer.cost.first.total - outer.cost.first.startup);
                if layout.rescan_policy() == super::RescanPolicy::Restart {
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
                    // Retain only this build. The probe's own policy decides
                    // which lower startups (if any) it must pay again.
                    rescan: Cost {
                        startup: outer.cost.rescan.startup,
                        total: probe_work(outer.cost.rescan.total),
                    },
                })
            }
        }
    }
}
