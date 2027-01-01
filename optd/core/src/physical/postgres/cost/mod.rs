//! PostgreSQL REL_19_0, `src/backend/optimizer/path/costsize.c`.

mod expr;
mod hash;
mod index;
mod join;
#[cfg(test)]
mod tests;
mod upper;

use super::{PgPlanningMetadata, PgRelationStats, PgTreeHeight, PgUniqueBTree};
use crate::physical::cost::RescanPolicy;
use crate::physical::properties::PhysicalPropertiesAnalysis;
use crate::physical::{
    AggregateStage, Cost, CostContext, CostError, CostModel, CostResult, ExecutionCost,
    InputEstimate, ScanMethod,
};
use crate::{
    AnalysisContext, CardinalityEstimationV1, CardinalityProfile, Execution, Operator,
    OperatorData, QueryContext, Relation, Scan,
};
use expr::QualCost;
use std::num::NonZeroUsize;

/// PostgreSQL 19 planner units for a candidate or fixed physical tree.
///
/// Supports sequential scans, filtered scans, unique B-tree equality probes,
/// ordinary inner nested loops and single-key inner hash joins, full sorts,
/// `COUNT(*)`, `SUM(int2/int4)`, plain integer or text `MIN` and both gather
/// methods. Unsupported methods return [`CostError::Unsupported`]. B-tree
/// probes require a measured height unless the caller explicitly enables
/// estimation. Repeated probes still require the query's total heap pages.
///
/// Join costs use the supplied logical cardinality, not PostgreSQL's separate
/// semi/anti or unique-inner match statistics. A partial group count assumes
/// each participant sees all estimated groups, capped by its input rows.
#[derive(Debug, Clone, Copy)]
pub struct PostgresCostModel<'a> {
    metadata: &'a PgPlanningMetadata,
    estimate_missing_heights: bool,
    column_widths: Option<&'a super::search::HashColumnWidths>,
}

impl<'a> PostgresCostModel<'a> {
    /// Use the same snapshot for every node of a candidate or fixed plan.
    /// Invalid settings and negative or nonfinite sizes return [`CostError::InvalidContext`].
    pub fn new(metadata: &'a PgPlanningMetadata) -> CostResult<Self> {
        metadata.validate()?;
        Ok(Self {
            metadata,
            estimate_missing_heights: false,
            column_widths: None,
        })
    }

    /// Use exported average datum sizes for base columns with known lineage.
    #[must_use]
    pub fn with_column_widths(mut self, widths: &'a super::search::HashColumnWidths) -> Self {
        self.column_widths = Some(widths);
        self
    }

    /// Allow page-based estimates when a unique B-tree lacks a measured height.
    #[must_use]
    pub fn with_estimated_heights(mut self) -> Self {
        self.estimate_missing_heights = true;
        self
    }

    /// Resolve the descent height without changing the snapshot. A measured
    /// leaf level (zero) wins even when estimates are enabled.
    pub fn probe_height(&self, index: &PgUniqueBTree) -> Option<PgTreeHeight> {
        if let Some(height) = index.tree_height {
            return Some(PgTreeHeight::Measured(height));
        }
        if !self.estimate_missing_heights {
            return None;
        }
        index
            .estimated_height(self.metadata.block_size_bytes)
            .map(PgTreeHeight::Estimated)
    }

    /// The cost parameters and relation estimates pinned for this model.
    pub fn metadata(&self) -> &'a PgPlanningMetadata {
        self.metadata
    }

    fn relation(&self, scan: &Scan) -> CostResult<PgRelationStats> {
        self.metadata
            .relations
            .get(&scan.table)
            .copied()
            .ok_or_else(|| {
                CostError::InvalidContext(format!(
                    "missing PostgreSQL statistics for {:?}",
                    scan.table
                ))
            })
    }

    fn check_workers(&self, workers: NonZeroUsize, operator: &OperatorData) -> CostResult<()> {
        let degree = workers
            .get()
            .checked_add(usize::from(self.metadata.parallel_leader_participation));
        if workers.get() > self.metadata.max_parallel_workers_per_gather
            || operator.parallelism().map(NonZeroUsize::get) != degree
        {
            return Err(CostError::InvalidContext(
                "worker request disagrees with PostgreSQL settings".into(),
            ));
        }
        Ok(())
    }

    fn divisor(&self, operator: &OperatorData, context: &CostContext<'_>) -> CostResult<f64> {
        if !partial(operator, context.query) {
            return Ok(1.0);
        }
        let workers = context.workers_planned.ok_or_else(|| {
            CostError::InvalidContext("parallel scan outside a worker region".into())
        })?;
        Ok(self.metadata.parallel_divisor(workers))
    }
}

// A complete private input runs in every participant, even in a parallel region.
fn partial<'a>(mut operator: &'a OperatorData, query: &'a QueryContext) -> bool {
    loop {
        let child = match operator {
            OperatorData::Scan(scan) => {
                return matches!(
                    scan.execution,
                    Execution::Physical {
                        method: ScanMethod::Sequential {
                            parallel_aware: true
                        },
                        ..
                    }
                );
            }
            OperatorData::Aggregation(agg) => {
                return matches!(agg.execution, Execution::Physical { method, .. } if method.stage == AggregateStage::Partial);
            }
            OperatorData::Sort(sort) => sort.input,
            OperatorData::Selection(filter) => filter.input,
            OperatorData::Projection(project) => project.input,
            OperatorData::Map(map) => map.input,
            OperatorData::Rename(rename) => rename.input,
            OperatorData::Output(output) => output.input,
            OperatorData::Join(join) => join.outer,
            _ => return false,
        };
        operator = child.get(query);
    }
}

fn repeat(first: Cost) -> ExecutionCost {
    ExecutionCost {
        first,
        rescan: first,
    }
}

fn clamp_rows(rows: f64) -> f64 {
    rows.round_ties_even().clamp(1.0, 1e100)
}

fn valid_cost(cost: ExecutionCost) -> bool {
    [cost.first, cost.rescan]
        .iter()
        .all(|c| c.startup >= 0.0 && c.total >= c.startup && c.total.is_finite())
}

impl CostModel for PostgresCostModel<'_> {
    fn rescan_policy(
        &self,
        operator: &OperatorData,
        context: &CostContext<'_>,
        analyses: &mut AnalysisContext,
    ) -> CostResult<RescanPolicy> {
        let join = match operator {
            OperatorData::Sort(_) => {
                let properties = crate::physical::properties::derive_properties(
                    context.query,
                    analyses,
                    operator,
                )?;
                return Ok(if properties.required_outer.is_empty() {
                    RescanPolicy::Replay
                } else {
                    RescanPolicy::Restart
                });
            }
            OperatorData::Gather(_)
            | OperatorData::GatherMerge(_)
            | OperatorData::Aggregation(_) => return Ok(RescanPolicy::Restart),
            OperatorData::Join(join) => join,
            _ => return Ok(RescanPolicy::Inherit),
        };
        if matches!(
            join.execution,
            Execution::Physical {
                method: crate::physical::JoinMethod::NestedLoop,
                ..
            }
        ) {
            return Ok(RescanPolicy::Restart);
        }
        let query = context.query;
        let properties = analyses
            .get::<PhysicalPropertiesAnalysis>(query, join.inner)?
            .ok_or(CostError::LogicalOperator)?;
        if !properties.required_outer.is_empty() {
            return Ok(RescanPolicy::Restart);
        }
        let output = CardinalityEstimationV1::get_shared(query, analyses, join.inner)?;
        let width = self.output_width(join.inner.get(query), &[], &output, context)?;
        let rows = self.build_rows(join.inner, context, analyses)?;
        let shared = partial(join.inner.get(query), query);
        let layout = self.build_layout(
            rows,
            width,
            shared,
            self.divisor(join.outer.get(query), context)?,
            context,
        );
        Ok(layout.rescan_policy())
    }

    fn cost(
        &self,
        operator: &OperatorData,
        inputs: &[InputEstimate<'_>],
        output: &CardinalityProfile,
        context: &CostContext<'_>,
    ) -> CostResult<ExecutionCost> {
        context.validate(operator, inputs)?;
        if !output.rows.value.is_finite()
            || output.rows.value < 0.0
            || inputs.iter().any(|input| {
                !input.rows.is_finite()
                    || input.rows < 0.0
                    || !input.width.is_finite()
                    || input.width < 0.0
                    || !valid_cost(input.cost)
            })
        {
            return Err(CostError::InvalidContext(
                "invalid PostgreSQL estimate".into(),
            ));
        }
        if let Some(workers) = context.workers_planned {
            self.check_workers(workers, operator)?;
        }
        let pg = self.metadata;
        let cost = match operator {
            OperatorData::Scan(
                scan @ Scan {
                    execution:
                        Execution::Physical {
                            method: ScanMethod::BTree(path),
                            ..
                        },
                    ..
                },
            ) => self.point_probe(scan, path, context),
            OperatorData::Scan(scan) => {
                let stats = self.relation(scan)?;
                // cost_seqscan divides CPU work but never the page charge.
                Ok(repeat(Cost {
                    startup: 0.0,
                    total: pg.seq_page_cost * stats.pages
                        + pg.cpu_tuple_cost * stats.rows / self.divisor(operator, context)?,
                }))
            }
            OperatorData::Selection(filter) => {
                let input = inputs[0];
                let child = filter.input.get(context.query);
                let predicate = QualCost::predicate(
                    context.query,
                    filter.predicate,
                    pg.cpu_operator_cost,
                    index::exact_bound(child),
                )?;
                let rows = match child {
                    OperatorData::Scan(scan)
                        if matches!(
                            scan.execution,
                            Execution::Physical {
                                method: ScanMethod::Sequential { .. },
                                ..
                            }
                        ) =>
                    {
                        self.relation(scan)?.rows / self.divisor(operator, context)?
                    }
                    _ => input.rows,
                };
                let charge = |child: Cost| Cost {
                    startup: child.startup + predicate.startup,
                    total: child.total + predicate.startup + predicate.per_tuple * rows,
                };
                Ok(ExecutionCost {
                    first: charge(input.cost.first),
                    rescan: charge(input.cost.rescan),
                })
            }
            OperatorData::Join(join) => self.join_cost(join, inputs, output, context),
            OperatorData::Sort(sort) => {
                if sort.keys.is_empty()
                    || !sort.keys.iter().all(|key| {
                        matches!(key.expr.get(context.query), crate::ExprData::ColumnRef(_))
                    })
                {
                    return Err(CostError::Unsupported("sort requires column keys".into()));
                }
                Ok(pg.sort(&inputs[0]))
            }
            OperatorData::Aggregation(agg) => {
                self.aggregate_cost(agg, &inputs[0], output.rows.value, context.query)
            }
            OperatorData::Gather(crate::Gather {
                input,
                workers_planned,
            })
            | OperatorData::GatherMerge(crate::GatherMerge {
                input,
                workers_planned,
                ..
            }) => {
                let child = input.get(context.query);
                self.check_workers(*workers_planned, child)?;
                if !partial(child, context.query) || context.workers_planned.is_some() {
                    return Err(CostError::InvalidContext(
                        "Gather requires a partial input and serial output".into(),
                    ));
                }
                let input = inputs[0].cost.first;
                let rows = self.output_rows(operator, inputs, output, context)?;
                let mut setup = pg.parallel_setup_cost;
                let mut transfer = pg.parallel_tuple_cost * rows;
                if matches!(operator, OperatorData::GatherMerge(_)) {
                    // cost_gather_merge accounts for the leader in the merge heap
                    // independently of its share of scan CPU work.
                    let streams = workers_planned.get() as f64 + 1.0;
                    let compare = 2.0 * pg.cpu_operator_cost * streams.log2();
                    setup += compare * streams;
                    transfer = 1.05 * transfer + rows * (compare + pg.cpu_operator_cost);
                }
                Ok(repeat(Cost {
                    startup: input.startup + setup,
                    total: input.total + setup + transfer,
                }))
            }
            OperatorData::Map(map)
                if map.computations.iter().all(|(_, expr)| {
                    matches!(expr.get(context.query), crate::ExprData::ColumnRef(_))
                }) =>
            {
                Ok(inputs[0].cost)
            }
            OperatorData::Output(_) | OperatorData::Projection(_) | OperatorData::Rename(_) => {
                Ok(inputs[0].cost)
            }
            _ => Err(CostError::Unsupported(
                "unmodeled PostgreSQL operator".into(),
            )),
        }?;
        if !valid_cost(cost) {
            return Err(CostError::InvalidContext("PostgreSQL cost overflow".into()));
        }
        Ok(cost)
    }

    fn output_width(
        &self,
        _operator: &OperatorData,
        _inputs: &[InputEstimate<'_>],
        output: &CardinalityProfile,
        context: &CostContext<'_>,
    ) -> CostResult<f64> {
        use crate::physical::cost::tuple_width;
        let Some(widths) = self.column_widths else {
            return Ok(tuple_width(output.columns.keys().copied(), context.query));
        };
        Ok(output
            .columns
            .iter()
            .map(|(&column, stats)| {
                let width = match stats.value.as_ref() {
                    Some(crate::ValueId::Base(base)) => {
                        widths.get(&base.table).and_then(|t| t.get(&base.name))
                    }
                    _ => None,
                };
                width.map_or_else(
                    || tuple_width([column], context.query),
                    |n| f64::from(n.get()),
                )
            })
            .sum())
    }

    fn output_rows(
        &self,
        operator: &OperatorData,
        inputs: &[InputEstimate<'_>],
        output: &CardinalityProfile,
        context: &CostContext<'_>,
    ) -> CostResult<f64> {
        self.stream_rows(operator, output, context, || Ok(inputs[0].rows))
    }
}

impl PostgresCostModel<'_> {
    // Size a build before pricing its probes. Only row-preserving wrappers and
    // operators that cap their output need to inspect their input cardinality.
    fn build_rows(
        &self,
        op: Operator,
        context: &CostContext<'_>,
        analyses: &mut AnalysisContext,
    ) -> CostResult<f64> {
        let data = op.get(context.query);
        let output = CardinalityEstimationV1::get_shared(context.query, analyses, op)?;
        self.stream_rows(data, &output, context, || {
            let mut child = *context;
            match data {
                OperatorData::Gather(g) => child.workers_planned = Some(g.workers_planned),
                OperatorData::GatherMerge(g) => child.workers_planned = Some(g.workers_planned),
                _ => {}
            }
            self.build_rows(data.inputs()[0], &child, analyses)
        })
    }

    fn stream_rows(
        &self,
        operator: &OperatorData,
        output: &CardinalityProfile,
        context: &CostContext<'_>,
        input: impl FnOnce() -> CostResult<f64>,
    ) -> CostResult<f64> {
        let rows = clamp_rows(output.rows.value);
        match operator {
            OperatorData::Scan(Scan {
                execution:
                    Execution::Physical {
                        method: ScanMethod::BTree(_),
                        ..
                    },
                ..
            }) => Ok(1.0),
            OperatorData::Selection(_) => {
                Ok(clamp_rows(rows / self.divisor(operator, context)?).min(input()?))
            }
            OperatorData::Sort(_)
            | OperatorData::Projection(_)
            | OperatorData::Map(_)
            | OperatorData::Output(_)
            | OperatorData::Rename(_) => input(),
            // A partial aggregate can emit every group in every participant.
            OperatorData::Aggregation(agg) => Ok(upper::group_rows(agg, rows, input()?)),
            OperatorData::Gather(crate::Gather {
                input: child,
                workers_planned,
            })
            | OperatorData::GatherMerge(crate::GatherMerge {
                input: child,
                workers_planned,
                ..
            }) => {
                if crate::Aggregation::partial_producer(context.query, *child).is_some() {
                    return Ok(clamp_rows(
                        input()? * self.metadata.parallel_divisor(*workers_planned),
                    ));
                }
                Ok(rows)
            }
            _ => Ok(clamp_rows(rows / self.divisor(operator, context)?)),
        }
    }
}
