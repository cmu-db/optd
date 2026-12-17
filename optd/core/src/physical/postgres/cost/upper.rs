use super::{PgPlanningMetadata, PostgresCostModel, clamp_rows, partial, repeat};
use crate::physical::{
    AggregateStage, AggregateStrategy, Cost, CostError, CostResult, ExecutionCost, InputEstimate,
};
use crate::{AggregateExpr, AggregateFunction, Aggregation, Execution, ExprData, QueryContext};
use arrow_schema::DataType;

// REL_19_0 on a 64-bit server with MAXALIGN = 8.
pub(super) fn aligned(width: f64) -> f64 {
    (width / 8.0).ceil() * 8.0
}

impl PgPlanningMetadata {
    /// `relation_byte_size` includes the aligned heap tuple header.
    pub(super) fn pages(&self, input: &InputEstimate<'_>) -> f64 {
        input.rows * (aligned(input.width) + 24.0) / self.block_size_bytes as f64
    }

    /// Full tuplesort without LIMIT, including merge passes and replay I/O.
    pub(super) fn sort(&self, input: &InputEstimate<'_>) -> ExecutionCost {
        let n = input.rows.max(2.0);
        let mut startup = input.cost.first.total + 2.0 * self.cpu_operator_cost * n * n.log2();
        let mut replay = self.cpu_operator_cost * input.rows;
        let pages = self.pages(input);
        let memory_pages = self.work_mem_bytes as f64 / self.block_size_bytes as f64;
        if pages > memory_pages {
            // tuplesort_merge_order budgets two tape blocks and 32 read-ahead blocks per run.
            let order = (memory_pages / 34.0).floor().clamp(6.0, 500.0);
            let passes = (pages / memory_pages).log(order).ceil().max(1.0);
            startup += 2.0
                * pages.ceil()
                * passes
                * (0.75 * self.seq_page_cost + 0.25 * self.random_page_cost);
            replay += self.seq_page_cost * pages.ceil();
        }
        ExecutionCost {
            first: Cost {
                startup,
                total: startup + self.cpu_operator_cost * n,
            },
            rescan: Cost {
                startup: 0.0,
                total: replay,
            },
        }
    }

    // hash_agg_set_limits and hash_choose_num_partitions, by-value states only.
    fn spill_depth(&self, groups: f64, width: f64, transitions: f64) -> f64 {
        let entry = 16.0 + 16.0 + aligned(width) + 16.0 * transitions;
        let budget = self.work_mem_bytes as f64 * self.hash_mem_multiplier;
        if groups * entry <= budget {
            return 0.0;
        }
        let block = self.block_size_bytes as f64;
        let requested = (1.0 + 1.5 * groups * entry / budget)
            .min(budget * 0.25 / block - 1.0)
            .clamp(4.0, 1024.0)
            .floor();
        let partitions = 2.0_f64.powf(requested.log2().ceil());
        let usable = (budget - (partitions + 1.0) * block)
            .max(0.75 * budget)
            .floor();
        let groups_limit = (usable / entry).floor().max(1.0);
        let batches = (groups * entry / usable).max(groups / groups_limit).ceil();
        batches.log(partitions).ceil()
    }
}

pub(super) fn group_rows(agg: &Aggregation, rows: f64, input_rows: f64) -> f64 {
    if agg.keys.is_empty() {
        1.0
    } else {
        clamp_rows(rows).min(input_rows.max(1.0))
    }
}

impl PostgresCostModel<'_> {
    /// `cost_agg` for COUNT(*), integer SUM and plain MIN with one transition or
    /// combine call per input and no separate PostgreSQL final function.
    pub(super) fn aggregate_cost(
        &self,
        agg: &Aggregation,
        input: &InputEstimate<'_>,
        rows: f64,
        query: &QueryContext,
    ) -> CostResult<ExecutionCost> {
        let Execution::Physical { method, .. } = agg.execution else {
            return Err(CostError::LogicalOperator);
        };
        agg.validate_states(query)
            .map_err(|e| CostError::InvalidContext(e.to_string()))?;
        if (method.strategy == AggregateStrategy::Plain) != agg.keys.is_empty()
            || (method.stage == AggregateStage::Partial) != partial(agg.input.get(query), query)
        {
            return Err(CostError::InvalidContext(
                "invalid aggregation strategy or input delivery".into(),
            ));
        }
        if !agg
            .keys
            .iter()
            .all(|k| matches!(k.get(query), ExprData::ColumnRef(_)))
        {
            return Err(CostError::Unsupported("computed grouping key".into()));
        }
        for (column, expr) in &agg.aggregates {
            let call = match expr {
                AggregateExpr::Partial(state) | AggregateExpr::Final(state) => {
                    if state.column().get(query).ty != DataType::Int64 {
                        return Err(CostError::Unsupported(
                            "aggregate state must be int8".into(),
                        ));
                    }
                    state.aggregate()
                }
                expr => expr,
            };
            if let AggregateExpr::Func {
                func: AggregateFunction::Min,
                arg,
                distinct: false,
            } = call
                && method.stage == AggregateStage::Single
                && method.strategy == AggregateStrategy::Plain
                && let ExprData::ColumnRef(input) = arg.get(query)
                && input.get(query).ty == column.get(query).ty
                && matches!(
                    input.get(query).ty,
                    DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::Utf8
                        | DataType::Utf8View
                        | DataType::LargeUtf8
                )
            {
                continue;
            }
            let supported = match call {
                AggregateExpr::CountStar => true,
                AggregateExpr::Func {
                    func: AggregateFunction::Sum,
                    arg,
                    distinct: false,
                } => {
                    matches!(arg.get(query), ExprData::ColumnRef(c) if matches!(c.get(query).ty, DataType::Int16 | DataType::Int32))
                }
                _ => false,
            };
            if !supported || column.get(query).ty != DataType::Int64 {
                return Err(CostError::Unsupported(
                    "expected COUNT(*), SUM(int2/int4) or plain MIN(integer/text)".into(),
                ));
            }
        }
        let pg = self.metadata;
        let transitions = agg.aggregates.len() as f64;
        let groups = group_rows(agg, rows, input.rows);
        let work = input.cost.first.total
            + (transitions + agg.keys.len() as f64) * pg.cpu_operator_cost * input.rows;
        let mut cost = Cost {
            startup: if method.strategy == AggregateStrategy::Sorted {
                input.cost.first.startup
            } else {
                work
            },
            total: work + pg.cpu_tuple_cost * groups,
        };
        if method.strategy == AggregateStrategy::Hash {
            let depth = pg.spill_depth(groups, input.width, transitions);
            let pages = 2.0 * depth * pg.pages(input);
            let writes = pages * pg.random_page_cost + depth * input.rows * 2.0 * pg.cpu_tuple_cost;
            cost.startup += writes;
            cost.total += writes + pages * pg.seq_page_cost;
        }
        Ok(repeat(cost))
    }
}
