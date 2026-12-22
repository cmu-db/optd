//! Required columns for the final logical plan, after join ordering. Pruning
//! neither splits join groups nor changes the columns used to cost them.
//!
//! Reverse postorder gives each operator the union of its parents' demands
//! before trimming it. Stage the payloads first, then rebuild in postorder so
//! shared inputs stay shared. Demand is local to this root and pass invocation.
//! Project above scans without changing their source ordinals. Keep filters
//! adjacent to scans so physical planning can still push provider predicates.
//! Retain every grouping key, and keep map and aggregate expressions without
//! an `Evaluation::Skip` proof, including SUM.
//! Skip expression subqueries, dependent inputs, special joins and expression
//! group keys.

use std::collections::{HashMap, HashSet};

use super::{
    OptimizeError, OptimizeResult, Pass, PassResult, QueryPass, collect_post_order,
    subquery_safety::Evaluation,
};
use crate::{
    AggregateExpr, AnalysisError, AnalysisResult, AvailableColumns, Column, FreeColumns, JoinType,
    Operator, OperatorData, OptimizerContext, Projection, Relation, UsedColumns, expr_used_columns,
};

/// Removes unused logical columns without eliminating rows or joins.
pub struct ColumnPruning;

impl Pass for ColumnPruning {
    fn name(&self) -> &'static str {
        "ColumnPruning"
    }
}

impl QueryPass for ColumnPruning {
    fn run(&mut self, ctx: &mut OptimizerContext) -> OptimizeResult<PassResult> {
        let Some(root) = ctx.query.root() else {
            return Ok(PassResult::Unchanged);
        };
        let plan = match trim(ctx.rewrites.resolve(root), ctx) {
            Ok(Some(plan)) => plan,
            Ok(None) | Err(AnalysisError::UnsupportedAggregationKey { .. }) => {
                return Ok(PassResult::Unchanged);
            }
            Err(error) => {
                return Err(OptimizeError::PassError {
                    pass: self.name(),
                    message: error.to_string(),
                });
            }
        };
        let mut changed = ctx.rewrites.resolve(root) != root;
        // A projection consumes its scan. Recording scan -> projection in
        // RewriteMap would make that input resolve back to the projection.
        let mut projections = HashMap::new();
        for (input, columns) in plan.scan_columns {
            let projection = OperatorData::Projection(Projection {
                execution: crate::Execution::Logical,
                input,
                columns,
            })
            .add(&mut ctx.query);
            projections.insert(input, projection);
        }
        for (op, data) in plan.operators.into_iter().rev() {
            let data = data.map_inputs(|input| {
                let input = ctx.rewrites.resolve(input);
                projections.get(&input).copied().unwrap_or(input)
            });
            if &data == op.get(&ctx.query) {
                continue;
            }
            let replacement = match data {
                OperatorData::Map(map) if map.computations.is_empty() => map.input,
                _ => data.add(&mut ctx.query),
            };
            ctx.rewrites.replace(op, replacement);
            changed = true;
        }
        Ok(if changed {
            PassResult::Changed
        } else {
            PassResult::Unchanged
        })
    }
}

#[derive(Default)]
struct Demand {
    columns: HashSet<Column>,
    keep_scan_edge: bool,
}

#[derive(Default)]
struct TrimPlan {
    operators: Vec<(Operator, OperatorData)>,
    scan_columns: Vec<(Operator, Vec<Column>)>,
}

fn trim(root: Operator, ctx: &mut OptimizerContext) -> AnalysisResult<Option<TrimPlan>> {
    let q = &ctx.query;
    let output = ctx.analyses.get::<AvailableColumns>(q, root)?;
    let mut demands = HashMap::<Operator, Demand>::new();
    demands.entry(root).or_default().columns.extend(output);
    let mut plan = TrimPlan::default();
    for op in collect_post_order(root, q, &ctx.rewrites).into_iter().rev() {
        let mut data = op.get(q).clone();
        if !data.is_logical()
            || q.subqueries(op).next().is_some()
            || !ctx.analyses.get::<FreeColumns>(q, op)?.is_empty()
        {
            return Ok(None);
        }
        let Demand {
            columns: mut needed,
            keep_scan_edge,
        } = demands.remove(&op).expect("parents visited before inputs");
        match &mut data {
            OperatorData::Scan(scan) => {
                if !keep_scan_edge
                    && q.is_repeatable_scan(op)
                    && scan.columns.iter().any(|c| !needed.contains(c))
                {
                    scan.columns.retain(|c| needed.contains(c));
                    plan.scan_columns
                        .push((op, std::mem::take(&mut scan.columns)));
                }
                continue;
            }
            OperatorData::Projection(p) => p.columns.retain(|c| needed.contains(c)),
            OperatorData::Rename(r) => {
                r.defs.retain(|(alias, _)| needed.contains(alias));
                needed = r.defs.iter().map(|(_, source)| *source).collect();
            }
            OperatorData::Map(map) => {
                map.computations
                    .retain(|(c, e)| needed.contains(c) || !Evaluation::Skip.expr(*e, q));
                for (_, expr) in &map.computations {
                    needed.extend(expr_used_columns(q, &mut ctx.analyses, *expr)?);
                }
            }
            OperatorData::Aggregation(agg) => {
                // A scalar aggregate with no calls is not representable in all
                // backends. Preserve its one-row result even on empty input.
                if !agg.keys.is_empty() || agg.aggregates.iter().any(|(c, _)| needed.contains(c)) {
                    agg.aggregates
                        .retain(|(c, a)| needed.contains(c) || !Evaluation::Skip.aggregate(a, q));
                }
                needed.clear();
                for key in &agg.keys {
                    needed.extend(expr_used_columns(q, &mut ctx.analyses, *key)?);
                }
                for (_, call) in &agg.aggregates {
                    match call {
                        AggregateExpr::CountStar => (),
                        AggregateExpr::Func { arg, .. } => {
                            needed.extend(expr_used_columns(q, &mut ctx.analyses, *arg)?)
                        }
                        AggregateExpr::Partial(_) | AggregateExpr::Final(_) => return Ok(None),
                    }
                }
            }
            OperatorData::Join(j)
                if matches!(j.join_type, JoinType::Single | JoinType::LeftMark { .. }) =>
            {
                return Ok(None);
            }
            OperatorData::Selection(_)
            | OperatorData::Sort(_)
            | OperatorData::Join(_)
            | OperatorData::Output(_) => needed.extend(ctx.analyses.get::<UsedColumns>(q, op)?),
            OperatorData::CrossProduct(_) | OperatorData::Limit(_) | OperatorData::ConstScan(_) => {
            }
            OperatorData::Gather(_)
            | OperatorData::GatherMerge(_)
            | OperatorData::TableFunction(_) => return Ok(None),
        }
        // Insert at most one projection for all users of a scan, or none if
        // any user already projects or needs scan/filter fusion. An empty map
        // disappears during rebuilding, so propagate its parent's constraint.
        let preserve_edge = match &data {
            OperatorData::Projection(_) | OperatorData::Selection(_) => true,
            OperatorData::Map(map) if map.computations.is_empty() => keep_scan_edge,
            _ => false,
        };
        for input in data.inputs() {
            let input = ctx.rewrites.resolve(input);
            let columns = ctx.analyses.get::<AvailableColumns>(q, input)?;
            let demand = demands.entry(input).or_default();
            demand.keep_scan_edge |= preserve_edge;
            demand
                .columns
                .extend(columns.into_iter().filter(|c| needed.contains(c)));
        }
        plan.operators.push((op, data));
    }
    Ok(Some(plan))
}

#[cfg(test)]
mod tests;
