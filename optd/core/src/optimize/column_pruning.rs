//! Required columns for the final logical plan, after join ordering. Pruning
//! neither splits join groups nor changes the columns used to cost them.
//!
//! Reverse postorder gives each operator the union of its parents' demands
//! before trimming it. Stage the payloads first, then rebuild in postorder so
//! shared inputs stay shared. Demand is local to this root and pass invocation.
//! Only repeatable scans can shrink. Retain every grouping key and every map
//! or aggregate expression without an `Evaluation::Skip` proof, including SUM.
//! Skip expression subqueries, dependent inputs, special joins and expression
//! group keys.

use std::collections::{HashMap, HashSet};

use super::{
    OptimizeError, OptimizeResult, Pass, PassResult, QueryPass, collect_post_order,
    operator_with_resolved_inputs, subquery_safety::Evaluation,
};
use crate::{
    AggregateExpr, AnalysisError, AnalysisResult, AvailableColumns, Column, FreeColumns, JoinType,
    Operator, OperatorData, OptimizerContext, Relation, UsedColumns, expr_used_columns,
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
        for (op, data) in plan.into_iter().rev() {
            let (data, _) = operator_with_resolved_inputs(data, ctx);
            if &data == op.get(&ctx.query) {
                continue;
            }
            let replacement = match data {
                OperatorData::Map(map) if map.computations.is_empty() => map.input,
                OperatorData::Scan(scan) => ctx.query.add_repeatable_scan(scan.table, scan.columns),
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

type Demand = HashSet<Column>;

fn trim(
    root: Operator,
    ctx: &mut OptimizerContext,
) -> AnalysisResult<Option<Vec<(Operator, OperatorData)>>> {
    let q = &ctx.query;
    let output = ctx.analyses.get::<AvailableColumns>(q, root)?;
    let mut demands = HashMap::from([(root, Demand::from_iter(output))]);
    let mut plan = Vec::new();
    for op in collect_post_order(root, q, &ctx.rewrites).into_iter().rev() {
        let mut data = op.get(q).clone();
        if !data.is_logical()
            || q.subqueries(op).next().is_some()
            || !ctx.analyses.get::<FreeColumns>(q, op)?.is_empty()
        {
            return Ok(None);
        }
        let mut needed = demands.remove(&op).expect("parents visited before inputs");
        match &mut data {
            OperatorData::Scan(scan) => {
                if q.is_repeatable_scan(op) {
                    scan.columns.retain(|c| needed.contains(c));
                }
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
        for input in data.inputs() {
            let input = ctx.rewrites.resolve(input);
            let columns = ctx.analyses.get::<AvailableColumns>(q, input)?;
            demands
                .entry(input)
                .or_default()
                .extend(columns.into_iter().filter(|c| needed.contains(c)));
        }
        plan.push((op, data));
    }
    Ok(Some(plan))
}

#[cfg(test)]
mod tests;
