//! Pass that converts subquery expressions into explicit join operators.
//!
//! Three subquery forms are handled:
//!
//! - `ScalarSubquery` → `JoinType::Single`. The subquery must expose exactly one
//!   column; that column is joined in and the expression is replaced with a
//!   `ColumnRef` to it.
//!
//! - `Exists` and positive `InSubquery` as the **direct predicate** of a
//!   `Selection` → `JoinType::LeftSemi`. `NOT EXISTS` → `JoinType::LeftAnti`.
//!   `NOT IN` only becomes `LeftAnti` when both sides are proven non-null;
//!   otherwise it is left unchanged to preserve SQL three-valued logic.
//!
//! - `Exists` used in any other expression context → `JoinType::LeftMark`.
//!   A boolean mark column is produced by the join and the subquery expression
//!   is replaced with a `ColumnRef` to it. `IN`/`NOT IN` expression contexts are
//!   lowered with two non-null mark joins: one for definite equality matches and
//!   one for NULL ambiguity. A `CASE` expression combines them into SQL's
//!   TRUE/FALSE/UNKNOWN result.
//!   If the marker is used only in conjunctive predicates the query optimizer
//!   can usually translate the mark join into semi or anti semi joins.

use arrow_schema::DataType;

use super::subquery_safety::Evaluation;
use crate::{
    AvailableColumns, BinaryOp, Column, ColumnData, ColumnNullability, Expr, ExprData, Join,
    JoinType, Operator, OperatorData, OptimizerContext, ScalarValue, Selection,
    optimize::{
        OperatorRewrite, OperatorRewriteAdaptor, OptimizeResult, Pass, PassResult, QueryPass,
        Rewrite,
    },
};

pub struct SubqueryToJoin;
struct SubqueryToJoinRule;

enum ExprRewrite {
    Keep,
    Replace(Expr),
}

impl ExprRewrite {
    fn apply_to(self, expr: &mut Expr) -> bool {
        match self {
            Self::Keep => false,
            Self::Replace(replacement) => {
                *expr = replacement;
                true
            }
        }
    }
}

impl Pass for SubqueryToJoin {
    fn name(&self) -> &'static str {
        "SubqueryToJoin"
    }
}

impl QueryPass for SubqueryToJoin {
    fn run(&mut self, ctx: &mut OptimizerContext) -> OptimizeResult<PassResult> {
        OperatorRewriteAdaptor::new(SubqueryToJoinRule).run(ctx)
    }
}

impl Pass for SubqueryToJoinRule {
    fn name(&self) -> &'static str {
        "SubqueryToJoin"
    }
}

impl OperatorRewrite for SubqueryToJoinRule {
    fn rewrite(&mut self, op: Operator, ctx: &mut OptimizerContext) -> OptimizeResult<Rewrite> {
        Ok(rewrite_operator(op, ctx)
            .map(Rewrite::Replace)
            .unwrap_or(Rewrite::Keep))
    }
}

// ---------------------------------------------------------------------------
// Per-operator rewrite
// ---------------------------------------------------------------------------

/// Returns a replacement operator if `op` contained any subquery expressions,
/// otherwise returns `None`.
fn rewrite_operator(op: Operator, ctx: &mut OptimizerContext) -> Option<Operator> {
    match ctx.query.operator(op).clone() {
        OperatorData::Selection(sel) => rewrite_selection(op, sel, ctx),
        OperatorData::Map(map) => {
            let mut input = map.input;
            let mut computations = map.computations.clone();
            let mut any = false;
            for (_, expr) in &mut computations {
                any |= lift_subqueries_from_expr(*expr, &mut input, ctx).apply_to(expr);
            }
            if any {
                let new_op = OperatorData::Map(crate::Map {
                    execution: crate::Execution::Logical,
                    computations,
                    input,
                })
                .add(&mut ctx.query);
                Some(new_op)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Rewrites a `Selection`. If the predicate is a bare `Exists`/`InSubquery`
/// (or its negation), we emit a semi/anti join directly. Otherwise we lift
/// subqueries from the predicate expression into mark joins.
fn rewrite_selection(
    _op: Operator,
    sel: crate::Selection,
    ctx: &mut OptimizerContext,
) -> Option<Operator> {
    // --- direct semi/anti join case ---
    if let Some(join) = try_direct_semijoin(&sel, ctx) {
        return Some(join);
    }
    if is_nullable_direct_not_in(&sel, ctx) {
        return None;
    }

    // --- general case: lift subqueries from predicate into mark/single joins ---
    let mut input = sel.input;
    let mut predicate = sel.predicate;
    if lift_subqueries_from_expr(predicate, &mut input, ctx).apply_to(&mut predicate) {
        let new_op = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate,
            input,
        })
        .add(&mut ctx.query);
        Some(new_op)
    } else {
        None
    }
}

fn is_nullable_direct_not_in(sel: &crate::Selection, ctx: &mut OptimizerContext) -> bool {
    let predicate = match ctx.query.expr(sel.predicate) {
        ExprData::Nary {
            op: crate::NaryOp::And,
            exprs,
        } if exprs.len() == 1 => exprs[0],
        _ => sel.predicate,
    };

    let (subquery, negated, lhs_expr) = match ctx.query.expr(predicate) {
        ExprData::InSubquery {
            expr,
            subquery,
            negated,
        } => (*subquery, *negated, Some(*expr)),
        ExprData::Unary {
            op: crate::UnaryOp::Not,
            expr,
        } => match ctx.query.expr(*expr) {
            ExprData::InSubquery {
                expr: inner,
                subquery,
                negated,
            } => (*subquery, !negated, Some(*inner)),
            _ => return false,
        },
        _ => return false,
    };

    negated && !not_in_inputs_proven_non_null(sel.input, lhs_expr, subquery, ctx)
}

/// If `sel.predicate` is exactly `Exists(subquery)`, `NOT Exists(subquery)`,
/// `InSubquery(expr, subquery)`, or `NOT InSubquery(expr, subquery)`, emit a
/// `LeftSemi` or `LeftAnti` join and return it.
fn try_direct_semijoin(sel: &crate::Selection, ctx: &mut OptimizerContext) -> Option<Operator> {
    // Unwrap single-element And (produced by select_rel's and() helper).
    let predicate = match ctx.query.expr(sel.predicate) {
        ExprData::Nary {
            op: crate::NaryOp::And,
            exprs,
        } if exprs.len() == 1 => exprs[0],
        _ => sel.predicate,
    };
    let (subquery, negated, in_expr) = match ctx.query.expr(predicate) {
        ExprData::Exists { subquery, negated } => (*subquery, *negated, None),
        ExprData::InSubquery {
            expr,
            subquery,
            negated,
        } => (*subquery, *negated, Some(*expr)),
        ExprData::Unary {
            op: crate::UnaryOp::Not,
            expr,
        } => match ctx.query.expr(*expr) {
            ExprData::Exists { subquery, negated } => (*subquery, !negated, None),
            ExprData::InSubquery {
                expr: inner,
                subquery,
                negated,
            } => (*subquery, !negated, Some(*inner)),
            _ => return None,
        },
        _ => return None,
    };

    if in_expr.is_none() && exists_always_has_row(subquery, &ctx.query) {
        return Some(if negated {
            let predicate = ExprData::Literal(ScalarValue::Boolean(false)).add(&mut ctx.query);
            OperatorData::Selection(Selection {
                execution: crate::Execution::Logical,
                predicate,
                input: sel.input,
            })
            .add(&mut ctx.query)
        } else {
            sel.input
        });
    }

    if negated
        && in_expr.is_some()
        && !not_in_inputs_proven_non_null(sel.input, in_expr, subquery, ctx)
    {
        return None;
    }

    let join_type = if negated {
        JoinType::LeftAnti
    } else {
        JoinType::LeftSemi
    };

    // Build the join condition.
    let on = match in_expr {
        None => {
            // EXISTS: condition is always true (no predicate needed).
            ExprData::Literal(crate::ScalarValue::Boolean(true)).add(&mut ctx.query)
        }
        Some(lhs_expr) => {
            // IN: condition is lhs = first_column_of_subquery.
            let rhs_col = single_available_column(subquery, ctx);
            let rhs = ExprData::ColumnRef(rhs_col).add(&mut ctx.query);
            ExprData::Binary {
                op: BinaryOp::Eq,
                left: lhs_expr,
                right: rhs,
            }
            .add(&mut ctx.query)
        }
    };

    let join = OperatorData::Join(Join {
        execution: crate::Execution::Logical,
        join_type,
        on,
        outer: sel.input,
        inner: subquery,
    })
    .add(&mut ctx.query);

    Some(join)
}

/// Prove exactly one row without crossing an operator that can remove it.
fn exists_always_has_row(op: Operator, query: &crate::QueryContext) -> bool {
    let safe = Evaluation::Skip;
    match op.get(query) {
        OperatorData::Aggregation(aggregate) => {
            aggregate.keys.is_empty()
                && aggregate
                    .aggregates
                    .iter()
                    .all(|(_, expr)| safe.aggregate(expr, query))
                && safe.input(aggregate.input, query)
        }
        OperatorData::Projection(projection) => exists_always_has_row(projection.input, query),
        OperatorData::Rename(rename) => exists_always_has_row(rename.input, query),
        OperatorData::Map(map) => {
            map.computations
                .iter()
                .all(|(_, expr)| safe.expr(*expr, query))
                && exists_always_has_row(map.input, query)
        }
        OperatorData::Sort(sort) => {
            sort.keys.iter().all(|key| safe.expr(key.expr, query))
                && exists_always_has_row(sort.input, query)
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// Expression-level subquery lifting
// ---------------------------------------------------------------------------

/// Walks `expr` and for each subquery node found, inserts a join above `input`
/// and returns a replacement expression handle. Existing expression payloads
/// are left unchanged.
fn lift_subqueries_from_expr(
    expr: Expr,
    input: &mut Operator,
    ctx: &mut OptimizerContext,
) -> ExprRewrite {
    match ctx.query.expr(expr).clone() {
        ExprData::Exists { subquery, negated } => {
            if exists_always_has_row(subquery, &ctx.query) {
                return ExprRewrite::Replace(
                    ExprData::Literal(ScalarValue::Boolean(!negated)).add(&mut ctx.query),
                );
            }
            let mark_col = fresh_mark_column("exists_mark", ctx);
            let join_type = JoinType::LeftMark {
                marker: mark_col,
                nullable: false,
            };
            let on = ExprData::Literal(crate::ScalarValue::Boolean(true)).add(&mut ctx.query);
            let join = OperatorData::Join(Join {
                execution: crate::Execution::Logical,
                join_type,
                on,
                outer: *input,
                inner: subquery,
            })
            .add(&mut ctx.query);
            *input = join;

            // Replace the Exists expr with ColumnRef(mark_col), possibly negated.
            let col_ref = ExprData::ColumnRef(mark_col).add(&mut ctx.query);
            let replacement = if negated {
                ExprData::Unary {
                    op: crate::UnaryOp::Not,
                    expr: col_ref,
                }
                .add(&mut ctx.query)
            } else {
                col_ref
            };
            ExprRewrite::Replace(replacement)
        }
        ExprData::InSubquery {
            expr: lhs_expr,
            subquery,
            negated,
        } => {
            let mut lhs_expr = lhs_expr;
            lift_subqueries_from_expr(lhs_expr, input, ctx).apply_to(&mut lhs_expr);

            let rhs_col = single_available_column(subquery, ctx);
            let match_mark = fresh_mark_column("in_match_mark", ctx);
            let rhs_for_match = ExprData::ColumnRef(rhs_col).add(&mut ctx.query);
            let match_on = ExprData::Binary {
                op: BinaryOp::Eq,
                left: lhs_expr,
                right: rhs_for_match,
            }
            .add(&mut ctx.query);
            let match_join = OperatorData::Join(Join {
                execution: crate::Execution::Logical,
                join_type: JoinType::LeftMark {
                    marker: match_mark,
                    nullable: false,
                },
                on: match_on,
                outer: *input,
                inner: subquery,
            })
            .add(&mut ctx.query);
            *input = match_join;

            let unknown_mark = fresh_mark_column("in_unknown_mark", ctx);
            let lhs_is_null = ExprData::Unary {
                op: crate::UnaryOp::IsNull,
                expr: lhs_expr,
            }
            .add(&mut ctx.query);
            let rhs_for_unknown = ExprData::ColumnRef(rhs_col).add(&mut ctx.query);
            let rhs_is_null = ExprData::Unary {
                op: crate::UnaryOp::IsNull,
                expr: rhs_for_unknown,
            }
            .add(&mut ctx.query);
            let unknown_on = ExprData::Nary {
                op: crate::NaryOp::Or,
                exprs: vec![lhs_is_null, rhs_is_null],
            }
            .add(&mut ctx.query);
            let unknown_join = OperatorData::Join(Join {
                execution: crate::Execution::Logical,
                join_type: JoinType::LeftMark {
                    marker: unknown_mark,
                    nullable: false,
                },
                on: unknown_on,
                outer: *input,
                inner: subquery,
            })
            .add(&mut ctx.query);
            *input = unknown_join;

            let match_ref = ExprData::ColumnRef(match_mark).add(&mut ctx.query);
            let unknown_ref = ExprData::ColumnRef(unknown_mark).add(&mut ctx.query);
            let true_expr = ExprData::Literal(ScalarValue::Boolean(true)).add(&mut ctx.query);
            let null_expr =
                ExprData::Literal(ScalarValue::Null(DataType::Boolean)).add(&mut ctx.query);
            let false_expr = ExprData::Literal(ScalarValue::Boolean(false)).add(&mut ctx.query);
            let in_result = ExprData::CaseWhen {
                when_then: vec![(match_ref, true_expr), (unknown_ref, null_expr)],
                else_expr: Some(false_expr),
            }
            .add(&mut ctx.query);
            let replacement = if negated {
                ExprData::Unary {
                    op: crate::UnaryOp::Not,
                    expr: in_result,
                }
                .add(&mut ctx.query)
            } else {
                in_result
            };
            ExprRewrite::Replace(replacement)
        }
        ExprData::ScalarSubquery { subquery } => {
            let scalar_col = single_available_column(subquery, ctx);
            let on = ExprData::Literal(crate::ScalarValue::Boolean(true)).add(&mut ctx.query);
            let join = OperatorData::Join(Join {
                execution: crate::Execution::Logical,
                join_type: JoinType::Single,
                on,
                outer: *input,
                inner: subquery,
            })
            .add(&mut ctx.query);
            *input = join;

            ExprRewrite::Replace(ExprData::ColumnRef(scalar_col).add(&mut ctx.query))
        }
        // Recurse into compound expressions.
        ExprData::Unary { op, expr: inner } => {
            let mut inner = inner;
            if lift_subqueries_from_expr(inner, input, ctx).apply_to(&mut inner) {
                ExprRewrite::Replace(ExprData::Unary { op, expr: inner }.add(&mut ctx.query))
            } else {
                ExprRewrite::Keep
            }
        }
        ExprData::Binary { op, left, right } => {
            let mut left = left;
            let mut right = right;
            let left_changed = lift_subqueries_from_expr(left, input, ctx).apply_to(&mut left);
            let right_changed = lift_subqueries_from_expr(right, input, ctx).apply_to(&mut right);
            let changed = left_changed || right_changed;
            if changed {
                ExprRewrite::Replace(ExprData::Binary { op, left, right }.add(&mut ctx.query))
            } else {
                ExprRewrite::Keep
            }
        }
        ExprData::Nary { op, exprs } => {
            let mut changed = false;
            let exprs = exprs
                .into_iter()
                .map(|mut e| {
                    changed |= lift_subqueries_from_expr(e, input, ctx).apply_to(&mut e);
                    e
                })
                .collect();
            if changed {
                ExprRewrite::Replace(ExprData::Nary { op, exprs }.add(&mut ctx.query))
            } else {
                ExprRewrite::Keep
            }
        }
        ExprData::CaseWhen {
            when_then,
            else_expr,
        } => {
            let mut changed = false;
            let when_then = when_then
                .into_iter()
                .map(|(mut when, mut then)| {
                    changed |= lift_subqueries_from_expr(when, input, ctx).apply_to(&mut when);
                    changed |= lift_subqueries_from_expr(then, input, ctx).apply_to(&mut then);
                    (when, then)
                })
                .collect();
            let else_expr = else_expr.map(|mut e| {
                changed |= lift_subqueries_from_expr(e, input, ctx).apply_to(&mut e);
                e
            });
            if changed {
                ExprRewrite::Replace(
                    ExprData::CaseWhen {
                        when_then,
                        else_expr,
                    }
                    .add(&mut ctx.query),
                )
            } else {
                ExprRewrite::Keep
            }
        }
        ExprData::ScalarFunction { function, args } => {
            let mut changed = false;
            let args = args
                .into_iter()
                .map(|mut arg| {
                    changed |= lift_subqueries_from_expr(arg, input, ctx).apply_to(&mut arg);
                    arg
                })
                .collect();
            if changed {
                ExprRewrite::Replace(
                    ExprData::ScalarFunction { function, args }.add(&mut ctx.query),
                )
            } else {
                ExprRewrite::Keep
            }
        }
        ExprData::Cast { expr: inner, ty } => {
            let mut inner = inner;
            if lift_subqueries_from_expr(inner, input, ctx).apply_to(&mut inner) {
                ExprRewrite::Replace(ExprData::Cast { expr: inner, ty }.add(&mut ctx.query))
            } else {
                ExprRewrite::Keep
            }
        }
        ExprData::Like {
            negated,
            expr: like_expr,
            pattern,
            case_insensitive,
        } => {
            let mut like_expr = like_expr;
            let mut pattern = pattern;
            let expr_changed =
                lift_subqueries_from_expr(like_expr, input, ctx).apply_to(&mut like_expr);
            let pattern_changed =
                lift_subqueries_from_expr(pattern, input, ctx).apply_to(&mut pattern);
            let changed = expr_changed || pattern_changed;
            if changed {
                ExprRewrite::Replace(
                    ExprData::Like {
                        negated,
                        expr: like_expr,
                        pattern,
                        case_insensitive,
                    }
                    .add(&mut ctx.query),
                )
            } else {
                ExprRewrite::Keep
            }
        }
        ExprData::Literal(_) | ExprData::ColumnRef(_) => ExprRewrite::Keep,
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Returns the single available column of `subquery`, asserting there is exactly one.
fn single_available_column(subquery: Operator, ctx: &mut OptimizerContext) -> Column {
    let cols = ctx
        .analyses
        .get::<AvailableColumns>(&ctx.query, subquery)
        .expect("subquery available columns");
    assert_eq!(
        cols.len(),
        1,
        "subquery must expose exactly one column for IN/ScalarSubquery, got {}",
        cols.len()
    );
    cols[0]
}

/// Allocates a fresh boolean mark column.
fn fresh_mark_column(name: &str, ctx: &mut OptimizerContext) -> Column {
    ColumnData::new(name, DataType::Boolean).add(&mut ctx.query)
}

fn not_in_inputs_proven_non_null(
    outer_input: Operator,
    lhs_expr: Option<Expr>,
    subquery: Operator,
    ctx: &mut OptimizerContext,
) -> bool {
    let Some(lhs_expr) = lhs_expr else {
        return true;
    };
    expr_proven_non_null(lhs_expr, outer_input, ctx)
        && column_proven_non_null(single_available_column(subquery, ctx), subquery, ctx)
}

fn expr_proven_non_null(expr: Expr, input: Operator, ctx: &mut OptimizerContext) -> bool {
    match expr.get(&ctx.query) {
        ExprData::Literal(ScalarValue::Null(_)) => false,
        ExprData::Literal(_) => true,
        ExprData::ColumnRef(column) => column_proven_non_null(*column, input, ctx),
        ExprData::Unary {
            op: crate::UnaryOp::IsNull | crate::UnaryOp::IsNotNull,
            ..
        } => true,
        ExprData::Binary {
            op: BinaryOp::IsNotDistinctFrom,
            ..
        }
        | ExprData::Exists { .. }
        | ExprData::InSubquery { .. }
        | ExprData::Like { .. } => true,
        _ => false,
    }
}

fn column_proven_non_null(column: Column, input: Operator, ctx: &mut OptimizerContext) -> bool {
    ctx.analyses
        .get::<ColumnNullability>(&ctx.query, input)
        .ok()
        .and_then(|columns| {
            columns
                .into_iter()
                .find_map(|(candidate, nullable)| (candidate == column).then_some(!nullable))
        })
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BinaryOp, ColumnData, ExprData, JoinType, OperatorData, Output, Projection, QueryContext,
        Scan, Selection, TableRef,
        optimize::{PassManager, PassResult, QueryPass},
    };
    use arrow_schema::DataType;

    fn run_pass(ctx: QueryContext) -> QueryContext {
        let mut opt = crate::test_optimizer_context(ctx);
        let mut pm = PassManager::new();
        pm.add_pass(SubqueryToJoin);
        pm.run(&mut opt).unwrap();
        if let Some(root) = opt.query.root() {
            let resolved = opt.rewrites.resolve(root);
            opt.query.set_root(resolved);
        }
        opt.into_query()
    }

    #[test]
    fn only_bare_exists_can_discard_a_proven_scalar_aggregate() {
        let mut query = QueryContext::new();
        let value = ColumnData::new("n", DataType::Int64).add(&mut query);
        let flag = ColumnData::new("flag", DataType::Boolean).add(&mut query);
        let empty = OperatorData::ConstScan(crate::ConstScan {
            execution: crate::Execution::Logical,
            columns: vec![],
            rows: vec![],
        })
        .add(&mut query);
        let input = OperatorData::ConstScan(crate::ConstScan {
            execution: crate::Execution::Logical,
            columns: vec![],
            rows: vec![vec![]],
        })
        .add(&mut query);
        let scalar = OperatorData::Aggregation(crate::Aggregation {
            execution: crate::Execution::Logical,
            keys: vec![],
            aggregates: vec![(value, crate::AggregateExpr::CountStar)],
            input: empty,
        })
        .add(&mut query);
        let false_expr = ExprData::Literal(ScalarValue::Boolean(false)).add(&mut query);
        let having = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate: false_expr,
            input: scalar,
        })
        .add(&mut query);
        let limit = OperatorData::Limit(crate::Limit {
            execution: crate::Execution::Logical,
            fetch: Some(0),
            offset: 0,
            input: scalar,
        })
        .add(&mut query);
        let unproved = query.add_scan(TableRef::bare("unknown_provider"), vec![]);
        let unproved_scalar = OperatorData::Aggregation(crate::Aggregation {
            execution: crate::Execution::Logical,
            keys: vec![],
            aggregates: vec![(value, crate::AggregateExpr::CountStar)],
            input: unproved,
        })
        .add(&mut query);

        for negated in [false, true] {
            let expr = ExprData::Exists {
                subquery: scalar,
                negated,
            }
            .add(&mut query);
            let root = OperatorData::Map(crate::Map {
                execution: crate::Execution::Logical,
                computations: vec![(flag, expr)],
                input,
            })
            .add(&mut query);
            query.set_root(root);
            let rewritten = run_pass(query.clone());
            let OperatorData::Map(map) = rewritten.root().unwrap().get(&rewritten) else {
                panic!("expected Map")
            };
            assert_eq!(map.input, input);
            assert!(
                matches!(map.computations[0].1.get(&rewritten), ExprData::Literal(ScalarValue::Boolean(v)) if *v != negated)
            );
        }

        let lhs = ExprData::Literal(ScalarValue::Int64(1)).add(&mut query);
        let predicates = [
            ExprData::InSubquery {
                expr: lhs,
                subquery: scalar,
                negated: false,
            },
            ExprData::Exists {
                subquery: having,
                negated: false,
            },
            ExprData::Exists {
                subquery: limit,
                negated: false,
            },
            ExprData::Exists {
                subquery: unproved_scalar,
                negated: false,
            },
        ];
        for predicate in predicates {
            let predicate = predicate.add(&mut query);
            let root = OperatorData::Selection(Selection {
                execution: crate::Execution::Logical,
                predicate,
                input,
            })
            .add(&mut query);
            query.set_root(root);
            let rewritten = run_pass(query.clone());
            assert!(
                matches!(rewritten.root().unwrap().get(&rewritten), OperatorData::Join(join) if join.join_type == JoinType::LeftSemi)
            );
        }
    }

    /// EXISTS subquery as direct Selection predicate → LeftSemi join.
    #[test]
    fn exists_direct_selection_becomes_semi_join() {
        let mut ctx = QueryContext::new();
        let uid = ColumnData::new("uid", DataType::Int64).add(&mut ctx);
        let oid = ColumnData::new("oid", DataType::Int64).add(&mut ctx);

        let users = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("users"),
            columns: vec![uid],
        })
        .add(&mut ctx);
        let orders = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("orders"),
            columns: vec![oid],
        })
        .add(&mut ctx);

        let exists = ExprData::Exists {
            subquery: orders,
            negated: false,
        }
        .add(&mut ctx);
        let sel = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate: exists,
            input: users,
        })
        .add(&mut ctx);
        let out = OperatorData::Output(Output {
            execution: crate::Execution::Logical,
            input: sel,
        })
        .add(&mut ctx);
        ctx.set_root(out);

        let ctx = run_pass(ctx);

        // Root → Output → Join(LeftSemi)
        let root = ctx.root().unwrap();
        let OperatorData::Output(o) = ctx.operator(root) else {
            panic!()
        };
        let OperatorData::Join(j) = ctx.operator(o.input) else {
            panic!("expected join, got {:?}", ctx.operator(o.input))
        };
        assert_eq!(j.join_type, JoinType::LeftSemi);
    }

    /// NOT EXISTS → LeftAnti join.
    #[test]
    fn not_exists_direct_selection_becomes_anti_join() {
        let mut ctx = QueryContext::new();
        let uid = ColumnData::new("uid", DataType::Int64).add(&mut ctx);
        let oid = ColumnData::new("oid", DataType::Int64).add(&mut ctx);

        let users = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("users"),
            columns: vec![uid],
        })
        .add(&mut ctx);
        let orders = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("orders"),
            columns: vec![oid],
        })
        .add(&mut ctx);

        let exists = ExprData::Exists {
            subquery: orders,
            negated: true,
        }
        .add(&mut ctx);
        let sel = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate: exists,
            input: users,
        })
        .add(&mut ctx);
        ctx.set_root(sel);

        let ctx = run_pass(ctx);

        let root = ctx.root().unwrap();
        let OperatorData::Join(j) = ctx.operator(root) else {
            panic!()
        };
        assert_eq!(j.join_type, JoinType::LeftAnti);
    }

    /// IN subquery as direct Selection predicate → LeftSemi join with equality condition.
    #[test]
    fn in_subquery_direct_selection_becomes_semi_join_with_eq() {
        let mut ctx = QueryContext::new();
        let uid = ColumnData::new("uid", DataType::Int64).add(&mut ctx);
        let oid = ColumnData::new("oid", DataType::Int64).add(&mut ctx);

        let users = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("users"),
            columns: vec![uid],
        })
        .add(&mut ctx);
        let orders = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("orders"),
            columns: vec![oid],
        })
        .add(&mut ctx);

        let uid_ref = ExprData::ColumnRef(uid).add(&mut ctx);
        let in_sub = ExprData::InSubquery {
            expr: uid_ref,
            subquery: orders,
            negated: false,
        }
        .add(&mut ctx);
        let sel = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate: in_sub,
            input: users,
        })
        .add(&mut ctx);
        ctx.set_root(sel);

        let ctx = run_pass(ctx);

        let root = ctx.root().unwrap();
        let OperatorData::Join(j) = ctx.operator(root) else {
            panic!()
        };
        assert_eq!(j.join_type, JoinType::LeftSemi);
        // Condition should be an equality.
        let ExprData::Binary { op, .. } = ctx.expr(j.on) else {
            panic!()
        };
        assert_eq!(*op, BinaryOp::Eq);
    }

    /// Nullable NOT IN cannot be lowered to an anti join. If the RHS contains
    /// NULL and no equal match, SQL evaluates NOT IN to UNKNOWN, while a plain
    /// anti join would incorrectly keep the outer row.
    #[test]
    fn nullable_not_in_direct_selection_remains_subquery() {
        let mut ctx = QueryContext::new();
        let uid = ColumnData::new("uid", DataType::Int64).add(&mut ctx);
        let oid = ColumnData::new("oid", DataType::Int64).add(&mut ctx);

        let users = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("users"),
            columns: vec![uid],
        })
        .add(&mut ctx);
        let orders = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("orders"),
            columns: vec![oid],
        })
        .add(&mut ctx);

        let uid_ref = ExprData::ColumnRef(uid).add(&mut ctx);
        let not_in = ExprData::InSubquery {
            expr: uid_ref,
            subquery: orders,
            negated: true,
        }
        .add(&mut ctx);
        let sel = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate: not_in,
            input: users,
        })
        .add(&mut ctx);
        ctx.set_root(sel);

        let ctx = run_pass(ctx);

        let root = ctx.root().unwrap();
        let OperatorData::Selection(sel) = ctx.operator(root) else {
            panic!("expected unchanged selection, got {:?}", ctx.operator(root))
        };
        assert!(matches!(
            ctx.expr(sel.predicate),
            ExprData::InSubquery { negated: true, .. }
        ));
    }

    /// NOT IN may become an anti join only after both sides are proven non-null.
    /// The outer and inner IS NOT NULL filters model the nullability proof the
    /// pass uses to avoid SQL UNKNOWN cases.
    #[test]
    fn non_null_not_in_direct_selection_becomes_anti_join() {
        let mut ctx = QueryContext::new();
        let uid = ColumnData::new("uid", DataType::Int64).add(&mut ctx);
        let oid = ColumnData::new("oid", DataType::Int64).add(&mut ctx);

        let users = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("users"),
            columns: vec![uid],
        })
        .add(&mut ctx);
        let uid_ref_for_filter = ExprData::ColumnRef(uid).add(&mut ctx);
        let uid_not_null = ExprData::Unary {
            op: crate::UnaryOp::IsNotNull,
            expr: uid_ref_for_filter,
        }
        .add(&mut ctx);
        let users_non_null = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate: uid_not_null,
            input: users,
        })
        .add(&mut ctx);

        let orders = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("orders"),
            columns: vec![oid],
        })
        .add(&mut ctx);
        let oid_ref_for_filter = ExprData::ColumnRef(oid).add(&mut ctx);
        let oid_not_null = ExprData::Unary {
            op: crate::UnaryOp::IsNotNull,
            expr: oid_ref_for_filter,
        }
        .add(&mut ctx);
        let orders_non_null = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate: oid_not_null,
            input: orders,
        })
        .add(&mut ctx);

        let uid_ref = ExprData::ColumnRef(uid).add(&mut ctx);
        let not_in = ExprData::InSubquery {
            expr: uid_ref,
            subquery: orders_non_null,
            negated: true,
        }
        .add(&mut ctx);
        let sel = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate: not_in,
            input: users_non_null,
        })
        .add(&mut ctx);
        ctx.set_root(sel);

        let ctx = run_pass(ctx);

        let root = ctx.root().unwrap();
        let OperatorData::Join(j) = ctx.operator(root) else {
            panic!("expected anti join, got {:?}", ctx.operator(root))
        };
        assert_eq!(j.join_type, JoinType::LeftAnti);
    }

    /// Expression-context IN needs SQL's TRUE/FALSE/UNKNOWN result, so it is
    /// lifted to explicit match/unknown mark joins plus a CASE expression.
    #[test]
    fn in_subquery_in_map_becomes_null_aware_mark_join_expression() {
        let mut ctx = QueryContext::new();
        let uid = ColumnData::new("uid", DataType::Int64).add(&mut ctx);
        let oid = ColumnData::new("oid", DataType::Int64).add(&mut ctx);
        let flag = ColumnData::new("flag", DataType::Boolean).add(&mut ctx);

        let users = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("users"),
            columns: vec![uid],
        })
        .add(&mut ctx);
        let orders = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("orders"),
            columns: vec![oid],
        })
        .add(&mut ctx);

        let uid_ref = ExprData::ColumnRef(uid).add(&mut ctx);
        let in_sub = ExprData::InSubquery {
            expr: uid_ref,
            subquery: orders,
            negated: false,
        }
        .add(&mut ctx);
        let map = OperatorData::Map(crate::Map {
            execution: crate::Execution::Logical,
            computations: vec![(flag, in_sub)],
            input: users,
        })
        .add(&mut ctx);
        ctx.set_root(map);

        let ctx = run_pass(ctx);

        let root = ctx.root().unwrap();
        let OperatorData::Map(m) = ctx.operator(root) else {
            panic!()
        };
        let OperatorData::Join(unknown_join) = ctx.operator(m.input) else {
            panic!("expected mark join, got {:?}", ctx.operator(m.input))
        };
        assert!(matches!(
            unknown_join.join_type,
            JoinType::LeftMark {
                nullable: false,
                ..
            }
        ));
        let OperatorData::Join(match_join) = ctx.operator(unknown_join.outer) else {
            panic!("expected nested match mark join")
        };
        assert!(matches!(
            match_join.join_type,
            JoinType::LeftMark {
                nullable: false,
                ..
            }
        ));
        assert!(matches!(
            ctx.expr(match_join.on),
            ExprData::Binary {
                op: BinaryOp::Eq,
                ..
            }
        ));
        let ExprData::Nary {
            op: crate::NaryOp::Or,
            ..
        } = ctx.expr(unknown_join.on)
        else {
            panic!("expected unknown marker OR predicate")
        };
        let (_, expr) = m.computations[0];
        assert!(matches!(ctx.expr(expr), ExprData::CaseWhen { .. }));
    }

    /// EXISTS inside a Map computation (non-direct context) → Mark join.
    #[test]
    fn exists_in_map_becomes_mark_join() {
        let mut ctx = QueryContext::new();
        let uid = ColumnData::new("uid", DataType::Int64).add(&mut ctx);
        let oid = ColumnData::new("oid", DataType::Int64).add(&mut ctx);
        let flag = ColumnData::new("flag", DataType::Boolean).add(&mut ctx);

        let users = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("users"),
            columns: vec![uid],
        })
        .add(&mut ctx);
        let orders = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("orders"),
            columns: vec![oid],
        })
        .add(&mut ctx);

        let exists = ExprData::Exists {
            subquery: orders,
            negated: false,
        }
        .add(&mut ctx);
        let map = OperatorData::Map(crate::Map {
            execution: crate::Execution::Logical,
            computations: vec![(flag, exists)],
            input: users,
        })
        .add(&mut ctx);
        ctx.set_root(map);

        let ctx = run_pass(ctx);

        let root = ctx.root().unwrap();
        let OperatorData::Map(m) = ctx.operator(root) else {
            panic!()
        };
        // The map's input should now be a Mark join.
        let OperatorData::Join(j) = ctx.operator(m.input) else {
            panic!()
        };
        assert!(matches!(
            j.join_type,
            JoinType::LeftMark {
                nullable: false,
                ..
            }
        ));
        // The computation expr should now be a ColumnRef to the mark column.
        let (_, expr) = m.computations[0];
        assert!(matches!(ctx.expr(expr), ExprData::ColumnRef(_)));
        assert!(matches!(ctx.expr(exists), ExprData::Exists { .. }));
    }

    /// ScalarSubquery → Single join; expression replaced with ColumnRef.
    #[test]
    fn scalar_subquery_becomes_single_join() {
        let mut ctx = QueryContext::new();
        let uid = ColumnData::new("uid", DataType::Int64).add(&mut ctx);
        let total = ColumnData::new("total", DataType::Float64).add(&mut ctx);

        let users = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("users"),
            columns: vec![uid],
        })
        .add(&mut ctx);
        // Subquery exposes exactly one column.
        let agg_col = ColumnData::new("agg", DataType::Float64).add(&mut ctx);
        let sub_scan = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("orders"),
            columns: vec![agg_col],
        })
        .add(&mut ctx);
        let proj = OperatorData::Projection(Projection {
            execution: crate::Execution::Logical,
            columns: vec![agg_col],
            input: sub_scan,
        })
        .add(&mut ctx);

        let scalar_sub = ExprData::ScalarSubquery { subquery: proj }.add(&mut ctx);
        let map = OperatorData::Map(crate::Map {
            execution: crate::Execution::Logical,
            computations: vec![(total, scalar_sub)],
            input: users,
        })
        .add(&mut ctx);
        ctx.set_root(map);

        let ctx = run_pass(ctx);

        let root = ctx.root().unwrap();
        let OperatorData::Map(m) = ctx.operator(root) else {
            panic!()
        };
        let OperatorData::Join(j) = ctx.operator(m.input) else {
            panic!()
        };
        assert_eq!(j.join_type, JoinType::Single);
        let (_, expr) = m.computations[0];
        assert!(matches!(ctx.expr(expr), ExprData::ColumnRef(_)));
    }

    /// Plan with no subqueries is unchanged.
    #[test]
    fn no_subquery_is_unchanged() {
        let mut ctx = QueryContext::new();
        let id = ColumnData::new("id", DataType::Int64).add(&mut ctx);
        let scan = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("t"),
            columns: vec![id],
        })
        .add(&mut ctx);
        ctx.set_root(scan);

        let mut opt = crate::test_optimizer_context(ctx.clone());
        let result = SubqueryToJoin.run(&mut opt).unwrap();
        assert_eq!(result, PassResult::Unchanged);
    }
}
