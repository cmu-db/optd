//! Extra evaluation allowed when deriving bindings below a mark join.

use std::collections::{HashMap, HashSet};

use arrow_schema::DataType;
use chrono::{Months, NaiveDate};

use crate::{
    AggregateExpr, AggregateFunction, BinaryOp, Expr, ExprData, JoinType, Operator, OperatorData,
    OptimizerContext, QueryContext, Relation, ScalarValue, expr_used_columns,
    optimize::{OptimizeResult, subquery_safety::Evaluation},
};

use super::{DependentJoinSite, available_columns_for, split_conjuncts};

/// The ordinary partition checks still prove scalar cardinality and closure.
/// Here every expression must also be safe on keys the original filter can reject.
pub(super) fn total(input: Operator, ctx: &OptimizerContext) -> bool {
    let q = &ctx.query;
    match input.get(q) {
        OperatorData::Projection(p) => total(p.input, ctx),
        OperatorData::Rename(r) => total(r.input, ctx),
        OperatorData::Map(m) => {
            m.computations
                .iter()
                .all(|(_, e)| Evaluation::Skip.expr(*e, q) || float_scale(*e, q))
                && total(m.input, ctx)
        }
        OperatorData::Selection(s) => {
            split_conjuncts(s.predicate, q).into_iter().all(|e| {
                Evaluation::Skip.expr(e, q) || date_comparison(e, q) || literal_prefix(e, q)
            }) && total(s.input, ctx)
        }
        OperatorData::Aggregation(a) => {
            a.keys.is_empty() && a.aggregates.iter().all(|(_, agg)| {
                Evaluation::Skip.aggregate(agg, q)
                    || ctx.wrapping_sum && matches!(agg, AggregateExpr::Func { func: AggregateFunction::Sum, arg, distinct: false }
                        if numeric_column(*arg, q))
            }) && total(a.input, ctx)
        }
        OperatorData::Join(j) if j.join_type == JoinType::Single => {
            Evaluation::Skip.expr(j.on, q) && total(j.outer, ctx) && total(j.inner, ctx)
        }
        _ => Evaluation::Skip.input(input, q),
    }
}

/// Require a single comparison followed by a projection that drops the scalar.
/// A shared projection is fine (both IN marks read it); a shared scalar is not.
pub(super) fn safe_consumers(
    site: &DependentJoinSite,
    ctx: &mut OptimizerContext,
) -> OptimizeResult<bool> {
    let Some(root) = ctx.query.root() else {
        return Ok(false);
    };
    if root == site.join {
        return Ok(true);
    }
    let values = available_columns_for(ctx, site.inner)?;
    let [value] = values.as_slice() else {
        return Ok(false);
    };
    let q = &ctx.query;
    let mut parents = HashMap::<Operator, Vec<Operator>>::new();
    let mut seen = HashSet::new();
    let mut stack = vec![root];
    // Cut only at the scalar itself: its inputs have separate domain checks.
    // Every other edge, including both sides of every enclosing mark, matters.
    while let Some(op) = stack.pop() {
        if op != site.join && seen.insert(op) {
            for input in op.get(q).inputs() {
                parents.entry(input).or_default().push(op);
                stack.push(input);
            }
        }
    }
    let Some([filter]) = parents.get(&site.join).map(Vec::as_slice) else {
        return Ok(false);
    };
    let OperatorData::Selection(selection) = filter.get(q) else {
        return Ok(false);
    };
    let Some([project]) = parents.get(filter).map(Vec::as_slice) else {
        return Ok(false);
    };
    if !matches!(project.get(q), OperatorData::Projection(p) if !p.columns.contains(value)) {
        return Ok(false);
    }

    let mut compared = false;
    for expr in split_conjuncts(selection.predicate, q) {
        let Ok(columns) = expr_used_columns(q, &mut ctx.analyses, expr) else {
            return Ok(false);
        };
        if !columns.contains(value) {
            if !Evaluation::Skip.expr(expr, q) {
                return Ok(false);
            }
            continue;
        }
        let ExprData::Binary {
            op: BinaryOp::Gt,
            left,
            right,
        } = expr.get(q)
        else {
            return Ok(false);
        };
        if compared || !matches!(right.get(q), ExprData::ColumnRef(c) if c == value) {
            return Ok(false);
        }
        let operand = match left.get(q) {
            ExprData::Cast {
                expr,
                ty: DataType::Float64,
            } if numeric_column(*expr, q) => *expr,
            _ => *left,
        };
        if !matches!(operand.get(q), ExprData::ColumnRef(c) if c != value) {
            return Ok(false);
        }
        compared = true;
    }

    // The filter was proved above. All other reachable work must be safe
    // even when a different join order changes which batches get pulled.
    Ok(compared
        && seen
            .into_iter()
            .all(|op| op == *filter || safe_context_node(op, q)))
}

fn safe_context_node(op: Operator, q: &QueryContext) -> bool {
    match op.get(q) {
        OperatorData::Scan(_) => q.is_repeatable_scan(op),
        OperatorData::CrossProduct(_) | OperatorData::Projection(_) | OperatorData::Output(_) => {
            true
        }
        OperatorData::Sort(sort) => sort.keys.iter().all(|k| Evaluation::Skip.expr(k.expr, q)),
        OperatorData::Join(j) => {
            matches!(j.join_type, JoinType::LeftMark { .. }) && Evaluation::Skip.expr(j.on, q)
        }
        OperatorData::Selection(s) => split_conjuncts(s.predicate, q)
            .into_iter()
            .all(|e| Evaluation::Skip.expr(e, q) || string_literal_equality(e, q)),
        _ => false,
    }
}

fn string_literal_equality(expr: Expr, q: &QueryContext) -> bool {
    let ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    } = expr.get(q)
    else {
        return false;
    };
    matches!(left.get(q), ExprData::ColumnRef(c) if c.get(q).ty == DataType::Utf8View)
        && matches!(right.get(q), ExprData::Cast { expr, ty: DataType::Utf8View }
            if matches!(expr.get(q), ExprData::Literal(ScalarValue::Utf8(_))))
}

fn numeric_column(expr: Expr, q: &QueryContext) -> bool {
    matches!(expr.get(q), ExprData::ColumnRef(c) if matches!(c.get(q).ty, DataType::Int64 | DataType::Decimal128(..)))
}

fn float_scale(expr: Expr, q: &QueryContext) -> bool {
    matches!(expr.get(q), ExprData::Binary { op: BinaryOp::Multiply, left, right }
        if matches!(left.get(q), ExprData::Literal(ScalarValue::Float64(_)))
        && matches!(right.get(q), ExprData::Cast { expr, ty: DataType::Float64 } if numeric_column(*expr, q)))
}

fn date_comparison(expr: Expr, q: &QueryContext) -> bool {
    let ExprData::Binary {
        op: BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq,
        left,
        right,
    } = expr.get(q)
    else {
        return false;
    };
    if !matches!(left.get(q), ExprData::ColumnRef(c) if c.get(q).ty == DataType::Date32) {
        return false;
    }
    let (date, months) = match right.get(q) {
        ExprData::Binary {
            op: BinaryOp::Add,
            left,
            right,
        } => {
            let ExprData::Literal(ScalarValue::IntervalMonthDayNano {
                months,
                days: 0,
                nanoseconds: 0,
            }) = right.get(q)
            else {
                return false;
            };
            (*left, *months)
        }
        _ => (*right, 0),
    };
    let ExprData::Cast {
        expr,
        ty: DataType::Date32,
    } = date.get(q)
    else {
        return false;
    };
    let ExprData::Literal(ScalarValue::Utf8(text)) = expr.get(q) else {
        return false;
    };
    text.len() == 10
        && months >= 0
        && text.parse::<NaiveDate>().is_ok_and(|date| {
            date.to_string() == *text
                && date
                    .checked_add_months(Months::new(months as u32))
                    .is_some()
        })
}

fn literal_prefix(expr: Expr, q: &QueryContext) -> bool {
    let ExprData::Like {
        expr,
        pattern,
        case_insensitive: false,
        ..
    } = expr.get(q)
    else {
        return false;
    };
    let ExprData::Cast {
        expr: pattern,
        ty: DataType::Utf8View,
    } = pattern.get(q)
    else {
        return false;
    };
    matches!(expr.get(q), ExprData::ColumnRef(c) if c.get(q).ty == DataType::Utf8View)
        && matches!(pattern.get(q), ExprData::Literal(ScalarValue::Utf8(text))
            if text.strip_suffix('%').is_some_and(|prefix| !prefix.contains(['%', '_', '\\'])))
}
