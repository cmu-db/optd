//! Reduce outer joins before routing WHERE and ON conjuncts to their inputs.

use super::{holistic_unnesting::ColumnRewrite, subquery_safety::Evaluation};
use crate::{
    AvailableColumns, BinaryOp, Column, Expr, ExprData, JoinType, NaryOp, Operator, OperatorData,
    OptimizerContext, QueryContext, ScalarValue, Selection, UnaryOp, expr_used_columns,
    optimize::{OperatorRewrite, OptimizeResult, Pass, Rewrite},
};

mod bounds;
mod empty;
mod grouping;

pub struct PredicatePushdown;

impl Pass for PredicatePushdown {
    fn name(&self) -> &'static str {
        "PredicatePushdown"
    }
}

impl OperatorRewrite for PredicatePushdown {
    fn direction(&self) -> crate::optimize::Direction {
        crate::optimize::Direction::TopDown
    }

    fn rewrite(&mut self, op: Operator, ctx: &mut OptimizerContext) -> OptimizeResult<Rewrite> {
        if let Some(rewrite) = empty::fold(op, ctx) {
            return Ok(rewrite);
        }
        let (input, predicate) = match op.get(&ctx.query) {
            OperatorData::Aggregation(group) => {
                return Ok(grouping::collapse(group, &ctx.query, &mut ctx.analyses));
            }
            OperatorData::Selection(sel) => {
                if let OperatorData::Aggregation(group) = sel.input.get(&ctx.query) {
                    return Ok(grouping::push(group.clone(), sel.predicate, ctx));
                }
                (sel.input, Some(sel.predicate))
            }
            OperatorData::Join(_) => (op, None),
            _ => return Ok(Rewrite::Keep),
        };
        // Moving a filter can read more batches from its own input or skip the
        // other input entirely. Check the whole subtree, not just the predicate.
        if !Evaluation::Skip.input(op, &ctx.query) {
            return Ok(Rewrite::Keep);
        }
        let (original, existing_on, outer, inner) = match (input.get(&ctx.query).clone(), predicate)
        {
            (OperatorData::Join(j), _) => (j.join_type, Some(j.on), j.outer, j.inner),
            (OperatorData::CrossProduct(cp), _) => (JoinType::Inner, None, cp.outer, cp.inner),
            (OperatorData::Selection(sel), Some(filter)) => {
                return Ok(Rewrite::Replace(wrap_selection(
                    vec![sel.predicate, filter],
                    sel.input,
                    &mut ctx.query,
                )));
            }
            (node @ (OperatorData::Projection(_) | OperatorData::Rename(_)), Some(filter)) => {
                return Ok(push_through_columns(node, filter, ctx));
            }
            _ => return Ok(Rewrite::Keep),
        };

        let (Ok(outer_cols), Ok(inner_cols)) = (
            ctx.analyses.get::<AvailableColumns>(&ctx.query, outer),
            ctx.analyses.get::<AvailableColumns>(&ctx.query, inner),
        ) else {
            return Ok(Rewrite::Keep);
        };

        let join_type = predicate.map_or_else(
            || original.clone(),
            |p| reduce_join(&original, p, &outer_cols, &inner_cols, &ctx.query),
        );
        let conjuncts = predicate
            .into_iter()
            .flat_map(|p| split_conjuncts(p, &ctx.query));
        let mut push_outer: Vec<Expr> = Vec::new();
        let mut push_inner: Vec<Expr> = Vec::new();
        let mut keep: Vec<Expr> = Vec::new();

        let mut on = Vec::new();
        for c in existing_on
            .into_iter()
            .flat_map(|p| split_conjuncts(p, &ctx.query))
        {
            let Ok(used) = expr_used_columns(&ctx.query, &mut ctx.analyses, c) else {
                return Ok(Rewrite::Keep);
            };
            if !used.is_empty()
                && matches!(join_type, JoinType::Inner | JoinType::RightOuter)
                && used.iter().all(|col| outer_cols.contains(col))
            {
                push_outer.push(c);
            } else if !used.is_empty()
                && matches!(join_type, JoinType::Inner | JoinType::LeftOuter)
                && used.iter().all(|col| inner_cols.contains(col))
            {
                push_inner.push(c);
            } else {
                on.push(c);
            }
        }
        let mut on_changed = !push_outer.is_empty() || !push_inner.is_empty();
        for c in conjuncts {
            let Ok(used) = expr_used_columns(&ctx.query, &mut ctx.analyses, c) else {
                return Ok(Rewrite::Keep);
            };
            let refs_outer = used.iter().all(|col| outer_cols.contains(col));
            let refs_inner = used.iter().all(|col| inner_cols.contains(col));
            let refs_join_inputs = used
                .iter()
                .all(|col| outer_cols.contains(col) || inner_cols.contains(col));

            if refs_outer && can_push_outer(&join_type) {
                push_outer.push(c);
            } else if refs_inner && can_push_inner(&join_type) {
                push_inner.push(c);
            } else if refs_join_inputs && can_push_into_join(&join_type) {
                on.push(c);
                on_changed = true;
            } else {
                keep.push(c);
            }
        }

        if original == join_type && !on_changed && push_outer.is_empty() && push_inner.is_empty() {
            let OperatorData::Join(join) = op.get(&ctx.query).clone() else {
                return Ok(Rewrite::Keep);
            };
            (push_outer, push_inner) = bounds::infer(&join, &outer_cols, &inner_cols, ctx);
            if push_outer.is_empty() && push_inner.is_empty() {
                return Ok(Rewrite::Keep);
            }
        }

        let new_outer = wrap_selection(push_outer, outer, &mut ctx.query);
        let new_inner = wrap_selection(push_inner, inner, &mut ctx.query);

        let new_on = if !on_changed {
            existing_on
        } else if on.is_empty() {
            Some(ExprData::Literal(ScalarValue::Boolean(true)).add(&mut ctx.query))
        } else {
            Some(make_and(on, &mut ctx.query))
        };
        let new_join_input = match new_on {
            Some(on) => OperatorData::Join(crate::Join {
                execution: crate::Execution::Logical,
                join_type,
                on,
                outer: new_outer,
                inner: new_inner,
            }),
            None => OperatorData::CrossProduct(crate::CrossProduct {
                execution: crate::Execution::Logical,
                outer: new_outer,
                inner: new_inner,
            }),
        }
        .add(&mut ctx.query);

        Ok(Rewrite::Replace(wrap_selection(
            keep,
            new_join_input,
            &mut ctx.query,
        )))
    }
}

fn push_through_columns(
    node: OperatorData,
    predicate: Expr,
    ctx: &mut OptimizerContext,
) -> Rewrite {
    let Ok(used) = expr_used_columns(&ctx.query, &mut ctx.analyses, predicate) else {
        return Rewrite::Keep;
    };
    let predicate = match &node {
        OperatorData::Projection(p) if used.iter().all(|c| p.columns.contains(c)) => predicate,
        OperatorData::Rename(r) => {
            let rewrite = ColumnRewrite {
                repr: r.defs.iter().copied().collect(),
            };
            let Ok(available) = ctx.analyses.get::<AvailableColumns>(&ctx.query, r.input) else {
                return Rewrite::Keep;
            };
            if !used.iter().all(|c| {
                rewrite.repr.get(c).is_some_and(|source| {
                    available.contains(source)
                        && ctx.query.column(*source).ty == ctx.query.column(*c).ty
                })
            }) {
                return Rewrite::Keep;
            }
            rewrite.rewrite_expr(predicate, &mut ctx.query)
        }
        _ => return Rewrite::Keep,
    };
    let rewritten = node.map_inputs(|input| wrap_selection(vec![predicate], input, &mut ctx.query));
    Rewrite::Replace(rewritten.add(&mut ctx.query))
}

fn reduce_join(
    kind: &JoinType,
    predicate: Expr,
    left: &[Column],
    right: &[Column],
    q: &QueryContext,
) -> JoinType {
    use JoinType::*;
    let rejects = |side| rejects_nulls(predicate, side, q);
    match kind {
        LeftOuter if rejects(right) => Inner,
        RightOuter if rejects(left) => Inner,
        FullOuter => match (rejects(left), rejects(right)) {
            (true, true) => Inner,
            (true, false) => LeftOuter,
            (false, true) => RightOuter,
            (false, false) => FullOuter,
        },
        _ => kind.clone(),
    }
}

// TRUE is impossible, not necessarily FALSE: a strict comparison may yield UNKNOWN.
fn rejects_nulls(predicate: Expr, side: &[Column], q: &QueryContext) -> bool {
    let null = |e: Expr| matches!(e.get(q), ExprData::ColumnRef(c) if side.contains(c));
    let rejects = |&e| rejects_nulls(e, side, q);
    match predicate.get(q) {
        ExprData::Unary {
            op: UnaryOp::IsNotNull,
            expr,
        } => null(*expr),
        ExprData::Binary {
            op:
                BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
                | BinaryOp::Lt
                | BinaryOp::LtEq,
            left,
            right,
        } => null(*left) || null(*right),
        ExprData::Nary {
            op: NaryOp::And,
            exprs,
        } => exprs.iter().any(rejects),
        ExprData::Nary {
            op: NaryOp::Or,
            exprs,
        } => !exprs.is_empty() && exprs.iter().all(rejects),
        _ => false,
    }
}

fn can_push_outer(join_type: &JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftOuter
    )
}

fn can_push_inner(join_type: &JoinType) -> bool {
    matches!(join_type, JoinType::Inner | JoinType::RightOuter)
}

fn can_push_into_join(join_type: &JoinType) -> bool {
    matches!(join_type, JoinType::Inner)
}

fn wrap_selection(preds: Vec<Expr>, input: Operator, ctx: &mut crate::QueryContext) -> Operator {
    if preds.is_empty() {
        return input;
    }
    let predicate = make_and(preds, ctx);
    OperatorData::Selection(Selection {
        execution: crate::Execution::Logical,
        predicate,
        input,
    })
    .add(ctx)
}

fn make_and(mut exprs: Vec<Expr>, ctx: &mut crate::QueryContext) -> Expr {
    if exprs.len() == 1 {
        exprs.remove(0)
    } else {
        ExprData::Nary {
            op: NaryOp::And,
            exprs,
        }
        .add(ctx)
    }
}

fn split_conjuncts(expr: Expr, ctx: &crate::QueryContext) -> Vec<Expr> {
    match ctx.expr(expr) {
        ExprData::Nary {
            op: NaryOp::And,
            exprs,
        } => exprs
            .iter()
            .flat_map(|&e| split_conjuncts(e, ctx))
            .collect(),
        _ => vec![expr],
    }
}

#[cfg(test)]
mod outer_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BinaryOp, ColumnData, CrossProduct, OperatorRewriteAdaptor, PassManager, QueryContext,
        TableRef,
    };
    use arrow_schema::DataType;

    #[test]
    fn filtered_cross_product_stays_cross_product_without_join_predicate() {
        let mut query = QueryContext::new();
        let a = ColumnData::new("a", DataType::Int64).add(&mut query);
        let b = ColumnData::new("b", DataType::Int64).add(&mut query);
        let scan_a = query.add_repeatable_scan(TableRef::bare("A"), vec![a]);
        let scan_b = query.add_repeatable_scan(TableRef::bare("B"), vec![b]);
        let cross = OperatorData::CrossProduct(CrossProduct {
            execution: crate::Execution::Logical,
            outer: scan_a,
            inner: scan_b,
        })
        .add(&mut query);
        let predicate = ExprData::Binary {
            op: BinaryOp::Gt,
            left: ExprData::ColumnRef(a).add(&mut query),
            right: ExprData::Literal(ScalarValue::Int64(1)).add(&mut query),
        }
        .add(&mut query);
        let root = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate,
            input: cross,
        })
        .add(&mut query);
        query.set_root(root);

        let mut opt = crate::test_optimizer_context(query);
        let mut pm = PassManager::new();
        pm.add_pass(OperatorRewriteAdaptor::new(PredicatePushdown));
        pm.run(&mut opt).expect("predicate pushdown should succeed");

        let root = opt.query.root().expect("root should be set");
        let OperatorData::CrossProduct(cross) = opt.query.operator(root) else {
            panic!("expected cross product root");
        };
        assert!(matches!(
            opt.query.operator(cross.outer),
            OperatorData::Selection(_)
        ));
        assert_eq!(cross.inner, scan_b);
    }
}
