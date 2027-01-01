//! Predicate pushdown: moves filter predicates into join conditions or onto inputs.
//!
//! For `Selection(pred, Join/CrossProduct(outer, inner))`, splits `pred` into conjuncts
//! and routes each one when that movement preserves the join's NULL-extension semantics:
//! - refs only preserved-side columns → `Selection` on that input
//! - refs columns from both sides of an inner join → join `ON` condition
//! - refs columns from a NULL-supplying side, a full outer join side, or outside this join
//!   → stays in the `Selection` above

use crate::{
    AvailableColumns, Expr, ExprData, JoinType, NaryOp, Operator, OperatorData, OptimizerContext,
    ScalarValue, Selection, expr_used_columns,
    optimize::{OperatorRewrite, OptimizeResult, Pass, Rewrite},
};

/// Expose a scan-local filter without dropping the SQL occurrence's qualifier.
/// Opt in after join ordering when a planner needs Selection directly on Scan.
pub struct PushFilterThroughScanRename;

impl Pass for PushFilterThroughScanRename {
    fn name(&self) -> &'static str {
        "PushFilterThroughScanRename"
    }
}

impl OperatorRewrite for PushFilterThroughScanRename {
    fn rewrite(&mut self, op: Operator, ctx: &mut OptimizerContext) -> OptimizeResult<Rewrite> {
        let query = &mut ctx.query;
        let OperatorData::Selection(filter) = op.get(query) else {
            return Ok(Rewrite::Keep);
        };
        let OperatorData::Rename(rename) = filter.input.get(query) else {
            return Ok(Rewrite::Keep);
        };
        if !matches!(rename.input.get(query), OperatorData::Scan(_))
            || query.subqueries(op).next().is_some()
        {
            return Ok(Rewrite::Keep);
        }
        let mut rename = rename.clone();
        let columns = super::holistic_unnesting::ColumnRewrite {
            repr: rename.defs.iter().copied().collect(),
        };
        let predicate = columns.rewrite_expr(filter.predicate, query);
        rename.input = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            input: rename.input,
            predicate,
        })
        .add(query);
        Ok(Rewrite::Replace(OperatorData::Rename(rename).add(query)))
    }
}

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
        let OperatorData::Selection(sel) = ctx.query.operator(op).clone() else {
            return Ok(Rewrite::Keep);
        };

        let (join_type, existing_on, outer, inner, was_cross_product) =
            match ctx.query.operator(sel.input).clone() {
                OperatorData::Join(j) => (j.join_type, Some(j.on), j.outer, j.inner, false),
                OperatorData::CrossProduct(cp) => {
                    (crate::JoinType::Inner, None, cp.outer, cp.inner, true)
                }
                _ => return Ok(Rewrite::Keep),
            };

        let outer_cols: Vec<_> = ctx
            .analyses
            .get::<AvailableColumns>(&ctx.query, outer)
            .unwrap_or_default();
        let inner_cols: Vec<_> = ctx
            .analyses
            .get::<AvailableColumns>(&ctx.query, inner)
            .unwrap_or_default();

        let conjuncts = split_conjuncts(sel.predicate, &ctx.query);
        let mut push_outer: Vec<Expr> = Vec::new();
        let mut push_inner: Vec<Expr> = Vec::new();
        let mut push_join: Vec<Expr> = Vec::new();
        let mut keep: Vec<Expr> = Vec::new();

        for c in conjuncts {
            let used = expr_used_columns(&ctx.query, &mut ctx.analyses, c).unwrap_or_default();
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
                push_join.push(c);
            } else {
                keep.push(c);
            }
        }

        if push_outer.is_empty() && push_inner.is_empty() && push_join.is_empty() {
            return Ok(Rewrite::Keep);
        }

        let new_outer = wrap_selection(push_outer, outer, &mut ctx.query);
        let new_inner = wrap_selection(push_inner, inner, &mut ctx.query);

        let new_join_input = if was_cross_product && push_join.is_empty() {
            OperatorData::CrossProduct(crate::CrossProduct {
                execution: crate::Execution::Logical,
                outer: new_outer,
                inner: new_inner,
            })
            .add(&mut ctx.query)
        } else {
            let mut all_on: Vec<Expr> = existing_on.into_iter().collect();
            all_on.extend(push_join);
            let new_on = match all_on.len() {
                0 => ExprData::Literal(ScalarValue::Boolean(true)).add(&mut ctx.query),
                1 => all_on.remove(0),
                _ => ExprData::Nary {
                    op: NaryOp::And,
                    exprs: all_on,
                }
                .add(&mut ctx.query),
            };

            OperatorData::Join(crate::Join {
                execution: crate::Execution::Logical,
                join_type,
                on: new_on,
                outer: new_outer,
                inner: new_inner,
            })
            .add(&mut ctx.query)
        };

        let result = if keep.is_empty() {
            new_join_input
        } else {
            let pred = make_and(keep, &mut ctx.query);
            OperatorData::Selection(Selection {
                execution: crate::Execution::Logical,
                predicate: pred,
                input: new_join_input,
            })
            .add(&mut ctx.query)
        };

        Ok(Rewrite::Replace(result))
    }
}

fn can_push_outer(join_type: &JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftOuter
            | JoinType::Single
            | JoinType::LeftMark { .. }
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

pub(crate) fn make_and(mut exprs: Vec<Expr>, ctx: &mut crate::QueryContext) -> Expr {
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

pub(crate) fn split_conjuncts(expr: Expr, ctx: &crate::QueryContext) -> Vec<Expr> {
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
mod tests {
    use super::*;
    use crate::{
        BinaryOp, ColumnData, CrossProduct, OperatorRewriteAdaptor, PassManager, QueryContext,
        Scan, TableRef,
    };
    use arrow_schema::DataType;

    #[test]
    fn scan_filter_binds_original_columns_and_keeps_alias_outputs() {
        let mut query = QueryContext::new();
        let original = ColumnData::new("x", DataType::Int64).add(&mut query);
        let alias = ColumnData::with_qualifier("x", DataType::Int64, "a").add(&mut query);
        let scan = query.add_scan(TableRef::bare("t"), vec![original]);
        let rename = OperatorData::Rename(crate::Rename {
            execution: crate::Execution::Logical,
            input: scan,
            alias: "a".into(),
            defs: vec![(alias, original)],
        })
        .add(&mut query);
        let predicate = ExprData::Binary {
            op: BinaryOp::Eq,
            left: ExprData::ColumnRef(alias).add(&mut query),
            right: ExprData::Literal(ScalarValue::Int64(42)).add(&mut query),
        }
        .add(&mut query);
        let root = OperatorData::Selection(Selection {
            execution: crate::Execution::Logical,
            predicate,
            input: rename,
        })
        .add(&mut query);
        query.set_root(root);
        let mut ctx = crate::test_optimizer_context(query);
        let mut pm = PassManager::new();
        pm.add_pass(OperatorRewriteAdaptor::new(PushFilterThroughScanRename));
        pm.run(&mut ctx).unwrap();
        let query = &ctx.query;
        let OperatorData::Rename(renamed) = query.root().unwrap().get(query) else {
            panic!()
        };
        assert_eq!(renamed.defs, [(alias, original)]);
        let OperatorData::Selection(filter) = renamed.input.get(query) else {
            panic!()
        };
        assert_eq!(filter.input, scan);
        for (expr, expected) in [(filter.predicate, original), (predicate, alias)] {
            let ExprData::Binary { left, .. } = expr.get(query) else {
                panic!()
            };
            assert_eq!(*left.get(query), ExprData::ColumnRef(expected));
        }
    }

    #[test]
    fn scan_rename_does_not_move_a_correlated_filter_out_of_scope() {
        use crate::{Execution, Rename};

        let mut query = QueryContext::new();
        let x = ColumnData::new("x", DataType::Int64).add(&mut query);
        let alias = ColumnData::with_qualifier("x", DataType::Int64, "a").add(&mut query);
        let y = ColumnData::new("y", DataType::Int64).add(&mut query);
        let scan = query.add_scan(TableRef::bare("t"), vec![x]);
        let renamed = OperatorData::Rename(Rename {
            execution: Execution::Logical,
            alias: "a".into(),
            defs: vec![(alias, x)],
            input: scan,
        })
        .add(&mut query);
        let inner = query.add_scan(TableRef::bare("u"), vec![y]);
        let condition = ExprData::Binary {
            op: BinaryOp::Eq,
            left: ExprData::ColumnRef(y).add(&mut query),
            right: ExprData::ColumnRef(alias).add(&mut query),
        }
        .add(&mut query);
        let subquery = OperatorData::Selection(Selection {
            execution: Execution::Logical,
            predicate: condition,
            input: inner,
        })
        .add(&mut query);
        let predicate = ExprData::Exists {
            subquery,
            negated: false,
        }
        .add(&mut query);
        let root = OperatorData::Selection(Selection {
            execution: Execution::Logical,
            predicate,
            input: renamed,
        })
        .add(&mut query);
        query.set_root(root);
        let mut ctx = crate::test_optimizer_context(query);
        let mut pm = PassManager::new();
        pm.add_pass(OperatorRewriteAdaptor::new(PushFilterThroughScanRename));
        pm.run(&mut ctx).unwrap();
        assert_eq!(ctx.query.root(), Some(root));
    }

    #[test]
    fn filtered_cross_product_stays_cross_product_without_join_predicate() {
        let mut query = QueryContext::new();
        let a = ColumnData::new("a", DataType::Int64).add(&mut query);
        let b = ColumnData::new("b", DataType::Int64).add(&mut query);
        let scan_a = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("A"),
            columns: vec![a],
        })
        .add(&mut query);
        let scan_b = OperatorData::Scan(Scan {
            execution: crate::Execution::Logical,
            table: TableRef::bare("B"),
            columns: vec![b],
        })
        .add(&mut query);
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
