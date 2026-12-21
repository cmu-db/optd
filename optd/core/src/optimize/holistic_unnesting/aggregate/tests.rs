use super::*;
use crate::{
    AvailableColumns, Execution::Logical, FreeColumns, NaryOp, PassResult, ScalarValue, Selection,
    TableRef, optimize::QueryPass,
};

#[derive(Clone, Copy, Debug)]
enum Shape {
    Equality,
    Grouped,
    NullSafe,
    Disjunction,
    NullSupplying,
    AncestorOnly,
    Stacked,
}

fn mixed_scope(shape: Shape) -> OptimizerContext {
    let mut q = QueryContext::new();
    let [l, t, b, u, v, count, total] = ["l", "t", "b", "u", "v", "count", "total"]
        .map(|name| ColumnData::new(name, DataType::Int64).add(&mut q));
    let outer = q.add_repeatable_scan(TableRef::bare("l"), vec![l]);
    let middle = q.add_repeatable_scan(TableRef::bare("t"), vec![t, b]);
    let inner = q.add_repeatable_scan(TableRef::bare("u"), vec![u, v]);
    let on = ExprData::Literal(ScalarValue::Boolean(true)).add(&mut q);
    let inner = if matches!(shape, Shape::NullSupplying) {
        let key = ColumnData::new("other", DataType::Int64).add(&mut q);
        let other = q.add_repeatable_scan(TableRef::bare("other"), vec![key]);
        OperatorData::Join(Join {
            execution: Logical,
            join_type: JoinType::LeftOuter,
            outer: other,
            inner,
            on,
        })
        .add(&mut q)
    } else {
        inner
    };
    let mut compare = |left, op, right| {
        ExprData::Binary {
            op,
            left: ExprData::ColumnRef(left).add(&mut q),
            right: ExprData::ColumnRef(right).add(&mut q),
        }
        .add(&mut q)
    };
    let left_filter = compare(t, BinaryOp::Eq, l);
    let op = if matches!(shape, Shape::NullSafe) {
        BinaryOp::IsNotDistinctFrom
    } else {
        BinaryOp::Eq
    };
    let mut exprs = vec![compare(u, op, l)];
    let ancestor_only = matches!(shape, Shape::AncestorOnly | Shape::Stacked);
    if !ancestor_only {
        exprs.push(compare(b, BinaryOp::Eq, v));
    }
    let filter_middle = |input, q: &mut QueryContext| {
        OperatorData::Selection(Selection {
            execution: Logical,
            input,
            predicate: left_filter,
        })
        .add(q)
    };
    let middle = if matches!(shape, Shape::Stacked) {
        middle
    } else {
        filter_middle(middle, &mut q)
    };
    let inner = OperatorData::Selection(Selection {
        execution: Logical,
        input: inner,
        predicate: ExprData::Nary {
            op: if matches!(shape, Shape::Disjunction) {
                NaryOp::Or
            } else {
                NaryOp::And
            },
            exprs,
        }
        .add(&mut q),
    })
    .add(&mut q);
    let nested = if ancestor_only {
        AggregateExpr::Func {
            func: crate::AggregateFunction::Max,
            arg: ExprData::Binary {
                op: BinaryOp::Divide,
                left: ExprData::Literal(ScalarValue::Int64(10)).add(&mut q),
                right: ExprData::ColumnRef(u).add(&mut q),
            }
            .add(&mut q),
            distinct: false,
        }
    } else {
        AggregateExpr::CountStar
    };
    let inner = OperatorData::Aggregation(Aggregation {
        execution: Logical,
        input: inner,
        keys: if matches!(shape, Shape::Grouped) {
            key_exprs(&[u], &mut q)
        } else {
            vec![]
        },
        aggregates: vec![(count, nested)],
    })
    .add(&mut q);
    let inner = OperatorData::Projection(Projection {
        execution: Logical,
        input: inner,
        columns: vec![count],
    })
    .add(&mut q);
    let joined = OperatorData::Join(Join {
        execution: Logical,
        join_type: JoinType::Single,
        outer: middle,
        inner,
        on,
    })
    .add(&mut q);
    let input = OperatorData::Selection(Selection {
        execution: Logical,
        input: joined,
        predicate: ExprData::Binary {
            op: BinaryOp::Gt,
            left: ExprData::ColumnRef(count).add(&mut q),
            right: ExprData::Literal(ScalarValue::Int64(0)).add(&mut q),
        }
        .add(&mut q),
    })
    .add(&mut q);
    let input = if matches!(shape, Shape::Stacked) {
        filter_middle(input, &mut q)
    } else {
        input
    };
    let inner = OperatorData::Aggregation(Aggregation {
        execution: Logical,
        input,
        keys: vec![],
        aggregates: vec![(total, AggregateExpr::CountStar)],
    })
    .add(&mut q);
    let root = OperatorData::Join(Join {
        execution: Logical,
        join_type: JoinType::Single,
        outer,
        inner,
        on,
    })
    .add(&mut q);
    q.set_root(root);
    crate::test_optimizer_context(q)
}

#[test]
fn rebases_nested_left_before_partitioning_and_closes_every_input() {
    let mut ctx = mixed_scope(Shape::Equality);
    let original = ctx.query.root().unwrap();
    let visible = ctx
        .analyses
        .get::<AvailableColumns>(&ctx.query, original)
        .unwrap();
    let mut pass = super::super::HolisticUnnesting;
    assert_eq!(pass.run(&mut ctx).unwrap(), PassResult::Changed);
    let root = ctx.query.root().unwrap();
    assert_eq!(
        ctx.analyses
            .get::<AvailableColumns>(&ctx.query, root)
            .unwrap(),
        visible
    );
    let mut inputs = vec![root];
    while let Some(input) = inputs.pop() {
        assert!(
            ctx.analyses
                .get::<FreeColumns>(&ctx.query, input)
                .unwrap()
                .is_empty()
        );
        inputs.extend(input.get(&ctx.query).inputs());
    }
    assert_eq!(pass.run(&mut ctx).unwrap(), PassResult::Unchanged);
    assert_eq!(ctx.query.root(), Some(root));
}

#[test]
fn ancestor_max_uses_the_filtered_left_even_without_local_references() {
    let mut ctx = mixed_scope(Shape::AncestorOnly);
    assert_eq!(
        super::super::HolisticUnnesting.run(&mut ctx).unwrap(),
        PassResult::Changed
    );
    let q = &ctx.query;
    let subtree = |root| crate::optimize::collect_post_order(root, q, &ctx.rewrites);
    let max_input = subtree(q.root().unwrap())
        .into_iter()
        .find_map(|op| {
            let OperatorData::Aggregation(agg) = op.get(q) else {
                return None;
            };
            let [(_, AggregateExpr::Func { func, .. })] = agg.aggregates.as_slice() else {
                return None;
            };
            (*func == crate::AggregateFunction::Max).then_some(agg.input)
        })
        .expect("missing nested MAX");
    assert!(
        subtree(max_input).into_iter().any(|op| {
            let OperatorData::Join(join) = op.get(q) else {
                return false;
            };
            let OperatorData::Scan(scan) = join.inner.get(q) else {
                return false;
            };
            let ExprData::Binary { op, .. } = join.on.get(q) else {
                return false;
            };
            scan.table == TableRef::bare("t") && *op == BinaryOp::Eq
        }),
        "MAX reads the full ancestor domain without the filtered t input"
    );
}

#[test]
fn upper_equality_stays_above_the_fallible_scalar_filter() {
    let mut ctx = mixed_scope(Shape::Stacked);
    assert_eq!(
        super::super::HolisticUnnesting.run(&mut ctx).unwrap(),
        PassResult::Changed
    );
    let q = &ctx.query;
    let predicate_op = |expr: Expr| match expr.get(q) {
        ExprData::Binary { op, .. } => Some(*op),
        _ => None,
    };
    assert!(
        crate::optimize::collect_post_order(q.root().unwrap(), q, &ctx.rewrites)
            .into_iter()
            .any(|op| {
                let OperatorData::Selection(upper) = op.get(q) else {
                    return false;
                };
                let OperatorData::Selection(lower) = upper.input.get(q) else {
                    return false;
                };
                predicate_op(upper.predicate) == Some(BinaryOp::Eq)
                    && predicate_op(lower.predicate) == Some(BinaryOp::Gt)
            }),
        "t.k = l.k must not restrict the inputs to the lower MAX(10/u.k) > 0 filter"
    );
}

fn marked_scalar(shape: Shape, stable: bool, division: bool) -> OptimizerContext {
    let mut ctx = mixed_scope(shape);
    let q = &mut ctx.query;
    let OperatorData::Join(mut scalar) = q.root().unwrap().get(q).clone() else {
        unreachable!()
    };
    let marker = ColumnData::new("matched", DataType::Boolean).add(q);
    let key = ColumnData::new("key", DataType::Int64).add(q);
    let inner = if stable {
        q.add_repeatable_scan(TableRef::bare("parts"), vec![key])
    } else {
        q.add_scan(TableRef::bare("parts"), vec![key])
    };
    let one = ExprData::Literal(ScalarValue::Int64(1)).add(q);
    let mut operand = ExprData::ColumnRef(key).add(q);
    if division {
        operand = ExprData::Binary {
            op: BinaryOp::Divide,
            left: one,
            right: operand,
        }
        .add(q);
    }
    scalar.outer = OperatorData::Join(Join {
        execution: Logical,
        join_type: JoinType::LeftMark {
            marker,
            nullable: false,
        },
        outer: scalar.outer,
        inner,
        on: ExprData::Binary {
            op: BinaryOp::Eq,
            left: one,
            right: operand,
        }
        .add(q),
    })
    .add(q);
    let root = OperatorData::Join(scalar).add(q);
    q.set_root(root);
    ctx
}

#[test]
fn binding_domain_requires_stable_mark_inputs_and_infallible_operands() {
    for (shape, stable, division, expected) in [
        (Shape::Equality, true, false, PassResult::Changed),
        (Shape::Equality, false, false, PassResult::Unchanged),
        (Shape::Equality, true, true, PassResult::Unchanged),
        (Shape::AncestorOnly, true, false, PassResult::Unchanged),
    ] {
        let mut ctx = marked_scalar(shape, stable, division);
        assert_eq!(
            super::super::HolisticUnnesting.run(&mut ctx).unwrap(),
            expected
        );
    }
}

#[test]
fn marked_sum_requires_backend_overflow_guarantee() {
    let mut ctx = marked_scalar(Shape::Equality, true, false);
    let q = &mut ctx.query;
    let OperatorData::Join(mut scalar) = q.root().unwrap().get(q).clone() else {
        unreachable!()
    };
    let OperatorData::Aggregation(mut agg) = scalar.inner.get(q).clone() else {
        unreachable!()
    };
    let key = available_columns_for(&mut ctx, agg.input).unwrap()[0];
    let q = &mut ctx.query;
    agg.aggregates[0].1 = AggregateExpr::Func {
        func: crate::AggregateFunction::Sum,
        arg: ExprData::ColumnRef(key).add(q),
        distinct: false,
    };
    scalar.inner = OperatorData::Aggregation(agg).add(q);
    let root = OperatorData::Join(scalar).add(q);
    q.set_root(root);
    let mut pass = super::super::HolisticUnnesting;
    assert_eq!(pass.run(&mut ctx).unwrap(), PassResult::Unchanged);
    assert_eq!(
        pass.run(&mut ctx.with_wrapping_sum()).unwrap(),
        PassResult::Changed
    );
}

#[test]
fn marked_scalar_must_not_escape_its_single_comparison() {
    let mut ctx = marked_scalar(Shape::Equality, true, false);
    let scalar = ctx.query.root().unwrap();
    let columns = available_columns_for(&mut ctx, scalar).unwrap();
    let [key, _, value] = columns[..] else {
        panic!("unexpected scalar output")
    };
    let q = &mut ctx.query;
    let key_ref = ExprData::ColumnRef(key).add(q);
    let value_ref = ExprData::ColumnRef(value).add(q);
    let compare = ExprData::Binary {
        op: BinaryOp::Gt,
        left: key_ref,
        right: value_ref,
    }
    .add(q);
    let filter = |input, predicate, q: &mut QueryContext| {
        OperatorData::Selection(Selection {
            execution: Logical,
            input,
            predicate,
        })
        .add(q)
    };
    let project = |input, q: &mut QueryContext| {
        OperatorData::Projection(Projection {
            execution: Logical,
            input,
            columns: vec![key],
        })
        .add(q)
    };
    let selected = filter(scalar, compare, q);
    let safe = project(selected, q);
    let duplicate = ExprData::Nary {
        op: NaryOp::And,
        exprs: vec![compare, compare],
    }
    .add(q);
    let repeated = project(filter(scalar, duplicate, q), q);
    let divide = ExprData::Binary {
        op: BinaryOp::Divide,
        left: key_ref,
        right: value_ref,
    }
    .add(q);
    let fallible = ExprData::Binary {
        op: BinaryOp::Gt,
        left: divide,
        right: key_ref,
    }
    .add(q);
    let upper = project(filter(selected, fallible, q), q);
    let alternate = filter(scalar, fallible, q);
    let limited = OperatorData::Limit(crate::Limit {
        execution: Logical,
        input: safe,
        offset: 0,
        fetch: Some(1),
    })
    .add(q);
    let sibling_key = ColumnData::new("sibling", DataType::Int64).add(q);
    let unstable = q.add_scan(TableRef::bare("volatile"), vec![sibling_key]);
    let mark = |outer, inner, q: &mut QueryContext| {
        OperatorData::Join(Join {
            execution: Logical,
            join_type: JoinType::LeftMark {
                marker: ColumnData::new("matched", DataType::Boolean).add(q),
                nullable: false,
            },
            outer,
            inner,
            on: ExprData::Literal(ScalarValue::Boolean(true)).add(q),
        })
        .add(q)
    };
    let shared = mark(safe, alternate, q);
    let unstable_left = mark(mark(unstable, safe, q), safe, q);
    let unstable_right = mark(safe, unstable, q);
    for root in [
        repeated,
        upper,
        shared,
        limited,
        unstable_left,
        unstable_right,
    ] {
        ctx.query.set_root(root);
        assert_eq!(
            super::super::HolisticUnnesting.run(&mut ctx).unwrap(),
            PassResult::Unchanged,
            "{root:?}"
        );
    }
    ctx.query.set_root(safe);
    assert_eq!(
        super::super::HolisticUnnesting.run(&mut ctx).unwrap(),
        PassResult::Changed
    );
}

#[test]
fn does_not_publish_a_partial_rewrite_for_a_grouped_nested_scalar() {
    let mut ctx = mixed_scope(Shape::Grouped);
    let original = ctx.query.root();
    assert_eq!(
        super::super::HolisticUnnesting.run(&mut ctx).unwrap(),
        PassResult::Unchanged
    );
    assert_eq!(ctx.query.root(), original);
}

#[test]
fn only_local_equalities_avoid_the_nested_match_domain() {
    for (shape, substituted) in [
        (Shape::Equality, true),
        (Shape::NullSafe, false),
        (Shape::Disjunction, false),
        (Shape::NullSupplying, false),
    ] {
        let mut ctx = mixed_scope(shape);
        assert_eq!(
            super::super::HolisticUnnesting.run(&mut ctx).unwrap(),
            PassResult::Changed
        );
        let mut inputs = vec![ctx.query.root().unwrap()];
        let mut nested = Vec::new();
        while let Some(input) = inputs.pop() {
            let op = input.get(&ctx.query);
            if let OperatorData::Aggregation(agg) = op
                && agg.keys.len() == 2
                && !agg.aggregates.is_empty()
            {
                nested.push(agg.input.get(&ctx.query));
            }
            inputs.extend(op.inputs());
        }
        assert_eq!(nested.len(), 1, "{shape:?}");
        if substituted {
            assert!(
                matches!(nested[0], OperatorData::Selection(sel) if matches!(sel.input.get(&ctx.query), OperatorData::Scan(_)))
            );
        } else {
            assert!(
                matches!(nested[0], OperatorData::Join(join) if join.join_type == JoinType::Inner),
                "{shape:?}"
            );
        }
    }
}
