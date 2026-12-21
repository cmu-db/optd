use super::*;
use crate::{
    BinaryOp, Column, ColumnData, Execution, Join, OperatorRewriteAdaptor, PassManager,
    QueryContext, TableRef, UnaryOp,
};
use arrow_schema::DataType;

#[path = "empty_tests.rs"]
mod empty_tests;
#[path = "grouping_tests.rs"]
mod grouping_tests;
#[path = "inference_tests.rs"]
mod inference_tests;

fn scan(q: &mut QueryContext, name: &str) -> (Operator, Column) {
    let k = ColumnData::new("k", DataType::Int64).add(q);
    (q.add_repeatable_scan(TableRef::bare(name), vec![k]), k)
}

fn binary(q: &mut QueryContext, op: BinaryOp, l: Column, r: Option<Column>) -> Expr {
    let left = ExprData::ColumnRef(l).add(q);
    let right = r
        .map(ExprData::ColumnRef)
        .unwrap_or(ExprData::Literal(ScalarValue::Int64(10)))
        .add(q);
    ExprData::Binary { op, left, right }.add(q)
}

fn join(
    q: &mut QueryContext,
    join_type: JoinType,
    outer: Operator,
    inner: Operator,
    on: Expr,
) -> Operator {
    OperatorData::Join(Join {
        execution: Execution::Logical,
        join_type,
        outer,
        inner,
        on,
    })
    .add(q)
}

fn optimize(mut q: QueryContext, root: Operator) -> QueryContext {
    q.set_root(root);
    let mut ctx = crate::test_optimizer_context(q);
    let mut pm = PassManager::with_max_iterations(12);
    pm.add_pass(OperatorRewriteAdaptor::new(PredicatePushdown));
    pm.run(&mut ctx).unwrap();
    let result = ctx.query.root();
    pm.run(&mut ctx).unwrap();
    assert_eq!(ctx.query.root(), result);
    assert_eq!(pm.profiles().len(), 1);
    assert_eq!(pm.profiles()[0].result, Some(crate::PassResult::Unchanged));
    ctx.query
}

fn expect_join(q: &QueryContext, op: Operator) -> &Join {
    let OperatorData::Join(j) = op.get(q) else {
        panic!("expected join, got {:?}", op.get(q))
    };
    j
}

fn expect_filter(q: &QueryContext, op: Operator, input: Operator, predicate: Expr) {
    assert_eq!(
        op.get(q),
        &OperatorData::Selection(Selection {
            execution: Execution::Logical,
            input,
            predicate
        })
    );
}

#[test]
fn null_accepting_or_unsafe_filters_stay_above_left_join() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (b, r) = scan(&mut q, "b");
    let on = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let input = join(&mut q, JoinType::LeftOuter, a, b, on);
    let rc = ExprData::ColumnRef(r).add(&mut q);
    let ten = ExprData::Literal(ScalarValue::Int64(10)).add(&mut q);
    let strict = binary(&mut q, BinaryOp::Eq, r, None);
    let other = binary(&mut q, BinaryOp::Eq, l, None);
    let coalesce = ExprData::ScalarFunction {
        function: crate::ScalarFunction::Coalesce,
        args: vec![rc, ten],
    }
    .add(&mut q);
    let division = binary(&mut q, BinaryOp::Divide, l, Some(r));
    let volatile = ExprData::ScalarFunction {
        function: crate::ScalarFunction::extension("random"),
        args: vec![],
    }
    .add(&mut q);
    for pred in [
        ExprData::Unary {
            op: UnaryOp::IsNull,
            expr: rc,
        },
        ExprData::Binary {
            op: BinaryOp::Eq,
            left: coalesce,
            right: ten,
        },
        ExprData::Binary {
            op: BinaryOp::IsNotDistinctFrom,
            left: rc,
            right: ExprData::ColumnRef(l).add(&mut q),
        },
        ExprData::Nary {
            op: NaryOp::Or,
            exprs: vec![strict, other],
        },
        ExprData::Binary {
            op: BinaryOp::Eq,
            left: rc,
            right: division,
        },
        ExprData::Binary {
            op: BinaryOp::Eq,
            left: rc,
            right: volatile,
        },
    ] {
        let predicate = pred.add(&mut q);
        let root = wrap_selection(vec![predicate], input, &mut q);
        assert_eq!(
            optimize(q.clone(), root).root(),
            Some(root),
            "{predicate:?}"
        );
    }
}

#[test]
fn strict_disjunction_rejects_nulls_but_does_not_reduce_special_joins() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (b, r) = scan(&mut q, "b");
    let on = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let first = binary(&mut q, BinaryOp::Eq, r, None);
    let second = binary(&mut q, BinaryOp::Gt, r, None);
    let pred = ExprData::Nary {
        op: NaryOp::Or,
        exprs: vec![first, second],
    }
    .add(&mut q);
    let input = join(&mut q, JoinType::LeftOuter, a, b, on);
    let root = wrap_selection(vec![pred], input, &mut q);
    let result = optimize(q.clone(), root);
    let j = expect_join(&result, result.root().unwrap());
    assert_eq!(j.join_type, JoinType::Inner);
    expect_filter(&result, j.inner, b, pred);
    let marker = ColumnData::new("mark", DataType::Boolean).add(&mut q);
    for (kind, col) in [
        (JoinType::Single, r),
        (
            JoinType::LeftMark {
                marker,
                nullable: true,
            },
            marker,
        ),
    ] {
        let input = join(&mut q, kind, a, b, on);
        let expr = ExprData::ColumnRef(col).add(&mut q);
        let filter = ExprData::Unary {
            op: UnaryOp::IsNotNull,
            expr,
        }
        .add(&mut q);
        let root = wrap_selection(vec![filter], input, &mut q);
        assert_eq!(optimize(q.clone(), root).root(), Some(root));
    }
}

fn throwing_map(q: &mut QueryContext) -> (Operator, Column, Column) {
    let (input, r) = scan(q, "b");
    let value = ColumnData::new("v", DataType::Int64).add(q);
    let division = binary(q, BinaryOp::Divide, r, Some(r));
    let map = OperatorData::Map(crate::Map {
        execution: Execution::Logical,
        input,
        computations: vec![(value, division)],
    })
    .add(q);
    (map, r, value)
}

#[test]
fn unilateral_filters_do_not_skip_an_unsafe_opposite_input() {
    use JoinType::*;
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (map, _, value) = throwing_map(&mut q);
    let key = binary(&mut q, BinaryOp::Eq, l, Some(value));
    let filter = binary(&mut q, BinaryOp::Eq, l, None);
    let on = make_and(vec![key, filter], &mut q);
    for (left, right) in [(a, map), (map, a)] {
        let root = join(&mut q, Inner, left, right, on);
        assert_eq!(optimize(q.clone(), root).root(), Some(root));
    }
    for (kind, left, right) in [
        (Inner, a, map),
        (Inner, map, a),
        (LeftOuter, a, map),
        (RightOuter, map, a),
        (LeftSemi, a, map),
        (LeftAnti, a, map),
    ] {
        let input = join(&mut q, kind, left, right, key);
        let root = wrap_selection(vec![filter], input, &mut q);
        assert_eq!(optimize(q.clone(), root).root(), Some(root));
    }
}

#[test]
fn removing_on_conjunct_requires_the_filtered_input_to_be_skippable() {
    use JoinType::*;
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (map, r, _) = throwing_map(&mut q);
    let key = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let filter = binary(&mut q, BinaryOp::Eq, r, None);
    let on = make_and(vec![key, filter], &mut q);
    for (kind, left, right) in [
        (Inner, a, map),
        (Inner, map, a),
        (LeftOuter, a, map),
        (RightOuter, map, a),
    ] {
        let root = join(&mut q, kind, left, right, on);
        assert_eq!(optimize(q.clone(), root).root(), Some(root));
    }
}

#[test]
fn where_placement_does_not_change_demand_on_a_fallible_input() {
    use JoinType::*;
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (map, r, _) = throwing_map(&mut q);
    let key = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let filter = binary(&mut q, BinaryOp::Eq, r, None);
    for (kind, left, right) in [
        (Inner, a, map),
        (Inner, map, a),
        (LeftOuter, map, a),
        (RightOuter, a, map),
    ] {
        let input = join(&mut q, kind, left, right, key);
        let root = wrap_selection(vec![filter], input, &mut q);
        assert_eq!(optimize(q.clone(), root).root(), Some(root));
    }
}

#[test]
fn wrappers_do_not_move_filters_over_a_fallible_input() {
    let mut q = QueryContext::new();
    let (map, r, value) = throwing_map(&mut q);
    let filter = binary(&mut q, BinaryOp::Gt, r, None);
    let alias = ColumnData::new("k", DataType::Int64).add(&mut q);
    let alias_filter = binary(&mut q, BinaryOp::Gt, alias, None);
    let projection = OperatorData::Projection(crate::Projection {
        execution: Execution::Logical,
        columns: vec![r, value],
        input: map,
    })
    .add(&mut q);
    let rename = OperatorData::Rename(crate::Rename {
        execution: Execution::Logical,
        alias: "x".into(),
        defs: vec![(alias, r)],
        input: map,
    })
    .add(&mut q);
    let selection = wrap_selection(vec![filter], map, &mut q);
    for (input, predicate) in [
        (projection, filter),
        (rename, alias_filter),
        (selection, filter),
    ] {
        let root = wrap_selection(vec![predicate], input, &mut q);
        assert_eq!(optimize(q.clone(), root).root(), Some(root));
    }
}

#[test]
fn where_only_pushdown_preserves_the_original_on_expression() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let r = ColumnData::new("k", DataType::Int64).add(&mut q);
    let value = ColumnData::new("v", DataType::Int64).add(&mut q);
    let b = q.add_repeatable_scan(TableRef::bare("b"), vec![r, value]);
    let key = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let other = binary(&mut q, BinaryOp::Gt, l, Some(value));
    let nested = make_and(vec![key, other], &mut q);
    let on = make_and(vec![key, nested], &mut q);
    let input = join(&mut q, JoinType::Inner, a, b, on);
    let filter = binary(&mut q, BinaryOp::Gt, r, None);
    let root = wrap_selection(vec![filter], input, &mut q);
    let q = optimize(q, root);
    let j = expect_join(&q, q.root().unwrap());
    assert_eq!(j.on, on);
    expect_filter(&q, j.inner, b, filter);
}

#[test]
fn stacked_filters_cannot_skip_a_throwing_join_input() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (map, r, value) = throwing_map(&mut q);
    let key = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let joined = join(&mut q, JoinType::LeftOuter, a, map, key);
    let consumer = binary(&mut q, BinaryOp::Gt, value, None);
    let lower = wrap_selection(vec![consumer], joined, &mut q);
    let independent = binary(&mut q, BinaryOp::Eq, l, None);
    let root = wrap_selection(vec![independent], lower, &mut q);
    assert_eq!(optimize(q, root).root(), Some(root));
}

#[test]
fn rename_cannot_push_a_reference_missing_from_its_input() {
    let mut q = QueryContext::new();
    let (a, _) = scan(&mut q, "a");
    let (_, hidden) = scan(&mut q, "b");
    let alias = ColumnData::new("k", DataType::Int64).add(&mut q);
    let rename = OperatorData::Rename(crate::Rename {
        execution: Execution::Logical,
        alias: "x".into(),
        defs: vec![(alias, hidden)],
        input: a,
    })
    .add(&mut q);
    let filter = binary(&mut q, BinaryOp::Gt, alias, None);
    let root = wrap_selection(vec![filter], rename, &mut q);
    assert_eq!(optimize(q, root).root(), Some(root));
}

#[test]
fn adjacent_filters_cross_alias_and_projection_and_reduce_nested_joins() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (b, r) = scan(&mut q, "b");
    let (c, s) = scan(&mut q, "c");
    let ab_key = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let bc_key = binary(&mut q, BinaryOp::Eq, r, Some(s));
    let ab = join(&mut q, JoinType::LeftOuter, a, b, ab_key);
    let filter_b = binary(&mut q, BinaryOp::Gt, r, None);
    let on = make_and(vec![bc_key, filter_b], &mut q);
    let abc = join(&mut q, JoinType::LeftOuter, ab, c, on);
    let projection = OperatorData::Projection(crate::Projection {
        execution: Execution::Logical,
        columns: vec![s, l],
        input: abc,
    })
    .add(&mut q);
    let alias = ColumnData::new("k", DataType::Int64).add(&mut q);
    let rename = OperatorData::Rename(crate::Rename {
        execution: Execution::Logical,
        alias: "x".into(),
        defs: vec![(alias, s), (l, l)],
        input: projection,
    })
    .add(&mut q);
    let filter_a = binary(&mut q, BinaryOp::Gt, l, None);
    let filter_c = binary(&mut q, BinaryOp::Gt, alias, None);
    let inner = wrap_selection(vec![filter_a], rename, &mut q);
    let root = wrap_selection(vec![filter_c], inner, &mut q);
    let q = optimize(q, root);
    let OperatorData::Rename(rename) = q.root().unwrap().get(&q) else {
        panic!("{}", q.pretty())
    };
    let OperatorData::Projection(proj) = rename.input.get(&q) else {
        panic!()
    };
    assert_eq!(proj.columns, vec![s, l]);
    let upper = expect_join(&q, proj.input);
    let lower = expect_join(&q, upper.outer);
    assert_eq!((&upper.join_type, upper.on), (&JoinType::Inner, bc_key));
    assert_eq!((&lower.join_type, lower.on), (&JoinType::Inner, ab_key));
    expect_filter(&q, lower.inner, b, filter_b);
    for (op, input, col) in [(lower.outer, a, l), (upper.inner, c, s)] {
        let OperatorData::Selection(sel) = op.get(&q) else {
            panic!()
        };
        assert_eq!(sel.input, input);
        let ExprData::Binary {
            op: BinaryOp::Gt,
            left,
            ..
        } = sel.predicate.get(&q)
        else {
            panic!()
        };
        assert_eq!(left.get(&q), &ExprData::ColumnRef(col));
    }
}

#[test]
fn only_non_preserved_on_conjuncts_move() {
    use JoinType::*;
    for kind in [LeftOuter, RightOuter, FullOuter, Inner, Single] {
        let mut q = QueryContext::new();
        let (a, l) = scan(&mut q, "a");
        let (b, r) = scan(&mut q, "b");
        let key = binary(&mut q, BinaryOp::Eq, l, Some(r));
        let lp = binary(&mut q, BinaryOp::Gt, l, None);
        let rp = binary(&mut q, BinaryOp::Gt, r, None);
        let on = make_and(vec![key, lp, rp], &mut q);
        let root = join(&mut q, kind.clone(), a, b, on);
        let q = optimize(q, root);
        let j = expect_join(&q, q.root().unwrap());
        assert_eq!(j.join_type, kind);
        let mut kept = vec![key];
        if matches!(kind, Inner | RightOuter) {
            expect_filter(&q, j.outer, a, lp)
        } else {
            assert_eq!(j.outer, a);
            kept.push(lp)
        }
        if matches!(kind, Inner | LeftOuter) {
            expect_filter(&q, j.inner, b, rp)
        } else {
            assert_eq!(j.inner, b);
            kept.push(rp)
        }
        assert_eq!(split_conjuncts(j.on, &q), kept);
    }
}

#[test]
fn outer_reduction_routes_where_after_choosing_preserved_sides() {
    use JoinType::*;
    for (before, left, right, after) in [
        (LeftOuter, false, true, Inner),
        (RightOuter, true, false, Inner),
        (FullOuter, true, false, LeftOuter),
        (FullOuter, false, true, RightOuter),
        (FullOuter, true, true, Inner),
    ] {
        let mut q = QueryContext::new();
        let (a, l) = scan(&mut q, "a");
        let (b, r) = scan(&mut q, "b");
        let on = binary(&mut q, BinaryOp::Eq, l, Some(r));
        let input = join(&mut q, before.clone(), a, b, on);
        let lp = binary(&mut q, BinaryOp::Gt, l, None);
        let rp = binary(&mut q, BinaryOp::Gt, r, None);
        let root = wrap_selection(
            [left.then_some(lp), right.then_some(rp)]
                .into_iter()
                .flatten()
                .collect(),
            input,
            &mut q,
        );
        let q = optimize(q, root);
        assert_eq!(expect_join(&q, input).join_type, before);
        let j = expect_join(&q, q.root().unwrap());
        assert_eq!(j.join_type, after);
        assert_eq!(j.on, on);
        if left {
            expect_filter(&q, j.outer, a, lp)
        } else {
            inference_tests::expect_bound(&q, j.outer, a, l, BinaryOp::Gt)
        }
        if right {
            expect_filter(&q, j.inner, b, rp)
        } else {
            inference_tests::expect_bound(&q, j.inner, b, r, BinaryOp::Gt)
        }
    }
}
