use super::*;

pub(super) fn expect_bound(
    q: &QueryContext,
    op: Operator,
    input: Operator,
    col: Column,
    cmp: BinaryOp,
) {
    let OperatorData::Selection(s) = op.get(q) else {
        panic!("{}", q.pretty())
    };
    assert_eq!(s.input, input);
    let ExprData::Binary { op, left, right } = s.predicate.get(q) else {
        panic!("{}", q.pretty())
    };
    assert_eq!(*op, cmp);
    assert_eq!(left.get(q), &ExprData::ColumnRef(col));
    assert_eq!(right.get(q), &ExprData::Literal(ScalarValue::Int64(10)));
}

#[test]
fn inference_is_directional_and_requires_ordinary_equality() {
    use JoinType::*;
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (b, r) = scan(&mut q, "b");
    let marker = ColumnData::new("m", DataType::Boolean).add(&mut q);
    let filter = binary(&mut q, BinaryOp::GtEq, l, None);
    let source = wrap_selection(vec![filter], a, &mut q);
    let key = binary(&mut q, BinaryOp::Eq, l, Some(r));
    for kind in [
        Inner,
        LeftOuter,
        RightOuter,
        FullOuter,
        Single,
        LeftMark {
            marker,
            nullable: true,
        },
    ] {
        let root = join(&mut q, kind.clone(), source, b, key);
        let result = optimize(q.clone(), root);
        let j = expect_join(&result, result.root().unwrap());
        assert_eq!(j.outer, source);
        if matches!(kind, Inner | LeftOuter) {
            expect_bound(&result, j.inner, b, r, BinaryOp::GtEq);
        } else {
            assert_eq!(j.inner, b);
        }
    }
    let root = join(&mut q, RightOuter, b, source, key);
    let result = optimize(q.clone(), root);
    expect_bound(
        &result,
        expect_join(&result, result.root().unwrap()).outer,
        b,
        r,
        BinaryOp::GtEq,
    );
    let null_safe = binary(&mut q, BinaryOp::IsNotDistinctFrom, l, Some(r));
    let root = join(&mut q, Inner, source, b, null_safe);
    assert_eq!(optimize(q.clone(), root).root(), Some(root));
    let (map, col, _) = throwing_map(&mut q);
    let key = binary(&mut q, BinaryOp::Eq, l, Some(col));
    let root = join(&mut q, Inner, source, map, key);
    assert_eq!(optimize(q, root).root(), Some(root));
}

#[test]
fn inference_declines_mismatched_keys_literals_and_nulls() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (b, r) = scan(&mut q, "b");
    let short = ColumnData::new("i", DataType::Int32).add(&mut q);
    let c = q.add_repeatable_scan(TableRef::bare("c"), vec![short]);
    let left = ExprData::ColumnRef(l).add(&mut q);
    for (literal, input, col) in [
        (ScalarValue::Int64(10), c, short),
        (ScalarValue::Int32(10), b, r),
        (ScalarValue::Null(DataType::Int64), b, r),
    ] {
        let right = ExprData::Literal(literal).add(&mut q);
        let filter = ExprData::Binary {
            op: BinaryOp::Eq,
            left,
            right,
        }
        .add(&mut q);
        let source = wrap_selection(vec![filter], a, &mut q);
        let key = binary(&mut q, BinaryOp::Eq, l, Some(col));
        let root = join(&mut q, JoinType::Inner, source, input, key);
        assert_eq!(optimize(q.clone(), root).root(), Some(root));
    }
}

#[test]
fn reversed_bound_crosses_alias_once() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (b, r) = scan(&mut q, "b");
    let alias = ColumnData::new("rk", DataType::Int64).add(&mut q);
    let second = ColumnData::new("rk2", DataType::Int64).add(&mut q);
    let renamed = OperatorData::Rename(crate::Rename {
        execution: Execution::Logical,
        alias: "rb".into(),
        defs: vec![(alias, r), (second, r)],
        input: b,
    })
    .add(&mut q);
    let left = ExprData::Literal(ScalarValue::Int64(10)).add(&mut q);
    let right = ExprData::ColumnRef(l).add(&mut q);
    let filter = ExprData::Binary {
        op: BinaryOp::Lt,
        left,
        right,
    }
    .add(&mut q);
    let source = wrap_selection(vec![filter], a, &mut q);
    let key = binary(&mut q, BinaryOp::Eq, l, Some(alias));
    let another = binary(&mut q, BinaryOp::Eq, l, Some(second));
    let on = make_and(vec![key, key, another], &mut q);
    let root = join(&mut q, JoinType::Inner, source, renamed, on);
    let q = optimize(q, root);
    let j = expect_join(&q, q.root().unwrap());
    assert_eq!((j.on, j.outer), (on, source));
    let OperatorData::Rename(rename) = j.inner.get(&q) else {
        panic!()
    };
    expect_bound(&q, rename.input, b, r, BinaryOp::Gt);
}

#[test]
fn inferred_filter_cascades_through_two_left_joins() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (b, r) = scan(&mut q, "b");
    let (c, s) = scan(&mut q, "c");
    let ab = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let bc = binary(&mut q, BinaryOp::Eq, r, Some(s));
    let lower = join(&mut q, JoinType::LeftOuter, a, b, ab);
    let upper = join(&mut q, JoinType::LeftOuter, lower, c, bc);
    let filter = binary(&mut q, BinaryOp::Eq, s, None);
    let root = wrap_selection(vec![filter], upper, &mut q);
    let q = optimize(q, root);
    let upper = expect_join(&q, q.root().unwrap());
    let lower = expect_join(&q, upper.outer);
    assert_eq!((&upper.join_type, upper.on), (&JoinType::Inner, bc));
    assert_eq!((&lower.join_type, lower.on), (&JoinType::Inner, ab));
    expect_filter(&q, upper.inner, c, filter);
    expect_bound(&q, lower.inner, b, r, BinaryOp::Eq);
    expect_bound(&q, lower.outer, a, l, BinaryOp::Eq);
}
