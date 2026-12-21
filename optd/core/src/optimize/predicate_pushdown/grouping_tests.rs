use super::*;
use crate::{AggregateExpr, AggregateFunction, Aggregation, Limit, Map};

fn group(
    q: &mut QueryContext,
    input: Operator,
    keys: Vec<Expr>,
    aggregates: Vec<(Column, AggregateExpr)>,
) -> Operator {
    OperatorData::Aggregation(Aggregation {
        execution: Execution::Logical,
        input,
        keys,
        aggregates,
    })
    .add(q)
}

#[test]
fn having_keeps_count_and_free_references_above_grouping() {
    let mut q = QueryContext::new();
    let (input, k) = scan(&mut q, "t");
    let key = ExprData::ColumnRef(k).add(&mut q);
    let count = ColumnData::new("n", DataType::Int64).add(&mut q);
    let free = ColumnData::new("k", DataType::Int64).add(&mut q);
    let grouped = group(
        &mut q,
        input,
        vec![key],
        vec![(count, AggregateExpr::CountStar)],
    );
    let filter = binary(&mut q, BinaryOp::Gt, k, None);
    for col in [count, free] {
        let residual = binary(&mut q, BinaryOp::Eq, col, None);
        let root = wrap_selection(vec![filter, residual], grouped, &mut q);
        let result = optimize(q.clone(), root);
        let OperatorData::Selection(s) = result.root().unwrap().get(&result) else {
            panic!()
        };
        assert_eq!(s.predicate, residual);
        let OperatorData::Aggregation(a) = s.input.get(&result) else {
            panic!()
        };
        assert_eq!(a.keys, [key]);
        assert_eq!(a.aggregates, [(count, AggregateExpr::CountStar)]);
        expect_filter(&result, a.input, input, filter);
    }
}

#[test]
fn having_respects_scalar_computed_and_demand_barriers() {
    let mut q = QueryContext::new();
    let (input, k) = scan(&mut q, "t");
    let key = ExprData::ColumnRef(k).add(&mut q);
    let n = ColumnData::new("n", DataType::Int64).add(&mut q);
    let v = ColumnData::new("v", DataType::Int64).add(&mut q);
    let pred = binary(&mut q, BinaryOp::Gt, k, None);
    let div = binary(&mut q, BinaryOp::Divide, k, Some(k));
    let limited = OperatorData::Limit(Limit {
        execution: Execution::Logical,
        fetch: Some(1),
        offset: 0,
        input,
    })
    .add(&mut q);
    let mapped = OperatorData::Map(Map {
        execution: Execution::Logical,
        computations: vec![(v, div)],
        input,
    })
    .add(&mut q);
    let vref = ExprData::ColumnRef(v).add(&mut q);
    let count = AggregateExpr::CountStar;
    let call = |func, arg| AggregateExpr::Func {
        func,
        arg,
        distinct: false,
    };
    let scalar = binary(&mut q, BinaryOp::Eq, n, None);
    let invalid = ExprData::Binary {
        op: BinaryOp::Eq,
        left: div,
        right: key,
    }
    .add(&mut q);
    let unsafe_filter = make_and(vec![pred, invalid], &mut q);
    let unavailable = binary(&mut q, BinaryOp::Gt, v, None);
    for (source, keys, agg, filter) in [
        (input, vec![], count.clone(), scalar),
        (input, vec![key], count.clone(), unsafe_filter),
        (input, vec![vref], count.clone(), unavailable),
        (input, vec![key, div], count.clone(), pred),
        (input, vec![key], call(AggregateFunction::Sum, key), pred),
        (input, vec![key], call(AggregateFunction::Min, div), pred),
        (mapped, vec![key], call(AggregateFunction::Min, vref), pred),
        (limited, vec![key], count, pred),
    ] {
        let grouped = group(&mut q, source, keys, vec![(n, agg)]);
        let root = wrap_selection(vec![filter], grouped, &mut q);
        assert_eq!(optimize(q.clone(), root).root(), Some(root));
    }
}

#[test]
fn having_exposes_contradiction_below_grouping() {
    let mut q = QueryContext::new();
    let (input, k) = scan(&mut q, "t");
    let key = ExprData::ColumnRef(k).add(&mut q);
    let below = binary(&mut q, BinaryOp::LtEq, k, None);
    let filtered = wrap_selection(vec![below], input, &mut q);
    let grouped = group(&mut q, filtered, vec![key], vec![]);
    let above = binary(&mut q, BinaryOp::Gt, k, None);
    let root = wrap_selection(vec![above], grouped, &mut q);
    let result = optimize(q, root);
    assert!(
        matches!(result.root().unwrap().get(&result), OperatorData::ConstScan(s) if s.rows.is_empty() && s.columns == [k])
    );
}

#[test]
fn nested_grouping_preserves_key_order_and_multiplicity() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (b, r) = scan(&mut q, "b");
    let on = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let input = join(&mut q, JoinType::Inner, a, b, on);
    let left = ExprData::ColumnRef(l).add(&mut q);
    let right = ExprData::ColumnRef(r).add(&mut q);
    let inner = group(&mut q, input, vec![left, right], vec![]);
    for keys in [vec![right, left], vec![left], vec![left, right, right]] {
        let outer = group(&mut q, inner, keys, vec![]);
        assert_eq!(optimize(q.clone(), outer).root(), Some(outer));
    }
}

#[test]
fn nested_key_only_groups_collapse_but_counts_still_see_distinct_rows() {
    let mut q = QueryContext::new();
    let (input, k) = scan(&mut q, "t");
    let key = ExprData::ColumnRef(k).add(&mut q);
    let inner = group(&mut q, input, vec![key], vec![]);
    let outer_key = ExprData::ColumnRef(k).add(&mut q);
    let outer = group(&mut q, inner, vec![outer_key], vec![]);
    let result = optimize(q.clone(), outer);
    let OperatorData::Aggregation(a) = result.root().unwrap().get(&result) else {
        panic!()
    };
    assert_eq!(a.input, input);
    let n = ColumnData::new("n", DataType::Int64).add(&mut q);
    let counted = group(
        &mut q,
        inner,
        vec![outer_key],
        vec![(n, AggregateExpr::CountStar)],
    );
    assert_eq!(optimize(q.clone(), counted).root(), Some(counted));
    let live = group(&mut q, counted, vec![outer_key], vec![]);
    assert_eq!(optimize(q, live).root(), Some(live));
}
