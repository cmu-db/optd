use super::ColumnPruning;
use crate::{
    AggregateExpr, AggregateFunction, Aggregation, BinaryOp, Column, ColumnData, CrossProduct,
    Execution::Logical, ExprData, Map, Operator, OperatorData, Output, PassManager, PassResult,
    Projection, QueryContext, Rename, ScalarFunction, TableRef,
};
use arrow_schema::DataType;

#[test]
fn shared_scan_unions_alias_demands_before_rebuilding() {
    let mut q = QueryContext::new();
    let [a, b, c, x, y, z] = ["a", "b", "c", "x", "y", "z"].map(|s| column(&mut q, s));
    let scan = q.add_repeatable_scan(TableRef::bare("t"), vec![a, b, c]);
    let outer = OperatorData::Rename(Rename {
        execution: Logical,
        alias: "l".into(),
        input: scan,
        defs: vec![(x, c), (z, b)],
    })
    .add(&mut q);
    let inner = OperatorData::Rename(Rename {
        execution: Logical,
        alias: "r".into(),
        input: scan,
        defs: vec![(y, a)],
    })
    .add(&mut q);
    let cross = OperatorData::CrossProduct(CrossProduct {
        execution: Logical,
        outer,
        inner,
    })
    .add(&mut q);
    let root = project(&mut q, cross, vec![y, x]);
    let q = prune(q, root);
    let OperatorData::Projection(p) = q.root().unwrap().get(&q) else {
        panic!()
    };
    let OperatorData::CrossProduct(cross) = p.input.get(&q) else {
        panic!()
    };
    let OperatorData::Rename(left) = cross.outer.get(&q) else {
        panic!()
    };
    let OperatorData::Rename(right) = cross.inner.get(&q) else {
        panic!()
    };
    assert_eq!(left.defs, [(x, c)]);
    assert_eq!(right.defs, [(y, a)]);
    assert_eq!(left.input, right.input);
    let OperatorData::Projection(shared) = left.input.get(&q) else {
        panic!()
    };
    assert_eq!(shared.columns, [a, c]);
    assert_eq!(shared.input, scan);
}

#[test]
fn shared_scan_with_an_existing_projection_converges_in_one_rewrite() {
    let mut q = QueryContext::new();
    let [a, b, c, x] = ["a", "b", "c", "x"].map(|s| column(&mut q, s));
    let input = q.add_repeatable_scan(TableRef::bare("t"), vec![a, b, c]);
    let outer = project(&mut q, input, vec![a]);
    let inner = OperatorData::Rename(Rename {
        execution: Logical,
        alias: "r".into(),
        defs: vec![(x, c)],
        input,
    })
    .add(&mut q);
    let root = OperatorData::CrossProduct(CrossProduct {
        execution: Logical,
        outer,
        inner,
    })
    .add(&mut q);
    let q = prune(q, root);
    let mut analyses = q.analyze(std::sync::Arc::new(crate::MemoryCatalog::new(
        "memory", "public",
    )));
    assert_eq!(
        analyses
            .get::<crate::AvailableColumns>(&q, q.root().unwrap())
            .unwrap(),
        [a, x]
    );
}

#[test]
fn unused_division_and_unknown_function_keep_their_operands() {
    let mut q = QueryContext::new();
    let [a, b, c, x, y] = ["a", "b", "c", "x", "y"].map(|s| column(&mut q, s));
    let input = q.add_repeatable_scan(TableRef::bare("r"), vec![a, b, c]);
    let left = ExprData::ColumnRef(a).add(&mut q);
    let right = ExprData::ColumnRef(b).add(&mut q);
    let div = ExprData::Binary {
        op: BinaryOp::Divide,
        left,
        right,
    }
    .add(&mut q);
    let arg = ExprData::ColumnRef(c).add(&mut q);
    let udf = ExprData::ScalarFunction {
        function: ScalarFunction::extension("volatile"),
        args: vec![arg],
    }
    .add(&mut q);
    let map = OperatorData::Map(Map {
        execution: Logical,
        input,
        computations: vec![(x, div), (y, udf)],
    })
    .add(&mut q);
    let root = project(&mut q, map, vec![a]);
    assert_eq!(prune(q, root).root(), Some(root));
}

#[test]
fn sum_and_fallible_max_are_not_dead_code() {
    let mut q = QueryContext::new();
    let [k, v, m, s] = ["k", "v", "m", "s"].map(|name| column(&mut q, name));
    let input = q.add_repeatable_scan(TableRef::bare("r"), vec![k, v]);
    let key = ExprData::ColumnRef(k).add(&mut q);
    let arg = ExprData::ColumnRef(v).add(&mut q);
    let div = ExprData::Binary {
        op: BinaryOp::Divide,
        left: key,
        right: arg,
    }
    .add(&mut q);
    let max = AggregateExpr::Func {
        func: AggregateFunction::Max,
        arg: div,
        distinct: false,
    };
    let sum = AggregateExpr::Func {
        func: AggregateFunction::Sum,
        arg,
        distinct: false,
    };
    let agg = OperatorData::Aggregation(Aggregation {
        execution: Logical,
        input,
        keys: vec![key],
        aggregates: vec![(m, max), (s, sum)],
    })
    .add(&mut q);
    let root = project(&mut q, agg, vec![k]);
    assert_eq!(prune(q, root).root(), Some(root));
}

fn column(q: &mut QueryContext, name: &str) -> Column {
    ColumnData::new(name, DataType::Int64).add(q)
}

fn project(q: &mut QueryContext, input: Operator, columns: Vec<Column>) -> Operator {
    OperatorData::Projection(Projection {
        execution: Logical,
        input,
        columns,
    })
    .add(q)
}

fn prune(mut q: QueryContext, root: Operator) -> QueryContext {
    q.set_root(root);
    let mut ctx = crate::test_optimizer_context(q);
    let mut pm = PassManager::with_max_iterations(2);
    pm.add_pass(ColumnPruning);
    pm.run(&mut ctx).unwrap();
    let result = ctx.query.root();
    let size = ctx.query.operator_count();
    pm.run(&mut ctx).unwrap();
    assert_eq!(ctx.query.root(), result);
    assert_eq!(ctx.query.operator_count(), size);
    assert_eq!(pm.profiles()[0].result, Some(PassResult::Unchanged));
    ctx.query
}

#[test]
fn drops_dead_map_and_scan_payload_without_mutating_old_scan() {
    let mut q = QueryContext::new();
    let [a, b, c, d] = ["a", "b", "c", "d"].map(|s| column(&mut q, s));
    let scan = q.add_repeatable_scan(TableRef::bare("t"), vec![a, b, c]);
    let expr = ExprData::ColumnRef(b).add(&mut q);
    let map = OperatorData::Map(Map {
        execution: Logical,
        input: scan,
        computations: vec![(d, expr)],
    })
    .add(&mut q);
    let alternative = OperatorData::Gather(crate::Gather {
        input: map,
        workers_planned: std::num::NonZeroUsize::MIN,
    })
    .add(&mut q);
    let input = project(&mut q, map, vec![c, a]);
    let root = OperatorData::Output(Output {
        execution: Logical,
        input,
    })
    .add(&mut q);
    let q = prune(q, root);
    let OperatorData::Output(out) = q.root().unwrap().get(&q) else {
        panic!()
    };
    let OperatorData::Projection(p) = out.input.get(&q) else {
        panic!()
    };
    assert_eq!(p.columns, [c, a]);
    assert_eq!(
        p.input, scan,
        "the existing projection suffices after removing the dead map"
    );
    let OperatorData::Scan(old) = scan.get(&q) else {
        panic!()
    };
    assert_eq!(old.columns, [a, b, c]);
    let OperatorData::Gather(gather) = alternative.get(&q) else {
        panic!()
    };
    assert_eq!(gather.input, map);
}

#[test]
fn count_star_projects_zero_columns_above_the_full_source() {
    let mut q = QueryContext::new();
    let k = column(&mut q, "k");
    let n = column(&mut q, "n");
    let input = q.add_repeatable_scan(TableRef::bare("t"), vec![k]);
    let root = OperatorData::Aggregation(Aggregation {
        execution: Logical,
        input,
        keys: vec![],
        aggregates: vec![(n, AggregateExpr::CountStar)],
    })
    .add(&mut q);
    let q = prune(q, root);
    let OperatorData::Aggregation(agg) = q.root().unwrap().get(&q) else {
        panic!()
    };
    let OperatorData::Projection(proj) = agg.input.get(&q) else {
        panic!()
    };
    assert!(proj.columns.is_empty());
    assert_eq!(proj.input, input);
}

#[test]
fn drops_dead_max_but_not_unselected_group_key() {
    let mut q = QueryContext::new();
    let [k, v, n, m] = ["k", "v", "n", "m"].map(|s| column(&mut q, s));
    let input = q.add_repeatable_scan(TableRef::bare("r"), vec![k, v]);
    let key = ExprData::ColumnRef(k).add(&mut q);
    let arg = ExprData::ColumnRef(v).add(&mut q);
    let max = AggregateExpr::Func {
        func: AggregateFunction::Max,
        arg,
        distinct: false,
    };
    let agg = OperatorData::Aggregation(Aggregation {
        execution: Logical,
        input,
        keys: vec![key],
        aggregates: vec![(n, AggregateExpr::CountStar), (m, max)],
    })
    .add(&mut q);
    let root = project(&mut q, agg, vec![n]);
    let q = prune(q, root);
    let OperatorData::Projection(p) = q.root().unwrap().get(&q) else {
        panic!()
    };
    let OperatorData::Aggregation(a) = p.input.get(&q) else {
        panic!()
    };
    assert_eq!(a.aggregates, [(n, AggregateExpr::CountStar)]);
    assert_eq!(a.keys, [key]);
    let OperatorData::Projection(p) = a.input.get(&q) else {
        panic!()
    };
    assert_eq!(p.columns, [k]);
    assert_eq!(p.input, input);
}
