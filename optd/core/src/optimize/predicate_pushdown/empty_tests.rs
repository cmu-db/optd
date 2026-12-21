use super::*;
use crate::{AggregateExpr, Aggregation, ConstScan, Output};

fn empty(q: &mut QueryContext, columns: Vec<Column>) -> Operator {
    OperatorData::ConstScan(ConstScan {
        execution: Execution::Logical,
        columns,
        rows: vec![],
    })
    .add(q)
}

fn expect_empty(q: &QueryContext, op: Operator, columns: &[Column]) {
    let OperatorData::ConstScan(s) = op.get(q) else {
        panic!("{}", q.pretty())
    };
    assert_eq!(s.columns, columns);
    assert!(s.rows.is_empty());
}

#[test]
fn empty_schema_survives_reordering_and_does_not_strengthen_nullable_fields() {
    use crate::{Catalog, ColumnNullability, MemoryCatalog, Projection};
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    let table = TableRef::bare("t");
    catalog
        .create_table(
            table.clone(),
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("k", DataType::Int64, true),
            ])),
            None,
        )
        .unwrap();
    let mut q = QueryContext::new();
    let id = ColumnData::new("id", DataType::Int64).add(&mut q);
    let k = ColumnData::new("k", DataType::Int64).add(&mut q);
    let scan = q.add_repeatable_scan(table, vec![id, k]);
    let low = binary(&mut q, BinaryOp::Gt, k, None);
    let high = binary(&mut q, BinaryOp::LtEq, k, None);
    let input = wrap_selection(vec![low, high], scan, &mut q);
    let root = OperatorData::Projection(Projection {
        execution: Execution::Logical,
        input,
        columns: vec![k, id],
    })
    .add(&mut q);
    q.set_root(root);
    let mut ctx = OptimizerContext::new(q, catalog.clone());
    let mut pm = PassManager::with_max_iterations(6);
    pm.add_pass(OperatorRewriteAdaptor::new(PredicatePushdown));
    pm.run(&mut ctx).unwrap();
    let q = ctx.query;
    #[cfg(feature = "serde")]
    let q: QueryContext = serde_json::from_str(&serde_json::to_string(&q).unwrap()).unwrap();
    let result = q.root().unwrap();
    expect_empty(&q, result, &[k, id]);
    let mut analyses = crate::AnalysisContext::new(catalog);
    assert_eq!(
        analyses.get::<ColumnNullability>(&q, result).unwrap(),
        vec![(k, true), (id, false)]
    );
}

#[test]
fn keyed_count_is_empty_but_scalar_count_survives() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let pred = ExprData::Literal(ScalarValue::Boolean(false)).add(&mut q);
    let input = wrap_selection(vec![pred], a, &mut q);
    let key = ExprData::ColumnRef(l).add(&mut q);
    let count = ColumnData::new("n", DataType::Int64).add(&mut q);
    for grouped in [true, false] {
        let root = OperatorData::Aggregation(Aggregation {
            execution: Execution::Logical,
            input,
            keys: if grouped { vec![key] } else { vec![] },
            aggregates: vec![(count, AggregateExpr::CountStar)],
        })
        .add(&mut q);
        let result = optimize(q.clone(), root);
        let out = result.root().unwrap();
        if grouped {
            expect_empty(&result, out, &[l, count]);
        } else {
            let OperatorData::Aggregation(agg) = out.get(&result) else {
                panic!()
            };
            expect_empty(&result, agg.input, &[l]);
        }
    }
}

#[test]
fn empty_transfer_respects_direction_effects_and_one_row() {
    use JoinType::*;
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let r = ColumnData::new("r", DataType::Int64).add(&mut q);
    let b = empty(&mut q, vec![r]);
    let key = binary(&mut q, BinaryOp::Eq, l, Some(r));
    for kind in [LeftSemi, LeftAnti, RightOuter, LeftOuter, FullOuter, Single] {
        let root = join(&mut q, kind.clone(), a, b, key);
        let result = optimize(q.clone(), root);
        match kind {
            LeftSemi => expect_empty(&result, result.root().unwrap(), &[l]),
            LeftAnti => assert_eq!(result.root(), Some(a)),
            RightOuter => expect_empty(&result, result.root().unwrap(), &[l, r]),
            _ => assert_eq!(result.root(), Some(root)),
        }
    }
    let (map, col, _) = throwing_map(&mut q);
    let key = binary(&mut q, BinaryOp::Eq, col, Some(r));
    let root = join(&mut q, Inner, map, b, key);
    assert_eq!(optimize(q.clone(), root).root(), Some(root));
    let pred = ExprData::Literal(ScalarValue::Boolean(false)).add(&mut q);
    let root = wrap_selection(vec![pred], map, &mut q);
    assert_eq!(optimize(q.clone(), root).root(), Some(root));
    let one = OperatorData::ConstScan(ConstScan {
        execution: Execution::Logical,
        columns: vec![],
        rows: vec![vec![]],
    })
    .add(&mut q);
    let root = OperatorData::CrossProduct(crate::CrossProduct {
        execution: Execution::Logical,
        outer: a,
        inner: one,
    })
    .add(&mut q);
    assert_eq!(optimize(q.clone(), root).root(), Some(root));
    let unknown = ExprData::Literal(ScalarValue::Null(DataType::Boolean)).add(&mut q);
    let root = wrap_selection(vec![unknown], one, &mut q);
    let q = optimize(q, root);
    expect_empty(&q, q.root().unwrap(), &[]);
}

#[test]
fn exact_ranges_do_not_round_or_coerce() {
    use BinaryOp::*;
    use ScalarValue::*;
    let big = 1_i64 << 53;
    for (low, high, should_fold) in [
        (Int64(big), Int64(big + 2), false),
        (Int64(big), Int64(big + 1), true),
        (Int64(i64::MAX), Int64(i64::MAX), true),
        (Int32(4), Int32(5), true),
        (Date32(4), Date32(5), true),
        (Date32(4), Int32(4), false),
        (Int64(10), Int32(1), false),
        (Int64(10), Null(DataType::Int64), false),
        (Float64(f64::NAN), Float64(1.0), false),
        (Float64(10.0), Float64(1.0), false),
    ] {
        let mut q = QueryContext::new();
        let c = ColumnData::new("k", low.data_type()).add(&mut q);
        let a = q.add_repeatable_scan(TableRef::bare("a"), vec![c]);
        let left = ExprData::ColumnRef(c).add(&mut q);
        let predicates = [(Gt, low), (Lt, high)]
            .into_iter()
            .map(|(op, v)| {
                let right = ExprData::Literal(v).add(&mut q);
                ExprData::Binary { op, left, right }.add(&mut q)
            })
            .collect();
        let root = wrap_selection(predicates, a, &mut q);
        let q = optimize(q, root);
        if should_fold {
            expect_empty(&q, q.root().unwrap(), &[c]);
        } else {
            assert_eq!(q.root(), Some(root));
        }
    }
}

#[test]
fn equality_conflicts_require_matching_types_and_scope() {
    let mut q = QueryContext::new();
    let (input, k) = scan(&mut q, "a");
    let other = ColumnData::new("k", DataType::Int64).add(&mut q);
    for (col, value, fold) in [
        (k, ScalarValue::Int64(11), true),
        (k, ScalarValue::Int64(10), false),
        (k, ScalarValue::Int32(10), false),
        (other, ScalarValue::Int64(11), false),
    ] {
        let first = binary(&mut q, BinaryOp::Eq, col, None);
        let left = ExprData::Literal(value).add(&mut q);
        let right = ExprData::ColumnRef(col).add(&mut q);
        let second = ExprData::Binary {
            op: BinaryOp::Eq,
            left,
            right,
        }
        .add(&mut q);
        let root = wrap_selection(vec![first, second], input, &mut q);
        let result = optimize(q.clone(), root);
        if fold {
            expect_empty(&result, result.root().unwrap(), &[k]);
        } else {
            assert_eq!(result.root(), Some(root));
        }
    }
}

#[test]
fn inferred_contradiction_folds_only_unmatched_branch() {
    let mut q = QueryContext::new();
    let (a, l) = scan(&mut q, "a");
    let (b, r) = scan(&mut q, "b");
    let key = binary(&mut q, BinaryOp::Eq, l, Some(r));
    let low = binary(&mut q, BinaryOp::Lt, l, None);
    let high = binary(&mut q, BinaryOp::GtEq, r, None);
    let lhs = wrap_selection(vec![low], a, &mut q);
    let rhs = wrap_selection(vec![high], b, &mut q);
    for kind in [JoinType::LeftOuter, JoinType::Inner] {
        let j = join(&mut q, kind.clone(), lhs, rhs, key);
        let root = OperatorData::Output(Output {
            execution: Execution::Logical,
            input: j,
        })
        .add(&mut q);
        let result = optimize(q.clone(), root);
        let OperatorData::Output(out) = result.root().unwrap().get(&result) else {
            panic!()
        };
        if kind == JoinType::LeftOuter {
            let kept = expect_join(&result, out.input);
            assert_eq!((kept.outer, kept.on), (lhs, key));
            expect_empty(&result, kept.inner, &[r]);
        } else {
            expect_empty(&result, out.input, &[l, r]);
        }
    }
}
