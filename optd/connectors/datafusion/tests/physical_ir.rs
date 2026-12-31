use datafusion::arrow::{array::Int64Array, datatypes::DataType};
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use optd_core::{
    BinaryOp, ColumnData, ConstScan, CrossProduct, Execution, ExprData, Join, JoinType,
    MemoryCatalog, NaryOp, OperatorData, OptimizerContext, Output, PassManager, PlannedQuery,
    QueryContext, ScalarValue, Scan, Selection, TableRef,
    optimize::greedy_join_ordering::GreedyJoinOrdering, physical::ScanMethod,
};
use optd_datafusion::to_df_logical::{ToDFError, to_logical_plan};
use optd_datafusion::to_df_physical::{ToPhysicalError, to_physical_plan};
use std::{num::NonZeroUsize, sync::Arc};

#[tokio::test]
async fn both_bridges_ignore_alternatives_outside_the_logical_root() {
    let mut query = QueryContext::new();
    let column = ColumnData::new("value", DataType::Int64).add(&mut query);
    let value = ExprData::Literal(ScalarValue::Int64(42)).add(&mut query);
    let logical = ConstScan {
        execution: Execution::Logical,
        columns: vec![column],
        rows: vec![vec![value]],
    };
    let root = OperatorData::ConstScan(logical.clone()).add(&mut query);
    query.set_root(root);
    let original = query.pretty();
    let alternative = OperatorData::ConstScan(ConstScan {
        execution: Execution::Physical {
            method: (),
            parallelism: NonZeroUsize::MIN,
        },
        ..logical
    })
    .add(&mut query);
    let plan = PlannedQuery::new(query, Arc::new(MemoryCatalog::new("memory", "public")));
    let session = SessionContext::new();
    let logical = to_logical_plan(&plan, &session).await.unwrap();
    let direct = to_physical_plan(&plan, &session).await.unwrap();
    let via_logical = session.execute_logical_plan(logical).await.unwrap();
    for batches in [
        via_logical.collect().await.unwrap(),
        collect(direct, session.task_ctx()).await.unwrap(),
    ] {
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].column(0).as_ref(), &Int64Array::from(vec![42]));
    }
    assert_eq!(plan.query.root(), Some(root));
    assert_eq!(plan.query.pretty(), original);
    assert!(!alternative.get(&plan.query).is_logical());
}

#[tokio::test]
async fn greedy_joins_preserve_column_ordinals_and_values() {
    // Try the reported right-deep tree first, followed by every input order.
    for [a, b, c] in [
        [2, 1, 0],
        [2, 0, 1],
        [1, 2, 0],
        [1, 0, 2],
        [0, 2, 1],
        [0, 1, 2],
    ] {
        let mut query = QueryContext::new();
        let inputs = [0, 1, 2].map(|i| {
            let column = ColumnData::new(format!("t{i}"), DataType::Int64).add(&mut query);
            let value = ExprData::Literal(ScalarValue::Int64(i)).add(&mut query);
            let scan = OperatorData::ConstScan(ConstScan {
                execution: Execution::Logical,
                columns: vec![column],
                rows: vec![vec![value]],
            })
            .add(&mut query);
            (scan, ExprData::ColumnRef(column).add(&mut query))
        });
        let edge = |i: usize, q: &mut QueryContext| {
            ExprData::Binary {
                op: BinaryOp::Gt,
                left: inputs[i].1,
                right: inputs[0].1,
            }
            .add(q)
        };
        let join = |q: &mut QueryContext, outer, inner, on| {
            OperatorData::Join(Join {
                execution: Execution::Logical,
                join_type: JoinType::Inner,
                outer,
                inner,
                on,
            })
            .add(q)
        };
        let inner = if a == 0 {
            OperatorData::CrossProduct(CrossProduct {
                execution: Execution::Logical,
                outer: inputs[b].0,
                inner: inputs[c].0,
            })
            .add(&mut query)
        } else {
            let on = edge(b.max(c), &mut query);
            join(&mut query, inputs[b].0, inputs[c].0, on)
        };
        let on = if a == 0 {
            ExprData::Nary {
                op: NaryOp::And,
                exprs: vec![edge(b, &mut query), edge(c, &mut query)],
            }
            .add(&mut query)
        } else {
            edge(a, &mut query)
        };
        let input = join(&mut query, inputs[a].0, inner, on);
        let output = OperatorData::Output(Output {
            execution: Execution::Logical,
            input,
        })
        .add(&mut query);
        query.set_root(output);
        let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
        let mut context = OptimizerContext::new(query, catalog.clone());
        let mut manager = PassManager::new();
        manager.add_pass(GreedyJoinOrdering::default());
        manager.run(&mut context).unwrap();

        let plan = PlannedQuery::new(context.query, catalog);
        let session = SessionContext::new();
        let plan = to_logical_plan(&plan, &session).await.unwrap();
        let batches = session
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let order = [a, b, c];
        assert_eq!(batches.len(), 1, "{order:?}");
        assert_eq!(batches[0].num_rows(), 1, "{order:?}");
        let values: Vec<_> = batches[0]
            .columns()
            .iter()
            .map(|col| col.as_any().downcast_ref::<Int64Array>().unwrap().value(0))
            .collect();
        assert_eq!(values, order.map(|i| i as i64), "{order:?}");
        let schema = batches[0].schema();
        let names: Vec<_> = schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        assert_eq!(names, order.map(|i| format!("t{i}")), "{order:?}");
    }
}

#[tokio::test]
async fn physical_scan_below_logical_filter_is_not_exported_even_by_scan_fusion() {
    let mut query = QueryContext::new();
    let input = OperatorData::Scan(Scan {
        table: TableRef::bare("unregistered"),
        columns: vec![],
        execution: Execution::Physical {
            method: ScanMethod::Sequential {
                parallel_aware: false,
            },
            parallelism: NonZeroUsize::MIN,
        },
    })
    .add(&mut query);
    let predicate = ExprData::Literal(ScalarValue::Boolean(true)).add(&mut query);
    let root = OperatorData::Selection(Selection {
        input,
        predicate,
        execution: Execution::Logical,
    })
    .add(&mut query);
    query.set_root(root);
    let plan = PlannedQuery::new(query, Arc::new(MemoryCatalog::new("memory", "public")));
    let session = SessionContext::new();
    assert!(
        matches!(to_logical_plan(&plan, &session).await, Err(ToDFError::Unsupported(message)) if message.contains("physical operator"))
    );
    assert!(
        matches!(to_physical_plan(&plan, &session).await, Err(ToPhysicalError::Unsupported(message)) if message.contains("physical operator"))
    );
}
