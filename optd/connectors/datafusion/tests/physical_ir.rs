use datafusion::arrow::{array::Int64Array, datatypes::DataType};
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use optd_core::physical::ScanMethod;
use optd_core::{
    ColumnData, ConstScan, Execution, ExprData, MemoryCatalog, OperatorData, PlannedQuery,
    QueryContext, ScalarValue, Scan, Selection, TableRef,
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
