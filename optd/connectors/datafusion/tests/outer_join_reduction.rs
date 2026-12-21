use datafusion::{
    arrow::array::Int64Array,
    physical_plan::{collect, displayable},
    prelude::SessionContext,
};
use optd_core::{
    MemoryCatalog, OperatorRewriteAdaptor, OptimizerContext, PassManager, PredicatePushdown,
    QueryContext,
};
use optd_datafusion::{
    from_df_logical::from_logical_plan, to_df_logical::to_logical_plan,
    to_df_physical::to_physical_plan,
};
use std::sync::Arc;

#[tokio::test]
async fn reduced_join_keeps_nullable_output_in_both_bridges() {
    let session = SessionContext::new();
    for sql in [
        "CREATE TABLE a (k BIGINT NOT NULL)",
        "CREATE TABLE b (v BIGINT NOT NULL)",
        "INSERT INTO a VALUES (1),(2)",
        "INSERT INTO b VALUES (2),(3)",
    ] {
        session.sql(sql).await.unwrap().collect().await.unwrap();
    }
    let plan = session
        .sql("SELECT b.v,a.k FROM a LEFT JOIN b ON a.k=b.v WHERE b.v IS NOT NULL")
        .await
        .unwrap()
        .into_unoptimized_plan();
    let mut q = QueryContext::new();
    let root = from_logical_plan(&plan, &mut q).unwrap();
    q.set_root(root);
    let mut ctx = OptimizerContext::new(q, Arc::new(MemoryCatalog::new("memory", "public")));
    let mut pm = PassManager::new();
    pm.add_pass(OperatorRewriteAdaptor::new(PredicatePushdown));
    pm.run(&mut ctx).unwrap();
    let planned = ctx.into_planned_query();
    let direct = to_physical_plan(&planned, &session).await.unwrap();
    let physical = displayable(direct.as_ref()).indent(true).to_string();
    assert!(physical.contains("join_type=Inner"), "{physical}");
    let logical = to_logical_plan(&planned, &session).await.unwrap();
    assert!(plan.schema().field(0).is_nullable());
    assert!(!plan.schema().field(1).is_nullable());
    for schema in [direct.schema(), logical.schema().inner().clone()] {
        assert_eq!(schema.fields(), plan.schema().fields());
    }
    let batches = collect(direct, session.task_ctx()).await.unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let row = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    assert_eq!(row.column(0).as_ref(), &Int64Array::from(vec![2]));
}
