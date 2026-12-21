use std::sync::Arc;

use datafusion::{
    physical_plan::{collect, displayable},
    prelude::SessionContext,
};
use optd_core::{
    MemoryCatalog, OperatorRewriteAdaptor, OptimizerContext, PassManager, PredicatePushdown,
    QueryContext,
};
use optd_datafusion::{from_df_logical::from_logical_plan, to_df_physical::to_physical_plan};

async fn assert_probe_error(sql: &str, join: &str) {
    let session = SessionContext::new();
    for statement in [
        "CREATE TABLE a (k BIGINT)",
        "CREATE TABLE b (k BIGINT, v BIGINT)",
        "INSERT INTO a VALUES (1)",
        "INSERT INTO b VALUES (1,0)",
    ] {
        session
            .sql(statement)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
    let plan = session.sql(sql).await.unwrap().into_unoptimized_plan();
    let mut query = QueryContext::new();
    let root = from_logical_plan(&plan, &mut query).unwrap();
    query.set_root(root);
    for pushdown in [false, true] {
        let mut ctx = OptimizerContext::new(
            query.clone(),
            Arc::new(MemoryCatalog::new("memory", "public")),
        );
        if pushdown {
            let mut pm = PassManager::new();
            pm.add_pass(OperatorRewriteAdaptor::new(PredicatePushdown));
            pm.run(&mut ctx).unwrap();
        }
        let direct = to_physical_plan(&ctx.into_planned_query(), &session)
            .await
            .unwrap();
        let physical = displayable(direct.as_ref()).indent(true).to_string();
        assert!(physical.contains(join), "{physical}");
        let Err(error) = collect(direct, session.task_ctx()).await else {
            panic!("expected division error for {sql}, pushdown={pushdown}\n{physical}");
        };
        assert!(
            error.to_string().contains("Divide by zero"),
            "{error}\n{physical}"
        );
    }
}

#[tokio::test]
async fn unilateral_on_preserves_throwing_probe() {
    assert_probe_error(
        "SELECT r.z FROM a JOIN (SELECT k,10/v AS z FROM b) r ON a.k=r.k AND a.k=2",
        "HashJoinExec",
    )
    .await;
}

#[tokio::test]
async fn unilateral_on_preserves_throwing_aggregate() {
    assert_probe_error(
        "SELECT r.z FROM a JOIN (SELECT k,MAX(10/v) AS z FROM b GROUP BY k) r ON a.k=r.k AND a.k=2",
        "HashJoinExec",
    )
    .await;
}

#[tokio::test]
async fn where_through_alias_preserves_throwing_probe() {
    assert_probe_error(
        "SELECT x.z FROM (SELECT a.k,r.z FROM a JOIN (SELECT k,10/v AS z FROM b) r \
         ON a.k=r.k) x WHERE x.k=2",
        "HashJoinExec",
    )
    .await;
}

#[tokio::test]
async fn nullable_hash_key_through_alias_preserves_throwing_probe() {
    assert_probe_error(
        "SELECT x.z FROM (SELECT a.n,r.k,r.z FROM (SELECT CAST(NULL AS BIGINT) AS n FROM a) a \
         CROSS JOIN (SELECT k,10/v AS z FROM b) r) x WHERE x.n=x.k",
        "CrossJoinExec",
    )
    .await;
}

#[tokio::test]
async fn cross_product_where_preserves_throwing_probe() {
    assert_probe_error(
        "SELECT r.z FROM a CROSS JOIN (SELECT k,10/v AS z FROM b) r WHERE a.k=2",
        "CrossJoinExec",
    )
    .await;
}

#[tokio::test]
async fn unilateral_where_preserves_throwing_probe() {
    assert_probe_error(
        "SELECT r.z FROM a JOIN (SELECT k,10/v AS z FROM b) r ON a.k=r.k WHERE a.k=2",
        "HashJoinExec",
    )
    .await;
}
