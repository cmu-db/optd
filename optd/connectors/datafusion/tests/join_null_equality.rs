use std::sync::Arc;

use datafusion::prelude::SessionContext;
use optd_core::{MemoryCatalog, OptimizerContext, QueryContext};
use optd_datafusion::{from_df_logical::from_logical_plan, to_df_logical::to_logical_plan};

#[tokio::test]
async fn nested_inner_joins_keep_independent_null_equality() {
    let session = SessionContext::new();
    for table in ["a", "b", "c"] {
        for sql in [
            format!("CREATE TABLE {table} (k BIGINT, id BIGINT)"),
            format!("INSERT INTO {table} VALUES (NULL, 1)"),
        ] {
            session.sql(&sql).await.unwrap().collect().await.unwrap();
        }
    }
    for (child, parent, expected) in [
        ("a.k = b.k", "b.id IS NOT DISTINCT FROM c.id", 0),
        ("a.k IS NOT DISTINCT FROM b.k", "b.id = c.id", 1),
        (
            "a.k = b.k AND a.id IS NOT DISTINCT FROM b.id",
            "b.id IS NOT DISTINCT FROM c.id",
            0,
        ),
        (
            "a.k IS NOT DISTINCT FROM b.k",
            "b.k IS NOT DISTINCT FROM c.k",
            1,
        ),
    ] {
        let sql = format!("SELECT a.k, b.k, c.k FROM a JOIN b ON {child} JOIN c ON {parent}");
        let plan = session.sql(&sql).await.unwrap().into_unoptimized_plan();
        let mut query = QueryContext::new();
        let root = from_logical_plan(&plan, &mut query).unwrap();
        query.set_root(root);
        let planned =
            OptimizerContext::new(query, Arc::new(MemoryCatalog::new("memory", "public")))
                .into_planned_query();
        let exported = to_logical_plan(&planned, &session).await.unwrap();
        assert_eq!(exported.schema(), plan.schema(), "{sql}");
        let batches = session
            .execute_logical_plan(exported)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            expected,
            "{sql}"
        );
    }
}
