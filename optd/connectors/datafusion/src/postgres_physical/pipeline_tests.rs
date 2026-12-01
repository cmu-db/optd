use super::{PhysicalTree, plan_sql_with_catalog};
use crate::postgres_import::{PgExportBundle, ValidatedImport, validate_bundle};
use serde_json::json;
fn catalog() -> ValidatedImport {
    let mut bundle: PgExportBundle = serde_json::from_str(include_str!(
        "../../tests/fixtures/synthetic-pg-export.json"
    ))
    .unwrap();
    bundle.relations[0].all_visible_pages = 0;
    // Deliberately bloated, heap-dependent (VM=0) synthetic index:
    // broad access should lose to sequential I/O; no benchmark claim is made.
    bundle.relations[0].indexes=vec![serde_json::from_value(json!({"name":"t_x_idx","method":"btree","kind":"i","valid":true,"ready":true,"live":true,"unique":false,"nulls_not_distinct":false,"pages":64,"rows":1000,"predicate":null,"expressions":null,"definition":"CREATE INDEX t_x_idx ON t(x)","keys":[{"column":"x","expression":null,"descending":false,"nulls_first":false,"opclass":"int8_ops","opclass_namespace":"pg_catalog","opclass_default":true,"collation":null,"collation_namespace":null,"collation_deterministic":null}],"includes":[]})).unwrap()];
    validate_bundle(bundle, "physical-test".into()).unwrap()
}
#[tokio::test]
async fn large_join_selects_physical_methods_without_changing_leading() {
    let mut sql = String::from("SELECT r0.x FROM t r0");
    for i in 1..=8 {
        sql.push_str(&format!(" JOIN t r{i} ON r{}.x = r{i}.x", i - 1));
    }
    let response = plan_sql_with_catalog(&catalog(), &sql)
        .await
        .unwrap()
        .response;
    let logical = crate::postgres_advisor::plan_sql(&catalog().snapshot, &sql)
        .await
        .unwrap();
    assert_eq!(response.hints.first(), logical.response.hints.first());
    assert!(response.hinted_sql.ends_with(&sql));
    assert!(response.physical.is_some(), "{:?}", response.warnings);
    assert_eq!(response.hints.len(), 18); // Leading + nine scans + eight joins.
}

#[tokio::test]
async fn hint_failure_preserves_optimized_relational_plan() {
    let sql = "SELECT a.x FROM t a JOIN t b USING (x)";
    let output = plan_sql_with_catalog(&catalog(), sql).await.unwrap();
    assert!(output.plan.query.root().is_some());
    assert!(output.response.passes.len() > 1);
    assert_eq!(output.response.original_sql, sql);
    assert!(output.response.hint_error.is_none());
    assert!(output.response.hinted_sql.ends_with(sql));
    assert_eq!(output.response.hints.len(), 1);
    assert!(output.response.hints[0].starts_with("Leading("));
    assert!(
        output
            .response
            .warnings
            .iter()
            .any(|warning| warning.contains("Physical methods unavailable"))
    );
    assert!(output.response.physical.is_none());
}

#[tokio::test]
async fn selective_index_and_unselective_sequential_hints_come_from_chosen_candidates() {
    let catalog = catalog();
    let sql = "SELECT x FROM t WHERE x=15  -- byte preserved\n";
    let output = plan_sql_with_catalog(&catalog, sql).await.unwrap();
    assert!(matches!(
        output.response.physical.as_ref().unwrap().tree,
        PhysicalTree::Index { .. }
    ));
    assert!(
        output
            .response
            .hints
            .iter()
            .any(|hint| hint.starts_with("IndexScan("))
    );
    assert!(output.response.hinted_sql.ends_with(sql));
    let output = plan_sql_with_catalog(&catalog, "SELECT x FROM t WHERE x>=0")
        .await
        .unwrap();
    assert!(matches!(
        output.response.physical.unwrap().tree,
        PhysicalTree::Sequential { .. }
    ));
    assert_eq!(output.response.hints, ["SeqScan(\"t\")"]);
}
#[tokio::test]
async fn alias_safe_parameterized_self_join_and_covering_candidate_pipeline() {
    let catalog = catalog();
    let output = plan_sql_with_catalog(
        &catalog,
        "SELECT a.x,b.x FROM t a JOIN t b ON a.x=b.x WHERE a.x=15",
    )
    .await
    .unwrap();
    let physical = output.response.physical.unwrap();
    assert!(
        matches!(physical.tree,PhysicalTree::NestedLoop{inner,..} if matches!(*inner,PhysicalTree::Index{parameterized:true,..})),
        "{:?}",
        output.response.hints
    );
    assert!(
        output
            .response
            .hints
            .iter()
            .any(|hint| hint.starts_with("NestLoop("))
    );
    assert!(
        output
            .response
            .hints
            .iter()
            .any(|hint| hint.starts_with("Leading("))
    );
    let mut bundle = catalog.bundle;
    bundle.relations[0].all_visible_pages = bundle.relations[0].pages;
    // Separate compact covering fixture, not the intentionally bloated VM0 index.
    bundle.relations[0].indexes[0].pages = 4;
    let catalog = validate_bundle(bundle, "covering".into()).unwrap();
    let output = plan_sql_with_catalog(&catalog, "SELECT x FROM t")
        .await
        .unwrap();
    assert!(matches!(
        output.response.physical.unwrap().tree,
        PhysicalTree::Index { covering: true, .. }
    ));
    assert!(
        output
            .response
            .warnings
            .iter()
            .any(|warning| warning.contains("never guarantees zero heap fetches"))
    );
}
