use super::{indexed, validate};
use optd_core::physical::{CostModel, postgres::PostgresCostModel};
use optd_core::{OperatorData, PhysicalDecision};
use optd_datafusion::postgres_advisor::plan_imported_sql;
use serde_json::{Value, json};

fn catalog() -> Value {
    let mut value = indexed();
    value["settings"]["effective_cache_bytes"] = json!(128 * 8192);
    let table = &mut value["relations"][0];
    table["rows"] = json!(16);
    table["pages"] = json!(128);
    table["size_bytes"] = json!(128 * 8192);
    let index = &mut table["indexes"][0];
    index["pages"] = json!(8);
    index["size_bytes"] = json!(8 * 8192);
    index["rows"] = json!(16);
    index["measured_height"] = json!({"version":1,"fastlevel":0});
    let mut other = table.clone();
    other["name"] = json!("other");
    other["pages"] = json!(256);
    other["size_bytes"] = json!(256 * 8192);
    other["indexes"] = json!([]);
    let mut unknown = other.clone();
    unknown["name"] = json!("unknown_rows");
    unknown["rows"] = json!(-1);
    value["relations"]
        .as_array_mut()
        .unwrap()
        .extend([other, unknown]);
    value
}

#[tokio::test]
async fn missing_population_and_oversized_heap_fail_only_when_bound() {
    let mut value = catalog();
    value["relations"][1]["pages"] = json!(i64::MAX);
    let import = validate(value);
    for (name, reason) in [
        ("unknown_rows", "missing PostgreSQL statistics"),
        ("other", "query heap pages"),
    ] {
        let sql = format!("SELECT b.x FROM t a JOIN {name} b ON a.y=b.x");
        let error = plan_imported_sql(&import, &sql).await.err().unwrap();
        assert_eq!(error.code, "optimization_failed");
        assert!(error.message.contains(reason), "{error}");
    }
    plan_imported_sql(&import, "SELECT x FROM t").await.unwrap();
}

#[tokio::test]
async fn repeated_probe_costs_use_only_this_requests_heap_occurrences() {
    let import = validate(catalog());
    for (outer, pages, index_fetches) in [
        ("t", 256.0, 10.0),
        ("other", 384.0, 11.0),
        ("public.t", 256.0, 10.0),
    ] {
        let sql = format!("SELECT b.x FROM {outer} a JOIN public.t b ON a.y=b.x");
        let output = plan_imported_sql(&import, &sql).await.unwrap();
        assert_eq!(
            output.response.hints,
            [
                r#"Leading(("a" "b"))"#,
                r#"SeqScan("a")"#,
                r#"IndexScan("b" "T_x")"#,
                r#"NestLoop("a" "b")"#
            ]
        );
        let PhysicalDecision::Selected { cost, .. } = output.physical.unwrap().decision else {
            panic!()
        };
        let q = &output.plan.query;
        let join = cost
            .nodes()
            .keys()
            .find_map(|op| match op.get(q) {
                OperatorData::Join(j) => Some(j),
                _ => None,
            })
            .unwrap();
        assert_eq!(cost.get(join.outer).unwrap().rows, 16.0);
        let probe = cost.get(join.inner).unwrap();
        assert_eq!(probe.rows, 1.0);
        // With 128 cache blocks, 16 lookups fetch 16 heap pages and 10 or 11
        // index pages. Counting the self-join once would charge only 8 index pages.
        let startup = (4.0 + 50.0) * 0.0025;
        let total = startup + (16.0 + index_fetches) / 16.0 * 4.0 + 0.005 + 0.0025 + 0.01;
        for cost in [probe.cost.first, probe.cost.rescan] {
            assert_eq!(cost.startup, startup);
            assert_eq!(cost.total, total);
        }
        let mut metadata = import.planning_metadata().unwrap();
        assert_eq!(metadata.total_table_pages, None);
        metadata.total_table_pages = Some(pages);
        let independent = PostgresCostModel::new(&metadata)
            .unwrap()
            .cost_plan(&output.plan, cost.root())
            .unwrap();
        assert_eq!(cost, independent);
    }
}
