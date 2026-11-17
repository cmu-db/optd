#![recursion_limit = "256"]
use optd_datafusion::postgres_import::{PgExportBundle, validate_bundle};
use serde_json::{Value, json};

fn package() -> Value {
    json!({"format_version":1,
      "source":{"postgres_version":170009,"database":"test_fixture","schema":"public","collected_at":"2026-01-01T00:00:00Z","encoding":"UTF8","collate":"C","ctype":"C","collection":"postgres_catalog_and_pg_stats","sample_rows":null,"sensitive_values":true},
      "settings":{"seq_page_cost":1.0,"random_page_cost":4.0,"cpu_tuple_cost":0.01,"cpu_index_tuple_cost":0.005,"cpu_operator_cost":0.0025,"effective_cache_bytes":1073741824,"work_mem_bytes":4194304,"join_collapse_limit":8,"from_collapse_limit":8,"geqo_threshold":12,"max_parallel_workers_per_gather":2},
      "relations":[{"name":"t","schema":"public","kind":"r","is_partition":false,"rows":1000.0,"pages":20,"all_visible_pages":10,"size_bytes":163840,
        "columns":[{"name":"x","attnum":1,"type_oid":20,"type_namespace":"pg_catalog","type_name":"int8","typmod":-1,"formatted_type":"bigint","not_null":false,"collation":null,"collation_namespace":null,"collation_deterministic":null,
          "null_frac":0.1,"n_distinct":-0.5,"avg_width":8,"correlation":0.4,"mcv_values":["7","9"],"mcv_frequencies":[0.5,0.1],"histogram_bounds":["0","4","10"]}],
        "constraints":[],"indexes":[{"name":"partial_x","method":"btree","kind":"i","valid":true,"ready":true,"live":true,"unique":false,"nulls_not_distinct":false,"pages":2,"rows":100.0,"predicate":"x > 1","expressions":null,"definition":"CREATE INDEX partial_x ON t(x) WHERE x > 1",
          "keys":[{"column":"x","expression":null,"descending":false,"nulls_first":false,"opclass":"int8_ops","opclass_namespace":"pg_catalog","opclass_default":true,"collation":null,"collation_namespace":null,"collation_deterministic":null}],"includes":[]}]}]})
}
fn validate(value: Value) -> optd_datafusion::postgres_import::ValidatedImport {
    validate_bundle(
        serde_json::from_value(value).unwrap(),
        "immutable-v1".into(),
    )
    .unwrap()
}
#[test]
fn basic_conversion_scales_negative_ndv_by_total_rows_not_non_null_rows() {
    let imported = validate(package());
    let stats = imported.snapshot.tables[0].statistics.as_ref().unwrap();
    assert_eq!(stats.row_count, Some(1000));
    assert_eq!(stats.column_statistics["x"].frequency, Some(900));
    assert_eq!(stats.column_statistics["x"].distinct, Some(500));
    assert!(stats.column_statistics["x"].lower_bound.is_none());
    assert!(stats.column_statistics["x"].upper_bound.is_none());
    assert_eq!(
        imported.bundle.relations[0].indexes[0].predicate.as_deref(),
        Some("x > 1")
    );
}
#[test]
fn unknown_reltuples_remains_unknown_not_zero() {
    let mut value = package();
    value["relations"][0]["rows"] = json!(-1);
    let imported = validate(value);
    let stats = imported.snapshot.tables[0].statistics.as_ref().unwrap();
    assert_eq!(stats.row_count, None);
    assert_eq!(stats.column_statistics["x"].frequency, None);
    assert_eq!(stats.column_statistics["x"].distinct, None);
    assert!(
        imported
            .warnings
            .iter()
            .any(|warning| warning.contains("unknown reltuples"))
    );
}
#[test]
fn malformed_or_unsupported_packages_have_no_partially_ready_snapshot() {
    let mut invalids = vec![];
    let mut value = package();
    value["relations"][0]["columns"][0]["null_frac"] = json!(1.1);
    invalids.push(value);
    let mut value = package();
    value["relations"][0]["columns"][0]["mcv_frequencies"] = json!([0.95, 0.1]);
    invalids.push(value);
    let mut value = package();
    value["relations"][0]["columns"][0]["mcv_values"] = json!(["7", "7"]);
    invalids.push(value);
    let mut value = package();
    value["relations"][0]["columns"][0]["type_oid"] = json!(9999);
    invalids.push(value);
    let mut value = package();
    value["relations"][0]["columns"][0]["type_namespace"] = json!("user_types");
    invalids.push(value);
    let mut value = package();
    let first = value["relations"][0].clone();
    value["relations"].as_array_mut().unwrap().push(first);
    invalids.push(value);
    for value in invalids {
        let bundle: PgExportBundle = serde_json::from_value(value).unwrap();
        assert!(validate_bundle(bundle, "v".into()).is_err());
    }
    let mut value = package();
    value["connection_string"] = json!("must-not-be-accepted");
    assert!(serde_json::from_value::<PgExportBundle>(value).is_err());
}

#[test]
fn converted_distributions_preserve_total_null_mcv_and_residual_histogram_mass() {
    let imported = validate(package());
    let stats = &imported.snapshot.tables[0]
        .statistics
        .as_ref()
        .unwrap()
        .column_statistics["x"];
    let distribution = stats
        .distribution
        .as_ref()
        .expect("rich statistics must reach the estimator");
    assert_eq!(distribution.null_count.as_ref().unwrap().count, 100);
    let entries = distribution.most_common_values.as_ref().unwrap().entries();
    assert_eq!(entries[0].frequency, 500);
    assert_eq!(entries[1].frequency, 100);
    let buckets = distribution.histogram.as_ref().unwrap().buckets();
    assert_eq!(
        buckets.iter().map(|bucket| bucket.frequency).sum::<usize>(),
        300
    );
    assert!(buckets.len() <= optd_core::catalog::MAX_HISTOGRAM_BUCKETS);
    assert!(stats.lower_bound.is_none() && stats.upper_bound.is_none());
}

#[test]
fn decimal_mcv_values_never_round_trip_through_float() {
    let mut value = package();
    let column = &mut value["relations"][0]["columns"][0];
    column["type_name"] = json!("numeric");
    column["type_oid"] = json!(1700);
    column["typmod"] = json!(4 + (18 << 16) + 2);
    column["formatted_type"] = json!("numeric(18,2)");
    column["mcv_values"] = json!(["90071992547409.93"]);
    column["mcv_frequencies"] = json!([0.5]);
    column["histogram_bounds"] = json!(["90071992547400.00", "90071992547499.99"]);
    let imported = validate(value);
    let stats = &imported.snapshot.tables[0]
        .statistics
        .as_ref()
        .unwrap()
        .column_statistics["x"];
    let datum = &stats
        .distribution
        .as_ref()
        .unwrap()
        .most_common_values
        .as_ref()
        .unwrap()
        .entries()[0]
        .value;
    assert_eq!(
        *datum,
        optd_core::ScalarValue::Decimal128 {
            value: 9007199254740993,
            precision: 18,
            scale: 2
        }
    );
}

#[test]
fn truncation_and_histogram_merging_preserve_omitted_mcv_mass() {
    let mut value = package();
    value["relations"][0]["rows"] = json!(100000);
    let column = &mut value["relations"][0]["columns"][0];
    column["mcv_values"] = json!((0..200).map(|value| value.to_string()).collect::<Vec<_>>());
    column["mcv_frequencies"] = json!(vec![0.001; 200]);
    column["histogram_bounds"] = json!(
        (0..=100)
            .map(|value| (1000 + value * 1000).to_string())
            .collect::<Vec<_>>()
    );
    let imported = validate(value);
    let distribution = imported.snapshot.tables[0]
        .statistics
        .as_ref()
        .unwrap()
        .column_statistics["x"]
        .distribution
        .as_ref()
        .unwrap();
    let mcv = distribution.most_common_values.as_ref().unwrap();
    assert_eq!(mcv.entries().len(), 128);
    assert_eq!(
        mcv.entries()
            .iter()
            .map(|entry| entry.frequency)
            .sum::<usize>(),
        12800
    );
    assert_eq!(
        mcv.completeness(),
        optd_core::StatisticsCompleteness::Partial
    );
    let histogram = distribution.histogram.as_ref().unwrap();
    assert_eq!(histogram.buckets().len(), 32);
    assert_eq!(
        histogram
            .buckets()
            .iter()
            .map(|bucket| bucket.frequency)
            .sum::<usize>(),
        70000
    );
    // 7,200 omitted heavy-hitter rows remain unknown, not reassigned to histogram.
    let represented = mcv
        .entries()
        .iter()
        .map(|entry| entry.frequency)
        .sum::<usize>()
        + histogram
            .buckets()
            .iter()
            .map(|bucket| bucket.frequency)
            .sum::<usize>();
    let non_null = imported.snapshot.tables[0]
        .statistics
        .as_ref()
        .unwrap()
        .column_statistics["x"]
        .frequency
        .unwrap();
    assert_eq!(non_null - represented, 7200);
    assert!(
        imported
            .warnings
            .iter()
            .any(|warning| warning.contains("MCV list truncated"))
    );
    assert!(imported.bundle.source.sample_rows.is_none());
}

#[test]
fn malformed_constraints_and_lossy_decimal_values_do_not_become_ready() {
    let mut value = package();
    value["relations"][0]["constraints"] = json!([{"name":"broken_key","kind":"u","validated":true,"deferrable":false,"initially_deferred":false,"columns":["missing"],"target_schema":null,"target_table":null,"target_columns":null,"definition":"UNIQUE(missing)"}]);
    assert!(validate_bundle(serde_json::from_value(value).unwrap(), "bad".into()).is_err());
    let mut value = package();
    let column = &mut value["relations"][0]["columns"][0];
    column["type_name"] = json!("numeric");
    column["type_oid"] = json!(1700);
    column["typmod"] = json!(4 + (18 << 16) + 2);
    column["mcv_values"] = json!(["1.234", "9.00"]);
    assert!(validate_bundle(serde_json::from_value(value).unwrap(), "bad".into()).is_err());
}
