#![recursion_limit = "256"]
#[path = "postgres_import/indexes.rs"]
mod indexes;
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
fn pg19_package() -> Value {
    let mut value = package();
    value["format_version"] = json!(2);
    value["source"]["postgres_version"] = json!(190000);
    value["settings"]["physical"] = json!({
        "max_worker_processes": 8, "max_parallel_workers": 4,
        "parallel_leader_participation": false,
        "parallel_setup_cost": 1000.0, "parallel_tuple_cost": 0.1,
        "min_parallel_table_scan_bytes": 8388608, "min_parallel_index_scan_bytes": 524288,
        "hash_mem_multiplier": 2.0, "block_size_bytes": 8192
    });
    value["relations"][0]["parallel_workers"] = json!(-1);
    value["relations"][0]["indexes"][0]["size_bytes"] = json!(16384);
    value
}

fn validate(value: Value) -> optd_datafusion::postgres_import::ValidatedImport {
    validate_bundle(
        serde_json::from_value(value).unwrap(),
        "immutable-v1".into(),
    )
    .unwrap()
}
#[test]
fn only_complete_pg19_exports_authorize_parallel_search() {
    let legacy = validate(package());
    assert_eq!(legacy.bundle().settings.max_parallel_workers_per_gather, 2);
    assert_eq!(legacy.parallel_worker_limit(), 0);
    assert!(
        legacy
            .warnings()
            .iter()
            .any(|warning| warning.contains("serial"))
    );
    assert_eq!(serde_json::to_value(legacy.bundle()).unwrap(), package());

    let current = validate(pg19_package());
    assert_eq!(current.parallel_worker_limit(), 2);
    let settings = current.bundle().settings.physical.as_ref().unwrap();
    assert!(!settings.parallel_leader_participation);
    assert_eq!(settings.parallel_tuple_cost, 0.1);
    let table = &current.bundle().relations[0];
    assert_eq!(table.parallel_workers, Some(-1));
    assert_eq!(table.indexes[0].size_bytes, Some(16384));

    let mut serial = pg19_package();
    serial["settings"]["max_parallel_workers_per_gather"] = json!(0);
    assert_eq!(validate(serial).parallel_worker_limit(), 0);
}

#[test]
fn pg19_cost_inputs_respect_qualification_and_unknown_populations() {
    use optd_core::{TableRef, physical::postgres::PgRelationStats};

    assert_eq!(
        validate(package()).planning_metadata().unwrap_err().code,
        "unsupported_format"
    );
    let mut value = pg19_package();
    value["settings"]["seq_page_cost"] = json!(3.5);
    value["settings"]["physical"]["parallel_setup_cost"] = json!(91);
    value["settings"]["physical"]["parallel_tuple_cost"] = json!(0.04);
    value["settings"]["physical"]["hash_mem_multiplier"] = json!(3);
    let mut unique = value["relations"][0]["indexes"][0].clone();
    unique["name"] = json!("t_unique");
    unique["unique"] = json!(true);
    unique["immediate"] = json!(true);
    unique["check_xmin"] = json!(false);
    unique["predicate"] = Value::Null;
    unique["rows"] = json!(1000);
    unique["definition"] = json!("CREATE UNIQUE INDEX t_unique ON t(x)");
    value["relations"][0]["indexes"]
        .as_array_mut()
        .unwrap()
        .push(unique);
    let mut unknown = value["relations"][0].clone();
    unknown["name"] = json!("unanalyzed");
    unknown["rows"] = json!(-1);
    unknown["indexes"] = json!([]);
    value["relations"].as_array_mut().unwrap().push(unknown);
    let metadata = validate(value).planning_metadata().unwrap();
    let indexes = &metadata.unique_btrees[&TableRef::bare("t")];
    assert_eq!(indexes.len(), 1);
    assert_eq!(indexes["t_unique"].column, "x");
    assert_eq!(indexes["t_unique"].tree_height, None);
    assert_eq!(metadata.total_table_pages, None);
    assert_eq!(metadata.seq_page_cost, 3.5);
    assert_eq!(metadata.parallel_setup_cost, 91.0);
    assert_eq!(metadata.parallel_tuple_cost, 0.04);
    assert_eq!(metadata.hash_mem_multiplier, 3.0);
    assert!(!metadata.parallel_leader_participation);
    assert_eq!(metadata.max_parallel_workers_per_gather, 2);
    for table in [
        TableRef::bare("t"),
        TableRef::partial("public", "t"),
        TableRef::full("pg", "public", "t"),
    ] {
        assert_eq!(
            metadata.relations[&table],
            PgRelationStats {
                pages: 20.0,
                rows: 1000.0
            }
        );
    }
    assert!(
        !metadata
            .relations
            .contains_key(&TableRef::partial("other", "t"))
    );
    assert!(
        !metadata
            .relations
            .contains_key(&TableRef::bare("unanalyzed"))
    );
}

#[test]
fn hash_key_evidence_distinguishes_absent_and_discarded_mcvs() {
    use optd_core::{TableRef, physical::postgres::PgHashKeyStats};
    let evidence = |value: &Value| {
        let metadata = validate(value.clone()).planning_metadata().unwrap();
        let lookup = |table| metadata.hash_keys.get(&table)?.get("x").copied();
        let key = lookup(TableRef::bare("t"));
        assert_eq!(key, lookup(TableRef::partial("public", "t")));
        key
    };
    let mut value = pg19_package();
    let column = &mut value["relations"][0]["columns"][0];
    column["null_frac"] = json!(0.7);
    column["mcv_frequencies"] = json!([0.02, 0.2001]);
    assert_eq!(evidence(&value), Some(PgHashKeyStats::MostCommon(0.2001)));
    value["relations"][0]["columns"][0]["mcv_frequencies"] = json!([0.0001, 0.0001]);
    assert_eq!(evidence(&value), None);
    let column = &mut value["relations"][0]["columns"][0];
    column["mcv_frequencies"] = Value::Null;
    column["mcv_values"] = Value::Null;
    assert_eq!(evidence(&value), Some(PgHashKeyStats::HistogramOnly));
    value["relations"][0]["columns"][0]["histogram_bounds"] = Value::Null;
    assert_eq!(evidence(&value), None);
}

#[test]
fn export_version_must_match_the_server_major() {
    for (format, server) in [
        (1, 190000),
        (2, 170009),
        (1, 180000),
        (3, 190000),
        (2, 200000),
    ] {
        let mut value = pg19_package();
        value["format_version"] = json!(format);
        value["source"]["postgres_version"] = json!(server);
        let error = validate_bundle(serde_json::from_value(value).unwrap(), "bad".into())
            .err()
            .unwrap();
        assert_eq!(error.code, "unsupported_format");
    }
}

#[test]
fn incomplete_or_invalid_physical_metadata_never_becomes_ready() {
    let mut legacy = package();
    legacy["settings"]["physical"] = pg19_package()["settings"]["physical"].take();
    assert!(validate_bundle(serde_json::from_value(legacy).unwrap(), "bad".into()).is_err());
    for (path, invalid) in [
        ("/settings/physical", Value::Null),
        ("/settings/work_mem_bytes", json!(0)),
        ("/settings/effective_cache_bytes", json!(1)),
        ("/settings/join_collapse_limit", json!(0)),
        ("/settings/max_parallel_workers_per_gather", json!(1025)),
        ("/settings/physical/max_parallel_workers", json!(1025)),
        ("/settings/physical/max_worker_processes", json!(262144)),
        ("/settings/physical/hash_mem_multiplier", json!(0.9)),
        ("/settings/physical/parallel_setup_cost", json!(-1)),
        ("/settings/physical/parallel_tuple_cost", json!(-0.01)),
        ("/settings/physical/block_size_bytes", json!(0)),
        (
            "/settings/physical/min_parallel_table_scan_bytes",
            json!(2049),
        ),
        ("/relations/0/parallel_workers", json!(-2)),
        ("/relations/0/parallel_workers", Value::Null),
        ("/relations/0/indexes/0/size_bytes", json!(8193)),
        ("/relations/0/indexes/0/size_bytes", Value::Null),
    ] {
        let mut value = pg19_package();
        *value.pointer_mut(path).unwrap() = invalid;
        let bundle = serde_json::from_value(value).unwrap();
        assert!(validate_bundle(bundle, "bad".into()).is_err(), "{path}");
    }
    let mut value = pg19_package();
    value["settings"]["physical"]
        .as_object_mut()
        .unwrap()
        .remove("parallel_leader_participation");
    assert!(serde_json::from_value::<PgExportBundle>(value).is_err());
}

#[test]
fn basic_conversion_scales_negative_ndv_by_total_rows_not_non_null_rows() {
    let imported = validate(package());
    let stats = imported.snapshot().tables[0].statistics.as_ref().unwrap();
    assert_eq!(stats.row_count, Some(1000));
    assert_eq!(stats.column_statistics["x"].frequency, Some(900));
    assert_eq!(stats.column_statistics["x"].distinct, Some(500));
    assert!(stats.column_statistics["x"].lower_bound.is_none());
    assert!(stats.column_statistics["x"].upper_bound.is_none());
    assert_eq!(
        imported.bundle().relations[0].indexes[0]
            .predicate
            .as_deref(),
        Some("x > 1")
    );
}
#[test]
fn unknown_reltuples_remains_unknown_not_zero() {
    let mut value = package();
    value["relations"][0]["rows"] = json!(-1);
    let imported = validate(value);
    let stats = imported.snapshot().tables[0].statistics.as_ref().unwrap();
    assert_eq!(stats.row_count, None);
    assert_eq!(stats.column_statistics["x"].frequency, None);
    assert_eq!(stats.column_statistics["x"].distinct, None);
    assert!(
        imported
            .warnings()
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
    let stats = &imported.snapshot().tables[0]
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
    let stats = &imported.snapshot().tables[0]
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
    let distribution = imported.snapshot().tables[0]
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
    let non_null = imported.snapshot().tables[0]
        .statistics
        .as_ref()
        .unwrap()
        .column_statistics["x"]
        .frequency
        .unwrap();
    assert_eq!(non_null - represented, 7200);
    assert!(
        imported
            .warnings()
            .iter()
            .any(|warning| warning.contains("MCV list truncated"))
    );
    assert!(imported.bundle().source.sample_rows.is_none());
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
