#[path = "indexes/heap_pages.rs"]
mod heap_pages;

use super::{package, pg19_package, validate};
use optd_core::physical::ScanMethod;
use optd_core::physical::postgres::search::PostgresPhysicalPlanning;
use optd_core::{
    BinaryOp, Execution, ExprData, Operator, OperatorData, OptimizerContext, PassManager,
    PhysicalDecision, QueryContext, Relation, TableRef,
};
use optd_datafusion::postgres_advisor::{PhysicalAdvice, plan_imported_sql, plan_sql};
use optd_datafusion::postgres_import::{PgExportBundle, validate_bundle};
use serde_json::{Value, json};

fn indexed() -> Value {
    let mut export = pg19_package();
    let table = &mut export["relations"][0];
    let mut columns = vec![];
    for (i, name) in ["x", "y", "payload"].into_iter().enumerate() {
        let mut column = table["columns"][0].clone();
        column["name"] = json!(name);
        column["attnum"] = json!(i + 1);
        column["null_frac"] = json!(0.0);
        column["n_distinct"] = json!(-1.0);
        column["mcv_values"] = Value::Null;
        column["mcv_frequencies"] = Value::Null;
        column["histogram_bounds"] = Value::Null;
        columns.push(column);
    }
    table["columns"] = json!(columns);
    let index = &mut table["indexes"][0];
    index["name"] = json!("T_x");
    index["unique"] = json!(true);
    index["immediate"] = json!(true);
    index["check_xmin"] = json!(false);
    index["predicate"] = Value::Null;
    index["rows"] = json!(1000.0);
    index["includes"] = json!(["payload", "y"]);
    index["definition"] = json!("CREATE UNIQUE INDEX \"T_x\" ON t (x) INCLUDE (payload, y)");
    export
}

#[test]
#[ignore = "run separately on an idle host to measure import time"]
fn time_pg19_import() {
    let bytes = serde_json::to_vec(&indexed()).unwrap();
    let import = || {
        let bundle = serde_json::from_slice(&bytes).unwrap();
        let imported = validate_bundle(bundle, "fixture".into()).unwrap();
        std::hint::black_box(imported.planning_metadata().unwrap());
    };
    for _ in 0..100 {
        import();
    }
    let mut samples = Vec::with_capacity(1001);
    for _ in 0..1001 {
        let start = std::time::Instant::now();
        import();
        samples.push(start.elapsed());
    }
    samples.sort_unstable();
    eprintln!(
        "{} bytes, 1001 imports including JSON, validation and PG19 mapping: median {:?}, p95 {:?}",
        bytes.len(),
        samples[500],
        samples[950]
    );
}

fn rejected(value: Value) -> bool {
    match serde_json::from_value::<PgExportBundle>(value) {
        Ok(bundle) => validate_bundle(bundle, "fixture".into()).is_err(),
        Err(_) => true,
    }
}

#[test]
fn pg19_round_trip_preserves_index_identity_order_and_measured_zero() {
    for height in [None, Some(0), Some(2)] {
        let mut value = indexed();
        let indexes = value["relations"][0]["indexes"].as_array_mut().unwrap();
        let mut composite = indexes[0].clone();
        composite["name"] = json!("t_x");
        composite["includes"] = json!(["payload"]);
        composite["definition"] =
            json!("CREATE UNIQUE INDEX t_x ON t (y DESC NULLS FIRST, x) INCLUDE (payload)");
        let mut first = composite["keys"][0].clone();
        first["column"] = json!("y");
        first["descending"] = json!(true);
        first["nulls_first"] = json!(true);
        composite["keys"].as_array_mut().unwrap().insert(0, first);
        indexes.push(composite);
        if let Some(level) = height {
            indexes[0]["measured_height"] = json!({"version":1, "fastlevel":level});
        }
        let imported = validate(value.clone());
        let round_trip = serde_json::to_vec(imported.bundle()).unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&round_trip).unwrap(), value);
        let metadata = imported.planning_metadata().unwrap();
        for table in [
            TableRef::bare("t"),
            TableRef::partial("public", "t"),
            TableRef::full("pg", "public", "t"),
        ] {
            let mapped = &metadata.unique_btrees[&table];
            assert_eq!(mapped.len(), 1);
            assert_eq!(mapped["T_x"].column, "x");
            assert_eq!(mapped["T_x"].tree_height, height);
        }
    }
}

#[test]
fn pg19_include_positions_can_repeat_key_columns() {
    let mut value = indexed();
    let index = &mut value["relations"][0]["indexes"][0];
    let mut second = index["keys"][0].clone();
    second["column"] = json!("y");
    index["keys"].as_array_mut().unwrap().push(second);
    index["unique"] = json!(false);
    index["includes"] = json!(["x", "payload"]);
    index["definition"] = json!("CREATE INDEX \"T_x\" ON t (x, y) INCLUDE (x, payload)");
    let imported = validate(value.clone());
    assert_eq!(serde_json::to_value(imported.bundle()).unwrap(), value);
    assert!(
        imported
            .planning_metadata()
            .unwrap()
            .unique_btrees
            .is_empty()
    );
}

#[test]
fn conflicting_names_and_invalid_measurements_are_rejected() {
    let mut legacy = package();
    legacy["relations"][0]["indexes"][0]["measured_height"] = json!({"version":1,"fastlevel":0});
    assert!(rejected(legacy));
    for measurement in [
        json!({"version":2,"fastlevel":0}),
        json!({"version":1,"fastlevel":-1}),
        json!({"version":1,"fastlevel":32}),
        json!({"fastlevel":0}),
    ] {
        let mut value = indexed();
        value["relations"][0]["indexes"][0]["measured_height"] = measurement;
        assert!(rejected(value));
    }
    let mut value = indexed();
    let mut other = value["relations"][0].clone();
    other["name"] = json!("other");
    value["relations"].as_array_mut().unwrap().push(other);
    assert!(rejected(value));
    for (field, bad) in [
        ("name", json!("t")),
        ("includes", json!(vec!["payload"; 32])),
        ("includes", json!(["missing"])),
    ] {
        let mut value = indexed();
        value["relations"][0]["indexes"][0][field] = bad;
        assert!(rejected(value));
    }
}

#[test]
fn pg19_unproven_uniqueness_stays_raw() {
    for enforced in [None, Some(false), Some(true)] {
        let mut value = indexed();
        let table = &mut value["relations"][0];
        table["columns"][0]["not_null"] = json!(true);
        table["indexes"][0]
            .as_object_mut()
            .unwrap()
            .remove("immediate");
        table["constraints"] = json!([{
            "name":"T_x", "kind":"u", "validated":true, "deferrable":false,
            "initially_deferred":false, "columns":["x"], "definition":"UNIQUE (x)"
        }]);
        if let Some(flag) = enforced {
            table["constraints"][0]["enforced"] = json!(flag);
        }
        let imported = validate(value);
        let stats = imported.snapshot().tables[0].statistics.as_ref().unwrap();
        assert_eq!(
            stats.constraints.unique_keys.len(),
            usize::from(enforced == Some(true))
        );
        assert!(
            imported
                .planning_metadata()
                .unwrap()
                .unique_btrees
                .is_empty()
        );
    }
}

#[test]
fn unsupported_indexes_remain_raw_not_unique_probes() {
    for (path, replacement) in [
        ("/unique", json!(false)),
        ("/method", json!("hash")),
        ("/valid", json!(false)),
        ("/ready", json!(false)),
        ("/live", json!(false)),
        ("/rows", json!(-1.0)),
        ("/immediate", json!(false)),
        ("/check_xmin", json!(true)),
        ("/check_xmin", Value::Null),
        ("/predicate", json!("x > 1")),
        ("/keys/0/opclass", json!("text_ops")),
        ("/keys/0/opclass_default", json!(false)),
        ("/keys/0/opclass_namespace", json!("other")),
        ("/keys/0/collation", json!("C")),
        ("/keys/0/descending", json!(true)),
        ("/keys/0/nulls_first", json!(true)),
    ] {
        let mut value = indexed();
        *value["relations"][0]["indexes"][0]
            .pointer_mut(path)
            .unwrap() = replacement;
        let imported = validate(value);
        assert_eq!(imported.bundle().relations[0].indexes.len(), 1);
        assert!(
            imported
                .planning_metadata()
                .unwrap()
                .unique_btrees
                .is_empty(),
            "{path}"
        );
    }
    let mut value = indexed();
    let index = &mut value["relations"][0]["indexes"][0];
    index["keys"][0]["column"] = Value::Null;
    index["keys"][0]["expression"] = json!("(x + 1)");
    index["expressions"] = json!("(x + 1)");
    assert!(
        validate(value)
            .planning_metadata()
            .unwrap()
            .unique_btrees
            .is_empty()
    );
}

fn scan_index(root: Operator, query: &QueryContext) -> Option<String> {
    let node = root.get(query);
    if let OperatorData::Scan(scan) = node {
        return match &scan.execution {
            Execution::Physical {
                method: ScanMethod::BTree(path),
                ..
            } => Some(path.index.name.clone()),
            Execution::Physical {
                method: ScanMethod::Sequential { .. },
                ..
            } => None,
            Execution::Logical => panic!("expected a physical scan"),
        };
    }
    let inputs = node.inputs();
    assert_eq!(inputs.len(), 1);
    scan_index(inputs[0], query)
}

#[tokio::test]
async fn nullable_join_probe_binds_the_unindexed_outer_occurrence() {
    let sql = "SELECT a.x FROM t a JOIN t b ON a.x=b.y JOIN t c ON b.payload=c.y WHERE c.x=42";
    let mut value = indexed();
    let table = &mut value["relations"][0];
    for column in table["columns"].as_array_mut().unwrap() {
        column["not_null"] = json!(false);
        column["null_frac"] = json!(0.1);
    }
    table["indexes"][0]["measured_height"] = json!({"version":1,"fastlevel":0});
    let output = plan_imported_sql(&validate(value.clone()), sql)
        .await
        .unwrap();
    assert_eq!(
        output.response.hints,
        [
            r#"Leading((("c" "b") "a"))"#,
            r#"IndexScan("c" "T_x")"#,
            r#"SeqScan("b")"#,
            r#"NestLoop("c" "b")"#,
            r#"IndexScan("a" "T_x")"#,
            r#"NestLoop("c" "b" "a")"#,
        ]
    );
    let PhysicalDecision::Selected { cost, .. } = output.physical.unwrap().decision else {
        panic!()
    };
    let query = &output.plan.query;
    let occurrence = |alias: &str| {
        cost.nodes()
            .keys()
            .find_map(|op| match op.get(query) {
                OperatorData::Rename(r) if r.alias == alias => Some(r),
                _ => None,
            })
            .unwrap()
    };
    let (outer, _) = occurrence("b")
        .defs
        .iter()
        .find(|(_, source)| source.get(query).name == "y")
        .unwrap();
    let mut input = occurrence("a").input;
    while let [child] = input.get(query).inputs().as_slice() {
        input = *child;
    }
    let OperatorData::Scan(scan) = input.get(query) else {
        panic!()
    };
    let Execution::Physical {
        method: ScanMethod::BTree(path),
        ..
    } = &scan.execution
    else {
        panic!()
    };
    let [bound] = path.bounds.as_slice() else {
        panic!()
    };
    let ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    } = bound.predicate.get(query)
    else {
        panic!()
    };
    let key = path.index.keys[0].order.expr.get(query);
    let binding = ExprData::ColumnRef(*outer);
    assert!([(key, &binding), (&binding, key)].contains(&(left.get(query), right.get(query))));

    let index = &mut value["relations"][0]["indexes"][0];
    let mut second = index["keys"][0].clone();
    second["column"] = json!("y");
    index["keys"].as_array_mut().unwrap().push(second);
    index["includes"] = json!(["payload"]);
    index["definition"] = json!(r#"CREATE UNIQUE INDEX "T_x" ON t (x, y) INCLUDE (payload)"#);
    let composite = validate(value);
    assert!(
        composite
            .planning_metadata()
            .unwrap()
            .unique_btrees
            .is_empty()
    );
    let output = plan_imported_sql(&composite, sql).await.unwrap();
    assert_eq!(
        output
            .response
            .hints
            .iter()
            .filter(|h| h.starts_with("SeqScan("))
            .count(),
        3
    );
}

#[tokio::test]
async fn advisor_retains_one_priced_winner_and_both_terminal_profiles() {
    let sql = "SELECT \"A\".y FROM public.t \"A\" WHERE \"A\".x = 42 AND \"A\".y > 2";
    for measured in [false, true] {
        let mut value = indexed();
        if measured {
            value["relations"][0]["indexes"][0]["measured_height"] =
                json!({"version":1,"fastlevel":0});
        }
        let output = plan_imported_sql(&validate(value), sql).await.unwrap();
        let result = output.physical.unwrap();
        let PhysicalDecision::Selected { cost, comparisons } = result.decision else {
            panic!("{:?}", result.decision)
        };
        assert!(result.logical_root.get(&output.plan.query).is_logical());
        assert_eq!(output.plan.query.root(), Some(cost.root()));
        assert_eq!(
            scan_index(cost.root(), &output.plan.query).as_deref(),
            measured.then_some("T_x")
        );
        let response = output.response;
        let expected = if measured {
            "IndexScan(\"A\" \"T_x\")"
        } else {
            "SeqScan(\"A\")"
        };
        assert_eq!(response.hints, [expected]);
        assert_eq!(response.hinted_sql, format!("/*+ {expected} */\n{sql}"));
        let Some(PhysicalAdvice::Selected {
            comparisons: reported,
            plan,
            scope: optd_datafusion::postgres_advisor::PhysicalAdviceScope::Full,
        }) = response.physical
        else {
            panic!()
        };
        assert_eq!(reported, comparisons);
        assert_eq!(
            serde_json::to_value(plan).unwrap()["total"],
            cost.get(cost.root()).unwrap().cost.first.total
        );
        let terminal = response
            .passes
            .iter()
            .filter(|p| p.pass_name == "PostgresPhysicalPlanning")
            .collect::<Vec<_>>();
        assert_eq!(terminal.len(), 2);
        assert_eq!(terminal[0].pass_index, terminal[1].pass_index);
        for (i, pass) in terminal.iter().enumerate() {
            assert_eq!(pass.iteration, Some(i + 1));
            assert_eq!(pass.result.as_deref(), Some(["changed", "unchanged"][i]));
            assert!(pass.duration_ms.is_some());
            assert_eq!(
                serde_json::to_value(&pass.root).unwrap()["total"],
                cost.get(cost.root()).unwrap().cost.first.total
            );
        }
    }
}

#[tokio::test]
async fn advisor_skips_unsupported_shapes_and_rejects_unsafe_index_comments() {
    let mut value = indexed();
    let index = &mut value["relations"][0]["indexes"][0];
    index["measured_height"] = json!({"version":1,"fastlevel":1});
    index["name"] = json!("idx*/ unsafe");
    let import = validate(value);
    let err = plan_imported_sql(&import, "SELECT x FROM t WHERE x = 42")
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, "unsafe_index");
    let sql = " SELECT x FROM t ORDER BY x;\n";
    let output = plan_imported_sql(&import, sql).await.unwrap();
    assert_eq!(output.response.hinted_sql, sql);
    assert!(output.response.hints.is_empty());
    assert!(matches!(
        output.response.physical,
        Some(PhysicalAdvice::Unsupported { .. })
    ));
    assert_eq!(
        output.plan.query.root(),
        Some(output.physical.unwrap().logical_root)
    );
    let mut unknown = indexed();
    unknown["relations"][0]["rows"] = json!(-1);
    let error = plan_imported_sql(&validate(unknown), "SELECT x FROM t")
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, "optimization_failed");
    let legacy = plan_imported_sql(&validate(package()), "SELECT x FROM t")
        .await
        .unwrap();
    assert!(legacy.physical.is_none());
    assert!(legacy.response.physical.is_none());
}

#[tokio::test]
async fn fixed_search_runs_after_the_export_is_removed() {
    for measured in [false, true] {
        let mut value = indexed();
        if measured {
            value["relations"][0]["indexes"][0]["measured_height"] =
                json!({"version":1,"fastlevel":0});
        }
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), serde_json::to_vec(&value).unwrap()).unwrap();
        let bundle = serde_json::from_reader(std::fs::File::open(file.path()).unwrap()).unwrap();
        let imported = validate_bundle(bundle, "fixture".into()).unwrap();
        file.close().unwrap();
        let metadata = imported.planning_metadata().unwrap();
        let plan = plan_sql(imported.snapshot(), "SELECT x FROM public.t WHERE x = 42")
            .await
            .unwrap()
            .plan;
        drop(imported);
        let mut context = OptimizerContext::new(plan.query, plan.catalog);
        let mut passes = PassManager::new();
        passes.add_physical_planner(PostgresPhysicalPlanning {
            metadata,
            required: Default::default(),
        });
        passes.run(&mut context).unwrap();
        let decision = &context.physical_planning().unwrap().decision;
        let PhysicalDecision::Selected { cost, .. } = decision else {
            panic!("expected a physical plan")
        };
        assert_eq!(
            scan_index(cost.root(), &context.query).as_deref(),
            measured.then_some("T_x")
        );
    }
}
