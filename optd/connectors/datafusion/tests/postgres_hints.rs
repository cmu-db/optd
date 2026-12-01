//! Local PostgreSQL + pg_hint_plan only; see scripts/postgres-advisor/local.sh.
use std::{
    collections::BTreeMap,
    io::Write,
    process::{Command, Stdio},
    sync::Arc,
};

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use optd_core::{ColumnStatistics, TableStatistics};
use optd_datafusion::postgres_advisor::{JoinTree, PlanningSnapshot, PlanningTable, plan_sql};
use serde::Deserialize;
use serde_json::{Value, json};

#[path = "postgres_hints/physical.rs"]
mod physical;

struct OwnedPostgres {
    container: String,
}
impl OwnedPostgres {
    fn connect() -> Self {
        assert!(
            std::env::var_os("GITHUB_ACTIONS").is_none(),
            "PostgreSQL integration must not run in GitHub Actions"
        );
        let container =
            std::env::var("OPTD_ADVISOR_TEST_CONTAINER").expect("run the owned local harness");
        let nonce = std::env::var("OPTD_ADVISOR_TEST_NONCE").expect("owned fixture nonce required");
        assert!(container.len() == 64 && container.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(nonce.len() == 32 && nonce.bytes().all(|b| b.is_ascii_hexdigit()));
        let output = Command::new("docker")
            .args([
                "inspect",
                "--format",
                "{{index .Config.Labels \"org.optd.test.nonce\"}}",
                &container,
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), nonce);
        Self { container }
    }
    fn sql(&self, schema: &str, sql: &str) -> (String, String) {
        self.try_sql(schema, sql)
            .unwrap_or_else(|error| panic!("controlled fixture SQL failed: {error}"))
    }
    fn try_sql(&self, schema: &str, sql: &str) -> Result<(String, String), String> {
        self.try_sql_with_geqo(schema, sql, None)
    }
    fn try_sql_with_geqo(
        &self,
        schema: &str,
        sql: &str,
        geqo: Option<bool>,
    ) -> Result<(String, String), String> {
        assert!(std::env::var_os("GITHUB_ACTIONS").is_none());
        assert!(matches!(schema, "public" | "job"));
        let output = Command::new("docker")
            .args([
                "exec",
                &self.container,
                "psql",
                "-X",
                "-q",
                "-A",
                "-t",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "optd",
                "-d",
                "advisor",
                "-c",
                "SET statement_timeout=20000",
                "-c",
                &format!("SET search_path={schema}"),
                "-c",
                "SET client_min_messages=notice",
                "-c",
                "SET pg_hint_plan.debug_print=on",
                "-c",
                "SET pg_hint_plan.message_level=notice",
            ])
            .args(
                geqo.map(|enabled| {
                    [
                        "-c",
                        if enabled {
                            "SET geqo=on"
                        } else {
                            "SET geqo=off"
                        },
                    ]
                })
                .into_iter()
                .flatten(),
            )
            .args(["-c", sql])
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        if !output.status.success() {
            return Err(stderr);
        }
        Ok((String::from_utf8(output.stdout).unwrap(), stderr))
    }
    fn json(&self, schema: &str, sql: &str) -> (Value, String) {
        let (stdout, stderr) = self.sql(schema, sql);
        (serde_json::from_str(&stdout).unwrap(), stderr)
    }
    fn export(&self, schema: &str) -> optd_datafusion::postgres_import::PgExportBundle {
        assert!(std::env::var_os("GITHUB_ACTIONS").is_none());
        assert!(matches!(schema, "public" | "job"));
        let mut child = Command::new("docker")
            .args([
                "exec",
                "-i",
                &self.container,
                "psql",
                "-X",
                "-q",
                "-A",
                "-t",
                "-v",
                "ON_ERROR_STOP=1",
                "-v",
                &format!("export_schema={schema}"),
                "-U",
                "optd",
                "-d",
                "advisor",
                "-f",
                "-",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(include_str!("../../../../scripts/postgres-advisor/export.sql").as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }
}

#[derive(Deserialize)]
struct PgColumn {
    name: String,
    typname: String,
    typmod: i32,
    not_null: bool,
    null_frac: Option<f64>,
    n_distinct: Option<f64>,
}
#[derive(Deserialize)]
struct PgTable {
    name: String,
    rows: f64,
    size: usize,
    columns: Vec<PgColumn>,
}

fn snapshot(pg: &OwnedPostgres, schema: &str, names: &[&str]) -> (PlanningSnapshot, Value) {
    // Names are controlled repository fixture names, never submitted SQL identifiers.
    assert!(
        names
            .iter()
            .all(|name| name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'))
    );
    let names = names
        .iter()
        .map(|name| format!("'{name}'"))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        r#"SELECT jsonb_agg(jsonb_build_object('name', c.relname, 'rows', c.reltuples, 'size', pg_relation_size(c.oid),
      'columns', (SELECT jsonb_agg(jsonb_build_object('name', a.attname, 'typname', t.typname, 'typmod', a.atttypmod,
        'not_null', a.attnotnull, 'null_frac', s.null_frac, 'n_distinct', s.n_distinct) ORDER BY a.attnum)
        FROM pg_attribute a JOIN pg_type t ON t.oid=a.atttypid
        LEFT JOIN pg_stats s ON s.schemaname=n.nspname AND s.tablename=c.relname AND s.attname=a.attname AND NOT s.inherited
        WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped)) ORDER BY c.relname)
      FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
      WHERE n.nspname='{schema}' AND c.relname IN ({names}) AND c.relkind='r'"#
    );
    let (raw, _) = pg.json(schema, &sql);
    let tables: Vec<PgTable> = serde_json::from_value(raw.clone()).unwrap();
    let tables = tables
        .into_iter()
        .map(|table| {
            let rows = (table.rows >= 0.0).then(|| table.rows.round() as usize);
            let mut stats = BTreeMap::new();
            let fields = table
                .columns
                .into_iter()
                .map(|column| {
                    let data_type = match column.typname.as_str() {
                        "int2" => DataType::Int16,
                        "int4" => DataType::Int32,
                        "int8" => DataType::Int64,
                        "text" | "varchar" => DataType::Utf8,
                        "date" => DataType::Date32,
                        "numeric" if column.typmod >= 4 => {
                            let modifier = column.typmod - 4;
                            let precision = u8::try_from((modifier >> 16) & 0xffff).unwrap();
                            let scale = i8::try_from(((modifier & 0x7ff) ^ 1024) - 1024).unwrap();
                            DataType::Decimal128(precision, scale)
                        }
                        other => panic!("unsupported controlled fixture type: {other}"),
                    };
                    let frequency = rows.zip(column.null_frac).map(|(rows, fraction)| {
                        ((rows as f64 * (1.0 - fraction)).round() as usize).min(rows)
                    });
                    let distinct = rows.zip(column.n_distinct).map(|(rows, ndv)| {
                        let count = if ndv < 0.0 { -ndv * rows as f64 } else { ndv };
                        (count.round() as usize).min(frequency.unwrap_or(rows))
                    });
                    stats.insert(
                        column.name.clone(),
                        ColumnStatistics {
                            lower_bound: None,
                            upper_bound: None,
                            frequency,
                            distinct,
                            distribution: None,
                            sketches: None,
                        },
                    );
                    Field::new(column.name, data_type, !column.not_null)
                })
                .collect::<Vec<_>>();
            PlanningTable {
                name: table.name,
                schema: Arc::new(Schema::new(fields)),
                statistics: Some(TableStatistics {
                    row_count: rows,
                    size_bytes: Some(table.size),
                    column_statistics: stats,
                    constraints: Default::default(),
                }),
            }
        })
        .collect();
    (
        PlanningSnapshot {
            version: format!("pg17.9-hint1.7.0-{schema}-basic-v1"),
            catalog: "pg".into(),
            schema: schema.into(),
            tables,
        },
        raw,
    )
}

#[test]
#[ignore = "requires explicitly owned full local fixture; never run in Actions"]
fn postgres_collect_all_benchmark_statistics() {
    let pg = OwnedPostgres::connect();
    for (schema, expected) in [("public", 8), ("job", 21)] {
        let (names, _) = pg.json(schema, &format!("SELECT jsonb_agg(tablename ORDER BY tablename) FROM pg_tables WHERE schemaname='{schema}'"));
        let names: Vec<String> = serde_json::from_value(names).unwrap();
        assert_eq!(names.len(), expected);
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let (mut snapshot, raw) = snapshot(&pg, schema, &refs);
        snapshot.version = format!("pg17.9-hint1.7.0-{schema}-all-basic-v1");
        assert!(
            snapshot.tables.iter().all(|table| table
                .statistics
                .as_ref()
                .unwrap()
                .row_count
                .unwrap()
                > 0)
        );
        persist(
            &format!("{schema}-all-basic.json"),
            &serde_json::to_value(snapshot).unwrap(),
        );
        persist(&format!("{schema}-all-basic-source.json"), &raw);
    }
}

fn expected_tree(tree: &JoinTree) -> Value {
    match tree {
        JoinTree::Scan { binding } => json!(binding.alias),
        JoinTree::Join { outer, inner } => json!([expected_tree(outer), expected_tree(inner)]),
    }
}
fn actual_tree(node: &Value) -> Value {
    if node.get("Relation Name").is_some() {
        return node["Alias"].clone();
    }
    let children = node["Plans"].as_array().unwrap();
    if matches!(
        node["Node Type"].as_str().unwrap(),
        "Hash Join" | "Merge Join" | "Nested Loop"
    ) {
        assert_eq!(children.len(), 2);
        json!([actual_tree(&children[0]), actual_tree(&children[1])])
    } else {
        assert_eq!(children.len(), 1, "unexpected non-join branching: {node}");
        actual_tree(&children[0])
    }
}
fn used_leading(diagnostics: &str) -> bool {
    diagnostics
        .lines()
        .skip_while(|line| line.trim() != "used hint:")
        .skip(1)
        .take_while(|line| line.trim() != "not used hint:")
        .any(|line| line.contains("Leading("))
}
fn fixture_query(slt: &str) -> String {
    slt.split_once("SELECT explain_flat('")
        .unwrap()
        .1
        .split_once("');\n----")
        .unwrap()
        .0
        .replace("''", "'")
}
#[tokio::test]
#[ignore = "full owned local JOB fixture with primary-key indexes only; never GitHub Actions"]
async fn postgres_validate_all_job_pk() {
    use optd_datafusion::{
        postgres_import::validate_bundle, postgres_physical::plan_sql_with_catalog,
    };
    let pg = OwnedPostgres::connect();
    let (index_counts, _) = pg.json("job", "SELECT json_build_array(count(*),count(*) FILTER (WHERE NOT i.indisprimary)) FROM pg_index i JOIN pg_class t ON t.oid=i.indrelid JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname='job'");
    assert_eq!(index_counts, json!([21, 0]));
    let catalog = validate_bundle(pg.export("job"), "job-pk-validation".into()).unwrap();
    assert_eq!(catalog.bundle.relations.len(), 21);
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/slt/job/explain_flat");
    let mut files: Vec<_> = std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            let name = path.file_stem().unwrap().as_encoded_bytes();
            path.extension().is_some_and(|ext| ext == "slt")
                && name.len() >= 2
                && name[..name.len() - 1].iter().all(u8::is_ascii_digit)
                && name[name.len() - 1].is_ascii_lowercase()
        })
        .collect();
    files.sort();
    assert_eq!(files.len(), 113);
    for file in files {
        let id = file.file_stem().unwrap().to_str().unwrap();
        let sql = fixture_query(&std::fs::read_to_string(&file).unwrap());
        // Diagnostic only: disable GEQO equally for native and hinted plans.
        let explain = |query: &str| match pg.try_sql_with_geqo(
            "job",
            &format!("EXPLAIN (VERBOSE, SETTINGS, FORMAT JSON) {query}"),
            Some(false),
        ) {
            Ok((stdout, diagnostics)) => {
                json!({"plan": serde_json::from_str::<Value>(&stdout).unwrap(), "diagnostics": diagnostics, "used_leading": used_leading(&diagnostics)})
            }
            Err(error) => json!({"error":error}),
        };
        let evidence = match plan_sql_with_catalog(&catalog, &sql).await {
            Ok(output) => {
                let response = output.response;
                let hinted = (!response.hints.is_empty()).then(|| explain(&response.hinted_sql));
                println!(
                    "JOB {id}: {} hints, physical={}, hinted EXPLAIN={}",
                    response.hints.len(),
                    response.physical.is_some(),
                    hinted
                        .as_ref()
                        .is_some_and(|value| value.get("plan").is_some())
                );
                json!({"geqo":"off", "optd":response, "native":explain(&sql), "hinted":hinted})
            }
            Err(error) => json!({"geqo":"off", "optd_error":error, "native":explain(&sql)}),
        };
        persist(&format!("job-pk-{id}.json"), &evidence);
    }
}

fn results(pg: &OwnedPostgres, schema: &str, sql: &str) -> String {
    // Execute the original statement directly: wrapping it in jsonb_agg would
    // introduce another query block and could alter hint applicability.
    // These controlled queries have deterministic ORDER BY or one aggregate row.
    pg.sql(schema, sql).0
}
fn persist(name: &str, value: &Value) {
    use std::io::Write;
    let root =
        std::env::var("OPTD_ADVISOR_EVIDENCE_DIR").expect("owned evidence directory required");
    let path = std::path::Path::new(&root).join(name);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    file.write_all(serde_json::to_string_pretty(value).unwrap().as_bytes())
        .unwrap();
}

#[tokio::test]
#[ignore = "local owned PostgreSQL17/pg_hint_plan1.7 fixture; never GitHub Actions"]
async fn postgres_exporter_imports_real_metadata_and_preserves_unsupported_indexes() {
    let pg = OwnedPostgres::connect();
    // These writes affect only the nonce-owned disposable test fixture, never a
    // submitted query or user database. The exporter itself stays READ ONLY.
    pg.sql("public","CREATE TABLE advisor_probe_parent(id bigint PRIMARY KEY); CREATE TABLE advisor_probe_child(id bigint PRIMARY KEY, parent_id bigint REFERENCES advisor_probe_parent(id)); CREATE INDEX advisor_probe_partial ON orders(o_custkey) WHERE o_orderkey<100; CREATE INDEX advisor_probe_expression ON orders((o_orderkey+1));");
    for schema in ["public", "job"] {
        let bundle = pg.export(schema);
        let raw = serde_json::to_value(&bundle).unwrap();
        let imported = optd_datafusion::postgres_import::validate_bundle(
            bundle,
            format!("owned-pg17-{schema}"),
        )
        .unwrap();
        assert!(!imported.snapshot.tables.is_empty());
        if schema == "public" {
            let orders = imported
                .snapshot
                .tables
                .iter()
                .find(|table| table.name == "orders")
                .unwrap();
            let stats = orders.statistics.as_ref().unwrap();
            assert!(!stats.constraints.unique_keys.is_empty());
            let date = &stats.column_statistics["o_orderdate"];
            assert!(date.distribution.as_ref().unwrap().histogram.is_some());
            assert!(date.lower_bound.is_none() && date.upper_bound.is_none());
            let child = imported
                .snapshot
                .tables
                .iter()
                .find(|table| table.name == "advisor_probe_child")
                .unwrap();
            assert_eq!(
                child
                    .statistics
                    .as_ref()
                    .unwrap()
                    .constraints
                    .foreign_keys
                    .len(),
                1
            );
            let indexes = &imported
                .bundle
                .relations
                .iter()
                .find(|table| table.name == "orders")
                .unwrap()
                .indexes;
            assert!(indexes.iter().any(|index|index.name=="advisor_probe_partial" && index.predicate.is_some()));
            assert!(indexes.iter().any(
                |index| index.name == "advisor_probe_expression" && index.expressions.is_some()
            ));
            let sql = fixture_query(include_str!("slt/tpch/explain_flat/q3.slt"));
            assert!(
                plan_sql(&imported.snapshot, &sql)
                    .await
                    .unwrap()
                    .response
                    .hinted_sql
                    .ends_with(&sql)
            );
        }
        persist(&format!("{schema}-rich-export.json"), &raw);
    }
}

#[tokio::test]
#[ignore = "local owned PostgreSQL17/pg_hint_plan1.7 fixture; never GitHub Actions"]
async fn postgres_directional_quotes_and_ignored_hint_control() {
    let pg = OwnedPostgres::connect();
    let sql = "SELECT \"Nation\".n_nationkey, \"Region Side\".r_regionkey FROM region AS \"Region Side\" JOIN nation AS \"Nation\" ON \"Region Side\".r_regionkey=\"Nation\".n_regionkey ORDER BY \"Nation\".n_nationkey";
    let baseline = results(&pg, "public", sql);
    let mut observed = vec![];
    for (outer, inner) in [("Region Side", "Nation"), ("Nation", "Region Side")] {
        let hinted = format!("/*+ Leading((\"{outer}\" \"{inner}\")) */ {sql}");
        let (plan, diagnostics) = pg.json("public", &format!("EXPLAIN (FORMAT JSON) {hinted}"));
        let tree = actual_tree(&plan[0]["Plan"]);
        assert_eq!(tree, json!([outer, inner]));
        assert!(used_leading(&diagnostics), "{diagnostics}");
        assert_eq!(baseline, results(&pg, "public", &hinted));
        observed.push(tree);
    }
    assert_ne!(
        observed[0], observed[1],
        "the two hints must actually change plan orientation"
    );
    let (_, rejected) = pg.json(
        "public",
        &format!("EXPLAIN (FORMAT JSON) /*+ Leading((\"missing\" \"Nation\")) */ {sql}"),
    );
    assert!(
        !used_leading(&rejected),
        "must not treat an ignored hint as applied: {rejected}"
    );
    persist(
        "directional-controls.json",
        &json!({"trees":observed,"ignored_hint_diagnostics":rejected,"result_equivalent":true}),
    );
}

#[tokio::test]
#[ignore = "local owned PostgreSQL17/pg_hint_plan1.7 fixture; never GitHub Actions"]
async fn postgres_hints_enforce_real_tpch_job_and_preserve_results() {
    let pg = OwnedPostgres::connect();
    let (versions, _) = pg.json("public", "SELECT jsonb_build_object('postgres', current_setting('server_version_num')::int, 'hint', (SELECT extversion FROM pg_extension WHERE extname='pg_hint_plan'))");
    assert!((170000..180000).contains(&versions["postgres"].as_i64().unwrap()));
    assert_eq!(versions["hint"], "1.7.0");
    for (schema, names, query) in [
        (
            "public",
            vec!["customer", "orders", "lineitem"],
            fixture_query(include_str!("slt/tpch/explain_flat/q3.slt")),
        ),
        (
            "job",
            vec![
                "company_type",
                "info_type",
                "movie_companies",
                "movie_info_idx",
                "title",
            ],
            fixture_query(include_str!("slt/job/explain_flat/1a.slt")),
        ),
    ] {
        let (fresh, raw) = snapshot(&pg, schema, &names);
        assert_eq!(fresh.tables.len(), names.len());
        let frozen: PlanningSnapshot = serde_json::from_str(if schema == "public" {
            include_str!("../fixtures/postgres/tpch-sf0.1-basic.json")
        } else {
            include_str!("../fixtures/postgres/job-1a-basic.json")
        })
        .unwrap();
        // Saved web artifacts consume these exact committed inputs, not fresh
        // ANALYZE results. Validate both on the nonce-owned benchmark fixture.
        for (variant, metadata) in [("fresh", fresh), ("frozen", frozen)] {
            let output = plan_sql(&metadata, &query).await.unwrap();
            let (baseline_plan, _) = pg.json(schema, &format!("EXPLAIN (FORMAT JSON) {query}"));
            let (hinted_plan, diagnostics) = pg.json(
                schema,
                &format!("EXPLAIN (FORMAT JSON) {}", output.response.hinted_sql),
            );
            assert_eq!(
                actual_tree(&hinted_plan[0]["Plan"]),
                expected_tree(output.response.join_tree.as_ref().unwrap()),
                "{diagnostics}"
            );
            assert!(
                used_leading(&diagnostics),
                "hint was not reported used: {diagnostics}"
            );
            let baseline_result = results(&pg, schema, &query);
            let hinted_result = results(&pg, schema, &output.response.hinted_sql);
            assert_eq!(baseline_result, hinted_result);
            persist(
                &format!("{schema}-{variant}-snapshot.json"),
                &serde_json::to_value(&metadata).unwrap(),
            );
            persist(
                &format!("{schema}-{variant}-evidence.json"),
                &json!({"versions":versions, "raw_metadata": raw, "response":output.response,
            "baseline_plan":baseline_plan, "hinted_plan":hinted_plan, "diagnostics":diagnostics,
            "result_equivalent":true, "comparison":"direct deterministic controlled-query output"}),
            );
        }
    }
}
