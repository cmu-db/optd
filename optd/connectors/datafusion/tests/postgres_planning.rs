//! No PostgreSQL, Docker, data files or executable table providers are used here.
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use optd_core::TableStatistics;
use optd_datafusion::postgres_advisor::{JoinTree, PlanningSnapshot, PlanningTable, plan_sql};

fn snapshot() -> PlanningSnapshot {
    PlanningSnapshot {
        version: "fixture-v1".into(),
        catalog: "pg".into(),
        schema: "public".into(),
        tables: ["a", "b", "c"]
            .into_iter()
            .enumerate()
            .map(|(index, name)| PlanningTable {
                name: name.into(),
                schema: Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("value", DataType::Int64, true),
                ])),
                statistics: Some(TableStatistics {
                    row_count: Some((index + 1) * 100),
                    size_bytes: None,
                    column_statistics: Default::default(),
                    constraints: Default::default(),
                }),
            })
            .collect(),
    }
}
fn aliases(tree: &JoinTree, result: &mut Vec<String>) {
    match tree {
        JoinTree::Scan { binding } => result.push(binding.alias.clone()),
        JoinTree::Join { outer, inner } => {
            aliases(outer, result);
            aliases(inner, result);
        }
    }
}

#[tokio::test]
async fn plans_metadata_only_and_preserves_original_sql() {
    let sql = "-- original comment\nSELECT x.id FROM a x JOIN b y ON x.id=y.id JOIN c z ON y.id=z.id WHERE x.value > 3;";
    let output = plan_sql(&snapshot(), sql).await.unwrap();
    assert_eq!(output.response.original_sql, sql);
    assert!(output.response.hinted_sql.ends_with(sql));
    assert_eq!(output.response.catalog_version, "fixture-v1");
    assert!(output.response.hints[0].starts_with("Leading("));
    assert!(!output.response.hinted_sql.contains("SeqScan("));
    assert!(!output.response.hinted_sql.contains("HashJoin("));
    let mut names = vec![];
    aliases(output.response.join_tree.as_ref().unwrap(), &mut names);
    names.sort();
    assert_eq!(names, vec!["x", "y", "z"]);
    assert!(output.response.passes.len() > 1);
    assert!(output.plan.query.root().is_some());
    let json = serde_json::to_string(&output.response).unwrap();
    assert!(!json.contains("Actual Rows"));
}

#[tokio::test]
async fn self_join_occurrences_keep_distinct_original_aliases() {
    let output = plan_sql(&snapshot(), "SELECT p.id FROM a p JOIN a c ON p.id=c.id")
        .await
        .unwrap();
    let mut names = vec![];
    aliases(output.response.join_tree.as_ref().unwrap(), &mut names);
    names.sort();
    assert_eq!(names, vec!["c", "p"]);
    let ids = match output.response.join_tree.as_ref().unwrap() {
        JoinTree::Join { outer, inner } => match (outer.as_ref(), inner.as_ref()) {
            (JoinTree::Scan { binding: a }, JoinTree::Scan { binding: b }) => {
                (a.occurrence, b.occurrence)
            }
            _ => panic!("expected two scan occurrences"),
        },
        _ => panic!("expected a join"),
    };
    assert_ne!(ids.0, ids.1);
}

#[tokio::test]
async fn quotes_case_sensitive_aliases_without_injecting_comments() {
    let output = plan_sql(&snapshot(), "SELECT \"Left Side\".id FROM a \"Left Side\" JOIN b \"Right\" ON \"Left Side\".id=\"Right\".id").await.unwrap();
    assert!(output.response.hints[0].contains("\"Left Side\""));
    assert!(output.response.hints[0].contains("\"Right\""));
    let error = plan_sql(&snapshot(), "SELECT * FROM a \"bad*/alias\" JOIN b ON true")
        .await
        .unwrap()
        .response
        .hint_error
        .unwrap();
    assert_eq!(error.code, "unsafe_alias");
}

#[tokio::test]
async fn single_table_does_not_emit_a_fake_hint() {
    let sql = "SELECT sum(value) FROM a WHERE id > 1";
    let output = plan_sql(&snapshot(), sql).await.unwrap();
    assert!(output.response.hints.is_empty());
    assert_eq!(output.response.hinted_sql, sql);
}

#[tokio::test]
async fn rejects_unsafe_or_unmappable_statements_before_execution() {
    for sql in [
        "DELETE FROM a",
        "CREATE TABLE gone (id INT)",
        "SELECT * INTO gone FROM a",
        "SELECT * FROM a; DELETE FROM a",
        "SELECT * FROM read_parquet('/private/data')",
        "SELECT pg_read_file('/private/data') FROM a",
        "WITH x AS (DELETE FROM a RETURNING *) SELECT * FROM x",
        "SELECT * FROM a UNION ALL SELECT * FROM b",
        "/*+ SeqScan(a) */ SELECT * FROM a",
        "SELECT * FROM a JOIN a ON true",
    ] {
        assert!(
            plan_sql(&snapshot(), sql).await.is_err(),
            "must reject {sql}"
        );
    }
    // A string that looks like a comment is not an existing hint comment.
    assert!(
        plan_sql(&snapshot(), "SELECT '/*+ not a hint */' FROM a")
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn complex_queries_keep_optimized_plans_without_unsafe_hints() {
    for sql in [
        "SELECT a.id FROM a LEFT JOIN b ON a.id=b.id",
        "SELECT id FROM (SELECT id FROM a) x",
        "WITH x AS (SELECT id FROM a) SELECT id FROM x",
        "SELECT id FROM a WHERE EXISTS (SELECT id FROM b WHERE b.id=a.id)",
        "SELECT id FROM a WHERE id IN (SELECT id FROM b)",
        "SELECT id FROM a WHERE value > (SELECT avg(value) FROM b)",
    ] {
        let output = plan_sql(&snapshot(), sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert!(output.plan.query.root().is_some());
        assert!(output.response.passes.len() > 1);
        assert!(output.response.hint_error.is_some(), "{sql}");
        assert!(output.response.hinted_sql.is_empty());
        assert!(output.response.hints.is_empty());
    }
}

#[tokio::test]
async fn validates_metadata_and_complexity_without_fake_zero_rows() {
    let mut invalid = snapshot();
    invalid.tables.push(invalid.tables[0].clone());
    assert_eq!(
        plan_sql(&invalid, "SELECT * FROM a")
            .await
            .err()
            .unwrap()
            .code,
        "invalid_catalog"
    );
    let mut unknown = snapshot();
    unknown.tables[0].statistics = None;
    let output = plan_sql(&unknown, "SELECT * FROM a").await.unwrap();
    assert!(
        output
            .response
            .warnings
            .iter()
            .any(|warning| warning.contains("No supplied statistics"))
    );
    assert!(
        plan_sql(&snapshot(), "SELECT * FROM unknown_table")
            .await
            .is_err()
    );
    let from = (0..33)
        .map(|index| format!("a x{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        plan_sql(&snapshot(), &format!("SELECT * FROM {from}"))
            .await
            .err()
            .unwrap()
            .code,
        "relation_limit"
    );
}

#[tokio::test]
async fn rejects_sql_size_and_expression_budgets_and_row_locks() {
    let oversized = format!("SELECT * FROM a --{}", "x".repeat(32 * 1024));
    assert_eq!(
        plan_sql(&snapshot(), &oversized).await.err().unwrap().code,
        "sql_limit"
    );
    let wide = format!(
        "SELECT {} FROM a",
        std::iter::repeat_n("id", 1025)
            .collect::<Vec<_>>()
            .join(",")
    );
    assert_eq!(
        plan_sql(&snapshot(), &wide).await.err().unwrap().code,
        "expression_limit"
    );
    assert!(
        plan_sql(&snapshot(), "SELECT * FROM a FOR UPDATE")
            .await
            .is_err()
    );
    assert!(
        plan_sql(&snapshot(), "SELECT * FROM other_schema.a")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn escaped_quotes_and_request_isolation_preserve_occurrence_identity() {
    let sql =
        "SELECT \"a\"\"b\".id FROM public.a AS \"a\"\"b\" JOIN public.b AS z ON \"a\"\"b\".id=z.id";
    let output = plan_sql(&snapshot(), sql).await.unwrap();
    assert!(output.response.hints[0].contains("\"a\"\"b\""));
    let mut next = snapshot();
    next.version = "fixture-v2".into();
    next.tables.retain(|table| table.name == "c");
    let output = plan_sql(&next, "SELECT id FROM c").await.unwrap();
    assert_eq!(output.response.catalog_version, "fixture-v2");
    assert!(output.response.hints.is_empty());
    assert!(plan_sql(&next, "SELECT id FROM a").await.is_err());
}

#[tokio::test]
#[ignore = "requires local repository TPC-H/JOB parquet fixtures; reads metadata only"]
async fn repository_benchmarks_plan_using_real_parquet_metadata() {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    for (directory, names, slt) in [
        (
            "tpch/sf-0.1",
            vec!["customer", "orders", "lineitem"],
            include_str!("slt/tpch/explain_flat/q3.slt"),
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
            include_str!("slt/job/explain_flat/1a.slt"),
        ),
    ] {
        let mut metadata = snapshot();
        metadata.version = format!("local-parquet-{directory}");
        metadata.tables = names
            .iter()
            .map(|name| {
                let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("data")
                    .join(directory)
                    .join(format!("{name}.parquet"));
                // Only file metadata/schema are read, never a record batch or submitted SQL.
                let reader =
                    ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).unwrap())
                        .unwrap();
                PlanningTable {
                    name: (*name).into(),
                    schema: reader.schema().clone(),
                    statistics: Some(TableStatistics {
                        row_count: Some(
                            usize::try_from(reader.metadata().file_metadata().num_rows()).unwrap(),
                        ),
                        size_bytes: None,
                        column_statistics: Default::default(),
                        constraints: Default::default(),
                    }),
                }
            })
            .collect();
        // The controlled SLT wrapper may span multiple lines. Decode only its
        // first argument, not the expected visualization following the delimiter.
        let sql = slt
            .split_once("SELECT explain_flat('")
            .unwrap()
            .1
            .split_once("');\n----")
            .unwrap()
            .0
            .replace("''", "'");
        let output = plan_sql(&metadata, &sql).await.unwrap();
        assert!(output.response.hinted_sql.ends_with(&sql));
        let mut scans = vec![];
        aliases(output.response.join_tree.as_ref().unwrap(), &mut scans);
        assert_eq!(scans.len(), names.len());
        assert_eq!(output.response.hints.len(), 1);
    }
}

#[tokio::test]
async fn curated_postgres_artifacts_bind_benchmark_queries_without_database_access() {
    for (artifact, slt) in [
        (
            include_str!("../fixtures/postgres/tpch-sf0.1-basic.json"),
            include_str!("slt/tpch/explain_flat/q3.slt"),
        ),
        (
            include_str!("../fixtures/postgres/job-1a-basic.json"),
            include_str!("slt/job/explain_flat/1a.slt"),
        ),
    ] {
        let metadata: PlanningSnapshot = serde_json::from_str(artifact).unwrap();
        let sql = slt
            .split_once("SELECT explain_flat('")
            .unwrap()
            .1
            .split_once("');\n----")
            .unwrap()
            .0
            .replace("''", "'");
        let output = plan_sql(&metadata, &sql).await.unwrap();
        assert_eq!(output.response.catalog_version, metadata.version);
        assert!(output.response.hinted_sql.ends_with(&sql));
        assert_eq!(output.response.hints.len(), 1);
        assert!(metadata.tables.iter().all(|table| {
            table
                .statistics
                .as_ref()
                .unwrap()
                .row_count
                .is_some_and(|rows| rows > 0)
        }));
    }
}
