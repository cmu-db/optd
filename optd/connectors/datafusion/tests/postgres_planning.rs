use std::{sync::Arc, time::Instant};

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use optd_core::{ColumnStatistics, Operator, QueryContext, Relation, TableRef, TableStatistics};
use optd_datafusion::postgres_advisor::{
    JoinTree, PlanningResponse, PlanningSnapshot, PlanningTable, ScanBinding, plan_sql,
};

fn snapshot() -> PlanningSnapshot {
    PlanningSnapshot {
        version: "fixture-v1".into(),
        catalog: "pg".into(),
        schema: "public".into(),
        tables: [("a", 10_000_000), ("b", 10), ("c", 20)]
            .into_iter()
            .map(|(name, rows)| PlanningTable {
                name: name.into(),
                schema: Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("value", DataType::Int64, true),
                ])),
                statistics: Some(TableStatistics {
                    row_count: Some(rows),
                    size_bytes: None,
                    column_statistics: Default::default(),
                    constraints: Default::default(),
                }),
            })
            .collect(),
    }
}

fn binding(occurrence: usize, table: &str, alias: &str) -> ScanBinding {
    ScanBinding {
        query_block: 0,
        occurrence,
        schema: "public".into(),
        table: table.into(),
        alias: alias.into(),
    }
}

fn scans(tree: &JoinTree) -> Vec<&ScanBinding> {
    match tree {
        JoinTree::Scan { binding } => vec![binding],
        JoinTree::Join { outer, inner } => scans(outer).into_iter().chain(scans(inner)).collect(),
    }
}

fn assert_hint(response: &PlanningResponse, sql: &str, expected: &str) {
    assert_eq!(response.original_sql, sql);
    assert_eq!(response.hints, [expected]);
    assert_eq!(response.hinted_sql, format!("/*+ {expected} */\n{sql}"));
}

fn assert_logical(op: Operator, query: &QueryContext) {
    let data = op.get(query);
    assert!(data.is_logical());
    for input in data.inputs() {
        assert_logical(input, query);
    }
}

#[tokio::test]
async fn self_join_preserves_source_occurrences_and_original_bytes() {
    let sql = "SELECT p.id FROM public.a p JOIN public.a c ON p.id=c.id";
    let output = plan_sql(&snapshot(), sql).await.unwrap();
    let [outer, inner]: [&ScanBinding; 2] = scans(&output.response.join_tree).try_into().unwrap();
    let p = binding(0, "a", "p");
    let c = binding(1, "a", "c");
    assert!(matches!((outer, inner), (a, b) if (a == &p && b == &c) || (a == &c && b == &p)));
    assert_hint(
        &output.response,
        sql,
        &format!("Leading((\"{}\" \"{}\"))", outer.alias, inner.alias),
    );
}

#[tokio::test]
async fn recommendation_follows_the_reordered_logical_tree() {
    let sql = "-- original bytes\r\nSELECT X.id FROM a X JOIN b Y ON X.id=Y.id JOIN c Z ON Y.id=Z.id;  \n";
    let output = plan_sql(&snapshot(), sql).await.unwrap();
    let response = &output.response;
    let JoinTree::Join { outer, inner } = &response.join_tree else {
        panic!("expected a join tree");
    };
    let (pair, singleton, singleton_is_outer) = match (outer.as_ref(), inner.as_ref()) {
        (pair @ JoinTree::Join { .. }, singleton @ JoinTree::Scan { .. }) => {
            (pair, singleton, false)
        }
        (singleton @ JoinTree::Scan { .. }, pair @ JoinTree::Join { .. }) => {
            (pair, singleton, true)
        }
        tree => panic!("expected exactly one joined pair: {tree:?}"),
    };
    assert_eq!(scans(singleton), [&binding(0, "a", "x")]);
    let mut pair_bindings = scans(pair);
    pair_bindings.sort_by_key(|binding| binding.occurrence);
    assert_eq!(
        pair_bindings,
        [&binding(1, "b", "y"), &binding(2, "c", "z")]
    );
    let ordered = scans(pair);
    let pair = format!("(\"{}\" \"{}\")", ordered[0].alias, ordered[1].alias);
    let expected = if singleton_is_outer {
        format!("Leading((\"x\" {pair}))")
    } else {
        format!("Leading(({pair} \"x\"))")
    };
    assert_hint(response, sql, &expected);
    assert_eq!(response.catalog_version, "fixture-v1");
    assert_eq!(response.passes[0].pass_name, "Initial");
    let passes = &response.passes[1..];
    assert!(passes.iter().all(|pass| {
        pass.iteration.is_some()
            && pass.duration_ms.is_some()
            && matches!(pass.result.as_deref(), Some("changed" | "unchanged"))
            && !pass.pass_name.to_ascii_lowercase().contains("physical")
    }));
    assert_eq!(passes.last().unwrap().result.as_deref(), Some("unchanged"));
    let query = &output.plan.query;
    let root = query.root().unwrap();
    assert_logical(root, query);
    assert_eq!(
        serde_json::to_value(response).unwrap()["hinted_sql"],
        response.hinted_sql
    );
}

#[tokio::test]
async fn preserves_quoted_and_escaped_aliases_and_folds_unquoted_aliases() {
    let sql =
        "SELECT \"Left \"\"Side\".id FROM public.a \"Left \"\"Side\" CROSS JOIN public.b RightSide";
    let output = plan_sql(&snapshot(), sql).await.unwrap();
    let hint = &output.response.hints[0];
    assert!(hint.contains("\"Left \"\"Side\""));
    assert!(hint.contains("\"rightside\""));
    let mut names = scans(&output.response.join_tree);
    names.sort_by_key(|binding| binding.occurrence);
    assert_eq!(
        names,
        [
            &binding(0, "a", "Left \"Side"),
            &binding(1, "b", "rightside")
        ]
    );
}

#[tokio::test]
async fn rejects_unsupported_sql_with_diagnostic_codes() {
    let snapshot = snapshot();
    for (sql, code) in [
        ("DELETE FROM a", "unsupported_statement"),
        ("CREATE TABLE gone (id INT)", "unsupported_statement"),
        ("SELECT * INTO gone FROM a", "unsupported_block"),
        ("SELECT * FROM a; DELETE FROM a", "invalid_sql"),
        ("SELECT * FROM a; SELECT * FROM b", "invalid_sql"),
        (
            "SELECT * FROM read_parquet('/not-read')",
            "unsupported_relation",
        ),
        (
            "SELECT pg_read_file('/not-read') FROM a",
            "unsupported_function",
        ),
        (
            "SELECT * FROM a LEFT JOIN b ON a.id=b.id",
            "unsupported_join",
        ),
        ("SELECT * FROM (SELECT * FROM a) x", "unsupported_relation"),
        (
            "WITH x AS (DELETE FROM a RETURNING *) SELECT * FROM x",
            "unsupported_block",
        ),
        (
            "SELECT * FROM a WHERE EXISTS (SELECT * FROM b)",
            "unsupported_block",
        ),
        (
            "SELECT * FROM a UNION ALL SELECT * FROM b",
            "unsupported_block",
        ),
        ("SELECT * FROM a FOR UPDATE", "unsupported_block"),
        ("/*+ SeqScan(a) */ SELECT * FROM a", "existing_hints"),
        ("SELECT * FROM a A JOIN a a ON true", "ambiguous_alias"),
        (
            "SELECT * FROM a \"bad*/alias\" JOIN b ON true",
            "unsafe_alias",
        ),
        (
            "SELECT * FROM a \"bad/*alias\" JOIN b ON true",
            "unsafe_alias",
        ),
        ("SELECT * FROM a a(x, y)", "unsupported_alias"),
        ("SELECT * FROM other_schema.a", "unsupported_namespace"),
        ("SELECT * FROM pg.public.a", "unsupported_namespace"),
        ("SELECT * FROM unknown_table", "binding_failed"),
        ("SELECT 1", "no_relations"),
    ] {
        let error = plan_sql(&snapshot, sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("accepted {sql}"));
        assert_eq!(error.code, code, "{sql}: {error}");
    }
    let sql = "SELECT '/*+ not a hint */' FROM a";
    let output = plan_sql(&snapshot, sql).await.unwrap();
    assert!(output.response.hints.is_empty());
    assert_eq!(output.response.hinted_sql, sql);
}

fn only_snapshot() -> PlanningSnapshot {
    let mut snapshot = snapshot();
    snapshot.tables[0].name = "only".into();
    snapshot
}

#[tokio::test]
async fn rejects_only_relation_modifiers_before_binding() {
    let snapshot = only_snapshot();
    for sql in [
        "SELECT a.id FROM ONLY a CROSS JOIN b",
        "SELECT a.id FROM oNlY /* ordinary comment */ a",
        "SELECT a.id FROM b, ONLY a",
        "SELECT a.id FROM b JOIN ONLY a ON a.id=b.id",
        "SELECT a.id FROM b CROSS JOIN ONLY (a)",
    ] {
        match plan_sql(&snapshot, sql).await {
            Ok(output) => panic!("{sql} bound as {:?}", output.response.join_tree),
            Err(error) => assert_eq!(error.code, "unsupported_relation", "{sql}: {error}"),
        }
    }
}

#[tokio::test]
async fn preserves_only_in_quoted_names_literals_and_comments() {
    let snapshot = only_snapshot();
    let sql = "SELECT a.id, 'FROM ONLY missing', $$JOIN ONLY missing$$ \
FROM \"only\" a /* FROM ONLY missing */ CROSS JOIN b \"ONLY\"\n\
-- JOIN ONLY missing\n";
    let output = plan_sql(&snapshot, sql).await.unwrap();
    let response = &output.response;
    let mut bindings = scans(&response.join_tree);
    bindings.sort_by_key(|binding| binding.occurrence);
    assert_eq!(
        bindings,
        [&binding(0, "only", "a"), &binding(1, "b", "ONLY")]
    );
    let aliases = scans(&response.join_tree);
    assert_hint(
        response,
        sql,
        &format!(
            "Leading((\"{}\" \"{}\"))",
            aliases[0].alias, aliases[1].alias
        ),
    );
}

#[tokio::test]
async fn validates_metadata_and_keeps_unknown_statistics_request_local() {
    let mut invalid = snapshot();
    invalid.tables.push(invalid.tables[0].clone());
    let sql = "SELECT * FROM a";
    assert_eq!(
        plan_sql(&invalid, sql).await.err().unwrap().code,
        "invalid_catalog"
    );
    let mut invalid = snapshot();
    invalid.tables[0]
        .statistics
        .as_mut()
        .unwrap()
        .column_statistics
        .insert(
            "unknown_column".into(),
            ColumnStatistics {
                lower_bound: None,
                upper_bound: None,
                frequency: Some(1),
                distinct: Some(1),
                distribution: None,
                sketches: None,
            },
        );
    assert_eq!(
        plan_sql(&invalid, sql).await.err().unwrap().code,
        "invalid_statistics"
    );

    let mut unknown = snapshot();
    unknown.tables[0].statistics = None;
    let output = plan_sql(&unknown, sql).await.unwrap();
    assert!(
        output
            .response
            .warnings
            .iter()
            .any(|warning| warning.contains("No supplied statistics for a"))
    );
    assert!(
        output
            .plan
            .catalog
            .table_by_ref(&TableRef::bare("a"))
            .unwrap()
            .statistics
            .is_none()
    );

    let mut next = snapshot();
    next.version = "fixture-v2".into();
    next.tables.retain(|table| table.name == "c");
    let output = plan_sql(&next, "SELECT id FROM c").await.unwrap();
    assert_eq!(output.response.catalog_version, "fixture-v2");
    assert_eq!(
        plan_sql(&next, sql).await.err().unwrap().code,
        "binding_failed"
    );
}

#[tokio::test]
async fn rejects_over_budget_inputs() {
    let snapshot = snapshot();
    let oversized = format!(
        "SELECT * FROM a --{}",
        "x".repeat(32 * 1024 - "SELECT * FROM a --".len() + 1)
    );
    assert_eq!(
        plan_sql(&snapshot, &oversized).await.err().unwrap().code,
        "sql_limit"
    );
    let from = (0..9)
        .map(|index| format!("a x{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        plan_sql(&snapshot, &format!("SELECT * FROM {from}"))
            .await
            .err()
            .unwrap()
            .code,
        "relation_limit"
    );
    let wide = format!(
        "SELECT {} FROM a",
        std::iter::repeat_n("id", 1025)
            .collect::<Vec<_>>()
            .join(",")
    );
    assert_eq!(
        plan_sql(&snapshot, &wide).await.err().unwrap().code,
        "expression_limit"
    );
    let deep = format!("SELECT {}id{} FROM a", "(".repeat(48), ")".repeat(48));
    assert_eq!(
        plan_sql(&snapshot, &deep).await.err().unwrap().code,
        "expression_limit"
    );
}

#[tokio::test]
async fn largest_admitted_request() {
    // Seven equality predicates consume 21 expressions. Forty-seven parentheses
    // add 47 more to the 956 projected expressions and give depth 48.
    let mut projections = vec![format!("{}x0.id{} AS c0", "(".repeat(47), ")".repeat(47))];
    projections.extend((1..956).map(|index| format!("x0.id AS c{index}")));
    let joins = (1..8)
        .map(|index| format!(" JOIN a x{index} ON x0.id=x{index}.id"))
        .collect::<String>();
    let mut sql = format!("SELECT {} FROM a x0{joins} --", projections.join(", "));
    sql.extend(std::iter::repeat_n('x', 32 * 1024 - sql.len()));
    let snapshot = snapshot();
    let start = Instant::now();
    let output = plan_sql(&snapshot, &sql).await.unwrap();
    let elapsed = start.elapsed();
    eprintln!("largest admitted request: {elapsed:?}");
    assert!(elapsed.as_secs() < 60);
    assert_eq!(scans(&output.response.join_tree).len(), 8);
    assert_eq!(output.response.hints.len(), 1);
    assert!(output.response.hinted_sql.ends_with(&sql));
}
