use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_optimizer::analyzer::{Analyzer, type_coercion::TypeCoercion};
use optd_core::optimize::holistic_unnesting::correlated_subquery_joins;
use optd_core::{Catalog, MemoryCatalog, OptimizerContext, PlannedQuery, QueryContext, TableRef};
use optd_datafusion::from_df_logical::from_logical_plan;
use optd_datafusion::runner::default_pass_manager;
use optd_datafusion::to_postgres_sql::to_postgres_sql;

async fn tpch_session() -> (SessionContext, Arc<MemoryCatalog>) {
    let config = SessionConfig::new()
        .set_str("datafusion.sql_parser.dialect", "PostgreSQL")
        .set_bool("datafusion.sql_parser.parse_float_as_decimal", true);
    let session = SessionContext::new_with_config(config);
    for ddl in include_str!("../scripts/tpch_postgres_schema.sql")
        .split(';')
        .skip(1)
        .map(str::trim)
        .filter(|ddl| !ddl.is_empty())
    {
        session.sql(ddl).await.unwrap().collect().await.unwrap();
    }
    let catalog = Arc::new(MemoryCatalog::new("datafusion", "public"));
    for table in ["lineitem", "orders", "part", "supplier", "nation"] {
        catalog
            .create_table(
                TableRef::bare(table),
                session.table_provider(table).await.unwrap().schema(),
                None,
            )
            .unwrap();
    }
    (session, catalog)
}

fn optimize(original: &LogicalPlan, catalog: Arc<MemoryCatalog>) -> PlannedQuery {
    let typed = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())])
        .execute_and_check(original.clone(), &ConfigOptions::default(), |_, _| {})
        .unwrap();
    let mut ctx = QueryContext::new();
    let root = from_logical_plan(&typed, &mut ctx).unwrap();
    ctx.set_root(root);
    let mut opt = OptimizerContext::new(ctx, catalog);
    default_pass_manager().run(&mut opt).unwrap();
    opt.into_planned_query()
}

#[tokio::test]
async fn postgres_unparser_binds_optimized_tpch_queries() {
    let (session, catalog) = tpch_session().await;
    let queries = [
        ("q4", include_str!("slt/tpch/results/q4.slt")),
        ("q17", include_str!("slt/tpch/results/q17.slt")),
        ("q21", include_str!("slt/tpch/results/q21.slt")),
    ];
    let state = session.state();
    for (name, fixture) in queries {
        let sql = fixture
            .lines()
            .skip_while(|line| !line.starts_with("query "))
            .skip(1)
            .take_while(|line| *line != "----")
            .collect::<Vec<_>>()
            .join("\n");
        let original = state.create_logical_plan(&sql).await.unwrap();
        let planned = optimize(&original, catalog.clone());
        let free = correlated_subquery_joins(
            &planned.query,
            planned.query.root().unwrap(),
            &mut planned.analyze(),
        )
        .unwrap();
        assert!(free.is_empty(), "{name}: {free:?}");
        let result = to_postgres_sql(&planned, &session, original.schema()).await;
        if name == "q21" {
            assert!(
                matches!(result, Err(DataFusionError::NotImplemented(_))),
                "{result:?}"
            );
            continue;
        }
        let emitted = result.unwrap();
        println!("{name}.generated.sql: {emitted}");
        let rebound = state.create_logical_plan(&emitted).await.unwrap();
        assert!(
            rebound
                .schema()
                .fields()
                .iter()
                .map(|field| field.name())
                .eq(original.schema().fields().iter().map(|field| field.name()))
        );
        if name == "q17" {
            rebound
                .apply_with_subqueries(|node| {
                    assert!(node.all_out_ref_exprs().is_empty());
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
        }
    }
}

#[tokio::test]
async fn postgres_unparser_preserves_outer_join_filters() {
    let (session, catalog) = tpch_session().await;
    for sql in [
        "INSERT INTO orders (o_orderkey) VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10)",
        "INSERT INTO lineitem (l_orderkey, l_linenumber, l_receiptdate) VALUES
            (1,1,DATE '1993-07-02'),(1,2,DATE '1993-07-02'),(1,3,DATE '1993-07-02'),(1,4,NULL),
            (2,1,DATE '1993-07-02'),(2,2,DATE '1993-07-02'),(2,3,DATE '1993-07-02'),
            (8,1,DATE '1993-07-02')",
    ] {
        session.sql(sql).await.unwrap().collect().await.unwrap();
    }
    let cases = [
        (
            "leftfilter",
            "SELECT o_orderkey,l_orderkey FROM orders LEFT JOIN lineitem ON o_orderkey=l_orderkey WHERE o_orderkey=1 ORDER BY 1",
            vec![(Some(1), Some(1)); 4],
        ),
        (
            "leftgroup",
            "SELECT o_orderkey,x.n FROM orders LEFT JOIN (SELECT l_orderkey,count(*) AS n FROM lineitem GROUP BY l_orderkey) x ON o_orderkey=x.l_orderkey WHERE o_orderkey=1 ORDER BY 1",
            vec![(Some(1), Some(4))],
        ),
        (
            "rightfilter",
            "SELECT o_orderkey,l_orderkey FROM lineitem RIGHT JOIN orders ON l_orderkey=o_orderkey WHERE o_orderkey IN (1,8) ORDER BY 1,2",
            [(Some(1), Some(1)); 4]
                .into_iter()
                .chain([(Some(8), Some(8))])
                .collect(),
        ),
        (
            "fullfilter",
            "SELECT o_orderkey,l_orderkey FROM (SELECT o_orderkey FROM orders WHERE o_orderkey=1) o FULL JOIN (SELECT l_orderkey FROM lineitem WHERE l_orderkey IN (1,2,8)) li ON o.o_orderkey=li.l_orderkey ORDER BY 1 NULLS LAST,2 NULLS LAST",
            [(Some(1), Some(1)); 4]
                .into_iter()
                .chain([(None, Some(2)); 3])
                .chain([(None, Some(8))])
                .collect(),
        ),
        (
            "nestednull",
            "SELECT o_orderkey,l_linenumber FROM orders LEFT JOIN (SELECT l_orderkey,l_linenumber FROM lineitem WHERE l_receiptdate IS NULL) x ON o_orderkey=x.l_orderkey WHERE o_orderkey IN (1,8) ORDER BY 1,2",
            vec![(Some(1), Some(4)), (Some(8), None)],
        ),
    ];
    let state = session.state();
    let mut failures = Vec::new();
    for (name, sql, expected) in cases {
        let original = state.create_logical_plan(sql).await.unwrap();
        let planned = optimize(&original, catalog.clone());
        let emitted = to_postgres_sql(&planned, &session, original.schema())
            .await
            .unwrap();
        println!("{name}.original.sql: {sql}");
        println!("{name}.generated.sql: {emitted}");
        assert_eq!(int_pairs(&session, sql).await, expected, "{name} original");
        let actual = int_pairs(&session, &emitted).await;
        if actual != expected {
            failures.push(format!(
                "{name}: expected {} rows {expected:?}, got {} rows {actual:?}",
                expected.len(),
                actual.len()
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn postgres_unparser_rejects_unscopable_nested_outer_join_input() {
    let (session, catalog) = tpch_session().await;
    let original = session
        .state()
        .create_logical_plan(
            "SELECT o_orderkey,l_linenumber FROM (orders JOIN lineitem ON o_orderkey=l_orderkey)
         LEFT JOIN part ON l_partkey=p_partkey WHERE o_orderkey=1 ORDER BY 1,2",
        )
        .await
        .unwrap();
    let planned = optimize(&original, catalog);
    let result = to_postgres_sql(&planned, &session, original.schema()).await;
    assert!(
        matches!(result, Err(DataFusionError::NotImplemented(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn postgres_unparser_rejects_ambiguous_result_bindings() {
    let (session, catalog) = tpch_session().await;
    let cases = [
        (
            "selfminimal",
            "SELECT a.o_orderkey AS x,b.o_orderkey AS y FROM orders a LEFT JOIN orders b ON a.o_orderkey=b.o_orderkey ORDER BY 1,2",
        ),
        (
            "selfreverse",
            r#"SELECT "b side".o_orderkey AS "Right key","A side".o_orderkey AS "Left key" FROM orders "A side" LEFT JOIN orders "b side" ON "A side".o_orderkey="b side".o_orderkey ORDER BY 1,2"#,
        ),
        (
            "selfsingle",
            "SELECT a.o_orderkey AS x,b.o_orderkey FROM orders a LEFT JOIN orders b ON a.o_orderkey=b.o_orderkey ORDER BY 1,2",
        ),
        (
            "selfinner",
            "SELECT a.o_orderkey AS x,b.o_orderkey AS y FROM orders a JOIN orders b ON a.o_orderkey=b.o_orderkey ORDER BY 1,2",
        ),
        (
            "selfnoalias",
            "SELECT a.o_orderkey,b.o_orderkey FROM orders a LEFT JOIN orders b ON a.o_orderkey=b.o_orderkey ORDER BY 1,2",
        ),
    ];
    let mut failures = Vec::new();
    for (name, sql) in cases {
        let original = session.state().create_logical_plan(sql).await.unwrap();
        let planned = optimize(&original, catalog.clone());
        println!("{name}.original.sql: {sql}");
        match to_postgres_sql(&planned, &session, original.schema()).await {
            Err(DataFusionError::NotImplemented(reason)) => {
                println!("{name}.unsupported: {reason}")
            }
            Ok(emitted) => {
                println!("{name}.generated.sql: {emitted}");
                failures.push(format!(
                    "{name}: emitted SQL instead of rejecting ambiguous output"
                ));
            }
            Err(error) => failures.push(format!(
                "{name}: expected explicit unsupported, got {error}"
            )),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[tokio::test]
async fn postgres_unparser_preserves_reversed_output_bindings() {
    let (session, catalog) = tpch_session().await;
    for sql in [
        "INSERT INTO orders (o_orderkey) VALUES (1),(2),(8)",
        "INSERT INTO lineitem (l_orderkey,l_linenumber) VALUES (1,1),(1,2),(1,3),(1,4),(2,1),(2,2),(2,3),(8,1)",
    ] {
        session.sql(sql).await.unwrap().collect().await.unwrap();
    }
    let cases = [
        (
            "bindquoted",
            r#"SELECT "Line Item".l_linenumber AS "Key", "Order Side".o_orderkey AS "key" FROM orders AS "Order Side" LEFT JOIN lineitem AS "Line Item" ON "Order Side".o_orderkey="Line Item".l_orderkey WHERE "Order Side".o_orderkey IN (1,2,8) ORDER BY 2 DESC,1"#,
            ["Key", "key"],
        ),
        (
            "bindswapped",
            "SELECT l.l_linenumber AS o_orderkey,o.o_orderkey AS l_linenumber FROM orders o LEFT JOIN lineitem l ON o.o_orderkey=l.l_orderkey WHERE o.o_orderkey IN (1,2,8) ORDER BY 2 DESC,1",
            ["o_orderkey", "l_linenumber"],
        ),
    ];
    let expected = [
        (1, 8),
        (1, 2),
        (2, 2),
        (3, 2),
        (1, 1),
        (2, 1),
        (3, 1),
        (4, 1),
    ]
    .map(|(first, second)| (Some(first), Some(second)));
    for (name, sql, names) in cases {
        let original = session.state().create_logical_plan(sql).await.unwrap();
        let planned = optimize(&original, catalog.clone());
        let emitted = to_postgres_sql(&planned, &session, original.schema())
            .await
            .unwrap();
        println!("{name}.original.sql: {sql}");
        println!("{name}.generated.sql: {emitted}");
        let rebound = session.state().create_logical_plan(&emitted).await.unwrap();
        assert!(
            rebound
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .eq(names)
        );
        assert_eq!(int_pairs(&session, sql).await, expected, "{name} original");
        assert_eq!(
            int_pairs(&session, &emitted).await,
            expected,
            "{name} emitted"
        );
    }
}

async fn int_pairs(session: &SessionContext, sql: &str) -> Vec<(Option<i64>, Option<i64>)> {
    let frame = session.sql(sql).await.unwrap();
    assert_eq!(frame.schema().fields().len(), 2);
    assert!(
        frame
            .schema()
            .fields()
            .iter()
            .all(|field| field.data_type() == &DataType::Int64)
    );
    let mut rows = Vec::new();
    for batch in frame.collect().await.unwrap() {
        let left = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let right = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        rows.extend(left.iter().zip(right.iter()));
    }
    rows
}
