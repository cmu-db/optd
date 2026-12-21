use std::sync::Arc;

use datafusion::{
    arrow::{array::Int64Array, datatypes::DataType, record_batch::RecordBatch},
    physical_plan::collect,
    prelude::SessionContext,
};
use optd_core::{
    Catalog, ColumnData, MemoryCatalog, OptimizerContext, PassResult, PlannedQuery, QueryContext,
    TableRef,
};
use optd_datafusion::{
    from_df_logical::from_logical_plan, runner::default_pass_manager,
    to_df_logical::to_logical_plan, to_df_physical::to_physical_plan,
};

async fn optimize(session: &SessionContext, sql: &str) -> PlannedQuery {
    let original = session.sql(sql).await.unwrap().into_unoptimized_plan();
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    for name in ["l", "r"] {
        let schema = session.table_provider(name).await.unwrap().schema();
        catalog
            .create_table(TableRef::bare(name), schema, None)
            .unwrap();
    }
    let mut q = QueryContext::new();
    let root = from_logical_plan(&original, &mut q).unwrap();
    q.set_root(root);
    let before = PlannedQuery::new(q.clone(), catalog.clone());
    let expected = to_logical_plan(&before, session).await.unwrap();
    let mut ctx = OptimizerContext::new(q, catalog);
    let mut pm = default_pass_manager();
    pm.run(&mut ctx).unwrap();
    let profiles = pm.profiles();
    let i = profiles
        .iter()
        .position(|p| p.pass == "ColumnPruning")
        .unwrap();
    assert_eq!(profiles[i - 1].pass, "JoinOrdering");
    assert_eq!(profiles[i].result, Some(PassResult::Changed), "{sql}");
    let planned = ctx.into_planned_query();
    let logical = to_logical_plan(&planned, session).await.unwrap();
    assert_eq!(
        logical.schema().fields(),
        expected.schema().fields(),
        "{sql}"
    );
    planned
}

#[tokio::test]
async fn both_bridges_preserve_groups_multiplicity_and_scalar_cardinality() {
    let session = session().await;
    for (sql, expected) in [
        (
            "SELECT SUM(g.n) FROM (SELECT k,COUNT(*) AS n,MAX(v) AS dead FROM r GROUP BY k) g",
            5,
        ),
        (
            "SELECT COUNT(*) FROM (SELECT k,MAX(v) AS dead FROM r GROUP BY k) g",
            4,
        ),
        ("SELECT COUNT(*) FROM l LEFT JOIN r ON l.k=r.k", 5),
        (
            "SELECT COUNT(*) FROM (SELECT MAX(v) AS m FROM r WHERE k<0) g",
            1,
        ),
        ("SELECT COUNT(*) FROM r", 5),
    ] {
        let planned = optimize(&session, sql).await;
        let plan = to_logical_plan(&planned, &session)
            .await
            .unwrap()
            .display_indent()
            .to_string();
        if sql.contains("dead") {
            assert!(!plan.to_lowercase().contains("max("), "{plan}");
        }
        for batches in execute(&planned, &session).await {
            assert_eq!(
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                1,
                "{sql}"
            );
            let row = batches.iter().find(|b| b.num_rows() > 0).unwrap();
            assert_eq!(
                row.column(0).as_ref(),
                &Int64Array::from(vec![expected]),
                "{sql}"
            );
        }
    }
}

#[tokio::test]
async fn ordered_join_keeps_aliases_on_filter_sort_and_output_order() {
    let session = session().await;
    let planned = optimize(
        &session,
        "SELECT b.k,a.x FROM l a JOIN r b ON a.k=b.k WHERE b.v IS NOT NULL ORDER BY b.payload DESC",
    )
    .await;
    for batches in execute(&planned, &session).await {
        let rows = batches
            .iter()
            .flat_map(|b| {
                let values = |i| b.column(i).as_any().downcast_ref::<Int64Array>().unwrap();
                (0..b.num_rows()).map(move |i| (values(0).value(i), values(1).value(i)))
            })
            .collect::<Vec<_>>();
        assert_eq!(rows, [(2, 20), (1, 10)]);
    }
}

#[tokio::test]
async fn unused_fallible_aggregate_stays_in_export_and_fails_directly() {
    let session = session().await;
    let planned = optimize(
        &session,
        "SELECT g.k FROM (SELECT k,MAX(payload/(k-k)) AS bad FROM r GROUP BY k) g",
    )
    .await;
    let logical = to_logical_plan(&planned, &session)
        .await
        .unwrap()
        .display_indent()
        .to_string();
    assert!(logical.contains("/"), "{logical}");
    let direct = to_physical_plan(&planned, &session).await.unwrap();
    let err = collect(direct, session.task_ctx()).await.unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("divide by zero"),
        "{err}"
    );
}

async fn session() -> SessionContext {
    let session = SessionContext::new();
    for sql in [
        "CREATE TABLE r (k BIGINT NOT NULL, v BIGINT, payload BIGINT NOT NULL)",
        "INSERT INTO r VALUES (1,10,100),(1,NULL,101),(2,20,102),(3,30,103),(4,40,104)",
        "CREATE TABLE l (k BIGINT NOT NULL, x BIGINT NOT NULL, spare BIGINT)",
        "INSERT INTO l VALUES (1,10,9),(2,20,8),(5,50,7),(6,60,6)",
    ] {
        session.sql(sql).await.unwrap().collect().await.unwrap();
    }
    session
}

async fn execute(planned: &PlannedQuery, session: &SessionContext) -> [Vec<RecordBatch>; 2] {
    let logical = to_logical_plan(planned, session).await;
    let direct = to_physical_plan(planned, session).await;
    assert!(
        logical.is_ok() && direct.is_ok(),
        "logical: {:?}, direct: {:?}",
        logical.as_ref().err(),
        direct.as_ref().err()
    );
    let (logical, direct) = (logical.unwrap(), direct.unwrap());
    assert_eq!(logical.schema().fields(), direct.schema().fields());
    let logical = session
        .execute_logical_plan(logical)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    [logical, collect(direct, session.task_ctx()).await.unwrap()]
}

async fn check_root_names(select: &str, names: &[&str], expected_sql: &str) {
    let session = SessionContext::new();
    for sql in [
        "CREATE TABLE t (a INT NOT NULL, b BIGINT)",
        "INSERT INTO t VALUES (1,4294967296),(2,NULL)",
        "CREATE TABLE u (a INT NOT NULL, b BIGINT, c INT NOT NULL)",
        "INSERT INTO u VALUES (1,4294967296,12),(2,NULL,13)",
    ] {
        session.sql(sql).await.unwrap().collect().await.unwrap();
    }
    let catalog = Arc::new(MemoryCatalog::new("datafusion", "public"));
    for table in ["t", "u"] {
        catalog
            .create_table(
                TableRef::bare(table),
                session.table_provider(table).await.unwrap().schema(),
                None,
            )
            .unwrap();
    }
    let original = session.sql(select).await.unwrap().into_unoptimized_plan();
    let mut q = QueryContext::new();
    let root = from_logical_plan(&original, &mut q).unwrap();
    q.set_root(root);
    let mut plan = optd_core::substrait::to_plan(&q).unwrap();
    let Some(substrait::proto::plan_rel::RelType::Root(root)) = plan.relations[0].rel_type.as_mut()
    else {
        panic!()
    };
    root.names = names.iter().map(|name| name.to_string()).collect();
    let imported = optd_core::substrait::from_plan_with_catalog(&plan, catalog.clone()).unwrap();
    let planned = PlannedQuery::new(imported, catalog);
    check_imported_result(&session, &planned, expected_sql).await;
}

async fn check_imported_result(
    session: &SessionContext,
    planned: &PlannedQuery,
    expected_sql: &str,
) {
    let logical = to_logical_plan(planned, session).await;
    let direct = to_physical_plan(planned, session).await;
    assert!(
        logical.is_ok() && direct.is_ok(),
        "logical: {:?}, direct: {:?}",
        logical.as_ref().err(),
        direct.as_ref().err()
    );
    let logical = logical.unwrap();
    assert!(
        logical
            .schema()
            .iter()
            .all(|(qualifier, _)| qualifier.is_none())
    );
    let direct = direct.unwrap();
    let expected = session
        .sql(expected_sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(logical.schema().fields(), expected[0].schema().fields());
    assert_eq!(direct.schema().fields(), expected[0].schema().fields());
    assert_eq!(
        session
            .execute_logical_plan(logical)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap(),
        expected
    );
    assert_eq!(collect(direct, session.task_ctx()).await.unwrap(), expected);
}

async fn check_substrait_projects(source: &str, depth: usize, increment: bool, expected_sql: &str) {
    use optd_core::{BinaryOp, Execution, ExprData, Map, OperatorData, ScalarValue};
    use substrait::proto::{plan_rel, rel, rel_common};
    let session = SessionContext::new();
    for sql in [
        format!("CREATE TABLE t ({source} BIGINT)"),
        "INSERT INTO t VALUES (11),(NULL)".into(),
    ] {
        session.sql(&sql).await.unwrap().collect().await.unwrap();
    }
    let catalog = Arc::new(MemoryCatalog::new("datafusion", "public"));
    catalog
        .create_table(
            TableRef::bare("t"),
            session.table_provider("t").await.unwrap().schema(),
            None,
        )
        .unwrap();
    let mut q = QueryContext::new();
    let input = q
        .add_scan_from_catalog(catalog.as_ref(), TableRef::bare("t"))
        .unwrap();
    let a = q.scans().next().unwrap().columns[0];
    let mut value = ExprData::ColumnRef(a).add(&mut q);
    if increment {
        let one = ExprData::Literal(ScalarValue::Int64(1)).add(&mut q);
        value = ExprData::Binary {
            op: BinaryOp::Add,
            left: value,
            right: one,
        }
        .add(&mut q);
    }
    let x = ColumnData::new("x", DataType::Int64).add(&mut q);
    let root = OperatorData::Map(Map {
        execution: Execution::Logical,
        computations: vec![(x, value)],
        input,
    })
    .add(&mut q);
    q.set_root(root);
    let mut plan = optd_core::substrait::to_plan(&q).unwrap();
    let Some(plan_rel::RelType::Root(root)) = plan.relations[0].rel_type.as_mut() else {
        panic!()
    };
    root.names = vec!["x".into()];
    let Some(rel::RelType::Project(project)) = root.input.as_mut().unwrap().rel_type.as_mut()
    else {
        panic!()
    };
    let Some(rel_common::EmitKind::Emit(emit)) =
        project.common.as_mut().unwrap().emit_kind.as_mut()
    else {
        panic!()
    };
    emit.output_mapping = vec![1];
    for _ in 1..depth {
        let mut outer = root.input.clone().unwrap();
        let Some(rel::RelType::Project(project)) = outer.rel_type.as_mut() else {
            panic!()
        };
        project.input = root.input.take().map(Box::new);
        root.input = Some(outer);
    }
    let imported = optd_core::substrait::from_plan_with_catalog(&plan, catalog.clone()).unwrap();
    assert_eq!(
        imported
            .column(imported.scans().next().unwrap().columns[0])
            .name,
        source
    );
    check_imported_result(
        &session,
        &PlannedQuery::new(imported, catalog),
        expected_sql,
    )
    .await;
}

#[tokio::test]
async fn substrait_nested_project_field_references() {
    check_substrait_projects("a", 2, false, "SELECT a AS x FROM t").await;
}

#[tokio::test]
async fn substrait_nested_project_computations() {
    check_substrait_projects("a", 2, true, "SELECT a + 2 AS x FROM t").await;
}

#[tokio::test]
async fn substrait_project_over_real_expr_0() {
    check_substrait_projects("expr_0", 1, true, "SELECT expr_0 + 1 AS x FROM t").await;
}

#[tokio::test]
async fn substrait_root_swap_preserves_types_values_and_nullability() {
    check_root_names(
        "SELECT * FROM t",
        &["b", "a"],
        "SELECT a AS b, b AS a FROM t",
    )
    .await;
}

#[tokio::test]
async fn substrait_root_three_name_cycle() {
    check_root_names(
        "SELECT * FROM u",
        &["b", "c", "a"],
        "SELECT a AS b, b AS c, c AS a FROM u",
    )
    .await;
}

#[tokio::test]
async fn substrait_root_reuses_an_unselected_sibling_name() {
    check_root_names("SELECT b FROM t", &["a"], "SELECT b AS a FROM t").await;
}

#[tokio::test]
async fn catalog_round_trip_reads_second_column_values_in_both_bridges() {
    use optd_core::{ColumnPruning, Execution, OperatorData, PassManager, Rename};
    use substrait::proto::{plan_rel, rel, rel_common};

    let session = SessionContext::new();
    for sql in [
        "CREATE TABLE t (a INT NOT NULL, b BIGINT)",
        "INSERT INTO t VALUES (1,4294967296),(2,NULL)",
    ] {
        session.sql(sql).await.unwrap().collect().await.unwrap();
    }
    let catalog = Arc::new(MemoryCatalog::new("datafusion", "public"));
    catalog
        .create_table(
            TableRef::bare("t"),
            session.table_provider("t").await.unwrap().schema(),
            None,
        )
        .unwrap();
    let original = session
        .sql("SELECT b AS a FROM t")
        .await
        .unwrap()
        .into_unoptimized_plan();
    let mut q = QueryContext::new();
    let a = ColumnData::new("a", DataType::Int32).add(&mut q);
    let b = ColumnData::new("b", DataType::Int64).add(&mut q);
    let scan = q.add_repeatable_scan(TableRef::bare("t"), vec![a, b]);
    let alias = ColumnData::new("a", DataType::Int64).add(&mut q);
    let root = OperatorData::Rename(Rename {
        execution: Execution::Logical,
        alias: String::new(),
        defs: vec![(alias, b)],
        input: scan,
    })
    .add(&mut q);
    q.set_root(root);
    let mut ctx = OptimizerContext::new(q, catalog.clone());
    let mut pm = PassManager::with_max_iterations(2);
    pm.add_pass(ColumnPruning);
    pm.run(&mut ctx).unwrap();
    assert_eq!(pm.profiles()[0].result, Some(PassResult::Changed));
    let plan = optd_core::substrait::to_plan(&ctx.query).unwrap();
    let Some(plan_rel::RelType::Root(root)) = &plan.relations[0].rel_type else {
        panic!("expected root relation");
    };
    let Some(rel::RelType::Project(project)) = &root.input.as_ref().unwrap().rel_type else {
        panic!("expected project above the read");
    };
    let Some(rel_common::EmitKind::Emit(emit)) = &project.common.as_ref().unwrap().emit_kind else {
        panic!("expected original read ordinal in emit");
    };
    assert_eq!(emit.output_mapping, [1]);
    let Some(rel::RelType::Read(read)) = &project.input.as_ref().unwrap().rel_type else {
        panic!("expected read");
    };
    assert_eq!(read.base_schema.as_ref().unwrap().names, ["a", "b"]);
    let restored = optd_core::substrait::from_plan_with_catalog(&plan, catalog.clone()).unwrap();
    let planned = PlannedQuery::new(restored, catalog);
    for batches in execute(&planned, &session).await {
        assert_eq!(batches[0].schema().fields(), original.schema().fields());
        assert_eq!(
            batches[0].column(0).as_ref(),
            &Int64Array::from(vec![Some(4294967296), None])
        );
    }
}

async fn check_substrait_sibling_names(source: &str, suffix_collision: bool) {
    use substrait::proto::{
        CrossRel, Expression, ProjectRel, ReadRel, Rel, RelCommon, expression, read_rel, rel,
        rel_common,
    };

    let session = SessionContext::new();
    let left_read = if suffix_collision {
        [
            "CREATE TABLE l (a BIGINT, expr_0 BIGINT)",
            "INSERT INTO l VALUES (3,99)",
        ]
    } else {
        ["CREATE TABLE l (a BIGINT)", "INSERT INTO l VALUES (3)"]
    };
    for sql in left_read.map(str::to_owned).into_iter().chain([
        format!("CREATE TABLE r ({source} BIGINT)"),
        "INSERT INTO r VALUES (7)".into(),
    ]) {
        session.sql(&sql).await.unwrap().collect().await.unwrap();
    }
    let catalog = Arc::new(MemoryCatalog::new("datafusion", "public"));
    for table in ["l", "r"] {
        catalog
            .create_table(
                TableRef::bare(table),
                session.table_provider(table).await.unwrap().schema(),
                None,
            )
            .unwrap();
    }
    let emit = |output_mapping| RelCommon {
        emit_kind: Some(rel_common::EmitKind::Emit(rel_common::Emit {
            output_mapping,
        })),
        ..Default::default()
    };
    let read = |name: &str, common| Rel {
        rel_type: Some(rel::RelType::Read(Box::new(ReadRel {
            common,
            read_type: Some(read_rel::ReadType::NamedTable(read_rel::NamedTable {
                names: vec![name.into()],
                ..Default::default()
            })),
            ..Default::default()
        }))),
    };
    let computed = Rel {
        rel_type: Some(rel::RelType::Project(Box::new(ProjectRel {
            input: Some(Box::new(read("l", suffix_collision.then(|| emit(vec![0]))))),
            expressions: vec![Expression {
                rex_type: Some(expression::RexType::Literal(expression::Literal {
                    literal_type: Some(expression::literal::LiteralType::I64(12)),
                    ..Default::default()
                })),
            }],
            common: Some(emit(vec![1])),
            ..Default::default()
        }))),
    };
    let source_read = read("r", None);
    for (left, right, values, source_index) in [
        (source_read.clone(), computed.clone(), [7, 12], 0),
        (computed, source_read, [12, 7], 1),
    ] {
        let rel = Rel {
            rel_type: Some(rel::RelType::Cross(Box::new(CrossRel {
                left: Some(Box::new(left)),
                right: Some(Box::new(right)),
                ..Default::default()
            }))),
        };
        let q = optd_core::substrait::from_rel_with_catalog(&rel, catalog.clone()).unwrap();
        for batches in execute(&PlannedQuery::new(q, catalog.clone()), &session).await {
            assert_eq!(batches.len(), 1);
            let batch = &batches[0];
            assert_eq!(batch.schema().field(source_index).name(), source);
            assert_ne!(
                batch.schema().field(0).name(),
                batch.schema().field(1).name()
            );
            assert_eq!(batch.num_columns(), 2);
            for (column, value) in batch.columns().iter().zip(values) {
                assert_eq!(column.as_ref(), &Int64Array::from(vec![value]));
            }
        }
    }
}

#[tokio::test]
async fn substrait_generated_name_avoids_later_sibling_source() {
    check_substrait_sibling_names("expr_0", false).await;
}

#[tokio::test]
async fn substrait_generated_suffix_avoids_later_sibling_source() {
    check_substrait_sibling_names("expr_0_0", true).await;
}

#[tokio::test]
async fn substrait_catalog_round_trip_preserves_projected_scan_ordinals() {
    use optd_core::{Execution, OperatorData, Projection, Rename};

    let session = SessionContext::new();
    for sql in [
        "CREATE TABLE t (a INT NOT NULL, b BIGINT)",
        "INSERT INTO t VALUES (1,4294967296),(2,NULL)",
    ] {
        session.sql(sql).await.unwrap().collect().await.unwrap();
    }
    let catalog = Arc::new(MemoryCatalog::new("datafusion", "public"));
    catalog
        .create_table(
            TableRef::bare("t"),
            session.table_provider("t").await.unwrap().schema(),
            None,
        )
        .unwrap();
    let expected = session
        .sql("SELECT b AS x FROM t ORDER BY a")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut actual = Vec::new();
    for with_a in [false, true] {
        let mut q = QueryContext::new();
        let b = ColumnData::new("b", DataType::Int64).add(&mut q);
        let mut columns = vec![b];
        if with_a {
            columns.push(ColumnData::new("a", DataType::Int32).add(&mut q));
        }
        let scan = q.add_scan(TableRef::bare("t"), columns);
        let project = OperatorData::Projection(Projection {
            execution: Execution::Logical,
            columns: vec![b],
            input: scan,
        })
        .add(&mut q);
        let x = ColumnData::new("x", DataType::Int64).add(&mut q);
        let root = OperatorData::Rename(Rename {
            execution: Execution::Logical,
            alias: String::new(),
            defs: vec![(x, b)],
            input: project,
        })
        .add(&mut q);
        q.set_root(root);
        let plan = optd_core::substrait::to_plan(&q).unwrap();
        let q = optd_core::substrait::from_plan_with_catalog(&plan, catalog.clone()).unwrap();
        actual.push(execute(&PlannedQuery::new(q, catalog.clone()), &session).await);
    }
    assert_eq!(
        actual,
        vec![
            [expected.clone(), expected.clone()],
            [expected.clone(), expected]
        ]
    );
}

#[tokio::test]
async fn projected_scan_exports_exact_fields_and_zero_width_row_count() {
    let session = session().await;
    for names in [vec!["payload", "v"], vec![]] {
        let mut q = QueryContext::new();
        let [k, v, payload] =
            ["k", "v", "payload"].map(|name| ColumnData::new(name, DataType::Int64).add(&mut q));
        let input = q.add_scan(TableRef::bare("r"), vec![k, v, payload]);
        let root = optd_core::OperatorData::Projection(optd_core::Projection {
            execution: optd_core::Execution::Logical,
            columns: if names.is_empty() {
                vec![]
            } else {
                vec![payload, v]
            },
            input,
        })
        .add(&mut q);
        q.set_root(root);
        let planned = PlannedQuery::new(q, Arc::new(MemoryCatalog::new("memory", "public")));
        let logical = to_logical_plan(&planned, &session).await.unwrap();
        let fields = logical.schema().fields();
        assert_eq!(fields.len(), names.len());
        for (field, name) in fields.iter().zip(&names) {
            assert_eq!(field.name(), name);
            assert_eq!(field.is_nullable(), *name == "v");
        }
        for batches in execute(&planned, &session).await {
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
            assert!(batches.iter().all(|b| b.num_columns() == names.len()));
            if !names.is_empty() {
                assert_eq!(
                    batches[0].column(0).as_ref(),
                    &Int64Array::from(vec![100, 101, 102, 103, 104])
                );
            }
        }
    }
}
