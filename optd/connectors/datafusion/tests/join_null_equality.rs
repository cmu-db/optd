use std::sync::Arc;

use datafusion::{
    arrow::{array::Int64Array, datatypes::DataType, record_batch::RecordBatch},
    physical_plan::collect,
    prelude::SessionContext,
};
use optd_core::{
    BinaryOp, Catalog, ColumnData, ColumnPruning, CrossProduct, Execution, ExprData, Join,
    JoinType, Map, MemoryCatalog, NaryOp, OperatorData, OptimizerContext, Output, PassManager,
    PlannedQuery, Projection, QueryContext, Relation, ScalarValue, TableRef,
};
use optd_datafusion::{
    from_df_logical::from_logical_plan, runner::default_pass_manager,
    to_df_logical::to_logical_plan, to_df_physical::to_physical_plan,
};

#[tokio::test]
async fn nested_inner_joins_keep_independent_null_equality() {
    let session = SessionContext::new();
    for table in ["a", "b", "c"] {
        for sql in [
            format!("CREATE TABLE {table} (k BIGINT, id BIGINT)"),
            format!("INSERT INTO {table} VALUES (NULL, 1)"),
        ] {
            session.sql(&sql).await.unwrap().collect().await.unwrap();
        }
    }
    for (child, parent, expected) in [
        ("a.k = b.k", "b.id IS NOT DISTINCT FROM c.id", 0),
        ("a.k IS NOT DISTINCT FROM b.k", "b.id = c.id", 1),
        (
            "a.k = b.k AND a.id IS NOT DISTINCT FROM b.id",
            "b.id IS NOT DISTINCT FROM c.id",
            0,
        ),
        (
            "a.k IS NOT DISTINCT FROM b.k",
            "b.k IS NOT DISTINCT FROM c.k",
            1,
        ),
    ] {
        let sql = format!("SELECT a.k, b.k, c.k FROM a JOIN b ON {child} JOIN c ON {parent}");
        let plan = session.sql(&sql).await.unwrap().into_unoptimized_plan();
        let mut query = QueryContext::new();
        let root = from_logical_plan(&plan, &mut query).unwrap();
        query.set_root(root);
        let planned =
            OptimizerContext::new(query, Arc::new(MemoryCatalog::new("memory", "public")))
                .into_planned_query();
        let exported = to_logical_plan(&planned, &session).await.unwrap();
        assert_eq!(exported.schema(), plan.schema(), "{sql}");
        let batches = session
            .execute_logical_plan(exported)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            expected,
            "{sql}"
        );
    }
}

#[tokio::test]
async fn cross_product_keeps_child_null_equality_after_dead_map_pruning() {
    let session = SessionContext::new();
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    for (table, ddl, insert) in [
        ("a", "ak BIGINT, ax BIGINT", "NULL, 1"),
        ("b", "bk BIGINT, bx BIGINT", "NULL, 1"),
        ("c", "id BIGINT", "7"),
    ] {
        for sql in [
            format!("CREATE TABLE {table} ({ddl})"),
            format!("INSERT INTO {table} VALUES ({insert})"),
        ] {
            session.sql(&sql).await.unwrap().collect().await.unwrap();
        }
        let schema = session.table_provider(table).await.unwrap().schema();
        catalog
            .create_table(TableRef::bare(table), schema, None)
            .unwrap();
    }

    use BinaryOp::{Eq, IsNotDistinctFrom};
    let mut mismatches = Vec::new();
    for (key, guard, matches_null) in [
        (IsNotDistinctFrom, None, true),
        (Eq, None, false),
        (IsNotDistinctFrom, Some(Eq), true),
        (Eq, Some(IsNotDistinctFrom), false),
    ] {
        for join_on_left in [true, false] {
            let mut query = QueryContext::new();
            let mut scan = |table: &str, fields: &[&str]| {
                let columns: Vec<_> = fields
                    .iter()
                    .map(|name| ColumnData::new(*name, DataType::Int64).add(&mut query))
                    .collect();
                let op = query.add_repeatable_scan(TableRef::bare(table), columns.clone());
                (op, columns)
            };
            let (a, a_cols) = scan("a", &["ak", "ax"]);
            let (b, b_cols) = scan("b", &["bk", "bx"]);
            let (c, c_cols) = scan("c", &["id"]);
            let mut compare = |op, index: usize| {
                let left = ExprData::ColumnRef(a_cols[index]).add(&mut query);
                let right = ExprData::ColumnRef(b_cols[index]).add(&mut query);
                ExprData::Binary { op, left, right }.add(&mut query)
            };
            let mut on = compare(key, 0);
            if let Some(guard) = guard {
                let guard = compare(guard, 1);
                on = ExprData::Nary {
                    op: NaryOp::And,
                    exprs: vec![on, guard],
                }
                .add(&mut query);
            }
            let join = OperatorData::Join(Join {
                execution: Execution::Logical,
                join_type: JoinType::Inner,
                on,
                outer: a,
                inner: b,
            })
            .add(&mut query);
            let dead = ColumnData::new("dead", DataType::Int64).add(&mut query);
            let literal = ExprData::Literal(ScalarValue::Int64(12)).add(&mut query);
            let map = OperatorData::Map(Map {
                execution: Execution::Logical,
                computations: vec![(dead, literal)],
                input: join,
            })
            .add(&mut query);
            let (outer, inner) = if join_on_left { (map, c) } else { (c, map) };
            let cross = OperatorData::CrossProduct(CrossProduct {
                execution: Execution::Logical,
                outer,
                inner,
            })
            .add(&mut query);
            let project = OperatorData::Projection(Projection {
                execution: Execution::Logical,
                columns: vec![a_cols[0], c_cols[0]],
                input: cross,
            })
            .add(&mut query);
            let output = OperatorData::Output(Output {
                execution: Execution::Logical,
                input: project,
            })
            .add(&mut query);
            query.set_root(output);

            let expected: &[_] = if matches_null {
                &[(None, Some(7))]
            } else {
                &[]
            };
            let mut prune = PassManager::new();
            prune.add_pass(ColumnPruning);
            for (stage, mut passes) in [
                ("before pruning", PassManager::new()),
                ("pruning only", prune),
                ("default optimizer", default_pass_manager()),
            ] {
                let mut opt =
                    OptimizerContext::new(query.clone(), catalog.clone()).with_wrapping_sum();
                passes.run(&mut opt).unwrap();
                let plan = opt.into_planned_query();
                assert_eq!(has_reachable_map(&plan.query), stage == "before pruning");
                for (bridge, actual) in execute_both_bridges(&session, &plan).await {
                    if actual != expected {
                        mismatches.push(format!(
                            "{stage}, {bridge}, left child={join_on_left}, key={key:?}, guard={guard:?}: expected {expected:?}, got {actual:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

fn has_reachable_map(query: &QueryContext) -> bool {
    let mut pending = vec![query.root().unwrap()];
    while let Some(op) = pending.pop() {
        let data = op.get(query);
        if matches!(data, OperatorData::Map(_)) {
            return true;
        }
        pending.extend(data.inputs());
    }
    false
}

type Row = (Option<i64>, Option<i64>);

async fn execute_both_bridges(
    session: &SessionContext,
    plan: &PlannedQuery,
) -> [(&'static str, Vec<Row>); 2] {
    fn rows(batches: &[RecordBatch]) -> Vec<Row> {
        batches
            .iter()
            .flat_map(|batch| {
                let col = |i| {
                    batch
                        .column(i)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                };
                col(0).iter().zip(col(1).iter())
            })
            .collect()
    }

    let direct = to_physical_plan(plan, session).await.unwrap();
    let direct = collect(direct, session.task_ctx()).await.unwrap();
    let logical = to_logical_plan(plan, session).await.unwrap();
    let logical = session
        .execute_logical_plan(logical)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    [("direct", rows(&direct)), ("logical", rows(&logical))]
}
