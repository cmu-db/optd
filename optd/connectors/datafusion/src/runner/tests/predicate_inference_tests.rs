use super::{OptdRunner, assert_physical_int_rows, physical_runner};
use optd_core::{BinaryOp, ExprData, JoinType, OperatorData, Relation, ScalarValue};

async fn fixture() -> OptdRunner {
    let runner = physical_runner();
    for sql in [
        "CREATE TABLE ia (ak BIGINT)",
        "CREATE TABLE ib (bk BIGINT)",
        "CREATE TABLE ic (ck BIGINT)",
        "INSERT INTO ia VALUES (1),(2),(3),(NULL)",
        "INSERT INTO ib VALUES (1),(1),(2),(NULL)",
        "INSERT INTO ic VALUES (1)",
    ] {
        runner.execute_sql(sql).await.unwrap();
    }
    runner
}

async fn schema_fixture() -> OptdRunner {
    let runner = physical_runner();
    for ddl in [
        "CREATE TABLE t (k BIGINT NOT NULL)",
        "CREATE TABLE u (k BIGINT)",
        "INSERT INTO t VALUES (1),(2)",
        "INSERT INTO u VALUES (NULL),(2)",
    ] {
        runner.execute_sql(ddl).await.unwrap();
    }
    runner
}

async fn assert_empty_schema(sql: &str) {
    let runner = schema_fixture().await;
    let logical = runner.parse_logical_plan(sql).await.unwrap();
    let expected = logical.schema();
    let plan = runner
        .optimized_ir_from_logical_plan(&logical)
        .await
        .unwrap();
    let q = &plan.query;
    let mut input = q.root().unwrap();
    loop {
        match input.get(q) {
            OperatorData::Output(o) => input = o.input,
            OperatorData::Map(m) => input = m.input,
            OperatorData::Projection(p) => input = p.input,
            OperatorData::ConstScan(s) if s.rows.is_empty() => break,
            _ => panic!("expected a folded input: {}", q.pretty()),
        }
    }
    let exported = crate::to_df_logical::to_logical_plan(&plan, &runner.session)
        .await
        .unwrap();
    let (physical, batches) = runner.execute_physical_ir(&plan).await.unwrap();
    assert!(batches.iter().all(|b| b.num_rows() == 0));
    assert_eq!(physical.fields(), expected.fields(), "physical: {sql}");
    assert_eq!(
        exported.schema().fields(),
        expected.fields(),
        "logical: {sql}"
    );
    assert_eq!(
        exported
            .schema()
            .iter()
            .map(|(qualifier, _)| qualifier)
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|(qualifier, _)| qualifier)
            .collect::<Vec<_>>(),
        "qualifiers: {sql}"
    );
}

#[tokio::test]
async fn empty_schema_under_arithmetic_map() {
    assert_empty_schema("SELECT k,k+1 AS n FROM t WHERE k>1 AND k<=1").await;
}

#[tokio::test]
async fn empty_schema_drops_source_qualifier_for_alias() {
    assert_empty_schema("SELECT k AS x FROM t WHERE k>1 AND k<=1").await;
}

#[tokio::test]
async fn empty_schema_preserves_nullable_and_qualified_columns() {
    assert_empty_schema("SELECT k,k+1 AS n FROM u WHERE k>1 AND k<=1").await;
    assert_empty_schema("SELECT t.k,u.k FROM t JOIN u ON t.k=u.k WHERE t.k>1 AND t.k<=1").await;
    assert_empty_schema("SELECT u.k,t.k FROM u LEFT JOIN t ON t.k=u.k WHERE u.k>1 AND u.k<=1")
        .await;
}

#[tokio::test]
async fn empty_schema_non_null_match_key_is_still_null_extended() {
    let runner = schema_fixture().await;
    let sql = "SELECT t.k FROM u LEFT JOIN t ON u.k=t.k AND t.k>1 AND t.k<=1";
    let logical = runner.parse_logical_plan(sql).await.unwrap();
    let plan = runner
        .optimized_ir_from_logical_plan(&logical)
        .await
        .unwrap();
    let q = &plan.query;
    let mut op = q.root().unwrap();
    loop {
        match op.get(q) {
            OperatorData::Output(o) => op = o.input,
            OperatorData::Projection(p) => op = p.input,
            OperatorData::Join(j) if j.join_type == JoinType::LeftOuter => {
                assert!(matches!(j.inner.get(q), OperatorData::ConstScan(s) if s.rows.is_empty()));
                break;
            }
            _ => panic!("{}", q.pretty()),
        }
    }
    for (schema, batches) in [
        runner.execute_physical_ir(&plan).await.unwrap(),
        runner.execute_logical_ir(&plan).await.unwrap(),
    ] {
        assert_eq!(schema.fields(), logical.schema().fields());
        assert!(schema.field(0).is_nullable());
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        assert!(
            batches
                .iter()
                .all(|b| b.column(0).null_count() == b.num_rows())
        );
    }
}

#[tokio::test]
async fn empty_schema_zero_columns_preserve_multiplicity() {
    use optd_core::{ConstScan, Execution, MemoryCatalog, Output, PlannedQuery, QueryContext};
    let runner = physical_runner();
    for n in [0, 1] {
        let mut q = QueryContext::new();
        let input = OperatorData::ConstScan(ConstScan {
            execution: Execution::Logical,
            columns: vec![],
            rows: vec![vec![]; n],
        })
        .add(&mut q);
        let root = OperatorData::Output(Output {
            execution: Execution::Logical,
            input,
        })
        .add(&mut q);
        q.set_root(root);
        let plan = PlannedQuery::new(
            q,
            std::sync::Arc::new(MemoryCatalog::new("memory", "public")),
        );
        for (schema, batches) in [
            runner.execute_physical_ir(&plan).await.unwrap(),
            runner.execute_logical_ir(&plan).await.unwrap(),
        ] {
            assert!(schema.fields().is_empty());
            assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), n);
        }
    }
}

#[tokio::test]
async fn proven_empty_preserves_output_and_aggregate_semantics() {
    let runner = fixture().await;
    let sql = "SELECT ak, COUNT(*) AS n FROM ia WHERE ak<2 AND ak>=2 GROUP BY ak";
    let logical = runner.parse_logical_plan(sql).await.unwrap();
    let plan = runner
        .optimized_ir_from_logical_plan(&logical)
        .await
        .unwrap();
    let q = &plan.query;
    let OperatorData::Output(out) = q.root().unwrap().get(q) else {
        panic!()
    };
    assert!(
        matches!(out.input.get(q),OperatorData::ConstScan(s) if s.rows.is_empty()),
        "{}",
        q.pretty()
    );
    for (schema, batches) in [
        runner.execute_physical_ir(&plan).await.unwrap(),
        runner.execute_logical_ir(&plan).await.unwrap(),
    ] {
        assert_eq!(schema.fields(), logical.schema().fields());
        assert!(batches.iter().all(|b| b.num_rows() == 0));
    }
    assert_physical_int_rows(
        &runner,
        "SELECT COUNT(*),SUM(ak) FROM ia WHERE ak<2 AND ak>=2",
        &[&[Some(0), None]],
    )
    .await;
    assert_physical_int_rows(
        &runner,
        "SELECT ak,bk FROM ia LEFT JOIN ib ON ak=bk AND bk>=2 WHERE ak<2",
        &[&[Some(1), None]],
    )
    .await;
    assert_physical_int_rows(
        &runner,
        "SELECT ak FROM ia JOIN ib ON ak=bk WHERE ak<2 AND bk>=2",
        &[],
    )
    .await;
}

#[tokio::test]
async fn cascade_filters_all_three_inputs_on_direct_path() {
    let runner = fixture().await;
    let sql = "SELECT ak FROM ia LEFT JOIN ib ON ak=bk LEFT JOIN ic ON bk=ck WHERE ck=1";
    let logical = runner.parse_logical_plan(sql).await.unwrap();
    let plan = runner
        .optimized_ir_from_logical_plan(&logical)
        .await
        .unwrap();
    let q = &plan.query;
    let mut pending = vec![q.root().unwrap()];
    let mut filtered = Vec::new();
    while let Some(op) = pending.pop() {
        let node = op.get(q);
        pending.extend(node.inputs());
        if let OperatorData::Join(j) = node {
            assert_eq!(j.join_type, JoinType::Inner);
        }
        if let OperatorData::Selection(s) = node
            && let OperatorData::Scan(scan) = s.input.get(q)
            && let ExprData::Binary {
                op: BinaryOp::Eq,
                left,
                right,
            } = s.predicate.get(q)
            && let ExprData::ColumnRef(c) = left.get(q)
        {
            assert!(scan.columns.contains(c));
            assert_eq!(right.get(q), &ExprData::Literal(ScalarValue::Int64(1)));
            filtered.push(q.column(*c).name.as_str());
        }
    }
    filtered.sort_unstable();
    assert_eq!(filtered, ["ak", "bk", "ck"], "{}", q.pretty());
    assert_physical_int_rows(&runner, sql, &[&[Some(1)], &[Some(1)]]).await;
    assert_physical_int_rows(
        &runner,
        "SELECT ak,bk FROM ia LEFT JOIN ib ON ak=bk WHERE ak>=3",
        &[&[Some(3), None]],
    )
    .await;
}
