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
