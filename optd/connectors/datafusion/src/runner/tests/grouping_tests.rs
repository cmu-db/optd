use super::{assert_physical_int_rows, physical_runner};
use optd_core::OperatorData;

#[tokio::test]
async fn having_does_not_hide_a_failing_group() {
    let runner = physical_runner();
    for sql in [
        "CREATE TABLE gx (k BIGINT, v BIGINT)",
        "INSERT INTO gx VALUES (1,0),(2,1)",
    ] {
        runner.execute_sql(sql).await.unwrap();
    }
    let sql = "SELECT k, MIN(10/v) FROM gx GROUP BY k HAVING k>1 LIMIT 1";
    let logical = runner.parse_logical_plan(sql).await.unwrap();
    let plan = runner
        .optimized_ir_from_logical_plan(&logical)
        .await
        .unwrap();
    let error = runner.execute_physical_ir(&plan).await.unwrap_err();
    assert!(error.to_string().contains("Divide by zero"), "{error}");
}

#[tokio::test]
async fn grouping_results_and_schemas() {
    let runner = physical_runner();
    for sql in [
        "CREATE TABLE gr (k BIGINT)",
        "INSERT INTO gr VALUES (1),(1),(2),(4),(NULL)",
    ] {
        runner.execute_sql(sql).await.unwrap();
    }
    let having = "SELECT k,COUNT(*) AS n FROM gr GROUP BY k HAVING k>1 AND COUNT(*)=1";
    let nested = "SELECT k FROM (SELECT k FROM gr GROUP BY k) GROUP BY k";
    assert_physical_int_rows(
        &runner,
        &format!("{having} ORDER BY k"),
        &[&[Some(2), Some(1)], &[Some(4), Some(1)]],
    )
    .await;
    assert_physical_int_rows(&runner, "SELECT COUNT(*) FROM gr HAVING COUNT(*)=0", &[]).await;
    assert_physical_int_rows(
        &runner,
        "SELECT COUNT(*) AS n,k FROM gr GROUP BY k HAVING k IS NULL OR k=1 ORDER BY k NULLS LAST",
        &[&[Some(2), Some(1)], &[Some(1), None]],
    )
    .await;
    assert_physical_int_rows(
        &runner,
        &format!("{nested} ORDER BY k NULLS LAST"),
        &[&[Some(1)], &[Some(2)], &[Some(4)], &[None]],
    )
    .await;
    for sql in [having, nested] {
        let logical = runner.parse_logical_plan(sql).await.unwrap();
        let plan = runner
            .optimized_ir_from_logical_plan(&logical)
            .await
            .unwrap();
        let q = &plan.query;
        // Compare each bridge with its own pre-rewrite schema after identity projections drop.
        let mut baseline = crate::runner::optimizer_context_from_logical_plan_with_catalog(
            &runner.session,
            &logical,
            plan.catalog.clone(),
        )
        .await
        .unwrap();
        let mut passes = optd_core::PassManager::new();
        passes.add_pass(optd_core::OperatorRewriteAdaptor::new(
            optd_core::ProjectionElimination,
        ));
        passes.run(&mut baseline).unwrap();
        let before = baseline.into_planned_query();
        for (old, new) in [
            (
                runner.execute_physical_ir(&before).await.unwrap(),
                runner.execute_physical_ir(&plan).await.unwrap(),
            ),
            (
                runner.execute_logical_ir(&before).await.unwrap(),
                runner.execute_logical_ir(&plan).await.unwrap(),
            ),
        ] {
            assert_eq!(old.0.fields(), new.0.fields(), "{sql}");
        }
        let OperatorData::Output(out) = q.root().unwrap().get(q) else {
            panic!()
        };
        let mut op = out.input;
        if sql == having {
            let OperatorData::Selection(s) = op.get(q) else {
                panic!("{}", q.pretty())
            };
            op = s.input;
        }
        let OperatorData::Aggregation(a) = op.get(q) else {
            panic!("{}", q.pretty())
        };
        if sql == having {
            assert!(
                matches!(a.input.get(q), OperatorData::Selection(_)),
                "{}",
                q.pretty()
            );
        } else {
            assert!(
                matches!(a.input.get(q), OperatorData::Scan(_)),
                "{}",
                q.pretty()
            );
        }
    }
}
