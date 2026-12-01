use super::*;
use optd_datafusion::{
    postgres_import::validate_bundle,
    postgres_physical::{PhysicalTree, plan_sql_with_catalog},
};

fn assert_methods(
    tree: &PhysicalTree,
    mut node: &Value,
    bindings: &[optd_datafusion::postgres_advisor::ScanBinding],
) {
    if let PhysicalTree::Sort { input } = tree {
        assert_methods(input, node, bindings);
        return;
    }
    while node.get("Relation Name").is_none()
        && !matches!(
            node["Node Type"].as_str(),
            Some("Nested Loop" | "Hash Join" | "Merge Join")
        )
    {
        let children = node["Plans"].as_array().expect("physical plan children");
        assert_eq!(children.len(), 1, "{node}");
        node = &children[0];
    }
    match tree {
        PhysicalTree::Sequential { binding } => {
            assert_eq!(node["Alias"], bindings[*binding].alias);
            assert_eq!(node["Node Type"], "Seq Scan");
        }
        PhysicalTree::Index {
            binding,
            index,
            covering,
            parameterized,
        } => {
            assert_eq!(node["Alias"], bindings[*binding].alias);
            assert_eq!(node["Index Name"], *index);
            assert_eq!(
                node["Node Type"],
                if *covering {
                    "Index Only Scan"
                } else {
                    "Index Scan"
                }
            );
            if *parameterized {
                assert!(
                    node["Index Cond"].as_str().unwrap().contains("c.c_custkey"),
                    "actual inner probe must reference its outer binding: {node}"
                );
            }
        }
        PhysicalTree::Hash { outer, inner } | PhysicalTree::NestedLoop { outer, inner } => {
            assert_eq!(
                node["Node Type"],
                if matches!(tree, PhysicalTree::Hash { .. }) {
                    "Hash Join"
                } else {
                    "Nested Loop"
                }
            );
            let children = node["Plans"].as_array().unwrap();
            assert_eq!(children.len(), 2);
            assert_methods(outer, &children[0], bindings);
            assert_methods(inner, &children[1], bindings);
        }
        PhysicalTree::Sort { .. } => unreachable!(),
    }
}
fn has_parameterized(tree: &PhysicalTree) -> bool {
    match tree {
        PhysicalTree::Index { parameterized, .. } => *parameterized,
        PhysicalTree::Hash { outer, inner } | PhysicalTree::NestedLoop { outer, inner } => {
            has_parameterized(outer) || has_parameterized(inner)
        }
        PhysicalTree::Sort { input } => has_parameterized(input),
        _ => false,
    }
}
#[tokio::test]
#[ignore = "local owned PostgreSQL17/pg_hint_plan1.7 fixture; never GitHub Actions"]
async fn postgres_physical_access_and_join_candidates_are_honored() {
    let pg = OwnedPostgres::connect();
    pg.sql("public","CREATE INDEX advisor_physical_order_customer_idx ON orders(o_custkey); CREATE INDEX advisor_physical_order_cover ON orders(o_orderkey) INCLUDE(o_totalprice);");
    pg.sql("public", "VACUUM (ANALYZE) orders");
    let catalog = validate_bundle(pg.export("public"), "owned-pg-physical".into()).unwrap();
    persist(
        "physical-catalog.json",
        &serde_json::to_value(&catalog.bundle).unwrap(),
    );
    let cases = [
        (
            "selective-index",
            "SELECT o.o_totalprice FROM orders o WHERE o.o_orderkey=1",
        ),
        (
            "ordered-limit",
            "SELECT o.o_orderkey,o.o_totalprice FROM orders o ORDER BY o.o_orderkey DESC LIMIT 10",
        ),
        (
            "broad-hash",
            "SELECT sum(o.o_totalprice) FROM customer c JOIN orders o ON c.c_custkey=o.o_custkey WHERE o.o_orderkey>0",
        ),
        (
            "parameterized",
            "SELECT o.o_orderkey,o.o_totalprice FROM customer c JOIN orders o ON c.c_custkey=o.o_custkey WHERE c.c_custkey>=1 AND c.c_custkey<=3 ORDER BY o.o_orderkey",
        ),
    ];
    for (name, sql) in cases {
        let response = plan_sql_with_catalog(&catalog, sql).await.unwrap().response;
        persist(
            &format!("physical-{name}-candidate.json"),
            &serde_json::to_value(&response).unwrap(),
        );
        let recommendation = response.physical.as_ref().unwrap();
        match name {
            "selective-index" => {
                assert!(response.hints.iter().any(
                    |hint| hint.starts_with("IndexScan(") || hint.starts_with("IndexOnlyScan(")
                ))
            }
            "broad-hash" => {
                assert!(
                    response
                        .hints
                        .iter()
                        .any(|hint| hint.starts_with("HashJoin("))
                );
                assert!(response.hints.iter().any(|hint| hint == "SeqScan(\"o\")"));
            }
            "parameterized" => assert!(has_parameterized(&recommendation.tree)),
            "ordered-limit" => assert!(matches!(
                recommendation.tree,
                PhysicalTree::Index { covering: true, .. }
            )),
            _ => unreachable!(),
        }
        let (plan, diagnostics) = pg.json(
            "public",
            &format!("EXPLAIN (FORMAT JSON) {}", response.hinted_sql),
        );
        let mut bindings = vec![];
        fn collect(
            tree: &JoinTree,
            bindings: &mut Vec<optd_datafusion::postgres_advisor::ScanBinding>,
        ) {
            match tree {
                JoinTree::Scan { binding } => bindings.push(binding.clone()),
                JoinTree::Join { outer, inner } => {
                    collect(outer, bindings);
                    collect(inner, bindings);
                }
            }
        }
        collect(response.join_tree.as_ref().unwrap(), &mut bindings);
        bindings.sort_by_key(|binding| binding.occurrence);
        assert_methods(&recommendation.tree, &plan[0]["Plan"], &bindings);
        if name == "ordered-limit" {
            let mut node = &plan[0]["Plan"];
            while node.get("Relation Name").is_none() {
                node = &node["Plans"][0];
            }
            assert_eq!(node["Scan Direction"], "Backward");
        }
        assert_eq!(
            actual_tree(&plan[0]["Plan"]),
            expected_tree(response.join_tree.as_ref().unwrap())
        );
        let used = diagnostics
            .split("used hint:")
            .nth(1)
            .unwrap()
            .split("not used hint:")
            .next()
            .unwrap();
        for method in [
            "SeqScan(",
            "IndexScan(",
            "IndexOnlyScan(",
            "HashJoin(",
            "NestLoop(",
            "Leading(",
        ] {
            assert!(
                used.matches(method).count()
                    >= response
                        .hints
                        .iter()
                        .filter(|hint| hint.starts_with(method))
                        .count(),
                "method {method} not actually used: {diagnostics}"
            );
        }
        assert_eq!(
            results(&pg, "public", sql),
            results(&pg, "public", &response.hinted_sql)
        );
        persist(
            &format!("physical-{name}.json"),
            &json!({"response":response,"explain":plan,"diagnostics":diagnostics}),
        );
    }
}
