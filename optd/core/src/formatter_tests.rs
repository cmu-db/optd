use super::*;
use physical::{
    Cost, CostContext, CostModel, CostResult, ExecutionCost, InputEstimate, PlanCost, ScanMethod,
};
use std::cell::Cell;
use std::num::NonZeroUsize;

fn parallel_scan() -> (QueryContext, Operator) {
    let mut ctx = QueryContext::new();
    let id = ColumnData::new("id", DataType::Int64).add(&mut ctx);
    let logical = ctx.add_scan(TableRef::bare("orders"), vec![id]);
    ctx.set_root(logical);
    let scan = OperatorData::Scan(Scan {
        table: TableRef::bare("orders"),
        columns: vec![id],
        execution: Execution::Physical {
            method: ScanMethod::Sequential {
                parallel_aware: true,
            },
            parallelism: NonZeroUsize::new(3).unwrap(),
        },
    })
    .add(&mut ctx);
    let gather = OperatorData::Gather(Gather {
        input: scan,
        workers_planned: NonZeroUsize::new(2).unwrap(),
    })
    .add(&mut ctx);
    (ctx, gather)
}

#[test]
fn explicit_root_shows_workers_and_participants_without_costs() {
    let (ctx, root) = parallel_scan();
    let logical = ctx.root();
    let formatter = QueryFormatter::new(&ctx);
    let tree = formatter.format_root(root, None).unwrap();
    let text = BoxDrawingRenderer::default().render(&tree);
    assert!(text.contains("workers_planned: 2"));
    assert!(text.contains("parallelism: 1"));
    assert!(text.contains("parallelism: 3"));
    assert!(text.contains("method: Sequential"));
    assert!(text.contains("parallel_aware: true"));
    for key in ["rows:", "width:", "startup:", "total:"] {
        assert!(!text.contains(key));
    }
    assert_eq!(ctx.root(), logical);
    assert_eq!(formatter.format().title, "⊞ Scan");
    assert!(!ctx.pretty().contains("parallelism"));
}

#[cfg(feature = "serde")]
#[test]
fn physical_json_preserves_numeric_fields_and_logical_defaults() {
    let (ctx, root) = parallel_scan();
    let formatter = QueryFormatter::new(&ctx);
    let tree = serde_json::to_value(formatter.format_root(root, None).unwrap()).unwrap();
    let flat = serde_json::to_value(formatter.format_plan_root(root, None).unwrap()).unwrap();
    for gather in [&tree, &flat["nodes"][1]] {
        assert_eq!(gather["workers_planned"], 2);
        assert_eq!(gather["parallelism"], 1);
        assert!(gather.get("total").is_none());
    }
    for scan in [&tree["input"], &flat["nodes"][0]] {
        assert_eq!(scan["parallelism"], 3);
        assert_eq!(scan["method"], "Sequential");
        assert_eq!(scan["parallel_aware"], true);
        assert!(scan.get("rows").is_none());
    }
    let mut logical = serde_json::json!({
        "id": "@0", "kind": "scan", "title": "⊞ Scan", "table_name": "orders", "columns": ["id(#0)"]
    });
    assert_eq!(serde_json::to_value(formatter.format()).unwrap(), logical);
    logical["id"] = 0.into();
    assert_eq!(
        serde_json::to_value(formatter.format_plan()).unwrap(),
        serde_json::json!({"nodes": [logical]})
    );
}

struct CountingModel(Cell<usize>);

impl CostModel for CountingModel {
    fn cost(
        &self,
        _: &OperatorData,
        inputs: &[InputEstimate<'_>],
        _: &CardinalityProfile,
        _: &CostContext<'_>,
    ) -> CostResult<ExecutionCost> {
        self.0.set(self.0.get() + 1);
        let total = 2.751 + inputs.iter().map(|i| i.cost.first.total).sum::<f64>();
        Ok(ExecutionCost {
            first: Cost {
                startup: 0.501,
                total,
            },
            rescan: Cost {
                startup: 0.249,
                total: total - 1.0,
            },
        })
    }
}

fn costed_scan() -> (PlannedQuery, PlanCost, CountingModel) {
    let (ctx, root) = parallel_scan();
    let catalog = test_catalog(&ctx);
    let plan = PlannedQuery::new(ctx, catalog);
    let model = CountingModel(Cell::new(0));
    let costs = model.cost_plan(&plan, root).unwrap();
    assert_eq!(model.0.get(), 2);
    (plan, costs, model)
}

#[test]
fn render_existing_estimates_twice_without_recosting() {
    let (plan, costs, model) = costed_scan();
    let root = costs.root();
    let formatter = QueryFormatter::new(&plan.query);
    let verbose = QueryFormatter::with_config_and_analyses(
        &plan.query,
        QueryFormatConfig::new().with_rescan_costs(),
        plan.analyze(),
    );
    let render = |fmt: &QueryFormatter<'_>, prices| {
        BoxDrawingRenderer::default().render(&fmt.format_root(root, prices).unwrap())
    };
    for _ in 0..2 {
        let text = render(&formatter, Some(&costs));
        for key in ["startup: 0.50 ", "width: 8 ", "rows:"] {
            assert_eq!(text.matches(key).count(), 2);
        }
        assert!(text.contains("rows: 333.33 "));
        assert!(text.contains("total: 5.50 "));
        assert!(text.contains("total: 2.75 "));
        assert!(!text.contains("rescan"));
        let text = render(&verbose, Some(&costs));
        assert!(text.contains("rescan_startup: 0.25 "));
        assert!(text.contains("rescan_total: 4.50 "));
        assert!(text.contains("rescan_total: 1.75 "));
        assert!(!render(&verbose, None).contains("total"));
        let flat = verbose.format_plan_root(root, Some(&costs)).unwrap();
        assert_eq!(flat.nodes.len(), 2);
        assert_eq!(model.0.get(), 2);
    }
}

#[test]
fn delivered_properties_are_opt_in_and_independent_of_costs() {
    use physical::properties::PhysicalPropertiesAnalysis;
    let (plan, costs, model) = costed_scan();
    let root = costs.root();
    let plain = QueryFormatter::new(&plan.query)
        .format_root(root, Some(&costs))
        .unwrap();
    let key = PhysicalPropertiesAnalysis::DISPLAY_KEY;
    assert!(!plain.metadata.contains_key(key));
    let formatter = QueryFormatter::with_config_and_analyses(
        &plan.query,
        QueryFormatConfig::new()
            .with_rescan_costs()
            .with_analysis::<PhysicalPropertiesAnalysis>(),
        plan.analyze(),
    );
    for estimates in [None, Some(&costs)] {
        let tree = formatter.format_root(root, estimates).unwrap();
        let text = BoxDrawingRenderer::default().render(&tree);
        assert!(text.contains("delivery: Complete"));
        assert!(text.contains("delivery: Partial"));
        assert_eq!(text.contains("rescan_total:"), estimates.is_some());
        #[cfg(feature = "serde")]
        {
            let flat =
                serde_json::to_value(formatter.format_plan_root(root, estimates).unwrap()).unwrap();
            let visual =
                serde_json::to_value(OptimizerVisualizerNode::from_display_node(&tree)).unwrap();
            let json = serde_json::to_value(tree).unwrap();
            assert_eq!(visual["children"][0][key], json["input"][key]);
            assert_eq!(visual[key], json[key]);
            assert_eq!(flat["nodes"][0][key], json["input"][key]);
            assert_eq!(flat["nodes"][1][key], json[key]);
        }
    }
    assert!(
        matches!(&formatter.format().metadata[key], DisplayValue::Atom(v) if v == "unavailable")
    );
    assert_eq!(model.0.get(), 2);
}

#[test]
fn both_renderers_reject_invalid_roots_mismatched_costs_and_missing_children() {
    let (plan, costs, _) = costed_scan();
    let root = costs.root();
    let scan = root.get(&plan.query).inputs()[0];
    let incomplete = PlanCost::from_estimates(root, [(root, *costs.get(root).unwrap())]).unwrap();
    let formatter = QueryFormatter::new(&plan.query);
    let missing = Operator(plan.query.operator_count());
    for (requested, estimates, expected) in [
        (missing, None, QueryFormatError::InvalidRoot(missing)),
        (
            scan,
            Some(&costs),
            QueryFormatError::RootMismatch {
                requested: scan,
                costed: root,
            },
        ),
        (
            root,
            Some(&incomplete),
            QueryFormatError::MissingEstimate(scan),
        ),
    ] {
        assert_eq!(
            formatter.format_root(requested, estimates).unwrap_err(),
            expected
        );
        assert_eq!(
            formatter
                .format_plan_root(requested, estimates)
                .unwrap_err(),
            expected
        );
    }
}

fn values(ctx: &mut QueryContext, exprs: impl IntoIterator<Item = ExprData>) -> Operator {
    let column = ColumnData::new("v", DataType::Int64).add(ctx);
    OperatorData::ConstScan(ConstScan {
        execution: Execution::Physical {
            method: (),
            parallelism: NonZeroUsize::MIN,
        },
        columns: vec![column],
        rows: exprs.into_iter().map(|e| vec![e.add(ctx)]).collect(),
    })
    .add(ctx)
}

#[cfg(feature = "serde")]
#[test]
fn physical_json_keeps_both_sibling_scalar_subqueries() {
    let mut ctx = QueryContext::new();
    let first = values(&mut ctx, [ExprData::Literal(ScalarValue::Int64(1))]);
    let second = values(&mut ctx, [ExprData::Literal(ScalarValue::Int64(2))]);
    let root = values(
        &mut ctx,
        [
            ExprData::ScalarSubquery { subquery: first },
            ExprData::ScalarSubquery { subquery: second },
        ],
    );
    let catalog = test_catalog(&ctx);
    let plan = PlannedQuery::new(ctx, catalog);
    let model = CountingModel(Cell::new(0));
    let costs = PlanCost::from_estimates(
        root,
        [root, first, second].map(|op| (op, *model.cost_plan(&plan, op).unwrap().get(op).unwrap())),
    )
    .unwrap();
    let formatter = QueryFormatter::new(&plan.query);
    let tree = serde_json::to_value(formatter.format_root(root, Some(&costs)).unwrap()).unwrap();
    let flat =
        serde_json::to_value(formatter.format_plan_root(root, Some(&costs)).unwrap()).unwrap();
    for (name, op) in [("scalar subquery", first), ("scalar subquery 2", second)] {
        assert_eq!(tree[name]["id"], op.to_string());
        assert_eq!(tree[name]["total"], 2.751);
        assert_eq!(flat["nodes"][2][name], op.0);
    }
}

#[test]
fn both_renderers_require_estimates_inside_nested_scalar_subqueries() {
    let mut ctx = QueryContext::new();
    let leaf = values(&mut ctx, [ExprData::Literal(ScalarValue::Int64(1))]);
    let inner = values(&mut ctx, [ExprData::ScalarSubquery { subquery: leaf }]);
    let root = values(&mut ctx, [ExprData::ScalarSubquery { subquery: inner }]);
    let catalog = test_catalog(&ctx);
    let plan = PlannedQuery::new(ctx, catalog);
    let model = CountingModel(Cell::new(0));
    let estimates = [root, inner, leaf].map(|op| {
        let costs = model.cost_plan(&plan, op).unwrap();
        (op, *costs.get(op).unwrap())
    });
    let incomplete = PlanCost::from_estimates(root, estimates.into_iter().take(2)).unwrap();
    let formatter = QueryFormatter::new(&plan.query);
    let expected = QueryFormatError::MissingEstimate(leaf);
    assert_eq!(
        formatter.format_root(root, Some(&incomplete)).unwrap_err(),
        expected
    );
    assert_eq!(
        formatter
            .format_plan_root(root, Some(&incomplete))
            .unwrap_err(),
        expected
    );

    let costs = PlanCost::from_estimates(root, estimates).unwrap();
    let tree = formatter.format_root(root, Some(&costs)).unwrap();
    let flat = formatter.format_plan_root(root, Some(&costs)).unwrap();
    let text = BoxDrawingRenderer::default().render(&tree);
    assert_eq!(text.matches("literal_rows: 1").count(), 3);
    assert_eq!(text.matches("total: 2.75").count(), 3);
    assert_eq!(flat.nodes.len(), 3);
    #[cfg(feature = "serde")]
    {
        let tree = serde_json::to_value(tree).unwrap();
        let flat = serde_json::to_value(flat).unwrap();
        let nested = &tree["scalar subquery"]["scalar subquery"];
        assert_eq!(nested["rows"], 1.0);
        assert_eq!(nested["literal_rows"], 1);
        assert_eq!(flat["nodes"][1]["scalar subquery"], flat["nodes"][0]["id"]);
        assert_eq!(flat["nodes"][0]["total"], 2.751);
    }
}

#[test]
#[cfg(feature = "serde")]
fn costs_are_numeric_and_match_each_node_in_every_renderer() {
    let (plan, costs, model) = costed_scan();
    let root = costs.root();
    let scan = root.get(&plan.query).inputs()[0];
    let formatter = QueryFormatter::with_config_and_analyses(
        &plan.query,
        QueryFormatConfig::new().with_rescan_costs(),
        plan.analyze(),
    );
    let tree = formatter.format_root(root, Some(&costs)).unwrap();
    let visual = serde_json::to_value(OptimizerVisualizerNode::from_display_node(&tree)).unwrap();
    let flat =
        serde_json::to_value(formatter.format_plan_root(root, Some(&costs)).unwrap()).unwrap();
    let tree = serde_json::to_value(tree).unwrap();
    for (op, nodes) in [
        (root, [&tree, &flat["nodes"][1], &visual]),
        (
            scan,
            [&tree["input"], &flat["nodes"][0], &visual["children"][0]],
        ),
    ] {
        let estimate = costs.get(op).unwrap();
        for node in nodes {
            assert_eq!(node["rows"], estimate.rows);
            assert_eq!(node["width"], estimate.width);
            assert_eq!(node["startup"], estimate.cost.first.startup);
            assert_eq!(node["total"], estimate.cost.first.total);
            assert_eq!(node["rescan_startup"], estimate.cost.rescan.startup);
            assert_eq!(node["rescan_total"], estimate.cost.rescan.total);
        }
    }
    assert_eq!(model.0.get(), 2);
}
