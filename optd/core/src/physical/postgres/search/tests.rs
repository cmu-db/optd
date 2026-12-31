mod bidirectional;
mod hash_reversal;
mod hash_skew;
mod parameterized;
mod projection_parity;
mod shared_build;

use super::*;
use crate::physical::IndexBound;
use crate::physical::postgres::{PgRelationStats, PgUniqueBTree};
use crate::{
    AggregateExpr, AggregateFunction, Aggregation, BinaryOp, Catalog, Column, ColumnData, Expr,
    Limit, Map, MemoryCatalog, NaryOp, OptimizerContext, Output, PassManager, PassResult,
    Projection, Rename, ScalarValue, Selection, TableRef, TableStatistics,
};
use arrow_schema::{DataType, Field, Schema};
use std::sync::Arc;

pub(super) fn items(rows: usize) -> (OptimizerContext, Operator, Column, PgPlanningMetadata) {
    let table = TableRef::bare("items");
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("payload", DataType::FixedSizeBinary(65536), false),
    ]);
    catalog
        .create_table(table.clone(), Arc::new(schema), None)
        .unwrap();
    catalog
        .set_table_statistics(
            table.clone(),
            TableStatistics {
                row_count: Some(rows),
                size_bytes: None,
                column_statistics: Default::default(),
                constraints: Default::default(),
            },
        )
        .unwrap();
    let mut query = QueryContext::new();
    let id = ColumnData::new("id", DataType::Int32).add(&mut query);
    let scan = query.add_scan(table.clone(), vec![id]);
    query.set_root(scan);
    let mut metadata = PgPlanningMetadata::default();
    metadata.relations.insert(
        table,
        PgRelationStats {
            rows: rows as f64,
            pages: 1_298.0,
        },
    );
    (OptimizerContext::new(query, catalog), scan, id, metadata)
}

fn run(
    ctx: &mut OptimizerContext,
    pg: &PgPlanningMetadata,
    required: RequiredProperties,
) -> OptimizeResult<PhysicalDecision> {
    run_with_policy(ctx, pg, required, false)
}

fn run_with_policy(
    ctx: &mut OptimizerContext,
    pg: &PgPlanningMetadata,
    required: RequiredProperties,
    estimate: bool,
) -> OptimizeResult<PhysicalDecision> {
    let planner = PostgresPhysicalPlanning {
        metadata: pg.clone(),
        required,
    };
    if estimate {
        run_planner(ctx, pg, planner.with_estimated_heights(), true)
    } else {
        run_planner(ctx, pg, planner, false)
    }
}

fn run_with_options(
    ctx: &mut OptimizerContext,
    pg: &PgPlanningMetadata,
    required: RequiredProperties,
    options: SearchOptions,
) -> OptimizeResult<PhysicalDecision> {
    let estimate = options.estimated_heights;
    let planner = PostgresPhysicalPlanning {
        metadata: pg.clone(),
        required,
    };
    run_planner(ctx, pg, planner.with_options(options), estimate)
}

fn run_planner(
    ctx: &mut OptimizerContext,
    pg: &PgPlanningMetadata,
    planner: impl PhysicalPlanner + 'static,
    estimate: bool,
) -> OptimizeResult<PhysicalDecision> {
    run_planner_with_widths(ctx, pg, planner, estimate, None)
}

fn run_planner_with_widths(
    ctx: &mut OptimizerContext,
    pg: &PgPlanningMetadata,
    planner: impl PhysicalPlanner + 'static,
    estimate: bool,
    widths: Option<&HashColumnWidths>,
) -> OptimizeResult<PhysicalDecision> {
    let logical = ctx.query.root().unwrap();
    let mut manager = PassManager::new();
    manager.add_physical_planner(planner);
    let trace = manager.run_with_trace(ctx)?;
    let result = ctx.take_physical_planning().unwrap();
    assert_eq!(result.logical_root, logical);
    assert!(logical.get(&ctx.query).is_logical());
    assert_eq!(ctx.rewrites.resolve(logical), logical);
    match &result.decision {
        PhysicalDecision::Selected { cost, .. } => {
            assert_eq!(trace.len(), 2);
            assert_eq!(trace[0].profile.result, Some(PassResult::Changed));
            assert_eq!(trace[1].profile.result, Some(PassResult::Unchanged));
            assert_eq!(ctx.query.root(), Some(cost.root()));
            assert!(trace.iter().all(|t| t.query.root() == Some(cost.root())));
        }
        PhysicalDecision::SelectedJoinSubtree { .. } => {
            assert_eq!(trace.len(), 1);
            assert_eq!(trace[0].profile.result, Some(PassResult::Unchanged));
            assert_eq!(trace[0].query.root(), Some(logical));
            assert_eq!(ctx.query.root(), Some(logical));
        }
        PhysicalDecision::Skipped(_) => {
            assert_eq!(trace.len(), 1);
            assert_eq!(ctx.query.root(), Some(logical));
        }
    }
    if let PhysicalDecision::Selected { cost, .. }
    | PhysicalDecision::SelectedJoinSubtree { cost, .. } = &result.decision
    {
        let plan = crate::PlannedQuery::new(ctx.query.clone(), Arc::clone(ctx.analyses.catalog()));
        let mut model = PostgresCostModel::new(pg).unwrap();
        if estimate {
            model = model.with_estimated_heights();
        }
        if let Some(widths) = widths {
            model = model.with_column_widths(widths);
        }
        let recost = model.cost_plan(&plan, cost.root()).unwrap();
        assert_eq!(cost, &recost);
    }
    Ok(result.decision)
}

fn select(
    ctx: &mut OptimizerContext,
    pg: &PgPlanningMetadata,
    required: RequiredProperties,
) -> (PlanCost, usize) {
    select_with_policy(ctx, pg, required, false)
}

fn select_with_policy(
    ctx: &mut OptimizerContext,
    pg: &PgPlanningMetadata,
    required: RequiredProperties,
    estimate: bool,
) -> (PlanCost, usize) {
    let decision = run_with_policy(ctx, pg, required, estimate).unwrap();
    let PhysicalDecision::Selected { cost, comparisons } = decision else {
        panic!("expected a winner, got {decision:?}")
    };
    (cost, comparisons)
}

#[test]
fn serial_scan_prices_one_node() {
    let (mut ctx, _, _, pg) = items(100);
    let (cost, comparisons) = select(&mut ctx, &pg, RequiredProperties::default());
    assert_eq!(comparisons, 1);
    assert_eq!(cost.nodes().len(), 1);
    assert_eq!(cost.get(cost.root()).unwrap().cost.first.total, 1299.0);
    assert_eq!(RequiredProperties::default().comparison_budget, 2_000_000);
}

pub(super) fn filter(query: &mut QueryContext, input: Operator, predicate: Expr) -> Operator {
    OperatorData::Selection(Selection {
        execution: Execution::Logical,
        input,
        predicate,
    })
    .add(query)
}

pub(super) fn eq(q: &mut QueryContext, left: Column, right: Column) -> Expr {
    ExprData::Binary {
        op: BinaryOp::Eq,
        left: ExprData::ColumnRef(left).add(q),
        right: ExprData::ColumnRef(right).add(q),
    }
    .add(q)
}

pub(super) fn equality(query: &mut QueryContext, id: Column, literal: ScalarValue) -> Expr {
    ExprData::Binary {
        op: BinaryOp::Eq,
        left: ExprData::Literal(literal).add(query),
        right: ExprData::ColumnRef(id).add(query),
    }
    .add(query)
}

fn alias(query: &mut QueryContext, input: Operator, id: Column, name: &str) -> (Operator, Column) {
    let renamed = ColumnData::new("id", DataType::Int32).add(query);
    let op = OperatorData::Rename(Rename {
        execution: Execution::Logical,
        alias: name.into(),
        defs: vec![(renamed, id)],
        input,
    })
    .add(query);
    (op, renamed)
}

fn workers(count: usize) -> RequiredProperties {
    RequiredProperties {
        workers_planned: NonZeroUsize::new(count),
        ..Default::default()
    }
}

#[test]
fn worker_request_competes_with_serial_and_obeys_settings() {
    let (mut ctx, scan, _, mut pg) = items(240_000);
    let (serial, comparisons) = select(&mut ctx, &pg, workers(2));
    assert_eq!(comparisons, 3);
    assert!(matches!(
        serial.root().get(&ctx.query),
        OperatorData::Scan(_)
    ));
    pg.parallel_tuple_cost = 0.0;
    pg.parallel_setup_cost = 0.0;
    for (limit, leader, comparisons, degree) in [
        (2, true, 3, Some(3)),
        (2, false, 3, Some(2)),
        (1, false, 3, None),
        (0, true, 1, None),
    ] {
        ctx.query.set_root(scan);
        pg.max_parallel_workers_per_gather = limit;
        pg.parallel_leader_participation = leader;
        let (cost, priced) = select(&mut ctx, &pg, workers(usize::MAX));
        assert_eq!(priced, comparisons);
        match cost.root().get(&ctx.query) {
            OperatorData::Gather(gather) => {
                assert_eq!(gather.workers_planned.get(), limit);
                assert_eq!(
                    gather
                        .input
                        .get(&ctx.query)
                        .parallelism()
                        .map(NonZeroUsize::get),
                    degree
                );
            }
            OperatorData::Scan(_) => assert_eq!(degree, None),
            _ => panic!("unexpected scan winner"),
        }
    }
}

#[test]
fn aliased_filter_and_column_map_run_below_gather() {
    let (mut ctx, scan, id, pg) = items(240_000);
    let q = &mut ctx.query;
    let (input, renamed) = alias(q, scan, id, "a");
    let predicate = equality(q, renamed, ScalarValue::Int32(42));
    let input = filter(q, input, predicate);
    let mapped = ColumnData::new("key", DataType::Int32).add(q);
    let reference = ExprData::ColumnRef(renamed).add(q);
    let input = OperatorData::Map(Map {
        execution: Execution::Logical,
        input,
        computations: vec![(mapped, reference)],
    })
    .add(q);
    let input = OperatorData::Projection(Projection {
        execution: Execution::Logical,
        input,
        columns: vec![mapped],
    })
    .add(q);
    let logical = OperatorData::Output(Output {
        execution: Execution::Logical,
        input,
    })
    .add(q);
    q.set_root(logical);
    let (cost, comparisons) = select(&mut ctx, &pg, workers(2));
    assert_eq!(comparisons, 13);
    let q = &ctx.query;
    let OperatorData::Output(output) = cost.root().get(q) else {
        panic!()
    };
    let OperatorData::Gather(gather) = output.input.get(q) else {
        panic!()
    };
    let OperatorData::Projection(project) = gather.input.get(q) else {
        panic!()
    };
    assert_eq!(project.columns, [mapped]);
    let OperatorData::Map(map) = project.input.get(q) else {
        panic!()
    };
    assert_eq!(map.computations, [(mapped, reference)]);
    let OperatorData::Selection(selection) = map.input.get(q) else {
        panic!()
    };
    assert_eq!(selection.predicate, predicate);
    let OperatorData::Rename(rename) = selection.input.get(q) else {
        panic!()
    };
    assert_eq!(rename.defs, [(renamed, id)]);
    assert_eq!(rename.alias, "a");
}

#[test]
fn plain_aggregate_consumes_complete_input() {
    let (mut ctx, input, id, mut pg) = items(240_000);
    pg.parallel_tuple_cost = 0.0;
    let q = &mut ctx.query;
    let arg = ExprData::ColumnRef(id).add(q);
    let call = |func| AggregateExpr::Func {
        func,
        arg,
        distinct: false,
    };
    let aggregates = vec![
        (
            ColumnData::new("min", DataType::Int32).add(q),
            call(AggregateFunction::Min),
        ),
        (
            ColumnData::new("count", DataType::Int64).add(q),
            AggregateExpr::CountStar,
        ),
        (
            ColumnData::new("sum", DataType::Int64).add(q),
            call(AggregateFunction::Sum),
        ),
    ];
    let root = OperatorData::Aggregation(Aggregation {
        execution: Execution::Logical,
        input,
        keys: vec![],
        aggregates: aggregates.clone(),
    })
    .add(q);
    q.set_root(root);
    let (cost, _) = select(&mut ctx, &pg, workers(2));
    let OperatorData::Aggregation(agg) = cost.root().get(&ctx.query) else {
        panic!()
    };
    assert_eq!(agg.aggregates, aggregates);
    assert!(matches!(agg.input.get(&ctx.query), OperatorData::Gather(_)));
    assert_eq!(
        agg.execution,
        Execution::Physical {
            method: AggregateMethod {
                strategy: AggregateStrategy::Plain,
                stage: AggregateStage::Single
            },
            parallelism: NonZeroUsize::MIN,
        }
    );
    assert_eq!(cost.get(cost.root()).unwrap().rows, 1.0);
}

pub(super) fn joined(
    query: &mut QueryContext,
    outer: Operator,
    inner: Operator,
    on: Expr,
) -> Operator {
    OperatorData::Join(Join {
        execution: Execution::Logical,
        join_type: JoinType::Inner,
        outer,
        inner,
        on,
    })
    .add(query)
}

#[test]
fn join_subtree_keeps_the_sql_root_and_shares_the_comparison_budget() {
    let (mut ctx, scan, id, pg) = items(100);
    let q = &mut ctx.query;
    let (outer, left) = alias(q, scan, id, "a");
    let (inner, right) = alias(q, scan, id, "b");
    let left = ExprData::ColumnRef(left).add(q);
    let right = ExprData::ColumnRef(right).add(q);
    let on = ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    }
    .add(q);
    let join = joined(q, outer, inner, on);
    q.set_root(join);
    let (_, join_comparisons) = select(&mut ctx, &pg, RequiredProperties::default());

    let q = &mut ctx.query;
    let column = ColumnData::new("constant", DataType::Int32).add(q);
    let literal = ExprData::Literal(ScalarValue::Int32(1)).add(q);
    let map = OperatorData::Map(Map {
        execution: Execution::Logical,
        computations: vec![(column, literal)],
        input: join,
    })
    .add(q);

    let mut plan = |logical_root, limit| {
        ctx.query.set_root(logical_root);
        let mut manager = PassManager::new();
        manager.add_physical_planner(
            PostgresPhysicalPlanning {
                metadata: pg.clone(),
                required: RequiredProperties {
                    comparison_budget: limit,
                    ..Default::default()
                },
            }
            .with_join_subtree_fallback(),
        );
        let trace = manager.run_with_trace(&mut ctx).unwrap();
        assert_eq!(ctx.query.root(), Some(logical_root));
        assert!(
            trace
                .iter()
                .all(|step| step.query.root() == Some(logical_root))
        );
        ctx.take_physical_planning().unwrap().decision
    };
    let limit = 2 * join_comparisons + 1;
    assert!(
        matches!(plan(map, limit - 1), PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted { limit: n }) if n == limit - 1)
    );
    let PhysicalDecision::SelectedJoinSubtree {
        cost, comparisons, ..
    } = plan(map, limit)
    else {
        panic!("expected a join-subtree winner");
    };
    assert_eq!(comparisons, limit);
    assert!(
        matches!(cost.root().get(&ctx.query), OperatorData::Join(join) if matches!(join.execution, Execution::Physical { .. }))
    );
}

#[test]
fn reversed_self_join_tracks_projected_occurrences_and_residuals() {
    for rows in [1, 4096] {
        let (mut ctx, scan, id, pg) = items(rows);
        let q = &mut ctx.query;
        let (outer, left) = alias(q, scan, id, "a");
        let (inner, right) = alias(q, scan, id, "b");
        let inner = OperatorData::Projection(Projection {
            execution: Execution::Logical,
            columns: vec![right],
            input: inner,
        })
        .add(q);
        let outer_key = ExprData::ColumnRef(left).add(q);
        let inner_key = ExprData::ColumnRef(right).add(q);
        let key = ExprData::Binary {
            op: BinaryOp::Eq,
            left: inner_key,
            right: outer_key,
        }
        .add(q);
        let residual = ExprData::Binary {
            op: BinaryOp::GtEq,
            left: outer_key,
            right: inner_key,
        }
        .add(q);
        let on = ExprData::Nary {
            op: NaryOp::And,
            exprs: vec![residual, key],
        }
        .add(q);
        let root = joined(q, outer, inner, on);
        q.set_root(root);
        let (cost, comparisons) = select(&mut ctx, &pg, RequiredProperties::default());
        assert_eq!(comparisons, 10);
        let q = &ctx.query;
        let OperatorData::Join(join) = cost.root().get(q) else {
            panic!()
        };
        assert_eq!(join.on, on);
        let OperatorData::Rename(a) = join.outer.get(q) else {
            panic!()
        };
        let OperatorData::Projection(p) = join.inner.get(q) else {
            panic!()
        };
        let OperatorData::Rename(b) = p.input.get(q) else {
            panic!()
        };
        assert_eq!(a.defs, [(left, id)]);
        assert_eq!(b.defs, [(right, id)]);
        let method = if rows == 1 {
            JoinMethod::NestedLoop
        } else {
            JoinMethod::Hash {
                keys: vec![(outer_key, inner_key)],
                build: HashBuild::Private,
            }
        };
        assert_eq!(
            join.execution,
            Execution::Physical {
                method,
                parallelism: NonZeroUsize::MIN
            }
        );
    }
}

pub(super) fn add_index(pg: &mut PgPlanningMetadata, height: Option<u32>) {
    let index = PgUniqueBTree {
        column: "id".into(),
        pages: 16.0,
        rows: 1024.0,
        tree_height: height,
    };
    pg.unique_btrees.insert(
        TableRef::bare("items"),
        [("items_pkey".into(), index)].into(),
    );
}

#[test]
fn estimated_literal_probe_matches_measured_cost_without_changing_the_catalog() {
    let (mut ctx, scan, id, mut pg) = items(1024);
    let predicate = equality(&mut ctx.query, id, ScalarValue::Int32(42));
    let root = filter(&mut ctx.query, scan, predicate);
    ctx.query.set_root(root);
    add_index(&mut pg, Some(1));
    let (measured, _) = select(&mut ctx, &pg, RequiredProperties::default());
    ctx.query.set_root(root);
    add_index(&mut pg, None);
    let (estimated, comparisons) =
        select_with_policy(&mut ctx, &pg, RequiredProperties::default(), true);
    assert_eq!(comparisons, 4);
    assert_eq!(
        measured.get(measured.root()).unwrap().cost,
        estimated.get(estimated.root()).unwrap().cost
    );
    assert_eq!(
        pg.unique_btrees[&TableRef::bare("items")]["items_pkey"].tree_height,
        None
    );
}

#[test]
fn literal_probe_does_not_cross_rename() {
    let (mut ctx, scan, id, mut pg) = items(1024);
    add_index(&mut pg, Some(1));
    let (input, renamed) = alias(&mut ctx.query, scan, id, "a");
    let predicate = equality(&mut ctx.query, renamed, ScalarValue::Int32(42));
    let logical = filter(&mut ctx.query, input, predicate);
    ctx.query.set_root(logical);

    let (cost, comparisons) = select(&mut ctx, &pg, RequiredProperties::default());
    assert_eq!(comparisons, 3);
    let OperatorData::Selection(selection) = cost.root().get(&ctx.query) else {
        panic!()
    };
    assert_eq!(selection.predicate, predicate);
    assert!(matches!(
        selection.input.get(&ctx.query),
        OperatorData::Rename(_)
    ));
}

#[test]
fn literal_probe_retains_residual_and_competes_on_cost() {
    let (mut ctx, scan, id, mut pg) = items(1024);
    add_index(&mut pg, Some(1));
    let q = &mut ctx.query;
    let bound = equality(q, id, ScalarValue::Int32(42));
    let residual = ExprData::Binary {
        op: BinaryOp::Gt,
        left: ExprData::ColumnRef(id).add(q),
        right: ExprData::Literal(ScalarValue::Int32(0)).add(q),
    }
    .add(q);
    let predicate = ExprData::Nary {
        op: NaryOp::And,
        exprs: vec![residual, bound],
    }
    .add(q);
    let root = filter(q, scan, predicate);
    q.set_root(root);
    let (cost, count) = select(&mut ctx, &pg, RequiredProperties::default());
    assert_eq!(count, 4);
    let OperatorData::Selection(s) = cost.root().get(&ctx.query) else {
        panic!()
    };
    assert_eq!(s.predicate, predicate);
    let OperatorData::Scan(Scan {
        execution:
            Execution::Physical {
                method: ScanMethod::BTree(path),
                ..
            },
        ..
    }) = s.input.get(&ctx.query)
    else {
        panic!()
    };
    assert_eq!(path.index.name, "items_pkey");
    assert_eq!(
        path.bounds,
        [IndexBound {
            key: 0,
            predicate: bound,
            recheck: false
        }]
    );
    assert!(!path.index_only);
    let estimate = cost.get(cost.root()).unwrap();
    assert_eq!(estimate.rows, 1.0);
    assert_eq!(
        estimate.cost.first.total,
        cost.get(s.input).unwrap().cost.first.total + pg.cpu_operator_cost
    );
    ctx.query.set_root(root);
    pg.random_page_cost = 1000.0;
    let (cost, count) = select(&mut ctx, &pg, RequiredProperties::default());
    assert_eq!(count, 4);
    assert_sequential(&ctx.query, cost.root());
}

fn assert_sequential(query: &QueryContext, root: Operator) {
    let OperatorData::Selection(s) = root.get(query) else {
        panic!()
    };
    assert_serial_scan(query, s.input);
}

fn assert_serial_scan(query: &QueryContext, input: Operator) {
    assert!(matches!(
        input.get(query),
        OperatorData::Scan(Scan {
            execution: Execution::Physical {
                method: ScanMethod::Sequential {
                    parallel_aware: false
                },
                ..
            },
            ..
        })
    ));
}

#[test]
fn unknown_height_null_type_mismatch_and_disjunction_cannot_bound_a_scan() {
    for (value, height, or) in [
        (ScalarValue::Int32(42), None, false),
        (ScalarValue::Null(DataType::Int32), Some(1), false),
        (ScalarValue::Int64(42), Some(1), false),
        (ScalarValue::Int32(42), Some(1), true),
    ] {
        let (mut ctx, scan, id, mut pg) = items(1024);
        add_index(&mut pg, height);
        let q = &mut ctx.query;
        let mut predicate = equality(q, id, value);
        if or {
            let other = equality(q, id, ScalarValue::Int32(43));
            predicate = ExprData::Nary {
                op: NaryOp::Or,
                exprs: vec![predicate, other],
            }
            .add(q);
        }
        let root = filter(q, scan, predicate);
        q.set_root(root);
        let (cost, count) = select(&mut ctx, &pg, RequiredProperties::default());
        assert_eq!(count, 2);
        assert_sequential(&ctx.query, cost.root());
    }
}

fn empty_lookup(heap_pages: f64, pages: f64, rows: f64) -> (OptimizerContext, PgPlanningMetadata) {
    let (mut ctx, scan, id, mut pg) = items(0);
    let predicate = equality(&mut ctx.query, id, ScalarValue::Int32(1));
    let root = filter(&mut ctx.query, scan, predicate);
    ctx.query.set_root(root);
    let table = TableRef::bare("items");
    pg.relations.get_mut(&table).unwrap().pages = heap_pages;
    let index = PgUniqueBTree {
        column: "id".into(),
        pages,
        rows,
        tree_height: Some(0),
    };
    pg.unique_btrees
        .insert(table, [("items_pkey".into(), index)].into());
    (ctx, pg)
}

fn check_unpriceable_probe(heap_pages: f64, index_pages: f64, index_rows: f64) {
    let (mut ctx, pg) = empty_lookup(heap_pages, index_pages, index_rows);
    let (cost, count) = select(&mut ctx, &pg, RequiredProperties::default());
    assert_eq!(count, 2);
    assert_sequential(&ctx.query, cost.root());
}

#[test]
fn empty_heap_keeps_sequential_scan_with_known_index_height() {
    check_unpriceable_probe(0.0, 1.0, 0.0);
    check_unpriceable_probe(0.0, 1.0, 1.0);
    check_unpriceable_probe(0.5, 1.0, 1.0);
}

#[test]
fn insufficient_index_pages_keep_sequential_scan() {
    check_unpriceable_probe(1.0, 0.0, 1.0);
    check_unpriceable_probe(1.0, 0.5, 1.0);
}

#[test]
fn insufficient_index_rows_keep_sequential_scan() {
    check_unpriceable_probe(1.0, 1.0, 0.0);
    check_unpriceable_probe(1.0, 1.0, 0.5);
}

#[test]
fn invalid_index_sizes_still_fail_on_an_empty_heap() {
    for rows in [-1.0, f64::NAN, f64::INFINITY] {
        let (mut ctx, pg) = empty_lookup(0.0, 1.0, rows);
        let root = ctx.query.root().unwrap();
        assert!(matches!(
            run(&mut ctx, &pg, RequiredProperties::default()),
            Err(OptimizeError::PassError {
                pass: "PostgresPhysicalPlanning",
                ..
            })
        ));
        assert_eq!(ctx.query.root(), Some(root));
        assert!(ctx.physical_planning().is_none());
    }
}

#[test]
fn repeated_literal_probes_require_sufficient_heap_pages() {
    let (mut ctx, outer, left, mut pg) = items(1024);
    add_index(&mut pg, Some(1));
    // A wide build exceeds the hash memory budget, so replay cost decides the loop's inner.
    pg.work_mem_bytes = 65536;
    pg.hash_mem_multiplier = 1.0;
    let q = &mut ctx.query;
    let right = ColumnData::new("id", DataType::Int32).add(q);
    let payload = ColumnData::new("payload", DataType::FixedSizeBinary(65536)).add(q);
    let scan = q.add_scan(TableRef::bare("items"), vec![right, payload]);
    let predicate = equality(q, right, ScalarValue::Int32(42));
    let inner = filter(q, scan, predicate);
    let on = ExprData::Binary {
        op: BinaryOp::Eq,
        left: ExprData::ColumnRef(left).add(q),
        right: ExprData::ColumnRef(right).add(q),
    }
    .add(q);
    let root = joined(q, outer, inner, on);
    // With cache metadata the loop can also price the join probe, its filter and the join.
    for (pages, comparisons) in [(None, 10), (Some(1.0), 10), (Some(2596.0), 16)] {
        ctx.query.set_root(root);
        pg.total_table_pages = pages;
        let (cost, count) = select(&mut ctx, &pg, RequiredProperties::default());
        assert_eq!(count, comparisons);
        let OperatorData::Join(join) = cost.root().get(&ctx.query) else {
            panic!()
        };
        assert!(matches!(
            join.execution,
            Execution::Physical {
                method: JoinMethod::NestedLoop,
                ..
            }
        ));
        if pages == Some(2596.0) {
            let OperatorData::Selection(s) = join.inner.get(&ctx.query) else {
                panic!()
            };
            assert!(cost.get(s.input).unwrap().cost.first.total < 8.0);
        } else {
            assert_sequential(&ctx.query, join.inner);
        }
    }
}

#[test]
fn exact_budget_succeeds_and_one_short_never_publishes_a_partial_winner() {
    let (mut ctx, scan, id, mut pg) = items(1024);
    add_index(&mut pg, Some(0));
    let indexes = pg.unique_btrees.get_mut(&TableRef::bare("items")).unwrap();
    indexes.insert("another_key".into(), indexes["items_pkey"].clone());
    let predicate = equality(&mut ctx.query, id, ScalarValue::Int32(42));
    let logical = filter(&mut ctx.query, scan, predicate);
    let mut previous = None;
    for limit in [0, 5, 6, usize::MAX] {
        ctx.query.set_root(logical);
        let required = RequiredProperties {
            comparison_budget: limit,
            ..Default::default()
        };
        if limit < 6 {
            assert_eq!(
                run(&mut ctx, &pg, required).unwrap(),
                PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted { limit })
            );
        } else {
            let (cost, count) = select(&mut ctx, &pg, required);
            assert_eq!(count, 6);
            let OperatorData::Selection(s) = cost.root().get(&ctx.query) else {
                panic!()
            };
            let OperatorData::Scan(scan) = s.input.get(&ctx.query) else {
                panic!()
            };
            let Execution::Physical {
                method: ScanMethod::BTree(path),
                ..
            } = &scan.execution
            else {
                panic!()
            };
            assert_eq!(path.index.name, "another_key");
            let estimates = (*cost.get(cost.root()).unwrap(), *cost.get(s.input).unwrap());
            if let Some(previous) = previous.replace(estimates) {
                assert_eq!(previous, estimates);
            }
        }
    }
}

#[test]
fn two_joins_fit_the_budget_after_pruning_a_dominated_prefix() {
    let (mut ctx, scan, id, pg) = items(4096);
    let q = &mut ctx.query;
    let (mut outer, left) = alias(q, scan, id, "a");
    let left = ExprData::ColumnRef(left).add(q);
    for name in ["b", "c"] {
        let (inner, right) = alias(q, scan, id, name);
        let right = ExprData::ColumnRef(right).add(q);
        let on = ExprData::Binary {
            op: BinaryOp::Eq,
            left,
            right,
        }
        .add(q);
        outer = joined(q, outer, inner, on);
    }
    q.set_root(outer);
    let required = RequiredProperties {
        comparison_budget: 14,
        ..Default::default()
    };
    let (cost, comparisons) = select(&mut ctx, &pg, required);
    assert_eq!(comparisons, 14);
    let joins = cost
        .nodes()
        .keys()
        .filter(|op| matches!(op.get(&ctx.query), OperatorData::Join(_)));
    assert_eq!(joins.count(), 2);
}

fn serial_scan(query: &QueryContext, op: Operator) -> OperatorData {
    let OperatorData::Scan(mut scan) = op.get(query).clone() else {
        unreachable!()
    };
    scan.execution = Execution::Physical {
        method: ScanMethod::Sequential {
            parallel_aware: false,
        },
        parallelism: NonZeroUsize::MIN,
    };
    OperatorData::Scan(scan)
}

#[test]
fn frontier_preserves_rescan_tradeoffs_and_the_first_tie() {
    use crate::physical::{Cost, ExecutionCost};

    let (mut ctx, scan, id, _) = items(10);
    let operator = serial_scan(&ctx.query, scan);
    let properties = derive_properties(&ctx.query, &mut ctx.analyses, &operator).unwrap();
    let candidate = |first, startup, rescan| Candidate {
        operator: CandidateOperator::Pending(operator.clone()),
        partial_cpu: None,
        invocation: Invocation::ROOT,
        properties: properties.clone(),
        estimate: NodeEstimate {
            rows: 10.0,
            width: 4.0,
            cost: ExecutionCost {
                first: Cost {
                    startup,
                    total: first,
                },
                rescan: Cost {
                    startup: 0.0,
                    total: rescan,
                },
            },
        },
    };
    let mut frontier = Frontier::default();
    frontier.insert(candidate(12.0, 0.0, 4.0));
    frontier.insert(candidate(3.0, 0.0, 3.0));
    frontier.insert(candidate(10.0, 0.0, 1.0));
    let mut tie = candidate(3.0, 0.0, 3.0);
    tie.estimate.cost.rescan.startup = 1.0;
    frontier.insert(tie);
    let costs: Vec<_> = frontier.survivors.iter().map(|p| p.estimate.cost).collect();
    assert_eq!(costs.len(), 2);
    assert_eq!(costs[0].rescan.startup, 0.0);
    assert_eq!(costs[0].first.total + 9.0 * costs[0].rescan.total, 30.0);
    assert_eq!(costs[1].first.total + 9.0 * costs[1].rescan.total, 19.0);

    frontier.insert(candidate(4.0, 3.0, 4.0));
    let mut bound = candidate(3.0, 0.0, 3.0);
    bound.properties.required_outer.insert(id);
    frontier.insert(bound);
    let mut ordered = candidate(3.0, 0.0, 3.0);
    ordered.properties.ordering.push(crate::SortKey {
        expr: ExprData::ColumnRef(id).add(&mut ctx.query),
        direction: crate::SortDirection::Asc,
        nulls: crate::NullOrdering::Last,
    });
    frontier.insert(ordered);
    assert_eq!(frontier.survivors.len(), 5);

    let mut more_rows = candidate(3.0, 0.0, 3.0);
    more_rows.estimate.rows += 1.0;
    frontier.insert(more_rows);
    assert_eq!(frontier.survivors.len(), 6);
    let mut wider = candidate(3.0, 0.0, 3.0);
    wider.estimate.width += 1.0;
    frontier.insert(wider);
    assert_eq!(frontier.survivors.len(), 7);
}

fn serial_join(outer: Operator, inner: Operator, on: Expr, method: JoinMethod) -> OperatorData {
    OperatorData::Join(Join {
        execution: Execution::Physical {
            method,
            parallelism: NonZeroUsize::MIN,
        },
        join_type: JoinType::Inner,
        outer,
        inner,
        on,
    })
}

#[test]
fn fixed_winner_matches_all_four_serial_join_combinations() {
    for rows in [1, 4096] {
        let (mut ctx, a, id, pg) = items(rows);
        let q = &mut ctx.query;
        let mut leaf = || {
            let key = ColumnData::new("id", DataType::Int32).add(q);
            (q.add_scan(TableRef::bare("items"), vec![key]), key)
        };
        let (b, b_id) = leaf();
        let (c, c_id) = leaf();
        let left = ExprData::ColumnRef(id).add(q);
        let mut equality = |key| {
            let right = ExprData::ColumnRef(key).add(q);
            let on = ExprData::Binary {
                op: BinaryOp::Eq,
                left,
                right,
            }
            .add(q);
            (
                on,
                JoinMethod::Hash {
                    keys: vec![(left, right)],
                    build: HashBuild::Private,
                },
            )
        };
        let (ab, ab_hash) = equality(b_id);
        let (ac, ac_hash) = equality(c_id);
        let prefix = joined(q, a, b, ab);
        let root = joined(q, prefix, c, ac);
        q.set_root(root);
        let mut plan = crate::PlannedQuery::new(q.clone(), Arc::clone(ctx.analyses.catalog()));
        let [a, b, c] = [a, b, c].map(|op| serial_scan(&plan.query, op).add(&mut plan.query));
        let model = PostgresCostModel::new(&pg).unwrap();
        let mut totals = Vec::new();
        for first in [ab_hash, JoinMethod::NestedLoop] {
            let prefix = serial_join(a, b, ab, first).add(&mut plan.query);
            for second in [ac_hash.clone(), JoinMethod::NestedLoop] {
                let root = serial_join(prefix, c, ac, second).add(&mut plan.query);
                let cost = model.cost_plan(&plan, root).unwrap();
                totals.push(cost.get(root).unwrap().cost.first.total);
            }
        }
        let (winner, _) = select(&mut ctx, &pg, RequiredProperties::default());
        assert_eq!(
            winner.get(winner.root()).unwrap().cost.first.total,
            totals.into_iter().min_by(f64::total_cmp).unwrap()
        );
    }
}

#[test]
fn shared_guard_preserves_reusable_builds_when_gather_cost_exceeds_savings() {
    let run = |guard: bool, rows: usize| {
        let (mut ctx, _, a_id, mut pg) = items(2);
        pg.work_mem_bytes = 65536;
        pg.hash_mem_multiplier = 1.0;
        let q = &mut ctx.query;
        // Neither side fits as the parent's build. Both child builds fit individually.
        let payload = ColumnData::new("payload", DataType::FixedSizeBinary(65536)).add(q);
        let a = q.add_scan(TableRef::bare("items"), vec![a_id, payload]);
        let mut input = |name, rows| {
            let table = TableRef::bare(name);
            let ty = DataType::FixedSizeBinary(400);
            let schema = Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("payload", ty.clone(), false),
            ]);
            let catalog = ctx.analyses.catalog();
            catalog
                .create_table(table.clone(), Arc::new(schema), None)
                .unwrap();
            catalog
                .set_table_statistics(
                    table.clone(),
                    TableStatistics {
                        row_count: Some(rows),
                        column_statistics: [(
                            "id".into(),
                            crate::catalog::ColumnStatistics {
                                frequency: Some(rows),
                                distinct: Some(10),
                                lower_bound: None,
                                upper_bound: None,
                                distribution: None,
                                sketches: None,
                            },
                        )]
                        .into(),
                        size_bytes: None,
                        constraints: Default::default(),
                    },
                )
                .unwrap();
            pg.relations.insert(
                table.clone(),
                PgRelationStats {
                    rows: rows as f64,
                    pages: 1.0,
                },
            );
            let id = ColumnData::new("id", DataType::Int32).add(q);
            let payload = ColumnData::new("payload", ty).add(q);
            (q.add_scan(table, vec![id, payload]), id)
        };
        let (b, b_id) = input("b", 100);
        let (c, c_id) = input("c", rows);
        let mut eq = |l, r| {
            ExprData::Binary {
                op: BinaryOp::Eq,
                left: ExprData::ColumnRef(l).add(q),
                right: ExprData::ColumnRef(r).add(q),
            }
            .add(q)
        };
        let ab = eq(a_id, b_id);
        let bc = eq(b_id, c_id);
        let inner = joined(q, b, c, bc);
        let root = joined(q, a, inner, ab);
        q.set_root(root);
        let mut options = SearchOptions::default().with_hash_comparison(Default::default());
        if guard {
            options = options.with_shared_build_guard(0, Default::default());
        }
        let PhysicalDecision::Selected { cost: plan, .. } =
            run_with_options(&mut ctx, &pg, Default::default(), options).unwrap()
        else {
            panic!()
        };
        let OperatorData::Join(root) = plan.root().get(&ctx.query) else {
            panic!()
        };
        assert!(matches!(
            root.execution,
            Execution::Physical {
                method: JoinMethod::NestedLoop,
                ..
            }
        ));
        let child = plan
            .nodes()
            .keys()
            .find_map(|op| match op.get(&ctx.query) {
                OperatorData::Join(j) if j.on == bc => Some(j),
                _ => None,
            })
            .unwrap();
        let OperatorData::Scan(build) = child.inner.get(&ctx.query) else {
            panic!()
        };
        (
            plan.get(plan.root()).unwrap().cost.first.total,
            build.table.clone(),
        )
    };
    let unguarded = run(false, 10);
    assert_eq!(unguarded.1, TableRef::bare("b"));
    assert_eq!(run(true, 10), unguarded);
    let tied = run(false, 100);
    assert_eq!(tied.1, TableRef::bare("c"));
    assert_eq!(run(true, 100), tied);
}

#[test]
fn repeated_inner_prefers_reusing_a_hash_build_over_the_cheapest_first_join() {
    let (mut ctx, a, a_id, mut pg) = items(2);
    // B's payload makes B ⋈ C too wide to build at the root. C alone fits.
    pg.work_mem_bytes = 65536;
    pg.hash_mem_multiplier = 1.0;
    let q = &mut ctx.query;
    let b_id = ColumnData::new("id", DataType::Int32).add(q);
    let payload = ColumnData::new("payload", DataType::FixedSizeBinary(65536)).add(q);
    let b_scan = q.add_scan(TableRef::bare("items"), vec![b_id, payload]);
    let predicate = equality(q, b_id, ScalarValue::Int32(1));
    let b = filter(q, b_scan, predicate);
    let c_id = ColumnData::new("id", DataType::Int32).add(q);
    let c = q.add_scan(TableRef::bare("items"), vec![c_id]);
    let [ak, bk, ck] = [a_id, b_id, c_id].map(|id| ExprData::ColumnRef(id).add(q));
    let mut eq = |left, right| {
        ExprData::Binary {
            op: BinaryOp::Eq,
            left,
            right,
        }
        .add(q)
    };
    let ab = eq(ak, bk);
    let bc = eq(bk, ck);
    let inner = joined(q, b, c, bc);
    let root = joined(q, a, inner, ab);
    q.set_root(root);

    let mut plan = crate::PlannedQuery::new(q.clone(), Arc::clone(ctx.analyses.catalog()));
    let [a, b_scan, c] = [a, b_scan, c].map(|op| serial_scan(&plan.query, op).add(&mut plan.query));
    let b = OperatorData::Selection(Selection {
        execution: Execution::Physical {
            method: (),
            parallelism: NonZeroUsize::MIN,
        },
        input: b_scan,
        predicate,
    })
    .add(&mut plan.query);
    let hash = |left, right| JoinMethod::Hash {
        keys: vec![(left, right)],
        build: HashBuild::Private,
    };
    let model = PostgresCostModel::new(&pg).unwrap();
    let mut price = |root_method, inner_method| {
        let inner = serial_join(b, c, bc, inner_method).add(&mut plan.query);
        let root = serial_join(a, inner, ab, root_method).add(&mut plan.query);
        let cost = model.cost_plan(&plan, root).unwrap();
        (
            cost.get(root).unwrap().cost.first.total,
            cost.get(inner).unwrap().cost,
        )
    };
    let (hash_hash, _) = price(hash(ak, bk), hash(bk, ck));
    let (hash_loop, _) = price(hash(ak, bk), JoinMethod::NestedLoop);
    let (loop_hash, hash_cost) = price(JoinMethod::NestedLoop, hash(bk, ck));
    let (loop_loop, loop_cost) = price(JoinMethod::NestedLoop, JoinMethod::NestedLoop);
    assert!(hash_cost.first.total > loop_cost.first.total);
    assert!(hash_cost.rescan.total < loop_cost.rescan.total);
    assert!(loop_hash < loop_loop && loop_hash < hash_loop && loop_hash < hash_hash);

    let (winner, _) = select(&mut ctx, &pg, RequiredProperties::default());
    assert_eq!(
        winner.get(winner.root()).unwrap().cost.first.total,
        loop_hash
    );
    let OperatorData::Join(root) = winner.root().get(&ctx.query) else {
        panic!()
    };
    let OperatorData::Join(inner) = root.inner.get(&ctx.query) else {
        panic!()
    };
    assert!(matches!(
        root.execution,
        Execution::Physical {
            method: JoinMethod::NestedLoop,
            ..
        }
    ));
    assert!(
        matches!(&inner.execution, Execution::Physical { method, .. } if *method == hash(bk, ck))
    );
}

#[test]
fn unsupported_plans_skip_but_invalid_metadata_and_bindings_fail() {
    let (mut ctx, scan, _, pg) = items(100);
    let limit = OperatorData::Limit(Limit {
        execution: Execution::Logical,
        input: scan,
        fetch: Some(1),
        offset: 0,
    })
    .add(&mut ctx.query);
    ctx.query.set_root(limit);
    assert!(matches!(
        run(&mut ctx, &pg, RequiredProperties::default()).unwrap(),
        PhysicalDecision::Skipped(PhysicalSkip::Unsupported(_))
    ));
    let other = ColumnData::new("id", DataType::Int32).add(&mut ctx.query);
    let malformed = OperatorData::Projection(Projection {
        execution: Execution::Logical,
        input: scan,
        columns: vec![other],
    })
    .add(&mut ctx.query);
    let bad = PgPlanningMetadata {
        cpu_tuple_cost: f64::NAN,
        ..pg.clone()
    };
    for (root, metadata) in [
        (scan, &PgPlanningMetadata::default()),
        (scan, &bad),
        (malformed, &pg),
    ] {
        ctx.query.set_root(root);
        assert!(matches!(
            run(&mut ctx, metadata, RequiredProperties::default()),
            Err(OptimizeError::PassError {
                pass: "PostgresPhysicalPlanning",
                ..
            })
        ));
        assert_eq!(ctx.query.root(), Some(root));
        assert!(ctx.physical_planning().is_none());
    }
}
