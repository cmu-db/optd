use super::*;
use crate::physical::properties::{Delivery, derive_properties};
use crate::physical::{HashBuild, JoinMethod, postgres::PgRelationStats};
use crate::{
    BinaryOp, Catalog, ColumnData, ExprData, Gather, MemoryCatalog, NaryOp, PlannedQuery,
    QueryContext, ScalarValue, Scan, Selection, TableRef, TableStatistics,
};
use arrow_schema::{DataType, Field, Schema};
use std::{num::NonZeroUsize, sync::Arc};

mod index;
mod joined_key;
mod scalar;
mod upper;
mod validation;

fn check_delivery(query: &QueryContext, operators: &[&OperatorData]) {
    let mut analyses =
        crate::AnalysisContext::new(Arc::new(MemoryCatalog::new("memory", "public")));
    for operator in operators {
        let properties = derive_properties(query, &mut analyses, operator).unwrap();
        assert_eq!(
            partial(operator, query),
            properties.delivery == Delivery::Partial,
            "{operator:?}"
        );
    }
}

fn assert_cost(actual: Cost, startup: f64, total: f64) {
    eprintln!(
        "expected {startup:.5}/{total:.5}, got {:.5}/{:.5}, delta {:+.5}/{:+.5}",
        actual.startup,
        actual.total,
        actual.startup - startup,
        actual.total - total
    );
    assert!(
        (actual.startup - startup).abs() <= 0.01,
        "{actual:?}, expected startup {startup}"
    );
    assert!(
        (actual.total - total).abs() <= 0.01,
        "{actual:?}, expected total {total}"
    );
}

// REL_19_0 filtered_scan fixture. Supply the PostgreSQL row count only to
// estimate(), so cost_plan() exercises the independent core estimator.
#[test]
fn pg19_orders_filtered_scan_serial_and_under_gather() {
    let table = TableRef::bare("orders");
    let catalog = MemoryCatalog::new("memory", "public");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("amount", DataType::Int32, true),
    ]);
    catalog
        .create_table(table.clone(), Arc::new(schema), None)
        .unwrap();
    catalog
        .set_table_statistics(
            table.clone(),
            TableStatistics {
                row_count: Some(240000),
                size_bytes: Some(1298 * 8192),
                column_statistics: Default::default(),
                constraints: Default::default(),
            },
        )
        .unwrap();
    let mut metadata = PgPlanningMetadata::default();
    metadata.relations.insert(
        table.clone(),
        PgRelationStats {
            pages: 1298.0,
            rows: 240000.0,
        },
    );
    let model = PostgresCostModel::new(&metadata).unwrap();
    let mut query = QueryContext::new();
    let id = ColumnData::new("id", DataType::Int32).add(&mut query);
    let amount = ColumnData::new("amount", DataType::Int32).add(&mut query);
    let predicate = ExprData::Binary {
        op: BinaryOp::Gt,
        left: ExprData::ColumnRef(amount).add(&mut query),
        right: ExprData::Literal(ScalarValue::Int32(199)).add(&mut query),
    }
    .add(&mut query);
    let logical_scan = query.add_scan(table.clone(), vec![id, amount]);
    let logical = OperatorData::Selection(Selection {
        execution: Execution::Logical,
        predicate,
        input: logical_scan,
    })
    .add(&mut query);
    query.set_root(logical);
    let mut branch = |parallel_aware: bool| {
        let parallelism = NonZeroUsize::new(if parallel_aware { 3 } else { 1 }).unwrap();
        let input = OperatorData::Scan(Scan {
            execution: Execution::Physical {
                method: ScanMethod::Sequential { parallel_aware },
                parallelism,
            },
            table: table.clone(),
            columns: vec![id, amount],
        })
        .add(&mut query);
        let filter = OperatorData::Selection(Selection {
            execution: Execution::Physical {
                method: (),
                parallelism,
            },
            predicate,
            input,
        })
        .add(&mut query);
        (input, filter)
    };
    let (serial_scan, serial) = branch(false);
    let (scan, partial) = branch(true);
    let gather = OperatorData::Gather(Gather {
        input: partial,
        workers_planned: NonZeroUsize::new(2).unwrap(),
    })
    .add(&mut query);
    let plan = PlannedQuery::new(query, Arc::new(catalog));
    let context = CostContext::new(&plan.query, plan.catalog.as_ref());
    check_delivery(
        &plan.query,
        &[serial_scan, serial, scan, partial, gather].map(|op| op.get(&plan.query)),
    );
    let full = CardinalityProfile::unknown_for_columns(240000.0, [id, amount]);
    let selected = CardinalityProfile::unknown_for_columns(1131.0, [id, amount]);
    let filtered = |input: crate::Operator, filter: crate::Operator, workers_planned| {
        let ctx = CostContext {
            workers_planned,
            ..context
        };
        let scan = model
            .estimate(input.get(&plan.query), &[], &full, &ctx)
            .unwrap();
        model
            .estimate(
                filter.get(&plan.query),
                &[scan.as_input(&full)],
                &selected,
                &ctx,
            )
            .unwrap()
    };
    let complete = filtered(serial_scan, serial, None);
    assert_eq!((complete.rows, complete.width), (1131.0, 8.0));
    assert_cost(complete.cost.first, 0.0, 4298.0);
    let worker = filtered(scan, partial, NonZeroUsize::new(2));
    assert_eq!(worker.rows, 471.0);
    assert_cost(worker.cost.first, 0.0, 2548.0);
    let collected = model
        .estimate(
            gather.get(&plan.query),
            &[worker.as_input(&selected)],
            &selected,
            &context,
        )
        .unwrap();
    assert_eq!(collected.rows, 1131.0);
    assert_cost(collected.cost.first, 1000.0, 3661.10);

    let costs = model.cost_plan(&plan, serial).unwrap();
    let core = costs.get(serial).unwrap();
    assert_eq!(core.cost, complete.cost);
    let costs = model.cost_plan(&plan, gather).unwrap();
    assert_eq!(costs.get(scan).unwrap().rows, 100000.0);
    assert_eq!(costs.get(partial).unwrap().cost, worker.cost);
    let root = costs.get(gather).unwrap();
    assert_eq!(root.rows, core.rows);
    eprintln!(
        "standalone filtered rows {}, Gather total {}",
        root.rows, root.cost.first.total
    );
    let transfer_delta = (root.rows - collected.rows) * metadata.parallel_tuple_cost;
    assert!((root.cost.first.total - collected.cost.first.total - transfer_delta).abs() < 1e-9);
    assert_eq!(plan.query.root(), Some(logical));
    assert!(matches!(
        model.cost_plan(&plan, partial),
        Err(CostError::InvalidContext(_))
    ));
    assert_eq!(
        model.cost_plan(&plan, logical),
        Err(CostError::LogicalOperator)
    );
    metadata.parallel_leader_participation = false;
    assert!(matches!(
        PostgresCostModel::new(&metadata)
            .unwrap()
            .cost_plan(&plan, gather),
        Err(CostError::InvalidContext(_))
    ));
}

#[test]
fn one_time_and_per_tuple_predicates_are_not_charged_twice() {
    let mut query = QueryContext::new();
    let column = ColumnData::new("id", DataType::Int32).add(&mut query);
    let id = ExprData::ColumnRef(column).add(&mut query);
    let literal = ExprData::Literal(ScalarValue::Int32(1)).add(&mut query);
    let mut equal = |left| {
        ExprData::Binary {
            op: BinaryOp::Eq,
            left,
            right: literal,
        }
        .add(&mut query)
    };
    let predicate = ExprData::Nary {
        op: NaryOp::And,
        exprs: vec![equal(literal), equal(id)],
    }
    .add(&mut query);
    let table = TableRef::bare("items");
    let input = OperatorData::Scan(Scan {
        execution: Execution::Physical {
            method: ScanMethod::Sequential {
                parallel_aware: false,
            },
            parallelism: NonZeroUsize::MIN,
        },
        table: table.clone(),
        columns: vec![column],
    })
    .add(&mut query);
    let filter = OperatorData::Selection(Selection {
        execution: Execution::Physical {
            method: (),
            parallelism: NonZeroUsize::MIN,
        },
        predicate,
        input,
    });
    let mut metadata = PgPlanningMetadata {
        cpu_operator_cost: 0.5,
        seq_page_cost: 3.0,
        ..Default::default()
    };
    metadata.relations.insert(
        table,
        PgRelationStats {
            pages: 4.0,
            rows: 100.0,
        },
    );
    let model = PostgresCostModel::new(&metadata).unwrap();
    let catalog = MemoryCatalog::new("memory", "public");
    let context = CostContext::new(&query, &catalog);
    let full = CardinalityProfile::unknown_for_columns(100.0, [column]);
    let selected = CardinalityProfile::unknown_for_columns(1.0, [column]);
    let scan = model
        .estimate(input.get(&query), &[], &full, &context)
        .unwrap();
    let cost = model
        .cost(&filter, &[scan.as_input(&full)], &selected, &context)
        .unwrap();
    assert_cost(cost.first, 0.5, 63.5);
    assert_eq!(cost.first, cost.rescan);
}

#[test]
fn inner_join_rescans_and_full_scan_probes() {
    let mut query = QueryContext::new();
    let mut scan = |name| {
        let column = ColumnData::new("id", DataType::Int32).add(&mut query);
        let op = OperatorData::Scan(Scan {
            execution: Execution::Physical {
                method: ScanMethod::Sequential {
                    parallel_aware: false,
                },
                parallelism: NonZeroUsize::MIN,
            },
            table: TableRef::bare(name),
            columns: vec![column],
        })
        .add(&mut query);
        (op, column, ExprData::ColumnRef(column).add(&mut query))
    };
    let (outer, left_col, left) = scan("a");
    let (inner, right_col, right) = scan("b");
    let on = ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    }
    .add(&mut query);
    let residual = ExprData::Binary {
        op: BinaryOp::Gt,
        left,
        right: ExprData::Literal(ScalarValue::Int32(1)).add(&mut query),
    }
    .add(&mut query);
    let mut combine = |op| {
        ExprData::Nary {
            op,
            exprs: vec![residual, on],
        }
        .add(&mut query)
    };
    let conjunction = combine(NaryOp::And);
    let disjunction = combine(NaryOp::Or);
    let join = |method, on| {
        OperatorData::Join(crate::Join {
            execution: Execution::Physical {
                method,
                parallelism: NonZeroUsize::MIN,
            },
            join_type: crate::JoinType::Inner,
            on,
            outer,
            inner,
        })
    };
    let hash = |on| {
        join(
            JoinMethod::Hash {
                keys: vec![(left, right)],
                build: HashBuild::Private,
            },
            on,
        )
    };
    let nested = join(JoinMethod::NestedLoop, on);
    let metadata = PgPlanningMetadata::default();
    let model = PostgresCostModel::new(&metadata).unwrap();
    let catalog = MemoryCatalog::new("memory", "public");
    let context = CostContext::new(&query, &catalog);
    let a = CardinalityProfile::unknown_for_columns(4.0, [left_col]);
    let b = CardinalityProfile::unknown_for_columns(8.0, [right_col]);
    let output = CardinalityProfile::unknown_for_columns(4.0, [left_col, right_col]);
    let inputs = [
        InputEstimate {
            statistics: &a,
            rows: 4.0,
            width: 4.0,
            cost: repeat(Cost {
                startup: 0.0,
                total: 1.04,
            }),
        },
        InputEstimate {
            statistics: &b,
            rows: 8.0,
            width: 4.0,
            cost: ExecutionCost {
                first: Cost {
                    startup: 0.0,
                    total: 1.08,
                },
                rescan: Cost {
                    startup: 0.0,
                    total: 0.02,
                },
            },
        },
    ];
    let cost = model.cost(&nested, &inputs, &output, &context).unwrap();
    assert_cost(cost.first, 0.0, 2.58);
    assert_eq!(cost.first, cost.rescan);
    let price = |predicate| model.cost(&hash(predicate), &inputs, &output, &context);
    let cost = price(on).unwrap();
    assert_cost(cost.first, 1.18, 2.275);
    assert_cost(cost.rescan, 0.0, 1.095);
    let extra = price(conjunction).unwrap();
    assert_eq!(extra.first.startup, cost.first.startup);
    assert!((extra.first.total - 2.285).abs() < 1e-9);
    assert!((extra.rescan.total - 1.105).abs() < 1e-9);

    // Holding first costs fixed, a reusable build must not hide a probe
    // restart. Only the probe's rescan and 0.055 of local work remain.
    let mut restarted = inputs;
    restarted[0].cost.first.startup = 0.5;
    restarted[0].cost.rescan = Cost {
        startup: 0.25,
        total: 0.8,
    };
    let replay = model
        .cost(&hash(on), &restarted, &output, &context)
        .unwrap();
    assert_cost(replay.first, 1.68, 2.275);
    assert_cost(replay.rescan, 0.25, 0.855);
    assert!(matches!(
        price(disjunction),
        Err(CostError::InvalidContext(_))
    ));
}

#[test]
fn shared_hash_combines_memory_while_private_spills_and_rebuilds() {
    let mut query = QueryContext::new();
    let degree = NonZeroUsize::new(3).unwrap();
    let left_col = ColumnData::new("a", DataType::Int32).add(&mut query);
    let right_col = ColumnData::new("b", DataType::Int32).add(&mut query);
    let mut scan = |column, parallel_aware| {
        OperatorData::Scan(Scan {
            execution: Execution::Physical {
                method: ScanMethod::Sequential { parallel_aware },
                parallelism: degree,
            },
            table: TableRef::bare("items"),
            columns: vec![column],
        })
        .add(&mut query)
    };
    let outer = scan(left_col, true);
    let private = scan(right_col, false);
    let shared = scan(right_col, true);
    let left = ExprData::ColumnRef(left_col).add(&mut query);
    let right = ExprData::ColumnRef(right_col).add(&mut query);
    let on = ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    }
    .add(&mut query);
    let metadata = PgPlanningMetadata {
        work_mem_bytes: 65536,
        hash_mem_multiplier: 1.0,
        ..Default::default()
    };
    let model = PostgresCostModel::new(&metadata).unwrap();
    let catalog = MemoryCatalog::new("memory", "public");
    let context = CostContext {
        workers_planned: NonZeroUsize::new(2),
        ..CostContext::new(&query, &catalog)
    };
    check_delivery(&query, &[outer, private, shared].map(|op| op.get(&query)));
    let a = CardinalityProfile::unknown_for_columns(240.0, [left_col]);
    let mut b = CardinalityProfile::unknown_for_columns(2400.0, [right_col]);
    b.columns.get_mut(&right_col).unwrap().distinct = crate::Estimate::catalog(20.0);
    let output = CardinalityProfile::unknown_for_columns(240.0, [left_col, right_col]);
    let cost = |inner, build, rows, statistics: &CardinalityProfile| {
        let join = OperatorData::Join(crate::Join {
            execution: Execution::Physical {
                method: JoinMethod::Hash {
                    keys: vec![(left, right)],
                    build,
                },
                parallelism: degree,
            },
            join_type: crate::JoinType::Inner,
            on,
            outer,
            inner,
        });
        let inputs = [
            InputEstimate {
                statistics: &a,
                rows: 100.0,
                width: 4.0,
                cost: repeat(Cost {
                    startup: 0.0,
                    total: 4.0,
                }),
            },
            InputEstimate {
                statistics,
                rows,
                width: 4.0,
                cost: repeat(Cost {
                    startup: 0.0,
                    total: 34.0,
                }),
            },
        ];
        if build == HashBuild::Private || inner == shared {
            check_delivery(&query, &[&join]);
        }
        model.cost(&join, &inputs, &output, &context)
    };
    let fit = cost(shared, HashBuild::Shared, 1000.0, &b).unwrap();
    assert_cost(fit.first, 46.5, 58.0);
    assert_cost(fit.rescan, 0.0, 11.5);
    let spill = cost(private, HashBuild::Private, 2400.0, &b).unwrap();
    assert_cost(spill.first, 1e10 + 74.0, 1e10 + 106.25);
    assert_eq!(spill.first, spill.rescan);
    assert!(matches!(
        cost(private, HashBuild::Shared, 2400.0, &b),
        Err(CostError::InvalidContext(_))
    ));
    b.columns.get_mut(&right_col).unwrap().distinct = crate::Estimate::default(20.0);
    let fallback = cost(shared, HashBuild::Shared, 1000.0, &b).unwrap();
    assert_cost(fallback.first, 46.5, 64.25);
}
