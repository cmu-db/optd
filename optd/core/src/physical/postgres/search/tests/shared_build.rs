use super::*;
use crate::ColumnStatistics;

#[test]
fn root_hash_uses_the_faster_driver_only_when_gather_pays() {
    let choose = |pool, cap, setup, override_workers| {
        let (mut ctx, left, key, mut pg) = items(1000);
        pg.max_parallel_workers_per_gather = cap;
        pg.parallel_setup_cost = setup;
        pg.parallel_tuple_cost = 0.0;
        let right = TableRef::bare("other");
        let catalog = ctx.analyses.catalog();
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
        catalog
            .create_table(right.clone(), Arc::new(schema), None)
            .unwrap();
        catalog
            .set_table_statistics(
                right.clone(),
                TableStatistics {
                    row_count: Some(1000),
                    size_bytes: None,
                    column_statistics: Default::default(),
                    constraints: Default::default(),
                },
            )
            .unwrap();
        pg.relations.insert(
            right.clone(),
            PgRelationStats {
                rows: 1000.0,
                pages: 4096.0,
            },
        );
        let q = &mut ctx.query;
        let other = ColumnData::new("id", DataType::Int32).add(q);
        let scan = q.add_scan(right.clone(), vec![other]);
        let on = eq(q, key, other);
        let root = joined(q, left, scan, on);
        q.set_root(root);
        let options = SearchOptions::default().with_hash_comparison(Default::default());
        let overrides = [(right, override_workers)].into();
        let options = if let Some(pool) = pool {
            options.with_outer_degree_guard(8 << 20, overrides, pool)
        } else {
            options.with_shared_build_guard(8 << 20, overrides)
        };
        let PhysicalDecision::Selected { cost, comparisons } =
            run_with_options(&mut ctx, &pg, Default::default(), options).unwrap()
        else {
            panic!()
        };
        let join = cost
            .nodes()
            .keys()
            .find_map(|op| match op.get(&ctx.query) {
                OperatorData::Join(j) => Some(j),
                _ => None,
            })
            .unwrap();
        let OperatorData::Scan(scan) = join.outer.get(&ctx.query) else {
            panic!()
        };
        (scan.table.clone(), comparisons)
    };
    let baseline = choose(None, 4, 0.0, 4);
    assert_eq!(baseline.0, TableRef::bare("items"));
    assert_eq!(
        choose(Some(4), 4, 0.0, 4),
        (TableRef::bare("other"), baseline.1)
    );
    assert_eq!(choose(Some(1), 4, 0.0, 4), baseline);
    assert_eq!(choose(Some(4), 1, 0.0, 4), baseline);
    assert_eq!(choose(Some(4), 4, 0.0, 0), baseline);
    assert_eq!(choose(Some(4), 4, 1e6, 4), baseline);
}

#[test]
fn shared_guard_keeps_serial_hash_when_an_estimated_singleton_could_rescan_a_heap() {
    let plan = |guard: bool, reverse_parent: bool| {
        let mut q = QueryContext::new();
        let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
        let mut pg = PgPlanningMetadata {
            work_mem_bytes: 128 << 20,
            ..Default::default()
        };
        let mut input = |name, rows: usize| {
            let t = TableRef::bare(name);
            let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
            catalog
                .create_table(t.clone(), Arc::new(schema), None)
                .unwrap();
            catalog
                .set_table_statistics(
                    t.clone(),
                    TableStatistics {
                        row_count: Some(rows),
                        size_bytes: None,
                        constraints: Default::default(),
                        column_statistics: [(
                            "id".into(),
                            ColumnStatistics {
                                frequency: Some(rows),
                                distinct: Some(rows),
                                lower_bound: None,
                                upper_bound: None,
                                distribution: None,
                                sketches: None,
                            },
                        )]
                        .into(),
                    },
                )
                .unwrap();
            pg.relations.insert(
                t.clone(),
                PgRelationStats {
                    rows: rows as f64,
                    pages: rows as f64 / 80.,
                },
            );
            let id = ColumnData::new("id", DataType::Int32).add(&mut q);
            (q.add_scan(t, vec![id]), id)
        };
        let (a, ak) = input("a", 5_000_000);
        let (b, bk) = input("b", 100_000);
        let (c, ck) = input("c", 200_000);
        // Distinct-count statistics give one estimated row, not a unique key.
        let pred = equality(&mut q, ak, ScalarValue::Int32(42));
        let a = filter(&mut q, a, pred);
        let ab = eq(&mut q, ak, bk);
        let bc = eq(&mut q, bk, ck);
        let child = joined(&mut q, a, b, ab);
        let (left, right) = if reverse_parent {
            (c, child)
        } else {
            (child, c)
        };
        let root = joined(&mut q, left, right, bc);
        q.set_root(root);
        let mut ctx = OptimizerContext::new(q, catalog);
        let mut opts = SearchOptions::default().with_hash_comparison(Default::default());
        if guard {
            opts = opts.with_shared_build_guard(8 << 20, Default::default());
        }
        let PhysicalDecision::Selected { cost, .. } =
            run_with_options(&mut ctx, &pg, Default::default(), opts).unwrap()
        else {
            panic!()
        };
        let child = cost
            .nodes()
            .keys()
            .find_map(|op| match op.get(&ctx.query) {
                OperatorData::Join(j) if j.on == ab => Some(j),
                _ => None,
            })
            .unwrap();
        assert!(matches!(
            child.execution,
            Execution::Physical {
                method: JoinMethod::Hash { .. },
                ..
            }
        ));
        assert_eq!(cost.get(child.inner).unwrap().rows, 1.0);
        cost.get(cost.root()).unwrap().cost.first.total
    };
    for reversed in [false, true] {
        assert_eq!(plan(true, reversed), plan(false, reversed));
    }
}

#[test]
fn shared_guard_allows_a_proven_singleton_to_drive_an_independent_loop() {
    let (mut ctx, scan, id, pg) = items(1);
    let q = &mut ctx.query;
    let left = ColumnData::new("min", DataType::Int32).add(q);
    let aggregate = AggregateExpr::Func {
        func: AggregateFunction::Min,
        arg: ExprData::ColumnRef(id).add(q),
        distinct: false,
    };
    let outer = OperatorData::Aggregation(Aggregation {
        execution: Execution::Logical,
        input: scan,
        keys: vec![],
        aggregates: vec![(left, aggregate)],
    })
    .add(q);
    let right = ColumnData::new("id", DataType::Int32).add(q);
    let inner = q.add_scan(TableRef::bare("items"), vec![right]);
    let on = eq(q, left, right);
    let root = joined(q, outer, inner, on);
    q.set_root(root);
    let opts = SearchOptions::default()
        .with_hash_comparison(Default::default())
        .with_shared_build_guard(0, Default::default());
    let PhysicalDecision::Selected { cost, .. } =
        run_with_options(&mut ctx, &pg, Default::default(), opts).unwrap()
    else {
        panic!()
    };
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
}
