use super::*;
use crate::physical::{ExecutionCost, postgres::PgHashKeyStats};

enum Build {
    Direct,
    Filtered,
    Joined,
}

fn price(
    rows: usize,
    build: Build,
    configure: impl FnOnce(&mut PgPlanningMetadata),
) -> (ExecutionCost, JoinMethod) {
    let (mut ctx, scan, id, mut pg) = items(rows);
    pg.work_mem_bytes = 65536;
    pg.hash_mem_multiplier = 1.0;
    configure(&mut pg);
    let q = &mut ctx.query;
    let (outer, left) = alias(q, scan, id, "a");
    let (inner, right) = alias(q, scan, id, "b");
    let left = ExprData::ColumnRef(left).add(q);
    let right = ExprData::ColumnRef(right).add(q);
    let inner = match build {
        Build::Direct => inner,
        Build::Filtered => {
            let predicate = ExprData::Binary {
                op: BinaryOp::Gt,
                left: right,
                right: ExprData::Literal(ScalarValue::Int32(10)).add(q),
            }
            .add(q);
            filter(q, inner, predicate)
        }
        Build::Joined => {
            let catalog = ctx.analyses.catalog();
            let items = TableRef::bare("items");
            let many = TableRef::bare("many");
            let table = catalog.table_by_ref(&items).unwrap();
            catalog
                .create_table(many.clone(), table.schema, None)
                .unwrap();
            catalog
                .set_table_statistics(many.clone(), table.statistics.unwrap())
                .unwrap();
            pg.relations.insert(many.clone(), pg.relations[&items]);
            let other = ColumnData::new("id", DataType::Int32).add(q);
            let third = q.add_scan(many, vec![other]);
            let predicate = ExprData::Binary {
                op: BinaryOp::Eq,
                left: right,
                right: ExprData::ColumnRef(other).add(q),
            }
            .add(q);
            joined(q, inner, third, predicate)
        }
    };
    let on = ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    }
    .add(q);
    let root = joined(q, outer, inner, on);
    q.set_root(root);
    let (winner, _) = select(&mut ctx, &pg, RequiredProperties::default());
    let OperatorData::Join(join) = winner.root().get(&ctx.query) else {
        panic!()
    };
    let Execution::Physical { method, .. } = &join.execution else {
        panic!()
    };
    let mut plan = crate::PlannedQuery::new(ctx.query.clone(), Arc::clone(ctx.analyses.catalog()));
    let hash = serial_join(
        join.outer,
        join.inner,
        on,
        JoinMethod::Hash {
            keys: vec![(left, right)],
            build: HashBuild::Private,
        },
    )
    .add(&mut plan.query);
    let cost = PostgresCostModel::new(&pg)
        .unwrap()
        .cost_plan(&plan, hash)
        .unwrap();
    (cost.get(hash).unwrap().cost, method.clone())
}

#[test]
fn unique_build_spills_without_disabling_hash() {
    let (small, _) = price(512, Build::Direct, |pg| add_index(pg, None));
    assert_eq!(small.rescan.startup, 0.0);
    let (large, method) = price(8192, Build::Direct, |pg| add_index(pg, None));
    assert_eq!(large.rescan, large.first);
    assert!(large.first.startup < 1e10, "{large:?}");
    assert!(matches!(method, JoinMethod::Hash { .. }));
    // Sequential scan, hash build CPU, and 32 pages of spill writes.
    assert!((large.first.startup - (1298.0 + 8192.0 * 0.0225 + 32.0)).abs() < 1e-9);
    let (unknown, method) = price(8192, Build::Direct, |_| {});
    assert_eq!(unknown.first.startup, large.first.startup + 1e10);
    assert_eq!(method, JoinMethod::NestedLoop);
}

fn with_stats(stats: PgHashKeyStats) -> impl FnOnce(&mut PgPlanningMetadata) {
    move |pg| {
        pg.hash_keys
            .insert(TableRef::bare("items"), [("id".into(), stats)].into());
    }
}

#[test]
fn large_mcv_disables_hash_and_floors_bucket_cpu() {
    let (histogram, _) = price(
        8192,
        Build::Direct,
        with_stats(PgHashKeyStats::HistogramOnly),
    );
    let (hot, method) = price(
        8192,
        Build::Direct,
        with_stats(PgHashKeyStats::MostCommon(0.5)),
    );
    assert_eq!(hot.first.startup, histogram.first.startup + 1e10);
    assert!(hot.first.total > histogram.first.total + 1e10);
    assert_eq!(method, JoinMethod::NestedLoop);
}

#[test]
fn filtered_alias_scales_the_group_but_joined_key_loses_uniqueness() {
    let (unknown, _) = price(16384, Build::Filtered, |_| {});
    for stats in [
        PgHashKeyStats::HistogramOnly,
        PgHashKeyStats::MostCommon(0.2),
    ] {
        let (filtered, method) = price(16384, Build::Filtered, with_stats(stats));
        assert_eq!(unknown.first.startup, filtered.first.startup + 1e10);
        assert!(matches!(method, JoinMethod::Hash { .. }));
    }
    let (joined, _) = price(512, Build::Joined, with_stats(PgHashKeyStats::Unique));
    assert!(joined.first.startup >= 1e10);
}

#[test]
fn many_to_one_join_preserves_the_many_side_id_for_hash_costing() {
    for reverse in [false, true] {
        let (mut ctx, probe, id, mut pg) = items(512);
        pg.work_mem_bytes = 65536;
        pg.hash_mem_multiplier = 1.0;
        add_index(&mut pg, None);
        let catalog = ctx.analyses.catalog();
        let details = TableRef::bare("details");
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("category", DataType::Int32, true),
        ]);
        catalog
            .create_table(details.clone(), Arc::new(schema), None)
            .unwrap();
        let items = TableRef::bare("items");
        let stats = catalog.table_by_ref(&items).unwrap().statistics.unwrap();
        catalog
            .set_table_statistics(details.clone(), stats)
            .unwrap();
        pg.relations.insert(details.clone(), pg.relations[&items]);
        pg.unique_btrees
            .insert(details.clone(), pg.unique_btrees[&items].clone());
        let q = &mut ctx.query;
        let retained = ColumnData::new("id", DataType::Int32).add(q);
        let category = ColumnData::new("category", DataType::Int32).add(q);
        let r = q.add_scan(details, vec![retained, category]);
        let lookup = ColumnData::new("id", DataType::Int32).add(q);
        let s = q.add_scan(items, vec![lookup]);
        let (s, key) = alias(q, s, lookup, "category_lookup");
        let mut eq = |l, r| {
            ExprData::Binary {
                op: BinaryOp::Eq,
                left: ExprData::ColumnRef(l).add(q),
                right: ExprData::ColumnRef(r).add(q),
            }
            .add(q)
        };
        let lower = eq(key, category);
        let upper = eq(retained, id);
        let child = if reverse {
            joined(q, s, r, lower)
        } else {
            joined(q, r, s, lower)
        };
        let root = joined(q, probe, child, upper);
        q.set_root(root);
        let (winner, _) = select(&mut ctx, &pg, RequiredProperties::default());
        let OperatorData::Join(join) = winner.root().get(&ctx.query) else {
            panic!()
        };
        assert!(winner.get(join.inner).unwrap().rows > 2048.0);
        assert!(
            matches!(
                join.execution,
                Execution::Physical {
                    method: JoinMethod::Hash { .. },
                    ..
                }
            ),
            "{:?}",
            join.execution
        );
        let cost = winner.get(winner.root()).unwrap().cost;
        assert_eq!(cost.first, cost.rescan);
        assert!(cost.first.startup < 1e10);

        // Live-column pruning and ordinal restoration can both wrap the child.
        let mut projected = join.clone();
        for columns in [vec![retained, category, key], vec![retained]] {
            projected.inner = OperatorData::Projection(Projection {
                input: projected.inner,
                columns,
                execution: Execution::Physical {
                    method: (),
                    parallelism: NonZeroUsize::MIN,
                },
            })
            .add(&mut ctx.query);
        }
        let root = OperatorData::Join(projected).add(&mut ctx.query);
        let plan = crate::PlannedQuery::new(ctx.query.clone(), Arc::clone(ctx.analyses.catalog()));
        let projected = PostgresCostModel::new(&pg)
            .unwrap()
            .with_column_widths(&Default::default())
            .cost_plan(&plan, root)
            .unwrap();
        assert!(projected.get(root).unwrap().cost.first.startup < 1e10);
    }
}
