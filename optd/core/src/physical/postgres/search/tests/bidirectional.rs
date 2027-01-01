use super::*;
use crate::catalog::{ColumnStatistics, ForeignKey, UniqueKey};

const OPTIONS: SearchOptions = SearchOptions {
    estimated_heights: true,
    join_subtree_fallback: false,
    bidirectional_index_probes: true,
    probe_rotation: false,
    delayed_probes: false,
    hash_reversal: None,
    hash_comparison: None,
    shared_guard: None,
};

struct Fixture {
    ctx: OptimizerContext,
    pg: PgPlanningMetadata,
    lookup: Operator,
    events: Operator,
    lookup_key: Column,
    lookup_base_key: Column,
    event_key: Column,
}

impl Fixture {
    fn new(event_rows: usize, distinct_keys: usize) -> Self {
        let (mut ctx, scan, lookup_base_key, mut pg) = items(100_000);
        let items = TableRef::bare("items");
        pg.unique_btrees.insert(
            items.clone(),
            [(
                "items_pkey".into(),
                PgUniqueBTree {
                    column: "id".into(),
                    pages: 512.0,
                    rows: 100_000.0,
                    tree_height: None,
                },
            )]
            .into(),
        );
        pg.total_table_pages = Some(1298.0 + 100.0);
        let catalog = ctx.analyses.catalog();
        let mut lookup_stats = catalog.table_by_ref(&items).unwrap().statistics.unwrap();
        lookup_stats.constraints.unique_keys = vec![UniqueKey::try_new(vec!["id".into()]).unwrap()]
            .try_into()
            .unwrap();
        let range = |lower, upper, frequency, distinct| ColumnStatistics {
            lower_bound: Some(ScalarValue::Int32(lower)),
            upper_bound: Some(ScalarValue::Int32(upper)),
            frequency: Some(frequency),
            distinct: Some(distinct),
            distribution: None,
            sketches: None,
        };
        lookup_stats
            .column_statistics
            .insert("id".into(), range(1, 10_000_000, 100_000, 100_000));
        catalog
            .set_table_statistics(items.clone(), lookup_stats)
            .unwrap();

        let events = TableRef::bare("events");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        catalog.create_table(events.clone(), schema, None).unwrap();
        let mut stats = TableStatistics {
            row_count: Some(event_rows),
            size_bytes: None,
            column_statistics: [(
                "id".into(),
                range(
                    10,
                    9 + i32::try_from(distinct_keys).unwrap(),
                    event_rows * 3 / 4,
                    distinct_keys,
                ),
            )]
            .into(),
            constraints: Default::default(),
        };
        stats.constraints.foreign_keys =
            vec![ForeignKey::try_new(vec!["id".into()], items, vec!["id".into()]).unwrap()]
                .try_into()
                .unwrap();
        catalog.set_table_statistics(events.clone(), stats).unwrap();
        pg.relations.insert(
            events.clone(),
            PgRelationStats {
                rows: event_rows as f64,
                pages: 100.0,
            },
        );
        let q = &mut ctx.query;
        let event_id = ColumnData::new("id", DataType::Int32).add(q);
        let event_scan = q.add_scan(events, vec![event_id]);
        let (events, event_key) = alias(q, event_scan, event_id, "e");
        let (lookup, lookup_key) = alias(q, scan, lookup_base_key, "l");
        Self {
            ctx,
            pg,
            lookup,
            events,
            lookup_key,
            lookup_base_key,
            event_key,
        }
    }

    fn join(&mut self, op: BinaryOp, residual: bool, reversed: bool) -> Operator {
        let q = &mut self.ctx.query;
        let left = ExprData::ColumnRef(self.lookup_key).add(q);
        let right = ExprData::ColumnRef(self.event_key).add(q);
        let mut on = ExprData::Binary { op, left, right }.add(q);
        if residual {
            let clause = ExprData::Binary {
                op: BinaryOp::GtEq,
                left,
                right,
            }
            .add(q);
            on = ExprData::Nary {
                op: NaryOp::And,
                exprs: vec![clause, on],
            }
            .add(q);
        }
        if reversed {
            joined(q, self.events, self.lookup, on)
        } else {
            joined(q, self.lookup, self.events, on)
        }
    }

    fn plan(&mut self, root: Operator, options: SearchOptions, budget: usize) -> PhysicalDecision {
        self.ctx.query.set_root(root);
        run_with_options(
            &mut self.ctx,
            &self.pg,
            RequiredProperties {
                comparison_budget: budget,
                ..Default::default()
            },
            options,
        )
        .unwrap()
    }
}

fn selected(decision: PhysicalDecision) -> (PlanCost, usize) {
    let PhysicalDecision::Selected { cost, comparisons } = decision else {
        panic!("expected selected plan, got {decision:?}");
    };
    (cost, comparisons)
}

#[test]
fn delayed_probe_preserves_residual_binding_ordinals_and_budget() {
    for reverse in [false, true] {
        let mut f = Fixture::new(100_000, 75_000);
        let q = &mut f.ctx.query;
        let key = ColumnData::new("id", DataType::Int32).add(q);
        let scan = q.add_scan(TableRef::bare("events"), vec![key]);
        let predicate = equality(q, key, ScalarValue::Int32(42));
        let driver = filter(q, scan, predicate);
        let edge = eq(q, f.event_key, f.lookup_key);
        let pair = joined(q, f.events, f.lookup, edge);
        let early = eq(q, key, f.event_key);
        let late = eq(q, key, f.lookup_key);
        let on = ExprData::Nary {
            op: NaryOp::And,
            exprs: vec![late, early],
        }
        .add(q);
        let join = |q: &mut QueryContext, on| {
            if reverse {
                joined(q, pair, driver, on)
            } else {
                joined(q, driver, pair, on)
            }
        };
        let root = join(q, on);
        let blocked = join(q, late);
        let base = OPTIONS
            .with_hash_comparison(Default::default())
            .with_outer_degree_guard(0, Default::default(), 4)
            .with_probe_rotation();
        let enabled = base.clone().with_delayed_probes();
        let (_, before) = selected(f.plan(blocked, base.clone(), MAX_COMPARISONS));
        assert_eq!(
            selected(f.plan(blocked, enabled.clone(), MAX_COMPARISONS)).1,
            before
        );
        let (original, original_count) = selected(f.plan(root, base, MAX_COMPARISONS));
        let (cost, count) = selected(f.plan(root, enabled.clone(), MAX_COMPARISONS));
        assert!(count > original_count);
        crate::physical::properties::validate_root(&f.ctx.query, &mut f.ctx.analyses, cost.root())
            .unwrap();
        assert!(
            cost.get(cost.root()).unwrap().cost.first.total
                < original.get(original.root()).unwrap().cost.first.total
        );
        assert_eq!(
            f.plan(root, enabled.clone(), count - 1),
            PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted { limit: count - 1 })
        );
        assert_eq!(selected(f.plan(root, enabled, count)).1, count);
        let q = &f.ctx.query;
        let OperatorData::Projection(out) = cost.root().get(q) else {
            panic!()
        };
        assert_eq!(
            out.columns,
            if reverse {
                [f.event_key, f.lookup_key, key]
            } else {
                [key, f.event_key, f.lookup_key]
            }
        );
        let OperatorData::Join(top) = out.input.get(q) else {
            panic!()
        };
        assert_eq!(
            crate::optimize::predicate_pushdown::split_conjuncts(top.on, q),
            [edge, late]
        );
        let OperatorData::Join(mid) = top.outer.get(q) else {
            panic!()
        };
        assert_eq!(mid.on, early);
        assert!(matches!(
            mid.execution,
            Execution::Physical {
                method: JoinMethod::Hash { .. },
                ..
            }
        ));
        let OperatorData::Rename(alias) = top.inner.get(q) else {
            panic!()
        };
        let OperatorData::Scan(scan) = alias.input.get(q) else {
            panic!()
        };
        let Execution::Physical {
            method: ScanMethod::BTree(path),
            ..
        } = &scan.execution
        else {
            panic!()
        };
        let ExprData::Binary {
            op: BinaryOp::Eq,
            left,
            right,
        } = path.bounds[0].predicate.get(q)
        else {
            panic!()
        };
        assert_eq!(left.get(q), &ExprData::ColumnRef(f.lookup_base_key));
        assert_eq!(right.get(q), &ExprData::ColumnRef(f.event_key));
    }
}

#[test]
fn delayed_probe_preserves_nullable_equality_and_hides_projected_keys() {
    let mut f = Fixture::new(100_000, 75_000);
    let q = &mut f.ctx.query;
    let key = ColumnData::new("id", DataType::Int32).add(q);
    let scan = q.add_scan(TableRef::bare("events"), vec![key]);
    let predicate = equality(q, key, ScalarValue::Int32(42));
    let driver = filter(q, scan, predicate);
    let pair = f.join(BinaryOp::Eq, false, true);
    let q = &mut f.ctx.query;
    let projected = OperatorData::Projection(Projection {
        execution: Execution::Logical,
        input: pair,
        columns: vec![f.event_key],
    })
    .add(q);
    let on = eq(q, key, f.event_key);
    let root = joined(q, driver, projected, on);
    let options = OPTIONS
        .with_hash_comparison(Default::default())
        .with_outer_degree_guard(0, Default::default(), 4)
        .with_probe_rotation()
        .with_delayed_probes();
    let (cost, _) = selected(f.plan(root, options.clone(), MAX_COMPARISONS));
    let q = &f.ctx.query;
    assert_eq!(
        f.ctx
            .analyses
            .get::<crate::ColumnNullability>(q, f.events)
            .unwrap(),
        vec![(f.event_key, true)]
    );
    assert_eq!(
        f.ctx
            .analyses
            .get::<crate::ColumnNullability>(q, cost.root())
            .unwrap(),
        vec![(key, false), (f.event_key, false)]
    );
    let OperatorData::Projection(out) = cost.root().get(q) else {
        panic!()
    };
    assert_eq!(out.columns, [key, f.event_key]);
    let OperatorData::Join(lookup) = out.input.get(q) else {
        panic!()
    };
    assert!(matches!(
        lookup.execution,
        Execution::Physical {
            method: JoinMethod::NestedLoop,
            ..
        }
    ));
    assert!(matches!(lookup.outer.get(q), OperatorData::Join(_)));
    let null_safe = f.join(BinaryOp::IsNotDistinctFrom, false, true);
    let root = joined(&mut f.ctx.query, driver, null_safe, on);
    assert!(matches!(
        f.plan(root, options, MAX_COMPARISONS),
        PhysicalDecision::Skipped(PhysicalSkip::Unsupported(_))
    ));
}

#[test]
fn delayed_probe_needs_a_distinct_outer_binding_and_explicit_opt_ins() {
    let mut f = Fixture::new(100_000, 75_000);
    let q = &mut f.ctx.query;
    let OperatorData::Rename(alias) = f.lookup.get(q) else {
        panic!()
    };
    let base_scan = alias.input;
    // The child exposes distinct columns, but resolving the lookup alias
    // would bind the index key to its own base scan occurrence.
    let edge = eq(q, f.lookup_base_key, f.lookup_key);
    let pair = joined(q, base_scan, f.lookup, edge);
    let on = eq(q, f.event_key, f.lookup_base_key);
    let root = joined(q, f.events, pair, on);
    let base = OPTIONS
        .with_hash_comparison(Default::default())
        .with_shared_build_guard(0, Default::default())
        .with_probe_rotation();
    let (_, before) = selected(f.plan(root, base.clone(), MAX_COMPARISONS));
    assert_eq!(
        selected(f.plan(root, base.with_delayed_probes(), MAX_COMPARISONS)).1,
        before
    );

    let q = &mut f.ctx.query;
    let key = ColumnData::new("id", DataType::Int32).add(q);
    let driver = q.add_scan(TableRef::bare("events"), vec![key]);
    let edge = eq(q, f.event_key, f.lookup_key);
    let pair = joined(q, f.events, f.lookup, edge);
    let on = eq(q, key, f.event_key);
    let root = joined(q, driver, pair, on);
    for off in [
        SearchOptions::default(),
        OPTIONS
            .with_hash_comparison(Default::default())
            .with_probe_rotation(),
        OPTIONS
            .with_hash_comparison(Default::default())
            .with_shared_build_guard(0, Default::default()),
    ] {
        let (plain, before) = selected(f.plan(root, off.clone(), MAX_COMPARISONS));
        let (gated, after) = selected(f.plan(root, off.with_delayed_probes(), MAX_COMPARISONS));
        assert_eq!(before, after);
        assert_eq!(plain.get(plain.root()), gated.get(gated.root()));
    }
}

#[test]
fn probe_rotation_competes_on_cost_and_requires_a_bound_predicate() {
    for (rows, residual, wins) in [(8, false, true), (100_000, false, false), (8, true, false)] {
        let mut f = Fixture::new(rows, rows / 2);
        let q = &mut f.ctx.query;
        let last = ColumnData::new("id", DataType::Int32).add(q);
        let leaf = q.add_scan(TableRef::bare("items"), vec![last]);
        let edge = eq(q, f.lookup_key, last);
        let pair = joined(q, f.lookup, leaf, edge);
        let mut on = eq(q, f.event_key, f.lookup_key);
        if residual {
            let other = eq(q, f.event_key, last);
            on = ExprData::Nary {
                op: NaryOp::And,
                exprs: vec![on, other],
            }
            .add(q);
        }
        let root = joined(q, pair, f.events, on);
        let options = OPTIONS
            .with_hash_comparison(Default::default())
            .with_shared_build_guard(0, Default::default());
        let (base, base_count) = selected(f.plan(root, options.clone(), MAX_COMPARISONS));
        let rotated = options.with_probe_rotation();
        let (cost, count) = selected(f.plan(root, rotated.clone(), MAX_COMPARISONS));
        if residual {
            assert_eq!(count, base_count);
        }
        let combined = rotated.with_outer_degree_guard(0, Default::default(), 4);
        let (guarded, guarded_count) = selected(f.plan(root, combined.clone(), count));
        assert_eq!(guarded_count, count);
        assert_eq!(
            f.plan(root, combined, count - 1),
            PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted { limit: count - 1 })
        );
        let total = |c: &PlanCost| c.get(c.root()).unwrap().cost.first.total;
        assert_eq!(total(&cost) < total(&base), wins);
        assert_eq!(total(&guarded), total(&cost));
        if wins {
            let q = &f.ctx.query;
            let OperatorData::Projection(out) = cost.root().get(q) else {
                panic!()
            };
            assert_eq!(out.columns, [f.lookup_key, last, f.event_key]);
            let OperatorData::Join(top) = out.input.get(q) else {
                panic!()
            };
            assert_eq!(top.on, edge);
            let OperatorData::Join(probe) = top.outer.get(q) else {
                panic!()
            };
            assert_eq!(probe.on, on);
            assert!(matches!(
                probe.execution,
                Execution::Physical {
                    method: JoinMethod::NestedLoop,
                    ..
                }
            ));
        }
    }
}

#[test]
fn priced_reverse_probe_preserves_ordinals_binding_and_residual_on_rescan() {
    let mut f = Fixture::new(8, 2);
    let logical = f.join(BinaryOp::Eq, true, false);
    let (baseline, _) = selected(f.plan(logical, SearchOptions::default(), MAX_COMPARISONS));
    let (cost, comparisons) = selected(f.plan(logical, OPTIONS, MAX_COMPARISONS));
    let q = &f.ctx.query;
    let OperatorData::Projection(out) = cost.root().get(q) else {
        panic!()
    };
    assert_eq!(out.columns, [f.lookup_key, f.event_key]);
    let OperatorData::Join(join) = out.input.get(q) else {
        panic!()
    };
    assert_eq!(
        join.on,
        match logical.get(q) {
            OperatorData::Join(join) => join.on,
            _ => panic!(),
        }
    );
    assert!(matches!(
        join.execution,
        Execution::Physical {
            method: JoinMethod::NestedLoop,
            ..
        }
    ));
    let OperatorData::Rename(lookup) = join.inner.get(q) else {
        panic!()
    };
    let OperatorData::Scan(scan) = lookup.input.get(q) else {
        panic!()
    };
    let Execution::Physical {
        method: ScanMethod::BTree(path),
        ..
    } = &scan.execution
    else {
        panic!()
    };
    let bound = path.bounds[0].predicate;
    let ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    } = bound.get(q)
    else {
        panic!()
    };
    assert_eq!(left.get(q), &ExprData::ColumnRef(f.lookup_base_key));
    assert_eq!(right.get(q), &ExprData::ColumnRef(f.event_key));
    let outer = cost.get(join.outer).unwrap();
    let inner = cost.get(join.inner).unwrap();
    assert_eq!(outer.rows, 8.0);
    assert_eq!(inner.rows, 1.0);
    let expected = outer.cost.first.total
        + inner.cost.first.total
        + 7.0 * inner.cost.rescan.total
        + 8.0 * (f.pg.cpu_tuple_cost + f.pg.cpu_operator_cost);
    assert_eq!(cost.get(cost.root()).unwrap().cost.first.total, expected);
    assert!(expected < baseline.get(baseline.root()).unwrap().cost.first.total);
    assert_eq!(
        f.plan(logical, OPTIONS, comparisons - 1),
        PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted {
            limit: comparisons - 1
        })
    );
    assert_eq!(
        selected(f.plan(logical, OPTIONS, comparisons)).1,
        comparisons
    );
}

#[test]
fn reverse_probe_uses_the_physical_foreign_key_direction_and_excludes_null_matches() {
    let mut f = Fixture::new(8, 2);
    let logical = f.join(BinaryOp::Eq, false, false);
    let forward = f.join(BinaryOp::Eq, false, true);
    for (root, restored) in [(logical, true), (forward, false)] {
        let (cost, _) = selected(f.plan(root, OPTIONS, MAX_COMPARISONS));
        assert_eq!(
            matches!(cost.root().get(&f.ctx.query), OperatorData::Projection(_)),
            restored
        );
        // A valid FK covers the six non-null keys, even though a uniform overlap estimate
        // misses the two nearby lookup keys in this sparse key range.
        assert_eq!(cost.get(cost.root()).unwrap().rows, 6.0);
    }
    let null_safe = f.join(BinaryOp::IsNotDistinctFrom, false, false);
    assert!(matches!(
        f.plan(null_safe, OPTIONS, MAX_COMPARISONS),
        PhysicalDecision::Skipped(PhysicalSkip::Unsupported(_))
    ));
}

#[test]
fn only_an_optimizer_restoration_passes_the_joined_key_proof_to_hash_costing() {
    let mut f = Fixture::new(8192, 6144);
    let lookup = TableRef::bare("items");
    f.pg.relations.get_mut(&lookup).unwrap().pages = 100_000.0;
    f.pg.total_table_pages = Some(100_100.0);
    f.pg.work_mem_bytes = 65_536;
    f.pg.hash_mem_multiplier = 1.0;
    let events = TableRef::bare("events");
    f.pg.unique_btrees.insert(
        events.clone(),
        [(
            "events_key".into(),
            PgUniqueBTree {
                column: "id".into(),
                pages: 32.0,
                rows: 8192.0,
                tree_height: None,
            },
        )]
        .into(),
    );
    let logical = f.join(BinaryOp::Eq, false, false);
    let (winner, _) = selected(f.plan(logical, OPTIONS, MAX_COMPARISONS));
    let restored = winner.root();
    assert!(matches!(
        restored.get(&f.ctx.query),
        OperatorData::Projection(_)
    ));

    let mut plan = crate::PlannedQuery::new(f.ctx.query, Arc::clone(f.ctx.analyses.catalog()));
    let q = &mut plan.query;
    let id = ColumnData::new("id", DataType::Int32).add(q);
    let seed = OperatorData::Scan(Scan {
        execution: Execution::Physical {
            method: ScanMethod::Sequential {
                parallel_aware: false,
            },
            parallelism: NonZeroUsize::MIN,
        },
        table: events,
        columns: vec![id],
    })
    .add(q);
    let ordinary = restored.get(q).clone().add(q);
    let left = ExprData::ColumnRef(id).add(q);
    let right = ExprData::ColumnRef(f.lookup_key).add(q);
    let on = ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    }
    .add(q);
    let keys = vec![(left, right)];
    let [with_restoration, with_ordinary] = [restored, ordinary].map(|inner| {
        serial_join(
            seed,
            inner,
            on,
            JoinMethod::Hash {
                keys: keys.clone(),
                build: HashBuild::Private,
            },
        )
        .add(q)
    });
    let model = PostgresCostModel::new(&f.pg)
        .unwrap()
        .with_estimated_heights();
    let hash = model.cost_plan(&plan, with_restoration).unwrap();
    let other = model.cost_plan(&plan, with_ordinary).unwrap();
    assert_eq!(hash.get(restored), winner.get(restored));
    let proved = hash.get(with_restoration).unwrap().cost.first.startup;
    let unproved = other.get(with_ordinary).unwrap().cost.first.startup;
    assert!(proved < 1e10);
    assert_eq!(unproved, proved + 1e10);

    #[cfg(feature = "serde")]
    {
        let serialized = serde_json::to_string(&plan.query).unwrap();
        let round_trip = crate::PlannedQuery::new(
            serde_json::from_str(&serialized).unwrap(),
            Arc::clone(&plan.catalog),
        );
        assert_eq!(
            hash,
            model.cost_plan(&round_trip, with_restoration).unwrap()
        );
    }
}

#[test]
fn broad_inputs_and_missing_storage_keep_the_original_alternatives() {
    let mut skewed = Fixture::new(100_000, 2);
    let root = skewed.join(BinaryOp::Eq, false, false);
    let (cost, _) = selected(skewed.plan(root, OPTIONS, MAX_COMPARISONS));
    assert!(matches!(
        cost.root().get(&skewed.ctx.query),
        OperatorData::Projection(_)
    ));

    let mut broad = Fixture::new(100_000, 75_000);
    let root = broad.join(BinaryOp::Eq, false, false);
    let (cost, _) = selected(broad.plan(root, OPTIONS, MAX_COMPARISONS));
    assert!(matches!(
        cost.root().get(&broad.ctx.query),
        OperatorData::Join(Join {
            execution: Execution::Physical {
                method: JoinMethod::Hash { .. },
                ..
            },
            ..
        })
    ));

    let mut small = Fixture::new(8, 2);
    let root = small.join(BinaryOp::Eq, false, false);
    let measured_only = SearchOptions {
        estimated_heights: false,
        ..OPTIONS
    };
    let (cost, count) = selected(small.plan(root, measured_only, MAX_COMPARISONS));
    assert!(matches!(
        cost.root().get(&small.ctx.query),
        OperatorData::Join(_)
    ));
    let index = &mut small
        .pg
        .unique_btrees
        .get_mut(&TableRef::bare("items"))
        .unwrap()
        .get_mut("items_pkey")
        .unwrap();
    assert_eq!(index.tree_height, None);
    index.pages = 1.0;
    let (_, invalid_pages_count) = selected(small.plan(root, OPTIONS, MAX_COMPARISONS));
    assert_eq!(count, invalid_pages_count);
    small.pg.total_table_pages = None;
    add_index(&mut small.pg, Some(1));
    let (cost, missing_pages_count) = selected(small.plan(root, OPTIONS, count));
    assert_eq!(count, missing_pages_count);
    assert!(matches!(
        cost.root().get(&small.ctx.query),
        OperatorData::Join(_)
    ));
}
