use super::*;
use crate::{ColumnStatistics, physical::postgres::PgHashKeyStats};

#[derive(Clone, Copy)]
struct Options {
    keep_payload: bool,
    fixed_payload_bytes: Option<i32>,
    exported_small_payload: Option<NonZeroU32>,
    block_size: u64,
    title_rows: usize,
    title_skew: PgHashKeyStats,
    free_work: bool,
    unknown_label_height: bool,
    reversed_probe_layout: Option<bool>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            keep_payload: false,
            fixed_payload_bytes: Some(1_024),
            exported_small_payload: None,
            block_size: 8_192,
            title_rows: 65_536,
            title_skew: PgHashKeyStats::Unique,
            free_work: false,
            unknown_label_height: false,
            reversed_probe_layout: None,
        }
    }
}

fn plan(
    options: Options,
    reverse: bool,
    budget: usize,
) -> (OptimizerContext, Operator, PhysicalDecision) {
    plan_with(options, budget, false, false, |widths| {
        let search = SearchOptions::default();
        if reverse {
            search.with_hash_reversal(widths)
        } else {
            search
        }
    })
}

fn plan_with(
    options: Options,
    budget: usize,
    estimate_heights: bool,
    unsupported_wrapper: bool,
    configure: impl FnOnce(HashColumnWidths) -> SearchOptions,
) -> (OptimizerContext, Operator, PhysicalDecision) {
    let mut q = QueryContext::new();
    let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
    let mut pg = PgPlanningMetadata {
        work_mem_bytes: 65_536,
        hash_mem_multiplier: 1.0,
        block_size_bytes: options.block_size,
        ..Default::default()
    };
    if options.free_work {
        pg.seq_page_cost = 0.0;
        pg.cpu_tuple_cost = 0.0;
        pg.cpu_operator_cost = 0.0;
    }
    let mut scan = |table: &str, rows, fields: &[(&str, DataType)]| {
        let table = TableRef::bare(table);
        let schema = Schema::new(
            fields
                .iter()
                .map(|(name, ty)| Field::new(*name, ty.clone(), false))
                .collect::<Vec<_>>(),
        );
        catalog
            .create_table(table.clone(), Arc::new(schema), None)
            .unwrap();
        catalog
            .set_table_statistics(
                table.clone(),
                TableStatistics {
                    row_count: Some(rows),
                    size_bytes: None,
                    column_statistics: [(
                        fields[0].0.to_owned(),
                        ColumnStatistics {
                            lower_bound: None,
                            upper_bound: None,
                            frequency: Some(rows),
                            distinct: Some(rows),
                            distribution: None,
                            sketches: None,
                        },
                    )]
                    .into(),
                    constraints: Default::default(),
                },
            )
            .unwrap();
        pg.relations.insert(
            table.clone(),
            PgRelationStats {
                rows: rows as f64,
                pages: (rows as f64 / 64.0).ceil(),
            },
        );
        let cols: Vec<_> = fields
            .iter()
            .map(|(name, ty)| ColumnData::new(*name, ty.clone()).add(&mut q))
            .collect();
        (q.add_scan(table, cols.clone()), cols)
    };
    let (a, small) = scan(
        "small",
        128,
        &[
            ("id", DataType::Int32),
            ("flag", DataType::Int32),
            (
                "payload",
                options
                    .fixed_payload_bytes
                    .map_or(DataType::Utf8, DataType::FixedSizeBinary),
            ),
        ],
    );
    let (b, labels) = scan("labels", 128, &[("label_id", DataType::Int32)]);
    let (title, titles) = scan(
        "title",
        options.title_rows,
        &[
            ("title_id", DataType::Int32),
            ("rating", DataType::Int32),
            ("text", DataType::FixedSizeBinary(256)),
        ],
    );
    if options.unknown_label_height {
        let labels = TableRef::bare("labels");
        pg.relations.get_mut(&labels).unwrap().pages = 4096.0;
        pg.total_table_pages = Some(pg.relations.values().map(|r| r.pages).sum());
        pg.unique_btrees.insert(
            labels,
            [(
                "labels_pkey".into(),
                PgUniqueBTree {
                    column: "label_id".into(),
                    pages: 16.0,
                    rows: 128.0,
                    tree_height: None,
                },
            )]
            .into(),
        );
    }
    pg.hash_keys.insert(
        TableRef::bare("title"),
        [("title_id".to_owned(), options.title_skew)].into(),
    );

    let mut predicate = |op, l, r| {
        ExprData::Binary {
            op,
            left: ExprData::ColumnRef(l).add(&mut q),
            right: ExprData::ColumnRef(r).add(&mut q),
        }
        .add(&mut q)
    };
    let lower = predicate(BinaryOp::Eq, small[0], labels[0]);
    let key = predicate(BinaryOp::Eq, small[0], titles[0]);
    let residual = predicate(BinaryOp::Lt, small[1], titles[1]);
    let on = ExprData::Nary {
        op: NaryOp::And,
        exprs: vec![key, residual],
    }
    .add(&mut q);
    let (pair, top) = match options.reversed_probe_layout {
        None => {
            let pair = joined(&mut q, a, b, lower);
            (pair, joined(&mut q, pair, title, on))
        }
        Some(false) => {
            let pair = joined(&mut q, b, a, lower);
            (pair, joined(&mut q, pair, title, on))
        }
        Some(true) => {
            let pair = joined(&mut q, a, title, on);
            (pair, joined(&mut q, b, pair, lower))
        }
    };
    let mut columns = vec![titles[0], labels[0], titles[0]];
    if options.keep_payload {
        columns.push(small[2]);
    }
    let root = OperatorData::Projection(Projection {
        input: top,
        columns,
        execution: Execution::Logical,
    })
    .add(&mut q);
    let output = if unsupported_wrapper {
        OperatorData::Limit(Limit {
            execution: Execution::Logical,
            fetch: Some(10),
            offset: 0,
            input: root,
        })
        .add(&mut q)
    } else {
        root
    };
    q.set_root(output);
    let originals = [output, root, top, pair, title, a, b].map(|o| (o, o.get(&q).clone()));
    let mut ctx = OptimizerContext::new(q, catalog);
    let planner = PostgresPhysicalPlanning {
        metadata: pg.clone(),
        required: RequiredProperties {
            comparison_budget: budget,
            ..Default::default()
        },
    };
    let widths = options
        .exported_small_payload
        .into_iter()
        .map(|width| (TableRef::bare("small"), [("payload".into(), width)].into()))
        .collect();
    let search = configure(widths);
    let selected_widths = search.hash_comparison.clone();
    let decision = run_planner_with_widths(
        &mut ctx,
        &pg,
        planner.with_options(search),
        estimate_heights,
        selected_widths.as_ref(),
    )
    .unwrap();
    for (op, data) in originals {
        assert_eq!(op.get(&ctx.query), &data);
    }
    assert_eq!(
        pg.hash_keys[&TableRef::bare("title")]["title_id"],
        options.title_skew
    );
    if options.unknown_label_height {
        assert_eq!(
            pg.unique_btrees[&TableRef::bare("labels")]["labels_pkey"].tree_height,
            None
        );
    }
    (ctx, output, decision)
}

fn selected(decision: PhysicalDecision) -> (PlanCost, usize) {
    let PhysicalDecision::Selected { cost, comparisons } = decision else {
        panic!("{decision:?}");
    };
    (cost, comparisons)
}

fn projection(query: &QueryContext, op: Operator) -> &Projection {
    let OperatorData::Projection(proj) = op.get(query) else {
        panic!("{:?}", op.get(query));
    };
    proj
}

fn join(query: &QueryContext, op: Operator) -> &Join {
    let OperatorData::Join(join) = op.get(query) else {
        panic!("{:?}", op.get(query));
    };
    join
}

#[test]
fn in_memory_bushy_swap_can_preserve_a_partial_outer_path() {
    let choose = |guard: bool, cap, parent: Option<bool>, workers: Option<usize>, calls: usize| {
        let mut q = QueryContext::new();
        let catalog = Arc::new(MemoryCatalog::new("memory", "public"));
        let mut pg = PgPlanningMetadata {
            max_parallel_workers_per_gather: cap,
            ..Default::default()
        };
        let mut scan = |name, rows, pages, wide| {
            let table = TableRef::bare(name);
            let mut fields = vec![Field::new("id", DataType::Int32, false)];
            let col = ColumnData::new("id", DataType::Int32).add(&mut q);
            let mut columns = vec![col];
            if wide {
                // Force a repeated inner by making both builds at the driver join spill.
                let ty = DataType::FixedSizeBinary(16 << 20);
                fields.push(Field::new("payload", ty.clone(), false));
                columns.push(ColumnData::new("payload", ty).add(&mut q));
            }
            let schema = Schema::new(fields);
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
                        size_bytes: None,
                        constraints: Default::default(),
                    },
                )
                .unwrap();
            pg.relations.insert(
                table.clone(),
                PgRelationStats {
                    rows: rows as f64,
                    pages,
                },
            );
            (q.add_scan(table, columns), col)
        };
        let (a, ak) = scan("fact", 1_000_000, 4096.0, false);
        let (b, bk) = scan("filter", 128, 1.0, false);
        let (c, ck) = scan("left", 8192, 128.0, false);
        let (d, dk) = scan("right", 4096, 64.0, false);
        let (e, ek) = scan("consumer", 2_000_000, 8192.0, calls > 1);
        let (driver, driver_key) = scan("driver", calls, 1.0, true);
        let mut eq = |l, r| {
            ExprData::Binary {
                op: BinaryOp::Eq,
                left: ExprData::ColumnRef(l).add(&mut q),
                right: ExprData::ColumnRef(r).add(&mut q),
            }
            .add(&mut q)
        };
        let ab = eq(ak, bk);
        let cd = eq(ck, dk);
        let ac = eq(ak, ck);
        let ae = eq(ak, ek);
        let driver_on = eq(driver_key, ek);
        let outer = joined(&mut q, a, b, ab);
        let inner = joined(&mut q, c, d, cd);
        let child = joined(&mut q, outer, inner, ac);
        let root = match parent {
            None => child,
            Some(false) => joined(&mut q, e, child, ae),
            Some(true) => joined(&mut q, child, e, ae),
        };
        let root = if calls > 1 {
            joined(&mut q, driver, root, driver_on)
        } else {
            root
        };
        q.set_root(root);
        let mut ctx = OptimizerContext::new(q, catalog);
        let mut options = SearchOptions::default().with_hash_comparison(Default::default());
        if guard {
            let overrides = workers
                .map(|n| (TableRef::bare("fact"), n))
                .into_iter()
                .collect();
            options = options.with_shared_build_guard(8 << 20, overrides);
        }
        let (cost, _) =
            selected(run_with_options(&mut ctx, &pg, Default::default(), options).unwrap());
        let selected = cost
            .nodes()
            .keys()
            .find_map(|op| match op.get(&ctx.query) {
                OperatorData::Join(j) if j.on == ac => Some(j),
                _ => None,
            })
            .unwrap();
        if calls > 1 {
            let root = join(&ctx.query, cost.root());
            assert!(matches!(
                root.execution,
                Execution::Physical {
                    method: JoinMethod::NestedLoop,
                    ..
                }
            ));
            assert_eq!(cost.get(root.outer).unwrap().rows, calls as f64);
        }
        (
            cost.get(selected.outer).unwrap().rows > cost.get(selected.inner).unwrap().rows,
            cost.get(cost.root()).unwrap().cost.first.total,
        )
    };
    for calls in [2, 10] {
        assert_eq!(
            choose(true, 4, Some(false), None, calls),
            choose(false, 4, Some(false), None, calls)
        );
    }
    let choose = |guard, cap, parent, workers| choose(guard, cap, parent, workers, 1).0;
    assert!(choose(true, 4, None, None));
    for parent in [Some(false), Some(true)] {
        assert!(choose(false, 4, parent, None));
        assert!(!choose(true, 4, parent, None));
        assert!(choose(true, 0, parent, None));
        assert!(choose(true, 4, parent, Some(0)));
        assert!(!choose(true, 4, parent, Some(2)));
    }
}

#[test]
fn exported_width_changes_the_projected_build_cost() {
    let run = |bytes| {
        let fixture = Options {
            keep_payload: true,
            fixed_payload_bytes: None,
            exported_small_payload: NonZeroU32::new(bytes),
            title_rows: 512,
            ..Options::default()
        };
        let (ctx, _, decision) = plan_with(fixture, MAX_COMPARISONS, false, false, |widths| {
            SearchOptions::default().with_hash_comparison(widths)
        });
        let (cost, _) = selected(decision);
        let q = &ctx.query;
        let root = projection(q, cost.root()).input;
        match root.get(q) {
            OperatorData::Projection(p) => cost.get(join(q, p.input).inner).unwrap().width,
            OperatorData::Join(j) => cost.get(j.inner).unwrap().width,
            other => panic!("unexpected root: {other:?}"),
        }
    };
    assert_eq!(run(16), 28.0);
    assert_eq!(run(1024), 8.0);
}

#[test]
fn compare_in_memory_builds_before_pruning_and_keep_output_ordinals() {
    let options = Options {
        title_rows: 512,
        ..Options::default()
    };
    let compare = |budget| {
        plan_with(options, budget, false, false, |widths| {
            SearchOptions::default().with_hash_comparison(widths)
        })
    };
    let (mut ctx, logical, decision) = compare(MAX_COMPARISONS);
    let (cost, count) = selected(decision);
    let q = &ctx.query;
    let output = projection(q, cost.root());
    assert_eq!(output.columns, projection(q, logical).columns);
    let swapped = projection(q, output.input).input;
    let top = join(q, swapped);
    let build = cost.get(top.inner).unwrap();
    let probe = cost.get(top.outer).unwrap();
    let pg = PgPlanningMetadata {
        work_mem_bytes: 65_536,
        hash_mem_multiplier: 1.0,
        ..Default::default()
    };
    assert_eq!(pg.hash_layout(build.rows, build.width, 0).batches, 1.0);
    assert_eq!(pg.hash_layout(probe.rows, probe.width, 0).batches, 1.0);
    assert!(build.rows < probe.rows);
    assert_eq!((build.width, probe.width), (12.0, 8.0));
    assert_eq!(cost.get(swapped).unwrap().cost.rescan.startup, 0.0);
    assert_eq!(
        ctx.analyses
            .get::<AvailableColumns>(q, cost.root())
            .unwrap(),
        output.columns
    );
    assert_eq!(selected(compare(count).2), (cost, count));
    assert_eq!(
        compare(count - 1).2,
        PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted { limit: count - 1 })
    );
}

#[test]
fn reverses_batched_title_to_one_batch_joined_build_and_retains_ordinals() {
    let (baseline, _, decision) = plan(Options::default(), false, MAX_COMPARISONS);
    let (baseline_cost, _) = selected(decision);
    let forward = projection(&baseline.query, baseline_cost.root()).input;
    let base = baseline_cost.get(forward).unwrap().cost;
    assert_eq!(base.first, base.rescan);
    let forward_join = join(&baseline.query, forward);
    assert!(
        matches!(forward_join.inner.get(&baseline.query), OperatorData::Scan(scan) if scan.table.table() == "title")
    );

    let (mut ctx, logical, decision) = plan(Options::default(), true, MAX_COMPARISONS);
    let (cost, _) = selected(decision); // The run helper also reprices this root independently.
    let output = projection(&ctx.query, cost.root());
    assert_eq!(output.columns, projection(&ctx.query, logical).columns);
    let restored = projection(&ctx.query, output.input);
    assert_eq!(restored.columns, [output.columns[1], output.columns[0]]);
    let reverse = join(&ctx.query, restored.input);
    assert_eq!(reverse.on, forward_join.on);
    let probe = projection(&ctx.query, reverse.outer);
    assert!(
        matches!(probe.input.get(&ctx.query), OperatorData::Scan(scan) if scan.table.table() == "title")
    );
    let build = projection(&ctx.query, reverse.inner);
    assert!(matches!(build.input.get(&ctx.query), OperatorData::Join(_)));
    assert!(
        build
            .columns
            .iter()
            .any(|c| c.get(&ctx.query).name == "flag")
    );
    assert!(
        probe
            .columns
            .iter()
            .any(|c| c.get(&ctx.query).name == "rating")
    );
    assert_eq!(cost.get(reverse.inner).unwrap().width, 12.0);
    let Execution::Physical {
        method: JoinMethod::Hash { keys, .. },
        ..
    } = &reverse.execution
    else {
        panic!("{:?}", reverse.execution);
    };
    let [(probe_key, build_key)] = keys.as_slice() else {
        panic!();
    };
    assert_eq!(
        probe_key.get(&ctx.query),
        &ExprData::ColumnRef(output.columns[0])
    );
    assert!(
        matches!(build_key.get(&ctx.query), ExprData::ColumnRef(c) if c.get(&ctx.query).name == "id")
    );
    let execution = cost.get(restored.input).unwrap().cost;
    assert_eq!(execution.rescan.startup, 0.0);
    assert_eq!(
        execution.first.total,
        execution.first.startup + execution.rescan.total
    );
    assert!(execution.first.total < base.first.total);
    assert_eq!(
        ctx.analyses
            .get::<AvailableColumns>(&ctx.query, cost.root())
            .unwrap(),
        output.columns
    );
}

fn assert_methods(ctx: &OptimizerContext, cost: &PlanCost, estimated: bool, reversed: bool) {
    let q = &ctx.query;
    let scan = |table: &str| {
        *cost
            .nodes()
            .keys()
            .find(|op| matches!(op.get(q), OperatorData::Scan(s) if s.table.table() == table))
            .unwrap()
    };
    let labels = scan("labels");
    let mut title = scan("title");
    let joins: Vec<_> = cost
        .nodes()
        .keys()
        .filter_map(|&op| match op.get(q) {
            OperatorData::Join(join) => Some((op, join)),
            _ => None,
        })
        .collect();
    assert_eq!(joins.len(), 2);
    let (_, lower) = joins.iter().find(|(_, j)| j.inner == labels).unwrap();
    let OperatorData::Scan(label_scan) = labels.get(q) else {
        unreachable!();
    };
    if estimated {
        assert!(matches!(
            lower.execution,
            Execution::Physical {
                method: JoinMethod::NestedLoop,
                ..
            }
        ));
        assert!(matches!(
            &label_scan.execution,
            Execution::Physical { method: ScanMethod::BTree(path), .. }
                if path.index.name == "labels_pkey"
        ));
    } else {
        assert_serial_scan(q, labels);
    }
    if reversed
        && let Some(&op) = cost
            .nodes()
            .keys()
            .find(|op| matches!(op.get(q), OperatorData::Projection(p) if p.input == title))
    {
        title = op;
    }
    let (top, upper) = joins
        .into_iter()
        .find(|(_, j)| j.outer == title || j.inner == title)
        .unwrap();
    assert!(matches!(
        upper.execution,
        Execution::Physical {
            method: JoinMethod::Hash { .. },
            ..
        }
    ));
    let execution = cost.get(top).unwrap().cost;
    if reversed {
        assert_eq!(upper.outer, title);
        assert_eq!(execution.rescan.startup, 0.0);
        assert_eq!(
            execution.first.total,
            execution.first.startup + execution.rescan.total
        );
    } else {
        assert_eq!(upper.inner, title);
        assert_eq!(execution.rescan, execution.first);
    }
}

#[test]
fn estimated_probe_and_hash_reversal_can_both_win_in_either_option_order() {
    let fixture = Options {
        unknown_label_height: true,
        ..Options::default()
    };
    let (ctx, _, off) = plan(fixture, false, MAX_COMPARISONS);
    assert_methods(&ctx, &selected(off).0, false, false);
    let (ctx, _, reversal) = plan(fixture, true, MAX_COMPARISONS);
    assert_methods(&ctx, &selected(reversal).0, false, true);
    let (ctx, _, heights) = plan_with(fixture, MAX_COMPARISONS, true, false, |_| {
        SearchOptions::default().with_estimated_heights()
    });
    let (heights, baseline_count) = selected(heights);
    assert_methods(&ctx, &heights, true, false);

    let both = |widths| {
        SearchOptions::default()
            .with_estimated_heights()
            .with_hash_reversal(widths)
    };
    let (ctx, _, combined) = plan_with(fixture, MAX_COMPARISONS, true, false, both);
    let (combined, full_count) = selected(combined);
    assert_methods(&ctx, &combined, true, true);
    let (_, _, other_order) = plan_with(fixture, MAX_COMPARISONS, true, false, |widths| {
        SearchOptions::default()
            .with_hash_reversal(widths)
            .with_estimated_heights()
    });
    assert_eq!(selected(other_order), (combined, full_count));

    assert!(full_count > baseline_count + 1);
    let (_, _, skipped) = plan_with(fixture, baseline_count - 1, true, false, both);
    assert_eq!(
        skipped,
        PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted {
            limit: baseline_count - 1,
        })
    );
    for limit in baseline_count..full_count {
        let (_, _, decision) = plan_with(fixture, limit, true, false, both);
        assert_eq!(selected(decision), (heights.clone(), limit));
    }
}

#[test]
fn projected_hash_search_keeps_the_original_root_for_subtree_advice() {
    let (ctx, logical, decision) =
        plan_with(Options::default(), MAX_COMPARISONS, false, true, |widths| {
            SearchOptions::default()
                .with_hash_comparison(widths)
                .with_join_subtree_fallback()
        });
    assert!(matches!(
        decision,
        PhysicalDecision::SelectedJoinSubtree { .. }
    ));
    assert_eq!(ctx.query.root(), Some(logical));
}

#[test]
fn fallback_can_use_both_policies_without_replacing_the_logical_root() {
    let fixture = Options {
        fixed_payload_bytes: Some(8),
        unknown_label_height: true,
        ..Options::default()
    };
    let (ctx, logical, decision) = plan_with(fixture, MAX_COMPARISONS, true, true, |widths| {
        SearchOptions::default()
            .with_hash_reversal(widths)
            .with_join_subtree_fallback()
            .with_estimated_heights()
    });
    let PhysicalDecision::SelectedJoinSubtree { cost, .. } = decision else {
        panic!("{decision:?}");
    };
    assert_eq!(ctx.query.root(), Some(logical));
    assert_methods(&ctx, &cost, true, true);
}

#[test]
fn scratch_reversed_probe_and_hash_reversal_can_win_in_the_same_tree() {
    for wraps_hash in [false, true] {
        let fixture = Options {
            // The enclosing ordinal restoration keeps all of its input columns live.
            fixed_payload_bytes: Some(if wraps_hash { 8 } else { 1_024 }),
            unknown_label_height: true,
            reversed_probe_layout: Some(wraps_hash),
            ..Options::default()
        };
        for (heights, bidirectional) in [(false, true), (true, false)] {
            let (ctx, _, decision) =
                plan_with(fixture, MAX_COMPARISONS, heights, false, |widths| {
                    let mut options = SearchOptions::default().with_hash_reversal(widths);
                    options.estimated_heights = heights;
                    options.bidirectional_index_probes = bidirectional;
                    options
                });
            let (cost, _) = selected(decision);
            assert!(
                !cost
                    .nodes()
                    .keys()
                    .any(|op| ctx.query.is_reversed_probe_projection(*op))
            );
        }
        let (ctx, _, probe_only) = plan_with(fixture, MAX_COMPARISONS, true, false, |_| {
            SearchOptions::default()
                .with_estimated_heights()
                .with_bidirectional_index_probes()
        });
        let (probe_only, baseline_count) = selected(probe_only);
        assert_methods(&ctx, &probe_only, true, false);
        let both = |widths| {
            SearchOptions::default()
                .with_estimated_heights()
                .with_bidirectional_index_probes()
                .with_hash_reversal(widths)
        };
        let (ctx, _, combined) = plan_with(fixture, MAX_COMPARISONS, true, false, both);
        let (cost, count) = selected(combined);
        assert_methods(&ctx, &cost, true, true);
        let restore = cost
            .nodes()
            .keys()
            .find(|op| ctx.query.is_reversed_probe_projection(**op));
        assert!(
            restore.is_some(),
            "ordinal restoration lost (wraps_hash={wraps_hash})"
        );
        assert!(count > baseline_count);
        let (_, _, limited) = plan_with(fixture, count - 1, true, false, both);
        assert_eq!(selected(limited), (probe_only, count - 1));
    }
}

#[test]
fn retains_baseline_if_no_strict_spill_avoidance() {
    for options in [
        Options {
            keep_payload: true,
            ..Options::default()
        },
        Options {
            title_rows: 256,
            ..Options::default()
        },
        Options {
            title_skew: PgHashKeyStats::MostCommon(0.75),
            ..Options::default()
        },
        Options {
            free_work: true,
            ..Options::default()
        },
    ] {
        let (_, _, off) = plan(options, false, MAX_COMPARISONS);
        let (_, _, on) = plan(options, true, MAX_COMPARISONS);
        assert_eq!(selected(on).0, selected(off).0);
    }
}

#[test]
fn rejects_a_single_batch_reverse_build_with_an_oversize_unknown_group() {
    let options = Options {
        keep_payload: true,
        fixed_payload_bytes: Some(600),
        block_size: 32_768,
        title_rows: 1 << 34,
        title_skew: PgHashKeyStats::MostCommon(0.75),
        ..Options::default()
    };
    let (ctx, _, off) = plan(options, false, MAX_COMPARISONS);
    let (off, count) = selected(off);
    let top = projection(&ctx.query, off.root()).input;
    assert!(matches!(
        join(&ctx.query, top).execution,
        Execution::Physical {
            method: JoinMethod::Hash { .. },
            ..
        }
    ));
    assert!(off.get(top).unwrap().cost.first.startup >= 1e10);
    let (_, _, on) = plan(options, true, MAX_COMPARISONS);
    assert_eq!(selected(on), (off, count));
}

#[test]
fn width_sidecar_keeps_opt_out_recost_rescan_and_budget() {
    let typed = Options {
        keep_payload: true,
        fixed_payload_bytes: None,
        ..Options::default()
    };
    let known = Options {
        exported_small_payload: NonZeroU32::new(32),
        ..typed
    };
    let wide = Options {
        exported_small_payload: NonZeroU32::new(1_024),
        ..typed
    };
    let (_, _, baseline) = plan(typed, false, MAX_COMPARISONS);
    let baseline = selected(baseline);
    let (_, _, wide_off) = plan(wide, false, MAX_COMPARISONS);
    assert_eq!(selected(wide_off), baseline);
    let (_, _, wide_on) = plan(wide, true, MAX_COMPARISONS);
    assert_eq!(selected(wide_on), baseline);
    let (typed_cost, typed_count) = selected(plan(typed, true, MAX_COMPARISONS).2);
    let (ctx, _, known_on) = plan(known, true, MAX_COMPARISONS);
    let (cost, count) = selected(known_on);
    assert_eq!((&cost, count), (&typed_cost, typed_count));
    assert_ne!(cost, baseline.0);
    let restored = projection(&ctx.query, projection(&ctx.query, cost.root()).input);
    assert_eq!(cost.get(restored.input).unwrap().cost.rescan.startup, 0.0);
    for limit in baseline.1..count {
        let (_, _, decision) = plan(known, true, limit);
        assert_eq!(selected(decision), (baseline.0.clone(), limit));
    }
}

#[test]
fn width_sidecar_vetoes_an_oversize_group_even_if_sizing_returns_one_batch() {
    let typed = Options {
        keep_payload: true,
        fixed_payload_bytes: None,
        block_size: 32_768,
        title_rows: 1 << 34,
        title_skew: PgHashKeyStats::MostCommon(0.75),
        ..Options::default()
    };
    let pg = PgPlanningMetadata {
        work_mem_bytes: 65_536,
        hash_mem_multiplier: 1.0,
        block_size_bytes: typed.block_size,
        ..Default::default()
    };
    // The reverse input has 12 live key/flag bytes and a 600-byte payload.
    assert_eq!(pg.hash_layout(128.0, 612.0, 0).batches, 1.0);
    assert!(pg.hash_group_overflows(128.0, 612.0));
    let baseline = selected(plan(typed, false, MAX_COMPARISONS).2);
    assert_ne!(selected(plan(typed, true, MAX_COMPARISONS).2).0, baseline.0);
    let known = Options {
        exported_small_payload: NonZeroU32::new(600),
        ..typed
    };
    assert_eq!(selected(plan(known, true, MAX_COMPARISONS).2), baseline);
}

#[test]
fn optional_budget_exhaustion_retains_the_baseline_after_partial_work() {
    let (_, _, baseline) = plan(Options::default(), false, MAX_COMPARISONS);
    let (baseline, baseline_count) = selected(baseline);
    let (_, _, enabled) = plan(Options::default(), true, MAX_COMPARISONS);
    let (enabled, enabled_count) = selected(enabled);
    assert!(enabled_count > baseline_count + 1);
    assert_ne!(enabled, baseline);
    for limit in baseline_count..enabled_count {
        let (_, _, decision) = plan(Options::default(), true, limit);
        let (cost, count) = selected(decision);
        assert_eq!(count, limit);
        assert_eq!(cost, baseline);
    }
    let (_, _, decision) = plan(Options::default(), true, baseline_count - 1);
    assert!(
        matches!(decision, PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted { limit }) if limit == baseline_count - 1)
    );
}
