mod build_lifetime;

use super::super::tests::{add_index, eq, equality, filter, items, joined};
use super::super::*;
use crate::{
    AggregateExpr, AggregateFunction, Aggregation, ColumnData, OptimizerContext, ScalarValue,
};
use arrow_schema::DataType;

fn search<'a>(ctx: &'a mut OptimizerContext, pg: &'a PgPlanningMetadata) -> Search<'a> {
    Search {
        query: &mut ctx.query,
        analyses: &mut ctx.analyses,
        model: PostgresCostModel::new(pg).unwrap(),
        hash_reversal: None,
        compare_hash_builds: true,
        shared_guard: None,
        workers: None,
        bidirectional_index_probes: false,
        probe_rotation: false,
        delayed_probes: false,
        limit: MAX_COMPARISONS,
        comparisons: 0,
        estimates: HashMap::new(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Input {
    Estimate,
    Aggregate,
    LiteralPoint,
    BoundProbe,
}

#[test]
fn only_an_unproven_singleton_with_an_independent_inner_is_uncertain() {
    use Input::*;
    for input in [Estimate, Aggregate, LiteralPoint, BoundProbe] {
        let (mut ctx, scan, id, mut pg) = items(1);
        if matches!(input, LiteralPoint | BoundProbe) {
            add_index(&mut pg, Some(1));
        }
        let q = &mut ctx.query;
        let (outer, left) = match input {
            Aggregate => {
                let left = ColumnData::new("min", DataType::Int32).add(q);
                let min = AggregateExpr::Func {
                    func: AggregateFunction::Min,
                    arg: ExprData::ColumnRef(id).add(q),
                    distinct: false,
                };
                let agg = OperatorData::Aggregation(Aggregation {
                    execution: Execution::Logical,
                    input: scan,
                    keys: vec![],
                    aggregates: vec![(left, min)],
                })
                .add(q);
                (agg, left)
            }
            LiteralPoint => {
                let pred = equality(q, id, ScalarValue::Int32(42));
                (filter(q, scan, pred), id)
            }
            Estimate | BoundProbe => (scan, id),
        };
        let right = ColumnData::new("id", DataType::Int32).add(q);
        let inner = q.add_scan(TableRef::bare("items"), vec![right]);
        let on = eq(q, left, right);
        let root = joined(q, outer, inner, on);
        let mut s = search(&mut ctx, &pg);
        let candidates = s.complete(root, Invocation::ROOT).ok().unwrap();
        let op = candidates
            .iter()
            .find_map(|c| {
                let CandidateOperator::Stored(op) = c.operator else {
                    return None;
                };
                let OperatorData::Join(j) = op.get(s.query) else {
                    return None;
                };
                (matches!(
                    j.execution,
                    Execution::Physical {
                        method: JoinMethod::NestedLoop,
                        ..
                    }
                ) && s.is_point_lookup(j.outer) == (input == LiteralPoint)
                    && s.is_point_lookup(j.inner) == (input == BoundProbe))
                    .then_some(op)
            })
            .unwrap_or_else(|| panic!("missing {input:?} loop"));
        assert_eq!(
            s.has_uncertain_rescan(op).ok(),
            Some(input == Estimate),
            "{input:?}"
        );
    }
}

#[test]
fn delayed_probe_is_not_enumerated_under_an_estimated_singleton_loop() {
    use crate::{ColumnStatistics, TableStatistics};
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    let (mut ctx, lookup, pk, mut pg) = items(100_000);
    add_index(&mut pg, Some(1));
    pg.total_table_pages = Some(2_000.);
    // Only P is indexed. Give the X-P hash a measured key NDV so it
    // survives the child frontier, and make D selective before probing P.
    let events = TableRef::bare("events");
    let catalog = ctx.analyses.catalog();
    let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    catalog
        .create_table(events.clone(), Arc::new(schema), None)
        .unwrap();
    for table in [events.clone(), TableRef::bare("items")] {
        catalog
            .set_table_statistics(
                table,
                TableStatistics {
                    row_count: Some(100_000),
                    size_bytes: None,
                    column_statistics: [(
                        "id".into(),
                        ColumnStatistics {
                            lower_bound: Some(ScalarValue::Int32(1)),
                            upper_bound: Some(ScalarValue::Int32(100_000)),
                            frequency: Some(100_000),
                            distinct: Some(100_000),
                            distribution: None,
                            sketches: None,
                        },
                    )]
                    .into(),
                    constraints: Default::default(),
                },
            )
            .unwrap();
    }
    pg.relations.insert(
        events.clone(),
        crate::physical::postgres::PgRelationStats {
            rows: 100_000.,
            pages: 100.,
        },
    );
    let q = &mut ctx.query;
    let mut scan = || {
        let id = ColumnData::new("id", DataType::Int32).add(q);
        (q.add_scan(events.clone(), vec![id]), id)
    };
    let (outer, ok) = scan();
    let (driver, dk) = scan();
    let (other, fk) = scan();
    let pred = equality(q, dk, ScalarValue::Int32(42));
    let driver = filter(q, driver, pred);
    let edge = eq(q, pk, fk);
    let pair = joined(q, other, lookup, edge);
    let on = eq(q, dk, fk);
    let subtree = joined(q, driver, pair, on);
    let condition = eq(q, ok, dk);
    let mut s = search(&mut ctx, &pg);
    let mut outer = s
        .complete(outer, Invocation::ROOT)
        .ok()
        .unwrap()
        .pop()
        .unwrap();
    outer.estimate.rows = 1.;
    let outer = s.append(outer);
    assert!(
        !s.analyses
            .get::<crate::AtMostOneRow>(s.query, outer)
            .unwrap()
    );
    let invocation = Invocation::ROOT.for_inner(
        &JoinMethod::NestedLoop,
        s.estimate(outer).ok().unwrap().rows,
    );
    s.bidirectional_index_probes = true;
    s.probe_rotation = true;
    let pair_paths = s.join_inputs(pair, invocation, None).ok().unwrap();
    assert!(
        pair_paths.iter().any(|candidate| {
            let CandidateOperator::Stored(op) = candidate.operator else {
                return false;
            };
            matches!(
                op.get(s.query),
                OperatorData::Join(Join {
                    execution: Execution::Physical {
                        method: JoinMethod::Hash { .. },
                        ..
                    },
                    ..
                })
            )
        }),
        "the X-P hash must survive before delay can compete"
    );
    let mut enumerate = |delay, inside_loop: bool| {
        s.delayed_probes = delay;
        let before = s.comparisons;
        let bindings = [ok];
        let request = inside_loop.then_some(ProbeRequest::NestedLoop {
            on: condition,
            outer_columns: &bindings,
        });
        let paths = s.join_inputs(subtree, invocation, request).ok().unwrap();
        assert!(!paths.is_empty());
        assert_eq!(s.delayed_probes, delay);
        let delayed = paths.iter().any(|candidate| {
            let CandidateOperator::Stored(op) = candidate.operator else {
                return false;
            };
            let OperatorData::Projection(out) = op.get(s.query) else {
                return false;
            };
            let OperatorData::Join(last) = out.input.get(s.query) else {
                return false;
            };
            let OperatorData::Join(mid) = last.outer.get(s.query) else {
                return false;
            };
            let OperatorData::Scan(scan) = last.inner.get(s.query) else {
                return false;
            };
            let Execution::Physical {
                method: ScanMethod::BTree(path),
                ..
            } = &scan.execution
            else {
                return false;
            };
            last.on == edge
                && mid.on == on
                && matches!(
                    last.execution,
                    Execution::Physical {
                        method: JoinMethod::NestedLoop,
                        ..
                    }
                )
                && matches!(
                    mid.execution,
                    Execution::Physical {
                        method: JoinMethod::Hash { .. },
                        ..
                    }
                )
                && scan.columns == [pk]
                && path.bounds[0].predicate == edge
        });
        (delayed, s.comparisons - before)
    };
    assert!(!enumerate(false, false).0);
    assert!(
        enumerate(true, false).0,
        "expected (D hash X) loop P bound to X"
    );
    let (exposed, guarded_count) = enumerate(true, true);
    assert!(
        !exposed,
        "a singleton estimate must not expose a delayed inner"
    );
    assert_eq!(guarded_count, enumerate(false, true).1);
}

#[test]
fn outer_degree_rejects_spills_replication_and_independent_loops() {
    use crate::TableStatistics;
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;
    for (driver_rows, leader, probe) in [
        (1, true, None),
        (1, false, None),
        (1000, true, None),
        (1000, true, Some(Input::LiteralPoint)),
        (1000, true, Some(Input::BoundProbe)),
    ] {
        let (mut ctx, fast, fk, mut pg) = items(driver_rows);
        pg.parallel_leader_participation = leader;
        pg.parallel_setup_cost = 0.;
        pg.parallel_tuple_cost = 0.;
        pg.max_parallel_workers_per_gather = 4;
        let mut scan = |name, rows| {
            let table = TableRef::bare(name);
            let catalog = ctx.analyses.catalog();
            let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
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
            pg.relations.insert(
                table.clone(),
                crate::physical::postgres::PgRelationStats {
                    rows: rows as f64,
                    pages: 1.,
                },
            );
            let key = ColumnData::new("id", DataType::Int32).add(&mut ctx.query);
            (ctx.query.add_scan(table, vec![key]), key)
        };
        let (slow, sk) = scan("slow", 1000);
        let (private, pk) = scan("private", 1);
        let q = &mut ctx.query;
        let private = if let Some(input) = probe {
            add_index(&mut pg, Some(1));
            pg.total_table_pages = Some(2000.);
            let indexes = pg.unique_btrees.remove(&TableRef::bare("items")).unwrap();
            pg.unique_btrees.insert(TableRef::bare("private"), indexes);
            if input == Input::LiteralPoint {
                let pred = equality(q, pk, ScalarValue::Int32(42));
                filter(q, private, pred)
            } else {
                private
            }
        } else {
            private
        };
        let on = eq(q, fk, pk);
        let child = joined(q, fast, private, on);
        let root_on = eq(q, sk, fk);
        let forward = joined(q, slow, child, root_on);
        let reverse = joined(q, child, slow, root_on);
        let cap = NonZeroUsize::new(4).unwrap();
        let guard = SharedBuildGuard {
            min_scan_bytes: 8 << 20,
            overrides: [(TableRef::bare("slow"), 1), (TableRef::bare("items"), 4)].into(),
            outer_worker_cap: Some(cap),
        };
        let mut s = search(&mut ctx, &pg);
        let slow = s
            .complete(slow, Invocation::ROOT)
            .ok()
            .unwrap()
            .pop()
            .unwrap();
        let slow = s.append(slow);
        let mut tested = [false; 2];
        for path in s.complete(child, Invocation::ROOT).ok().unwrap() {
            let fast = s.append(path);
            let OperatorData::Join(j) = fast.get(s.query) else {
                continue;
            };
            let private = j.inner;
            let is_loop = matches!(
                j.execution,
                Execution::Physical {
                    method: JoinMethod::NestedLoop,
                    ..
                }
            );
            if let Some(input) = probe {
                if !is_loop || !s.is_point_lookup(private) {
                    continue;
                }
                let path = super::super::super::probe::ProbeInput::new(s.query, private).unwrap();
                let OperatorData::Scan(Scan {
                    execution:
                        Execution::Physical {
                            method: ScanMethod::BTree(index),
                            ..
                        },
                    ..
                }) = path.scan.get(s.query)
                else {
                    panic!()
                };
                if (index.bounds[0].predicate == on) != (input == Input::BoundProbe) {
                    continue;
                }
            }
            tested[usize::from(is_loop)] = true;
            let mut pair = Vec::new();
            for (root, outer, inner) in [(forward, slow, fast), (reverse, fast, slow)] {
                let OperatorData::Join(root_join) = root.get(s.query).clone() else {
                    panic!()
                };
                let [hash, _] = s.join_methods(&root_join).ok().unwrap();
                let mut candidate = s
                    .implement_join(root, &hash, outer, inner, Invocation::ROOT)
                    .ok()
                    .unwrap();
                // Isolate the placement decision from serial ranking and CE asymmetry.
                candidate.estimate.rows = 1.;
                candidate.estimate.cost.first.total = 1e6;
                candidate.estimate.cost.first.startup = 1e6 - 10.;
                pair.push(candidate);
            }
            for winner in [0, 1] {
                let choose = |s: &mut Search<'_>| {
                    s.prefer_outer_degree(&pair, winner, &guard, cap)
                        .ok()
                        .unwrap()
                };
                if is_loop {
                    let expected = if probe.is_some() { 1 } else { winner };
                    assert_eq!(choose(&mut s), expected, "{probe:?}");
                    continue;
                }
                assert_eq!(choose(&mut s), 1);
                if !leader && winner == 0 {
                    // Four workers without a leader replicate the serial build three times.
                    let old = s.estimates[&private];
                    s.estimates.get_mut(&private).unwrap().cost.first.total = 4.5;
                    assert_eq!(choose(&mut s), 1);
                    s.estimates.get_mut(&private).unwrap().cost.first.total = 6.;
                    assert_eq!(choose(&mut s), 0);
                    s.estimates.insert(private, old);
                }
                for op in [slow, fast, private] {
                    let old = s.estimates[&op];
                    s.estimates.get_mut(&op).unwrap().width = 1e9;
                    assert_eq!(choose(&mut s), winner);
                    s.estimates.insert(op, old);
                }
                let old = s.estimates[&private];
                s.estimates.get_mut(&private).unwrap().cost.first.total = 1e5;
                assert_eq!(choose(&mut s), winner);
                s.estimates.insert(private, old);
            }
        }
        assert_eq!(tested, [probe.is_none(), true], "{probe:?}");
    }
}

#[test]
fn nested_survivor_vetoes_pruning_on_total_not_startup() {
    for (total, credit, survivors) in [
        (100., Some(30.), 3), // tied with the preferred hash
        (99., Some(30.), 3),  // cheaper survivor
        (101., Some(30.), 2), // lower startup alone is insufficient
        (99., None, 1),       // excluded, not a survivor
    ] {
        for reverse in [false, true] {
            let (mut ctx, a, ak, mut pg) = items(1);
            pg.parallel_setup_cost = 0.;
            pg.parallel_tuple_cost = 0.;
            let q = &mut ctx.query;
            let bk = ColumnData::new("id", DataType::Int32).add(q);
            let ck = ColumnData::new("id", DataType::Int32).add(q);
            let b = q.add_scan(TableRef::bare("items"), vec![bk]);
            let c = q.add_scan(TableRef::bare("items"), vec![ck]);
            let ab = eq(q, ak, bk);
            let bc = eq(q, bk, ck);
            let child = joined(q, a, b, ab);
            let root = joined(q, c, child, bc);
            let mut s = search(&mut ctx, &pg);
            let guard = SharedBuildGuard {
                outer_worker_cap: None,
                min_scan_bytes: 0,
                overrides: Default::default(),
            };
            // Keep both hash directions and the loop until the parent comparison.
            let outer = s.complete(c, Invocation::ROOT).ok().unwrap().pop().unwrap();
            let outer = s.append(outer);
            let OperatorData::Join(parent) = root.get(s.query).clone() else {
                panic!()
            };
            let [hash, _] = s.join_methods(&parent).ok().unwrap();
            let mut batch = Vec::new();
            for input in s.complete(child, Invocation::ROOT).ok().unwrap() {
                let inner = s.append(input);
                let mut candidate = s
                    .implement_join(root, &hash, outer, inner, Invocation::ROOT)
                    .ok()
                    .unwrap();
                let (cost, cpu, startup) = match inner.get(s.query) {
                    OperatorData::Join(j)
                        if matches!(
                            j.execution,
                            Execution::Physical {
                                method: JoinMethod::NestedLoop,
                                ..
                            }
                        ) =>
                    {
                        (total, credit, 0.)
                    }
                    OperatorData::Join(_) => (90., None, 80.),
                    OperatorData::Projection(_) => (100., Some(30.), 80.),
                    _ => panic!(),
                };
                candidate.estimate.cost.first.total = cost;
                candidate.estimate.cost.first.startup = startup;
                candidate.partial_cpu = cpu;
                batch.push(candidate);
            }
            assert_eq!(batch.len(), 3);
            if reverse {
                batch.reverse();
            }
            let before = s.comparisons;
            s.prefer_shared_builds(&mut batch, &guard).ok().unwrap();
            assert_eq!(s.comparisons, before);
            assert_eq!(batch.len(), survivors, "{total} {credit:?} {reverse}");
        }
    }
}
