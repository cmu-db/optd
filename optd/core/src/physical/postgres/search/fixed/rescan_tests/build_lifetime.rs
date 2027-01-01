use super::*;
use crate::{ColumnStatistics, PlannedQuery};
use std::sync::Arc;

fn scan(s: &mut Search<'_>, op: Operator, invocation: Invocation) -> Operator {
    let c = s.complete(op, invocation).ok().unwrap().pop().unwrap();
    s.append(c)
}

fn bound(
    s: &mut Search<'_>,
    lookup: Operator,
    on: crate::Expr,
    key: Column,
    invocation: Invocation,
) -> Operator {
    let mut probes = Vec::new();
    s.add_probes(
        lookup,
        ProbeRequest::NestedLoop {
            on,
            outer_columns: &[key],
        },
        invocation,
        &mut probes,
    )
    .ok()
    .unwrap();
    s.append(probes.pop().unwrap())
}

#[test]
fn sort_replays_only_when_its_input_is_independent() {
    use crate::{NullOrdering, Sort, SortDirection, SortKey};
    let (mut ctx, lookup, pk, mut pg) = items(1024);
    add_index(&mut pg, Some(1));
    pg.total_table_pages = Some(6000.);
    let q = &mut ctx.query;
    let a = ColumnData::new("id", DataType::Int32).add(q);
    let driver = q.add_scan(TableRef::bare("items"), vec![a]);
    let edge = eq(q, a, pk);
    let key = ExprData::ColumnRef(pk).add(q);
    let mut s = search(&mut ctx, &pg);
    let inv = Invocation::ROOT.for_inner(&JoinMethod::NestedLoop, 1024.);
    let outer = scan(&mut s, driver, Invocation::ROOT);
    for parameterized in [false, true] {
        let input = if parameterized {
            bound(&mut s, lookup, edge, a, inv)
        } else {
            scan(&mut s, lookup, Invocation::ROOT)
        };
        let inner = OperatorData::Sort(Sort {
            execution: Execution::Physical {
                method: (),
                parallelism: NonZeroUsize::MIN,
            },
            keys: vec![SortKey {
                expr: key,
                direction: SortDirection::Asc,
                nulls: NullOrdering::Last,
            }],
            input,
        })
        .add(s.query);
        let root = OperatorData::Join(Join {
            outer,
            inner,
            on: edge,
            join_type: JoinType::Inner,
            execution: Execution::Physical {
                method: JoinMethod::NestedLoop,
                parallelism: NonZeroUsize::MIN,
            },
        })
        .add(s.query);
        let plan = PlannedQuery::new(s.query.clone(), Arc::clone(s.analyses.catalog()));
        let costs = s.model.cost_plan(&plan, root).unwrap();
        let sort = costs.get(inner).unwrap().cost;
        assert_eq!(sort.first == sort.rescan, parameterized);
        assert_eq!(costs.get(input), Some(&s.estimate(input).ok().unwrap()));
    }
}

#[test]
fn repeated_hash_rejects_invalid_build_handles_before_analysis() {
    let (mut ctx, lookup, pk, pg) = items(2);
    let q = &mut ctx.query;
    let a = ColumnData::new("id", DataType::Int32).add(q);
    let driver = q.add_scan(TableRef::bare("items"), vec![a]);
    let edge = eq(q, a, pk);
    let mut s = search(&mut ctx, &pg);
    let outer = scan(&mut s, driver, Invocation::ROOT);
    let probe = scan(&mut s, lookup, Invocation::ROOT);
    let invalid = Operator(usize::MAX);
    let wrapped = OperatorData::Output(crate::Output {
        execution: Execution::Physical {
            method: (),
            parallelism: NonZeroUsize::MIN,
        },
        input: invalid,
    })
    .add(s.query);
    for inner in [invalid, wrapped] {
        let hash = OperatorData::Join(Join {
            outer: probe,
            inner,
            on: edge,
            join_type: JoinType::Inner,
            execution: Execution::Physical {
                method: JoinMethod::Hash {
                    keys: Vec::new(),
                    build: HashBuild::Private,
                },
                parallelism: NonZeroUsize::MIN,
            },
        })
        .add(s.query);
        let root = OperatorData::Join(Join {
            outer,
            inner: hash,
            on: edge,
            join_type: JoinType::Inner,
            execution: Execution::Physical {
                method: JoinMethod::NestedLoop,
                parallelism: NonZeroUsize::MIN,
            },
        })
        .add(s.query);
        let plan = PlannedQuery::new(s.query.clone(), Arc::clone(s.analyses.catalog()));
        assert_eq!(
            s.model.cost_plan(&plan, root),
            Err(CostError::InvalidOperator(invalid))
        );
    }
}

#[test]
fn parameterized_hash_build_must_repeat_even_if_it_fits() {
    let (mut ctx, lookup, pk, mut pg) = items(1024);
    add_index(&mut pg, Some(1));
    pg.total_table_pages = Some(6000.);
    let q = &mut ctx.query;
    let a = ColumnData::new("id", DataType::Int32).add(q);
    let b = ColumnData::new("id", DataType::Int32).add(q);
    let driver = q.add_scan(TableRef::bare("items"), vec![a]);
    let other = q.add_scan(TableRef::bare("items"), vec![b]);
    let edge = eq(q, a, pk);
    let key = eq(q, b, pk);
    let mut s = search(&mut ctx, &pg);
    let inv = Invocation::ROOT.for_inner(&JoinMethod::NestedLoop, 1024.);
    let outer = scan(&mut s, driver, Invocation::ROOT);
    let other = scan(&mut s, other, inv);
    let probe = bound(&mut s, lookup, edge, a, inv);
    let ExprData::Binary { left, right, .. } = *key.get(s.query) else {
        panic!()
    };
    let mut join = |outer, inner, on, method| {
        OperatorData::Join(Join {
            outer,
            inner,
            on,
            join_type: JoinType::Inner,
            execution: Execution::Physical {
                method,
                parallelism: NonZeroUsize::MIN,
            },
        })
        .add(s.query)
    };
    let hash = join(
        other,
        probe,
        key,
        JoinMethod::Hash {
            keys: vec![(left, right)],
            build: HashBuild::Private,
        },
    );
    let root = join(outer, hash, edge, JoinMethod::NestedLoop);
    let plan = PlannedQuery::new(s.query.clone(), Arc::clone(s.analyses.catalog()));
    let cost = s.model.cost_plan(&plan, root).unwrap();
    assert_eq!(cost.get(probe), Some(&s.estimate(probe).ok().unwrap()));
    let price = cost.get(hash).unwrap().cost;
    assert_eq!(price.first, price.rescan);
}

#[test]
fn reusable_build_charges_only_probes_that_execute() {
    check_build(1024, Placement::Inner);
    check_build(4096, Placement::Spill);
    check_build(1024, Placement::NestedInner);
    check_build(1, Placement::Inner);
}

#[test]
fn reusable_hash_replays_the_full_nested_probe_side() {
    check_build(1024, Placement::DeepProbe);
}

#[test]
fn repeated_loop_restarts_its_outer_hash() {
    check_build(1024, Placement::LoopOuter);
}

enum Placement {
    Inner,
    Spill,
    NestedInner,
    LoopOuter,
    DeepProbe,
}

fn check_build(rows: usize, placement: Placement) {
    let spill = matches!(placement, Placement::Spill);
    let nested = matches!(placement, Placement::NestedInner);
    let (mut ctx, lookup, pk, mut pg) = items(rows);
    let table = TableRef::bare("items");
    let catalog = ctx.analyses.catalog();
    let mut stats = catalog.table_by_ref(&table).unwrap().statistics.unwrap();
    stats.column_statistics.insert(
        "id".into(),
        ColumnStatistics {
            frequency: Some(rows),
            distinct: Some(rows),
            lower_bound: None,
            upper_bound: None,
            distribution: None,
            sketches: None,
        },
    );
    catalog.set_table_statistics(table, stats).unwrap();
    add_index(&mut pg, Some(1));
    pg.total_table_pages = Some(6000.);
    pg.work_mem_bytes = if spill { 65536 } else { 8 << 20 };
    pg.hash_mem_multiplier = 1.;
    let q = &mut ctx.query;
    let mut leaf = || {
        let key = ColumnData::new("id", DataType::Int32).add(q);
        (q.add_scan(TableRef::bare("items"), vec![key]), key)
    };
    let (a, ak) = leaf();
    let (b, bk) = leaf();
    let (d, dk) = leaf();
    let (e, ek) = leaf();
    let (f, fk) = leaf();
    let on = eq(q, dk, pk);
    let build = joined(q, d, lookup, on);
    let key = eq(q, bk, dk);
    let hash = joined(q, b, build, key);
    let edge = eq(q, ak, bk);
    let parent = joined(q, a, hash, edge);
    let top_on = eq(q, ek, ak);
    let top = joined(q, e, parent, top_on);
    let mut s = search(&mut ctx, &pg);
    let nl = JoinMethod::NestedLoop;
    let parent_inv = if nested {
        Invocation::ROOT.for_inner(&nl, rows as f64)
    } else {
        Invocation::ROOT
    };
    let repeated = parent_inv.for_inner(&nl, rows as f64);
    let a = scan(&mut s, a, parent_inv);
    let b = scan(&mut s, b, repeated);
    let d = scan(&mut s, d, repeated);
    let expected = if spill { repeated } else { parent_inv };
    let reference = bound(&mut s, lookup, on, dk, expected.for_inner(&nl, rows as f64));
    let probe = bound(&mut s, lookup, on, dk, repeated.for_inner(&nl, rows as f64));
    let child = s
        .implement_join(build, &nl, d, probe, repeated)
        .ok()
        .unwrap();
    let build = s.append(child);
    let OperatorData::Join(j) = hash.get(s.query).clone() else {
        panic!()
    };
    let [method, _] = s.join_methods(&j).ok().unwrap();
    let join = s
        .implement_join(hash, &method, b, build, repeated)
        .ok()
        .unwrap();
    let hash = s.append(join);
    if matches!(placement, Placement::LoopOuter | Placement::DeepProbe) {
        // A loop on the outside of the hash charges its startup on every call.
        let middle_on = eq(s.query, bk, ek);
        let middle = joined(s.query, hash, e, middle_on);
        let e = scan(&mut s, e, repeated.for_inner(&nl, rows as f64));
        let middle = s
            .implement_join(middle, &nl, hash, e, repeated)
            .ok()
            .unwrap();
        let middle = s.append(middle);
        let OperatorData::Join(j) = middle.get(s.query) else {
            panic!()
        };
        let OperatorData::Join(h) = j.outer.get(s.query) else {
            panic!()
        };
        let OperatorData::Join(build) = h.inner.get(s.query) else {
            panic!()
        };
        let restarted_probe = build.inner;
        if matches!(placement, Placement::LoopOuter) {
            let enclosing = joined(s.query, a, middle, edge);
            let top = s
                .implement_join(enclosing, &nl, a, middle, Invocation::ROOT)
                .ok()
                .unwrap();
            let top = s.append(top);
            let plan = PlannedQuery::new(s.query.clone(), Arc::clone(s.analyses.catalog()));
            let costs = s.model.cost_plan(&plan, top).unwrap();
            assert_eq!(
                costs.get(restarted_probe),
                Some(&s.estimate(probe).ok().unwrap())
            );
            assert_eq!(costs.get(top), Some(&s.estimate(top).ok().unwrap()));
            return;
        }

        // NL(A, Hash(NL(Hash(B, NL(D, P)), E), F)). Only F is
        // retained. Replaying the middle loop must still pay for D and P.
        let upper_on = eq(s.query, bk, fk);
        let upper = joined(s.query, middle, f, upper_on);
        let root = joined(s.query, a, upper, edge);
        let f = scan(&mut s, f, repeated);
        let OperatorData::Join(j) = upper.get(s.query).clone() else {
            panic!()
        };
        let [upper_method, _] = s.join_methods(&j).ok().unwrap();
        let upper = s
            .implement_join(upper, &upper_method, middle, f, repeated)
            .ok()
            .unwrap();
        let upper = s.append(upper);
        let root = s
            .implement_join(root, &nl, a, upper, Invocation::ROOT)
            .ok()
            .unwrap();
        let root = s.append(root);
        let plan = PlannedQuery::new(s.query.clone(), Arc::clone(s.analyses.catalog()));
        let costs = s.model.cost_plan(&plan, root).unwrap();
        assert_eq!(
            costs.get(restarted_probe),
            Some(&s.estimate(probe).ok().unwrap())
        );
        let upper_cost = costs.get(upper).unwrap().cost;
        let middle_cost = costs.get(middle).unwrap().cost;
        assert!(middle_cost.first.startup > 0.0);
        assert_eq!(middle_cost.rescan, middle_cost.first);
        let local_run = upper_cost.first.total
            - upper_cost.first.startup
            - (middle_cost.first.total - middle_cost.first.startup);
        assert!((upper_cost.rescan.total - middle_cost.rescan.total - local_run).abs() < 1e-6);
        assert_eq!(upper_cost.rescan.startup, middle_cost.rescan.startup);
        for (&op, estimate) in costs.nodes() {
            assert_eq!(estimate, &s.estimate(op).ok().unwrap());
        }
        return;
    }
    let outer = s
        .implement_join(parent, &nl, a, hash, parent_inv)
        .ok()
        .unwrap();
    let mut root = s.append(outer);
    if nested {
        let e = scan(&mut s, e, Invocation::ROOT);
        let node = s
            .implement_join(top, &nl, e, root, Invocation::ROOT)
            .ok()
            .unwrap();
        root = s.append(node);
    }
    let plan = PlannedQuery::new(s.query.clone(), Arc::clone(s.analyses.catalog()));
    let costs = s.model.cost_plan(&plan, root).unwrap();
    let OperatorData::Join(h) = hash.get(s.query) else {
        panic!()
    };
    let OperatorData::Join(inner) = h.inner.get(s.query) else {
        panic!()
    };
    let price = costs.get(hash).unwrap().cost;
    assert_eq!(price.first == price.rescan, spill);
    assert_eq!(
        costs.get(inner.inner).unwrap(),
        &s.estimate(reference).ok().unwrap(),
        "{rows} spill={spill} nested={nested}"
    );
    for (&op, estimate) in costs.nodes() {
        assert_eq!(estimate, &s.estimate(op).ok().unwrap());
    }
}
