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
