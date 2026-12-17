use super::*;
use crate::physical::{
    AggregateMethod, AggregateStage, AggregateState, AggregateStrategy, BTreeScan, IndexBound,
    IndexKey, IndexRef, ScanDirection,
};
use crate::{
    AggregateExpr, AggregateFunction, Aggregation, ColumnData, Gather, GatherMerge, NullOrdering,
    Scan, Selection, Sort, SortDirection, TableRef, test_analyses,
};
use arrow_schema::DataType;

fn degree(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

fn physical<M>(method: M, participants: usize) -> Execution<M> {
    Execution::Physical {
        method,
        parallelism: degree(participants),
    }
}

fn scan(ctx: &mut QueryContext, name: &str, participants: usize, aware: bool) -> (Operator, Expr) {
    let col = ColumnData::new(name, DataType::Int32).add(ctx);
    let op = OperatorData::Scan(Scan {
        execution: physical(
            ScanMethod::Sequential {
                parallel_aware: aware,
            },
            participants,
        ),
        table: TableRef::bare(name),
        columns: vec![col],
    })
    .add(ctx);
    (op, ExprData::ColumnRef(col).add(ctx))
}

fn collect(input: Operator, workers: usize) -> OperatorData {
    OperatorData::Gather(Gather {
        input,
        workers_planned: degree(workers),
    })
}

fn assert_invalid<T>(result: AnalysisResult<T>) {
    assert!(matches!(result, Err(AnalysisError::InvalidPhysicalPlan(_))));
}

#[test]
fn proposals_and_stored_nodes_agree_without_changing_the_logical_root() {
    let mut ctx = QueryContext::new();
    let logical = ctx.add_scan(TableRef::bare("logical"), vec![]);
    ctx.set_root(logical);
    let (serial, _) = scan(&mut ctx, "s", 1, false);
    let (partial, _) = scan(&mut ctx, "p", 3, true);
    let mut analyses = test_analyses(&ctx);
    assert_eq!(
        analyses
            .get::<PhysicalPropertiesAnalysis>(&ctx, logical)
            .unwrap(),
        None
    );
    assert_invalid(validate_root(&ctx, &mut analyses, logical));
    assert_eq!(
        validate_root(&ctx, &mut analyses, serial).unwrap().delivery,
        Delivery::Complete
    );
    assert_invalid(validate_root(&ctx, &mut analyses, partial));
    assert_invalid(derive_properties(&ctx, &mut analyses, &collect(serial, 1)));
    assert_invalid(derive_properties(&ctx, &mut analyses, &collect(partial, 1)));
    assert_invalid(derive_properties(&ctx, &mut analyses, &collect(partial, 4)));
    for workers in [2, 3] {
        let data = collect(partial, workers);
        let proposed = derive_properties(&ctx, &mut analyses, &data).unwrap();
        let root = data.add(&mut ctx);
        assert_eq!(proposed, validate_root(&ctx, &mut analyses, root).unwrap());
        assert_eq!(proposed.delivery, Delivery::Complete);
        assert_eq!(proposed.parallelism, degree(1));
        assert!(!proposed.worker_safe);
    }
    assert_eq!(ctx.root(), Some(logical));
}

#[test]
fn unknown_functions_never_authorize_even_one_worker() {
    let mut ctx = QueryContext::new();
    let (serial, _) = scan(&mut ctx, "serial", 1, false);
    let (worker, _) = scan(&mut ctx, "worker", 1, true);
    let call = ExprData::ScalarFunction {
        function: ScalarFunction::extension("unknown"),
        args: vec![],
    }
    .add(&mut ctx);
    let predicate = ExprData::Unary {
        op: crate::UnaryOp::Not,
        expr: call,
    }
    .add(&mut ctx);
    let filter = |input, n| {
        OperatorData::Selection(Selection {
            execution: physical((), n),
            predicate,
            input,
        })
    };
    let mut analyses = test_analyses(&ctx);
    assert!(
        !derive_properties(&ctx, &mut analyses, &filter(serial, 1))
            .unwrap()
            .worker_safe
    );
    assert_invalid(derive_properties(&ctx, &mut analyses, &filter(worker, 1)));
    assert_invalid(derive_properties(&ctx, &mut analyses, &filter(serial, 2)));
    assert!(derive_properties(&ctx, &mut analyses, &collect(worker, 1)).is_ok());
}

#[test]
fn hash_build_eligibility_depends_on_delivery_not_just_degree() {
    let mut ctx = QueryContext::new();
    for (participants, outer_partial, inner_partial, build, eligible) in [
        (1, false, false, HashBuild::Private, true),
        (1, false, false, HashBuild::Shared, false),
        (3, true, false, HashBuild::Private, true),
        (3, true, true, HashBuild::Private, false),
        (3, true, false, HashBuild::Shared, false),
        (3, true, true, HashBuild::Shared, true),
    ] {
        let (outer, a) = scan(&mut ctx, "a", participants, outer_partial);
        let (inner, b) = scan(&mut ctx, "b", participants, inner_partial);
        let on = ExprData::Binary {
            op: BinaryOp::Eq,
            left: b,
            right: a,
        }
        .add(&mut ctx);
        let mut join = Join {
            execution: physical(
                JoinMethod::Hash {
                    keys: vec![(a, b)],
                    build,
                },
                participants,
            ),
            join_type: JoinType::Inner,
            on,
            outer,
            inner,
        };
        let mut analyses = test_analyses(&ctx);
        let data = OperatorData::Join(join.clone());
        let result = derive_properties(&ctx, &mut analyses, &data);
        if eligible {
            let result = result.unwrap();
            assert_eq!(result.delivery == Delivery::Partial, outer_partial);
            assert!(result.ordering.is_empty());
            assert!(result.required_outer.is_empty());
        } else {
            assert_invalid(result);
        }
        join.execution = physical(
            JoinMethod::Hash {
                keys: vec![(b, a)],
                build,
            },
            participants,
        );
        assert_invalid(derive_properties(
            &ctx,
            &mut analyses,
            &OperatorData::Join(join),
        ));
    }
}

fn index_scan(
    ctx: &QueryContext,
    base: Operator,
    key: Expr,
    direction: ScanDirection,
    bounds: Vec<IndexBound>,
) -> OperatorData {
    let OperatorData::Scan(mut scan) = base.get(ctx).clone() else {
        panic!()
    };
    let Execution::Physical {
        method: ScanMethod::Sequential { parallel_aware },
        parallelism,
    } = scan.execution
    else {
        panic!()
    };
    scan.execution = physical(
        ScanMethod::BTree(Box::new(BTreeScan {
            index: IndexRef {
                name: "ordered".into(),
                keys: vec![IndexKey {
                    order: SortKey {
                        expr: key,
                        direction: SortDirection::Asc,
                        nulls: NullOrdering::Last,
                    },
                    collation: None,
                }],
            },
            direction,
            index_only: true,
            parallel_aware,
            bounds,
        })),
        parallelism.get(),
    );
    OperatorData::Scan(scan)
}

#[test]
fn backward_scan_reverses_nulls_and_only_compatible_merge_preserves_order() {
    let mut ctx = QueryContext::new();
    let (scan, expr) = scan(&mut ctx, "p4", 3, true);
    let input = index_scan(&ctx, scan, expr, ScanDirection::Backward, vec![]).add(&mut ctx);
    let expected = SortKey {
        expr,
        direction: SortDirection::Desc,
        nulls: NullOrdering::First,
    };
    let mut analyses = test_analyses(&ctx);
    let streams = properties(&ctx, &mut analyses, input).unwrap();
    assert_eq!(streams.delivery, Delivery::Partial);
    assert_eq!(streams.ordering, std::slice::from_ref(&expected));
    let gather = collect(input, 2).add(&mut ctx);
    assert!(
        validate_root(&ctx, &mut analyses, gather)
            .unwrap()
            .ordering
            .is_empty()
    );
    let merge = |keys| {
        OperatorData::GatherMerge(GatherMerge {
            input,
            workers_planned: degree(2),
            keys,
        })
    };
    let good = merge(vec![expected.clone()]).add(&mut ctx);
    let result = validate_root(&ctx, &mut analyses, good).unwrap();
    assert_eq!(result.delivery, Delivery::Complete);
    assert_eq!(result.ordering, std::slice::from_ref(&expected));
    for keys in [
        vec![],
        vec![SortKey {
            nulls: NullOrdering::Last,
            ..expected.clone()
        }],
        vec![SortKey {
            direction: SortDirection::Asc,
            ..expected.clone()
        }],
    ] {
        let data = merge(keys);
        assert_invalid(derive_properties(&ctx, &mut analyses, &data));
        let root = data.add(&mut ctx);
        assert_invalid(validate_root(&ctx, &mut analyses, root));
    }
}

#[test]
fn only_a_nested_loop_can_bind_its_inner_index_probe() {
    let mut ctx = QueryContext::new();
    let (outer, a) = scan(&mut ctx, "a", 1, false);
    let (base, b) = scan(&mut ctx, "b", 1, false);
    let on = ExprData::Binary {
        op: BinaryOp::Eq,
        left: a,
        right: b,
    }
    .add(&mut ctx);
    let bound = IndexBound {
        key: 0,
        predicate: on,
        recheck: false,
    };
    let probe = index_scan(&ctx, base, b, ScanDirection::Forward, vec![bound]);
    let inner = probe.add(&mut ctx);
    let mut analyses = test_analyses(&ctx);
    let properties = properties(&ctx, &mut analyses, inner).unwrap();
    let ExprData::ColumnRef(column) = a.get(&ctx) else {
        panic!()
    };
    assert_eq!(properties.required_outer, [*column].into());
    assert_invalid(validate_root(&ctx, &mut analyses, inner));
    let join = |outer, inner, method| {
        OperatorData::Join(Join {
            execution: physical(method, 1),
            join_type: JoinType::Inner,
            on,
            outer,
            inner,
        })
    };
    let valid = join(outer, inner, JoinMethod::NestedLoop).add(&mut ctx);
    assert!(
        validate_root(&ctx, &mut analyses, valid)
            .unwrap()
            .required_outer
            .is_empty()
    );
    assert_invalid(derive_properties(
        &ctx,
        &mut analyses,
        &join(inner, outer, JoinMethod::NestedLoop),
    ));
    assert_invalid(derive_properties(
        &ctx,
        &mut analyses,
        &join(
            outer,
            inner,
            JoinMethod::Hash {
                keys: vec![(a, b)],
                build: HashBuild::Private,
            },
        ),
    ));
    let bad = index_scan(
        &ctx,
        base,
        b,
        ScanDirection::Forward,
        vec![IndexBound { key: 1, ..bound }],
    );
    assert_invalid(derive_properties(&ctx, &mut analyses, &bad));
}

#[test]
fn gather_transports_states_but_only_a_matching_final_can_return_them() {
    let mut ctx = QueryContext::new();
    let (scan, arg) = scan(&mut ctx, "amount", 3, true);
    let output = ColumnData::new("avg", DataType::Float64).add(&mut ctx);
    let call = AggregateExpr::Func {
        func: AggregateFunction::Avg,
        arg,
        distinct: false,
    };
    let state = AggregateState::new(&mut ctx, output, call.clone(), DataType::Binary).unwrap();
    let another = AggregateState::new(&mut ctx, output, call.clone(), DataType::Binary).unwrap();
    let aggregate = |input, stage, degree, expr| {
        OperatorData::Aggregation(Aggregation {
            execution: physical(
                AggregateMethod {
                    stage,
                    strategy: AggregateStrategy::Plain,
                },
                degree,
            ),
            input,
            keys: vec![],
            aggregates: vec![expr],
        })
    };
    let partial = aggregate(scan, AggregateStage::Partial, 3, state.partial()).add(&mut ctx);
    let gather = collect(partial, 2).add(&mut ctx);
    let mut analyses = test_analyses(&ctx);
    assert_eq!(
        properties(&ctx, &mut analyses, gather).unwrap().delivery,
        Delivery::Complete
    );
    assert_invalid(validate_root(&ctx, &mut analyses, gather));
    let root = aggregate(gather, AggregateStage::Final, 1, state.finalize()).add(&mut ctx);
    assert!(validate_root(&ctx, &mut analyses, root).is_ok());
    for bad in [
        aggregate(gather, AggregateStage::Final, 1, another.finalize()),
        aggregate(partial, AggregateStage::Final, 3, state.finalize()),
        aggregate(scan, AggregateStage::Single, 3, (output, call)),
        OperatorData::Output(crate::Output {
            input: gather,
            execution: physical((), 1),
        }),
    ] {
        assert_invalid(derive_properties(&ctx, &mut analyses, &bad));
    }
}

#[test]
fn grouped_sum_sorts_partial_states_before_gather_merge() {
    let mut ctx = QueryContext::new();
    let region = ColumnData::new("region", DataType::Int32).add(&mut ctx);
    let amount = ColumnData::new("amount", DataType::Int32).add(&mut ctx);
    let output = ColumnData::new("sum", DataType::Int64).add(&mut ctx);
    let scan = OperatorData::Scan(Scan {
        execution: physical(
            ScanMethod::Sequential {
                parallel_aware: true,
            },
            3,
        ),
        table: TableRef::bare("orders"),
        columns: vec![region, amount],
    })
    .add(&mut ctx);
    let group = ExprData::ColumnRef(region).add(&mut ctx);
    let call = AggregateExpr::Func {
        func: AggregateFunction::Sum,
        arg: ExprData::ColumnRef(amount).add(&mut ctx),
        distinct: false,
    };
    let state = AggregateState::new(&mut ctx, output, call.clone(), DataType::Int64).unwrap();
    let other = AggregateState::new(&mut ctx, output, call, DataType::Int64).unwrap();
    let partial = OperatorData::Aggregation(Aggregation {
        execution: physical(
            AggregateMethod {
                stage: AggregateStage::Partial,
                strategy: AggregateStrategy::Hash,
            },
            3,
        ),
        input: scan,
        keys: vec![group],
        aggregates: vec![state.partial()],
    })
    .add(&mut ctx);
    let key = SortKey {
        expr: group,
        direction: SortDirection::Asc,
        nulls: NullOrdering::Last,
    };
    let sort = |key| {
        OperatorData::Sort(Sort {
            execution: physical((), 3),
            input: partial,
            keys: vec![key],
        })
    };
    let mut analyses = test_analyses(&ctx);
    let proposed = derive_properties(&ctx, &mut analyses, &sort(key.clone())).unwrap();
    assert_eq!(proposed.delivery, Delivery::Partial);
    let sorted = sort(key.clone()).add(&mut ctx);
    let merge = |key| {
        OperatorData::GatherMerge(GatherMerge {
            input: sorted,
            workers_planned: degree(2),
            keys: vec![key],
        })
    };
    let merged = merge(key.clone()).add(&mut ctx);
    let finalize = |input, participants, state: &AggregateState| {
        OperatorData::Aggregation(Aggregation {
            execution: physical(
                AggregateMethod {
                    stage: AggregateStage::Final,
                    strategy: AggregateStrategy::Sorted,
                },
                participants,
            ),
            input,
            keys: vec![group],
            aggregates: vec![state.finalize()],
        })
    };
    let root = finalize(merged, 1, &state).add(&mut ctx);
    let result = validate_root(&ctx, &mut analyses, root).unwrap();
    assert_eq!(result.delivery, Delivery::Complete);
    assert_eq!(result.ordering, std::slice::from_ref(&key));
    assert_invalid(validate_root(&ctx, &mut analyses, merged));
    let state_expr = ExprData::ColumnRef(state.column()).add(&mut ctx);
    for bad in [
        sort(SortKey {
            expr: state_expr,
            ..key.clone()
        }),
        merge(SortKey {
            nulls: NullOrdering::First,
            ..key
        }),
        finalize(sorted, 3, &state),
        finalize(merged, 1, &other),
        OperatorData::Output(crate::Output {
            execution: physical((), 1),
            input: merged,
        }),
    ] {
        assert_invalid(derive_properties(&ctx, &mut analyses, &bad));
    }
}

#[test]
fn pinned_context_computes_each_shared_handle_once() {
    let mut ctx = QueryContext::new();
    let (scan, _) = scan(&mut ctx, "t", 3, true);
    let a = collect(scan, 2).add(&mut ctx);
    let b = collect(scan, 3).add(&mut ctx);
    let mut analyses = test_analyses(&ctx);
    for _ in 0..10 {
        for root in [a, b] {
            validate_root(&ctx, &mut analyses, root).unwrap();
        }
    }
    let entry = analyses.registry_entry::<PhysicalPropertiesAnalysis>();
    let analysis = typed_analysis::<PhysicalPropertiesAnalysis>(&entry).unwrap();
    assert_eq!(
        *analysis.computations.borrow(),
        [(scan, 1), (a, 1), (b, 1)].into()
    );
}
