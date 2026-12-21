use super::*;
use crate::{
    AggregateExpr, AggregateFunction, Aggregation, AvailableColumns, ColumnData, ExprData,
    FreeColumns, MemoryCatalog, NullOrdering, Output, QueryContext, Relation, Scan, SortDirection,
    TableRef, UsedColumns, substrait,
};
use arrow_schema::DataType;
use std::sync::Arc;

fn sequential(ctx: &mut QueryContext, columns: Vec<crate::Column>) -> Operator {
    OperatorData::Scan(Scan {
        execution: Execution::Physical {
            method: ScanMethod::Sequential {
                parallel_aware: true,
            },
            parallelism: NonZeroUsize::MIN,
        },
        table: TableRef::bare("orders"),
        columns,
    })
    .add(ctx)
}

#[test]
fn rewiring_a_gather_appends_a_new_root_even_for_one_worker() {
    let mut ctx = QueryContext::new();
    let column = ColumnData::new("key", DataType::Int32).add(&mut ctx);
    let logical = ctx.add_scan(TableRef::bare("orders"), vec![column]);
    ctx.set_root(logical);
    let snapshot = ctx.pretty();
    let input = sequential(&mut ctx, vec![column]);
    let other = sequential(&mut ctx, vec![column]);
    let key = SortKey {
        expr: ExprData::ColumnRef(column).add(&mut ctx),
        direction: SortDirection::Asc,
        nulls: NullOrdering::Last,
    };
    let workers_planned = NonZeroUsize::MIN;
    for data in [
        OperatorData::Gather(Gather {
            input,
            workers_planned,
        }),
        OperatorData::GatherMerge(GatherMerge {
            input,
            workers_planned,
            keys: vec![key],
        }),
    ] {
        let root = data.add(&mut ctx);
        let old = root.get(&ctx).clone();
        assert_eq!(old.inputs(), [input]);
        assert_eq!(old.parallelism(), Some(NonZeroUsize::MIN));
        assert!(!old.is_logical());
        assert_eq!(old.clone().try_map_inputs(|_| Err("stop")), Err("stop"));
        let replacement = old.clone().map_inputs(|_| other).add(&mut ctx);
        assert_ne!(root, replacement);
        assert_eq!(replacement.get(&ctx).inputs(), [other]);
        assert_eq!(root.get(&ctx), &old);
    }
    assert_eq!(ctx.root(), Some(logical));
    assert_eq!(ctx.pretty(), snapshot);
    assert_eq!(logical.get(&ctx).parallelism(), None);
    substrait::to_plan(&ctx).unwrap();
    let mixed = OperatorData::Output(Output {
        execution: Execution::Logical,
        input,
    })
    .add(&mut ctx);
    ctx.set_root(mixed);
    assert!(matches!(
        substrait::to_plan(&ctx),
        Err(substrait::SubstraitError::UnsupportedRel(
            "physical operator"
        ))
    ));
}

fn stage(stage: AggregateStage) -> Execution<AggregateMethod> {
    Execution::Physical {
        method: AggregateMethod {
            strategy: AggregateStrategy::Plain,
            stage,
        },
        parallelism: NonZeroUsize::MIN,
    }
}

#[test]
fn final_aggregate_uses_only_matching_state_columns() {
    let mut ctx = QueryContext::new();
    let raw = ColumnData::new("amount", DataType::Int32).add(&mut ctx);
    let input = sequential(&mut ctx, vec![raw]);
    let output = ColumnData::new("average", DataType::Float64).add(&mut ctx);
    let avg = AggregateExpr::Func {
        func: AggregateFunction::Avg,
        arg: ExprData::ColumnRef(raw).add(&mut ctx),
        distinct: false,
    };
    let state = AggregateState::new(&mut ctx, output, avg.clone(), DataType::Binary).unwrap();
    let partial = OperatorData::Aggregation(Aggregation {
        execution: stage(AggregateStage::Partial),
        keys: vec![],
        aggregates: vec![state.partial()],
        input,
    })
    .add(&mut ctx);
    let gather = OperatorData::Gather(Gather {
        input: partial,
        workers_planned: NonZeroUsize::MIN,
    })
    .add(&mut ctx);
    let mut final_stage = Aggregation {
        execution: stage(AggregateStage::Final),
        keys: vec![],
        aggregates: vec![state.finalize()],
        input: gather,
    };
    final_stage.validate_states(&ctx).unwrap();
    let root = OperatorData::Aggregation(final_stage.clone()).add(&mut ctx);
    let mut analyses = ctx.analyze(Arc::new(MemoryCatalog::new("memory", "public")));
    assert_eq!(analyses.get::<UsedColumns>(&ctx, partial).unwrap(), [raw]);
    assert_eq!(
        analyses.get::<AvailableColumns>(&ctx, gather).unwrap(),
        [state.column()]
    );
    assert_eq!(
        analyses.get::<UsedColumns>(&ctx, root).unwrap(),
        [state.column()]
    );
    assert_eq!(
        analyses.get::<AvailableColumns>(&ctx, root).unwrap(),
        [output]
    );
    assert!(analyses.get::<FreeColumns>(&ctx, root).unwrap().is_empty());
    assert_eq!(state.column().get(&ctx).ty, DataType::Binary);
    assert_eq!(output.get(&ctx).ty, DataType::Float64);

    let other = AggregateState::new(&mut ctx, output, avg.clone(), DataType::Binary).unwrap();
    final_stage.aggregates = vec![other.finalize()];
    assert_eq!(
        final_stage.validate_states(&ctx),
        Err(AggregateStateError::MismatchedState(state.column()))
    );
    final_stage.aggregates = vec![(output, avg)];
    assert_eq!(
        final_stage.validate_states(&ctx),
        Err(AggregateStateError::InvalidStage)
    );

    #[cfg(feature = "serde")]
    {
        let snapshot = serde_json::to_string(&ctx).unwrap();
        let restored: QueryContext = serde_json::from_str(&snapshot).unwrap();
        for op in [input, partial, gather, root] {
            assert_eq!(op.get(&restored), op.get(&ctx));
        }
        let OperatorData::Aggregation(final_stage) = root.get(&restored) else {
            panic!()
        };
        final_stage.validate_states(&restored).unwrap();

        let mut invalid = serde_json::to_value(final_stage).unwrap();
        let binding = &mut invalid["aggregates"][0][1]["Final"];
        binding["aggregate"]["Func"]["func"] = serde_json::json!("Sum");
        let wrong_signature: Aggregation = serde_json::from_value(invalid.clone()).unwrap();
        assert_eq!(
            wrong_signature.validate_states(&ctx),
            Err(AggregateStateError::MismatchedState(state.column()))
        );
        invalid["aggregates"][0][1]["Final"]["ty"] = serde_json::json!("Int64");
        let wrong_type: Aggregation = serde_json::from_value(invalid).unwrap();
        assert_eq!(
            wrong_type.validate_states(&ctx),
            Err(AggregateStateError::InvalidColumn(state.column()))
        );
    }
}

#[test]
fn grouped_sum_accepts_sorted_partial_states_below_gather_merge() {
    let mut ctx = QueryContext::new();
    let region = ColumnData::new("region", DataType::Utf8).add(&mut ctx);
    let amount = ColumnData::new("amount", DataType::Int32).add(&mut ctx);
    let total = ColumnData::new("total", DataType::Int64).add(&mut ctx);
    let input = sequential(&mut ctx, vec![region, amount]);
    let key = ExprData::ColumnRef(region).add(&mut ctx);
    let sum = AggregateExpr::Func {
        func: AggregateFunction::Sum,
        arg: ExprData::ColumnRef(amount).add(&mut ctx),
        distinct: false,
    };
    let state = AggregateState::new(&mut ctx, total, sum.clone(), DataType::Int64).unwrap();
    let partial = OperatorData::Aggregation(Aggregation {
        execution: Execution::Physical {
            method: AggregateMethod {
                strategy: AggregateStrategy::Hash,
                stage: AggregateStage::Partial,
            },
            parallelism: NonZeroUsize::MIN,
        },
        input,
        keys: vec![key],
        aggregates: vec![state.partial()],
    })
    .add(&mut ctx);
    let keys = vec![SortKey {
        expr: key,
        direction: SortDirection::Asc,
        nulls: NullOrdering::Last,
    }];
    let execution = Execution::Physical {
        method: (),
        parallelism: NonZeroUsize::MIN,
    };
    let sort = crate::Sort {
        execution,
        keys: keys.clone(),
        input: partial,
    };
    let sorted = OperatorData::Sort(sort.clone()).add(&mut ctx);
    let merge = GatherMerge {
        input: sorted,
        workers_planned: NonZeroUsize::MIN,
        keys,
    };
    let mut final_stage = Aggregation {
        execution: Execution::Physical {
            method: AggregateMethod {
                strategy: AggregateStrategy::Sorted,
                stage: AggregateStage::Final,
            },
            parallelism: NonZeroUsize::MIN,
        },
        input: OperatorData::GatherMerge(merge.clone()).add(&mut ctx),
        keys: vec![key],
        aggregates: vec![state.finalize()],
    };
    assert_eq!(final_stage.validate_states(&ctx), Ok(()));
    final_stage.keys.clear();
    assert_eq!(
        final_stage.validate_states(&ctx),
        Err(AggregateStateError::MissingPartial)
    );
    final_stage.keys.push(key);
    let other = AggregateState::new(&mut ctx, total, sum, DataType::Int64).unwrap();
    final_stage.aggregates = vec![other.finalize()];
    assert!(matches!(
        final_stage.validate_states(&ctx),
        Err(AggregateStateError::MismatchedState(_))
    ));
    final_stage.aggregates = vec![state.finalize()];
    for invalid in [
        OperatorData::Sort(crate::Sort {
            execution: Execution::Logical,
            ..sort
        }),
        OperatorData::Projection(crate::Projection {
            execution,
            input: partial,
            columns: vec![region],
        }),
        OperatorData::Gather(Gather {
            input: partial,
            workers_planned: NonZeroUsize::MIN,
        }),
    ] {
        let input = invalid.add(&mut ctx);
        final_stage.input = OperatorData::GatherMerge(GatherMerge {
            input,
            ..merge.clone()
        })
        .add(&mut ctx);
        assert_eq!(
            final_stage.validate_states(&ctx),
            Err(AggregateStateError::MissingPartial)
        );
    }
}

#[cfg(feature = "serde")]
#[test]
fn named_logical_snapshots_without_execution_default_to_logical() {
    let ctx: QueryContext = serde_json::from_str(
        r#"{
        "root": 2, "columns": [], "exprs": [],
        "operators": [
            {"Scan": {"table": {"Bare": {"table": "t"}}, "columns": []}},
            {"Aggregation": {"keys": [], "aggregates": [], "input": 0}},
            {"Output": {"input": 1}}
        ]
    }"#,
    )
    .unwrap();
    let mut op = ctx.root().unwrap();
    for _ in 0..2 {
        assert!(op.get(&ctx).is_logical());
        op = op.get(&ctx).inputs()[0];
    }
    assert!(op.get(&ctx).is_logical());
    assert!(
        serde_json::from_str::<Execution>(r#"{"Physical":{"method":null,"parallelism":0}}"#)
            .is_err()
    );
}
