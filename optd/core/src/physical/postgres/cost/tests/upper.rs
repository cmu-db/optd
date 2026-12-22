use super::*;
use crate::physical::{AggregateMethod, AggregateState, AggregateStrategy};
use crate::{
    AggregateExpr, AggregateFunction, Aggregation, ColumnData, ExprData, Gather, GatherMerge,
    MemoryCatalog, NullOrdering, Sort, SortDirection, SortKey, TableRef,
};
use arrow_schema::DataType;

#[test]
fn sort_spills_only_above_work_mem_and_replays_runs() {
    let metadata = PgPlanningMetadata {
        work_mem_bytes: 65536,
        ..Default::default()
    };
    let model = PostgresCostModel::new(&metadata).unwrap();
    let mut query = QueryContext::new();
    let key = ColumnData::new("key", DataType::Int32).add(&mut query);
    let input = query.add_scan(TableRef::bare("items"), vec![key]);
    let sort = OperatorData::Sort(Sort {
        execution: Execution::Physical {
            method: (),
            parallelism: NonZeroUsize::MIN,
        },
        input,
        keys: vec![SortKey {
            expr: ExprData::ColumnRef(key).add(&mut query),
            direction: SortDirection::Asc,
            nulls: NullOrdering::Last,
        }],
    });
    let catalog = MemoryCatalog::new("memory", "public");
    let context = CostContext::new(&query, &catalog);
    let statistics = CardinalityProfile::unknown_for_columns(2048.0, [key]);
    let price = |width| {
        model
            .cost(
                &sort,
                &[InputEstimate {
                    statistics: &statistics,
                    rows: 2048.0,
                    width,
                    cost: repeat(Cost {
                        startup: 0.0,
                        total: 10.0,
                    }),
                }],
                &statistics,
                &context,
            )
            .unwrap()
    };
    let memory = price(8.0);
    let disk = price(16.0);
    assert_cost(memory.first, 122.64, 127.76);
    assert_cost(memory.rescan, 0.0, 5.12);
    assert_cost(disk.first, 157.64, 162.76);
    assert_cost(disk.rescan, 0.0, 15.12);
}

#[test]
fn pg19_grouped_sum_prices_partial_states_before_final_groups() {
    let metadata = PgPlanningMetadata::default();
    let model = PostgresCostModel::new(&metadata).unwrap();
    let mut query = QueryContext::new();
    let region = ColumnData::new("region", DataType::Int32).add(&mut query);
    let amount = ColumnData::new("amount", DataType::Int32).add(&mut query);
    let total = ColumnData::new("total", DataType::Int64).add(&mut query);
    let key = ExprData::ColumnRef(region).add(&mut query);
    let sum = AggregateExpr::Func {
        func: AggregateFunction::Sum,
        arg: ExprData::ColumnRef(amount).add(&mut query),
        distinct: false,
    };
    let state = AggregateState::new(&mut query, total, sum.clone(), DataType::Int64).unwrap();
    let workers_planned = NonZeroUsize::new(2).unwrap();
    let degree = NonZeroUsize::new(3).unwrap();
    let serial = NonZeroUsize::MIN;
    let mut scan = |parallelism| {
        OperatorData::Scan(Scan {
            execution: Execution::Physical {
                method: ScanMethod::Sequential {
                    parallel_aware: parallelism == degree,
                },
                parallelism,
            },
            table: TableRef::bare("orders"),
            columns: vec![region, amount],
        })
        .add(&mut query)
    };
    let complete = scan(serial);
    let worker_scan = scan(degree);
    let aggregate = |input, stage, parallelism, expr| {
        OperatorData::Aggregation(Aggregation {
            execution: Execution::Physical {
                method: AggregateMethod {
                    strategy: AggregateStrategy::Hash,
                    stage,
                },
                parallelism,
            },
            input,
            keys: vec![key],
            aggregates: vec![expr],
        })
    };
    let single = aggregate(complete, AggregateStage::Single, serial, (total, sum));
    let partial = aggregate(
        worker_scan,
        AggregateStage::Partial,
        degree,
        state.partial(),
    )
    .add(&mut query);
    let gather = OperatorData::Gather(Gather {
        input: partial,
        workers_planned,
    })
    .add(&mut query);
    let final_stage = aggregate(gather, AggregateStage::Final, serial, state.finalize());
    let keys = vec![SortKey {
        expr: key,
        direction: SortDirection::Asc,
        nulls: NullOrdering::Last,
    }];
    let sort_states = |input| {
        OperatorData::Sort(Sort {
            execution: Execution::Physical {
                method: (),
                parallelism: degree,
            },
            input,
            keys: keys.clone(),
        })
    };
    let sort = sort_states(partial).add(&mut query);
    let resort = sort_states(sort).add(&mut query);
    let gather_resorted = OperatorData::Gather(Gather {
        input: resort,
        workers_planned,
    });
    let merge = OperatorData::GatherMerge(GatherMerge {
        input: sort,
        workers_planned,
        keys,
    });
    let catalog = MemoryCatalog::new("memory", "public");
    let context = CostContext::new(&query, &catalog);
    let worker = CostContext {
        workers_planned: Some(workers_planned),
        ..context
    };
    check_delivery(
        &query,
        &[
            &single,
            partial.get(&query),
            sort.get(&query),
            gather.get(&query),
            &merge,
            &final_stage,
        ],
    );
    let orders = CardinalityProfile::unknown_for_columns(113115.0, [region, amount]);
    let states = CardinalityProfile::unknown_for_columns(16.0, [region, state.column()]);
    let groups = CardinalityProfile::unknown_for_columns(16.0, [region, total]);
    let input = |rows, total| InputEstimate {
        statistics: &orders,
        rows,
        width: 8.0,
        cost: repeat(Cost {
            startup: 0.0,
            total,
        }),
    };
    let simple = model
        .estimate(&single, &[input(113115.0, 4298.0)], &groups, &context)
        .unwrap();
    assert_cost(simple.cost.first, 4863.58, 4863.74);

    // 2,048 groups require two batches or more at 64 KiB. One level of
    // partitioning writes and rereads the eight pages of input.
    let limited = PgPlanningMetadata {
        work_mem_bytes: 65536,
        hash_mem_multiplier: 1.0,
        ..Default::default()
    };
    let many_groups = CardinalityProfile::unknown_for_columns(2048.0, [region, total]);
    let spill = PostgresCostModel::new(&limited)
        .unwrap()
        .estimate(&single, &[input(2048.0, 10.0)], &many_groups, &context)
        .unwrap();
    assert_cost(spill.cost.first, 125.20, 161.68);
    assert_eq!(spill.cost.first, spill.cost.rescan);
    let grouped = model
        .estimate(
            partial.get(&query),
            &[input(47131.0, 2548.0)],
            &states,
            &worker,
        )
        .unwrap();
    assert_cost(grouped.cost.first, 2783.65, 2783.81);
    assert_eq!((grouped.rows, grouped.width), (16.0, 12.0));
    let sorted = model
        .estimate(
            sort.get(&query),
            &[grouped.as_input(&states)],
            &states,
            &worker,
        )
        .unwrap();
    assert_cost(sorted.cost.first, 2784.13, 2784.17);
    let merged = model
        .estimate(&merge, &[sorted.as_input(&states)], &states, &context)
        .unwrap();
    assert_eq!(merged.rows, 38.0);
    assert_cost(merged.cost.first, 3784.16, 3788.58);
    let gathered = model
        .estimate(
            gather.get(&query),
            &[grouped.as_input(&states)],
            &states,
            &context,
        )
        .unwrap();
    assert_eq!(gathered.rows, 38.0);
    let resorted = model
        .estimate(
            resort.get(&query),
            &[sorted.as_input(&states)],
            &states,
            &worker,
        )
        .unwrap();
    let collected = model
        .estimate(
            &gather_resorted,
            &[resorted.as_input(&states)],
            &states,
            &context,
        )
        .unwrap();
    assert_eq!(collected.rows, gathered.rows);
    let finalized = model
        .estimate(
            &final_stage,
            &[gathered.as_input(&states)],
            &groups,
            &context,
        )
        .unwrap();
    assert_eq!(finalized.rows, 16.0);
    assert_cost(finalized.cost.first, 3787.805, 3787.965);
}
