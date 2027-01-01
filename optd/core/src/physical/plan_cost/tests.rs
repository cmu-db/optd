use super::*;
use crate::physical::{
    Cost, CostContext, ExecutionCost, HashBuild, InputEstimate, JoinMethod, ScanMethod,
};
use crate::{
    BinaryOp, ColumnData, ConstScan, CrossProduct, ExprData, Gather, Join, JoinType, MemoryCatalog,
    Output, QueryContext, ScalarValue, Scan, TableRef, TableStatistics,
};
use arrow_schema::{DataType, Field, Schema};
use std::cell::RefCell;
use std::num::NonZeroUsize;

const ONE: NonZeroUsize = NonZeroUsize::MIN;
const SERIAL: Execution = Execution::Physical {
    method: (),
    parallelism: ONE,
};

#[derive(Default)]
struct Model {
    calls: RefCell<Vec<(f64, Option<NonZeroUsize>)>>,
}

impl CostModel for Model {
    fn cost(
        &self,
        operator: &OperatorData,
        inputs: &[InputEstimate<'_>],
        _output: &CardinalityProfile,
        context: &CostContext<'_>,
    ) -> CostResult<ExecutionCost> {
        context.validate(operator, inputs)?;
        self.calls
            .borrow_mut()
            .push((context.expected_loops, context.workers_planned));
        let mut first = 10.0;
        let mut rescan = 2.0;
        for (index, input) in inputs.iter().enumerate() {
            let loops = match operator {
                OperatorData::Join(join)
                    if index == 1
                        && matches!(
                            join.execution,
                            Execution::Physical {
                                method: JoinMethod::NestedLoop,
                                ..
                            }
                        ) =>
                {
                    inputs[0].rows
                }
                _ => 1.0,
            };
            if loops > 0.0 {
                first += input.cost.first.total + (loops - 1.0) * input.cost.rescan.total;
                rescan += loops * input.cost.rescan.total;
            }
        }
        Ok(ExecutionCost {
            first: Cost {
                startup: 1.0,
                total: first,
            },
            rescan: Cost {
                startup: 0.0,
                total: rescan,
            },
        })
    }
}

fn plan() -> PlannedQuery {
    PlannedQuery::new(
        QueryContext::new(),
        Arc::new(MemoryCatalog::new("memory", "public")),
    )
}

fn values(query: &mut QueryContext, rows: usize) -> Operator {
    OperatorData::ConstScan(ConstScan {
        execution: SERIAL,
        columns: vec![],
        rows: vec![vec![]; rows],
    })
    .add(query)
}

fn nested_loop(query: &mut QueryContext, outer: Operator, inner: Operator) -> Operator {
    let on = ExprData::Literal(ScalarValue::Boolean(true)).add(query);
    OperatorData::Join(Join {
        execution: Execution::Physical {
            method: JoinMethod::NestedLoop,
            parallelism: ONE,
        },
        join_type: JoinType::Inner,
        on,
        outer,
        inner,
    })
    .add(query)
}

#[test]
fn inner_probes_use_outer_rows_but_keep_per_invocation_costs() {
    for (rows, first, rescan) in [(3, 34.0, 10.0), (0, 20.0, 4.0)] {
        let mut plan = plan();
        let outer = values(&mut plan.query, rows);
        let inner = values(&mut plan.query, 5);
        let root = nested_loop(&mut plan.query, outer, inner);
        let model = Model::default();
        let estimates = model.cost_plan(&plan, root).unwrap();
        assert_eq!(estimates.root(), root);
        assert_eq!(estimates.get(inner).unwrap().cost.first.total, 10.0);
        assert_eq!(estimates.get(inner).unwrap().cost.rescan.total, 2.0);
        assert_eq!(estimates.get(root).unwrap().cost.first.total, first);
        assert_eq!(estimates.get(root).unwrap().cost.rescan.total, rescan);
        assert_eq!(
            *model.calls.borrow(),
            [(1.0, None), (rows as f64, None), (1.0, None)]
        );
    }
}

#[test]
fn nested_inner_invocations_compose_once_per_level() {
    let mut plan = plan();
    let q = &mut plan.query;
    let outer = values(q, 3);
    let middle = values(q, 5);
    let inner = values(q, 7);
    let repeated = nested_loop(q, middle, inner);
    let root = nested_loop(q, outer, repeated);
    let model = Model::default();
    model.cost_plan(&plan, root).unwrap();
    assert_eq!(
        *model.calls.borrow(),
        [
            (1.0, None),
            (3.0, None),
            (15.0, None),
            (3.0, None),
            (1.0, None)
        ]
    );
}

#[test]
fn parallel_equijoin_divides_outer_rows_but_not_private_build() {
    let mut plan = plan();
    let query = &mut plan.query;
    let table = TableRef::bare("t");
    plan.catalog
        .create_table(
            table.clone(),
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            None,
        )
        .unwrap();
    plan.catalog
        .set_table_statistics(
            table.clone(),
            TableStatistics {
                row_count: Some(120),
                size_bytes: None,
                column_statistics: Default::default(),
                constraints: Default::default(),
            },
        )
        .unwrap();
    let parallelism = NonZeroUsize::new(3).unwrap();
    let mut scan = |parallel_aware| {
        let id = ColumnData::new("id", DataType::Int64).add(query);
        let node = OperatorData::Scan(Scan {
            table: table.clone(),
            columns: vec![id],
            execution: Execution::Physical {
                method: ScanMethod::Sequential { parallel_aware },
                parallelism,
            },
        })
        .add(query);
        (node, ExprData::ColumnRef(id).add(query))
    };
    let (outer, left) = scan(true);
    let (inner, right) = scan(false);
    let on = ExprData::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    }
    .add(query);
    let input = OperatorData::Join(Join {
        execution: Execution::Physical {
            method: JoinMethod::Hash {
                keys: vec![(left, right)],
                build: HashBuild::Private,
            },
            parallelism,
        },
        join_type: JoinType::Inner,
        on,
        outer,
        inner,
    })
    .add(query);
    let workers_planned = NonZeroUsize::new(2).unwrap();
    let root = OperatorData::Gather(Gather {
        input,
        workers_planned,
    })
    .add(query);
    let model = Model::default();
    let costs = model.cost_plan(&plan, root).unwrap();
    assert_eq!(costs.get(outer).unwrap().rows, 40.0);
    assert_eq!(costs.get(inner).unwrap().rows, 120.0);
    assert_eq!(costs.get(input).unwrap().width, 16.0);
    assert_eq!(
        costs.get(input).unwrap().rows * 3.0,
        costs.get(root).unwrap().rows
    );
    assert_eq!(costs.get(root).unwrap().cost.first.total, 40.0);
    let worker = (1.0, Some(workers_planned));
    assert_eq!(*model.calls.borrow(), [worker, worker, worker, (1.0, None)]);

    // A repeated hash join passes the enclosing count to both children.
    let driver = values(&mut plan.query, 3);
    let repeated = nested_loop(&mut plan.query, driver, root);
    let model = Model::default();
    model.cost_plan(&plan, repeated).unwrap();
    let worker = (3.0, Some(workers_planned));
    assert_eq!(
        *model.calls.borrow(),
        [
            (1.0, None),
            worker,
            worker,
            worker,
            (3.0, None),
            (1.0, None)
        ]
    );
}

#[test]
fn default_model_shares_equal_loop_counts_across_different_nesting() {
    let mut plan = plan();
    let q = &mut plan.query;
    let shared = values(q, 3);
    let a = values(q, 2);
    let b = values(q, 2);
    let singleton = values(q, 1);
    let outer = nested_loop(q, a, shared);
    let wrapped = nested_loop(q, singleton, shared);
    let inner = nested_loop(q, b, wrapped);
    let root = OperatorData::CrossProduct(CrossProduct {
        execution: SERIAL,
        outer,
        inner,
    })
    .add(q);
    let model = Model::default();
    let estimates = model.cost_plan(&plan, root).unwrap();
    assert_eq!(estimates.nodes().len(), 8);
    assert_eq!(model.calls.borrow().len(), 8);
    assert_eq!(estimates.get(shared).unwrap().cost.first.total, 10.0);
}

#[test]
fn sharing_requires_matching_repetitions_and_worker_requests() {
    let mut plan = plan();
    let shared = values(&mut plan.query, 3);
    let root = nested_loop(&mut plan.query, shared, shared);
    let model = Model::default();
    assert_eq!(
        model.cost_plan(&plan, root),
        Err(CostError::ConflictingContext(shared))
    );
    let gathered = OperatorData::Gather(Gather {
        input: shared,
        workers_planned: ONE,
    })
    .add(&mut plan.query);
    let root = OperatorData::CrossProduct(CrossProduct {
        execution: SERIAL,
        outer: shared,
        inner: gathered,
    })
    .add(&mut plan.query);
    assert_eq!(
        model.cost_plan(&plan, root),
        Err(CostError::ConflictingContext(shared))
    );
    let root = OperatorData::CrossProduct(CrossProduct {
        execution: SERIAL,
        outer: shared,
        inner: shared,
    })
    .add(&mut plan.query);
    let model = Model::default();
    let costs = model.cost_plan(&plan, root).unwrap();
    assert_eq!(costs.nodes().len(), 2);
    assert_eq!(model.calls.borrow().len(), 2);
    assert_eq!(costs.get(root).unwrap().cost.first.total, 30.0);
}

#[test]
fn invalid_proposals_and_logical_subtrees_are_not_priced() {
    let mut plan = plan();
    let input = plan.query.add_scan(TableRef::bare("logical"), vec![]);
    let output = OperatorData::Output(Output {
        input,
        execution: SERIAL,
    });
    let root = output.clone().add(&mut plan.query);
    let model = Model::default();
    let context = CostContext::new(&plan.query, plan.catalog.as_ref());
    let stats = CardinalityProfile::unknown_for_columns(1.0, []);
    assert_eq!(
        model.estimate(&output, &[], &stats, &context),
        Err(CostError::InvalidArity {
            expected: 1,
            actual: 0
        })
    );
    assert_eq!(
        model.cost_plan(&plan, root),
        Err(CostError::LogicalOperator)
    );
    assert_eq!(
        model.cost_plan(&plan, input),
        Err(CostError::LogicalOperator)
    );
    assert!(model.calls.borrow().is_empty());
}

#[test]
fn search_cannot_omit_the_root_or_overwrite_a_conflicting_estimate() {
    let mut plan = plan();
    let root = values(&mut plan.query, 1);
    let costs = Model::default().cost_plan(&plan, root).unwrap();
    let estimate = *costs.get(root).unwrap();
    assert_eq!(
        PlanCost::from_estimates(root, []),
        Err(CostError::MissingEstimate(root))
    );
    assert_eq!(
        PlanCost::from_estimates(root, [(root, estimate); 2]).unwrap(),
        costs
    );
    let other = NodeEstimate {
        rows: 2.0,
        ..estimate
    };
    assert_eq!(
        PlanCost::from_estimates(root, [(root, estimate), (root, other)]),
        Err(CostError::ConflictingContext(root))
    );
}

#[test]
fn one_model_call_per_node_and_no_ir_growth() {
    fn tree(query: &mut QueryContext, depth: usize) -> Operator {
        if depth == 0 {
            return values(query, 1);
        }
        let outer = tree(query, depth - 1);
        let inner = tree(query, depth - 1);
        OperatorData::CrossProduct(CrossProduct {
            execution: SERIAL,
            outer,
            inner,
        })
        .add(query)
    }
    let mut plan = plan();
    let root = tree(&mut plan.query, 7);
    let counts = || {
        (
            plan.query.operator_count(),
            plan.query.expr_count(),
            plan.query.column_count(),
        )
    };
    let before = counts();
    let model = Model::default();
    let costs = model.cost_plan(&plan, root).unwrap();
    assert_eq!(counts(), before);
    assert_eq!(costs.nodes().len(), 255);
    assert_eq!(model.calls.borrow().len(), 255);
    assert_eq!(costs.get(root).unwrap().cost.first.total, 2550.0);
}
