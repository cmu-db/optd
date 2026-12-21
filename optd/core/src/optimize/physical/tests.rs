use crate::physical::{
    BTreeScan, Cost, CostContext, CostModel, CostResult, ExecutionCost, IndexKey, IndexRef,
    InputEstimate, NodeEstimate, PlanCost, ScanDirection, ScanMethod,
};
use crate::{
    AnalysisContext, CardinalityProfile, Column, ColumnData, Execution, Expr, ExprData,
    NullOrdering, Operator, OperatorData, OperatorRewriteAdaptor, OptimizeError, OptimizeResult,
    OptimizerContext, Output, Pass, PassManager, PassResult, PhysicalDecision, PhysicalPlanner,
    PhysicalPlanningResult, PhysicalSkip, Projection, ProjectionElimination, QueryContext, Scan,
    Selection, SortDirection, SortKey, TableRef, test_optimizer_context,
};
use arrow_schema::DataType;
use std::{cell::Cell, num::NonZeroUsize, rc::Rc};

const SERIAL: Execution = Execution::Physical {
    method: (),
    parallelism: NonZeroUsize::MIN,
};

fn fixture() -> (OptimizerContext, Operator) {
    let mut query = QueryContext::new();
    let id = ColumnData::new("id", DataType::Int64).add(&mut query);
    let scan = query.add_scan(TableRef::bare("items"), vec![id]);
    query.set_root(scan);
    (test_optimizer_context(query), scan)
}

fn scan_with(scan: &Scan, method: ScanMethod) -> OperatorData {
    OperatorData::Scan(Scan {
        execution: Execution::Physical {
            method,
            parallelism: NonZeroUsize::MIN,
        },
        ..scan.clone()
    })
}

#[derive(Default)]
struct Prices {
    index: Cell<f64>,
    sequential_calls: Cell<usize>,
    index_calls: Cell<usize>,
}

impl CostModel for Prices {
    fn cost(
        &self,
        operator: &OperatorData,
        _inputs: &[InputEstimate<'_>],
        _output: &CardinalityProfile,
        _context: &CostContext<'_>,
    ) -> CostResult<ExecutionCost> {
        let OperatorData::Scan(Scan {
            execution: Execution::Physical { method, .. },
            ..
        }) = operator
        else {
            panic!("expected a physical scan");
        };
        let (counter, total) = match method {
            ScanMethod::Sequential { .. } => (&self.sequential_calls, 10.0),
            ScanMethod::BTree(_) => (&self.index_calls, self.index.get()),
        };
        counter.set(counter.get() + 1);
        let first = Cost {
            startup: 0.0,
            total,
        };
        Ok(ExecutionCost {
            first,
            rescan: first,
        })
    }
}

struct ScanPlanner(Rc<Prices>);

impl Pass for ScanPlanner {
    fn name(&self) -> &'static str {
        "scan_search"
    }
}

impl PhysicalPlanner for ScanPlanner {
    fn plan(
        &mut self,
        query: &mut QueryContext,
        analyses: &mut AnalysisContext,
        logical_root: Operator,
    ) -> OptimizeResult<PhysicalDecision> {
        let OperatorData::Scan(scan) = logical_root.get(query).clone() else {
            return Ok(PhysicalDecision::Skipped(PhysicalSkip::Unsupported(
                "not a scan".into(),
            )));
        };
        assert_eq!(scan.execution, Execution::Logical);
        let key = ExprData::ColumnRef(scan.columns[0]).add(query);
        let sequential = scan_with(
            &scan,
            ScanMethod::Sequential {
                parallel_aware: false,
            },
        );
        let index = scan_with(
            &scan,
            ScanMethod::BTree(Box::new(BTreeScan {
                index: IndexRef {
                    name: "items_id".into(),
                    keys: vec![IndexKey {
                        order: SortKey {
                            expr: key,
                            direction: SortDirection::Asc,
                            nulls: NullOrdering::Last,
                        },
                        collation: None,
                    }],
                },
                direction: ScanDirection::Forward,
                index_only: false,
                bounds: vec![],
                parallel_aware: false,
            })),
        );
        let output = CardinalityProfile::unknown_for_columns(12.0, scan.columns);
        let context = CostContext::new(query, analyses.catalog().as_ref());
        let price = |candidate| self.0.estimate(candidate, &[], &output, &context).unwrap();
        let seq_cost = price(&sequential);
        let index_cost = price(&index);
        let (winner, estimate) = if index_cost.cost.first.total < seq_cost.cost.first.total {
            (index, index_cost)
        } else {
            (sequential, seq_cost)
        };
        let root = winner.add(query);
        Ok(PhysicalDecision::Selected {
            cost: PlanCost::from_estimates(root, [(root, estimate)]).unwrap(),
            comparisons: 1,
        })
    }
}

#[test]
fn trace_retains_the_priced_winner_once_per_run_after_logical_rewrites() {
    let (mut ctx, scan) = fixture();
    let OperatorData::Scan(data) = scan.get(&ctx.query) else {
        unreachable!()
    };
    let projection = OperatorData::Projection(Projection {
        execution: Execution::Logical,
        input: scan,
        columns: data.columns.clone(),
    })
    .add(&mut ctx.query);
    ctx.query.set_root(projection);
    let prices = Rc::new(Prices::default());
    let mut manager = PassManager::new();
    manager.add_pass(OperatorRewriteAdaptor::new(ProjectionElimination));
    manager.add_physical_planner(ScanPlanner(prices.clone()));
    for (run, index_price, expected) in [(1, 4.0, 4.0), (2, 20.0, 10.0)] {
        prices.index.set(index_price);
        let trace = manager.run_with_trace(&mut ctx).unwrap();
        let result = ctx.physical_planning().unwrap();
        assert_eq!(result.logical_root, scan);
        assert_eq!(ctx.rewrites.resolve(projection), scan);
        let PhysicalDecision::Selected { cost, comparisons } = &result.decision else {
            panic!("no winner")
        };
        let winner = cost.root();
        assert_eq!(ctx.query.root(), Some(winner));
        assert_eq!(*comparisons, 1);
        assert_eq!(prices.sequential_calls.get(), run);
        assert_eq!(prices.index_calls.get(), run);
        assert_eq!(cost.nodes().len(), 1);
        let estimate = cost.get(winner).unwrap();
        assert_eq!(estimate.cost.first.total, expected);
        assert_eq!((estimate.rows, estimate.width), (12.0, 8.0));
        let OperatorData::Scan(Scan {
            execution: Execution::Physical { method, .. },
            ..
        }) = winner.get(&ctx.query)
        else {
            panic!("not a physical scan")
        };
        assert!(matches!(
            (run, method),
            (1, ScanMethod::BTree(_)) | (2, ScanMethod::Sequential { .. })
        ));
        assert!(trace.iter().map(|t| &t.profile).eq(manager.profiles()));
        let (logical, terminal) = trace.split_at(trace.len() - 2);
        assert_eq!(logical.len(), if run == 1 { 2 } else { 1 });
        assert!(logical.iter().all(|t| t.query.root() == Some(scan)));
        for (i, t) in terminal.iter().enumerate() {
            assert_eq!(t.query.root(), Some(winner));
            assert_eq!(t.profile.pass, "scan_search");
            assert_eq!(t.profile.pass_index, 1);
            assert_eq!(t.profile.iteration, i + 1);
            assert_eq!(
                t.profile.result,
                Some([PassResult::Changed, PassResult::Unchanged][i])
            );
            assert!(t.profile.duration_ms >= 0.0);
        }
        ctx.query.set_root(result.logical_root);
    }
    assert!(ctx.take_physical_planning().is_some());
    assert!(ctx.physical_planning().is_none());
}

struct Decisions(std::vec::IntoIter<OptimizeResult<PhysicalDecision>>);

impl Pass for Decisions {
    fn name(&self) -> &'static str {
        "scripted"
    }
}

impl PhysicalPlanner for Decisions {
    fn plan(
        &mut self,
        _: &mut QueryContext,
        _: &mut AnalysisContext,
        _: Operator,
    ) -> OptimizeResult<PhysicalDecision> {
        self.0.next().expect("unexpected search")
    }
}

fn selected(root: Operator, nodes: &[Operator]) -> OptimizeResult<PhysicalDecision> {
    let first = Cost {
        startup: 0.0,
        total: 1.0,
    };
    let estimate = NodeEstimate {
        rows: 1.0,
        width: 8.0,
        cost: ExecutionCost {
            first,
            rescan: first,
        },
    };
    Ok(PhysicalDecision::Selected {
        cost: PlanCost::from_estimates(root, nodes.iter().map(|&op| (op, estimate))).unwrap(),
        comparisons: 0,
    })
}

fn append_scan(ctx: &mut OptimizerContext, logical: Operator, parallel_aware: bool) -> Operator {
    let OperatorData::Scan(scan) = logical.get(&ctx.query) else {
        unreachable!()
    };
    scan_with(scan, ScanMethod::Sequential { parallel_aware }).add(&mut ctx.query)
}

#[test]
fn skips_and_errors_replace_prior_decisions_on_reuse() {
    let (mut ctx, logical) = fixture();
    let root = append_scan(&mut ctx, logical, false);
    let mut manager = PassManager::new();
    manager.add_physical_planner(Decisions(
        vec![
            selected(root, &[root]),
            Ok(PhysicalDecision::Skipped(PhysicalSkip::Unsupported(
                "shape".into(),
            ))),
            Ok(PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted {
                limit: 3,
            })),
            selected(root, &[root]),
            Err(OptimizeError::PassError {
                pass: "scripted",
                message: "invalid metadata".into(),
            }),
        ]
        .into_iter(),
    ));
    manager.run(&mut ctx).unwrap();
    assert_eq!(ctx.query.root(), Some(root));
    ctx.query.set_root(logical);
    for reason in [
        PhysicalSkip::Unsupported("shape".into()),
        PhysicalSkip::BudgetExhausted { limit: 3 },
    ] {
        manager.run(&mut ctx).unwrap();
        assert_eq!(ctx.query.root(), Some(logical));
        assert_eq!(
            ctx.physical_planning(),
            Some(&PhysicalPlanningResult {
                logical_root: logical,
                decision: PhysicalDecision::Skipped(reason)
            })
        );
        assert_eq!(manager.profiles().len(), 1);
        assert_eq!(manager.profiles()[0].result, Some(PassResult::Unchanged));
    }
    manager.run(&mut ctx).unwrap();
    assert_eq!(ctx.query.root(), Some(root));
    ctx.query.set_root(logical);
    assert!(matches!(
        manager.run(&mut ctx),
        Err(OptimizeError::PassError {
            pass: "scripted",
            ..
        })
    ));
    assert_eq!(manager.profiles()[0].result, None);
    assert_eq!(ctx.query.root(), Some(logical));
    assert!(ctx.physical_planning().is_none());
    let mut empty = test_optimizer_context(QueryContext::new());
    manager.run(&mut empty).unwrap();
    assert!(empty.physical_planning().is_none());
}

#[test]
fn invalid_registration_fails_before_any_rewrite_and_clears_the_output() {
    for duplicate in [false, true] {
        let (mut ctx, logical) = fixture();
        let mut manager = PassManager::new();
        manager.add_pass(OperatorRewriteAdaptor::new(ProjectionElimination));
        manager.add_physical_planner(ScanPlanner(Rc::default()));
        manager.run(&mut ctx).unwrap();
        assert!(ctx.physical_planning().is_some());
        ctx.query.set_root(logical);
        if duplicate {
            manager.add_physical_planner(ScanPlanner(Rc::default()));
        } else {
            manager.add_pass(OperatorRewriteAdaptor::new(ProjectionElimination));
        }
        assert!(matches!(
            manager.run_with_trace(&mut ctx),
            Err(OptimizeError::PassError {
                pass: "PassManager",
                ..
            })
        ));
        assert!(manager.profiles().is_empty());
        assert!(ctx.physical_planning().is_none());
        assert_eq!(ctx.query.root(), Some(logical));
    }
}

#[test]
fn failed_entry_logical_only_and_iteration_exhaustion_leave_no_winner() {
    let (mut ctx, logical) = fixture();
    let mut manager = PassManager::new();
    manager.add_physical_planner(ScanPlanner(Rc::default()));
    manager.run(&mut ctx).unwrap();
    assert!(manager.run(&mut ctx).is_err());
    assert!(manager.profiles().is_empty());
    assert!(ctx.physical_planning().is_none());
    ctx.query.set_root(logical);
    manager.run(&mut ctx).unwrap();
    ctx.query.set_root(logical);
    PassManager::new().run(&mut ctx).unwrap();
    assert!(ctx.physical_planning().is_none());
    let mut limited = PassManager::with_max_iterations(1);
    limited.add_physical_planner(ScanPlanner(Rc::default()));
    assert!(matches!(
        limited.run(&mut ctx),
        Err(OptimizeError::MaxIterationsReached {
            pass: "scan_search"
        })
    ));
    assert_eq!(limited.profiles()[0].result, Some(PassResult::Changed));
    assert_eq!(ctx.query.root(), Some(logical));
    assert!(ctx.physical_planning().is_none());
}

#[test]
fn planner_cannot_install_a_root_itself() {
    struct ChangesRoot;
    impl Pass for ChangesRoot {
        fn name(&self) -> &'static str {
            "changes_root"
        }
    }
    impl PhysicalPlanner for ChangesRoot {
        fn plan(
            &mut self,
            query: &mut QueryContext,
            _: &mut AnalysisContext,
            _: Operator,
        ) -> OptimizeResult<PhysicalDecision> {
            query.set_root(Operator(usize::MAX));
            Ok(PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted {
                limit: 0,
            }))
        }
    }
    let (mut ctx, logical) = fixture();
    let mut manager = PassManager::new();
    manager.add_physical_planner(ChangesRoot);
    assert!(matches!(
        manager.run(&mut ctx),
        Err(OptimizeError::PassError {
            pass: "changes_root",
            ..
        })
    ));
    assert_eq!(ctx.query.root(), Some(logical));
    assert!(ctx.physical_planning().is_none());
}

#[test]
fn malformed_or_incomplete_winners_are_errors_not_skips() {
    let (mut ctx, logical) = fixture();
    let valid = append_scan(&mut ctx, logical, false);
    let partial = append_scan(&mut ctx, logical, true);
    let invalid = Operator(usize::MAX);
    let output = |input| {
        OperatorData::Output(Output {
            input,
            execution: SERIAL,
        })
    };
    let parent = output(valid).add(&mut ctx.query);
    let dangling = output(invalid).add(&mut ctx.query);
    let cycle = output(Operator(ctx.query.operator_count())).add(&mut ctx.query);
    let bad_expr = OperatorData::Selection(Selection {
        execution: SERIAL,
        predicate: Expr(usize::MAX),
        input: valid,
    })
    .add(&mut ctx.query);
    let bad_column = scan_with(
        &Scan {
            execution: Execution::Logical,
            table: TableRef::bare("items"),
            columns: vec![Column(usize::MAX)],
        },
        ScanMethod::Sequential {
            parallel_aware: false,
        },
    )
    .add(&mut ctx.query);
    for decision in [
        selected(invalid, &[invalid]),
        selected(dangling, &[dangling, invalid]),
        selected(cycle, &[cycle]),
        selected(bad_expr, &[bad_expr, valid]),
        selected(bad_column, &[bad_column]),
        selected(logical, &[logical]),
        selected(partial, &[partial]),
        selected(parent, &[parent]),
        selected(parent, &[parent, valid, partial]),
    ] {
        let mut manager = PassManager::new();
        manager.add_physical_planner(Decisions(vec![decision].into_iter()));
        assert!(matches!(
            manager.run(&mut ctx),
            Err(OptimizeError::PassError {
                pass: "scripted",
                ..
            })
        ));
        assert!(ctx.physical_planning().is_none());
        assert_eq!(ctx.query.root(), Some(logical));
        assert_eq!(manager.profiles()[0].result, None);
    }
    let mut manager = PassManager::new();
    manager.add_physical_planner(Decisions(
        vec![selected(parent, &[parent, valid])].into_iter(),
    ));
    manager.run(&mut ctx).unwrap();
    assert_eq!(ctx.query.root(), Some(parent));
    ctx.query.set_root(invalid);
    assert!(manager.run(&mut ctx).is_err());
    assert!(ctx.physical_planning().is_none());
}
