//! Compare two settings without re-planning: `cargo run -p optd-core --example plan_cost`.

mod grouped_sum;

use optd_core::physical::{
    Cost, CostContext, CostError, CostModel, CostResult, ExecutionCost, InputEstimate, PlanCost,
};
use optd_core::{
    CardinalityEstimationV1, CardinalityProfile, ConstScan, CrossProduct, Execution, Gather,
    Operator, OperatorData, PlannedQuery, Relation,
};
use std::cell::Cell;
use std::num::NonZeroUsize;

/// Illustrative units only. This is not a PostgreSQL formula.
struct Model {
    per_tuple: f64,
    calls: Cell<usize>,
}

impl CostModel for Model {
    fn cost(
        &self,
        operator: &OperatorData,
        inputs: &[InputEstimate<'_>],
        output: &CardinalityProfile,
        context: &CostContext<'_>,
    ) -> CostResult<ExecutionCost> {
        context.validate(operator, inputs)?;
        self.calls.set(self.calls.get() + 1);
        let rows = self.output_rows(operator, inputs, output, context)?;
        let total = self.per_tuple * rows
            + inputs
                .iter()
                .map(|input| input.cost.first.total)
                .sum::<f64>();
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

/// The grouped-sum fixtures have only unary operators above the scan.
fn check_direct(
    model: &Model,
    plan: &PlannedQuery,
    costs: &PlanCost,
    root: Operator,
) -> CostResult<usize> {
    let mut analyses = plan.analyze();
    let mut context = CostContext::new(&plan.query, plan.catalog.as_ref());
    let mut next = Some(root);
    let mut count = 0;
    while let Some(op) = next {
        let operator = op.get(&plan.query);
        let children = operator.inputs();
        let profiles = children
            .iter()
            .map(|child| analyses.get::<CardinalityEstimationV1>(&plan.query, *child))
            .collect::<Result<Vec<_>, _>>()?;
        let inputs: Vec<_> = children
            .iter()
            .zip(&profiles)
            .map(|(child, profile)| costs.get(*child).unwrap().as_input(profile))
            .collect();
        let output = analyses.get::<CardinalityEstimationV1>(&plan.query, op)?;
        let estimate = costs.get(op).unwrap();
        assert_eq!(
            estimate.cost,
            model.cost(operator, &inputs, &output, &context)?
        );
        assert_eq!(
            *estimate,
            model.estimate(operator, &inputs, &output, &context)?
        );
        println!(
            "  {op} rows={:.2} width={} total={:.2}",
            estimate.rows, estimate.width, estimate.cost.first.total
        );
        count += 1;
        if let OperatorData::Gather(gather) = operator {
            context.workers_planned = Some(gather.workers_planned);
        }
        next = children.first().copied();
    }
    Ok(count)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let grouped_sum::GroupedSum {
        mut plan,
        serial,
        parallel,
        worker_only,
    } = grouped_sum::grouped_sum()?;
    let execution = Execution::Physical {
        method: (),
        parallelism: NonZeroUsize::MIN,
    };
    let shared = OperatorData::ConstScan(ConstScan {
        execution,
        columns: vec![],
        rows: vec![vec![]],
    })
    .add(&mut plan.query);
    let gathered = OperatorData::Gather(Gather {
        input: shared,
        workers_planned: NonZeroUsize::MIN,
    })
    .add(&mut plan.query);
    let product = |inner| {
        OperatorData::CrossProduct(CrossProduct {
            execution,
            outer: shared,
            inner,
        })
    };
    let compatible = product(shared).add(&mut plan.query);
    let conflicting = product(gathered).add(&mut plan.query);

    let query = &plan.query;
    let before = query.clone();
    let model = Model {
        per_tuple: 1.0,
        calls: Cell::new(0),
    };
    let costs = model.cost_plan(&plan, compatible)?;
    assert_eq!(costs.nodes().len(), 2);
    assert_eq!(model.calls.get(), costs.nodes().len());
    println!(
        "Shared input: {} model calls for {} distinct nodes",
        model.calls.get(),
        costs.nodes().len()
    );
    assert_eq!(
        model.cost_plan(&plan, conflicting),
        Err(CostError::ConflictingContext(shared))
    );
    println!("Rejected conflicting worker requests for {shared}");

    for (name, root) in [
        ("serial", serial),
        ("two workers and leader", parallel),
        ("one worker", worker_only),
    ] {
        let price = |per_tuple| -> CostResult<PlanCost> {
            let model = Model {
                per_tuple,
                calls: Cell::new(0),
            };
            let costs = model.cost_plan(&plan, root)?;
            assert_eq!(model.calls.get(), costs.nodes().len());
            println!("{name}, unit cost {per_tuple}:");
            assert_eq!(costs.root(), root);
            assert_eq!(
                check_direct(&model, &plan, &costs, root)?,
                costs.nodes().len()
            );
            for &op in costs.nodes().keys() {
                assert_eq!(op.get(query), op.get(&before));
            }
            Ok(costs)
        };
        let first = price(1.0)?;
        let snapshot = first.clone();
        let second = price(2.0)?;
        assert_eq!(first, snapshot);
        assert_ne!(first, second);
    }
    assert_eq!(query.root(), before.root());
    assert_eq!(query.pretty(), before.pretty());
    assert_eq!(query.operator_count(), before.operator_count());
    assert_eq!(query.expr_count(), before.expr_count());
    assert_eq!(query.column_count(), before.column_count());
    println!("All grouped-sum estimates match direct calls.");
    println!(
        "Arena growth: {} operators, {} expressions, {} columns",
        query.operator_count() - before.operator_count(),
        query.expr_count() - before.expr_count(),
        query.column_count() - before.column_count()
    );
    Ok(())
}
