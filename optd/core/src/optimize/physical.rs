//! Terminal conversion in the pass manager's normal fixpoint loop.

use super::{OptimizeError, OptimizeResult, Pass, PassResult};
use crate::physical::{PlanCost, properties::validate_root};
use crate::{AnalysisContext, Operator, OptimizerContext, QueryContext};

mod handles;
#[cfg(test)]
mod tests;

/// Plans a logical root after all rewrites converge.
///
/// Append candidates to `query` without changing its root or existing payloads.
/// Price legal alternatives before pruning and return only the winner's estimates.
/// The planner is responsible for equivalence to the logical query. Report malformed
/// input, invalid metadata and internal failures as errors, not skips.
pub trait PhysicalPlanner: Pass {
    fn plan(
        &mut self,
        query: &mut QueryContext,
        analyses: &mut AnalysisContext,
        logical_root: Operator,
    ) -> OptimizeResult<PhysicalDecision>;
}

/// The outcome of physical planning for one optimizer run.
#[derive(Debug, PartialEq)]
pub struct PhysicalPlanningResult {
    /// Full query root after logical rewrites, in the same arena as any winner.
    pub logical_root: Operator,
    pub decision: PhysicalDecision,
}

/// A priced full root, a priced join subtree for advice, or a reason for skipping search.
#[derive(Debug, PartialEq)]
pub enum PhysicalDecision {
    /// `cost.root()` is the selected physical root.
    Selected {
        cost: PlanCost,
        comparisons: usize,
    },
    /// `cost.root()` prices only a join subtree. The full logical root stays active.
    SelectedJoinSubtree {
        cost: PlanCost,
        comparisons: usize,
        root_unsupported_reason: String,
    },
    Skipped(PhysicalSkip),
}

/// Expected reasons why search could not select a physical plan.
#[derive(Debug, PartialEq, Eq)]
pub enum PhysicalSkip {
    Unsupported(String),
    BudgetExhausted { limit: usize },
}

pub(super) fn check_input(query: &QueryContext, root: Operator) -> OptimizeResult<()> {
    handles::validate(query, root, None).map_err(|message| OptimizeError::PassError {
        pass: "PassManager",
        message,
    })
}

pub(super) fn run(
    planner: &mut dyn PhysicalPlanner,
    ctx: &mut OptimizerContext,
    initial_root: Option<Operator>,
) -> OptimizeResult<PassResult> {
    if ctx.physical_planning.is_some() {
        return Ok(PassResult::Unchanged);
    }
    let Some(logical_root) = ctx.query.root() else {
        return Ok(PassResult::Unchanged);
    };
    if Some(logical_root) != initial_root {
        check_input(&ctx.query, logical_root)?;
    }
    let pass = planner.name();
    let invalid = |message| OptimizeError::PassError { pass, message };
    let decision = planner.plan(&mut ctx.query, &mut ctx.analyses, logical_root);
    if ctx.query.root() != Some(logical_root) {
        ctx.query.set_root(logical_root);
        return Err(invalid("physical planner changed the query root".into()));
    }
    let decision = decision?;
    let result = match &decision {
        PhysicalDecision::Selected { cost, .. }
        | PhysicalDecision::SelectedJoinSubtree { cost, .. } => {
            handles::validate(&ctx.query, cost.root(), Some(cost)).map_err(invalid)?;
            validate_root(&ctx.query, &mut ctx.analyses, cost.root())
                .map_err(|error| invalid(error.to_string()))?;
            if matches!(decision, PhysicalDecision::Selected { .. }) {
                ctx.query.set_root(cost.root());
                PassResult::Changed
            } else {
                PassResult::Unchanged
            }
        }
        PhysicalDecision::Skipped(_) => PassResult::Unchanged,
    };
    ctx.physical_planning = Some(PhysicalPlanningResult {
        logical_root,
        decision,
    });
    Ok(result)
}
