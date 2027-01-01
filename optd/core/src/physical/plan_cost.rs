//! Estimates for a supplied physical root, stored separately from the arena.

use super::cost::Invocation;
use super::{CostError, CostModel, CostResult, Execution, NodeEstimate};
use crate::{
    AnalysisContext, CardinalityEstimationV1, CardinalityProfile, Operator, OperatorData,
    PlannedQuery, Relation,
};
use std::collections::HashMap;
use std::sync::Arc;

#[cfg(test)]
mod tests;

/// Estimates for exactly one root and one set of model settings.
#[derive(Debug, Clone, PartialEq)]
pub struct PlanCost {
    root: Operator,
    nodes: HashMap<Operator, NodeEstimate>,
}

impl PlanCost {
    /// Assemble estimates retained by search without repricing the winner.
    pub(crate) fn from_estimates(
        root: Operator,
        estimates: impl IntoIterator<Item = (Operator, NodeEstimate)>,
    ) -> CostResult<Self> {
        let estimates = estimates.into_iter();
        let mut nodes = HashMap::with_capacity(estimates.size_hint().0);
        for (op, estimate) in estimates {
            if let Some(previous) = nodes.insert(op, estimate)
                && previous != estimate
            {
                return Err(CostError::ConflictingContext(op));
            }
        }
        if !nodes.contains_key(&root) {
            return Err(CostError::MissingEstimate(root));
        }
        Ok(Self { root, nodes })
    }

    pub fn root(&self) -> Operator {
        self.root
    }

    pub fn get(&self, operator: Operator) -> Option<&NodeEstimate> {
        self.nodes.get(&operator)
    }

    pub fn nodes(&self) -> &HashMap<Operator, NodeEstimate> {
        &self.nodes
    }
}

pub(super) fn cost_plan(
    model: &(impl CostModel + ?Sized),
    plan: &PlannedQuery,
    root: Operator,
) -> CostResult<PlanCost> {
    validate_handles(plan, root)?;
    let mut traversal = Traversal {
        plan,
        analyses: plan.analyze(),
        visits: HashMap::new(),
    };
    traversal.visit(model, root, Invocation::ROOT)?;
    PlanCost::from_estimates(
        root,
        traversal
            .visits
            .into_iter()
            .map(|(op, visit)| (op, visit.estimate)),
    )
}

// Rescan policy may inspect a whole subtree before its first cost visit.
// Check every reachable handle first, including those behind wrappers.
fn validate_handles(plan: &PlannedQuery, root: Operator) -> CostResult<()> {
    let mut finished = HashMap::new();
    let mut stack = vec![(root, false)];
    while let Some((op, exiting)) = stack.pop() {
        if exiting {
            finished.insert(op, true);
            continue;
        }
        match finished.get(&op) {
            Some(true) => continue,
            Some(false) => return Err(CostError::Cycle(op)),
            None => {}
        }
        let data = plan
            .query
            .operators
            .get(op.0)
            .ok_or(CostError::InvalidOperator(op))?;
        finished.insert(op, false);
        stack.push((op, true));
        stack.extend(data.inputs().into_iter().rev().map(|child| (child, false)));
    }
    Ok(())
}

struct Traversal<'a> {
    plan: &'a PlannedQuery,
    analyses: AnalysisContext,
    visits: HashMap<Operator, Visit>,
}

struct Visit {
    invocation: Invocation,
    estimate: NodeEstimate,
}

impl Traversal<'_> {
    fn visit(
        &mut self,
        model: &(impl CostModel + ?Sized),
        op: Operator,
        invocation: Invocation,
    ) -> CostResult<(NodeEstimate, Arc<CardinalityProfile>)> {
        let query = &self.plan.query;
        let operator = op.get(query);
        let degree = operator.parallelism().ok_or(CostError::LogicalOperator)?;
        if let Some(previous) = self.visits.get(&op) {
            if previous.invocation != invocation {
                return Err(CostError::ConflictingContext(op));
            }
            return Ok((
                previous.estimate,
                CardinalityEstimationV1::get_shared(query, &mut self.analyses, op)?,
            ));
        }

        let workers = match operator {
            OperatorData::Gather(gather) => Some(gather.workers_planned),
            OperatorData::GatherMerge(gather) => Some(gather.workers_planned),
            _ => None,
        };
        let context = invocation.context(query, self.plan.catalog.as_ref());
        let policy = invocation.policy(model, operator, query, &mut self.analyses)?;
        let (outer, inner) = invocation.inputs(policy);
        let mut child_invocation = workers.map_or(outer, |n| outer.in_workers(n));
        let mut children = Vec::new();
        for child in operator.inputs() {
            let (estimate, profile) = self.visit(model, child, child_invocation)?;
            if workers.is_none() && child.get(query).parallelism() != Some(degree) {
                return Err(CostError::InvalidContext(format!(
                    "parallelism changes below {op}"
                )));
            }
            if children.is_empty()
                && let OperatorData::Join(join) = operator
                && let Execution::Physical { method, .. } = &join.execution
            {
                child_invocation = inner.scale_inner(method, estimate.rows);
            }
            children.push((estimate, profile));
        }
        let inputs: Vec<_> = children
            .iter()
            .map(|(estimate, profile)| estimate.as_input(profile))
            .collect();
        let output = CardinalityEstimationV1::get_shared(query, &mut self.analyses, op)?;
        let estimate = policy.apply(model.estimate(operator, &inputs, &output, &context)?);
        self.visits.insert(
            op,
            Visit {
                invocation,
                estimate,
            },
        );
        Ok((estimate, output))
    }
}
