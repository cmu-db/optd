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
    let mut traversal = Traversal {
        plan,
        analyses: plan.analyze(),
        visits: HashMap::new(),
    };
    traversal.visit(model, root, Invocation::ROOT)?;
    PlanCost::from_estimates(
        root,
        traversal.visits.into_iter().map(|(op, visit)| {
            (
                op,
                visit
                    .estimate
                    .expect("successful traversal finished every visit"),
            )
        }),
    )
}

struct Traversal<'a> {
    plan: &'a PlannedQuery,
    analyses: AnalysisContext,
    visits: HashMap<Operator, Visit>,
}

struct Visit {
    invocation: Invocation,
    estimate: Option<NodeEstimate>,
}

impl Traversal<'_> {
    fn visit(
        &mut self,
        model: &(impl CostModel + ?Sized),
        op: Operator,
        invocation: Invocation,
    ) -> CostResult<(NodeEstimate, Arc<CardinalityProfile>)> {
        let query = &self.plan.query;
        let operator = query
            .operators
            .get(op.0)
            .ok_or(CostError::InvalidOperator(op))?;
        let degree = operator.parallelism().ok_or(CostError::LogicalOperator)?;
        if let Some(previous) = self.visits.get(&op) {
            let estimate = previous.estimate.ok_or(CostError::Cycle(op))?;
            if previous.invocation != invocation {
                return Err(CostError::ConflictingContext(op));
            }
            return Ok((
                estimate,
                CardinalityEstimationV1::get_shared(query, &mut self.analyses, op)?,
            ));
        }
        self.visits.insert(
            op,
            Visit {
                invocation,
                estimate: None,
            },
        );

        let workers = match operator {
            OperatorData::Gather(gather) => Some(gather.workers_planned),
            OperatorData::GatherMerge(gather) => Some(gather.workers_planned),
            _ => None,
        };
        let mut child_invocation = workers.map_or(invocation, |n| invocation.in_workers(n));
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
                child_invocation = invocation.for_inner(method, estimate.rows);
            }
            children.push((estimate, profile));
        }
        let inputs: Vec<_> = children
            .iter()
            .map(|(estimate, profile)| estimate.as_input(profile))
            .collect();
        let output = CardinalityEstimationV1::get_shared(query, &mut self.analyses, op)?;
        let context = invocation.context(query, self.plan.catalog.as_ref());
        let estimate = model.estimate(operator, &inputs, &output, &context)?;
        self.visits.get_mut(&op).unwrap().estimate = Some(estimate);
        Ok((estimate, output))
    }
}
