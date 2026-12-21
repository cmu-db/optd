//! Estimates for a supplied physical root, stored separately from the arena.

use super::{CostContext, CostError, CostModel, CostResult, Execution, JoinMethod, NodeEstimate};
use crate::{
    AnalysisContext, CardinalityEstimationV1, CardinalityProfile, Operator, OperatorData,
    PlannedQuery, Relation,
};
use std::collections::HashMap;
use std::num::NonZeroUsize;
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
        analyses: plan.analyze(),
        visits: HashMap::new(),
    };
    traversal.visit(
        model,
        root,
        CostContext::new(&plan.query, plan.catalog.as_ref()),
    )?;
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

struct Traversal {
    analyses: AnalysisContext,
    visits: HashMap<Operator, Visit>,
}

struct Visit {
    expected_loops: f64,
    workers_planned: Option<NonZeroUsize>,
    estimate: Option<NodeEstimate>,
}

impl Traversal {
    fn visit(
        &mut self,
        model: &(impl CostModel + ?Sized),
        op: Operator,
        context: CostContext<'_>,
    ) -> CostResult<(NodeEstimate, Arc<CardinalityProfile>)> {
        let query = context.query;
        let operator = query
            .operators
            .get(op.0)
            .ok_or(CostError::InvalidOperator(op))?;
        let degree = operator.parallelism().ok_or(CostError::LogicalOperator)?;
        if let Some(previous) = self.visits.get(&op) {
            let estimate = previous.estimate.ok_or(CostError::Cycle(op))?;
            if previous.expected_loops != context.expected_loops
                || previous.workers_planned != context.workers_planned
            {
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
                expected_loops: context.expected_loops,
                workers_planned: context.workers_planned,
                estimate: None,
            },
        );

        let mut child_context = context;
        let workers = match operator {
            OperatorData::Gather(gather) => Some(gather.workers_planned),
            OperatorData::GatherMerge(gather) => Some(gather.workers_planned),
            _ => None,
        };
        if let Some(workers) = workers {
            child_context.workers_planned = Some(workers);
        }
        let nested_loop = matches!(
            operator,
            OperatorData::Join(crate::Join {
                execution: Execution::Physical {
                    method: JoinMethod::NestedLoop,
                    ..
                },
                ..
            })
        );
        let mut children = Vec::new();
        for child in operator.inputs() {
            let (estimate, profile) = self.visit(model, child, child_context)?;
            if workers.is_none() && child.get(query).parallelism() != Some(degree) {
                return Err(CostError::InvalidContext(format!(
                    "parallelism changes below {op}"
                )));
            }
            if nested_loop && children.is_empty() {
                child_context.expected_loops *= estimate.rows;
            }
            children.push((estimate, profile));
        }
        let inputs: Vec<_> = children
            .iter()
            .map(|(estimate, profile)| estimate.as_input(profile))
            .collect();
        let output = CardinalityEstimationV1::get_shared(query, &mut self.analyses, op)?;
        let estimate = model.estimate(operator, &inputs, &output, &context)?;
        self.visits.get_mut(&op).unwrap().estimate = Some(estimate);
        Ok((estimate, output))
    }
}
