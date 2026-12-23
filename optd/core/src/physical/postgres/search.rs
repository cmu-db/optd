//! Opt-in PostgreSQL method selection on a fixed logical tree.

mod fixed;
mod index;
#[cfg(test)]
mod tests;

use self::index::ProbeRequest;
use super::{PgPlanningMetadata, PostgresCostModel, equalities};
use crate::physical::cost::Invocation;
use crate::physical::properties::{Delivery, PhysicalProperties, derive_properties};
use crate::physical::{
    AggregateMethod, AggregateStage, AggregateStrategy, CostError, CostModel, CostResult,
    HashBuild, JoinMethod, NodeEstimate, PlanCost, ScanMethod,
};
use crate::{
    AnalysisContext, AnalysisError, AvailableColumns, CardinalityEstimationV1, Column, Execution,
    ExprData, Gather, Join, JoinType, Operator, OperatorData, OptimizeError, OptimizeResult, Pass,
    PhysicalDecision, PhysicalPlanner, PhysicalSkip, QueryContext, Relation, Scan,
    expr_used_columns,
};
use std::collections::HashMap;
use std::num::NonZeroUsize;

const MAX_COMPARISONS: usize = 2_000_000;

/// Search for a complete stream, serial only by default.
#[derive(Debug, Clone, Copy)]
pub struct RequiredProperties {
    /// Compare serial scans with this many background workers, capped by the
    /// per-Gather setting. The leader is not a background worker.
    pub workers_planned: Option<NonZeroUsize>,
    /// One comparison per node estimate. Defaults to the hard cap of two million.
    pub comparison_budget: usize,
}

impl Default for RequiredProperties {
    fn default() -> Self {
        Self {
            workers_planned: None,
            comparison_budget: MAX_COMPARISONS,
        }
    }
}

/// Terminal planner for scans, SQL wrappers, scalar aggregates and inner equijoins.
/// Register with [`crate::PassManager::add_physical_planner`]. Unsupported plans
/// and exhausted budgets leave the logical root active.
pub struct PostgresPhysicalPlanning {
    /// PostgreSQL settings and storage estimates for this search.
    pub metadata: PgPlanningMetadata,
    /// Optional parallel alternative and pricing limit.
    pub required: RequiredProperties,
}

impl Pass for PostgresPhysicalPlanning {
    fn name(&self) -> &'static str {
        "PostgresPhysicalPlanning"
    }
}

impl PhysicalPlanner for PostgresPhysicalPlanning {
    fn plan(
        &mut self,
        query: &mut QueryContext,
        analyses: &mut AnalysisContext,
        logical_root: Operator,
    ) -> OptimizeResult<PhysicalDecision> {
        self.plan_with_model(
            PostgresCostModel::new(&self.metadata),
            query,
            analyses,
            logical_root,
            false,
        )
    }
}

struct EstimatedHeights(PostgresPhysicalPlanning);

impl Pass for EstimatedHeights {
    fn name(&self) -> &'static str {
        self.0.name()
    }
}

impl PhysicalPlanner for EstimatedHeights {
    fn plan(
        &mut self,
        query: &mut QueryContext,
        analyses: &mut AnalysisContext,
        logical_root: Operator,
    ) -> OptimizeResult<PhysicalDecision> {
        let model =
            PostgresCostModel::new(&self.0.metadata).map(PostgresCostModel::with_estimated_heights);
        self.0
            .plan_with_model(model, query, analyses, logical_root, false)
    }
}

struct JoinSubtreeFallback(PostgresPhysicalPlanning);

impl Pass for JoinSubtreeFallback {
    fn name(&self) -> &'static str {
        self.0.name()
    }
}

impl PhysicalPlanner for JoinSubtreeFallback {
    fn plan(
        &mut self,
        query: &mut QueryContext,
        analyses: &mut AnalysisContext,
        logical_root: Operator,
    ) -> OptimizeResult<PhysicalDecision> {
        self.0.plan_with_model(
            PostgresCostModel::new(&self.0.metadata),
            query,
            analyses,
            logical_root,
            true,
        )
    }
}

impl PostgresPhysicalPlanning {
    /// Permit page-based estimates for missing unique B-tree heights. For
    /// recosting, also enable [`PostgresCostModel::with_estimated_heights`].
    pub fn with_estimated_heights(self) -> impl PhysicalPlanner {
        EstimatedHeights(self)
    }

    /// If an unsupported output wrapper prevents full search, try pricing the
    /// join beneath it. The result is advice only and never replaces the full root.
    /// Both attempts draw from the same comparison budget.
    pub fn with_join_subtree_fallback(self) -> impl PhysicalPlanner {
        JoinSubtreeFallback(self)
    }

    fn plan_with_model(
        &self,
        model: CostResult<PostgresCostModel<'_>>,
        query: &mut QueryContext,
        analyses: &mut AnalysisContext,
        logical_root: Operator,
        join_subtree_fallback: bool,
    ) -> OptimizeResult<PhysicalDecision> {
        let invalid = |error: CostError| OptimizeError::PassError {
            pass: self.name(),
            message: error.to_string(),
        };
        let model = model.map_err(invalid)?;
        let workers = self.required.workers_planned.and_then(|n| {
            NonZeroUsize::new(n.get().min(self.metadata.max_parallel_workers_per_gather))
        });
        let limit = self.required.comparison_budget.min(MAX_COMPARISONS);
        let mut search = Search {
            query,
            analyses,
            model,
            workers,
            limit,
            comparisons: 0,
            estimates: HashMap::new(),
        };
        let result = match search.select(logical_root) {
            Ok(cost) => {
                return Ok(PhysicalDecision::Selected {
                    cost,
                    comparisons: search.comparisons,
                });
            }
            Err(SearchError::UnsupportedWrapper { at, reason }) => {
                if join_subtree_fallback && let Some(join) = search.join_below(logical_root, at) {
                    match search.select(join) {
                        Ok(cost) => {
                            return Ok(PhysicalDecision::SelectedJoinSubtree {
                                cost,
                                comparisons: search.comparisons,
                                root_unsupported_reason: reason,
                            });
                        }
                        Err(error) => error,
                    }
                } else {
                    SearchError::UnsupportedWrapper { at, reason }
                }
            }
            Err(error) => error,
        };
        match result {
            SearchError::BudgetExhausted => {
                Ok(PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted {
                    limit,
                }))
            }
            SearchError::UnsupportedWrapper { reason, .. }
            | SearchError::Cost(CostError::Unsupported(reason)) => {
                Ok(PhysicalDecision::Skipped(PhysicalSkip::Unsupported(reason)))
            }
            SearchError::Cost(error) => Err(invalid(error)),
        }
    }
}

enum SearchError {
    BudgetExhausted,
    UnsupportedWrapper { at: Operator, reason: String },
    Cost(CostError),
}

impl From<CostError> for SearchError {
    fn from(error: CostError) -> Self {
        Self::Cost(error)
    }
}

impl From<AnalysisError> for SearchError {
    fn from(error: AnalysisError) -> Self {
        Self::Cost(error.into())
    }
}

type SearchResult<T> = Result<T, SearchError>;

struct Candidate {
    operator: OperatorData,
    estimate: NodeEstimate,
    properties: PhysicalProperties,
    invocation: Invocation,
}

impl Candidate {
    // A parent can repeat its inner or reuse a hash build and pay only probe work.
    fn dominates(&self, other: &Self) -> bool {
        let (x, y) = (self.estimate.cost, other.estimate.cost);
        self.properties == other.properties
            && self.estimate.rows == other.estimate.rows
            && self.estimate.width == other.estimate.width
            && x.first.total <= y.first.total
            && x.rescan.total <= y.rescan.total
            && x.first.total - x.first.startup <= y.first.total - y.first.startup
    }
}

/// Survivors for one join input under one invocation and binding environment.
#[derive(Default)]
struct Frontier {
    survivors: Vec<Candidate>,
}

impl Frontier {
    fn insert(&mut self, candidate: Candidate) {
        if self.survivors.iter().any(|p| p.dominates(&candidate)) {
            return;
        }
        self.survivors.retain(|p| !candidate.dominates(p));
        self.survivors.push(candidate);
    }
}

struct Search<'a> {
    query: &'a mut QueryContext,
    analyses: &'a mut AnalysisContext,
    model: PostgresCostModel<'a>,
    workers: Option<NonZeroUsize>,
    limit: usize,
    comparisons: usize,
    estimates: HashMap<Operator, NodeEstimate>,
}

impl Search<'_> {
    fn select(&mut self, logical: Operator) -> SearchResult<PlanCost> {
        let winner = self
            .complete(logical, Invocation::ROOT)?
            .into_iter()
            .min_by(|a, b| {
                a.estimate
                    .cost
                    .first
                    .total
                    .total_cmp(&b.estimate.cost.first.total)
            })
            .ok_or_else(|| CostError::Unsupported("no complete path".into()))?;
        let root = self.append(winner);
        let mut pending = vec![root];
        let mut estimates = Vec::new();
        while let Some(op) = pending.pop() {
            estimates.push((op, self.estimate(op)?));
            pending.extend(op.get(self.query).inputs());
        }
        Ok(PlanCost::from_estimates(root, estimates)?)
    }

    fn estimate(&self, op: Operator) -> SearchResult<NodeEstimate> {
        self.estimates
            .get(&op)
            .copied()
            .ok_or_else(|| CostError::MissingEstimate(op).into())
    }

    fn price(
        &mut self,
        logical: Operator,
        operator: OperatorData,
        invocation: Invocation,
        outer_columns: &[Column],
    ) -> SearchResult<Candidate> {
        if self.comparisons >= self.limit {
            return Err(SearchError::BudgetExhausted);
        }
        let properties = derive_properties(self.query, self.analyses, &operator)?;
        if !properties
            .required_outer
            .iter()
            .all(|c| outer_columns.contains(c))
        {
            return Err(CostError::InvalidContext(format!("unbound columns at {logical}")).into());
        }
        let mut children = Vec::new();
        for op in operator.inputs() {
            let profile = CardinalityEstimationV1::get_shared(self.query, self.analyses, op)?;
            children.push((self.estimate(op)?, profile));
        }
        let inputs: Vec<_> = children
            .iter()
            .map(|(estimate, profile)| estimate.as_input(profile))
            .collect();
        let output = CardinalityEstimationV1::get_shared(self.query, self.analyses, logical)?;
        let context = invocation.context(self.query, self.analyses.catalog().as_ref());
        self.comparisons += 1;
        let estimate = self.model.estimate(&operator, &inputs, &output, &context)?;
        Ok(Candidate {
            operator,
            estimate,
            properties,
            invocation,
        })
    }

    fn append(&mut self, candidate: Candidate) -> Operator {
        let op = candidate.operator.add(self.query);
        self.estimates.insert(op, candidate.estimate);
        op
    }

    fn ensure_complete(
        &mut self,
        logical: Operator,
        candidate: Candidate,
        invocation: Invocation,
    ) -> SearchResult<Candidate> {
        if candidate.properties.delivery == Delivery::Complete {
            return Ok(candidate);
        }
        let gather = OperatorData::Gather(Gather {
            workers_planned: candidate
                .invocation
                .workers_planned
                .expect("partial scan requested workers"),
            input: self.append(candidate),
        });
        self.price(logical, gather, invocation, &[])
    }

    fn wrapper_candidates(
        &mut self,
        logical: Operator,
        mut inputs: Vec<Candidate>,
        invocation: Invocation,
    ) -> SearchResult<Vec<Candidate>> {
        if let OperatorData::Selection(selection) = logical.get(self.query) {
            self.add_probes(
                selection.input,
                ProbeRequest::Literal(selection.predicate),
                invocation,
                &mut inputs,
            )?;
        }
        inputs
            .into_iter()
            .map(|input| self.implement_wrapper(logical, input, &[]))
            .collect()
    }

    fn implement_wrapper(
        &mut self,
        logical: Operator,
        candidate: Candidate,
        outer_columns: &[Column],
    ) -> SearchResult<Candidate> {
        let invocation = candidate.invocation;
        let execution = Execution::Physical {
            method: (),
            parallelism: candidate.properties.parallelism,
        };
        let input = self.append(candidate);
        let mut physical = logical.get(self.query).clone().map_inputs(|_| input);
        match &mut physical {
            OperatorData::Selection(s) => s.execution = execution,
            OperatorData::Projection(p) => p.execution = execution,
            OperatorData::Map(m) => m.execution = execution,
            OperatorData::Rename(r) => r.execution = execution,
            OperatorData::Output(o) => o.execution = execution,
            OperatorData::Aggregation(a) => {
                a.execution = Execution::Physical {
                    method: AggregateMethod {
                        strategy: AggregateStrategy::Plain,
                        stage: AggregateStage::Single,
                    },
                    parallelism: NonZeroUsize::MIN,
                };
            }
            _ => unreachable!("only unary wrappers reach this point"),
        }
        self.price(logical, physical, invocation, outer_columns)
    }

    fn scans(
        &mut self,
        logical: Operator,
        scan: Scan,
        invocation: Invocation,
    ) -> SearchResult<Vec<Candidate>> {
        let leader = usize::from(self.model.metadata().parallel_leader_participation);
        std::iter::once(None)
            .chain(self.workers.map(Some))
            .map(|workers| {
                let parallelism = workers.map_or(NonZeroUsize::MIN, |n| n.saturating_add(leader));
                let physical = OperatorData::Scan(Scan {
                    execution: Execution::Physical {
                        method: ScanMethod::Sequential {
                            parallel_aware: workers.is_some(),
                        },
                        parallelism,
                    },
                    ..scan.clone()
                });
                self.price(
                    logical,
                    physical,
                    workers.map_or(invocation, |n| invocation.in_workers(n)),
                    &[],
                )
            })
            .collect()
    }

    fn implement_join(
        &mut self,
        logical: Operator,
        method: &JoinMethod,
        outer: Operator,
        inner: Operator,
        invocation: Invocation,
    ) -> SearchResult<Candidate> {
        let OperatorData::Join(join) = logical.get(self.query) else {
            unreachable!("expected a logical join")
        };
        let physical = OperatorData::Join(Join {
            execution: Execution::Physical {
                method: method.clone(),
                parallelism: NonZeroUsize::MIN,
            },
            outer,
            inner,
            ..join.clone()
        });
        self.price(logical, physical, invocation, &[])
    }

    fn join_methods(&mut self, join: &Join) -> SearchResult<[JoinMethod; 2]> {
        let outer = self
            .analyses
            .get::<AvailableColumns>(self.query, join.outer)?;
        let inner = self
            .analyses
            .get::<AvailableColumns>(self.query, join.inner)?;
        if outer.iter().any(|c| inner.contains(c))
            || expr_used_columns(self.query, self.analyses, join.on)?
                .iter()
                .any(|c| !outer.contains(c) && !inner.contains(c))
        {
            return Err(
                CostError::InvalidContext("ambiguous or unbound join columns".into()).into(),
            );
        }
        let key = equalities(self.query, join.on)
            .find_map(|(_, left, right)| {
                let (ExprData::ColumnRef(l), ExprData::ColumnRef(r)) =
                    (left.get(self.query), right.get(self.query))
                else {
                    return None;
                };
                if l.get(self.query).ty != r.get(self.query).ty {
                    return None;
                }
                if outer.contains(l) && inner.contains(r) {
                    Some((left, right))
                } else if outer.contains(r) && inner.contains(l) {
                    Some((right, left))
                } else {
                    None
                }
            })
            .ok_or_else(|| CostError::Unsupported("expected an inner equijoin".into()))?;
        Ok([
            JoinMethod::Hash {
                keys: vec![key],
                build: HashBuild::Private,
            },
            JoinMethod::NestedLoop,
        ])
    }
}
