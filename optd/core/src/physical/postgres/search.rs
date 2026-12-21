//! Opt-in PostgreSQL method selection on a fixed logical tree.

mod index;
#[cfg(test)]
mod tests;

use super::{PgPlanningMetadata, PostgresCostModel, equalities};
use crate::physical::properties::{Delivery, PhysicalProperties, derive_properties};
use crate::physical::{
    AggregateMethod, AggregateStage, AggregateStrategy, CostContext, CostError, CostModel,
    HashBuild, JoinMethod, NodeEstimate, PlanCost, ScanMethod,
};
use crate::{
    AnalysisContext, AnalysisError, AvailableColumns, CardinalityEstimationV1, Execution, ExprData,
    Gather, Join, JoinType, Operator, OperatorData, OptimizeError, OptimizeResult, Pass,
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
        let invalid = |error: CostError| OptimizeError::PassError {
            pass: self.name(),
            message: error.to_string(),
        };
        let model = PostgresCostModel::new(&self.metadata).map_err(invalid)?;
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
        match search.select(logical_root) {
            Ok(cost) => Ok(PhysicalDecision::Selected {
                cost,
                comparisons: search.comparisons,
            }),
            Err(SearchError::BudgetExhausted) => {
                Ok(PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted {
                    limit,
                }))
            }
            Err(SearchError::Cost(CostError::Unsupported(reason))) => {
                Ok(PhysicalDecision::Skipped(PhysicalSkip::Unsupported(reason)))
            }
            Err(SearchError::Cost(error)) => Err(invalid(error)),
        }
    }
}

enum SearchError {
    BudgetExhausted,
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
            .complete(logical, 1.0)?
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
        loops: f64,
    ) -> SearchResult<Candidate> {
        if self.comparisons >= self.limit {
            return Err(SearchError::BudgetExhausted);
        }
        let properties = derive_properties(self.query, self.analyses, &operator)?;
        if !properties.required_outer.is_empty() {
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
        let context = CostContext {
            query: self.query,
            catalog: self.analyses.catalog().as_ref(),
            expected_loops: loops,
            workers_planned: match properties.delivery {
                Delivery::Partial => self.workers,
                Delivery::Complete => None,
            },
        };
        self.comparisons += 1;
        let estimate = self.model.estimate(&operator, &inputs, &output, &context)?;
        Ok(Candidate {
            operator,
            estimate,
            properties,
        })
    }

    fn append(&mut self, candidate: Candidate) -> Operator {
        let op = candidate.operator.add(self.query);
        self.estimates.insert(op, candidate.estimate);
        op
    }

    fn complete(&mut self, logical: Operator, loops: f64) -> SearchResult<Vec<Candidate>> {
        self.paths(logical, loops)?
            .into_iter()
            .map(|path| {
                if path.properties.delivery == Delivery::Complete {
                    return Ok(path);
                }
                let gather = OperatorData::Gather(Gather {
                    input: self.append(path),
                    workers_planned: self.workers.expect("partial scan requested workers"),
                });
                self.price(logical, gather, loops)
            })
            .collect()
    }

    // Keep row-local wrappers below Gather. Output, joins and plain aggregates
    // consume complete streams, even with one worker and no participating leader.
    fn paths(&mut self, logical: Operator, loops: f64) -> SearchResult<Vec<Candidate>> {
        if self.query.subqueries(logical).next().is_some() {
            return Err(CostError::Unsupported("subquery expression".into()).into());
        }
        let paths = match logical.get(self.query) {
            OperatorData::Scan(scan) => return self.scans(logical, scan.clone(), loops),
            OperatorData::Join(join) if join.join_type == JoinType::Inner => {
                return self.joins(logical, join.clone(), loops);
            }
            OperatorData::Selection(s) => {
                let (input, predicate) = (s.input, s.predicate);
                let mut paths = self.paths(input, loops)?;
                if let OperatorData::Scan(scan) = input.get(self.query) {
                    self.add_probes(input, scan.clone(), predicate, loops, &mut paths)?;
                }
                paths
            }
            OperatorData::Projection(p) => self.paths(p.input, loops)?,
            OperatorData::Map(m) => self.paths(m.input, loops)?,
            OperatorData::Rename(r) => self.paths(r.input, loops)?,
            OperatorData::Output(o) => self.complete(o.input, loops)?,
            OperatorData::Aggregation(a) if a.keys.is_empty() => self.complete(a.input, loops)?,
            _ => {
                return Err(
                    CostError::Unsupported(format!("fixed-tree search at {logical}")).into(),
                );
            }
        };
        paths
            .into_iter()
            .map(|path| {
                let execution = Execution::Physical {
                    method: (),
                    parallelism: path.properties.parallelism,
                };
                let input = self.append(path);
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
                self.price(logical, physical, loops)
            })
            .collect()
    }

    fn scans(&mut self, logical: Operator, scan: Scan, loops: f64) -> SearchResult<Vec<Candidate>> {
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
                self.price(logical, physical, loops)
            })
            .collect()
    }

    fn join_inputs(&mut self, logical: Operator, loops: f64) -> SearchResult<Vec<Candidate>> {
        let mut frontier: Vec<Candidate> = Vec::new();
        for path in self.complete(logical, loops)? {
            if !frontier.iter().any(|p| p.dominates(&path)) {
                frontier.retain(|p| !path.dominates(p));
                frontier.push(path);
            }
        }
        Ok(frontier)
    }

    fn joins(&mut self, logical: Operator, join: Join, loops: f64) -> SearchResult<Vec<Candidate>> {
        let methods = self.join_methods(&join)?;
        let mut paths = Vec::new();
        for outer_path in self.join_inputs(join.outer, loops)? {
            let probes = loops * outer_path.estimate.rows;
            let outer = self.append(outer_path);
            for method in &methods {
                let inner_loops = match method {
                    JoinMethod::NestedLoop => probes,
                    JoinMethod::Hash { .. } => loops,
                };
                for inner_path in self.join_inputs(join.inner, inner_loops)? {
                    let physical = OperatorData::Join(Join {
                        execution: Execution::Physical {
                            method: method.clone(),
                            parallelism: NonZeroUsize::MIN,
                        },
                        outer,
                        inner: self.append(inner_path),
                        ..join.clone()
                    });
                    paths.push(self.price(logical, physical, loops)?);
                }
            }
        }
        Ok(paths)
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
