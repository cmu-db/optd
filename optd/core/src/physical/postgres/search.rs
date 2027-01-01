//! Opt-in PostgreSQL method selection on a fixed logical tree.

mod build;
mod fixed;
mod hash_reversal;
mod index;
#[cfg(test)]
mod tests;

use self::index::ProbeRequest;
use super::{PgPlanningMetadata, PostgresCostModel, equalities};
use crate::physical::cost::Invocation;
use crate::physical::properties::{Delivery, PhysicalProperties, derive_properties};
use crate::physical::{
    AggregateMethod, AggregateStage, AggregateStrategy, CostError, CostModel, HashBuild,
    JoinMethod, NodeEstimate, PlanCost, ScanMethod,
};
use crate::{
    AnalysisContext, AnalysisError, AvailableColumns, CardinalityEstimationV1, Column, Execution,
    ExprData, Gather, Join, JoinType, Operator, OperatorData, OptimizeError, OptimizeResult, Pass,
    PhysicalDecision, PhysicalPlanner, PhysicalSkip, QueryContext, Relation, Scan, TableRef,
    expr_used_columns,
};
use std::collections::{BTreeMap, HashMap};
use std::num::{NonZeroU32, NonZeroUsize};

pub(super) type HashColumnWidths = BTreeMap<TableRef, BTreeMap<String, NonZeroU32>>;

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

#[derive(Clone, Debug)]
struct SharedBuildGuard {
    outer_worker_cap: Option<NonZeroUsize>,
    min_scan_bytes: u64,
    overrides: BTreeMap<TableRef, usize>,
}

/// Opt-in policies for a fixed-tree search. The default enables none of them.
#[derive(Debug, Default, Clone)]
#[non_exhaustive]
pub struct SearchOptions {
    /// Use page-based height estimates when a unique B-tree has no measurement.
    pub estimated_heights: bool,
    /// Price an inner join subtree below unsupported output wrappers for advice only.
    pub join_subtree_fallback: bool,
    /// Consider reversing an inner join to use a parameterized unique B-tree probe.
    pub bidirectional_index_probes: bool,
    probe_rotation: bool,
    delayed_probes: bool,
    hash_reversal: Option<HashColumnWidths>,
    hash_comparison: Option<HashColumnWidths>,
    shared_guard: Option<SharedBuildGuard>,
}

impl SearchOptions {
    /// Permit page-based estimates for missing unique B-tree heights.
    pub fn with_estimated_heights(mut self) -> Self {
        self.estimated_heights = true;
        self
    }

    /// Try join-subtree advice when an unsupported output wrapper prevents full search.
    /// Both attempts draw from the same comparison budget.
    pub fn with_join_subtree_fallback(mut self) -> Self {
        self.join_subtree_fallback = true;
        self
    }

    /// Consider reversed parameterized unique B-tree probes.
    pub fn with_bidirectional_index_probes(mut self) -> Self {
        self.bidirectional_index_probes = true;
        self
    }

    /// Also consider hashing two inputs before a bound unique lookup.
    /// Only active for serial probe rotation with bidirectional probes, hash
    /// comparison and a shared-build guard. Never applied inside a loop inner.
    pub fn with_delayed_probes(mut self) -> Self {
        self.delayed_probes = true;
        self
    }

    /// Also try probing a leaf before its adjacent inner join during hash comparison.
    pub fn with_probe_rotation(mut self) -> Self {
        self.probe_rotation = true;
        self
    }

    /// Protect partial inputs during serial hash comparison. A table override of
    /// zero disables workers; omitted tables use the exported heap threshold.
    pub fn with_shared_build_guard(
        mut self,
        min_scan_bytes: u64,
        overrides: BTreeMap<TableRef, usize>,
    ) -> Self {
        self.shared_guard = Some(SharedBuildGuard {
            outer_worker_cap: None,
            min_scan_bytes,
            overrides,
        });
        self
    }

    /// Apply the shared-build guard, then compare the winning root hash with
    /// its reverse at the predicted outer scan's worker count. Limit only
    /// this comparison by the global pool; zero leaves the shared guard alone.
    pub fn with_outer_degree_guard(
        mut self,
        min_scan_bytes: u64,
        overrides: BTreeMap<TableRef, usize>,
        global_workers: usize,
    ) -> Self {
        self.shared_guard = Some(SharedBuildGuard {
            outer_worker_cap: NonZeroUsize::new(global_workers),
            min_scan_bytes,
            overrides,
        });
        self
    }

    /// Compare both private hash orientations before pruning. Project live join inputs
    /// and price them using exported datum widths where available. Supersedes reversal.
    pub fn with_hash_comparison(
        mut self,
        widths: BTreeMap<TableRef, BTreeMap<String, NonZeroU32>>,
    ) -> Self {
        self.hash_comparison = Some(widths);
        self
    }

    /// Try reversing winning private inner hash joins with the remaining search budget.
    /// Optional average datum widths are keyed by base table and stored column name.
    /// An empty map enables reversal using only type widths. Widths do not change costs.
    pub fn with_hash_reversal(
        mut self,
        hash_widths: BTreeMap<TableRef, BTreeMap<String, NonZeroU32>>,
    ) -> Self {
        self.hash_reversal = Some(hash_widths);
        self
    }
}

/// Terminal planner for scans, SQL wrappers, scalar aggregates and inner equijoins.
/// Register with [`crate::PassManager::add_physical_planner`]. Unsupported plans
/// and exhausted budgets leave the logical root active.
pub struct PostgresPhysicalPlanning {
    /// PostgreSQL settings and storage estimates for this search.
    pub metadata: PgPlanningMetadata,
    /// Optional alternatives and pricing limit.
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
        self.plan_with_options(query, analyses, logical_root, &SearchOptions::default())
    }
}

struct ConfiguredPlanning(PostgresPhysicalPlanning, SearchOptions);

impl Pass for ConfiguredPlanning {
    fn name(&self) -> &'static str {
        self.0.name()
    }
}

impl PhysicalPlanner for ConfiguredPlanning {
    fn plan(
        &mut self,
        query: &mut QueryContext,
        analyses: &mut AnalysisContext,
        logical_root: Operator,
    ) -> OptimizeResult<PhysicalDecision> {
        self.0
            .plan_with_options(query, analyses, logical_root, &self.1)
    }
}

impl PostgresPhysicalPlanning {
    /// Permit page-based estimates for missing unique B-tree heights. For
    /// recosting, also enable [`PostgresCostModel::with_estimated_heights`].
    pub fn with_estimated_heights(self) -> impl PhysicalPlanner {
        self.with_options(SearchOptions::default().with_estimated_heights())
    }

    /// If an unsupported output wrapper prevents full search, try pricing the
    /// join beneath it. The result is advice only and never replaces the full root.
    /// Both attempts draw from the same comparison budget.
    pub fn with_join_subtree_fallback(self) -> impl PhysicalPlanner {
        self.with_options(SearchOptions::default().with_join_subtree_fallback())
    }

    /// Try reversing winning private inner hash joins using the remaining search budget.
    /// Optional average datum widths are keyed by base table and stored column name.
    /// Missing widths use type estimates. Widths do not change plan costing.
    pub fn with_hash_reversal(
        self,
        hash_widths: BTreeMap<TableRef, BTreeMap<String, NonZeroU32>>,
    ) -> impl PhysicalPlanner {
        self.with_options(SearchOptions::default().with_hash_reversal(hash_widths))
    }

    /// Combines [`Self::with_join_subtree_fallback`] and [`Self::with_hash_reversal`].
    pub fn with_join_subtree_fallback_and_hash_widths(
        self,
        hash_widths: BTreeMap<TableRef, BTreeMap<String, NonZeroU32>>,
    ) -> impl PhysicalPlanner {
        self.with_options(
            SearchOptions::default()
                .with_join_subtree_fallback()
                .with_hash_reversal(hash_widths),
        )
    }

    /// Enable one or more search policies. The order of the option setters does not matter.
    /// For standalone recosting, also enable estimated heights on the cost model if used here.
    pub fn with_options(self, options: SearchOptions) -> impl PhysicalPlanner {
        ConfiguredPlanning(self, options)
    }

    fn plan_with_options(
        &self,
        query: &mut QueryContext,
        analyses: &mut AnalysisContext,
        logical_root: Operator,
        options: &SearchOptions,
    ) -> OptimizeResult<PhysicalDecision> {
        let invalid = |error: CostError| OptimizeError::PassError {
            pass: self.name(),
            message: error.to_string(),
        };
        let mut model = PostgresCostModel::new(&self.metadata).map_err(invalid)?;
        if options.estimated_heights {
            model = model.with_estimated_heights();
        }
        if let Some(widths) = &options.hash_comparison {
            model = model.with_column_widths(widths);
        }
        let workers = self.required.workers_planned.and_then(|n| {
            NonZeroUsize::new(n.get().min(self.metadata.max_parallel_workers_per_gather))
        });
        let limit = self.required.comparison_budget.min(MAX_COMPARISONS);
        let mut search = Search {
            query,
            analyses,
            model,
            hash_reversal: options
                .hash_reversal
                .as_ref()
                .filter(|_| options.hash_comparison.is_none()),
            compare_hash_builds: options.hash_comparison.is_some(),
            shared_guard: options
                .shared_guard
                .as_ref()
                .filter(|_| options.hash_comparison.is_some() && workers.is_none()),
            workers,
            bidirectional_index_probes: options.bidirectional_index_probes,
            delayed_probes: options.delayed_probes
                && options.shared_guard.is_some()
                && workers.is_none(),
            probe_rotation: options.probe_rotation
                && options.hash_comparison.is_some()
                && options.bidirectional_index_probes,
            limit,
            comparisons: 0,
            estimates: HashMap::new(),
        };
        let mut search_root = logical_root;
        let result = match search.prepare_root(logical_root).and_then(|root| {
            search_root = root;
            search.select(root)
        }) {
            Ok(cost) => {
                return Ok(PhysicalDecision::Selected {
                    cost,
                    comparisons: search.comparisons,
                });
            }
            Err(SearchError::UnsupportedWrapper { at, reason }) => {
                if options.join_subtree_fallback
                    && let Some(join) = search.join_below(search_root, at)
                {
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

enum CandidateOperator {
    Pending(OperatorData),
    Stored(Operator),
}

struct Candidate {
    operator: CandidateOperator,
    estimate: NodeEstimate,
    properties: PhysicalProperties,
    partial_cpu: Option<f64>,
    invocation: Invocation,
}

impl Candidate {
    // A parent can repeat its inner or reuse a hash build and pay only probe work.
    fn dominates(&self, other: &Self) -> bool {
        let (x, y) = (self.estimate.cost, other.estimate.cost);
        self.properties == other.properties
            && self.partial_cpu >= other.partial_cpu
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
    hash_reversal: Option<&'a HashColumnWidths>,
    compare_hash_builds: bool,
    shared_guard: Option<&'a SharedBuildGuard>,
    workers: Option<NonZeroUsize>,
    bidirectional_index_probes: bool,
    probe_rotation: bool,
    delayed_probes: bool,
    limit: usize,
    comparisons: usize,
    estimates: HashMap<Operator, NodeEstimate>,
}

impl<'a> Search<'a> {
    // The placement heuristic prices one execution, not reuse under a loop.
    fn guard_for(&self, invocation: Invocation) -> Option<&'a SharedBuildGuard> {
        self.shared_guard
            .filter(|_| invocation.expected_loops <= 1.0)
    }

    fn prepare_root(&mut self, logical: Operator) -> SearchResult<Operator> {
        if !self.compare_hash_builds {
            return Ok(logical);
        }
        let required = self.analyses.get::<AvailableColumns>(self.query, logical)?;
        self.project_join_inputs(logical, required.into_iter().collect())
    }

    fn select(&mut self, logical: Operator) -> SearchResult<PlanCost> {
        let mut candidates = self.complete(logical, Invocation::ROOT)?;
        let (mut winner, _) = candidates
            .iter()
            .enumerate()
            .min_by(|(_, a), (_, b)| {
                a.estimate
                    .cost
                    .first
                    .total
                    .total_cmp(&b.estimate.cost.first.total)
            })
            .ok_or_else(|| CostError::Unsupported("no complete path".into()))?;
        if let Some(guard) = self.shared_guard
            && let Some(cap) = guard.outer_worker_cap
        {
            winner = self.prefer_outer_degree(&candidates, winner, guard, cap)?;
        }
        let baseline = self.append(candidates.swap_remove(winner));
        let root = if self.hash_reversal.is_some() {
            self.prefer_hash_reversal(baseline)?
        } else {
            baseline
        };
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
        self.price_candidate(
            logical,
            CandidateOperator::Pending(operator),
            invocation,
            outer_columns,
        )
    }

    fn price_candidate(
        &mut self,
        logical: Operator,
        candidate: CandidateOperator,
        invocation: Invocation,
        outer_columns: &[Column],
    ) -> SearchResult<Candidate> {
        if self.comparisons >= self.limit {
            return Err(SearchError::BudgetExhausted);
        }
        // Reserve this comparison before repricing any descendants.
        self.comparisons += 1;
        let (candidate, policy) = match candidate {
            CandidateOperator::Pending(data) => {
                let policy = invocation.policy(&self.model, &data, self.query, self.analyses)?;
                let data = self.adjust_inputs(data, invocation, policy)?;
                (CandidateOperator::Pending(data), policy)
            }
            CandidateOperator::Stored(op) => {
                let policy = invocation.policy(
                    &self.model,
                    op.get(self.query),
                    self.query,
                    self.analyses,
                )?;
                (CandidateOperator::Stored(op), policy)
            }
        };
        let operator = match &candidate {
            CandidateOperator::Pending(data) => data,
            CandidateOperator::Stored(op) => op.get(self.query),
        };
        let properties = derive_properties(self.query, self.analyses, operator)?;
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
        // A swapped join and its consumers can have a different profile from the
        // logical tree. Use the same physical handles that standalone recost sees.
        let candidate = match candidate {
            CandidateOperator::Pending(operator)
                if self.bidirectional_index_probes || self.compare_hash_builds =>
            {
                CandidateOperator::Stored(operator.add(self.query))
            }
            candidate => candidate,
        };
        let (output, operator) = match &candidate {
            CandidateOperator::Stored(op) => (*op, op.get(self.query)),
            CandidateOperator::Pending(data) => (logical, data),
        };
        let output = CardinalityEstimationV1::get_shared(self.query, self.analyses, output)?;
        let context = invocation.context(self.query, self.analyses.catalog().as_ref());
        let estimate = policy.apply(self.model.estimate(operator, &inputs, &output, &context)?);
        let partial_cpu = match (&candidate, self.guard_for(invocation)) {
            (CandidateOperator::Stored(op), Some(guard)) if properties.worker_safe => {
                self.partial_scan_cpu(*op, guard)
            }
            _ => None,
        };
        Ok(Candidate {
            partial_cpu,
            operator: candidate,
            estimate,
            properties,
            invocation,
        })
    }

    fn append(&mut self, candidate: Candidate) -> Operator {
        let op = match candidate.operator {
            CandidateOperator::Pending(data) => data.add(self.query),
            CandidateOperator::Stored(op) => op,
        };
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
