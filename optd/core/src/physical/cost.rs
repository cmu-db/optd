//! Physical operator costing, independent of the logical optimizer's cost model.

use super::{Execution, JoinMethod, PlanCost, ScanMethod, plan_cost};
use crate::{
    AnalysisError, CardinalityProfile, Catalog, Column, Operator, OperatorData, PlannedQuery,
    QueryContext, Relation,
};
use arrow_schema::DataType;
use std::fmt;
use std::num::NonZeroUsize;

pub type CostResult<T> = Result<T, CostError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CostError {
    LogicalOperator,
    InvalidArity { expected: usize, actual: usize },
    InvalidContext(String),
    ConflictingContext(Operator),
    InvalidOperator(Operator),
    MissingEstimate(Operator),
    Cycle(Operator),
    Unsupported(String),
    Analysis(AnalysisError),
}

impl fmt::Display for CostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LogicalOperator => write!(f, "cannot cost a logical operator"),
            Self::InvalidArity { expected, actual } => {
                write!(f, "expected {expected} input estimates, got {actual}")
            }
            Self::InvalidContext(message) => write!(f, "invalid cost context: {message}"),
            Self::ConflictingContext(op) => write!(f, "conflicting cost contexts for {op}"),
            Self::InvalidOperator(op) => write!(f, "operator {op} is not in this query"),
            Self::MissingEstimate(op) => write!(f, "missing cost estimate for {op}"),
            Self::Cycle(op) => write!(f, "cycle in physical plan at {op}"),
            Self::Unsupported(message) => write!(f, "unsupported physical plan: {message}"),
            Self::Analysis(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for CostError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Analysis(error) => Some(error),
            _ => None,
        }
    }
}

impl From<AnalysisError> for CostError {
    fn from(error: AnalysisError) -> Self {
        Self::Analysis(error)
    }
}

/// Work in planner units for one invocation. Total includes startup and child work.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Cost {
    pub startup: f64,
    pub total: f64,
}

/// Work for the first execution and for one subsequent execution.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ExecutionCost {
    pub first: Cost,
    pub rescan: Cost,
}

/// One physical stream per invocation, without retaining the analysis cache.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct NodeEstimate {
    /// Tuples per participant for a partial stream.
    pub rows: f64,
    /// Estimated bytes per tuple.
    pub width: f64,
    pub cost: ExecutionCost,
}

impl NodeEstimate {
    /// Pair this stream with its full logical population for a parent proposal.
    pub fn as_input(self, statistics: &CardinalityProfile) -> InputEstimate<'_> {
        InputEstimate {
            statistics,
            rows: self.rows,
            width: self.width,
            cost: self.cost,
        }
    }
}

/// A child's physical estimate and the logical statistics for its bindings.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct InputEstimate<'a> {
    pub statistics: &'a CardinalityProfile,
    pub rows: f64,
    pub width: f64,
    pub cost: ExecutionCost,
}

/// Reuse and placement for one proposal, independent of the arena borrow.
#[derive(Clone, Copy, PartialEq)]
pub(super) struct Invocation {
    pub(super) expected_loops: f64,
    // A nested loop charges its first execution again for each call from above.
    first_calls: f64,
    pub(super) workers_planned: Option<NonZeroUsize>,
}

impl Invocation {
    pub(super) const ROOT: Self = Self {
        expected_loops: 1.0,
        first_calls: 1.0,
        workers_planned: None,
    };

    // PostgreSQL enumerates loop inners before the enclosing join exists.
    pub(super) fn for_inner(self, method: &JoinMethod, outer_rows: f64) -> Self {
        let policy = match method {
            JoinMethod::NestedLoop => RescanPolicy::Restart,
            JoinMethod::Hash { .. } => RescanPolicy::Inherit,
        };
        self.inputs(policy).1.scale_inner(method, outer_rows)
    }

    // For a stored plan the model's policy has already determined first calls.
    // Multiplicity alone must not manufacture new lifetimes for inherited inputs.
    pub(super) fn scale_inner(self, method: &JoinMethod, outer_rows: f64) -> Self {
        match method {
            JoinMethod::NestedLoop => Self {
                expected_loops: self.expected_loops * outer_rows,
                ..self
            },
            JoinMethod::Hash { .. } => self,
        }
    }

    pub(super) fn has_rescans(self) -> bool {
        self.expected_loops > self.first_calls
    }

    pub(super) fn policy(
        self,
        model: &(impl CostModel + ?Sized),
        operator: &OperatorData,
        query: &QueryContext,
        analyses: &mut crate::AnalysisContext,
    ) -> CostResult<RescanPolicy> {
        if !self.has_rescans() {
            return Ok(RescanPolicy::Inherit);
        }
        let catalog = analyses.catalog().clone();
        model.rescan_policy(operator, &self.context(query, catalog.as_ref()), analyses)
    }

    pub(super) fn inputs(self, policy: RescanPolicy) -> (Self, Self) {
        let fresh = Self {
            first_calls: self.expected_loops,
            ..self
        };
        let once = Self {
            expected_loops: self.first_calls,
            ..self
        };
        match policy {
            RescanPolicy::Inherit => (self, self),
            RescanPolicy::Restart => (fresh, fresh),
            RescanPolicy::ReuseBuild => (self, once),
            RescanPolicy::Replay => (once, once),
        }
    }

    pub(super) fn in_workers(self, workers: NonZeroUsize) -> Self {
        Self {
            workers_planned: Some(workers),
            ..self
        }
    }

    pub(super) fn context<'a>(
        self,
        query: &'a QueryContext,
        catalog: &'a dyn Catalog,
    ) -> CostContext<'a> {
        CostContext {
            query,
            catalog,
            expected_loops: self.expected_loops,
            workers_planned: self.workers_planned,
        }
    }
}

/// The same query, catalog, repetition count and worker request for one proposal.
#[derive(Clone, Copy)]
pub struct CostContext<'a> {
    pub query: &'a QueryContext,
    pub catalog: &'a dyn Catalog,
    /// Expected invocations across enclosing loops, not a cost multiplier.
    pub expected_loops: f64,
    /// The enclosing gather's worker request. `None` denotes the serial region.
    pub workers_planned: Option<NonZeroUsize>,
}

impl<'a> CostContext<'a> {
    /// Start in the serial region with one invocation.
    pub fn new(query: &'a QueryContext, catalog: &'a dyn Catalog) -> Self {
        Invocation::ROOT.context(query, catalog)
    }

    /// Check a proposal before a model indexes its input estimates.
    pub fn validate(
        &self,
        operator: &OperatorData,
        inputs: &[InputEstimate<'_>],
    ) -> CostResult<()> {
        let degree = operator.parallelism().ok_or(CostError::LogicalOperator)?;
        let expected = operator.inputs().len();
        if inputs.len() != expected {
            return Err(CostError::InvalidArity {
                expected,
                actual: inputs.len(),
            });
        }
        if !(self.expected_loops.is_finite() && self.expected_loops >= 0.0) {
            return Err(CostError::InvalidContext("invalid repetition count".into()));
        }
        let valid_degree = match self.workers_planned {
            None => degree == NonZeroUsize::MIN,
            Some(workers) => matches!(degree.get().checked_sub(workers.get()), Some(0 | 1)),
        };
        if !valid_degree {
            return Err(CostError::InvalidContext(format!(
                "parallelism {degree} does not match worker request {:?}",
                self.workers_planned
            )));
        }
        Ok(())
    }
}

pub(super) fn tuple_width(columns: impl IntoIterator<Item = Column>, query: &QueryContext) -> f64 {
    columns
        .into_iter()
        .map(|column| match &column.get(query).ty {
            DataType::Null => 0.0,
            DataType::Boolean => 1.0,
            DataType::FixedSizeBinary(n) => f64::from(*n),
            ty => ty.primitive_width().unwrap_or(32) as f64,
        })
        .sum()
}

/// How a node obtains its inputs on a subsequent execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RescanPolicy {
    /// Pass rescans through to the inputs.
    Inherit,
    /// Pay the first cost again, including all input startups.
    Restart,
    /// Rescan the probe input but retain the hash table.
    ReuseBuild,
    /// Replay stored output without executing the input again.
    Replay,
}

impl RescanPolicy {
    pub(super) fn apply(self, mut estimate: NodeEstimate) -> NodeEstimate {
        if self == Self::Restart {
            estimate.cost.rescan = estimate.cost.first;
        }
        estimate
    }
}

/// Prices physical methods without selecting them or changing the query.
pub trait CostModel {
    /// Determine which children execute before pricing a repeated operator.
    /// The default preserves the model's rescan charge and invocation counts.
    fn rescan_policy(
        &self,
        _operator: &OperatorData,
        _context: &CostContext<'_>,
        _analyses: &mut crate::AnalysisContext,
    ) -> CostResult<RescanPolicy> {
        Ok(RescanPolicy::Inherit)
    }

    /// Price a payload, given inclusive child costs in `Relation::inputs` order.
    /// Implementations called directly should use [`CostContext::validate`].
    fn cost(
        &self,
        operator: &OperatorData,
        inputs: &[InputEstimate<'_>],
        output: &CardinalityProfile,
        context: &CostContext<'_>,
    ) -> CostResult<ExecutionCost>;

    /// Estimate a stream's share of the population. The default splits aware
    /// scans evenly and preserves the outer stream's share through its parents.
    /// Engines can override this for skew, rounding, or partial aggregation.
    fn output_rows(
        &self,
        operator: &OperatorData,
        inputs: &[InputEstimate<'_>],
        output: &CardinalityProfile,
        _context: &CostContext<'_>,
    ) -> CostResult<f64> {
        let rows = output.rows.value;
        match operator {
            OperatorData::Gather(_) | OperatorData::GatherMerge(_) => Ok(rows),
            OperatorData::Scan(scan) => {
                let Execution::Physical {
                    method,
                    parallelism,
                } = &scan.execution
                else {
                    return Err(CostError::LogicalOperator);
                };
                let aware = match method {
                    ScanMethod::Sequential { parallel_aware } => *parallel_aware,
                    ScanMethod::BTree(scan) => scan.parallel_aware,
                };
                Ok(if aware {
                    rows / parallelism.get() as f64
                } else {
                    rows
                })
            }
            _ => match inputs.first() {
                Some(input) if input.statistics.rows.value > 0.0 => {
                    Ok(rows * (input.rows / input.statistics.rows.value))
                }
                _ => Ok(rows),
            },
        }
    }

    /// Estimate tuple bytes from Arrow types. Use 32 bytes for variable-width
    /// or nested values unless the model supplies its own storage statistics.
    fn output_width(
        &self,
        _operator: &OperatorData,
        _inputs: &[InputEstimate<'_>],
        output: &CardinalityProfile,
        context: &CostContext<'_>,
    ) -> CostResult<f64> {
        Ok(tuple_width(output.columns.keys().copied(), context.query))
    }

    /// Prepare a candidate or existing node for use as a child. Calls `cost` once.
    fn estimate(
        &self,
        operator: &OperatorData,
        inputs: &[InputEstimate<'_>],
        output: &CardinalityProfile,
        context: &CostContext<'_>,
    ) -> CostResult<NodeEstimate> {
        context.validate(operator, inputs)?;
        Ok(NodeEstimate {
            cost: self.cost(operator, inputs, output, context)?,
            rows: self.output_rows(operator, inputs, output, context)?,
            width: self.output_width(operator, inputs, output, context)?,
        })
    }

    /// Cost the supplied physical root without running the optimizer or changing the arena.
    /// Shared nodes are priced once. Reuse with different loop counts or worker
    /// requests returns [`CostError::ConflictingContext`].
    fn cost_plan(&self, plan: &PlannedQuery, root: Operator) -> CostResult<PlanCost> {
        plan_cost::cost_plan(self, plan, root)
    }
}
