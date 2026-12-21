//! Physical execution decisions in the query arena. Derived properties and
//! costs belong to the consumer of a root, not to these immutable decisions.

mod aggregate;
pub mod properties;
#[cfg(test)]
mod tests;
pub use aggregate::{AggregateState, AggregateStateError};

pub mod cost;
pub mod plan_cost;
pub mod postgres;
pub use cost::{
    Cost, CostContext, CostError, CostModel, CostResult, ExecutionCost, InputEstimate, NodeEstimate,
};
pub use plan_cost::PlanCost;

use crate::{Expr, Operator, OperatorData, SortKey};
use std::num::NonZeroUsize;

/// The method selected for a node, or no selection for a logical operator.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Execution<M = ()> {
    #[default]
    Logical,
    Physical {
        method: M,
        /// Maximum planned participants, including an eligible leader.
        parallelism: NonZeroUsize,
    },
}

impl<M> Execution<M> {
    /// Logical operators have no degree, not even a serial one.
    pub fn parallelism(&self) -> Option<NonZeroUsize> {
        match self {
            Self::Logical => None,
            Self::Physical { parallelism, .. } => Some(*parallelism),
        }
    }
}

impl OperatorData {
    /// Planned participants in this node's output region. Gathers emit on the leader.
    pub fn parallelism(&self) -> Option<NonZeroUsize> {
        match self {
            Self::Scan(op) => op.execution.parallelism(),
            Self::ConstScan(op) => op.execution.parallelism(),
            Self::Selection(op) => op.execution.parallelism(),
            Self::Map(op) => op.execution.parallelism(),
            Self::TableFunction(op) => op.execution.parallelism(),
            Self::Join(op) => op.execution.parallelism(),
            Self::CrossProduct(op) => op.execution.parallelism(),
            Self::Sort(op) => op.execution.parallelism(),
            Self::Limit(op) => op.execution.parallelism(),
            Self::Aggregation(op) => op.execution.parallelism(),
            Self::Projection(op) => op.execution.parallelism(),
            Self::Output(op) => op.execution.parallelism(),
            Self::Rename(op) => op.execution.parallelism(),
            Self::Gather(_) | Self::GatherMerge(_) => Some(NonZeroUsize::MIN),
        }
    }

    /// Tests this payload only, not its children or other roots in the arena.
    pub fn is_logical(&self) -> bool {
        self.parallelism().is_none()
    }
}

/// Collects participant streams without preserving order.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Gather {
    pub input: Operator,
    /// Requested background workers, excluding the leader.
    pub workers_planned: NonZeroUsize,
}

/// Merges sorted participant streams into one ordered leader stream.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GatherMerge {
    pub input: Operator,
    /// Requested background workers, excluding the leader.
    pub workers_planned: NonZeroUsize,
    pub keys: Vec<SortKey>,
}

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ScanMethod {
    Sequential {
        parallel_aware: bool,
    },
    /// Keep variable index metadata out of the common logical arena slot.
    BTree(Box<BTreeScan>),
}

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BTreeScan {
    pub index: IndexRef,
    pub direction: ScanDirection,
    pub index_only: bool,
    pub bounds: Vec<IndexBound>,
    pub parallel_aware: bool,
}

/// An index on the enclosing scan's table, bound to this scan occurrence.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IndexRef {
    pub name: String,
    /// Key order for forward scans.
    pub keys: Vec<IndexKey>,
}

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IndexKey {
    pub order: SortKey,
    pub collation: Option<String>,
}

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScanDirection {
    Forward,
    Backward,
}

/// A conjunct used to restrict an index scan. The original predicate remains
/// on the selection or join, even when the index check is exact.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IndexBound {
    /// Zero-based index key position.
    pub key: usize,
    /// Bound predicate, possibly referencing an outer column.
    pub predicate: Expr,
    pub recheck: bool,
}

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum JoinMethod {
    /// Equijoin keys in (outer, inner) order.
    Hash {
        keys: Vec<(Expr, Expr)>,
        build: HashBuild,
    },
    NestedLoop,
}

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HashBuild {
    Private,
    Shared,
}

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AggregateMethod {
    pub strategy: AggregateStrategy,
    pub stage: AggregateStage,
}

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggregateStrategy {
    Plain,
    Hash,
    Sorted,
}

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggregateStage {
    Single,
    Partial,
    Final,
}
