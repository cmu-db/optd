//! Opt-in PostgreSQL 19 costs for physical operators. Construct a
//! [`PostgresCostModel`] with a borrowed [`PgPlanningMetadata`] snapshot.
//! Use [`CostModel::estimate`](super::CostModel::estimate) with supplied row
//! estimates or [`CostModel::cost_plan`](super::CostModel::cost_plan) for a
//! fixed tree. The latter uses core cardinality estimates, not PostgreSQL
//! selectivity. For example, different filter estimates change Gather costs.
//!
//! The model assumes a 64-bit server with 8-byte alignment and unit-cost
//! built-in operators. Hash joins use the supplied distinct count, PG19's
//! optional base-key skew evidence and the output row estimate for hash
//! matches before residual checks. Missing evidence retains PG19's conservative
//! unknown most-common-value rule. No catalog I/O is required. The model
//! neither chooses methods nor validates plan properties.

mod cost;
mod metadata;
mod probe;
pub mod search;

use crate::{BinaryOp, Expr, ExprData, NaryOp, QueryContext};
pub use cost::PostgresCostModel;
pub use metadata::{
    PgHashKeyStats, PgPlanningMetadata, PgRelationStats, PgTreeHeight, PgUniqueBTree,
};

/// Only equality conjuncts can serve as a hash key. Preserve the original
/// predicate handle so costing can exclude that one comparison from residuals.
fn equalities(
    query: &QueryContext,
    predicate: Expr,
) -> impl Iterator<Item = (Expr, Expr, Expr)> + '_ {
    let mut pending = vec![predicate];
    std::iter::from_fn(move || {
        while let Some(expr) = pending.pop() {
            match expr.get(query) {
                ExprData::Nary {
                    op: NaryOp::And,
                    exprs,
                } => pending.extend(exprs.iter().rev().copied()),
                ExprData::Binary {
                    op: BinaryOp::Eq,
                    left,
                    right,
                } => return Some((expr, *left, *right)),
                _ => {}
            }
        }
        None
    })
}
