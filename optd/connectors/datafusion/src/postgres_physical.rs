//! Render the terminal decision. Search, validation and pricing belong to core.
use optd_core::{
    DisplayNode, Execution, Join, PhysicalDecision, PhysicalPlanningResult, PhysicalSkip,
    QueryContext, QueryFormatter, Scan,
    physical::{JoinMethod, ScanMethod},
};
use serde::Serialize;

use super::postgres_advisor::{
    AdvisorError, JoinTree, quote_hint_identifier, safe_hint_identifier,
};

/// Outcome of the fixed-tree search, with estimates in PostgreSQL planner units.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PhysicalAdvice {
    Selected {
        comparisons: usize,
        plan: DisplayNode,
    },
    Unsupported {
        reason: String,
    },
    BudgetExhausted {
        limit: usize,
    },
}

impl PhysicalAdvice {
    pub(crate) fn render(
        result: &PhysicalPlanningResult,
        query: &QueryContext,
    ) -> Result<Self, AdvisorError> {
        Ok(match &result.decision {
            PhysicalDecision::Selected { cost, comparisons } => Self::Selected {
                comparisons: *comparisons,
                plan: QueryFormatter::new(query)
                    .format_root(cost.root(), Some(cost))
                    .map_err(|e| AdvisorError::new("optimization_failed", e.to_string()))?,
            },
            PhysicalDecision::Skipped(PhysicalSkip::Unsupported(reason)) => Self::Unsupported {
                reason: reason.clone(),
            },
            PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted { limit }) => {
                Self::BudgetExhausted { limit: *limit }
            }
        })
    }
}

pub(crate) fn scan_hint(
    scan: &Scan,
    alias: &str,
    hints: &mut Vec<String>,
) -> Result<(), AdvisorError> {
    let Execution::Physical { method, .. } = &scan.execution else {
        return Ok(());
    };
    let alias = quote_hint_identifier(alias);
    hints.push(match method {
        ScanMethod::Sequential { .. } => format!("SeqScan({alias})"),
        ScanMethod::BTree(path) => {
            if !safe_hint_identifier(&path.index.name) {
                return Err(AdvisorError::new(
                    "unsafe_index",
                    "index name cannot be represented safely inside a hint comment",
                ));
            }
            let name = quote_hint_identifier(&path.index.name);
            format!("IndexScan({alias} {name})")
        }
    });
    Ok(())
}

pub(crate) fn join_hint(join: &Join, tree: &JoinTree, hints: &mut Vec<String>) {
    let Execution::Physical { method, .. } = &join.execution else {
        return;
    };
    let method = match method {
        JoinMethod::Hash { .. } => "HashJoin",
        JoinMethod::NestedLoop => "NestLoop",
    };
    hints.push(format!("{method}({})", aliases(tree)));
}

fn aliases(tree: &JoinTree) -> String {
    match tree {
        JoinTree::Scan { binding } => quote_hint_identifier(&binding.alias),
        JoinTree::Join { outer, inner } => format!("{} {}", aliases(outer), aliases(inner)),
    }
}
