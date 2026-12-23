//! Render the terminal decision. Search, validation and pricing belong to core.
use optd_core::{
    DisplayNode, Execution, Join, PhysicalDecision, PhysicalPlanningResult, PhysicalSkip,
    QueryContext, QueryFormatter, Scan,
    physical::{JoinMethod, PlanCost, ScanMethod},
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
        #[serde(flatten)]
        scope: PhysicalAdviceScope,
    },
    Unsupported {
        reason: String,
    },
    BudgetExhausted {
        limit: usize,
    },
}

/// Which portion of the SQL has a physical plan and retained estimates.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum PhysicalAdviceScope {
    Full,
    JoinSubtree { root_unsupported_reason: String },
}

impl PhysicalAdvice {
    pub(crate) fn render(
        result: &PhysicalPlanningResult,
        query: &QueryContext,
    ) -> Result<Self, AdvisorError> {
        let selected = |cost: &PlanCost, comparisons, scope| {
            Ok(Self::Selected {
                comparisons,
                plan: QueryFormatter::new(query)
                    .format_root(cost.root(), Some(cost))
                    .map_err(|e| AdvisorError::new("optimization_failed", e.to_string()))?,
                scope,
            })
        };
        Ok(match &result.decision {
            PhysicalDecision::Selected { cost, comparisons } => {
                return selected(cost, *comparisons, PhysicalAdviceScope::Full);
            }
            PhysicalDecision::SelectedJoinSubtree {
                cost,
                comparisons,
                root_unsupported_reason,
            } => {
                return selected(
                    cost,
                    *comparisons,
                    PhysicalAdviceScope::JoinSubtree {
                        root_unsupported_reason: root_unsupported_reason.clone(),
                    },
                );
            }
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
