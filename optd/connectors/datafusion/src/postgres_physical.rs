//! Bounded PostgreSQL-oriented access/join planning over validated private metadata.
//! This is an owned approximation, not PostgreSQL EXPLAIN or a replacement for
//! generic DataFusion costing. Unmodeled SQL operators remain in the original SQL.
mod build;
mod cost;
mod format;
mod indexes;
mod input;
mod search;

use crate::{
    postgres_advisor::{AdvisorError, PlanningOutput, plan_sql},
    postgres_import::ValidatedImport,
};
pub use cost::PathCost;
use optd_core::{OptimizerVisualizerPass, OptimizerVisualizerValue};
pub use search::PhysicalTree;
use serde::Serialize;

/// Chosen physical access/join fragment; metrics are estimates, never actuals.
#[derive(Debug, Clone, Serialize)]
pub struct PhysicalRecommendation {
    pub tree: PhysicalTree,
    pub cost: PathCost,
    pub estimated_rows: f64,
    pub candidate_evaluations: usize,
    pub model: &'static str,
}
/// Plan with a pinned, already validated PostgreSQL export. The returned native
/// IR remains the relational optimizer output; `physical`/final trace show the
/// separately chosen PostgreSQL access/join fragment used to emit method hints.
pub async fn plan_sql_with_catalog(
    catalog: &ValidatedImport,
    sql: &str,
) -> Result<PlanningOutput, AdvisorError> {
    let mut output = plan_sql(&catalog.snapshot, sql).await?;
    let mut bindings = vec![];
    format::bindings(&output.response.join_tree, &mut bindings);
    bindings.sort_by_key(|binding| binding.occurrence);
    let inputs = input::Inputs::analyze(sql, bindings, &catalog.bundle)
        .map_err(|error| AdvisorError::new("unsupported_physical", error))?;
    let (chosen, evaluations, warnings) = build::choose(catalog, &inputs)
        .await
        .map_err(|error| AdvisorError::new("unsupported_physical", error))?;
    output.response.join_tree = format::join_tree(&chosen.tree, &inputs.bindings);
    output.response.hints = format::hints(&chosen.tree, &inputs.bindings);
    output.response.hinted_sql = format!("/*+ {} */\n{sql}", output.response.hints.join(" "));
    output
        .response
        .warnings
        .retain(|warning| !warning.starts_with("Join-order recommendation only;"));
    output.response.warnings.extend(warnings);
    output.response.warnings.push("Chosen access/join fragment only: PostgreSQL enforces original SQL filters, projections, aggregates and sorting. IndexOnlyScan eligibility never guarantees zero heap fetches.".into());
    let mut root = format::visual(&chosen.tree, &inputs.bindings);
    root.properties.insert(
        "estimated_rows".into(),
        OptimizerVisualizerValue::String(chosen.rows.to_string()),
    );
    root.properties.insert(
        "cost".into(),
        OptimizerVisualizerValue::String(chosen.cost.total.to_string()),
    );
    let mut physical_pass =
        OptimizerVisualizerPass::new("PostgreSQL physical candidate fragment", root);
    // A newly selected, distinct physical representation, not a timed IR rewrite.
    // Keep it visible in the renderer's changed-only timeline without inventing ms.
    physical_pass.result = Some("changed".into());
    output.response.passes.push(physical_pass);
    output.response.physical = Some(PhysicalRecommendation {
        tree: chosen.tree,
        cost: chosen.cost,
        estimated_rows: chosen.rows,
        candidate_evaluations: evaluations,
        model: "optd-pg-btree-v1-approximate",
    });
    Ok(output)
}
#[cfg(test)]
mod cost_tests;
#[cfg(test)]
mod pipeline_tests;
#[cfg(test)]
mod tests;
