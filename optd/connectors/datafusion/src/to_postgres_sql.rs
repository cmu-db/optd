//! Opt-in PostgreSQL SQL emission from the optimized logical plan.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, TableReference};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::logical_plan::SubqueryAlias;
use datafusion::logical_expr::{Expr, JoinType, LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::SessionContext;
use datafusion::sql::unparser::{Unparser, dialect::PostgreSqlDialect};
use optd_core::PlannedQuery;

/// Emits a candidate PostgreSQL query from optd's optimized logical IR.
///
/// Supply the pre-optimization DataFusion schema for the result names by position. To
/// preserve PostgreSQL `numeric` literals, enable `datafusion.sql_parser.parse_float_as_decimal`
/// when parsing the input. This demo path does not change execution or advice and is not a
/// general PostgreSQL round-trip guarantee. Validate the candidate in PostgreSQL before use.
/// Mark joins, outer-join inputs without one unambiguous alias, and ambiguous output
/// names are unsupported.
pub async fn to_postgres_sql(
    planned: &PlannedQuery,
    session: &SessionContext,
    original_output: &DFSchema,
) -> Result<String> {
    let plan = crate::to_df_logical::to_logical_plan(planned, session)
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let names: Vec<_> = original_output
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    // Keep DataFusion's recursive unparser off the caller's async stack.
    tokio::task::spawn_blocking(move || unparse(plan, &names))
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?
}

fn unparse(plan: LogicalPlan, output_names: &[String]) -> Result<String> {
    let plan = plan
        .transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::Join(join)
                if matches!(join.join_type, JoinType::LeftMark | JoinType::RightMark) =>
            {
                datafusion::common::not_impl_err!("PostgreSQL unparse of mark joins")
            }
            LogicalPlan::SubqueryAlias(SubqueryAlias {
                ref input,
                ref alias,
                ..
            }) if matches!(input.as_ref(), LogicalPlan::Join(_)) => Ok(Transformed::yes(
                derived_scope(input.as_ref().clone(), alias.clone())?,
            )),
            LogicalPlan::Join(mut join)
                if matches!(
                    join.join_type,
                    JoinType::Left | JoinType::Right | JoinType::Full
                ) =>
            {
                let left = scope_outer_input(&join.left)?;
                let right = scope_outer_input(&join.right)?;
                let changed = left.is_some() || right.is_some();
                if let Some(left) = left {
                    join.left = Arc::new(left);
                }
                if let Some(right) = right {
                    join.right = Arc::new(right);
                }
                Ok(Transformed::new_transformed(
                    LogicalPlan::Join(join),
                    changed,
                ))
            }
            _ => Ok(Transformed::no(plan)),
        })?
        .data;
    // Without a projection, the unparser emits aggregate items before the grouping keys.
    let project = |input: LogicalPlan| {
        let columns = input.schema().columns();
        if columns.len() != output_names.len() {
            return datafusion::common::plan_err!("optimized SQL output width changed");
        }
        if let Some(name) = duplicate_name(output_names.iter().map(String::as_str)) {
            return datafusion::common::not_impl_err!(
                "PostgreSQL output label {name:?} is repeated"
            );
        }
        if matches!(input, LogicalPlan::Projection(_))
            && columns
                .iter()
                .zip(output_names)
                .all(|(col, name)| &col.name == name)
        {
            return Ok(input);
        }
        // DataFusion cannot rebind repeated names across a derived projection.
        if let Some(name) = duplicate_name(columns.iter().map(|col| col.name.as_str())) {
            return datafusion::common::not_impl_err!(
                "PostgreSQL output projection cannot bind repeated source name {name:?}"
            );
        }
        let exprs = columns.into_iter().zip(output_names).map(|(col, name)| {
            if &col.name == name {
                Expr::Column(col)
            } else {
                Expr::Column(col).alias(name.as_str())
            }
        });
        LogicalPlanBuilder::from(input).project(exprs)?.build()
    };
    let plan = if let LogicalPlan::Sort(mut sort) = plan {
        sort.input = Arc::new(project(sort.input.as_ref().clone())?);
        LogicalPlan::Sort(sort)
    } else {
        project(plan)?
    };
    Ok(Unparser::new(&PostgreSqlDialect {})
        .plan_to_sql(&plan)?
        .to_string())
}

fn scope_outer_input(plan: &LogicalPlan) -> Result<Option<LogicalPlan>> {
    match plan {
        LogicalPlan::TableScan(scan)
            if scan.filters.is_empty() && scan.fetch.is_none() && scan.skip.is_none() =>
        {
            return Ok(None);
        }
        LogicalPlan::SubqueryAlias(alias)
            if matches!(alias.input.as_ref(), LogicalPlan::Limit(_)) =>
        {
            return Ok(None);
        }
        _ => {}
    }
    // The stock unparser can pull input filters out of their scope and put them in ON.
    let Some(alias) = sole_qualifier(plan) else {
        return datafusion::common::not_impl_err!(
            "PostgreSQL outer-join input needs one bare alias"
        );
    };
    if duplicate_name(
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str()),
    )
    .is_some()
        || !plan.all_out_ref_exprs().is_empty()
    {
        return datafusion::common::not_impl_err!("PostgreSQL cannot scope this outer-join input");
    }
    derived_scope(plan.clone(), alias).map(Some)
}

fn duplicate_name<'a>(mut names: impl Iterator<Item = &'a str>) -> Option<&'a str> {
    let mut seen = HashSet::new();
    names.find(|name| !seen.insert(*name))
}

fn sole_qualifier(plan: &LogicalPlan) -> Option<TableReference> {
    let mut qualifiers = plan.schema().iter().filter_map(|(q, _)| q);
    let qualifier @ TableReference::Bare { .. } = qualifiers.next()? else {
        return None;
    };
    qualifiers
        .all(|other| other == qualifier)
        .then(|| qualifier.clone())
}

fn derived_scope(plan: LogicalPlan, alias: TableReference) -> Result<LogicalPlan> {
    let builder = if matches!(plan, LogicalPlan::Join(_)) {
        let columns = plan.schema().columns();
        LogicalPlanBuilder::from(plan).project(columns.into_iter().map(Expr::Column))?
    } else {
        LogicalPlanBuilder::from(plan)
    };
    // An empty Limit is a no-op but makes DataFusion keep the alias on a query block.
    builder.limit(0, None)?.alias(alias)?.build()
}
