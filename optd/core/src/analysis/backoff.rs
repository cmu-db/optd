//! Combine marginal estimates only for separate columns of one unfiltered scan.
use super::{
    AnalysisContext, CardinalityProfile, LogicalFacts, ValueId, apply_conjuncts, expr_used_columns,
    project_profile, scale_profile,
};
use crate::{Column, Expr, ExprData, Operator, OperatorData, QueryContext, UnaryOp};
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
mod tests;

pub(super) fn estimate(
    mut input: Operator,
    profile: &CardinalityProfile,
    facts: &LogicalFacts,
    terms: &[Expr],
    ctx: &QueryContext,
    analyses: &mut AnalysisContext,
) -> Option<CardinalityProfile> {
    if terms.len() < 2 || profile.rows.value == 0.0 {
        return None;
    }
    let scan = loop {
        match input.get(ctx) {
            OperatorData::Scan(scan) => break scan,
            OperatorData::Rename(rename) => input = rename.input,
            OperatorData::Projection(projection) => input = projection.input,
            _ => return None,
        }
    };
    let mut groups = BTreeMap::<Column, Vec<Expr>>::new();
    for &term in terms {
        let [column] = *expr_used_columns(ctx, analyses, term).ok()?.as_slice() else {
            return None;
        };
        groups.entry(column).or_default().push(term);
    }
    if groups.len() < 2 {
        return None;
    }

    // Renamed copies of the same value and declared determinants are not independent groups.
    let mut names = BTreeSet::new();
    for column in groups.keys() {
        let ValueId::Base(base) = facts.value_for_column(*column)? else {
            return None;
        };
        if !names.insert(&base.name) {
            return None;
        }
    }
    let table = analyses.catalog().table_by_ref_shared(&scan.table).ok()?;
    if let Some(stats) = &table.statistics
        && stats
            .constraints
            .unique_keys
            .iter()
            .any(|key| key.columns().iter().all(|name| names.contains(name)))
    {
        return None;
    }

    let mut marginals = Vec::with_capacity(groups.len());
    for (column, mut predicates) in groups {
        // A comparison rejects NULL even when its estimated output is below one row.
        let null_test = |term: &Expr| match term.get(ctx) {
            ExprData::Unary {
                op: op @ (UnaryOp::IsNull | UnaryOp::IsNotNull),
                expr,
            } if super::column_ref(*expr, ctx) == Some(column) => Some(*op),
            _ => None,
        };
        let mut checks = predicates.iter().filter_map(null_test);
        let nullability = checks.next();
        if checks.any(|check| Some(check) != nullability) {
            return Some(scale_profile(profile.clone(), 0.0, None));
        }
        if let Some(test) = nullability {
            let rejects_null = predicates
                .iter()
                .any(|&term| super::value_restricted_filter_column(term, ctx).is_some());
            if rejects_null && test == UnaryOp::IsNull {
                return Some(scale_profile(profile.clone(), 0.0, None));
            }
            let mut keep_check = !rejects_null;
            predicates.retain(|term| null_test(term).is_none() || std::mem::take(&mut keep_check));
        }
        let mut marginal = apply_conjuncts(
            project_profile(profile, &[column]),
            facts.clone(),
            &predicates,
            ctx,
            &analyses.cardinality_estimation_config(),
        );
        if let Some(test) = nullability {
            let stats = marginal.columns.get_mut(&column)?;
            if test == UnaryOp::IsNull {
                stats.frequency = super::Estimate::exact(0.0);
                stats.distinct = super::Estimate::exact(0.0);
            } else {
                stats.frequency = marginal.rows.clone();
            }
        }
        marginals.push(marginal);
    }
    marginals.sort_by(|a, b| a.rows.value.total_cmp(&b.rows.value));
    let mut exponent = 1.0;
    let mut factor = 1.0;
    for marginal in &marginals {
        factor *= (marginal.rows.value / profile.rows.value).powf(exponent);
        exponent *= 0.5;
    }
    let mut output = scale_profile(profile.clone(), factor, None);
    // Retain each group's bounds and NDV. Other columns only thin its surviving rows.
    for marginal in marginals {
        let retained = if marginal.rows.value == 0.0 {
            0.0
        } else {
            output.rows.value / marginal.rows.value
        };
        let mut restricted = scale_profile(marginal, retained, None);
        for stats in restricted.columns.values_mut() {
            stats.cap_by_rows_mut(&output.rows);
        }
        output.columns.extend(restricted.columns);
    }
    Some(output)
}
