//! Estimate a same-column LIKE expression before the first filter drops base distributions.
mod pattern;
#[cfg(test)]
mod tests;

use super::{
    CardinalityEstimationConfig, CardinalityProfile, ColumnProfile, LogicalFacts, scale_profile,
};
use crate::{BinaryOp, Column, Expr, ExprData, NaryOp, QueryContext, ScalarValue, UnaryOp};
use arrow_schema::DataType;
use pattern::Pattern;
use std::collections::{BTreeMap, HashSet};

/// Only charge a group after estimating it in full. Leave comparisons to the normal
/// filter path, which will already have rejected NULL when we apply the LIKE factor.
pub(super) fn prepare(
    profile: &CardinalityProfile,
    facts: &LogicalFacts,
    conjuncts: &[Expr],
    ctx: &QueryContext,
    config: &CardinalityEstimationConfig,
) -> (BTreeMap<Column, f64>, HashSet<Expr>) {
    let mut groups = BTreeMap::<Column, Vec<_>>::new();
    let mut budget = ParseBudget::default();
    for &expr in conjuncts {
        if let Some((column, predicate)) = Predicate::parse(expr, ctx, false, &mut budget)
            && !facts.constraints.residual_predicates.contains(&expr)
        {
            groups.entry(column).or_default().push((expr, predicate));
        }
        if budget.exhausted() {
            return Default::default();
        }
    }
    // Read every distribution from the same input population, even for multiple columns.
    let mut charged = HashSet::new();
    let mut filters = BTreeMap::new();
    for (column, group) in groups {
        let Some(stats) = profile.columns.get(&column) else {
            continue;
        };
        let (exprs, terms): (Vec<_>, Vec<_>) = group.into_iter().unzip();
        let predicate = Predicate::combine(NaryOp::And, terms);
        let mut population = profile.rows.value;
        let mut equality = facts
            .canonical_value_for_column(column)
            .and_then(|id| facts.constraints.literal_equalities.get(&id))
            .map(std::borrow::Cow::Borrowed);
        for &term in conjuncts {
            if let ExprData::Binary { op, left, right } = term.get(ctx)
                && let Some((restricted, literal, op)) =
                    super::column_literal(*op, *left, *right, ctx)
                && restricted == column
            {
                match op {
                    BinaryOp::Eq => equality = Some(literal),
                    BinaryOp::NotEq
                    | BinaryOp::Lt
                    | BinaryOp::LtEq
                    | BinaryOp::Gt
                    | BinaryOp::GtEq => population = stats.frequency.value,
                    _ => {}
                }
            }
        }
        let factor = match equality.as_deref() {
            Some(ScalarValue::Utf8(value)) => predicate.match_literal(value),
            Some(ScalarValue::Null(_)) => Some(0.0),
            Some(_) => None,
            None => selectivity(stats, population, &predicate, config.like_selectivity),
        };
        if let Some(factor) = factor {
            filters.insert(column, factor);
            charged.extend(exprs);
        }
    }
    // A supported LIKE group already rejects NULL, even under NOT.
    if !filters.is_empty() {
        for &term in conjuncts {
            if let ExprData::Unary {
                op: op @ (UnaryOp::IsNull | UnaryOp::IsNotNull),
                expr,
            } = term.get(ctx)
                && let Some(column) = super::column_ref(*expr, ctx)
                && let Some(factor) = filters.get_mut(&column)
            {
                if *op == UnaryOp::IsNull {
                    *factor = 0.0;
                }
                charged.insert(term);
            }
        }
    }
    (filters, charged)
}

// Apply only after unrelated predicates have consumed their own base statistics.
pub(super) fn apply(
    mut profile: CardinalityProfile,
    filters: BTreeMap<Column, f64>,
) -> CardinalityProfile {
    for (column, factor) in filters {
        profile = scale_profile(profile, factor, None);
        profile.columns.get_mut(&column).unwrap().frequency = profile.rows.clone();
    }
    profile
}

// Limit recursion and pairwise comparisons during normalization, independently of MCV size.
#[derive(Default)]
struct ParseBudget {
    nodes: usize,
    pattern_bytes: usize,
}

impl ParseBudget {
    fn exhausted(&self) -> bool {
        self.nodes > 128 || self.pattern_bytes > 16 * 1024
    }
}

// The last-% matcher can retry the entire pattern at each input position.
const MAX_MATCH_WORK: usize = 1 << 20;

#[derive(PartialEq)]
enum Predicate {
    Constant(bool),
    Like { pattern: Pattern, negated: bool },
    Boolean(NaryOp, Vec<Self>),
}

impl Predicate {
    // Push NOT to leaves so UNKNOWN can be treated as non-passing even for a NULL pattern.
    fn parse(
        expr: Expr,
        ctx: &QueryContext,
        invert: bool,
        budget: &mut ParseBudget,
    ) -> Option<(Column, Self)> {
        budget.nodes += 1;
        if budget.exhausted() {
            return None;
        }
        match expr.get(ctx) {
            ExprData::Like {
                expr,
                pattern,
                negated,
                case_insensitive: false,
            } => {
                let column = super::column_ref(*expr, ctx)?;
                if ctx.column(column).ty != DataType::Utf8 {
                    return None;
                }
                let negated = invert ^ negated;
                let term = match pattern.get(ctx) {
                    ExprData::Literal(ScalarValue::Null(_)) => Self::Constant(false),
                    ExprData::Literal(ScalarValue::Utf8(text)) => {
                        budget.pattern_bytes = budget.pattern_bytes.saturating_add(text.len());
                        if budget.exhausted() {
                            return None;
                        }
                        let pattern = Pattern::parse(text)?;
                        if pattern.universal() {
                            Self::Constant(!negated)
                        } else {
                            Self::Like { pattern, negated }
                        }
                    }
                    _ => return None,
                };
                Some((column, term))
            }
            ExprData::Unary {
                op: UnaryOp::Not,
                expr,
            } => Self::parse(*expr, ctx, !invert, budget),
            ExprData::Nary { op, exprs } => {
                let mut terms = exprs.iter().map(|e| Self::parse(*e, ctx, invert, budget));
                let (column, first) = terms.next()??;
                let mut children = vec![first];
                for term in terms {
                    let (other, child) = term?;
                    if other != column {
                        return None;
                    }
                    children.push(child);
                }
                let op = match (*op, invert) {
                    (NaryOp::And, true) => NaryOp::Or,
                    (NaryOp::Or, true) => NaryOp::And,
                    (op, false) => op,
                };
                Some((column, Self::Boolean(op, children)))
            }
            _ => None,
        }
    }

    fn combine(op: NaryOp, terms: Vec<Self>) -> Self {
        let mut flat = Vec::new();
        for term in terms {
            term.flatten_into(op, &mut flat);
        }
        let mut unique = Vec::new();
        for term in flat {
            if unique.iter().any(|other| term.complements(other)) {
                return Self::Constant(op == NaryOp::Or);
            }
            if !unique.contains(&term) {
                unique.push(term);
            }
        }
        if unique.len() == 1 {
            unique.pop().unwrap()
        } else {
            Self::Boolean(op, unique)
        }
    }

    fn flatten_into(self, parent: NaryOp, out: &mut Vec<Self>) {
        match self {
            Self::Boolean(op, terms) if op == parent => {
                for term in terms {
                    term.flatten_into(parent, out);
                }
            }
            Self::Boolean(op, terms) => out.push(Self::combine(op, terms)),
            leaf => out.push(leaf),
        }
    }

    fn complements(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Like {
                    pattern: a,
                    negated: left,
                },
                Self::Like {
                    pattern: b,
                    negated: right,
                },
            ) => a == b && left != right,
            _ => false,
        }
    }

    fn work_per_byte(&self) -> usize {
        match self {
            Self::Constant(_) => 1,
            Self::Like { pattern, .. } => pattern.work_per_byte(),
            Self::Boolean(_, terms) => terms.iter().map(Self::work_per_byte).sum(),
        }
    }

    fn match_literal(&self, value: &str) -> Option<f64> {
        (self.work_per_byte().saturating_mul(value.len() + 1) <= MAX_MATCH_WORK)
            .then(|| f64::from(self.matches(value)))
    }

    fn matches(&self, value: &str) -> bool {
        match self {
            Self::Constant(pass) => *pass,
            Self::Like { pattern, negated } => pattern.matches(value) ^ negated,
            Self::Boolean(NaryOp::And, terms) => terms.iter().all(|term| term.matches(value)),
            Self::Boolean(NaryOp::Or, terms) => terms.iter().any(|term| term.matches(value)),
        }
    }
}

fn selectivity(
    stats: &ColumnProfile,
    rows: f64,
    predicate: &Predicate,
    fallback: f64,
) -> Option<f64> {
    let entries = stats
        .distribution
        .as_ref()
        .and_then(|d| d.most_common_values.as_ref())
        .map_or(&[][..], |mcv| mcv.entries());
    let work = predicate.work_per_byte();
    let mut remaining_work = MAX_MATCH_WORK;
    let mut tracked = 0.0;
    let mut matched = 0.0;
    let mut known = HashSet::new();
    for entry in entries {
        let ScalarValue::Utf8(value) = &entry.value else {
            return None;
        };
        remaining_work = remaining_work.checked_sub(work.saturating_mul(value.len() + 1))?;
        known.insert(value.as_str());
        tracked += entry.frequency as f64;
        if predicate.matches(value) {
            matched += entry.frequency as f64;
        }
    }
    let remaining = super::distribution::unrepresented(stats, tracked, rows)?;
    let unseen_ndv = (stats.distinct.value - known.len() as f64).max(1.0);
    let prior = residual(predicate, &known, unseen_ndv, fallback);
    Some((matched + remaining * prior.clamp(0.0, 1.0)) / rows)
}

// Only untracked non-null rows need a prior. Do not extrapolate the skewed MCV sample.
fn residual(predicate: &Predicate, known: &HashSet<&str>, unseen_ndv: f64, fallback: f64) -> f64 {
    match predicate {
        Predicate::Constant(pass) => f64::from(*pass),
        Predicate::Like { pattern, negated } => {
            let probability = if let Some(literal) = pattern.literal() {
                if known.contains(literal.as_str()) {
                    0.0
                } else {
                    1.0 / unseen_ndv
                }
            } else if known.is_empty() {
                fallback
            } else {
                // Discount specificity linearly, not exponentially per character.
                fallback / pattern.literal_count().max(1) as f64
            };
            if *negated {
                1.0 - probability
            } else {
                probability
            }
        }
        Predicate::Boolean(op, terms) => {
            // Substrings of the same value need not be independent. Use the midpoint of
            // the Fréchet bounds for their intersection; OR is the dual via De Morgan.
            let mut lower = 1.0_f64;
            let mut upper = 1.0_f64;
            for term in terms {
                let p = residual(term, known, unseen_ndv, fallback);
                let p = if *op == NaryOp::And { p } else { 1.0 - p };
                lower = (lower + p - 1.0).max(0.0);
                upper = upper.min(p);
            }
            let midpoint = lower.midpoint(upper);
            if *op == NaryOp::And {
                midpoint
            } else {
                1.0 - midpoint
            }
        }
    }
}
