use super::{CardinalityEstimationConfig, CardinalityProfile, ColumnProfile};
use crate::{BinaryOp, Column, Expr, ExprData, QueryContext, ScalarValue, catalog::scalar_order};
use std::{cmp::Ordering, collections::BTreeMap};

fn compare(left: &ScalarValue, right: &ScalarValue) -> Option<Ordering> {
    match (left, right) {
        (ScalarValue::Int32(left), ScalarValue::Int64(right)) => Some(i64::from(*left).cmp(right)),
        (ScalarValue::Int64(left), ScalarValue::Int32(right)) => Some(left.cmp(&i64::from(*right))),
        _ => scalar_order(left, right),
    }
}

pub(super) fn equality(profile: &ColumnProfile, literal: &ScalarValue, rows: f64) -> Option<f64> {
    let mcv = profile.distribution.as_ref()?.most_common_values.as_ref()?;
    if mcv.entries().is_empty() {
        return None;
    }
    let mut tracked = 0.0;
    let mut matched = None;
    for item in mcv.entries() {
        tracked += item.frequency as f64;
        if compare(&item.value, literal)?.is_eq() {
            matched = Some(item.frequency as f64);
        }
    }
    let remaining = unrepresented(profile, tracked, rows)?;
    let count = matched.unwrap_or_else(|| {
        remaining / (profile.distinct.value - mcv.entries().len() as f64).max(1.0)
    });
    Some(count / rows)
}

pub(super) fn range(
    profile: &ColumnProfile,
    literal: &ScalarValue,
    op: BinaryOp,
    rows: f64,
    unknown_fraction: f64,
) -> Option<f64> {
    let mut bounds = Bounds::default();
    bounds.add(op, literal)?;
    estimate_range(profile, &bounds, rows, unknown_fraction)
}

pub(super) struct BaseConjunction {
    pub column: Column,
    pub selectivity: f64,
    pub restriction: BinaryOp,
    pub predicates: Vec<Expr>,
}

pub(super) fn base_column_conjunctions(
    base: &CardinalityProfile,
    predicates: &[Expr],
    ctx: &QueryContext,
    config: &CardinalityEstimationConfig,
) -> Vec<BaseConjunction> {
    if predicates.len() < 2 {
        return Vec::new();
    }
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for &predicate in predicates {
        let ExprData::Binary { op, left, right } = predicate.get(ctx) else {
            continue;
        };
        if let Some((column, literal, op)) = super::column_literal(*op, *left, *right, ctx)
            && matches!(
                op,
                BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
            )
            && !matches!(literal.as_ref(), ScalarValue::Null(_))
            && let Some(profile) = base.columns.get(&column)
            && profile.distribution.is_some()
        {
            groups
                .entry(column)
                .or_default()
                .push((predicate, literal, op));
        }
    }
    groups
        .into_iter()
        .filter(|(_, group)| group.len() > 1)
        .filter_map(|(column, group)| {
            let profile = &base.columns[&column];
            let mut bounds = Bounds::default();
            let mut point = None;
            let mut conflicting_points = false;
            for (_, literal, op) in &group {
                let literal = literal.as_ref();
                if *op == BinaryOp::Eq {
                    if let Some(current) = point {
                        conflicting_points |= !compare(current, literal)?.is_eq();
                    } else {
                        point = Some(literal);
                    }
                } else {
                    bounds.add(*op, literal)?;
                }
            }
            if bounds.lower.is_none() && bounds.upper.is_none() {
                return None;
            }
            let rows = base.rows.value;
            let range_estimate = || {
                let unknown_fraction = [bounds.lower, bounds.upper]
                    .into_iter()
                    .flatten()
                    .map(|(literal, op)| {
                        super::range_selectivity(profile, literal, op, config).value
                    })
                    .product();
                estimate_range(profile, &bounds, rows, unknown_fraction)
            };
            let (restriction, selectivity) = if let Some(literal) = point {
                let included = bounds.contains(literal)? && !conflicting_points;
                let equality =
                    super::literal_equality_from_stats(profile, literal, rows).or_else(|| {
                        range_estimate().map(|_| super::uniform_literal_equality(profile, rows))
                    })?;
                (BinaryOp::Eq, if included { equality } else { 0.0 })
            } else {
                (BinaryOp::LtEq, range_estimate()?)
            };
            Some(BaseConjunction {
                column,
                selectivity,
                restriction,
                predicates: group.into_iter().map(|(expr, _, _)| expr).collect(),
            })
        })
        .collect()
}

#[derive(Default)]
struct Bounds<'a> {
    lower: Option<(&'a ScalarValue, BinaryOp)>,
    upper: Option<(&'a ScalarValue, BinaryOp)>,
}

impl<'a> Bounds<'a> {
    fn add(&mut self, op: BinaryOp, literal: &'a ScalarValue) -> Option<()> {
        let (endpoint, tighter) = match op {
            BinaryOp::Lt | BinaryOp::LtEq => (&mut self.upper, Ordering::Less),
            BinaryOp::Gt | BinaryOp::GtEq => (&mut self.lower, Ordering::Greater),
            _ => return None,
        };
        if let Some((current, current_op)) = endpoint {
            let order = compare(literal, current)?;
            if order != tighter && !(order.is_eq() && strict(op) && !strict(*current_op)) {
                return Some(());
            }
        }
        *endpoint = Some((literal, op));
        Some(())
    }

    fn contains(&self, value: &ScalarValue) -> Option<bool> {
        let above = match self.lower {
            Some((lower, op)) => match compare(value, lower)? {
                Ordering::Less => false,
                Ordering::Equal => !strict(op),
                Ordering::Greater => true,
            },
            None => true,
        };
        let below = match self.upper {
            Some((upper, op)) => match compare(value, upper)? {
                Ordering::Less => true,
                Ordering::Equal => !strict(op),
                Ordering::Greater => false,
            },
            None => true,
        };
        Some(above && below)
    }

    fn is_empty(&self) -> Option<bool> {
        let (Some((lower, lo)), Some((upper, hi))) = (self.lower, self.upper) else {
            return Some(false);
        };
        let order = compare(lower, upper)?;
        if order.is_gt() || (order.is_eq() && (strict(lo) || strict(hi))) {
            return Some(true);
        }
        if let (Some(lower), Some(upper)) = (coordinate(lower), coordinate(upper)) {
            let excluded_endpoints = i128::from(strict(lo)) + i128::from(strict(hi));
            return Some(
                upper
                    .checked_sub(lower)
                    .is_some_and(|width| width < excluded_endpoints),
            );
        }
        Some(false)
    }
}

fn strict(op: BinaryOp) -> bool {
    matches!(op, BinaryOp::Gt | BinaryOp::Lt)
}

fn coordinate(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Int32(value) | ScalarValue::Date32(value) => Some(i128::from(*value)),
        ScalarValue::Int64(value) => Some(i128::from(*value)),
        ScalarValue::Decimal128 { value, .. } => Some(*value),
        _ => None,
    }
}

fn estimate_range(
    profile: &ColumnProfile,
    bounds: &Bounds<'_>,
    rows: f64,
    unknown_fraction: f64,
) -> Option<f64> {
    let distribution = profile.distribution.as_ref()?;
    let mut represented = 0.0;
    let mut matching = 0.0;
    let mcv = distribution
        .most_common_values
        .as_ref()
        .map_or(&[][..], |mcv| mcv.entries());
    for item in mcv {
        represented += item.frequency as f64;
        if bounds.contains(&item.value)? {
            matching += item.frequency as f64;
        }
    }
    if let Some(histogram) = &distribution.histogram {
        let mut excluded: Vec<_> = mcv
            .iter()
            .filter_map(|item| coordinate(&item.value))
            .collect();
        excluded.sort_unstable();
        excluded.dedup();
        for bucket in histogram
            .buckets()
            .iter()
            .filter(|bucket| bucket.frequency > 0)
        {
            represented += bucket.frequency as f64;
            matching += bucket.frequency as f64
                * bucket_fraction(&bucket.lower_bound, &bucket.upper_bound, bounds, &excluded)?;
        }
    }
    if represented == 0.0 {
        return None;
    }
    let remaining = unrepresented(profile, represented, rows)?;
    if bounds.is_empty()? {
        return Some(0.0);
    }
    Some((matching + remaining * unknown_fraction) / rows)
}

pub(super) fn unrepresented(profile: &ColumnProfile, represented: f64, rows: f64) -> Option<f64> {
    let non_null = profile.frequency.value;
    (rows > 0.0 && represented <= non_null && non_null <= rows).then_some(non_null - represented)
}

fn bucket_fraction(
    low: &ScalarValue,
    high: &ScalarValue,
    bounds: &Bounds<'_>,
    excluded: &[i128],
) -> Option<f64> {
    let covers_bucket = bounds.contains(low)? && bounds.contains(high)?;
    let lower = bounds.lower.filter(|(literal, op)| {
        compare(literal, low).is_some_and(|order| order.is_gt() || (order.is_eq() && strict(*op)))
    });
    let upper = bounds.upper.filter(|(literal, op)| {
        compare(literal, high).is_some_and(|order| order.is_lt() || (order.is_eq() && strict(*op)))
    });
    let (start, exclude_start) = lower.map_or((low, false), |(literal, op)| (literal, strict(op)));
    let (end, exclude_end) = upper.map_or((high, false), |(literal, op)| (literal, strict(op)));
    let order = compare(start, end)?;
    if order.is_gt() || (order.is_eq() && (exclude_start || exclude_end)) {
        return Some(0.0);
    }
    if let (Some(low), Some(high), Some(start), Some(end)) = (
        coordinate(low),
        coordinate(high),
        coordinate(start),
        coordinate(end),
    ) {
        let width = high.checked_sub(low)?.checked_add(1)?
            - excluded_count(excluded, low, false, high, false);
        let covered = end.checked_sub(start)?.checked_add(1)?
            - i128::from(exclude_start)
            - i128::from(exclude_end)
            - excluded_count(excluded, start, exclude_start, end, exclude_end);
        return (width > 0).then(|| covered.max(0) as f64 / width as f64);
    }
    if covers_bucket {
        return Some(1.0);
    }
    if let (
        ScalarValue::Float64(low),
        ScalarValue::Float64(high),
        ScalarValue::Float64(start),
        ScalarValue::Float64(end),
    ) = (low, high, start, end)
    {
        let width = high - low;
        if width.is_finite() && width > 0.0 {
            return Some((end - start) / width);
        }
    }
    None
}

fn excluded_count(values: &[i128], lo: i128, open_lo: bool, hi: i128, open_hi: bool) -> i128 {
    let first = values.partition_point(|&x| x < lo || (open_lo && x == lo));
    let after = values.partition_point(|&x| x < hi || (!open_hi && x == hi));
    (after - first) as i128
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ColumnDistributionStatistics, Estimate, Histogram, HistogramBucket, MostCommonValue,
        MostCommonValues, StatisticsCompleteness, StatisticsProvenance,
    };
    use std::sync::Arc;
    #[test]
    fn int32_catalog_values_accept_lossless_int64_sql_literals() {
        let mut profile = ColumnProfile::unknown(&Estimate::exact(1000.0));
        profile.frequency = Estimate::exact(900.0);
        profile.distinct = Estimate::exact(101.0);
        profile.distribution = Some(Arc::new(ColumnDistributionStatistics {
            most_common_values: Some(
                MostCommonValues::try_new(
                    vec![MostCommonValue {
                        value: ScalarValue::Int32(7),
                        frequency: 500,
                    }],
                    StatisticsCompleteness::Unknown,
                    StatisticsProvenance::Catalog,
                )
                .unwrap(),
            ),
            histogram: Some(
                Histogram::try_new(
                    vec![HistogramBucket {
                        lower_bound: ScalarValue::Int32(0),
                        upper_bound: ScalarValue::Int32(10),
                        frequency: 400,
                    }],
                    StatisticsCompleteness::Unknown,
                    StatisticsProvenance::Catalog,
                )
                .unwrap(),
            ),
            ..Default::default()
        }));
        assert_eq!(
            equality(&profile, &ScalarValue::Int64(7), 1000.0),
            Some(0.5)
        );
        assert_eq!(
            range(&profile, &ScalarValue::Int64(3), BinaryOp::Lt, 1000.0, 0.33),
            range(&profile, &ScalarValue::Int32(3), BinaryOp::Lt, 1000.0, 0.33)
        );
        assert_eq!(
            range(
                &profile,
                &ScalarValue::Int64(i64::MAX),
                BinaryOp::Lt,
                1000.0,
                0.33
            ),
            Some(0.9)
        );
    }
}
