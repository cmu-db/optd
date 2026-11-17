//! Population-aware catalog distribution estimates, independent of logical facts.
use super::ColumnProfile;
use crate::{BinaryOp, ScalarValue, catalog::scalar_order as strict_scalar_order};
use std::cmp::Ordering;

// SQL integer literals can be Int64 even for an Int32 catalog column. Compare
// losslessly; do not widen floats/decimals or relax catalog histogram validation.
fn scalar_order(left: &ScalarValue, right: &ScalarValue) -> Option<Ordering> {
    match (left, right) {
        (ScalarValue::Int32(left), ScalarValue::Int64(right)) => Some(i64::from(*left).cmp(right)),
        (ScalarValue::Int64(left), ScalarValue::Int32(right)) => Some(left.cmp(&i64::from(*right))),
        _ => strict_scalar_order(left, right),
    }
}

/// Intersect same-column range conjuncts against one unchanged population. This
/// consumes, but never propagates, base distributions across a filtering operator.
pub(super) fn bounded_conjunction(
    input: &crate::CardinalityProfile,
    predicates: &[crate::Expr],
    ctx: &crate::QueryContext,
    config: &crate::CardinalityEstimationConfig,
) -> Option<(crate::Column, f64)> {
    if predicates.len() < 2 || input.rows.value <= 0.0 {
        return None;
    }
    let mut column = None;
    let mut conditions = Vec::new();
    let mut unknown_fraction = 1.0;
    for predicate in predicates {
        let crate::ExprData::Binary { op, left, right } = predicate.get(ctx) else {
            return None;
        };
        let (candidate, literal, op) = super::column_literal(*op, *left, *right, ctx)?;
        if !matches!(
            op,
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
        ) {
            return None;
        }
        if column.is_some_and(|column| column != candidate) {
            return None;
        }
        column = Some(candidate);
        let profile = input.columns.get(&candidate)?;
        unknown_fraction *= super::range_selectivity(profile, literal, op, config).value;
        conditions.push((op, literal));
    }
    let column = column?;
    let profile = input.columns.get(&column)?;
    let distribution = profile.distribution.as_ref()?;
    let histogram = distribution.histogram.as_ref()?;
    let mut represented = 0.0;
    let mut matching = 0.0;
    if let Some(mcv) = &distribution.most_common_values {
        for item in mcv.entries() {
            represented += item.frequency as f64;
            let mut selected = true;
            for (op, literal) in &conditions {
                let order = scalar_order(&item.value, literal)?;
                selected &= match op {
                    BinaryOp::Lt => order == Ordering::Less,
                    BinaryOp::LtEq => order != Ordering::Greater,
                    BinaryOp::Gt => order == Ordering::Greater,
                    BinaryOp::GtEq => order != Ordering::Less,
                    _ => return None,
                };
            }
            if selected {
                matching += item.frequency as f64;
            }
        }
    }
    for bucket in histogram.buckets() {
        represented += bucket.frequency as f64;
        let mut upper: f64 = 1.0;
        let mut lower: f64 = 0.0;
        for (op, literal) in &conditions {
            let fraction = bucket_fraction(&bucket.lower_bound, &bucket.upper_bound, literal, *op)?;
            match op {
                BinaryOp::Lt | BinaryOp::LtEq => upper = upper.min(fraction),
                BinaryOp::Gt | BinaryOp::GtEq => lower = lower.max(1.0 - fraction),
                _ => return None,
            }
        }
        matching += bucket.frequency as f64 * (upper - lower).max(0.0);
    }
    if !represented.is_finite()
        || represented > profile.frequency.value + 0.000001
        || profile.frequency.value > input.rows.value + 0.000001
    {
        return None;
    }
    matching += (profile.frequency.value - represented).max(0.0) * unknown_fraction;
    Some((column, (matching / input.rows.value).clamp(0.0, 1.0)))
}

pub(super) fn equality(profile: &ColumnProfile, literal: &ScalarValue, rows: f64) -> Option<f64> {
    if rows <= 0.0 {
        return None;
    }
    let mcv = profile.distribution.as_ref()?.most_common_values.as_ref()?;
    let mut tracked = 0.0;
    let mut matched = None;
    for item in mcv.entries() {
        let order = scalar_order(&item.value, literal)?;
        tracked += item.frequency as f64;
        if order == Ordering::Equal {
            matched = Some(item.frequency as f64);
        }
    }
    let non_null = profile.frequency.value;
    if !tracked.is_finite() || tracked > non_null + 0.000001 || non_null > rows + 0.000001 {
        return None;
    }
    let count = matched.unwrap_or_else(|| {
        (non_null - tracked).max(0.0)
            / (profile.distinct.value - mcv.entries().len() as f64).max(1.0)
    });
    Some((count / rows).clamp(0.0, 1.0))
}

pub(super) fn range(
    profile: &ColumnProfile,
    literal: &ScalarValue,
    op: BinaryOp,
    rows: f64,
    unknown_fraction: f64,
) -> Option<f64> {
    if rows <= 0.0 {
        return None;
    }
    let distribution = profile.distribution.as_ref()?;
    let histogram = distribution.histogram.as_ref()?;
    let mut represented = 0.0;
    let mut matching = 0.0;
    if let Some(mcv) = &distribution.most_common_values {
        for item in mcv.entries() {
            let order = scalar_order(&item.value, literal)?;
            represented += item.frequency as f64;
            let matches = match op {
                BinaryOp::Lt => order == Ordering::Less,
                BinaryOp::LtEq => order != Ordering::Greater,
                BinaryOp::Gt => order == Ordering::Greater,
                BinaryOp::GtEq => order != Ordering::Less,
                _ => return None,
            };
            if matches {
                matching += item.frequency as f64;
            }
        }
    }
    for bucket in histogram.buckets() {
        represented += bucket.frequency as f64;
        matching += bucket.frequency as f64
            * bucket_fraction(&bucket.lower_bound, &bucket.upper_bound, literal, op)?;
    }
    if !represented.is_finite()
        || represented > profile.frequency.value + 0.000001
        || profile.frequency.value > rows + 0.000001
    {
        return None;
    }
    // Truncated/unsupported components retain unknown mass; never relabel it as
    // histogram population or double count values excluded by PostgreSQL's histogram.
    matching += (profile.frequency.value - represented).max(0.0) * unknown_fraction;
    Some((matching / rows).clamp(0.0, 1.0))
}
fn bucket_fraction(
    low: &ScalarValue,
    high: &ScalarValue,
    literal: &ScalarValue,
    op: BinaryOp,
) -> Option<f64> {
    let at_low = scalar_order(literal, low)?;
    let at_high = scalar_order(literal, high)?;
    let inclusive = matches!(op, BinaryOp::LtEq | BinaryOp::Gt);
    let less = if at_low == Ordering::Less {
        0.0
    } else if at_high == Ordering::Greater {
        1.0
    } else {
        let integer = |value: &ScalarValue| match value {
            ScalarValue::Int32(value) => Some(i128::from(*value)),
            ScalarValue::Int64(value) => Some(i128::from(*value)),
            ScalarValue::Date32(value) => Some(i128::from(*value)),
            ScalarValue::Decimal128 { value, .. } => Some(*value),
            _ => None,
        };
        if let (Some(low), Some(high), Some(value)) =
            (integer(low), integer(high), integer(literal))
        {
            let width = high.checked_sub(low)?.checked_add(1)?;
            let offset = value.checked_sub(low)?.checked_add(i128::from(inclusive))?;
            if width <= 0 {
                return None;
            }
            offset as f64 / width as f64
        } else if let (
            ScalarValue::Float64(low),
            ScalarValue::Float64(high),
            ScalarValue::Float64(value),
        ) = (low, high, literal)
        {
            if !(low.is_finite() && high.is_finite() && value.is_finite()) {
                return None;
            }
            if low == high {
                if inclusive { 1.0 } else { 0.0 }
            } else {
                (value - low) / (high - low)
            }
        } else {
            return None;
        }
    };
    let value = match op {
        BinaryOp::Lt | BinaryOp::LtEq => less,
        BinaryOp::Gt | BinaryOp::GtEq => 1.0 - less,
        _ => return None,
    };
    value.is_finite().then_some(value.clamp(0.0, 1.0))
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
