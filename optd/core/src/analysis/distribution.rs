//! Population-aware catalog distribution estimates, independent of logical facts.
use super::ColumnProfile;
use crate::{BinaryOp, ScalarValue, catalog::scalar_order};
use std::cmp::Ordering;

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
