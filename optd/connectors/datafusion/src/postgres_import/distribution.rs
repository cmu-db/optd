//! Typed PG sample estimates in full-table row units. Raw arrays remain in bundle.
use super::{ImportError, PgColumn, invalid};
use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue as DfScalar;
use optd_core::{
    ColumnDistributionStatistics, Histogram, HistogramBucket, MostCommonValue, MostCommonValues,
    NullCountStatistics, ScalarValue, StatisticsCompleteness, StatisticsProvenance,
    catalog::{MAX_HISTOGRAM_BUCKETS, MAX_MOST_COMMON_VALUES},
};
use std::cmp::Ordering;

pub(super) fn convert(
    column: &PgColumn,
    datatype: &DataType,
    rows: Option<usize>,
    non_null: Option<usize>,
    warnings: &mut Vec<String>,
) -> Result<Option<ColumnDistributionStatistics>, ImportError> {
    let (Some(rows), Some(non_null)) = (rows, non_null) else {
        if column.mcv_values.is_some() || column.histogram_bounds.is_some() {
            warnings.push(format!(
                "{} distributions retained raw because population/null fraction is unknown",
                column.name
            ));
        }
        return Ok(None);
    };
    if matches!(datatype, DataType::Int16 | DataType::Float32) {
        warnings.push(format!("{} exact schema/basic statistics retained; narrow scalar distributions are not represented by core ScalarValue",column.name));
        return Ok(None);
    }
    let provenance = StatisticsProvenance::Catalog; // sample size is not supplied by pg_stats.
    let mut result = ColumnDistributionStatistics {
        null_count: Some(NullCountStatistics {
            count: rows - non_null,
            completeness: StatisticsCompleteness::Unknown,
            provenance: provenance.clone(),
        }),
        ..Default::default()
    };
    if matches!(datatype, DataType::Utf8) && column.collation_deterministic != Some(true) {
        warnings.push(format!(
            "{} raw distributions retained: nondeterministic/unknown text collation",
            column.name
        ));
        return Ok(Some(result));
    }
    let values = column.mcv_values.as_deref().unwrap_or(&[]);
    let frequencies = column.mcv_frequencies.as_deref().unwrap_or(&[]);
    let total_mean = frequencies.iter().sum::<f64>() * rows as f64;
    let full_mcv = (total_mean.round() as usize).min(non_null);
    // pg_stats float4 frequencies may exceed one by rounding. Reconcile once,
    // preserving full non-null mass, rather than summing independently rounded counts.
    let scale = if total_mean > non_null as f64 && total_mean > 0.0 {
        non_null as f64 / total_mean
    } else {
        1.0
    };
    let mut entries = values
        .iter()
        .zip(frequencies)
        .map(|(value, frequency)| {
            Ok(MostCommonValue {
                value: datum(value, datatype)?,
                frequency: ((*frequency * rows as f64 * scale).floor() as usize).min(non_null),
            })
        })
        .collect::<Result<Vec<_>, ImportError>>()?;
    let allocated = entries
        .iter()
        .map(|entry| entry.frequency as u128)
        .sum::<u128>();
    if allocated > full_mcv as u128 {
        let mut excess = allocated - full_mcv as u128;
        for entry in entries.iter_mut().rev() {
            let adjustment = excess.min(entry.frequency as u128) as usize;
            entry.frequency -= adjustment;
            excess -= adjustment as u128;
        }
    } else {
        let mut remaining = (full_mcv as u128 - allocated) as usize;
        for entry in &mut entries {
            if remaining == 0 {
                break;
            }
            entry.frequency += 1;
            remaining -= 1;
        }
        if remaining > 0 {
            let largest = entries
                .iter_mut()
                .max_by_key(|entry| entry.frequency)
                .ok_or_else(|| invalid("MCV population has no values"))?;
            largest.frequency = largest
                .frequency
                .checked_add(remaining)
                .ok_or_else(|| invalid("MCV population overflow"))?;
        }
    }
    entries.retain(|entry| entry.frequency > 0);
    entries.sort_by_key(|entry| std::cmp::Reverse(entry.frequency));
    let truncated = entries.len() > MAX_MOST_COMMON_VALUES;
    entries.truncate(MAX_MOST_COMMON_VALUES);
    if truncated {
        warnings.push(format!(
            "{} MCV list truncated; omitted mass is not reassigned to PostgreSQL histogram",
            column.name
        ));
    }
    if !entries.is_empty() {
        result.most_common_values = Some(
            MostCommonValues::try_new(
                entries,
                if truncated {
                    StatisticsCompleteness::Partial
                } else {
                    StatisticsCompleteness::Unknown
                },
                provenance.clone(),
            )
            .map_err(|error| invalid(error.to_string()))?,
        );
    }
    if let Some(bounds) = &column.histogram_bounds {
        if matches!(datatype, DataType::Utf8 | DataType::Boolean) {
            warnings.push(format!("{} raw histogram retained: ordered interpolation for this type/collation is unsupported",column.name));
        } else {
            let bounds = bounds
                .iter()
                .map(|value| datum(value, datatype))
                .collect::<Result<Vec<_>, _>>()?;
            for pair in bounds.windows(2) {
                if compare(&pair[0], &pair[1]) == Some(Ordering::Greater)
                    || compare(&pair[0], &pair[1]).is_none()
                {
                    return Err(invalid("histogram boundaries are not compatibly ordered"));
                }
            }
            let intervals = bounds.len() - 1;
            let groups = intervals.min(MAX_HISTOGRAM_BUCKETS);
            let residual = non_null - full_mcv; // excludes ALL source MCVs, not merely retained entries.
            let mut buckets = vec![];
            let mut dropped = false;
            for group in 0..groups {
                let start = group * intervals / groups;
                let end = (group + 1) * intervals / groups;
                let low = if group == 0 {
                    Some(bounds[start].clone())
                } else {
                    successor(&bounds[start])
                };
                let high = bounds[end].clone();
                let frequency = ((residual as u128 * end as u128) / intervals as u128
                    - (residual as u128 * start as u128) / intervals as u128)
                    as usize;
                let Some(low) = low else {
                    dropped = true;
                    continue;
                };
                if compare(&low, &high) == Some(Ordering::Greater) {
                    dropped = true;
                    continue;
                }
                buckets.push(HistogramBucket {
                    lower_bound: low,
                    upper_bound: high,
                    frequency,
                });
            }
            if dropped {
                warnings.push(format!(
                    "{} zero-width/unrepresentable histogram intervals retained only in raw bundle",
                    column.name
                ));
            }
            result.histogram = Some(
                Histogram::try_new(
                    buckets,
                    if dropped || truncated {
                        StatisticsCompleteness::Partial
                    } else {
                        StatisticsCompleteness::Unknown
                    },
                    provenance,
                )
                .map_err(|error| invalid(error.to_string()))?,
            );
        }
    }
    Ok(Some(result))
}
fn datum(text: &str, datatype: &DataType) -> Result<ScalarValue, ImportError> {
    let bad = || ImportError {
        code: "unsupported_statistic",
        message: "statistic value is not exactly representable in its declared supported type"
            .into(),
    };
    Ok(match datatype {
        DataType::Int32 => ScalarValue::Int32(text.parse().map_err(|_| bad())?),
        DataType::Int64 => ScalarValue::Int64(text.parse().map_err(|_| bad())?),
        DataType::Boolean => ScalarValue::Boolean(text.parse().map_err(|_| bad())?),
        DataType::Float64 => {
            let value: f64 = text.parse().map_err(|_| bad())?;
            if !value.is_finite() {
                return Err(bad());
            }
            ScalarValue::Float64(value)
        }
        DataType::Utf8 => {
            if text.contains('\0') {
                return Err(bad());
            }
            ScalarValue::Utf8(text.into())
        }
        DataType::Date32 => {
            match DfScalar::try_from_string(text.into(), datatype).map_err(|_| bad())? {
                DfScalar::Date32(Some(value)) => ScalarValue::Date32(value),
                _ => return Err(bad()),
            }
        }
        DataType::Decimal128(precision, scale) => {
            let negative = text.starts_with('-');
            let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
            let mut parts = unsigned.split('.');
            let whole = parts.next().unwrap_or("");
            let fraction = parts.next().unwrap_or("");
            if parts.next().is_some()
                || whole.is_empty()
                || !whole
                    .bytes()
                    .chain(fraction.bytes())
                    .all(|byte| byte.is_ascii_digit())
            {
                return Err(bad());
            }
            let value = if *scale >= 0 {
                let count = *scale as usize;
                if fraction.len() > count && fraction[count..].bytes().any(|byte| byte != b'0') {
                    return Err(bad());
                }
                let retained = &fraction[..fraction.len().min(count)];
                let digits = format!("{whole}{retained}{}", "0".repeat(count - retained.len()));
                digits.parse::<i128>().map_err(|_| bad())?
            } else {
                if fraction.bytes().any(|byte| byte != b'0') {
                    return Err(bad());
                }
                let raw = whole.parse::<i128>().map_err(|_| bad())?;
                let divisor = 10_i128
                    .checked_pow(u32::from(scale.unsigned_abs()))
                    .ok_or_else(bad)?;
                if raw % divisor != 0 {
                    return Err(bad());
                }
                raw / divisor
            };
            let value = if negative {
                value.checked_neg().ok_or_else(bad)?
            } else {
                value
            };
            if value.unsigned_abs() >= 10_u128.pow(u32::from(*precision)) {
                return Err(bad());
            }
            ScalarValue::Decimal128 {
                value,
                precision: *precision,
                scale: *scale,
            }
        }
        _ => return Err(bad()),
    })
}
fn successor(value: &ScalarValue) -> Option<ScalarValue> {
    Some(match value {
        ScalarValue::Int32(value) => ScalarValue::Int32(value.checked_add(1)?),
        ScalarValue::Int64(value) => ScalarValue::Int64(value.checked_add(1)?),
        ScalarValue::Date32(value) => ScalarValue::Date32(value.checked_add(1)?),
        ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        } => ScalarValue::Decimal128 {
            value: value.checked_add(1)?,
            precision: *precision,
            scale: *scale,
        },
        ScalarValue::Float64(value) if value.is_finite() && value.next_up().is_finite() => {
            ScalarValue::Float64(value.next_up())
        }
        _ => return None,
    })
}
fn compare(left: &ScalarValue, right: &ScalarValue) -> Option<Ordering> {
    match (left, right) {
        (ScalarValue::Int32(left), ScalarValue::Int32(right)) => Some(left.cmp(right)),
        (ScalarValue::Int64(left), ScalarValue::Int64(right)) => Some(left.cmp(right)),
        (ScalarValue::Date32(left), ScalarValue::Date32(right)) => Some(left.cmp(right)),
        (ScalarValue::Float64(left), ScalarValue::Float64(right)) => left.partial_cmp(right),
        (
            ScalarValue::Decimal128 {
                value: left,
                precision: lp,
                scale: ls,
            },
            ScalarValue::Decimal128 {
                value: right,
                precision: rp,
                scale: rs,
            },
        ) if lp == rp && ls == rs => Some(left.cmp(right)),
        _ => None,
    }
}
