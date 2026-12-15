//! Versioned, sensitive PostgreSQL metadata bundles. Validation precedes publication.
//! No connection string, recollection or source-data access exists in this module.
use crate::postgres_advisor::{PlanningSnapshot, PlanningTable};
mod distribution;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use optd_core::{
    BoundedVec, ColumnStatistics, ForeignKey, TableConstraints, TableRef, TableStatistics,
    UniqueKey,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgExportBundle {
    pub format_version: u32,
    pub source: PgSource,
    pub settings: PgSettings,
    pub relations: Vec<PgRelation>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgSource {
    pub postgres_version: u32,
    pub database: String,
    pub schema: String,
    pub collected_at: String,
    pub encoding: String,
    pub collate: String,
    pub ctype: String,
    pub collection: String,
    pub sample_rows: Option<usize>,
    pub sensitive_values: bool,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgSettings {
    pub seq_page_cost: f64,
    pub random_page_cost: f64,
    pub cpu_tuple_cost: f64,
    pub cpu_index_tuple_cost: f64,
    pub cpu_operator_cost: f64,
    pub effective_cache_bytes: u64,
    pub work_mem_bytes: u64,
    pub join_collapse_limit: u32,
    pub from_collapse_limit: u32,
    pub geqo_threshold: u32,
    pub max_parallel_workers_per_gather: u32,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgRelation {
    pub name: String,
    pub schema: String,
    pub kind: String,
    pub is_partition: bool,
    pub rows: f64,
    pub pages: i64,
    pub all_visible_pages: i64,
    pub size_bytes: Option<usize>,
    pub columns: Vec<PgColumn>,
    pub constraints: Vec<PgConstraint>,
    pub indexes: Vec<PgIndex>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgColumn {
    pub name: String,
    pub attnum: i32,
    pub type_oid: u32,
    pub type_namespace: String,
    pub type_name: String,
    pub typmod: i32,
    pub formatted_type: String,
    pub not_null: bool,
    pub collation: Option<String>,
    pub collation_namespace: Option<String>,
    pub collation_deterministic: Option<bool>,
    pub null_frac: Option<f64>,
    pub n_distinct: Option<f64>,
    pub avg_width: Option<i32>,
    pub correlation: Option<f64>,
    /// Exact textual, typed PostgreSQL values, not float-decoded JSON numbers.
    pub mcv_values: Option<Vec<String>>,
    pub mcv_frequencies: Option<Vec<f64>>,
    pub histogram_bounds: Option<Vec<String>>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgConstraint {
    pub name: String,
    pub kind: String,
    pub validated: bool,
    pub deferrable: bool,
    pub initially_deferred: bool,
    pub columns: Option<Vec<String>>,
    pub target_schema: Option<String>,
    pub target_table: Option<String>,
    pub target_columns: Option<Vec<String>>,
    pub definition: String,
}
/// Includes unsupported definitions unchanged; existence is not planner eligibility.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgIndex {
    pub name: String,
    pub method: String,
    pub kind: String,
    pub valid: bool,
    pub ready: bool,
    pub live: bool,
    pub unique: bool,
    pub nulls_not_distinct: bool,
    pub pages: i64,
    pub rows: f64,
    pub predicate: Option<String>,
    pub expressions: Option<String>,
    pub definition: String,
    pub keys: Vec<PgIndexKey>,
    pub includes: Vec<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgIndexKey {
    pub column: Option<String>,
    pub expression: Option<String>,
    pub descending: bool,
    pub nulls_first: bool,
    pub opclass: Option<String>,
    pub opclass_namespace: Option<String>,
    pub opclass_default: Option<bool>,
    pub collation: Option<String>,
    pub collation_namespace: Option<String>,
    pub collation_deterministic: Option<bool>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ValidatedImport {
    pub snapshot: PlanningSnapshot,
    /// Sensitive raw provenance/distributions and unsupported index definitions retained verbatim.
    pub bundle: PgExportBundle,
    pub warnings: Vec<String>,
}
#[derive(Debug, Clone)]
pub struct ImportError {
    pub code: &'static str,
    pub message: String,
}
impl std::fmt::Display for ImportError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for ImportError {}
fn invalid(message: impl Into<String>) -> ImportError {
    ImportError {
        code: "invalid_catalog",
        message: message.into(),
    }
}
fn name(value: &str) -> Result<(), ImportError> {
    if value.is_empty() || value.len() > 63 || value.chars().any(char::is_control) {
        return Err(invalid(
            "PostgreSQL names must contain 1–63 bytes without control characters",
        ));
    }
    Ok(())
}

/// Converts the complete package before returning any ready snapshot. Callers publish
/// this value atomically and scope it to an authorized local session, never a public route.
pub fn validate_bundle(
    bundle: PgExportBundle,
    version: String,
) -> Result<ValidatedImport, ImportError> {
    if bundle.format_version != 1 || !(170000..180000).contains(&bundle.source.postgres_version) {
        return Err(ImportError {
            code: "unsupported_format",
            message: "requires export format1 and PostgreSQL17".into(),
        });
    }
    name(&bundle.source.schema)?;
    if bundle.source.encoding != "UTF8"
        || bundle.source.collected_at.is_empty()
        || version.is_empty()
    {
        return Err(invalid(
            "UTF8 encoding, collection time and version identity are required",
        ));
    }
    if bundle.relations.is_empty() || bundle.relations.len() > 256 {
        return Err(invalid("catalog requires 1–256 ordinary tables"));
    }
    for cost in [
        bundle.settings.seq_page_cost,
        bundle.settings.random_page_cost,
        bundle.settings.cpu_tuple_cost,
        bundle.settings.cpu_index_tuple_cost,
        bundle.settings.cpu_operator_cost,
    ] {
        if !cost.is_finite() || cost < 0.0 {
            return Err(invalid("planning costs must be finite and nonnegative"));
        }
    }
    let mut names = BTreeSet::new();
    let mut warnings = vec!["Imported PostgreSQL statistics are estimates; metadata is not source data time travel. Sensitive values remain scoped to this local session.".into()];
    let mut tables = vec![];
    for relation in &bundle.relations {
        name(&relation.name)?;
        if relation.schema != bundle.source.schema || !names.insert(&relation.name) {
            return Err(invalid("duplicate relation or mismatched schema"));
        }
        if relation.kind != "r" || relation.is_partition {
            return Err(ImportError {
                code: "unsupported_relation",
                message: format!(
                    "{} is not an ordinary nonpartitioned heap table",
                    relation.name
                ),
            });
        }
        if !relation.rows.is_finite()
            || relation.rows >= usize::MAX as f64
            || relation.pages < 0
            || relation.all_visible_pages < 0
            || relation.all_visible_pages > relation.pages
        {
            return Err(invalid("invalid table population/page estimates"));
        }
        if relation.columns.is_empty()
            || relation.columns.len() > 256
            || relation.indexes.len() > 128
            || relation.constraints.len() > 128
        {
            return Err(invalid("table metadata exceeds structural limits"));
        }
        let rows = (relation.rows >= 0.0).then(|| relation.rows.round() as usize);
        if rows.is_none() {
            warnings.push(format!(
                "{} has unknown reltuples; no zero population is invented",
                relation.name
            ));
        }
        let mut columns = BTreeMap::new();
        let mut fields = vec![];
        let mut column_names = BTreeSet::new();
        let mut attnums = BTreeSet::new();
        for column in &relation.columns {
            name(&column.name)?;
            if !column_names.insert(&column.name)
                || column.attnum <= 0
                || !attnums.insert(column.attnum)
            {
                return Err(invalid("duplicate/invalid source column identity"));
            }
            let datatype = column_type(column)?;
            validate_column(column)?;
            let frequency = rows.zip(column.null_frac).map(|(rows, fraction)| {
                ((rows as f64 * (1.0 - fraction)).round() as usize).min(rows)
            });
            let distinct = rows.zip(column.n_distinct).map(|(rows, ndv)| {
                let count = if ndv < 0.0 { -ndv * rows as f64 } else { ndv };
                (count.round() as usize).min(frequency.unwrap_or(rows))
            });
            // Histogram endpoints are NOT source min/max. Rich conversion is additive.
            columns.insert(
                column.name.clone(),
                ColumnStatistics {
                    lower_bound: None,
                    upper_bound: None,
                    frequency,
                    distinct,
                    distribution: distribution::convert(
                        column,
                        &datatype,
                        rows,
                        frequency,
                        &mut warnings,
                    )?,
                    sketches: None,
                },
            );
            fields.push(
                Field::new(&column.name, datatype, !column.not_null).with_metadata(
                    [
                        ("postgres.type_oid".into(), column.type_oid.to_string()),
                        ("postgres.typmod".into(), column.typmod.to_string()),
                        (
                            "postgres.formatted_type".into(),
                            column.formatted_type.clone(),
                        ),
                    ]
                    .into_iter()
                    .collect::<std::collections::HashMap<_, _>>(),
                ),
            );
        }
        for index in &relation.indexes {
            name(&index.name)?;
            if index.keys.is_empty()
                || index.keys.len() > 32
                || index.includes.len() > 256
                || !index.rows.is_finite()
                || index.pages < 0
            {
                return Err(invalid("invalid index metadata"));
            }
            for key in &index.keys {
                if let Some(column) = &key.column {
                    if !column_names.contains(column) || key.expression.is_some() {
                        return Err(invalid(
                            "index key references missing column or conflicting expression",
                        ));
                    }
                } else if key.expression.is_none() {
                    return Err(invalid("index key needs a column or preserved expression"));
                }
            }
            for column in &index.includes {
                if !column_names.contains(column) {
                    return Err(invalid("index include references missing column"));
                }
            }
        }
        for constraint in &relation.constraints {
            name(&constraint.name)?;
            if matches!(constraint.kind.as_str(), "p" | "u" | "f") {
                let columns = constraint
                    .columns
                    .as_ref()
                    .ok_or_else(|| invalid("key constraint has no source columns"))?;
                let mut seen = BTreeSet::new();
                if columns.is_empty()
                    || columns.len() > 16
                    || columns
                        .iter()
                        .any(|column| !column_names.contains(column) || !seen.insert(column))
                {
                    return Err(invalid(
                        "key constraint references missing, duplicate or too many columns",
                    ));
                }
                if !constraint.validated
                    || constraint.deferrable
                    || (constraint.kind != "f"
                        && columns.iter().any(|name| {
                            !relation
                                .columns
                                .iter()
                                .any(|column| column.name == *name && column.not_null)
                        }))
                {
                    warnings.push(format!(
                        "{}.{} constraint retained but not asserted as an enforced non-null key",
                        relation.name, constraint.name
                    ));
                }
            }
        }
        let unique = relation
            .constraints
            .iter()
            .filter(|constraint| {
                matches!(constraint.kind.as_str(), "p" | "u")
                    && constraint.validated
                    && !constraint.deferrable
            })
            .filter_map(|constraint| constraint.columns.as_ref())
            .filter(|key| {
                key.iter().all(|name| {
                    relation
                        .columns
                        .iter()
                        .any(|column| column.name == *name && column.not_null)
                })
            })
            .map(|key| UniqueKey::try_new(key.clone()).map_err(|error| invalid(error.to_string())))
            .collect::<Result<Vec<_>, _>>()?;
        let constraints = TableConstraints {
            unique_keys: BoundedVec::try_new(unique).map_err(|error| invalid(error.to_string()))?,
            foreign_keys: Default::default(),
        };
        tables.push(PlanningTable {
            name: relation.name.clone(),
            schema: Arc::new(Schema::new(fields)),
            statistics: Some(TableStatistics {
                row_count: rows,
                size_bytes: relation.size_bytes,
                column_statistics: columns,
                constraints,
            }),
        });
    }
    // Publish only validated relationships to an imported, enforced non-null unique key.
    // Nullable composite MATCH semantics remain raw metadata until represented explicitly.
    for (table, relation) in tables.clone().iter().zip(&bundle.relations) {
        let mut foreign = vec![];
        for constraint in &relation.constraints {
            if constraint.kind != "f" || !constraint.validated || constraint.deferrable {
                continue;
            }
            let (Some(local), Some(target_names), Some(target_name), Some(target_schema)) = (
                &constraint.columns,
                &constraint.target_columns,
                &constraint.target_table,
                &constraint.target_schema,
            ) else {
                return Err(invalid("incomplete foreign key"));
            };
            if target_schema != &bundle.source.schema {
                warnings.push(format!(
                    "{}.{} cross-schema FK retained but not asserted",
                    relation.name, constraint.name
                ));
                continue;
            }
            let target = tables
                .iter()
                .find(|candidate| &candidate.name == target_name)
                .ok_or_else(|| invalid("FK references missing imported table"))?;
            if !local
                .iter()
                .all(|name| table.schema.field_with_name(name).is_ok())
                || !target_names
                    .iter()
                    .all(|name| target.schema.field_with_name(name).is_ok())
            {
                return Err(invalid("foreign key references missing columns"));
            }
            if local.len() > 1
                && local
                    .iter()
                    .any(|name| table.schema.field_with_name(name).unwrap().is_nullable())
            {
                warnings.push(format!(
                    "{}.{} nullable composite FK retained but not asserted",
                    relation.name, constraint.name
                ));
                continue;
            }
            let target_key = target
                .statistics
                .as_ref()
                .unwrap()
                .constraints
                .unique_keys
                .iter()
                .any(|key| key.columns() == target_names);
            if !target_key {
                return Err(invalid(
                    "foreign key target is not a supported enforced unique key",
                ));
            }
            if local.len() != target_names.len()
                || !local.iter().zip(target_names).all(|(left, right)| {
                    table.schema.field_with_name(left).unwrap().data_type()
                        == target.schema.field_with_name(right).unwrap().data_type()
                })
            {
                return Err(invalid("foreign key types/arity are inconsistent"));
            }
            foreign.push(
                ForeignKey::try_new(
                    local.clone(),
                    TableRef::partial(target_schema.as_str(), target_name.as_str()),
                    target_names.clone(),
                )
                .map_err(|error| invalid(error.to_string()))?,
            );
        }
        let table = tables
            .iter_mut()
            .find(|candidate| candidate.name == relation.name)
            .unwrap();
        table.statistics.as_mut().unwrap().constraints.foreign_keys =
            BoundedVec::try_new(foreign).map_err(|error| invalid(error.to_string()))?;
    }
    Ok(ValidatedImport {
        snapshot: PlanningSnapshot {
            version,
            catalog: "pg".into(),
            schema: bundle.source.schema.clone(),
            tables,
        },
        bundle,
        warnings,
    })
}
fn column_type(column: &PgColumn) -> Result<DataType, ImportError> {
    if column.type_namespace != "pg_catalog" {
        return Err(ImportError {
            code: "unsupported_type",
            message: format!("{} uses a non-builtin type", column.name),
        });
    }
    let expected_oid = match column.type_name.as_str() {
        "int2" => 21,
        "int4" => 23,
        "int8" => 20,
        "float4" => 700,
        "float8" => 701,
        "bool" => 16,
        "text" => 25,
        "varchar" => 1043,
        "date" => 1082,
        "numeric" => 1700,
        _ => 0,
    };
    if expected_oid != 0 && column.type_oid != expected_oid {
        return Err(invalid("builtin type name/OID mismatch"));
    }
    let datatype = match column.type_name.as_str() {
        "int2" => DataType::Int16,
        "int4" => DataType::Int32,
        "int8" => DataType::Int64,
        "float4" => DataType::Float32,
        "float8" => DataType::Float64,
        "bool" => DataType::Boolean,
        "text" | "varchar" => DataType::Utf8,
        "date" => DataType::Date32,
        "numeric" if column.typmod >= 4 => {
            let modifier = column.typmod - 4;
            let precision = (modifier >> 16) & 0xffff;
            let scale = ((modifier & 0x7ff) ^ 1024) - 1024;
            if !(1..=38).contains(&precision) || scale < -38 || scale > precision {
                return Err(ImportError {
                    code: "unsupported_type",
                    message: format!(
                        "{} numeric typmod cannot be represented exactly",
                        column.name
                    ),
                });
            }
            DataType::Decimal128(precision as u8, scale as i8)
        }
        _ => {
            return Err(ImportError {
                code: "unsupported_type",
                message: format!(
                    "{} type {} is not supported",
                    column.name, column.formatted_type
                ),
            });
        }
    };
    Ok(datatype)
}
fn validate_column(column: &PgColumn) -> Result<(), ImportError> {
    if column.not_null && column.null_frac.is_some_and(|fraction| fraction > 0.0) {
        return Err(invalid(
            "NOT NULL schema conflicts with null statistics; refresh explicitly before importing",
        ));
    }
    if column
        .null_frac
        .is_some_and(|value| !value.is_finite() || !(0.0..=1.0).contains(&value))
        || column
            .n_distinct
            .is_some_and(|value| !value.is_finite() || value < -1.0)
        || column.avg_width.is_some_and(|value| value < 0)
        || column
            .correlation
            .is_some_and(|value| !value.is_finite() || !(-1.0..=1.0).contains(&value))
    {
        return Err(invalid("invalid column population/physical statistics"));
    }
    match (&column.mcv_values, &column.mcv_frequencies) {
        (Some(values), Some(frequencies))
            if values.len() == frequencies.len() && values.len() <= 4096 =>
        {
            let mut seen = BTreeSet::new();
            if values
                .iter()
                .any(|value| !seen.insert(value) || value.len() > 65536)
                || frequencies
                    .iter()
                    .any(|value| !value.is_finite() || *value <= 0.0 || *value > 1.0)
                || frequencies.iter().sum::<f64>() > 1.0 - column.null_frac.unwrap_or(0.0) + 0.00001
            {
                return Err(invalid("inconsistent MCV values/frequencies/residual mass"));
            }
        }
        (None, None) => {}
        _ => return Err(invalid("MCV arrays must have matching bounded shapes")),
    }
    if column.histogram_bounds.as_ref().is_some_and(|bounds| {
        bounds.len() < 2 || bounds.len() > 4097 || bounds.iter().any(|value| value.len() > 65536)
    }) {
        return Err(invalid("invalid histogram bounds"));
    }
    Ok(())
}
