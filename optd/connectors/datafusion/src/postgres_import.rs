//! Validate private PostgreSQL exports and adapt their estimates for offline planning.

mod distribution;

use crate::postgres_advisor::{PlanningSnapshot, PlanningTable};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use optd_core::{
    BoundedVec, ColumnStatistics, ForeignKey, TableConstraints, TableRef, TableStatistics,
    UniqueKey,
    physical::postgres::{PgHashKeyStats, PgPlanningMetadata, PgRelationStats, PgUniqueBTree},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
    sync::Arc,
};

pub(crate) type HashColumnWidths = BTreeMap<TableRef, BTreeMap<String, NonZeroU32>>;

/// One schema exported by `scripts/postgres-advisor/export.sql`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgExportBundle {
    pub format_version: u32,
    pub source: PgSource,
    pub settings: PgSettings,
    pub relations: Vec<PgRelation>,
}

/// Collection provenance, not a guarantee of freshness or exact sample size.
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

/// Planner settings common to both export formats and optional PG19 inputs.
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
    /// Required in format 2. Format 1 has no parallel planning contract.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub physical: Option<PgPhysicalSettings>,
}

/// PostgreSQL 19 planner inputs, not measurements of available workers or speedup.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgPhysicalSettings {
    pub max_worker_processes: u32,
    pub max_parallel_workers: u32,
    pub parallel_leader_participation: bool,
    pub parallel_setup_cost: f64,
    pub parallel_tuple_cost: f64,
    pub min_parallel_table_scan_bytes: u64,
    pub min_parallel_index_scan_bytes: u64,
    pub hash_mem_multiplier: f64,
    pub block_size_bytes: u64,
}

/// Original table identity, storage estimates, columns and keys.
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
    /// Format 2 stores the table override, or PostgreSQL's -1 for automatic choice.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parallel_workers: Option<i32>,
    pub columns: Vec<PgColumn>,
    pub constraints: Vec<PgConstraint>,
    pub indexes: Vec<PgIndex>,
}

/// Source type and optional `pg_stats` values in PostgreSQL units.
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

/// Source constraint, including definitions not asserted in core.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgConstraint {
    pub name: String,
    pub kind: String,
    pub validated: bool,
    /// PostgreSQL 19 can retain unenforced constraints.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enforced: Option<bool>,
    pub deferrable: bool,
    pub initially_deferred: bool,
    pub columns: Option<Vec<String>>,
    pub target_schema: Option<String>,
    pub target_table: Option<String>,
    pub target_columns: Option<Vec<String>>,
    pub definition: String,
}

/// Trusted offline measurement. Version 1 uses PG19's fast root level, excluding leaves.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MeasuredHeight {
    pub version: u32,
    pub fastlevel: u32,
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
    /// Absent from historical exports, which cannot prove immediate uniqueness.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub immediate: Option<bool>,
    /// A true `indcheckxmin` requires a transaction horizon unavailable offline.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub check_xmin: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub measured_height: Option<MeasuredHeight>,
    pub nulls_not_distinct: bool,
    pub pages: i64,
    pub rows: f64,
    /// Current main-fork size in format 2, distinct from the last ANALYZE page estimate.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    pub predicate: Option<String>,
    pub expressions: Option<String>,
    pub definition: String,
    pub keys: Vec<PgIndexKey>,
    pub includes: Vec<String>,
}

/// One ordered key position, never an INCLUDE column.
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

fn hash_key_stats(column: &PgColumn, stats: &TableStatistics) -> Option<PgHashKeyStats> {
    if stats
        .constraints
        .unique_keys
        .iter()
        .any(|key| matches!(key.columns(), [name] if *name == column.name))
    {
        return Some(PgHashKeyStats::Unique);
    }
    // Require a retained distribution, but use the original fraction before
    // conversion to integer counts. A discarded MCV is not a no-MCV sample.
    let distribution = stats
        .column_statistics
        .get(&column.name)?
        .distribution
        .as_ref()?;
    if let Some(frequencies) = &column.mcv_frequencies {
        distribution.most_common_values.as_ref()?;
        return frequencies
            .iter()
            .copied()
            .reduce(f64::max)
            .map(PgHashKeyStats::MostCommon);
    }
    let histogram = distribution.histogram.as_ref()?;
    (!histogram.buckets().is_empty()
        && histogram.completeness() != optd_core::StatisticsCompleteness::Partial)
        .then_some(PgHashKeyStats::HistogramOnly)
}

/// A fully validated logical snapshot and its original, sensitive export.
#[derive(Clone)]
pub struct ValidatedImport {
    snapshot: PlanningSnapshot,
    bundle: PgExportBundle,
    warnings: Vec<String>,
}
impl ValidatedImport {
    /// Schema and estimates for metadata-only logical planning.
    pub fn snapshot(&self) -> &PlanningSnapshot {
        &self.snapshot
    }

    /// Sensitive raw provenance, distributions and unsupported index definitions.
    pub fn bundle(&self) -> &PgExportBundle {
        &self.bundle
    }

    /// Limitations encountered while normalizing this export.
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// Bind the validated PostgreSQL 19 snapshot to the core cost model.
    /// Format 1 remains usable by the serial advisor but lacks PG19 inputs.
    /// Unknown populations do not disqualify unrelated scans. Costing a scan
    /// with no population estimate returns a missing-statistics error.
    pub fn planning_metadata(&self) -> Result<PgPlanningMetadata, ImportError> {
        let settings = &self.bundle.settings;
        let physical = settings.physical.as_ref().ok_or_else(|| ImportError {
            code: "unsupported_format",
            message: "PostgreSQL 19 costing requires a format 2 export".into(),
        })?;
        let mut relations = BTreeMap::new();
        let mut unique_btrees = BTreeMap::new();
        let mut hash_keys = BTreeMap::new();
        for (relation, table) in self.bundle.relations.iter().zip(&self.snapshot.tables) {
            if relation.rows < 0.0 {
                continue;
            }
            let stats = PgRelationStats {
                pages: relation.pages as f64,
                rows: relation.rows,
            };
            let mut keys = BTreeMap::new();
            if let Some(statistics) = &table.statistics {
                for column in &relation.columns {
                    if let Some(key) = hash_key_stats(column, statistics) {
                        keys.insert(column.name.clone(), key);
                    }
                }
            }
            let mut indexes = BTreeMap::new();
            for index in &relation.indexes {
                let [key] = index.keys.as_slice() else {
                    continue;
                };
                let Some(column) = &key.column else { continue };
                let source = relation.columns.iter().find(|c| c.name == *column).unwrap();
                let opclass = match source.type_name.as_str() {
                    "int4" => "int4_ops",
                    "int8" => "int8_ops",
                    "bool" => "bool_ops",
                    "date" => "date_ops",
                    _ => continue,
                };
                if index.method == "btree"
                    && index.kind == "i"
                    && index.unique
                    && index.immediate == Some(true)
                    && index.check_xmin == Some(false)
                    && index.rows >= 0.0
                    && !key.descending
                    && !key.nulls_first
                    && source.collation.is_none()
                    && key.opclass.as_deref() == Some(opclass)
                    && index.valid
                    && index.ready
                    && index.live
                    && index.predicate.is_none()
                    && index.expressions.is_none()
                    && key.opclass_default == Some(true)
                    && key.opclass_namespace.as_deref() == Some("pg_catalog")
                    && key.collation.is_none()
                    && key.collation_namespace.is_none()
                    && key.collation_deterministic.is_none()
                {
                    indexes.insert(
                        index.name.clone(),
                        PgUniqueBTree {
                            column: column.clone(),
                            pages: index.pages as f64,
                            rows: index.rows,
                            tree_height: index
                                .measured_height
                                .as_ref()
                                .map(|height| height.fastlevel),
                        },
                    );
                }
            }
            for table in self.table_refs(relation) {
                if !keys.is_empty() {
                    hash_keys.insert(table.clone(), keys.clone());
                }
                if !indexes.is_empty() {
                    unique_btrees.insert(table.clone(), indexes.clone());
                }
                relations.insert(table, stats);
            }
        }
        Ok(PgPlanningMetadata {
            relations,
            hash_keys,
            unique_btrees,
            total_table_pages: None,
            effective_cache_bytes: settings.effective_cache_bytes,
            cpu_index_tuple_cost: settings.cpu_index_tuple_cost,
            seq_page_cost: settings.seq_page_cost,
            random_page_cost: settings.random_page_cost,
            cpu_tuple_cost: settings.cpu_tuple_cost,
            cpu_operator_cost: settings.cpu_operator_cost,
            work_mem_bytes: settings.work_mem_bytes,
            hash_mem_multiplier: physical.hash_mem_multiplier,
            block_size_bytes: physical.block_size_bytes,
            max_parallel_workers_per_gather: self.parallel_worker_limit() as usize,
            parallel_leader_participation: physical.parallel_leader_participation,
            parallel_setup_cost: physical.parallel_setup_cost,
            parallel_tuple_cost: physical.parallel_tuple_cost,
        })
    }

    pub(crate) fn parallel_worker_overrides(&self) -> BTreeMap<TableRef, usize> {
        let mut overrides = BTreeMap::new();
        for relation in &self.bundle.relations {
            if let Some(workers) = relation
                .parallel_workers
                .and_then(|n| usize::try_from(n).ok())
            {
                overrides.extend(self.table_refs(relation).map(|table| (table, workers)));
            }
        }
        overrides
    }

    pub(crate) fn hash_column_widths(&self) -> HashColumnWidths {
        let mut result = BTreeMap::new();
        for relation in self.bundle.relations.iter().filter(|r| r.rows >= 0.0) {
            let widths: BTreeMap<_, _> = relation
                .columns
                .iter()
                .filter_map(|column| {
                    let width = NonZeroU32::new(u32::try_from(column.avg_width?).ok()?)?;
                    Some((column.name.clone(), width))
                })
                .collect();
            if !widths.is_empty() {
                result.extend(
                    self.table_refs(relation)
                        .map(|table| (table, widths.clone())),
                );
            }
        }
        result
    }

    fn table_refs(&self, relation: &PgRelation) -> [TableRef; 3] {
        // DataFusion preserves source qualification. The validated export admits one schema.
        let name = relation.name.as_str();
        let schema = relation.schema.as_str();
        [
            TableRef::bare(name),
            TableRef::partial(schema, name),
            TableRef::full(self.snapshot.catalog.as_str(), schema, name),
        ]
    }

    /// Per-gather planning cap, not the number of workers that will launch.
    /// A legacy cap without the other parallel inputs never authorizes search.
    pub fn parallel_worker_limit(&self) -> u32 {
        if self.bundle.settings.physical.is_some() {
            self.bundle.settings.max_parallel_workers_per_gather
        } else {
            0
        }
    }
}

/// A rejected export. No partial snapshot is returned.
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

fn validate_settings(settings: &PgSettings, format: u32) -> Result<(), ImportError> {
    if settings.physical.is_some() != (format == 2) {
        return Err(invalid("physical settings are required only in format 2"));
    }
    for cost in [
        settings.seq_page_cost,
        settings.random_page_cost,
        settings.cpu_tuple_cost,
        settings.cpu_index_tuple_cost,
        settings.cpu_operator_cost,
    ] {
        if !cost.is_finite() || cost < 0.0 {
            return Err(invalid("planning costs must be finite and nonnegative"));
        }
    }
    if settings.effective_cache_bytes == 0
        || !(64 * 1024..=i32::MAX as u64 * 1024).contains(&settings.work_mem_bytes)
        || !settings.work_mem_bytes.is_multiple_of(1024)
        || !(1..=i32::MAX as u32).contains(&settings.join_collapse_limit)
        || !(1..=i32::MAX as u32).contains(&settings.from_collapse_limit)
        || !(2..=i32::MAX as u32).contains(&settings.geqo_threshold)
    {
        return Err(invalid("invalid cache, work memory or join settings"));
    }
    let Some(physical) = &settings.physical else {
        return Ok(());
    };
    // REL_19_0 guc_parameters.dat. Global limits can be below the per-gather cap.
    if settings.max_parallel_workers_per_gather > 1024
        || physical.max_parallel_workers > 1024
        || physical.max_worker_processes > 262_143
        || !physical.parallel_setup_cost.is_finite()
        || physical.parallel_setup_cost < 0.0
        || !physical.parallel_tuple_cost.is_finite()
        || physical.parallel_tuple_cost < 0.0
        || !(1.0..=1000.0).contains(&physical.hash_mem_multiplier)
    {
        return Err(invalid(
            "invalid worker, parallel cost or hash memory settings",
        ));
    }
    let block = physical.block_size_bytes;
    if !(1024..=32768).contains(&block)
        || !block.is_power_of_two()
        || !settings.effective_cache_bytes.is_multiple_of(block)
        || settings.effective_cache_bytes / block > i32::MAX as u64
        || [
            physical.min_parallel_table_scan_bytes,
            physical.min_parallel_index_scan_bytes,
        ]
        .iter()
        .any(|size| !size.is_multiple_of(block) || size / block > i32::MAX as u64 / 3)
    {
        return Err(invalid(
            "invalid block size, cache size or parallel scan thresholds",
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
    if !matches!(
        (
            bundle.format_version,
            bundle.source.postgres_version / 10_000
        ),
        (1, 17) | (2, 19)
    ) {
        return Err(ImportError {
            code: "unsupported_format",
            message: "expected format 1 with PostgreSQL 17 or format 2 with PostgreSQL 19".into(),
        });
    }
    validate_settings(&bundle.settings, bundle.format_version)?;
    name(&bundle.source.schema)?;
    name(&bundle.source.database)?;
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
    let mut names = BTreeSet::new();
    let mut warnings =
        vec!["PostgreSQL statistics are estimates and may contain sensitive values.".into()];
    if bundle.settings.physical.is_none() {
        warnings.push(
            "Format 1 lacks parallel planning settings. Only serial paths are available.".into(),
        );
    }
    let mut tables = vec![];
    for relation in &bundle.relations {
        name(&relation.name)?;
        if !matches!(
            (bundle.format_version, relation.parallel_workers),
            (1, None) | (2, Some(-1..=1024))
        ) {
            return Err(invalid(
                "missing or invalid table worker setting for this format",
            ));
        }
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
        let mut previous_attnum = 0;
        for column in &relation.columns {
            name(&column.name)?;
            if !column_names.insert(&column.name) || column.attnum <= previous_attnum {
                return Err(invalid("duplicate/invalid source column identity"));
            }
            previous_attnum = column.attnum;
            let datatype = column_type(column)?;
            validate_column(column)?;
            let frequency = rows.zip(column.null_frac).map(|(rows, fraction)| {
                ((rows as f64 * (1.0 - fraction)).round() as usize).min(rows)
            });
            let distinct = rows.zip(column.n_distinct).map(|(rows, ndv)| {
                let count = if ndv < 0.0 { -ndv * rows as f64 } else { ndv };
                (count.round() as usize).min(frequency.unwrap_or(rows))
            });
            // Histogram endpoints are sample values, not semantic bounds.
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
            if !names.insert(&index.name) {
                return Err(invalid("duplicate table or index name in schema"));
            }
            if bundle.format_version == 1
                && (index.immediate.is_some()
                    || index.check_xmin.is_some()
                    || index.measured_height.is_some())
            {
                return Err(invalid("index extensions require format 2"));
            }
            if let Some(height) = &index.measured_height
                && (height.version != 1
                    || index.method != "btree"
                    || index.kind != "i"
                    || height.fastlevel >= 32)
            {
                return Err(invalid("invalid B-tree root level or measurement version"));
            }
            match (&bundle.settings.physical, index.size_bytes) {
                (None, None) => {}
                (Some(settings), Some(size)) if size.is_multiple_of(settings.block_size_bytes) => {}
                _ => return Err(invalid("missing or invalid index size for this format")),
            }
            if index.keys.is_empty()
                || index.keys.len() + index.includes.len() > 32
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
            // PostgreSQL distinguishes keys from INCLUDE by position, not name.
            if index
                .includes
                .iter()
                .any(|column| !column_names.contains(column))
            {
                return Err(invalid("INCLUDE references a missing column"));
            }
        }
        for constraint in &relation.constraints {
            name(&constraint.name)?;
            if bundle.format_version == 1 && constraint.enforced.is_some() {
                return Err(invalid("constraint enforcement requires format 2"));
            }
            if matches!(constraint.kind.as_str(), "p" | "u" | "f") {
                let columns = constraint
                    .columns
                    .as_ref()
                    .ok_or_else(|| invalid("key constraint has no source columns"))?;
                let mut seen = BTreeSet::new();
                if columns.is_empty()
                    || columns.len() > optd_core::MAX_KEY_COLUMNS
                    || columns
                        .iter()
                        .any(|column| !column_names.contains(column) || !seen.insert(column))
                {
                    return Err(invalid(
                        "key constraint references missing, duplicate or too many columns",
                    ));
                }
                if !constraint.validated
                    || (bundle.format_version == 2 && constraint.enforced != Some(true))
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
                    && (bundle.format_version == 1 || constraint.enforced == Some(true))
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
    for (position, relation) in bundle.relations.iter().enumerate() {
        let table = &tables[position];
        let mut foreign = vec![];
        for constraint in &relation.constraints {
            if constraint.kind != "f"
                || !constraint.validated
                || constraint.deferrable
                || (bundle.format_version == 2 && constraint.enforced != Some(true))
            {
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
        tables[position]
            .statistics
            .as_mut()
            .unwrap()
            .constraints
            .foreign_keys =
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
