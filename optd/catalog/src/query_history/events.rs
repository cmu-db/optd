//! Opt-in workload journal layered on the existing query instances.
use super::{
    BeginQueryInstance, FinishQueryInstance, HistoryError, MAX_PAGE_SIZE, QueryHistoryStore,
    QueryInstance, QueryInstanceId, QueryStatus, QueryTemplate, SnapshotId, encode,
    terminal_update,
};
use crate::entity::query_event;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, Set, TransactionTrait, entity::prelude::DateTimeUtc, sea_query::prelude::Utc,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

const EVENT_ENCODING_VERSION: i32 = 1;
const BEGIN: i32 = 0;
const FINISH: i32 = 1;
// serde_json accepts 127 nested containers. The event, outcome, and plan use three.
const MAX_JOIN_SHAPE_DEPTH: usize = 124;

/// Planning metadata bound to the request. Binding does not imply the planner ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkloadSource {
    CatalogSnapshot {
        snapshot_id: SnapshotId,
    },
    PostgresExport {
        version: String,
        format_version: u32,
        /// Lowercase SHA-256 of the exact pinned export bytes, independent of the label.
        sha256: String,
    },
    Builtin {
        version: String,
    },
}

impl WorkloadSource {
    pub(super) fn snapshot(&self) -> Option<SnapshotId> {
        match self {
            Self::CatalogSnapshot { snapshot_id } => Some(*snapshot_id),
            _ => None,
        }
    }

    fn valid(&self) -> bool {
        fn valid_label(label: &str) -> bool {
            (1..=128).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        }
        match self {
            Self::CatalogSnapshot { snapshot_id } => snapshot_id.as_i64() >= 0,
            Self::PostgresExport {
                version,
                format_version,
                sha256,
            } => valid_label(version) && *format_version > 0 && is_sha256(sha256),
            Self::Builtin { version } => valid_label(version),
        }
    }
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Versioned registered-advisor configuration, not a dump of session settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanningProfile {
    LogicalV1,
    PostgresSerialV1,
}

/// Components of a replay build. The artifact digest identifies rebuilt binaries
/// even when the crate versions are unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayBuild {
    pub optd_version: String,
    pub datafusion_version: String,
    pub artifact_sha256: String,
}

/// Metadata-only beginning of a trusted replay attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadBegin {
    pub source: WorkloadSource,
    pub profile: PlanningProfile,
    pub build: ReplayBuild,
}

impl WorkloadBegin {
    fn valid(&self) -> bool {
        self.source.valid() && is_sha256(&self.build.artifact_sha256)
    }
}

/// Directed join tree by zero-based source occurrence, with no table or alias names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JoinShape {
    Scan { occurrence: usize },
    Join { outer: Box<Self>, inner: Box<Self> },
}

impl JoinShape {
    fn fits_depth(&self, remaining: usize) -> bool {
        if remaining == 0 {
            return false;
        }
        match self {
            Self::Scan { .. } => true,
            Self::Join { outer, inner } => {
                outer.fits_depth(remaining - 1) && inner.fits_depth(remaining - 1)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanMethod {
    SequentialScan,
    BTreeScan,
    NestedLoop,
    HashJoin,
}

/// Terminal physical decision. Methods are the scans and joins in preorder.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PhysicalSummary {
    NotRequested,
    Selected {
        comparisons: usize,
        methods: Vec<PlanMethod>,
    },
    /// Only the retained join subtree was selected, not the full plan.
    SelectedJoinSubtree {
        comparisons: usize,
        methods: Vec<PlanMethod>,
    },
    Unsupported,
    BudgetExhausted {
        limit: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanSummary {
    pub join_shape: JoinShape,
    pub physical: PhysicalSummary,
}

/// One optimizer pass decision without its input/output tree or duration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassDecision {
    /// Code-owned pass name, not a name from the request or catalog.
    pub pass: String,
    pub iteration: usize,
    pub index: usize,
    pub result: PassOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PassOutcome {
    Changed,
    Unchanged,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanningFailure {
    Rejected,
    Binding,
    Optimization,
    Internal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IncompleteReason {
    Timeout,
    WorkerFailure,
    OutputLimit,
    CleanupFailure,
}

/// Planning outcome, not execution feedback. An interrupted process can leave BEGIN alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WorkloadOutcome {
    Planned {
        plan: PlanSummary,
        passes: Vec<PassDecision>,
    },
    Failed {
        reason: PlanningFailure,
    },
    Incomplete {
        reason: IncompleteReason,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum WorkloadEventKind {
    Begin(WorkloadBegin),
    Finish { outcome: WorkloadOutcome },
}

/// Immutable event identified by `(instance_id, sequence)`. Order by sequence,
/// not the wall clock, which may move backwards or have equal values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkloadEvent {
    pub instance_id: QueryInstanceId,
    pub sequence: i32,
    pub recorded_at: DateTimeUtc,
    pub event: WorkloadEventKind,
}

impl QueryHistoryStore {
    /// Inserts BEGIN and the existing instance projection atomically. Pass a template
    /// only if the trusted caller's capture policy allows retaining its contents.
    pub async fn begin_workload(
        &self,
        id: QueryInstanceId,
        begin: WorkloadBegin,
        template: Option<QueryTemplate>,
    ) -> Result<QueryInstance, HistoryError> {
        if !begin.valid() {
            return Err(HistoryError::InvalidInput {
                message: "invalid workload provenance",
            });
        }
        let info = BeginQueryInstance {
            instance_id: id,
            template,
            request: json!({"capture":"metadata_only"}),
            resolution_context: serde_json::to_value(&begin.source)?,
            optimizer_configuration: serde_json::to_value(begin.profile)?,
            implementation_descriptor: serde_json::to_value(&begin.build)?,
        };
        self.begin_inner(info, Some(begin)).await
    }

    /// Appends exactly one terminal event and updates the associated instance in
    /// the same transaction. Join shapes deeper than 124 nodes on any path are
    /// rejected before writing. Do not mix this writer with legacy lifecycle writes.
    pub async fn finish_workload(
        &self,
        id: QueryInstanceId,
        outcome: WorkloadOutcome,
        optimization_duration_ns: i64,
    ) -> Result<(), HistoryError> {
        let status = match &outcome {
            WorkloadOutcome::Planned { plan, .. } => {
                if !plan.join_shape.fits_depth(MAX_JOIN_SHAPE_DEPTH) {
                    return Err(HistoryError::InvalidInput {
                        message: "workload join shape exceeds maximum depth",
                    });
                }
                QueryStatus::Optimized
            }
            WorkloadOutcome::Failed { .. } => QueryStatus::Failed,
            WorkloadOutcome::Incomplete { .. } => QueryStatus::Cancelled,
        };
        let info = FinishQueryInstance {
            status,
            optimization_duration_ns,
            outcome_details: json!({}),
        };
        let at = Utc::now();
        let update = terminal_update(id, &info, at)?;
        let event = WorkloadEventKind::Finish { outcome };
        let txn = self.db.begin().await?;
        // Write before checking BEGIN so concurrent SQLite writers never upgrade an older read snapshot.
        let updated = update.exec(&txn).await?.rows_affected != 0;
        let begin = query_event::Entity::find_by_id((id.to_string(), BEGIN))
            .one(&txn)
            .await?
            .map(decode_event)
            .transpose()?;
        if !updated || begin.is_none() {
            txn.rollback().await?;
            return Err(HistoryError::LifecycleConflict { instance_id: id });
        }
        insert_event(&txn, id, at, event).await?;
        txn.commit().await?;
        Ok(())
    }

    /// Reads at most `limit` events for one instance in sequence order. Pass the
    /// last sequence as an exclusive cursor; unknown and legacy instances have no events.
    pub async fn list_events(
        &self,
        id: QueryInstanceId,
        after: Option<i32>,
        limit: u32,
    ) -> Result<Vec<WorkloadEvent>, HistoryError> {
        if limit == 0 || limit > MAX_PAGE_SIZE || after.is_some_and(|seq| seq < 0) {
            return Err(HistoryError::InvalidInput {
                message: "invalid workload event page",
            });
        }
        let mut select = query_event::Entity::find()
            .filter(query_event::Column::QueryInstanceId.eq(id.to_string()));
        if let Some(seq) = after {
            select = select.filter(query_event::Column::Sequence.gt(seq));
        }
        select
            .order_by_asc(query_event::Column::Sequence)
            .limit(u64::from(limit))
            .all(&self.db)
            .await?
            .into_iter()
            .map(decode_event)
            .collect()
    }
}

impl WorkloadEventKind {
    fn sequence(&self) -> i32 {
        match self {
            Self::Begin(_) => BEGIN,
            Self::Finish { .. } => FINISH,
        }
    }
}

pub(super) async fn insert_event(
    txn: &DatabaseTransaction,
    id: QueryInstanceId,
    at: DateTimeUtc,
    event: WorkloadEventKind,
) -> Result<(), HistoryError> {
    query_event::ActiveModel {
        query_instance_id: Set(id.to_string()),
        sequence: Set(event.sequence()),
        recorded_at: Set(at),
        encoding_version: Set(EVENT_ENCODING_VERSION),
        payload: Set(encode(serde_json::to_value(event)?)?),
    }
    .insert(txn)
    .await?;
    Ok(())
}

fn decode_event(row: query_event::Model) -> Result<WorkloadEvent, HistoryError> {
    if row.encoding_version != EVENT_ENCODING_VERSION {
        return Err(HistoryError::InvalidRecord {
            message: "unsupported workload event encoding",
        });
    }
    let event: WorkloadEventKind = serde_json::from_str(&row.payload)?;
    if row.sequence != event.sequence()
        || matches!(&event, WorkloadEventKind::Begin(begin) if !begin.valid())
    {
        return Err(HistoryError::InvalidRecord {
            message: "invalid persisted workload event",
        });
    }
    Ok(WorkloadEvent {
        instance_id: row.query_instance_id.parse()?,
        sequence: row.sequence,
        recorded_at: row.recorded_at,
        event,
    })
}
