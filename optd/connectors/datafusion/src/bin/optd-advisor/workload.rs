//! History for the registered dataset route. Upload workers have no history handle.
use std::{
    error::Error,
    fs::{File, OpenOptions},
    io::{ErrorKind, Read},
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use datafusion::prelude::SessionContext;
use optd_catalog::{
    migration::{Migrator, MigratorTrait},
    query_history::{
        BeginQueryInstance, FinishQueryInstance, IncompleteReason, JoinShape, PassDecision,
        PassOutcome, PhysicalSummary, PlanMethod, PlanSummary, PlanningFailure, PlanningProfile,
        QueryHistoryStore, QueryInstanceId, QueryStatus, ReplayBuild, WorkloadBegin,
        WorkloadOutcome, WorkloadSource,
    },
};
use optd_core::{
    Execution, Operator, OperatorData, PhysicalDecision, PhysicalSkip, QueryContext, Relation,
    physical::{JoinMethod, ScanMethod},
};
use optd_datafusion::postgres_advisor::{AdvisorError, JoinTree, PlanningOutput};
use sea_orm::{
    Database, DatabaseConnection,
    sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::timeout;

use super::private_catalogs::PrivateCatalog;

const HISTORY_LIMIT: usize = 1000;
const HISTORY_TIMEOUT: Duration = Duration::from_millis(300);

pub(super) struct History {
    store: QueryHistoryStore,
    mode: Mode,
}

enum Mode {
    InMemory(AtomicUsize),
    Durable(ReplayBuild),
}

impl History {
    pub(super) async fn open() -> Result<Self, sea_orm::DbErr> {
        Self::migrate(
            Database::connect("sqlite::memory:").await?,
            Mode::InMemory(AtomicUsize::new(HISTORY_LIMIT)),
        )
        .await
    }

    pub(super) async fn open_file(path: &Path) -> Result<Self, Box<dyn Error>> {
        let build = ReplayBuild {
            optd_version: env!("CARGO_PKG_VERSION").into(),
            datafusion_version: SessionContext::new().state().version().into(),
            artifact_sha256: file_digest(File::open(std::env::current_exe()?)?)?,
        };
        let mut create = OpenOptions::new();
        create.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut create, 0o600);
        match create.open(path) {
            Ok(_) => (),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => (),
            Err(err) => return Err(err.into()),
        }
        let path = path.canonicalize()?;
        if !path.is_file() {
            return Err("history path must be a regular SQLite file".into());
        }
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(SqliteConnectOptions::new().filename(path))
            .await?;
        Ok(Self::migrate(pool.into(), Mode::Durable(build)).await?)
    }

    async fn migrate(db: DatabaseConnection, mode: Mode) -> Result<Self, sea_orm::DbErr> {
        Migrator::up(&db, None).await?;
        Ok(Self {
            store: QueryHistoryStore::new(db),
            mode,
        })
    }

    pub(super) fn is_durable(&self) -> bool {
        matches!(self.mode, Mode::Durable(_))
    }

    pub(super) async fn begin(
        &self,
        id: QueryInstanceId,
        dataset_id: &str,
        version: &str,
        private: Option<&PrivateCatalog>,
    ) -> Result<(), &'static str> {
        let write = async {
            match &self.mode {
                Mode::InMemory(remaining) => {
                    remaining.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                        .map_err(|_| "capacity")?;
                    self.store.begin(BeginQueryInstance {
                        instance_id: id,
                        template: None,
                        request: json!({"capture":"metadata_only"}),
                        resolution_context: json!({"dataset_id":dataset_id,"catalog_version":version}),
                        optimizer_configuration: json!({"backend":"postgres_advisor"}),
                        implementation_descriptor: json!({"crate_version":env!("CARGO_PKG_VERSION")}),
                    }).await
                }
                Mode::Durable(build) => {
                    let source = match private {
                        Some(catalog) => WorkloadSource::PostgresExport {
                            version: catalog.version.clone(),
                            format_version: catalog.format_version,
                            sha256: catalog.sha256.clone(),
                        },
                        None => WorkloadSource::Builtin { version: version.into() },
                    };
                    let profile = if private.is_some_and(PrivateCatalog::physical) {
                        PlanningProfile::PostgresSerialV1
                    } else {
                        PlanningProfile::LogicalV1
                    };
                    self.store.begin_workload(id, WorkloadBegin { source, profile, build: build.clone() }, None).await
                }
            }.map(|_| ()).map_err(|_| "begin_unavailable")
        };
        timeout(HISTORY_TIMEOUT, write)
            .await
            .unwrap_or(Err("begin_unavailable"))
    }

    pub(super) async fn finish(
        &self,
        id: QueryInstanceId,
        status: QueryStatus,
        elapsed: Duration,
        outcome: Option<WorkloadOutcome>,
    ) -> Result<(), &'static str> {
        let duration = i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX);
        let write = async {
            match self.mode {
                Mode::InMemory(_) => self
                    .store
                    .finish(
                        id,
                        FinishQueryInstance {
                            status,
                            optimization_duration_ns: duration,
                            outcome_details: json!({}),
                        },
                    )
                    .await
                    .map(|_| ()),
                Mode::Durable(_) => {
                    self.store
                        .finish_workload(
                            id,
                            outcome.unwrap_or(WorkloadOutcome::Incomplete {
                                reason: IncompleteReason::WorkerFailure,
                            }),
                            duration,
                        )
                        .await
                }
            }
        };
        match timeout(HISTORY_TIMEOUT, write).await {
            Ok(Ok(())) => Ok(()),
            _ => Err("completion_unavailable"),
        }
    }
}

fn file_digest(mut file: File) -> std::io::Result<String> {
    let mut hash = Sha256::new();
    let mut chunk = [0; 8192];
    loop {
        let read = file.read(&mut chunk)?;
        if read == 0 {
            return Ok(format!("{:x}", hash.finalize()));
        }
        hash.update(&chunk[..read]);
    }
}

/// Extra data on the private worker pipe, never returned over HTTP.
#[derive(Serialize, Deserialize)]
pub(super) struct WorkerReport {
    pub(super) response: Value,
    pub(super) outcome: WorkloadOutcome,
}

pub(super) fn summarize(result: &Result<PlanningOutput, AdvisorError>) -> WorkloadOutcome {
    let output = match result {
        Ok(output) => output,
        Err(err) => {
            return match err.code {
                "planning_timeout" => WorkloadOutcome::Incomplete {
                    reason: IncompleteReason::Timeout,
                },
                code => WorkloadOutcome::Failed {
                    reason: match code {
                        "binding_failed" => PlanningFailure::Binding,
                        "optimization_failed" | "empty_plan" => PlanningFailure::Optimization,
                        "planning_failed" | "invalid_catalog" | "invalid_statistics" => {
                            PlanningFailure::Internal
                        }
                        _ => PlanningFailure::Rejected,
                    },
                },
            };
        }
    };
    let methods = |root| {
        let mut methods = Vec::new();
        collect_methods(&output.plan.query, root, &mut methods);
        methods
    };
    let physical = match output.physical.as_ref().map(|physical| &physical.decision) {
        None => PhysicalSummary::NotRequested,
        Some(PhysicalDecision::Skipped(PhysicalSkip::BudgetExhausted { limit })) => {
            PhysicalSummary::BudgetExhausted { limit: *limit }
        }
        Some(PhysicalDecision::Skipped(PhysicalSkip::Unsupported(_))) => {
            PhysicalSummary::Unsupported
        }
        Some(PhysicalDecision::Selected { cost, comparisons }) => PhysicalSummary::Selected {
            comparisons: *comparisons,
            methods: methods(cost.root()),
        },
        Some(PhysicalDecision::SelectedJoinSubtree {
            cost, comparisons, ..
        }) => PhysicalSummary::SelectedJoinSubtree {
            comparisons: *comparisons,
            methods: methods(cost.root()),
        },
    };
    WorkloadOutcome::Planned {
        plan: PlanSummary {
            join_shape: join_shape(&output.response.join_tree),
            physical,
        },
        passes: output
            .response
            .passes
            .iter()
            .filter_map(|pass| {
                Some(PassDecision {
                    pass: pass.pass_name.clone(),
                    iteration: pass.iteration?,
                    index: pass.pass_index?,
                    result: match pass.result.as_deref()? {
                        "changed" => PassOutcome::Changed,
                        "unchanged" => PassOutcome::Unchanged,
                        _ => PassOutcome::Failed,
                    },
                })
            })
            .collect(),
    }
}

fn join_shape(tree: &JoinTree) -> JoinShape {
    match tree {
        JoinTree::Scan { binding } => JoinShape::Scan {
            occurrence: binding.occurrence,
        },
        JoinTree::Join { outer, inner } => JoinShape::Join {
            outer: Box::new(join_shape(outer)),
            inner: Box::new(join_shape(inner)),
        },
    }
}

fn collect_methods(query: &QueryContext, root: Operator, methods: &mut Vec<PlanMethod>) {
    let operator = query.operator(root);
    match operator {
        OperatorData::Scan(scan) => match &scan.execution {
            Execution::Physical {
                method: ScanMethod::Sequential { .. },
                ..
            } => methods.push(PlanMethod::SequentialScan),
            Execution::Physical {
                method: ScanMethod::BTree(_),
                ..
            } => methods.push(PlanMethod::BTreeScan),
            Execution::Logical => (),
        },
        OperatorData::Join(join) => match &join.execution {
            Execution::Physical {
                method: JoinMethod::NestedLoop,
                ..
            } => methods.push(PlanMethod::NestedLoop),
            Execution::Physical {
                method: JoinMethod::Hash { .. },
                ..
            } => methods.push(PlanMethod::HashJoin),
            Execution::Logical => (),
        },
        _ => (),
    }
    for input in operator.inputs() {
        collect_methods(query, input, methods);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn history_is_metadata_only_capped_and_private_to_one_server() {
        let history = History::open().await.unwrap();
        let Mode::InMemory(remaining) = &history.mode else {
            unreachable!()
        };
        remaining.store(1, Ordering::Relaxed);
        let id = QueryInstanceId::new();
        history
            .begin(id, "people", "people-v1", None)
            .await
            .unwrap();
        history
            .finish(id, QueryStatus::Failed, Duration::from_millis(1), None)
            .await
            .unwrap();
        let row = history.store.get_instance(id).await.unwrap().unwrap();
        assert_eq!(row.status, QueryStatus::Failed);
        assert_eq!(row.query_id, None);
        assert_eq!(row.catalog_snapshot_id, None);
        assert_eq!(row.request, json!({"capture":"metadata_only"}));
        assert_eq!(
            row.resolution_context,
            json!({"dataset_id":"people","catalog_version":"people-v1"})
        );
        assert_eq!(row.outcome_details, Some(json!({})));
        assert!(
            history
                .store
                .list_events(id, None, 1)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            history
                .begin(QueryInstanceId::new(), "shop", "shop-v1", None)
                .await,
            Err("capacity")
        );
        let other = History::open().await.unwrap();
        assert!(other.store.get_instance(id).await.unwrap().is_none());
    }
}
