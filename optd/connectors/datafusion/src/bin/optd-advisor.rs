//! Local, planning-only HTTP adapter. Each submitted query gets a fresh process.
#[path = "optd-advisor/private_catalogs.rs"]
mod private_catalogs;
#[path = "optd-advisor/upload.rs"]
mod upload;
use private_catalogs::PrivateCatalog;
use std::{
    net::SocketAddr,
    path::PathBuf,
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, FromRequest, Request, State},
    http::{HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use clap::Parser;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use optd_catalog::{
    migration::{Migrator, MigratorTrait},
    query_history::{
        BeginQueryInstance, FinishQueryInstance, QueryHistoryStore, QueryInstanceId, QueryStatus,
    },
};
use optd_datafusion::postgres_advisor::{
    AdvisorError, PlanningOutput, PlanningSnapshot, PlanningTable, plan_imported_sql, plan_sql,
};
use sea_orm::Database;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::Semaphore,
    time::{Instant, timeout, timeout_at},
};

const BODY_LIMIT: usize = 64 * 1024;
const SQL_LIMIT: usize = 32 * 1024;
const OUTPUT_LIMIT: usize = 4 * 1024 * 1024;
const SLOTS: usize = 2;
const HISTORY_LIMIT: usize = 1000;
const HISTORY_TIMEOUT: Duration = Duration::from_millis(300);
const BODY_TIMEOUT: Duration = Duration::from_secs(10);
const WORKER_TIMEOUT: Duration = Duration::from_secs(8);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Parser)]
struct Args {
    /// Listen only on a loopback address.
    #[arg(long, default_value = "127.0.0.1:7432")]
    bind: SocketAddr,
    /// Keep request metadata in memory until shutdown. Never store SQL or templates.
    #[arg(long)]
    history: bool,
    /// Load a trusted offline export as the private dataset. Never accepts HTTP uploads.
    #[arg(long, requires = "catalog_version")]
    catalog: Option<PathBuf>,
    /// Public immutable version label for --catalog.
    #[arg(long, requires = "catalog")]
    catalog_version: Option<String>,
    /// Accept request-local PostgreSQL 19 JSON exports at /api/optimize/upload.
    #[arg(long)]
    allow_catalog_upload: bool,
    #[arg(long, hide = true, conflicts_with = "upload_worker")]
    worker: bool,
    #[arg(long, hide = true)]
    upload_worker: bool,
}

#[derive(Serialize)]
struct Dataset {
    id: &'static str,
    version: &'static str,
    tables: &'static [&'static str],
    example_sql: &'static str,
}

const DATASETS: &[Dataset] = &[
    Dataset {
        id: "people",
        version: "people-v1",
        tables: &["person"],
        example_sql: "SELECT p.id FROM person p JOIN person m ON p.parent_id = m.id",
    },
    Dataset {
        id: "shop",
        version: "shop-v1",
        tables: &["customer", "orders"],
        example_sql: "SELECT c.id FROM customer c JOIN orders o ON c.id = o.parent_id",
    },
];

impl Dataset {
    fn snapshot(&self) -> PlanningSnapshot {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("parent_id", DataType::Int64, true),
        ]));
        PlanningSnapshot {
            version: self.version.into(),
            catalog: self.id.into(),
            schema: "public".into(),
            tables: self
                .tables
                .iter()
                .map(|name| PlanningTable {
                    name: (*name).into(),
                    schema: schema.clone(),
                    statistics: None,
                })
                .collect(),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Submission {
    dataset_id: String,
    sql: String,
}

// Derived struct deserialization also accepts positional arrays. Only the HTTP
// boundary needs to require a map; keep Serde's duplicate and unknown field checks.
struct RequestObject(Submission);

impl<'de> Deserialize<'de> for RequestObject {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor;
        impl<'de> serde::de::Visitor<'de> for ObjectVisitor {
            type Value = RequestObject;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an object with dataset_id and sql")
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                map: M,
            ) -> Result<Self::Value, M::Error> {
                Submission::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(RequestObject)
            }
        }
        deserializer.deserialize_map(ObjectVisitor)
    }
}

impl Submission {
    fn dataset(&self) -> Option<&'static Dataset> {
        DATASETS
            .iter()
            .find(|dataset| dataset.id == self.dataset_id)
    }
}

struct History {
    store: QueryHistoryStore,
    remaining: AtomicUsize,
}

impl History {
    async fn open() -> Result<Self, sea_orm::DbErr> {
        let db = Database::connect("sqlite::memory:").await?;
        Migrator::up(&db, None).await?;
        Ok(Self {
            store: QueryHistoryStore::new(db),
            remaining: AtomicUsize::new(HISTORY_LIMIT),
        })
    }

    async fn begin(
        &self,
        id: QueryInstanceId,
        dataset_id: &str,
        version: &str,
    ) -> Result<(), &'static str> {
        self.remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .map_err(|_| "capacity")?;
        let info = BeginQueryInstance {
            instance_id: id,
            template: None,
            request: json!({"capture":"metadata_only"}),
            resolution_context: json!({"dataset_id":dataset_id,"catalog_version":version}),
            optimizer_configuration: json!({"backend":"postgres_advisor"}),
            implementation_descriptor: json!({"crate_version":env!("CARGO_PKG_VERSION")}),
        };
        match timeout(HISTORY_TIMEOUT, self.store.begin(info)).await {
            Ok(Ok(_)) => Ok(()),
            _ => Err("begin_unavailable"),
        }
    }

    async fn finish(
        &self,
        id: QueryInstanceId,
        status: QueryStatus,
        elapsed: Duration,
    ) -> Result<(), &'static str> {
        let info = FinishQueryInstance {
            status,
            optimization_duration_ns: elapsed.as_nanos().min(i64::MAX as u128) as i64,
            outcome_details: json!({}),
        };
        match timeout(HISTORY_TIMEOUT, self.store.finish(id, info)).await {
            Ok(Ok(_)) => Ok(()),
            _ => Err("completion_unavailable"),
        }
    }
}

struct App {
    private: Option<Arc<PrivateCatalog>>,
    authority: String,
    slots: Arc<Semaphore>,
    history: Option<History>,
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if args.worker {
        return worker().await;
    }
    if args.upload_worker {
        return upload::worker().await;
    }
    if !args.bind.ip().is_loopback() {
        return Err("only loopback binding is supported".into());
    }
    let private = args
        .catalog
        .zip(args.catalog_version)
        .map(|(path, version)| PrivateCatalog::load(&path, version))
        .transpose()?;
    let history = if args.history {
        Some(History::open().await?)
    } else {
        None
    };
    let listener = tokio::net::TcpListener::bind(args.bind).await?;
    let authority = listener.local_addr()?.to_string();
    let slots = Arc::new(Semaphore::new(SLOTS));
    let state = Arc::new(App {
        private: private.map(Arc::new),
        authority: authority.clone(),
        slots: slots.clone(),
        history,
    });
    let app = if args.allow_catalog_upload {
        Router::new().merge(upload::routes())
    } else {
        Router::new()
    };
    let app = app
        .route(
            "/api/health",
            get(|| async { Json(json!({"status":"ready","planning_only":true})) }),
        )
        .route(
            "/api/datasets",
            get(|State(app): State<Arc<App>>| async move {
                let mut datasets = DATASETS.iter().map(|dataset| json!(dataset)).collect::<Vec<_>>();
                let mut hints = vec!["Leading"];
                if let Some(catalog) = &app.private {
                    datasets.push(json!({"id":private_catalogs::ID,"version":catalog.version,"physical":catalog.physical}));
                    if catalog.physical {
                        hints.extend(["SeqScan", "IndexScan", "HashJoin", "NestLoop"]);
                    }
                }
                Json(json!({
                    "datasets": datasets,
                    "capabilities": {"planning_only":true,"hints":hints,"max_relations":8}
                }))
            }),
        )
        .route(
            "/api/optimize",
            post(optimize).layer(DefaultBodyLimit::max(BODY_LIMIT)),
        )
        .layer(middleware::from_fn_with_state(state.clone(), local_only))
        .with_state(state);
    eprintln!("planning-only advisor listening on http://{authority}");
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = stopped.await;
        })
        .into_future();
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => return Ok(result?),
        signal = tokio::signal::ctrl_c() => signal?,
    }
    let _ = stop.send(());
    // Include detached workers in the drain. Slow readers and permanently retired
    // slots must not keep shutdown waiting indefinitely.
    let deadline = Instant::now() + Duration::from_secs(30);
    timeout_at(deadline, server).await??;
    let _drained = timeout_at(deadline, slots.acquire_many(SLOTS as u32)).await??;
    Ok(())
}

type Reply = (StatusCode, Json<Value>);
fn error(status: StatusCode, code: &str) -> Reply {
    (status, Json(json!({"code":code})))
}

async fn local_only(State(app): State<Arc<App>>, request: Request, next: Next) -> Response {
    let mut hosts = request.headers().get_all(header::HOST).iter();
    let mut origins = request.headers().get_all(header::ORIGIN).iter();
    let mut response =
        if hosts.next().is_none_or(|h| h != app.authority.as_str()) || hosts.next().is_some() {
            error(StatusCode::FORBIDDEN, "invalid_host").into_response()
        } else if origins
            .next()
            .is_some_and(|o| o != format!("http://{}", app.authority).as_str())
            || origins.next().is_some()
        {
            error(StatusCode::FORBIDDEN, "invalid_origin").into_response()
        } else {
            next.run(request).await
        };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn optimize(State(app): State<Arc<App>>, request: Request) -> Reply {
    let input = match timeout(
        BODY_TIMEOUT,
        Json::<RequestObject>::from_request(request, &()),
    )
    .await
    {
        Ok(Ok(Json(RequestObject(input)))) => input,
        Ok(Err(err)) => return error(err.status(), "invalid_request"),
        Err(_) => return error(StatusCode::REQUEST_TIMEOUT, "body_timeout"),
    };
    if input.sql.len() > SQL_LIMIT {
        return error(StatusCode::PAYLOAD_TOO_LARGE, "sql_limit");
    }
    let (version, private) = match (input.dataset(), &app.private) {
        (Some(dataset), _) => (dataset.version.to_owned(), None),
        (None, Some(catalog)) if input.dataset_id == private_catalogs::ID => {
            (catalog.version.clone(), Some(catalog.clone()))
        }
        _ => return error(StatusCode::NOT_FOUND, "unknown_dataset"),
    };
    let Ok(permit) = app.slots.clone().try_acquire_owned() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "busy");
    };
    // Dropping the handler on disconnect must not cancel kill/wait or release the slot.
    tokio::spawn(async move {
        let id = QueryInstanceId::new();
        let started = Instant::now();
        let mut issue = match &app.history {
            Some(history) => history.begin(id, &input.dataset_id, &version).await.err(),
            None => None,
        };
        let acknowledged = app.history.is_some() && issue.is_none();
        let (status, Json(mut body)) = match run_worker(input, private.as_deref()).await {
            Ok(reply) => reply,
            Err(reason) => {
                if reason == "worker_cleanup_failed" {
                    permit.forget();
                }
                error(StatusCode::SERVICE_UNAVAILABLE, reason)
            }
        };
        if let Some(history) = &app.history
            && acknowledged
        {
            let outcome = match status {
                StatusCode::OK => QueryStatus::Optimized,
                StatusCode::UNPROCESSABLE_ENTITY => QueryStatus::Failed,
                _ => QueryStatus::Cancelled,
            };
            issue = history.finish(id, outcome, started.elapsed()).await.err();
        }
        body["request_id"] = json!(id);
        body["history"] = json!({
            "enabled": app.history.is_some(),
            "begin_acknowledged": acknowledged,
            "issue": issue
        });
        (status, Json(body))
    })
    .await
    .unwrap_or_else(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "supervisor_failed"))
}

async fn run_worker(
    input: Submission,
    private: Option<&PrivateCatalog>,
) -> Result<Reply, &'static str> {
    let deadline = Instant::now() + WORKER_TIMEOUT;
    // A single JSON line precedes the pinned export. No path crosses the pipe.
    let mut bytes = serde_json::to_vec(&(&input, private.map(|catalog| &catalog.version)))
        .map_err(|_| "worker_failed")?;
    bytes.push(b'\n');
    if let Some(catalog) = private {
        bytes.extend_from_slice(&catalog.bytes);
    }
    let body = launch_worker("--worker", &bytes, deadline).await?;
    let status = if body.get("code").is_some() {
        StatusCode::UNPROCESSABLE_ENTITY
    } else {
        StatusCode::OK
    };
    Ok((status, Json(body)))
}

async fn launch_worker(mode: &str, bytes: &[u8], deadline: Instant) -> Result<Value, &'static str> {
    let exe = std::env::current_exe().map_err(|_| "worker_failed")?;
    let mut command = Command::new(exe);
    // Terminal Ctrl-C belongs to the supervisor. Admitted workers drain normally.
    #[cfg(unix)]
    command.process_group(0);
    #[cfg(windows)]
    command.creation_flags(0x00000200); // CREATE_NEW_PROCESS_GROUP
    let child = command
        .arg(mode)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| "worker_failed")?;
    supervise(child, bytes, deadline).await
}

async fn supervise(
    mut child: Child,
    input: &[u8],
    deadline: Instant,
) -> Result<Value, &'static str> {
    let exchange = async {
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input)
            .await
            .map_err(|_| "worker_failed")?;
        let mut bytes = Vec::new();
        child
            .stdout
            .take()
            .unwrap()
            .take((OUTPUT_LIMIT + 1) as u64)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| "worker_failed")?;
        if bytes.len() > OUTPUT_LIMIT {
            return Err("worker_output_limit");
        }
        if !child.wait().await.map_err(|_| "worker_failed")?.success() {
            return Err("worker_failed");
        }
        serde_json::from_slice(&bytes).map_err(|_| "worker_failed")
    };
    let reason = match timeout_at(deadline, exchange).await {
        Ok(Ok(body)) => return Ok(body),
        Ok(Err(reason)) => reason,
        Err(_) => "worker_timeout",
    };
    let _ = child.start_kill();
    match timeout(CLEANUP_TIMEOUT, child.wait()).await {
        Ok(Ok(_)) => Err(reason),
        _ => Err("worker_cleanup_failed"),
    }
}

async fn read_worker_input(limit: usize) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let mut bytes = Vec::new();
    tokio::io::stdin()
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > limit {
        return Err("worker input limit".into());
    }
    Ok(bytes)
}

async fn worker() -> Result<(), Box<dyn std::error::Error>> {
    let bytes = read_worker_input(BODY_LIMIT + 256 + private_catalogs::MAX_BYTES).await?;
    let mut parts = bytes.splitn(2, |byte| *byte == b'\n');
    let (input, version): (Submission, Option<String>) =
        serde_json::from_slice(parts.next().unwrap())?;
    let result = if let Some(version) = version {
        let import = private_catalogs::import(parts.next().ok_or("missing catalog")?, version)?;
        plan_imported_sql(&import, &input.sql).await
    } else {
        let dataset = input.dataset().ok_or("unknown dataset")?;
        plan_sql(&dataset.snapshot(), &input.sql).await
    };
    write_worker_output(&plan_json(result)?).await?;
    Ok(())
}

fn plan_json(result: Result<PlanningOutput, AdvisorError>) -> serde_json::Result<Vec<u8>> {
    match result {
        Ok(output) => serde_json::to_vec(&output.response),
        Err(err) => serde_json::to_vec(&json!({"code":err.code,"message":err.message})),
    }
}

async fn write_worker_output(bytes: &[u8]) -> std::io::Result<()> {
    let mut stdout = tokio::io::stdout();
    stdout.write_all(bytes).await?;
    stdout.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn history_is_metadata_only_capped_and_private_to_one_server() {
        let history = History::open().await.unwrap();
        history.remaining.store(1, Ordering::Relaxed);
        let id = QueryInstanceId::new();
        history
            .begin(id, DATASETS[0].id, DATASETS[0].version)
            .await
            .unwrap();
        history
            .finish(id, QueryStatus::Failed, Duration::from_millis(1))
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
        assert_eq!(
            history
                .begin(QueryInstanceId::new(), DATASETS[1].id, DATASETS[1].version)
                .await,
            Err("capacity")
        );
        let other = History::open().await.unwrap();
        assert!(other.store.get_instance(id).await.unwrap().is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn terminates_and_reaps_cpu_bound_and_overproducing_workers() {
        for (script, expected) in [
            ("while :; do :; done", "worker_timeout"),
            ("exec yes", "worker_output_limit"),
        ] {
            let child = Command::new("sh")
                .args(["-c", script])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            #[cfg(target_os = "linux")]
            let pid = child.id().unwrap();
            let started = Instant::now();
            let budget = if expected == "worker_timeout" {
                Duration::from_millis(100)
            } else {
                WORKER_TIMEOUT
            };
            assert_eq!(supervise(child, &[], started + budget).await, Err(expected));
            assert!(started.elapsed() < Duration::from_secs(60));
            #[cfg(target_os = "linux")]
            assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
        }
    }
}
