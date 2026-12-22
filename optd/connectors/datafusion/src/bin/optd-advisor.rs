//! Local, planning-only HTTP adapter. Each submitted query gets a fresh process.
use std::{
    net::SocketAddr,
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
use optd_datafusion::postgres_advisor::{PlanningSnapshot, PlanningTable, plan_sql};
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
    #[arg(long, hide = true)]
    worker: bool,
}

// Synthetic schemas keep this service independent of PostgreSQL and catalog import.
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

    async fn begin(&self, id: QueryInstanceId, dataset: &Dataset) -> Result<(), &'static str> {
        self.remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .map_err(|_| "capacity")?;
        let info = BeginQueryInstance {
            instance_id: id,
            template: None,
            request: json!({"capture":"metadata_only"}),
            resolution_context: json!({"dataset_id":dataset.id,"catalog_version":dataset.version}),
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
    if !args.bind.ip().is_loopback() {
        return Err("only loopback binding is supported".into());
    }
    let history = if args.history {
        Some(History::open().await?)
    } else {
        None
    };
    let listener = tokio::net::TcpListener::bind(args.bind).await?;
    let authority = listener.local_addr()?.to_string();
    let slots = Arc::new(Semaphore::new(SLOTS));
    let state = Arc::new(App {
        authority: authority.clone(),
        slots: slots.clone(),
        history,
    });
    let app = Router::new()
        .route(
            "/api/health",
            get(|| async { Json(json!({"status":"ready","planning_only":true})) }),
        )
        .route(
            "/api/datasets",
            get(|| async {
                Json(json!({
                    "datasets": DATASETS,
                    "capabilities": {"planning_only":true,"hints":["Leading"],"max_relations":8}
                }))
            }),
        )
        .route("/api/optimize", post(optimize))
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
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
    let Some(dataset) = input.dataset() else {
        return error(StatusCode::NOT_FOUND, "unknown_dataset");
    };
    let Ok(permit) = app.slots.clone().try_acquire_owned() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "busy");
    };
    // Dropping the handler on disconnect must not cancel kill/wait or release the slot.
    tokio::spawn(async move {
        let id = QueryInstanceId::new();
        let started = Instant::now();
        let mut issue = match &app.history {
            Some(history) => history.begin(id, dataset).await.err(),
            None => None,
        };
        let acknowledged = app.history.is_some() && issue.is_none();
        let (status, Json(mut body)) = match run_worker(input).await {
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

async fn run_worker(input: Submission) -> Result<Reply, &'static str> {
    let deadline = Instant::now() + WORKER_TIMEOUT;
    let bytes = serde_json::to_vec(&input).map_err(|_| "worker_failed")?;
    let exe = std::env::current_exe().map_err(|_| "worker_failed")?;
    let mut command = Command::new(exe);
    // Terminal Ctrl-C belongs to the supervisor. Admitted workers drain normally.
    #[cfg(unix)]
    command.process_group(0);
    #[cfg(windows)]
    command.creation_flags(0x00000200); // CREATE_NEW_PROCESS_GROUP
    let child = command
        .arg("--worker")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| "worker_failed")?;
    let body = supervise(child, &bytes, deadline).await?;
    let status = if body.get("code").is_some() {
        StatusCode::UNPROCESSABLE_ENTITY
    } else {
        StatusCode::OK
    };
    Ok((status, Json(body)))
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

async fn worker() -> Result<(), Box<dyn std::error::Error>> {
    let mut bytes = Vec::new();
    tokio::io::stdin()
        .take((BODY_LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > BODY_LIMIT {
        return Err("worker input limit".into());
    }
    let input: Submission = serde_json::from_slice(&bytes)?;
    let dataset = input.dataset().ok_or("unknown dataset")?;
    let bytes = match plan_sql(&dataset.snapshot(), &input.sql).await {
        Ok(output) => serde_json::to_vec(&output.response)?,
        Err(err) => serde_json::to_vec(&json!({"code":err.code,"message":err.message}))?,
    };
    let mut stdout = tokio::io::stdout();
    stdout.write_all(&bytes).await?;
    stdout.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn history_is_metadata_only_capped_and_private_to_one_server() {
        let history = History::open().await.unwrap();
        history.remaining.store(1, Ordering::Relaxed);
        let id = QueryInstanceId::new();
        history.begin(id, &DATASETS[0]).await.unwrap();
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
            history.begin(QueryInstanceId::new(), &DATASETS[1]).await,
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
