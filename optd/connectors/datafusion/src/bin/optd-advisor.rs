//! Loopback-only HTTP adapter. Submitted SQL is planned in killable child processes.
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Request, State, rejection::JsonRejection},
    http::{HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use clap::Parser;
use datafusion::execution::context::{SessionConfig, SessionContext};
use optd_catalog::{
    migration::{Migrator, MigratorTrait},
    query_history::{
        BeginQueryInstance, FinishQueryInstance, QueryHistoryStore, QueryInstanceId, QueryStatus,
    },
};
use optd_datafusion::{
    postgres_advisor::{PlanningSnapshot, plan_sql},
    query_history::normalize_sql,
};
use sea_orm::{
    DatabaseConnection, SqlxSqliteConnector,
    sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::Semaphore,
};

const BODY_LIMIT: usize = 64 * 1024;
const WORKER_INPUT_LIMIT: usize = 2 * 1024 * 1024;
const OUTPUT_LIMIT: usize = 4 * 1024 * 1024;
const WORKER_DEADLINE: Duration = Duration::from_secs(8);
const HISTORY_DEADLINE: Duration = Duration::from_millis(300);
const HISTORY_CAPACITY: usize = 1000;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:7432")]
    bind: SocketAddr,
    /// Opt in to ephemeral, template-only local history (not anonymization).
    #[arg(long)]
    history: bool,
    #[arg(long, hide = true)]
    worker: bool,
    #[arg(long, hide = true)]
    spin_probe: bool,
    #[arg(long, hide = true)]
    check_worker_timeout: bool,
}

#[derive(Clone)]
struct Dataset {
    snapshot: PlanningSnapshot,
    example_sql: String,
    title: &'static str,
}
struct AppState {
    datasets: BTreeMap<String, Dataset>,
    slots: Arc<Semaphore>,
    history_db: Option<DatabaseConnection>,
    history_path: Option<PathBuf>,
    history_count: AtomicUsize,
    _history_file: Option<tempfile::NamedTempFile>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OptimizeRequest {
    dataset_id: String,
    sql: String,
}
#[derive(Serialize, Deserialize)]
struct WorkerInput {
    snapshot: PlanningSnapshot,
    sql: String,
    request_id: QueryInstanceId,
    history_path: Option<PathBuf>,
}
#[derive(Serialize, Deserialize)]
struct WorkerOutput {
    status: u16,
    body: Value,
}

type ApiResult = Result<Json<Value>, (StatusCode, Json<Value>)>;
fn error(status: StatusCode, code: &str, message: &str) -> (StatusCode, Json<Value>) {
    (status, Json(json!({"code":code,"message":message})))
}
fn example(slt: &str) -> String {
    slt.split_once("SELECT explain_flat('")
        .unwrap()
        .1
        .split_once("');\n----")
        .unwrap()
        .0
        .replace("''", "'")
}
fn datasets() -> BTreeMap<String, Dataset> {
    [
        (
            "tpch-sf0.1",
            "TPC-H SF 0.1: q3 tables",
            include_str!("../../fixtures/postgres/tpch-sf0.1-basic.json"),
            include_str!("../../tests/slt/tpch/explain_flat/q3.slt"),
        ),
        (
            "job-1a",
            "JOB: 1a tables",
            include_str!("../../fixtures/postgres/job-1a-basic.json"),
            include_str!("../../tests/slt/job/explain_flat/1a.slt"),
        ),
    ]
    .into_iter()
    .map(|(id, title, artifact, sql)| {
        (
            id.into(),
            Dataset {
                snapshot: serde_json::from_str(artifact).expect("checked curated fixture"),
                example_sql: example(sql),
                title,
            },
        )
    })
    .collect()
}
async fn history_db(path: &Path) -> Result<DatabaseConnection, Box<dyn std::error::Error>> {
    // Literal canonical filenames: never interpret % or file: as SQLite URL syntax.
    let options = SqliteConnectOptions::new()
        .filename(path.canonicalize()?)
        .create_if_missing(false)
        .busy_timeout(Duration::from_millis(150));
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    Ok(SqlxSqliteConnector::from_sqlx_sqlite_pool(pool))
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if args.spin_probe {
        loop {
            std::hint::black_box(123_u64.wrapping_mul(456));
        }
    }
    if args.worker {
        return worker().await;
    }
    if args.check_worker_timeout {
        let started = Instant::now();
        let result = run_child(None, Duration::from_millis(80)).await;
        assert_eq!(result.body["code"], "worker_timeout");
        println!(
            "{}",
            json!({"code":"worker_timeout","elapsed_ms":started.elapsed().as_millis(),"child_reaped":true})
        );
        return Ok(());
    }
    if !args.bind.ip().is_loopback() {
        return Err(
            "only loopback binding is supported; deployment/authentication is not configured"
                .into(),
        );
    }
    let file = if args.history {
        Some(tempfile::NamedTempFile::new()?)
    } else {
        None
    };
    let path = file.as_ref().map(|file| file.path().to_owned());
    let db = if let Some(path) = &path {
        let db = history_db(path).await?;
        Migrator::up(&db, None).await?;
        Some(db)
    } else {
        None
    };
    let state = Arc::new(AppState {
        datasets: datasets(),
        slots: Arc::new(Semaphore::new(2)),
        history_db: db,
        history_path: path,
        history_count: AtomicUsize::new(0),
        _history_file: file,
    });
    let app = Router::new()
        .route(
            "/api/health",
            get(|| async { Json(json!({"status":"ready","planning_only":true})) }),
        )
        .route("/api/datasets", get(list_datasets))
        .route("/api/optimize", post(optimize))
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        .layer(middleware::from_fn(local_origin))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(args.bind).await?;
    eprintln!(
        "planning-only advisor listening on http://{} (history {})",
        listener.local_addr()?,
        if args.history {
            "ephemeral/template-only"
        } else {
            "disabled"
        }
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

async fn local_origin(request: Request, next: Next) -> Response {
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<axum::http::uri::Authority>().ok());
    if !host.is_some_and(|authority| {
        matches!(
            authority.host(),
            "localhost" | "127.0.0.1" | "::1" | "[::1]"
        )
    }) {
        return error(
            StatusCode::FORBIDDEN,
            "invalid_host",
            "only local Host headers are accepted",
        )
        .into_response();
    }
    let origin = request.headers().get(header::ORIGIN).cloned();
    if let Some(origin) = &origin {
        let allowed = [
            "http://127.0.0.1:5173",
            "http://localhost:5173",
            "http://127.0.0.1:5050",
            "http://localhost:5050",
            "http://127.0.0.1:7432",
            "http://localhost:7432",
        ];
        if !origin.to_str().is_ok_and(|value| allowed.contains(&value)) {
            return error(
                StatusCode::FORBIDDEN,
                "invalid_origin",
                "origin is not in the local development allowlist",
            )
            .into_response();
        }
    }
    let mut response = if request.method() == axum::http::Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert(header::VARY, HeaderValue::from_static("Origin"));
    if let Some(origin) = origin {
        response
            .headers_mut()
            .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET,POST,OPTIONS"),
        );
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("content-type"),
        );
    }
    response
}
async fn list_datasets(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(
        json!({"datasets":state.datasets.iter().map(|(id, dataset)| json!({"id":id,"title":dataset.title,"version":dataset.snapshot.version,
        "tables":dataset.snapshot.tables.iter().map(|table| &table.name).collect::<Vec<_>>(),"example_sql":dataset.example_sql,
        "statistics":"PostgreSQL basic estimates; frozen metadata, not source data time travel"})).collect::<Vec<_>>(),
        "capabilities":{"target":"PostgreSQL17/pg_hint_plan1.7","hints":["Leading"],"planning_only":true,"max_relations":8}}),
    )
}
async fn optimize(
    State(state): State<Arc<AppState>>,
    input: Result<Json<OptimizeRequest>, JsonRejection>,
) -> ApiResult {
    let Json(input) =
        input.map_err(|err| error(err.status(), "invalid_request", &err.body_text()))?;
    if input.sql.len() > 32 * 1024 {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "sql_limit",
            "SQL exceeds 32 KiB",
        ));
    }
    let dataset = state.datasets.get(&input.dataset_id).ok_or_else(|| {
        error(
            StatusCode::NOT_FOUND,
            "unknown_dataset",
            "select an available immutable dataset version",
        )
    })?;
    let permit = state.slots.clone().try_acquire_owned().map_err(|_| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "busy",
            "two planning workers are already active; retry later",
        )
    })?;
    let request_id = QueryInstanceId::new();
    let history_path = if state.history_count.fetch_add(1, Ordering::Relaxed) < HISTORY_CAPACITY {
        state.history_path.clone()
    } else {
        None
    };
    let work = WorkerInput {
        snapshot: dataset.snapshot.clone(),
        sql: input.sql,
        request_id,
        history_path,
    };
    // The supervisor outlives a disconnected HTTP client and always reaches a bounded
    // terminal outcome. A synchronous optimizer cannot monopolize the HTTP runtime.
    let task = tokio::spawn(async move {
        let _permit = permit;
        let started = Instant::now();
        let mut output = run_child(Some(&work), WORKER_DEADLINE).await;
        output.body["request_id"] = json!(request_id);
        if matches!(
            output.body["code"].as_str(),
            Some("worker_timeout" | "worker_failed" | "worker_output_limit")
        ) && let Some(db) = &state.history_db
        {
            let _ = tokio::time::timeout(
                HISTORY_DEADLINE,
                QueryHistoryStore::new(db.clone()).finish(
                    request_id,
                    FinishQueryInstance {
                        status: QueryStatus::Cancelled,
                        optimization_duration_ns: started.elapsed().as_nanos().min(i64::MAX as u128)
                            as i64,
                        outcome_details: json!({"code":output.body["code"]}),
                    },
                ),
            )
            .await;
        }
        output
    });
    let output = task.await.map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "supervisor_failed",
            "planning supervisor failed",
        )
    })?;
    let status = StatusCode::from_u16(output.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if status.is_success() {
        Ok(Json(output.body))
    } else {
        Err((status, Json(output.body)))
    }
}

async fn run_child(input: Option<&WorkerInput>, deadline: Duration) -> WorkerOutput {
    let code = |code, message| WorkerOutput {
        status: 503,
        body: json!({"code":code,"message":message}),
    };
    let executable = match std::env::current_exe() {
        Ok(path) => path,
        Err(_) => return code("worker_failed", "cannot locate planning worker"),
    };
    let mut command = Command::new(executable);
    command
        .arg(if input.is_some() {
            "--worker"
        } else {
            "--spin-probe"
        })
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(_) => return code("worker_failed", "cannot start planning worker"),
    };
    let communication = async {
        if let Some(input) = input {
            let bytes = serde_json::to_vec(input).map_err(|_| "worker_failed")?;
            if bytes.len() > WORKER_INPUT_LIMIT {
                return Err("worker_input_limit");
            }
            child
                .stdin
                .take()
                .unwrap()
                .write_all(&bytes)
                .await
                .map_err(|_| "worker_failed")?;
        } else {
            drop(child.stdin.take());
        }
        let mut bytes = vec![];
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
        let status = child.wait().await.map_err(|_| "worker_failed")?;
        if !status.success() {
            return Err("worker_failed");
        }
        serde_json::from_slice::<WorkerOutput>(&bytes).map_err(|_| "worker_failed")
    };
    match tokio::time::timeout(deadline, communication).await {
        Ok(Ok(output)) => output,
        result => {
            let reason = match result {
                Err(_) => "worker_timeout",
                Ok(Err(reason)) => reason,
                _ => unreachable!(),
            };
            // Explicit termination AND reaping, not merely dropping an async timeout.
            let _ = child.kill().await;
            if child.wait().await.is_err() {
                return code(
                    "worker_cleanup_failed",
                    "worker termination could not be confirmed",
                );
            }
            code(
                reason,
                "planning worker terminated; no submitted SQL was executed",
            )
        }
    }
}

async fn worker() -> Result<(), Box<dyn std::error::Error>> {
    let mut bytes = vec![];
    tokio::io::stdin()
        .take((WORKER_INPUT_LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > WORKER_INPUT_LIMIT {
        return Err("worker input exceeds limit".into());
    }
    let input: WorkerInput = serde_json::from_slice(&bytes)?;
    let started = Instant::now();
    let mut acknowledged = false;
    let mut history_issue = None;
    let db = if let Some(path) = &input.history_path {
        history_db(path).await.ok()
    } else {
        None
    };
    if let Some(db) = &db {
        let state = SessionContext::new_with_config(
            SessionConfig::new()
                .set_str("datafusion.sql_parser.dialect", "PostgreSQL")
                .set_usize("datafusion.sql_parser.recursion_limit", 48),
        )
        .state();
        let scope = json!({"catalog":input.snapshot.catalog,"schema":input.snapshot.schema,"import_version":input.snapshot.version});
        let template = normalize_sql(&state, &input.sql, scope.clone())
            .ok()
            .flatten()
            .map(|normalized| normalized.template);
        let info = BeginQueryInstance {
            instance_id: input.request_id,
            template,
            request: json!({"input_kind":"sql","capture":"template_only"}),
            resolution_context: scope,
            optimizer_configuration: json!({"backend":"postgres_advisor","statistics_catalog":input.snapshot.catalog}),
            implementation_descriptor: json!({"crate_version":env!("CARGO_PKG_VERSION"),"target":"PG17/hint1.7"}),
        };
        acknowledged = matches!(
            tokio::time::timeout(
                HISTORY_DEADLINE,
                QueryHistoryStore::new(db.clone()).begin(info)
            )
            .await,
            Ok(Ok(_))
        );
        if !acknowledged {
            history_issue = Some("begin_unavailable");
        }
    } else if input.history_path.is_some() {
        history_issue = Some("connection_unavailable");
    }
    let mut output = match plan_sql(&input.snapshot, &input.sql).await {
        Ok(output) => WorkerOutput {
            status: 200,
            body: serde_json::to_value(output.response)?,
        },
        Err(error) => WorkerOutput {
            status: 422,
            body: json!({"code":error.code,"message":error.message}),
        },
    };
    if acknowledged && let Some(db) = db {
        let finish = FinishQueryInstance {
            status: if output.status == 200 {
                QueryStatus::Optimized
            } else {
                QueryStatus::Failed
            },
            optimization_duration_ns: started.elapsed().as_nanos().min(i64::MAX as u128) as i64,
            outcome_details: json!({"code":output.body.get("code"),"import_version":input.snapshot.version}),
        };
        if !matches!(
            tokio::time::timeout(
                HISTORY_DEADLINE,
                QueryHistoryStore::new(db).finish(input.request_id, finish)
            )
            .await,
            Ok(Ok(_))
        ) {
            history_issue = Some("completion_unavailable");
        }
    }
    output.body["history"] = json!({"enabled":input.history_path.is_some(),"begin_acknowledged":acknowledged,"issue":history_issue,"retention":"ephemeral/template-only; not anonymization"});
    let bytes = serde_json::to_vec(&output)?;
    tokio::io::stdout().write_all(&bytes).await?;
    Ok(())
}
