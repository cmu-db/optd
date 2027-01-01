//! Opt-in, request-local PostgreSQL exports. Only the worker parses the body.
mod plan_dag;
mod plan_details;

use std::sync::Arc;

use axum::{
    Json, Router,
    body::{Bytes, HttpBody},
    extract::{DefaultBodyLimit, FromRequest, Request, State},
    http::{StatusCode, header},
    routing::post,
};
use optd_catalog::query_history::QueryInstanceId;
use optd_datafusion::postgres_advisor::{PhysicalAdvice, PlanningResponse, plan_imported_sql};
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue};
use sha2::{Digest, Sha256};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout},
};

use self::plan_dag::PlanDag;
use super::{
    BODY_TIMEOUT, OUTPUT_LIMIT, Reply, SQL_LIMIT, WORKER_TIMEOUT, error, launch_worker, plan_json,
    private_catalogs, read_worker_input, write_worker_output,
};

const BODY_LIMIT: usize = 32 * 1024 * 1024;

pub(super) fn routes<S: Clone + Send + Sync + 'static>(slots: Arc<Semaphore>) -> Router<S> {
    Router::new()
        .route(
            "/api/optimize/upload",
            post(optimize).layer(DefaultBodyLimit::max(BODY_LIMIT)),
        )
        .with_state(slots)
}

async fn optimize(State(slots): State<Arc<Semaphore>>, request: Request) -> Reply {
    let mut media_types = request.headers().get_all(header::CONTENT_TYPE).iter();
    let is_json = media_types
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !is_json || media_types.next().is_some() {
        return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "invalid_request");
    }
    if request.body().size_hint().lower() > BODY_LIMIT as u64 {
        return error(StatusCode::PAYLOAD_TOO_LARGE, "invalid_request");
    }
    let Ok(permit) = slots.try_acquire_owned() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "busy");
    };
    let bytes = match timeout(BODY_TIMEOUT, Bytes::from_request(request, &())).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(err)) => return error(err.status(), "invalid_request"),
        Err(_) => return error(StatusCode::REQUEST_TIMEOUT, "body_timeout"),
    };
    // A client disconnect must not interrupt worker cleanup or release its slot early.
    tokio::spawn(async move {
        let (status, mut body) =
            match launch_worker("--upload-worker", &bytes, Instant::now() + WORKER_TIMEOUT).await {
                Ok(body) => {
                    let status = match body.get("code").and_then(|code| code.as_str()) {
                        None => StatusCode::OK,
                        Some("invalid_json") => {
                            return error(StatusCode::BAD_REQUEST, "invalid_request");
                        }
                        Some("invalid_request") => {
                            return error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_request");
                        }
                        Some("sql_limit") => {
                            return error(StatusCode::PAYLOAD_TOO_LARGE, "sql_limit");
                        }
                        Some(_) => StatusCode::UNPROCESSABLE_ENTITY,
                    };
                    (status, body)
                }
                Err(reason) => {
                    if reason == "worker_cleanup_failed" {
                        permit.forget();
                    }
                    (StatusCode::SERVICE_UNAVAILABLE, json!({"code":reason}))
                }
            };
        body["request_id"] = json!(QueryInstanceId::new());
        body["history"] = json!({"enabled":false,"begin_acknowledged":false,"issue":null});
        (status, Json(body))
    })
    .await
    .unwrap_or_else(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "supervisor_failed"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Upload<'a> {
    sql: String,
    #[serde(borrow)]
    catalog: &'a RawValue,
    #[serde(default)]
    include_plan_dag: bool,
}

#[derive(Serialize)]
struct UploadResponse<'a> {
    #[serde(flatten)]
    advice: &'a PlanningResponse,
    plan_dag: PlanDag<'a>,
}

pub(super) async fn worker() -> Result<(), Box<dyn std::error::Error>> {
    let bytes = read_worker_input(BODY_LIMIT).await?;
    write_worker_output(&plan(&bytes).await?).await?;
    Ok(())
}

async fn plan(bytes: &[u8]) -> serde_json::Result<Vec<u8>> {
    let reject = |code, message| serde_json::to_vec(&json!({"code":code,"message":message}));
    let input = match serde_json::from_slice::<Upload<'_>>(bytes) {
        Ok(input) if bytes.trim_ascii_start().starts_with(b"{") => input,
        Err(err) if err.is_syntax() || err.is_eof() => {
            return reject("invalid_json", "expected valid JSON");
        }
        _ => {
            return reject(
                "invalid_request",
                "expected sql, catalog, and optional include_plan_dag",
            );
        }
    };
    if input.sql.len() > SQL_LIMIT {
        return reject("sql_limit", "SQL exceeds 32 KiB");
    }
    let catalog = input.catalog.get().as_bytes();
    if !catalog.starts_with(b"{") {
        return reject("invalid_catalog", "expected a PostgreSQL export object");
    }
    let version = format!("upload-{:x}", Sha256::digest(catalog));
    let import = match private_catalogs::import(catalog, version) {
        Ok(import) => import,
        Err(_) => return reject("invalid_catalog", "invalid PostgreSQL export"),
    };
    if import.bundle().format_version != 2 {
        return reject(
            "physical_catalog_required",
            "upload a PostgreSQL 19 format 2 export",
        );
    }
    let result = plan_imported_sql(&import, &input.sql)
        .await
        .map(|mut output| {
            let response = &mut output.response;
            // The physical search requests serial paths. PostgreSQL can otherwise
            // add a Gather even when every scan and join hint is honored.
            if matches!(response.physical, Some(PhysicalAdvice::Selected { .. })) {
                response
                    .hints
                    .push("Set(max_parallel_workers_per_gather 0)".into());
                response.hinted_sql = format!(
                    "/*+ {} */\n{}",
                    response.hints.join(" "),
                    response.original_sql,
                );
            }
            output
        });
    if input.include_plan_dag
        && let Ok(output) = &result
    {
        let mut response = UploadResponse {
            advice: &output.response,
            plan_dag: PlanDag::project(output),
        };
        let bytes = serde_json::to_vec(&response)?;
        if bytes.len() > OUTPUT_LIMIT && response.plan_dag.clear_details() {
            return serde_json::to_vec(&response);
        }
        return Ok(bytes);
    }
    plan_json(result)
}
