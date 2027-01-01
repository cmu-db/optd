//! Exercise the installed protocol on an ephemeral loopback port without PostgreSQL.
use std::{
    collections::{BTreeSet, HashMap},
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

use optd_catalog::query_history::{
    InstanceFilter, PhysicalSummary, PlanMethod, PlanningFailure, PlanningProfile,
    QueryHistoryStore, QueryInstanceId, QueryStatus, WorkloadEventKind, WorkloadOutcome,
    WorkloadSource,
};
use sea_orm::{ConnectionTrait, Database, DatabaseConnection};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const BIN: &str = env!("CARGO_BIN_EXE_optd-advisor");
const PG19: &str = include_str!("advisor_http/pg19.json");
const UPLOAD: &str = "/api/optimize/upload";

struct Server {
    process: Child,
    address: String,
}

impl Server {
    fn start(history: bool) -> Self {
        Self::with_catalog(history, None)
    }

    fn with_catalog(history: bool, catalog: Option<&std::path::Path>) -> Self {
        Self::spawn(history, catalog, false)
    }

    fn spawn(history: bool, catalog: Option<&Path>, upload: bool) -> Self {
        Self::spawn_with_history_db(history, catalog, upload, None)
    }

    fn spawn_with_history_db(
        history: bool,
        catalog: Option<&Path>,
        upload: bool,
        history_db: Option<&Path>,
    ) -> Self {
        let mut command = Command::new(BIN);
        if let Some(path) = history_db {
            command.arg("--history-db").arg(path);
        }
        if upload {
            command.arg("--allow-catalog-upload");
        }
        if let Some(path) = catalog {
            command
                .arg("--catalog")
                .arg(path)
                .args(["--catalog-version", "fixture-v2"]);
        }
        command.args(["--bind", "127.0.0.1:0"]);
        if history {
            command.arg("--history");
        }
        let mut server = Self {
            process: command.stderr(Stdio::piped()).spawn().unwrap(),
            address: String::new(),
        };
        let mut line = String::new();
        BufReader::new(server.process.stderr.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        server.address = line.trim().split_once("http://").expect(&line).1.into();
        server
    }

    fn request(&self, path: &str, body: Option<Value>, host: &str, headers: &str) -> (u16, Value) {
        let method = if body.is_some() { "POST" } else { "GET" };
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        self.raw(&format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\n{headers}Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()))
    }

    fn raw(&self, request: &str) -> (u16, Value) {
        let mut stream = TcpStream::connect(&self.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(headers.to_lowercase().contains("cache-control: no-store"));
        let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
        (
            status,
            if body.is_empty() {
                Value::Null
            } else {
                serde_json::from_str(body).unwrap()
            },
        )
    }

    fn post(&self, input: Value) -> (u16, Value) {
        self.request("/api/optimize", Some(input), &self.address, "")
    }

    fn upload(&self, sql: &str, catalog: &str) -> (u16, Value) {
        let body = format!("{{\"sql\":{},\"catalog\":{}}}", json!(sql), catalog.trim());
        self.raw(&format!("POST {UPLOAD} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", self.address, body.len()))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Let the supervisor drain workers and flush its profile before falling back to kill.
        #[cfg(unix)]
        if Command::new("kill")
            .arg("-INT")
            .arg(self.process.id().to_string())
            .status()
            .is_ok_and(|status| status.success())
        {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while std::time::Instant::now() < deadline {
                match self.process.try_wait() {
                    Ok(Some(_)) => return,
                    Ok(None) => std::thread::sleep(Duration::from_millis(10)),
                    Err(_) => break,
                }
            }
        }
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[test]
fn fresh_sessions_plan_only_the_selected_schema() {
    let server = Server::start(true);
    let (status, catalog) = server.request("/api/datasets", None, &server.address, "");
    assert_eq!(status, 200);
    assert_eq!(catalog["capabilities"]["hints"], json!(["Leading"]));
    let datasets = catalog["datasets"].as_array().unwrap();
    assert_eq!(datasets.len(), 2);
    let ids = std::thread::scope(|scope| {
        let jobs = datasets
            .iter()
            .map(|dataset| {
                scope.spawn(|| {
                    let sql = dataset["example_sql"].as_str().unwrap();
                    let (status, body) = server.post(json!({"dataset_id":dataset["id"],"sql":sql}));
                    assert_eq!(status, 200, "{body}");
                    assert_eq!(body["original_sql"], sql);
                    assert_eq!(body["catalog_version"], dataset["version"]);
                    let hint = body["hints"][0].as_str().unwrap();
                    assert!(hint.starts_with("Leading(("));
                    assert_eq!(body["hinted_sql"], format!("/*+ {hint} */\n{sql}"));
                    assert_eq!(
                        body["history"],
                        json!({"enabled":true,"begin_acknowledged":true,"issue":null})
                    );
                    body["request_id"].as_str().unwrap().to_owned()
                })
            })
            .collect::<Vec<_>>();
        jobs.into_iter()
            .map(|job| job.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_ne!(ids[0], ids[1]);
    let (status, body) = server.post(json!({"dataset_id":"shop","sql":"SELECT * FROM person"}));
    assert_eq!(status, 422);
    assert!(body.get("hinted_sql").is_none());
    assert_eq!(body["history"]["issue"], Value::Null);
    let (status, body) = server.post(json!({"dataset_id":"people","sql":"DELETE FROM person"}));
    assert_eq!(status, 422);
    assert_eq!(body["code"], "unsupported_statement");
    assert_eq!(
        server.request("/api/history", None, &server.address, "").0,
        404
    );
}

fn request_id(response: &Value) -> QueryInstanceId {
    response["request_id"].as_str().unwrap().parse().unwrap()
}

async fn reopen_history(path: &Path) -> DatabaseConnection {
    Database::connect(format!("sqlite://{}?mode=rw", path.display()))
        .await
        .unwrap()
}

#[tokio::test]
async fn registered_replay_records_actual_selection_and_leaves_upload_stateless_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = dir.path().join("do-not-retain-this-path.json");
    let history_path = dir.path().join("workload.sqlite");
    std::fs::write(&catalog, PG19).unwrap();
    let sql = "SELECT secret_left.x FROM t secret_left JOIN t secret_right \
               ON secret_left.x = secret_right.x WHERE secret_right.x = 42 /* secret_comment */";
    let input = json!({"dataset_id":"private","sql":sql});
    let (id, rejected, upload_id) = {
        let server =
            Server::spawn_with_history_db(false, Some(&catalog), true, Some(&history_path));
        // Change the on-disk bytes after readiness. The registered worker must consume the startup copy.
        std::fs::write(&catalog, format!("{PG19}\n")).unwrap();
        let (status, response) = server.post(input.clone());
        assert_eq!(status, 200, "{response}");
        assert_eq!(response["physical"]["status"], "selected");
        assert_eq!(
            response["history"],
            json!({"enabled":true,"begin_acknowledged":true,"issue":null})
        );
        let (status, failed) =
            server.post(json!({"dataset_id":"private","sql":"SELECT missing_secret FROM t"}));
        assert_eq!(
            (status, failed["code"].as_str()),
            (422, Some("binding_failed"))
        );
        let (status, upload) = server.upload(sql, PG19);
        assert_eq!(status, 200, "{upload}");
        assert_eq!(
            upload["history"],
            json!({"enabled":false,"begin_acknowledged":false,"issue":null})
        );
        assert_eq!(
            server.request("/api/history", None, &server.address, "").0,
            404
        );
        (
            request_id(&response),
            request_id(&failed),
            request_id(&upload),
        )
    };
    let (later, skipped, subtree) = {
        let server =
            Server::spawn_with_history_db(false, Some(&catalog), true, Some(&history_path));
        let (status, response) = server.post(input);
        assert_eq!(status, 200, "{response}");
        let (status, skipped) =
            server.post(json!({"dataset_id":"private","sql":"SELECT x FROM t ORDER BY x"}));
        assert_eq!(status, 200, "{skipped}");
        assert_eq!(skipped["physical"]["status"], "unsupported");
        let sorted = "SELECT a.x FROM t a JOIN t b ON a.x = b.x ORDER BY a.x";
        let (status, subtree) = server.post(json!({"dataset_id":"private","sql":sorted}));
        assert_eq!(status, 200, "{subtree}");
        assert_eq!(subtree["physical"]["scope"], "join_subtree");
        (request_id(&response), request_id(&skipped), subtree)
    };
    let db = reopen_history(&history_path).await;
    let store = QueryHistoryStore::new(db);
    let instances = store
        .list_instances(InstanceFilter::default())
        .await
        .unwrap();
    assert_eq!(
        instances
            .iter()
            .map(|row| row.instance_id)
            .collect::<Vec<_>>(),
        [id, rejected, later, skipped, request_id(&subtree)]
    );
    assert!(
        instances
            .iter()
            .all(|row| row.query_id.is_none() && row.catalog_snapshot_id.is_none())
    );
    assert!(store.get_instance(upload_id).await.unwrap().is_none());
    assert!(
        store
            .list_events(upload_id, None, 2)
            .await
            .unwrap()
            .is_empty()
    );
    for (instance, bytes) in [(id, PG19.to_owned()), (later, format!("{PG19}\n"))] {
        let first = store
            .list_events(instance, None, 1)
            .await
            .unwrap()
            .pop()
            .unwrap();
        let second = store
            .list_events(instance, Some(first.sequence), 1)
            .await
            .unwrap()
            .pop()
            .unwrap();
        assert_eq!((first.sequence, second.sequence), (0, 1));
        let WorkloadEventKind::Begin(begin) = first.event else {
            panic!("missing BEGIN")
        };
        assert_eq!(
            begin.source,
            WorkloadSource::PostgresExport {
                version: "fixture-v2".into(),
                format_version: 2,
                sha256: format!("{:x}", Sha256::digest(bytes)),
            }
        );
        assert_eq!(begin.profile, PlanningProfile::PostgresSerialV1);
        assert_eq!(begin.build.datafusion_version, "56.0.0");
        assert_eq!(begin.build.artifact_sha256.len(), 64);
        let WorkloadEventKind::Finish {
            outcome: WorkloadOutcome::Planned { plan, passes },
        } = second.event
        else {
            panic!("missing plan summary")
        };
        let PhysicalSummary::Selected {
            comparisons,
            methods,
        } = plan.physical
        else {
            panic!("missing selected methods")
        };
        assert!(comparisons > 0);
        assert!(methods.contains(&PlanMethod::BTreeScan));
        assert!(methods.contains(&PlanMethod::SequentialScan));
        assert_eq!(methods.len(), 3);
        assert!(passes.iter().any(|pass| pass.pass.contains("JoinOrdering")));
    }
    assert_eq!(
        store.get_instance(rejected).await.unwrap().unwrap().status,
        QueryStatus::Failed
    );
    assert_eq!(
        store.list_events(rejected, Some(0), 1).await.unwrap()[0].event,
        WorkloadEventKind::Finish {
            outcome: WorkloadOutcome::Failed {
                reason: PlanningFailure::Binding
            }
        }
    );
    assert!(matches!(
        store.list_events(skipped, Some(0), 1).await.unwrap()[0].event,
        WorkloadEventKind::Finish {
            outcome: WorkloadOutcome::Planned {
                plan: optd_catalog::query_history::PlanSummary {
                    physical: PhysicalSummary::Unsupported,
                    ..
                },
                ..
            }
        }
    ));
    let finish = store
        .list_events(request_id(&subtree), Some(0), 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let WorkloadEventKind::Finish {
        outcome: WorkloadOutcome::Planned { plan, .. },
    } = finish.event
    else {
        panic!("missing subtree summary")
    };
    assert_eq!(
        plan.physical,
        PhysicalSummary::SelectedJoinSubtree {
            comparisons: subtree["physical"]["comparisons"].as_u64().unwrap() as usize,
            methods: vec![
                PlanMethod::HashJoin,
                PlanMethod::SequentialScan,
                PlanMethod::SequentialScan
            ],
        }
    );
    let stored = std::fs::read(&history_path).unwrap();
    let stored = String::from_utf8_lossy(&stored);
    for sensitive in [
        "SELECT",
        "secret_left",
        "secret_right",
        "secret_comment",
        "missing_secret",
        "T_x",
        "private_fixture",
        "do-not-retain-this-path",
    ] {
        assert!(!stored.contains(sensitive), "persisted {sensitive}");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(history_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o077,
            0
        );
    }
}

#[tokio::test]
async fn durable_history_write_failure_does_not_replace_advice() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.sqlite");
    let server = Server::spawn_with_history_db(false, None, false, Some(&path));
    let db = reopen_history(&path).await;
    let store = QueryHistoryStore::new(db.clone());
    for (seq, issue) in [(0, "begin_unavailable"), (1, "completion_unavailable")] {
        db.execute_unprepared(&format!("CREATE TRIGGER reject_event BEFORE INSERT ON optd_query_event WHEN NEW.sequence = {seq} BEGIN SELECT RAISE(ABORT, 'private diagnostics'); END")).await.unwrap();
        let (status, body) =
            server.post(json!({"dataset_id":"people","sql":"SELECT id FROM person"}));
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["hinted_sql"], "SELECT id FROM person");
        assert_eq!(body["history"]["issue"], issue);
        assert!(!body.to_string().contains("private diagnostics"));
        let id = request_id(&body);
        assert_eq!(store.list_events(id, None, 2).await.unwrap().len(), seq);
        assert_eq!(
            store.get_instance(id).await.unwrap().map(|row| row.status),
            (seq == 1).then_some(QueryStatus::Running)
        );
        db.execute_unprepared("DROP TRIGGER reject_event")
            .await
            .unwrap();
    }
}

#[test]
fn durable_history_rejects_ambiguous_flags_and_invalid_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.sqlite");
    let rejected = Command::new(BIN)
        .args(["--history", "--history-db"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert!(!path.exists());
    std::fs::write(&path, "unrelated contents").unwrap();
    let rejected = Command::new(BIN)
        .arg("--history-db")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!rejected.status.success());
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        "unrelated contents"
    );
}

#[test]
fn rejects_untrusted_hosts_origins_and_fields_without_echoing_secrets() {
    let server = Server::start(false);
    let origin = format!("Origin: http://{}\r\n", server.address);
    let (status, health) = server.request("/api/health", None, &server.address, &origin);
    assert_eq!(status, 200);
    assert_eq!(health["planning_only"], true);
    assert_eq!(
        server
            .request("/api/health", None, "attacker.invalid", "")
            .0,
        403
    );
    for h in [
        "Origin: null\r\n",
        "Origin: http://127.0.0.1:1\r\n",
        &format!("{origin}Origin: http://evil.invalid\r\n"),
    ] {
        assert_eq!(
            server.request("/api/health", None, &server.address, h).0,
            403
        );
    }
    assert_eq!(server.post(json!(["shop", "SELECT * FROM orders"])).0, 422);
    let (status, body) = server
        .post(json!({"dataset_id":"shop", "sql":"SELECT * FROM orders", "secret_field":"private"}));
    assert_eq!(status, 422);
    assert_eq!(body, json!({"code":"invalid_request"}));
    assert_eq!(
        server
            .post(json!({"dataset_id":"missing", "sql":"SELECT 1"}))
            .0,
        404
    );
}

#[test]
fn enforces_body_sql_and_occurrence_limits() {
    let server = Server::start(false);
    let post = |sql: &str| server.post(json!({"dataset_id":"people", "sql":sql}));
    let sql = format!("{:<32768}", "SELECT id FROM person");
    let (status, body) = post(&sql);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["hinted_sql"], sql);
    assert_eq!(body["history"]["enabled"], false);
    assert_eq!(post(&(sql + " ")), (413, json!({"code":"sql_limit"})));
    assert_eq!(
        post(&"x".repeat(65536)),
        (413, json!({"code":"invalid_request"}))
    );
    let mut join = "SELECT p0.id FROM person p0".to_string();
    for i in 1..=8 {
        join.push_str(&format!(
            " JOIN person p{i} ON p{i}.id=p{}.parent_id",
            i - 1
        ));
        if i == 7 {
            assert_eq!(post(&join).0, 200);
        }
    }
    assert_eq!(post(&join).1["code"], "relation_limit");
}

#[test]
fn private_snapshot_is_pinned_across_workers_and_never_applies_to_synthetic_requests() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), include_bytes!("advisor_http/pg19.json")).unwrap();
    let server = Server::with_catalog(true, Some(file.path()));
    file.close().unwrap();
    let (_, catalog) = server.request("/api/datasets", None, &server.address, "");
    assert_eq!(
        catalog["datasets"][2],
        json!({"id":"private","version":"fixture-v2","physical":true})
    );
    assert!(!catalog.to_string().contains("private_fixture"));
    let sql = "-- keep bytes\r\nSELECT a.x FROM t a JOIN t b ON a.x = b.x WHERE b.x = 42;  \n";
    let (status, response) = server.post(json!({"dataset_id":"private","sql":sql}));
    assert_eq!(status, 200, "{response}");
    assert_eq!(response["catalog_version"], "fixture-v2");
    assert_eq!(response["physical"]["status"], "selected");
    assert_eq!(response["physical"]["scope"], "full");
    let hints = response["hints"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h.as_str().unwrap())
        .collect::<Vec<_>>();
    assert!(hints.contains(&"IndexScan(\"b\" \"T_x\")"), "{hints:?}");
    assert!(hints.contains(&"SeqScan(\"a\")"));
    assert!(!hints.iter().any(|hint| hint.starts_with("Set(")));
    assert_eq!(
        response["hinted_sql"],
        format!("/*+ {} */\n{sql}", hints.join(" "))
    );
    let sorted = "SELECT a.x FROM t a JOIN t b ON a.x = b.x ORDER BY a.x";
    let (status, partial) = server.post(json!({"dataset_id":"private","sql":sorted}));
    assert_eq!(status, 200, "{partial}");
    assert_eq!(partial["physical"]["status"], "selected");
    assert_eq!(partial["physical"]["scope"], "join_subtree");
    let hints = partial["hints"].as_array().unwrap();
    assert!(hints[0].as_str().unwrap().starts_with("Leading(("));
    assert!(hints.iter().any(|hint| {
        let hint = hint.as_str().unwrap();
        hint.starts_with("HashJoin(") || hint.starts_with("NestLoop(")
    }));
    assert!(
        !hints
            .iter()
            .any(|hint| hint.as_str().unwrap().starts_with("Set("))
    );
    let (_, logical) = server.post(json!({"dataset_id":"people","sql":"SELECT id FROM person"}));
    assert!(logical.get("physical").is_none());
    assert_eq!(logical["hints"], json!([]));
}

#[test]
fn nested_loops_probe_each_occurrence_only_with_measured_height() {
    let sql = "SELECT a.x FROM t a JOIN t b ON a.x=b.x JOIN t c ON b.x=c.x WHERE c.x=42";
    let mut bundle: Value = serde_json::from_str(include_str!("advisor_http/pg19.json")).unwrap();
    for measured in [true, false] {
        if !measured {
            bundle["relations"][0]["indexes"][0]
                .as_object_mut()
                .unwrap()
                .remove("measured_height");
        }
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), bundle.to_string()).unwrap();
        let server = Server::with_catalog(false, Some(file.path()));
        let (status, response) = server.post(json!({"dataset_id":"private","sql":sql}));
        assert_eq!(status, 200, "{response}");
        let scan = |alias: &str| {
            if measured {
                format!(r#"IndexScan("{alias}" "T_x")"#)
            } else {
                format!(r#"SeqScan("{alias}")"#)
            }
        };
        assert_eq!(
            response["hints"],
            json!([
                r#"Leading((("c" "b") "a"))"#,
                scan("c"),
                scan("b"),
                r#"NestLoop("c" "b")"#,
                scan("a"),
                r#"NestLoop("c" "b" "a")"#
            ])
        );
        let tree = &response["join_tree"];
        assert_eq!(tree["outer"]["outer"]["binding"]["occurrence"], 2);
        assert_eq!(tree["outer"]["inner"]["binding"]["occurrence"], 1);
        assert_eq!(tree["inner"]["binding"]["occurrence"], 0);
    }
}

#[test]
fn upload_is_opt_in_and_keeps_the_local_origin_guard() {
    let sql = "SELECT x FROM t";
    assert_eq!(Server::start(false).upload(sql, PG19).0, 404);
    let server = Server::spawn(false, None, true);
    let body = json!({"sql":sql,"catalog":{}});
    for (host, headers) in [
        ("example.invalid", ""),
        (server.address.as_str(), "Origin: http://127.0.0.1:1\r\n"),
    ] {
        assert_eq!(
            server.request(UPLOAD, Some(body.clone()), host, headers).0,
            403
        );
    }
    let (status, datasets) = server.request("/api/datasets", None, &server.address, "");
    assert_eq!(status, 200);
    assert_eq!(datasets["datasets"].as_array().unwrap().len(), 2);
}

#[test]
fn upload_rejects_malformed_duplicate_and_oversized_requests() {
    let server = Server::spawn(false, None, true);
    let raw = |media, declared_len, body| {
        server.raw(&format!(
        "POST {UPLOAD} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: {media}\r\nContent-Length: {declared_len}\r\n\r\n{body}", server.address
    ))
    };
    const UPLOAD_MAX: usize = 32 * 1024 * 1024;
    assert_eq!(raw("text/plain", 2, "{}").0, 415);
    assert_eq!(
        raw("application/json", 1, "{"),
        (400, json!({"code":"invalid_request"}))
    );
    assert_eq!(raw("application/json", UPLOAD_MAX + 1, "").0, 413);
    let chunk = " ".repeat(UPLOAD_MAX + 1);
    let (status, _) = server.raw(&format!(
        "POST {UPLOAD} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{chunk}\r\n0\r\n\r\n",
        server.address,
        chunk.len(),
    ));
    assert_eq!(status, 413);
    for body in [
        r#"["SELECT x FROM t",{}]"#,
        r#"{"sql":"s","sql":"t","catalog":{}}"#,
        r#"{"sql":"s","catalog":{},"catalog":{}}"#,
        r#"{"sql":"s","catalog":{},"include_plan_dag":"true"}"#,
        r#"{"sql":"s","catalog":{},"include_plan_dag":true,"include_plan_dag":false}"#,
        r#"{"sql":"s","catalog":{},"path":"/tmp/catalog.json"}"#,
    ] {
        let (status, response) = raw("application/json", body.len(), body);
        assert_eq!(status, 422, "{response}");
        assert_eq!(response["code"], "invalid_request");
    }
    let duplicate = PG19.replacen(
        "\"seq_page_cost\": 1",
        "\"seq_page_cost\": 1, \"seq_page_cost\": 2",
        1,
    );
    for catalog in ["[]", "{}", duplicate.as_str()] {
        let (status, response) = server.upload("SELECT x FROM t", catalog);
        assert_eq!(status, 422, "{response}");
        assert_eq!(response["code"], "invalid_catalog");
        assert!(response.get("hinted_sql").is_none());
        assert!(!response.to_string().contains("private_fixture"));
    }
    let mut format1: Value = serde_json::from_str(PG19).unwrap();
    format1["format_version"] = json!(1);
    format1["source"]["postgres_version"] = json!(170000);
    format1["settings"]["physical"] = Value::Null;
    format1["relations"][0]["parallel_workers"] = Value::Null;
    let index = &mut format1["relations"][0]["indexes"][0];
    for key in ["immediate", "check_xmin", "measured_height", "size_bytes"] {
        index[key] = Value::Null;
    }
    let (status, response) = server.upload("SELECT x FROM t", &format1.to_string());
    assert_eq!(status, 422, "{response}");
    assert_eq!(response["code"], "physical_catalog_required");
    assert!(response.get("physical").is_none());
    assert_eq!(server.upload(&"é".repeat(16 * 1024 + 1), PG19).0, 413);
    // The opt-in does not raise the registered route's 64 KiB cap.
    let (status, _) = server.post(json!({"dataset_id":"people","sql":"x".repeat(65536)}));
    assert_eq!(status, 413);
}

#[test]
fn uploads_preserve_snapshot_bytes_and_never_register_or_record_them() {
    let server = Server::spawn(true, None, true);
    let sql = "-- keep bytes\r\nSELECT a.x FROM t a JOIN t b ON a.x = b.x WHERE b.x = 42;  \n";
    let (status, result) = server.upload(sql, PG19);
    assert_eq!(status, 200, "{result}");
    let version = format!("upload-{:x}", Sha256::digest(PG19.trim().as_bytes()));
    assert_eq!(result["catalog_version"], version);
    assert_eq!(result["physical"]["status"], "selected");
    let hints = result["hints"].as_array().unwrap();
    assert!(
        hints
            .iter()
            .any(|h| h.as_str().unwrap().starts_with("IndexScan("))
    );
    assert_eq!(hints.len(), 4);
    assert_eq!(
        result["history"],
        json!({"enabled":false,"begin_acknowledged":false,"issue":null})
    );
    assert_eq!(result["original_sql"], sql);
    let hints = hints
        .iter()
        .map(|h| h.as_str().unwrap())
        .collect::<Vec<_>>()
        .join(" ");
    assert_eq!(result["hinted_sql"], format!("/*+ {hints} */\n{sql}"));

    // Rounding this value through a f64 would incorrectly make it block-aligned.
    let index_bytes = PG19.rsplit_once("\"size_bytes\":").unwrap();
    let number_start = index_bytes.1.trim_start();
    let number_end = number_start.find(|c: char| !c.is_ascii_digit()).unwrap();
    let unaligned = format!(
        "{}\"size_bytes\":9007199254740993{}",
        index_bytes.0,
        &number_start[number_end..]
    );
    assert_eq!(server.upload(sql, &unaligned).1["code"], "invalid_catalog");
    let aligned = unaligned.replace("9007199254740993", "9007199254740992");
    assert_eq!(server.upload(sql, &aligned).0, 200);

    let other = PG19.replace("\"t\"", "\"other\"").replacen(
        '{',
        &format!("{{{}", " ".repeat(64 * 1024)),
        1,
    );
    let (status, rejected) = server.upload(sql, &other);
    assert_eq!(status, 422, "{rejected}");
    assert!(rejected.get("hinted_sql").is_none());
    let (status, other) = server.upload("SELECT x FROM other", &other);
    assert_eq!(status, 200, "{other}");
    assert_ne!(other["catalog_version"], version);
    let sql = "-- keep bytes\r\nSELECT a.x, sum(b.x * 2) AS total FROM t a JOIN t b ON a.x=b.x GROUP BY a.x ORDER BY total LIMIT 5;  \n";
    let (status, partial) = server.upload(sql, PG19);
    assert_eq!(status, 200, "{partial}");
    assert_eq!(partial["catalog_version"], version);
    assert_eq!(partial["physical"]["status"], "selected");
    assert_eq!(partial["physical"]["scope"], "join_subtree");
    assert!(partial["physical"]["root_unsupported_reason"].is_string());
    assert_eq!(partial["physical"]["plan"]["kind"], "join");
    assert!(partial["physical"]["plan"]["total"].is_number());
    for pass in partial["passes"].as_array().unwrap() {
        assert!(pass["root"].get("total").is_none());
    }
    let hints = partial["hints"].as_array().unwrap();
    assert_eq!(hints.len(), 4);
    let hints = hints
        .iter()
        .map(|hint| hint.as_str().unwrap())
        .collect::<Vec<_>>()
        .join(" ");
    assert_eq!(partial["original_sql"], sql);
    assert_eq!(partial["hinted_sql"], format!("/*+ {hints} */\n{sql}"));

    // A join with no supported equality and a single-table sort cannot produce a partial join plan.
    for (sql, hint_count) in [
        ("SELECT a.x FROM t a JOIN t b ON a.x<b.x ORDER BY a.x", 1),
        ("SELECT x FROM t ORDER BY x", 0),
    ] {
        let (status, skipped) = server.upload(sql, PG19);
        assert_eq!(status, 200, "{skipped}");
        assert_eq!(skipped["physical"]["status"], "unsupported");
        assert!(skipped["physical"].get("plan").is_none());
        assert_eq!(skipped["hints"].as_array().unwrap().len(), hint_count);
    }
    for (sql, code) in [
        (
            "SELECT a.x FROM t a LEFT JOIN t b ON a.x=b.x ORDER BY a.x",
            "unsupported_join",
        ),
        (
            "SELECT a.x FROM (SELECT x FROM t) a JOIN t b ON a.x=b.x ORDER BY a.x",
            "unsupported_relation",
        ),
        ("SELECT a.x FROM t a, t a ORDER BY a.x", "ambiguous_alias"),
        (
            "/*+ SeqScan(t) */ SELECT x FROM t ORDER BY x",
            "existing_hints",
        ),
        (
            "SELECT t0.x FROM t t0, t t1, t t2, t t3, t t4, t t5, t t6, t t7, t t8 ORDER BY t0.x",
            "relation_limit",
        ),
    ] {
        let (status, rejected) = server.upload(sql, PG19);
        assert_eq!(status, 422, "{rejected}");
        assert_eq!(rejected["code"], code);
        assert!(rejected.get("hinted_sql").is_none());
    }
    assert_eq!(
        server.post(json!({"dataset_id":"private","sql":sql})).0,
        404
    );
    let (_, synthetic) = server.post(json!({"dataset_id":"people","sql":"SELECT id FROM person"}));
    assert_eq!(synthetic["history"]["begin_acknowledged"], true);
}

#[test]
fn upload_prices_outer_degree_without_directing_postgres_workers() {
    let server = Server::spawn(false, None, true);
    let mut catalog: Value = serde_json::from_str(PG19).unwrap();
    catalog["settings"]["physical"]["parallel_setup_cost"] = json!(0);
    catalog["settings"]["physical"]["parallel_tuple_cost"] = json!(0);
    let mut table = catalog["relations"][0].clone();
    table["indexes"] = json!([]);
    table["rows"] = json!(1000);
    table["parallel_workers"] = json!(1);
    let mut other = table.clone();
    other["name"] = json!("u");
    catalog["relations"] = json!([table, other]);

    for (suffix, scope) in [("", "full"), (" ORDER BY a.x", "join_subtree")] {
        let sql = format!("SELECT a.x FROM t a JOIN u b ON a.x=b.x{suffix}");
        let outer = |catalog: &Value| {
            let (status, reply) = server.upload(&sql, &catalog.to_string());
            assert_eq!(status, 200, "{reply}");
            assert_eq!(reply["physical"]["scope"], scope, "{reply}");
            let tree = &reply["join_tree"];
            let a = tree["outer"]["binding"]["alias"].as_str().unwrap();
            let b = tree["inner"]["binding"]["alias"].as_str().unwrap();
            assert_eq!(
                reply["hints"],
                json!([
                    format!(r#"Leading(("{a}" "{b}"))"#),
                    format!(r#"SeqScan("{a}")"#),
                    format!(r#"SeqScan("{b}")"#),
                    format!(r#"HashJoin("{a}" "{b}")"#),
                ])
            );
            a.to_owned()
        };
        // Equal serial costs: make only the original inner eligible for more workers.
        let baseline = outer(&catalog);
        let mut faster = catalog.clone();
        let inner = if baseline == "a" { 1 } else { 0 };
        faster["relations"][inner]["parallel_workers"] = json!(4);
        assert_ne!(outer(&faster), baseline);
        for setting in ["max_worker_processes", "max_parallel_workers"] {
            let mut limited = faster.clone();
            limited["settings"]["physical"][setting] = json!(1);
            assert_eq!(outer(&limited), baseline);
        }
        faster["settings"]["max_parallel_workers_per_gather"] = json!(0);
        assert_eq!(outer(&faster), baseline);
    }
}

#[test]
fn upload_dag_projects_only_the_priced_winner_in_input_order() {
    fn check_node(
        id: u64,
        nodes: &HashMap<u64, &Value>,
        legacy: &Value,
        seen: &mut BTreeSet<u64>,
        scans: &mut Vec<(String, String)>,
    ) {
        let node = nodes[&id];
        assert!(seen.insert(id));
        let kind = match (legacy["kind"].as_str().unwrap(), legacy["method"].as_str()) {
            ("scan", Some("BTree")) => "index_scan",
            ("scan", Some("Sequential")) => "seq_scan",
            ("join", Some("NestedLoop")) => "nested_loop",
            ("join", Some("Hash")) => "hash_join",
            ("selection", _) => "filter",
            (kind, _) => kind,
        };
        assert_eq!(node["operator"], kind);
        let estimates = &node["estimates"];
        for key in ["rows", "width", "startup", "total"] {
            assert_eq!(estimates[key], legacy[key], "estimate {key} at {id}");
        }
        for key in ["rescan_startup", "rescan_total"] {
            assert!(estimates[key].as_f64().unwrap().is_finite());
        }
        assert!(node.as_object().unwrap().keys().all(|key| {
            [
                "id",
                "operator",
                "children",
                "alias",
                "index",
                "estimates",
                "details",
            ]
            .contains(&key.as_str())
        }));
        if let Some(alias) = node["alias"].as_str() {
            assert_eq!(node["index"], legacy["index"]);
            scans.push((alias.into(), node["index"].as_str().unwrap_or("").into()));
        }
        let children = node["children"].as_array().unwrap();
        let legacy_children: Vec<_> = ["outer", "inner", "input"]
            .into_iter()
            .filter_map(|edge| legacy.get(edge))
            .collect();
        assert_eq!(children.len(), legacy_children.len());
        for (child, legacy_child) in children.iter().zip(legacy_children) {
            check_node(child.as_u64().unwrap(), nodes, legacy_child, seen, scans);
        }
    }

    let server = Server::spawn(true, None, true);
    let full = "SELECT a.x FROM t a JOIN t b ON a.x=b.x JOIN t c ON b.x=c.x WHERE c.x=42";
    let partial = "SELECT a.x, sum(b.x * 2) AS total FROM t a JOIN t b ON a.x=b.x JOIN t c ON b.x=c.x WHERE c.x=42 GROUP BY a.x ORDER BY total LIMIT 5";
    for (sql, measured, scope) in [
        (full, true, None),
        (full, false, None),
        (partial, true, Some("join_subtree")),
    ] {
        let mut catalog: Value = serde_json::from_str(PG19).unwrap();
        if !measured {
            catalog["relations"][0]["indexes"][0]
                .as_object_mut()
                .unwrap()
                .remove("measured_height");
        }
        let post = |include| {
            let (status, response) = server.request(
                UPLOAD,
                Some(json!({"sql":sql,"catalog":catalog,"include_plan_dag":include})),
                &server.address,
                "",
            );
            assert_eq!(status, 200, "{response}");
            response
        };
        let baseline = post(false);
        assert!(baseline.get("plan_dag").is_none());
        let advice = post(true);
        for key in ["hints", "hinted_sql", "physical", "history"] {
            assert_eq!(advice[key], baseline[key]);
        }
        assert_eq!(advice["history"]["enabled"], false);
        let dag = &advice["plan_dag"];
        assert_eq!(dag["status"], "selected");
        assert_eq!(dag.get("scope"), scope.map(|scope| json!(scope)).as_ref());
        assert_eq!(advice["physical"]["scope"], scope.unwrap_or("full"));
        assert_eq!(post(true)["plan_dag"], *dag);
        let records = dag["nodes"].as_array().unwrap();
        let nodes: HashMap<_, _> = records
            .iter()
            .map(|node| {
                let id = node["id"].as_u64().unwrap();
                assert!(id < 512);
                (id, node)
            })
            .collect();
        assert_eq!(nodes.len(), records.len());
        let mut seen = BTreeSet::new();
        let mut scans = Vec::new();
        let root_id = dag["root_id"].as_u64().unwrap();
        if scope.is_some() {
            assert!(matches!(
                nodes[&root_id]["operator"].as_str(),
                Some("hash_join" | "nested_loop")
            ));
            assert!(
                advice["passes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|pass| pass["root"].get("total").is_none())
            );
        }
        check_node(
            root_id,
            &nodes,
            &advice["physical"]["plan"],
            &mut seen,
            &mut scans,
        );
        assert_eq!(seen.len(), nodes.len(), "orphan DAG nodes");
        if measured {
            for (inner, outer) in [("b", "c"), ("a", "b")] {
                let scan = records.iter().find(|node| node["alias"] == inner).unwrap();
                let bounds = scan["details"]["index_conditions"].as_array().unwrap();
                let inner = format!(r#""{inner}"."x""#);
                let outer = format!(r#""{outer}"."x""#);
                assert!(
                    bounds.iter().any(|bound| {
                        let bound = bound.as_str().unwrap();
                        bound.contains(&inner) && bound.contains(&outer) && bound.contains(" = ")
                    }),
                    "{bounds:?}"
                );
            }
        }
        let (order, index) = if measured {
            (["c", "b", "a"], "T_x")
        } else {
            (["a", "b", "c"], "")
        };
        assert_eq!(
            scans,
            order.map(|alias| (alias.to_owned(), index.to_owned()))
        );
    }
}

#[test]
fn upload_dag_preserves_sql_aliases_and_distinguishes_logical_fallback() {
    let server = Server::spawn(false, None, true);
    let post = |sql: &str| {
        let catalog: Value = serde_json::from_str(PG19).unwrap();
        let (status, response) = server.request(
            UPLOAD,
            Some(json!({"sql":sql,"catalog":catalog,"include_plan_dag":true})),
            &server.address,
            "",
        );
        assert_eq!(status, 200, "{response}");
        response
    };
    for (sql, alias) in [
        (r#"SELECT "Alias A".x FROM t "Alias A""#, "Alias A"),
        ("SELECT x FROM t", "t"),
    ] {
        let response = post(sql);
        assert_eq!(response["plan_dag"]["status"], "selected");
        let nodes = response["plan_dag"]["nodes"].as_array().unwrap();
        let scan = nodes
            .iter()
            .find(|node| node["operator"] == "seq_scan")
            .unwrap();
        assert_eq!(scan["alias"], alias);
        assert!(scan.get("index").is_none());
    }
    let fallback = post("SELECT a.x FROM t a JOIN t b ON a.x<b.x ORDER BY a.x");
    assert_eq!(fallback["physical"]["status"], "unsupported");
    assert_eq!(fallback["plan_dag"], json!({"status":"logical_only"}));
    let [hint] = fallback["hints"].as_array().unwrap().as_slice() else {
        panic!("{fallback}");
    };
    assert!(hint.as_str().unwrap().starts_with("Leading("));
}

#[test]
fn upload_dag_renders_selected_predicates_and_aggregates() {
    let server = Server::spawn(false, None, true);
    let mut catalog: Value = serde_json::from_str(PG19).unwrap();
    let columns = catalog["relations"][0]["columns"].as_array_mut().unwrap();
    let mut text = columns[0].clone();
    for (key, value) in [
        ("name", json!("y")),
        ("attnum", json!(2)),
        ("type_oid", json!(25)),
        ("type_name", json!("text")),
        ("formatted_type", json!("text")),
        ("collation", json!("C")),
        ("collation_namespace", json!("pg_catalog")),
        ("collation_deterministic", json!(true)),
    ] {
        text[key] = value;
    }
    columns.push(text);
    let post = |sql: &str| {
        let (status, response) = server.request(
            UPLOAD,
            Some(json!({"sql":sql,"catalog":catalog,"include_plan_dag":true})),
            &server.address,
            "",
        );
        assert_eq!(status, 200, "{response}");
        assert_eq!(response["plan_dag"]["status"], "selected", "{response}");
        response
    };
    let sql = r#"SELECT min("A""lias".x), count(*) FROM t AS "A""lias"
        JOIN t AS b ON "A""lias".x=b.x AND "A""lias".x+b.x>3 WHERE b.x=42"#;
    let full = post(sql);
    assert_eq!(full["physical"]["scope"], "full");
    let details = |response: &Value, key: &str| -> Vec<String> {
        response["plan_dag"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|node| node["details"][key].as_array())
            .flatten()
            .map(|fragment| fragment.as_str().unwrap().to_owned())
            .collect()
    };
    let joins = details(&full, "join_conditions");
    assert!(
        joins.iter().any(|sql| sql.contains(r#""A""lias"."x""#)
            && sql.contains(r#""b"."x""#)
            && sql.contains(" = ")),
        "{joins:?}"
    );
    assert!(
        joins.contains(&r#"(("A""lias"."x" + "b"."x") > 3)"#.into()),
        "{joins:?}"
    );
    assert!(details(&full, "filters").contains(&r#"("b"."x" = 42)"#.into()));
    let bounds = details(&full, "index_conditions");
    assert!(bounds.contains(&r#"("b"."x" = 42)"#.into()), "{bounds:?}");
    let aggregates = details(&full, "aggregates");
    assert!(
        aggregates.contains(&r#"min("A""lias"."x")"#.into()),
        "{aggregates:?}"
    );
    assert!(aggregates.contains(&"count(*)".into()), "{aggregates:?}");

    let partial =
        post(r#"SELECT a.x, sum(b.x) FROM t a JOIN t b ON a.x=b.x GROUP BY a.x ORDER BY a.x"#);
    assert_eq!(partial["physical"]["scope"], "join_subtree");
    assert_eq!(partial["plan_dag"]["scope"], "join_subtree");
    assert!(details(&partial, "group_by").is_empty());
    assert!(details(&partial, "aggregates").is_empty());
    assert!(details(&partial, "sort_keys").is_empty());
    assert!(!details(&partial, "join_conditions").is_empty());

    let short = post("SELECT x FROM t WHERE y LIKE 'O''Reilly'");
    assert_eq!(
        details(&short, "filters"),
        [r#"("t"."y" LIKE 'O''Reilly')"#]
    );
    let long = post(&format!(
        "SELECT x FROM t WHERE y LIKE '{}'",
        "🔸".repeat(300)
    ));
    let nodes = long["plan_dag"]["nodes"].as_array().unwrap();
    let filter = nodes
        .iter()
        .find(|node| node["operator"] == "filter")
        .unwrap();
    assert!(filter.get("details").is_none(), "{filter}");
    assert!(details(&long, "outputs").contains(&r#""t"."x""#.into()));
    assert!(!long["plan_dag"].to_string().contains('🔸'));
}

#[test]
fn refuses_non_loopback_before_binding() {
    let output = Command::new(BIN)
        .args(["--bind", "192.0.2.1:0"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("only loopback binding"));
}
