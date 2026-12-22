//! Exercise the installed protocol on an ephemeral loopback port without PostgreSQL.
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    process::{Child, Command, Stdio},
    time::Duration,
};

use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_optd-advisor");

struct Server {
    process: Child,
    address: String,
}

impl Server {
    fn start(history: bool) -> Self {
        Self::with_catalog(history, None)
    }

    fn with_catalog(history: bool, catalog: Option<&std::path::Path>) -> Self {
        let mut command = Command::new(BIN);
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
        let mut stream = TcpStream::connect(&self.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let method = if body.is_some() { "POST" } else { "GET" };
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        write!(stream, "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{headers}Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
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
    let hints = response["hints"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h.as_str().unwrap())
        .collect::<Vec<_>>();
    assert!(hints.contains(&"IndexScan(\"b\" \"T_x\")"), "{hints:?}");
    assert!(hints.contains(&"SeqScan(\"a\")"));
    assert_eq!(
        response["hinted_sql"],
        format!("/*+ {} */\n{sql}", hints.join(" "))
    );
    let sorted = "SELECT a.x FROM t a JOIN t b ON a.x = b.x ORDER BY a.x";
    let (status, skipped) = server.post(json!({"dataset_id":"private","sql":sorted}));
    assert_eq!(status, 200, "{skipped}");
    assert_eq!(skipped["physical"]["status"], "unsupported");
    assert!(skipped["physical"].get("plan").is_none());
    assert_eq!(skipped["hints"].as_array().unwrap().len(), 1);
    assert!(
        skipped["hints"][0]
            .as_str()
            .unwrap()
            .starts_with("Leading((")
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
fn refuses_non_loopback_before_binding() {
    let output = Command::new(BIN)
        .args(["--bind", "192.0.2.1:0"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("only loopback binding"));
}
