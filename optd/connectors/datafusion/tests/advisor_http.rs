//! Native service tests use only schema/statistics fixtures, never PostgreSQL.
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Server {
    process: Child,
    address: String,
    _temporary: tempfile::TempDir,
}
impl Server {
    fn start() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let mut process = Command::new(env!("CARGO_BIN_EXE_optd-advisor"))
            .args(["--bind", "127.0.0.1:0", "--history"])
            .env("TMPDIR", temporary.path())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut log = String::new();
        BufReader::new(process.stderr.take().unwrap())
            .read_line(&mut log)
            .unwrap();
        let address = log
            .split("http://")
            .nth(1)
            .expect("server startup succeeded")
            .split_whitespace()
            .next()
            .unwrap()
            .to_owned();
        Self {
            process,
            address,
            _temporary: temporary,
        }
    }
    fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        host: Option<&str>,
        origin: Option<&str>,
    ) -> (u16, Value) {
        self.with_headers(method, path, body, (host, origin, None))
    }
    fn auth(&self, method: &str, path: &str, body: Option<Value>, token: &str) -> (u16, Value) {
        self.with_headers(method, path, body, (None, None, Some(token)))
    }
    fn with_headers(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        context: (Option<&str>, Option<&str>, Option<&str>),
    ) -> (u16, Value) {
        let (host, origin, token) = context;
        let mut stream = TcpStream::connect(&self.address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let body = body.map(|body| body.to_string()).unwrap_or_default();
        let origin = origin
            .map(|origin| format!("Origin: {origin}\r\n"))
            .unwrap_or_default();
        let authorization = token
            .map(|token| format!("Authorization: Bearer {token}\r\n"))
            .unwrap_or_default();
        write!(stream, "{method} {path} HTTP/1.1\r\nHost: {}\r\n{origin}{authorization}Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", host.unwrap_or(&self.address), body.len()).unwrap();
        let mut bytes = String::new();
        stream.read_to_string(&mut bytes).unwrap();
        let (headers, body) = bytes.split_once("\r\n\r\n").unwrap();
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
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[test]
fn native_service_plans_without_database_execution_and_isolates_requests() {
    let server = Server::start();
    assert_eq!(
        server.request("GET", "/api/health", None, None, None).1["planning_only"],
        true
    );
    let (status, datasets) = server.request("GET", "/api/datasets", None, None, None);
    assert_eq!(status, 200);
    assert_eq!(datasets["datasets"].as_array().unwrap().len(), 2);
    let mut ids = vec![];
    for dataset in datasets["datasets"].as_array().unwrap() {
        let sql = dataset["example_sql"].as_str().unwrap();
        let (status, response) = server.request(
            "POST",
            "/api/optimize",
            Some(json!({"dataset_id":dataset["id"], "sql":sql})),
            None,
            None,
        );
        assert_eq!(status, 200, "{response}");
        assert!(response["hinted_sql"].as_str().unwrap().ends_with(sql));
        assert_eq!(response["catalog_version"], dataset["version"]);
        assert_eq!(response["history"]["begin_acknowledged"], true);
        assert!(!response.to_string().contains("Actual Rows"));
        ids.push(response["request_id"].clone());
    }
    assert_ne!(ids[0], ids[1]);
    let (status, response) = server.request(
        "POST",
        "/api/optimize",
        Some(json!({"dataset_id":"tpch-sf0.1","sql":"DELETE FROM customer"})),
        None,
        None,
    );
    assert_eq!(status, 422);
    assert_eq!(response["code"], "unsupported_statement");
    assert_eq!(response["history"]["begin_acknowledged"], true);
    assert_eq!(
        server
            .request(
                "POST",
                "/api/optimize",
                Some(json!({"dataset_id":"missing","sql":"SELECT * FROM customer"})),
                None,
                None
            )
            .0,
        404
    );
}

#[test]
fn native_service_rejects_untrusted_hosts_origins_fields_and_oversized_sql() {
    let server = Server::start();
    assert_eq!(
        server
            .request("GET", "/api/datasets", None, Some("attacker.example"), None)
            .0,
        403
    );
    assert_eq!(
        server
            .request(
                "GET",
                "/api/datasets",
                None,
                None,
                Some("https://attacker.example")
            )
            .0,
        403
    );
    assert_eq!(
        server
            .request(
                "GET",
                "/api/datasets",
                None,
                None,
                Some("http://127.0.0.1:5173")
            )
            .0,
        200
    );
    assert_eq!(server.request("POST", "/api/optimize", Some(json!({"dataset_id":"tpch-sf0.1","sql":"SELECT * FROM customer","connection_string":"postgres://not-allowed"})), None, None).0, 422);
    assert_eq!(
        server
            .request(
                "POST",
                "/api/optimize",
                Some(json!({"dataset_id":"tpch-sf0.1","sql":"x".repeat(40000)})),
                None,
                None
            )
            .0,
        413
    );
    assert_eq!(
        server
            .request(
                "POST",
                "/api/optimize",
                Some(json!({"dataset_id":"tpch-sf0.1","sql":"x".repeat(70000)})),
                None,
                None
            )
            .0,
        413
    );
}

#[test]
fn process_deadline_terminates_a_real_cpu_bound_worker() {
    let started = Instant::now();
    let output = Command::new(env!("CARGO_BIN_EXE_optd-advisor"))
        .arg("--check-worker-timeout")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let proof: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(proof["code"], "worker_timeout");
    assert_eq!(proof["child_reaped"], true);
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn unavailable_history_does_not_replace_the_planning_outcome() {
    let temporary = tempfile::tempdir().unwrap();
    let snapshot: Value =
        serde_json::from_str(include_str!("../fixtures/postgres/tpch-sf0.1-basic.json")).unwrap();
    let input = json!({"snapshot":snapshot, "sql":"SELECT c_custkey FROM customer", 
        "request_id":optd_catalog::query_history::QueryInstanceId::new(),
        "history_path":temporary.path().join("deliberately-missing.db")});
    let mut worker = Command::new(env!("CARGO_BIN_EXE_optd-advisor"))
        .arg("--worker")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    worker
        .stdin
        .take()
        .unwrap()
        .write_all(input.to_string().as_bytes())
        .unwrap();
    let output = worker.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(output["status"], 200);
    assert_eq!(
        output["body"]["original_sql"],
        "SELECT c_custkey FROM customer"
    );
    assert_eq!(output["body"]["history"]["issue"], "connection_unavailable");
    assert_eq!(output["body"]["history"]["begin_acknowledged"], false);
    assert!(!temporary.path().join("deliberately-missing.db").exists());
}

#[test]
fn imported_versions_are_atomic_private_immutable_and_distribution_aware() {
    let server = Server::start();
    let a = server.request("GET", "/api/session", None, None, None).1["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let b = server.request("GET", "/api/session", None, None, None).1["token"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(a, b);
    let mut package: Value =
        serde_json::from_str(include_str!("fixtures/synthetic-pg-export.json")).unwrap();
    assert_eq!(
        server
            .request(
                "POST",
                "/api/catalogs/import",
                Some(package.clone()),
                None,
                None
            )
            .0,
        401
    );
    let (status, imported) = server.auth("POST", "/api/catalogs/import", Some(package.clone()), &a);
    assert_eq!(status, 200, "{imported}");
    let first = imported["dataset"]["id"].as_str().unwrap();
    assert_eq!(
        server.auth("GET", "/api/datasets", None, &a).1["datasets"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        server.auth("GET", "/api/datasets", None, &b).1["datasets"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        server.request("GET", "/api/datasets", None, None, None).1["datasets"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let query = |id: &str| json!({"dataset_id":id,"sql":"SELECT x FROM t WHERE x=7"});
    assert_eq!(
        server
            .auth("POST", "/api/optimize", Some(query(first)), &b)
            .0,
        404
    );
    let (status, planned) = server.auth("POST", "/api/optimize", Some(query(first)), &a);
    assert_eq!(status, 200, "{planned}");
    assert_eq!(planned["passes"][0]["root"]["estimated_rows"], "500");
    assert_eq!(planned["catalog_version"], first);
    assert!(!planned.to_string().contains(&a));
    let mut malformed = package.clone();
    malformed["relations"][0]["columns"][0]["null_frac"] = json!(1.1);
    assert_eq!(
        server
            .auth("POST", "/api/catalogs/import", Some(malformed), &a)
            .0,
        422
    );
    assert_eq!(
        server.auth("GET", "/api/datasets", None, &a).1["datasets"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    package["relations"][0]["rows"] = json!(2000);
    let (status, second) = server.auth("POST", "/api/catalogs/import", Some(package.clone()), &a);
    assert_eq!(status, 200, "{second}");
    let second = second["dataset"]["id"].as_str().unwrap();
    assert_ne!(first, second);
    assert_eq!(
        server
            .auth("POST", "/api/optimize", Some(query(second)), &a)
            .1["passes"][0]["root"]["estimated_rows"],
        "1000"
    );
    assert_eq!(
        server
            .auth("POST", "/api/optimize", Some(query(first)), &a)
            .1["passes"][0]["root"]["estimated_rows"],
        "500"
    );
    package["relations"][0]["indexes"] = json!([{"name":"private_x_idx","method":"btree","kind":"i","valid":true,"ready":true,"live":true,"unique":false,"nulls_not_distinct":false,"pages":64,"rows":2000,"predicate":null,"expressions":null,"definition":"CREATE INDEX private_x_idx ON t(x)","keys":[{"column":"x","expression":null,"descending":false,"nulls_first":false,"opclass":"int8_ops","opclass_namespace":"pg_catalog","opclass_default":true,"collation":null,"collation_namespace":null,"collation_deterministic":null}],"includes":[]}]);
    let (status, indexed) = server.auth("POST", "/api/catalogs/import", Some(package), &a);
    assert_eq!(status, 200, "{indexed}");
    let (status, planned) = server.auth(
        "POST",
        "/api/optimize",
        Some(json!({"dataset_id":indexed["dataset"]["id"],"sql":"SELECT x FROM t WHERE x=15"})),
        &a,
    );
    assert_eq!(status, 200, "{planned}");
    assert_eq!(planned["physical"]["model"], "optd-pg-btree-v1-approximate");
    assert_eq!(planned["physical"]["tree"]["method"], "index");
    assert_eq!(planned["physical"]["tree"]["index"], "private_x_idx");
}

#[test]
fn public_binding_requires_a_separate_security_configuration() {
    let output = Command::new(env!("CARGO_BIN_EXE_optd-advisor"))
        .args(["--bind", "0.0.0.0:7432"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("only loopback binding"));
}
