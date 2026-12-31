#![forbid(unsafe_code)]

#[path = "../../archway-data-sql-source/tests/common/postgres_peer.rs"]
mod postgres_peer;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;

use archway_data_ledger::SyncLedger;
use duckdb::Connection;
use serde_json::{Value, json};
use tempfile::TempDir;

const MANIFEST: &str = "store-manifest.json";
const MARKER: &str = "synthetic-credential-marker";

fn cli(root: &Path, args: &[&str], env: &[(&str, &str)], code: i32) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .env_clear()
        .current_dir(root)
        .env("PATH", "")
        .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
        .envs(env.iter().copied())
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    for marker in [MARKER, postgres_peer::MARKER, "fixture%2Bmarker"] {
        assert!(!stdout.contains(marker) && !stderr.contains(marker));
    }
    assert_eq!(
        output.status.code(),
        Some(code),
        "{args:?} {stdout} {stderr}"
    );
    serde_json::from_str(if stdout.is_empty() { &stderr } else { &stdout }).unwrap()
}

fn read(path: impl AsRef<Path>) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn write(path: impl AsRef<Path>, value: &Value) {
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
}

fn init() -> (TempDir, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    cli(&root, &["init", "--dir", "."], &[], 0);
    (tmp, root)
}

#[test]
fn studio_generates_a_valid_project_and_replays_hubspot_offline() {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let report = cli(
        &root,
        &[
            "init",
            "--dir",
            ".",
            "--merchant-id",
            "studio",
            "--pack",
            "github",
            "--pack",
            "linear",
        ],
        &[],
        0,
    );
    assert!(report["manifest_path"].is_string());
    let valid = cli(&root, &["validate", "--manifest", MANIFEST], &[], 0);
    assert_eq!(valid["connectors"], 2);
    assert_eq!(valid["merchant_id"], "studio");
    let source = cli(
        &root,
        &[
            "new-source",
            "sales",
            "--output-dir",
            ".",
            "--template",
            "hubspot",
        ],
        &[],
        0,
    );
    assert_eq!(source["manifest_snippet"]["kind"], "rest_source");
    let dest = cli(
        &root,
        &["new-destination", "warehouse", "--output-dir", "."],
        &[],
        0,
    );
    assert_eq!(dest["manifest_snippet"]["destination"]["kind"], "warehouse");
    assert!(root.join("warehouse/destination.config.json").is_file());
    let replay = [
        "test-connector",
        "--spec",
        "sales/source.rest.json",
        "--fixtures",
        "sales/fixtures",
    ];
    // Exercise a symlinked system temp directory like macOS /var.
    let private_var = root.join("private-var");
    let var = root.join("var");
    fs::create_dir(&private_var).unwrap();
    std::os::unix::fs::symlink(&private_var, &var).unwrap();
    let env = [("TMPDIR", var.to_str().unwrap())];
    let result = cli(&root, &replay, &env, 0);
    assert_eq!(result["passed"], true);
    assert!(result["second_sync"]["rows_loaded"].as_u64().unwrap() > 0);
    fs::write(root.join("sales/fixtures/page1.json"), "invalid").unwrap();
    assert_eq!(cli(&root, &replay, &env, 1)["passed"], false);
}

#[test]
fn doctor_distinguishes_missing_secrets_and_invalid_input() {
    let (_tmp, root) = init();
    let args = ["doctor", "--manifest", MANIFEST];
    assert_eq!(cli(&root, &args, &[], 1)["status"], "fail");
    let healthy = cli(&root, &args, &[("HUBSPOT_ACCESS_TOKEN", MARKER)], 0);
    assert_eq!(healthy["summary"]["fail"], 0);
    write(root.join(MANIFEST), &json!({}));
    assert_eq!(cli(&root, &args, &[], 2)["status"], "error");
}

fn manifest(root: &Path, kind: &str) -> Value {
    let mut doc = read(root.join(MANIFEST));
    doc["connectors"] = json!([{
        "name":"sales","kind":kind,"spec_path":"source.json",
        "dataset_name":"source","database_filename":"sales.duckdb",
        "schedule":{"interval_seconds":600}, "schema_drift_policy":"freeze"
    }]);
    doc
}

fn rest(root: &Path, body: Value) -> thread::JoinHandle<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    write(
        root.join("source.json"),
        &json!({
            "schema":"archway.rest-source/1","name":"sales",
            "base_url":format!("http://{}", listener.local_addr().unwrap()),
            "streams":[{"name":"orders","path":"/orders","write_disposition":"replace","max_records":2}]
        }),
    );
    thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = BufReader::new(&socket).lines();
        assert!(request.next().unwrap().unwrap().starts_with("GET /orders "));
        while !request.next().unwrap().unwrap().is_empty() {}
        let data = body.to_string();
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}", data.len()).unwrap();
    })
}

fn sync_rest(root: &Path, body: Value, code: i32) -> Value {
    let server = rest(root, body);
    let result = cli(
        root,
        &["sync", "--manifest", MANIFEST, "--force"],
        &[],
        code,
    );
    server.join().unwrap();
    let receipt = read(
        root.join("receipts")
            .join(result["run_id"].as_str().unwrap())
            .join("summary.json"),
    );
    assert_eq!(receipt["connectors"], result["connectors"]);
    result
}

fn lake(root: &Path) -> Value {
    json!({"kind":"parquet_lake","base_uri":format!("file://{}",root.join("lake").display())})
}

fn check_parquet(receipt: &Value) {
    assert_eq!(receipt["tables_published"], json!(["orders"]));
    assert_eq!(receipt["rows_exported"], 2);
    let manifest = read(receipt["manifest_path"].as_str().unwrap());
    let file = manifest["tables"][0]["uri"]
        .as_str()
        .unwrap()
        .strip_prefix("file://")
        .unwrap();
    let db = Connection::open_in_memory().unwrap();
    assert_eq!(
        db.query_row("SELECT sum(id)::BIGINT FROM read_parquet(?)", [file], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        3
    );
}

fn raw_count(root: &Path, dataset: &str) -> i64 {
    let db = Connection::open(root.join("work/duckdb/sales.duckdb")).unwrap();
    db.query_row(&format!("SELECT count(*) FROM {dataset}.orders"), [], |r| {
        r.get(0)
    })
    .unwrap()
}

#[test]
fn rest_records_telemetry_and_freezes_before_downstream_work() {
    let (_tmp, root) = init();
    let mut doc = manifest(&root, "rest_source");
    doc["connectors"][0]["dataset_name"] = json!("sales_staging");
    doc["connectors"][0]["publish_targets"] = json!([{"name":"archive","destination":lake(&root),"write_mode":"replace","required":true}]);
    write(root.join(MANIFEST), &doc);
    let first = sync_rest(
        &root,
        json!([{"id":1,"amount":35},{"id":2,"amount":45},{"id":3}]),
        0,
    );
    let row = &first["connectors"][0];
    assert_eq!(row["worker"]["engine_used"], "rest_source");
    assert_eq!(row["warnings"], json!(["truncated"]));
    assert_eq!(row["schema_drift"]["status"], "clean");
    assert_eq!(raw_count(&root, "sales_staging"), 2);
    let ledger = SyncLedger::open_read_only(root.join("state")).unwrap();
    let first_state = ledger.get_connector_state("sales").unwrap().unwrap();
    assert_eq!(first_state.last_rows_loaded, Some(2));
    let telemetry = ledger.latest_telemetry("sales").unwrap().unwrap();
    assert_eq!(telemetry.run_id, first["run_id"]);
    assert_eq!((telemetry.rows_loaded, telemetry.total_rows), (2, 2));
    assert_eq!(telemetry.worker_reused, None);
    assert_eq!(row["auto_publish"]["run_id"], first["run_id"]);
    check_parquet(&row["auto_publish"]["results"][0]["receipt"]);

    let second = sync_rest(&root, json!([{"id":1,"amount":"changed"}]), 1);
    let failed = &second["connectors"][0];
    assert_eq!(failed["error"], "schema_drift_frozen");
    assert_eq!(failed["schema_drift"]["type_changed_columns"], 1);
    assert!(failed["transform"].is_null() && failed.get("auto_publish").is_none());
    assert_eq!(
        fs::read_dir(root.join("lake/sales/_archway_manifests"))
            .unwrap()
            .count(),
        1
    );
    let state = ledger.get_connector_state("sales").unwrap().unwrap();
    assert_eq!(state.last_sync_status.as_deref(), Some("failed"));
    assert_eq!(state.last_sync_ok_utc, first_state.last_sync_ok_utc);
    assert_eq!(state.last_rows_loaded, Some(1));
    assert_eq!(
        ledger
            .latest_telemetry("sales")
            .unwrap()
            .unwrap()
            .rows_loaded,
        0
    );
    assert_eq!(raw_count(&root, "sales_staging"), 1);
}

#[test]
fn required_targets_fail_the_run_optional_targets_allow_manual_republish() {
    let (_tmp, root) = init();
    let mut doc = manifest(&root, "rest_api");
    doc["connectors"][0]["publish_targets"] = json!([{"name":"unavailable","destination":lake(&root),"tables":["missing"],"write_mode":"append"}]);
    for (required, code) in [(false, 0), (true, 1)] {
        doc["connectors"][0]["publish_targets"][0]["required"] = json!(required);
        write(root.join(MANIFEST), &doc);
        let result = sync_rest(&root, json!([{"id":1},{"id":2}]), code);
        let report = &result["connectors"][0]["auto_publish"];
        assert_eq!(report["targets_failed"], 1);
        assert_eq!(report["all_required_ok"], !required);
        assert_eq!(raw_count(&root, "source"), 2);
    }
    doc["connectors"][0]["destination"] = lake(&root);
    write(root.join(MANIFEST), &doc);
    let receipt = cli(
        &root,
        &[
            "publish",
            "--manifest",
            MANIFEST,
            "--connector",
            "sales",
            "--publish-id",
            "manual",
        ],
        &[],
        0,
    );
    check_parquet(&receipt);
}

#[test]
fn postgres_connect_and_copy_use_the_guarded_native_path() {
    let (_tmp, root) = init();
    let doc = manifest(&root, "sql_source");
    write(root.join(MANIFEST), &doc);
    write(root.join("source.json"), &json!(postgres_peer::spec()));
    cli(&root, &["validate", "--manifest", MANIFEST], &[], 0);
    for (command, writable, code) in [("connect", false, 0), ("sync", true, 1), ("sync", false, 0)]
    {
        let (env, peer) = postgres_peer::server(postgres_peer::Peer {
            rows: 5,
            writable,
            ..Default::default()
        });
        let args = if command == "connect" {
            vec![
                command,
                "--manifest",
                MANIFEST,
                "--live-probe",
                "--require-readonly",
            ]
        } else {
            vec![command, "--manifest", MANIFEST, "--force"]
        };
        let out = cli(
            &root,
            &args,
            &[("SOURCE_PG_DSN", &env["SOURCE_PG_DSN"])],
            code,
        );
        let row = &out["connectors"][0];
        if command == "connect" {
            assert_eq!(row["probe"]["readonly_proven"], true);
        } else if writable {
            assert!(row["error"].as_str().unwrap().contains("read-only"));
        } else {
            assert_eq!(row["rows_extracted"], 5);
            assert_eq!(raw_count(&root, "source"), 5);
            let ledger = SyncLedger::open_read_only(root.join("state")).unwrap();
            let state = ledger.get_connector_state("sales").unwrap().unwrap();
            assert_eq!(state.last_rows_loaded, Some(5));
            assert_eq!(state.last_worker_wall_ms, row["worker"]["wall_ms"].as_i64());
        }
        peer.join().unwrap();
    }
}
