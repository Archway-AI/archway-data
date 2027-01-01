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
    sync_rest_with(root, body, &[], code)
}

fn sync_rest_with(root: &Path, body: Value, extra: &[&str], code: i32) -> Value {
    let server = rest(root, body);
    let mut args = vec!["sync", "--manifest", MANIFEST, "--force"];
    args.extend_from_slice(extra);
    let result = cli(root, &args, &[], code);
    server.join().unwrap();
    let production = root
        .join("receipts")
        .join(result["run_id"].as_str().unwrap())
        .join("summary.json");
    let written = root.join(result["receipt"]["json_path"].as_str().unwrap());
    // A preview's receipt stays out of the production receipt directory.
    if extra.contains(&"--allow-truncated") {
        assert!(!production.exists() && !written.starts_with(root.join("receipts")));
    } else {
        assert_eq!(written, production);
    }
    let receipt = read(written);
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
    // A complete load promotes its generation and runs everything downstream.
    let first = sync_rest(&root, json!([{"id":1,"amount":35},{"id":2,"amount":45}]), 0);
    assert_eq!(first["status"], "ok");
    assert_eq!(first["connectors_incomplete"], 0);
    let row = &first["connectors"][0];
    assert_eq!(row["worker"]["engine_used"], "rest_source");
    assert!(row.get("warnings").is_none());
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
    // The frozen schema was judged on the staged generation: production never changed.
    assert_eq!(raw_count(&root, "sales_staging"), 2);
    let generation = ledger.raw_generation("sales").unwrap().unwrap();
    assert_eq!(generation.run_id, first["run_id"]);
    assert!(!root.join("work/duckdb/sales.resume.duckdb").exists());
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

fn parquet_sum(receipt: &Value) -> i64 {
    let manifest = read(receipt["manifest_path"].as_str().unwrap());
    let file = manifest["tables"][0]["uri"]
        .as_str()
        .unwrap()
        .strip_prefix("file://")
        .unwrap()
        .to_owned();
    let db = Connection::open_in_memory().unwrap();
    db.query_row("SELECT sum(id)::BIGINT FROM read_parquet(?)", [file], |r| {
        r.get(0)
    })
    .unwrap()
}

#[test]
fn truncated_sync_fails_closed_without_publishing_or_advancing_freshness() {
    let (_tmp, root) = init();
    let mut doc = manifest(&root, "rest_source");
    doc["connectors"][0]["publish_targets"] = json!([{"name":"archive","destination":lake(&root),"write_mode":"replace","required":true}]);
    write(root.join(MANIFEST), &doc);
    let manifests = || {
        fs::read_dir(root.join("lake/sales/_archway_manifests"))
            .unwrap()
            .count()
    };

    // Two rows fit max_records exactly: a complete sync publishes them.
    let complete = sync_rest(&root, json!([{"id":1},{"id":2}]), 0);
    let row = &complete["connectors"][0];
    assert_eq!(row["status"], "ok");
    assert!(row.get("warnings").is_none());
    let published = row["auto_publish"]["results"][0]["receipt"].clone();
    check_parquet(&published);
    let ledger = SyncLedger::open_read_only(root.join("state")).unwrap();
    let good = ledger.get_connector_state("sales").unwrap().unwrap();
    assert_eq!(good.last_sync_status.as_deref(), Some("ok"));
    assert_eq!(manifests(), 1);
    let good_raw = raw_sha256(&root);
    assert_eq!(
        ledger
            .raw_generation("sales")
            .unwrap()
            .unwrap()
            .generation_sha256,
        good_raw
    );
    // Each loopback server rewrites the spec with its own port; keep the one the
    // complete generation was synced with.
    let good_spec = fs::read(root.join("source.json")).unwrap();

    // Three rows overflow max_records: the load is partial and must not replace the lake.
    let partial = sync_rest(&root, json!([{"id":10},{"id":20},{"id":30}]), 1);
    assert_eq!(partial["status"], "incomplete");
    assert_eq!(
        (
            partial["connectors_ok"].clone(),
            partial["connectors_failed"].clone(),
            partial["connectors_incomplete"].clone()
        ),
        (json!(0), json!(0), json!(1))
    );
    let row = &partial["connectors"][0];
    assert_eq!(row["status"], "incomplete");
    assert_eq!(row["diagnostic_code"], "sync_truncated");
    assert_eq!(row["error"], "sync_truncated");
    assert_eq!(row["returncode"], 1);
    assert_eq!(row["warnings"], json!(["truncated"]));
    // No schema baseline update, transform or publish ran on partial data.
    assert!(row.get("schema_drift").is_none());
    assert!(row["transform"].is_null() && row.get("auto_publish").is_none());
    assert_eq!(manifests(), 1);
    assert_eq!(parquet_sum(&published), 3);

    let state = ledger.get_connector_state("sales").unwrap().unwrap();
    assert_eq!(state.last_sync_status.as_deref(), Some("incomplete"));
    assert_eq!(state.last_sync_ok_utc, good.last_sync_ok_utc);
    assert!(state.last_sync_ok_utc.is_some() && state.initialized);
    assert_eq!(state.consecutive_failures, 1);
    assert!(
        state.next_due_utc < good.next_due_utc,
        "failure backoff replaces the interval"
    );
    let runs = ledger.list_recent_runs(1).unwrap();
    assert_eq!(runs[0].connectors_failed, 1);
    // The partial load was staged and discarded: production still holds the exact
    // previous complete generation, and no staged copy is left behind.
    assert_eq!(raw_sha256(&root), good_raw);
    assert_eq!(raw_ids(&root), [1, 2]);
    assert_eq!(raw_dir_files(&root), ["sales.duckdb"]);

    // Healthcheck explains the degradation without waiting for the failure threshold.
    let health = cli(&root, &["healthcheck", "--manifest", MANIFEST], &[], 1);
    assert_eq!(health["status"], "degraded");
    assert_eq!(
        health["reasons"],
        json!(["sales: last sync incomplete (sync_truncated)"])
    );

    // The same capped load as an explicit preview is isolated: it reports `preview`,
    // writes only the preview directory, never publishes, and leaves production data,
    // freshness, failure counts and run history alone.
    let runs_before = ledger.list_recent_runs(10).unwrap().len();
    let preview = sync_rest_with(
        &root,
        json!([{"id":10},{"id":20},{"id":30}]),
        &["--allow-truncated"],
        0,
    );
    assert_eq!(preview["status"], "preview");
    assert_eq!(preview["connectors_preview"], 1);
    let row = &preview["connectors"][0];
    assert_eq!(row["status"], "preview");
    assert_ne!(row["status"], "ok");
    assert_eq!(row["warnings"], json!(["truncated"]));
    assert!(row.get("auto_publish").is_none() && row["transform"].is_null());
    let preview_db = root.join("work/preview/sales/sales.duckdb");
    assert_eq!(row["preview_path"], preview_db.to_str().unwrap());
    assert_eq!(db_ids(&preview_db, "source"), [10, 20]);
    assert_eq!(manifests(), 1);
    assert_eq!(parquet_sum(&published), 3);
    assert_eq!(raw_sha256(&root), good_raw);
    let after = ledger.get_connector_state("sales").unwrap().unwrap();
    assert_eq!(after.last_sync_status.as_deref(), Some("incomplete"));
    assert_eq!(after.last_sync_ok_utc, good.last_sync_ok_utc);
    assert_eq!(after.consecutive_failures, 1);
    assert_eq!(after.next_due_utc, state.next_due_utc);
    assert_eq!(ledger.list_recent_runs(10).unwrap().len(), runs_before);

    // --preview-dir chooses the preview root.
    let custom = sync_rest_with(
        &root,
        json!([{"id":10},{"id":20},{"id":30}]),
        &["--allow-truncated", "--preview-dir", "elsewhere"],
        0,
    );
    assert_eq!(custom["connectors"][0]["status"], "preview");
    assert_eq!(
        db_ids(&root.join("elsewhere/sales/sales.duckdb"), "source"),
        [10, 20]
    );

    // A standalone publish verifies the raw file against the recorded generation, and
    // that generation against the connector's current spec.
    let publish = |extra: &[&str], code: i32| {
        let mut args = vec!["publish", "--manifest", MANIFEST, "--connector", "sales"];
        args.extend_from_slice(extra);
        cli(&root, &args, &[], code)
    };
    let refused = publish(&["--publish-id", "respecced"], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    fs::write(root.join("source.json"), &good_spec).unwrap();
    assert_eq!(publish(&[], 0)["rows_exported"], 2);
    let db = Connection::open(root.join("work/duckdb/sales.duckdb")).unwrap();
    db.execute_batch("INSERT INTO source.orders (id) VALUES (99)")
        .unwrap();
    db.close().unwrap();
    let refused = publish(&["--publish-id", "tampered"], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    let forced = publish(
        &["--publish-id", "forced", "--allow-unverified-generation"],
        0,
    );
    assert_eq!(forced["rows_exported"], 3);
}

fn raw_sha256(root: &Path) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "{:x}",
        Sha256::digest(fs::read(root.join("work/duckdb/sales.duckdb")).unwrap())
    )
}

fn db_ids(path: &Path, dataset: &str) -> Vec<i64> {
    let db = Connection::open(path).unwrap();
    db.prepare(&format!("SELECT id FROM {dataset}.orders ORDER BY id"))
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap()
}

fn raw_ids(root: &Path) -> Vec<i64> {
    db_ids(&root.join("work/duckdb/sales.duckdb"), "source")
}

fn raw_dir_files(root: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(root.join("work/duckdb"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| !n.ends_with(".lock"))
        .collect();
    names.sort();
    names
}
