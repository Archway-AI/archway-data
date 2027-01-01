#![forbid(unsafe_code)]
//! Wave 6A release acceptance: after a complete 5,000-row generation, a truncated sync,
//! an interrupted sync and an `--allow-truncated` preview never change what production
//! readers see: the raw DuckDB bytes, the published Parquet target, ledger freshness and
//! a standalone `publish` all stay on the complete generation.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use archway_data_ledger::SyncLedger;
use duckdb::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MANIFEST: &str = "store-manifest.json";
const ROWS: u64 = 5_000;

fn cli(root: &Path, args: &[&str], code: i32) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .env_clear()
        .current_dir(root)
        .env("PATH", "")
        .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(
        output.status.code(),
        Some(code),
        "{args:?} {stdout} {stderr}"
    );
    serde_json::from_str(if stdout.is_empty() { &stderr } else { &stdout }).unwrap()
}

/// A paginated order list of `ROWS` orders; pages at or after `fail_page` return 500.
struct Api {
    fail_page: AtomicU64,
}

fn serve(api: &Arc<Api>) -> String {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let api = Arc::clone(api);
    thread::spawn(move || {
        for socket in listener.incoming() {
            let Ok(mut socket) = socket else { break };
            let mut lines = BufReader::new(&socket).lines();
            let Some(Ok(head)) = lines.next() else {
                continue;
            };
            while lines.next().is_some_and(|l| l.is_ok_and(|l| !l.is_empty())) {}
            let target = head.split(' ').nth(1).unwrap_or_default().to_owned();
            let query: BTreeMap<&str, u64> = target
                .split_once('?')
                .map_or("", |(_, q)| q)
                .split('&')
                .filter_map(|kv| kv.split_once('='))
                .filter_map(|(k, v)| Some((k, v.parse().ok()?)))
                .collect();
            let (page, limit) = (query["page"], query["limit"]);
            let (status, body) = if page >= api.fail_page.load(Ordering::SeqCst) {
                (500, json!({"error": "unavailable"}))
            } else {
                let first = (page - 1) * limit + 1;
                let rows: Vec<Value> = (first..=ROWS.min(first + limit - 1))
                    .map(|id| json!({"id": id, "amount": id % 97}))
                    .collect();
                (200, Value::Array(rows))
            };
            let data = body.to_string();
            let _ = write!(
                socket,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",
                data.len()
            );
        }
    });
    url
}

fn write_spec(root: &Path, url: &str, max_records: Option<u64>) {
    let mut stream = json!({
        "name": "orders", "path": "/orders", "write_disposition": "replace", "max_pages": 40,
        "pagination": {"type": "page_number", "page_param": "page", "page_size_param": "limit",
                       "page_size": 250, "start_page": 1}
    });
    if let Some(max) = max_records {
        stream["max_records"] = json!(max);
    }
    let spec = json!({"schema": "archway.rest-source/1", "name": "sales", "base_url": url,
                      "streams": [stream]});
    fs::write(root.join("source.json"), spec.to_string()).unwrap();
}

fn project(url: &str) -> (tempfile::TempDir, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    cli(&root, &["init", "--dir", "."], 0);
    write_spec(&root, url, None);
    let lake = json!({"kind": "parquet_lake",
                      "base_uri": format!("file://{}", root.join("lake").display())});
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"] = json!([{
        "name": "sales", "kind": "rest_source", "spec_path": "source.json",
        "dataset_name": "source", "database_filename": "sales.duckdb",
        "schedule": {"interval_seconds": 600},
        "publish_targets": [{"name": "archive", "destination": lake, "write_mode": "replace",
                             "required": true}]
    }]);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    (tmp, root)
}

fn raw(root: &Path) -> PathBuf {
    root.join("work/duckdb/sales.duckdb")
}

fn sha256(path: &Path) -> String {
    format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
}

fn rows(path: &Path) -> u64 {
    Connection::open(path)
        .unwrap()
        .query_row("SELECT count(*) FROM source.orders", [], |r| r.get(0))
        .unwrap()
}

fn parquet_rows(manifest_path: &str) -> u64 {
    let manifest: Value = serde_json::from_slice(&fs::read(manifest_path).unwrap()).unwrap();
    let file = manifest["tables"][0]["uri"]
        .as_str()
        .unwrap()
        .strip_prefix("file://")
        .unwrap()
        .to_owned();
    Connection::open_in_memory()
        .unwrap()
        .query_row("SELECT count(*) FROM read_parquet(?)", [file], |r| r.get(0))
        .unwrap()
}

fn manifests(root: &Path) -> usize {
    fs::read_dir(root.join("lake/sales/_archway_manifests"))
        .unwrap()
        .count()
}

fn raw_files(root: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(root.join("work/duckdb"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| !n.ends_with(".lock"))
        .collect();
    names.sort();
    names
}

fn sync(root: &Path, extra: &[&str], code: i32) -> Value {
    let mut args = vec!["sync", "--manifest", MANIFEST, "--force"];
    args.extend_from_slice(extra);
    cli(root, &args, code)
}

#[test]
fn partial_interrupted_and_preview_syncs_never_replace_the_complete_generation() {
    let api = Arc::new(Api {
        fail_page: AtomicU64::new(u64::MAX),
    });
    let url = serve(&api);
    let (_tmp, root) = project(&url);

    // Complete baseline: 5,000 rows promoted, published and recorded.
    let baseline = sync(&root, &[], 0);
    let row = &baseline["connectors"][0];
    assert_eq!(row["status"], "ok", "{row}");
    assert_eq!(row["rows_loaded"], ROWS);
    let published = row["auto_publish"]["results"][0]["receipt"]["manifest_path"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(parquet_rows(&published), ROWS);
    assert_eq!(rows(&raw(&root)), ROWS);
    let generation = sha256(&raw(&root));
    let ledger = SyncLedger::open_read_only(root.join("state")).unwrap();
    let good = ledger.get_connector_state("sales").unwrap().unwrap();
    let recorded = ledger.raw_generation("sales").unwrap().unwrap();
    assert_eq!(recorded.generation_sha256, generation);
    assert_eq!(recorded.run_id, baseline["run_id"]);

    let unchanged = |label: &str| {
        assert_eq!(
            sha256(&raw(&root)),
            generation,
            "{label}: raw bytes changed"
        );
        assert_eq!(rows(&raw(&root)), ROWS, "{label}");
        assert_eq!(manifests(&root), 1, "{label}: a publish ran");
        assert_eq!(parquet_rows(&published), ROWS, "{label}");
        assert_eq!(
            raw_files(&root),
            ["sales.duckdb"],
            "{label}: staged copy left"
        );
        let state = ledger.get_connector_state("sales").unwrap().unwrap();
        assert_eq!(state.last_sync_ok_utc, good.last_sync_ok_utc, "{label}");
        assert_eq!(
            ledger.raw_generation("sales").unwrap().unwrap(),
            recorded,
            "{label}"
        );
        state
    };

    // (a) A sync truncated at 10 rows is incomplete and discarded.
    write_spec(&root, &url, Some(10));
    let truncated = sync(&root, &[], 1);
    assert_eq!(truncated["connectors"][0]["status"], "incomplete");
    assert_eq!(
        truncated["connectors"][0]["diagnostic_code"],
        "sync_truncated"
    );
    let state = unchanged("truncated");
    assert_eq!(state.consecutive_failures, 1);

    // (a') A sync interrupted by a server error after two pages fails and is discarded.
    write_spec(&root, &url, None);
    api.fail_page.store(3, Ordering::SeqCst);
    let interrupted = sync(&root, &[], 1);
    assert_eq!(interrupted["connectors"][0]["status"], "failed");
    let state = unchanged("interrupted");
    assert_eq!(state.consecutive_failures, 2);
    api.fail_page.store(u64::MAX, Ordering::SeqCst);

    // (b) A 10-row preview writes only its isolated copy and reports `preview`.
    write_spec(&root, &url, Some(10));
    let preview = sync(&root, &["--allow-truncated"], 0);
    assert_eq!(preview["status"], "preview");
    let row = &preview["connectors"][0];
    assert_eq!(row["status"], "preview");
    assert_eq!(row["warnings"], json!(["truncated"]));
    assert!(row.get("auto_publish").is_none());
    assert_eq!(rows(&root.join("work/preview/sales/sales.duckdb")), 10);
    let after = unchanged("preview");
    assert_eq!(after.consecutive_failures, 2);
    assert_eq!(after.last_sync_status.as_deref(), Some("failed"));
    assert_eq!(after.next_due_utc, state.next_due_utc);

    // A standalone publish (to the lake, as its manifest destination) verifies and
    // exports the complete generation. It is bound to the spec that generation was
    // synced with, so the preview's capped spec is put back first.
    write_spec(&root, &url, None);
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"][0]["destination"] =
        doc["connectors"][0]["publish_targets"][0]["destination"].clone();
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    let receipt = cli(
        &root,
        &[
            "publish",
            "--manifest",
            MANIFEST,
            "--connector",
            "sales",
            "--publish-id",
            "acceptance",
        ],
        0,
    );
    assert_eq!(receipt["rows_exported"], ROWS);
    assert_eq!(
        parquet_rows(receipt["manifest_path"].as_str().unwrap()),
        ROWS
    );
}
