#![forbid(unsafe_code)]
//! Wave 6A round 2: standalone publishing fails closed without complete-sync provenance,
//! previews never write production state, and a crashed fan-out resumes from its durable
//! checkpoint instead of starting over.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use duckdb::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MANIFEST: &str = "store-manifest.json";

fn command(root: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_archway-data"));
    cmd.env_clear()
        .current_dir(root)
        .env("PATH", "")
        .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
        .args(args);
    cmd
}

fn cli(root: &Path, args: &[&str], code: i32) -> Value {
    let output = command(root, args).output().unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(
        output.status.code(),
        Some(code),
        "{args:?} {stdout} {stderr}"
    );
    serde_json::from_str(if stdout.is_empty() { &stderr } else { &stdout }).unwrap()
}

/// Parents `1..=parents`, one child each. Child requests for ids at or above `hang_from`
/// block until it is raised; at or above `fail_from` they return 500.
struct Api {
    parents: u64,
    hang_from: AtomicU64,
    fail_from: AtomicU64,
    children_seen: Mutex<Vec<u64>>,
}

impl Api {
    fn new(parents: u64) -> Arc<Self> {
        Arc::new(Self {
            parents,
            hang_from: AtomicU64::new(u64::MAX),
            fail_from: AtomicU64::new(u64::MAX),
            children_seen: Mutex::new(Vec::new()),
        })
    }

    fn respond(&self, path: &str, query: &BTreeMap<&str, u64>) -> (u16, Value) {
        if path == "/parents" {
            let (page, limit) = (query["page"], query["limit"]);
            let first = (page - 1) * limit + 1;
            let rows: Vec<Value> = (first..=self.parents.min(first + limit - 1))
                .map(|id| json!({"id": id, "amount": id % 97}))
                .collect();
            return (200, json!({ "parents": rows }));
        }
        let id: u64 = path
            .strip_prefix("/parents/")
            .and_then(|p| p.strip_suffix("/children"))
            .unwrap()
            .parse()
            .unwrap();
        self.children_seen.lock().unwrap().push(id);
        while id >= self.hang_from.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(10));
        }
        if id >= self.fail_from.load(Ordering::SeqCst) {
            return (500, json!({"error": "unavailable"}));
        }
        (
            200,
            json!({ "children": [{"id": id * 10 + 1, "qty": id % 7}] }),
        )
    }

    fn serve(self: &Arc<Self>) -> String {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let api = Arc::clone(self);
        thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { break };
                let mut lines = BufReader::new(&socket).lines();
                let Some(Ok(head)) = lines.next() else {
                    continue;
                };
                while lines.next().is_some_and(|l| l.is_ok_and(|l| !l.is_empty())) {}
                let target = head.split(' ').nth(1).unwrap_or_default().to_owned();
                let (path, raw) = target.split_once('?').unwrap_or((&target, ""));
                let query: BTreeMap<&str, u64> = raw
                    .split('&')
                    .filter_map(|kv| kv.split_once('='))
                    .filter_map(|(k, v)| Some((k, v.parse().ok()?)))
                    .collect();
                let (status, body) = api.respond(path, &query);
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

    fn take_children(&self) -> Vec<u64> {
        std::mem::take(&mut self.children_seen.lock().unwrap())
    }
}

fn write_spec(root: &Path, url: &str) {
    let spec = json!({
        "schema": "archway.rest-source/2", "name": "sales", "base_url": url,
        "streams": [
            {"name": "parents", "path": "/parents", "records_path": "parents",
             "primary_key": ["id"], "write_disposition": "merge", "max_pages": 100,
             "pagination": {"type": "page_number", "page_param": "page",
                            "page_size_param": "limit", "page_size": 100, "start_page": 1}},
            {"name": "children", "path": "/parents/{parent_id}/children",
             "records_path": "children", "primary_key": ["id"], "write_disposition": "merge",
             "parent_stream": {"stream": "parents", "parent_key": "id",
                               "placeholder": "parent_id", "inject_field": "parent_id"}}
        ]
    });
    fs::write(root.join("source.json"), spec.to_string()).unwrap();
}

fn project(url: &str, raw_subdir: &str) -> (tempfile::TempDir, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    cli(&root, &["init", "--dir", "."], 0);
    write_spec(&root, url);
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"] = json!([{
        "name": "sales", "kind": "rest_source", "spec_path": "source.json",
        "dataset_name": "source", "database_filename": "sales.duckdb",
        "schedule": {"interval_seconds": 600},
        "destination": {"kind": "duckdb", "raw_subdir": raw_subdir}
    }]);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    (tmp, root)
}

fn set_destination(root: &Path, destination: Value) {
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"][0]["destination"] = destination;
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
}

fn lake(root: &Path) -> Value {
    json!({"kind": "parquet_lake", "base_uri": format!("file://{}", root.join("lake").display())})
}

fn sha256(path: &Path) -> String {
    format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
}

fn count(path: &Path, table: &str) -> u64 {
    Connection::open(path)
        .unwrap()
        .query_row(&format!("SELECT count(*) FROM source.{table}"), [], |r| {
            r.get(0)
        })
        .unwrap()
}

fn ledger_path(root: &Path) -> PathBuf {
    root.join("state")
        .join(archway_data_ledger::LEDGER_FILENAME)
}

fn sync_runs(root: &Path) -> i64 {
    if !ledger_path(root).exists() {
        return 0;
    }
    rusqlite::Connection::open_with_flags(
        ledger_path(root),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
    .query_row("SELECT count(*) FROM sync_runs", [], |r| r.get(0))
    .unwrap()
}

fn publish(root: &Path, extra: &[&str], code: i32) -> Value {
    let mut args = vec!["publish", "--manifest", MANIFEST, "--connector", "sales"];
    args.extend_from_slice(extra);
    cli(root, &args, code)
}

fn hand_crafted(path: &Path) {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path.parent().unwrap())
        .unwrap();
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE SCHEMA source; CREATE TABLE source.parents AS SELECT 1 AS id, 5 AS amount",
    )
    .unwrap();
    drop(conn);
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

#[test]
fn standalone_publish_requires_a_verified_complete_sync_for_every_source_path() {
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    let raw = root.join("work/duckdb/sales.duckdb");
    hand_crafted(&raw);
    set_destination(&root, lake(&root));

    // No ledger at all: fails closed.
    for suffix in ["", "-wal", "-shm"] {
        let _ = fs::remove_file(format!("{}{suffix}", ledger_path(&root).display()));
    }
    let refused = publish(&root, &[], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    // A ledger without a recorded generation (a database no sync produced): refused.
    fs::create_dir_all(root.join("state")).unwrap();
    archway_data_ledger::SyncLedger::open(root.join("state")).unwrap();
    let refused = publish(&root, &[], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    assert!(
        refused["error"]
            .as_str()
            .unwrap()
            .contains("no complete-sync generation")
    );
    // The explicit opt-out still publishes it.
    let forced = publish(&root, &["--allow-unverified-generation"], 0);
    assert_eq!(forced["rows_exported"], 1);

    // A complete sync establishes a verified generation.
    fs::remove_file(&raw).unwrap();
    set_destination(&root, json!({"kind": "duckdb"}));
    let synced = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    set_destination(&root, lake(&root));
    let ok = publish(&root, &[], 0);
    assert_eq!(ok["rows_exported"], 60);
    let ledger = archway_data_ledger::SyncLedger::open_read_only(root.join("state")).unwrap();
    let generation = ledger.raw_generation("sales").unwrap().unwrap();
    assert!(generation.complete_sync_verified);
    assert_eq!(generation.generation_sha256, sha256(&raw));

    // An explicit --source-db is verified by digest too: an identical copy publishes,
    // a different database is refused.
    let copy = root.join("copy.duckdb");
    fs::copy(&raw, &copy).unwrap();
    let copy_arg = copy.to_string_lossy().into_owned();
    publish(&root, &["--source-db", &copy_arg], 0);
    let other = root.join("other/sales.duckdb");
    hand_crafted(&other);
    let other_arg = other.to_string_lossy().into_owned();
    let refused = publish(&root, &["--source-db", &other_arg], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");

    // Uncheckpointed writes (a WAL sidecar) are never vouched for.
    let wal = root.join("work/duckdb/sales.duckdb.wal");
    fs::write(&wal, b"pending").unwrap();
    let refused = publish(&root, &[], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    fs::remove_file(&wal).unwrap();
    publish(&root, &[], 0);
}

#[test]
fn a_preview_onto_the_production_directory_is_refused_before_touching_it() {
    let api = Api::new(20);
    let url = api.serve();
    // raw_subdir "sales" puts production at work/sales/sales.duckdb, exactly where a
    // --preview-dir of `work` would put connector `sales`'s preview.
    let (_tmp, root) = project(&url, "sales");
    let prod = root.join("work/sales/sales.duckdb");
    let synced = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    let before = sha256(&prod);
    let runs = sync_runs(&root);
    let work = root.join("work").to_string_lossy().into_owned();
    api.take_children();
    let refused = cli(
        &root,
        &[
            "sync",
            "--manifest",
            MANIFEST,
            "--force",
            "--allow-truncated",
            "--preview-dir",
            &work,
        ],
        1,
    );
    let row = &refused["connectors"][0];
    assert_eq!(row["status"], "failed", "{refused}");
    assert!(
        row["error"].as_str().unwrap().contains("preview directory"),
        "{row}"
    );
    assert_eq!(sha256(&prod), before);
    assert_eq!(count(&prod, "children"), 20);
    assert!(api.take_children().is_empty(), "nothing was extracted");
    // A failed preview is not production run history and dispatches no alert.
    assert_eq!(sync_runs(&root), runs);
    assert!(refused.get("alert").is_none());
}

#[test]
fn previews_write_receipts_under_the_preview_root_and_no_run_history() {
    let api = Api::new(20);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    let runs = sync_runs(&root);
    let receipts = |root: &Path| fs::read_dir(root.join("receipts")).map_or(0, |d| d.count());
    let production_receipts = receipts(&root);
    let preview = cli(
        &root,
        &[
            "sync",
            "--manifest",
            MANIFEST,
            "--force",
            "--allow-truncated",
        ],
        0,
    );
    assert_eq!(preview["status"], "preview", "{preview}");
    let receipt = preview["receipt"]["json_path"].as_str().unwrap();
    assert!(
        Path::new(receipt).starts_with(root.join("work/preview/receipts")),
        "{receipt}"
    );
    assert_eq!(sync_runs(&root), runs);
    assert_eq!(receipts(&root), production_receipts);

    // A failing preview: still no run history, no alert, no production receipt.
    api.fail_from.store(5, Ordering::SeqCst);
    let failed = cli(
        &root,
        &[
            "sync",
            "--manifest",
            MANIFEST,
            "--force",
            "--allow-truncated",
        ],
        1,
    );
    assert_eq!(failed["connectors"][0]["status"], "failed");
    assert!(failed.get("alert").is_none());
    assert_eq!(sync_runs(&root), runs);
    assert_eq!(receipts(&root), production_receipts);
}

#[test]
fn a_killed_fan_out_resumes_from_its_durable_checkpoint() {
    const PARENTS: u64 = 600;
    let api = Api::new(PARENTS);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    // The process is killed (SIGKILL) while parent 401's children are in flight.
    api.hang_from.store(401, Ordering::SeqCst);
    let mut child = command(&root, &["sync", "--manifest", MANIFEST, "--force"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    while !api.children_seen.lock().unwrap().contains(&401) {
        assert!(
            Instant::now() < deadline,
            "the fan-out never reached parent 401"
        );
        thread::sleep(Duration::from_millis(20));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    api.hang_from.store(u64::MAX, Ordering::SeqCst);
    let dir = root.join("work/duckdb");
    assert!(dir.join("sales.resume.duckdb").is_file());
    assert!(dir.join("sales.resume.json").is_file());
    assert!(!dir.join("sales.duckdb").exists(), "nothing was promoted");
    let first_run = api.take_children();

    // The next sync keeps the checkpoint (it is not an orphan) and visits only the
    // parents the killed run never committed.
    let resumed = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(resumed["connectors"][0]["status"], "ok", "{resumed}");
    let second_run = api.take_children();
    assert!(
        (second_run.len() as u64) < PARENTS,
        "resumed run refetched {} of {PARENTS} parents (first run reached {})",
        second_run.len(),
        first_run.len()
    );
    let prod = dir.join("sales.duckdb");
    assert_eq!(count(&prod, "parents"), PARENTS);
    assert_eq!(count(&prod, "children"), PARENTS);
    assert!(!dir.join("sales.resume.duckdb").exists());
    assert!(!dir.join("sales.resume.json").exists());
}
