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

// ---------------------------------------------------------------------------------------
// Wave 6A round 3.

fn edit_manifest(root: &Path, edit: impl FnOnce(&mut Value)) {
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    edit(&mut doc);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
}

fn snapshots_left(root: &Path) -> usize {
    fs::read_dir(root.join("work/.publish-snapshots")).map_or(0, |d| d.count())
}

#[test]
fn a_rest_source_never_publishes_its_analytics_path_without_provenance() {
    use std::os::unix::fs::PermissionsExt;
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    let synced = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    // A transform whose analytics database sits next to the raw one, in the same
    // directory: a hand-crafted database there is not a verified generation.
    fs::create_dir_all(root.join("dbt_repo")).unwrap();
    let python = root.join("dbt-python");
    fs::write(&python, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&python, fs::Permissions::from_mode(0o755)).unwrap();
    edit_manifest(&root, |doc| {
        doc["dbt_packages_repo"] = json!(root.join("dbt_repo"));
        doc["dbt_python"] = json!(python);
        doc["connectors"][0]["transform"] =
            json!({"dbt_package": "sales", "analytics_database_filename": "analytics.duckdb"});
        doc["destination"] =
            json!({"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "duckdb"});
    });
    let spoof = root.join("work/duckdb/analytics.duckdb");
    let conn = Connection::open(&spoof).unwrap();
    conn.execute_batch("CREATE TABLE marts AS SELECT 1 AS id")
        .unwrap();
    drop(conn);
    set_destination(&root, lake(&root));
    let refused = publish(&root, &[], 1);
    assert_eq!(
        refused["diagnostic_code"], "unverified_raw_generation",
        "{refused}"
    );
    let spoof_arg = spoof.to_string_lossy().into_owned();
    let refused = publish(&root, &["--source-db", &spoof_arg], 1);
    assert_eq!(
        refused["diagnostic_code"], "unverified_raw_generation",
        "{refused}"
    );
    // The explicit opt-out still publishes it.
    let forced = publish(
        &root,
        &["--source-db", &spoof_arg, "--allow-unverified-generation"],
        0,
    );
    assert_eq!(forced["rows_exported"], 1);
    // The verified raw database itself still publishes.
    let raw = root
        .join("work/duckdb/sales.duckdb")
        .to_string_lossy()
        .into_owned();
    publish(&root, &["--source-db", &raw], 0);
}

#[test]
fn publish_refuses_a_generation_synced_for_another_account_or_spec() {
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    set_destination(&root, lake(&root));
    publish(&root, &[], 0);

    // Same bytes, but the connector now names another account.
    edit_manifest(&root, |doc| {
        doc["connectors"][0]["account_id"] = json!("other-shop")
    });
    let refused = publish(&root, &[], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    assert!(
        refused["error"].as_str().unwrap().contains("account_id"),
        "{refused}"
    );
    edit_manifest(&root, |doc| {
        doc["connectors"][0]["account_id"] = json!("sales")
    });
    publish(&root, &[], 0);

    // Same bytes, but the source spec changed since the sync.
    let spec = fs::read(root.join("source.json")).unwrap();
    let mut edited = spec.clone();
    edited.push(b'\n');
    fs::write(root.join("source.json"), &edited).unwrap();
    let refused = publish(&root, &[], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    assert!(
        refused["error"].as_str().unwrap().contains("source spec"),
        "{refused}"
    );
    fs::write(root.join("source.json"), &spec).unwrap();
    publish(&root, &[], 0);
    assert_eq!(snapshots_left(&root), 0);
}

#[test]
fn an_explicit_copy_without_a_lock_sidecar_publishes_only_its_verified_snapshot() {
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    set_destination(&root, lake(&root));
    let raw = root.join("work/duckdb/sales.duckdb");
    let copy = root.join("elsewhere/sales.duckdb");
    fs::create_dir_all(copy.parent().unwrap()).unwrap();
    fs::copy(&raw, &copy).unwrap();
    let sidecar = root.join("elsewhere/sales.duckdb.archway-data-runtime.lock");
    assert!(!sidecar.exists());
    let copy_arg = copy.to_string_lossy().into_owned();

    // No sidecar, so no OS lock can be held on the copy: the digest of the private
    // snapshot is what vouches for it, and the destination reads only that snapshot.
    let ok = publish(&root, &["--source-db", &copy_arg], 0);
    assert_eq!(ok["rows_exported"], 60);
    assert!(!sidecar.exists(), "publish never creates a lock sidecar");
    assert_eq!(snapshots_left(&root), 0, "the snapshot is removed");
    let text = ok.to_string();
    assert!(!text.contains(".publish-snapshots"), "{text}");

    // Uncheckpointed writes beside the copy are refused, and so are different bytes.
    let wal = root.join("elsewhere/sales.duckdb.wal");
    fs::write(&wal, b"pending").unwrap();
    let refused = publish(&root, &["--source-db", &copy_arg], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    fs::remove_file(&wal).unwrap();
    let conn = Connection::open(&copy).unwrap();
    conn.execute_batch("INSERT INTO source.parents (id) VALUES (999999)")
        .unwrap();
    drop(conn);
    let _ = fs::remove_file(&wal);
    let refused = publish(&root, &["--source-db", &copy_arg], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    assert_eq!(snapshots_left(&root), 0);
}

/// Commit `id` into `source.parents` of `path` without ever checkpointing it: the row
/// lives only in the WAL.
fn commit_to_wal_only(path: &Path, id: i64) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA disable_checkpoint_on_shutdown; SET checkpoint_threshold = '1GB';")
        .unwrap();
    conn.execute("INSERT INTO source.parents (id) VALUES (?)", [id])
        .unwrap();
    drop(conn);
}

#[test]
fn production_wal_frames_survive_failed_syncs_and_reach_the_next_promotion() {
    let api = Api::new(20);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    let prod = root.join("work/duckdb/sales.duckdb");
    let wal = root.join("work/duckdb/sales.duckdb.wal");
    commit_to_wal_only(&prod, 999_999);
    assert!(
        fs::metadata(&wal).unwrap().len() > 0,
        "the row must live in the WAL"
    );
    let (db_bytes, wal_bytes) = (fs::read(&prod).unwrap(), fs::read(&wal).unwrap());

    // Two failing syncs (each sweeps orphans under the write lock) never touch
    // production or its WAL, and leave no set-aside WAL behind.
    api.fail_from.store(5, Ordering::SeqCst);
    for _ in 0..2 {
        let failed = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 1);
        assert_eq!(failed["connectors"][0]["status"], "failed", "{failed}");
        assert_eq!(fs::read(&prod).unwrap(), db_bytes);
        assert_eq!(fs::read(&wal).unwrap(), wal_bytes);
    }
    let names: Vec<String> = fs::read_dir(root.join("work/duckdb"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(!names.iter().any(|n| n.contains("retired")), "{names:?}");

    // The next successful sync promotes a generation that still carries the WAL-only
    // row; production's WAL was checkpointed first, so no stale WAL is left behind.
    api.fail_from.store(u64::MAX, Ordering::SeqCst);
    let ok = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(ok["connectors"][0]["status"], "ok", "{ok}");
    assert!(!wal.exists() || fs::metadata(&wal).unwrap().len() == 0);
    let conn = Connection::open(&prod).unwrap();
    let kept: i64 = conn
        .query_row(
            "SELECT count(*) FROM source.parents WHERE id = 999999",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(kept, 1);
    drop(conn);
}

#[test]
fn a_preview_dir_whose_receipts_land_in_the_production_receipt_dir_is_refused() {
    let api = Api::new(20);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    let receipts = |root: &Path| fs::read_dir(root.join("receipts")).map_or(0, |d| d.count());
    let before = receipts(&root);
    api.take_children();
    // `<project>/receipts` is the manifest's receipt_dir: previews must not write there.
    let project_root = root.to_string_lossy().into_owned();
    for preview_dir in [project_root.clone(), format!("{project_root}/work/../.")] {
        let refused = cli(
            &root,
            &[
                "sync",
                "--manifest",
                MANIFEST,
                "--force",
                "--allow-truncated",
                "--preview-dir",
                &preview_dir,
            ],
            2,
        );
        assert!(
            refused["error"].as_str().unwrap().contains("receipt_dir"),
            "{refused}"
        );
        assert_eq!(receipts(&root), before, "a receipt was written");
        assert!(!root.join("sales").exists(), "the preview started");
        assert!(api.take_children().is_empty(), "nothing was extracted");
    }
}

// ---------------------------------------------------------------------------------------
// Wave 6A round 4.

fn raw_generation(root: &Path) -> archway_data_ledger::RawGeneration {
    archway_data_ledger::SyncLedger::open_read_only(root.join("state"))
        .unwrap()
        .raw_generation("sales")
        .unwrap()
        .unwrap()
}

/// Start a sync that blocks on parent `hang_from`'s children; returns once it got there.
fn hung_sync(root: &Path, api: &Arc<Api>, hang_from: u64) -> std::process::Child {
    api.take_children();
    api.hang_from.store(hang_from, Ordering::SeqCst);
    let child = command(root, &["sync", "--manifest", MANIFEST, "--force"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    while !api.children_seen.lock().unwrap().contains(&hang_from) {
        assert!(
            Instant::now() < deadline,
            "the fan-out never reached parent {hang_from}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    child
}

#[test]
fn a_mid_run_spec_edit_never_changes_the_recorded_spec_digest() {
    let api = Api::new(40);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    let spec_path = root.join("source.json");
    // The executed spec maps both streams to warehouse compatibility views of a
    // registered ERD pack provider, and the connector automatically publishes to an
    // opted-in (offline) PostgreSQL target.
    let spec = compat_spec(&spec_path, "charge");
    fs::write(&spec_path, spec.to_string()).unwrap();
    edit_manifest(&root, |doc| {
        doc["connectors"][0]["provider"] = json!(COMPAT_PROVIDER);
        doc["connectors"][0]["publish_targets"] = json!([{
            "name": "views", "write_mode": "replace", "required": false, "live": false,
            "apply_compat_views": true,
            "destination": {"kind": "postgres", "dsn_env": "W6A_PG_DSN", "schema_prefix": "raw"}
        }]);
    });
    let executed = fs::read(&spec_path).unwrap();
    // What the target compiles from that snapshot: a non-empty plan, not `None`.
    assert_eq!(compat_view_count(&executed), 2);
    api.take_children();
    api.hang_from.store(20, Ordering::SeqCst);
    let child = command(&root, &["sync", "--manifest", MANIFEST, "--force"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    while !api.children_seen.lock().unwrap().contains(&20) {
        assert!(
            Instant::now() < deadline,
            "the fan-out never reached parent 20"
        );
        thread::sleep(Duration::from_millis(20));
    }
    // The spec file changes while the sync runs with the bytes it loaded: the edited
    // file is a valid source spec, but its 64-byte view name exceeds PostgreSQL's limit,
    // so compatibility views compiled from it (rather than from the executed snapshot)
    // would fail the publish target.
    let edited = compat_spec(&spec_path, &"v".repeat(64)).to_string();
    assert!(
        compat_plan(edited.as_bytes()).is_err(),
        "the edited spec compiles"
    );
    fs::write(&spec_path, &edited).unwrap();
    api.hang_from.store(u64::MAX, Ordering::SeqCst);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    let row = &result["connectors"][0];
    assert_eq!(row["status"], "ok", "{result}");
    let target = &row["auto_publish"]["results"][0];
    assert_eq!(target["name"], "views", "{row}");
    let error = target["error"].as_str().unwrap_or_default();
    assert!(
        !error.contains("compatibility views"),
        "automatic publishing compiled views from the edited spec on disk: {row}"
    );
    // The target failed only after its views compiled: at its credential preflight.
    assert!(error.contains("W6A_PG_DSN"), "{row}");
    let recorded = raw_generation(&root);
    assert!(recorded.complete_sync_verified);
    assert_eq!(
        recorded.spec_sha256.as_deref(),
        Some(format!("{:x}", Sha256::digest(&executed)).as_str()),
        "the ledger names a spec the sync never executed"
    );
    // A standalone publish under the edited spec refuses; the executed spec publishes.
    set_destination(&root, lake(&root));
    let refused = publish(&root, &[], 1);
    assert_eq!(refused["diagnostic_code"], "unverified_raw_generation");
    assert!(
        refused["error"].as_str().unwrap().contains("source spec"),
        "{refused}"
    );
    fs::write(&spec_path, &executed).unwrap();
    publish(&root, &[], 0);
    // Control: when the executed snapshot itself cannot compile, the same target fails
    // at view compilation. So the run above compiled its views, from its snapshot.
    set_destination(&root, json!({"kind": "duckdb", "raw_subdir": "duckdb"}));
    fs::write(&spec_path, &edited).unwrap();
    let result = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    let target = &result["connectors"][0]["auto_publish"]["results"][0];
    assert!(
        target["error"]
            .as_str()
            .unwrap_or_default()
            .contains("cannot compile warehouse compatibility views"),
        "{result}"
    );
}

const COMPAT_PROVIDER: &str = "stripe";

/// The spec at `path` with compatibility views enabled, both streams projected, the
/// parent stream mapped to the view `parent` and the child stream to `charge_line`.
fn compat_spec(path: &Path, parent: &str) -> Value {
    let mut spec: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    spec["compat_views"] = json!({"enabled": true});
    for (stream, view, column) in [(0, parent, "amount"), (1, "charge_line", "qty")] {
        let stream = &mut spec["streams"][stream];
        stream["projection"] = json!({});
        stream["column_map"] = json!({"id": "id", column: column});
        stream["compat_view"] = json!(view);
    }
    spec
}

/// The compatibility-view plan the offline PostgreSQL target compiles from `spec`.
fn compat_plan(spec: &[u8]) -> Result<archway_data_rest::CompatViewStatements, String> {
    assert!(archway_data_rest::list_erd_packs().contains(&COMPAT_PROVIDER));
    let spec: archway_data_rest::RestSourceSpec =
        serde_json::from_slice(spec).map_err(|e| e.to_string())?;
    let options = archway_data_rest::CompatViewOptions {
        dialect: archway_data_rest::SqlDialect::Postgres,
        source_schema: "raw_sales".into(),
        view_schema: format!("{COMPAT_PROVIDER}_fivetran"),
        catalog: None,
    };
    archway_data_rest::render_source_compat_view_statements(&spec, &options)
        .map_err(|e| e.to_string())
}

fn compat_view_count(spec: &[u8]) -> usize {
    let plan = compat_plan(spec).unwrap();
    assert!(
        plan.view_statements
            .iter()
            .any(|sql| sql.starts_with("CREATE VIEW")),
        "{plan:?}"
    );
    plan.view_count
}

// ---------------------------------------------------------------------------------------
// Wave 6A round 6.

/// Every way a promotion intent can be well-formed JSON yet not a complete, exactly
/// typed intent. `base` is a valid intent.
fn incomplete_intents(base: &Value) -> Vec<(String, Value)> {
    let mut cases = Vec::new();
    for key in ["account_id", "spec_sha256", "run_id", "sha256", "source"] {
        let mut doc = base.clone();
        doc.as_object_mut().unwrap().remove(key);
        cases.push((format!("missing {key}"), doc));
    }
    let edits = [
        ("sha256", json!("")),
        ("sha256", json!("not-a-digest")),
        ("sha256", json!("A".repeat(64))),
        ("spec_sha256", json!("")),
        ("spec_sha256", json!("not-a-digest")),
        ("run_id", json!("")),
        ("run_id", json!(7)),
        ("account_id", json!(7)),
        ("account_id", json!(true)),
        ("account_id", json!({"id": "x"})),
        ("account_id", json!("")),
        ("complete_sync_verified", json!("yes")),
        ("unexpected", json!(1)),
    ];
    for (key, value) in edits {
        let mut doc = base.clone();
        doc[key] = value.clone();
        cases.push((format!("{key} = {value}"), doc));
    }
    cases
}

#[test]
fn sync_and_publish_keep_an_incomplete_or_invalid_digest_promotion_intent_and_fail() {
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    let before = raw_generation(&root);
    let prod = root.join("work/duckdb/sales.duckdb");
    let generation = sha256(&prod);
    let intent = root.join("work/duckdb/sales.promote-intent.json");
    // A valid intent naming production's exact digest: without strict validation an
    // incomplete one would be "reconciled" into the ledger, an invalid digest dropped.
    let base = json!({
        "connector": "sales", "source": "sync", "run_id": "crashed-run",
        "sha256": generation, "account_id": before.account_id,
        "spec_sha256": before.spec_sha256, "complete_sync_verified": true,
    });
    let sync = ["sync", "--manifest", MANIFEST, "--force"];
    for (label, doc) in incomplete_intents(&base) {
        let bytes = doc.to_string();
        fs::write(&intent, &bytes).unwrap();
        let failed = cli(&root, &sync, 1);
        assert_eq!(
            failed["connectors"][0]["status"], "failed",
            "{label}: {failed}"
        );
        assert_eq!(fs::read_to_string(&intent).unwrap(), bytes, "{label}: sync");
        set_destination(&root, lake(&root));
        let refused = publish(&root, &[], 2);
        assert!(
            refused["error"]
                .as_str()
                .unwrap()
                .contains("kept for recovery"),
            "{label}: {refused}"
        );
        set_destination(&root, json!({"kind": "duckdb", "raw_subdir": "duckdb"}));
        assert_eq!(
            fs::read_to_string(&intent).unwrap(),
            bytes,
            "{label}: publish"
        );
        assert_eq!(sha256(&prod), generation, "{label}");
        assert_eq!(raw_generation(&root), before, "{label}");
    }
    // The valid intent itself reconciles (production is its generation) and clears.
    fs::write(&intent, base.to_string()).unwrap();
    cli(&root, &sync, 0);
    assert!(!intent.exists());
}

#[test]
fn a_wal_only_production_commit_invalidates_a_stale_resume_checkpoint() {
    const PARENTS: u64 = 600;
    let api = Api::new(PARENTS);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    let dir = root.join("work/duckdb");
    let prod = dir.join("sales.duckdb");
    // A second sync is killed mid fan-out: its durable checkpoint was copied from the
    // production generation as it was then.
    let mut child = hung_sync(&root, &api, 401);
    child.kill().unwrap();
    child.wait().unwrap();
    api.hang_from.store(u64::MAX, Ordering::SeqCst);
    assert!(dir.join("sales.resume.duckdb").is_file());
    assert!(dir.join("sales.resume.json").is_file());
    // Then a committed write lands in production's WAL only.
    commit_to_wal_only(&prod, 999_999);
    assert!(fs::metadata(dir.join("sales.duckdb.wal")).unwrap().len() > 0);
    // The resumed sync must not promote the stale checkpoint over that commit.
    let ok = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(ok["connectors"][0]["status"], "ok", "{ok}");
    let conn = Connection::open(&prod).unwrap();
    let kept: i64 = conn
        .query_row(
            "SELECT count(*) FROM source.parents WHERE id = 999999",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        kept, 1,
        "the WAL-only commit was lost to a stale checkpoint"
    );
    drop(conn);
    assert_eq!(count(&prod, "children"), PARENTS);
}

/// The on-disk state a crash right after `rename(2)` leaves: a new generation in place,
/// its promotion intent beside it, and the ledger still naming the previous generation.
fn crash_after_rename(root: &Path) -> String {
    let dir = root.join("work/duckdb");
    let prod = dir.join("sales.duckdb");
    let staged = dir.join("sales.resume.duckdb");
    fs::copy(&prod, &staged).unwrap();
    let conn = Connection::open(&staged).unwrap();
    conn.execute_batch("INSERT INTO source.parents (id, amount) VALUES (777777, 1); CHECKPOINT;")
        .unwrap();
    drop(conn);
    assert!(!dir.join("sales.resume.duckdb.wal").exists());
    let sha = sha256(&staged);
    let previous = raw_generation(root);
    let intent = json!({
        "connector": "sales",
        "source": "sync",
        "run_id": "crashed-run",
        "sha256": sha,
        "account_id": previous.account_id,
        "spec_sha256": previous.spec_sha256,
        "complete_sync_verified": true,
    });
    fs::write(dir.join("sales.promote-intent.json"), intent.to_string()).unwrap();
    fs::rename(&staged, &prod).unwrap();
    assert_ne!(raw_generation(root).generation_sha256, sha);
    sha
}

#[test]
fn a_crash_after_the_promotion_rename_is_reconciled_by_publish_and_sync() {
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    let intent = root.join("work/duckdb/sales.promote-intent.json");
    // A sync writes and clears its durable intent around every promotion.
    assert!(!intent.exists());

    let sha = crash_after_rename(&root);
    set_destination(&root, lake(&root));
    let published = publish(&root, &[], 0);
    assert_eq!(published["rows_exported"], 61, "{published}");
    let recorded = raw_generation(&root);
    assert_eq!(recorded.generation_sha256, sha);
    assert!(recorded.complete_sync_verified);
    assert!(!intent.exists());

    // A restarted sync reconciles the same way before it runs.
    set_destination(&root, json!({"kind": "duckdb", "raw_subdir": "duckdb"}));
    let sha = crash_after_rename(&root);
    api.fail_from.store(1, Ordering::SeqCst);
    let failed = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 1);
    assert_eq!(failed["connectors"][0]["status"], "failed", "{failed}");
    let recorded = raw_generation(&root);
    assert_eq!(recorded.generation_sha256, sha);
    assert!(recorded.complete_sync_verified);
    assert!(!intent.exists());

    // An intent whose digest is not production's (a crash before the rename) is
    // dropped without recording anything.
    api.fail_from.store(u64::MAX, Ordering::SeqCst);
    set_destination(&root, lake(&root));
    let before = raw_generation(&root);
    fs::write(
        &intent,
        json!({"connector": "sales", "source": "sync", "run_id": "x", "sha256": "0".repeat(64),
               "account_id": "sales", "spec_sha256": before.spec_sha256,
               "complete_sync_verified": true})
        .to_string(),
    )
    .unwrap();
    publish(&root, &[], 0);
    assert_eq!(raw_generation(&root), before);
    assert!(!intent.exists());
}

// ---------------------------------------------------------------------------------------
// Wave 6A round 5.

#[test]
fn sync_and_publish_keep_an_unreadable_or_malformed_promotion_intent_and_fail() {
    use std::os::unix::fs::PermissionsExt;
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    let before = raw_generation(&root);
    let prod = root.join("work/duckdb/sales.duckdb");
    let generation = sha256(&prod);
    let intent = root.join("work/duckdb/sales.promote-intent.json");
    let sync = ["sync", "--manifest", MANIFEST, "--force"];
    let refused = |label: &str| {
        let failed = cli(&root, &sync, 1);
        assert_eq!(
            failed["connectors"][0]["status"], "failed",
            "{label}: {failed}"
        );
        set_destination(&root, lake(&root));
        let refused = publish(&root, &[], 2);
        assert!(
            refused["error"]
                .as_str()
                .unwrap()
                .contains("kept for recovery"),
            "{label}: {refused}"
        );
        set_destination(&root, json!({"kind": "duckdb", "raw_subdir": "duckdb"}));
        // Nothing was promoted or recorded while the intent could not be read.
        assert_eq!(sha256(&prod), generation, "{label}");
        assert_eq!(raw_generation(&root), before, "{label}");
    };
    for bytes in [
        &b"{\"connector\": \"sales\", \"source\": \"sy"[..],
        &b"[\"sales\"]"[..],
        &b"{\"connector\": \"sales\", \"source\": \"sync\"}"[..],
    ] {
        fs::write(&intent, bytes).unwrap();
        refused("malformed");
        assert_eq!(
            fs::read(&intent).unwrap(),
            bytes,
            "a malformed intent was dropped"
        );
    }
    let bytes = fs::read(&intent).unwrap();
    fs::set_permissions(&intent, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::File::open(&intent).is_err() {
        refused("unreadable");
    }
    fs::set_permissions(&intent, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(
        fs::read(&intent).unwrap(),
        bytes,
        "an unreadable intent was dropped"
    );
    // Once the operator removes it, syncs run again.
    fs::remove_file(&intent).unwrap();
    cli(&root, &sync, 0);
}

fn write_authed_spec(root: &Path, url: &str, token_env: &str) {
    write_spec(root, url);
    let path = root.join("source.json");
    let mut spec: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    spec["auth"] = json!({"type": "bearer", "env": token_env});
    fs::write(&path, spec.to_string()).unwrap();
}

#[test]
fn a_spec_edited_after_it_was_loaded_never_splits_secret_discovery_from_execution() {
    let api = Api::new(40);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    write_authed_spec(&root, &url, "SALES_TOKEN");
    let spec_path = root.join("source.json");
    let loaded = fs::read(&spec_path).unwrap();
    let authed = |args: &[&str]| {
        let mut cmd = command(&root, args);
        cmd.env("SALES_TOKEN", "tok-original-0123456789");
        cmd
    };
    let sync = ["sync", "--manifest", MANIFEST, "--force"];
    // A first sync holds the connector lock, blocked in its fan-out.
    api.hang_from.store(20, Ordering::SeqCst);
    let mut first = authed(&sync)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    while !api.children_seen.lock().unwrap().contains(&20) {
        assert!(
            Instant::now() < deadline,
            "the first sync never reached its fan-out"
        );
        thread::sleep(Duration::from_millis(20));
    }
    // A second sync loads the spec, discovers its secrets, then waits for the lock.
    let second = authed(&sync)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_secs(3));
    // The spec file now names another (absent) credential. The second sync must execute
    // the snapshot it loaded (and scrubbed with), not these bytes.
    write_authed_spec(&root, &url, "OTHER_TOKEN");
    api.hang_from.store(u64::MAX, Ordering::SeqCst);
    assert!(first.wait().unwrap().success());
    let output = second.wait_with_output().unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(output.status.success(), "{stdout}");
    let result: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(result["connectors"][0]["status"], "ok", "{result}");
    assert!(!stdout.contains("tok-original-0123456789"));
    let recorded = raw_generation(&root);
    assert_eq!(recorded.run_id, result["run_id"]);
    assert_eq!(
        recorded.spec_sha256.as_deref(),
        Some(format!("{:x}", Sha256::digest(&loaded)).as_str()),
        "the second sync executed bytes other than the snapshot it loaded"
    );
}

// ---------------------------------------------------------------------------------------
// Wave 6A round 7.

/// `base` (a valid intent) led by a decoy member repeating one of its keys: a last-wins
/// parse reads exactly `base`, so only duplicate-key rejection keeps the intent.
fn duplicate_key_intents(base: &Value) -> Vec<(&'static str, String)> {
    let rest = base.to_string();
    let rest = rest.strip_prefix('{').unwrap().to_owned();
    let decoys = [
        (
            "duplicate sha256",
            format!(r#""sha256":"{}""#, "0".repeat(64)),
        ),
        (
            "duplicate account_id",
            r#""account_id":"another-account""#.into(),
        ),
        (
            "duplicate spec_sha256",
            format!(r#""spec_sha256":"{}""#, "f".repeat(64)),
        ),
        // `\u0073ha256` decodes to `sha256`: keys are compared decoded, not as written.
        (
            "escaped duplicate sha256",
            format!(r#""\u0073ha256":"{}""#, "0".repeat(64)),
        ),
    ];
    decoys
        .into_iter()
        .map(|(label, decoy)| (label, format!("{{{decoy},{rest}")))
        .collect()
}

#[test]
fn every_entry_point_keeps_a_duplicate_key_promotion_intent_and_fails() {
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    let sync = ["sync", "--manifest", MANIFEST, "--force"];
    cli(&root, &sync, 0);
    let before = raw_generation(&root);
    let prod = root.join("work/duckdb/sales.duckdb");
    let generation = sha256(&prod);
    let intent = root.join("work/duckdb/sales.promote-intent.json");
    // Naming production's exact digest, `base` alone would reconcile and clear.
    let base = json!({
        "connector": "sales", "source": "sync", "run_id": "crashed-run",
        "sha256": generation, "account_id": before.account_id,
        "spec_sha256": before.spec_sha256, "complete_sync_verified": true,
    });
    let cases = duplicate_key_intents(&base);
    let unchanged = |label: &str, bytes: &str, entry: &str| {
        assert_eq!(
            fs::read_to_string(&intent).unwrap(),
            bytes,
            "{label}: {entry} dropped the intent"
        );
        assert_eq!(sha256(&prod), generation, "{label}: {entry}");
        assert_eq!(raw_generation(&root), before, "{label}: {entry}");
    };
    for (label, bytes) in &cases {
        fs::write(&intent, bytes).unwrap();
        let failed = cli(&root, &sync, 1);
        assert_eq!(
            failed["connectors"][0]["status"], "failed",
            "{label}: {failed}"
        );
        unchanged(label, bytes, "sync");
        set_destination(&root, lake(&root));
        let refused = publish(&root, &[], 2);
        assert!(
            refused["error"]
                .as_str()
                .unwrap()
                .contains("kept for recovery"),
            "{label}: {refused}"
        );
        set_destination(&root, json!({"kind": "duckdb", "raw_subdir": "duckdb"}));
        unchanged(label, bytes, "publish");
    }
    // A backfill-capable spec and range: a backfill reconciles the intent first too.
    let spec_path = root.join("source.json");
    let executed = fs::read(&spec_path).unwrap();
    let mut spec: Value = serde_json::from_slice(&executed).unwrap();
    spec["streams"][0]["incremental"] = json!({"cursor_field": "updated_at",
        "cursor_param": "updated_at_min", "cursor_format": "iso8601"});
    fs::write(&spec_path, spec.to_string()).unwrap();
    edit_manifest(&root, |doc| {
        doc["connectors"][0]["backfill"] = json!({"enabled": true,
            "start_date": "2024-01-01", "end_date": "2024-01-03",
            "chunk_days": 1, "order": "newest_first"});
    });
    cli(&root, &["validate", "--manifest", MANIFEST], 0);
    for (label, bytes) in &cases {
        fs::write(&intent, bytes).unwrap();
        let failed = cli(&root, &["backfill", "--manifest", MANIFEST], 1);
        let row = &failed["connectors"][0];
        assert_eq!(row["status"], "failed", "{label}: {failed}");
        assert!(
            row["error"].as_str().unwrap().contains("kept for recovery"),
            "{label}: {failed}"
        );
        unchanged(label, bytes, "backfill");
    }
    // The valid intent itself reconciles and clears.
    fs::write(&intent, base.to_string()).unwrap();
    fs::write(&spec_path, executed).unwrap();
    edit_manifest(&root, |doc| {
        doc["connectors"][0]
            .as_object_mut()
            .unwrap()
            .remove("backfill");
    });
    cli(&root, &sync, 0);
    assert!(!intent.exists());
}

// ---------------------------------------------------------------------------------------
// Wave 8B round 2: mandatory erasure-stage cleanup on every publish; strict removal of
// staging copies before their tokens.

/// Replace `path` with a non-empty directory, which no file unlink can remove.
fn unremovable(path: &Path) {
    let _ = fs::remove_file(path);
    fs::create_dir(path).unwrap();
    fs::write(path.join("keep"), b"keep").unwrap();
}

/// Every file under `path`, sorted (empty when it does not exist).
fn files_under(path: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            if entry.file_type().unwrap().is_dir() {
                stack.push(entry.path());
            } else {
                out.push(entry.path());
            }
        }
    }
    out.sort();
    out
}

#[test]
fn every_publish_removes_a_pre_intent_erasure_stage_or_fails_closed_on_it() {
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    set_destination(&root, lake(&root));
    let dir = root.join("work/duckdb");
    let prod = dir.join("sales.duckdb");
    let stage = dir.join("sales.erasure-stage.duckdb");
    let stage_wal = dir.join("sales.erasure-stage.duckdb.wal");
    let intent = dir.join("sales.promote-intent.json");
    let generation = sha256(&prod);
    let before = raw_generation(&root);
    // A full private copy of the raw data (and a WAL) left by an erasure verification
    // killed before it wrote its intent.
    let plant = || {
        fs::copy(&prod, &stage).unwrap();
        fs::write(&stage_wal, b"orphan").unwrap();
    };
    for extra in [&[][..], &["--allow-unverified-generation"][..]] {
        for blocked in [&stage, &stage_wal] {
            let label = format!("{extra:?}, unremovable {}", blocked.display());
            plant();
            unremovable(blocked);
            let published = files_under(&root.join("lake"));
            let refused = publish(&root, extra, 2);
            assert!(
                refused["error"]
                    .as_str()
                    .unwrap()
                    .contains("cannot remove a staged raw database"),
                "{label}: {refused}"
            );
            assert!(blocked.is_dir(), "{label}: the blocker was removed");
            assert_eq!(
                files_under(&root.join("lake")),
                published,
                "{label}: published beside the stage"
            );
            assert!(!intent.exists(), "{label}");
            assert_eq!(sha256(&prod), generation, "{label}");
            assert_eq!(raw_generation(&root), before, "{label}");
            fs::remove_dir_all(blocked).unwrap();
        }
        // Removable: the publish sweeps the stage and its WAL, then publishes.
        plant();
        publish(&root, extra, 0);
        assert!(!stage.exists(), "{extra:?}: the erasure stage survived");
        assert!(
            !stage_wal.exists(),
            "{extra:?}: the erasure stage WAL survived"
        );
        assert!(!intent.exists(), "{extra:?}");
        assert_eq!(sha256(&prod), generation, "{extra:?}");
        assert_eq!(raw_generation(&root), before, "{extra:?}: wrote the ledger");
    }
    assert_eq!(snapshots_left(&root), 0);
}

#[test]
fn an_unremovable_stale_resume_or_backfill_copy_fails_closed_and_keeps_its_token() {
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    let sync = ["sync", "--manifest", MANIFEST, "--force"];
    cli(&root, &sync, 0);
    let dir = root.join("work/duckdb");
    let prod = dir.join("sales.duckdb");
    const STALE: &[u8] = b"{\"stale\": true}";
    let fails_closed = |token: &Path, blocked: &Path, label: &str| {
        let generation = sha256(&prod);
        let failed = cli(&root, &sync, 1);
        let row = &failed["connectors"][0];
        assert_eq!(row["status"], "failed", "{label}: {failed}");
        assert!(
            row["error"].as_str().unwrap().contains("cannot remove"),
            "{label}: {failed}"
        );
        assert_eq!(fs::read(token).unwrap(), STALE, "{label}: token not kept");
        assert!(blocked.is_dir(), "{label}: the blocker was removed");
        assert_eq!(sha256(&prod), generation, "{label}: production changed");
    };

    // 1. A stale resume checkpoint (its token names another production state).
    let token = dir.join("sales.resume.json");
    let db = dir.join("sales.resume.duckdb");
    for blocked in [db.clone(), dir.join("sales.resume.duckdb.wal")] {
        fs::write(&token, STALE).unwrap();
        unremovable(&blocked);
        fails_closed(&token, &blocked, &format!("resume, {}", blocked.display()));
        fs::remove_dir_all(&blocked).unwrap();
    }
    cli(&root, &sync, 0);
    assert!(!token.exists() && !db.exists());

    // 2. An account rebind discards the backfill staging copy before its token.
    edit_manifest(&root, |doc| {
        doc["connectors"][0]["account_id"] = json!("other-shop")
    });
    let token = dir.join("sales.backfill.json");
    let db = dir.join("sales.backfill.duckdb");
    for blocked in [db.clone(), dir.join("sales.backfill.duckdb.wal")] {
        fs::write(&token, STALE).unwrap();
        unremovable(&blocked);
        fails_closed(
            &token,
            &blocked,
            &format!("backfill, {}", blocked.display()),
        );
        fs::remove_dir_all(&blocked).unwrap();
    }
    cli(&root, &sync, 0);
    assert!(!token.exists() && !db.exists());
}

// Wave 8B round 3: an unsafe promotion intent path never shields an orphaned erasure
// stage from the publish sweep.

#[test]
fn publish_sweeps_an_orphaned_erasure_stage_before_failing_on_a_symlinked_intent() {
    let api = Api::new(30);
    let url = api.serve();
    let (_tmp, root) = project(&url, "duckdb");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    set_destination(&root, lake(&root));
    let dir = root.join("work/duckdb");
    let prod = dir.join("sales.duckdb");
    let stage = dir.join("sales.erasure-stage.duckdb");
    let stage_wal = dir.join("sales.erasure-stage.duckdb.wal");
    let intent = dir.join("sales.promote-intent.json");
    let target = root.join("elsewhere.json");
    const TARGET: &[u8] = b"{\"connector\": \"sales\"}";
    fs::write(&target, TARGET).unwrap();
    std::os::unix::fs::symlink(&target, &intent).unwrap();
    let generation = sha256(&prod);
    let before = raw_generation(&root);
    for extra in [&[][..], &["--allow-unverified-generation"][..]] {
        // A full private copy of the raw data (and a WAL) left by a killed erasure
        // verification, beside a promotion intent path that is a symlink.
        fs::copy(&prod, &stage).unwrap();
        fs::write(&stage_wal, b"orphan").unwrap();
        let published = files_under(&root.join("lake"));
        let refused = publish(&root, extra, 2);
        assert!(
            refused["error"]
                .as_str()
                .unwrap()
                .contains("unsafe promotion intent path"),
            "{extra:?}: {refused}"
        );
        // The stage and its WAL were swept first; the symlinked intent then failed the
        // publish without being followed, removed or published past.
        assert!(!stage.exists(), "{extra:?}: the erasure stage survived");
        assert!(
            !stage_wal.exists(),
            "{extra:?}: the erasure stage WAL survived"
        );
        assert!(fs::symlink_metadata(&intent).unwrap().is_symlink());
        assert_eq!(fs::read(&target).unwrap(), TARGET, "{extra:?}");
        assert_eq!(
            files_under(&root.join("lake")),
            published,
            "{extra:?}: published past the symlinked intent"
        );
        assert_eq!(sha256(&prod), generation, "{extra:?}");
        assert_eq!(raw_generation(&root), before, "{extra:?}: wrote the ledger");
    }
    // Once the operator removes the symlink, the publish succeeds.
    fs::remove_file(&intent).unwrap();
    publish(&root, &[], 0);
    assert_eq!(snapshots_left(&root), 0);
}

// ---------------------------------------------------------------------------------------
// Wave 8D-1 (P1-G): the generated Shopify `inventory_items -> inventory_levels` fan-out
// at 12,001 parents survives a real SIGKILL of the `archway-data` process and resumes
// from its durable worklist.

const SHOPIFY_ITEMS_PER_PAGE: u64 = 250;

/// Loopback Shopify GraphQL: `items` inventory items (250 per page) and one level each.
/// Level requests for items at or above `hang_from` block until it is raised.
struct Inventory {
    items: AtomicU64,
    hang_from: AtomicU64,
    levels_seen: Mutex<Vec<u64>>,
    pages_seen: Mutex<Vec<u64>>,
}

impl Inventory {
    fn respond(&self, body: &Value) -> Value {
        let query = body["query"].as_str().unwrap_or_default();
        let vars = &body["variables"];
        let items = self.items.load(Ordering::SeqCst);
        if query.contains("inventoryItems(") {
            let page: u64 = vars["after"]
                .as_str()
                .and_then(|s| s.strip_prefix("page-"))
                .map_or(0, |n| n.parse().unwrap());
            self.pages_seen.lock().unwrap().push(page);
            let first = page * SHOPIFY_ITEMS_PER_PAGE + 1;
            let last = items.min(first + SHOPIFY_ITEMS_PER_PAGE - 1);
            let nodes: Vec<Value> = (first..=last)
                .map(|id| {
                    json!({"id": id.to_string(), "legacyResourceId": id.to_string(),
                                 "sku": format!("S{id}"), "tracked": true,
                                 "updatedAt": "2026-01-05T12:00:00Z"})
                })
                .collect();
            return json!({"data": {"inventoryItems": {"nodes": nodes, "pageInfo":
                {"hasNextPage": last < items, "endCursor": format!("page-{}", page + 1)}}}});
        }
        assert!(query.contains("inventoryLevels("), "{query}");
        let item: u64 = vars["inventory_item_id"]
            .as_str()
            .and_then(|gid| gid.rsplit('/').next())
            .and_then(|id| id.parse().ok())
            .unwrap();
        self.levels_seen.lock().unwrap().push(item);
        while item >= self.hang_from.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(10));
        }
        json!({"data": {"inventoryItem": {"inventoryLevels": {"nodes": [{
            "id": format!("gid://shopify/InventoryLevel/1?inventory_item_id={item}"),
            "location": {"legacyResourceId": "1"}, "updatedAt": "2026-01-05T12:00:00Z",
            "quantities": [{"id": format!("q{item}"), "name": "available",
                            "quantity": item % 50, "updatedAt": "2026-01-05T12:00:00Z"}]
        }], "pageInfo": {"hasNextPage": false, "endCursor": "end"}}}}})
    }

    /// Serve keep-alive HTTP/1.1, one thread per connection, so tens of thousands of
    /// requests never exhaust the loopback ephemeral ports.
    fn serve(self: &Arc<Self>) -> String {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let api = Arc::clone(self);
        thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(socket) = socket else { break };
                let api = Arc::clone(&api);
                thread::spawn(move || api.connection(socket));
            }
        });
        url
    }

    fn connection(&self, socket: std::net::TcpStream) {
        use std::io::Read;
        let _ = socket.set_nodelay(true);
        let mut writer = socket.try_clone().unwrap();
        let mut reader = BufReader::new(socket);
        loop {
            let mut head = String::new();
            if reader.read_line(&mut head).unwrap_or(0) == 0 {
                return;
            }
            let mut length = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    return;
                }
                let line = line.trim_end();
                if line.is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0; length];
            if reader.read_exact(&mut body).is_err() {
                return;
            }
            let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let data = self.respond(&request).to_string();
            // One write per response: no small-segment stalls on the loopback.
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{data}",
                data.len()
            );
            if writer.write_all(response.as_bytes()).is_err() {
                return;
            }
        }
    }

    fn take_levels(&self) -> Vec<u64> {
        std::mem::take(&mut self.levels_seen.lock().unwrap())
    }

    /// Parent `inventoryItems(` page indexes requested since the last call.
    fn take_pages(&self) -> Vec<u64> {
        std::mem::take(&mut self.pages_seen.lock().unwrap())
    }
}

/// Kills and reaps an unfinished child on drop, so a panic never orphans a process.
struct ChildGuard(Option<std::process::Child>);

impl ChildGuard {
    fn spawn(mut cmd: Command) -> Self {
        Self(Some(cmd.spawn().unwrap()))
    }

    fn child(&mut self) -> &mut std::process::Child {
        self.0.as_mut().unwrap()
    }

    /// Wait for the child under a deadline, draining piped stdout/stderr on reader threads.
    /// On expiry the child is killed and reaped and the test panics.
    fn wait_bounded(mut self, limit: Duration, what: &str) -> std::process::Output {
        use std::io::Read;
        fn drain<R: Read + Send + 'static>(pipe: Option<R>) -> thread::JoinHandle<Vec<u8>> {
            thread::spawn(move || {
                let mut buf = Vec::new();
                if let Some(mut pipe) = pipe {
                    let _ = pipe.read_to_end(&mut buf);
                }
                buf
            })
        }
        let child = self.child();
        let out = drain(child.stdout.take());
        let err = drain(child.stderr.take());
        let deadline = Instant::now() + limit;
        let status = loop {
            if let Some(status) = self.child().try_wait().unwrap() {
                break Ok(status);
            }
            if Instant::now() >= deadline {
                break Err(());
            }
            thread::sleep(Duration::from_millis(20));
        };
        if status.is_err() {
            let mut child = self.0.take().unwrap();
            let _ = child.kill();
            let _ = child.wait();
        } else {
            self.0 = None;
        }
        let stdout = out.join().unwrap();
        let stderr = err.join().unwrap();
        match status {
            Ok(status) => std::process::Output {
                status,
                stdout,
                stderr,
            },
            Err(()) => panic!(
                "{what} exceeded its {limit:?} deadline and was killed; stderr: {}",
                String::from_utf8_lossy(&stderr)
            ),
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// The generated Shopify pack cut down to the inventory fan-out, pointed at `url`.
fn shopify_inventory_project(url: &str) -> (tempfile::TempDir, PathBuf) {
    let mut spec = archway_data_rest::generate_erd_pack("shopify")
        .unwrap()
        .spec;
    spec.base_url = url.to_owned();
    spec.auth = archway_data_rest::AuthSpec::None;
    spec.streams
        .retain(|s| matches!(s.name.as_str(), "inventory_items" | "inventory_levels"));
    assert_eq!(spec.streams.len(), 2);
    let levels = &spec.streams[1];
    assert_eq!(levels.name, "inventory_levels");
    assert!(levels.replace_by_parent && levels.parent_stream.is_some());

    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    cli(&root, &["init", "--dir", "."], 0);
    fs::write(
        root.join("shopify.json"),
        serde_json::to_vec(&spec).unwrap(),
    )
    .unwrap();
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"] = json!([{
        "name": "shop", "kind": "rest_source", "provider": "shopify",
        "spec_path": "shopify.json", "dataset_name": "src_shopify",
        "database_filename": "shop.duckdb", "schedule": {"interval_seconds": 600},
        "destination": {"kind": "duckdb"}
    }]);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    (tmp, root)
}

fn shop_command(root: &Path, args: &[&str]) -> Command {
    let mut cmd = command(root, args);
    cmd.env("SHOPIFY_SHOP_DOMAIN", "example-shop.myshopify.com");
    cmd
}

fn shop_sync(root: &Path, limit: Duration) -> Value {
    let mut cmd = shop_command(root, &["sync", "--manifest", MANIFEST, "--force"]);
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let output = ChildGuard::spawn(cmd).wait_bounded(limit, "shop sync");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{stdout} {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(result["connectors"][0]["status"], "ok", "{result}");
    result
}

fn scalar(path: &Path, sql: &str) -> u64 {
    Connection::open(path)
        .unwrap()
        .query_row(sql, [], |r| r.get(0))
        .unwrap()
}

fn assert_no_repeats(pages: &[u64], run: &str) {
    let mut seen = std::collections::BTreeSet::new();
    for page in pages {
        assert!(
            seen.insert(*page),
            "{run} requested parent page {page} twice: {pages:?}"
        );
    }
}

#[test]
fn a_sigkilled_12001_parent_generated_shopify_inventory_fan_out_resumes_durably() {
    const ITEMS: u64 = 12_001;
    const KILL_AT: u64 = 6_001;
    let started = Instant::now();
    let api = Arc::new(Inventory {
        items: AtomicU64::new(3),
        hang_from: AtomicU64::new(u64::MAX),
        levels_seen: Mutex::new(Vec::new()),
        pages_seen: Mutex::new(Vec::new()),
    });
    let url = api.serve();
    let (_tmp, root) = shopify_inventory_project(&url);
    let dir = root.join("work/duckdb");
    let prod = dir.join("shop.duckdb");

    // Generation 0: a small, complete production database.
    shop_sync(&root, Duration::from_secs(120));
    let generation_zero = sha256(&prod);
    api.take_levels();
    assert_eq!(
        api.take_pages(),
        vec![0],
        "generation 0 must fetch exactly 1 page"
    );

    // The shop grows to 12,001 items (49 pages of 250). The level requests for item
    // 6,001 onwards block, and once the fan-out reaches it the process is SIGKILLed.
    api.items.store(ITEMS, Ordering::SeqCst);
    api.hang_from.store(KILL_AT, Ordering::SeqCst);
    let mut killed = shop_command(&root, &["sync", "--manifest", MANIFEST, "--force"]);
    killed.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = ChildGuard::spawn(killed);
    let deadline = Instant::now() + Duration::from_secs(300);
    while !api.levels_seen.lock().unwrap().contains(&KILL_AT) {
        assert!(
            Instant::now() < deadline,
            "the fan-out never reached item {KILL_AT}"
        );
        if let Some(status) = child.child().try_wait().unwrap() {
            panic!("sync exited before the kill: {status}");
        }
        thread::sleep(Duration::from_millis(10));
    }
    // `Child::kill` delivers SIGKILL on Unix: no destructor, no cleanup, no promotion.
    child.child().kill().unwrap();
    let status = child.child().wait().unwrap();
    child.0 = None;
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(9)
    );
    api.hang_from.store(u64::MAX, Ordering::SeqCst);
    let first_run = api.take_levels();
    assert!(first_run.contains(&(KILL_AT - 1)));
    let max_pages = ITEMS.div_ceil(SHOPIFY_ITEMS_PER_PAGE);
    assert_eq!(max_pages, 49);
    let first_pages = api.take_pages();
    assert_no_repeats(&first_pages, "killed run");
    assert!(
        !first_pages.is_empty() && first_pages.len() as u64 <= max_pages,
        "the killed run fetched {} parent pages",
        first_pages.len()
    );

    // Production is exactly generation 0: no partial generation was promoted.
    assert_eq!(
        sha256(&prod),
        generation_zero,
        "a partial load was promoted"
    );
    assert!(!dir.join("shop.duckdb.wal").exists());
    assert_eq!(
        scalar(&prod, "SELECT count(*) FROM src_shopify.inventory_items"),
        3
    );
    assert!(dir.join("shop.resume.duckdb").is_file());
    assert!(dir.join("shop.resume.json").is_file());

    // A second real process resumes from the durable worklist and promotes atomically.
    shop_sync(&root, Duration::from_secs(600));
    let second_run = api.take_levels();
    let second_pages = api.take_pages();
    assert_no_repeats(&second_pages, "resumed run");
    assert!(
        second_pages.len() as u64 <= max_pages,
        "the resumed run fetched {} parent pages (max {max_pages})",
        second_pages.len()
    );
    let total = (first_run.len() + second_run.len()) as u64;
    assert!(
        (second_run.len() as u64) < ITEMS - (KILL_AT - 1) + 1_000,
        "the resumed run refetched {} of {ITEMS} items (first run reached {})",
        second_run.len(),
        first_run.len()
    );
    assert!(
        total < ITEMS + 1_000,
        "{total} level requests across both runs"
    );
    assert!(
        !second_run.iter().any(|&item| item < KILL_AT - 1_000),
        "the resumed run restarted from the first items"
    );
    assert_ne!(sha256(&prod), generation_zero);
    assert!(!dir.join("shop.resume.duckdb").exists());
    assert!(!dir.join("shop.resume.json").exists());
    for (sql, expected) in [
        ("SELECT count(*) FROM src_shopify.inventory_items", ITEMS),
        (
            "SELECT count(DISTINCT id) FROM src_shopify.inventory_items",
            ITEMS,
        ),
        ("SELECT count(*) FROM src_shopify.inventory_levels", ITEMS),
        (
            "SELECT count(DISTINCT (inventory_item_id, id)) FROM src_shopify.inventory_levels",
            ITEMS,
        ),
        (
            "SELECT count(DISTINCT inventory_item_id) FROM src_shopify.inventory_levels",
            ITEMS,
        ),
    ] {
        assert_eq!(scalar(&prod, sql), expected, "{sql}");
    }
    eprintln!(
        "12,001-parent SIGKILL resume: first run {} level requests / {} parent pages, resumed run {} level requests / {} parent pages, {:?} total",
        first_run.len(),
        first_pages.len(),
        second_run.len(),
        second_pages.len(),
        started.elapsed()
    );
}
