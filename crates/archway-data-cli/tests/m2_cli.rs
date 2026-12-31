//! End-to-end tests for the M2 subcommands (`ui`, `mcp`, `publish`), run against the
//! compiled binary with a synthetic tenant: fake credentials, a stub interpreter that is never
//! executed, and a DuckDB source database built in the test.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_archway-data");
const SOURCE_TOKEN: &str = "m2-cli-fake-source-token-5c1d";
const PG_PASSWORD: &str = "m2-cli-fake-pg-password-77e0";
const ICEBERG_TOKEN: &str = "m2-cli-fake-iceberg-token-a9f3";

struct Tenant {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    manifest: PathBuf,
}

impl Tenant {
    fn new() -> Tenant {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let python = root.join("stub-python");
        fs::write(&python, "#!/bin/sh\nexit 9\n").unwrap();
        fs::set_permissions(&python, fs::Permissions::from_mode(0o755)).unwrap();
        fs::create_dir_all(root.join("sources")).unwrap();
        fs::write(root.join("sources/source.py"), "raise SystemExit(9)\n").unwrap();
        let iceberg = root.join("iceberg");
        let connector = |name: &str, destination: Value| {
            json!({
                "name": name, "kind": "dlt_source", "provider": "dlt_source", "consumer_id": "m2-cli",
                "account_id": format!("{name}-1"), "pipeline_name": format!("p_{name}"), "dataset_name": "src_m2",
                "database_filename": format!("{name}.duckdb"), "required_env": ["M2_SOURCE_TOKEN"],
                "schedule": {"interval_seconds": 900}, "timeout_seconds": 60,
                "source": {"entrypoint": {"mode": "script", "path": root.join("sources/source.py")},
                           "args_template": ["--db", "{database_path}", "--result", "{result_path}"],
                           "probe_args": ["--probe"], "readonly_asserted": true},
                "destination": destination,
            })
        };
        let doc = json!({
            "schema": "archway.sync-manifest/2", "merchant_id": "m2-cli", "store_timezone": "UTC",
            "work_root": root.join("work"), "state_root": root.join("state"), "receipt_dir": root.join("receipts"),
            "default_venv_python": python, "max_parallel_connectors": 1,
            "destination": {"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"},
            "connectors": [
                connector("lake_iceberg", json!({"kind": "iceberg", "catalog_uri": format!("file://{}", iceberg.display()),
                                                 "warehouse": iceberg, "credential_env": "M2_ICEBERG_TOKEN"})),
                connector("lake_ducklake", json!({"kind": "ducklake", "catalog_dsn_env": "M2_DUCKLAKE_DSN",
                                                  "data_path": root.join("ducklake")})),
                connector("remote_pg", json!({"kind": "postgres", "dsn_env": "M2_WAREHOUSE_DSN", "schema_prefix": "m2"})),
                connector("remote_iceberg", json!({"kind": "iceberg", "catalog_uri": "https://catalog.example.com/api",
                                                   "warehouse": iceberg, "credential_env": "M2_ICEBERG_TOKEN"})),
            ],
        });
        let manifest = root.join("manifest.json");
        fs::write(&manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
        fs::set_permissions(&manifest, fs::Permissions::from_mode(0o600)).unwrap();
        Tenant {
            _tmp: tmp,
            root,
            manifest,
        }
    }

    /// Synthetic raw DuckDB at the connector's default location (`work_root/duckdb/<name>.duckdb`).
    fn seed_raw_db(&self, connector: &str) -> PathBuf {
        let path = self
            .root
            .join("work/duckdb")
            .join(format!("{connector}.duckdb"));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let conn = duckdb::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE orders (id INTEGER, amount DECIMAL(12,2), sku VARCHAR);
             INSERT INTO orders VALUES (1, 10.50, 'sku-a'), (2, 3.25, 'sku-b'), (3, 0.01, NULL);
             CREATE TABLE _dlt_loads (load_id VARCHAR);
             INSERT INTO _dlt_loads VALUES ('load-1');",
        )
        .unwrap();
        drop(conn);
        path
    }

    /// Append a connector (a copy of the first one, renamed) with `destination` to the manifest.
    fn add_connector(&self, name: &str, destination: Value) {
        let mut doc: Value = serde_json::from_slice(&fs::read(&self.manifest).unwrap()).unwrap();
        let connectors = doc["connectors"].as_array_mut().unwrap();
        let mut c = connectors[0].clone();
        c["name"] = json!(name);
        c["account_id"] = json!(format!("{name}-1"));
        c["pipeline_name"] = json!(format!("p_{name}"));
        c["database_filename"] = json!(format!("{name}.duckdb"));
        c["destination"] = destination;
        connectors.push(c);
        fs::write(&self.manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(BIN);
        cmd.args(args)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &self.root)
            .env("M2_SOURCE_TOKEN", SOURCE_TOKEN)
            .env("M2_DUCKLAKE_DSN", "sqlite:")
            .env(
                "M2_WAREHOUSE_DSN",
                format!("postgres://loader:{PG_PASSWORD}@db.example.invalid:5432/wh"),
            );
        cmd
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn manifest_arg(&self) -> &str {
        self.manifest.to_str().unwrap()
    }
}

fn stdout_json(out: &Output) -> Value {
    let text = String::from_utf8(out.stdout.clone()).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "expected one stdout JSON line, got {text:?}"
    );
    serde_json::from_str(lines[0]).unwrap()
}

fn stderr_json(out: &Output) -> Value {
    let text = String::from_utf8(out.stderr.clone()).unwrap();
    serde_json::from_str(text.trim())
        .unwrap_or_else(|e| panic!("stderr is not one JSON line ({e}): {text:?}"))
}

fn assert_no_secrets(out: &Output) {
    for stream in [&out.stdout, &out.stderr] {
        let text = String::from_utf8_lossy(stream);
        for secret in [SOURCE_TOKEN, PG_PASSWORD, ICEBERG_TOKEN] {
            assert!(!text.contains(secret), "secret leaked: {text}");
        }
    }
}

fn files_with_suffix(dir: &Path, suffix: &str) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files_with_suffix(&path, suffix));
        } else if path.to_string_lossy().ends_with(suffix) {
            out.push(path);
        }
    }
    out.sort();
    out
}

fn assert_magic(path: &Path, magic: &[u8]) {
    let bytes = fs::read(path).unwrap();
    assert!(
        bytes.starts_with(magic),
        "{} does not start with {magic:?}",
        path.display()
    );
}

#[test]
fn help_lists_m1_and_m2_subcommands() {
    let out = Command::new(BIN).arg("--help").output().unwrap();
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    for cmd in [
        "validate",
        "plan",
        "status",
        "healthcheck",
        "connect",
        "sync",
        "backfill",
        "reconcile",
        "daemon",
        "new-source",
        "ui",
        "mcp",
        "publish",
    ] {
        assert!(
            text.lines()
                .any(|l| l.trim_start().starts_with(&format!("{cmd} "))),
            "{cmd} missing from --help:\n{text}"
        );
    }
}

#[test]
fn publish_to_local_iceberg_writes_avro_manifests_parquet_and_receipt() {
    let t = Tenant::new();
    t.seed_raw_db("lake_iceberg");
    // Default source resolution: no transform, so the connector's raw DuckDB under work_root.
    let out = t.run(&[
        "publish",
        "--manifest",
        t.manifest_arg(),
        "--connector",
        "lake_iceberg",
        "--publish-id",
        "m2-iceberg-1",
    ]);
    assert_no_secrets(&out);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let receipt = stdout_json(&out);
    assert_eq!(receipt["schema"], "archway.destination-publish/1");
    assert_eq!(receipt["destination_kind"], "iceberg");
    assert_eq!(receipt["connector_name"], "lake_iceberg");
    assert_eq!(receipt["publish_id"], "m2-iceberg-1");
    assert_eq!(receipt["tables_published"], json!(["orders"]));
    assert_eq!(receipt["rows_exported"], 3);
    assert!(receipt["bytes_written"].as_u64().unwrap() > 0);

    let table = t.root.join("iceberg/lake_iceberg/orders");
    let parquet = files_with_suffix(&table.join("data"), ".parquet");
    assert_eq!(parquet.len(), 1, "{parquet:?}");
    assert_magic(&parquet[0], b"PAR1");
    let avro = files_with_suffix(&table.join("metadata"), ".avro");
    assert!(
        avro.len() >= 2,
        "manifest + manifest list expected: {avro:?}"
    );
    for file in &avro {
        assert_magic(file, b"Obj\x01");
    }
    let metadata: Value =
        serde_json::from_slice(&fs::read(table.join("metadata/v1.metadata.json")).unwrap())
            .unwrap();
    assert_eq!(metadata["format-version"], 2);
    assert!(
        !t.root.join("iceberg/lake_iceberg/_dlt_loads").exists(),
        "_dlt_* tables must not be published"
    );
}

#[test]
fn publish_to_local_ducklake_commits_a_sqlite_catalog_snapshot() {
    let t = Tenant::new();
    let source = t.seed_raw_db("lake_ducklake");
    let out = t.run(&[
        "publish",
        "--manifest",
        t.manifest_arg(),
        "--connector",
        "lake_ducklake",
        "--source-db",
        source.to_str().unwrap(),
    ]);
    assert_no_secrets(&out);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let receipt = stdout_json(&out);
    assert_eq!(receipt["schema"], "archway.destination-publish/1");
    assert_eq!(receipt["destination_kind"], "ducklake");
    assert_eq!(receipt["tables_published"], json!(["orders"]));
    assert_eq!(receipt["rows_exported"], 3);

    let catalog = t.root.join("ducklake/ducklake_catalog.sqlite3");
    assert_magic(&catalog, b"SQLite format 3\0");
    let db =
        rusqlite::Connection::open_with_flags(&catalog, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let (snapshot_id, connector, rows): (i64, String, i64) = db
        .query_row(
            "SELECT snapshot_id, connector_name, rows_exported FROM ducklake_snapshots",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!((connector.as_str(), rows), ("lake_ducklake", 3));
    assert_eq!(receipt["snapshot_id"], snapshot_id.to_string());
    assert!(!files_with_suffix(&t.root.join("ducklake"), ".parquet").is_empty());
}

#[test]
fn remote_destinations_fail_closed_with_exit_3_and_no_secrets() {
    let t = Tenant::new();
    let source = t.seed_raw_db("remote_pg");
    let src = source.to_str().unwrap();
    // Postgres: DSN present but no transport in this process.
    let out = t.run(&[
        "publish",
        "--manifest",
        t.manifest_arg(),
        "--connector",
        "remote_pg",
        "--source-db",
        src,
    ]);
    assert_no_secrets(&out);
    assert_eq!(
        out.status.code(),
        Some(3),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty());
    let err = stderr_json(&out);
    assert_eq!(err["status"], "error");
    assert_eq!(err["destination_kind"], "postgres");
    assert_eq!(err["diagnostic_code"], "destination_transport_unavailable");

    // REST Iceberg catalog: missing credential, then credential present but preflight-only.
    let out = t.run(&[
        "publish",
        "--manifest",
        t.manifest_arg(),
        "--connector",
        "remote_iceberg",
        "--source-db",
        src,
    ]);
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(stderr_json(&out)["diagnostic_code"], "missing_credentials");
    let out = t
        .command(&[
            "publish",
            "--manifest",
            t.manifest_arg(),
            "--connector",
            "remote_iceberg",
            "--source-db",
            src,
        ])
        .env("M2_ICEBERG_TOKEN", ICEBERG_TOKEN)
        .output()
        .unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(
        stderr_json(&out)["diagnostic_code"],
        "destination_transport_unavailable"
    );
    assert!(
        !t.root.join("iceberg").exists(),
        "a remote catalog must never fall back to a local commit"
    );
}

#[test]
fn publish_rejects_invalid_inputs_with_exit_2() {
    let t = Tenant::new();
    let m = t.manifest_arg();
    for args in [
        vec!["publish", "--manifest", m, "--connector", "nope"],
        vec![
            "publish",
            "--manifest",
            m,
            "--connector",
            "lake_iceberg",
            "--publish-id",
            "bad id!",
        ],
        // No source DuckDB exists yet and none was given.
        vec!["publish", "--manifest", m, "--connector", "lake_iceberg"],
        // An explicitly supplied source DuckDB that does not exist.
        vec![
            "publish",
            "--manifest",
            m,
            "--connector",
            "lake_iceberg",
            "--source-db",
            "/no/such.duckdb",
        ],
        vec![
            "publish",
            "--manifest",
            "/nonexistent/manifest.json",
            "--connector",
            "lake_iceberg",
        ],
    ] {
        let out = t.run(&args);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty());
        assert_eq!(stderr_json(&out)["status"], "error");
    }
}

#[test]
fn publish_explicit_source_db_errors_keep_their_exit_codes() {
    let t = Tenant::new();
    let m = t.manifest_arg();
    // Absent explicit source: invalid input, refused before any destination work.
    let out = t.run(&[
        "publish",
        "--manifest",
        m,
        "--connector",
        "lake_ducklake",
        "--source-db",
        "/no/such.duckdb",
    ]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty());
    assert!(!t.root.join("ducklake").exists());
    // A (dangling) symlinked source is still refused by the publisher's symlink check.
    let link = t.root.join("link.duckdb");
    std::os::unix::fs::symlink(t.root.join("missing.duckdb"), &link).unwrap();
    let out = t.run(&[
        "publish",
        "--manifest",
        m,
        "--connector",
        "lake_ducklake",
        "--source-db",
        link.to_str().unwrap(),
    ]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        stderr_json(&out)["diagnostic_code"],
        "destination_symlink_refused"
    );
}

/// Fake `dlt_source` that probes, while it "writes" the DuckDB, whether the DB path's own
/// writer lock sidecar is exclusively held, and records the answer next to itself.
const LOCK_PROBE_SOURCE: &str = r#"
import fcntl, json, os, sys
opts, i = {}, 1
while i < len(sys.argv):
    if sys.argv[i].startswith("--") and i + 1 < len(sys.argv):
        opts[sys.argv[i][2:]] = sys.argv[i + 1]; i += 2
    else:
        i += 1
sidecar = opts["db"] + ".archway-data-runtime.lock"
try:
    fd = os.open(sidecar, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        state = "free"
    except BlockingIOError:
        state = "held"
except FileNotFoundError:
    state = "absent"
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "lock-probe.txt"), "w") as fh:
    fh.write(state)
fd = os.open(opts["result"], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
os.write(fd, json.dumps({"schema": "archway.worker-result/1", "provider": "dlt_source", "status": "native_loaded",
                         "diagnostic_code": "native_loaded", "native_load_ids": ["load-1"],
                         "rows_loaded": 0, "tables_touched": [], "preflight": {"pid": os.getpid()}}).encode())
os.close(fd)
"#;

#[test]
fn sync_worker_writes_under_the_raw_db_path_lock_that_publish_snapshots_share() {
    let t = Tenant::new();
    let venv = t.root.join("venv");
    let status = Command::new("python3")
        .args(["-m", "venv", "--without-pip"])
        .arg(&venv)
        .env_remove("PYTHONPATH")
        .status()
        .expect("python3 must be installed");
    assert!(status.success());
    fs::write(t.root.join("sources/source.py"), LOCK_PROBE_SOURCE).unwrap();
    let mut doc: Value = serde_json::from_slice(&fs::read(&t.manifest).unwrap()).unwrap();
    doc["default_venv_python"] = json!(venv.join("bin/python"));
    let mut c = doc["connectors"][0].clone();
    c["name"] = json!("raw_local");
    c["database_filename"] = json!("raw_local.duckdb");
    c.as_object_mut().unwrap().remove("destination");
    doc["connectors"] = json!([c]);
    fs::write(&t.manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();

    let out = t.run(&[
        "sync",
        "--manifest",
        t.manifest_arg(),
        "--force",
        "--subprocess",
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_no_secrets(&out);
    assert_eq!(
        fs::read_to_string(t.root.join("sources/lock-probe.txt")).unwrap(),
        "held",
        "the worker must write while the raw DuckDB's own exclusive lock is held"
    );
}

/// Fake `archway_runtime_cli` that mirrors `archway_data_runtime.locks.OperationLock` by
/// acquiring an exclusive non-blocking flock on `<database_path>.archway-data-runtime.lock`.
/// If the Rust parent held that sidecar lock across `archway_package` execution, the child
/// would deadlock / fail with EAGAIN instead of succeeding immediately.
const FAKE_ARCHWAY_PACKAGE_LOCK_CLI: &str = r#"
import fcntl, json, os, sys

def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    cfg_path = args[args.index("--config") + 1]
    with open(cfg_path, encoding="utf-8") as fh:
        cfg = json.load(fh)
    sidecar = cfg["destination"]["database_path"] + ".archway-data-runtime.lock"
    fd = os.open(sidecar, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)
    print(json.dumps({
        "command": "run",
        "status": "native_loaded",
        "diagnostic_code": "native_loaded",
        "native_load_ids": ["load-pkg-lock-ok"],
    }))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
"#;

#[test]
fn archway_package_worker_acquires_raw_db_path_lock_without_deadlocking_parent() {
    let t = Tenant::new();
    let venv = t.root.join("venv-pkg");
    let status = Command::new("python3")
        .args(["-m", "venv", "--without-pip"])
        .arg(&venv)
        .env_remove("PYTHONPATH")
        .status()
        .expect("python3 must be installed");
    assert!(status.success());
    let venv_py = venv.join("bin/python");
    let purelib = Command::new(&venv_py)
        .args([
            "-c",
            "import sysconfig; print(sysconfig.get_path('purelib'))",
        ])
        .output()
        .unwrap();
    assert!(purelib.status.success());
    let site_dir = PathBuf::from(String::from_utf8(purelib.stdout).unwrap().trim());
    fs::write(
        site_dir.join("archway_runtime_cli.py"),
        FAKE_ARCHWAY_PACKAGE_LOCK_CLI,
    )
    .unwrap();

    let (stripe_pipe, _) =
        archway_data_manifest::canonical_connector_scope("stripe", "m2-cli", "acct_LOCK1", None)
            .unwrap();
    let doc = json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "m2-cli",
        "store_timezone": "UTC",
        "work_root": t.root.join("work"),
        "state_root": t.root.join("state"),
        "receipt_dir": t.root.join("receipts"),
        "default_venv_python": venv_py,
        "max_parallel_connectors": 1,
        "destination": {"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"},
        "connectors": [{
            "name": "stripe_pkg",
            "provider": "stripe",
            "consumer_id": "m2-cli",
            "account_id": "acct_LOCK1",
            "pipeline_name": stripe_pipe,
            "dataset_name": "src_stripe",
            "database_filename": "stripe_pkg_raw.duckdb",
            "required_env": ["STRIPE_API_KEY"],
            "schedule": {"interval_seconds": 900},
            "timeout_seconds": 60,
            "incremental": {"lookback_days": 1}
        }],
    });
    fs::write(&t.manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();

    for engine_flag in ["--warm-pool", "--subprocess"] {
        let out = t
            .command(&[
                "sync",
                "--manifest",
                t.manifest_arg(),
                "--force",
                engine_flag,
            ])
            .env("STRIPE_API_KEY", "sk_test_lock_regression_fixture")
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "{engine_flag}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let body = stdout_json(&out);
        assert_eq!(body["status"], "ok", "{engine_flag}: {body}");
        assert_eq!(body["connectors_ok"], 1, "{engine_flag}: {body}");
    }
}

/// Publish `connector` from a seeded source with extra env; return the output.
fn publish_with_env(t: &Tenant, connector: &str, env: &[(&str, &str)]) -> Output {
    let existing = t
        .root
        .join("work/duckdb")
        .join(format!("{connector}.duckdb"));
    let source = if existing.exists() {
        existing
    } else {
        t.seed_raw_db(connector)
    };
    let mut cmd = t.command(&[
        "publish",
        "--manifest",
        t.manifest_arg(),
        "--connector",
        connector,
        "--source-db",
        source.to_str().unwrap(),
    ]);
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn assert_invalid_config(out: &Output, case: &str, secrets: &[&str]) {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{case}: {stderr}");
    assert!(out.stdout.is_empty(), "{case}");
    assert_eq!(
        stderr_json(out)["diagnostic_code"],
        "destination_config_invalid",
        "{case}"
    );
    for secret in secrets {
        assert!(!stderr.contains(secret), "{case}: secret leaked: {stderr}");
    }
    assert_no_secrets(out);
}

#[test]
fn postgres_malformed_dsn_is_invalid_config_exit_2() {
    let t = Tenant::new();
    for dsn in [
        "postgres://[abc]/db".to_string(),
        format!("postgres://loader:{PG_PASSWORD}@db.example.invalid:5432/wh?port=abc"),
        format!("postgres://loader:{PG_PASSWORD}@db.example.invalid:5432/wh?host="),
    ] {
        let out = publish_with_env(&t, "remote_pg", &[("M2_WAREHOUSE_DSN", &dsn)]);
        assert_invalid_config(&out, &dsn.replace(PG_PASSWORD, "***"), &[]);
    }
}

const PEM_DASH: &str = "-----";

fn synthetic_pem(label: &str, body: &str, footer: &str) -> String {
    format!("{PEM_DASH}BEGIN {label}{PEM_DASH}\n{body}\n{footer}")
}

/// Obviously fake PEM-shaped key material (not a real key): 112 base64 chars, 84 bytes.
fn fake_private_key() -> String {
    synthetic_pem(
        "PRIVATE KEY",
        &"FAKEKEYMATERIALFORTESTSONLY0".repeat(4),
        &format!("{PEM_DASH}END PRIVATE KEY{PEM_DASH}\n"),
    )
}

fn service_account(private_key: &str) -> String {
    json!({
        "type": "service_account",
        "project_id": "fake-project-m2",
        "client_email": "loader@fake-project-m2.iam.gserviceaccount.com",
        "private_key": private_key,
    })
    .to_string()
}

#[test]
fn bigquery_malformed_credentials_and_location_are_invalid_config_exit_2() {
    let t = Tenant::new();
    let bq = |location: &str| {
        json!({"kind": "bigquery", "project": "fake-project-m2", "location": location,
               "credential_env": "M2_BQ_CREDENTIAL"})
    };
    t.add_connector("bq_ok", bq("us-central1"));
    t.add_connector("bq_bad_location", bq("us-central99"));

    // Control: a well-formed fake credential and region pass validation (preflight-only: 3).
    let good = service_account(&fake_private_key());
    let out = publish_with_env(&t, "bq_ok", &[("M2_BQ_CREDENTIAL", &good)]);
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        stderr_json(&out)["diagnostic_code"],
        "destination_transport_unavailable"
    );

    let bad_sa = service_account("x");
    let key_file = t.root.join("bad-sa.json");
    fs::write(&key_file, &bad_sa).unwrap();
    fs::set_permissions(&key_file, fs::Permissions::from_mode(0o600)).unwrap();
    let impersonated_missing_source = json!({
        "type": "impersonated_service_account",
        "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/loader@fake-project-m2.iam.gserviceaccount.com:generateAccessToken",
    })
    .to_string();
    let impersonated_bad_source = json!({
        "type": "impersonated_service_account",
        "service_account_impersonation_url": "not-a-url",
        "source_credentials": {"type": "service_account", "private_key": "x"},
    })
    .to_string();
    for (case, credential) in [
        ("inline service_account private_key x", bad_sa.as_str()),
        (
            "key file service_account private_key x",
            key_file.to_str().unwrap(),
        ),
        (
            "impersonated without source_credentials",
            impersonated_missing_source.as_str(),
        ),
        (
            "impersonated with malformed source and url",
            impersonated_bad_source.as_str(),
        ),
    ] {
        let out = publish_with_env(&t, "bq_ok", &[("M2_BQ_CREDENTIAL", credential)]);
        assert_invalid_config(&out, case, &["FAKEKEYMATERIAL"]);
    }

    // Malformed URL authorities and PEM envelopes, inline and as 0600 key files.
    let authorized_user = json!({"type": "authorized_user", "client_id": "c",
        "client_secret": "FAKEKEYMATERIALSECRET", "refresh_token": "FAKEKEYMATERIALREFRESH"});
    let external = |url: &str| {
        json!({"type": "external_account", "audience": "a", "subject_token_type": "b",
               "token_url": url})
        .to_string()
    };
    let body = "FAKEKEYMATERIALFORTESTSONLY0".repeat(4);
    let malformed = [
        (
            "impersonated url https://:badport/token",
            json!({
                "type": "impersonated_service_account",
                "service_account_impersonation_url": "https://:badport/token",
                "source_credentials": authorized_user,
            })
            .to_string(),
        ),
        (
            "external_account token_url https://:badport/token",
            external("https://:badport/token"),
        ),
        (
            "external_account token_url https:///token",
            external("https:///token"),
        ),
        (
            "external_account token_url https://host:99999/token",
            external("https://host:99999/token"),
        ),
        (
            "private key of 256 '=' with truncated footer",
            service_account(&synthetic_pem(
                "PRIVATE KEY",
                &"=".repeat(256),
                &format!("{PEM_DASH}END"),
            )),
        ),
        (
            "private key with mismatched footer",
            service_account(&synthetic_pem(
                "RSA PRIVATE KEY",
                &body,
                &format!("{PEM_DASH}END PRIVATE KEY{PEM_DASH}\n"),
            )),
        ),
        (
            "private key with invalid base64 characters",
            service_account(&synthetic_pem(
                "PRIVATE KEY",
                &format!("{body}*#!?"),
                &format!("{PEM_DASH}END PRIVATE KEY{PEM_DASH}\n"),
            )),
        ),
    ];
    for (i, (case, credential)) in malformed.iter().enumerate() {
        let out = publish_with_env(&t, "bq_ok", &[("M2_BQ_CREDENTIAL", credential)]);
        assert_invalid_config(&out, &format!("inline {case}"), &["FAKEKEYMATERIAL"]);
        let file = t.root.join(format!("malformed-{i}.json"));
        fs::write(&file, credential).unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
        let out = publish_with_env(&t, "bq_ok", &[("M2_BQ_CREDENTIAL", file.to_str().unwrap())]);
        assert_invalid_config(&out, &format!("key file {case}"), &["FAKEKEYMATERIAL"]);
    }

    // Control for the file path: a well-formed key file reaches transport selection (3).
    let good_file = t.root.join("good-sa.json");
    fs::write(&good_file, &good).unwrap();
    fs::set_permissions(&good_file, fs::Permissions::from_mode(0o600)).unwrap();
    let out = publish_with_env(
        &t,
        "bq_ok",
        &[("M2_BQ_CREDENTIAL", good_file.to_str().unwrap())],
    );
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = publish_with_env(&t, "bq_bad_location", &[("M2_BQ_CREDENTIAL", &good)]);
    assert_invalid_config(&out, "location us-central99", &["FAKEKEYMATERIAL"]);
}

#[test]
fn mcp_stdio_speaks_clean_json_rpc_on_stdout() {
    let t = Tenant::new();
    archway_data_ledger::SyncLedger::open(t.root.join("state")).unwrap();
    let mut child = t
        .command(&["mcp", "--manifest", t.manifest_arg(), "--stdio"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let frames = [
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
               "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "m2-cli", "version": "0"}}}),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "data_status", "arguments": {}}}),
    ];
    {
        let mut stdin = child.stdin.take().unwrap();
        for frame in &frames {
            writeln!(stdin, "{frame}").unwrap();
        }
    }
    let out = child.wait_with_output().unwrap();
    assert_no_secrets(&out);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stderr.is_empty(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let responses: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|l| {
            serde_json::from_str(l).unwrap_or_else(|e| panic!("non-JSON stdout line {l:?}: {e}"))
        })
        .collect();
    assert_eq!(
        responses.len(),
        3,
        "the notification gets no response: {responses:?}"
    );
    for (r, id) in responses.iter().zip([1, 2, 3]) {
        assert_eq!(r["jsonrpc"], "2.0");
        assert_eq!(r["id"], id);
        assert!(r.get("error").is_none(), "{r}");
    }
    assert_eq!(responses[0]["result"]["protocolVersion"], "2024-11-05");
    let tools: Vec<&str> = responses[1]["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(tools.contains(&"data_status"), "{tools:?}");
    let call = &responses[2]["result"];
    assert_ne!(call["isError"], true, "{call}");
    let status: Value = serde_json::from_str(call["content"][0]["text"].as_str().unwrap()).unwrap();
    let text = status.to_string();
    for name in [
        "lake_iceberg",
        "lake_ducklake",
        "remote_pg",
        "remote_iceberg",
    ] {
        assert!(
            text.contains(name),
            "{name} missing from data_status: {text}"
        );
    }
}

#[test]
fn mcp_refuses_bad_configuration_with_exit_2() {
    let t = Tenant::new();
    let m = t.manifest_arg();
    for args in [
        vec!["mcp", "--manifest", m, "--stdio", "--http", "127.0.0.1:0"],
        vec!["mcp", "--manifest", m, "--allow-non-loopback"],
        vec!["mcp", "--manifest", m, "--max-query-rows", "1001"],
        vec!["mcp", "--manifest", m, "--max-response-bytes", "10"],
        vec![
            "mcp",
            "--manifest",
            m,
            "--allow-scaffold-root",
            "relative/dir",
        ],
        vec!["mcp", "--manifest", m, "--http", "0.0.0.0:0"],
        vec!["mcp", "--manifest", "/nonexistent/manifest.json"],
    ] {
        let out = t.command(&args).stdin(Stdio::null()).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty(), "{args:?} wrote to stdout");
    }
}

/// Read the server's startup JSON line from stderr and return its bound address.
fn startup_addr(child: &mut Child, event: &str) -> String {
    let mut line = String::new();
    BufReader::new(child.stderr.as_mut().unwrap())
        .read_line(&mut line)
        .unwrap();
    let v: Value =
        serde_json::from_str(&line).unwrap_or_else(|e| panic!("bad startup line {line:?}: {e}"));
    assert_eq!(v["event"], event);
    v["addr"].as_str().unwrap().to_owned()
}

fn http(addr: &str, request: &str) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

fn sigterm_and_wait(mut child: Child) -> Output {
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    let mut stdout = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    let status = child.wait().unwrap();
    Output {
        status,
        stdout: stdout.into_bytes(),
        stderr: Vec::new(),
    }
}

#[test]
fn mcp_http_serves_loopback_and_drains_on_sigterm() {
    let t = Tenant::new();
    let mut child = t
        .command(&[
            "mcp",
            "--manifest",
            t.manifest_arg(),
            "--http",
            "127.0.0.1:0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let addr = startup_addr(&mut child, "mcp_listening");
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                      "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "m2", "version": "0"}}})
    .to_string();
    let response = http(
        &addr,
        &format!(
            "POST /mcp HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.contains("\"protocolVersion\":\"2024-11-05\""),
        "{response}"
    );
    let out = sigterm_and_wait(child);
    assert_eq!(out.status.code(), Some(0));
    let stopped = stdout_json(&out);
    assert_eq!(stopped["command"], "mcp");
    assert_eq!(stopped["status"], "stopped");
    assert_eq!(stopped["stop_signal"], "SIGTERM");
}

#[test]
fn ui_refuses_non_loopback_without_opt_in() {
    let t = Tenant::new();
    let out = t.run(&["ui", "--manifest", t.manifest_arg(), "--addr", "0.0.0.0:0"]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty());
    assert!(
        stderr_json(&out)["error"]
            .as_str()
            .unwrap()
            .contains("loopback")
    );
    let out = t.run(&["ui", "--manifest", "/nonexistent/manifest.json"]);
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn ui_serves_loopback_dashboard_and_drains_on_sigterm() {
    let t = Tenant::new();
    let mut child = t
        .command(&[
            "ui",
            "--manifest",
            t.manifest_arg(),
            "--addr",
            "127.0.0.1:0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let addr = startup_addr(&mut child, "ui_listening");
    let response = http(
        &addr,
        &format!("GET / HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
    );
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(
        response.to_ascii_lowercase().contains("<html"),
        "{response}"
    );
    let out = sigterm_and_wait(child);
    assert_eq!(out.status.code(), Some(0));
    let stopped = stdout_json(&out);
    assert_eq!(stopped["command"], "ui");
    assert_eq!(stopped["stop_signal"], "SIGTERM");
    assert_eq!(stopped["drained"], true);
}
