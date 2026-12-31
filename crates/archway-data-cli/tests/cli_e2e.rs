//! End-to-end tests for every `archway-data` subcommand, run against the compiled binary.
//!
//! The tenant is synthetic: a throwaway `python3 -m venv --without-pip` interpreter runs a
//! fake `dlt_source` script that writes an `archway.worker-result/1` file (no network, no
//! `dlt` install, fake credentials only). Raw rows are inserted with the DuckDB crate, and
//! the compiled DAG is an SP1-shaped `archway.compiled-dag/1` artifact.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const BIN: &str = env!("CARGO_BIN_EXE_archway-data");
const SECRET: &str = "cli-e2e-fake-source-token-91ab";
const DOPPLER: &str = "dp.st.cli-e2e-fake-doppler-0000";

const FAKE_SOURCE: &str = r#"
import json, os, sys
opts, i = {}, 1
while i < len(sys.argv):
    if sys.argv[i].startswith("--") and i + 1 < len(sys.argv):
        opts[sys.argv[i][2:]] = sys.argv[i + 1]; i += 2
    else:
        i += 1
root = os.path.dirname(os.path.abspath(__file__))
if os.path.exists(os.path.join(root, "fail.flag")):
    sys.stderr.write("source failed with token %s\n" % os.environ.get("E2E_SOURCE_TOKEN", ""))
    sys.exit(4)
assert not any(k.startswith("DOPPLER_") for k in os.environ), "doppler leaked"
assert os.environ.get("E2E_SOURCE_TOKEN"), "missing token"
with open(os.path.join(root, "calls.log"), "a") as fh:
    fh.write(json.dumps({"mode": opts.get("mode"), "start": opts.get("start"), "end": opts.get("end")}) + "\n")
fd = os.open(opts["result"], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
os.write(fd, json.dumps({"schema": "archway.worker-result/1", "provider": "dlt_source", "status": "native_loaded",
                         "diagnostic_code": "native_loaded", "native_load_ids": ["load-%d" % os.getpid()],
                         "rows_loaded": 2, "tables_touched": ["orders"], "preflight": {"pid": os.getpid()}}).encode())
os.close(fd)
"#;

struct Tenant {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    manifest: PathBuf,
}

fn sha_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn venv_python(root: &Path) -> PathBuf {
    let venv = root.join("venv");
    let status = Command::new("python3")
        .args(["-m", "venv", "--without-pip"])
        .arg(&venv)
        .env_remove("PYTHONPATH")
        .status()
        .expect("python3 must be installed");
    assert!(status.success());
    venv.join("bin").join("python")
}

fn connector(root: &Path, extra: Value) -> Value {
    let mut c = json!({
        "name": "orders_feed", "kind": "dlt_source", "provider": "dlt_source", "consumer_id": "cli-e2e",
        "account_id": "orders-1", "pipeline_name": "cli_orders", "dataset_name": "src_e2e",
        "database_filename": "orders_raw.duckdb", "required_env": ["E2E_SOURCE_TOKEN"],
        "schedule": {"interval_seconds": 900}, "timeout_seconds": 60,
        "source": {"entrypoint": {"mode": "script", "path": root.join("sources/source.py")},
                   "args_template": ["--mode", "{mode}", "--start", "{chunk_start}", "--end", "{chunk_end}",
                                     "--db", "{database_path}", "--result", "{result_path}"],
                   "probe_args": ["--probe"], "readonly_asserted": true},
        "transform": {"dbt_package": "cli_orders", "analytics_database_filename": "cli_analytics.duckdb",
                      "use_compiled_dag": true, "raw_attach_alias": "raw_src"},
    });
    if let Value::Object(extra) = extra {
        for (k, v) in extra {
            c[k] = v;
        }
    }
    c
}

fn tenant_with(connector_extra: Value, top_extra: Value) -> Tenant {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let python = venv_python(&root);
    fs::create_dir_all(root.join("sources")).unwrap();
    fs::write(root.join("sources/source.py"), FAKE_SOURCE).unwrap();
    fs::create_dir_all(root.join("dbt_repo/cli_orders/models")).unwrap();
    fs::write(
        root.join("dbt_repo/cli_orders/dbt_project.yml"),
        "name: cli_orders\n",
    )
    .unwrap();
    fs::write(
        root.join("dbt_repo/cli_orders/models/stg.sql"),
        "select 1\n",
    )
    .unwrap();
    // Any dbt invocation is a test failure: the fake interpreter records it and exits 9.
    let dbt_python = root.join("dbt-venv/bin/python");
    fs::create_dir_all(dbt_python.parent().unwrap()).unwrap();
    fs::write(
        &dbt_python,
        format!(
            "#!/bin/sh\necho called >> {}\nexit 9\n",
            root.join("dbt-calls.log").display()
        ),
    )
    .unwrap();
    fs::set_permissions(&dbt_python, fs::Permissions::from_mode(0o755)).unwrap();
    let mut doc = json!({
        "schema": "archway.sync-manifest/2", "merchant_id": "cli-e2e", "store_timezone": "UTC",
        "work_root": root.join("work"), "state_root": root.join("state"), "receipt_dir": root.join("receipts"),
        "dbt_packages_repo": root.join("dbt_repo"), "dbt_python": dbt_python, "default_venv_python": python, "max_parallel_connectors": 2,
        "destination": {"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"},
        "store_views": {"enabled": true, "mode": "bootstrap_sql", "schema_map": {"orders_feed": "orders"}},
        "reconcile": {"enabled": true, "reference_kind": "duckdb", "reference_env": ["E2E_REFERENCE_DB"],
                      "checks": [{"name": "amount_parity", "connector": "orders_feed", "kind": "money_parity",
                                  "duckdb_sql": "SELECT coalesce(sum(amount), 0) FROM src_e2e.orders",
                                  "reference_sql": "SELECT total FROM ref_totals", "tolerance": 0}]},
        "connectors": [connector(&root, connector_extra)],
    });
    if let Value::Object(extra) = top_extra {
        for (k, v) in extra {
            doc[k] = v;
        }
    }
    let manifest = root.join("manifest.json");
    fs::write(&manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    Tenant {
        _tmp: tmp,
        root,
        manifest,
    }
}

fn tenant() -> Tenant {
    tenant_with(json!({}), json!({}))
}

impl Tenant {
    fn cmd(&self, args: &[&str]) -> Command {
        let mut c = Command::new(BIN);
        c.args(args)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", self.root.join("home"))
            .env("E2E_SOURCE_TOKEN", SECRET)
            .env("DOPPLER_TOKEN", DOPPLER);
        c
    }

    fn run(&self, args: &[&str]) -> Output {
        self.cmd(args).output().unwrap()
    }

    fn m(&self) -> &str {
        self.manifest.to_str().unwrap()
    }

    fn raw_db(&self) -> PathBuf {
        self.root.join("work/duckdb/orders_raw.duckdb")
    }

    /// Stand in for a dlt load: write raw rows with the DuckDB crate.
    fn seed_raw(&self, amounts: &[&str]) {
        fs::create_dir_all(self.raw_db().parent().unwrap()).unwrap();
        let con = duckdb::Connection::open(self.raw_db()).unwrap();
        con.execute_batch("CREATE SCHEMA IF NOT EXISTS src_e2e; CREATE OR REPLACE TABLE src_e2e.orders (id VARCHAR, amount DECIMAL(18,2));")
            .unwrap();
        for (i, a) in amounts.iter().enumerate() {
            con.execute(
                &format!("INSERT INTO src_e2e.orders VALUES ('o{i}', {a})"),
                [],
            )
            .unwrap();
        }
        con.execute_batch("CHECKPOINT").unwrap();
    }

    /// An SP1-shaped compiled DAG whose package hash matches the dbt package on disk.
    fn write_dag(&self, cache_key: &str) -> PathBuf {
        let pkg = self.root.join("dbt_repo/cli_orders");
        let mut lines = String::new();
        for rel in ["dbt_project.yml", "models/stg.sql"] {
            lines.push_str(&format!(
                "{rel}:{}\n",
                sha_hex(&fs::read(pkg.join(rel)).unwrap())
            ));
        }
        let node = |name: &str, materialized: &str, sql: &str, promote: bool| {
            json!({"unique_id": format!("model.cli_orders.{name}"), "name": name, "alias": name, "schema": "main",
                   "materialized": materialized, "compiled_sql": sql, "sql_sha256": sha_hex(sql.as_bytes()),
                   "promote_to_table": promote})
        };
        let dag = json!({
            "schema": "archway.compiled-dag/1", "cache_key": cache_key, "dbt_package": "cli_orders",
            "dbt_package_sha256": sha_hex(lines.as_bytes()), "duckdb_version": "1.4.4",
            "raw_attach_alias": "raw_src", "standalone_analytics_db": true,
            "nodes": [
                node("stg_orders", "view", r#"SELECT id, amount FROM "raw_src"."src_e2e"."orders""#, true),
                node("fct_orders", "table", r#"SELECT count(*) AS cnt, sum(amount) AS total FROM "cli_analytics"."main"."stg_orders""#, false),
            ],
        });
        let dir = self
            .root
            .join("state/dbt-manifest-cache/orders_feed")
            .join(cache_key);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("compiled-dag.json");
        fs::write(&path, serde_json::to_vec(&dag).unwrap()).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    }
}

fn stdout_json(out: &Output) -> Value {
    let text = String::from_utf8_lossy(&out.stdout);
    serde_json::from_str(text.trim()).unwrap_or_else(|e| {
        panic!(
            "bad stdout json ({e}): {text}\nstderr: {}",
            String::from_utf8_lossy(&out.stderr)
        )
    })
}

fn stderr_json(out: &Output) -> Value {
    let text = String::from_utf8_lossy(&out.stderr);
    let line = text.lines().last().unwrap_or_default();
    serde_json::from_str(line).unwrap_or_else(|e| panic!("bad stderr json ({e}): {text}"))
}

fn assert_secret_free(out: &Output) {
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !all.contains(SECRET) && !all.contains(DOPPLER),
        "secret leaked: {all}"
    );
}

fn query(db: &Path, sql: &str) -> (i64, String) {
    let con = duckdb::Connection::open_with_flags(
        db,
        duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)
            .unwrap(),
    )
    .unwrap();
    con.query_row(sql, [], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
    })
    .unwrap()
}

fn snapshot(dir: &Path) -> Vec<(String, u64, u128, Vec<u8>)> {
    let mut out = Vec::new();
    if !dir.exists() {
        return out;
    }
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in fs::read_dir(&d).unwrap().flatten() {
            let p = e.path();
            let meta = fs::symlink_metadata(&p).unwrap();
            if meta.is_dir() {
                stack.push(p.clone());
            }
            let mtime = meta
                .modified()
                .unwrap()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let body = if meta.is_file() {
                fs::read(&p).unwrap()
            } else {
                Vec::new()
            };
            out.push((p.to_string_lossy().into_owned(), meta.len(), mtime, body));
        }
    }
    out.sort();
    out
}

fn mode_of(p: &Path) -> u32 {
    fs::metadata(p).unwrap().permissions().mode() & 0o777
}

#[test]
fn validate_accepts_manifest_and_returns_structured_errors() {
    let t = tenant();
    let out = t.run(&["validate", "--manifest", t.m()]);
    assert_eq!(out.status.code(), Some(0));
    let v = stdout_json(&out);
    assert_eq!(v["status"], "ok");
    assert_eq!(v["schema"], "archway.sync-manifest/2");
    assert_eq!(v["enabled_connectors"], json!(["orders_feed"]));

    let bad = t.root.join("dup.json");
    fs::write(
        &bad,
        r#"{"schema": "archway.sync-manifest/2", "schema": "archway.sync-manifest/1"}"#,
    )
    .unwrap();
    let out = t.run(&["validate", "--manifest", bad.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(2));
    let err = stderr_json(&out);
    assert_eq!(err["status"], "error");
    assert!(
        err["diagnostic_code"].is_string() && err["error"].as_str().unwrap().contains("duplicate"),
        "{err}"
    );
    let missing = t.run(&[
        "validate",
        "--manifest",
        t.root.join("nope.json").to_str().unwrap(),
    ]);
    assert_eq!(missing.status.code(), Some(2));
    assert!(
        !t.root.join("state").exists(),
        "validate must not touch disk state"
    );
}

#[test]
fn plan_prints_schedule_and_chunk_plan_read_only() {
    let t = tenant_with(
        json!({"backfill": {"enabled": true, "start_date": "2026-01-01", "end_date": "2026-01-20", "chunk_days": 7, "order": "oldest_first"}}),
        json!({}),
    );
    let out = t.run(&["plan", "--manifest", t.m(), "--connector", "orders_feed"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let c = &stdout_json(&out)["connectors"][0];
    assert_eq!(c["schedule"]["interval_seconds"], 900);
    assert_eq!(c["due_now"], true);
    assert_eq!(c["backfill"]["chunk_count"], 3);
    assert_eq!(
        c["backfill"]["chunks"][0],
        json!({"start": "2026-01-01", "end": "2026-01-07"})
    );
    assert_eq!(
        c["backfill"]["chunks"][2],
        json!({"start": "2026-01-15", "end": "2026-01-20"})
    );
    assert!(!t.root.join("state").exists(), "plan must be read-only");
    let unknown = t.run(&["plan", "--manifest", t.m(), "--connector", "ghost"]);
    assert_eq!(unknown.status.code(), Some(2));
}

#[test]
fn sync_runs_worker_native_dag_store_views_receipt_and_updates_ledger() {
    let t = tenant();
    t.seed_raw(&["10.25", "20.50", "30.75"]);
    let dag = t.write_dag("cachekey0001");
    let dag_bytes = fs::read(&dag).unwrap();

    let out = t.run(&["sync", "--manifest", t.m(), "--force", "--warm-pool"]);
    assert_secret_free(&out);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v = stdout_json(&out);
    assert_eq!(v["status"], "ok");
    assert_eq!(v["connectors_ok"], 1);
    let c = &v["connectors"][0];
    assert_eq!(c["worker"]["engine_used"], "warm_pool");
    assert_eq!(c["load_ids"].as_array().unwrap().len(), 1);
    let tx = &c["transform"];
    assert_eq!(tx["status"], "ok", "{tx}");
    assert_eq!(tx["engine"], "archway-data-native");
    assert_eq!(tx["cache_key"], "cachekey0001");
    assert_eq!(tx["models_executed"], 2);
    assert_eq!(
        fs::read(&dag).unwrap(),
        dag_bytes,
        "the compiled DAG must not be rewritten"
    );
    let analytics = t.root.join("work/analytics/cli_analytics.duckdb");
    assert_eq!(
        query(
            &analytics,
            "SELECT cnt, CAST(total AS VARCHAR) FROM main.fct_orders"
        ),
        (3, "61.50".into())
    );
    assert_eq!(mode_of(&analytics), 0o600);

    assert_eq!(v["post_transform"]["status"], "ok");
    assert_eq!(v["post_transform"]["mode"], "bootstrap_sql");
    assert_eq!(
        mode_of(&t.root.join("work/analytics/attach_store.sql")),
        0o600
    );

    let receipt = &v["receipt"];
    for key in ["json_path", "markdown_path", "checksums_path"] {
        let p = PathBuf::from(receipt[key].as_str().unwrap());
        assert_eq!(mode_of(&p), 0o600);
        let body = fs::read_to_string(&p).unwrap();
        assert!(!body.contains(SECRET) && !body.contains(DOPPLER));
    }
    let summary: Value =
        serde_json::from_str(&fs::read_to_string(receipt["json_path"].as_str().unwrap()).unwrap())
            .unwrap();
    assert_eq!(summary["schema"], "archway.sync-receipt/1");

    let st = stdout_json(&t.run(&["status", "--manifest", t.m()]));
    let row = &st["connectors"][0];
    assert_eq!(row["last_sync_status"], "ok");
    assert_eq!(row["last_manifest_cache_key"], "cachekey0001");
    assert_eq!(row["last_receipt_sha256"], receipt["json_sha256"]);
    assert_eq!(row["last_rows_loaded"], 2);
    assert_eq!(row["due_now"], false);

    // Not due again: skipped, no receipt, no ledger run row.
    let again = t.run(&["sync", "--manifest", t.m()]);
    assert_eq!(again.status.code(), Some(0));
    let again = stdout_json(&again);
    assert_eq!(again["connectors"][0]["reason"], "not_due");
    assert!(again["receipt"].is_null());

    // Subprocess engine.
    let sub = stdout_json(&t.run(&["sync", "--manifest", t.m(), "--force", "--subprocess"]));
    assert_eq!(sub["connectors"][0]["worker"]["engine_used"], "subprocess");
    assert!(
        !t.root.join("dbt-calls.log").exists(),
        "native transforms must never invoke dbt"
    );
}

#[test]
fn sync_failure_exits_1_scrubs_secrets_backs_off_and_reports_alert() {
    let t = tenant();
    fs::write(t.root.join("sources/fail.flag"), "1").unwrap();
    let out = t.run(&["sync", "--manifest", t.m(), "--force"]);
    assert_secret_free(&out);
    assert_eq!(out.status.code(), Some(1));
    let v = stdout_json(&out);
    assert_eq!(v["status"], "failed");
    let c = &v["connectors"][0];
    assert_eq!(c["status"], "failed");
    assert!(c["error"].as_str().unwrap().contains("[REDACTED]"), "{c}");
    assert!(
        v["alert"].is_object(),
        "failed runs always report the alert outcome: {v}"
    );
    let st = stdout_json(&t.run(&["status", "--manifest", t.m()]));
    assert_eq!(st["connectors"][0]["consecutive_failures"], 1);
    assert_eq!(st["connectors"][0]["last_sync_status"], "failed");
}

#[test]
fn sync_skips_transform_cleanly_without_a_valid_compiled_dag() {
    let t = tenant();
    t.seed_raw(&["1.00"]);
    let out = t.run(&["sync", "--manifest", t.m(), "--force"]);
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(
        stdout_json(&out)["connectors"][0]["transform"]["reason"],
        "compiled_dag_missing"
    );
    // A DAG compiled from an older package tree is stale: skipped, never executed.
    t.write_dag("oldkey");
    fs::write(
        t.root.join("dbt_repo/cli_orders/models/stg.sql"),
        "select 2\n",
    )
    .unwrap();
    let out = t.run(&["sync", "--manifest", t.m(), "--force"]);
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(
        stdout_json(&out)["connectors"][0]["transform"]["reason"],
        "compiled_dag_stale"
    );
}

#[test]
fn sync_refuses_unknown_connector_and_disabled_destination() {
    let t = tenant();
    assert_eq!(
        t.run(&["sync", "--manifest", t.m(), "--connector", "ghost"])
            .status
            .code(),
        Some(2)
    );
    let pg = tenant_with(
        json!({"destination": {"kind": "postgres", "dsn_env": "PG_DSN", "schema_prefix": "raw"}}),
        json!({}),
    );
    let out = pg.run(&["sync", "--manifest", pg.m(), "--force"]);
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!pg.root.join("state").exists());
}

#[test]
fn status_and_healthcheck_are_read_only() {
    let t = tenant();
    let out = t.run(&["status", "--manifest", t.m()]);
    assert_eq!(out.status.code(), Some(0));
    assert!(stdout_json(&out)["connectors"][0]["last_sync_status"].is_null());
    assert!(
        !t.root.join("state").exists(),
        "status on a fresh tenant must not create state"
    );

    t.seed_raw(&["5.00"]);
    assert_eq!(
        t.run(&["sync", "--manifest", t.m(), "--force"])
            .status
            .code(),
        Some(0)
    );
    let before = snapshot(&t.root.join("state"));
    let st = t.run(&["status", "--manifest", t.m()]);
    assert_eq!(st.status.code(), Some(0));
    let hc = t.run(&["healthcheck", "--manifest", t.m()]);
    assert_eq!(
        hc.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&hc.stdout)
    );
    let doc = stdout_json(&hc);
    assert_eq!(doc["schema"], "archway.sync-health/1");
    assert_eq!(doc["status"], "healthy");
    assert_eq!(
        snapshot(&t.root.join("state")),
        before,
        "read paths mutated state"
    );

    let env_manifest = t
        .cmd(&["healthcheck"])
        .env("ARCHWAY_SYNC_MANIFEST", t.m())
        .output()
        .unwrap();
    assert_eq!(env_manifest.status.code(), Some(0));
    let missing = t.run(&[
        "healthcheck",
        "--manifest",
        t.root.join("nope.json").to_str().unwrap(),
    ]);
    assert_eq!(missing.status.code(), Some(2));
    assert_eq!(stdout_json(&missing)["status"], "misconfigured");
}

#[test]
fn connect_reports_missing_credentials_and_validates_flags() {
    let t = tenant();
    let ok = t.run(&["connect", "--manifest", t.m()]);
    assert_eq!(
        ok.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&ok.stdout)
    );
    assert_eq!(stdout_json(&ok)["status"], "ok");
    assert_secret_free(&ok);
    let missing = t
        .cmd(&["connect", "--manifest", t.m()])
        .env_remove("E2E_SOURCE_TOKEN")
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(3));
    let v = stdout_json(&missing);
    assert_eq!(v["status"], "missing_credentials");
    assert_eq!(v["missing_env"], json!(["E2E_SOURCE_TOKEN"]));
    assert_eq!(
        t.run(&["connect", "--manifest", t.m(), "--require-readonly"])
            .status
            .code(),
        Some(2)
    );
    assert_eq!(
        t.run(&["connect", "--manifest", t.m(), "--timeout", "0"])
            .status
            .code(),
        Some(2)
    );
}

#[test]
fn backfill_yields_to_waiting_sync_at_chunk_boundary() {
    let t = tenant_with(
        json!({"backfill": {"enabled": true, "start_date": "2026-01-01", "end_date": "2026-01-04", "chunk_days": 2}}),
        json!({}),
    );
    t.seed_raw(&["7.00"]);
    t.write_dag("handoff");

    // Keep the first chunk in flight until sync holds the shared live marker.
    let marker = archway_data_core::lock_sidecar_path(&t.root.join("state/locks/orders_feed.live"));
    let barrier = format!(
        r#"
if opts["mode"] == "backfill":
    import fcntl, time
    deadline = time.monotonic() + 10
    with open({marker:?}) as live:
        while True:
            try:
                fcntl.flock(live, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                break
            fcntl.flock(live, fcntl.LOCK_UN)
            if time.monotonic() >= deadline:
                raise RuntimeError("sync did not hold the live marker")
            time.sleep(.01)
"#
    );
    fs::write(
        t.root.join("sources/source.py"),
        format!("{FAKE_SOURCE}{barrier}"),
    )
    .unwrap();
    let mut backfill = t
        .cmd(&["backfill", "--manifest", t.m(), "--subprocess"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !t.root.join("sources/calls.log").exists() {
        if Instant::now() >= deadline {
            let _ = backfill.kill();
            let _ = backfill.wait();
            panic!("first chunk did not start");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let sync = t.run(&["sync", "--manifest", t.m(), "--subprocess", "--force"]);
    let backfill = backfill.wait_with_output().unwrap();
    let report = stdout_json(&sync);
    assert!(sync.status.success(), "{report}");
    assert_eq!(report["connectors"][0]["status"], "ok");
    let report = stdout_json(&backfill);
    assert!(backfill.status.success(), "{report}");
    assert_eq!(report["connectors"][0]["chunks_completed_this_run"], 1);
    assert_eq!(report["connectors"][0]["yielded_to_sync"], true);
}

#[test]
fn backfill_is_chunked_resumable_and_bounded() {
    let t = tenant_with(
        json!({"backfill": {"enabled": true, "start_date": "2026-01-01", "end_date": "2026-01-09", "chunk_days": 3, "order": "oldest_first"}}),
        json!({}),
    );
    t.seed_raw(&["7.00"]);
    t.write_dag("bfkey");
    let first = t.run(&["backfill", "--manifest", t.m(), "--max-chunks", "2"]);
    assert_eq!(
        first.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let v = stdout_json(&first);
    let c = &v["connectors"][0];
    assert_eq!(c["chunks_completed_this_run"], 2);
    assert_eq!(c["progress"]["total"], 3);
    assert_eq!(c["progress"]["completed"], 2);
    assert_eq!(c["transform"]["status"], "ok");
    assert_eq!(v["post_transform"]["status"], "ok");
    let second = stdout_json(&t.run(&["backfill", "--manifest", t.m(), "--subprocess"]));
    assert_eq!(second["connectors"][0]["chunks_completed_this_run"], 1);
    assert_eq!(second["connectors"][0]["progress"]["completed"], 3);
    let calls = fs::read_to_string(t.root.join("sources/calls.log")).unwrap();
    let chunks: Vec<Value> = calls
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(chunks.len(), 3);
    assert_eq!(
        chunks[0],
        json!({"mode": "backfill", "start": "2026-01-01", "end": "2026-01-03"})
    );
    assert_eq!(
        chunks[2],
        json!({"mode": "backfill", "start": "2026-01-07", "end": "2026-01-09"})
    );
    assert_eq!(
        t.run(&["backfill", "--manifest", t.m(), "--max-chunks", "0"])
            .status
            .code(),
        Some(2)
    );
}

fn write_reference(path: &Path, total: &str) {
    let _ = fs::remove_file(path);
    let con = duckdb::Connection::open(path).unwrap();
    con.execute_batch(&format!("CREATE TABLE ref_totals (total DECIMAL(18,2)); INSERT INTO ref_totals VALUES ({total}); CHECKPOINT;"))
        .unwrap();
}

#[test]
fn reconcile_exit_codes_and_secret_free_receipts() {
    let t = tenant();
    t.seed_raw(&["10.25", "20.50"]);
    let reference = t.root.join("reference.duckdb");
    write_reference(&reference, "30.75");
    let ok = t
        .cmd(&["reconcile", "--manifest", t.m()])
        .env("E2E_REFERENCE_DB", &reference)
        .output()
        .unwrap();
    assert_eq!(
        ok.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let v = stdout_json(&ok);
    assert_eq!(v["schema"], "archway.reconcile-receipt/1");
    assert_eq!(v["status"], "ok");
    assert!(!String::from_utf8_lossy(&ok.stdout).contains(reference.to_str().unwrap()));
    write_reference(&reference, "30.76");
    let bad = t
        .cmd(&["reconcile", "--manifest", t.m()])
        .env("E2E_REFERENCE_DB", &reference)
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(1));
    assert_eq!(stdout_json(&bad)["checks"][0]["status"], "mismatch");
    let st = stdout_json(&t.run(&["status", "--manifest", t.m()]));
    assert_eq!(st["connectors"][0]["last_parity_status"], "mismatch");
    let missing = t.run(&["reconcile", "--manifest", t.m()]);
    assert_eq!(missing.status.code(), Some(3));
    assert_eq!(stderr_json(&missing)["status"], "error");
}

#[test]
fn reconcile_prints_receipt_even_when_alert_cannot_be_sent() {
    let t = tenant_with(json!({}), json!({"alert_webhook_url_env": "E2E_ALERT_URL"}));
    t.seed_raw(&["1.00"]);
    let reference = t.root.join("reference.duckdb");
    write_reference(&reference, "2.00");
    // A loopback webhook is refused by the SSRF guard: the receipt must still print.
    let out = t
        .cmd(&["reconcile", "--manifest", t.m()])
        .env("E2E_REFERENCE_DB", &reference)
        .env(
            "E2E_ALERT_URL",
            "http://127.0.0.1:9/hook?token=cli-e2e-hook-secret",
        )
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let v = stdout_json(&out);
    assert_eq!(v["status"], "mismatch");
    assert_eq!(v["alert"]["sent"], false);
    assert!(!String::from_utf8_lossy(&out.stdout).contains("cli-e2e-hook-secret"));
}

fn http_get(addr: &str, path: &str) -> (u16, String) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut body = String::new();
    s.read_to_string(&mut body).unwrap();
    let code = body.split_whitespace().nth(1).unwrap().parse().unwrap();
    (code, body)
}

#[test]
fn daemon_runs_bounded_ticks_with_live_sync_before_backfill() {
    let t = tenant_with(
        json!({"backfill": {"enabled": true, "start_date": "2026-01-01", "end_date": "2026-01-04", "chunk_days": 2}}),
        json!({}),
    );
    t.seed_raw(&["3.00"]);
    let out = t.run(&[
        "daemon",
        "--manifest",
        t.m(),
        "--max-ticks",
        "3",
        "--poll-interval",
        "0",
        "--metrics-addr",
        "127.0.0.1:0",
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v = stdout_json(&out);
    assert_eq!(v["status"], "stopped");
    assert_eq!(v["ticks"], 3);
    let runs = v["runs"].as_array().unwrap();
    assert_eq!(runs[0]["mode"], "sync", "live sync runs first: {v}");
    assert_eq!(runs[0]["connectors_ok"], 1);
    assert!(
        runs.iter()
            .any(|r| r["mode"] == "backfill" && r["connectors_ok"] == 1),
        "{v}"
    );
    let st = stdout_json(&t.run(&["status", "--manifest", t.m()]));
    assert_eq!(st["connectors"][0]["backfill_progress"]["completed"], 2);
    assert_eq!(
        t.run(&["daemon", "--manifest", t.m(), "--max-ticks", "0"])
            .status
            .code(),
        Some(2)
    );
}

#[test]
fn daemon_starts_with_a_cold_worker_when_prewarm_is_disabled() {
    let t = tenant_with(
        json!({}),
        json!({"worker_pool": {"prewarm_on_start": false, "replenish_on_recycle": false}}),
    );
    t.seed_raw(&["3.00"]);
    let out = t.run(&[
        "daemon",
        "--manifest",
        t.m(),
        "--max-ticks",
        "1",
        "--metrics-addr",
        "127.0.0.1:0",
        "--warm-pool",
    ]);
    assert!(out.status.success());
    let run = &stdout_json(&out)["runs"][0];
    assert_eq!(run["connectors_ok"], 1);
    let path = t
        .root
        .join("receipts")
        .join(run["run_id"].as_str().unwrap())
        .join("summary.json");
    let receipt: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    let worker = &receipt["connectors"][0]["worker"];
    assert_eq!(worker["engine_used"], "warm_pool");
    assert_eq!(worker["worker_reused"], false);
}

#[test]
fn daemon_serves_loopback_observability_and_drains_on_sigterm() {
    let t = tenant();
    t.seed_raw(&["3.00"]);
    // A cold spawn from an earlier process must not count against this live pool.
    archway_data_ledger::SyncLedger::open(t.root.join("state"))
        .unwrap()
        .record_telemetry(
            "orders_feed",
            "previous",
            0,
            0,
            0,
            0,
            false,
            chrono::Utc::now(),
        )
        .unwrap();
    let mut child = t
        .cmd(&[
            "daemon",
            "--manifest",
            t.m(),
            "--poll-interval",
            "30",
            "--metrics-addr",
            "127.0.0.1:0",
            "--warm-pool",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    stderr.read_line(&mut line).unwrap();
    let event: Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(event["event"], "metrics_listening");
    let addr = event["addr"].as_str().unwrap().to_string();
    assert!(addr.starts_with("127.0.0.1:"));
    assert_eq!(http_get(&addr, "/readyz").0, 200);
    // Wait for the first tick's receipt, which names the warm worker pid.
    let deadline = Instant::now() + Duration::from_secs(60);
    let receipt = loop {
        let found = fs::read_dir(t.root.join("receipts"))
            .ok()
            .and_then(|mut d| d.next())
            .and_then(Result::ok);
        if let Some(entry) = found
            && let Ok(body) = fs::read_to_string(entry.path().join("summary.json"))
        {
            break serde_json::from_str::<Value>(&body).unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "daemon never completed its first tick"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let pid = receipt["connectors"][0]["worker"]["worker_pid"]
        .as_u64()
        .unwrap();
    let (code, body) = http_get(&addr, "/metrics");
    assert_eq!(code, 200);
    assert!(body.contains("archway_data_ledger_readable"), "{body}");
    assert_eq!(receipt["connectors"][0]["worker"]["worker_reused"], true);
    assert!(
        body.contains(r#"archway_worker_reused_total{merchant_id="cli-e2e"} 1"#),
        "{body}"
    );
    assert!(
        body.contains(r#"archway_worker_cold_spawn_total{merchant_id="cli-e2e"} 0"#),
        "{body}"
    );
    let (code, _) = http_get(&addr, "/healthz");
    assert_eq!(code, 200);

    assert!(
        Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    let v = stdout_json(&out);
    assert_eq!(v["stop_signal"], "SIGTERM");
    assert_eq!(v["warm_pool_shutdown"], true);
    let alive = Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success();
    assert!(!alive, "warm worker {pid} survived the daemon drain");
    assert!(
        TcpStream::connect(&addr).is_err(),
        "metrics server still listening"
    );
}

#[test]
fn new_source_scaffolds_valid_connector_and_refuses_overwrite() {
    let t = tenant();
    let out_dir = t.root.join("scaffold");
    let out = t.run(&[
        "new-source",
        "python_feed",
        "--output-dir",
        out_dir.to_str().unwrap(),
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v = stdout_json(&out);
    assert_eq!(v["status"], "ok");
    assert_eq!(v["api_key_env"], "SOURCE_PYTHON_FEED_API_KEY");
    for f in v["files"].as_array().unwrap() {
        assert!(Path::new(f.as_str().unwrap()).is_file());
    }
    let again = t.run(&[
        "new-source",
        "python_feed",
        "--output-dir",
        out_dir.to_str().unwrap(),
    ]);
    assert_eq!(again.status.code(), Some(2));
    let forced = t.run(&[
        "new-source",
        "python_feed",
        "--output-dir",
        out_dir.to_str().unwrap(),
        "--force",
    ]);
    assert_eq!(forced.status.code(), Some(0));
    assert_eq!(
        t.run(&[
            "new-source",
            "../evil",
            "--output-dir",
            out_dir.to_str().unwrap()
        ])
        .status
        .code(),
        Some(2)
    );
}

#[test]
fn hidden_transform_and_bench_worker_commands() {
    let t = tenant();
    t.seed_raw(&["4.00", "6.00"]);
    t.write_dag("benchkey");
    let tx = t.run(&[
        "transform",
        "--manifest",
        t.m(),
        "--connector",
        "orders_feed",
    ]);
    assert_eq!(
        tx.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&tx.stderr)
    );
    assert_eq!(stdout_json(&tx)["transform"]["status"], "ok");
    let bench = t.run(&[
        "bench-worker",
        "--manifest",
        t.m(),
        "--connector",
        "orders_feed",
        "--runs",
        "3",
        "--warm-pool",
    ]);
    assert_eq!(
        bench.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&bench.stderr)
    );
    let runs = stdout_json(&bench)["runs"].as_array().unwrap().clone();
    assert_eq!(runs.len(), 3);
    assert!(runs.iter().all(|r| r["success"] == true), "{runs:?}");
    assert_eq!(runs[0]["cold_spawn"], true);
    assert!(
        runs[1..]
            .iter()
            .all(|r| r["worker_reused"] == true && r["worker_pid"] == runs[0]["worker_pid"])
    );
}

#[test]
fn help_and_version_and_engine_flags_are_exclusive() {
    let out = Command::new(BIN).arg("--help").output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    let help = String::from_utf8_lossy(&out.stdout);
    for sub in [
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
    ] {
        assert!(help.contains(sub), "missing {sub} in help");
    }
    assert!(
        Command::new(BIN)
            .arg("--version")
            .output()
            .unwrap()
            .status
            .success()
    );
    let both = Command::new(BIN)
        .args(["sync", "--manifest", "x", "--warm-pool", "--subprocess"])
        .output()
        .unwrap();
    assert_eq!(both.status.code(), Some(2));
}

/// Synthetic "secrets" that collide with protocol keys and enum literals. Each is wired in
/// as a connector `required_env` value, so every redaction pass treats it as a secret.
fn colliding_secrets_tenant(values: &[&str], top_extra: Value) -> (Tenant, Vec<(String, String)>) {
    let pairs: Vec<(String, String)> = values
        .iter()
        .enumerate()
        .map(|(i, v)| (format!("E2E_COLLIDE_{i}"), (*v).to_string()))
        .collect();
    let mut required = vec![json!("E2E_SOURCE_TOKEN")];
    required.extend(pairs.iter().map(|(k, _)| json!(k)));
    (
        tenant_with(json!({"required_env": required}), top_extra),
        pairs,
    )
}

fn cmd_with(t: &Tenant, args: &[&str], pairs: &[(String, String)]) -> Command {
    let mut c = t.cmd(args);
    for (k, v) in pairs {
        c.env(k, v);
    }
    c
}

#[test]
fn sync_classifies_before_redaction_when_secrets_collide_with_protocol_literals() {
    let (t, pairs) = colliding_secrets_tenant(&["status", "native"], json!({}));
    t.seed_raw(&["10.25", "20.50", "30.75"]);
    t.write_dag("collidekey");
    for (engine, expected) in [("--warm-pool", "warm_pool"), ("--subprocess", "subprocess")] {
        // Both engines must run the full DAG under colliding secrets; without
        // --no-skip-unchanged the second sync would (correctly) skip the unchanged inputs.
        let out = cmd_with(
            &t,
            &[
                "sync",
                "--manifest",
                t.m(),
                "--force",
                "--no-skip-unchanged",
                engine,
            ],
            &pairs,
        )
        .output()
        .unwrap();
        assert_secret_free(&out);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{engine}: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let v = stdout_json(&out);
        assert_eq!(v["status"], "ok", "{engine}: {v}");
        assert_eq!(v["mode"], "sync");
        assert_eq!(v["connectors_ok"], 1);
        assert_eq!(v["connectors_failed"], 0);
        let c = &v["connectors"][0];
        assert_eq!(c["status"], "ok", "{engine}: {c}");
        assert_eq!(c["worker"]["engine_used"], expected);
        assert_eq!(c["transform"]["status"], "ok", "{engine}: {c}");
        assert_eq!(c["transform"]["engine"], "archway-data-native");
        assert_eq!(c["transform"]["models_executed"], 2);
        assert_eq!(v["post_transform"]["status"], "ok");

        let summary: Value = serde_json::from_str(
            &fs::read_to_string(v["receipt"]["json_path"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(summary["schema"], "archway.sync-receipt/1");
        assert_eq!(summary["status"], "ok");
        assert_eq!(summary["mode"], "sync");
        assert_eq!(summary["connectors"][0]["status"], "ok");
        assert_eq!(summary["connectors"][0]["transform"]["status"], "ok");

        let st = stdout_json(
            &cmd_with(&t, &["status", "--manifest", t.m()], &pairs)
                .output()
                .unwrap(),
        );
        let row = &st["connectors"][0];
        assert_eq!(row["last_sync_status"], "ok", "{engine}: {row}");
        assert_eq!(row["consecutive_failures"], 0);
        assert_eq!(row["last_manifest_cache_key"], "collidekey");
    }
    let analytics = t.root.join("work/analytics/cli_analytics.duckdb");
    assert_eq!(
        query(
            &analytics,
            "SELECT cnt, CAST(total AS VARCHAR) FROM main.fct_orders"
        ),
        (3, "61.50".into())
    );
}

/// A loopback webhook that answers `200 {}` and hands every request body to the test.
fn capture_webhook() -> (String, std::sync::mpsc::Receiver<Value>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/hooks/archway", listener.local_addr().unwrap());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let mut reader = BufReader::new(stream);
            let mut len = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body = vec![0u8; len];
            if reader.read_exact(&mut body).is_ok() {
                let _ = tx.send(serde_json::from_slice(&body).unwrap_or(Value::Null));
            }
            let mut stream = reader.into_inner();
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
        }
    });
    (url, rx)
}

#[test]
fn reconcile_decides_from_typed_receipt_when_secrets_collide_with_protocol_literals() {
    let (t, mut pairs) = colliding_secrets_tenant(
        &["status", "match", "check", "archway"],
        json!({"alert_webhook_url_env": "E2E_ALERT_URL"}),
    );
    let (url, bodies) = capture_webhook();
    pairs.push(("E2E_ALERT_URL".into(), url));
    t.seed_raw(&["10.25", "20.50"]);
    let reference = t.root.join("reference.duckdb");
    let run = |total: &str| {
        write_reference(&reference, total);
        cmd_with(&t, &["reconcile", "--manifest", t.m()], &pairs)
            .env("E2E_REFERENCE_DB", &reference)
            .output()
            .unwrap()
    };
    let assert_receipt = |out: &Output, code: i32, status: &str| -> Value {
        assert_eq!(
            out.status.code(),
            Some(code),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let v = stdout_json(out);
        assert_eq!(v["schema"], "archway.reconcile-receipt/1", "{v}");
        assert_eq!(v["status"], status, "{v}");
        assert!(v["checked_at_utc"].is_string(), "{v}");
        let checks = v["checks"]
            .as_array()
            .unwrap_or_else(|| panic!("checks must survive redaction: {v}"));
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0]["status"], status);
        assert_eq!(checks[0]["kind"], "money_parity");
        assert_eq!(checks[0]["connector"], "orders_feed");
        v
    };

    // 30.75 == 30.75: exit 0; an all-ok first run has no incident to report.
    let v = assert_receipt(&run("30.75"), 0, "ok");
    assert_eq!(v["alert"]["reason"], "no_incident_change", "{v}");
    assert!(bodies.try_recv().is_err());

    // 30.75 != 31.00: exit 1, and the alert manager observes and delivers the mismatch.
    let v = assert_receipt(&run("31.00"), 1, "mismatch");
    assert_eq!(v["alert"], json!({"sent": true, "http_status": 200}), "{v}");
    let body = bodies
        .recv_timeout(Duration::from_secs(10))
        .expect("mismatch alert must be delivered");
    assert_eq!(body["alert_kind"], "parity_mismatch", "{body}");
    assert_eq!(body["status"], "open");
    assert_eq!(body["mode"], "reconcile");
    assert_eq!(body["connector_name"], "orders_feed");
    let st = stdout_json(
        &cmd_with(&t, &["status", "--manifest", t.m()], &pairs)
            .output()
            .unwrap(),
    );
    assert_eq!(st["connectors"][0]["last_parity_status"], "mismatch");

    // Back to parity: exit 0 and the incident resolves.
    let v = assert_receipt(&run("30.75"), 0, "ok");
    assert_eq!(v["alert"]["sent"], true, "{v}");
    let body = bodies
        .recv_timeout(Duration::from_secs(10))
        .expect("recovery must be delivered");
    assert_eq!(body["alert_kind"], "parity_mismatch");
    assert_eq!(body["status"], "resolved");
}

#[test]
fn freeze_preserves_last_analytics_and_does_not_refresh_store_views() {
    let t = tenant_with(json!({"schema_drift_policy":"freeze"}), json!({}));
    t.seed_raw(&["5.25"]);
    t.write_dag("cachekey0001");
    let sync = || t.run(&["sync", "--manifest", t.m(), "--force"]);
    assert_eq!(sync().status.code(), Some(0));
    let analytics = t.root.join("work/analytics/cli_analytics.duckdb");
    let accepted = fs::read(&analytics).unwrap();
    duckdb::Connection::open(t.raw_db()).unwrap()
        .execute_batch("ALTER TABLE src_e2e.orders ADD COLUMN extra INTEGER; UPDATE src_e2e.orders SET amount = 7")
        .unwrap();
    let out = sync();
    assert_eq!(out.status.code(), Some(1));
    let v = stdout_json(&out);
    assert_eq!(v["connectors"][0]["error"], "schema_drift_frozen");
    assert!(v["connectors"][0]["transform"].is_null());
    assert!(v.get("post_transform").is_none());
    assert!(fs::read(analytics).unwrap() == accepted);
}

#[test]
fn connector_locks_isolate_parallel_syncs_and_exclude_backfill() {
    let t = tenant();
    let mut doc: Value = serde_json::from_slice(&fs::read(&t.manifest).unwrap()).unwrap();
    let mut other = connector(
        &t.root,
        json!({
            "name": "items_feed", "account_id": "items-1", "pipeline_name": "cli_items",
            "dataset_name": "src_items", "database_filename": "items_raw.duckdb",
        }),
    );
    other.as_object_mut().unwrap().remove("transform");
    doc["connectors"].as_array_mut().unwrap().push(other);
    fs::write(&t.manifest, doc.to_string()).unwrap();
    t.seed_raw(&["3.00"]);

    // Each worker checks its own lock and waits for the other worker to start.
    let barrier = r#"
import fcntl, pathlib, sys, time
root = pathlib.Path(__file__).parent.parent
name = pathlib.Path(sys.argv[sys.argv.index("--db") + 1]).stem.replace("_raw", "_feed")
with (root / "state" / "locks" / (name + ".lock")).open() as f:
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        (root / name).touch()
    else:
        raise RuntimeError("connector lock missing")
deadline = time.monotonic() + 10
while not all((root / n).exists() for n in ("orders_feed", "items_feed")):
    if time.monotonic() > deadline:
        raise RuntimeError("connectors did not run concurrently")
    time.sleep(.01)
"#;
    let script = t.root.join("sources/source.py");
    fs::write(&script, format!("{barrier}{FAKE_SOURCE}")).unwrap();
    let out = t.run(&["sync", "--manifest", t.m(), "--subprocess"]);
    let report = stdout_json(&out);
    assert_eq!(out.status.code(), Some(0), "{report}");
    assert_eq!(report["connectors_ok"], 2);

    fs::write(script, FAKE_SOURCE).unwrap();
    let _held =
        archway_data_core::ConnectorLock::acquire(&t.root.join("state"), "orders_feed").unwrap();
    for mode in ["sync", "backfill"] {
        let mut args = vec![mode, "--manifest", t.m(), "--connector", "orders_feed"];
        if mode == "sync" {
            args.push("--force");
        }
        let out = t.run(&args);
        let report = stdout_json(&out);
        assert_eq!(out.status.code(), Some(1), "{report}");
        assert_eq!(report["connectors_failed"], 1);
        assert!(
            report["connectors"][0]["error"]
                .as_str()
                .unwrap()
                .contains("orders_feed is locked")
        );
    }
    let out = t.run(&[
        "sync",
        "--manifest",
        t.m(),
        "--connector",
        "items_feed",
        "--force",
    ]);
    assert_eq!(stdout_json(&out)["connectors_ok"], 1);
}

fn leased_tick(t: &Tenant) -> Output {
    t.run(&[
        "daemon",
        "--manifest",
        t.m(),
        "--max-ticks",
        "1",
        "--subprocess",
        "--no-metrics",
        "--lease-owner",
        "local",
        "--lease-ttl-seconds",
        "1",
    ])
}

#[test]
fn daemon_skips_a_contended_sqlite_lease_and_releases_after_failure() {
    use archway_data_ledger::{LeaseStore, SqliteLeaseStore, SyncLedger};
    let t = tenant();
    t.seed_raw(&["3.00"]);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let ledger = SyncLedger::open(t.root.join("state")).unwrap();
    let store = SqliteLeaseStore::new(&ledger);
    let acquire = || {
        rt.block_on(store.acquire_lease("cli-e2e", "orders_feed", "peer", Duration::from_secs(60)))
            .unwrap()
            .unwrap()
    };
    let held = acquire();
    let out = leased_tick(&t);
    assert_eq!(out.status.code(), Some(0));
    let report = stdout_json(&out);
    assert_eq!(report["runs"][0]["connectors_skipped"], 1, "{report}");
    assert_eq!(report["runs"][0]["connectors_failed"], 0);
    let event: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(event["event"], "lease_contended");
    assert_eq!(event["connector"], "orders_feed");
    assert!(!t.root.join("sources/calls.log").exists());
    assert!(ledger.get_connector_state("orders_feed").unwrap().is_none());
    assert!(rt.block_on(store.release_lease(&held)).unwrap());

    // An early lock error and a failed load must both release the lease.
    let lock =
        archway_data_core::ConnectorLock::acquire(&t.root.join("state"), "orders_feed").unwrap();
    let blocked = stdout_json(&leased_tick(&t));
    assert_eq!(blocked["runs"][0]["connectors_failed"], 1);
    let state = ledger.get_connector_state("orders_feed").unwrap().unwrap();
    assert_eq!(state.consecutive_failures, 0);
    assert!(state.last_sync_status.is_none());
    drop(lock);

    fs::write(t.root.join("sources/fail.flag"), "").unwrap();
    let failed = stdout_json(&leased_tick(&t));
    assert_eq!(failed["runs"][0]["connectors_failed"], 1);
    let peer = acquire();
    assert_eq!(peer.fencing_token, held.fencing_token + 3);
    assert!(rt.block_on(store.release_lease(&peer)).unwrap());
}

#[test]
fn daemon_renews_sqlite_lease_during_long_sync() {
    let t = tenant();
    t.seed_raw(&["3.00"]);
    fs::write(
        t.root.join("sources/source.py"),
        format!("import time\ntime.sleep(1.3)\n{FAKE_SOURCE}"),
    )
    .unwrap();
    let out = leased_tick(&t);
    let report = stdout_json(&out);
    assert_eq!(report["runs"][0]["connectors_ok"], 1, "{report}");
    let ledger = archway_data_ledger::SyncLedger::open(t.root.join("state")).unwrap();
    let db = rusqlite::Connection::open(ledger.db_path()).unwrap();
    let expires: i64 = db
        .query_row(
            "SELECT expires_at_utc FROM connector_leases WHERE connector_name = 'orders_feed'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(expires, 0);
}

#[test]
fn daemon_refuses_zero_ttl_and_unavailable_control_plane_before_sync() {
    let t = tenant_with(json!({}), json!({"ledger_dsn_env": "LEASE_DSN"}));
    let args = [
        "daemon",
        "--manifest",
        t.m(),
        "--max-ticks",
        "1",
        "--no-metrics",
    ];
    let mut cmd = t.cmd(&args);
    let out = cmd.args(["--lease-ttl-seconds", "0"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--lease-ttl-seconds"));
    let missing = t.run(&args);
    assert_eq!(missing.status.code(), Some(2));
    let refused = t
        .cmd(&args)
        .env("LEASE_DSN", "postgres://127.0.0.1:0/db?sslmode=disable")
        .output()
        .unwrap();
    assert_eq!(refused.status.code(), Some(2));
    assert!(refused.stdout.is_empty());
    let error: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(error["error"], "PostgreSQL lease operation failed");
    assert!(!t.root.join("sources/calls.log").exists());
}
