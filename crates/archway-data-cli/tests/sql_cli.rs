//! `archway-data sql`, `tables` and `generations`: zero-dependency read-only inspection.
//! All data is synthetic.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use archway_data_ledger::{RawGeneration, SyncLedger};
use serde_json::{Value, json};

const SECRET: &str = "sk_test_SYNTHETIC_sqlcli_secret_0123456789";
const GEN: &str = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90";
const SPEC: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0";

/// Run `cmd` with piped output under a hard deadline. Both pipes are drained on reader
/// threads; on expiry the child is killed and reaped, the readers are joined and the test
/// panics with the captured stderr, so a hang fails fast instead of stalling the suite.
fn run_with_watchdog(mut cmd: Command, limit: Duration) -> std::process::Output {
    use std::io::Read;
    fn drain<R: Read + Send + 'static>(pipe: Option<R>) -> std::thread::JoinHandle<Vec<u8>> {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut buf);
            }
            buf
        })
    }
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let out = drain(child.stdout.take());
    let err = drain(child.stderr.take());
    let deadline = Instant::now() + limit;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let stdout = out.join().unwrap();
    let stderr = err.join().unwrap();
    let Some(status) = status else {
        panic!(
            "command exceeded its {limit:?} watchdog and was killed; stderr: {}",
            String::from_utf8_lossy(&stderr)
        );
    };
    std::process::Output {
        status,
        stdout,
        stderr,
    }
}

struct Fx {
    _tmp: tempfile::TempDir,
    root: PathBuf,
}

impl Fx {
    fn raw(&self, file: &str) -> PathBuf {
        self.root.join("work/duckdb").join(file)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_archway-data"));
        cmd.current_dir(&self.root)
            .env_clear()
            .env("SHOP_TOKEN", SECRET)
            .args(args);
        cmd
    }

    fn run(&self, args: &[&str]) -> Out {
        let out = self.command(args).output().unwrap();
        self.checked(args, out)
    }

    /// Like `run`, but killed and failed if it outlives `limit`.
    fn run_watched(&self, args: &[&str], limit: Duration) -> Out {
        let out = run_with_watchdog(self.command(args), limit);
        self.checked(args, out)
    }

    fn checked(&self, args: &[&str], out: std::process::Output) -> Out {
        let out = Out {
            code: out.status.code().unwrap(),
            stdout: String::from_utf8(out.stdout).unwrap(),
            stderr: String::from_utf8(out.stderr).unwrap(),
        };
        assert!(
            !out.stdout.contains(SECRET) && !out.stderr.contains(SECRET),
            "secret leaked: {args:?} {out:?}"
        );
        out
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert_eq!(out.code, 0, "{args:?} {out:?}");
        out.stdout
    }

    /// Run with `--format json` (appended unless already given).
    fn json(&self, args: &[&str]) -> Value {
        let mut args = args.to_vec();
        if !args.contains(&"--format") {
            args.extend(["--format", "json"]);
        }
        let stdout = self.ok(&args);
        assert_eq!(stdout.lines().count(), 1, "{stdout}");
        serde_json::from_str(&stdout).unwrap()
    }

    fn fail(&self, args: &[&str]) -> Value {
        let out = self.run(args);
        assert_eq!(out.code, 2, "{args:?} {out:?}");
        assert!(out.stdout.is_empty(), "{out:?}");
        serde_json::from_str(out.stderr.lines().last().unwrap()).unwrap()
    }
}

#[derive(Debug)]
struct Out {
    code: i32,
    stdout: String,
    stderr: String,
}

fn rest_connector(name: &str, provider: &str) -> Value {
    json!({
        "name": name, "kind": "rest_source", "provider": provider,
        "spec_path": format!("sources/{name}/source.rest.json"),
        "dataset_name": format!("src_{name}"), "database_filename": format!("{name}_raw.duckdb"),
        "schedule": {"interval_seconds": 3600}
    })
}

fn fixture() -> Fx {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let mut shop = rest_connector("shop", "shopify");
    shop["transform"] =
        json!({"dbt_package": "example", "analytics_database_filename": "shop_analytics.duckdb"});
    let connectors = [shop, rest_connector("pay", "stripe")];
    for c in &connectors {
        let name = c["name"].as_str().unwrap();
        let dir = root.join("sources").join(name);
        fs::create_dir_all(&dir).unwrap();
        let spec = json!({
            "schema": "archway.rest-source/1", "name": name, "base_url": "https://api.example.com",
            "auth": {"type": "bearer", "env": format!("{}_TOKEN", name.to_uppercase())},
            "streams": [{"name": "items", "path": "/items"}]
        });
        fs::write(dir.join("source.rest.json"), spec.to_string()).unwrap();
    }
    fs::create_dir_all(root.join("dbt")).unwrap();
    let python = root.join("opt/python");
    fs::create_dir_all(python.parent().unwrap()).unwrap();
    fs::write(&python, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&python, fs::Permissions::from_mode(0o755)).unwrap();
    let doc = json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "example-store",
        "work_root": root.join("work"),
        "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "dbt_packages_repo": root.join("dbt"),
        "dbt_python": python,
        "default_venv_python": python,
        "connectors": connectors,
    });
    fs::write(
        root.join("manifest.json"),
        serde_json::to_vec_pretty(&doc).unwrap(),
    )
    .unwrap();
    let raw = root.join("work/duckdb");
    fs::create_dir_all(&raw).unwrap();
    duckdb::Connection::open(raw.join("shop_raw.duckdb"))
        .unwrap()
        .execute_batch(&format!(
            "CREATE SCHEMA src_shop;
             CREATE TABLE src_shop.orders (id INTEGER, amount DECIMAL(18,4), note VARCHAR, placed DATE);
             INSERT INTO src_shop.orders VALUES
               (1, 10.5000, 'plain', DATE '2026-01-31'),
               (2, 0.0100, 'needs, \"quoting\"', DATE '2026-02-01'),
               (3, 1234567.8900, 'leak {SECRET} here', NULL);
             CREATE TABLE src_shop._archway_rest_state (k VARCHAR);
             CREATE TABLE main._archway_erasure_log (k VARCHAR);
             CREATE SCHEMA shop_fivetran;
             CREATE VIEW shop_fivetran.\"order\" AS SELECT id AS order_id, amount FROM src_shop.orders;
             CHECKPOINT;"
        ))
        .unwrap();
    duckdb::Connection::open(raw.join("pay_raw.duckdb"))
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA src_pay; CREATE TABLE src_pay.charges AS SELECT 1 AS id; CHECKPOINT;",
        )
        .unwrap();
    let analytics = root.join("work/analytics");
    fs::create_dir_all(&analytics).unwrap();
    duckdb::Connection::open(analytics.join("shop_analytics.duckdb"))
        .unwrap()
        .execute_batch("CREATE TABLE daily AS SELECT 42 AS answer; CHECKPOINT;")
        .unwrap();
    let ledger = SyncLedger::open(root.join("state")).unwrap();
    ledger
        .record_raw_generation(&RawGeneration {
            connector_name: "shop".into(),
            run_id: "sync-20260101T000000Z-00000001".into(),
            generation_sha256: GEN.into(),
            fingerprint: "1:2:3:4".into(),
            db_bytes: 12_288,
            source: "sync".into(),
            recorded_at_utc: "2026-01-01T00:00:00+00:00".into(),
            complete_sync_verified: true,
            account_id: Some("example.myshopify.com".into()),
            spec_sha256: Some(SPEC.into()),
        })
        .unwrap();
    drop(ledger);
    Fx { _tmp: tmp, root }
}

/// Every file below `root` with its bytes.
fn tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                out.insert(path.clone(), fs::read(&path).unwrap());
            } else {
                out.insert(path, Vec::new());
            }
        }
    }
    out
}

const SELECT: &str = "SELECT id, amount, note, placed FROM src_shop.orders ORDER BY id";

fn sql(format: &str) -> Vec<&str> {
    vec![
        "sql",
        "--manifest",
        "manifest.json",
        "--connector",
        "shop",
        "--query",
        SELECT,
        "--format",
        format,
    ]
}

// ---------------------------------------------------------------- sql

#[test]
fn sql_json_keeps_exact_decimals_and_scrubs_secrets() {
    let fx = fixture();
    let before = tree(&fx.root);
    let doc = fx.json(&sql("json"));
    assert_eq!(doc["status"], "ok");
    assert_eq!(doc["command"], "sql");
    assert_eq!(doc["connector"], "shop");
    assert_eq!(doc["database"], "raw");
    assert_eq!(doc["columns"], json!(["id", "amount", "note", "placed"]));
    assert_eq!(
        doc["rows"],
        json!([
            [1, "10.5000", "plain", "2026-01-31"],
            [2, "0.0100", "needs, \"quoting\"", "2026-02-01"],
            [3, "1234567.8900", "leak [REDACTED] here", null],
        ])
    );
    assert_eq!(doc["row_count"], 3);
    assert_eq!(doc["limit"], 100);
    assert_eq!(doc["truncated"], false);
    assert_eq!(tree(&fx.root), before, "sql wrote to disk");
}

#[test]
fn sql_defaults_to_the_table_format() {
    let fx = fixture();
    let mut args = sql("json");
    args.truncate(7);
    assert_eq!(fx.ok(&args), fx.ok(&sql("table")));
}

#[test]
fn sql_jsonl_emits_one_object_per_row() {
    let fx = fixture();
    let stdout = fx.ok(&sql("jsonl"));
    let rows: Vec<Value> = stdout
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(
        rows,
        [
            json!({"id": 1, "amount": "10.5000", "note": "plain", "placed": "2026-01-31"}),
            json!({"id": 2, "amount": "0.0100", "note": "needs, \"quoting\"", "placed": "2026-02-01"}),
            json!({"id": 3, "amount": "1234567.8900", "note": "leak [REDACTED] here", "placed": null}),
        ]
    );
    // Column order is preserved, not sorted.
    assert!(
        stdout
            .lines()
            .next()
            .unwrap()
            .starts_with("{\"id\":1,\"amount\"")
    );
}

#[test]
fn sql_duplicate_column_names_are_disambiguated_in_every_format() {
    let fx = fixture();
    // The second `a` cannot become `a_2` (a later column already has that name), and the
    // secret-named columns collide only after scrubbing.
    let query =
        format!("SELECT 1 AS a, 2 AS a, 3 AS a_2, 4 AS a, 5 AS \"{SECRET}\", 6 AS \"{SECRET}\"");
    let run = |format: &str| {
        fx.ok(&[
            "sql",
            "--manifest",
            "manifest.json",
            "--connector",
            "shop",
            "--query",
            &query,
            "--format",
            format,
        ])
    };
    let columns = ["a", "a_3", "a_2", "a_4", "[REDACTED]", "[REDACTED]_2"];
    let stdout = run("jsonl");
    assert_eq!(
        stdout,
        "{\"a\":1,\"a_3\":2,\"a_2\":3,\"a_4\":4,\"[REDACTED]\":5,\"[REDACTED]_2\":6}\n"
    );
    let doc: Value = serde_json::from_str(&run("json")).unwrap();
    assert_eq!(doc["columns"], json!(columns));
    assert_eq!(doc["rows"], json!([[1, 2, 3, 4, 5, 6]]));
    assert_eq!(
        run("csv"),
        "a,a_3,a_2,a_4,[REDACTED],[REDACTED]_2\r\n1,2,3,4,5,6\r\n"
    );
    assert_eq!(
        run("table").lines().nth(1).unwrap(),
        "| a | a_3 | a_2 | a_4 | [REDACTED] | [REDACTED]_2 |"
    );
}

#[test]
fn sql_csv_quotes_per_rfc_4180() {
    let fx = fixture();
    assert_eq!(
        fx.ok(&sql("csv")),
        "id,amount,note,placed\r\n\
         1,10.5000,plain,2026-01-31\r\n\
         2,0.0100,\"needs, \"\"quoting\"\"\",2026-02-01\r\n\
         3,1234567.8900,leak [REDACTED] here,\r\n"
    );
}

#[test]
fn sql_table_is_aligned() {
    let fx = fixture();
    let stdout = fx.ok(&sql("table"));
    let expected = "\
+----+--------------+----------------------+------------+
| id | amount       | note                 | placed     |
+----+--------------+----------------------+------------+
| 1  | 10.5000      | plain                | 2026-01-31 |
| 2  | 0.0100       | needs, \"quoting\"     | 2026-02-01 |
| 3  | 1234567.8900 | leak [REDACTED] here | NULL       |
+----+--------------+----------------------+------------+
(3 rows)
";
    assert_eq!(stdout, expected);
}

#[test]
fn sql_limit_is_clamped_and_reports_truncation() {
    let fx = fixture();
    let mut args = sql("json");
    args.extend(["--limit", "2"]);
    let doc = fx.json(&args);
    assert_eq!(doc["row_count"], 2);
    assert_eq!(doc["truncated"], true);
    assert_eq!(doc["limit"], 2);
    for (raw, effective) in [("0", 1), ("99999999", 10_000)] {
        let mut args = sql("json");
        args.extend(["--limit", raw]);
        assert_eq!(fx.json(&args)["limit"], effective, "{raw}");
    }
    let mut args = sql("table");
    args.extend(["--limit", "1"]);
    assert!(fx.ok(&args).ends_with("(1 row, truncated at --limit 1)\n"));
}

#[test]
fn sql_reads_fivetran_views_and_analytics_databases() {
    let fx = fixture();
    let doc = fx.json(&[
        "sql",
        "--manifest",
        "manifest.json",
        "--connector",
        "shop",
        "--query",
        "SELECT sum(amount) AS total FROM shop_fivetran.\"order\"",
    ]);
    assert_eq!(doc["rows"], json!([["1234578.4000"]]));
    let doc = fx.json(&[
        "sql",
        "--manifest",
        "manifest.json",
        "--connector",
        "shop",
        "--analytics",
        "--query",
        "SELECT answer FROM daily",
    ]);
    assert_eq!(doc["database"], "analytics");
    assert_eq!(doc["rows"], json!([[42]]));
    let e = fx.fail(&[
        "sql",
        "--manifest",
        "manifest.json",
        "--connector",
        "pay",
        "--analytics",
        "--query",
        "SELECT 1",
    ]);
    assert!(e["error"].as_str().unwrap().contains("no transform"), "{e}");
}

#[test]
fn sql_refuses_writes_files_and_settings_without_touching_the_database() {
    let fx = fixture();
    let before = tree(&fx.root);
    for query in [
        "DROP TABLE src_shop.orders",
        "DELETE FROM src_shop.orders",
        "INSERT INTO src_shop.orders VALUES (9, 1, 'x', NULL)",
        "CREATE TABLE src_shop.x AS SELECT 1",
        "COPY src_shop.orders TO 'out.csv'",
        "SELECT * FROM read_csv_auto('manifest.json')",
        "SELECT * FROM 'manifest.json'",
        "ATTACH 'other.duckdb' AS other",
        "SET enable_external_access = true",
        "PRAGMA database_list",
        "SELECT 1; DROP TABLE src_shop.orders",
        "INSTALL httpfs",
    ] {
        let e = fx.fail(&[
            "sql",
            "--manifest",
            "manifest.json",
            "--connector",
            "shop",
            "--query",
            query,
        ]);
        assert!(
            e["error"].as_str().unwrap().contains("read-only SELECT"),
            "{query}: {e}"
        );
    }
    assert_eq!(tree(&fx.root), before, "a refused query changed the disk");
    assert!(!fx.root.join("out.csv").exists());
}

#[test]
fn sql_refuses_symlinks_unknown_connectors_and_missing_databases() {
    let fx = fixture();
    let run = |connector: &str| {
        fx.fail(&[
            "sql",
            "--manifest",
            "manifest.json",
            "--connector",
            connector,
            "--query",
            "SELECT 1",
        ])
    };
    assert!(
        run("nope")["error"]
            .as_str()
            .unwrap()
            .contains("not declared")
    );
    let raw = fx.raw("pay_raw.duckdb");
    let moved = fx.root.join("elsewhere.duckdb");
    fs::rename(&raw, &moved).unwrap();
    assert!(
        run("pay")["error"]
            .as_str()
            .unwrap()
            .contains("does not exist")
    );
    symlink(&moved, &raw).unwrap();
    assert!(run("pay")["error"].as_str().unwrap().contains("symlink"));
    fs::remove_file(&raw).unwrap();
    fs::rename(&moved, &raw).unwrap();
    // A symlinked raw directory is refused too.
    let dir = fx.root.join("work/duckdb");
    let real = fx.root.join("real_duckdb");
    fs::rename(&dir, &real).unwrap();
    symlink(&real, &dir).unwrap();
    assert!(run("pay")["error"].as_str().unwrap().contains("symlink"));
}

#[test]
fn sql_errors_are_scrubbed_and_single_line() {
    let fx = fixture();
    let query = format!("SELECT * FROM src_shop.\"{SECRET}\"");
    let e = fx.fail(&[
        "sql",
        "--manifest",
        "manifest.json",
        "--connector",
        "shop",
        "--query",
        &query,
    ]);
    assert!(
        e["error"].as_str().unwrap().starts_with("query failed"),
        "{e}"
    );
}

// ---------------------------------------------------------------- tables

#[test]
fn tables_lists_user_tables_and_fivetran_views_but_never_internal_tables() {
    let fx = fixture();
    let before = tree(&fx.root);
    let doc = fx.json(&["tables", "--manifest", "manifest.json", "--format", "json"]);
    assert_eq!(doc["command"], "tables");
    assert_eq!(doc["status"], "ok");
    let rows: Vec<String> = doc["tables"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let text = |k: &str| t[k].as_str().unwrap().to_owned();
            format!(
                "{}|{}.{}|{}|{}|{}",
                text("connector"),
                text("schema"),
                text("name"),
                text("kind"),
                t["columns"],
                t["rows"]
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            "shop|shop_fivetran.order|view|2|3",
            "shop|src_shop.orders|table|4|3",
            "pay|src_pay.charges|table|1|1",
        ]
    );
    assert!(!doc.to_string().contains("_archway_"), "{doc}");
    assert_eq!(tree(&fx.root), before);

    let one = fx.json(&[
        "tables",
        "--manifest",
        "manifest.json",
        "--connector",
        "pay",
    ]);
    assert_eq!(one["tables"].as_array().unwrap().len(), 1);

    let text = fx.ok(&["tables", "--manifest", "manifest.json"]);
    let header = text.lines().nth(1).unwrap();
    for column in ["connector", "schema", "name", "kind", "columns", "rows"] {
        assert!(header.contains(column), "{text}");
    }
    assert!(
        text.contains("| shop      | shop_fivetran | order   | view  |"),
        "{text}"
    );
    assert!(!text.contains("_archway_"));
}

#[test]
fn tables_reports_missing_databases_without_failing_other_connectors() {
    let fx = fixture();
    fs::remove_file(fx.raw("pay_raw.duckdb")).unwrap();
    let doc = fx.json(&["tables", "--manifest", "manifest.json", "--format", "json"]);
    assert_eq!(doc["tables"].as_array().unwrap().len(), 2);
    assert_eq!(
        doc["skipped"],
        json!([{"connector": "pay", "reason": "database_missing"}])
    );
    assert!(!fx.raw("pay_raw.duckdb").exists());
}

#[test]
fn tables_fails_when_the_requested_connector_cannot_be_inspected() {
    let fx = fixture();
    let raw = fx.raw("pay_raw.duckdb");
    let moved = fx.root.join("elsewhere.duckdb");
    fs::rename(&raw, &moved).unwrap();
    let before = tree(&fx.root);
    let requested = |format: &str| {
        fx.fail(&[
            "tables",
            "--manifest",
            "manifest.json",
            "--connector",
            "pay",
            "--format",
            format,
        ])
    };
    for format in ["json", "table"] {
        let e = requested(format);
        let message = e["error"].as_str().unwrap();
        assert!(message.contains("pay"), "{e}");
        assert!(message.contains("database_missing"), "{e}");
    }
    symlink(&moved, &raw).unwrap();
    for format in ["json", "table"] {
        let e = requested(format);
        assert!(
            e["error"].as_str().unwrap().contains("symlink_refused"),
            "{e}"
        );
    }
    fs::remove_file(&raw).unwrap();
    assert_eq!(tree(&fx.root), before);
    // Without --connector the same database is only skipped, and the text says so.
    let text = fx.ok(&["tables", "--manifest", "manifest.json"]);
    assert!(text.contains("skipped pay: database_missing\n"), "{text}");
    assert!(
        text.ends_with("warning: 1 connector skipped; the listing is incomplete\n"),
        "{text}"
    );
    // A complete listing carries no warning.
    fs::rename(&moved, &raw).unwrap();
    let text = fx.ok(&["tables", "--manifest", "manifest.json"]);
    assert!(text.ends_with("(3 relations)\n"), "{text}");
    let doc = fx.json(&["tables", "--manifest", "manifest.json"]);
    assert_eq!(doc["truncated"], false);
    assert_eq!(doc["timed_out"], false);
}

#[test]
fn tables_says_when_the_listing_is_truncated() {
    let fx = fixture();
    let many: String = (0..1001)
        .map(|i| format!("CREATE TABLE src_pay.t{i:04} (id INTEGER);"))
        .collect();
    duckdb::Connection::open(fx.raw("pay_raw.duckdb"))
        .unwrap()
        .execute_batch(&format!("{many} CHECKPOINT;"))
        .unwrap();
    let args = [
        "tables",
        "--manifest",
        "manifest.json",
        "--connector",
        "pay",
    ];
    let doc = fx.json(&args);
    assert_eq!(doc["truncated"], true);
    assert_eq!(doc["tables"].as_array().unwrap().len(), 1000);
    let text = fx.ok(&args);
    assert!(
        text.ends_with(
            "(1000 relations)\nwarning: listing truncated at 1000 relations per database\n"
        ),
        "{}",
        &text[text.len().saturating_sub(200)..]
    );
}

#[test]
fn tables_stops_at_its_deadline_and_reports_the_timeout() {
    let fx = fixture();
    // Counting this view takes far longer than the three-second budget.
    duckdb::Connection::open(fx.raw("pay_raw.duckdb"))
        .unwrap()
        .execute_batch(
            "CREATE VIEW src_pay.slow AS
               SELECT a.range AS x FROM range(100000000) AS a, range(100000000) AS b;
             CREATE TABLE src_pay.zz_after AS SELECT 1 AS id;
             CHECKPOINT;",
        )
        .unwrap();
    let started = std::time::Instant::now();
    let out = fx.run_watched(
        &[
            "tables",
            "--manifest",
            "manifest.json",
            "--timeout-seconds",
            "3",
            "--format",
            "json",
        ],
        Duration::from_secs(30),
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(30));
    assert_eq!(out.code, 2, "{out:?}");
    let doc: Value = serde_json::from_str(&out.stdout).unwrap();
    assert_eq!(doc["status"], "timed_out");
    assert_eq!(doc["timed_out"], true);
    assert_eq!(doc["timeout_seconds"], 3);
    let rows = |name: &str| {
        doc["tables"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == name)
            .unwrap_or_else(|| panic!("{name}: {doc}"))["rows"]
            .clone()
    };
    // Counted before the deadline; the interrupted and the never-started counts are
    // unknown, not zero.
    assert_eq!(rows("orders"), 3);
    assert_eq!(rows("charges"), 1);
    assert_eq!(rows("slow"), Value::Null);
    assert_eq!(rows("zz_after"), Value::Null);

    let out = fx.run(&[
        "tables",
        "--manifest",
        "manifest.json",
        "--timeout-seconds",
        "3",
    ]);
    assert_eq!(out.code, 2, "{out:?}");
    assert!(
        out.stdout
            .ends_with("error: inspection timed out after 3s; the listing is incomplete\n"),
        "{out:?}"
    );
}

#[test]
fn tables_times_out_when_the_deadline_passes_during_the_final_count() {
    let fx = fixture();
    // The slow view is the last relation of the last database: every other count is
    // taken, and the budget runs out on the final one.
    duckdb::Connection::open(fx.raw("pay_raw.duckdb"))
        .unwrap()
        .execute_batch(
            "CREATE VIEW src_pay.zz_slow AS
               SELECT a.range AS x FROM range(100000000) AS a, range(100000000) AS b;
             CHECKPOINT;",
        )
        .unwrap();
    let out = fx.run_watched(
        &[
            "tables",
            "--manifest",
            "manifest.json",
            "--timeout-seconds",
            "3",
            "--format",
            "json",
        ],
        Duration::from_secs(30),
    );
    assert_eq!(out.code, 2, "{out:?}");
    let doc: Value = serde_json::from_str(&out.stdout).unwrap();
    assert_eq!(doc["status"], "timed_out");
    assert_eq!(doc["timed_out"], true);
    assert_eq!(doc["skipped"], json!([]));
    let tables = doc["tables"].as_array().unwrap();
    let (last, counted) = tables.split_last().unwrap();
    assert_eq!(last["name"], "zz_slow", "{doc}");
    assert_eq!(last["rows"], Value::Null);
    assert!(counted.iter().all(|t| t["rows"].is_i64()), "{doc}");

    // Restricted to that one connector, it is the only count left to fail.
    let out = fx.run_watched(
        &[
            "tables",
            "--manifest",
            "manifest.json",
            "--connector",
            "pay",
            "--timeout-seconds",
            "3",
        ],
        Duration::from_secs(30),
    );
    assert_eq!(out.code, 2, "{out:?}");
    assert!(
        out.stdout
            .ends_with("error: inspection timed out after 3s; the listing is incomplete\n"),
        "{out:?}"
    );
}

// ---------------------------------------------------------------- generations

#[test]
fn generations_reads_the_ledger_strictly_read_only() {
    let fx = fixture();
    let before = tree(&fx.root);
    let doc = fx.json(&[
        "generations",
        "--manifest",
        "manifest.json",
        "--format",
        "json",
    ]);
    assert_eq!(doc["command"], "generations");
    assert_eq!(
        doc["generations"],
        json!([{
            "connector": "shop",
            "generation_sha256": GEN,
            "generation_prefix": &GEN[..12],
            "complete_sync_verified": true,
            "account_id": "example.myshopify.com",
            "spec_sha256": SPEC,
            "spec_sha256_prefix": &SPEC[..12],
            "source": "sync",
            "run_id": "sync-20260101T000000Z-00000001",
            "db_bytes": 12288,
            "recorded_at_utc": "2026-01-01T00:00:00+00:00",
        }])
    );
    assert_eq!(doc["connectors_without_generation"], json!(["pay"]));
    let text = fx.ok(&["generations", "--manifest", "manifest.json"]);
    assert!(text.contains(&GEN[..12]) && !text.contains(GEN), "{text}");
    assert!(text.contains("| shop "), "{text}");
    assert!(text.contains("| true "), "{text}");
    let none = fx.json(&[
        "generations",
        "--manifest",
        "manifest.json",
        "--connector",
        "pay",
    ]);
    assert_eq!(none["generations"], json!([]));
    let limited = fx.json(&["generations", "--manifest", "manifest.json", "--limit", "0"]);
    assert_eq!(limited["limit"], 1);
    assert_eq!(tree(&fx.root), before, "generations wrote to disk");
}

#[test]
fn generations_never_creates_a_missing_ledger() {
    let fx = fixture();
    fs::remove_dir_all(fx.root.join("state")).unwrap();
    let e = fx.fail(&["generations", "--manifest", "manifest.json"]);
    assert!(e["error"].as_str().unwrap().contains("ledger"), "{e}");
    assert!(!fx.root.join("state").exists());
}
