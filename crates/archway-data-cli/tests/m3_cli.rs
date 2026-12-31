//! End-to-end tests for the M3 CLI surface, run against the compiled binary with a synthetic
//! tenant (fake credentials, a stub interpreter that is never executed, DuckDB fixtures
//! built in the test):
//!
//! * `publish --live` failure modes: missing credentials, malformed credential documents, a
//!   REST catalog over a local warehouse and an unreachable Postgres — each with the right
//!   exit code and no secret in any output.
//! * compiled-DAG `skip_if_unchanged`: the second `transform` on unchanged inputs is skipped
//!   and `--no-skip-unchanged` forces a rebuild.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const BIN: &str = env!("CARGO_BIN_EXE_archway-data");
const PG_PASSWORD: &str = "m3-cli-fake-pg-password-4b1e";
const BQ_SECRET: &str = "m3-cli-fake-bq-client-secret-90d3";
const ICEBERG_SECRET: &str = "m3-cli-fake-s3-secret-c27a";
const CATALOG_TOKEN: &str = "m3-cli-fake-catalog-token-1f6d";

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

impl Tenant {
    fn new() -> Tenant {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let python = root.join("stub-python");
        fs::write(&python, "#!/bin/sh\nexit 9\n").unwrap();
        fs::set_permissions(&python, fs::Permissions::from_mode(0o755)).unwrap();
        fs::create_dir_all(root.join("sources")).unwrap();
        fs::write(root.join("sources/source.py"), "raise SystemExit(9)\n").unwrap();
        fs::create_dir_all(root.join("dbt_repo/m3_orders/models")).unwrap();
        fs::write(
            root.join("dbt_repo/m3_orders/dbt_project.yml"),
            "name: m3_orders\n",
        )
        .unwrap();
        fs::write(root.join("dbt_repo/m3_orders/models/stg.sql"), "select 1\n").unwrap();
        let local_warehouse = root.join("iceberg");
        let connector = |name: &str, destination: Value| {
            json!({
                "name": name, "kind": "dlt_source", "provider": "dlt_source", "consumer_id": "m3-cli",
                "account_id": format!("{name}-1"), "pipeline_name": format!("p_{name}"), "dataset_name": "src_m3",
                "database_filename": format!("{name}.duckdb"), "required_env": [],
                "schedule": {"interval_seconds": 900}, "timeout_seconds": 60,
                "source": {"entrypoint": {"mode": "script", "path": root.join("sources/source.py")},
                           "args_template": ["--db", "{database_path}", "--result", "{result_path}"],
                           "probe_args": ["--probe"], "readonly_asserted": true},
                "destination": destination,
            })
        };
        let mut orders = connector(
            "orders_feed",
            json!({"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"}),
        );
        orders["transform"] = json!({"dbt_package": "m3_orders", "analytics_database_filename": "m3_analytics.duckdb",
                                     "use_compiled_dag": true, "raw_attach_alias": "raw_src"});
        let doc = json!({
            "schema": "archway.sync-manifest/2", "merchant_id": "m3-cli", "store_timezone": "UTC",
            "work_root": root.join("work"), "state_root": root.join("state"), "receipt_dir": root.join("receipts"),
            "dbt_packages_repo": root.join("dbt_repo"), "dbt_python": python, "default_venv_python": python, "max_parallel_connectors": 1,
            "destination": {"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"},
            "connectors": [
                orders,
                connector("remote_pg", json!({"kind": "postgres", "dsn_env": "M3_WAREHOUSE_DSN", "schema_prefix": "m3"})),
                connector("remote_bq", json!({"kind": "bigquery", "project": "synthetic-proj", "location": "US",
                                              "credential_env": "M3_BQ_CREDENTIALS"})),
                connector("remote_lake", json!({"kind": "iceberg", "catalog_uri": "https://catalog.example.com/api",
                                                "warehouse": "s3://lake-bucket/warehouse",
                                                "credential_env": "M3_ICEBERG_CREDENTIALS"})),
                connector("rest_over_local", json!({"kind": "iceberg", "catalog_uri": "https://catalog.example.com/api",
                                                    "warehouse": local_warehouse,
                                                    "credential_env": "M3_ICEBERG_CREDENTIALS"})),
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

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(BIN);
        cmd.args(args)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &self.root);
        cmd
    }

    fn m(&self) -> &str {
        self.manifest.to_str().unwrap()
    }

    /// Synthetic source DuckDB for publish tests.
    fn source_db(&self) -> PathBuf {
        let path = self.root.join("source.duckdb");
        if !path.exists() {
            let conn = duckdb::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE orders (id INTEGER, amount DECIMAL(12,2));
                 INSERT INTO orders VALUES (1, 10.50), (2, 3.25);",
            )
            .unwrap();
        }
        path
    }

    fn publish(&self, connector: &str, env: &[(&str, &str)]) -> Output {
        let source = self.source_db();
        let mut cmd = self.command(&[
            "publish",
            "--manifest",
            self.m(),
            "--connector",
            connector,
            "--source-db",
            source.to_str().unwrap(),
            "--live",
        ]);
        for (k, v) in env {
            cmd.env(k, v);
        }
        cmd.output().unwrap()
    }

    fn raw_db(&self) -> PathBuf {
        self.root.join("work/duckdb/orders_feed.duckdb")
    }

    fn seed_raw(&self) {
        fs::create_dir_all(self.raw_db().parent().unwrap()).unwrap();
        let con = duckdb::Connection::open(self.raw_db()).unwrap();
        con.execute_batch(
            "CREATE SCHEMA src_m3; CREATE TABLE src_m3.orders (id VARCHAR, amount DECIMAL(18,2));
             INSERT INTO src_m3.orders VALUES ('o1', 4.00), ('o2', 6.00); CHECKPOINT;",
        )
        .unwrap();
    }

    /// An SP1-shaped deterministic compiled DAG whose package hash matches the package on disk.
    fn write_dag(&self, cache_key: &str) {
        let pkg = self.root.join("dbt_repo/m3_orders");
        let mut lines = String::new();
        for rel in ["dbt_project.yml", "models/stg.sql"] {
            lines.push_str(&format!(
                "{rel}:{}\n",
                sha_hex(&fs::read(pkg.join(rel)).unwrap())
            ));
        }
        let node = |name: &str, materialized: &str, sql: &str, promote: bool| {
            json!({"unique_id": format!("model.m3_orders.{name}"), "name": name, "alias": name, "schema": "main",
                   "materialized": materialized, "compiled_sql": sql, "sql_sha256": sha_hex(sql.as_bytes()),
                   "promote_to_table": promote})
        };
        let dag = json!({
            "schema": "archway.compiled-dag/1", "cache_key": cache_key, "dbt_package": "m3_orders",
            "dbt_package_sha256": sha_hex(lines.as_bytes()), "duckdb_version": "1.4.4",
            "raw_attach_alias": "raw_src", "standalone_analytics_db": true,
            "nodes": [
                node("stg_orders", "view", r#"SELECT id, amount FROM "raw_src"."src_m3"."orders""#, true),
                node("fct_orders", "table", r#"SELECT count(*) AS cnt, sum(amount) AS total FROM "m3_analytics"."main"."stg_orders""#, false),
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
    }

    fn transform(&self, extra: &[&str]) -> Value {
        let mut args = vec![
            "transform",
            "--manifest",
            self.m(),
            "--connector",
            "orders_feed",
        ];
        args.extend_from_slice(extra);
        let out = self.command(&args).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        stdout_json(&out)["transform"].clone()
    }
}

fn stdout_json(out: &Output) -> Value {
    let text = String::from_utf8_lossy(&out.stdout);
    serde_json::from_str(text.trim()).unwrap_or_else(|e| panic!("bad stdout json ({e}): {text}"))
}

fn stderr_json(out: &Output) -> Value {
    let text = String::from_utf8_lossy(&out.stderr);
    let line = text.lines().last().unwrap_or_default();
    serde_json::from_str(line).unwrap_or_else(|e| panic!("bad stderr json ({e}): {text}"))
}

fn assert_no_secrets(out: &Output) {
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    for secret in [PG_PASSWORD, BQ_SECRET, ICEBERG_SECRET, CATALOG_TOKEN] {
        assert!(!all.contains(secret), "secret leaked: {all}");
    }
}

/// Exit code, diagnostic code and an empty stdout for a failed publish.
fn failed(out: &Output, code: i32, diagnostic: &str) {
    assert_no_secrets(out);
    assert_eq!(
        out.status.code(),
        Some(code),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty());
    let err = stderr_json(out);
    assert_eq!(err["status"], "error");
    assert_eq!(err["command"], "publish");
    assert_eq!(err["diagnostic_code"], diagnostic, "{err}");
}

fn journal_dir(t: &Tenant) -> PathBuf {
    t.root.join("state/publish-journals")
}

fn is_empty_or_absent(dir: &Path) -> bool {
    fs::read_dir(dir).map_or(true, |mut d| d.next().is_none())
}

#[test]
fn live_publish_missing_credentials_exit_3() {
    let t = Tenant::new();
    for connector in ["remote_pg", "remote_bq", "remote_lake"] {
        failed(&t.publish(connector, &[]), 3, "missing_credentials");
        // Empty values count as missing.
        failed(
            &t.publish(
                connector,
                &[
                    ("M3_WAREHOUSE_DSN", ""),
                    ("M3_BQ_CREDENTIALS", ""),
                    ("M3_ICEBERG_CREDENTIALS", ""),
                ],
            ),
            3,
            "missing_credentials",
        );
    }
    assert!(
        is_empty_or_absent(&journal_dir(&t)),
        "no journal before credentials are known"
    );
}

#[test]
fn live_publish_invalid_credential_documents_exit_2() {
    let t = Tenant::new();
    // BigQuery: not JSON at all (the raw value is still scrubbed).
    let raw = format!("client_secret={BQ_SECRET} not-json");
    let out = t.publish("remote_bq", &[("M3_BQ_CREDENTIALS", &raw)]);
    failed(&out, 2, "destination_config_invalid");
    // BigQuery: JSON, but not a credential document the OAuth2 exchange accepts.
    let doc = json!({"type": "authorized_user", "client_secret": BQ_SECRET}).to_string();
    let out = t.publish("remote_bq", &[("M3_BQ_CREDENTIALS", &doc)]);
    failed(&out, 2, "destination_config_invalid");

    // Remote Iceberg: not JSON, then JSON with an unknown key.
    let raw = format!("{{ s3_secret_access_key: {ICEBERG_SECRET}");
    let out = t.publish("remote_lake", &[("M3_ICEBERG_CREDENTIALS", &raw)]);
    failed(&out, 2, "destination_config_invalid");
    let doc = json!({"s3_secret_access_key": ICEBERG_SECRET, "catalog_token": CATALOG_TOKEN,
                     "unexpected": true})
    .to_string();
    let out = t.publish("remote_lake", &[("M3_ICEBERG_CREDENTIALS", &doc)]);
    failed(&out, 2, "destination_config_invalid");
    // Valid document lacking the S3 key pair.
    let doc = json!({"catalog_token": CATALOG_TOKEN}).to_string();
    let out = t.publish("remote_lake", &[("M3_ICEBERG_CREDENTIALS", &doc)]);
    failed(&out, 2, "destination_config_invalid");
}

#[test]
fn live_publish_malformed_postgres_dsn_exit_2_without_password() {
    let t = Tenant::new();
    let dsn = format!("mysql://loader:{PG_PASSWORD}@127.0.0.1:1/wh");
    let out = t.publish("remote_pg", &[("M3_WAREHOUSE_DSN", &dsn)]);
    failed(&out, 2, "destination_config_invalid");
}

/// Query options the driver rejects are permanent configuration errors (exit 2),
/// never the retryable transport failure, and their diagnostics carry no DSN text.
#[test]
fn live_publish_invalid_postgres_query_options_exit_2_without_password() {
    let t = Tenant::new();
    for option in ["sslmode=invalid", "connect_timeout=abc"] {
        let dsn = format!("postgres://loader:{PG_PASSWORD}@127.0.0.1:1/wh?{option}");
        let out = t.publish("remote_pg", &[("M3_WAREHOUSE_DSN", &dsn)]);
        failed(&out, 2, "destination_config_invalid");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!stderr.contains(&dsn), "{option}: DSN leaked: {stderr}");
        assert!(
            !stderr.contains(option),
            "{option}: option echoed: {stderr}"
        );
    }
}

#[test]
fn live_publish_rest_catalog_over_local_warehouse_fails_closed_exit_3() {
    let t = Tenant::new();
    let doc = json!({"catalog_token": CATALOG_TOKEN, "s3_access_key_id": "TESTACCESSKEY0001",
                     "s3_secret_access_key": ICEBERG_SECRET})
    .to_string();
    let out = t.publish("rest_over_local", &[("M3_ICEBERG_CREDENTIALS", &doc)]);
    failed(&out, 3, "destination_transport_unavailable");
    assert!(
        !t.root.join("iceberg").exists(),
        "a remote catalog must never fall back to a local commit"
    );
    assert!(is_empty_or_absent(&journal_dir(&t)));
}

#[test]
fn live_publish_unreachable_postgres_exit_1_without_dsn_password() {
    let t = Tenant::new();
    let dsn = format!("postgres://loader:{PG_PASSWORD}@127.0.0.1:1/wh?sslmode=require");
    let out = t.publish("remote_pg", &[("M3_WAREHOUSE_DSN", &dsn)]);
    failed(&out, 1, "destination_transport_failed");
}

#[test]
fn publish_without_live_keeps_remote_destinations_preflight_only() {
    let t = Tenant::new();
    let source = t.source_db();
    let dsn = format!("postgres://loader:{PG_PASSWORD}@127.0.0.1:1/wh?sslmode=require");
    let out = t
        .command(&[
            "publish",
            "--manifest",
            t.m(),
            "--connector",
            "remote_pg",
            "--source-db",
            source.to_str().unwrap(),
        ])
        .env("M3_WAREHOUSE_DSN", &dsn)
        .output()
        .unwrap();
    failed(&out, 3, "destination_transport_unavailable");
}

#[test]
fn transform_skips_unchanged_inputs_until_forced() {
    let t = Tenant::new();
    t.seed_raw();
    t.write_dag("m3key");

    let first = t.transform(&[]);
    assert_eq!(first["status"], "ok", "{first}");
    assert_eq!(first["skipped_unchanged"], false, "{first}");
    assert_eq!(first["models_executed"], 2, "{first}");
    assert!(first.get("stamp_warning").is_none(), "{first}");
    for key in [
        "transform_mode",
        "engine",
        "cache_key",
        "dbt_package",
        "dbt_package_sha256",
        "output_db",
        "model_names",
        "tables_created",
        "views_created",
        "dag_elapsed_ms",
        "elapsed_ms",
    ] {
        assert!(first.get(key).is_some(), "missing {key}: {first}");
    }

    let second = t.transform(&[]);
    assert_eq!(second["status"], "ok", "{second}");
    assert_eq!(second["skipped_unchanged"], true, "{second}");
    assert_eq!(second["models_executed"], 0, "{second}");
    assert_eq!(second["output_db"], first["output_db"]);

    let forced = t.transform(&["--no-skip-unchanged"]);
    assert_eq!(forced["skipped_unchanged"], false, "{forced}");
    assert_eq!(forced["models_executed"], 2, "{forced}");

    // New raw rows invalidate the stamp: the next default run rebuilds.
    let con = duckdb::Connection::open(t.raw_db()).unwrap();
    con.execute_batch("INSERT INTO src_m3.orders VALUES ('o3', 1.00); CHECKPOINT;")
        .unwrap();
    drop(con);
    let changed = t.transform(&[]);
    assert_eq!(changed["skipped_unchanged"], false, "{changed}");
    assert_eq!(changed["models_executed"], 2, "{changed}");
}

#[test]
fn help_text_names_live_transports_without_internal_codenames() {
    let t = Tenant::new();
    let out = t.command(&["publish", "--help"]).output().unwrap();
    let help = String::from_utf8_lossy(&out.stdout);
    assert!(help.contains("--live"), "{help}");
    assert!(help.contains("Postgres") && help.contains("BigQuery") && help.contains("Iceberg"));
    for cmd in ["sync", "daemon"] {
        let out = t.command(&[cmd, "--help"]).output().unwrap();
        let help = String::from_utf8_lossy(&out.stdout);
        assert!(help.contains("--no-skip-unchanged"), "{cmd}: {help}");
        assert!(!help.contains("SP1"), "{cmd}: {help}");
    }
}
