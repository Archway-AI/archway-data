#![forbid(unsafe_code)]
//! `archway-data verify-contents`: a read-only content and key-uniqueness receipt over a
//! real native sync, with exit 1 for injected anomalies and exit 2 for unsafe inputs.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use duckdb::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MANIFEST: &str = "store-manifest.json";
const PII: [&str; 2] = ["buyer-one@example.invalid", "Pat Privatebuyer"];
/// Values that are keys or non-monetary attributes: they must never be printed.
const PRIVATE_NUMBERS: [&str; 2] = ["987654321", "555123456"];

fn command(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .env_clear()
        .current_dir(root)
        .env("PATH", "")
        .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
        .args(args)
        .output()
        .unwrap()
}

fn cli(root: &Path, args: &[&str], code: i32) -> (Value, String) {
    let output = command(root, args);
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(
        output.status.code(),
        Some(code),
        "{args:?} {stdout} {stderr}"
    );
    let text = if stdout.is_empty() { stderr } else { stdout };
    (serde_json::from_str(&text).unwrap(), text)
}

fn orders() -> Value {
    json!({"orders": [
        {"id": 1, "email": PII[0], "currency": "USD", "total_price": 10.25},
        {"id": 2, "email": PII[1], "currency": "USD", "total_price": 0.5},
        {"id": 3, "email": "buyer-three@example.invalid", "currency": "EUR", "total_price": 7}
    ]})
}

fn history() -> Value {
    json!({"history": [
        {"id": 1, "_fivetran_start": "2026-01-01T00:00:00Z", "_fivetran_end": "2026-02-01T00:00:00Z",
         "_fivetran_active": false, "name": PII[1]},
        {"id": 1, "_fivetran_start": "2026-02-01T00:00:00Z", "_fivetran_end": "9999-12-31T00:00:00Z",
         "_fivetran_active": true, "name": PII[1]}
    ]})
}

/// Native SCD2 customers: the status of customer 1 changes with each `version`.
fn customers(version: u64) -> Value {
    let status = ["open", "paid", "open"][(version as usize).min(2)];
    json!({"customers": [
        {"id": 1, "email": PII[0], "status": status},
        {"id": 2, "email": "buyer-two@example.invalid", "status": "open"}
    ]})
}

fn body(path: &str, version: u64) -> Value {
    match path {
        "/history" => history(),
        "/customers" => customers(version),
        "/ledger" => json!({"rows": [{"amount": 987_654_321, "note": "ledger"}]}),
        "/metafields" => json!({"rows": [{"id": 1, "namespace": "custom", "value": 555_123_456}]}),
        "/precise" => {
            json!({"rows": [{"id": 1, "amount": "0.000001"}, {"id": 2, "amount": "0.000001"}]})
        }
        "/lossy" => json!({"rows": [{"id": 1, "amount": "0.0000005"}, {"id": 2, "amount": "1.5"}]}),
        "/garbage" => json!({"rows": [{"id": 1, "amount": "not-a-number"}]}),
        "/refunds" => json!({"rows": [{"id": 11, "amount": "2.50"}]}),
        "/order_sales_agreements" => json!({"rows": [
            {"id": 21, "reason": "order", "sales": [{"id": 31, "quantity": 1}, {"id": 32, "quantity": 2}]}
        ]}),
        _ => orders(),
    }
}

fn serve(version: Arc<AtomicU64>) -> String {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    thread::spawn(move || {
        for socket in listener.incoming() {
            let Ok(mut socket) = socket else { break };
            let mut lines = BufReader::new(&socket).lines();
            let Some(Ok(head)) = lines.next() else {
                continue;
            };
            while lines.next().is_some_and(|l| l.is_ok_and(|l| !l.is_empty())) {}
            let path = head
                .split(' ')
                .nth(1)
                .unwrap_or("/")
                .split('?')
                .next()
                .unwrap_or("/");
            let body = body(path, version.load(Ordering::SeqCst)).to_string();
            let _ = write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    url
}

struct Project {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    version: Arc<AtomicU64>,
}

impl std::ops::Deref for Project {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.root
    }
}

fn project() -> Project {
    project_with(&[])
}

/// The base `orders` + Fivetran-shaped `customer_history` source plus `extra` streams
/// (`customers` is native SCD2; the others are keyed by `id`, `ledger` by `amount`).
fn project_with(extra: &[&str]) -> Project {
    let version = Arc::new(AtomicU64::new(0));
    let url = serve(Arc::clone(&version));
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    cli(&root, &["init", "--dir", "."], 0);
    let mut streams = vec![
        json!({"name": "orders", "path": "/orders", "records_path": "orders",
               "primary_key": ["id"], "write_disposition": "merge"}),
        json!({"name": "customer_history", "path": "/history", "records_path": "history",
               "primary_key": ["id", "_fivetran_start"], "write_disposition": "merge"}),
    ];
    for name in extra {
        streams.push(match *name {
            "customers" => json!({"name": "customers", "path": "/customers",
                "records_path": "customers", "primary_key": ["id"], "write_disposition": "scd2"}),
            "ledger" => json!({"name": "ledger", "path": "/ledger", "records_path": "rows",
                "primary_key": ["amount"], "write_disposition": "merge"}),
            "order_sales_agreements" => json!({"name": "order_sales_agreements",
                "path": "/order_sales_agreements", "records_path": "rows",
                "primary_key": ["id"], "write_disposition": "merge",
                "child_tables": [{"name": "order_sales", "array_path": "sales",
                    "parent_fk_column": "agreement_id",
                    "primary_key": ["agreement_id", "_archway_array_index"]}]}),
            other => json!({"name": other, "path": format!("/{other}"), "records_path": "rows",
                "primary_key": ["id"], "write_disposition": "merge"}),
        });
    }
    let spec = json!({
        "schema": "archway.rest-source/2", "name": "shop", "base_url": url, "streams": streams
    });
    fs::write(root.join("source.json"), spec.to_string()).unwrap();
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"] = json!([{
        "name": "shop", "kind": "rest_source", "spec_path": "source.json",
        "dataset_name": "src_shop", "database_filename": "shop.duckdb",
        "schedule": {"interval_seconds": 600},
        "destination": {"kind": "duckdb"}
    }]);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    let project = Project {
        _tmp: tmp,
        root,
        version,
    };
    sync(&project);
    project
}

fn sync(project: &Project) {
    let (synced, _) = cli(project, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
}

fn raw(root: &Path) -> PathBuf {
    root.join("work/duckdb/shop.duckdb")
}

fn sha256(path: &Path) -> String {
    format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
}

fn verify(root: &Path, code: i32) -> (Value, String) {
    verify_with(root, &["verify-contents", "--manifest", MANIFEST], code)
}

/// Run `args`, require `code`, an unchanged database and no private value on stdout or
/// stderr.
fn verify_with(root: &Path, args: &[&str], code: i32) -> (Value, String) {
    let before = sha256(&raw(root));
    let output = command(root, args);
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    for secret in PII.iter().chain(&PRIVATE_NUMBERS) {
        assert!(
            !stdout.contains(secret) && !stderr.contains(secret),
            "{secret} leaked: {stdout} {stderr}"
        );
    }
    assert_eq!(
        output.status.code(),
        Some(code),
        "{args:?} {stdout} {stderr}"
    );
    let text = if stdout.is_empty() { stderr } else { stdout };
    let result = (serde_json::from_str(&text).unwrap(), text);
    assert_eq!(
        sha256(&raw(root)),
        before,
        "verify-contents wrote the database"
    );
    assert!(!root.join("work/duckdb/shop.duckdb.wal").exists());
    for secret in PII {
        assert!(!result.1.contains(secret), "{secret} leaked: {}", result.1);
    }
    result
}

fn table<'v>(receipt: &'v Value, name: &str) -> &'v Value {
    receipt["connectors"][0]["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["table"] == name)
        .unwrap_or_else(|| panic!("{name}: {receipt}"))
}

fn mutate(root: &Path, sql: &str) {
    Connection::open(raw(root))
        .unwrap()
        .execute_batch(&format!("{sql}; CHECKPOINT;"))
        .unwrap();
}

#[test]
fn a_clean_sync_verifies_reproducibly_without_touching_the_database() {
    let root = project();
    let (receipt, text) = verify(&root, 0);
    assert_eq!(receipt["schema"], "archway.content-verification/1");
    assert_eq!(receipt["status"], "ok", "{receipt}");
    let shop = &receipt["connectors"][0];
    assert_eq!(shop["connector"], "shop");
    assert_eq!(shop["dataset_name"], "src_shop");
    assert_eq!(shop["db_sha256"], sha256(&raw(&root)));
    assert_eq!(shop["generation_sha256"], shop["db_sha256"]);
    assert_eq!(shop["generation_matches"], true);

    let orders = table(&receipt, "orders");
    assert_eq!(orders["row_count"], 3);
    assert_eq!(orders["primary_key_columns"], json!(["id"]));
    assert_eq!(orders["primary_key_source"], "spec");
    assert_eq!(orders["duplicate_pk_rows"], 0);
    let history = table(&receipt, "customer_history");
    assert_eq!(history["scd2_multiple_active_rows"], 0);
    assert_eq!(history["scd2_overlap_rows"], 0);

    // Verifying again is byte-identical.
    let (_, again) = verify(&root, 0);
    assert_eq!(text, again);

    // An identical re-sync keeps every table's content digest.
    let digests = |r: &Value| {
        r["connectors"][0]["tables"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| (t["table"].clone(), t["content_sha256"].clone()))
            .collect::<Vec<_>>()
    };
    let (resynced, _) = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(resynced["connectors"][0]["status"], "ok", "{resynced}");
    let (after, _) = verify(&root, 0);
    assert_eq!(digests(&receipt), digests(&after));

    // Pretty output carries the same receipt.
    let (pretty, pretty_text) = cli(
        &root,
        &[
            "verify-contents",
            "--manifest",
            MANIFEST,
            "--connector",
            "shop",
            "--pretty",
        ],
        0,
    );
    assert!(pretty_text.contains("\n  "));
    assert_eq!(pretty, after);
}

#[test]
fn money_totals_are_exact_decimal_strings_per_currency() {
    let root = project();
    let (receipt, _) = verify(&root, 0);
    let totals: Vec<(String, String, String)> = table(&receipt, "orders")["monetary_totals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["column"].as_str().unwrap().to_owned(),
                m["currency"].as_str().unwrap().to_owned(),
                m["total"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let expected = [
        ("total_price", "EUR", "7.000000"),
        ("total_price", "USD", "10.750000"),
    ]
    .map(|(a, b, c)| (a.to_owned(), b.to_owned(), c.to_owned()));
    assert_eq!(totals, expected);
}

#[test]
fn an_injected_duplicate_primary_key_exits_1() {
    let root = project();
    mutate(
        &root,
        "INSERT INTO src_shop.orders SELECT * FROM src_shop.orders WHERE id = 1",
    );
    let (receipt, _) = verify(&root, 1);
    assert_eq!(receipt["status"], "anomaly");
    let orders = table(&receipt, "orders");
    assert_eq!(orders["duplicate_pk_rows"], 1);
    assert_eq!(orders["status"], "anomaly");
    assert_eq!(receipt["connectors"][0]["generation_matches"], false);
}

#[test]
fn injected_scd2_anomalies_exit_1() {
    let root = project();
    mutate(
        &root,
        "UPDATE src_shop.customer_history SET _fivetran_active = true",
    );
    let (receipt, _) = verify(&root, 1);
    let history = table(&receipt, "customer_history");
    assert_eq!(history["scd2_multiple_active_rows"], 1);
    assert_eq!(history["status"], "anomaly");

    let root = project();
    mutate(
        &root,
        "UPDATE src_shop.customer_history SET _fivetran_end = '2026-03-01T00:00:00Z'
         WHERE _fivetran_start = '2026-01-01T00:00:00Z'",
    );
    let (receipt, _) = verify(&root, 1);
    let history = table(&receipt, "customer_history");
    assert_eq!(history["scd2_multiple_active_rows"], 0);
    assert_eq!(history["scd2_overlap_rows"], 1);
    assert_eq!(receipt["status"], "anomaly");
}

#[test]
fn symlinked_missing_or_wal_databases_exit_2_without_writing() {
    let root = project();
    let db = raw(&root);
    let before = sha256(&db);

    let wal = root.join("work/duckdb/shop.duckdb.wal");
    fs::write(&wal, b"pending").unwrap();
    let (error, _) = cli(&root, &["verify-contents", "--manifest", MANIFEST], 2);
    assert!(error["error"].as_str().unwrap().contains("WAL"), "{error}");
    assert_eq!(fs::read(&wal).unwrap(), b"pending");
    fs::remove_file(&wal).unwrap();

    let moved = root.join("elsewhere.duckdb");
    fs::rename(&db, &moved).unwrap();
    cli(&root, &["verify-contents", "--manifest", MANIFEST], 2);
    assert!(!db.exists(), "a missing database was created");
    symlink(&moved, &db).unwrap();
    cli(&root, &["verify-contents", "--manifest", MANIFEST], 2);
    fs::remove_file(&db).unwrap();
    fs::rename(&moved, &db).unwrap();
    assert_eq!(sha256(&db), before);

    cli(
        &root,
        &[
            "verify-contents",
            "--manifest",
            MANIFEST,
            "--connector",
            "nope",
        ],
        2,
    );
    verify(&root, 0);
}

fn connector(receipt: &Value) -> &Value {
    &receipt["connectors"][0]
}

#[test]
fn a_real_native_scd2_history_across_entity_updates_verifies() {
    let project = project_with(&["customers"]);
    for version in 1..=2 {
        project.version.store(version, Ordering::SeqCst);
        sync(&project);
    }
    let (receipt, _) = verify(&project, 0);
    assert_eq!(receipt["status"], "ok", "{receipt}");
    let customers = table(&receipt, "customers");
    assert_eq!(customers["status"], "ok", "{customers}");
    assert_eq!(customers["scd2_layout"], "archway");
    // open -> paid -> open for customer 1, one version of customer 2.
    assert_eq!(customers["row_count"], 4, "{customers}");
    assert_eq!(customers["scd2_business_key_columns"], json!(["id"]));
    assert_eq!(
        customers["primary_key_columns"],
        json!(["id", "_archway_valid_from"])
    );
    assert_eq!(customers["duplicate_pk_rows"], 0);
    assert_eq!(customers["null_pk_rows"], 0);
    assert_eq!(customers["scd2_multiple_active_rows"], 0);
    assert_eq!(customers["scd2_overlap_rows"], 0);
    assert_eq!(customers["scd2_invalid_interval_rows"], 0);
    assert_eq!(connector(&receipt)["generation_matches"], true);
}

#[test]
fn native_scd2_duplicate_versions_multiple_active_rows_and_overlaps_exit_1() {
    let setup = || {
        let project = project_with(&["customers"]);
        project.version.store(1, Ordering::SeqCst);
        sync(&project);
        project
    };
    let project = setup();
    mutate(
        &project,
        "INSERT INTO src_shop.customers SELECT * FROM src_shop.customers WHERE id = 2",
    );
    let (receipt, _) = verify(&project, 1);
    let customers = table(&receipt, "customers");
    assert_eq!(customers["duplicate_pk_rows"], 1, "{customers}");
    assert_eq!(customers["status"], "anomaly");

    let project = setup();
    mutate(
        &project,
        "UPDATE src_shop.customers SET _archway_is_current = true",
    );
    let (receipt, _) = verify(&project, 1);
    let customers = table(&receipt, "customers");
    assert_eq!(customers["scd2_multiple_active_rows"], 1, "{customers}");
    assert_eq!(customers["status"], "anomaly");

    let project = setup();
    mutate(
        &project,
        "UPDATE src_shop.customers SET _archway_valid_to = NULL",
    );
    let (receipt, _) = verify(&project, 1);
    let customers = table(&receipt, "customers");
    assert_eq!(customers["scd2_overlap_rows"], 1, "{customers}");
    assert_eq!(customers["status"], "anomaly");
}

#[test]
fn fivetran_duplicate_version_keys_exit_1() {
    let project = project();
    mutate(
        &project,
        "INSERT INTO src_shop.customer_history SELECT * FROM src_shop.customer_history
         WHERE _fivetran_active",
    );
    let (receipt, _) = verify(&project, 1);
    let history = table(&receipt, "customer_history");
    assert_eq!(history["scd2_layout"], "fivetran");
    assert_eq!(history["duplicate_pk_rows"], 1, "{history}");
    assert_eq!(history["scd2_multiple_active_rows"], 1);
    assert_eq!(history["status"], "anomaly");
}

#[test]
fn a_changed_business_value_alone_fails_on_the_generation_digest() {
    let project = project();
    mutate(
        &project,
        "UPDATE src_shop.orders SET email = 'changed@example.invalid' WHERE id = 3",
    );
    let (receipt, _) = verify(&project, 1);
    let shop = connector(&receipt);
    assert_eq!(shop["generation_matches"], false, "{receipt}");
    assert_eq!(shop["status"], "anomaly");
    assert_eq!(
        shop["anomalies"],
        json!(["database digest does not match active ledger generation"])
    );
    // Every key, history and money check is still clean: only the digest caught it.
    for t in shop["tables"].as_array().unwrap() {
        assert_eq!(t["status"], "ok", "{t}");
    }
    assert_eq!(receipt["status"], "anomaly");
}

#[test]
fn a_standalone_database_without_a_recorded_generation_is_not_failed() {
    let project = project();
    fs::remove_dir_all(project.join("state")).unwrap();
    fs::create_dir(project.join("state")).unwrap();
    let (receipt, _) = verify(&project, 0);
    assert_eq!(connector(&receipt)["generation_matches"], Value::Null);
    assert_eq!(receipt["status"], "ok", "{receipt}");
}

#[test]
fn keys_and_attribute_values_never_reach_stdout_or_stderr() {
    let project = project_with(&["ledger", "metafields"]);
    // `verify` asserts neither 987654321 nor 555123456 is printed on either stream.
    let (receipt, _) = verify(&project, 0);
    let ledger = table(&receipt, "ledger");
    assert_eq!(ledger["primary_key_columns"], json!(["amount"]));
    assert_eq!(ledger["monetary_totals"], json!([]));
    assert_eq!(table(&receipt, "metafields")["monetary_totals"], json!([]));
    let pretty = [
        "verify-contents",
        "--manifest",
        MANIFEST,
        "--pretty",
        "--json",
    ];
    verify_with(&project, &pretty, 0);
}

fn amount_total(receipt: &Value, name: &str) -> Value {
    table(receipt, name)["monetary_totals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["column"] == "amount")
        .unwrap_or_else(|| panic!("{name}: {receipt}"))
        .clone()
}

#[test]
fn six_decimal_money_is_exact_and_lossy_or_malformed_money_exits_1() {
    let project = project_with(&["precise"]);
    let (receipt, _) = verify(&project, 0);
    let precise = amount_total(&receipt, "precise");
    assert_eq!(precise["total"], "0.000002", "{precise}");
    assert_eq!(precise["malformed_count"], 0);
    assert_eq!(precise["precision_loss_count"], 0);

    let project = project_with(&["lossy"]);
    let (receipt, _) = verify(&project, 1);
    let lossy = amount_total(&receipt, "lossy");
    assert_eq!(lossy["precision_loss_count"], 1, "{lossy}");
    assert_eq!(lossy["total"], "1.500000");
    assert_eq!(table(&receipt, "lossy")["status"], "anomaly");
    assert_eq!(connector(&receipt)["generation_matches"], true);

    let project = project_with(&["garbage"]);
    let (receipt, _) = verify(&project, 1);
    let garbage = amount_total(&receipt, "garbage");
    assert_eq!(garbage["malformed_count"], 1, "{garbage}");
    assert_eq!(garbage["non_null_count"], 1);
    assert_eq!(garbage["total"], "0.000000");
    assert_eq!(table(&receipt, "garbage")["status"], "anomaly");
    assert_eq!(receipt["status"], "anomaly");
}

#[test]
fn project_manifest_connector_json_and_pretty_flags() {
    let project = project();
    let (by_manifest, _) = verify(&project, 0);
    let dir = project.to_str().unwrap().to_owned();
    let (by_project, _) = verify_with(&project, &["verify-contents", "--project", &dir], 0);
    assert_eq!(by_project, by_manifest);
    let (relative, _) = verify_with(&project, &["verify-contents", "--project", "."], 0);
    assert_eq!(relative, by_manifest);
    let (json_flag, json_text) = verify_with(
        &project,
        &[
            "verify-contents",
            "--project",
            ".",
            "--json",
            "--connector",
            "shop",
        ],
        0,
    );
    assert_eq!(json_flag, by_manifest);
    assert_eq!(json_text.lines().count(), 1);
    let (pretty, pretty_text) = verify_with(
        &project,
        &["verify-contents", "--project", ".", "--json", "--pretty"],
        0,
    );
    assert_eq!(pretty, by_manifest);
    assert!(pretty_text.lines().count() > 1);

    // Conflicting sources, a missing directory, no source at all, an unknown connector.
    for args in [
        vec!["verify-contents", "--project", ".", "--manifest", MANIFEST],
        vec!["verify-contents", "--project", "does-not-exist"],
        vec!["verify-contents"],
        vec!["verify-contents", "--project", ".", "--connector", "nope"],
        vec!["verify-contents", "--manifest", "missing.json"],
    ] {
        let output = command(&project, &args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
    }
    // A symlinked project directory is refused.
    symlink(&project.root, project.join("alias")).unwrap();
    let output = command(&project, &["verify-contents", "--project", "alias"]);
    assert_eq!(output.status.code(), Some(2));
    fs::remove_file(project.join("alias")).unwrap();
}

#[test]
fn a_declared_composite_key_that_fails_to_resolve_never_prints_its_values() {
    let project = project_with(&["ledger"]);
    // The spec now declares a composite key whose second column the table lacks.
    let mut spec: Value =
        serde_json::from_slice(&fs::read(project.join("source.json")).unwrap()).unwrap();
    for stream in spec["streams"].as_array_mut().unwrap() {
        if stream["name"] == "ledger" {
            stream["primary_key"] = json!(["amount", "missing_id"]);
        }
    }
    fs::write(project.join("source.json"), spec.to_string()).unwrap();
    // `verify_with` asserts 987654321 is on neither stdout nor stderr.
    let (receipt, _) = verify(&project, 1);
    let ledger = table(&receipt, "ledger");
    assert_eq!(ledger["status"], "anomaly", "{ledger}");
    assert_eq!(ledger["error"], "declared primary key column is missing");
    assert_eq!(ledger["monetary_totals"], json!([]));
    assert_eq!(receipt["status"], "anomaly");
}

/// A `sql_source` connector over a hand-built raw DuckDB: `orders` carries a physical
/// `PRIMARY KEY` the spec does not declare, `refunds` a spec key with no constraint.
fn sql_project() -> (tempfile::TempDir, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    cli(&root, &["init", "--dir", "."], 0);
    let spec = json!({
        "schema": "archway.sql-source/1", "name": "shop", "engine": "postgres",
        "dsn_env": "SOURCE_PG_DSN",
        "tables": [{"schema": "public", "table": "refunds", "primary_key": ["amount"],
                    "cursor_column": "note", "write_disposition": "merge"}]
    });
    fs::write(root.join("sql.json"), spec.to_string()).unwrap();
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"] = json!([{
        "name": "shop", "kind": "sql_source", "spec_path": "sql.json",
        "dataset_name": "src_sql", "database_filename": "shop.duckdb",
        "schedule": {"interval_seconds": 600},
        "destination": {"kind": "duckdb"}
    }]);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    fs::create_dir_all(raw(&root).parent().unwrap()).unwrap();
    let db = Connection::open(raw(&root)).unwrap();
    db.execute_batch(
        "CREATE SCHEMA src_sql;
         CREATE TABLE src_sql.orders (amount BIGINT PRIMARY KEY, note VARCHAR);
         INSERT INTO src_sql.orders VALUES (987654321, 'ok');
         CREATE TABLE src_sql.refunds (amount BIGINT, note VARCHAR);
         INSERT INTO src_sql.refunds VALUES (555123456, 'ok');
         CHECKPOINT;",
    )
    .unwrap();
    db.close().unwrap();
    (tmp, root)
}

#[test]
fn sql_source_and_physical_duckdb_primary_keys_are_verified_and_never_printed() {
    let (_tmp, root) = sql_project();
    // `verify_with` asserts neither 987654321 nor 555123456 is printed on either stream.
    let (receipt, _) = verify(&root, 0);
    assert_eq!(receipt["status"], "ok", "{receipt}");
    let orders = table(&receipt, "orders");
    assert_eq!(orders["primary_key_columns"], json!(["amount"]));
    assert_eq!(orders["primary_key_source"], "duckdb_primary_key");
    assert_eq!(orders["duplicate_pk_rows"], 0);
    assert_eq!(orders["null_pk_rows"], 0);
    assert_eq!(orders["monetary_totals"], json!([]));
    let refunds = table(&receipt, "refunds");
    assert_eq!(refunds["primary_key_columns"], json!(["amount"]));
    assert_eq!(refunds["primary_key_source"], "spec");
    assert_eq!(refunds["monetary_totals"], json!([]));
    verify_with(
        &root,
        &["verify-contents", "--manifest", MANIFEST, "--pretty"],
        0,
    );
}

#[test]
fn every_declared_rest_table_present_is_complete_coverage() {
    let project = project_with(&["refunds"]);
    let (receipt, _) = verify(&project, 0);
    assert_eq!(receipt["status"], "ok", "{receipt}");
    let coverage = &connector(&receipt)["coverage"];
    assert_eq!(coverage["expected_tables_source"], "rest_source_spec");
    assert_eq!(
        coverage["required_tables"],
        json!(["customer_history", "orders", "refunds"])
    );
    assert_eq!(coverage["verified_tables"], coverage["required_tables"]);
    assert_eq!(coverage["missing_tables"], json!([]));
    assert_eq!(coverage["complete"], true);
}

#[test]
fn a_dropped_declared_rest_table_exits_1_even_when_the_rest_verify() {
    let project = project_with(&["refunds"]);
    // Standalone verification, so the generation digest cannot be what fails.
    fs::remove_dir_all(project.join("state")).unwrap();
    fs::create_dir(project.join("state")).unwrap();
    mutate(&project, "DROP TABLE src_shop.refunds");
    let (receipt, _) = verify(&project, 1);
    assert_eq!(receipt["status"], "anomaly", "{receipt}");
    let shop = connector(&receipt);
    assert_eq!(shop["status"], "anomaly");
    assert_eq!(shop["generation_matches"], Value::Null);
    assert_eq!(
        shop["anomalies"],
        json!(["declared tables are missing from the raw database"])
    );
    for t in shop["tables"].as_array().unwrap() {
        assert_eq!(t["status"], "ok", "{t}");
    }
    assert_eq!(shop["coverage"]["missing_tables"], json!(["refunds"]));
    assert_eq!(shop["coverage"]["complete"], false);
}

#[test]
fn a_dropped_nested_child_table_exits_1_while_its_parent_stays() {
    let project = project_with(&["order_sales_agreements"]);
    let (receipt, _) = verify(&project, 0);
    let coverage = &connector(&receipt)["coverage"];
    assert_eq!(
        coverage["required_tables"],
        json!([
            "customer_history",
            "order_sales",
            "order_sales_agreements",
            "orders"
        ]),
        "{receipt}"
    );
    assert_eq!(coverage["complete"], true);
    // Standalone verification, so the generation digest cannot be what fails.
    fs::remove_dir_all(project.join("state")).unwrap();
    fs::create_dir(project.join("state")).unwrap();
    mutate(&project, "DROP TABLE src_shop.order_sales");
    let (receipt, _) = verify(&project, 1);
    assert_eq!(receipt["status"], "anomaly", "{receipt}");
    let shop = connector(&receipt);
    assert_eq!(shop["coverage"]["complete"], false);
    assert_eq!(shop["coverage"]["missing_tables"], json!(["order_sales"]));
    assert_eq!(table(&receipt, "order_sales_agreements")["status"], "ok");
}
