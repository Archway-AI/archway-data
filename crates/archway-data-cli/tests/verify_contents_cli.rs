#![forbid(unsafe_code)]
//! `archway-data verify-contents`: a read-only content and key-uniqueness receipt over a
//! real native sync, with exit 1 for injected anomalies and exit 2 for unsafe inputs.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::thread;

use duckdb::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const MANIFEST: &str = "store-manifest.json";
const PII: [&str; 2] = ["buyer-one@example.invalid", "Pat Privatebuyer"];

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

fn serve() -> String {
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
            let body = if head.contains("/history") {
                history()
            } else {
                orders()
            }
            .to_string();
            let _ = write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    url
}

fn project() -> (tempfile::TempDir, PathBuf) {
    let url = serve();
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    cli(&root, &["init", "--dir", "."], 0);
    let spec = json!({
        "schema": "archway.rest-source/2", "name": "shop", "base_url": url,
        "streams": [
            {"name": "orders", "path": "/orders", "records_path": "orders",
             "primary_key": ["id"], "write_disposition": "merge"},
            {"name": "customer_history", "path": "/history", "records_path": "history",
             "primary_key": ["id", "_fivetran_start"], "write_disposition": "merge"}
        ]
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
    let (synced, _) = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    (tmp, root)
}

fn raw(root: &Path) -> PathBuf {
    root.join("work/duckdb/shop.duckdb")
}

fn sha256(path: &Path) -> String {
    format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
}

fn verify(root: &Path, code: i32) -> (Value, String) {
    let before = sha256(&raw(root));
    let result = cli(root, &["verify-contents", "--manifest", MANIFEST], code);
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
    let (_tmp, root) = project();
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
    let (_tmp, root) = project();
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
        ("total_price", "EUR", "7.0000"),
        ("total_price", "USD", "10.7500"),
    ]
    .map(|(a, b, c)| (a.to_owned(), b.to_owned(), c.to_owned()));
    assert_eq!(totals, expected);
}

#[test]
fn an_injected_duplicate_primary_key_exits_1() {
    let (_tmp, root) = project();
    mutate(
        &root,
        "INSERT INTO src_shop.orders SELECT * FROM src_shop.orders WHERE id = 1",
    );
    let (receipt, _) = verify(&root, 1);
    assert_eq!(receipt["status"], "failed");
    let orders = table(&receipt, "orders");
    assert_eq!(orders["duplicate_pk_rows"], 1);
    assert_eq!(orders["status"], "failed");
    assert_eq!(receipt["connectors"][0]["generation_matches"], false);
}

#[test]
fn injected_scd2_anomalies_exit_1() {
    let (_tmp, root) = project();
    mutate(
        &root,
        "UPDATE src_shop.customer_history SET _fivetran_active = true",
    );
    let (receipt, _) = verify(&root, 1);
    let history = table(&receipt, "customer_history");
    assert_eq!(history["scd2_multiple_active_rows"], 1);
    assert_eq!(history["status"], "failed");

    let (_tmp, root) = project();
    mutate(
        &root,
        "UPDATE src_shop.customer_history SET _fivetran_end = '2026-03-01T00:00:00Z'
         WHERE _fivetran_start = '2026-01-01T00:00:00Z'",
    );
    let (receipt, _) = verify(&root, 1);
    let history = table(&receipt, "customer_history");
    assert_eq!(history["scd2_multiple_active_rows"], 0);
    assert_eq!(history["scd2_overlap_rows"], 1);
    assert_eq!(receipt["status"], "failed");
}

#[test]
fn symlinked_missing_or_wal_databases_exit_2_without_writing() {
    let (_tmp, root) = project();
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
