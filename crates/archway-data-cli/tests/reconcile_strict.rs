//! `archway-data reconcile --strict` and MCP `data_reconcile {"strict": true}`: exit 0 and
//! `ok` only at `financially_verified`. All data is synthetic.
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use chrono::{SecondsFormat, Utc};
use duckdb::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const ORDERS: &str = "CREATE TABLE orders AS SELECT * FROM (VALUES
    (1001, DATE '2026-01-15', 'USD', 100.00),
    (1002, DATE '2026-02-10', 'USD', 80.00)) t(id, booked_on, currency, amount)";

const PERIOD_SQL: &str = "SELECT strftime(booked_on, '%Y-%m') AS period_key, currency, \
    sum(amount) AS amount FROM orders GROUP BY 1, 2";

struct Project {
    _dir: tempfile::TempDir,
    root: PathBuf,
}

impl Project {
    fn manifest(&self) -> PathBuf {
        self.root.join("manifest.json")
    }

    fn reference(&self) -> PathBuf {
        self.root.join("reference.duckdb")
    }
}

fn check(name: &str, kind: &str, sql: &str) -> Value {
    json!({"name": name, "connector": "shop", "kind": kind, "duckdb_sql": sql, "reference_sql": sql})
}

fn certification_checks() -> Value {
    json!([
        check(
            "orders_period_currency",
            "period_currency_money_parity",
            PERIOD_SQL
        ),
        check(
            "orders_identity",
            "identity_coverage_parity",
            "SELECT id FROM orders"
        ),
    ])
}

fn scalar_checks() -> Value {
    json!([
        check(
            "orders_count",
            "row_count_parity",
            "SELECT count(*) FROM orders"
        ),
        check(
            "orders_money",
            "money_parity",
            "SELECT sum(amount) FROM orders"
        ),
    ])
}

/// A Shopify connector whose raw database holds `ORDERS`, a separate reference file with
/// the same orders, and the given `reconcile` block.
fn project(reconcile: Value) -> Project {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let doc = json!({
        "schema": "archway.sync-manifest/2", "merchant_id": "test",
        "work_root": root.join("work"), "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "connectors": [{
            "name": "shop", "provider": "shopify", "consumer_id": "test",
            "account_id": "example", "pipeline_name": "shopify", "dataset_name": "shop",
            "database_filename": "shop_raw.duckdb", "venv_python": std::env::current_exe().unwrap(),
            "required_env": ["SHOPIFY_ADMIN_ACCESS_TOKEN"],
            "schedule": {"interval_seconds": 600},
            "incremental": {"shop_id": "test", "shop_url": "https://example.myshopify.com", "admin_api_version": "2026-01"}
        }],
        "reconcile": reconcile
    });
    fs::write(root.join("manifest.json"), doc.to_string()).unwrap();
    let manifest = archway_data_manifest::load_manifest(&root.join("manifest.json")).unwrap();
    let raw = archway_data_manifest::connector_db_path(&manifest, &manifest.connectors[0]).unwrap();
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    Connection::open(&raw)
        .unwrap()
        .execute_batch(ORDERS)
        .unwrap();
    Connection::open(root.join("reference.duckdb"))
        .unwrap()
        .execute_batch(ORDERS)
        .unwrap();
    Project { _dir: dir, root }
}

fn independent(checks: Value, metadata: bool) -> Value {
    let collected = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);
    let mut reconcile = json!({"enabled": true, "reference_kind": "duckdb",
                               "reference_env": ["REF_DB"], "checks": checks});
    if metadata {
        reconcile["reference_metadata"] = json!({
            "reference_id": "fivetran-shopify-export", "scope": "shop example, 2026",
            "collected_at_utc": collected, "max_age_seconds": 3600,
            "reference_sha256_env": "REF_DB_SHA256"
        });
    }
    reconcile
}

fn sha256_of(path: &Path) -> String {
    Sha256::digest(fs::read(path).unwrap())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The CLI with `REF_DB` and `REF_DB_SHA256`, the digest of the reference file as it is now.
fn cli(project: &Project, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_archway-data"));
    command
        .current_dir(&project.root)
        .env_clear()
        .env("REF_DB", project.reference())
        .env("REF_DB_SHA256", sha256_of(&project.reference()))
        .args(args);
    command
}

/// Rewrite the manifest's `reconcile` block in place.
fn edit_reconcile(project: &Project, edit: impl FnOnce(&mut Value)) {
    let mut doc: Value = serde_json::from_slice(&fs::read(project.manifest()).unwrap()).unwrap();
    edit(&mut doc["reconcile"]);
    fs::write(project.manifest(), doc.to_string()).unwrap();
}

fn reconcile(project: &Project, strict: bool) -> (Option<i32>, Value) {
    let manifest = project.manifest();
    let mut args = vec!["reconcile", "--manifest", manifest.to_str().unwrap()];
    if strict {
        args.push("--strict");
    }
    let out = cli(project, &args).output().unwrap();
    let receipt = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&out.stderr)));
    (out.status.code(), receipt)
}

fn parity_status(root: &Path) -> Option<String> {
    archway_data_ledger::SyncLedger::open_read_only(root.join("state"))
        .unwrap()
        .get_connector_state("shop")
        .unwrap()
        .and_then(|s| s.last_parity_status)
}

#[test]
fn strict_reconcile_exits_zero_only_when_financially_verified() {
    let certified = project(independent(certification_checks(), true));
    let (code, receipt) = reconcile(&certified, true);
    assert_eq!(code, Some(0), "{receipt}");
    assert_eq!(receipt["status"], "ok");
    assert_eq!(receipt["verification_level"], "financially_verified");
    assert_eq!(
        receipt["reference_provenance"]["reference_id"],
        "fivetran-shopify-export"
    );
    assert_eq!(
        receipt["reference_provenance"]["reference_sha256"],
        sha256_of(&certified.reference())
    );
    assert!(receipt.get("financial_certification_gaps").is_none());
    assert_eq!(parity_status(&certified.root).as_deref(), Some("ok"));

    // Legacy scalar checks: coverage only. Non-strict passes, strict exits 2.
    let coverage = project(independent(scalar_checks(), true));
    let (code, receipt) = reconcile(&coverage, false);
    assert_eq!(code, Some(0), "{receipt}");
    assert_eq!(receipt["verification_level"], "coverage_verified");
    let (code, receipt) = reconcile(&coverage, true);
    assert_eq!(code, Some(2), "{receipt}");
    assert_eq!(receipt["status"], "unverified");
    assert_eq!(receipt["reason"], "financial_verification_required");
    assert_eq!(
        receipt["financial_certification_gaps"],
        json!([
            "missing_period_currency_parity",
            "missing_identity_coverage_parity"
        ])
    );
    assert_eq!(parity_status(&coverage.root).as_deref(), Some("unverified"));

    // Full checks without provenance cap at coverage too.
    let unattributed = project(independent(certification_checks(), false));
    let (code, receipt) = reconcile(&unattributed, true);
    assert_eq!(code, Some(2), "{receipt}");
    assert_eq!(receipt["verification_level"], "coverage_verified");
    assert_eq!(
        receipt["financial_certification_gaps"],
        json!([
            "missing_reference_provenance",
            "missing_reference_digest_binding"
        ])
    );

    // Local-only checks are internally consistent, never certified.
    let local = project(json!({"enabled": true, "reference_kind": "duckdb",
                               "checks": certification_checks()}));
    let (code, receipt) = reconcile(&local, false);
    assert_eq!(code, Some(0), "{receipt}");
    assert_eq!(receipt["verification_level"], "internally_consistent");
    let (code, receipt) = reconcile(&local, true);
    assert_eq!(code, Some(2), "{receipt}");
    assert_eq!(receipt["status"], "unverified");

    // A disabled reconcile is skipped (exit 0) but never passes strict mode.
    let disabled = project(json!({"enabled": false}));
    assert_eq!(reconcile(&disabled, false).0, Some(0));
    let (code, receipt) = reconcile(&disabled, true);
    assert_eq!(code, Some(2), "{receipt}");
    assert_eq!(receipt["status"], "unverified");
}

#[test]
fn strict_disabled_reconcile_overwrites_an_earlier_ok_parity_status() {
    // Start from a certified run that left `ok` in the SQLite ledger.
    let project = project(independent(certification_checks(), true));
    let (code, receipt) = reconcile(&project, true);
    assert_eq!(code, Some(0), "{receipt}");
    assert_eq!(parity_status(&project.root).as_deref(), Some("ok"));

    edit_reconcile(&project, |reconcile| reconcile["enabled"] = json!(false));
    // Without --strict a disabled reconcile is skipped and leaves the ledger alone.
    let (code, receipt) = reconcile(&project, false);
    assert_eq!(code, Some(0), "{receipt}");
    assert_eq!(receipt["status"], "skipped");
    assert_eq!(receipt["reason"], "disabled");
    assert_eq!(parity_status(&project.root).as_deref(), Some("ok"));

    let (code, receipt) = reconcile(&project, true);
    assert_eq!(code, Some(2), "{receipt}");
    assert_eq!(receipt["status"], "unverified");
    assert_eq!(receipt["verification_level"], "unverified");
    assert_eq!(receipt["reason"], "financial_verification_required");
    assert_eq!(
        receipt["financial_certification_gaps"],
        json!(["reconciliation_disabled"])
    );
    assert_eq!(receipt["checks"], json!([]));
    assert_eq!(parity_status(&project.root).as_deref(), Some("unverified"));

    // MCP strict reports the same receipt and still writes nothing.
    let state = project.root.join("state");
    archway_data_ledger::SyncLedger::open(&state)
        .unwrap()
        .record_parity_status("shop", "ok", Utc::now())
        .unwrap();
    let v = mcp_reconcile(&project, json!({"strict": true}));
    assert_eq!(v["receipt"]["status"], "unverified", "{v}");
    assert_eq!(v["receipt"]["reason"], "financial_verification_required");
    assert_eq!(
        v["receipt"]["financial_certification_gaps"],
        json!(["reconciliation_disabled"])
    );
    assert_eq!(v["ledger_written"], false);
    assert_eq!(parity_status(&project.root).as_deref(), Some("ok"));
}

#[test]
fn a_substituted_reference_file_with_fresh_collection_time_exits_two() {
    let project = project(independent(certification_checks(), true));
    let digest = sha256_of(&project.reference());
    edit_reconcile(&project, |reconcile| {
        let meta = reconcile["reference_metadata"].as_object_mut().unwrap();
        meta.remove("reference_sha256_env");
        meta.insert("reference_sha256".into(), json!(digest));
    });
    let (code, receipt) = reconcile(&project, true);
    assert_eq!(code, Some(0), "{receipt}");
    assert_eq!(receipt["reference_provenance"]["reference_sha256"], digest);

    // An older export with identical query results but different bytes, same fresh time.
    fs::remove_file(project.reference()).unwrap();
    Connection::open(project.reference())
        .unwrap()
        .execute_batch(&format!(
            "{ORDERS}; CREATE TABLE older_export AS SELECT 1 AS x"
        ))
        .unwrap();
    for strict in [false, true] {
        let (code, receipt) = reconcile(&project, strict);
        assert_eq!(code, Some(2), "{receipt}");
        assert_eq!(receipt["status"], "unverified");
        assert_eq!(receipt["reason"], "stale_reference");
        assert_eq!(receipt["verification_level"], "unverified");
        assert!(
            receipt["financial_certification_gaps"]
                .as_array()
                .unwrap()
                .contains(&json!("reference_digest_mismatch"))
        );
        assert!(
            receipt["reference_provenance"]
                .get("reference_sha256")
                .is_none()
        );
        assert_eq!(parity_status(&project.root).as_deref(), Some("unverified"));
    }
}

fn mcp_reconcile(project: &Project, args: Value) -> Value {
    let manifest = project.manifest();
    let mut child = cli(
        project,
        &["mcp", "--manifest", manifest.to_str().unwrap(), "--stdio"],
    )
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    {
        let mut stdin = child.stdin.take().unwrap();
        for frame in [
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                   "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "strict", "version": "0"}}}),
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                   "params": {"name": "data_reconcile", "arguments": args}}),
        ] {
            writeln!(stdin, "{frame}").unwrap();
        }
    }
    let out: Output = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let response = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|v| v["id"] == 2)
        .unwrap();
    let text = response["result"]["content"][0]["text"].as_str().unwrap();
    serde_json::from_str(text).unwrap()
}

#[test]
fn mcp_strict_reconcile_requires_financial_verification_and_writes_nothing() {
    let certified = project(independent(certification_checks(), true));
    fs::create_dir_all(certified.root.join("state")).unwrap();
    archway_data_ledger::SyncLedger::open(certified.root.join("state")).unwrap();
    let v = mcp_reconcile(&certified, json!({"strict": true}));
    assert_eq!(v["strict"], true);
    assert_eq!(v["ledger_written"], false);
    assert_eq!(v["receipt"]["status"], "ok", "{v}");
    assert_eq!(v["receipt"]["verification_level"], "financially_verified");
    assert_eq!(parity_status(&certified.root), None);

    let coverage = project(independent(scalar_checks(), true));
    archway_data_ledger::SyncLedger::open(coverage.root.join("state")).unwrap();
    let v = mcp_reconcile(&coverage, json!({"strict": true}));
    assert_eq!(v["receipt"]["status"], "unverified", "{v}");
    assert_eq!(v["receipt"]["reason"], "financial_verification_required");
    assert_eq!(v["receipt"]["verification_level"], "coverage_verified");
    let v = mcp_reconcile(&coverage, json!({}));
    assert_eq!(v["strict"], false);
    assert_eq!(v["receipt"]["status"], "ok", "{v}");
    assert_eq!(parity_status(&coverage.root), None);
}
