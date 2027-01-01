#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use archway_data_core::OperationLock;
use archway_data_ledger::{SyncLedger, SyncResult};
use chrono::Utc;
use serde_json::{Value, json};

fn cli(root: &Path, args: &[&str], env: &[(&str, &str)], code: i32) -> Value {
    let out = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(root)
        .env_clear()
        .envs(env.iter().copied())
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(!stdout.contains("invalid_marker") && !stderr.contains("invalid_marker"));
    assert_eq!(out.status.code(), Some(code), "{args:?} {stdout} {stderr}");
    let line = if code == 2 || code == 3 {
        assert!(stdout.is_empty());
        stderr
    } else {
        stdout
    };
    assert_eq!(line.lines().count(), 1);
    serde_json::from_str(&line).unwrap()
}

const CDC: &[&str] = &[
    "cdc",
    "--spec",
    "cdc.json",
    "--duckdb",
    "raw.duckdb",
    "--dataset",
    "src_orders",
];

fn spec() -> Value {
    json!({
        "dsn_env": "SOURCE_PG_DSN",
        "slot_name": "orders_slot",
        "publication_name": "orders_pub",
        "tables": [{"table":"orders", "primary_key":["id"], "write_disposition":"merge"}]
    })
}

#[test]
fn cdc_applies_overrides_before_validation_and_requires_dsn_before_writing() {
    let tmp = tempfile::tempdir().unwrap();
    let mut doc = spec();
    doc["max_transactions"] = json!(0);
    doc["idle_timeout_ms"] = json!(0);
    doc["max_wal_lag_bytes"] = json!(0);
    fs::write(tmp.path().join("cdc.json"), doc.to_string()).unwrap();
    cli(tmp.path(), CDC, &[], 2);
    for mode in ["auto", "always", "never"] {
        let mut args = CDC.to_vec();
        args.extend([
            "--max-transactions",
            "10",
            "--idle-timeout-ms",
            "200",
            "--snapshot-mode",
            mode,
            "--max-wal-lag-bytes",
            "1048576",
        ]);
        let report = cli(tmp.path(), &args, &[], 3);
        assert!(report["error"].as_str().unwrap().contains("DSN"));
    }
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 1);
}

#[test]
fn cdc_rejects_bad_json_fields_and_locks_the_target_before_sync() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let file = root.join("cdc.json");
    fs::write(&file, r#"{"invalid_marker":"unexpected"}"#).unwrap();
    cli(&root, CDC, &[], 2);
    fs::write(&file, spec().to_string()).unwrap();
    let mut reserved = CDC.to_vec();
    *reserved.last_mut().unwrap() = "pg_catalog";
    cli(&root, &reserved, &[], 2);
    let db = root.join("raw.duckdb");
    let lock = OperationLock::acquire_exclusive(&db, Duration::ZERO).unwrap();
    let env = &[("SOURCE_PG_DSN", "invalid_marker")];
    let busy = cli(&root, CDC, env, 2);
    assert!(busy["error"].as_str().unwrap().contains("lock"));
    assert!(!db.exists());
    drop(lock);
    let invalid = cli(&root, CDC, env, 2);
    assert!(
        invalid["error"]
            .as_str()
            .unwrap()
            .contains("connection settings")
    );
}

#[test]
fn generate_source_lists_all_providers_with_counts_in_name_order() {
    let tmp = tempfile::tempdir().unwrap();
    let report = cli(tmp.path(), &["generate-source", "--list"], &[], 0);
    let providers = report["providers"].as_array().unwrap();
    let mut expected = archway_data_rest::list_erd_packs().to_vec();
    assert_eq!(providers.len(), expected.len());
    expected.sort_unstable();
    for (pack, name) in providers.iter().zip(expected) {
        assert_eq!(pack["provider"], name);
        for field in ["streams", "entities", "improvements"] {
            assert!(pack[field].as_u64().unwrap() > 0);
        }
    }
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
}

#[test]
fn generate_source_verification_failure_leaves_output_absent() {
    let tmp = tempfile::tempdir().unwrap();
    // Offline verification needs a temporary workspace.
    let invalid = tmp.path().join("not-a-directory");
    fs::write(&invalid, []).unwrap();
    cli(
        tmp.path(),
        &[
            "generate-source",
            "--provider",
            "stripe",
            "--output-dir",
            "pack",
            "--verify",
        ],
        &[("TMPDIR", invalid.to_str().unwrap())],
        2,
    );
    assert!(!tmp.path().join("pack").exists());
}

#[test]
fn generate_source_writes_and_verifies_stripe_and_requires_force_to_overwrite() {
    let tmp = tempfile::tempdir().unwrap();
    let mut args = vec![
        "generate-source",
        "--provider",
        "stripe",
        "--output-dir",
        "pack",
        "--verify",
    ];
    let report = cli(tmp.path(), &args, &[], 0);
    assert_eq!(report["verification"]["offline"]["passed"], true);
    let views = report["verification"]["view_rows"].as_object().unwrap();
    assert_eq!(views.len(), 15);
    let dir = tmp.path().join("pack");
    let read = |name: &str| fs::read(dir.join(name)).unwrap();
    let spec: archway_data_rest::RestSourceSpec =
        serde_json::from_slice(&read("source.rest.json")).unwrap();
    spec.validate().unwrap();
    let audit: archway_data_rest::ErdPackAudit =
        serde_json::from_slice(&read("erd-audit.json")).unwrap();
    assert_eq!(audit.provider, "stripe");
    assert_eq!(audit.entities.len(), views.len());
    for entity in &audit.entities {
        assert!(views.contains_key(&entity.compat_view));
    }
    let sql = String::from_utf8(read("compat_views.sql")).unwrap();
    assert!(sql.contains(r#"FROM "src_stripe"."customers""#));
    assert!(fs::read_dir(dir.join("fixtures")).unwrap().count() > 0);
    args.pop();
    cli(tmp.path(), &args, &[], 2);
    args.push("--force");
    cli(tmp.path(), &args, &[], 0);
}

#[test]
fn generate_source_verifies_custom_schemas_and_exports_bigquery_views() {
    let tmp = tempfile::tempdir().unwrap();
    let report = cli(
        tmp.path(),
        &[
            "generate-source",
            "--provider",
            "shopify",
            "--output-dir",
            "pack",
            "--source-schema",
            "orders_raw",
            "--view-schema",
            "migration",
            "--dialect",
            "bigquery",
            "--verify",
        ],
        &[],
        0,
    );
    assert_eq!(report["verification"]["offline"]["passed"], true);
    let pack = tmp.path().join("pack");
    let sql = fs::read_to_string(pack.join("compat_views.sql")).unwrap();
    assert!(sql.contains("CREATE SCHEMA IF NOT EXISTS `migration`"));
    assert!(sql.contains("FROM `orders_raw.orders`"));
    let spec: serde_json::Value =
        serde_json::from_slice(&fs::read(pack.join("source.rest.json")).unwrap()).unwrap();
    assert_eq!(spec["compat_views"]["view_schema"], "migration");
    assert_eq!(spec["compat_views"]["enabled"], true);
}

#[test]
fn fleet_counts_healthy_and_degraded_tenants_and_rejects_duplicates() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    for id in ["first", "second"] {
        cli(root, &["init", "--dir", id, "--merchant-id", id], &[], 0);
    }
    let mut args = vec![
        "fleet",
        "--manifest",
        "first/store-manifest.json",
        "--manifest",
        "second/store-manifest.json",
    ];
    let healthy = cli(root, &args, &[], 0);
    assert_eq!(healthy["total_tenants"], 2);
    assert_eq!(healthy["healthy_tenants"], 2);
    assert_eq!(healthy["total_connectors"], 2);

    let now = Utc::now();
    SyncLedger::open(root.join("second/state"))
        .unwrap()
        .record_sync_result("hubspot", &SyncResult::new("failed", now, now, now))
        .unwrap();
    cli(root, &args, &[], 0);
    args.extend(["--max-failures", "1"]);
    let degraded = cli(root, &args, &[], 1);
    assert_eq!(degraded["healthy_tenants"], 1);
    assert_eq!(degraded["unhealthy_tenants"], 1);
    assert_eq!(degraded["per_tenant"][1]["status"], "degraded");
    assert_eq!(degraded["per_tenant"][1]["merchant_id"], "second");
    args.extend(["--max-lag-seconds", "3600.5"]);
    cli(root, &args, &[], 1);
    args.extend(["--manifest", "first/store-manifest.json"]);
    cli(root, &args, &[], 2);
}
