//! Healthcheck parity tests (SP1 freshness semantics, zero ledger mutation).

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use archway_data_core::pyfmt::sha256_hex;
use archway_data_ledger::{LEDGER_FILENAME, RunRecord, SyncLedger, SyncResult};
use archway_data_ops::{
    EXIT_HEALTHY, EXIT_MISCONFIGURED, EXIT_UNHEALTHY, HealthOptions, healthcheck,
};
use chrono::{DateTime, Duration, Utc};
use common::*;
use serde_json::{Value, json};

fn setup(connectors: Vec<Value>) -> (tempfile::TempDir, PathBuf, PathBuf, SyncLedger) {
    let (tmp, root) = temp_root();
    let manifest = write_manifest(&root, connectors, json!({}));
    let ledger = SyncLedger::open(root.join("state")).unwrap();
    (tmp, root, manifest, ledger)
}

fn two_connectors() -> Vec<Value> {
    vec![
        shopify("shop", "https://example.myshopify.com"),
        stripe("pay", "https://api.stripe.com/v1"),
    ]
}

fn record(ledger: &SyncLedger, name: &str, status: &str, at: DateTime<Utc>) {
    let r = SyncResult::new(
        status,
        at - Duration::seconds(30),
        at,
        at + Duration::minutes(15),
    );
    ledger.record_sync_result(name, &r).unwrap();
}

fn opts(max_lag: Option<u64>, now: DateTime<Utc>) -> HealthOptions {
    HealthOptions {
        max_failures: 3,
        max_lag_seconds: max_lag,
        now: Some(now),
    }
}

#[test]
fn partial_run_stale_shopify_with_recent_stripe_is_degraded() {
    let (_tmp, _root, manifest, ledger) = setup(two_connectors());
    let now = Utc::now();
    record(&ledger, "shop", "ok", now - Duration::hours(3));
    record(&ledger, "shop", "failed", now - Duration::minutes(10));
    record(&ledger, "pay", "ok", now - Duration::minutes(5));
    // A clean recent run must never lend freshness to the stale connector.
    ledger
        .record_run(&RunRecord {
            run_id: "run-1".into(),
            mode: "sync".into(),
            started_at_utc: now - Duration::minutes(6),
            finished_at_utc: now - Duration::minutes(5),
            connectors_ok: 1,
            connectors_failed: 0,
            total_wall_seconds: 60.0,
            receipt_path: None,
            receipt_connector_names: vec![],
            receipt_sha256: None,
        })
        .unwrap();
    let (code, report) = healthcheck(&manifest, &opts(Some(3600), now));
    assert_eq!(code, EXIT_UNHEALTHY, "{}", report.to_json_line());
    assert_eq!(report.status, "degraded");
    assert_eq!(
        report.reasons,
        vec!["shop: freshness lag exceeds 3600s".to_string()]
    );
    let rows = report.connectors.as_ref().unwrap();
    assert_eq!(rows[0].last_sync_status.as_deref(), Some("failed"));
    assert_eq!(rows[0].consecutive_failures, 1);
    assert!((rows[0].lag_seconds.unwrap() - 10_800.0).abs() < 2.0);
    assert!(rows[1].lag_seconds.unwrap() < 400.0);
}

#[test]
fn recent_ok_plus_one_failure_is_healthy() {
    let (_tmp, _root, manifest, ledger) = setup(two_connectors());
    let now = Utc::now();
    record(&ledger, "shop", "ok", now - Duration::minutes(10));
    record(&ledger, "shop", "failed", now - Duration::minutes(5));
    record(&ledger, "pay", "ok", now - Duration::minutes(5));
    let (code, report) = healthcheck(&manifest, &opts(Some(3600), now));
    assert_eq!(code, EXIT_HEALTHY, "{}", report.to_json_line());
    assert_eq!(report.status, "healthy");
    let doc: Value = serde_json::from_str(&report.to_json_line()).unwrap();
    assert_eq!(doc["schema"], json!("archway.sync-health/1"));
    assert_eq!(doc["manifest_validation"], json!("archway_sync"));
    assert_eq!(doc["max_failures"], json!(3));
    assert_eq!(doc["max_lag_seconds"], json!(3600));
    let keys: Vec<&String> = doc.as_object().unwrap().keys().collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(
        keys, sorted,
        "keys must be sorted like Python sort_keys=True"
    );
}

#[test]
fn consecutive_failures_threshold_degrades() {
    let (_tmp, _root, manifest, ledger) = setup(two_connectors());
    let now = Utc::now();
    record(&ledger, "pay", "ok", now);
    for i in 0..3 {
        record(&ledger, "shop", "failed", now - Duration::minutes(3 - i));
    }
    let (code, report) = healthcheck(&manifest, &opts(None, now));
    assert_eq!(code, EXIT_UNHEALTHY);
    assert_eq!(
        report.reasons,
        vec!["shop: consecutive_failures 3 >= 3".to_string()]
    );
}

#[test]
fn attempted_without_success_is_unhealthy_only_with_max_lag() {
    let (_tmp, _root, manifest, ledger) = setup(two_connectors());
    let now = Utc::now();
    record(&ledger, "shop", "failed", now);
    record(&ledger, "pay", "ok", now);
    assert_eq!(healthcheck(&manifest, &opts(None, now)).0, EXIT_HEALTHY);
    let (code, report) = healthcheck(&manifest, &opts(Some(600), now));
    assert_eq!(code, EXIT_UNHEALTHY);
    assert_eq!(
        report.reasons,
        vec!["shop: no verified successful sync within 600s".to_string()]
    );
}

#[test]
fn never_attempted_gets_a_bounded_startup_grace() {
    let (_tmp, _root, manifest, ledger) = setup(two_connectors());
    let now = Utc::now();
    record(&ledger, "pay", "ok", now);
    let (code, report) = healthcheck(&manifest, &opts(Some(600), now));
    assert_eq!(code, EXIT_HEALTHY, "{}", report.to_json_line());
    let later = now + Duration::hours(2);
    record(&ledger, "pay", "ok", later);
    let (code, report) = healthcheck(&manifest, &opts(Some(600), later));
    assert_eq!(code, EXIT_UNHEALTHY);
    assert_eq!(
        report.reasons,
        vec!["shop: never synced within 600s".to_string()]
    );
}

#[test]
fn disabled_connectors_are_reported_but_not_judged() {
    let mut shop = shopify("shop", "https://example.myshopify.com");
    shop["enabled"] = json!(false);
    let (_tmp, _root, manifest, ledger) =
        setup(vec![shop, stripe("pay", "https://api.stripe.com/v1")]);
    let now = Utc::now();
    for _ in 0..5 {
        record(&ledger, "shop", "failed", now);
    }
    record(&ledger, "pay", "ok", now);
    let (code, report) = healthcheck(&manifest, &opts(Some(600), now));
    assert_eq!(code, EXIT_HEALTHY);
    assert!(!report.connectors.unwrap()[0].enabled);
}

#[test]
fn misconfigured_and_missing_ledger() {
    let (_tmp, root) = temp_root();
    let (code, report) = healthcheck(&root.join("absent.json"), &HealthOptions::default());
    assert_eq!(
        (code, report.status.as_str()),
        (EXIT_MISCONFIGURED, "misconfigured")
    );
    assert_eq!(
        report.reasons,
        vec!["manifest file does not exist".to_string()]
    );

    fs::write(
        root.join("bad.json"),
        br#"{"schema": "archway.sync-manifest/2", "schema": 1}"#,
    )
    .unwrap();
    let (code, report) = healthcheck(&root.join("bad.json"), &HealthOptions::default());
    assert_eq!(code, EXIT_MISCONFIGURED);
    assert!(report.reasons[0].starts_with("manifest failed strict validation"));

    let bad_opts = HealthOptions {
        max_lag_seconds: Some(5),
        ..HealthOptions::default()
    };
    let manifest = write_manifest(&root, two_connectors(), json!({}));
    assert_eq!(healthcheck(&manifest, &bad_opts).0, EXIT_MISCONFIGURED);

    let (code, report) = healthcheck(&manifest, &HealthOptions::default());
    assert_eq!(code, EXIT_UNHEALTHY);
    assert_eq!(
        report.reasons,
        vec!["ledger does not exist yet".to_string()]
    );
    assert!(
        !root.join("state").exists(),
        "healthcheck must not create the state root"
    );
}

fn fingerprint(dir: &Path) -> BTreeMap<String, (u64, i128, String)> {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap())
        .map(|e| {
            let meta = fs::symlink_metadata(e.path()).unwrap();
            let mtime = meta
                .modified()
                .unwrap()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos() as i128;
            let digest = sha256_hex(&fs::read(e.path()).unwrap());
            (
                e.file_name().to_string_lossy().into_owned(),
                (meta.len(), mtime, digest),
            )
        })
        .collect()
}

#[test]
fn zero_byte_or_mtime_mutation_against_a_live_wal() {
    let (_tmp, root, manifest, ledger) = setup(two_connectors());
    let now = Utc::now();
    record(&ledger, "shop", "ok", now);
    record(&ledger, "pay", "ok", now);
    // Keep a writer connection open with uncheckpointed WAL frames so -wal and -shm are live.
    let db = root.join("state").join(LEDGER_FILENAME);
    let writer = rusqlite::Connection::open(&db).unwrap();
    writer
        .query_row("PRAGMA journal_mode=WAL", [], |_| Ok(()))
        .unwrap();
    writer.execute_batch("PRAGMA wal_autocheckpoint=0").unwrap();
    writer
        .execute(
            "UPDATE connector_state SET consecutive_failures = 1 WHERE connector_name = 'pay'",
            [],
        )
        .unwrap();
    let state = root.join("state");
    let wal = state.join(format!("{LEDGER_FILENAME}-wal"));
    assert!(
        wal.exists() && fs::metadata(&wal).unwrap().len() > 0,
        "expected a live WAL"
    );
    assert!(state.join(format!("{LEDGER_FILENAME}-shm")).exists());

    let before = fingerprint(&state);
    for _ in 0..3 {
        let (code, report) = healthcheck(&manifest, &opts(Some(3600), Utc::now()));
        assert_eq!(code, EXIT_HEALTHY, "{}", report.to_json_line());
        // The uncheckpointed WAL frame is visible to the read-only snapshot.
        assert_eq!(
            report.connectors.as_ref().unwrap()[1].consecutive_failures,
            1
        );
    }
    assert_eq!(
        fingerprint(&state),
        before,
        "healthcheck mutated the ledger directory"
    );
    drop(writer);
}

#[test]
fn absent_lock_sidecar_is_never_created() {
    let (_tmp, root, manifest, ledger) = setup(two_connectors());
    record(&ledger, "shop", "ok", Utc::now());
    let sidecar = root
        .join("state")
        .join(format!("{LEDGER_FILENAME}.archway-data-runtime.lock"));
    fs::remove_file(&sidecar).unwrap();
    let before = fingerprint(&root.join("state"));
    healthcheck(&manifest, &HealthOptions::default());
    assert!(!sidecar.exists());
    assert_eq!(fingerprint(&root.join("state")), before);
}

#[test]
fn symlinked_ledger_is_unhealthy() {
    let (_tmp, root, manifest, ledger) = setup(two_connectors());
    record(&ledger, "shop", "ok", Utc::now());
    let db = root.join("state").join(LEDGER_FILENAME);
    let real = root.join("elsewhere.sqlite3");
    fs::rename(&db, &real).unwrap();
    std::os::unix::fs::symlink(&real, &db).unwrap();
    let (code, report) = healthcheck(&manifest, &HealthOptions::default());
    assert_eq!(code, EXIT_UNHEALTHY);
    assert!(
        report.reasons[0].contains("symlink"),
        "{:?}",
        report.reasons
    );
}

#[test]
fn healthcheck_is_fast() {
    let (_tmp, _root, manifest, ledger) = setup(two_connectors());
    record(&ledger, "shop", "ok", Utc::now());
    healthcheck(&manifest, &HealthOptions::default());
    let started = std::time::Instant::now();
    for _ in 0..10 {
        healthcheck(&manifest, &HealthOptions::default());
    }
    // Generous bound for debug builds on shared CI; release builds run in ~1ms.
    assert!(
        started.elapsed() < std::time::Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn a_single_incomplete_sync_degrades_health_and_keeps_last_ok() {
    let (_tmp, _root, manifest, ledger) = setup(two_connectors());
    let now = Utc::now();
    record(&ledger, "shop", "ok", now - Duration::minutes(10));
    record(&ledger, "shop", "incomplete", now - Duration::minutes(5));
    record(&ledger, "pay", "ok", now - Duration::minutes(5));
    let state = ledger.get_connector_state("shop").unwrap().unwrap();
    assert_eq!(state.consecutive_failures, 1);
    assert!(state.initialized);
    let (code, report) = healthcheck(&manifest, &opts(Some(3600), now));
    assert_eq!(code, EXIT_UNHEALTHY, "{}", report.to_json_line());
    assert_eq!(report.status, "degraded");
    assert_eq!(
        report.reasons,
        vec!["shop: last sync incomplete (sync_truncated)".to_string()]
    );
    let rows = report.connectors.as_ref().unwrap();
    assert_eq!(rows[0].last_sync_status.as_deref(), Some("incomplete"));
    // Freshness still measures from the last complete sync, ten minutes ago.
    assert!((rows[0].lag_seconds.unwrap() - 600.0).abs() < 2.0);
    let doc: Value = serde_json::from_str(&report.to_json_line()).unwrap();
    assert_eq!(doc["connectors"][0]["last_sync_status"], "incomplete");

    // A complete sync clears the degradation.
    record(&ledger, "shop", "ok", now - Duration::minutes(1));
    let (code, report) = healthcheck(&manifest, &opts(Some(3600), now));
    assert_eq!(code, EXIT_HEALTHY, "{}", report.to_json_line());
}
