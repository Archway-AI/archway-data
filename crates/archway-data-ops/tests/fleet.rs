mod common;

use std::{fs, path::Path};

use archway_data_ledger::{SyncLedger, SyncResult};
use archway_data_manifest::{StoreManifest, load_manifest};
use archway_data_ops::{HealthOptions, OpsError, aggregate_fleet_health};
use chrono::{Duration, Utc};
use common::{dlt_source, temp_root, write_manifest};
use serde_json::json;

fn tenant(root: &Path, id: &str, names: &[&str]) -> StoreManifest {
    let dir = root.join(id);
    fs::create_dir(&dir).unwrap();
    let connectors = names
        .iter()
        .map(|name| {
            let mut connector = dlt_source(name, &dir.join("opt/python"), 60);
            connector["consumer_id"] = json!(id);
            connector
        })
        .collect();
    load_manifest(&write_manifest(
        &dir,
        connectors,
        json!({"merchant_id": id}),
    ))
    .unwrap()
}

#[test]
fn rejects_duplicate_merchant_ids_across_manifests() {
    let (_tmp, root) = temp_root();
    let first = tenant(&root, "merchant", &["shop"]);
    let other_dir = root.join("other");
    fs::create_dir(&other_dir).unwrap();
    let second = tenant(&other_dir, "merchant", &["pay"]);
    let err = aggregate_fleet_health(&[first, second], &HealthOptions::default()).unwrap_err();
    assert!(
        matches!(err, OpsError::InvalidArgument(message) if message.contains("duplicate merchant_id"))
    );
}

#[test]
fn summarizes_mixed_tenants_with_only_current_connector_gauges_and_no_private_fields() {
    let (_tmp, root) = temp_root();
    let active = tenant(&root, "active", &["shop", "pay"]);
    let stale = tenant(&root, "stale", &["shop"]);
    let missing = tenant(&root, "missing", &["shop"]);
    let missing_state = missing.state_root.clone();
    let now = Utc::now();

    let ledger = SyncLedger::open(&active.state_root).unwrap();
    for (connector, run_id, rows) in [
        ("shop", "previous-run", 100),
        ("shop", "private-run-id", 12),
        ("pay", "current", 3),
        ("removed", "old-connector", 1000),
    ] {
        ledger
            .record_telemetry(connector, run_id, 1, rows, 0, 0, None, now)
            .unwrap();
    }

    let ledger = SyncLedger::open(&stale.state_root).unwrap();
    ledger
        .record_sync_result(
            "shop",
            &SyncResult::new("failed", now, now, now + Duration::minutes(15)),
        )
        .unwrap();
    ledger
        .record_telemetry("shop", "private-run-id", 0, 9, 0, 0, None, now)
        .unwrap();

    let report = aggregate_fleet_health(
        &[active, stale, missing],
        &HealthOptions {
            max_failures: 1,
            now: Some(now),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&report).unwrap(),
        json!({
            "total_tenants": 3, "healthy_tenants": 1, "unhealthy_tenants": 2,
            "total_connectors": 4, "total_rows": 24,
            "per_tenant": [
                {"merchant_id":"active", "status":"healthy", "total_connectors":2, "total_rows":15},
                {"merchant_id":"stale", "status":"degraded", "total_connectors":1, "total_rows":9},
                {"merchant_id":"missing", "status":"unhealthy", "total_connectors":1, "total_rows":null}
            ]
        })
    );
    assert!(!missing_state.exists());
}
