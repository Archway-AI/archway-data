//! Receipt and stateful webhook alert lifecycle tests against a loopback webhook.

mod common;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};

use archway_data_core::pyfmt::sha256_hex;
use archway_data_ops::{AlertManager, AlertOutcome, write_sync_receipt};
use common::*;
use serde_json::{Value, json};

const SECRET: &str = "sk_live_fixture_secret_998877";

struct Hook {
    server: MockServer,
    status: Arc<AtomicU16>,
}

async fn hook() -> Hook {
    let status = Arc::new(AtomicU16::new(200));
    let s = Arc::clone(&status);
    let server =
        MockServer::start(move |_| Reply::json(s.load(Ordering::SeqCst), json!({"ok": true})))
            .await;
    Hook { server, status }
}

impl Hook {
    fn url(&self) -> String {
        format!(
            "{}/hooks/archway?token=hook-fixture-token",
            self.server.url()
        )
    }

    fn bodies(&self) -> Vec<Value> {
        self.server
            .requests()
            .iter()
            .map(|r| serde_json::from_str(&r.body).unwrap())
            .collect()
    }
}

fn manager(root: &Path, url: &str) -> Arc<AlertManager> {
    Arc::new(
        AlertManager::new(
            root.join("state"),
            MERCHANT,
            url,
            &[SECRET.to_string()],
            5.0,
        )
        .unwrap(),
    )
}

async fn dispatch(m: &Arc<AlertManager>, summary: Value) -> AlertOutcome {
    Arc::clone(m).dispatch_async(summary, None).await.unwrap()
}

fn sync_summary(status: &str, failures: i64, error: &str) -> Value {
    json!({
        "run_id": "run-1", "mode": "sync", "status": status,
        "connectors_ok": i64::from(status == "ok"), "connectors_failed": i64::from(status != "ok"),
        "connectors": [{
            "name": "shop", "provider": "shopify", "status": status, "consecutive_failures": failures,
            "diagnostic_code": if status == "ok" { Value::Null } else { json!("http_500") }, "error": error
        }]
    })
}

fn alert_state(root: &Path) -> Option<Value> {
    fs::read(root.join("state/alert-state.json"))
        .ok()
        .map(|b| serde_json::from_slice(&b).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_failure_opens_once_stays_quiet_and_resolves_once() {
    let h = hook().await;
    let (_tmp, root) = temp_root();
    let m = manager(&root, &h.url());

    // A single failure is not yet an incident for scheduled syncs.
    let out = dispatch(&m, sync_summary("failed", 1, "boom at 12:00:01")).await;
    assert_eq!(
        out.to_value(),
        json!({"sent": false, "reason": "no_incident_change"})
    );
    assert!(h.bodies().is_empty());

    let out = dispatch(
        &m,
        sync_summary("failed", 2, "boom at 12:00:01 request=abc"),
    )
    .await;
    assert_eq!(out.to_value(), json!({"sent": true, "http_status": 200}));
    let bodies = h.bodies();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["status"], json!("open"));
    assert_eq!(bodies[0]["alert_kind"], json!("sync_failure"));
    assert_eq!(
        bodies[0]["failed_connectors"][0]["error"],
        json!("http_500")
    );
    let state = alert_state(&root).unwrap();
    assert_eq!(state, json!({"sync_failure:shop": sha256_hex(b"http_500")}));
    let mode = fs::metadata(root.join("state/alert-state.json"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);

    // Volatile error text changes; the fingerprint (diagnostic code) does not.
    for text in [
        "boom at 12:15:07 request=def",
        "connection reset by peer 10.0.0.7",
    ] {
        let out = dispatch(&m, sync_summary("failed", 3, text)).await;
        assert_eq!(out.reason.as_deref(), Some("no_incident_change"));
    }
    assert_eq!(h.bodies().len(), 1);

    let out = dispatch(&m, sync_summary("ok", 0, "")).await;
    assert!(out.sent);
    let bodies = h.bodies();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[1]["status"], json!("resolved"));
    assert_eq!(bodies[1]["failed_connectors"], json!([]));
    assert_eq!(alert_state(&root).unwrap(), json!({}));

    let out = dispatch(&m, sync_summary("ok", 0, "")).await;
    assert_eq!(out.reason.as_deref(), Some("no_incident_change"));
    assert_eq!(h.bodies().len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn backfill_failure_alerts_on_first_failure() {
    let h = hook().await;
    let (_tmp, root) = temp_root();
    let m = manager(&root, &h.url());
    let summary = json!({
        "run_id": "bf-1", "mode": "backfill",
        "connectors": [{"name": "shop", "provider": "shopify", "status": "failed", "consecutive_failures": 1,
                         "error": "chunk 2024-01-01 failed"}]
    });
    let out = dispatch(&m, summary).await;
    assert!(out.sent);
    let body = &h.bodies()[0];
    assert_eq!(body["alert_kind"], json!("backfill_failure"));
    assert_eq!(body["mode"], json!("backfill"));
    assert_eq!(
        body["failed_connectors"][0]["error"],
        json!("chunk 2024-01-01 failed")
    );
    assert!(
        alert_state(&root)
            .unwrap()
            .get("backfill_failure:shop")
            .is_some()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn post_transform_failure_alerts_for_store_views() {
    let h = hook().await;
    let (_tmp, root) = temp_root();
    let m = manager(&root, &h.url());
    let mut summary = sync_summary("ok", 0, "");
    summary["post_transform"] =
        json!({"status": "failed", "diagnostic_code": "store_views_refresh_failed"});
    let out = dispatch(&m, summary.clone()).await;
    assert!(out.sent);
    let bodies = h.bodies();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["alert_kind"], json!("post_transform_failure"));
    assert_eq!(bodies[0]["connector_name"], json!("store_views"));
    summary["post_transform"] = json!({"status": "ok"});
    assert!(dispatch(&m, summary).await.sent);
    assert_eq!(h.bodies()[1]["status"], json!("resolved"));
}

#[tokio::test(flavor = "multi_thread")]
async fn reconcile_error_and_parity_mismatch_alert() {
    let h = hook().await;
    let (_tmp, root) = temp_root();
    let m = manager(&root, &h.url());
    let result = json!({
        "run_id": "rec-1", "status": "failed",
        "checks": [
            {"name": "orders_count", "connector": "shop", "status": "error", "diagnostic_code": "reference_unreachable"},
            {"name": "revenue", "connector": "pay", "status": "mismatch"}
        ]
    });
    let out = dispatch(&m, result).await;
    assert!(out.sent);
    assert_eq!(out.deliveries.len(), 2);
    let kinds: Vec<(String, String)> = h
        .bodies()
        .iter()
        .map(|b| {
            (
                b["alert_kind"].as_str().unwrap().into(),
                b["mode"].as_str().unwrap().into(),
            )
        })
        .collect();
    assert!(kinds.contains(&("reconcile_error".into(), "reconcile".into())));
    assert!(kinds.contains(&("parity_mismatch".into(), "reconcile".into())));
    let state = alert_state(&root).unwrap();
    assert_eq!(
        state["reconcile_error:shop"],
        json!(sha256_hex(br#"["reference_unreachable"]"#))
    );
    assert_eq!(
        state["parity_mismatch:pay"],
        json!(sha256_hex(br#"["parity_mismatch"]"#))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_delivery_does_not_advance_state() {
    let h = hook().await;
    let (_tmp, root) = temp_root();
    let m = manager(&root, &h.url());
    h.status.store(500, Ordering::SeqCst);
    let out = dispatch(&m, sync_summary("failed", 2, "x")).await;
    assert_eq!(out.to_value(), json!({"sent": false, "http_status": 500}));
    assert!(
        alert_state(&root).is_none(),
        "state must only advance after a 2xx delivery"
    );

    h.status.store(302, Ordering::SeqCst);
    assert!(!dispatch(&m, sync_summary("failed", 2, "x")).await.sent);
    assert!(alert_state(&root).is_none());

    h.status.store(200, Ordering::SeqCst);
    assert!(dispatch(&m, sync_summary("failed", 2, "x")).await.sent);
    assert!(
        alert_state(&root)
            .unwrap()
            .get("sync_failure:shop")
            .is_some()
    );
    assert_eq!(h.bodies().len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn payloads_are_secret_scrubbed() {
    let h = hook().await;
    let (_tmp, root) = temp_root();
    let m = manager(&root, &h.url());
    let summary = json!({
        "run_id": "run-2", "mode": "sync",
        "connectors": [{"name": "pay", "provider": "stripe", "status": "failed", "consecutive_failures": 4,
                         "error": format!("401 for key {SECRET} via {}", h.url())}]
    });
    assert!(dispatch(&m, summary).await.sent);
    let raw = &h.server.requests()[0].body;
    assert!(!raw.contains(SECRET), "{raw}");
    assert!(!raw.contains("hook-fixture-token"), "{raw}");
    assert!(raw.contains("[REDACTED]"));
    assert_eq!(
        h.server.requests()[0]
            .headers
            .get("content-type")
            .map(String::as_str),
        Some("application/json")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn unsafe_webhooks_and_state_are_refused() {
    let (_tmp, root) = temp_root();
    for (url, reason) in [
        ("http://hooks.example.com/x", "invalid_webhook_url"),
        ("https://169.254.169.254/x", "invalid_webhook_url"),
        ("", "webhook_env_unset"),
    ] {
        let m = manager(&root, url);
        let out = dispatch(&m, sync_summary("failed", 5, "x")).await;
        assert_eq!(
            out.to_value(),
            json!({"sent": false, "reason": reason}),
            "{url}"
        );
    }
    let h = hook().await;
    fs::create_dir_all(root.join("state")).unwrap();
    fs::write(root.join("decoy.json"), "{}").unwrap();
    std::os::unix::fs::symlink(root.join("decoy.json"), root.join("state/alert-state.json"))
        .unwrap();
    let m = manager(&root, &h.url());
    assert!(
        Arc::clone(&m)
            .dispatch_async(sync_summary("failed", 5, "x"), None)
            .await
            .is_err()
    );
    assert!(h.bodies().is_empty());
}

#[test]
fn receipts_are_atomic_0600_scrubbed_and_checksummed() {
    let (_tmp, root) = temp_root();
    let receipts = root.join("receipts");
    let summary = json!({
        "run_id": "20260101T000000Z-abc", "merchant_id": MERCHANT, "mode": "sync", "status": "failed",
        "started_at_utc": "2026-01-01T00:00:00+00:00", "finished_at_utc": "2026-01-01T00:01:00+00:00",
        "total_wall_seconds": 60.0, "connectors_ok": 1, "connectors_failed": 1, "connectors_incomplete": 2, "connectors_skipped": 0,
        "connectors": [
            {"name": "shop", "provider": "shopify", "status": "ok", "elapsed_seconds": 12.5,
             "transform": {"transform_mode": "compiled_dag"}},
            {"name": "pay", "provider": "stripe", "status": "failed", "elapsed_seconds": 1,
             "error": format!("bad key {SECRET}\nretry | later")}
        ],
        format!("note-{SECRET}"): "keys are scrubbed too"
    });
    let paths = write_sync_receipt(&receipts, &summary, &[SECRET.to_string()]).unwrap();
    for p in [
        &paths.json_path,
        &paths.markdown_path,
        &paths.checksums_path,
    ] {
        assert_eq!(fs::metadata(p).unwrap().permissions().mode() & 0o777, 0o600);
        assert!(!fs::read_to_string(p).unwrap().contains(SECRET));
    }
    let json_text = fs::read_to_string(&paths.json_path).unwrap();
    let doc: Value = serde_json::from_str(&json_text).unwrap();
    assert_eq!(doc["schema"], json!("archway.sync-receipt/1"));
    assert!(json_text.ends_with("}\n") && json_text.starts_with("{\n  \""));
    let md = fs::read_to_string(&paths.markdown_path).unwrap();
    assert!(
        md.contains("| `shop` | `shopify` | `ok` | `12.5` | `compiled_dag` | - |"),
        "{md}"
    );
    assert!(md.contains("- **Total Wall Time:** `60.0s`"));
    assert!(
        md.contains("- **Connectors:** `1` ok / `1` failed / `2` incomplete / `0` skipped"),
        "{md}"
    );
    assert!(md.contains("bad key [REDACTED] retry \\| later"), "{md}");
    let sums = fs::read_to_string(&paths.checksums_path).unwrap();
    assert_eq!(
        sums,
        format!(
            "{}  summary.json\n{}  summary.md\n",
            sha256_hex(json_text.as_bytes()),
            sha256_hex(md.as_bytes())
        )
    );
    assert_eq!(paths.json_sha256, sha256_hex(json_text.as_bytes()));
}

#[test]
fn receipts_refuse_bad_run_ids_symlinks_and_duckdb_artifacts() {
    let (_tmp, root) = temp_root();
    let receipts = root.join("receipts");
    for bad in [json!("../escape"), json!("a..b"), json!(""), json!(7)] {
        assert!(
            write_sync_receipt(&receipts, &json!({"run_id": bad}), &[]).is_err(),
            "{bad}"
        );
    }
    let run_dir = receipts.join("run-a");
    fs::create_dir_all(&run_dir).unwrap();
    fs::write(root.join("target.txt"), "x").unwrap();
    std::os::unix::fs::symlink(root.join("target.txt"), run_dir.join("summary.json")).unwrap();
    assert!(write_sync_receipt(&receipts, &json!({"run_id": "run-a"}), &[]).is_err());
    assert_eq!(fs::read_to_string(root.join("target.txt")).unwrap(), "x");

    let run_dir = receipts.join("run-b");
    fs::create_dir_all(&run_dir).unwrap();
    fs::write(run_dir.join("raw.duckdb"), "").unwrap();
    assert!(write_sync_receipt(&receipts, &json!({"run_id": "run-b"}), &[]).is_err());

    std::os::unix::fs::symlink(root.join("elsewhere"), receipts.join("run-c")).unwrap();
    assert!(write_sync_receipt(&receipts, &json!({"run_id": "run-c"}), &[]).is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_count_gates_sync_alerts() {
    use archway_data_ledger::{SyncLedger, SyncResult};
    let h = hook().await;
    let (_tmp, root) = temp_root();
    let ledger = SyncLedger::open(root.join("state")).unwrap();
    let now = chrono::Utc::now();
    ledger
        .record_sync_result("shop", &SyncResult::new("failed", now, now, now))
        .unwrap();
    let m = manager(&root, &h.url());
    let run = |summary: Value| {
        let (m, ledger) = (Arc::clone(&m), ledger.clone());
        async move { m.dispatch_async(summary, Some(ledger)).await.unwrap() }
    };
    // The summary claims 5 failures, but the ledger (authoritative) has 1: stay quiet.
    assert_eq!(
        run(sync_summary("failed", 5, "x")).await.reason.as_deref(),
        Some("no_incident_change")
    );
    ledger
        .record_sync_result("shop", &SyncResult::new("failed", now, now, now))
        .unwrap();
    assert!(run(sync_summary("failed", 0, "x")).await.sent);
    // A summary row that disagrees with the ledger's latest status is ignored entirely.
    assert_eq!(
        run(sync_summary("ok", 0, "")).await.reason.as_deref(),
        Some("no_incident_change")
    );
    assert_eq!(h.bodies().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn webhook_summary_carries_the_incomplete_connector_count() {
    let h = hook().await;
    let (_tmp, root) = temp_root();
    let m = manager(&root, &h.url());
    let mut summary = sync_summary("incomplete", 0, "");
    summary["connectors_incomplete"] = json!(1);
    summary["connectors_failed"] = json!(0);
    let out = dispatch(&m, summary).await;
    assert!(out.sent, "{:?}", out.to_value());
    let bodies = h.bodies();
    assert_eq!(bodies[0]["connectors_incomplete"], json!(1));
    assert_eq!(bodies[0]["connectors_failed"], json!(0));
}
