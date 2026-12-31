//! Loopback observability server tests.

mod common;

use std::net::SocketAddr;

use archway_data_ledger::{MetadataUpdate, RunRecord, SyncLedger, SyncResult};
use archway_data_manifest::load_manifest;
use archway_data_ops::healthcheck::HealthOptions;
use archway_data_ops::{MetricsServer, MetricsState, render_metrics};
use chrono::{Duration, Utc};
use common::*;
use serde_json::{Value, json};

const TOKEN: &str = "shpat_metrics_fixture_secret";

fn seed(root: &std::path::Path, shop_failures: usize) {
    let ledger = SyncLedger::open(root.join("state")).unwrap();
    let now = Utc::now();
    let shop_ok = SyncResult::new(
        "ok",
        now - Duration::seconds(40),
        now - Duration::seconds(30),
        now,
    );
    ledger.record_sync_result("shop", &shop_ok).unwrap();
    let mut pay_ok = SyncResult::new("ok", now, now, now);
    pay_ok.metadata = MetadataUpdate {
        rows_loaded: Some(1234),
        worker_wall_ms: Some(5678),
        ..MetadataUpdate::default()
    };
    ledger.record_sync_result("pay", &pay_ok).unwrap();
    for _ in 0..shop_failures {
        ledger
            .record_sync_result("shop", &SyncResult::new("failed", now, now, now))
            .unwrap();
    }
    ledger.record_parity_status("pay", "ok", now).unwrap();
    for (i, mode) in ["sync", "sync", "backfill"].iter().enumerate() {
        ledger
            .record_run(&RunRecord {
                run_id: format!("run-{i}"),
                mode: (*mode).into(),
                started_at_utc: now - Duration::minutes(i as i64 + 1),
                finished_at_utc: now,
                connectors_ok: 2,
                connectors_failed: 0,
                total_wall_seconds: 1.5,
                receipt_path: None,
                receipt_connector_names: vec![],
                receipt_sha256: None,
            })
            .unwrap();
    }
}

fn state(root: &std::path::Path) -> MetricsState {
    let path = write_manifest(
        root,
        vec![
            shopify("shop", "https://example.myshopify.com"),
            stripe("pay", "https://api.stripe.com/v1"),
        ],
        json!({"alert_webhook_url_env": "ALERT_WEBHOOK_URL"}),
    );
    MetricsState::new(
        load_manifest(&path).unwrap(),
        HealthOptions {
            max_lag_seconds: Some(3600),
            ..HealthOptions::default()
        },
    )
}

async fn get(addr: SocketAddr, path: &str) -> (u16, String, String) {
    let resp = reqwest::get(format!("http://{addr}{path}")).await.unwrap();
    let status = resp.status().as_u16();
    let ctype = resp
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    (status, ctype, resp.text().await.unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn healthz_readyz_and_metrics_over_loopback() {
    let (_tmp, root) = temp_root();
    seed(&root, 1);
    let st = state(&root);
    let server = MetricsServer::bind("127.0.0.1:0".parse().unwrap(), false, st.clone())
        .await
        .unwrap();
    let addr = server.local_addr();
    assert!(addr.ip().is_loopback());

    assert_eq!(get(addr, "/readyz").await.0, 503);
    st.mark_ready();
    let (code, _, body) = get(addr, "/readyz").await;
    assert_eq!((code, body.as_str()), (200, r#"{"status":"ready"}"#));

    let (code, ctype, body) = get(addr, "/healthz").await;
    assert_eq!(code, 200, "{body}");
    assert_eq!(ctype, "application/json");
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["schema"], json!("archway.sync-health/1"));
    assert_eq!(doc["status"], json!("healthy"));

    let (code, ctype, body) = get(addr, "/metrics").await;
    assert_eq!(code, 200);
    assert!(ctype.starts_with("text/plain; version=0.0.4"));
    for line in [
        "archway_data_ledger_readable 1",
        "archway_data_connector_consecutive_failures{connector=\"shop\"} 1",
        "archway_data_connector_consecutive_failures{connector=\"pay\"} 0",
        "archway_data_connector_rows_loaded{connector=\"pay\"} 1234",
        "archway_data_connector_worker_wall_ms{connector=\"pay\"} 5678",
        "archway_data_runs_total{mode=\"backfill\"} 1",
        "archway_data_runs_total{mode=\"sync\"} 2",
        "archway_data_parity_status{connector=\"pay\",status=\"ok\"} 1",
        "# TYPE archway_data_runs_total counter",
        "# TYPE archway_data_connector_lag_seconds gauge",
    ] {
        assert!(
            body.lines().any(|l| l == line),
            "missing {line:?} in\n{body}"
        );
    }
    assert!(
        body.lines()
            .any(|l| l.starts_with("archway_data_connector_lag_seconds{connector=\"shop\"} "))
    );
    // Every sample line is `name{labels} number` or a comment.
    for l in body.lines().filter(|l| !l.starts_with('#')) {
        let (_, value) = l.rsplit_once(' ').unwrap();
        value
            .parse::<f64>()
            .unwrap_or_else(|_| panic!("bad sample {l:?}"));
    }
    assert_eq!(get(addr, "/nope").await.0, 404);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn degraded_healthz_is_503_and_responses_carry_no_secrets() {
    let (_tmp, root) = temp_root();
    seed(&root, 3);
    let st = state(&root);
    let server = MetricsServer::bind("127.0.0.1:0".parse().unwrap(), false, st)
        .await
        .unwrap();
    let (code, _, body) = get(server.local_addr(), "/healthz").await;
    assert_eq!(code, 503);
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["status"], json!("degraded"));
    let (_, _, metrics) = get(server.local_addr(), "/metrics").await;
    for text in [&body, &metrics] {
        assert!(
            !text.contains(TOKEN)
                && !text.contains("ALERT_WEBHOOK_URL")
                && !text.contains("myshopify")
        );
    }
    server.shutdown().await;
}

#[tokio::test]
async fn non_loopback_bind_requires_opt_in() {
    let (_tmp, root) = temp_root();
    let err = MetricsServer::bind("0.0.0.0:0".parse().unwrap(), false, state(&root))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("loopback"));
}

#[test]
fn metrics_without_a_ledger_report_unreadable() {
    let (_tmp, root) = temp_root();
    state(&root);
    let manifest = load_manifest(&root.join("manifest.json")).unwrap();
    let body = render_metrics(&manifest);
    assert!(body.contains("archway_data_ledger_readable 0"));
    assert!(body.contains("archway_data_connector_consecutive_failures{connector=\"shop\"} 0"));
    assert!(!root.join("state").exists());
}
