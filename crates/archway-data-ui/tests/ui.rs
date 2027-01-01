#![forbid(unsafe_code)]

use archway_data_ledger::{ColumnFingerprint, LEDGER_FILENAME, RunRecord, SyncLedger, SyncResult};
use archway_data_manifest::{SchemaDriftPolicy, canonical_connector_scope, load_manifest};
use archway_data_ops::{HealthOptions, write_sync_receipt};
use archway_data_ui::{DEFAULT_UI_ADDR, bind, router, router_at};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{Duration, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    time::SystemTime,
};
use tower::ServiceExt;

fn setup() -> (tempfile::TempDir, PathBuf, Router) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let python = root.join("python");
    fs::write(&python, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&python, fs::Permissions::from_mode(0o700)).unwrap();
    let merchant = "example-store";
    let (pipeline, _) =
        canonical_connector_scope("shopify", merchant, "example-shop", None).unwrap();
    let doc = json!({
        "schema":"archway.sync-manifest/2","merchant_id":merchant,
        "work_root":root.join("work"),"state_root":root.join("state"),"receipt_dir":root.join("receipts"),
        "default_venv_python":python,"connectors":[{
            "name":"shop","provider":"shopify","consumer_id":merchant,"account_id":"example-shop",
            "pipeline_name":pipeline,"dataset_name":"src_shop","database_filename":"shop_raw.duckdb",
            "required_env":["SHOPIFY_ADMIN_ACCESS_TOKEN"],"schedule":{"interval_seconds":900},
            "schema_drift_policy":"freeze",
            "publish_targets":[{"name":"reporting","destination":{
                "kind":"clickhouse","endpoint_url":"https://db.example.com","database":"private_db",
                "username_env":"UI_TEST_USER","password_env":"UI_TEST_PASS"
            },"write_mode":"replace","tables":["private_table"],"live":true}],
            "incremental":{"shop_id":merchant,"shop_url":"https://example.myshopify.com","admin_api_version":"2025-10"}
        }]
    });
    let path = root.join("manifest.json");
    fs::write(&path, doc.to_string()).unwrap();
    let app = router(load_manifest(&path).unwrap(), HealthOptions::default());
    (tmp, root, app)
}

async fn get(app: &Router, path: &str, code: u16) -> String {
    request(app, path, &[("host", DEFAULT_UI_ADDR)], code).await
}

async fn request(app: &Router, path: &str, fields: &[(&str, &str)], code: u16) -> String {
    let mut req = Request::get(path);
    for &(name, value) in fields {
        req = req.header(name, value);
    }
    let response = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), code);
    let (parts, body) = response.into_parts();
    let headers = parts.headers;
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert_eq!(headers["x-frame-options"], "DENY");
    assert_eq!(headers["referrer-policy"], "no-referrer");
    assert_eq!(headers["cache-control"], "no-store");
    let csp = headers["content-security-policy"].to_str().unwrap();
    for directive in [
        "default-src 'self'",
        "frame-ancestors 'none'",
        "base-uri 'none'",
        "form-action 'none'",
        "connect-src 'self'",
    ] {
        assert!(csp.split("; ").any(|d| d == directive));
    }
    assert!(csp.contains("script-src 'sha256-"));
    assert!(!csp.contains("script-src 'unsafe-inline'"));
    if matches!(code, 200 | 503) {
        let mime = if path == "/" {
            "text/html"
        } else {
            "application/json"
        };
        assert!(headers["content-type"].to_str().unwrap().starts_with(mime));
    }
    let body = String::from_utf8(to_bytes(body, 1024 * 1024).await.unwrap().to_vec()).unwrap();
    if path == "/" && code == 200 {
        let script = body
            .split_once("<script>")
            .unwrap()
            .1
            .split_once("</script>")
            .unwrap()
            .0;
        let digest = STANDARD.encode(Sha256::digest(script));
        let expected = format!("script-src 'sha256-{digest}'");
        assert!(
            csp.split("; ").any(|d| d == expected),
            "expected {expected}"
        );
    }
    body
}

async fn api(app: &Router, path: &str, code: u16) -> Value {
    serde_json::from_str(&get(app, path, code).await).unwrap()
}

#[tokio::test]
async fn loopback_by_default() {
    assert_eq!(DEFAULT_UI_ADDR, "127.0.0.1:4120");
    let local = bind("127.0.0.1:0".parse().unwrap(), false).await.unwrap();
    assert!(local.local_addr().unwrap().ip().is_loopback());
    for addr in ["0.0.0.0:0", "[::]:0", "192.0.2.1:4120"] {
        assert_eq!(
            bind(addr.parse().unwrap(), false).await.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}

#[tokio::test]
async fn self_contained_and_missing_state_stays_missing() {
    let (_tmp, root, app) = setup();
    let html = get(&app, "/", 200).await;
    assert!(html.contains("<script>") && html.contains("<style>"));
    assert_eq!(html.matches("role=\"tab\"").count(), 4);
    assert_eq!(html.matches("role=\"tabpanel\"").count(), 4);
    for text in [
        "Overview",
        "Connectors &amp; Schema Drift",
        "Publish Receipts",
        "Doctor Preflight",
        "/api/doctor",
        "/api/receipts",
        "/api/overview",
    ] {
        assert!(html.contains(text));
    }
    for external in ["http://", "https://", "<script src", "<link ", "@import"] {
        assert!(!html.contains(external));
    }
    get(&app, "/unknown", 404).await;
    assert_eq!(api(&app, "/healthz", 503).await["status"], "unhealthy");
    assert_eq!(
        api(&app, "/api/receipts", 200).await,
        json!({"receipts":[]})
    );
    assert!(!root.join("state").exists() && !root.join("receipts").exists());
}

#[tokio::test]
async fn offline_preflight_and_configuration_work_before_first_sync() {
    let (_tmp, root, _) = setup();
    let path = root.join("manifest.json");
    let mut doc: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let connectors = doc["connectors"].as_array_mut().unwrap();
    for kind in ["rest_source", "sql_source"] {
        let spec = format!("{kind}.json");
        fs::write(root.join(&spec), r#"{"invalid":"hidden-spec-value"}"#).unwrap();
        connectors.push(json!({"kind":kind, "name":kind, "spec_path":spec,
            "database_filename":format!("{kind}_raw.duckdb"), "dataset_name":format!("src_{kind}"),
            "schedule":{"interval_seconds":3600}}));
    }
    connectors.push(
        json!({"name":"reviews","kind":"dlt_source","provider":"dlt_source",
        "consumer_id":"example-store","account_id":"reviews","pipeline_name":"reviews",
        "dataset_name":"src_reviews","database_filename":"reviews_raw.duckdb",
        "schedule":{"interval_seconds":3600},"incremental":{"lookback_days":1},
        "source":{"entrypoint":{"mode":"module","module":"example.reviews"},"args_template":[],
            "readonly_asserted":true}}),
    );
    fs::write(&path, doc.to_string()).unwrap();
    let app = router(load_manifest(&path).unwrap(), HealthOptions::default());
    let overview = api(&app, "/api/overview", 200).await;
    let rows = overview["connectors"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["archway_package", "rest_source", "sql_source", "dlt_source"]
    );
    assert_eq!(rows[0]["schema_drift_policy"], "freeze");
    assert_eq!(rows[1]["schema_drift_policy"], "evolve");
    assert_eq!(
        rows[0]["publish_targets"],
        json!([{"name":"reporting","destination_kind":"clickhouse"}])
    );
    assert_eq!(rows[1]["publish_targets"], json!([]));
    for needle in [
        "https://",
        "private_",
        "UI_TEST_",
        "example.reviews",
        "hidden-spec-value",
    ] {
        assert!(!overview.to_string().contains(needle));
    }
    let doctor = api(&app, "/api/doctor", 200).await;
    assert_eq!(doctor["schema"], "archway.doctor/1");
    assert_eq!(doctor["status"], "fail");
    let checks = doctor["checks"].as_array().unwrap();
    assert!(
        checks
            .iter()
            .any(|c| c["name"] == "work_root" && c["status"] == "fail")
    );
    assert!(
        checks
            .iter()
            .any(|c| c["name"] == "source_spec" && c["status"] == "fail")
    );
    for check in checks {
        assert!(matches!(
            check["status"].as_str(),
            Some("ok" | "warn" | "fail")
        ));
        assert!(check["name"].is_string() && check["detail"].is_string());
    }
    for needle in ["hidden-spec-value", "https://", root.to_str().unwrap()] {
        assert!(!doctor.to_string().contains(needle));
    }
    for dir in ["work", "state", "receipts"] {
        assert!(!root.join(dir).exists());
    }
    let response = app
        .oneshot(
            Request::post("/api/doctor")
                .header("host", DEFAULT_UI_ADDR)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 405);
}

fn fingerprint(dir: &Path) -> Vec<(PathBuf, SystemTime, Vec<u8>)> {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let path = e.unwrap().path();
            let meta = path.metadata().unwrap();
            let bytes = fs::read(&path).unwrap();
            (path, meta.modified().unwrap(), bytes)
        })
        .collect();
    entries.sort();
    entries
}

#[tokio::test]
async fn overview_reads_uncheckpointed_frames_without_touching_wal() {
    let (_tmp, root, app) = setup();
    let state = root.join("state");
    let ledger = SyncLedger::open(&state).unwrap();
    let now = Utc::now() - Duration::seconds(90);
    ledger
        .record_sync_result(
            "shop",
            &SyncResult::new("ok", now, now, now + Duration::hours(1)),
        )
        .unwrap();
    ledger.record_parity_status("shop", "match", now).unwrap();
    let column = ColumnFingerprint {
        schema: "private_schema".into(),
        table: "private_table".into(),
        column_name: "private_column".into(),
        data_type: "VARCHAR".into(),
        is_nullable: true,
    };
    ledger
        .record_and_evaluate_schema_drift("shop", SchemaDriftPolicy::Freeze, &[column], now)
        .unwrap();
    ledger
        .record_and_evaluate_schema_drift("shop", SchemaDriftPolicy::Freeze, &[], now)
        .unwrap();
    let day = now.date_naive();
    ledger
        .seed_backfill_chunks("shop", &[(day, day)], "history")
        .unwrap();
    ledger
        .record_run(&RunRecord {
            run_id: "private-id".into(),
            mode: "sync".into(),
            started_at_utc: now,
            finished_at_utc: now,
            connectors_ok: 1,
            connectors_failed: 0,
            total_wall_seconds: 1.0,
            receipt_path: Some("private-path".into()),
            receipt_connector_names: vec![],
            receipt_sha256: None,
        })
        .unwrap();
    assert_eq!(api(&app, "/healthz", 200).await["status"], "healthy");
    let writer = rusqlite::Connection::open(state.join(LEDGER_FILENAME)).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
        UPDATE connector_state SET consecutive_failures=3,last_sync_status='failed';",
        )
        .unwrap();
    for suffix in ["", "-wal", "-shm"] {
        assert!(
            state
                .join(format!("{LEDGER_FILENAME}{suffix}"))
                .metadata()
                .unwrap()
                .len()
                > 0
        );
    }
    let before = fingerprint(&state);
    let overview = api(&app, "/api/overview", 200).await;
    let c = &overview["connectors"][0];
    assert_eq!(c["name"], "shop");
    assert_eq!(c["last_sync_status"], "failed");
    assert_eq!(c["consecutive_failures"], 3);
    assert!(c["lag_seconds"].as_f64().unwrap() >= 89.0);
    assert_eq!(c["last_parity_status"], "match");
    assert_eq!(
        c["schema_drift"],
        json!({"evolved":0,"warned":0,"frozen":1})
    );
    assert!(!overview.to_string().contains("private_"));
    api(&app, "/api/doctor", 200).await;
    assert_eq!(c["backfill"]["pending"], 1);
    assert_eq!(overview["recent_runs"][0]["connectors_ok"], 1);
    assert!(!overview.to_string().contains("private-"));
    assert_eq!(api(&app, "/healthz", 503).await["status"], "degraded");
    assert_eq!(before, fingerprint(&state));
}

#[tokio::test]
async fn receipts_refuse_links_traversal_and_payloads() {
    let (_tmp, root, app) = setup();
    let dir = root.join("receipts");
    let doc = json!({"run_id":"safe","status":"ok","mode":"sync","connectors_ok":2,
        "token":"hidden","connectors":[{"rows":[{"email":"hidden"}]}],"started_at_utc":"hidden"});
    let paths = write_sync_receipt(&dir, &doc, &[]).unwrap();
    assert_eq!(
        paths.json_path.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    let outside =
        write_sync_receipt(&root.join("other"), &json!({"run_id":"linked"}), &[]).unwrap();
    symlink(&outside.run_dir, dir.join("linked")).unwrap();
    let file = write_sync_receipt(&root.join("other"), &json!({"run_id":"file"}), &[]).unwrap();
    fs::create_dir(dir.join("file")).unwrap();
    symlink(file.json_path, dir.join("file/summary.json")).unwrap();
    for id in ["bad..name", "large"] {
        fs::create_dir(dir.join(id)).unwrap();
        let mut text = json!({"schema":"archway.sync-receipt/1","run_id":id}).to_string();
        if id == "large" {
            text.push_str(&" ".repeat(256 * 1024));
        }
        fs::write(dir.join(id).join("summary.json"), text).unwrap();
    }
    let data = api(&app, "/api/receipts?path=../other", 200).await;
    assert_eq!(data["receipts"].as_array().unwrap().len(), 1);
    assert_eq!(data["receipts"][0]["run_id"], "safe");
    assert_eq!(data["receipts"][0]["connectors_ok"], 2);
    assert!(!data.to_string().contains("hidden"));
    get(&app, "/api/receipts/%2e%2e/other", 404).await;
}

#[tokio::test]
async fn publish_inspection_excludes_payloads_and_diagnostics() {
    let (_tmp, root, app) = setup();
    let dir = root.join("receipts");
    let receipt = json!({"schema":"archway.destination-publish/1","publish_id":"published",
        "connector_name":"shop","destination_kind":"clickhouse","rows_exported":12,
        "wall_ms":15,"replayed":false,"bytes_written":212,"tables_published":["hidden"],
        "warnings":["hidden"],"manifest_path":"https://hidden.example","checksums":{"hidden":"hidden"}});
    let sync = json!({"run_id":"batch","mode":"sync","connectors_ok":1,
    "connectors":[{"name":"shop","auto_publish":{
        "schema":"archway.auto-publish/1","run_id":"batch","results":[
            {"name":"reporting","ok":true,"receipt":receipt},
            {"name":"hidden","ok":false,"error":"hidden diagnostics"},
            {"name":"hidden","ok":true,"receipt":{"schema":"archway.destination-publish/1",
                "destination_kind":"https://hidden.example","rows_exported":"hidden"}}
        ]
    }}]});
    write_sync_receipt(&dir, &sync, &[]).unwrap();
    fs::create_dir(dir.join("published")).unwrap();
    fs::write(dir.join("published/summary.json"), receipt.to_string()).unwrap();
    let data = api(&app, "/api/receipts", 200).await;
    let items = data["receipts"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    let batch = items.iter().find(|r| r["run_id"] == "batch").unwrap();
    assert_eq!(batch["connectors_ok"], 1);
    let outcomes = &batch["publishes"];
    assert_eq!(
        outcomes[0],
        json!({"connector_name":"shop","target_name":"reporting","ok":true,
        "destination_kind":"clickhouse","status":"ok","rows_exported":12,"wall_ms":15,
        "bytes_written":212,"table_count":1,"replayed":false})
    );
    assert_eq!(outcomes[1]["status"], "failed");
    assert!(outcomes[2]["destination_kind"].is_null());
    let standalone = items
        .iter()
        .find(|r| r["publish_id"] == "published")
        .unwrap();
    assert_eq!(standalone["publishes"][0]["rows_exported"], 12);
    assert!(!data.to_string().contains("hidden"));
}

#[tokio::test]
async fn receipts_order_by_modification_time_and_cap_at_twenty() {
    let (_tmp, root, app) = setup();
    for n in 1..=22 {
        let paths = write_sync_receipt(
            &root.join("receipts"),
            &json!({"run_id":format!("run-{n}")}),
            &[],
        )
        .unwrap();
        fs::File::options()
            .write(true)
            .open(paths.json_path)
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(n))
            .unwrap();
    }
    let data = api(&app, "/api/receipts", 200).await;
    let items = data["receipts"].as_array().unwrap();
    assert_eq!(items.len(), 20);
    assert_eq!(items[0]["run_id"], "run-22");
    assert_eq!(items[19]["run_id"], "run-3");
}

#[tokio::test]
async fn swapped_receipt_root_is_refused() {
    let (_tmp, root, app) = setup();
    write_sync_receipt(&root.join("other"), &json!({"run_id":"outside"}), &[]).unwrap();
    symlink(root.join("other"), root.join("receipts")).unwrap();
    let body = get(&app, "/api/receipts", 503).await;
    assert!(!body.contains("outside"));
    assert!(!body.contains(root.to_str().unwrap()));
}

#[tokio::test]
async fn rejects_foreign_hosts() {
    let (_tmp, _root, app) = setup();
    for path in ["/", "/api/overview", "/api/doctor", "/api/receipts"] {
        request(&app, path, &[], 421).await;
        for host in [
            "evil.example",
            "localhost",
            "127.0.0.1:4121",
            "localhost.evil.example:4120",
        ] {
            request(&app, path, &[("host", host)], 421).await;
        }
        request(
            &app,
            path,
            &[("host", DEFAULT_UI_ADDR), ("host", "evil.example")],
            421,
        )
        .await;
        for origin in [
            "https://evil.example",
            "null",
            "http://localhost:4121",
            "http://evil.example@localhost:4120",
        ] {
            request(
                &app,
                path,
                &[("host", DEFAULT_UI_ADDR), ("origin", origin)],
                403,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn accepts_only_bound_and_loopback_authorities_on_the_listener_port() {
    let (_tmp, root, app) = setup();
    let _ledger = SyncLedger::open(root.join("state")).unwrap();
    for host in [DEFAULT_UI_ADDR, "localhost:4120", "[::1]:4120"] {
        request(
            &app,
            "/api/overview",
            &[("host", host), ("origin", &format!("http://{host}"))],
            200,
        )
        .await;
    }
    let app = router_at(
        load_manifest(&root.join("manifest.json")).unwrap(),
        HealthOptions::default(),
        "192.0.2.1:80".parse().unwrap(),
    );
    for host in [
        "192.0.2.1:80",
        "192.0.2.1",
        "localhost",
        "127.0.0.1",
        "[::1]",
    ] {
        request(&app, "/", &[("host", host)], 200).await;
    }
    for host in ["evil.example:80", DEFAULT_UI_ADDR] {
        request(&app, "/", &[("host", host)], 421).await;
    }
}

#[tokio::test]
async fn scrubs_manifest_credential_from_all_endpoints() {
    // Match a visible merchant ID and receipt ID in an isolated process.
    const SECRET: &str = "example-store";
    if std::env::var_os("UI_TEST_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .env("UI_TEST_CHILD", "1")
            .env("SHOPIFY_ADMIN_ACCESS_TOKEN", SECRET)
            .env("UI_TEST_PASS", "reporting")
            .args(["--exact", "scrubs_manifest_credential_from_all_endpoints"])
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let (_tmp, root, app) = setup();
    let ledger = SyncLedger::open(root.join("state")).unwrap();
    let now = Utc::now();
    ledger
        .record_sync_result(
            "shop",
            &SyncResult::new("ok", now, now, now + Duration::hours(1)),
        )
        .unwrap();
    let receipt =
        write_sync_receipt(&root.join("receipts"), &json!({"run_id": SECRET}), &[]).unwrap();
    assert!(
        fs::read_to_string(receipt.json_path)
            .unwrap()
            .contains(SECRET)
    );
    for path in ["/api/overview", "/healthz", "/api/receipts"] {
        let body = get(&app, path, 200).await;
        assert!(!body.contains(SECRET));
        assert!(body.contains("[REDACTED]"));
        assert!(!body.contains("reporting"));
    }
    let doctor = api(&app, "/api/doctor", 200).await;
    assert!(
        doctor["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "publish_credentials"
                && c["status"] == "warn"
                && c["detail"].as_str().unwrap().contains("[REDACTED]"))
    );
    assert!(!doctor.to_string().contains("reporting"));
    assert!(!doctor.to_string().contains(SECRET));
}
