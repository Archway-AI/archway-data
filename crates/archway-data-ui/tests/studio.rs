#![forbid(unsafe_code)]

use archway_data_manifest::{StoreManifest, canonical_connector_scope, load_manifest};
use archway_data_ops::HealthOptions;
use archway_data_ui::{
    DEFAULT_UI_ADDR, StudioBackend, router, router_at_with_studio,
    studio::{MAX_QUERY_BODY_BYTES, STUDIO_CSP, STUDIO_HTML},
};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    sync::{Arc, Mutex},
};
use tower::ServiceExt;

const SECRET: &str = "shpat-studio-test-credential";

#[derive(Default)]
struct Fake {
    calls: Mutex<Vec<(String, String, usize)>>,
    kpis: Option<Value>,
}

impl StudioBackend for Fake {
    fn kpis(&self, _: &StoreManifest) -> Result<Value, String> {
        if let Some(doc) = &self.kpis {
            return Ok(doc.clone());
        }
        Ok(json!({
            "totals": {"net_sales": 1639.0, "orders": 24},
            "daily": [{"date": "2026-01-01", "net_sales": 80.1, "ad_spend": 10.0}],
            "note": format!("token {SECRET}"),
            "merchant_id": "spoofed",
        }))
    }

    fn schema(&self, _: &StoreManifest) -> Result<Value, String> {
        Ok(
            json!({"connectors": [{"connector": "shop", "status": "ok", "objects": [
                {"schema": "shop_fivetran", "name": "order", "kind": "view", "columns": []}
            ]}]}),
        )
    }

    fn query(
        &self,
        _: &StoreManifest,
        connector: &str,
        sql: &str,
        limit: usize,
    ) -> Result<Value, String> {
        self.calls
            .lock()
            .unwrap()
            .push((connector.into(), sql.into(), limit));
        if sql.contains("fail") {
            return Err(format!("query failed near {SECRET}"));
        }
        Ok(json!({
            "columns": [{"name": "token", "type": "VARCHAR"}],
            "rows": [[SECRET], ["plain"]],
            "row_count": 2,
            "truncated": false,
        }))
    }
}

fn manifest() -> (tempfile::TempDir, StoreManifest) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let python = root.join("python");
    fs::write(&python, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&python, fs::Permissions::from_mode(0o700)).unwrap();
    let merchant = "example-store";
    let (pipeline, _) =
        canonical_connector_scope("shopify", merchant, "example-shop", None).unwrap();
    let (paused, _) = canonical_connector_scope("shopify", merchant, "other-shop", None).unwrap();
    let doc = json!({
        "schema":"archway.sync-manifest/2","merchant_id":merchant,
        "work_root":root.join("work"),"state_root":root.join("state"),"receipt_dir":root.join("receipts"),
        "default_venv_python":python,"connectors":[{
            "name":"shop","provider":"shopify","consumer_id":merchant,"account_id":"example-shop",
            "pipeline_name":pipeline,"dataset_name":"src_shop","database_filename":"shop_raw.duckdb",
            "required_env":["SHOPIFY_ADMIN_ACCESS_TOKEN"],"schedule":{"interval_seconds":900},
            "incremental":{"shop_id":merchant,"shop_url":"https://example.myshopify.com","admin_api_version":"2025-10"}
        },{
            "name":"paused","provider":"shopify","consumer_id":merchant,"account_id":"other-shop",
            "pipeline_name":paused,"dataset_name":"src_paused","database_filename":"paused_raw.duckdb",
            "enabled":false,"required_env":["SHOPIFY_ADMIN_ACCESS_TOKEN"],"schedule":{"interval_seconds":900},
            "incremental":{"shop_id":merchant,"shop_url":"https://other.myshopify.com","admin_api_version":"2025-10"}
        }]
    });
    let path = root.join("manifest.json");
    fs::write(&path, doc.to_string()).unwrap();
    (tmp, load_manifest(&path).unwrap())
}

fn app(backend: Option<Arc<Fake>>) -> (tempfile::TempDir, Router) {
    let (tmp, manifest) = manifest();
    let studio = backend.map(|b| b as Arc<dyn StudioBackend>);
    let app = router_at_with_studio(
        manifest,
        HealthOptions::default(),
        DEFAULT_UI_ADDR.parse().unwrap(),
        studio,
    );
    (tmp, app)
}

struct Reply {
    code: u16,
    csp: String,
    content_type: String,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap()
    }
}

async fn send(app: &Router, req: Request<Body>) -> Reply {
    let response = app.clone().oneshot(req).await.unwrap();
    let (parts, body) = response.into_parts();
    let h = parts.headers;
    assert_eq!(h["x-content-type-options"], "nosniff");
    assert_eq!(h["x-frame-options"], "DENY");
    assert_eq!(h["referrer-policy"], "no-referrer");
    assert_eq!(h["cache-control"], "no-store");
    Reply {
        code: parts.status.as_u16(),
        csp: h["content-security-policy"].to_str().unwrap().to_owned(),
        content_type: h
            .get("content-type")
            .map(|v| v.to_str().unwrap().to_owned())
            .unwrap_or_default(),
        body: String::from_utf8(to_bytes(body, 4 << 20).await.unwrap().to_vec()).unwrap(),
    }
}

async fn get(app: &Router, path: &str) -> Reply {
    send(
        app,
        Request::get(path)
            .header("host", DEFAULT_UI_ADDR)
            .body(Body::empty())
            .unwrap(),
    )
    .await
}

fn post_req() -> axum::http::request::Builder {
    Request::post("/api/studio/query")
        .header("host", DEFAULT_UI_ADDR)
        .header("content-type", "application/json")
}

async fn post(app: &Router, body: &str) -> Reply {
    send(app, post_req().body(Body::from(body.to_owned())).unwrap()).await
}

fn digest(page: &str, tag: &str) -> String {
    let inner = page
        .split_once(&format!("<{tag}>"))
        .unwrap()
        .1
        .split_once(&format!("</{tag}>"))
        .unwrap()
        .0;
    STANDARD.encode(Sha256::digest(inner))
}

#[test]
fn studio_page_is_self_contained_and_hash_pinned() {
    for tag in ["script", "style"] {
        assert_eq!(STUDIO_HTML.matches(&format!("<{tag}")).count(), 1, "{tag}");
    }
    let script = format!("script-src 'sha256-{}'", digest(STUDIO_HTML, "script"));
    let style = format!("style-src 'sha256-{}'", digest(STUDIO_HTML, "style"));
    let directives: Vec<_> = STUDIO_CSP.split("; ").collect();
    assert!(directives.contains(&script.as_str()), "expected {script}");
    assert!(directives.contains(&style.as_str()), "expected {style}");
    for directive in [
        "default-src 'none'",
        "connect-src 'self'",
        "frame-ancestors 'none'",
        "base-uri 'none'",
        "form-action 'none'",
    ] {
        assert!(directives.contains(&directive), "{directive}");
    }
    assert!(!STUDIO_CSP.contains("unsafe"));
    let lower = STUDIO_HTML.to_ascii_lowercase();
    // The SVG namespace URI is an identifier, never fetched.
    let without_ns = lower.replace("\"http://www.w3.org/2000/svg\"", "");
    for banned in [
        "http://",
        "https://",
        "//cdn",
        "<link",
        "@import",
        "url(",
        " src=",
        "<iframe",
        "innerhtml",
        "outerhtml",
        "insertadjacenthtml",
        "document.write",
        "eval(",
        "new function",
        "settimeout(\"",
        "javascript:",
        " style=",
        "onclick",
        "onload",
        "oninput",
        "onchange",
        "onerror",
        "onsubmit",
    ] {
        assert!(!without_ns.contains(banned), "page contains {banned}");
    }
    assert!(STUDIO_HTML.contains("addEventListener"));
    assert!(STUDIO_HTML.contains("href=\"/\""));
    // Every studio GET (kpis, schema, savings) shares one helper that rejects
    // non-2xx responses before parsing, so an HTTP error lands in `.catch`
    // and never renders KPIs, presets, or an automatic preview query.
    let fetch_guard = "if (!res.ok) { throw new Error(\"HTTP \" + res.status); }";
    let (_, helper) = STUDIO_HTML.split_once("function getJson(path) {").unwrap();
    let helper = helper.split_once("\n  }\n").unwrap().0;
    let guard_at = helper.find(fetch_guard).expect("getJson checks res.ok");
    assert!(
        guard_at < helper.find("res.json()").unwrap(),
        "res.ok before res.json()"
    );
    assert_eq!(
        STUDIO_HTML.matches("fetch(").count(),
        2,
        "one GET helper, one POST"
    );
    for path in [
        "/api/studio/kpis",
        "/api/studio/schema",
        "/api/studio/savings",
    ] {
        assert!(STUDIO_HTML.contains(&format!("getJson(\"{path}")), "{path}");
    }
    // The page hard-codes no preset: every one comes from /api/studio/kpis.
    for banned in [
        "\"Daily net sales\"",
        "\"Top products\"",
        "\"Channel performance\"",
        "label: \"",
        "src_shopify",
        "src_google_ads",
        "shopify_fivetran",
    ] {
        assert!(!STUDIO_HTML.contains(banned), "page hard-codes {banned}");
    }
}

#[tokio::test]
async fn studio_page_serves_its_own_policy_and_dashboard_keeps_its_own() {
    let (_tmp, app) = app(Some(Arc::new(Fake::default())));
    let page = get(&app, "/studio").await;
    assert_eq!(page.code, 200);
    assert!(page.content_type.starts_with("text/html"));
    assert_eq!(page.csp, STUDIO_CSP);
    assert_eq!(page.body, STUDIO_HTML);
    let overview = get(&app, "/").await;
    assert_eq!(overview.code, 200);
    assert_ne!(overview.csp, STUDIO_CSP);
    assert!(overview.csp.starts_with("default-src 'self'"));
    let api = get(&app, "/api/studio/savings?mar=1000").await;
    assert!(api.csp.starts_with("default-src 'self'"));
}

#[tokio::test]
async fn existing_router_serves_studio_without_a_backend() {
    let (_tmp, manifest) = manifest();
    let app = router(manifest, HealthOptions::default());
    assert_eq!(get(&app, "/studio").await.code, 200);
    let kpis = get(&app, "/api/studio/kpis").await;
    assert_eq!(kpis.code, 200);
    let body = kpis.json();
    assert_eq!(body["status"], "unavailable");
    assert_eq!(body["reason"], "Studio data backend is not configured");
    assert_eq!(body["active_connectors"], 1);
    assert_eq!(body["connectors"], json!(["shop"]));
    assert_eq!(body["parity"]["status"], "unknown");
    let schema = get(&app, "/api/studio/schema").await;
    assert_eq!(schema.code, 503);
    assert_eq!(schema.json()["status"], "unavailable");
    let query = post(&app, r#"{"connector":"shop","sql":"SELECT 1"}"#).await;
    assert_eq!(query.code, 503);
    assert_eq!(query.json()["status"], "unavailable");
    // Savings needs no local data.
    assert_eq!(get(&app, "/api/studio/savings?mar=500000").await.code, 200);
}

#[tokio::test]
async fn kpis_and_schema_come_from_the_backend_with_pinned_identity() {
    let (_tmp, app) = app(Some(Arc::new(Fake::default())));
    let kpis = get(&app, "/api/studio/kpis").await;
    assert_eq!(kpis.code, 200);
    assert!(kpis.content_type.starts_with("application/json"));
    let body = kpis.json();
    assert_eq!(body["status"], "ok");
    assert_eq!(body["schema"], "archway.studio-kpis/1");
    assert_eq!(body["merchant_id"], "example-store");
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(body["totals"]["net_sales"], 1639.0);
    assert_eq!(body["daily"][0]["date"], "2026-01-01");
    let schema = get(&app, "/api/studio/schema").await.json();
    assert_eq!(schema["connectors"][0]["objects"][0]["kind"], "view");
}

#[tokio::test]
async fn savings_prices_a_bounded_mar() {
    let (_tmp, app) = app(None);
    let report = get(&app, "/api/studio/savings?mar=10000000").await;
    assert_eq!(report.code, 200);
    let body = report.json();
    assert_eq!(body["schema"], "archway.savings/1");
    assert_eq!(body["mode"], "what_if");
    assert_eq!(body["total_mar"], 10_000_000);
    // 10M MAR at $500 per million, minus a $12 host, for 12 months.
    assert_eq!(body["savings"]["vs_fivetran_annual_usd"], 59_856.0);
    assert_eq!(body["estimates_only"], true);
    for bad in [
        "/api/studio/savings",
        "/api/studio/savings?mar=",
        "/api/studio/savings?mar=-1",
        "/api/studio/savings?mar=1000000001",
        "/api/studio/savings?mar=abc",
        "/api/studio/savings?mar=1&mar=2",
        "/api/studio/savings?mar=1&extra=1",
    ] {
        let reply = get(&app, bad).await;
        assert_eq!(reply.code, 400, "{bad}");
        assert_eq!(reply.json()["status"], "rejected");
    }
}

#[tokio::test]
async fn query_validates_requests_before_reaching_the_backend() {
    let fake = Arc::new(Fake::default());
    let (_tmp, app) = app(Some(fake.clone()));
    let ok = post(
        &app,
        r#"{"connector":"shop","sql":"SELECT 1","limit":9999}"#,
    )
    .await;
    assert_eq!(ok.code, 200);
    let body = ok.json();
    assert_eq!(body["row_count"], 2);
    assert_eq!(body["limit"], 500);
    assert_eq!(body["connector"], "shop");
    assert!(body["elapsed_ms"].is_u64());
    post(&app, r#"{"connector":"shop","sql":"SELECT 2"}"#).await;
    post(&app, r#"{"connector":"shop","sql":"SELECT 3","limit":0}"#).await;
    let calls = fake.calls.lock().unwrap().clone();
    assert_eq!(
        calls,
        vec![
            ("shop".into(), "SELECT 1".into(), 500),
            ("shop".into(), "SELECT 2".into(), 100),
            ("shop".into(), "SELECT 3".into(), 1),
        ]
    );

    for (body, code) in [
        (r#"{"connector":"nope","sql":"SELECT 1"}"#, 400),
        (r#"{"connector":"paused","sql":"SELECT 1"}"#, 400),
        (r#"{"connector":"shop"}"#, 400),
        (r#"{"connector":"shop","sql":"SELECT 1","x":1}"#, 400),
        (
            r#"{"connector":"shop","sql":"SELECT 1","sql":"SELECT 2"}"#,
            400,
        ),
        (r#"{"connector":"shop","sql":""}"#, 400),
        ("not json", 400),
    ] {
        let reply = post(&app, body).await;
        assert_eq!(reply.code, code, "{body}");
        assert_eq!(reply.json()["status"], "rejected", "{body}");
    }

    let oversized = format!(
        r#"{{"connector":"shop","sql":"SELECT 1 {}"}}"#,
        " ".repeat(MAX_QUERY_BODY_BYTES)
    );
    assert_eq!(post(&app, &oversized).await.code, 413);

    let wrong_type = send(
        &app,
        Request::post("/api/studio/query")
            .header("host", DEFAULT_UI_ADDR)
            .header("content-type", "text/plain")
            .body(Body::from(r#"{"connector":"shop","sql":"SELECT 1"}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(wrong_type.code, 415);
    let cross_site = send(
        &app,
        post_req()
            .header("sec-fetch-site", "cross-site")
            .body(Body::from(r#"{"connector":"shop","sql":"SELECT 1"}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(cross_site.code, 403);
    let evil_origin = send(
        &app,
        post_req()
            .header("origin", "http://evil.example")
            .body(Body::from(r#"{"connector":"shop","sql":"SELECT 1"}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(evil_origin.code, 403);
    let same_origin = send(
        &app,
        post_req()
            .header("origin", format!("http://{DEFAULT_UI_ADDR}"))
            .header("sec-fetch-site", "same-origin")
            .body(Body::from(r#"{"connector":"shop","sql":"SELECT 4"}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(same_origin.code, 200);
    for path in ["/studio", "/api/studio/kpis", "/api/studio/schema"] {
        let reply = send(
            &app,
            Request::get(path)
                .header("host", "evil.example:4120")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(reply.code, 421, "{path}");
    }
    let get_query = get(&app, "/api/studio/query").await;
    assert_eq!(get_query.code, 405);
    // Only validated requests reached the backend.
    assert_eq!(fake.calls.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn studio_responses_scrub_manifest_secrets() {
    if std::env::var_os("STUDIO_TEST_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .env("STUDIO_TEST_CHILD", "1")
            .env("SHOPIFY_ADMIN_ACCESS_TOKEN", SECRET)
            .args(["--exact", "studio_responses_scrub_manifest_secrets"])
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let (_tmp, app) = app(Some(Arc::new(Fake::default())));
    let kpis = get(&app, "/api/studio/kpis").await;
    assert!(!kpis.body.contains(SECRET));
    assert!(kpis.body.contains("[REDACTED]"));
    let rows = post(&app, r#"{"connector":"shop","sql":"SELECT token"}"#).await;
    assert_eq!(rows.code, 200);
    assert!(!rows.body.contains(SECRET));
    assert_eq!(rows.json()["rows"][1][0], "plain");
    let failed = post(&app, r#"{"connector":"shop","sql":"SELECT fail"}"#).await;
    assert_eq!(failed.code, 400);
    assert!(!failed.body.contains(SECRET));
    assert!(failed.body.contains("[REDACTED]"));
}

#[tokio::test]
async fn kpis_keep_a_partial_backend_status_and_refuse_unknown_ones() {
    let partial = Fake {
        kpis: Some(json!({
            "status": "partial", "failed_sources": ["google_ads"],
            "sources": {"shopify": {"status": "ok"}, "google_ads": {"status": "failed", "reason": "connector database has not been synced yet"}},
            "totals": {"net_sales": 10.0, "ad_spend": null, "mer": null},
            "ad_spend_unavailable_reason": "google_ads failed: connector database has not been synced yet",
        })),
        ..Fake::default()
    };
    let (_tmp, router) = app(Some(Arc::new(partial)));
    let body = get(&router, "/api/studio/kpis").await.json();
    assert_eq!(body["status"], "partial");
    assert_eq!(body["failed_sources"], json!(["google_ads"]));
    assert_eq!(body["totals"]["ad_spend"], Value::Null);
    assert_eq!(body["merchant_id"], "example-store");

    for status in [json!("great"), json!(1), json!(null)] {
        let fake = Fake {
            kpis: Some(json!({"status": status, "totals": {}})),
            ..Fake::default()
        };
        let (_tmp, app) = app(Some(Arc::new(fake)));
        let body = get(&app, "/api/studio/kpis").await.json();
        assert_eq!(body["status"], "unavailable", "{status}");
        assert_eq!(
            body["reason"],
            "Studio backend returned an invalid KPI status"
        );
    }
    for status in ["ok", "partial", "empty", "unavailable"] {
        let fake = Fake {
            kpis: Some(json!({"status": status})),
            ..Fake::default()
        };
        let (_tmp, app) = app(Some(Arc::new(fake)));
        assert_eq!(get(&app, "/api/studio/kpis").await.json()["status"], status);
    }
}

#[tokio::test]
async fn kpis_carry_the_backend_presets_for_custom_connector_names() {
    let presets = json!([
        {"id": "top_products", "label": "Top products", "connector": "custom_shopify",
         "sql": "SELECT 1 FROM \"custom_shop\".orders"},
        {"id": "channel_performance", "label": "Channel performance",
         "connector": "custom_google_ads", "sql": "SELECT 1 FROM \"custom_gads\".accounts"},
    ]);
    let fake = Fake {
        kpis: Some(json!({"status": "ok", "presets": presets})),
        ..Fake::default()
    };
    let (_tmp, app) = app(Some(Arc::new(fake)));
    assert_eq!(
        get(&app, "/api/studio/kpis").await.json()["presets"],
        presets
    );
}

#[test]
fn studio_page_surfaces_partial_data_currency_estimates_and_exact_integers() {
    // The banner names failed sources and explains suppressed ad metrics.
    for needle in [
        "id=\"partial-warning\"",
        "failed_sources",
        "ad_spend_unavailable_reason",
        "multi_currency",
        "by_currency",
        "data.currency",
        // Estimated row counts and independently truncated columns are labelled.
        "row_count_exact",
        " est.",
        "columns_truncated",
        "objects_truncated",
        // 64-bit integers arrive as exact strings with their DuckDB types.
        "column_types",
        // The chart plots a calendar window, not only observed days.
        "daily_window",
        // The Daily net sales preset comes from the server's canonical KPI query.
        "data.presets",
    ] {
        assert!(STUDIO_HTML.contains(needle), "page lacks {needle}");
    }
    // Ad channels with mixed or unverified account currencies get a warning and per-currency
    // amounts, never a slash-joined cross-currency total.
    for needle in [
        "currency_status",
        "Currency warning: ",
        "\"mixed\"",
        "\"incomplete\"",
        "(mixed currencies, not combined)",
        "(account currency incomplete, not combined)",
    ] {
        assert!(STUDIO_HTML.contains(needle), "page lacks {needle}");
    }
    assert!(!STUDIO_HTML.contains(".join(\"/\")"));
    // Rows without a valid account currency are counted, never shown as a summed amount.
    for needle in [
        "unverified_row_count",
        " rows omitted (missing valid currency)",
        "typeof b.currency === \"string\"",
    ] {
        assert!(STUDIO_HTML.contains(needle), "page lacks {needle}");
    }
    assert!(!STUDIO_HTML.contains("in an unknown currency"));
    // Presets start empty, come solely from the server's manifest-derived data.presets,
    // and are cleared again if the KPI request fails.
    for needle in [
        "var PRESETS = [];",
        "PRESETS = (Array.isArray(data.presets) ? data.presets : []).filter(",
        ".catch(function () { PRESETS = []; renderPresets();",
        "p.id === \"fivetran_orders\"",
    ] {
        assert!(STUDIO_HTML.contains(needle), "page lacks {needle}");
    }
    assert_eq!(STUDIO_HTML.matches("PRESETS = ").count(), 3);
    assert_eq!(STUDIO_HTML.matches("renderPresets();").count(), 2);
    for banned in ["id: \"", "sql: \"", "GROUP BY", "currency_code"] {
        assert!(!STUDIO_HTML.contains(banned), "page hard-codes {banned}");
    }
    // No client-side copy of an order-dated net sales query remains.
    assert!(!STUDIO_HTML.contains("sum(current_subtotal_price)"));
    assert!(!STUDIO_HTML.contains("WHERE currency = 'USD'"));
}
