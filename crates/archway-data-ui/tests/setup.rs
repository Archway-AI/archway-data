#![forbid(unsafe_code)]

use archway_data_ui::{
    DEFAULT_UI_ADDR,
    setup::{SetupService, router_at, serve_setup},
};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};
use tokio::sync::Notify;
use tower::ServiceExt;

#[derive(Default)]
struct Service {
    started: Notify,
    release: Mutex<Option<mpsc::Receiver<()>>>,
}

impl SetupService for Service {
    fn catalog(&self) -> Value {
        json!({"packs":["shopify"]})
    }
    fn project_status(&self) -> Result<Value, String> {
        Ok(json!({"exists":false}))
    }
    fn init_project(&self, id: &str, packs: &[String], force: bool) -> Result<Value, String> {
        Ok(json!([id, packs, force]))
    }
    fn save_env(&self, entries: &BTreeMap<String, String>) -> Result<Value, String> {
        // Exercise the HTTP boundary even if a service accidentally echoes its input.
        if let Some(value) = entries.get("FAIL") {
            Err(format!("Cannot save {value}"))
        } else {
            Ok(json!({"nested":[entries]}))
        }
    }
    fn probe_connections(&self, connectors: &[String]) -> Result<Value, String> {
        Ok(json!(connectors))
    }
    fn run_first_sync(&self, connectors: &[String]) -> Result<Value, String> {
        if let Some(rx) = self.release.lock().unwrap().take() {
            self.started.notify_one();
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        Ok(json!(connectors))
    }
}

fn router() -> Router {
    router_at(
        Arc::new(Service::default()),
        DEFAULT_UI_ADDR.parse().unwrap(),
    )
    .unwrap()
}

fn get(path: &str) -> Request<Body> {
    Request::get(path)
        .header("host", DEFAULT_UI_ADDR)
        .body(Body::empty())
        .unwrap()
}

fn post(path: &str, csrf: &str, body: impl Into<Body>) -> Request<Body> {
    Request::post(path)
        .header("host", DEFAULT_UI_ADDR)
        .header("origin", format!("http://{DEFAULT_UI_ADDR}"))
        .header("sec-fetch-site", "same-origin")
        .header("content-type", "application/json")
        .header("x-archway-csrf", csrf)
        .body(body.into())
        .unwrap()
}

async fn request(app: &Router, req: Request<Body>, code: u16) -> (HeaderMap, String) {
    let response = app.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), code);
    let (parts, body) = response.into_parts();
    assert_eq!(parts.headers["cache-control"], "no-store");
    let body = String::from_utf8(to_bytes(body, 1024 * 1024).await.unwrap().to_vec()).unwrap();
    (parts.headers, body)
}

async fn csrf(app: &Router) -> String {
    let (headers, html) = request(app, get("/"), 200).await;
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert_eq!(headers["x-frame-options"], "DENY");
    assert_eq!(headers["referrer-policy"], "no-referrer");
    let csp = headers["content-security-policy"].to_str().unwrap();
    let token = html
        .split_once(r#"<meta name="archway-csrf" content=""#)
        .unwrap()
        .1
        .split_once('"')
        .unwrap()
        .0;
    assert_eq!(token.len(), 64);
    assert!(token.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(html.matches(token).count(), 1);
    assert_eq!(html.matches("<script>").count(), 1);
    let script = html
        .split_once("<script>")
        .unwrap()
        .1
        .split_once("</script>")
        .unwrap()
        .0;
    let digest = STANDARD.encode(Sha256::digest(script));
    for directive in [
        "default-src 'self'",
        "frame-ancestors 'none'",
        "base-uri 'none'",
        "form-action 'none'",
        "connect-src 'self'",
        &format!("script-src 'sha256-{digest}'"),
    ] {
        assert!(
            csp.split("; ").any(|d| d == directive),
            "missing {directive}"
        );
    }
    for text in [
        "{{CSRF_TOKEN}}",
        "http://",
        "https://",
        "<script src",
        "<link ",
        "@import",
    ] {
        assert!(!html.contains(text));
    }
    token.to_owned()
}

#[tokio::test]
async fn setup_never_binds_a_public_address() {
    for addr in ["0.0.0.0:0", "[::]:0", "192.0.2.1:4120"] {
        let addr = addr.parse().unwrap();
        let service = Arc::new(Service::default());
        assert_eq!(
            router_at(service.clone(), addr).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            serve_setup(service, addr).await.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}

#[tokio::test]
async fn self_contained_page_and_server_scoped_csrf() {
    let app = router();
    let token = csrf(&app).await;
    assert!(csrf(&app).await == token);
    let other = router();
    assert!(csrf(&other).await != token);
    request(&other, post("/api/setup/env", &token, "{}"), 403).await;
    request(&app, get("/api/setup/catalog"), 200).await;
    request(&app, get("/api/setup/status"), 200).await;
    request(&app, get("/api/setup/sync"), 405).await;
    request(&app, get("/api/overview"), 404).await;
}

#[tokio::test]
async fn bundle_titles_render_under_the_pinned_script_hash() {
    let app = router();
    // csrf() recomputes the inline script SHA-256 and requires it in the CSP.
    csrf(&app).await;
    let (_, html) = request(&app, get("/"), 200).await;
    let titles = html
        .split_once("const titles = {")
        .unwrap()
        .1
        .split_once("};")
        .unwrap()
        .0;
    let entries: Vec<_> = titles
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    assert_eq!(
        entries,
        [
            "'shopify-growth': 'Shopify Growth',",
            "'shopify-subs': 'Shopify Subscriptions',",
            "'shopify-plus': 'Shopify Plus',",
            "'shopify-dtc': 'Shopify DTC'",
        ]
    );
}

#[tokio::test]
async fn guards_check_single_exact_authority_origin_fetch_site_json_and_csrf() {
    let app = router();
    let token = csrf(&app).await;
    let valid = || post("/api/setup/probe", &token, r#"{"connectors":["shopify"]}"#);
    for (key, replacement, code) in [
        ("host", None, 421),
        ("host", Some("localhost:4121"), 421),
        ("host", Some("localhost.invalid:4120"), 421),
        ("origin", None, 403),
        ("origin", Some("http://localhost:4120"), 403),
        ("origin", Some("https://127.0.0.1:4120"), 403),
        ("origin", Some("http://127.0.0.1:4120/"), 403),
        ("sec-fetch-site", Some("cross-site"), 403),
        ("sec-fetch-site", Some("same-site"), 403),
        ("sec-fetch-site", Some("none"), 403),
        ("content-type", None, 415),
        ("content-type", Some("text/plain"), 415),
        ("content-type", Some("application/jsonp"), 415),
        ("x-archway-csrf", None, 403),
        ("x-archway-csrf", Some("wrong"), 403),
    ] {
        let mut req = valid();
        req.headers_mut().remove(key);
        if let Some(value) = replacement {
            req.headers_mut().insert(key, value.parse().unwrap());
        }
        request(&app, req, code).await;
    }
    for (key, code) in [
        ("host", 421),
        ("origin", 403),
        ("sec-fetch-site", 403),
        ("content-type", 415),
        ("x-archway-csrf", 403),
    ] {
        let mut req = valid();
        let duplicate = req.headers()[key].clone();
        req.headers_mut().append(key, duplicate);
        request(&app, req, code).await;
    }
    let mut cross_site = get("/");
    cross_site
        .headers_mut()
        .insert("sec-fetch-site", "cross-site".parse().unwrap());
    request(&app, cross_site, 403).await;
    let mut no_fetch_metadata = valid();
    no_fetch_metadata.headers_mut().remove("sec-fetch-site");
    request(&app, no_fetch_metadata, 200).await;
    let (_, body) = request(&app, valid(), 200).await;
    assert_eq!(body, r#"["shopify"]"#);
}

#[tokio::test]
async fn strict_body_limit_and_input_shape() {
    let app = router();
    let token = csrf(&app).await;
    let init = |body| post("/api/setup/init", &token, body);
    let valid = r#"{"merchant_id":"store","packs":["shopify"]}"#;
    let padded = valid.to_owned() + &" ".repeat(64 * 1024 - valid.len());
    let (_, body) = request(&app, init(padded.clone()), 200).await;
    assert_eq!(body, r#"["store",["shopify"],false]"#);
    request(&app, init(padded + " "), 413).await;
    for body in [
        r#"{"merchant_id":"store","packs":"shopify"}"#,
        r#"{"merchant_id":"store","packs":[],"force":"false"}"#,
        r#"{"merchant_id":"store","packs":[],"other":true}"#,
        r#"{"merchant_id":"store","packs":[],"force":false,"force":true}"#,
    ] {
        request(&app, init(body.to_owned()), 400).await;
    }
}

#[tokio::test]
async fn credentials_never_echo_on_success_error_or_malformed_input() {
    let app = router();
    let token = csrf(&app).await;
    let value = "synthetic-input";
    for (input, code) in [
        (json!({"entries":{"KEY":value}}).to_string(), 200),
        (json!({"entries":{"FAIL":value}}).to_string(), 400),
        (json!({"entries":{"KEY":[value]}}).to_string(), 400),
        (
            format!(r#"{{"entries":{{"{value}":"x","{value}":"y"}}}}"#),
            400,
        ),
    ] {
        let (_, output) = request(&app, post("/api/setup/env", &token, input), code).await;
        assert!(!output.contains(value));
    }
}

#[tokio::test]
async fn concurrent_sync_conflicts_until_the_first_worker_finishes() {
    let (tx, rx) = mpsc::channel();
    let service = Arc::new(Service {
        release: Mutex::new(Some(rx)),
        ..Service::default()
    });
    let app = router_at(service.clone(), DEFAULT_UI_ADDR.parse().unwrap()).unwrap();
    let token = csrf(&app).await;
    let sync = || post("/api/setup/sync", &token, r#"{"connectors":["shopify"]}"#);
    let first = tokio::spawn(app.clone().oneshot(sync()));
    tokio::time::timeout(Duration::from_secs(5), service.started.notified())
        .await
        .unwrap();
    request(&app, sync(), 409).await;
    request(&app, get("/api/setup/status"), 200).await;
    tx.send(()).unwrap();
    assert_eq!(first.await.unwrap().unwrap().status(), 200);
    request(&app, sync(), 200).await;
}
