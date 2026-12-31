//! Live-probe tests against a loopback mock server.

mod common;

use std::time::{Duration, Instant};

use archway_data_manifest::load_manifest;
use archway_data_ops::{ConnectOptions, connect_check};
use common::*;
use serde_json::{Value, json};

const TOKEN: &str = "shpat_fixture_token_0123456789";

fn live(require_readonly: bool) -> ConnectOptions {
    ConnectOptions {
        live_probe: true,
        require_readonly,
        timeout_seconds: 5.0,
        connectors: None,
    }
}

fn scopes(handles: &[&str]) -> Value {
    json!({"access_scopes": handles.iter().map(|h| json!({"handle": h})).collect::<Vec<_>>()})
}

async fn shopify_check(
    reply: Reply,
    require_readonly: bool,
) -> (archway_data_ops::ConnectReport, MockServer) {
    let server = MockServer::start(move |_| reply.clone()).await;
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![shopify("shop", &server.url())],
        json!({}),
    ))
    .unwrap();
    let report = connect_check(
        &manifest,
        &env(&[("SHOPIFY_ADMIN_ACCESS_TOKEN", TOKEN)]),
        &live(require_readonly),
    )
    .await
    .unwrap();
    (report, server)
}

#[tokio::test]
async fn shopify_write_scope_is_a_readonly_violation() {
    let (report, server) = shopify_check(
        Reply::json(200, scopes(&["read_orders", "write_orders"])),
        true,
    )
    .await;
    assert_eq!(report.status, "readonly_scope_violation");
    assert_eq!(report.exit_code(), 2);
    let probe = &report.connector("shop").unwrap()["probe"];
    assert_eq!(probe["ok"], json!(true));
    assert_eq!(probe["readonly_verified"], json!(false));
    assert_eq!(probe["write_scopes"], json!(["write_orders"]));
    let reqs = server.requests();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].method, "GET");
    assert_eq!(reqs[0].path, "/admin/oauth/access_scopes.json");
    assert_eq!(
        reqs[0]
            .headers
            .get("x-shopify-access-token")
            .map(String::as_str),
        Some(TOKEN)
    );
}

#[tokio::test]
async fn shopify_readonly_scopes_verify() {
    let (report, _server) = shopify_check(
        Reply::json(
            200,
            scopes(&["read_orders", "read_products", "read_customers"]),
        ),
        true,
    )
    .await;
    assert_eq!(report.status, "ok");
    assert_eq!(report.exit_code(), 0);
    let probe = &report.connector("shop").unwrap()["probe"];
    assert_eq!(probe["readonly_verified"], json!(true));
    assert_eq!(probe["total_scopes"], json!(3));
}

#[tokio::test]
async fn shopify_write_scope_without_require_readonly_is_ok() {
    let (report, _server) = shopify_check(
        Reply::json(200, scopes(&["unauthenticated_write_checkouts"])),
        false,
    )
    .await;
    assert_eq!(report.status, "ok");
    assert_eq!(
        report.connector("shop").unwrap()["probe"]["readonly_verified"],
        json!(false)
    );
}

#[tokio::test]
async fn http_500_is_probe_failed_not_scope_violation() {
    let (report, _server) = shopify_check(Reply::json(500, json!({"errors": "boom"})), true).await;
    assert_eq!(report.status, "probe_failed");
    assert_eq!(report.exit_code(), 2);
    let probe = &report.connector("shop").unwrap()["probe"];
    assert_eq!(probe["http_status"], json!(500));
    assert_eq!(probe["error"], json!("shopify_probe_failed"));
}

#[tokio::test]
async fn redirect_is_never_followed() {
    let target = MockServer::start(|_| Reply::json(200, scopes(&["read_orders"]))).await;
    let location = format!("{}/admin/oauth/access_scopes.json", target.url());
    let (report, origin) = shopify_check(
        Reply::json(302, json!({})).with_header("Location", &location),
        true,
    )
    .await;
    assert_eq!(report.status, "probe_failed");
    assert_eq!(
        report.connector("shop").unwrap()["probe"]["http_status"],
        json!(302)
    );
    assert_eq!(origin.requests().len(), 1);
    assert!(
        target.requests().is_empty(),
        "redirect target must never be contacted"
    );
}

#[tokio::test]
async fn malformed_scope_payload_and_oversized_body_fail_closed() {
    let (report, _s) = shopify_check(
        Reply::json(200, json!({"access_scopes": [{"handle": 3}]})),
        true,
    )
    .await;
    assert_eq!(report.status, "probe_failed");
    assert_eq!(
        report.connector("shop").unwrap()["probe"]["error"],
        json!("invalid_shopify_scopes_response")
    );
    let huge = json!({"access_scopes": [], "pad": "x".repeat(1024 * 1024 + 10)});
    let (report, _s) = shopify_check(Reply::json(200, huge), true).await;
    assert_eq!(report.status, "probe_failed");
}

#[tokio::test]
async fn secrets_echoed_by_a_hostile_server_are_scrubbed() {
    let handle = format!("write_{TOKEN}");
    let (report, _s) = shopify_check(Reply::json(200, scopes(&[&handle])), true).await;
    let text = report.to_value().to_string();
    assert!(!text.contains(TOKEN), "{text}");
    assert!(text.contains("[REDACTED]"));
    assert_eq!(report.status, "readonly_scope_violation");
}

#[tokio::test]
async fn transport_failure_is_probe_failed() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    drop(listener);
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![shopify("shop", &dead)],
        json!({}),
    ))
    .unwrap();
    let report = connect_check(
        &manifest,
        &env(&[("SHOPIFY_ADMIN_ACCESS_TOKEN", TOKEN)]),
        &live(true),
    )
    .await
    .unwrap();
    assert_eq!(report.status, "probe_failed");
    assert_eq!(
        report.connector("shop").unwrap()["probe"],
        json!({"ok": false, "error": "transport_error"})
    );
}

#[tokio::test]
async fn missing_credentials_exit_3_without_network() {
    let server = MockServer::start(|_| Reply::json(200, json!({}))).await;
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![shopify("shop", &server.url()), stripe("pay", &server.url())],
        json!({}),
    ))
    .unwrap();
    let report = connect_check(&manifest, &env(&[("STRIPE_API_KEY", "  ")]), &live(false))
        .await
        .unwrap();
    assert_eq!(report.status, "missing_credentials");
    assert_eq!(report.exit_code(), 3);
    assert_eq!(
        report.missing_env,
        vec!["SHOPIFY_ADMIN_ACCESS_TOKEN", "STRIPE_API_KEY"]
    );
    assert!(server.requests().is_empty());
    assert!(report.connector("shop").unwrap().get("probe").is_none());
}

#[tokio::test]
async fn offline_check_and_require_readonly_guard() {
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![shopify("shop", "https://example.myshopify.com")],
        json!({}),
    ))
    .unwrap();
    let e = env(&[("SHOPIFY_ADMIN_ACCESS_TOKEN", TOKEN)]);
    let report = connect_check(&manifest, &e, &ConnectOptions::default())
        .await
        .unwrap();
    assert_eq!((report.status.as_str(), report.exit_code()), ("ok", 0));
    let bad = ConnectOptions {
        require_readonly: true,
        ..ConnectOptions::default()
    };
    assert!(connect_check(&manifest, &e, &bad).await.is_err());
    let unknown = ConnectOptions {
        connectors: Some(vec!["nope".into()]),
        ..ConnectOptions::default()
    };
    assert!(connect_check(&manifest, &e, &unknown).await.is_err());
}

#[tokio::test]
async fn invalid_webhook_is_reported_without_leaking_it() {
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![shopify("shop", "https://example.myshopify.com")],
        json!({"alert_webhook_url_env": "ALERT_WEBHOOK_URL"}),
    ))
    .unwrap();
    let hook = "http://hooks.example.com/secret-path-token";
    let e = env(&[
        ("SHOPIFY_ADMIN_ACCESS_TOKEN", TOKEN),
        ("ALERT_WEBHOOK_URL", hook),
    ]);
    let report = connect_check(&manifest, &e, &ConnectOptions::default())
        .await
        .unwrap();
    assert_eq!(report.status, "invalid_webhook_url");
    assert_eq!(report.exit_code(), 2);
    assert!(!report.to_value().to_string().contains("secret-path-token"));
}

#[tokio::test]
async fn stripe_probe_sends_bearer_and_account_headers() {
    let server = MockServer::start(|_| Reply::json(200, json!({"data": []}))).await;
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![stripe("pay", &format!("{}/v1", server.url()))],
        json!({}),
    ))
    .unwrap();
    let key = "sk_test_fixture_key_abcdef";
    let report = connect_check(&manifest, &env(&[("STRIPE_API_KEY", key)]), &live(true))
        .await
        .unwrap();
    assert_eq!(report.status, "ok", "{:?}", report.to_value());
    assert_eq!(
        report.connector("pay").unwrap()["probe"],
        json!({"ok": true, "http_status": 200})
    );
    let req = &server.requests()[0];
    assert_eq!(req.path, "/v1/balance_transactions?limit=1");
    assert_eq!(
        req.headers.get("authorization").cloned(),
        Some(format!("Bearer {key}"))
    );
    assert_eq!(
        req.headers.get("stripe-version").map(String::as_str),
        Some("2024-06-20.acacia")
    );
}

#[tokio::test]
async fn klaviyo_probe_calls_metrics_without_page_size() {
    let server = MockServer::start(|req| {
        if req.path.contains("page") {
            Reply::json(
                400,
                json!({"errors": [{"detail": "'page_size' is not a valid field for the resource 'metric'."}]}),
            )
        } else {
            Reply::json(200, json!({"data": []}))
        }
    })
    .await;
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![klaviyo("klav", &format!("{}/api", server.url()))],
        json!({}),
    ))
    .unwrap();
    let key = "pk_fixture_readonly_klaviyo_key";
    let report = connect_check(&manifest, &env(&[("KLAVIYO_API_KEY", key)]), &live(true))
        .await
        .unwrap();
    assert_eq!(report.status, "ok", "{:?}", report.to_value());
    assert_eq!(
        report.connector("klav").unwrap()["probe"],
        json!({"ok": true, "http_status": 200})
    );
    let req = &server.requests()[0];
    assert_eq!(req.method, "GET");
    assert_eq!(req.path, "/api/metrics/");
    assert_eq!(
        req.headers.get("authorization").cloned(),
        Some(format!("Klaviyo-API-Key {key}"))
    );
    assert_eq!(
        req.headers.get("revision").map(String::as_str),
        Some("2026-01-15")
    );
}

#[tokio::test]
async fn gorgias_echoes_only_bounded_rate_limit_headers() {
    let good = MockServer::start(|_| {
        Reply::json(200, json!({"data": []}))
            .with_header("X-Gorgias-Account-Api-Call-Limit", "3/40")
    })
    .await;
    let bad = MockServer::start(|_| {
        Reply::json(200, json!({"data": []})).with_header("X-RateLimit-Limit", "40; secret")
    })
    .await;
    for (server, expected) in [(&good, Some("3/40")), (&bad, None)] {
        let (_tmp, root) = temp_root();
        let manifest = load_manifest(&write_manifest(
            &root,
            vec![gorgias("gg", &format!("{}/", server.url()))],
            json!({}),
        ))
        .unwrap();
        let e = env(&[
            ("GORGIAS_API_LOGIN", "ops@example.test"),
            ("GORGIAS_API_KEY", "gorgias_fixture_key"),
        ]);
        let report = connect_check(&manifest, &e, &live(false)).await.unwrap();
        let probe = &report.connector("gg").unwrap()["probe"];
        assert_eq!(probe["ok"], json!(true));
        assert_eq!(probe.get("rate_limit").and_then(Value::as_str), expected);
        assert!(
            server.requests()[0]
                .headers
                .get("authorization")
                .is_some_and(|a| a.starts_with("Basic "))
        );
    }
}

#[tokio::test]
async fn dlt_source_probe_runs_isolated_and_honours_fractional_timeout() {
    let (_tmp, root) = temp_root();
    let ok_py = root.join("bin/ok-python");
    // A stand-in interpreter: proves argv shape and the scrubbed environment.
    make_exe(
        &ok_py,
        "#!/bin/sh\n[ \"$1 $2 $3 $4 $5\" = \"-I -B -m example.feed --probe\" ] || exit 9\n\
         [ -z \"$DOPPLER_TOKEN\" ] || exit 8\n[ \"$CUSTOM_API_KEY\" = fixture ] || exit 7\n\
         echo noise\necho '{\"ok\": true, \"readonly_verified\": true}'\n",
    );
    let slow_py = root.join("bin/slow-python");
    make_exe(&slow_py, "#!/bin/sh\nsleep 5\necho '{\"ok\": true}'\n");
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![
            dlt_source("custom", &ok_py, 60),
            dlt_source("slow", &slow_py, 60),
        ],
        json!({}),
    ))
    .unwrap();
    let e = env(&[
        ("CUSTOM_API_KEY", "fixture"),
        ("DOPPLER_TOKEN", "dp.st.fixture"),
    ]);

    let only = |name: &str, t: f64| ConnectOptions {
        live_probe: true,
        require_readonly: true,
        timeout_seconds: t,
        connectors: Some(vec![name.into()]),
    };
    let report = connect_check(&manifest, &e, &only("custom", 10.0))
        .await
        .unwrap();
    let probe = &report.connector("custom").unwrap()["probe"];
    assert_eq!(probe["returncode"], json!(0), "{probe}");
    assert_eq!(probe["readonly_verified"], json!(true));
    assert_eq!(report.status, "ok");

    let started = Instant::now();
    let report = connect_check(&manifest, &e, &only("slow", 0.2))
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(1500),
        "0.2s timeout must not inflate"
    );
    assert_eq!(
        report.connector("slow").unwrap()["probe"]["error"],
        json!("probe_timeout")
    );
    assert_eq!(report.status, "probe_failed");
}
