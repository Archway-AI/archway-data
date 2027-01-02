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
async fn shopify_without_order_access_fails_even_when_readonly_is_optional() {
    let (report, _) = shopify_check(Reply::json(200, scopes(&["read_products"])), false).await;
    assert_eq!(report.status, "probe_failed");
    let probe = &report.connector("shop").unwrap()["probe"];
    assert_eq!(probe["ok"], false);
    assert_eq!(probe["error"], "missing_shopify_scopes");
    assert_eq!(probe["granted_scopes"], json!(["read_products"]));
    assert_eq!(probe["missing_scopes"], json!(["read_orders"]));
}

#[tokio::test]
async fn shopify_write_scope_without_require_readonly_is_ok() {
    let (report, _server) = shopify_check(
        Reply::json(
            200,
            scopes(&["read_orders", "unauthenticated_write_checkouts"]),
        ),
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
    let (report, _s) =
        shopify_check(Reply::json(200, scopes(&["read_orders", &handle])), true).await;
    let text = report.to_value().to_string();
    assert!(!text.contains(TOKEN), "{text}");
    assert!(text.contains("[REDACTED]"));
    assert_eq!(report.status, "readonly_scope_violation");
}

#[tokio::test]
async fn shopify_backfill_older_than_sixty_days_requires_all_orders() {
    let server = MockServer::start(|_| Reply::json(200, scopes(&["read_orders"]))).await;
    let (_tmp, root) = temp_root();
    for days in [60, 61] {
        let mut connector = shopify("shop", &server.url());
        let start = chrono::Utc::now().date_naive() - chrono::Duration::days(days);
        connector["backfill"] = json!({"enabled":true, "start_date":start.to_string()});
        let manifest = load_manifest(&write_manifest(&root, vec![connector], json!({}))).unwrap();
        let report = connect_check(
            &manifest,
            &env(&[("SHOPIFY_ADMIN_ACCESS_TOKEN", TOKEN)]),
            &live(true),
        )
        .await
        .unwrap();
        let probe = &report.connector("shop").unwrap()["probe"];
        assert_eq!(probe["granted_scopes"], json!(["read_orders"]));
        if days == 60 {
            assert_eq!(report.status, "ok");
            assert_eq!(probe["missing_scopes"], json!([]));
        } else {
            assert_eq!(report.status, "probe_failed");
            assert_eq!(probe["error"], "missing_shopify_scopes");
            assert_eq!(probe["missing_scopes"], json!(["read_all_orders"]));
        }
    }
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

/// A native `shopify_bulk` source pointed at `url`, with an optional explicit probe.
fn shopify_bulk_manifest(
    root: &std::path::Path,
    url: &str,
    probe: Option<Value>,
) -> (
    archway_data_manifest::StoreManifest,
    std::collections::HashMap<String, String>,
) {
    shopify_bulk_manifest_with(root, url, probe, |_| {})
}

fn shopify_bulk_manifest_with(
    root: &std::path::Path,
    url: &str,
    probe: Option<Value>,
    mutate: impl FnOnce(&mut Value),
) -> (
    archway_data_manifest::StoreManifest,
    std::collections::HashMap<String, String>,
) {
    let mut spec = serde_json::to_value(
        archway_data_rest::generate_erd_pack("shopify_bulk")
            .unwrap()
            .spec,
    )
    .unwrap();
    // The built-in pack ships a GET probe; a hand-written spec may omit it.
    spec["base_url"] = json!(url);
    spec["auth"] = json!({"type": "bearer", "env": "SHOP_TOKEN"});
    match probe {
        Some(probe) => spec["probe"] = probe,
        None => {
            spec.as_object_mut().unwrap().remove("probe");
        }
    }
    mutate(&mut spec);
    native_shopify_manifest(root, spec)
}

fn native_shopify_manifest(
    root: &std::path::Path,
    spec: Value,
) -> (
    archway_data_manifest::StoreManifest,
    std::collections::HashMap<String, String>,
) {
    let parsed: archway_data_rest::RestSourceSpec = serde_json::from_value(spec.clone()).unwrap();
    std::fs::write(root.join("source.json"), spec.to_string()).unwrap();
    let connector = json!({
        "name":"shop", "kind":"rest_source", "spec_path":"source.json",
        "dataset_name":"src_shop", "database_filename":"shop_raw.duckdb",
        "schedule":{"interval_seconds":3600}
    });
    let mut doc = manifest_doc(root, vec![connector], json!({}));
    doc.as_object_mut().unwrap().remove("default_venv_python");
    let path = root.join("manifest.json");
    std::fs::write(&path, doc.to_string()).unwrap();
    let mut credentials = env(&[("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")]);
    for name in parsed.all_env_names() {
        credentials.insert(name.to_owned(), "example-value".to_owned());
    }
    (load_manifest(&path).unwrap(), credentials)
}

#[tokio::test]
async fn native_shopify_audits_only_selected_streams_and_reports_exact_missing_scopes() {
    let server = MockServer::start(|_| {
        Reply::json(
            200,
            scopes(&["read_products", "read_orders", "read_orders"]),
        )
    })
    .await;
    let (_tmp, root) = temp_root();
    let mut spec = archway_data_rest::generate_erd_pack("shopify")
        .unwrap()
        .spec;
    spec.base_url = server.url();
    for full in [true, false] {
        if !full {
            spec.streams
                .retain(|s| matches!(s.name.as_str(), "orders" | "products"));
            spec.streams[0].incremental.as_mut().unwrap().initial_value =
                Some(chrono::Utc::now().to_rfc3339());
        }
        let (mut manifest, credentials) =
            native_shopify_manifest(&root, serde_json::to_value(&spec).unwrap());
        // A recent backfill does not restrict the first live sync.
        manifest.connectors[0].backfill.start_date = Some(chrono::Utc::now().date_naive());
        let report = connect_check(&manifest, &credentials, &live(false))
            .await
            .unwrap();
        let probe = &report.connector("shop").unwrap()["probe"];
        assert_eq!(
            probe["granted_scopes"],
            json!(["read_orders", "read_products"])
        );
        // Missing scopes stop the check before any GraphQL capability probe.
        assert_eq!(probe["requests_made"], 1);
        assert_eq!(probe["readonly_verified"], false);
        if full {
            assert_eq!(report.status, "probe_failed");
            assert_eq!(report.exit_code(), 2);
            assert_eq!(probe["error"], "missing_shopify_scopes");
            // abandoned_checkouts needs read_orders, never a read_checkouts scope.
            assert_eq!(
                probe["missing_scopes"],
                json!([
                    "read_all_orders",
                    "read_customers",
                    "read_inventory",
                    "read_locations"
                ])
            );
            let missing = probe["missing_capabilities"].as_array().unwrap();
            assert!(
                missing.contains(&json!({"stream":"locations",
                "required_any_of":["read_locations","read_markets_home"],"admin_permission":null}))
            );
            assert!(missing.contains(&json!({"stream":"orders",
                "required_any_of":["read_all_orders"],"admin_permission":null})));
            assert!(!probe.to_string().contains("read_checkouts"));
        } else {
            assert_eq!(report.status, "ok");
            assert_eq!(probe["missing_scopes"], json!([]));
        }
    }
    for req in server.requests() {
        assert_eq!(req.method, "GET");
        assert_eq!(req.path, "/admin/oauth/access_scopes.json");
    }
}

#[tokio::test]
async fn native_shopify_bulk_uses_oauth_and_requires_all_orders_even_without_a_backfill() {
    for history in [false, true] {
        let server = MockServer::start(move |req| {
            if req.path == "/admin/oauth/access_token" {
                return Reply::json(200, json!({"access_token":TOKEN}));
            }
            if history {
                Reply::json(200, scopes(&["read_orders", "read_all_orders"]))
            } else {
                Reply::json(200, scopes(&["read_orders", &format!("read_{TOKEN}")]))
            }
        })
        .await;
        let (_tmp, root) = temp_root();
        let mut spec = serde_json::to_value(
            archway_data_rest::generate_erd_pack("shopify_bulk")
                .unwrap()
                .spec,
        )
        .unwrap();
        spec["base_url"] = json!(server.url());
        spec["auth"]["token_url"] = json!(format!("{}/admin/oauth/access_token", server.url()));
        let (manifest, credentials) = native_shopify_manifest(&root, spec);
        let report = connect_check(&manifest, &credentials, &live(false))
            .await
            .unwrap();
        assert!(!report.to_value().to_string().contains(TOKEN));
        let probe = &report.connector("shop").unwrap()["probe"];
        assert_eq!(probe["readonly_verified"], false);
        if history {
            assert_eq!(report.status, "ok");
            assert_eq!(probe["missing_scopes"], json!([]));
        } else {
            assert_eq!(report.status, "probe_failed");
            assert_eq!(probe["error"], "missing_shopify_scopes");
            assert_eq!(probe["missing_scopes"], json!(["read_all_orders"]));
        }
        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].method, "POST");
        assert_eq!(requests[1].method, "GET");
        assert_eq!(requests[1].path, "/admin/oauth/access_scopes.json");
        assert!(requests[1].headers["x-shopify-access-token"] == TOKEN);
    }
}

#[tokio::test]
async fn async_job_source_without_a_probe_is_refused_before_any_request() {
    let server = MockServer::start(|_| Reply::json(200, json!({"data": {}}))).await;
    let (_tmp, root) = temp_root();
    let (manifest, credentials) = shopify_bulk_manifest(&root, &server.url(), None);
    assert!(
        archway_data_rest::generate_erd_pack("shopify_bulk")
            .unwrap()
            .spec
            .streams[0]
            .async_job
            .is_some()
    );
    for strict in [false, true] {
        let report = connect_check(&manifest, &credentials, &live(strict))
            .await
            .unwrap();
        assert_eq!(report.status, "probe_failed", "{:?}", report.to_value());
        let probe = &report.connector("shop").unwrap()["probe"];
        assert_eq!(probe["error"], "async_job_probe_unsafe");
        assert_eq!(probe["readonly_verified"], false);
    }
    // No bulk-operation mutation, or anything else, ever reached the shop.
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn async_job_on_a_later_stream_without_a_probe_is_refused_before_any_request() {
    let server = MockServer::start(|_| Reply::json(200, json!({"data": {}}))).await;
    let (_tmp, root) = temp_root();
    let (manifest, credentials) = shopify_bulk_manifest_with(&root, &server.url(), None, |spec| {
        // Stream 0 becomes an ordinary GET stream; the async job moves to stream 1.
        let streams = spec["streams"].as_array_mut().unwrap();
        let plain = json!({
            "name": "plain_first", "path": "/admin/api/2026-10/shop.json",
            "method": "get", "records_path": "", "primary_key": ["id"],
            "write_disposition": "merge", "pagination": {"type": "none"}
        });
        streams.insert(0, plain);
    });
    for strict in [false, true] {
        let report = connect_check(&manifest, &credentials, &live(strict))
            .await
            .unwrap();
        assert_eq!(report.status, "probe_failed", "{:?}", report.to_value());
        let probe = &report.connector("shop").unwrap()["probe"];
        assert_eq!(probe["error"], "async_job_probe_unsafe");
    }
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn async_job_source_with_a_get_probe_checks_safely_without_claiming_readonly() {
    let server = MockServer::start(|_| Reply::json(200, json!([{"id": 1}]))).await;
    let (_tmp, root) = temp_root();
    let probe = json!({"path": "/admin/api/2025-10/shop.json", "method": "get"});
    let (manifest, credentials) = shopify_bulk_manifest(&root, &server.url(), Some(probe));
    let report = connect_check(&manifest, &credentials, &live(false))
        .await
        .unwrap();
    assert_eq!(report.status, "ok", "{:?}", report.to_value());
    let probe = &report.connector("shop").unwrap()["probe"];
    assert_eq!(probe["ok"], true);
    assert_eq!(probe["records_found"], 1);
    // The sync itself still submits a POST mutation, so it is never proven read-only.
    assert_eq!(probe["readonly_verified"], false);
    assert_eq!(probe["readonly_proven"], false);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert!(requests[0].path.starts_with("/admin/api/2025-10/shop.json"));
}

#[tokio::test]
async fn async_download_cap_is_bounded_and_invalid_values_fail_before_probing() {
    let defaults = archway_data_ops::NativeSpec::checked_rest_options(&env(&[])).unwrap();
    assert_eq!(defaults.max_async_download_bytes, 1024 * 1024 * 1024);
    let key = "ARCHWAY_REST_MAX_ASYNC_DOWNLOAD_BYTES";
    for (value, expected) in [
        ("1048576", Some(1 << 20)),
        ("17179869184", Some(16 << 30)),
        (" 2147483648 ", Some(2 << 30)),
        ("1048575", None),
        ("17179869185", None),
        ("1GiB", None),
        ("", None),
    ] {
        let parsed = archway_data_ops::NativeSpec::checked_rest_options(&env(&[(key, value)]));
        assert_eq!(
            parsed.as_ref().ok().map(|o| o.max_async_download_bytes),
            expected,
            "{value}"
        );
        if let Err(error) = parsed {
            let message = error.to_string();
            assert!(
                message.contains(key) && !message.contains(value.trim()) || value.trim().is_empty()
            );
        }
        // The infallible compatibility path keeps the default instead.
        assert_eq!(
            archway_data_ops::rest_options(&env(&[(key, value)])).max_async_download_bytes,
            expected.unwrap_or(1024 * 1024 * 1024)
        );
    }
    let server = MockServer::start(|_| Reply::json(200, json!([{"id": 1}]))).await;
    let (_tmp, root) = temp_root();
    let probe = json!({"path": "/admin/api/2025-10/shop.json", "method": "get"});
    let (manifest, mut credentials) = shopify_bulk_manifest(&root, &server.url(), Some(probe));
    credentials.insert(key.into(), "12".into());
    let report = connect_check(&manifest, &credentials, &live(false))
        .await
        .unwrap();
    assert_eq!(
        report.connector("shop").unwrap()["probe"]["error"],
        "invalid_async_download_cap"
    );
    assert!(server.requests().is_empty());
}

const GRAPHQL_PATH: &str = "/admin/api/2026-10/graphql.json";

fn access_denied(field: &str) -> Reply {
    Reply::json(
        200,
        json!({"data":null,"errors":[{"message":format!("Access denied for {field} field."),
            "extensions":{"code":"ACCESS_DENIED"}}]}),
    )
}

fn empty_connection(body: &str) -> Reply {
    let root = if body.contains("abandonedCheckouts") {
        "abandonedCheckouts"
    } else {
        "locations"
    };
    Reply::json(200, json!({"data":{(root):{"nodes":[]}}}))
}

/// The generated native `shopify` pack cut down to `streams`, probed against a shop that
/// grants `granted` and answers each GraphQL capability query with `graphql`.
async fn native_capability_check(
    granted: &'static [&'static str],
    streams: &[&str],
    graphql: fn(&str) -> Reply,
) -> (archway_data_ops::ConnectReport, Vec<Seen>) {
    let server = MockServer::start(move |req| match req.path.as_str() {
        "/admin/oauth/access_scopes.json" => Reply::json(200, scopes(granted)),
        GRAPHQL_PATH => graphql(&req.body),
        other => panic!("unexpected request {other}"),
    })
    .await;
    let (_tmp, root) = temp_root();
    let mut spec = archway_data_rest::generate_erd_pack("shopify")
        .unwrap()
        .spec;
    spec.base_url = server.url();
    spec.streams.retain(|s| streams.contains(&s.name.as_str()));
    assert_eq!(spec.streams.len(), streams.len());
    spec.streams[0].incremental.as_mut().unwrap().initial_value =
        Some(chrono::Utc::now().to_rfc3339());
    let (mut manifest, credentials) =
        native_shopify_manifest(&root, serde_json::to_value(&spec).unwrap());
    manifest.connectors[0].backfill.start_date = Some(chrono::Utc::now().date_naive());
    let report = connect_check(&manifest, &credentials, &live(false))
        .await
        .unwrap();
    (report, server.requests())
}

fn assert_read_only_capability_queries(requests: &[Seen]) {
    for req in requests.iter().filter(|r| r.path == GRAPHQL_PATH) {
        assert_eq!(req.method, "POST");
        let body: Value = serde_json::from_str(&req.body).unwrap();
        let query = body["query"].as_str().unwrap();
        assert!(query.trim_start().starts_with("query "), "{query}");
        assert!(!query.contains("mutation"), "{query}");
        assert!(
            query.contains("abandonedCheckouts(first: 1) { nodes { id } }")
                || query.contains("locations(first: 1) { nodes { legacyResourceId name } }"),
            "{query}"
        );
    }
}

#[tokio::test]
async fn orders_and_locations_scopes_pass_checkouts_and_locations_without_read_checkouts() {
    let (report, requests) = native_capability_check(
        &["read_orders", "read_locations"],
        &["orders", "locations", "abandoned_checkouts"],
        empty_connection,
    )
    .await;
    let probe = &report.connector("shop").unwrap()["probe"];
    assert_eq!(report.status, "ok", "{probe}");
    assert_eq!(probe["ok"], true);
    assert_eq!(probe["missing_scopes"], json!([]));
    assert_eq!(probe["missing_capabilities"], json!([]));
    assert_eq!(
        probe["satisfied_alternatives"],
        json!([{"stream":"locations","required_any_of":["read_locations","read_markets_home"],
            "satisfied_by":["read_locations"]}])
    );
    assert_eq!(
        probe["capability_checks"],
        json!([
            {"stream":"abandoned_checkouts","query_root":"abandonedCheckouts",
             "admin_permission":"manage_abandoned_checkouts","ok":true},
            {"stream":"locations","query_root":"locations","admin_permission":null,"ok":true}
        ])
    );
    assert_eq!(probe["requests_made"], 3);
    assert_eq!(requests.len(), 3);
    assert_read_only_capability_queries(&requests);
}

#[tokio::test]
async fn markets_home_scope_satisfies_locations_without_read_locations() {
    let (report, requests) = native_capability_check(
        &["read_orders", "read_markets_home"],
        &["orders", "locations", "abandoned_checkouts"],
        empty_connection,
    )
    .await;
    let probe = &report.connector("shop").unwrap()["probe"];
    assert_eq!(report.status, "ok", "{probe}");
    assert_eq!(probe["missing_scopes"], json!([]));
    assert_eq!(probe["missing_capabilities"], json!([]));
    assert_eq!(
        probe["satisfied_alternatives"][0]["satisfied_by"],
        json!(["read_markets_home"])
    );
    assert_eq!(probe["capability_checks"].as_array().unwrap().len(), 2);
    assert_read_only_capability_queries(&requests);
}

#[tokio::test]
async fn inventory_scope_alone_fails_locations_with_both_alternatives() {
    let (report, requests) = native_capability_check(
        &["read_orders", "read_inventory"],
        &[
            "orders",
            "locations",
            "abandoned_checkouts",
            "inventory_items",
        ],
        |_| panic!("missing scopes must stop before any GraphQL capability probe"),
    )
    .await;
    let probe = &report.connector("shop").unwrap()["probe"];
    assert_eq!(report.status, "probe_failed");
    assert_eq!(report.exit_code(), 2);
    assert_eq!(probe["ok"], false);
    assert_eq!(probe["error"], "missing_shopify_scopes");
    assert_eq!(
        probe["missing_capabilities"],
        json!([{"stream":"locations","required_any_of":["read_locations","read_markets_home"],
            "admin_permission":null}])
    );
    assert_eq!(probe["missing_scopes"], json!(["read_locations"]));
    assert_eq!(probe["capability_checks"], json!([]));
    assert_eq!(requests.len(), 1);
}

#[tokio::test]
async fn abandoned_checkouts_access_denied_fails_the_capability_check() {
    let (report, requests) =
        native_capability_check(&["read_orders"], &["orders", "abandoned_checkouts"], |_| {
            access_denied("abandonedCheckouts")
        })
        .await;
    let probe = &report.connector("shop").unwrap()["probe"];
    assert_eq!(report.status, "probe_failed", "{probe}");
    assert_eq!(report.exit_code(), 2);
    assert_eq!(probe["ok"], false);
    assert_eq!(probe["error"], "shopify_capability_denied");
    // The scope contract itself is satisfied; only the admin permission is missing.
    assert_eq!(probe["missing_scopes"], json!([]));
    assert_eq!(probe["missing_capabilities"], json!([]));
    assert_eq!(
        probe["capability_checks"],
        json!([{"stream":"abandoned_checkouts","query_root":"abandonedCheckouts",
            "admin_permission":"manage_abandoned_checkouts","ok":false,"error":"access_denied"}])
    );
    assert_eq!(requests.len(), 2);
    assert_read_only_capability_queries(&requests);
}

fn graphql_error(code: &'static str) -> Reply {
    Reply::json(
        200,
        json!({"data":null,"errors":[{"message":"customer jane@example.com secret detail",
            "extensions":{"code":code}}]}),
    )
}

/// A GraphQL reply, the expected probe verdict, and the expected capability check error.
type CapabilityCase = (fn(&str) -> Reply, &'static str, &'static str);

/// Only an actual GraphQL `ACCESS_DENIED` is a capability denial. Throttling, server and
/// uncoded GraphQL errors are probe failures, and no raw GraphQL message is echoed.
#[tokio::test]
async fn only_graphql_access_denied_is_a_capability_denial() {
    let cases: [CapabilityCase; 5] = [
        (
            |_| graphql_error("ACCESS_DENIED"),
            "shopify_capability_denied",
            "access_denied",
        ),
        (
            |_| graphql_error("THROTTLED"),
            "shopify_capability_probe_failed",
            "graphql_throttled",
        ),
        (
            |_| graphql_error("INTERNAL_SERVER_ERROR"),
            "shopify_capability_probe_failed",
            "graphql_error",
        ),
        (
            |_| {
                Reply::json(
                    200,
                    json!({"errors":[{"message":"Field 'nodes' doesn't exist on type"}]}),
                )
            },
            "shopify_capability_probe_failed",
            "graphql_error",
        ),
        (
            // A denial mixed with any other error is not proof the grant is missing.
            |_| {
                Reply::json(
                    200,
                    json!({"errors":[{"extensions":{"code":"ACCESS_DENIED"}},
                        {"extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}),
                )
            },
            "shopify_capability_probe_failed",
            "graphql_error",
        ),
    ];
    for (graphql, verdict, check_error) in cases {
        let (report, requests) = native_capability_check(
            &["read_orders"],
            &["orders", "abandoned_checkouts"],
            graphql,
        )
        .await;
        let probe = &report.connector("shop").unwrap()["probe"];
        assert_eq!(report.status, "probe_failed", "{probe}");
        assert_eq!(probe["ok"], false);
        assert_eq!(probe["error"], verdict, "{probe}");
        assert_eq!(probe["missing_scopes"], json!([]));
        assert_eq!(
            probe["capability_checks"],
            json!([{"stream":"abandoned_checkouts","query_root":"abandonedCheckouts",
                "admin_permission":"manage_abandoned_checkouts","ok":false,"error":check_error}]),
            "{verdict}"
        );
        let text = probe.to_string();
        for leaked in ["jane@example.com", "secret detail", "doesn't exist"] {
            assert!(!text.contains(leaked), "{text}");
        }
        assert_eq!(requests.len(), 2);
        assert_read_only_capability_queries(&requests);
    }
}
