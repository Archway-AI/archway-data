use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use archway_data_rest::{
    AuthSpec, ExecutionOptions, RestError, RestSourceExecutor, RestSourceSpec,
};
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::json;
use tokio::net::TcpListener;

async fn serve(router: Router) -> RestSourceSpec {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    serde_json::from_value(json!({
        "name": "demo", "schema":"archway.rest-source/1", "base_url":base,
        "streams":[{"name":"records", "path":"/records"}]
    }))
    .unwrap()
}

fn options() -> ExecutionOptions {
    ExecutionOptions {
        allow_loopback_http: true,
        max_retry_wait_ms: 1,
        ..Default::default()
    }
}

fn oauth_env() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("ID".into(), "client_placeholder".into()),
        ("SECRET".into(), "secret_placeholder".into()),
    ])
}

#[tokio::test]
async fn oauth_client_credentials_can_send_a_raw_shopify_token() {
    for kind in [None, Some("custom")] {
        let token = post(move || async move {
            let mut response = json!({"access_token":"issued_placeholder","expires_in":86399});
            if let Some(value) = kind {
                response["token_type"] = json!(value);
            }
            Json(response)
        });
        let records = get(|headers: HeaderMap| async move {
            if !headers.contains_key("authorization")
                && headers
                    .get("x-shopify-access-token")
                    .is_some_and(|v| v == "issued_placeholder")
            {
                Ok("[]")
            } else {
                Err(StatusCode::UNAUTHORIZED)
            }
        });
        let mut spec = serve(
            Router::new()
                .route("/token", token)
                .route("/records", records),
        )
        .await;
        spec.schema = "archway.rest-source/2".into();
        spec.auth = AuthSpec::OAuth2ClientCredentials {
            token_url: format!("{}/token", spec.base_url),
            client_id_env: "ID".into(),
            client_secret_env: "SECRET".into(),
            scope: None,
            token_header: Some("X-Shopify-Access-Token".into()),
            token_prefix: Some(String::new()),
            extra_headers: BTreeMap::new(),
            optional_extra_headers: BTreeMap::new(),
        };
        RestSourceExecutor::probe(&spec, &oauth_env(), options())
            .await
            .unwrap();
        if kind.is_some() {
            let mut decoded = serde_json::to_value(&spec).unwrap();
            decoded["auth"]["token_header"] = json!(null);
            decoded["auth"]["token_prefix"] = json!(null);
            let default_spec = serde_json::from_value(decoded).unwrap();
            assert!(matches!(
                RestSourceExecutor::probe(&default_spec, &oauth_env(), options()).await,
                Err(RestError::Response(_))
            ));
        }
    }
}

#[tokio::test]
async fn oauth_refresh_sends_required_and_optional_ads_headers_only_to_the_resource() {
    const REQUIRED: &str = "GOOGLE_ADS_DEVELOPER_TOKEN";
    const OPTIONAL: &str = "GOOGLE_ADS_LOGIN_CUSTOMER_ID";
    for optional in [Some("optional_placeholder"), None, Some("")] {
        let token = post(|headers: HeaderMap| async move {
            if headers.contains_key("developer-token") || headers.contains_key("login-customer-id")
            {
                return Err(StatusCode::BAD_REQUEST);
            }
            Ok(Json(
                json!({"access_token":"issued_placeholder","token_type":"bEaReR"}),
            ))
        });
        let records = get(move |headers: HeaderMap| async move {
            if headers
                .get("authorization")
                .is_some_and(|v| v == "Bearer issued_placeholder")
                && headers
                    .get("developer-token")
                    .is_some_and(|v| v == "required_placeholder")
                && headers
                    .get("login-customer-id")
                    .and_then(|v| v.to_str().ok())
                    == optional.filter(|s| !s.is_empty())
            {
                Ok("[]")
            } else {
                Err(StatusCode::UNAUTHORIZED)
            }
        });
        let spec = serve(
            Router::new()
                .route("/token", token)
                .route("/records", records),
        )
        .await;
        let mut wire = serde_json::to_value(&spec).unwrap();
        wire["schema"] = json!("archway.rest-source/2");
        wire["name"] = json!("optional_placeholder");
        wire["auth"] = json!({
            "type":"oauth2_refresh_token", "token_url":format!("{}/token", spec.base_url),
            "client_id_env":"ID", "client_secret_env":"SECRET", "refresh_token_env":"REFRESH",
            "extra_headers":{"developer-token":REQUIRED},
            "optional_extra_headers":{"login-customer-id":OPTIONAL}
        });
        let spec: RestSourceSpec = serde_json::from_value(wire).unwrap();
        assert_eq!(
            spec.secret_env_names(),
            ["ID", "SECRET", "REFRESH", REQUIRED]
        );
        assert_eq!(spec.optional_env_names(), [OPTIONAL]);
        let mut env = oauth_env();
        env.insert("REFRESH".into(), "refresh_placeholder".into());
        if let Some(value) = optional {
            env.insert(OPTIONAL.into(), value.into());
        }
        assert!(matches!(
            RestSourceExecutor::probe(&spec, &env, options()).await,
            Err(RestError::Invalid(_))
        ));
        env.insert(REQUIRED.into(), "required_placeholder".into());
        let report = RestSourceExecutor::probe(&spec, &env, options())
            .await
            .unwrap();
        assert_eq!(
            report.source_name != spec.name,
            optional.is_some_and(|s| !s.is_empty())
        );
    }
}

#[tokio::test]
async fn oauth_headers_require_v2_and_distinct_safe_names() {
    let spec = serve(Router::new()).await;
    let mut wire = serde_json::to_value(&spec).unwrap();
    wire["auth"] = json!({
        "type":"oauth2_client_credentials", "token_url":format!("{}/token", spec.base_url),
        "client_id_env":"ID", "client_secret_env":"SECRET"
    });
    for (key, empty) in [
        ("token_header", json!(null)),
        ("token_prefix", json!(null)),
        ("extra_headers", json!({})),
        ("optional_extra_headers", json!({})),
    ] {
        let mut source = wire.clone();
        source["auth"][key] = empty;
        assert!(serde_json::from_value::<RestSourceSpec>(source).is_err());
    }
    wire["schema"] = json!("archway.rest-source/2");
    for additions in [
        json!({"token_header":"Connection"}),
        json!({"token_prefix":"bad\r\nprefix"}),
        json!({"extra_headers":{"Transfer-Encoding":"EXTRA"}}),
        json!({"optional_extra_headers":{"Host":"EXTRA"}}),
        json!({"extra_headers":{"X-A":"invalid name"}}),
        json!({"optional_extra_headers":{"X-A":"invalid name"}}),
        json!({"extra_headers":{"AUTHORIZATION":"EXTRA"}}),
        json!({"optional_extra_headers":{"Authorization":"EXTRA"}}),
        json!({"token_header":"X-A", "extra_headers":{"x-a":"EXTRA"}}),
        json!({"extra_headers":{"X-A":"EXTRA","x-a":"OTHER"}}),
        json!({"extra_headers":{"X-A":"EXTRA"},"optional_extra_headers":{"x-a":"OTHER"}}),
    ] {
        let mut source = wire.clone();
        source["auth"]
            .as_object_mut()
            .unwrap()
            .extend(additions.as_object().unwrap().clone());
        let spec: RestSourceSpec = serde_json::from_value(source).unwrap();
        assert!(spec.validate().is_err());
    }
    for (key, value) in [
        ("token_header", json!("X-Custom")),
        ("token_prefix", json!("")),
        ("extra_headers", json!({"X-A":"EXTRA"})),
        ("optional_extra_headers", json!({"X-B":"OPTIONAL"})),
    ] {
        let mut source = wire.clone();
        source["auth"][key] = value;
        let mut spec: RestSourceSpec = serde_json::from_value(source).unwrap();
        spec.validate().unwrap();
        spec.schema = "archway.rest-source/1".into();
        assert!(spec.validate().is_err());
    }
}

#[tokio::test]
async fn sends_scoped_auth_headers_and_preserves_custom_headers() {
    let env = BTreeMap::from([
        ("ACCESS".into(), "test-bearer-placeholder-001".into()),
        ("USER".into(), "test-user-placeholder".into()),
    ]);
    for (auth, name, expected) in [
        (AuthSpec::None, "authorization", None),
        (
            AuthSpec::Bearer {
                env: "ACCESS".into(),
            },
            "authorization",
            Some(format!("Bearer {}", env["ACCESS"])),
        ),
        (
            AuthSpec::ApiKeyHeader {
                header: "X-Key".into(),
                env: "ACCESS".into(),
                prefix: Some("Token ".into()),
            },
            "x-key",
            Some(format!("Token {}", env["ACCESS"])),
        ),
        (
            AuthSpec::Basic {
                username_env: "USER".into(),
                password_env: "ACCESS".into(),
            },
            "authorization",
            Some(format!(
                "Basic {}",
                STANDARD.encode(format!("{}:{}", env["USER"], env["ACCESS"]))
            )),
        ),
    ] {
        let mut spec = serve(Router::new().route(
            "/records",
            get(move |headers: HeaderMap| async move {
                if headers.get(name).and_then(|value| value.to_str().ok()) == expected.as_deref()
                    && headers["x-global"] == "global"
                    && headers["x-stream"] == "stream"
                {
                    Ok("[]")
                } else {
                    Err(StatusCode::UNAUTHORIZED)
                }
            }),
        ))
        .await;
        spec.auth = auth;
        spec.default_headers
            .insert("X-Global".into(), "global".into());
        spec.streams[0]
            .headers
            .insert("X-Stream".into(), "stream".into());
        RestSourceExecutor::probe(&spec, &env, options())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn oauth_forms_and_cache_lifetime_apply_across_streams() {
    for (refresh, expires, expected_exchanges) in [(false, 3600, 1), (true, 3600, 1), (true, 0, 2)]
    {
        let exchanges = Arc::new(AtomicUsize::new(0));
        let count = exchanges.clone();
        let token = post(move |headers: HeaderMap, bytes: Bytes| {
            count.fetch_add(1, Ordering::SeqCst);
            async move {
                let form: BTreeMap<_, _> = url::form_urlencoded::parse(&bytes).collect();
                let grant_is_valid = if refresh {
                    form["grant_type"] == "refresh_token"
                        && form["refresh_token"] == "test-refresh-placeholder"
                } else {
                    form["grant_type"] == "client_credentials"
                        && form["scope"] == "read:records read:users"
                };
                if !grant_is_valid
                    || headers["content-type"] != "application/x-www-form-urlencoded"
                    || headers.contains_key("authorization")
                    || form.len() != 4
                    || form["client_id"] != "test-client-placeholder"
                    || form["client_secret"] != "test-secret-placeholder&+%"
                {
                    return Err(StatusCode::BAD_REQUEST);
                }
                Ok(Json(json!({
                    "access_token": "issued_placeholder",
                    "expires_in": expires,
                    "token_type": "Bearer"
                })))
            }
        });
        let records = get(|headers: HeaderMap| async move {
            if headers["authorization"] == "Bearer issued_placeholder" {
                Ok(r#"[{"id":1}]"#)
            } else {
                Err(StatusCode::UNAUTHORIZED)
            }
        });
        let router = Router::new()
            .route("/token", token)
            .route("/records", records);
        let mut spec = serve(router).await;
        spec.name = "issued_placeholder".into();
        let mut second = spec.streams[0].clone();
        second.name = "second".into();
        spec.streams.push(second);
        let token_url = format!("{}/token", spec.base_url);
        spec.auth = if refresh {
            AuthSpec::OAuth2RefreshToken {
                token_url,
                client_id_env: "ID".into(),
                client_secret_env: "SECRET".into(),
                refresh_token_env: "REFRESH".into(),
                token_header: None,
                token_prefix: None,
                extra_headers: BTreeMap::new(),
                optional_extra_headers: BTreeMap::new(),
            }
        } else {
            AuthSpec::OAuth2ClientCredentials {
                token_url,
                client_id_env: "ID".into(),
                client_secret_env: "SECRET".into(),
                scope: Some("read:records read:users".into()),
                token_header: None,
                token_prefix: None,
                extra_headers: BTreeMap::new(),
                optional_extra_headers: BTreeMap::new(),
            }
        };
        let env = BTreeMap::from([
            ("ID".into(), "test-client-placeholder".into()),
            ("SECRET".into(), "test-secret-placeholder&+%".into()),
            ("REFRESH".into(), "test-refresh-placeholder".into()),
        ]);
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let report =
            RestSourceExecutor::sync(&spec, &env, &root.join("test.duckdb"), "dataset", options())
                .await
                .unwrap();
        assert_eq!(report.requests_made, 2 + expected_exchanges as u64);
        assert_eq!(exchanges.load(Ordering::SeqCst), expected_exchanges);
        assert!(
            !serde_json::to_string(&report)
                .unwrap()
                .contains("issued_placeholder")
        );
    }
}

#[tokio::test]
async fn rejects_missing_credentials_and_unsafe_token_endpoints_before_network_io() {
    let mut spec = serve(Router::new()).await;
    spec.auth = AuthSpec::Bearer {
        env: "ACCESS".into(),
    };
    let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options()).await;
    assert!(matches!(result, Err(RestError::Invalid(_))));
    spec.auth = AuthSpec::OAuth2ClientCredentials {
        token_url: "https://10.0.0.1/token".into(),
        client_id_env: "ID".into(),
        client_secret_env: "SECRET".into(),
        scope: None,
        token_header: None,
        token_prefix: None,
        extra_headers: BTreeMap::new(),
        optional_extra_headers: BTreeMap::new(),
    };
    let env = BTreeMap::from([
        ("ID".into(), "test-client-placeholder".into()),
        ("SECRET".into(), "test-secret-placeholder".into()),
    ]);
    let result = RestSourceExecutor::probe(&spec, &env, options()).await;
    assert!(matches!(result, Err(RestError::Invalid(_))));
}

#[tokio::test]
async fn transient_http_failures_retry_with_a_capped_wait() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let spec = serve(Router::new().route(
        "/records",
        get(move || {
            let attempt = count.fetch_add(1, Ordering::SeqCst);
            async move {
                let (code, after) = match attempt {
                    0 => (429, "3600"),
                    1 => (429, "Wed, 21 Oct 2099 07:28:00 GMT"),
                    2 => (500, "0"),
                    3 => (502, "0"),
                    4 => (503, "0"),
                    5 => (504, "0"),
                    _ => (200, "0"),
                };
                (
                    StatusCode::from_u16(code).unwrap(),
                    [("retry-after", after)],
                    "[]",
                )
            }
        }),
    ))
    .await;
    let opts = ExecutionOptions {
        max_retries: 6,
        ..options()
    };
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 7);
}

#[tokio::test]
async fn refuses_redirects_does_not_retry_client_errors_and_limits_retries() {
    for (code, expected_calls) in [
        (302, 1),
        (400, 1),
        (401, 1),
        (403, 1),
        (404, 1),
        (422, 1),
        (501, 1),
        (503, 5),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let router = Router::new()
            .route(
                "/records",
                get(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                    async move {
                        (
                            StatusCode::from_u16(code).unwrap(),
                            [("location", "/other")],
                            r#"test-placeholder%2F%22 test-placeholder/\""#,
                        )
                    }
                }),
            )
            .route("/other", get(|| async { "[]" }));
        let mut spec = serve(router).await;
        spec.auth = AuthSpec::Bearer {
            env: "ACCESS".into(),
        };
        let env = BTreeMap::from([("ACCESS".into(), "test-placeholder/\"".into())]);
        let err = RestSourceExecutor::probe(&spec, &env, options())
            .await
            .err()
            .unwrap();
        assert!(matches!(err, RestError::Http(status) if status==code));
        assert!(!format!("{err:?} {err}").contains("test-placeholder"));
        assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
    }
}

#[tokio::test]
async fn retry_meta_limits_on_bad_request_and_forbidden() {
    for (status, error) in [
        (
            StatusCode::BAD_REQUEST,
            json!({"code":17, "message":"User request limit reached"}),
        ),
        (StatusCode::FORBIDDEN, json!({"error_subcode":2446079})),
        (StatusCode::BAD_REQUEST, json!({"code":80000})),
        (StatusCode::FORBIDDEN, json!({"code":80003})),
        (StatusCode::BAD_REQUEST, json!({"code":80014})),
        (StatusCode::BAD_REQUEST, json!({"is_transient":true})),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let spec = serve(Router::new().route(
            "/records",
            get(move || async move {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    (
                        status,
                        [("retry-after", "0")],
                        Json(json!({"error": error})),
                    )
                } else {
                    (
                        StatusCode::OK,
                        [("retry-after", "0")],
                        Json(json!([{"id":1}])),
                    )
                }
            }),
        ))
        .await;
        let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options())
            .await
            .unwrap();
        assert_eq!(result.requests_made, 2);
        assert_eq!(result.records_found, 1);
    }
}

#[tokio::test]
async fn meta_errors_are_bounded_and_do_not_leak_the_body() {
    for (code, expected_calls) in [(17, 2), (100, 1)] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let spec = serve(Router::new().route(
            "/records",
            get(move || async move {
                count.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error":{"code":code,"message":"body-placeholder"}})),
                )
            }),
        ))
        .await;
        let opts = ExecutionOptions {
            max_retries: 1,
            ..options()
        };
        let err = RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts)
            .await
            .unwrap_err();
        assert!(matches!(err, RestError::Http(400)));
        assert!(!format!("{err:?} {err}").contains("body-placeholder"));
        assert_eq!(calls.load(Ordering::SeqCst), expected_calls);
    }
}

#[tokio::test]
async fn loopback_requires_opt_in_and_response_bytes_are_bounded() {
    let spec = serve(Router::new().route("/records", get(|| async { "[{}]" }))).await;
    let env = BTreeMap::new();
    let result = RestSourceExecutor::probe(&spec, &env, ExecutionOptions::default()).await;
    assert!(matches!(result, Err(RestError::Invalid(_))));
    let mut opts = options();
    opts.max_response_bytes = 3;
    let result = RestSourceExecutor::probe(&spec, &env, opts).await;
    assert!(matches!(result, Err(RestError::Response(_))));
    let mut opts = options();
    opts.max_response_bytes = 4;
    RestSourceExecutor::probe(&spec, &env, opts).await.unwrap();
}

#[tokio::test]
async fn retries_a_truncated_success_body_from_the_start() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut spec = serve(Router::new()).await;
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        for body in ["[", "[]"] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(&mut socket);
            let mut line = String::new();
            while reader.read_line(&mut line).await.unwrap() > 2 {
                line.clear();
            }
            let response =
                format!("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{body}");
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options())
        .await
        .unwrap();
    assert_eq!(result.requests_made, 2);
    server.await.unwrap();
}

#[tokio::test]
async fn timeouts_retry_but_oversized_bodies_fail_immediately() {
    for timeout in [true, false] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let spec = serve(Router::new().route(
            "/records",
            get(move || {
                count.fetch_add(1, Ordering::SeqCst);
                async move {
                    if timeout {
                        std::future::pending::<()>().await;
                    }
                    "[{}]"
                }
            }),
        ))
        .await;
        let opts = ExecutionOptions {
            max_retries: 2,
            request_timeout_ms: if timeout { 100 } else { 30_000 },
            max_response_bytes: 3,
            ..options()
        };
        let error = RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts)
            .await
            .unwrap_err();
        if timeout {
            assert!(matches!(error, RestError::Transport));
            assert_eq!(calls.load(Ordering::SeqCst), 3);
        } else {
            assert!(matches!(
                error,
                RestError::Response("response exceeds byte limit")
            ));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn graphql_only_retries_throttling_and_refreshes_expired_tokens() {
    for code in ["throttled", "RateLimited", "RATE_LIMITED", "ACCESS_DENIED"] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let records = post(move || {
            let attempt = count.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    Json(json!({
                        "errors":[{"extensions":{"code":code}}],
                        "extensions":{"cost":{"requestedQueryCost":10,
                            "throttleStatus":{"currentlyAvailable":1,"restoreRate":10}}}
                    }))
                } else {
                    Json(json!({"data":[{"id":1}]}))
                }
            }
        });
        let token =
            post(|| async { Json(json!({"access_token":"issued_placeholder","expires_in":0})) });
        let mut spec = serve(
            Router::new()
                .route("/records", records)
                .route("/token", token),
        )
        .await;
        spec.streams[0].method = archway_data_rest::HttpMethod::Post;
        spec.streams[0].body = Some(json!({"query":"query { data { id } }"}));
        spec.streams[0].records_path = "data".into();
        spec.auth = serde_json::from_value(json!({
            "type":"oauth2_client_credentials","token_url":format!("{}/token", spec.base_url),
            "client_id_env":"ID", "client_secret_env":"SECRET"
        }))
        .unwrap();
        let start = std::time::Instant::now();
        let result = RestSourceExecutor::probe(
            &spec,
            &oauth_env(),
            ExecutionOptions {
                max_retry_wait_ms: 20,
                ..options()
            },
        )
        .await;
        if code == "ACCESS_DENIED" {
            assert!(matches!(
                result,
                Err(RestError::Response("GraphQL ACCESS_DENIED"))
            ));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        } else {
            assert!(start.elapsed() >= std::time::Duration::from_millis(20));
            let receipt = result.unwrap();
            assert_eq!((receipt.requests_made, receipt.records_found), (4, 1));
        }
    }
}

#[tokio::test]
async fn successful_graphql_cost_deficit_delays_the_next_page() {
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    let mut spec = serve(Router::new().route(
        "/records",
        get(move |uri: axum::http::Uri| {
            tx.try_send(std::time::Instant::now()).unwrap();
            async move {
                Json(json!({
                    "data":[{"id":1}], "next":uri.query().is_none().then_some("second"),
                    "extensions":{"cost":{"actualQueryCost":45,"requestedQueryCost":1,
                        "throttleStatus":{"currentlyAvailable":5,"restoreRate":1000}}}
                }))
            }
        }),
    ))
    .await;
    spec.streams[0].records_path = "data".into();
    spec.streams[0].pagination = serde_json::from_value(json!({
        "type":"cursor","param":"after","next_path":"next"
    }))
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("pages.duckdb");
    let receipt = RestSourceExecutor::sync(
        &spec,
        &BTreeMap::new(),
        &path,
        "test_pages",
        ExecutionOptions {
            max_retry_wait_ms: 100,
            ..options()
        },
    )
    .await
    .unwrap();
    assert_eq!(receipt.requests_made, 2);
    let first = rx.try_recv().unwrap();
    let second = rx.try_recv().unwrap();
    assert!(second.duration_since(first) >= std::time::Duration::from_millis(40));
}

#[tokio::test]
async fn probe_validates_the_resolved_endpoint_before_sending_credentials() {
    let spec: RestSourceSpec = serde_json::from_value(json!({
        "schema": "archway.rest-source/2", "name":"store", "base_url":"https://{{var.shop}}",
        "vars":{"shop":{"env":"SHOP_DOMAIN", "format":"hostname", "example":"example.com"}},
        "auth":{"type":"bearer","env":"ACCESS"},
        "streams":[{"name":"orders","path":"/orders"}]
    }))
    .unwrap();
    spec.validate().unwrap();
    let env = BTreeMap::from([("SHOP_DOMAIN".to_string(), "127.0.0.1".to_string())]);
    assert!(matches!(
        RestSourceExecutor::probe(&spec, &env, ExecutionOptions::default()).await,
        Err(RestError::Invalid("unsafe REST endpoint"))
    ));
}

#[tokio::test]
async fn meta_business_usage_delay_is_capped_even_with_retry_after_zero() {
    let calls = Arc::new(AtomicUsize::new(0));
    let spec = serve(Router::new().route("/records", get(move || async move {
        let status = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            StatusCode::FORBIDDEN
        } else {
            StatusCode::OK
        };
        (status, [("retry-after","0"), ("x-business-use-case-usage",
            r#"{"1":[{"estimated_time_to_regain_access":0}],"2":[{"estimated_time_to_regain_access":3}]}"#)],
            Json(if status.is_success() {json!([])} else { json!({"error":{"code":80014}}) }))
    }))).await;
    let start = std::time::Instant::now();
    let options = ExecutionOptions {
        max_retry_wait_ms: 80,
        ..options()
    };
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        RestSourceExecutor::probe(&spec, &BTreeMap::new(), options),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(start.elapsed() >= std::time::Duration::from_millis(80));
}
