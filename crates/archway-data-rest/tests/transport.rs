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
            }
        } else {
            AuthSpec::OAuth2ClientCredentials {
                token_url,
                client_id_env: "ID".into(),
                client_secret_env: "SECRET".into(),
                scope: Some("read:records read:users".into()),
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
