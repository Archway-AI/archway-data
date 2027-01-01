use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use archway_data_rest::{ExecutionOptions, RestError, RestSourceExecutor, RestSourceSpec};
use axum::{
    Json, Router,
    extract::Query,
    routing::{get, post},
};
use serde_json::{Value, json};

type Params = BTreeMap<String, String>;

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    base
}

async fn source(app: Router, stream: Value) -> RestSourceSpec {
    let base = format!("{}/api/v1", serve(app).await);
    serde_json::from_value(json!({"schema":"archway.rest-source/1","name":"example","base_url":base,"streams":[stream]})).unwrap()
}

fn options() -> ExecutionOptions {
    ExecutionOptions {
        allow_loopback_http: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn offsets_and_page_numbers_fill_post_variables_and_stop_on_short_pages() {
    for (pagination, token, expected) in [
        (
            json!({"type":"offset","offset_param":"skip","limit_param":"limit","page_size":2,"start_offset":7}),
            "offset",
            [7, 9, 11],
        ),
        (
            json!({"type":"page_number","page_param":"skip","page_size_param":"limit","page_size":2,"start_page":3}),
            "page",
            [3, 4, 5],
        ),
    ] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let requests = seen.clone();
        let router = Router::new().route(
            "/api/v1/records",
            post(
                move |Query(q): Query<Params>, Json(body): Json<Value>| async move {
                    assert_eq!(q["limit"], "2");
                    assert_eq!(body["size"], 2);
                    assert_eq!(body["start"].to_string(), q["skip"]);
                    let mut calls = requests.lock().unwrap();
                    calls.push(q["skip"].parse::<u64>().unwrap());
                    Json(if calls.len() >= 3 {
                        json!([{"id":5}])
                    } else {
                        json!([{"id":1},{"id":2}])
                    })
                },
            ),
        );
        let spec=source(router,json!({"name":"rows","path":"/records","method":"post","body":{"start":format!("{{{{{token}}}}}"),"size":"{{limit}}"},"pagination":pagination})).await;
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let receipt =
            RestSourceExecutor::sync(&spec, &Params::new(), &root.join("db"), "raw", options())
                .await
                .unwrap();
        assert_eq!(*seen.lock().unwrap(), expected);
        assert_eq!(receipt.rows_loaded, 5);
        assert_eq!(receipt.pages_fetched, 3);
    }
}

#[tokio::test]
async fn both_link_forms_reject_cross_origin_even_with_loopback_opt_in() {
    for pagination in [
        json!({"type":"next_link","link_path":"more"}),
        json!({"type":"link_header","rel":"next"}),
    ] {
        let app=Router::new().fallback(||async {
            ([("link",r#"</before>; rel="prev"; title="a,b", <http://localhost:1/leak>; rel="next last""#)],Json(json!({"data":[{}],"more":"//localhost:1/leak"})))
        });
        let spec = source(
            app,
            json!({"name":"rows","path":"records","records_path":"data","pagination":pagination}),
        )
        .await;
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let result =
            RestSourceExecutor::sync(&spec, &Params::new(), &root.join("db"), "raw", options())
                .await;
        assert!(matches!(
            result,
            Err(RestError::Response("cross-origin pagination"))
        ));
    }
}

#[tokio::test]
async fn explicit_probe_and_hard_limits_do_not_follow_extra_links() {
    let router = Router::new()
        .route(
            "/api/v1/health",
            get(|Query(q): Query<Params>| async move {
                assert_eq!(q["mode"], "read");
                Json(json!({"check":[{}]}))
            }),
        )
        .route(
            "/api/v1/records",
            get(|| async { Json(json!({"data":[{},{}],"next":"?page=2"})) }),
        );
    let mut spec=source(router,json!({"name":"rows","path":"records","records_path":"data","pagination":{"type":"next_link","link_path":"next"},"max_pages":1})).await;
    spec.probe = Some(
        serde_json::from_value(
            json!({"path":"health","query_params":{"mode":"read"},"records_path":"check"}),
        )
        .unwrap(),
    );
    let report = RestSourceExecutor::probe(&spec, &Params::new(), options())
        .await
        .unwrap();
    assert_eq!((report.requests_made, report.records_found), (1, 1));
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    for (pages, n) in [(1, 2), (2, 2), (2, 1)] {
        spec.streams[0].max_pages = pages;
        spec.streams[0].max_records = Some(n);
        let receipt =
            RestSourceExecutor::sync(&spec, &Params::new(), &root.join("db"), "raw", options())
                .await
                .unwrap();
        assert_eq!((receipt.requests_made, receipt.rows_loaded), (1, n));
        assert!(receipt.streams[0].truncated);
    }
}

#[tokio::test]
async fn newest_first_limits_preserve_the_cursor_until_a_complete_sync() {
    let router = Router::new().fallback(|Query(q): Query<Params>| async move {
        Json(if q.contains_key("page") {
            json!({"data":[{"ts":20}]})
        } else if q.get("since").is_some_and(|v| v == "30") {
            json!({"data":[{"ts":50},{"ts":40}]})
        } else {
            json!({"data":[{"ts":30}],"next":"?page=2"})
        })
    });
    let mut spec = source(
        router,
        json!({
            "name":"events","path":"records","records_path":"data",
            "write_disposition":"merge","primary_key":["ts"],
            "incremental":{"cursor_field":"ts","cursor_param":"since","cursor_format":"epoch_seconds"},
            "pagination":{"type":"next_link","link_path":"next"}
        }),
    )
    .await;
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("db");
    let default_pages = spec.streams[0].max_pages;
    for (pages, records, expected_cursor, total, truncated) in [
        (1, None, None, 1, true),
        (default_pages, None, Some("30"), 2, false),
        (default_pages, Some(1), Some("30"), 3, true),
        (default_pages, None, Some("50"), 4, false),
    ] {
        spec.streams[0].max_pages = pages;
        spec.streams[0].max_records = records;
        let receipt = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
            .await
            .unwrap();
        let db = duckdb::Connection::open(&path).unwrap();
        let (cursor, rows, stored): (Option<String>, i64, i64) = db
            .query_row(
                "SELECT cursor_value, rows_total, (SELECT count(*) FROM raw.events)
                 FROM raw._archway_rest_state WHERE stream_name = 'events' AND updated_at_utc IS NOT NULL",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(cursor.as_deref(), expected_cursor);
        assert_eq!((rows, stored), (total, total));
        assert_eq!(receipt.streams[0].truncated, truncated);
        assert_eq!(
            serde_json::to_value(&receipt).unwrap()["streams"][0]["truncated"],
            truncated
        );
    }
}

#[tokio::test]
async fn lookback_uses_max_typed_value_and_never_regresses_on_late_arrivals() {
    for (kind, latest, older, expected) in [
        ("epoch_millis", "10001", "9999", "8001"),
        (
            "iso8601",
            "2025-01-01T04:00:00Z",
            "2025-01-01T05:00:00+02:00",
            "2025-01-01T03:59:58Z",
        ),
        ("string", "zzz", "aaa", "zzz"),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let received = calls.clone();
        let router = Router::new().fallback(move |Query(q): Query<Params>| async move {
            let mut calls = received.lock().unwrap();
            calls.push(q.get("since").cloned());
            Json(if calls.len() == 1 {
                json!([{"ts":latest},{"ts":older}])
            } else {
                json!([{"ts":older}])
            })
        });
        let spec = source(
            router,
            json!({"name":"rows","path":"records","incremental":{
                "cursor_format":kind,"cursor_field":"ts","cursor_param":"since",
                "lookback_seconds":if kind=="string"{0}else{2}
            }}),
        )
        .await;
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        for _ in 0..3 {
            RestSourceExecutor::sync(&spec, &Params::new(), &root.join("db"), "raw", options())
                .await
                .unwrap();
        }
        assert_eq!(
            *calls.lock().unwrap(),
            [None, Some(expected.into()), Some(expected.into())]
        );
    }
}

#[tokio::test]
async fn independent_incremental_and_page_placeholders_preserve_opaque_values() {
    let app = Router::new().fallback(|Json(body): Json<Value>| async move {
        assert_eq!(body["filter"], "starting point");
        if body["page"].is_null() {
            Json(json!({"items":[{"ts":"value"}],"more":"quoted \" {{cursor}}"}))
        } else {
            assert_eq!(body["page"], "quoted \" {{cursor}}");
            Json(json!({"items":[{"ts":"z"}]}))
        }
    });
    let spec=source(app,json!({
        "path":"search","name":"feed","method":"post","body":{"filter":"{{cursor}}","page":"{{after}}"},
        "max_pages":2,"max_records":2,
        "records_path":"items",
        "incremental":{"cursor_field":"ts","cursor_param":"since","cursor_format":"string","cursor_location":"json_body_placeholder","initial_value":"starting point"},
        "pagination":{"type":"cursor","param":"after","next_path":"more","location":"json_body_placeholder"}
    })).await;
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let report =
        RestSourceExecutor::sync(&spec, &Params::new(), &root.join("db"), "raw", options())
            .await
            .unwrap();
    assert_eq!(report.pages_fetched, 2);
    assert!(!report.streams[0].truncated);
}

#[tokio::test]
async fn incremental_filter_template_binds_the_saved_watermark_on_the_wire() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let requests = seen.clone();
    let router = Router::new().route(
        "/api/v1/events",
        get(move |Query(q): Query<Params>| async move {
            requests.lock().unwrap().push(q.get("filter").cloned());
            Json(json!([{"datetime":"2026-01-01T00:00:00Z"}]))
        }),
    );
    let mut spec = source(
        router,
        json!({
            "name":"events","path":"events","incremental":{
                "cursor_field":"datetime","cursor_param":"filter","cursor_format":"iso8601"
            }
        }),
    )
    .await;
    spec.schema = archway_data_rest::SOURCE_SCHEMA_V2.into();
    spec.streams[0]
        .incremental
        .as_mut()
        .unwrap()
        .cursor_template = Some("greater-or-equal(datetime,{{cursor}})".into());
    let db = tempfile::tempdir().unwrap();
    for _ in 0..2 {
        RestSourceExecutor::sync(
            &spec,
            &Params::new(),
            &db.path().canonicalize().unwrap().join("db"),
            "raw",
            options(),
        )
        .await
        .unwrap();
    }
    assert_eq!(
        *seen.lock().unwrap(),
        [
            None,
            Some("greater-or-equal(datetime,2026-01-01T00:00:00Z)".into())
        ]
    );
}

#[tokio::test]
async fn stripe_refreshes_a_subscription_and_its_items_after_creation() {
    let mut spec = archway_data_rest::generate_erd_pack("stripe").unwrap().spec;
    spec.streams
        .retain(|s| matches!(s.name.as_str(), "subscriptions" | "subscription_items"));
    spec.auth = archway_data_rest::AuthSpec::None;
    let db = tempfile::tempdir().unwrap();
    let path = db.path().canonicalize().unwrap().join("db");
    for (status, quantity) in [("active", 1_i64), ("canceled", 2)] {
        let router = Router::new()
            .route(
                "/v1/subscriptions",
                get(move |Query(q): Query<Params>| async move {
                    assert!(!q.contains_key("created[gte]"));
                    assert_eq!(q["status"], "all");
                    Json(json!({"has_more":false,"data":[
                        {"id":"sub_old","created":1735689600,"status":status}
                    ]}))
                }),
            )
            .route(
                "/v1/subscription_items",
                get(move |Query(q): Query<Params>| async move {
                    assert_eq!(q["subscription"], "sub_old");
                    Json(json!({"has_more":false,"data":[{"id":"si_old","quantity":quantity}]}))
                }),
            );
        spec.base_url = serve(router).await;
        RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
            .await
            .unwrap();
        let conn = duckdb::Connection::open(&path).unwrap();
        let row: (String, i64) = conn
            .query_row(
                "SELECT s.status, i.quantity FROM stripe_fivetran.subscription_history s
             JOIN raw.subscription_items i ON s.id = i.subscription_id WHERE s.id = 'sub_old'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, (status.into(), quantity));
    }
}

#[tokio::test]
async fn recharge_sends_the_incremental_filter_only_on_the_first_page() {
    let mut spec = archway_data_rest::generate_erd_pack("recharge")
        .unwrap()
        .spec;
    spec.streams.retain(|s| s.name == "customers");
    spec.streams[0].incremental.as_mut().unwrap().initial_value =
        Some("2026-01-01T12:00:00Z".into());
    let (send, queries) = std::sync::mpsc::channel();
    let router = Router::new().route(
        "/customers",
        get(move |Query(q): Query<Params>| async move {
            let first = !q.contains_key("cursor");
            send.send(q).unwrap();
            Json(json!({
                "customers":[{"id": if first {1} else {2}, "updated_at":"2026-01-02T12:00:00Z"}],
                "next_cursor":first.then_some("second")
            }))
        }),
    );
    spec.base_url = serve(router).await;
    spec.auth = archway_data_rest::AuthSpec::None;
    let db = tempfile::tempdir().unwrap();
    let receipt = RestSourceExecutor::sync(
        &spec,
        &Params::new(),
        &db.path().canonicalize().unwrap().join("db"),
        "raw",
        options(),
    )
    .await
    .unwrap();
    assert_eq!(receipt.rows_loaded, 2);
    assert_eq!(receipt.pages_fetched, 2);
    assert_eq!(
        queries.try_recv().unwrap(),
        Params::from([
            ("limit".into(), "250".into()),
            ("updated_at_min".into(), "2026-01-01T12:00:00Z".into()),
        ])
    );
    assert_eq!(
        queries.try_recv().unwrap(),
        Params::from([
            ("limit".into(), "250".into()),
            ("cursor".into(), "second".into()),
        ])
    );
}
