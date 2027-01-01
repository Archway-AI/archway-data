use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use archway_data_rest::{
    ExecutionOptions, HttpMethod, RestError, RestSourceExecutor, RestSourceSpec,
};
use axum::{
    Json, Router,
    extract::{Path, Query},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use duckdb::Connection;
use serde_json::{Value, json};

fn options() -> ExecutionOptions {
    ExecutionOptions {
        allow_loopback_http: true,
        ..Default::default()
    }
}

async fn source(router: Router, format: &str) -> RestSourceSpec {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = router.route(
        "/api/jobs",
        post(
            |Query(query): Query<BTreeMap<String, String>>, Json(body): Json<Value>| async move {
                if query.get("kind").map(String::as_str) != Some("orders")
                    || body != json!({"range":"month"})
                {
                    return Err(StatusCode::BAD_REQUEST);
                }
                Ok(Json(json!({"job":{"id":42}})))
            },
        ),
    );
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    serde_json::from_value(json!({
        "schema":"archway.rest-source/2", "name":"exports", "base_url":format!("http://{addr}/api"),
        "streams":[{
            "name":"report", "primary_key":["id"], "write_disposition":"merge",
            "query_params":{"kind":"orders"}, "headers":{"X-Report":"monthly"},
            "async_job":{
                "submit_path":"/jobs", "submit_method":"POST", "submit_body":{"range":"month"},
                "job_id_path":"job.id", "poll_path":"/jobs/{job_id}", "status_path":"job.state",
                "done_values":["done"], "failed_values":["failed"], "download_url_path":"result.url",
                "format":format, "poll_interval_ms":1, "max_polls":2
            }
        }]
    })).unwrap()
}

#[tokio::test]
async fn downloads_json_ndjson_and_csv_after_polling() {
    for (format, payload, expected) in [
        (
            "json",
            r#"{"data":[{"id":"01","note":"first"},{"id":"02","note":"second"}]}"#,
            "first",
        ),
        (
            "ndjson",
            "{\"id\":\"01\",\"note\":\"first\"}\r\n\n{\"id\":\"02\",\"note\":\"second\"}",
            "first",
        ),
        (
            "csv",
            "id,note\r\n01,\"quoted, \"\"text\"\"\r\nnext line\"\r\n02,second\r\n",
            "quoted, \"text\"\r\nnext line",
        ),
    ] {
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let poll = get(move |headers: HeaderMap| {
            let first = count.fetch_add(1, Ordering::SeqCst) == 0;
            async move {
                if first {
                    return Json(json!({"job":{"state":"pending"}}));
                }
                let url = match format {
                    "json" => format!(
                        "http://{}/api/results/42",
                        headers["host"].to_str().unwrap()
                    ),
                    "ndjson" => "/api/results/42".into(),
                    _ => String::new(),
                };
                Json(json!({"job":{"state":"done"}, "result":{"url":url}}))
            }
        });
        let router = Router::new().route("/api/jobs/42", poll).route(
            "/api/results/42",
            get(move |headers: HeaderMap| async move {
                if headers.get("x-report").is_some_and(|h| h == "monthly") {
                    Ok(payload)
                } else {
                    Err(StatusCode::BAD_REQUEST)
                }
            }),
        );
        let mut spec = source(router, format).await;
        if format == "json" {
            spec.streams[0].records_path = "data".into();
        } else if format == "csv" {
            let job = spec.streams[0].async_job.as_mut().unwrap();
            job.download_url_path = None;
            job.download_path = Some("/results/{job_id}".into());
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("export.duckdb");
        let receipt =
            RestSourceExecutor::sync(&spec, &BTreeMap::new(), &path, "reports", options())
                .await
                .unwrap();
        assert_eq!(polls.load(Ordering::SeqCst), 2);
        assert_eq!(
            (
                receipt.requests_made,
                receipt.pages_fetched,
                receipt.rows_loaded
            ),
            (4, 1, 2)
        );
        let db = Connection::open(path).unwrap();
        let rows: (String, String) = db.query_row(
            "SELECT min(note) FILTER (WHERE id='01'), min(note) FILTER (WHERE id='02') FROM reports.report",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(rows, (expected.into(), "second".into()));
    }
}

#[tokio::test]
async fn get_submission_uses_initial_cursor_and_escapes_job_id() {
    let router = Router::new()
        .route(
            "/api/start",
            get(|Query(query): Query<BTreeMap<String, String>>| async move {
                if query.get("since").is_none_or(|value| value != "100") {
                    return Err(StatusCode::BAD_REQUEST);
                }
                Ok(Json(json!({"job":{"id":"a/b?x=1"}})))
            }),
        )
        .route(
            "/api/jobs/{id}",
            get(|Path(id): Path<String>| async move {
                if id != "a/b?x=1" {
                    return Err(StatusCode::BAD_REQUEST);
                }
                Ok(Json(
                    json!({"job":{"state":"done"}, "result":{"url":"/download"}}),
                ))
            }),
        )
        .route(
            "/download",
            get(|| async { Json(json!([{"id":1,"modified":123}])) }),
        );
    let mut spec = source(router, "json").await;
    let stream = &mut spec.streams[0];
    stream.incremental = Some(serde_json::from_value(json!({
        "cursor_field":"modified", "cursor_param":"since", "initial_value":"100", "cursor_format":"epoch_seconds"
    })).unwrap());
    let job = stream.async_job.as_mut().unwrap();
    job.submit_method = HttpMethod::Get;
    job.submit_path = "/start".into();
    job.submit_body = None;
    let receipt = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options())
        .await
        .unwrap();
    assert_eq!((receipt.records_found, receipt.requests_made), (1, 3));
}

#[tokio::test]
async fn refuses_failed_jobs_exhausted_polls_and_cross_origin_downloads() {
    for (state, expected_polls, expected_error) in [
        ("failed", 1, "async job failed"),
        ("pending", 2, "async job poll limit exceeded"),
        ("done", 1, "cross-origin job download"),
    ] {
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let router = Router::new().route("/api/jobs/42", get(move || {
            count.fetch_add(1, Ordering::SeqCst);
            async move {
                Json(json!({"job":{"state":state}, "result":{"url":"http://127.0.0.1:1/data?example=private"}}))
            }
        }));
        let spec = source(router, "json").await;
        let err = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options())
            .await
            .unwrap_err();
        assert!(matches!(err, RestError::Response(message) if message == expected_error));
        assert_eq!(polls.load(Ordering::SeqCst), expected_polls);
    }
}

#[tokio::test]
async fn deadline_interrupts_a_poll() {
    let router = Router::new().route(
        "/api/jobs/42",
        get(|| async { std::future::pending::<String>().await }),
    );
    let mut spec = source(router, "json").await;
    spec.streams[0].async_job.as_mut().unwrap().timeout_seconds = Some(1);
    let result = tokio::time::timeout(
        Duration::from_secs(4),
        RestSourceExecutor::probe(&spec, &BTreeMap::new(), options()),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(RestError::Response("async job timed out"))
    ));
}

#[tokio::test]
async fn refuses_malformed_rows_and_oversized_downloads() {
    for (format, payload) in [
        ("csv", "id,id\n1,2"),
        ("csv", "id,note\n1,\"unterminated"),
        ("csv", "id,note\n1,\"invalid\"suffix"),
        ("csv", "id,note\n1"),
        ("ndjson", "{\"id\":1}\nnot-json"),
        ("ndjson", "{\"id\":1}\n42"),
        (
            "csv",
            "id\n1234567890123456789012345678901234567890123456789012345678901234567890",
        ),
    ] {
        let router = Router::new()
            .route(
                "/api/jobs/42",
                get(|| async {
                    Json(json!({"job":{"state":"done"}, "result":{"url":"/download"}}))
                }),
            )
            .route("/download", get(move || async move { payload }));
        let spec = source(router, format).await;
        let opts = ExecutionOptions {
            max_async_download_bytes: 64,
            ..options()
        };
        let err = RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts)
            .await
            .unwrap_err();
        if payload.len() > 64 {
            assert!(matches!(
                err,
                RestError::Response("response exceeds byte limit")
            ));
        } else {
            assert!(
                matches!(err, RestError::Response(reason) if reason != "response exceeds byte limit")
            );
        }
    }
}

/// JSON and CSV exports obey `max_async_download_bytes` like NDJSON: a download under the
/// cap loads even when it exceeds the per-page response cap, and one over it is refused.
#[tokio::test]
async fn json_and_csv_downloads_obey_the_async_download_cap() {
    const MIB: usize = 1024 * 1024;
    let note = "x".repeat(1000);
    for format in ["json", "csv"] {
        for (rows, fits) in [(700, true), (1100, false)] {
            let payload = if format == "json" {
                let data: Vec<Value> = (0..rows)
                    .map(|id| json!({"id": id.to_string(), "note": note}))
                    .collect();
                json!({"data": data}).to_string()
            } else {
                let mut csv = String::from("id,note\n");
                for id in 0..rows {
                    csv.push_str(&format!("{id},{note}\n"));
                }
                csv
            };
            assert_eq!(payload.len() <= MIB, fits);
            let router = Router::new()
                .route(
                    "/api/jobs/42",
                    get(|| async {
                        Json(json!({"job":{"state":"done"}, "result":{"url":"/download"}}))
                    }),
                )
                .route("/download", get(move || async move { payload }));
            let mut spec = source(router, format).await;
            if format == "json" {
                spec.streams[0].records_path = "data".into();
            }
            let opts = ExecutionOptions {
                max_response_bytes: 64 * 1024,
                max_async_download_bytes: MIB,
                ..options()
            };
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().canonicalize().unwrap().join("export.duckdb");
            let result =
                RestSourceExecutor::sync(&spec, &BTreeMap::new(), &path, "reports", opts).await;
            if fits {
                assert_eq!(result.unwrap().rows_loaded, rows, "{format}");
            } else {
                assert!(
                    matches!(
                        result,
                        Err(RestError::Response("response exceeds byte limit"))
                    ),
                    "{format}"
                );
            }
        }
    }
}

async fn bulk_source(url: Option<String>, failure: Option<&'static str>) -> RestSourceSpec {
    const START: &str = r#"mutation Start {
        bulkOperationRunQuery(query: """{ orders { edges { node { id lineItems { edges { node { id } } } refunds { id __typename } } } } }""") {
            bulkOperation { id } userErrors { message }
        }
    }"#;
    let poll = if matches!(
        failure,
        Some("missing_count" | "missing_root" | "null_root")
    ) {
        "query Status($id: ID!) { node(id: $id) { ... on BulkOperation { status objectCount rootObjectCount url } } }"
    } else {
        "query Status($id: ID!) { node(id: $id) { ... on BulkOperation { status url } } }"
    };
    const ID: &str = "gid://shopify/BulkOperation/1";
    let calls = Arc::new(AtomicUsize::new(0));
    let handler = post(move |headers: HeaderMap, Json(body): Json<Value>| {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        let url = url.clone();
        async move {
            if !["x-shopify-access-token", "x-scope", "x-report"]
                .iter()
                .all(|h| headers.contains_key(*h))
            {
                return Err(StatusCode::UNAUTHORIZED);
            }
            if call == 0 {
                if body["query"] != START {
                    return Err(StatusCode::BAD_REQUEST);
                }
                let errors = if failure == Some("user") {
                    json!([{"message":"rejected"}])
                } else {
                    json!([])
                };
                let mut response = json!({"data":{"bulkOperationRunQuery":{"bulkOperation":{"id": ID},"userErrors":errors}}});
                if failure == Some("submit") {
                    response["errors"] = json!([{"message":"invalid"}]);
                }
                return Ok(Json(response));
            }
            if body != json!({"query":poll,"variables":{"id":ID}}) {
                return Err(StatusCode::BAD_REQUEST);
            }
            if failure == Some("poll") {
                return Ok(Json(
                    json!({"errors":[{}],"data":{"node":{"status":"COMPLETED","url":null}}}),
                ));
            }
            if failure == Some("throttle") && call == 1 {
                return Ok(Json(
                    json!({"errors":[{"extensions":{"code":"THROTTLED"}}]}),
                ));
            }
            let status = if call == 1 { "RUNNING" } else { "COMPLETED" };
            let mut node = json!({"status":status,"url":url});
            if url.is_none() {
                node["objectCount"] = json!("0");
            } else if failure == Some("missing_count") {
                node["rootObjectCount"] = json!("1");
            } else if matches!(failure, Some("missing_root" | "null_root")) {
                node["objectCount"] = json!("1");
                if failure == Some("null_root") {
                    node["rootObjectCount"] = Value::Null;
                }
            }
            Ok(Json(json!({"data":{"node":node}})))
        }
    });
    let router = Router::new()
        .route("/api/graphql", handler)
        .route("/download", get(|| async { r#"{"id":"o1"}"# }));
    let mut spec = source(router, "ndjson").await;
    spec.default_headers
        .insert("X-Scope".into(), "orders".into());
    spec.auth = serde_json::from_value(
        json!({"type":"api_key_header","header":"X-Shopify-Access-Token","env":"ACCESS"}),
    )
    .unwrap();
    let stream = &mut spec.streams[0];
    stream.name = "orders".into();
    stream.async_job = Some(serde_json::from_value(json!({
        "submit_path":"/graphql","submit_method":"POST","submit_body":{"query":START},
        "job_id_path":"data.bulkOperationRunQuery.bulkOperation.id",
        "submit_errors_path":"data.bulkOperationRunQuery.userErrors",
        "poll_path":"/graphql","poll_method":"POST","poll_body":{"query":poll,"variables":{"id":"{{job_id}}"}},
        "status_path":"data.node.status","done_values":["COMPLETED"],"failed_values":["FAILED"],
        "download_url_path":"data.node.url","allowed_download_hosts":["127.0.0.1"],
        "allow_empty_download":true,"format":"ndjson","ndjson_parent_id_field":"__parentId",
        "poll_interval_ms":1,"max_polls":2
    })).unwrap());
    stream.projection = Some(serde_json::from_value(json!({})).unwrap());
    stream.column_map.insert("id".into(), "id".into());
    stream.child_tables = serde_json::from_value(json!([
        {"name":"order_line_items","array_path":"lineItems.nodes","ndjson_id_prefix":"gid://shopify/LineItem/",
        "primary_key":["id"],"parent_fk_column":"order_id","column_map":{"id":"id"}},
        {"name":"refunds","array_path":"refunds","ndjson_type_field":"__typename","ndjson_type_value":"Refund",
        "primary_key":["id"],"parent_fk_column":"order_id","column_map":{"id":"id"}}
    ])).unwrap();
    spec
}

fn bulk_env() -> BTreeMap<String, String> {
    BTreeMap::from([("ACCESS".into(), "test_placeholder".into())])
}

#[tokio::test]
async fn bulk_rejects_missing_requested_object_count_even_with_matching_root_count() {
    let spec = bulk_source(Some("/download".into()), Some("missing_count")).await;
    let result = RestSourceExecutor::probe(&spec, &bulk_env(), options()).await;
    assert!(matches!(
        result,
        Err(RestError::Response("bulk object count mismatch"))
    ));
}

#[tokio::test]
async fn bulk_rejects_missing_or_null_requested_root_count() {
    for failure in ["missing_root", "null_root"] {
        let spec = bulk_source(Some("/download".into()), Some(failure)).await;
        let result = RestSourceExecutor::probe(&spec, &bulk_env(), options()).await;
        assert!(
            matches!(
                result,
                Err(RestError::Response("bulk root object count mismatch"))
            ),
            "{failure} {result:?}"
        );
    }
}

#[tokio::test]
async fn bulk_download_is_anonymous_and_reassembles_depth_first_children() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/export", listener.local_addr().unwrap());
    let storage = Router::new().route(
        "/export",
        get(|headers: HeaderMap| async move {
            if [
                "x-shopify-access-token",
                "authorization",
                "x-report",
                "x-scope",
            ]
            .iter()
            .any(|h| headers.contains_key(*h))
            {
                return Err(StatusCode::FORBIDDEN);
            }
            Ok(r#"{"id":"o1"}
{"id":"gid://shopify/LineItem/1","__parentId":"o1"}
{"id":"nested","__typename":"Refund","__parentId":"gid://shopify/LineItem/1"}
{"id":"gid://shopify/LineItem/2","__parentId":"o1"}
{"id":"r1","__typename":"Refund","__parentId":"o1"}
{"id":"o2"}
{"id":"gid://shopify/LineItem/3","__parentId":"o2"}"#)
        }),
    );
    tokio::spawn(async move { axum::serve(listener, storage).await.unwrap() });
    let spec = bulk_source(Some(url), None).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("bulk.duckdb");
    let receipt = RestSourceExecutor::sync(&spec, &bulk_env(), &path, "reports", options())
        .await
        .unwrap();
    assert_eq!(
        (
            receipt.rows_loaded,
            receipt.requests_made,
            receipt.pages_fetched
        ),
        (2, 4, 1)
    );
    let db = Connection::open(path).unwrap();
    let rows: (i64, i64, String) = db
        .query_row(
            "SELECT count(*) FILTER (WHERE order_id='o1'), count(*) FILTER (WHERE order_id='o2'),
        (SELECT order_id FROM reports.refunds WHERE id='r1') FROM reports.order_line_items",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(rows, (2, 1, "o1".into()));
    let mut statement = db
        .prepare("SELECT _archway_raw_json FROM reports.orders ORDER BY id")
        .unwrap();
    let raw: Vec<Value> = statement
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
        .collect();
    assert_eq!(
        raw[0]["lineItems"]["nodes"][0]["refunds"][0]["id"],
        "nested"
    );
    assert_eq!(raw[1]["refunds"], json!([]));
}

#[tokio::test]
async fn empty_bulk_download_and_graphql_job_errors_are_distinct() {
    for failure in [
        None,
        Some("throttle"),
        Some("submit"),
        Some("user"),
        Some("poll"),
    ] {
        let spec = bulk_source(None, failure).await;
        let result = RestSourceExecutor::probe(
            &spec,
            &bulk_env(),
            ExecutionOptions {
                max_retry_wait_ms: 1,
                ..options()
            },
        )
        .await;
        match failure {
            Some("submit" | "user") => assert!(matches!(
                result,
                Err(RestError::Response("async job submission failed"))
            )),
            Some("poll") => assert!(matches!(
                result,
                Err(RestError::Response("async job poll failed"))
            )),
            _ => {
                let report = result.unwrap();
                assert_eq!((report.records_found, report.requests_made), (0, 3));
            }
        }
    }
    let mut spec = bulk_source(None, None).await;
    spec.streams[0]
        .async_job
        .as_mut()
        .unwrap()
        .allow_empty_download = false;
    assert!(matches!(
        RestSourceExecutor::probe(&spec, &bulk_env(), options()).await,
        Err(RestError::Response("missing job download URL"))
    ));
}

async fn ndjson_source(payload: String) -> RestSourceSpec {
    let router = Router::new()
        .route(
            "/api/jobs/42",
            get(|| async { Json(json!({"job":{"state":"done"}, "result":{"url":"/download"}})) }),
        )
        .route("/download", get(move || async move { payload }));
    source(router, "ndjson").await
}

async fn accept_download(listener: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    use tokio::io::{AsyncBufReadExt, BufReader};

    let (mut socket, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(&mut socket);
    let mut line = String::new();
    while reader.read_line(&mut line).await.unwrap() > 2 {
        line.clear();
    }
    socket
}

async fn slow_export(format: &str, gap_ms: u64) -> RestSourceSpec {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/export", listener.local_addr().unwrap());
    let router = Router::new().route(
        "/api/jobs/42",
        get(move || async move { Json(json!({"job":{"state":"done"}, "result":{"url":url}})) }),
    );
    let mut spec = source(router, format).await;
    let job = spec.streams[0].async_job.as_mut().unwrap();
    job.allowed_download_hosts = vec!["127.0.0.1".into()];
    job.timeout_seconds = Some(5);
    let (first, chunk) = if format == "json" {
        ("[{\"id\":1}]", "\n")
    } else {
        ("{\"id\":1}\n", "{\"id\":2}\n")
    };
    tokio::spawn(async move {
        let mut socket = accept_download(&listener).await;
        let response = format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{first}");
        socket.write_all(response.as_bytes()).await.unwrap();
        for _ in 0..9 {
            tokio::time::sleep(Duration::from_millis(gap_ms)).await;
            if socket.write_all(chunk.as_bytes()).await.is_err() {
                break;
            }
        }
    });
    spec
}

#[tokio::test]
async fn active_ndjson_download_can_outlive_the_request_timeout() {
    let opts = ExecutionOptions {
        request_timeout_ms: 200,
        max_retries: 0,
        ..options()
    };
    let spec = slow_export("ndjson", 50).await;
    let report = RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts)
        .await
        .unwrap();
    assert_eq!((report.records_found, report.requests_made), (10, 3));

    // Buffered responses still have a total timeout. A stalled stream has a read timeout.
    for (format, gap_ms) in [("json", 50), ("json", 500), ("ndjson", 500)] {
        let spec = slow_export(format, gap_ms).await;
        let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts).await;
        assert!(
            matches!(result, Err(RestError::Transport)),
            "{format} {gap_ms}"
        );
    }
}

#[tokio::test]
async fn ndjson_limit_commits_before_the_next_chunk() {
    let mut spec = slow_export("ndjson", 500).await;
    spec.streams[0].max_records = Some(1);
    let opts = ExecutionOptions {
        request_timeout_ms: 200,
        max_retries: 0,
        ..options()
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("limited.duckdb");
    let receipt = RestSourceExecutor::sync(&spec, &BTreeMap::new(), &path, "reports", opts)
        .await
        .unwrap();
    assert_eq!(
        (
            receipt.pages_fetched,
            receipt.rows_loaded,
            receipt.requests_made
        ),
        (1, 1, 3)
    );
    assert!(receipt.streams[0].truncated);
}

#[tokio::test]
async fn ndjson_limit_at_known_end_is_complete() {
    for ending in ["", "\n"] {
        let mut spec = ndjson_source(format!("{{\"id\":1}}{ending}")).await;
        spec.streams[0].max_records = Some(1);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("complete.duckdb");
        let receipt =
            RestSourceExecutor::sync(&spec, &BTreeMap::new(), &path, "reports", options())
                .await
                .unwrap();
        assert_eq!(receipt.rows_loaded, 1);
        assert!(!receipt.streams[0].truncated);
    }
}

#[tokio::test]
async fn ndjson_batches_share_one_page_and_one_record_budget() {
    let payload: String = (0..2003).map(|id| format!("{{\"id\":{id}}}\n")).collect();
    let mut spec = ndjson_source(payload.clone()).await;
    let opts = ExecutionOptions {
        max_response_bytes: 128,
        max_async_download_bytes: payload.len(),
        ..options()
    };
    let report = RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts)
        .await
        .unwrap();
    assert_eq!(report.records_found, 2003);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("batches.duckdb");
    spec.streams[0].max_records = Some(1001);
    let receipt = RestSourceExecutor::sync(&spec, &BTreeMap::new(), &path, "reports", opts)
        .await
        .unwrap();
    assert_eq!((receipt.pages_fetched, receipt.rows_loaded), (1, 1001));
    assert!(receipt.streams[0].truncated);
    let error = RestSourceExecutor::probe(
        &spec,
        &BTreeMap::new(),
        ExecutionOptions {
            max_async_download_bytes: payload.len() - 1,
            ..opts
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error,
        RestError::Response("response exceeds byte limit")
    ));
}

#[tokio::test]
async fn malformed_tail_rolls_back_already_streamed_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("rollback.duckdb");
    let first = ndjson_source(r#"{"id":42}"#.into()).await;
    RestSourceExecutor::sync(&first, &BTreeMap::new(), &path, "reports", options())
        .await
        .unwrap();
    let mut payload: String = (0..1000).map(|id| format!("{{\"id\":{id}}}\n")).collect();
    payload.push_str("invalid");
    let mut second = ndjson_source(payload).await;
    let result =
        RestSourceExecutor::sync(&second, &BTreeMap::new(), &path, "reports", options()).await;
    assert!(matches!(
        result,
        Err(RestError::Response("invalid JSON response"))
    ));
    let db = Connection::open(path).unwrap();
    let rows: (i64, i64) = db
        .query_row("SELECT count(*), min(id) FROM reports.report", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(rows, (1, 42));

    second.streams[0].max_records = Some(1000);
    let report = RestSourceExecutor::probe(&second, &BTreeMap::new(), options())
        .await
        .unwrap();
    assert_eq!(report.records_found, 1000);
}

#[tokio::test]
async fn ndjson_limits_lines_and_rejects_orphans() {
    let spec = ndjson_source(" ".repeat(4 * 1024 * 1024 + 1)).await;
    assert!(matches!(
        RestSourceExecutor::probe(&spec, &BTreeMap::new(), options()).await,
        Err(RestError::Response("NDJSON line exceeds byte limit"))
    ));
    let mut spec = ndjson_source(r#"{"id":1,"__parentId":2}"#.into()).await;
    spec.streams[0]
        .async_job
        .as_mut()
        .unwrap()
        .ndjson_parent_id_field = Some("__parentId".into());
    assert!(matches!(
        RestSourceExecutor::probe(&spec, &BTreeMap::new(), options()).await,
        Err(RestError::Response("unknown NDJSON parent"))
    ));
}

async fn parented_source(payload: String) -> RestSourceSpec {
    let mut spec = ndjson_source(payload).await;
    let stream = &mut spec.streams[0];
    stream.async_job.as_mut().unwrap().ndjson_parent_id_field = Some("__parentId".into());
    stream.projection = Some(serde_json::from_value(json!({})).unwrap());
    stream.column_map.insert("id".into(), "id".into());
    stream.child_tables = ["lines", "refunds", "refund_lines"].into_iter().map(|name| {
        serde_json::from_value(json!({
            "name": name, "array_path": name, "ndjson_type_field": "kind", "ndjson_type_value": name,
            "primary_key": ["id"], "parent_fk_column": "order_id", "column_map": {"id":"id"}
        })).unwrap()
    }).collect();
    spec
}

#[tokio::test]
async fn bulk_grouped_interleaved_and_children_first_converge() {
    let a = json!({"id":"a"});
    let b = json!({"id":"b"});
    let line_a = json!({"id":"la","kind":"lines","__parentId":"a"});
    let line_a2 = json!({"id":"la2","kind":"lines","__parentId":"a"});
    let line_b = json!({"id":"lb","kind":"lines","__parentId":"b"});
    let refund = json!({"id":"r","kind":"refunds","__parentId":"a"});
    let refund_line = json!({"id":"rl","kind":"refund_lines","__parentId":"r"});
    let expected = vec![
        json!({"id":"a","lines":[line_a,line_a2],"refunds":[{
            "id":"r","kind":"refunds","__parentId":"a","refund_lines":[refund_line]
        }],"refund_lines":[]}),
        json!({"id":"b","lines":[line_b],"refunds":[],"refund_lines":[]}),
    ];
    for records in [
        [&a, &line_a, &line_a2, &refund, &refund_line, &b, &line_b],
        [&a, &b, &line_a, &line_b, &refund_line, &line_a2, &refund],
        [&refund_line, &line_b, &line_a, &refund, &line_a2, &b, &a],
    ] {
        let payload = records.map(Value::to_string).join("\n");
        let spec = parented_source(payload).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("bulk.duckdb");
        let receipt =
            RestSourceExecutor::sync(&spec, &BTreeMap::new(), &path, "reports", options())
                .await
                .unwrap();
        assert_eq!(receipt.rows_loaded, 2);
        assert!(!receipt.streams[0].truncated);
        let db = Connection::open(path).unwrap();
        let raw: Vec<Value> = db
            .prepare("SELECT _archway_raw_json FROM reports.report ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|r| serde_json::from_str(&r.unwrap()).unwrap())
            .collect();
        assert_eq!(raw, expected);
        let mut statement = db
            .prepare(
                "SELECT id, order_id FROM reports.lines
             UNION ALL SELECT id, order_id FROM reports.refunds ORDER BY id",
            )
            .unwrap();
        let children: Vec<(String, String)> = statement
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<duckdb::Result<_>>()
            .unwrap();
        assert_eq!(
            children,
            [
                ("la".into(), "a".into()),
                ("la2".into(), "a".into()),
                ("lb".into(), "b".into()),
                ("r".into(), "a".into())
            ]
        );
    }
}

#[tokio::test]
async fn bulk_cap_follows_root_arrival_and_keeps_late_children() {
    let mut payload: String = (0..1002)
        .rev()
        .map(|id| format!("{{\"id\":{id}}}\n"))
        .collect();
    payload.push_str(r#"{"id":"last","kind":"lines","__parentId":1001}"#);
    let mut spec = parented_source(payload).await;
    for (cap, truncated) in [(1000, true), (1001, true), (1002, false)] {
        spec.streams[0].max_records = Some(cap);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("bulk.duckdb");
        let receipt =
            RestSourceExecutor::sync(&spec, &BTreeMap::new(), &path, "reports", options())
                .await
                .unwrap();
        assert_eq!(
            (receipt.rows_loaded, receipt.streams[0].truncated),
            (cap, truncated)
        );
        let db = Connection::open(path).unwrap();
        let (first_id, child_parent): (i64, i64) = db.query_row(
            "SELECT min(CAST(id AS BIGINT)), (SELECT CAST(order_id AS BIGINT) FROM reports.lines WHERE id='last') FROM reports.report",
            [], |r| Ok((r.get(0)?, r.get(1)?))
        ).unwrap();
        assert_eq!((first_id, child_parent), (1002 - cap as i64, 1001));
    }
}

#[tokio::test]
async fn bulk_validates_the_entire_parent_graph_before_applying_caps() {
    let child =
        |id: u32, parent: u32| json!({"id":id, "kind":"lines", "__parentId":parent}).to_string();
    for (children, error) in [
        (vec![child(10, 11)], "unknown NDJSON parent"),
        (vec![child(10, 10)], "cycle in NDJSON parents"),
        (
            vec![child(10, 11), child(11, 10)],
            "cycle in NDJSON parents",
        ),
        (
            (2..68).rev().map(|id| child(id, id - 1)).collect(),
            "NDJSON nesting limit exceeded",
        ),
        (
            vec![
                r#"{"id":"1"}"#.into(),
                child(10, 12),
                r#"{"id":"12"}"#.into(),
            ],
            "unknown NDJSON parent",
        ),
        (
            vec![r#"{"id":1}"#.into(), child(10, 1)],
            "ambiguous NDJSON parent",
        ),
    ] {
        let mut spec = parented_source(format!(
            "{{\"id\":0}}\n{{\"id\":1}}\n{}",
            children.join("\n")
        ))
        .await;
        spec.streams[0].max_records = Some(1);
        let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options()).await;
        assert!(
            matches!(result, Err(RestError::Response(reason)) if reason == error),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn bulk_bounds_line_count_and_assembled_tree_size() {
    let opts = ExecutionOptions {
        max_async_download_bytes: 32 * 1024 * 1024,
        ..options()
    };
    for (payload, error) in [
        ("\n".repeat(1_000_001), "NDJSON line count limit exceeded"),
        (
            format!(r#"{{"id":1,"values":[{}null]}}"#, "null,".repeat(650_000)),
            "NDJSON root exceeds memory limit",
        ),
    ] {
        let spec = parented_source(payload).await;
        let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts).await;
        assert!(
            matches!(result, Err(RestError::Response(reason)) if reason == error),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn bulk_line_budget_scales_past_one_million_records() {
    use std::fmt::Write;

    let mut payload = String::new();
    for order in 0..1000 {
        writeln!(payload, "{{\"id\":{order}}}").unwrap();
        for item in 0..1000 {
            let id = 1000 + order * 1000 + item;
            writeln!(
                payload,
                "{{\"id\":{id},\"__parentId\":{order},\"kind\":\"lines\"}}"
            )
            .unwrap();
        }
    }
    let mut spec = parented_source(payload).await;
    spec.streams[0].max_records = Some(1);
    let small = ExecutionOptions {
        max_async_download_bytes: 64_000_000,
        ..options()
    };
    assert!(matches!(
        RestSourceExecutor::probe(&spec, &BTreeMap::new(), small).await,
        Err(RestError::Response("NDJSON line count limit exceeded"))
    ));
    let report = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options())
        .await
        .unwrap();
    assert_eq!(report.records_found, 1);
}

#[tokio::test]
async fn bulk_index_budget_counts_records_and_encoded_ids() {
    let opts = ExecutionOptions {
        max_async_download_bytes: 256 * 1024,
        ..options()
    };
    for prefix in ["", "order-"] {
        let payload = (0..6200)
            .map(|id| format!("{{\"id\":\"{prefix}{id}\"}}\n"))
            .collect();
        let mut spec = parented_source(payload).await;
        spec.streams[0].max_records = Some(1);
        let report = RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts).await;
        if prefix.is_empty() {
            assert_eq!(report.unwrap().records_found, 1);
        } else {
            assert!(matches!(
                report,
                Err(RestError::Response(
                    "NDJSON record index exceeds byte limit"
                ))
            ));
        }
    }
}

#[tokio::test]
async fn interrupted_bulk_download_only_retries_before_emitting_rows() {
    use tokio::io::AsyncWriteExt;

    for (parented, full_batch) in [(true, false), (true, true), (false, true)] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/export", listener.local_addr().unwrap());
        let mut spec = bulk_source(Some(url), None).await;
        if !parented {
            spec.streams[0].child_tables.clear();
            spec.streams[0]
                .async_job
                .as_mut()
                .unwrap()
                .ndjson_parent_id_field = None;
        }
        let attempts = Arc::new(AtomicUsize::new(0));
        let calls = attempts.clone();
        let server = tokio::spawn(async move {
            let payload: String = (0..1001).map(|id| format!("{{\"id\":{id}}}\n")).collect();
            loop {
                let mut socket = accept_download(&listener).await;
                let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                let body = if first && !full_batch { "{" } else { &payload };
                let length = payload.len() + usize::from(first);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {length}\r\n\r\n{body}"
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let result = RestSourceExecutor::probe(
            &spec,
            &bulk_env(),
            ExecutionOptions {
                max_retry_wait_ms: 1,
                ..options()
            },
        )
        .await;
        server.abort();
        if !parented && full_batch {
            assert!(matches!(
                result,
                Err(RestError::Response("interrupted NDJSON download"))
            ));
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(result.unwrap().records_found, 1001);
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
        }
    }
}

#[tokio::test]
async fn bulk_requires_exact_download_and_root_counts_before_applying_caps() {
    const RECORDS: &str = r#"{"id":"l","kind":"lines","__parentId":"b"}
{"id":"a"}
{"id":"b"}"#;
    for (payload, counts, expected) in [
        (
            Some(RECORDS),
            json!({"objectCount":"3","rootObjectCount":2}),
            true,
        ),
        (Some(RECORDS), json!({"objectCount":4}), false),
        (Some(RECORDS), json!({"rootObjectCount":"1"}), false),
        (
            Some(RECORDS),
            json!({"objectCount":3,"rootObjectCount":-1}),
            false,
        ),
        (Some(""), json!({"objectCount":"1"}), false),
        (Some(""), json!({"objectCount":"0"}), true),
        (None, json!({"objectCount":"1"}), false),
        (None, json!({"objectCount":"0","rootObjectCount":1}), false),
        (None, json!({"objectCount":null}), false),
        (None, json!({"rootObjectCount":"0"}), false),
        (None, json!({}), false),
        (None, json!({"objectCount":0}), true),
    ] {
        let mut node = counts.clone();
        node["state"] = json!("done");
        node["url"] = json!(payload.map(|_| "/download"));
        let router = Router::new()
            .route(
                "/api/jobs/42",
                get(move || async move { Json(json!({"job":node})) }),
            )
            .route(
                "/download",
                get(move || async move { payload.unwrap_or("") }),
            );
        let mut spec = source(router, "ndjson").await;
        let stream = &mut spec.streams[0];
        stream.max_records = Some(1);
        let job = stream.async_job.as_mut().unwrap();
        job.download_url_path = Some("job.url".into());
        job.allow_empty_download = true;
        job.ndjson_parent_id_field = Some("__parentId".into());
        stream.child_tables = serde_json::from_value(json!([{
            "name":"lines","array_path":"lines","primary_key":["id"],"parent_fk_column":"order_id"
        }]))
        .unwrap();
        let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options()).await;
        if expected {
            assert_eq!(
                result.unwrap().records_found,
                u64::from(payload == Some(RECORDS))
            );
        } else {
            assert!(
                matches!(
                    result,
                    Err(RestError::Response("bulk object count mismatch"))
                ),
                "{counts} {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn counted_flat_download_checks_records_past_the_root_limit() {
    for (count, explicit, success) in [
        (2, None, true),
        (3, None, false),
        (2, Some(2), true),
        (2, Some(3), false),
        (3, Some(2), false),
    ] {
        let router = Router::new()
            .route(
                "/api/jobs/42",
                get(move || async move {
                    Json(json!({"job":{"state":"done", "url":"/download", "objectCount":count}, "exported":explicit}))
                }),
            )
            .route("/download", get(|| async { "{\"id\":1}\n{\"id\":2}" }));
        let mut spec = source(router, "ndjson").await;
        let stream = &mut spec.streams[0];
        stream.max_records = Some(1);
        let job = stream.async_job.as_mut().unwrap();
        job.download_url_path = Some("job.url".into());
        job.object_count_path = explicit.map(|_| "exported".into());
        let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options()).await;
        if success {
            assert_eq!(result.unwrap().records_found, 1);
        } else {
            assert!(
                matches!(
                    result,
                    Err(RestError::Response("bulk object count mismatch"))
                ),
                "{result:?}"
            );
        }
    }
}

#[test]
fn shopify_bulk_declares_both_poll_count_paths() {
    let pack = archway_data_rest::generate_erd_pack("shopify_bulk").unwrap();
    let job = pack.spec.streams[0].async_job.as_ref().unwrap();
    assert_eq!(
        job.object_count_path.as_deref(),
        Some("data.node.objectCount")
    );
    assert_eq!(
        job.root_object_count_path.as_deref(),
        Some("data.node.rootObjectCount")
    );
}

#[tokio::test]
async fn explicit_counts_check_all_download_formats_before_record_caps() {
    for (format, payload, roots) in [
        ("json", r#"{"data":[{"id":1},{"id":2}]}"#, 2),
        ("csv", "id\n1\n2\n", 2),
        ("ndjson", "{\"id\":1}\n{\"id\":2,\"parent\":1}", 1),
    ] {
        for (counts, success) in [
            (json!({"total":"2","roots":roots}), true),
            (json!({"total":3,"roots":roots}), false),
            (json!({"total":2,"roots":roots+1}), false),
            (json!({"roots":roots}), false),
            (json!({"total":2}), false),
            (json!({"total":null,"roots":roots}), false),
            (json!({"total":"2","roots":"-1"}), false),
            (json!({"total":"18446744073709551616","roots":roots}), false),
        ] {
            let poll =
                json!({"job":{"state":"done"}, "result":{"url":"/download", "stats":counts}});
            let router = Router::new()
                .route("/api/jobs/42", get(move || async move { Json(poll) }))
                .route("/download", get(move || async move { payload }));
            let mut spec = source(router, format).await;
            let stream = &mut spec.streams[0];
            stream.max_records = Some(1);
            let job = stream.async_job.as_mut().unwrap();
            job.object_count_path = Some("result.stats.total".into());
            job.root_object_count_path = Some("result.stats.roots".into());
            if format == "json" {
                stream.records_path = "data".into();
            } else if format == "ndjson" {
                job.ndjson_parent_id_field = Some("parent".into());
                stream.child_tables = serde_json::from_value(json!([{
                    "name":"lines","array_path":"lines","primary_key":["id"],"parent_fk_column":"order_id"
                }])).unwrap();
            }
            let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options()).await;
            if success {
                assert_eq!(result.unwrap().records_found, roots);
            } else {
                assert!(
                    matches!(
                        result,
                        Err(RestError::Response("bulk object count mismatch"))
                    ),
                    "{format} {counts} {result:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn counted_json_validates_the_entire_download_before_emitting_rows() {
    const FIRST: &str = r#"{"data":[{"id":1}],"next":"/last"}"#;
    const LAST: &str = r#"{"data":[{"id":2}]}"#;
    let size = FIRST.len() + LAST.len();
    let mismatch = Some("bulk object count mismatch");
    for (expected, pages, bytes, error) in [
        (2, 2, size, None),
        (1, 2, size, mismatch),
        (3, 2, size, mismatch),
        (1, 1, size, mismatch),
        (2, 2, size - 1, Some("response exceeds byte limit")),
    ] {
        let poll = json!({"job":{"state":"done"}, "result":{"url":"/first", "count":expected}});
        let router = Router::new()
            .route("/api/jobs/42", get(move || async move { Json(poll) }))
            .route("/first", get(|| async { FIRST }))
            .route("/last", get(|| async { LAST }));
        let mut spec = source(router, "json").await;
        let stream = &mut spec.streams[0];
        stream.async_job.as_mut().unwrap().root_object_count_path = Some("result.count".into());
        stream.records_path = "data".into();
        stream.column_map.insert("id".into(), "id".into());
        stream.projection = Some(archway_data_rest::ProjectionSpec { cursor_field: None });
        stream.pagination = archway_data_rest::PaginationSpec::NextLink {
            link_path: "next".into(),
        };
        stream.max_pages = pages;
        let mut opts = options();
        opts.max_async_download_bytes = bytes;
        let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), opts).await;
        if let Some(error) = error {
            assert!(
                matches!(result, Err(RestError::Response(reason)) if reason == error),
                "{result:?}"
            );
        } else {
            assert_eq!(result.unwrap().records_found, 2);
        }
    }
}

#[tokio::test]
async fn explicit_zero_required_for_missing_download_even_for_buffered_formats() {
    for (total, success) in [(0, true), (1, false)] {
        let router = Router::new().route(
            "/api/jobs/42",
            get(move || async move {
                Json(json!({"job":{"state":"done"}, "result":{"url":null, "total":total}}))
            }),
        );
        let mut spec = source(router, "csv").await;
        let job = spec.streams[0].async_job.as_mut().unwrap();
        job.object_count_path = Some("result.total".into());
        job.allow_empty_download = true;
        let result = RestSourceExecutor::probe(&spec, &BTreeMap::new(), options()).await;
        if success {
            assert_eq!(result.unwrap().records_found, 0);
        } else {
            assert!(matches!(
                result,
                Err(RestError::Response("bulk object count mismatch"))
            ));
        }
    }
}
