use std::collections::BTreeMap;

use archway_data_rest::{ExecutionOptions, RestError, RestSourceExecutor, RestSourceSpec};
use axum::{
    Json, Router,
    extract::{Path, Query},
    routing::{get, post},
};
use duckdb::Connection;
use serde_json::{Value, json};

type Params = BTreeMap<String, String>;

fn options() -> ExecutionOptions {
    ExecutionOptions {
        allow_loopback_http: true,
        ..Default::default()
    }
}

async fn source(router: Router) -> RestSourceSpec {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    serde_json::from_value(json!({
        "schema":"archway.rest-source/2", "name":"example", "base_url":base,
        "streams":[
            {"name":"projects","path":"projects","primary_key":["meta.id"],"write_disposition":"merge"},
            {
                "name":"tasks","path":"projects/{project_id}/tasks","method":"post",
                "parent_stream":{"stream":"projects","parent_key":"meta.id","placeholder":"project_id","inject_field":"project_id"},
                "query_params":{"scope":"in:{project_id}"},
                "body":{"project":"{project_id}","description":"for {{project_id}}","after":"{{after}}"},
                "records_path":"items","primary_key":["project_id","id"],"write_disposition":"merge",
                "incremental":{"cursor_field":"ts","cursor_param":"since","cursor_format":"epoch_seconds"},
                "pagination":{"type":"cursor","param":"after","location":"json_body_placeholder","next_path":"next"}
            }
        ]
    })).unwrap()
}

async fn tasks(
    Path(id): Path<String>,
    Query(q): Query<Params>,
    Json(body): Json<Value>,
) -> Json<Value> {
    assert_eq!(q["scope"], format!("in:{id}"));
    assert_eq!(body["description"], format!("for {id}"));
    let key = if id == "7" {
        json!(7)
    } else {
        json!("a/b?x=1&{{after}}")
    };
    assert_eq!(body["project"], key);
    let ts = q.get("since").map_or(0, |raw| raw.parse::<i64>().unwrap());
    Json(if body["after"].is_null() {
        json!({"items":[{"id":1,"ts":ts+1}],"next":"{project_id}"})
    } else {
        assert_eq!(body["after"], "{project_id}");
        json!({"items":[{"id":2,"ts":ts+2}]})
    })
}

#[tokio::test]
async fn paginates_each_parent_resumes_unfinished_parents_and_only_advances_after_a_complete_window()
 {
    let router = Router::new()
        .route(
            "/api/projects",
            get(|| async { Json(json!([{"meta":{"id":7}},{"meta":{"id":"a/b?x=1&{{after}}"}}])) }),
        )
        .route("/api/projects/{id}/tasks", post(tasks));
    let mut spec = source(router).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("tasks.duckdb");
    // A truncated run leaves a durable worklist: the next run fetches only the parents it
    // did not finish, and keeps the child cursor until a run covers every parent.
    for (parents, pages, records, fetched, cursor, truncated) in [
        (2, 4, None, 4, "2", false),
        (1, 4, None, 2, "2", true),
        (2, 3, None, 2, "2", false),
        (2, 4, Some(2), 2, "2", true),
        (2, 4, Some(4), 2, "2", false),
        (2, 4, Some(4), 4, "4", false),
    ] {
        let stream = &mut spec.streams[1];
        stream.parent_stream.as_mut().unwrap().max_parents = Some(parents);
        stream.max_pages = pages;
        stream.max_records = records;
        let receipt = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
            .await
            .unwrap();
        let child = &receipt.streams[1];
        assert_eq!(child.truncated, truncated);
        assert_eq!(
            (child.rows_loaded, child.requests_made, child.pages_fetched),
            (fetched, fetched, fetched)
        );
        let db = Connection::open(&path).unwrap();
        let state: (String, i64) = db.query_row(
            "SELECT cursor_value,rows_total FROM raw._archway_rest_state WHERE stream_name='tasks'",
            [], |r| Ok((r.get(0)?,r.get(1)?))
        ).unwrap();
        assert_eq!(state, (cursor.into(), 4));
        let keys: Vec<(String, i64)> = db.prepare(
            "SELECT project_id,count(DISTINCT id) FROM raw.tasks GROUP BY project_id ORDER BY project_id"
        ).unwrap().query_map([], |r| Ok((r.get(0)?,r.get(1)?))).unwrap().collect::<duckdb::Result<_>>().unwrap();
        assert_eq!(keys, [("7".into(), 2), ("a/b?x=1&{{after}}".into(), 2)]);
    }
}

async fn three_generations() -> RestSourceSpec {
    let router = Router::new()
        .route(
            "/api/projects",
            get(|Query(q): Query<Params>| async move {
                let ts = q.get("since").map_or(0, |s| s.parse::<i64>().unwrap());
                Json(json!([{"meta":{"id":7},"ts":ts+1}]))
            }),
        )
        .route("/api/projects/{id}/tasks", post(tasks))
        .route(
            "/api/details",
            get(|Query(q): Query<Params>| async move { Json(json!([{"id":q["task"]}])) }),
        );
    let mut spec = source(router).await;
    spec.streams[0].incremental = spec.streams[1].incremental.clone();
    spec.streams.push(
        serde_json::from_value(json!({
            "name":"details", "path":"details", "query_params":{"task":"{key}"},
            "parent_stream":{"stream":"tasks","parent_key":"id","placeholder":"key"}
        }))
        .unwrap(),
    );
    spec
}

#[tokio::test]
async fn failed_final_cursor_update_rolls_back_all_ancestors() {
    let spec = three_generations().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("tasks.duckdb");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE SCHEMA raw;
         CREATE TABLE raw._archway_rest_state (
             stream_name VARCHAR PRIMARY KEY, cursor_value VARCHAR,
             updated_at_utc VARCHAR, rows_total BIGINT,
             CHECK (stream_name != 'tasks' OR cursor_value IS NULL)
         )",
    )
    .unwrap();
    drop(db);
    let result = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options()).await;
    assert!(matches!(result, Err(RestError::Database)));
    let db = Connection::open(&path).unwrap();
    let state: (u64, u64) = db
        .query_row(
            "SELECT count(*), count(cursor_value) FROM raw._archway_rest_state",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, (3, 0));
}

#[tokio::test]
async fn truncated_grandchild_retains_both_ancestor_cursors_until_replay() {
    let mut spec = three_generations().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("tasks.duckdb");
    // Pages are capped per parent, so the shared record budget truncates the grandchild.
    for (records, projects, tasks) in [(None, "1", "2"), (Some(1), "1", "2"), (None, "2", "4")] {
        spec.streams[2].max_records = records;
        let receipt = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
            .await
            .unwrap();
        assert_eq!(receipt.streams[2].truncated, records.is_some());
        let db = Connection::open(&path).unwrap();
        for (name, expected) in [("projects", projects), ("tasks", tasks)] {
            let cursor: String = db
                .query_row(
                    "SELECT cursor_value FROM raw._archway_rest_state WHERE stream_name = ?",
                    [name],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(cursor, expected, "{name}");
        }
    }
}

#[tokio::test]
async fn empty_and_incomplete_parent_lists_do_not_advance_child_state() {
    for (rows, truncated) in [
        (json!([]), false),
        (json!([{"meta":{"id":7}},{"meta":{"id":8}}]), true),
    ] {
        let router = Router::new()
            .route("/api/projects", get(move || async move { Json(rows) }))
            .route("/api/projects/{id}/tasks", post(tasks));
        let mut spec = source(router).await;
        spec.streams[0].max_records = Some(1);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("db");
        let receipt = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
            .await
            .unwrap();
        assert_eq!(receipt.streams[1].truncated, truncated);
        assert_eq!(
            receipt.streams[1].requests_made,
            if truncated { 2 } else { 0 }
        );
        let cursor: Option<String> = Connection::open(&path)
            .unwrap()
            .query_row(
                "SELECT cursor_value FROM raw._archway_rest_state WHERE stream_name='tasks'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(cursor, None);
    }
}

#[tokio::test]
async fn refuses_path_traversal_and_conflicting_injected_values() {
    for (id, expected) in [
        ("..", "invalid path segment"),
        ("other", "parent field collision"),
    ] {
        let router = Router::new()
            .route(
                "/api/projects",
                get(move || async move { Json(json!([{"meta":{"id":id}}])) }),
            )
            .route(
                "/api/projects/{id}/tasks",
                post(|| async { Json(json!({"items":[{"id":1,"project_id":"conflict","ts":1}]})) }),
            );
        let spec = source(router).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("db");
        let err = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
            .await
            .unwrap_err();
        assert!(matches!(err, RestError::Response(msg) if msg==expected));
        let db = Connection::open(&path).unwrap();
        let states: i64 = db
            .query_row("SELECT count(*) FROM raw._archway_rest_state", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(states, 1);
    }
}

#[tokio::test]
async fn downstream_streams_share_parent_keys_but_have_independent_limits() {
    let router = Router::new()
        .route(
            "/api/projects",
            get(|| async { Json(json!([{"meta":{"id":7}},{"meta":{"id":8}}])) }),
        )
        .route("/api/projects/{id}/tasks", post(tasks))
        .route(
            "/api/audit",
            get(|Query(q): Query<Params>| async move { Json(json!([{"id":q["project"]}])) }),
        )
        .route(
            "/api/details",
            post(|Json(body): Json<Value>| async move { Json(json!([{"id":body["task"]}])) }),
        );
    let mut spec = source(router).await;
    spec.streams[1].parent_stream.as_mut().unwrap().max_parents = Some(1);
    spec.streams.push(
        serde_json::from_value(json!({
            "name":"audit", "path":"audit", "query_params":{"project":"{key}"},
            "parent_stream":{"stream":"projects","parent_key":"meta.id","placeholder":"key"}
        }))
        .unwrap(),
    );
    spec.streams.push(
        serde_json::from_value(json!({
            "name":"details","path":"details","method":"post","body":{"task":"{key}"},
            "parent_stream":{"stream":"tasks","parent_key":"id","placeholder":"key"}
        }))
        .unwrap(),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("db");
    let receipt = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
        .await
        .unwrap();
    assert!(receipt.streams[1].truncated);
    assert!(!receipt.streams[2].truncated);
    assert!(receipt.streams[3].truncated);
    let db = Connection::open(&path).unwrap();
    let ids: (String, i64) = db.query_row(
        "SELECT (SELECT string_agg(id, ',' ORDER BY id) FROM raw.audit), (SELECT sum(id)::BIGINT FROM raw.details)",
        [], |r| Ok((r.get(0)?,r.get(1)?))
    ).unwrap();
    assert_eq!(ids, ("7,8".to_owned(), 3));
}

#[tokio::test]
async fn repeated_parent_ids_request_each_child_once_in_first_seen_order() {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let requests = seen.clone();
    let router = Router::new()
        .route(
            "/api/projects",
            get(|Query(q): Query<Params>| async move {
                Json(if q.contains_key("after") {
                    json!({"items":[{"meta":{"id":2}},{"meta":{"id":1}}]})
                } else {
                    json!({"items":[{"meta":{"id":2}},{"meta":{"id":1}}],"next":"p2"})
                })
            }),
        )
        .route(
            "/api/projects/{id}/tasks",
            post(move |Path(id): Path<String>| async move {
                requests.lock().unwrap().push(id);
                Json(json!({"items":[]}))
            }),
        );
    let mut spec = source(router).await;
    spec.streams[0].records_path = "items".into();
    spec.streams[0].pagination =
        serde_json::from_value(json!({"type":"cursor","param":"after","next_path":"next"}))
            .unwrap();
    spec.streams[1].parent_stream.as_mut().unwrap().max_parents = Some(2);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("db");
    let receipt = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
        .await
        .unwrap();
    assert_eq!(receipt.streams[0].pages_fetched, 2);
    assert_eq!(receipt.streams[1].requests_made, 2);
    assert!(!receipt.streams[1].truncated);
    assert_eq!(*seen.lock().unwrap(), ["2", "1"]);
}

#[tokio::test]
async fn failed_child_replays_the_same_parent_before_advancing_its_cursor() {
    use axum::http::StatusCode;
    use std::sync::{Arc, Mutex};

    let seen = Arc::new(Mutex::new(Vec::new()));
    let requests = seen.clone();
    let router = Router::new()
        .route(
            "/api/projects",
            get(|Query(q): Query<Params>| async move {
                let id = q.get("since").map_or(1, |s| s.parse::<u64>().unwrap() + 1);
                Json(json!([{"meta":{"id":id},"ts":id}]))
            }),
        )
        .route(
            "/api/projects/{id}/tasks",
            post(move |Path(id): Path<u64>| async move {
                let mut requests = requests.lock().unwrap();
                requests.push(id);
                if requests.len() == 2 {
                    return Err(StatusCode::INTERNAL_SERVER_ERROR);
                }
                Ok(Json(json!({"items":[{"id":42,"ts":id}]})))
            }),
        );
    let mut spec = source(router).await;
    spec.streams[0].incremental = spec.streams[1].incremental.clone();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("tasks.duckdb");
    let options = ExecutionOptions {
        max_retries: 0,
        checkpoint_every_pages: Some(1),
        ..options()
    };
    for (fail, expected) in [(false, "1"), (true, "1"), (false, "2")] {
        let result = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options).await;
        if fail {
            assert!(matches!(result, Err(RestError::Http(500))));
        } else {
            result.unwrap();
        }
        let db = Connection::open(&path).unwrap();
        let cursor: String = db
            .query_row(
                "SELECT cursor_value FROM raw._archway_rest_state WHERE stream_name='projects'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(cursor, expected);
        let children: i64 = db
            .query_row(
                "SELECT count(DISTINCT project_id) FROM raw.tasks WHERE id=42",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(children, expected.parse::<i64>().unwrap());
    }
    assert_eq!(*seen.lock().unwrap(), [1, 2, 2]);
}

/// `orders -> refunds -> order_line_refunds`: 600 orders with two refunds each and one
/// line per refund. Refund requests for orders at or above `fail_from` return 500.
async fn capped_refunds_shop(
    fail_from: std::sync::Arc<std::sync::atomic::AtomicI64>,
) -> RestSourceSpec {
    use std::sync::atomic::Ordering;
    let router = Router::new()
        .route(
            "/api/orders",
            get(|| async {
                Json(Value::Array(
                    (1..=600).map(|id| json!({"id": id})).collect(),
                ))
            }),
        )
        .route(
            "/api/orders/{id}/refunds",
            get(move |Path(id): Path<i64>| {
                let fail_from = std::sync::Arc::clone(&fail_from);
                async move {
                    if id >= fail_from.load(Ordering::SeqCst) {
                        return Err(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
                    }
                    Ok(Json(json!([{"id": id * 10 + 1}, {"id": id * 10 + 2}])))
                }
            }),
        )
        .route(
            "/api/refunds/{id}/lines",
            get(|Path(id): Path<i64>| async move { Json(json!([{"id": id * 10 + 1}])) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    serde_json::from_value(json!({
        "schema": "archway.rest-source/2", "name": "shop", "base_url": base,
        "streams": [
            {"name": "orders", "path": "orders", "primary_key": ["id"], "write_disposition": "merge"},
            {"name": "refunds", "path": "orders/{order_id}/refunds", "primary_key": ["id"],
             "write_disposition": "merge",
             "parent_stream": {"stream": "orders", "parent_key": "id",
                               "placeholder": "order_id", "inject_field": "order_id"}},
            {"name": "order_line_refunds", "path": "refunds/{refund_id}/lines",
             "primary_key": ["id"], "write_disposition": "merge",
             "parent_stream": {"stream": "refunds", "parent_key": "id", "max_parents": 300,
                               "placeholder": "refund_id", "inject_field": "refund_id"}}
        ]
    }))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_capped_grandchild_interrupted_mid_fan_out_never_resumes_as_complete_with_gaps() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};
    let fail_from = Arc::new(AtomicI64::new(401));
    let mut spec = capped_refunds_shop(Arc::clone(&fail_from)).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
    let options = ExecutionOptions {
        max_retries: 0,
        ..options()
    };
    let count = |sql: &str| -> i64 {
        Connection::open(&path)
            .unwrap()
            .query_row(sql, [], |r| r.get(0))
            .unwrap()
    };
    // `order_line_refunds` reaches its 300-parent cap at order 150, long before the
    // refunds of order 401 fail and abort the run.
    let failed = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options).await;
    assert!(matches!(failed, Err(RestError::Http(500))), "{failed:?}");
    // No refunds parent past the cap is checkpointed as finished: their dropped
    // grandchild keys must be rediscovered.
    let finished_past_cap = "SELECT count(*) FROM raw._archway_pending_parents \
         WHERE stream_name = 'refunds' AND completed AND CAST(parent_key AS BIGINT) > 150";
    let has_worklist =
        count("SELECT count(*) FROM duckdb_tables() WHERE table_name = '_archway_pending_parents'")
            > 0;
    if has_worklist {
        assert_eq!(count(finished_past_cap), 0);
    }

    // The operator lifts the cap, so the resumed run is not truncated anywhere: it must
    // still reach the grandchildren whose keys the interrupted run dropped. Resume until a
    // run reports Complete: it must carry every grandchild.
    fail_from.store(i64::MAX, Ordering::SeqCst);
    spec.streams[2].parent_stream.as_mut().unwrap().max_parents = None;
    let mut runs = 0;
    loop {
        runs += 1;
        assert!(runs <= 12, "the capped fan-out never converged");
        let receipt = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options)
            .await
            .unwrap();
        let lines = count("SELECT count(*) FROM raw.order_line_refunds");
        if receipt.outcome == archway_data_rest::LoadOutcome::Complete {
            assert_eq!(count("SELECT count(*) FROM raw.refunds"), 1200);
            assert_eq!(
                lines, 1200,
                "Complete after {runs} runs with missing grandchildren"
            );
            break;
        }
        assert!(lines < 1200 || receipt.streams.iter().any(|s| s.truncated));
    }
    assert!(!RestSourceExecutor::has_resume_progress(&path, "raw").unwrap());
}
