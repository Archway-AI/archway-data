//! Wave 6A: fan-out past the old 10,000-parent / 10,000-page wall, and a durable
//! pending-parent worklist that resumes an interrupted fan-out without refetching the
//! parents it already finished.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use archway_data_rest::{ExecutionOptions, RestError, RestSourceExecutor, RestSourceSpec};
use axum::{
    Json, Router,
    extract::{Path as UrlPath, Query, State},
    http::StatusCode,
    routing::get,
};
use duckdb::Connection;
use serde_json::{Value, json};

type Params = BTreeMap<String, String>;

struct Api {
    parents: i64,
    /// Child requests for parents with an id at or above this fail with HTTP 500.
    fail_from: AtomicI64,
    child_requests: AtomicU64,
}

async fn orders(State(api): State<Arc<Api>>, Query(q): Query<Params>) -> Json<Value> {
    let limit: i64 = q["limit"].parse().unwrap();
    let page: i64 = q["page"].parse().unwrap();
    let first = (page - 1) * limit + 1;
    let rows: Vec<Value> = (first..=api.parents.min(first + limit - 1))
        .map(|id| json!({"id": id, "name": format!("#{id}")}))
        .collect();
    Json(Value::Array(rows))
}

async fn lines(
    State(api): State<Arc<Api>>,
    UrlPath(id): UrlPath<i64>,
) -> Result<Json<Value>, StatusCode> {
    api.child_requests.fetch_add(1, Ordering::SeqCst);
    if id >= api.fail_from.load(Ordering::SeqCst) {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok(Json(json!([
        {"id": id * 10 + 1, "sku": "A"},
        {"id": id * 10 + 2, "sku": "B"}
    ])))
}

async fn serve(parents: i64) -> (Arc<Api>, RestSourceSpec) {
    let api = Arc::new(Api {
        parents,
        fail_from: AtomicI64::new(i64::MAX),
        child_requests: AtomicU64::new(0),
    });
    let router = Router::new()
        .route("/api/orders", get(orders))
        .route("/api/orders/{id}/lines", get(lines))
        .with_state(Arc::clone(&api));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/api", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let spec = serde_json::from_value(json!({
        "schema": "archway.rest-source/2", "name": "shop", "base_url": base,
        "streams": [
            {"name": "orders", "path": "orders", "primary_key": ["id"],
             "write_disposition": "merge", "max_pages": 100,
             "pagination": {"type": "page_number", "page_param": "page",
                            "page_size_param": "limit", "page_size": 1000, "start_page": 1}},
            {"name": "order_lines", "path": "orders/{order_id}/lines", "primary_key": ["id"],
             "write_disposition": "merge", "max_pages": 50000,
             "parent_stream": {"stream": "orders", "parent_key": "id",
                               "placeholder": "order_id", "inject_field": "order_id"}}
        ]
    }))
    .unwrap();
    (api, spec)
}

fn options() -> ExecutionOptions {
    ExecutionOptions {
        allow_loopback_http: true,
        max_retries: 0,
        ..Default::default()
    }
}

fn database(dir: &tempfile::TempDir, name: &str) -> PathBuf {
    dir.path().canonicalize().unwrap().join(name)
}

fn count(path: &Path, sql: &str) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row(sql, [], |r| r.get(0))
        .unwrap()
}

fn dump(path: &Path) -> String {
    let db = Connection::open(path).unwrap();
    let mut out = String::new();
    for sql in [
        "SELECT id::VARCHAR || ',' || name FROM raw.orders ORDER BY id",
        "SELECT id::VARCHAR || ',' || order_id::VARCHAR || ',' || sku FROM raw.order_lines ORDER BY id",
    ] {
        let mut stmt = db.prepare(sql).unwrap();
        for row in stmt.query_map([], |r| r.get::<_, String>(0)).unwrap() {
            out.push_str(&row.unwrap());
            out.push('\n');
        }
    }
    out
}

fn uninterrupted(parents: i64) -> String {
    let mut out = String::new();
    for id in 1..=parents {
        out.push_str(&format!("{id},#{id}\n"));
    }
    let mut lines: Vec<(i64, i64, &str)> = (1..=parents)
        .flat_map(|id| [(id * 10 + 1, id, "A"), (id * 10 + 2, id, "B")])
        .collect();
    lines.sort();
    for (id, order, sku) in lines {
        out.push_str(&format!("{id},{order},{sku}\n"));
    }
    out
}

fn worklist_exists(path: &Path) -> bool {
    count(
        path,
        "SELECT count(*) FROM duckdb_tables() WHERE table_name = '_archway_pending_parents'",
    ) > 0
}

#[tokio::test(flavor = "multi_thread")]
async fn ten_thousand_and_one_parents_fan_out_completely() {
    const PARENTS: i64 = 10_001;
    let (api, spec) = serve(PARENTS).await;
    let dir = tempfile::tempdir().unwrap();
    let path = database(&dir, "shop.duckdb");
    let receipt = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
        .await
        .unwrap();
    assert!(receipt.streams.iter().all(|s| !s.truncated));
    assert_eq!(receipt.outcome, archway_data_rest::LoadOutcome::Complete);
    assert_eq!(api.child_requests.load(Ordering::SeqCst), PARENTS as u64);
    assert_eq!(count(&path, "SELECT count(*) FROM raw.orders"), PARENTS);
    assert_eq!(
        count(
            &path,
            "SELECT count(DISTINCT order_id) FROM raw.order_lines"
        ),
        PARENTS
    );
    assert_eq!(
        count(&path, "SELECT count(*) FROM raw.order_lines"),
        2 * PARENTS
    );
    // A drained worklist leaves no bookkeeping in a complete database.
    assert!(!worklist_exists(&path));
}

#[tokio::test(flavor = "multi_thread")]
async fn interrupted_fan_out_resumes_only_unfinished_parents_and_converges() {
    const PARENTS: i64 = 12_001;
    const FAIL_AT: i64 = 8_001;
    let (api, spec) = serve(PARENTS).await;
    let dir = tempfile::tempdir().unwrap();

    // The child of parent 8,001 fails after 8,000 parents finished.
    let path = database(&dir, "shop.duckdb");
    api.fail_from.store(FAIL_AT, Ordering::SeqCst);
    let failed = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options()).await;
    assert!(matches!(failed, Err(RestError::Http(500))), "{failed:?}");
    assert_eq!(api.child_requests.load(Ordering::SeqCst), FAIL_AT as u64);
    let pending = RestSourceExecutor::pending_parent_count(&path, "raw").unwrap();
    let completed = count(
        &path,
        "SELECT count(*) FROM raw._archway_pending_parents WHERE completed",
    );
    // Completions commit with their rows every 250 parents: 8,000 is a boundary.
    assert_eq!(completed, FAIL_AT - 1);
    assert_eq!(pending, (PARENTS - completed) as u64);
    assert_eq!(
        count(
            &path,
            "SELECT count(DISTINCT order_id) FROM raw.order_lines"
        ),
        completed
    );

    // Resume: only the 4,001 unfinished parents are fetched; nothing is lost.
    api.fail_from.store(i64::MAX, Ordering::SeqCst);
    api.child_requests.store(0, Ordering::SeqCst);
    let resumed = RestSourceExecutor::sync(&spec, &Params::new(), &path, "raw", options())
        .await
        .unwrap();
    assert_eq!(resumed.outcome, archway_data_rest::LoadOutcome::Complete);
    assert_eq!(
        api.child_requests.load(Ordering::SeqCst),
        (PARENTS - completed) as u64
    );
    assert!(!worklist_exists(&path));
    // Exactly what one uninterrupted run loads.
    assert_eq!(dump(&path), uninterrupted(PARENTS));
    assert_eq!(
        count(&path, "SELECT count(*) FROM raw.order_lines"),
        2 * PARENTS
    );
}
