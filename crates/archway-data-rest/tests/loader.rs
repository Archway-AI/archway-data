use archway_data_rest::{ExecutionOptions, RestSourceExecutor, RestSourceSpec, RestSyncReceipt};
use axum::{Json, Router, extract::Query, routing::get};
use duckdb::Connection;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    sync::{Arc, Mutex},
};

type QueryMap = BTreeMap<String, String>;

async fn serve(handle: impl Fn(QueryMap) -> Value + Clone + Send + Sync + 'static) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new().route(
        "/rows",
        get(move |Query(query): Query<QueryMap>| async move { Json(handle(query)) }),
    );
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

fn source(base_url: &str, disposition: &str) -> RestSourceSpec {
    serde_json::from_value(json!({
        "schema":"archway.rest-source/1","name":"example","base_url":base_url,
        "streams":[{"name":"orders","path":"/rows","records_path":"results",
            "primary_key":["shop.id","order_id"],"write_disposition":disposition,
            "incremental":{"cursor_field":"meta.changed","cursor_param":"since",
                "cursor_format":"epoch_seconds","lookback_seconds":3,"initial_value":"10"},
            "pagination":{"type":"cursor","next_path":"next","param":"after"}}]
    }))
    .unwrap()
}

async fn sync(spec: &RestSourceSpec, path: &Path) -> archway_data_rest::Result<RestSyncReceipt> {
    RestSourceExecutor::sync(
        spec,
        &BTreeMap::new(),
        path,
        "warehouse",
        ExecutionOptions {
            allow_loopback_http: true,
            ..Default::default()
        },
    )
    .await
}

fn row(store: &str, id: &str, changed: i64) -> Value {
    json!({"shop":{"id":store},"order_id":id,"meta":{"changed":changed},
         "price":12.9,"paid":true,"quantity":3})
}

#[tokio::test]
async fn merge_is_atomic_and_keeps_last_composite_key_across_pages() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let endpoint = serve(move |query| {
        let second = query.contains_key("after");
        seen.lock().unwrap().push(query);
        if second {
            let mut last = row("a:b", "c", 110);
            last["note"] = json!("café");
            last["quantity"] = json!("many");
            last["_ARCHWAY_PK"] = json!("not a primary key");
            last["bad';DROP TABLE orders"] = json!("only in raw");
            json!({"results":[last]})
        } else {
            json!({"results":[row("a:b","c",99),row("a","b:c",106)],"next":"p2"})
        }
    })
    .await;
    let spec = source(&endpoint, "merge");
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("new/warehouse.duckdb");
    for _ in 0..2 {
        let receipt = sync(&spec, &path).await.unwrap();
        assert_eq!(receipt.rows_loaded, 2);
        assert_eq!(receipt.pages_fetched, 2);
        let db = Connection::open(&path).unwrap();
        let result: (i64, i64, i64) = db
            .query_row(
                "SELECT count(*),count(DISTINCT _archway_pk),sum(strlen(_archway_raw_json))::bigint
             FROM warehouse.warehouse.orders",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(result, (2, 2, receipt.bytes_written as i64));
        let (cursor, qty, raw): (String, String, String) = db
            .query_row(
                "SELECT _archway_cursor,quantity,_archway_raw_json
             FROM warehouse.warehouse.orders
             WHERE note='café' AND price=12.9 AND paid AND _archway_pk!='not a primary key'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!((cursor.as_str(), qty.as_str()), ("110", "many"));
        assert_eq!(
            serde_json::from_str::<Value>(&raw).unwrap()["bad';DROP TABLE orders"],
            "only in raw"
        );
        let state: (String, i64) = db
            .query_row(
                "SELECT cursor_value,rows_total FROM warehouse.warehouse._archway_rest_state
             WHERE stream_name='orders'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, ("110".to_string(), 2));
    }
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(path.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    let queries = requests.lock().unwrap();
    assert_eq!(queries.len(), 4);
    assert_eq!(queries[0]["since"], "10");
    assert_eq!(queries[1]["after"], "p2");
    assert_eq!(queries[2]["since"], "107");
}

#[tokio::test]
async fn append_accumulates_and_replace_removes_prior_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("test.duckdb");
    let endpoint = serve(|_| json!({"results":[row("a","b",20)]})).await;
    for _ in 0..2 {
        sync(&source(&endpoint, "append"), &path).await.unwrap();
    }
    let db = Connection::open(&path).unwrap();
    let count: i64 = db
        .query_row("SELECT count(*) FROM warehouse.orders", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);
    drop(db);
    let endpoint = serve(|_| {
        let mut current = row("c", "d", 21);
        current["quantity"] = json!("varies");
        current["new_field"] = json!(42);
        json!({"results":[current]})
    })
    .await;
    for _ in 0..2 {
        sync(&source(&endpoint, "replace"), &path).await.unwrap();
        let db = Connection::open(&path).unwrap();
        let counts:(i64,i64) = db.query_row(
            "SELECT count(*), count(*) FILTER (WHERE order_id='d' AND quantity='varies' AND new_field=42)
             FROM warehouse.orders",[], |r| Ok((r.get(0)?,r.get(1)?))
        ).unwrap();
        assert_eq!(counts, (1, 1));
    }
}

#[tokio::test]
async fn promoted_column_limit_applies_across_syncs() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("test.duckdb");
    let endpoint = serve(|query| {
        let mut record = json!({"shop":{"id":"a"},"meta":{"changed":20}});
        if query["since"] != "10" {
            for i in 0..512 {
                record[format!("field_{i:03}")] = json!(i);
            }
        }
        record["order_id"] = json!("b");
        json!({"results":[record]})
    })
    .await;
    let spec = source(&endpoint, "merge");
    sync(&spec, &path).await.unwrap();
    sync(&spec, &path).await.unwrap();

    let db = Connection::open(&path).unwrap();
    let count: i64 = db
        .query_row(
            "SELECT count(*) FROM information_schema.columns
             WHERE table_schema = 'warehouse' AND table_name = 'orders'
               AND NOT starts_with(column_name, '_archway_')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 512);
    let raw: String = db
        .query_row(
            "SELECT _archway_raw_json FROM warehouse.orders WHERE order_id = 'b' AND field_000 = 0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&raw).unwrap()["field_511"],
        511
    );
}

#[tokio::test]
async fn failure_on_later_page_rolls_back_data_and_cursor() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("test.duckdb");
    let endpoint = serve(|_| json!({"results":[row("a","b",20)]})).await;
    sync(&source(&endpoint, "merge"), &path).await.unwrap();
    let bad = serve(|q| {
        if q.contains_key("after") {
            json!({"results":[{"meta":{"changed":999}}]})
        } else {
            json!({"results":[row("x","y",30)],"next":"p2"})
        }
    })
    .await;
    assert!(sync(&source(&bad, "merge"), &path).await.is_err());
    let db = Connection::open(&path).unwrap();
    let state: (String, String, i64) = db
        .query_row(
            "SELECT cursor_value, min(order_id), count(*) FROM warehouse.orders
         CROSS JOIN warehouse._archway_rest_state GROUP BY cursor_value",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(state, ("20".to_string(), "b".to_string(), 1));
}

#[tokio::test]
async fn state_write_failure_rolls_back_replacement_and_schema_change() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("test.duckdb");
    let initial = serve(|_| json!({"results":[row("a","b",20)]})).await;
    sync(&source(&initial, "replace"), &path).await.unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE OR REPLACE TABLE warehouse._archway_rest_state (
           stream_name VARCHAR PRIMARY KEY, cursor_value VARCHAR CHECK (cursor_value='20'),
           updated_at_utc VARCHAR, rows_total BIGINT
         );
         INSERT INTO warehouse._archway_rest_state VALUES ('orders','20','before',1)",
    )
    .unwrap();
    drop(db);
    let replacement = serve(|_| {
        let mut record = row("c", "d", 21);
        record["unexpected"] = json!(true);
        json!({"results":[record]})
    })
    .await;
    assert!(matches!(
        sync(&source(&replacement, "replace"), &path).await,
        Err(archway_data_rest::RestError::Database)
    ));
    let db = Connection::open(&path).unwrap();
    let state: (String, String, i64) = db.query_row(
        "SELECT cursor_value, order_id,
            (SELECT count(*) FROM information_schema.columns
             WHERE table_schema = 'warehouse' AND table_name = 'orders' AND column_name = 'unexpected')
         FROM warehouse.orders CROSS JOIN warehouse._archway_rest_state", [],
         |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))
    ).unwrap();
    assert_eq!(state, ("20".to_owned(), "b".to_owned(), 0));
}

#[tokio::test]
async fn database_rejects_symlink_targets_and_sidecars() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let sentinel = root.join("sentinel");
    fs::write(&sentinel, "unchanged").unwrap();
    let endpoint = serve(|_| json!({"results":[]})).await;
    let spec = source(&endpoint, "merge");
    for (db, link) in [("a", "a"), ("b", "b.wal"), ("c/sub", "c")] {
        symlink(&sentinel, root.join(link)).unwrap();
        assert!(sync(&spec, &root.join(db)).await.is_err());
        assert_eq!(fs::read_to_string(&sentinel).unwrap(), "unchanged");
    }
}
