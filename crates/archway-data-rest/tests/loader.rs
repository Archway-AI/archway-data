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
    let root = tmp.path().canonicalize().unwrap();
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
    let root = tmp.path().canonicalize().unwrap();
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
    let root = tmp.path().canonicalize().unwrap();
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
    let root = tmp.path().canonicalize().unwrap();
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
async fn cursor_write_failure_fails_the_sync_and_keeps_the_saved_cursor() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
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
    // Stream data commits with the saved cursor. The new cursor is committed only after
    // every stream finished, so a failed cursor write never advances it.
    assert_eq!(state, ("20".to_owned(), "d".to_owned(), 1));
}

#[tokio::test]
async fn database_rejects_symlink_targets_and_sidecars() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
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

fn normalized(base_url: &str, disposition: &str) -> RestSourceSpec {
    serde_json::from_value(json!({
        "schema":"archway.rest-source/2","name":"example","base_url":base_url,
        "streams":[{
            "name":"orders","path":"/rows","primary_key":["orderId"],
            "write_disposition":disposition,
            "incremental":{"cursor_field":"changed","cursor_param":"since","cursor_format":"epoch_seconds"},
            "column_map":{"orderId":"id","buyer.email":"buyer_email"},
            "child_tables":[{
                "name":"order_line_items","array_path":"data.items",
                "parent_fk_column":"order_id","primary_key":["order_id","_archway_array_index"],
                "column_map":{"product.code":"sku","qty":"quantity"}
            },{
                "name":"order_discounts","array_path":"discounts",
                "parent_fk_column":"order_id","primary_key":["order_id","code"]
            }]
        }]
    })).unwrap()
}

fn order(id: i64, changed: i64, quantities: &[i64]) -> Value {
    let items: Vec<_> = quantities
        .iter()
        .map(|q| json!({"product":{"code":"A"},"qty":q}))
        .collect();
    json!({"orderId":id,"changed":changed,"buyer":{"email":"sample@example.org"},
        "data":{"items":items},"discounts":[{"code":"SAVE","amount":changed}]})
}

#[tokio::test]
async fn merge_normalizes_only_the_winning_parent_and_replaces_its_arrays() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("test.duckdb");
    let endpoint = serve(|_| {
        let mut winner = order(7, 11, &[1, 3]);
        winner["discounts"] = json!([{"code":"SAVE","amount":4},{"code":"SAVE","amount":5}]);
        json!([order(7, 10, &[8, 9, 10]), winner, order(8, 12, &[4])])
    })
    .await;
    let spec = normalized(&endpoint, "merge");
    for _ in 0..2 {
        let receipt = sync(&spec, &path).await.unwrap();
        assert_eq!(receipt.rows_loaded, 2);
        let db = Connection::open(&path).unwrap();
        for (table, count) in [
            ("orders", 2),
            ("order_line_items", 3),
            ("order_discounts", 2),
        ] {
            let counts: (i64, i64) = db
                .query_row(
                    &format!("SELECT count(*), count(DISTINCT _archway_pk) FROM warehouse.{table}"),
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(counts, (count, count));
        }
        let lines = db
            .prepare(
                "SELECT o.id, i._archway_array_index, i.quantity
             FROM warehouse.orders o JOIN warehouse.order_line_items i ON o.id=i.order_id
             WHERE o.buyer_email='sample@example.org' AND i.sku='A'
             ORDER BY 1, 2",
            )
            .unwrap()
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                ))
            })
            .unwrap()
            .collect::<duckdb::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(lines, vec![(7, 0, 1), (7, 1, 3), (8, 0, 4)]);
        let amount: i64 = db
            .query_row(
                "SELECT amount FROM warehouse.order_discounts WHERE order_id=7 AND code='SAVE'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(amount, 5);
        let originals: i64 = db
            .query_row(
                "SELECT count(*) FROM information_schema.columns
             WHERE table_schema='warehouse' AND column_name IN ('orderId', 'qty')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(originals, 0);
        let raw: String = db
            .query_row(
                "SELECT _archway_raw_json FROM warehouse.orders WHERE id=8",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&raw).unwrap(),
            order(8, 12, &[4])
        );
    }
    let cleared = serve(|_| json!([order(7, 13, &[])])).await;
    sync(&normalized(&cleared, "merge"), &path).await.unwrap();
    let db = Connection::open(&path).unwrap();
    let remaining: (i64, i64) = db
        .query_row(
            "SELECT count(*), min(order_id) FROM warehouse.order_line_items",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(remaining, (1, 8));
}

#[tokio::test]
async fn later_child_failure_rolls_back_parent_first_child_and_state() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("test.duckdb");
    let endpoint = serve(|_| json!([order(1, 10, &[3])])).await;
    sync(&normalized(&endpoint, "replace"), &path)
        .await
        .unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE OR REPLACE TABLE warehouse.order_discounts (
           _archway_pk VARCHAR, _archway_cursor VARCHAR, _archway_extracted_at VARCHAR,
           _archway_raw_json VARCHAR, _archway_parent_pk VARCHAR, _archway_array_index BIGINT,
           order_id BIGINT, code VARCHAR, amount BIGINT CHECK (amount <= 10)
         );
         INSERT INTO warehouse.order_discounts (order_id, code, amount) VALUES (1, 'SAVE', 10)",
    )
    .unwrap();
    drop(db);
    let replacement = serve(|_| json!([order(2, 20, &[9])])).await;
    assert!(matches!(
        sync(&normalized(&replacement, "replace"), &path).await,
        Err(archway_data_rest::RestError::Database)
    ));
    let db = Connection::open(&path).unwrap();
    let old: (i64, i64, i64, String) = db
        .query_row(
            "SELECT o.id,i.quantity,d.amount,s.cursor_value FROM warehouse.orders o
         JOIN warehouse.order_line_items i ON i.order_id=o.id
         JOIN warehouse.order_discounts d ON d.order_id=o.id
         CROSS JOIN warehouse._archway_rest_state s WHERE s.stream_name='orders'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(old, (1, 3, 10, "10".to_owned()));
    drop(db);
    let valid = serve(|_| json!([order(2, 10, &[9])])).await;
    sync(&normalized(&valid, "replace"), &path).await.unwrap();
}

#[tokio::test]
async fn insert_only_skips_replayed_keys_and_replace_refreshes_every_table() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("test.duckdb");
    let first = serve(|_| json!([order(1, 10, &[3])])).await;
    let second = serve(|_| json!([order(2, 20, &[4])])).await;
    for (endpoint, disposition, inserted, total) in [
        (&first, "insert_only", 1, 1),
        (&first, "insert_only", 0, 1),
        (&second, "insert_only", 1, 2),
        (&second, "replace", 1, 1),
        (&second, "replace", 1, 1),
    ] {
        let receipt = sync(&normalized(endpoint, disposition), &path)
            .await
            .unwrap();
        assert_eq!(receipt.rows_loaded, inserted);
        let db = Connection::open(&path).unwrap();
        for table in ["orders", "order_line_items", "order_discounts"] {
            let count: i64 = db
                .query_row(
                    &format!("SELECT count(*) FROM warehouse.{table}"),
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(count, total);
        }
    }
}

#[tokio::test]
async fn invalid_child_shapes_and_colliding_columns_fail_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("test.duckdb");
    for bad in [
        json!({"data":{"items":[42]}}),
        json!({"data":{"items":false}}),
        json!({"data":{"items":[{"ORDER_ID":2}]}}),
        json!({"data":{"items":[{"qty":3,"Quantity":7}]}}),
        json!({"buyer_email":"collision"}),
    ] {
        let endpoint = serve(move |_| {
            let mut record = order(7, 11, &[2]);
            record
                .as_object_mut()
                .unwrap()
                .extend(bad.as_object().unwrap().clone());
            json!([record])
        })
        .await;
        assert!(matches!(
            sync(&normalized(&endpoint, "merge"), &path).await,
            Err(archway_data_rest::RestError::Response(_))
        ));
    }
}

#[tokio::test]
async fn mapped_keys_preserve_composite_parent_identity() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("test.duckdb");
    let endpoint = serve(|_| json!([order(7, 10, &[3])])).await;
    let mut spec = normalized(&endpoint, "merge");
    let stream = &mut spec.streams[0];
    stream
        .column_map
        .insert("buyer.email".into(), "buyer".into());
    stream.primary_key = vec!["buyer".into(), "id".into()];
    stream.child_tables[0].primary_key = vec!["order_id".into(), "sku".into()];
    sync(&spec, &path).await.unwrap();
    let db = Connection::open(&path).unwrap();
    let fk: String = db
        .query_row(
            "SELECT i.order_id FROM warehouse.orders o
         JOIN warehouse.order_line_items i ON o._archway_pk=i.order_id
         WHERE o.buyer='sample@example.org' AND o.id=7",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(fk, r#"["sample@example.org",7]"#);
}

#[tokio::test]
async fn insert_only_without_a_key_skips_exact_replays() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("test.duckdb");
    let endpoint = serve(|_| json!([{"item":1},{"item":1},{"item":2}])).await;
    let mut spec = normalized(&endpoint, "insert_only");
    let stream = &mut spec.streams[0];
    stream.primary_key.clear();
    stream.incremental = None;
    stream.child_tables.clear();
    for expected in [2, 0] {
        assert_eq!(sync(&spec, &path).await.unwrap().rows_loaded, expected);
    }
    let db = Connection::open(&path).unwrap();
    let count: i64 = db
        .query_row("SELECT count(*) FROM warehouse.orders", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);
}

#[tokio::test]
async fn v2_dispositions_preserve_all_first_or_latest_across_pages_and_runs() {
    let endpoint = serve(|q| {
        let changed = match (q["since"].as_str(), q.contains_key("after")) {
            ("10", false) => 20,
            ("10", true) => 21,
            (_, false) => 30,
            (_, true) => 31,
        };
        let mut page = json!({"results":[row("store", "item", changed)]});
        if !q.contains_key("after") {
            page["next"] = json!("page2");
        }
        page
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    for (disposition, expected) in [
        ("append", "20,21,30,31"),
        ("insert_only", "20"),
        ("merge", "31"),
    ] {
        let mut spec = source(&endpoint, disposition);
        spec.schema = archway_data_rest::SOURCE_SCHEMA_V2.into();
        let path = tmp
            .path()
            .canonicalize()
            .unwrap()
            .join(format!("{disposition}.duckdb"));
        for _ in 0..2 {
            assert_eq!(sync(&spec, &path).await.unwrap().pages_fetched, 2);
        }
        let actual: String = Connection::open(path).unwrap().query_row(
            "SELECT string_agg(_archway_cursor, ',' ORDER BY _archway_cursor) FROM warehouse.orders",
            [], |r| r.get(0)
        ).unwrap();
        assert_eq!(actual, expected, "{disposition}");
    }
}

#[tokio::test]
async fn projected_blank_timestamps_are_null_and_invalid_timestamps_roll_back() {
    let endpoint = serve(|_| json!([{"id":1,"event_at":""},{"id":2,"event_at":"   "}])).await;
    let mut spec: RestSourceSpec = serde_json::from_value(json!({
        "schema":"archway.rest-source/2", "name":"example", "base_url":endpoint,
        "streams":[{"name":"events", "path":"/rows","primary_key":["id"],"write_disposition":"merge",
                    "projection":{"cursor_field":"event_at"}, "column_map":{"id":"id","event_at":"event_at"}}]
    })).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("timestamps.duckdb");
    sync(&spec, &path).await.unwrap();
    spec.base_url = serve(|_| json!([{"id":3, "event_at":"not-a-date"}])).await;
    assert!(matches!(
        sync(&spec, &path).await,
        Err(archway_data_rest::RestError::Response(
            "invalid projected timestamp"
        ))
    ));
    let counts: (i64, i64, i64) = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT count(*), count(event_at), count(_archway_cursor) FROM warehouse.events",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(counts, (2, 0, 0));

    spec.schema = archway_data_rest::SOURCE_SCHEMA.into();
    spec.streams[0].projection = None;
    spec.streams[0].column_map.clear();
    sync(&spec, &path).await.unwrap();
    let original: String = Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT event_at FROM warehouse.events WHERE id=3",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(original, "not-a-date");
}

#[tokio::test]
async fn only_v2_resolves_array_indices_in_dotted_keys() {
    let endpoint = serve(|_| json!([{"items":[{"id":42}]}])).await;
    let mut spec: RestSourceSpec = serde_json::from_value(json!({
        "schema":"archway.rest-source/1", "name":"example", "base_url":endpoint,
        "streams":[{"name":"items","path":"/rows", "primary_key":["items.0.id"], "write_disposition":"merge"}]
    })).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("paths.duckdb");
    assert!(matches!(
        sync(&spec, &path).await,
        Err(archway_data_rest::RestError::Response(
            "missing or non-scalar primary key"
        ))
    ));
    spec.schema = archway_data_rest::SOURCE_SCHEMA_V2.into();
    sync(&spec, &path).await.unwrap();
    let key: String = Connection::open(&path)
        .unwrap()
        .query_row("SELECT _archway_pk FROM warehouse.items", [], |r| r.get(0))
        .unwrap();
    assert_eq!(key, "[42]");
}

#[tokio::test]
async fn declared_columns_keep_their_types_across_null_batches_and_replays() {
    let blank = serve(|_| {
        json!([{"id":"1","name":"","units":"","score":"  ","price":"","active":"",
                "day":"","at":"","payload":"","items":[]}])
    })
    .await;
    let mut spec: RestSourceSpec = serde_json::from_value(json!({
        "schema":"archway.rest-source/2", "name":"example", "base_url":blank,
        "streams":[{"name":"metrics", "path":"/rows", "primary_key":["id"],
            "write_disposition":"merge", "projection":{},
            "column_map":{"id":"id", "name":"label", "units":"units", "score":"score", "price":"amount",
                          "active":"active", "day":"day", "at":"observed_at", "payload":"payload"},
            "column_types":{"label":"varchar","units":"bigint","score":"double","amount":"decimal",
                            "active":"boolean","day":"date","observed_at":"timestamptz","payload":"json"},
            "child_tables":[{"name":"items", "array_path":"items", "parent_fk_column":"metric_id",
                "primary_key":["metric_id","_archway_array_index"], "column_map":{"detail":"detail"},
                "column_types":{"metric_id":"bigint","detail":"json"}}]
        }]
    })).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("typed.duckdb");
    let values = serve(|_| {
        serde_json::from_str(
            r#"[{"id":"2","name":"metric","units":" 9007199254740993 ","score":"1.25",
            "price":98765432109876.5432,"active":"TrUe","day":"20240229",
            "at":"2024-02-29T09:00:00+02:00","payload":{"ids":[1,2]},"items":[{"detail":"abc"}]}]"#,
        )
        .unwrap()
    })
    .await;
    let declared = [
        ("active", "BOOLEAN"),
        ("amount", "DECIMAL(18,4)"),
        ("day", "DATE"),
        ("id", "VARCHAR"),
        ("label", "VARCHAR"),
        ("observed_at", "TIMESTAMP WITH TIME ZONE"),
        ("payload", "JSON"),
        ("score", "DOUBLE"),
        ("units", "BIGINT"),
    ]
    .map(|(name, ty)| (name.to_owned(), ty.to_owned()));
    for pass in 0..3 {
        if pass > 0 {
            spec.base_url = values.clone();
        }
        sync(&spec, &path).await.unwrap();
        let db = Connection::open(&path).unwrap();
        let types = db
            .prepare(
                "SELECT column_name,data_type FROM information_schema.columns
                WHERE table_schema='warehouse' AND table_name='metrics'
                  AND NOT starts_with(column_name,'_archway_') ORDER BY column_name",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .unwrap()
            .collect::<duckdb::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(types, declared);
        let blanks: i64 = db
            .query_row(
                "SELECT count(*) FROM warehouse.metrics
            WHERE id='1' AND label='' AND units IS NULL AND score IS NULL AND amount IS NULL
            AND active IS NULL AND day IS NULL AND observed_at IS NULL AND payload IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(blanks, 1);
        if pass > 0 {
            let matching: i64 = db.query_row("SELECT count(*) FROM warehouse.metrics
                JOIN warehouse.items ON metric_id=CAST(id AS BIGINT)
                WHERE units=9007199254740993 AND score=1.25 AND amount=98765432109876.5432
                AND active AND day=DATE '2024-02-29' AND observed_at=TIMESTAMPTZ '2024-02-29 07:00:00+00'
                AND CAST(payload AS VARCHAR)='{\"ids\":[1,2]}' AND CAST(detail AS VARCHAR)='\"abc\"'
                AND typeof(metric_id)='BIGINT' AND typeof(detail)='JSON'",[],|r|r.get(0)).unwrap();
            assert_eq!(matching, 1);
        }
    }
}

#[tokio::test]
async fn checkpoints_preserve_the_saved_cursor_when_page_three_fails() {
    let first = serve(|_| json!({"results":[row("a","old",20)]})).await;
    let later_failure = serve(|query| match query.get("after").map(String::as_str) {
        None => json!({"results":[row("a","high",100)],"next":"two"}),
        Some("two") => json!({"results":[row("a","low",30)],"next":"three"}),
        _ => json!({"results":[{"meta":{"changed":40}}]}),
    })
    .await;
    let tmp = tempfile::tempdir().unwrap();
    for (disposition, expected_total) in [
        ("merge", 3),
        ("insert_only", 3),
        ("append", 1),
        ("replace", 1),
    ] {
        let path = tmp
            .path()
            .canonicalize()
            .unwrap()
            .join(format!("{disposition}.duckdb"));
        let mut spec = source(&first, disposition);
        spec.schema = archway_data_rest::SOURCE_SCHEMA_V2.into();
        sync(&spec, &path).await.unwrap();
        spec.base_url.clone_from(&later_failure);
        let options = ExecutionOptions {
            allow_loopback_http: true,
            checkpoint_every_pages: Some(2),
            ..Default::default()
        };
        let result =
            RestSourceExecutor::sync(&spec, &BTreeMap::new(), &path, "warehouse", options).await;
        assert!(
            matches!(result, Err(archway_data_rest::RestError::Response(_))),
            "{disposition}"
        );
        let db = Connection::open(&path).unwrap();
        let state:(String,i64,i64) = db.query_row("SELECT cursor_value,rows_total,
            (SELECT count(*) FROM warehouse.orders) FROM warehouse._archway_rest_state WHERE stream_name='orders'",
            [],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(
            state,
            ("20".into(), expected_total, expected_total),
            "{disposition}"
        );
    }
}

#[tokio::test]
async fn checkpoint_receipt_counts_pages_and_retries_insert_only_keys() {
    let pages = serve(|query| match query.get("after").map(String::as_str) {
        None => json!({"results":[row("a","one",70)],"next":"two"}),
        Some("two") => json!({"results":[row("a","one",90),row("a","two",80)],"next":"three"}),
        _ => json!({"results":[row("a","three",50)]}),
    })
    .await;
    let mut spec = source(&pages, "insert_only");
    spec.schema = archway_data_rest::SOURCE_SCHEMA_V2.into();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("checkpoint.duckdb");
    for expected in [3, 0] {
        let receipt = RestSourceExecutor::sync(
            &spec,
            &BTreeMap::new(),
            &path,
            "warehouse",
            ExecutionOptions {
                allow_loopback_http: true,
                checkpoint_every_pages: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(receipt.pages_fetched, 3);
        assert_eq!(receipt.rows_loaded, expected);
        let db = Connection::open(&path).unwrap();
        let (bytes, rows, cursor): (u64, u64, String) = db
            .query_row(
                "SELECT
            (SELECT sum(strlen(_archway_raw_json))::BIGINT FROM warehouse.orders),
            rows_total,cursor_value FROM warehouse._archway_rest_state WHERE stream_name='orders'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(rows, 3);
        assert_eq!(cursor, "90");
        assert_eq!(receipt.bytes_written, if expected > 0 { bytes } else { 0 });
    }
}

#[tokio::test]
async fn legacy_insert_only_replays_fractional_records_with_stable_keys() {
    let first = serve(|_| serde_json::from_str(r#"[{"id":1.00}]"#).unwrap()).await;
    let second = serve(|_| serde_json::from_str(r#"[{"id":1.0}]"#).unwrap()).await;
    let mut spec: RestSourceSpec = serde_json::from_value(json!({
        "schema":"archway.rest-source/2","name":"sample","base_url":first,
        "streams":[{"name":"with_key","path":"rows","write_disposition":"merge","primary_key":["id"]},
                   {"name":"without_key","path":"rows","write_disposition":"insert_only"}]
    })).unwrap();
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("identity.duckdb");
    sync(&spec, &path).await.unwrap();
    spec.base_url = second;
    let replay = sync(&spec, &path).await.unwrap();
    assert_eq!(replay.streams[1].rows_loaded, 0);
    let db = Connection::open(&path).unwrap();
    let rows: (i64, String) = db
        .query_row(
            "SELECT count(*),min(_archway_pk) FROM warehouse.with_key",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(rows, (1, "[1.0]".to_owned()));
}

#[tokio::test]
async fn sync_checkpoints_a_standalone_duckdb_1_4_file() {
    use std::io::Read;
    let endpoint = serve(|_| json!({"results":[row("shop", "one", 123)]})).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("orders.duckdb");
    sync(&source(&endpoint, "merge"), &path).await.unwrap();
    assert!(!path.with_extension("duckdb.wal").exists());
    let mut header = [0; 20];
    fs::File::open(&path)
        .unwrap()
        .read_exact(&mut header)
        .unwrap();
    assert_eq!(&header[8..12], b"DUCK");
    assert_eq!(u64::from_le_bytes(header[12..20].try_into().unwrap()), 67);
}

#[test]
fn local_window_uses_calendar_midnights_across_dst_and_preserves_legacy_defaults() {
    use archway_data_rest::ReplaceWindowSpec;
    use chrono::{Days, NaiveDate};
    let legacy = json!({"date_column":"date","lookback_days":29,"partition_columns":[]});
    let window: ReplaceWindowSpec = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(serde_json::to_value(&window).unwrap(), legacy);
    let now = "2026-01-01T00:00:00Z".parse().unwrap();
    let (start, end) = window.date_range(now).unwrap();
    assert_eq!(start.to_string(), "2025-12-03");
    assert_eq!(end.to_string(), "2026-01-02");

    for (zone, instant, date) in [
        ("UTC", "2026-01-01T00:00:00Z", "2026-01-01"),
        ("America/Los_Angeles", "2026-03-08T07:59:59Z", "2026-03-07"),
        ("America/Los_Angeles", "2026-03-08T08:00:00Z", "2026-03-08"),
        ("America/Los_Angeles", "2026-03-09T07:00:00Z", "2026-03-09"),
        ("America/Los_Angeles", "2026-11-01T07:00:00Z", "2026-11-01"),
        ("America/Los_Angeles", "2026-11-02T07:59:59Z", "2026-11-01"),
        ("America/Los_Angeles", "2026-11-02T08:00:00Z", "2026-11-02"),
        ("Pacific/Auckland", "2026-04-04T11:00:00Z", "2026-04-05"),
        ("Pacific/Auckland", "2026-04-05T11:59:59Z", "2026-04-05"),
        ("Pacific/Auckland", "2026-04-05T12:00:00Z", "2026-04-06"),
        ("Pacific/Auckland", "2026-09-26T11:59:59Z", "2026-09-26"),
        ("Pacific/Auckland", "2026-09-26T12:00:00Z", "2026-09-27"),
        ("Pacific/Auckland", "2026-09-27T11:00:00Z", "2026-09-28"),
    ] {
        let window: ReplaceWindowSpec = serde_json::from_value(json!({
            "date_column":"date","lookback_days":29,"exact_window_days":30,
            "timezone":zone,"include_today":false
        }))
        .unwrap();
        let today: NaiveDate = date.parse().unwrap();
        let now = instant.parse().unwrap();
        let start = today - Days::new(30);
        assert_eq!(
            window.date_range(now).unwrap(),
            (start, today),
            "{zone} {instant}"
        );
        assert_eq!(window.start_date(now).unwrap(), start);
    }
}

#[tokio::test]
async fn optional_timezone_round_trips_without_changing_request_parameters() {
    let endpoint = serve(|query| {
        assert_eq!(query, BTreeMap::from([("sort".into(), "date".into())]));
        json!({"rows":[]})
    })
    .await;
    let source = json!({
        "schema":"archway.rest-source/2", "name":"report", "base_url":endpoint,
        "vars":{"timezone":{"env":"REPORT_ZONE","required":false,"format":"header_value"}},
        "streams":[{"name":"daily","path":"/rows","records_path":"rows",
            "write_disposition":"merge","primary_key":["date"],
            "query_params":{"sort":"date"}, "column_types":{"date":"date"},
            "replace_window":{"date_column":"date","lookback_days":30,
                "timezone":"{{var.timezone}}","exact_window_days":30,"include_today":false}}]
    });
    let spec: RestSourceSpec = serde_json::from_value(source.clone()).unwrap();
    let wire = serde_json::to_value(&spec).unwrap();
    assert_eq!(
        wire["streams"][0]["query_params"],
        source["streams"][0]["query_params"]
    );
    assert_eq!(
        wire["streams"][0]["replace_window"]["timezone"],
        "{{var.timezone}}"
    );
    let spec = serde_json::from_value(wire).unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("report.duckdb");
    assert_eq!(sync(&spec, &path).await.unwrap().rows_loaded, 0);
}

#[tokio::test]
async fn invalid_window_timezone_is_rejected_before_opening_the_database() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("report.duckdb");
    let mut spec = archway_data_rest::generate_erd_pack("ga4").unwrap().spec;
    spec.auth = archway_data_rest::AuthSpec::None;
    spec.base_url = "http://127.0.0.1:1".into();
    let env = BTreeMap::from([
        ("GA4_PROPERTY_ID".into(), "123".into()),
        ("GA4_TIMEZONE".into(), "Mars/Olympus".into()),
    ]);
    let result = RestSourceExecutor::sync(
        &spec,
        &env,
        &path,
        "warehouse",
        ExecutionOptions {
            allow_loopback_http: true,
            ..Default::default()
        },
    )
    .await;
    assert!(matches!(
        result,
        Err(archway_data_rest::RestError::Invalid(_))
    ));
    assert!(!path.exists());
}

#[tokio::test]
async fn window_replacement_commits_all_pages_together_and_preserves_other_partitions() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("report.duckdb");
    let today = chrono::Utc::now().date_naive();
    let record = |account, region, age, spend: &str| {
        json!({
            "account":account, "region":region,
            "day":(today - chrono::Days::new(age)).to_string(), "spend":spend
        })
    };
    let run = |first: Value, second: Value, max_pages: u32| {
        let path = path.clone();
        async move {
            let endpoint = serve(move |q| {
                if q.contains_key("after") {
                    json!({"rows":second})
                } else {
                    json!({"rows":first,"next":"page2"})
                }
            })
            .await;
            let source = serde_json::from_value(json!({
                "schema":"archway.rest-source/2","name":"stats","base_url":endpoint,
                "streams":[{"name":"spend","path":"/rows","records_path":"rows","max_pages":max_pages,
                    "write_disposition":"merge","primary_key":["day","account","region"],
                    "column_types":{"day":"date","account":"bigint","region":"bigint","spend":"decimal"},
                    "replace_window":{"date_column":"day","lookback_days":30,"partition_columns":["account","region"]},
                    "pagination":{"type":"cursor","next_path":"next","param":"after"}}]
            })).unwrap();
            RestSourceExecutor::sync(
                &source,
                &BTreeMap::new(),
                &path,
                "warehouse",
                ExecutionOptions {
                    allow_loopback_http: true,
                    checkpoint_every_pages: Some(1),
                    ..Default::default()
                },
            )
            .await
        }
    };
    let totals = || -> (i64, String) {
        Connection::open(&path)
            .unwrap()
            .query_row(
                "SELECT count(*), sum(spend)::VARCHAR FROM warehouse.spend",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
    };
    run(
        json!([record(1, 1, 30, "100"), record(1, 1, 31, "7")]),
        json!([record(1, 2, 1, "3"), record(2, 1, 1, "5")]),
        3,
    )
    .await
    .unwrap();
    assert_eq!(totals(), (4, "115.0000".into()));
    let capped = run(json!([record(1, 1, 1, "4")]), json!([]), 1).await;
    assert!(matches!(
        capped,
        Err(archway_data_rest::RestError::Response(_))
    ));
    assert_eq!(totals(), (4, "115.0000".into()));
    // A DECIMAL overflow on insertion must roll back both the delete and page one.
    let result = run(
        json!([record(1, 1, 1, "4")]),
        json!([record(2, 2, 2, "99999999999999999999")]),
        3,
    )
    .await;
    assert!(result.is_err());
    assert_eq!(totals(), (4, "115.0000".into()));
    run(
        json!([record(1, 1, 1, "4")]),
        json!([record(2, 2, 2, "6")]),
        3,
    )
    .await
    .unwrap();
    assert_eq!(totals(), (5, "25.0000".into()));
}
