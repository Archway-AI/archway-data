use std::collections::BTreeMap;

use archway_data_rest::{ExecutionOptions, RestError, RestSourceExecutor, RestSourceSpec};
use axum::{Json, Router, routing::get};
use duckdb::Connection;
use serde_json::json;

#[tokio::test]
async fn creates_parent_and_child_views_in_the_runtime_database_and_rolls_back_failed_ddl() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().route(
        "/orders",
        get(|| async { Json(json!([{"id":21, "items":[{"price":"9.2500"}]}])) }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut spec: RestSourceSpec = serde_json::from_value(json!({
        "schema":"archway.rest-source/2", "name":"shopify", "base_url":base,
        "compat_views":{"enabled":true},
        "streams":[{
            "name":"orders", "path":"orders", "projection":{}, "primary_key":["id"],
            "write_disposition":"merge", "column_map":{"id":"id"}, "compat_view":"order",
            "child_tables":[{"name":"items", "array_path":"items", "parent_fk_column":"order_id",
            "primary_key":["order_id","_archway_array_index"], "column_map":{"price":"amount"},
            "column_types":{"amount":"decimal","order_id":"bigint"}, "compat_view":"line_item",
            "compat_column_aliases":{"order_id":"parent_id"}}]
        }]
    }))
    .unwrap();
    let temp = tempfile::tempdir().unwrap();
    let path = temp
        .path()
        .canonicalize()
        .unwrap()
        .join("src_shopify.duckdb");
    let env = BTreeMap::new();
    let options = ExecutionOptions {
        allow_loopback_http: true,
        ..Default::default()
    };
    let receipt = RestSourceExecutor::sync(&spec, &env, &path, "src_shopify", options)
        .await
        .unwrap();
    assert_eq!(receipt.compat_views_applied, 2);
    {
        let db = Connection::open(&path).unwrap();
        let row: (i64, String) = db.query_row(
            r#"SELECT parent_id, amount::VARCHAR FROM shopify_fivetran.line_item JOIN shopify_fivetran."order" ON parent_id = id"#,
            [], |r| Ok((r.get(0)?, r.get(1)?))
        ).unwrap();
        assert_eq!(row, (21, "9.2500".into()));
        db.execute_batch("CREATE TABLE shopify_fivetran.conflict(i INTEGER)")
            .unwrap();
    }
    spec.streams[0].compat_view = Some("other_order".into());
    spec.streams[0].child_tables[0].compat_view = Some("conflict".into());
    assert!(matches!(
        RestSourceExecutor::sync(&spec, &env, &path, "src_shopify", options).await,
        Err(RestError::Database)
    ));
    let db = Connection::open(&path).unwrap();
    let count: u64 = db.query_row(
        "SELECT count(*) FROM information_schema.views WHERE table_schema='shopify_fivetran' AND table_name='other_order'",
        [], |r| r.get(0)
    ).unwrap();
    assert_eq!(count, 0);
}
