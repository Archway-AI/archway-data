use std::collections::BTreeMap;

use archway_data_rest::{
    AuthSpec, CompatViewOptions, ExecutionOptions, RestError, RestSourceExecutor, RestSourceSpec,
    SqlDialect, generate_erd_pack, render_source_compat_views,
};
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

#[test]
fn dbt_views_keep_shopify_relations_and_klaviyo_timestamps_in_each_dialect() {
    use SqlDialect::*;
    let shopify = generate_erd_pack("shopify").unwrap();
    let klaviyo = generate_erd_pack("klaviyo").unwrap();
    for (dialect, quote, expand, path, object, epoch, string, integer) in [
        (
            DuckDb,
            '"',
            "LATERAL json_each",
            "j.value->>'$.priceSet.shopMoney.amount'",
            "json_object",
            "to_timestamp",
            "VARCHAR",
            "BIGINT",
        ),
        (
            Postgres,
            '"',
            "LATERAL json_array_elements",
            "j.value #>> '{priceSet,shopMoney,amount}'",
            "json_build_object",
            "to_timestamp",
            "VARCHAR",
            "BIGINT",
        ),
        (
            BigQuery,
            '`',
            "UNNEST(JSON_QUERY_ARRAY",
            "JSON_VALUE(j, '$.priceSet.shopMoney.amount')",
            "json_object",
            "TIMESTAMP_SECONDS",
            "STRING",
            "INT64",
        ),
        (
            Snowflake,
            '"',
            "LATERAL FLATTEN",
            "GET_PATH(j.value, 'priceSet.shopMoney.amount')",
            "OBJECT_CONSTRUCT_KEEP_NULL",
            "TO_TIMESTAMP_NTZ",
            "VARCHAR",
            "BIGINT",
        ),
    ] {
        let options = CompatViewOptions {
            dialect,
            ..CompatViewOptions::for_provider("shopify")
        };
        let (sql, count) = render_source_compat_views(&shopify.spec, &options).unwrap();
        assert_eq!(count, shopify.erd_audit.entities.len() + 7);
        for field in [
            "financial_status",
            "fulfillment_status",
            "kind",
            "status",
            "restock_type",
        ] {
            let quoted = format!("{quote}{field}{quote}");
            assert!(
                sql.contains(&format!("lower(CAST({quoted} AS {string})) AS {quoted}")),
                "{dialect:?} {field}"
            );
        }
        assert_eq!(sql.matches("'^gid://shopify/LineItem/'").count(), 2);
        assert!(sql.contains(&format!("{object}('shop_money', {object}(")));
        assert!(sql.contains(&format!("'refund_discrepancy' AS {quote}kind{quote}")));
        assert!(sql.contains(&format!(
            " r ON r.{quote}id{quote} = a.{quote}refund_id{quote}"
        )));
        assert_eq!(sql.matches(expand).count(), 7);
        assert_eq!(sql.matches(path).count(), 2);
        if dialect == Postgres {
            // A second install must drop dependent views first.
            let first_create = sql.find("CREATE VIEW").unwrap();
            let drops = &sql[..first_create];
            assert_eq!(drops.matches("DROP VIEW IF EXISTS").count(), count);
            assert!(drops.find("\"tax_line\"").unwrap() < drops.find("\"order_line\"").unwrap());
            assert!(
                drops.find("\"order_adjustment\"").unwrap() < drops.find("\"refund\"").unwrap()
            );
        }
        let options = CompatViewOptions {
            dialect,
            ..CompatViewOptions::for_provider("klaviyo")
        };
        let (sql, _) = render_source_compat_views(&klaviyo.spec, &options).unwrap();
        let timestamp = format!("{quote}timestamp{quote}");
        assert!(sql.contains(&format!(
            "{epoch}(CAST({timestamp} AS {integer})) AS {timestamp}"
        )));
        for name in ["sent_at", "scheduled_at", "status"] {
            assert!(sql.contains(&format!("AS {quote}{name}{quote}")));
        }
    }
}

#[tokio::test]
async fn klaviyo_event_view_converts_seconds_and_campaign_dates_are_nullable() {
    let pack = generate_erd_pack("klaviyo").unwrap();
    let mut spec = pack.spec;
    spec.auth = AuthSpec::None;
    spec.streams
        .retain(|s| matches!(s.name.as_str(), "events" | "campaigns"));
    let mut app = Router::new();
    for stream in &spec.streams {
        let page = pack.fixtures[&format!("{}_page1.json", stream.name)].clone();
        app = app.route(&stream.path, get(move || async move { Json(page) }));
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("marketing.duckdb");
    RestSourceExecutor::sync(
        &spec,
        &BTreeMap::new(),
        &path,
        "src_klaviyo",
        ExecutionOptions {
            allow_loopback_http: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    server.abort();
    let db = Connection::open(path).unwrap();
    let matched: u64 = db
        .query_row(
            "SELECT count(*) FROM klaviyo_fivetran.event e
         JOIN src_klaviyo.events raw ON raw.id = e.id
         JOIN klaviyo_fivetran.campaign c ON c.id = e.campaign_id
         WHERE raw.timestamp = 1735862400
           AND e.timestamp = TIMESTAMPTZ '2025-01-03 00:00:00+00'
           AND e.timestamp = e.datetime
           AND c.status IS NULL AND c.sent_at IS NULL AND c.scheduled_at IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(matched, 1);
}
