#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use archway_data_rest::{
    AuthSpec, ExecutionOptions, HttpMethod, PaginationSpec, RestError, RestSourceExecutor,
    RestSourceSpec, RestSyncReceipt, SOURCE_SCHEMA_V2, SqlDialect, erd_blueprint,
    generate_erd_pack, generate_erd_pack_from_blueprint, init_project, render_compat_views_sql,
    resolve_bundle, verify_erd_pack_offline,
};
use axum::{
    Json, Router,
    extract::Query,
    http::Uri,
    routing::{get, post},
};
use serde_json::{Value, json};

#[test]
fn shopify_plus_initializes_native_sources_and_shopify_reconciliation() {
    let dir = tempfile::tempdir().unwrap();
    let packs = resolve_bundle("shopify-plus").unwrap();
    let project = init_project(&dir.path().canonicalize().unwrap(), "shop", packs, false).unwrap();
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(project.manifest_path).unwrap()).unwrap();
    let sources = manifest["connectors"].as_array().unwrap();
    assert_eq!(sources.len(), 11);
    assert!(sources.iter().all(|s| s["kind"] == "rest_source"));
    let reconcile = &manifest["reconcile"];
    assert_eq!(reconcile["enabled"], true);
    let checks = reconcile["checks"].as_array().unwrap();
    assert_eq!(
        checks
            .iter()
            .map(|c| c["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "shopify_orders_line_parity",
            "shopify_gross_sales_parity",
            "shopify_net_sales_parity"
        ]
    );
}

#[test]
fn api_baselines_are_limited_to_the_provider_documentation() {
    let mut blueprint = erd_blueprint("shipbob").unwrap();
    for invalid in [
        "http://developer.shipbob.com/v1.0/api/orders/get-orders",
        "https://developer.shipbob.com.example.invalid/",
        "https://docs.loopreturns.com/api-reference/",
    ] {
        blueprint.fivetran_erd_baseline = invalid.into();
        assert!(generate_erd_pack_from_blueprint(&blueprint).is_err());
    }
}

#[test]
fn preview_packs_replay_every_table_and_render_every_view() {
    use SqlDialect::*;

    for (provider, probe_path, tables) in [
        (
            "gorgias",
            "/api/tickets",
            "tickets ticket_tags customers messages",
        ),
        (
            "shipbob",
            "/1.0/channel",
            "orders order_products shipments inventory products",
        ),
        (
            "loop_returns",
            "/api/v1/warehouse/return/list",
            "returns return_line_items return_exchanges",
        ),
        (
            "google_search_console",
            "/webmasters/v3/sites",
            "search_analytics",
        ),
        (
            "postscript",
            "/api/v2/shops",
            "subscribers campaigns automations events",
        ),
    ] {
        let pack = generate_erd_pack(provider).unwrap_or_else(|e| panic!("{provider}: {e}"));
        let spec = &pack.spec;
        spec.validate().unwrap();
        assert_eq!(spec.schema, SOURCE_SCHEMA_V2);
        let probe = spec.probe.as_ref().unwrap();
        assert_eq!(probe.method, HttpMethod::Get);
        assert_eq!(probe.path, probe_path);
        assert!(probe.body.is_none());
        assert!(pack.fixtures.contains_key("probe.json"));
        if provider == "gorgias" {
            assert_eq!(probe.query_params["limit"], "1");
        } else if provider == "loop_returns" {
            assert_eq!(probe.query_params["paginate"], "true");
            assert_eq!(probe.query_params["pageSize"], "1");
            assert_eq!(probe.records_path, "returns");
            assert_eq!(
                pack.fixtures["probe.json"],
                json!({"returns":[{"id":"101"}],"nextPageUrl":null})
            );
        }

        let audit = &pack.erd_audit;
        assert_eq!(audit.provider, provider);
        assert_eq!(audit.entities.len(), tables.split_whitespace().count());
        let report = verify_erd_pack_offline(&pack).unwrap_or_else(|e| panic!("{provider}: {e}"));
        let offline = &report.offline;
        assert!(offline.passed && offline.secrets_scrubbed);
        for stream in &offline.streams {
            assert_eq!(stream.duplicate_merge_keys, 0);
            assert_eq!(stream.rows_after_first, stream.rows_after_second);
        }
        for sync in [&offline.first_sync, &offline.second_sync] {
            assert_eq!(sync.compat_views_applied, audit.entities.len());
            assert!(sync.streams.iter().all(|s| !s.truncated));
            if provider == "postscript" {
                for stream in &sync.streams {
                    assert_eq!(stream.pages_fetched, 2, "{}", stream.stream_name);
                }
            }
        }
        for name in tables.split_whitespace() {
            assert!(report.table_rows[name] > 0, "{provider}.{name}");
        }
        for entity in &audit.entities {
            assert_eq!(
                report.view_rows[&entity.compat_view],
                report.table_rows[&entity.table_name]
            );
        }

        let schema = format!("{provider}_fivetran");
        assert_eq!(pack.compat_view_options.view_schema, schema);
        for dialect in [DuckDb, Postgres, BigQuery, Snowflake] {
            let mut options = pack.compat_view_options.clone();
            options.dialect = dialect;
            let sql = render_compat_views_sql(spec, audit, &options).unwrap();
            for entity in &audit.entities {
                let view = &entity.compat_view;
                let create = match dialect {
                    BigQuery => format!("CREATE OR REPLACE VIEW `{schema}.{view}`"),
                    Postgres => format!("CREATE VIEW \"{schema}\".\"{view}\""),
                    _ => format!("CREATE OR REPLACE VIEW \"{schema}\".\"{view}\""),
                };
                assert!(sql.contains(&create), "{dialect:?}: {create}");
            }
        }
    }
}

#[test]
fn audits_mark_private_fields_and_link_support_and_subscriber_activity() {
    for (provider, table, fields) in [
        ("gorgias", "tickets", "subject"),
        ("gorgias", "customers", "email name"),
        ("gorgias", "messages", "body_text"),
        ("postscript", "subscribers", "phone_number email"),
    ] {
        let audit = generate_erd_pack(provider).unwrap().erd_audit;
        let entity = audit
            .entities
            .iter()
            .find(|e| e.table_name == table)
            .unwrap();
        for field in fields.split_whitespace() {
            assert!(
                entity.pii_columns.iter().any(|c| c == field),
                "{table}.{field}"
            );
        }
    }
    for (provider, table, key, parent) in [
        ("gorgias", "messages", "ticket_id", "tickets.id"),
        ("postscript", "events", "subscriber_id", "subscribers.id"),
    ] {
        let audit = generate_erd_pack(provider).unwrap().erd_audit;
        let entity = audit
            .entities
            .iter()
            .find(|e| e.table_name == table)
            .unwrap();
        assert_eq!(entity.foreign_keys[key], parent);
    }
}

fn loopback() -> ExecutionOptions {
    ExecutionOptions {
        allow_loopback_http: true,
        max_retries: 0,
        ..Default::default()
    }
}

#[tokio::test]
async fn search_console_probes_sites_and_paginates_only_the_report_post() {
    async fn report(uri: Uri, Json(body): Json<Value>) -> Json<Value> {
        assert_eq!(
            uri.path(),
            "/webmasters/v3/sites/https%3A%2F%2Fshop.example%2F/searchAnalytics/query"
        );
        assert!(uri.query().is_none());
        assert_eq!(
            body["dimensions"],
            json!(["date", "query", "page", "device", "country"])
        );
        assert_eq!(body["startDate"], "2026-01-01");
        assert_eq!(body["endDate"], "2026-01-31");
        assert_eq!(body["rowLimit"], 1);
        Json(if body["startRow"] == 0 {
            json!({"rows":[{
                "keys":["2026-01-02", "blue shirts", "https://shop.example/shirts", "MOBILE", "usa"],
                "clicks":3, "impressions":20, "ctr":0.15, "position":2.5
            }]})
        } else {
            assert_eq!(body["startRow"], 1);
            json!({"rows":[]})
        })
    }

    let mut spec = generate_erd_pack("google_search_console").unwrap().spec;
    let stream = &mut spec.streams[0];
    assert_eq!(
        stream.primary_key,
        ["report_date", "query", "page", "device", "country"]
    );
    let PaginationSpec::Offset { page_size, .. } = &mut stream.pagination else {
        panic!("expected report offsets");
    };
    *page_size = 1;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let AuthSpec::OAuth2RefreshToken { token_url, .. } = &mut spec.auth else {
        panic!("expected refresh credentials");
    };
    assert_eq!(token_url, "https://oauth2.googleapis.com/token");
    *token_url = format!("{}/token", spec.base_url);
    let app = Router::new()
        .route(
            "/token",
            post(|| async {
                Json(json!({"access_token":"offline-placeholder","expires_in":3600}))
            }),
        )
        .route(
            "/webmasters/v3/sites",
            get(|| async { Json(json!({"siteEntry":[{"siteUrl":"https://shop.example/"}]})) }),
        )
        .route(
            "/webmasters/v3/sites/{site}/searchAnalytics/query",
            post(report),
        );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let env = BTreeMap::from([
        ("GSC_CLIENT_ID".into(), "offline-client".into()),
        ("GSC_CLIENT_SECRET".into(), "offline-placeholder".into()),
        ("GSC_REFRESH_TOKEN".into(), "offline-refresh".into()),
        (
            "GSC_SITE_URL".into(),
            "https%3A%2F%2Fshop.example%2F".into(),
        ),
        ("GSC_START_DATE".into(), "2026-01-01".into()),
        ("GSC_END_DATE".into(), "2026-01-31".into()),
    ]);
    for site in ["sc-domain%3Aexample.com", "https%3A%2F%2Fexample.com%2F"] {
        let mut settings = env.clone();
        settings.insert("GSC_SITE_URL".into(), site.into());
        let probe = RestSourceExecutor::probe(&spec, &settings, loopback())
            .await
            .unwrap();
        assert_eq!(probe.records_found, 1);
    }
    for site in [
        "https://shop.example/",
        "sc-domain:example.com",
        " sc-domain%3Aexample.com",
        "sc-domain%3Aexample.com ",
        "foo%ZZ",
        "..",
    ] {
        let mut settings = env.clone();
        settings.insert("GSC_SITE_URL".into(), site.into());
        assert!(
            matches!(
                RestSourceExecutor::probe(&spec, &settings, loopback()).await,
                Err(RestError::Invalid("source variable value"))
            ),
            "{site}"
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("search.duckdb");
    let sync = RestSourceExecutor::sync(&spec, &env, &path, "raw", loopback())
        .await
        .unwrap();
    server.abort();
    assert_eq!(sync.pages_fetched, 2);
    let db = duckdb::Connection::open(path).unwrap();
    let matches: i64 = db.query_row(
        r#"SELECT count(*) FROM google_search_console_fivetran.keyword_page_report
           WHERE typeof(report_date) = 'DATE' AND "date" = report_date AND report_date = DATE '2026-01-02'
             AND "query" = 'blue shirts' AND page = 'https://shop.example/shirts'
             AND device = 'MOBILE' AND country = 'usa'
             AND typeof(clicks) = 'BIGINT' AND clicks = 3
             AND typeof(impressions) = 'BIGINT' AND impressions = 20
             AND typeof(ctr) = 'DOUBLE' AND ctr = 0.15
             AND typeof("position") = 'DOUBLE' AND "position" = 2.5"#,
        [], |r| r.get(0),
    ).unwrap();
    assert_eq!(matches, 1);
}

type Params = BTreeMap<String, String>;

async fn sync_preview(
    mut spec: RestSourceSpec,
    app: Router,
    dir: &tempfile::TempDir,
) -> (RestSyncReceipt, duckdb::Connection) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let env = spec
        .secret_env_names()
        .into_iter()
        .map(|name| (name.to_owned(), "offline-placeholder".into()))
        .collect();
    let path = dir.path().canonicalize().unwrap().join("preview.duckdb");
    let sync = RestSourceExecutor::sync(&spec, &env, &path, "raw", loopback())
        .await
        .unwrap();
    server.abort();
    (sync, duckdb::Connection::open(path).unwrap())
}

#[tokio::test]
async fn loop_follows_next_page_url_after_a_short_page_and_loads_both_children() {
    let spec = generate_erd_pack("loop_returns").unwrap().spec;
    let app = Router::new().route(
        "/api/v1/warehouse/return/list",
        get(|Query(q): Query<Params>| async move {
            assert_eq!(q["paginate"], "true");
            assert_eq!(q["pageSize"], "100");
            Json(match q.get("cursor").map(String::as_str) {
                None => json!({"returns":[{"id":"101","line_items":[{"line_item_id":"201"}],
                    "exchanges":[{"exchange_id":"301"}]}],
                    "nextPageUrl":"/api/v1/warehouse/return/list?paginate=true&pageSize=100&cursor=c2"}),
                Some("c2") => json!({"returns":[{"id":"102","line_items":[{"line_item_id":"202"}],
                    "exchanges":[{"exchange_id":"302"}]}],"nextPageUrl":null}),
                _ => panic!("unexpected Loop cursor"),
            })
        }),
    );
    let dir = tempfile::tempdir().unwrap();
    let (sync, db) = sync_preview(spec, app, &dir).await;
    assert_eq!(sync.pages_fetched, 2);
    let rows: String = db.query_row(
        r#"SELECT string_agg(r.id || '/' || l.line_item_id || '/' || e.exchange_id, ',' ORDER BY r.id)
           FROM loop_returns_fivetran."return" r
           JOIN loop_returns_fivetran.return_line_item l ON l.return_id = r.id
           JOIN loop_returns_fivetran.return_exchange e ON e.return_id = r.id"#,
        [], |r| r.get(0),
    ).unwrap();
    assert_eq!(rows, "101/201/301,102/202/302");
}

#[tokio::test]
async fn postscript_fetches_short_pages_until_an_empty_page() {
    let mut spec = generate_erd_pack("postscript").unwrap().spec;
    spec.streams.retain(|s| s.name == "subscribers");
    let app = Router::new().route(
        "/api/v2/subscribers",
        get(|Query(q): Query<Params>| async move {
            assert_eq!(q.len(), 2);
            assert_eq!(q["subscription_type"], "all");
            Json(match q["page"].as_str() {
                "1" => json!({"subscribers":[{"id":"101"}]}),
                "2" => json!({"subscribers":[{"id":"102"}]}),
                "3" => json!({"subscribers":[]}),
                _ => panic!("unexpected Postscript page"),
            })
        }),
    );
    let dir = tempfile::tempdir().unwrap();
    let (sync, db) = sync_preview(spec, app, &dir).await;
    assert_eq!(sync.pages_fetched, 3);
    let ids: String = db
        .query_row(
            "SELECT string_agg(id, ',' ORDER BY id) FROM postscript_fivetran.subscriber",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ids, "101,102");
}

#[tokio::test]
async fn fulfillment_returns_and_campaign_views_preserve_exact_money() {
    for (provider, amounts) in [
        (
            "shipbob",
            &[
                ("order", "total_price", "39.9802"),
                ("order_product", "unit_price", "19.9901"),
                ("shipment", "invoice_amount", "9.8701"),
                ("shipment", "shipping_cost", "7.6501"),
                ("product", "unit_price", "19.9901"),
            ][..],
        ),
        (
            "loop_returns",
            &[
                ("return", "total", "39.9802"),
                ("return", "refund", "35.0001"),
                ("return", "handling_fee", "4.9801"),
                ("return", "upsell", "3.4501"),
                ("return_line_item", "price", "39.9802"),
                ("return_exchange", "price", "43.4303"),
            ][..],
        ),
        ("postscript", &[("campaign", "revenue", "1234.5678")][..]),
    ] {
        let pack = generate_erd_pack(provider).unwrap();
        let spec = pack.spec;
        let mut app = Router::new();
        for stream in &spec.streams {
            let page1 = pack.fixtures[&format!("{}_page1.json", stream.name)].clone();
            let page2 = pack
                .fixtures
                .get(&format!("{}_page2.json", stream.name))
                .cloned();
            app = app.route(
                &stream.path,
                get(move |Query(q): Query<Params>| async move {
                    Json(match q.get("page").map(String::as_str) {
                        None | Some("1") => page1,
                        Some("2") => page2.unwrap(),
                        _ => panic!("unexpected fixture page"),
                    })
                }),
            );
        }
        let dir = tempfile::tempdir().unwrap();
        let (_, db) = sync_preview(spec, app, &dir).await;
        for (view, column, expected) in amounts {
            let sql = format!(
                r#"SELECT typeof("{column}"), "{column}"::VARCHAR FROM {provider}_fivetran."{view}""#
            );
            let (kind, amount): (String, String) = db
                .query_row(&sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap();
            assert_eq!(kind, "DECIMAL(18,4)", "{provider}.{view}.{column}");
            assert_eq!(amount, *expected, "{provider}.{view}.{column}");
        }
    }
}
