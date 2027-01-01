use std::{
    collections::BTreeSet,
    fs,
    os::unix::fs::{PermissionsExt, symlink},
};

use archway_data_rest::*;
use serde_json::{Value, json};

const PACKS: &[(&str, &str)] = &[
    (
        "stripe",
        "customers products prices balance_transactions balance_transaction_fees payment_intents \
         charges refunds payouts disputes subscriptions subscription_items invoices invoice_line_items \
         credit_notes",
    ),
    (
        "shopify",
        "orders order_line_items order_shipping_lines order_discount_codes transactions fulfillments \
         refunds order_line_refunds order_adjustments refund_shipping_lines customers products product_variants locations \
         inventory_items inventory_levels collections abandoned_checkouts",
    ),
    ("shopify_bulk", "orders order_line_items"),
    (
        "klaviyo",
        "metrics profiles campaigns flows lists segments events",
    ),
    ("salesforce", "accounts contacts opportunities leads"),
    ("zendesk", "tickets ticket_tags users organizations"),
    (
        "intercom",
        "contacts conversations conversation_parts companies",
    ),
    ("jira", "projects issues issue_changelogs users"),
    ("asana", "projects tasks users"),
    ("notion", "databases pages users"),
    (
        "meta_ads",
        "accounts campaigns ad_sets creatives ads insights",
    ),
    (
        "google_ads",
        "accounts campaigns ad_groups ads account_stats campaign_stats ad_group_stats ad_stats keyword_stats",
    ),
    (
        "ga4",
        "property_daily_metrics traffic_acquisition page_performance ecommerce_items",
    ),
    (
        "recharge",
        "customers addresses subscriptions charges charge_line_items orders order_line_items \
         discounts one_times",
    ),
    ("braze", "campaigns canvases segments campaign_analytics"),
    ("gong", "calls call_parties users workspaces"),
    ("gorgias", "tickets ticket_tags customers messages"),
    (
        "shipbob",
        "orders order_products shipments inventory products",
    ),
    ("loop_returns", "returns return_line_items return_exchanges"),
    ("google_search_console", "search_analytics"),
    ("postscript", "subscribers campaigns automations events"),
];

#[test]
fn all_packs_replay_and_query_every_view() {
    assert_eq!(
        list_erd_packs(),
        PACKS.iter().map(|p| p.0).collect::<Vec<_>>()
    );
    for &(provider, required) in PACKS {
        let pack = generate_erd_pack(provider).unwrap_or_else(|err| panic!("{provider}: {err}"));
        assert_eq!(pack.spec.schema, SOURCE_SCHEMA_V2);
        pack.spec.validate().unwrap();
        let audit = &pack.erd_audit;
        assert_eq!(audit.provider, provider);
        assert!(audit.improvements.len() >= 2);
        assert!(audit.entities.iter().all(|e| !e.primary_key.is_empty()
            && !e.grain.is_empty()
            && !e.delete_semantics.is_empty()));
        let report =
            verify_erd_pack_offline(&pack).unwrap_or_else(|err| panic!("{provider}: {err}"));
        assert!(report.offline.passed && report.offline.secrets_scrubbed);
        assert!(
            report
                .offline
                .streams
                .iter()
                .all(|s| s.duplicate_merge_keys == 0)
        );
        if provider == "stripe" {
            assert_eq!(report.table_rows["invoice_line_items"], 11);
            assert_eq!(report.view_rows["invoice_line_item"], 11);
        }
        for name in required.split_whitespace() {
            assert!(report.table_rows.contains_key(name), "{provider}.{name}");
        }
        assert_eq!(report.table_rows.len(), audit.entities.len());
        assert_eq!(report.view_rows.len(), audit.entities.len());
        for entity in &audit.entities {
            let rows = report.table_rows[&entity.table_name];
            assert!(rows > 0);
            assert_eq!(report.view_rows[&entity.compat_view], rows);
        }
        let children: usize = pack.spec.streams.iter().map(|s| s.child_tables.len()).sum();
        println!(
            "{provider}: {} streams, {children} children, {} views, {} rows, {} requests per replay",
            pack.spec.streams.len(),
            report.view_rows.len(),
            report.table_rows.values().sum::<u64>(),
            report.offline.second_sync.requests_made
        );
    }
}

const SHOPIFY_PATH: &str = "/admin/api/2026-10/graphql.json";

#[test]
fn shopify_bulk_replays_oauth_ndjson_into_typed_orders_and_lines() {
    let pack = generate_erd_pack("shopify_bulk").unwrap();
    assert_eq!(pack.spec.base_url, "https://{{var.shop_domain}}");
    assert!(
        matches!(&pack.spec.auth, AuthSpec::OAuth2ClientCredentials {
        token_url, token_header, token_prefix, ..
    } if token_url == "https://{{var.shop_domain}}/admin/oauth/access_token"
        && token_header.as_deref() == Some("X-Shopify-Access-Token")
        && token_prefix.as_deref() == Some(""))
    );
    let orders = &pack.spec.streams[0];
    let job = orders.async_job.as_ref().unwrap();
    assert_eq!(job.submit_path, SHOPIFY_PATH);
    assert_eq!(job.poll_path, SHOPIFY_PATH);
    assert_eq!(job.status_path, "data.node.status");
    assert_eq!(job.download_url_path.as_deref(), Some("data.node.url"));
    assert_eq!(job.format, AsyncDownloadFormat::Ndjson);
    assert_eq!(job.allowed_download_hosts, ["storage.googleapis.com"]);
    assert!(job.allow_empty_download);
    assert_eq!(orders.column_types["subtotal_price"], ColumnType::Decimal);
    let lines = &orders.child_tables[0];
    assert_eq!(lines.column_types["order_id"], ColumnType::Bigint);
    assert_eq!(lines.column_types["price"], ColumnType::Decimal);
    let report = verify_erd_pack_offline(&pack).unwrap();
    assert_eq!(report.view_rows["order"], 1);
    assert_eq!(report.view_rows["order_line"], 1);
    assert_eq!(report.offline.second_sync.compat_views_applied, 2);
}

#[tokio::test]
async fn shopify_resumes_orders_and_preserves_net_sales_and_inventory_joins() {
    use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
    use std::{collections::BTreeMap, sync::Arc};

    type Pages = Arc<BTreeMap<String, Value>>;
    let pack = generate_erd_pack("shopify").unwrap();
    let mut spec = pack.spec;
    assert_eq!(spec.base_url, "https://{{var.shop_domain}}");
    assert_eq!(spec.vars["shop_domain"].env, "SHOPIFY_SHOP_DOMAIN");
    spec.auth = AuthSpec::None;
    for stream in &mut spec.streams {
        if stream.name == "inventory_items" {
            assert!(stream.incremental.is_none());
            assert_eq!(stream.column_types["updated_at"], ColumnType::Timestamptz);
        }
        stream
            .headers
            .insert("x-fixture-stream".into(), stream.name.clone());
    }
    let mut fixtures = Arc::new(pack.fixtures);
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("shop.duckdb");
    let env = BTreeMap::from([(
        "SHOPIFY_SHOP_DOMAIN".into(),
        "example-shop.myshopify.com".into(),
    )]);
    for (sync, since) in ["1970-01-01T00:00:00Z", "2026-01-02T11:50:00Z"]
        .into_iter()
        .enumerate()
    {
        if sync == 1 {
            // A stock movement changes the level without touching InventoryItem.updatedAt.
            let page = Arc::make_mut(&mut fixtures)
                .get_mut("inventory_levels_page1.json")
                .unwrap();
            let level = &mut page["data"]["inventoryItem"]["inventoryLevels"]["nodes"][0];
            level["updatedAt"] = json!("2026-01-03T12:00:00Z");
            level["quantities"][0]["quantity"] = json!(7);
        }
        let app = Router::new()
            .route(
                SHOPIFY_PATH,
                post(
                    move |State(pages): State<Pages>,
                          headers: HeaderMap,
                          Json(body): Json<Value>| async move {
                        let stream = headers["x-fixture-stream"].to_str().unwrap();
                        let query = body["query"].as_str().unwrap();
                        match stream {
                            "orders" => {
                                assert!(
                                    query.contains(&format!("status:any updated_at:>={since}"))
                                );
                                assert!(!query.contains("lineItems"));
                            }
                            "order_line_items" => {
                                assert!(query.contains("lineItems(first: 50, after: $after)"));
                                let vars = &body["variables"];
                                assert_eq!(vars["order_id"], "gid://shopify/Order/101");
                                if vars["after"].is_null() {
                                    let lines: Vec<_> = (52..102).map(|id| {
                                        json!({"id":format!("gid://shopify/LineItem/{id}")})
                                    }).collect();
                                    return Json(json!({"data":{"order":{"lineItems":{
                                        "nodes": lines,
                                        "pageInfo":{"hasNextPage":true,"endCursor":"next-lines"}
                                    }}}}));
                                }
                                assert_eq!(vars["after"], "next-lines");
                            }
                            "refunds" => {
                                assert_eq!(body["variables"]["order_id"], "gid://shopify/Order/101")
                            }
                            "locations"
                            | "inventory_items"
                            | "inventory_levels"
                            | "product_variants"
                            | "order_line_refunds"
                            | "order_adjustments"
                            | "refund_shipping_lines"
                            | "order_shipping_lines" => {
                                assert!(!query.contains("updated_at:"))
                            }
                            _ => assert!(query.contains(&format!("updated_at:>={since}"))),
                        }
                        assert!(!query.contains("abandonedCheckoutUrl"));
                        Json(pages[&format!("{stream}_page1.json")].clone())
                    },
                ),
            )
            .with_state(fixtures.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        spec.base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        RestSourceExecutor::sync(
            &spec,
            &env,
            &path,
            "src_shopify",
            ExecutionOptions {
                allow_loopback_http: true,
                max_retries: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        server.abort();
    }

    let db = duckdb::Connection::open(path).unwrap();
    for table in ["src_shopify.orders", r#"shopify_fivetran."order""#] {
        let types: [String; 5] = db
            .query_row(
                &format!(
                    "SELECT typeof(id), typeof(subtotal_price), typeof(updated_at),
                             typeof(test), typeof(tags) FROM {table}"
                ),
                [],
                |r| Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?]),
            )
            .unwrap();
        assert_eq!(
            types,
            [
                "BIGINT",
                "DECIMAL(18,4)",
                "TIMESTAMP WITH TIME ZONE",
                "BOOLEAN",
                "JSON"
            ]
        );
    }
    let amounts: [String; 4] = db
        .query_row(
            r#"SELECT
                 ((SELECT SUM(price * quantity) FROM shopify_fivetran.order_line)
                     - SUM(total_discounts))::VARCHAR,
                 SUM(subtotal_price)::VARCHAR,
                 (SUM(subtotal_price) - (SELECT SUM(subtotal)
                     FROM shopify_fivetran.order_line_refund))::VARCHAR,
                 SUM(current_subtotal_price)::VARCHAR
               FROM shopify_fivetran."order""#,
            [],
            |r| Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?]),
        )
        .unwrap();
    assert_eq!(amounts, ["100.2500", "100.2500", "80.2500", "80.2500"]);

    // The 51st line carries the refund, discount and tax. Replaying both pages must merge it once.
    let lines: (i64, i64, i64) = db
        .query_row(
            r#"SELECT count(*), count(DISTINCT "index"), min("index")
           FROM shopify_fivetran.order_line WHERE order_id = 101"#,
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(lines, (51, 51, 0));

    // dbt_shopify casts the REST-style line ID to numeric and joins allocations separately.
    let line: (String, i64, String, String) = db.query_row(
        r#"SELECT raw.id, l.id::BIGINT, d.amount::VARCHAR, t.price::VARCHAR
           FROM shopify_fivetran.order_line l
           JOIN src_shopify.order_line_items raw ON raw.order_id = l.order_id AND raw.id = 'gid://shopify/LineItem/' || l.id
           JOIN shopify_fivetran.discount_allocation d ON d.order_line_id = l.id
           JOIN shopify_fivetran.tax_line t ON t.order_line_id = l.id
           WHERE l."index" = 50 AND typeof(raw.order_id) = 'BIGINT'"#,
        [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))
    ).unwrap();
    assert_eq!(
        line,
        (
            "gid://shopify/LineItem/102".into(),
            102,
            "10.1250".into(),
            "5.0000".into()
        )
    );

    let cost: String = db.query_row(
        r#"SELECT i.cost::VARCHAR
           FROM shopify_fivetran."order" o
           JOIN shopify_fivetran.order_line l ON l.order_id = o.id
           JOIN shopify_fivetran.refund r ON r.order_id = o.id
           JOIN shopify_fivetran.order_line_refund lr ON lr.refund_id = r.id AND lr.order_line_id = l.id
           JOIN shopify_fivetran.order_adjustment a ON a.refund_id = r.id
           JOIN shopify_fivetran.order_discount_code d ON d.order_id = o.id
           JOIN shopify_fivetran.fulfillment f ON f.order_id = o.id
           JOIN shopify_fivetran.product_variant v ON v.id = l.variant_id
           JOIN shopify_fivetran.inventory_item i ON i.id = v.inventory_item_id
           JOIN shopify_fivetran.inventory_level il ON il.inventory_item_id = i.id
           JOIN shopify_fivetran.inventory_quantity q ON q.inventory_level_id = il.id
           JOIN shopify_fivetran.location loc ON loc.id = il.location_id
           JOIN shopify_fivetran."transaction" tx ON tx.order_id = o.id
           WHERE o.id = 101 AND o.order_number = 1001 AND r.total_refunded = o.total_refunded
             AND lr.restock_type = 'return'
             AND a.order_id = o.id AND a.kind = 'refund_discrepancy' AND d.code = 'SAVE'
             AND tx.kind = 'sale' AND tx.status = 'success' AND f.tracking_number IS NOT NULL
             AND q.name = 'available' AND q.quantity = 7 AND il.updated_at > i.updated_at"#,
        [], |r| r.get(0)
    ).unwrap();
    assert_eq!(cost, "12.3400");
}

#[test]
fn exports_are_reproducible_private_and_refuse_symlinks() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let out = root.join("project");
    fs::create_dir(&out).unwrap();
    fs::write(out.join("unrelated"), "keep").unwrap();
    assert!(matches!(
        write_erd_pack("meta_ads", &out, false),
        Err(RestError::Exists)
    ));
    let first = write_erd_pack("meta_ads", &out, true).unwrap();
    assert_eq!(fs::read_to_string(out.join("unrelated")).unwrap(), "keep");
    let read = || {
        let mut names = vec![
            "source.rest.json".to_string(),
            "erd-audit.json".into(),
            "compat_views.sql".into(),
        ];
        names.extend(first.fixtures.keys().map(|name| format!("fixtures/{name}")));
        names
            .iter()
            .map(|name| {
                let file = out.join(name);
                assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
                fs::read_to_string(file).unwrap()
            })
            .collect::<Vec<_>>()
    };
    let original = read();
    serde_json::from_str::<RestSourceSpec>(&original[0])
        .unwrap()
        .validate()
        .unwrap();
    let audit: ErdPackAudit = serde_json::from_str(&original[1]).unwrap();
    assert_eq!(audit.provider, "meta_ads");
    assert_eq!(original[2], first.compat_views_sql);
    write_erd_pack("meta_ads", &out, true).unwrap();
    assert_eq!(original, read());
    for name in [
        "fixtures",
        "source.rest.json",
        "compat_views.sql",
        "erd-audit.json",
        "fixtures/ads_page1.json",
    ] {
        let link = out.join(name);
        let original = root.join("original");
        fs::rename(&link, &original).unwrap();
        symlink(&original, &link).unwrap();
        assert!(write_erd_pack("meta_ads", &out, true).is_err());
        fs::remove_file(link.clone()).unwrap();
        fs::rename(original, link).unwrap();
    }
    let link = root.join("link");
    symlink(&out, &link).unwrap();
    assert!(write_erd_pack("meta_ads", &link.join("nested"), true).is_err());
}

#[test]
fn rejects_inconsistent_contracts_and_unsafe_artifacts() {
    assert!(generate_erd_pack("unknown").is_err());
    let original = erd_blueprint("stripe").unwrap();
    let mut b = original.clone();
    b.improvements.truncate(1);
    assert!(generate_erd_pack_from_blueprint(&b).is_err());
    let mut b = original.clone();
    b.streams[0].entities[0]
        .pii_columns
        .push("not_a_column".into());
    assert!(generate_erd_pack_from_blueprint(&b).is_err());
    let mut b = original.clone();
    b.streams[0].entities[0]
        .foreign_keys
        .insert("id".into(), "unknown.id".into());
    assert!(generate_erd_pack_from_blueprint(&b).is_err());
    let mut b = original.clone();
    b.streams[0].entities[0].compat_view = "bad\"name".into();
    assert!(generate_erd_pack_from_blueprint(&b).is_err());
    let mut b = original;
    for i in 0..513 {
        let column = format!("custom_{i}");
        b.streams[0].spec.column_map.insert(column.clone(), column);
    }
    assert!(generate_erd_pack_from_blueprint(&b).is_err());
    let mut pack = generate_erd_pack("stripe").unwrap();
    pack.fixtures.insert("../outside".into(), json!({}));
    assert!(verify_erd_pack_offline(&pack).is_err());
    let temp = tempfile::tempdir().unwrap();
    let out = temp.path().canonicalize().unwrap();
    assert!(matches!(
        write_generated_pack(&pack, &out, true),
        Err(RestError::Invalid(_))
    ));
    assert!(fs::read_dir(out).unwrap().next().is_none());
    let mut pack = generate_erd_pack("stripe").unwrap();
    pack.compat_views_sql.push_str("SELECT 1;");
    assert!(verify_erd_pack_offline(&pack).is_err());
    let mut pack = generate_erd_pack("stripe").unwrap();
    pack.erd_audit.improvements[0].archway_improvement.clear();
    assert!(verify_erd_pack_offline(&pack).is_err());
}

#[test]
fn shopify_child_connections_bind_the_parent_and_cursor() {
    let pack = generate_erd_pack("shopify").unwrap();
    for (stream, parent, collection, limit) in [
        ("order_shipping_lines", "orders", "shippingLines", 50),
        ("product_variants", "products", "variants", 100),
        ("inventory_levels", "inventory_items", "inventoryLevels", 50),
        ("order_line_refunds", "refunds", "refundLineItems", 100),
        ("order_adjustments", "refunds", "orderAdjustments", 100),
        (
            "refund_shipping_lines",
            "refunds",
            "refundShippingLines",
            100,
        ),
    ] {
        let spec = pack.spec.streams.iter().find(|s| s.name == stream).unwrap();
        let query = spec.body.as_ref().unwrap()["query"].as_str().unwrap();
        assert!(query.contains(&format!("{collection}(first: {limit}, after: $after)")));
        assert_eq!(spec.parent_stream.as_ref().unwrap().stream, parent);
        assert!(
            matches!(&spec.pagination,PaginationSpec::Cursor{next_path, ..}
            if next_path.ends_with(&format!(".{collection}.pageInfo.endCursor")))
        );
    }
}

#[tokio::test]
async fn stripe_and_jira_fetch_child_pages_for_each_parent() {
    use axum::{Json, Router, extract::Query, routing::get};
    use std::collections::BTreeMap;
    type QueryParams = BTreeMap<String, String>;
    let stripe = generate_erd_pack("stripe").unwrap();
    for name in ["invoice_line_items", "subscription_items"] {
        let stream = stripe.spec.streams.iter().find(|s| s.name == name).unwrap();
        assert_eq!(stream.max_pages, 10_000);
        assert_eq!(stream.query_params["limit"], "100");
    }
    let invoices = stripe.fixtures["invoices_page1.json"].clone();
    let first_lines = stripe.fixtures["invoice_line_items_page1.json"].clone();
    let last_line = stripe.fixtures["invoice_line_items_page2.json"].clone();
    let subscriptions = stripe.fixtures["subscriptions_page1.json"].clone();
    let jira = generate_erd_pack("jira").unwrap();
    let issues = jira.fixtures["issues_page1.json"].clone();
    let router = Router::new()
        .route("/v1/invoices", get(move || async { Json(invoices) }))
        .route(
            "/v1/invoices/in_demo/lines",
            get(move |Query(q): Query<QueryParams>| async move {
                assert_eq!(q.get("limit").map(String::as_str), Some("100"));
                Json(match q.get("starting_after") {
                    None => first_lines,
                    Some(key) => {
                        assert_eq!(key, "il_10");
                        last_line
                    }
                })
            }),
        )
        .route(
            "/v1/subscriptions",
            get(move || async { Json(subscriptions) }),
        )
        .route(
            "/v1/subscription_items",
            get(|Query(q): Query<QueryParams>| async move {
                assert_eq!(q.get("limit").map(String::as_str), Some("100"));
                assert_eq!(q["subscription"], "sub_demo");
                Json(match q.get("starting_after") {
                    None => json!({"data":[{"id":"si_first"}],"has_more":true}),
                    Some(key) => {
                        assert_eq!(key, "si_first");
                        json!({"data":[{"id":"si_last"}],"has_more":false})
                    }
                })
            }),
        )
        .route(
            "/rest/api/3/search/jql",
            get(move |Query(q): Query<QueryParams>| async move {
                assert!(!q.contains_key("expand"));
                Json(issues)
            }),
        )
        .route(
            "/rest/api/3/issue/10001/changelog",
            get(|Query(q): Query<QueryParams>| async move {
                assert_eq!(q["maxResults"], "50");
                let start = q["startAt"].parse::<u32>().unwrap();
                assert!([0, 50, 100].contains(&start));
                let values: Vec<_> = (start..(start + 50).min(101))
                    .map(|id| json!({"id":id}))
                    .collect();
                Json(json!({"startAt":start,"maxResults":50,"total":101,"values":values}))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("children.duckdb");
    for (mut spec, names, expected) in [
        (
            stripe.spec,
            vec![
                "invoices",
                "invoice_line_items",
                "subscriptions",
                "subscription_items",
            ],
            vec![(1, 1), (11, 2), (1, 1), (2, 2)],
        ),
        (
            jira.spec,
            vec!["issues", "issue_changelogs"],
            vec![(1, 1), (101, 3)],
        ),
    ] {
        spec.base_url = base.clone();
        spec.auth = AuthSpec::None;
        spec.streams.retain(|s| names.contains(&s.name.as_str()));
        let receipt = RestSourceExecutor::sync(
            &spec,
            &BTreeMap::new(),
            &path,
            &spec.name,
            ExecutionOptions {
                allow_loopback_http: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let loaded: Vec<_> = receipt
            .streams
            .iter()
            .map(|s| (s.rows_loaded, s.pages_fetched))
            .collect();
        assert_eq!(loaded, expected);
    }
    server.abort();
}

#[tokio::test]
async fn multi_page_stripe_uses_last_id_and_normalizes_only_the_projection() {
    use axum::{Json, Router, extract::Query, routing::get};
    use std::collections::BTreeMap;
    let router = Router::new().route(
        "/v1/customers",
        get(|Query(q): Query<BTreeMap<String, String>>| async move {
            assert_eq!(q["limit"], "100");
            let first = !q.contains_key("starting_after");
            if !first {
                assert_eq!(q["starting_after"], "first");
            }
            let mut row = json!({"id":if first {"first"} else {"second"},"created":1735689600,
            "metadata":{"nested":[1,2]}});
            for n in 0..600 {
                row[format!("custom_{n}")] = json!(n);
            }
            Json(json!({"data":[row],"has_more":first}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut spec = generate_erd_pack("stripe").unwrap().spec;
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    spec.auth = AuthSpec::None;
    spec.streams.truncate(1);
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("example.duckdb");
    let receipt = RestSourceExecutor::sync(
        &spec,
        &BTreeMap::new(),
        &path,
        "raw",
        ExecutionOptions {
            allow_loopback_http: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    task.abort();
    assert_eq!(receipt.rows_loaded, 2);
    let db = duckdb::Connection::open(path).unwrap();
    let (cursor, created, raw): (String, i64, String) = db
        .query_row(
            "SELECT _archway_cursor, epoch(created_at)::BIGINT, _archway_raw_json
             FROM raw.customers WHERE id='second' AND typeof(created_at)='TIMESTAMP WITH TIME ZONE'
             AND typeof(metadata)='JSON' AND typeof(delinquent)='BOOLEAN' AND typeof(balance)='BIGINT'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(created, 1735689600);
    assert_eq!(cursor, "2025-01-01T00:00:00Z");
    let raw: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(raw["created"], 1735689600);
    assert_eq!(raw["custom_599"], 599);
    assert_eq!(raw["metadata"]["nested"], json!([1, 2]));
    let mut stmt = db.prepare("SELECT column_name FROM information_schema.columns WHERE table_schema='raw' AND table_name='customers'").unwrap();
    let names = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<duckdb::Result<BTreeSet<_>>>()
        .unwrap();
    assert_eq!(names.len(), spec.streams[0].column_map.len() + 4);
    assert!(names.contains("email") && !names.contains("custom_0"));
}

#[test]
fn commerce_lists_use_provider_limits_and_incremental_fields() {
    let stripe = generate_erd_pack("stripe").unwrap();
    for stream in &stripe.spec.streams {
        assert_eq!(stream.query_params["limit"], "100");
        assert!(matches!(stream.pagination, PaginationSpec::Stripe));
        if stream.name == "subscriptions" {
            assert_eq!(stream.query_params["status"], "all");
        }
        match stream.name.as_str() {
            "balance_transactions" => {
                let inc = stream.incremental.as_ref().unwrap();
                assert_eq!(inc.cursor_field, "created");
                assert_eq!(inc.cursor_param, "created[gte]");
                assert_eq!(inc.cursor_location, CursorLocation::QueryParam);
                assert_eq!(inc.cursor_format, CursorFormat::EpochSeconds);
                assert_eq!(inc.lookback_seconds, 90 * 86_400);
            }
            _ => assert!(stream.incremental.is_none(), "{}", stream.name),
        }
    }
    let recharge = generate_erd_pack("recharge").unwrap();
    for stream in &recharge.spec.streams {
        assert_eq!(stream.query_params["limit"], "250");
        match stream.name.as_str() {
            "subscriptions" | "one_times" => {
                assert_eq!(
                    stream.column_types["next_charge_scheduled_at"],
                    ColumnType::Date
                );
            }
            "charges" | "orders" => {
                assert_eq!(stream.column_types["scheduled_at"], ColumnType::Date)
            }
            _ => {}
        }
        if stream.name == "one_times" {
            assert_eq!(stream.path, "/onetimes");
            assert_eq!(stream.records_path, "onetimes");
        }
        assert!(matches!(
            &stream.pagination,
            PaginationSpec::Cursor {
                next_path, param, location: CursorLocation::QueryParam, omit_incremental_on_next_page: true,
            }
                if next_path == "next_cursor" && param == "cursor"
        ));
        let inc = stream.incremental.as_ref().unwrap();
        assert_eq!(inc.cursor_field, "updated_at");
        assert_eq!(inc.cursor_param, "updated_at_min");
        assert_eq!(inc.cursor_location, CursorLocation::QueryParam);
        assert_eq!(inc.cursor_format, CursorFormat::Iso8601);
        assert_eq!(inc.lookback_seconds, 300);
    }
}

#[tokio::test]
async fn commerce_replays_send_lookbacks_and_join_typed_child_views() {
    use axum::{Json, Router, extract::Query, routing::get};
    use std::collections::BTreeMap;
    for (provider, stream, endpoint, param, resume, sql) in [
        (
            "stripe",
            "balance_transactions",
            "/v1/balance_transactions",
            "created[gte]",
            "1728345600",
            r#"SELECT count(*) FROM raw.balance_transactions t
               JOIN stripe_fivetran.fee f ON t.id=f.balance_transaction_id
               JOIN stripe_fivetran.balance_transaction b ON t.id=b.id
               WHERE t.amount=900 AND t.net=844 AND t.fee=f.amount AND f.amount=56
                 AND typeof(t.amount)='BIGINT' AND typeof(f.amount)='BIGINT'
                 AND f."type"=f.fee_type AND b."type"=t.txn_type"#,
        ),
        (
            "recharge",
            "orders",
            "/orders",
            "updated_at_min",
            "2026-01-15T23:55:00Z",
            r#"SELECT count(*) FROM raw.orders o
               JOIN raw.order_line_items i ON i.order_id=o.id
               JOIN recharge_fivetran."order" v ON o.id=v.id
               JOIN recharge_fivetran.order_line_item l ON o.id=l.order_id
               WHERE v."type"=o.order_type AND o.charge_id=403 AND o.customer_id=401
                 AND typeof(o.scheduled_at)='DATE' AND o.scheduled_at=DATE '2026-01-15'
                 AND o.processed_at=TIMESTAMPTZ '2026-01-15 01:00:00+00'
                 AND typeof(o.updated_at)='TIMESTAMP WITH TIME ZONE'
                 AND typeof(i.order_id)='BIGINT' AND typeof(i.properties)='JSON'
                 AND typeof(i.unit_price)='DECIMAL(18,4)' AND l.unit_price=9.00
                 AND l.purchase_item_id=402 AND l.total_price=o.total_price"#,
        ),
    ] {
        let pack = generate_erd_pack(provider).unwrap();
        let page = pack.fixtures[&format!("{stream}_page1.json")].clone();
        let (send, queries) = std::sync::mpsc::channel();
        let router = Router::new().route(
            endpoint,
            get(
                move |Query(q): Query<BTreeMap<String, String>>| async move {
                    send.send(q).unwrap();
                    Json(page)
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut spec = pack.spec;
        spec.base_url = format!("http://{}", listener.local_addr().unwrap());
        spec.auth = AuthSpec::None;
        spec.streams.retain(|s| s.name == stream);
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().canonicalize().unwrap().join("commerce.duckdb");
        for expected in [None, Some(resume)] {
            RestSourceExecutor::sync(
                &spec,
                &BTreeMap::new(),
                &path,
                "raw",
                ExecutionOptions {
                    allow_loopback_http: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let query = queries.try_recv().unwrap();
            assert_eq!(
                query["limit"],
                if provider == "stripe" { "100" } else { "250" }
            );
            assert_eq!(query.get(param).map(String::as_str), expected);
        }
        server.abort();
        let db = duckdb::Connection::open(path).unwrap();
        let matches: i64 = db.query_row(sql, [], |r| r.get(0)).unwrap();
        assert_eq!(matches, 1, "{provider}");
    }
}

#[tokio::test]
async fn report_pagination_binds_post_bodies_and_follows_job_downloads() {
    use axum::{
        Json, Router,
        http::{HeaderMap, Uri},
        routing::{get, post},
    };
    use std::collections::BTreeMap;
    let router = Router::new()
        .route(
            "/oauth/token",
            post(|bytes: axum::body::Bytes| async move {
                let form: BTreeMap<_, _> = url::form_urlencoded::parse(&bytes).collect();
                assert_eq!(form["grant_type"], "refresh_token");
                assert_eq!(form["refresh_token"], "offline-refresh");
                assert_eq!(form["client_id"], "offline-client");
                assert_eq!(form["client_secret"], "offline-secret");
                Json(json!({"access_token":"offline-issued","expires_in":3600,"token_type":"Bearer"}))
            }),
        )
        .route(
            "/v1beta/properties/456:runReport",
            post(|uri: Uri, headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["authorization"], "Bearer offline-issued");
                assert!(uri.query().is_none());
                assert_eq!(body["limit"], 1);
                Json(if body["offset"] == 0 {
                    let metrics: Vec<_> = body["metrics"].as_array().unwrap().iter().map(|m| {
                        let value = match m["name"].as_str().unwrap() {
                            "purchaseRevenue" => "12.3456",
                            "keyEvents" => "1.5",
                            "sessions" => "24",
                            _ => "0",
                        };
                        json!({"value":value})
                    }).collect();
                    json!({"rows":[{"dimensionValues":[{"value":"20260203"}],"metricValues":metrics}]})
                } else {
                    assert_eq!(body["offset"], 1);
                    json!({"dimensionHeaders":[{"name":"date"}]})
                })
            }),
        )
        .route(
            "/v24/customers/1234567890/googleAds:search",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["authorization"], "Bearer offline-issued");
                assert_eq!(headers["developer-token"], "offline-developer");
                let query = body["query"].as_str().unwrap();
                if query.contains("FROM ad_group_ad") {
                    assert_eq!(headers["login-customer-id"], "9876543210");
                    return Json(json!({"results":[{
                        "adGroup":{"id":"30"},
                        "adGroupAd":{"ad":{"id":"40","type":"TEXT_AD","finalUrls":["https://example.com/catalog"]}}
                    }]}));
                }
                assert!(query.contains("LAST_30_DAYS"));
                assert!(!headers.contains_key("login-customer-id"));
                let first = body.get("pageToken").is_none();
                let mut page = json!({"results":[{
                    "customer":{"id":"1234567890"}, "campaign":{"id":"20"},
                    "segments":{"date":"2026-02-03","device":if first {"DESKTOP"} else {"MOBILE"},"adNetworkType":"SEARCH"},
                    "metrics":{"costMicros":"9007199254740993","conversions":1.5}
                }]});
                if first {
                    page["nextPageToken"] = json!("next");
                } else {
                    assert_eq!(body["pageToken"], "next");
                }
                Json(page)
            }),
        )
        .route(
            "/submit",
            post(|| async { Json(json!({"report_run_id":"123"})) }),
        )
        .route(
            "/poll/123",
            get(|| async { Json(json!({"async_status":"Job Completed"})) }),
        )
        .route(
            "/download/123",
            get(|uri: Uri| async move {
                let mut payload =
                    json!({"data":[{"account_id":"12","ad_id":"34","date_start":"2026-01-01"}]});
                if uri.query().is_none() {
                    payload["paging"] = json!({"next":"?after=2"});
                } else {
                    assert_eq!(uri.query(), Some("after=2"));
                    payload["data"][0]["date_start"] = json!("2026-01-02");
                }
                Json(payload)
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap().join("reports.duckdb");
    for (provider, name, expected, requests) in [
        ("ga4", "property_daily_metrics", 1, 3),
        ("google_ads", "campaign_stats", 2, 3),
        ("google_ads", "ads", 1, 2),
        ("meta_ads", "insights", 2, 4),
    ] {
        let mut spec = generate_erd_pack(provider).unwrap().spec;
        spec.base_url = base.clone();
        spec.streams.retain(|s| s.name == name);
        let s = &mut spec.streams[0];
        if let PaginationSpec::Offset { page_size, .. } = &mut s.pagination {
            *page_size = 1;
        } else if let Some(job) = &mut s.async_job {
            job.submit_path = "/submit".into();
            job.poll_path = "/poll/{job_id}".into();
            job.download_path = Some("/download/{job_id}".into());
        }
        let mut env: BTreeMap<String, String> = spec
            .secret_env_names()
            .into_iter()
            .map(|name| (name.to_owned(), "offline-placeholder".into()))
            .collect();
        if provider == "meta_ads" {
            env.insert("META_ADS_ACCOUNT_ID".into(), "act_12".into());
        } else if matches!(provider, "ga4" | "google_ads") {
            let AuthSpec::OAuth2RefreshToken { token_url, .. } = &mut spec.auth else {
                panic!("expected OAuth refresh for {provider}");
            };
            assert_eq!(token_url, "https://oauth2.googleapis.com/token");
            *token_url = format!("{base}/oauth/token");
            let prefix = provider.to_ascii_uppercase();
            env = BTreeMap::from([
                (format!("{prefix}_CLIENT_ID"), "offline-client".into()),
                (format!("{prefix}_CLIENT_SECRET"), "offline-secret".into()),
                (format!("{prefix}_REFRESH_TOKEN"), "offline-refresh".into()),
            ]);
            if provider == "ga4" {
                env.insert("GA4_PROPERTY_ID".into(), " properties/456 ".into());
            } else {
                env.insert("GOOGLE_ADS_CUSTOMER_ID".into(), " 123-456-7890 ".into());
                env.insert(
                    "GOOGLE_ADS_DEVELOPER_TOKEN".into(),
                    "offline-developer".into(),
                );
                if name == "ads" {
                    env.insert("GOOGLE_ADS_LOGIN_CUSTOMER_ID".into(), "9876543210".into());
                }
            }
        }
        let report = RestSourceExecutor::sync(
            &spec,
            &env,
            &path,
            provider,
            ExecutionOptions {
                allow_loopback_http: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(report.rows_loaded, expected);
        assert_eq!(report.requests_made, requests);
    }
    server.abort();

    let db = duckdb::Connection::open(path).unwrap();
    for query in [
        "SELECT count(*) FROM ga4.property_daily_metrics WHERE typeof(date) = 'DATE'
          AND date = DATE '2026-02-03' AND typeof(sessions) = 'BIGINT' AND sessions = 24
          AND typeof(purchase_revenue) = 'DECIMAL(18,4)' AND purchase_revenue = 12.3456
          AND typeof(key_events) = 'DOUBLE' AND key_events = 1.5",
        "SELECT count(*) FROM ga4_fivetran.property_daily_metrics WHERE date = DATE '2026-02-03'
          AND purchase_revenue = 12.3456",
        "SELECT count(*) FROM google_ads.campaign_stats WHERE typeof(cost_micros) = 'BIGINT'
          AND cost_micros = 9007199254740993 AND typeof(conversions) = 'DOUBLE'
          AND conversions = 1.5 AND device = 'MOBILE'",
        "SELECT count(*) FROM google_ads_fivetran.campaign_stats WHERE id = 20
          AND device = 'DESKTOP' AND date = DATE '2026-02-03'",
        "SELECT count(*) FROM google_ads.ads WHERE typeof(final_urls) = 'JSON'
          AND json_extract_string(final_urls, '$[0]') = 'https://example.com/catalog'",
        "SELECT count(*) FROM google_ads_fivetran.ad_history WHERE id = 40 AND type = 'TEXT_AD'",
    ] {
        let count: i64 = db.query_row(query, [], |r| r.get(0)).unwrap();
        assert_eq!(count, 1, "{query}");
    }
}

#[test]
fn compatibility_views_quote_and_cast_for_each_dialect() {
    let mut pack = generate_erd_pack("stripe").unwrap();
    pack.spec.streams.truncate(1);
    pack.erd_audit.entities.truncate(1);
    pack.spec.streams[0]
        .column_types
        .insert("balance".into(), ColumnType::Decimal);
    for (dialect, view, source, decimal, timestamp, text, boolean, json_expr) in [
        (
            SqlDialect::DuckDb,
            r#""adapter"."customer""#,
            r#""src_store"."customers""#,
            "DECIMAL(18,4)",
            "TIMESTAMPTZ",
            "VARCHAR",
            "BOOLEAN",
            r#"CAST("metadata" AS JSON)"#,
        ),
        (
            SqlDialect::Postgres,
            r#""adapter"."customer""#,
            r#""src_store"."customers""#,
            "DECIMAL(18,4)",
            "TIMESTAMPTZ",
            "VARCHAR",
            "BOOLEAN",
            r#"CAST("metadata" AS JSON)"#,
        ),
        (
            SqlDialect::BigQuery,
            "`adapter.customer`",
            "`src_store.customers`",
            "NUMERIC",
            "TIMESTAMP",
            "STRING",
            "BOOL",
            "PARSE_JSON(`metadata`)",
        ),
        (
            SqlDialect::Snowflake,
            r#""adapter"."customer""#,
            r#""src_store"."customers""#,
            "DECIMAL(18,4)",
            "TIMESTAMP_TZ",
            "VARCHAR",
            "BOOLEAN",
            r#"PARSE_JSON("metadata")"#,
        ),
    ] {
        let options = CompatViewOptions {
            dialect,
            source_schema: "src_store".into(),
            view_schema: "adapter".into(),
            catalog: None,
        };
        let sql = render_compat_views_sql(&pack.spec, &pack.erd_audit, &options).unwrap();
        let q = if dialect == SqlDialect::BigQuery {
            '`'
        } else {
            '"'
        };
        let create = if dialect == SqlDialect::Postgres {
            format!("DROP VIEW IF EXISTS {view};\nCREATE VIEW")
        } else {
            "CREATE OR REPLACE VIEW".to_owned()
        };
        assert_eq!(
            sql,
            format!(
                "-- Archway Data is independent. Fivetran is a trademark of Fivetran Inc.\nCREATE SCHEMA IF NOT EXISTS {q}adapter{q};\n\
            {create} {view} AS\n  SELECT {q}_archway_extracted_at{q} AS {q}_fivetran_synced{q}, \
            CAST({q}balance{q} AS {decimal}) AS {q}balance{q}, \
            CAST({q}created_at{q} AS {timestamp}) AS {q}created_at{q}, \
            CAST({q}currency{q} AS {text}) AS {q}currency{q}, \
            CAST({q}delinquent{q} AS {boolean}) AS {q}delinquent{q}, \
            CAST({q}description{q} AS {text}) AS {q}description{q}, \
            CAST({q}email{q} AS {text}) AS {q}email{q}, CAST({q}id{q} AS {text}) AS {q}id{q}, \
            {json_expr} AS {q}metadata{q}, CAST({q}name{q} AS {text}) AS {q}name{q}, \
            CAST({q}created_at{q} AS {timestamp}) AS {q}created{q}\n  FROM {source};\n"
            )
        );
        // PostgreSQL would truncate a 64-byte schema to another schema's name.
        let long = CompatViewOptions {
            view_schema: "v".repeat(64),
            ..options
        };
        assert_eq!(
            render_compat_views_sql(&pack.spec, &pack.erd_audit, &long).is_err(),
            dialect == SqlDialect::Postgres
        );
    }
}

#[tokio::test]
async fn reports_keep_both_item_categories_and_clear_an_empty_ads_account() {
    use axum::{Json, Router, routing::post};
    use std::collections::BTreeMap;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("reports.duckdb");
    let date = (chrono::Utc::now().date_naive() - chrono::Days::new(1)).to_string();
    for (provider, name, account, response_account) in [
        ("ga4", "ecommerce_items", "456", Some("456")),
        ("google_ads", "campaign_stats", "123", Some("123")),
        ("google_ads", "campaign_stats", "789", Some("789")),
        ("google_ads", "campaign_stats", "123", Some("789")),
        ("google_ads", "campaign_stats", "123", None),
    ] {
        let empty = response_account.is_none();
        let pack = generate_erd_pack(provider).unwrap();
        let mut spec = pack.spec;
        for stream in &spec.streams {
            let daily = provider == "ga4" || stream.name.ends_with("_stats");
            assert_eq!(
                stream.replace_window.as_ref().map(|w| w.lookback_days),
                daily.then_some(29)
            );
        }
        spec.streams.retain(|s| s.name == name);
        spec.auth = AuthSpec::None;
        let mut page = pack.fixtures[&format!("{name}_page1.json")].clone();
        let var = if provider == "ga4" {
            let mut row = page["rows"][0].clone();
            row["dimensionValues"][0]["value"] = json!(date.replace('-', ""));
            row["metricValues"][3]["value"] = json!("40");
            let mut other = row.clone();
            other["dimensionValues"][4]["value"] = json!("Other");
            other["metricValues"][3]["value"] = json!("60");
            page["rows"] = json!([row, other]);
            page["rowCount"] = json!(2);
            "GA4_PROPERTY_ID"
        } else {
            let row = &mut page["results"][0];
            row["customer"]["id"] = json!(response_account);
            row["segments"]["date"] = json!(date);
            row["metrics"]["costMicros"] = json!("100000000");
            if empty {
                page["results"] = json!([]);
            }
            "GOOGLE_ADS_CUSTOMER_ID"
        };
        let env = BTreeMap::from([(var.to_owned(), account.to_owned())]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        spec.base_url = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(post(move || async move { Json(page) }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let result = RestSourceExecutor::sync(
            &spec,
            &env,
            &path,
            provider,
            ExecutionOptions {
                allow_loopback_http: true,
                checkpoint_every_pages: Some(1),
                ..Default::default()
            },
        )
        .await;
        server.abort();
        if response_account.is_some_and(|id| id != account) {
            assert!(matches!(result, Err(RestError::Response(_))));
        } else {
            result.unwrap();
        }
        let db = duckdb::Connection::open(&path).unwrap();
        if provider == "ga4" {
            let totals:(i64,String) = db.query_row(
                "SELECT count(DISTINCT item_category),sum(item_revenue)::VARCHAR FROM ga4.ecommerce_items",
                [],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
            assert_eq!(totals, (2, "100.0000".into()));
        } else {
            let spend: (i64, i64) = db
                .query_row(
                    "SELECT coalesce(sum(cost_micros) FILTER (WHERE customer_id=123),0)::BIGINT,
                    coalesce(sum(cost_micros) FILTER (WHERE customer_id=789),0)::BIGINT
                 FROM google_ads.campaign_stats",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(spend.0, if empty { 0 } else { 100_000_000 });
            if empty {
                assert_eq!(spend.1, 100_000_000);
            }
        }
    }
}

#[tokio::test]
async fn stripe_replays_old_refunds_and_credit_notes_after_status_changes() {
    use axum::{Json, Router, http::Uri, routing::get};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("mutable.duckdb");
    let mut spec = generate_erd_pack("stripe").unwrap().spec;
    spec.auth = AuthSpec::None;
    spec.streams
        .retain(|s| matches!(s.name.as_str(), "refunds" | "credit_notes"));
    for (refund, credit) in [("pending", "issued"), ("succeeded", "void")] {
        let app = Router::new().fallback(get(move |uri: Uri| async move {
            assert_eq!(uri.query(), Some("limit=100"));
            let status = match uri.path() {
                "/v1/refunds" => refund,
                "/v1/credit_notes" => credit,
                _ => panic!("unexpected resource"),
            };
            Json(json!({"data":[{"id":"old","created":1,"status":status},{"id":"new","created":1735776000}],"has_more":false}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        spec.base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        RestSourceExecutor::sync(
            &spec,
            &Default::default(),
            &path,
            "raw",
            ExecutionOptions {
                allow_loopback_http: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        server.abort();
        let db = duckdb::Connection::open(&path).unwrap();
        let statuses:(String,String)=db.query_row(
            "SELECT r.status,c.status FROM raw.refunds r JOIN raw.credit_notes c USING (id) WHERE id='old'",
            [],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
        assert_eq!(statuses, (refund.into(), credit.into()));
    }
}

// Google reports by the account or property's local date; the loader replaces by UTC date.
// Model a local "today" one day behind UTC (UTC-8 before 08:00 UTC), equal to UTC, or one day
// ahead (UTC+12 after 12:00 UTC) and check each window against the rows it deletes.
async fn sync_report(
    provider: &str,
    spec: &RestSourceSpec,
    path: &std::path::Path,
    dates: Vec<chrono::NaiveDate>,
    value: u32,
) {
    use axum::{Json, Router, routing::post};
    let ga4 = provider == "ga4";
    let rows: Vec<Value> = dates
        .iter()
        .map(|d| {
            if ga4 {
                let mut metrics = vec![json!({"value":"0"}); 9];
                metrics[3] = json!({"value": value.to_string()});
                json!({"dimensionValues":[{"value":d.format("%Y%m%d").to_string()}],"metricValues":metrics})
            } else {
                json!({"customer":{"id":"123"},"campaign":{"id":"20"},
                    "segments":{"date":d.to_string(),"device":"DESKTOP","adNetworkType":"SEARCH"},
                    "metrics":{"clicks":value.to_string()}})
            }
        })
        .collect();
    let page = if ga4 {
        json!({"dimensionHeaders":[{"name":"date"}],"rows":rows,"rowCount":dates.len()})
    } else {
        json!({"results":rows})
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut spec = spec.clone();
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(post(move || async move { Json(page) }));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (var, id) = if ga4 {
        ("GA4_PROPERTY_ID", "456")
    } else {
        ("GOOGLE_ADS_CUSTOMER_ID", "123")
    };
    RestSourceExecutor::sync(
        &spec,
        &std::collections::BTreeMap::from([(var.to_owned(), id.to_owned())]),
        path,
        provider,
        ExecutionOptions {
            allow_loopback_http: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn report_windows_never_delete_an_unrequested_day_before_the_window_in_any_time_zone() {
    use chrono::{Days, NaiveDate, Utc};
    let utc = Utc::now().date_naive();
    let ago = |n: u64| utc - Days::new(n);
    // (zone, local today minus UTC today)
    let zones = [
        ("UTC", 0i64),
        ("UTC-12", -1),
        ("UTC-8", -1),
        ("UTC-8", 0),
        ("UTC+12", 0),
        ("UTC+14", 1),
    ];
    for (provider, stream, metric, requested_days, lookback) in [
        ("google_ads", "campaign_stats", "clicks", 30u64, 29u64),
        ("ga4", "property_daily_metrics", "sessions", 30, 29),
    ] {
        let pack = generate_erd_pack(provider).unwrap();
        let mut spec = pack.spec;
        spec.auth = AuthSpec::None;
        spec.streams.retain(|s| s.name == stream);
        let window = spec.streams[0].replace_window.as_ref().unwrap();
        assert_eq!(u64::from(window.lookback_days), lookback);
        let body = spec.streams[0].body.as_ref().unwrap().to_string();
        assert!(
            body.contains(if provider == "ga4" {
                "\"startDate\":\"30daysAgo\",\"endDate\":\"yesterday\""
            } else {
                "segments.date DURING LAST_30_DAYS"
            }),
            "{body}"
        );
        for (zone, shift) in zones {
            let local = if shift < 0 {
                utc - Days::new(1)
            } else {
                utc + Days::new(shift as u64)
            };
            let requested: Vec<NaiveDate> =
                (1..=requested_days).map(|n| local - Days::new(n)).collect();
            // Local days 29 and 30 return zero metrics, so the provider omits them.
            let omitted = [local - Days::new(29), local - Days::new(30)];
            let tmp = tempfile::tempdir().unwrap();
            let path = tmp.path().canonicalize().unwrap().join("window.duckdb");
            // Earlier syncs left a row on every date from 40 UTC days ago through today.
            let history: Vec<NaiveDate> = (0..=40).map(ago).collect();
            sync_report(provider, &spec, &path, history.clone(), 1).await;
            let returned: Vec<NaiveDate> = requested
                .iter()
                .copied()
                .filter(|d| !omitted.contains(d))
                .collect();
            sync_report(provider, &spec, &path, returned.clone(), 2).await;
            let db = duckdb::Connection::open(&path).unwrap();
            let mut stmt = db
                .prepare(&format!(
                    "SELECT date::VARCHAR, {metric} FROM {provider}.{stream} ORDER BY date"
                ))
                .unwrap();
            let rows: std::collections::BTreeMap<NaiveDate, i64> = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get(1)?)))
                .unwrap()
                .map(|row| row.map(|(d, v)| (d.parse().unwrap(), v)))
                .collect::<duckdb::Result<_>>()
                .unwrap();
            let cutoff = ago(lookback);
            for date in &history {
                let expected = if returned.contains(date) {
                    Some(2)
                } else if *date >= cutoff {
                    // Lower bound: a deleted day before the local today was requested.
                    // Upper bound: the delete is `date >= cutoff` without an end date, so
                    // the local today and later dates are deleted although not requested.
                    assert!(
                        *date < local && requested.contains(date) || *date >= local,
                        "{provider} {zone}{shift:+}: deleted unrequested {date}"
                    );
                    None
                } else {
                    Some(1)
                };
                assert_eq!(
                    rows.get(date).copied(),
                    expected,
                    "{provider} {zone}{shift:+} {date}"
                );
            }
            // Every historical day older than the requested range survives.
            for n in 31..=39 {
                let day = local - Days::new(n);
                assert_eq!(rows.get(&day), Some(&1), "{provider} {zone}{shift:+} {day}");
            }
            // Rows on the local today or later are outside the request yet deleted.
            for day in history.iter().filter(|d| **d >= local) {
                assert!(!rows.contains_key(day), "{provider} {zone}{shift:+} {day}");
            }
            // (local day 29 removed, local day 30 removed)
            let expected = match shift {
                1 => (true, true),
                0 => (true, false),
                _ => (false, false),
            };
            let removed = omitted.map(|d| !rows.contains_key(&d));
            assert_eq!(
                (removed[0], removed[1]),
                expected,
                "{provider} {zone}{shift:+}"
            );
        }
    }
}

#[tokio::test]
async fn an_empty_ga4_report_clears_the_window_and_keeps_the_unreplaced_oldest_day() {
    use chrono::{Days, Utc};
    let utc = Utc::now().date_naive();
    let mut spec = generate_erd_pack("ga4").unwrap().spec;
    spec.auth = AuthSpec::None;
    spec.streams.retain(|s| s.name == "property_daily_metrics");
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("empty.duckdb");
    let dates = (1..=30).map(|n| utc - Days::new(n)).collect();
    sync_report("ga4", &spec, &path, dates, 1).await;
    sync_report("ga4", &spec, &path, Vec::new(), 1).await;
    let db = duckdb::Connection::open(&path).unwrap();
    let left: Vec<String> = db
        .prepare("SELECT date::VARCHAR FROM ga4.property_daily_metrics ORDER BY date")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap();
    // The oldest requested day (30daysAgo) lies before the UTC cutoff and merges.
    assert_eq!(left, [(utc - Days::new(30)).to_string()]);
}

// Each object changes state on a later sync, including changes long after creation.
#[tokio::test]
async fn stripe_lifecycle_states_converge_across_repeated_syncs() {
    use axum::{Json, Router, extract::Query, http::Uri, routing::get};
    use std::collections::BTreeMap;
    let now = chrono::Utc::now().timestamp();
    let day = 86_400;
    let created = now - 45 * day;
    // The newest transaction sets the high-water mark. Older ones, created 45, 89 and 91
    // days before it, settle on the last sync: inside the 90-day lookback or outside it.
    let newest = now - day;
    let late = [
        ("txn_45d", newest - 45 * day),
        ("txn_89d", newest - 89 * day),
        ("txn_91d", newest - 91 * day),
    ];
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("lifecycle.duckdb");
    let mut spec = generate_erd_pack("stripe").unwrap().spec;
    spec.auth = AuthSpec::None;
    spec.streams.retain(|s| {
        matches!(
            s.name.as_str(),
            "balance_transactions" | "refunds" | "disputes" | "credit_notes" | "payouts"
        )
    });
    let states = [
        (
            "pending",
            "pending",
            "needs_response",
            "issued",
            "in_transit",
        ),
        (
            "pending",
            "succeeded",
            "under_review",
            "issued",
            "in_transit",
        ),
        ("available", "succeeded", "won", "void", "paid"),
    ];
    let mut gte = Vec::new();
    for (txn_status, refund, dispute, credit, payout) in states {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new().fallback(get(
            move |uri: Uri, Query(q): Query<BTreeMap<String, String>>| {
                let tx = tx.clone();
                async move {
                    let row =
                        |id: &str, status: &str| json!({"id":id,"created":created,"status":status});
                    let data = match uri.path() {
                        "/v1/balance_transactions" => {
                            tx.send(q.get("created[gte]").cloned()).unwrap();
                            // The API filters by creation time.
                            let floor = q.get("created[gte]").map_or(0, |v| v.parse().unwrap());
                            let txn = |id: &str, at: i64, status: &str| {
                                json!({"id":id,"created":at,"status":status,"amount":-800,
                                       "available_on":at + 40 * day,"fee_details":[]})
                            };
                            std::iter::once(txn("txn_newest", newest, "available"))
                                .chain(late.iter().map(|&(id, at)| txn(id, at, txn_status)))
                                .filter(|t| t["created"].as_i64().unwrap() >= floor)
                                .collect()
                        }
                        "/v1/refunds" => vec![row("re_late", refund)],
                        "/v1/disputes" => vec![row("dp_late", dispute)],
                        "/v1/credit_notes" => vec![row("cn_late", credit)],
                        "/v1/payouts" => vec![row("po_late", payout)],
                        _ => panic!("unexpected resource"),
                    };
                    Json(json!({"object":"list","data":data,"has_more":false}))
                }
            },
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        spec.base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        RestSourceExecutor::sync(
            &spec,
            &Default::default(),
            &path,
            "raw",
            ExecutionOptions {
                allow_loopback_http: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        server.abort();
        gte.push(rx.recv().await.unwrap());
        let db = duckdb::Connection::open(&path).unwrap();
        let got: (String, String, String, String, String, i64) = db
            .query_row(
                "SELECT t.status, r.status, d.status, c.status, p.status,
                        (SELECT count(*) FROM raw.balance_transactions)
                 FROM raw.balance_transactions t, raw.refunds r, raw.disputes d,
                      raw.credit_notes c, raw.payouts p WHERE t.id = 'txn_45d'",
                [],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            got,
            (
                txn_status.into(),
                refund.into(),
                dispute.into(),
                credit.into(),
                payout.into(),
                4
            )
        );
        let settled: BTreeMap<String, String> = db
            .prepare("SELECT id, status FROM raw.balance_transactions")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<duckdb::Result<_>>()
            .unwrap();
        // The 45- and 89-day settlements converge after the high-water mark advanced;
        // a settlement more than 90 days after the newest creation is outside the window.
        let first = states[0].0;
        let expected = BTreeMap::from([
            ("txn_newest".to_owned(), "available".to_owned()),
            ("txn_45d".to_owned(), txn_status.to_owned()),
            ("txn_89d".to_owned(), txn_status.to_owned()),
            ("txn_91d".to_owned(), first.to_owned()),
        ]);
        assert_eq!(settled, expected);
    }
    // Every later sync asks for 90 days before the newest creation, never the oldest.
    let lookback = (newest - 90 * day).to_string();
    assert_eq!(gte, [None, Some(lookback.clone()), Some(lookback)]);
}

// fivetran/stripe v1.12.0 keeps live rows with `livemode = true`; a text or missing
// column would drop every live row or keep test rows.
#[tokio::test]
async fn stripe_livemode_stays_boolean_in_tables_and_compatibility_views() {
    use axum::{Json, Router, http::Uri, routing::get};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("livemode.duckdb");
    let pack = generate_erd_pack("stripe").unwrap();
    let mut spec = pack.spec.clone();
    spec.auth = AuthSpec::None;
    spec.streams
        .retain(|s| matches!(s.name.as_str(), "charges" | "subscriptions"));
    let app = Router::new().fallback(get(move |uri: Uri| async move {
        let prefix = match uri.path() {
            "/v1/charges" => "ch",
            "/v1/subscriptions" => "sub",
            _ => panic!("unexpected resource"),
        };
        let row = |mode: &str, live: bool| {
            json!({"id":format!("{prefix}_{mode}"),"created":1735776000,"status":"active",
                   "amount":900,"livemode":live})
        };
        Json(json!({"object":"list","data":[row("live", true), row("test", false)],"has_more":false}))
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dataset = &pack.compat_view_options.source_schema;
    RestSourceExecutor::sync(
        &spec,
        &Default::default(),
        &path,
        dataset,
        ExecutionOptions {
            allow_loopback_http: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    server.abort();
    let db = duckdb::Connection::open(&path).unwrap();
    // Only the two loaded tables have source tables, so create just their views.
    for statement in render_source_compat_view_statements(&spec, &pack.compat_view_options)
        .map(|s| std::iter::once(s.schema_ddl).chain(s.view_statements))
        .unwrap()
    {
        db.execute_batch(&statement).unwrap();
    }
    for (schema, relation) in [
        (dataset.as_str(), "charges"),
        (dataset.as_str(), "subscriptions"),
        ("stripe_fivetran", "charge"),
        ("stripe_fivetran", "subscription_history"),
    ] {
        let ty: String = db
            .query_row(
                "SELECT data_type FROM information_schema.columns
                 WHERE table_schema = ? AND table_name = ? AND column_name = 'livemode'",
                [schema, relation],
                |r| r.get(0),
            )
            .unwrap_or_else(|e| panic!("{schema}.{relation}: {e}"));
        assert_eq!(ty, "BOOLEAN", "{schema}.{relation}");
        let live: Vec<String> = db
            .prepare(&format!(
                "SELECT id FROM \"{schema}\".\"{relation}\" WHERE livemode = true ORDER BY id"
            ))
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<duckdb::Result<_>>()
            .unwrap();
        let test: Vec<String> = db
            .prepare(&format!(
                "SELECT id FROM \"{schema}\".\"{relation}\" WHERE NOT livemode ORDER BY id"
            ))
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<duckdb::Result<_>>()
            .unwrap();
        let prefix = if relation.starts_with("charge") {
            "ch"
        } else {
            "sub"
        };
        assert_eq!(live, [format!("{prefix}_live")], "{schema}.{relation}");
        assert_eq!(test, [format!("{prefix}_test")], "{schema}.{relation}");
    }
}
