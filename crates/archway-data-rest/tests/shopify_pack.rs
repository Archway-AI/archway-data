#![forbid(unsafe_code)]

use archway_data_rest::*;
use axum::{
    Json, Router,
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

// Parse the subset emitted by the pack. Quoted filters can contain braces
// ({{since}}), so scanning for opening braces alone overcounts selections.
struct Selection<'a>(&'a str);

impl<'a> Selection<'a> {
    fn take(&mut self, token: &str) -> bool {
        self.0 = self
            .0
            .trim_start_matches(|c: char| c.is_whitespace() || c == ',');
        let Some(rest) = self.0.strip_prefix(token) else {
            return false;
        };
        self.0 = rest;
        true
    }

    fn word(&mut self) -> &'a str {
        self.0 = self.0.trim_start();
        let end = self
            .0
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(self.0.len());
        assert!(end > 0, "expected a name or literal at {}", self.0);
        let (word, rest) = self.0.split_at(end);
        self.0 = rest;
        word
    }

    fn arguments(&mut self) -> (Option<u64>, Option<u64>) {
        let (mut first, mut names) = (None, None);
        if self.take("(") {
            while !self.take(")") {
                let arg = self.word();
                assert!(self.take(":"));
                self.0 = self.0.trim_start();
                match arg {
                    "first" => {
                        let limit = self.word().parse().unwrap();
                        assert!(limit > 0 && first.replace(limit).is_none());
                    }
                    "query" | "names" => {
                        let mut values =
                            serde_json::Deserializer::from_str(self.0).into_iter::<Value>();
                        let value = values.next().unwrap().unwrap();
                        self.0 = &self.0[values.byte_offset()..];
                        if arg == "names" {
                            let count = value.as_array().unwrap().len() as u64;
                            assert!(count > 0 && names.replace(count).is_none());
                        } else {
                            assert!(value.is_string());
                        }
                    }
                    "groupObjects" => assert_eq!(self.word(), "true"),
                    "after" | "id" | "includeInactive" => {
                        self.take("$");
                        self.word();
                    }
                    _ => panic!("unpriced argument {arg}"),
                }
            }
        }
        (first, names)
    }

    fn cost(&mut self, first: Option<u64>) -> u64 {
        let mut total = 0;
        let mut nodes = false;
        while !self.take("}") {
            if self.take("...") {
                assert!(self.take("on"));
                self.word(); // An inline fragment adds no object of its own.
                assert!(self.take("{"));
                total += self.cost(None);
                continue;
            }
            let mut field = self.word();
            if self.take(":") {
                field = self.word();
            }
            let (limit, names) = self.arguments();
            if !self.take("{") {
                assert!(limit.is_none() && names.is_none());
                continue;
            }
            let nested = self.cost(limit);
            total += match field {
                "nodes" => {
                    nodes = true;
                    first.expect("nodes require a literal first") * (1 + nested)
                }
                "quantities" => names.unwrap() + nested,
                _ if limit.is_some() => 2 + nested,
                _ => 1 + nested, // Includes pageInfo once per connection.
            };
        }
        assert_eq!(first.is_some(), nodes, "expected a nodes connection");
        total
    }
}

fn query_cost(query: &str) -> u64 {
    let mut fields = Selection(query.split_once('{').unwrap().1);
    let cost = fields.cost(None);
    assert!(fields.0.trim().is_empty());
    cost + 10 * u64::from(query.starts_with("mutation"))
}

#[test]
fn shopify_cost_multiplies_nested_selections_but_not_page_info() {
    let query = r#"{ items(first: 2) {
        nodes { price { amount } levels(first: 3) {
            nodes { quantities(names: ["available", "on_hand"]) { quantity } }
            pageInfo { hasNextPage }
        } }
        pageInfo { endCursor }
    } }"#;
    // Each level costs 3. Each item costs 1 + 1 + (2 + 3 × 3 + 1).
    assert_eq!(query_cost(query), 31);
}

#[test]
fn shopify_graphql_queries_stay_within_900_points() {
    let pack = generate_erd_pack("shopify").unwrap();
    let mut over_budget = Vec::new();
    for stream in &pack.spec.streams {
        let query = stream.body.as_ref().unwrap()["query"].as_str().unwrap();
        let cost = query_cost(query);
        println!("{}: {cost} points", stream.name);
        if cost > 900 {
            over_budget.push((&stream.name, cost));
        }
        if stream.parent_stream.is_some()
            || matches!(
                stream.name.as_str(),
                "orders" | "products" | "inventory_items"
            )
        {
            assert_eq!(stream.max_pages, 10_000);
        }
    }
    assert!(over_budget.is_empty(), "over 900 points: {over_budget:?}");

    // The bulk export runs asynchronously. Budget the submission and poll themselves.
    let bulk = generate_erd_pack("shopify_bulk").unwrap();
    for stream in &bulk.spec.streams {
        let job = stream.async_job.as_ref().unwrap();
        let mutation = job.submit_body.as_ref().unwrap()["query"].as_str().unwrap();
        assert!(mutation.contains(", groupObjects: true)"));
        for body in [&job.submit_body, &job.poll_body] {
            let query = body.as_ref().unwrap()["query"].as_str().unwrap();
            assert!(!query.contains("first:"));
            let cost = query_cost(query);
            println!(
                "{}: {cost} estimated points",
                query.split_whitespace().next().unwrap()
            );
            assert!(cost <= 900, "bulk request costs an estimated {cost} points");
        }
    }
}

#[test]
fn shopify_replaces_removable_children_by_parent() {
    let pack = generate_erd_pack("shopify").unwrap();
    let replaced: Vec<_> = pack
        .spec
        .streams
        .iter()
        .filter(|s| s.replace_by_parent)
        .map(|s| {
            let fk = s.parent_stream.as_ref().unwrap().inject_field.as_deref();
            (s.name.as_str(), fk.unwrap())
        })
        .collect();
    assert_eq!(
        replaced,
        [
            ("order_line_items", "order_id"),
            ("order_shipping_lines", "order_id"),
            ("order_line_refunds", "refund_id"),
            ("order_adjustments", "refund_id"),
            ("refund_shipping_lines", "refund_id"),
            ("product_variants", "product_id"),
            ("inventory_levels", "inventory_item_id"),
        ]
    );
    let bulk = generate_erd_pack("shopify_bulk").unwrap();
    assert!(bulk.spec.streams.iter().all(|s| !s.replace_by_parent));
}

#[test]
fn shopify_child_connections_replay_past_a_full_page() {
    let mut pack = generate_erd_pack("shopify").unwrap();
    let connections = [
        ("product_variants", "product", "variants"),
        ("order_line_refunds", "refund", "refundLineItems"),
        ("order_adjustments", "refund", "orderAdjustments"),
        ("refund_shipping_lines", "refund", "refundShippingLines"),
    ];
    for (stream, parent, field) in connections {
        let name = format!("{stream}_page1.json");
        let mut first = pack.fixtures[&name].clone();
        let page = &mut first["data"][parent][field];
        let key = if field == "variants" {
            "legacyResourceId"
        } else {
            "id"
        };
        let sample = &page["nodes"][0];
        let prefix = sample[key].as_str().unwrap();
        let nodes = (1..=100)
            .map(|id| {
                let mut row = sample.clone();
                row[key] = json!(format!("{prefix}{id}"));
                row
            })
            .collect();
        page["nodes"] = Value::Array(nodes);
        page["pageInfo"] = json!({"hasNextPage":true,"endCursor":"next"});
        let last = pack.fixtures.insert(name, first).unwrap();
        pack.fixtures.insert(format!("{stream}_page2.json"), last);
    }
    let report = verify_erd_pack_offline(&pack).unwrap();
    for (stream, ..) in connections {
        assert_eq!(report.table_rows[stream], 101, "{stream}");
    }
}

#[tokio::test]
async fn shopify_probes_only_get_access_scopes() {
    let app = Router::new().route(
        "/admin/oauth/access_scopes.json",
        get(|| async { Json(json!({"access_scopes":[{"handle":"read_orders"}]})) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    for provider in ["shopify", "shopify_bulk"] {
        let pack = generate_erd_pack(provider).unwrap();
        assert_eq!(
            pack.fixtures["probe.json"]["access_scopes"][0]["handle"],
            "read_orders"
        );
        let mut spec = pack.spec;
        let probe = spec.probe.as_ref().unwrap();
        assert_eq!(probe.method, HttpMethod::Get);
        assert!(probe.body.is_none());
        spec.base_url = base_url.clone();
        spec.auth = AuthSpec::None;
        let report = RestSourceExecutor::probe(
            &spec,
            &BTreeMap::from([(
                "SHOPIFY_SHOP_DOMAIN".into(),
                "example-shop.myshopify.com".into(),
            )]),
            ExecutionOptions {
                allow_loopback_http: true,
                max_retries: 0,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(report.requests_made, 1);
        assert_eq!(report.records_found, 1);
    }
    server.abort();
}

#[tokio::test]
async fn truncated_line_items_hold_the_orders_cursor() {
    let mut pack = generate_erd_pack("shopify").unwrap();
    let mut spec = pack.spec;
    spec.compat_views = None;
    spec.streams
        .retain(|s| matches!(s.name.as_str(), "orders" | "order_line_items"));
    spec.streams[1].parent_stream.as_mut().unwrap().max_parents = Some(1);

    let mut orders = pack.fixtures.remove("orders_page1.json").unwrap();
    let nodes = orders["data"]["orders"]["nodes"].as_array_mut().unwrap();
    let mut second = nodes[0].clone();
    second["id"] = json!("102");
    second["legacyResourceId"] = json!("102");
    nodes.push(second);
    let lines = pack.fixtures.remove("order_line_items_page1.json").unwrap();
    let app = Router::new().route(
        "/admin/api/2026-10/graphql.json",
        post(move |Json(body): Json<Value>| async move {
            if body["variables"]["order_id"].is_null() {
                Json(orders)
            } else {
                Json(lines)
            }
        }),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
    let receipt = sync_shopify(spec, app, &path, "src_shopify").await;
    assert_eq!(receipt.streams[0].rows_loaded, 2);
    assert_eq!(receipt.streams[1].requests_made, 1);
    assert!(receipt.streams[1].truncated);
    let cursor: Option<String> = duckdb::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT cursor_value FROM src_shopify._archway_rest_state WHERE stream_name='orders'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(cursor, None);
}

#[tokio::test]
async fn shopify_bulk_polls_the_submitted_operation() {
    const ID: &str = "gid://shopify/BulkOperation/98765";
    let spec = generate_erd_pack("shopify_bulk").unwrap().spec;
    let app = Router::new().route(
        "/admin/api/2026-10/graphql.json",
        post(|Json(body): Json<Value>| async move {
            let query = body["query"].as_str().unwrap();
            if query.starts_with("mutation") {
                return Json(json!({"data":{"bulkOperationRunQuery":{
                    "bulkOperation":{"id":ID,"status":"CREATED"},"userErrors":[]
                }}}));
            }
            assert!(query.contains("node(id: $id)"));
            assert!(query.contains("... on BulkOperation"));
            assert!(query.contains("objectCount") && query.contains("rootObjectCount"));
            assert_eq!(body["variables"], json!({"id":ID}));
            Json(json!({"data":{"node":{"id":ID,"status":"COMPLETED","url":null,"objectCount":"0","rootObjectCount":0}}}))
        }),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("bulk.duckdb");
    let receipt = sync_shopify(spec, app, &path, "src_shopify_bulk").await;
    assert_eq!(receipt.requests_made, 2);
}

async fn sync_shopify(
    mut spec: RestSourceSpec,
    app: Router,
    path: &Path,
    dataset: &str,
) -> RestSyncReceipt {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    spec.auth = AuthSpec::None;
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let receipt = RestSourceExecutor::sync(
        &spec,
        &BTreeMap::from([(
            "SHOPIFY_SHOP_DOMAIN".into(),
            "example-shop.myshopify.com".into(),
        )]),
        path,
        dataset,
        ExecutionOptions {
            allow_loopback_http: true,
            max_retries: 0,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    server.abort();
    receipt
}

#[tokio::test]
async fn bulk_download_links_paginated_refunds_to_orders_and_shipping() {
    let mut pack = generate_erd_pack("shopify_bulk").unwrap();
    pack.spec.streams[0]
        .headers
        .insert("x-admin".into(), "shop".into());
    pack.spec.streams[0]
        .async_job
        .as_mut()
        .unwrap()
        .allowed_download_hosts = vec!["127.0.0.1".into()];
    let pages = pack.fixtures;
    let ndjson = pages["orders_page3.json"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let storage = Router::new().route(
        "/download",
        get(move |headers: axum::http::HeaderMap| async move {
            assert!(!headers.contains_key("x-admin"));
            ndjson
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let download = format!("http://{}/download", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, storage).await.unwrap() });
    let app = Router::new().route(
        "/admin/api/2026-10/graphql.json",
        post(
            move |headers: axum::http::HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["x-admin"], "shop");
                let query = body["query"].as_str().unwrap();
                if query.starts_with("mutation") {
                    for field in [
                        "shippingLines",
                        "refunds",
                        "transactions",
                        "lineItems",
                        "taxesIncluded",
                    ] {
                        assert!(query.contains(field), "missing {field}");
                    }
                    return Json(pages["orders_page1.json"].clone());
                }
                if query.contains("PollBulk") {
                    let mut page = pages["orders_page2.json"].clone();
                    page["data"]["node"]["url"] = json!(download);
                    return Json(page);
                }
                let vars = &body["variables"];
                assert_eq!(vars["id"], "gid://shopify/Refund/501");
                assert!(
                    query.contains("refundLineItems")
                        && query.contains("orderAdjustments")
                        && query.contains("refundShippingLines")
                );
                let mut page = pages["orders_page4.json"].clone();
                let refund = &mut page["data"]["refund"];
                if vars["lines"].is_null() {
                    assert_eq!(vars["fetchAdjustments"], true);
                    refund["refundLineItems"]["pageInfo"] =
                        json!({"hasNextPage":true,"endCursor":"more"});
                } else {
                    assert_eq!(vars["lines"], "more");
                    assert_eq!(vars["fetchAdjustments"], false);
                    assert_eq!(vars["fetchShipping"], false);
                    refund["refundLineItems"]["nodes"][0]["id"] =
                        json!("gid://shopify/RefundLineItem/505");
                    refund["refundLineItems"]["nodes"][0]["subtotalSet"]["shopMoney"]["amount"] =
                        json!("3.50");
                    refund.as_object_mut().unwrap().remove("orderAdjustments");
                    refund
                        .as_object_mut()
                        .unwrap()
                        .remove("refundShippingLines");
                }
                Json(page)
            },
        ),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("financial.duckdb");
    let receipt = sync_shopify(pack.spec, app, &path, "bulk").await;
    server.abort();
    assert_eq!(receipt.requests_made, 5);
    let db = duckdb::Connection::open(path).unwrap();
    let summary: (String, String, String, String) = db.query_row(
        "SELECT SUM(l.subtotal)::VARCHAR, MIN(a.reason), MIN(s.discounted_price)::VARCHAR, MIN(t.amount)::VARCHAR
         FROM bulk.orders o
         JOIN bulk.transactions t ON t.order_id = o.id
         JOIN bulk.refunds r ON r.order_id = o.id
         JOIN bulk.order_line_refunds l ON l.refund_id = r.id
         JOIN bulk.order_line_items i ON i.id = l.order_line_id AND i.order_id = o.id
         JOIN bulk.order_adjustments a ON a.refund_id = r.id
         JOIN bulk.refund_shipping_lines f ON f.refund_id = r.id
         JOIN bulk.order_shipping_lines s ON s.id = f.shipping_line_id AND s.order_id = o.id
         WHERE o.id = 101 AND NOT o.taxes_included", [],
        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))
    ).unwrap();
    assert_eq!(
        summary,
        (
            "23.5000".into(),
            "REFUND_DISCREPANCY".into(),
            "5.0000".into(),
            "110.2500".into()
        )
    );
}

#[tokio::test]
async fn refreshing_a_refund_removes_its_stale_children() {
    let mut pack = generate_erd_pack("shopify").unwrap();
    pack.spec.compat_views = None;
    let children = [
        "order_line_refunds",
        "order_adjustments",
        "refund_shipping_lines",
    ];
    pack.spec.streams.retain(|s| {
        matches!(s.name.as_str(), "orders" | "refunds") || children.contains(&s.name.as_str())
    });
    for stream in &mut pack.spec.streams {
        stream
            .headers
            .insert("x-stream".into(), stream.name.clone());
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("replay.duckdb");
    for before in [true, false] {
        let pages = pack.fixtures.clone();
        let app = Router::new().route(
            "/admin/api/2026-10/graphql.json",
            post(move |headers: axum::http::HeaderMap| async move {
                let name = headers["x-stream"].to_str().unwrap();
                let mut page = pages[&format!("{name}_page1.json")].clone();
                if !before && children.contains(&name) {
                    let connection = page["data"]["refund"]
                        .as_object_mut()
                        .unwrap()
                        .values_mut()
                        .next()
                        .unwrap();
                    connection["nodes"] = json!([]);
                }
                Json(page)
            }),
        );
        sync_shopify(pack.spec.clone(), app, &path, "refunds_test").await;
        let db = duckdb::Connection::open(&path).unwrap();
        for table in children {
            let count: u64 = db
                .query_row(
                    &format!("SELECT count(*) FROM refunds_test.{table}"),
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, u64::from(before), "{table}");
        }
    }
}

#[test]
fn bulk_fails_when_refund_details_are_partial() {
    let mut pack = generate_erd_pack("shopify_bulk").unwrap();
    pack.fixtures.get_mut("orders_page4.json").unwrap()["data"]["refund"]["orderAdjustments"]["pageInfo"] =
        json!({"hasNextPage":true,"endCursor":null});
    assert!(matches!(
        verify_erd_pack_offline(&pack),
        Err(RestError::Response("invalid bulk refund cursor"))
    ));
    pack.fixtures.get_mut("orders_page4.json").unwrap()["data"]["refund"]["id"] =
        json!("gid://shopify/Refund/other");
    assert!(matches!(
        verify_erd_pack_offline(&pack),
        Err(RestError::Response("failed bulk refund query"))
    ));
}
