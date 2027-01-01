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
            assert_eq!(body["variables"], json!({"id":ID}));
            Json(json!({"data":{"node":{"id":ID,"status":"COMPLETED","url":null}}}))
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
