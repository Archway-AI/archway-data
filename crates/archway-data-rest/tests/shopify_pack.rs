use archway_data_rest::*;
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[test]
fn shopify_graphql_queries_stay_within_900_points() {
    let pack = generate_erd_pack("shopify").unwrap();
    for stream in &pack.spec.streams {
        let query = stream.body.as_ref().unwrap()["query"].as_str().unwrap();
        // Parse the generated literal limits. A new connection needs its own cost estimate.
        let mut limits = BTreeMap::new();
        for call in query.split(')') {
            let Some((prefix, args)) = call.split_once('(') else {
                continue;
            };
            if let Some((_, limit)) = args.split_once("first:") {
                let field = prefix.split_whitespace().last().unwrap();
                let first: u64 = limit.split(',').next().unwrap().trim().parse().unwrap();
                assert!(first > 0 && limits.insert(field, first).is_none());
            }
        }
        let mut connection = |field: &str, object_cost: u64| {
            2 + limits
                .remove(field)
                .unwrap_or_else(|| panic!("missing first on {field}"))
                * object_cost
        };
        // Offline budgets for these selections, not Shopify's live field overrides.
        // Charge child connections per parent. Reserve 24 points per order for the
        // customer, money sets, transactions and fulfillments, plus two per line.
        let cost = match stream.name.as_str() {
            "orders" => {
                let lines = connection("lineItems", 2) + connection("shippingLines", 2);
                connection("orders", 24 + lines)
            }
            "refunds" => 4 + connection("refundLineItems", 6) + connection("orderAdjustments", 5),
            "customers" => connection("customers", 5),
            "products" => {
                let variants = connection("variants", 2);
                connection("products", 1 + variants)
            }
            "locations" => connection("locations", 2),
            "inventory_items" => {
                let levels = connection("inventoryLevels", 3);
                connection("inventoryItems", 2 + levels)
            }
            "collections" => connection("collections", 1),
            "abandoned_checkouts" => connection("abandonedCheckouts", 10),
            name => panic!("missing cost estimate for {name}"),
        };
        assert!(limits.is_empty(), "unpriced connections: {limits:?}");
        println!("{}: {cost} estimated points", stream.name);
        assert!(
            cost <= 900,
            "{} requests an estimated {cost} points",
            stream.name
        );
        if matches!(
            stream.name.as_str(),
            "orders" | "products" | "inventory_items"
        ) {
            assert_eq!(stream.max_pages, 10_000);
        }
    }

    // The bulk export runs asynchronously. Budget the submission and poll themselves.
    let bulk = generate_erd_pack("shopify_bulk").unwrap();
    for stream in &bulk.spec.streams {
        let job = stream.async_job.as_ref().unwrap();
        for body in [&job.submit_body, &job.poll_body] {
            let query = body.as_ref().unwrap()["query"].as_str().unwrap();
            assert!(!query.contains("first:"));
            let cost = 10 * usize::from(query.starts_with("mutation")) + query.matches('{').count();
            println!(
                "{}: {cost} estimated points",
                query.split_whitespace().next().unwrap()
            );
            assert!(cost <= 900, "bulk request costs an estimated {cost} points");
        }
    }
}

#[tokio::test]
async fn shopify_bulk_polls_the_submitted_operation() {
    const ID: &str = "gid://shopify/BulkOperation/98765";
    let mut spec = generate_erd_pack("shopify_bulk").unwrap().spec;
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    spec.auth = AuthSpec::None;
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let receipt = RestSourceExecutor::sync(
        &spec,
        &BTreeMap::from([(
            "SHOPIFY_SHOP_DOMAIN".into(),
            "example-shop.myshopify.com".into(),
        )]),
        &dir.path().canonicalize().unwrap().join("bulk.duckdb"),
        "src_shopify_bulk",
        ExecutionOptions {
            allow_loopback_http: true,
            max_retries: 0,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    server.abort();
    assert_eq!(receipt.requests_made, 2);
}
