//! A store built from a separate sales ledger. Only the client uses the generated pack.
#![forbid(unsafe_code)]

use archway_data_rest::{
    AuthSpec, ExecutionOptions, RestError, RestSourceExecutor, RestSyncReceipt, generate_erd_pack,
};
use axum::{
    Json, Router,
    http::StatusCode,
    routing::{get, post},
};
use duckdb::Connection;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

const SOLD: &str = "2026-01-05T12:00:00Z";
const EDITED: &str = "2026-01-05T12:05:00Z";

fn money(cents: i64) -> Value {
    json!({"shopMoney": {"amount": format!("{}.{:02}", cents / 100, cents % 100)}})
}

fn orders(edited: bool) -> Vec<Value> {
    // Independent control totals in cents. The fourth order gains a second unit after fulfillment.
    let sale = if edited { 5000 } else { 2500 };
    [
        // ID, currency, subtotal after discounts, discount, tax, shipping, returns, total refunds, tax refunded
        (1, "USD", 95849, 5151, 10302, 800, 2800, 3200, 400),
        (2, "USD", 2000, 0, 100, 500, 0, 500, 0),
        (3, "EUR", 1000, 0, 50, 0, 0, 50, 50),
        (4, "USD", sale, 0, 0, 0, 0, 0, 0),
    ].into_iter().map(|(id, currency, subtotal, discounts, tax, shipping, returns, refund, tax_refund)| {
        let total = subtotal + tax + shipping;
        let status = match id {
            4 if edited => "PAID",
            4 => "PENDING",
            _ => "PARTIALLY_REFUNDED",
        };
        json!({
            "id":id.to_string(), "legacyResourceId":id.to_string(), "currencyCode":currency,
            "createdAt":SOLD, "updatedAt":if id == 4 && edited { EDITED } else { SOLD },
            "displayFinancialStatus":status, "displayFulfillmentStatus":"FULFILLED",
            "subtotalPriceSet":money(subtotal), "totalDiscountsSet":money(discounts),
            "totalTaxSet":money(tax), "totalShippingPriceSet":money(shipping),
            "totalPriceSet":money(total), "totalRefundedSet":money(refund),
            "currentSubtotalPriceSet":money(subtotal-returns), "currentTotalPriceSet":money(total-refund),
            "currentTotalTaxSet":money(tax-tax_refund), "transactions":[], "discountCodes":[],
            "fulfillments":[{"id":format!("gid://shopify/Fulfillment/{id}"),"status":"SUCCESS","createdAt":SOLD}]
        })
    }).collect()
}

fn lines(order: i64, edited: bool) -> Vec<Value> {
    let line = |id, price, qty, discount, tax| {
        let mut amount = money(discount);
        amount["shopMoney"]["currencyCode"] = json!(if order == 3 { "EUR" } else { "USD" });
        json!({
            "id":format!("gid://shopify/LineItem/{id}"), "quantity":qty,
            "currentQuantity":if matches!(id, 49 | 50 | 101) { 0 } else { qty },
            "originalUnitPriceSet":money(price), "totalDiscountSet":money(discount),
            "discountAllocations":[{"discountApplication":{"index":0},"allocatedAmountSet":amount}],
            "taxLines":[{"title":"Sales tax", "priceSet":money(tax)}]
        })
    };
    match order {
        1 => (1..=101).map(|i| line(i, 1000, 1, i, 2 * i)).collect(),
        2 => vec![line(201, 2000, 1, 0, 100)],
        3 => vec![line(301, 1000, 1, 0, 50)],
        4 => vec![line(401, 2500, if edited { 2 } else { 1 }, 0, 0)],
        _ => panic!("unexpected order"),
    }
}

fn refunds(order: i64) -> Vec<Value> {
    let refund = |id, cents| {
        json!({
            "id":format!("gid://shopify/Refund/{id}"), "createdAt":SOLD, "totalRefundedSet":money(cents)
        })
    };
    match order {
        1 => vec![refund(1, 2099), refund(2, 1101)],
        2 => vec![refund(3, 500)],
        3 => vec![refund(4, 50)],
        _ => vec![],
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Delivery {
    Normal,
    FailSecondLinePage,
    DuplicatePages,
}

#[derive(Clone, Copy)]
struct Store {
    edited: bool,
    delivery: Delivery,
}

impl Store {
    fn graphql(self, body: Value) -> Result<Json<Value>, StatusCode> {
        let query = body["query"].as_str().unwrap();
        let vars = &body["variables"];
        let page: usize = vars["after"]
            .as_str()
            .map_or(0, |s| s.strip_prefix("page-").unwrap().parse().unwrap());
        let parent = |key: &str, resource: &str| -> i64 {
            vars[key]
                .as_str()
                .unwrap()
                .strip_prefix(&format!("gid://shopify/{resource}/"))
                .unwrap()
                .parse()
                .unwrap()
        };
        // The server can return fewer than first. A replay repeats each entire page under a new cursor.
        let connection = |nodes: Vec<Value>, limit: usize| {
            let copies = if self.delivery == Delivery::DuplicatePages {
                2
            } else {
                1
            };
            let start = page / copies * limit;
            let more = (page + 1) / copies * limit < nodes.len();
            json!({"nodes":nodes.iter().skip(start).take(limit).collect::<Vec<_>>(),
                "pageInfo":{"hasNextPage":more, "endCursor":format!("page-{}",page+1)}})
        };
        let data = if query.contains("orders(") {
            json!({"orders":connection(orders(self.edited), 4)})
        } else if query.contains("lineItems(") {
            assert!(query.contains("lineItems(first: 50, after: $after)"));
            assert!(query.contains("currentQuantity"));
            assert!(query.contains("discountAllocations") && query.contains("taxLines"));
            let id = parent("order_id", "Order");
            if self.delivery == Delivery::FailSecondLinePage && id == 1 && page == 1 {
                return Err(StatusCode::INTERNAL_SERVER_ERROR);
            }
            json!({"order":{"lineItems":connection(lines(id,self.edited), 50)}})
        } else if query.contains("shippingLines(") {
            assert!(query.contains("shippingLines(first: 50, after: $after)"));
            let id = parent("order_id", "Order");
            let count = match id {
                1 => 8,
                2 => 1,
                _ => 0,
            };
            let price = money(if id == 1 { 100 } else { 500 });
            let rows = (1..=count)
                .map(|i| {
                    json!({
                        "id":format!("gid://shopify/ShippingLine/{id}{i}"),
                        "originalPriceSet":price, "discountedPriceSet":price, "taxLines":[]
                    })
                })
                .collect();
            json!({"order":{"shippingLines":connection(rows, 5)}})
        } else if query.contains("agreements(") {
            assert!(query.contains("agreements(first: 1, after: $after)"));
            assert!(query.contains("sales(first: 89)") && query.contains("happenedAt"));
            parent("order_id", "Order");
            json!({"order":{"agreements":connection(vec![], 1)}})
        } else if query.contains("refunds") {
            json!({"order":{"refunds":refunds(parent("order_id","Order"))}})
        } else if query.contains("refundLineItems(") {
            let returned = |line, subtotal, tax| {
                json!({"id":format!("gid://shopify/RefundLineItem/{line}"),
                    "lineItem":{"id":format!("gid://shopify/LineItem/{line}")},
                    "quantity":1, "restockType":"RETURN",
                    "subtotalSet":money(subtotal),"totalTaxSet":money(tax)})
            };
            let rows = match parent("refund_id", "Refund") {
                1 => vec![returned(49, 951, 98), returned(50, 950, 100)],
                2 => vec![returned(101, 899, 202)],
                _ => vec![],
            };
            json!({"refund":{"refundLineItems":connection(rows, 1)}})
        } else if query.contains("refundShippingLines(") {
            let rows = if parent("refund_id", "Refund") == 3 {
                vec![json!({"id":"gid://shopify/RefundShippingLine/3",
                    "shippingLine":{"id":"gid://shopify/ShippingLine/21"},
                    "subtotalAmountSet":money(500),"taxAmountSet":money(0),"createdAt":SOLD})]
            } else {
                vec![]
            };
            json!({"refund":{"refundShippingLines":connection(rows, 50)}})
        } else if query.contains("orderAdjustments(") {
            let rows = if parent("refund_id", "Refund") == 4 {
                let adjustment = |id, tax| {
                    json!({
                        "id":format!("gid://shopify/OrderAdjustment/{id}"), "reason":"REFUND_DISCREPANCY",
                        "amountSet":money(0), "taxAmountSet":{"shopMoney":{"amount":tax}}
                    })
                };
                vec![adjustment(4, "-0.40"), adjustment(5, "-0.10")]
            } else {
                vec![]
            };
            json!({"refund":{"orderAdjustments":connection(rows, 1)}})
        } else if query.contains("products(") {
            let products =
                ["10", "20"].map(|id| json!({"id":id,"legacyResourceId":id,"updatedAt":SOLD}));
            json!({"products":connection(products.into(), 2)})
        } else if query.contains("variants(") {
            assert!(query.contains("variants(first: 100, after: $after)"));
            let id = parent("product_id", "Product");
            let count = if id == 10 { 35 } else { 100 };
            let variants = (1..=count)
                .map(|i| {
                    json!({
                        "legacyResourceId":(id*1000+i).to_string(), "position":i
                    })
                })
                .collect();
            json!({"product":{"variants":connection(variants,25)}})
        } else if query.contains("inventoryItems(") {
            json!({"inventoryItems":connection(vec![json!({"id":"30","legacyResourceId":"30"})], 1)})
        } else if query.contains("locations(") {
            let rows = (1..=12)
                .map(|i| json!({"legacyResourceId":i.to_string()}))
                .collect();
            json!({"locations":connection(rows,12)})
        } else if query.contains("inventoryLevels(") {
            assert!(query.contains("inventoryLevels(first: 50, after: $after)"));
            assert_eq!(parent("inventory_item_id", "InventoryItem"), 30);
            let levels = (1..=12)
                .map(|i| {
                    json!({
                        "id":format!("gid://shopify/InventoryLevel/{i}?inventory_item_id=30"),
                        "location":{"legacyResourceId":i.to_string()},
                        "quantities":[{"id":format!("gid://shopify/InventoryQuantity/{i}"),
                            "name":"available","quantity":i,"updatedAt":SOLD}]
                    })
                })
                .collect();
            json!({"inventoryItem":{"inventoryLevels":connection(levels,8)}})
        } else {
            let root = ["customers", "collections", "abandonedCheckouts"]
                .into_iter()
                .find(|name| query.contains(&format!("{name}(")))
                .expect("unexpected query");
            json!({(root):connection(vec![],1)})
        };
        Ok(Json(json!({"data":data})))
    }

    async fn sync(self, path: &Path) -> Result<RestSyncReceipt, RestError> {
        let checkpoint = (self.delivery == Delivery::FailSecondLinePage).then_some(1);
        serve_and_sync(move |body| self.graphql(body), path, checkpoint).await
    }
}

/// Serve `graphql` as the shop, then run one sync of the generated pack into `path`.
async fn serve_and_sync(
    graphql: impl Fn(Value) -> Result<Json<Value>, StatusCode> + Clone + Send + Sync + 'static,
    path: &Path,
    checkpoint_every_pages: Option<u32>,
) -> Result<RestSyncReceipt, RestError> {
    let app = Router::new()
        .route(
            "/admin/oauth/access_scopes.json",
            get(|| async { Json(json!({"access_scopes":[{"handle":"read_orders"}]})) }),
        )
        .route(
            "/admin/api/2026-10/graphql.json",
            post(move |Json(body): Json<Value>| async move { graphql(body) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut spec = generate_erd_pack("shopify").unwrap().spec;
    spec.base_url = format!("http://{}", listener.local_addr().unwrap());
    spec.auth = AuthSpec::None;
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let env = BTreeMap::from([(
        "SHOPIFY_SHOP_DOMAIN".into(),
        "example-shop.myshopify.com".into(),
    )]);
    let options = ExecutionOptions {
        allow_loopback_http: true,
        max_retries: 0,
        checkpoint_every_pages,
        ..Default::default()
    };
    let probe = RestSourceExecutor::probe(&spec, &env, options)
        .await
        .unwrap();
    assert_eq!(probe.records_found, 1);
    let result = RestSourceExecutor::sync(&spec, &env, path, "src_shopify", options).await;
    server.abort();
    result
}

fn strings(db: &Connection, sql: &str) -> Vec<String> {
    db.prepare(sql)
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap()
}

fn sales(db: &Connection) -> Vec<String> {
    // Orders enter the currency totals only when each component agrees with the ledger.
    // A missing line, folding shipping into returns or subtracting a discount twice drops an order.
    strings(
        db,
        "
        WITH lines AS (
            SELECT order_id, sum(price * quantity) gross, sum(total_discount) discounts
            FROM src_shopify.order_line_items GROUP BY order_id
        ), shipping AS (
            SELECT order_id, sum(discounted_price) freight
            FROM src_shopify.order_shipping_lines GROUP BY order_id
        ), credits AS (
            SELECT refund_id, subtotal merchandise, total_tax tax, 0 freight
            FROM src_shopify.order_line_refunds
            UNION ALL
            SELECT refund_id, 0, total_tax, subtotal FROM src_shopify.refund_shipping_lines
            UNION ALL
            SELECT refund_id, 0, -tax_amount, 0 FROM src_shopify.order_adjustments
        ), by_refund AS (
            SELECT refund_id, sum(merchandise) merchandise, sum(tax) tax, sum(freight) freight
            FROM credits GROUP BY refund_id
        ), refunds AS (
            SELECT order_id, sum(merchandise) merchandise, sum(tax) tax, sum(freight) freight
            FROM src_shopify.refunds r JOIN by_refund c ON r.id = c.refund_id
            WHERE r.total_refunded = c.merchandise + c.tax + c.freight
            GROUP BY order_id
        )
        SELECT concat_ws('|', o.currency, count(*), sum(l.gross), sum(l.discounts),
               sum(r.merchandise), sum(r.tax), sum(r.freight), sum(o.current_subtotal_price),
               sum(o.total_tax), sum(o.total_shipping_price), sum(o.current_total_price))
        FROM src_shopify.orders o
        JOIN lines l ON l.order_id = o.id
        LEFT JOIN shipping s ON s.order_id = o.id
        LEFT JOIN refunds r ON r.order_id = o.id
        WHERE o.total_discounts = l.discounts
          AND o.subtotal_price = l.gross - l.discounts
          AND o.total_shipping_price = coalesce(s.freight, 0)
          AND o.total_price = o.subtotal_price + o.total_shipping_price + o.total_tax
          AND o.total_refunded = coalesce(r.merchandise + r.tax + r.freight, 0)
          AND o.current_subtotal_price = o.subtotal_price - coalesce(r.merchandise, 0)
          AND o.current_total_tax = o.total_tax - coalesce(r.tax, 0)
          AND o.current_total_price = o.total_price - o.total_refunded
        GROUP BY o.currency ORDER BY o.currency",
    )
}

const FINAL_SALES: [&str; 2] = [
    "EUR|1|10.0000|0.0000|0.0000|0.5000|0.0000|10.0000|0.5000|0.0000|10.0000",
    "USD|3|1080.0000|51.5100|28.0000|4.0000|5.0000|1000.4900|104.0200|13.0000|1108.5100",
];

const CLEAN: Store = Store {
    edited: true,
    delivery: Delivery::Normal,
};

#[tokio::test]
async fn paginated_catalog_and_sales_reconcile_by_currency() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
    let receipt = CLEAN.sync(&path).await.unwrap();
    assert!(receipt.streams.iter().all(|s| !s.truncated));
    let db = Connection::open(path).unwrap();
    assert_eq!(
        strings(
            &db,
            "
        SELECT concat_ws('|', product_id, count(*), count(DISTINCT position), max(position))
        FROM src_shopify.product_variants GROUP BY product_id ORDER BY product_id"
        ),
        ["10|35|35|35", "20|100|100|100"]
    );
    assert_eq!(
        strings(
            &db,
            "
        SELECT concat_ws('|', count(DISTINCT loc.id), sum(q.quantity))
        FROM shopify_fivetran.inventory_level l
        JOIN shopify_fivetran.inventory_quantity q ON q.inventory_level_id = l.id
        JOIN shopify_fivetran.location loc ON loc.id = l.location_id
        WHERE l.inventory_item_id = 30 AND q.name = 'available' AND q.quantity = loc.id"
        ),
        ["12|78"]
    );
    assert_eq!(
        strings(
            &db,
            "
        SELECT concat_ws('|', count(DISTINCT id), sum(price))
        FROM src_shopify.order_shipping_lines WHERE order_id = 1"
        ),
        ["8|8.0000"]
    );
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', sum(quantity), sum(current_quantity))
             FROM src_shopify.order_line_items WHERE order_id = 1"
        ),
        ["101|98"]
    );
    // Every line i has a discount of i cents and tax of twice that, including the third page.
    assert_eq!(
        strings(
            &db,
            "
        SELECT concat_ws('|', count(*),count(DISTINCT l.id),sum(d.amount),sum(t.price))
        FROM shopify_fivetran.order_line l
        JOIN shopify_fivetran.discount_allocation d ON d.order_line_id = l.id
        JOIN shopify_fivetran.tax_line t ON t.order_line_id = l.id
        WHERE l.order_id = 1 AND l.id::BIGINT BETWEEN 1 AND 101 AND l.quantity = 1 AND l.price = 10
          AND l.total_discount = d.amount AND d.amount * 100 = l.id::BIGINT
          AND t.price * 100 = 2 * l.id::BIGINT"
        ),
        ["101|101|51.5100|103.0200"]
    );
    assert_eq!(strings(&db, "
        SELECT concat_ws('|', lr.order_line_id, lr.subtotal, lr.total_tax, lr.restock_type, lr.quantity)
        FROM shopify_fivetran.order_line_refund lr
        JOIN shopify_fivetran.refund r ON r.id = lr.refund_id
        JOIN shopify_fivetran.order_line l ON l.id = lr.order_line_id
        WHERE r.order_id = 1 AND lr.subtotal = l.price - l.total_discount
        ORDER BY lr.order_line_id::BIGINT"), ["49|9.5100|0.9800|return|1", "50|9.5000|1.0000|return|1", "101|8.9900|2.0200|return|1"]);
    assert_eq!(sales(&db), FINAL_SALES);
    assert_eq!(
        strings(
            &db,
            "SELECT json_extract_string(_archway_raw_json, '$._archway_complete_adjustments')
         FROM src_shopify.order_adjustments WHERE refund_id = 'gid://shopify/Refund/4'
           AND json_exists(_archway_raw_json, '$._archway_complete_adjustments')"
        ),
        ["2"]
    );
    for (reason, kind) in [
        ("REFUND_DISCREPANCY", "refund_discrepancy"),
        ("SHIPPING_REFUND", "shipping_refund"),
        ("RESTOCK", "restocking_fee"),
        ("RETURN_FEE", "return_fee"),
        ("NOT_SHIPPING_REFUND", "unknown"),
    ] {
        db.execute(
            "UPDATE src_shopify.order_adjustments SET reason = ?",
            [reason],
        )
        .unwrap();
        assert_eq!(
            strings(
                &db,
                "SELECT DISTINCT coalesce(kind, 'unknown') FROM shopify_fivetran.order_adjustment"
            ),
            [kind]
        );
    }
}

// Compare every persisted business column and the original JSON, excluding wall-clock metadata.
fn snapshot(path: &Path) -> BTreeMap<String, String> {
    let db = Connection::open(path).unwrap();
    assert_eq!(sales(&db), FINAL_SALES);
    let tables = strings(
        &db,
        "
        SELECT table_name FROM information_schema.tables
        WHERE table_schema = 'src_shopify' AND table_name <> '_archway_rest_state'",
    );
    tables
        .into_iter()
        .map(|table| {
            let (unique, rows): (bool, String) = db
                .query_row(
                    &format!(
                        "
            SELECT count(*) = count(DISTINCT _archway_pk),
                   coalesce(to_json(list(t ORDER BY _archway_pk))::VARCHAR, '[]')
            FROM (SELECT * EXCLUDE (_archway_extracted_at) FROM src_shopify.{table}) t"
                    ),
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert!(unique, "duplicate or null primary key in {table}");
            (table, rows)
        })
        .collect()
}

fn cursor(path: &Path) -> String {
    let db = Connection::open(path).unwrap();
    strings(
        &db,
        "SELECT cursor_value FROM src_shopify._archway_rest_state WHERE stream_name='orders'",
    )
    .remove(0)
}

fn fulfilled_order(path: &Path) -> Vec<String> {
    strings(
        &Connection::open(path).unwrap(),
        "
        SELECT concat_ws('|',o.financial_status,l.quantity,o.current_subtotal_price)
        FROM src_shopify.orders o
        JOIN src_shopify.order_line_items l ON l.order_id = o.id
        JOIN src_shopify.fulfillments f ON f.order_id = o.id
        WHERE o.id = 4 AND o.fulfillment_status = 'FULFILLED' AND f.status = 'SUCCESS'",
    )
}

#[tokio::test]
async fn failed_child_keeps_cursor_and_retry_and_duplicate_pages_match_clean_sync() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let clean = root.join("clean.duckdb");
    let replay = root.join("replay.duckdb");
    CLEAN.sync(&clean).await.unwrap();
    let expected = snapshot(&clean);

    Store {
        edited: false,
        ..CLEAN
    }
    .sync(&replay)
    .await
    .unwrap();
    assert_eq!(cursor(&replay), SOLD);
    assert_eq!(fulfilled_order(&replay), ["PENDING|1|25.0000"]);

    let failed = Store {
        delivery: Delivery::FailSecondLinePage,
        ..CLEAN
    }
    .sync(&replay)
    .await;
    assert!(matches!(failed, Err(RestError::Http(500))));
    assert_eq!(cursor(&replay), SOLD);
    for (delivery, pages) in [(Delivery::Normal, 6), (Delivery::DuplicatePages, 12)] {
        let receipt = Store { delivery, ..CLEAN }.sync(&replay).await.unwrap();
        let lines = receipt
            .streams
            .iter()
            .find(|s| s.stream_name == "order_line_items")
            .unwrap();
        assert_eq!(lines.pages_fetched, pages);
        assert!(!lines.truncated);
        assert_eq!(cursor(&replay), EDITED);
        assert_eq!(fulfilled_order(&replay), ["PAID|2|50.0000"]);
        let actual = snapshot(&replay);
        assert_eq!(actual.len(), expected.len());
        for (name, bytes) in &expected {
            assert!(
                actual[name].as_bytes() == bytes.as_bytes(),
                "different rows in {name}"
            );
        }
    }
}

/// A shop whose second, incremental sync returns only the parents edited since the first.
#[derive(Clone, Copy, PartialEq)]
enum Removal {
    /// Products 10 and 20, inventory items 30 and 31 and orders 1 and 2, two children each.
    Initial,
    /// Product 10 lost a variant, item 30 left a location, order 1 lost a line item and both
    /// shipping lines.
    Edited,
    /// `Edited`, but the second page of product 10's variants fails.
    EditedFailingVariants,
    /// `Edited`, but product 10 keeps both variants and its first page promises more with a
    /// `null` cursor.
    EditedNullCursor,
    /// `Edited`, but with an empty cursor.
    EditedEmptyCursor,
    /// `Edited`, but product 10 is listed as `"010"`, which a BIGINT column reads as 10.
    EditedPaddedProductId,
    /// `Edited`, but product 10's variants arrive as bare `nodes` with no `pageInfo`.
    EditedWithoutPageInfo,
}

impl Removal {
    fn graphql(self, body: Value) -> Result<Json<Value>, StatusCode> {
        let query = body["query"].as_str().unwrap();
        let vars = &body["variables"];
        let page: usize = vars["after"]
            .as_str()
            .map_or(0, |s| s.strip_prefix("page-").unwrap().parse().unwrap());
        let parent = |key: &str, resource: &str| -> i64 {
            vars[key]
                .as_str()
                .unwrap()
                .strip_prefix(&format!("gid://shopify/{resource}/"))
                .unwrap()
                .parse()
                .unwrap()
        };
        // One node per page, so every two-child parent needs a second request.
        let connection = |nodes: Vec<Value>| {
            json!({"nodes":nodes.get(page).into_iter().collect::<Vec<_>>(),
                "pageInfo":{"hasNextPage":page + 1 < nodes.len(),
                "endCursor":format!("page-{}", page + 1)}})
        };
        let initial = self == Removal::Initial;
        let roots = |edited: i64, unedited: i64| {
            if initial {
                vec![edited, unedited]
            } else {
                vec![edited]
            }
        };
        let data = if query.contains("orders(") {
            let rows = roots(1, 2)
                .into_iter()
                .map(|id| {
                    json!({"id":id.to_string(),"legacyResourceId":id.to_string(),
                        "currencyCode":"USD","createdAt":SOLD,
                        "updatedAt":if initial { SOLD } else { EDITED },
                        "transactions":[],"discountCodes":[],"fulfillments":[]})
                })
                .collect();
            json!({"orders":connection(rows)})
        } else if query.contains("lineItems(") {
            let id = parent("order_id", "Order");
            let count = if id == 1 && !initial { 1 } else { 2 };
            let rows = (1..=count)
                .map(|i| {
                    json!({"id":format!("gid://shopify/LineItem/{id}{i}"),"quantity":1,
                        "originalUnitPriceSet":money(1000),"totalDiscountSet":money(0),
                        "discountAllocations":[],"taxLines":[]})
                })
                .collect();
            json!({"order":{"lineItems":connection(rows)}})
        } else if query.contains("shippingLines(") {
            let id = parent("order_id", "Order");
            let count = if id == 1 && !initial { 0 } else { 2 };
            let rows = (1..=count)
                .map(|i| {
                    json!({"id":format!("gid://shopify/ShippingLine/{id}{i}"),
                        "originalPriceSet":money(500),"discountedPriceSet":money(500),"taxLines":[]})
                })
                .collect();
            json!({"order":{"shippingLines":connection(rows)}})
        } else if query.contains("refunds") {
            json!({"order":{"refunds":[]}})
        } else if query.contains("products(") {
            let rows = roots(10, 20)
                .into_iter()
                .map(|id| {
                    let id = if self == Removal::EditedPaddedProductId {
                        format!("{id:03}")
                    } else {
                        id.to_string()
                    };
                    json!({"id":id,"legacyResourceId":id,"updatedAt":SOLD})
                })
                .collect();
            json!({"products":connection(rows)})
        } else if query.contains("variants(") {
            let id = parent("product_id", "Product");
            if self == Removal::EditedFailingVariants && page == 1 {
                return Err(StatusCode::INTERNAL_SERVER_ERROR);
            }
            let cursor = match self {
                Removal::EditedNullCursor => Some(Value::Null),
                Removal::EditedEmptyCursor => Some(json!("")),
                _ => None,
            };
            // With a broken cursor both variants remain, so page one promises another page.
            let kept = if id == 10 && !initial && cursor.is_none() {
                [1].as_slice()
            } else {
                &[1, 2]
            };
            let mut rows: Vec<Value> = kept
                .iter()
                .map(|i| json!({"legacyResourceId":(id * 1000 + i).to_string(),"position":i}))
                .collect();
            if self == Removal::EditedFailingVariants {
                // A new variant arrives on the page before the failure.
                rows.insert(0, json!({"legacyResourceId":"10003","position":3}));
            }
            let mut variants = connection(rows);
            if self == Removal::EditedWithoutPageInfo && id == 10 {
                variants.as_object_mut().unwrap().remove("pageInfo");
            }
            if let Some(cursor) = cursor {
                assert_eq!(variants["pageInfo"]["hasNextPage"], true);
                variants["pageInfo"]["endCursor"] = cursor;
            }
            json!({"product":{"variants":variants}})
        } else if query.contains("inventoryItems(") {
            let rows = roots(30, 31)
                .into_iter()
                .map(|id| json!({"id":id.to_string(),"legacyResourceId":id.to_string()}))
                .collect();
            json!({"inventoryItems":connection(rows)})
        } else if query.contains("locations(") {
            let rows = (1..=2)
                .map(|i| json!({"legacyResourceId":i.to_string()}))
                .collect();
            json!({"locations":connection(rows)})
        } else if query.contains("inventoryLevels(") {
            let id = parent("inventory_item_id", "InventoryItem");
            let locations = if id == 30 && !initial { 1 } else { 2 };
            let rows = (1..=locations)
                .map(|i| {
                    json!({"id":format!("gid://shopify/InventoryLevel/{i}?inventory_item_id={id}"),
                        "location":{"legacyResourceId":i.to_string()},
                        "quantities":[{"id":format!("gid://shopify/InventoryQuantity/{id}{i}"),
                            "name":"available","quantity":10 * i,"updatedAt":SOLD}]})
                })
                .collect();
            json!({"inventoryItem":{"inventoryLevels":connection(rows)}})
        } else if query.contains("agreements(") {
            json!({"order":{"agreements":connection(vec![])}})
        } else {
            let root = [
                "customers",
                "collections",
                "abandonedCheckouts",
                "refundLineItems",
                "refundShippingLines",
                "orderAdjustments",
            ]
            .into_iter()
            .find(|name| query.contains(&format!("{name}(")))
            .expect("unexpected query");
            json!({(root):connection(vec![])})
        };
        Ok(Json(json!({"data":data})))
    }

    async fn sync(self, path: &Path) -> Result<RestSyncReceipt, RestError> {
        serve_and_sync(move |body| self.graphql(body), path, Some(1)).await
    }
}

fn children(path: &Path) -> Vec<String> {
    strings(
        &Connection::open(path).unwrap(),
        "
        SELECT 'variant|' || product_id || '|' || id FROM src_shopify.product_variants
        UNION ALL
        SELECT 'level|' || inventory_item_id || '|' || location_id FROM src_shopify.inventory_levels
        UNION ALL
        SELECT 'shipping|' || order_id || '|' || id FROM src_shopify.order_shipping_lines
        UNION ALL
        SELECT 'line|' || order_id || '|' || id FROM src_shopify.order_line_items
        ORDER BY 1",
    )
}

fn available(path: &Path) -> Vec<String> {
    strings(
        &Connection::open(path).unwrap(),
        "
        SELECT concat_ws('|', l.inventory_item_id, count(*), sum(q.quantity))
        FROM shopify_fivetran.inventory_level l
        JOIN shopify_fivetran.inventory_quantity q ON q.inventory_level_id = l.id
        WHERE q.name = 'available'
        GROUP BY l.inventory_item_id ORDER BY l.inventory_item_id",
    )
}

const INITIAL_CHILDREN: [&str; 16] = [
    "level|30|1",
    "level|30|2",
    "level|31|1",
    "level|31|2",
    "line|1|gid://shopify/LineItem/11",
    "line|1|gid://shopify/LineItem/12",
    "line|2|gid://shopify/LineItem/21",
    "line|2|gid://shopify/LineItem/22",
    "shipping|1|gid://shopify/ShippingLine/11",
    "shipping|1|gid://shopify/ShippingLine/12",
    "shipping|2|gid://shopify/ShippingLine/21",
    "shipping|2|gid://shopify/ShippingLine/22",
    "variant|10|10001",
    "variant|10|10002",
    "variant|20|20001",
    "variant|20|20002",
];

// Product 20, item 31 and order 2 were not refreshed, so they keep every child.
const EDITED_CHILDREN: [&str; 11] = [
    "level|30|1",
    "level|31|1",
    "level|31|2",
    "line|1|gid://shopify/LineItem/11",
    "line|2|gid://shopify/LineItem/21",
    "line|2|gid://shopify/LineItem/22",
    "shipping|2|gid://shopify/ShippingLine/21",
    "shipping|2|gid://shopify/ShippingLine/22",
    "variant|10|10001",
    "variant|20|20001",
    "variant|20|20002",
];

#[tokio::test]
async fn refreshed_parents_drop_removed_children_and_keep_unrefreshed_ones() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
    Removal::Initial.sync(&path).await.unwrap();
    assert_eq!(children(&path), INITIAL_CHILDREN);
    assert_eq!(available(&path), ["30|2|30", "31|2|30"]);

    let receipt = Removal::Edited.sync(&path).await.unwrap();
    assert!(receipt.streams.iter().all(|s| !s.truncated));
    assert_eq!(children(&path), EDITED_CHILDREN);
    // Only the remaining location's stock is counted for the refreshed item.
    assert_eq!(available(&path), ["30|1|10", "31|2|30"]);
}

#[tokio::test]
async fn failed_child_page_keeps_every_previous_child_and_retry_converges() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
    Removal::Initial.sync(&path).await.unwrap();
    // Checkpoints run after every page, yet neither the first page nor a delete commits.
    let failed = Removal::EditedFailingVariants.sync(&path).await;
    assert!(matches!(failed, Err(RestError::Http(500))));
    assert_eq!(variants(&path), INITIAL_VARIANTS);

    Removal::Edited.sync(&path).await.unwrap();
    assert_eq!(children(&path), EDITED_CHILDREN);
}

fn variants(path: &Path) -> Vec<String> {
    children(path)
        .into_iter()
        .filter(|row| row.starts_with("variant|"))
        .collect()
}

const INITIAL_VARIANTS: [&str; 4] = [
    "variant|10|10001",
    "variant|10|10002",
    "variant|20|20001",
    "variant|20|20002",
];

#[tokio::test]
async fn next_page_without_a_cursor_fails_and_deletes_no_child() {
    for store in [Removal::EditedNullCursor, Removal::EditedEmptyCursor] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
        Removal::Initial.sync(&path).await.unwrap();

        let failed = store.sync(&path).await;
        assert!(
            matches!(failed, Err(RestError::Response(m)) if m.contains("cursor")),
            "{failed:?}"
        );
        assert_eq!(variants(&path), INITIAL_VARIANTS);
    }
}

#[tokio::test]
async fn non_canonical_bigint_parent_key_fails_and_deletes_no_child() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
    Removal::Initial.sync(&path).await.unwrap();

    // "010" and "10" would delete the same BIGINT parent's rows.
    let failed = Removal::EditedPaddedProductId.sync(&path).await;
    assert!(
        matches!(failed, Err(RestError::Response("non-canonical parent key"))),
        "{failed:?}"
    );
    assert_eq!(variants(&path), INITIAL_VARIANTS);
}

#[tokio::test]
async fn child_reply_without_page_info_fails_and_deletes_no_child() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
    Removal::Initial.sync(&path).await.unwrap();

    // One node and no `pageInfo` would otherwise read as product 10's complete variant list.
    let failed = Removal::EditedWithoutPageInfo.sync(&path).await;
    assert!(
        matches!(
            failed,
            Err(RestError::Response(
                "missing pagination pageInfo.hasNextPage"
            ))
        ),
        "{failed:?}"
    );
    // Orders synced before products keep their refreshed children; every variant remains.
    assert_eq!(variants(&path), INITIAL_VARIANTS);
}

// Bind the actual demo models to the in-memory ledger. The native transform
// comparison also exercises dbt's own renderer and catalog qualification.
fn financial_ledger() -> Connection {
    financial_ledger_with(|_| {})
}

/// Render a model the way dbt's Jinja2 does for a UTC shop. `has_agreements` and
/// `has_sales` mirror `adapter.get_relation` finding `order_sales_agreements` and
/// `order_sales` independently.
///
/// This follows Jinja2's default whitespace rules, which dbt keeps (no `trim_blocks`,
/// no `lstrip_blocks`, no `keep_trailing_newline`): text is copied verbatim, a `-` inside
/// a tag delimiter strips **all** adjacent whitespace on that side, newlines included, and
/// the template's final newline is dropped. Tags are never removed line by line, so a
/// whitespace bug that splices SQL into a `--` comment survives into the rendered SQL.
fn render_model(template: &str, has_agreements: bool, has_sales: bool) -> String {
    let expression = |body: &str| -> String {
        let args = |call: &str| -> Vec<String> {
            let inner = body
                .strip_prefix(call)
                .and_then(|rest| rest.strip_suffix(')'))
                .unwrap_or_else(|| panic!("unsupported expression {body}"));
            inner
                .split(',')
                .map(|arg| arg.trim().trim_matches('\'').to_owned())
                .collect()
        };
        match body {
            _ if body.starts_with("config(") => String::new(),
            "agreements_relation" => "src_shopify.order_sales_agreements".into(),
            "sales_relation" => "src_shopify.order_sales".into(),
            _ if body.starts_with("source(") => args("source(").join("."),
            _ if body.starts_with("ref(") => args("ref(").remove(0),
            _ => panic!("unsupported expression {body}"),
        }
    };
    let condition = |body: &str| match body {
        "agreements_relation is not none" => has_agreements,
        "sales_relation is not none" => has_sales,
        "var('store_timezone', 'UTC') == 'UTC'" => true,
        "var('store_timezone', 'UTC') != 'UTC'" => false,
        _ => panic!("unsupported condition {body}"),
    };
    let mut rest = template.strip_suffix('\n').unwrap_or(template);
    let mut out = String::new();
    let mut branches: Vec<bool> = Vec::new();
    let mut strip_next = false;
    loop {
        let open = ["{{", "{%", "{#"]
            .iter()
            .filter_map(|delimiter| rest.find(delimiter))
            .min();
        let (mut text, tail) = rest.split_at(open.unwrap_or(rest.len()));
        if strip_next {
            text = text.trim_start();
        }
        let active = branches.iter().all(|keep| *keep);
        if open.is_none() {
            if active {
                out.push_str(text);
            }
            break;
        }
        let close = match &tail[..2] {
            "{{" => "}}",
            "{%" => "%}",
            _ => "#}",
        };
        let end = tail.find(close).expect("unclosed template tag");
        let inner = &tail[2..end];
        if inner.starts_with('-') {
            text = text.trim_end();
        }
        strip_next = inner.ends_with('-');
        if active {
            out.push_str(text);
        }
        let body = inner.trim_start_matches('-').trim_end_matches('-').trim();
        match close {
            "#}" => {}
            "}}" if active => out.push_str(&expression(body)),
            "}}" => {}
            _ => match body.split_whitespace().next() {
                Some("set") => {}
                Some("if") => branches.push(active && condition(&body[3..])),
                Some("else") => {
                    let parent = branches[..branches.len() - 1].iter().all(|keep| *keep);
                    let last = branches.last_mut().expect("else without if");
                    *last = parent && !*last;
                }
                Some("endif") => {
                    branches.pop().expect("endif without if");
                }
                _ => panic!("unsupported template tag {body}"),
            },
        }
        rest = &tail[end + 2..];
    }
    assert!(branches.is_empty(), "unclosed template branch");
    out
}

const FINANCIAL_EVENTS: &str = include_str!(
    "../../../examples/dbt_commerce_smoke/models/marts/fct_shopify_financial_events.sql"
);

/// The reference ledger after `seed` runs. The models see the agreements tables only
/// when `seed` creates them, like dbt's relation lookup.
fn financial_ledger_with(seed: impl FnOnce(&Connection)) -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!(
        "../../../examples/dbt_commerce_smoke/financial_reference.sql"
    ))
    .unwrap();
    seed(&db);
    install_shopify_models(&db);
    let daily = render_model(
        include_str!("../../../examples/dbt_commerce_smoke/models/marts/fct_daily_commerce.sql"),
        false,
        false,
    );
    db.execute_batch(&format!("CREATE TEMP VIEW fct_daily_commerce AS {daily}"))
        .unwrap();
    db
}

fn install_shopify_models(db: &Connection) {
    let tables = strings(
        db,
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'src_shopify'
           AND table_name IN ('order_sales_agreements', 'order_sales') ORDER BY 1",
    );
    let has_agreements = tables.iter().any(|t| t == "order_sales_agreements");
    let has_sales = tables.iter().any(|t| t == "order_sales");
    macro_rules! model {
        ($folder:literal, $name:literal) => {{
            let template = include_str!(concat!(
                "../../../examples/dbt_commerce_smoke/models/",
                $folder,
                "/",
                $name,
                ".sql"
            ));
            let sql = render_model(template, has_agreements, has_sales);
            if $name == "fct_shopify_financial_events" {
                assert!(
                    sql.contains("\nwith\n"),
                    "`with` lost to whitespace control:\n{sql}"
                );
            }
            db.execute_batch(&format!("CREATE TEMP VIEW {} AS {sql}", $name))
                .unwrap();
        }};
    }
    model!("staging", "stg_shopify_orders");
    model!("staging", "stg_shopify_order_lines");
    model!("staging", "stg_shopify_refunds");
    model!("marts", "fct_shopify_financial_events");
    model!("marts", "mart_shopify_orders");
}

#[test]
fn sales_and_returns_follow_separate_periods_and_currencies() {
    let db = financial_ledger();
    db.execute_batch(&format!(
        "CREATE VIEW demo AS {}",
        archway_data_rest::shopify_demo_sales_sql()
    ))
    .unwrap();
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', gross_sales, discounts, net_sales, shipping_refunds, tax_refunds) FROM demo"
        ),
        ["150.0000|5.0000|87.0000|5.0000|2.0000"]
    );
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|',event_date,currency,net_sales,total_sales)
        FROM fct_daily_commerce ORDER BY event_date,currency"
        ),
        [
            "2026-01-31|CAD|80.0000|80.0000",
            "2026-01-31|EUR|100.0000|112.0000",
            "2026-01-31|USD|100.0000|107.0000",
            "2026-02-02|EUR|-50.0000|-56.0000",
            "2026-02-02|USD|-40.0000|-40.0000",
            "2026-02-03|USD|0.0000|-5.0000",
            "2026-02-04|USD|0.0000|-2.0000",
            "2026-02-10|CAD|-80.0000|-80.0000",
            "2026-03-01|EUR|58.3125|65.3100",
            "2026-03-01|USD|45.0000|45.0000",
            "2026-03-03|USD|-18.0000|-18.0000",
            "2026-03-04|USD|0.0000|-5.0000",
            "2026-03-05|USD|0.0000|-1.2500",
        ]
    );
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', event_month, sum(gross_sales), sum(gift_cards), sum(net_sales))
        FROM fct_daily_commerce WHERE currency = 'USD' GROUP BY event_month ORDER BY event_month"
        ),
        [
            "2026-01-01|100.0000|50.0000|100.0000",
            "2026-02-01|0.0000|0.0000|-40.0000",
            "2026-03-01|50.0000|0.0000|27.0000",
        ]
    );
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|',order_id,net_sales,gift_card_sales)
        FROM mart_shopify_orders ORDER BY order_id"
        ),
        [
            "1|60.0000|0.0000",
            "3|0.0000|50.0000",
            "4|0.0000|0.0000",
            "5|50.0000|0.0000",
            "6|27.0000|0.0000",
            "8|58.3125|0.0000"
        ]
    );
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|',return_fees,refund_discrepancy,other_adjustments)
        FROM fct_daily_commerce WHERE event_date = '2026-03-03'"
        ),
        ["-2.0000|-1.0000|1.0000"]
    );
}

#[test]
fn tax_inclusive_exchange_books_the_replacement_in_its_own_period() {
    let db = financial_ledger();
    // Order 5 sold two units. One came back in February for a pricier replacement (8).
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', order_id, event_type, event_date, currency,
                                 net_sales, taxes - tax_refunds, total_sales)
             FROM fct_shopify_financial_events WHERE order_id IN (5, 8) ORDER BY event_at"
        ),
        [
            "5|sale|2026-01-31|EUR|100.0000|12.0000|112.0000",
            "5|refund|2026-02-02|EUR|-50.0000|-6.0000|-56.0000",
            "8|sale|2026-03-01|EUR|58.3125|6.9975|65.3100",
        ]
    );
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', event_month, currency, sum(net_sales), sum(taxes), sum(total_sales))
             FROM fct_daily_commerce WHERE currency IN ('EUR', 'USD')
             GROUP BY event_month, currency ORDER BY event_month, currency"
        ),
        [
            "2026-01-01|EUR|100.0000|12.0000|112.0000",
            "2026-01-01|USD|100.0000|2.0000|107.0000",
            "2026-02-01|EUR|-50.0000|-6.0000|-56.0000",
            "2026-02-01|USD|-40.0000|-2.0000|-47.0000",
            "2026-03-01|EUR|58.3125|6.9975|65.3100",
            "2026-03-01|USD|27.0000|0.0000|20.7500",
        ]
    );
}

#[test]
fn signed_refund_adjustments_reconcile_without_changing_merchandise_sales() {
    let db = financial_ledger();
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', r.id, e.net_sales, e.total_sales, -r.total_refunded)
             FROM src_shopify.refunds r JOIN fct_shopify_financial_events e ON e.refund_id = r.id
             WHERE r.id IN ('r6', 'r7') ORDER BY r.id"
        ),
        ["r6|0.0000|-5.0000|-5.0000", "r7|0.0000|-1.2500|-1.2500"]
    );
    let differences = strings(
        &db,
        "SELECT r.id FROM src_shopify.refunds r
         LEFT JOIN fct_shopify_financial_events e ON e.refund_id = r.id
         WHERE e.total_sales IS DISTINCT FROM -r.total_refunded",
    );
    assert!(differences.is_empty(), "{differences:?}");
}

#[test]
fn added_line_books_once_on_the_original_sale_date() {
    let db = financial_ledger();
    // Shopify includes the May addition in both quantity and currentQuantity.
    db.execute_batch(
        "INSERT INTO src_shopify.orders VALUES
            (7, '2026-04-29', '2026-04-30', false, 'USD', false, 0, 4, 2, 53, 53, '2026-05-02');
         INSERT INTO src_shopify.order_line_items VALUES
            ('original', 7, 30, 1, 1, false, 0, '[]', '[]'),
            ('added', 7, 12.50, 2, 2, false, 2, '[]', '[]')",
    )
    .unwrap();
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', event_type, event_date, line_count)
             FROM fct_shopify_financial_events WHERE order_id = 7"
        ),
        ["sale|2026-04-30|2"]
    );
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', gross_sales, net_sales, total_sales)
             FROM mart_shopify_orders WHERE order_id = 7"
        ),
        ["55.0000|53.0000|57.0000"]
    );
}

#[test]
fn positive_quantity_delta_adds_back_refunded_units() {
    let db = financial_ledger();
    // Simulate adding two units to the original two and refunding one.
    db.execute_batch("UPDATE src_shopify.order_line_items SET current_quantity = 3 WHERE id = 'e'")
        .unwrap();
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', order_edit_adjustment, taxes, total_sales)
             FROM fct_shopify_financial_events WHERE order_id = 5 AND event_type = 'order_edit'"
        ),
        ["100.0000|12.0000|112.0000"]
    );
}

#[test]
fn only_non_refunded_quantity_changes_create_edit_events() {
    let db = financial_ledger();
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', quantity, current_quantity, edited_quantity_delta)
             FROM stg_shopify_order_lines WHERE id = 'd'"
        ),
        ["1|0|-1"]
    );
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', order_id, order_edit_adjustment, net_sales, total_sales,
                                    event_at = TIMESTAMPTZ '2026-02-10 14:23:00+00')
             FROM fct_shopify_financial_events WHERE event_type = 'order_edit'"
        ),
        ["4|-80.0000|-80.0000|-80.0000|true"]
    );

    db.execute_batch(
        "UPDATE src_shopify.order_line_items SET current_quantity = 0 WHERE id IN ('c', 'e', 'f')",
    )
    .unwrap();
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', order_id, order_edit_adjustment, gift_card_sales, taxes, total_sales)
             FROM fct_shopify_financial_events
             WHERE event_type = 'order_edit' AND order_id IN (3, 5, 6) ORDER BY order_id"
        ),
        [
            "3|0.0000|-50.0000|0.0000|0.0000",
            "5|-50.0000|0.0000|-6.0000|-56.0000",
            "6|-22.5000|0.0000|0.0000|-22.5000"
        ]
    );
}

/// One order whose single refund carries 105 restocking-fee adjustments. The embedded
/// refund snapshot stops at Shopify's first 100 with `hasNextPage = true`.
fn adjustment_ledger(child_rows: usize) -> Connection {
    let db = pre_stream_adjustment_ledger();
    db.execute_batch(
        "CREATE TABLE src_shopify.order_adjustments (refund_id VARCHAR, id VARCHAR,
             amount DECIMAL(18,4), tax_amount DECIMAL(18,4), reason VARCHAR, _archway_raw_json VARCHAR);",
    )
    .unwrap();
    for i in 1..=child_rows {
        db.execute(
            "INSERT INTO src_shopify.order_adjustments
             VALUES ('gid://shopify/Refund/1', ?, -0.10, 0, 'RESTOCKING_FEE', ?)",
            [
                format!("gid://shopify/OrderAdjustment/{i}"),
                if i == 105 {
                    json!({"_archway_complete_adjustments":105})
                } else {
                    json!({})
                }
                .to_string(),
            ],
        )
        .unwrap();
    }
    db
}

/// The same order in a raw database that predates the `order_adjustments` stream: the
/// table does not exist at all.
fn pre_stream_adjustment_ledger() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE SCHEMA src_shopify;
         CREATE TABLE src_shopify.orders (id BIGINT, currency VARCHAR, total_discounts DECIMAL(18,4),
             subtotal_price DECIMAL(18,4), current_subtotal_price DECIMAL(18,4), test BOOLEAN);
         CREATE TABLE src_shopify.order_line_items (order_id BIGINT, id VARCHAR,
             price DECIMAL(18,4), quantity BIGINT);
         CREATE TABLE src_shopify.refunds (order_id BIGINT, id VARCHAR, _archway_raw_json VARCHAR);
         CREATE TABLE src_shopify.order_line_refunds (refund_id VARCHAR, id VARCHAR, subtotal DECIMAL(18,4));
         -- 200.00 sold; 50.00 returned less 105 x 0.10 restocking fees leaves 160.50.
         INSERT INTO src_shopify.orders VALUES (1, 'USD', 0, 200, 160.50, false);
         INSERT INTO src_shopify.order_line_items VALUES (1, 'gid://shopify/LineItem/1', 200, 1);
         INSERT INTO src_shopify.order_line_refunds VALUES ('gid://shopify/Refund/1', 'rli-1', 50);",
    )
    .unwrap();
    let node = |i: usize| {
        json!({"id":format!("gid://shopify/OrderAdjustment/{i}"),"reason":"RESTOCKING_FEE",
            "amountSet":{"shopMoney":{"amount":"-0.10"}}})
    };
    let snapshot = json!({"orderAdjustments":{"nodes":(1..=100).map(node).collect::<Vec<_>>(),
        "pageInfo":{"hasNextPage":true}}});
    db.execute(
        "INSERT INTO src_shopify.refunds VALUES (1, 'gid://shopify/Refund/1', ?)",
        [snapshot.to_string()],
    )
    .unwrap();
    db
}

fn reconcile_discrepancies(db: &Connection) -> Result<Vec<String>, duckdb::Error> {
    let config = archway_data_rest::shopify_reconcile();
    config["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|check| check["kind"] == "money_parity")
        .map(|check| {
            // Select the query exactly like the engine: the fallback only when its table
            // is genuinely absent from the raw database.
            let fallback = &check["fallback_if_table_missing"];
            let absent = fallback.is_object()
                && db.query_row(
                    "SELECT count(*) FROM information_schema.tables
                     WHERE table_schema = ? AND table_name = ?",
                    [fallback["schema"].as_str(), fallback["table"].as_str()],
                    |row| row.get::<_, i64>(0),
                )? == 0;
            let sql = if absent {
                fallback["duckdb_sql"].as_str().unwrap()
            } else {
                check["duckdb_sql"].as_str().unwrap()
            };
            db.query_row(&format!("SELECT cast(({sql}) AS VARCHAR)"), [], |row| {
                row.get(0)
            })
        })
        .collect()
}

#[test]
fn reconcile_prefers_paginated_order_adjustments_over_a_truncated_refund_snapshot() {
    let db = adjustment_ledger(105);
    assert_eq!(
        strings(
            &db,
            "SELECT cast(count(*) AS VARCHAR) FROM src_shopify.order_adjustments"
        ),
        ["105"]
    );
    assert_eq!(
        reconcile_discrepancies(&db).unwrap(),
        ["0.0000", "0.0000"],
        "every one of the 105 paginated adjustments must count"
    );
}

#[test]
fn nonempty_unverified_or_damaged_adjustment_sets_fail_closed() {
    for n in [1, 100, 104, 105] {
        let db = adjustment_ledger(n);
        if n == 105 {
            // Lose a non-terminal row. The remaining 104 still exceed the snapshot.
            db.execute_batch("DELETE FROM src_shopify.order_adjustments WHERE id = 'gid://shopify/OrderAdjustment/1'").unwrap();
        }
        let error = reconcile_discrepancies(&db).unwrap_err().to_string();
        assert!(
            error.contains("incomplete normalized adjustments"),
            "{error}"
        );
    }
}

#[test]
fn legacy_refund_snapshot_fallback_still_fails_closed_when_truncated() {
    // A legacy database without order_adjustments rows reads the embedded snapshot.
    let db = adjustment_ledger(0);
    let error = reconcile_discrepancies(&db).unwrap_err().to_string();
    assert!(error.contains("incomplete adjustment snapshot"), "{error}");
    // A complete legacy snapshot still reconciles from the embedded nodes.
    db.execute_batch(
        "UPDATE src_shopify.refunds SET _archway_raw_json = replace(_archway_raw_json,
             '\"hasNextPage\":true', '\"hasNextPage\":false');
         UPDATE src_shopify.orders SET current_subtotal_price = 160.00",
    )
    .unwrap();
    assert_eq!(reconcile_discrepancies(&db).unwrap(), ["0.0000", "0.0000"]);
}

// Astra 6.3 counterexample. Jan 30 order +$100; Feb 2 edit removes the $20 item;
// Mar 5 an unrelated tag/note change advances orders.updated_at.
const AGREEMENT_PLACED: &str = "2026-01-30T10:00:00Z";
const AGREEMENT_EDITED: &str = "2026-02-02T14:00:00Z";
const UNRELATED_UPDATE: &str = "2026-03-05T09:00:00Z";

const AGREEMENT_TABLES: &str = "
    CREATE TABLE src_shopify.order_sales_agreements (order_id BIGINT, id VARCHAR,
        happened_at TIMESTAMPTZ, reason VARCHAR, sales_has_next_page BOOLEAN);
    CREATE TABLE src_shopify.order_sales (agreement_id VARCHAR, id VARCHAR, action_type VARCHAR,
        line_type VARCHAR, quantity BIGINT, line_item_id VARCHAR, currency_code VARCHAR,
        total_amount DECIMAL(18,4), total_discount_before_taxes DECIMAL(18,4),
        total_discount_after_taxes DECIMAL(18,4), total_tax_amount DECIMAL(18,4));";

fn seed_counterexample_order(db: &Connection) {
    db.execute_batch(&format!(
        "INSERT INTO src_shopify.orders VALUES
            (9, '{AGREEMENT_PLACED}', '{AGREEMENT_PLACED}', false, 'USD', false, 0, 0, 0, 100, 80,
             '{UNRELATED_UPDATE}');
         INSERT INTO src_shopify.order_line_items VALUES
            ('keep', 9, 80, 1, 1, false, 0, '[]', '[]'),
            ('removed', 9, 20, 1, 0, false, 0, '[]', '[]');"
    ))
    .unwrap();
}

fn insert_counterexample_agreements(db: &Connection) {
    db.execute_batch(&format!(
        "INSERT INTO src_shopify.order_sales_agreements VALUES
            (9, 'gid://shopify/OrderAgreement/91', '{AGREEMENT_PLACED}', 'ORDER', false),
            (9, 'gid://shopify/OrderEditAgreement/92', '{AGREEMENT_EDITED}', 'ORDER_EDIT', false);
         INSERT INTO src_shopify.order_sales VALUES
            ('gid://shopify/OrderAgreement/91', 'gid://shopify/Sale/1', 'ORDER', 'PRODUCT', 1,
             'keep', 'USD', 80, 0, 0, 0),
            ('gid://shopify/OrderAgreement/91', 'gid://shopify/Sale/2', 'ORDER', 'PRODUCT', 1,
             'removed', 'USD', 20, 0, 0, 0),
            ('gid://shopify/OrderEditAgreement/92', 'gid://shopify/Sale/3', 'RETURN', 'PRODUCT', -1,
             'removed', 'USD', -20, 0, 0, 0);"
    ))
    .unwrap();
}

fn insert_counterexample_agreements_only(db: &Connection) {
    db.execute_batch(&format!(
        "INSERT INTO src_shopify.order_sales_agreements VALUES
            (9, 'gid://shopify/OrderAgreement/91', '{AGREEMENT_PLACED}', 'ORDER', false),
            (9, 'gid://shopify/OrderEditAgreement/92', '{AGREEMENT_EDITED}', 'ORDER_EDIT', false);"
    ))
    .unwrap();
}

/// Net sales per month for one order, including months without events.
fn monthly_net_sales(db: &Connection, order: i64) -> Vec<String> {
    strings(
        db,
        &format!(
            "SELECT concat_ws('|', strftime(m, '%Y-%m'),
                    cast(coalesce(sum(e.net_sales), 0) AS DECIMAL(18,4)),
                    coalesce(string_agg(DISTINCT e.event_basis, ','), '-'))
             FROM (VALUES (DATE '2026-01-01'), (DATE '2026-02-01'), (DATE '2026-03-01')) t(m)
             LEFT JOIN fct_shopify_financial_events e
               ON e.order_id = {order} AND date_trunc('month', e.event_date) = m
             GROUP BY m ORDER BY m"
        ),
    )
}

#[test]
fn sales_agreements_keep_settled_periods_when_unrelated_edits_advance_updated_at() {
    // Without agreements the legacy estimate books the edit on orders.updated_at (March).
    let legacy = financial_ledger_with(seed_counterexample_order);
    assert_eq!(
        monthly_net_sales(&legacy, 9),
        [
            "2026-01|100.0000|estimated_legacy",
            "2026-02|0.0000|-",
            "2026-03|-20.0000|estimated_legacy"
        ],
        "the counterexample must reproduce the legacy drift"
    );

    let db = financial_ledger_with(|db| {
        seed_counterexample_order(db);
        db.execute_batch(AGREEMENT_TABLES).unwrap();
        insert_counterexample_agreements(db);
    });
    let settled = [
        "2026-01|100.0000|provider_sales_agreement",
        "2026-02|-20.0000|provider_sales_agreement",
        "2026-03|0.0000|-",
    ];
    assert_eq!(monthly_net_sales(&db, 9), settled);
    assert_eq!(
        strings(
            &db,
            "SELECT concat_ws('|', event_type, event_at = TIMESTAMPTZ '2026-02-02 14:00:00+00',
                    line_count, order_edit_adjustment, total_sales)
             FROM fct_shopify_financial_events WHERE order_id = 9 AND event_type = 'order_edit'"
        ),
        ["order_edit|true|0|-20.0000|-20.0000"]
    );

    // Repeated syncs: another unrelated edit moves updated_at again and the immutable
    // agreements are re-merged unchanged. No settled period moves.
    for round in 0..2 {
        db.execute_batch(&format!(
            "UPDATE src_shopify.orders SET updated_at = TIMESTAMPTZ '2026-0{}-10 00:00:00+00'
                 WHERE id = 9;
             DELETE FROM src_shopify.order_sales;
             DELETE FROM src_shopify.order_sales_agreements;",
            round + 3
        ))
        .unwrap();
        insert_counterexample_agreements(&db);
        assert_eq!(monthly_net_sales(&db, 9), settled, "round {round}");
    }

    // Orders without agreements keep the legacy estimate; every other period is unchanged.
    assert_eq!(
        strings(
            &db,
            "SELECT DISTINCT event_basis FROM fct_shopify_financial_events
             WHERE order_id <> 9 AND event_type <> 'refund'"
        ),
        ["estimated_legacy"]
    );
    assert_eq!(
        strings(
            &db,
            "SELECT DISTINCT event_basis FROM fct_shopify_financial_events WHERE event_type = 'refund'"
        ),
        ["provider_refund"]
    );

    // A truncated nested sales list would under-report the agreement. Fail closed.
    db.execute_batch(
        "UPDATE src_shopify.order_sales_agreements SET sales_has_next_page = true
         WHERE id = 'gid://shopify/OrderEditAgreement/92'",
    )
    .unwrap();
    let error = db
        .prepare("SELECT count(*) FROM fct_shopify_financial_events")
        .and_then(|mut stmt| stmt.query_row([], |row| row.get::<_, i64>(0)))
        .unwrap_err()
        .to_string();
    assert!(error.contains("sales_has_next_page = true"), "{error}");
}

/// The counterexample order as Shopify's `Order.agreements` connection returns it, one
/// agreement per page. `truncated` reports more sales than the nested page returned.
fn agreements_page(body: &Value, truncated: bool) -> Value {
    let order = body["variables"]["order_id"].as_str().unwrap();
    if order != "gid://shopify/Order/4" {
        return json!({"order":{"agreements":{"nodes":[],
            "pageInfo":{"hasNextPage":false,"endCursor":null}}}});
    }
    let sale = |id: u32, action: &str, quantity: i64, line: u32, amount: &str| {
        json!({"id":format!("gid://shopify/Sale/{id}"),"actionType":action,"lineType":"PRODUCT",
            "quantity":quantity,"lineItem":{"id":format!("gid://shopify/LineItem/{line}")},
            "totalAmount":{"shopMoney":{"amount":amount,"currencyCode":"USD"}},
            "totalDiscountAmountBeforeTaxes":{"shopMoney":{"amount":"0.00"}},
            "totalDiscountAmountAfterTaxes":{"shopMoney":{"amount":"0.00"}},
            "totalTaxAmount":{"shopMoney":{"amount":"0.00"}}})
    };
    let (agreement, more) = if body["variables"]["after"].is_null() {
        let sales = vec![
            sale(1, "ORDER", 1, 401, "80.00"),
            sale(2, "ORDER", 1, 402, "20.00"),
        ];
        (
            json!({"id":"gid://shopify/OrderAgreement/41","happenedAt":AGREEMENT_PLACED,
                "reason":"ORDER","sales":{"nodes":sales,"pageInfo":{"hasNextPage":truncated}}}),
            true,
        )
    } else {
        assert_eq!(body["variables"]["after"], "agreement-1");
        (
            json!({"id":"gid://shopify/OrderEditAgreement/42","happenedAt":AGREEMENT_EDITED,
                "reason":"ORDER_EDIT","sales":{"nodes":[sale(3, "RETURN", -1, 402, "-20.00")],
                "pageInfo":{"hasNextPage":false}}}),
            false,
        )
    };
    json!({"order":{"agreements":{"nodes":[agreement],
        "pageInfo":{"hasNextPage":more,"endCursor":if more { "agreement-1" } else { "agreement-2" }}}}})
}

#[tokio::test]
async fn agreement_with_150_sales_preserves_closed_month_and_fails_closed_on_page_two() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
    for round in 0..3 {
        let result = serve_and_sync(
            move |body| {
                let query = body["query"].as_str().unwrap();
                let sale = |n: i32| {
                    json!({
                        "id":format!("gid://shopify/Sale/{}", n + 1000),
                        "actionType":"ORDER","lineType":"PRODUCT","quantity":1,
                        "totalAmount":{"shopMoney":{"amount":"1.12","currencyCode":"USD"}},
                        "totalTaxAmount":money(9),
                        "totalDiscountAmountBeforeTaxes":money(0),
                        "totalDiscountAmountAfterTaxes":money(0)
                    })
                };
                if query.contains("node(id: $agreement_id)") {
                    assert!(query.contains("after: $cursor"));
                    assert_eq!(body["variables"]["cursor"], "sale-89");
                    assert_eq!(
                        body["variables"]["agreement_id"],
                        "gid://shopify/OrderAgreement/41"
                    );
                    if round == 2 {
                        return Err(StatusCode::INTERNAL_SERVER_ERROR);
                    }
                    return Ok(Json(
                        json!({"data":{"node":{"id":body["variables"]["agreement_id"],
                        "sales":{"nodes":(90..=150).map(sale).collect::<Vec<_>>(),
                        "pageInfo":{"hasNextPage":false,"endCursor":"sale-150"}}}}}),
                    ));
                }
                if query.contains("agreements(") {
                    assert!(
                        query.contains("sales(first: 89)")
                            && query.matches("hasNextPage endCursor").count() == 2
                    );
                    let mut data = agreements_page(&body, false);
                    if body["variables"]["order_id"] == "gid://shopify/Order/4"
                        && body["variables"]["after"].is_null()
                    {
                        let agreements = &mut data["order"]["agreements"];
                        agreements["nodes"][0]["sales"] = json!({
                            "nodes":(1..=89).map(sale).collect::<Vec<_>>(),
                            "pageInfo":{"hasNextPage":true,"endCursor":"sale-89"}
                        });
                        agreements["pageInfo"]["hasNextPage"] = json!(round > 0);
                    }
                    return Ok(Json(json!({"data":data})));
                }
                let mut reply = CLEAN.graphql(body)?;
                if round > 0
                    && let Some(nodes) = reply.0["data"]["orders"]["nodes"].as_array_mut()
                {
                    for order in nodes.iter_mut().filter(|o| o["id"] == "4") {
                        order["updatedAt"] = json!(UNRELATED_UPDATE);
                    }
                }
                Ok(reply)
            },
            &path,
            None,
        )
        .await;
        if round == 2 {
            assert!(matches!(result, Err(RestError::Http(500))), "{result:?}");
        } else {
            assert!(result.unwrap().streams.iter().all(|s| !s.truncated));
        }
        let db = Connection::open(&path).unwrap();
        assert_eq!(
            strings(
                &db,
                "SELECT concat_ws('|', count(*), count(DISTINCT id))
             FROM src_shopify.order_sales WHERE agreement_id = 'gid://shopify/OrderAgreement/41'"
            ),
            ["150|150"]
        );
        install_shopify_models(&db);
        assert_eq!(
            monthly_net_sales(&db, 4),
            [
                "2026-01|154.5000|provider_sales_agreement",
                if round == 0 {
                    "2026-02|0.0000|-"
                } else {
                    "2026-02|-20.0000|provider_sales_agreement"
                },
                "2026-03|0.0000|-",
            ]
        );
    }
}

#[tokio::test]
async fn synced_sales_agreements_survive_repeated_syncs_and_truncated_sales_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("shop.duckdb");
    // Round 0 is the first sync, round 1 follows an unrelated Mar 5 tag/note edit on
    // order 4, and round 2 returns a truncated nested sales list.
    for round in 0..3 {
        let synced = serve_and_sync(
            move |body: Value| {
                let query = body["query"].as_str().unwrap();
                if query.contains("agreements(") {
                    return Ok(Json(json!({"data":agreements_page(&body, round == 2)})));
                }
                let mut reply = CLEAN.graphql(body)?;
                if round > 0
                    && let Some(nodes) = reply.0["data"]["orders"]["nodes"].as_array_mut()
                {
                    for order in nodes.iter_mut().filter(|o| o["id"] == "4") {
                        order["updatedAt"] = json!(UNRELATED_UPDATE);
                    }
                }
                Ok(reply)
            },
            &path,
            None,
        )
        .await;
        if round == 2 {
            // The loader refuses a nested sales page with hasNextPage = true, so a
            // truncated agreement never lands and the settled rows below stay intact.
            assert!(
                matches!(synced, Err(RestError::Response("partial child collection"))),
                "{synced:?}"
            );
        } else {
            synced.unwrap();
        }
        let db = Connection::open(&path).unwrap();
        assert_eq!(
            strings(
                &db,
                &format!(
                    "SELECT concat_ws('|', order_id, id, CASE happened_at
                            WHEN TIMESTAMPTZ '{AGREEMENT_PLACED}' THEN 'placed'
                            WHEN TIMESTAMPTZ '{AGREEMENT_EDITED}' THEN 'edited' END,
                            reason, sales_has_next_page)
                     FROM src_shopify.order_sales_agreements ORDER BY happened_at"
                )
            ),
            [
                "4|gid://shopify/OrderAgreement/41|placed|ORDER|false".to_owned(),
                "4|gid://shopify/OrderEditAgreement/42|edited|ORDER_EDIT|false".to_owned(),
            ],
            "round {round}"
        );
        assert_eq!(
            strings(
                &db,
                "SELECT concat_ws('|', agreement_id, id, action_type, line_type, quantity,
                        line_item_id, currency_code, total_amount, total_discount_before_taxes,
                        total_discount_after_taxes, total_tax_amount)
                 FROM src_shopify.order_sales ORDER BY id"
            ),
            [
                "gid://shopify/OrderAgreement/41|gid://shopify/Sale/1|ORDER|PRODUCT|1|gid://shopify/LineItem/401|USD|80.0000|0.0000|0.0000|0.0000",
                "gid://shopify/OrderAgreement/41|gid://shopify/Sale/2|ORDER|PRODUCT|1|gid://shopify/LineItem/402|USD|20.0000|0.0000|0.0000|0.0000",
                "gid://shopify/OrderEditAgreement/42|gid://shopify/Sale/3|RETURN|PRODUCT|-1|gid://shopify/LineItem/402|USD|-20.0000|0.0000|0.0000|0.0000",
            ],
            "round {round}"
        );
        // Evaluate the period totals directly from the synced tables with DuckDB.
        let monthly = |db: &Connection| {
            db.prepare(
                "SELECT concat_ws('|', strftime(m, '%Y-%m'), cast(coalesce(sum(CASE
                        WHEN a.sales_has_next_page THEN error('incomplete Shopify sales agreement')
                        ELSE s.total_amount - s.total_tax_amount END), 0) AS DECIMAL(18,4)))
                 FROM (VALUES (DATE '2026-01-01'), (DATE '2026-02-01'), (DATE '2026-03-01')) t(m)
                 LEFT JOIN src_shopify.order_sales_agreements a
                   ON a.order_id = 4 AND date_trunc('month', cast(epoch_ms(epoch_ms(a.happened_at)) AS DATE)) = m
                 LEFT JOIN src_shopify.order_sales s ON s.agreement_id = a.id
                 GROUP BY m ORDER BY m",
            )
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .and_then(|rows| rows.collect::<duckdb::Result<Vec<_>>>())
        };
        assert_eq!(
            monthly(&db).unwrap(),
            ["2026-01|100.0000", "2026-02|-20.0000", "2026-03|0.0000"],
            "round {round}"
        );
        assert_eq!(
            strings(
                &db,
                "SELECT cast(count(*) AS VARCHAR) FROM src_shopify.orders
                 WHERE id = 4 AND updated_at = TIMESTAMPTZ '2026-03-05 09:00:00+00'"
            ),
            [if round == 0 { "0" } else { "1" }],
            "round {round}"
        );
        if round == 2 {
            // Rows written by an older loader still fail closed at query time.
            db.execute_batch(
                "UPDATE src_shopify.order_sales_agreements SET sales_has_next_page = true",
            )
            .unwrap();
            let error = monthly(&db).unwrap_err().to_string();
            assert!(
                error.contains("incomplete Shopify sales agreement"),
                "{error}"
            );
        }
    }
}

/// Jinja2 whitespace control must never splice `with` into the preceding SQL comment.
/// Both relation branches render a standalone `with` and parse and run in DuckDB,
/// whether `order_sales_agreements` is populated, empty, or missing.
#[test]
fn financial_events_render_valid_sql_with_jinja_whitespace_rules() {
    // The renderer itself keeps Jinja2's rules: `{%-`/`-%}` eat newlines, `{% %}` keeps them.
    assert_eq!(
        render_model("-- note\n{%- set x = 1 -%}\n\nwith\n", true, true),
        "-- notewith"
    );
    assert_eq!(
        render_model("{# note #}\n{%- set x = 1 %}\n\nwith\n", true, true),
        "\n\nwith"
    );
    for (has_agreements, has_sales) in [(true, true), (true, false), (false, true), (false, false)]
    {
        let agreements = (has_agreements, has_sales);
        let sql = render_model(FINANCIAL_EVENTS, has_agreements, has_sales);
        assert!(
            sql.contains("\nwith\n"),
            "agreements={agreements:?}:\n{sql}"
        );
        // A spliced line would be a comment that is not in the template source.
        for line in sql.lines().filter(|l| l.trim_start().starts_with("--")) {
            assert!(
                FINANCIAL_EVENTS.lines().any(|source| source == line),
                "agreements={agreements:?}: SQL spliced into a comment: {line}"
            );
        }
        assert!(!sql.contains("{%") && !sql.contains("{#") && !sql.contains("{{"));
    }
    let count = |db: &Connection| {
        strings(
            db,
            "SELECT cast(count(*) AS VARCHAR) FROM fct_shopify_financial_events",
        )
    };
    let missing = financial_ledger();
    let empty = financial_ledger_with(|db| db.execute_batch(AGREEMENT_TABLES).unwrap());
    let populated = financial_ledger_with(|db| {
        seed_counterexample_order(db);
        db.execute_batch(AGREEMENT_TABLES).unwrap();
        insert_counterexample_agreements(db);
    });
    // Each relation is looked up on its own; every combination binds and runs in DuckDB.
    let parent_only = financial_ledger_with(|db| {
        db.execute_batch(AGREEMENT_TABLES).unwrap();
        db.execute_batch("DROP TABLE src_shopify.order_sales")
            .unwrap();
    });
    let sales_only = financial_ledger_with(|db| {
        db.execute_batch(AGREEMENT_TABLES).unwrap();
        db.execute_batch("DROP TABLE src_shopify.order_sales_agreements")
            .unwrap();
    });
    // Empty agreement tables change nothing; the populated ledger adds order 9's two events.
    assert_eq!(count(&empty), count(&missing));
    assert_eq!(count(&parent_only), count(&missing));
    assert_eq!(count(&sales_only), count(&missing));
    let base: i64 = count(&missing)[0].parse().unwrap();
    assert_eq!(count(&populated), [(base + 2).to_string()]);
}

fn financial_events_error(db: &Connection) -> String {
    db.prepare("SELECT cast(sum(net_sales) AS VARCHAR) FROM fct_shopify_financial_events")
        .and_then(|mut stmt| stmt.query_row([], |row| row.get::<_, Option<String>>(0)))
        .map(|total| format!("query succeeded with net sales {total:?}"))
        .unwrap_or_else(|error| error.to_string())
}

/// A provider agreement that lost its `order_sales` children must never read as a $0 sale
/// while it suppresses the legacy estimate. It fails closed like a truncated agreement.
#[test]
fn agreement_without_order_sales_children_fails_closed() {
    let db = financial_ledger_with(|db| {
        seed_counterexample_order(db);
        db.execute_batch(AGREEMENT_TABLES).unwrap();
        db.execute_batch(&format!(
            "INSERT INTO src_shopify.order_sales_agreements VALUES
                (9, 'gid://shopify/OrderAgreement/91', '{AGREEMENT_PLACED}', 'ORDER', false);"
        ))
        .unwrap();
    });
    let error = financial_events_error(&db);
    assert!(
        error.contains("incomplete sales agreement: missing order_sales children"),
        "{error}"
    );

    // Parent-only: agreements synced but the `order_sales` table is genuinely absent. The
    // agreement-backed order must fail closed, never fall back to the legacy estimate.
    let db = financial_ledger_with(|db| {
        seed_counterexample_order(db);
        db.execute_batch(AGREEMENT_TABLES).unwrap();
        db.execute_batch("DROP TABLE src_shopify.order_sales")
            .unwrap();
        insert_counterexample_agreements_only(db);
    });
    let error = financial_events_error(&db);
    assert!(
        error.contains("incomplete sales agreement: missing order_sales children"),
        "{error}"
    );

    // An empty agreements table without `order_sales` keeps every legacy estimate.
    let db = financial_ledger_with(|db| {
        seed_counterexample_order(db);
        db.execute_batch(AGREEMENT_TABLES).unwrap();
        db.execute_batch("DROP TABLE src_shopify.order_sales")
            .unwrap();
    });
    assert!(financial_events_error(&db).starts_with("query succeeded"));
    assert_eq!(
        strings(
            &db,
            "SELECT DISTINCT event_basis FROM fct_shopify_financial_events
             WHERE event_type = 'sale'"
        ),
        ["estimated_legacy"]
    );

    // A child sale without its required amount fails closed too.
    let db = financial_ledger_with(|db| {
        seed_counterexample_order(db);
        db.execute_batch(AGREEMENT_TABLES).unwrap();
        insert_counterexample_agreements(db);
        db.execute_batch(
            "UPDATE src_shopify.order_sales SET total_tax_amount = NULL
             WHERE id = 'gid://shopify/Sale/2'",
        )
        .unwrap();
    });
    let error = financial_events_error(&db);
    assert!(
        error.contains("incomplete sales agreement: NULL order_sales amount"),
        "{error}"
    );

    // An order with zero agreements keeps its legacy estimate beside agreement-backed orders.
    let db = financial_ledger_with(|db| {
        seed_counterexample_order(db);
        db.execute_batch(AGREEMENT_TABLES).unwrap();
        insert_counterexample_agreements(db);
    });
    assert!(financial_events_error(&db).starts_with("query succeeded"));
    assert_eq!(
        strings(
            &db,
            "SELECT DISTINCT event_basis FROM fct_shopify_financial_events
             WHERE order_id <> 9 AND event_type = 'sale'"
        ),
        ["estimated_legacy"]
    );
}

#[test]
fn pre_stream_database_without_order_adjustments_table_reads_the_refund_snapshot() {
    // Both money checks carry an explicit fallback that never names order_adjustments.
    let config = archway_data_rest::shopify_reconcile();
    for check in config["checks"].as_array().unwrap() {
        let fallback = &check["fallback_if_table_missing"];
        if check["kind"] != "money_parity" {
            assert!(fallback.is_null(), "{check}");
            continue;
        }
        assert_eq!(fallback["schema"], "src_shopify");
        assert_eq!(fallback["table"], "order_adjustments");
        let sql = fallback["duckdb_sql"].as_str().unwrap();
        assert!(!sql.contains("order_adjustments "), "{sql}");
        assert!(!sql.contains("src_shopify.order_adjustments"), "{sql}");
        assert!(sql.contains("src_shopify.refunds"), "{sql}");
        assert!(
            sql.contains("THEN error('incomplete adjustment snapshot')"),
            "{sql}"
        );
        assert!(!sql.contains(char::is_control), "{sql}");
    }

    // No order_adjustments table and a truncated snapshot: fail closed.
    let db = pre_stream_adjustment_ledger();
    assert!(
        strings(
            &db,
            "SELECT table_name FROM information_schema.tables WHERE table_name = 'order_adjustments'"
        )
        .is_empty()
    );
    let error = reconcile_discrepancies(&db).unwrap_err().to_string();
    assert!(error.contains("incomplete adjustment snapshot"), "{error}");

    // A complete snapshot reconciles from the embedded nodes alone.
    db.execute_batch(
        "UPDATE src_shopify.refunds SET _archway_raw_json = replace(_archway_raw_json,
             '\"hasNextPage\":true', '\"hasNextPage\":false');
         UPDATE src_shopify.orders SET current_subtotal_price = 160.00",
    )
    .unwrap();
    assert_eq!(reconcile_discrepancies(&db).unwrap(), ["0.0000", "0.0000"]);
}
