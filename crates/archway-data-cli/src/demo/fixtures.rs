//! January 1-30 at Northwind Goods. The same orders drive all five APIs.
use std::collections::BTreeMap;

use archway_data_rest::{AuthSpec, GeneratedPack, generate_erd_pack};
use axum::{
    Json, Router,
    extract::{Path, Query},
    http::StatusCode,
    routing::{get, post},
};
use serde_json::{Value, json};

const PRODUCTS: [&str; 6] = [
    "Day pack",
    "Trail shirt",
    "Camp mug",
    "Wool socks",
    "Travel towel",
    "Rain shell",
];
// Product index, style, unit price in cents.
const VARIANTS: [(usize, &str, i64); 8] = [
    (0, "Forest", 8900),
    (0, "Stone", 8900),
    (1, "S", 3950),
    (1, "M", 3950),
    (2, "Enamel", 1850),
    (3, "Heather", 2400),
    (4, "Large", 3250),
    (5, "Navy", 12900),
];

fn dollars(cents: i64) -> String {
    let sign = if cents < 0 { "-" } else { "" };
    let amount = cents.unsigned_abs();
    format!("{sign}{}.{:02}", amount / 100, amount % 100)
}

fn money(cents: i64) -> Value {
    json!({"shopMoney":{"amount":dollars(cents),"currencyCode":"USD"}})
}

fn zero_rate_tax() -> Value {
    json!([{"title":"Zero rate","rate":0,"priceSet":money(0)}])
}

fn timestamp(day: usize) -> String {
    format!("2026-01-{day:02}T12:00:00Z")
}

fn epoch(day: usize) -> i64 {
    // 2026-01-01 at noon UTC.
    1_767_268_800 + (day as i64 - 1) * 86_400
}

fn email(id: usize) -> String {
    format!("shopper{id}@example.com")
}

struct Order {
    id: usize,
    day: usize,
    customer: usize,
    variant: usize,
    quantity: i64,
    discount: i64,
    subtotal: i64,
    refund: i64,
}

fn orders() -> impl Iterator<Item = Order> {
    (0..24).map(|i| {
        let variant = i % VARIANTS.len();
        let price = VARIANTS[variant].2;
        let quantity = if i % 3 == 1 { 2 } else { 1 };
        let discount = if i.is_multiple_of(4) {
            price * quantity / 10
        } else {
            0
        };
        Order {
            id: 1001 + i,
            day: 1 + i * 29 / 23,
            customer: 201 + i % 12,
            variant,
            quantity,
            discount,
            subtotal: price * quantity - discount,
            // The merchandise refund excludes the $2 retained per return.
            refund: if matches!(i, 3 | 10 | 17) {
                price - 200
            } else {
                0
            },
        }
    })
}

impl Order {
    fn total(&self) -> i64 {
        self.subtotal + 500 // Standard shipping, no sales tax.
    }

    fn shopify(&self) -> Value {
        let id = self.id;
        let created = timestamp(self.day);
        let updated = timestamp(self.day + usize::from(self.refund > 0));
        let mut transactions = vec![json!({
            "id":format!("gid://shopify/OrderTransaction/{id}"),"kind":"SALE","status":"SUCCESS",
            "gateway":"stripe","amountSet":money(self.total()),"test":false,
            "createdAt":created,"processedAt":created
        })];
        if self.refund > 0 {
            transactions.push(json!({
                "id":format!("gid://shopify/OrderTransaction/9{id}"),"kind":"REFUND","status":"SUCCESS",
                "parentTransaction":{"id":transactions[0]["id"]},"gateway":"stripe","test":false,
                "amountSet":money(self.refund),"createdAt":updated,"processedAt":updated
            }));
        }
        json!({
            "id":id.to_string(),"legacyResourceId":id.to_string(),"name":format!("#{id}"),"number":id,
            "customer":{"legacyResourceId":self.customer},"email":email(self.customer),
            "createdAt":created,"processedAt":created,"updatedAt":updated,"currencyCode":"USD",
            "presentmentCurrencyCode":"USD","displayFulfillmentStatus":"FULFILLED",
            "displayFinancialStatus":if self.refund > 0 {"PARTIALLY_REFUNDED"} else {"PAID"},
            "subtotalPriceSet":money(self.subtotal),"totalDiscountsSet":money(self.discount),
            "totalRefundedSet":money(self.refund),"totalTaxSet":money(0),"totalShippingPriceSet":money(500),
            "totalPriceSet":money(self.total()),"currentTotalPriceSet":money(self.total()-self.refund),
            "currentSubtotalPriceSet":money(self.subtotal-self.refund),
            "currentTotalDiscountsSet":money(self.discount),"currentTotalTaxSet":money(0),
            "sourceName":"web","test":false,"taxesIncluded":false,"confirmed":true,"tags":["online"],
            "discountCodes":if self.discount > 0 {vec!["WELCOME10"]} else {vec![]},
            "transactions":transactions,"fulfillments":[{"id":format!("gid://shopify/Fulfillment/{id}"),
                "status":"SUCCESS","displayStatus":"DELIVERED","createdAt":created,"updatedAt":updated,
                "location":{"legacyResourceId":401+id%2},"trackingInfo":[]}]
        })
    }

    fn line(&self) -> Value {
        let (product, style, price) = VARIANTS[self.variant];
        let allocations = if self.discount == 0 {
            vec![]
        } else {
            vec![
                json!({"discountApplication":{"index":0},"allocatedAmountSet":money(self.discount)}),
            ]
        };
        json!({
            "id":format!("gid://shopify/LineItem/{}", self.id),"product":{"legacyResourceId":301+product},
            "variant":{"legacyResourceId":501+self.variant},"sku":format!("NW-{}",501+self.variant),
            "title":PRODUCTS[product],"variantTitle":style,"name":format!("{} - {style}",PRODUCTS[product]),
            "vendor":"Northwind Goods","quantity":self.quantity,"originalUnitPriceSet":money(price),
            "totalDiscountSet":money(self.discount),"discountAllocations":allocations,"taxLines":zero_rate_tax(),
            "taxable":false,"requiresShipping":true,"isGiftCard":false,"unfulfilledQuantity":0,
            "fulfillmentStatus":"fulfilled"
        })
    }

    fn refunds(&self) -> Value {
        if self.refund == 0 {
            return json!([]);
        }
        let id = self.id;
        let date = timestamp(self.day + 1);
        json!([{
            "id":format!("gid://shopify/Refund/{id}"),"createdAt":date,"processedAt":date,
            "totalRefundedSet":money(self.refund),
            "orderAdjustments":{"nodes":[], "pageInfo":{"hasNextPage":false}}
        }])
    }
}

fn products() -> Vec<Value> {
    PRODUCTS.iter().enumerate().map(|(p, title)| {
        json!({"id":301+p,"legacyResourceId":301+p,"title":title,"handle":title.to_lowercase().replace(' ', "-"),
            "vendor":"Northwind Goods","productType":"Outdoors","status":"ACTIVE","tags":["trail"],
            "createdAt":timestamp(1),"publishedAt":timestamp(1),"updatedAt":timestamp(30)})
    }).collect()
}

fn variants(product_id: usize) -> Vec<Value> {
    VARIANTS.iter().enumerate().filter(|(_, v)| 301 + v.0 == product_id)
        .map(|(i, (_, style, price))| json!({
            "legacyResourceId":501+i,"inventoryItem":{"legacyResourceId":701+i},
            "title":style,"sku":format!("NW-{}",501+i),"price":dollars(*price),
            "inventoryQuantity":60+2*i,"taxable":false,"createdAt":timestamp(1),"updatedAt":timestamp(30)
        })).collect()
}

fn inventory() -> Vec<Value> {
    VARIANTS
        .iter()
        .enumerate()
        .map(|(i, (_, _, price))| {
            json!({"id":701+i,"legacyResourceId":701+i,"sku":format!("NW-{}",501+i),
            "unitCost":{"amount":dollars(price*2/5),"currencyCode":"USD"},"tracked":true,
            "requiresShipping":true,"createdAt":timestamp(1),"updatedAt":timestamp(30)})
        })
        .collect()
}

fn inventory_levels(item_id: usize) -> Vec<Value> {
    let i = item_id - 701;
    (401..=402)
        .map(|location| {
            json!({
                "id":format!("gid://shopify/InventoryLevel/{location}?inventory_item_id={item_id}"),
                "location":{"legacyResourceId":location},"updatedAt":timestamp(30),
                "quantities":[{"id":format!("gid://shopify/InventoryQuantity/{location}{i}"),
                    "name":"available","quantity":30+i,"updatedAt":timestamp(30)}]
            })
        })
        .collect()
}

async fn shopify(Json(body): Json<Value>) -> Result<Json<Value>, StatusCode> {
    let query = body["query"].as_str().ok_or(StatusCode::BAD_REQUEST)?;
    let vars = &body["variables"];
    let parent = |key: &str, kind: &str| {
        vars[key]
            .as_str()
            .and_then(|gid| gid.strip_prefix(&format!("gid://shopify/{kind}/")))
            .and_then(|v| v.parse::<usize>().ok())
            .ok_or(StatusCode::BAD_REQUEST)
    };
    let order = || {
        let id = parent("order_id", "Order")?;
        orders().find(|o| o.id == id).ok_or(StatusCode::NOT_FOUND)
    };
    if query.starts_with("query OrderRefunds") {
        return Ok(Json(
            json!({"data":{"order":{"refunds":order()?.refunds()}}}),
        ));
    }
    let (head, args) = query.split_once("(first:").ok_or(StatusCode::BAD_REQUEST)?;
    let root = head
        .split_whitespace()
        .last()
        .ok_or(StatusCode::BAD_REQUEST)?;
    let limit = args
        .split(',')
        .next()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .ok_or(StatusCode::BAD_REQUEST)?;
    let start = vars["after"]
        .as_str()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let connection = |rows: Vec<Value>| {
        let end = start.saturating_add(limit).min(rows.len());
        let nodes = rows.get(start..end).unwrap_or_default();
        json!({(root):{"nodes":nodes,"pageInfo":{"hasNextPage":end < rows.len(),"endCursor":end.to_string()}}})
    };
    if vars.get("order_id").is_some() {
        let order = order()?;
        let id = order.id;
        let rows = match root {
            "lineItems" => vec![order.line()],
            "shippingLines" => vec![json!({"id":format!("gid://shopify/ShippingLine/{id}"),
                "title":"Standard","code":"STD","source":"shopify","taxLines":zero_rate_tax(),
                "originalPriceSet":money(500),"discountedPriceSet":money(500)})],
            "agreements" => vec![json!({
                "id": format!("gid://shopify/OrderAgreement/{id}"),
                "happenedAt": timestamp(order.day),
                "reason": "ORDER",
                "sales": {
                    "nodes": [
                        {
                            "id": format!("gid://shopify/Sale/{id}01"),
                            "actionType": "ORDER",
                            "lineType": "PRODUCT",
                            "quantity": order.quantity,
                            "totalAmount": money(order.subtotal),
                            "totalDiscountAmountBeforeTaxes": money(order.discount),
                            "totalDiscountAmountAfterTaxes": money(order.discount),
                            "totalTaxAmount": money(0),
                            "lineItem": {"id": format!("gid://shopify/LineItem/{id}")}
                        },
                        {
                            "id": format!("gid://shopify/Sale/{id}02"),
                            "actionType": "ORDER",
                            "lineType": "SHIPPING",
                            "quantity": 1,
                            "totalAmount": money(500),
                            "totalDiscountAmountBeforeTaxes": money(0),
                            "totalDiscountAmountAfterTaxes": money(0),
                            "totalTaxAmount": money(0)
                        }
                    ],
                    "pageInfo": {"hasNextPage": false}
                }
            })],
            _ => return Err(StatusCode::NOT_FOUND),
        };
        return Ok(Json(json!({"data":{"order":connection(rows)}})));
    }
    if vars.get("refund_id").is_some() {
        let id = parent("refund_id", "Refund")?;
        let order = orders()
            .find(|o| o.id == id && o.refund > 0)
            .ok_or(StatusCode::NOT_FOUND)?;
        let rows = match root {
            "refundLineItems" => vec![json!({
                "id":format!("gid://shopify/RefundLineItem/{id}"),"lineItem":{"id":format!("gid://shopify/LineItem/{id}")},
                "quantity":1,"restockType":"RETURN","subtotalSet":money(order.refund),"totalTaxSet":money(0)
            })],
            "orderAdjustments" => vec![json!({"id":format!("gid://shopify/OrderAdjustment/{id}"),
                "reason":"REFUND_DISCREPANCY","amountSet":money(0),"taxAmountSet":money(0)})],
            // These returns refund merchandise only. The store keeps shipping.
            "refundShippingLines" => vec![json!({
                "id":format!("gid://shopify/RefundShippingLine/{id}"),"createdAt":timestamp(order.day+1),
                "shippingLine":{"id":format!("gid://shopify/ShippingLine/{id}")},
                "subtotalAmountSet":money(0),"taxAmountSet":money(0)
            })],
            _ => return Err(StatusCode::NOT_FOUND),
        };
        return Ok(Json(json!({"data":{"refund":connection(rows)}})));
    }
    let rows: Vec<_> = match root {
        "variants" => {
            let id = parent("product_id","Product")?;
            return Ok(Json(json!({"data":{"product":connection(variants(id))}})));
        }
        "inventoryLevels" => {
            let id = parent("inventory_item_id","InventoryItem")?;
            if !(701..701+VARIANTS.len()).contains(&id) {
                return Err(StatusCode::NOT_FOUND);
            }
            return Ok(Json(json!({"data":{"inventoryItem":connection(inventory_levels(id))}})));
        }
        "orders" => orders().map(|o| o.shopify()).collect(),
        "customers" => (201..=212).map(|id| {
            let spent: i64 = orders().filter(|o|o.customer==id).map(|o|o.total()-o.refund).sum();
            json!({"legacyResourceId":id,"defaultEmailAddress":{"emailAddress":email(id)},
                "state":"ENABLED","numberOfOrders":2,"amountSpent":{"amount":dollars(spent),"currencyCode":"USD"},
                "verifiedEmail":true,"taxExempt":false,"tags":["returning"],"createdAt":timestamp(1),"updatedAt":timestamp(30)})
        }).collect(),
        "products" => products(),
        "inventoryItems" => inventory(),
        "locations" => ["West warehouse","East warehouse"].iter().enumerate().map(|(i, name)|
            json!({"legacyResourceId":401+i,"name":name,"isActive":true,"address":{"countryCode":"US"}})).collect(),
        "collections" => vec![json!({"legacyResourceId":601,"title":"Trail essentials","handle":"trail-essentials","updatedAt":timestamp(1)})],
        "abandonedCheckouts" => (1..=4).map(|i|json!({"id":format!("gid://shopify/AbandonedCheckout/{i}"),
            "customer":{"legacyResourceId":200+i},"createdAt":timestamp(5*i),"updatedAt":timestamp(5*i),
            "totalPriceSet":money(4450),"subtotalPriceSet":money(3950),"totalDiscountSet":money(0),"totalTaxSet":money(0)})).collect(),
        _ => return Err(StatusCode::NOT_FOUND),
    };
    Ok(Json(json!({"data":connection(rows)})))
}

fn page(data: Value) -> axum::routing::MethodRouter {
    get(move || async move { Json(data) })
}

fn stripe_list(data: Vec<Value>) -> Value {
    json!({"object":"list","has_more":false,"data":data})
}

fn stripe() -> Router {
    let mut tables: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
    let mut push = |name: &'static str, row| tables.entry(name).or_default().push(row);
    for id in 201..=212 {
        push(
            "customers",
            json!({"id":format!("cus_{id}"),"email":email(id),"currency":"usd",
            "balance":0,"delinquent":false,"created":epoch(1),"metadata":{"shopify_id":id}}),
        );
    }
    for (i, title) in PRODUCTS.iter().enumerate() {
        push(
            "products",
            json!({"id":format!("prod_{i}"),"name":title,"active":true,"created":epoch(1),"updated":epoch(1)}),
        );
    }
    for (i, (product, _, price)) in VARIANTS.iter().enumerate() {
        push(
            "prices",
            json!({"id":format!("price_{i}"),"product":format!("prod_{product}"),"currency":"usd",
            "unit_amount":price,"active":true,"billing_scheme":"per_unit","created":epoch(1),
            "type":if i==5 {"recurring"} else {"one_time"},"recurring":(i==5).then(||json!({"interval":"month","interval_count":1}))}),
        );
    }

    let mut payout = 0;
    for o in orders() {
        let id = o.id;
        let created = epoch(o.day);
        let amount = o.total();
        let fee = (amount * 29 + 500) / 1000 + 30;
        payout += amount - fee - o.refund;
        let customer = format!("cus_{}", o.customer);
        let intent = format!("pi_{id}");
        let charge = format!("ch_{id}");
        let invoice = format!("in_{id}");
        let txn = format!("txn_{id}");
        let subscription = (o.variant == 5).then(|| format!("sub_{id}"));
        push(
            "payment_intents",
            json!({"id":intent,"customer":customer,"amount":amount,"amount_received":amount,
            "currency":"usd","status":"succeeded","capture_method":"automatic","created":created}),
        );
        push(
            "charges",
            json!({"id":charge,"customer":customer,"payment_intent":intent,"balance_transaction":txn,
            "invoice":invoice,"amount":amount,"amount_refunded":o.refund,"currency":"usd","status":"succeeded",
            "paid":true,"captured":true,"refunded":false,"livemode":true,"created":created,"metadata":{"shopify_order_id":id}}),
        );
        push(
            "balance_transactions",
            json!({"id":txn,"source":charge,"type":"charge","status":"available",
            "currency":"usd","amount":amount,"fee":fee,"net":amount-fee,"reporting_category":"charge",
            "created":created,"available_on":created,"fee_details":[{"amount":fee,"currency":"usd","type":"stripe_fee"}]}),
        );
        push(
            "invoices",
            json!({"id":invoice,"customer":customer,"subscription":subscription,"charge":charge,
            "payment_intent":intent,"number":format!("INV-{id}"),"status":"paid","currency":"usd",
            "subtotal":o.subtotal,"tax":0,"total":amount,"amount_due":amount,"amount_paid":amount,
            "amount_remaining":0,"paid":true,"attempted":true,"attempt_count":1,"created":created}),
        );
        if id == 1001 {
            push(
                "disputes",
                json!({"id":"dp_1001","charge":charge,"payment_intent":intent,
                "amount":amount,"currency":"usd","status":"won","reason":"duplicate",
                "is_charge_refundable":true,"created":epoch(15)}),
            );
        }
        if let Some(sub) = subscription {
            push(
                "subscriptions",
                json!({"id":sub,"customer":customer,"status":"active","currency":"usd","livemode":true,
                "collection_method":"charge_automatically","cancel_at_period_end":false,
                "start_date":created,"created":created,"current_period_start":created,"current_period_end":created+31*86400}),
            );
        }
        if o.refund > 0 {
            let date = epoch(o.day + 1);
            let refund = format!("re_{id}");
            let reversal = format!("txn_refund_{id}");
            push(
                "refunds",
                json!({"id":refund,"payment_intent":intent,"charge":charge,"balance_transaction":reversal,
                "amount":o.refund,"currency":"usd","status":"succeeded","reason":"requested_by_customer","created":date}),
            );
            push(
                "balance_transactions",
                json!({"id":reversal,"source":refund,"type":"refund","status":"available",
                "currency":"usd","amount":-o.refund,"fee":0,"net":-o.refund,"reporting_category":"refund",
                "created":date,"available_on":date,"fee_details":[]}),
            );
            push(
                "credit_notes",
                json!({"id":format!("cn_{id}"),"customer":customer,"invoice":invoice,
                "refund":refund,"number":format!("CN-{id}"),"type":"post_payment","status":"issued","reason":"order_change",
                "currency":"usd","amount":o.refund,"subtotal":o.refund,"created":date}),
            );
        }
    }
    push(
        "payouts",
        json!({"id":"po_month","balance_transaction":"txn_month","amount":payout,"currency":"usd",
        "status":"paid","type":"bank_account","method":"standard","automatic":true,"arrival_date":epoch(30),"created":epoch(30)}),
    );
    push(
        "balance_transactions",
        json!({"id":"txn_month","source":"po_month","type":"payout","status":"available",
        "currency":"usd","amount":-payout,"fee":0,"net":-payout,"reporting_category":"payout",
        "created":epoch(30),"available_on":epoch(30),"fee_details":[]}),
    );
    let mut router = Router::new();
    for (name, rows) in tables {
        router = router.route(&format!("/v1/{name}"), page(stripe_list(rows)));
    }
    router
        .route("/v1/invoices/{invoice_id}/lines", get(invoice_lines))
        .route("/v1/subscription_items", get(subscription_items))
}

async fn invoice_lines(Path(invoice): Path<String>) -> Result<Json<Value>, StatusCode> {
    let o = orders()
        .find(|o| invoice == format!("in_{}", o.id))
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(stripe_list(vec![
        json!({"id":format!("il_{}",o.id),"type":if o.variant==5 {"subscription"} else {"invoiceitem"},
           "description":PRODUCTS[VARIANTS[o.variant].0],"amount":o.subtotal,"currency":"usd",
           "price":{"id":format!("price_{}",o.variant)},"quantity":o.quantity,"proration":false}),
        json!({"id":format!("il_ship_{}",o.id),"type":"invoiceitem","description":"Shipping",
           "amount":500,"currency":"usd","quantity":1,"proration":false}),
    ])))
}

async fn subscription_items(
    Query(params): Query<BTreeMap<String, String>>,
) -> Result<Json<Value>, StatusCode> {
    let o = orders()
        .find(|o| params.get("subscription") == Some(&format!("sub_{}", o.id)))
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(stripe_list(vec![
        json!({"id":format!("si_{}",o.id),"price":{"id":format!("price_{}",o.variant)},
        "quantity":o.quantity,"created":epoch(o.day)}),
    ])))
}

fn klaviyo(pack: &GeneratedPack) -> Router {
    let profiles = (201..=212)
        .map(|id| {
            json!({"type":"profile","id":format!("profile_{id}"),
                "attributes":{"email":email(id),"external_id":id.to_string(),"created":timestamp(1),
                "updated":timestamp(30),"properties":{"customer_type":"returning"}}})
        })
        .collect::<Vec<_>>();
    let events = orders().map(|o| {
        let mut properties = json!({"$value":dollars(o.subtotal),"order_id":o.id});
        match o.id % 4 {
            0 => properties["$attributed_message"] = json!("campaign_demo"),
            1 => properties["$attributed_message"] = json!("sms_campaign_demo"),
            2 => properties["$attributed_flow"] = json!("flow_demo"),
            _ => (),
        }
        json!({"type":"event","id":format!("event_{}",o.id),"attributes":{"uuid":format!("placed_{}",o.id),
            "datetime":timestamp(o.day),"timestamp":epoch(o.day),"event_properties":properties},
            "relationships":{"profile":{"data":{"type":"profile","id":format!("profile_{}",o.customer)}},
                "metric":{"data":{"type":"metric","id":"metric_demo"}}}})
    }).collect::<Vec<_>>();
    let mut audiences = Vec::new();
    let mut messages = BTreeMap::new();
    let campaigns = [
        ("campaign_demo", "Gear guide", "email"),
        ("sms_campaign_demo", "New year text offer", "sms"),
    ]
    .map(|(id, title, channel)| {
        let message = json!({"type":"campaign-message","id":format!("{channel}_message")});
        let audience = json!({"type":"campaign-audience","id":format!("{channel}_audience")});
        let campaign = json!({"type":"campaign","id":id});
        audiences.push(json!({
            "type":"campaign-audience","id":audience["id"],
            "attributes":{"created":timestamp(1),"updated":timestamp(1),
                "definition":{"name":"Newsletter","included":["list_demo"],"excluded":[],"priority":1}},
            "relationships":{"campaign":{"data":campaign}}
        }));
        messages.insert(id, json!({"data":[{
            "type":"campaign-message","id":message["id"],
            "attributes":{"created":timestamp(1),"updated":timestamp(1),
                "definition":{"name":title,"status":"sent",
                    "send_options":{"send_time":timestamp(1),"send_strategy":"static"}}},
            "relationships":{"campaign":{"data":campaign},"campaign-audience":{"data":audience}}
        }],"links":{"next":null}}));
        json!({
            "type":"campaign","id":id,"attributes":{
                "definition":{"name":title,"archived":false,"builder":channel},
                "created_at":timestamp(1),"updated_at":timestamp(1)
            },
            "relationships":{"campaign-messages":{"data":[message]},
                             "campaign-audiences":{"data":[audience]}}
        })
    });
    let mut router = Router::new()
        .route(
            "/api/profiles",
            page(json!({"data":profiles,"links":{"next":null}})),
        )
        .route(
            "/api/events",
            page(json!({"data":events,"links":{"next":null}})),
        )
        .route(
            "/api/campaigns",
            page(json!({"data":campaigns,"included":audiences,"links":{"next":null}})),
        )
        .route(
            "/api/campaigns/{id}/campaign-messages",
            get(move |Path(id): Path<String>| {
                let page = messages.get(id.as_str()).cloned();
                async move { page.map(Json).ok_or(StatusCode::NOT_FOUND) }
            }),
        );
    for name in ["metrics", "flows", "lists", "segments"] {
        let mut seed = pack.fixtures[&format!("{name}_page1.json")].clone();
        seed["data"][0]["attributes"]["created"] = json!(timestamp(1));
        seed["data"][0]["attributes"]["updated"] = json!(timestamp(30));
        router = router.route(&format!("/api/{name}"), page(seed));
    }
    router
}

// Credit each purchase to Meta, Google or direct traffic, once.
fn attributed_revenue(day: usize, channel: usize) -> i64 {
    orders()
        .filter(|o| o.day == day && o.id % 3 == channel)
        .map(|o| o.subtotal)
        .sum()
}

// Independent monthly control total for the six-day spending cycle.
pub(super) const META_SPEND_CENTS: i64 = 19_125;

fn meta_ads(pack: &GeneratedPack) -> Result<Router, String> {
    let mut router = Router::new();
    for stream in &pack.spec.streams {
        if let Some(job) = &stream.async_job {
            let submitted = pack.fixtures["insights_page1.json"].clone();
            let completed = pack.fixtures["insights_page2.json"].clone();
            let report = submitted["report_run_id"]
                .as_str()
                .ok_or("missing demo report ID")?;
            let poll = job.poll_path.replace("{job_id}", report);
            let download = job
                .download_path
                .as_deref()
                .ok_or("missing demo download path")?
                .replace("{job_id}", report);
            let rows = (1..=30).map(|day| {
                let spend = 525 + (day%6) as i64 * 45;
                let clicks = 9 + day%7;
                let impressions = 480 + day*11;
                let revenue = attributed_revenue(day, 0);
                let date = format!("2026-01-{day:02}");
                json!({"date_start":date,"date_stop":date,"account_id":"1234567890","campaign_id":"21",
                    "adset_id":"31","ad_id":"41","ad_name":"Spring ad","adset_name":"Spring audience",
                    "impressions":impressions,"clicks":clicks,"spend":dollars(spend),"reach":impressions*4/5,
                    "frequency":1.25,"inline_link_clicks":clicks-1,"ctr":100.0*clicks as f64/impressions as f64,
                    "cpc":dollars(spend/clicks as i64),"cpm":dollars(spend*1000/impressions as i64),
                    "actions":[{"action_type":"purchase","value":usize::from(revenue>0).to_string()}],
                    "action_values":[{"action_type":"purchase","value":dollars(revenue)}]})
            }).collect::<Vec<_>>();
            router = router
                .route(
                    &job.submit_path,
                    post(move || async move { Json(submitted) }),
                )
                .route(&poll, page(completed))
                .route(&download, page(json!({"data":rows})));
        } else {
            let mut data = pack.fixtures[&format!("{}_page1.json", stream.name)].clone();
            if stream.name == "accounts" {
                data["data"][0]["name"] = json!("Northwind Goods");
            }
            router = router.route(&stream.path, page(data));
        }
    }
    Ok(router)
}

fn google_ads(pack: &GeneratedPack) -> Result<Router, String> {
    let mut reports = BTreeMap::new();
    for stream in &pack.spec.streams {
        let query = stream
            .body
            .as_ref()
            .and_then(|b| b["query"].as_str())
            .ok_or("missing GAQL query")?;
        let mut row = pack.fixtures[&format!("{}_page1.json", stream.name)]["results"][0].clone();
        let rows = if stream.name.ends_with("_stats") {
            (1..=30).map(|day| {
                let clicks = 8 + day%5;
                let revenue = attributed_revenue(day, 1);
                row["segments"]["date"] = json!(format!("2026-01-{day:02}"));
                row["metrics"] = json!({"costMicros":(420 + day%7*38)*10_000,"clicks":clicks,
                    "impressions":250+day*9,"interactions":clicks,"conversions":usize::from(revenue>0),
                    "conversionsValue":dollars(revenue),"allConversions":usize::from(revenue>0),
                    "allConversionsValue":dollars(revenue),"viewThroughConversions":0});
                if stream.name=="keyword_stats" {
                    row["adGroupCriterion"]["keyword"]["text"] = json!("trail gear");
                }
                row.clone()
            }).collect::<Vec<_>>()
        } else {
            match stream.name.as_str() {
                "accounts" => row["customer"]["descriptiveName"] = json!("Northwind Goods"),
                "campaigns" => row["campaign"]["name"] = json!("Winter search"),
                "ad_groups" => row["adGroup"]["name"] = json!("Trail gear"),
                "ads" => row["adGroupAd"]["ad"]["name"] = json!("Pack for winter"),
                _ => return Err("unknown Google Ads resource".into()),
            }
            vec![row]
        };
        reports.insert(query.to_owned(), json!({"results":rows}));
    }
    let reports = std::sync::Arc::new(reports);
    Ok(Router::new().route(
        &pack.spec.streams[0].path,
        post(move |Json(body): Json<Value>| async move {
            let query = body["query"].as_str().ok_or(StatusCode::BAD_REQUEST)?;
            reports
                .get(query)
                .cloned()
                .map(Json)
                .ok_or(StatusCode::NOT_FOUND)
        }),
    ))
}

pub(super) fn build(name: &str, base_url: &str) -> Result<(GeneratedPack, Router), String> {
    let mut pack = generate_erd_pack(name).map_err(|e| e.to_string())?;
    let spec = &mut pack.spec;
    spec.base_url = base_url.into();
    spec.auth = AuthSpec::None;
    // Bind the public sample values before dropping tenant variables.
    for (key, var) in std::mem::take(&mut spec.vars) {
        let token = format!("{{{{var.{key}}}}}");
        let sample = var.example.ok_or("missing demo variable example")?;
        if let Some(probe) = &mut spec.probe {
            probe.path = probe.path.replace(&token, &sample);
        }
        for stream in &mut spec.streams {
            stream.path = stream.path.replace(&token, &sample);
            for value in stream.query_params.values_mut() {
                *value = value.replace(&token, &sample);
            }
            if let Some(zone) = stream
                .replace_window
                .as_mut()
                .and_then(|w| w.timezone.as_mut())
            {
                *zone = zone.replace(&token, &sample);
            }
            if let Some(job) = &mut stream.async_job {
                job.submit_path = job.submit_path.replace(&token, &sample);
            }
        }
    }
    spec.validate().map_err(|e| e.to_string())?;
    let mut routes = match name {
        "shopify" => Router::new().route(&spec.streams[0].path, post(shopify)),
        "stripe" => stripe(),
        "klaviyo" => klaviyo(&pack),
        "meta_ads" => meta_ads(&pack)?,
        "google_ads" => google_ads(&pack)?,
        _ => return Err("unknown demo pack".into()),
    };
    if let Some(probe) = &pack.spec.probe {
        routes = routes.route(&probe.path, page(pack.fixtures["probe.json"].clone()));
    }
    Ok((pack, routes))
}
