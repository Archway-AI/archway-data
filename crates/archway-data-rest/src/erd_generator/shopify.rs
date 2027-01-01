//! Shopify Admin GraphQL and the historical order export share the same money and ID types.
use super::*;
use crate::{ColumnType::*, VarFormat, VarNormalizer::*};

const PATH: &str = "/admin/api/2026-10/graphql.json";
const TOKEN_HEADER: &str = "X-Shopify-Access-Token";
const REPLACE_CHILDREN: &str = "Replace the child set whenever the parent is refreshed.";
const CREATED: &str = "2026-01-01T12:00:00Z";
const UPDATED: &str = "2026-01-02T12:00:00Z";

fn pack(provider: &str, auth: AuthSpec, streams: Vec<StreamBlueprint>) -> ErdBlueprint {
    let mut blueprint = blueprint(
        provider,
        "https://{{var.shop_domain}}",
        "https://fivetran.com/docs/connectors/applications/shopify/connector-schema.md",
        auth,
        streams,
        vec![
            improvement(
                "Repeated money representations",
                "ORDER and ORDER_LINE expose scalar prices and nested money sets.",
                "Use shop money for all amounts. Keep presentment currency separate and store prices as DECIMAL(18,4).",
            ),
            improvement(
                "GraphQL line IDs in REST models",
                "The dbt_shopify REST billing model casts the line ID to a number.",
                "Preserve the GraphQL ID in source tables. Expose the numeric portion as text in DuckDB order_line and order_line_refund views.",
            ),
            improvement(
                "Shop connection settings",
                "The source schema describes tables independently of the shop connection.",
                r#"Set SHOPIFY_SHOP_DOMAIN. Existing custom apps use SHOPIFY_ACCESS_TOKEN with shopify. To switch shopify to 2026 client credentials, use the shopify_bulk oauth2_client_credentials auth block with token_header: "X-Shopify-Access-Token" and token_prefix: ""."#,
            ),
        ],
    )
    .var("shop_domain", SourceVarSpec {
        env: "SHOPIFY_SHOP_DOMAIN".into(),
        required: true,
        default: None,
        example: Some("example-shop.myshopify.com".into()),
        format: VarFormat::Hostname,
        normalizers: vec![Trim, StripHttps, StripTrailingSlash, Lowercase],
        secret: false,
    });
    blueprint.probe = Some(crate::ProbeSpec {
        path: PATH.into(),
        method: HttpMethod::Post,
        body: Some(json!({
            "query": r#"query { orders(first: 1, query: "status:any") { nodes { id } } }"#
        })),
        records_path: "data.orders.nodes".into(),
        ..Default::default()
    });
    blueprint
}

pub(super) fn shopify() -> ErdBlueprint {
    let mut blueprint = pack(
        "shopify",
        AuthSpec::ApiKeyHeader {
            header: TOKEN_HEADER.into(),
            env: "SHOPIFY_ACCESS_TOKEN".into(),
            prefix: None,
        },
        vec![
            orders(),
            order_line_items(),
            refunds(),
            customers(),
            products(),
            locations(),
            inventory_items(),
            collections(),
            abandoned_checkouts(),
        ],
    );
    blueprint.improvements.push(improvement(
        "Using the inventory item timestamp to detect stock changes",
        "Inventory items and inventory levels have separate update timestamps.",
        "Run a full merge refresh of inventory_items and inventory_levels on every sync. Stock changes can advance InventoryLevel.updatedAt without changing InventoryItem.updatedAt. Keep both updated_at columns as timestamps.",
    ));
    blueprint
}

// Keep the response path, projected column and DuckDB type together.
fn typed(
    view: &str,
    grain: &str,
    pk: &[&str],
    columns: &[(&str, &str, ColumnType)],
) -> EntityBlueprint {
    let (paths, types): (Vec<_>, Vec<_>) = columns
        .iter()
        .map(|&(path, name, ty)| ((path, name), (name, ty)))
        .unzip();
    entity(view, grain, pk, &paths).types(&types)
}

fn connection(
    name: &str,
    root: &str,
    first: u32,
    fields: &str,
    table: EntityBlueprint,
    node: Value,
) -> StreamBlueprint {
    let (filter, incremental) = match root {
        "orders" => (r#", query: "status:any updated_at:>={{since}}""#, true),
        "locations" => (", includeInactive: true", false),
        "inventoryItems" => ("", false),
        _ => (r#", query: "updated_at:>={{since}}""#, true),
    };
    let query = format!(
        "query ($after: String) {{ {root}(first: {first}, after: $after{filter}) {{
          pageInfo {{ hasNextPage endCursor }} nodes {{ {fields} }}
        }} }}"
    );
    let mut source = stream(
        name, PATH, &format!("data.{root}.nodes"),
        if incremental { table.cursor("updated_at") } else { table },
        json!({"data":{(root):{"pageInfo":{"hasNextPage":false,"endCursor":"end"},"nodes":[node]}}}),
    )
    .post(json!({"query":query, "variables":{"after":"{{after}}"}}))
    .pagination(body_cursor(&format!("data.{root}.pageInfo.endCursor"), "after"));
    if matches!(root, "orders" | "products" | "inventoryItems") {
        source.spec.max_pages = 10_000;
    }
    if !incremental {
        return source;
    }
    source.incremental(IncrementalSpec {
        cursor_field: "updatedAt".into(),
        cursor_param: "since".into(),
        cursor_template: None,
        cursor_location: CursorLocation::JsonBodyPlaceholder,
        cursor_format: CursorFormat::Iso8601,
        lookback_seconds: 600,
        initial_value: Some("1970-01-01T00:00:00Z".into()),
    })
}

const ORDER_FIELDS: &str = "
    legacyResourceId customer { legacyResourceId } name number email
    createdAt updatedAt processedAt closedAt cancelledAt cancelReason
    displayFinancialStatus displayFulfillmentStatus currencyCode presentmentCurrencyCode
    totalPriceSet { shopMoney { amount } } subtotalPriceSet { shopMoney { amount } }
    totalDiscountsSet { shopMoney { amount } } totalTaxSet { shopMoney { amount } }
    totalShippingPriceSet { shopMoney { amount } } totalRefundedSet { shopMoney { amount } }
    currentTotalPriceSet { shopMoney { amount } } currentSubtotalPriceSet { shopMoney { amount } }
    currentTotalDiscountsSet { shopMoney { amount } } currentTotalTaxSet { shopMoney { amount } }
    sourceName note tags test confirmed";

const LINE_FIELDS: &str = "
    id product { legacyResourceId } variant { legacyResourceId } sku title variantTitle vendor name
    quantity originalUnitPriceSet { shopMoney { amount } } totalDiscountSet { shopMoney { amount } }
    taxable requiresShipping isGiftCard unfulfilledQuantity fulfillmentStatus
    discountAllocations { allocatedAmountSet { shopMoney { amount currencyCode } } discountApplication { index } }
    taxLines { title rate priceSet { shopMoney { amount } } }";

fn order() -> EntityBlueprint {
    typed(
        "order",
        "One order in the shop",
        &["id"],
        &[
            ("legacyResourceId", "id", Bigint),
            ("customer.legacyResourceId", "customer_id", Bigint),
            ("name", "name", Varchar),
            ("number", "order_number", Bigint),
            ("email", "email", Varchar),
            ("createdAt", "created_at", Timestamptz),
            ("updatedAt", "updated_at", Timestamptz),
            ("processedAt", "processed_at", Timestamptz),
            ("closedAt", "closed_at", Timestamptz),
            ("cancelledAt", "cancelled_at", Timestamptz),
            ("cancelReason", "cancel_reason", Varchar),
            ("displayFinancialStatus", "financial_status", Varchar),
            ("displayFulfillmentStatus", "fulfillment_status", Varchar),
            ("currencyCode", "currency", Varchar),
            ("presentmentCurrencyCode", "presentment_currency", Varchar),
            ("totalPriceSet.shopMoney.amount", "total_price", Decimal),
            (
                "subtotalPriceSet.shopMoney.amount",
                "subtotal_price",
                Decimal,
            ),
            (
                "totalDiscountsSet.shopMoney.amount",
                "total_discounts",
                Decimal,
            ),
            ("totalTaxSet.shopMoney.amount", "total_tax", Decimal),
            (
                "totalShippingPriceSet.shopMoney.amount",
                "total_shipping_price",
                Decimal,
            ),
            (
                "totalRefundedSet.shopMoney.amount",
                "total_refunded",
                Decimal,
            ),
            (
                "currentTotalPriceSet.shopMoney.amount",
                "current_total_price",
                Decimal,
            ),
            (
                "currentSubtotalPriceSet.shopMoney.amount",
                "current_subtotal_price",
                Decimal,
            ),
            (
                "currentTotalDiscountsSet.shopMoney.amount",
                "current_total_discounts",
                Decimal,
            ),
            (
                "currentTotalTaxSet.shopMoney.amount",
                "current_total_tax",
                Decimal,
            ),
            ("sourceName", "source_name", Varchar),
            ("note", "note", Varchar),
            ("tags", "tags", Json),
            ("test", "test", Boolean),
            ("confirmed", "confirmed", Boolean),
        ],
    )
    .alias("order_number", "number")
    .pii(&["email", "note"])
    .deletes("Keep cancellations with cancelled_at. Missing orders have no deletion signal.")
}

fn order_line() -> EntityBlueprint {
    typed(
        "order_line",
        "One line in an order",
        &["order_id", "id"],
        &[
            ("id", "id", Varchar),
            ("product.legacyResourceId", "product_id", Bigint),
            ("variant.legacyResourceId", "variant_id", Bigint),
            ("sku", "sku", Varchar),
            ("title", "title", Varchar),
            ("variantTitle", "variant_title", Varchar),
            ("vendor", "vendor", Varchar),
            ("name", "name", Varchar),
            ("quantity", "quantity", Bigint),
            ("originalUnitPriceSet.shopMoney.amount", "price", Decimal),
            (
                "totalDiscountSet.shopMoney.amount",
                "total_discount",
                Decimal,
            ),
            ("discountAllocations", "discount_allocations", Json),
            ("taxLines", "tax_lines", Json),
            ("taxable", "taxable", Boolean),
            ("requiresShipping", "requires_shipping", Boolean),
            ("isGiftCard", "gift_card", Boolean),
            ("unfulfilledQuantity", "fulfillable_quantity", Bigint),
            ("fulfillmentStatus", "fulfillment_status", Varchar),
        ],
    )
    .types(&[("order_id", Bigint)])
}

fn money(amount: &str) -> Value {
    json!({"shopMoney":{"amount":amount}})
}

fn order_fixture() -> Value {
    json!({
        "legacyResourceId":"101","customer":{"legacyResourceId":"201"},"name":"#1001","number":1001,
        "email":null,"createdAt":CREATED,"updatedAt":UPDATED,"processedAt":CREATED,
        "closedAt":null,"cancelledAt":null,"cancelReason":null,
        "displayFinancialStatus":"PARTIALLY_REFUNDED","displayFulfillmentStatus":"FULFILLED",
        "currencyCode":"USD","presentmentCurrencyCode":"USD",
        "totalPriceSet":money("110.25"),"subtotalPriceSet":money("100.25"),
        "totalDiscountsSet":money("10.125"),"totalTaxSet":money("5.00"),
        "totalShippingPriceSet":money("5.00"),"totalRefundedSet":money("20.00"),
        "currentTotalPriceSet":money("90.25"),"currentSubtotalPriceSet":money("80.25"),
        "currentTotalDiscountsSet":money("10.125"),"currentTotalTaxSet":money("5.00"),
        "sourceName":"web","note":null,"tags":["sample"],"test":false,"confirmed":true
    })
}

fn line_fixture() -> Value {
    json!({
        "id":"gid://shopify/LineItem/102","product":{"legacyResourceId":"301"},
        "variant":{"legacyResourceId":"302"},"sku":"A","title":"Sample","variantTitle":"Small",
        "vendor":"Demo","name":"Sample - Small","quantity":5,"originalUnitPriceSet":money("22.075"),
        "totalDiscountSet":money("10.125"),"taxable":true,"requiresShipping":true,
        "discountAllocations":[{"discountApplication":{"index":0},
            "allocatedAmountSet":{"shopMoney":{"amount":"10.125","currencyCode":"USD"}}}],
        "taxLines":[{"title":"Sales tax","rate":0.05,"priceSet":money("5.00")}],
        "isGiftCard":false,"unfulfilledQuantity":0,"fulfillmentStatus":"fulfilled"
    })
}

fn orders() -> StreamBlueprint {
    // The parent fan-out reads the raw id. Bulk exports instead need the original GID for __parentId.
    let fields = format!(
        "id: legacyResourceId {ORDER_FIELDS}
         shippingLines(first: 5) {{ pageInfo {{ hasNextPage }} nodes {{
           id title code source originalPriceSet {{ shopMoney {{ amount }} }}
           discountedPriceSet {{ shopMoney {{ amount }} }}
           taxLines {{ title rate priceSet {{ shopMoney {{ amount }} }} }}
         }} }}
         discountCodes
         transactions {{ id parentTransaction {{ id }} kind status gateway
           amountSet {{ shopMoney {{ amount currencyCode }} }} createdAt processedAt test errorCode }}
         fulfillments {{ id status displayStatus createdAt updatedAt location {{ legacyResourceId }}
           trackingInfo {{ company number url }} }}"
    );
    let mut node = order_fixture();
    node["id"] = node["legacyResourceId"].clone();
    node["shippingLines"] = json!({"pageInfo":{"hasNextPage":false},"nodes":[{
        "id":"gid://shopify/ShippingLine/103","title":"Standard","code":"STD","source":"shopify",
        "taxLines":[],"originalPriceSet":money("5.00"),"discountedPriceSet":money("5.00")
    }]});
    node["discountCodes"] = json!(["SAVE"]);
    node["transactions"] = json!([{
        "id":"gid://shopify/OrderTransaction/104","parentTransaction":null,
        "kind":"SALE","status":"SUCCESS","gateway":"manual",
        "amountSet":{"shopMoney":{"amount":"110.25","currencyCode":"USD"}},
        "createdAt":CREATED,"processedAt":CREATED,"test":false,"errorCode":null
    }]);
    node["fulfillments"] = json!([{
        "id":"gid://shopify/Fulfillment/105","status":"SUCCESS","displayStatus":"DELIVERED",
        "createdAt":CREATED,"updatedAt":UPDATED,"location":{"legacyResourceId":"401"},
        "trackingInfo":[{"company":"Demo","number":"SAMPLE-1","url":null}]
    }]);

    connection(
        "orders",
        "orders",
        10,
        &fields,
        order().fk("customer_id", "customers.id"),
        node,
    )
    .child(
        "shippingLines.nodes",
        "order_id",
        typed(
            "order_shipping_line",
            "One shipping line per order",
            &["order_id", "id"],
            &[
                ("id", "id", Varchar),
                ("title", "title", Varchar),
                ("code", "code", Varchar),
                ("source", "source", Varchar),
                ("originalPriceSet.shopMoney.amount", "price", Decimal),
                ("taxLines", "tax_lines", Json),
                (
                    "discountedPriceSet.shopMoney.amount",
                    "discounted_price",
                    Decimal,
                ),
            ],
        )
        .types(&[("order_id", Bigint)])
        .table("order_shipping_lines")
        .deletes(REPLACE_CHILDREN),
    )
    .child(
        "discountCodes",
        "order_id",
        typed(
            "order_discount_code",
            "One discount code position per order",
            &["order_id", "_archway_array_index"],
            &[("value", "code", Varchar)],
        )
        .types(&[("order_id", Bigint)])
        .table("order_discount_codes")
        .deletes(REPLACE_CHILDREN)
        .alias("_archway_array_index", "index"),
    )
    .child(
        "transactions",
        "order_id",
        typed(
            "transaction",
            "One payment transaction per order",
            &["order_id", "id"],
            &[
                ("id", "id", Varchar),
                ("parentTransaction.id", "parent_id", Varchar),
                ("kind", "kind", Varchar),
                ("status", "status", Varchar),
                ("gateway", "gateway", Varchar),
                ("amountSet.shopMoney.amount", "amount", Decimal),
                ("amountSet.shopMoney.currencyCode", "currency", Varchar),
                ("createdAt", "created_at", Timestamptz),
                ("processedAt", "processed_at", Timestamptz),
                ("test", "test", Boolean),
                ("errorCode", "error_code", Varchar),
            ],
        )
        .types(&[("order_id", Bigint)])
        .table("transactions")
        .deletes(REPLACE_CHILDREN),
    )
    .child(
        "fulfillments",
        "order_id",
        typed(
            "fulfillment",
            "One shipment per order",
            &["order_id", "id"],
            &[
                ("id", "id", Varchar),
                ("status", "status", Varchar),
                ("displayStatus", "display_status", Varchar),
                ("createdAt", "created_at", Timestamptz),
                ("updatedAt", "updated_at", Timestamptz),
                ("location.legacyResourceId", "location_id", Bigint),
                ("trackingInfo.0.company", "tracking_company", Varchar),
                ("trackingInfo.0.number", "tracking_number", Varchar),
                ("trackingInfo.0.url", "tracking_url", Varchar),
            ],
        )
        .types(&[("order_id", Bigint)])
        .table("fulfillments")
        .deletes(REPLACE_CHILDREN)
        .fk("location_id", "locations.id")
        .pii(&["tracking_number", "tracking_url"]),
    )
}

fn order_line_items() -> StreamBlueprint {
    let query = format!(
        "query OrderLineItems($order_id: ID!, $after: String) {{
            order(id: $order_id) {{
                lineItems(first: 50, after: $after) {{
                    nodes {{ {LINE_FIELDS} }}
                    pageInfo {{ hasNextPage endCursor }}
                }}
            }}
        }}"
    );
    let mut source = stream(
        "order_line_items",
        PATH,
        "data.order.lineItems.nodes",
        order_line()
            .fk("order_id", "orders.id")
            .fk("product_id", "products.id")
            .fk("variant_id", "product_variants.id"),
        json!({"data":{"order":{"lineItems":{
            "nodes":[line_fixture()],"pageInfo":{"hasNextPage":false,"endCursor":"end"}
        }}}}),
    )
    .parent(parent_id("orders", "order_id"))
    .post(json!({"query":query,"variables":{
        "order_id":"gid://shopify/Order/{{order_id}}","after":"{{after}}"
    }}))
    .pagination(body_cursor(
        "data.order.lineItems.pageInfo.endCursor",
        "after",
    ));
    source.spec.max_pages = 10_000;
    source
}

fn refunds() -> StreamBlueprint {
    let query = "query OrderRefunds($order_id: ID!) {
        order(id: $order_id) { refunds {
          id createdAt processedAt note totalRefundedSet { shopMoney { amount } }
          refundLineItems(first: 100) { pageInfo { hasNextPage } nodes {
            id lineItem { id } quantity restockType
            subtotalSet { shopMoney { amount } } totalTaxSet { shopMoney { amount } }
          } }
          orderAdjustments(first: 50) { pageInfo { hasNextPage } nodes {
            id amountSet { shopMoney { amount } } taxAmountSet { shopMoney { amount } } reason
          } }
        } }
    }";
    let fixture = json!({"data":{"order":{"refunds":[{
        "id":"gid://shopify/Refund/501","createdAt":UPDATED,"processedAt":UPDATED,"note":null,"totalRefundedSet":money("20"),
        "refundLineItems":{"pageInfo":{"hasNextPage":false},"nodes":[{
            "id":"gid://shopify/RefundLineItem/502","lineItem":{"id":"gid://shopify/LineItem/102"},
            "quantity":1,"restockType":"RETURN","subtotalSet":money("20.05"),"totalTaxSet":money("0")
        }]},
        "orderAdjustments":{"pageInfo":{"hasNextPage":false},"nodes":[{
            "id":"gid://shopify/OrderAdjustment/503","reason":"REFUND_DISCREPANCY",
            "amountSet":money("0.05"),"taxAmountSet":money("0")
        }]}
    }]}}});
    let mut source = stream(
        "refunds",
        PATH,
        "data.order.refunds",
        typed(
            "refund",
            "One refund issued on an order",
            &["order_id", "id"],
            &[
                ("id", "id", Varchar),
                ("createdAt", "created_at", Timestamptz),
                ("processedAt", "processed_at", Timestamptz),
                ("note", "note", Varchar),
                (
                    "totalRefundedSet.shopMoney.amount",
                    "total_refunded",
                    Decimal,
                ),
            ],
        )
        .types(&[("order_id", Bigint)])
        .fk("order_id", "orders.id")
        .pii(&["note"]),
        fixture,
    )
    .parent(parent_id("orders", "order_id"))
    .post(json!({"query":query,"variables":{"order_id":"gid://shopify/Order/{{order_id}}"}}))
    .child(
        "refundLineItems.nodes",
        "refund_id",
        typed(
            "order_line_refund",
            "One refunded line per refund",
            &["refund_id", "id"],
            &[
                ("id", "id", Varchar),
                ("lineItem.id", "order_line_id", Varchar),
                ("quantity", "quantity", Bigint),
                ("restockType", "restock_type", Varchar),
                ("subtotalSet.shopMoney.amount", "subtotal", Decimal),
                ("totalTaxSet.shopMoney.amount", "total_tax", Decimal),
            ],
        )
        .types(&[("refund_id", Varchar)])
        .table("order_line_refunds")
        .deletes(REPLACE_CHILDREN)
        .fk("order_line_id", "order_line_items.id"),
    )
    .child(
        "orderAdjustments.nodes",
        "refund_id",
        typed(
            "order_adjustment",
            "One adjustment per refund",
            &["refund_id", "id"],
            &[
                ("id", "id", Varchar),
                ("amountSet.shopMoney.amount", "amount", Decimal),
                ("taxAmountSet.shopMoney.amount", "tax_amount", Decimal),
                ("reason", "reason", Varchar),
            ],
        )
        .types(&[("refund_id", Varchar)])
        .table("order_adjustments")
        .deletes(REPLACE_CHILDREN),
    );
    source.spec.max_pages = 10_000;
    source
}

fn customers() -> StreamBlueprint {
    connection(
        "customers",
        "customers",
        100,
        "legacyResourceId defaultEmailAddress { emailAddress } firstName lastName
         defaultPhoneNumber { phoneNumber } state numberOfOrders amountSpent { amount currencyCode }
         verifiedEmail taxExempt emailMarketingConsent { marketingState } tags createdAt updatedAt",
        typed(
            "customer",
            "One customer in the shop",
            &["id"],
            &[
                ("legacyResourceId", "id", Bigint),
                ("defaultEmailAddress.emailAddress", "email", Varchar),
                ("firstName", "first_name", Varchar),
                ("lastName", "last_name", Varchar),
                ("defaultPhoneNumber.phoneNumber", "phone", Varchar),
                ("state", "state", Varchar),
                ("numberOfOrders", "orders_count", Bigint),
                ("amountSpent.amount", "total_spent", Decimal),
                ("amountSpent.currencyCode", "currency", Varchar),
                ("verifiedEmail", "verified_email", Boolean),
                ("taxExempt", "tax_exempt", Boolean),
                (
                    "emailMarketingConsent.marketingState",
                    "email_marketing_state",
                    Varchar,
                ),
                ("tags", "tags", Json),
                ("createdAt", "created_at", Timestamptz),
                ("updatedAt", "updated_at", Timestamptz),
            ],
        )
        .alias("email_marketing_state", "email_marketing_consent_state")
        .pii(&["email", "first_name", "last_name", "phone"])
        .deletes("Keep absent customers. Process customer erasure requests separately."),
        json!({
            "legacyResourceId":"201","defaultEmailAddress":null,"firstName":null,"lastName":null,
            "defaultPhoneNumber":null,"state":"ENABLED","numberOfOrders":"1",
            "amountSpent":{"amount":"90.25","currencyCode":"USD"},"verifiedEmail":false,
            "taxExempt":false,"emailMarketingConsent":{"marketingState":"NOT_SUBSCRIBED"},
            "tags":["sample"],"createdAt":CREATED,"updatedAt":UPDATED
        }),
    )
}

fn products() -> StreamBlueprint {
    let fields = "legacyResourceId title handle vendor productType status tags createdAt updatedAt publishedAt
         variants(first: 25) { pageInfo { hasNextPage } nodes {
           legacyResourceId inventoryItem { legacyResourceId } title sku barcode price compareAtPrice
           inventoryQuantity position taxable createdAt updatedAt
         } }";
    connection(
        "products",
        "products",
        15,
        fields,
        typed(
            "product",
            "One product in the shop",
            &["id"],
            &[
                ("legacyResourceId", "id", Bigint),
                ("title", "title", Varchar),
                ("handle", "handle", Varchar),
                ("vendor", "vendor", Varchar),
                ("productType", "product_type", Varchar),
                ("status", "status", Varchar),
                ("tags", "tags", Json),
                ("createdAt", "created_at", Timestamptz),
                ("updatedAt", "updated_at", Timestamptz),
                ("publishedAt", "published_at", Timestamptz),
            ],
        )
        .deletes("Preserve archived products by status. Missing products remain stored."),
        json!({
            "legacyResourceId":"301","title":"Sample","handle":"sample","vendor":"Demo",
            "productType":"Example","status":"ACTIVE","tags":["sample"],
            "createdAt":CREATED,"updatedAt":UPDATED,"publishedAt":CREATED,
            "variants":{"pageInfo":{"hasNextPage":false},"nodes":[{
                "legacyResourceId":"302","inventoryItem":{"legacyResourceId":"303"},
                "title":"Small","sku":"A","barcode":"00000001","price":"22.075",
                "compareAtPrice":"25.00","inventoryQuantity":10,"position":1,
                "taxable":true,"createdAt":CREATED,"updatedAt":UPDATED
            }]}
        }),
    )
    .child(
        "variants.nodes",
        "product_id",
        typed(
            "product_variant",
            "One variant per product",
            &["product_id", "id"],
            &[
                ("legacyResourceId", "id", Bigint),
                (
                    "inventoryItem.legacyResourceId",
                    "inventory_item_id",
                    Bigint,
                ),
                ("title", "title", Varchar),
                ("sku", "sku", Varchar),
                ("barcode", "barcode", Varchar),
                ("price", "price", Decimal),
                ("compareAtPrice", "compare_at_price", Decimal),
                ("inventoryQuantity", "inventory_quantity", Bigint),
                ("position", "position", Bigint),
                ("taxable", "taxable", Boolean),
                ("createdAt", "created_at", Timestamptz),
                ("updatedAt", "updated_at", Timestamptz),
            ],
        )
        .types(&[("product_id", Bigint)])
        .table("product_variants")
        .fk("inventory_item_id", "inventory_items.id")
        .deletes("Replace variants only on a complete product refresh."),
    )
}

fn locations() -> StreamBlueprint {
    connection(
        "locations",
        "locations",
        50,
        "legacyResourceId name isActive address { countryCode city province }",
        typed(
            "location",
            "One inventory location in the shop",
            &["id"],
            &[
                ("legacyResourceId", "id", Bigint),
                ("name", "name", Varchar),
                ("isActive", "is_active", Boolean),
                ("address.countryCode", "country_code", Varchar),
                ("address.city", "city", Varchar),
                ("address.province", "province", Varchar),
            ],
        )
        .alias("is_active", "active"),
        json!({"legacyResourceId":"401","name":"Warehouse","isActive":true,
               "address":{"countryCode":"US","city":"Sample","province":"Example"}}),
    )
}

fn inventory_items() -> StreamBlueprint {
    let fields = r#"legacyResourceId sku unitCost { amount currencyCode } tracked requiresShipping createdAt updatedAt
           inventoryLevels(first: 8) { pageInfo { hasNextPage } nodes {
             id location { legacyResourceId } updatedAt
             quantities(names: ["available", "on_hand", "committed", "incoming", "reserved",
                                "damaged", "safety_stock", "quality_control"]) { id name quantity updatedAt }
           } }"#;
    connection(
        "inventory_items",
        "inventoryItems",
        10,
        fields,
        typed(
            "inventory_item",
            "One inventory item in the shop",
            &["id"],
            &[
                ("legacyResourceId", "id", Bigint),
                ("sku", "sku", Varchar),
                ("unitCost.amount", "cost", Decimal),
                ("unitCost.currencyCode", "currency", Varchar),
                ("tracked", "tracked", Boolean),
                ("requiresShipping", "requires_shipping", Boolean),
                ("createdAt", "created_at", Timestamptz),
                ("updatedAt", "updated_at", Timestamptz),
            ],
        )
        .alias("cost", "unit_cost_amount")
        .alias("currency", "unit_cost_currency_code"),
        json!({
            "legacyResourceId":"303","sku":"A","unitCost":{"amount":"12.34","currencyCode":"USD"},
            "tracked":true,"requiresShipping":true,"createdAt":CREATED,"updatedAt":UPDATED,
            "inventoryLevels":{"pageInfo":{"hasNextPage":false},"nodes":[{
                "id":"gid://shopify/InventoryLevel/402?inventory_item_id=303",
                "location":{"legacyResourceId":"401"},"updatedAt":UPDATED,
                "quantities":[
                    {"id":"gid://shopify/InventoryQuantity/411","name":"available","quantity":10,"updatedAt":UPDATED},
                    {"id":"gid://shopify/InventoryQuantity/412","name":"on_hand","quantity":12,"updatedAt":UPDATED},
                    {"id":"gid://shopify/InventoryQuantity/413","name":"committed","quantity":2,"updatedAt":UPDATED}
                ]
            }]}
        }),
    )
    .child(
        "inventoryLevels.nodes",
        "inventory_item_id",
        typed(
            "inventory_level",
            "One inventory level per item and location",
            &["inventory_item_id", "id"],
            &[
                ("id", "id", Varchar),
                ("location.legacyResourceId", "location_id", Bigint),
                ("updatedAt", "updated_at", Timestamptz),
                ("quantities", "quantities", Json),
            ],
        )
        .types(&[("inventory_item_id", Bigint)])
        .table("inventory_levels")
        .deletes(REPLACE_CHILDREN)
        .fk("location_id", "locations.id"),
    )
}

fn collections() -> StreamBlueprint {
    connection(
        "collections",
        "collections",
        100,
        "legacyResourceId handle title updatedAt",
        typed(
            "collection",
            "One product collection in the shop",
            &["id"],
            &[
                ("legacyResourceId", "id", Bigint),
                ("handle", "handle", Varchar),
                ("title", "title", Varchar),
                ("updatedAt", "updated_at", Timestamptz),
            ],
        ),
        json!({"legacyResourceId":"601","handle":"samples","title":"Samples","updatedAt":UPDATED}),
    )
}

fn abandoned_checkouts() -> StreamBlueprint {
    let fields = "id customer { legacyResourceId } createdAt updatedAt completedAt
         totalPriceSet { shopMoney { amount currencyCode } } subtotalPriceSet { shopMoney { amount } }
         totalDiscountSet { shopMoney { amount } } totalTaxSet { shopMoney { amount } }";
    connection(
        "abandoned_checkouts",
        "abandonedCheckouts",
        50,
        fields,
        typed(
            "abandoned_checkout",
            "One abandoned checkout in the shop",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("customer.legacyResourceId", "customer_id", Bigint),
                ("createdAt", "created_at", Timestamptz),
                ("updatedAt", "updated_at", Timestamptz),
                ("completedAt", "completed_at", Timestamptz),
                ("totalPriceSet.shopMoney.amount", "total_price", Decimal),
                (
                    "subtotalPriceSet.shopMoney.amount",
                    "subtotal_price",
                    Decimal,
                ),
                (
                    "totalDiscountSet.shopMoney.amount",
                    "total_discounts",
                    Decimal,
                ),
                ("totalTaxSet.shopMoney.amount", "total_tax", Decimal),
                ("totalPriceSet.shopMoney.currencyCode", "currency", Varchar),
            ],
        )
        .fk("customer_id", "customers.id"),
        json!({"id":"gid://shopify/AbandonedCheckout/701","customer":{"legacyResourceId":"201"},
               "createdAt":CREATED,"updatedAt":UPDATED,"completedAt":null,
               "totalPriceSet":{"shopMoney":{"amount":"25","currencyCode":"USD"}},
               "subtotalPriceSet":money("24"),"totalDiscountSet":money("0"),"totalTaxSet":money("1")}),
    )
}

pub(super) fn shopify_bulk() -> ErdBlueprint {
    let auth = AuthSpec::OAuth2ClientCredentials {
        token_url: "https://{{var.shop_domain}}/admin/oauth/access_token".into(),
        client_id_env: "SHOPIFY_CLIENT_ID".into(),
        client_secret_env: "SHOPIFY_CLIENT_SECRET".into(),
        scope: None,
        token_header: Some(TOKEN_HEADER.into()),
        token_prefix: Some(String::new()),
        extra_headers: BTreeMap::new(),
        optional_extra_headers: BTreeMap::new(),
    };
    let export = format!(
        r#"{{ orders(query: "status:any") {{ edges {{ node {{
             id {ORDER_FIELDS}
             lineItems {{ edges {{ node {{ {LINE_FIELDS} }} }} }}
        }} }} }} }}"#
    );
    let mutation = format!(
        "mutation {{ bulkOperationRunQuery(query: {}) {{
            bulkOperation {{ id status }} userErrors {{ field message }}
        }} }}",
        json!(export)
    );
    let job = AsyncJobSpec {
        submit_path: PATH.into(),
        submit_method: HttpMethod::Post,
        submit_body: Some(json!({"query":mutation})),
        submit_errors_path: Some("data.bulkOperationRunQuery.userErrors".into()),
        job_id_path: "data.bulkOperationRunQuery.bulkOperation.id".into(),
        poll_path: PATH.into(),
        poll_method: HttpMethod::Post,
        poll_body: Some(json!({
            "query":"query PollBulk($id: ID!) { node(id: $id) { ... on BulkOperation { id status errorCode objectCount url } } }",
            "variables":{"id":"{{job_id}}"}
        })),
        status_path: "data.node.status".into(),
        done_values: vec!["COMPLETED".into()],
        failed_values: vec!["FAILED".into(), "CANCELED".into(), "EXPIRED".into()],
        download_url_path: Some("data.node.url".into()),
        download_path: None,
        allowed_download_hosts: vec!["storage.googleapis.com".into()],
        allow_empty_download: true,
        format: AsyncDownloadFormat::Ndjson,
        ndjson_parent_id_field: Some("__parentId".into()),
        poll_interval_ms: Some(1000),
        max_polls: Some(120),
        timeout_seconds: Some(3600),
    };

    let job_id = "gid://shopify/BulkOperation/1";
    let mut root = order_fixture();
    root["id"] = json!("gid://shopify/Order/101");
    let mut line = line_fixture();
    line["__parentId"] = root["id"].clone();
    let mut orders = stream("orders", PATH, "", order(), json!([root, line]))
        .job(
            job,
            // Studio uses page one for both the read-only probe and the job submission.
            json!({"data":{
                "orders":{"nodes":[{"id":"gid://shopify/Order/101"}]},
                "bulkOperationRunQuery":{
                    "bulkOperation":{"id":job_id,"status":"CREATED"},"userErrors":[]
                }
            }}),
            json!({"data":{"node":{
                "id":job_id,"status":"COMPLETED","errorCode":null,
                "objectCount":"2","url":"{{mock_download_url}}"
            }}}),
        )
        .child(
            "lineItems.nodes",
            "order_id",
            order_line()
                .table("order_line_items")
                .alias("_archway_array_index", "index")
                .deletes(
                    "Replace lines for each returned order. Reject incomplete line collections.",
                ),
        );
    orders.spec.child_tables[0].ndjson_id_prefix = Some("gid://shopify/LineItem/".into());
    pack("shopify_bulk", auth, vec![orders])
}

// dbt_shopify's REST models cast line IDs to numeric and compare lowercase enums.
// Keep the original GraphQL values in the canonical tables.
pub(super) fn dbt_query(view: &str, query: String, schema: &str) -> String {
    let replace = match view {
        "order_line" => "regexp_replace(id, '^gid://shopify/LineItem/', '') AS id",
        "order_line_refund" => "regexp_replace(order_line_id, '^gid://shopify/LineItem/', '') AS order_line_id, lower(restock_type) AS restock_type",
        "transaction" => "lower(kind) AS kind, lower(status) AS status",
        "fulfillment" | "product" => "lower(status) AS status",
        "order" => return format!(
            "SELECT * REPLACE (lower(financial_status) AS financial_status,
                lower(fulfillment_status) AS fulfillment_status),
                json_object('shop_money', json_object('amount', total_shipping_price, 'currency_code', currency)) AS total_shipping_price_set
             FROM ({query})"
        ),
        "order_adjustment" => return format!(
            r#"SELECT a.*, r.order_id, 'refund_discrepancy' AS kind
               FROM ({query}) a JOIN {schema}."refund" r ON r.id = a.refund_id"#
        ),
        _ => return query,
    };
    format!("SELECT * REPLACE ({replace}) FROM ({query})")
}

// The REST package reads these arrays as relations, including order-wide discounts
// allocated to individual lines. Expanding them in views keeps one row per line.
pub(super) fn dbt_arrays(
    view: &str,
    parent: &str,
    disposition: WriteDisposition,
) -> Vec<(&'static str, String)> {
    let metadata = if disposition == WriteDisposition::Scd2 {
        "p._fivetran_synced, p._fivetran_start, p._fivetran_end, p._fivetran_active"
    } else {
        "p._fivetran_synced"
    };
    let expand = |column: &str, fields: &str| {
        format!(
            r#"SELECT {metadata}, j.key::BIGINT AS "index", {fields}
           FROM {parent} p, LATERAL json_each(p.{column}) j"#
        )
    };
    let taxes = |fk: &str| {
        expand(
            "tax_lines",
            &format!(
                "p.id AS {fk}, j.value->>'title' AS title, (j.value->>'rate')::DOUBLE AS rate,
         (j.value->>'$.priceSet.shopMoney.amount')::DECIMAL(18,4) AS price"
            ),
        )
    };
    match view {
        "order_line" => vec![
            ("discount_allocation", expand("discount_allocations",
                "p.id AS order_line_id,
                 (j.value->>'$.discountApplication.index')::BIGINT AS discount_application_index,
                 (j.value->>'$.allocatedAmountSet.shopMoney.amount')::DECIMAL(18,4) AS amount,
                 j.value->>'$.allocatedAmountSet.shopMoney.currencyCode' AS amount_set_shop_money_currency_code")),
            ("tax_line", taxes("order_line_id")),
        ],
        "order_shipping_line" => vec![("order_shipping_tax_line", taxes("order_shipping_line_id"))],
        "inventory_level" => vec![("inventory_quantity", expand("quantities",
            "p.inventory_item_id, p.id AS inventory_level_id, j.value->>'id' AS id,
             j.value->>'name' AS name, (j.value->>'quantity')::BIGINT AS quantity,
             (j.value->>'updatedAt')::TIMESTAMPTZ AS updated_at"))],
        "customer" | "order" | "product" => {
            let tag = match view {
                "customer" => "customer_tag",
                "order" => "order_tag",
                _ => "product_tag",
            };
            vec![(tag, expand("tags", &format!("p.id AS {view}_id, j.value->>'$' AS value")))]
        }
        _ => vec![],
    }
}
