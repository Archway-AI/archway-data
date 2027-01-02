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
                "Preserve the GraphQL ID in source tables. Expose the numeric portion as text in order_line and order_line_refund views.",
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
        path: "/admin/oauth/access_scopes.json".into(),
        method: HttpMethod::Get,
        records_path: "access_scopes".into(),
        ..Default::default()
    });
    // Shopify 2026-10 gates abandonedCheckouts on read_orders (plus the
    // manage_abandoned_checkouts admin permission). There is no read_checkouts scope.
    let mut scopes = vec!["read_orders", "read_all_orders"];
    if provider == "shopify" {
        scopes.extend([
            "read_customers",
            "read_products",
            "read_inventory",
            "read_locations",
        ]);
    }
    blueprint.probe_fixture = Some(json!({"access_scopes":scopes.into_iter()
        .map(|handle| json!({"handle":handle})).collect::<Vec<_>>() }));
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
            order_shipping_lines(),
            order_sales_agreements(),
            refunds(),
            order_line_refunds(),
            order_adjustments(),
            refund_shipping_lines(),
            customers(),
            products(),
            product_variants(),
            locations(),
            inventory_items(),
            inventory_levels(),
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
    sourceName note tags test taxesIncluded confirmed";

const LINE_FIELDS: &str = "
    id product { legacyResourceId } variant { legacyResourceId } sku title variantTitle vendor name
    quantity currentQuantity
    originalUnitPriceSet { shopMoney { amount } } totalDiscountSet { shopMoney { amount } }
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
            ("taxesIncluded", "taxes_included", Boolean),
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
            ("currentQuantity", "current_quantity", Bigint),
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
        "sourceName":"web","note":null,"tags":["sample"],"test":false,"taxesIncluded":false,"confirmed":true
    })
}

fn line_fixture() -> Value {
    json!({
        "id":"gid://shopify/LineItem/102","product":{"legacyResourceId":"301"},
        "variant":{"legacyResourceId":"302"},"sku":"A","title":"Sample","variantTitle":"Small",
        "vendor":"Demo","name":"Sample - Small","quantity":5,"currentQuantity":4,
        "originalUnitPriceSet":money("22.075"),
        "totalDiscountSet":money("10.125"),"taxable":true,"requiresShipping":true,
        "discountAllocations":[{"discountApplication":{"index":0},
            "allocatedAmountSet":{"shopMoney":{"amount":"10.125","currencyCode":"USD"}}}],
        "taxLines":[{"title":"Sales tax","rate":0.05,"priceSet":money("5.00")}],
        "isGiftCard":false,"unfulfilledQuantity":0,"fulfillmentStatus":"fulfilled"
    })
}

const TRANSACTION_FIELDS: &str = "id parentTransaction { id } kind status gateway
           amountSet { shopMoney { amount currencyCode } } createdAt processedAt test errorCode";

fn transaction_fixture() -> Value {
    json!([{
        "id":"gid://shopify/OrderTransaction/104","parentTransaction":null,
        "kind":"SALE","status":"SUCCESS","gateway":"manual",
        "amountSet":{"shopMoney":{"amount":"110.25","currencyCode":"USD"}},
        "createdAt":CREATED,"processedAt":CREATED,"test":false,"errorCode":null
    }])
}

fn transaction() -> EntityBlueprint {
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
    .deletes(REPLACE_CHILDREN)
}

const SHIPPING_FIELDS: &str = "id title code source originalPriceSet { shopMoney { amount } }
         discountedPriceSet { shopMoney { amount } }
         taxLines { title rate priceSet { shopMoney { amount } } }";

fn shipping_line() -> EntityBlueprint {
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
    .deletes(REPLACE_CHILDREN)
}

fn shipping_fixture() -> Value {
    json!({
        "id":"gid://shopify/ShippingLine/103","title":"Standard","code":"STD","source":"shopify",
        "taxLines":[],"originalPriceSet":money("5.00"),"discountedPriceSet":money("5.00")
    })
}

const REFUND_FIELDS: &str =
    "id createdAt processedAt note totalRefundedSet { shopMoney { amount } }";

fn refund() -> EntityBlueprint {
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
}

fn refund_fixture() -> Value {
    json!({"id":"gid://shopify/Refund/501","createdAt":UPDATED,"processedAt":UPDATED,
        "note":null,"totalRefundedSet":money("20")})
}

const ORDER_LINE_REFUND_FIELDS: &str = "id lineItem { id } quantity restockType
         subtotalSet { shopMoney { amount } } totalTaxSet { shopMoney { amount } }";

fn order_line_refund() -> EntityBlueprint {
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
    .fk("order_line_id", "order_line_items.id")
    .deletes(REPLACE_CHILDREN)
}

const ORDER_ADJUSTMENT_FIELDS: &str =
    "id amountSet { shopMoney { amount } } taxAmountSet { shopMoney { amount } } reason";

fn order_adjustment() -> EntityBlueprint {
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
    .deletes(REPLACE_CHILDREN)
}

const REFUND_SHIPPING_LINE_FIELDS: &str =
    "id createdAt shippingLine { id } subtotalAmountSet { shopMoney { amount } }
         taxAmountSet { shopMoney { amount } }";

fn refund_shipping_line() -> EntityBlueprint {
    typed(
        "refund_shipping_line",
        "One refunded shipping line per refund",
        &["refund_id", "id"],
        &[
            ("id", "id", Varchar),
            ("shippingLine.id", "shipping_line_id", Varchar),
            ("createdAt", "created_at", Timestamptz),
            ("subtotalAmountSet.shopMoney.amount", "subtotal", Decimal),
            ("taxAmountSet.shopMoney.amount", "total_tax", Decimal),
        ],
    )
    .types(&[("refund_id", Varchar)])
    .fk("shipping_line_id", "order_shipping_lines.id")
    .deletes(REPLACE_CHILDREN)
}

fn orders() -> StreamBlueprint {
    // The parent fan-out reads the raw id. Bulk exports instead need the original GID for __parentId.
    let fields = format!(
        "id: legacyResourceId {ORDER_FIELDS}
         discountCodes
         transactions {{ {TRANSACTION_FIELDS} }}
         fulfillments {{ id status displayStatus createdAt updatedAt location {{ legacyResourceId }}
           trackingInfo {{ company number url }} }}"
    );
    let mut node = order_fixture();
    node["id"] = node["legacyResourceId"].clone();
    node["discountCodes"] = json!(["SAVE"]);
    node["transactions"] = transaction_fixture();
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
    .child("transactions", "order_id", transaction())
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

enum Parent {
    Order,
    Product,
    InventoryItem,
    Refund,
}

fn child_connection(
    name: &str,
    parent: Parent,
    collection: &str,
    first: u32,
    fields: &str,
    table: EntityBlueprint,
    node: Value,
) -> StreamBlueprint {
    let (stream_name, root, fk, gid) = match parent {
        Parent::Order => (
            "orders",
            "order",
            "order_id",
            "gid://shopify/Order/{{order_id}}",
        ),
        Parent::Product => (
            "products",
            "product",
            "product_id",
            "gid://shopify/Product/{{product_id}}",
        ),
        Parent::InventoryItem => (
            "inventory_items",
            "inventoryItem",
            "inventory_item_id",
            "gid://shopify/InventoryItem/{{inventory_item_id}}",
        ),
        Parent::Refund => ("refunds", "refund", "refund_id", "{{refund_id}}"),
    };
    let query = format!(
        "query {collection}(${fk}: ID!, $after: String) {{
            {root}(id: ${fk}) {{
                {collection}(first: {first}, after: $after) {{
                    nodes {{ {fields} }}
                    pageInfo {{ hasNextPage endCursor }}
                }}
            }}
        }}"
    );
    let path = format!("data.{root}.{collection}");
    let mut source = stream(
        name,
        PATH,
        &format!("{path}.nodes"),
        table.fk(fk, &format!("{stream_name}.id")),
        json!({"data":{(root):{(collection):{
            "nodes":[node],"pageInfo":{"hasNextPage":false,"endCursor":"end"}
        }}}}),
    )
    .parent(parent_id(stream_name, fk))
    .post(json!({"query":query,"variables":{(fk):gid,"after":"{{after}}"}}))
    .pagination(body_cursor(&format!("{path}.pageInfo.endCursor"), "after"));
    source.spec.max_pages = 10_000;
    source
}

// Shopify removes variants, stock locations and edited order lines without a tombstone.
fn replace_by_parent(mut source: StreamBlueprint) -> StreamBlueprint {
    source.spec.replace_by_parent = true;
    source
}

fn order_line_items() -> StreamBlueprint {
    replace_by_parent(child_connection(
        "order_line_items",
        Parent::Order,
        "lineItems",
        50,
        LINE_FIELDS,
        order_line()
            .fk("product_id", "products.id")
            .fk("variant_id", "product_variants.id")
            .deletes(REPLACE_CHILDREN),
        line_fixture(),
    ))
}

fn order_shipping_lines() -> StreamBlueprint {
    replace_by_parent(child_connection(
        "order_shipping_lines",
        Parent::Order,
        "shippingLines",
        50,
        SHIPPING_FIELDS,
        shipping_line(),
        shipping_fixture(),
    ))
}

// One agreement per page keeps the inline sales list under the 900-point budget.
// The executor follows remaining sales by agreement GID before loading the row.
const IMMUTABLE_AGREEMENTS: &str = "Shopify never edits or deletes sales agreements or their sales. Later changes add new agreements.";
const SALES_PER_AGREEMENT: u32 = 89;
const SALE_FIELDS: &str = "id actionType lineType quantity
    totalAmount { shopMoney { amount currencyCode } }
    totalDiscountAmountBeforeTaxes { shopMoney { amount } }
    totalDiscountAmountAfterTaxes { shopMoney { amount } }
    totalTaxAmount { shopMoney { amount } }
    ... on ProductSale { lineItem { id } }";

pub(crate) fn agreement_sales_query() -> String {
    format!(
        "query AgreementSales($agreement_id: ID!, $cursor: String!) {{
            node(id: $agreement_id) {{ ... on SalesAgreement {{
                id sales(first: {SALES_PER_AGREEMENT}, after: $cursor) {{
                    nodes {{ {SALE_FIELDS} }} pageInfo {{ hasNextPage endCursor }}
                }}
            }} }}
        }}"
    )
}

/// Shopify's immutable financial record. Each agreement keeps its original `happenedAt`,
/// so later order edits or tag changes never move a settled period. Shopify never edits
/// or deletes an agreement or its sales, so a merge on the agreement GID is complete.
/// (replace_by_parent cannot cascade into the nested `order_sales` child table.)
fn order_sales_agreements() -> StreamBlueprint {
    let fields = format!(
        "id happenedAt reason
         sales(first: {SALES_PER_AGREEMENT}) {{ nodes {{ {SALE_FIELDS} }} pageInfo {{ hasNextPage endCursor }} }}"
    );
    let sale = json!({
        "id":"gid://shopify/Sale/801","actionType":"ORDER","lineType":"PRODUCT","quantity":5,
        "totalAmount":{"shopMoney":{"amount":"105.25","currencyCode":"USD"}},
        "totalDiscountAmountBeforeTaxes":money("10.125"),
        "totalDiscountAmountAfterTaxes":money("10.125"),
        "totalTaxAmount":money("5.00"),
        "lineItem":{"id":"gid://shopify/LineItem/102"}
    });
    child_connection(
        "order_sales_agreements",
        Parent::Order,
        "agreements",
        1,
        &fields,
        typed(
            "order_sales_agreement",
            "One immutable sales agreement (order, edit, refund or return) per order",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("happenedAt", "happened_at", Timestamptz),
                ("reason", "reason", Varchar),
                ("sales.pageInfo.hasNextPage", "sales_has_next_page", Boolean),
            ],
        )
        .types(&[("order_id", Bigint)])
        .deletes(IMMUTABLE_AGREEMENTS),
        json!({"id":"gid://shopify/OrderAgreement/800","happenedAt":CREATED,"reason":"ORDER",
               "sales":{"nodes":[sale],"pageInfo":{"hasNextPage":false}}}),
    )
    .child(
        "sales.nodes",
        "agreement_id",
        typed(
            "order_sale",
            "One itemized sale record per sales agreement",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("actionType", "action_type", Varchar),
                ("lineType", "line_type", Varchar),
                ("quantity", "quantity", Bigint),
                ("lineItem.id", "line_item_id", Varchar),
                (
                    "totalAmount.shopMoney.currencyCode",
                    "currency_code",
                    Varchar,
                ),
                ("totalAmount.shopMoney.amount", "total_amount", Decimal),
                (
                    "totalDiscountAmountBeforeTaxes.shopMoney.amount",
                    "total_discount_before_taxes",
                    Decimal,
                ),
                (
                    "totalDiscountAmountAfterTaxes.shopMoney.amount",
                    "total_discount_after_taxes",
                    Decimal,
                ),
                (
                    "totalTaxAmount.shopMoney.amount",
                    "total_tax_amount",
                    Decimal,
                ),
            ],
        )
        .types(&[("agreement_id", Varchar)])
        .table("order_sales")
        .fk("line_item_id", "order_line_items.id")
        .deletes(IMMUTABLE_AGREEMENTS),
    )
}

fn refunds() -> StreamBlueprint {
    let query = format!(
        "query OrderRefunds($order_id: ID!) {{
        order(id: $order_id) {{ refunds {{ {REFUND_FIELDS}
            orderAdjustments(first: 100) {{
                nodes {{ reason amountSet {{ shopMoney {{ amount }} }} }}
                pageInfo {{ hasNextPage }}
            }}
        }} }}
    }}"
    );
    let mut row = refund_fixture();
    row["orderAdjustments"] = json!({
        "nodes":[{"reason":"REFUND_DISCREPANCY","amountSet":money("0")}],
        "pageInfo":{"hasNextPage":false}
    });
    let fixture = json!({"data":{"order":{"refunds":[row]}}});
    let mut source = stream(
        "refunds",
        PATH,
        "data.order.refunds",
        refund().fk("order_id", "orders.id").pii(&["note"]),
        fixture,
    )
    .parent(parent_id("orders", "order_id"))
    .post(json!({"query":query,"variables":{"order_id":"gid://shopify/Order/{{order_id}}"}}));
    source.spec.max_pages = 10_000;
    source
}

fn order_line_refunds() -> StreamBlueprint {
    replace_by_parent(child_connection(
        "order_line_refunds",
        Parent::Refund,
        "refundLineItems",
        100,
        ORDER_LINE_REFUND_FIELDS,
        order_line_refund(),
        json!({
            "id":"gid://shopify/RefundLineItem/502","lineItem":{"id":"gid://shopify/LineItem/102"},
            "quantity":1,"restockType":"RETURN","subtotalSet":money("20"),"totalTaxSet":money("0")
        }),
    ))
}

fn order_adjustments() -> StreamBlueprint {
    replace_by_parent(child_connection(
        "order_adjustments",
        Parent::Refund,
        "orderAdjustments",
        100,
        ORDER_ADJUSTMENT_FIELDS,
        order_adjustment(),
        json!({
            "id":"gid://shopify/OrderAdjustment/503","reason":"REFUND_DISCREPANCY",
            "amountSet":money("0"),"taxAmountSet":money("0")
        }),
    ))
}

fn refund_shipping_lines() -> StreamBlueprint {
    replace_by_parent(child_connection(
        "refund_shipping_lines",
        Parent::Refund,
        "refundShippingLines",
        100,
        REFUND_SHIPPING_LINE_FIELDS,
        refund_shipping_line(),
        json!({
            "id":"gid://shopify/RefundShippingLine/504","createdAt":UPDATED,
            "shippingLine":{"id":"gid://shopify/ShippingLine/103"},
            "subtotalAmountSet":money("0"),"taxAmountSet":money("0")
        }),
    ))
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
    let fields = "id: legacyResourceId legacyResourceId title handle vendor productType status tags createdAt updatedAt publishedAt";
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
            "id":"301","legacyResourceId":"301","title":"Sample","handle":"sample","vendor":"Demo",
            "productType":"Example","status":"ACTIVE","tags":["sample"],
            "createdAt":CREATED,"updatedAt":UPDATED,"publishedAt":CREATED
        }),
    )
}

fn product_variants() -> StreamBlueprint {
    replace_by_parent(child_connection(
        "product_variants",
        Parent::Product,
        "variants",
        100,
        "legacyResourceId inventoryItem { legacyResourceId } title sku barcode price compareAtPrice
         inventoryQuantity position taxable createdAt updatedAt",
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
        .fk("inventory_item_id", "inventory_items.id")
        .deletes(REPLACE_CHILDREN),
        json!({
            "legacyResourceId":"302","inventoryItem":{"legacyResourceId":"303"},
            "title":"Small","sku":"A","barcode":"00000001","price":"22.075",
            "compareAtPrice":"25.00","inventoryQuantity":10,"position":1,
            "taxable":true,"createdAt":CREATED,"updatedAt":UPDATED
        }),
    ))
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
    let fields = "id: legacyResourceId legacyResourceId sku unitCost { amount currencyCode } tracked requiresShipping createdAt updatedAt";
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
            "id":"303","legacyResourceId":"303","sku":"A","unitCost":{"amount":"12.34","currencyCode":"USD"},
            "tracked":true,"requiresShipping":true,"createdAt":CREATED,"updatedAt":UPDATED
        }),
    )
}

fn inventory_levels() -> StreamBlueprint {
    replace_by_parent(child_connection(
        "inventory_levels",
        Parent::InventoryItem,
        "inventoryLevels",
        50,
        r#"id location { legacyResourceId } updatedAt
           quantities(names: ["available", "on_hand", "committed", "incoming", "reserved",
                              "damaged", "safety_stock", "quality_control"]) { id name quantity updatedAt }"#,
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
        .fk("location_id", "locations.id")
        .deletes(REPLACE_CHILDREN),
        json!({
            "id":"gid://shopify/InventoryLevel/402?inventory_item_id=303",
            "location":{"legacyResourceId":"401"},"updatedAt":UPDATED,
            "quantities":[
                {"id":"gid://shopify/InventoryQuantity/411","name":"available","quantity":10,"updatedAt":UPDATED},
                {"id":"gid://shopify/InventoryQuantity/412","name":"on_hand","quantity":12,"updatedAt":UPDATED},
                {"id":"gid://shopify/InventoryQuantity/413","name":"committed","quantity":2,"updatedAt":UPDATED}
            ]
        }),
    ))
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
             shippingLines {{ edges {{ node {{ {SHIPPING_FIELDS} }} }} }}
             refunds {{ {REFUND_FIELDS} }}
             transactions {{ {TRANSACTION_FIELDS} }}
        }} }} }} }}"#
    );
    let mutation = format!(
        "mutation {{ bulkOperationRunQuery(query: {}, groupObjects: true) {{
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
            "query":"query PollBulk($id: ID!) { node(id: $id) { ... on BulkOperation { id status errorCode objectCount rootObjectCount url } } }",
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
        object_count_path: Some("data.node.objectCount".into()),
        root_object_count_path: Some("data.node.rootObjectCount".into()),
    };

    let job_id = "gid://shopify/BulkOperation/1";
    let mut root = order_fixture();
    root["id"] = json!("gid://shopify/Order/101");
    let mut line = line_fixture();
    line["__parentId"] = root["id"].clone();
    let mut shipping = shipping_fixture();
    shipping["__parentId"] = root["id"].clone();
    root["refunds"] = json!([refund_fixture()]);
    root["transactions"] = transaction_fixture();
    let mut orders = stream("orders", PATH, "", order(), json!([root, line, shipping]))
        .job(
            job,
            json!({"data":{
                "bulkOperationRunQuery":{
                    "bulkOperation":{"id":job_id,"status":"CREATED"},"userErrors":[]
                }
            }}),
            json!({"data":{"node":{
                "id":job_id,"status":"COMPLETED","errorCode":null,
                "objectCount":"3","rootObjectCount":"1","url":"{{mock_download_url}}"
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
        )
        .child(
            "shippingLines.nodes",
            "order_id",
            shipping_line().table("order_shipping_lines"),
        )
        .child("transactions", "order_id", transaction())
        .child(
            "refunds",
            "order_id",
            refund()
                .table("refunds")
                .pii(&["note"])
                .deletes(REPLACE_CHILDREN),
        );
    for (table, prefix) in orders.spec.child_tables.iter_mut().zip([
        "LineItem",
        "ShippingLine",
        "OrderTransaction",
        "Refund",
    ]) {
        table.ndjson_id_prefix = Some(format!("gid://shopify/{prefix}/"));
    }
    // Shopify rejects connections inside list fields in bulk queries. Fetch all three
    // refund connections by ID, then project them under the order with both keys.
    let mut details = json!({"id": refund_fixture()["id"]});
    for (connection, name, table, fixture) in [
        (
            "refundLineItems",
            "order_line_refunds",
            order_line_refund(),
            order_line_refunds(),
        ),
        (
            "orderAdjustments",
            "order_adjustments",
            order_adjustment(),
            order_adjustments(),
        ),
        (
            "refundShippingLines",
            "refund_shipping_lines",
            refund_shipping_line(),
            refund_shipping_lines(),
        ),
    ] {
        details[connection] = fixture.pages[0]["data"]["refund"][connection].clone();
        orders = orders.child(
            &format!("{connection}.nodes"),
            "order_id",
            table
                .table(name)
                .types(&[("order_id", Bigint)])
                .fk("refund_id", "refunds.id"),
        );
        orders
            .spec
            .child_tables
            .last_mut()
            .unwrap()
            .column_map
            .insert("refund_id".into(), "refund_id".into());
    }
    orders.pages.push(json!({"data":{"refund":details}}));
    pack("shopify_bulk", auth, vec![orders])
}

impl crate::job::Job<'_> {
    pub(crate) fn shopify_refund_query(&self) -> Option<String> {
        if self.spec.job_id_path != "data.bulkOperationRunQuery.bulkOperation.id"
            || !self
                .stream
                .child_tables
                .iter()
                .any(|c| c.array_path == "refundLineItems.nodes")
        {
            return None;
        }
        Some(format!(
            "query BulkRefund($id: ID!, $lines: String, $shipping: String, $adjustments: String,
                $fetchLines: Boolean!, $fetchShipping: Boolean!, $fetchAdjustments: Boolean!) {{
            refund(id: $id) {{
                id
                refundLineItems(first: 40, after: $lines) @include(if: $fetchLines) {{
                    nodes {{ {ORDER_LINE_REFUND_FIELDS} }} pageInfo {{ hasNextPage endCursor }}
                }}
                refundShippingLines(first: 40, after: $shipping) @include(if: $fetchShipping) {{
                    nodes {{ {REFUND_SHIPPING_LINE_FIELDS} }} pageInfo {{ hasNextPage endCursor }}
                }}
                orderAdjustments(first: 40, after: $adjustments) @include(if: $fetchAdjustments) {{
                    nodes {{ {ORDER_ADJUSTMENT_FIELDS} }} pageInfo {{ hasNextPage endCursor }}
                }}
            }}
        }}"
        ))
    }
}
