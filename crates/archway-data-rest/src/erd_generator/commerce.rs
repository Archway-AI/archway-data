use super::*;

fn header_key(header: &str, env: &str) -> AuthSpec {
    AuthSpec::ApiKeyHeader {
        header: header.into(),
        env: env.into(),
        prefix: None,
    }
}

pub(super) fn shopify() -> ErdBlueprint {
    let connection = |name: &str, fields: &str, table, node| {
        let query = format!(
            "query ($after: String) {{ {name}(first: 5, after: $after) {{ pageInfo {{ hasNextPage endCursor }} nodes {{ {fields} }} }} }}"
        );
        stream(
            name,
            "/admin/api/2026-04/graphql.json",
            &format!("data.{name}.nodes"),
            table,
            json!({"data":{(name):{"pageInfo":{"hasNextPage":false,"endCursor":"end"},"nodes":[node]}}}),
        )
        .post(json!({"query":query,"variables":{"after":"{{after}}"}}))
        .pagination(body_cursor(&format!("data.{name}.pageInfo.endCursor"), "after"))
    };
    let orders = connection(
        "orders",
        "legacyResourceId name createdAt updatedAt cancelledAt customer { legacyResourceId }
         totalPriceSet { shopMoney { amount currencyCode } }
         lineItems(first: 250) { pageInfo { hasNextPage } nodes {
           id quantity title sku variant { legacyResourceId } product { legacyResourceId }
           originalUnitPriceSet { shopMoney { amount } }
         }}",
        entity(
            "order",
            "One order in the shop",
            &["id"],
            &[
                ("legacyResourceId", "id"),
                ("customer.legacyResourceId", "customer_id"),
                ("name", "name"),
                ("createdAt", "created_at"),
                ("updatedAt", "updated_at"),
                ("cancelledAt", "cancelled_at"),
                ("totalPriceSet.shopMoney.amount", "total_price"),
                ("totalPriceSet.shopMoney.currencyCode", "currency"),
            ],
        )
        .fk("customer_id", "customers.id")
        .cursor("updated_at")
        .deletes("Retain cancellations with cancelled_at. Missing orders have no deletion signal."),
        json!({"legacyResourceId":"101","customer":{"legacyResourceId":"201"},"name":"#101",
               "createdAt":"2025-01-01T00:00:00Z","updatedAt":"2025-01-02T00:00:00Z","cancelledAt":null,
               "totalPriceSet":{"shopMoney":{"amount":"19.00","currencyCode":"USD"}},
               "lineItems":{"pageInfo":{"hasNextPage":false},"nodes":[
                    {"id":"gid://shopify/LineItem/102","quantity":1,"title":"Sample","sku":"A",
                     "variant":{"legacyResourceId":"302"},"product":{"legacyResourceId":"301"},
                     "originalUnitPriceSet":{"shopMoney":{"amount":"19.00"}}}]}}),
    )
    .child(
        "lineItems.nodes",
        "order_id",
        entity(
            "order_line",
            "One line in an order",
            &["order_id", "id"],
            &[
                ("id", "id"),
                ("quantity", "quantity"),
                ("title", "title"),
                ("sku", "sku"),
                ("variant.legacyResourceId", "variant_id"),
                ("product.legacyResourceId", "product_id"),
                ("originalUnitPriceSet.shopMoney.amount", "price"),
            ],
        )
        .table("order_line_items")
        .fk("product_id", "products.id")
        .fk("variant_id", "product_variants.id")
        .deletes("Replace lines on a complete order refresh. The inline limit is 250 line items per order. If pageInfo.hasNextPage is true, the stream fails."),
    );
    let customers = connection(
        "customers",
        "legacyResourceId firstName lastName defaultEmailAddress { emailAddress } createdAt updatedAt",
        entity(
            "customer",
            "One customer in the shop",
            &["id"],
            &[
                ("legacyResourceId", "id"),
                ("firstName", "first_name"),
                ("lastName", "last_name"),
                ("defaultEmailAddress.emailAddress", "email"),
                ("createdAt", "created_at"),
                ("updatedAt", "updated_at"),
            ],
        )
        .pii(&["email", "first_name", "last_name"])
        .cursor("updated_at")
        .deletes("Keep absent customers. Process customer erasure requests separately."),
        json!({"legacyResourceId":"201","firstName":"Demo","lastName":"Shopper",
               "defaultEmailAddress":{"emailAddress":"shopper@example.com"},
               "createdAt":"2025-01-01T00:00:00Z","updatedAt":"2025-01-02T00:00:00Z"}),
    );
    let products = connection(
        "products",
        "legacyResourceId title handle vendor status createdAt updatedAt variants(first: 250) {
           pageInfo { hasNextPage } nodes { legacyResourceId title sku price updatedAt }
         }",
        entity(
            "product",
            "One product in the shop",
            &["id"],
            &[
                ("legacyResourceId", "id"),
                ("title", "title"),
                ("handle", "handle"),
                ("vendor", "vendor"),
                ("status", "status"),
                ("createdAt", "created_at"),
                ("updatedAt", "updated_at"),
            ],
        )
        .cursor("updated_at")
        .deletes("Preserve archived products by status. A missing product remains stored."),
        json!({"legacyResourceId":"301","title":"Sample","handle":"sample","vendor":"Demo","status":"ACTIVE",
               "createdAt":"2025-01-01T00:00:00Z","updatedAt":"2025-01-02T00:00:00Z",
               "variants":{"pageInfo":{"hasNextPage":false},"nodes":[
                    {"legacyResourceId":"302","title":"Small","sku":"A","price":"19.00","updatedAt":"2025-01-02T00:00:00Z"}]}}),
    )
    .child(
        "variants.nodes",
        "product_id",
        entity(
            "product_variant",
            "One variant within a product",
            &["product_id", "id"],
            &[
                ("legacyResourceId", "id"),
                ("title", "title"),
                ("sku", "sku"),
                ("price", "price"),
                ("updatedAt", "updated_at"),
            ],
        )
        .table("product_variants")
        .deletes("Replace variants on a complete product refresh. The inline limit is 250 variants per product. If pageInfo.hasNextPage is true, the stream fails."),
    );
    blueprint(
        "shopify",
        "https://tenant.myshopify.com.invalid",
        "https://fivetran.com/docs/connectors/applications/shopify/connector-schema.md",
        header_key("X-Shopify-Access-Token", "SHOPIFY_ACCESS_TOKEN"),
        vec![orders, customers, products],
        vec![
            improvement(
                "Order data coupled to customer details",
                "ORDER includes email and browser IP alongside the customer key.",
                "Request only the customer's key on orders. Keep email in the PII inventory of customers.",
            ),
            improvement(
                "Repeated money representations",
                "ORDER and ORDER_LINE expose scalar prices and nested money sets.",
                "Select shop money in the nested GraphQL query and expose one amount with its order currency.",
            ),
        ],
    )
}

}

pub(super) fn braze() -> ErdBlueprint {
    let pages = PaginationSpec::PageNumber {
        page_param: "page".into(),
        page_size_param: None,
        page_size: 100,
        start_page: 0,
    };
    let campaigns = stream(
        "campaigns",
        "/campaigns/list",
        "campaigns",
        entity(
            "campaign",
            "Latest observation of one Braze campaign",
            &["id"],
            &[("id", "id"), ("name", "name"), ("last_edited", "updated_at"), ("is_api_campaign", "is_api_campaign")],
        )
        .cursor("updated_at")
        .deletes("Include archived campaigns. Retain absent campaigns without inferring deletion."),
        json!({"campaigns":[{"id":"campaign_demo","name":"Welcome","last_edited":"2025-01-01T00:00:00Z",
                            "is_api_campaign":false,"tags":["onboarding"]}],"message":"success"}),
    )
    .query(&[("include_archived", "true")])
    .pagination(pages.clone());
    let canvases = stream(
        "canvases",
        "/canvas/list",
        "canvases",
        entity(
            "canvas",
            "Latest observation of one Canvas",
            &["id"],
            &[("id", "id"), ("name", "name"), ("last_edited", "updated_at"), ("status", "status")],
        )
        .cursor("updated_at")
        .deletes("Include archived canvases and keep the last observed status."),
        json!({"canvases":[{"id":"canvas_demo","name":"New users","last_edited":"2025-01-03T00:00:00Z",
                           "tags":[],"status":"active"}],"message":"success"}),
    )
    .query(&[("include_archived", "true")])
    .pagination(pages.clone())
    .incremental(IncrementalSpec {
        cursor_field: "last_edited".into(),
        cursor_param: "last_edit.time[gt]".into(),
        cursor_location: CursorLocation::QueryParam,
        cursor_template: None,
        cursor_format: CursorFormat::Iso8601,
        lookback_seconds: 60,
        initial_value: None,
    });
    let segments = stream(
        "segments",
        "/segments/list",
        "segments",
        entity(
            "segment",
            "One audience segment",
            &["id"],
            &[
                ("id", "id"),
                ("name", "name"),
                ("analytics_tracking_enabled", "analytics_tracking_enabled"),
            ],
        )
        .deletes("Keep missing segments. Disabling analytics tracking does not delete a segment."),
        json!({"segments":[{"id":"segment_demo","name":"New","analytics_tracking_enabled":true,
                            "tags":[]}],"message":"success"}),
    )
    .pagination(pages);
    let analytics = stream(
        "campaign_analytics",
        "/campaigns/data_series",
        "data",
        entity(
            "campaign_analytics",
            "One campaign and reporting day",
            &["campaign_id", "report_date"],
            &[
                ("time", "report_date"),
                ("conversions", "conversions"),
                ("unique_recipients", "unique_recipients"),
                ("revenue", "revenue"),
            ],
        )
        .fk("campaign_id", "campaigns.id")
        .cursor("report_date")
        .alias("report_date", "time")
        .deletes("Merge the rolling seven-day window and keep previous days that fall outside it."),
        json!({"data":[{"time":"2025-01-02","conversions":4,"unique_recipients":35,"revenue":36.0}],
               "message":"success"}),
    )
    .query(&[("campaign_id", "{campaign_id}"), ("length", "7")])
    .parent(ParentStreamSpec {
        stream: "campaigns".into(),
        parent_key: "id".into(),
        placeholder: "campaign_id".into(),
        inject_field: Some("campaign_id".into()),
        max_parents: None,
    });
    blueprint(
        "braze",
        "https://rest.iad-01.braze.com",
        "https://fivetran.com/docs/connectors/applications/braze/connector-schema.md",
        bearer("BRAZE_REST_API_KEY"),
        vec![campaigns, canvases, segments, analytics],
        vec![
            improvement(
                "Versioned dimensions multiply joins",
                "CAMPAIGN and CANVAS key versions by ID and update time. Joining campaign metrics by ID alone can multiply rows.",
                "Merge current dimensions by ID and retain the edit time separately. Campaign-day joins have one current match.",
            ),
            improvement(
                "Channel-specific schema growth",
                "CAMPAIGN and CANVAS enumerate separate flags for message channels.",
                "Use compact list responses and stable identity fields. Keep tags in raw JSON without a detail request per dimension.",
            ),
        ],
    )
}
