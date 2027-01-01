use super::*;
use ColumnType::{Bigint, Decimal, Timestamptz, Varchar};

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

pub(super) fn gorgias() -> ErdBlueprint {
    let pages = cursor("meta.next_cursor", "cursor");
    let tickets = stream(
        "tickets",
        "/api/tickets",
        "data",
        typed(
            "ticket",
            "One support ticket",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("customer.id", "customer_id", Bigint),
                ("subject", "subject", Varchar),
                ("status", "status", Varchar),
                ("channel", "channel", Varchar),
                ("created_datetime", "created_datetime", Timestamptz),
                ("updated_datetime", "updated_datetime", Timestamptz),
            ],
        )
        .fk("customer_id", "customers.id")
        .pii(&["subject", "customer_id"])
        .cursor("updated_datetime"),
        json!({"data":[{"id":101,"customer":{"id":42},"subject":"Return request",
            "status":"open","channel":"email","created_datetime":"2025-01-01T12:00:00Z",
            "updated_datetime":"2025-01-02T12:00:00Z","tags":[{"name":"returns"},{"name":"priority"}]}],
            "meta":{"next_cursor":null}}),
    )
    .pagination(pages.clone())
    .child(
        "tags",
        "ticket_id",
        typed(
            "ticket_tag",
            "One tag name on a ticket",
            &["ticket_id", "name"],
            &[("id", "id", Bigint), ("name", "name", Varchar)],
        )
        .table("ticket_tags")
        .types(&[("ticket_id", Bigint)])
        .deletes("Replace tags for each returned ticket."),
    );
    let customers = stream(
        "customers",
        "/api/customers",
        "data",
        typed(
            "customer",
            "One support customer",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("email", "email", Varchar),
                ("name", "name", Varchar),
                ("updated_datetime", "updated_datetime", Timestamptz),
            ],
        )
        .pii(&["email", "name"])
        .cursor("updated_datetime"),
        json!({"data":[{"id":42,"email":"customer@example.invalid","name":"Sample Customer",
            "updated_datetime":"2025-01-01T12:00:00Z"}],"meta":{"next_cursor":null}}),
    )
    .pagination(pages.clone());
    let messages = stream(
        "messages",
        "/api/messages",
        "data",
        typed(
            "message",
            "One support message",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("ticket_id", "ticket_id", Bigint),
                ("body_text", "body_text", Varchar),
                ("channel", "channel", Varchar),
                ("created_datetime", "created_datetime", Timestamptz),
            ],
        )
        .fk("ticket_id", "tickets.id")
        .pii(&["body_text"])
        .cursor("created_datetime"),
        json!({"data":[{"id":301,"ticket_id":101,"body_text":"How do I return this item?",
            "channel":"email","created_datetime":"2025-01-01T12:00:00Z"}],"meta":{"next_cursor":null}}),
    )
    .pagination(pages);
    blueprint(
        "gorgias",
        "https://{{var.subdomain}}.gorgias.com",
        "https://fivetran.com/docs/connectors/applications/gorgias/connector-schema",
        AuthSpec::Basic {
            username_env: "GORGIAS_EMAIL".into(),
            password_env: "GORGIAS_API_KEY".into(),
        },
        vec![tickets, customers, messages],
        vec![
            improvement(
                "Tag lookup",
                "TICKET_TAG links tickets to tags by ID.",
                "Keep each tag name on its ticket link, including tags returned without an ID.",
            ),
            improvement(
                "Sensitive message content",
                "MESSAGE includes HTML, attachments and plain text.",
                "Project the plain text only and mark it as PII alongside ticket subjects and customer details.",
            ),
        ],
    )
    .var(
        "subdomain",
        SourceVarSpec {
            env: "GORGIAS_SUBDOMAIN".into(),
            required: true,
            default: None,
            example: Some("example".into()),
            format: crate::VarFormat::Hostname,
            normalizers: vec![crate::VarNormalizer::Trim, crate::VarNormalizer::Lowercase],
            secret: false,
        },
    )
    .probe("/api/tickets", &[("limit", "1")], "data", json!({"data":[{"id":101}]}))
}

pub(super) fn shipbob() -> ErdBlueprint {
    let pages = PaginationSpec::PageNumber {
        page_param: "Page".into(),
        page_size_param: Some("Limit".into()),
        page_size: 100,
        start_page: 1,
    };
    let orders = stream(
        "orders",
        "/1.0/order",
        "",
        typed(
            "order",
            "One fulfillment order",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("order_number", "order_number", Varchar),
                ("status", "status", Varchar),
                ("financials.total_price", "total_price", Decimal),
                ("created_date", "created_date", Timestamptz),
            ],
        )
        .cursor("created_date"),
        json!([{"id":101,"order_number":"1001","status":"Fulfilled",
            "created_date":"2025-01-02T12:00:00Z","financials":{"total_price":"39.9802"},
            "products":[{"id":201,"sku":"MUG","quantity":2,"unit_price":"19.9901"}]}]),
    )
    .pagination(pages.clone())
    .child(
        "products",
        "order_id",
        typed(
            "order_product",
            "One product line at its position in a fulfillment order",
            &["order_id", "_archway_array_index"],
            &[
                ("id", "product_id", Bigint),
                ("sku", "sku", Varchar),
                ("quantity", "quantity", Bigint),
                ("unit_price", "unit_price", Decimal),
            ],
        )
        .table("order_products")
        .types(&[("order_id", Bigint)])
        .fk("product_id", "products.id")
        .alias("_archway_array_index", "line_index")
        .deletes("Replace product lines for each returned order."),
    );
    let mut shipments = stream(
        "shipments",
        "/1.0/order/{order_id}/shipment",
        "",
        typed(
            "shipment",
            "One shipment for a fulfillment order",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("status", "status", Varchar),
                ("invoice_amount", "invoice_amount", Decimal),
                ("invoice_currency_code", "invoice_currency_code", Varchar),
                ("shipping_cost", "shipping_cost", Decimal),
                ("tracking.carrier", "carrier", Varchar),
            ],
        )
        .types(&[("order_id", Bigint)])
        .fk("order_id", "orders.id"),
        json!([{"id":301,"order_id":101,"status":"Completed","invoice_amount":"9.8701",
            "invoice_currency_code":"USD","shipping_cost":"7.6501","tracking":{"carrier":"USPS"}}]),
    )
    .parent(parent_id("orders", "order_id"));
    shipments.spec.max_pages = 10_000;
    let inventory = stream(
        "inventory",
        "/1.0/inventory",
        "",
        typed(
            "inventory",
            "One inventory item across fulfillment centers",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("name", "name", Varchar),
                ("total_onhand_quantity", "total_onhand_quantity", Bigint),
                (
                    "total_fulfillable_quantity",
                    "total_fulfillable_quantity",
                    Bigint,
                ),
            ],
        ),
        json!([{"id":401,"name":"Mug","total_onhand_quantity":24,"total_fulfillable_quantity":22}]),
    )
    .pagination(pages.clone());
    let products = stream(
        "products",
        "/1.0/product",
        "",
        typed(
            "product",
            "One catalog product",
            &["id"],
            &[
                ("id", "id", Bigint),
                ("name", "name", Varchar),
                ("sku", "sku", Varchar),
                ("unit_price", "unit_price", Decimal),
            ],
        ),
        json!([{"id":201,"name":"Mug","sku":"MUG","unit_price":"19.9901"}]),
    )
    .pagination(pages);
    blueprint(
        "shipbob",
        "https://api.shipbob.com",
        "https://developer.shipbob.com/v1.0/api/orders/get-orders",
        bearer("SHIPBOB_ACCESS_TOKEN"),
        vec![orders, shipments, inventory, products],
        vec![
            improvement(
                "Repeated product lines",
                "ShipBob embeds products in an order array. A SKU can appear more than once.",
                "Use the position within the order to preserve repeated lines.",
            ),
            improvement(
                "Order and shipment totals",
                "An order has one financial total and can include multiple shipment invoices.",
                "Keep exact order and shipment amounts in separate tables linked by order ID.",
            ),
        ],
    )
    .probe(
        "/1.0/channel",
        &[],
        "",
        json!([{"id":1,"name":"Sample channel"}]),
    )
}

pub(super) fn loop_returns() -> ErdBlueprint {
    let path = "/api/v1/warehouse/return/list";
    let returns = stream(
        "returns",
        path,
        "returns",
        typed(
            "return",
            "One return request",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("order_id", "order_id", Varchar),
                ("state", "state", Varchar),
                ("currency", "currency", Varchar),
                ("total", "total", Decimal),
                ("refund", "refund", Decimal),
                ("handling_fee", "handling_fee", Decimal),
                ("upsell", "upsell", Decimal),
                ("updated_at", "updated_at", Timestamptz),
            ],
        )
        .cursor("updated_at"),
        json!({"returns":[{"id":"101","order_id":"1001","state":"closed","currency":"USD",
            "total":"39.9802","refund":"35.0001","handling_fee":"4.9801","upsell":"3.4501",
            "updated_at":"2025-01-02T12:00:00Z",
            "line_items":[{"line_item_id":"201","sku":"MUG","price":"39.9802"}],
            "exchanges":[{"exchange_id":"301","exchange_order_id":"1002","sku":"CUP","price":"43.4303"}]}],
            "nextPageUrl":null}),
    )
    .query(&[("paginate", "true"), ("pageSize", "100")])
    .pagination(PaginationSpec::NextLink {
        link_path: "nextPageUrl".into(),
    })
    .child(
        "line_items",
        "return_id",
        typed(
            "return_line_item",
            "One returned line within a return",
            &["return_id", "line_item_id"],
            &[
                ("line_item_id", "line_item_id", Varchar),
                ("sku", "sku", Varchar),
                ("price", "price", Decimal),
            ],
        )
        .table("return_line_items")
        .types(&[("return_id", Varchar)])
        .deletes("Replace line items for each returned request."),
    )
    .child(
        "exchanges",
        "return_id",
        typed(
            "return_exchange",
            "One exchange within a return",
            &["return_id", "exchange_id"],
            &[
                ("exchange_id", "exchange_id", Varchar),
                ("exchange_order_id", "exchange_order_id", Varchar),
                ("sku", "sku", Varchar),
                ("price", "price", Decimal),
            ],
        )
        .table("return_exchanges")
        .types(&[("return_id", Varchar)])
        .deletes("Replace exchanges for each returned request."),
    );
    blueprint(
        "loop_returns",
        "https://api.loopreturns.com",
        "https://docs.loopreturns.com/api-reference/latest/return-data/detailed-returns-list",
        AuthSpec::ApiKeyHeader {
            header: "X-Authorization".into(),
            env: "LOOP_RETURNS_API_KEY".into(),
            prefix: None,
        },
        vec![returns],
        vec![
            improvement(
                "Nested exchanges",
                "Loop lists returned items and exchanges in separate arrays on the same request.",
                "Keep two child tables so exchanges do not multiply returned lines.",
            ),
            improvement(
                "Money as text",
                "Loop reports return amounts as strings.",
                "Use exact decimals for refunds, fees, upsells and item prices. Keep the currency on each return.",
            ),
        ],
    )
    .probe(
        path,
        &[("paginate", "true"), ("pageSize", "1")],
        "returns",
        json!({"returns":[{"id":"101"}],"nextPageUrl":null}),
    )
}

pub(super) fn postscript() -> ErdBlueprint {
    let list = |name: &str, contract: EntityBlueprint, row: Value| {
        let mut list = stream(
            name,
            &format!("/api/v2/{name}"),
            name,
            contract,
            json!({(name):[row]}),
        )
        .pagination(PaginationSpec::PageNumber {
            page_param: "page".into(),
            page_size_param: None,
            page_size: 1,
            start_page: 1,
        });
        list.pages.push(json!({(name): []}));
        list
    };
    let subscribers = list(
        "subscribers",
        typed(
            "subscriber",
            "One SMS subscriber",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("phone_number", "phone_number", Varchar),
                ("email", "email", Varchar),
                ("updated_at", "updated_at", Timestamptz),
            ],
        )
        .pii(&["phone_number", "email"])
        .cursor("updated_at"),
        json!({"id":"101","phone_number":"+12025550123","email":"subscriber@example.invalid",
            "updated_at":"2025-01-01T12:00:00Z"}),
    )
    .query(&[("subscription_type", "all")]);
    let campaigns = list(
        "campaigns",
        typed(
            "campaign",
            "One SMS campaign",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("name", "name", Varchar),
                ("status", "status", Varchar),
                ("revenue", "revenue", Decimal),
            ],
        ),
        json!({"id":"201","name":"Spring launch","status":"sent","revenue":"1234.5678"}),
    );
    let automations = list(
        "automations",
        typed(
            "automation",
            "One SMS automation",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("name", "name", Varchar),
                ("status", "status", Varchar),
            ],
        ),
        json!({"id":"301","name":"Welcome","status":"active"}),
    );
    let events = list(
        "events",
        typed(
            "event",
            "One subscriber event",
            &["id"],
            &[
                ("id", "id", Varchar),
                ("subscriber_id", "subscriber_id", Varchar),
                ("type", "type", Varchar),
                ("created_at", "created_at", Timestamptz),
            ],
        )
        .fk("subscriber_id", "subscribers.id")
        .pii(&["subscriber_id"])
        .cursor("created_at"),
        json!({"id":"401","subscriber_id":"101","type":"subscribed","created_at":"2025-01-01T12:00:00Z"}),
    );
    blueprint(
        "postscript",
        "https://api.postscript.io",
        "https://developers.postscript.io/reference/get-subscribers",
        bearer("POSTSCRIPT_API_KEY"),
        vec![subscribers, campaigns, automations, events],
        vec![
            improvement(
                "Subscriber coverage",
                "The subscribers endpoint defaults to promotional subscriptions.",
                "Request both transactional and promotional subscribers.",
            ),
            improvement(
                "Contact details in joins",
                "Subscriber records include phone numbers and email addresses.",
                "Mark both fields as PII and join events by subscriber ID.",
            ),
        ],
    )
    .probe("/api/v2/shops", &[], "shops", json!({"shops":[{"id":"1"}]}))
}

pub(super) fn google_search_console() -> ErdBlueprint {
    use crate::{VarFormat, VarNormalizer};
    use ColumnType::{Date, Double};

    let report = stream(
        "search_analytics",
        "/webmasters/v3/sites/{{var.site_url}}/searchAnalytics/query",
        "rows",
        typed(
            "keyword_page_report",
            "One web query, page, device and country per Pacific reporting day for one property",
            &["report_date", "query", "page", "device", "country"],
            &[
                ("keys.0", "report_date", Date),
                ("keys.1", "query", Varchar),
                ("keys.2", "page", Varchar),
                ("keys.3", "device", Varchar),
                ("keys.4", "country", Varchar),
                ("clicks", "clicks", Bigint),
                ("impressions", "impressions", Bigint),
                ("ctr", "ctr", Double),
                ("position", "position", Double),
            ],
        )
        .pii(&["query", "page"])
        .alias("report_date", "date"),
        json!({"rows":[{
            "keys":["2026-01-02","blue shirts","https://shop.example/shirts","MOBILE","usa"],
            "clicks":3,"impressions":20,"ctr":0.15,"position":2.5
        }]}),
    )
    .post(json!({
        "startDate":"{{var.start_date}}", "endDate":"{{var.end_date}}",
        "dimensions":["date","query","page","device","country"],
        "type":"web", "startRow":"{{offset}}", "rowLimit":"{{limit}}"
    }))
    .pagination(PaginationSpec::Offset {
        offset_param: "startRow".into(),
        limit_param: "rowLimit".into(),
        page_size: 25_000,
        start_offset: 0,
    });

    let setting = |env: &str, example: &str, format| SourceVarSpec {
        env: env.into(),
        required: true,
        default: None,
        example: Some(example.into()),
        format,
        normalizers: if format == VarFormat::EncodedPathSegment {
            vec![]
        } else {
            vec![VarNormalizer::Trim]
        },
        secret: false,
    };
    blueprint(
        "google_search_console",
        "https://www.googleapis.com",
        "https://fivetran.com/docs/connectors/applications/google-search-console/connector-schema.md",
        AuthSpec::OAuth2RefreshToken {
            token_url: "https://oauth2.googleapis.com/token".into(),
            client_id_env: "GSC_CLIENT_ID".into(),
            client_secret_env: "GSC_CLIENT_SECRET".into(),
            refresh_token_env: "GSC_REFRESH_TOKEN".into(),
            token_header: None,
            token_prefix: None,
            extra_headers: BTreeMap::new(),
            optional_extra_headers: BTreeMap::new(),
        },
        vec![report],
        vec![
            improvement(
                "Mixed report grains",
                "KEYWORD_PAGE_REPORT includes site and search type in the key.",
                "Use one property per dataset and web results only. Merge on the five requested dimensions.",
            ),
            improvement(
                "Fractional counts",
                "The baseline declares clicks and impressions as doubles.",
                "Require integer counts and retain double precision for CTR and average position.",
            ),
        ],
    )
    .var("site_url", setting("GSC_SITE_URL", "sc-domain%3Aexample.com", VarFormat::EncodedPathSegment))
    .var("start_date", setting("GSC_START_DATE", "2026-01-01", VarFormat::PathSegment))
    .var("end_date", setting("GSC_END_DATE", "2026-01-31", VarFormat::PathSegment))
    .probe(
        "/webmasters/v3/sites",
        &[],
        "siteEntry",
        json!({"siteEntry":[{"siteUrl":"https://shop.example/","permissionLevel":"siteRestrictedUser"}]}),
    )
}
