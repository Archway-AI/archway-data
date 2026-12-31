use super::*;

fn header_key(header: &str, env: &str) -> AuthSpec {
    AuthSpec::ApiKeyHeader {
        header: header.into(),
        env: env.into(),
        prefix: None,
    }
}

pub(super) fn stripe() -> ErdBlueprint {
    let list = |name: &str, table, row| {
        stream(
            name,
            &format!("/v1/{name}"),
            "data",
            table,
            json!({"object":"list","has_more":false,"data":[row]}),
        )
        .pagination(PaginationSpec::Stripe)
    };
    let customers = list(
        "customers",
        entity(
            "customer",
            "One Stripe customer",
            &["id"],
            &[
                ("id", "id"),
                ("email", "email"),
                ("name", "name"),
                ("created", "created_at"),
                ("balance", "balance"),
                ("delinquent", "delinquent"),
            ],
        )
        .pii(&["email", "name"])
        .cursor("created_at")
        .alias("created_at", "created")
        .deletes("List results omit deleted customers. Retain the last observation."),
        json!({"id":"cus_demo","name":"Sample","email":"sample@example.com","created":1735689600,
               "balance":0,"delinquent":false,"metadata":{"segment":"starter"}}),
    );
    let charges = list(
        "charges",
        entity(
            "charge",
            "One charge attempt",
            &["id"],
            &[
                ("id", "id"),
                ("customer", "customer_id"),
                ("invoice", "invoice_id"),
                ("amount", "amount"),
                ("amount_refunded", "amount_refunded"),
                ("currency", "currency"),
                ("status", "status"),
                ("paid", "paid"),
                ("refunded", "refunded"),
                ("created", "created_at"),
            ],
        )
        .fk("customer_id", "customers.id")
        .fk("invoice_id", "invoices.id")
        .cursor("created_at")
        .alias("created_at", "created")
        .deletes("Keep refunded charges and update their refunded amount. Absence never deletes a charge."),
        json!({"id":"ch_demo","customer":"cus_demo","invoice":"in_demo","amount":900,"currency":"usd",
               "amount_refunded":0,"paid":true,"refunded":false,"status":"succeeded","created":1735776000}),
    );
    let invoices = list(
        "invoices",
        entity(
            "invoice",
            "One invoice",
            &["id"],
            &[
                ("id", "id"),
                ("customer", "customer_id"),
                ("subscription", "subscription_id"),
                ("amount_due", "amount_due"),
                ("amount_paid", "amount_paid"),
                ("total", "total"),
                ("currency", "currency"),
                ("status", "status"),
                ("created", "created_at"),
            ],
        )
        .fk("customer_id", "customers.id")
        .fk("subscription_id", "subscriptions.id")
        .cursor("created_at")
        .alias("created_at", "created")
        .deletes("Preserve void invoices by status. Deleted drafts have no list tombstone."),
        json!({"id":"in_demo","customer":"cus_demo","subscription":"sub_demo",
               "amount_due":900,"amount_paid":900,"total":900,"currency":"usd","status":"paid",
               "created":1735776000}),
    );
    let line = |index, amount| {
        json!({"id":format!("il_{index}"),"amount":amount,"currency":"usd",
                              "quantity":1,"price":{"id":"price_demo"}})
    };
    let mut invoice_lines = stream(
        "invoice_line_items",
        "/v1/invoices/{invoice_id}/lines",
        "data",
        entity(
            "invoice_line_item",
            "One line within an invoice",
            &["invoice_id", "id"],
            &[
                ("id", "id"),
                ("amount", "amount"),
                ("currency", "currency"),
                ("price.id", "price_id"),
                ("quantity", "quantity"),
            ],
        )
        .fk("invoice_id", "invoices.id")
        .alias("id", "unique_id"),
        json!({"object":"list","has_more":true,"data":(1..=10).map(|i| line(i, 80)).collect::<Vec<_>>() }),
    )
    .parent(parent_id("invoices", "invoice_id"))
    .query(&[("limit", "100")])
    .pagination(PaginationSpec::Stripe);
    invoice_lines.spec.max_pages = 10_000;
    invoice_lines
        .pages
        .push(json!({"object":"list","has_more":false,"data":[line(11, 100)]}));
    let subscriptions = list(
        "subscriptions",
        entity(
            "subscription_history",
            "Latest observation of a subscription",
            &["id"],
            &[
                ("id", "id"),
                ("customer", "customer_id"),
                ("status", "status"),
                ("currency", "currency"),
                ("created", "created_at"),
                ("cancel_at_period_end", "cancel_at_period_end"),
            ],
        )
        .fk("customer_id", "customers.id")
        .cursor("created_at")
        .alias("created_at", "created")
        .deletes("Include canceled subscriptions and retain them with their final status."),
        json!({"id":"sub_demo","customer":"cus_demo","created":1735776000,"status":"active",
               "currency":"usd","cancel_at_period_end":false}),
    )
    .query(&[("status", "all")]);
    let mut subscription_items = list(
        "subscription_items",
        entity(
            "subscription_item",
            "One item within a subscription",
            &["subscription_id", "id"],
            &[
                ("id", "id"),
                ("price.id", "price_id"),
                ("quantity", "quantity"),
                ("created", "created_at"),
            ],
        )
        .fk("subscription_id", "subscriptions.id")
        .alias("created_at", "created")
        .alias("price_id", "plan_id"),
        json!({"id":"si_demo","subscription":"sub_demo","price":{"id":"price_demo"},
               "quantity":1,"created":1735776000}),
    )
    .parent(parent_id("subscriptions", "subscription_id"))
    .query(&[("subscription", "{subscription_id}"), ("limit", "100")]);
    subscription_items.spec.max_pages = 10_000;
    blueprint(
        "stripe",
        "https://api.stripe.com",
        "https://fivetran.com/docs/connectors/applications/stripe/connector-schema.md",
        bearer("STRIPE_API_KEY"),
        vec![customers, charges, invoices, invoice_lines, subscriptions, subscription_items],
        vec![
            improvement(
                "Wide billing records",
                "CHARGE flattens billing details and shipping fields alongside payment amounts.",
                "Project reconciliation fields and keys. Keep addresses and metadata only in restricted raw JSON.",
            ),
            improvement(
                "Coupled invoice tables",
                "Fivetran documents a group of invoice, discount, tax, product and price tables to select together.",
                "Read invoice lines with invoices. Preserve price IDs without requiring separate catalog or tax syncs.",
            ),
        ],
    )
    .headers(&[("Stripe-Version", "2024-10-28.acacia")])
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

pub(super) fn klaviyo() -> ErdBlueprint {
    let list = |name: &str, table, row| {
        stream(
            name,
            &format!("/api/{name}"),
            "data",
            table,
            json!({"data":[row],"links":{"next":null}}),
        )
        .pagination(PaginationSpec::NextLink {
            link_path: "links.next".into(),
        })
    };
    let profiles = list(
        "profiles",
        entity(
            "person",
            "One Klaviyo profile",
            &["id"],
            &[
                ("id", "id"),
                ("attributes.email", "email"),
                ("attributes.phone_number", "phone_number"),
                ("attributes.first_name", "first_name"),
                ("attributes.last_name", "last_name"),
                ("attributes.created", "created_at"),
                ("attributes.updated", "updated_at"),
            ],
        )
        .pii(&["email", "phone_number", "first_name", "last_name"])
        .cursor("updated_at")
        .alias("created_at", "created")
        .alias("updated_at", "updated")
        .deletes("Profile removal has no list tombstone. Apply erasure requests separately."),
        json!({"type":"profile","id":"profile_demo","attributes":{
               "email":"subscriber@example.com","first_name":"Sample","last_name":"Subscriber","phone_number":null,
               "created":"2025-01-01T00:00:00Z","updated":"2025-01-02T04:00:00+04:00",
               "properties":{"preferred_categories":["stationery"]}}}),
    );
    let campaigns = list(
        "campaigns",
        entity(
            "campaign",
            "One marketing campaign",
            &["id"],
            &[
                ("id", "id"),
                ("attributes.definition.name", "name"),
                ("attributes.definition.archived", "archived"),
                ("attributes.created_at", "created_at"),
                ("attributes.updated_at", "updated_at"),
            ],
        )
        .cursor("updated_at")
        .alias("created_at", "created")
        .alias("updated_at", "updated")
        .deletes(
            "Preserve the archive flag on returned campaigns. Absence does not imply deletion.",
        ),
        json!({"type":"campaign","id":"campaign_demo","attributes":{
               "definition":{"name":"Summer","archived":false},"created_at":"2025-01-01T00:00:00Z",
               "updated_at":"2025-01-04T00:00:00Z"}}),
    );
    let flows = list(
        "flows",
        entity(
            "flow",
            "One automation flow",
            &["id"],
            &[
                ("id", "id"),
                ("attributes.name", "name"),
                ("attributes.status", "status"),
                ("attributes.archived", "archived"),
                ("attributes.trigger_type", "trigger_type"),
                ("attributes.created", "created_at"),
                ("attributes.updated", "updated_at"),
            ],
        )
        .cursor("updated_at")
        .alias("created_at", "created")
        .alias("updated_at", "updated")
        .deletes("Retain missing flows and surface the archive flag on returned flows."),
        json!({"type":"flow","id":"flow_demo","attributes":{"name":"Welcome","status":"live",
               "archived":false,"trigger_type":"Added to List","created":"2025-01-01T00:00:00Z",
               "updated":"2025-01-02T00:00:00Z"}}),
    );
    let events = list(
        "events",
        entity(
            "event",
            "One recorded profile event",
            &["id"],
            &[
                ("id", "id"),
                ("attributes.uuid", "uuid"),
                ("attributes.datetime", "occurred_at"),
                ("relationships.profile.data.id", "profile_id"),
                ("relationships.metric.data.id", "metric_id"),
            ],
        )
        .fk("profile_id", "profiles.id")
        .pii(&["profile_id"])
        .cursor("occurred_at")
        .alias("profile_id", "person_id")
        .alias("occurred_at", "datetime")
        .deletes("Keep past events by ID. The feed has no deletion marker."),
        json!({"type":"event","id":"event_demo","attributes":{"uuid":"event_unique",
               "datetime":"2025-01-03T00:00:00Z","event_properties":{"$message":"message_demo"}},
               "relationships":{"profile":{"data":{"type":"profile","id":"profile_demo"}},
                                "metric":{"data":{"type":"metric","id":"metric_demo"}}}}),
    );
    blueprint(
        "klaviyo",
        "https://a.klaviyo.com",
        "https://fivetran.com/docs/connectors/applications/klaviyo/connector-schema.md",
        AuthSpec::ApiKeyHeader {
            header: "Authorization".into(),
            env: "KLAVIYO_PRIVATE_KEY".into(),
            prefix: Some("Klaviyo-API-Key ".into()),
        },
        vec![profiles, campaigns, flows, events],
        vec![
            improvement(
                "Unbounded profile and event properties",
                "Unpacked PERSON and EVENT properties introduce new columns as properties change.",
                "Keep properties in raw JSON and project a stable set of profile and event fields.",
            ),
            improvement(
                "Ambiguous campaign attribution",
                "EVENT.campaign_id uses $message, which can identify a campaign message instead.",
                "Use the profile and metric relationships. Leave $message in raw JSON until its type is resolved.",
            ),
        ],
    )
    .headers(&[("revision", "2026-10-15"), ("Accept", "application/vnd.api+json")])
}

pub(super) fn recharge() -> ErdBlueprint {
    let list = |name: &str, table, row| {
        stream(
            name,
            &format!("/{name}"),
            name,
            table,
            json!({(name):[row],"next_cursor":null}),
        )
        .pagination(cursor("next_cursor", "cursor"))
    };
    let customers = list(
        "customers",
        entity(
            "customer",
            "One Recharge customer",
            &["id"],
            &[
                ("id", "id"),
                ("email", "email"),
                ("first_name", "first_name"),
                ("last_name", "last_name"),
                ("created_at", "created_at"),
                ("updated_at", "updated_at"),
            ],
        )
        .pii(&["email", "first_name", "last_name"])
        .cursor("updated_at")
        .deletes("A missing customer remains stored until an explicit erasure."),
        json!({"id":401,"email":"recurring@example.com","first_name":"Sample","last_name":"Buyer",
               "created_at":"2025-01-01T00:00:00Z","updated_at":"2025-01-02T00:00:00Z"}),
    );
    let subscriptions = list(
        "subscriptions",
        entity(
            "subscription",
            "Current state of one recurring purchase",
            &["id"],
            &[
                ("id", "id"),
                ("customer_id", "customer_id"),
                ("status", "status"),
                ("price", "price"),
                ("quantity", "quantity"),
                ("sku", "sku"),
                ("created_at", "created_at"),
                ("updated_at", "updated_at"),
            ],
        )
        .fk("customer_id", "customers.id")
        .cursor("updated_at")
        .deletes(
            "Keep canceled subscriptions by status. Physical deletions require reconciliation.",
        ),
        json!({"id":402,"customer_id":401,"status":"active","price":"9.00","quantity":1,"sku":"SUB",
               "created_at":"2025-01-02T00:00:00Z","updated_at":"2025-01-03T00:00:00Z",
               "properties":[{"name":"color","value":"blue"}]}),
    );
    let charges = list(
        "charges",
        entity(
            "charge",
            "One scheduled or processed charge",
            &["id"],
            &[
                ("id", "id"),
                ("customer.id", "customer_id"),
                ("status", "status"),
                ("currency", "currency"),
                ("total_price", "total_price"),
                ("created_at", "created_at"),
                ("updated_at", "updated_at"),
            ],
        )
        .fk("customer_id", "customers.id")
        .cursor("updated_at")
        .deletes("Update charge status on replay. Absence does not imply deletion."),
        json!({"id":403,"customer":{"id":401},"status":"success","currency":"USD","total_price":"9.00",
               "created_at":"2025-01-03T00:00:00Z","updated_at":"2025-01-04T00:00:00Z","line_items":[
                   {"purchase_item_id":402,"purchase_item_type":"subscription","quantity":1,"sku":"SUB",
                    "unit_price":"9.00","total_price":"9.00","properties":[{"name":"color","value":"blue"}]}]}),
    )
    .child(
        "line_items",
        "charge_id",
        entity(
            "charge_line_item",
            "One position in a charge's line item array",
            &["charge_id", "_archway_array_index"],
            &[
                ("purchase_item_id", "purchase_item_id"),
                ("purchase_item_type", "purchase_item_type"),
                ("quantity", "quantity"),
                ("sku", "sku"),
                ("unit_price", "unit_price"),
                ("total_price", "total_price"),
            ],
        )
        .table("charge_line_items")
        .alias("_archway_array_index", "index")
        .deletes("Replace all line positions for each returned charge, including reordered items."),
    );
    blueprint(
        "recharge",
        "https://api.rechargeapps.com",
        "https://fivetran.com/docs/connectors/applications/recharge/connector-schema.md",
        header_key("X-Recharge-Access-Token", "RECHARGE_ACCESS_TOKEN"),
        vec![customers, subscriptions, charges],
        vec![
            improvement(
                "Property columns per merchant",
                "SUBSCRIPTION and CHARGE_LINE_ITEM define open-ended property columns.",
                "Preserve property arrays in raw JSON. Limit promoted fields to the recurring purchase and line contracts.",
            ),
            improvement(
                "Address duplication on charges",
                "CHARGE includes separate billing and shipping names, telephone numbers and address columns.",
                "Use the customer key for joins. Restrict the charge view to payment fields and keep addresses in raw JSON.",
            ),
        ],
    )
    .headers(&[("X-Recharge-Version", "2021-11")])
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
