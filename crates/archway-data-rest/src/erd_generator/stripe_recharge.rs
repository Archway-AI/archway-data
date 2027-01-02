use super::*;
use ColumnType::{Bigint, Boolean, Date, Decimal, Json, Timestamptz, Varchar};

// Keep each wire path, projected name and DuckDB type together.
type Column<'a> = (&'a str, &'a str, ColumnType);

fn col(name: &str, ty: ColumnType) -> Column<'_> {
    (name, name, ty)
}

fn projected(view: &str, grain: &str, pk: &[&str], columns: &[Column<'_>]) -> EntityBlueprint {
    let (paths, types): (Vec<_>, Vec<_>) = columns
        .iter()
        .map(|&(path, name, ty)| ((path, name), (name, ty)))
        .unzip();
    entity(view, grain, pk, &paths).types(&types)
}

fn since(field: &str, param: &str, format: CursorFormat) -> IncrementalSpec {
    IncrementalSpec {
        cursor_field: field.into(),
        cursor_param: param.into(),
        cursor_format: format,
        cursor_location: CursorLocation::QueryParam,
        lookback_seconds: 300,
        cursor_template: None,
        initial_value: None,
    }
}

fn stripe_list(name: &str, table: EntityBlueprint, rows: Value) -> StreamBlueprint {
    stream(
        name,
        &format!("/v1/{name}"),
        "data",
        table.alias("created_at", "created"),
        json!({"object":"list","has_more":false,"data":rows}),
    )
    .query(&[("limit", "100")])
    .pagination(PaginationSpec::Stripe)
}

fn stripe_created(name: &str, table: EntityBlueprint, rows: Value) -> StreamBlueprint {
    stripe_list(name, table.cursor("created_at"), rows)
}

// Stripe settles most balance transactions within days, but account reserves and some
// countries hold funds for weeks. Every other Stripe object is read in full each sync.
const DEFAULT_BALANCE_LOOKBACK_DAYS: u64 = 90;

pub(super) fn stripe() -> ErdBlueprint {
    stripe_with_lookback(DEFAULT_BALANCE_LOOKBACK_DAYS)
}

impl ErdBlueprint {
    pub(crate) const MAX_BALANCE_LOOKBACK_DAYS: u64 = 3650;

    /// The Stripe pack with `balance_transactions` revisiting the last `days` days
    /// (`1..=3650`) instead of the default 90. A wider sweep over an existing database
    /// merges late settlements in place.
    pub fn stripe_with_balance_lookback_days(days: u64) -> Result<ErdBlueprint> {
        if !(1..=Self::MAX_BALANCE_LOOKBACK_DAYS).contains(&days) {
            return Err(Invalid("Stripe balance lookback must be 1 to 3650 days"));
        }
        Ok(stripe_with_lookback(days))
    }

    /// Read-only DuckDB SQL with one row per financial object type: `object_type`,
    /// `unresolved_count` and `oldest_created_at` (`NULL` when nothing is unresolved).
    ///
    /// Unresolved means pending settlement: a later sync can still change the object. A
    /// balance transaction is pending until `available`, a payout until `paid`,
    /// `canceled` or `failed`, and a dispute until `won`, `lost` or `warning_closed`. A
    /// terminal failure is converged, so an old failed payout never holds
    /// `oldest_created_at` back. A missing status is pending.
    pub fn stripe_unresolved_financial_objects_sql(source_schema: &str) -> String {
        let schema = format!("\"{}\"", source_schema.replace('"', "\"\""));
        Self::stripe_unresolved_queries(&schema)
            .map(|(_, sql)| {
                format!("SELECT object_type, unresolved_count, oldest_created_at FROM ({sql})")
            })
            .join(" UNION ALL ")
    }

    pub(crate) fn stripe_unresolved_queries(schema: &str) -> [(&'static str, String); 3] {
        [
            (
                "balance_transactions",
                "status IS DISTINCT FROM 'available'",
            ),
            (
                "payouts",
                "(status IS NULL OR status NOT IN ('paid', 'canceled', 'failed'))",
            ),
            (
                "disputes",
                "(status IS NULL OR status NOT IN ('won', 'lost', 'warning_closed'))",
            ),
        ]
        .map(|(table, unresolved)| {
            // Missing statuses remain unresolved for reporting, but cannot widen a request.
            let pending = if table == "balance_transactions" {
                "min(created_at) FILTER (WHERE status = 'pending')"
            } else {
                "NULL::TIMESTAMPTZ"
            };
            (
                table,
                format!(
                    "SELECT '{table}' AS object_type, count(*) AS unresolved_count, \
                 min(created_at) AS oldest_created_at, {pending} AS oldest_pending_created_at FROM {schema}.\"{table}\" WHERE {unresolved}"
                ),
            )
        })
    }
}

fn stripe_with_lookback(lookback_days: u64) -> ErdBlueprint {
    let customers = stripe_created(
        "customers",
        projected(
            "customer",
            "One Stripe customer",
            &["id"],
            &[
                col("id", Varchar),
                col("email", Varchar),
                col("name", Varchar),
                col("currency", Varchar),
                col("description", Varchar),
                col("balance", Bigint),
                col("delinquent", Boolean),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .pii(&["email", "name"])
        .deletes("List results omit deleted customers. Retain the last observation."),
        json!([{"id":"cus_demo","email":null,"name":null,"currency":"usd","description":"Standard",
               "balance":0,"delinquent":false,"created":1735689600,"metadata":{"segment":"starter"}}]),
    );
    let products = stripe_list(
        "products",
        projected(
            "product",
            "One catalog product",
            &["id"],
            &[
                col("id", Varchar),
                col("name", Varchar),
                col("description", Varchar),
                col("active", Boolean),
                ("created", "created_at", Timestamptz),
                ("updated", "updated_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .alias("updated_at", "updated"),
        json!([{"id":"prod_demo","name":"Monthly plan","description":"Standard tier","active":true,
               "created":1735689600,"updated":1735776000,"metadata":{}}]),
    );
    let prices = stripe_list(
        "prices",
        projected(
            "price",
            "One price for a product",
            &["id"],
            &[
                col("id", Varchar),
                ("product", "product_id", Varchar),
                col("active", Boolean),
                col("currency", Varchar),
                col("unit_amount", Bigint),
                ("type", "price_type", Varchar),
                col("billing_scheme", Varchar),
                ("recurring.interval", "recurring_interval", Varchar),
                (
                    "recurring.interval_count",
                    "recurring_interval_count",
                    Bigint,
                ),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .fk("product_id", "products.id")
        .alias("price_type", "type"),
        json!([{"id":"price_demo","product":"prod_demo","active":true,"currency":"usd",
               "unit_amount":900,"type":"recurring","billing_scheme":"per_unit",
               "recurring":{"interval":"month","interval_count":1},"created":1735689600,"metadata":{}}]),
    );
    let balance_transactions = stripe_created(
        "balance_transactions",
        projected(
            "balance_transaction",
            "One movement in the Stripe balance",
            &["id"],
            &[
                col("id", Varchar),
                col("source", Varchar),
                ("type", "txn_type", Varchar),
                col("status", Varchar),
                col("currency", Varchar),
                col("amount", Bigint),
                col("fee", Bigint),
                col("net", Bigint),
                col("reporting_category", Varchar),
                col("description", Varchar),
                ("created", "created_at", Timestamptz),
                col("available_on", Timestamptz),
            ],
        )
        .alias("txn_type", "type")
        .deletes(&format!(
            "Revisit transactions created in the last {lookback_days} days so pending funds converge to available. Widen to the oldest pending balance transaction, up to 3650 days before the newest transaction."
        )),
        json!([{"id":"txn_demo","source":"ch_demo","type":"charge","status":"available","currency":"usd",
               "amount":900,"fee":56,"net":844,"reporting_category":"charge","description":"Subscription",
               "created":1735776000,"available_on":1735948800,"fee_details":[
                    {"amount":56,"currency":"usd","type":"stripe_fee","description":"Processing","application":null}]},
               {"id":"txn_refund","source":"re_demo","type":"refund","status":"available","currency":"usd",
                "amount":-100,"fee":0,"net":-100,"reporting_category":"refund","description":"Partial refund",
                "created":1735862400,"available_on":1735948800,"fee_details":[]},
               {"id":"txn_payout","source":"po_demo","type":"payout","status":"available","currency":"usd",
                "amount":-744,"fee":0,"net":-744,"reporting_category":"payout","description":"Payout",
                "created":1736121600,"available_on":1736121600,"fee_details":[]}]),
    )
    .incremental(IncrementalSpec {
        lookback_seconds: lookback_days * 86_400,
        ..since("created", "created[gte]", CursorFormat::EpochSeconds)
    })
    .child(
        "fee_details",
        "balance_transaction_id",
        projected(
            "fee",
            "One fee position within a balance transaction",
            &["balance_transaction_id", "_archway_array_index"],
            &[
                col("amount", Bigint),
                col("currency", Varchar),
                ("type", "fee_type", Varchar),
                col("description", Varchar),
                col("application", Varchar),
            ],
        )
        .table("balance_transaction_fees")
        .types(&[("balance_transaction_id", Varchar)])
        .alias("fee_type", "type")
        .alias("_archway_array_index", "index")
        .deletes("Replace the fee positions of each returned balance transaction."),
    );
    let payment_intents = stripe_created(
        "payment_intents",
        projected(
            "payment_intent",
            "One payment intent",
            &["id"],
            &[
                col("id", Varchar),
                ("customer", "customer_id", Varchar),
                col("amount", Bigint),
                col("amount_received", Bigint),
                col("currency", Varchar),
                col("status", Varchar),
                col("capture_method", Varchar),
                col("description", Varchar),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .fk("customer_id", "customers.id"),
        json!([{"id":"pi_demo","customer":"cus_demo","amount":900,"amount_received":900,"currency":"usd",
               "status":"succeeded","capture_method":"automatic","description":"Subscription",
               "created":1735776000,"metadata":{}}]),
    );
    let charges = stripe_created(
        "charges",
        projected(
            "charge",
            "One charge attempt",
            &["id"],
            &[
                col("id", Varchar),
                ("customer", "customer_id", Varchar),
                ("payment_intent", "payment_intent_id", Varchar),
                ("balance_transaction", "balance_transaction_id", Varchar),
                ("invoice", "invoice_id", Varchar),
                col("amount", Bigint),
                col("amount_refunded", Bigint),
                col("currency", Varchar),
                col("status", Varchar),
                col("paid", Boolean),
                col("captured", Boolean),
                col("refunded", Boolean),
                col("failure_code", Varchar),
                col("failure_message", Varchar),
                col("description", Varchar),
                // fivetran/stripe filters on the boolean `livemode` of charges.
                col("livemode", Boolean),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .fk("customer_id", "customers.id")
        .fk("payment_intent_id", "payment_intents.id")
        .fk("balance_transaction_id", "balance_transactions.id")
        .fk("invoice_id", "invoices.id")
        .deletes("Keep refunded charges and their refunded amount."),
        json!([{"id":"ch_demo","customer":"cus_demo","payment_intent":"pi_demo","balance_transaction":"txn_demo",
               "invoice":"in_demo","amount":900,"amount_refunded":100,"currency":"usd","status":"succeeded",
               "paid":true,"captured":true,"refunded":false,"failure_code":null,"failure_message":null,
               "description":"Subscription","livemode":true,"created":1735776000,"metadata":{}}]),
    );
    let refunds = stripe_created(
        "refunds",
        projected(
            "refund",
            "One refund against a charge",
            &["id"],
            &[
                col("id", Varchar),
                ("charge", "charge_id", Varchar),
                ("payment_intent", "payment_intent_id", Varchar),
                ("balance_transaction", "balance_transaction_id", Varchar),
                col("amount", Bigint),
                col("currency", Varchar),
                col("status", Varchar),
                col("reason", Varchar),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .fk("charge_id", "charges.id")
        .fk("payment_intent_id", "payment_intents.id")
        .fk("balance_transaction_id", "balance_transactions.id")
        .deletes("Read in full every sync, so pending refunds converge to succeeded or failed."),
        json!([{"id":"re_demo","charge":"ch_demo","payment_intent":"pi_demo","balance_transaction":"txn_refund",
               "amount":100,"currency":"usd","status":"succeeded","reason":"requested_by_customer",
               "created":1735862400,"metadata":{}}]),
    );
    let payouts = stripe_created(
        "payouts",
        projected(
            "payout",
            "One payout from the Stripe balance",
            &["id"],
            &[
                col("id", Varchar),
                ("balance_transaction", "balance_transaction_id", Varchar),
                col("amount", Bigint),
                col("currency", Varchar),
                col("status", Varchar),
                ("type", "payout_type", Varchar),
                col("method", Varchar),
                col("automatic", Boolean),
                col("arrival_date", Timestamptz),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .fk("balance_transaction_id", "balance_transactions.id")
        .alias("payout_type", "type")
        .deletes("Read in full every sync, so in-transit payouts converge to paid or failed."),
        json!([{"id":"po_demo","balance_transaction":"txn_payout","amount":744,"currency":"usd",
               "status":"paid","type":"bank_account","method":"standard","automatic":true,
               "arrival_date":1736294400,"created":1736121600,"metadata":{}}]),
    );
    let disputes = stripe_created(
        "disputes",
        projected(
            "dispute",
            "One dispute against a charge",
            &["id"],
            &[
                col("id", Varchar),
                ("charge", "charge_id", Varchar),
                ("payment_intent", "payment_intent_id", Varchar),
                col("amount", Bigint),
                col("currency", Varchar),
                col("status", Varchar),
                col("reason", Varchar),
                col("is_charge_refundable", Boolean),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .fk("charge_id", "charges.id")
        .fk("payment_intent_id", "payment_intents.id")
        .deletes(
            "Read in full every sync, so a dispute won or lost months after creation converges by id.",
        ),
        json!([{"id":"dp_demo","charge":"ch_demo","payment_intent":"pi_demo","amount":800,"currency":"usd",
               "status":"won","reason":"duplicate","is_charge_refundable":true,"created":1736380800,"metadata":{}}]),
    );
    let invoices = stripe_created(
        "invoices",
        projected(
            "invoice",
            "One invoice",
            &["id"],
            &[
                col("id", Varchar),
                ("customer", "customer_id", Varchar),
                ("subscription", "subscription_id", Varchar),
                ("charge", "charge_id", Varchar),
                ("payment_intent", "payment_intent_id", Varchar),
                col("number", Varchar),
                col("status", Varchar),
                col("billing_reason", Varchar),
                col("collection_method", Varchar),
                col("currency", Varchar),
                col("subtotal", Bigint),
                col("tax", Bigint),
                col("total", Bigint),
                col("amount_due", Bigint),
                col("amount_paid", Bigint),
                col("amount_remaining", Bigint),
                col("attempt_count", Bigint),
                col("attempted", Boolean),
                col("paid", Boolean),
                col("period_start", Timestamptz),
                col("period_end", Timestamptz),
                col("due_date", Timestamptz),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .fk("customer_id", "customers.id")
        .fk("subscription_id", "subscriptions.id")
        .fk("charge_id", "charges.id")
        .fk("payment_intent_id", "payment_intents.id")
        .deletes("Preserve void invoices by status. Deleted drafts have no list tombstone."),
        json!([{"id":"in_demo","customer":"cus_demo","subscription":"sub_demo","charge":"ch_demo",
               "payment_intent":"pi_demo","number":"INV-001","status":"paid","billing_reason":"subscription_create",
               "collection_method":"charge_automatically","currency":"usd","subtotal":900,"tax":0,
               "total":900,"amount_due":900,"amount_paid":900,"amount_remaining":0,"attempt_count":1,
               "attempted":true,"paid":true,"period_start":1735776000,"period_end":1738454400,
               "due_date":null,"created":1735776000,"metadata":{}}]),
    );
    let line = |index, amount| {
        json!({"id":format!("il_{index}"),"type":"subscription","description":"Monthly plan",
               "amount":amount,"currency":"usd","price":{"id":"price_demo"},"quantity":1,
               "proration":false,"discountable":true,"period":{"start":1735776000,"end":1738454400}})
    };
    let mut invoice_lines = stream(
        "invoice_line_items",
        "/v1/invoices/{invoice_id}/lines",
        "data",
        projected(
            "invoice_line_item",
            "One line within an invoice",
            &["invoice_id", "id"],
            &[
                col("id", Varchar),
                ("type", "line_type", Varchar),
                col("description", Varchar),
                col("amount", Bigint),
                col("currency", Varchar),
                ("price.id", "price_id", Varchar),
                col("quantity", Bigint),
                col("proration", Boolean),
                col("discountable", Boolean),
                ("period.start", "period_start", Timestamptz),
                ("period.end", "period_end", Timestamptz),
            ],
        )
        .types(&[("invoice_id", Varchar)])
        .fk("invoice_id", "invoices.id")
        .fk("price_id", "prices.id")
        .alias("id", "unique_id")
        .alias("line_type", "type"),
        json!({"object":"list","has_more":true,"data":(1..=10).map(|i| line(i, 80)).collect::<Vec<_>>() }),
    )
    .parent(parent_id("invoices", "invoice_id"))
    .query(&[("limit", "100")])
    .pagination(PaginationSpec::Stripe);
    invoice_lines.spec.max_pages = 10_000;
    invoice_lines
        .pages
        .push(json!({"object":"list","has_more":false,"data":[line(11, 100)]}));
    let subscriptions = stripe_created(
        "subscriptions",
        projected(
            "subscription_history",
            "Latest observation of a subscription",
            &["id"],
            &[
                col("id", Varchar),
                ("customer", "customer_id", Varchar),
                col("status", Varchar),
                col("currency", Varchar),
                col("collection_method", Varchar),
                col("cancel_at_period_end", Boolean),
                col("current_period_start", Timestamptz),
                col("current_period_end", Timestamptz),
                col("start_date", Timestamptz),
                col("ended_at", Timestamptz),
                col("canceled_at", Timestamptz),
                col("trial_start", Timestamptz),
                col("trial_end", Timestamptz),
                col("livemode", Boolean),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .fk("customer_id", "customers.id")
        .deletes("Include canceled subscriptions and retain their final status when observed."),
        json!([{"id":"sub_demo","customer":"cus_demo","status":"active","currency":"usd",
               "collection_method":"charge_automatically","cancel_at_period_end":false,
               "current_period_start":1735776000,"current_period_end":1738454400,
               "start_date":1735776000,"ended_at":null,"canceled_at":null,"trial_start":null,
               "trial_end":null,"livemode":true,"created":1735776000,"metadata":{}}]),
    )
    .query(&[("status", "all"), ("limit", "100")]);
    let mut subscription_items = stripe_list(
        "subscription_items",
        projected(
            "subscription_item",
            "One item within a subscription",
            &["subscription_id", "id"],
            &[
                col("id", Varchar),
                ("price.id", "price_id", Varchar),
                col("quantity", Bigint),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .types(&[("subscription_id", Varchar)])
        .fk("subscription_id", "subscriptions.id")
        .fk("price_id", "prices.id")
        .alias("price_id", "plan_id"),
        json!([{"id":"si_demo","subscription":"sub_demo","price":{"id":"price_demo"},
               "quantity":1,"created":1735776000,"metadata":{}}]),
    )
    .parent(parent_id("subscriptions", "subscription_id"))
    .query(&[("subscription", "{subscription_id}"), ("limit", "100")]);
    subscription_items.spec.max_pages = 10_000;
    let credit_notes = stripe_created(
        "credit_notes",
        projected(
            "credit_note",
            "One credit note against an invoice",
            &["id"],
            &[
                col("id", Varchar),
                ("customer", "customer_id", Varchar),
                ("invoice", "invoice_id", Varchar),
                ("refund", "refund_id", Varchar),
                col("number", Varchar),
                col("status", Varchar),
                ("type", "credit_note_type", Varchar),
                col("reason", Varchar),
                col("currency", Varchar),
                col("amount", Bigint),
                col("subtotal", Bigint),
                ("created", "created_at", Timestamptz),
                col("metadata", Json),
            ],
        )
        .fk("customer_id", "customers.id")
        .fk("invoice_id", "invoices.id")
        .fk("refund_id", "refunds.id")
        .alias("credit_note_type", "type")
        .deletes("Read in full every sync, so voided credit notes converge by status."),
        json!([{"id":"cn_demo","customer":"cus_demo","invoice":"in_demo","refund":"re_demo",
               "number":"CN-001","status":"issued","type":"post_payment","reason":"order_change",
               "currency":"usd","amount":100,"subtotal":100,"created":1735862400,"metadata":{}}]),
    );
    blueprint(
        "stripe",
        "https://api.stripe.com",
        "https://fivetran.com/docs/connectors/applications/stripe/connector-schema.md",
        bearer("STRIPE_API_KEY"),
        vec![
            customers, products, prices, balance_transactions, payment_intents, charges, refunds,
            payouts, disputes, invoices, invoice_lines, subscriptions, subscription_items, credit_notes,
        ],
        vec![
            improvement(
                "Filtering mutable Stripe objects by creation time",
                "Invoice and subscription records include status and line items that can change after creation.",
                &format!(
                    "Archway merges mutable objects and their items on every sync to capture later payments, refunds and cancellations. Only balance_transactions uses created[gte], with a {lookback_days}-day lookback extended automatically for pending balance transactions."
                ),
            ),
            improvement(
                "Wide billing records",
                "CHARGE flattens billing details and shipping fields alongside payment amounts.",
                "Project payment amounts and accounting keys. Keep billing and shipping addresses in raw JSON.",
            ),
            improvement(
                "Coupled invoice tables",
                "Fivetran groups invoice, discount, tax, product and price tables for selection.",
                "Page through each invoice's lines and join prices and products by ID.",
            ),
        ],
    )
    .headers(&[("Stripe-Version", "2024-10-28.acacia")])
}

fn recharge_list(name: &str, table: EntityBlueprint, row: Value) -> StreamBlueprint {
    let resource = if name == "one_times" {
        "onetimes"
    } else {
        name
    };
    stream(
        name,
        &format!("/{resource}"),
        resource,
        table.cursor("updated_at"),
        json!({(resource):[row],"next_cursor":null}),
    )
    .query(&[("limit", "250")])
    .pagination(PaginationSpec::Cursor {
        next_path: "next_cursor".into(),
        param: "cursor".into(),
        location: CursorLocation::QueryParam,
        omit_incremental_on_next_page: true,
    })
    .incremental(since("updated_at", "updated_at_min", CursorFormat::Iso8601))
}

fn recharge_lines(parent: &str, fk: &str, extra: &[Column<'_>]) -> EntityBlueprint {
    let mut columns = vec![
        col("purchase_item_id", Bigint),
        col("title", Varchar),
        col("variant_title", Varchar),
        col("sku", Varchar),
        col("quantity", Bigint),
        col("unit_price", Decimal),
        col("total_price", Decimal),
        col("properties", Json),
    ];
    columns.extend_from_slice(extra);
    projected(
        &format!("{parent}_line_item"),
        &format!("One line position within the parent {parent}"),
        &[fk, "_archway_array_index"],
        &columns,
    )
    .table(&format!("{parent}_line_items"))
    .types(&[(fk, Bigint)])
    .alias("_archway_array_index", "index")
    .deletes("Replace the line positions of each returned parent, including reordered items.")
}

pub(super) fn recharge() -> ErdBlueprint {
    let customers = recharge_list(
        "customers",
        projected(
            "customer",
            "One Recharge customer",
            &["id"],
            &[
                col("id", Bigint),
                col("email", Varchar),
                col("first_name", Varchar),
                col("last_name", Varchar),
                (
                    "external_customer_id.ecommerce",
                    "external_customer_id",
                    Varchar,
                ),
                col("hash", Varchar),
                col("subscriptions_active_count", Bigint),
                col("subscriptions_total_count", Bigint),
                col("created_at", Timestamptz),
                col("updated_at", Timestamptz),
            ],
        )
        .pii(&["email", "first_name", "last_name"])
        .deletes("A missing customer remains stored until an explicit erasure."),
        json!({"id":401,"email":null,"first_name":null,"last_name":null,
               "external_customer_id":{"ecommerce":"501"},"hash":null,
               "subscriptions_active_count":1,"subscriptions_total_count":1,
               "created_at":"2025-01-01T00:00:00Z","updated_at":"2025-01-02T00:00:00Z"}),
    );
    let addresses = recharge_list(
        "addresses",
        projected(
            "address",
            "One customer address",
            &["id"],
            &[
                col("id", Bigint),
                col("customer_id", Bigint),
                col("city", Varchar),
                col("province", Varchar),
                col("country_code", Varchar),
                col("zip", Varchar),
                col("created_at", Timestamptz),
                col("updated_at", Timestamptz),
            ],
        )
        .fk("customer_id", "customers.id"),
        json!({"id":404,"customer_id":401,"city":null,"province":null,"country_code":"US","zip":"00000",
               "created_at":"2025-01-01T00:00:00Z","updated_at":"2025-01-02T00:00:00Z"}),
    );
    let subscriptions = recharge_list(
        "subscriptions",
        projected(
            "subscription",
            "Current state of one recurring purchase",
            &["id"],
            &[
                col("id", Bigint),
                col("customer_id", Bigint),
                col("address_id", Bigint),
                col("status", Varchar),
                col("sku", Varchar),
                col("product_title", Varchar),
                col("variant_title", Varchar),
                (
                    "external_product_id.ecommerce",
                    "external_product_id",
                    Varchar,
                ),
                (
                    "external_variant_id.ecommerce",
                    "external_variant_id",
                    Varchar,
                ),
                col("price", Decimal),
                col("quantity", Bigint),
                col("order_interval_frequency", Bigint),
                col("order_interval_unit", Varchar),
                col("charge_interval_frequency", Bigint),
                col("next_charge_scheduled_at", Date),
                col("cancelled_at", Timestamptz),
                col("cancellation_reason", Varchar),
                col("properties", Json),
                col("created_at", Timestamptz),
                col("updated_at", Timestamptz),
            ],
        )
        .fk("customer_id", "customers.id")
        .fk("address_id", "addresses.id")
        .deletes(
            "Keep canceled subscriptions by status. Physical deletions require reconciliation.",
        ),
        json!({"id":402,"customer_id":401,"address_id":404,"status":"active","sku":"SUB",
               "product_title":"Monthly box","variant_title":"Blue","external_product_id":{"ecommerce":"502"},
               "external_variant_id":{"ecommerce":"503"},"price":"9.00","quantity":1,
               "order_interval_frequency":"1","order_interval_unit":"month","charge_interval_frequency":1,
               "next_charge_scheduled_at":"2026-02-01","cancelled_at":null,"cancellation_reason":null,
               "properties":[{"name":"color","value":"blue"}],"created_at":"2025-01-02T00:00:00Z",
               "updated_at":"2025-01-03T00:00:00Z"}),
    );
    let line = json!({"purchase_item_id":402,"purchase_item_type":"subscription","title":"Monthly box",
                     "variant_title":"Blue","sku":"SUB","quantity":1,"unit_price":"9.00",
                     "total_price":"9.00","taxable":true,"properties":[{"name":"color","value":"blue"}]});
    let charges = recharge_list(
        "charges",
        projected(
            "charge",
            "One scheduled or processed charge",
            &["id"],
            &[
                col("id", Bigint),
                ("customer.id", "customer_id", Bigint),
                col("address_id", Bigint),
                ("external_order_id.ecommerce", "external_order_id", Varchar),
                col("status", Varchar),
                ("type", "charge_type", Varchar),
                col("currency", Varchar),
                col("subtotal_price", Decimal),
                col("total_discounts", Decimal),
                col("total_tax", Decimal),
                col("total_refunds", Decimal),
                col("total_price", Decimal),
                col("scheduled_at", Date),
                col("processed_at", Timestamptz),
                col("created_at", Timestamptz),
                col("updated_at", Timestamptz),
            ],
        )
        .fk("customer_id", "customers.id")
        .fk("address_id", "addresses.id")
        .alias("charge_type", "type")
        .deletes("Update charge status on replay. Absence does not imply deletion."),
        json!({"id":403,"customer":{"id":401},"address_id":404,"external_order_id":{"ecommerce":"504"},
               "status":"success","type":"recurring","currency":"USD","subtotal_price":"9.00",
               "total_discounts":"0.00","total_tax":"0.00","total_refunds":"0.00","total_price":"9.00",
               "scheduled_at":"2026-01-15","processed_at":"2026-01-15T01:00:00+00:00",
               "created_at":"2026-01-15T00:00:00Z","updated_at":"2026-01-16T00:00:00+00:00","line_items":[line]}),
    )
    .child(
        "line_items",
        "charge_id",
        recharge_lines("charge", "charge_id", &[col("purchase_item_type", Varchar), col("taxable", Boolean)]),
    );
    let orders = recharge_list(
        "orders",
        projected(
            "order",
            "One order resulting from a charge",
            &["id"],
            &[
                col("id", Bigint),
                ("customer.id", "customer_id", Bigint),
                col("address_id", Bigint),
                ("charge.id", "charge_id", Bigint),
                ("external_order_id.ecommerce", "external_order_id", Varchar),
                col("status", Varchar),
                ("type", "order_type", Varchar),
                col("currency", Varchar),
                col("subtotal_price", Decimal),
                col("total_discounts", Decimal),
                col("total_tax", Decimal),
                col("total_price", Decimal),
                col("scheduled_at", Date),
                col("processed_at", Timestamptz),
                col("created_at", Timestamptz),
                col("updated_at", Timestamptz),
            ],
        )
        .fk("customer_id", "customers.id")
        .fk("address_id", "addresses.id")
        .fk("charge_id", "charges.id")
        .alias("order_type", "type"),
        json!({"id":405,"customer":{"id":401},"address_id":404,"charge":{"id":403},
               "external_order_id":{"ecommerce":"504"},"status":"success","type":"recurring","currency":"USD",
               "subtotal_price":"9.00","total_discounts":"0.00","total_tax":"0.00","total_price":"9.00",
               "scheduled_at":"2026-01-15T00:00:00","processed_at":"2026-01-15T01:00:00",
               "created_at":"2026-01-15T01:00:00+00:00","updated_at":"2026-01-16T00:00:00","line_items":[line]}),
    )
    .child("line_items", "order_id", recharge_lines("order", "order_id", &[]));
    let discounts = recharge_list(
        "discounts",
        projected(
            "discount",
            "One discount code",
            &["id"],
            &[
                col("id", Bigint),
                col("code", Varchar),
                col("status", Varchar),
                col("value", Decimal),
                col("value_type", Varchar),
                (
                    "applies_to.purchase_item_type",
                    "applies_to_product_type",
                    Varchar,
                ),
                col("usage_limits", Json),
                col("times_used", Bigint),
                col("starts_at", Timestamptz),
                col("ends_at", Timestamptz),
                col("created_at", Timestamptz),
                col("updated_at", Timestamptz),
            ],
        ),
        json!({"id":406,"code":"SPRING","status":"enabled","value":"12.50","value_type":"percent",
               "applies_to":{"purchase_item_type":"SUBSCRIPTION"},"usage_limits":{"one_application_per_customer":true},
               "times_used":0,"starts_at":"2025-03-01T00:00:00Z","ends_at":"2025-04-01T00:00:00Z",
               "created_at":"2025-01-03T00:00:00Z","updated_at":"2025-01-04T00:00:00Z"}),
    );
    let one_times = recharge_list(
        "one_times",
        projected(
            "one_time",
            "One nonrecurring purchase",
            &["id"],
            &[
                col("id", Bigint),
                col("customer_id", Bigint),
                col("address_id", Bigint),
                col("sku", Varchar),
                col("product_title", Varchar),
                col("variant_title", Varchar),
                col("price", Decimal),
                col("quantity", Bigint),
                col("next_charge_scheduled_at", Date),
                col("properties", Json),
                col("created_at", Timestamptz),
                col("updated_at", Timestamptz),
            ],
        )
        .fk("customer_id", "customers.id")
        .fk("address_id", "addresses.id"),
        json!({"id":407,"customer_id":401,"address_id":404,"sku":"ADD","product_title":"Add-on",
               "variant_title":"Small","price":"2.7500","quantity":2,"next_charge_scheduled_at":"2026-02-01T00:00:00",
               "properties":[],"created_at":"2025-01-03T00:00:00Z","updated_at":"2025-01-04T00:00:00Z"}),
    );
    blueprint(
        "recharge",
        "https://api.rechargeapps.com",
        "https://fivetran.com/docs/connectors/applications/recharge/connector-schema.md",
        AuthSpec::ApiKeyHeader {
            header: "X-Recharge-Access-Token".into(),
            env: "RECHARGE_ACCESS_TOKEN".into(),
            prefix: None,
        },
        vec![customers, addresses, subscriptions, charges, orders, discounts, one_times],
        vec![
            improvement(
                "Property columns per merchant",
                "SUBSCRIPTION and CHARGE_LINE_ITEM define open-ended property columns.",
                "Store property arrays as JSON so new merchant properties preserve the table schema.",
            ),
            improvement(
                "Address duplication on charges",
                "CHARGE includes separate billing and shipping names, telephone numbers and address columns.",
                "Join charges to customers and addresses by ID. Keep street addresses in raw JSON.",
            ),
        ],
    )
    .headers(&[("X-Recharge-Version", "2021-11")])
}
