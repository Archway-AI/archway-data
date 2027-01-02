//! `data_commerce_metrics`: exact, read-only Shopify commerce metrics for agents.
//!
//! The canonical SQL reproduces `fct_shopify_financial_events` (the certified event-based
//! Shopify accounting of `examples/dbt_commerce_smoke`) directly over a connector's raw
//! `src_*` tables: sales book on `coalesce(processed_at, created_at)`, refunds on their
//! own `coalesce(processed_at, created_at)`, quantity edits on `updated_at`; test orders
//! are excluded and gift cards never count as merchandise. Events are grouped strictly by
//! `(event_date, currency)` (or by `currency` for a summary): amounts in different
//! currencies are never added together. Every amount is a `DECIMAL(18,4)` rendered as an
//! exact decimal string, so no value ever passes through a JSON float.
//!
//! Meta Ads and Google Ads spend is blended only when every account of the ad source
//! reports the same, known currency; any account with a null or blank currency, or two
//! distinct currencies, keeps the whole source out (`ad_blending_skipped`). Rows are the
//! FULL OUTER union of `(event_date, currency)` over Shopify events and blended ad
//! days, as in `fct_daily_commerce`, so the daily rows of a currency always sum to its
//! summary row. Each database is its own DuckDB file, so the union is taken here, and
//! `sql_provenance` returns every query that ran with its bound parameters plus the
//! blending formula.
//!
//! Precision: Shopify amounts are `DECIMAL(18,4)` and ad spend is exact (Meta decimal
//! spend, Google Ads integer `cost_micros`), so every total and `mer` is exact. Google
//! Ads `conversions_value` is a `DOUBLE` upstream; it is cast to `DECIMAL(18,4)` per row,
//! so `attributed_ad_revenue` and `blended_roas` carry that column's precision whenever
//! a Google Ads source is blended. The response says so in `approximate_source_fields`.
//!
//! Every database is opened `READ_ONLY` through the same pinned, symlink-refusing path
//! as `data_query_analytics`, and the ledger only through [`SyncLedger::open_read_only`].

use std::collections::{BTreeMap, BTreeSet};

use archway_data_core::{parse_iana_timezone, scrub_str};
use archway_data_engine::sql_guard::{Dialect as SqlDialect, validate_readonly_query};
use archway_data_ledger::{LEDGER_FILENAME, SyncLedger};
use archway_data_manifest::{ConnectorSpec, StoreManifest, is_safe_identifier};
use chrono::{DateTime, NaiveDate, Offset, TimeZone};
use duckdb::Connection;
use duckdb::types::Value as DuckValue;
use serde_json::{Map, Value, json};

use crate::AGENT_SURFACE_CONTRACT;
use crate::query::{RAW_TARGET_PREFIX, Watchdog, driver_error, open_readonly, resolve_target};
use crate::tools::{Args, FrameBudget, ToolError};

/// Result document schema.
pub(crate) const COMMERCE_METRICS_SCHEMA: &str = "archway.commerce-metrics/1";
/// The accounting contract every row follows.
pub(crate) const ACCOUNTING_CONTRACT: &str = "event_date_decimal_18_4";
/// Provider of the Shopify connectors this tool reads.
const SHOPIFY_PROVIDER: &str = "shopify";
/// Raw tables the canonical SQL reads.
const SHOPIFY_TABLES: &[&str] = &[
    "orders",
    "order_line_items",
    "refunds",
    "order_line_refunds",
    "refund_shipping_lines",
    "order_adjustments",
];
/// Money columns of every row, in output order.
const MONEY_COLUMNS: &[&str] = &[
    "gross_sales",
    "discounts",
    "returns",
    "return_fees",
    "order_edit_adjustment",
    "net_sales",
    "gift_card_sales",
    "shipping",
    "taxes",
    "refund_discrepancy",
    "other_adjustments",
    "total_sales",
];
/// Columns every row carries that are exact whatever ad source is blended.
const EXACT_BLEND_COLUMNS: &[&str] = &["order_count", "refund_count", "ad_spend", "mer"];
/// Columns that include Google Ads `conversions_value` once a Google Ads source blends.
const REVENUE_COLUMNS: &[&str] = &["attributed_ad_revenue", "blended_roas"];
/// The one upstream column that is not an exact integer or decimal.
const GOOGLE_ADS_DOUBLE: &str = "google_ads.conversions_value";
const GOOGLE_ADS_PROVIDER: &str = "google_ads";
/// Catalog probe run against every database before its tables are read.
const TABLE_CHECK_SQL: &str =
    "SELECT table_name FROM information_schema.tables WHERE table_schema = ?";
/// First second after the store calendar (`2101-01-01T00:00:00Z`).
const CALENDAR_END: i64 = 4_133_980_800;
/// Sampling step used to find UTC offset transitions (6 hours).
const OFFSET_STEP: i64 = 6 * 3600;

/// Input schema of `data_commerce_metrics`.
pub(crate) fn descriptor() -> Value {
    let date = |what: &str| json!({"type": "string", "pattern": "^\\d{4}-\\d{2}-\\d{2}$", "description": format!("{what} event date (YYYY-MM-DD, store calendar), inclusive.")});
    json!({
        "name": "data_commerce_metrics",
        "description": "Read-only exact Shopify commerce metrics (archway.commerce-metrics/1, accounting contract event_date_decimal_18_4). Reproduces the certified event-based accounting over the raw Shopify tables: sales on their processed date, refunds on their own processed date, test orders excluded, gift cards never merchandise. Rows are grouped strictly by (event_date, currency), or by currency for granularity \"summary\"; currencies are never summed together. Money is exact DECIMAL(18,4) strings. Meta/Google Ads spend, blended ROAS and MER are added only in the ad accounts' currency, and only when every account of the ad source reports that one currency (otherwise ad_blending_skipped). A day with ad spend and no Shopify event is its own row (has_shopify_events false), so daily rows sum to the summary. Precision: all totals, ad_spend and mer are exact; attributed_ad_revenue and blended_roas include Google Ads conversions_value, an upstream DOUBLE, when a Google Ads source is blended (approximate_source_fields). sql_provenance returns every query run (shopify_sql, meta_ads_sql, google_ads_sql) with its parameters and the blending formula; also returns the ledger's last parity status.",
        "inputSchema": {"type": "object", "properties": {
            "start_date": date("First"),
            "end_date": date("Last"),
            "currency": {"type": "string", "pattern": "^[A-Z]{3}$", "description": "Optional ISO 4217 currency filter, e.g. USD."},
            "granularity": {"type": "string", "enum": ["daily", "summary"], "description": "\"daily\" (default): one row per (event_date, currency); \"summary\": one total per currency across the range."},
            "shopify_connector": {"type": "string", "minLength": 1, "maxLength": 128, "description": "Shopify connector name (default: the single enabled shopify connector)."},
            "include_sql": {"type": "boolean", "description": "Return the exact read-only SQL and parameters used (default true)."}
        }, "additionalProperties": false}
    })
}

fn invalid(message: &str) -> ToolError {
    ToolError::new("invalid_arguments", message)
}

fn date_arg(args: &Args<'_>, key: &str) -> Result<Option<NaiveDate>, ToolError> {
    let Some(raw) = args.opt_str(key, 10)? else {
        return Ok(None);
    };
    let well_formed = raw.len() == 10
        && raw.bytes().enumerate().all(|(i, b)| {
            if i == 4 || i == 7 {
                b == b'-'
            } else {
                b.is_ascii_digit()
            }
        });
    well_formed
        .then(|| NaiveDate::parse_from_str(raw, "%Y-%m-%d").ok())
        .flatten()
        .map(Some)
        .ok_or_else(|| ToolError::new("invalid_arguments", format!("{key} must be YYYY-MM-DD")))
}

/// Validated request.
struct Request<'a> {
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
    currency: Option<&'a str>,
    summary: bool,
    connector: Option<&'a str>,
    include_sql: bool,
}

fn parse_request<'a>(arguments: &'a Value) -> Result<Request<'a>, ToolError> {
    let args = Args::new(
        arguments,
        &[
            "start_date",
            "end_date",
            "currency",
            "granularity",
            "shopify_connector",
            "include_sql",
        ],
    )?;
    let start = date_arg(&args, "start_date")?;
    let end = date_arg(&args, "end_date")?;
    if let (Some(s), Some(e)) = (start, end)
        && s > e
    {
        return Err(invalid("start_date must not be after end_date"));
    }
    let currency = args.opt_str("currency", 3)?;
    if currency.is_some_and(|c| ISO_4217_CODES.binary_search(&c).is_err()) {
        return Err(invalid(
            "currency must be an assigned 3-letter upper-case ISO 4217 code",
        ));
    }
    let summary = match args.opt_str("granularity", 16)? {
        None | Some("daily") => false,
        Some("summary") => true,
        Some(_) => return Err(invalid("granularity must be \"daily\" or \"summary\"")),
    };
    Ok(Request {
        start,
        end,
        currency,
        summary,
        connector: args.opt_str("shopify_connector", 128)?,
        include_sql: args.opt_bool("include_sql")?.unwrap_or(true),
    })
}

fn shopify_connector<'m>(
    manifest: &'m StoreManifest,
    name: Option<&str>,
) -> Result<&'m ConnectorSpec, ToolError> {
    if let Some(name) = name {
        let c = manifest.connector(name).ok_or_else(|| {
            ToolError::new(
                "unknown_connector",
                "connector is not declared in the pinned manifest",
            )
        })?;
        if c.provider != SHOPIFY_PROVIDER {
            return Err(ToolError::new(
                "not_shopify_connector",
                "shopify_connector must name a connector whose provider is \"shopify\"",
            ));
        }
        return Ok(c);
    }
    let mut found = manifest
        .connectors
        .iter()
        .filter(|c| c.enabled && c.provider == SHOPIFY_PROVIDER);
    match (found.next(), found.next()) {
        (Some(c), None) => Ok(c),
        (None, _) => Err(ToolError::new(
            "no_shopify_connector",
            "the pinned manifest has no enabled connector with provider \"shopify\"",
        )),
        (Some(_), Some(_)) => Err(ToolError::new(
            "ambiguous_shopify_connector",
            "several enabled shopify connectors are declared; pass shopify_connector",
        )),
    }
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The connector's raw schema, quoted. Refuses names the manifest would never produce.
fn raw_schema(connector: &ConnectorSpec) -> Result<String, ToolError> {
    if !is_safe_identifier(&connector.dataset_name) {
        return Err(ToolError::new(
            "target_unsupported",
            "connector dataset_name is not a safe identifier",
        ));
    }
    Ok(quote_ident(&connector.dataset_name))
}

/// `[start, stop)` UTC epoch-second intervals with their constant offset east of UTC,
/// covering 1970-01-01 to 2101-01-01 (the bundled DuckDB has no ICU time zones).
fn utc_offsets(timezone: &str) -> Result<Vec<(i64, i64, i32)>, ToolError> {
    let tz = parse_iana_timezone(timezone).map_err(|_| {
        ToolError::new(
            "manifest_invalid",
            "store_timezone is not a known IANA time zone",
        )
    })?;
    let offset = |t: i64| {
        DateTime::from_timestamp(t, 0).map_or(0, |at| {
            tz.offset_from_utc_datetime(&at.naive_utc())
                .fix()
                .local_minus_utc()
        })
    };
    let mut out = Vec::new();
    let (mut since, mut current) = (0i64, offset(0));
    let mut t = OFFSET_STEP;
    while t < CALENDAR_END {
        if offset(t) != current {
            // First second in (t - step, t] whose offset differs.
            let (mut lo, mut hi) = (t - OFFSET_STEP, t);
            while hi - lo > 1 {
                let mid = lo + (hi - lo) / 2;
                if offset(mid) == current {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            out.push((since, hi, current));
            since = hi;
            current = offset(hi);
        }
        t += OFFSET_STEP;
    }
    out.push((since, CALENDAR_END, current));
    Ok(out)
}

/// Canonical event-date expression and the join that supplies store offsets.
fn calendar(offsets: Option<&[(i64, i64, i32)]>) -> (String, String) {
    let Some(offsets) = offsets else {
        return (
            "CAST(epoch_ms(epoch_ms(e.event_at)) AS DATE)".into(),
            String::new(),
        );
    };
    let values = offsets
        .iter()
        .map(|(start, stop, east)| format!("({start}, {stop}, {east})"))
        .collect::<Vec<_>>()
        .join(", ");
    (
        "CAST(epoch_ms(epoch_ms(e.event_at) + 1000::BIGINT \
         * coalesce(tz.seconds_east, error('event outside the store calendar'))) AS DATE)"
            .into(),
        format!(
            " LEFT JOIN (VALUES {values}) AS tz(start_at, stop_at, seconds_east) \
             ON epoch_ms(e.event_at) >= tz.start_at * 1000::BIGINT \
             AND epoch_ms(e.event_at) < tz.stop_at * 1000::BIGINT"
        ),
    )
}

/// Date and currency filters as fixed SQL fragments plus their bound parameters.
fn filters(req: &Request<'_>, date_column: &str, with_currency: bool) -> (String, Vec<String>) {
    let mut clauses = Vec::new();
    let mut params = Vec::new();
    if let Some(start) = req.start {
        clauses.push(format!("{date_column} >= CAST(? AS DATE)"));
        params.push(start.to_string());
    }
    if let Some(end) = req.end {
        clauses.push(format!("{date_column} <= CAST(? AS DATE)"));
        params.push(end.to_string());
    }
    if with_currency && let Some(currency) = req.currency {
        clauses.push("currency = ?".into());
        params.push(currency.to_owned());
    }
    if clauses.is_empty() {
        (String::new(), params)
    } else {
        (format!(" WHERE {}", clauses.join(" AND ")), params)
    }
}

/// The canonical read-only metrics SQL over the raw schema `s` (already quoted).
fn metrics_sql(
    s: &str,
    offsets: Option<&[(i64, i64, i32)]>,
    req: &Request<'_>,
) -> (String, Vec<String>) {
    let (event_date, tz_join) = calendar(offsets);
    let (filter, params) = filters(req, "event_date", true);
    let (keys, group) = if req.summary {
        (
            "currency, min(event_date) AS first_event_date, max(event_date) AS last_event_date",
            "currency",
        )
    } else {
        ("event_date, currency", "event_date, currency")
    };
    let money = [
        ("gross_sales", "gross_sales"),
        ("discounts", "discounts"),
        ("returns", "merchandise_returns"),
        ("return_fees", "return_fees"),
        ("order_edit_adjustment", "order_edit_adjustment"),
        ("net_sales", "net_sales"),
        ("gift_card_sales", "gift_card_sales - gift_card_returns"),
        ("shipping", "shipping - shipping_refunds"),
        ("taxes", "taxes - tax_refunds"),
        ("refund_discrepancy", "refund_discrepancy"),
        ("other_adjustments", "other_adjustments"),
        ("total_sales", "total_sales"),
    ]
    .iter()
    .map(|(name, expr)| format!("CAST(coalesce(sum({expr}), 0) AS DECIMAL(18,4)) AS {name}"))
    .collect::<Vec<_>>()
    .join(", ");
    let sql = format!(
        "WITH orders AS (
    SELECT id, updated_at, coalesce(processed_at, created_at) AS processed_at,
           coalesce(test, false) AS test, currency,
           coalesce(taxes_included, false) AS taxes_included,
           coalesce(total_tax, 0) AS total_tax, coalesce(total_shipping_price, 0) AS shipping
    FROM {s}.\"orders\"
), order_lines AS (
    SELECT l.id, l.order_id, l.price, l.quantity,
           l.current_quantity - l.quantity AS edited_quantity_delta,
           coalesce(l.gift_card, false) AS is_gift_card,
           coalesce((SELECT sum(CAST(json_extract_string(d.value, '$.allocatedAmountSet.shopMoney.amount') AS DECIMAL(18,4)))
                     FROM json_each(l.discount_allocations) AS d), l.total_discount, 0) AS discount,
           coalesce((SELECT sum(CAST(json_extract_string(t.value, '$.priceSet.shopMoney.amount') AS DECIMAL(18,4)))
                     FROM json_each(l.tax_lines) AS t), 0) AS tax
    FROM {s}.\"order_line_items\" AS l
), returned AS (
    SELECT r.refund_id,
           sum(CASE WHEN l.is_gift_card THEN r.subtotal ELSE 0 END) AS gift_card_returns,
           sum(CASE WHEN l.is_gift_card THEN 0 ELSE r.subtotal END) AS merchandise,
           sum(coalesce(r.total_tax, 0)) AS tax
    FROM {s}.\"order_line_refunds\" AS r LEFT JOIN order_lines AS l ON l.id = r.order_line_id
    GROUP BY r.refund_id
), refund_shipping AS (
    SELECT refund_id, sum(subtotal) AS shipping, sum(total_tax) AS tax
    FROM {s}.\"refund_shipping_lines\" GROUP BY refund_id
), classified AS (
    SELECT refund_id,
           CASE upper(reason)
               WHEN 'RESTOCK' THEN 'restocking_fee'
               WHEN 'PENDING_REFUND_DISCREPANCY' THEN 'refund_discrepancy'
               WHEN 'FULL_RETURN_BALANCING_ADJUSTMENT' THEN 'refund_discrepancy'
               ELSE lower(replace(reason, ' ', '_'))
           END AS kind,
           amount, coalesce(tax_amount, 0) AS tax_amount
    FROM {s}.\"order_adjustments\"
), adjustments AS (
    SELECT refund_id,
           sum(CASE WHEN kind IN ('restocking_fee', 'return_fee') THEN amount ELSE 0 END) AS fees,
           sum(CASE WHEN kind = 'shipping_refund' THEN amount ELSE 0 END) AS shipping,
           sum(CASE WHEN kind = 'tax_refund' THEN coalesce(nullif(tax_amount, 0), amount)
                    WHEN kind = 'refund_discrepancy' THEN -tax_amount
                    ELSE tax_amount END) AS tax,
           sum(CASE WHEN kind = 'refund_discrepancy' THEN amount ELSE 0 END) AS discrepancy,
           sum(CASE WHEN kind IN ('refund_discrepancy', 'tax_refund', 'shipping_refund',
                                  'restocking_fee', 'return_fee') THEN 0 ELSE amount END) AS other
    FROM classified GROUP BY refund_id
), refunds AS (
    SELECT r.id, r.order_id, coalesce(r.processed_at, r.created_at) AS processed_at,
           r.total_refunded,
           coalesce(m.gift_card_returns, 0) AS gift_card_returns,
           coalesce(m.merchandise, 0) - CASE WHEN o.taxes_included THEN coalesce(m.tax, 0) ELSE 0 END
               AS merchandise_returns,
           coalesce(f.shipping, 0) - CASE WHEN o.taxes_included THEN coalesce(f.tax, 0) ELSE 0 END
               + coalesce(a.shipping, 0) AS shipping_refunds,
           coalesce(m.tax, 0) + coalesce(f.tax, 0) + coalesce(a.tax, 0) AS tax_refunds,
           coalesce(a.fees, 0) AS return_fees,
           coalesce(a.discrepancy, 0) AS refund_discrepancy,
           coalesce(a.other, 0) AS other_adjustments
    FROM {s}.\"refunds\" AS r
    JOIN orders AS o ON o.id = r.order_id
    LEFT JOIN returned AS m ON m.refund_id = r.id
    LEFT JOIN refund_shipping AS f ON f.refund_id = r.id
    LEFT JOIN adjustments AS a ON a.refund_id = r.id
), lines AS (
    SELECT order_id,
           sum(CASE WHEN is_gift_card THEN 0 ELSE price * quantity END) AS gross,
           sum(CASE WHEN is_gift_card THEN 0 ELSE discount END) AS discounts,
           sum(CASE WHEN is_gift_card THEN price * quantity - discount ELSE 0 END) AS gift_cards,
           sum(tax) AS tax
    FROM order_lines GROUP BY order_id
), refunded_units AS (
    SELECT order_line_id, sum(quantity) AS units
    FROM {s}.\"order_line_refunds\" GROUP BY order_line_id
), edited AS (
    SELECT l.*,
           CASE WHEN edited_quantity_delta < 0
                THEN least(edited_quantity_delta + coalesce(r.units, 0), 0)
                ELSE edited_quantity_delta + coalesce(r.units, 0) END AS edit_units
    FROM order_lines AS l LEFT JOIN refunded_units AS r ON r.order_line_id = l.id
    WHERE edited_quantity_delta <> 0
), priced_edits AS (
    SELECT order_id, is_gift_card,
           price * edit_units - decimal_division(discount * edit_units, quantity, 4) AS amount,
           decimal_division(tax * edit_units, quantity, 4) AS tax
    FROM edited WHERE edit_units <> 0
), edits AS (
    SELECT order_id,
           sum(CASE WHEN is_gift_card THEN 0 ELSE amount END) AS merchandise,
           sum(CASE WHEN is_gift_card THEN amount ELSE 0 END) AS gift_cards,
           sum(tax) AS tax
    FROM priced_edits GROUP BY order_id
), events AS (
    SELECT o.currency, o.processed_at AS event_at, 'sale' AS event_type,
           CAST(NULL AS VARCHAR) AS refund_id,
           l.gross - CASE WHEN o.taxes_included THEN l.tax ELSE 0 END AS gross_sales,
           l.discounts, l.gift_cards AS gift_card_sales,
           o.shipping - CASE WHEN o.taxes_included THEN o.total_tax - l.tax ELSE 0 END AS shipping,
           o.total_tax AS taxes,
           0 AS merchandise_returns, 0 AS gift_card_returns, 0 AS shipping_refunds,
           0 AS tax_refunds, 0 AS return_fees, 0 AS refund_discrepancy,
           0 AS other_adjustments, 0 AS order_edit_adjustment
    FROM orders AS o JOIN lines AS l ON o.id = l.order_id
    WHERE NOT o.test
    UNION ALL
    SELECT o.currency, r.processed_at, 'refund', CAST(r.id AS VARCHAR),
           0, 0, 0, 0, 0,
           r.merchandise_returns, r.gift_card_returns, r.shipping_refunds, r.tax_refunds,
           r.return_fees, r.refund_discrepancy, r.other_adjustments, 0
    FROM refunds AS r JOIN orders AS o ON o.id = r.order_id
    WHERE NOT o.test
    UNION ALL
    SELECT o.currency, o.updated_at, 'order_edit', NULL,
           0, 0, e.gift_cards, 0, e.tax,
           0, 0, 0, 0, 0, 0, 0,
           e.merchandise - CASE WHEN o.taxes_included THEN e.tax ELSE 0 END
    FROM edits AS e JOIN orders AS o ON o.id = e.order_id
    WHERE NOT o.test
), dated AS (
    SELECT e.*, {event_date} AS event_date,
           gross_sales - discounts + order_edit_adjustment - merchandise_returns - return_fees
               AS net_sales,
           gross_sales - discounts + order_edit_adjustment - merchandise_returns - return_fees
               + shipping - shipping_refunds + taxes - tax_refunds
               + refund_discrepancy + other_adjustments AS total_sales
    FROM events AS e{tz_join}
)
SELECT {keys}, {money},
       count(*) FILTER (WHERE event_type = 'sale') AS order_count,
       count(DISTINCT refund_id) FILTER (WHERE event_type = 'refund') AS refund_count
FROM dated{filter}
GROUP BY {group}
ORDER BY {group}"
    );
    (sql, params)
}

/// An ad provider this tool can blend.
struct AdProvider {
    provider: &'static str,
    spend_table: &'static str,
    currency_column: &'static str,
    daily: fn(&str) -> String,
}

fn meta_daily(s: &str) -> String {
    format!(
        "WITH ads AS (
    SELECT CAST(i.date AS DATE) AS event_date, i.spend,
           (SELECT sum(CAST(json_extract_string(v.value, '$.value') AS DECIMAL(18,4)))
            FROM json_each(i.action_values) AS v
            WHERE json_extract_string(v.value, '$.action_type') = 'purchase') AS revenue
    FROM {s}.\"insights\" AS i
)
SELECT event_date, CAST(coalesce(sum(spend), 0) AS DECIMAL(18,4)) AS spend,
       CAST(coalesce(sum(revenue), 0) AS DECIMAL(18,4)) AS revenue
FROM ads"
    )
}

fn google_daily(s: &str) -> String {
    format!(
        "WITH ads AS (
    SELECT CAST(c.date AS DATE) AS event_date, c.cost_micros,
           CAST(c.conversions_value AS DECIMAL(18,4)) AS revenue
    FROM {s}.\"campaign_stats\" AS c
)
SELECT event_date, CAST(coalesce(sum(cost_micros), 0) * 0.000001 AS DECIMAL(18,4)) AS spend,
       CAST(coalesce(sum(revenue), 0) AS DECIMAL(18,4)) AS revenue
FROM ads"
    )
}

const AD_PROVIDERS: &[AdProvider] = &[
    AdProvider {
        provider: "meta_ads",
        spend_table: "insights",
        currency_column: "currency",
        daily: meta_daily,
    },
    AdProvider {
        provider: GOOGLE_ADS_PROVIDER,
        spend_table: "campaign_stats",
        currency_column: "currency_code",
        daily: google_daily,
    },
];

/// More distinct raw account currency values than this cannot be one currency.
const MAX_CURRENCY_SPELLINGS: usize = 64;

/// The raw currency value of every account of the ad source, one row per distinct value.
/// The values are judged in Rust by [`single_currency`], never by SQL string functions.
fn currency_sql(schema: &str, column: &str) -> String {
    format!(
        "SELECT CAST({col} AS VARCHAR) AS currency, count(*) AS accounts \
         FROM {schema}.\"accounts\" GROUP BY 1 ORDER BY 1 NULLS FIRST LIMIT {limit}",
        col = quote_ident(column),
        limit = MAX_CURRENCY_SPELLINGS + 1
    )
}

/// The ISO 4217 codes of money an account can be billed in, sorted for binary search:
/// every active currency and fund code (`XAD` since Amendment 179 of 2025-05-12), plus
/// `ANG` and `BGN`, which were withdrawn in 2025-2026 and are still reported by
/// accounts opened before. The codes that name no currency (`XXX`, `XTS`, precious
/// metals, bond and settlement units) are left out. The upper-case `currency` filter
/// is checked against the same table.
#[rustfmt::skip]
const ISO_4217_CODES: &[&str] = &[
    "AED", "AFN", "ALL", "AMD", "ANG", "AOA", "ARS", "AUD", "AWG", "AZN", "BAM", "BBD",
    "BDT", "BGN", "BHD", "BIF", "BMD", "BND", "BOB", "BOV", "BRL", "BSD", "BTN", "BWP",
    "BYN", "BZD", "CAD", "CDF", "CHE", "CHF", "CHW", "CLF", "CLP", "CNY", "COP", "COU",
    "CRC", "CUP", "CVE", "CZK", "DJF", "DKK", "DOP", "DZD", "EGP", "ERN", "ETB", "EUR",
    "FJD", "FKP", "GBP", "GEL", "GHS", "GIP", "GMD", "GNF", "GTQ", "GYD", "HKD", "HNL",
    "HTG", "HUF", "IDR", "ILS", "INR", "IQD", "IRR", "ISK", "JMD", "JOD", "JPY", "KES",
    "KGS", "KHR", "KMF", "KPW", "KRW", "KWD", "KYD", "KZT", "LAK", "LBP", "LKR", "LRD",
    "LSL", "LYD", "MAD", "MDL", "MGA", "MKD", "MMK", "MNT", "MOP", "MRU", "MUR", "MVR",
    "MWK", "MXN", "MXV", "MYR", "MZN", "NAD", "NGN", "NIO", "NOK", "NPR", "NZD", "OMR",
    "PAB", "PEN", "PGK", "PHP", "PKR", "PLN", "PYG", "QAR", "RON", "RSD", "RUB", "RWF",
    "SAR", "SBD", "SCR", "SDG", "SEK", "SGD", "SHP", "SLE", "SOS", "SRD", "SSP", "STN",
    "SVC", "SYP", "SZL", "THB", "TJS", "TMT", "TND", "TOP", "TRY", "TTD", "TWD", "TZS",
    "UAH", "UGX", "USD", "USN", "UYI", "UYU", "UYW", "UZS", "VED", "VES", "VND", "VUV",
    "WST", "XAD", "XAF", "XCD", "XCG", "XOF", "XPF", "YER", "ZAR", "ZMW", "ZWG",
];

/// The ISO 4217 code of a raw account currency: an assigned currency code once all
/// surrounding Unicode whitespace is trimmed, upper-cased. `None` for null, blank, an
/// unassigned three-letter string or anything else.
fn iso_currency(raw: Option<&str>) -> Option<String> {
    let code = raw?.trim().to_ascii_uppercase();
    ISO_4217_CODES
        .binary_search(&code.as_str())
        .is_ok()
        .then_some(code)
}

/// The one currency every account reports, or the reason the source cannot be blended.
fn single_currency(accounts: &[Option<String>]) -> Result<String, &'static str> {
    if accounts.is_empty() {
        return Err("currency_unknown");
    }
    // An account without a currency: its share of the spend cannot be attributed.
    let codes: Option<BTreeSet<String>> = accounts
        .iter()
        .map(|raw| iso_currency(raw.as_deref()))
        .collect();
    let codes = codes.ok_or("currency_incomplete")?;
    let mut codes = codes.into_iter();
    match (codes.next(), codes.next()) {
        (Some(one), None) if accounts.len() <= MAX_CURRENCY_SPELLINGS => Ok(one),
        _ => Err("currency_ambiguous"),
    }
}

/// One ad connector: its report, the queries that ran, and, only when it is blended,
/// its single currency with daily spend and attributed revenue in ten-thousandths.
struct AdSource {
    provider: &'static str,
    connector: String,
    status: &'static str,
    /// The single currency every account reports, when there is one.
    currency: Option<String>,
    /// Why the source is not blended; `None` when it is.
    skipped: Option<&'static str>,
    days: BTreeMap<String, (i128, i128)>,
    /// Every query run against this source, in order; `None` when none ran.
    queries: Option<Value>,
}

impl AdSource {
    fn report(&self) -> Value {
        json!({
            "connector": self.connector,
            "provider": self.provider,
            "currency": self.currency,
            "status": self.status,
            "ad_blending_skipped": self.skipped.is_some(),
            "ad_blending_skipped_reason": self.skipped,
            "days_with_spend": self.skipped.is_none().then_some(self.days.len()),
        })
    }

    /// The currency this source is blended into, if it is blended.
    fn blended_currency(&self) -> Option<&str> {
        self.currency.as_deref().filter(|_| self.skipped.is_none())
    }
}

fn missing_tables(
    con: &Connection,
    schema: &str,
    tables: &[&str],
) -> Result<Vec<String>, duckdb::Error> {
    let mut stmt = con.prepare(TABLE_CHECK_SQL)?;
    let present: BTreeSet<String> = stmt
        .query_map([schema], |r| r.get::<_, String>(0))?
        .collect::<Result<_, _>>()?;
    Ok(tables
        .iter()
        .filter(|t| !present.contains(**t))
        .map(|t| (*t).to_owned())
        .collect())
}

fn load_ad_source(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    provider: &AdProvider,
    req: &Request<'_>,
    secrets: &[String],
) -> AdSource {
    let mut source = AdSource {
        provider: provider.provider,
        connector: connector.name.clone(),
        status: "ok",
        currency: None,
        skipped: None,
        days: BTreeMap::new(),
        queries: None,
    };
    let refuse = |mut source: AdSource, status: &'static str| {
        source.status = status;
        source.skipped = Some(status);
        source
    };
    let Ok(schema) = raw_schema(connector) else {
        return refuse(source, "target_unsupported");
    };
    let database = format!("{RAW_TARGET_PREFIX}{}", connector.name);
    let con = match resolve_target(manifest, &database).and_then(|t| open_readonly(&t.path)) {
        Ok(con) => con,
        Err(e) => return refuse(source, e.code),
    };
    let mut queries = json!({
        "connector": connector.name,
        "provider": provider.provider,
        "database": database,
        "table_check_sql": TABLE_CHECK_SQL,
        "table_check_parameters": [connector.dataset_name],
    });
    let tables = missing_tables(
        &con,
        &connector.dataset_name,
        &[provider.spend_table, "accounts"],
    );
    source.queries = Some(queries.clone());
    match tables {
        Ok(missing) if missing.is_empty() => {}
        Ok(_) => return refuse(source, "tables_missing"),
        Err(_) => return refuse(source, "query_failed"),
    }
    let currency_sql = currency_sql(&schema, provider.currency_column);
    queries["currency_sql"] = json!(currency_sql);
    queries["currency_parameters"] = json!([]);
    source.queries = Some(queries.clone());
    let watchdog = Watchdog::start(&con);
    let accounts: Result<Vec<Option<String>>, duckdb::Error> =
        con.prepare(&currency_sql).and_then(|mut stmt| {
            stmt.query_map([], |r| r.get::<_, Option<String>>(0))?
                .collect()
        });
    let Ok(accounts) = accounts else {
        return refuse(source, "query_failed");
    };
    let currency = match single_currency(&accounts) {
        Ok(currency) => scrub_str(&currency, secrets),
        Err(reason) => return refuse(source, reason),
    };
    source.currency = Some(currency.clone());
    if req.currency.is_some_and(|wanted| wanted != currency) {
        source.skipped = Some("outside_currency_filter");
        return source;
    }
    let (filter, params) = filters(req, "event_date", false);
    let daily_sql = format!(
        "{}{filter} GROUP BY event_date ORDER BY event_date",
        (provider.daily)(&schema)
    );
    queries["sql"] = json!(daily_sql);
    queries["parameters"] = json!(params);
    source.queries = Some(queries);
    let days: Result<Vec<(String, String, String)>, duckdb::Error> =
        con.prepare(&daily_sql).and_then(|mut stmt| {
            stmt.query_map(duckdb::params_from_iter(params.iter()), |r| {
                Ok((
                    text(r.get::<_, DuckValue>(0)?, secrets),
                    text(r.get::<_, DuckValue>(1)?, secrets),
                    text(r.get::<_, DuckValue>(2)?, secrets),
                ))
            })?
            .collect()
        });
    drop(watchdog);
    let days: Option<BTreeMap<String, (i128, i128)>> = days.ok().and_then(|days| {
        days.into_iter()
            .map(|(date, spend, revenue)| Some((date, (units(&spend)?, units(&revenue)?))))
            .collect()
    });
    match days {
        Some(days) => source.days = days,
        None => {
            source.currency = None;
            return refuse(source, "query_failed");
        }
    }
    source
}

/// Text of a scalar cell: exact decimal text, ISO dates, scrubbed strings.
fn text(value: DuckValue, secrets: &[String]) -> String {
    match value {
        DuckValue::Decimal(d) => d.to_string(),
        DuckValue::Date32(days) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(chrono::Duration::days(i64::from(days))))
            .map_or_else(String::new, |d| d.to_string()),
        DuckValue::Text(s) => scrub_str(&s, secrets),
        DuckValue::BigInt(v) => v.to_string(),
        DuckValue::HugeInt(v) => v.to_string(),
        DuckValue::Int(v) => v.to_string(),
        DuckValue::Null => String::new(),
        _ => String::new(),
    }
}

fn json_cell(value: DuckValue, secrets: &[String]) -> Value {
    match value {
        DuckValue::Null => Value::Null,
        DuckValue::BigInt(v) => json!(v),
        DuckValue::HugeInt(v) => {
            i64::try_from(v).map_or_else(|_| json!(v.to_string()), |n| json!(n))
        }
        DuckValue::Int(v) => json!(v),
        DuckValue::UBigInt(v) => json!(v),
        other => json!(text(other, secrets)),
    }
}

/// Parse an exact decimal with at most four fractional digits into ten-thousandths.
fn units(text: &str) -> Option<i128> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty()
        || fraction.len() > 4
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let value = format!("{whole}{fraction:0<4}").parse::<i128>().ok()?;
    Some(if negative { -value } else { value })
}

/// Ten-thousandths as a `DECIMAL(18,4)` string.
fn format_units(value: i128) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let abs = value.unsigned_abs();
    format!("{sign}{}.{:04}", abs / 10_000, abs % 10_000)
}

/// `numerator / denominator` (both in ten-thousandths) rounded to two places, ties to
/// even (DuckDB `decimal_division(..., 2)`, as in `fct_daily_commerce`). `None` for zero.
fn ratio(numerator: i128, denominator: i128) -> Option<String> {
    if denominator == 0 {
        return None;
    }
    let scaled = numerator.checked_mul(100)?;
    let mut quotient = scaled / denominator;
    let remainder = scaled % denominator;
    if remainder != 0 {
        let twice = remainder.unsigned_abs() * 2;
        let whole = denominator.unsigned_abs();
        if twice > whole || (twice == whole && quotient % 2 != 0) {
            quotient += if (scaled < 0) == (denominator < 0) {
                1
            } else {
                -1
            };
        }
    }
    let sign = if quotient < 0 { "-" } else { "" };
    let abs = quotient.unsigned_abs();
    Some(format!("{sign}{}.{:02}", abs / 100, abs % 100))
}

/// Blended ad spend and attributed revenue per row key, in ten-thousandths.
struct AdTotals {
    /// Currencies at least one blended source reports.
    currencies: BTreeSet<String>,
    /// `(event_date, currency)` totals; the date is empty for a summary.
    totals: BTreeMap<(String, String), (i128, i128)>,
    /// First and last ad day per key.
    span: BTreeMap<(String, String), (String, String)>,
}

fn ad_totals(sources: &[AdSource], summary: bool) -> AdTotals {
    let mut out = AdTotals {
        currencies: BTreeSet::new(),
        totals: BTreeMap::new(),
        span: BTreeMap::new(),
    };
    for source in sources {
        let Some(currency) = source.blended_currency() else {
            continue;
        };
        out.currencies.insert(currency.to_owned());
        for (date, (spend, revenue)) in &source.days {
            let key = (
                if summary { String::new() } else { date.clone() },
                currency.to_owned(),
            );
            let total = out.totals.entry(key.clone()).or_default();
            total.0 += spend;
            total.1 += revenue;
            let span = out
                .span
                .entry(key)
                .or_insert_with(|| (date.clone(), date.clone()));
            if *date < span.0 {
                span.0 = date.clone();
            }
            if *date > span.1 {
                span.1 = date.clone();
            }
        }
    }
    out
}

fn row_text<'r>(row: &'r Map<String, Value>, key: &str) -> Option<&'r str> {
    row.get(key).and_then(Value::as_str)
}

/// `(event_date, currency)` of a row; the date is empty for a summary row.
fn row_key(row: &Map<String, Value>) -> (String, String) {
    let text = |key| row_text(row, key).unwrap_or_default().to_owned();
    (text("event_date"), text("currency"))
}

/// A row for a key that has ad spend but no Shopify financial event.
fn ad_only_row(
    key: &(String, String),
    span: &(String, String),
    summary: bool,
) -> Map<String, Value> {
    let mut row = Map::new();
    if summary {
        row.insert("currency".into(), json!(key.1));
        row.insert("first_event_date".into(), json!(span.0));
        row.insert("last_event_date".into(), json!(span.1));
    } else {
        row.insert("event_date".into(), json!(key.0));
        row.insert("currency".into(), json!(key.1));
    }
    for column in MONEY_COLUMNS {
        row.insert((*column).into(), json!(format_units(0)));
    }
    row.insert("order_count".into(), json!(0));
    row.insert("refund_count".into(), json!(0));
    row
}

/// The FULL OUTER union of the Shopify rows and the blended ad keys, each row carrying
/// `has_shopify_events`, `ad_spend`, `attributed_ad_revenue`, `blended_roas` and `mer`.
/// A row of a currency no blended source reports gets null ad fields; a row without
/// Shopify events has no `mer`.
fn blend(shopify: Vec<Map<String, Value>>, ads: &AdTotals, summary: bool) -> Vec<Value> {
    let mut rows: Vec<(Map<String, Value>, bool)> =
        shopify.into_iter().map(|row| (row, true)).collect();
    let present: BTreeSet<(String, String)> = rows.iter().map(|(row, _)| row_key(row)).collect();
    let before = rows.len();
    for (key, span) in &ads.span {
        if !present.contains(key) {
            rows.push((ad_only_row(key, span, summary), false));
        }
    }
    if rows.len() > before {
        // Missing dates and currencies keep sorting last, as in the canonical SQL.
        rows.sort_by_cached_key(|(row, _)| {
            let part = |key| row_text(row, key).map(str::to_owned);
            let date = part("event_date");
            let currency = part("currency");
            (date.is_none(), date, currency.is_none(), currency)
        });
    }
    rows.into_iter()
        .map(|(mut row, has_shopify_events)| {
            let key = row_key(&row);
            if summary && let Some(span) = ads.span.get(&key) {
                for (column, day, earlier) in [
                    ("first_event_date", &span.0, true),
                    ("last_event_date", &span.1, false),
                ] {
                    let widen = row_text(&row, column).is_none_or(|have| {
                        if earlier {
                            day.as_str() < have
                        } else {
                            day.as_str() > have
                        }
                    });
                    if widen {
                        row.insert(column.into(), json!(day));
                    }
                }
            }
            let (spend, revenue) = if ads.currencies.contains(&key.1) {
                let (spend, revenue) = ads.totals.get(&key).copied().unwrap_or_default();
                (Some(spend), Some(revenue))
            } else {
                (None, None)
            };
            let net = row_text(&row, "net_sales")
                .and_then(units)
                .filter(|_| has_shopify_events);
            row.insert("has_shopify_events".into(), json!(has_shopify_events));
            row.insert("ad_spend".into(), json!(spend.map(format_units)));
            row.insert(
                "attributed_ad_revenue".into(),
                json!(revenue.map(format_units)),
            );
            row.insert(
                "blended_roas".into(),
                json!(spend.zip(revenue).and_then(|(s, r)| ratio(r, s))),
            );
            row.insert(
                "mer".into(),
                json!(spend.zip(net).and_then(|(s, n)| ratio(n, s))),
            );
            Value::Object(row)
        })
        .collect()
}

/// How the ad fields of every row derive from the provenance queries.
fn blending_formula(sources: &[AdSource]) -> Value {
    json!({
        "blended_sources": sources.iter().filter_map(|s| s.blended_currency().map(|currency| json!({
            "provider": s.provider, "connector": s.connector, "currency": currency,
        }))).collect::<Vec<_>>(),
        "eligibility": "An ad source is blended only when every row of its currency_sql is an assigned three-letter ISO 4217 currency code once surrounding whitespace (tabs and line breaks included) is trimmed, all rows are the same code ignoring letter case, and that code passes the currency filter. A null, blank or non-ISO account currency refuses the whole source (currency_incomplete); two codes, or more than 64 distinct raw values, refuse it as currency_ambiguous. Its daily sql runs only then.",
        "row_keys": "FULL OUTER union of (event_date, currency) over the shopify_sql rows and every blended source's sql rows taken in that source's currency; granularity \"summary\" unions by currency and widens first_event_date/last_event_date to the ad days. A key without a shopify_sql row has zero Shopify amounts and counts and has_shopify_events false. Ad days are the ad platform's own reporting dates, not converted to store_timezone.",
        "ad_spend": "Sum of spend over the blended sources' sql rows of the row's currency on its event_date (every date for a summary); 0.0000 when none; null when no blended source reports the row's currency.",
        "attributed_ad_revenue": "Sum of revenue over the same rows, with the same nulls.",
        "blended_roas": "attributed_ad_revenue / ad_spend; null when ad_spend is null or zero.",
        "mer": "net_sales / ad_spend; null when ad_spend is null or zero, or when has_shopify_events is false.",
        "rounding": "Ratios are the exact quotient rounded to two decimal places, ties to even (DuckDB decimal_division(numerator, denominator, 2)).",
    })
}

/// `(exact_decimal_fields, approximate_source_fields, approximate_fields)`.
fn precision(sources: &[AdSource]) -> (Vec<&'static str>, Vec<&'static str>, Vec<&'static str>) {
    let google = sources
        .iter()
        .any(|s| s.provider == GOOGLE_ADS_PROVIDER && s.blended_currency().is_some());
    let mut exact: Vec<&str> = MONEY_COLUMNS
        .iter()
        .chain(EXACT_BLEND_COLUMNS)
        .copied()
        .collect();
    if google {
        (exact, vec![GOOGLE_ADS_DOUBLE], REVENUE_COLUMNS.to_vec())
    } else {
        exact.extend(REVENUE_COLUMNS);
        (exact, Vec::new(), Vec::new())
    }
}

/// The precision contract, stated in every response.
const PRECISION_NOTES: &[&str] = &[
    "Shopify amounts are DECIMAL(18,4), Meta Ads spend is decimal and Google Ads spend is integer cost_micros: every Shopify total, ad_spend and mer is exact decimal arithmetic.",
    "Google Ads conversions_value is a DOUBLE upstream. It is cast to DECIMAL(18,4) per campaign_stats row before summing, so attributed_ad_revenue and blended_roas inherit that column's floating-point precision whenever a Google Ads source is blended; approximate_source_fields and approximate_fields list this for the current response.",
];

fn run_metrics(
    con: &Connection,
    sql: &str,
    params: &[String],
    secrets: &[String],
) -> Result<Vec<Map<String, Value>>, duckdb::Error> {
    let mut stmt = con.prepare(sql)?;
    let mut rows = stmt.query(duckdb::params_from_iter(params.iter()))?;
    let columns: Vec<String> = rows.as_ref().map(|s| s.column_names()).unwrap_or_default();
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let mut map = Map::new();
        for (i, name) in columns.iter().enumerate() {
            map.insert(
                name.clone(),
                json_cell(row.get::<_, DuckValue>(i)?, secrets),
            );
        }
        out.push(map);
    }
    Ok(out)
}

/// `data_commerce_metrics`.
pub(crate) fn data_commerce_metrics(
    manifest: &StoreManifest,
    budget: &FrameBudget<'_>,
    arguments: &Value,
) -> Result<Value, ToolError> {
    let secrets = budget.secrets;
    let req = parse_request(arguments)?;
    let connector = shopify_connector(manifest, req.connector)?;
    let schema = raw_schema(connector)?;
    let offsets = if manifest.store_timezone == "UTC" {
        None
    } else {
        Some(utc_offsets(&manifest.store_timezone)?)
    };
    let (sql, params) = metrics_sql(&schema, offsets.as_deref(), &req);
    // Fixed SQL, but it still has to pass the same read-only admission policy.
    validate_readonly_query(&sql, SqlDialect::DuckDb).map_err(|_| {
        ToolError::new(
            "internal_error",
            "canonical commerce SQL failed the read-only guard",
        )
    })?;
    let database = format!("{RAW_TARGET_PREFIX}{}", connector.name);
    let target = resolve_target(manifest, &database)?;
    let con = open_readonly(&target.path)?;
    let missing = missing_tables(&con, &connector.dataset_name, SHOPIFY_TABLES)
        .map_err(|e| driver_error(&e, secrets))?;
    if !missing.is_empty() {
        return Err(ToolError::new(
            "shopify_tables_missing",
            format!(
                "raw Shopify tables are missing from {}: {}",
                connector.dataset_name,
                missing.join(", ")
            ),
        ));
    }
    let rows = {
        let watchdog = Watchdog::start(&con);
        match run_metrics(&con, &sql, &params, secrets) {
            Ok(rows) => rows,
            Err(_) if watchdog.fired() => {
                return Err(ToolError::new(
                    "query_timeout",
                    format!(
                        "commerce metrics exceeded {}s",
                        crate::query::QUERY_TIMEOUT.as_secs()
                    ),
                ));
            }
            Err(e) => return Err(driver_error(&e, secrets)),
        }
    };
    drop(con);

    let sources: Vec<AdSource> = manifest
        .connectors
        .iter()
        .filter(|c| c.enabled)
        .filter_map(|c| {
            AD_PROVIDERS
                .iter()
                .find(|p| p.provider == c.provider)
                .map(|p| load_ad_source(manifest, c, p, &req, secrets))
        })
        .collect();
    let rows = blend(rows, &ad_totals(&sources, req.summary), req.summary);
    let (exact, approximate_sources, approximate) = precision(&sources);

    let (ledger_present, parity, checked) = parity_status(manifest, &connector.name);
    let mut doc = json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_commerce_metrics",
        "schema": COMMERCE_METRICS_SCHEMA,
        "accounting_contract": ACCOUNTING_CONTRACT,
        "merchant_id": manifest.merchant_id,
        "shopify_connector": connector.name,
        "store_timezone": manifest.store_timezone,
        "granularity": if req.summary { "summary" } else { "daily" },
        "filters": {
            "start_date": req.start.map(|d| d.to_string()),
            "end_date": req.end.map(|d| d.to_string()),
            "currency": req.currency,
        },
        "money_columns": MONEY_COLUMNS,
        "exact_decimal_fields": exact,
        "approximate_source_fields": approximate_sources,
        "approximate_fields": approximate,
        "precision_notes": PRECISION_NOTES,
        "rows": [],
        "row_count": 0,
        "row_count_total": rows.len(),
        "truncated": false,
        "ad_sources": sources.iter().map(AdSource::report).collect::<Vec<_>>(),
        "ledger_present": ledger_present,
        "latest_parity_status": parity,
        "latest_parity_checked_utc": checked,
    });
    if req.include_sql {
        let ad_sql = |provider: &str| {
            sources
                .iter()
                .filter(|s| s.provider == provider)
                .filter_map(|s| s.queries.clone())
                .collect::<Vec<_>>()
        };
        doc["sql_provenance"] = json!({
            "dialect": "duckdb",
            "shopify_sql": {
                "connector": connector.name,
                "database": database,
                "table_check_sql": TABLE_CHECK_SQL,
                "table_check_parameters": [connector.dataset_name],
                "sql": sql,
                "parameters": params,
            },
            "meta_ads_sql": ad_sql("meta_ads"),
            "google_ads_sql": ad_sql(GOOGLE_ADS_PROVIDER),
            "blending_formula": blending_formula(&sources),
        });
    }
    Ok(fit_rows(budget, doc, rows))
}

/// Keep the largest row prefix whose full response frame fits the budget.
fn fit_rows(budget: &FrameBudget<'_>, mut doc: Value, rows: Vec<Value>) -> Value {
    let total = rows.len();
    let with = |doc: &mut Value, n: usize| {
        doc["rows"] = Value::Array(rows[..n].to_vec());
        doc["row_count"] = json!(n);
        doc["truncated"] = json!(n < total);
    };
    with(&mut doc, total);
    if budget.fits(&doc) {
        return doc;
    }
    let (mut lo, mut hi) = (0usize, total.saturating_sub(1));
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        with(&mut doc, mid);
        if budget.fits(&doc) {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    with(&mut doc, lo);
    doc
}

/// `(ledger_present, last_parity_status, last_parity_checked_utc)` from the read-only
/// ledger. A missing ledger is reported, never created.
fn parity_status(manifest: &StoreManifest, connector: &str) -> (bool, Value, Value) {
    let path = manifest.state_root.join(LEDGER_FILENAME);
    if !std::fs::symlink_metadata(&path).is_ok_and(|m| m.is_file()) {
        return (false, Value::Null, Value::Null);
    }
    let state = SyncLedger::open_read_only(&manifest.state_root)
        .and_then(|ledger| ledger.list_connector_states())
        .ok()
        .and_then(|states| states.into_iter().find(|s| s.connector_name == connector));
    (
        true,
        json!(state.as_ref().and_then(|s| s.last_parity_status.clone())),
        json!(state.and_then(|s| s.last_parity_checked_utc)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_units_round_trip_exactly() {
        for text in ["0.0000", "58.3125", "-26.2500", "1234567.8900", "-0.0100"] {
            assert_eq!(format_units(units(text).unwrap()), text);
        }
        assert_eq!(units("5"), Some(50_000));
        assert_eq!(units("1.5"), Some(15_000));
        for bad in ["", "-", ".5", "1.23456", "1e3", "NaN", "1,5"] {
            assert_eq!(units(bad), None, "{bad}");
        }
    }

    #[test]
    fn ratios_round_half_to_even() {
        let r = |n: &str, d: &str| ratio(units(n).unwrap(), units(d).unwrap());
        assert_eq!(r("45", "40").as_deref(), Some("1.12"));
        assert_eq!(r("47", "40").as_deref(), Some("1.18"));
        assert_eq!(r("-13", "40").as_deref(), Some("-0.32"));
        assert_eq!(r("-15", "40").as_deref(), Some("-0.38"));
        assert_eq!(r("58.3125", "20").as_deref(), Some("2.92"));
        assert_eq!(r("0.0001", "40").as_deref(), Some("0.00"));
        assert_eq!(r("-0.0001", "40").as_deref(), Some("0.00"));
        assert_eq!(r("1", "0"), None);
    }

    #[test]
    fn utc_has_one_interval_and_new_york_switches_twice_a_year() {
        assert_eq!(utc_offsets("UTC").unwrap(), vec![(0, CALENDAR_END, 0)]);
        let ny = utc_offsets("America/New_York").unwrap();
        // EST (-5h) from 2025-11-02 06:00 UTC to 2026-03-08 07:00 UTC.
        assert!(
            ny.contains(&(1_762_063_200, 1_772_953_200, -18_000)),
            "{ny:?}"
        );
        assert!(ny.windows(2).all(|w| w[0].1 == w[1].0));
        assert!(utc_offsets("Mars/Olympus").is_err());
    }

    #[test]
    fn one_currency_needs_every_account_to_report_the_same_iso_code() {
        let judge = |raw: &[Option<&str>]| {
            let accounts: Vec<Option<String>> = raw.iter().map(|c| c.map(str::to_owned)).collect();
            single_currency(&accounts)
        };
        assert_eq!(judge(&[]), Err("currency_unknown"));
        assert_eq!(judge(&[Some("USD")]), Ok("USD".into()));
        assert_eq!(
            judge(&[Some("\tusd\r\n"), Some("USD"), Some("\u{a0}Usd ")]),
            Ok("USD".into())
        );
        for blank in [
            "", " ", "\t", "\n", "\r\n", "\u{a0}", "US", "USDX", "U D", "U\tD", "US1", "ÜSD",
        ] {
            assert_eq!(
                judge(&[Some(blank)]),
                Err("currency_incomplete"),
                "{blank:?}"
            );
            assert_eq!(
                judge(&[Some("USD"), Some(blank), Some("EUR")]),
                Err("currency_incomplete"),
                "{blank:?}"
            );
        }
        assert_eq!(judge(&[None, Some("USD")]), Err("currency_incomplete"));
        // Three letters that ISO 4217 assigns to no currency are no currency either.
        assert!(ISO_4217_CODES.windows(2).all(|w| w[0] < w[1]));
        for unassigned in ["ZZZ", "zzz", "XXX", "XTS", "XAU", "AAA", "USX"] {
            assert_eq!(
                judge(&[Some(unassigned)]),
                Err("currency_incomplete"),
                "{unassigned}"
            );
        }
        for code in ["USD", "EUR", "GBP", "CAD", "AUD", "JPY", "XAD", " jpy\n"] {
            assert_eq!(judge(&[Some(code)]), Ok(code.trim().to_ascii_uppercase()));
        }
        assert_eq!(
            judge(&[Some("USD"), Some("EUR")]),
            Err("currency_ambiguous")
        );
        // More spellings than the query returns in full cannot be proven to be one code.
        let spellings: Vec<String> = (0..=MAX_CURRENCY_SPELLINGS)
            .map(|n| format!("{}USD", " ".repeat(n)))
            .collect();
        let spellings: Vec<Option<&str>> = spellings.iter().map(|s| Some(s.as_str())).collect();
        assert_eq!(judge(&spellings[1..]), Ok("USD".into()));
        assert_eq!(judge(&spellings), Err("currency_ambiguous"));
    }

    #[test]
    fn canonical_sql_passes_the_read_only_guard_for_every_shape() {
        let offsets = utc_offsets("Europe/Berlin").unwrap();
        for summary in [false, true] {
            for tz in [None, Some(offsets.as_slice())] {
                let req = Request {
                    start: NaiveDate::from_ymd_opt(2026, 1, 1),
                    end: NaiveDate::from_ymd_opt(2026, 2, 1),
                    currency: Some("USD"),
                    summary,
                    connector: None,
                    include_sql: true,
                };
                let (sql, params) = metrics_sql("\"src_shop\"", tz, &req);
                validate_readonly_query(&sql, SqlDialect::DuckDb).unwrap();
                assert_eq!(params, ["2026-01-01", "2026-02-01", "USD"]);
            }
        }
        for provider in AD_PROVIDERS {
            validate_readonly_query(&(provider.daily)("\"src_ads\""), SqlDialect::DuckDb).unwrap();
            validate_readonly_query(
                &currency_sql("\"src_ads\"", provider.currency_column),
                SqlDialect::DuckDb,
            )
            .unwrap();
        }
        validate_readonly_query(TABLE_CHECK_SQL, SqlDialect::DuckDb).unwrap();
    }
}
