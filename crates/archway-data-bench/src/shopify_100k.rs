//! Reproducible Shopify-scale load benchmark: `N` orders, `2N` line items and `0.15N`
//! refunds of deterministic synthetic commerce payloads.
//!
//! Each run generates Shopify-shaped JSON records, stages them the way the REST typed
//! loader does (text fields plus `_archway_*` metadata and the raw JSON, appended to a
//! temp stage table), casts them into typed `DECIMAL(18,4)` tables in a DuckDB file opened
//! with the loader's settings (`storage_compatibility_version = 'v1.4.0'`, one thread, no
//! external access), runs an explicit `CHECKPOINT` and publishes every table through
//! [`ParquetLakeDestination`]. Exact-decimal parity is then verified outside the timed
//! interval: the totals computed in Rust while generating, the DuckDB tables and the
//! re-read Parquet files must agree to the ten-thousandth.
use crate::fixtures::{err, scratch};
use crate::stats::{Stats, ms_since, round3};
use archway_data_core::pyfmt::py_quote;
use archway_data_destinations::{
    DestinationBackend, DestinationPublishRequest, ParquetLakeConfig, ParquetLakeDestination,
};
use duckdb::{Config, Connection, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

pub const SCHEMA: &str = "archway.bench-shopify/1";
pub const DEFAULT_ORDERS: usize = 100_000;
pub const QUICK_ORDERS: usize = 10_000;
pub const MAX_ORDERS: usize = 10_000_000;
/// Orders generated, staged and committed per batch (the loader's page/commit unit).
const BATCH_ORDERS: usize = 10_000;
const DATASET: &str = "src_shopify";
const TABLES: [&str; 3] = ["orders", "order_line_items", "refunds"];

#[derive(Debug, Clone, Serialize)]
pub struct ShopifyConfig {
    pub orders: usize,
    pub runs: usize,
    pub quick: bool,
}

impl ShopifyConfig {
    pub fn full() -> Self {
        Self {
            orders: DEFAULT_ORDERS,
            runs: 3,
            quick: false,
        }
    }

    pub fn quick() -> Self {
        Self {
            orders: QUICK_ORDERS,
            runs: 2,
            quick: true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RowCounts {
    pub orders: u64,
    pub line_items: u64,
    pub refunds: u64,
    pub total_rows: u64,
}

impl RowCounts {
    /// Exact counts generated for `orders` orders: 2 line items per order and a refund on
    /// 3 of every 20 orders (15%).
    pub fn for_orders(orders: usize) -> Self {
        let orders = orders as u64;
        let refunds = orders / 20 * 3 + (orders % 20).min(3);
        Self {
            orders,
            line_items: orders * 2,
            refunds,
            total_rows: orders * 3 + refunds,
        }
    }
}

/// Exact money totals as decimal strings with 4 fractional digits.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct MoneyTotals {
    /// `sum(line price * quantity)`.
    pub gross_sales: String,
    pub discounts: String,
    /// Merchandise returns only: refunded line value net of its discount.
    pub merchandise_refunds: String,
    /// Shipping refunded separately from merchandise.
    pub shipping_refunds: String,
    pub tax_refunds: String,
    /// `merchandise_refunds + shipping_refunds + tax_refunds`.
    pub total_refunds: String,
    /// Shopify net sales: `gross_sales - discounts - merchandise_refunds` (excludes
    /// shipping and tax).
    pub net_sales: String,
    pub shipping: String,
    pub tax: String,
    /// `sum(orders.total_price)` = net-of-discount subtotal + shipping + tax.
    pub total_price: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ParityCheck {
    pub name: &'static str,
    pub expected: String,
    pub duckdb: String,
    pub parquet: Option<String>,
    pub ok: bool,
}

#[derive(Debug, Serialize)]
pub struct RunSample {
    pub run: usize,
    pub wall_ms: f64,
    pub load_ms: f64,
    pub checkpoint_ms: f64,
    pub parquet_export_ms: f64,
    /// WAL size just before the explicit `CHECKPOINT` (`0` when DuckDB's automatic
    /// checkpoint had already folded every batch into the main file).
    pub wal_bytes_before_checkpoint: u64,
    pub duckdb_bytes: u64,
    pub parquet_bytes: u64,
    pub parity_ok: bool,
}

#[derive(Debug, Serialize)]
pub struct ShopifyHost {
    pub os: &'static str,
    pub arch: &'static str,
    /// Best-effort CPU model (`sysctl machdep.cpu.brand_string` or `/proc/cpuinfo`).
    pub cpu: Option<String>,
    pub available_parallelism: usize,
    pub profile: &'static str,
}

#[derive(Debug, Serialize)]
pub struct ShopifyReport {
    pub schema: &'static str,
    pub config: ShopifyConfig,
    pub host: ShopifyHost,
    pub rows: RowCounts,
    /// End-to-end per run: generate + stage + typed insert + `CHECKPOINT` + Parquet publish.
    pub wall_ms: Stats,
    /// Generate + stage + typed insert (commit per 10,000-order batch).
    pub load_ms: Stats,
    pub checkpoint_ms: Stats,
    pub parquet_export_ms: Stats,
    /// `total_rows / median wall seconds`.
    pub rows_per_sec: f64,
    /// Peak resident set of the whole benchmark process across every run.
    pub peak_rss_bytes: Option<u64>,
    /// `linux_vmhwm` (kernel high-water mark) or `ps_rss_sampled` (macOS: `ps -o rss=`
    /// sampled every 100 ms, so a shorter spike can be missed).
    pub peak_rss_method: &'static str,
    /// DuckDB file size after `CHECKPOINT` (last run; every run is in `runs`).
    pub duckdb_bytes: u64,
    /// Total bytes of the published Parquet part files (last run).
    pub parquet_bytes: u64,
    pub parquet_files: u64,
    pub parity_ok: bool,
    pub parity_failures: Vec<String>,
    pub totals: MoneyTotals,
    pub parity_checks: Vec<ParityCheck>,
    pub runs: Vec<RunSample>,
    pub notes: Vec<&'static str>,
}

impl ShopifyReport {
    pub fn exit_code(&self) -> i32 {
        if self.parity_ok { 0 } else { 3 }
    }
}

const NOTES: &[&str] = &[
    "All payloads are synthetic and generated deterministically from the order index; no network, credentials or customer data.",
    "Each run uses a fresh directory. The loader path mirrors the REST typed loader: Shopify-shaped JSON records are staged as text plus _archway_pk, _archway_cursor, _archway_extracted_at and _archway_raw_json through a DuckDB appender, then cast into typed DECIMAL(18,4) tables, one transaction per 10,000-order batch. No HTTP, pagination or JSON parsing of responses is measured.",
    "The DuckDB file is opened like the loader: threads=1, enable_external_access=false, no extension autoload, storage_compatibility_version='v1.4.0'.",
    "wall_ms covers load + CHECKPOINT + Parquet publish (ZSTD, local file:// lake). Every run, including the first (cold), is retained.",
    "Parity runs after the timed interval of every run: row counts and exact gross sales, discounts, merchandise/shipping/tax refunds, net sales and total price are compared between the Rust generator, the DuckDB tables and the re-read Parquet parts.",
    "Net sales follow Shopify's definition: gross sales - discounts - merchandise returns; shipping and tax refunds are reported separately and excluded.",
    "peak_rss_bytes is for the whole benchmark process (generator, DuckDB and Parquet export).",
];

/// Values in units of 1/100 (cents). Every generated amount is a whole number of cents;
/// the DuckDB and Parquet columns are `DECIMAL(18,4)`.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Cents {
    gross: i128,
    discounts: i128,
    line_discounts: i128,
    merchandise_refunds: i128,
    shipping_refunds: i128,
    tax_refunds: i128,
    shipping: i128,
    tax: i128,
    total_price: i128,
    current_subtotal: i128,
    order_refunded: i128,
}

fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn money(cents: i64) -> String {
    let sign = if cents < 0 { "-" } else { "" };
    let c = cents.unsigned_abs();
    format!("{sign}{}.{:02}", c / 100, c % 100)
}

/// `cents` as a 4-fractional-digit decimal string.
fn decimal4(cents: i128) -> String {
    let sign = if cents < 0 { "-" } else { "" };
    let c = cents.unsigned_abs();
    format!("{sign}{}.{:02}00", c / 100, c % 100)
}

/// Parse a DuckDB decimal rendering into units of 1/10000. `None` for NULL or non-decimals.
fn parse_units(text: Option<&str>) -> Option<i128> {
    let text = text?.trim();
    let (neg, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, frac) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty()
        || frac.len() > 4
        || !whole
            .bytes()
            .chain(frac.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut units: i128 = whole.parse().ok()?;
    let mut scaled: i128 = if frac.is_empty() {
        0
    } else {
        frac.parse().ok()?
    };
    for _ in frac.len()..4 {
        scaled *= 10;
    }
    units = units.checked_mul(10_000)?.checked_add(scaled)?;
    Some(if neg { -units } else { units })
}

fn units_text(units: Option<i128>) -> String {
    match units {
        None => "NULL".into(),
        Some(u) => {
            let sign = if u < 0 { "-" } else { "" };
            let a = u.unsigned_abs();
            format!("{sign}{}.{:04}", a / 10_000, a % 10_000)
        }
    }
}

/// Days since 1970-01-01 to `(year, month, day)` (Howard Hinnant's civil algorithm).
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

pub(crate) fn rfc3339(epoch_seconds: i64) -> String {
    let (y, m, d) = civil(epoch_seconds.div_euclid(86_400));
    let s = epoch_seconds.rem_euclid(86_400);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        s / 3600,
        s % 3600 / 60,
        s % 60
    )
}

const EPOCH_2026: i64 = 1_767_225_600;

pub(super) struct Order {
    pub record: Value,
    pub lines: Vec<Value>,
    pub refund: Option<Value>,
}

/// One deterministic Shopify order with its line items and optional refund. Adds every
/// amount to `cents`.
pub(super) fn order(i: u64, cents: &mut Cents) -> Order {
    let id = 5_000_000_000 + i;
    let created = EPOCH_2026 + ((i * 7919) % 31_536_000) as i64;
    let updated = created + 3600 * (1 + (i % 48) as i64);
    let discounted = i.is_multiple_of(5);
    let (mut gross, mut discounts) = (0_i64, 0_i64);
    let mut lines = Vec::with_capacity(2);
    let mut first = (0_i64, 0_i64, 0_i64);
    for j in 0..2_u64 {
        let r = splitmix(i * 2 + j);
        let qty = 1 + (r % 4) as i64;
        let price = 500 + ((r >> 8) % 14_501) as i64;
        let line_gross = price * qty;
        let line_discount = if discounted { line_gross / 10 } else { 0 };
        if j == 0 {
            first = (price, qty, line_discount);
        }
        gross += line_gross;
        discounts += line_discount;
        lines.push(json!({
            "id": 9_000_000_000 + i * 2 + j,
            "order_id": id,
            "sku": format!("SKU-{:04}", (r >> 24) % 500),
            "title": format!("Synthetic product {}", (r >> 24) % 500),
            "quantity": qty,
            "price": money(price),
            "total_discount": money(line_discount),
        }));
    }
    let subtotal = gross - discounts;
    // Free shipping from $500; otherwise a flat $8.99.
    let shipping = if subtotal >= 50_000 { 0 } else { 899 };
    let tax = (subtotal * 825 + 5_000) / 10_000;
    let total = subtotal + shipping + tax;
    let refund = if i % 20 < 3 {
        let (price, qty, line_discount) = first;
        let merchandise = price - line_discount / qty;
        let shipping_refund = if i.is_multiple_of(20) { shipping } else { 0 };
        let tax_refund = (merchandise * 825 + 5_000) / 10_000;
        Some((merchandise, shipping_refund, tax_refund))
    } else {
        None
    };
    let (merchandise, shipping_refund, tax_refund) = refund.unwrap_or((0, 0, 0));
    let refunded = merchandise + shipping_refund + tax_refund;
    let current_subtotal = subtotal - merchandise;
    cents.gross += i128::from(gross);
    cents.discounts += i128::from(discounts);
    cents.line_discounts += i128::from(discounts);
    cents.merchandise_refunds += i128::from(merchandise);
    cents.shipping_refunds += i128::from(shipping_refund);
    cents.tax_refunds += i128::from(tax_refund);
    cents.shipping += i128::from(shipping);
    cents.tax += i128::from(tax);
    cents.total_price += i128::from(total);
    cents.current_subtotal += i128::from(current_subtotal);
    cents.order_refunded += i128::from(refunded);
    let financial_status = match (refund.is_some(), i.is_multiple_of(20)) {
        (true, true) => "refunded",
        (true, false) => "partially_refunded",
        _ => "paid",
    };
    let record = json!({
        "id": id,
        "name": format!("#{}", 1001 + i),
        "created_at": rfc3339(created),
        "updated_at": rfc3339(updated),
        "currency": "USD",
        "financial_status": financial_status,
        "subtotal_price": money(subtotal),
        "total_discounts": money(discounts),
        "total_shipping_price": money(shipping),
        "total_tax": money(tax),
        "total_price": money(total),
        "total_refunded": money(refunded),
        "current_subtotal_price": money(current_subtotal),
        "line_items": lines,
    });
    let refund = refund.map(|_| {
        json!({
            "id": 7_000_000_000 + i,
            "order_id": id,
            "created_at": rfc3339(updated + 86_400),
            "merchandise_refunded": money(merchandise),
            "shipping_refunded": money(shipping_refund),
            "tax_refunded": money(tax_refund),
            "total_refunded": money(refunded),
        })
    });
    let lines = match record["line_items"].as_array() {
        Some(items) => items.clone(),
        None => Vec::new(),
    };
    Order {
        record,
        lines,
        refund,
    }
}

/// `(column, typed DDL)` per table, in the order the stage tables hold them.
fn columns(table: &str) -> &'static [(&'static str, &'static str)] {
    match table {
        "orders" => &[
            ("id", "BIGINT"),
            ("name", "VARCHAR"),
            ("created_at", "TIMESTAMPTZ"),
            ("updated_at", "TIMESTAMPTZ"),
            ("currency", "VARCHAR"),
            ("financial_status", "VARCHAR"),
            ("subtotal_price", "DECIMAL(18,4)"),
            ("total_discounts", "DECIMAL(18,4)"),
            ("total_shipping_price", "DECIMAL(18,4)"),
            ("total_tax", "DECIMAL(18,4)"),
            ("total_price", "DECIMAL(18,4)"),
            ("total_refunded", "DECIMAL(18,4)"),
            ("current_subtotal_price", "DECIMAL(18,4)"),
        ],
        "order_line_items" => &[
            ("id", "BIGINT"),
            ("order_id", "BIGINT"),
            ("sku", "VARCHAR"),
            ("title", "VARCHAR"),
            ("quantity", "BIGINT"),
            ("price", "DECIMAL(18,4)"),
            ("total_discount", "DECIMAL(18,4)"),
        ],
        _ => &[
            ("id", "BIGINT"),
            ("order_id", "BIGINT"),
            ("created_at", "TIMESTAMPTZ"),
            ("merchandise_refunded", "DECIMAL(18,4)"),
            ("shipping_refunded", "DECIMAL(18,4)"),
            ("tax_refunded", "DECIMAL(18,4)"),
            ("total_refunded", "DECIMAL(18,4)"),
        ],
    }
}

fn open_like_loader(path: &Path) -> Result<Connection, String> {
    let config = Config::default()
        .threads(1)
        .and_then(|c| c.enable_external_access(false))
        .and_then(|c| c.with("allow_persistent_secrets", "false"))
        .and_then(|c| c.with("autoinstall_known_extensions", "false"))
        .and_then(|c| c.with("autoload_known_extensions", "false"))
        .and_then(|c| c.with("storage_compatibility_version", "v1.4.0"))
        .map_err(err)?;
    Connection::open_with_flags(path, config).map_err(err)
}

fn create_tables(con: &Connection) -> Result<(), String> {
    let mut sql = format!("CREATE SCHEMA {DATASET};");
    for table in TABLES {
        let cols = columns(table);
        let typed: Vec<String> = cols.iter().map(|(c, t)| format!("{c} {t}")).collect();
        let text: Vec<String> = cols.iter().map(|(c, _)| format!("{c} VARCHAR")).collect();
        sql.push_str(&format!(
            "CREATE TABLE {DATASET}.{table} (_archway_pk VARCHAR, _archway_cursor VARCHAR,
               _archway_extracted_at VARCHAR, _archway_raw_json VARCHAR, {});
             CREATE TEMP TABLE stage_{table} (_archway_pk VARCHAR, _archway_cursor VARCHAR,
               _archway_extracted_at VARCHAR, _archway_raw_json VARCHAR, {});",
            typed.join(", "),
            text.join(", ")
        ));
    }
    con.execute_batch(&sql).map_err(err)
}

fn flush_stage(con: &Connection) -> Result<(), String> {
    let mut sql = String::from("BEGIN;");
    for table in TABLES {
        let casts: Vec<String> = columns(table)
            .iter()
            .map(|(c, t)| format!("CAST({c} AS {t}) AS {c}"))
            .collect();
        sql.push_str(&format!(
            "INSERT INTO {DATASET}.{table} BY NAME SELECT _archway_pk, _archway_cursor,
               _archway_extracted_at, _archway_raw_json, {} FROM stage_{table};
             DELETE FROM stage_{table};",
            casts.join(", ")
        ));
    }
    sql.push_str("COMMIT;");
    con.execute_batch(&sql).map_err(err)
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

fn append(
    appender: &mut duckdb::Appender<'_>,
    table: &str,
    record: &Value,
    cursor: &str,
    extracted: &str,
) -> Result<(), String> {
    let mut row: Vec<Option<String>> = vec![
        text(&record["id"]),
        Some(cursor.to_owned()),
        Some(extracted.to_owned()),
        Some(record.to_string()),
    ];
    row.extend(columns(table).iter().map(|(c, _)| text(&record[*c])));
    appender
        .append_row(duckdb::appender_params_from_iter(row))
        .map_err(err)
}

fn now_rfc3339() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64);
    rfc3339(secs)
}

/// Generate, stage and load `orders` orders. Returns the generator's exact totals.
fn load(con: &Connection, orders: usize) -> Result<Cents, String> {
    create_tables(con)?;
    let mut cents = Cents::default();
    let mut start = 0;
    while start < orders {
        let end = (start + BATCH_ORDERS).min(orders);
        let extracted = now_rfc3339();
        {
            let mut stage = [
                con.appender_to_catalog_and_db("stage_orders", "temp", "main")
                    .map_err(err)?,
                con.appender_to_catalog_and_db("stage_order_line_items", "temp", "main")
                    .map_err(err)?,
                con.appender_to_catalog_and_db("stage_refunds", "temp", "main")
                    .map_err(err)?,
            ];
            for i in start..end {
                let o = order(i as u64, &mut cents);
                let cursor = o.record["updated_at"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                append(&mut stage[0], "orders", &o.record, &cursor, &extracted)?;
                for line in &o.lines {
                    append(&mut stage[1], "order_line_items", line, &cursor, &extracted)?;
                }
                if let Some(refund) = &o.refund {
                    append(&mut stage[2], "refunds", refund, &cursor, &extracted)?;
                }
            }
            for a in &mut stage {
                a.flush().map_err(err)?;
            }
        }
        flush_stage(con)?;
        start = end;
    }
    Ok(cents)
}

fn files_with_ext(dir: &Path, ext: &str, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let path = entry.path();
        if kind.is_dir() {
            files_with_ext(&path, ext, out)?;
        } else if kind.is_file() && path.extension().is_some_and(|e| e == ext) {
            out.push(path);
        }
    }
    Ok(())
}

fn sql_list(paths: &[PathBuf]) -> String {
    paths
        .iter()
        .map(|p| format!("'{}'", p.display().to_string().replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `(rows, sums...)` of one query, as exact decimal units.
fn query_totals(
    con: &Connection,
    sql: &str,
    sums: usize,
) -> Result<(u64, Vec<Option<i128>>), String> {
    con.query_row(sql, [], |r| {
        let rows: i64 = r.get(0)?;
        let mut out = Vec::with_capacity(sums);
        for k in 0..sums {
            out.push(parse_units(r.get::<_, Option<String>>(k + 1)?.as_deref()));
        }
        Ok((rows.max(0) as u64, out))
    })
    .map_err(err)
}

/// `FROM` targets for each table, either the DuckDB tables or the Parquet parts.
fn sources(db: bool, parts: &BTreeMap<String, Vec<PathBuf>>) -> Result<[String; 3], String> {
    let mut out = [String::new(), String::new(), String::new()];
    for (k, table) in TABLES.iter().enumerate() {
        out[k] = if db {
            format!("src.{DATASET}.{table}")
        } else {
            let files = parts
                .get(*table)
                .filter(|f| !f.is_empty())
                .ok_or_else(|| format!("no Parquet parts for {table}"))?;
            format!("read_parquet([{}])", sql_list(files))
        };
    }
    Ok(out)
}

struct Observed {
    rows: RowCounts,
    /// gross, discounts, line discounts, merch refunds, shipping refunds, tax refunds,
    /// refund totals, order total_refunded, current subtotal, shipping, tax, total price.
    sums: Vec<Option<i128>>,
}

fn observe(con: &Connection, from: &[String; 3]) -> Result<Observed, String> {
    let [orders, lines, refunds] = from;
    let (o, os) = query_totals(
        con,
        &format!(
            "SELECT count(*), sum(total_discounts)::VARCHAR, sum(total_refunded)::VARCHAR,
               sum(current_subtotal_price)::VARCHAR, sum(total_shipping_price)::VARCHAR,
               sum(total_tax)::VARCHAR, sum(total_price)::VARCHAR FROM {orders}"
        ),
        6,
    )?;
    let (l, ls) = query_totals(
        con,
        &format!(
            "SELECT count(*), sum(price * quantity)::VARCHAR, sum(total_discount)::VARCHAR
             FROM {lines}"
        ),
        2,
    )?;
    let (r, rs) = query_totals(
        con,
        &format!(
            "SELECT count(*), sum(merchandise_refunded)::VARCHAR,
               sum(shipping_refunded)::VARCHAR, sum(tax_refunded)::VARCHAR,
               sum(total_refunded)::VARCHAR FROM {refunds}"
        ),
        4,
    )?;
    Ok(Observed {
        rows: RowCounts {
            orders: o,
            line_items: l,
            refunds: r,
            total_rows: o + l + r,
        },
        sums: vec![
            ls[0], os[0], ls[1], rs[0], rs[1], rs[2], rs[3], os[1], os[2], os[3], os[4], os[5],
        ],
    })
}

fn parity(
    expected_rows: RowCounts,
    cents: &Cents,
    db: &Observed,
    pq: &Observed,
) -> Vec<ParityCheck> {
    let u = |c: i128| Some(c * 100);
    let net = cents.gross - cents.discounts - cents.merchandise_refunds;
    let refunds = cents.merchandise_refunds + cents.shipping_refunds + cents.tax_refunds;
    let expected = [
        ("gross_sales", u(cents.gross)),
        ("discounts", u(cents.discounts)),
        ("line_discounts", u(cents.line_discounts)),
        ("merchandise_refunds", u(cents.merchandise_refunds)),
        ("shipping_refunds", u(cents.shipping_refunds)),
        ("tax_refunds", u(cents.tax_refunds)),
        ("total_refunds", u(refunds)),
        ("orders_total_refunded", u(cents.order_refunded)),
        ("net_sales_current_subtotal", u(cents.current_subtotal)),
        ("shipping", u(cents.shipping)),
        ("tax", u(cents.tax)),
        ("total_price", u(cents.total_price)),
    ];
    let mut checks: Vec<ParityCheck> = [
        (
            "orders_rows",
            expected_rows.orders,
            db.rows.orders,
            pq.rows.orders,
        ),
        (
            "line_items_rows",
            expected_rows.line_items,
            db.rows.line_items,
            pq.rows.line_items,
        ),
        (
            "refunds_rows",
            expected_rows.refunds,
            db.rows.refunds,
            pq.rows.refunds,
        ),
    ]
    .into_iter()
    .map(|(name, e, d, p)| ParityCheck {
        name,
        expected: e.to_string(),
        duckdb: d.to_string(),
        parquet: Some(p.to_string()),
        ok: e == d && d == p,
    })
    .collect();
    for (k, (name, e)) in expected.into_iter().enumerate() {
        let (d, p) = (db.sums[k], pq.sums[k]);
        checks.push(ParityCheck {
            name,
            expected: units_text(e),
            duckdb: units_text(d),
            parquet: Some(units_text(p)),
            ok: e.is_some() && e == d && d == p,
        });
    }
    // Derived Shopify net sales from the loaded tables: gross - discounts - merchandise
    // returns must equal the orders' current subtotal (shipping and tax excluded).
    let derived = |o: &Observed| Some(o.sums[0]? - o.sums[1]? - o.sums[3]?);
    let (d, p) = (derived(db), derived(pq));
    checks.push(ParityCheck {
        name: "net_sales_gross_minus_discounts_minus_returns",
        expected: units_text(u(net)),
        duckdb: units_text(d),
        parquet: Some(units_text(p)),
        ok: d == u(net) && p == u(net) && u(net) == u(cents.current_subtotal),
    });
    checks
}

pub(super) fn totals(cents: &Cents) -> MoneyTotals {
    MoneyTotals {
        gross_sales: decimal4(cents.gross),
        discounts: decimal4(cents.discounts),
        merchandise_refunds: decimal4(cents.merchandise_refunds),
        shipping_refunds: decimal4(cents.shipping_refunds),
        tax_refunds: decimal4(cents.tax_refunds),
        total_refunds: decimal4(
            cents.merchandise_refunds + cents.shipping_refunds + cents.tax_refunds,
        ),
        net_sales: decimal4(cents.gross - cents.discounts - cents.merchandise_refunds),
        shipping: decimal4(cents.shipping),
        tax: decimal4(cents.tax),
        total_price: decimal4(cents.total_price),
    }
}

/// Peak-RSS tracking for this process without `unsafe`.
struct RssProbe {
    stop: Arc<AtomicBool>,
    peak: Arc<AtomicU64>,
    thread: Option<std::thread::JoinHandle<()>>,
}

pub(super) fn linux_vmhwm(pid: u32) -> Option<u64> {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

pub(super) fn ps_rss(pid: u32) -> Option<u64> {
    let out = std::process::Command::new("/bin/ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .env_clear()
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    let kb: u64 = String::from_utf8(out.stdout).ok()?.trim().parse().ok()?;
    Some(kb * 1024)
}

fn rss_method() -> &'static str {
    if cfg!(target_os = "linux") {
        "linux_vmhwm"
    } else if cfg!(target_os = "macos") {
        "ps_rss_sampled"
    } else {
        "unavailable"
    }
}

impl RssProbe {
    fn start() -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let peak = Arc::new(AtomicU64::new(0));
        let thread = cfg!(target_os = "macos").then(|| {
            let (stop, peak) = (Arc::clone(&stop), Arc::clone(&peak));
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    if let Some(rss) = ps_rss(std::process::id()) {
                        peak.fetch_max(rss, Ordering::Relaxed);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
            })
        });
        Self { stop, peak, thread }
    }

    fn finish(mut self) -> Option<u64> {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        if cfg!(target_os = "linux") {
            return linux_vmhwm(std::process::id());
        }
        if cfg!(target_os = "macos") {
            if let Some(rss) = ps_rss(std::process::id()) {
                self.peak.fetch_max(rss, Ordering::Relaxed);
            }
            return Some(self.peak.load(Ordering::Relaxed)).filter(|n| *n > 0);
        }
        None
    }
}

fn cpu_model() -> Option<String> {
    static CPU: OnceLock<Option<String>> = OnceLock::new();
    CPU.get_or_init(|| {
        if cfg!(target_os = "macos") {
            let out = std::process::Command::new("/usr/sbin/sysctl")
                .args(["-n", "machdep.cpu.brand_string"])
                .env_clear()
                .output()
                .ok()?;
            let s = String::from_utf8(out.stdout).ok()?.trim().to_owned();
            (!s.is_empty()).then_some(s)
        } else {
            let info = std::fs::read_to_string("/proc/cpuinfo").ok()?;
            let line = info.lines().find(|l| l.starts_with("model name"))?;
            Some(line.split_once(':')?.1.trim().to_owned())
        }
    })
    .clone()
}

struct RunOutcome {
    sample: RunSample,
    parquet_files: u64,
    cents: Cents,
    checks: Vec<ParityCheck>,
}

fn one_run(run: usize, orders: usize) -> Result<RunOutcome, String> {
    let s = scratch()?;
    let db = s.root.join("shopify_raw.duckdb");
    let lake = s.root.join("lake");
    let expected = RowCounts::for_orders(orders);

    let t0 = Instant::now();
    let con = open_like_loader(&db)?;
    let cents = load(&con, orders)?;
    let load_ms = ms_since(t0);
    let mut wal = db.as_os_str().to_owned();
    wal.push(".wal");
    // No WAL means nothing to checkpoint; any other metadata failure fails the run.
    let wal_bytes_before_checkpoint = match std::fs::metadata(&wal) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(err(e)),
    };
    let t1 = Instant::now();
    con.execute_batch("CHECKPOINT").map_err(err)?;
    let checkpoint_ms = ms_since(t1);
    drop(con);
    let duckdb_bytes = std::fs::metadata(&db).map_err(err)?.len();

    let t2 = Instant::now();
    let uri = format!(
        "file://{}",
        py_quote(lake.to_str().ok_or("expected a UTF-8 scratch path")?, "/")
    );
    let config: ParquetLakeConfig =
        serde_json::from_value(json!({ "base_uri": uri })).map_err(err)?;
    let mut dest = ParquetLakeDestination::new(config, &BTreeMap::new(), None).map_err(err)?;
    let mut request = DestinationPublishRequest::new("shopify", &db)
        .with_publish_id(format!("bench-run-{run}"))
        .with_tables(TABLES);
    request.source_schema = DATASET.into();
    let receipt = dest.publish(&request).map_err(err)?;
    let parquet_export_ms = ms_since(t2);
    let wall_ms = ms_since(t0);

    let mut parts = BTreeMap::new();
    let mut parquet_bytes = 0;
    let mut parquet_files = 0;
    for table in TABLES {
        let mut files = Vec::new();
        files_with_ext(&lake.join("shopify").join(table), "parquet", &mut files).map_err(err)?;
        for f in &files {
            parquet_bytes += std::fs::metadata(f).map_err(err)?.len();
            parquet_files += 1;
        }
        parts.insert(table.to_owned(), files);
    }

    // Verification: an in-memory connection attaches the DuckDB file read-only and reads
    // the Parquet parts directly.
    let verify = Connection::open_in_memory().map_err(err)?;
    verify
        .execute(
            &format!(
                "ATTACH '{}' AS src (READ_ONLY)",
                db.display().to_string().replace('\'', "''")
            ),
            params![],
        )
        .map_err(err)?;
    let in_db = observe(&verify, &sources(true, &parts)?)?;
    let in_parquet = observe(&verify, &sources(false, &parts)?)?;
    let mut checks = parity(expected, &cents, &in_db, &in_parquet);
    checks.push(ParityCheck {
        name: "publish_receipt_rows",
        expected: expected.total_rows.to_string(),
        duckdb: in_db.rows.total_rows.to_string(),
        parquet: Some(receipt.rows_exported.to_string()),
        ok: receipt.rows_exported == expected.total_rows
            && in_db.rows.total_rows == expected.total_rows,
    });
    let parity_ok = checks.iter().all(|c| c.ok);
    Ok(RunOutcome {
        sample: RunSample {
            run,
            wall_ms: round3(wall_ms),
            load_ms: round3(load_ms),
            checkpoint_ms: round3(checkpoint_ms),
            parquet_export_ms: round3(parquet_export_ms),
            wal_bytes_before_checkpoint,
            duckdb_bytes,
            parquet_bytes,
            parity_ok,
        },
        parquet_files,
        cents,
        checks,
    })
}

pub fn run(config: ShopifyConfig) -> Result<ShopifyReport, String> {
    if config.orders == 0 || config.orders > MAX_ORDERS {
        return Err(format!("--orders must be in 1..={MAX_ORDERS}"));
    }
    if config.runs == 0 {
        return Err("at least one run is required".into());
    }
    let rows = RowCounts::for_orders(config.orders);
    let probe = RssProbe::start();
    let mut outcomes = Vec::with_capacity(config.runs);
    for run in 1..=config.runs {
        match one_run(run, config.orders) {
            Ok(o) => outcomes.push(o),
            Err(e) => {
                let _ = probe.finish();
                return Err(e);
            }
        }
    }
    let peak_rss_bytes = probe.finish();
    let mut parity_failures = Vec::new();
    for o in &outcomes {
        for c in o.checks.iter().filter(|c| !c.ok) {
            parity_failures.push(format!(
                "run {}: {} expected {} duckdb {} parquet {}",
                o.sample.run,
                c.name,
                c.expected,
                c.duckdb,
                c.parquet.as_deref().unwrap_or("-")
            ));
        }
    }
    let stats = |f: fn(&RunSample) -> f64| {
        Stats::from_samples(outcomes.iter().map(|o| f(&o.sample)).collect())
    };
    let wall_ms = stats(|s| s.wall_ms);
    let last = outcomes.last().ok_or("no runs")?;
    Ok(ShopifyReport {
        schema: SCHEMA,
        host: ShopifyHost {
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            cpu: cpu_model(),
            available_parallelism: std::thread::available_parallelism()
                .map_or(1, std::num::NonZeroUsize::get),
            profile: if cfg!(debug_assertions) {
                "debug"
            } else {
                "release"
            },
        },
        rows,
        rows_per_sec: round3(rows.total_rows as f64 / (wall_ms.exact_median_ms / 1000.0)),
        load_ms: stats(|s| s.load_ms),
        checkpoint_ms: stats(|s| s.checkpoint_ms),
        parquet_export_ms: stats(|s| s.parquet_export_ms),
        wall_ms,
        peak_rss_bytes,
        peak_rss_method: rss_method(),
        duckdb_bytes: last.sample.duckdb_bytes,
        parquet_bytes: last.sample.parquet_bytes,
        parquet_files: last.parquet_files,
        parity_ok: parity_failures.is_empty(),
        parity_failures,
        totals: totals(&last.cents),
        parity_checks: last.checks.clone(),
        config,
        runs: outcomes.into_iter().map(|o| o.sample).collect(),
        notes: NOTES.to_vec(),
    })
}

/// Plain-text summary.
pub fn summary(r: &ShopifyReport) -> String {
    format!(
        "archway-data shopify bench ({} profile, {} runs) parity: {}\n\
         rows: {} orders + {} line items + {} refunds = {} total\n\
         wall p50 {:.1} ms (min {:.1}, max {:.1}) | {:.0} rows/s | peak RSS {} ({})\n\
         duckdb {} bytes | parquet {} bytes in {} files\n\
         gross {} | discounts {} | merchandise refunds {} | shipping refunds {} | net sales {}\n",
        r.host.profile,
        r.config.runs,
        if r.parity_ok {
            "ok".to_string()
        } else {
            format!("FAILED {:?}", r.parity_failures)
        },
        r.rows.orders,
        r.rows.line_items,
        r.rows.refunds,
        r.rows.total_rows,
        r.wall_ms.median_ms,
        r.wall_ms.min_ms,
        r.wall_ms.max_ms,
        r.rows_per_sec,
        r.peak_rss_bytes
            .map_or_else(|| "n/a".to_string(), |b| format!("{b} bytes")),
        r.peak_rss_method,
        r.duckdb_bytes,
        r.parquet_bytes,
        r.parquet_files,
        r.totals.gross_sales,
        r.totals.discounts,
        r.totals.merchandise_refunds,
        r.totals.shipping_refunds,
        r.totals.net_sales,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_counts_are_exact() {
        assert_eq!(
            RowCounts::for_orders(100_000),
            RowCounts {
                orders: 100_000,
                line_items: 200_000,
                refunds: 15_000,
                total_rows: 315_000
            }
        );
        assert_eq!(RowCounts::for_orders(1).refunds, 1);
        assert_eq!(RowCounts::for_orders(23).refunds, 6);
    }

    #[test]
    fn generator_is_deterministic_and_balanced() {
        let (mut a, mut b) = (Cents::default(), Cents::default());
        for i in 0..200 {
            let x = order(i, &mut a);
            let y = order(i, &mut b);
            assert_eq!(x.record, y.record);
            assert_eq!(x.lines.len(), 2);
            assert_eq!(x.refund.is_some(), i % 20 < 3);
        }
        assert_eq!(a.total_price, b.total_price);
        // subtotal + shipping + tax == total, and net sales == current subtotal.
        assert_eq!(a.gross - a.discounts + a.shipping + a.tax, a.total_price);
        assert_eq!(
            a.gross - a.discounts - a.merchandise_refunds,
            a.current_subtotal
        );
        assert!(a.shipping_refunds > 0 && a.merchandise_refunds > a.shipping_refunds);
    }

    #[test]
    fn any_mismatch_fails_parity() {
        let mut cents = Cents::default();
        for i in 0..40 {
            order(i, &mut cents);
        }
        let rows = RowCounts::for_orders(40);
        let u = |c: i128| Some(c * 100);
        let good = Observed {
            rows,
            sums: vec![
                u(cents.gross),
                u(cents.discounts),
                u(cents.line_discounts),
                u(cents.merchandise_refunds),
                u(cents.shipping_refunds),
                u(cents.tax_refunds),
                u(cents.merchandise_refunds + cents.shipping_refunds + cents.tax_refunds),
                u(cents.order_refunded),
                u(cents.current_subtotal),
                u(cents.shipping),
                u(cents.tax),
                u(cents.total_price),
            ],
        };
        assert!(parity(rows, &cents, &good, &good).iter().all(|c| c.ok));
        // One ten-thousandth off in the Parquet copy of merchandise refunds.
        let mut off = Observed {
            rows,
            sums: good.sums.clone(),
        };
        off.sums[3] = off.sums[3].map(|v| v + 1);
        let failed: Vec<_> = parity(rows, &cents, &good, &off)
            .into_iter()
            .filter(|c| !c.ok)
            .map(|c| c.name)
            .collect();
        assert_eq!(
            failed,
            [
                "merchandise_refunds",
                "net_sales_gross_minus_discounts_minus_returns"
            ]
        );
        let short = Observed {
            rows: RowCounts::for_orders(39),
            sums: good.sums.clone(),
        };
        assert!(!parity(rows, &cents, &short, &good)[0].ok);
    }

    #[test]
    fn decimals_round_trip_exactly() {
        assert_eq!(parse_units(Some("12.3400")), Some(123_400));
        assert_eq!(parse_units(Some("-0.5")), Some(-5_000));
        assert_eq!(parse_units(Some("7")), Some(70_000));
        assert_eq!(parse_units(Some("1.23456")), None);
        assert_eq!(parse_units(Some("1e5")), None);
        assert_eq!(parse_units(None), None);
        assert_eq!(units_text(Some(123_400)), "12.3400");
        assert_eq!(decimal4(-1_234), "-12.3400");
        assert_eq!(money(899), "8.99");
    }

    #[test]
    fn timestamps_are_rfc3339_utc() {
        assert_eq!(rfc3339(EPOCH_2026), "2026-01-01T00:00:00Z");
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339(951_782_400 + 3_661), "2000-02-29T01:01:01Z");
    }
}
