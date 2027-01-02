//! `data_commerce_metrics` and `data_generate_from_openapi`: exact event-date decimal
//! commerce metrics per `(event_date, currency)` and governed OpenAPI pack generation.
//! All data is synthetic.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use archway_data_ledger::SyncLedger;
use archway_data_mcp::{McpServer, McpServerConfig};
use chrono::Utc;
use serde_json::{Value, json};

const SECRET: &str = "sk_test_SYNTHETIC_commerce_secret_0123456789";

/// The certified Shopify financial ledger fixture, plus a GBP order whose refund has no
/// `processed_at` (booked on `created_at`).
fn shopify_ledger_sql(schema: &str) -> String {
    let reference = include_str!("../../../examples/dbt_commerce_smoke/financial_reference.sql");
    let (tables, _marketing) = reference
        .split_once("-- The marketing sources")
        .expect("fixture layout");
    format!(
        "{tables}
        insert into src_shopify.orders values
            (9, '2026-04-01', null, false, 'GBP', false, 0, 0, 0, 10, 0, '2026-04-05');
        insert into src_shopify.order_line_items values
            ('g9', 9, 10, 1, 0, false, 0, '[]', '[]');
        insert into src_shopify.refunds values ('r9', 9, '2026-04-05', null, 10);
        insert into src_shopify.order_line_refunds values ('r9', 'g9', 1, 10, 0);
        create table src_shopify._archway_rest_state (k varchar);
        checkpoint;"
    )
    .replace("src_shopify", schema)
}

struct Fx {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    manifest: PathBuf,
    /// Held by every OpenAPI test, so a test can count this process's preview staging
    /// directories without seeing another test's.
    _openapi: Option<MutexGuard<'static, ()>>,
}

static OPENAPI_TESTS: Mutex<()> = Mutex::new(());

impl Fx {
    fn raw(&self, file: &str) -> PathBuf {
        self.root.join("work/duckdb").join(file)
    }

    fn config(&self) -> McpServerConfig {
        let mut c = McpServerConfig::new(&self.manifest);
        c.secret_values = vec![SECRET.to_string()];
        c.max_response_bytes = 262_144;
        c
    }

    fn server(&self) -> McpServer {
        McpServer::new(self.config()).unwrap()
    }

    fn scaffold_server(&self) -> McpServer {
        let mut c = self.config();
        c.allow_scaffold_root = Some(self.root.join("drafts"));
        McpServer::new(c).unwrap()
    }
}

fn rest_spec(name: &str) -> Value {
    json!({
        "schema": "archway.rest-source/1", "name": name, "base_url": "https://api.example.com",
        "auth": {"type": "bearer", "env": format!("{}_TOKEN", name.to_uppercase())},
        "streams": [{"name": "items", "path": "/items"}]
    })
}

fn rest_connector(name: &str, provider: &str) -> Value {
    json!({
        "name": name, "kind": "rest_source", "provider": provider,
        "spec_path": format!("sources/{name}/source.rest.json"),
        "dataset_name": format!("src_{name}"), "database_filename": format!("{name}_raw.duckdb"),
        "schedule": {"interval_seconds": 3600}
    })
}

fn write_manifest(root: &Path, connectors: &[Value], timezone: &str) -> PathBuf {
    for c in connectors {
        let name = c["name"].as_str().unwrap();
        let dir = root.join("sources").join(name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("source.rest.json"), rest_spec(name).to_string()).unwrap();
    }
    let doc = json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "example-store",
        "store_timezone": timezone,
        "work_root": root.join("work"),
        "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "connectors": connectors,
    });
    let manifest = root.join("manifest.json");
    fs::write(&manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    manifest
}

fn fixture_with(timezone: &str) -> Fx {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let manifest = write_manifest(
        &root,
        &[
            rest_connector("shop", "shopify"),
            rest_connector("meta", "meta_ads"),
            rest_connector("gads", "google_ads"),
        ],
        timezone,
    );
    let raw = root.join("work/duckdb");
    fs::create_dir_all(&raw).unwrap();
    duckdb::Connection::open(raw.join("shop_raw.duckdb"))
        .unwrap()
        .execute_batch(&shopify_ledger_sql("src_shop"))
        .unwrap();
    // Meta reports in USD; Google Ads in EUR. Neither may ever be blended into another
    // currency's rows.
    duckdb::Connection::open(raw.join("meta_raw.duckdb"))
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA src_meta;
             CREATE TABLE src_meta.accounts (id VARCHAR, currency VARCHAR);
             INSERT INTO src_meta.accounts VALUES ('act_1', 'USD');
             CREATE TABLE src_meta.insights (date DATE, ad_id VARCHAR, spend DECIMAL(18,4), action_values JSON);
             INSERT INTO src_meta.insights VALUES
               ('2026-01-31', 'a1', 15.0000, '[{\"action_type\":\"purchase\",\"value\":\"60\"}]'),
               ('2026-01-31', 'a2', 10.0000, '[{\"action_type\":\"purchase\",\"value\":\"30\"},{\"action_type\":\"lead\",\"value\":\"999\"}]'),
               ('2026-03-01', 'a1', 40.0000, '[{\"action_type\":\"purchase\",\"value\":\"50\"}]');
             CHECKPOINT;",
        )
        .unwrap();
    duckdb::Connection::open(raw.join("gads_raw.duckdb"))
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA src_gads;
             CREATE TABLE src_gads.accounts (id BIGINT, currency_code VARCHAR);
             INSERT INTO src_gads.accounts VALUES (1, 'EUR');
             CREATE TABLE src_gads.campaign_stats (date DATE, campaign_id BIGINT, cost_micros BIGINT, conversions_value DOUBLE);
             INSERT INTO src_gads.campaign_stats VALUES ('2026-03-01', 7, 20000000, 30.0);
             CHECKPOINT;",
        )
        .unwrap();
    let ledger = SyncLedger::open(root.join("state")).unwrap();
    ledger
        .record_parity_status("shop", "match", Utc::now())
        .unwrap();
    drop(ledger);
    Fx {
        _tmp: tmp,
        root,
        manifest,
        _openapi: None,
    }
}

fn fixture() -> Fx {
    fixture_with("UTC")
}

fn call(server: &McpServer, name: &str, args: Value) -> (Value, bool) {
    let response = server
        .handle_value(json!({"jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": name, "arguments": args}}))
        .unwrap();
    let result = &response["result"];
    let text = result["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("{response}"));
    (
        serde_json::from_str(text).unwrap(),
        result["isError"].as_bool().unwrap(),
    )
}

fn ok(server: &McpServer, name: &str, args: Value) -> Value {
    let (v, err) = call(server, name, args);
    assert!(!err, "{name} failed: {v}");
    v
}

fn err(server: &McpServer, name: &str, args: Value) -> Value {
    let (v, err) = call(server, name, args);
    assert!(err, "{name} unexpectedly succeeded: {v}");
    v
}

fn metrics(server: &McpServer, args: Value) -> Value {
    ok(server, "data_commerce_metrics", args)
}

fn line(row: &Value, keys: &[&str]) -> String {
    keys.iter()
        .map(|k| match &row[*k] {
            Value::String(s) => s.clone(),
            Value::Null => "null".into(),
            other => other.to_string(),
        })
        .collect::<Vec<_>>()
        .join("|")
}

fn lines(doc: &Value, keys: &[&str]) -> Vec<String> {
    doc["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| line(r, keys))
        .collect()
}

/// Every file below `root` with its bytes.
fn tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                stack.push(path);
            } else {
                let bytes = if meta.is_file() {
                    fs::read(&path).unwrap()
                } else {
                    Vec::new()
                };
                out.insert(path, bytes);
            }
        }
    }
    out
}

// ---------------------------------------------------------------- data_commerce_metrics

#[test]
fn tools_list_advertises_both_new_tools_with_closed_schemas() {
    let fx = fixture();
    let response = fx
        .server()
        .handle_value(json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}))
        .unwrap();
    let tools = response["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 14);
    assert_eq!(archway_data_mcp::tools::TOOL_NAMES.len(), 14);
    let find = |name: &str| tools.iter().find(|t| t["name"] == name).unwrap().clone();
    let commerce = find("data_commerce_metrics");
    let schema = &commerce["inputSchema"];
    assert_eq!(schema["additionalProperties"], false);
    let props: Vec<&str> = schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        props,
        [
            "start_date",
            "end_date",
            "currency",
            "granularity",
            "shopify_connector",
            "include_sql"
        ]
    );
    assert_eq!(
        schema["properties"]["granularity"]["enum"],
        json!(["daily", "summary"])
    );
    assert_eq!(schema["properties"]["currency"]["pattern"], "^[A-Z]{3}$");
    let openapi = find("data_generate_from_openapi");
    assert_eq!(openapi["inputSchema"]["additionalProperties"], false);
    assert_eq!(openapi["inputSchema"]["required"], json!(["openapi_path"]));
    assert_eq!(
        openapi["inputSchema"]["properties"]["dialect"]["enum"],
        json!(["duckdb", "postgres", "bigquery", "snowflake"])
    );
    assert!(archway_data_mcp::tools::is_mutating(
        "data_generate_from_openapi"
    ));
    assert!(!archway_data_mcp::tools::is_mutating(
        "data_commerce_metrics"
    ));
}

#[test]
fn daily_metrics_are_exact_decimals_per_event_date_and_currency() {
    let fx = fixture();
    let doc = metrics(&fx.server(), json!({}));
    assert_eq!(doc["schema"], "archway.commerce-metrics/1");
    assert_eq!(doc["accounting_contract"], "event_date_decimal_18_4");
    assert_eq!(doc["tool"], "data_commerce_metrics");
    assert_eq!(doc["granularity"], "daily");
    assert_eq!(doc["shopify_connector"], "shop");
    assert_eq!(doc["store_timezone"], "UTC");
    assert_eq!(doc["truncated"], false);
    // Matches fct_daily_commerce of the certified ledger, plus the GBP order whose
    // refund has no processed_at and is booked on its created_at date.
    assert_eq!(
        lines(
            &doc,
            &["event_date", "currency", "net_sales", "total_sales"]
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
            "2026-04-01|GBP|10.0000|10.0000",
            "2026-04-05|GBP|-10.0000|-10.0000",
        ]
    );
    assert_eq!(doc["row_count"], 15);
    let row = |date: &str, currency: &str| {
        doc["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["event_date"] == date && r["currency"] == currency)
            .unwrap()
            .clone()
    };
    // The 500 USD test order is excluded and the 50 USD gift card is not merchandise.
    let usd = row("2026-01-31", "USD");
    assert_eq!(
        line(
            &usd,
            &[
                "gross_sales",
                "discounts",
                "returns",
                "gift_card_sales",
                "shipping",
                "taxes",
                "order_count",
                "refund_count"
            ]
        ),
        "100.0000|0.0000|0.0000|50.0000|5.0000|2.0000|2|0"
    );
    // The January sale's refund lands in February, in its own row.
    assert_eq!(
        line(
            &row("2026-02-02", "USD"),
            &[
                "gross_sales",
                "returns",
                "net_sales",
                "order_count",
                "refund_count"
            ]
        ),
        "0.0000|40.0000|-40.0000|0|1"
    );
    // Tax-inclusive EUR exchange: penny-exact fractional decimals.
    assert_eq!(
        line(
            &row("2026-03-01", "EUR"),
            &["gross_sales", "taxes", "total_sales"]
        ),
        "58.3125|6.9975|65.3100"
    );
    assert_eq!(
        line(
            &row("2026-03-03", "USD"),
            &[
                "returns",
                "return_fees",
                "refund_discrepancy",
                "other_adjustments"
            ]
        ),
        "20.0000|-2.0000|-1.0000|1.0000"
    );
    // Every money value is a decimal string with exactly four places: never a JSON float.
    for r in doc["rows"].as_array().unwrap() {
        for key in [
            "gross_sales",
            "discounts",
            "returns",
            "net_sales",
            "shipping",
            "taxes",
            "total_sales",
        ] {
            let text = r[key].as_str().unwrap_or_else(|| panic!("{key}: {r}"));
            let (_, fraction) = text.split_once('.').unwrap();
            assert_eq!(fraction.len(), 4, "{key}: {text}");
        }
        assert!(r["order_count"].is_u64() && r["refund_count"].is_u64());
    }
    assert_eq!(doc["latest_parity_status"], "match");
}

#[test]
fn ad_spend_blends_only_into_rows_of_the_same_currency() {
    let fx = fixture();
    let doc = metrics(&fx.server(), json!({}));
    let sources = doc["ad_sources"].as_array().unwrap();
    assert_eq!(
        sources
            .iter()
            .map(|s| line(s, &["connector", "provider", "currency", "status"]))
            .collect::<Vec<_>>(),
        ["meta|meta_ads|USD|ok", "gads|google_ads|EUR|ok"]
    );
    assert_eq!(
        lines(
            &doc,
            &["event_date", "currency", "ad_spend", "blended_roas", "mer"]
        ),
        [
            "2026-01-31|CAD|null|null|null",
            "2026-01-31|EUR|0.0000|null|null",
            // (60 + 30) / 25 and 100 / 25; the 999 lead value is not revenue.
            "2026-01-31|USD|25.0000|3.60|4.00",
            "2026-02-02|EUR|0.0000|null|null",
            "2026-02-02|USD|0.0000|null|null",
            "2026-02-03|USD|0.0000|null|null",
            "2026-02-04|USD|0.0000|null|null",
            "2026-02-10|CAD|null|null|null",
            // 30 / 20 and 58.3125 / 20 = 2.915625.
            "2026-03-01|EUR|20.0000|1.50|2.92",
            // 50 / 40 and 45 / 40 = 1.125: ties round to even.
            "2026-03-01|USD|40.0000|1.25|1.12",
            "2026-03-03|USD|0.0000|null|null",
            "2026-03-04|USD|0.0000|null|null",
            "2026-03-05|USD|0.0000|null|null",
            "2026-04-01|GBP|null|null|null",
            "2026-04-05|GBP|null|null|null",
        ]
    );
}

#[test]
fn summary_totals_per_currency_never_sum_across_currencies() {
    let fx = fixture();
    let server = fx.server();
    let all = metrics(&server, json!({"granularity": "summary"}));
    assert_eq!(all["granularity"], "summary");
    assert_eq!(
        lines(
            &all,
            &[
                "currency",
                "first_event_date",
                "last_event_date",
                "net_sales",
                "total_sales",
                "order_count",
                "refund_count"
            ]
        ),
        [
            "CAD|2026-01-31|2026-02-10|0.0000|0.0000|1|0",
            "EUR|2026-01-31|2026-03-01|108.3125|121.3100|2|1",
            "GBP|2026-04-01|2026-04-05|0.0000|0.0000|1|1",
            "USD|2026-01-31|2026-03-05|87.0000|80.7500|3|6",
        ]
    );
    for r in all["rows"].as_array().unwrap() {
        assert!(r["currency"].as_str().unwrap().len() == 3, "{r}");
    }
    assert!(all.get("total").is_none() && all.get("grand_total").is_none());

    let usd = metrics(
        &server,
        json!({"granularity": "summary", "currency": "USD",
               "start_date": "2026-02-01", "end_date": "2026-03-31"}),
    );
    assert_eq!(
        lines(
            &usd,
            &[
                "currency",
                "gross_sales",
                "net_sales",
                "total_sales",
                "order_count",
                "refund_count",
                "ad_spend",
                "blended_roas",
                "mer"
            ]
        ),
        // (-40 + 27) / 40 = -0.325 rounds to even.
        ["USD|50.0000|-13.0000|-26.2500|1|6|40.0000|1.25|-0.32"]
    );
    assert_eq!(usd["filters"]["currency"], "USD");
    assert_eq!(usd["filters"]["start_date"], "2026-02-01");
    assert_eq!(usd["filters"]["end_date"], "2026-03-31");

    let empty = metrics(&server, json!({"currency": "JPY"}));
    assert_eq!(empty["rows"], json!([]));
    assert_eq!(empty["row_count"], 0);
}

#[test]
fn date_filters_apply_to_the_event_date_not_the_order_date() {
    let fx = fixture();
    let doc = metrics(
        &fx.server(),
        json!({"start_date": "2026-02-02", "end_date": "2026-02-02"}),
    );
    // Order 1 was created in December and processed in January; only its refund is here.
    assert_eq!(
        lines(&doc, &["event_date", "currency", "net_sales"]),
        ["2026-02-02|EUR|-50.0000", "2026-02-02|USD|-40.0000"]
    );
}

fn read_only(path: &Path) -> duckdb::Connection {
    duckdb::Connection::open_with_flags(
        path,
        duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)
            .unwrap(),
    )
    .unwrap()
}

/// Run one provenance query with its bound parameters: column names and text cells.
fn replay_sql(
    con: &duckdb::Connection,
    sql: &Value,
    parameters: &Value,
) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    use duckdb::types::Value as Duck;
    let sql = sql.as_str().unwrap();
    archway_data_engine::sql_guard::validate_readonly_query(
        sql,
        archway_data_engine::sql_guard::Dialect::DuckDb,
    )
    .unwrap_or_else(|e| panic!("{e}: {sql}"));
    let parameters: Vec<&str> = parameters
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_str().unwrap())
        .collect();
    let mut stmt = con.prepare(sql).unwrap();
    let mut rows = stmt
        .query(duckdb::params_from_iter(parameters.iter()))
        .unwrap();
    let names = rows.as_ref().unwrap().column_names();
    let mut out = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        out.push(
            (0..names.len())
                .map(|i| match row.get::<_, Duck>(i).unwrap() {
                    Duck::Null => None,
                    Duck::Decimal(d) => Some(d.to_string()),
                    Duck::Text(s) => Some(s),
                    Duck::BigInt(v) => Some(v.to_string()),
                    Duck::Date32(days) => Some(
                        (chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()
                            + chrono::Duration::days(i64::from(days)))
                        .to_string(),
                    ),
                    other => panic!("unexpected cell {other:?}"),
                })
                .collect(),
        );
    }
    (names, out)
}

/// Ten-thousandths of an exact decimal string.
fn units(text: &str) -> i128 {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    assert!(fraction.len() <= 4, "{text}");
    format!("{whole}{fraction:0<4}").parse().unwrap()
}

fn decimal(units: i128) -> String {
    let sign = if units < 0 { "-" } else { "" };
    let abs = units.unsigned_abs();
    format!("{sign}{}.{:04}", abs / 10_000, abs % 10_000)
}

/// Rebuild every row of `doc` from nothing but its `sql_provenance`: replay each
/// returned query with its bound parameters against the raw DuckDB files, apply the
/// documented blending, and require every financial field to match exactly.
fn assert_provenance_reproduces(fx: &Fx, doc: &Value) -> usize {
    let provenance = &doc["sql_provenance"];
    assert_eq!(provenance["dialect"], "duckdb");
    let database = |entry: &Value| {
        let name = entry["database"]
            .as_str()
            .unwrap()
            .strip_prefix("raw:")
            .unwrap();
        assert_eq!(entry["connector"], name);
        let con = read_only(&fx.raw(&format!("{name}_raw.duckdb")));
        let (_, tables) = replay_sql(
            &con,
            &entry["table_check_sql"],
            &entry["table_check_parameters"],
        );
        assert!(!tables.is_empty(), "{entry}");
        con
    };
    let summary = doc["granularity"] == "summary";
    let filter = doc["filters"]["currency"].as_str();

    let shop = &provenance["shopify_sql"];
    let (names, cells) = replay_sql(&database(shop), &shop["sql"], &shop["parameters"]);
    let mut rows: BTreeMap<(String, String), (BTreeMap<String, String>, bool)> = BTreeMap::new();
    for cells in cells {
        let row: BTreeMap<String, String> = names
            .iter()
            .cloned()
            .zip(
                cells
                    .into_iter()
                    .map(|c| c.unwrap_or_else(|| "null".into())),
            )
            .collect();
        let date = row.get("event_date").cloned().unwrap_or_default();
        rows.insert((date, row["currency"].clone()), (row, true));
    }

    let mut blended = BTreeSet::new();
    let mut currencies = BTreeSet::new();
    let mut ads: BTreeMap<(String, String), (i128, i128)> = BTreeMap::new();
    for provider in ["meta_ads", "google_ads"] {
        for entry in provenance[format!("{provider}_sql")].as_array().unwrap() {
            let con = database(entry);
            let (_, accounts) =
                replay_sql(&con, &entry["currency_sql"], &entry["currency_parameters"]);
            // Blended only when every row is an ISO code after trimming, all rows agree,
            // and that code is inside the currency filter. Of the three-letter strings
            // these tests use, ISO 4217 assigns no currency to "ZZZ" and "XXX".
            let codes: Option<BTreeSet<String>> = accounts
                .iter()
                .map(|row| {
                    row[0]
                        .as_deref()
                        .map(str::trim)
                        .filter(|c| c.len() == 3 && c.bytes().all(|b| b.is_ascii_alphabetic()))
                        .map(str::to_ascii_uppercase)
                        .filter(|c| c != "ZZZ" && c != "XXX")
                })
                .collect();
            let currency = codes
                .filter(|codes| codes.len() == 1)
                .and_then(|codes| codes.into_iter().next())
                .filter(|c| filter.is_none_or(|f| f == c));
            let Some(currency) = currency else {
                assert!(entry.get("sql").is_none(), "{entry}");
                continue;
            };
            blended.insert(
                json!({"provider": provider, "connector": entry["connector"], "currency": currency})
                    .to_string(),
            );
            currencies.insert(currency.clone());
            let (_, days) = replay_sql(&con, &entry["sql"], &entry["parameters"]);
            for day in days {
                let text = |i: usize| day[i].clone().unwrap();
                let total = ads.entry((text(0), currency.clone())).or_default();
                total.0 += units(&text(1));
                total.1 += units(&text(2));
            }
        }
    }
    let formula = &provenance["blending_formula"];
    assert_eq!(
        formula["blended_sources"]
            .as_array()
            .unwrap()
            .iter()
            .map(Value::to_string)
            .collect::<BTreeSet<_>>(),
        blended
    );
    for key in [
        "row_keys",
        "ad_spend",
        "attributed_ad_revenue",
        "blended_roas",
        "mer",
    ] {
        assert!(formula[key].is_string(), "{key}: {formula}");
    }

    // FULL OUTER union of (event_date, currency): ad-only keys get a zero Shopify row.
    let mut totals: BTreeMap<(String, String), (i128, i128)> = BTreeMap::new();
    for ((date, currency), (spend, revenue)) in &ads {
        let key = if summary {
            (String::new(), currency.clone())
        } else {
            (date.clone(), currency.clone())
        };
        let total = totals.entry(key.clone()).or_default();
        total.0 += spend;
        total.1 += revenue;
        let (row, _) = rows.entry(key).or_insert_with(|| {
            let zero = names
                .iter()
                .map(|name| {
                    let value = match name.as_str() {
                        "event_date" | "first_event_date" | "last_event_date" => date.clone(),
                        "currency" => currency.clone(),
                        "order_count" | "refund_count" => "0".into(),
                        _ => "0.0000".into(),
                    };
                    (name.clone(), value)
                })
                .collect();
            (zero, false)
        });
        if summary {
            let first = row["first_event_date"].clone().min(date.clone());
            let last = row["last_event_date"].clone().max(date.clone());
            row.insert("first_event_date".into(), first);
            row.insert("last_event_date".into(), last);
        }
    }

    let calc = duckdb::Connection::open_in_memory().unwrap();
    let ratio = |numerator: i128, denominator: i128| -> String {
        if denominator == 0 {
            return "null".into();
        }
        calc.query_row(
            "SELECT CAST(CAST(decimal_division(CAST(? AS DECIMAL(36,4)), \
             CAST(? AS DECIMAL(36,4)), 2) AS DECIMAL(18,2)) AS VARCHAR)",
            [decimal(numerator), decimal(denominator)],
            |r| r.get::<_, String>(0),
        )
        .unwrap()
    };
    let expected: Vec<String> = rows
        .iter()
        .map(|(key, (row, has_shopify_events))| {
            let mut fields: Vec<String> = names.iter().map(|n| row[n].clone()).collect();
            fields.push(has_shopify_events.to_string());
            match currencies
                .contains(&key.1)
                .then(|| totals.get(key).copied().unwrap_or_default())
            {
                None => fields.extend(["null"; 4].map(String::from)),
                Some((spend, revenue)) => fields.extend([
                    decimal(spend),
                    decimal(revenue),
                    ratio(revenue, spend),
                    if *has_shopify_events {
                        ratio(units(&row["net_sales"]), spend)
                    } else {
                        "null".into()
                    },
                ]),
            }
            fields.join("|")
        })
        .collect();
    let mut keys: Vec<&str> = names.iter().map(String::as_str).collect();
    keys.extend([
        "has_shopify_events",
        "ad_spend",
        "attributed_ad_revenue",
        "blended_roas",
        "mer",
    ]);
    for field in [
        "gross_sales",
        "discounts",
        "returns",
        "net_sales",
        "shipping",
        "taxes",
        "total_sales",
        "order_count",
        "refund_count",
        "ad_spend",
        "blended_roas",
        "mer",
    ] {
        assert!(keys.contains(&field), "{field} is not replayed");
    }
    assert_eq!(lines(doc, &keys), expected);
    assert_eq!(doc["truncated"], false);
    expected.len()
}

/// A Meta (USD) day and a Google Ads (EUR) day on which Shopify booked nothing.
fn add_ad_only_days(fx: &Fx) {
    duckdb::Connection::open(fx.raw("meta_raw.duckdb"))
        .unwrap()
        .execute_batch(
            "INSERT INTO src_meta.insights VALUES ('2026-02-20', 'a1', 12.5000, \
             '[{\"action_type\":\"purchase\",\"value\":\"5\"}]'); CHECKPOINT;",
        )
        .unwrap();
    duckdb::Connection::open(fx.raw("gads_raw.duckdb"))
        .unwrap()
        .execute_batch(
            "INSERT INTO src_gads.campaign_stats VALUES ('2026-05-01', 7, 3330000, 1.11); \
             CHECKPOINT;",
        )
        .unwrap();
}

#[test]
fn sql_provenance_replays_every_query_to_every_financial_field() {
    let fx = fixture();
    add_ad_only_days(&fx);
    let server = fx.server();
    let doc = metrics(
        &server,
        json!({"currency": "EUR", "start_date": "2026-01-01"}),
    );
    let provenance = &doc["sql_provenance"];
    let shop = &provenance["shopify_sql"];
    assert_eq!(shop["database"], "raw:shop");
    assert_eq!(shop["parameters"], json!(["2026-01-01", "EUR"]));
    let sql = shop["sql"].as_str().unwrap();
    assert!(sql.contains("\"src_shop\".\"orders\""), "{sql}");
    assert!(sql.contains("GROUP BY event_date, currency"), "{sql}");
    // Meta reports USD, so under the EUR filter only its currency query ran.
    let meta = &provenance["meta_ads_sql"][0];
    assert_eq!(meta["database"], "raw:meta");
    assert!(meta["currency_sql"].is_string() && meta.get("sql").is_none());
    let gads = &provenance["google_ads_sql"][0];
    assert_eq!(gads["database"], "raw:gads");
    assert_eq!(gads["parameters"], json!(["2026-01-01"]));
    assert_eq!(
        provenance["blending_formula"]["blended_sources"],
        json!([{"provider": "google_ads", "connector": "gads", "currency": "EUR"}])
    );
    // Three Shopify EUR days plus the Google Ads day without any Shopify event.
    assert_eq!(assert_provenance_reproduces(&fx, &doc), 4);

    for (args, rows) in [
        (json!({}), 17),
        (json!({"granularity": "summary"}), 4),
        (json!({"currency": "USD"}), 9),
        (
            json!({"granularity": "summary", "currency": "USD",
                   "start_date": "2026-02-01", "end_date": "2026-03-31"}),
            1,
        ),
        (
            json!({"start_date": "2026-02-20", "end_date": "2026-02-20"}),
            1,
        ),
        (
            json!({"granularity": "summary", "start_date": "2026-05-01"}),
            1,
        ),
        (json!({"currency": "JPY"}), 0),
    ] {
        let doc = metrics(&server, args.clone());
        assert_eq!(assert_provenance_reproduces(&fx, &doc), rows, "{args}");
    }

    let bare = metrics(&server, json!({"include_sql": false}));
    assert!(bare.get("sql_provenance").is_none(), "{bare}");
}

#[test]
fn ad_spend_only_days_are_rows_and_daily_rows_reconcile_to_the_summary() {
    let fx = fixture();
    add_ad_only_days(&fx);
    let server = fx.server();
    let daily = metrics(&server, json!({}));
    let keys = [
        "event_date",
        "currency",
        "gross_sales",
        "net_sales",
        "total_sales",
        "order_count",
        "refund_count",
        "has_shopify_events",
        "ad_spend",
        "attributed_ad_revenue",
        "blended_roas",
        "mer",
    ];
    let ad_only: Vec<String> = daily["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["has_shopify_events"] == false)
        .map(|r| line(r, &keys))
        .collect();
    assert_eq!(
        ad_only,
        [
            // 5 / 12.5; no Shopify event, so no MER.
            "2026-02-20|USD|0.0000|0.0000|0.0000|0|0|false|12.5000|5.0000|0.40|null",
            // 1.11 / 3.33 = 0.3333...
            "2026-05-01|EUR|0.0000|0.0000|0.0000|0|0|false|3.3300|1.1100|0.33|null",
        ]
    );
    assert_eq!(daily["row_count"], 17);

    // Summing the daily rows of a currency gives exactly its summary row.
    let summed = [
        "gross_sales",
        "discounts",
        "returns",
        "net_sales",
        "shipping",
        "taxes",
        "total_sales",
        "ad_spend",
    ];
    for filters in [
        json!({}),
        json!({"currency": "USD"}),
        json!({"start_date": "2026-02-01", "end_date": "2026-02-28"}),
        json!({"start_date": "2026-02-20", "end_date": "2026-02-20"}),
        json!({"currency": "EUR", "start_date": "2026-05-01"}),
    ] {
        let daily = metrics(&server, filters.clone());
        let mut args = filters.clone();
        args["granularity"] = json!("summary");
        let summary = metrics(&server, args);
        let mut totals: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for currency in daily["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["currency"].as_str().unwrap())
            .collect::<BTreeSet<_>>()
        {
            let of = daily["rows"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["currency"] == currency)
                .collect::<Vec<_>>();
            let mut total: Vec<String> = summed
                .iter()
                .map(|key| {
                    if of.iter().all(|r| r[*key].is_null()) {
                        return "null".into();
                    }
                    decimal(of.iter().map(|r| units(r[*key].as_str().unwrap())).sum())
                })
                .collect();
            for key in ["order_count", "refund_count"] {
                let count: u64 = of.iter().map(|r| r[key].as_u64().unwrap()).sum();
                total.push(count.to_string());
            }
            totals.insert(currency.to_owned(), total);
        }
        let mut keys = summed.to_vec();
        keys.extend(["order_count", "refund_count"]);
        let expected: BTreeMap<String, Vec<String>> = summary["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                let total = line(r, &keys).split('|').map(str::to_owned).collect();
                (r["currency"].as_str().unwrap().to_owned(), total)
            })
            .collect();
        assert!(!expected.is_empty(), "{filters}");
        assert_eq!(totals, expected, "{filters}");
    }

    // A window holding nothing but the ad-spend day still reports it in both shapes.
    let only = json!({"start_date": "2026-02-20", "end_date": "2026-02-20"});
    let mut summary = only.clone();
    summary["granularity"] = json!("summary");
    assert_eq!(
        lines(
            &metrics(&server, summary),
            &[
                "currency",
                "first_event_date",
                "last_event_date",
                "net_sales",
                "order_count",
                "has_shopify_events",
                "ad_spend",
                "mer"
            ]
        ),
        ["USD|2026-02-20|2026-02-20|0.0000|0|false|12.5000|null"]
    );
}

#[test]
fn an_ad_source_with_an_unattributed_account_currency_is_refused_from_blending() {
    let fx = fixture();
    let meta = duckdb::Connection::open(fx.raw("meta_raw.duckdb")).unwrap();
    let report = |doc: &Value| -> Vec<String> {
        doc["ad_sources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| {
                line(
                    s,
                    &[
                        "connector",
                        "currency",
                        "status",
                        "ad_blending_skipped",
                        "ad_blending_skipped_reason",
                    ],
                )
            })
            .collect()
    };
    assert_eq!(
        report(&metrics(&fx.server(), json!({}))),
        ["meta|USD|ok|false|null", "gads|EUR|ok|false|null"]
    );
    // One USD account plus one account whose currency is unknown: the spend of the
    // second cannot be attributed, so the whole source stays out of the USD rows.
    for unattributed in ["NULL", "''", "'  '"] {
        meta.execute_batch(&format!(
            "DELETE FROM src_meta.accounts WHERE id = 'act_2';
             INSERT INTO src_meta.accounts VALUES ('act_2', {unattributed}); CHECKPOINT;"
        ))
        .unwrap();
        let doc = metrics(&fx.server(), json!({}));
        assert_eq!(
            report(&doc),
            [
                "meta|null|currency_incomplete|true|currency_incomplete",
                "gads|EUR|ok|false|null"
            ],
            "{unattributed}"
        );
        for r in doc["rows"].as_array().unwrap() {
            if r["currency"] == "USD" {
                assert_eq!(r["ad_spend"], Value::Null, "{r}");
                assert_eq!(r["blended_roas"], Value::Null, "{r}");
                assert_eq!(r["mer"], Value::Null, "{r}");
            }
        }
        assert_eq!(
            doc["sql_provenance"]["blending_formula"]["blended_sources"],
            json!([{"provider": "google_ads", "connector": "gads", "currency": "EUR"}])
        );
        assert_provenance_reproduces(&fx, &doc);
    }
    drop(meta);
    duckdb::Connection::open(fx.raw("gads_raw.duckdb"))
        .unwrap()
        .execute_batch("INSERT INTO src_gads.accounts VALUES (2, NULL); CHECKPOINT;")
        .unwrap();
    let doc = metrics(&fx.server(), json!({"granularity": "summary"}));
    assert_eq!(
        report(&doc),
        [
            "meta|null|currency_incomplete|true|currency_incomplete",
            "gads|null|currency_incomplete|true|currency_incomplete"
        ]
    );
    for r in doc["rows"].as_array().unwrap() {
        assert_eq!(r["ad_spend"], Value::Null, "{r}");
    }
    // A source outside the currency filter is skipped for that reason alone.
    let fx = fixture();
    assert_eq!(
        report(&metrics(&fx.server(), json!({"currency": "USD"}))),
        [
            "meta|USD|ok|false|null",
            "gads|EUR|ok|true|outside_currency_filter"
        ]
    );
}

#[test]
fn precision_scope_names_the_google_ads_double_revenue_column() {
    let fx = fixture();
    let server = fx.server();
    let money = [
        "gross_sales",
        "discounts",
        "returns",
        "net_sales",
        "shipping",
        "taxes",
        "total_sales",
        "ad_spend",
        "mer",
    ];
    let fields = |doc: &Value, key: &str| -> Vec<String> {
        doc[key]
            .as_array()
            .unwrap_or_else(|| panic!("{key}: {doc}"))
            .iter()
            .map(|f| f.as_str().unwrap().to_owned())
            .collect()
    };
    // Google Ads is blended: its DOUBLE conversions_value reaches revenue and ROAS.
    for args in [json!({}), json!({"include_sql": false})] {
        let doc = metrics(&server, args);
        assert_eq!(
            doc["approximate_source_fields"],
            json!(["google_ads.conversions_value"])
        );
        assert_eq!(
            doc["approximate_fields"],
            json!(["attributed_ad_revenue", "blended_roas"])
        );
        let exact = fields(&doc, "exact_decimal_fields");
        for field in money {
            assert!(exact.iter().any(|f| f == field), "{field}: {exact:?}");
        }
        assert!(!exact.iter().any(|f| f == "blended_roas"), "{exact:?}");
        assert!(!exact.iter().any(|f| f == "attributed_ad_revenue"));
        let notes = fields(&doc, "precision_notes").join(" ");
        for word in [
            "DOUBLE",
            "conversions_value",
            "cost_micros",
            "blended_roas",
            "mer",
        ] {
            assert!(notes.contains(word), "{word}: {notes}");
        }
    }
    // The upstream double really is what ROAS is computed from: 0.1 + 0.2 is stored as
    // 0.30000000000000004 and only then cast to DECIMAL(18,4).
    duckdb::Connection::open(fx.raw("gads_raw.duckdb"))
        .unwrap()
        .execute_batch(
            "INSERT INTO src_gads.campaign_stats VALUES
               ('2026-03-01', 8, 0, 0.1::DOUBLE + 0.2::DOUBLE); CHECKPOINT;",
        )
        .unwrap();
    let doc = metrics(
        &server,
        json!({"currency": "EUR", "start_date": "2026-03-01"}),
    );
    assert_eq!(
        lines(
            &doc,
            &["ad_spend", "attributed_ad_revenue", "blended_roas", "mer"]
        ),
        ["20.0000|30.3000|1.52|2.92"]
    );

    // Without a blended Google Ads source every reported field is exact.
    let usd = metrics(&server, json!({"currency": "USD"}));
    assert_eq!(usd["approximate_source_fields"], json!([]));
    assert_eq!(usd["approximate_fields"], json!([]));
    let exact = fields(&usd, "exact_decimal_fields");
    assert!(exact.iter().any(|f| f == "blended_roas"), "{exact:?}");
    assert!(fields(&usd, "precision_notes").join(" ").contains("DOUBLE"));

    let response = server
        .handle_value(json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}))
        .unwrap();
    let description = response["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "data_commerce_metrics")
        .unwrap()["description"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(description.contains("DOUBLE"), "{description}");
}

#[test]
fn store_timezone_dates_events_on_the_local_calendar() {
    let fx = fixture_with("America/New_York");
    let doc = metrics(&fx.server(), json!({"currency": "EUR"}));
    assert_eq!(doc["store_timezone"], "America/New_York");
    // Midnight UTC is the previous evening in New York; the exchange sold at 00:05 UTC
    // on March 1 belongs to February 28. Google Ads reports its spend on its own
    // March 1, which is now a day without any Shopify event.
    assert_eq!(
        lines(
            &doc,
            &["event_date", "net_sales", "has_shopify_events", "ad_spend"]
        ),
        [
            "2026-01-30|100.0000|true|0.0000",
            "2026-02-01|-50.0000|true|0.0000",
            "2026-02-28|58.3125|true|0.0000",
            "2026-03-01|0.0000|false|20.0000"
        ]
    );
}

#[test]
fn metrics_never_write_any_file() {
    let fx = fixture();
    let before = tree(&fx.root);
    let server = fx.server();
    metrics(&server, json!({}));
    metrics(&server, json!({"granularity": "summary"}));
    assert_eq!(tree(&fx.root), before);

    // Without a ledger the metrics still work and nothing is created.
    fs::remove_dir_all(fx.root.join("state")).unwrap();
    let before = tree(&fx.root);
    let doc = metrics(&server, json!({}));
    assert_eq!(doc["latest_parity_status"], Value::Null);
    assert_eq!(doc["ledger_present"], false);
    assert_eq!(tree(&fx.root), before);
    assert!(!fx.root.join("state").exists());
}

#[test]
fn invalid_arguments_are_refused_before_any_database_is_opened() {
    let fx = fixture();
    let server = fx.server();
    for args in [
        json!({"start_date": "2026-13-01"}),
        json!({"start_date": "2026-1-01"}),
        json!({"end_date": "yesterday"}),
        json!({"start_date": "2026-03-02", "end_date": "2026-03-01"}),
        json!({"currency": "usd"}),
        json!({"currency": "US"}),
        json!({"currency": "ZZZ"}),
        json!({"currency": "XXX"}),
        json!({"currency": " USD"}),
        json!({"currency": "USD'; DROP TABLE x; --"}),
        json!({"granularity": "weekly"}),
        json!({"include_sql": "yes"}),
        json!({"shop": "shop"}),
    ] {
        let e = err(&server, "data_commerce_metrics", args.clone());
        assert_eq!(e["error"], "invalid_arguments", "{args}: {e}");
    }
}

#[test]
fn the_currency_filter_accepts_every_assigned_iso_code_including_xad() {
    let fx = fixture();
    // XAD (Arab Accounting Dinar) is assigned since ISO 4217 Amendment 179.
    let doc = metrics(&fx.server(), json!({"currency": "XAD"}));
    assert_eq!(doc["filters"]["currency"], "XAD");
    assert_eq!(doc["rows"], json!([]));
}

#[test]
fn connector_discovery_is_strict() {
    let fx = fixture();
    let server = fx.server();
    let e = err(
        &server,
        "data_commerce_metrics",
        json!({"shopify_connector": "nope"}),
    );
    assert_eq!(e["error"], "unknown_connector");
    let e = err(
        &server,
        "data_commerce_metrics",
        json!({"shopify_connector": "meta"}),
    );
    assert_eq!(e["error"], "not_shopify_connector");
    assert_eq!(
        metrics(&server, json!({"shopify_connector": "shop"}))["shopify_connector"],
        "shop"
    );

    // Two Shopify connectors: auto-discovery refuses to guess.
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let manifest = write_manifest(
        &root,
        &[
            rest_connector("shop", "shopify"),
            rest_connector("outlet", "shopify"),
        ],
        "UTC",
    );
    let server = McpServer::new(McpServerConfig::new(&manifest)).unwrap();
    let e = err(&server, "data_commerce_metrics", json!({}));
    assert_eq!(e["error"], "ambiguous_shopify_connector");

    // No Shopify connector at all.
    let manifest = write_manifest(&root, &[rest_connector("meta", "meta_ads")], "UTC");
    let server = McpServer::new(McpServerConfig::new(&manifest)).unwrap();
    let e = err(&server, "data_commerce_metrics", json!({}));
    assert_eq!(e["error"], "no_shopify_connector");
}

#[test]
fn missing_tables_and_symlinked_databases_are_refused() {
    let fx = fixture();
    let server = fx.server();
    let raw = fx.raw("shop_raw.duckdb");
    let moved = fx.root.join("elsewhere.duckdb");
    fs::rename(&raw, &moved).unwrap();
    let e = err(&server, "data_commerce_metrics", json!({}));
    assert_eq!(e["error"], "database_missing");
    symlink(&moved, &raw).unwrap();
    let e = err(&server, "data_commerce_metrics", json!({}));
    assert_eq!(e["error"], "symlink_refused");
    fs::remove_file(&raw).unwrap();

    duckdb::Connection::open(&raw)
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA src_shop; CREATE TABLE src_shop.orders (id BIGINT); CHECKPOINT;",
        )
        .unwrap();
    let e = err(&server, "data_commerce_metrics", json!({}));
    assert_eq!(e["error"], "shopify_tables_missing", "{e}");
    assert!(e["message"].as_str().unwrap().contains("order_line_items"));
}

#[test]
fn account_currencies_are_trimmed_and_validated_as_iso_codes_before_blending() {
    let fx = fixture();
    let meta = duckdb::Connection::open(fx.raw("meta_raw.duckdb")).unwrap();
    let meta_source = |accounts: &[&str]| -> (String, Value) {
        let values: Vec<String> = accounts
            .iter()
            .enumerate()
            .map(|(i, currency)| format!("('act_{i}', {currency})"))
            .collect();
        meta.execute_batch(&format!(
            "DELETE FROM src_meta.accounts;
             INSERT INTO src_meta.accounts VALUES {}; CHECKPOINT;",
            values.join(", ")
        ))
        .unwrap();
        let doc = metrics(&fx.server(), json!({}));
        assert_provenance_reproduces(&fx, &doc);
        let source = line(
            &doc["ad_sources"][0],
            &["connector", "currency", "status", "ad_blending_skipped"],
        );
        (source, doc)
    };
    const TAB: &str = "chr(9)";
    const NEWLINE: &str = "chr(10)";
    const CRLF: &str = "chr(13) || chr(10)";

    // Whitespace DuckDB's trim() leaves alone is still no currency, and anything that
    // is not a three-letter code is not one either.
    for accounts in [
        &[TAB, TAB][..],
        &[TAB],
        &[NEWLINE],
        &[CRLF],
        &["'  '"],
        &["' ' || chr(9) || chr(13) || chr(10)"],
        &["'USD'", TAB],
        &["'USD'", CRLF],
        &["'USD' || chr(10)", CRLF],
        &["'US'"],
        &["'USDX'"],
        &["'U$D'"],
        &["'US1'"],
        &["'U' || chr(9) || 'D'"],
        &["'ZZZ'"],
        &["'zzz'", "' ZZZ '"],
        &["'XXX'"],
        &["'USD'", "'ZZZ'"],
        &["'USD'", "'dollars'"],
        &["'USD'", "'EUR'", "''"],
    ] {
        let (source, doc) = meta_source(accounts);
        assert_eq!(source, "meta|null|currency_incomplete|true", "{accounts:?}");
        // Never blended: no row of any currency carries Meta's spend, and no row is
        // keyed by the raw account value.
        for r in doc["rows"].as_array().unwrap() {
            let currency = r["currency"].as_str().unwrap();
            assert!(
                currency.len() == 3 && currency.bytes().all(|b| b.is_ascii_uppercase()),
                "{accounts:?}: {r}"
            );
            if currency == "USD" {
                assert_eq!(r["ad_spend"], Value::Null, "{accounts:?}: {r}");
                assert_eq!(r["blended_roas"], Value::Null, "{accounts:?}: {r}");
                assert_eq!(r["mer"], Value::Null, "{accounts:?}: {r}");
            }
        }
        assert_eq!(
            doc["sql_provenance"]["blending_formula"]["blended_sources"],
            json!([{"provider": "google_ads", "connector": "gads", "currency": "EUR"}]),
            "{accounts:?}"
        );
    }

    // Surrounding whitespace and letter case do not make a second currency.
    for accounts in [
        &["'USD'", "'USD' || chr(10)"][..],
        &["chr(9) || 'USD' || chr(13) || chr(10)"],
        &["' usd '", "'USD'", "'Usd' || chr(9)"],
    ] {
        let (source, doc) = meta_source(accounts);
        assert_eq!(source, "meta|USD|ok|false", "{accounts:?}");
        assert!(
            doc["rows"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["currency"] == "USD" && r["ad_spend"].is_string()),
            "{accounts:?}: {doc}"
        );
    }

    // Assigned codes are accepted as the source's currency; "ZZZ" above is not one.
    for code in ["USD", "EUR", "GBP", "CAD", "AUD", "JPY"] {
        let (source, _) = meta_source(&[&format!("'{code}'")]);
        assert_eq!(source, format!("meta|{code}|ok|false"));
    }

    // Two real currencies stay ambiguous.
    let (source, _) = meta_source(&["'USD'", "'cad' || chr(10)"]);
    assert_eq!(source, "meta|null|currency_ambiguous|true");
}

#[test]
fn ad_sources_without_a_single_known_currency_are_never_blended() {
    let fx = fixture();
    duckdb::Connection::open(fx.raw("meta_raw.duckdb"))
        .unwrap()
        .execute_batch("INSERT INTO src_meta.accounts VALUES ('act_2', 'CAD'); CHECKPOINT;")
        .unwrap();
    fs::remove_file(fx.raw("gads_raw.duckdb")).unwrap();
    let doc = metrics(&fx.server(), json!({"currency": "USD"}));
    assert_eq!(
        doc["ad_sources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| line(s, &["connector", "currency", "status"]))
            .collect::<Vec<_>>(),
        ["meta|null|currency_ambiguous", "gads|null|database_missing"]
    );
    for r in doc["rows"].as_array().unwrap() {
        assert_eq!(r["ad_spend"], Value::Null, "{r}");
        assert_eq!(r["mer"], Value::Null, "{r}");
    }
}

#[test]
fn results_are_scrubbed_and_bounded_by_the_frame_budget() {
    let fx = fixture();
    duckdb::Connection::open(fx.raw("shop_raw.duckdb"))
        .unwrap()
        .execute_batch(&format!(
            "UPDATE src_shop.orders SET currency = '{SECRET}' WHERE id = 4; CHECKPOINT;"
        ))
        .unwrap();
    let doc = metrics(&fx.server(), json!({}));
    assert!(!doc.to_string().contains(SECRET), "{doc}");
    assert!(doc.to_string().contains("[REDACTED]"));

    let mut config = fx.config();
    config.max_response_bytes = 4096;
    let server = McpServer::new(config).unwrap();
    let response = server
        .handle_value(json!({"jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {"name": "data_commerce_metrics", "arguments": {"include_sql": false}}}))
        .unwrap();
    assert!(response.to_string().len() <= 4096);
    let doc: Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(doc["truncated"], true, "{doc}");
    assert!(doc["row_count"].as_u64().unwrap() < 15);
    assert_eq!(doc["row_count_total"], 15);
}

// ---------------------------------------------------------------- data_generate_from_openapi

fn catalog_openapi() -> Value {
    json!({
        "openapi": "3.1.0", "info": {"title":"Catalog", "version":"1"},
        "servers":[{"url":"https://catalog.example.com"}],
        "paths":{"/parts":{"get":{
            "parameters":[{"in":"query","name":"limit","schema":{"type":"integer"}}],
            "responses":{"200":{"description":"Parts","content":{"application/json":{"schema":{
                "type":"array","items":{"type":"object","properties":{"id":{"type":"integer"},"sku":{"type":"string"}}}
            }}}}}
        }}}
    })
}

/// Preview staging directories of this process still on disk.
fn staging_dirs() -> Vec<PathBuf> {
    let prefix = format!("archway-mcp-openapi-{}-", std::process::id());
    fs::read_dir(fs::canonicalize(std::env::temp_dir()).unwrap())
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
        .map(|e| e.path())
        .collect()
}

fn openapi_fixture() -> Fx {
    let lock = OPENAPI_TESTS.lock().unwrap_or_else(PoisonError::into_inner);
    let mut fx = fixture();
    fx._openapi = Some(lock);
    fs::create_dir_all(fx.root.join("specs")).unwrap();
    fs::create_dir_all(fx.root.join("drafts")).unwrap();
    fs::write(
        fx.root.join("specs/catalog.json"),
        catalog_openapi().to_string(),
    )
    .unwrap();
    fx
}

#[test]
fn openapi_dry_run_previews_and_verifies_offline_without_writing() {
    let fx = openapi_fixture();
    let before = tree(&fx.root);
    let doc = ok(
        &fx.server(),
        "data_generate_from_openapi",
        json!({"openapi_path": "specs/catalog.json"}),
    );
    assert_eq!(doc["tool"], "data_generate_from_openapi");
    assert_eq!(doc["status"], "preview");
    assert_eq!(doc["dry_run"], true);
    assert_eq!(doc["provider"], "catalog");
    assert_eq!(doc["dialect"], "duckdb");
    assert_eq!(doc["streams"][0]["name"], "parts");
    assert_eq!(doc["streams"][0]["path"], "/parts");
    assert_eq!(doc["entities"][0]["table_name"], "parts");
    assert_eq!(doc["verification"]["passed"], true, "{doc}");
    assert!(doc["verification"]["table_rows"]["parts"].as_u64().unwrap() > 0);
    assert!(doc["verification"]["compat_views_applied"].is_u64());
    assert!(
        doc["files"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "source.rest.json")
    );
    assert_eq!(tree(&fx.root), before, "dry run wrote files");
    // The private staging directory of the replay is gone, and the report says so.
    assert_eq!(doc["verification"]["staging_removed"], true, "{doc}");
    assert_eq!(staging_dirs(), Vec::<PathBuf>::new());

    let named = ok(
        &fx.server(),
        "data_generate_from_openapi",
        json!({"openapi_path": "specs/catalog.json", "name": "parts_feed",
               "dialect": "snowflake", "verify": false}),
    );
    assert_eq!(named["provider"], "parts_feed");
    assert_eq!(named["dialect"], "snowflake");
    assert_eq!(named["verification"], Value::Null);
    assert_eq!(tree(&fx.root), before);
}

/// The replay writes its DuckDB inside the directory it is handed and nowhere else, so
/// removing that one directory leaves nothing of the replay behind.
#[test]
fn openapi_replay_database_lives_and_dies_with_the_supplied_directory() {
    let fx = openapi_fixture();
    let pack = archway_data_rest::generate_openapi_pack(&fx.root.join("specs/catalog.json"), None)
        .unwrap();
    // Canonical, as the replay refuses a path through a symlinked temp directory.
    let staging = tempfile::tempdir_in(fs::canonicalize(std::env::temp_dir()).unwrap()).unwrap();
    let root = staging.path().join("pack");
    archway_data_rest::write_generated_pack(&pack, &root, false).unwrap();
    let replay = staging.path().join("replay");
    fs::create_dir(&replay).unwrap();
    let outside = (tree(&fx.root), tree(&root));

    let report = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(archway_data_rest::test_rest_source_offline_in_dir(
            &root.join("source.rest.json"),
            &root.join("fixtures"),
            &replay,
        ))
        .unwrap();
    assert!(report.passed);
    assert!(replay.join("offline.duckdb").is_file());
    // Nothing was written next to the supplied directory.
    assert_eq!((tree(&fx.root), tree(&root)), outside);
    assert_eq!(staging_dirs(), Vec::<PathBuf>::new());

    let dir = staging.path().to_path_buf();
    staging.close().unwrap();
    assert!(!dir.exists());
}

#[test]
fn openapi_non_duckdb_dialects_still_verify_in_an_ephemeral_duckdb() {
    let fx = openapi_fixture();
    let doc = ok(
        &fx.server(),
        "data_generate_from_openapi",
        json!({"openapi_path": "specs/catalog.json", "dialect": "postgres"}),
    );
    assert_eq!(doc["dialect"], "postgres");
    assert_eq!(doc["verification"]["passed"], true);
    assert_eq!(doc["verification"]["dialect"], "duckdb");
}

#[test]
fn openapi_writes_only_when_scaffolding_is_enabled_and_confined() {
    let fx = openapi_fixture();
    let args = json!({"openapi_path": "specs/catalog.json", "output_dir": "drafts/catalog"});
    let before = tree(&fx.root);
    let e = err(&fx.server(), "data_generate_from_openapi", args.clone());
    assert_eq!(e["error"], "scaffold_disabled");
    assert_eq!(tree(&fx.root), before);

    let server = fx.scaffold_server();
    let doc = ok(&server, "data_generate_from_openapi", args.clone());
    assert_eq!(doc["status"], "generated");
    assert_eq!(doc["dry_run"], false);
    assert_eq!(doc["output_dir"], "drafts/catalog");
    assert_eq!(doc["verification"]["passed"], true);
    let out = fx.root.join("drafts/catalog");
    let spec: Value =
        serde_json::from_slice(&fs::read(out.join("source.rest.json")).unwrap()).unwrap();
    assert_eq!(spec["name"], "catalog");
    assert!(out.join("erd-audit.json").is_file());
    assert!(out.join("compat_views.sql").is_file());

    // A second run refuses to overwrite unless forced.
    let e = err(&server, "data_generate_from_openapi", args.clone());
    assert_eq!(e["error"], "generate_refused", "{e}");
    let mut forced = args.clone();
    forced["force"] = json!(true);
    assert_eq!(
        ok(&server, "data_generate_from_openapi", forced)["status"],
        "generated"
    );
    // Verified writes and refused calls alike leave no staging directory behind.
    assert_eq!(staging_dirs(), Vec::<PathBuf>::new());

    // The tool writes files, so it is never accepted inside a batch.
    let batch = server
        .handle_value(json!([{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "data_generate_from_openapi", "arguments": args}}]))
        .unwrap();
    assert!(
        batch[0]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("single request")
    );
}

#[test]
fn openapi_paths_are_confined_to_the_manifest_directory() {
    let fx = openapi_fixture();
    let outside = tempfile::tempdir().unwrap();
    let outside_root = fs::canonicalize(outside.path()).unwrap();
    fs::write(
        outside_root.join("catalog.json"),
        catalog_openapi().to_string(),
    )
    .unwrap();
    symlink(
        outside_root.join("catalog.json"),
        fx.root.join("specs/linked.json"),
    )
    .unwrap();
    symlink(&outside_root, fx.root.join("specs/linked_dir")).unwrap();
    let escape = outside_root.join("catalog.json");
    let server = fx.scaffold_server();
    let before = tree(&fx.root);
    for (args, code) in [
        (json!({"openapi_path": "../escape.json"}), "path_refused"),
        (
            json!({"openapi_path": "specs/../../escape.json"}),
            "path_refused",
        ),
        (
            json!({"openapi_path": escape.to_str().unwrap()}),
            "path_refused",
        ),
        (
            json!({"openapi_path": "specs/linked.json"}),
            "symlink_refused",
        ),
        (
            json!({"openapi_path": "specs/linked_dir/catalog.json"}),
            "symlink_refused",
        ),
        (
            json!({"openapi_path": "specs/missing.json"}),
            "openapi_unreadable",
        ),
        (json!({"openapi_path": "specs"}), "openapi_unreadable"),
        (
            json!({"openapi_path": "specs/catalog.json", "output_dir": "../escape"}),
            "path_refused",
        ),
        (
            json!({"openapi_path": "specs/catalog.json", "output_dir": "specs/linked_dir/out"}),
            "symlink_refused",
        ),
        (
            json!({"openapi_path": "specs/catalog.json", "output_dir": "specs"}),
            "path_refused",
        ),
        (
            json!({"openapi_path": "specs/catalog.json", "name": "Bad-Name"}),
            "invalid_arguments",
        ),
        (
            json!({"openapi_path": "specs/catalog.json", "dialect": "oracle"}),
            "invalid_arguments",
        ),
        (
            json!({"openapi_path": "specs/catalog.json", "extra": 1}),
            "invalid_arguments",
        ),
        (json!({}), "invalid_arguments"),
    ] {
        let e = err(&server, "data_generate_from_openapi", args.clone());
        assert_eq!(e["error"], code, "{args}: {e}");
    }
    assert_eq!(tree(&fx.root), before);
    assert_eq!(fs::read_dir(&outside_root).unwrap().count(), 1);
    assert_eq!(staging_dirs(), Vec::<PathBuf>::new());

    // Oversized (> 2 MiB) inputs are refused.
    let mut big = catalog_openapi();
    big["info"]["description"] = json!("x".repeat(2 * 1024 * 1024));
    fs::write(fx.root.join("specs/big.json"), big.to_string()).unwrap();
    let e = err(
        &server,
        "data_generate_from_openapi",
        json!({"openapi_path": "specs/big.json"}),
    );
    assert_eq!(e["error"], "openapi_unreadable", "{e}");
}

#[test]
fn openapi_force_never_overwrites_its_own_input() {
    let fx = openapi_fixture();
    fs::create_dir_all(fx.root.join("drafts/self")).unwrap();
    fs::write(
        fx.root.join("drafts/self/source.rest.json"),
        catalog_openapi().to_string(),
    )
    .unwrap();
    let input = fs::read(fx.root.join("drafts/self/source.rest.json")).unwrap();
    let e = err(
        &fx.scaffold_server(),
        "data_generate_from_openapi",
        json!({"openapi_path": "drafts/self/source.rest.json",
               "output_dir": "drafts/self", "force": true}),
    );
    assert_eq!(e["error"], "generate_refused", "{e}");
    assert_eq!(
        fs::read(fx.root.join("drafts/self/source.rest.json")).unwrap(),
        input
    );
}

#[test]
fn openapi_writes_are_confined_to_the_scaffold_root_before_any_generation() {
    let fx = openapi_fixture();
    // Not an OpenAPI document: generating from it fails, so a refusal with another code
    // proves the write boundary is checked before any generation.
    fs::write(fx.root.join("specs/broken.json"), "{\"openapi\": 7}").unwrap();
    fs::create_dir_all(fx.root.join("elsewhere")).unwrap();
    let outside = tempfile::tempdir().unwrap();
    let outside_root = fs::canonicalize(outside.path()).unwrap();
    symlink(fx.root.join("drafts"), fx.root.join("linked_root")).unwrap();
    let before = tree(&fx.root);
    let refused = |server: &McpServer, output: &str, code: &str| {
        for input in ["specs/catalog.json", "specs/broken.json"] {
            let e = err(
                server,
                "data_generate_from_openapi",
                json!({"openapi_path": input, "output_dir": output, "force": true}),
            );
            assert_eq!(e["error"], code, "{output} from {input}: {e}");
        }
    };

    // allow_scaffold_root is a subdirectory of the manifest directory.
    let server = fx.scaffold_server();
    for output in [
        "elsewhere/catalog",
        "catalog",
        "specs/out",
        "draftsx/catalog",
        "drafts",
    ] {
        refused(&server, output, "path_refused");
    }
    let e = err(
        &server,
        "data_generate_from_openapi",
        json!({"openapi_path": "specs/catalog.json", "output_dir": "elsewhere/catalog"}),
    );
    assert!(
        e["message"]
            .as_str()
            .unwrap()
            .contains("allow_scaffold_root"),
        "{e}"
    );
    // Inside the root the same broken input does reach generation.
    let e = err(
        &server,
        "data_generate_from_openapi",
        json!({"openapi_path": "specs/broken.json", "output_dir": "drafts/catalog"}),
    );
    assert_eq!(e["error"], "openapi_invalid", "{e}");

    // allow_scaffold_root and the manifest directory are distinct directories: no
    // output_dir can satisfy both boundaries.
    let mut config = fx.config();
    config.allow_scaffold_root = Some(outside_root.clone());
    let server = McpServer::new(config).unwrap();
    for output in ["drafts/catalog", "elsewhere/catalog", "catalog"] {
        refused(&server, output, "path_refused");
    }
    refused(
        &server,
        outside_root.join("catalog").to_str().unwrap(),
        "path_refused",
    );

    // A symlinked scaffold root is refused like data_scaffold_source refuses it.
    let mut config = fx.config();
    config.allow_scaffold_root = Some(fx.root.join("linked_root"));
    let server = McpServer::new(config).unwrap();
    refused(&server, "drafts/catalog", "scaffold_root_unsafe");

    assert_eq!(tree(&fx.root), before);
    assert_eq!(fs::read_dir(&outside_root).unwrap().count(), 0);
    assert_eq!(staging_dirs(), Vec::<PathBuf>::new());

    // The boundary still admits a directory inside both.
    let doc = ok(
        &fx.scaffold_server(),
        "data_generate_from_openapi",
        json!({"openapi_path": "specs/catalog.json", "output_dir": "drafts/nested/catalog"}),
    );
    assert_eq!(doc["output_dir"], "drafts/nested/catalog");
    assert!(
        fx.root
            .join("drafts/nested/catalog/source.rest.json")
            .is_file()
    );
}
