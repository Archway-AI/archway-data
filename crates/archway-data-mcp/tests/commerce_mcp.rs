//! `data_commerce_metrics` and `data_generate_from_openapi`: exact event-date decimal
//! commerce metrics per `(event_date, currency)` and governed OpenAPI pack generation.
//! All data is synthetic.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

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
}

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
    assert_eq!(tools.len(), 13);
    assert_eq!(archway_data_mcp::tools::TOOL_NAMES.len(), 13);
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

#[test]
fn sql_provenance_reproduces_the_rows_exactly_and_is_read_only_guard_clean() {
    let fx = fixture();
    let server = fx.server();
    let args = json!({"currency": "EUR", "start_date": "2026-01-01"});
    let doc = metrics(&server, args.clone());
    let provenance = &doc["sql_provenance"];
    assert_eq!(provenance["dialect"], "duckdb");
    assert_eq!(provenance["database"], "raw:shop");
    assert_eq!(provenance["parameters"], json!(["2026-01-01", "EUR"]));
    let sql = provenance["sql"].as_str().unwrap();
    assert!(sql.contains("\"src_shop\".\"orders\""), "{sql}");
    assert!(sql.contains("GROUP BY event_date, currency"), "{sql}");
    archway_data_engine::sql_guard::validate_readonly_query(
        sql,
        archway_data_engine::sql_guard::Dialect::DuckDb,
    )
    .unwrap();
    assert_eq!(provenance["ad_sources"].as_array().unwrap().len(), 2);

    // Replaying the exact provenance SQL and parameters gives the same decimals.
    let con = duckdb::Connection::open_with_flags(
        fx.raw("shop_raw.duckdb"),
        duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)
            .unwrap(),
    )
    .unwrap();
    let replay = format!(
        "SELECT currency, CAST(net_sales AS VARCHAR) AS net FROM ({sql}) AS m \
         ORDER BY event_date, currency"
    );
    let mut stmt = con.prepare(&replay).unwrap();
    let replayed: Vec<String> = stmt
        .query_map(["2026-01-01", "EUR"], |r| {
            Ok(format!(
                "{}|{}",
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?
            ))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(replayed, lines(&doc, &["currency", "net_sales"]));
    assert_eq!(replayed.len(), 3);

    let bare = metrics(&server, json!({"include_sql": false}));
    assert!(bare.get("sql_provenance").is_none(), "{bare}");
}

#[test]
fn store_timezone_dates_events_on_the_local_calendar() {
    let fx = fixture_with("America/New_York");
    let doc = metrics(&fx.server(), json!({"currency": "EUR"}));
    assert_eq!(doc["store_timezone"], "America/New_York");
    // Midnight UTC is the previous evening in New York; the exchange sold at 00:05 UTC
    // on March 1 belongs to February 28.
    assert_eq!(
        lines(&doc, &["event_date", "net_sales"]),
        [
            "2026-01-30|100.0000",
            "2026-02-01|-50.0000",
            "2026-02-28|58.3125"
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

fn openapi_fixture() -> Fx {
    let fx = fixture();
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
            "generate_refused",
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
