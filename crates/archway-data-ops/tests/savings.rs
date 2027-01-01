mod common;

use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;

use archway_data_ledger::SyncLedger;
use archway_data_manifest::{connector_db_path, load_manifest};
use archway_data_ops::savings::{
    self, MarMethod, Pricing, SavingsError, estimate, measure_database, measure_duckdb_mar,
    measure_manifest, render_table, what_if,
};
use chrono::{DateTime, TimeDelta, Utc};
use common::{shopify, stripe, temp_root, write_manifest};
use duckdb::Connection;
use serde_json::json;

fn as_of() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-12-31T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}

/// Raw REST-loader-shaped tables: `orders` with keys re-extracted inside and outside the
/// window, a child table, a key-less append table and a table without timestamps.
fn raw_db(path: &Path) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    Connection::open(path)
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA src_shop;
             CREATE TABLE src_shop.orders (_archway_pk VARCHAR, _archway_cursor VARCHAR,
               _archway_extracted_at VARCHAR, _archway_raw_json VARCHAR, id BIGINT);
             INSERT INTO src_shop.orders VALUES
               ('1', NULL, '2026-12-30T10:00:00+00:00', '{}', 1),
               ('1', NULL, '2026-12-31T00:00:00Z', '{}', 1),
               ('2', NULL, '2026-12-02T00:00:00Z', '{}', 2),
               ('3', NULL, '2026-11-30T23:59:59Z', '{}', 3),
               ('4', NULL, '2027-01-02T00:00:00Z', '{}', 4),
               (NULL, NULL, '2026-12-15T00:00:00Z', '{}', 5);
             CREATE TABLE src_shop.order_line_items (_archway_pk VARCHAR,
               _archway_extracted_at VARCHAR, _archway_parent_pk VARCHAR, sku VARCHAR);
             INSERT INTO src_shop.order_line_items VALUES
               ('1:0', '2026-12-30T10:00:00Z', '1', 'A'), ('1:1', '2026-12-30T10:00:00Z', '1', 'B'),
               ('3:0', '2026-10-01T00:00:00Z', '3', 'C');
             CREATE TABLE src_shop.events (_archway_extracted_at VARCHAR, kind VARCHAR);
             INSERT INTO src_shop.events VALUES ('2026-12-20T00:00:00Z', 'a'),
               ('2026-12-21T00:00:00Z', 'a'), ('2025-01-01T00:00:00Z', 'b');
             CREATE TABLE main.legacy (id INTEGER);
             INSERT INTO main.legacy SELECT * FROM range(7);
             CREATE TABLE src_shop._archway_rest_state (stream_name VARCHAR);
             INSERT INTO src_shop._archway_rest_state VALUES ('orders');
             CREATE TABLE main._dlt_loads (load_id VARCHAR);
             INSERT INTO main._dlt_loads VALUES ('x');
             CHECKPOINT;",
        )
        .unwrap();
}

fn files_under(root: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                out.push((path.display().to_string(), fs::read(&path).unwrap()));
            }
        }
    }
    out.sort();
    out
}

#[test]
fn trailing_window_counts_distinct_keys_and_labels_upper_bounds() {
    let (_tmp, root) = temp_root();
    let path = root.join("shop_raw.duckdb");
    raw_db(&path);
    let before = files_under(&root);
    let tables = measure_duckdb_mar(&path, as_of()).unwrap();
    // Strictly read-only: no byte, WAL, lock sidecar or new file.
    assert_eq!(files_under(&root), before);

    let by_name = |t: &str| tables.iter().find(|m| m.table == t).unwrap();
    assert_eq!(
        tables.iter().map(|t| t.table.as_str()).collect::<Vec<_>>(),
        ["legacy", "events", "order_line_items", "orders"]
    );
    let orders = by_name("orders");
    // pk 1 twice (one distinct), pk 2 inside, pk 3 just outside, pk 4 after as_of, one
    // key-less row inside.
    assert_eq!(
        (orders.method, orders.mar, orders.table_rows),
        (MarMethod::DistinctPkTrailing30d, 3, 6)
    );
    assert_eq!(by_name("order_line_items").mar, 2);
    let events = by_name("events");
    assert_eq!((events.method, events.mar), (MarMethod::RowsTrailing30d, 2));
    let legacy = by_name("legacy");
    assert_eq!(
        (legacy.method, legacy.mar, legacy.table_rows),
        (MarMethod::TableRowCountUpperBound, 7, 7)
    );

    let connector = measure_database("shop", &path, as_of()).unwrap();
    assert_eq!(connector.mar, 3 + 2 + 2 + 7);
    assert_eq!(connector.method, Some(MarMethod::TableRowCountUpperBound));
    let report = estimate(
        "measured",
        vec![connector],
        Pricing::default(),
        as_of(),
        Vec::new(),
    )
    .unwrap();
    assert!(report.includes_upper_bounds);
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(
        json["connectors"][0]["method"],
        "table_row_count_upper_bound"
    );
    assert_eq!(
        json["connectors"][0]["tables"][3]["method"],
        "distinct_pk_trailing_30d"
    );
    assert!(render_table(&report).contains("upper bound"));
}

#[test]
fn unparseable_timestamps_fall_back_to_the_labeled_upper_bound() {
    let (_tmp, root) = temp_root();
    let path = root.join("odd.duckdb");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TABLE t (_archway_pk VARCHAR, _archway_extracted_at VARCHAR);
             INSERT INTO t VALUES ('1', 'not a time'), ('2', NULL);",
        )
        .unwrap();
    let tables = measure_duckdb_mar(&path, as_of()).unwrap();
    assert_eq!(tables[0].method, MarMethod::TableRowCountUpperBound);
    assert_eq!(tables[0].mar, 2);
}

#[test]
fn manifest_measurement_cross_checks_ledger_telemetry() {
    let (_tmp, root) = temp_root();
    let manifest_path = write_manifest(
        &root,
        vec![
            shopify("shopify", "https://example-shop.myshopify.com"),
            stripe("stripe", "https://api.stripe.com"),
        ],
        json!({}),
    );
    let manifest = load_manifest(&manifest_path).unwrap();
    let db = connector_db_path(&manifest, &manifest.connectors[0]).unwrap();
    raw_db(&db);
    let ledger = SyncLedger::open(&manifest.state_root).unwrap();
    ledger
        .record_telemetry(
            "shopify",
            "run-1",
            9,
            21,
            1024,
            4096,
            None,
            as_of() - TimeDelta::days(2),
        )
        .unwrap();
    drop(ledger);
    let before = files_under(&root);

    let mut warnings = Vec::new();
    let connectors = measure_manifest(&manifest, as_of(), &mut warnings).unwrap();
    assert_eq!(files_under(&root), before);
    assert!(warnings.is_empty(), "{warnings:?}");
    assert_eq!(connectors.len(), 2);
    let shop = &connectors[0];
    assert_eq!((shop.status, shop.mar), ("measured", 14));
    let check = shop.ledger_cross_check.as_ref().unwrap();
    assert_eq!(check.source, "connector_telemetry.latest");
    assert!(check.within_window);
    assert_eq!((check.latest_rows_loaded, check.latest_total_rows), (9, 21));
    assert!(check.mar_within_total_rows);
    let stripe = &connectors[1];
    assert_eq!(
        (stripe.status, stripe.mar, stripe.method),
        ("no_local_database", 0, None)
    );

    let report = estimate(
        "measured",
        connectors,
        Pricing::default(),
        as_of(),
        warnings,
    )
    .unwrap();
    assert_eq!(report.total_mar, 14);
    let table = render_table(&report);
    assert!(table.contains("no local database"), "{table}");
}

#[test]
fn what_if_mode_and_custom_pricing_are_transparent() {
    let report = what_if(5_000_000, Pricing::default(), as_of()).unwrap();
    let v = serde_json::to_value(&report).unwrap();
    assert_eq!(v["schema"], savings::SAVINGS_SCHEMA);
    assert_eq!(v["mode"], "what_if");
    assert_eq!(v["estimates_only"], true);
    assert_eq!(v["window_days"], 30);
    assert_eq!(v["total_mar"], 5_000_000);
    assert_eq!(v["connectors"][0]["method"], "what_if");
    assert_eq!(v["costs"]["fivetran"]["monthly_usd"], 2500.0);
    assert_eq!(v["costs"]["airbyte"]["annual_usd"], 900.0);
    assert_eq!(v["costs"]["archway_self_hosted"]["monthly_usd"], 12.0);
    assert_eq!(v["savings"]["vs_fivetran_annual_usd"], 29_856.0);
    let sources: Vec<_> = v["assumptions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["source_url"].clone())
        .collect();
    assert_eq!(
        sources,
        [
            json!(savings::FIVETRAN_PRICING_URL),
            json!(savings::AIRBYTE_PRICING_URL),
            json!(null)
        ]
    );
    assert!(v["disclaimer"].as_str().unwrap().contains("quote"));

    let custom = Pricing {
        fivetran_usd_per_million_mar: 100.0,
        airbyte_usd_per_million_rows: 1.0,
        host_monthly_usd: 30.0,
    };
    let r = what_if(1_000_000, custom, as_of()).unwrap();
    assert_eq!(r.costs.fivetran.monthly_usd, 100.0);
    assert_eq!(r.costs.airbyte.monthly_usd, 1.0);
    assert_eq!(r.savings.vs_fivetran_monthly_usd, 70.0);
    // Self-hosting can cost more than a small vendor bill; the sign is kept.
    assert_eq!(r.savings.vs_airbyte_annual_usd, -348.0);
    assert_eq!(r.assumptions[2].value, 30.0);

    let bad = Pricing {
        airbyte_usd_per_million_rows: f64::NAN,
        ..Pricing::default()
    };
    assert_eq!(
        what_if(1, bad, as_of()).unwrap_err(),
        SavingsError::InvalidPricing("airbyte_usd_per_million_rows")
    );
    assert_eq!(
        what_if(savings::MAX_WHAT_IF_MAR + 1, Pricing::default(), as_of()).unwrap_err(),
        SavingsError::InvalidMar
    );
}

#[test]
fn refuses_symlinks_and_never_creates_missing_files() {
    let (_tmp, root) = temp_root();
    let real = root.join("real.duckdb");
    raw_db(&real);
    let link = root.join("link.duckdb");
    symlink(&real, &link).unwrap();
    assert_eq!(
        measure_duckdb_mar(&link, as_of()).unwrap_err(),
        SavingsError::InvalidFile
    );
    fs::create_dir(root.join("dir")).unwrap();
    symlink(root.join("dir"), root.join("dirlink")).unwrap();
    fs::copy(&real, root.join("dir/copy.duckdb")).unwrap();
    assert_eq!(
        measure_duckdb_mar(&root.join("dirlink/copy.duckdb"), as_of()).unwrap_err(),
        SavingsError::InvalidFile
    );
    // A symlinked WAL sidecar is refused too.
    symlink(root.join("elsewhere"), root.join("real.duckdb.wal")).unwrap();
    assert_eq!(
        measure_duckdb_mar(&real, as_of()).unwrap_err(),
        SavingsError::InvalidFile
    );
    let missing = root.join("missing.duckdb");
    assert_eq!(
        measure_duckdb_mar(&missing, as_of()).unwrap_err(),
        SavingsError::InvalidFile
    );
    assert!(!missing.exists());
    // Errors never echo paths or SQL.
    assert!(!SavingsError::InvalidFile.to_string().contains('/'));
}
