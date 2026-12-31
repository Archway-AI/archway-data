mod common;

use std::fs;
use std::os::unix::fs::symlink;

use archway_data_ledger::{ColumnFingerprint, SchemaDriftOutcome, SyncLedger};
use archway_data_manifest::{ConnectorKind, SchemaDriftPolicy, load_manifest};
use archway_data_ops::{DuckDbTableSnapshot, compute_sync_delta, render_metrics};
use chrono::Utc;
use common::{shopify, temp_root, write_manifest};
use duckdb::Connection;
use serde_json::json;

#[test]
fn snapshot_counts_only_user_tables_and_preserves_quoted_names() {
    let (_tmp, root) = temp_root();
    let path = root.join("source.duckdb");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            r#"
        CREATE SCHEMA "store.eu";
        CREATE TABLE "store.eu"."order""items" (id BIGINT NOT NULL, amount DECIMAL(10,2));
        INSERT INTO "store.eu"."order""items" VALUES (1, 2.5), (2, NULL);
        CREATE TABLE main."order""items" AS SELECT 42 AS id;
        CREATE TABLE main._dlt_loads AS SELECT 1 AS id;
        CREATE TABLE "store.eu"._dlt_version AS SELECT 1 AS id;
        CREATE SCHEMA store_staging;
        CREATE TABLE store_staging.items AS SELECT 1 AS id;
        CREATE VIEW main.derived AS SELECT * FROM main."order""items";
        CREATE TABLE main.adlt_orders (id INTEGER);
    "#,
        )
        .unwrap();
    let bytes = fs::read(&path).unwrap();
    let snapshot = DuckDbTableSnapshot::capture(&path).unwrap();
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(fs::read_dir(root).unwrap().count(), 1);
    assert_eq!(snapshot.db_file_bytes, bytes.len() as u64);
    assert_eq!(snapshot.table_rows.len(), 3);
    assert_eq!(
        snapshot.table_rows[&("main".into(), "adlt_orders".into())],
        0
    );
    assert_eq!(
        snapshot.table_rows[&("main".into(), "order\"items".into())],
        1
    );
    assert_eq!(
        snapshot.table_rows[&("store.eu".into(), "order\"items".into())],
        2
    );
    let declared =
        DuckDbTableSnapshot::capture_for_source(&path, ConnectorKind::DltSource, "store_staging")
            .unwrap();
    assert_eq!(declared.total_rows, 4);
    let native =
        DuckDbTableSnapshot::capture_for_source(&path, ConnectorKind::SqlSource, "main").unwrap();
    assert_eq!(native.total_rows, 6);
    assert_eq!(snapshot.total_rows, 3);
    assert_eq!(snapshot.schema_columns.len(), 4);
    let id = ColumnFingerprint {
        schema: "store.eu".into(),
        table: "order\"items".into(),
        column_name: "id".into(),
        data_type: "BIGINT".into(),
        is_nullable: false,
    };
    assert_eq!(snapshot.schema_columns[2], id);
    assert_eq!(
        snapshot.schema_columns[3],
        ColumnFingerprint {
            column_name: "amount".into(),
            data_type: "DECIMAL(10,2)".into(),
            is_nullable: true,
            ..id
        }
    );
    let first = compute_sync_delta(None, &snapshot);
    assert_eq!(first.rows_delta, 3);
    assert_eq!(first.per_table_deltas, snapshot.table_rows);
    assert_eq!(first.bytes_delta, bytes.len() as u64);
    assert_eq!(first.schema_columns, snapshot.schema_columns);
}

#[test]
fn deltas_persist_and_render_as_merchant_metrics() {
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![shopify("shop", "https://example.myshopify.com")],
        json!({}),
    ))
    .unwrap();
    let ledger = SyncLedger::open(&manifest.state_root).unwrap();
    let path = root.join("shop.duckdb");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "
        CREATE TABLE orders AS SELECT * FROM range(5);
        CREATE TABLE refunds AS SELECT * FROM range(2);
    ",
        )
        .unwrap();
    let before = DuckDbTableSnapshot::capture(&path).unwrap();
    let t = Utc::now();
    ledger
        .record_telemetry(
            "shop",
            "first",
            7,
            7,
            before.db_file_bytes,
            before.db_file_bytes,
            false,
            t,
        )
        .unwrap();
    assert_eq!(
        ledger
            .record_and_evaluate_schema_drift(
                "shop",
                SchemaDriftPolicy::Warn,
                &before.schema_columns,
                t
            )
            .unwrap(),
        SchemaDriftOutcome::Clean
    );
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "
        INSERT INTO orders SELECT * FROM range(5, 9);
        DELETE FROM refunds;
        CREATE TABLE customers AS SELECT 'fixture-row' AS name;
    ",
        )
        .unwrap();
    let after = DuckDbTableSnapshot::capture(&path).unwrap();
    let delta = compute_sync_delta(Some(&before), &after);
    assert_eq!((delta.rows_delta, delta.total_rows), (3, 10));
    assert_eq!(delta.per_table_deltas[&("main".into(), "orders".into())], 4);
    assert_eq!(
        delta.per_table_deltas[&("main".into(), "refunds".into())],
        0
    );
    assert_eq!(
        delta.per_table_deltas[&("main".into(), "customers".into())],
        1
    );
    let bytes = fs::metadata(&path).unwrap().len();
    assert_eq!(
        delta.bytes_delta,
        bytes.saturating_sub(before.db_file_bytes)
    );
    assert_eq!(delta.db_file_bytes, bytes);
    assert_eq!(compute_sync_delta(Some(&after), &before).rows_delta, 0);
    assert_eq!(compute_sync_delta(Some(&after), &after).bytes_delta, 0);

    let t = t + chrono::Duration::seconds(1);
    for policy in [SchemaDriftPolicy::Freeze, SchemaDriftPolicy::Warn] {
        ledger
            .record_and_evaluate_schema_drift("shop", policy, &delta.schema_columns, t)
            .unwrap();
    }
    ledger
        .record_telemetry(
            "shop",
            "next",
            delta.rows_delta,
            delta.total_rows,
            delta.bytes_delta,
            delta.db_file_bytes,
            true,
            t,
        )
        .unwrap();
    drop(ledger);
    let body = render_metrics(&manifest);
    let labels = r#"merchant_id="example-store",connector="shop""#;
    for line in [
        format!("archway_connector_rows_loaded_last{{{labels}}} 3"),
        format!("archway_connector_total_rows{{{labels}}} 10"),
        format!("archway_connector_db_bytes{{{labels}}} {bytes}"),
        format!("archway_schema_drift_events_total{{{labels},severity=\"warned\"}} 1"),
        format!("archway_schema_drift_events_total{{{labels},severity=\"frozen\"}} 1"),
        format!("archway_schema_drift_events_total{{{labels},severity=\"evolved\"}} 0"),
        "archway_worker_reused_total{merchant_id=\"example-store\"} 1".to_string(),
        "archway_worker_cold_spawn_total{merchant_id=\"example-store\"} 1".to_string(),
    ] {
        assert!(body.lines().any(|s| s == line), "missing {line}");
    }
    assert!(!body.contains("customers") && !body.contains("fixture-row"));
    assert_eq!(body, render_metrics(&manifest));
}

#[test]
fn missing_corrupt_and_symlinked_databases_are_refused_without_repair() {
    let (_tmp, root) = temp_root();
    let path = root.join("missing.duckdb");
    assert!(DuckDbTableSnapshot::capture(&path).is_err());
    assert!(!path.exists());
    fs::write(&path, b"unreadable database").unwrap();
    assert!(DuckDbTableSnapshot::capture(&path).is_err());
    assert_eq!(fs::read(&path).unwrap(), b"unreadable database");
    let actual = root.join("actual.duckdb");
    Connection::open(&actual)
        .unwrap()
        .execute_batch("CREATE TABLE t (id INTEGER)")
        .unwrap();
    let link = root.join("alias.duckdb");
    symlink(&actual, &link).unwrap();
    assert!(DuckDbTableSnapshot::capture(link).is_err());
    symlink(&path, root.join("actual.duckdb.wal")).unwrap();
    assert!(DuckDbTableSnapshot::capture(actual).is_err());
}
