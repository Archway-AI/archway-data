use serde_json::json;
mod common;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;

use archway_data_engine::refresh_store_views;
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{StoreManifest, StoreViewsMode};
use chrono::Utc;
use duckdb::Connection;

fn fixture(root: &Path) -> (StoreManifest, SyncLedger) {
    let root = root.canonicalize().unwrap();
    let manifest = common::manifest(&root);
    let ledger = SyncLedger::open(&manifest.state_root).unwrap();
    ledger
        .record_parity_status("first", "ok", Utc::now())
        .unwrap();
    let dir = manifest.work_root.join("analytics");
    fs::create_dir_all(&dir).unwrap();
    for (catalog, amount) in [("first", 1), ("second", 2)] {
        let db = Connection::open(dir.join(format!("{catalog}.duckdb"))).unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE amounts AS SELECT {amount} AS n;
            CREATE VIEW doubled AS SELECT n * 2 AS n FROM amounts;
            CREATE SCHEMA marts;
            CREATE TABLE marts.summary AS SELECT * FROM doubled"
        ))
        .unwrap();
    }
    (manifest, ledger)
}

fn check_db(path: &Path) {
    assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert!(!path.with_extension("duckdb.wal").exists());
}

#[test]
fn bootstrap_attaches_readonly_sources_and_catalog() {
    let root = tempfile::tempdir().unwrap();
    let (manifest, ledger) = fixture(root.path());
    let report = refresh_store_views(&manifest, &ledger).unwrap();
    assert_eq!(
        serde_json::to_value(report).unwrap(),
        json!({"status":"ok","mode":"bootstrap_sql","connectors":["first","second"]})
    );
    let dir = manifest.work_root.join("analytics");
    check_db(&dir.join("store_catalog.duckdb"));
    let script = dir.join("attach_store.sql");
    assert_eq!(
        script.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(&fs::read_to_string(script).unwrap())
        .unwrap();
    assert!(
        !db.query_row(
            "SELECT current_setting('enable_external_access')",
            [],
            |row| row.get::<_, bool>(0)
        )
        .unwrap()
    );
    let parity: String = db.query_row(
        "SELECT last_parity_status FROM store_catalog.main.store_catalog WHERE schema_alias='sales'",
        [], |row| row.get(0)
    ).unwrap();
    assert_eq!(parity, "ok");
    assert_eq!(
        db.query_row(
            "SELECT a.n+b.n FROM sales.main.amounts a, refunds.marts.summary b",
            [],
            |row| row.get::<_, i32>(0)
        )
        .unwrap(),
        5
    );
    assert!(db.execute_batch("DELETE FROM sales.main.amounts").is_err());
}

#[test]
fn standalone_snapshot_materializes_views_and_preserves_previous_on_collision() {
    let root = tempfile::tempdir().unwrap();
    let (mut manifest, ledger) = fixture(root.path());
    manifest.store_views.mode = StoreViewsMode::SnapshotCopy;
    let dir = manifest.work_root.join("analytics");
    let output = dir.join("store_analytics.duckdb");
    // Archway bookkeeping in a source is never copied into the store snapshot.
    Connection::open(dir.join("second.duckdb"))
        .unwrap()
        .execute_batch(
            "CREATE TABLE marts._archway_erasure_meta AS SELECT 'salt' AS salt;
             CREATE TABLE _archway_redacted_customers AS SELECT 'digest' AS d",
        )
        .unwrap();
    refresh_store_views(&manifest, &ledger).unwrap();
    check_db(&output);
    let copied: i64 = Connection::open(&output)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM duckdb_tables() WHERE starts_with(table_name, '_archway_')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(copied, 0);
    let first = dir.join("first.duckdb");
    Connection::open(&first)
        .unwrap()
        .execute_batch("UPDATE amounts SET n = 10; CREATE TABLE marts.amounts AS SELECT 99 AS n")
        .unwrap();
    assert!(refresh_store_views(&manifest, &ledger).is_err());
    fs::remove_file(first).unwrap();
    fs::remove_file(dir.join("second.duckdb")).unwrap();
    let db = Connection::open(output).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT a.n+b.n+c.n FROM sales.amounts a, refunds.doubled b, sales.summary c",
            [],
            |row| row.get::<_, i32>(0)
        )
        .unwrap(),
        7
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM duckdb_tables() WHERE schema_name IN ('sales','refunds')",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        6
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM store_catalog", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
}

#[test]
fn refuses_collisions_unsafe_aliases_symlinks_and_active_wal() {
    let root = tempfile::tempdir().unwrap();
    let (mut manifest, ledger) = fixture(root.path());
    manifest.store_views.enabled = false;
    assert_eq!(
        serde_json::to_value(refresh_store_views(&manifest, &ledger).unwrap()).unwrap(),
        json!({"status":"skipped","reason":"disabled"})
    );
    manifest.store_views.enabled = true;
    let spec = manifest.store_views.clone();
    for alias in ["REFUNDS", "temp", "x.y", "é"] {
        manifest.store_views.schema_map = vec![
            ("first".into(), alias.into()),
            ("second".into(), "refunds".into()),
        ];
        assert!(refresh_store_views(&manifest, &ledger).is_err());
    }
    manifest.store_views = spec.clone();
    for filename in [
        "FIRST.duckdb",
        "RAW_first.duckdb",
        "store_analytics.duckdb",
        "../outside.duckdb",
    ] {
        manifest.store_views.catalog_filename = filename.into();
        assert!(refresh_store_views(&manifest, &ledger).is_err());
    }
    manifest.store_views = spec;
    let dir = manifest.work_root.join("analytics");
    for name in [
        "attach_store.sql",
        "first.duckdb.wal",
        "missing.duckdb",
        "store_catalog.duckdb",
    ] {
        let link = dir.join(name);
        symlink(dir.join("second.duckdb"), &link).unwrap();
        assert!(refresh_store_views(&manifest, &ledger).is_err());
        fs::remove_file(link).unwrap();
    }
    fs::write(dir.join("store_catalog.duckdb.wal"), b"synthetic").unwrap();
    assert!(refresh_store_views(&manifest, &ledger).is_err());
    assert!(!dir.join("store_catalog.duckdb").exists());
}
