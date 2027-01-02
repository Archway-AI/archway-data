use archway_data_engine::{
    CONTENT_VERIFICATION_SCHEMA, ContentTarget, EngineError, verify_connector_contents,
    verify_contents,
};
use duckdb::{Config, Connection};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, os::unix::fs::symlink, path::Path};
use tempfile::{TempDir, tempdir};

const PII: [&str; 4] = [
    "private1@example.invalid",
    "private2@example.invalid",
    "Jane Privateperson",
    "gid://shopify/Order/9001",
];

const SHOP: &str = "
CREATE TABLE orders AS SELECT * FROM (VALUES
    ('gid://shopify/Order/9001', 'private1@example.invalid', 'USD', 12345678901234.1234::DECIMAL(18,4), 10::BIGINT),
    ('gid://shopify/Order/9002', 'private2@example.invalid', 'USD', 0.0001::DECIMAL(18,4), 5::BIGINT),
    ('gid://shopify/Order/9003', 'Jane Privateperson', 'EUR', 19.9900::DECIMAL(18,4), NULL::BIGINT)
) AS t(id, email, currency, total_price, total_tax);
CREATE TABLE customer_history AS SELECT * FROM (VALUES
    (1, TIMESTAMP '2026-01-01', TIMESTAMP '2026-02-01', false, 'Jane Privateperson'),
    (1, TIMESTAMP '2026-02-01', TIMESTAMP '9999-12-31', true, 'Jane Privateperson'),
    (2, TIMESTAMP '2026-01-05', TIMESTAMP '9999-12-31', true, 'private2@example.invalid')
) AS t(id, _fivetran_start, _fivetran_end, _fivetran_active, name);
CREATE TABLE ad_spend AS SELECT * FROM (VALUES (1.5::DOUBLE), (2.25::DOUBLE)) AS t(spend);
CREATE TABLE _archway_state AS SELECT 1 AS x;
";

fn digest(path: &Path) -> String {
    hex::encode(Sha256::digest(fs::read(path).unwrap()))
}

fn write(path: &Path, sql: &str) {
    Connection::open_with_flags(
        path,
        Config::default().enable_autoload_extension(false).unwrap(),
    )
    .unwrap()
    .execute_batch(sql)
    .unwrap();
}

fn setup(sql: &str) -> (TempDir, ContentTarget) {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("shop.duckdb");
    write(
        &db_path,
        &format!("CREATE SCHEMA src_shop; SET schema='src_shop'; {sql} CHECKPOINT;"),
    );
    let target = ContentTarget {
        connector: "shop".into(),
        provider: "shopify".into(),
        dataset_name: "src_shop".into(),
        db_path,
        primary_keys: BTreeMap::from([
            ("orders".into(), vec!["id".into()]),
            (
                "customer_history".into(),
                vec!["id".into(), "_fivetran_start".into()],
            ),
        ]),
        generation_sha256: None,
        ..Default::default()
    };
    (dir, target)
}

fn table<'r>(
    report: &'r archway_data_engine::ConnectorContentReport,
    name: &str,
) -> &'r archway_data_engine::TableContentReport {
    report.tables.iter().find(|t| t.table == name).unwrap()
}

#[test]
fn clean_contents_are_reproducible_unchanged_and_free_of_row_values() {
    let (_dir, mut target) = setup(SHOP);
    let before = digest(&target.db_path);
    target.generation_sha256 = Some(before.clone());
    let report = verify_contents(std::slice::from_ref(&target)).unwrap();
    assert_eq!(report.schema, CONTENT_VERIFICATION_SCHEMA);
    assert_eq!(report.status, "ok");
    let shop = &report.connectors[0];
    assert_eq!(shop.db_sha256, before);
    assert_eq!(shop.generation_matches, Some(true));
    assert_eq!(digest(&target.db_path), before, "database was modified");
    assert!(!target.db_path.with_extension("duckdb.wal").exists());
    let names: Vec<_> = shop.tables.iter().map(|t| t.table.as_str()).collect();
    assert_eq!(names, ["ad_spend", "customer_history", "orders"]);

    let orders = table(shop, "orders");
    assert_eq!(orders.row_count, 3);
    assert_eq!(orders.primary_key_columns, ["id"]);
    assert_eq!(orders.primary_key_source, "spec");
    assert_eq!(orders.duplicate_pk_rows, Some(0));
    assert_eq!(orders.content_sha256.len(), 64);
    assert_eq!(orders.scd2_multiple_active_rows, None);
    let history = table(shop, "customer_history");
    assert_eq!(history.scd2_multiple_active_rows, Some(0));
    assert_eq!(history.scd2_overlap_rows, Some(0));
    assert_eq!(table(shop, "ad_spend").primary_key_source, "none");

    // Same contents in a freshly written file: same row digests, same file bytes are
    // not required but the content digest is.
    let (_again, twin) = setup(SHOP);
    let second = verify_connector_contents(&twin).unwrap();
    for (a, b) in shop.tables.iter().zip(&second.tables) {
        assert_eq!(a.content_sha256, b.content_sha256, "{}", a.table);
    }
    let repeat = verify_connector_contents(&target).unwrap();
    assert_eq!(repeat.db_sha256, before);

    let json = serde_json::to_string(&report).unwrap();
    for secret in PII {
        assert!(!json.contains(secret), "{secret} leaked: {json}");
    }
}

#[test]
fn row_order_does_not_change_the_content_digest_but_a_value_does() {
    let (_a, a) = setup("CREATE TABLE t AS SELECT * FROM (VALUES (1, 'x'), (2, 'y')) v(id, s);");
    let (_b, b) = setup("CREATE TABLE t AS SELECT * FROM (VALUES (2, 'y'), (1, 'x')) v(id, s);");
    let (_c, c) = setup("CREATE TABLE t AS SELECT * FROM (VALUES (1, 'x'), (2, 'z')) v(id, s);");
    let sha = |t: &ContentTarget| {
        verify_connector_contents(t).unwrap().tables[0]
            .content_sha256
            .clone()
    };
    assert_eq!(sha(&a), sha(&b));
    assert_ne!(sha(&a), sha(&c));
    // Loader bookkeeping that changes on every load is not content.
    let (_d, d) = setup(
        "CREATE TABLE t AS SELECT * FROM (VALUES (1, 'x', 'load-1'), (2, 'y', 'load-1'))
         v(id, s, _archway_extracted_at);",
    );
    assert_eq!(sha(&a), sha(&d));
}

#[test]
fn an_injected_duplicate_primary_key_fails() {
    let (_dir, target) = setup(SHOP);
    write(
        &target.db_path,
        "INSERT INTO src_shop.orders VALUES
           ('gid://shopify/Order/9001', 'private1@example.invalid', 'USD', 1, 1),
           ('gid://shopify/Order/9001', 'private1@example.invalid', 'USD', 1, 1);
         CHECKPOINT;",
    );
    let before = digest(&target.db_path);
    let report = verify_contents(std::slice::from_ref(&target)).unwrap();
    assert_eq!(report.status, "anomaly");
    let orders = table(&report.connectors[0], "orders");
    assert_eq!(orders.duplicate_pk_rows, Some(2));
    assert_eq!(orders.status, "anomaly");
    assert_eq!(digest(&target.db_path), before);
    let json = serde_json::to_string(&report).unwrap();
    assert!(!json.contains("gid://shopify/Order/9001"), "{json}");
}

#[test]
fn the_loader_key_column_is_used_when_no_key_is_declared() {
    let (_dir, target) = setup(
        "CREATE TABLE items AS SELECT * FROM (VALUES ('a', 1), ('a', 2), ('b', 3)) v(_archway_pk, n);",
    );
    let report = verify_connector_contents(&target).unwrap();
    let items = &report.tables[0];
    assert_eq!(items.primary_key_source, "archway_pk");
    assert_eq!(items.duplicate_pk_rows, Some(1));
    assert_eq!(report.status, "anomaly");
}

#[test]
fn a_declared_key_missing_from_the_table_fails_the_table() {
    let (_dir, mut target) = setup(SHOP);
    target
        .primary_keys
        .insert("orders".into(), vec!["order_number".into()]);
    let report = verify_connector_contents(&target).unwrap();
    let orders = table(&report, "orders");
    assert_eq!(orders.status, "anomaly");
    assert!(orders.error.is_some());
}

#[test]
fn scd2_multiple_active_rows_are_caught() {
    let (_dir, target) = setup(SHOP);
    write(
        &target.db_path,
        "INSERT INTO src_shop.customer_history VALUES
           (2, TIMESTAMP '2027-01-01', TIMESTAMP '9999-12-31', true, 'x');
         CHECKPOINT;",
    );
    let report = verify_contents(&[target]).unwrap();
    assert_eq!(report.status, "anomaly");
    let history = table(&report.connectors[0], "customer_history");
    assert_eq!(history.scd2_multiple_active_rows, Some(1));
    // The earlier open row [2026-01-05, 9999) now overlaps the new one too.
    assert_eq!(history.scd2_overlap_rows, Some(1));
    assert_eq!(history.duplicate_pk_rows, Some(0));
}

#[test]
fn scd2_overlapping_intervals_are_caught() {
    let (_dir, target) = setup(SHOP);
    write(
        &target.db_path,
        "INSERT INTO src_shop.customer_history VALUES
           (1, TIMESTAMP '2026-01-15', TIMESTAMP '2026-01-20', false, 'x');
         CHECKPOINT;",
    );
    let report = verify_connector_contents(&target).unwrap();
    let history = table(&report, "customer_history");
    assert_eq!(history.scd2_multiple_active_rows, Some(0));
    assert_eq!(history.scd2_overlap_rows, Some(1));
    assert_eq!(report.status, "anomaly");
}

#[test]
fn money_totals_are_exact_per_currency_and_column() {
    let (_dir, target) = setup(SHOP);
    let report = verify_connector_contents(&target).unwrap();
    let totals: Vec<_> = table(&report, "orders")
        .monetary_totals
        .iter()
        .map(|m| {
            (
                m.column.as_str(),
                m.currency.as_str(),
                m.total.as_str(),
                m.non_null_count,
            )
        })
        .collect();
    assert_eq!(
        totals,
        [
            ("total_price", "EUR", "19.990000", 1),
            ("total_price", "USD", "12345678901234.123500", 2),
            ("total_tax", "EUR", "0.000000", 0),
            ("total_tax", "USD", "15.000000", 2),
        ]
    );
    assert_eq!(table(&report, "orders").status, "ok");
    let (_text, text) = setup(
        "CREATE TABLE lines AS SELECT * FROM (VALUES ('1.10'), ('2.205'), ('n/a'), (NULL)) v(price);
         CREATE TABLE metafields AS SELECT * FROM (VALUES ('blue'), ('large')) v(value);",
    );
    let text = verify_connector_contents(&text).unwrap();
    let lines = table(&text, "lines");
    let price = &lines.monetary_totals[0];
    assert_eq!(
        (
            price.total.as_str(),
            price.non_null_count,
            price.malformed_count,
            price.precision_loss_count
        ),
        ("3.305000", 3, 1, 0)
    );
    // A malformed value in a recognized money column is an anomaly, not silently dropped.
    assert_eq!(lines.status, "anomaly");
    assert!(table(&text, "metafields").monetary_totals.is_empty());
    assert_eq!(table(&text, "metafields").status, "ok");

    let spend = &table(&report, "ad_spend").monetary_totals;
    assert_eq!(spend.len(), 1);
    assert_eq!(
        (spend[0].currency.as_str(), spend[0].total.as_str()),
        ("UNSCOPED", "3.750000")
    );
}

#[test]
fn symlinks_active_wal_and_missing_databases_fail_closed_without_writing() {
    let (dir, target) = setup(SHOP);
    let before = digest(&target.db_path);

    let link = dir.path().join("link.duckdb");
    symlink(&target.db_path, &link).unwrap();
    let mut linked = target.clone();
    linked.db_path = link;
    assert!(verify_connector_contents(&linked).is_err());

    let real_dir = dir.path().join("real");
    fs::create_dir(&real_dir).unwrap();
    fs::copy(&target.db_path, real_dir.join("shop.duckdb")).unwrap();
    symlink(&real_dir, dir.path().join("alias")).unwrap();
    let mut through = target.clone();
    through.db_path = dir.path().join("alias/shop.duckdb");
    assert!(verify_connector_contents(&through).is_err());

    let wal = dir.path().join("shop.duckdb.wal");
    fs::write(&wal, b"pending").unwrap();
    assert!(matches!(
        verify_connector_contents(&target),
        Err(EngineError::ActiveWal)
    ));
    assert_eq!(fs::read(&wal).unwrap(), b"pending");
    fs::remove_file(&wal).unwrap();

    let mut missing = target.clone();
    missing.db_path = dir.path().join("absent.duckdb");
    assert!(verify_connector_contents(&missing).is_err());
    assert!(!missing.db_path.exists());

    let mut bad = target.clone();
    bad.dataset_name = "src shop; DROP".into();
    assert!(matches!(
        verify_connector_contents(&bad),
        Err(EngineError::InvalidInput)
    ));
    assert_eq!(digest(&target.db_path), before);
}

#[test]
fn an_empty_raw_schema_is_not_reported_as_verified() {
    let (_dir, mut target) = setup("");
    target.dataset_name = "src_other".into();
    let report = verify_connector_contents(&target).unwrap();
    assert_eq!(report.status, "anomaly");
    assert!(report.tables.is_empty());
    assert!(report.error.is_some());
}

/// Native loader history rows: `_archway_pk` is the business key, versions are
/// `[valid_from, valid_to)` in the loader's `to_rfc3339()` text, the current one open.
const NATIVE: &str = "
CREATE TABLE customers AS SELECT * FROM (VALUES
    ('k1', 1, 'Jane Privateperson', '2026-01-01T00:00:00.000000001+00:00', '2026-02-01T00:00:00.5+00:00', false),
    ('k1', 1, 'Jane Privateperson', '2026-02-01T00:00:00.5+00:00', '2026-03-01T00:00:00+00:00', false),
    ('k1', 1, 'private1@example.invalid', '2026-03-01T00:00:00+00:00', NULL, true),
    ('k2', 2, 'private2@example.invalid', '2026-01-05T00:00:00+00:00', NULL, true)
) AS t(_archway_pk, id, name, _archway_valid_from, _archway_valid_to, _archway_is_current);
";

fn native() -> (TempDir, ContentTarget) {
    let (dir, mut target) = setup(NATIVE);
    target.primary_keys.clear();
    target.scd2_tables.insert("customers".into());
    (dir, target)
}

#[test]
fn native_scd2_history_with_several_versions_per_key_verifies() {
    let (_dir, target) = native();
    let report = verify_connector_contents(&target).unwrap();
    let customers = table(&report, "customers");
    assert_eq!(customers.status, "ok", "{customers:?}");
    assert_eq!(customers.scd2_layout, Some("archway"));
    assert_eq!(customers.scd2_business_key_columns, ["_archway_pk"]);
    assert_eq!(
        customers.primary_key_columns,
        ["_archway_pk", "_archway_valid_from"]
    );
    // Three versions of k1 are not duplicate keys.
    assert_eq!(customers.duplicate_pk_rows, Some(0));
    assert_eq!(customers.null_pk_rows, Some(0));
    assert_eq!(customers.scd2_multiple_active_rows, Some(0));
    assert_eq!(customers.scd2_overlap_rows, Some(0));
    assert_eq!(customers.scd2_invalid_interval_rows, Some(0));
    assert_eq!(report.status, "ok");

    // A declared business key works the same way.
    let (_dir, mut declared) = native();
    declared
        .primary_keys
        .insert("customers".into(), vec!["id".into()]);
    let report = verify_connector_contents(&declared).unwrap();
    let customers = table(&report, "customers");
    assert_eq!(customers.status, "ok", "{customers:?}");
    assert_eq!(customers.primary_key_columns, ["id", "_archway_valid_from"]);

    // Without a declared disposition the native layout is still detected from columns.
    let (_dir, mut detected) = native();
    detected.scd2_tables.clear();
    let report = verify_connector_contents(&detected).unwrap();
    assert_eq!(table(&report, "customers").scd2_layout, Some("archway"));
    assert_eq!(report.status, "ok");
}

fn native_with(extra: &str) -> archway_data_engine::ConnectorContentReport {
    let (_dir, target) = native();
    write(&target.db_path, &format!("{extra}; CHECKPOINT;"));
    verify_connector_contents(&target).unwrap()
}

#[test]
fn native_scd2_duplicate_versions_multiple_active_rows_and_overlaps_fail() {
    let duplicate = native_with(
        "INSERT INTO src_shop.customers VALUES
           ('k2', 2, 'x', '2026-01-05T00:00:00+00:00', '2026-01-06T00:00:00+00:00', false)",
    );
    let customers = table(&duplicate, "customers");
    assert_eq!(customers.duplicate_pk_rows, Some(1));
    assert_eq!(customers.status, "anomaly");

    let active = native_with(
        "UPDATE src_shop.customers SET _archway_is_current = true WHERE _archway_pk = 'k1'",
    );
    let customers = table(&active, "customers");
    assert_eq!(customers.scd2_multiple_active_rows, Some(2));
    assert_eq!(customers.scd2_overlap_rows, Some(0));
    assert_eq!(customers.status, "anomaly");

    // Offsets: 2026-02-01T03:00+02:00 is 01:00Z, inside the first version.
    let overlap = native_with(
        "INSERT INTO src_shop.customers VALUES
           ('k1', 1, 'x', '2026-01-15T03:00:00+02:00', '2026-01-20T00:00:00Z', false)",
    );
    let customers = table(&overlap, "customers");
    assert_eq!(customers.scd2_overlap_rows, Some(1));
    assert_eq!(customers.duplicate_pk_rows, Some(0));
    assert_eq!(customers.status, "anomaly");

    let reversed = native_with(
        "INSERT INTO src_shop.customers VALUES
           ('k3', 3, 'x', '2026-02-01T00:00:00Z', '2026-01-01T00:00:00Z', false),
           ('k4', 4, 'x', 'not a time', NULL, true)",
    );
    let customers = table(&reversed, "customers");
    assert_eq!(customers.scd2_invalid_interval_rows, Some(2));
    assert_eq!(customers.status, "anomaly");
}

#[test]
fn a_declared_scd2_table_without_history_columns_is_not_verified() {
    let (_dir, mut target) = setup(SHOP);
    target.scd2_tables.insert("orders".into());
    let report = verify_connector_contents(&target).unwrap();
    let orders = table(&report, "orders");
    assert_eq!(orders.status, "anomaly");
    assert!(orders.error.is_some());
}

#[test]
fn fivetran_scd2_duplicate_versions_and_null_starts_fail() {
    let (_dir, target) = setup(SHOP);
    write(
        &target.db_path,
        "INSERT INTO src_shop.customer_history VALUES
           (1, TIMESTAMP '2026-02-01', TIMESTAMP '2026-02-02', false, 'x'),
           (3, NULL, NULL, true, 'y');
         CHECKPOINT;",
    );
    let report = verify_connector_contents(&target).unwrap();
    let history = table(&report, "customer_history");
    assert_eq!(history.scd2_layout, Some("fivetran"));
    assert_eq!(history.scd2_business_key_columns, ["id"]);
    assert_eq!(history.duplicate_pk_rows, Some(1));
    assert_eq!(history.null_pk_rows, Some(1));
    assert_eq!(history.scd2_invalid_interval_rows, Some(1));
    assert_eq!(history.status, "anomaly");
}

#[test]
fn fivetran_text_history_is_compared_in_utc_not_lexically() {
    let (_dir, mut target) = setup(
        "CREATE TABLE h AS SELECT * FROM (VALUES
           (1, '2026-01-01T10:00:00+02:00', '2026-01-01T08:30:00Z', false),
           (1, '2026-01-01T08:30:00Z', '9999-12-31T00:00:00Z', true)
         ) AS t(id, _fivetran_start, _fivetran_end, _fivetran_active);",
    );
    target
        .primary_keys
        .insert("h".into(), vec!["id".into(), "_fivetran_start".into()]);
    let report = verify_connector_contents(&target).unwrap();
    let h = table(&report, "h");
    assert_eq!(h.status, "ok", "{h:?}");
    assert_eq!(h.scd2_overlap_rows, Some(0));
    assert_eq!(h.scd2_invalid_interval_rows, Some(0));
}

#[test]
fn a_generation_mismatch_is_an_anomaly_but_no_generation_is_not() {
    let (_dir, mut target) = setup(SHOP);
    target.generation_sha256 = Some("0".repeat(64));
    let report = verify_contents(std::slice::from_ref(&target)).unwrap();
    let shop = &report.connectors[0];
    assert_eq!(shop.generation_matches, Some(false));
    assert!(shop.tables.iter().all(|t| t.status == "ok"));
    assert_eq!(shop.status, "anomaly");
    assert_eq!(
        shop.anomalies,
        ["database digest does not match active ledger generation"]
    );
    assert_eq!(report.status, "anomaly");

    target.generation_sha256 = None;
    let report = verify_contents(std::slice::from_ref(&target)).unwrap();
    assert_eq!(report.connectors[0].generation_matches, None);
    assert!(report.connectors[0].anomalies.is_empty());
    assert_eq!(report.status, "ok");
}

#[test]
fn key_and_attribute_values_never_reach_the_report() {
    let (_dir, mut target) = setup(
        "CREATE TABLE ledger AS SELECT 987654321::BIGINT AS amount;
         CREATE TABLE metafields AS SELECT 555123456::BIGINT AS value, 'k' AS key;",
    );
    target
        .primary_keys
        .insert("ledger".into(), vec!["amount".into()]);
    let report = verify_contents(std::slice::from_ref(&target)).unwrap();
    let json = serde_json::to_string(&report).unwrap();
    for secret in ["987654321", "555123456"] {
        assert!(!json.contains(secret), "{secret} leaked: {json}");
    }
    let shop = &report.connectors[0];
    assert!(table(shop, "ledger").monetary_totals.is_empty());
    assert!(table(shop, "metafields").monetary_totals.is_empty());
    assert_eq!(report.status, "ok");
}

#[test]
fn scd2_rejects_hour_24_with_nonzero_fraction() {
    let (_dir, mut target) = setup(
        "CREATE TABLE h AS SELECT * FROM (VALUES
           (1, '2026-01-01T24:00:00.123Z', NULL::VARCHAR, true),
           (2, '2026-01-01T24:00:00.000000001Z', NULL::VARCHAR, true),
           (3, '2026-01-01T23:59:59.123456789Z', NULL::VARCHAR, true),
           (4, '2026-01-01T24:00:00.000000000Z', NULL::VARCHAR, true)
         ) AS t(id, _archway_valid_from, _archway_valid_to, _archway_is_current);",
    );
    target.primary_keys.insert("h".into(), vec!["id".into()]);
    let report = verify_connector_contents(&target).unwrap();
    let h = table(&report, "h");
    assert_eq!(h.status, "anomaly", "{h:?}");
    assert_eq!(h.scd2_invalid_interval_rows, Some(2));
}

#[test]
fn scd2_handles_business_keys_matching_internal_aliases() {
    let (_dir, mut target) = setup(
        "CREATE TABLE h AS SELECT * FROM (VALUES
           (1, 10, '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z', false),
           (1, 10, '2026-01-02T00:00:00Z', NULL::VARCHAR, true)
         ) AS t(_archway_version_start_utc_ns, s, _archway_valid_from, _archway_valid_to, _archway_is_current);",
    );
    target.primary_keys.insert(
        "h".into(),
        vec!["_archway_version_start_utc_ns".into(), "s".into()],
    );
    let report = verify_connector_contents(&target).unwrap();
    let h = table(&report, "h");
    assert_eq!(h.status, "ok", "{h:?}");
    assert_eq!(h.duplicate_pk_rows, Some(0));
    assert_eq!(h.scd2_overlap_rows, Some(0));
    assert_eq!(h.scd2_multiple_active_rows, Some(0));
}

#[test]
fn scd2_handles_far_future_dates_without_timestamp_overflow() {
    let (_dir, mut target) = setup(
        "CREATE TABLE h AS SELECT * FROM (VALUES
           (1, DATE '2026-01-01', DATE '300000-01-01', false),
           (1, DATE '300000-01-01', NULL::DATE, true)
         ) AS t(id, _archway_valid_from, _archway_valid_to, _archway_is_current);",
    );
    target.primary_keys.insert("h".into(), vec!["id".into()]);
    let report = verify_connector_contents(&target).unwrap();
    let h = table(&report, "h");
    assert_eq!(h.status, "ok", "{h:?}");
    assert_eq!(h.duplicate_pk_rows, Some(0));
    assert_eq!(h.scd2_overlap_rows, Some(0));
    assert_eq!(h.scd2_invalid_interval_rows, Some(0));
}

fn expected(names: &[&str]) -> Option<std::collections::BTreeSet<String>> {
    Some(names.iter().map(|n| (*n).to_owned()).collect())
}

#[test]
fn every_declared_table_present_is_complete_coverage() {
    let (_dir, mut target) = setup(SHOP);
    target.expected_tables = expected(&["orders", "customer_history"]);
    let report = verify_contents(std::slice::from_ref(&target)).unwrap();
    assert_eq!(report.status, "ok");
    let coverage = serde_json::to_value(&report.connectors[0].coverage).unwrap();
    assert_eq!(
        coverage,
        serde_json::json!({
            "expected_tables_source": "rest_source_spec",
            "required_tables": ["customer_history", "orders"],
            "verified_tables": ["customer_history", "orders"],
            "missing_tables": [],
            "extra_tables": ["ad_spend"],
            "complete": true
        })
    );
}

#[test]
fn a_dropped_declared_table_is_an_anomaly_even_when_the_rest_verify() {
    let (_dir, mut target) = setup(SHOP);
    target.expected_tables = expected(&["orders", "customer_history", "ad_spend", "refunds"]);
    let report = verify_contents(std::slice::from_ref(&target)).unwrap();
    assert_eq!(report.status, "anomaly");
    let shop = &report.connectors[0];
    assert_eq!(shop.status, "anomaly");
    assert!(shop.tables.iter().all(|t| t.status == "ok"));
    assert_eq!(shop.coverage.missing_tables, ["refunds"]);
    assert!(!shop.coverage.complete);
    assert_eq!(
        shop.anomalies,
        [archway_data_engine::MISSING_EXPECTED_TABLES]
    );
}

#[test]
fn sources_without_a_static_table_list_report_undeclared_coverage() {
    let (_dir, target) = setup(SHOP);
    let report = verify_contents(std::slice::from_ref(&target)).unwrap();
    assert_eq!(report.status, "ok");
    let coverage = &report.connectors[0].coverage;
    assert_eq!(coverage.expected_tables_source, "undeclared");
    assert!(coverage.required_tables.is_empty() && coverage.missing_tables.is_empty());
    assert_eq!(
        coverage.verified_tables,
        ["ad_spend", "customer_history", "orders"]
    );
    assert!(!coverage.complete);
}
