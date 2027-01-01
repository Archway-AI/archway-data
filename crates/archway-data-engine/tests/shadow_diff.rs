use archway_data_engine::{
    EngineError, SHADOW_DIFF_SCHEMA, ShadowDiffOptions, ShadowDiffPreset, ShadowTableSpec,
    render_shadow_diff_markdown, shadow_diff,
};
use duckdb::Connection;
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::symlink, path::Path};
use tempfile::{TempDir, tempdir};

fn digest(path: &Path) -> String {
    hex::encode(Sha256::digest(fs::read(path).unwrap()))
}

fn setup(a: &str, r: &str) -> (TempDir, ShadowDiffOptions) {
    let dir = tempdir().unwrap();
    let options = ShadowDiffOptions {
        archway_db: dir.path().join("archway's.duckdb"),
        reference_db: dir.path().join("reference.duckdb"),
        archway_schema: "current_data".into(),
        reference_schema: "legacy".into(),
        tables: vec![ShadowTableSpec::new("payments", vec!["id".into()])],
        ..Default::default()
    };
    for (path, schema, sql) in [
        (&options.archway_db, "current_data", a),
        (&options.reference_db, "legacy", r),
    ] {
        Connection::open(path)
            .unwrap()
            .execute_batch(&format!(
                "CREATE SCHEMA {schema}; SET schema='{schema}'; {sql}"
            ))
            .unwrap();
    }
    (dir, options)
}

const ROWS: &str = "CREATE TABLE payments AS SELECT * FROM (VALUES
    ('private1@example.invalid', DATE '2026-01-01', 'USD', 12345678901234.1234),
    ('private2@example.invalid', DATE '2026-01-01', 'EUR', 1.0000)
) AS t(id, paid_at, currency, amount)";

fn money(options: &mut ShadowDiffOptions) {
    let table = &mut options.tables[0];
    table.money_columns.push("amount".into());
    table.date_column = Some("paid_at".into());
    table.currency_column = Some("currency".into());
}

#[test]
fn exact_match_has_reproducible_certificate_and_preserves_both_files() {
    let (_dir, mut opts) = setup(ROWS, ROWS);
    money(&mut opts);
    let before = [digest(&opts.archway_db), digest(&opts.reference_db)];
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.schema, SHADOW_DIFF_SCHEMA);
    assert_eq!(report.schema, "archway.shadow-diff/1");
    assert_eq!(report.verdict, "ready_to_cutover");
    assert_eq!(report.tables_compared, 1);
    assert_eq!(report.tables[0].archway_rows, 2);
    assert_eq!(report.tables[0].reference_rows, 2);
    assert_eq!(report.tables[0].row_delta, 0);
    assert_eq!(report.archway_db_sha256, before[0]);
    assert_eq!(report.reference_db_sha256, before[1]);
    let md = render_shadow_diff_markdown(&report);
    for field in [
        &before[0],
        &before[1],
        &report.certificate_sha256,
        "12345678901234.1234",
        "2026-01-01",
        "USD",
        "EUR",
    ] {
        assert!(md.contains(field));
    }
    let mut payload = serde_json::to_value(&report).unwrap();
    payload
        .as_object_mut()
        .unwrap()
        .remove("certificate_sha256");
    payload.sort_all_objects();
    assert_eq!(
        report.certificate_sha256,
        hex::encode(Sha256::digest(serde_json::to_vec(&payload).unwrap()))
    );
    assert_eq!(
        report.certificate_sha256,
        shadow_diff(&opts).unwrap().certificate_sha256
    );
    assert_eq!(
        before,
        [digest(&opts.archway_db), digest(&opts.reference_db)]
    );
}

#[test]
fn composite_keys_are_unambiguous_and_never_leave_duckdb_as_plaintext() {
    let (_dir, mut opts) = setup(
        "CREATE TABLE payments AS SELECT 'abc|def' id, 'someone@example.invalid' email",
        "CREATE TABLE payments AS SELECT 'abc' id, 'def|someone@example.invalid' email",
    );
    opts.tables[0].primary_key.push("email".into());
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "mismatch");
    let table = &report.tables[0];
    assert_eq!(table.row_delta, 0);
    assert_eq!(
        (table.only_in_archway_count, table.only_in_reference_count),
        (1, 1)
    );
    assert_ne!(
        table.only_in_archway_key_hashes,
        table.only_in_reference_key_hashes
    );
    assert_eq!(
        table.only_in_archway_key_hashes,
        [hex::encode(Sha256::digest(
            b"7:abc|def23:someone@example.invalid"
        ))]
    );
    for hashes in [
        &table.only_in_archway_key_hashes,
        &table.only_in_reference_key_hashes,
    ] {
        assert_eq!(hashes.len(), 1);
        assert_eq!(hex::decode(&hashes[0]).unwrap().len(), 32);
    }
    for text in [
        serde_json::to_string(&report).unwrap(),
        render_shadow_diff_markdown(&report),
    ] {
        assert!(!text.contains("example.invalid") && !text.contains("abc|def"));
    }
}

#[test]
fn samples_are_bounded_and_counts_cover_all_distinct_keys() {
    let (_dir, mut opts) = setup(
        "CREATE TABLE payments AS SELECT range AS id FROM range(63)",
        "CREATE TABLE payments AS SELECT 70 AS id",
    );
    for (limit, expected) in [(opts.sample_limit, 10), (0, 1), (100, 50)] {
        opts.sample_limit = limit;
        let report = shadow_diff(&opts).unwrap();
        let table = &report.tables[0];
        assert_eq!(table.row_delta, 62);
        assert_eq!(table.only_in_archway_count, 63);
        assert_eq!(table.only_in_reference_count, 1);
        assert_eq!(table.only_in_archway_key_hashes.len(), expected);
        assert!(table.only_in_archway_key_hashes.is_sorted());
        assert_eq!(
            report.certificate_sha256,
            shadow_diff(&opts).unwrap().certificate_sha256
        );
    }
}

#[test]
fn identical_duplicates_are_never_ready() {
    let double = format!("{ROWS}; INSERT INTO payments SELECT * FROM payments");
    let (_dir, opts) = setup(&double, &double);
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "mismatch");
    assert_eq!(report.tables[0].archway_duplicate_pk_rows, 2);
    assert_eq!(report.tables[0].reference_duplicate_pk_rows, 2);
}

#[test]
fn cents_cannot_cancel_across_currencies_or_dates() {
    let (_dir, mut opts) = setup(
        &format!("{ROWS}; UPDATE payments SET amount = amount + IF(currency = 'USD', 0.01, -0.01)"),
        ROWS,
    );
    money(&mut opts);
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "mismatch");
    let totals = &report.tables[0].money_comparisons;
    assert_eq!(totals.len(), 2);
    assert_eq!(
        (&*totals[0].currency, &*totals[0].delta),
        ("EUR", "-0.0100")
    );
    assert_eq!((&*totals[1].currency, &*totals[1].delta), ("USD", "0.0100"));
    assert!(totals.iter().all(|t| !t.within_tolerance));
    opts.tolerance = Decimal::new(1, 2);
    assert_eq!(shadow_diff(&opts).unwrap().verdict, "ready_to_cutover");
    let (_dir, mut opts) = setup(
        &format!("{ROWS}; UPDATE payments SET paid_at = DATE '2026-01-02'"),
        ROWS,
    );
    money(&mut opts);
    assert_eq!(shadow_diff(&opts).unwrap().verdict, "mismatch");
}

#[test]
fn missing_tables_and_empty_presets_never_pass() {
    for (a, r, status) in [
        (ROWS, "", "missing_reference"),
        ("", ROWS, "missing_archway"),
    ] {
        let (_dir, opts) = setup(a, r);
        let report = shadow_diff(&opts).unwrap();
        assert_eq!(report.verdict, "incomplete");
        assert_eq!(report.tables_compared, 0);
        assert_eq!(report.tables[0].status, status);
    }
    let (_dir, mut opts) = setup("", "");
    opts.tables.clear();
    opts.preset = Some(ShadowDiffPreset::ShopifyFivetran);
    assert_eq!(shadow_diff(&opts).unwrap().verdict, "incomplete");
}

#[test]
fn two_schemas_and_a_view_in_one_file() {
    let (_dir, mut opts) = setup(ROWS, "");
    Connection::open(&opts.archway_db)
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA legacy; CREATE VIEW legacy.sales AS SELECT * FROM current_data.payments",
        )
        .unwrap();
    opts.reference_db = opts.archway_db.clone();
    opts.tables[0].reference_name = "sales".into();
    money(&mut opts);
    let before = digest(&opts.archway_db);
    assert_eq!(shadow_diff(&opts).unwrap().verdict, "ready_to_cutover");
    assert_eq!(before, digest(&opts.archway_db));
}

#[test]
fn rejects_unsafe_sources_and_identifiers() {
    let (dir, mut opts) = setup(ROWS, ROWS);
    let link = dir.path().join("link");
    symlink(&opts.reference_db, &link).unwrap();
    for bad in [link, dir.path().to_owned()] {
        assert!(
            shadow_diff(&ShadowDiffOptions {
                reference_db: bad,
                ..opts.clone()
            })
            .is_err()
        );
    }
    let invalid = "id\"; DROP TABLE payments; --".to_owned();
    for target in 0..5 {
        let mut changed = opts.clone();
        match target {
            0 => changed.archway_schema = invalid.clone(),
            1 => changed.tables[0].reference_name = invalid.clone(),
            2 => changed.tables[0].primary_key[0] = invalid.clone(),
            3 => changed.tables[0].money_columns.push(invalid.clone()),
            _ => changed.tables[0].currency_column = Some(invalid.clone()),
        }
        assert!(matches!(
            shadow_diff(&changed),
            Err(EngineError::InvalidInput)
        ));
    }
    opts.tolerance = Decimal::NEGATIVE_ONE;
    assert!(shadow_diff(&opts).is_err());
}

#[test]
fn rejects_null_keys_and_private_currency_labels_without_disclosing_values() {
    for update in [
        "id = NULL",
        "currency = 'private@example.invalid'",
        "currency = 'Some Name'",
    ] {
        let (_dir, mut opts) = setup(&format!("{ROWS}; UPDATE payments SET {update}"), ROWS);
        money(&mut opts);
        let error = shadow_diff(&opts).unwrap_err();
        assert!(!error.to_string().contains("private"));
    }
}

#[test]
fn preset_compares_all_six_tables_and_honors_explicit_requirements() {
    let sql = r#"CREATE TABLE "order"(id BIGINT, total_price DECIMAL(18,4));
        INSERT INTO "order" VALUES (1, 0);
        CREATE VIEW order_line AS SELECT 2 AS id, 5.0000 AS price;
        CREATE TABLE refund(id BIGINT);
        CREATE TABLE customer(id BIGINT);
        CREATE TABLE product(id BIGINT);
        CREATE TABLE "transaction" AS SELECT 3 AS id, 4.5 AS amount, NULL::VARCHAR AS currency;"#;
    let (_dir, mut opts) = setup(sql, sql);
    opts.tables.clear();
    opts.preset = Some(ShadowDiffPreset::ShopifyFivetran);
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "ready_to_cutover");
    assert_eq!(report.tables_compared, 6);
    let totals = report
        .tables
        .iter()
        .flat_map(|t| &t.money_comparisons)
        .map(|m| {
            (
                m.column.as_str(),
                m.event_date.as_str(),
                m.currency.as_str(),
                m.archway.as_str(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        totals,
        [
            ("total_price", "ALL", "ALL", "0.0000"),
            ("price", "ALL", "ALL", "5.0000"),
            ("amount", "ALL", "UNKNOWN", "4.5000"),
        ]
    );
    opts.tables
        .push(ShadowTableSpec::new("required_table", vec!["id".into()]));
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "incomplete");
    assert_eq!(report.tables_compared, 6);
}

#[test]
fn reports_every_money_column_and_refuses_inconsistent_dimensions() {
    let a = format!("{ROWS}; ALTER TABLE payments ADD COLUMN tax DECIMAL(18,4) DEFAULT 1.0100");
    let r = format!("{ROWS}; ALTER TABLE payments ADD COLUMN tax DECIMAL(18,4) DEFAULT 1.0000");
    let (_dir, mut opts) = setup(&a, &r);
    money(&mut opts);
    opts.tables[0].money_columns.push("tax".into());
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "mismatch");
    let totals = &report.tables[0].money_comparisons;
    assert_eq!(totals.len(), 4);
    assert_eq!(
        totals
            .iter()
            .filter(|m| m.column == "tax" && m.delta == "0.0100")
            .count(),
        2
    );
    opts.tables[0].date_column = Some("unavailable".into());
    assert!(shadow_diff(&opts).is_err());
}

#[test]
fn stored_views_cannot_read_external_files() {
    let (dir, opts) = setup("", ROWS);
    let csv = dir.path().join("ids.csv");
    fs::write(&csv, "id\n1\n").unwrap();
    let db = Connection::open(&opts.archway_db).unwrap();
    db.execute_batch(&format!(
        "CREATE VIEW current_data.payments AS SELECT id FROM read_csv('{}')",
        csv.display()
    ))
    .unwrap();
    let count: i64 = db
        .query_row("SELECT count(*) FROM current_data.payments", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, 1);
    drop(db);
    assert!(matches!(shadow_diff(&opts), Err(EngineError::Database)));
}

#[test]
fn a_wal_cannot_supply_data_outside_the_certified_digest() {
    let (_dir, opts) = setup(ROWS, ROWS);
    fs::write(opts.reference_db.with_extension("duckdb.wal"), []).unwrap();
    assert!(matches!(shadow_diff(&opts), Err(EngineError::ActiveWal)));
}

#[test]
fn a_numeric_primary_key_cannot_be_reported_as_money() {
    let sql = "CREATE TABLE payments AS SELECT 123456 AS id";
    let (_dir, mut opts) = setup(sql, sql);
    opts.tables[0].money_columns.push("ID".into());
    assert!(matches!(shadow_diff(&opts), Err(EngineError::InvalidInput)));
}
