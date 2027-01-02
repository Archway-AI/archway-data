use archway_data_engine::{
    EngineError, FileIdentity, SHADOW_DIFF_SCHEMA, ShadowDiffOptions, ShadowDiffPreset,
    ShadowTableSpec, render_shadow_diff_markdown, shadow_diff,
};
use duckdb::{Config, Connection};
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
        Connection::open_with_flags(
            path,
            Config::default().enable_autoload_extension(false).unwrap(),
        )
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
    for (limit, expected) in [(opts.sample_limit, 10), (0, 0), (100, 50)] {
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
fn two_materialized_tables_in_one_file() {
    let (_dir, mut opts) = setup(ROWS, "");
    Connection::open(&opts.archway_db)
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA legacy; CREATE TABLE legacy.sales AS SELECT * FROM current_data.payments",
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
            ("total_price", "ALL", "UNSCOPED", "0.0000"),
            ("price", "ALL", "UNSCOPED", "5.0000"),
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

#[test]
fn utc_days_match_timestamps_dates_and_iso_text_without_icu() {
    let a = "CREATE TABLE payments AS SELECT * FROM (VALUES
        (1, TIMESTAMPTZ '2026-01-02 01:00:00+02', 'USD', 3.00),
        (2, TIMESTAMPTZ '2026-01-01 19:00:00-05', 'USD', 7.00)
    ) AS t(id, paid_at, currency, amount)";
    for (first, second) in [
        (
            "TIMESTAMP '2026-01-01 23:00:00'",
            "TIMESTAMP '2026-01-02 00:00:00'",
        ),
        ("DATE '2026-01-01'", "DATE '2026-01-02'"),
        ("'2026-01-01'", "'2026-01-02T00:00:00Z'"),
        ("'2026-01-02T01:00:00+02:00'", "'2026-01-01T19:00:00-05:00'"),
    ] {
        let r = format!(
            "CREATE TABLE payments AS SELECT * FROM (VALUES
            (1, {first}, 'USD', 3.00), (2, {second}, 'USD', 7.00)
        ) AS t(id, paid_at, currency, amount)"
        );
        let (_dir, mut opts) = setup(a, &r);
        money(&mut opts);
        let report = shadow_diff(&opts).unwrap();
        assert_eq!(report.verdict, "ready_to_cutover", "{first}");
        let days = &report.tables[0].money_comparisons;
        assert_eq!(days.len(), 2);
        assert_eq!(
            (&*days[0].event_date, &*days[0].archway),
            ("2026-01-01", "3.0000")
        );
        assert_eq!(
            (&*days[1].event_date, &*days[1].archway),
            ("2026-01-02", "7.0000")
        );
    }
}

#[test]
fn same_file_schema_and_table_are_refused_even_with_different_spelling() {
    let (dir, mut opts) = setup(ROWS, "");
    opts.reference_db = dir.path().join("./archway's.duckdb");
    opts.reference_schema = "CURRENT_DATA".into();
    opts.tables[0].reference_name = "Payments".into();
    assert!(matches!(shadow_diff(&opts), Err(EngineError::InvalidInput)));
    let link = dir.path().join("another-name.db");
    fs::hard_link(&opts.archway_db, &link).unwrap();
    opts.reference_db = link;
    assert!(matches!(shadow_diff(&opts), Err(EngineError::InvalidInput)));
}

fn shopify(a: &str, r: &str) -> (TempDir, ShadowDiffOptions) {
    let (dir, mut opts) = setup(a, r);
    opts.tables.clear();
    opts.preset = Some(ShadowDiffPreset::ShopifyFivetran);
    (dir, opts)
}

#[test]
fn preset_compares_shared_amounts_and_reports_one_sided_candidates() {
    let (_dir, mut opts) = shopify(
        r#"CREATE TABLE "order" AS SELECT 1 id, 5 total_price, 3 total_refunded, 'USD' currency"#,
        r#"CREATE TABLE "order" AS SELECT 1 id, 5 total_price, 2 total_tax"#,
    );
    let report = shadow_diff(&opts).unwrap();
    // One-sided money and five absent preset tables: never a full cutover.
    assert_eq!(report.verdict, "incomplete");
    let coverage = serde_json::to_value(&report.coverage).unwrap();
    assert_eq!(coverage["mode"], "full_preset");
    assert_eq!(coverage["complete"], false);
    assert_eq!(coverage["compared_tables"], serde_json::json!(["order"]));
    assert_eq!(
        coverage["omitted_tables"],
        serde_json::json!(["customer", "order_line", "product", "refund", "transaction"])
    );
    assert_eq!(
        coverage["one_sided_money_columns"],
        serde_json::json!([
            {"table": "order", "column": "total_refunded", "present_on": "archway_only"},
            {"table": "order", "column": "total_tax", "present_on": "reference_only"}
        ])
    );
    opts.allow_partial = true;
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "ready_to_cutover_partial");
    let table = &report.tables[0];
    assert_eq!(table.spec.money_columns, ["total_price"]);
    assert_eq!(table.money_comparisons[0].currency, "UNSCOPED");
    let json = serde_json::to_value(table).unwrap();
    assert_eq!(
        json["one_sided_money_columns"],
        serde_json::json!(["total_refunded", "total_tax"])
    );
    let md = render_shadow_diff_markdown(&report);
    assert!(md.contains("total_refunded") && md.contains("total_tax") && md.contains("UNSCOPED"));
    // An explicitly requested one-sided money column goes through the coverage policy.
    let mut required = opts.preset.unwrap().table_spec("order").unwrap();
    required.money_columns.push("TOTAL_REFUNDED".into());
    opts.tables.push(required.clone());
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "ready_to_cutover_partial");
    assert_eq!(report.tables[0].spec.money_columns, ["total_price"]);
    assert_eq!(
        serde_json::to_value(&report.coverage).unwrap()["one_sided_money_columns"],
        serde_json::json!([
            {"table": "order", "column": "total_refunded", "present_on": "archway_only"},
            {"table": "order", "column": "total_tax", "present_on": "reference_only"}
        ])
    );
    opts.allow_partial = false;
    assert_eq!(shadow_diff(&opts).unwrap().verdict, "incomplete");
    // A requested money column on neither side is a typo, never a coverage gap.
    required.money_columns.push("no_such_amount".into());
    opts.tables = vec![required];
    assert!(matches!(shadow_diff(&opts), Err(EngineError::InvalidInput)));
}

#[test]
fn shared_currency_aliases_keep_lek_separate_from_unscoped_totals() {
    for column in ["presentment_currency", "currency_code"] {
        let sql = format!("CREATE TABLE refund AS SELECT 501 id, 2 amount, 'ALL' {column}");
        let (_dir, opts) = shopify(&format!("{sql}, 'USD' currency"), &sql);
        let report = shadow_diff(&opts).unwrap();
        let table = &report.tables[0];
        assert_eq!(table.spec.currency_column.as_deref(), Some(column));
        assert_eq!(table.money_comparisons[0].currency, "ALL");
    }
    let sql = "CREATE TABLE refund AS SELECT 501 id, 2 amount, 'UNSCOPED' currency";
    let (_dir, opts) = shopify(sql, sql);
    assert!(matches!(shadow_diff(&opts), Err(EngineError::InvalidInput)));
}

#[test]
fn shopify_gid_matching_is_limited_to_whole_preset_ids() {
    let a = "CREATE VIEW refund AS SELECT 'gid://shopify/Refund/501' id";
    let r = "CREATE TABLE refund AS SELECT 501::BIGINT id";
    let (_dir, mut opts) = shopify(a, r);
    // Only `refund` exists, so the preset is incomplete unless partial results are allowed.
    assert_eq!(shadow_diff(&opts).unwrap().verdict, "incomplete");
    opts.allow_partial = true;
    assert_eq!(
        shadow_diff(&opts).unwrap().verdict,
        "ready_to_cutover_partial"
    );
    opts.tables
        .push(ShadowTableSpec::new("refund", vec!["id".into()]));
    opts.preset = None;
    assert_eq!(shadow_diff(&opts).unwrap().verdict, "mismatch");
    for invalid in [
        a.replace("501", "501/extra"),
        a.replace("Refund", "Customer"),
    ] {
        let (_dir, mut opts) = shopify(&invalid, r);
        opts.allow_partial = true;
        assert_eq!(shadow_diff(&opts).unwrap().verdict, "mismatch");
    }
}

#[test]
fn all_null_totals_match_each_other_but_never_zero() {
    let sql = "CREATE TABLE payments AS SELECT * FROM (VALUES
        (1, DATE '2026-01-01', 'USD', NULL::DECIMAL(18,4)),
        (2, DATE '2026-01-02', 'USD', NULL::DECIMAL(18,4))
    ) AS t(id, paid_at, currency, amount)";
    let (_dir, mut opts) = setup(
        sql,
        &format!("{sql}; UPDATE payments SET amount = 0.00 WHERE id = 2"),
    );
    money(&mut opts);
    opts.tolerance = Decimal::ONE;
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "mismatch");
    let days = &report.tables[0].money_comparisons;
    assert_eq!(days.len(), 2);
    assert!(days[0].within_tolerance);
    assert!(!days[1].within_tolerance);
    assert_eq!(days[1].delta, "0.0000");
    assert_eq!(days[1].archway_non_null_count, 0);
    assert_eq!(days[1].reference_non_null_count, 1);
}

#[test]
fn small_amounts_accumulate_before_formatting() {
    let sql = "CREATE TABLE payments AS SELECT range AS id, 0.000041 AS amount FROM range(3)";
    let (_dir, mut opts) = setup(sql, &sql.replace("0.000041", "0.000000"));
    opts.tables[0].money_columns.push("amount".into());
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "mismatch");
    let total = &report.tables[0].money_comparisons[0];
    assert_eq!(total.archway, "0.000123");
    assert_eq!(total.delta, "0.000123");
    opts.set_tolerance("0.000123").unwrap();
    assert_eq!(shadow_diff(&opts).unwrap().verdict, "ready_to_cutover");
}

#[test]
fn preset_cannot_silently_drop_a_one_sided_date_dimension() {
    let sql = "CREATE TABLE refund AS SELECT 501 id, 2 amount";
    let (_dir, opts) = shopify(&format!("{sql}, DATE '2026-01-01' created_at"), sql);
    assert!(matches!(shadow_diff(&opts), Err(EngineError::InvalidInput)));
}

#[test]
fn custom_money_comparison_still_requires_a_one_sided_currency() {
    let (_dir, mut opts) = setup(
        ROWS,
        &format!("{ROWS}; ALTER TABLE payments DROP COLUMN currency"),
    );
    opts.tables[0].money_columns.push("amount".into());
    assert!(matches!(shadow_diff(&opts), Err(EngineError::InvalidInput)));
}

#[test]
fn one_sided_table_reports_its_uncompared_amounts() {
    let (_dir, opts) = shopify("", "CREATE TABLE refund AS SELECT 501 id, 2 amount");
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "incomplete");
    let table = &report.tables[0];
    assert_eq!(table.status, "missing_archway");
    assert_eq!(table.one_sided_money_columns, ["amount"]);
    assert!(table.spec.money_columns.is_empty());
}

#[test]
fn pinned_identities_must_match_both_files_before_and_after() {
    for side in ["archway", "reference"] {
        let (dir, mut opts) = setup(ROWS, ROWS);
        money(&mut opts);
        let pins = [
            FileIdentity::capture(&opts.archway_db).unwrap(),
            FileIdentity::capture(&opts.reference_db).unwrap(),
        ];
        opts.pinned_archway = Some(pins[0].clone());
        opts.pinned_reference = Some(pins[1].clone());
        assert_eq!(shadow_diff(&opts).unwrap().verdict, "ready_to_cutover");

        // Replace one pinned file with different bytes at the same path.
        let target = if side == "archway" {
            opts.archway_db.clone()
        } else {
            opts.reference_db.clone()
        };
        let swapped = dir.path().join("swapped.duckdb");
        fs::copy(&target, &swapped).unwrap();
        Connection::open(&swapped)
            .unwrap()
            .execute_batch("CREATE TABLE extra AS SELECT 1 AS x; CHECKPOINT;")
            .unwrap();
        fs::rename(&swapped, &target).unwrap();
        assert!(
            matches!(shadow_diff(&opts), Err(EngineError::Changed)),
            "{side}"
        );
        // Without pins the same files compare normally.
        opts.pinned_archway = None;
        opts.pinned_reference = None;
        shadow_diff(&opts).unwrap();
    }
}

/// Every preset table on both sides, keyed by `id`, with `extra` appended to `order`.
fn full_preset(extra: &str) -> String {
    [
        "order",
        "order_line",
        "refund",
        "customer",
        "product",
        "transaction",
    ]
    .iter()
    .map(|t| {
        let more = if *t == "order" { extra } else { "" };
        format!(r#"CREATE TABLE "{t}" AS SELECT 1 id{more};"#)
    })
    .collect()
}

#[test]
fn full_matching_preset_is_ready_to_cutover_with_complete_coverage() {
    let sql = full_preset(", 5.00 total_price");
    let (_dir, opts) = shopify(&sql, &sql);
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "ready_to_cutover");
    assert!(report.coverage.complete);
    assert_eq!(report.coverage.mode, "full_preset");
    assert_eq!(report.coverage.requested_tables.len(), 6);
    assert_eq!(report.coverage.compared_tables.len(), 6);
    assert!(report.coverage.omitted_tables.is_empty());
    assert!(report.coverage.one_sided_money_columns.is_empty());
    assert!(render_shadow_diff_markdown(&report).contains("Coverage `full_preset` is complete"));
}

#[test]
fn a_one_sided_money_column_is_never_ready_to_cutover() {
    let (_dir, mut opts) = shopify(
        &full_preset(", 5.00 total_price, 1.00 total_tax"),
        &full_preset(", 5.00 total_price"),
    );
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "incomplete");
    assert!(report.coverage.omitted_tables.is_empty());
    assert_eq!(report.coverage.one_sided_money_columns.len(), 1);
    assert_eq!(
        report.coverage.one_sided_money_columns[0].column,
        "total_tax"
    );
    assert_eq!(
        report.coverage.one_sided_money_columns[0].present_on,
        "archway_only"
    );
    assert!(render_shadow_diff_markdown(&report).contains("order.total_tax (archway_only)"));
    opts.allow_partial = true;
    assert_eq!(
        shadow_diff(&opts).unwrap().verdict,
        "ready_to_cutover_partial"
    );
}

#[test]
fn a_missing_preset_table_is_never_ready_to_cutover() {
    let full = full_preset("");
    let without = full.replace(r#"CREATE TABLE "transaction" AS SELECT 1 id;"#, "");
    // Absent on one side, then on both sides.
    for (archway, reference) in [(&full, &without), (&without, &without)] {
        let (_dir, mut opts) = shopify(archway, reference);
        let report = shadow_diff(&opts).unwrap();
        assert_eq!(report.verdict, "incomplete");
        assert_eq!(report.coverage.omitted_tables, ["transaction"]);
        assert_eq!(report.coverage.compared_tables.len(), 5);
        assert!(!report.coverage.complete);
        opts.allow_partial = true;
        assert_eq!(
            shadow_diff(&opts).unwrap().verdict,
            "ready_to_cutover_partial"
        );
    }
}

#[test]
fn custom_table_subsets_report_custom_coverage() {
    let (_dir, mut opts) = setup(ROWS, ROWS);
    money(&mut opts);
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "ready_to_cutover");
    assert_eq!(report.coverage.mode, "custom_tables");
    assert!(report.coverage.complete);
    assert_eq!(report.coverage.requested_tables, ["payments"]);
    opts.tables
        .push(ShadowTableSpec::new("refunds", vec!["id".into()]));
    let report = shadow_diff(&opts).unwrap();
    assert_eq!(report.verdict, "incomplete");
    assert_eq!(report.coverage.omitted_tables, ["refunds"]);
}
