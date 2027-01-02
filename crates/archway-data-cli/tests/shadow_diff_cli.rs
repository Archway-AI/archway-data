use duckdb::Connection;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::{Command, Output},
};
use tempfile::{TempDir, tempdir};

/// One order, plus the other five Shopify preset tables, empty, unless `only_order`.
fn database(path: &Path, schema: &str, extra: &str, only_order: bool) {
    let others = if only_order {
        ""
    } else {
        r#"CREATE TABLE order_line (id VARCHAR); CREATE TABLE refund (id VARCHAR);
           CREATE TABLE customer (id VARCHAR); CREATE TABLE product (id VARCHAR);
           CREATE TABLE "transaction" (id VARCHAR);"#
    };
    Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            r#"CREATE SCHEMA {schema};
           SET schema='{schema}';
           CREATE TABLE "order" AS SELECT 'buyer@example.invalid' AS id,
               DATE '2026-03-04' AS created_at, 'USD' AS currency, 14.9900 AS total_price;
           {others}
           {extra}"#
        ))
        .unwrap();
}

fn pair(extra_reference: &str) -> TempDir {
    let dir = tempdir().unwrap();
    database(&dir.path().join("a.db"), "shopify_fivetran", "", false);
    database(&dir.path().join("r.db"), "shopify", extra_reference, false);
    dir
}

/// Snapshots that hold only the `order` preset table.
fn order_only_pair() -> TempDir {
    let dir = tempdir().unwrap();
    database(&dir.path().join("a.db"), "shopify_fivetran", "", true);
    database(&dir.path().join("r.db"), "shopify", "", true);
    dir
}

fn invoke(dir: &Path, archway: &str, reference: &str, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(dir)
        .args([
            "shadow-diff",
            "--archway-db",
            archway,
            "--reference-db",
            reference,
        ])
        .args(extra)
        .output()
        .unwrap()
}

fn run(dir: &Path, extra: &[&str], expected: i32) -> Output {
    let digests = || ["a.db", "r.db"].map(|name| Sha256::digest(fs::read(dir.join(name)).unwrap()));
    let before = digests();
    let output = invoke(dir, "a.db", "r.db", extra);
    assert_eq!(output.status.code(), Some(expected), "{output:?}");
    assert_eq!(before, digests());
    for stream in [&output.stdout, &output.stderr] {
        assert!(!String::from_utf8_lossy(stream).contains("buyer@example.invalid"));
    }
    output
}

const PRESET: &[&str] = &["--preset", "shopify-fivetran"];

fn order_table(report: &Value) -> &Value {
    report["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["archway_name"] == "order")
        .unwrap()
}

fn shopify_views(path: &Path) {
    let pack = archway_data_rest::generate_erd_pack("shopify").unwrap();
    let db = Connection::open(path).unwrap();
    let schema = &pack.compat_view_options.source_schema;
    db.execute_batch(&format!("CREATE SCHEMA {schema}; SET schema='{schema}'"))
        .unwrap();
    for stream in &pack.spec.streams {
        let parent = (&stream.name, &stream.column_types);
        let children = stream
            .child_tables
            .iter()
            .map(|c| (&c.name, &c.column_types));
        for (table, types) in std::iter::once(parent).chain(children) {
            let columns = types
                .iter()
                .map(|(column, ty)| format!(r#""{column}" {}"#, ty.duckdb_ddl()))
                .collect::<Vec<_>>()
                .join(", ");
            db.execute_batch(&format!(
                "CREATE TABLE {table} ({columns}, _archway_extracted_at VARCHAR, _archway_array_index BIGINT)"
            )).unwrap();
        }
    }
    db.execute_batch(&pack.compat_views_sql).unwrap();
    db.execute_batch(
        "INSERT INTO orders (id, created_at, currency, total_price, subtotal_price, total_discounts, total_tax, total_refunded)
             VALUES (101, '2026-01-01T12:00:00Z', 'USD', 110.25, 100.25, 10.125, 5.00, 20.00);
         INSERT INTO order_line_items (id, price, total_discount)
             VALUES ('gid://shopify/LineItem/102', 22.075, 10.125);
         INSERT INTO transactions (id, created_at, currency, amount)
             VALUES ('gid://shopify/OrderTransaction/104', '2026-01-01T12:00:00Z', 'USD', 110.25);
         INSERT INTO refunds (id, created_at, total_refunded)
             VALUES ('gid://shopify/Refund/501', '2026-01-02T12:00:00Z', 20.00);
         INSERT INTO customers (id, created_at, currency, total_spent)
             VALUES (201, '2026-01-01T12:00:00Z', 'USD', 90.25);
         INSERT INTO products (id) VALUES (301);",
    ).unwrap();
}

#[test]
fn generated_shopify_views_match_numeric_fivetran_keys_and_daily_totals() {
    let dir = tempdir().unwrap();
    shopify_views(&dir.path().join("a.db"));
    Connection::open(dir.path().join("r.db"))
        .unwrap()
        .execute_batch(
            r#"CREATE SCHEMA shopify;
               SET schema='shopify';
               CREATE TABLE "order" AS SELECT 101 AS id, TIMESTAMP '2026-01-01 12:00:00' AS created_at,
                   'USD' AS currency, 110.25 AS total_price, 100.25 AS subtotal_price,
                   10.125 AS total_discounts, 5.00 AS total_tax, 20.00 AS total_refunded;
               CREATE TABLE order_line AS SELECT 102 AS id, 22.075 AS price, 10.125 AS total_discount;
               CREATE TABLE "transaction" AS SELECT 104 AS id, DATE '2026-01-01' AS created_at,
                   'USD' AS currency, 110.25 AS amount;
               CREATE TABLE refund AS SELECT 501 AS id, DATE '2026-01-02' AS created_at, 20.00 AS total_refunded;
               CREATE TABLE customer AS SELECT 201 AS id, DATE '2026-01-01' AS created_at,
                   'USD' AS currency, 90.25 AS total_spent;
               CREATE TABLE product AS SELECT 301 AS id;"#,
        )
        .unwrap();
    let output = run(dir.path(), PRESET, 0);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["tables_compared"], 6);
    assert_eq!(report["verdict"], "ready_to_cutover");
    let tables = report["tables"].as_array().unwrap();
    let refund = tables
        .iter()
        .find(|t| t["archway_name"] == "refund")
        .unwrap();
    assert_eq!(refund["money_comparisons"][0]["event_date"], "2026-01-02");
}

#[test]
fn preset_writes_atomic_private_markdown_and_matching_json() {
    let dir = pair("");
    let path = dir.path().join("cutover-cert.md");
    fs::write(&path, "stale").unwrap();
    let output = run(
        dir.path(),
        &[PRESET, &["--out-md", "cutover-cert.md"]].concat(),
        0,
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["verdict"], "ready_to_cutover");
    assert_eq!(report["tables_compared"], 6);
    assert_eq!(report["skipped_preset_tables"], serde_json::json!([]));
    assert_eq!(report["coverage"]["mode"], "full_preset");
    assert_eq!(report["coverage"]["complete"], true);
    assert_eq!(report["coverage"]["omitted_tables"], serde_json::json!([]));
    assert_eq!(
        report["coverage"]["one_sided_money_columns"],
        serde_json::json!([])
    );
    assert_eq!(
        order_table(&report)["money_comparisons"][0]["archway"],
        "14.9900"
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let md = run(dir.path(), &[PRESET, &["--format", "markdown"]].concat(), 0);
    assert_eq!(md.stdout, fs::read(path).unwrap());
    let text = String::from_utf8(md.stdout).unwrap();
    assert!(text.starts_with("# Cutover readiness certificate"));
    assert!(text.contains(report["certificate_sha256"].as_str().unwrap()));
    assert!(text.contains("ready_to_cutover"));
    assert!(text.contains("Coverage `full_preset` is complete"));
}

#[test]
fn partial_preset_is_incomplete_unless_partial_results_are_allowed() {
    let dir = order_only_pair();
    let output = run(dir.path(), PRESET, 1);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["verdict"], "incomplete");
    assert_eq!(report["tables_compared"], 1);
    let skipped = ["customer", "order_line", "product", "refund", "transaction"];
    assert_eq!(report["skipped_preset_tables"].as_array().unwrap().len(), 5);
    assert_eq!(
        report["coverage"]["omitted_tables"],
        serde_json::json!(skipped)
    );
    assert_eq!(report["coverage"]["complete"], false);

    let output = run(dir.path(), &[PRESET, &["--allow-partial"]].concat(), 0);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["verdict"], "ready_to_cutover_partial");
    let md = run(
        dir.path(),
        &[PRESET, &["--allow-partial", "--format", "markdown"]].concat(),
        0,
    );
    let text = String::from_utf8(md.stdout).unwrap();
    assert!(text.contains("ready_to_cutover_partial"));
    assert!(text.contains("Coverage `full_preset` is incomplete"));
    for name in skipped {
        assert!(text.contains(name));
    }
}

#[test]
fn empty_exports_exit_one_without_certifying_cutover() {
    let dir = pair(r#"DELETE FROM "order""#);
    Connection::open(dir.path().join("a.db"))
        .unwrap()
        .execute_batch(r#"DELETE FROM shopify_fivetran."order""#)
        .unwrap();
    let output = run(dir.path(), PRESET, 1);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["verdict"], "unverified_empty");
}

#[test]
fn zero_sample_limit_keeps_counts_but_omits_both_key_samples() {
    let dir = pair(r#"UPDATE "order" SET id = 'different'"#);
    let output = run(dir.path(), &[PRESET, &["--sample-limit", "0"]].concat(), 1);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let table = order_table(&report);
    assert_eq!(table["only_in_archway_count"], 1);
    assert_eq!(table["only_in_reference_count"], 1);
    assert_eq!(table["only_in_archway_key_hashes"], serde_json::json!([]));
    assert_eq!(table["only_in_reference_key_hashes"], serde_json::json!([]));
}

#[test]
fn equivalent_tolerances_produce_the_same_certificate() {
    let dir = pair("");
    let certificate = |value| {
        let output = run(dir.path(), &[PRESET, &["--tolerance", value]].concat(), 0);
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        report["certificate_sha256"].as_str().unwrap().to_owned()
    };
    assert_eq!(certificate("0"), certificate("0.00"));
}

#[test]
fn preset_fails_on_cent_missing_key_or_one_sided_table() {
    for (change, verdict) in [
        (r#"UPDATE "order" SET total_price = 15.0000"#, "mismatch"),
        (r#"DELETE FROM "order""#, "mismatch"),
        ("DROP TABLE product", "incomplete"),
        (
            r#"ALTER TABLE "order" ADD COLUMN total_tax DECIMAL(18,4)"#,
            "incomplete",
        ),
    ] {
        let dir = pair(change);
        let out = run(dir.path(), PRESET, 1);
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["verdict"], verdict);
    }
}

#[test]
fn custom_mapping_supports_composite_keys_money_and_decimal_tolerance() {
    let dir =
        pair(r#"ALTER TABLE "order" RENAME TO sales; UPDATE sales SET total_price = 15.0000"#);
    let args = [
        "--archway-schema",
        "shopify_fivetran",
        "--reference-schema",
        "shopify",
        "--table",
        "order=sales:id,currency",
        "--money-col",
        "order:total_price",
        "--date-col",
        "order:created_at",
        "--currency-col",
        "order:currency",
        "--sample-limit",
        "0",
    ];
    run(dir.path(), &args, 1);
    run(
        dir.path(),
        &[&args[..], &["--tolerance", "0.01"]].concat(),
        0,
    );
}

#[test]
fn required_preset_columns_and_tables_extend_the_daily_check() {
    let dir = pair("");
    let daily = [
        "--preset",
        "shopify-fivetran",
        "--table",
        "order:id",
        "--money-col",
        "order:total_price",
        "--date-col",
        "order:created_at",
        "--currency-col",
        "order:currency",
    ];
    run(dir.path(), &daily, 0);
    let out = run(
        dir.path(),
        &[&daily[..], &["--table", "gift_card:id"]].concat(),
        1,
    );
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["verdict"], "incomplete");
    assert_eq!(
        report["coverage"]["omitted_tables"],
        serde_json::json!(["gift_card"])
    );
    run(
        dir.path(),
        &[PRESET, &["--money-col", "order:missing"]].concat(),
        2,
    );
}

#[test]
fn unsafe_output_invalid_arguments_and_invalid_sources_exit_two() {
    let dir = pair("");
    let path = dir.path();
    symlink("r.db", path.join("link")).unwrap();
    symlink(".", path.join("parent")).unwrap();
    for flags in [
        ["--out-md", "link"],
        ["--out-md", "parent/cert.md"],
        ["--out-md", "a.db.wal"],
        ["--out-md", "a.db"],
        ["--out-md", "./r.db"],
        ["--tolerance", "-0.01"],
        ["--tolerance", "NaN"],
        ["--tolerance", "0.01oops"],
        ["--money-col", "order:id;delete"],
        ["--archway-schema", "bad\"schema"],
    ] {
        run(path, &[PRESET, &flags].concat(), 2);
    }
    run(path, &["--table", "order:id"], 2);
    for file in ["link", "absent.db"] {
        let status = invoke(path, "a.db", file, PRESET).status;
        assert_eq!(status.code(), Some(2));
    }
    assert!(!path.join("absent.db").exists());
}

#[test]
fn missing_or_nonregular_sources_take_precedence_over_output_errors() {
    let dir = pair("");
    for (archway, reference, source, out) in [
        ("a.db", "missing.db", "--reference-db", "certificate.md"),
        (".", "r.db", "--archway-db", "absent/certificate.md"),
    ] {
        let output = invoke(
            dir.path(),
            archway,
            reference,
            &[PRESET, &["--out-md", out]].concat(),
        );
        assert_eq!(output.status.code(), Some(2));
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(error.contains(source), "{error}");
        assert!(error.contains("source database"), "{error}");
        assert!(!error.contains("invalid certificate output path"));
        assert!(!dir.path().join(out).exists());
    }
}

#[test]
fn absolute_tempdir_paths_work_and_nested_symlinks_remain_refused() {
    let dir = pair("");
    let path = dir.path();
    let archway = path.join("a.db");
    let reference = path.join("r.db");
    let cert = path.join("cert.md");
    let ok = invoke(
        path,
        archway.to_str().unwrap(),
        reference.to_str().unwrap(),
        &[PRESET, &["--out-md", cert.to_str().unwrap()]].concat(),
    );
    assert_eq!(ok.status.code(), Some(0), "{ok:?}");
    assert!(cert.is_file());

    symlink(".", path.join("nested")).unwrap();
    let bad_cert = path.join("nested").join("cert.md");
    let bad = invoke(
        path,
        archway.to_str().unwrap(),
        reference.to_str().unwrap(),
        &[PRESET, &["--out-md", bad_cert.to_str().unwrap()]].concat(),
    );
    assert_eq!(bad.status.code(), Some(2), "{bad:?}");
}

#[test]
fn explicit_one_sided_money_column_is_incomplete_unless_partial_results_are_allowed() {
    let dir =
        pair(r#"ALTER TABLE "order" ADD COLUMN total_discounts DECIMAL(18,4) DEFAULT 1.0000"#);
    let args = [
        "--archway-schema",
        "shopify_fivetran",
        "--reference-schema",
        "shopify",
        "--table",
        "order:id",
        "--money-col",
        "order:total_price",
        "--money-col",
        "order:total_discounts",
        "--date-col",
        "order:created_at",
        "--currency-col",
        "order:currency",
    ];
    let out = run(dir.path(), &args, 1);
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["schema"], "archway.shadow-diff/1");
    assert_eq!(report["verdict"], "incomplete");
    assert_eq!(report["coverage"]["complete"], false);
    assert_eq!(
        report["coverage"]["one_sided_money_columns"],
        serde_json::json!([
            {"table": "order", "column": "total_discounts", "present_on": "reference_only"}
        ])
    );
    assert_eq!(order_table(&report)["status"], "match");
    assert_eq!(
        order_table(&report)["money_columns"],
        serde_json::json!(["total_price"])
    );

    let out = run(dir.path(), &[&args[..], &["--allow-partial"]].concat(), 0);
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["verdict"], "ready_to_cutover_partial");
    assert_eq!(
        report["coverage"]["one_sided_money_columns"][0]["present_on"],
        "reference_only"
    );

    // A money column on neither side is a typo and still exits 2.
    run(
        dir.path(),
        &[&args[..], &["--money-col", "order:no_such_amount"]].concat(),
        2,
    );
}
