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

fn database(path: &Path, schema: &str, extra: &str) {
    Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            r#"CREATE SCHEMA {schema};
           SET schema='{schema}';
           CREATE TABLE "order" AS SELECT 'buyer@example.invalid' AS id,
               DATE '2026-03-04' AS created_at, 'USD' AS currency, 14.9900 AS total_price;
           {extra}"#
        ))
        .unwrap();
}

fn pair(extra_reference: &str) -> TempDir {
    let dir = tempdir().unwrap();
    database(&dir.path().join("a.db"), "shopify_fivetran", "");
    database(&dir.path().join("r.db"), "shopify", extra_reference);
    dir
}

fn run(dir: &Path, extra: &[&str], expected: i32) -> Output {
    let digests = || ["a.db", "r.db"].map(|name| Sha256::digest(fs::read(dir.join(name)).unwrap()));
    let before = digests();
    let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(dir)
        .args([
            "shadow-diff",
            "--archway-db",
            "a.db",
            "--reference-db",
            "r.db",
        ])
        .args(extra)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(expected), "{output:?}");
    assert_eq!(before, digests());
    for stream in [&output.stdout, &output.stderr] {
        assert!(!String::from_utf8_lossy(stream).contains("buyer@example.invalid"));
    }
    output
}

const PRESET: &[&str] = &["--preset", "shopify-fivetran"];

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
    assert_eq!(report["tables_compared"], 1);
    assert_eq!(
        report["tables"][0]["money_comparisons"][0]["archway"],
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
}

#[test]
fn preset_fails_on_cent_missing_key_or_one_sided_table() {
    for (change, verdict) in [
        (r#"UPDATE "order" SET total_price = 15.0000"#, "mismatch"),
        (r#"DELETE FROM "order""#, "mismatch"),
        ("CREATE TABLE product(id INTEGER)", "incomplete"),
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
        &[&daily[..], &["--table", "product:id"]].concat(),
        1,
    );
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["verdict"], "incomplete");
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
        let status = Command::new(env!("CARGO_BIN_EXE_archway-data"))
            .current_dir(path)
            .args([
                "shadow-diff",
                "--archway-db",
                "a.db",
                "--reference-db",
                file,
            ])
            .args(PRESET)
            .output()
            .unwrap()
            .status;
        assert_eq!(status.code(), Some(2));
    }
    assert!(!path.join("absent.db").exists());
}
