use archway_data_engine::{EngineError, ReferenceEnv, run_reconcile};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{
    ReconcileCheckKind, ReconcileCheckSpec, StoreManifest, connector_db_path, parse_manifest_bytes,
};
use duckdb::{Connection, types::Value};
use rust_decimal::Decimal;
use serde_json::json;
use std::fs;

fn setup() -> (tempfile::TempDir, StoreManifest) {
    let (dir, manifest) = setup_with_tolerance(None);
    (dir, manifest.unwrap())
}

/// [`setup`] with `tolerance` spliced into the manifest as raw JSON text, so a number
/// literal reaches the parser exactly as written, never through an f64.
fn setup_with_tolerance(
    tolerance: Option<&str>,
) -> (
    tempfile::TempDir,
    Result<StoreManifest, archway_data_manifest::ManifestError>,
) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let doc = json!({
        "schema": "archway.sync-manifest/2", "merchant_id": "test",
        "work_root": root.join("work"), "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "connectors": [{
            "name":"orders", "provider":"shopify", "consumer_id":"test",
            "account_id":"example", "pipeline_name":"shopify", "dataset_name":"orders",
            "database_filename":"orders_raw.duckdb","venv_python":std::env::current_exe().unwrap(),
            "required_env":["SHOPIFY_ADMIN_ACCESS_TOKEN"],
            "schedule":{"interval_seconds":600},
            "incremental":{"shop_id":"test","shop_url":"https://example.myshopify.com","admin_api_version":"2026-01"}
        }],
        "reconcile":{"enabled":true,"reference_kind":"duckdb","checks":[{
            "name":"revenue", "connector":"orders", "kind":"money_parity",
            "duckdb_sql":"SELECT amount FROM totals", "reference_sql":"SELECT 1.00",
            "tolerance":"__TOLERANCE__"
        }]}
    });
    let text = serde_json::to_string(&doc).unwrap().replace(
        r#","tolerance":"__TOLERANCE__""#,
        &tolerance.map_or(String::new(), |t| format!(r#","tolerance":{t}"#)),
    );
    let manifest = match parse_manifest_bytes(text.as_bytes()) {
        Ok(manifest) => manifest,
        Err(e) => return (dir, Err(e)),
    };
    let raw = connector_db_path(&manifest, &manifest.connectors[0]).unwrap();
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    Connection::open(raw)
        .unwrap()
        .execute_batch("CREATE TABLE totals AS SELECT 1.00 AS amount, 'private-id' AS id")
        .unwrap();
    (dir, Ok(manifest))
}

#[test]
fn decimal_tolerance_never_rounds_through_f64() {
    // Both spellings collapse to the same f64, so an f64 tolerance would accept 0.10.
    assert_eq!("0.099999999999999999".parse::<f64>().unwrap(), 0.1);
    let exact = Decimal::from_str_exact("0.099999999999999999").unwrap();
    for raw in [
        "0.099999999999999999",
        "\"0.099999999999999999\"",
        "9.9999999999999999e-2",
    ] {
        let (_dir, m) = setup_with_tolerance(Some(raw));
        let mut m = m.unwrap();
        assert_eq!(m.reconcile.checks[0].tolerance, Some(exact), "{raw}");
        // The manifest serializes the tolerance back as the same exact JSON number.
        assert!(
            serde_json::to_string(&m.reconcile.checks[0])
                .unwrap()
                .contains(r#""tolerance":0.099999999999999999"#)
        );
        for (reference, expected) in [
            ("1.10", "mismatch"),
            ("0.90", "mismatch"),
            ("1.0999", "ok"),
            ("0.900000000000000001", "ok"),
            ("1.099999999999999999", "ok"),
            ("1.100000000000000000", "mismatch"),
        ] {
            m.reconcile.checks[0].reference_sql = Some(format!("SELECT {reference}"));
            let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
            assert_eq!(receipt.status, expected, "{raw} vs {reference}");
        }
    }
    for bad in [
        "-0.01",
        "\"-0.01\"",
        "\"0.1e2\"",
        "\" 0.1\"",
        "\".5\"",
        "\"1_0\"",
        "\"NaN\"",
        "1e-40",
        "0.00000000000000000000000000001",
        "true",
        "null",
    ] {
        assert!(setup_with_tolerance(Some(bad)).1.is_err(), "{bad}");
    }
}

#[test]
fn exact_money_and_ledger() {
    let (_dir, mut m) = setup();
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    let cents = |n: i64| Decimal::new(n, 2);
    for (reference, tolerance, expected) in [
        ("1.00", cents(0), "ok"),
        ("1.01", cents(0), "mismatch"),
        ("1.01", cents(1), "ok"),
        ("0.99", cents(1), "ok"),
        ("1.01", cents(-1), "error"),
        ("'NaN'", cents(0), "error"),
        ("'Infinity'", cents(0), "error"),
        ("NULL", cents(0), "error"),
        ("1, 1", cents(0), "error"),
    ] {
        let check = &mut m.reconcile.checks[0];
        check.reference_sql = Some(format!("SELECT {reference}"));
        check.tolerance = Some(tolerance);
        let result = run_reconcile(&m, &ReferenceEnv::new(), Some(&ledger), None).unwrap();
        assert_eq!(result.status, expected);
        assert_eq!(
            ledger
                .get_connector_state("orders")
                .unwrap()
                .unwrap()
                .last_parity_status
                .as_deref(),
            Some(expected)
        );
    }
    let check = &mut m.reconcile.checks[0];
    check.duckdb_sql =
        "SELECT CAST('999999999999999999999999999999999999.99' AS DECIMAL(38,2))".into();
    check.reference_sql = Some("SELECT '999999999999999999999999999999999999.98'".into());
    assert_eq!(
        run_reconcile(&m, &ReferenceEnv::new(), None, None)
            .unwrap()
            .status,
        "mismatch"
    );
    m.reconcile.checks[0].tolerance = Some(Decimal::new(1, 2));
    assert_eq!(
        run_reconcile(&m, &ReferenceEnv::new(), None, None)
            .unwrap()
            .status,
        "ok"
    );
}

#[test]
fn worst_severity_and_receipt_privacy() {
    let (_dir, mut m) = setup();
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    let env = ReferenceEnv::from([(
        "SHOPIFY_ADMIN_ACCESS_TOKEN".into(),
        "https://synthetic:secret%6cabel@example.invalid".into(),
    )]);
    let check = |local: &str, reference: &str, kind| ReconcileCheckSpec {
        name: "secretlabel".to_owned(),
        connector: "orders".to_owned(),
        kind,
        duckdb_sql: format!("SELECT {local}"),
        reference_sql: Some(format!("SELECT {reference}")),
        tolerance: None,
        fallback_if_table_missing: None,
    };
    use ReconcileCheckKind::{RowCountParity, SqlEquality};
    m.reconcile.checks = vec![
        check("missingcredential", "1", RowCountParity),
        check("-1", "-1", RowCountParity),
        check("1.5", "1.5", RowCountParity),
        check("count(*) FROM totals", "2", RowCountParity),
        check("count(*) FROM totals", "1", RowCountParity),
        check("id,amount FROM totals", "'private-id',1", SqlEquality),
    ];
    let result = run_reconcile(&m, &env, Some(&ledger), None).unwrap();
    assert_eq!(
        result.checks.iter().map(|r| r.status).collect::<Vec<_>>(),
        ["error", "error", "error", "mismatch", "ok", "ok"]
    );
    assert_eq!(result.status, "error");
    assert_eq!(
        ledger
            .get_connector_state("orders")
            .unwrap()
            .unwrap()
            .last_parity_status
            .as_deref(),
        Some("error")
    );
    let summary = serde_json::to_string(&result).unwrap();
    for forbidden in [
        "secretlabel",
        "missingcredential",
        "private-id",
        "SELECT",
        ".duckdb",
        "/work/",
    ] {
        assert!(!summary.contains(forbidden));
    }
}

#[test]
fn scoped_runner_only_after_both_queries_validate() {
    let (_dir, mut m) = setup();
    m.reconcile.reference_kind = Some("bigquery".into());
    m.reconcile.reference_env = vec!["BQ_KEY".into()];
    let env = ReferenceEnv::from([
        ("BQ_KEY".into(), "fake-key".into()),
        ("OTHER".into(), "unrelated".into()),
    ]);
    assert!(matches!(
        run_reconcile(&m, &env, None, None),
        Err(EngineError::MissingReferenceEnv)
    ));
    let runner = |sql: &str, scoped: &ReferenceEnv| {
        assert_eq!(sql, "SELECT 1.00");
        assert_eq!(
            *scoped,
            ReferenceEnv::from([("BQ_KEY".into(), "fake-key".into())])
        );
        Ok(vec![vec![Value::Int(1)]])
    };
    assert_eq!(
        run_reconcile(&m, &env, None, Some(&runner)).unwrap().status,
        "ok"
    );
    let forbidden = |_: &str, _: &ReferenceEnv| -> Result<Vec<Vec<Value>>, EngineError> {
        panic!("runner called")
    };
    m.reconcile.checks[0].reference_sql = Some("SELECT * FROM read_csv('x')".into());
    assert_eq!(
        run_reconcile(&m, &env, None, Some(&forbidden))
            .unwrap()
            .status,
        "error"
    );
    m.reconcile.checks[0].reference_sql = Some("SELECT 1".into());
    m.reconcile.checks[0].duckdb_sql = "DROP TABLE totals".into();
    assert_eq!(
        run_reconcile(&m, &env, None, Some(&forbidden))
            .unwrap()
            .status,
        "error"
    );
}

#[test]
fn reference_database_and_missing_env() {
    let (dir, mut m) = setup();
    let path = dir.path().canonicalize().unwrap().join("reference.duckdb");
    Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE comparison AS SELECT 1.0 AS amount")
        .unwrap();
    m.reconcile.checks[0].reference_sql = Some("SELECT amount FROM comparison".into());
    m.reconcile.reference_env = vec!["REF_DB".into()];
    assert!(matches!(
        run_reconcile(&m, &ReferenceEnv::new(), None, None),
        Err(EngineError::MissingReferenceEnv)
    ));
    let env = ReferenceEnv::from([("REF_DB".into(), path.display().to_string())]);
    let result = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(result.status, "ok");
    assert_eq!(
        serde_json::to_value(&result).unwrap()["checks"][0]["category"],
        "independent_parity"
    );
    assert!(!serde_json::to_string(&result).unwrap().contains(".duckdb"));
    let check = &mut m.reconcile.checks[0];
    check.kind = ReconcileCheckKind::RowCountParity;
    check.duckdb_sql = "SELECT count(*) FROM totals WHERE false".into();
    check.reference_sql = Some("SELECT count(*) FROM comparison WHERE false".into());
    assert_eq!(run_reconcile(&m, &env, None, None).unwrap().status, "ok");
    m.reconcile.checks[0].reference_sql = Some("SELECT count(*) FROM comparison".into());
    assert_eq!(
        run_reconcile(&m, &env, None, None).unwrap().status,
        "mismatch"
    );
    m.reconcile.enabled = false;
    let result = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(result.status, "skipped");
    assert_eq!(result.reason, Some("disabled"));
}

#[test]
fn default_bigquery_runner_uses_isolated_stdin_and_scoped_environment() {
    use std::os::unix::fs::PermissionsExt;
    let (dir, mut m) = setup();
    let interpreter = dir.path().join("synthetic-interpreter");
    fs::write(
        &interpreter,
        r#"#!/bin/sh
set -eu
test "$#" -eq 4
test "$1" = "-I"
test "$2" = "-B"
test "$3" = "-c"
test "$GOOGLE_APPLICATION_CREDENTIALS" = "synthetic-scoped-value"
test -z "${OTHER:-}"
test "$(/bin/cat)" = "SELECT 1.00"
printf '[["1.00"]]'
"#,
    )
    .unwrap();
    fs::set_permissions(&interpreter, fs::Permissions::from_mode(0o700)).unwrap();
    m.default_venv_python = Some(interpreter);
    m.reconcile.reference_kind = Some("bigquery".into());
    m.reconcile.reference_env = vec!["GOOGLE_APPLICATION_CREDENTIALS".into()];
    let env = ReferenceEnv::from([
        (
            "GOOGLE_APPLICATION_CREDENTIALS".into(),
            "synthetic-scoped-value".into(),
        ),
        ("OTHER".into(), "unrelated".into()),
    ]);
    let result = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(result.status, "ok");
    assert!(
        !serde_json::to_string(&result)
            .unwrap()
            .contains("synthetic-scoped-value")
    );
}

#[test]
fn unconfirmed_empty_counts_never_pass_or_mask_failures() {
    let (_dir, mut m) = setup();
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    let count = ReconcileCheckSpec {
        name: "coverage".into(),
        connector: "orders".into(),
        kind: ReconcileCheckKind::RowCountParity,
        duckdb_sql: "SELECT count(*) FROM totals WHERE false".into(),
        reference_sql: Some("SELECT 0.00".into()),
        tolerance: None,
        fallback_if_table_missing: None,
    };
    let env = ReferenceEnv::new();
    m.reconcile.checks.push(count);
    let result = run_reconcile(&m, &env, Some(&ledger), None).unwrap();
    assert_eq!(result.status, "unverified");
    assert_eq!(result.checks[0].status, "unverified_empty");
    let receipt = serde_json::to_value(result).unwrap();
    assert_eq!(receipt["checks"][0]["category"], "extraction_completeness");
    assert_eq!(receipt["checks"][1]["category"], "internal_consistency");
    assert_eq!(
        ledger
            .get_connector_state("orders")
            .unwrap()
            .unwrap()
            .last_parity_status
            .as_deref(),
        Some("unverified")
    );
    for (query, status) in [("SELECT 2", "mismatch"), ("SELECT missing", "error")] {
        m.reconcile.checks[0].reference_sql = Some(query.into());
        assert_eq!(run_reconcile(&m, &env, None, None).unwrap().status, status);
    }

    m.reconcile.checks.remove(0);
    let zero = |_: &str, _: &ReferenceEnv| Ok(vec![vec![Value::BigInt(0)]]);
    assert_eq!(
        run_reconcile(&m, &env, None, Some(&zero)).unwrap().status,
        "ok"
    );
    m.reconcile.reference_env = vec!["REF_DB".into()];
    let raw = connector_db_path(&m, &m.connectors[0]).unwrap();
    let env = ReferenceEnv::from([("REF_DB".into(), raw.display().to_string())]);
    assert_eq!(
        run_reconcile(&m, &env, None, None).unwrap().status,
        "unverified"
    );
}

#[test]
fn shopify_provider_count_is_additional_to_the_local_line_check() {
    let (_dir, mut m) = setup();
    m.reconcile.reference_env = vec!["SHOPIFY_ORDERS_COUNT".into()];
    let check = &mut m.reconcile.checks[0];
    check.kind = ReconcileCheckKind::RowCountParity;
    check.duckdb_sql = "SELECT count(*) FROM totals".into();
    check.reference_sql = Some("SELECT count(DISTINCT id) FROM totals".into());
    let reconcile = |m: &StoreManifest, expected: Option<&str>| {
        let env = expected
            .map(|s| ReferenceEnv::from([("SHOPIFY_ORDERS_COUNT".into(), s.into())]))
            .unwrap_or_default();
        let result = run_reconcile(m, &env, None, None).unwrap();
        let reference = if expected.is_some() {
            "provider_count"
        } else {
            "local"
        };
        assert_eq!(
            serde_json::to_value(&result).unwrap()["checks"][0]["reference"],
            reference
        );
        result.status
    };
    assert_eq!(reconcile(&m, None), "ok");
    assert_eq!(reconcile(&m, Some("1")), "ok");
    assert_eq!(reconcile(&m, Some("2")), "mismatch");
    assert_eq!(reconcile(&m, Some("0")), "mismatch");
    for count in ["-1", "1.5", "unavailable", "1e2"] {
        assert_eq!(reconcile(&m, Some(count)), "error");
    }
    m.reconcile.checks[0].reference_sql = Some("SELECT 0".into());
    assert_eq!(reconcile(&m, Some("1")), "mismatch");
    m.reconcile.checks[0].duckdb_sql.push_str(" WHERE false");
    assert_eq!(reconcile(&m, None), "unverified");
    assert_eq!(reconcile(&m, Some("0")), "ok");
    assert_eq!(reconcile(&m, Some("1")), "mismatch");

    m.reconcile.checks[0].reference_sql = None;
    assert_eq!(reconcile(&m, Some("0")), "ok");
    assert_eq!(reconcile(&m, Some("1")), "mismatch");
    assert_eq!(reconcile(&m, None), "error");
}

#[test]
fn comparing_two_empty_local_result_sets_does_not_prove_completeness() {
    let (_dir, mut m) = setup();
    let check = &mut m.reconcile.checks[0];
    check.kind = ReconcileCheckKind::SqlEquality;
    check.duckdb_sql = "SELECT id FROM totals WHERE false".into();
    check.reference_sql = Some("SELECT id FROM totals WHERE false".into());
    let result = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(result.status, "unverified");
    assert_eq!(result.checks[0].status, "unverified_empty");
}

#[test]
fn scalar_sql_counts_and_zero_deltas_have_distinct_meanings() {
    let (_dir, mut m) = setup();
    for (expression, expected) in [
        ("count(*)::bigint AS n", "unverified"),
        ("coalesce(sum(amount), 0)", "ok"),
    ] {
        let check = &mut m.reconcile.checks[0];
        check.kind = ReconcileCheckKind::SqlEquality;
        check.duckdb_sql = format!("SELECT {expression} FROM totals WHERE false");
        check.reference_sql = Some("SELECT 0".into());
        let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
        assert_eq!(receipt.status, expected);
    }
}
