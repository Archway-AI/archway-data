use archway_data_engine::{EngineError, ReferenceEnv, run_reconcile};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{
    ReconcileCheckKind, ReconcileCheckSpec, StoreManifest, connector_db_path, parse_manifest_bytes,
};
use duckdb::{Connection, types::Value};
use serde_json::json;
use std::fs;

fn setup() -> (tempfile::TempDir, StoreManifest) {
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
            "duckdb_sql":"SELECT amount FROM totals", "reference_sql":"SELECT 1.00"
        }]}
    });
    let manifest = parse_manifest_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap();
    let raw = connector_db_path(&manifest, &manifest.connectors[0]).unwrap();
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    Connection::open(raw)
        .unwrap()
        .execute_batch("CREATE TABLE totals AS SELECT 1.00 AS amount, 'private-id' AS id")
        .unwrap();
    (dir, manifest)
}

#[test]
fn exact_money_and_ledger() {
    let (_dir, mut m) = setup();
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    for (reference, tolerance, expected) in [
        ("1.00", 0.0, "ok"),
        ("1.01", 0.0, "mismatch"),
        ("1.01", 0.01, "ok"),
        ("0.99", 0.01, "ok"),
        ("1.01", -0.01, "error"),
        ("1.00", f64::NAN, "error"),
        ("1.00", f64::INFINITY, "error"),
        ("'NaN'", 0.0, "error"),
        ("'Infinity'", 0.0, "error"),
        ("NULL", 0.0, "error"),
        ("1, 1", 0.0, "error"),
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
    m.reconcile.checks[0].tolerance = Some(0.01);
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
    assert!(!serde_json::to_string(&result).unwrap().contains(".duckdb"));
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
