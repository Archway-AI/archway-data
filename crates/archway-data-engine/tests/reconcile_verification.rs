//! Four-level financial verification and independent reference freshness.
use archway_data_engine::{
    ReconcileReceipt, ReferenceEnv, VerificationLevel, run_reconcile, run_reconcile_strict,
};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{
    ReconcileCheckKind, ReconcileCheckSpec, StoreManifest, connector_db_path, parse_manifest_bytes,
};
use chrono::{Duration, SecondsFormat, Utc};
use duckdb::Connection;
use serde_json::{Value, json};
use std::{fs, path::PathBuf};

const RAW: &str = "CREATE TABLE orders AS
    SELECT * FROM (VALUES (1, 60.00), (2, 40.00)) t(id, amount)";

fn setup() -> (tempfile::TempDir, StoreManifest) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let doc = json!({
        "schema": "archway.sync-manifest/2", "merchant_id": "test",
        "work_root": root.join("work"), "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "connectors": [{
            "name":"shop", "provider":"shopify", "consumer_id":"test",
            "account_id":"example", "pipeline_name":"shopify", "dataset_name":"shop",
            "database_filename":"shop_raw.duckdb","venv_python":std::env::current_exe().unwrap(),
            "required_env":["SHOPIFY_ADMIN_ACCESS_TOKEN"],
            "schedule":{"interval_seconds":600},
            "incremental":{"shop_id":"test","shop_url":"https://example.myshopify.com","admin_api_version":"2026-01"}
        }],
        "reconcile":{"enabled":true,"reference_kind":"duckdb","checks":[]}
    });
    let mut manifest = parse_manifest_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap();
    let raw = connector_db_path(&manifest, &manifest.connectors[0]).unwrap();
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    Connection::open(raw).unwrap().execute_batch(RAW).unwrap();
    manifest.reconcile.checks = vec![count_check(), money_check()];
    (dir, manifest)
}

fn count_check() -> ReconcileCheckSpec {
    ReconcileCheckSpec {
        name: "orders_count".into(),
        connector: "shop".into(),
        kind: ReconcileCheckKind::RowCountParity,
        duckdb_sql: "SELECT count(*) FROM orders".into(),
        reference_sql: Some("SELECT count(DISTINCT id) FROM orders".into()),
        tolerance: None,
    }
}

fn money_check() -> ReconcileCheckSpec {
    ReconcileCheckSpec {
        name: "orders_money".into(),
        connector: "shop".into(),
        kind: ReconcileCheckKind::MoneyParity,
        duckdb_sql: "SELECT sum(amount) FROM orders".into(),
        reference_sql: Some("SELECT sum(amount) FROM orders".into()),
        tolerance: None,
    }
}

/// A separate DuckDB file (a different inode) holding the independent reference.
fn reference_db(m: &StoreManifest, sql: &str) -> PathBuf {
    let path = m.state_root.parent().unwrap().join("reference.duckdb");
    let _ = fs::remove_file(&path);
    Connection::open(&path).unwrap().execute_batch(sql).unwrap();
    path
}

fn json(receipt: &ReconcileReceipt) -> Value {
    serde_json::to_value(receipt).unwrap()
}

fn rfc3339(offset: Duration) -> String {
    (Utc::now() - offset).to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn counted(extra: &[(&str, String)]) -> ReferenceEnv {
    let mut env = ReferenceEnv::from([("SHOPIFY_ORDERS_COUNT".into(), "2".into())]);
    env.extend(extra.iter().map(|(k, v)| ((*k).into(), v.clone())));
    env
}

#[test]
fn local_only_checks_cap_at_internally_consistent() {
    let (_dir, mut m) = setup();
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(receipt.status, "ok");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::InternallyConsistent
    );
    let value = json(&receipt);
    assert_eq!(value["verification_level"], "internally_consistent");
    assert!(value.get("reference_freshness").is_none());

    // Local row counts alone are local consistency too: there is no fifth level.
    m.reconcile.checks = vec![count_check()];
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(receipt.status, "ok");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::InternallyConsistent
    );
    assert_eq!(
        json(&receipt)["verification_level"],
        "internally_consistent"
    );

    // The strict entry point refuses to call local consistency "ok".
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    let strict = run_reconcile_strict(&m, &ReferenceEnv::new(), Some(&ledger), None).unwrap();
    assert_eq!(strict.status, "unverified");
    assert_eq!(strict.reason, Some("financial_verification_required"));
    assert_eq!(
        strict.verification_level,
        VerificationLevel::InternallyConsistent
    );
    assert_eq!(
        ledger
            .get_connector_state("shop")
            .unwrap()
            .unwrap()
            .last_parity_status
            .as_deref(),
        Some("unverified")
    );
}

#[test]
fn provider_orders_count_elevates_to_coverage_verified() {
    let (_dir, mut m) = setup();
    m.reconcile.reference_env = vec!["SHOPIFY_ORDERS_COUNT".into()];
    let receipt = run_reconcile(&m, &counted(&[]), None, None).unwrap();
    assert_eq!(receipt.status, "ok", "{}", json(&receipt));
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::CoverageVerified
    );
    assert_eq!(json(&receipt)["verification_level"], "coverage_verified");
    // Money stays a local consistency check: coverage is not financial verification.
    let strict = run_reconcile_strict(&m, &counted(&[]), None, None).unwrap();
    assert_eq!(strict.status, "unverified");
    assert_eq!(strict.reason, Some("financial_verification_required"));

    // A fresh, declared collection time keeps coverage and is recorded on the receipt.
    let collected = rfc3339(Duration::seconds(120));
    let receipt = run_reconcile(
        &m,
        &counted(&[("SHOPIFY_ORDERS_COUNT_COLLECTED_AT", collected.clone())]),
        None,
        None,
    )
    .unwrap();
    assert_eq!(receipt.status, "ok");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::CoverageVerified
    );
    let freshness = &json(&receipt)["reference_freshness"];
    assert_eq!(freshness["source"], "SHOPIFY_ORDERS_COUNT");
    assert_eq!(freshness["status"], "fresh");
    assert_eq!(freshness["collected_at_utc"], collected);
    assert_eq!(freshness["max_age_seconds"], 86_400);
    assert!(freshness["age_seconds"].as_u64().unwrap() >= 120);

    // A mismatched provider count is never coverage.
    let receipt = run_reconcile(
        &m,
        &ReferenceEnv::from([("SHOPIFY_ORDERS_COUNT".into(), "3".into())]),
        None,
        None,
    )
    .unwrap();
    assert_eq!(receipt.status, "mismatch");
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
}

#[test]
fn stale_or_malformed_orders_count_collection_fails_closed() {
    let (_dir, mut m) = setup();
    m.reconcile.reference_env = vec!["SHOPIFY_ORDERS_COUNT".into()];
    let cases = [
        (
            vec![(
                "SHOPIFY_ORDERS_COUNT_COLLECTED_AT",
                rfc3339(Duration::days(2)),
            )],
            "stale",
        ),
        (
            vec![
                (
                    "SHOPIFY_ORDERS_COUNT_COLLECTED_AT",
                    rfc3339(Duration::seconds(60)),
                ),
                ("SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS", "30".into()),
            ],
            "stale",
        ),
        (
            vec![("SHOPIFY_ORDERS_COUNT_COLLECTED_AT", "yesterday".into())],
            "malformed",
        ),
        (
            vec![(
                "SHOPIFY_ORDERS_COUNT_COLLECTED_AT",
                "2026-03-05T09:00:00+02:00".into(),
            )],
            "malformed",
        ),
        (
            vec![(
                "SHOPIFY_ORDERS_COUNT_COLLECTED_AT",
                rfc3339(-Duration::hours(1)),
            )],
            "malformed",
        ),
    ];
    let max_age = ["0", "604801", "1d", "-5"].into_iter().map(|age| {
        (
            vec![
                (
                    "SHOPIFY_ORDERS_COUNT_COLLECTED_AT",
                    rfc3339(Duration::seconds(5)),
                ),
                ("SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS", age.to_owned()),
            ],
            "malformed",
        )
    });
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    for (extra, expected) in cases.into_iter().chain(max_age) {
        let env = counted(&extra);
        let receipt = run_reconcile(&m, &env, Some(&ledger), None).unwrap();
        let value = json(&receipt);
        assert_eq!(receipt.status, "unverified", "{extra:?}: {value}");
        assert_eq!(receipt.reason, Some("stale_reference"), "{extra:?}");
        assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
        assert_eq!(value["verification_level"], "unverified");
        let count = value["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "orders_count")
            .unwrap();
        assert_eq!(count["reference"], "provider_count");
        assert_eq!(count["status"], "stale_reference");
        assert_eq!(
            value["reference_freshness"]["status"], expected,
            "{extra:?}"
        );
        // Never echo a rejected value onto the receipt.
        if expected == "malformed" {
            for (_, raw) in extra.iter().filter(|(_, raw)| raw.len() > 4) {
                assert!(!value.to_string().contains(raw.as_str()), "{raw}");
            }
        }
        assert_eq!(
            ledger
                .get_connector_state("shop")
                .unwrap()
                .unwrap()
                .last_parity_status
                .as_deref(),
            Some("unverified")
        );
    }
}

#[test]
fn equal_count_substitution_with_mismatched_money_fails_independent_parity() {
    let (_dir, mut m) = setup();
    // Same number of orders, different money: a substituted or partial dataset.
    let reference = reference_db(
        &m,
        "CREATE TABLE orders AS SELECT * FROM (VALUES (1, 60.00), (2, 39.99)) t(id, amount)",
    );
    m.reconcile.reference_env = vec!["REF_DB".into()];
    let env = ReferenceEnv::from([("REF_DB".into(), reference.display().to_string())]);
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "mismatch", "{value}");
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
    let checks = value["checks"].as_array().unwrap();
    assert_eq!(checks[0]["name"], "orders_count");
    assert_eq!(checks[0]["status"], "ok");
    assert_eq!(checks[1]["name"], "orders_money");
    assert_eq!(checks[1]["category"], "independent_parity");
    assert_eq!(checks[1]["status"], "mismatch");
    let strict = run_reconcile_strict(&m, &env, None, None).unwrap();
    assert_eq!(strict.status, "mismatch");
}

#[test]
fn independent_count_and_money_reach_financially_verified() {
    let (_dir, mut m) = setup();
    let reference = reference_db(&m, RAW);
    m.reconcile.reference_env = vec!["REF_DB".into()];
    let env = ReferenceEnv::from([("REF_DB".into(), reference.display().to_string())]);
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(receipt.status, "ok", "{}", json(&receipt));
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::FinanciallyVerified
    );
    assert_eq!(json(&receipt)["verification_level"], "financially_verified");
    let strict = run_reconcile_strict(&m, &env, None, None).unwrap();
    assert_eq!(strict.status, "ok");
    assert_eq!(strict.reason, None);

    // Independent money without an independent count is not financial verification.
    m.reconcile.checks = vec![money_check()];
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(receipt.status, "ok");
    assert_ne!(
        receipt.verification_level,
        VerificationLevel::FinanciallyVerified
    );

    // A "reference" that is the raw database itself is never independent.
    m.reconcile.checks = vec![count_check(), money_check()];
    let raw = connector_db_path(&m, &m.connectors[0]).unwrap();
    let same = ReferenceEnv::from([("REF_DB".into(), raw.display().to_string())]);
    let receipt = run_reconcile(&m, &same, None, None).unwrap();
    assert_eq!(receipt.status, "ok");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::InternallyConsistent
    );
}

#[test]
fn disabled_or_failed_reconciliation_is_unverified() {
    let (_dir, mut m) = setup();
    m.reconcile.enabled = false;
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(receipt.status, "skipped");
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
    m.reconcile.enabled = true;
    m.reconcile.checks[1].reference_sql = Some("SELECT 1".into());
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(receipt.status, "mismatch");
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
}

#[test]
fn verification_level_serializes_exactly_four_levels() {
    let levels = [
        VerificationLevel::Unverified,
        VerificationLevel::InternallyConsistent,
        VerificationLevel::CoverageVerified,
        VerificationLevel::FinanciallyVerified,
    ];
    // An exhaustive match: adding a fifth variant stops this test compiling.
    for level in levels {
        match level {
            VerificationLevel::Unverified
            | VerificationLevel::InternallyConsistent
            | VerificationLevel::CoverageVerified
            | VerificationLevel::FinanciallyVerified => {}
        }
    }
    assert_eq!(
        serde_json::to_value(levels).unwrap(),
        json!([
            "unverified",
            "internally_consistent",
            "coverage_verified",
            "financially_verified"
        ])
    );
}

fn order_ids_check() -> ReconcileCheckSpec {
    ReconcileCheckSpec {
        name: "orders_ids".into(),
        connector: "shop".into(),
        kind: ReconcileCheckKind::SqlEquality,
        duckdb_sql: "SELECT id FROM orders ORDER BY id".into(),
        reference_sql: Some("SELECT id FROM orders ORDER BY id".into()),
        tolerance: None,
    }
}

#[test]
fn independent_sql_equality_without_money_parity_is_not_financially_verified() {
    let (_dir, mut m) = setup();
    let reference = reference_db(&m, RAW);
    m.reconcile.reference_env = vec!["REF_DB".into()];
    // Matching independent counts and order IDs, but no money check at all.
    m.reconcile.checks = vec![count_check(), order_ids_check()];
    let env = ReferenceEnv::from([("REF_DB".into(), reference.display().to_string())]);
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "ok", "{value}");
    assert_eq!(value["checks"][1]["category"], "independent_parity");
    assert_eq!(value["checks"][1]["status"], "ok");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::CoverageVerified
    );
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    let strict = run_reconcile_strict(&m, &env, Some(&ledger), None).unwrap();
    assert_eq!(strict.status, "unverified");
    assert_eq!(strict.reason, Some("financial_verification_required"));
    assert_eq!(
        strict.verification_level,
        VerificationLevel::CoverageVerified
    );
}

/// `setup` with a second Shopify connector, `shop_b`, holding the same raw orders.
fn setup_two() -> (tempfile::TempDir, StoreManifest) {
    let (dir, mut m) = setup();
    let mut b = m.connectors[0].clone();
    b.name = "shop_b".into();
    b.pipeline_name = "shopify_b".into();
    b.dataset_name = "shop_b".into();
    b.database_filename = "shop_b_raw.duckdb".into();
    let raw = connector_db_path(&m, &b).unwrap();
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    Connection::open(raw).unwrap().execute_batch(RAW).unwrap();
    m.connectors.push(b);
    (dir, m)
}

#[test]
fn financial_evidence_is_graded_per_connector() {
    let (_dir, mut m) = setup_two();
    let reference = reference_db(&m, RAW);
    m.reconcile.reference_env = vec!["REF_DB".into()];
    let env = ReferenceEnv::from([("REF_DB".into(), reference.display().to_string())]);
    // Connector A proves only coverage; connector B proves only money.
    let mut money_b = money_check();
    money_b.connector = "shop_b".into();
    m.reconcile.checks = vec![count_check(), money_b.clone()];
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "ok", "{value}");
    assert_eq!(value["checks"][0]["category"], "extraction_completeness");
    assert_eq!(value["checks"][1]["category"], "independent_parity");
    // The weakest connector sets the receipt: B has no independent count.
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::InternallyConsistent
    );
    let strict = run_reconcile_strict(&m, &env, None, None).unwrap();
    assert_eq!(strict.status, "unverified");
    assert_eq!(strict.reason, Some("financial_verification_required"));

    // Each connector independently proving count and money reaches the top level.
    let mut count_b = count_check();
    count_b.name = "orders_count_b".into();
    count_b.connector = "shop_b".into();
    money_b.name = "orders_money_b".into();
    m.reconcile.checks = vec![count_check(), money_check(), count_b, money_b];
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(receipt.status, "ok", "{}", json(&receipt));
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::FinanciallyVerified
    );
    let strict = run_reconcile_strict(&m, &env, None, None).unwrap();
    assert_eq!(strict.status, "ok");
}

#[test]
fn blank_orders_count_freshness_values_fail_closed() {
    let (_dir, mut m) = setup();
    m.reconcile.reference_env = vec!["SHOPIFY_ORDERS_COUNT".into()];
    let fresh = rfc3339(Duration::seconds(5));
    let cases = [
        vec![("SHOPIFY_ORDERS_COUNT_COLLECTED_AT", "   ".to_owned())],
        vec![("SHOPIFY_ORDERS_COUNT_COLLECTED_AT", String::new())],
        vec![
            ("SHOPIFY_ORDERS_COUNT_COLLECTED_AT", fresh.clone()),
            ("SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS", "   ".to_owned()),
        ],
        vec![("SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS", "   ".to_owned())],
    ];
    for extra in cases {
        let receipt = run_reconcile(&m, &counted(&extra), None, None).unwrap();
        let value = json(&receipt);
        assert_eq!(receipt.status, "unverified", "{extra:?}: {value}");
        assert_eq!(receipt.reason, Some("stale_reference"), "{extra:?}");
        assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
        assert_eq!(value["reference_freshness"]["status"], "malformed");
        assert_eq!(value["checks"][0]["status"], "stale_reference");
    }
}
