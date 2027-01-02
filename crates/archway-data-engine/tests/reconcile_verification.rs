//! Four-level financial verification, independent reference freshness and provenance,
//! and the period, currency and identity counterexamples that scalar parity misses.
use archway_data_engine::{
    ReconcileProbe, ReconcileReceipt, ReferenceEnv, VerificationLevel, run_reconcile,
    run_reconcile_probed, run_reconcile_strict,
};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{
    ReconcileCheckKind, ReconcileCheckSpec, ReferenceCollectedAt, ReferenceDigest,
    ReferenceMetadataSpec, StoreManifest, connector_db_path, parse_manifest_bytes,
};
use chrono::{Duration, SecondsFormat, Utc};
use duckdb::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};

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
        fallback_if_table_missing: None,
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
        fallback_if_table_missing: None,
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
fn scalar_independent_count_and_money_cap_at_coverage_verified() {
    // Test 4: the pre-certification manifest shape. A matching independent count and a
    // single matching sum cannot see swapped periods, currencies or substituted IDs.
    let (_dir, mut m) = setup();
    let reference = reference_db(&m, RAW);
    m.reconcile.reference_env = vec!["REF_DB".into()];
    let env = ReferenceEnv::from([("REF_DB".into(), reference.display().to_string())]);
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "ok", "{value}");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::CoverageVerified
    );
    assert_eq!(
        value["financial_certification_gaps"],
        json!([
            "missing_period_currency_parity",
            "missing_identity_coverage_parity",
            "missing_reference_provenance",
            "missing_reference_digest_binding"
        ])
    );
    assert!(value.get("reference_provenance").is_none());
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    let strict = run_reconcile_strict(&m, &env, Some(&ledger), None).unwrap();
    assert_eq!(strict.status, "unverified");
    assert_eq!(strict.reason, Some("financial_verification_required"));
    assert_eq!(
        strict.verification_level,
        VerificationLevel::CoverageVerified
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

    // Fresh provenance alone does not lift scalar checks to financial certification.
    m.reconcile.reference_metadata = Some(bound(&reference, inline(Duration::seconds(30))));
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::CoverageVerified
    );
    assert_eq!(
        receipt.financial_certification_gaps,
        [
            "missing_period_currency_parity",
            "missing_identity_coverage_parity"
        ]
    );

    // Independent money without an independent count is not even coverage.
    m.reconcile.checks = vec![money_check()];
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(receipt.status, "ok");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::InternallyConsistent
    );

    // A "reference" that is the raw database itself is never independent.
    m.reconcile.reference_metadata = None;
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
        fallback_if_table_missing: None,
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
    for connector in ["shop", "shop_b"] {
        let raw = connector_db_path(&m, m.connector(connector).unwrap()).unwrap();
        fs::remove_file(&raw).unwrap();
        Connection::open(raw)
            .unwrap()
            .execute_batch(LEDGER)
            .unwrap();
    }
    let reference = reference_db(&m, LEDGER);
    m.reconcile.reference_env = vec!["REF_DB".into()];
    m.reconcile.reference_metadata = Some(bound(&reference, inline(Duration::seconds(30))));
    let env = ReferenceEnv::from([("REF_DB".into(), reference.display().to_string())]);
    // Connector A proves buckets and identity; connector B only scalar count and money.
    let b = |mut check: ReconcileCheckSpec| {
        check.name = format!("{}_b", check.name);
        check.connector = "shop_b".into();
        check
    };
    m.reconcile.checks = vec![
        period_check(),
        identity_check(),
        b(fin_count_check()),
        b(money_check()),
    ];
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "ok", "{value}");
    // The weakest connector sets the receipt: B never vouches through A's evidence.
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::CoverageVerified
    );
    assert_eq!(
        receipt.financial_certification_gaps,
        [
            "missing_period_currency_parity",
            "missing_identity_coverage_parity"
        ]
    );
    let strict = run_reconcile_strict(&m, &env, None, None).unwrap();
    assert_eq!(strict.status, "unverified");
    assert_eq!(strict.reason, Some("financial_verification_required"));

    // Each connector independently proving buckets and identity reaches the top level.
    m.reconcile.checks = vec![
        period_check(),
        identity_check(),
        b(period_check()),
        b(identity_check()),
    ];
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

// Shopify-shaped legacy reconcile with the same primary/fallback structure as
// `archway_data_rest::shopify_reconcile()`: the primary query reads the paginated
// `src_shopify.order_adjustments` child rows (and the embedded snapshot only for refunds
// without children); the fallback reads only the embedded refund snapshot. Both fail
// closed when Shopify truncated the snapshot. The engine crate alone builds DuckDB
// without the `json` extension (the binary gets it from `archway-data-rest`), so this
// replica reads the snapshot with core string functions; `shopify_certification.rs`
// runs the real JSON SQL.
fn snapshot_adjustments(refunds: &str) -> String {
    format!(
        "SELECT refund_id, reason, cast(amount AS DECIMAL(18,4)) AS amount FROM (\
            SELECT f.id AS refund_id, \
                unnest(regexp_extract_all(f.raw, '\"reason\":\"([^\"]*)\"', 1)) AS reason, \
                unnest(regexp_extract_all(f.raw, '\"amount\":\"([^\"]*)\"', 1)) AS amount \
            FROM (SELECT r.id, CASE \
                WHEN contains(r._archway_raw_json, '\"hasNextPage\":true') \
                    THEN error('incomplete adjustment snapshot') \
                ELSE r._archway_raw_json END AS raw \
                FROM {refunds}) f) AS snapshot"
    )
}

fn order_sales_primary() -> String {
    let snapshot = snapshot_adjustments(
        "src_shopify.refunds r WHERE NOT EXISTS (SELECT 1 FROM src_shopify.order_adjustments c \
         WHERE c.refund_id = r.id)",
    );
    format!(
        "SELECT a.refund_id, a.reason, a.amount \
         FROM src_shopify.order_adjustments a JOIN src_shopify.refunds r ON r.id = a.refund_id \
         UNION ALL {snapshot}"
    )
}

fn order_sales_fallback() -> String {
    snapshot_adjustments("src_shopify.refunds r")
}

fn net_sales_sql(adjustments: &str) -> String {
    format!(
        "SELECT coalesce(max(abs(o.subtotal_price - coalesce(r.merchandise, 0) \
            - o.current_subtotal_price)), 0) AS internal_consistency \
         FROM src_shopify.orders o LEFT JOIN (\
            SELECT r.order_id, sum(c.merchandise) AS merchandise FROM src_shopify.refunds r \
            JOIN (SELECT refund_id, subtotal AS merchandise FROM src_shopify.order_line_refunds \
                  UNION ALL SELECT refund_id, amount FROM ({adjustments}) AS adjustments \
                  WHERE lower(replace(reason, ' ', '_')) IN ('restock','restocking_fee','return_fee')) c \
            ON c.refund_id = r.id GROUP BY r.order_id) r ON r.order_id = o.id"
    )
}

fn legacy_check(fallback: Value) -> Value {
    json!({
        "name": "shopify_net_sales_parity", "connector": "shop", "kind": "money_parity",
        "duckdb_sql": net_sales_sql(&order_sales_primary()), "reference_sql": "SELECT 0",
        "fallback_if_table_missing": fallback
    })
}

fn shopify_fallback() -> Value {
    json!({"schema": "src_shopify", "table": "order_adjustments",
           "duckdb_sql": net_sales_sql(&order_sales_fallback())})
}

/// A Shopify manifest parsed from JSON (so the fallback goes through manifest validation)
/// whose raw database holds one order and one refund with 105 restocking-fee adjustments.
/// The embedded snapshot holds the first 100 with `hasNextPage = truncated`. With
/// `child_rows = None` the `src_shopify.order_adjustments` table does not exist at all.
fn legacy_shopify(
    checks: Value,
    child_rows: Option<usize>,
    truncated: bool,
) -> Result<(tempfile::TempDir, StoreManifest, PathBuf), archway_data_manifest::ManifestError> {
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
        "reconcile":{"enabled":true,"reference_kind":"duckdb",
                     "reference_env":["SHOPIFY_ORDERS_COUNT"],"checks":checks}
    });
    let manifest = parse_manifest_bytes(&serde_json::to_vec(&doc).unwrap())?;
    let raw = connector_db_path(&manifest, &manifest.connectors[0]).unwrap();
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    let db = Connection::open(&raw).unwrap();
    // 200.00 sold; 50.00 returned less 105 x 0.10 restocking fees leaves 160.50. The
    // first 100 embedded adjustments alone leave 160.00.
    let current = match (child_rows, truncated) {
        (Some(_), _) | (None, true) => "160.50",
        (None, false) => "160.00",
    };
    db.execute_batch(&format!(
        "CREATE SCHEMA src_shopify;
         CREATE TABLE src_shopify.orders (id BIGINT, subtotal_price DECIMAL(18,4),
             current_subtotal_price DECIMAL(18,4));
         CREATE TABLE src_shopify.refunds (order_id BIGINT, id VARCHAR, _archway_raw_json VARCHAR);
         CREATE TABLE src_shopify.order_line_refunds (refund_id VARCHAR, subtotal DECIMAL(18,4));
         INSERT INTO src_shopify.orders VALUES (1, 200, {current});
         INSERT INTO src_shopify.order_line_refunds VALUES ('gid://shopify/Refund/1', 50);"
    ))
    .unwrap();
    let node = |i: usize| {
        json!({"id":format!("gid://shopify/OrderAdjustment/{i}"),"reason":"RESTOCKING_FEE",
            "amountSet":{"shopMoney":{"amount":"-0.10"}}})
    };
    let snapshot = json!({"orderAdjustments":{"nodes":(1..=100).map(node).collect::<Vec<_>>(),
        "pageInfo":{"hasNextPage":truncated}}});
    db.execute(
        "INSERT INTO src_shopify.refunds VALUES (1, 'gid://shopify/Refund/1', ?)",
        [snapshot.to_string()],
    )
    .unwrap();
    if let Some(rows) = child_rows {
        db.execute_batch(
            "CREATE TABLE src_shopify.order_adjustments (refund_id VARCHAR, id VARCHAR,
                 amount DECIMAL(18,4), reason VARCHAR)",
        )
        .unwrap();
        for i in 1..=rows {
            db.execute(
                "INSERT INTO src_shopify.order_adjustments
                 VALUES ('gid://shopify/Refund/1', ?, -0.10, 'RESTOCKING_FEE')",
                [format!("gid://shopify/OrderAdjustment/{i}")],
            )
            .unwrap();
        }
    }
    drop(db);
    Ok((dir, manifest, raw))
}

fn check_statuses(receipt: &ReconcileReceipt) -> Vec<&'static str> {
    receipt.checks.iter().map(|c| c.status).collect()
}

#[test]
fn pre_stream_database_without_order_adjustments_table_uses_the_snapshot_fallback() {
    let checks = json!([legacy_check(shopify_fallback())]);
    // Truncated embedded snapshot and no order_adjustments table: fail closed.
    let (_dir, m, _) = legacy_shopify(checks.clone(), None, true).unwrap();
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&receipt), ["error"]);
    assert_eq!(receipt.status, "error");
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);

    // Complete embedded snapshot and no order_adjustments table: reconciles cleanly.
    let (_dir, m, _) = legacy_shopify(checks.clone(), None, false).unwrap();
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&receipt), ["ok"]);
    assert_eq!(receipt.status, "ok");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::InternallyConsistent
    );

    // Without the fallback, the same pre-stream database cannot even bind the check.
    let (_dir, mut m, _) = legacy_shopify(checks.clone(), None, false).unwrap();
    m.reconcile.checks[0].fallback_if_table_missing = None;
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&receipt), ["error"]);

    // The table exists with all 105 paginated rows while the snapshot is truncated: the
    // primary query runs and counts every adjustment.
    let (_dir, m, _) = legacy_shopify(checks.clone(), Some(105), true).unwrap();
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&receipt), ["ok"]);
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::InternallyConsistent
    );

    // An existing table never falls back, even when the primary query fails at runtime:
    // an empty order_adjustments table leaves the truncated snapshot failing closed.
    let (_dir, m, _) = legacy_shopify(checks, Some(0), true).unwrap();
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&receipt), ["error"]);
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
}

#[test]
fn fallback_if_table_missing_sql_passes_the_readonly_guard() {
    for sql in [
        "DELETE FROM src_shopify.refunds",
        "SELECT 0; DROP TABLE src_shopify.refunds",
        "CREATE TABLE src_shopify.order_adjustments AS SELECT 1",
    ] {
        let fallback = json!({"schema":"src_shopify","table":"order_adjustments","duckdb_sql":sql});
        let (_dir, m, raw) = legacy_shopify(json!([legacy_check(fallback)]), None, false).unwrap();
        let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
        assert_eq!(check_statuses(&receipt), ["error"], "{sql}");
        assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
        // The raw database is untouched and still has no order_adjustments table.
        let db = Connection::open(&raw).unwrap();
        let tables: i64 = db
            .query_row(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'src_shopify'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tables, 3, "{sql}");
        let refunds: i64 = db
            .query_row("SELECT count(*) FROM src_shopify.refunds", [], |r| r.get(0))
            .unwrap();
        assert_eq!(refunds, 1, "{sql}");
    }
    // A non-readonly fallback is rejected even when the table exists and the
    // fallback would not be selected.
    let fallback = json!({"schema":"src_shopify","table":"order_adjustments",
                          "duckdb_sql":"DELETE FROM src_shopify.refunds"});
    let (_dir, m, _) = legacy_shopify(json!([legacy_check(fallback)]), Some(105), true).unwrap();
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&receipt), ["error"]);
}

#[test]
fn manifest_rejects_invalid_fallback_if_table_missing() {
    let sql = net_sales_sql(&order_sales_fallback());
    for fallback in [
        json!({"schema":"src shopify","table":"order_adjustments","duckdb_sql":sql}),
        json!({"schema":"src_shopify","table":"order_adjustments;--","duckdb_sql":sql}),
        json!({"schema":"","table":"order_adjustments","duckdb_sql":sql}),
        json!({"schema":"src_shopify","table":"order_adjustments","duckdb_sql":"   "}),
        json!({"schema":"src_shopify","table":"order_adjustments","duckdb_sql":""}),
        json!({"schema":"src_shopify","table":"order_adjustments"}),
        json!({"schema":"src_shopify","table":"order_adjustments","duckdb_sql":sql,"extra":1}),
        json!("src_shopify.order_adjustments"),
        Value::Null,
    ] {
        assert!(
            legacy_shopify(json!([legacy_check(fallback.clone())]), None, false).is_err(),
            "{fallback}"
        );
    }
    // A valid fallback round-trips; a check without one serializes without the key.
    let (_dir, m, _) =
        legacy_shopify(json!([legacy_check(shopify_fallback())]), None, false).unwrap();
    let fallback = m.reconcile.checks[0]
        .fallback_if_table_missing
        .as_ref()
        .unwrap();
    assert_eq!(
        (fallback.schema.as_str(), fallback.table.as_str()),
        ("src_shopify", "order_adjustments")
    );
    let plain = serde_json::to_value(money_check()).unwrap();
    assert!(plain.get("fallback_if_table_missing").is_none());
}

#[test]
fn mixed_case_order_adjustments_table_runs_primary_query_not_fallback() {
    let checks = json!([legacy_check(shopify_fallback())]);
    // Rename order_adjustments to mixed case while the embedded snapshot is truncated:
    // case-insensitive catalog lookup must still see the existing table and run the
    // primary query across all 105 authoritative rows.
    let (_dir, m, raw) = legacy_shopify(checks.clone(), Some(105), true).unwrap();
    let db = Connection::open(&raw).unwrap();
    db.execute_batch(r#"ALTER TABLE src_shopify.order_adjustments RENAME TO "Order_Adjustments""#)
        .unwrap();
    drop(db);
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&receipt), ["ok"]);
    assert_eq!(receipt.status, "ok");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::InternallyConsistent
    );

    // Mixed-case schema name ("Src_Shopify") with mixed-case table name ("Order_Adjustments")
    // must also match case-insensitively.
    let (_dir, m2, raw2) = legacy_shopify(checks, Some(105), true).unwrap();
    let db2 = Connection::open(&raw2).unwrap();
    db2.execute_batch(
        r#"CREATE SCHEMA tmp_stage;
           CREATE TABLE tmp_stage.orders AS SELECT * FROM src_shopify.orders;
           CREATE TABLE tmp_stage.refunds AS SELECT * FROM src_shopify.refunds;
           CREATE TABLE tmp_stage.order_line_refunds AS SELECT * FROM src_shopify.order_line_refunds;
           CREATE TABLE tmp_stage.order_adjustments AS SELECT * FROM src_shopify.order_adjustments;
           DROP SCHEMA src_shopify CASCADE;
           CREATE SCHEMA "Src_Shopify";
           CREATE TABLE "Src_Shopify".orders AS SELECT * FROM tmp_stage.orders;
           CREATE TABLE "Src_Shopify".refunds AS SELECT * FROM tmp_stage.refunds;
           CREATE TABLE "Src_Shopify".order_line_refunds AS SELECT * FROM tmp_stage.order_line_refunds;
           CREATE TABLE "Src_Shopify"."Order_Adjustments" AS SELECT * FROM tmp_stage.order_adjustments;
           DROP SCHEMA tmp_stage CASCADE;"#,
    )
    .unwrap();
    drop(db2);
    let receipt2 = run_reconcile(&m2, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&receipt2), ["ok"]);
    assert_eq!(receipt2.status, "ok");
    assert_eq!(
        receipt2.verification_level,
        VerificationLevel::InternallyConsistent
    );
}

#[test]
fn primary_runtime_error_with_existing_table_never_retries_succeeding_fallback() {
    let check = json!({
        "name": "shopify_primary_boom",
        "connector": "shop",
        "kind": "money_parity",
        "duckdb_sql": "SELECT error('primary boom') FROM src_shopify.order_adjustments",
        "fallback_if_table_missing": {
            "schema": "src_shopify",
            "table": "order_adjustments",
            "duckdb_sql": "SELECT 0"
        },
        "reference_sql": "SELECT 0"
    });

    // When the table exists, a runtime failure in the primary query must propagate as an
    // error receipt rather than silently executing the succeeding fallback.
    let (_dir, m_present, _) = legacy_shopify(json!([check.clone()]), Some(1), false).unwrap();
    let receipt = run_reconcile(&m_present, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&receipt), ["error"]);
    assert_eq!(receipt.status, "error");
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);

    // Control: when the table is genuinely absent, the same fallback succeeds cleanly.
    let (_dir, m_absent, _) = legacy_shopify(json!([check]), None, false).unwrap();
    let control = run_reconcile(&m_absent, &ReferenceEnv::new(), None, None).unwrap();
    assert_eq!(check_statuses(&control), ["ok"]);
    assert_eq!(control.status, "ok");
}

// Orders with an accounting date, currency and amount. The reference variants below keep
// the order count and the grand total (180.00) identical to defeat scalar parity.
const LEDGER: &str = "CREATE TABLE orders AS SELECT * FROM (VALUES
    (1001, DATE '2026-01-15', 'USD', 100.00),
    (1002, DATE '2026-02-10', 'USD', 80.00)) t(id, booked_on, currency, amount)";

fn ledger_rows(rows: &[(i64, &str, &str, &str)]) -> String {
    let values: Vec<String> = rows
        .iter()
        .map(|(id, day, currency, amount)| format!("({id}, DATE '{day}', '{currency}', {amount})"))
        .collect();
    format!(
        "CREATE TABLE orders AS SELECT * FROM (VALUES {}) t(id, booked_on, currency, amount)",
        values.join(", ")
    )
}

const PERIOD_SQL: &str = "SELECT strftime(booked_on, '%Y-%m') AS period_key, currency, \
    sum(amount) AS amount FROM orders GROUP BY 1, 2";

fn period_check() -> ReconcileCheckSpec {
    ReconcileCheckSpec {
        name: "orders_period_currency".into(),
        connector: "shop".into(),
        kind: ReconcileCheckKind::PeriodCurrencyMoneyParity,
        duckdb_sql: PERIOD_SQL.into(),
        reference_sql: Some(PERIOD_SQL.into()),
        tolerance: None,
        fallback_if_table_missing: None,
    }
}

fn identity_check() -> ReconcileCheckSpec {
    ReconcileCheckSpec {
        name: "orders_identity".into(),
        connector: "shop".into(),
        kind: ReconcileCheckKind::IdentityCoverageParity,
        duckdb_sql: "SELECT id FROM orders".into(),
        reference_sql: Some("SELECT id FROM orders".into()),
        tolerance: None,
        fallback_if_table_missing: None,
    }
}

fn fin_count_check() -> ReconcileCheckSpec {
    ReconcileCheckSpec {
        reference_sql: Some("SELECT count(*) FROM orders".into()),
        ..count_check()
    }
}

fn inline(age: Duration) -> ReferenceCollectedAt {
    ReferenceCollectedAt::Utc(rfc3339(age))
}

fn metadata(collected_at: ReferenceCollectedAt) -> ReferenceMetadataSpec {
    ReferenceMetadataSpec {
        reference_id: "fivetran-shopify-export".into(),
        scope: "shop example, orders through 2026-02-28".into(),
        collected_at,
        max_age_seconds: None,
        reference_sha256: None,
    }
}

/// Lowercase hex SHA-256 of a file's bytes.
fn sha256_of(path: &Path) -> String {
    Sha256::digest(fs::read(path).unwrap())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Provenance bound to the current bytes of the reference file at `path`.
fn bound(path: &Path, collected_at: ReferenceCollectedAt) -> ReferenceMetadataSpec {
    ReferenceMetadataSpec {
        reference_sha256: Some(ReferenceDigest::Sha256(sha256_of(path))),
        ..metadata(collected_at)
    }
}

/// Raw orders from `LEDGER`, an independent reference file holding `reference`, fresh
/// provenance, and the full certification suite plus the legacy scalar checks.
fn financial(reference: &str) -> (tempfile::TempDir, StoreManifest, ReferenceEnv) {
    let (dir, mut m) = setup();
    let raw = connector_db_path(&m, &m.connectors[0]).unwrap();
    fs::remove_file(&raw).unwrap();
    Connection::open(raw)
        .unwrap()
        .execute_batch(LEDGER)
        .unwrap();
    let path = reference_db(&m, reference);
    m.reconcile.reference_env = vec!["REF_DB".into()];
    m.reconcile.reference_metadata = Some(bound(&path, inline(Duration::seconds(30))));
    m.reconcile.checks = vec![
        fin_count_check(),
        money_check(),
        period_check(),
        identity_check(),
    ];
    let env = ReferenceEnv::from([("REF_DB".into(), path.display().to_string())]);
    (dir, m, env)
}

fn check_json<'v>(value: &'v Value, name: &str) -> &'v Value {
    value["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .unwrap()
}

/// The scalar checks pass and `failing` mismatches: never financially verified, strict
/// or not.
fn assert_counterexample(m: &StoreManifest, env: &ReferenceEnv, failing: &str) -> Value {
    let receipt = run_reconcile(m, env, None, None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "mismatch", "{value}");
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
    assert_eq!(check_json(&value, "orders_count")["status"], "ok");
    assert_eq!(check_json(&value, "orders_money")["status"], "ok");
    assert_eq!(check_json(&value, failing)["status"], "mismatch");
    assert_eq!(value["financial_certification_gaps"][0], "checks_not_ok");
    let strict = run_reconcile_strict(m, env, None, None).unwrap();
    assert_eq!(strict.status, "mismatch");
    assert_ne!(
        strict.verification_level,
        VerificationLevel::FinanciallyVerified
    );
    value
}

#[test]
fn swapped_accounting_periods_never_reach_financially_verified() {
    // Test 1: Jan $100 + Feb $80 versus Jan $80 + Feb $100.
    let swapped = ledger_rows(&[
        (1001, "2026-01-15", "USD", "80.00"),
        (1002, "2026-02-10", "USD", "100.00"),
    ]);
    let (_dir, m, env) = financial(&swapped);
    let value = assert_counterexample(&m, &env, "orders_period_currency");
    let buckets = &check_json(&value, "orders_period_currency")["buckets"];
    assert_eq!(
        *buckets,
        json!({"local_bucket_count": 2, "reference_bucket_count": 2,
               "mismatched_bucket_count": 2, "local_only_bucket_count": 0,
               "reference_only_bucket_count": 0, "max_abs_delta": "20.00"})
    );
    assert_eq!(check_json(&value, "orders_identity")["status"], "ok");
}

#[test]
fn swapped_currencies_never_reach_financially_verified() {
    // Test 2: USD $100 + EUR $80 versus USD $80 + EUR $100 in the same period.
    let local = ledger_rows(&[
        (1001, "2026-01-15", "USD", "100.00"),
        (1002, "2026-01-20", "EUR", "80.00"),
    ]);
    let swapped = ledger_rows(&[
        (1001, "2026-01-15", "USD", "80.00"),
        (1002, "2026-01-20", "EUR", "100.00"),
    ]);
    let (_dir, m, env) = financial(&swapped);
    let raw = connector_db_path(&m, &m.connectors[0]).unwrap();
    fs::remove_file(&raw).unwrap();
    Connection::open(raw)
        .unwrap()
        .execute_batch(&local)
        .unwrap();
    let value = assert_counterexample(&m, &env, "orders_period_currency");
    let buckets = &check_json(&value, "orders_period_currency")["buckets"];
    assert_eq!(buckets["mismatched_bucket_count"], 2);
    assert_eq!(buckets["max_abs_delta"], "20.00");
}

#[test]
fn substituted_order_ids_never_reach_financially_verified() {
    // Test 3: {1001, 1002} versus {1001, 9999}: equal count, equal period and currency sums.
    let substituted = ledger_rows(&[
        (1001, "2026-01-15", "USD", "100.00"),
        (9999, "2026-02-10", "USD", "80.00"),
    ]);
    let (_dir, m, env) = financial(&substituted);
    let value = assert_counterexample(&m, &env, "orders_identity");
    assert_eq!(check_json(&value, "orders_period_currency")["status"], "ok");
    let identity = check_json(&value, "orders_identity");
    assert_eq!(identity["category"], "extraction_completeness");
    assert_eq!(
        identity["identities"],
        json!({"local_id_count": 2, "reference_id_count": 2,
               "local_only_count": 1, "reference_only_count": 1})
    );
    // Counts only: the receipt never carries an order ID.
    assert!(!value.to_string().contains("9999"), "{value}");
}

#[test]
fn missing_or_stale_reference_provenance_cannot_certify() {
    // Test 5: the full suite passes against an independent file, but its provenance is
    // missing (capped at coverage) or stale and malformed (failed closed).
    let (_dir, mut m, env) = financial(LEDGER);
    m.reconcile.reference_metadata = None;
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(receipt.status, "ok", "{}", json(&receipt));
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::CoverageVerified
    );
    assert_eq!(
        receipt.financial_certification_gaps,
        [
            "missing_reference_provenance",
            "missing_reference_digest_binding"
        ]
    );
    let strict = run_reconcile_strict(&m, &env, None, None).unwrap();
    assert_eq!(strict.status, "unverified");
    assert_eq!(strict.reason, Some("financial_verification_required"));

    let stale = [
        metadata(inline(Duration::days(2))),
        ReferenceMetadataSpec {
            max_age_seconds: Some(30),
            ..metadata(inline(Duration::seconds(120)))
        },
        metadata(ReferenceCollectedAt::Utc("last tuesday".into())),
        metadata(ReferenceCollectedAt::Utc(
            "2026-02-28T09:00:00+02:00".into(),
        )),
        metadata(inline(-Duration::hours(1))),
        metadata(ReferenceCollectedAt::Env("REF_COLLECTED_AT".into())),
    ];
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    for spec in stale {
        m.reconcile.reference_metadata = Some(spec.clone());
        let receipt = run_reconcile(&m, &env, Some(&ledger), None).unwrap();
        let value = json(&receipt);
        assert_eq!(receipt.status, "unverified", "{spec:?}: {value}");
        assert_eq!(receipt.reason, Some("stale_reference"));
        assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
        assert!(
            receipt
                .financial_certification_gaps
                .contains(&"stale_reference_provenance")
        );
        assert_eq!(
            check_json(&value, "orders_period_currency")["status"],
            "stale_reference"
        );
        assert_eq!(
            check_json(&value, "orders_identity")["status"],
            "stale_reference"
        );
        assert_eq!(
            value["reference_provenance"]["reference_id"],
            "fivetran-shopify-export"
        );
        assert_ne!(
            value["reference_provenance"]["freshness"]["status"],
            "fresh"
        );
        assert!(!value.to_string().contains("last tuesday"));
        let strict = run_reconcile_strict(&m, &env, None, None).unwrap();
        assert_eq!(strict.status, "unverified");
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
fn complete_attributed_fresh_proof_is_financially_verified() {
    // Test 6: independent buckets and identity against a fresh, attributed reference.
    let (_dir, mut m, env) = financial(LEDGER);
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "ok", "{value}");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::FinanciallyVerified
    );
    assert!(value.get("financial_certification_gaps").is_none());
    let provenance = &value["reference_provenance"];
    assert_eq!(provenance["reference_id"], "fivetran-shopify-export");
    assert_eq!(
        provenance["scope"],
        "shop example, orders through 2026-02-28"
    );
    assert_eq!(provenance["freshness"]["source"], "reference_metadata");
    assert_eq!(provenance["freshness"]["status"], "fresh");
    assert_eq!(provenance["freshness"]["max_age_seconds"], 86_400);
    let reference = PathBuf::from(&env["REF_DB"]);
    assert_eq!(provenance["reference_sha256"], sha256_of(&reference));
    let period = check_json(&value, "orders_period_currency");
    assert_eq!(period["category"], "independent_parity");
    assert_eq!(period["reference"], "duckdb");
    assert_eq!(period["buckets"]["local_bucket_count"], 2);
    assert_eq!(period["buckets"]["max_abs_delta"], "0.00");
    assert_eq!(
        check_json(&value, "orders_identity")["identities"]["local_only_count"],
        0
    );

    let ledger = SyncLedger::open(&m.state_root).unwrap();
    let strict = run_reconcile_strict(&m, &env, Some(&ledger), None).unwrap();
    assert_eq!(strict.status, "ok");
    assert_eq!(strict.reason, None);
    assert_eq!(
        ledger
            .get_connector_state("shop")
            .unwrap()
            .unwrap()
            .last_parity_status
            .as_deref(),
        Some("ok")
    );

    // The collection time may come from the environment instead of the manifest.
    m.reconcile.reference_metadata = Some(bound(
        &reference,
        ReferenceCollectedAt::Env("REF_COLLECTED_AT".into()),
    ));
    let mut with_time = env.clone();
    with_time.insert("REF_COLLECTED_AT".into(), rfc3339(Duration::seconds(5)));
    let strict = run_reconcile_strict(&m, &with_time, None, None).unwrap();
    assert_eq!(strict.status, "ok", "{}", json(&strict));
    assert_eq!(
        strict.verification_level,
        VerificationLevel::FinanciallyVerified
    );

    // The same proof through a caller-supplied reference runner.
    let runner = |sql: &str, _: &ReferenceEnv| {
        let reference = m.state_root.parent().unwrap().join("reference.duckdb");
        let db = Connection::open(reference).unwrap();
        let mut stmt = db.prepare(sql).unwrap();
        let columns = stmt.column_count();
        let rows = stmt
            .query_map([], |row| {
                (0..columns)
                    .map(|i| row.get::<_, duckdb::types::Value>(i))
                    .collect::<Result<Vec<_>, _>>()
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        Ok(rows)
    };
    let receipt = run_reconcile_strict(&m, &with_time, None, Some(&runner)).unwrap();
    assert_eq!(receipt.status, "ok", "{}", json(&receipt));
    assert_eq!(
        check_json(&json(&receipt), "orders_identity")["reference"],
        "runner"
    );
}

#[test]
fn local_only_certification_checks_stay_internally_consistent() {
    let (_dir, mut m, _) = financial(LEDGER);
    m.reconcile.reference_env.clear();
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "ok", "{value}");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::InternallyConsistent
    );
    assert_eq!(
        check_json(&value, "orders_period_currency")["category"],
        "internal_consistency"
    );
    assert_eq!(
        receipt.financial_certification_gaps,
        [
            "missing_period_currency_parity",
            "missing_identity_coverage_parity"
        ]
    );
}

#[test]
fn null_duplicate_or_empty_certification_rows_fail_closed() {
    let cases = [
        (
            "CREATE TABLE orders AS SELECT * FROM (VALUES
                (1001, DATE '2026-01-15', NULL, 100.00),
                (1002, DATE '2026-02-10', 'USD', 80.00)) t(id, booked_on, currency, amount)",
            "orders_period_currency",
            "error",
            Some("null_currency"),
        ),
        (
            "CREATE TABLE orders AS SELECT * FROM (VALUES
                (1001, DATE '2026-01-15', 'USD', 100.00),
                (1001, DATE '2026-02-10', 'USD', 80.00)) t(id, booked_on, currency, amount)",
            "orders_identity",
            "error",
            Some("duplicate_identity"),
        ),
        (
            "CREATE TABLE orders (id BIGINT, booked_on DATE, currency VARCHAR, amount DECIMAL(18,2))",
            "orders_identity",
            "unverified_empty",
            None,
        ),
    ];
    for (sql, name, status, reason) in cases {
        let (_dir, m, env) = financial(sql);
        let raw = connector_db_path(&m, &m.connectors[0]).unwrap();
        fs::remove_file(&raw).unwrap();
        Connection::open(raw).unwrap().execute_batch(sql).unwrap();
        let receipt = run_reconcile(&m, &env, None, None).unwrap();
        let value = json(&receipt);
        let check = check_json(&value, name);
        assert_eq!(check["status"], status, "{value}");
        assert_eq!(
            check.get("reason").and_then(Value::as_str),
            reason,
            "{value}"
        );
        assert_ne!(
            receipt.verification_level,
            VerificationLevel::FinanciallyVerified
        );
        assert_ne!(
            run_reconcile_strict(&m, &env, None, None).unwrap().status,
            "ok"
        );
    }
}

#[test]
fn manifest_parses_certification_kinds_and_reference_metadata() {
    let doc = |reconcile: Value| {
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
            "reconcile": reconcile
        });
        parse_manifest_bytes(&serde_json::to_vec(&doc).unwrap())
    };
    let checks = json!([
        {"name":"p","connector":"shop","kind":"period_currency_money_parity",
         "duckdb_sql":PERIOD_SQL,"reference_sql":PERIOD_SQL,"tolerance":0.01},
        {"name":"i","connector":"shop","kind":"identity_coverage_parity",
         "duckdb_sql":"SELECT id FROM orders","reference_sql":"SELECT id FROM orders"}
    ]);
    let meta = json!({"reference_id":"export-1","scope":"orders 2026",
                      "collected_at_env":"REF_COLLECTED_AT","max_age_seconds":3600});
    let m = doc(
        json!({"enabled":true,"reference_kind":"duckdb","reference_env":["REF_DB"],
                       "checks":checks,"reference_metadata":meta}),
    )
    .unwrap();
    assert_eq!(
        m.reconcile.checks[0].kind,
        ReconcileCheckKind::PeriodCurrencyMoneyParity
    );
    assert_eq!(
        m.reconcile.checks[1].kind,
        ReconcileCheckKind::IdentityCoverageParity
    );
    let spec = m.reconcile.reference_metadata.as_ref().unwrap();
    assert_eq!(
        spec.collected_at,
        ReferenceCollectedAt::Env("REF_COLLECTED_AT".into())
    );
    assert_eq!(spec.max_age_seconds, Some(3600));

    // An inline or environment digest binds the reference file; both are optional.
    assert_eq!(spec.reference_sha256, None);
    let digest = "0123456789abcdef".repeat(4);
    for (key, value, expected) in [
        (
            "reference_sha256",
            digest.as_str(),
            ReferenceDigest::Sha256(digest.clone()),
        ),
        (
            "reference_sha256_env",
            "REF_DB_SHA256",
            ReferenceDigest::Env("REF_DB_SHA256".into()),
        ),
    ] {
        let mut bound = meta.clone();
        bound[key] = json!(value);
        let m = doc(
            json!({"enabled":true,"reference_kind":"duckdb","reference_env":["REF_DB"],
                           "checks":checks,"reference_metadata":bound}),
        )
        .unwrap();
        let spec = m.reconcile.reference_metadata.unwrap();
        assert_eq!(spec.reference_sha256, Some(expected));
        // A digest binds a DuckDB reference file; any other reference kind refuses it.
        assert!(
            doc(json!({"enabled":true,"reference_kind":"bigquery",
                       "reference_env":["GOOGLE_APPLICATION_CREDENTIALS"],
                       "checks":checks,"reference_metadata":bound}))
            .is_err()
        );
    }

    // A legacy manifest parses unchanged and serializes without the new key.
    let legacy = doc(json!({"enabled":true,"reference_kind":"duckdb","checks":[]})).unwrap();
    assert!(legacy.reconcile.reference_metadata.is_none());
    assert!(
        serde_json::to_value(&legacy.reconcile)
            .unwrap()
            .get("reference_metadata")
            .is_none()
    );

    for bad in [
        json!({"reference_id":"x","scope":"y"}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "collected_at_env":"REF_AT"}),
        json!({"reference_id":"","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z"}),
        json!({"reference_id":"x","collected_at_utc":"2026-01-01T00:00:00Z"}),
        json!({"reference_id":"x","scope":"y","collected_at_env":"not valid"}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "max_age_seconds":0}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "max_age_seconds":604801}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "extra":true}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "reference_sha256":"A".repeat(64)}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "reference_sha256":"a".repeat(63)}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "reference_sha256":"g".repeat(64)}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "reference_sha256":7}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "reference_sha256":"a".repeat(64),"reference_sha256_env":"REF_SHA"}),
        json!({"reference_id":"x","scope":"y","collected_at_utc":"2026-01-01T00:00:00Z",
               "reference_sha256_env":"not valid"}),
        json!("export-1"),
    ] {
        assert!(
            doc(json!({"enabled":true,"reference_kind":"duckdb","checks":[],
                       "reference_metadata":bad}))
            .is_err(),
            "{bad}"
        );
    }
}

/// The DuckDB-reference checks of `value` show `stale_reference` with the digest reason.
fn assert_digest_refused(m: &StoreManifest, env: &ReferenceEnv) {
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    let receipt = run_reconcile(m, env, Some(&ledger), None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "unverified", "{value}");
    assert_eq!(receipt.reason, Some("stale_reference"));
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
    assert!(
        receipt
            .financial_certification_gaps
            .contains(&"reference_digest_mismatch"),
        "{value}"
    );
    for name in ["orders_period_currency", "orders_identity", "orders_money"] {
        let check = check_json(&value, name);
        assert_eq!(check["status"], "stale_reference", "{name}: {value}");
        assert_eq!(check["reason"], "reference_digest_mismatch", "{name}");
    }
    assert!(
        value["reference_provenance"]
            .get("reference_sha256")
            .is_none()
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
    let strict = run_reconcile_strict(m, env, None, None).unwrap();
    assert_eq!(strict.status, "unverified");
    assert_ne!(
        strict.verification_level,
        VerificationLevel::FinanciallyVerified
    );
}

#[test]
fn substituted_reference_file_with_fresh_collection_time_is_never_financially_verified() {
    // The manifest binds one reference export and a fresh collected_at_utc. Swapping in an
    // older (or any other) DuckDB file keeps the fresh time, but never the certification.
    let (_dir, m, env) = financial(LEDGER);
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::FinanciallyVerified,
        "{}",
        json(&receipt)
    );
    let path = PathBuf::from(&env["REF_DB"]);
    let bound_digest = sha256_of(&path);
    // Same query results, different file: only the digest binding can tell them apart.
    reference_db(
        &m,
        &format!("{LEDGER}; CREATE TABLE older_export_marker AS SELECT 1 AS x"),
    );
    assert_ne!(sha256_of(&path), bound_digest);
    let spec = m.reconcile.reference_metadata.as_ref().unwrap();
    assert!(matches!(spec.collected_at, ReferenceCollectedAt::Utc(_)));
    assert_digest_refused(&m, &env);

    // An older export with different money is refused the same way, before any grading.
    let older = ledger_rows(&[
        (1001, "2026-01-15", "USD", "90.00"),
        (1002, "2026-02-10", "USD", "80.00"),
    ]);
    reference_db(&m, &older);
    assert_digest_refused(&m, &env);
}

#[test]
fn missing_digest_binding_caps_a_full_fresh_proof_at_coverage_verified() {
    let (_dir, mut m, env) = financial(LEDGER);
    m.reconcile
        .reference_metadata
        .as_mut()
        .unwrap()
        .reference_sha256 = None;
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    let value = json(&receipt);
    assert_eq!(receipt.status, "ok", "{value}");
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::CoverageVerified
    );
    assert_eq!(
        receipt.financial_certification_gaps,
        ["missing_reference_digest_binding"]
    );
    assert!(
        value["reference_provenance"]
            .get("reference_sha256")
            .is_none()
    );
    let strict = run_reconcile_strict(&m, &env, None, None).unwrap();
    assert_eq!(strict.status, "unverified");
    assert_eq!(strict.reason, Some("financial_verification_required"));
}

#[test]
fn environment_digest_must_be_present_well_formed_and_equal() {
    let (_dir, mut m, env) = financial(LEDGER);
    let path = PathBuf::from(&env["REF_DB"]);
    let digest = sha256_of(&path);
    m.reconcile
        .reference_metadata
        .as_mut()
        .unwrap()
        .reference_sha256 = Some(ReferenceDigest::Env("REF_DB_SHA256".into()));
    let with = |value: &str| {
        let mut env = env.clone();
        env.insert("REF_DB_SHA256".into(), value.into());
        env
    };
    let receipt = run_reconcile_strict(&m, &with(&format!(" {digest}\n")), None, None).unwrap();
    assert_eq!(receipt.status, "ok", "{}", json(&receipt));
    assert_eq!(
        json(&receipt)["reference_provenance"]["reference_sha256"],
        digest
    );
    assert_digest_refused(&m, &env);
    for bad in [
        String::new(),
        "   ".into(),
        digest.to_uppercase(),
        digest[..63].into(),
        "0".repeat(64),
    ] {
        assert_digest_refused(&m, &with(&bad));
    }
}

#[test]
fn a_symlinked_or_wal_backed_reference_file_cannot_certify() {
    let (_dir, m, env) = financial(LEDGER);
    let path = PathBuf::from(&env["REF_DB"]);
    let wal = PathBuf::from(format!("{}.wal", path.display()));
    fs::write(&wal, b"pending").unwrap();
    let receipt = run_reconcile(&m, &env, None, None).unwrap();
    assert_ne!(receipt.status, "ok", "{}", json(&receipt));
    assert!(
        receipt
            .financial_certification_gaps
            .contains(&"reference_digest_mismatch")
    );
    fs::remove_file(&wal).unwrap();

    let link = path.with_file_name("reference-link.duckdb");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    let linked = ReferenceEnv::from([("REF_DB".into(), link.display().to_string())]);
    let receipt = run_reconcile(&m, &linked, None, None).unwrap();
    assert_ne!(receipt.status, "ok", "{}", json(&receipt));
    assert_ne!(
        receipt.verification_level,
        VerificationLevel::FinanciallyVerified
    );
    assert!(
        receipt
            .financial_certification_gaps
            .contains(&"reference_digest_mismatch")
    );
}

/// Reconcile strictly while `poison` replaces the reference pathname between pinning and
/// evaluation. With `restore`, the bound file is renamed back before the final source
/// check. Returns the receipt and the file the checks were allowed to open.
fn reconcile_with_swapped_reference(
    m: &StoreManifest,
    env: &ReferenceEnv,
    poison: &str,
    restore: bool,
) -> (ReconcileReceipt, Option<PathBuf>) {
    let path = PathBuf::from(&env["REF_DB"]);
    let aside = path.with_file_name("reference-aside.duckdb");
    let mut queried = None;
    let receipt = run_reconcile_probed(m, env, true, &mut |stage| match stage {
        ReconcileProbe::Evaluating { reference } => {
            queried = reference.map(Path::to_path_buf);
            fs::rename(&path, &aside).unwrap();
            Connection::open(&path)
                .unwrap()
                .execute_batch(&format!("{poison}; CHECKPOINT"))
                .unwrap();
        }
        ReconcileProbe::Evaluated if restore => {
            fs::remove_file(&path).unwrap();
            fs::rename(&aside, &path).unwrap();
        }
        ReconcileProbe::Evaluated => (),
    })
    .unwrap();
    (receipt, queried)
}

#[test]
fn a_reference_swapped_during_evaluation_is_never_queried() {
    let forged = ledger_rows(&[
        (1001, "2026-01-15", "USD", "80.00"),
        (1002, "2026-02-10", "USD", "100.00"),
    ]);
    // The bound reference agrees with the load. A poison file that disagrees sits at the
    // pathname for the whole evaluation and is gone before the final source check: the
    // checks read only the verified snapshot, so the proof stands.
    let (_dir, m, env) = financial(LEDGER);
    let path = PathBuf::from(&env["REF_DB"]);
    let digest = sha256_of(&path);
    let (receipt, queried) = reconcile_with_swapped_reference(&m, &env, &forged, true);
    assert_eq!(receipt.status, "ok", "{}", json(&receipt));
    assert_eq!(
        receipt.verification_level,
        VerificationLevel::FinanciallyVerified
    );
    assert_eq!(
        json(&receipt)["reference_provenance"]["reference_sha256"],
        digest
    );
    let snapshot = queried.expect("a bound reference is queried through its snapshot");
    assert_ne!(snapshot, path);
    assert!(!snapshot.exists(), "the private snapshot outlived the run");

    // The bound reference disagrees with the load. A forged file that agrees cannot
    // inject its rows into the proof, even though it is swapped back out in time.
    let (_dir, m, env) = financial(&forged);
    let (receipt, _) = reconcile_with_swapped_reference(&m, &env, LEDGER, true);
    let value = json(&receipt);
    assert_eq!(receipt.status, "mismatch", "{value}");
    assert_eq!(receipt.verification_level, VerificationLevel::Unverified);
    assert_eq!(
        check_json(&value, "orders_period_currency")["status"],
        "mismatch"
    );

    // A swap that is still in place when the checks finish refuses the digest binding.
    let (_dir, m, env) = financial(LEDGER);
    let (receipt, _) = reconcile_with_swapped_reference(&m, &env, LEDGER, false);
    let value = json(&receipt);
    assert_eq!(receipt.status, "unverified", "{value}");
    assert_eq!(receipt.reason, Some("stale_reference"));
    assert!(
        receipt
            .financial_certification_gaps
            .contains(&"reference_digest_mismatch")
    );
    assert!(
        value["reference_provenance"]
            .get("reference_sha256")
            .is_none()
    );
}

#[test]
fn a_reference_that_fails_its_digest_is_never_opened() {
    let (_dir, mut m, env) = financial(LEDGER);
    let path = PathBuf::from(&env["REF_DB"]);
    m.reconcile
        .reference_metadata
        .as_mut()
        .unwrap()
        .reference_sha256 = Some(ReferenceDigest::Sha256("0".repeat(64)));
    let mut evaluated = false;
    let receipt = run_reconcile_probed(&m, &env, false, &mut |stage| {
        if let ReconcileProbe::Evaluating { reference } = stage {
            assert_eq!(reference, None, "a refused reference must not be opened");
            evaluated = true;
        }
    })
    .unwrap();
    assert!(evaluated);
    let value = json(&receipt);
    assert_eq!(receipt.status, "unverified", "{value}");
    assert!(
        receipt
            .financial_certification_gaps
            .contains(&"reference_digest_mismatch")
    );
    for name in ["orders_period_currency", "orders_identity", "orders_money"] {
        assert_eq!(
            check_json(&value, name)["reason"],
            "reference_digest_mismatch"
        );
    }
    // Without a declared digest the named file is read directly, and never certifies.
    m.reconcile
        .reference_metadata
        .as_mut()
        .unwrap()
        .reference_sha256 = None;
    let mut queried = None;
    run_reconcile_probed(&m, &env, false, &mut |stage| {
        if let ReconcileProbe::Evaluating { reference } = stage {
            queried = reference.map(Path::to_path_buf);
        }
    })
    .unwrap();
    assert_eq!(queried, Some(path));
}
