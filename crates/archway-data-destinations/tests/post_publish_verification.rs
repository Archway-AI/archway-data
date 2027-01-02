//! Post-publication verification evidence after success and partial failure, per adapter.
#![forbid(unsafe_code)]
mod common;

use std::collections::BTreeMap;
use std::fs;

use archway_data_destinations::clickhouse::{ClickHouseJournal, ClickHouseOp, ClickHouseSession};
use archway_data_destinations::snowflake::{SnowflakeAuth, SnowflakeStatement};
use archway_data_destinations::verification::{
    MODE_LOAD_ROW_COUNT_AND_JOB_JOURNAL, MODE_METADATA_AND_JOURNAL, MODE_NO_VISIBLE_CHANGE,
    MODE_PER_TABLE_JOURNAL, MODE_STAGED_JOURNAL_TRANSACTION, MODE_TRANSACTIONAL_READBACK,
    MODE_UNVERIFIED_PARTIAL,
};
use archway_data_destinations::{
    ClickHouseConfig, ClickHouseDestination, ClickHouseTransport, DestinationBackend,
    DestinationError, DestinationPublishReceipt, DestinationPublishRequest, DestinationRouter,
    ExtendedDestinationSpec, IcebergFaultPoint, IcebergParquetDestination,
    InMemoryBigQueryTransport, InMemoryClickHouseTransport, InMemoryPostgresTransport,
    InMemorySnowflakeTransport, PostPublishVerification, PostgresDestination, PublishTarget,
    SnowflakeConfig, SnowflakeDestination, SnowflakeTransport, TransportError, TransportErrorCode,
    WriteMode, publish_to_targets,
};
use archway_data_manifest::DestinationSpec;
use common::{scratch, shop_db};

const BQ_ENV: &str = "VERIFY_BQ_CREDENTIALS";
const PG_ENV: &str = "VERIFY_PG_DSN";

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

fn verification(backend: &dyn DestinationBackend) -> PostPublishVerification {
    backend
        .post_publish_verification()
        .expect("the backend records a verification for every attempt")
}

fn assert_verified(receipt: &DestinationPublishReceipt, mode: &str, tables: &[&str]) {
    let v = receipt
        .post_publish_verification
        .as_ref()
        .expect("a successful receipt carries its verification");
    assert_eq!(v.verification_mode, mode);
    assert_eq!(v.verified_tables, strings(tables));
    assert!(v.is_verified(), "{v:?}");
    let json = serde_json::to_value(receipt).unwrap();
    assert_eq!(json["post_publish_verification"]["verification_mode"], mode);
}

// ---------------------------------------------------------------- BigQuery

fn bq_spec() -> DestinationSpec {
    DestinationSpec::BigQuery {
        project: "synthetic-proj".into(),
        location: "us-central1".into(),
        credential_env: BQ_ENV.into(),
    }
}

fn bq_env() -> BTreeMap<String, String> {
    // Assembled at runtime so no PEM header appears literally in the source.
    let dash = "-----";
    let key = format!(
        "{dash}BEGIN PRIVATE KEY{dash}\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCSyntheticFakeKeyLine7Qx2\n\
         SyntheticFakeKeyBodyLineTwoNotARealCredential0000000\n{dash}END PRIVATE KEY{dash}\n"
    );
    let credential = serde_json::json!({
        "type": "service_account",
        "project_id": "synthetic-proj",
        "client_email": "loader@synthetic-proj.iam.gserviceaccount.com",
        "private_key": key,
    });
    BTreeMap::from([(BQ_ENV.to_string(), credential.to_string())])
}

fn bq_router(s: &common::Scratch, bq: &InMemoryBigQueryTransport) -> DestinationRouter {
    let staging = s.root.join("staging");
    fs::create_dir_all(&staging).unwrap();
    DestinationRouter::new(bq_env())
        .with_bigquery_transport(Box::new(bq.clone()))
        .with_bigquery_staging_root(&staging)
}

#[test]
fn bigquery_mid_copy_failure_names_the_visible_table_and_the_pending_one() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_router(&s, &bq).route(&bq_spec()).unwrap();
    let first = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_verified(
        &first,
        MODE_LOAD_ROW_COUNT_AND_JOB_JOURNAL,
        &["line_items", "orders"],
    );

    let req = DestinationPublishRequest::new("shop", &source).with_write_mode(WriteMode::Append);
    bq.fail_on_copy(2, "backendError: internal");
    dest.publish(&req).unwrap_err();
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.visible_before_failure, strings(&["line_items"]));
    assert_eq!(v.uncommitted_or_pending, strings(&["orders"]));
    assert!(
        !v.manual_intervention_required,
        "job history makes the retry safe"
    );
    assert!(
        v.recovery_steps
            .iter()
            .any(|s| s.contains("line_items") && s.contains("visible"))
    );
    assert!(
        v.recovery_steps
            .iter()
            .any(|s| s.contains("same publish_id"))
    );

    bq.clear_failure();
    let retry = dest.publish(&req).unwrap();
    assert_verified(
        &retry,
        MODE_LOAD_ROW_COUNT_AND_JOB_JOURNAL,
        &["line_items", "orders"],
    );
    assert!(verification(&dest).is_verified());
}

#[test]
fn bigquery_lost_copy_ack_without_a_job_record_is_uncertain_and_manual() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut dest = bq_router(&s, &bq).route(&bq_spec()).unwrap();
    bq.lose_copy_ack_with_fingerprint(2, "a-different-fingerprint");
    let err = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    assert!(
        matches!(err, DestinationError::CommitUncertain { .. }),
        "{err}"
    );
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.visible_before_failure, strings(&["line_items"]));
    assert_eq!(v.uncommitted_or_pending, strings(&["orders"]));
    assert!(v.manual_intervention_required);
    assert!(
        v.recovery_steps
            .iter()
            .any(|s| s.contains("orders") && s.contains("unknown"))
    );
}

#[test]
fn auto_publish_reports_the_failed_targets_partial_visibility() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut router = bq_router(&s, &bq);
    let targets = [PublishTarget {
        name: "warehouse".into(),
        spec: ExtendedDestinationSpec::Manifest(bq_spec()),
        write_mode: WriteMode::Replace,
        tables: None,
        required: true,
    }];
    bq.fail_on_copy(2, "backendError: internal");
    let report = publish_to_targets("shop", &source, "run-1", &targets, &mut router);
    let outcome = &report.results[0];
    assert!(!outcome.ok);
    let v = outcome
        .post_publish_verification
        .as_ref()
        .expect("a failed target reports its verification");
    assert_eq!(v.visible_before_failure, strings(&["line_items"]));
    assert_eq!(v.uncommitted_or_pending, strings(&["orders"]));
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(
        json["results"][0]["post_publish_verification"]["visible_before_failure"],
        serde_json::json!(["line_items"])
    );

    // A router hands its BigQuery transport to one route, so the retry uses a new router.
    bq.clear_failure();
    let mut router = bq_router(&s, &bq);
    let report = publish_to_targets("shop", &source, "run-1", &targets, &mut router);
    let outcome = &report.results[0];
    assert!(outcome.ok);
    assert!(outcome.post_publish_verification.is_none());
    assert_verified(
        outcome.receipt.as_ref().unwrap(),
        MODE_LOAD_ROW_COUNT_AND_JOB_JOURNAL,
        &["line_items", "orders"],
    );
}

// ---------------------------------------------------------------- Snowflake

fn snowflake_config() -> SnowflakeConfig {
    serde_json::from_value(serde_json::json!({
        "account":"org-account","warehouse":"WH","database":"DATA","schema":"STAGE",
        "user_env":"SF_USER","oauth_token_env":"SF_BEARER"
    }))
    .unwrap()
}

fn snowflake_env() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("SF_USER".into(), "publisher".into()),
        ("SF_BEARER".into(), "synthetic".into()),
    ])
}

/// Fails the multi-statement commit request (SWAPs, then the journal transaction).
struct FailingCommit(InMemorySnowflakeTransport);

impl SnowflakeTransport for FailingCommit {
    fn connect(&mut self, c: &SnowflakeConfig, a: SnowflakeAuth<'_>) -> Result<(), TransportError> {
        self.0.connect(c, a)
    }
    fn execute(&mut self, s: SnowflakeStatement<'_>) -> Result<Option<String>, TransportError> {
        if s.is_commit() {
            return Err(TransportError::new(TransportErrorCode::TransportFailed));
        }
        self.0.execute(s)
    }
}

#[test]
fn snowflake_failed_replace_commit_marks_every_swapped_table_uncertain() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let sf = InMemorySnowflakeTransport::new();
    let mut dest = SnowflakeDestination::new(
        snowflake_config(),
        &snowflake_env(),
        Some(Box::new(FailingCommit(sf.clone()))),
    )
    .unwrap();
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert!(v.visible_before_failure.is_empty());
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));
    assert!(v.manual_intervention_required);
    assert!(v.recovery_steps.iter().any(|s| s.contains("swap")));

    // A failed stage load leaves nothing visible and needs no inspection.
    let mut ok = SnowflakeDestination::new(
        snowflake_config(),
        &snowflake_env(),
        Some(Box::new(sf.clone())),
    )
    .unwrap();
    sf.fail_next_insert(TransportErrorCode::ConnectionFailed);
    ok.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    let v = verification(&ok);
    assert_eq!(v.verification_mode, MODE_NO_VISIBLE_CHANGE);
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));
    assert!(!v.manual_intervention_required);

    let receipt = ok
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_verified(
        &receipt,
        MODE_STAGED_JOURNAL_TRANSACTION,
        &["line_items", "orders"],
    );
}

// ---------------------------------------------------------------- ClickHouse

fn clickhouse_config() -> ClickHouseConfig {
    serde_json::from_value(serde_json::json!({
        "database":"sales", "password_env":"CH_PASS", "endpoint_url":"https://warehouse.invalid"
    }))
    .unwrap()
}

/// Loses the journal write of one table after its data exchange committed.
struct LostJournal {
    inner: InMemoryClickHouseTransport,
    table: &'static str,
}

impl ClickHouseTransport for LostJournal {
    fn execute(
        &mut self,
        session: &ClickHouseSession<'_>,
        op: ClickHouseOp<'_>,
    ) -> Result<ClickHouseJournal, TransportError> {
        if matches!(op, ClickHouseOp::Record { table, .. } if table == self.table) {
            return Err(TransportError::new(TransportErrorCode::CommitUncertain));
        }
        self.inner.execute(session, op)
    }
}

#[test]
fn clickhouse_exchange_without_journal_is_visible_uncertain_and_manual() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let ch = InMemoryClickHouseTransport::new();
    let env = BTreeMap::from([("CH_PASS".to_string(), "synthetic".to_string())]);
    let mut dest = ClickHouseDestination::new(
        clickhouse_config(),
        &env,
        Some(Box::new(LostJournal {
            inner: ch.clone(),
            table: "orders",
        })),
    )
    .unwrap();
    let err = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    assert!(
        matches!(err, DestinationError::CommitUncertain { .. }),
        "{err}"
    );
    assert_eq!(
        ch.row_count("sales", "orders"),
        Some(4),
        "the exchange landed"
    );
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.visible_before_failure, strings(&["line_items"]));
    assert_eq!(v.uncommitted_or_pending, strings(&["orders"]));
    assert!(v.manual_intervention_required);
    assert!(
        v.recovery_steps
            .iter()
            .any(|s| s.contains("_archway_publish_journal"))
    );

    let mut clean =
        ClickHouseDestination::new(clickhouse_config(), &env, Some(Box::new(ch))).unwrap();
    let receipt = clean
        .publish(&DestinationPublishRequest::new("shop", &source).with_publish_id("fresh-1"))
        .unwrap();
    assert_verified(&receipt, MODE_PER_TABLE_JOURNAL, &["line_items", "orders"]);
}

// ---------------------------------------------------------------- Iceberg

#[test]
fn iceberg_interruptions_report_what_standard_readers_can_see() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let warehouse = s.root.join("warehouse");

    let mut before = IcebergParquetDestination::local(&warehouse)
        .unwrap()
        .with_fault_point(IcebergFaultPoint::BeforeNamespaceCommit);
    before
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    let v = verification(&before);
    assert_eq!(v.verification_mode, MODE_NO_VISIBLE_CHANGE);
    assert!(v.visible_before_failure.is_empty());
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));
    assert!(!v.manual_intervention_required);
    assert!(v.recovery_steps.iter().any(|s| s.contains("orphans")));

    let mut after_first = IcebergParquetDestination::local(&warehouse)
        .unwrap()
        .with_fault_point(IcebergFaultPoint::AfterFirstTableHint);
    after_first
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    let v = verification(&after_first);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.visible_before_failure, strings(&["line_items"]));
    assert_eq!(v.uncommitted_or_pending, strings(&["orders"]));
    assert!(!v.manual_intervention_required);
    assert!(v.recovery_steps.iter().any(|s| s.contains("current.json")));

    let mut after_commit = IcebergParquetDestination::local(&warehouse)
        .unwrap()
        .with_fault_point(IcebergFaultPoint::AfterNamespaceCommit);
    after_commit
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    let v = verification(&after_commit);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert!(v.visible_before_failure.is_empty());
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));

    let mut clean = IcebergParquetDestination::local(&warehouse).unwrap();
    let receipt = clean
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_verified(
        &receipt,
        MODE_METADATA_AND_JOURNAL,
        &["line_items", "orders"],
    );
    // The receipt written next to the namespace commit carries the same evidence.
    let on_disk: serde_json::Value =
        serde_json::from_slice(&fs::read(receipt.manifest_path.as_ref().unwrap()).unwrap())
            .unwrap();
    assert_eq!(
        on_disk["post_publish_verification"]["verification_mode"],
        MODE_METADATA_AND_JOURNAL
    );
}

// ---------------------------------------------------------------- PostgreSQL

fn pg_dest(pg: &InMemoryPostgresTransport) -> PostgresDestination {
    PostgresDestination::from_spec(
        &DestinationSpec::Postgres {
            dsn_env: PG_ENV.into(),
            schema_prefix: "analytics".into(),
        },
        &BTreeMap::from([(
            PG_ENV.to_string(),
            "postgres://loader:Synthetic-Pg-Pw-9f3k@db.internal:5432/warehouse?sslmode=require"
                .to_string(),
        )]),
        Some(Box::new(pg.clone())),
    )
    .unwrap()
}

#[test]
fn postgres_rollback_leaves_nothing_visible_and_a_lost_commit_ack_is_manual() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = pg_dest(&pg);

    pg.fail_on_insert(2, "ERROR: synthetic failure");
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_NO_VISIBLE_CHANGE);
    assert!(v.visible_before_failure.is_empty());
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));
    assert!(!v.manual_intervention_required);
    assert!(v.recovery_steps.iter().any(|s| s.contains("rolled back")));

    pg.lose_next_commit_ack();
    let err = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_publish_id("pg-2"))
        .unwrap_err();
    assert!(
        matches!(err, DestinationError::CommitUncertain { .. }),
        "{err}"
    );
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));
    assert!(v.manual_intervention_required);

    let replay = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_publish_id("pg-2"))
        .unwrap();
    assert!(replay.replayed);
    assert_verified(
        &replay,
        MODE_TRANSACTIONAL_READBACK,
        &["line_items", "orders"],
    );
}

#[test]
fn receipts_journaled_before_verification_still_deserialize() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let mut dest = IcebergParquetDestination::local(s.root.join("warehouse")).unwrap();
    let receipt = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    let mut json = serde_json::to_value(&receipt).unwrap();
    json.as_object_mut()
        .unwrap()
        .remove("post_publish_verification");
    let old: DestinationPublishReceipt = serde_json::from_value(json).unwrap();
    assert!(old.post_publish_verification.is_none());
    let round: DestinationPublishReceipt =
        serde_json::from_value(serde_json::to_value(&receipt).unwrap()).unwrap();
    assert_eq!(round, receipt);
}
