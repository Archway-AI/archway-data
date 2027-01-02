//! Post-publication verification evidence after success and partial failure, per adapter.
#![forbid(unsafe_code)]
mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use archway_data_destinations::clickhouse::{ClickHouseJournal, ClickHouseOp, ClickHouseSession};
use archway_data_destinations::parquet_lake::{ParquetCredentials, ParquetObjectTransport};
use archway_data_destinations::snowflake::{SnowflakeAuth, SnowflakeStatement};
use archway_data_destinations::verification::{
    MODE_CATALOG_TRANSACTION, MODE_LOAD_ROW_COUNT_AND_JOB_JOURNAL, MODE_MANIFEST_AND_PART_DIGEST,
    MODE_METADATA_AND_JOURNAL, MODE_NO_VISIBLE_CHANGE, MODE_PER_TABLE_JOURNAL,
    MODE_STAGED_JOURNAL_TRANSACTION, MODE_TRANSACTIONAL_READBACK, MODE_UNVERIFIED_PARTIAL,
};
use archway_data_destinations::{
    ClickHouseConfig, ClickHouseDestination, ClickHouseTransport, CompatViewsPlan,
    DestinationBackend, DestinationError, DestinationPublishReceipt, DestinationPublishRequest,
    DestinationRouter, DuckLakeDestination, DuckLakeFaultPoint, ExtendedDestinationSpec,
    IcebergFaultPoint, IcebergParquetDestination, InMemoryBigQueryTransport,
    InMemoryClickHouseTransport, InMemoryPostgresTransport, InMemorySnowflakeTransport,
    ParquetLakeConfig, ParquetLakeDestination, PostPublishVerification, PostgresDestination,
    PublishTarget, SnowflakeConfig, SnowflakeDestination, SnowflakeTransport, TransportError,
    TransportErrorCode, WriteMode, publish_to_targets,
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
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "the transaction rolled back table, view and journal changes together",
            "retry with the same publish_id and input",
        ])
    );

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
    assert!(v.visible_before_failure.is_empty());
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));
    assert!(v.manual_intervention_required);
    // A lost COMMIT acknowledgement never claims a rollback.
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "the commit outcome of line_items, orders is unknown; inspect the destination before any other publish",
            "the COMMIT acknowledgement was lost: the transaction applied every table, view and journal change or none of them",
            "look up this publish_id in _archway_publish_journal before retrying or rolling back; a retry with the same publish_id replays a committed publish",
        ])
    );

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
fn postgres_lost_commit_of_a_view_replay_keeps_committed_tables_visible_only() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let pg = InMemoryPostgresTransport::new();
    let mut dest = pg_dest(&pg);
    let req = DestinationPublishRequest::new("shop", &source).with_publish_id("pg-views");
    dest.publish(&req).unwrap();

    let plan = CompatViewsPlan {
        view_schema: "shop_fivetran".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS shop_fivetran".into(),
        drop_statements: vec!["DROP VIEW IF EXISTS shop_fivetran.orders".into()],
        create_statements: vec![
            "CREATE VIEW shop_fivetran.orders AS SELECT order_id FROM analytics_shop.orders".into(),
        ],
        view_count: 1,
    };
    pg.lose_next_commit_ack();
    let err = dest
        .publish(&req.clone().with_compat_views(Some(plan)))
        .unwrap_err();
    assert!(
        matches!(err, DestinationError::CommitUncertain { .. }),
        "{err}"
    );
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.visible_before_failure, strings(&["line_items", "orders"]));
    assert_eq!(v.uncommitted_or_pending, strings(&["compat_views"]));
    assert!(v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "tables line_items, orders are visible in the destination from this publish; do not assume the destination is unchanged",
            "the commit outcome of compat_views is unknown; inspect the destination before any other publish",
            "an earlier publish with this publish_id committed the tables; only the COMMIT acknowledgement of the compatibility view replay was lost, so the views may or may not be applied",
            "the journal records the committed tables, not the view replay: inspect the compatibility views in the destination, then re-run publish --live --apply-compat-views with the same publish_id",
        ])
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

// ---------------------------------------------------------------- auto-publish rejection

#[test]
fn a_rejected_target_name_never_inherits_the_previous_targets_evidence() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut router = bq_router(&s, &bq);
    let target = |name: &str| PublishTarget {
        name: name.into(),
        spec: ExtendedDestinationSpec::Manifest(bq_spec()),
        write_mode: WriteMode::Replace,
        tables: None,
        required: true,
    };
    bq.fail_on_copy(2, "backendError: internal");
    let report = publish_to_targets(
        "shop",
        &source,
        "run-1",
        &[target("warehouse"), target(" ")],
        &mut router,
    );
    let partial = report.results[0]
        .post_publish_verification
        .as_ref()
        .unwrap();
    assert_eq!(partial.visible_before_failure, strings(&["line_items"]));
    let rejected = report.results[1]
        .post_publish_verification
        .as_ref()
        .unwrap();
    assert_eq!(
        rejected,
        &PostPublishVerification {
            verification_mode: MODE_NO_VISIBLE_CHANGE.into(),
            verified_tables: Vec::new(),
            visible_before_failure: Vec::new(),
            uncommitted_or_pending: Vec::new(),
            manual_intervention_required: false,
            recovery_steps: strings(&["fix the destination configuration or request, then retry"]),
        }
    );
}

#[test]
fn a_duplicate_target_name_gets_clean_evidence_after_a_partial_failure() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let bq = InMemoryBigQueryTransport::new();
    let mut router = bq_router(&s, &bq);
    let target = |name: &str| PublishTarget {
        name: name.into(),
        spec: ExtendedDestinationSpec::Manifest(bq_spec()),
        write_mode: WriteMode::Replace,
        tables: None,
        required: true,
    };
    bq.fail_on_copy(2, "backendError: internal");
    let report = publish_to_targets(
        "shop",
        &source,
        "run-1",
        &[target("warehouse"), target("mirror"), target("mirror")],
        &mut router,
    );
    let partial = report.results[0]
        .post_publish_verification
        .as_ref()
        .unwrap();
    assert_eq!(partial.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(partial.visible_before_failure, strings(&["line_items"]));
    assert_eq!(partial.uncommitted_or_pending, strings(&["orders"]));
    // Every copy of a duplicated name is refused before routing, including the one that
    // directly follows the partial failure, so none can read the router's last evidence.
    for duplicate in &report.results[1..] {
        assert!(duplicate.error.is_some());
        assert_eq!(
            duplicate.post_publish_verification.as_ref().unwrap(),
            &PostPublishVerification {
                verification_mode: MODE_NO_VISIBLE_CHANGE.into(),
                verified_tables: Vec::new(),
                visible_before_failure: Vec::new(),
                uncommitted_or_pending: Vec::new(),
                manual_intervention_required: false,
                recovery_steps: strings(&[
                    "fix the destination configuration or request, then retry"
                ]),
            }
        );
    }
}

// ---------------------------------------------------------------- Snowflake stages

/// Applies the commit request (every SWAP lands), then loses the response.
struct SwappedThenFailed(InMemorySnowflakeTransport);

impl SnowflakeTransport for SwappedThenFailed {
    fn connect(&mut self, c: &SnowflakeConfig, a: SnowflakeAuth<'_>) -> Result<(), TransportError> {
        self.0.connect(c, a)
    }
    fn execute(&mut self, s: SnowflakeStatement<'_>) -> Result<Option<String>, TransportError> {
        if s.is_commit() {
            self.0.execute(s)?;
            return Err(TransportError::new(TransportErrorCode::TransportFailed));
        }
        self.0.execute(s)
    }
}

/// Fails every compatibility view statement.
struct FailingViews(InMemorySnowflakeTransport);

impl SnowflakeTransport for FailingViews {
    fn connect(&mut self, c: &SnowflakeConfig, a: SnowflakeAuth<'_>) -> Result<(), TransportError> {
        self.0.connect(c, a)
    }
    fn execute(&mut self, s: SnowflakeStatement<'_>) -> Result<Option<String>, TransportError> {
        if s.is_compat_view() {
            return Err(TransportError::new(TransportErrorCode::TransportFailed));
        }
        self.0.execute(s)
    }
}

#[test]
fn snowflake_failed_replace_commit_retains_every_stage_for_reconciliation() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let sf = InMemorySnowflakeTransport::new();
    let mut dest = SnowflakeDestination::new(
        snowflake_config(),
        &snowflake_env(),
        Some(Box::new(SwappedThenFailed(sf.clone()))),
    )
    .unwrap();
    let err = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    assert!(
        !matches!(err, DestinationError::CommitUncertain { .. }),
        "a plain transport failure: {err}"
    );
    assert_eq!(sf.tables().len(), 2, "the swaps landed");
    assert_eq!(
        sf.stages().len(),
        2,
        "no stage is dropped before reconciliation"
    );
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert!(v.visible_before_failure.is_empty());
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));
    assert!(v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "the commit outcome of line_items, orders is unknown; inspect the destination before any other publish",
            "replacement swaps commit independently: a swapped table holds the new data and its retained stage holds the previous data",
            "stages are retained for line_items, orders; keep them until those tables are reconciled, then retry with the same publish_id and input, or swap the retained stages back to restore the previous tables",
        ])
    );

    // A later publish gets stages of its own and never replaces the retained ones.
    let retained = sf.stages();
    let mut next = SnowflakeDestination::new(
        snowflake_config(),
        &snowflake_env(),
        Some(Box::new(sf.clone())),
    )
    .unwrap();
    next.publish(&DestinationPublishRequest::new("shop", &source).with_publish_id("sf-next"))
        .unwrap();
    assert_eq!(sf.stages(), retained, "retained stages keep their rows");
    let runs: std::collections::BTreeSet<String> = retained
        .keys()
        .map(|name| {
            let id = name.rsplit_once("._ARCHWAY_STAGE_").unwrap().1;
            assert!(
                id.bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
                "{id} is a valid unquoted Snowflake identifier"
            );
            id.split_once('_').unwrap().0.to_string()
        })
        .collect();
    assert_eq!(runs.len(), 1, "stages of one attempt share its run token");
}

/// Fails the `DROP TABLE` of the second stage and every compatibility view statement.
/// With `executed`, the drop runs before its acknowledgement is lost.
struct SecondStageDropAndViewsFail {
    inner: InMemorySnowflakeTransport,
    drops: usize,
    code: TransportErrorCode,
    executed: bool,
}

impl SnowflakeTransport for SecondStageDropAndViewsFail {
    fn connect(&mut self, c: &SnowflakeConfig, a: SnowflakeAuth<'_>) -> Result<(), TransportError> {
        self.inner.connect(c, a)
    }
    fn execute(&mut self, s: SnowflakeStatement<'_>) -> Result<Option<String>, TransportError> {
        if s.sql.starts_with("DROP TABLE") {
            self.drops += 1;
            if self.drops == 2 {
                if self.executed {
                    self.inner.execute(s)?;
                }
                return Err(TransportError::new(self.code));
            }
        }
        if s.is_compat_view() {
            return Err(TransportError::new(TransportErrorCode::TransportFailed));
        }
        self.inner.execute(s)
    }
}

fn publish_with_failing_second_drop(
    code: TransportErrorCode,
    executed: bool,
) -> (InMemorySnowflakeTransport, PostPublishVerification) {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let sf = InMemorySnowflakeTransport::new();
    let mut dest = SnowflakeDestination::new(
        snowflake_config(),
        &snowflake_env(),
        Some(Box::new(SecondStageDropAndViewsFail {
            inner: sf.clone(),
            drops: 0,
            code,
            executed,
        })),
    )
    .unwrap();
    let plan = CompatViewsPlan {
        view_schema: "SHOP_FIVETRAN".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS DATA.SHOP_FIVETRAN".into(),
        drop_statements: Vec::new(),
        create_statements: vec![
            "CREATE OR REPLACE VIEW DATA.SHOP_FIVETRAN.ORDERS AS SELECT * FROM DATA.STAGE.ORDERS"
                .into(),
        ],
        view_count: 1,
    };
    let req = DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan));
    dest.publish(&req).unwrap_err();
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.visible_before_failure, strings(&["line_items", "orders"]));
    assert!(v.uncommitted_or_pending.is_empty());
    (sf, v)
}

#[test]
fn snowflake_recovery_names_only_the_tables_whose_stage_was_retained() {
    // A permission rejection means the drop never ran: the orders stage is confirmed kept.
    let (sf, v) = publish_with_failing_second_drop(TransportErrorCode::PermissionDenied, false);
    assert_eq!(
        sf.stages().len(),
        1,
        "only the orders stage survived cleanup"
    );
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "tables line_items, orders are visible in the destination from this publish; do not assume the destination is unchanged",
            "compatibility view statements may be partially applied; a retry with the same publish_id reapplies every view",
            "replacement swaps commit independently: a swapped table holds the new data and its retained stage holds the previous data",
            "stages are retained for orders; keep them until those tables are reconciled, then retry with the same publish_id and input, or swap the retained stages back to restore the previous tables",
            "no stage is retained for line_items: those stages were dropped and their previous data is not retained",
        ])
    );
}

#[test]
fn snowflake_lost_stage_drop_acknowledgement_never_promises_previous_data() {
    // The orders stage drop runs on the server, then its acknowledgement is lost.
    let (sf, v) = publish_with_failing_second_drop(TransportErrorCode::CommitUncertain, true);
    assert!(sf.stages().is_empty(), "the server dropped both stages");
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "tables line_items, orders are visible in the destination from this publish; do not assume the destination is unchanged",
            "compatibility view statements may be partially applied; a retry with the same publish_id reapplies every view",
            "the tables committed and hold the new data; previous table data survives only where a replacement stage still exists",
            "DROP TABLE cleanup of the stages for orders had an uncertain outcome: Snowflake may have dropped them before the acknowledgement was lost; inspect Snowflake to verify whether those stage tables still exist before assuming their previous data is available for restoration, and drop any leftover stages after reconciling",
            "no stage is retained for line_items: those stages were dropped and their previous data is not retained",
            "retry with the same publish_id and input: the journal replays the committed tables and the views are reapplied",
        ])
    );
    assert!(
        !v.recovery_steps
            .iter()
            .any(|s| s.contains("stages are retained")
                || s.contains("swap the retained stages back")),
        "no step promises an uncertain stage still exists"
    );
}

#[test]
fn snowflake_view_failure_after_stage_cleanup_never_offers_dropped_stages() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let sf = InMemorySnowflakeTransport::new();
    let mut dest = SnowflakeDestination::new(
        snowflake_config(),
        &snowflake_env(),
        Some(Box::new(FailingViews(sf.clone()))),
    )
    .unwrap();
    let plan = CompatViewsPlan {
        view_schema: "SHOP_FIVETRAN".into(),
        schema_statement: "CREATE SCHEMA IF NOT EXISTS DATA.SHOP_FIVETRAN".into(),
        drop_statements: Vec::new(),
        create_statements: vec![
            "CREATE OR REPLACE VIEW DATA.SHOP_FIVETRAN.ORDERS AS SELECT * FROM DATA.STAGE.ORDERS"
                .into(),
        ],
        view_count: 1,
    };
    let req = DestinationPublishRequest::new("shop", &source).with_compat_views(Some(plan));
    dest.publish(&req).unwrap_err();
    assert_eq!(sf.tables().len(), 2);
    assert!(
        sf.stages().is_empty(),
        "stages were dropped after the commit"
    );
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.visible_before_failure, strings(&["line_items", "orders"]));
    assert!(v.uncommitted_or_pending.is_empty());
    assert!(!v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "tables line_items, orders are visible in the destination from this publish; do not assume the destination is unchanged",
            "compatibility view statements may be partially applied; a retry with the same publish_id reapplies every view",
            "the tables committed and their stages were dropped; the previous table data is not retained",
            "retry with the same publish_id and input: the journal replays the committed tables and the views are reapplied",
        ])
    );
}

// ---------------------------------------------------------------- commit boundaries

#[test]
fn ducklake_failure_after_catalog_commit_reports_the_snapshot_visible() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let spec = DestinationSpec::DuckLake {
        catalog_dsn_env: "LAKE_CATALOG".into(),
        data_path: s.root.join("lake").to_string_lossy().into_owned(),
    };
    let env = BTreeMap::from([("LAKE_CATALOG".to_string(), "sqlite:".to_string())]);
    let mut dest = DuckLakeDestination::from_spec(&spec, &env)
        .unwrap()
        .with_fault_point(DuckLakeFaultPoint::AfterCatalogCommit);
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    assert_eq!(
        dest.list_snapshots().unwrap().len(),
        1,
        "the snapshot committed"
    );
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.visible_before_failure, strings(&["line_items", "orders"]));
    assert!(v.uncommitted_or_pending.is_empty());
    assert!(v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "tables line_items, orders are visible in the destination from this publish; do not assume the destination is unchanged",
            "the catalog transaction committed the snapshot; a post-commit checkpoint, permission or directory sync step failed",
            "check the catalog files and storage before retrying; a retry to a SQLite catalog adds another snapshot, so never retry an append publish",
        ])
    );

    let mut clean = DuckLakeDestination::from_spec(&spec, &env).unwrap();
    let receipt = clean
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_verified(
        &receipt,
        MODE_CATALOG_TRANSACTION,
        &["line_items", "orders"],
    );
}

#[test]
fn iceberg_version_hint_is_visible_before_its_directory_sync() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let mut dest = IcebergParquetDestination::local(s.root.join("warehouse"))
        .unwrap()
        .with_fault_point(IcebergFaultPoint::BeforeFirstTableHintSync);
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    let v = verification(&dest);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert_eq!(v.visible_before_failure, strings(&["line_items"]));
    assert_eq!(v.uncommitted_or_pending, strings(&["orders"]));
    assert!(!v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "tables line_items are visible in the destination from this publish; do not assume the destination is unchanged",
            "the namespace commit in current.json is authoritative; version hints that lag it are rolled forward by the next publish or recover_namespace",
        ])
    );
}

// ---------------------------------------------------------------- Parquet Lake

#[derive(Default)]
struct Objects {
    stored: BTreeMap<String, Vec<u8>>,
    /// Fail the upload of the part for this table.
    fail_part: Option<&'static str>,
    /// Store the manifest, then lose the acknowledgement.
    lose_manifest_ack: bool,
}

#[derive(Clone, Default)]
struct MemoryObjects(Arc<Mutex<Objects>>);

impl ParquetObjectTransport for MemoryObjects {
    fn configure(
        &mut self,
        _: &ParquetLakeConfig,
        _: ParquetCredentials<'_>,
    ) -> Result<(), TransportError> {
        Ok(())
    }
    fn read_manifest(&mut self, uri: &str) -> Result<Option<Vec<u8>>, TransportError> {
        Ok(self.0.lock().unwrap().stored.get(uri).cloned())
    }
    fn create(&mut self, uri: &str, file: &Path, _: &str) -> Result<bool, TransportError> {
        let mut objects = self.0.lock().unwrap();
        if objects
            .fail_part
            .is_some_and(|table| uri.contains(&format!("/{table}/")))
        {
            return Err(TransportError::new(TransportErrorCode::ConnectionFailed));
        }
        if objects.stored.contains_key(uri) {
            return Ok(false);
        }
        objects
            .stored
            .insert(uri.to_string(), fs::read(file).unwrap());
        if uri.contains("/_archway_manifests/") && std::mem::take(&mut objects.lose_manifest_ack) {
            return Err(TransportError::new(TransportErrorCode::CommitUncertain));
        }
        Ok(true)
    }
    fn checksum(&mut self, uri: &str) -> Result<(String, u64), TransportError> {
        use sha2::{Digest, Sha256};
        let objects = self.0.lock().unwrap();
        let bytes = objects
            .stored
            .get(uri)
            .ok_or_else(|| TransportError::new(TransportErrorCode::TableNotFound))?;
        Ok((format!("{:x}", Sha256::digest(bytes)), bytes.len() as u64))
    }
}

fn parquet_lake(objects: &MemoryObjects) -> ParquetLakeDestination {
    let config: ParquetLakeConfig = serde_json::from_value(serde_json::json!({
        "base_uri": "s3://lake-bucket/prefix",
        "access_key_env": "LAKE_ACCESS", "secret_key_env": "LAKE_SECRET",
    }))
    .unwrap();
    let env = BTreeMap::from([
        ("LAKE_ACCESS".to_string(), "synthetic-access".to_string()),
        ("LAKE_SECRET".to_string(), "synthetic-secret".to_string()),
    ]);
    ParquetLakeDestination::new(config, &env, Some(Box::new(objects.clone()))).unwrap()
}

#[test]
fn parquet_lake_reports_each_manifest_outcome() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let objects = MemoryObjects::default();
    let mut lake = parquet_lake(&objects);
    let request = |id: &str| DestinationPublishRequest::new("shop", &source).with_publish_id(id);

    let ok = lake.publish(&request("pq-1")).unwrap();
    assert_verified(
        &ok,
        MODE_MANIFEST_AND_PART_DIGEST,
        &["line_items", "orders"],
    );
    assert!(verification(&lake).is_verified());

    // An interrupted part upload: the manifest was never written.
    objects.0.lock().unwrap().fail_part = Some("orders");
    lake.publish(&request("pq-2")).unwrap_err();
    objects.0.lock().unwrap().fail_part = None;
    let v = verification(&lake);
    assert_eq!(v.verification_mode, MODE_NO_VISIBLE_CHANGE);
    assert!(v.verified_tables.is_empty());
    assert!(v.visible_before_failure.is_empty());
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));
    assert!(!v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "the publish manifest was not written, so consumers keep the previous manifest",
            "retry with the same publish_id and input: matching unreferenced parts are reused",
        ])
    );

    // A lost manifest acknowledgement: the manifest may be visible.
    objects.0.lock().unwrap().lose_manifest_ack = true;
    let err = lake.publish(&request("pq-3")).unwrap_err();
    assert!(
        matches!(err, DestinationError::CommitUncertain { .. }),
        "{err}"
    );
    let v = verification(&lake);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert!(v.verified_tables.is_empty());
    assert!(v.visible_before_failure.is_empty());
    assert_eq!(v.uncommitted_or_pending, strings(&["line_items", "orders"]));
    assert!(v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "the commit outcome of line_items, orders is unknown; inspect the destination before any other publish",
            "the publish manifest acknowledgement was lost: the manifest may or may not be visible to consumers",
            "read this publish_id's manifest under _archway_manifests before retrying; a retry with the same publish_id replays a committed manifest and reuses matching parts",
        ])
    );
    let replay = lake.publish(&request("pq-3")).unwrap();
    assert!(replay.replayed);
    assert_verified(
        &replay,
        MODE_MANIFEST_AND_PART_DIGEST,
        &["line_items", "orders"],
    );

    // A replay whose committed part is corrupt: visible, and never safe to retry blindly.
    {
        let mut objects = objects.0.lock().unwrap();
        let part = objects
            .stored
            .keys()
            .find(|uri| uri.contains("/line_items/") && uri.contains("publish_id=pq-1/"))
            .cloned()
            .unwrap();
        objects.stored.insert(part, b"corrupt".to_vec());
    }
    let err = lake.publish(&request("pq-1")).unwrap_err();
    assert!(matches!(err, DestinationError::Parity(_)), "{err}");
    let v = verification(&lake);
    assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
    assert!(v.verified_tables.is_empty());
    assert_eq!(v.visible_before_failure, strings(&["line_items", "orders"]));
    assert!(v.uncommitted_or_pending.is_empty());
    assert!(v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        strings(&[
            "tables line_items, orders are visible in the destination from this publish; do not assume the destination is unchanged",
            "the publish manifest of this publish_id is visible, but a part it references failed verification",
            "do not retry with this publish_id: restore the referenced part or publish under a new publish_id",
        ])
    );
}
