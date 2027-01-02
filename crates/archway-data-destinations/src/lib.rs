//! Unified destination backends for `archway-data`.
//!
//! Every backend implements [`DestinationBackend`] and returns an
//! `archway.destination-publish/1` [`DestinationPublishReceipt`]:
//!
//! | kind       | backend                         | capability                         |
//! |------------|---------------------------------|------------------------------------|
//! | `duckdb`   | [`DuckDbDestination`]           | `ActiveLocal` (data already resident) |
//! | `iceberg`  | [`IcebergParquetDestination`]   | `ActiveLocal` (local catalog + warehouse) / `PreflightOnly` (remote catalog or object store) |
//! | `clickhouse`, `snowflake` | [ClickHouseDestination], [SnowflakeDestination] | `ActiveWithTransport` / `PreflightOnly` |
//! | `parquet_lake` | [ParquetLakeDestination] | `ActiveLocal` or remote via transport |
//! | `ducklake` | [`DuckLakeDestination`]         | `ActiveLocal` (SQLite) or `ActiveWithTransport` (Postgres) |
//! | `postgres` | [`PostgresDestination`]         | `ActiveWithTransport` / `PreflightOnly` |
//! | `bigquery` | [`BigQueryDestination`]         | `ActiveWithTransport` / `PreflightOnly` |
//!
//! [`DestinationRouter`] maps a manifest [`archway_data_manifest::DestinationSpec`] to its
//! backend with no silent fallbacks and scrubs every error of the destination's secrets.
//! Credentials are read only from an explicit scoped environment map, never the process
//! environment.
//!
//! Every publish carries a durable `publish_id` (generated UUIDv4 or a caller-supplied
//! idempotency key) and reads its source exclusively through one [`PinnedSource`]
//! snapshot captured under the source's shared operation lock.
#![forbid(unsafe_code)]

pub mod auto_publish;
mod avro;
pub mod bigquery;
pub mod clickhouse;
pub mod duckdb_native;
pub mod ducklake;
pub mod error;
pub mod export;
pub mod fingerprint;
pub mod iceberg;
pub mod parquet_lake;
pub mod postgres;
pub mod router;
pub mod snowflake;
pub mod util;
pub mod verification;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use archway_data_manifest::DestinationSpec;
use serde::{Deserialize, Serialize};

pub use auto_publish::{
    AutoPublishReport, PublishTarget, TargetPublishOutcome, publish_to_targets,
};
pub use bigquery::{
    BigQueryCopyJob, BigQueryDestination, BigQueryJobOutcome, BigQueryLoadJob, BigQueryTransport,
    BigQueryTransportError, InMemoryBigQueryTransport, WriteDisposition,
};
pub use clickhouse::{
    ClickHouseConfig, ClickHouseDestination, ClickHouseTransport, InMemoryClickHouseTransport,
};
pub use duckdb_native::DuckDbDestination;
pub use ducklake::{
    DUCKLAKE_CATALOG_FILENAME, DuckLakeCatalog, DuckLakeDataFile, DuckLakeDestination,
    DuckLakeFaultPoint, DuckLakeSnapshot,
};
pub use ducklake::{DuckLakeCatalogTransport, InMemoryDuckLakeCatalogTransport};
pub use error::{DestinationError, Result, TransportError, TransportErrorCode, TransportFailure};
pub use export::{SourceColumn, SourceTable, inspect_source, parquet_row_count, source_row_count};
pub use fingerprint::{FingerprintTable, request_fingerprint};
pub use iceberg::{
    IcebergDataFile, IcebergFaultPoint, IcebergField, IcebergNamespaceCommit, IcebergParityReport,
    IcebergParquetDestination, IcebergRows, IcebergTableSnapshot, NamespaceTableEntry,
    NamespaceTableStatus, read_iceberg_rows, read_iceberg_snapshot_at,
    read_iceberg_snapshot_metadata, read_namespace_commit, verify_iceberg_table_parity,
    verify_namespace_pointers,
};
pub use parquet_lake::{
    LocalParquetObjectTransport, ParquetCompression, ParquetLakeConfig, ParquetLakeDestination,
    ParquetObjectTransport,
};
pub use postgres::{
    InMemoryPostgresTransport, PostgresColumn, PostgresDestination, PostgresOp, PostgresStatement,
    PostgresTableNames, PostgresTransport, PostgresTransportError, RowBatch,
};
pub use router::{DestinationRouter, ExtendedDestinationSpec, RoutedDestination};
pub use snowflake::{
    InMemorySnowflakeTransport, SnowflakeConfig, SnowflakeDestination, SnowflakeTransport,
};
pub use util::{PinnedSource, StorageLocation, is_safe_identifier, is_valid_publish_id};
pub use verification::{PostPublishVerification, PublishProgress, verification_mode_for_kind};

pub(crate) type SharedTransport<T> = Arc<std::sync::Mutex<Box<T>>>;

pub(crate) fn share<T: ?Sized>(transport: Box<T>) -> SharedTransport<T> {
    Arc::new(std::sync::Mutex::new(transport))
}

/// Schema id of [`DestinationPublishReceipt`].
pub const DESTINATION_PUBLISH_SCHEMA: &str = "archway.destination-publish/1";

/// What a backend can do in this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DestinationCapability {
    /// Publishes to local storage with no network dependency.
    ActiveLocal,
    /// Publishes through a configured transport (network client).
    ActiveWithTransport,
    /// Only validates configuration; `publish` fails closed.
    PreflightOnly,
}

/// Every destination kind [`capabilities_for_kind`] describes.
pub const DESTINATION_KINDS: [&str; 8] = [
    "duckdb",
    "postgres",
    "bigquery",
    "snowflake",
    "clickhouse",
    "iceberg",
    "ducklake",
    "parquet_lake",
];

/// What a failed or repeated publish to one destination can leave visible, and how to
/// recover. The values restate the atomicity matrix in `docs/destinations.md`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DestinationCapabilities {
    /// The largest unit that becomes visible atomically.
    pub atomicity_scope: &'static str,
    /// The separately visible steps of one publish, in order. A failure can leave every
    /// step before it visible.
    pub visible_steps: Vec<&'static str>,
    /// What to do after a failed publish.
    pub recovery_mode: &'static str,
    /// Repeating a committed `publish_id` with the same input never duplicates rows.
    pub supports_idempotent_retry: bool,
    /// The publisher can apply compatibility views (`apply_compat_views`).
    pub supports_compat_views: bool,
}

impl DestinationCapabilities {
    fn matches(&self, other: &CapabilitiesWire) -> bool {
        self.atomicity_scope == other.atomicity_scope
            && self.visible_steps == other.visible_steps
            && self.recovery_mode == other.recovery_mode
            && self.supports_idempotent_retry == other.supports_idempotent_retry
            && self.supports_compat_views == other.supports_compat_views
    }
}

#[derive(Deserialize)]
struct CapabilitiesWire {
    atomicity_scope: String,
    visible_steps: Vec<String>,
    recovery_mode: String,
    supports_idempotent_retry: bool,
    supports_compat_views: bool,
}

/// Read back journaled capabilities. A value this version does not define is dropped
/// instead of failing the journaled receipt it belongs to.
fn known_capabilities<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<DestinationCapabilities>, D::Error> {
    let wire = Option::<CapabilitiesWire>::deserialize(deserializer)?;
    Ok(wire.and_then(|wire| {
        DESTINATION_KINDS
            .into_iter()
            .map(capabilities_for_kind)
            .chain([remote_iceberg_capabilities()])
            .find(|known| known.matches(&wire))
    }))
}

/// The atomicity and recovery contract of a destination kind. `parquet` is accepted for
/// `parquet_lake`. `iceberg` is the local filesystem catalog: the kind alone cannot name
/// a REST catalog, so use [`capabilities_for_spec`] when the spec is known. An unknown
/// kind promises nothing.
pub fn capabilities_for_kind(kind: &str) -> DestinationCapabilities {
    let (atomicity_scope, visible_steps, recovery_mode, retry, views): (_, &[_], _, _, _) =
        match kind {
            // The tables are already resident, so a publish moves no data.
            "duckdb" => (
                "resident_database_no_swap",
                &["resident_tables_reported"],
                "rerun_publish",
                true,
                false,
            ),
            "postgres" => (
                "single_transaction_tables_and_views",
                &["tables_views_and_journal_commit"],
                "rolled_back_retry_same_publish_id",
                true,
                true,
            ),
            "bigquery" => (
                "per_table_load_then_views",
                &["table_copy_per_table", "dataset_and_view_statements"],
                "retry_same_publish_id",
                true,
                true,
            ),
            "snowflake" => (
                "staged_copy_then_views",
                &[
                    "replacement_swap_per_table",
                    "append_and_journal_transaction",
                    "view_statements",
                ],
                "retry_same_publish_id",
                true,
                true,
            ),
            // A table can commit without its journal row, so a retry can repeat an insert.
            "clickhouse" => (
                "data_and_journal_separate_commits",
                &["table_exchange_or_insert", "journal_entry_per_table"],
                "inspect_destination_then_retry_same_publish_id",
                false,
                false,
            ),
            // The namespace commit is the commit point and each table's version hint moves
            // after it. Every publish adds a snapshot, also when it repeats a publish ID.
            "iceberg" => (
                "per_table_version_hint_and_namespace_commit",
                &[
                    "data_and_metadata_files",
                    "namespace_commit_pointer",
                    "version_hint_per_table",
                ],
                "next_publish_rolls_forward_version_hints",
                false,
                false,
            ),
            // Only the PostgreSQL catalog replays a publish ID. SQLite adds a snapshot.
            "ducklake" => (
                "single_catalog_transaction",
                &["immutable_data_files", "catalog_snapshot_transaction"],
                "retry_publish",
                false,
                false,
            ),
            "parquet" | "parquet_lake" => (
                "immutable_publish_manifest",
                &["parquet_parts", "publish_manifest"],
                "retry_same_publish_id_unreferenced_parts_may_remain",
                true,
                false,
            ),
            _ => ("unknown", &[], "inspect_destination", false, false),
        };
    DestinationCapabilities {
        atomicity_scope,
        visible_steps: visible_steps.to_vec(),
        recovery_mode,
        supports_idempotent_retry: retry,
        supports_compat_views: views,
    }
}

/// The contract of an Iceberg REST catalog publish. Each table commits on its own
/// through the catalog. The attempt is journaled before the commit, and a retry finds a
/// committed publish ID in the table's snapshot history instead of committing again.
pub fn remote_iceberg_capabilities() -> DestinationCapabilities {
    DestinationCapabilities {
        atomicity_scope: "per_table_rest_commit_with_journal",
        visible_steps: vec![
            "namespace_created_if_missing",
            "empty_table_created_if_missing",
            "parquet_and_manifest_upload_per_table",
            "durable_journal_entry_per_table",
            "rest_catalog_commit_per_table",
        ],
        recovery_mode: "journal_and_snapshot_history_reconciliation",
        supports_idempotent_retry: true,
        supports_compat_views: false,
    }
}

/// Whether an Iceberg `catalog_uri` names a remote REST catalog: an `http://` or
/// `https://` URI. The scheme matches in any ASCII case, because manifest validation
/// accepts `HTTPS://` and keeps the URI as written.
pub fn is_rest_catalog_uri(catalog_uri: &str) -> bool {
    ["http://", "https://"].iter().any(|scheme| {
        catalog_uri
            .get(..scheme.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(scheme))
    })
}

/// The atomicity and recovery contract of the destination `spec` names. An Iceberg spec
/// whose catalog [`is_rest_catalog_uri`] is a REST catalog. Every other spec reports
/// [`capabilities_for_kind`] of its kind.
pub fn capabilities_for_spec(spec: &DestinationSpec) -> DestinationCapabilities {
    match spec {
        DestinationSpec::Iceberg { catalog_uri, .. } if is_rest_catalog_uri(catalog_uri) => {
            remote_iceberg_capabilities()
        }
        spec => capabilities_for_kind(spec.kind()),
    }
}

pub use archway_data_manifest::PublishWriteMode as WriteMode;

/// Trusted, dialect-specific DDL compiled by the caller. The table journal and
/// the request fingerprint cover table data only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompatViewsPlan {
    pub view_schema: String,
    pub schema_statement: String,
    pub drop_statements: Vec<String>,
    pub create_statements: Vec<String>,
    pub view_count: usize,
}

impl CompatViewsPlan {
    fn statements(&self) -> impl Iterator<Item = &String> {
        std::iter::once(&self.schema_statement)
            .chain(&self.drop_statements)
            .chain(&self.create_statements)
    }
}

/// What to publish: tables from one connector's verified source DuckDB file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DestinationPublishRequest {
    /// Connector name (ASCII SQL identifier; Iceberg namespace / BigQuery dataset / Postgres schema suffix).
    pub connector_name: String,
    /// The connector's source DuckDB file (opened read-only).
    pub source_duckdb: PathBuf,
    /// Source schema (default `main`).
    pub source_schema: String,
    /// Tables to publish; `None` publishes every base table except `_dlt_*` and `_archway_*`.
    pub tables: Option<Vec<String>>,
    /// Replace or append.
    pub write_mode: WriteMode,
    /// Optional compatibility views to apply on publish and verified replay.
    pub compat_views: Option<CompatViewsPlan>,
    /// Durable publish / idempotency id (`[A-Za-z0-9_-]{1,64}`). [`Self::new`] generates a
    /// UUIDv4; retrying the *same* request (or one built with the same
    /// [`Self::with_publish_id`]) lets Postgres / BigQuery skip work already committed.
    pub publish_id: String,
    /// Test hook run after the source snapshot is pinned and before export.
    #[doc(hidden)]
    pub after_snapshot_hook: SnapshotHook,
}

/// Callback invoked with the *original* source path once the source is pinned.
#[derive(Clone, Default)]
pub struct SnapshotHook(pub Option<SnapshotHookFn>);

/// Shared callback type held by [`SnapshotHook`].
pub type SnapshotHookFn = Arc<dyn Fn(&Path) + Send + Sync>;

impl std::fmt::Debug for SnapshotHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.is_some() {
            "SnapshotHook(set)"
        } else {
            "SnapshotHook(none)"
        })
    }
}

impl PartialEq for SnapshotHook {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        }
    }
}

impl Eq for SnapshotHook {}

impl DestinationPublishRequest {
    /// Publish every table of `main` in `source_duckdb`, replacing destination contents,
    /// under a freshly generated UUIDv4 `publish_id`.
    pub fn new(connector_name: impl Into<String>, source_duckdb: impl Into<PathBuf>) -> Self {
        let connector_name = connector_name.into();
        DestinationPublishRequest {
            publish_id: util::derive_uuid(&connector_name),
            connector_name,
            source_duckdb: source_duckdb.into(),
            source_schema: "main".into(),
            tables: None,
            write_mode: WriteMode::Replace,
            compat_views: None,
            after_snapshot_hook: SnapshotHook::default(),
        }
    }

    /// Use a caller-supplied idempotency key as the publish id.
    #[must_use]
    pub fn with_publish_id(mut self, publish_id: impl Into<String>) -> Self {
        self.publish_id = publish_id.into();
        self
    }

    #[must_use]
    pub fn with_compat_views(mut self, plan: Option<CompatViewsPlan>) -> Self {
        self.compat_views = plan;
        self
    }

    fn compat_views_plan(&self) -> Option<&CompatViewsPlan> {
        self.compat_views
            .as_ref()
            .filter(|plan| plan.view_count > 0)
    }

    #[doc(hidden)]
    #[must_use]
    pub fn with_after_snapshot_hook(
        mut self,
        hook: impl Fn(&Path) + Send + Sync + 'static,
    ) -> Self {
        self.after_snapshot_hook = SnapshotHook(Some(Arc::new(hook)));
        self
    }

    /// Pin the source and run the test hook (if any).
    pub(crate) fn pin_source(&self) -> Result<PinnedSource> {
        let pinned = PinnedSource::capture(&self.source_duckdb)?;
        if let Some(hook) = &self.after_snapshot_hook.0 {
            hook(&self.source_duckdb);
        }
        Ok(pinned)
    }

    /// Restrict the publish to `tables`.
    #[must_use]
    pub fn with_tables<I: IntoIterator<Item = S>, S: Into<String>>(mut self, tables: I) -> Self {
        self.tables = Some(tables.into_iter().map(Into::into).collect());
        self
    }

    /// Set the write mode.
    #[must_use]
    pub fn with_write_mode(mut self, mode: WriteMode) -> Self {
        self.write_mode = mode;
        self
    }

    pub(crate) fn validate(&self) -> Result<()> {
        util::require_identifier("connector_name", &self.connector_name)?;
        util::require_identifier("source_schema", &self.source_schema)?;
        if !util::is_valid_publish_id(&self.publish_id) {
            return Err(DestinationError::InvalidConfig(
                "publish_id must match [A-Za-z0-9_-]{1,64}".into(),
            ));
        }
        Ok(())
    }
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

/// Flatten optional receipt fields so external backends can still construct a
/// receipt with `schema: DESTINATION_PUBLISH_SCHEMA.into()`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishReceiptHeader {
    schema: String,
    /// Views created by this invocation, excluding schema and DROP statements.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub compat_views_applied: usize,
    /// [`capabilities_for_spec`] of the receipt's destination. `None` on a receipt
    /// journaled before capabilities were recorded.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "known_capabilities"
    )]
    pub destination_capabilities: Option<DestinationCapabilities>,
    /// What this publish verifiably left visible. `None` on a receipt journaled before
    /// verification was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub post_publish_verification: Option<PostPublishVerification>,
}

impl From<&str> for PublishReceiptHeader {
    fn from(schema: &str) -> Self {
        Self {
            schema: schema.into(),
            compat_views_applied: 0,
            destination_capabilities: None,
            post_publish_verification: None,
        }
    }
}

impl PartialEq<&str> for PublishReceiptHeader {
    fn eq(&self, other: &&str) -> bool {
        self.schema == *other
    }
}

impl std::ops::Deref for PublishReceiptHeader {
    type Target = String;
    fn deref(&self) -> &String {
        &self.schema
    }
}

/// `archway.destination-publish/1` receipt. Contains names, counts, paths and checksums
/// only: never secrets or row data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DestinationPublishReceipt {
    /// Always [`DESTINATION_PUBLISH_SCHEMA`].
    #[serde(flatten)]
    pub schema: PublishReceiptHeader,
    /// Backend identifier from [`DestinationBackend::kind`].
    pub destination_kind: String,
    /// Connector name.
    pub connector_name: String,
    /// Destination snapshot / run id.
    pub snapshot_id: String,
    /// The publish / idempotency id this receipt belongs to.
    #[serde(default)]
    pub publish_id: String,
    /// True when the destination already committed the tables for this `publish_id`.
    /// A replay can still apply compatibility views.
    #[serde(default)]
    pub replayed: bool,
    /// Tables published, in publish order.
    pub tables_published: Vec<String>,
    /// Total rows exported.
    pub rows_exported: u64,
    /// Total bytes written: data files plus every metadata artifact the publish created
    /// (Iceberg: Parquet + Avro manifests + Avro manifest lists + table metadata JSON +
    /// namespace commit record; DuckLake: newly placed Parquet; Postgres: SQL payload;
    /// BigQuery: staged Parquet shipped by load jobs).
    pub bytes_written: u64,
    /// Destination manifest / catalog path, when one exists locally.
    pub manifest_path: Option<String>,
    /// Wall-clock duration in milliseconds.
    pub wall_ms: u64,
    /// SHA-256 checksums keyed by published artifact (relative path or table).
    pub checksums: BTreeMap<String, String>,
    /// Per-table outcome (`committed`, `already_committed`, ...).
    #[serde(default)]
    pub table_outcomes: BTreeMap<String, String>,
    /// Non-fatal issues after the commit point (e.g. best-effort staging cleanup failures).
    #[serde(default)]
    pub warnings: Vec<String>,
}

impl std::ops::Deref for DestinationPublishReceipt {
    type Target = PublishReceiptHeader;
    fn deref(&self) -> &Self::Target {
        &self.schema
    }
}

impl std::ops::DerefMut for DestinationPublishReceipt {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.schema
    }
}

impl DestinationPublishReceipt {
    pub(crate) fn scrub(&mut self, secrets: &[String]) {
        use archway_data_core::scrub_str;
        if secrets.is_empty() {
            return;
        }
        for field in [
            &mut self.connector_name,
            &mut self.publish_id,
            &mut self.snapshot_id,
        ]
        .into_iter()
        .chain(&mut self.tables_published)
        .chain(&mut self.manifest_path)
        .chain(&mut self.warnings)
        {
            *field = scrub_str(field, secrets);
        }
        if let Some(verification) = &mut self.schema.post_publish_verification {
            verification.scrub(secrets);
        }
        for map in [&mut self.checksums, &mut self.table_outcomes] {
            *map = std::mem::take(map)
                .into_iter()
                .map(|(key, value)| (scrub_str(&key, secrets), value))
                .collect();
        }
    }

    /// Record a verified outcome for every published table unless the backend already
    /// recorded its own verification.
    pub fn ensure_verification(&mut self) {
        if self.schema.post_publish_verification.is_none() {
            self.schema.post_publish_verification = Some(PostPublishVerification::verified(
                &self.destination_kind,
                &self.tables_published,
            ));
        }
    }

    /// Record [`capabilities_for_spec`] of the destination this receipt came from.
    pub fn with_capabilities_for_spec(mut self, spec: &DestinationSpec) -> Self {
        self.destination_capabilities = Some(capabilities_for_spec(spec));
        self
    }

    pub(crate) fn new(
        kind: &str,
        request: &DestinationPublishRequest,
        snapshot_id: String,
    ) -> Self {
        DestinationPublishReceipt {
            schema: PublishReceiptHeader {
                destination_capabilities: Some(capabilities_for_kind(kind)),
                ..DESTINATION_PUBLISH_SCHEMA.into()
            },
            destination_kind: kind.into(),
            connector_name: request.connector_name.clone(),
            snapshot_id,
            publish_id: request.publish_id.clone(),
            replayed: false,
            tables_published: Vec::new(),
            rows_exported: 0,
            bytes_written: 0,
            manifest_path: None,
            wall_ms: 0,
            checksums: BTreeMap::new(),
            table_outcomes: BTreeMap::new(),
            warnings: Vec::new(),
        }
    }
}

/// A publishable destination.
pub trait DestinationBackend {
    /// Manifest destination kind.
    fn kind(&self) -> &'static str;
    /// What this backend can do in this process.
    fn capability(&self) -> DestinationCapability;
    /// Validate configuration and credentials shape without moving data.
    fn preflight(&self) -> Result<()>;
    /// Publish the request's tables; fails closed on any error.
    fn publish(&mut self, request: &DestinationPublishRequest)
    -> Result<DestinationPublishReceipt>;
    /// What the last publish attempt verifiably left visible, also after it failed. `None`
    /// before the first attempt or when the backend does not track progress.
    fn post_publish_verification(&self) -> Option<PostPublishVerification> {
        None
    }
}

/// Finish one attempt: attach the verification to a successful receipt, or derive it from
/// `progress` after a failure. Returns the verification to keep for
/// [`DestinationBackend::post_publish_verification`].
pub(crate) fn settle_verification(
    kind: &str,
    progress: &PublishProgress,
    result: &mut Result<DestinationPublishReceipt>,
) -> PostPublishVerification {
    match result {
        Ok(receipt) => {
            receipt.ensure_verification();
            receipt
                .schema
                .post_publish_verification
                .clone()
                .unwrap_or_default()
        }
        Err(error) => PostPublishVerification::after_failure(kind, progress, error),
    }
}
