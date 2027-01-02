//! Validated manifest data model (Python `archway_sync.manifest` dataclasses).
//!
//! Instances are only produced by [`crate::parse_manifest_bytes`] / [`crate::load_manifest`],
//! so every value here has already passed the fail-closed validators.

use std::path::PathBuf;

use crate::{ClickHouseConfig, ParquetLakeConfig, PublishWriteMode, SnowflakeConfig};
use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{Map, Value};

pub use archway_data_core::BackfillOrder;

/// `archway.sync-manifest/1`.
pub const MANIFEST_SCHEMA_V1: &str = "archway.sync-manifest/1";
/// `archway.sync-manifest/2`.
pub const MANIFEST_SCHEMA_V2: &str = "archway.sync-manifest/2";
/// Maximum root manifest size in bytes (256 KiB).
pub const MAX_MANIFEST_BYTES: usize = 262_144;

/// Connector schedule: exactly one of `interval_seconds` / `cron`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
pub struct ScheduleSpec {
    /// Fixed interval in `[60, 604800]` seconds.
    pub interval_seconds: Option<u32>,
    /// Normalized 5-field cron expression (evaluated in the store timezone).
    pub cron: Option<String>,
    /// Deterministic jitter bound in `[0, 300]` seconds.
    pub jitter_seconds: u32,
}

/// Historical backfill configuration.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BackfillSpec {
    /// Whether backfill is enabled (all other fields are defaults when false).
    pub enabled: bool,
    /// Inclusive first day.
    pub start_date: Option<NaiveDate>,
    /// Inclusive last day (`None` = rolling, anchored in the ledger).
    pub end_date: Option<NaiveDate>,
    /// Chunk width in `[1, 90]` days.
    pub chunk_days: u32,
    /// Chunk order.
    pub order: BackfillOrder,
    /// Pause between chunks in `[0, 60]` seconds.
    pub chunk_pause_seconds: f64,
    /// Optional per-tick chunk budget in `[1, 100]`.
    pub max_chunks_per_tick: Option<u32>,
}

impl Default for BackfillSpec {
    fn default() -> Self {
        BackfillSpec {
            enabled: false,
            start_date: None,
            end_date: None,
            chunk_days: 30,
            order: BackfillOrder::NewestFirst,
            chunk_pause_seconds: 0.0,
            max_chunks_per_tick: None,
        }
    }
}

/// dbt transform configuration for one connector.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TransformSpec {
    /// dbt package directory name inside `dbt_packages_repo`.
    pub dbt_package: String,
    /// Analytics DuckDB filename.
    pub analytics_database_filename: String,
    /// Optional dbt `--select`.
    pub dbt_select: Option<String>,
    /// dbt vars (opaque JSON object, key order preserved).
    pub dbt_vars: Map<String, Value>,
    /// Execute the cached `archway.compiled-dag/1` instead of invoking dbt on warm ticks.
    pub use_compiled_dag: bool,
    /// Attach alias of the raw database (default `raw_db`).
    pub raw_attach_alias: String,
}

/// Raw loads use DuckDB. Publishing may target any destination.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum DestinationSpec {
    /// Local DuckDB files under `work_root/<raw_subdir>` and `work_root/<analytics_subdir>`.
    #[serde(rename = "duckdb")]
    DuckDb {
        /// Raw database directory name.
        raw_subdir: String,
        /// Analytics database directory name.
        analytics_subdir: String,
    },
    /// ClickHouse HTTP API.
    ClickHouse(ClickHouseConfig),
    /// Snowflake SQL API.
    Snowflake(SnowflakeConfig),
    /// Local or object-store Parquet lake.
    #[serde(rename = "parquet_lake")]
    ParquetLake(ParquetLakeConfig),
    /// BigQuery publish target.
    #[serde(rename = "bigquery")]
    BigQuery {
        /// GCP project.
        project: String,
        /// Dataset location.
        location: String,
        /// Credential environment variable name.
        credential_env: String,
    },
    /// Postgres publish target.
    Postgres {
        /// DSN environment variable name.
        dsn_env: String,
        /// Schema prefix (SQL identifier).
        schema_prefix: String,
    },
    /// DuckLake publish target.
    #[serde(rename = "ducklake")]
    DuckLake {
        /// Catalog DSN environment variable name.
        catalog_dsn_env: String,
        /// Data path.
        data_path: String,
    },
    /// Iceberg publish target.
    Iceberg {
        /// Catalog URI (SSRF-validated).
        catalog_uri: String,
        /// Warehouse.
        warehouse: String,
        /// Credential environment variable name.
        credential_env: String,
    },
}

impl Default for DestinationSpec {
    fn default() -> Self {
        DestinationSpec::DuckDb {
            raw_subdir: "duckdb".into(),
            analytics_subdir: "analytics".into(),
        }
    }
}

impl DestinationSpec {
    /// The manifest `kind` spelling.
    pub fn kind(&self) -> &'static str {
        match self {
            DestinationSpec::DuckDb { .. } => "duckdb",
            DestinationSpec::ClickHouse(_) => "clickhouse",
            DestinationSpec::Snowflake(_) => "snowflake",
            DestinationSpec::ParquetLake(_) => "parquet_lake",
            DestinationSpec::BigQuery { .. } => "bigquery",
            DestinationSpec::Postgres { .. } => "postgres",
            DestinationSpec::DuckLake { .. } => "ducklake",
            DestinationSpec::Iceberg { .. } => "iceberg",
        }
    }

    /// Names needed by the transport, including non-secret usernames.
    pub fn env_names(&self) -> Vec<&str> {
        let mut names = self.secret_env_names();
        match self {
            Self::ClickHouse(c) => names.extend(c.username_env.as_deref()),
            Self::Snowflake(c) => names.push(&c.user_env),
            _ => {}
        }
        names
    }

    /// Credential-bearing environment variable names referenced by this destination.
    pub fn secret_env_names(&self) -> Vec<&str> {
        match self {
            DestinationSpec::DuckDb { .. } => vec![],
            DestinationSpec::ClickHouse(c) => vec![&c.password_env],
            DestinationSpec::Snowflake(c) => c
                .secret_env_names()
                .into_iter()
                .flatten()
                .map(String::as_str)
                .collect(),
            DestinationSpec::ParquetLake(c) => c.env_names().map(String::as_str).collect(),
            DestinationSpec::BigQuery { credential_env, .. }
            | DestinationSpec::Iceberg { credential_env, .. } => {
                vec![credential_env]
            }
            DestinationSpec::Postgres { dsn_env, .. } => vec![dsn_env],
            DestinationSpec::DuckLake {
                catalog_dsn_env, ..
            } => vec![catalog_dsn_env],
        }
    }
}

/// Store-wide view catalog mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum StoreViewsMode {
    /// Emit an attach/bootstrap SQL file plus a view catalog.
    #[default]
    BootstrapSql,
    /// Materialize a snapshot copy.
    SnapshotCopy,
}

/// Store-wide DuckDB view catalog configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StoreViewsSpec {
    /// Enabled flag.
    pub enabled: bool,
    /// Mode.
    pub mode: StoreViewsMode,
    /// Catalog DuckDB filename.
    pub catalog_filename: String,
    /// Attach SQL filename.
    pub attach_sql_filename: String,
    /// Snapshot DuckDB filename.
    pub snapshot_filename: String,
    /// Connector name → schema name (manifest order).
    pub schema_map: Vec<(String, String)>,
}

impl Default for StoreViewsSpec {
    fn default() -> Self {
        StoreViewsSpec {
            enabled: false,
            mode: StoreViewsMode::BootstrapSql,
            catalog_filename: "store_catalog.duckdb".into(),
            attach_sql_filename: "attach_store.sql".into(),
            snapshot_filename: "store_analytics.duckdb".into(),
            schema_map: Vec::new(),
        }
    }
}

/// Reconcile check kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileCheckKind {
    /// Row-count parity.
    RowCountParity,
    /// Exact-decimal money parity.
    MoneyParity,
    /// Result-set equality.
    SqlEquality,
    /// Exact-decimal money parity for every `(period_key, currency)` bucket.
    PeriodCurrencyMoneyParity,
    /// Exact symmetric equality of the entity ID sets.
    IdentityCoverageParity,
}

impl ReconcileCheckKind {
    /// Manifest spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            ReconcileCheckKind::RowCountParity => "row_count_parity",
            ReconcileCheckKind::MoneyParity => "money_parity",
            ReconcileCheckKind::SqlEquality => "sql_equality",
            ReconcileCheckKind::PeriodCurrencyMoneyParity => "period_currency_money_parity",
            ReconcileCheckKind::IdentityCoverageParity => "identity_coverage_parity",
        }
    }
}

/// One reconcile check.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ReconcileCheckSpec {
    /// Check name (`NAME_RE`).
    pub name: String,
    /// Connector the check belongs to.
    pub connector: String,
    /// Kind.
    pub kind: ReconcileCheckKind,
    /// DuckDB-side SQL.
    pub duckdb_sql: String,
    /// Reference-side SQL.
    pub reference_sql: Option<String>,
    /// Exact non-negative tolerance, from a JSON number's literal text or a decimal
    /// string. Serialized back as an exact JSON number.
    #[serde(serialize_with = "serialize_exact_decimal")]
    pub tolerance: Option<Decimal>,
    /// Read-only query to run instead of `duckdb_sql` only when the named raw table is
    /// genuinely absent. Errors from `duckdb_sql` never trigger it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_if_table_missing: Option<ReconcileTableFallback>,
}

/// Write an exact decimal as a JSON number without rounding through `f64`.
fn serialize_exact_decimal<S: serde::Serializer>(
    value: &Option<Decimal>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    use serde::Serialize as _;
    match value {
        None => serializer.serialize_none(),
        Some(d) => d
            .normalize()
            .to_string()
            .parse::<serde_json::Number>()
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer),
    }
}

/// Alternate local query for a raw database that predates `schema.table`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReconcileTableFallback {
    /// Schema of the table whose absence selects the fallback (safe identifier).
    pub schema: String,
    /// Table whose absence selects the fallback (safe identifier).
    pub table: String,
    /// DuckDB-side SQL run when the table is absent.
    pub duckdb_sql: String,
}

/// Reconciliation configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Default)]
pub struct ReconcileSpec {
    /// Enabled flag.
    pub enabled: bool,
    /// Optional schedule.
    pub schedule: Option<ScheduleSpec>,
    /// `bigquery` | `duckdb`.
    pub reference_kind: Option<String>,
    /// Credential env names for the reference engine.
    pub reference_env: Vec<String>,
    /// Checks (at most 128).
    pub checks: Vec<ReconcileCheckSpec>,
    /// Provenance of an independent reference: who produced it, what it covers and when.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_metadata: Option<ReferenceMetadataSpec>,
}

/// When the independent reference was collected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceCollectedAt {
    /// An RFC 3339 UTC time written in the manifest.
    Utc(String),
    /// Environment variable holding an RFC 3339 UTC time at reconcile time.
    Env(String),
}

/// Identity, scope and freshness window of an independent reconcile reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReferenceMetadataSpec {
    /// Stable label of the reference dataset (no secrets).
    pub reference_id: String,
    /// What the reference covers, for example a shop and date window.
    pub scope: String,
    /// Collection time, inline or from the environment.
    pub collected_at: ReferenceCollectedAt,
    /// Maximum age in seconds (`1..=604800`, default `86400`).
    pub max_age_seconds: Option<u64>,
    /// SHA-256 the independent reference DuckDB file must hash to. Without it, the
    /// reference proves at most `coverage_verified`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_sha256: Option<ReferenceDigest>,
}

/// Where the expected SHA-256 of the independent reference DuckDB file comes from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceDigest {
    /// 64 lowercase hex digits written in the manifest.
    Sha256(String),
    /// Environment variable holding 64 lowercase hex digits at reconcile time.
    Env(String),
}

/// `dlt_source` entrypoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "mode", rename_all = "lowercase")]
pub enum DltEntrypoint {
    /// `python -I -B -m <module>`.
    Module {
        /// Dotted ASCII module name.
        module: String,
    },
    /// `python -I -B <path>` (absolute `.py`, no traversal, no symlinks).
    Script {
        /// Absolute script path.
        path: PathBuf,
    },
}

/// `dlt_source.source` definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DltSourceSpec {
    /// Entrypoint.
    pub entrypoint: DltEntrypoint,
    /// argv template with allowlisted `{placeholder}` tokens.
    pub args_template: Vec<String>,
    /// Read-only probe argv (no placeholders).
    pub probe_args: Vec<String>,
    /// The source author asserts the probe is read-only.
    pub readonly_asserted: bool,
}

/// Python name alias.
pub type SourceSpec = DltSourceSpec;

/// Connector kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorKind {
    /// A packaged archway provider.
    #[default]
    ArchwayPackage,
    /// A generic external dlt module/script.
    DltSource,
    /// Native declarative REST connector.
    RestSource,
    /// Native SQL snapshot connector.
    SqlSource,
}

impl ConnectorKind {
    /// Whether this connector runs in-process without Python.
    pub fn is_native(self) -> bool {
        matches!(self, Self::RestSource | Self::SqlSource)
    }

    /// Manifest spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectorKind::ArchwayPackage => "archway_package",
            ConnectorKind::DltSource => "dlt_source",
            ConnectorKind::RestSource => "rest_source",
            ConnectorKind::SqlSource => "sql_source",
        }
    }
}

/// Pool overrides. The supervisor chooses defaults for omitted limits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct WorkerPoolSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_ttl_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_workers_per_venv: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_rss_mb: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_jobs_per_worker: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replenish_on_recycle: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prewarm_on_start: Option<bool>,
}

impl WorkerPoolSpec {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// How to handle a change from the last accepted connector schema.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaDriftPolicy {
    #[default]
    Evolve,
    Warn,
    Freeze,
}

impl SchemaDriftPolicy {
    fn is_evolve(&self) -> bool {
        *self == Self::Evolve
    }
}

/// One downstream publication after a successful load and transform.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PublishTargetSpec {
    pub name: String,
    pub destination: DestinationSpec,
    pub write_mode: PublishWriteMode,
    pub tables: Option<Vec<String>>,
    pub required: bool,
    pub live: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub apply_compat_views: bool,
}

fn no_interpreter(path: &std::path::Path) -> bool {
    path.as_os_str().is_empty()
}

/// One validated connector.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ConnectorSpec {
    /// Unique connector name.
    pub name: String,
    /// Python provider name or native connector label.
    pub provider: String,
    /// Enabled flag (default true).
    pub enabled: bool,
    /// Consumer (merchant/tenant) id.
    pub consumer_id: String,
    /// Provider account id.
    pub account_id: String,
    /// dlt pipeline name (canonical for packaged providers).
    pub pipeline_name: String,
    /// DuckDB schema name (SQL identifier).
    pub dataset_name: String,
    /// Raw DuckDB filename.
    pub database_filename: String,
    /// Python interpreter for this connector's worker. Empty for native sources.
    #[serde(skip_serializing_if = "no_interpreter")]
    pub venv_python: PathBuf,
    /// Required credential environment variable names (deduplicated, ordered).
    pub required_env: Vec<String>,
    /// Schedule.
    pub schedule: ScheduleSpec,
    #[serde(default, skip_serializing_if = "SchemaDriftPolicy::is_evolve")]
    pub schema_drift_policy: SchemaDriftPolicy,
    /// Backfill.
    pub backfill: BackfillSpec,
    /// Provider-normalized incremental settings (closed key set, defaults filled, ordered).
    pub incremental: Map<String, Value>,
    /// Optional transform.
    pub transform: Option<TransformSpec>,
    /// Extra raw CLI args (never `--config`).
    pub raw_cli_args: Vec<String>,
    /// Worker timeout in `[10, 7200]` seconds.
    pub timeout_seconds: u32,
    /// Connector kind.
    pub kind: ConnectorKind,
    /// `dlt_source` definition (only for `kind == DltSource`).
    pub source: Option<DltSourceSpec>,
    /// Native source spec, resolved relative to the manifest file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec_path: Option<PathBuf>,
    /// Post-sync destinations, in manifest order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub publish_targets: Vec<PublishTargetSpec>,
    /// Effective destination (connector override or manifest default).
    pub destination: DestinationSpec,
}

/// A fully validated store manifest.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StoreManifest {
    /// Schema id (`archway.sync-manifest/1` or `/2`).
    pub schema: String,
    /// Merchant id (`NAME_RE`).
    pub merchant_id: String,
    /// Store IANA timezone (default `UTC`).
    pub store_timezone: String,
    /// Resolved work root.
    pub work_root: PathBuf,
    /// Resolved state root (ledger lives here).
    pub state_root: PathBuf,
    /// Resolved receipt directory.
    pub receipt_dir: PathBuf,
    /// Resolved dbt packages repository.
    pub dbt_packages_repo: Option<PathBuf>,
    /// dbt interpreter.
    pub dbt_python: Option<PathBuf>,
    /// Default connector interpreter.
    pub default_venv_python: Option<PathBuf>,
    /// Max parallel connectors in `[1, 16]`, or `[1, 128]` with connector shards.
    pub max_parallel_connectors: u32,
    #[serde(default, skip_serializing_if = "WorkerPoolSpec::is_default")]
    pub worker_pool: WorkerPoolSpec,
    /// Env var holding the alert webhook URL.
    pub alert_webhook_url_env: Option<String>,
    /// Resolved directory of connector shard files, when configured in v2.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connectors_dir: Option<PathBuf>,
    /// Environment variable holding the optional PostgreSQL control-plane DSN.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledger_dsn_env: Option<String>,
    /// One to 64 inline connectors, or up to 1024 total with connector shards.
    pub connectors: Vec<ConnectorSpec>,
    /// Default destination.
    pub destination: DestinationSpec,
    /// Store views.
    pub store_views: StoreViewsSpec,
    /// Reconcile.
    pub reconcile: ReconcileSpec,
}

impl StoreManifest {
    /// Whether this is a v2 manifest.
    pub fn is_v2(&self) -> bool {
        self.schema == MANIFEST_SCHEMA_V2
    }

    /// Look up a connector by name.
    pub fn connector(&self, name: &str) -> Option<&ConnectorSpec> {
        self.connectors.iter().find(|c| c.name == name)
    }

    /// Enabled connectors in manifest order.
    pub fn enabled_connectors(&self) -> impl Iterator<Item = &ConnectorSpec> {
        self.connectors.iter().filter(|c| c.enabled)
    }

    /// Longest fixed interval, or zero when all enabled schedules use cron.
    pub fn max_enabled_interval_seconds(&self) -> u64 {
        self.enabled_connectors()
            .filter_map(|c| c.schedule.interval_seconds)
            .max()
            .unwrap_or_default()
            .into()
    }

    /// Keep a worker across the longest enabled interval plus five minutes of jitter.
    pub fn recommended_idle_ttl_seconds(&self) -> u64 {
        self.worker_pool
            .idle_ttl_seconds
            .unwrap_or_else(|| (self.max_enabled_interval_seconds() + 300).clamp(300, 7200))
    }

    /// Every environment variable name whose value must be treated as secret material
    /// (Python `collect_secret_values` name set, including `DOPPLER_TOKEN`).
    pub fn secret_env_names(&self) -> Vec<String> {
        self.secret_env_names_with(|connector| connector.required_env.clone())
    }

    /// Collect store credentials with a source-aware classification of connector settings.
    pub fn secret_env_names_with(
        &self,
        connector_secrets: impl Fn(&ConnectorSpec) -> Vec<String>,
    ) -> Vec<String> {
        let mut names = std::collections::BTreeSet::new();
        names.insert("DOPPLER_TOKEN".to_string());
        names.extend(self.ledger_dsn_env.iter().cloned());
        for c in &self.connectors {
            names.extend(connector_secrets(c));
            for target in &c.publish_targets {
                names.extend(
                    target
                        .destination
                        .secret_env_names()
                        .into_iter()
                        .map(str::to_string),
                );
            }
            names.extend(
                c.destination
                    .secret_env_names()
                    .into_iter()
                    .map(str::to_string),
            );
        }
        names.extend(self.reconcile.reference_env.iter().cloned());
        names.extend(
            self.destination
                .secret_env_names()
                .into_iter()
                .map(str::to_string),
        );
        if let Some(w) = &self.alert_webhook_url_env {
            names.insert(w.clone());
        }
        names.into_iter().collect()
    }
}
