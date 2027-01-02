//! Fail-closed `archway.sync-manifest/1` and `/2` parser and validator.
//!
//! Byte-for-byte behavioural parity with Python `archway_sync.manifest.load_manifest` and
//! the 14 provider adapters in `archway_sync/providers/`:
//!
//! * `O_NOFOLLOW` regular files, up to 256 KiB each, strict UTF-8 without BOM.
//! * Duplicate JSON keys at any depth and `NaN` / `Infinity` are refused.
//! * Closed key sets for every object; per-provider closed incremental key sets.
//! * SSRF-guarded service URLs ([`validate_service_url`]), forbidden env names,
//!   canonical connector scopes ([`canonical_connector_scope`]) and safe `dlt_source`
//!   argv templates.
//!
//! Downstream lanes use [`load_manifest`] to obtain a [`StoreManifest`], then
//! [`build_cli_args`] / [`build_runtime_config`] / [`connector_db_path`] to drive workers.
#![forbid(unsafe_code)]

mod destinations;
mod model;
mod providers;
mod shards;
mod url_guard;
mod util;

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use rust_decimal::Decimal;
use serde_json::{Value, json};

pub use archway_data_core::json_strict::{
    StrictJsonError, parse_strict_json, parse_strict_json_exact,
};
pub use destinations::*;
pub use model::*;
pub use providers::{
    ALL_PROVIDERS, CORE_PROVIDERS, DLT_SOURCE_LATE_PLACEHOLDERS, InvocationMode, InvocationParams,
    Provider, build_cli_args, canonical_connector_scope, render_dlt_args,
};
pub use shards::inspect_connector_shards;
pub use url_guard::{
    SplitUrl, UrlParseError, inet_aton_accepts, urlsplit, validate_service_url,
    validate_webhook_url,
};

use util::{
    DBT_PKG_RE, DBT_SELECT_RE, NAME_RE, Obj, RESERVED_DB_STEMS, SQL_IDENT_RE, as_int, as_number,
    bool_field, closed_object, err, has_control_chars, is_ascii_identifier, opt_str, py_repr,
    py_repr_value, reject_unknown_keys, req_str, validate_db_filename, validate_env_var_name,
    validate_executable_path, validate_iso_date, validate_local_dir_path,
};

/// Manifest validation / invocation errors. Messages never contain secret values.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ManifestError {
    /// Schema, path or security validation failed (Python `ManifestError`).
    #[error("{0}")]
    Invalid(String),
    /// A declared destination is not yet enabled (Python `DestinationNotEnabledError`).
    #[error("destination_not_yet_enabled: {kind}")]
    DestinationNotEnabled {
        /// Destination kind.
        kind: String,
    },
    /// Provider invocation parameters were invalid (Python `ValueError` from adapters).
    #[error("{0}")]
    Invocation(String),
}

impl ManifestError {
    /// Stable diagnostic code for receipts.
    pub fn diagnostic_code(&self) -> &'static str {
        match self {
            ManifestError::Invalid(_) => "manifest_invalid",
            ManifestError::DestinationNotEnabled { .. } => "destination_not_yet_enabled",
            ManifestError::Invocation(_) => "invocation_invalid",
        }
    }
}

const TOP_LEVEL_KEYS: &[&str] = &[
    "schema",
    "merchant_id",
    "store_timezone",
    "work_root",
    "state_root",
    "receipt_dir",
    "dbt_packages_repo",
    "dbt_python",
    "default_venv_python",
    "max_parallel_connectors",
    "worker_pool",
    "alert_webhook_url_env",
    "connectors",
];
const TOP_LEVEL_KEYS_V2_EXTRA: &[&str] = &[
    "destination",
    "store_views",
    "reconcile",
    "connectors_dir",
    "ledger_dsn_env",
];
const CONNECTOR_KEYS: &[&str] = &[
    "name",
    "provider",
    "enabled",
    "consumer_id",
    "account_id",
    "pipeline_name",
    "dataset_name",
    "database_filename",
    "venv_python",
    "required_env",
    "schedule",
    "schema_drift_policy",
    "backfill",
    "incremental",
    "transform",
    "raw_cli_args",
    "timeout_seconds",
];
const CONNECTOR_KEYS_V2_EXTRA: &[&str] = &[
    "kind",
    "source",
    "destination",
    "spec_path",
    "publish_targets",
];
const SCHEDULE_KEYS: &[&str] = &["interval_seconds", "cron", "jitter_seconds"];
const BACKFILL_KEYS: &[&str] = &[
    "enabled",
    "start_date",
    "end_date",
    "chunk_days",
    "order",
    "chunk_pause_seconds",
    "max_chunks_per_tick",
];
const TRANSFORM_KEYS: &[&str] = &[
    "dbt_package",
    "analytics_database_filename",
    "dbt_select",
    "dbt_vars",
    "use_compiled_dag",
    "raw_attach_alias",
];

fn keys_with(base: &[&'static str], extra: &[&'static str]) -> Vec<&'static str> {
    base.iter().chain(extra.iter()).copied().collect()
}

/// Succeeds only for DuckDB (Python `ensure_destination_enabled`).
pub fn ensure_destination_enabled(dest: &DestinationSpec) -> Result<(), ManifestError> {
    match dest {
        DestinationSpec::DuckDb { .. } => Ok(()),
        other => Err(ManifestError::DestinationNotEnabled {
            kind: other.kind().to_string(),
        }),
    }
}

fn q(name: &str) -> String {
    py_repr(name)
}

/// A local filesystem Iceberg catalog: `file://<warehouse>`, where the warehouse is an absolute,
/// normalized local path. Any other spelling is refused (remote catalogs go through the URL guard).
fn validate_local_iceberg_catalog(uri: &str, warehouse: &str) -> Result<(), ManifestError> {
    let invalid = || {
        err("destination.catalog_uri file:// must name the absolute local warehouse path exactly")
    };
    let path = &uri["file://".len()..];
    let clean = path.len() <= 1024
        && path.starts_with('/')
        && path.bytes().all(|b| (0x21..=0x7e).contains(&b))
        && !path.contains(['%', '?', '#', ';', '\\'])
        && !path.split('/').any(|seg| seg == "." || seg == "..");
    if !clean || (path != warehouse && path != warehouse.trim_end_matches('/')) {
        return Err(invalid());
    }
    Ok(())
}

fn destination_config<T: serde::de::DeserializeOwned>(obj: &Obj) -> Result<T, ManifestError> {
    let mut fields = obj.clone();
    fields.remove("kind");
    serde_json::from_value(Value::Object(fields))
        .map_err(|_| err("invalid or unknown destination fields"))
}

fn parse_destination(
    raw: Option<&Value>,
    work_root: &Path,
) -> Result<DestinationSpec, ManifestError> {
    let Some(Value::Object(obj)) = raw else {
        return Err(err("destination must be an object"));
    };
    let kind = req_str(obj, "kind", 256, false)?;
    match kind.as_str() {
        "duckdb" => {
            closed_object(
                raw,
                "destination",
                &["kind", "raw_subdir", "analytics_subdir"],
            )?;
            let subdir = |key: &str, default: &str| -> Result<String, ManifestError> {
                let name = match obj.get(key) {
                    None => default.to_string(),
                    Some(Value::String(s)) => s.clone(),
                    Some(_) => {
                        return Err(err(format!(
                            "destination.{key} must be a safe single directory name"
                        )));
                    }
                };
                let ok = name.len() <= 128
                    && !name.is_empty()
                    && name.bytes().enumerate().all(|(i, b)| {
                        b.is_ascii_alphanumeric() || b == b'_' || (i > 0 && b == b'-')
                    });
                if !ok {
                    return Err(err(format!(
                        "destination.{key} must be a safe single directory name"
                    )));
                }
                let joined = work_root.join(&name).to_string_lossy().into_owned();
                validate_local_dir_path(
                    &format!("destination.{key}"),
                    Some(&Value::String(joined)),
                )?;
                Ok(name)
            };
            Ok(DestinationSpec::DuckDb {
                raw_subdir: subdir("raw_subdir", "duckdb")?,
                analytics_subdir: subdir("analytics_subdir", "analytics")?,
            })
        }
        "clickhouse" => {
            let config: ClickHouseConfig = destination_config(obj)?;
            config.validate()?;
            Ok(DestinationSpec::ClickHouse(config))
        }
        "snowflake" => {
            let config: SnowflakeConfig = destination_config(obj)?;
            config.validate()?;
            Ok(DestinationSpec::Snowflake(config))
        }
        "parquet_lake" => {
            let config: ParquetLakeConfig = destination_config(obj)?;
            config.validate()?;
            Ok(DestinationSpec::ParquetLake(config))
        }
        "bigquery" => {
            closed_object(
                raw,
                "destination",
                &["kind", "project", "location", "credential_env"],
            )?;
            let project = req_str(obj, "project", 256, false)?;
            let location = req_str(obj, "location", 256, false)?;
            if !project.is_ascii() || !location.is_ascii() {
                return Err(err("destination.project and location must be ASCII"));
            }
            let credential_env =
                validate_env_var_name(obj.get("credential_env"), "destination.credential_env")?;
            Ok(DestinationSpec::BigQuery {
                project,
                location,
                credential_env,
            })
        }
        "postgres" => {
            closed_object(raw, "destination", &["kind", "dsn_env", "schema_prefix"])?;
            let schema_prefix = req_str(obj, "schema_prefix", 256, false)?;
            if !SQL_IDENT_RE.is_match(&schema_prefix) {
                return Err(err("destination.schema_prefix must be a SQL identifier"));
            }
            let dsn_env = validate_env_var_name(obj.get("dsn_env"), "destination.dsn_env")?;
            Ok(DestinationSpec::Postgres {
                dsn_env,
                schema_prefix,
            })
        }
        "ducklake" => {
            closed_object(
                raw,
                "destination",
                &["kind", "catalog_dsn_env", "data_path"],
            )?;
            let data_path = req_str(obj, "data_path", 4096, false)?;
            let decoded = archway_data_core::pyfmt::py_unquote(&data_path);
            if decoded.contains("..") || has_control_chars(&decoded) {
                return Err(err(
                    "destination.data_path must not contain traversal or control characters",
                ));
            }
            let catalog_dsn_env =
                validate_env_var_name(obj.get("catalog_dsn_env"), "destination.catalog_dsn_env")?;
            Ok(DestinationSpec::DuckLake {
                catalog_dsn_env,
                data_path,
            })
        }
        "iceberg" => {
            closed_object(
                raw,
                "destination",
                &["kind", "catalog_uri", "warehouse", "credential_env"],
            )?;
            // Remote catalogs keep the SP1 URL guard (and its error order); `file://` is the
            // local filesystem catalog and must name the warehouse itself.
            let local_catalog = obj
                .get("catalog_uri")
                .and_then(Value::as_str)
                .filter(|s| s.starts_with("file://"));
            let catalog_uri = match local_catalog {
                Some(uri) => uri.to_string(),
                None => url_guard::validate_url_value(
                    "destination.catalog_uri",
                    obj.get("catalog_uri"),
                    false,
                    None,
                    None,
                )?,
            };
            let warehouse = req_str(obj, "warehouse", 4096, false)?;
            if local_catalog.is_some() {
                validate_local_iceberg_catalog(&catalog_uri, &warehouse)?;
            }
            let credential_env =
                validate_env_var_name(obj.get("credential_env"), "destination.credential_env")?;
            Ok(DestinationSpec::Iceberg {
                catalog_uri,
                warehouse,
                credential_env,
            })
        }
        other => Err(err(format!("unsupported destination kind {}", q(other)))),
    }
}

fn parse_publish_targets(
    raw: Option<&Value>,
    work_root: &Path,
) -> Result<Vec<PublishTargetSpec>, ManifestError> {
    let targets = match raw {
        None => return Ok(Vec::new()),
        Some(Value::Array(items)) if !items.is_empty() => items,
        _ => return Err(err("publish_targets must be a non-empty list")),
    };
    let mut names = HashSet::new();
    let mut out = Vec::with_capacity(targets.len());
    for target in targets {
        let item = closed_object(
            Some(target),
            "publish target",
            &[
                "name",
                "destination",
                "write_mode",
                "tables",
                "required",
                "live",
                "apply_compat_views",
            ],
        )?;
        let name = req_str(item, "name", 64, false)?;
        if !NAME_RE.is_match(&name) || !names.insert(name.clone()) {
            return Err(err("invalid or duplicate publish target name"));
        }
        let write_mode = match item.get("write_mode").and_then(Value::as_str) {
            Some("replace") => PublishWriteMode::Replace,
            Some("append") => PublishWriteMode::Append,
            _ => return Err(err("publish target write_mode must be replace or append")),
        };
        let tables = match item.get("tables") {
            None | Some(Value::Null) => None,
            Some(Value::Array(tables)) if !tables.is_empty() => {
                let mut seen = HashSet::new();
                let mut selected = Vec::with_capacity(tables.len());
                for table in tables {
                    let table = table
                        .as_str()
                        .filter(|s| is_safe_identifier(s) && seen.insert(s.to_ascii_lowercase()))
                        .ok_or_else(|| err("invalid or duplicate publish target table"))?;
                    selected.push(table.to_string());
                }
                Some(selected)
            }
            _ => return Err(err("publish target tables must be a non-empty list")),
        };
        out.push(PublishTargetSpec {
            name,
            destination: parse_destination(item.get("destination"), work_root)?,
            write_mode,
            tables,
            required: bool_field(item, "required", "publish target")?,
            live: bool_field(item, "live", "publish target")?,
            apply_compat_views: bool_field(item, "apply_compat_views", "publish target")?,
        });
    }
    Ok(out)
}

fn parse_store_views(
    raw: Option<&Value>,
    names: &HashSet<String>,
    databases: &HashSet<String>,
) -> Result<StoreViewsSpec, ManifestError> {
    let obj = closed_object(
        raw,
        "store_views",
        &[
            "enabled",
            "mode",
            "catalog_filename",
            "attach_sql_filename",
            "snapshot_filename",
            "schema_map",
        ],
    )?;
    let mode = match obj.get("mode") {
        None => StoreViewsMode::BootstrapSql,
        Some(Value::String(m)) if m == "bootstrap_sql" => StoreViewsMode::BootstrapSql,
        Some(Value::String(m)) if m == "snapshot_copy" => StoreViewsMode::SnapshotCopy,
        Some(_) => {
            return Err(err(
                "store_views.mode must be bootstrap_sql or snapshot_copy",
            ));
        }
    };
    let defaults = StoreViewsSpec::default();
    let catalog_default = Value::String(defaults.catalog_filename.clone());
    let snapshot_default = Value::String(defaults.snapshot_filename.clone());
    let catalog = validate_db_filename(
        "store_views.catalog_filename",
        Some(obj.get("catalog_filename").unwrap_or(&catalog_default)),
        None,
    )?;
    let snapshot = validate_db_filename(
        "store_views.snapshot_filename",
        Some(obj.get("snapshot_filename").unwrap_or(&snapshot_default)),
        None,
    )?;
    let (cl, sl) = (catalog.to_lowercase(), snapshot.to_lowercase());
    if cl == sl || databases.contains(&cl) || databases.contains(&sl) {
        return Err(err(
            "store_views database filenames must not collide with each other or connector databases",
        ));
    }
    let attach = match obj.get("attach_sql_filename") {
        None => defaults.attach_sql_filename.clone(),
        Some(Value::String(a)) => a.clone(),
        Some(_) => {
            return Err(err(
                "store_views.attach_sql_filename must be a safe .sql filename",
            ));
        }
    };
    let attach_ok = attach.len() <= 124 && attach.ends_with(".sql") && {
        let stem = &attach[..attach.len() - 4];
        let b = stem.as_bytes();
        !b.is_empty()
            && b.len() <= 120
            && (b[0].is_ascii_alphabetic() || b[0] == b'_')
            && b.iter()
                .all(|c| c.is_ascii_alphanumeric() || *c == b'_' || *c == b'-')
            && !RESERVED_DB_STEMS.contains(&stem.to_lowercase().as_str())
    };
    if !attach_ok {
        return Err(err(
            "store_views.attach_sql_filename must be a safe .sql filename",
        ));
    }
    let empty = Value::Object(Obj::new());
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let schema_map = closed_object(
        Some(obj.get("schema_map").unwrap_or(&empty)),
        "store_views.schema_map",
        &name_refs,
    )?;
    let mut pairs = Vec::with_capacity(schema_map.len());
    for (k, v) in schema_map {
        match v {
            Value::String(t) if SQL_IDENT_RE.is_match(t) => pairs.push((k.clone(), t.clone())),
            _ => {
                return Err(err(
                    "store_views.schema_map targets must be ASCII SQL identifiers",
                ));
            }
        }
    }
    let distinct: HashSet<String> = pairs.iter().map(|(_, t)| t.to_lowercase()).collect();
    if distinct.len() != pairs.len() {
        return Err(err(
            "store_views.schema_map contains duplicate schema names",
        ));
    }
    Ok(StoreViewsSpec {
        enabled: bool_field(obj, "enabled", "store_views")?,
        mode,
        catalog_filename: catalog,
        attach_sql_filename: attach,
        snapshot_filename: snapshot,
        schema_map: pairs,
    })
}

fn parse_table_fallback(value: Option<&Value>) -> Result<ReconcileTableFallback, ManifestError> {
    let f = closed_object(
        value,
        "reconcile check fallback_if_table_missing",
        &["schema", "table", "duckdb_sql"],
    )?;
    let schema = req_str(f, "schema", 256, false)?;
    let table = req_str(f, "table", 256, false)?;
    if !is_safe_identifier(&schema) || !is_safe_identifier(&table) {
        return Err(err(
            "reconcile check fallback_if_table_missing requires a safe schema and table",
        ));
    }
    let duckdb_sql = req_str(f, "duckdb_sql", MAX_MANIFEST_BYTES, false)?;
    if duckdb_sql.trim().is_empty() {
        return Err(err(
            "reconcile check fallback_if_table_missing.duckdb_sql must not be blank",
        ));
    }
    Ok(ReconcileTableFallback {
        schema,
        table,
        duckdb_sql,
    })
}

fn parse_reconcile(
    raw: Option<&Value>,
    names: &HashSet<String>,
) -> Result<ReconcileSpec, ManifestError> {
    let obj = closed_object(
        raw,
        "reconcile",
        &[
            "enabled",
            "schedule",
            "reference_kind",
            "reference_env",
            "checks",
            "reference_metadata",
        ],
    )?;
    let enabled = bool_field(obj, "enabled", "reconcile")?;
    let reference_kind = match obj.get("reference_kind") {
        None | Some(Value::Null) if !enabled => None,
        Some(Value::String(r)) if r == "bigquery" || r == "duckdb" => Some(r.clone()),
        _ => return Err(err("reconcile.reference_kind must be bigquery or duckdb")),
    };
    let env = match obj.get("reference_env") {
        None => Vec::new(),
        Some(Value::Array(items)) => items.clone(),
        Some(_) => return Err(err("reconcile.reference_env must be a list")),
    };
    let checks = match obj.get("checks") {
        None => Vec::new(),
        Some(Value::Array(items)) if items.len() <= 128 => items.clone(),
        Some(_) => return Err(err("reconcile.checks must be a list of at most 128 checks")),
    };
    let mut parsed = Vec::with_capacity(checks.len());
    for check in &checks {
        let c = closed_object(
            Some(check),
            "reconcile check",
            &[
                "name",
                "connector",
                "kind",
                "duckdb_sql",
                "reference_sql",
                "tolerance",
                "fallback_if_table_missing",
            ],
        )?;
        let name = req_str(c, "name", 256, false)?;
        let name_ok = NAME_RE.is_match(&name);
        let connector = if name_ok {
            Some(req_str(c, "connector", 256, false)?)
        } else {
            None
        };
        let Some(connector) = connector.filter(|cn| names.contains(cn)) else {
            return Err(err(
                "reconcile check requires a safe name and a defined connector",
            ));
        };
        let kind = match c.get("kind").and_then(Value::as_str) {
            Some("row_count_parity") => ReconcileCheckKind::RowCountParity,
            Some("money_parity") => ReconcileCheckKind::MoneyParity,
            Some("sql_equality") => ReconcileCheckKind::SqlEquality,
            Some("period_currency_money_parity") => ReconcileCheckKind::PeriodCurrencyMoneyParity,
            Some("identity_coverage_parity") => ReconcileCheckKind::IdentityCoverageParity,
            _ => return Err(err("unsupported reconcile check kind")),
        };
        let duckdb_sql = req_str(c, "duckdb_sql", MAX_MANIFEST_BYTES, false)?;
        let reference_sql = if c.contains_key("reference_sql") {
            Some(req_str(c, "reference_sql", MAX_MANIFEST_BYTES, false)?)
        } else {
            None
        };
        let tolerance = match c.get("tolerance") {
            None => None,
            Some(v) => Some(exact_tolerance(v).ok_or_else(|| {
                err("reconcile check tolerance must be a finite non-negative exact decimal")
            })?),
        };
        let fallback_if_table_missing = match c.get("fallback_if_table_missing") {
            None => None,
            fallback => Some(parse_table_fallback(fallback)?),
        };
        parsed.push(ReconcileCheckSpec {
            name,
            connector,
            kind,
            duckdb_sql,
            reference_sql,
            tolerance,
            fallback_if_table_missing,
        });
    }
    let schedule = match obj.get("schedule") {
        Some(s) => Some(parse_schedule(Some(s), "reconcile")?),
        None => None,
    };
    let reference_env = env
        .iter()
        .map(|v| validate_env_var_name(Some(v), "reconcile.reference_env"))
        .collect::<Result<Vec<_>, _>>()?;
    let reference_metadata = match obj.get("reference_metadata") {
        None => None,
        raw => Some(parse_reference_metadata(raw)?),
    };
    if reference_metadata
        .as_ref()
        .is_some_and(|meta| meta.reference_sha256.is_some())
        && reference_kind.as_deref() != Some("duckdb")
    {
        return Err(err(
            "reconcile.reference_metadata digest binding requires reference_kind duckdb",
        ));
    }
    Ok(ReconcileSpec {
        enabled,
        schedule,
        reference_kind,
        reference_env,
        checks: parsed,
        reference_metadata,
    })
}

/// Exactly 64 lowercase hexadecimal digits.
pub fn is_sha256_hex(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// An exact, non-negative decimal tolerance from a JSON number's literal text or a
/// plain decimal string (`"0.099999999999999999"`). Never rounds through `f64`: a value
/// that [`Decimal`] cannot hold exactly is refused rather than approximated.
fn exact_tolerance(value: &Value) -> Option<Decimal> {
    let parsed = match value {
        // The manifest is parsed with exact number text (`arbitrary_precision`).
        Value::Number(n) => {
            let text = n.to_string();
            if text.contains(['e', 'E']) {
                let scientific = Decimal::from_scientific(&text).ok()?;
                // from_scientific silently drops digits beyond 28 places.
                let mantissa = text.split(['e', 'E']).next()?;
                Decimal::from_str_exact(mantissa).ok()?;
                scientific
            } else {
                Decimal::from_str_exact(&text).ok()?
            }
        }
        Value::String(text) => {
            let (whole, fraction) = text.split_once('.').unwrap_or((text, "0"));
            let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
            if !digits(whole) || !digits(fraction) {
                return None;
            }
            Decimal::from_str_exact(text).ok()?
        }
        _ => return None,
    };
    (parsed >= Decimal::ZERO).then_some(parsed)
}

/// Longest accepted reference freshness window (seven days).
const MAX_REFERENCE_MAX_AGE_SECONDS: i64 = 604_800;

fn parse_reference_metadata(raw: Option<&Value>) -> Result<ReferenceMetadataSpec, ManifestError> {
    let label = "reconcile.reference_metadata";
    let m = closed_object(
        raw,
        label,
        &[
            "reference_id",
            "scope",
            "collected_at_utc",
            "collected_at_env",
            "max_age_seconds",
            "reference_sha256",
            "reference_sha256_env",
        ],
    )?;
    let reference_id = req_str(m, "reference_id", 256, false)?;
    let scope = req_str(m, "scope", 256, false)?;
    let collected_at = match (m.get("collected_at_utc"), m.get("collected_at_env")) {
        (Some(_), None) => ReferenceCollectedAt::Utc(req_str(m, "collected_at_utc", 64, false)?),
        (None, Some(var)) => ReferenceCollectedAt::Env(validate_env_var_name(
            Some(var),
            "reconcile.reference_metadata.collected_at_env",
        )?),
        _ => {
            return Err(err(
                "reconcile.reference_metadata requires exactly one of collected_at_utc or collected_at_env",
            ));
        }
    };
    let max_age_seconds = match m.get("max_age_seconds") {
        None => None,
        Some(v) => match as_int(v) {
            Some(age) if (1..=MAX_REFERENCE_MAX_AGE_SECONDS).contains(&age) => Some(age as u64),
            _ => {
                return Err(err(
                    "reconcile.reference_metadata.max_age_seconds must be an integer in 1..=604800",
                ));
            }
        },
    };
    let reference_sha256 = match (m.get("reference_sha256"), m.get("reference_sha256_env")) {
        (None, None) => None,
        (Some(Value::String(digest)), None) if is_sha256_hex(digest) => {
            Some(ReferenceDigest::Sha256(digest.clone()))
        }
        (Some(_), None) => {
            return Err(err(
                "reconcile.reference_metadata.reference_sha256 must be 64 lowercase hex digits",
            ));
        }
        (None, Some(var)) => Some(ReferenceDigest::Env(validate_env_var_name(
            Some(var),
            "reconcile.reference_metadata.reference_sha256_env",
        )?)),
        (Some(_), Some(_)) => {
            return Err(err(
                "reconcile.reference_metadata accepts at most one of reference_sha256 or reference_sha256_env",
            ));
        }
    };
    Ok(ReferenceMetadataSpec {
        reference_id,
        scope,
        collected_at,
        max_age_seconds,
        reference_sha256,
    })
}

fn source_args(
    args: Option<&Value>,
    label: &str,
    limit: usize,
) -> Result<Vec<String>, ManifestError> {
    let items = match args {
        Some(Value::Array(items)) if items.len() <= limit => items,
        _ => {
            return Err(err(format!(
                "source.{label} must be a list of at most {limit} strings"
            )));
        }
    };
    let placeholder = regex::Regex::new(
        r"\{(?:mode|chunk_start|chunk_end|lookback_days|dataset_name|database_path|state_root|result_path)\}",
    )
    .expect("static regex");
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Value::String(arg) = item else {
            return Err(err(format!(
                "source.{label} must contain bounded safe strings"
            )));
        };
        if arg.chars().count() > 1024 || has_control_chars(arg) {
            return Err(err(format!(
                "source.{label} must contain bounded safe strings"
            )));
        }
        let trimmed = arg.trim_start();
        if let Some(rest) = trimmed.strip_prefix("--config")
            && (rest.is_empty() || rest.starts_with('=') || rest.starts_with(char::is_whitespace))
        {
            return Err(err(format!("source.{label} must not override --config")));
        }
        let literal = if label == "args_template" {
            placeholder.replace_all(arg, "").into_owned()
        } else {
            arg.clone()
        };
        if literal.contains('{') || literal.contains('}') {
            return Err(err(format!(
                "source.{label} contains an unsupported placeholder"
            )));
        }
        out.push(arg.clone());
    }
    Ok(out)
}

fn parse_spec_path(item: &Obj, base: &Path) -> Result<PathBuf, ManifestError> {
    let raw = req_str(item, "spec_path", 4096, false)?;
    if raw.contains([':', '\\']) || raw.split('/').any(|part| part == "..") {
        return Err(err("spec_path must be a local path without traversal"));
    }
    let path = std::path::absolute(base.join(raw)).map_err(|_| err("cannot resolve spec_path"))?;
    archway_data_core::refuse_symlink_components(&path)
        .map_err(|_| err("spec_path must not traverse symlinks"))?;
    if path.exists() && !path.is_file() {
        return Err(err("spec_path must point to a regular file"));
    }
    Ok(path)
}

fn parse_source(raw: Option<&Value>) -> Result<DltSourceSpec, ManifestError> {
    let obj = closed_object(
        raw,
        "source",
        &[
            "entrypoint",
            "args_template",
            "probe_args",
            "readonly_asserted",
        ],
    )?;
    let Some(Value::Object(entry)) = obj.get("entrypoint") else {
        return Err(err("source.entrypoint must be an object"));
    };
    let mode = req_str(entry, "mode", 256, false)?;
    let entrypoint = match mode.as_str() {
        "module" => {
            reject_unknown_keys(entry, &["mode", "module"], "source.entrypoint")?;
            let module = req_str(entry, "module", 256, false)?;
            if !module.is_ascii() || !module.split('.').all(is_ascii_identifier) {
                return Err(err(
                    "source.entrypoint.module must be a dotted ASCII module name",
                ));
            }
            DltEntrypoint::Module { module }
        }
        "script" => {
            reject_unknown_keys(entry, &["mode", "path"], "source.entrypoint")?;
            let raw_path = req_str(entry, "path", 4096, false)?;
            let path: PathBuf = Path::new(&raw_path).components().collect();
            let traversal = Path::new(&raw_path)
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir));
            if !path.is_absolute()
                || traversal
                || path.extension().and_then(|e| e.to_str()) != Some("py")
            {
                return Err(err(
                    "source.entrypoint.path must be an absolute .py path without traversal",
                ));
            }
            let is_link = |p: &Path| {
                std::fs::symlink_metadata(p)
                    .map(|m| m.file_type().is_symlink())
                    .unwrap_or(false)
            };
            if is_link(&path) || path.ancestors().skip(1).any(is_link) {
                return Err(err("source.entrypoint.path must not traverse symlinks"));
            }
            if path.exists() && !path.is_file() {
                return Err(err("source.entrypoint.path must point to a regular file"));
            }
            DltEntrypoint::Script { path }
        }
        _ => return Err(err("source.entrypoint.mode must be module or script")),
    };
    let empty = Value::Array(vec![]);
    Ok(DltSourceSpec {
        entrypoint,
        args_template: source_args(obj.get("args_template"), "args_template", 64)?,
        probe_args: source_args(
            Some(obj.get("probe_args").unwrap_or(&empty)),
            "probe_args",
            32,
        )?,
        readonly_asserted: bool_field(obj, "readonly_asserted", "source")?,
    })
}

fn parse_worker_pool(raw: Option<&Value>) -> Result<WorkerPoolSpec, ManifestError> {
    if raw.is_none() {
        return Ok(WorkerPoolSpec::default());
    }
    let obj = closed_object(
        raw,
        "worker_pool",
        &[
            "idle_ttl_seconds",
            "max_workers_per_venv",
            "max_rss_mb",
            "max_jobs_per_worker",
            "replenish_on_recycle",
            "prewarm_on_start",
        ],
    )?;
    let limit = |key: &str, min: u64, max: u64| {
        obj.get(key)
            .map(|value| {
                value
                    .as_u64()
                    .filter(|n| (min..=max).contains(n))
                    .ok_or_else(|| {
                        err(format!(
                            "worker_pool.{key} must be an integer in [{min}, {max}]"
                        ))
                    })
            })
            .transpose()
    };
    let flag = |key: &str| {
        obj.get(key)
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| err(format!("worker_pool.{key} must be boolean")))
            })
            .transpose()
    };
    Ok(WorkerPoolSpec {
        idle_ttl_seconds: limit("idle_ttl_seconds", 60, 86_400)?,
        max_workers_per_venv: limit("max_workers_per_venv", 1, 16)?.map(|n| n as usize),
        max_rss_mb: limit("max_rss_mb", 64, 16_384)?,
        max_jobs_per_worker: limit("max_jobs_per_worker", 1, 10_000)?,
        replenish_on_recycle: flag("replenish_on_recycle")?,
        prewarm_on_start: flag("prewarm_on_start")?,
    })
}

fn parse_schedule(raw: Option<&Value>, name: &str) -> Result<ScheduleSpec, ManifestError> {
    let Some(Value::Object(obj)) = raw else {
        return Err(err(format!(
            "connector {} schedule must be an object",
            q(name)
        )));
    };
    reject_unknown_keys(
        obj,
        SCHEDULE_KEYS,
        &format!("connector {} schedule", q(name)),
    )?;
    let interval = obj.get("interval_seconds").filter(|v| !v.is_null());
    let cron = obj.get("cron").filter(|v| !v.is_null());
    if interval.is_none() == cron.is_none() {
        return Err(err(format!(
            "connector {} schedule must set exactly one of interval_seconds or cron",
            q(name)
        )));
    }
    let interval_seconds = match interval {
        None => None,
        Some(v) => match as_int(v) {
            Some(i) if (60..=604_800).contains(&i) => Some(i as u32),
            _ => {
                return Err(err(format!(
                    "connector {} schedule.interval_seconds must be an integer in [60, 604800]",
                    q(name)
                )));
            }
        },
    };
    let cron = match cron {
        None => None,
        Some(Value::String(c)) => {
            Some(archway_data_core::validate_cron_expression(c).map_err(|e| {
                err(format!(
                    "connector {} schedule.cron is invalid: {e}",
                    q(name)
                ))
            })?)
        }
        Some(_) => {
            return Err(err(format!(
                "connector {} schedule.cron is invalid: cron expression must be a bounded ASCII string",
                q(name)
            )));
        }
    };
    let jitter = match obj.get("jitter_seconds") {
        None => 0,
        Some(v) => match as_int(v) {
            Some(j) if (0..=300).contains(&j) => j as u32,
            _ => {
                return Err(err(format!(
                    "connector {} schedule.jitter_seconds must be an integer in [0, 300]",
                    q(name)
                )));
            }
        },
    };
    Ok(ScheduleSpec {
        interval_seconds,
        cron,
        jitter_seconds: jitter,
    })
}

fn parse_backfill(raw: Option<&Value>, name: &str) -> Result<BackfillSpec, ManifestError> {
    let obj = match raw {
        None | Some(Value::Null) => return Ok(BackfillSpec::default()),
        Some(Value::Object(o)) => o,
        Some(_) => {
            return Err(err(format!(
                "connector {} backfill must be an object",
                q(name)
            )));
        }
    };
    reject_unknown_keys(
        obj,
        BACKFILL_KEYS,
        &format!("connector {} backfill", q(name)),
    )?;
    let enabled = match obj.get("enabled") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => {
            return Err(err(format!(
                "connector {} backfill.enabled must be a boolean",
                q(name)
            )));
        }
    };
    if !enabled {
        return Ok(BackfillSpec::default());
    }
    let start = validate_iso_date(
        &format!("{name}.backfill.start_date"),
        obj.get("start_date"),
    )?;
    let end = match obj.get("end_date") {
        None | Some(Value::Null) => None,
        Some(v) => Some(validate_iso_date(
            &format!("{name}.backfill.end_date"),
            Some(v),
        )?),
    };
    if end.is_some_and(|e| start > e) {
        return Err(err(format!(
            "connector {} backfill.start_date must be <= end_date",
            q(name)
        )));
    }
    let chunk_days = match obj.get("chunk_days") {
        None => 30,
        Some(v) => match as_int(v) {
            Some(d) if (1..=90).contains(&d) => d as u32,
            _ => {
                return Err(err(format!(
                    "connector {} backfill.chunk_days must be an integer in [1, 90]",
                    q(name)
                )));
            }
        },
    };
    let order = match obj.get("order") {
        None => BackfillOrder::NewestFirst,
        Some(Value::String(o)) => BackfillOrder::parse(o).ok_or_else(|| {
            err(format!(
                "connector {} backfill.order must be newest_first or oldest_first",
                q(name)
            ))
        })?,
        Some(_) => {
            return Err(err(format!(
                "connector {} backfill.order must be newest_first or oldest_first",
                q(name)
            )));
        }
    };
    let pause = match obj.get("chunk_pause_seconds") {
        None => 0.0,
        Some(v) => match as_number(v) {
            Some(p) if p.is_finite() && (0.0..=60.0).contains(&p) => p,
            _ => {
                return Err(err(format!(
                    "connector {} backfill.chunk_pause_seconds must be in [0, 60]",
                    q(name)
                )));
            }
        },
    };
    let max_chunks = match obj.get("max_chunks_per_tick") {
        None | Some(Value::Null) => None,
        Some(v) => match as_int(v) {
            Some(m) if (1..=100).contains(&m) => Some(m as u32),
            _ => {
                return Err(err(format!(
                    "connector {} backfill.max_chunks_per_tick must be an integer in [1, 100]",
                    q(name)
                )));
            }
        },
    };
    Ok(BackfillSpec {
        enabled: true,
        start_date: Some(start),
        end_date: end,
        chunk_days,
        order,
        chunk_pause_seconds: pause,
        max_chunks_per_tick: max_chunks,
    })
}

fn parse_transform(
    raw: Option<&Value>,
    name: &str,
    dbt_repo: Option<&PathBuf>,
    dbt_python: Option<&PathBuf>,
) -> Result<Option<TransformSpec>, ManifestError> {
    let obj = match raw {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Object(o)) => o,
        Some(_) => {
            return Err(err(format!(
                "connector {} transform must be an object",
                q(name)
            )));
        }
    };
    reject_unknown_keys(
        obj,
        TRANSFORM_KEYS,
        &format!("connector {} transform", q(name)),
    )?;
    if dbt_repo.is_none() || dbt_python.is_none() {
        return Err(err(format!(
            "connector {} transform requires top-level dbt_packages_repo and dbt_python",
            q(name)
        )));
    }
    let pkg = req_str(obj, "dbt_package", 64, true)?;
    if !DBT_PKG_RE.is_match(&pkg) {
        return Err(err(format!(
            "connector {} transform.dbt_package is invalid",
            q(name)
        )));
    }
    let analytics_db = validate_db_filename(
        &format!("{name}.transform.analytics_database_filename"),
        obj.get("analytics_database_filename"),
        None,
    )?;
    let select = opt_str(obj, "dbt_select", 256, true)?;
    if select.as_ref().is_some_and(|s| !DBT_SELECT_RE.is_match(s)) {
        return Err(err(format!(
            "connector {} transform.dbt_select is invalid",
            q(name)
        )));
    }
    let dbt_vars = match obj.get("dbt_vars") {
        None => Obj::new(),
        Some(Value::Object(v)) => v.clone(),
        Some(_) => {
            return Err(err(format!(
                "connector {} transform.dbt_vars must be an object",
                q(name)
            )));
        }
    };
    let use_dag = match obj.get("use_compiled_dag") {
        None => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => {
            return Err(err(format!(
                "connector {} transform.use_compiled_dag must be a boolean",
                q(name)
            )));
        }
    };
    let alias = match obj.get("raw_attach_alias") {
        None => "raw_db".to_string(),
        Some(Value::String(a))
            if SQL_IDENT_RE.is_match(a)
                && !RESERVED_DB_STEMS.contains(&a.to_lowercase().as_str()) =>
        {
            a.clone()
        }
        Some(_) => {
            return Err(err(format!(
                "connector {} transform.raw_attach_alias must be a safe non-reserved SQL identifier",
                q(name)
            )));
        }
    };
    if alias.to_lowercase() == analytics_db[..analytics_db.len() - 7].to_lowercase() {
        return Err(err(format!(
            "connector {} transform.raw_attach_alias collides with analytics_database_filename stem",
            q(name)
        )));
    }
    Ok(Some(TransformSpec {
        dbt_package: pkg,
        analytics_database_filename: analytics_db,
        dbt_select: select,
        dbt_vars,
        use_compiled_dag: use_dag,
        raw_attach_alias: alias,
    }))
}

/// Load and strictly validate a v1 or v2 store sync manifest from disk.
///
/// The path must be a regular, non-symlinked file (`lstat` + `O_NOFOLLOW`) no larger
/// than [`MAX_MANIFEST_BYTES`].
pub fn load_manifest(path: &Path) -> Result<StoreManifest, ManifestError> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(err(format!(
                "manifest file does not exist: {}",
                path.display()
            )));
        }
        Err(_) => return Err(err("manifest file cannot be inspected safely")),
    };
    if !meta.file_type().is_file() {
        return Err(err("manifest path must be a regular file without symlinks"));
    }
    let bytes = archway_data_core::read_regular_file_bounded(path, MAX_MANIFEST_BYTES).map_err(
        |e| match e {
            archway_data_core::CoreError::TooLarge { .. } => err(format!(
                "manifest exceeds max size ({MAX_MANIFEST_BYTES} bytes)"
            )),
            archway_data_core::CoreError::Symlink(_)
            | archway_data_core::CoreError::NotRegularFile(_) => {
                err("manifest path must be a regular file without symlinks")
            }
            _ => err("manifest path cannot be opened safely without symlinks"),
        },
    )?;
    parse_manifest_at(&bytes, path.parent().unwrap_or(Path::new(".")))
}

/// Strictly parse and validate manifest bytes (size, BOM, UTF-8, duplicate keys, schema).
///
/// Filesystem-dependent rules (path symlink checks, executables, existing dbt repo) are
/// evaluated against the local filesystem exactly as Python does.
pub fn parse_manifest_bytes(bytes: &[u8]) -> Result<StoreManifest, ManifestError> {
    parse_manifest_at(bytes, Path::new("."))
}

fn parse_manifest_at(bytes: &[u8], base: &Path) -> Result<StoreManifest, ManifestError> {
    if bytes.len() > MAX_MANIFEST_BYTES {
        return Err(err(format!(
            "manifest exceeds max size ({MAX_MANIFEST_BYTES} bytes)"
        )));
    }
    if bytes.starts_with(&[0xef, 0xbb, 0xbf]) {
        return Err(err("manifest must be strict UTF-8 without BOM"));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|e| err(format!("manifest is unreadable or invalid JSON: {e}")))?;
    // Exact number text, so a decimal tolerance never rounds through f64.
    let doc = parse_strict_json_exact(text).map_err(|e| match e {
        StrictJsonError::DuplicateKey(k) => {
            err(format!("manifest contains duplicate JSON key: {k}"))
        }
        StrictJsonError::Syntax(m) => err(format!("manifest is unreadable or invalid JSON: {m}")),
    })?;
    let Value::Object(doc) = doc else {
        return Err(err("manifest top-level JSON value must be an object"));
    };
    validate_document(&doc, base)
}

fn validate_document(doc: &Obj, base: &Path) -> Result<StoreManifest, ManifestError> {
    let schema = match doc.get("schema") {
        Some(Value::String(s)) if s == MANIFEST_SCHEMA_V1 || s == MANIFEST_SCHEMA_V2 => s.clone(),
        other => {
            return Err(err(format!(
                "unsupported manifest schema {}; expected one of ['{MANIFEST_SCHEMA_V1}', '{MANIFEST_SCHEMA_V2}']",
                py_repr_value(other)
            )));
        }
    };
    let v2 = schema == MANIFEST_SCHEMA_V2;
    let top_keys = if v2 {
        keys_with(TOP_LEVEL_KEYS, TOP_LEVEL_KEYS_V2_EXTRA)
    } else {
        TOP_LEVEL_KEYS.to_vec()
    };
    reject_unknown_keys(doc, &top_keys, "manifest")?;
    let worker_pool = parse_worker_pool(doc.get("worker_pool"))?;

    let merchant_id = req_str(doc, "merchant_id", 64, false)?;
    if !NAME_RE.is_match(&merchant_id) {
        return Err(err(
            "merchant_id must match ^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$",
        ));
    }
    let store_tz = match doc.get("store_timezone") {
        None => "UTC".to_string(),
        Some(Value::String(t)) => {
            archway_data_core::validate_iana_timezone(t).map_err(|e| err(e.to_string()))?
        }
        Some(_) => return Err(err("timezone must be a non-empty IANA timezone name")),
    };
    let work_root = validate_local_dir_path("work_root", doc.get("work_root"))?;
    let destination = if v2 || doc.contains_key("destination") {
        let default = json!({"kind": "duckdb"});
        parse_destination(Some(doc.get("destination").unwrap_or(&default)), &work_root)?
    } else {
        DestinationSpec::default()
    };
    let state_root = validate_local_dir_path("state_root", doc.get("state_root"))?;
    let receipt_dir = validate_local_dir_path("receipt_dir", doc.get("receipt_dir"))?;
    let roots = [
        ("work_root", &work_root),
        ("state_root", &state_root),
        ("receipt_dir", &receipt_dir),
    ];
    for (i, (n1, p1)) in roots.iter().enumerate() {
        for (n2, p2) in &roots[i + 1..] {
            if p1 == p2 || p2.starts_with(p1) || p1.starts_with(p2) {
                return Err(err(format!("{n1} and {n2} must not overlap")));
            }
        }
    }
    let dbt_repo = match doc.get("dbt_packages_repo") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let p = validate_local_dir_path("dbt_packages_repo", Some(v))?;
            if !p.is_dir() {
                return Err(err("dbt_packages_repo must point to an existing directory"));
            }
            Some(p)
        }
    };
    let dbt_python = match doc.get("dbt_python") {
        None | Some(Value::Null) => None,
        Some(v) => Some(validate_executable_path("dbt_python", Some(v))?),
    };
    let default_py = match doc.get("default_venv_python") {
        None | Some(Value::Null) => None,
        Some(v) => Some(validate_executable_path("default_venv_python", Some(v))?),
    };
    let connectors_dir = opt_str(doc, "connectors_dir", 4096, false)?
        .map(|raw| {
            let relative = Path::new(&raw);
            if relative.is_absolute()
                || raw.contains([':', '\\'])
                || relative
                    .components()
                    .any(|part| part == std::path::Component::ParentDir)
            {
                return Err(err(
                    "connectors_dir must be a relative path without traversal",
                ));
            }
            std::path::absolute(base.join(relative))
                .map_err(|_| err("cannot resolve connectors_dir"))
        })
        .transpose()?;
    let parallel_limit = if connectors_dir.is_some() { 128 } else { 16 };
    let max_par = match doc.get("max_parallel_connectors") {
        None => 5,
        Some(v) => match as_int(v) {
            Some(m) if (1..=parallel_limit).contains(&m) => m as u32,
            _ => {
                return Err(err(format!(
                    "max_parallel_connectors must be an integer in [1, {parallel_limit}]"
                )));
            }
        },
    };
    let webhook_env = match opt_str(doc, "alert_webhook_url_env", 128, false)? {
        None => None,
        Some(w) => Some(validate_env_var_name(
            Some(&Value::String(w)),
            "alert_webhook_url_env",
        )?),
    };
    let ledger_dsn_env = doc
        .get("ledger_dsn_env")
        .filter(|v| !v.is_null())
        .map(|v| {
            validate_env_var_name(Some(v), "ledger_dsn_env")
                .map_err(|_| err("ledger_dsn_env must be a safe environment variable name"))
        })
        .transpose()?;
    let (inline_counts, count_error) = if connectors_dir.is_some() {
        (
            0..=shards::MAX_CONNECTORS,
            "connectors must be a list of at most 1024 inline connector specs",
        )
    } else {
        (
            1..=64,
            "connectors must be a non-empty list of 1..64 connector specs",
        )
    };
    let raw_connectors = doc
        .get("connectors")
        .and_then(Value::as_array)
        .filter(|items| inline_counts.contains(&items.len()))
        .ok_or_else(|| err(count_error))?;
    let connector_keys = if v2 {
        keys_with(CONNECTOR_KEYS, CONNECTOR_KEYS_V2_EXTRA)
    } else {
        CONNECTOR_KEYS.to_vec()
    };

    let mut seen_names = HashSet::new();
    let mut seen_db: HashSet<String> = HashSet::new();
    let mut seen_analytics: HashSet<String> = HashSet::new();
    let mut connectors = Vec::with_capacity(raw_connectors.len());
    let mut parse_connector = |item: &Value| {
        let Value::Object(item) = item else {
            return Err(err("each connector entry must be a JSON object"));
        };
        let name = req_str(item, "name", 64, false)?;
        if !NAME_RE.is_match(&name) || !seen_names.insert(name.clone()) {
            return Err(err(format!(
                "connector name {} is invalid or duplicated",
                q(&name)
            )));
        }
        reject_unknown_keys(item, &connector_keys, &format!("connector {}", q(&name)))?;

        let kind = match item.get("kind") {
            None => ConnectorKind::ArchwayPackage,
            Some(Value::String(s)) if s == "archway_package" => ConnectorKind::ArchwayPackage,
            Some(Value::String(s)) if s == "dlt_source" => ConnectorKind::DltSource,
            Some(Value::String(s)) if s == "rest_source" || s == "rest_api" => {
                ConnectorKind::RestSource
            }
            Some(Value::String(s)) if s == "sql_source" => ConnectorKind::SqlSource,
            other => {
                return Err(err(format!(
                    "connector {} has unsupported kind {}",
                    q(&name),
                    py_repr_value(other)
                )));
            }
        };
        let provider_name = if kind.is_native() {
            if item.contains_key("provider") {
                let provider = req_str(item, "provider", 64, false)?;
                if !NAME_RE.is_match(&provider) {
                    return Err(err("invalid native source provider"));
                }
                provider
            } else {
                kind.as_str().to_string()
            }
        } else {
            req_str(item, "provider", 32, false)?
        };
        let source = if kind == ConnectorKind::DltSource {
            if provider_name != "dlt_source" {
                return Err(err(format!(
                    "connector {} with kind dlt_source requires provider dlt_source",
                    q(&name)
                )));
            }
            Some(parse_source(item.get("source"))?)
        } else {
            if item.contains_key("source") {
                return Err(err(format!(
                    "connector {} with kind {} cannot declare source",
                    q(&name),
                    kind.as_str()
                )));
            }
            if kind == ConnectorKind::ArchwayPackage
                && !ALL_PROVIDERS.contains(&provider_name.as_str())
            {
                return Err(err(format!(
                    "connector {} has unsupported provider {}",
                    q(&name),
                    q(&provider_name)
                )));
            }
            None
        };
        let enabled = match item.get("enabled") {
            None => true,
            Some(Value::Bool(b)) => *b,
            Some(_) => {
                return Err(err(format!(
                    "connector {} enabled must be boolean",
                    q(&name)
                )));
            }
        };
        let spec_path = if kind.is_native() {
            Some(parse_spec_path(item, base)?)
        } else if item.contains_key("spec_path") {
            return Err(err("spec_path is only valid for native sources"));
        } else {
            None
        };
        let identity = |key, default: &str| {
            if kind.is_native() && !item.contains_key(key) {
                Ok(default.to_string())
            } else {
                req_str(item, key, 128, true)
            }
        };
        let consumer_id = identity("consumer_id", &merchant_id)?;
        let account_id = identity("account_id", &name)?;
        let pipeline_name = identity("pipeline_name", &name)?;
        let dataset_name = req_str(item, "dataset_name", 64, true)?;
        if !SQL_IDENT_RE.is_match(&dataset_name) {
            return Err(err(format!(
                "connector {} dataset_name must be a valid ASCII SQL identifier",
                q(&name)
            )));
        }
        let db_file = validate_db_filename(
            &format!("{name}.database_filename"),
            item.get("database_filename"),
            Some(&dataset_name),
        )?;
        let db_lower = db_file.to_lowercase();
        if seen_db.contains(&db_lower) || seen_analytics.contains(&db_lower) {
            return Err(err(format!(
                "duplicate database_filename {} across connectors (use one DuckDB per connector)",
                q(&db_file)
            )));
        }
        seen_db.insert(db_lower);

        let venv_python = match item.get("venv_python") {
            None | Some(Value::Null) if kind.is_native() => PathBuf::new(),
            Some(v) if !v.is_null() => {
                validate_executable_path(&format!("{name}.venv_python"), Some(v))?
            }
            _ => match &default_py {
                Some(p) => p.clone(),
                None => {
                    return Err(err(format!(
                        "connector {} requires venv_python or top-level default_venv_python",
                        q(&name)
                    )));
                }
            },
        };
        let req_env_raw = match item.get("required_env") {
            None => Vec::new(),
            Some(Value::Array(items)) => items.clone(),
            Some(_) => {
                return Err(err(format!(
                    "connector {} required_env must be a list of environment variable names",
                    q(&name)
                )));
            }
        };
        let mut required_env: Vec<String> = Vec::new();
        for v in &req_env_raw {
            let var = validate_env_var_name(Some(v), &format!("{name}.required_env"))?;
            if !required_env.contains(&var) {
                required_env.push(var);
            }
        }
        let schedule = parse_schedule(item.get("schedule"), &name)?;
        let schema_drift_policy = match item.get("schema_drift_policy") {
            None => SchemaDriftPolicy::default(),
            Some(Value::String(s)) if s == "evolve" => SchemaDriftPolicy::Evolve,
            Some(Value::String(s)) if s == "warn" => SchemaDriftPolicy::Warn,
            Some(Value::String(s)) if s == "freeze" => SchemaDriftPolicy::Freeze,
            _ => {
                return Err(err(format!(
                    "connector {} schema_drift_policy must be evolve, warn or freeze",
                    q(&name)
                )));
            }
        };
        let backfill = parse_backfill(item.get("backfill"), &name)?;
        let (provider, incremental) = if kind.is_native() {
            // REST sources backfill natively by date window. SQL sources have no window filter.
            if backfill.enabled && kind != ConnectorKind::RestSource {
                return Err(err("sql_source connectors do not support chunked backfill"));
            }
            if let Some(value) = item.get("incremental").filter(|v| !v.is_null()) {
                closed_object(Some(value), "native source incremental", &[])?;
            }
            (None, Obj::new())
        } else {
            let provider = Provider::parse(&provider_name)
                .ok_or_else(|| err(format!("unsupported provider {}", q(&provider_name))))?;
            let incremental = providers::validate_incremental(
                provider,
                item.get("incremental"),
                &name,
                &store_tz,
            )?;
            (Some(provider), incremental)
        };
        let transform = parse_transform(
            item.get("transform"),
            &name,
            dbt_repo.as_ref(),
            dbt_python.as_ref(),
        )?;
        if let Some(t) = &transform {
            let adb = t.analytics_database_filename.to_lowercase();
            if seen_analytics.contains(&adb) || seen_db.contains(&adb) {
                return Err(err(format!(
                    "duplicate analytics_database_filename {} across connectors",
                    q(&t.analytics_database_filename)
                )));
            }
            seen_analytics.insert(adb);
        }
        let raw_cli = match item.get("raw_cli_args") {
            None => Vec::new(),
            Some(Value::Array(items)) if items.len() <= 128 => {
                let mut out = Vec::with_capacity(items.len());
                for tok in items {
                    match tok {
                        Value::String(t) if t.chars().count() <= 2048 && !has_control_chars(t) => {
                            out.push(t.clone())
                        }
                        _ => {
                            return Err(err(format!(
                                "connector {} raw_cli_args must be a bounded list of safe strings",
                                q(&name)
                            )));
                        }
                    }
                }
                out
            }
            Some(_) => {
                return Err(err(format!(
                    "connector {} raw_cli_args must be a bounded list of safe strings",
                    q(&name)
                )));
            }
        };
        if kind.is_native() && !raw_cli.is_empty() {
            return Err(err("native sources cannot specify raw_cli_args"));
        }
        if raw_cli
            .iter()
            .any(|t| t == "--config" || t.starts_with("--config="))
        {
            return Err(err(format!(
                "connector {} raw_cli_args must not override --config",
                q(&name)
            )));
        }
        let timeout_seconds = match item.get("timeout_seconds") {
            None => 900,
            Some(v) => match as_int(v) {
                Some(t) if (10..=7200).contains(&t) => t as u32,
                _ => {
                    return Err(err(format!(
                        "connector {} timeout_seconds must be an integer in [10, 7200]",
                        q(&name)
                    )));
                }
            },
        };
        let conn_destination = if item.contains_key("destination") {
            parse_destination(item.get("destination"), &work_root)?
        } else {
            destination.clone()
        };
        let publish_targets = parse_publish_targets(item.get("publish_targets"), &work_root)?;
        if !publish_targets.is_empty() && !is_safe_identifier(&name) {
            return Err(err(
                "publishing requires a connector name that is a SQL identifier",
            ));
        }
        let connector = ConnectorSpec {
            name,
            provider: provider_name,
            enabled,
            consumer_id,
            account_id,
            pipeline_name,
            dataset_name,
            database_filename: db_file,
            venv_python,
            required_env,
            schedule,
            schema_drift_policy,
            backfill,
            incremental,
            transform,
            raw_cli_args: raw_cli,
            timeout_seconds,
            kind,
            source,
            spec_path,
            publish_targets,
            destination: conn_destination,
        };
        if let Some(provider) = provider {
            providers::validate_bindings(provider, &connector)?;
        }
        connectors.push(connector);
        Ok(())
    };
    for item in raw_connectors {
        parse_connector(item)?;
    }
    if let Some(path) = &connectors_dir {
        shards::read_connector_shards(path, raw_connectors.len(), parse_connector)?;
    }
    if connectors.is_empty() {
        return Err(err("at least one connector is required"));
    }

    let all_dbs: HashSet<String> = seen_db.union(&seen_analytics).cloned().collect();
    let store_views = if doc.contains_key("store_views") {
        parse_store_views(doc.get("store_views"), &seen_names, &all_dbs)?
    } else {
        StoreViewsSpec::default()
    };
    let reconcile = if doc.contains_key("reconcile") {
        parse_reconcile(doc.get("reconcile"), &seen_names)?
    } else {
        ReconcileSpec::default()
    };
    Ok(StoreManifest {
        schema,
        merchant_id,
        store_timezone: store_tz,
        work_root,
        state_root,
        receipt_dir,
        dbt_packages_repo: dbt_repo,
        dbt_python,
        default_venv_python: default_py,
        max_parallel_connectors: max_par,
        worker_pool,
        alert_webhook_url_env: webhook_env,
        connectors_dir,
        ledger_dsn_env,
        connectors,
        destination,
        store_views,
        reconcile,
    })
}

/// Raw DuckDB path for a connector (`work_root/<raw_subdir>/<database_filename>`); fails
/// for non-DuckDB destinations or a symlinked raw directory (Python `connector_db_path`).
pub fn connector_db_path(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
) -> Result<PathBuf, ManifestError> {
    ensure_destination_enabled(&connector.destination)?;
    let DestinationSpec::DuckDb { raw_subdir, .. } = &connector.destination else {
        unreachable!("ensure_destination_enabled accepted a non-DuckDB destination");
    };
    let directory = manifest.work_root.join(raw_subdir);
    if std::fs::symlink_metadata(&directory).is_ok_and(|m| m.file_type().is_symlink()) {
        return Err(err("DuckDB raw directory must not be a symlink"));
    }
    Ok(directory.join(&connector.database_filename))
}

/// dlt state root for a connector (`state_root/connectors/<name>/dlt_state`).
pub fn connector_dlt_state_root(manifest: &StoreManifest, connector: &ConnectorSpec) -> PathBuf {
    manifest
        .state_root
        .join("connectors")
        .join(&connector.name)
        .join("dlt_state")
}

/// Exact `archway_runtime_cli_config` v1 document for one connector (Python
/// `build_runtime_config_dict`), key order preserved.
pub fn build_runtime_config(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    first_run: bool,
) -> Result<Value, ManifestError> {
    let db_path = connector_db_path(manifest, connector)?;
    let base = manifest.state_root.join("connectors").join(&connector.name);
    Ok(json!({
        "version": 1,
        "provider": connector.provider,
        "consumer_id": connector.consumer_id,
        "account_id": connector.account_id,
        "pipeline_name": connector.pipeline_name,
        "dataset_name": connector.dataset_name,
        "location": "local",
        "destination": {"kind": "duckdb", "database_path": db_path.to_string_lossy()},
        "state_root": base.join("dlt_state").to_string_lossy(),
        "operation_root": base.join("ops").to_string_lossy(),
        "archive_root": base.join("archive").to_string_lossy(),
        "first_run": first_run,
    }))
}
