use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use archway_data_core::{read_regular_file_bounded, refuse_symlink_components};
use archway_data_manifest::{ConnectorKind, ConnectorSpec, StoreManifest, parse_strict_json};
use archway_data_rest::{ExecutionOptions, RestSourceSpec};
use archway_data_sql_source::{
    CdcSnapshotMode, PgCdcReceipt, PgCdcSpec, SqlSourceError, SqlSourceSpec, sync_pg_cdc,
};
use duckdb::{Config, Connection};

use crate::OpsError;

const MAX_SOURCE_SPEC_BYTES: usize = 256 * 1024;

/// Run a CDC tick under the caller's exclusive DuckDB operation lock.
/// For snapshots, the caller must direct tempfile to the same private staging directory.
pub async fn sync_pg_cdc_to_path(
    spec: &PgCdcSpec,
    env: &BTreeMap<String, String>,
    path: &Path,
    dataset: &str,
    staging: Option<&Path>,
) -> Result<PgCdcReceipt, SqlSourceError> {
    let protect = || {
        archway_data_core::fs_safe::protect_duckdb_files(path)
            .map_err(|_| SqlSourceError::Destination)
    };
    protect()?;
    let config = Config::default()
        .threads(1)?
        .enable_autoload_extension(false)?
        .with("autoinstall_known_extensions", "false")?
        .with("allow_persistent_secrets", "false")?
        .with("storage_compatibility_version", "v1.4.0")?;
    let mut db = Connection::open_with_flags(path, config)?;
    protect()?;
    if spec.snapshot_mode != CdcSnapshotMode::Never {
        let temp = staging
            .ok_or(SqlSourceError::Io)?
            .canonicalize()
            .map_err(|_| SqlSourceError::Io)?;
        let metadata = temp.metadata().map_err(|_| SqlSourceError::Io)?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(SqlSourceError::Io);
        }
        let dir = temp.to_str().ok_or(SqlSourceError::Io)?;
        db.execute_batch(&format!(
            "SET allowed_directories = ['{}']",
            dir.replace('\'', "''")
        ))?;
    }
    db.execute_batch("SET enable_external_access = false; SET lock_configuration = true;")?;
    let result = sync_pg_cdc(spec, env, &mut db, dataset).await;
    let checkpoint = db.execute_batch("CHECKPOINT;");
    let close = db.close().map_err(|(_, error)| error);
    protect()?;
    let receipt = result?;
    checkpoint?;
    close?;
    Ok(receipt)
}

/// Parsed and validated source settings shared by doctor, connect and sync.
pub enum NativeSpec {
    Rest(Box<RestSourceSpec>),
    Sql(SqlSourceSpec),
}

impl NativeSpec {
    /// Return None for Python connectors. Never echo spec contents in a diagnostic.
    pub fn load(conn: &ConnectorSpec) -> Result<Option<Self>, OpsError> {
        if !conn.kind.is_native() {
            return Ok(None);
        }
        let invalid =
            || OpsError::InvalidArgument(format!("invalid source spec for {}", conn.name));
        let path = conn.spec_path.as_deref().ok_or_else(invalid)?;
        refuse_symlink_components(path).map_err(|_| invalid())?;
        let bytes =
            read_regular_file_bounded(path, MAX_SOURCE_SPEC_BYTES).map_err(|_| invalid())?;
        let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
        let doc = parse_strict_json(text).map_err(|_| invalid())?;
        let source = match conn.kind {
            ConnectorKind::RestSource => {
                let spec: RestSourceSpec = serde_json::from_value(doc).map_err(|_| invalid())?;
                spec.validate().map_err(|_| invalid())?;
                Self::Rest(Box::new(spec))
            }
            ConnectorKind::SqlSource => {
                let spec: SqlSourceSpec = serde_json::from_value(doc).map_err(|_| invalid())?;
                spec.validate().map_err(|_| invalid())?;
                if !spec.require_readonly {
                    return Err(OpsError::InvalidArgument(
                        "SQL sources require read-only verification".into(),
                    ));
                }
                Self::Sql(spec)
            }
            _ => return Err(invalid()),
        };
        Ok(Some(source))
    }

    /// Required credential names, including those omitted from required_env.
    pub fn env_names(&self) -> Vec<&str> {
        self.secret_env_names()
    }

    pub fn required_env_names(&self) -> Vec<&str> {
        match self {
            Self::Rest(spec) => spec.required_env_names(),
            Self::Sql(spec) => vec![&spec.dsn_env],
        }
    }

    pub fn all_env_names(&self) -> Vec<&str> {
        match self {
            Self::Rest(spec) => spec.all_env_names(),
            Self::Sql(spec) => vec![&spec.dsn_env],
        }
    }

    pub fn secret_env_names(&self) -> Vec<&str> {
        match self {
            Self::Rest(spec) => spec.secret_env_names(),
            Self::Sql(spec) => vec![&spec.dsn_env],
        }
    }

    pub fn optional_env_names(&self) -> Vec<&str> {
        match self {
            Self::Rest(spec) => spec.optional_env_names(),
            Self::Sql(_) => vec![],
        }
    }

    fn credential_names(&self) -> impl Iterator<Item = &str> {
        self.secret_env_names()
            .into_iter()
            .chain(self.optional_env_names())
    }

    /// Native REST settings from the operator environment, refusing an invalid
    /// `ARCHWAY_REST_MAX_ASYNC_DOWNLOAD_BYTES` (1 MiB to 16 GiB) with a clear error.
    pub fn checked_rest_options(
        env: &HashMap<String, String>,
    ) -> Result<ExecutionOptions, OpsError> {
        try_rest_options(env)
    }

    /// Copy nonblank credentials and variables declared by this source for sync or probe.
    pub fn scoped_env(&self, env: &HashMap<String, String>) -> BTreeMap<String, String> {
        self.all_env_names()
            .into_iter()
            .filter_map(|key| {
                env.get(key)
                    .filter(|value| !value.trim().is_empty())
                    .map(|value| (key.to_owned(), value.clone()))
            })
            .collect()
    }
}

/// Operator override for the async-job (bulk export) download cap, in bytes.
pub(crate) const MAX_ASYNC_DOWNLOAD_ENV: &str = "ARCHWAY_REST_MAX_ASYNC_DOWNLOAD_BYTES";
const ASYNC_DOWNLOAD_BOUNDS: std::ops::RangeInclusive<u64> = (1 << 20)..=(16 << 30);

/// Apply operator settings for native REST execution. An invalid download cap falls back
/// to the default here; sync and probe paths use [`try_rest_options`] to refuse it.
pub fn rest_options(env: &HashMap<String, String>) -> ExecutionOptions {
    try_rest_options(env).unwrap_or_else(|_| {
        let mut fallback = env.clone();
        fallback.remove(MAX_ASYNC_DOWNLOAD_ENV);
        try_rest_options(&fallback).unwrap_or_default()
    })
}

/// [`rest_options`], refusing an `ARCHWAY_REST_MAX_ASYNC_DOWNLOAD_BYTES` value outside
/// 1 MiB to 16 GiB. The error names the variable, never its value.
pub(crate) fn try_rest_options(
    env: &HashMap<String, String>,
) -> Result<ExecutionOptions, OpsError> {
    let defaults = ExecutionOptions::default();
    let max_async_download_bytes = match env.get(MAX_ASYNC_DOWNLOAD_ENV) {
        None => defaults.max_async_download_bytes,
        Some(raw) => raw
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|n| ASYNC_DOWNLOAD_BOUNDS.contains(n))
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| {
                OpsError::InvalidArgument(format!(
                    "{MAX_ASYNC_DOWNLOAD_ENV} must be an integer byte count from 1048576 (1 MiB) to 17179869184 (16 GiB)"
                ))
            })?,
    };
    Ok(ExecutionOptions {
        allow_loopback_http: env
            .get("ARCHWAY_ALLOW_LOOPBACK_HTTP")
            .is_some_and(|v| v == "1"),
        checkpoint_every_pages: env
            .get("ARCHWAY_REST_CHECKPOINT_PAGES")
            .and_then(|v| v.parse().ok())
            .or(Some(50))
            .filter(|pages| *pages > 0),
        max_async_download_bytes,
        ..defaults
    })
}

/// Include credentials referenced only in a native spec when scrubbing output.
/// Invalid specs still fail at the point of use without echoing their contents.
pub fn source_and_manifest_secrets(manifest: &StoreManifest) -> BTreeSet<String> {
    manifest
        .secret_env_names_with(|connector| {
            let source = NativeSpec::load(connector).ok().flatten();
            NativeSpec::connector_secret_names(connector, source.as_ref())
        })
        .into_iter()
        .collect()
}

impl NativeSpec {
    /// [`source_and_manifest_secrets`] from specs the caller already loaded (`spec_for`
    /// returns the snapshot a run executes, `None` for a Python or unloadable source), so
    /// secret discovery never re-reads a spec file and cannot diverge from execution.
    pub fn manifest_secrets_from<'s>(
        manifest: &StoreManifest,
        spec_for: impl Fn(&ConnectorSpec) -> Option<&'s NativeSpec>,
    ) -> BTreeSet<String> {
        manifest
            .secret_env_names_with(|connector| {
                Self::connector_secret_names(connector, spec_for(connector))
            })
            .into_iter()
            .collect()
    }

    /// The credential names of one connector: its `required_env` (minus variables its
    /// spec declares public) plus every credential the spec references.
    pub fn connector_secret_names(
        connector: &ConnectorSpec,
        source: Option<&NativeSpec>,
    ) -> Vec<String> {
        let Some(source) = source else {
            return connector.required_env.clone();
        };
        let public: BTreeSet<_> = match source {
            NativeSpec::Rest(spec) => spec
                .vars
                .values()
                .filter(|var| !var.secret)
                .map(|var| var.env.as_str())
                .collect(),
            NativeSpec::Sql(_) => BTreeSet::new(),
        };
        connector
            .required_env
            .iter()
            .map(String::as_str)
            .filter(|key| !public.contains(key))
            .chain(source.credential_names())
            .map(str::to_owned)
            .collect()
    }
}
