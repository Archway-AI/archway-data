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
    drop(db);
    protect()?;
    result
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
        self.env_names()
            .into_iter()
            .chain(self.optional_env_names())
    }

    /// Copy only nonblank credentials declared by this source for sync or probe.
    pub fn scoped_env(&self, env: &HashMap<String, String>) -> BTreeMap<String, String> {
        self.credential_names()
            .filter_map(|key| {
                env.get(key)
                    .filter(|value| !value.trim().is_empty())
                    .map(|value| (key.to_owned(), value.clone()))
            })
            .collect()
    }
}

/// Test-only loopback HTTP requires an explicit operator opt-in outside the manifest.
pub fn rest_options(env: &HashMap<String, String>) -> ExecutionOptions {
    ExecutionOptions {
        allow_loopback_http: env
            .get("ARCHWAY_ALLOW_LOOPBACK_HTTP")
            .is_some_and(|v| v == "1"),
        ..ExecutionOptions::default()
    }
}

/// Include credentials referenced only in a native spec when scrubbing output.
/// Invalid specs still fail at the point of use without echoing their contents.
pub fn source_and_manifest_secrets(manifest: &StoreManifest) -> BTreeSet<String> {
    let mut names: BTreeSet<_> = manifest.secret_env_names().into_iter().collect();
    for connector in &manifest.connectors {
        if let Ok(Some(source)) = NativeSpec::load(connector) {
            names.extend(source.credential_names().map(str::to_owned));
        }
    }
    names
}
