//! Native execution of portable compiled DAGs, store views and parity checks.
#![forbid(unsafe_code)]

pub mod dag;
pub mod reconcile;
pub mod shadow_diff;
pub mod sql_guard;
pub mod store_views;
pub mod verify_contents;

pub use dag::*;
pub use reconcile::*;
pub use shadow_diff::*;
pub use store_views::*;
pub use verify_contents::*;

use archway_data_core::{refuse_symlink, refuse_symlink_components};
use archway_data_manifest::{
    ConnectorSpec, DestinationSpec, StoreManifest, ensure_destination_enabled,
};
use duckdb::{Config, Connection};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

/// Do not retain driver errors. They can include SQL, paths or customer values.
#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("invalid engine input")]
    InvalidInput,
    #[error("invalid compiled DAG")]
    InvalidDag,
    #[error("expected one read-only query")]
    InvalidSql,
    #[error("required reference environment is missing")]
    MissingReferenceEnv,
    #[error("database operation failed")]
    Database,
    #[error("ledger operation failed")]
    Ledger,
    #[error("file or lock operation failed")]
    File,
    #[error("refusing database with outstanding WAL")]
    ActiveWal,
    #[error("database changed during read-only verification")]
    Changed,
    #[error("destination is not enabled")]
    Destination,
}

macro_rules! redact_error {
    ($source:ty, $variant:ident) => {
        impl From<$source> for EngineError {
            fn from(_: $source) -> Self {
                Self::$variant
            }
        }
    };
}
redact_error!(std::io::Error, File);
redact_error!(archway_data_core::CoreError, File);
redact_error!(archway_data_ledger::LedgerError, Ledger);
redact_error!(archway_data_manifest::ManifestError, Destination);
redact_error!(duckdb::Error, Database);

fn valid_identifier(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

fn valid_catalog(name: &str) -> bool {
    valid_identifier(name)
        && !matches!(
            name.to_ascii_lowercase().as_str(),
            "memory" | "system" | "temp"
        )
}

fn catalog_name(path: &Path) -> Result<&str, EngineError> {
    path.file_name()
        .and_then(|s| s.to_str())
        .and_then(|s| s.trim_start_matches('.').split('.').next())
        .filter(|s| valid_catalog(s))
        .ok_or(EngineError::InvalidInput)
}

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn literal(path: &Path) -> Result<String, EngineError> {
    let path = path.to_str().ok_or(EngineError::InvalidInput)?;
    Ok(format!("'{}'", path.replace("'", "''")))
}

fn analytics_path(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
) -> Result<PathBuf, EngineError> {
    ensure_destination_enabled(&connector.destination)?;
    let DestinationSpec::DuckDb {
        analytics_subdir, ..
    } = &connector.destination
    else {
        return Err(EngineError::Destination);
    };
    let filename = &connector
        .transform
        .as_ref()
        .ok_or(EngineError::InvalidInput)?
        .analytics_database_filename;
    if !valid_identifier(analytics_subdir) || !valid_identifier(filename) {
        return Err(EngineError::InvalidInput);
    }
    Ok(manifest.work_root.join(analytics_subdir).join(filename))
}

fn wal_path(path: &Path) -> PathBuf {
    let mut wal = path.as_os_str().to_owned();
    wal.push(".wal");
    wal.into()
}

fn check_source(path: &Path) -> Result<(), EngineError> {
    refuse_symlink_components(path)?;
    let wal = wal_path(path);
    refuse_symlink(&wal)?;
    if !path.is_file() || (wal.try_exists()? && !wal.is_file()) {
        return Err(EngineError::InvalidInput);
    }
    Ok(())
}

fn check_target(path: &Path) -> Result<(), EngineError> {
    refuse_symlink_components(path)?;
    if path.try_exists()? && !path.is_file() {
        return Err(EngineError::InvalidInput);
    }
    let wal = wal_path(path);
    refuse_symlink(&wal)?;
    if wal.try_exists()? {
        return Err(EngineError::ActiveWal);
    }
    Ok(())
}

/// On-disk format for every database this engine writes. SP1 Python `archway-sync` pins
/// duckdb 1.4.x, which reads storage versions 64..=67 only; without this the bundled
/// DuckDB writes its newest format and Python cannot open the analytics or store files.
pub const STORAGE_COMPATIBILITY_VERSION: &str = "v1.4.0";

/// How [`stage_database_with`] builds the staged file.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StageOptions {
    /// DuckDB worker threads for the staging connection.
    pub threads: usize,
    /// Run `build` inside one `BEGIN TRANSACTION ... COMMIT` (one WAL commit before the
    /// final `CHECKPOINT`) instead of one auto-committed transaction per statement.
    pub single_transaction: bool,
}

/// Default DuckDB thread count for staged builds: `min(4, available_parallelism)`.
pub fn default_stage_threads() -> usize {
    std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .clamp(1, 4)
}

/// Build `target` in a private staging directory and atomically rename it into place.
///
/// `setup` runs on the staged connection outside any explicit transaction (`ATTACH`,
/// `SET`); `build` creates every relation. With `single_transaction`, `build` runs inside
/// one explicit transaction that is rolled back on any error, so a failed build never
/// reaches the rename and the published file is untouched either way.
///
/// Caller holds the operation lock through the last WAL check and rename.
pub(crate) fn stage_database_with(
    target: &Path,
    options: StageOptions,
    setup: impl FnOnce(&Connection) -> Result<(), EngineError>,
    build: impl FnOnce(&Connection) -> Result<(), EngineError>,
) -> Result<(), EngineError> {
    stage_database_prepublish(target, options, setup, build, |_| Ok(()))
}

/// [`stage_database_with`] plus `prepublish`, which runs on the closed, checkpointed
/// staged file immediately before the atomic `rename` onto `target`. The rename is the
/// sole commit point: an error from `prepublish` (or anything before it) leaves the
/// published file untouched, and nothing fallible runs after the rename.
pub(crate) fn stage_database_prepublish(
    target: &Path,
    options: StageOptions,
    setup: impl FnOnce(&Connection) -> Result<(), EngineError>,
    build: impl FnOnce(&Connection) -> Result<(), EngineError>,
    prepublish: impl FnOnce(&Path) -> Result<(), EngineError>,
) -> Result<(), EngineError> {
    check_target(target)?;
    let parent = target.parent().ok_or(EngineError::InvalidInput)?;
    let dir = tempfile::Builder::new()
        .prefix(".archway-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(parent)?;
    // Keep the catalog name stable for fully qualified references in persistent views.
    let staged = dir
        .path()
        .join(target.file_name().ok_or(EngineError::InvalidInput)?);
    let threads = i64::try_from(options.threads.max(1)).map_err(|_| EngineError::InvalidInput)?;
    let config = Config::default()
        .threads(threads)?
        .with("autoinstall_known_extensions", "false")?
        .with("autoload_known_extensions", "false")?
        .with("allow_persistent_secrets", "false")?
        .with(
            "storage_compatibility_version",
            STORAGE_COMPATIBILITY_VERSION,
        )?;
    let con = Connection::open_with_flags(&staged, config)?;
    fs::set_permissions(&staged, fs::Permissions::from_mode(0o600))?;
    setup(&con)?;
    if options.single_transaction {
        con.execute_batch("BEGIN TRANSACTION")?;
        match build(&con) {
            Ok(()) => con.execute_batch("COMMIT")?,
            Err(error) => {
                // The staged directory is discarded on return; roll back regardless.
                let _ = con.execute_batch("ROLLBACK");
                return Err(error);
            }
        }
    } else {
        build(&con)?;
    }
    con.execute_batch("CHECKPOINT")?;
    con.close().map_err(|_| EngineError::Database)?;
    check_target(&staged)?;
    fs::set_permissions(&staged, fs::Permissions::from_mode(0o600))?;
    prepublish(&staged)?;
    check_target(target)?;
    fs::rename(staged, target)?;
    Ok(())
}
