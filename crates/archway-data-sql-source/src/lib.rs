//! Native SQL snapshots and PostgreSQL logical replication into DuckDB.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::Path;

use archway_data_core::{scrub_str, secret_variants};
use duckdb::{Config, Connection};
use serde::Serialize;
use thiserror::Error;
use url::Url;

pub mod cdc;
mod load;
mod mysql;
mod pg_wire;
pub mod pgoutput;
pub mod replication;
pub use replication::{
    CdcSnapshotMode, PgCdcReceipt, PgCdcSpec, PgWireReplicationStream, WalLagGuard, sync_pg_cdc,
};
mod postgres;
pub mod spec;

use load::{Column, TableLoad, select_columns};
pub use spec::{SqlEngine, SqlSourceSpec, SqlTableSpec, SqlWriteDisposition};
use spec::{ident, quote};

/// Diagnostics are categorical. Database servers and drivers can echo credentials or row values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum SqlSourceError {
    #[error("invalid SQL source specification or column selection")]
    InvalidSpec,
    #[error("missing or invalid SQL connection settings")]
    InvalidDsn,
    #[error("source read-only posture could not be verified")]
    NotReadOnly,
    #[error("invalid or unsupported source protocol data")]
    Protocol,
    #[error("SQL source operation failed")]
    Source,
    #[error("SQL source operation timed out")]
    Timeout,
    #[error("DuckDB load failed")]
    Destination,
    #[error("staging file operation failed")]
    Io,
    #[error("row limit prevents advancing the cursor")]
    CursorStalled,
    #[error("replication slot and DuckDB checkpoint are inconsistent")]
    CheckpointMismatch,
    #[error("WAL lag of {lag_bytes} bytes exceeds the limit of {limit_bytes} bytes")]
    WalLagExceeded { lag_bytes: u64, limit_bytes: u64 },
}

impl From<duckdb::Error> for SqlSourceError {
    fn from(_: duckdb::Error) -> Self {
        Self::Destination
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TableReceipt {
    pub table: String,
    pub target_table: String,
    pub rows_extracted: u64,
    pub bytes_read: u64,
    pub wall_ms: u64,
    pub rows_per_second: f64,
    pub cursor_before: Option<String>,
    pub cursor_after: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SqlSyncReceipt {
    pub name: String,
    pub tables: Vec<TableReceipt>,
}

/// Pin durable tables to the active catalog even if a temporary table shadows their name.
pub(crate) fn current_catalog(db: &Connection) -> Result<String, SqlSourceError> {
    let catalog: String = db.query_row("SELECT current_database()", [], |row| row.get(0))?;
    if ["temp", "system"]
        .iter()
        .any(|s| catalog.eq_ignore_ascii_case(s))
    {
        return Err(SqlSourceError::Destination);
    }
    Ok(quote(&catalog))
}

// Preserve URL userinfo and path semantics: a literal plus sign is not a space.
pub(crate) fn url_component(encoded: &str) -> Result<String, SqlSourceError> {
    let mut raw = Vec::with_capacity(encoded.len());
    let mut bytes = encoded.bytes();
    while let Some(b) = bytes.next() {
        let value = if b == b'%' {
            let mut digit = || {
                bytes
                    .next()
                    .and_then(|c| char::from(c).to_digit(16))
                    .ok_or(SqlSourceError::InvalidDsn)
            };
            (digit()? * 16 + digit()?) as u8
        } else {
            b
        };
        if value == 0 {
            return Err(SqlSourceError::InvalidDsn);
        }
        raw.push(value);
    }
    String::from_utf8(raw).map_err(|_| SqlSourceError::InvalidDsn)
}

fn redactions(raw: &str, url: &Url) -> Result<Vec<String>, SqlSourceError> {
    let mut values = secret_variants(raw);
    for encoded in [Some(url.username()), url.password()]
        .into_iter()
        .flatten()
        .filter(|v| !v.is_empty())
    {
        let decoded = url_component(encoded)?;
        for component in [encoded, decoded.as_str()] {
            values.insert(component.to_owned());
            values.extend(secret_variants(component));
        }
    }
    Ok(values.into_iter().collect())
}

fn resolve<'a>(
    spec: &SqlSourceSpec,
    env: &'a BTreeMap<String, String>,
) -> Result<(SqlSourceSpec, &'a str, Vec<String>), SqlSourceError> {
    spec.validate()?;
    let dsn = env.get(&spec.dsn_env).ok_or(SqlSourceError::InvalidDsn)?;
    if dsn.len() > 16_384 || dsn.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(SqlSourceError::InvalidDsn);
    }
    let url = Url::parse(dsn).map_err(|_| SqlSourceError::InvalidDsn)?;
    let mut resolved = spec.clone();
    for table in &mut resolved.tables {
        if table.schema.is_empty() {
            let schema = match spec.engine {
                SqlEngine::Postgres => "public".to_owned(),
                SqlEngine::Mysql => url_component(
                    url.path()
                        .strip_prefix('/')
                        .ok_or(SqlSourceError::InvalidDsn)?,
                )?,
            };
            ident(&schema)?;
            table.schema = schema;
        }
    }
    Ok((resolved, dsn, redactions(dsn, &url)?))
}

/// Authenticate and audit the session and grants without reading rows or opening DuckDB.
/// A probe always performs the audit, even if the caller disabled it for extraction.
pub async fn probe(
    spec: &SqlSourceSpec,
    env: &BTreeMap<String, String>,
) -> Result<(), SqlSourceError> {
    let (mut resolved, dsn, _) = resolve(spec, env)?;
    resolved.require_readonly = true;
    match resolved.engine {
        SqlEngine::Postgres => postgres::probe(&resolved, dsn).await,
        SqlEngine::Mysql => mysql::probe(&resolved, dsn).await,
    }
}

/// Load into a private DuckDB file under the caller's operation lock.
/// PostgreSQL COPY can only read CSV files inside this invocation's staging directory.
pub async fn sync_to_path(
    spec: &SqlSourceSpec,
    env: &BTreeMap<String, String>,
    path: &Path,
    dataset: &str,
) -> Result<SqlSyncReceipt, SqlSourceError> {
    spec.validate()?;
    if !spec.require_readonly {
        return Err(SqlSourceError::NotReadOnly);
    }
    let protect = || {
        archway_data_core::fs_safe::protect_duckdb_files(path)
            .map_err(|_| SqlSourceError::Destination)
    };
    protect()?;
    let staging = tempfile::tempdir().map_err(|_| SqlSourceError::Io)?;
    let staging_root = std::fs::canonicalize(staging.path()).map_err(|_| SqlSourceError::Io)?;
    let directory = staging_root.to_str().ok_or(SqlSourceError::Io)?;
    let config = Config::default()
        .threads(1)?
        .enable_autoload_extension(false)?
        .with("autoinstall_known_extensions", "false")?
        .with("allow_persistent_secrets", "false")?
        .with("storage_compatibility_version", "v1.4.0")?;
    let mut db = Connection::open_with_flags(path, config)?;
    protect()?;
    if spec.engine == SqlEngine::Postgres {
        db.execute_batch(&format!(
            "SET allowed_directories = ['{}']",
            directory.replace('\'', "''")
        ))?;
    }
    db.execute_batch("SET enable_external_access = false; SET lock_configuration = true;")?;
    let result = sync_in(spec, env, &mut db, dataset, &staging_root).await;
    let checkpoint = db.execute_batch("CHECKPOINT;");
    let close = db.close().map_err(|(_, error)| error);
    protect()?;
    let receipt = result?;
    checkpoint?;
    close?;
    Ok(receipt)
}

/// Extract each table in its own DuckDB transaction. Retrying a merge re-reads the watermark.
pub async fn sync(
    spec: &SqlSourceSpec,
    env: &BTreeMap<String, String>,
    db: &mut Connection,
    dataset: &str,
) -> Result<SqlSyncReceipt, SqlSourceError> {
    let temp_dir = std::env::temp_dir();
    let staging_root = std::fs::canonicalize(&temp_dir).unwrap_or(temp_dir);
    sync_in(spec, env, db, dataset, &staging_root).await
}

async fn sync_in(
    spec: &SqlSourceSpec,
    env: &BTreeMap<String, String>,
    db: &mut Connection,
    dataset: &str,
    staging: &Path,
) -> Result<SqlSyncReceipt, SqlSourceError> {
    ident(dataset)?;
    if spec::reserved_schema(dataset) {
        return Err(SqlSourceError::InvalidSpec);
    }

    let (resolved, dsn, secrets) = resolve(spec, env)?;
    let mut tables = match spec.engine {
        SqlEngine::Postgres => postgres::run(&resolved, dsn, db, dataset, staging).await?,
        SqlEngine::Mysql => mysql::run(&resolved, dsn, db, dataset).await?,
    };
    for receipt in &mut tables {
        receipt.table = scrub_str(&receipt.table, &secrets);
        receipt.target_table = scrub_str(&receipt.target_table, &secrets);
        for cursor in [&mut receipt.cursor_before, &mut receipt.cursor_after]
            .into_iter()
            .flatten()
        {
            *cursor = scrub_str(cursor, &secrets);
        }
    }
    Ok(SqlSyncReceipt {
        name: scrub_str(&spec.name, &secrets),
        tables,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_raw_decoded_and_encoded_credentials_including_short_values() {
        let dsn = "postgres://reader:%2B+@localhost/local";
        let secrets = redactions(dsn, &Url::parse(dsn).unwrap()).unwrap();
        assert_eq!(
            scrub_str("++ %2B+ reader", &secrets),
            "[REDACTED] [REDACTED] [REDACTED]"
        );
        assert_eq!(scrub_str(dsn, &secrets), "[REDACTED]");
        for malformed in ["a%", "a%0", "%XX", "%00", "%F0"] {
            assert_eq!(url_component(malformed), Err(SqlSourceError::InvalidDsn));
        }
    }
}
