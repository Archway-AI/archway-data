//! Declarative source configuration. The MySQL database default resolves at connection time.
use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::SqlSourceError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SqlEngine {
    Postgres,
    Mysql,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SqlWriteDisposition {
    Merge,
    Append,
    Replace,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SqlTableSpec {
    #[serde(
        default,
        skip_serializing_if = "String::is_empty",
        deserialize_with = "explicit_schema"
    )]
    pub schema: String,
    pub table: String,
    pub target_table: Option<String>,
    #[serde(default)]
    pub primary_key: Vec<String>,
    pub cursor_column: Option<String>,
    pub write_disposition: SqlWriteDisposition,
    #[serde(default = "batch_default")]
    pub batch_rows: usize,
    pub max_rows: Option<u64>,
    #[serde(default)]
    pub exclude_columns: Vec<String>,
}

fn explicit_schema<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let schema = String::deserialize(d)?;
    ident(&schema).map_err(serde::de::Error::custom)?;
    Ok(schema)
}

impl SqlTableSpec {
    pub fn target(&self) -> &str {
        self.target_table.as_deref().unwrap_or(&self.table)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SqlSourceSpec {
    pub schema: String,
    pub name: String,
    pub engine: SqlEngine,
    pub dsn_env: String,
    #[serde(default = "readonly_default")]
    pub require_readonly: bool,
    #[serde(default = "connect_default")]
    pub connect_timeout_secs: u64,
    #[serde(default = "query_default")]
    pub query_timeout_secs: u64,
    pub tables: Vec<SqlTableSpec>,
}

fn readonly_default() -> bool {
    true
}
fn connect_default() -> u64 {
    15
}
fn query_default() -> u64 {
    600
}
fn batch_default() -> usize {
    50_000
}

pub(crate) fn ident(name: &str) -> Result<(), SqlSourceError> {
    if name.len() <= 63
        && name
            .as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        Ok(())
    } else {
        Err(SqlSourceError::InvalidSpec)
    }
}

pub(crate) fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn reserved_table(name: &str) -> bool {
    [
        "_archway_sql_state",
        "_archway_cdc_checkpoints",
        "_archway_cdc_state",
    ]
    .iter()
    .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

pub(crate) fn reserved_schema(name: &str) -> bool {
    ["temp", "system", "pg_catalog", "information_schema"]
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

fn distinct_names(names: &[String]) -> Result<(), SqlSourceError> {
    let mut seen = HashSet::new();
    for name in names {
        ident(name)?;
        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(SqlSourceError::InvalidSpec);
        }
    }
    Ok(())
}

impl SqlSourceSpec {
    /// Check user-controlled names and limits before opening a source or target transaction.
    pub fn validate(&self) -> Result<(), SqlSourceError> {
        if self.schema != "archway.sql-source/1"
            || self.name.len() > 64
            || !self
                .name
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            || !self
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            || archway_data_core::validate_env_var_name(&self.dsn_env).is_err()
            || !(1..=120).contains(&self.connect_timeout_secs)
            || !(1..=7200).contains(&self.query_timeout_secs)
            || self.tables.is_empty()
        {
            return Err(SqlSourceError::InvalidSpec);
        }

        validate_tables(&self.tables)
    }
}

pub(crate) fn validate_tables(tables: &[SqlTableSpec]) -> Result<(), SqlSourceError> {
    let mut targets = HashSet::new();
    for table in tables {
        if !table.schema.is_empty() {
            ident(&table.schema)?;
        }
        ident(&table.table)?;
        ident(table.target())?;
        let target = table.target().to_ascii_lowercase();
        if reserved_table(&target)
            || !targets.insert(target)
            || !(1..=1_000_000).contains(&table.batch_rows)
            || (table.write_disposition == SqlWriteDisposition::Merge
                && table.primary_key.is_empty())
        {
            return Err(SqlSourceError::InvalidSpec);
        }
        distinct_names(&table.primary_key)?;
        distinct_names(&table.exclude_columns)?;
        for col in table.primary_key.iter().chain(table.cursor_column.iter()) {
            ident(col)?;
            if table
                .exclude_columns
                .iter()
                .any(|s| s.eq_ignore_ascii_case(col))
            {
                return Err(SqlSourceError::InvalidSpec);
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CdcSnapshotMode {
    Never,
    #[default]
    InitialIfNoLsn,
    Always,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PgCdcSpec {
    pub dsn_env: String,
    pub slot_name: String,
    pub publication_name: String,
    pub tables: Vec<SqlTableSpec>,
    #[serde(default = "lag_default")]
    pub max_wal_lag_bytes: u64,
    #[serde(default = "status_default")]
    pub status_interval_ms: u64,
    pub max_transactions: Option<usize>,
    #[serde(default = "idle_default")]
    pub idle_timeout_ms: u64,
    #[serde(default)]
    pub snapshot_mode: CdcSnapshotMode,
    #[serde(default)]
    pub allow_loopback_plaintext: bool,
    #[serde(default = "readonly_default")]
    pub require_readonly_role: bool,
}

fn lag_default() -> u64 {
    512 << 20
}
fn status_default() -> u64 {
    10_000
}
fn idle_default() -> u64 {
    5_000
}

impl PgCdcSpec {
    pub fn validate(&self) -> Result<(), SqlSourceError> {
        for name in [&self.slot_name, &self.publication_name] {
            ident(name)?;
            if name.bytes().any(|b| b.is_ascii_uppercase()) {
                return Err(SqlSourceError::InvalidSpec);
            }
        }
        if archway_data_core::validate_env_var_name(&self.dsn_env).is_err()
            || !(1 << 20..=64 << 30).contains(&self.max_wal_lag_bytes)
            || !(100..=60_000).contains(&self.status_interval_ms)
            || !(50..=300_000).contains(&self.idle_timeout_ms)
            || self
                .max_transactions
                .is_some_and(|n| !(1..=1_000_000).contains(&n))
            || !(1..=1024).contains(&self.tables.len())
        {
            return Err(SqlSourceError::InvalidSpec);
        }
        validate_tables(&self.tables)?;
        let mut sources = HashSet::new();
        for table in &self.tables {
            let schema = if table.schema.is_empty() {
                "public"
            } else {
                &table.schema
            };
            if !sources.insert((schema, &table.table))
                || table.max_rows.is_some()
                || table.exclude_columns.len() > 1600
                || table.primary_key.len() > 32
            {
                return Err(SqlSourceError::InvalidSpec);
            }
        }
        Ok(())
    }
}
