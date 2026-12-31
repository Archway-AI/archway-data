//! Optional observations. Create these tables only on first write so opening a
//! Python v2 ledger preserves its exact schema.

use std::collections::BTreeMap;

use archway_data_manifest::SchemaDriftPolicy;
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{OptionalExtension, Row, params};
use serde::{Deserialize, Serialize};

use crate::{LedgerError, SyncLedger};

const TELEMETRY_SQL: &str = "
CREATE TABLE IF NOT EXISTS connector_telemetry (
    connector_name TEXT NOT NULL,
    run_id TEXT NOT NULL,
    rows_loaded INTEGER NOT NULL,
    total_rows INTEGER NOT NULL,
    bytes_written INTEGER NOT NULL,
    db_file_bytes INTEGER NOT NULL,
    worker_reused INTEGER,
    recorded_at_utc TEXT NOT NULL,
    PRIMARY KEY (connector_name, run_id)
);
CREATE INDEX IF NOT EXISTS connector_telemetry_time
ON connector_telemetry (connector_name, recorded_at_utc);
";

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS schema_snapshots (
    connector_name TEXT PRIMARY KEY,
    columns_json TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    evolved INTEGER NOT NULL DEFAULT 0,
    warned INTEGER NOT NULL DEFAULT 0,
    frozen INTEGER NOT NULL DEFAULT 0
);
";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConnectorTelemetry {
    pub connector_name: String,
    pub run_id: String,
    pub rows_loaded: u64,
    pub total_rows: u64,
    pub bytes_written: u64,
    pub db_file_bytes: u64,
    /// None when the run did not use the pool.
    pub worker_reused: Option<bool>,
    pub recorded_at_utc: String,
}

fn u64_to_sql(value: u64) -> Result<i64, LedgerError> {
    i64::try_from(value)
        .map_err(|_| LedgerError::InvalidArgument("telemetry counter exceeds i64::MAX".into()))
}

fn get_u64<I: rusqlite::RowIndex>(row: &Row<'_>, idx: I) -> rusqlite::Result<u64> {
    let value: i64 = row.get(idx)?;
    u64::try_from(value).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Integer,
            Box::new(rusqlite::types::FromSqlError::OutOfRange(value)),
        )
    })
}

fn read_telemetry(row: &Row<'_>) -> rusqlite::Result<ConnectorTelemetry> {
    Ok(ConnectorTelemetry {
        connector_name: row.get("connector_name")?,
        run_id: row.get("run_id")?,
        rows_loaded: get_u64(row, "rows_loaded")?,
        total_rows: get_u64(row, "total_rows")?,
        bytes_written: get_u64(row, "bytes_written")?,
        db_file_bytes: get_u64(row, "db_file_bytes")?,
        worker_reused: row.get("worker_reused")?,
        recorded_at_utc: row.get("recorded_at_utc")?,
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct DriftCounts {
    pub evolved: u64,
    pub warned: u64,
    pub frozen: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TelemetryMetrics {
    pub latest: BTreeMap<String, ConnectorTelemetry>,
    pub workers_reused: u64,
    pub cold_spawns: u64,
    pub drift: BTreeMap<String, DriftCounts>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnFingerprint {
    pub schema: String,
    pub table: String,
    pub column_name: String,
    pub data_type: String,
    pub is_nullable: bool,
}

/// A type or nullability change to the same fully qualified column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ColumnTypeChange {
    pub before: ColumnFingerprint,
    pub after: ColumnFingerprint,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize)]
pub struct SchemaDiff {
    pub added_columns: Vec<ColumnFingerprint>,
    pub removed_columns: Vec<ColumnFingerprint>,
    pub type_changed_columns: Vec<ColumnTypeChange>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SchemaDriftOutcome {
    Clean,
    Evolved { diff: SchemaDiff },
    Warned { diff: SchemaDiff },
    FrozenViolation { diff: SchemaDiff },
}

type Columns<'a> = BTreeMap<(&'a str, &'a str, &'a str), &'a ColumnFingerprint>;

fn index_columns(columns: &[ColumnFingerprint]) -> Result<Columns<'_>, LedgerError> {
    let mut by_name = BTreeMap::new();
    for column in columns {
        let key = (
            column.schema.as_str(),
            column.table.as_str(),
            column.column_name.as_str(),
        );
        if by_name.insert(key, column).is_some() {
            return Err(LedgerError::InvalidArgument(
                "duplicate column fingerprint".into(),
            ));
        }
    }
    Ok(by_name)
}

fn schema_diff(previous: Columns<'_>, current: Columns<'_>) -> SchemaDiff {
    let mut diff = SchemaDiff::default();
    for (name, &column) in &current {
        match previous.get(name) {
            None => diff.added_columns.push(column.clone()),
            Some(&old) if old != column => diff.type_changed_columns.push(ColumnTypeChange {
                before: old.clone(),
                after: column.clone(),
            }),
            Some(_) => {}
        }
    }
    for (name, column) in previous {
        if !current.contains_key(&name) {
            diff.removed_columns.push(column.clone());
        }
    }
    diff
}

impl SyncLedger {
    /// Record one observation per connector and run. Replays do not increment
    /// counters. Ties in observation time use insertion order. Call after
    /// `record_sync_result` to backfill net growth only when the worker
    /// omitted its row count.
    #[allow(clippy::too_many_arguments)]
    pub fn record_telemetry(
        &self,
        connector_name: &str,
        run_id: &str,
        rows_loaded: u64,
        total_rows: u64,
        bytes_written: u64,
        db_file_bytes: u64,
        worker_reused: impl Into<Option<bool>>,
        recorded_at_utc: DateTime<Utc>,
    ) -> Result<(), LedgerError> {
        let rows_loaded = u64_to_sql(rows_loaded)?;
        let total_rows = u64_to_sql(total_rows)?;
        let bytes_written = u64_to_sql(bytes_written)?;
        let db_file_bytes = u64_to_sql(db_file_bytes)?;
        self.write_txn(|con| {
            con.execute_batch(TELEMETRY_SQL)?;
            let inserted = con.execute(
                "INSERT INTO connector_telemetry
                 (connector_name, run_id, rows_loaded, total_rows, bytes_written,
                  db_file_bytes, worker_reused, recorded_at_utc)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT(connector_name, run_id) DO NOTHING",
                params![
                    connector_name,
                    run_id,
                    rows_loaded,
                    total_rows,
                    bytes_written,
                    db_file_bytes,
                    worker_reused.into(),
                    recorded_at_utc.to_rfc3339_opts(SecondsFormat::Nanos, true)
                ],
            )?;
            if inserted != 0 {
                con.execute(
                    "UPDATE connector_state SET last_rows_loaded = COALESCE(last_rows_loaded, ?1)
                     WHERE connector_name = ?2",
                    params![rows_loaded, connector_name],
                )?;
            }
            Ok(())
        })
    }

    /// Missing ledgers and v2 ledgers without observations return None.
    pub fn latest_telemetry(
        &self,
        connector_name: &str,
    ) -> Result<Option<ConnectorTelemetry>, LedgerError> {
        self.read(|con| {
            if !con.table_exists(Some("main"), "connector_telemetry")? {
                return Ok(None);
            }
            Ok(con
                .query_row(
                    "SELECT * FROM connector_telemetry WHERE connector_name = ?
                 ORDER BY recorded_at_utc DESC, rowid DESC LIMIT 1",
                    [connector_name],
                    read_telemetry,
                )
                .optional()?)
        })
        .map(Option::flatten)
    }

    /// Read connector gauges and persistent event counts under one ledger lock.
    pub fn telemetry_metrics(&self) -> Result<TelemetryMetrics, LedgerError> {
        self.read(|con| {
            let mut metrics = TelemetryMetrics::default();
            if con.table_exists(Some("main"), "connector_telemetry")? {
                let mut stmt = con.prepare(
                    "SELECT t.*, totals.reused, totals.cold FROM (
                         SELECT connector_name, count(*) FILTER (WHERE worker_reused = 1) reused,
                                count(*) FILTER (WHERE worker_reused = 0) cold
                         FROM connector_telemetry GROUP BY connector_name
                     ) totals JOIN connector_telemetry t ON t.rowid = (
                         SELECT rowid FROM connector_telemetry WHERE connector_name = totals.connector_name
                         ORDER BY recorded_at_utc DESC, rowid DESC LIMIT 1
                     )",
                )?;
                let mut rows = stmt.query([])?;
                while let Some(row) = rows.next()? {
                    let latest = read_telemetry(row)?;
                    metrics.workers_reused += get_u64(row, "reused")?;
                    metrics.cold_spawns += get_u64(row, "cold")?;
                    metrics.latest.insert(latest.connector_name.clone(), latest);
                }
            }
            if con.table_exists(Some("main"), "schema_snapshots")? {
                let mut stmt = con.prepare("SELECT connector_name, evolved, warned, frozen FROM schema_snapshots")?;
                let mut rows = stmt.query([])?;
                while let Some(row) = rows.next()? {
                    metrics.drift.insert(row.get(0)?, DriftCounts {
                        evolved: get_u64(row, 1)?,
                        warned: get_u64(row, 2)?,
                        frozen: get_u64(row, 3)?,
                    });
                }
            }
            Ok(metrics)
        }).map(Option::unwrap_or_default)
    }

    /// The first observation establishes the baseline for every policy, including
    /// Freeze. Compare and update atomically so two runs cannot miss each other's changes.
    pub fn record_and_evaluate_schema_drift(
        &self,
        connector_name: &str,
        policy: SchemaDriftPolicy,
        current_columns: &[ColumnFingerprint],
        now_utc: DateTime<Utc>,
    ) -> Result<SchemaDriftOutcome, LedgerError> {
        let current = index_columns(current_columns)?;
        self.write_txn(|con| {
            con.execute_batch(SCHEMA_SQL)?;
            let previous: Option<String> = con.query_row(
                "SELECT columns_json FROM schema_snapshots WHERE connector_name = ?",
                [connector_name], |row| row.get(0),
            ).optional()?;
            let diff = if let Some(json) = previous {
                let columns: Vec<ColumnFingerprint> = serde_json::from_str(&json)
                    .map_err(|_| LedgerError::Integrity("invalid schema snapshot".into()))?;
                schema_diff(index_columns(&columns)?, current)
            } else {
                SchemaDiff::default()
            };
            let outcome = if diff == SchemaDiff::default() {
                SchemaDriftOutcome::Clean
            } else {
                match policy {
                    SchemaDriftPolicy::Freeze => {
                        con.execute(
                            "UPDATE schema_snapshots SET frozen = frozen + 1 WHERE connector_name = ?",
                            [connector_name],
                        )?;
                        return Ok(SchemaDriftOutcome::FrozenViolation { diff });
                    }
                    SchemaDriftPolicy::Evolve => SchemaDriftOutcome::Evolved { diff },
                    SchemaDriftPolicy::Warn => SchemaDriftOutcome::Warned { diff },
                }
            };
            let json = serde_json::to_string(current_columns)
                .map_err(|_| LedgerError::InvalidArgument("invalid column fingerprints".into()))?;
            con.execute(
                "INSERT INTO schema_snapshots (connector_name, columns_json, recorded_at_utc)
                 VALUES (?, ?, ?)
                 ON CONFLICT(connector_name) DO UPDATE SET
                    columns_json = excluded.columns_json, recorded_at_utc = excluded.recorded_at_utc,
                    evolved = evolved + ?, warned = warned + ?",
                params![connector_name, json, now_utc.to_rfc3339_opts(SecondsFormat::Nanos, true),
                    matches!(outcome, SchemaDriftOutcome::Evolved { .. }),
                    matches!(outcome, SchemaDriftOutcome::Warned { .. })],
            )?;
            Ok(outcome)
        })
    }
}
