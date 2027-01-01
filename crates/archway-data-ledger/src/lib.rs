//! Byte-compatible Rust port of the Python SP1 `archway_sync.ledger.SyncLedger`:
//! a crash-safe SQLite WAL checkpoint & schedule ledger.
//!
//! * File: `{state_root}/archway-sync-ledger.sqlite3`, `PRAGMA user_version = 2`.
//! * Identical DDL ([`SCHEMA_SQL`]) and additive v2 column upgrades ([`V2_COLUMNS`]),
//!   so Python and Rust can open, upgrade and update each other's ledgers.
//! * Every write runs under the POSIX `flock` sidecar
//!   `<db>.archway-data-runtime.lock` ([`OperationLock`]) inside `BEGIN IMMEDIATE`.
//! * The database and its `-wal`/`-shm` sidecars are kept `0600`; the state root `0700`.
//! * [`SyncLedger::open_read_only`] never creates or modifies the db, `-wal`, `-shm` or
//!   lock sidecar: it takes a shared lock only if the sidecar exists and opens
//!   `file:…?mode=ro&immutable=1` (no WAL) or `…&vfs=unix-none` + exclusive locking
//!   (live WAL, private WAL index).
#![forbid(unsafe_code)]

pub mod lease;
mod planner;
mod telemetry;

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use archway_data_core::pyfmt::{py_date_iso, py_isoformat_utc, py_json_dumps_str_list, py_quote};
use archway_data_core::{CoreError, OperationLock, refuse_symlink};
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Row, params};
use serde::Serialize;

pub use lease::{
    ConnectorLease, LeaseError, LeaseStore, PostgresControlPlaneSpec, PostgresLeaseSql,
    PostgresLeaseStore, SqliteLeaseStore, open_lease_store,
};
pub use planner::{detect_first_run, plan_backfill_chunks};
pub use telemetry::{
    ColumnFingerprint, ColumnTypeChange, ConnectorTelemetry, DriftCounts, SchemaDiff,
    SchemaDriftOutcome, TelemetryMetrics,
};

/// Ledger database filename inside `state_root`.
pub const LEDGER_FILENAME: &str = "archway-sync-ledger.sqlite3";

/// `PRAGMA user_version` written by this ledger version.
pub const LEDGER_USER_VERSION: i64 = 2;

/// Default lock timeout (Python `lock_timeout=30.0`).
pub const DEFAULT_LOCK_TIMEOUT: Duration = Duration::from_secs(30);

/// Default backfill phase name.
pub const DEFAULT_PHASE: &str = "primary";

/// Exact Python `_SCHEMA_SQL` (byte-identical so `sqlite_master.sql` matches).
pub const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS backfill_chunks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    connector_name TEXT NOT NULL,
    phase TEXT NOT NULL,
    chunk_start TEXT NOT NULL,
    chunk_end TEXT NOT NULL,
    order_index INTEGER NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error_code TEXT,
    last_load_ids_json TEXT,
    updated_at_utc TEXT NOT NULL,
    UNIQUE(connector_name, phase, chunk_start, chunk_end)
);

CREATE TABLE IF NOT EXISTS connector_state (
    connector_name TEXT PRIMARY KEY,
    last_sync_started_utc TEXT,
    last_sync_completed_utc TEXT,
    last_sync_status TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    next_due_utc TEXT,
    last_reference_sync_utc TEXT,
    last_history_cursor_date TEXT,
    last_transform_completed_utc TEXT,
    last_transform_ms INTEGER,
    last_manifest_cache_key TEXT,
    last_receipt_sha256 TEXT,
    backfill_anchor_end_date TEXT,
    initialized INTEGER NOT NULL DEFAULT 0,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_runs (
    run_id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    started_at_utc TEXT NOT NULL,
    finished_at_utc TEXT NOT NULL,
    connectors_ok INTEGER NOT NULL,
    connectors_failed INTEGER NOT NULL,
    total_wall_seconds REAL NOT NULL,
    receipt_path TEXT
);
";

/// Additive v2 columns `(table, [(column, definition)])`, in Python `_V2_COLUMNS` order.
pub const V2_COLUMNS: &[(&str, &[(&str, &str)])] = &[
    (
        "connector_state",
        &[
            ("backfill_anchor_end_date", "TEXT"),
            ("initialized", "INTEGER NOT NULL DEFAULT 0"),
            ("connector_kind", "TEXT NOT NULL DEFAULT 'archway_package'"),
            ("destination_kind", "TEXT NOT NULL DEFAULT 'duckdb'"),
            ("last_worker_wall_ms", "INTEGER"),
            ("last_rows_loaded", "INTEGER"),
            ("last_parity_status", "TEXT"),
            ("last_parity_checked_utc", "TEXT"),
            ("last_sync_ok_utc", "TEXT"),
        ],
    ),
    (
        "sync_runs",
        &[("schema_version", "INTEGER NOT NULL DEFAULT 2")],
    ),
];

/// Additive tables outside the Python schema (created with `IF NOT EXISTS`, so older
/// readers ignore them and `user_version` stays 2).
pub const EXTENSION_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS raw_generations (
    connector_name TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    generation_sha256 TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    db_bytes INTEGER NOT NULL,
    source TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL
);
";

/// Create the extension table and binding columns on first use, inside a write
/// transaction, so a freshly opened ledger keeps the exact Python `sqlite_master`.
fn ensure_extensions(con: &Connection) -> Result<(), LedgerError> {
    con.execute_batch(EXTENSION_SCHEMA_SQL)?;
    for (table, additions) in [
        ("backfill_chunks", BACKFILL_BINDING_COLUMNS),
        ("raw_generations", RAW_GENERATION_COLUMNS),
    ] {
        let columns = table_columns(con, table)?;
        for (column, definition) in additions {
            if !columns.contains(*column) {
                con.execute_batch(&format!(
                    "ALTER TABLE {table} ADD COLUMN {column} {definition}"
                ))?;
            }
        }
    }
    Ok(())
}

/// Additive `backfill_chunks` columns binding each chunk to the extraction that planned
/// it, plus the completed sub-day intervals of a bisected single-day chunk (a JSON array
/// of `[start, end)` RFC 3339 pairs). A `NULL` binding marks a chunk of unknown
/// provenance, which never counts as coverage.
pub const BACKFILL_BINDING_COLUMNS: &[(&str, &str)] = &[
    ("spec_sha256", "TEXT"),
    ("account_id", "TEXT"),
    ("completed_intervals_json", "TEXT"),
];

/// Additive `raw_generations` columns: whether the generation descends from a complete,
/// verified sync, and the account and spec it was extracted with.
pub const RAW_GENERATION_COLUMNS: &[(&str, &str)] = &[
    ("complete_sync_verified", "INTEGER NOT NULL DEFAULT 0"),
    ("account_id", "TEXT"),
    ("spec_sha256", "TEXT"),
];

/// What a backfill chunk was extracted with: the source spec digest and the account.
/// Completion rows from a different binding never count for the current extraction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackfillBinding {
    pub spec_sha256: String,
    pub account_id: String,
}

/// The raw DuckDB generation a connector's production readers should see: the file a
/// complete sync (or another verified writer) last promoted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RawGeneration {
    pub connector_name: String,
    pub run_id: String,
    /// SHA-256 of the promoted database file.
    pub generation_sha256: String,
    /// Cheap identity of the promoted file (`dev:ino:len:mtime_ns`).
    pub fingerprint: String,
    pub db_bytes: i64,
    /// `sync`, `backfill`, `backfill_promotion`, `backfill_rebind` or `webhook`.
    pub source: String,
    pub recorded_at_utc: String,
    /// True only for a complete sync's generation, or for a later in-place writer
    /// (backfill, webhook) applied on top of a generation that was itself verified.
    pub complete_sync_verified: bool,
    pub account_id: Option<String>,
    pub spec_sha256: Option<String>,
}

/// Backfills `last_sync_ok_utc` for rows written before the column existed: their last
/// `ok` completion is still verified freshness evidence.
pub const BACKFILL_LAST_SYNC_OK_SQL: &str = "UPDATE connector_state SET last_sync_ok_utc = last_sync_completed_utc \
WHERE last_sync_status = 'ok' AND last_sync_ok_utc IS NULL AND last_sync_completed_utc IS NOT NULL";

/// Ledger errors.
#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    /// Filesystem / lock / symlink failure.
    #[error(transparent)]
    Core(#[from] CoreError),
    /// SQLite failure.
    #[error("ledger sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// A write was attempted on a read-only ledger.
    #[error("attempt to write a readonly ledger")]
    ReadOnly,
    /// Invalid caller argument.
    #[error("{0}")]
    InvalidArgument(String),
    /// Stored data violated an invariant.
    #[error("{0}")]
    Integrity(String),
    /// A stored timestamp could not be parsed (Python `datetime.fromisoformat` rules).
    #[error("invalid ledger timestamp: {0}")]
    InvalidTimestamp(String),
}

/// One `backfill_chunks` row as returned by a claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BackfillChunk {
    /// Row id.
    pub id: i64,
    /// Connector name.
    pub connector_name: String,
    /// Phase (`primary` by default).
    pub phase: String,
    /// Inclusive ISO start date.
    pub chunk_start: String,
    /// Inclusive ISO end date.
    pub chunk_end: String,
    /// Planned order.
    pub order_index: i64,
    /// Status (`pending`/`running`/`completed`/`failed`).
    pub status: String,
    /// Attempts including the current claim.
    pub attempts: i64,
}

/// One `connector_state` row (Python `ConnectorState`); columns absent from an older
/// read-only ledger take Python's dataclass defaults.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConnectorState {
    pub connector_name: String,
    pub last_sync_started_utc: Option<String>,
    pub last_sync_completed_utc: Option<String>,
    pub last_sync_status: Option<String>,
    pub consecutive_failures: i64,
    pub next_due_utc: Option<String>,
    pub last_reference_sync_utc: Option<String>,
    pub last_history_cursor_date: Option<String>,
    pub last_transform_completed_utc: Option<String>,
    pub last_transform_ms: Option<i64>,
    pub last_manifest_cache_key: Option<String>,
    pub last_receipt_sha256: Option<String>,
    pub backfill_anchor_end_date: Option<String>,
    pub initialized: bool,
    pub connector_kind: String,
    pub destination_kind: String,
    pub last_worker_wall_ms: Option<i64>,
    pub last_rows_loaded: Option<i64>,
    pub last_parity_status: Option<String>,
    pub last_parity_checked_utc: Option<String>,
    pub last_sync_ok_utc: Option<String>,
    /// Row `updated_at_utc`.
    pub updated_at_utc: Option<String>,
}

impl ConnectorState {
    /// Last verified successful completion (healthcheck `last_successful_sync`):
    /// `last_sync_ok_utc` if present, else `last_sync_completed_utc` only while the last
    /// status is `ok`.
    pub fn last_successful_sync(&self) -> Option<&str> {
        if let Some(ok) = self.last_sync_ok_utc.as_deref().filter(|s| !s.is_empty()) {
            return Some(ok);
        }
        if self.last_sync_status.as_deref() == Some("ok") {
            self.last_sync_completed_utc
                .as_deref()
                .filter(|s| !s.is_empty())
        } else {
            None
        }
    }
}

/// Backfill status counts (Python `get_backfill_progress`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct BackfillProgress {
    pub total: i64,
    pub completed: i64,
    pub pending: i64,
    pub failed: i64,
    pub running: i64,
}

/// How completely a connector's finished backfill chunks cover its planned range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillCoverage {
    /// Completed chunks form one gap-free interval `[start, end]` covering the range.
    Complete { start: NaiveDate, end: NaiveDate },
    /// `chunks` are still `pending`, `running` or `failed`.
    Outstanding { chunks: i64 },
    /// No completed chunk covers the inclusive days `from..=to`, yet nothing is queued
    /// for them (for example after the configured range shrank around a finished chunk).
    Gap { from: NaiveDate, to: NaiveDate },
}

/// One `sync_runs` row.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SyncRun {
    pub run_id: String,
    pub mode: String,
    pub started_at_utc: String,
    pub finished_at_utc: String,
    pub connectors_ok: i64,
    pub connectors_failed: i64,
    pub total_wall_seconds: f64,
    pub receipt_path: Option<String>,
    /// `None` on a pre-v2 read-only ledger.
    pub schema_version: Option<i64>,
}

/// Optional connector metadata updates (Python `update_connector_metadata` kwargs).
/// `None` keeps the stored value.
#[derive(Debug, Clone, Default)]
pub struct MetadataUpdate {
    pub last_reference_sync_utc: Option<DateTime<Utc>>,
    pub last_history_cursor_date: Option<String>,
    pub last_transform_completed_utc: Option<DateTime<Utc>>,
    pub last_transform_ms: Option<i64>,
    pub last_manifest_cache_key: Option<String>,
    pub last_receipt_sha256: Option<String>,
    pub initialized: Option<bool>,
    pub connector_kind: Option<String>,
    pub destination_kind: Option<String>,
    pub worker_wall_ms: Option<i64>,
    pub rows_loaded: Option<i64>,
}

/// One connector sync outcome (Python `record_sync_result` kwargs).
#[derive(Debug, Clone)]
pub struct SyncResult {
    /// `ok` resets failures, sets `initialized` and `last_sync_ok_utc`; anything else
    /// increments `consecutive_failures` and preserves `last_sync_ok_utc`.
    pub status: String,
    pub started_at_utc: DateTime<Utc>,
    pub completed_at_utc: DateTime<Utc>,
    pub next_due_utc: DateTime<Utc>,
    pub metadata: MetadataUpdate,
}

impl SyncResult {
    /// Outcome with no metadata updates.
    pub fn new(
        status: impl Into<String>,
        started_at_utc: DateTime<Utc>,
        completed_at_utc: DateTime<Utc>,
        next_due_utc: DateTime<Utc>,
    ) -> Self {
        SyncResult {
            status: status.into(),
            started_at_utc,
            completed_at_utc,
            next_due_utc,
            metadata: MetadataUpdate::default(),
        }
    }
}

/// One orchestrator run (Python `record_run` kwargs).
#[derive(Debug, Clone)]
pub struct RunRecord {
    pub run_id: String,
    pub mode: String,
    pub started_at_utc: DateTime<Utc>,
    pub finished_at_utc: DateTime<Utc>,
    pub connectors_ok: i64,
    pub connectors_failed: i64,
    pub total_wall_seconds: f64,
    pub receipt_path: Option<String>,
    /// Connectors whose `last_receipt_sha256` is updated (requires `receipt_sha256`).
    pub receipt_connector_names: Vec<String>,
    pub receipt_sha256: Option<String>,
}

fn now_iso() -> String {
    py_isoformat_utc(&Utc::now())
}

/// Python `datetime.fromisoformat(value.replace("Z", "+00:00"))` normalised to UTC
/// (naive values are taken as UTC). Returns `None` for empty/unparseable input.
///
/// Port of CPython 3.11 `datetime.fromisoformat`: extended (`YYYY-MM-DD`) and basic
/// (`YYYYMMDD`) calendar dates, ISO week dates (`YYYY-Www[-D]`, `YYYYWww[D]`), any
/// single-character date/time separator, `HH[:MM[:SS]]` or basic `HH[MM[SS]]` times and
/// `Z` / `±HH[:MM[:SS]]` offsets, each optionally followed after any complete component
/// by a `.` or `,` fraction that sets microseconds (truncated to six digits). Date-only
/// input is midnight UTC. Like Python, the date and its UTC instant must lie in years
/// 1 through 9999.
pub fn parse_iso_utc(value: &str) -> Option<DateTime<Utc>> {
    py_fromisoformat(&value.replace('Z', "+00:00"))
}

/// Python `datetime.MINYEAR..=MAXYEAR`.
const PY_YEARS: std::ops::RangeInclusive<i32> = 1..=9999;

fn py_fromisoformat(value: &str) -> Option<DateTime<Utc>> {
    let chars: Vec<char> = value.chars().collect();
    if chars.len() < 7 {
        return None;
    }
    let sep = py_isoformat_separator(&chars)?.min(chars.len());
    let dstr: String = chars[..sep].iter().collect();
    // ISO week dates can land outside Python's year range (`9999-W52-7`).
    let date = py_parse_isoformat_date(&dstr).filter(|d| PY_YEARS.contains(&d.year()))?;
    // CPython's C implementation rejects a separator with nothing after it.
    let (h, m, sec, us, offset_us) = match chars.get(sep + 1..) {
        None => (0, 0, 0, 0, 0),
        Some([]) => return None,
        Some(rest) => py_parse_isoformat_time(&rest.iter().collect::<String>())?,
    };
    let naive = date.and_hms_micro_opt(h, m, sec, us)?;
    // Python's `astimezone(timezone.utc)` raises OverflowError outside its year range.
    naive
        .and_utc()
        .checked_sub_signed(chrono::TimeDelta::microseconds(offset_us))
        .filter(|utc| PY_YEARS.contains(&utc.year()))
}

/// CPython `_find_isoformat_datetime_separator` (index in code points).
fn py_isoformat_separator(s: &[char]) -> Option<usize> {
    let n = s.len();
    if n == 7 {
        return Some(7);
    }
    let digit = |i: usize| s.get(i).is_some_and(char::is_ascii_digit);
    if s[4] == '-' {
        if s[5] == 'W' {
            if n > 8 && s[8] == '-' {
                if n == 9 {
                    return None;
                }
                if n > 10 && digit(10) {
                    return Some(8);
                }
                return Some(10);
            }
            return Some(8);
        }
        return Some(10);
    }
    if s[4] == 'W' {
        let mut idx = 7;
        while idx < n && digit(idx) {
            idx += 1;
        }
        if idx < 9 {
            return Some(idx);
        }
        return Some(if idx % 2 == 0 { 7 } else { 8 });
    }
    Some(8)
}

fn ascii_uint(s: &str) -> Option<u32> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// CPython `_parse_isoformat_date` (inputs of length 7, 8 or 10).
fn py_parse_isoformat_date(d: &str) -> Option<NaiveDate> {
    if !d.is_ascii() || ![7, 8, 10].contains(&d.len()) {
        return None;
    }
    let year = i32::try_from(ascii_uint(d.get(0..4)?)?).ok()?;
    if year == 0 {
        return None;
    }
    let has_sep = d.as_bytes()[4] == b'-';
    let mut pos = 4 + usize::from(has_sep);
    let dash_at = |p: usize| d.as_bytes().get(p) == Some(&b'-');
    if d.as_bytes().get(pos) == Some(&b'W') {
        pos += 1;
        let week = ascii_uint(d.get(pos..pos + 2)?)?;
        pos += 2;
        let mut day = 1;
        if d.len() > pos {
            if dash_at(pos) != has_sep {
                return None;
            }
            pos += usize::from(has_sep);
            day = ascii_uint(d.get(pos..pos + 1)?)?;
            if pos + 1 != d.len() {
                return None;
            }
        }
        let weekday = match day {
            1 => chrono::Weekday::Mon,
            2 => chrono::Weekday::Tue,
            3 => chrono::Weekday::Wed,
            4 => chrono::Weekday::Thu,
            5 => chrono::Weekday::Fri,
            6 => chrono::Weekday::Sat,
            7 => chrono::Weekday::Sun,
            _ => return None,
        };
        return NaiveDate::from_isoywd_opt(year, week, weekday);
    }
    let month = ascii_uint(d.get(pos..pos + 2)?)?;
    pos += 2;
    if dash_at(pos) != has_sep {
        return None;
    }
    pos += usize::from(has_sep);
    let day = ascii_uint(d.get(pos..pos + 2)?)?;
    if pos + 2 != d.len() {
        return None;
    }
    NaiveDate::from_ymd_opt(year, month, day)
}

/// CPython 3.11 C `parse_hh_mm_ss_ff` over `s[start..end]` → `([h, m, s, us], trailing)`.
///
/// Like the C code it reads the byte at `end` (the offset sign, or NUL past the end of
/// the string), accepts a `.`/`,` fraction after any complete component, and reports
/// `trailing` when parsing stopped before a NUL (C return value 1).
fn py_parse_hh_mm_ss_ff(s: &[u8], start: usize, end: usize) -> Option<([u32; 4], bool)> {
    const CORRECTION: [u32; 7] = [1, 100_000, 10_000, 1_000, 100, 10, 1];
    let at = |i: usize| s.get(i).copied().unwrap_or(0);
    let digits = |p: usize, n: usize| {
        (p..p + n).try_fold(0u32, |acc, i| {
            at(i)
                .is_ascii_digit()
                .then(|| acc * 10 + u32::from(at(i) - b'0'))
        })
    };
    let mut fields = [0u32; 4];
    let mut p = start;
    let mut has_sep = true;
    for i in 0..3 {
        fields[i] = digits(p, 2)?;
        let c = at(p + 2);
        p += 3;
        if i == 0 {
            has_sep = c == b':';
        }
        if p >= end {
            return Some((fields, c != 0));
        }
        if has_sep && c == b':' {
            continue;
        }
        if c == b'.' || c == b',' {
            break;
        }
        if has_sep {
            return None;
        }
        p -= 1;
    }
    let take = (end - p).min(6);
    fields[3] = digits(p, take)? * CORRECTION[take];
    p += take;
    while at(p).is_ascii_digit() {
        p += 1;
    }
    Some((fields, at(p) != 0))
}

/// CPython 3.11 C `parse_isoformat_time` → `(h, m, s, us, utc_offset_microseconds)`;
/// naive times get offset 0 (taken as UTC).
fn py_parse_isoformat_time(t: &str) -> Option<(u32, u32, u32, u32, i64)> {
    let s = t.as_bytes();
    let tz_at = s
        .iter()
        .position(|b| matches!(b, b'Z' | b'+' | b'-'))
        .unwrap_or(s.len());
    let ([h, m, sec, us], trailing) = py_parse_hh_mm_ss_ff(s, 0, tz_at)?;
    if h > 23 || m > 59 || sec > 59 {
        return None;
    }
    let naive = (h, m, sec, us, 0);
    match s.get(tz_at) {
        None => (!trailing).then_some(naive),
        Some(b'Z') => (s.get(tz_at + 1).copied().unwrap_or(0) == 0).then_some(naive),
        Some(&sign) => {
            let ([oh, om, os, ous], trailing) = py_parse_hh_mm_ss_ff(s, tz_at + 1, s.len())?;
            if trailing {
                return None;
            }
            let secs = i64::from(oh) * 3600 + i64::from(om) * 60 + i64::from(os);
            // A zero HH:MM:SS offset is UTC even with a fraction.
            if secs == 0 {
                return Some(naive);
            }
            // Python only bounds the total offset (`timezone` requires < 24h), not each field.
            let magnitude = secs * 1_000_000 + i64::from(ous);
            if magnitude >= 86_400 * 1_000_000 {
                return None;
            }
            Some((
                h,
                m,
                sec,
                us,
                if sign == b'-' { -magnitude } else { magnitude },
            ))
        }
    }
}

/// Python `s[:128]` (code points).
fn truncate_128(s: &str) -> String {
    s.chars().take(128).collect()
}

fn table_columns(con: &Connection, table: &str) -> Result<HashSet<String>, rusqlite::Error> {
    let mut stmt = con.prepare(&format!("PRAGMA table_info({table})"))?;
    let cols = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<Result<HashSet<_>, _>>()?;
    Ok(cols)
}

fn read_state_row(row: &Row<'_>, cols: &[String]) -> rusqlite::Result<ConnectorState> {
    let idx = |name: &str| cols.iter().position(|c| c == name);
    let opt_s = |name: &str| -> rusqlite::Result<Option<String>> {
        match idx(name) {
            Some(i) => row.get(i),
            None => Ok(None),
        }
    };
    let opt_i = |name: &str| -> rusqlite::Result<Option<i64>> {
        match idx(name) {
            Some(i) => row.get(i),
            None => Ok(None),
        }
    };
    Ok(ConnectorState {
        connector_name: row.get(idx("connector_name").unwrap_or(0))?,
        last_sync_started_utc: opt_s("last_sync_started_utc")?,
        last_sync_completed_utc: opt_s("last_sync_completed_utc")?,
        last_sync_status: opt_s("last_sync_status")?,
        consecutive_failures: opt_i("consecutive_failures")?.unwrap_or(0),
        next_due_utc: opt_s("next_due_utc")?,
        last_reference_sync_utc: opt_s("last_reference_sync_utc")?,
        last_history_cursor_date: opt_s("last_history_cursor_date")?,
        last_transform_completed_utc: opt_s("last_transform_completed_utc")?,
        last_transform_ms: opt_i("last_transform_ms")?,
        last_manifest_cache_key: opt_s("last_manifest_cache_key")?,
        last_receipt_sha256: opt_s("last_receipt_sha256")?,
        backfill_anchor_end_date: opt_s("backfill_anchor_end_date")?,
        initialized: opt_i("initialized")?.unwrap_or(0) != 0,
        connector_kind: opt_s("connector_kind")?.unwrap_or_else(|| "archway_package".into()),
        destination_kind: opt_s("destination_kind")?.unwrap_or_else(|| "duckdb".into()),
        last_worker_wall_ms: opt_i("last_worker_wall_ms")?,
        last_rows_loaded: opt_i("last_rows_loaded")?,
        last_parity_status: opt_s("last_parity_status")?,
        last_parity_checked_utc: opt_s("last_parity_checked_utc")?,
        last_sync_ok_utc: opt_s("last_sync_ok_utc")?,
        updated_at_utc: opt_s("updated_at_utc")?,
    })
}

fn query_states(
    con: &Connection,
    filter: Option<&str>,
) -> Result<Vec<ConnectorState>, LedgerError> {
    let sql = match filter {
        Some(_) => "SELECT * FROM connector_state WHERE connector_name = ?1",
        None => "SELECT * FROM connector_state ORDER BY connector_name ASC",
    };
    let mut stmt = con.prepare(sql)?;
    let cols: Vec<String> = stmt.column_names().map(str::to_owned).collect();
    let rows = match filter {
        Some(name) => stmt
            .query_map(params![name], |r| read_state_row(r, &cols))?
            .collect::<Result<Vec<_>, _>>()?,
        None => stmt
            .query_map([], |r| read_state_row(r, &cols))?
            .collect::<Result<Vec<_>, _>>()?,
    };
    Ok(rows)
}

fn read_state(
    con: &Connection,
    connector_name: &str,
) -> Result<Option<ConnectorState>, LedgerError> {
    Ok(query_states(con, Some(connector_name))?.into_iter().next())
}

fn record_worker_metrics(
    con: &Connection,
    name: &str,
    m: &MetadataUpdate,
) -> rusqlite::Result<usize> {
    con.execute(
        "
        UPDATE connector_state SET
            connector_kind = COALESCE(?, connector_kind),
            destination_kind = COALESCE(?, destination_kind),
            last_worker_wall_ms = ?,
            last_rows_loaded = ?
        WHERE connector_name = ?
        ",
        params![
            m.connector_kind,
            m.destination_kind,
            m.worker_wall_ms,
            m.rows_loaded,
            name
        ],
    )
}

/// Process-safe SQLite checkpoint & schedule ledger (`0600`, WAL, [`OperationLock`]).
#[derive(Debug, Clone)]
pub struct SyncLedger {
    state_root: PathBuf,
    db_path: PathBuf,
    lock_timeout: Duration,
    read_only: bool,
}

impl SyncLedger {
    /// Open (creating/upgrading as needed) a writable ledger under `state_root`.
    pub fn open(state_root: impl AsRef<Path>) -> Result<Self, LedgerError> {
        Self::open_with(state_root, DEFAULT_LOCK_TIMEOUT, false)
    }

    /// Open a read-only ledger: never creates or modifies any file. A missing database
    /// reads as empty (no state, zero counts).
    pub fn open_read_only(state_root: impl AsRef<Path>) -> Result<Self, LedgerError> {
        Self::open_with(state_root, DEFAULT_LOCK_TIMEOUT, true)
    }

    /// Open with an explicit lock timeout and mode.
    pub fn open_with(
        state_root: impl AsRef<Path>,
        lock_timeout: Duration,
        read_only: bool,
    ) -> Result<Self, LedgerError> {
        let state_root = state_root.as_ref().to_path_buf();
        let db_path = state_root.join(LEDGER_FILENAME);
        refuse_symlink(&state_root)?;
        refuse_symlink(&db_path)?;
        let ledger = SyncLedger {
            state_root,
            db_path,
            lock_timeout,
            read_only,
        };
        if read_only {
            return Ok(ledger);
        }
        fs::create_dir_all(&ledger.state_root).map_err(|e| {
            CoreError::io(
                format!("cannot create state_root {}", ledger.state_root.display()),
                e,
            )
        })?;
        let _ = fs::set_permissions(&ledger.state_root, fs::Permissions::from_mode(0o700));
        {
            let _lock = ledger.write_lock()?;
            ledger.init_db()?;
        }
        Ok(ledger)
    }

    /// Ledger database path.
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// State root.
    pub fn state_root(&self) -> &Path {
        &self.state_root
    }

    /// Whether this handle is read-only.
    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Check an existing ledger without creating sidecars or waiting for a writer.
    /// SQLite's quick_check alone also accepts empty files and unrelated databases.
    pub fn quick_check(&self) -> Result<(), LedgerError> {
        let ledger = Self::open_with(&self.state_root, Duration::ZERO, true)?;
        for suffix in [archway_data_core::LOCK_SIDECAR_SUFFIX, "-wal", "-shm"] {
            match fs::symlink_metadata(ledger.sidecar_path(suffix)) {
                Ok(meta) if meta.is_file() => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                _ => return Err(LedgerError::Integrity("invalid ledger sidecar".into())),
            }
        }
        ledger
            .read(|con| {
                con.busy_timeout(Duration::ZERO)?;
                let result: String =
                    con.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
                if result != "ok" {
                    return Err(LedgerError::Integrity("ledger failed quick_check".into()));
                }
                for table in ["backfill_chunks", "connector_state", "sync_runs"] {
                    if !con.table_exists(Some("main"), table)? {
                        return Err(LedgerError::Integrity("missing ledger table".into()));
                    }
                }
                Ok(())
            })?
            .ok_or_else(|| LedgerError::Integrity("missing ledger database".into()))
    }

    fn write_lock(&self) -> Result<OperationLock, LedgerError> {
        if self.read_only {
            return Err(LedgerError::ReadOnly);
        }
        Ok(OperationLock::acquire_exclusive(
            &self.db_path,
            self.lock_timeout,
        )?)
    }

    fn read_lock(&self) -> Result<OperationLock, LedgerError> {
        if self.read_only {
            Ok(OperationLock::acquire_shared_readonly(
                &self.db_path,
                self.lock_timeout,
            )?)
        } else {
            Ok(OperationLock::acquire_exclusive(
                &self.db_path,
                self.lock_timeout,
            )?)
        }
    }

    fn sidecar_path(&self, suffix: &str) -> PathBuf {
        let mut s = self.db_path.clone().into_os_string();
        s.push(suffix);
        PathBuf::from(s)
    }

    fn enforce_0600_sidecars(&self) {
        for suffix in ["", "-wal", "-shm"] {
            let p = self.sidecar_path(suffix);
            if let Ok(meta) = fs::symlink_metadata(&p)
                && meta.file_type().is_file()
            {
                let _ = fs::set_permissions(&p, fs::Permissions::from_mode(0o600));
            }
        }
    }

    fn connect(&self) -> Result<Connection, LedgerError> {
        refuse_symlink(&self.db_path)?;
        if self.read_only {
            let encoded = py_quote(&self.db_path.to_string_lossy(), "/:");
            let wal = self.sidecar_path("-wal");
            refuse_symlink(&wal)?;
            let live_wal = fs::symlink_metadata(&wal).is_ok();
            let option = if live_wal {
                "vfs=unix-none"
            } else {
                "immutable=1"
            };
            let uri = format!("file:{encoded}?mode=ro&{option}");
            let con = Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_ONLY
                    | OpenFlags::SQLITE_OPEN_URI
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            con.busy_timeout(Duration::from_secs(10))?;
            if live_wal {
                con.query_row("PRAGMA locking_mode=EXCLUSIVE", [], |_| Ok(()))?;
            }
            con.execute_batch("PRAGMA query_only=ON")?;
            return Ok(con);
        }
        let con = Connection::open_with_flags(
            &self.db_path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        con.busy_timeout(Duration::from_secs(30))?;
        con.query_row("PRAGMA journal_mode=WAL", [], |_| Ok(()))?;
        con.execute_batch("PRAGMA synchronous=FULL; PRAGMA busy_timeout=30000;")?;
        Ok(con)
    }

    fn init_db(&self) -> Result<(), LedgerError> {
        // Pre-create 0600 + O_NOFOLLOW so the ledger is never world-readable.
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&self.db_path)
            .map_err(|e| {
                if e.raw_os_error() == Some(libc::ELOOP) {
                    LedgerError::Core(CoreError::Symlink(self.db_path.clone()))
                } else {
                    LedgerError::Core(CoreError::io(
                        format!("cannot create ledger {}", self.db_path.display()),
                        e,
                    ))
                }
            })?;
        f.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|e| CoreError::io("cannot chmod ledger", e))?;
        drop(f);
        let con = self.connect()?;
        con.execute_batch(&format!("BEGIN IMMEDIATE;\n{SCHEMA_SQL}"))?;
        let result = (|| -> Result<(), LedgerError> {
            for (table, additions) in V2_COLUMNS {
                let columns = table_columns(&con, table)?;
                for (column, definition) in *additions {
                    if !columns.contains(*column) {
                        con.execute_batch(&format!(
                            "ALTER TABLE {table} ADD COLUMN {column} {definition}"
                        ))?;
                    }
                }
            }
            con.execute_batch(BACKFILL_LAST_SYNC_OK_SQL)?;
            let version: i64 = con.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if version < LEDGER_USER_VERSION {
                con.execute_batch(&format!("PRAGMA user_version = {LEDGER_USER_VERSION}"))?;
            }
            con.execute_batch("COMMIT")?;
            Ok(())
        })();
        if result.is_err() && !con.is_autocommit() {
            let _ = con.execute_batch("ROLLBACK");
        }
        result?;
        drop(con);
        self.enforce_0600_sidecars();
        Ok(())
    }

    /// Run `f` inside `BEGIN IMMEDIATE` under the exclusive lock; commit on success,
    /// roll back on error.
    fn write_txn<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, LedgerError>,
    ) -> Result<T, LedgerError> {
        let lock = self.write_lock()?;
        let con = self.connect()?;
        con.execute_batch("BEGIN IMMEDIATE")?;
        let out = f(&con).and_then(|v| {
            con.execute_batch("COMMIT")?;
            Ok(v)
        });
        if out.is_err() && !con.is_autocommit() {
            let _ = con.execute_batch("ROLLBACK");
        }
        drop(con);
        drop(lock);
        self.enforce_0600_sidecars();
        out
    }

    /// Run a read under the appropriate lock. Returns `None` when read-only and the
    /// database does not exist.
    fn read<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, LedgerError>,
    ) -> Result<Option<T>, LedgerError> {
        if self.read_only && !self.db_path.is_file() {
            return Ok(None);
        }
        let _lock = self.read_lock()?;
        let con = self.connect()?;
        f(&con).map(Some)
    }

    /// Anchor a rolling (`end_date = None`) backfill so midnight UTC does not shift chunk
    /// boundaries. Returns `explicit_end_date` if given, else the stored anchor, else
    /// stores and returns `candidate_end_date`.
    pub fn get_or_set_backfill_anchor(
        &self,
        connector_name: &str,
        candidate_end_date: NaiveDate,
        explicit_end_date: Option<NaiveDate>,
    ) -> Result<NaiveDate, LedgerError> {
        if let Some(d) = explicit_end_date {
            return Ok(d);
        }
        let now = now_iso();
        self.write_txn(|con| {
            let row: Option<Option<String>> = con
                .query_row(
                    "SELECT backfill_anchor_end_date FROM connector_state WHERE connector_name = ?",
                    params![connector_name],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(Some(anchor)) = row.filter(|a| a.as_deref().is_some_and(|s| !s.is_empty())) {
                return NaiveDate::parse_from_str(&anchor, "%Y-%m-%d")
                    .map_err(|_| LedgerError::Integrity(format!("invalid stored backfill anchor {anchor:?}")));
            }
            con.execute(
                "
                    INSERT INTO connector_state (
                        connector_name, consecutive_failures, backfill_anchor_end_date, updated_at_utc
                    ) VALUES (?, 0, ?, ?)
                    ON CONFLICT(connector_name) DO UPDATE SET
                        backfill_anchor_end_date = COALESCE(connector_state.backfill_anchor_end_date, excluded.backfill_anchor_end_date),
                        updated_at_utc = excluded.updated_at_utc
                    ",
                params![connector_name, py_date_iso(&candidate_end_date), now],
            )?;
            Ok(candidate_end_date)
        })
    }

    /// Clear the rolling backfill anchor.
    pub fn clear_backfill_anchor(&self, connector_name: &str) -> Result<(), LedgerError> {
        let now = now_iso();
        self.write_txn(|con| {
            con.execute(
                "UPDATE connector_state SET backfill_anchor_end_date = NULL, updated_at_utc = ? WHERE connector_name = ?",
                params![now, connector_name],
            )?;
            Ok(())
        })
    }

    /// Seed planned chunks as `pending`, pruning unstarted `pending`/`failed` rows that
    /// are no longer planned and refreshing `order_index` on existing rows.
    ///
    /// Sub-chunks created by [`Self::split_backfill_chunk`] survive reseeding while their
    /// `split` ancestor still lies inside a planned chunk, and inherit its `order_index`.
    /// A planned chunk that is not already a non-`split` row only queues the days no
    /// surviving `completed`, `running`, `pending` or `failed` row covers, so replanning
    /// never reloads a day. A `pending` or `failed` row overlapping loaded days is replaced
    /// by its uncovered days. `split` tombstones never count as covered: a split whose
    /// children were pruned queues the missing days again instead of hiding them.
    pub fn seed_backfill_chunks(
        &self,
        connector_name: &str,
        chunks: &[(NaiveDate, NaiveDate)],
        phase: &str,
    ) -> Result<(), LedgerError> {
        let now = now_iso();
        let planned: Vec<(String, String)> = chunks
            .iter()
            .map(|(s, e)| (py_date_iso(s), py_date_iso(e)))
            .collect();
        let desired: HashSet<&(String, String)> = planned.iter().collect();
        let within = |outer: &(String, String), start: &str, end: &str| {
            outer.0.as_str() <= start && end <= outer.1.as_str()
        };
        self.write_txn(|con| {
            let existing: Vec<(i64, String, String, String)> = {
                let mut stmt = con.prepare(
                    "SELECT id, chunk_start, chunk_end, status FROM backfill_chunks \
                     WHERE connector_name = ? AND phase = ?",
                )?;
                stmt.query_map(params![connector_name, phase], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })?
                .collect::<Result<_, _>>()?
            };
            let mut splits = Vec::new();
            for (id, cs, ce, status) in &existing {
                if status != "split" {
                    continue;
                }
                if planned.iter().any(|p| within(p, cs, ce)) {
                    splits.push((cs.clone(), ce.clone()));
                } else {
                    con.execute("DELETE FROM backfill_chunks WHERE id = ?", params![id])?;
                }
            }
            // Days already loaded or being loaded.
            let loaded: Vec<(String, String)> = existing
                .iter()
                .filter(|r| matches!(r.3.as_str(), "completed" | "running"))
                .map(|r| (r.1.clone(), r.2.clone()))
                .collect();
            // Days held by a surviving real row. A `split` tombstone covers nothing itself:
            // its live days are exactly its surviving children, so a pruned child's days
            // stay uncovered and are queued again below.
            let mut covered = Vec::new();
            let mut rows = HashSet::new();
            for (id, cs, ce, status) in existing {
                if status == "split" {
                    continue;
                }
                // An unstarted row that overlaps loaded days, or straddles a split it is not
                // a half of (for example one inherited from an older planner), would reload
                // them: drop it so only its uncovered days are queued again below.
                let overlaps = |c: &(String, String)| c.0 <= ce && cs <= c.1;
                let stale = matches!(status.as_str(), "pending" | "failed")
                    && (loaded.iter().any(overlaps)
                        || splits.iter().any(|p| overlaps(p) && !within(p, &cs, &ce)));
                let keep = !stale
                    && (matches!(status.as_str(), "completed" | "running")
                        || desired.contains(&(cs.clone(), ce.clone()))
                        || splits.iter().any(|p| within(p, &cs, &ce)));
                if !keep {
                    con.execute("DELETE FROM backfill_chunks WHERE id = ?", params![id])?;
                    continue;
                }
                covered.push((cs.clone(), ce.clone()));
                rows.insert((cs, ce));
            }
            for (idx, (s, e)) in planned.iter().enumerate() {
                let pieces = if rows.contains(&(s.clone(), e.clone())) {
                    vec![(s.clone(), e.clone())]
                } else {
                    uncovered(
                        (s, e),
                        covered
                            .iter()
                            .filter(|c| c.0.as_str() <= e.as_str() && s.as_str() <= c.1.as_str()),
                    )?
                };
                for (ps, pe) in &pieces {
                    con.execute(
                        "
                        INSERT INTO backfill_chunks (
                            connector_name, phase, chunk_start, chunk_end, order_index,
                            status, attempts, updated_at_utc
                        ) VALUES (?, ?, ?, ?, ?, 'pending', 0, ?)
                        ON CONFLICT(connector_name, phase, chunk_start, chunk_end) DO UPDATE SET
                            order_index = excluded.order_index,
                            status = CASE WHEN backfill_chunks.status = 'split'
                                THEN 'pending' ELSE backfill_chunks.status END,
                            attempts = CASE WHEN backfill_chunks.status = 'split'
                                THEN 0 ELSE backfill_chunks.attempts END
                        ",
                        params![connector_name, phase, ps, pe, idx as i64, now],
                    )?;
                }
                con.execute(
                    "UPDATE backfill_chunks SET order_index = ? \
                     WHERE connector_name = ? AND phase = ? AND chunk_start >= ? AND chunk_end <= ?",
                    params![idx as i64, connector_name, phase, s, e],
                )?;
            }
            Ok(())
        })
    }

    /// Invalidate `phase` chunks of `connector_name` not bound to `binding`: chunks
    /// recorded under another spec digest or account, and chunks of unknown provenance
    /// (`NULL` binding), are deleted with their `split` tombstones, so a changed
    /// `source.rest.json` or `account_id` never inherits stale completions. Call before
    /// seeding, then [`Self::stamp_backfill_chunks`] after. Returns the deleted count.
    pub fn bind_backfill_chunks(
        &self,
        connector_name: &str,
        phase: &str,
        binding: &BackfillBinding,
    ) -> Result<usize, LedgerError> {
        self.write_txn(|con| {
            ensure_extensions(con)?;
            Ok(con.execute(
                "DELETE FROM backfill_chunks WHERE connector_name = ? AND phase = ? \
                 AND (spec_sha256 IS NULL OR account_id IS NULL \
                      OR spec_sha256 != ? OR account_id != ?)",
                params![
                    connector_name,
                    phase,
                    binding.spec_sha256,
                    binding.account_id
                ],
            )?)
        })
    }

    /// Stamp the chunks just seeded (binding still `NULL`) with `binding`. Only call
    /// right after [`Self::bind_backfill_chunks`] and seeding, under the connector lock.
    pub fn stamp_backfill_chunks(
        &self,
        connector_name: &str,
        phase: &str,
        binding: &BackfillBinding,
    ) -> Result<usize, LedgerError> {
        let now = now_iso();
        self.write_txn(|con| {
            ensure_extensions(con)?;
            Ok(con.execute(
                "UPDATE backfill_chunks SET spec_sha256 = ?, account_id = ?, updated_at_utc = ? \
                 WHERE connector_name = ? AND phase = ? \
                 AND (spec_sha256 IS NULL OR account_id IS NULL)",
                params![
                    binding.spec_sha256,
                    binding.account_id,
                    now,
                    connector_name,
                    phase
                ],
            )?)
        })
    }

    /// Whether any `phase` chunk of `connector_name` is unbound or bound to another
    /// spec or account (so a backfill must run to invalidate and replan it). Read-only.
    pub fn backfill_binding_stale(
        &self,
        connector_name: &str,
        phase: &str,
        binding: &BackfillBinding,
    ) -> Result<bool, LedgerError> {
        Ok(self
            .read(|con| {
                let bound = table_columns(con, "backfill_chunks")?;
                let sql = if bound.contains("spec_sha256") && bound.contains("account_id") {
                    "SELECT count(*) FROM backfill_chunks WHERE connector_name = ?1 \
                     AND phase = ?2 AND (spec_sha256 IS NULL OR account_id IS NULL \
                     OR spec_sha256 != ?3 OR account_id != ?4)"
                } else {
                    "SELECT count(*) FROM backfill_chunks WHERE connector_name = ?1 \
                     AND phase = ?2 AND ?3 IS NOT NULL AND ?4 IS NOT NULL"
                };
                let stale: i64 = con.query_row(
                    sql,
                    params![
                        connector_name,
                        phase,
                        binding.spec_sha256,
                        binding.account_id
                    ],
                    |r| r.get(0),
                )?;
                Ok(stale > 0)
            })?
            .unwrap_or(false))
    }

    /// Return every chunk an interrupted run left `running` to `pending`, so one
    /// invocation reclaims all of them. Callers hold the connector lock.
    pub fn reset_interrupted_chunks(
        &self,
        connector_name: &str,
        phase: &str,
    ) -> Result<usize, LedgerError> {
        let now = now_iso();
        self.write_txn(|con| {
            Ok(con.execute(
                "UPDATE backfill_chunks SET status = 'pending', updated_at_utc = ? \
                 WHERE connector_name = ? AND phase = ? AND status = 'running'",
                params![now, connector_name, phase],
            )?)
        })
    }

    /// Return `phase` chunks whose rows existed only in a discarded backfill staging
    /// database to `pending`, clearing their completed sub-day intervals: the chunks in
    /// `ids`, or every chunk of the connector when `ids` is `None` (a fresh staging
    /// database after an account change holds nothing). `split` tombstones are kept.
    /// Returns the number of chunks reset. Callers hold the connector lock.
    pub fn reset_backfill_chunks(
        &self,
        connector_name: &str,
        phase: &str,
        ids: Option<&[i64]>,
    ) -> Result<usize, LedgerError> {
        let now = now_iso();
        self.write_txn(|con| {
            ensure_extensions(con)?;
            let sql = "UPDATE backfill_chunks SET status = 'pending', last_error_code = NULL, \
                       completed_intervals_json = NULL, updated_at_utc = ? \
                       WHERE connector_name = ? AND phase = ? AND status != 'split'";
            match ids {
                None => Ok(con.execute(sql, params![now, connector_name, phase])?),
                Some(ids) => {
                    let mut reset = 0;
                    for id in ids {
                        reset += con.execute(
                            &format!("{sql} AND id = ?"),
                            params![now, connector_name, phase, id],
                        )?;
                    }
                    Ok(reset)
                }
            }
        })
    }

    /// Mark a bound chunk `completed`, stamping the binding it was extracted with.
    pub fn mark_chunk_completed_bound(
        &self,
        chunk_id: i64,
        binding: &BackfillBinding,
    ) -> Result<(), LedgerError> {
        let now = now_iso();
        self.write_txn(|con| {
            ensure_extensions(con)?;
            con.execute(
                "UPDATE backfill_chunks SET status = 'completed', last_error_code = NULL, \
                 last_load_ids_json = '[]', spec_sha256 = ?, account_id = ?, \
                 updated_at_utc = ? WHERE id = ?",
                params![binding.spec_sha256, binding.account_id, now, chunk_id],
            )?;
            Ok(())
        })
    }

    /// Record one completed (promoted) sub-day interval of a bisected single-day chunk,
    /// so a restarted run never repeats it.
    pub fn record_chunk_interval(
        &self,
        chunk_id: i64,
        start: &str,
        end: &str,
    ) -> Result<(), LedgerError> {
        let now = now_iso();
        self.write_txn(|con| {
            ensure_extensions(con)?;
            let current: Option<String> = con
                .query_row(
                    "SELECT completed_intervals_json FROM backfill_chunks WHERE id = ?",
                    params![chunk_id],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            let mut list: Vec<(String, String)> = current
                .as_deref()
                .and_then(|j| serde_json::from_str(j).ok())
                .unwrap_or_default();
            let pair = (start.to_owned(), end.to_owned());
            if !list.contains(&pair) {
                list.push(pair);
            }
            let json = serde_json::to_string(&list)
                .map_err(|e| LedgerError::InvalidArgument(e.to_string()))?;
            con.execute(
                "UPDATE backfill_chunks SET completed_intervals_json = ?, updated_at_utc = ? \
                 WHERE id = ?",
                params![json, now, chunk_id],
            )?;
            Ok(())
        })
    }

    /// The completed sub-day intervals recorded for a chunk (`[start, end)` RFC 3339).
    pub fn chunk_intervals(&self, chunk_id: i64) -> Result<Vec<(String, String)>, LedgerError> {
        Ok(self
            .read(|con| {
                if !table_columns(con, "backfill_chunks")?.contains("completed_intervals_json") {
                    return Ok(Vec::new());
                }
                let json: Option<String> = con
                    .query_row(
                        "SELECT completed_intervals_json FROM backfill_chunks WHERE id = ?",
                        params![chunk_id],
                        |r| r.get(0),
                    )
                    .optional()?
                    .flatten();
                Ok(json
                    .as_deref()
                    .and_then(|j| serde_json::from_str(j).ok())
                    .unwrap_or_default())
            })?
            .unwrap_or_default())
    }

    /// Record the raw generation a verified writer just promoted.
    pub fn record_raw_generation(&self, generation: &RawGeneration) -> Result<(), LedgerError> {
        self.write_txn(|con| {
            ensure_extensions(con)?;
            con.execute(
                "INSERT INTO raw_generations (connector_name, run_id, generation_sha256, \
                 fingerprint, db_bytes, source, recorded_at_utc, complete_sync_verified, \
                 account_id, spec_sha256) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
                 ON CONFLICT(connector_name) DO UPDATE SET run_id = excluded.run_id, \
                 generation_sha256 = excluded.generation_sha256, \
                 fingerprint = excluded.fingerprint, db_bytes = excluded.db_bytes, \
                 source = excluded.source, recorded_at_utc = excluded.recorded_at_utc, \
                 complete_sync_verified = excluded.complete_sync_verified, \
                 account_id = excluded.account_id, spec_sha256 = excluded.spec_sha256",
                params![
                    generation.connector_name,
                    generation.run_id,
                    generation.generation_sha256,
                    generation.fingerprint,
                    generation.db_bytes,
                    generation.source,
                    generation.recorded_at_utc,
                    i64::from(generation.complete_sync_verified),
                    generation.account_id,
                    generation.spec_sha256
                ],
            )?;
            Ok(())
        })
    }

    /// The last recorded raw generation of a connector, if any (an older ledger without
    /// the table records none).
    pub fn raw_generation(
        &self,
        connector_name: &str,
    ) -> Result<Option<RawGeneration>, LedgerError> {
        Ok(self
            .read(|con| {
                let exists: i64 = con.query_row(
                    "SELECT count(*) FROM sqlite_master WHERE type = 'table' \
                     AND name = 'raw_generations'",
                    [],
                    |r| r.get(0),
                )?;
                if exists == 0 {
                    return Ok(None);
                }
                // A table from before the provenance columns reads as unverified.
                let columns = table_columns(con, "raw_generations")?;
                let provenance = RAW_GENERATION_COLUMNS
                    .iter()
                    .all(|(c, _)| columns.contains(*c));
                let extra = if provenance {
                    "complete_sync_verified, account_id, spec_sha256"
                } else {
                    "0, NULL, NULL"
                };
                Ok(con
                    .query_row(
                        &format!(
                            "SELECT connector_name, run_id, generation_sha256, fingerprint, \
                             db_bytes, source, recorded_at_utc, {extra} FROM raw_generations \
                             WHERE connector_name = ?"
                        ),
                        params![connector_name],
                        |r| {
                            Ok(RawGeneration {
                                connector_name: r.get(0)?,
                                run_id: r.get(1)?,
                                generation_sha256: r.get(2)?,
                                fingerprint: r.get(3)?,
                                db_bytes: r.get(4)?,
                                source: r.get(5)?,
                                recorded_at_utc: r.get(6)?,
                                complete_sync_verified: r.get::<_, i64>(7)? != 0,
                                account_id: r.get(8)?,
                                spec_sha256: r.get(9)?,
                            })
                        },
                    )
                    .optional()?)
            })?
            .flatten())
    }

    /// Replace a claimed multi-day chunk whose window was truncated with two contiguous
    /// `pending` halves, atomically. The original row stays as a `split` tombstone so
    /// reseeding keeps the halves, which inherit the chunk's `order_index`.
    pub fn split_backfill_chunk(
        &self,
        chunk_id: i64,
        first: (NaiveDate, NaiveDate),
        second: (NaiveDate, NaiveDate),
    ) -> Result<(), LedgerError> {
        let invalid = || LedgerError::InvalidArgument("invalid backfill chunk split".into());
        let (lo, hi) = if first.0 <= second.0 {
            (first, second)
        } else {
            (second, first)
        };
        if lo.0 > lo.1 || hi.0 > hi.1 || lo.1.succ_opt() != Some(hi.0) {
            return Err(invalid());
        }
        let now = now_iso();
        self.write_txn(|con| {
            let row: Option<(String, String, String, String, i64, String)> = con
                .query_row(
                    "SELECT connector_name, phase, chunk_start, chunk_end, order_index, status \
                     FROM backfill_chunks WHERE id = ?",
                    params![chunk_id],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                        ))
                    },
                )
                .optional()?;
            let Some((connector, phase, start, end, order, status)) = row else {
                return Err(LedgerError::InvalidArgument(
                    "unknown backfill chunk".into(),
                ));
            };
            if status == "completed"
                || status == "split"
                || start != py_date_iso(&lo.0)
                || end != py_date_iso(&hi.1)
            {
                return Err(invalid());
            }
            con.execute(
                "UPDATE backfill_chunks SET status = 'split', last_error_code = 'chunk_truncated', \
                 updated_at_utc = ? WHERE id = ?",
                params![now, chunk_id],
            )?;
            // The halves inherit the parent's binding (spec digest and account).
            ensure_extensions(con)?;
            let (spec, account): (Option<String>, Option<String>) = con.query_row(
                "SELECT spec_sha256, account_id FROM backfill_chunks WHERE id = ?",
                params![chunk_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            for (s, e) in [first, second] {
                con.execute(
                    "INSERT INTO backfill_chunks (
                        connector_name, phase, chunk_start, chunk_end, order_index,
                        status, attempts, updated_at_utc, spec_sha256, account_id
                    ) VALUES (?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?)
                    ON CONFLICT(connector_name, phase, chunk_start, chunk_end) DO UPDATE SET
                        spec_sha256 = excluded.spec_sha256, account_id = excluded.account_id",
                    params![
                        connector,
                        phase,
                        py_date_iso(&s),
                        py_date_iso(&e),
                        order,
                        now,
                        spec,
                        account
                    ],
                )?;
            }
            Ok(())
        })
    }

    /// Claim `pending`/`failed` chunks (plus `running` ones when `reclaim_interrupted`)
    /// in `order_index, chunk_start, id` order (sub-chunks of one split chunk share its
    /// `order_index` and run chronologically), marking them `running` and incrementing
    /// `attempts`.
    pub fn claim_next_chunks(
        &self,
        connector_name: &str,
        limit: Option<u32>,
        phase: &str,
        reclaim_interrupted: bool,
    ) -> Result<Vec<BackfillChunk>, LedgerError> {
        let now = now_iso();
        let statuses = if reclaim_interrupted {
            "('pending', 'failed', 'running')"
        } else {
            "('pending', 'failed')"
        };
        self.write_txn(|con| {
            let mut sql = format!(
                "SELECT id, connector_name, phase, chunk_start, chunk_end, order_index, status, attempts \
                 FROM backfill_chunks WHERE connector_name = ? AND phase = ? AND status IN {statuses} \
                 ORDER BY order_index ASC, chunk_start ASC, id ASC"
            );
            if limit.is_some() {
                sql.push_str(" LIMIT ?");
            }
            let map = |r: &Row<'_>| -> rusqlite::Result<BackfillChunk> {
                Ok(BackfillChunk {
                    id: r.get(0)?,
                    connector_name: r.get(1)?,
                    phase: r.get(2)?,
                    chunk_start: r.get(3)?,
                    chunk_end: r.get(4)?,
                    order_index: r.get(5)?,
                    status: r.get(6)?,
                    attempts: r.get(7)?,
                })
            };
            let rows: Vec<BackfillChunk> = {
                let mut stmt = con.prepare(&sql)?;
                match limit {
                    Some(l) => stmt.query_map(params![connector_name, phase, l], map)?.collect::<Result<_, _>>()?,
                    None => stmt.query_map(params![connector_name, phase], map)?.collect::<Result<_, _>>()?,
                }
            };
            let mut claimed = Vec::with_capacity(rows.len());
            for mut chunk in rows {
                chunk.attempts += 1;
                chunk.status = "running".into();
                con.execute(
                    "UPDATE backfill_chunks SET status = 'running', attempts = ?, updated_at_utc = ? WHERE id = ?",
                    params![chunk.attempts, now, chunk.id],
                )?;
                claimed.push(chunk);
            }
            Ok(claimed)
        })
    }

    /// Claim the single next `pending`/`failed` chunk.
    pub fn claim_next_chunk(
        &self,
        connector_name: &str,
        phase: &str,
    ) -> Result<Option<BackfillChunk>, LedgerError> {
        Ok(self
            .claim_next_chunks(connector_name, Some(1), phase, false)?
            .into_iter()
            .next())
    }

    /// Reclaim chunks left `running` by an interrupted worker (together with any
    /// `pending`/`failed` ones), in plan order.
    pub fn reclaim_interrupted(
        &self,
        connector_name: &str,
        phase: &str,
        limit: Option<u32>,
    ) -> Result<Vec<BackfillChunk>, LedgerError> {
        self.claim_next_chunks(connector_name, limit, phase, true)
    }

    /// Mark a chunk `completed` with its dlt load ids.
    pub fn mark_chunk_completed<S: AsRef<str>>(
        &self,
        chunk_id: i64,
        load_ids: &[S],
    ) -> Result<(), LedgerError> {
        let now = now_iso();
        let ids = py_json_dumps_str_list(load_ids);
        self.write_txn(|con| {
            con.execute(
                "UPDATE backfill_chunks SET status = 'completed', last_error_code = NULL, \
                 last_load_ids_json = ?, updated_at_utc = ? WHERE id = ?",
                params![ids, now, chunk_id],
            )?;
            Ok(())
        })
    }

    /// Undo an unstarted claim (`running` → `pending`, `attempts - 1`).
    pub fn release_yielded_chunk(&self, chunk_id: i64) -> Result<(), LedgerError> {
        let now = now_iso();
        self.write_txn(|con| {
            con.execute(
                "UPDATE backfill_chunks SET status = 'pending', attempts = attempts - 1, updated_at_utc = ? \
                 WHERE id = ? AND status = 'running'",
                params![now, chunk_id],
            )?;
            Ok(())
        })
    }

    /// Return a partially progressed chunk to `pending` for resume.
    pub fn mark_chunk_pending<S: AsRef<str>>(
        &self,
        chunk_id: i64,
        load_ids: &[S],
        note: Option<&str>,
    ) -> Result<(), LedgerError> {
        let now = now_iso();
        let ids = py_json_dumps_str_list(load_ids);
        let note = note.filter(|n| !n.is_empty()).map(truncate_128);
        self.write_txn(|con| {
            con.execute(
                "UPDATE backfill_chunks SET status = 'pending', last_error_code = ?, \
                 last_load_ids_json = ?, updated_at_utc = ? WHERE id = ?",
                params![note, ids, now, chunk_id],
            )?;
            Ok(())
        })
    }

    /// Mark a chunk `failed` with a (≤128 char) error code.
    pub fn mark_chunk_failed(&self, chunk_id: i64, error_code: &str) -> Result<(), LedgerError> {
        let now = now_iso();
        let code = truncate_128(error_code);
        self.write_txn(|con| {
            con.execute(
                "UPDATE backfill_chunks SET status = 'failed', last_error_code = ?, updated_at_utc = ? WHERE id = ?",
                params![code, now, chunk_id],
            )?;
            Ok(())
        })
    }

    /// Chunk status counts for a connector (optionally one phase).
    pub fn backfill_progress(
        &self,
        connector_name: &str,
        phase: Option<&str>,
    ) -> Result<BackfillProgress, LedgerError> {
        let rows = self.read(|con| {
            let mut sql = String::from(
                "SELECT status, count(*) FROM backfill_chunks WHERE connector_name = ?",
            );
            if phase.is_some() {
                sql.push_str(" AND phase = ?");
            }
            sql.push_str(" GROUP BY status");
            let mut stmt = con.prepare(&sql)?;
            let map = |r: &Row<'_>| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?));
            let rows: Vec<(String, i64)> = match phase {
                Some(p) => stmt
                    .query_map(params![connector_name, p], map)?
                    .collect::<Result<_, _>>()?,
                None => stmt
                    .query_map(params![connector_name], map)?
                    .collect::<Result<_, _>>()?,
            };
            Ok(rows)
        })?;
        let mut progress = BackfillProgress::default();
        for (status, count) in rows.unwrap_or_default() {
            // A split chunk is fully represented by its sub-chunks.
            if status == "split" {
                continue;
            }
            progress.total += count;
            match status.as_str() {
                "completed" => progress.completed = count,
                "pending" => progress.pending = count,
                "failed" => progress.failed = count,
                "running" => progress.running = count,
                _ => {}
            }
        }
        Ok(progress)
    }

    /// Whether the connector's `completed` chunks of `phase` form one gap-free run of
    /// calendar days that covers `[start, end]`, with no `pending`, `running` or `failed`
    /// chunk left. Cursor promotion must wait for [`BackfillCoverage::Complete`]: a held
    /// cursor from a chunk past a missing day would let incremental syncs skip that day.
    pub fn backfill_coverage(
        &self,
        connector_name: &str,
        phase: &str,
        start: NaiveDate,
        end: NaiveDate,
    ) -> Result<BackfillCoverage, LedgerError> {
        let rows: Vec<(String, String, String)> = self
            .read(|con| {
                let mut stmt = con.prepare(
                    "SELECT chunk_start, chunk_end, status FROM backfill_chunks \
                     WHERE connector_name = ? AND phase = ? AND status != 'split'",
                )?;
                let rows = stmt
                    .query_map(params![connector_name, phase], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })?
                    .collect::<Result<_, _>>()?;
                Ok(rows)
            })?
            .unwrap_or_default();
        let outstanding = rows.iter().filter(|r| r.2 != "completed").count();
        if outstanding > 0 {
            return Ok(BackfillCoverage::Outstanding {
                chunks: outstanding as i64,
            });
        }
        let date = |s: &str| {
            NaiveDate::parse_from_str(s, "%Y-%m-%d")
                .map_err(|_| LedgerError::Integrity(format!("invalid chunk date {s:?}")))
        };
        let mut done = rows
            .iter()
            .map(|(a, b, _)| Ok((date(a)?, date(b)?)))
            .collect::<Result<Vec<_>, LedgerError>>()?;
        done.sort();
        let Some(&(lo, mut hi)) = done.first() else {
            return Ok(BackfillCoverage::Gap {
                from: start,
                to: end,
            });
        };
        for &(a, b) in &done[1..] {
            let next = hi.succ_opt().unwrap_or(hi);
            if a > next {
                return Ok(BackfillCoverage::Gap {
                    from: next,
                    to: a.pred_opt().unwrap_or(a),
                });
            }
            hi = hi.max(b);
        }
        if lo > start {
            return Ok(BackfillCoverage::Gap {
                from: start,
                to: lo.pred_opt().unwrap_or(lo),
            });
        }
        if hi < end {
            return Ok(BackfillCoverage::Gap {
                from: hi.succ_opt().unwrap_or(hi),
                to: end,
            });
        }
        Ok(BackfillCoverage::Complete { start: lo, end: hi })
    }

    /// One connector's state, if recorded.
    pub fn get_connector_state(
        &self,
        connector_name: &str,
    ) -> Result<Option<ConnectorState>, LedgerError> {
        Ok(self.read(|con| read_state(con, connector_name))?.flatten())
    }

    /// All connector states ordered by name.
    pub fn list_connector_states(&self) -> Result<Vec<ConnectorState>, LedgerError> {
        Ok(self
            .read(|con| query_states(con, None))?
            .unwrap_or_default())
    }

    /// Most recent runs (newest `started_at_utc` first).
    pub fn list_recent_runs(&self, limit: u32) -> Result<Vec<SyncRun>, LedgerError> {
        Ok(self
            .read(|con| {
                let has_version = table_columns(con, "sync_runs")?.contains("schema_version");
                let version_col = if has_version { "schema_version" } else { "NULL" };
                let sql = format!(
                    "SELECT run_id, mode, started_at_utc, finished_at_utc, connectors_ok, connectors_failed, \
                     total_wall_seconds, receipt_path, {version_col} FROM sync_runs \
                     ORDER BY started_at_utc DESC, run_id DESC LIMIT ?"
                );
                let mut stmt = con.prepare(&sql)?;
                let runs = stmt
                    .query_map(params![limit], |r| {
                        Ok(SyncRun {
                            run_id: r.get(0)?,
                            mode: r.get(1)?,
                            started_at_utc: r.get(2)?,
                            finished_at_utc: r.get(3)?,
                            connectors_ok: r.get(4)?,
                            connectors_failed: r.get(5)?,
                            total_wall_seconds: r.get(6)?,
                            receipt_path: r.get(7)?,
                            schema_version: r.get(8)?,
                        })
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(runs)
            })?
            .unwrap_or_default())
    }

    /// Count of recorded runs per `mode` (`SELECT mode, COUNT(*) FROM sync_runs GROUP BY mode`).
    /// Works on read-only opens; empty when the ledger does not exist.
    pub fn count_runs_by_mode(
        &self,
    ) -> Result<std::collections::BTreeMap<String, u64>, LedgerError> {
        Ok(self
            .read(|con| {
                let mut stmt = con.prepare("SELECT mode, COUNT(*) FROM sync_runs GROUP BY mode")?;
                let counts = stmt
                    .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(counts
                    .into_iter()
                    .map(|(mode, n)| (mode, u64::try_from(n).unwrap_or(0)))
                    .collect())
            })?
            .unwrap_or_default())
    }

    /// Oldest timestamp the ledger records (healthcheck startup-grace evidence):
    /// min of `MIN(connector_state.last_sync_started_utc)`,
    /// `MIN(connector_state.updated_at_utc)` and `MIN(sync_runs.started_at_utc)`.
    pub fn oldest_recorded_timestamp_utc(&self) -> Result<Option<DateTime<Utc>>, LedgerError> {
        Ok(self
            .read(|con| {
                let state_cols = table_columns(con, "connector_state")?;
                let mut samples: Vec<Option<String>> = Vec::new();
                for col in ["last_sync_started_utc", "updated_at_utc"] {
                    if state_cols.contains(col) {
                        samples.push(con.query_row(
                            &format!("SELECT MIN({col}) FROM connector_state"),
                            [],
                            |r| r.get(0),
                        )?);
                    }
                }
                if table_columns(con, "sync_runs")?.contains("started_at_utc") {
                    samples.push(con.query_row(
                        "SELECT MIN(started_at_utc) FROM sync_runs",
                        [],
                        |r| r.get(0),
                    )?);
                }
                Ok(samples
                    .into_iter()
                    .flatten()
                    .filter_map(|s| parse_iso_utc(&s))
                    .min())
            })?
            .flatten())
    }

    /// Whether a connector is due at `now_utc` (no state / no `next_due_utc` → due).
    ///
    /// A stored but unparseable `next_due_utc` is corruption and fails closed with
    /// [`LedgerError::InvalidTimestamp`] rather than silently running the connector.
    pub fn is_due(
        &self,
        connector_name: &str,
        now_utc: DateTime<Utc>,
    ) -> Result<bool, LedgerError> {
        let Some(state) = self.get_connector_state(connector_name)? else {
            return Ok(true);
        };
        // Python `if not state.next_due_utc` treats NULL and "" alike as never scheduled.
        match state.next_due_utc.as_deref().filter(|raw| !raw.is_empty()) {
            None => Ok(true),
            Some(raw) => match parse_iso_utc(raw) {
                Some(next) => Ok(now_utc >= next),
                None => Err(LedgerError::InvalidTimestamp(format!(
                    "connector_state.next_due_utc for {connector_name:?} is not an ISO-8601 timestamp"
                ))),
            },
        }
    }

    /// Update connector metadata, keeping stored values for `None` fields.
    pub fn update_connector_metadata(
        &self,
        connector_name: &str,
        m: &MetadataUpdate,
    ) -> Result<(), LedgerError> {
        let now = now_iso();
        self.write_txn(|con| {
            type Existing = (Option<String>, Option<String>, Option<String>, Option<i64>, Option<String>, Option<String>, i64);
            let existing: Option<Existing> = con
                .query_row(
                    "SELECT last_reference_sync_utc, last_history_cursor_date, last_transform_completed_utc, \
                     last_transform_ms, last_manifest_cache_key, last_receipt_sha256, initialized \
                     FROM connector_state WHERE connector_name = ?",
                    params![connector_name],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?)),
                )
                .optional()?;
            let e = existing.as_ref();
            let ref_val = m.last_reference_sync_utc.as_ref().map(py_isoformat_utc).or_else(|| e.and_then(|e| e.0.clone()));
            let hist_val = m.last_history_cursor_date.clone().or_else(|| e.and_then(|e| e.1.clone()));
            let tx_done = m.last_transform_completed_utc.as_ref().map(py_isoformat_utc).or_else(|| e.and_then(|e| e.2.clone()));
            let tx_ms = m.last_transform_ms.or_else(|| e.and_then(|e| e.3));
            let ck = m.last_manifest_cache_key.clone().or_else(|| e.and_then(|e| e.4.clone()));
            let rcpt = m.last_receipt_sha256.clone().or_else(|| e.and_then(|e| e.5.clone()));
            let init_val = m.initialized.map(i64::from).unwrap_or_else(|| e.map_or(0, |e| e.6));
            con.execute(
                "
                    INSERT INTO connector_state (
                        connector_name, consecutive_failures, last_reference_sync_utc, last_history_cursor_date,
                        last_transform_completed_utc, last_transform_ms, last_manifest_cache_key,
                        last_receipt_sha256, initialized, updated_at_utc
                    ) VALUES (?, 0, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(connector_name) DO UPDATE SET
                        last_reference_sync_utc = excluded.last_reference_sync_utc,
                        last_history_cursor_date = excluded.last_history_cursor_date,
                        last_transform_completed_utc = excluded.last_transform_completed_utc,
                        last_transform_ms = excluded.last_transform_ms,
                        last_manifest_cache_key = excluded.last_manifest_cache_key,
                        last_receipt_sha256 = excluded.last_receipt_sha256,
                        initialized = excluded.initialized,
                        updated_at_utc = excluded.updated_at_utc
                    ",
                params![connector_name, ref_val, hist_val, tx_done, tx_ms, ck, rcpt, init_val, now],
            )?;
            if m.connector_kind.is_some() || m.destination_kind.is_some() || m.worker_wall_ms.is_some() || m.rows_loaded.is_some()
            {
                record_worker_metrics(con, connector_name, m)?;
            }
            Ok(())
        })
    }

    /// Update the Meta Ads history cursor.
    pub fn update_history_cursor(
        &self,
        connector_name: &str,
        cursor_date: &str,
    ) -> Result<(), LedgerError> {
        self.update_connector_metadata(
            connector_name,
            &MetadataUpdate {
                last_history_cursor_date: Some(cursor_date.to_owned()),
                ..Default::default()
            },
        )
    }

    /// Record one connector sync outcome and return the resulting state (read inside the
    /// same transaction). `ok` sets `last_sync_ok_utc = completed_at_utc`; any other status
    /// preserves the previous `last_sync_ok_utc`.
    pub fn record_sync_result(
        &self,
        connector_name: &str,
        r: &SyncResult,
    ) -> Result<ConnectorState, LedgerError> {
        let now = now_iso();
        let ok = r.status == "ok";
        let m = &r.metadata;
        self.write_txn(|con| {
            #[allow(clippy::type_complexity)]
            let existing: Option<(
                i64,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<i64>,
                Option<String>,
                Option<String>,
                Option<String>,
                i64,
                Option<String>,
            )> = con
                .query_row(
                    "SELECT consecutive_failures, last_reference_sync_utc, last_history_cursor_date, \
                     last_transform_completed_utc, last_transform_ms, last_manifest_cache_key, \
                     last_receipt_sha256, backfill_anchor_end_date, initialized, last_sync_ok_utc \
                     FROM connector_state WHERE connector_name = ?",
                    params![connector_name],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                            r.get(7)?,
                            r.get(8)?,
                            r.get(9)?,
                        ))
                    },
                )
                .optional()?;
            let e = existing.as_ref();
            let prev_fail = e.map_or(0, |e| e.0);
            let new_fail = if ok { 0 } else { prev_fail + 1 };
            let ref_val = m.last_reference_sync_utc.as_ref().map(py_isoformat_utc).or_else(|| e.and_then(|e| e.1.clone()));
            let hist_val = m.last_history_cursor_date.clone().or_else(|| e.and_then(|e| e.2.clone()));
            let tx_done = m.last_transform_completed_utc.as_ref().map(py_isoformat_utc).or_else(|| e.and_then(|e| e.3.clone()));
            let tx_ms = m.last_transform_ms.or_else(|| e.and_then(|e| e.4));
            let cache_key = m.last_manifest_cache_key.clone().or_else(|| e.and_then(|e| e.5.clone()));
            let rcpt = m.last_receipt_sha256.clone().or_else(|| e.and_then(|e| e.6.clone()));
            let anchor = e.and_then(|e| e.7.clone());
            let init_val: i64 = if ok { 1 } else { e.map_or(0, |e| e.8) };
            let ok_val = if ok { Some(py_isoformat_utc(&r.completed_at_utc)) } else { e.and_then(|e| e.9.clone()) };
            con.execute(
                "
                    INSERT INTO connector_state (
                        connector_name, last_sync_started_utc, last_sync_completed_utc, last_sync_status,
                        consecutive_failures, next_due_utc, last_reference_sync_utc, last_history_cursor_date,
                        last_transform_completed_utc, last_transform_ms, last_manifest_cache_key,
                        last_receipt_sha256, backfill_anchor_end_date, initialized, last_sync_ok_utc,
                        updated_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(connector_name) DO UPDATE SET
                        last_sync_started_utc = excluded.last_sync_started_utc,
                        last_sync_completed_utc = excluded.last_sync_completed_utc,
                        last_sync_status = excluded.last_sync_status,
                        consecutive_failures = excluded.consecutive_failures,
                        next_due_utc = excluded.next_due_utc,
                        last_reference_sync_utc = excluded.last_reference_sync_utc,
                        last_history_cursor_date = excluded.last_history_cursor_date,
                        last_transform_completed_utc = excluded.last_transform_completed_utc,
                        last_transform_ms = excluded.last_transform_ms,
                        last_manifest_cache_key = excluded.last_manifest_cache_key,
                        last_receipt_sha256 = excluded.last_receipt_sha256,
                        backfill_anchor_end_date = excluded.backfill_anchor_end_date,
                        initialized = excluded.initialized,
                        last_sync_ok_utc = excluded.last_sync_ok_utc,
                        updated_at_utc = excluded.updated_at_utc
                    ",
                params![
                    connector_name,
                    py_isoformat_utc(&r.started_at_utc),
                    py_isoformat_utc(&r.completed_at_utc),
                    r.status,
                    new_fail,
                    py_isoformat_utc(&r.next_due_utc),
                    ref_val,
                    hist_val,
                    tx_done,
                    tx_ms,
                    cache_key,
                    rcpt,
                    anchor,
                    init_val,
                    ok_val,
                    now,
                ],
            )?;
            record_worker_metrics(con, connector_name, m)?;
            read_state(con, connector_name)?
                .ok_or_else(|| LedgerError::Integrity("sync result missing after upsert".into()))
        })
    }

    /// Record the latest reconciliation parity status.
    pub fn record_parity_status(
        &self,
        connector_name: &str,
        parity_status: &str,
        checked_at_utc: DateTime<Utc>,
    ) -> Result<(), LedgerError> {
        self.write_txn(|con| {
            con.execute(
                "
                    INSERT INTO connector_state (
                        connector_name, last_parity_status, last_parity_checked_utc, updated_at_utc
                    ) VALUES (?, ?, ?, ?)
                    ON CONFLICT(connector_name) DO UPDATE SET
                        last_parity_status = excluded.last_parity_status,
                        last_parity_checked_utc = excluded.last_parity_checked_utc,
                        updated_at_utc = excluded.updated_at_utc
                    ",
                params![
                    connector_name,
                    parity_status,
                    py_isoformat_utc(&checked_at_utc),
                    now_iso()
                ],
            )?;
            Ok(())
        })
    }

    /// Record an orchestrator run (`INSERT OR REPLACE`), and the receipt digest on each
    /// named connector when both `receipt_sha256` and names are given.
    pub fn record_run(&self, run: &RunRecord) -> Result<(), LedgerError> {
        self.write_txn(|con| {
            con.execute(
                "
                    INSERT OR REPLACE INTO sync_runs (
                        run_id, mode, started_at_utc, finished_at_utc,
                        connectors_ok, connectors_failed, total_wall_seconds, receipt_path
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ",
                params![
                    run.run_id,
                    run.mode,
                    py_isoformat_utc(&run.started_at_utc),
                    py_isoformat_utc(&run.finished_at_utc),
                    run.connectors_ok,
                    run.connectors_failed,
                    run.total_wall_seconds,
                    run.receipt_path,
                ],
            )?;
            if let Some(sha) = run.receipt_sha256.as_deref().filter(|s| !s.is_empty())
                && !run.receipt_connector_names.is_empty()
            {
                let now = now_iso();
                let mut seen = HashSet::new();
                for name in run
                    .receipt_connector_names
                    .iter()
                    .filter(|n| seen.insert(n.as_str()))
                {
                    con.execute(
                        "
                            INSERT INTO connector_state (
                                connector_name, consecutive_failures, last_receipt_sha256,
                                initialized, updated_at_utc
                            ) VALUES (?, 0, ?, 0, ?)
                            ON CONFLICT(connector_name) DO UPDATE SET
                                last_receipt_sha256 = excluded.last_receipt_sha256,
                                updated_at_utc = excluded.updated_at_utc
                            ",
                        params![name, sha, now],
                    )?;
                }
            }
            Ok(())
        })
    }
}

/// The parts of the inclusive ISO-date window `(start, end)` outside every `covered` range.
fn uncovered<'a>(
    (start, end): (&String, &String),
    covered: impl Iterator<Item = &'a (String, String)>,
) -> Result<Vec<(String, String)>, LedgerError> {
    let date = |s: &str| {
        NaiveDate::parse_from_str(s, "%Y-%m-%d")
            .map_err(|_| LedgerError::Integrity(format!("invalid chunk date {s:?}")))
    };
    let mut ranges = covered
        .map(|(a, b)| Ok((date(a)?, date(b)?)))
        .collect::<Result<Vec<_>, LedgerError>>()?;
    ranges.sort();
    let (mut next, end) = (Some(date(start)?), date(end)?);
    let mut pieces = Vec::new();
    for (a, b) in ranges {
        let Some(from) = next.filter(|from| *from <= end) else {
            break;
        };
        if a > from {
            let to = a.pred_opt().unwrap_or(a).min(end);
            pieces.push((py_date_iso(&from), py_date_iso(&to)));
        }
        next = next.max(b.succ_opt());
    }
    if let Some(from) = next.filter(|from| *from <= end) {
        pieces.push((py_date_iso(&from), py_date_iso(&end)));
    }
    Ok(pieces)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_iso_utc_matches_python_fromisoformat() {
        let a = parse_iso_utc("2026-01-02T03:04:05+00:00").unwrap();
        assert_eq!(parse_iso_utc("2026-01-02T03:04:05Z"), Some(a));
        assert_eq!(parse_iso_utc("2026-01-02T03:04:05"), Some(a));
        assert_eq!(parse_iso_utc("2026-01-01T19:04:05-08:00"), Some(a));
        assert!(parse_iso_utc("2026-01-02T03:04:05.123456+00:00").is_some());
        assert_eq!(parse_iso_utc(""), None);
        assert_eq!(parse_iso_utc("garbage"), None);
    }

    #[test]
    fn parse_iso_utc_accepts_python_311_variants() {
        let midnight = parse_iso_utc("2027-01-01T00:00:00+00:00").unwrap();
        for v in [
            "2027-01-01 00:00+00:00",
            "2027-01-01T00:00Z",
            "2027-01-01T00Z",
            "20270101T000000Z",
            "20270101T000000+00:00",
            "20270101T0000+0000",
            "2027-01-01",
            "20270101",
            "2027-01-01T00:00:00.000000Z",
            "2027-01-01T00:00:00,0",
            "2026-12-31T19:00-05:00",
            "2027-01-01T05:30+05:30",
            "2026-W53-5",
            "2026W535T00:00",
        ] {
            assert_eq!(parse_iso_utc(v), Some(midnight), "{v}");
        }
        let frac = parse_iso_utc("2027-01-01T00:00:00.1234567+00:00").unwrap();
        assert_eq!(frac, midnight + chrono::TimeDelta::microseconds(123_456));
        assert_eq!(
            parse_iso_utc("2027-01-01T00:00:00.5").unwrap(),
            midnight + chrono::TimeDelta::milliseconds(500)
        );
        for bad in [
            "2027-01-01T",
            "2027-01-01T24:00",
            "2027-01-01T00:00:60",
            "2027-1-01",
            "2027-0101",
            "2027-01-01T00:00+24:00",
            "2027-01-01T00:00+053",
            "0000-01-01",
            " 2027-01-01",
            "2027-02-29",
            "2027-01-01T00:00:00.12x",
        ] {
            assert_eq!(parse_iso_utc(bad), None, "{bad}");
        }
    }

    #[test]
    fn is_due_parses_python_variants_and_fails_closed_on_corrupt_next_due() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let ledger = SyncLedger::open(&root).unwrap();
        let t0 = parse_iso_utc("2026-12-28T00:00:00Z").unwrap();
        ledger
            .record_sync_result("c1", &SyncResult::new("ok", t0, t0, t0))
            .unwrap();
        let now = parse_iso_utc("2026-12-28T10:11:12.345678Z").unwrap();
        let set_next_due = |v: Option<&str>| {
            let con = Connection::open(ledger.db_path()).unwrap();
            con.execute(
                "UPDATE connector_state SET next_due_utc = ?1 WHERE connector_name = 'c1'",
                [v],
            )
            .unwrap();
        };
        for v in [
            "2027-01-01 00:00+00:00",
            "20270101T000000Z",
            "2027-01-01T00:00:00+00:00",
        ] {
            set_next_due(Some(v));
            assert!(!ledger.is_due("c1", now).unwrap(), "{v}");
        }
        set_next_due(Some("2026-12-28 10:11"));
        assert!(ledger.is_due("c1", now).unwrap());
        for corrupt in ["not-a-timestamp", "2027-13-01T00:00:00Z", "2027-01-01T"] {
            set_next_due(Some(corrupt));
            assert!(
                matches!(
                    ledger.is_due("c1", now),
                    Err(LedgerError::InvalidTimestamp(_))
                ),
                "{corrupt}"
            );
        }
        set_next_due(None);
        assert!(ledger.is_due("c1", now).unwrap());
        set_next_due(Some(""));
        assert!(ledger.is_due("c1", now).unwrap());
        assert!(ledger.is_due("never-seen", now).unwrap());
    }

    /// Expected instants from CPython 3.11.13
    /// `datetime.fromisoformat(v.replace("Z", "+00:00")).astimezone(timezone.utc)`.
    #[test]
    fn parse_iso_utc_accepts_fraction_after_any_component() {
        for (v, want) in [
            ("2027-01-01T00.5Z", "2027-01-01T00:00:00.5Z"),
            ("2027-01-01T00:00.5Z", "2027-01-01T00:00:00.5Z"),
            ("20270101T0000,5Z", "2027-01-01T00:00:00.5Z"),
            ("2027-01-01T00:00+05:30.5", "2026-12-31T18:29:59.5Z"),
            ("2027-01-01T00.5", "2027-01-01T00:00:00.5Z"),
            ("2027-01-01T00,1234567Z", "2027-01-01T00:00:00.123456Z"),
            ("2027-01-01T00.5+05", "2026-12-31T19:00:00.5Z"),
            ("2026W535T00.5", "2027-01-01T00:00:00.5Z"),
            ("2027-01-01T00000056", "2027-01-01T00:00:00.56Z"),
            ("2027-01-01T00:00:00:5", "2027-01-01T00:00:00.5Z"),
            ("2027-01-01T00:00+05.5", "2026-12-31T18:59:59.5Z"),
            ("2027-01-01T00:00+0530,5", "2026-12-31T18:29:59.5Z"),
            ("2027-01-01T00:00-05:30.5", "2027-01-01T05:30:00.5Z"),
            ("2027-01-01T00:00-05:00,25", "2027-01-01T05:00:00.25Z"),
            ("2027-01-01T00:00+05:30:00:5", "2026-12-31T18:29:59.5Z"),
            ("2027-01-01T00:00+00:00.5", "2027-01-01T00:00:00Z"),
            (
                "2027-01-01T00:00+23:59:59.999999",
                "2026-12-31T00:00:00.000001Z",
            ),
            ("2027-01-01T00:00x+00:00", "2027-01-01T00:00:00Z"),
            ("2027-01-01T00.+00:00", "2027-01-01T00:00:00Z"),
            ("2027-01-01T00:+00:00", "2027-01-01T00:00:00Z"),
        ] {
            let want = DateTime::parse_from_rfc3339(want)
                .unwrap()
                .with_timezone(&Utc);
            assert_eq!(parse_iso_utc(v), Some(want), "{v}");
        }
        for bad in [
            "2027-01-01T0000005",
            "2027-01-01T000000x",
            "2027-01-01T00.",
            "2027-01-01T00:",
            "2027-01-01T00:00:00.",
            "2027-01-01T00.5x",
            "2027-01-01T00:00:00:5x",
            "2027-01-01T00:00+",
            "2027-01-01T00:00+05:30.",
            "2027-01-01T00:00+05:30.5x",
            "2027-01-01T00:00+05:30:5",
            "2027-01-01T00:00+24:00:00.0",
            "2027-01-01T05:00-05:00+01",
        ] {
            assert_eq!(parse_iso_utc(bad), None, "{bad}");
        }
    }

    #[test]
    fn parse_iso_utc_enforces_python_year_range_before_and_after_utc() {
        for bad in [
            "9999-W52-7",
            "0001-01-01T00:00+01:00",
            "9999-12-31T23:59-01:00",
            "0001-W01-1T00:00+00:01",
        ] {
            assert_eq!(parse_iso_utc(bad), None, "{bad}");
        }
        for (v, want) in [
            ("9999-12-31T23:59:59.999999", "9999-12-31T23:59:59.999999Z"),
            ("9999-12-31T23:59+01:00", "9999-12-31T22:59:00Z"),
            ("0001-01-01T00:00-01:00", "0001-01-01T01:00:00Z"),
        ] {
            let want = DateTime::parse_from_rfc3339(want)
                .unwrap()
                .with_timezone(&Utc);
            assert_eq!(parse_iso_utc(v), Some(want), "{v}");
        }
    }

    #[test]
    fn is_due_honours_component_fractions_and_python_year_range() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let ledger = SyncLedger::open(&root).unwrap();
        let now = parse_iso_utc("2026-12-28T00:00Z").unwrap();
        ledger
            .record_sync_result("c1", &SyncResult::new("ok", now, now, now))
            .unwrap();
        let set_next_due = |v: &str| {
            let con = Connection::open(ledger.db_path()).unwrap();
            con.execute(
                "UPDATE connector_state SET next_due_utc = ?1 WHERE connector_name = 'c1'",
                [v],
            )
            .unwrap();
        };
        for v in [
            "2027-01-01T00.5Z",
            "2027-01-01T00:00.5Z",
            "20270101T0000,5Z",
            "2027-01-01T00:00+05:30.5",
        ] {
            set_next_due(v);
            assert!(!ledger.is_due("c1", now).unwrap(), "{v}");
        }
        for v in ["9999-W52-7", "0001-01-01T00:00+01:00"] {
            set_next_due(v);
            assert!(
                matches!(
                    ledger.is_due("c1", now),
                    Err(LedgerError::InvalidTimestamp(_))
                ),
                "{v}"
            );
        }
    }

    #[test]
    fn truncation_counts_code_points() {
        let s: String = "é".repeat(200);
        assert_eq!(truncate_128(&s).chars().count(), 128);
    }
}
