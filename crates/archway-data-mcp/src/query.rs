//! `data_query_analytics`: strictly read-only, capped DuckDB analytics queries.
//!
//! Order of defences: argument validation → `sql_guard::validate_readonly_query` (before
//! any file is touched) → target resolved from the manifest only → `O_NOFOLLOW` pin of
//! the database inode → DuckDB opened `READ_ONLY` with external access, extension
//! autoload/autoinstall and persistent secrets disabled and the configuration locked →
//! inode re-verified → bounded execution with a watchdog interrupt → row cap → every
//! string cell scrubbed → rows trimmed until the full serialized JSON-RPC response frame
//! (caller `id`, MCP wrapper, JSON-escaped text) fits `max_response_bytes`.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

use archway_data_core::{refuse_symlink, scrub_str};
use archway_data_engine::sql_guard::{Dialect as SqlDialect, validate_readonly_query};
use archway_data_manifest::{DestinationSpec, StoreManifest, ensure_destination_enabled};
use chrono::{DateTime, NaiveDate, NaiveTime};
use duckdb::types::{TimeUnit, Value as DuckValue};
use duckdb::{AccessMode, Config, Connection};
use serde_json::{Map, Value, json};

use crate::paths::{is_plain_file_name, pin_regular_file, verify_identity};
use crate::tools::{Args, FrameBudget, ToolError, serialized_len};
use crate::{AGENT_SURFACE_CONTRACT, McpServerConfig};

/// Longest SQL text accepted (64 KiB).
pub(crate) const MAX_SQL_BYTES: usize = 64 * 1024;
/// The store-wide snapshot target name.
pub(crate) const STORE_SNAPSHOT_TARGET: &str = "store_snapshot";
/// Wall-clock budget for one query.
const QUERY_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest driver error message surfaced.
const MAX_ERROR_CHARS: usize = 240;

fn analytics_dir(
    manifest: &StoreManifest,
    destination: &DestinationSpec,
) -> Result<PathBuf, ToolError> {
    let unsupported = || {
        ToolError::new(
            "target_unsupported",
            "target destination is not a local DuckDB analytics database",
        )
    };
    ensure_destination_enabled(destination).map_err(|_| unsupported())?;
    let DestinationSpec::DuckDb {
        analytics_subdir, ..
    } = destination
    else {
        return Err(unsupported());
    };
    if !is_plain_file_name(analytics_subdir) {
        return Err(unsupported());
    }
    Ok(manifest.work_root.join(analytics_subdir))
}

/// Resolve `target` strictly from the manifest. Callers never supply a path.
pub(crate) fn resolve_target(manifest: &StoreManifest, target: &str) -> Result<PathBuf, ToolError> {
    let (dir, filename) = if target == STORE_SNAPSHOT_TARGET {
        (
            analytics_dir(manifest, &manifest.destination)?,
            manifest.store_views.snapshot_filename.as_str(),
        )
    } else {
        let connector = manifest.connector(target).ok_or_else(|| {
            ToolError::new("unknown_target", "target must be \"store_snapshot\" or a connector name declared in the pinned manifest")
        })?;
        let transform = connector.transform.as_ref().ok_or_else(|| {
            ToolError::new(
                "target_unsupported",
                "connector has no analytics database (no transform configured)",
            )
        })?;
        (
            analytics_dir(manifest, &connector.destination)?,
            transform.analytics_database_filename.as_str(),
        )
    };
    if !is_plain_file_name(filename) {
        return Err(ToolError::new(
            "target_unsupported",
            "analytics database filename is not a plain file name",
        ));
    }
    Ok(dir.join(filename))
}

fn open_readonly(path: &std::path::Path) -> Result<Connection, ToolError> {
    let (_pin, identity) = pin_regular_file(path)?;
    let mut wal = path.as_os_str().to_owned();
    wal.push(".wal");
    refuse_symlink(std::path::Path::new(&wal))
        .map_err(|_| ToolError::new("symlink_refused", "database WAL must not be a symlink"))?;
    let failed = || {
        ToolError::new(
            "database_unreadable",
            "cannot open target database read-only",
        )
    };
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)
        .and_then(|c| c.enable_external_access(false))
        .and_then(|c| c.enable_autoload_extension(false))
        .and_then(|c| c.threads(2))
        .and_then(|c| c.max_memory("512MB"))
        .and_then(|c| c.with("autoinstall_known_extensions", "false"))
        .and_then(|c| c.with("allow_persistent_secrets", "false"))
        .and_then(|c| c.with("allow_community_extensions", "false"))
        .and_then(|c| c.with("lock_configuration", "true"))
        .map_err(|_| failed())?;
    let con = Connection::open_with_flags(path, config).map_err(|_| failed())?;
    verify_identity(path, identity)?;
    Ok(con)
}

fn time_unit_micros(unit: TimeUnit, value: i64) -> i64 {
    unit.to_micros(value)
}

fn cell(value: DuckValue, secrets: &[String]) -> Value {
    match value {
        DuckValue::Null => Value::Null,
        DuckValue::Boolean(b) => json!(b),
        DuckValue::TinyInt(v) => json!(v),
        DuckValue::SmallInt(v) => json!(v),
        DuckValue::Int(v) => json!(v),
        DuckValue::BigInt(v) => json!(v),
        DuckValue::UTinyInt(v) => json!(v),
        DuckValue::USmallInt(v) => json!(v),
        DuckValue::UInt(v) => json!(v),
        DuckValue::UBigInt(v) => json!(v),
        DuckValue::HugeInt(v) => {
            i64::try_from(v).map_or_else(|_| json!(v.to_string()), |n| json!(n))
        }
        DuckValue::UHugeInt(v) => {
            u64::try_from(v).map_or_else(|_| json!(v.to_string()), |n| json!(n))
        }
        DuckValue::Float(v) => float(f64::from(v)),
        DuckValue::Double(v) => float(v),
        // Exact decimal text: never round money through f64.
        DuckValue::Decimal(d) => json!(d.to_string()),
        DuckValue::Timestamp(unit, v) => DateTime::from_timestamp_micros(time_unit_micros(unit, v))
            .map_or(Value::Null, |t| {
                json!(t.naive_utc().format("%Y-%m-%d %H:%M:%S%.f").to_string())
            }),
        DuckValue::Date32(days) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(chrono::Duration::days(i64::from(days))))
            .map_or(Value::Null, |d| json!(d.to_string())),
        DuckValue::Time64(unit, v) => {
            let micros = time_unit_micros(unit, v);
            u32::try_from(micros.div_euclid(1_000_000))
                .ok()
                .and_then(|secs| {
                    NaiveTime::from_num_seconds_from_midnight_opt(
                        secs,
                        (micros.rem_euclid(1_000_000) * 1000) as u32,
                    )
                })
                .map_or(Value::Null, |t| json!(t.format("%H:%M:%S%.f").to_string()))
        }
        DuckValue::Interval {
            months,
            days,
            nanos,
        } => json!({"months": months, "days": days, "nanos": nanos}),
        DuckValue::Text(s) | DuckValue::Enum(s) => json!(scrub_str(&s, secrets)),
        // Never ship raw binary to an agent.
        DuckValue::Blob(b) | DuckValue::Geometry(b) => json!({"blob_bytes": b.len()}),
        DuckValue::List(items) | DuckValue::Array(items) => {
            Value::Array(items.into_iter().map(|v| cell(v, secrets)).collect())
        }
        DuckValue::Struct(fields) => Value::Object(
            fields
                .iter()
                .map(|(k, v)| (scrub_str(k, secrets), cell(v.clone(), secrets)))
                .collect::<Map<String, Value>>(),
        ),
        DuckValue::Map(entries) => Value::Array(
            entries
                .iter()
                .map(|(k, v)| json!([cell(k.clone(), secrets), cell(v.clone(), secrets)]))
                .collect(),
        ),
        DuckValue::Union(inner) => cell(*inner, secrets),
        _ => json!("<unsupported type>"),
    }
}

fn float(v: f64) -> Value {
    if v.is_finite() {
        json!(v)
    } else {
        json!(v.to_string())
    }
}

fn driver_error(err: &duckdb::Error, secrets: &[String]) -> ToolError {
    let text = err.to_string();
    let first = text.lines().next().unwrap_or_default();
    let short: String = scrub_str(first, secrets)
        .chars()
        .take(MAX_ERROR_CHARS)
        .collect();
    ToolError::new("query_failed", format!("query execution failed: {short}"))
}

struct Watchdog {
    done: Option<mpsc::Sender<()>>,
    fired: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Watchdog {
    fn start(con: &Connection) -> Self {
        let handle = con.interrupt_handle();
        let fired = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&fired);
        let (tx, rx) = mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            if matches!(
                rx.recv_timeout(QUERY_TIMEOUT),
                Err(RecvTimeoutError::Timeout)
            ) {
                flag.store(true, Ordering::SeqCst);
                handle.interrupt();
            }
        });
        Watchdog {
            done: Some(tx),
            fired,
            thread: Some(thread),
        }
    }

    fn fired(&self) -> bool {
        self.fired.load(Ordering::SeqCst)
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        drop(self.done.take());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

struct Collected {
    columns: Vec<String>,
    rows: Vec<Value>,
    truncated: bool,
}

fn execute(
    con: &Connection,
    sql: &str,
    limit: usize,
    budget: usize,
    secrets: &[String],
) -> Result<Collected, duckdb::Error> {
    let mut stmt = con.prepare(sql)?;
    let mut rows = stmt.query([])?;
    let (columns, ncol) = match rows.as_ref() {
        Some(s) => (s.column_names(), s.column_count()),
        None => (Vec::new(), 0),
    };
    let mut out = Vec::new();
    let mut used = 0usize;
    let mut truncated = false;
    while let Some(row) = rows.next()? {
        if out.len() >= limit {
            truncated = true;
            break;
        }
        let mut cells = Vec::with_capacity(ncol);
        for i in 0..ncol {
            cells.push(cell(row.get::<_, DuckValue>(i)?, secrets));
        }
        let row = Value::Array(cells);
        let size = serialized_len(&row) + 1;
        if used + size > budget {
            truncated = true;
            break;
        }
        used += size;
        out.push(row);
    }
    Ok(Collected {
        columns: columns.iter().map(|c| scrub_str(c, secrets)).collect(),
        rows: out,
        truncated,
    })
}

fn payload(target: &str, limit: usize, c: &Collected) -> Value {
    payload_n(target, limit, c, c.rows.len(), c.truncated)
}

fn payload_n(target: &str, limit: usize, c: &Collected, n: usize, truncated: bool) -> Value {
    json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_query_analytics",
        "target": target,
        "limit": limit,
        "columns": c.columns,
        "rows": &c.rows[..n],
        "row_count": n,
        "truncated": truncated,
    })
}

pub(crate) fn data_query_analytics(
    config: &McpServerConfig,
    manifest: &StoreManifest,
    budget: &FrameBudget<'_>,
    arguments: &Value,
) -> Result<Value, ToolError> {
    let secrets = budget.secrets;
    let args = Args::new(arguments, &["target", "sql", "limit"])?;
    let target = args.str("target", 128)?;
    let sql = args.str("sql", MAX_SQL_BYTES)?;
    let max = config.max_query_rows as u64;
    let limit = args.opt_int("limit", 1, max)?.unwrap_or(max) as usize;
    // The guard runs before any filesystem access or DuckDB open.
    validate_readonly_query(sql, SqlDialect::DuckDb).map_err(|_| {
        ToolError::new(
            "sql_rejected",
            "sql must be exactly one read-only SELECT query without file, network, settings, catalog or generator access",
        )
    })?;
    let path = resolve_target(manifest, target)?;
    let con = open_readonly(&path)?;
    let mut collected = {
        let watchdog = Watchdog::start(&con);
        let result = execute(&con, sql, limit, budget.max, secrets);
        match result {
            Ok(c) => c,
            Err(_) if watchdog.fired() => {
                return Err(ToolError::new(
                    "query_timeout",
                    format!("query exceeded {}s", QUERY_TIMEOUT.as_secs()),
                ));
            }
            Err(e) => return Err(driver_error(&e, secrets)),
        }
    };
    drop(con);
    // Exact byte cap on the whole serialized JSON-RPC response frame: keep the largest row
    // prefix that fits (frame size is monotonic in the row count, so binary search). When
    // even zero rows cannot fit, the caller replaces the result with `response_too_large`.
    if !budget.fits(&payload(target, limit, &collected)) {
        let (mut lo, mut hi) = (0usize, collected.rows.len().saturating_sub(1));
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            if budget.fits(&payload_n(target, limit, &collected, mid, true)) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        collected.rows.truncate(lo);
        collected.truncated = true;
    }
    Ok(payload(target, limit, &collected))
}
