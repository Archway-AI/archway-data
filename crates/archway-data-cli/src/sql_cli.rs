//! Zero-dependency, read-only inspection commands: `sql`, `tables` and `generations`.
//!
//! Every database path comes from the manifest only (`work_root/<subdir>/<file>`, plain
//! names, no symlinked component), is pinned with `O_NOFOLLOW` and re-verified after
//! DuckDB opens it `READ_ONLY` with external access, extension loading and persistent
//! secrets disabled and the configuration locked. Caller SQL must pass the shared
//! read-only guard before any file is touched. The ledger is opened only through
//! [`SyncLedger::open_read_only`], and never when it does not exist. Every value printed
//! is scrubbed against the manifest's credential values.

use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use archway_data_core::{refuse_symlink, refuse_symlink_components, scrub_str};
use archway_data_engine::sql_guard::{Dialect, validate_readonly_query};
use archway_data_ledger::{LEDGER_FILENAME, SyncLedger};
use archway_data_manifest::{
    ConnectorSpec, DestinationSpec, StoreManifest, ensure_destination_enabled,
};
use chrono::{DateTime, NaiveDate, NaiveTime};
use clap::ValueEnum;
use duckdb::types::Value as DuckValue;
use duckdb::{AccessMode, Config, Connection};
use serde_json::{Map, Value, json};

use crate::util::collect_secrets;
use crate::{CliError, load, print};

/// Default and largest `sql --limit`.
const DEFAULT_SQL_LIMIT: u64 = 100;
const MAX_SQL_LIMIT: u64 = 10_000;
/// Default and largest `generations --limit`.
const DEFAULT_GENERATION_LIMIT: u64 = 100;
const MAX_GENERATION_LIMIT: u64 = 1000;
/// Longest SQL text accepted (64 KiB).
const MAX_SQL_BYTES: usize = 64 * 1024;
/// Wall-clock budget for one statement.
const QUERY_TIMEOUT: Duration = Duration::from_secs(60);
/// Default and largest `tables --timeout-seconds`: one budget for the whole inspection.
const MAX_TABLES_TIMEOUT_SECS: u64 = 60;
/// Most relations `tables` lists per database.
const MAX_RELATIONS: usize = 1000;
/// Longest driver error text surfaced.
const MAX_ERROR_CHARS: usize = 240;
/// Digest prefix length shown by `generations`.
const DIGEST_PREFIX: usize = 12;
/// Prefix of archway-data's own bookkeeping tables and schemas.
const INTERNAL_PREFIX: &str = "_archway_";

/// `sql` output formats.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub(crate) enum SqlFormat {
    /// Aligned text table.
    #[default]
    Table,
    /// One JSON document.
    Json,
    /// One JSON object per row.
    Jsonl,
    /// RFC 4180 CSV with a header row.
    Csv,
}

/// `tables` and `generations` output formats.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub(crate) enum ListFormat {
    /// Aligned text table.
    #[default]
    Table,
    /// One JSON document.
    Json,
}

#[derive(clap::Args)]
pub(crate) struct SqlArgs {
    #[arg(long)]
    manifest: PathBuf,
    #[arg(long)]
    connector: String,
    /// Exactly one read-only SELECT (no DDL, DML, COPY, ATTACH, settings or file reads).
    #[arg(long)]
    query: String,
    #[arg(long, value_enum, default_value_t)]
    format: SqlFormat,
    /// Row cap, clamped to [1, 10000] (default 100).
    #[arg(long)]
    limit: Option<u64>,
    /// Query the connector's analytics DuckDB instead of its raw DuckDB.
    #[arg(long)]
    analytics: bool,
}

#[derive(clap::Args)]
pub(crate) struct TablesArgs {
    #[arg(long)]
    manifest: PathBuf,
    /// Restrict to one connector (default: every enabled connector).
    #[arg(long)]
    connector: Option<String>,
    #[arg(long, value_enum, default_value_t)]
    format: ListFormat,
    /// Wall-clock budget for the whole inspection, clamped to [1, 60] (default 60).
    #[arg(long)]
    timeout_seconds: Option<u64>,
}

#[derive(clap::Args)]
pub(crate) struct GenerationsArgs {
    #[arg(long)]
    manifest: PathBuf,
    /// Restrict to one connector.
    #[arg(long)]
    connector: Option<String>,
    /// Rows listed, clamped to [1, 1000] (default 100).
    #[arg(long)]
    limit: Option<u64>,
    #[arg(long, value_enum, default_value_t)]
    format: ListFormat,
}

fn connector<'m>(manifest: &'m StoreManifest, name: &str) -> Result<&'m ConnectorSpec, CliError> {
    manifest
        .connector(name)
        .ok_or_else(|| CliError::failure("connector is not declared in the manifest"))
}

fn selected<'m>(
    manifest: &'m StoreManifest,
    name: Option<&str>,
) -> Result<Vec<&'m ConnectorSpec>, CliError> {
    match name {
        Some(name) => Ok(vec![connector(manifest, name)?]),
        None => Ok(manifest.connectors.iter().filter(|c| c.enabled).collect()),
    }
}

/// One plain file name (no separators, not hidden).
fn plain(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && !name.starts_with('.')
        && !name.contains(['/', '\\', '\0'])
}

/// Why a connector has no inspectable database (a stable machine-readable reason).
#[derive(Debug)]
struct Unavailable {
    reason: &'static str,
    message: &'static str,
}

impl Unavailable {
    fn new(reason: &'static str, message: &'static str) -> Self {
        Unavailable { reason, message }
    }
}

impl From<Unavailable> for CliError {
    fn from(u: Unavailable) -> Self {
        CliError::failure(u.message)
    }
}

/// `work_root/<subdir>/<file>` of the connector's raw (or analytics) DuckDB.
fn database_path(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    analytics: bool,
) -> Result<PathBuf, Unavailable> {
    let not_duckdb = || {
        Unavailable::new(
            "destination_not_duckdb",
            "connector destination is not an enabled local DuckDB database",
        )
    };
    ensure_destination_enabled(&connector.destination).map_err(|_| not_duckdb())?;
    let DestinationSpec::DuckDb {
        raw_subdir,
        analytics_subdir,
    } = &connector.destination
    else {
        return Err(not_duckdb());
    };
    let (subdir, file) = if analytics {
        let transform = connector.transform.as_ref().ok_or_else(|| {
            Unavailable::new(
                "no_transform",
                "connector has no transform, so no analytics database",
            )
        })?;
        (analytics_subdir, &transform.analytics_database_filename)
    } else {
        (raw_subdir, &connector.database_filename)
    };
    if !plain(subdir) || !plain(file) {
        return Err(Unavailable::new(
            "path_unsafe",
            "database directory and file name must be plain names",
        ));
    }
    Ok(manifest.work_root.join(subdir).join(file))
}

/// Open `path` read-only after pinning its inode with `O_NOFOLLOW`; re-verify after.
fn open_readonly(path: &Path) -> Result<Connection, Unavailable> {
    let symlink = || {
        Unavailable::new(
            "symlink_refused",
            "database path must not be or traverse a symlink",
        )
    };
    let unreadable =
        || Unavailable::new("database_unreadable", "database cannot be opened read-only");
    refuse_symlink_components(path).map_err(|_| symlink())?;
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(Unavailable::new(
                "database_missing",
                "database does not exist yet",
            ));
        }
        Err(_) => return Err(unreadable()),
    };
    if meta.file_type().is_symlink() {
        return Err(symlink());
    }
    if !meta.is_file() {
        return Err(unreadable());
    }
    let pinned: File = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                symlink()
            } else {
                unreadable()
            }
        })?;
    let identity = pinned
        .metadata()
        .map(|m| (m.dev(), m.ino()))
        .map_err(|_| unreadable())?;
    let mut wal = path.as_os_str().to_owned();
    wal.push(".wal");
    refuse_symlink(Path::new(&wal)).map_err(|_| symlink())?;
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)
        .and_then(|c| c.enable_external_access(false))
        .and_then(|c| c.enable_autoload_extension(false))
        .and_then(|c| c.threads(2))
        .and_then(|c| c.max_memory("1GB"))
        .and_then(|c| c.with("autoinstall_known_extensions", "false"))
        .and_then(|c| c.with("allow_persistent_secrets", "false"))
        .and_then(|c| c.with("allow_community_extensions", "false"))
        .and_then(|c| c.with("lock_configuration", "true"))
        .map_err(|_| unreadable())?;
    let con = Connection::open_with_flags(path, config).map_err(|_| unreadable())?;
    let after = std::fs::symlink_metadata(path).map_err(|_| symlink())?;
    if after.file_type().is_symlink() || (after.dev(), after.ino()) != identity {
        return Err(Unavailable::new(
            "symlink_refused",
            "database path changed while opening",
        ));
    }
    drop(pinned);
    Ok(con)
}

/// Interrupts the connection's running statement once `deadline` passes.
struct Watchdog {
    done: Option<mpsc::Sender<()>>,
    fired: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Watchdog {
    fn start(con: &Connection, deadline: Instant) -> Self {
        let handle = con.interrupt_handle();
        let fired = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&fired);
        let (done, rx) = mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            let left = deadline.saturating_duration_since(Instant::now());
            if rx.recv_timeout(left) == Err(mpsc::RecvTimeoutError::Timeout) {
                flag.store(true, Ordering::SeqCst);
                handle.interrupt();
            }
        });
        Watchdog {
            done: Some(done),
            fired,
            thread: Some(thread),
        }
    }

    /// Whether the deadline passed and the connection was interrupted.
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

fn driver_error(err: &duckdb::Error, secrets: &[String]) -> CliError {
    let text = err.to_string();
    let first: String = scrub_str(text.lines().next().unwrap_or_default(), secrets)
        .chars()
        .take(MAX_ERROR_CHARS)
        .collect();
    CliError::failure(format!("query failed: {first}"))
}

fn float(v: f64) -> Value {
    if v.is_finite() {
        json!(v)
    } else {
        json!(v.to_string())
    }
}

/// One DuckDB value as JSON: exact decimal text, ISO dates and times, scrubbed strings,
/// never raw binary.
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
        DuckValue::Decimal(d) => json!(d.to_string()),
        DuckValue::Timestamp(unit, v) => DateTime::from_timestamp_micros(unit.to_micros(v))
            .map_or(Value::Null, |t| {
                json!(t.naive_utc().format("%Y-%m-%d %H:%M:%S%.f").to_string())
            }),
        DuckValue::Date32(days) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(chrono::Duration::days(i64::from(days))))
            .map_or(Value::Null, |d| json!(d.to_string())),
        DuckValue::Time64(unit, v) => {
            let micros = unit.to_micros(v);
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

struct QueryResult {
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    truncated: bool,
}

/// Output column names made unique, in order: a repeated name gets the first `_2`,
/// `_3`, ... suffix that no other column uses, so no format ever merges two columns.
fn unique_columns(names: Vec<String>) -> Vec<String> {
    let original: HashSet<String> = names.iter().cloned().collect();
    let mut used = HashSet::new();
    names
        .into_iter()
        .map(|name| {
            let mut unique = name.clone();
            let mut n = 1u64;
            while !used.insert(unique.clone()) {
                n += 1;
                unique = format!("{name}_{n}");
                while original.contains(&unique) {
                    n += 1;
                    unique = format!("{name}_{n}");
                }
            }
            unique
        })
        .collect()
}

fn execute(
    con: &Connection,
    sql: &str,
    limit: usize,
    secrets: &[String],
) -> Result<QueryResult, duckdb::Error> {
    let _watchdog = Watchdog::start(con, Instant::now() + QUERY_TIMEOUT);
    let mut stmt = con.prepare(sql)?;
    let mut rows = stmt.query([])?;
    let (columns, ncol) = match rows.as_ref() {
        Some(s) => (s.column_names(), s.column_count()),
        None => (Vec::new(), 0),
    };
    let mut out = Vec::new();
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
        out.push(cells);
    }
    Ok(QueryResult {
        // Scrubbed first: two names may only collide once their secrets are redacted.
        columns: unique_columns(columns.iter().map(|c| scrub_str(c, secrets)).collect()),
        rows: out,
        truncated,
    })
}

/// Display text of one cell.
fn display(value: &Value) -> String {
    match value {
        Value::Null => "NULL".into(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// An aligned table with a `+---+` frame; control characters are escaped.
fn render_table(columns: &[String], rows: &[Vec<String>]) -> String {
    let escape = |s: &str| {
        s.replace('\\', "\\\\")
            .replace('\n', "\\n")
            .replace('\r', "\\r")
            .replace('\t', "\\t")
    };
    let header: Vec<String> = columns.iter().map(|c| escape(c)).collect();
    let body: Vec<Vec<String>> = rows
        .iter()
        .map(|r| r.iter().map(|c| escape(c)).collect())
        .collect();
    let mut widths: Vec<usize> = header.iter().map(|c| c.chars().count()).collect();
    for row in &body {
        for (w, c) in widths.iter_mut().zip(row) {
            *w = (*w).max(c.chars().count());
        }
    }
    let rule = format!(
        "+{}+\n",
        widths
            .iter()
            .map(|w| "-".repeat(w + 2))
            .collect::<Vec<_>>()
            .join("+")
    );
    let line = |cells: &[String]| {
        let padded: Vec<String> = cells
            .iter()
            .zip(&widths)
            .map(|(c, w)| format!(" {c}{} ", " ".repeat(w - c.chars().count())))
            .collect();
        format!("|{}|\n", padded.join("|"))
    };
    let mut out = rule.clone();
    out.push_str(&line(&header));
    out.push_str(&rule);
    for row in &body {
        out.push_str(&line(row));
    }
    out.push_str(&rule);
    out
}

fn footer(n: usize, noun: (&str, &str), truncated: Option<u64>) -> String {
    let word = if n == 1 { noun.0 } else { noun.1 };
    match truncated {
        Some(limit) => format!("({n} {word}, truncated at --limit {limit})\n"),
        None => format!("({n} {word})\n"),
    }
}

fn csv_field(value: &Value) -> String {
    let text = match value {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    if text.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text
    }
}

/// Write already-scrubbed text, scrubbing once more as a last line of defence.
fn emit(text: &str, secrets: &[String]) {
    print!("{}", scrub_str(text, secrets));
}

/// `archway-data sql`.
pub(crate) fn sql(args: SqlArgs, env: &HashMap<String, String>) -> Result<i32, CliError> {
    let manifest = load(&args.manifest)?;
    let secrets = collect_secrets(&manifest, env);
    let refused = || {
        CliError::failure(
            "query must be exactly one read-only SELECT without file, network, settings, catalog or generator access",
        )
    };
    if args.query.len() > MAX_SQL_BYTES {
        return Err(refused());
    }
    // The guard runs before any database file is touched.
    validate_readonly_query(&args.query, Dialect::DuckDb).map_err(|_| refused())?;
    let limit = args
        .limit
        .unwrap_or(DEFAULT_SQL_LIMIT)
        .clamp(1, MAX_SQL_LIMIT);
    let spec = connector(&manifest, &args.connector)?;
    let path = database_path(&manifest, spec, args.analytics)?;
    let con = open_readonly(&path)?;
    let result = execute(&con, &args.query, limit as usize, &secrets)
        .map_err(|e| driver_error(&e, &secrets))?;
    drop(con);
    let database = if args.analytics { "analytics" } else { "raw" };
    match args.format {
        SqlFormat::Json => print(&json!({
            "status": "ok",
            "command": "sql",
            "connector": spec.name,
            "database": database,
            "columns": result.columns,
            "rows": result.rows,
            "row_count": result.rows.len(),
            "limit": limit,
            "truncated": result.truncated,
        })),
        SqlFormat::Jsonl => {
            let mut out = String::new();
            for row in &result.rows {
                let object: Map<String, Value> = result
                    .columns
                    .iter()
                    .cloned()
                    .zip(row.iter().cloned())
                    .collect();
                out.push_str(&Value::Object(object).to_string());
                out.push('\n');
            }
            emit(&out, &secrets);
        }
        SqlFormat::Csv => {
            let mut out = String::new();
            let header: Vec<Value> = result.columns.iter().map(|c| json!(c)).collect();
            for row in std::iter::once(&header).chain(&result.rows) {
                let fields: Vec<String> = row.iter().map(csv_field).collect();
                out.push_str(&fields.join(","));
                out.push_str("\r\n");
            }
            emit(&out, &secrets);
        }
        SqlFormat::Table => {
            let rows: Vec<Vec<String>> = result
                .rows
                .iter()
                .map(|r| r.iter().map(display).collect())
                .collect();
            let mut out = render_table(&result.columns, &rows);
            out.push_str(&footer(
                rows.len(),
                ("row", "rows"),
                result.truncated.then_some(limit),
            ));
            emit(&out, &secrets);
        }
    }
    Ok(0)
}

/// Fixed catalog query: no caller text ever reaches it.
const RELATIONS_SQL: &str = "SELECT t.table_schema, t.table_name, t.table_type, \
     (SELECT count(*) FROM information_schema.columns c WHERE c.table_catalog = t.table_catalog \
      AND c.table_schema = t.table_schema AND c.table_name = t.table_name) AS column_count \
     FROM information_schema.tables t \
     WHERE t.table_catalog = current_database() AND t.table_type IN ('BASE TABLE', 'VIEW') \
     AND t.table_schema NOT IN ('information_schema', 'pg_catalog') \
     ORDER BY t.table_schema, t.table_name";

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `(schema, name, is_view, columns, rows)` of every non-internal relation.
type Relation = (String, String, bool, i64, Option<i64>);

/// One database's relations. `timed_out` means the deadline passed before the listing
/// was finished: the counts not reached or interrupted stay `None`.
struct Listing {
    relations: Vec<Relation>,
    truncated: bool,
    timed_out: bool,
}

fn catalog(con: &Connection) -> Result<(Vec<Relation>, bool), duckdb::Error> {
    let mut out = Vec::new();
    let mut stmt = con.prepare(RELATIONS_SQL)?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let (schema, name): (String, String) = (row.get(0)?, row.get(1)?);
        if schema.starts_with(INTERNAL_PREFIX) || name.starts_with(INTERNAL_PREFIX) {
            continue;
        }
        if out.len() >= MAX_RELATIONS {
            return Ok((out, true));
        }
        let kind: String = row.get(2)?;
        out.push((schema, name, kind == "VIEW", row.get(3)?, None));
    }
    Ok((out, false))
}

/// The relations of one open database and their row counts. The deadline is read from
/// `now` after the catalog query and before and after every count, the last included,
/// while the watchdog interrupts whichever statement is running when it passes.
fn relations(
    con: &Connection,
    deadline: Instant,
    now: impl Fn() -> Instant,
) -> Result<Listing, duckdb::Error> {
    let watchdog = Watchdog::start(con, deadline);
    let expired = || watchdog.fired() || now() >= deadline;
    let (mut relations, truncated) = match catalog(con) {
        Ok(found) => found,
        Err(_) if expired() => (Vec::new(), false),
        Err(e) => return Err(e),
    };
    let mut timed_out = expired();
    for relation in &mut relations {
        if timed_out || expired() {
            timed_out = true;
            break;
        }
        let count = format!(
            "SELECT count(*) FROM {}.{}",
            quote_ident(&relation.0),
            quote_ident(&relation.1)
        );
        if validate_readonly_query(&count, Dialect::DuckDb).is_err() {
            continue;
        }
        // An error is a relation that cannot be counted (a view over a dropped table),
        // or the watchdog's interrupt, which the check below reports as the timeout.
        if let Ok(rows) = con.query_row(&count, [], |r| r.get::<_, i64>(0)) {
            relation.4 = Some(rows);
        }
        // A count that finished past the deadline still exhausted the budget.
        timed_out = expired();
    }
    Ok(Listing {
        relations,
        truncated,
        timed_out,
    })
}

/// What `tables` does with a connector once the open of its database has returned: list
/// it, skip it for a reason (`Err(Ok)`), or fail the command (`Err(Err)`). `expired` is
/// the deadline read after the open, and it wins over the failure of a connector asked
/// for by name: that run timed out, whatever the open returned.
fn after_open<C>(
    opened: Result<C, Unavailable>,
    expired: bool,
    named: bool,
) -> Result<C, Result<&'static str, Unavailable>> {
    match opened {
        Ok(_) if expired => Err(Ok("timed_out")),
        Ok(con) => Ok(con),
        Err(_) if named && expired => Err(Ok("timed_out")),
        // A connector asked for by name must be inspectable; only the default
        // every-connector listing skips.
        Err(u) if named => Err(Err(u)),
        Err(u) => Err(Ok(u.reason)),
    }
}

/// `archway-data tables`.
pub(crate) fn tables(args: TablesArgs, env: &HashMap<String, String>) -> Result<i32, CliError> {
    let manifest = load(&args.manifest)?;
    let secrets = collect_secrets(&manifest, env);
    let timeout = args
        .timeout_seconds
        .unwrap_or(MAX_TABLES_TIMEOUT_SECS)
        .clamp(1, MAX_TABLES_TIMEOUT_SECS);
    let deadline = Instant::now() + Duration::from_secs(timeout);
    let mut listed = Vec::new();
    let mut skipped = Vec::new();
    let mut truncated = false;
    let mut timed_out = false;
    for spec in selected(&manifest, args.connector.as_deref())? {
        if timed_out || Instant::now() >= deadline {
            timed_out = true;
            skipped.push(json!({"connector": spec.name, "reason": "timed_out"}));
            continue;
        }
        let opened = database_path(&manifest, spec, false).and_then(|p| open_readonly(&p));
        // No statement runs during the open, so nothing can interrupt it: the deadline
        // is read again as soon as it returns.
        let expired = Instant::now() >= deadline;
        timed_out |= expired;
        let con = match after_open(opened, expired, args.connector.is_some()) {
            Ok(con) => con,
            Err(Ok(reason)) => {
                skipped.push(json!({"connector": spec.name, "reason": reason}));
                continue;
            }
            Err(Err(u)) => {
                return Err(CliError::failure(scrub_str(
                    &format!(
                        "connector {} cannot be inspected ({}): {}",
                        spec.name, u.reason, u.message
                    ),
                    &secrets,
                )));
            }
        };
        let found =
            relations(&con, deadline, Instant::now).map_err(|e| driver_error(&e, &secrets))?;
        truncated |= found.truncated;
        timed_out |= found.timed_out;
        for (schema, name, view, columns, rows) in found.relations {
            let schema = scrub_str(&schema, &secrets);
            listed.push(json!({
                "connector": spec.name,
                "database": "raw",
                "compat_view": view && schema.ends_with("_fivetran"),
                "schema": schema,
                "name": scrub_str(&name, &secrets),
                "kind": if view { "view" } else { "table" },
                "columns": columns,
                "rows": rows,
            }));
        }
    }
    match args.format {
        ListFormat::Json => print(&json!({
            "status": if timed_out { "timed_out" } else { "ok" },
            "command": "tables",
            "tables": listed,
            "skipped": skipped,
            "truncated": truncated,
            "timed_out": timed_out,
            "timeout_seconds": timeout,
        })),
        ListFormat::Table => {
            let columns = ["connector", "schema", "name", "kind", "columns", "rows"];
            let rows: Vec<Vec<String>> = listed
                .iter()
                .map(|t| columns.iter().map(|k| display(&t[*k])).collect())
                .collect();
            let mut out = render_table(&columns.map(String::from), &rows);
            out.push_str(&footer(rows.len(), ("relation", "relations"), None));
            out.push_str(&incomplete_notice(&skipped, truncated, timed_out, timeout));
            emit(&out, &secrets);
        }
    }
    // A listing cut short by the deadline is a failure, with what was read still shown.
    Ok(if timed_out { 2 } else { 0 })
}

/// What `tables --format table` prints below a listing that is not the whole picture.
fn incomplete_notice(skipped: &[Value], truncated: bool, timed_out: bool, timeout: u64) -> String {
    let mut out = String::new();
    for s in skipped {
        out.push_str(&format!(
            "skipped {}: {}\n",
            display(&s["connector"]),
            display(&s["reason"])
        ));
    }
    if truncated {
        out.push_str(&format!(
            "warning: listing truncated at {MAX_RELATIONS} relations per database\n"
        ));
    }
    if !skipped.is_empty() {
        let noun = if skipped.len() == 1 {
            "connector"
        } else {
            "connectors"
        };
        out.push_str(&format!(
            "warning: {} {noun} skipped; the listing is incomplete\n",
            skipped.len()
        ));
    }
    if timed_out {
        out.push_str(&format!(
            "error: inspection timed out after {timeout}s; the listing is incomplete\n"
        ));
    }
    out
}

fn prefix(digest: &str) -> String {
    digest.chars().take(DIGEST_PREFIX).collect()
}

/// `archway-data generations`.
pub(crate) fn generations(
    args: GenerationsArgs,
    env: &HashMap<String, String>,
) -> Result<i32, CliError> {
    let manifest = load(&args.manifest)?;
    let secrets = collect_secrets(&manifest, env);
    let specs = selected(&manifest, args.connector.as_deref())?;
    let limit = args
        .limit
        .unwrap_or(DEFAULT_GENERATION_LIMIT)
        .clamp(1, MAX_GENERATION_LIMIT);
    let ledger_path = manifest.state_root.join(LEDGER_FILENAME);
    refuse_symlink_components(&ledger_path)
        .map_err(|_| CliError::failure("sync ledger path must not traverse a symlink"))?;
    if !std::fs::symlink_metadata(&ledger_path).is_ok_and(|m| m.is_file()) {
        return Err(CliError::failure(
            "sync ledger not found; nothing was created",
        ));
    }
    let unreadable = |_| CliError::failure("cannot read the sync ledger read-only");
    let ledger = SyncLedger::open_read_only(&manifest.state_root).map_err(unreadable)?;
    let mut rows = Vec::new();
    let mut without = Vec::new();
    for spec in specs {
        match ledger.raw_generation(&spec.name).map_err(unreadable)? {
            Some(g) => rows.push(json!({
                "connector": g.connector_name,
                "generation_sha256": g.generation_sha256,
                "generation_prefix": prefix(&g.generation_sha256),
                "complete_sync_verified": g.complete_sync_verified,
                "account_id": g.account_id.map(|a| scrub_str(&a, &secrets)),
                "spec_sha256_prefix": g.spec_sha256.as_deref().map(prefix),
                "spec_sha256": g.spec_sha256,
                "source": g.source,
                "run_id": g.run_id,
                "db_bytes": g.db_bytes,
                "recorded_at_utc": g.recorded_at_utc,
            })),
            None => without.push(spec.name.clone()),
        }
    }
    let truncated = rows.len() as u64 > limit;
    rows.truncate(limit as usize);
    match args.format {
        ListFormat::Json => print(&json!({
            "status": "ok",
            "command": "generations",
            "generations": rows,
            "connectors_without_generation": without,
            "limit": limit,
            "truncated": truncated,
        })),
        ListFormat::Table => {
            let columns = [
                ("connector", "connector"),
                ("generation", "generation_prefix"),
                ("verified", "complete_sync_verified"),
                ("account_id", "account_id"),
                ("spec", "spec_sha256_prefix"),
                ("source", "source"),
                ("recorded_at_utc", "recorded_at_utc"),
            ];
            let table: Vec<Vec<String>> = rows
                .iter()
                .map(|g| columns.iter().map(|(_, k)| display(&g[*k])).collect())
                .collect();
            let header: Vec<String> = columns.iter().map(|(h, _)| (*h).to_owned()).collect();
            let mut out = render_table(&header, &table);
            out.push_str(&footer(
                table.len(),
                ("generation", "generations"),
                truncated.then_some(limit),
            ));
            if !without.is_empty() {
                out.push_str(&format!("no generation recorded: {}\n", without.join(", ")));
            }
            emit(&out, &secrets);
        }
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deadline_that_passed_during_the_open_outranks_the_open_failure() {
        let missing =
            || open_readonly(Path::new("/nonexistent-archway-data/raw.duckdb")).map(|_| ());
        assert!(missing().is_err());
        let reason = |outcome: Result<(), Result<&'static str, Unavailable>>| match outcome {
            Ok(()) => "listed",
            Err(Ok(reason)) => reason,
            Err(Err(_)) => "failed",
        };
        // Asked for by name: the failed open is the error, unless the deadline passed.
        assert_eq!(reason(after_open(missing(), false, true)), "failed");
        assert_eq!(reason(after_open(missing(), true, true)), "timed_out");
        // The every-connector listing keeps the reason the database was skipped for.
        let skipped = missing().unwrap_err().reason;
        assert_eq!(reason(after_open(missing(), false, false)), skipped);
        assert_eq!(reason(after_open(missing(), true, false)), skipped);
        // An open that succeeded too late is not listed either.
        assert_eq!(reason(after_open(Ok(()), true, true)), "timed_out");
        assert_eq!(reason(after_open(Ok(()), true, false)), "timed_out");
        assert_eq!(reason(after_open(Ok(()), false, true)), "listed");
    }

    #[test]
    fn tables_are_aligned_by_character_count() {
        let out = render_table(
            &["a".into(), "bé".into()],
            &[vec!["ümlaut".into(), "x\ny".into()]],
        );
        assert_eq!(
            out,
            "+--------+------+\n| a      | bé   |\n+--------+------+\n| ümlaut | x\\ny |\n+--------+------+\n"
        );
    }

    #[test]
    fn csv_fields_quote_only_when_needed() {
        assert_eq!(csv_field(&json!("plain")), "plain");
        assert_eq!(csv_field(&json!("a,b")), "\"a,b\"");
        assert_eq!(csv_field(&json!("say \"hi\"")), "\"say \"\"hi\"\"\"");
        assert_eq!(csv_field(&json!("two\nlines")), "\"two\nlines\"");
        assert_eq!(csv_field(&Value::Null), "");
        assert_eq!(csv_field(&json!(1.5)), "1.5");
    }

    #[test]
    fn duplicate_column_names_get_the_first_free_suffix() {
        let unique = |names: &[&str]| unique_columns(names.iter().map(|n| (*n).into()).collect());
        assert_eq!(unique(&["a", "b"]), ["a", "b"]);
        assert_eq!(unique(&["a", "a", "a"]), ["a", "a_2", "a_3"]);
        assert_eq!(unique(&["a", "a", "a_2", "a"]), ["a", "a_3", "a_2", "a_4"]);
        assert_eq!(unique(&["a_2", "a", "a"]), ["a_2", "a", "a_3"]);
        assert_eq!(unique(&["", ""]), ["", "_2"]);
    }

    /// `relations` under a clock that reads as past the deadline from its `expires_at`-th
    /// reading on. Returns the listing and how often the clock was read.
    fn listed_with_expiry(con: &Connection, expires_at: usize) -> (Listing, usize) {
        let start = Instant::now();
        // Far enough away that the watchdog never interrupts: only the clock expires.
        let deadline = start + Duration::from_secs(3600);
        let readings = std::cell::Cell::new(0);
        let listing = relations(con, deadline, || {
            readings.set(readings.get() + 1);
            if readings.get() >= expires_at {
                deadline
            } else {
                start
            }
        })
        .unwrap();
        (listing, readings.get())
    }

    #[test]
    fn a_deadline_passing_at_any_point_of_a_listing_times_it_out() {
        let con = Connection::open_in_memory().unwrap();
        con.execute_batch(
            "CREATE TABLE first AS SELECT 1 AS id;
             CREATE TABLE last AS SELECT * FROM range(3);",
        )
        .unwrap();
        let counted = |l: &Listing| l.relations.iter().filter(|r| r.4.is_some()).count();
        let mut timed_out_after_the_final_count = false;
        let mut expires_at = 1;
        loop {
            let (listing, readings) = listed_with_expiry(&con, expires_at);
            assert_eq!(listing.relations.len(), 2);
            if readings < expires_at {
                // The deadline never passed: the listing is complete.
                assert!(!listing.timed_out);
                assert_eq!(listing.relations[0].4, Some(1));
                assert_eq!(listing.relations[1].4, Some(3));
                break;
            }
            assert!(
                listing.timed_out,
                "deadline passed at clock reading {expires_at} of {readings}, yet the listing \
                 is reported complete"
            );
            timed_out_after_the_final_count |= counted(&listing) == 2;
            expires_at += 1;
        }
        // The budget can run out during the very last count: that is a timeout too.
        assert!(timed_out_after_the_final_count);
        // It is checked before the first count and after the last, not only in between.
        assert!(expires_at > 2, "{expires_at}");

        // A database without relations still honours the deadline.
        let empty = Connection::open_in_memory().unwrap();
        assert!(listed_with_expiry(&empty, 1).0.timed_out);
        assert!(!listed_with_expiry(&empty, usize::MAX).0.timed_out);
    }

    #[test]
    fn incomplete_listings_are_announced() {
        assert_eq!(incomplete_notice(&[], false, false, 60), "");
        assert_eq!(
            incomplete_notice(
                &[
                    json!({"connector": "a", "reason": "database_missing"}),
                    json!({"connector": "b", "reason": "timed_out"})
                ],
                true,
                true,
                5
            ),
            "skipped a: database_missing\nskipped b: timed_out\n\
             warning: listing truncated at 1000 relations per database\n\
             warning: 2 connectors skipped; the listing is incomplete\n\
             error: inspection timed out after 5s; the listing is incomplete\n"
        );
    }

    #[test]
    fn footers_pluralize_and_report_truncation() {
        assert_eq!(footer(1, ("row", "rows"), None), "(1 row)\n");
        assert_eq!(
            footer(2, ("row", "rows"), Some(2)),
            "(2 rows, truncated at --limit 2)\n"
        );
    }
}
