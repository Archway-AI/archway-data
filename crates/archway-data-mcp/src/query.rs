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
use archway_data_manifest::{
    ConnectorSpec, DestinationSpec, StoreManifest, ensure_destination_enabled,
};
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
pub(crate) const QUERY_TIMEOUT: Duration = Duration::from_secs(30);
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

/// Prefix selecting a connector's raw DuckDB explicitly (`raw:<connector>`).
pub(crate) const RAW_TARGET_PREFIX: &str = "raw:";

/// A database resolved strictly from the pinned manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedTarget {
    /// `work_root/<subdir>/<file>`; never caller-supplied.
    pub(crate) path: PathBuf,
    /// `store_snapshot`, `analytics` or `raw`.
    pub(crate) kind: &'static str,
}

fn unknown_target() -> ToolError {
    ToolError::new(
        "unknown_target",
        "target must be \"store_snapshot\", a connector name, or \"raw:<connector>\" declared in the pinned manifest",
    )
}

fn plain(dir: PathBuf, filename: &str, kind: &'static str) -> Result<ResolvedTarget, ToolError> {
    if !is_plain_file_name(filename) {
        return Err(ToolError::new(
            "target_unsupported",
            "database filename is not a plain file name",
        ));
    }
    Ok(ResolvedTarget {
        path: dir.join(filename),
        kind,
    })
}

/// `work_root/<raw_subdir>/<database_filename>` for `connector`: where native sources land
/// `src_<connector>.*` tables and `<connector>_fivetran.*` compatibility views.
fn raw_target(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
) -> Result<ResolvedTarget, ToolError> {
    let unsupported = || {
        ToolError::new(
            "target_unsupported",
            "connector destination is not a local DuckDB database",
        )
    };
    ensure_destination_enabled(&connector.destination).map_err(|_| unsupported())?;
    let DestinationSpec::DuckDb { raw_subdir, .. } = &connector.destination else {
        return Err(unsupported());
    };
    if !is_plain_file_name(raw_subdir) {
        return Err(unsupported());
    }
    plain(
        manifest.work_root.join(raw_subdir),
        &connector.database_filename,
        "raw",
    )
}

/// Resolve `target` strictly from the manifest. Callers never supply a path.
///
/// * `store_snapshot` — the store-wide snapshot database;
/// * `raw:<connector>` — the connector's raw DuckDB;
/// * `<connector>` — its analytics database when a transform is configured and the file
///   exists, otherwise its raw DuckDB.
pub(crate) fn resolve_target(
    manifest: &StoreManifest,
    target: &str,
) -> Result<ResolvedTarget, ToolError> {
    if target == STORE_SNAPSHOT_TARGET {
        return plain(
            analytics_dir(manifest, &manifest.destination)?,
            manifest.store_views.snapshot_filename.as_str(),
            "store_snapshot",
        );
    }
    if let Some(name) = target.strip_prefix(RAW_TARGET_PREFIX) {
        let connector = manifest.connector(name).ok_or_else(unknown_target)?;
        return raw_target(manifest, connector);
    }
    let connector = manifest.connector(target).ok_or_else(unknown_target)?;
    if let Some(transform) = &connector.transform {
        let analytics = plain(
            analytics_dir(manifest, &connector.destination)?,
            transform.analytics_database_filename.as_str(),
            "analytics",
        )?;
        if analytics_or_raw(&analytics.path)? {
            return Ok(analytics);
        }
    }
    raw_target(manifest, connector)
}

/// Whether a transform connector's analytics database should be queried (`true`) or the
/// connector falls back to its raw DuckDB (`false`). Only a missing analytics file
/// (`NotFound`) falls back; any other inspection error (permission denied, a file where a
/// directory is expected, ...) is reported instead of silently switching datasets.
/// `symlink_metadata`: a planted symlink still resolves here and is refused by the pin.
fn analytics_or_raw(path: &std::path::Path) -> Result<bool, ToolError> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(ToolError::new(
            "database_unreadable",
            "cannot inspect the connector's analytics database; refusing to fall back to raw data",
        )),
    }
}

pub(crate) fn open_readonly(path: &std::path::Path) -> Result<Connection, ToolError> {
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

pub(crate) fn driver_error(err: &duckdb::Error, secrets: &[String]) -> ToolError {
    let text = err.to_string();
    let first = text.lines().next().unwrap_or_default();
    let short: String = scrub_str(first, secrets)
        .chars()
        .take(MAX_ERROR_CHARS)
        .collect();
    ToolError::new("query_failed", format!("query execution failed: {short}"))
}

pub(crate) struct Watchdog {
    done: Option<mpsc::Sender<()>>,
    fired: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Watchdog {
    pub(crate) fn start(con: &Connection) -> Self {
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

    pub(crate) fn fired(&self) -> bool {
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

fn payload(target: &str, kind: &str, limit: usize, c: &Collected) -> Value {
    payload_n(target, kind, limit, c, c.rows.len(), c.truncated)
}

fn payload_n(
    target: &str,
    kind: &str,
    limit: usize,
    c: &Collected,
    n: usize,
    truncated: bool,
) -> Value {
    json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": "data_query_analytics",
        "target": target,
        "database": kind,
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
    let resolved = resolve_target(manifest, target)?;
    let kind = resolved.kind;
    let con = open_readonly(&resolved.path)?;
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
    if !budget.fits(&payload(target, kind, limit, &collected)) {
        let (mut lo, mut hi) = (0usize, collected.rows.len().saturating_sub(1));
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            if budget.fits(&payload_n(target, kind, limit, &collected, mid, true)) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        collected.rows.truncate(lo);
        collected.truncated = true;
    }
    Ok(payload(target, kind, limit, &collected))
}

/// Most relations `data_describe_schema` inspects.
const MAX_RELATIONS: usize = 1000;
/// Most columns `data_describe_schema` inspects.
const MAX_COLUMNS: usize = 20_000;
/// Most relations whose row count is computed.
const MAX_COUNTED: usize = 256;

/// Fixed catalog queries: no caller text ever reaches them.
const TABLES_SQL: &str = "SELECT table_schema, table_name, table_type FROM information_schema.tables \
     WHERE table_catalog = current_database() AND table_type IN ('BASE TABLE', 'VIEW') \
     AND table_schema NOT IN ('information_schema', 'pg_catalog') \
     ORDER BY table_schema, table_name LIMIT 1001";
const COLUMNS_SQL: &str = "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns \
     WHERE table_catalog = current_database() \
     AND table_schema NOT IN ('information_schema', 'pg_catalog') \
     ORDER BY table_schema, table_name, ordinal_position LIMIT 20001";

/// Suffix of the Fivetran-compatible view schemas native packs create.
pub(crate) const COMPAT_SCHEMA_SUFFIX: &str = "_fivetran";

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

struct Relation {
    schema: String,
    name: String,
    view: bool,
    row_count: Option<i64>,
    columns: Vec<Value>,
}

impl Relation {
    fn to_json(&self) -> Value {
        json!({
            "schema": self.schema,
            "name": self.name,
            "type": if self.view { "view" } else { "table" },
            "compat_view": self.view && self.schema.ends_with(COMPAT_SCHEMA_SUFFIX),
            "row_count": self.row_count,
            "columns": self.columns,
        })
    }
}

fn catalog(con: &Connection) -> Result<(Vec<Relation>, bool), duckdb::Error> {
    let mut relations = Vec::new();
    let mut truncated = false;
    {
        let mut stmt = con.prepare(TABLES_SQL)?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            if relations.len() >= MAX_RELATIONS {
                truncated = true;
                break;
            }
            let kind: String = row.get(2)?;
            relations.push(Relation {
                schema: row.get(0)?,
                name: row.get(1)?,
                view: kind == "VIEW",
                row_count: None,
                columns: Vec::new(),
            });
        }
    }
    let index: std::collections::HashMap<(String, String), usize> = relations
        .iter()
        .enumerate()
        .map(|(i, r)| ((r.schema.clone(), r.name.clone()), i))
        .collect();
    let mut stmt = con.prepare(COLUMNS_SQL)?;
    let mut rows = stmt.query([])?;
    let mut seen = 0usize;
    while let Some(row) = rows.next()? {
        seen += 1;
        if seen > MAX_COLUMNS {
            truncated = true;
            break;
        }
        let key: (String, String) = (row.get(0)?, row.get(1)?);
        if let Some(&i) = index.get(&key) {
            let name: String = row.get(2)?;
            let data_type: String = row.get(3)?;
            relations[i]
                .columns
                .push(json!({"name": name, "type": data_type}));
        }
    }
    Ok((relations, truncated))
}

/// Count rows of at most [`MAX_COUNTED`] relations with a fixed `count(*)` over quoted
/// catalog identifiers, each re-checked by the read-only SQL guard. Returns whether every
/// relation was counted.
fn count_rows(con: &Connection, relations: &mut [Relation], watchdog: &Watchdog) -> bool {
    let mut complete = relations.len() <= MAX_COUNTED;
    for relation in relations.iter_mut().take(MAX_COUNTED) {
        if watchdog.fired() {
            complete = false;
            break;
        }
        let sql = format!(
            "SELECT count(*) FROM {}.{}",
            quote_ident(&relation.schema),
            quote_ident(&relation.name)
        );
        if validate_readonly_query(&sql, SqlDialect::DuckDb).is_err() {
            complete = false;
            continue;
        }
        match con.query_row(&sql, [], |r| r.get::<_, i64>(0)) {
            Ok(n) => relation.row_count = Some(n),
            Err(_) => complete = false,
        }
    }
    complete && !watchdog.fired()
}

fn schema_payload(
    tool: &str,
    target: &str,
    kind: &str,
    relations: &[Relation],
    n: usize,
    truncated: bool,
    counts_complete: bool,
) -> Value {
    let mut schemas: Vec<&str> = relations.iter().map(|r| r.schema.as_str()).collect();
    schemas.dedup();
    let compat: Vec<&str> = schemas
        .iter()
        .copied()
        .filter(|s| s.ends_with(COMPAT_SCHEMA_SUFFIX))
        .collect();
    json!({
        "contract": AGENT_SURFACE_CONTRACT,
        "tool": tool,
        "target": target,
        "database": kind,
        "schemas": schemas,
        "compat_view_schemas": compat,
        "table_count": relations.iter().filter(|r| !r.view).count(),
        "view_count": relations.iter().filter(|r| r.view).count(),
        "relations": relations[..n].iter().map(Relation::to_json).collect::<Vec<_>>(),
        "relations_listed": n,
        "truncated": truncated,
        "row_counts_complete": counts_complete,
    })
}

/// Read-only catalog of `target`: every base table and view (including `*_fivetran`
/// compatibility views) with columns and bounded row counts, trimmed so the payload
/// satisfies `fits`. Only fixed catalog SQL and guarded `count(*)` over quoted catalog
/// identifiers ever run; no caller text reaches DuckDB.
pub(crate) fn describe_schema(
    manifest: &StoreManifest,
    target: &str,
    tool: &str,
    secrets: &[String],
    fits: &dyn Fn(&Value) -> bool,
) -> Result<Value, ToolError> {
    let resolved = resolve_target(manifest, target)?;
    let con = open_readonly(&resolved.path)?;
    let (mut relations, truncated, counts_complete) = {
        let watchdog = Watchdog::start(&con);
        let (mut relations, truncated) = match catalog(&con) {
            Ok(v) => v,
            Err(_) if watchdog.fired() => {
                return Err(ToolError::new(
                    "query_timeout",
                    format!("catalog scan exceeded {}s", QUERY_TIMEOUT.as_secs()),
                ));
            }
            Err(e) => return Err(driver_error(&e, secrets)),
        };
        let complete = count_rows(&con, &mut relations, &watchdog);
        (relations, truncated, complete)
    };
    drop(con);
    for r in &mut relations {
        r.schema = scrub_str(&r.schema, secrets);
        r.name = scrub_str(&r.name, secrets);
    }
    let kind = resolved.kind;
    let full = schema_payload(
        tool,
        target,
        kind,
        &relations,
        relations.len(),
        truncated,
        counts_complete,
    );
    if fits(&full) {
        return Ok(full);
    }
    let (mut lo, mut hi) = (0usize, relations.len().saturating_sub(1));
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if fits(&schema_payload(
            tool,
            target,
            kind,
            &relations,
            mid,
            true,
            counts_complete,
        )) {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    Ok(schema_payload(
        tool,
        target,
        kind,
        &relations,
        lo,
        true,
        counts_complete,
    ))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::analytics_or_raw;

    #[test]
    fn analytics_falls_back_to_raw_only_when_the_file_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let present = dir.path().join("shop_analytics.duckdb");
        std::fs::write(&present, b"").unwrap();
        assert!(analytics_or_raw(&present).unwrap());
        assert!(!analytics_or_raw(&dir.path().join("missing.duckdb")).unwrap());

        // A regular file where a directory is expected (ENOTDIR) is an error, not raw data.
        let not_dir = present.join("nested.duckdb");
        let err = analytics_or_raw(&not_dir).unwrap_err();
        assert_eq!(err.code, "database_unreadable");

        // Permission denied on the parent directory is an error too (root bypasses it).
        let locked = dir.path().join("locked");
        std::fs::create_dir(&locked).unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        let denied = analytics_or_raw(&locked.join("shop_analytics.duckdb"));
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
        if !running_as_root() {
            assert_eq!(denied.unwrap_err().code, "database_unreadable");
        }
    }

    /// Root can list a `0o000` directory, so the permission case cannot be exercised.
    fn running_as_root() -> bool {
        let probe = tempfile::tempdir().unwrap();
        let locked = probe.path().join("p");
        std::fs::create_dir(&locked).unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        let readable = std::fs::read_dir(&locked).is_ok();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
        readable
    }
}
