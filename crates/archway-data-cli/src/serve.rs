//! Long-running servers for the dashboard, local setup wizard and MCP, plus the one-shot
//! `mcp install` client configurator.
//!
//! Like `daemon`, a server prints one startup JSON line to stderr, drains on SIGTERM/SIGINT
//! and then prints one `"status": "stopped"` result line to stdout. The exception is
//! `mcp --stdio`, whose stdout carries JSON-RPC frames only.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use archway_data_core::scrub_str;
use archway_data_manifest::{StoreManifest, load_manifest};
use archway_data_mcp::install::{DEFAULT_SERVER_NAME, InstallClient, InstallOptions, install};
use archway_data_mcp::{McpHttpServer, McpServerConfig};
use archway_data_ops::HealthOptions;
use serde_json::{Value, json};
use tokio::signal::unix::{Signal, SignalKind, signal};

use crate::util::{CliError, collect_secrets, json_line};

/// How long in-flight requests may take to finish after a stop signal.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// SIGTERM/SIGINT listeners, registered before any socket is bound.
struct StopSignals {
    term: Signal,
    int: Signal,
}

impl StopSignals {
    fn register() -> Result<Self, CliError> {
        let failed =
            |e: std::io::Error| CliError::failure(format!("cannot install signal handlers: {e}"));
        Ok(StopSignals {
            term: signal(SignalKind::terminate()).map_err(failed)?,
            int: signal(SignalKind::interrupt()).map_err(failed)?,
        })
    }

    async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.term.recv() => "SIGTERM",
            _ = self.int.recv() => "SIGINT",
        }
    }
}

fn listening(event: &str, addr: SocketAddr) {
    eprintln!(
        "{}",
        json_line(
            &json!({"event": event, "addr": addr.to_string(), "url": format!("http://{addr}/")})
        )
    );
}

/// Browser-facing base URL of a dashboard: an unspecified bind is reached via loopback.
pub(crate) fn dashboard_url(addr: SocketAddr) -> String {
    match addr.ip() {
        std::net::IpAddr::V4(ip) if ip.is_unspecified() => {
            format!("http://127.0.0.1:{}", addr.port())
        }
        std::net::IpAddr::V6(ip) if ip.is_unspecified() => format!("http://[::1]:{}", addr.port()),
        _ => format!("http://{addr}"),
    }
}

/// Printed only after the server drained cleanly (every failure exits non-zero instead).
fn stopped(command: &str, signal: &str) {
    println!(
        "{}",
        json_line(
            &json!({"command": command, "status": "stopped", "stop_signal": signal, "drained": true})
        )
    );
}

/// `archway-data ui`: serve the read-only dashboard for one validated manifest.
pub fn ui(
    manifest: StoreManifest,
    env: &HashMap<String, String>,
    addr: SocketAddr,
    allow_non_loopback: bool,
) -> Result<i32, CliError> {
    let options = HealthOptions::from_env(env).map_err(CliError::failure)?;
    let signal = dashboard(manifest, options, addr, allow_non_loopback, |local| {
        eprintln!(
            "{}",
            json_line(&json!({
                "event": "ui_listening", "addr": local.to_string(), "url": format!("http://{local}/"),
                "studio_url": format!("{}/studio", dashboard_url(local))
            }))
        );
    })?;
    stopped("ui", signal);
    Ok(0)
}

pub(super) fn dashboard(
    manifest: StoreManifest,
    options: HealthOptions,
    addr: SocketAddr,
    allow_non_loopback: bool,
    ready: impl FnOnce(SocketAddr),
) -> Result<&'static str, CliError> {
    http_server(addr, allow_non_loopback, ready, |local| {
        let studio: std::sync::Arc<dyn archway_data_ui::StudioBackend> =
            std::sync::Arc::new(DuckDbStudioBackend);
        Ok(archway_data_ui::router_at_with_studio(
            manifest,
            options,
            local,
            Some(studio),
        ))
    })
}

pub fn setup(
    dir: PathBuf,
    addr: SocketAddr,
    env: &HashMap<String, String>,
) -> Result<i32, CliError> {
    let service = crate::setup::CliSetupService::new(dir, env)?;
    let signal = http_server(
        addr,
        false,
        |local| listening("setup_listening", local),
        |local| archway_data_ui::setup::router_at(std::sync::Arc::new(service), local),
    )?;
    stopped("setup", signal);
    Ok(0)
}

fn http_server(
    addr: SocketAddr,
    allow_non_loopback: bool,
    ready: impl FnOnce(SocketAddr),
    router: impl FnOnce(SocketAddr) -> std::io::Result<axum::Router>,
) -> Result<&'static str, CliError> {
    crate::runtime()?.block_on(async move {
        let mut signals = StopSignals::register()?;
        let listener = archway_data_ui::bind(addr, allow_non_loopback)
            .await
            .map_err(|e| CliError::failure(format!("cannot bind UI on {addr}: {e}")))?;
        let local = listener
            .local_addr()
            .map_err(|e| CliError::failure(format!("cannot read UI address: {e}")))?;
        let app = router(local).map_err(crate::cli_error)?;
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = stop_rx.await;
                })
                .await
        });
        ready(local);
        supervise("UI", task, stop_tx, signals.recv(), DRAIN_TIMEOUT).await
    })
}

/// Run a spawned server until it exits or `stop` resolves, then trigger its graceful
/// shutdown and wait up to `drain` for it. An exit before any stop signal, a server error
/// while draining, a panicked or cancelled task, and a drain timeout (which aborts the task)
/// are all errors (non-zero exit); only a server that returned `Ok` in time yields the stop
/// signal's name.
async fn supervise<E: std::fmt::Display>(
    label: &str,
    mut task: tokio::task::JoinHandle<Result<(), E>>,
    stop_tx: tokio::sync::oneshot::Sender<()>,
    stop: impl std::future::Future<Output = &'static str>,
    drain: Duration,
) -> Result<&'static str, CliError> {
    let signal = tokio::select! {
        ended = &mut task => {
            let detail = match ended {
                Ok(Ok(())) => "server exited".to_string(),
                Ok(Err(e)) => e.to_string(),
                Err(e) => e.to_string(),
            };
            return Err(CliError::failure(format!("{label} server stopped unexpectedly: {detail}")));
        }
        name = stop => name,
    };
    let _ = stop_tx.send(());
    match tokio::time::timeout(drain, &mut task).await {
        Ok(Ok(Ok(()))) => Ok(signal),
        Ok(Ok(Err(e))) => Err(CliError::failure(format!(
            "{label} server failed while draining after {signal}: {e}"
        ))),
        Ok(Err(e)) => Err(CliError::failure(format!(
            "{label} server task failed while draining after {signal}: {e}"
        ))),
        Err(_) => {
            task.abort();
            Err(CliError::failure(format!(
                "{label} server did not drain within {}s after {signal}",
                drain.as_secs()
            )))
        }
    }
}

// ------------------------------------------------------------ studio backend

/// Longest a cockpit query may run before DuckDB is interrupted.
const STUDIO_QUERY_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_SCHEMA_OBJECTS: usize = 2000;
const MAX_SCHEMA_COLUMNS: usize = 500;
const MAX_CELL_CHARS: usize = 4096;
const REJECTED_SQL: &str = "sql must be one read-only SELECT query. DDL, DML, COPY, ATTACH, \
    EXPORT, PRAGMA, SET and file, network or catalog-secret functions are refused";

/// `/studio` data from the connectors' raw DuckDB files, opened strictly read-only.
///
/// A database must be a regular file below `work_root` with no symlink in its path. It is
/// opened with `AccessMode::ReadOnly`, external access and extension autoloading disabled
/// and a locked configuration, so no query can create, attach, modify or read other files.
/// All SQL, fixed or operator-supplied, passes `archway_data_engine::sql_guard` first.
pub(crate) struct DuckDbStudioBackend;

#[derive(Debug, PartialEq, Eq)]
enum StudioDbError {
    NotSynced,
    Refused(&'static str),
}

impl StudioDbError {
    fn status(&self) -> &'static str {
        match self {
            StudioDbError::NotSynced => "not_synced",
            StudioDbError::Refused(_) => "unavailable",
        }
    }

    fn message(&self) -> &'static str {
        match self {
            StudioDbError::NotSynced => "connector database has not been synced yet",
            StudioDbError::Refused(reason) => reason,
        }
    }
}

/// Expand only the macOS system links `/tmp` and `/var` into `/private`, exactly like
/// `commands::macos_duckdb_path`. Every other component stays subject to symlink checks.
#[cfg(any(target_os = "macos", test))]
pub(crate) fn macos_system_root(path: &std::path::Path) -> PathBuf {
    let bytes = path.as_os_str().as_encoded_bytes();
    if bytes.starts_with(b"/tmp/") || bytes.starts_with(b"/var/") {
        let mut expanded = std::ffi::OsString::from("/private");
        expanded.push(path);
        return expanded.into();
    }
    path.to_path_buf()
}

/// `path` with this platform's trusted OS root links expanded, ready for symlink checks.
#[cfg(target_os = "macos")]
pub(crate) fn trusted_system_root(path: &std::path::Path) -> PathBuf {
    macos_system_root(path)
}

/// `path` with this platform's trusted OS root links expanded, ready for symlink checks.
#[cfg(not(target_os = "macos"))]
pub(crate) fn trusted_system_root(path: &std::path::Path) -> PathBuf {
    path.to_path_buf()
}

fn studio_connector<'a>(
    manifest: &'a StoreManifest,
    name: &str,
) -> Option<&'a archway_data_manifest::ConnectorSpec> {
    manifest.enabled_connectors().find(|c| c.name == name)
}

fn file_identity(path: &std::path::Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(path)
        .ok()
        .filter(|m| m.file_type().is_file())
        .map(|m| (m.dev(), m.ino()))
}

fn open_studio_db(
    manifest: &StoreManifest,
    connector: &archway_data_manifest::ConnectorSpec,
) -> Result<duckdb::Connection, StudioDbError> {
    use std::path::Component;
    let path = archway_data_manifest::connector_db_path(manifest, connector)
        .map_err(|_| StudioDbError::Refused("connector has no local DuckDB database"))?;
    let outside = StudioDbError::Refused("connector database must be inside work_root");
    let relative = path
        .strip_prefix(&manifest.work_root)
        .map_err(|_| outside)?;
    if relative.as_os_str().is_empty()
        || !relative
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
    {
        return Err(StudioDbError::Refused(
            "connector database must be inside work_root",
        ));
    }
    let path = trusted_system_root(&path);
    archway_data_core::refuse_symlink_components(&path)
        .map_err(|_| StudioDbError::Refused("connector database path contains a symlink"))?;
    let before = match std::fs::symlink_metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(StudioDbError::NotSynced);
        }
        Err(_) => return Err(StudioDbError::Refused("cannot inspect connector database")),
        Ok(_) => file_identity(&path).ok_or(StudioDbError::Refused(
            "connector database must be a regular file",
        ))?,
    };
    let failed = || StudioDbError::Refused("cannot open connector database read-only");
    let config = duckdb::Config::default()
        .access_mode(duckdb::AccessMode::ReadOnly)
        .and_then(|c| c.enable_external_access(false))
        .and_then(|c| c.enable_autoload_extension(false))
        .and_then(|c| c.threads(2))
        .and_then(|c| c.max_memory("512MB"))
        .and_then(|c| c.with("autoinstall_known_extensions", "false"))
        .and_then(|c| c.with("allow_persistent_secrets", "false"))
        .and_then(|c| c.with("allow_community_extensions", "false"))
        .and_then(|c| c.with("lock_configuration", "true"))
        .map_err(|_| failed())?;
    let db = duckdb::Connection::open_with_flags(&path, config).map_err(|_| failed())?;
    // Refuse a file swapped between the checks and the open.
    if file_identity(&path) != Some(before) {
        return Err(StudioDbError::Refused(
            "connector database changed while opening",
        ));
    }
    Ok(db)
}

/// Interrupts a running statement after [`STUDIO_QUERY_TIMEOUT`].
struct StudioWatchdog {
    done: Option<std::sync::mpsc::Sender<()>>,
    thread: Option<std::thread::JoinHandle<bool>>,
}

impl StudioWatchdog {
    fn start(db: &duckdb::Connection, timeout: Duration) -> Self {
        let handle = db.interrupt_handle();
        let (done, rx) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            let fired = matches!(
                rx.recv_timeout(timeout),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            );
            if fired {
                handle.interrupt();
            }
            fired
        });
        StudioWatchdog {
            done: Some(done),
            thread: Some(thread),
        }
    }

    fn finish(mut self) -> bool {
        drop(self.done.take());
        self.thread
            .take()
            .is_some_and(|t| t.join().unwrap_or(false))
    }
}

impl Drop for StudioWatchdog {
    fn drop(&mut self) {
        drop(self.done.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

type StudioRows = (Vec<(String, String)>, Vec<Vec<duckdb::types::Value>>);

/// Run one guarded SELECT and keep at most `max_rows` rows.
fn studio_rows(db: &duckdb::Connection, sql: &str, max_rows: usize) -> Result<StudioRows, String> {
    use archway_data_engine::sql_guard::{Dialect, validate_readonly_query};
    validate_readonly_query(sql, Dialect::DuckDb).map_err(|_| REJECTED_SQL.to_owned())?;
    let watchdog = StudioWatchdog::start(db, STUDIO_QUERY_TIMEOUT);
    let result = (|| {
        let mut stmt = db.prepare(sql)?;
        let mut rows = stmt.query([])?;
        let columns = rows.as_ref().map_or_else(Vec::new, |stmt| {
            stmt.column_names()
                .into_iter()
                .enumerate()
                .map(|(i, name)| (name, duck_type_name(&stmt.column_type(i))))
                .collect()
        });
        let mut out = Vec::new();
        while out.len() < max_rows {
            let Some(row) = rows.next()? else { break };
            out.push(
                (0..columns.len())
                    .map(|i| row.get::<_, duckdb::types::Value>(i))
                    .collect::<duckdb::Result<Vec<_>>>()?,
            );
        }
        Ok::<_, duckdb::Error>((columns, out))
    })();
    let timed_out = watchdog.finish();
    match result {
        Ok(rows) => Ok(rows),
        Err(_) if timed_out => Err("query exceeded the 15 second time limit".to_owned()),
        // Only the first line, bounded. The router scrubs manifest secrets from it.
        Err(e) => {
            let text = e.to_string();
            let first: String = text
                .lines()
                .next()
                .unwrap_or_default()
                .chars()
                .take(240)
                .collect();
            Err(format!("query failed: {first}"))
        }
    }
}

fn duck_type_name(t: &duckdb::arrow::datatypes::DataType) -> String {
    use duckdb::arrow::datatypes::DataType as T;
    match t {
        T::Boolean => "BOOLEAN".into(),
        T::Int8 => "TINYINT".into(),
        T::Int16 => "SMALLINT".into(),
        T::Int32 => "INTEGER".into(),
        T::Int64 => "BIGINT".into(),
        T::UInt8 => "UTINYINT".into(),
        T::UInt16 => "USMALLINT".into(),
        T::UInt32 => "UINTEGER".into(),
        T::UInt64 => "UBIGINT".into(),
        T::Float16 | T::Float32 => "FLOAT".into(),
        T::Float64 => "DOUBLE".into(),
        T::Decimal128(p, s) | T::Decimal256(p, s) => format!("DECIMAL({p},{s})"),
        T::Utf8 | T::LargeUtf8 | T::Utf8View => "VARCHAR".into(),
        T::Binary | T::LargeBinary | T::BinaryView | T::FixedSizeBinary(_) => "BLOB".into(),
        T::Date32 | T::Date64 => "DATE".into(),
        T::Time32(_) | T::Time64(_) => "TIME".into(),
        T::Timestamp(_, Some(_)) => "TIMESTAMP WITH TIME ZONE".into(),
        T::Timestamp(_, None) => "TIMESTAMP".into(),
        T::Interval(_) | T::Duration(_) => "INTERVAL".into(),
        T::List(_) | T::LargeList(_) | T::FixedSizeList(..) => "LIST".into(),
        T::Struct(_) => "STRUCT".into(),
        T::Map(..) => "MAP".into(),
        T::Union(..) => "UNION".into(),
        T::Dictionary(..) => "ENUM".into(),
        T::Null => "NULL".into(),
        _ => "OTHER".into(),
    }
}

/// JavaScript's `Number.MAX_SAFE_INTEGER`: larger magnitudes lose digits in a browser.
const MAX_SAFE_JSON_INTEGER: u128 = 9_007_199_254_740_991;

/// An integer as a JSON number when a browser can hold it exactly, otherwise as its
/// decimal string (64-bit Shopify IDs, for example).
fn exact_int(v: i128) -> Value {
    match i64::try_from(v) {
        Ok(n) if v.unsigned_abs() <= MAX_SAFE_JSON_INTEGER => json!(n),
        _ => json!(v.to_string()),
    }
}

fn studio_cell(value: duckdb::types::Value) -> Value {
    use chrono::{DateTime, NaiveDate, NaiveTime};
    use duckdb::types::Value as D;
    let float = |v: f64| {
        if v.is_finite() {
            json!(v)
        } else {
            json!(v.to_string())
        }
    };
    match value {
        D::Null => Value::Null,
        D::Boolean(b) => json!(b),
        D::TinyInt(v) => json!(v),
        D::SmallInt(v) => json!(v),
        D::Int(v) => json!(v),
        D::BigInt(v) => exact_int(v.into()),
        D::UTinyInt(v) => json!(v),
        D::USmallInt(v) => json!(v),
        D::UInt(v) => json!(v),
        D::UBigInt(v) => exact_int(v.into()),
        D::HugeInt(v) => exact_int(v),
        D::UHugeInt(v) => i128::try_from(v).map_or_else(|_| json!(v.to_string()), exact_int),
        D::Float(v) => float(f64::from(v)),
        D::Double(v) => float(v),
        // Exact decimal text: never round money through f64.
        D::Decimal(d) => json!(d.to_string()),
        D::Timestamp(unit, v) => DateTime::from_timestamp_micros(unit.to_micros(v))
            .map_or(Value::Null, |t| {
                json!(t.naive_utc().format("%Y-%m-%d %H:%M:%S%.f").to_string())
            }),
        D::Date32(days) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(chrono::TimeDelta::days(i64::from(days))))
            .map_or(Value::Null, |d| json!(d.to_string())),
        D::Time64(unit, v) => {
            let micros = unit.to_micros(v);
            u32::try_from(micros.div_euclid(1_000_000))
                .ok()
                .and_then(|secs| {
                    NaiveTime::from_num_seconds_from_midnight_opt(
                        secs,
                        u32::try_from(micros.rem_euclid(1_000_000) * 1000).unwrap_or(0),
                    )
                })
                .map_or(Value::Null, |t| json!(t.format("%H:%M:%S%.f").to_string()))
        }
        D::Interval {
            months,
            days,
            nanos,
        } => json!({"months": months, "days": days, "nanos": nanos}),
        D::Text(s) | D::Enum(s) => {
            if s.chars().count() > MAX_CELL_CHARS {
                json!(format!(
                    "{}…",
                    s.chars().take(MAX_CELL_CHARS).collect::<String>()
                ))
            } else {
                json!(s)
            }
        }
        D::Blob(b) | D::Geometry(b) => json!({"blob_bytes": b.len()}),
        D::List(items) | D::Array(items) => {
            Value::Array(items.into_iter().take(1000).map(studio_cell).collect())
        }
        D::Struct(fields) => Value::Object(
            fields
                .iter()
                .map(|(k, v)| (k.clone(), studio_cell(v.clone())))
                .collect(),
        ),
        D::Map(entries) => Value::Array(
            entries
                .iter()
                .take(1000)
                .map(|(k, v)| json!([studio_cell(k.clone()), studio_cell(v.clone())]))
                .collect(),
        ),
        D::Union(inner) => studio_cell(*inner),
        _ => json!("<unsupported type>"),
    }
}

fn duck_int(value: &duckdb::types::Value) -> Option<i64> {
    use duckdb::types::Value as D;
    match *value {
        D::TinyInt(v) => Some(v.into()),
        D::SmallInt(v) => Some(v.into()),
        D::Int(v) => Some(v.into()),
        D::BigInt(v) => Some(v),
        D::UTinyInt(v) => Some(v.into()),
        D::USmallInt(v) => Some(v.into()),
        D::UInt(v) => Some(v.into()),
        D::UBigInt(v) => i64::try_from(v).ok(),
        D::HugeInt(v) => i64::try_from(v).ok(),
        _ => None,
    }
}

fn duck_text(value: &duckdb::types::Value) -> Option<String> {
    match value {
        duckdb::types::Value::Text(s) => Some(s.clone()),
        _ => None,
    }
}

/// Canonical event-dated Shopify sales ledger, one row per `(event_date, currency)`.
///
/// Headline KPIs, the daily series and the cockpit's "Daily net sales" preset all run this
/// exact text. Test orders are excluded. Gift card lines are not merchandise. Tax is removed
/// from tax-inclusive lines and returns. Orders land on `coalesce(processed_at, created_at)`
/// and refunds on their own `coalesce(processed_at, created_at)`, never on the order's date.
///
/// Order edits follow `fct_shopify_financial_events`: Shopify excludes removed and refunded
/// units from `current_quantity`, so units removed beyond the refunded ones are a signed
/// `order_edits` adjustment priced at the original unit price with line discounts and
/// tax-inclusive tax prorated by quantity with `decimal_division(.., quantity, 4)`: exact
/// integer arithmetic rounded half to even, exactly as the model does (never a `DOUBLE`
/// division). Edits are dated on `order.updated_at` (the best available estimate of the edit
/// date). `net_sales = gross_sales - discounts + order_edits - returns` in `DECIMAL(18,4)`.
/// Days are UTC dates: `epoch_us` keeps the bucketing independent of any session time zone.
///
/// `{dataset}` stands for the connector's quoted `dataset_name`; see [`dataset_sql`].
const SHOPIFY_DAILY_SALES_SQL: &str = "WITH sale_orders AS (
    SELECT id, currency, coalesce(taxes_included, false) AS taxes_included,
           CAST(make_timestamp(epoch_us(coalesce(processed_at, created_at))) AS DATE) AS event_date,
           CAST(make_timestamp(epoch_us(coalesce(updated_at, processed_at, created_at))) AS DATE) AS edit_date,
           CAST(coalesce(total_discounts, 0) AS DECIMAL(18,4)) AS total_discounts
    FROM {dataset}.orders
    WHERE coalesce(test, false) = false
), line_amounts AS (
    SELECT l.order_id, l.id, o.taxes_included, coalesce(l.gift_card, false) AS is_gift_card,
           CAST(l.price AS DECIMAL(18,4)) AS price, l.quantity,
           coalesce(l.current_quantity, l.quantity) - l.quantity AS edited_quantity_delta,
           CAST(coalesce((
               SELECT sum(CAST(json_extract_string(d.value, '$.allocatedAmountSet.shopMoney.amount') AS DECIMAL(18,4)))
               FROM json_each(l.discount_allocations) AS d), l.total_discount, 0) AS DECIMAL(18,4)) AS discount,
           CAST(coalesce((
               SELECT sum(CAST(json_extract_string(t.value, '$.priceSet.shopMoney.amount') AS DECIMAL(18,4)))
               FROM json_each(l.tax_lines) AS t), 0) AS DECIMAL(18,4)) AS tax
    FROM {dataset}.order_line_items AS l JOIN sale_orders AS o ON o.id = l.order_id
), order_lines AS (
    SELECT order_id,
           CAST(sum(CASE WHEN is_gift_card THEN 0
               ELSE price * quantity - CASE WHEN taxes_included THEN tax ELSE 0 END
           END) AS DECIMAL(18,4)) AS gross_sales,
           CAST(sum(CASE WHEN is_gift_card THEN discount ELSE 0 END) AS DECIMAL(18,4)) AS gift_card_discounts
    FROM line_amounts
    GROUP BY order_id
), refunded_units AS (
    SELECT r.order_id, c.order_line_id, sum(c.quantity) AS units
    FROM {dataset}.order_line_refunds AS c JOIN {dataset}.refunds AS r ON r.id = c.refund_id
    GROUP BY r.order_id, c.order_line_id
), edited AS (
    SELECT l.*,
           CASE WHEN l.edited_quantity_delta < 0
                THEN least(l.edited_quantity_delta + coalesce(u.units, 0), 0)
                ELSE l.edited_quantity_delta + coalesce(u.units, 0) END AS edit_units
    FROM line_amounts AS l
    LEFT JOIN refunded_units AS u ON u.order_id = l.order_id AND u.order_line_id = l.id
    WHERE l.edited_quantity_delta <> 0 AND NOT l.is_gift_card AND l.quantity <> 0
), order_edits AS (
    SELECT order_id,
           CAST(sum(price * edit_units
                    - decimal_division(discount * edit_units, quantity, 4)
                    - CASE WHEN taxes_included THEN decimal_division(tax * edit_units, quantity, 4)
                           ELSE 0 END) AS DECIMAL(18,4)) AS adjustment
    FROM edited
    WHERE edit_units <> 0
    GROUP BY order_id
), refund_events AS (
    SELECT r.id, r.order_id, o.currency, o.taxes_included,
           CAST(make_timestamp(epoch_us(coalesce(r.processed_at, r.created_at))) AS DATE) AS event_date,
           CAST(coalesce(r.total_refunded, 0) AS DECIMAL(18,4)) AS refunded
    FROM {dataset}.refunds AS r JOIN sale_orders AS o ON o.id = r.order_id
), returned AS (
    SELECT c.refund_id,
           CASE WHEN coalesce(l.gift_card, false) THEN CAST(0 AS DECIMAL(18,4))
                ELSE CAST(coalesce(c.subtotal, 0) AS DECIMAL(18,4))
                   - CASE WHEN r.taxes_included THEN CAST(coalesce(c.total_tax, 0) AS DECIMAL(18,4))
                          ELSE CAST(0 AS DECIMAL(18,4)) END
           END AS amount
    FROM {dataset}.order_line_refunds AS c JOIN refund_events AS r ON r.id = c.refund_id
    LEFT JOIN {dataset}.order_line_items AS l ON l.order_id = r.order_id AND l.id = c.order_line_id
    UNION ALL
    SELECT a.refund_id, CAST(coalesce(a.amount, 0) AS DECIMAL(18,4))
    FROM {dataset}.order_adjustments AS a JOIN refund_events AS r ON r.id = a.refund_id
    WHERE lower(replace(a.reason, ' ', '_')) IN ('restock', 'restocking_fee', 'return_fee')
), events AS (
    SELECT o.event_date, o.currency, 1 AS orders,
           coalesce(l.gross_sales, CAST(0 AS DECIMAL(18,4))) AS gross_sales,
           o.total_discounts - coalesce(l.gift_card_discounts, CAST(0 AS DECIMAL(18,4))) AS discounts,
           CAST(0 AS DECIMAL(18,4)) AS order_edits,
           CAST(0 AS DECIMAL(18,4)) AS returns, CAST(0 AS DECIMAL(18,4)) AS refunds
    FROM sale_orders AS o LEFT JOIN order_lines AS l ON l.order_id = o.id
    UNION ALL
    SELECT o.edit_date, o.currency, 0, CAST(0 AS DECIMAL(18,4)), CAST(0 AS DECIMAL(18,4)),
           e.adjustment, CAST(0 AS DECIMAL(18,4)), CAST(0 AS DECIMAL(18,4))
    FROM order_edits AS e JOIN sale_orders AS o ON o.id = e.order_id
    UNION ALL
    SELECT r.event_date, r.currency, 0, CAST(0 AS DECIMAL(18,4)), CAST(0 AS DECIMAL(18,4)),
           CAST(0 AS DECIMAL(18,4)),
           coalesce((SELECT sum(x.amount) FROM returned AS x WHERE x.refund_id = r.id),
                    CAST(0 AS DECIMAL(18,4))),
           r.refunded
    FROM refund_events AS r
)
SELECT event_date, currency, CAST(sum(orders) AS BIGINT) AS orders,
       CAST(sum(gross_sales) AS DECIMAL(18,4)) AS gross_sales,
       CAST(sum(discounts) AS DECIMAL(18,4)) AS discounts,
       CAST(sum(order_edits) AS DECIMAL(18,4)) AS order_edits,
       CAST(sum(returns) AS DECIMAL(18,4)) AS returns,
       CAST(sum(gross_sales) - sum(discounts) + sum(order_edits) - sum(returns) AS DECIMAL(18,4)) AS net_sales,
       CAST(sum(refunds) AS DECIMAL(18,4)) AS refunds
FROM events
WHERE event_date IS NOT NULL
GROUP BY event_date, currency
ORDER BY event_date, currency";

/// Money is carried as exact integer ten-thousandths ("units") between DuckDB and JSON.
const UNITS: f64 = 10_000.0;
const DAILY_WINDOW_DAYS: u64 = 30;
/// Most rows a KPI query may return. One more row means the aggregate is incomplete.
const KPI_ROW_LIMIT: usize = 100_000;
const ROW_LIMIT_EXCEEDED: &str = "row_limit_exceeded";

/// Meta Ads spend per `(day, account currency)`. Every insight row is matched to its
/// account on `account_id`. Only accounts whose every row carries the same three-letter
/// code are verified: an unmatched row, or one whose account has a NULL, blank, malformed
/// or conflicting currency, lands in the NULL-currency bucket. That bucket carries only its
/// row count: its money is NULL, never a sum across unknown currencies. Rust re-checks every
/// code with [`iso_currency`].
const META_SPEND: &str = "WITH accounts AS (
    SELECT coalesce(CAST(account_id AS VARCHAR), replace(CAST(id AS VARCHAR), 'act_', '')) AS account_id,
           min(upper(trim(currency))) AS currency
    FROM {dataset}.accounts
    GROUP BY 1
    HAVING count(*) = count(currency)
       AND count(DISTINCT upper(trim(currency))) = 1
       AND regexp_matches(min(upper(trim(currency))), '^[A-Z]{3}$')
), spend AS (
    SELECT CAST(i.date AS VARCHAR) AS day, CAST(i.account_id AS VARCHAR) AS account_id, i.spend,
           (SELECT sum(CAST(json_extract_string(v.value, 'value') AS DECIMAL(18,4)))
            FROM json_each(i.action_values) AS v
            WHERE json_extract_string(v.value, 'action_type') = 'purchase') AS revenue
    FROM {dataset}.insights AS i
)
SELECT s.day, a.currency,
       CASE WHEN a.currency IS NOT NULL THEN CAST(sum(s.spend) * 10000 AS BIGINT) END,
       CASE WHEN a.currency IS NOT NULL THEN CAST(sum(s.revenue) * 10000 AS BIGINT) END,
       count(*)
FROM spend AS s LEFT JOIN accounts AS a ON a.account_id = s.account_id
GROUP BY 1, 2
ORDER BY 1 NULLS FIRST, 2 NULLS FIRST";
/// Google Ads spend per `(day, account currency)`, matched on `customer_id = accounts.id`,
/// with the same verified-account rule and NULL-money unverified bucket as [`META_SPEND`].
const GOOGLE_SPEND: &str = "WITH accounts AS (
    SELECT CAST(id AS VARCHAR) AS customer_id, min(upper(trim(currency_code))) AS currency
    FROM {dataset}.accounts
    GROUP BY 1
    HAVING count(*) = count(currency_code)
       AND count(DISTINCT upper(trim(currency_code))) = 1
       AND regexp_matches(min(upper(trim(currency_code))), '^[A-Z]{3}$')
)
SELECT CAST(s.date AS VARCHAR), a.currency,
       CASE WHEN a.currency IS NOT NULL THEN CAST(round(sum(s.cost_micros) / 100.0) AS BIGINT) END,
       CASE WHEN a.currency IS NOT NULL
            THEN CAST(sum(CAST(s.conversions_value AS DECIMAL(18,4))) * 10000 AS BIGINT) END,
       count(*)
FROM {dataset}.campaign_stats AS s
LEFT JOIN accounts AS a ON a.customer_id = CAST(s.customer_id AS VARCHAR)
GROUP BY 1, 2
ORDER BY 1 NULLS FIRST, 2 NULLS FIRST";

/// "Top products" preset: merchandise lines of non-test orders, per currency.
const TOP_PRODUCTS_SQL: &str = "SELECT l.title AS product_title,
       o.currency,
       sum(l.quantity) AS units,
       sum(l.price * l.quantity) AS gross_revenue
FROM {dataset}.order_line_items AS l
JOIN {dataset}.orders AS o ON o.id = l.order_id
WHERE NOT coalesce(l.gift_card, false)
  AND NOT coalesce(o.test, false)
GROUP BY l.title, o.currency
ORDER BY o.currency, gross_revenue DESC
LIMIT 10";
/// "Channel performance" preset. Accounts pass the same verified-currency rule as the KPI
/// queries, so unmatched, blank, malformed (`'EURO'`), conflicting or partly NULL accounts
/// are left out: never grouped under a NULL currency, never duplicating spend.
const CHANNEL_PERFORMANCE_SQL: &str = "-- Only accounts whose every row has the same valid three-letter currency: unmatched,
-- blank, malformed, conflicting or partly missing accounts are left out, never grouped
-- under a NULL currency, and never duplicate spend.
WITH accounts AS (
  SELECT id, min(upper(trim(currency_code))) AS currency_code
  FROM {dataset}.accounts
  GROUP BY id
  HAVING count(*) = count(currency_code)
     AND count(DISTINCT upper(trim(currency_code))) = 1
     AND regexp_matches(min(upper(trim(currency_code))), '^[A-Z]{3}$')
)
SELECT coalesce(s.ad_network_type, 'UNKNOWN') AS channel,
       a.currency_code,
       round(sum(s.cost_micros) / 1e6, 2) AS spend,
       round(sum(CAST(s.conversions_value AS DOUBLE)), 2) AS conversion_value,
       round(sum(CAST(s.conversions_value AS DOUBLE)) / nullif(sum(s.cost_micros) / 1e6, 0), 2) AS roas
FROM {dataset}.campaign_stats AS s
INNER JOIN accounts AS a ON s.customer_id = a.id
GROUP BY s.ad_network_type, a.currency_code
ORDER BY a.currency_code, spend DESC";
/// Fivetran-compatible orders preset; `{dataset}` is the quoted compat view schema.
const FIVETRAN_ORDERS_SQL: &str = "SELECT id, name, created_at, currency, subtotal_price,
       current_subtotal_price, financial_status
FROM {dataset}.\"order\"
ORDER BY created_at
LIMIT 25";
/// The Fivetran-compatible view schema that exposes `"order"` in a Shopify database.
const FIVETRAN_ORDER_SCHEMA_SQL: &str = "SELECT schema_name FROM duckdb_views()
WHERE NOT internal AND NOT temporary AND database_name = current_database()
  AND view_name = 'order' AND suffix(schema_name, '_fivetran')
ORDER BY schema_name
LIMIT 1";

/// The commerce connector kinds the cockpit reads.
const KPI_KINDS: [&str; 3] = ["shopify", "meta_ads", "google_ads"];

/// The KPI kind of a connector, chosen by its provider, never by its dataset name.
fn kpi_kind(provider: &str) -> Option<&'static str> {
    match provider {
        "shopify" | "shopify_bulk" => Some("shopify"),
        "meta_ads" => Some("meta_ads"),
        "google_ads" => Some("google_ads"),
        _ => None,
    }
}

/// Fill `{dataset}` in a KPI template with the connector's double-quoted `dataset_name`
/// (or another schema name). Anything but a plain ASCII SQL identifier is refused, never
/// spliced into SQL.
fn dataset_sql(template: &str, dataset: &str) -> Result<String, String> {
    let mut bytes = dataset.bytes();
    let valid = dataset.len() <= 128
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !valid {
        return Err("connector dataset_name is not a valid SQL identifier".to_owned());
    }
    Ok(template.replace("{dataset}", &format!("\"{dataset}\"")))
}

/// One cockpit preset query, bound to the connector it runs against.
fn preset(id: &str, label: &str, connector: &str, template: &str, schema: &str) -> Option<Value> {
    let sql = dataset_sql(template, schema).ok()?;
    Some(json!({"id": id, "label": label, "connector": connector, "sql": sql}))
}

/// The four cockpit presets, generated from the first readable Shopify and Google Ads
/// connectors' own names, quoted datasets and discovered Fivetran view schema. A preset is
/// only offered against a dataset that was read as the KPIs were.
fn studio_presets(
    shopify: Option<&(String, String, Option<String>)>,
    google: Option<&(String, String)>,
) -> Vec<Value> {
    let mut presets = Vec::new();
    if let Some((connector, dataset, _)) = shopify {
        presets.extend(preset(
            "daily_net_sales",
            "Daily net sales",
            connector,
            SHOPIFY_DAILY_SALES_SQL,
            dataset,
        ));
        presets.extend(preset(
            "top_products",
            "Top products",
            connector,
            TOP_PRODUCTS_SQL,
            dataset,
        ));
    }
    if let Some((connector, dataset)) = google {
        presets.extend(preset(
            "channel_performance",
            "Channel performance",
            connector,
            CHANNEL_PERFORMANCE_SQL,
            dataset,
        ));
    }
    if let Some((connector, _, Some(schema))) = shopify {
        presets.extend(preset(
            "fivetran_orders",
            &format!("{schema}.order"),
            connector,
            FIVETRAN_ORDERS_SQL,
            schema,
        ));
    }
    presets
}

type StudioResult = Vec<Vec<duckdb::types::Value>>;

/// What one commerce connector contributed to the KPI document.
enum KpiSource {
    Failed(String),
    Loaded(Vec<StudioResult>),
}

/// One enabled commerce connector and what its KPI queries returned.
struct KpiOutcome {
    kind: &'static str,
    connector: String,
    dataset: String,
    source: KpiSource,
}

/// Run fixed KPI queries, failing closed when any result reaches past `limit` rows: a
/// truncated aggregate is never a valid total.
fn kpi_queries(db: &duckdb::Connection, queries: &[&str], limit: usize) -> KpiSource {
    let mut results = Vec::new();
    for sql in queries {
        match studio_rows(db, sql, limit.saturating_add(1)) {
            Ok((_, rows)) if rows.len() > limit => {
                return KpiSource::Failed(ROW_LIMIT_EXCEEDED.to_owned());
            }
            Ok((_, rows)) => results.push(rows),
            // DuckDB diagnostics can quote row values, so keep them off the wire.
            Err(_) => {
                return KpiSource::Failed(
                    "KPI query failed against the connector database".to_owned(),
                );
            }
        }
    }
    KpiSource::Loaded(results)
}

fn kpi_source(
    manifest: &StoreManifest,
    connector: &archway_data_manifest::ConnectorSpec,
    queries: &[&str],
) -> KpiSource {
    match open_studio_db(manifest, connector) {
        Ok(db) => kpi_queries(&db, queries, KPI_ROW_LIMIT),
        Err(e) => KpiSource::Failed(e.message().to_owned()),
    }
}

fn money(units: i64) -> f64 {
    units as f64 / UNITS
}

fn ratio(numerator: Option<i64>, denominator: Option<i64>) -> Value {
    match (numerator, denominator) {
        (Some(n), Some(d)) if d > 0 => json!(crate::round_to(n as f64 / d as f64, 2)),
        _ => Value::Null,
    }
}

fn parse_day(value: Option<&duckdb::types::Value>) -> Option<chrono::NaiveDate> {
    chrono::NaiveDate::parse_from_str(&value.and_then(duck_text)?, "%Y-%m-%d").ok()
}

/// A trimmed three-letter ASCII ISO 4217 code, or `None` for a blank or malformed one.
fn iso_currency(raw: Option<&duckdb::types::Value>) -> Option<String> {
    let text = raw.and_then(duck_text)?;
    let code = text.trim();
    (code.len() == 3 && code.bytes().all(|b| b.is_ascii_alphabetic()))
        .then(|| code.to_ascii_uppercase())
}

#[derive(Default, Clone, Copy)]
struct Sales {
    orders: i64,
    gross: i64,
    discounts: i64,
    edits: i64,
    returns: i64,
    net: i64,
    refunds: i64,
}

impl Sales {
    fn from_row(row: &[duckdb::types::Value]) -> Sales {
        let at = |i: usize| row.get(i).and_then(duck_int).unwrap_or(0);
        Sales {
            orders: at(2),
            gross: at(3),
            discounts: at(4),
            edits: at(5),
            returns: at(6),
            net: at(7),
            refunds: at(8),
        }
    }

    fn add(&mut self, other: Sales) {
        self.orders += other.orders;
        self.gross += other.gross;
        self.discounts += other.discounts;
        self.edits += other.edits;
        self.returns += other.returns;
        self.net += other.net;
        self.refunds += other.refunds;
    }

    fn json(self) -> Value {
        json!({
            "orders": self.orders, "gross_sales": money(self.gross),
            "discounts": money(self.discounts), "order_edits": money(self.edits),
            "returns": money(self.returns), "net_sales": money(self.net),
            "refunds": money(self.refunds),
        })
    }
}

/// Shopify sales per currency and per `(currency, day)` from the canonical ledger.
#[derive(Default)]
struct ShopifySales {
    by_currency: std::collections::BTreeMap<String, Sales>,
    by_day:
        std::collections::BTreeMap<String, std::collections::BTreeMap<chrono::NaiveDate, Sales>>,
}

impl ShopifySales {
    fn add_rows(&mut self, rows: &[Vec<duckdb::types::Value>]) {
        for row in rows {
            let Some(day) = parse_day(row.first()) else {
                continue;
            };
            let currency = row
                .get(1)
                .and_then(duck_text)
                .filter(|c| !c.trim().is_empty())
                .unwrap_or_else(|| "UNKNOWN".to_owned());
            let values = Sales::from_row(row);
            self.by_currency
                .entry(currency.clone())
                .or_default()
                .add(values);
            self.by_day
                .entry(currency)
                .or_default()
                .entry(day)
                .or_default()
                .add(values);
        }
    }

    /// The currency with the most orders (ties broken alphabetically).
    fn primary(&self) -> Option<&str> {
        self.by_currency
            .iter()
            .max_by(|a, b| a.1.orders.cmp(&b.1.orders).then_with(|| b.0.cmp(a.0)))
            .map(|(currency, _)| currency.as_str())
    }
}

/// Spend and attributed revenue in exact units.
#[derive(Default, Clone, Copy)]
struct AdMoney {
    spend: i64,
    revenue: Option<i64>,
}

impl AdMoney {
    fn add(&mut self, spend: i64, revenue: Option<i64>) {
        self.spend += spend;
        self.revenue = match (self.revenue, revenue) {
            (Some(a), Some(b)) => Some(a + b),
            (a, b) => a.or(b),
        };
    }
}

/// One advertising connector's spend and attributed revenue, kept per verified ISO account
/// currency. Rows whose account currency is unmatched, blank or malformed are only counted:
/// their amounts are in unknown (possibly different) currencies, so they are never summed.
struct AdChannel {
    kind: &'static str,
    connector: String,
    status: &'static str,
    reason: Option<String>,
    by_currency: std::collections::BTreeMap<String, AdMoney>,
    unverified_rows: u64,
    daily: std::collections::BTreeMap<chrono::NaiveDate, i64>,
}

impl AdChannel {
    fn new(kind: &'static str, connector: String, source: KpiSource) -> AdChannel {
        let mut channel = AdChannel {
            kind,
            connector,
            status: "empty",
            reason: None,
            by_currency: Default::default(),
            unverified_rows: 0,
            daily: Default::default(),
        };
        let rows = match source {
            KpiSource::Failed(reason) => {
                channel.status = "failed";
                channel.reason = Some(reason);
                return channel;
            }
            KpiSource::Loaded(mut results) => results.drain(..).next().unwrap_or_default(),
        };
        for row in &rows {
            let spend = row.get(2).and_then(duck_int).unwrap_or(0);
            let revenue = row.get(3).and_then(duck_int);
            let Some(currency) = iso_currency(row.get(1)) else {
                let rows = row.get(4).and_then(duck_int).unwrap_or(1);
                channel.unverified_rows += u64::try_from(rows).unwrap_or(1).max(1);
                continue;
            };
            channel
                .by_currency
                .entry(currency)
                .or_default()
                .add(spend, revenue);
            if let Some(day) = parse_day(row.first()) {
                *channel.daily.entry(day).or_default() += spend;
            }
        }
        if !rows.is_empty() {
            channel.status = "ok";
        }
        channel
    }

    /// `verified` (one currency), `mixed` or `incomplete`; `None` without loaded spend.
    fn currency_status(&self) -> Option<&'static str> {
        if self.status != "ok" {
            None
        } else if self.unverified_rows > 0 {
            Some("incomplete")
        } else if self.by_currency.len() > 1 {
            Some("mixed")
        } else {
            Some("verified")
        }
    }

    /// The single verified account currency and its totals.
    fn verified(&self) -> Option<(&str, AdMoney)> {
        match self.currency_status() {
            Some("verified") => self
                .by_currency
                .iter()
                .next()
                .map(|(c, m)| (c.as_str(), *m)),
            _ => None,
        }
    }

    fn currency(&self) -> Result<&str, String> {
        let currencies = || {
            self.by_currency
                .keys()
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        };
        match self.currency_status() {
            Some("incomplete") => Err(format!(
                "{} has {} spend row(s) whose account currency is unknown (unmatched, blank or \
                 not an ISO code)",
                self.connector, self.unverified_rows
            )),
            Some("mixed") => Err(format!(
                "{} spend spans multiple account currencies ({})",
                self.connector,
                currencies()
            )),
            _ => self
                .verified()
                .map(|(c, _)| c)
                .ok_or_else(|| format!("{} has no spend", self.connector)),
        }
    }

    fn json(&self) -> Value {
        let verified = self.verified();
        let breakdown: Vec<Value> = self
            .by_currency
            .iter()
            .map(|(currency, m)| {
                json!({
                    "currency": currency, "spend": money(m.spend),
                    "attributed_revenue": m.revenue.map(money),
                    "roas": ratio(m.revenue, Some(m.spend)),
                })
            })
            .collect();
        json!({
            "channel": self.kind, "connector": self.connector,
            "status": self.status, "reason": self.reason,
            "currency": verified.map(|(c, _)| c),
            "currencies": self.by_currency.keys().collect::<Vec<_>>(),
            "currency_status": self.currency_status(),
            "by_currency": breakdown,
            "unverified_row_count": self.unverified_rows,
            "spend": verified.map(|(_, m)| money(m.spend)),
            "attributed_revenue": verified.and_then(|(_, m)| m.revenue).map(money),
            "roas": verified.map_or(Value::Null, |(_, m)| ratio(m.revenue, Some(m.spend))),
        })
    }
}

fn source_json(kind: &str, connector: Option<&str>, status: &str, reason: Option<&str>) -> Value {
    json!({"kind": kind, "connector": connector, "status": status, "reason": reason})
}

/// Wrap the canonical ledger template so every money column arrives as exact integer units.
fn shopify_kpi_template() -> String {
    format!(
        "SELECT CAST(event_date AS VARCHAR), currency, orders,
                CAST(gross_sales * 10000 AS BIGINT), CAST(discounts * 10000 AS BIGINT),
                CAST(order_edits * 10000 AS BIGINT), CAST(returns * 10000 AS BIGINT),
                CAST(net_sales * 10000 AS BIGINT), CAST(refunds * 10000 AS BIGINT)
         FROM (\n{SHOPIFY_DAILY_SALES_SQL}\n) AS daily_sales"
    )
}

/// The KPI queries of one connector kind, against that connector's own dataset. Shopify
/// also looks up its Fivetran-compatible view schema for the orders preset.
fn kpi_sql(kind: &str, dataset: &str) -> Result<Vec<String>, String> {
    match kind {
        "shopify" => Ok(vec![
            dataset_sql(&shopify_kpi_template(), dataset)?,
            FIVETRAN_ORDER_SCHEMA_SQL.to_owned(),
        ]),
        "meta_ads" => Ok(vec![dataset_sql(META_SPEND, dataset)?]),
        _ => Ok(vec![dataset_sql(GOOGLE_SPEND, dataset)?]),
    }
}

/// Read every enabled Shopify, Meta Ads and Google Ads connector in parallel.
fn studio_kpis(manifest: &StoreManifest) -> Value {
    let jobs: Vec<(&'static str, &archway_data_manifest::ConnectorSpec)> = manifest
        .enabled_connectors()
        .filter_map(|c| kpi_kind(&c.provider).map(|kind| (kind, c)))
        .collect();
    let outcomes = std::thread::scope(|scope| {
        let handles: Vec<_> = jobs
            .iter()
            .map(|&(kind, connector)| {
                let handle = scope.spawn(move || match kpi_sql(kind, &connector.dataset_name) {
                    Ok(sql) => {
                        let sql: Vec<&str> = sql.iter().map(String::as_str).collect();
                        kpi_source(manifest, connector, &sql)
                    }
                    Err(reason) => KpiSource::Failed(reason),
                });
                (kind, connector, handle)
            })
            .collect();
        handles
            .into_iter()
            .map(|(kind, connector, handle)| KpiOutcome {
                kind,
                connector: connector.name.clone(),
                dataset: connector.dataset_name.clone(),
                source: handle
                    .join()
                    .unwrap_or_else(|_| KpiSource::Failed("KPI worker failed".to_owned())),
            })
            .collect::<Vec<_>>()
    });
    assemble_kpis(outcomes)
}

/// Build the KPI document from every connector's outcome. Nothing is combined across
/// currencies, and a failed or truncated connector is never counted as complete data.
fn assemble_kpis(outcomes: Vec<KpiOutcome>) -> Value {
    use std::collections::{BTreeMap, BTreeSet};
    let mut sources = serde_json::Map::new();
    let mut statuses: Vec<(String, &'static str)> = Vec::new();
    let mut problems = Vec::new();
    let mut sales = ShopifySales::default();
    let mut shop_configured = false;
    let mut shop_failed = false;
    let mut preset_shopify: Option<(String, String, Option<String>)> = None;
    let mut preset_google: Option<(String, String)> = None;
    let mut ads = Vec::new();
    for outcome in outcomes {
        let KpiOutcome {
            kind,
            connector,
            dataset,
            source,
        } = outcome;
        if let KpiSource::Failed(reason) = &source {
            problems.push(format!("{connector} failed: {reason}"));
        }
        let (status, reason) = if kind == "shopify" {
            shop_configured = true;
            if let (KpiSource::Loaded(results), None) = (&source, &preset_shopify) {
                let views = results
                    .get(1)
                    .and_then(|rows| rows.first())
                    .and_then(|row| row.first())
                    .and_then(duck_text);
                preset_shopify = Some((connector.clone(), dataset.clone(), views));
            }
            match &source {
                KpiSource::Failed(reason) => {
                    shop_failed = true;
                    ("failed", Some(reason.clone()))
                }
                KpiSource::Loaded(results) => {
                    let rows = results.first().map(Vec::as_slice).unwrap_or_default();
                    sales.add_rows(rows);
                    (if rows.is_empty() { "empty" } else { "ok" }, None)
                }
            }
        } else {
            if kind == "google_ads"
                && preset_google.is_none()
                && matches!(source, KpiSource::Loaded(_))
            {
                preset_google = Some((connector.clone(), dataset.clone()));
            }
            let ad = AdChannel::new(kind, connector.clone(), source);
            let status = (ad.status, ad.reason.clone());
            ads.push(ad);
            status
        };
        sources.insert(
            connector.clone(),
            source_json(kind, Some(&connector), status, reason.as_deref()),
        );
        statuses.push((connector, status));
    }
    for kind in KPI_KINDS {
        let configured = match kind {
            "shopify" => shop_configured,
            _ => ads.iter().any(|ad| ad.kind == kind),
        };
        if !configured && !sources.contains_key(kind) {
            sources.insert(
                kind.to_owned(),
                source_json(kind, None, "unconfigured", None),
            );
        }
    }

    // Shopify: every currency is kept apart, headline and daily use the primary one. A
    // failed store means the merchant's totals are incomplete, so none are reported.
    let sales = (shop_configured && !shop_failed).then_some(sales);
    let primary = sales.as_ref().and_then(ShopifySales::primary);
    let primary_sales = primary.and_then(|c| sales.as_ref()?.by_currency.get(c).copied());
    let currencies: Vec<&String> = sales
        .as_ref()
        .map(|s| s.by_currency.keys().collect())
        .unwrap_or_default();
    let by_currency: Vec<Value> = sales
        .as_ref()
        .map(|s| {
            s.by_currency
                .iter()
                .map(|(currency, totals)| {
                    let mut row = totals.json();
                    row["currency"] = json!(currency);
                    row
                })
                .collect()
        })
        .unwrap_or_default();

    // Ads: combine only verified single-currency connectors in the Shopify KPI currency.
    let mut compatible: Vec<&AdChannel> = Vec::new();
    let mut blocked_kinds = BTreeSet::new();
    for ad in &ads {
        match ad.status {
            "failed" => {
                blocked_kinds.insert(ad.kind);
            }
            "ok" => match (ad.currency(), primary) {
                (Err(problem), _) => {
                    blocked_kinds.insert(ad.kind);
                    problems.push(problem);
                }
                (Ok(_), None) => {
                    blocked_kinds.insert(ad.kind);
                    problems.push(format!(
                        "{} spend cannot be compared: Shopify KPI currency is unknown",
                        ad.connector
                    ));
                }
                (Ok(currency), Some(shop)) if currency != shop => {
                    blocked_kinds.insert(ad.kind);
                    problems.push(format!(
                        "{} reports {currency} but Shopify KPIs are in {shop}",
                        ad.connector
                    ));
                }
                (Ok(_), Some(_)) => compatible.push(ad),
            },
            _ => {}
        }
    }
    let failed: Vec<&str> = statuses
        .iter()
        .filter(|s| s.1 == "failed")
        .map(|s| s.0.as_str())
        .collect();
    let combined = failed.is_empty() && problems.is_empty() && !compatible.is_empty();
    let ad_spend_unavailable_reason = if combined {
        None
    } else if problems.is_empty() {
        Some("No Meta Ads or Google Ads spend is available".to_owned())
    } else {
        Some(problems.join("; "))
    };
    let verified = |ad: &&AdChannel| ad.verified().map(|(_, m)| m);
    let ad_spend = combined.then(|| {
        compatible
            .iter()
            .filter_map(verified)
            .map(|m| m.spend)
            .sum::<i64>()
    });
    let attributed = combined
        .then(|| {
            compatible
                .iter()
                .filter_map(verified)
                .filter_map(|m| m.revenue)
                .reduce(|a, b| a + b)
        })
        .flatten();
    // A channel total only when every configured connector of that kind is verified.
    let channel_spend = |kind: &str| {
        if blocked_kinds.contains(kind) {
            return None;
        }
        compatible
            .iter()
            .filter(|ad| ad.kind == kind)
            .filter_map(verified)
            .map(|m| m.spend)
            .reduce(|a, b| a + b)
            .map(money)
    };

    // A contiguous calendar window ending on the latest observed event, zero-filled.
    let shop_days = primary.and_then(|c| sales.as_ref()?.by_day.get(c));
    let mut observed: BTreeSet<chrono::NaiveDate> = shop_days
        .map(|d| d.keys().copied().collect())
        .unwrap_or_default();
    let mut ad_days: BTreeMap<chrono::NaiveDate, i64> = BTreeMap::new();
    if combined {
        for ad in &compatible {
            for (day, units) in &ad.daily {
                *ad_days.entry(*day).or_default() += units;
                observed.insert(*day);
            }
        }
    }
    let window = observed.last().map(|end| {
        let start = *end - chrono::Days::new(DAILY_WINDOW_DAYS - 1);
        (start, *end)
    });
    let mut daily = Vec::new();
    if let Some((start, end)) = window {
        for day in start.iter_days().take_while(|d| *d <= end) {
            let mut row = shop_days
                .map(|days| days.get(&day).copied().unwrap_or_default().json())
                .unwrap_or_else(|| json!({}));
            row["date"] = json!(day.to_string());
            row["ad_spend"] =
                json!(combined.then(|| money(ad_days.get(&day).copied().unwrap_or(0))));
            daily.push(row);
        }
    }
    let daily_window = window.map(|(start, end)| {
        json!({
            "start": start.to_string(), "end": end.to_string(), "days": DAILY_WINDOW_DAYS,
            "observed_days": observed.range(start..=end).count(), "timezone": "UTC",
        })
    });

    // Overall status: a failed configured connector is never reported as complete data.
    let configured = statuses.len();
    let loaded = statuses.iter().filter(|s| s.1 == "ok").count();
    let (status, reason) = if configured == 0 {
        (
            "empty",
            Some("No Shopify, Meta Ads or Google Ads connector is enabled".to_owned()),
        )
    } else if failed.len() == configured {
        (
            "unavailable",
            Some(format!("Could not read {}", failed.join(", "))),
        )
    } else if !failed.is_empty() {
        (
            "partial",
            Some(format!(
                "Partial data: {} could not be read, so combined ad spend, blended ROAS and MER are withheld",
                failed.join(", ")
            )),
        )
    } else if loaded == 0 {
        (
            "empty",
            Some("Enabled commerce sources have no orders or ad spend yet".to_owned()),
        )
    } else {
        ("ok", None)
    };

    let presets = studio_presets(preset_shopify.as_ref(), preset_google.as_ref());
    let totals = primary_sales.unwrap_or_default();
    let shop_total = |units: i64| primary_sales.map(|_| money(units));
    let mut body = json!({
        "status": status,
        "currency": primary,
        "currencies": currencies,
        "multi_currency": currencies.len() > 1,
        "by_currency": by_currency,
        "totals": {
            "orders": primary_sales.map(|s| s.orders),
            "gross_sales": shop_total(totals.gross),
            "discounts": shop_total(totals.discounts),
            "order_edits": shop_total(totals.edits),
            "returns": shop_total(totals.returns),
            "net_sales": shop_total(totals.net),
            "refunds": shop_total(totals.refunds),
            "ad_spend": ad_spend.map(money),
            "meta_ads_spend": channel_spend("meta_ads"),
            "google_ads_spend": channel_spend("google_ads"),
            "attributed_revenue": attributed.map(money),
            "blended_roas": ratio(attributed, ad_spend),
            "mer": ratio(primary_sales.map(|s| s.net), ad_spend),
        },
        "ad_spend_unavailable_reason": ad_spend_unavailable_reason,
        "channels": ads.iter().map(AdChannel::json).collect::<Vec<_>>(),
        "daily": daily,
        "daily_window": daily_window,
        "sources": sources,
        "failed_sources": failed,
        "presets": presets,
    });
    if let Some(reason) = reason {
        body["reason"] = json!(reason);
    }
    body
}

const SCHEMA_OBJECTS_SQL: &str =
    "SELECT schema_name, table_name, 'table', CAST(estimated_size AS BIGINT)
     FROM duckdb_tables()
     WHERE NOT internal AND NOT temporary AND database_name = current_database()
       AND schema_name NOT IN ('information_schema', 'pg_catalog')
     UNION ALL
     SELECT schema_name, view_name, 'view', CAST(NULL AS BIGINT)
     FROM duckdb_views()
     WHERE NOT internal AND NOT temporary AND database_name = current_database()
       AND schema_name NOT IN ('information_schema', 'pg_catalog')
     ORDER BY 1, 2";
const SCHEMA_COLUMNS_SQL: &str = "SELECT schema_name, table_name, column_name, data_type
     FROM duckdb_columns()
     WHERE NOT internal AND database_name = current_database()
       AND schema_name NOT IN ('information_schema', 'pg_catalog')
     ORDER BY schema_name, table_name, column_index";
const MAX_SCHEMA_COLUMN_ROWS: usize = MAX_SCHEMA_OBJECTS * 64;

fn connector_schema(
    manifest: &StoreManifest,
    connector: &archway_data_manifest::ConnectorSpec,
) -> Value {
    let db = match open_studio_db(manifest, connector) {
        Ok(db) => db,
        Err(e) => {
            return json!({
                "connector": connector.name, "status": e.status(),
                "reason": e.message(), "objects": []
            });
        }
    };
    let (objects, columns) = match (
        studio_rows(&db, SCHEMA_OBJECTS_SQL, MAX_SCHEMA_OBJECTS + 1),
        studio_rows(&db, SCHEMA_COLUMNS_SQL, MAX_SCHEMA_COLUMN_ROWS + 1),
    ) {
        (Ok((_, objects)), Ok((_, columns))) => (objects, columns),
        _ => {
            return json!({
                "connector": connector.name, "status": "error",
                "reason": "cannot read the DuckDB catalog", "objects": []
            });
        }
    };
    // Columns beyond the catalog row cap may belong to any object.
    let catalog_truncated = columns.len() > MAX_SCHEMA_COLUMN_ROWS;
    let mut by_object: HashMap<(String, String), (usize, Vec<Value>)> = HashMap::new();
    for row in columns.iter().take(MAX_SCHEMA_COLUMN_ROWS) {
        if let [schema, table, name, kind] = row.as_slice() {
            let (count, list) = by_object
                .entry((
                    duck_text(schema).unwrap_or_default(),
                    duck_text(table).unwrap_or_default(),
                ))
                .or_default();
            *count += 1;
            if list.len() < MAX_SCHEMA_COLUMNS {
                list.push(json!({"name": duck_text(name), "type": duck_text(kind)}));
            }
        }
    }
    let objects_truncated = objects.len() > MAX_SCHEMA_OBJECTS;
    let mut columns_truncated = catalog_truncated;
    let objects: Vec<Value> = objects
        .iter()
        .take(MAX_SCHEMA_OBJECTS)
        .filter_map(|row| {
            let [schema, name, kind, rows] = row.as_slice() else {
                return None;
            };
            let (schema, name) = (duck_text(schema)?, duck_text(name)?);
            let (count, columns) = by_object
                .remove(&(schema.clone(), name.clone()))
                .unwrap_or_default();
            let truncated = count > columns.len() || catalog_truncated;
            columns_truncated |= truncated;
            Some(json!({
                "schema": schema, "name": name, "kind": duck_text(kind),
                // `estimated_size` comes from table statistics, never a count(*).
                "row_count": duck_int(rows), "row_count_exact": false,
                "compat_view": name_is_compat(&schema),
                "column_count": count, "columns_truncated": truncated,
                "columns": columns
            }))
        })
        .collect();
    json!({
        "connector": connector.name, "status": "ok",
        "objects_truncated": objects_truncated, "columns_truncated": columns_truncated,
        "truncated": objects_truncated || columns_truncated,
        "objects": objects
    })
}

impl archway_data_ui::StudioBackend for DuckDbStudioBackend {
    fn kpis(&self, manifest: &StoreManifest) -> Result<Value, String> {
        Ok(studio_kpis(manifest))
    }

    fn schema(&self, manifest: &StoreManifest) -> Result<Value, String> {
        let connectors: Vec<Value> = manifest
            .enabled_connectors()
            .map(|connector| connector_schema(manifest, connector))
            .collect();
        Ok(json!({"schema": "archway.studio-schema/1", "connectors": connectors}))
    }

    fn query(
        &self,
        manifest: &StoreManifest,
        connector: &str,
        sql: &str,
        limit: usize,
    ) -> Result<Value, String> {
        use archway_data_engine::sql_guard::{Dialect, validate_readonly_query};
        let spec = studio_connector(manifest, connector)
            .ok_or("connector must name an enabled connector in this manifest")?;
        let limit = limit.clamp(1, 500);
        validate_readonly_query(sql, Dialect::DuckDb).map_err(|_| REJECTED_SQL)?;
        let body = sql.trim_end_matches(|c: char| c.is_whitespace() || c == ';');
        // The newlines keep a trailing line comment from swallowing the wrapper.
        let wrapped = format!(
            "SELECT * FROM (\n{body}\n) AS archway_studio_query LIMIT {}",
            limit + 1
        );
        let db = open_studio_db(manifest, spec).map_err(|e| e.message().to_owned())?;
        let (columns, mut rows) = studio_rows(&db, &wrapped, limit + 1)?;
        let truncated = rows.len() > limit;
        rows.truncate(limit);
        let rows: Vec<Value> = rows
            .into_iter()
            .map(|row| Value::Array(row.into_iter().map(studio_cell).collect()))
            .collect();
        Ok(json!({
            "column_types": columns.iter().map(|(_, kind)| kind.clone()).collect::<Vec<_>>(),
            "columns": columns
                .into_iter()
                .map(|(name, kind)| json!({"name": name, "type": kind}))
                .collect::<Vec<_>>(),
            "row_count": rows.len(),
            "rows": rows,
            "truncated": truncated,
        }))
    }
}

fn name_is_compat(schema: &str) -> bool {
    schema.ends_with("_fivetran")
}

/// `mcp` transport.
pub enum McpTransport {
    Stdio,
    Http {
        addr: SocketAddr,
        allow_non_loopback: bool,
    },
}

/// `mcp` options beyond the transport.
pub struct McpOptions {
    pub manifest_path: PathBuf,
    pub allow_scaffold_root: Option<PathBuf>,
    pub max_query_rows: usize,
    pub max_response_bytes: usize,
}

/// `archway-data mcp`: the MCP agent surface pinned to one validated manifest.
pub fn mcp(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    opts: McpOptions,
    transport: McpTransport,
) -> Result<i32, CliError> {
    let secrets = collect_secrets(manifest, env);
    let config = McpServerConfig {
        manifest_path: opts.manifest_path,
        allow_scaffold_root: opts.allow_scaffold_root,
        max_query_rows: opts.max_query_rows,
        max_response_bytes: opts.max_response_bytes,
        secret_values: secrets.clone(),
    };
    config
        .validate()
        .map_err(|e| CliError::failure(scrub_str(&e.to_string(), &secrets)))?;
    let fail =
        |e: archway_data_mcp::McpError| CliError::failure(scrub_str(&e.to_string(), &secrets));
    match transport {
        // stdout is the JSON-RPC channel: no banner, no result line. EOF on stdin ends the session.
        McpTransport::Stdio => archway_data_mcp::run_stdio(config)
            .map(|()| 0)
            .map_err(fail),
        McpTransport::Http {
            addr,
            allow_non_loopback,
        } => crate::runtime()?.block_on(async move {
            let mut signals = StopSignals::register()?;
            let server = McpHttpServer::bind(config, addr, allow_non_loopback)
                .await
                .map_err(fail)?;
            listening("mcp_listening", server.local_addr());
            // Server failure, panic or a drain timeout exits non-zero; "stopped" means drained.
            let signal = server
                .run_until(signals.recv(), DRAIN_TIMEOUT)
                .await
                .map_err(fail)?;
            stopped("mcp", signal);
            Ok(0)
        }),
    }
}

/// `mcp install --client` value.
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpClientArg {
    /// Claude Code (`~/.claude.json`), or Claude Desktop with `--desktop`.
    Claude,
    /// Cursor (`~/.cursor/mcp.json`).
    Cursor,
    /// Codex CLI (`~/.codex/config.toml`).
    Codex,
}

impl From<McpClientArg> for InstallClient {
    fn from(value: McpClientArg) -> Self {
        match value {
            McpClientArg::Claude => InstallClient::Claude,
            McpClientArg::Cursor => InstallClient::Cursor,
            McpClientArg::Codex => InstallClient::Codex,
        }
    }
}

/// `archway-data mcp install`: register this binary as a stdio MCP server pinned to one
/// validated manifest. Dry run unless `--write`.
#[derive(clap::Args, Debug, Clone)]
pub struct McpInstallArgs {
    /// MCP client to configure.
    #[arg(long, value_enum)]
    pub client: McpClientArg,
    /// Manifest the server is pinned to (validated, stored as an absolute path).
    #[arg(long)]
    pub manifest: PathBuf,
    /// MCP server name ([A-Za-z0-9_-]{1,64}).
    #[arg(long, default_value = DEFAULT_SERVER_NAME)]
    pub name: String,
    /// Configure Claude Desktop instead of Claude Code (--client claude only).
    #[arg(long)]
    pub desktop: bool,
    /// Edit this file instead of the client's default config.
    #[arg(long)]
    pub config_path: Option<PathBuf>,
    /// Print the planned change without touching disk (the default).
    #[arg(long, conflicts_with = "write")]
    pub dry_run: bool,
    /// Apply the change: 0600 atomic write with a timestamped 0600 .bak of the old file.
    #[arg(long)]
    pub write: bool,
}

/// `archway-data mcp` subcommands.
#[derive(clap::Subcommand, Debug, Clone)]
pub enum McpCommand {
    /// Register archway-data as an MCP server for Claude, Cursor or Codex.
    Install(McpInstallArgs),
}

/// Run `mcp install` and print its JSON report line on stdout.
pub fn run_mcp_install(
    args: &McpInstallArgs,
    env: &HashMap<String, String>,
) -> Result<i32, CliError> {
    let exe = std::env::current_exe()
        .and_then(std::fs::canonicalize)
        .map_err(|e| {
            CliError::failure(format!("cannot resolve the archway-data executable: {e}"))
        })?;
    let report = mcp_install(args, env, &exe)?;
    println!("{}", json_line(&report));
    Ok(0)
}

fn absolute(path: &std::path::Path, what: &str) -> Result<PathBuf, CliError> {
    std::path::absolute(path).map_err(|e| CliError::failure(format!("cannot resolve {what}: {e}")))
}

fn mcp_install(
    args: &McpInstallArgs,
    env: &HashMap<String, String>,
    exe: &std::path::Path,
) -> Result<Value, CliError> {
    let manifest = std::fs::canonicalize(&args.manifest)
        .map_err(|e| CliError::failure(format!("cannot resolve --manifest: {e}")))?;
    // Only a manifest that validates is ever registered.
    load_manifest(&manifest).map_err(|e| {
        CliError::failure(format!(
            "--manifest failed validation ({}): {e}",
            e.diagnostic_code()
        ))
    })?;
    let config_path = args
        .config_path
        .as_deref()
        .map(|p| absolute(p, "--config-path"))
        .transpose()?;
    let home = match env.get("HOME").filter(|h| !h.is_empty()) {
        Some(h) => PathBuf::from(h),
        None if config_path.is_some() => PathBuf::from("/"),
        None => return Err(CliError::failure("HOME is not set; pass --config-path")),
    };
    if config_path.is_none() && !home.is_absolute() {
        return Err(CliError::failure("HOME must be an absolute path"));
    }
    let opts = InstallOptions {
        client: args.client.into(),
        manifest_path: manifest,
        server_name: args.name.clone(),
        desktop: args.desktop,
        config_path,
        write: args.write && !args.dry_run,
        command: exe.to_path_buf(),
        home,
    };
    install(&opts)
        .map(|r| r.to_value())
        .map_err(|e| CliError::failure(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// A fake server that waits for shutdown, then finishes with `outcome`.
    fn server(
        outcome: Result<(), &'static str>,
    ) -> (
        tokio::task::JoinHandle<Result<(), &'static str>>,
        oneshot::Sender<()>,
    ) {
        let (tx, rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = rx.await;
            outcome
        });
        (task, tx)
    }

    #[test]
    fn clean_drain_reports_drained() {
        rt().block_on(async {
            let (task, tx) = server(Ok(()));
            let got = supervise("UI", task, tx, async { "SIGTERM" }, DRAIN_TIMEOUT).await;
            assert_eq!(got.unwrap(), "SIGTERM");
        });
    }

    #[test]
    fn server_error_while_draining_is_propagated() {
        rt().block_on(async {
            let (task, tx) = server(Err("accept loop failed"));
            let err = supervise("UI", task, tx, async { "SIGINT" }, DRAIN_TIMEOUT)
                .await
                .unwrap_err();
            assert_ne!(err.code, 0);
            assert!(
                err.message.contains("accept loop failed"),
                "{}",
                err.message
            );
        });
    }

    #[test]
    fn panicked_server_task_is_propagated() {
        rt().block_on(async {
            let (tx, rx) = oneshot::channel::<()>();
            let task = tokio::spawn(async move {
                let _ = rx.await;
                if true {
                    panic!("boom");
                }
                Ok::<(), &'static str>(())
            });
            let err = supervise("UI", task, tx, async { "SIGTERM" }, DRAIN_TIMEOUT)
                .await
                .unwrap_err();
            assert!(err.message.contains("task failed"), "{}", err.message);
        });
    }

    #[test]
    fn unexpected_server_exit_before_a_signal_is_an_error() {
        rt().block_on(async {
            let task = tokio::spawn(async { Err::<(), _>("bind lost") });
            let (tx, _rx) = oneshot::channel::<()>();
            let err = supervise(
                "UI",
                task,
                tx,
                std::future::pending::<&'static str>(),
                DRAIN_TIMEOUT,
            )
            .await
            .unwrap_err();
            assert!(
                err.message.contains("stopped unexpectedly: bind lost"),
                "{}",
                err.message
            );
        });
    }

    #[test]
    fn drain_timeout_is_an_error() {
        rt().block_on(async {
            let task = tokio::spawn(std::future::pending::<Result<(), &'static str>>());
            let (tx, _rx) = oneshot::channel::<()>();
            let err = supervise(
                "UI",
                task,
                tx,
                async { "SIGTERM" },
                Duration::from_millis(20),
            )
            .await
            .unwrap_err();
            assert!(err.message.contains("did not drain"), "{}", err.message);
        });
    }

    // ------------------------------------------------------------ studio backend

    #[test]
    fn only_the_macos_tmp_and_var_roots_are_expanded() {
        let expand = |p: &str| macos_system_root(std::path::Path::new(p));
        assert_eq!(expand("/tmp/a/b"), PathBuf::from("/private/tmp/a/b"));
        assert_eq!(
            expand("/var/folders/x"),
            PathBuf::from("/private/var/folders/x")
        );
        for unchanged in [
            "/tmpx/a",
            "/private/tmp/a",
            "tmp/a",
            "/home/tmp/a",
            "/Users/x",
            "/tmp",
        ] {
            assert_eq!(expand(unchanged), PathBuf::from(unchanged), "{unchanged}");
        }
    }

    fn text(value: &str) -> duckdb::types::Value {
        duckdb::types::Value::Text(value.to_owned())
    }

    /// One canonical ledger row with `net` units of net sales and no other money.
    fn shop_row(day: &str, currency: &str, orders: i64, net: i64) -> Vec<duckdb::types::Value> {
        use duckdb::types::Value::BigInt;
        vec![
            text(day),
            text(currency),
            BigInt(orders),
            BigInt(net),
            BigInt(0),
            BigInt(0),
            BigInt(0),
            BigInt(net),
            BigInt(0),
        ]
    }

    fn ad_row(day: &str, currency: Option<&str>, spend: i64) -> Vec<duckdb::types::Value> {
        use duckdb::types::Value::{BigInt, Null};
        vec![
            text(day),
            currency.map_or(Null, text),
            BigInt(spend),
            BigInt(spend * 2),
            BigInt(1),
        ]
    }

    fn outcome(kind: &'static str, connector: &str, source: KpiSource) -> KpiOutcome {
        KpiOutcome {
            kind,
            connector: connector.to_owned(),
            dataset: format!("src_{kind}"),
            source,
        }
    }

    fn usd_shop() -> KpiOutcome {
        let rows = vec![shop_row("2026-01-01", "USD", 2, 1_000_000)];
        outcome("shopify", "shopify", KpiSource::Loaded(vec![rows]))
    }

    #[test]
    fn kpi_queries_fail_closed_past_the_row_cap() {
        let db = duckdb::Connection::open_in_memory().unwrap();
        let five = "SELECT n FROM (VALUES (1), (2), (3), (4), (5)) AS t(n)";
        match kpi_queries(&db, &[five], 5) {
            KpiSource::Loaded(results) => assert_eq!(results[0].len(), 5),
            KpiSource::Failed(reason) => panic!("{reason}"),
        }
        match kpi_queries(&db, &["SELECT 1", five], 4) {
            KpiSource::Failed(reason) => assert_eq!(reason, ROW_LIMIT_EXCEEDED),
            KpiSource::Loaded(_) => panic!("a truncated KPI result was accepted"),
        }
    }

    #[test]
    fn kpi_row_cap_overflow_is_a_failed_source_never_ok() {
        let google = outcome(
            "google_ads",
            "google_ads",
            KpiSource::Failed(ROW_LIMIT_EXCEEDED.to_owned()),
        );
        let k = assemble_kpis(vec![usd_shop(), google]);
        assert_eq!(k["status"], "partial", "{k}");
        assert_eq!(k["failed_sources"], json!(["google_ads"]));
        assert_eq!(k["sources"]["google_ads"]["status"], "failed");
        assert_eq!(k["sources"]["google_ads"]["reason"], ROW_LIMIT_EXCEEDED);
        assert_eq!(k["totals"]["net_sales"], 100.0);
        for key in ["ad_spend", "blended_roas", "mer", "google_ads_spend"] {
            assert_eq!(k["totals"][key], Value::Null, "{key}");
        }

        let shop = outcome(
            "shopify",
            "shopify",
            KpiSource::Failed(ROW_LIMIT_EXCEEDED.to_owned()),
        );
        let k = assemble_kpis(vec![shop]);
        assert_eq!(k["status"], "unavailable", "{k}");
        assert_eq!(k["sources"]["shopify"]["status"], "failed");
        assert_eq!(k["totals"]["net_sales"], Value::Null);
        assert_eq!(k["totals"]["orders"], Value::Null);
    }

    #[test]
    fn ad_currency_is_verified_on_every_row_before_aggregation() {
        let meta = |rows: Vec<Vec<duckdb::types::Value>>| {
            let source = KpiSource::Loaded(vec![rows]);
            assemble_kpis(vec![usd_shop(), outcome("meta_ads", "meta_ads", source)])
        };
        for (code, status) in [
            (Some("USD"), "verified"),
            (Some(" usd "), "verified"),
            (Some("   "), "incomplete"),
            (Some(""), "incomplete"),
            (Some("US"), "incomplete"),
            (Some("US1"), "incomplete"),
            (Some("USDX"), "incomplete"),
            (None, "incomplete"),
        ] {
            let rows = vec![
                ad_row("2026-01-01", Some("USD"), 100_000),
                ad_row("2026-01-02", code, 50_000),
            ];
            let k = meta(rows);
            let channel = &k["channels"][0];
            assert_eq!(channel["currency_status"], status, "{code:?}: {channel}");
            if status == "verified" {
                assert_eq!(channel["spend"], 15.0);
                assert_eq!(k["totals"]["ad_spend"], 15.0);
                assert_eq!(k["totals"]["mer"], 6.67);
            } else {
                assert_eq!(channel["spend"], Value::Null, "{code:?}");
                assert_eq!(channel["attributed_revenue"], Value::Null);
                assert_eq!(k["totals"]["ad_spend"], Value::Null);
                assert_eq!(k["totals"]["blended_roas"], Value::Null);
                assert_eq!(k["totals"]["mer"], Value::Null);
                assert_eq!(
                    channel["by_currency"],
                    json!([{
                        "currency": "USD", "spend": 10.0, "attributed_revenue": 20.0, "roas": 2.0,
                    }])
                );
                assert_eq!(channel["unverified_row_count"], 1);
            }
        }

        let k = meta(vec![
            ad_row("2026-01-01", Some("USD"), 100_000),
            ad_row("2026-01-01", Some("EUR"), 50_000),
        ]);
        let channel = &k["channels"][0];
        assert_eq!(channel["currency_status"], "mixed", "{channel}");
        assert_eq!(channel["spend"], Value::Null);
        assert_eq!(channel["currency"], Value::Null);
        assert_eq!(channel["currencies"], json!(["EUR", "USD"]));
        assert_eq!(channel["by_currency"][0]["spend"], 5.0);
        assert_eq!(channel["by_currency"][1]["spend"], 10.0);
        assert_eq!(k["totals"]["ad_spend"], Value::Null);
        assert_eq!(k["totals"]["meta_ads_spend"], Value::Null);
        assert!(
            k["ad_spend_unavailable_reason"]
                .as_str()
                .unwrap()
                .contains("multiple account currencies")
        );
    }

    #[test]
    fn unverified_ad_rows_are_counted_never_summed_across_unknown_currencies() {
        let mut unmatched = ad_row("2026-01-02", None, 70_000);
        unmatched[4] = duckdb::types::Value::BigInt(3);
        let mut blank = ad_row("2026-01-03", Some("  "), 90_000);
        blank[4] = duckdb::types::Value::BigInt(2);
        let rows = vec![
            ad_row("2026-01-01", Some("USD"), 100_000),
            unmatched,
            blank,
            ad_row("2026-01-04", Some("EURO"), 40_000),
        ];
        let source = KpiSource::Loaded(vec![rows]);
        let k = assemble_kpis(vec![usd_shop(), outcome("google_ads", "gads", source)]);
        let channel = &k["channels"][0];
        assert_eq!(channel["currency_status"], "incomplete", "{channel}");
        assert_eq!(channel["unverified_row_count"], 6, "{channel}");
        // Only verified ISO currencies have amounts; unknown ones are never a subtotal.
        assert_eq!(
            channel["by_currency"],
            json!([{"currency": "USD", "spend": 10.0, "attributed_revenue": 20.0, "roas": 2.0}])
        );
        assert_eq!(channel["currencies"], json!(["USD"]));
        assert!(!channel.to_string().contains("unknown"), "{channel}");
        for key in ["spend", "attributed_revenue", "roas", "currency"] {
            assert_eq!(channel[key], Value::Null, "{key}");
        }
        assert_eq!(k["totals"]["ad_spend"], Value::Null);
        assert_eq!(k["totals"]["google_ads_spend"], Value::Null);
        let reason = k["ad_spend_unavailable_reason"].as_str().unwrap();
        assert!(reason.contains("gads has 6 spend row(s)"), "{reason}");
    }

    #[test]
    fn commerce_connectors_are_chosen_by_provider_and_read_their_own_dataset() {
        assert_eq!(kpi_kind("shopify"), Some("shopify"));
        assert_eq!(kpi_kind("shopify_bulk"), Some("shopify"));
        assert_eq!(kpi_kind("meta_ads"), Some("meta_ads"));
        assert_eq!(kpi_kind("google_ads"), Some("google_ads"));
        for other in [
            "klaviyo",
            "stripe",
            "rest_source",
            "src_shopify",
            "Shopify",
            "",
        ] {
            assert_eq!(kpi_kind(other), None, "{other}");
        }
        for (kind, table) in [
            ("shopify", "\"shopify_raw\".orders"),
            ("meta_ads", "\"shopify_raw\".insights"),
            ("google_ads", "\"shopify_raw\".campaign_stats"),
        ] {
            let sql = kpi_sql(kind, "shopify_raw").unwrap()[0].clone();
            assert!(sql.contains(table), "{kind}: {sql}");
            assert!(
                !sql.contains("{dataset}") && !sql.contains("src_"),
                "{kind}"
            );
        }
        assert!(kpi_sql("google_ads", "_x9").is_ok());
        assert!(kpi_sql("google_ads", &"a".repeat(128)).is_ok());
        for bad in [
            "",
            "9lives",
            "has space",
            "quo\"te",
            "semi;colon",
            "dotted.name",
            "dash-name",
            "é",
            &"a".repeat(129),
        ] {
            let err = kpi_sql("google_ads", bad).unwrap_err();
            assert!(err.contains("not a valid SQL identifier"), "{bad}: {err}");
        }
    }

    #[test]
    fn a_refused_dataset_name_is_a_failed_source_that_makes_the_kpis_partial() {
        let source = match kpi_sql("google_ads", "bad name") {
            Ok(_) => panic!("an invalid dataset name was accepted"),
            Err(reason) => KpiSource::Failed(reason),
        };
        let k = assemble_kpis(vec![usd_shop(), outcome("google_ads", "gads", source)]);
        assert_eq!(k["status"], "partial", "{k}");
        assert_eq!(k["failed_sources"], json!(["gads"]));
        assert_eq!(k["sources"]["gads"]["status"], "failed");
        assert_eq!(k["totals"]["net_sales"], 100.0);
        assert_eq!(k["totals"]["ad_spend"], Value::Null);
    }

    /// Run one raw KPI template against an in-memory fixture, rows as debug strings.
    fn raw_kpi_rows(fixture: &str, template: &str) -> Vec<Vec<duckdb::types::Value>> {
        let db = duckdb::Connection::open_in_memory().unwrap();
        db.execute_batch(fixture).unwrap();
        let sql = dataset_sql(template, "ads").unwrap();
        let mut stmt = db.prepare(&sql).unwrap();
        let mut rows = stmt.query([]).unwrap();
        let mut out = Vec::new();
        while let Some(row) = rows.next().unwrap() {
            out.push(
                (0..5)
                    .map(|i| row.get::<_, duckdb::types::Value>(i).unwrap())
                    .collect(),
            );
        }
        out
    }

    /// Account 1 is a clean `usd`, 2 has both `USD` and NULL, 3 `EURO`, 4 blank, 5 both
    /// `USD` and `EUR`; spend on account 9 matches no account at all.
    fn assert_unverified_money_is_null(rows: &[Vec<duckdb::types::Value>]) {
        use duckdb::types::Value::{BigInt, Null};
        assert_eq!(rows.len(), 2, "{rows:?}");
        // The NULL-currency bucket only counts rows: accounts 2, 3, 4, 5 and 9.
        assert_eq!(rows[0][1], Null, "{rows:?}");
        assert_eq!(rows[0][2], Null, "spend of unverified rows is never summed");
        assert_eq!(
            rows[0][3], Null,
            "revenue of unverified rows is never summed"
        );
        assert_eq!(duck_int(&rows[0][4]), Some(5));
        // Only the clean account is verified, upper-cased and trimmed.
        assert_eq!(rows[1][1], text("USD"));
        assert_eq!(duck_int(&rows[1][2]), Some(100_000));
        assert_eq!(duck_int(&rows[1][3]), Some(200_000));
        assert_eq!(duck_int(&rows[1][4]), Some(1));
        assert!(!rows.iter().any(|r| r[2] == BigInt(1_500_000)));
    }

    #[test]
    fn ad_kpi_sql_returns_null_money_for_unverified_account_currencies() {
        let meta = "CREATE SCHEMA ads;
            CREATE TABLE ads.accounts (id VARCHAR, account_id VARCHAR, currency VARCHAR);
            INSERT INTO ads.accounts VALUES
                ('act_1', '1', ' usd '), ('act_2', '2', 'USD'), ('act_2', '2', NULL),
                ('act_3', '3', 'EURO'), ('act_4', '4', '  '), ('act_5', '5', 'USD'),
                ('act_5', '5', 'EUR');
            CREATE TABLE ads.insights (date DATE, account_id VARCHAR, spend DECIMAL(18,4),
                                       action_values JSON);
            INSERT INTO ads.insights VALUES
                ('2026-01-01', '1', 10, '[{\"action_type\": \"purchase\", \"value\": \"20\"}]'),
                ('2026-01-01', '2', 20, '[{\"action_type\": \"purchase\", \"value\": \"40\"}]'),
                ('2026-01-01', '3', 30, '[{\"action_type\": \"purchase\", \"value\": \"60\"}]'),
                ('2026-01-01', '4', 40, '[{\"action_type\": \"purchase\", \"value\": \"80\"}]'),
                ('2026-01-01', '5', 50, '[{\"action_type\": \"purchase\", \"value\": \"90\"}]'),
                ('2026-01-01', '9', 10, '[{\"action_type\": \"purchase\", \"value\": \"10\"}]');";
        assert_unverified_money_is_null(&raw_kpi_rows(meta, META_SPEND));

        let google = "CREATE SCHEMA ads;
            CREATE TABLE ads.accounts (id BIGINT, currency_code VARCHAR);
            INSERT INTO ads.accounts VALUES
                (1, ' usd '), (2, 'USD'), (2, NULL), (3, 'EURO'), (4, '  '), (5, 'USD'), (5, 'EUR');
            CREATE TABLE ads.campaign_stats (date DATE, customer_id BIGINT, cost_micros BIGINT,
                                             conversions_value DOUBLE);
            INSERT INTO ads.campaign_stats VALUES
                ('2026-01-01', 1, 10000000, 20), ('2026-01-01', 2, 20000000, 40),
                ('2026-01-01', 3, 30000000, 60), ('2026-01-01', 4, 40000000, 80),
                ('2026-01-01', 5, 50000000, 90), ('2026-01-01', 9, 10000000, 10);";
        assert_unverified_money_is_null(&raw_kpi_rows(google, GOOGLE_SPEND));
    }

    #[test]
    fn presets_use_each_connectors_own_name_dataset_and_view_schema() {
        let shop = (
            "custom_shopify".to_owned(),
            "custom_shop".to_owned(),
            Some("custom_fivetran".to_owned()),
        );
        let google = ("custom_google_ads".to_owned(), "custom_gads".to_owned());
        let presets = studio_presets(Some(&shop), Some(&google));
        let ids: Vec<&str> = presets.iter().map(|p| p["id"].as_str().unwrap()).collect();
        assert_eq!(
            ids,
            [
                "daily_net_sales",
                "top_products",
                "channel_performance",
                "fivetran_orders"
            ]
        );
        for p in &presets {
            let sql = p["sql"].as_str().unwrap();
            assert!(!sql.contains("{dataset}"), "{sql}");
            assert!(!sql.contains("src_shopify") && !sql.contains("src_google_ads"));
            let (connector, schema) = match p["id"].as_str().unwrap() {
                "channel_performance" => ("custom_google_ads", "\"custom_gads\"."),
                "fivetran_orders" => ("custom_shopify", "\"custom_fivetran\".\"order\""),
                _ => ("custom_shopify", "\"custom_shop\"."),
            };
            assert_eq!(p["connector"], connector);
            assert!(sql.contains(schema), "{sql}");
        }
        assert_eq!(presets[3]["label"], "custom_fivetran.order");

        // No readable connector, or an unquotable name, means no preset, never raw SQL.
        assert!(studio_presets(None, None).is_empty());
        let bad = (
            "s".to_owned(),
            "x\"; DROP".to_owned(),
            Some("y z".to_owned()),
        );
        assert!(studio_presets(Some(&bad), None).is_empty());
    }

    #[test]
    fn order_edit_proration_divides_decimals_exactly_with_ties_to_even() {
        // The same expression `fct_shopify_financial_events` uses, never a DOUBLE division.
        assert!(
            SHOPIFY_DAILY_SALES_SQL
                .contains("decimal_division(discount * edit_units, quantity, 4)")
        );
        assert!(
            SHOPIFY_DAILY_SALES_SQL.contains("decimal_division(tax * edit_units, quantity, 4)")
        );
        assert!(!SHOPIFY_DAILY_SALES_SQL.contains("/ quantity"));
        let db = duckdb::Connection::open_in_memory().unwrap();
        let divide = |numerator: &str, quantity: i32| -> String {
            db.query_row(
                &format!(
                    "SELECT CAST(decimal_division(CAST({numerator} AS DECIMAL(18,4)), \
                     CAST({quantity} AS INTEGER), 4) AS VARCHAR)"
                ),
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        assert_eq!(divide("0.0005", 2), "0.0002");
        assert_eq!(divide("-0.0005", 2), "-0.0002");
        assert_eq!(divide("0.0015", 2), "0.0008");
        assert_eq!(divide("1.0005", 2), "0.5002");
        assert_eq!(divide("-6", 3), "-2.0000");
    }

    #[test]
    fn integers_beyond_the_javascript_safe_range_become_exact_strings() {
        use duckdb::types::Value as D;
        assert_eq!(
            studio_cell(D::BigInt(9_007_199_254_740_991)),
            json!(9_007_199_254_740_991_i64)
        );
        assert_eq!(
            studio_cell(D::BigInt(9_007_199_254_740_993)),
            json!("9007199254740993")
        );
        assert_eq!(
            studio_cell(D::BigInt(-9_007_199_254_740_993)),
            json!("-9007199254740993")
        );
        assert_eq!(
            studio_cell(D::BigInt(i64::MIN)),
            json!(i64::MIN.to_string())
        );
        assert_eq!(
            studio_cell(D::UBigInt(u64::MAX)),
            json!(u64::MAX.to_string())
        );
        assert_eq!(
            studio_cell(D::HugeInt(i128::MIN)),
            json!(i128::MIN.to_string())
        );
        assert_eq!(
            studio_cell(D::UHugeInt(u128::MAX)),
            json!(u128::MAX.to_string())
        );
        assert_eq!(studio_cell(D::HugeInt(-42)), json!(-42));
        assert_eq!(
            studio_cell(D::List(vec![D::BigInt(9_007_199_254_740_993), D::Int(1)])),
            json!(["9007199254740993", 1])
        );
    }

    // ------------------------------------------------------------ mcp install

    use std::os::unix::fs::{PermissionsExt, symlink};

    struct InstallFx {
        _tmp: tempfile::TempDir,
        root: PathBuf,
        manifest: PathBuf,
        env: HashMap<String, String>,
        exe: PathBuf,
    }

    fn install_fixture() -> InstallFx {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        std::fs::write(
            root.join("source.json"),
            json!({
                "schema": "archway.rest-source/1", "name": "sales", "base_url": "https://api.example.com",
                "auth": {"type": "bearer", "env": "SALES_KEY"},
                "streams": [{"name": "items", "path": "/items"}]
            })
            .to_string(),
        )
        .unwrap();
        let manifest = root.join("manifest.json");
        std::fs::write(
            &manifest,
            json!({
                "schema": "archway.sync-manifest/2", "merchant_id": "example-store",
                "work_root": root.join("work"), "state_root": root.join("state"),
                "receipt_dir": root.join("receipts"),
                "connectors": [{
                    "name": "sales", "kind": "rest_source", "spec_path": "source.json",
                    "dataset_name": "src_sales", "database_filename": "sales_raw.duckdb",
                    "schedule": {"interval_seconds": 3600}
                }]
            })
            .to_string(),
        )
        .unwrap();
        let home = root.join("home");
        std::fs::create_dir(&home).unwrap();
        let env = HashMap::from([("HOME".to_string(), home.to_string_lossy().into_owned())]);
        InstallFx {
            exe: root.join("bin/archway-data"),
            _tmp: tmp,
            root,
            manifest,
            env,
        }
    }

    fn install_args(fx: &InstallFx, client: McpClientArg) -> McpInstallArgs {
        McpInstallArgs {
            client,
            manifest: fx.manifest.clone(),
            name: DEFAULT_SERVER_NAME.into(),
            desktop: false,
            config_path: None,
            dry_run: false,
            write: false,
        }
    }

    fn mode(path: &std::path::Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn install_dry_run_is_the_default_and_touches_nothing() {
        let fx = install_fixture();
        let report =
            mcp_install(&install_args(&fx, McpClientArg::Cursor), &fx.env, &fx.exe).unwrap();
        let home = fx.root.join("home");
        assert_eq!(report["status"], "would_added");
        assert_eq!(report["dry_run"], true);
        assert_eq!(report["written"], false);
        assert_eq!(report["config_path"], json!(home.join(".cursor/mcp.json")));
        let snippet: Value = serde_json::from_str(report["snippet"].as_str().unwrap()).unwrap();
        assert_eq!(
            snippet["mcpServers"]["archway-data"],
            json!({"command": fx.exe, "args": ["mcp", "--manifest", fx.manifest]})
        );
        assert!(report["diff"].as_str().unwrap().starts_with("+ {"));
        assert!(!home.join(".cursor").exists());
    }

    #[test]
    fn install_claude_write_is_atomic_0600_idempotent_and_backed_up() {
        let fx = install_fixture();
        let config = fx.root.join("home/.claude.json");
        std::fs::write(
            &config,
            r#"{"numStartups": 12, "mcpServers": {"other": {"command": "other-server"}}}"#,
        )
        .unwrap();
        let mut args = install_args(&fx, McpClientArg::Claude);
        args.write = true;
        let first = mcp_install(&args, &fx.env, &fx.exe).unwrap();
        assert_eq!(first["status"], "added");
        assert_eq!(first["other_servers"], json!(["other"]));
        let backup = PathBuf::from(first["backup_path"].as_str().unwrap());
        assert!(
            backup
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .ends_with(".bak")
        );
        assert_eq!(mode(&backup), 0o600);
        assert!(
            std::fs::read_to_string(&backup)
                .unwrap()
                .contains("other-server")
        );
        assert_eq!(mode(&config), 0o600);
        let doc: Value = serde_json::from_str(&std::fs::read_to_string(&config).unwrap()).unwrap();
        assert_eq!(doc["numStartups"], 12);
        assert_eq!(
            doc["mcpServers"]["other"],
            json!({"command": "other-server"})
        );
        assert_eq!(doc["mcpServers"]["archway-data"]["type"], "stdio");

        let before = std::fs::read(&config).unwrap();
        let second = mcp_install(&args, &fx.env, &fx.exe).unwrap();
        assert_eq!(second["status"], "unchanged");
        assert_eq!(second["backup_path"], Value::Null);
        assert_eq!(std::fs::read(&config).unwrap(), before);
        let backups = std::fs::read_dir(fx.root.join("home"))
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".bak")
            })
            .count();
        assert_eq!(backups, 1);
    }

    #[test]
    fn install_codex_upserts_a_toml_section() {
        let fx = install_fixture();
        let config = fx.root.join("home/.codex/config.toml");
        std::fs::create_dir_all(config.parent().unwrap()).unwrap();
        std::fs::write(
            &config,
            "model = \"o4\"\n\n[mcp_servers.other]\ncommand = \"x\"\n",
        )
        .unwrap();
        let mut args = install_args(&fx, McpClientArg::Codex);
        args.write = true;
        let report = mcp_install(&args, &fx.env, &fx.exe).unwrap();
        assert_eq!(report["format"], "toml");
        assert_eq!(report["status"], "added");
        let text = std::fs::read_to_string(&config).unwrap();
        assert!(text.starts_with("model = \"o4\"\n\n[mcp_servers.other]\ncommand = \"x\"\n"));
        assert!(text.contains("[mcp_servers.archway-data]\ncommand = \""));
        assert!(text.contains(&format!("\"--manifest\", \"{}\"]", fx.manifest.display())));
        assert_eq!(
            mcp_install(&args, &fx.env, &fx.exe).unwrap()["status"],
            "unchanged"
        );
    }

    #[test]
    fn install_refuses_symlinks_bad_flags_and_invalid_manifests() {
        let fx = install_fixture();
        let real = fx.root.join("real.json");
        std::fs::write(&real, "{}").unwrap();
        let link = fx.root.join("home/link.json");
        symlink(&real, &link).unwrap();
        let mut args = install_args(&fx, McpClientArg::Cursor);
        args.config_path = Some(link);
        args.write = true;
        let err = mcp_install(&args, &fx.env, &fx.exe).unwrap_err();
        assert!(err.message.contains("symlink"), "{}", err.message);
        assert_eq!(std::fs::read_to_string(&real).unwrap(), "{}");

        let linked_dir = fx.root.join("home/linked");
        symlink(fx.root.join("home"), &linked_dir).unwrap();
        args.config_path = Some(linked_dir.join("mcp.json"));
        assert!(mcp_install(&args, &fx.env, &fx.exe).is_err());

        let mut args = install_args(&fx, McpClientArg::Cursor);
        args.desktop = true;
        assert!(
            mcp_install(&args, &fx.env, &fx.exe)
                .unwrap_err()
                .message
                .contains("--desktop")
        );

        let mut args = install_args(&fx, McpClientArg::Claude);
        args.name = "bad.name".into();
        assert!(mcp_install(&args, &fx.env, &fx.exe).is_err());

        std::fs::write(&fx.manifest, "{}").unwrap();
        let err =
            mcp_install(&install_args(&fx, McpClientArg::Claude), &fx.env, &fx.exe).unwrap_err();
        assert!(err.message.contains("validation"), "{}", err.message);
    }

    #[test]
    fn run_mcp_install_prints_a_dry_run_report() {
        let fx = install_fixture();
        let mut args = install_args(&fx, McpClientArg::Codex);
        let target = fx.root.join("home/codex.toml");
        args.config_path = Some(target.clone());
        args.dry_run = true;
        assert_eq!(run_mcp_install(&args, &fx.env).unwrap(), 0);
        assert!(!target.exists());
    }

    #[test]
    fn install_args_parse_with_clap() {
        use clap::Parser;
        #[derive(Parser)]
        struct Probe {
            #[command(subcommand)]
            command: McpCommand,
        }
        let probe = Probe::try_parse_from([
            "mcp",
            "install",
            "--client",
            "codex",
            "--manifest",
            "m.json",
            "--write",
        ])
        .unwrap();
        let McpCommand::Install(args) = probe.command;
        assert_eq!(args.client, McpClientArg::Codex);
        assert_eq!(args.name, "archway-data");
        assert!(args.write && !args.dry_run);
        assert!(
            Probe::try_parse_from([
                "mcp",
                "install",
                "--client",
                "claude",
                "--manifest",
                "m",
                "--write",
                "--dry-run"
            ])
            .is_err()
        );
    }
}
