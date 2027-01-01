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
        D::BigInt(v) => json!(v),
        D::UTinyInt(v) => json!(v),
        D::USmallInt(v) => json!(v),
        D::UInt(v) => json!(v),
        D::UBigInt(v) => json!(v),
        D::HugeInt(v) => i64::try_from(v).map_or_else(|_| json!(v.to_string()), |n| json!(n)),
        D::UHugeInt(v) => u64::try_from(v).map_or_else(|_| json!(v.to_string()), |n| json!(n)),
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

#[derive(Default)]
struct StudioDay {
    orders: i64,
    net_units: i64,
    refund_units: i64,
    ad_cents: i64,
}

/// Outcome of the fixed KPI queries against one connector.
fn kpi_source(
    manifest: &StoreManifest,
    dataset: &str,
    queries: &[&str],
) -> (&'static str, Vec<Vec<Vec<duckdb::types::Value>>>) {
    let Some(connector) = manifest
        .enabled_connectors()
        .find(|c| c.dataset_name == dataset)
    else {
        return ("not_configured", Vec::new());
    };
    let db = match open_studio_db(manifest, connector) {
        Ok(db) => db,
        Err(e) => return (e.status(), Vec::new()),
    };
    let mut results = Vec::new();
    for sql in queries {
        match studio_rows(&db, sql, 100_000) {
            Ok((_, rows)) => results.push(rows),
            Err(_) => return ("error", Vec::new()),
        }
    }
    ("ok", results)
}

impl archway_data_ui::StudioBackend for DuckDbStudioBackend {
    fn kpis(&self, manifest: &StoreManifest) -> Result<Value, String> {
        let sales = format!(
            "SELECT orders, CAST(gross_sales * 10000 AS BIGINT), CAST(total_refunded * 10000 AS BIGINT),
                    CAST(net_sales * 10000 AS BIGINT)
             FROM ({}) AS sales",
            archway_data_rest::shopify_demo_sales_sql()
        );
        const SHOPIFY_DAILY: &str = "SELECT left(CAST(created_at AS VARCHAR), 10) AS day, count(*),
                CAST(coalesce(sum(CAST(current_subtotal_price AS DECIMAL(18,4))), 0) * 10000 AS BIGINT),
                CAST(coalesce(sum(CAST(subtotal_price AS DECIMAL(18,4))
                    - CAST(current_subtotal_price AS DECIMAL(18,4))), 0) * 10000 AS BIGINT)
             FROM src_shopify.orders
             WHERE currency = 'USD' AND created_at IS NOT NULL
             GROUP BY 1 ORDER BY 1";
        const META_TOTALS: &str = "SELECT (SELECT CAST(sum(spend) * 100 AS BIGINT) FROM src_meta_ads.insights),
                CAST(sum(CAST(json_extract_string(a.value, 'value') AS DECIMAL(18,2))) * 100 AS BIGINT)
             FROM src_meta_ads.insights i CROSS JOIN json_each(i.action_values) AS a
             WHERE json_extract_string(a.value, 'action_type') = 'purchase'";
        const META_DAILY: &str =
            "SELECT left(CAST(date AS VARCHAR), 10), CAST(sum(spend) * 100 AS BIGINT)
             FROM src_meta_ads.insights WHERE date IS NOT NULL GROUP BY 1 ORDER BY 1";
        const GOOGLE_TOTALS: &str = "SELECT CAST(sum(cost_micros) / 10000 AS BIGINT),
                CAST(sum(CAST(conversions_value AS DECIMAL(18,2))) * 100 AS BIGINT)
             FROM src_google_ads.campaign_stats";
        const GOOGLE_DAILY: &str =
            "SELECT left(CAST(date AS VARCHAR), 10), CAST(sum(cost_micros) / 10000 AS BIGINT)
             FROM src_google_ads.campaign_stats WHERE date IS NOT NULL GROUP BY 1 ORDER BY 1";

        let (shop_status, shop) = kpi_source(manifest, "src_shopify", &[&sales, SHOPIFY_DAILY]);
        let (meta_status, meta) = kpi_source(manifest, "src_meta_ads", &[META_TOTALS, META_DAILY]);
        let (google_status, google) =
            kpi_source(manifest, "src_google_ads", &[GOOGLE_TOTALS, GOOGLE_DAILY]);

        let first = |results: &[Vec<Vec<duckdb::types::Value>>], col: usize| {
            results
                .first()
                .and_then(|rows| rows.first())
                .and_then(|row| row.get(col))
                .and_then(duck_int)
        };
        let mut days: std::collections::BTreeMap<String, StudioDay> = Default::default();
        if let Some(rows) = shop.get(1) {
            for row in rows {
                if let (Some(day), Some(orders)) = (
                    row.first().and_then(duck_text),
                    row.get(1).and_then(duck_int),
                ) {
                    let entry = days.entry(day).or_default();
                    entry.orders += orders;
                    entry.net_units += row.get(2).and_then(duck_int).unwrap_or(0);
                    entry.refund_units += row.get(3).and_then(duck_int).unwrap_or(0);
                }
            }
        }
        for source in [&meta, &google] {
            for row in source.get(1).into_iter().flatten() {
                if let Some(day) = row.first().and_then(duck_text) {
                    days.entry(day).or_default().ad_cents +=
                        row.get(1).and_then(duck_int).unwrap_or(0);
                }
            }
        }
        let skip = days.len().saturating_sub(30);
        let shop_money = |units: i64| units as f64 / 10_000.0;
        let dollars = |cents: i64| cents as f64 / 100.0;
        let daily: Vec<Value> = days
            .into_iter()
            .skip(skip)
            .map(|(date, d)| {
                json!({
                    "date": date, "orders": d.orders, "net_sales": shop_money(d.net_units),
                    "refunds": shop_money(d.refund_units), "ad_spend": dollars(d.ad_cents)
                })
            })
            .collect();

        let net = first(&shop, 3);
        let meta_spend = first(&meta, 0);
        let google_spend = first(&google, 0);
        let meta_rev = first(&meta, 1);
        let google_rev = first(&google, 1);
        let spend = (meta_spend.is_some() || google_spend.is_some())
            .then(|| meta_spend.unwrap_or(0) + google_spend.unwrap_or(0));
        let revenue = (meta_rev.is_some() || google_rev.is_some())
            .then(|| meta_rev.unwrap_or(0) + google_rev.unwrap_or(0));
        let ratio = |num: Option<f64>, den: Option<i64>| match (num, den) {
            (Some(n), Some(d)) if d > 0 => json!(crate::round_to(n / dollars(d), 2)),
            _ => Value::Null,
        };
        let channel = |name: &str, spend: Option<i64>, rev: Option<i64>, status: &str| {
            json!({
                "channel": name, "status": status,
                "spend": spend.map(dollars), "attributed_revenue": rev.map(dollars),
                "roas": ratio(rev.map(dollars), spend)
            })
        };
        let any_ok = [shop_status, meta_status, google_status].contains(&"ok");
        let mut body = json!({
            "currency": "USD",
            "totals": {
                "orders": first(&shop, 0),
                "gross_sales": first(&shop, 1).map(shop_money),
                "refunds": first(&shop, 2).map(shop_money),
                "net_sales": net.map(shop_money),
                "ad_spend": spend.map(dollars),
                "meta_ads_spend": meta_spend.map(dollars),
                "google_ads_spend": google_spend.map(dollars),
                "attributed_revenue": revenue.map(dollars),
                "blended_roas": ratio(revenue.map(dollars), spend),
                "mer": ratio(net.map(shop_money), spend),
            },
            "channels": [
                channel("meta_ads", meta_spend, meta_rev, meta_status),
                channel("google_ads", google_spend, google_rev, google_status),
            ],
            "daily": daily,
            "sources": {"shopify": shop_status, "meta_ads": meta_status, "google_ads": google_status},
        });
        if !any_ok {
            body["status"] = json!("empty");
            body["reason"] = json!("No synced Shopify, Meta Ads or Google Ads database yet");
        }
        Ok(body)
    }

    fn schema(&self, manifest: &StoreManifest) -> Result<Value, String> {
        const OBJECTS: &str =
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
        const COLUMNS: &str = "SELECT schema_name, table_name, column_name, data_type
             FROM duckdb_columns()
             WHERE NOT internal AND database_name = current_database()
               AND schema_name NOT IN ('information_schema', 'pg_catalog')
             ORDER BY schema_name, table_name, column_index";
        let mut connectors = Vec::new();
        for connector in manifest.enabled_connectors() {
            let db = match open_studio_db(manifest, connector) {
                Ok(db) => db,
                Err(e) => {
                    connectors.push(json!({
                        "connector": connector.name, "status": e.status(),
                        "reason": e.message(), "objects": []
                    }));
                    continue;
                }
            };
            let (objects, columns) = match (
                studio_rows(&db, OBJECTS, MAX_SCHEMA_OBJECTS + 1),
                studio_rows(&db, COLUMNS, MAX_SCHEMA_OBJECTS * 64),
            ) {
                (Ok((_, objects)), Ok((_, columns))) => (objects, columns),
                _ => {
                    connectors.push(json!({
                        "connector": connector.name, "status": "error",
                        "reason": "cannot read the DuckDB catalog", "objects": []
                    }));
                    continue;
                }
            };
            let mut by_object: HashMap<(String, String), Vec<Value>> = HashMap::new();
            for row in &columns {
                if let [schema, table, name, kind] = row.as_slice() {
                    let list = by_object
                        .entry((
                            duck_text(schema).unwrap_or_default(),
                            duck_text(table).unwrap_or_default(),
                        ))
                        .or_default();
                    if list.len() < MAX_SCHEMA_COLUMNS {
                        list.push(json!({"name": duck_text(name), "type": duck_text(kind)}));
                    }
                }
            }
            let truncated = objects.len() > MAX_SCHEMA_OBJECTS;
            let objects: Vec<Value> = objects
                .iter()
                .take(MAX_SCHEMA_OBJECTS)
                .filter_map(|row| {
                    let [schema, name, kind, rows] = row.as_slice() else {
                        return None;
                    };
                    let (schema, name) = (duck_text(schema)?, duck_text(name)?);
                    let columns = by_object
                        .remove(&(schema.clone(), name.clone()))
                        .unwrap_or_default();
                    Some(json!({
                        "schema": schema, "name": name, "kind": duck_text(kind),
                        "row_count": duck_int(rows), "row_count_exact": false,
                        "compat_view": name_is_compat(&schema),
                        "columns": columns
                    }))
                })
                .collect();
            connectors.push(json!({
                "connector": connector.name, "status": "ok", "truncated": truncated,
                "objects": objects
            }));
        }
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
