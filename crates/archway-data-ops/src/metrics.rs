//! Loopback HTTP observability server: `/healthz`, `/readyz` and Prometheus `/metrics`.
//!
//! Binds to `127.0.0.1` by default and refuses a non-loopback address unless the caller
//! explicitly opts in. Every response carries connector names and counters only — never
//! environment values, URLs, error text or customer rows.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use archway_data_ledger::{ConnectorState, ConnectorTelemetry, SyncLedger, TelemetryMetrics};
use archway_data_manifest::StoreManifest;
use archway_data_worker::WarmWorkerPool;
use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::Utc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::error::OpsError;
use crate::healthcheck::{
    EXIT_HEALTHY, HealthOptions, healthcheck_manifest, lag_seconds, read_ledger,
};

/// Default observability port.
pub const DEFAULT_METRICS_PORT: u16 = 9108;

/// Default bind address (loopback), usable with [`default_metrics_addr`] / `MetricsServer::bind`.
pub const DEFAULT_METRICS_ADDR: &str = "127.0.0.1:9108";

/// [`DEFAULT_METRICS_ADDR`] as a [`SocketAddr`].
pub fn default_metrics_addr() -> SocketAddr {
    SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, DEFAULT_METRICS_PORT))
}

/// Shared server state.
#[derive(Debug, Clone)]
pub struct MetricsState {
    manifest: Arc<StoreManifest>,
    health: HealthOptions,
    ready: Arc<AtomicBool>,
    pool: Option<Arc<WarmWorkerPool>>,
}

impl MetricsState {
    /// State for one validated tenant manifest; not ready until [`MetricsState::mark_ready`].
    pub fn new(manifest: StoreManifest, health: HealthOptions) -> Self {
        MetricsState {
            manifest: Arc::new(manifest),
            health,
            ready: Arc::new(AtomicBool::new(false)),
            pool: None,
        }
    }

    /// Use the daemon's process counters, including jobs without a ledger observation.
    pub fn with_worker_pool(mut self, pool: Option<Arc<WarmWorkerPool>>) -> Self {
        self.pool = pool;
        self
    }

    /// Mark startup preflight complete (`/readyz` answers `200`).
    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::SeqCst);
    }

    /// Whether startup preflight completed.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }
}

fn label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn family(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn sample(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        format!("{}", value as i64)
    } else {
        format!("{value}")
    }
}

/// Render the Prometheus text exposition for `manifest` from a read-only ledger snapshot.
pub fn render_metrics(manifest: &StoreManifest) -> String {
    render_with_pool(manifest, None)
}

fn render_with_pool(manifest: &StoreManifest, pool: Option<&WarmWorkerPool>) -> String {
    let now = Utc::now();
    let (snapshot, by_mode, telemetry) =
        match read_ledger(&manifest.state_root).ok().and_then(|snap| {
            let ledger =
                SyncLedger::open_with(&manifest.state_root, Duration::from_secs(5), true).ok()?;
            let counts = ledger.count_runs_by_mode().ok()?;
            Some((snap, counts, ledger.telemetry_metrics().ok()))
        }) {
            Some((snap, counts, telemetry)) => (Some(snap), counts, telemetry),
            None => (None, BTreeMap::new(), None),
        };
    let state = |name: &str| -> Option<&ConnectorState> {
        snapshot.as_ref().and_then(|s| s.states.get(name))
    };
    let mut out = String::new();

    family(
        &mut out,
        "archway_data_ledger_readable",
        "gauge",
        "1 when the sync ledger could be read.",
    );
    let _ = writeln!(
        out,
        "archway_data_ledger_readable {}",
        u8::from(snapshot.is_some())
    );

    family(
        &mut out,
        "archway_data_connector_enabled",
        "gauge",
        "1 when the connector is enabled in the manifest.",
    );
    for c in &manifest.connectors {
        let _ = writeln!(
            out,
            "archway_data_connector_enabled{{connector=\"{}\"}} {}",
            label(&c.name),
            u8::from(c.enabled)
        );
    }

    family(
        &mut out,
        "archway_data_connector_consecutive_failures",
        "gauge",
        "Consecutive failed syncs recorded for the connector.",
    );
    for c in &manifest.connectors {
        let n = state(&c.name).map_or(0, |s| s.consecutive_failures);
        let _ = writeln!(
            out,
            "archway_data_connector_consecutive_failures{{connector=\"{}\"}} {n}",
            label(&c.name)
        );
    }

    family(
        &mut out,
        "archway_data_connector_lag_seconds",
        "gauge",
        "Seconds since the connector's last verified successful sync.",
    );
    for c in &manifest.connectors {
        let lag = lag_seconds(
            state(&c.name).and_then(ConnectorState::last_successful_sync),
            now,
        );
        if let Some(lag) = lag.filter(|l| l.is_finite()) {
            let _ = writeln!(
                out,
                "archway_data_connector_lag_seconds{{connector=\"{}\"}} {}",
                label(&c.name),
                sample((lag * 10.0).round() / 10.0)
            );
        }
    }

    family(
        &mut out,
        "archway_data_connector_rows_loaded",
        "gauge",
        "Rows loaded by the connector's last sync.",
    );
    for c in &manifest.connectors {
        if let Some(rows) = state(&c.name).and_then(|s| s.last_rows_loaded) {
            let _ = writeln!(
                out,
                "archway_data_connector_rows_loaded{{connector=\"{}\"}} {rows}",
                label(&c.name)
            );
        }
    }

    family(
        &mut out,
        "archway_data_connector_worker_wall_ms",
        "gauge",
        "Worker wall time of the connector's last sync in milliseconds.",
    );
    for c in &manifest.connectors {
        if let Some(ms) = state(&c.name).and_then(|s| s.last_worker_wall_ms) {
            let _ = writeln!(
                out,
                "archway_data_connector_worker_wall_ms{{connector=\"{}\"}} {ms}",
                label(&c.name)
            );
        }
    }

    family(
        &mut out,
        "archway_data_runs_total",
        "counter",
        "Orchestrator runs recorded in the ledger, by mode.",
    );
    for (mode, n) in &by_mode {
        let _ = writeln!(
            out,
            "archway_data_runs_total{{mode=\"{}\"}} {n}",
            label(mode)
        );
    }

    family(
        &mut out,
        "archway_data_parity_status",
        "gauge",
        "Latest reconciliation parity status per connector (1 for the current status).",
    );
    for c in &manifest.connectors {
        if let Some(status) = state(&c.name)
            .and_then(|s| s.last_parity_status.as_deref())
            .filter(|s| !s.is_empty())
        {
            let _ = writeln!(
                out,
                "archway_data_parity_status{{connector=\"{}\",status=\"{}\"}} 1",
                label(&c.name),
                label(status)
            );
        }
    }
    if let Some(pool) = pool {
        let mut telemetry = telemetry.unwrap_or_default();
        let stats = pool.stats();
        telemetry.workers_reused = stats.workers_reused;
        telemetry.cold_spawns = stats.cold_spawns;
        render_telemetry(&mut out, manifest, &telemetry);
    } else if let Some(telemetry) = telemetry {
        render_telemetry(&mut out, manifest, &telemetry);
    }
    out
}

fn render_telemetry(out: &mut String, manifest: &StoreManifest, metrics: &TelemetryMetrics) {
    let merchant = label(&manifest.merchant_id);
    let mut gauge = |name: &str, help: &str, value: fn(&ConnectorTelemetry) -> u64| {
        family(out, name, "gauge", help);
        for connector in &manifest.connectors {
            if let Some(last) = metrics.latest.get(&connector.name) {
                let _ = writeln!(
                    out,
                    "{name}{{merchant_id=\"{merchant}\",connector=\"{}\"}} {}",
                    label(&connector.name),
                    value(last)
                );
            }
        }
    };
    gauge(
        "archway_connector_rows_loaded_last",
        "Net row growth in the last observed sync.",
        |t| t.rows_loaded,
    );
    gauge(
        "archway_connector_total_rows",
        "User table rows after the last observed sync.",
        |t| t.total_rows,
    );
    gauge(
        "archway_connector_db_bytes",
        "Database file size after the last observed sync.",
        |t| t.db_file_bytes,
    );

    for (name, help, count) in [
        (
            "archway_worker_reused_total",
            "Observed jobs served by an existing worker.",
            metrics.workers_reused,
        ),
        (
            "archway_worker_cold_spawn_total",
            "Observed jobs requiring a new worker.",
            metrics.cold_spawns,
        ),
    ] {
        family(out, name, "counter", help);
        let _ = writeln!(out, "{name}{{merchant_id=\"{merchant}\"}} {count}");
    }
    let name = "archway_schema_drift_events_total";
    family(out, name, "counter", "Schema changes by policy outcome.");
    for connector in &manifest.connectors {
        let counts = metrics
            .drift
            .get(&connector.name)
            .copied()
            .unwrap_or_default();
        for (severity, count) in [
            ("evolved", counts.evolved),
            ("warned", counts.warned),
            ("frozen", counts.frozen),
        ] {
            let _ = writeln!(
                out,
                "{name}{{merchant_id=\"{merchant}\",connector=\"{}\",severity=\"{severity}\"}} {count}",
                label(&connector.name)
            );
        }
    }
}

fn json_response(code: StatusCode, body: String) -> Response {
    (code, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

async fn healthz(State(state): State<MetricsState>) -> Response {
    let manifest = Arc::clone(&state.manifest);
    let opts = state.health.clone();
    match tokio::task::spawn_blocking(move || healthcheck_manifest(&manifest, &opts)).await {
        Ok((code, report)) => {
            let status = if code == EXIT_HEALTHY { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
            json_response(status, report.to_json_line())
        }
        Err(_) => json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            r#"{"reasons":["internal error"],"schema":"archway.sync-health/1","status":"unhealthy"}"#.into(),
        ),
    }
}

async fn readyz(State(state): State<MetricsState>) -> Response {
    if state.is_ready() {
        json_response(StatusCode::OK, r#"{"status":"ready"}"#.into())
    } else {
        json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            r#"{"status":"starting"}"#.into(),
        )
    }
}

async fn metrics(State(state): State<MetricsState>) -> Response {
    match tokio::task::spawn_blocking(move || {
        render_with_pool(&state.manifest, state.pool.as_deref())
    })
    .await
    {
        Ok(body) => (
            StatusCode::OK,
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            body,
        )
            .into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

/// The observability router.
pub fn router(state: MetricsState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .with_state(state)
}

/// A running observability server.
#[derive(Debug)]
pub struct MetricsServer {
    addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl MetricsServer {
    /// Bind `addr` (port `0` picks a free port) and serve in the background.
    ///
    /// Refuses a non-loopback address unless `allow_non_loopback` is set.
    pub async fn bind(
        addr: SocketAddr,
        allow_non_loopback: bool,
        state: MetricsState,
    ) -> Result<Self, OpsError> {
        if !addr.ip().is_loopback() && !allow_non_loopback {
            return Err(OpsError::InvalidArgument(format!(
                "metrics server must bind a loopback address (got {}); opt in explicitly to expose it",
                addr.ip()
            )));
        }
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| OpsError::io(format!("cannot bind metrics server on {addr}"), e))?;
        let addr = listener
            .local_addr()
            .map_err(|e| OpsError::io("cannot read bound address", e))?;
        let (tx, rx) = oneshot::channel::<()>();
        let app = router(state);
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });
        Ok(MetricsServer {
            addr,
            shutdown: Some(tx),
            task,
        })
    }

    /// Bound address.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stop accepting connections and wait for the server task.
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = (&mut self.task).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_metrics_addr_is_loopback_on_the_default_port() {
        let addr = default_metrics_addr();
        assert!(addr.ip().is_loopback());
        assert_eq!(addr.port(), 9108);
        assert_eq!(addr.port(), DEFAULT_METRICS_PORT);
        assert_eq!(DEFAULT_METRICS_ADDR.parse::<SocketAddr>().unwrap(), addr);
    }
}
