//! Operational surface of `archway-data`: everything an operator or container runtime
//! touches without running a sync.
//!
//! * [`healthcheck`] — drop-in native replacement for Python `deploy/healthcheck.py`
//!   (`archway.sync-health/1`, read-only ledger, exact SP1 freshness semantics).
//! * [`probes`] — `connect` pre-flight: offline credential checks plus SSRF-hardened,
//!   redirect-refusing, bounded read-only live probes for every packaged provider.
//! * [`alerts`] — atomic `0600` secret-scrubbed run receipts and the stateful incident
//!   webhook alerter (`alert-state.json`), parity with Python `archway_sync.receipts`.
//! * [`metrics`] — loopback-only `/healthz`, `/readyz` and Prometheus `/metrics` server.
//! * [`scaffold`] — `new-source` starter kit for a `dlt_source` connector.
#![forbid(unsafe_code)]

pub mod alerts;
pub mod doctor;
pub mod error;
pub mod fleet;
pub mod healthcheck;
mod http;
pub mod metrics;
mod native;
mod postgres_probe;
pub mod probes;
mod pyjson;
pub mod scaffold;
pub mod telemetry;

pub use alerts::{AlertManager, AlertOutcome, ReceiptPaths, write_sync_receipt};
pub use doctor::{DoctorCheck, DoctorReport, DoctorSummary, run_doctor};
pub use error::OpsError;
pub use fleet::{FleetHealthReport, TenantHealthSummary, aggregate_fleet_health};
pub use healthcheck::{
    EXIT_HEALTHY, EXIT_MISCONFIGURED, EXIT_UNHEALTHY, HealthOptions, HealthReport, healthcheck,
    healthcheck_from_env, healthcheck_manifest,
};
pub use metrics::{
    DEFAULT_METRICS_ADDR, DEFAULT_METRICS_PORT, MetricsServer, MetricsState, default_metrics_addr,
    render_metrics, router,
};
pub use native::{NativeSpec, rest_options, source_and_manifest_secrets, sync_pg_cdc_to_path};
pub use probes::{ConnectOptions, ConnectReport, collect_secret_values, connect_check};
pub use scaffold::{ScaffoldReport, scaffold_new_source, scaffold_new_source_with};
pub use telemetry::{DuckDbTableSnapshot, SnapshotError, SyncTelemetryDelta, compute_sync_delta};
