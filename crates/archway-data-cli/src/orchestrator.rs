//! Port of SP1 `archway_sync.orchestrator.SyncOrchestrator`: due/forced syncs, resumable
//! chunked backfills, run finalisation (store views, receipts, ledger run rows, alerts)
//! and the read-only status report.
//!
//! Connector work runs on plain OS threads (Python's `ThreadPoolExecutor`), so
//! `OperationLock` re-entrancy and blocking SQLite/DuckDB calls behave exactly as in SP1.
//! Worker and lease calls enter the Tokio runtime via `Handle::block_on`.

use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use archway_data_core::pyfmt::py_isoformat_utc;
use archway_data_core::{
    ConnectorLock, CoreError, OperationLock, WorkerResult, compute_jitter_seconds,
    lock_sidecar_path, next_cron_utc, scrub_protocol_json, scrub_str,
};
use archway_data_engine::refresh_store_views;
use archway_data_ledger::{
    BackfillCoverage, MetadataUpdate, RunRecord, SchemaDriftOutcome, SyncLedger, SyncResult,
    detect_first_run, plan_backfill_chunks,
};
use archway_data_manifest::{
    ConnectorKind, ConnectorSpec, InvocationParams, SchemaDriftPolicy, StoreManifest,
    build_runtime_config, connector_db_path, connector_dlt_state_root, ensure_destination_enabled,
};
use archway_data_ops::{
    AlertManager, DuckDbTableSnapshot, SyncTelemetryDelta, compute_sync_delta, write_sync_receipt,
};
use archway_data_worker::{JobOp, WorkerExecutionOutcome, WorkerExecutor, WorkerJobRequest};
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{Value, json};
use tokio::runtime::Handle;

use crate::leases::{DaemonLeases, LeaseWatch};
use crate::transform::run_native_transform;
use crate::util::{
    CliError, collect_secrets, head_chars, new_run_id, round_to, scrub_tail, sort_keys,
};

const SUCCESS_STATUSES: &[&str] = &["native_loaded", "native_no_new_load", "phase_returned"];
const SUCCESS_DIAGS: &[&str] = &[
    "ok",
    "native_loaded",
    "native_no_new_load",
    "native_phase_returned",
];
const CONNECTOR_LOCK_TIMEOUT: Duration = Duration::from_secs(30);
/// Wait for readers (publish snapshots) holding the raw DuckDB's own lock sidecar.
const DB_WRITE_LOCK_TIMEOUT: Duration = Duration::from_secs(120);

/// Python `_is_load_success`.
fn is_load_success(rc: i32, payload: Option<&WorkerResult>, provider: &str) -> bool {
    let Some(p) = payload else { return false };
    if rc != 0 {
        return false;
    }
    let diag_ok = p
        .diagnostic_code
        .as_deref()
        .is_none_or(|d| SUCCESS_DIAGS.contains(&d));
    if SUCCESS_STATUSES.contains(&p.status.as_str()) && diag_ok {
        return true;
    }
    provider == "klaviyo"
        && p.status == "partial"
        && p.diagnostic_code.as_deref() == Some("repull_deferred")
}

/// Python `compute_next_due_utc`: interval or cron schedule plus deterministic jitter, or a
/// bounded exponential backoff after failures.
pub fn compute_next_due_utc(
    connector: &ConnectorSpec,
    now: DateTime<Utc>,
    store_timezone: &str,
    consecutive_failures: i64,
) -> Result<DateTime<Utc>, CliError> {
    let sched = &connector.schedule;
    if consecutive_failures > 0 {
        let backoff: i64 = (60
            * 2i64.pow(u32::try_from((consecutive_failures - 1).min(6)).unwrap_or(6)))
        .min(3600);
        let jitter_cap = i64::from(sched.jitter_seconds)
            .max(15)
            .min((backoff / 4).max(15));
        let bucket = now.timestamp().div_euclid(60) + consecutive_failures;
        let jitter = compute_jitter_seconds(
            &format!("{}:backoff", connector.name),
            bucket,
            jitter_cap as u32,
        );
        return Ok(now + chrono::Duration::seconds(backoff + i64::from(jitter)));
    }
    let (base, bucket) = if let Some(interval) = sched.interval_seconds {
        let base = now + chrono::Duration::seconds(i64::from(interval));
        (
            base,
            base.timestamp().div_euclid(i64::from(interval.max(60))),
        )
    } else {
        let cron = sched
            .cron
            .as_deref()
            .ok_or_else(|| CliError::failure("connector has no schedule"))?;
        let base = next_cron_utc(cron, store_timezone, now)
            .map_err(|e| CliError::failure(e.to_string()))?;
        (base, base.timestamp().div_euclid(60))
    };
    let jitter = compute_jitter_seconds(&connector.name, bucket, sched.jitter_seconds);
    Ok(base + chrono::Duration::seconds(i64::from(jitter)))
}

/// One connector's sync outcome. `Incomplete` means the load stopped at a page, record
/// or parent cap: the raw data is partial, so nothing downstream ran and the ledger keeps
/// the last complete sync as the freshness watermark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncOutcome {
    Ok,
    Incomplete,
    Failed,
}

impl SyncOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Incomplete => "incomplete",
            Self::Failed => "failed",
        }
    }
}

/// Which engines serve worker jobs.
pub struct Workers<'a> {
    pub executor: &'a WorkerExecutor,
    pub handle: Handle,
}

/// One worker invocation, normalised (Python `_invoke_once` return).
struct Invocation {
    ok: bool,
    worker: Option<WorkerResult>,
    detail: String,
    rc: i32,
    engine: Option<Value>,
}

/// Evaluate schema changes before downstream work. Write the net growth only
/// after the ledger has stored the final status and the worker's own row count.
struct Observation {
    delta: Option<SyncTelemetryDelta>,
    drift: Result<SchemaDriftOutcome, &'static str>,
}

impl Observation {
    fn failure(&self, policy: SchemaDriftPolicy) -> Option<&'static str> {
        match &self.drift {
            Ok(SchemaDriftOutcome::FrozenViolation { .. }) => Some("schema_drift_frozen"),
            Err(reason) if policy == SchemaDriftPolicy::Freeze => Some(reason),
            _ => None,
        }
    }

    fn summary(&self) -> Value {
        let (status, diff) = match &self.drift {
            Ok(SchemaDriftOutcome::Clean) => return json!({"status":"clean"}),
            Ok(SchemaDriftOutcome::Evolved { diff }) => ("evolved", diff),
            Ok(SchemaDriftOutcome::Warned { diff }) => ("warned", diff),
            Ok(SchemaDriftOutcome::FrozenViolation { diff }) => ("frozen_violation", diff),
            Err(reason) => return json!({"status":"unavailable","reason":reason}),
        };
        json!({
            "status": status,
            "added_columns": diff.added_columns.len(),
            "removed_columns": diff.removed_columns.len(),
            "type_changed_columns": diff.type_changed_columns.len(),
        })
    }
}

pub struct Orchestrator<'a> {
    manifest: &'a StoreManifest,
    env: &'a HashMap<String, String>,
    secrets: Vec<String>,
    pub ledger: SyncLedger,
    workers: Option<Workers<'a>>,
    cfg_dir: PathBuf,
    locks_dir: PathBuf,
    leases: Option<DaemonLeases>,
    /// Skip compiled-DAG rebuilds whose inputs are provably unchanged (`--no-skip-unchanged`
    /// turns this off).
    dag_skip_unchanged: bool,
    /// Accept truncated native loads as complete previews (`sync --allow-truncated`).
    allow_truncated: bool,
}

fn ledger_err(e: impl std::fmt::Display) -> CliError {
    CliError::failure(format!("ledger error: {e}"))
}

fn iso(dt: &DateTime<Utc>) -> String {
    py_isoformat_utc(dt)
}

fn i64_of(v: Option<u64>) -> Option<i64> {
    v.and_then(|n| i64::try_from(n).ok())
}

impl<'a> Orchestrator<'a> {
    /// A read-only orchestrator (status, plan): never creates or writes any file.
    pub fn read_only(
        manifest: &'a StoreManifest,
        env: &'a HashMap<String, String>,
    ) -> Result<Self, CliError> {
        let ledger = SyncLedger::open_read_only(&manifest.state_root).map_err(ledger_err)?;
        Ok(Self::build(manifest, env, ledger, None))
    }

    /// A writable orchestrator that runs worker jobs through `workers`.
    pub fn writable(
        manifest: &'a StoreManifest,
        env: &'a HashMap<String, String>,
        workers: Workers<'a>,
    ) -> Result<Self, CliError> {
        let ledger = SyncLedger::open(&manifest.state_root).map_err(ledger_err)?;
        Ok(Self::build(manifest, env, ledger, Some(workers)))
    }

    fn build(
        manifest: &'a StoreManifest,
        env: &'a HashMap<String, String>,
        ledger: SyncLedger,
        workers: Option<Workers<'a>>,
    ) -> Self {
        Orchestrator {
            manifest,
            env,
            secrets: collect_secrets(manifest, env),
            ledger,
            workers,
            cfg_dir: manifest.work_root.join("runtime-configs"),
            locks_dir: manifest.state_root.join("locks"),
            leases: None,
            dag_skip_unchanged: true,
            allow_truncated: false,
        }
    }

    /// Treat a truncated native load as a successful preview. The daemon never sets this.
    #[must_use]
    pub fn with_allow_truncated(mut self, allow: bool) -> Self {
        self.allow_truncated = allow;
        self
    }

    /// Whether compiled-DAG transforms may skip a rebuild of provably unchanged inputs.
    #[must_use]
    pub fn with_dag_skip_unchanged(mut self, skip: bool) -> Self {
        self.dag_skip_unchanged = skip;
        self
    }

    pub fn secrets(&self) -> &[String] {
        &self.secrets
    }

    fn scrub(&self, s: &str) -> String {
        scrub_str(s, &self.secrets)
    }

    /// Scrub an archway-data protocol document (transform / store-view report) without
    /// rewriting its keys or fixed `status` / `engine` / `mode` values.
    fn scrub_value(&self, mut v: Value) -> Value {
        scrub_protocol_json(&mut v, &self.secrets);
        v
    }

    /// Python `_select_connectors`: enabled connectors, optionally restricted by name.
    pub fn select(&self, names: &[String]) -> Result<Vec<&'a ConnectorSpec>, CliError> {
        select_connectors(self.manifest, names)
    }

    pub fn with_leases(mut self, leases: Option<DaemonLeases>) -> Self {
        self.leases = leases;
        self
    }

    fn run_connector(
        &self,
        connector: &ConnectorSpec,
        lock_timeout: Duration,
        job: impl FnOnce(&LeaseWatch) -> Result<Value, CliError>,
    ) -> Result<Value, CliError> {
        let run_locked = |watch: &LeaseWatch| {
            // Sync holds its live marker while backfill finishes the current chunk.
            let deadline = Instant::now() + lock_timeout;
            let _lock = loop {
                match ConnectorLock::acquire(&self.manifest.state_root, &connector.name) {
                    Ok(lock) => break lock,
                    Err(CoreError::LockTimeout(_)) if Instant::now() < deadline => {
                        watch.check()?;
                        std::thread::sleep(
                            (deadline - Instant::now()).min(Duration::from_millis(100)),
                        );
                    }
                    Err(err) => return Err(crate::cli_error(err)),
                }
            };
            job(watch)
        };
        let Some(leases) = &self.leases else {
            return run_locked(&LeaseWatch::default());
        };
        match leases.run(&self.manifest.merchant_id, &connector.name, run_locked)? {
            Some(row) => Ok(row),
            None => {
                eprintln!(
                    "{}",
                    crate::util::json_line(&json!({
                        "event": "lease_contended", "connector": self.scrub(&connector.name),
                    }))
                );
                Ok(
                    json!({"name": connector.name, "provider": connector.provider,
                    "status": "skipped", "reason": "lease_contended"}),
                )
            }
        }
    }

    fn ensure_locks_dir(&self) -> Result<(), CliError> {
        archway_data_core::refuse_symlink_components(&self.locks_dir).map_err(crate::cli_error)?;
        std::fs::create_dir_all(&self.locks_dir)
            .map_err(|e| CliError::failure(format!("cannot create locks dir: {e}")))?;
        let _ = std::fs::set_permissions(&self.locks_dir, std::fs::Permissions::from_mode(0o700));
        Ok(())
    }

    fn live_target(&self, name: &str) -> PathBuf {
        self.locks_dir.join(format!("{name}.live"))
    }

    /// Hold a shared lock on the connector's live marker so a concurrent backfill yields.
    fn live_marker(&self, name: &str) -> Result<File, CliError> {
        self.ensure_locks_dir()?;
        let sidecar = lock_sidecar_path(&self.live_target(name));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&sidecar)
            .map_err(|e| CliError::failure(format!("cannot open live marker: {e}")))?;
        fs2::FileExt::lock_shared(&file)
            .map_err(|e| CliError::failure(format!("cannot lock live marker: {e}")))?;
        Ok(file)
    }

    /// Python `_sync_waiting`: true when a sync holds (or queued behind) the live marker.
    fn sync_waiting(&self, name: &str, mut pause: f64) -> bool {
        loop {
            match OperationLock::acquire_exclusive(&self.live_target(name), Duration::ZERO) {
                Ok(guard) => {
                    drop(guard);
                    if pause <= 0.0 {
                        return false;
                    }
                }
                Err(CoreError::LockTimeout(_)) => return true,
                Err(_) => return true,
            }
            let step = pause.min(0.5);
            std::thread::sleep(Duration::from_secs_f64(step));
            pause -= step;
        }
    }

    fn write_runtime_config(
        &self,
        connector: &ConnectorSpec,
        cfg: &Value,
    ) -> Result<tempfile::TempPath, CliError> {
        std::fs::create_dir_all(&self.cfg_dir)
            .map_err(|e| CliError::failure(format!("cannot create config dir: {e}")))?;
        let _ = std::fs::set_permissions(&self.cfg_dir, std::fs::Permissions::from_mode(0o700));
        let mut file = tempfile::Builder::new()
            .prefix(&format!("{}-", connector.name))
            .suffix(".json")
            .permissions(std::fs::Permissions::from_mode(0o600))
            .tempfile_in(&self.cfg_dir)
            .map_err(|e| CliError::failure(format!("cannot create runtime config: {e}")))?;
        let body = serde_json::to_string(&sort_keys(cfg.clone()))
            .map_err(|e| CliError::failure(e.to_string()))?;
        file.write_all(body.as_bytes())
            .map_err(|e| CliError::failure(format!("cannot write runtime config: {e}")))?;
        file.flush().map_err(|e| CliError::failure(e.to_string()))?;
        Ok(file.into_temp_path())
    }

    fn scoped_env(&self, connector: &ConnectorSpec) -> std::collections::BTreeMap<String, String> {
        connector
            .required_env
            .iter()
            .filter_map(|k| self.env.get(k).map(|v| (k.clone(), v.clone())))
            .collect()
    }

    /// Build and run one worker job (the shared core of `_invoke_once` and `bench-worker`).
    pub fn execute_job(
        &self,
        connector: &ConnectorSpec,
        params: &InvocationParams,
        initialized: bool,
    ) -> Result<WorkerExecutionOutcome, String> {
        let workers = self
            .workers
            .as_ref()
            .ok_or_else(|| "worker execution needs a writable orchestrator".to_string())?;
        let db_path = connector_db_path(self.manifest, connector).map_err(|e| e.to_string())?;
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("cannot create raw directory: {e}"))?;
        }
        // For external `dlt_source` connectors (which do not use `archway_data_runtime`),
        // hold the DB path's own exclusive lock in the parent so `PinnedSource` (shared lock
        // on the same sidecar) never copies a DB+WAL pair mid-write. Always taken after the
        // per-connector lock.
        //
        // Packaged `archway_package` workers run in a child process and acquire
        // `archway_data_runtime.locks.OperationLock` on `<db_path>.archway-data-runtime.lock`
        // themselves; holding the same exclusive flock in the parent would self-deadlock them.
        let _db_lock = if connector.kind == ConnectorKind::DltSource {
            Some(
                OperationLock::acquire_exclusive(&db_path, DB_WRITE_LOCK_TIMEOUT)
                    .map_err(|e| format!("cannot lock raw DuckDB for writing: {e}"))?,
            )
        } else {
            None
        };
        let dlt_state = connector_dlt_state_root(self.manifest, connector);
        let first_run = detect_first_run(&db_path, Some(&dlt_state), initialized);
        let cfg =
            build_runtime_config(self.manifest, connector, first_run).map_err(|e| e.to_string())?;
        let cfg_path = self
            .write_runtime_config(connector, &cfg)
            .map_err(|e| e.message)?;
        let req = WorkerJobRequest::for_connector(
            self.manifest,
            connector,
            params,
            self.scoped_env(connector),
            &cfg_path,
            JobOp::Run,
        )
        .map_err(|e| e.to_string())?;
        let outcome = workers
            .handle
            .block_on(workers.executor.execute(req))
            .map_err(|e| e.to_string());
        drop(cfg_path);
        outcome
    }

    fn invoke_once(
        &self,
        connector: &ConnectorSpec,
        params: &InvocationParams,
        initialized: bool,
    ) -> Invocation {
        match self.execute_job(connector, params, initialized) {
            Err(e) => Invocation {
                ok: false,
                worker: None,
                detail: scrub_tail(&format!("worker_error: {e}"), &self.secrets, 500),
                rc: 1,
                engine: None,
            },
            Ok(out) => {
                let rc = out.returncode.unwrap_or(1);
                // Classify from the validated typed result before any redaction, then scrub
                // only its variable fields with the run-wide secret set.
                let ok =
                    out.success && is_load_success(rc, out.result.as_ref(), &connector.provider);
                let worker = out.result.clone().map(|mut r| {
                    r.scrub_variable_fields(&self.secrets);
                    r
                });
                let mut detail = String::new();
                if !ok {
                    let mut raw = out.error.clone().unwrap_or_default();
                    if !out.stderr_tail.trim().is_empty() {
                        if !raw.is_empty() {
                            raw.push_str(": ");
                        }
                        raw.push_str(out.stderr_tail.trim());
                    }
                    detail = scrub_tail(&raw, &self.secrets, 500);
                    if detail.is_empty()
                        && let Some(w) = &worker
                    {
                        detail = self.scrub(w.diagnostic_code.as_deref().unwrap_or_default());
                    }
                }
                let engine = json!({
                    "engine_used": out.engine_used_str(),
                    "worker_pid": out.worker_pid,
                    "worker_reused": out.worker_reused,
                    "cold_spawn": out.cold_spawn,
                    "wall_ms": out.wall_ms,
                    "fallback_reason": out.fallback_reason,
                });
                Invocation {
                    ok,
                    worker,
                    detail,
                    rc,
                    engine: Some(engine),
                }
            }
        }
    }

    /// Python `_run_transform_if_configured`, with the native compiled-DAG engine.
    fn run_transform(&self, connector: &ConnectorSpec) -> Option<Result<Value, String>> {
        connector.transform.as_ref()?;
        Some(
            run_native_transform(
                self.manifest,
                connector,
                &self.ledger,
                self.dag_skip_unchanged,
            )
            .map(|v| self.scrub_value(v)),
        )
    }

    /// Apply a transform outcome: `Ok(None)` when fine, `Err(error)` when it failed.
    fn transform_failure(&self, tx: &Option<Result<Value, String>>) -> Option<String> {
        match tx {
            None => None,
            Some(Err(e)) => {
                let scrubbed = head_chars(&self.scrub(e.trim()), 300);
                Some(if scrubbed.is_empty() {
                    "transform_error".into()
                } else {
                    format!("transform_error: {scrubbed}")
                })
            }
            Some(Ok(v)) => match v.get("status").and_then(Value::as_str) {
                None | Some("ok" | "skipped") => None,
                Some(_) => Some(head_chars(
                    &self.scrub(
                        v.get("error")
                            .and_then(Value::as_str)
                            .unwrap_or("transform_failed"),
                    ),
                    300,
                )),
            },
        }
    }

    fn snapshot(&self, connector: &ConnectorSpec) -> Result<Option<DuckDbTableSnapshot>, ()> {
        let path = connector_db_path(self.manifest, connector).map_err(|_| ())?;
        if !path.try_exists().map_err(|_| ())? {
            return Ok(None);
        }
        let _guard =
            OperationLock::acquire_shared_readonly(&path, DB_WRITE_LOCK_TIMEOUT).map_err(|_| ())?;
        DuckDbTableSnapshot::capture_for_source(path, connector.kind, &connector.dataset_name)
            .map(Some)
            .map_err(|_| ())
    }

    fn observe(
        &self,
        connector: &ConnectorSpec,
        before: Result<Option<DuckDbTableSnapshot>, ()>,
    ) -> Observation {
        let Ok(Some(after)) = self.snapshot(connector) else {
            return Observation {
                delta: None,
                drift: Err("schema_snapshot_unavailable"),
            };
        };
        let drift = self
            .ledger
            .record_and_evaluate_schema_drift(
                &connector.name,
                connector.schema_drift_policy,
                &after.schema_columns,
                Utc::now(),
            )
            .map_err(|_| "schema_evaluation_failed");
        let delta = before
            .ok()
            .map(|snapshot| compute_sync_delta(snapshot.as_ref(), &after));
        Observation { delta, drift }
    }

    fn record_observation(
        &self,
        connector: &ConnectorSpec,
        run_id: &str,
        observation: Observation,
        row: &mut Value,
    ) {
        row["schema_drift"] = observation.summary();
        let Some(delta) = observation.delta else {
            row["telemetry_warning"] = json!("snapshot_unavailable");
            return;
        };
        let worker = &row["worker"];
        let reused = worker["worker_reused"]
            .as_bool()
            .filter(|_| worker["engine_used"] == "warm_pool");
        if self
            .ledger
            .record_telemetry(
                &connector.name,
                run_id,
                delta.rows_delta,
                delta.total_rows,
                delta.bytes_delta,
                delta.db_file_bytes,
                reused,
                Utc::now(),
            )
            .is_err()
        {
            row["telemetry_warning"] = json!("telemetry_write_failed");
        }
    }

    /// Python `_sync_one_connector`.
    fn sync_one(
        &self,
        connector: &ConnectorSpec,
        now: DateTime<Utc>,
        run_id: &str,
        lease: &LeaseWatch,
    ) -> Result<Value, CliError> {
        let started = Utc::now();
        let t0 = Instant::now();
        let state = self
            .ledger
            .get_connector_state(&connector.name)
            .map_err(ledger_err)?;
        let mut initialized = state.as_ref().is_some_and(|s| s.initialized);
        let mut load_ids: Vec<String> = Vec::new();
        let mut ref_synced: Option<DateTime<Utc>> = None;
        let mut history_cursor = state
            .as_ref()
            .and_then(|s| s.last_history_cursor_date.clone());
        let mut ok = true;
        let mut last_error = String::new();
        let mut last_rc = 0;
        let mut phases_run: Vec<String> = Vec::new();
        let mut worker: Option<WorkerResult> = None;
        let mut engine: Option<Value> = None;
        let mut diagnostic: Option<String> = None;
        let mut incomplete = false;

        if let Err(e) = ensure_destination_enabled(&connector.destination) {
            ok = false;
            last_error = e.diagnostic_code().to_string();
            diagnostic = Some(last_error.clone());
            last_rc = 1;
        }

        let before = self.snapshot(connector);
        lease.check()?;
        let mut native_load = None;
        if ok && connector.kind.is_native() {
            phases_run.push("incremental".into());
            let workers = self
                .workers
                .as_ref()
                .ok_or_else(|| CliError::failure("sync needs a writable orchestrator"))?;
            match crate::native::sync(
                self.manifest,
                connector,
                self.env,
                &workers.handle,
                DB_WRITE_LOCK_TIMEOUT,
            ) {
                Ok(load) => {
                    engine = Some(json!({
                        "engine_used": connector.kind.as_str(),
                        "wall_ms": load.wall_ms,
                        "rows_loaded": load.rows,
                    }));
                    // Partial data must never reach the schema baseline, transforms or
                    // replace-mode publish targets.
                    if load.truncated && !self.allow_truncated {
                        ok = false;
                        incomplete = true;
                        last_rc = 1;
                        last_error = "sync_truncated".into();
                        diagnostic = Some(last_error.clone());
                    }
                    native_load = Some(load);
                }
                Err(e) => {
                    ok = false;
                    last_rc = 1;
                    last_error = self.scrub(&e);
                }
            }
        }
        let mut phases = if connector.kind.is_native() {
            Vec::new()
        } else {
            vec!["incremental"]
        };
        if connector.kind == ConnectorKind::ArchwayPackage && connector.provider == "klaviyo" {
            phases = vec!["reference", "fast"];
            if let Some(prev) = state
                .as_ref()
                .and_then(|s| s.last_reference_sync_utc.as_deref())
                && let Some(prev) = archway_data_ledger::parse_iso_utc(prev)
            {
                let interval = connector
                    .incremental
                    .get("reference_interval_seconds")
                    .and_then(Value::as_i64)
                    .unwrap_or(86_400);
                if (now - prev).num_milliseconds() < interval * 1000 {
                    phases = vec!["fast"];
                }
            }
        }
        for phase in phases {
            lease.check()?;
            if !ok {
                break;
            }
            let mut params = InvocationParams::incremental(Some(now));
            params.phase = (phase != "incremental").then(|| phase.to_string());
            params.history_cursor_date = history_cursor.clone();
            let inv = self.invoke_once(connector, &params, initialized);
            phases_run.push(phase.to_string());
            ok = inv.ok;
            last_rc = inv.rc;
            worker = inv.worker;
            engine = inv.engine;
            if !ok || worker.is_none() {
                ok = false;
                last_error = if inv.detail.is_empty() {
                    if phase == "incremental" {
                        "sync_failed".into()
                    } else {
                        format!("{phase}_failed")
                    }
                } else {
                    inv.detail
                };
                break;
            }
            if let Some(w) = &worker {
                load_ids.extend(w.native_load_ids.iter().cloned());
            }
            initialized = true;
            if phase == "reference" {
                ref_synced = Some(Utc::now());
            }
            if connector.provider == "meta_ads" {
                history_cursor = Some(now.date_naive().format("%Y-%m-%d").to_string());
            }
        }

        lease.check()?;
        let observation = ok.then(|| self.observe(connector, before));
        if let Some(reason) = observation
            .as_ref()
            .and_then(|o| o.failure(connector.schema_drift_policy))
        {
            ok = false;
            last_error = reason.into();
            diagnostic = Some(last_error.clone());
        }
        let mut transform: Option<Result<Value, String>> = None;
        if ok {
            transform = self.run_transform(connector);
            if let Some(err) = self.transform_failure(&transform) {
                ok = false;
                last_error = err;
            }
        }
        let transform_value = match &transform {
            None => Value::Null,
            Some(Ok(v)) => v.clone(),
            Some(Err(_)) => json!({"status": "failed", "error": last_error}),
        };
        let tx_ok = ok && transform_value.get("status").and_then(Value::as_str) == Some("ok");

        lease.check()?;
        let mut published = None;
        if ok && !connector.publish_targets.is_empty() {
            if connector.transform.is_none() || tx_ok {
                let report =
                    crate::publish::auto_publish(self.manifest, connector, self.env, run_id);
                if !report.all_required_ok {
                    ok = false;
                    last_error = "required_publish_failed".into();
                    diagnostic = Some(last_error.clone());
                }
                published = Some(self.scrub_value(json!(report)));
            } else if connector.publish_targets.iter().any(|t| t.required) {
                ok = false;
                last_error = "required_publish_transform_skipped".into();
                diagnostic = Some(last_error.clone());
            }
        }

        lease.check()?;
        let finished = Utc::now();
        let prev_fail = state.as_ref().map_or(0, |s| s.consecutive_failures);
        let eff_fail = if ok { 0 } else { prev_fail + 1 };
        let next_due =
            compute_next_due_utc(connector, finished, &self.manifest.store_timezone, eff_fail)?;
        let outcome = match (ok, incomplete) {
            (true, _) => SyncOutcome::Ok,
            (false, true) => SyncOutcome::Incomplete,
            (false, false) => SyncOutcome::Failed,
        };
        let mut result = SyncResult::new(outcome.as_str(), started, finished, next_due);
        result.metadata = MetadataUpdate {
            last_reference_sync_utc: ref_synced,
            last_history_cursor_date: if ok { history_cursor.clone() } else { None },
            last_transform_completed_utc: tx_ok.then_some(finished),
            last_transform_ms: transform_value
                .get("elapsed_ms")
                .and_then(Value::as_f64)
                .map(|ms| ms as i64),
            last_manifest_cache_key: transform_value
                .get("cache_key")
                .and_then(Value::as_str)
                .map(str::to_string),
            connector_kind: Some(connector.kind.as_str().to_string()),
            destination_kind: Some(connector.destination.kind().to_string()),
            worker_wall_ms: i64_of(
                native_load
                    .as_ref()
                    .map(|l| l.wall_ms)
                    .or_else(|| worker.as_ref().map(|w| w.wall_ms)),
            ),
            rows_loaded: i64_of(
                native_load
                    .as_ref()
                    .map(|l| l.rows)
                    .or_else(|| worker.as_ref().and_then(|w| w.rows_loaded)),
            ),
            ..MetadataUpdate::default()
        };
        lease.check()?;
        self.ledger
            .record_sync_result(&connector.name, &result)
            .map_err(ledger_err)?;
        let mut row = json!({
            "name": connector.name,
            "provider": connector.provider,
            "status": outcome.as_str(),
            "phases_run": phases_run,
            "load_ids": load_ids,
            "returncode": last_rc,
            "error": if ok { Value::Null } else { json!(last_error) },
            "elapsed_seconds": round_to(t0.elapsed().as_secs_f64(), 4),
            "next_due_utc": iso(&next_due),
            "transform": transform_value,
            "worker": engine,
        });
        if let Some(load) = native_load {
            row["rows_loaded"] = json!(load.rows);
            if connector.kind == ConnectorKind::SqlSource {
                row["rows_extracted"] = json!(load.rows);
            }
            if load.truncated {
                row["warnings"] = json!(["truncated"]);
            }
        }
        if let Some(report) = published {
            row["auto_publish"] = report;
        }
        if let Some(obs) = observation {
            self.record_observation(connector, run_id, obs, &mut row);
        }
        if let Some(d) = diagnostic {
            row["diagnostic_code"] = json!(d);
        }
        Ok(row)
    }

    fn backfill_skip(connector: &ConnectorSpec, status: &str, key: &str, reason: &str) -> Value {
        let mut v =
            json!({"name": connector.name, "provider": connector.provider, "status": status});
        v[key] = json!(reason);
        v
    }

    /// Python `_backfill_one_connector`. `default_limit` caps chunks when neither the CLI
    /// nor the manifest sets one (the daemon uses it to keep ticks bounded).
    fn backfill_one(
        &self,
        connector: &ConnectorSpec,
        max_chunks: Option<u32>,
        default_limit: Option<u32>,
        now: DateTime<Utc>,
        run_id: &str,
        lease: &LeaseWatch,
    ) -> Result<Value, CliError> {
        let t0 = Instant::now();
        let bf = &connector.backfill;
        let Some(start_date) = bf.start_date.filter(|_| bf.enabled) else {
            return Ok(Self::backfill_skip(
                connector,
                "skipped",
                "reason",
                "backfill_disabled",
            ));
        };
        if let Err(e) = ensure_destination_enabled(&connector.destination) {
            let meta = MetadataUpdate {
                connector_kind: Some(connector.kind.as_str().into()),
                destination_kind: Some(connector.destination.kind().into()),
                ..MetadataUpdate::default()
            };
            self.ledger
                .update_connector_metadata(&connector.name, &meta)
                .map_err(ledger_err)?;
            let mut v = Self::backfill_skip(connector, "failed", "error", e.diagnostic_code());
            v["diagnostic_code"] = json!(e.diagnostic_code());
            return Ok(v);
        }
        // Refuse a spec that cannot be backfilled by window before touching the ledger,
        // the raw database or the credentials.
        if connector.kind == ConnectorKind::RestSource
            && let Err(e) = crate::native::validate_backfill_spec(connector)
        {
            let err = scrub_tail(&format!("backfill_spec_invalid: {e}"), &self.secrets, 300);
            return Ok(Self::backfill_skip(connector, "failed", "error", &err));
        }
        let end_d = self
            .ledger
            .get_or_set_backfill_anchor(&connector.name, now.date_naive(), bf.end_date)
            .map_err(ledger_err)?;
        if start_date > end_d {
            return Ok(Self::backfill_skip(
                connector,
                "failed",
                "error",
                "backfill_start_after_end",
            ));
        }
        let limit = max_chunks.or(bf.max_chunks_per_tick).or(default_limit);
        let before = self.snapshot(connector);
        let mut completed = 0u32;
        let mut deferred = 0u32;
        let mut failed = 0u32;
        let mut last_error: Option<String> = None;
        let state = self
            .ledger
            .get_connector_state(&connector.name)
            .map_err(ledger_err)?;
        let mut initialized = state.as_ref().is_some_and(|s| s.initialized);
        let mut history_cursor = state
            .as_ref()
            .and_then(|s| s.last_history_cursor_date.clone());
        let mut worker: Option<WorkerResult> = None;
        let mut engine: Option<Value> = None;
        let mut yielded = false;
        let mut attempted = 0u32;
        let mut split = 0u32;
        let mut native_totals: Option<(u64, u64)> = None;
        let parse_date = |s: &str| {
            NaiveDate::parse_from_str(s, "%Y-%m-%d")
                .map_err(|_| CliError::failure(format!("invalid chunk date {s:?}")))
        };

        // Only the packaged Python adapter has Klaviyo's three-phase backfill. A native
        // `rest_source` named klaviyo backfills by date window like any other REST source.
        if connector.kind == ConnectorKind::ArchwayPackage && connector.provider == "klaviyo" {
            for phase in ["reference", "profiles", "events"] {
                self.ledger
                    .seed_backfill_chunks(&connector.name, &[(start_date, end_d)], phase)
                    .map_err(ledger_err)?;
            }
            'phases: for phase in ["reference", "profiles", "events"] {
                if limit.is_some_and(|l| attempted >= l) {
                    break;
                }
                lease.check()?;
                if self.sync_waiting(&connector.name, 0.0) {
                    yielded = true;
                    break;
                }
                let claimed = self
                    .ledger
                    .claim_next_chunks(&connector.name, Some(1), phase, true)
                    .map_err(ledger_err)?;
                for chunk in claimed {
                    if attempted > 0
                        && bf.chunk_pause_seconds > 0.0
                        && self.sync_waiting(&connector.name, bf.chunk_pause_seconds)
                    {
                        self.ledger
                            .release_yielded_chunk(chunk.id)
                            .map_err(ledger_err)?;
                        yielded = true;
                        break 'phases;
                    }
                    lease.check()?;
                    attempted += 1;
                    let mut params = InvocationParams::backfill(
                        parse_date(&chunk.chunk_start)?,
                        parse_date(&chunk.chunk_end)?,
                        Some(now),
                    );
                    params.phase = Some(phase.to_string());
                    let inv = self.invoke_once(connector, &params, initialized);
                    lease.check()?;
                    engine = inv.engine.clone();
                    if inv.ok
                        && let Some(w) = inv.worker
                    {
                        initialized = true;
                        if phase == "events"
                            && w.status == "partial"
                            && w.diagnostic_code.as_deref() == Some("repull_deferred")
                        {
                            self.ledger
                                .mark_chunk_pending(
                                    chunk.id,
                                    &w.native_load_ids,
                                    Some("repull_deferred"),
                                )
                                .map_err(ledger_err)?;
                            deferred += 1;
                        } else {
                            lease.check()?;
                            self.ledger
                                .mark_chunk_completed(chunk.id, &w.native_load_ids)
                                .map_err(ledger_err)?;
                            completed += 1;
                        }
                        let meta = MetadataUpdate {
                            last_reference_sync_utc: (phase == "reference").then(Utc::now),
                            initialized: Some(true),
                            ..MetadataUpdate::default()
                        };
                        self.ledger
                            .update_connector_metadata(&connector.name, &meta)
                            .map_err(ledger_err)?;
                        worker = Some(w);
                    } else {
                        let err = if inv.detail.is_empty() {
                            format!("klaviyo_{phase}_failed")
                        } else {
                            inv.detail
                        };
                        self.ledger
                            .mark_chunk_failed(chunk.id, &err)
                            .map_err(ledger_err)?;
                        failed += 1;
                        last_error = Some(err);
                        worker = inv.worker;
                        break;
                    }
                }
                if failed > 0 || yielded {
                    break;
                }
            }
        } else if connector.kind == ConnectorKind::RestSource {
            let planned =
                plan_backfill_chunks(start_date, end_d, i64::from(bf.chunk_days), bf.order)
                    .map_err(ledger_err)?;
            self.ledger
                .seed_backfill_chunks(&connector.name, &planned, "primary")
                .map_err(ledger_err)?;
            let workers = self
                .workers
                .as_ref()
                .ok_or_else(|| CliError::failure("backfill needs a writable orchestrator"))?;
            let mut reclaimed = false;
            while limit.is_none_or(|l| attempted < l) {
                lease.check()?;
                if self.sync_waiting(&connector.name, 0.0) {
                    yielded = true;
                    break;
                }
                let claimed = self
                    .ledger
                    .claim_next_chunks(&connector.name, Some(1), "primary", !reclaimed)
                    .map_err(ledger_err)?;
                reclaimed = true;
                let Some(chunk) = claimed.into_iter().next() else {
                    break;
                };
                if attempted > 0
                    && bf.chunk_pause_seconds > 0.0
                    && self.sync_waiting(&connector.name, bf.chunk_pause_seconds)
                {
                    self.ledger
                        .release_yielded_chunk(chunk.id)
                        .map_err(ledger_err)?;
                    yielded = true;
                    break;
                }
                lease.check()?;
                attempted += 1;
                let (start, end) = (
                    parse_date(&chunk.chunk_start)?,
                    parse_date(&chunk.chunk_end)?,
                );
                let loaded = crate::native::backfill_chunk(
                    self.manifest,
                    connector,
                    self.env,
                    &workers.handle,
                    DB_WRITE_LOCK_TIMEOUT,
                    start,
                    end,
                );
                lease.check()?;
                let load = match loaded {
                    Ok(load) => load,
                    Err(e) => {
                        let err =
                            scrub_tail(&format!("backfill_chunk_failed: {e}"), &self.secrets, 300);
                        self.ledger
                            .mark_chunk_failed(chunk.id, &err)
                            .map_err(ledger_err)?;
                        failed += 1;
                        last_error = Some(err);
                        break;
                    }
                };
                engine = Some(json!({
                    "engine_used": connector.kind.as_str(),
                    "wall_ms": load.wall_ms,
                    "rows_loaded": load.rows,
                }));
                let (rows, wall) = native_totals.unwrap_or_default();
                native_totals = Some((rows + load.rows, wall + load.wall_ms));
                if !load.truncated {
                    self.ledger
                        .mark_chunk_completed::<&str>(chunk.id, &[])
                        .map_err(ledger_err)?;
                    completed += 1;
                    let meta = MetadataUpdate {
                        initialized: Some(true),
                        ..MetadataUpdate::default()
                    };
                    self.ledger
                        .update_connector_metadata(&connector.name, &meta)
                        .map_err(ledger_err)?;
                } else if start < end {
                    // Bisect the window; the halves are retried next, each with a fresh budget.
                    let mid = start + chrono::Duration::days((end - start).num_days() / 2);
                    let next = mid
                        .succ_opt()
                        .ok_or_else(|| CliError::failure("invalid chunk date"))?;
                    self.ledger
                        .split_backfill_chunk(chunk.id, (start, mid), (next, end))
                        .map_err(ledger_err)?;
                    split += 1;
                } else {
                    // One day is the narrowest window: raise the stream's caps to finish it.
                    self.ledger
                        .mark_chunk_failed(chunk.id, "chunk_truncated")
                        .map_err(ledger_err)?;
                    failed += 1;
                    last_error = Some("chunk_truncated".into());
                    break;
                }
            }
            // The live cursor moves only once completed chunks cover every day of the
            // planned range, with no gap a held cursor could jump over.
            let coverage = self
                .ledger
                .backfill_coverage(&connector.name, "primary", start_date, end_d)
                .map_err(ledger_err)?;
            if let (0, BackfillCoverage::Gap { from, to }) = (failed, coverage) {
                failed += 1;
                last_error = Some(format!(
                    "backfill_coverage_gap: no completed chunk covers {from}..{to}, so the held \
                     cursor is not promoted; widen backfill start_date/end_date to include \
                     these days"
                ));
            }
            if let (0, BackfillCoverage::Complete { end, .. }) = (failed, coverage) {
                lease.check()?;
                if let Err(e) = crate::native::promote_backfill_cursors(
                    self.manifest,
                    connector,
                    DB_WRITE_LOCK_TIMEOUT,
                    end,
                ) {
                    failed += 1;
                    last_error = Some(if crate::native::is_coverage_gap(&e) {
                        e
                    } else {
                        scrub_tail(
                            &format!("backfill_cursor_promotion_failed: {e}"),
                            &self.secrets,
                            300,
                        )
                    });
                }
            }
        } else {
            let planned =
                plan_backfill_chunks(start_date, end_d, i64::from(bf.chunk_days), bf.order)
                    .map_err(ledger_err)?;
            self.ledger
                .seed_backfill_chunks(&connector.name, &planned, "primary")
                .map_err(ledger_err)?;
            let mut reclaimed = false;
            while limit.is_none_or(|l| attempted < l) {
                lease.check()?;
                if self.sync_waiting(&connector.name, 0.0) {
                    yielded = true;
                    break;
                }
                let claimed = self
                    .ledger
                    .claim_next_chunks(&connector.name, Some(1), "primary", !reclaimed)
                    .map_err(ledger_err)?;
                reclaimed = true;
                let Some(chunk) = claimed.into_iter().next() else {
                    break;
                };
                if attempted > 0
                    && bf.chunk_pause_seconds > 0.0
                    && self.sync_waiting(&connector.name, bf.chunk_pause_seconds)
                {
                    self.ledger
                        .release_yielded_chunk(chunk.id)
                        .map_err(ledger_err)?;
                    yielded = true;
                    break;
                }
                lease.check()?;
                attempted += 1;
                let is_first = chunk.order_index == 0 && history_cursor.is_none();
                let mut params = InvocationParams::backfill(
                    parse_date(&chunk.chunk_start)?,
                    parse_date(&chunk.chunk_end)?,
                    Some(now),
                );
                params.history_cursor_date = if is_first {
                    None
                } else {
                    history_cursor.clone()
                };
                params.is_first_chunk = is_first;
                let inv = self.invoke_once(connector, &params, initialized);
                lease.check()?;
                engine = inv.engine.clone();
                if inv.ok
                    && let Some(w) = inv.worker
                {
                    initialized = true;
                    lease.check()?;
                    self.ledger
                        .mark_chunk_completed(chunk.id, &w.native_load_ids)
                        .map_err(ledger_err)?;
                    completed += 1;
                    let mut meta = MetadataUpdate {
                        initialized: Some(true),
                        ..MetadataUpdate::default()
                    };
                    if connector.provider == "meta_ads" && history_cursor.is_none() {
                        history_cursor = Some(now.date_naive().format("%Y-%m-%d").to_string());
                        meta.last_history_cursor_date = history_cursor.clone();
                    }
                    self.ledger
                        .update_connector_metadata(&connector.name, &meta)
                        .map_err(ledger_err)?;
                    worker = Some(w);
                } else {
                    let err = if inv.detail.is_empty() {
                        "backfill_chunk_failed".to_string()
                    } else {
                        inv.detail
                    };
                    self.ledger
                        .mark_chunk_failed(chunk.id, &err)
                        .map_err(ledger_err)?;
                    failed += 1;
                    last_error = Some(err);
                    worker = inv.worker;
                    break;
                }
            }
        }

        lease.check()?;
        if attempted > 0 {
            let meta = MetadataUpdate {
                connector_kind: Some(connector.kind.as_str().into()),
                destination_kind: Some(connector.destination.kind().into()),
                worker_wall_ms: i64_of(
                    native_totals
                        .map(|(_, wall)| wall)
                        .or_else(|| worker.as_ref().map(|w| w.wall_ms)),
                ),
                rows_loaded: i64_of(
                    native_totals
                        .map(|(rows, _)| rows)
                        .or_else(|| worker.as_ref().and_then(|w| w.rows_loaded)),
                ),
                ..MetadataUpdate::default()
            };
            self.ledger
                .update_connector_metadata(&connector.name, &meta)
                .map_err(ledger_err)?;
        }
        let mut transform_value = Value::Null;
        let observation = (completed > 0 || deferred > 0).then(|| self.observe(connector, before));
        if let Some(reason) = observation
            .as_ref()
            .and_then(|o| o.failure(connector.schema_drift_policy))
        {
            failed += 1;
            last_error = Some(reason.to_owned());
        }
        if !yielded && failed == 0 && observation.is_some() {
            let tx = self.run_transform(connector);
            if let Some(err) = self.transform_failure(&tx) {
                failed += 1;
                transform_value = json!({"status": "failed", "error": err});
                last_error = Some(err);
            } else if let Some(Ok(v)) = tx {
                if v.get("status").and_then(Value::as_str) == Some("ok") {
                    let meta = MetadataUpdate {
                        last_transform_completed_utc: Some(Utc::now()),
                        last_transform_ms: v
                            .get("elapsed_ms")
                            .and_then(Value::as_f64)
                            .map(|ms| ms as i64),
                        last_manifest_cache_key: v
                            .get("cache_key")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        ..MetadataUpdate::default()
                    };
                    self.ledger
                        .update_connector_metadata(&connector.name, &meta)
                        .map_err(ledger_err)?;
                }
                transform_value = v;
            }
        }
        let progress = self
            .ledger
            .backfill_progress(&connector.name, None)
            .map_err(ledger_err)?;
        if progress.total > 0 && progress.completed == progress.total && bf.end_date.is_none() {
            self.ledger
                .clear_backfill_anchor(&connector.name)
                .map_err(ledger_err)?;
        }
        let mut row = json!({
            "name": connector.name,
            "provider": connector.provider,
            "status": if failed == 0 { "ok" } else { "failed" },
            "chunks_completed_this_run": completed,
            "yielded_to_sync": yielded,
            "chunks_deferred_this_run": deferred,
            "chunks_failed_this_run": failed,
            "chunks_split_this_run": split,
            "progress": progress,
            "error": last_error,
            "elapsed_seconds": round_to(t0.elapsed().as_secs_f64(), 4),
            "transform": transform_value,
            "worker": engine,
        });
        if let Some(obs) = observation {
            self.record_observation(connector, run_id, obs, &mut row);
        }
        Ok(row)
    }

    /// Run `job` for each connector on at most `max_parallel_connectors` threads
    /// (Python `ThreadPoolExecutor` + `_collect_futures`).
    fn fan_out<F>(&self, connectors: &[&'a ConnectorSpec], job: F) -> Vec<Value>
    where
        F: Fn(&ConnectorSpec) -> Result<Value, CliError> + Sync,
    {
        let workers = (self.manifest.max_parallel_connectors.max(1) as usize).min(connectors.len());
        let queue: Mutex<VecDeque<&ConnectorSpec>> =
            Mutex::new(connectors.iter().copied().collect());
        let out: Mutex<Vec<Value>> = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| {
                    loop {
                        let next = queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner).pop_front();
                        let Some(conn) = next else { break };
                        let row = match job(conn) {
                            Ok(v) => v,
                            Err(e) => {
                                let scrubbed = head_chars(&self.scrub(e.message.trim()), 300);
                                json!({
                                    "name": conn.name,
                                    "provider": conn.provider,
                                    "status": "failed",
                                    "error": if scrubbed.is_empty() { "worker_error".to_string() } else { format!("worker_error: {scrubbed}") },
                                    "elapsed_seconds": 0.0,
                                })
                            }
                        };
                        out.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(row);
                    }
                });
            }
        });
        out.into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Python `run_sync`.
    pub fn run_sync(
        &self,
        names: &[String],
        force: bool,
        write_empty_receipts: bool,
    ) -> Result<Value, CliError> {
        let started = Utc::now();
        let run_id = new_run_id("sync", &started);
        let t0 = Instant::now();
        let selected = self.select(names)?;
        let mut due = Vec::new();
        let mut results = Vec::new();
        for c in &selected {
            if force || self.ledger.is_due(&c.name, started).map_err(ledger_err)? {
                due.push(*c);
            } else {
                results.push(json!({"name": c.name, "provider": c.provider, "status": "skipped", "reason": "not_due"}));
            }
        }
        if !due.is_empty() {
            // Signal every due connector up front, including those queued behind the pool limit.
            let markers: HashMap<String, File> = due
                .iter()
                .map(|c| Ok((c.name.clone(), self.live_marker(&c.name)?)))
                .collect::<Result<_, CliError>>()?;
            let markers = Mutex::new(markers);
            results.extend(self.fan_out(&due, |c| {
                let row = self.run_connector(c, CONNECTOR_LOCK_TIMEOUT, |lease| {
                    if !force && !self.ledger.is_due(&c.name, started).map_err(ledger_err)? {
                        return Ok(json!({"name": c.name, "provider": c.provider, "status": "skipped", "reason": "not_due"}));
                    }
                    self.sync_one(c, started, &run_id, lease)
                });
                markers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&c.name);
                row
            }));
        }
        self.finalize("sync", run_id, started, t0, results, write_empty_receipts)
    }

    /// Python `run_backfill`.
    pub fn run_backfill(
        &self,
        names: &[String],
        max_chunks: Option<u32>,
        default_limit: Option<u32>,
        persist_if_empty: bool,
    ) -> Result<Value, CliError> {
        let started = Utc::now();
        let run_id = new_run_id("backfill", &started);
        let t0 = Instant::now();
        let selected = self.select(names)?;
        let results = self.fan_out(&selected, |c| {
            self.run_connector(c, Duration::ZERO, |lease| {
                self.backfill_one(c, max_chunks, default_limit, started, &run_id, lease)
            })
        });
        self.finalize("backfill", run_id, started, t0, results, persist_if_empty)
    }

    /// Python `_finalize_run`: store views, receipt, `sync_runs` row and alert dispatch.
    fn finalize(
        &self,
        mode: &str,
        run_id: String,
        started: DateTime<Utc>,
        t0: Instant,
        mut results: Vec<Value>,
        persist_if_empty: bool,
    ) -> Result<Value, CliError> {
        let name_of = |v: &Value| {
            v.get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        results.sort_by_key(name_of);
        let status_of = |v: &Value| {
            v.get("status")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let transformed = results.iter().any(|r| {
            status_of(r) == "ok"
                && r.get("transform")
                    .and_then(|t| t.get("status"))
                    .and_then(Value::as_str)
                    == Some("ok")
        });
        let post_transform = (self.manifest.store_views.enabled && transformed).then(|| {
            match refresh_store_views(self.manifest, &self.ledger) {
                Ok(report) => self.scrub_value(serde_json::to_value(&report).unwrap_or(Value::Null)),
                Err(e) => json!({"status": "failed", "error": head_chars(&self.scrub(&e.to_string()), 300)}),
            }
        });
        let finished = Utc::now();
        let wall = round_to(t0.elapsed().as_secs_f64(), 4);
        let ok_cnt = results.iter().filter(|r| status_of(r) == "ok").count();
        let fail_cnt = results.iter().filter(|r| status_of(r) == "failed").count();
        let incomplete_cnt = results
            .iter()
            .filter(|r| status_of(r) == "incomplete")
            .count();
        let skip_cnt = results.iter().filter(|r| status_of(r) == "skipped").count();
        let executed: Vec<String> = results
            .iter()
            .filter(|r| matches!(status_of(r).as_str(), "ok" | "failed" | "incomplete"))
            .map(name_of)
            .collect();
        let mut summary = json!({
            "run_id": run_id,
            "merchant_id": self.manifest.merchant_id,
            "mode": mode,
            "engine": "archway-data",
            "started_at_utc": iso(&started),
            "finished_at_utc": iso(&finished),
            "total_wall_seconds": wall,
            "connectors_ok": ok_cnt,
            "connectors_failed": fail_cnt,
            "connectors_incomplete": incomplete_cnt,
            "connectors_skipped": skip_cnt,
            "status": if fail_cnt > 0 {
                SyncOutcome::Failed
            } else if incomplete_cnt > 0 {
                SyncOutcome::Incomplete
            } else {
                SyncOutcome::Ok
            }.as_str(),
            "connectors": results,
        });
        if let Some(pt) = post_transform {
            if matches!(
                pt.get("status").and_then(Value::as_str),
                Some("failed" | "error")
            ) {
                summary["status"] = json!("failed");
            }
            summary["post_transform"] = pt;
        }
        if !persist_if_empty && ok_cnt == 0 && fail_cnt == 0 && incomplete_cnt == 0 {
            summary["receipt"] = Value::Null;
            return Ok(summary);
        }
        let receipt = write_sync_receipt(&self.manifest.receipt_dir, &summary, &self.secrets)
            .map_err(|e| {
                CliError::failure(format!(
                    "ReceiptError: {}",
                    head_chars(&self.scrub(&e.to_string()), 400)
                ))
            })?;
        let record = RunRecord {
            run_id: run_id.clone(),
            mode: mode.to_string(),
            started_at_utc: started,
            finished_at_utc: finished,
            connectors_ok: ok_cnt as i64,
            // The run ledger has no incomplete column: an incomplete connector did not succeed.
            connectors_failed: (fail_cnt + incomplete_cnt) as i64,
            total_wall_seconds: wall,
            receipt_path: Some(receipt.json_path.to_string_lossy().into_owned()),
            receipt_connector_names: executed,
            receipt_sha256: Some(receipt.json_sha256.clone()),
        };
        summary["receipt"] = serde_json::to_value(&receipt).unwrap_or(Value::Null);
        self.ledger.record_run(&record).map_err(ledger_err)?;
        let failed = summary["status"] == "failed" || summary["status"] == "incomplete";
        if failed || self.manifest.alert_webhook_url_env.is_some() {
            summary["alert"] = self.dispatch_alert(&summary);
        }
        Ok(summary)
    }

    /// Stateful webhook dispatch; never fails the run (Python `alert_dispatch_failed`).
    pub fn dispatch_alert(&self, summary: &Value) -> Value {
        let manager = AlertManager::from_manifest(self.manifest, self.env, &self.secrets);
        match manager.dispatch(summary, Some(&self.ledger)) {
            Ok(outcome) => outcome.to_value(),
            Err(_) => json!({"sent": false, "error": "alert_dispatch_failed"}),
        }
    }

    /// Python `get_status`: read-only freshness, backfill progress, parity and failures.
    pub fn status(&self) -> Result<Value, CliError> {
        let now = Utc::now();
        let mut rows = Vec::new();
        for conn in &self.manifest.connectors {
            let st = self
                .ledger
                .get_connector_state(&conn.name)
                .map_err(ledger_err)?;
            let prog = self
                .ledger
                .backfill_progress(&conn.name, None)
                .map_err(ledger_err)?;
            let lag = st
                .as_ref()
                .and_then(|s| s.last_sync_completed_utc.as_deref())
                .and_then(archway_data_ledger::parse_iso_utc)
                .map(|last| {
                    round_to(
                        ((now - last).num_microseconds().unwrap_or(0) as f64 / 1e6).max(0.0),
                        1,
                    )
                });
            let pct = if prog.total > 0 {
                round_to(prog.completed as f64 / prog.total as f64 * 100.0, 1)
            } else {
                100.0
            };
            let due_now =
                conn.enabled && self.ledger.is_due(&conn.name, now).map_err(ledger_err)?;
            let s = st.as_ref();
            rows.push(json!({
                "name": conn.name,
                "provider": conn.provider,
                "enabled": conn.enabled,
                "due_now": due_now,
                "last_sync_status": s.and_then(|s| s.last_sync_status.clone()),
                "last_sync_completed_utc": s.and_then(|s| s.last_sync_completed_utc.clone()),
                "last_sync_ok_utc": s.and_then(|s| s.last_sync_ok_utc.clone()),
                "freshness_lag_seconds": lag,
                "next_due_utc": s.and_then(|s| s.next_due_utc.clone()),
                "consecutive_failures": s.map_or(0, |s| s.consecutive_failures),
                "backfill_progress": prog,
                "backfill_percent": pct,
                "connector_kind": conn.kind.as_str(),
                "destination_kind": conn.destination.kind(),
                "last_worker_wall_ms": s.and_then(|s| s.last_worker_wall_ms),
                "last_rows_loaded": s.and_then(|s| s.last_rows_loaded),
                "last_parity_status": s.and_then(|s| s.last_parity_status.clone()),
                "last_parity_checked_utc": s.and_then(|s| s.last_parity_checked_utc.clone()),
                "last_transform_ms": s.and_then(|s| s.last_transform_ms),
                "last_manifest_cache_key": s.and_then(|s| s.last_manifest_cache_key.clone()),
                "last_receipt_sha256": s.and_then(|s| s.last_receipt_sha256.clone()),
            }));
        }
        Ok(json!({
            "command": "status",
            "merchant_id": self.manifest.merchant_id,
            "observed_at_utc": iso(&now),
            "connectors": rows,
        }))
    }

    /// Read-only schedule + backfill chunk plan for the selected connectors.
    pub fn plan(&self, names: &[String]) -> Result<Value, CliError> {
        let now = Utc::now();
        let selected: Vec<&ConnectorSpec> = if names.is_empty() {
            self.manifest.connectors.iter().collect()
        } else {
            for n in names {
                if self.manifest.connector(n).is_none() {
                    return Err(CliError::failure(format!("unknown connector name(s): {n}")));
                }
            }
            self.manifest
                .connectors
                .iter()
                .filter(|c| names.contains(&c.name))
                .collect()
        };
        let mut rows = Vec::new();
        for conn in selected {
            let st = self
                .ledger
                .get_connector_state(&conn.name)
                .map_err(ledger_err)?;
            let s = st.as_ref();
            let due_now =
                conn.enabled && self.ledger.is_due(&conn.name, now).map_err(ledger_err)?;
            let projected = compute_next_due_utc(conn, now, &self.manifest.store_timezone, 0)?;
            let bf = &conn.backfill;
            let anchor = s
                .and_then(|s| s.backfill_anchor_end_date.as_deref())
                .and_then(|d| NaiveDate::parse_from_str(d, "%Y-%m-%d").ok());
            let effective_end = bf.end_date.or(anchor).unwrap_or_else(|| now.date_naive());
            let mut backfill = json!({
                "enabled": bf.enabled,
                "start_date": bf.start_date.map(|d| d.to_string()),
                "end_date": bf.end_date.map(|d| d.to_string()),
                "effective_end_date": effective_end.to_string(),
                "end_date_source": if bf.end_date.is_some() { "manifest" } else if anchor.is_some() { "ledger_anchor" } else { "today_utc" },
                "chunk_days": bf.chunk_days,
                "order": bf.order.as_str(),
                "chunk_pause_seconds": bf.chunk_pause_seconds,
                "max_chunks_per_tick": bf.max_chunks_per_tick,
                "progress": self.ledger.backfill_progress(&conn.name, None).map_err(ledger_err)?,
            });
            if let Some(start) = bf.start_date.filter(|_| bf.enabled) {
                if start > effective_end {
                    backfill["error"] = json!("backfill_start_after_end");
                } else if conn.kind == ConnectorKind::ArchwayPackage && conn.provider == "klaviyo" {
                    let chunk =
                        json!({"start": start.to_string(), "end": effective_end.to_string()});
                    backfill["phases"] = json!(["reference", "profiles", "events"]);
                    backfill["chunks"] = json!([chunk]);
                    backfill["chunk_count"] = json!(1);
                } else {
                    let planned = plan_backfill_chunks(
                        start,
                        effective_end,
                        i64::from(bf.chunk_days),
                        bf.order,
                    )
                    .map_err(ledger_err)?;
                    backfill["chunk_count"] = json!(planned.len());
                    backfill["chunks"] = planned
                        .iter()
                        .map(|(a, b)| json!({"start": a.to_string(), "end": b.to_string()}))
                        .collect();
                }
            }
            rows.push(json!({
                "name": conn.name,
                "provider": conn.provider,
                "kind": conn.kind.as_str(),
                "enabled": conn.enabled,
                "schedule": {
                    "interval_seconds": conn.schedule.interval_seconds,
                    "cron": conn.schedule.cron,
                    "jitter_seconds": conn.schedule.jitter_seconds,
                    "store_timezone": self.manifest.store_timezone,
                },
                "next_due_utc": s.and_then(|s| s.next_due_utc.clone()),
                "due_now": due_now,
                "projected_next_due_after_success_utc": iso(&projected),
                "backfill": backfill,
            }));
        }
        Ok(json!({
            "command": "plan",
            "merchant_id": self.manifest.merchant_id,
            "planned_at_utc": iso(&now),
            "max_parallel_connectors": self.manifest.max_parallel_connectors,
            "connectors": rows,
        }))
    }

    /// Connectors the daemon should advance after live syncs: backfill enabled and not
    /// complete (never seeded, chunks outstanding, or a `rest_source` whose held backfill
    /// cursors were never promoted), and not currently due for a sync.
    pub fn backfill_candidates(&self) -> Result<Vec<String>, CliError> {
        let now = Utc::now();
        let mut out = Vec::new();
        for c in self.manifest.enabled_connectors() {
            if !c.backfill.enabled || c.backfill.start_date.is_none() {
                continue;
            }
            if self.ledger.is_due(&c.name, now).map_err(ledger_err)? {
                continue;
            }
            let p = self
                .ledger
                .backfill_progress(&c.name, None)
                .map_err(ledger_err)?;
            let incomplete = p.total == 0
                || p.completed < p.total
                || (c.kind == ConnectorKind::RestSource
                    && crate::native::has_held_backfill_cursors(
                        self.manifest,
                        c,
                        DB_WRITE_LOCK_TIMEOUT,
                    )
                    // Unreadable state: let the backfill run itself report the error.
                    .unwrap_or(true));
            if incomplete {
                out.push(c.name.clone());
            }
        }
        Ok(out)
    }
}

/// Python `_select_connectors`.
pub fn select_connectors<'m>(
    manifest: &'m StoreManifest,
    names: &[String],
) -> Result<Vec<&'m ConnectorSpec>, CliError> {
    if names.is_empty() {
        return Ok(manifest.enabled_connectors().collect());
    }
    let mut unknown: Vec<&str> = names
        .iter()
        .filter(|n| manifest.connector(n).is_none())
        .map(String::as_str)
        .collect();
    unknown.sort_unstable();
    unknown.dedup();
    if !unknown.is_empty() {
        return Err(CliError::failure(format!(
            "unknown connector name(s): {}",
            unknown.join(", ")
        )));
    }
    Ok(manifest
        .enabled_connectors()
        .filter(|c| names.contains(&c.name))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(status: &str, diag: Option<&str>) -> WorkerResult {
        WorkerResult::normalize(
            &json!({"status": status, "diagnostic_code": diag}),
            "stripe",
            1,
        )
        .unwrap()
    }

    #[test]
    fn load_success_matches_python_status_and_diagnostic_sets() {
        assert!(is_load_success(
            0,
            Some(&result("native_loaded", None)),
            "stripe"
        ));
        assert!(is_load_success(
            0,
            Some(&result("phase_returned", Some("native_phase_returned"))),
            "stripe"
        ));
        assert!(!is_load_success(
            1,
            Some(&result("native_loaded", None)),
            "stripe"
        ));
        assert!(!is_load_success(0, Some(&result("loaded", None)), "stripe"));
        assert!(!is_load_success(
            0,
            Some(&result("native_loaded", Some("rate_limited"))),
            "stripe"
        ));
        assert!(!is_load_success(
            0,
            Some(&result("partial", Some("repull_deferred"))),
            "stripe"
        ));
        assert!(is_load_success(
            0,
            Some(&result("partial", Some("repull_deferred"))),
            "klaviyo"
        ));
        assert!(!is_load_success(0, None, "stripe"));
    }
}
