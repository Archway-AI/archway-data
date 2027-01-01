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
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use archway_data_core::pyfmt::py_isoformat_utc;
use archway_data_core::{
    ConnectorLock, CoreError, OperationLock, WorkerResult, compute_jitter_seconds,
    lock_sidecar_path, next_cron_utc, scrub_protocol_json, scrub_str,
};
use archway_data_engine::refresh_store_views;
use archway_data_ledger::{
    MetadataUpdate, RunRecord, SyncLedger, SyncResult, detect_first_run, plan_backfill_chunks,
};
use archway_data_manifest::{
    ConnectorKind, ConnectorSpec, InvocationParams, StoreManifest, build_runtime_config,
    connector_db_path, connector_dlt_state_root, ensure_destination_enabled,
};
use archway_data_ops::{AlertManager, DuckDbTableSnapshot, compute_sync_delta, write_sync_receipt};
use archway_data_worker::{JobOp, WorkerExecutionOutcome, WorkerExecutor, WorkerJobRequest};
use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{Value, json};
use tokio::runtime::Handle;

mod backfill;
mod outcome;

pub use outcome::SyncOutcome;
use outcome::{Observation, PublishGate, is_load_success};

use crate::leases::{DaemonLeases, LeaseWatch};
use crate::native::SpecSnapshots;
use crate::transform::run_native_transform;
use crate::util::{
    CliError, collect_secret_values, head_chars, new_run_id, round_to, scrub_tail, sort_keys,
};

const CONNECTOR_LOCK_TIMEOUT: Duration = Duration::from_secs(30);
/// Wait for readers (publish snapshots) holding the raw DuckDB's own lock sidecar.
const DB_WRITE_LOCK_TIMEOUT: Duration = Duration::from_secs(120);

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

pub struct Orchestrator<'a> {
    manifest: &'a StoreManifest,
    env: &'a HashMap<String, String>,
    /// Every native source spec, read once for this orchestrator's lifetime: secret
    /// discovery, preflight checks and execution all use these snapshots, so editing a
    /// spec file cannot split what is scrubbed from what runs. (The daemon picks up a
    /// spec edit on restart, like a manifest edit.)
    specs: SpecSnapshots,
    secrets: Vec<String>,
    pub ledger: SyncLedger,
    workers: Option<Workers<'a>>,
    cfg_dir: PathBuf,
    locks_dir: PathBuf,
    leases: Option<DaemonLeases>,
    /// Skip compiled-DAG rebuilds whose inputs are provably unchanged (`--no-skip-unchanged`
    /// turns this off).
    dag_skip_unchanged: bool,
    /// Load native connectors into an isolated preview directory (`sync --allow-truncated`):
    /// status `preview`, no publish, no production freshness or failure-count change.
    allow_truncated: bool,
    /// Preview root (`--preview-dir`, default `<work_root>/preview`).
    preview_dir: Option<PathBuf>,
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

/// Every secret value to scrub, discovered from exactly the spec snapshots the
/// orchestrator executes (never from a second read of a spec file).
fn spec_secrets(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    specs: &SpecSnapshots,
) -> Vec<String> {
    let names = archway_data_ops::NativeSpec::manifest_secrets_from(manifest, |c| specs.source(c));
    collect_secret_values(names, env)
}

impl<'a> Orchestrator<'a> {
    /// A read-only orchestrator (status, plan): never creates or writes any file.
    pub fn read_only(
        manifest: &'a StoreManifest,
        env: &'a HashMap<String, String>,
    ) -> Result<Self, CliError> {
        let ledger = SyncLedger::open_read_only(&manifest.state_root).map_err(ledger_err)?;
        let specs = SpecSnapshots::load(manifest);
        Ok(Self::build(manifest, env, ledger, None, specs))
    }

    /// A writable orchestrator that runs worker jobs through `workers`.
    pub fn writable(
        manifest: &'a StoreManifest,
        env: &'a HashMap<String, String>,
        workers: Workers<'a>,
    ) -> Result<Self, CliError> {
        Self::writable_with_specs(manifest, env, workers, SpecSnapshots::load(manifest))
    }

    /// [`Self::writable`] over spec snapshots the invocation already loaded (and
    /// preflighted).
    pub(crate) fn writable_with_specs(
        manifest: &'a StoreManifest,
        env: &'a HashMap<String, String>,
        workers: Workers<'a>,
        specs: SpecSnapshots,
    ) -> Result<Self, CliError> {
        let ledger = SyncLedger::open(&manifest.state_root).map_err(ledger_err)?;
        Ok(Self::build(manifest, env, ledger, Some(workers), specs))
    }

    /// A preview orchestrator (`sync --allow-truncated`): runs native loads through
    /// `workers` into the preview root, with a read-only ledger it never writes.
    pub(crate) fn preview(
        manifest: &'a StoreManifest,
        env: &'a HashMap<String, String>,
        workers: Workers<'a>,
        preview_dir: PathBuf,
        specs: SpecSnapshots,
    ) -> Result<Self, CliError> {
        let ledger = SyncLedger::open_read_only(&manifest.state_root).map_err(ledger_err)?;
        Ok(Self::build(manifest, env, ledger, Some(workers), specs)
            .with_allow_truncated(true)
            .with_preview_dir(Some(preview_dir)))
    }

    fn build(
        manifest: &'a StoreManifest,
        env: &'a HashMap<String, String>,
        ledger: SyncLedger,
        workers: Option<Workers<'a>>,
        specs: SpecSnapshots,
    ) -> Self {
        let secrets = spec_secrets(manifest, env, &specs);
        Orchestrator {
            manifest,
            env,
            specs,
            secrets,
            ledger,
            workers,
            cfg_dir: manifest.work_root.join("runtime-configs"),
            locks_dir: manifest.state_root.join("locks"),
            leases: None,
            dag_skip_unchanged: true,
            allow_truncated: false,
            preview_dir: None,
        }
    }

    /// Run native loads as isolated previews. The daemon never sets this.
    #[must_use]
    pub fn with_allow_truncated(mut self, allow: bool) -> Self {
        self.allow_truncated = allow;
        self
    }

    /// Where preview loads write (`<dir>/<connector>/`); `None` uses `<work_root>/preview`.
    #[must_use]
    pub fn with_preview_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.preview_dir = dir;
        self
    }

    fn preview_root(&self) -> PathBuf {
        self.preview_dir
            .clone()
            .unwrap_or_else(|| self.manifest.work_root.join("preview"))
    }

    /// `sync --allow-truncated`: load into the preview directory and report `preview`,
    /// leaving production data, freshness, failure counts and publish targets untouched.
    fn preview_one(&self, connector: &ConnectorSpec, run_id: &str) -> Result<Value, CliError> {
        let t0 = Instant::now();
        if !connector.kind.is_native() {
            return Ok(json!({
                "name": connector.name, "provider": connector.provider,
                "status": "skipped", "reason": "preview_requires_native_source",
            }));
        }
        let workers = self
            .workers
            .as_ref()
            .ok_or_else(|| CliError::failure("sync needs a writable orchestrator"))?;
        let root = self.preview_root();
        let loaded = self.specs.get(connector).and_then(|spec| {
            crate::native::sync(
                self.manifest,
                connector,
                self.env,
                &workers.handle,
                DB_WRITE_LOCK_TIMEOUT,
                &self.ledger,
                run_id,
                crate::native::Target::Preview(&root),
                &mut |_| Ok(()),
                spec,
            )
        });
        let mut row = json!({
            "name": connector.name,
            "provider": connector.provider,
            "phases_run": ["incremental"],
            "elapsed_seconds": round_to(t0.elapsed().as_secs_f64(), 4),
            "transform": Value::Null,
        });
        match loaded {
            Ok(load) => {
                row["status"] = json!(SyncOutcome::Preview.as_str());
                row["returncode"] = json!(0);
                row["error"] = Value::Null;
                row["rows_loaded"] = json!(load.rows);
                row["worker"] = json!({
                    "engine_used": connector.kind.as_str(),
                    "wall_ms": load.wall_ms,
                    "rows_loaded": load.rows,
                });
                row["preview_path"] =
                    json!(load.preview_path.map(|p| p.to_string_lossy().into_owned()));
                if load.truncated {
                    row["warnings"] = json!(["truncated"]);
                }
            }
            Err(e) => {
                row["status"] = json!(SyncOutcome::Failed.as_str());
                row["returncode"] = json!(1);
                row["error"] = json!(self.scrub(&e));
            }
        }
        Ok(row)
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
        self.observe_snapshot(connector, before, self.snapshot(connector))
    }

    /// Observe a staged, not yet promoted raw database (the caller owns it).
    fn observe_staged(
        &self,
        connector: &ConnectorSpec,
        before: Result<Option<DuckDbTableSnapshot>, ()>,
        staged: &Path,
    ) -> Observation {
        let after = DuckDbTableSnapshot::capture_for_source(
            staged,
            connector.kind,
            &connector.dataset_name,
        )
        .map(Some)
        .map_err(|_| ());
        self.observe_snapshot(connector, before, after)
    }

    fn observe_snapshot(
        &self,
        connector: &ConnectorSpec,
        before: Result<Option<DuckDbTableSnapshot>, ()>,
        after: Result<Option<DuckDbTableSnapshot>, ()>,
    ) -> Observation {
        let Ok(Some(after)) = after else {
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

        let mut before = Some(self.snapshot(connector));
        lease.check()?;
        let mut native_load = None;
        // A `rest_source` load is observed (schema policy) on its staged generation,
        // before promotion, so a refused load never changes production.
        let mut staged_observation: Option<Observation> = None;
        if ok && connector.kind.is_native() {
            phases_run.push("incremental".into());
            let workers = self
                .workers
                .as_ref()
                .ok_or_else(|| CliError::failure("sync needs a writable orchestrator"))?;
            let mut gate = |staged: &Path| -> Result<(), String> {
                let observation =
                    self.observe_staged(connector, before.take().unwrap_or(Err(())), staged);
                let refused = observation
                    .failure(connector.schema_drift_policy)
                    .map(str::to_owned);
                staged_observation = Some(observation);
                refused.map_or(Ok(()), Err)
            };
            let loaded = self.specs.get(connector).and_then(|spec| {
                crate::native::sync(
                    self.manifest,
                    connector,
                    self.env,
                    &workers.handle,
                    DB_WRITE_LOCK_TIMEOUT,
                    &self.ledger,
                    run_id,
                    crate::native::Target::Production,
                    &mut gate,
                    spec,
                )
            });
            match loaded {
                Ok(load) => {
                    engine = Some(json!({
                        "engine_used": connector.kind.as_str(),
                        "wall_ms": load.wall_ms,
                        "rows_loaded": load.rows,
                    }));
                    if let Some(reason) = &load.blocked {
                        ok = false;
                        last_rc = 1;
                        last_error.clone_from(reason);
                        diagnostic = Some(last_error.clone());
                    } else if load.outcome != archway_data_rest::LoadOutcome::Complete {
                        // A partial load was never promoted: production still holds the
                        // previous complete generation, and nothing downstream may run.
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
        let observation = match staged_observation {
            Some(observation) => Some(observation),
            None => ok.then(|| self.observe(connector, before.take().unwrap_or(Err(())))),
        };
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
        match PublishGate::decide(
            ok,
            !connector.publish_targets.is_empty(),
            connector.transform.is_some(),
            tx_ok,
            connector.publish_targets.iter().any(|t| t.required),
        ) {
            PublishGate::Skip => {}
            PublishGate::Publish => {
                // Views compile from the snapshot this run executed and recorded.
                let report = crate::publish::auto_publish(
                    self.manifest,
                    connector,
                    self.env,
                    run_id,
                    self.specs.source(connector),
                );
                if !report.all_required_ok {
                    ok = false;
                    last_error = "required_publish_failed".into();
                    diagnostic = Some(last_error.clone());
                }
                published = Some(self.scrub_value(json!(report)));
            }
            PublishGate::RequiredTransformSkipped => {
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
        let outcome = SyncOutcome::of(ok, incomplete);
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
        if self.allow_truncated {
            return self.run_preview(&selected, run_id, started, t0);
        }
        let mut due = Vec::new();
        let mut results = Vec::new();
        for c in &selected {
            let gate = if force { None } else { self.backfill_gate(c)? };
            if let Some(row) = gate {
                results.push(row);
            } else if force || self.ledger.is_due(&c.name, started).map_err(ledger_err)? {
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
                    // A backfill staged a chunk while this sync waited for the lock.
                    if !force && let Some(row) = self.backfill_gate(c)? {
                        return Ok(row);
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

    /// `sync --allow-truncated`: preview every selected native connector, isolated from
    /// production. No connector lock, live marker or lease is taken (the preview only
    /// reads production under a shared lock), no ledger row, run history entry or alert
    /// is written, and the receipt goes under `<preview root>/receipts`.
    fn run_preview(
        &self,
        selected: &[&'a ConnectorSpec],
        run_id: String,
        started: DateTime<Utc>,
        t0: Instant,
    ) -> Result<Value, CliError> {
        let dir = self.preview_root().join("receipts");
        check_preview_receipts(&self.preview_root(), &self.manifest.receipt_dir)?;
        let results = self.fan_out(selected, |c| self.preview_one(c, &run_id));
        let (mut summary, _) = self.summarize("sync", &run_id, started, t0, results);
        archway_data_core::refuse_symlink_components(&dir).map_err(crate::cli_error)?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .map_err(|e| CliError::failure(format!("cannot create preview receipt dir: {e}")))?;
        let receipt = write_sync_receipt(&dir, &summary, &self.secrets).map_err(|e| {
            CliError::failure(format!(
                "ReceiptError: {}",
                head_chars(&self.scrub(&e.to_string()), 400)
            ))
        })?;
        summary["receipt"] = serde_json::to_value(&receipt).unwrap_or(Value::Null);
        Ok(summary)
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

    /// The run summary document of `results` (sorted by connector name) and the run's
    /// finish time.
    fn summarize(
        &self,
        mode: &str,
        run_id: &str,
        started: DateTime<Utc>,
        t0: Instant,
        mut results: Vec<Value>,
    ) -> (Value, DateTime<Utc>) {
        results.sort_by_key(name_of);
        let finished = Utc::now();
        let wall = round_to(t0.elapsed().as_secs_f64(), 4);
        let count = |status: &str| results.iter().filter(|r| status_of(r) == status).count();
        let (ok_cnt, fail_cnt, incomplete_cnt, skip_cnt, preview_cnt) = (
            count("ok"),
            count("failed"),
            count("incomplete"),
            count("skipped"),
            count("preview"),
        );
        let summary = json!({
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
            "connectors_preview": preview_cnt,
            "status": SyncOutcome::of_run(fail_cnt, incomplete_cnt, ok_cnt, preview_cnt).as_str(),
            "connectors": results,
        });
        (summary, finished)
    }

    /// Python `_finalize_run`: store views, receipt, `sync_runs` row and alert dispatch.
    fn finalize(
        &self,
        mode: &str,
        run_id: String,
        started: DateTime<Utc>,
        t0: Instant,
        results: Vec<Value>,
        persist_if_empty: bool,
    ) -> Result<Value, CliError> {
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
        let (mut summary, finished) = self.summarize(mode, &run_id, started, t0, results);
        let wall = summary["total_wall_seconds"].as_f64().unwrap_or_default();
        let count = |key: &str| summary[key].as_u64().unwrap_or(0) as usize;
        let (ok_cnt, fail_cnt, incomplete_cnt, preview_cnt) = (
            count("connectors_ok"),
            count("connectors_failed"),
            count("connectors_incomplete"),
            count("connectors_preview"),
        );
        let executed: Vec<String> = summary["connectors"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|r| matches!(status_of(r).as_str(), "ok" | "failed" | "incomplete"))
            .map(name_of)
            .collect();
        if let Some(pt) = post_transform {
            if matches!(
                pt.get("status").and_then(Value::as_str),
                Some("failed" | "error")
            ) {
                summary["status"] = json!("failed");
            }
            summary["post_transform"] = pt;
        }
        if !persist_if_empty
            && ok_cnt == 0
            && fail_cnt == 0
            && incomplete_cnt == 0
            && preview_cnt == 0
        {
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

    /// The row a scheduled live sync of `connector` is deferred with, if backfill work
    /// must run first: `None` lets the sync run.
    ///
    /// * `backfill_in_progress`: backfill is enabled and its history is not yet promoted:
    ///   never seeded, chunks still `pending`, `running` or `failed`, or a staged backfill
    ///   (`<stem>.backfill.json`) awaits promotion. A sync would either load the whole
    ///   history in one oversized live window before the backfill ever ran, or change
    ///   production under the staging token, which returns every staged-only chunk to
    ///   `pending`, so a frequent schedule would livelock a multi-tick backfill. The
    ///   daemon drains the backfill first (from its first tick) and the live sync runs
    ///   when next due after promotion.
    /// * `backfill_staging_unreadable`: the staging token exists but cannot be read, so
    ///   no backfill run can make progress (each fails with staging kept) and the sync
    ///   would otherwise defer forever. The row names the operator's recovery.
    ///
    /// Neither applies when the effective range (manifest end, else persisted anchor,
    /// else today) starts after it ends: every backfill run refuses it, so deferring
    /// would block live syncs forever. `--force` bypasses this.
    fn backfill_gate(&self, connector: &ConnectorSpec) -> Result<Option<Value>, CliError> {
        let bf = &connector.backfill;
        let Some(start) = bf.start_date.filter(|_| bf.enabled) else {
            return Ok(None);
        };
        if connector.kind != ConnectorKind::RestSource {
            return Ok(None);
        }
        // The range a backfill run would use: the manifest's end, else the anchor the
        // first open-ended run persisted, else today. A range that starts after it ends
        // fails every backfill run with `backfill_start_after_end` before staging or any
        // chunk is touched, so neither staged nor outstanding work may defer live syncs
        // behind it forever.
        let anchor = self
            .ledger
            .get_connector_state(&connector.name)
            .map_err(ledger_err)?
            .and_then(|s| s.backfill_anchor_end_date)
            .and_then(|d| NaiveDate::parse_from_str(&d, "%Y-%m-%d").ok());
        let end = bf
            .end_date
            .or(anchor)
            .unwrap_or_else(|| Utc::now().date_naive());
        if start > end {
            return Ok(None);
        }
        match crate::native::backfill_staging(self.manifest, connector) {
            crate::native::BackfillStaging::Unreadable => {
                return Ok(Some(backfill_staging_unreadable(connector)));
            }
            crate::native::BackfillStaging::Staged => {
                return Ok(Some(backfill_in_progress(connector)));
            }
            crate::native::BackfillStaging::Absent => {}
        }
        let p = self
            .ledger
            .backfill_progress(&connector.name, None)
            .map_err(ledger_err)?;
        let pending = p.total == 0 || p.completed < p.total;
        Ok(pending.then(|| backfill_in_progress(connector)))
    }

    /// Connectors the daemon should advance after live syncs: backfill enabled and not
    /// complete (never seeded, chunks outstanding, staged chunks awaiting promotion, a
    /// `rest_source` whose production belongs to another account, or whose held backfill
    /// cursors were never promoted), and not currently due for a sync unless that sync is
    /// deferred to a staged backfill.
    pub fn backfill_candidates(&self) -> Result<Vec<String>, CliError> {
        let now = Utc::now();
        let mut out = Vec::new();
        for c in self.manifest.enabled_connectors() {
            if !c.backfill.enabled || c.backfill.start_date.is_none() {
                continue;
            }
            // A due connector syncs first, unless pending backfill work defers that sync.
            if self.ledger.is_due(&c.name, now).map_err(ledger_err)?
                && self.backfill_gate(c)?.is_none()
            {
                continue;
            }
            // A changed spec or account must re-run the backfill (which invalidates the
            // stale chunks) even when the old binding's chunks are all completed.
            if c.kind == ConnectorKind::RestSource {
                let stale = self
                    .specs
                    .get(c)
                    .map(|spec| spec.binding(c))
                    .map_err(CliError::failure)
                    .and_then(|binding| {
                        self.ledger
                            .backfill_binding_stale(&c.name, "primary", &binding)
                            .map_err(ledger_err)
                    })
                    // Unreadable spec or state: let the backfill run report the error.
                    .unwrap_or(true);
                if stale {
                    out.push(c.name.clone());
                    continue;
                }
            }
            // A failed, bounded or interrupted run left completed chunks awaiting
            // promotion, or production belongs to another account, so this account's
            // history must be reloaded whatever its old chunks say.
            if c.kind == ConnectorKind::RestSource
                && (crate::native::has_pending_backfill(self.manifest, c)
                    || crate::native::rebind_pending(
                        self.manifest,
                        c,
                        &self.ledger,
                        DB_WRITE_LOCK_TIMEOUT,
                    )
                    // Unreadable state: let the backfill run itself report the error.
                    .unwrap_or(true))
            {
                out.push(c.name.clone());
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

/// The row of a scheduled sync deferred to the connector's pending backfill.
fn backfill_in_progress(c: &ConnectorSpec) -> Value {
    json!({"name": c.name, "provider": c.provider, "status": "skipped", "reason": "backfill_in_progress"})
}

/// The row of a scheduled sync blocked by an unreadable backfill staging token.
fn backfill_staging_unreadable(c: &ConnectorSpec) -> Value {
    json!({
        "name": c.name,
        "provider": c.provider,
        "status": "skipped",
        "reason": "backfill_staging_unreadable",
        "action": "the backfill staging token <stem>.backfill.json cannot be read; restore \
                   its owner and 0600 permissions (and check its size and that it is a regular \
                   file, not a symlink) so the backfill resumes, or move aside only \
                   <stem>.backfill.json (never <stem>.backfill.duckdb) so the next backfill \
                   resets staged-only chunks to pending and reloads them (see \
                   docs/connectors.md)",
    })
}

/// Refuse a preview root whose receipt directory (`<root>/receipts`, resolved through
/// symlinks and `..`, with missing leaves resolved from their nearest existing ancestor)
/// is, contains or lies inside the production `receipt_dir`, so a preview can never write
/// a receipt among production receipts. Checked before any preview work starts.
pub(crate) fn check_preview_receipts(root: &Path, receipt_dir: &Path) -> Result<(), CliError> {
    let preview = archway_data_core::resolve_lenient(&root.join("receipts"));
    let production = archway_data_core::resolve_lenient(receipt_dir);
    if preview.starts_with(&production) || production.starts_with(&preview) {
        return Err(CliError::failure(
            "--preview-dir would write preview receipts (<preview-dir>/receipts) into the \
             production receipt_dir; choose a --preview-dir outside it",
        ));
    }
    Ok(())
}

fn name_of(v: &Value) -> String {
    v.get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn status_of(v: &Value) -> String {
    v.get("status")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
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
