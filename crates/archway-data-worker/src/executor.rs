//! [`WorkerExecutor`]: one API over the warm pool and the subprocess fallback that
//! reports exactly which engine served each job.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use archway_data_core::{WorkerOp, WorkerResult, WorkerRpcRequest, scrub_str};
use archway_data_manifest::{
    ConnectorKind, ConnectorSpec, DltEntrypoint, InvocationParams, StoreManifest, build_cli_args,
    connector_db_path, connector_dlt_state_root,
};
use serde_json::{Value, json};

use crate::env::{job_env, secret_values};
use crate::error::WorkerError;
use crate::pool::{PrewarmReport, WarmWorkerPool, WorkerKey, WorkerPoolConfig};
use crate::result_file::ResultDir;
use crate::subprocess::run_subprocess_job;

/// Which engines may serve a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerMode {
    /// Warm pool only.
    WarmPool,
    /// One-shot subprocess only (legacy behavior).
    SubprocessFallback,
    /// Warm pool; falls back to a subprocess only when the job never reached a worker
    /// (spawn / handshake failure), so a fallback can never duplicate side effects.
    WarmWithFallback,
}

/// The engine that actually served a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineUsed {
    WarmPool,
    Subprocess,
}

impl EngineUsed {
    pub fn as_str(self) -> &'static str {
        match self {
            EngineUsed::WarmPool => "warm_pool",
            EngineUsed::Subprocess => "subprocess",
        }
    }
}

/// `run` (load) or `probe` (read-only check; for `archway_package` this is SP1
/// `archway_runtime_cli validate --config <path>`, live HTTP probes are owned by
/// `archway-data-ops::probes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobOp {
    Run,
    Probe,
}

impl JobOp {
    pub(crate) fn rpc_op(self) -> WorkerOp {
        match self {
            JobOp::Run => WorkerOp::Run,
            JobOp::Probe => WorkerOp::Probe,
        }
    }
}

/// Connector implementation kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobKind {
    /// Packaged provider: `archway_runtime_cli` with `args` as its argv.
    ArchwayPackage,
    /// Generic `dlt_source` module or script with rendered `args`.
    DltSource(DltEntrypoint),
}

impl JobKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobKind::ArchwayPackage => "archway_package",
            JobKind::DltSource(_) => "dlt_source",
        }
    }
}

/// One job for [`WorkerExecutor::execute`].
#[derive(Debug)]
pub struct WorkerJobRequest {
    pub op: JobOp,
    /// Provider name; a result naming another provider is refused.
    pub provider: String,
    pub kind: JobKind,
    pub venv_python: PathBuf,
    /// Tenant boundary: jobs with different keys never share a warm process.
    pub tenant_isolation_key: String,
    /// `archway_runtime_cli` argv (e.g. `run --config <path> ...`) or rendered
    /// `dlt_source` argv.
    pub args: Vec<String>,
    /// Credentials scoped to this job only. Forbidden names (`DOPPLER_*`, ...) are
    /// stripped; every value is scrubbed from all output.
    pub scoped_env: BTreeMap<String, String>,
    /// Private directory for a `dlt_source` result file (`{result_path}`).
    pub result_dir: Option<ResultDir>,
    /// Hard timeout; the worker is killed when it expires.
    pub timeout: Duration,
}

impl WorkerJobRequest {
    /// Build the job for one manifest connector (Python `build_provider_invocation`):
    ///
    /// * `archway_package` run: `run --config <runtime_cfg_path> <provider tail...>`;
    ///   probe: `validate --config <runtime_cfg_path>` (SP1 config validation).
    /// * `dlt_source` run: `args_template` with early placeholders rendered and the late
    ///   `{database_path}`, `{state_root}`, `{result_path}` filled; probe: `probe_args`.
    ///   A private `0700` result directory is created under
    ///   `<state_root>/connectors/<name>/ops`.
    ///
    /// The tenant isolation key is `<merchant_id>:<consumer_id>`.
    pub fn for_connector(
        manifest: &StoreManifest,
        connector: &ConnectorSpec,
        params: &InvocationParams,
        scoped_env: BTreeMap<String, String>,
        runtime_cfg_path: &Path,
        op: JobOp,
    ) -> Result<WorkerJobRequest, WorkerError> {
        let invalid =
            |e: archway_data_manifest::ManifestError| WorkerError::InvalidJob(e.to_string());
        let (kind, args, result_dir) = match connector.kind {
            ConnectorKind::RestSource | ConnectorKind::SqlSource => {
                return Err(WorkerError::InvalidJob(
                    "native sources do not use a Python worker".into(),
                ));
            }
            ConnectorKind::ArchwayPackage => {
                let cfg = runtime_cfg_path.to_string_lossy().into_owned();
                let args = match op {
                    JobOp::Run => {
                        let mut args = vec!["run".to_string(), "--config".to_string(), cfg];
                        args.extend(build_cli_args(connector, params).map_err(invalid)?);
                        args
                    }
                    JobOp::Probe => vec!["validate".to_string(), "--config".to_string(), cfg],
                };
                (JobKind::ArchwayPackage, args, None)
            }
            ConnectorKind::DltSource => {
                let source = connector.source.as_ref().ok_or_else(|| {
                    WorkerError::InvalidJob(format!("connector {} has no source", connector.name))
                })?;
                match op {
                    JobOp::Probe => (
                        JobKind::DltSource(source.entrypoint.clone()),
                        source.probe_args.clone(),
                        None,
                    ),
                    JobOp::Run => {
                        let ops_root = manifest
                            .state_root
                            .join("connectors")
                            .join(&connector.name)
                            .join("ops");
                        let result_dir = ResultDir::create_in(&ops_root)?;
                        let db = connector_db_path(manifest, connector).map_err(invalid)?;
                        let state_root = connector_dlt_state_root(manifest, connector);
                        let late = [
                            ("{database_path}", db.to_string_lossy().into_owned()),
                            ("{state_root}", state_root.to_string_lossy().into_owned()),
                            (
                                "{result_path}",
                                result_dir.result_path().to_string_lossy().into_owned(),
                            ),
                        ];
                        let args = build_cli_args(connector, params)
                            .map_err(invalid)?
                            .into_iter()
                            .map(|mut token| {
                                for (placeholder, value) in &late {
                                    token = token.replace(placeholder, value);
                                }
                                token
                            })
                            .collect();
                        (
                            JobKind::DltSource(source.entrypoint.clone()),
                            args,
                            Some(result_dir),
                        )
                    }
                }
            }
        };
        Ok(WorkerJobRequest {
            op,
            provider: connector.provider.clone(),
            kind,
            venv_python: connector.venv_python.clone(),
            tenant_isolation_key: format!("{}:{}", manifest.merchant_id, connector.consumer_id),
            args,
            scoped_env,
            result_dir,
            timeout: Duration::from_secs(u64::from(connector.timeout_seconds)),
        })
    }

    /// The `{result_path}` this job's `dlt_source` must write, if any.
    pub fn result_path(&self) -> Option<PathBuf> {
        self.result_dir.as_ref().map(ResultDir::result_path)
    }

    /// Values scrubbed from every output of this job.
    pub fn secrets(&self) -> Vec<String> {
        secret_values(&self.scoped_env)
    }

    pub(crate) fn validate(&self) -> Result<(), WorkerError> {
        if self.provider.is_empty() {
            return Err(WorkerError::InvalidJob("provider must be non-empty".into()));
        }
        if self.timeout.is_zero() {
            return Err(WorkerError::InvalidJob("timeout must be positive".into()));
        }
        if !self.venv_python.is_absolute() {
            return Err(WorkerError::InvalidJob(
                "venv_python must be an absolute path".into(),
            ));
        }
        if self.args.iter().any(|a| a.contains('\0')) {
            return Err(WorkerError::InvalidJob("args must not contain NUL".into()));
        }
        if let JobKind::DltSource(DltEntrypoint::Script { path }) = &self.kind {
            if !path.is_absolute() {
                return Err(WorkerError::InvalidJob(
                    "dlt_source script path must be absolute".into(),
                ));
            }
            archway_data_core::refuse_symlink(path)
                .map_err(|e| WorkerError::InvalidJob(e.to_string()))?;
            if !path.is_file() {
                return Err(WorkerError::InvalidJob(
                    "dlt_source script must be a regular file".into(),
                ));
            }
        }
        if let Some(p) = self.result_path()
            && std::fs::symlink_metadata(&p).is_ok()
        {
            return Err(WorkerError::InvalidJob(
                "result path already exists before the job ran".into(),
            ));
        }
        Ok(())
    }

    fn rpc_request(&self) -> Result<WorkerRpcRequest, WorkerError> {
        let mut req = WorkerRpcRequest::new(0, self.op.rpc_op());
        req.provider = Some(self.provider.clone());
        req.kind = Some(self.kind.as_str().to_string());
        req.args = self.args.clone();
        req.env = job_env(&self.scoped_env)?;
        if let JobKind::DltSource(entry) = &self.kind {
            let entrypoint = match entry {
                DltEntrypoint::Module { module } => json!({"mode": "module", "module": module}),
                DltEntrypoint::Script { path } => {
                    json!({"mode": "script", "path": path.to_string_lossy()})
                }
            };
            let mut cfg = serde_json::Map::new();
            cfg.insert("entrypoint".into(), entrypoint);
            if let Some(p) = self.result_path() {
                cfg.insert(
                    "result_path".into(),
                    Value::String(p.to_string_lossy().into_owned()),
                );
            }
            req.runtime_config = Some(Value::Object(cfg));
        }
        Ok(req)
    }
}

/// Everything a caller (or benchmark) needs to know about how a job was served.
#[derive(Debug, Clone)]
pub struct WorkerExecutionOutcome {
    pub engine_used: EngineUsed,
    pub cold_spawn: bool,
    pub worker_reused: bool,
    pub worker_pid: Option<u32>,
    /// Peak RSS of the serving process when known.
    pub rss_bytes: Option<u64>,
    pub wall_ms: u64,
    pub returncode: Option<i32>,
    /// Exit code 0, no error, and (for `run`) a valid `archway.worker-result/1`.
    pub success: bool,
    pub result: Option<WorkerResult>,
    /// Scrubbed failure description.
    pub error: Option<String>,
    /// Scrubbed stderr tail.
    pub stderr_tail: String,
    /// Why a `WarmWithFallback` job ran on the subprocess engine.
    pub fallback_reason: Option<String>,
}

impl WorkerExecutionOutcome {
    pub fn engine_used_str(&self) -> &'static str {
        self.engine_used.as_str()
    }
}

/// Shared outcome assembly for both engines.
pub(crate) struct RawOutcome {
    pub engine_used: EngineUsed,
    pub cold_spawn: bool,
    pub worker_reused: bool,
    pub worker_pid: Option<u32>,
    pub rss_bytes: Option<u64>,
    pub wall_ms: u64,
    pub returncode: Option<i32>,
    pub raw_result: Option<Value>,
    pub error: Option<String>,
    pub stderr_tail: String,
}

pub(crate) fn finish_outcome(
    job: &WorkerJobRequest,
    raw: RawOutcome,
    secrets: &[String],
) -> WorkerExecutionOutcome {
    let mut error = raw.error.map(|e| scrub_str(&e, secrets));
    let mut result = None;
    if let Some(value) = raw.raw_result {
        // Validate the fixed protocol fields first, then redact only the variable ones.
        match WorkerResult::normalize(&value, &job.provider, raw.wall_ms) {
            Some(mut r) => {
                r.scrub_variable_fields(secrets);
                result = Some(r);
            }
            None => {
                error.get_or_insert_with(|| {
                    "worker returned an invalid archway.worker-result/1 payload".into()
                });
            }
        }
    }
    if error.is_none() && raw.returncode != Some(0) {
        error = Some(match raw.returncode {
            Some(code) => format!("worker exited with code {code}"),
            None => "worker was terminated by a signal".into(),
        });
    }
    if error.is_none() && job.op == JobOp::Run && result.is_none() {
        error = Some("worker exited 0 without an archway.worker-result/1 payload".into());
    }
    WorkerExecutionOutcome {
        engine_used: raw.engine_used,
        cold_spawn: raw.cold_spawn,
        worker_reused: raw.worker_reused,
        worker_pid: raw.worker_pid,
        rss_bytes: raw.rss_bytes,
        wall_ms: raw.wall_ms,
        returncode: raw.returncode,
        success: error.is_none(),
        result,
        error,
        stderr_tail: scrub_str(&raw.stderr_tail, secrets),
        fallback_reason: None,
    }
}

/// Unified worker API.
#[derive(Debug, Clone)]
pub struct WorkerExecutor {
    mode: WorkerMode,
    pool: Option<Arc<WarmWorkerPool>>,
}

impl WorkerExecutor {
    /// Create an executor; warm modes get a fresh pool built from `config`.
    pub fn new(mode: WorkerMode, config: WorkerPoolConfig) -> Result<Self, WorkerError> {
        let pool = match mode {
            WorkerMode::SubprocessFallback => None,
            _ => Some(Arc::new(WarmWorkerPool::new(config)?)),
        };
        Ok(WorkerExecutor { mode, pool })
    }

    /// Create an executor over an existing (possibly shared) pool.
    pub fn with_pool(mode: WorkerMode, pool: Arc<WarmWorkerPool>) -> Self {
        WorkerExecutor {
            mode,
            pool: Some(pool),
        }
    }

    pub fn mode(&self) -> WorkerMode {
        self.mode
    }

    pub fn pool(&self) -> Option<&Arc<WarmWorkerPool>> {
        self.pool.as_ref()
    }

    /// Warm a worker for `(venv_python, tenant_isolation_key)` before its first job
    /// (see [`WarmWorkerPool::prewarm`]). Refused in [`WorkerMode::SubprocessFallback`].
    pub async fn prewarm(
        &self,
        venv_python: impl Into<PathBuf>,
        tenant_isolation_key: impl Into<String>,
        preload_modules: &[String],
    ) -> Result<PrewarmReport, WorkerError> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| WorkerError::InvalidJob("prewarm requires a warm worker pool".into()))?;
        let key = WorkerKey::new(venv_python, tenant_isolation_key);
        pool.prewarm(&key, preload_modules).await
    }

    /// Run one job. Job-level failures (non-zero exit, missing/invalid result, refused
    /// result file) are `Ok` with `success == false`; timeouts, crashes and protocol
    /// errors are `Err`. Nothing is ever retried after it reached a worker.
    pub async fn execute(
        &self,
        req: WorkerJobRequest,
    ) -> Result<WorkerExecutionOutcome, WorkerError> {
        let secrets = req.secrets();
        req.validate().map_err(|e| e.scrubbed(&secrets))?;
        match (self.mode, self.pool.as_ref()) {
            (WorkerMode::SubprocessFallback, _) | (_, None) => run_subprocess_job(&req).await,
            (WorkerMode::WarmPool, Some(pool)) => execute_warm(pool, &req, &secrets).await,
            (WorkerMode::WarmWithFallback, Some(pool)) => {
                match execute_warm(pool, &req, &secrets).await {
                    Err(e) if e.is_pre_dispatch() && !matches!(e, WorkerError::PoolClosed) => {
                        let mut outcome = run_subprocess_job(&req).await?;
                        outcome.fallback_reason = Some(e.to_string());
                        Ok(outcome)
                    }
                    other => other,
                }
            }
        }
    }

    /// Gracefully stop every warm worker.
    pub async fn shutdown(&self) {
        if let Some(pool) = &self.pool {
            pool.shutdown_all().await;
        }
    }
}

async fn execute_warm(
    pool: &WarmWorkerPool,
    job: &WorkerJobRequest,
    secrets: &[String],
) -> Result<WorkerExecutionOutcome, WorkerError> {
    let key = WorkerKey::new(job.venv_python.clone(), job.tenant_isolation_key.clone());
    let request = job.rpc_request().map_err(|e| e.scrubbed(secrets))?;
    // The outcome is assembled before the pool decides the worker's fate, so a job that
    // exits 0 without a valid result never hands its worker to the next job.
    pool.run_job_then(&key, request, job.timeout, secrets, |out| {
        let resp = out.response;
        let error = if resp.ok {
            None
        } else {
            Some(
                resp.error
                    .unwrap_or_else(|| "worker reported failure".into()),
            )
        };
        let outcome = finish_outcome(
            job,
            RawOutcome {
                engine_used: EngineUsed::WarmPool,
                cold_spawn: out.cold_spawn,
                worker_reused: out.worker_reused,
                worker_pid: Some(out.worker_pid),
                rss_bytes: resp.rss_bytes,
                wall_ms: out.wall_ms,
                returncode: resp.returncode.or(if resp.ok { Some(0) } else { None }),
                raw_result: resp.result,
                error,
                stderr_tail: out.stderr_tail,
            },
            secrets,
        );
        let healthy = outcome.success;
        (outcome, healthy)
    })
    .await
}
