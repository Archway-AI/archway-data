//! Warm persistent Python `dlt` worker pool and legacy subprocess fallback.
//!
//! * [`pool`] — [`WarmWorkerPool`]: a `tokio` supervisor of long-lived
//!   `<venv_python> -I -B server.py` processes speaking `archway.worker-rpc/1`, keyed by
//!   `(venv_python, tenant_isolation_key)` so tenants never share a process.
//! * [`subprocess`] — one-shot `python -I -B -m archway_runtime_cli ...` /
//!   `dlt_source` module or script runs producing `archway.worker-result/1`.
//! * [`executor`] — [`WorkerExecutor`], the unified API reporting which engine served a
//!   job (`warm_pool` / `subprocess`), whether the worker was cold-spawned or reused,
//!   peak RSS and wall time.
//!
//! Every child is started with a cleared environment plus an allowlisted baseline, never
//! through a shell, and every error, stderr tail and result is scrubbed of the job's
//! scoped secret values before it leaves this crate.
#![forbid(unsafe_code)]

pub mod env;
pub mod error;
pub mod executor;
pub mod pool;
pub mod protocol;
pub mod result_file;
pub mod subprocess;

mod proc_util;

pub use error::WorkerError;
pub use executor::{
    EngineUsed, JobKind, JobOp, WorkerExecutionOutcome, WorkerExecutor, WorkerJobRequest,
    WorkerMode,
};
pub use pool::{
    MAX_PRELOAD_MODULES, PoolJobOutcome, PoolStats, PrewarmReport, WarmWorkerPool, WorkerKey,
    WorkerPoolConfig, is_valid_preload_module,
};
pub use result_file::{ResultDir, read_result_file};
pub use subprocess::{run_subprocess_job, run_subprocess_worker};
