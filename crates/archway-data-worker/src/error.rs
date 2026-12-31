//! Worker error type. Every message is scrubbed of scoped secret values before it is
//! constructed (see [`WorkerError::scrubbed`]).

use archway_data_core::scrub_str;

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    /// The job was rejected before any process was started.
    #[error("invalid worker job: {0}")]
    InvalidJob(String),
    /// The worker process could not be started.
    #[error("worker spawn failed: {0}")]
    Spawn(String),
    /// A freshly spawned warm worker failed its readiness ping.
    #[error("warm worker handshake failed: {0}")]
    Handshake(String),
    /// The job exceeded its hard timeout; the worker was killed.
    #[error("worker job timed out after {seconds:.3}s and was killed")]
    Timeout { seconds: f64 },
    /// The worker produced an invalid, oversized or mismatched frame; it was killed.
    #[error("worker protocol error: {0}")]
    Protocol(String),
    /// The worker process died while serving the job.
    #[error("worker crashed: {0}")]
    Crashed(String),
    /// The pool has been shut down.
    #[error("worker pool is shut down")]
    PoolClosed,
    /// Local I/O failure (result directories, pipes).
    #[error("worker i/o error: {0}")]
    Io(String),
}

impl WorkerError {
    /// True when the job was never handed to a worker, so retrying it on another engine
    /// cannot duplicate side effects.
    pub fn is_pre_dispatch(&self) -> bool {
        matches!(
            self,
            WorkerError::Spawn(_) | WorkerError::Handshake(_) | WorkerError::PoolClosed
        )
    }

    /// Return the same error with every secret value replaced by `[REDACTED]`.
    pub fn scrubbed(self, secrets: &[String]) -> Self {
        let s = |m: String| scrub_str(&m, secrets);
        match self {
            WorkerError::InvalidJob(m) => WorkerError::InvalidJob(s(m)),
            WorkerError::Spawn(m) => WorkerError::Spawn(s(m)),
            WorkerError::Handshake(m) => WorkerError::Handshake(s(m)),
            WorkerError::Protocol(m) => WorkerError::Protocol(s(m)),
            WorkerError::Crashed(m) => WorkerError::Crashed(s(m)),
            WorkerError::Io(m) => WorkerError::Io(s(m)),
            other => other,
        }
    }
}
