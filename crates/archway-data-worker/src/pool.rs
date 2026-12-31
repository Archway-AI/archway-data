//! [`WarmWorkerPool`]: supervisor of persistent `archway.worker-rpc/1` Python workers.
//!
//! Workers are keyed by `(venv_python, tenant_isolation_key)`; two tenants never share
//! a process. A worker is killed and discarded on timeout, protocol error, crash, any
//! failed job, `rss_bytes > max_rss_bytes` (after a job, a readiness ping or a preload),
//! `jobs_handled >= max_jobs_per_worker` or after `idle_ttl` without work.
//!
//! # Capacity accounting
//!
//! Every live child of a key holds one *slot*, reserved under the pool mutex **before**
//! the child is spawned and released only after the child has been reaped. A slot covers
//! a worker that is starting (foreground or background replacement), busy, idle or
//! retiring, so `starting + busy + idle + retiring <= max_workers_per_venv` always holds
//! for every key. A recycled worker hands its slot directly to its background replacement
//! (which starts only after the old child is reaped); a checkout that finds no idle
//! worker and no free slot waits until a worker is parked or a slot is released, so it
//! reuses a pending replacement instead of spawning past the cap.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use archway_data_core::{
    WorkerOp, WorkerRpcRequest, WorkerRpcResponse, atomic_write_0600, scrub_str,
    scrub_worker_result_json,
};
use archway_data_manifest::WorkerPoolSpec;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::watch;

use crate::env::warm_spawn_env;
use crate::error::WorkerError;
use crate::proc_util::{
    SharedTail, kill_and_reap, last_chars, shared_tail, spawn_drain, tail_text,
};
use crate::protocol::{LineError, MAX_RPC_LINE_BYTES, read_bounded_line};

/// The bundled zero-dependency worker server.
pub const SERVER_SCRIPT: &str = include_str!("../../../python/archway_data_worker/server.py");

/// Startup environment variable carrying the comma-separated preload allowlist to the
/// Python worker (`server.py` reads it once at startup).
pub const PRELOAD_ALLOWLIST_ENV: &str = "ARCHWAY_WORKER_PRELOAD_ALLOWLIST";

/// Built-in trusted preload allowlist. An entry ending in `_` is a name prefix
/// (`archway_` admits `archway_runtime_cli`); any other entry admits that exact module and
/// its submodules (`dlt` admits `dlt` and `dlt.sources`).
pub const DEFAULT_PRELOAD_ALLOWLIST: &[&str] = &["archway_", "dlt", "duckdb", "json", "decimal"];

const STDERR_TAIL_BYTES: usize = 64 * 1024;
const GRACEFUL_EXIT: Duration = Duration::from_secs(2);

/// Most module names one `preload` request may carry.
pub const MAX_PRELOAD_MODULES: usize = 16;
const MAX_MODULE_NAME_CHARS: usize = 200;
/// Most entries a preload allowlist may carry.
const MAX_ALLOWLIST_ENTRIES: usize = 64;

/// Python 3 keywords; a module path segment may not be one.
const PYTHON_KEYWORDS: &[&str] = &[
    "False", "None", "True", "and", "as", "assert", "async", "await", "break", "class", "continue",
    "def", "del", "elif", "else", "except", "finally", "for", "from", "global", "if", "import",
    "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise", "return", "try", "while",
    "with", "yield",
];

/// Whether `name` is a dotted Python module path the worker will accept for `preload`:
/// ASCII `[A-Za-z_][A-Za-z0-9_]*` segments, no empty, keyword or dunder segments.
/// Mirrors `_valid_module_name` in `server.py`.
pub fn is_valid_preload_module(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_MODULE_NAME_CHARS
        && name.split('.').all(|part| {
            let mut bytes = part.bytes();
            bytes
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
                && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
                && !PYTHON_KEYWORDS.contains(&part)
                && !(part.len() >= 4 && part.starts_with("__") && part.ends_with("__"))
        })
}

/// Whether `allowlist` admits `name`. Mirrors `_module_allowed` in `server.py`.
pub fn is_preload_module_allowed(name: &str, allowlist: &[String]) -> bool {
    allowlist.iter().any(|entry| {
        if entry.ends_with('_') {
            name.starts_with(entry.as_str())
        } else {
            name == entry
                || name
                    .strip_prefix(entry.as_str())
                    .is_some_and(|rest| rest.starts_with('.'))
        }
    })
}

fn validate_preload_modules(modules: &[String], allowlist: &[String]) -> Result<(), WorkerError> {
    if modules.len() > MAX_PRELOAD_MODULES || !modules.iter().all(|m| is_valid_preload_module(m)) {
        return Err(WorkerError::InvalidJob(format!(
            "preload takes at most {MAX_PRELOAD_MODULES} dotted Python module names"
        )));
    }
    if !modules
        .iter()
        .all(|m| is_preload_module_allowed(m, allowlist))
    {
        return Err(WorkerError::InvalidJob(
            "preload module is not in the trusted preload allowlist".into(),
        ));
    }
    Ok(())
}

/// Map any preload/prewarm failure to a fixed diagnostic: a crashing or misbehaving
/// import may have written arbitrary text (including credentials or native tracebacks)
/// to stderr or into its frame, and none of it may reach the prewarm caller.
fn preload_error(error: WorkerError) -> WorkerError {
    match error {
        WorkerError::Crashed(_) => WorkerError::Crashed("warm worker exited during preload".into()),
        WorkerError::Handshake(_) => {
            WorkerError::Handshake("warm worker failed its readiness ping".into())
        }
        WorkerError::Protocol(_) => WorkerError::Protocol(
            "warm worker refused the preload or returned an invalid preload frame".into(),
        ),
        WorkerError::Io(_) => WorkerError::Io("warm worker i/o failed during preload".into()),
        other @ (WorkerError::InvalidJob(_)
        | WorkerError::Spawn(_)
        | WorkerError::Timeout { .. }
        | WorkerError::PoolClosed) => other,
    }
}

/// Pool limits.
#[derive(Debug, Clone)]
pub struct WorkerPoolConfig {
    /// Live workers (starting + busy + idle + retiring) per `(venv_python, tenant)` key.
    pub max_workers_per_venv: usize,
    /// Recycle a worker whose reported peak RSS exceeds this (checked after every job and
    /// after the readiness ping / preload of a worker about to be parked idle).
    pub max_rss_bytes: u64,
    /// Recycle a worker once it has served this many jobs.
    pub max_jobs_per_worker: u64,
    /// Discard idle workers older than this.
    pub idle_ttl: Duration,
    /// Override the bundled server script.
    pub warm_worker_script: Option<PathBuf>,
    /// Spawn + readiness-ping budget (also bounds a `preload`).
    pub spawn_timeout: Duration,
    /// When a worker is recycled for reaching `max_jobs_per_worker` or exceeding
    /// `max_rss_bytes`, spawn (and preload) a replacement in the background so the next
    /// job does not pay a cold start. The replacement inherits the recycled worker's
    /// capacity slot and starts only after the old child is reaped. Default `false`.
    pub replenish_on_recycle: bool,
    /// Trusted modules `prewarm` may import, enforced here and (via
    /// [`PRELOAD_ALLOWLIST_ENV`]) again inside the worker. An entry ending in `_` is a
    /// name prefix; any other entry admits that module and its submodules. Default
    /// [`DEFAULT_PRELOAD_ALLOWLIST`].
    pub allowed_preload_modules: Vec<String>,
}

impl Default for WorkerPoolConfig {
    fn default() -> Self {
        WorkerPoolConfig {
            max_workers_per_venv: 4,
            max_rss_bytes: 512 * 1024 * 1024,
            max_jobs_per_worker: 100,
            idle_ttl: Duration::from_secs(300),
            warm_worker_script: None,
            spawn_timeout: Duration::from_secs(30),
            replenish_on_recycle: false,
            allowed_preload_modules: DEFAULT_PRELOAD_ALLOWLIST
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
        }
    }
}

impl WorkerPoolConfig {
    /// Apply the validated manifest limits using `StoreManifest::recommended_idle_ttl_seconds`.
    /// The caller decides which keys to prewarm when `prewarm_on_start` is set.
    pub fn from_manifest_spec(spec: &WorkerPoolSpec, schedule_ttl_secs: u64) -> Self {
        let defaults = Self::default();
        Self {
            idle_ttl: Duration::from_secs(spec.idle_ttl_seconds.unwrap_or(schedule_ttl_secs)),
            max_workers_per_venv: spec
                .max_workers_per_venv
                .unwrap_or(defaults.max_workers_per_venv),
            max_rss_bytes: spec
                .max_rss_mb
                .map_or(defaults.max_rss_bytes, |mb| mb * 1024 * 1024),
            max_jobs_per_worker: spec
                .max_jobs_per_worker
                .unwrap_or(defaults.max_jobs_per_worker),
            replenish_on_recycle: spec
                .replenish_on_recycle
                .unwrap_or(defaults.replenish_on_recycle),
            ..defaults
        }
    }
}

/// Pool key: interpreter plus tenant isolation boundary.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WorkerKey {
    pub venv_python: PathBuf,
    pub tenant_isolation_key: String,
}

impl WorkerKey {
    pub fn new(venv_python: impl Into<PathBuf>, tenant_isolation_key: impl Into<String>) -> Self {
        WorkerKey {
            venv_python: venv_python.into(),
            tenant_isolation_key: tenant_isolation_key.into(),
        }
    }
}

/// What one pooled job produced.
#[derive(Debug, Clone)]
pub struct PoolJobOutcome {
    /// The worker's response (already secret-scrubbed).
    pub response: WorkerRpcResponse,
    /// OS pid of the worker that served the job.
    pub worker_pid: u32,
    /// A new worker was spawned for this job.
    pub cold_spawn: bool,
    /// An existing warm worker served this job.
    pub worker_reused: bool,
    /// Jobs this worker has served, including this one.
    pub jobs_handled: u64,
    /// Pool policy discards the worker after this job (failed response, RSS or job
    /// cap). [`WarmWorkerPool::run_job_then`] may also discard it on a failed outcome.
    pub recycled: bool,
    /// Spawn + readiness ping time when `cold_spawn`.
    pub spawn_ms: Option<u64>,
    /// Wall time of the whole call (including any spawn).
    pub wall_ms: u64,
    /// Scrubbed tail of the worker's stderr.
    pub stderr_tail: String,
}

/// What [`WarmWorkerPool::prewarm`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrewarmReport {
    /// OS pid of the warm worker (idle in the pool when `retained`).
    pub worker_pid: u32,
    /// A new worker was spawned (otherwise an idle one was reused).
    pub cold_spawn: bool,
    /// Spawn + readiness ping time when `cold_spawn`.
    pub spawn_ms: Option<u64>,
    /// Modules now in the worker's `sys.modules`.
    pub loaded: Vec<String>,
    /// Requested modules that are not installed.
    pub missing: Vec<String>,
    /// Requested modules whose import raised (detail is never returned).
    pub failed: Vec<String>,
    /// Wall time of the whole call.
    pub wall_ms: u64,
    /// The worker was parked idle. `false` when its RSS after preload exceeded
    /// `max_rss_bytes`, in which case it was retired instead of cached.
    pub retained: bool,
}

/// Lifetime job outcomes and current capacity across all keys. Only completed
/// run/probe responses count toward reuse and cold starts, excluding prewarms.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct PoolStats {
    pub jobs_served: u64,
    pub workers_reused: u64,
    pub cold_spawns: u64,
    pub recycles_rss: u64,
    pub recycles_max_jobs: u64,
    pub recycles_idle: u64,
    /// Non-idle slots, including workers starting up or being reaped.
    pub active_workers: usize,
    pub idle_workers: usize,
}

/// Capacity accounting snapshot for one key (see the module docs).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolKeyStats {
    /// Idle workers parked for the key.
    pub idle: usize,
    /// Reserved slots: starting + busy + idle + retiring children.
    pub live: usize,
    /// Highest `live` ever observed for the key.
    pub peak_live: usize,
}

/// One reserved unit of per-key capacity. Released (and waiters woken) on drop, which
/// for a worker happens only after its child has been reaped.
struct Slot {
    state: Weak<Mutex<PoolState>>,
    key: WorkerKey,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let Some(state) = self.state.upgrade() else {
            return;
        };
        let mut state = lock_state(&state);
        if let Some(ks) = state.keys.get_mut(&self.key) {
            ks.live = ks.live.saturating_sub(1);
            ks.wake();
        }
        state.notify_progress();
    }
}

struct WarmWorker {
    child: Child,
    pid: u32,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr_tail: SharedTail,
    jobs_handled: u64,
    next_id: u64,
    last_used: Instant,
    /// Peak RSS the worker reported in its latest frame.
    last_rss: Option<u64>,
    /// Capacity slot; dropped together with the reaped worker.
    slot: Option<Slot>,
}

impl WarmWorker {
    async fn roundtrip(
        &mut self,
        mut request: WorkerRpcRequest,
    ) -> Result<WorkerRpcResponse, WorkerError> {
        self.next_id += 1;
        request.id = self.next_id;
        let line = serde_json::to_vec(&request)
            .map_err(|e| WorkerError::InvalidJob(format!("cannot encode request: {e}")))?;
        let raw = self.exchange(line).await?;
        let response = Self::parse_response(&raw, request.id)?;
        self.last_rss = response.rss_bytes;
        Ok(response)
    }

    /// `preload` is not a [`WorkerOp`] in the frozen core contract, so it is framed here.
    async fn preload(
        &mut self,
        modules: &[String],
    ) -> Result<(Vec<String>, Vec<String>, Vec<String>), WorkerError> {
        self.next_id += 1;
        let id = self.next_id;
        let frame = serde_json::json!({
            "id": id,
            "schema": archway_data_core::WORKER_RPC_SCHEMA,
            "op": "preload",
            "modules": modules,
        });
        let line = serde_json::to_vec(&frame)
            .map_err(|e| WorkerError::InvalidJob(format!("cannot encode request: {e}")))?;
        let raw = self.exchange(line).await?;
        let response = Self::parse_response(&raw, id)?;
        self.last_rss = response.rss_bytes;
        if !response.ok {
            return Err(WorkerError::Protocol("preload refused".into()));
        }
        let value: serde_json::Value = serde_json::from_slice(&raw)
            .map_err(|_| WorkerError::Protocol("invalid preload frame".into()))?;
        let names = |key: &str| -> Result<Vec<String>, WorkerError> {
            let list: Vec<String> = serde_json::from_value(value[key].clone())
                .map_err(|_| WorkerError::Protocol(format!("preload frame lacks {key}")))?;
            // Only echo names that were requested; never surface anything else.
            if list.iter().any(|n| !modules.contains(n)) {
                return Err(WorkerError::Protocol(
                    "preload frame names an unrequested module".into(),
                ));
            }
            Ok(list)
        };
        Ok((names("loaded")?, names("missing")?, names("failed")?))
    }

    async fn exchange(&mut self, mut line: Vec<u8>) -> Result<Vec<u8>, WorkerError> {
        // Only this job's stderr may be reported with this job (scrubbed with its secrets).
        if let Ok(mut t) = self.stderr_tail.lock() {
            t.clear();
        }
        if line.len() >= MAX_RPC_LINE_BYTES {
            return Err(WorkerError::InvalidJob(
                "request frame exceeds the 4 MiB limit".into(),
            ));
        }
        line.push(b'\n');
        if let Err(e) = self.stdin.write_all(&line).await {
            return Err(self.crashed(format!("cannot write request: {e}")).await);
        }
        if let Err(e) = self.stdin.flush().await {
            return Err(self.crashed(format!("cannot flush request: {e}")).await);
        }
        match read_bounded_line(&mut self.stdout, MAX_RPC_LINE_BYTES).await {
            Ok(raw) => Ok(raw),
            Err(LineError::Eof) => Err(self.crashed("worker closed its stdout".into()).await),
            Err(LineError::TooLong) => Err(WorkerError::Protocol(
                "response frame exceeds the 4 MiB limit".into(),
            )),
            Err(LineError::Io(e)) => {
                Err(WorkerError::Protocol(format!("cannot read response: {e}")))
            }
        }
    }

    fn parse_response(raw: &[u8], id: u64) -> Result<WorkerRpcResponse, WorkerError> {
        let response: WorkerRpcResponse = serde_json::from_slice(raw).map_err(|e| {
            WorkerError::Protocol(format!("response is not a valid worker-rpc frame: {e}"))
        })?;
        response
            .validate()
            .map_err(|e| WorkerError::Protocol(e.to_string()))?;
        if response.id != id {
            return Err(WorkerError::Protocol(format!(
                "response id {} does not match request id {}",
                response.id, id
            )));
        }
        Ok(response)
    }

    async fn crashed(&mut self, what: String) -> WorkerError {
        let status = tokio::time::timeout(GRACEFUL_EXIT, self.child.wait()).await;
        let status = match status {
            Ok(Ok(s)) => s.to_string(),
            _ => "still running".to_string(),
        };
        tokio::task::yield_now().await;
        let tail = tail_text(&self.stderr_tail);
        let tail = last_chars(tail.trim(), 4096);
        WorkerError::Crashed(format!(
            "{what} ({status}){}",
            if tail.is_empty() {
                String::new()
            } else {
                format!(": {tail}")
            }
        ))
    }

    fn should_reap(&mut self, ttl: Duration, expired: &mut u64) -> bool {
        if !matches!(self.child.try_wait(), Ok(None)) {
            return true;
        }
        if self.last_used.elapsed() <= ttl {
            return false;
        }
        *expired += 1;
        true
    }

    fn over_rss(&self, max_rss_bytes: u64) -> bool {
        self.last_rss.is_some_and(|rss| rss > max_rss_bytes)
    }

    /// Ask the worker to exit, kill it after [`GRACEFUL_EXIT`], reap it, then release its
    /// slot (by dropping `self`).
    async fn terminate(mut self) {
        let mut frame = serde_json::to_vec(&WorkerRpcRequest::new(u64::MAX, WorkerOp::Shutdown))
            .unwrap_or_default();
        frame.push(b'\n');
        let graceful = async {
            self.stdin.write_all(&frame).await.ok()?;
            self.stdin.flush().await.ok()?;
            self.child.wait().await.ok()
        };
        if tokio::time::timeout(GRACEFUL_EXIT, graceful)
            .await
            .ok()
            .flatten()
            .is_none()
        {
            kill_and_reap(&mut self.child).await;
        }
    }

    /// Kill and reap the child, then release its slot (by dropping `self`).
    async fn kill(mut self) {
        kill_and_reap(&mut self.child).await;
    }
}

struct KeyState {
    idle: Vec<WarmWorker>,
    /// Reserved slots: starting + busy + idle + retiring.
    live: usize,
    peak_live: usize,
    /// Bumped whenever a slot is released or a worker is parked; checkouts waiting for
    /// capacity subscribe under the pool mutex, so no wake-up is ever lost.
    changed: watch::Sender<u64>,
}

impl KeyState {
    fn new() -> Self {
        KeyState {
            idle: Vec::new(),
            live: 0,
            peak_live: 0,
            changed: watch::Sender::new(0),
        }
    }

    fn wake(&self) {
        self.changed.send_modify(|v| *v = v.wrapping_add(1));
    }
}

struct PoolState {
    keys: HashMap<WorkerKey, KeyState>,
    counters: PoolStats,
    /// Modules [`WarmWorkerPool::prewarm`] preloaded per key; replacements preload them too.
    preload: HashMap<WorkerKey, Vec<String>>,
    /// Background tasks (replacements and retirements) registered but not yet finished.
    /// Incremented under this mutex **before** the task is spawned and decremented by its
    /// [`BackgroundGuard`] only after every child it owns has been reaped, so no waiter
    /// can observe zero while a background child is alive.
    in_flight_background: usize,
    /// Carries `in_flight_background`; notified on every background completion and every
    /// slot release, so drain waiters subscribed under this mutex never miss a wake-up.
    progress: watch::Sender<usize>,
    /// Set by [`WarmWorkerPool::shutdown_all`]: no new checkouts, parks or replacements.
    closed: bool,
}

impl Default for PoolState {
    fn default() -> Self {
        PoolState {
            keys: HashMap::new(),
            counters: PoolStats::default(),
            preload: HashMap::new(),
            in_flight_background: 0,
            progress: watch::Sender::new(0),
            closed: false,
        }
    }
}

impl PoolState {
    fn notify_progress(&self) {
        let n = self.in_flight_background;
        self.progress.send_modify(|v| *v = n);
    }

    /// Register one background task. Must be called under the pool mutex before the
    /// task is spawned.
    fn begin_background(&mut self, shared: &Arc<Mutex<PoolState>>) -> BackgroundGuard {
        self.in_flight_background += 1;
        self.notify_progress();
        BackgroundGuard {
            state: Arc::clone(shared),
        }
    }

    fn drained(&self) -> bool {
        self.in_flight_background == 0 && self.keys.values().all(|k| k.live == 0)
    }
}

/// Keeps one background task counted in `in_flight_background`; dropped only once the
/// task has finished (and so reaped its children), or when it panics or is cancelled.
struct BackgroundGuard {
    state: Arc<Mutex<PoolState>>,
}

impl Drop for BackgroundGuard {
    fn drop(&mut self) {
        let mut state = lock_state(&self.state);
        state.in_flight_background = state.in_flight_background.saturating_sub(1);
        state.notify_progress();
    }
}

/// Spawn a background task already registered by `guard`. The guard is released only
/// after `task` has run to completion.
fn spawn_tracked(
    guard: BackgroundGuard,
    task: impl std::future::Future<Output = ()> + Send + 'static,
) {
    tokio::spawn(async move {
        task.await;
        drop(guard);
    });
}

fn lock_state(state: &Mutex<PoolState>) -> std::sync::MutexGuard<'_, PoolState> {
    state.lock().unwrap_or_else(|p| p.into_inner())
}

/// Park `worker` idle for `key`, or hand it back when the pool is closed.
fn park(state: &Mutex<PoolState>, key: &WorkerKey, worker: WarmWorker) -> Option<WarmWorker> {
    let mut state = lock_state(state);
    if state.closed {
        return Some(worker);
    }
    let ks = state.keys.entry(key.clone()).or_insert_with(KeyState::new);
    ks.idle.push(worker);
    ks.wake();
    None
}

/// Register (under the pool mutex) and then spawn a background task so
/// [`WarmWorkerPool::settle_background`] and [`WarmWorkerPool::shutdown_all`] wait for it.
/// Retirements are registered even after close: they only reap an existing child.
fn track(
    state: &Arc<Mutex<PoolState>>,
    task: impl std::future::Future<Output = ()> + Send + 'static,
) {
    let guard = lock_state(state).begin_background(state);
    spawn_tracked(guard, task);
}

enum Checkout {
    Idle(Box<WarmWorker>),
    Reserved(Slot),
}

/// The warm worker supervisor. Cheap to share behind an `Arc`.
pub struct WarmWorkerPool {
    config: WorkerPoolConfig,
    script_path: PathBuf,
    _script_dir: Option<Arc<tempfile::TempDir>>,
    state: Arc<Mutex<PoolState>>,
}

impl std::fmt::Debug for WarmWorkerPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WarmWorkerPool")
            .field("config", &self.config)
            .field("script_path", &self.script_path)
            .finish()
    }
}

/// Everything a worker spawn needs, cloneable into background tasks.
#[derive(Clone)]
struct SpawnSpec {
    script_path: PathBuf,
    _script_dir: Option<Arc<tempfile::TempDir>>,
    spawn_timeout: Duration,
    allowlist_env: String,
}

impl WarmWorkerPool {
    /// Create a pool. Without `warm_worker_script`, the bundled server is written to a
    /// private `0700` temp directory as an owner-only `0600` file.
    pub fn new(config: WorkerPoolConfig) -> Result<Self, WorkerError> {
        if config.max_workers_per_venv == 0 || config.max_jobs_per_worker == 0 {
            return Err(WorkerError::InvalidJob(
                "max_workers_per_venv and max_jobs_per_worker must be >= 1".into(),
            ));
        }
        if config.allowed_preload_modules.len() > MAX_ALLOWLIST_ENTRIES
            || !config
                .allowed_preload_modules
                .iter()
                .all(|m| is_valid_preload_module(m))
        {
            return Err(WorkerError::InvalidJob(format!(
                "allowed_preload_modules takes at most {MAX_ALLOWLIST_ENTRIES} dotted Python module names or name prefixes"
            )));
        }
        let (script_path, script_dir) = match &config.warm_worker_script {
            Some(p) => {
                archway_data_core::refuse_symlink(p)
                    .map_err(|e| WorkerError::InvalidJob(e.to_string()))?;
                if !p.is_file() {
                    return Err(WorkerError::InvalidJob(format!(
                        "warm worker script not found: {}",
                        p.display()
                    )));
                }
                (p.clone(), None)
            }
            None => {
                let dir = tempfile::Builder::new()
                    .prefix("archway-data-worker-")
                    .tempdir()
                    .map_err(|e| {
                        WorkerError::Io(format!("cannot create worker script directory: {e}"))
                    })?;
                let path = dir.path().join("archway_data_worker_server.py");
                atomic_write_0600(&path, SERVER_SCRIPT.as_bytes())
                    .map_err(|e| WorkerError::Io(e.to_string()))?;
                (path, Some(Arc::new(dir)))
            }
        };
        Ok(WarmWorkerPool {
            config,
            script_path,
            _script_dir: script_dir,
            state: Arc::new(Mutex::new(PoolState::default())),
        })
    }

    pub fn config(&self) -> &WorkerPoolConfig {
        &self.config
    }

    /// Path of the server script workers run.
    pub fn script_path(&self) -> &Path {
        &self.script_path
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PoolState> {
        lock_state(&self.state)
    }

    fn spawn_spec(&self) -> SpawnSpec {
        SpawnSpec {
            script_path: self.script_path.clone(),
            _script_dir: self._script_dir.clone(),
            spawn_timeout: self.config.spawn_timeout,
            allowlist_env: self.config.allowed_preload_modules.join(","),
        }
    }

    /// Number of idle warm workers for `key`.
    pub fn idle_workers(&self, key: &WorkerKey) -> usize {
        self.lock().keys.get(key).map_or(0, |k| k.idle.len())
    }

    /// Snapshot the counters and capacity under the same lock used by checkout.
    pub fn stats(&self) -> PoolStats {
        let state = self.lock();
        let mut stats = state.counters;
        for key in state.keys.values() {
            stats.idle_workers += key.idle.len();
            stats.active_workers += key.live.saturating_sub(key.idle.len());
        }
        stats
    }

    /// Pids of idle warm workers for `key`.
    pub fn idle_pids(&self, key: &WorkerKey) -> Vec<u32> {
        self.lock()
            .keys
            .get(key)
            .map(|k| k.idle.iter().map(|w| w.pid).collect())
            .unwrap_or_default()
    }

    /// Capacity accounting for `key` (idle, live and peak live children).
    pub fn key_stats(&self, key: &WorkerKey) -> PoolKeyStats {
        self.lock()
            .keys
            .get(key)
            .map(|k| PoolKeyStats {
                idle: k.idle.len(),
                live: k.live,
                peak_live: k.peak_live,
            })
            .unwrap_or_default()
    }

    /// Take a usable idle worker for `key`, or reserve a free slot, or wait until one of
    /// the two becomes available. Stale idle workers are reaped on the way.
    async fn checkout(&self, key: &WorkerKey) -> Result<Checkout, WorkerError> {
        let cap = self.config.max_workers_per_venv;
        let ttl = self.config.idle_ttl;
        loop {
            let (stale, found, mut changed) = {
                let mut state = self.lock();
                if state.closed {
                    return Err(WorkerError::PoolClosed);
                }
                let ks = state.keys.entry(key.clone()).or_insert_with(KeyState::new);
                let mut stale = Vec::new();
                let mut expired = 0;
                let mut found = None;
                while let Some(mut w) = ks.idle.pop() {
                    if w.should_reap(ttl, &mut expired) {
                        stale.push(w);
                    } else {
                        found = Some(Checkout::Idle(Box::new(w)));
                        break;
                    }
                }
                if found.is_none() && stale.is_empty() && ks.live < cap {
                    ks.live += 1;
                    ks.peak_live = ks.peak_live.max(ks.live);
                    found = Some(Checkout::Reserved(Slot {
                        state: Arc::downgrade(&self.state),
                        key: key.clone(),
                    }));
                }
                let changed = ks.changed.subscribe();
                state.counters.recycles_idle += expired;
                (stale, found, changed)
            };
            let reaped = !stale.is_empty();
            for w in stale {
                w.kill().await;
            }
            if let Some(found) = found {
                return Ok(found);
            }
            if reaped {
                // Reaping released slots; re-check before waiting.
                continue;
            }
            // Subscribed under the mutex: any release or park since then wakes us.
            if changed.changed().await.is_err() {
                return Err(WorkerError::PoolClosed);
            }
        }
    }

    /// Resolve a checkout to a worker, spawning into the reserved slot if needed.
    async fn obtain(
        &self,
        key: &WorkerKey,
    ) -> Result<(WarmWorker, bool, Option<u64>), WorkerError> {
        match self.checkout(key).await? {
            Checkout::Idle(w) => Ok((*w, false, None)),
            Checkout::Reserved(slot) => {
                let t0 = Instant::now();
                // On error or cancellation the slot drops here and is released.
                let mut w = spawn_worker(&self.spawn_spec(), key).await?;
                w.slot = Some(slot);
                Ok((w, true, Some(t0.elapsed().as_millis() as u64)))
            }
        }
    }

    /// Retire `worker` in the background (tracked until reaped).
    fn retire(&self, worker: WarmWorker) {
        track(&self.state, worker.terminate());
    }

    /// Spawn (or reuse) a warm worker for `key`, import `preload_modules` into it and park
    /// it idle, so the first job for `key` skips interpreter and import cold start.
    ///
    /// Module names must be dotted Python identifiers ([`is_valid_preload_module`]), at
    /// most [`MAX_PRELOAD_MODULES`], each admitted by
    /// [`WorkerPoolConfig::allowed_preload_modules`]. Imports run under the worker's
    /// baseline environment (never job credentials). Absent or failing modules are
    /// reported by name only and do not fail the call; a protocol error, crash or timeout
    /// discards the worker and returns a fixed diagnostic (never worker stderr). A worker
    /// whose RSS after preload exceeds `max_rss_bytes` is retired (`retained == false`).
    pub async fn prewarm(
        &self,
        key: &WorkerKey,
        preload_modules: &[String],
    ) -> Result<PrewarmReport, WorkerError> {
        validate_preload_modules(preload_modules, &self.config.allowed_preload_modules)?;
        let started = Instant::now();
        let (mut worker, cold_spawn, spawn_ms) = self.obtain(key).await.map_err(preload_error)?;
        let (loaded, missing, failed) = if preload_modules.is_empty() {
            Default::default()
        } else {
            let timeout = self.config.spawn_timeout;
            match tokio::time::timeout(timeout, worker.preload(preload_modules)).await {
                Ok(Ok(names)) => names,
                Ok(Err(e)) => {
                    worker.kill().await;
                    return Err(preload_error(e));
                }
                Err(_) => {
                    worker.kill().await;
                    return Err(WorkerError::Timeout {
                        seconds: timeout.as_secs_f64(),
                    });
                }
            }
        };
        worker.last_used = Instant::now();
        let worker_pid = worker.pid;
        {
            let mut state = self.lock();
            if !state.closed {
                let remembered = state.preload.entry(key.clone()).or_default();
                for module in preload_modules {
                    if !remembered.contains(module) && remembered.len() < MAX_PRELOAD_MODULES {
                        remembered.push(module.clone());
                    }
                }
            }
        }
        let retained = !worker.over_rss(self.config.max_rss_bytes);
        if !retained {
            self.lock().counters.recycles_rss += 1;
            self.retire(worker);
        } else if let Some(worker) = park(&self.state, key, worker) {
            worker.terminate().await;
            return Err(WorkerError::PoolClosed);
        }
        Ok(PrewarmReport {
            worker_pid,
            cold_spawn,
            spawn_ms,
            loaded,
            missing,
            failed,
            wall_ms: started.elapsed().as_millis() as u64,
            retained,
        })
    }

    /// Retire `worker` and start its background replacement, which inherits the retiring
    /// worker's slot and spawns only once the old child has been reaped.
    fn retire_and_replenish(&self, key: &WorkerKey, mut worker: WarmWorker) {
        // Registration and the `closed` check share one critical section, so a
        // replacement is never registered after `shutdown_all` has closed the pool.
        let (modules, guard) = {
            let mut state = self.lock();
            if state.closed {
                drop(state);
                self.retire(worker);
                return;
            }
            let modules = state.preload.get(key).cloned().unwrap_or_default();
            (modules, state.begin_background(&self.state))
        };
        let slot = worker.slot.take();
        let shared = Arc::clone(&self.state);
        let spec = self.spawn_spec();
        let max_rss = self.config.max_rss_bytes;
        let key = key.clone();
        spawn_tracked(guard, async move {
            worker.terminate().await;
            if lock_state(&shared).closed {
                return;
            }
            let Ok(mut replacement) = spawn_worker(&spec, &key).await else {
                return;
            };
            replacement.slot = slot;
            if !modules.is_empty()
                && !matches!(
                    tokio::time::timeout(spec.spawn_timeout, replacement.preload(&modules)).await,
                    Ok(Ok(_))
                )
            {
                replacement.kill().await;
                return;
            }
            if replacement.over_rss(max_rss) {
                lock_state(&shared).counters.recycles_rss += 1;
                replacement.terminate().await;
                return;
            }
            replacement.last_used = Instant::now();
            if let Some(surplus) = park(&shared, &key, replacement) {
                surplus.terminate().await;
            }
        });
    }

    /// Wait for every in-flight background replacement and retirement to finish (and
    /// reap its children). Concurrent callers all wait on the same shared count, and
    /// cancelling one waiter never hides the work from the others.
    pub async fn settle_background(&self) {
        self.wait_until(|s| s.in_flight_background == 0).await;
    }

    /// Wait until `done` holds. Subscribing under the pool mutex means every later change
    /// (background completion or slot release) wakes us.
    async fn wait_until(&self, done: impl Fn(&PoolState) -> bool) {
        loop {
            let mut progress = {
                let state = self.lock();
                if done(&state) {
                    return;
                }
                state.progress.subscribe()
            };
            if progress.changed().await.is_err() {
                return;
            }
        }
    }

    /// Run one `run`/`probe` request on a warm worker for `key` with a hard `timeout`.
    /// `secrets` are scrubbed from the response, stderr tail and every error.
    pub async fn run_job(
        &self,
        key: &WorkerKey,
        request: WorkerRpcRequest,
        timeout: Duration,
        secrets: &[String],
    ) -> Result<PoolJobOutcome, WorkerError> {
        self.run_job_then(key, request, timeout, secrets, |out| (out, true))
            .await
    }

    /// Like [`run_job`](Self::run_job), but `finish` turns the outcome into the caller's
    /// value and reports whether the job succeeded *before* the worker is released. A
    /// worker whose job `finish` judges unsuccessful is discarded, never returned to the
    /// idle pool, so the next job for `key` gets a fresh process.
    pub async fn run_job_then<T>(
        &self,
        key: &WorkerKey,
        request: WorkerRpcRequest,
        timeout: Duration,
        secrets: &[String],
        finish: impl FnOnce(PoolJobOutcome) -> (T, bool),
    ) -> Result<T, WorkerError> {
        self.run_job_inner(key, request, timeout, secrets, finish)
            .await
            .map_err(|e| e.scrubbed(secrets))
    }

    async fn run_job_inner<T>(
        &self,
        key: &WorkerKey,
        mut request: WorkerRpcRequest,
        timeout: Duration,
        secrets: &[String],
        finish: impl FnOnce(PoolJobOutcome) -> (T, bool),
    ) -> Result<T, WorkerError> {
        if !matches!(request.op, WorkerOp::Run | WorkerOp::Probe) {
            return Err(WorkerError::InvalidJob(
                "only run/probe requests are pooled".into(),
            ));
        }
        request
            .validate()
            .map_err(|e| WorkerError::InvalidJob(e.to_string()))?;
        request.timeout_seconds = Some(timeout.as_secs_f64().ceil() as u64);
        let started = Instant::now();
        let (mut worker, cold_spawn, spawn_ms) = self.obtain(key).await?;

        let result = tokio::time::timeout(timeout, worker.roundtrip(request)).await;
        let mut response = match result {
            Err(_) => {
                worker.kill().await;
                return Err(WorkerError::Timeout {
                    seconds: timeout.as_secs_f64(),
                });
            }
            Ok(Err(e)) => {
                worker.kill().await;
                return Err(e);
            }
            Ok(Ok(resp)) => resp,
        };
        worker.jobs_handled += 1;
        worker.last_used = Instant::now();
        if let Some(err) = response.error.take() {
            response.error = Some(scrub_str(&err, secrets));
        }
        // `roundtrip` already validated the frame; redact the result without touching its
        // protocol keys, `schema`, or recognised `status` / `diagnostic_code` literals
        // (unrecognised free text in those fields is scrubbed).
        if let Some(result) = response.result.as_mut() {
            scrub_worker_result_json(result, secrets);
        }
        let over_rss = worker.over_rss(self.config.max_rss_bytes);
        let at_job_cap = worker.jobs_handled >= self.config.max_jobs_per_worker;
        {
            let mut state = self.lock();
            let stats = &mut state.counters;
            stats.jobs_served += 1;
            if cold_spawn {
                stats.cold_spawns += 1;
            } else {
                stats.workers_reused += 1;
            }
            if over_rss {
                stats.recycles_rss += 1;
            } else if at_job_cap {
                stats.recycles_max_jobs += 1;
            }
        }
        let recycled = !response.ok || over_rss || at_job_cap;
        let healthy = response.ok;
        let outcome = PoolJobOutcome {
            worker_pid: worker.pid,
            cold_spawn,
            worker_reused: !cold_spawn,
            jobs_handled: worker.jobs_handled,
            recycled,
            spawn_ms,
            wall_ms: started.elapsed().as_millis() as u64,
            stderr_tail: scrub_str(&tail_text(&worker.stderr_tail), secrets),
            response,
        };
        let (value, succeeded) = finish(outcome);
        if recycled || !succeeded {
            // Only a healthy worker retired by policy is replaced; failures are not.
            if self.config.replenish_on_recycle && healthy && succeeded && (over_rss || at_job_cap)
            {
                self.retire_and_replenish(key, worker);
            } else {
                self.retire(worker);
            }
        } else if let Some(worker) = park(&self.state, key, worker) {
            self.retire(worker);
        }
        Ok(value)
    }

    /// Discard idle workers past `idle_ttl` (or already dead). Returns how many.
    pub async fn reap_idle(&self) -> usize {
        let ttl = self.config.idle_ttl;
        let stale: Vec<WarmWorker> = {
            let mut state = self.lock();
            let mut stale = Vec::new();
            let mut expired = 0;
            for ks in state.keys.values_mut() {
                stale.extend(ks.idle.extract_if(.., |w| w.should_reap(ttl, &mut expired)));
            }
            state.counters.recycles_idle += expired;
            stale
        };
        let n = stale.len();
        for w in stale {
            w.kill().await;
        }
        n
    }

    /// Close the pool: send `shutdown` to every idle worker and reap it (killing any that
    /// do not exit within 2 s), then wait until no background replacement or retirement
    /// is in flight and every slot of every key has been released, i.e. every child the
    /// pool ever started has been reaped. Busy workers are retired when their job
    /// returns (bounded by the job timeout), and `shutdown_all` waits for that too.
    pub async fn shutdown_all(&self) {
        let workers: Vec<WarmWorker> = {
            let mut state = self.lock();
            state.closed = true;
            let mut workers = Vec::new();
            for ks in state.keys.values_mut() {
                workers.append(&mut ks.idle);
                // Waiting checkouts observe `closed` and fail with `PoolClosed`.
                ks.wake();
            }
            workers
        };
        // Tracked like any retirement, so a cancelled `shutdown_all` still leaves the
        // reaping visible to every other drain waiter.
        for w in workers {
            self.retire(w);
        }
        // In-flight replacements observe `closed` and terminate their own worker; busy
        // workers are retired (tracked) once their job returns.
        self.wait_until(PoolState::drained).await;
    }
}

async fn spawn_worker(spec: &SpawnSpec, key: &WorkerKey) -> Result<WarmWorker, WorkerError> {
    let mut cmd = Command::new(&key.venv_python);
    cmd.arg("-I")
        .arg("-B")
        .arg(&spec.script_path)
        .env_clear()
        .envs(warm_spawn_env())
        .env(PRELOAD_ALLOWLIST_ENV, &spec.allowlist_env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .process_group(0);
    let mut child = cmd.spawn().map_err(|e| {
        WorkerError::Spawn(format!("cannot start {}: {e}", key.venv_python.display()))
    })?;
    let pid = child
        .id()
        .ok_or_else(|| WorkerError::Spawn("worker exited immediately".into()))?;
    let (Some(stdin), Some(stdout), Some(stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        kill_and_reap(&mut child).await;
        return Err(WorkerError::Spawn("worker pipes unavailable".into()));
    };
    let stderr_tail = shared_tail(STDERR_TAIL_BYTES);
    spawn_drain(stderr, stderr_tail.clone());
    let mut worker = WarmWorker {
        child,
        pid,
        stdin,
        stdout: BufReader::new(stdout),
        stderr_tail,
        jobs_handled: 0,
        next_id: 0,
        last_used: Instant::now(),
        last_rss: None,
        slot: None,
    };
    let ping = tokio::time::timeout(
        spec.spawn_timeout,
        worker.roundtrip(WorkerRpcRequest::new(0, WorkerOp::Ping)),
    )
    .await;
    match ping {
        Ok(Ok(resp)) if resp.ok => Ok(worker),
        Ok(Ok(resp)) => {
            worker.kill().await;
            Err(WorkerError::Handshake(
                resp.error.unwrap_or_else(|| "ping refused".into()),
            ))
        }
        Ok(Err(e)) => {
            worker.kill().await;
            Err(WorkerError::Handshake(e.to_string()))
        }
        Err(_) => {
            worker.kill().await;
            Err(WorkerError::Handshake("readiness ping timed out".into()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn allowlist_matches_prefixes_exact_names_and_submodules() {
        let default = WorkerPoolConfig::default().allowed_preload_modules;
        for ok in [
            "archway_runtime_cli",
            "archway_x.y",
            "dlt",
            "dlt.sources.helpers",
            "duckdb",
            "json",
            "decimal",
        ] {
            assert!(is_preload_module_allowed(ok, &default), "{ok}");
        }
        for bad in [
            "dltx",
            "duckdb_evil",
            "jsonpickle",
            "os",
            "subprocess",
            "fake_dlt_mod",
            "archway",
            "decimals",
        ] {
            assert!(!is_preload_module_allowed(bad, &default), "{bad}");
        }
        assert!(!is_preload_module_allowed("json", &[]));
        assert!(validate_preload_modules(&list(&["os"]), &default).is_err());
        assert!(validate_preload_modules(&list(&["json", "dlt.common"]), &default).is_ok());
    }

    #[test]
    fn preload_errors_never_carry_worker_text() {
        for e in [
            WorkerError::Crashed("worker closed its stdout (exit 9): tok-crash-1234".into()),
            WorkerError::Protocol("tok-crash-1234".into()),
            WorkerError::Handshake("tok-crash-1234".into()),
            WorkerError::Io("tok-crash-1234".into()),
        ] {
            assert!(!preload_error(e).to_string().contains("tok-crash"));
        }
    }

    #[test]
    fn invalid_allowlists_are_refused() {
        for bad in [list(&["os;rm"]), list(&[""]), list(&["a.b", "c d"])] {
            let config = WorkerPoolConfig {
                allowed_preload_modules: bad,
                ..WorkerPoolConfig::default()
            };
            assert!(matches!(
                WarmWorkerPool::new(config),
                Err(WorkerError::InvalidJob(_))
            ));
        }
    }
}
