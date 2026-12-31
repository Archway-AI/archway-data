//! Legacy one-shot subprocess engine (`archway.worker-result/1`).
//!
//! * `archway_package`: `<venv_python> -I -B -m archway_runtime_cli <args...>`; the result
//!   is the last JSON object line on stdout.
//! * `dlt_source`: `<venv_python> -I -B -m <module> <args...>` or
//!   `<venv_python> -I -B <script> <args...>`; the result is read from `{result_path}`
//!   (`O_NOFOLLOW`, regular, `0600`).
//!
//! The child gets `env_clear()` + the safe baseline + the job's scoped env (forbidden
//! names such as `DOPPLER_TOKEN` stripped), its own process group, a hard timeout that
//! SIGKILLs the whole group, and stdout/stderr captured as bounded 4 MiB tails.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};

use archway_data_manifest::{
    ConnectorSpec, DltEntrypoint, InvocationParams, StoreManifest, parse_strict_json,
};
use serde_json::Value;
use tokio::process::Command;

use crate::env::{job_env, subprocess_baseline_env};
use crate::error::WorkerError;
use crate::executor::{
    EngineUsed, JobKind, JobOp, RawOutcome, WorkerExecutionOutcome, WorkerJobRequest,
    finish_outcome,
};
use crate::proc_util::{kill_and_reap, shared_tail, spawn_drain, tail_text};
use crate::result_file::read_result_file;

/// Cap on each captured stream.
pub const MAX_CAPTURE_BYTES: usize = 4 * 1024 * 1024;

const PIPE_DRAIN_GRACE: Duration = Duration::from_secs(2);

/// Build the job for `connector` (see [`WorkerJobRequest::for_connector`]) and run it as
/// a one-shot subprocess.
pub async fn run_subprocess_worker(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    params: &InvocationParams,
    scoped_env: BTreeMap<String, String>,
    runtime_cfg_path: &Path,
    timeout: Duration,
) -> Result<WorkerExecutionOutcome, WorkerError> {
    let mut job = WorkerJobRequest::for_connector(
        manifest,
        connector,
        params,
        scoped_env,
        runtime_cfg_path,
        JobOp::Run,
    )?;
    job.timeout = timeout;
    let secrets = job.secrets();
    job.validate().map_err(|e| e.scrubbed(&secrets))?;
    run_subprocess_job(&job).await
}

/// Run `job` as a one-shot subprocess.
pub async fn run_subprocess_job(
    job: &WorkerJobRequest,
) -> Result<WorkerExecutionOutcome, WorkerError> {
    let secrets = job.secrets();
    run_inner(job, &secrets)
        .await
        .map_err(|e| e.scrubbed(&secrets))
}

async fn run_inner(
    job: &WorkerJobRequest,
    secrets: &[String],
) -> Result<WorkerExecutionOutcome, WorkerError> {
    let mut cmd = Command::new(&job.venv_python);
    cmd.arg("-I").arg("-B");
    match &job.kind {
        JobKind::ArchwayPackage => {
            cmd.arg("-m").arg("archway_runtime_cli");
        }
        JobKind::DltSource(DltEntrypoint::Module { module }) => {
            cmd.arg("-m").arg(module);
        }
        JobKind::DltSource(DltEntrypoint::Script { path }) => {
            cmd.arg(path);
        }
    }
    cmd.args(&job.args)
        .env_clear()
        .envs(subprocess_baseline_env())
        .envs(job_env(&job.scoped_env)?)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .process_group(0);

    let started = Instant::now();
    let mut child = cmd.spawn().map_err(|e| {
        WorkerError::Spawn(format!("cannot start {}: {e}", job.venv_python.display()))
    })?;
    let pid = child.id();
    let stdout_tail = shared_tail(MAX_CAPTURE_BYTES);
    let stderr_tail = shared_tail(MAX_CAPTURE_BYTES);
    let drains = [
        child
            .stdout
            .take()
            .map(|s| spawn_drain(s, stdout_tail.clone())),
        child
            .stderr
            .take()
            .map(|s| spawn_drain(s, stderr_tail.clone())),
    ];

    let status = match tokio::time::timeout(job.timeout, child.wait()).await {
        Ok(Ok(status)) => status,
        Ok(Err(e)) => {
            kill_and_reap(&mut child).await;
            return Err(WorkerError::Io(format!("cannot wait for worker: {e}")));
        }
        Err(_) => {
            kill_and_reap(&mut child).await;
            return Err(WorkerError::Timeout {
                seconds: job.timeout.as_secs_f64(),
            });
        }
    };
    // Reap any lingering grandchildren still holding the pipes, then collect output.
    if let Some(pid) = pid
        .and_then(|p| i32::try_from(p).ok())
        .and_then(rustix::process::Pid::from_raw)
    {
        let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
    }
    for handle in drains.into_iter().flatten() {
        let _ = tokio::time::timeout(PIPE_DRAIN_GRACE, handle).await;
    }
    let wall_ms = started.elapsed().as_millis() as u64;
    let returncode = status.code();
    let stdout = tail_text(&stdout_tail);
    let stderr = tail_text(&stderr_tail);

    let mut error = None;
    let raw_result = match &job.kind {
        JobKind::ArchwayPackage => last_json_object(&stdout),
        JobKind::DltSource(_) => match job.result_path() {
            Some(path) if returncode == Some(0) => match read_result_file(&path) {
                Ok(v) => Some(v),
                Err(e) => {
                    error = Some(e.to_string());
                    None
                }
            },
            _ => None,
        },
    };
    if error.is_none() && returncode != Some(0) {
        let tail = crate::proc_util::last_chars(stderr.trim(), 8192);
        error = Some(match returncode {
            Some(code) => format!(
                "worker exited with code {code}{}",
                if tail.is_empty() {
                    String::new()
                } else {
                    format!(": {tail}")
                }
            ),
            None => format!(
                "worker was terminated by a signal{}",
                if tail.is_empty() {
                    String::new()
                } else {
                    format!(": {tail}")
                }
            ),
        });
    }
    Ok(finish_outcome(
        job,
        RawOutcome {
            engine_used: EngineUsed::Subprocess,
            cold_spawn: true,
            worker_reused: false,
            worker_pid: pid,
            rss_bytes: None,
            wall_ms,
            returncode,
            raw_result,
            error,
            stderr_tail: stderr,
        },
        secrets,
    ))
}

/// The last line of `text` that parses as a strict JSON object (duplicate keys and
/// non-finite constants refused, matching the warm server).
pub(crate) fn last_json_object(text: &str) -> Option<Value> {
    text.lines()
        .rev()
        .map(str::trim)
        .filter(|l| l.starts_with('{'))
        .find_map(|l| parse_strict_json(l).ok().filter(Value::is_object))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_json_object_skips_noise() {
        let text = "log line\n{\"status\":\"a\"}\n{not json\nmore noise\n";
        assert_eq!(last_json_object(text).unwrap()["status"], "a");
        assert!(last_json_object("[1]\nnope").is_none());
        let strict =
            "{\"status\":\"good\"}\n{\"status\":\"a\",\"status\":\"b\"}\n{\"status\":NaN}\n";
        assert_eq!(last_json_object(strict).unwrap()["status"], "good");
    }
}
