//! Warm worker pool integration tests against a real local `python3`.

mod common;

use std::time::{Duration, Instant};

use archway_data_manifest::{
    DltEntrypoint, InvocationParams, WorkerPoolSpec, parse_manifest_bytes,
};
use archway_data_worker::{
    EngineUsed, JobKind, JobOp, PoolStats, ResultDir, WorkerError, WorkerExecutor,
    WorkerJobRequest, WorkerKey, WorkerMode, WorkerPoolConfig,
};
use common::{env_map, median, pid_alive, read_lines, setup};

const T: Duration = Duration::from_secs(30);

fn warm(config: WorkerPoolConfig) -> WorkerExecutor {
    WorkerExecutor::new(WorkerMode::WarmPool, config).unwrap()
}

#[test]
fn manifest_config_overrides_only_selected_limits() {
    let defaults = WorkerPoolConfig::default();
    let automatic = WorkerPoolConfig::from_manifest_spec(&WorkerPoolSpec::default(), 3900);
    assert_eq!(defaults.idle_ttl, Duration::from_secs(300));
    assert_eq!(automatic.idle_ttl, Duration::from_secs(3900));
    assert_eq!(
        automatic.max_workers_per_venv,
        defaults.max_workers_per_venv
    );
    assert_eq!(automatic.max_rss_bytes, defaults.max_rss_bytes);
    assert_eq!(automatic.max_jobs_per_worker, defaults.max_jobs_per_worker);
    assert_eq!(
        automatic.replenish_on_recycle,
        defaults.replenish_on_recycle
    );

    let spec = WorkerPoolSpec {
        idle_ttl_seconds: Some(60),
        max_workers_per_venv: Some(2),
        max_rss_mb: Some(192),
        max_jobs_per_worker: Some(42),
        replenish_on_recycle: Some(true),
        prewarm_on_start: Some(true),
    };
    let configured = WorkerPoolConfig::from_manifest_spec(&spec, 3900);
    assert_eq!(configured.idle_ttl, Duration::from_secs(60));
    assert_eq!(configured.max_workers_per_venv, 2);
    assert_eq!(configured.max_rss_bytes, 192 * 1024 * 1024);
    assert_eq!(configured.max_jobs_per_worker, 42);
    assert!(configured.replenish_on_recycle);
    assert_eq!(
        configured.allowed_preload_modules,
        defaults.allowed_preload_modules
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_reuse_is_faster_than_cold_spawn() {
    let py = setup();
    let exec = warm(WorkerPoolConfig::default());
    let mut outcomes = Vec::new();
    for _ in 0..5 {
        let out = exec
            .execute(py.package_job("tenant-a", &[], &[], T))
            .await
            .unwrap();
        assert!(out.success, "{:?}", out.error);
        assert_eq!(out.engine_used, EngineUsed::WarmPool);
        assert_eq!(out.engine_used_str(), "warm_pool");
        assert!(out.rss_bytes.unwrap_or(0) > 0);
        outcomes.push(out);
    }
    let first = &outcomes[0];
    assert!(first.cold_spawn && !first.worker_reused);
    let pid = first.worker_pid.unwrap();
    for out in &outcomes[1..] {
        assert!(out.worker_reused && !out.cold_spawn);
        assert_eq!(out.worker_pid, Some(pid));
        // The connector module was imported once and cached across jobs.
        assert_eq!(
            out.result.as_ref().unwrap().preflight.as_ref().unwrap()["import_count"],
            1
        );
    }
    let result = first.result.as_ref().unwrap();
    assert_eq!(result.status, "native_loaded");
    assert_eq!(result.rows_loaded, Some(3));

    // Cold baselines: fresh tenants (always cold) and the one-shot subprocess engine.
    let mut cold = vec![first.wall_ms];
    for i in 0..4 {
        let out = exec
            .execute(py.package_job(&format!("cold-{i}"), &[], &[], T))
            .await
            .unwrap();
        assert!(out.cold_spawn);
        cold.push(out.wall_ms);
    }
    let sub =
        WorkerExecutor::new(WorkerMode::SubprocessFallback, WorkerPoolConfig::default()).unwrap();
    let mut subprocess = Vec::new();
    for _ in 0..5 {
        let out = sub
            .execute(py.package_job("tenant-a", &[], &[], T))
            .await
            .unwrap();
        assert!(out.success, "{:?}", out.error);
        assert_eq!(out.engine_used, EngineUsed::Subprocess);
        assert!(out.cold_spawn && !out.worker_reused);
        subprocess.push(out.wall_ms);
    }
    let mut warm_ms: Vec<u64> = outcomes[1..].iter().map(|o| o.wall_ms).collect();
    let (warm_raw, cold_raw, sub_raw) = (warm_ms.clone(), cold.clone(), subprocess.clone());
    let warm_median = median(&mut warm_ms);
    let cold_median = median(&mut cold);
    let sub_median = median(&mut subprocess);
    eprintln!(
        "TIMINGS warm_pool_cold_ms={cold_raw:?} warm_pool_reused_ms={warm_raw:?} subprocess_ms={sub_raw:?} \
         median_cold={cold_median} median_warm={warm_median} median_subprocess={sub_median} \
         simulated_import_s={}",
        common::SIMULATED_IMPORT_SECONDS
    );
    assert!(
        warm_median < cold_median,
        "warm {warm_median}ms !< cold {cold_median}ms"
    );
    assert!(
        warm_median < sub_median,
        "warm {warm_median}ms !< subprocess {sub_median}ms"
    );

    // Interpreter-only baseline (no simulated import): end-to-end µs around execute().
    let timed = |tenant: &'static str| {
        let exec = &exec;
        let py = &py;
        async move {
            let t0 = Instant::now();
            let out = exec
                .execute(py.package_job(tenant, &[], &[("FAKE_IMPORT_SECONDS", "0")], T))
                .await
                .unwrap();
            assert!(out.success);
            (out, t0.elapsed().as_micros() as u64)
        }
    };
    let (first, cold_us) = timed("nosim").await;
    assert!(first.cold_spawn);
    let mut warm_us = Vec::new();
    for _ in 0..4 {
        let (out, us) = timed("nosim").await;
        assert!(out.worker_reused);
        warm_us.push(us);
    }
    let warm_raw_us = warm_us.clone();
    let warm_median_us = median(&mut warm_us);
    eprintln!(
        "TIMINGS_NOSIM cold_us={cold_us} warm_us={warm_raw_us:?} median_warm_us={warm_median_us}"
    );
    assert!(
        warm_median_us < cold_us,
        "warm {warm_median_us}us !< cold {cold_us}us without simulated import"
    );

    exec.shutdown().await;
    assert!(!pid_alive(pid), "shutdown_all must reap warm workers");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn secrets_never_leak_across_jobs_on_the_same_worker() {
    let py = setup();
    let exec = warm(WorkerPoolConfig::default());
    let secret = "alpha_secret_123";

    let a = exec
        .execute(py.package_job(
            "t",
            &["--behavior", "echo_secret"],
            &[("SECRET_A", secret)],
            T,
        ))
        .await
        .unwrap();
    assert!(a.success);
    let pf = a.result.as_ref().unwrap().preflight.clone().unwrap();
    assert_eq!(pf["secret_a_present"], true);
    // Job A's own echo of its secret is scrubbed on the way out.
    assert_eq!(pf["echo"], "value=[REDACTED]");
    assert!(!format!("{a:?}").contains(secret));

    let b = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    assert!(b.success);
    assert_eq!(
        b.worker_pid, a.worker_pid,
        "job B must run on the same warm worker"
    );
    assert!(b.worker_reused);
    let pf = b.result.as_ref().unwrap().preflight.clone().unwrap();
    assert_eq!(pf["secret_a_present"], false);
    assert!(
        !pf["env_keys"]
            .as_array()
            .unwrap()
            .iter()
            .any(|k| k == "SECRET_A")
    );
    assert!(!format!("{b:?}").contains(secret));

    // A failing job with the secret in scope: error and stderr are scrubbed.
    let c = exec
        .execute(py.package_job("t", &["--behavior", "raise"], &[("SECRET_A", secret)], T))
        .await
        .unwrap();
    assert!(!c.success);
    let err = c.error.clone().unwrap();
    assert!(err.contains("boom with [REDACTED]"), "{err}");
    assert!(!format!("{c:?}").contains(secret));

    let d = exec
        .execute(py.package_job("t", &["--behavior", "fail"], &[("SECRET_A", secret)], T))
        .await
        .unwrap();
    assert!(!d.success);
    assert_eq!(d.returncode, Some(2));
    assert!(d.error.as_ref().unwrap().contains("[REDACTED]"));
    assert!(!format!("{d:?}").contains(secret));

    // DOPPLER_* never reaches a job even when a caller passes it.
    let e = exec
        .execute(py.package_job("t", &[], &[("DOPPLER_TOKEN", "dp.st.fake-test-token")], T))
        .await
        .unwrap();
    assert_eq!(
        e.result.unwrap().preflight.unwrap()["doppler_present"],
        false
    );
    exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_tenants_get_distinct_workers() {
    let py = setup();
    let exec = warm(WorkerPoolConfig::default());
    let a = exec
        .execute(py.package_job("tenant-a", &[], &[], T))
        .await
        .unwrap();
    let b = exec
        .execute(py.package_job("tenant-b", &[], &[], T))
        .await
        .unwrap();
    assert!(a.cold_spawn && b.cold_spawn);
    assert_ne!(a.worker_pid, b.worker_pid);
    assert!(pid_alive(a.worker_pid.unwrap()) && pid_alive(b.worker_pid.unwrap()));
    let a2 = exec
        .execute(py.package_job("tenant-a", &[], &[], T))
        .await
        .unwrap();
    let b2 = exec
        .execute(py.package_job("tenant-b", &[], &[], T))
        .await
        .unwrap();
    assert_eq!(a2.worker_pid, a.worker_pid);
    assert_eq!(b2.worker_pid, b.worker_pid);
    let pool = exec.pool().unwrap();
    assert_eq!(
        pool.stats(),
        PoolStats {
            jobs_served: 4,
            workers_reused: 2,
            cold_spawns: 2,
            idle_workers: 2,
            ..PoolStats::default()
        }
    );
    exec.shutdown().await;
    assert_eq!(pool.stats().idle_workers, 0);
    assert_eq!(pool.stats().active_workers, 0);
    assert_eq!(pool.stats().jobs_served, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_recycle_on_max_jobs_and_rss() {
    let py = setup();
    let exec = warm(WorkerPoolConfig {
        max_jobs_per_worker: 2,
        ..WorkerPoolConfig::default()
    });
    let mut pids = Vec::new();
    for _ in 0..3 {
        let out = exec
            .execute(py.package_job("t", &[], &[], T))
            .await
            .unwrap();
        assert!(out.success);
        pids.push(out.worker_pid.unwrap());
    }
    assert_eq!(pids[0], pids[1]);
    assert_ne!(pids[1], pids[2], "job #3 must run on a recycled worker");
    assert_eq!(exec.pool().unwrap().stats().recycles_max_jobs, 1);
    exec.shutdown().await;

    // Tiny RSS cap: every job's worker exceeds it and is recycled afterwards.
    let exec = warm(WorkerPoolConfig {
        max_rss_bytes: 1024,
        ..WorkerPoolConfig::default()
    });
    let a = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    let b = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    assert!(a.rss_bytes.unwrap() > 1024);
    assert!(b.cold_spawn);
    assert_ne!(a.worker_pid, b.worker_pid);
    assert_eq!(exec.pool().unwrap().stats().recycles_rss, 2);
    exec.shutdown().await;

    // Realistic cap: a job that allocates past it forces a recycle; small jobs do not.
    let exec = warm(WorkerPoolConfig {
        max_rss_bytes: 200 * 1024 * 1024,
        ..WorkerPoolConfig::default()
    });
    let a = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    let b = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    assert_eq!(a.worker_pid, b.worker_pid);
    let big = exec
        .execute(py.package_job(
            "t",
            &["--behavior", "alloc", "--bytes", "268435456"],
            &[],
            T,
        ))
        .await
        .unwrap();
    assert!(big.success);
    assert!(big.rss_bytes.unwrap() > 200 * 1024 * 1024);
    let c = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    assert!(c.cold_spawn);
    assert_ne!(c.worker_pid, big.worker_pid);
    exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeout_kills_worker_and_next_job_gets_a_fresh_one() {
    let py = setup();
    let exec = warm(WorkerPoolConfig::default());
    let warmup = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    let old_pid = warmup.worker_pid.unwrap();
    let started = Instant::now();
    let err = exec
        .execute(py.package_job(
            "t",
            &["--behavior", "sleep", "--seconds", "30"],
            &[],
            Duration::from_secs(1),
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, WorkerError::Timeout { .. }), "{err}");
    assert!(started.elapsed() < Duration::from_secs(10));
    assert!(!pid_alive(old_pid), "timed-out worker must be killed");

    let next = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    assert!(next.success && next.cold_spawn);
    assert_ne!(next.worker_pid, Some(old_pid));

    // Crash (os._exit) is reported, and the following job is served by a new worker.
    let err = exec
        .execute(py.package_job("t", &["--behavior", "crash_after_accept"], &[], T))
        .await
        .unwrap_err();
    assert!(matches!(err, WorkerError::Crashed(_)), "{err}");
    let after = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    assert!(after.success && after.cold_spawn);
    exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_jobs_report_failure_and_retries_stay_idempotent() {
    let py = setup();
    let ledger = py.root.join("ledger.txt");
    let ledger_s = ledger.display().to_string();
    // WarmWithFallback: a job that reached a worker must never be silently re-run.
    let exec =
        WorkerExecutor::new(WorkerMode::WarmWithFallback, WorkerPoolConfig::default()).unwrap();

    // Attempt 1: accepted, then hangs past the timeout.
    let err = exec
        .execute(py.package_job(
            "t",
            &[
                "--behavior",
                "hang_after_accept",
                "--ledger",
                &ledger_s,
                "--attempt-key",
                "chunk-1",
            ],
            &[],
            Duration::from_secs(1),
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, WorkerError::Timeout { .. }));
    assert!(!err.is_pre_dispatch());
    assert_eq!(
        read_lines(&ledger),
        vec!["attempt chunk-1"],
        "timeout must not trigger a hidden retry"
    );

    // Attempt 2 (caller retry): succeeds and commits exactly once.
    let ok = exec
        .execute(py.package_job(
            "t",
            &["--ledger", &ledger_s, "--attempt-key", "chunk-1"],
            &[],
            T,
        ))
        .await
        .unwrap();
    assert!(ok.success);
    // Attempt 3 (duplicate retry): still exactly one commit.
    let again = exec
        .execute(py.package_job(
            "t",
            &["--ledger", &ledger_s, "--attempt-key", "chunk-1"],
            &[],
            T,
        ))
        .await
        .unwrap();
    assert!(again.success);

    // Crash mid-run after accepting: an error, never a fallback re-run.
    let err = exec
        .execute(py.package_job(
            "t",
            &[
                "--behavior",
                "crash_after_accept",
                "--ledger",
                &ledger_s,
                "--attempt-key",
                "chunk-2",
            ],
            &[],
            T,
        ))
        .await
        .unwrap_err();
    assert!(matches!(err, WorkerError::Crashed(_)), "{err}");
    let retry = exec
        .execute(py.package_job(
            "t",
            &["--ledger", &ledger_s, "--attempt-key", "chunk-2"],
            &[],
            T,
        ))
        .await
        .unwrap();
    assert!(retry.success);

    // A job that exits 0 without a result is a failure, never silent success.
    let silent = exec
        .execute(py.package_job("t", &["--behavior", "no_result"], &[], T))
        .await
        .unwrap();
    assert!(!silent.success);
    assert!(
        silent
            .error
            .unwrap()
            .contains("without an archway.worker-result/1")
    );

    let lines = read_lines(&ledger);
    let count = |s: &str| lines.iter().filter(|l| *l == s).count();
    assert_eq!(count("attempt chunk-1"), 3);
    assert_eq!(count("commit chunk-1"), 1);
    assert_eq!(count("attempt chunk-2"), 2);
    assert_eq!(count("commit chunk-2"), 1);
    exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_with_fallback_uses_subprocess_only_before_dispatch() {
    let py = setup();
    let bogus = py.root.join("not-a-server.py");
    std::fs::write(&bogus, "import sys\nsys.exit(7)\n").unwrap();
    let exec = WorkerExecutor::new(
        WorkerMode::WarmWithFallback,
        WorkerPoolConfig {
            warm_worker_script: Some(bogus),
            ..WorkerPoolConfig::default()
        },
    )
    .unwrap();
    let out = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    assert!(out.success);
    assert_eq!(out.engine_used, EngineUsed::Subprocess);
    assert!(out.fallback_reason.unwrap().contains("handshake"));

    let warm_only = WorkerExecutor::new(
        WorkerMode::WarmPool,
        WorkerPoolConfig {
            warm_worker_script: Some(py.root.join("not-a-server.py")),
            ..WorkerPoolConfig::default()
        },
    )
    .unwrap();
    let err = warm_only
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap_err();
    assert!(matches!(err, WorkerError::Handshake(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_dlt_source_script_and_module_modes() {
    let py = setup();
    let exec = warm(WorkerPoolConfig::default());
    let secret = "src_fake_key_98765";
    let job = |kind: JobKind, style: &str| {
        let rd = ResultDir::create_in(&py.root.join("ops")).unwrap();
        let args = vec![
            "--result".into(),
            rd.result_path().display().to_string(),
            "--style".into(),
            style.into(),
        ];
        archway_data_worker::WorkerJobRequest {
            op: archway_data_worker::JobOp::Run,
            provider: "dlt_source".into(),
            kind,
            venv_python: py.venv_python.clone(),
            tenant_isolation_key: "t".into(),
            args,
            scoped_env: env_map(&[
                ("SOURCE_API_KEY", secret),
                ("DOPPLER_TOKEN", "dp.st.fake-test-token"),
            ]),
            result_dir: Some(rd),
            timeout: T,
        }
    };
    let script = JobKind::DltSource(DltEntrypoint::Script {
        path: py.script.clone(),
    });
    let module = JobKind::DltSource(DltEntrypoint::Module {
        module: "fake_dlt_mod".into(),
    });

    for kind in [script.clone(), module.clone()] {
        let out = exec.execute(job(kind, "ok")).await.unwrap();
        assert!(out.success, "{:?}", out.error);
        let r = out.result.unwrap();
        assert_eq!(r.status, "loaded");
        assert_eq!(r.rows_loaded, Some(7));
        let pf = r.preflight.unwrap();
        assert_eq!(pf["key_present"], true);
        assert_eq!(pf["doppler_present"], false);
    }
    let loose = exec.execute(job(script.clone(), "loose")).await.unwrap();
    assert!(!loose.success);
    assert!(loose.error.unwrap().contains("0600"));
    let link = exec.execute(job(module.clone(), "symlink")).await.unwrap();
    assert!(!link.success);
    assert!(link.error.unwrap().contains("symlink"));
    let missing = exec.execute(job(script, "missing")).await.unwrap();
    assert!(!missing.success);
    let failed = exec.execute(job(module, "fail")).await.unwrap();
    assert!(!failed.success);
    assert_eq!(failed.returncode, Some(4));
    assert!(!format!("{failed:?}{missing:?}").contains(secret));
    exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_all_reaps_workers_and_closes_pool() {
    let py = setup();
    let exec = warm(WorkerPoolConfig::default());
    let a = exec
        .execute(py.package_job("a", &[], &[], T))
        .await
        .unwrap();
    let b = exec
        .execute(py.package_job("b", &[], &[], T))
        .await
        .unwrap();
    exec.shutdown().await;
    assert!(!pid_alive(a.worker_pid.unwrap()));
    assert!(!pid_alive(b.worker_pid.unwrap()));
    let err = exec
        .execute(py.package_job("a", &[], &[], T))
        .await
        .unwrap_err();
    assert!(matches!(err, WorkerError::PoolClosed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_ttl_expires_workers() {
    let py = setup();
    let exec = warm(WorkerPoolConfig {
        idle_ttl: Duration::from_millis(200),
        ..WorkerPoolConfig::default()
    });
    let a = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let b = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    assert!(b.cold_spawn);
    assert_ne!(a.worker_pid, b.worker_pid);
    assert!(!pid_alive(a.worker_pid.unwrap()));
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(exec.pool().unwrap().reap_idle().await, 1);
    assert_eq!(exec.pool().unwrap().stats().recycles_idle, 2);
    assert!(!pid_alive(b.worker_pid.unwrap()));
}

#[tokio::test]
async fn an_exited_idle_worker_is_reaped_without_counting_a_ttl_expiry() {
    let py = setup();
    let exec = warm(WorkerPoolConfig::default());
    let out = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    let pid = rustix::process::Pid::from_raw(out.worker_pid.unwrap() as i32).unwrap();
    rustix::process::kill_process(pid, rustix::process::Signal::KILL).unwrap();
    let pool = exec.pool().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while pool.reap_idle().await == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(pool.stats().recycles_idle, 0);
    assert_eq!(pool.stats().idle_workers, 0);
    exec.shutdown().await;
}

fn dlt_job(py: &common::PyEnv, kind: JobKind, style: &str) -> WorkerJobRequest {
    let rd = ResultDir::create_in(&py.root.join("ops")).unwrap();
    WorkerJobRequest {
        op: JobOp::Run,
        provider: "dlt_source".into(),
        kind,
        venv_python: py.venv_python.clone(),
        tenant_isolation_key: "t".into(),
        args: vec![
            "--result".into(),
            rd.result_path().display().to_string(),
            "--style".into(),
            style.into(),
        ],
        scoped_env: env_map(&[]),
        result_dir: Some(rd),
        timeout: T,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_job_discards_worker_and_next_job_gets_a_fresh_pid() {
    let py = setup();
    let exec = warm(WorkerPoolConfig::default());
    let key = WorkerKey::new(py.venv_python.clone(), "t");
    let script = JobKind::DltSource(DltEntrypoint::Script {
        path: py.script.clone(),
    });
    // Each case exits 0 on the warm worker but leaves no valid result.
    let failing: Vec<(&str, WorkerJobRequest)> = vec![
        (
            "exit 0 without a result",
            py.package_job("t", &["--behavior", "no_result"], &[], T),
        ),
        (
            "result rejected by normalization",
            py.package_job("t", &["--behavior", "invalid_result"], &[], T),
        ),
        (
            "dlt_source result without schema",
            dlt_job(&py, script, "no_schema"),
        ),
    ];
    let mut pid = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap()
        .worker_pid
        .unwrap();
    for (case, job) in failing {
        let failed = exec.execute(job).await.unwrap();
        assert!(!failed.success, "{case}");
        assert_eq!(
            failed.worker_pid,
            Some(pid),
            "{case}: must run on the warm worker"
        );
        assert!(
            !exec.pool().unwrap().idle_pids(&key).contains(&pid),
            "{case}: worker returned to idle pool"
        );
        let next = exec
            .execute(py.package_job("t", &[], &[], T))
            .await
            .unwrap();
        assert!(next.success && next.cold_spawn, "{case}");
        assert_ne!(
            next.worker_pid,
            Some(pid),
            "{case}: next job must get a fresh pid"
        );
        pid = next.worker_pid.unwrap();
    }
    exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dlt_source_results_require_explicit_schema_and_strict_json_on_both_engines() {
    let py = setup();
    let warm_exec = warm(WorkerPoolConfig::default());
    let sub_exec =
        WorkerExecutor::new(WorkerMode::SubprocessFallback, WorkerPoolConfig::default()).unwrap();
    let script = JobKind::DltSource(DltEntrypoint::Script {
        path: py.script.clone(),
    });
    let module = JobKind::DltSource(DltEntrypoint::Module {
        module: "fake_dlt_mod".into(),
    });
    let refused = [
        ("no_schema", "must declare schema"),
        ("wrong_schema", "unsupported schema"),
        ("null_schema", "unsupported schema"),
        ("dup_keys", "not strict JSON"),
        ("nan", "not strict JSON"),
        ("infinity", "not strict JSON"),
    ];
    for exec in [&warm_exec, &sub_exec] {
        for kind in [&script, &module] {
            let ok = exec
                .execute(dlt_job(&py, kind.clone(), "ok"))
                .await
                .unwrap();
            assert!(ok.success, "{:?} {:?}", ok.engine_used, ok.error);
            for (style, want) in refused {
                let out = exec
                    .execute(dlt_job(&py, kind.clone(), style))
                    .await
                    .unwrap();
                let err = out.error.clone().unwrap_or_default();
                assert!(
                    !out.success && out.result.is_none(),
                    "{:?} {style}: accepted",
                    out.engine_used
                );
                assert!(err.contains(want), "{:?} {style}: {err}", out.engine_used);
            }
        }
    }
    warm_exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn packaged_jobs_use_the_sp1_runtime_cli_surface_on_both_engines() {
    let py = setup();
    for d in ["work", "state", "receipts"] {
        std::fs::create_dir_all(py.root.join(d)).unwrap();
    }
    let manifest = serde_json::json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "test-merchant",
        "work_root": py.root.join("work"),
        "state_root": py.root.join("state"),
        "receipt_dir": py.root.join("receipts"),
        "connectors": [{
            "name": "rp",
            "provider": "richpanel",
            "consumer_id": "test-consumer",
            "account_id": "acct-test",
            "pipeline_name": "richpanel_602d40673a1a9fae1d1bf363",
            "dataset_name": "src_rp",
            "database_filename": "rp_raw.duckdb",
            "venv_python": py.venv_python,
            "required_env": ["RICHPANEL_API_KEY"],
            "schedule": {"interval_seconds": 900},
            "timeout_seconds": 60,
            "incremental": {"lookback_days": 2, "include_customers": false}
        }]
    });
    let manifest =
        parse_manifest_bytes(manifest.to_string().as_bytes()).expect("valid test manifest");
    let connector = manifest.connector("rp").unwrap();
    let params = InvocationParams::incremental(None);
    let cfg = py.root.join("runtime.json");
    let cfg_s = cfg.display().to_string();
    let job = |op| {
        WorkerJobRequest::for_connector(&manifest, connector, &params, env_map(&[]), &cfg, op)
            .unwrap()
    };

    // SP1 archway_runtime_cli registers status, validate, cleanup-plan, run, transform,
    // resume, reconcile and backfill. This crate uses exactly `run` and `validate`.
    let run = job(JobOp::Run);
    assert_eq!(
        run.args[..3],
        ["run".to_string(), "--config".into(), cfg_s.clone()]
    );
    let probe = job(JobOp::Probe);
    assert_eq!(
        probe.args,
        vec!["validate".to_string(), "--config".into(), cfg_s.clone()]
    );
    assert!(probe.result_dir.is_none());

    let warm_exec = warm(WorkerPoolConfig::default());
    let sub_exec =
        WorkerExecutor::new(WorkerMode::SubprocessFallback, WorkerPoolConfig::default()).unwrap();
    for exec in [&warm_exec, &sub_exec] {
        let out = exec.execute(job(JobOp::Probe)).await.unwrap();
        assert!(out.success, "{:?} {:?}", out.engine_used, out.error);
        assert_eq!(out.result.unwrap().status, "shape_valid");

        // The fake refuses commands SP1 does not register, so the old `probe` argv fails.
        let mut stale = job(JobOp::Probe);
        stale.args[0] = "probe".into();
        let out = exec.execute(stale).await.unwrap();
        assert!(!out.success);
        assert_eq!(out.returncode, Some(2));
        assert_eq!(
            out.result.unwrap().diagnostic_code.as_deref(),
            Some("argument_invalid")
        );
    }
    warm_exec.shutdown().await;
}

/// Secrets equal to protocol literals (`"status"`, `"native"`) must never corrupt the
/// result's keys or fixed values on either engine; variable fields are still scrubbed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn colliding_secrets_keep_result_classification_on_both_engines() {
    let py = setup();
    let env = [("SECRET_A", "status"), ("SECRET_B", "native")];
    let warm_exec = warm(WorkerPoolConfig::default());
    let sub_exec =
        WorkerExecutor::new(WorkerMode::SubprocessFallback, WorkerPoolConfig::default()).unwrap();
    for (exec, engine) in [
        (&warm_exec, EngineUsed::WarmPool),
        (&sub_exec, EngineUsed::Subprocess),
    ] {
        let out = exec
            .execute(py.package_job("collide", &["--behavior", "echo_secret"], &env, T))
            .await
            .unwrap();
        assert!(out.success, "{engine:?}: {:?}", out.error);
        assert_eq!(out.engine_used, engine);
        let result = out.result.as_ref().unwrap();
        assert_eq!(result.schema, archway_data_core::WORKER_RESULT_SCHEMA);
        assert_eq!(result.status, "native_loaded", "{engine:?}");
        assert_eq!(result.rows_loaded, Some(3));
        let pf = result.preflight.as_ref().unwrap();
        assert_eq!(
            pf["echo"], "value=[REDACTED]",
            "{engine:?}: variable fields are still scrubbed"
        );
    }
    warm_exec.shutdown().await;
}

/// Codex reproducer: worker free text in `status` / `diagnostic_code` is scrubbed on both
/// engines, while recognised literals survive colliding secrets.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_status_and_diagnostic_literals_are_scrubbed_on_both_engines() {
    let py = setup();
    let warm_exec = warm(WorkerPoolConfig::default());
    let sub_exec =
        WorkerExecutor::new(WorkerMode::SubprocessFallback, WorkerPoolConfig::default()).unwrap();
    for secret in ["native", "status", "unique_marker_999"] {
        let env = [("SECRET_A", secret)];
        for (exec, engine) in [
            (&warm_exec, EngineUsed::WarmPool),
            (&sub_exec, EngineUsed::Subprocess),
        ] {
            let out = exec
                .execute(py.package_job("lit", &["--behavior", "detail_diag"], &env, T))
                .await
                .unwrap();
            assert_eq!(out.engine_used, engine);
            let result = out.result.as_ref().unwrap();
            assert_eq!(result.status, "native_loaded", "{engine:?}/{secret}");
            assert_eq!(
                result.diagnostic_code.as_deref(),
                Some("detail_[REDACTED]"),
                "{engine:?}/{secret}"
            );
            assert_eq!(
                result.preflight.as_ref().unwrap()["echo"],
                "[REDACTED]",
                "{engine:?}/{secret}"
            );
            assert!(!format!("{out:?}").contains("unique_marker_999"));

            let out = exec
                .execute(py.package_job("lit", &["--behavior", "custom_status"], &env, T))
                .await
                .unwrap();
            let result = out.result.as_ref().unwrap();
            assert_eq!(result.status, "custom_[REDACTED]", "{engine:?}/{secret}");
            assert_eq!(
                result.diagnostic_code.as_deref(),
                Some("ok"),
                "{engine:?}/{secret}"
            );
            assert!(!format!("{out:?}").contains("unique_marker_999"));
        }
    }
    warm_exec.shutdown().await;
}

// ---- M3: eager prewarm, module preload and background replenishment ----

fn modules(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| s.to_string()).collect()
}

async fn wait_dead(pid: u32) -> bool {
    for _ in 0..100 {
        if !pid_alive(pid) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prewarm_eliminates_cold_start_on_first_job() {
    let py = setup();
    let exec = warm(WorkerPoolConfig::default());
    let pool = exec.pool().unwrap().clone();

    // Lazy baseline: job #1 for a fresh tenant pays spawn + the simulated heavy import.
    let lazy = exec
        .execute(py.package_job("lazy", &[], &[], T))
        .await
        .unwrap();
    assert!(lazy.success && lazy.cold_spawn);

    let report = exec
        .prewarm(
            &py.venv_python,
            "tenant-p",
            &modules(&["archway_runtime_cli"]),
        )
        .await
        .unwrap();
    assert!(report.cold_spawn && report.spawn_ms.is_some());
    assert_eq!(report.loaded, ["archway_runtime_cli"]);
    assert!(report.missing.is_empty() && report.failed.is_empty());
    let key = WorkerKey::new(&py.venv_python, "tenant-p");
    assert_eq!(pool.idle_pids(&key), [report.worker_pid]);

    let first = exec
        .execute(py.package_job("tenant-p", &[], &[], T))
        .await
        .unwrap();
    assert!(first.success, "{:?}", first.error);
    assert!(!first.cold_spawn && first.worker_reused, "job #1 is warm");
    assert_eq!(first.worker_pid, Some(report.worker_pid));
    // The connector module was imported by preload, not by job #1.
    assert_eq!(
        first.result.as_ref().unwrap().preflight.as_ref().unwrap()["import_count"],
        1
    );
    let simulated_ms = (common::SIMULATED_IMPORT_SECONDS * 1000.0) as u64;
    eprintln!(
        "TIMINGS_PREWARM lazy_job1_ms={} prewarm_ms={} prewarmed_job1_ms={}",
        lazy.wall_ms, report.wall_ms, first.wall_ms
    );
    assert!(lazy.wall_ms >= simulated_ms, "lazy {}ms", lazy.wall_ms);
    assert!(
        first.wall_ms < simulated_ms && first.wall_ms < lazy.wall_ms,
        "prewarmed job #1 {}ms vs lazy {}ms",
        first.wall_ms,
        lazy.wall_ms
    );

    // A second prewarm reuses the idle worker; it never multiplies processes.
    let again = exec
        .prewarm(
            &py.venv_python,
            "tenant-p",
            &modules(&["archway_runtime_cli"]),
        )
        .await
        .unwrap();
    assert!(!again.cold_spawn);
    assert_eq!(again.worker_pid, report.worker_pid);
    assert_eq!(pool.idle_workers(&key), 1);

    // Tenant isolation: another tenant never gets tenant-p's prewarmed process.
    let other = exec
        .execute(py.package_job("tenant-q", &[], &[], T))
        .await
        .unwrap();
    assert!(other.cold_spawn);
    assert_ne!(other.worker_pid, Some(report.worker_pid));

    exec.shutdown().await;
    assert!(!pid_alive(report.worker_pid));
    assert!(matches!(
        exec.prewarm(&py.venv_python, "tenant-p", &[]).await,
        Err(WorkerError::PoolClosed)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prewarm_validates_module_names_strictly_and_reports_absent_modules_safely() {
    let py = setup();
    std::fs::write(
        py.site.join("m3_boom.py"),
        "raise RuntimeError('import failed with tok-m3-secret-4242')\n",
    )
    .unwrap();
    // The default allowlist refuses syntactically valid but untrusted modules up front.
    let default_pool = warm(WorkerPoolConfig::default());
    for names in [
        modules(&["fake_dlt_mod"]),
        modules(&["json", "m3_boom"]),
        modules(&["os"]),
    ] {
        let err = default_pool
            .prewarm(&py.venv_python, "t", &names)
            .await
            .unwrap_err();
        assert!(
            matches!(err, WorkerError::InvalidJob(_)),
            "{names:?}: {err}"
        );
        assert!(err.to_string().contains("allowlist"), "{err}");
    }
    assert_eq!(
        default_pool
            .pool()
            .unwrap()
            .idle_workers(&WorkerKey::new(&py.venv_python, "t")),
        0,
        "refused before any spawn"
    );
    default_pool.shutdown().await;

    let exec = warm(WorkerPoolConfig {
        allowed_preload_modules: modules(&["json", "m3_", "fake_dlt_mod", "a", "_private", "Pkg9"]),
        ..WorkerPoolConfig::default()
    });
    let pool = exec.pool().unwrap().clone();
    let key = WorkerKey::new(&py.venv_python, "t");
    let too_many = vec!["json".to_string(); archway_data_worker::MAX_PRELOAD_MODULES + 1];
    let bad: Vec<Vec<String>> = vec![
        modules(&[""]),
        modules(&["1abc"]),
        modules(&["a..b"]),
        modules(&["a."]),
        modules(&["os;import sys"]),
        modules(&["../etc/passwd"]),
        modules(&["json", "a b"]),
        modules(&["class"]),
        modules(&["__main__"]),
        modules(&["pkg.__init__"]),
        modules(&["café"]),
        vec!["x".repeat(201)],
        too_many,
    ];
    for names in bad {
        let err = pool.prewarm(&key, &names).await.unwrap_err();
        assert!(
            matches!(err, WorkerError::InvalidJob(_)),
            "{names:?}: {err}"
        );
    }
    assert_eq!(pool.idle_workers(&key), 0, "refused before any spawn");
    for ok in ["json", "a.b.c", "_private", "Pkg9.sub_mod"] {
        assert!(archway_data_worker::is_valid_preload_module(ok), "{ok}");
    }

    let report = pool
        .prewarm(
            &key,
            &modules(&[
                "json",
                "m3_absent_module",
                "m3_boom",
                "fake_dlt_mod",
                "json",
            ]),
        )
        .await
        .unwrap();
    assert_eq!(report.loaded, ["json", "fake_dlt_mod"]);
    assert_eq!(report.missing, ["m3_absent_module"]);
    assert_eq!(report.failed, ["m3_boom"]);
    assert!(!format!("{report:?}").contains("tok-m3-secret"));
    assert_eq!(pool.idle_workers(&key), 1, "worker survives absent modules");

    // The preloaded worker still serves jobs normally.
    let out = exec
        .execute(py.package_job("t", &[], &[], T))
        .await
        .unwrap();
    assert!(out.success && out.worker_reused);
    assert_eq!(out.worker_pid, Some(report.worker_pid));

    let sub =
        WorkerExecutor::new(WorkerMode::SubprocessFallback, WorkerPoolConfig::default()).unwrap();
    assert!(matches!(
        sub.prewarm(&py.venv_python, "t", &[]).await,
        Err(WorkerError::InvalidJob(_))
    ));
    exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replenish_on_recycle_keeps_a_warm_preloaded_replacement() {
    let py = setup();
    let config = WorkerPoolConfig {
        max_jobs_per_worker: 2,
        replenish_on_recycle: true,
        ..WorkerPoolConfig::default()
    };
    let exec = warm(config);
    let pool = exec.pool().unwrap().clone();
    let key = WorkerKey::new(&py.venv_python, "r");
    let pre = pool
        .prewarm(&key, &modules(&["archway_runtime_cli"]))
        .await
        .unwrap();
    let job = || exec.execute(py.package_job("r", &[], &[], T));
    let one = job().await.unwrap();
    let two = job().await.unwrap();
    assert!(one.worker_reused && two.worker_reused);
    assert_eq!(two.worker_pid, Some(pre.worker_pid));
    pool.settle_background().await;
    let replacement = pool.idle_pids(&key);
    assert_eq!(
        replacement.len(),
        1,
        "replacement spawned off the critical path"
    );
    assert_ne!(replacement[0], pre.worker_pid);
    assert!(wait_dead(pre.worker_pid).await, "recycled worker reaped");

    let three = job().await.unwrap();
    assert!(three.success && !three.cold_spawn && three.worker_reused);
    assert_eq!(three.worker_pid, Some(replacement[0]));
    assert_eq!(
        pool.stats(),
        PoolStats {
            jobs_served: 3,
            workers_reused: 3,
            recycles_max_jobs: 1,
            idle_workers: 1,
            ..PoolStats::default()
        }
    );
    // The replacement re-ran the prewarm preload list, so job #3 skipped the import too.
    assert_eq!(
        three.result.as_ref().unwrap().preflight.as_ref().unwrap()["import_count"],
        1
    );
    assert!(
        three.wall_ms < (common::SIMULATED_IMPORT_SECONDS * 1000.0) as u64,
        "job #3 {}ms",
        three.wall_ms
    );

    // Failed jobs are never replenished.
    let fail = exec
        .execute(py.package_job("r", &["--behavior", "fail"], &[], T))
        .await
        .unwrap();
    assert!(!fail.success);
    pool.settle_background().await;
    assert_eq!(pool.idle_workers(&key), 0);

    // RSS-cap recycles are replenished as well.
    let rss = warm(WorkerPoolConfig {
        max_rss_bytes: 1,
        replenish_on_recycle: true,
        ..WorkerPoolConfig::default()
    });
    let rss_pool = rss.pool().unwrap().clone();
    let a = rss.execute(py.package_job("m", &[], &[], T)).await.unwrap();
    assert!(a.success);
    rss_pool.settle_background().await;
    // The replacement's own ping RSS also exceeds the 1-byte cap, so it is retired before
    // it is ever cached idle.
    let rss_key = WorkerKey::new(&py.venv_python, "m");
    assert_eq!(rss_pool.idle_pids(&rss_key), Vec::<u32>::new());
    assert_eq!(rss_pool.key_stats(&rss_key).live, 0, "every slot released");
    assert!(wait_dead(a.worker_pid.unwrap()).await);
    // A prewarmed worker over the RSS cap is likewise never cached.
    let report = rss
        .prewarm(&py.venv_python, "m", &modules(&["json"]))
        .await
        .unwrap();
    assert!(!report.retained);
    rss_pool.settle_background().await;
    assert_eq!(rss_pool.idle_workers(&rss_key), 0);
    assert!(
        wait_dead(report.worker_pid).await,
        "over-RSS prewarm reaped"
    );
    rss.shutdown().await;

    // Default config: no replenishment, so the next job after a recycle is cold.
    let plain = warm(WorkerPoolConfig {
        max_jobs_per_worker: 1,
        ..WorkerPoolConfig::default()
    });
    let plain_pool = plain.pool().unwrap().clone();
    let first = plain
        .execute(py.package_job("p", &[], &[], T))
        .await
        .unwrap();
    assert!(first.success);
    plain_pool.settle_background().await;
    assert_eq!(
        plain_pool.idle_workers(&WorkerKey::new(&py.venv_python, "p")),
        0
    );
    assert!(
        plain
            .execute(py.package_job("p", &[], &[], T))
            .await
            .unwrap()
            .cold_spawn
    );
    plain.shutdown().await;
    exec.shutdown().await;
    assert!(!pid_alive(replacement[0]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_during_background_replenishment_reaps_everything() {
    let py = setup();
    let exec = warm(WorkerPoolConfig {
        max_jobs_per_worker: 1,
        replenish_on_recycle: true,
        ..WorkerPoolConfig::default()
    });
    let pool = exec.pool().unwrap().clone();
    let out = exec
        .execute(py.package_job("s", &[], &[], T))
        .await
        .unwrap();
    assert!(out.success);
    // Shut down while the replacement may still be spawning.
    exec.shutdown().await;
    assert_eq!(pool.idle_workers(&WorkerKey::new(&py.venv_python, "s")), 0);
    assert!(wait_dead(out.worker_pid.unwrap()).await);
}

// ---- Round 2: strict per-key capacity, safe preload diagnostics, corrupted workers ----

fn capped_config() -> WorkerPoolConfig {
    WorkerPoolConfig {
        max_workers_per_venv: 1,
        max_jobs_per_worker: 1,
        replenish_on_recycle: true,
        ..WorkerPoolConfig::default()
    }
}

/// After settling, the key holds at most one live child and one idle worker, the peak
/// never exceeded the cap, and at most one of every pid ever observed is still alive.
async fn assert_capped(pool: &archway_data_worker::WarmWorkerPool, key: &WorkerKey, pids: &[u32]) {
    pool.settle_background().await;
    let stats = pool.key_stats(key);
    assert!(stats.peak_live <= 1, "peak live children {stats:?}");
    assert!(stats.idle <= 1 && stats.live <= 1, "{stats:?}");
    let mut alive: Vec<u32> = pids.iter().copied().filter(|p| pid_alive(*p)).collect();
    alive.extend(
        pool.idle_pids(key)
            .into_iter()
            .filter(|p| !pids.contains(p)),
    );
    alive.sort_unstable();
    alive.dedup();
    assert!(alive.len() <= 1, "live children {alive:?} with cap 1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replenishment_never_exceeds_the_per_key_cap_job_then_prewarm() {
    // The exact review probe: cap=1, max_jobs=1, replenish=true; one job, then an
    // immediate prewarm while the replacement may still be spawning.
    let py = setup();
    for _ in 0..3 {
        let exec = warm(capped_config());
        let pool = exec.pool().unwrap().clone();
        let key = WorkerKey::new(&py.venv_python, "cap");
        let out = exec
            .execute(py.package_job("cap", &[], &[], T))
            .await
            .unwrap();
        assert!(out.success, "{:?}", out.error);
        let report = exec
            .prewarm(&py.venv_python, "cap", &modules(&["archway_runtime_cli"]))
            .await
            .unwrap();
        assert!(report.retained);
        assert_ne!(Some(report.worker_pid), out.worker_pid);
        assert_capped(&pool, &key, &[out.worker_pid.unwrap(), report.worker_pid]).await;
        assert_eq!(pool.idle_pids(&key), [report.worker_pid]);
        exec.shutdown().await;
        assert!(!pid_alive(report.worker_pid));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replenishment_never_exceeds_the_per_key_cap_replacement_first() {
    // Other completion order: the replacement finishes before the prewarm starts.
    let py = setup();
    let exec = warm(capped_config());
    let pool = exec.pool().unwrap().clone();
    let key = WorkerKey::new(&py.venv_python, "cap2");
    let out = exec
        .execute(py.package_job("cap2", &[], &[], T))
        .await
        .unwrap();
    assert!(out.success);
    pool.settle_background().await;
    let replacement = pool.idle_pids(&key);
    assert_eq!(replacement.len(), 1);
    let report = exec
        .prewarm(&py.venv_python, "cap2", &modules(&["archway_runtime_cli"]))
        .await
        .unwrap();
    assert!(!report.cold_spawn, "prewarm reused the parked replacement");
    assert_eq!(report.worker_pid, replacement[0]);
    assert_capped(&pool, &key, &[out.worker_pid.unwrap(), report.worker_pid]).await;
    exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_job_and_prewarm_respect_the_cap_in_both_orders() {
    let py = setup();
    for prewarm_first in [false, true] {
        let exec = std::sync::Arc::new(warm(capped_config()));
        let pool = exec.pool().unwrap().clone();
        let tenant = format!("race-{prewarm_first}");
        let key = WorkerKey::new(&py.venv_python, tenant.as_str());
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let job = {
            let (exec, barrier, req) = (
                exec.clone(),
                barrier.clone(),
                py.package_job(&tenant, &[], &[], T),
            );
            tokio::spawn(async move {
                barrier.wait().await;
                if prewarm_first {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                exec.execute(req).await.unwrap()
            })
        };
        let pre = {
            let (exec, barrier, python, tenant) = (
                exec.clone(),
                barrier.clone(),
                py.venv_python.clone(),
                tenant.clone(),
            );
            tokio::spawn(async move {
                barrier.wait().await;
                if !prewarm_first {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                exec.prewarm(&python, &tenant, &modules(&["archway_runtime_cli"]))
                    .await
                    .unwrap()
            })
        };
        let (out, report) = (job.await.unwrap(), pre.await.unwrap());
        assert!(out.success, "{:?}", out.error);
        assert_capped(&pool, &key, &[out.worker_pid.unwrap(), report.worker_pid]).await;
        assert_eq!(pool.idle_workers(&key), 1);
        exec.shutdown().await;
        assert_eq!(pool.key_stats(&key).live, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checkout_waits_for_a_free_slot_instead_of_spawning_past_the_cap() {
    let py = setup();
    let exec = std::sync::Arc::new(warm(WorkerPoolConfig {
        max_workers_per_venv: 2,
        ..WorkerPoolConfig::default()
    }));
    let pool = exec.pool().unwrap().clone();
    let key = WorkerKey::new(&py.venv_python, "wide");
    let handles: Vec<_> = (0..6)
        .map(|_| {
            let (exec, req) = (
                exec.clone(),
                py.package_job("wide", &["--behavior", "sleep", "--seconds", "0.2"], &[], T),
            );
            tokio::spawn(async move { exec.execute(req).await.unwrap() })
        })
        .collect();
    let mut pids = Vec::new();
    for h in handles {
        let out = h.await.unwrap();
        assert!(out.success, "{:?}", out.error);
        pids.push(out.worker_pid.unwrap());
    }
    pids.sort_unstable();
    pids.dedup();
    assert!(pids.len() <= 2, "{pids:?}");
    let stats = pool.key_stats(&key);
    assert!(stats.peak_live <= 2 && stats.idle <= 2, "{stats:?}");
    exec.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preload_crash_and_restore_failure_never_leak_stderr_and_discard_the_worker() {
    let py = setup();
    std::fs::write(
        py.site.join("m3_crash.py"),
        "import os\nos.write(2, b'native traceback tok-crash-secret-777\\n')\nos._exit(9)\n",
    )
    .unwrap();
    std::fs::write(
        py.site.join("m3_breaks_chdir.py"),
        "import os, sys\nsys.__stderr__.write('restore tok-restore-secret-555\\n')\n\ndef _refuse(path):\n    raise OSError('chdir disabled')\n\nos.chdir = _refuse\n",
    )
    .unwrap();
    let exec = warm(WorkerPoolConfig {
        allowed_preload_modules: modules(&["m3_", "json"]),
        ..WorkerPoolConfig::default()
    });
    let pool = exec.pool().unwrap().clone();
    let key = WorkerKey::new(&py.venv_python, "crash");

    let err = pool
        .prewarm(&key, &modules(&["m3_crash"]))
        .await
        .unwrap_err();
    assert!(matches!(err, WorkerError::Crashed(_)), "{err}");
    let text = format!("{err} {err:?}");
    assert!(!text.contains("tok-crash-secret"), "{text}");
    assert!(!text.contains("traceback"), "{text}");
    assert_eq!(pool.idle_workers(&key), 0);
    assert_eq!(
        pool.key_stats(&key).live,
        0,
        "crashed worker released its slot"
    );

    let err = pool
        .prewarm(&key, &modules(&["m3_breaks_chdir"]))
        .await
        .unwrap_err();
    assert!(matches!(err, WorkerError::Protocol(_)), "{err}");
    assert!(!format!("{err:?}").contains("tok-restore-secret"));
    assert_eq!(
        pool.idle_workers(&key),
        0,
        "a corrupted worker is never cached"
    );
    assert_eq!(pool.key_stats(&key).live, 0);

    // The pool still works: the next prewarm gets a fresh, healthy worker.
    let ok = pool.prewarm(&key, &modules(&["json"])).await.unwrap();
    assert!(ok.cold_spawn && ok.retained);
    assert_eq!(pool.idle_pids(&key), [ok.worker_pid]);
    exec.shutdown().await;
}

// ---- Round 3: shutdown never returns while a tracked background child is alive ----

#[tokio::test(flavor = "current_thread")]
async fn shutdown_waits_for_background_work_held_by_a_pending_settler() {
    // The exact review probe: current-thread runtime, cap=1, max_jobs=1, replenish=true;
    // one finished job, a settler polled once to Pending, then shutdown before it resumes.
    use std::future::Future;
    use std::task::Poll;

    let py = setup();
    for _ in 0..3 {
        let exec = warm(capped_config());
        let pool = exec.pool().unwrap().clone();
        let key = WorkerKey::new(&py.venv_python, "drain");
        let out = exec
            .execute(py.package_job("drain", &[], &[], T))
            .await
            .unwrap();
        assert!(out.success, "{:?}", out.error);
        let pid = out.worker_pid.unwrap();

        let mut settle = std::pin::pin!(pool.settle_background());
        let first = std::future::poll_fn(|cx| Poll::Ready(settle.as_mut().poll(cx))).await;
        assert!(first.is_pending(), "background retirement still in flight");

        exec.shutdown().await;
        let stats = pool.key_stats(&key);
        assert_eq!(
            stats.live, 0,
            "shutdown returned with a live child: {stats:?}"
        );
        assert_eq!(stats.idle, 0);
        assert!(
            !pid_alive(pid),
            "recycled child reaped before shutdown returned"
        );

        settle.await;
        assert_eq!(pool.key_stats(&key).live, 0);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_settler_does_not_hide_background_work() {
    let py = setup();
    let exec = warm(capped_config());
    let pool = exec.pool().unwrap().clone();
    let key = WorkerKey::new(&py.venv_python, "cancel");
    let out = exec
        .execute(py.package_job("cancel", &[], &[], T))
        .await
        .unwrap();
    assert!(out.success);
    // Start and immediately cancel a settler.
    assert!(
        tokio::time::timeout(Duration::from_millis(1), pool.settle_background())
            .await
            .is_err()
    );
    exec.shutdown().await;
    assert_eq!(pool.key_stats(&key).live, 0);
    assert!(!pid_alive(out.worker_pid.unwrap()));
}
