//! Warm worker pool (`archway.worker-rpc/1`): cold one-shot subprocess vs lazy warm pool vs
//! prewarmed pool, over a throwaway venv with a synthetic zero-network connector module.
pub mod startup;

use crate::Config;
use crate::fixtures::{err, scratch};
use crate::stats::{Speedup, Stats, ms_since};
use archway_data_worker::{
    JobKind, JobOp, WorkerExecutor, WorkerJobRequest, WorkerMode, WorkerPoolConfig,
};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

/// Synthetic packaged-provider CLI. `time.sleep` stands in for importing `dlt`, `duckdb`
/// and a provider package; the duration is part of each scenario's name.
const FAKE_RUNTIME_CLI: &str = r#"
import json, sys, time
time.sleep(__IMPORT_SECONDS__)
IMPORT_COUNT = globals().get("IMPORT_COUNT", 0) + 1


def main(argv):
    print(json.dumps({
        "schema": "archway.worker-result/1", "provider": "stripe", "status": "native_loaded",
        "native_load_ids": ["load-1"], "rows_loaded": 3, "tables_touched": ["orders"],
        "preflight": {"import_count": IMPORT_COUNT},
    }))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
"#;

#[derive(Debug, Serialize)]
pub struct WorkerVariant {
    pub variant: &'static str,
    /// Latency of job #1 as the sync tick sees it (critical path; prewarm excluded because
    /// it runs before the tick).
    pub job1: Stats,
    /// Wall time of jobs 1..N (critical path).
    pub jobs_total: Stats,
    /// Time spent in `prewarm` before the tick (prewarmed variant only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prewarm: Option<Stats>,
    /// Inclusive cost `prewarm + jobs 1..N` per trial (prewarmed variant only), so the
    /// moved-off-critical-path work is still accounted for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prewarm_plus_jobs_total: Option<Stats>,
    /// Jobs that cold-spawned a worker, for every trial (prewarm spawns excluded).
    pub cold_spawns_per_trial: Vec<usize>,
    /// Largest worker-reported peak across each trial's jobs. Subprocesses omit RSS.
    pub peak_rss_bytes_per_trial: Vec<Option<u64>>,
    /// Worker processes spawned by `prewarm`, for every trial (prewarmed variant only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prewarm_spawns_per_trial: Option<Vec<usize>>,
}

/// The fields of `archway.worker-result/1` every engine must agree on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ResultSignature {
    pub status: String,
    pub rows_loaded: Option<u64>,
    pub tables_touched: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct WorkerScenario {
    pub scenario: String,
    pub simulated_import_seconds: f64,
    pub jobs_per_trial: usize,
    pub variants: Vec<WorkerVariant>,
    /// The result every job of every variant returned (from the first subprocess job).
    pub expected_result: Option<ResultSignature>,
    /// Jobs whose `status` / `rows_loaded` / `tables_touched` differed from
    /// `expected_result`, as `variant#trial.job`.
    pub result_mismatches: Vec<String>,
    /// Every job of subprocess, lazy pool and prewarmed pool returned identical fields.
    pub parity_ok: bool,
    pub speedups: Vec<Speedup>,
}

struct Venv {
    _scratch: crate::fixtures::Scratch,
    python: PathBuf,
    config_path: PathBuf,
}

fn venv(import_seconds: f64) -> Result<Venv, String> {
    let s = scratch()?;
    let dir = s.root.join("venv");
    let status = Command::new("python3")
        .args(["-m", "venv", "--without-pip"])
        .arg(&dir)
        .env_remove("PYTHONPATH")
        .status()
        .map_err(|e| format!("python3 is required for the worker benchmark: {e}"))?;
    if !status.success() {
        return Err("python3 -m venv failed".into());
    }
    let python = dir.join("bin").join("python");
    let out = Command::new(&python)
        .args([
            "-I",
            "-c",
            "import sysconfig; print(sysconfig.get_paths()['purelib'])",
        ])
        .output()
        .map_err(err)?;
    let site = PathBuf::from(String::from_utf8(out.stdout).map_err(err)?.trim());
    let pkg = site.join("archway_runtime_cli");
    fs::create_dir_all(&pkg).map_err(err)?;
    fs::write(
        pkg.join("__init__.py"),
        FAKE_RUNTIME_CLI.replace("__IMPORT_SECONDS__", &import_seconds.to_string()),
    )
    .map_err(err)?;
    fs::write(
        pkg.join("__main__.py"),
        "import sys\nfrom archway_runtime_cli import main\nsys.exit(main(sys.argv[1:]))\n",
    )
    .map_err(err)?;
    let config_path = s.root.join("runtime.json");
    Ok(Venv {
        _scratch: s,
        python,
        config_path,
    })
}

fn job(python: &Path, config_path: &Path, tenant: &str) -> WorkerJobRequest {
    WorkerJobRequest {
        op: JobOp::Run,
        provider: "stripe".into(),
        kind: JobKind::ArchwayPackage,
        venv_python: python.to_path_buf(),
        tenant_isolation_key: tenant.into(),
        args: vec![
            "run".into(),
            "--config".into(),
            config_path.display().to_string(),
        ],
        scoped_env: BTreeMap::new(),
        result_dir: None,
        timeout: Duration::from_secs(60),
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Subprocess,
    Lazy,
    Prewarmed,
}

pub fn run(config: &Config, rt: &tokio::runtime::Runtime) -> Result<Vec<WorkerScenario>, String> {
    config
        .worker_import_seconds
        .iter()
        .map(|&seconds| rt.block_on(scenario(config, seconds)))
        .collect()
}

async fn scenario(config: &Config, import_seconds: f64) -> Result<WorkerScenario, String> {
    let env = venv(import_seconds)?;
    let jobs = config.worker_jobs;
    struct Samples {
        kind: Kind,
        job1: Vec<f64>,
        total: Vec<f64>,
        prewarm: Vec<f64>,
        inclusive: Vec<f64>,
        colds: Vec<usize>,
        peak_rss: Vec<Option<u64>>,
        prewarm_spawns: Vec<usize>,
    }
    let mut results: Vec<Samples> = [Kind::Subprocess, Kind::Lazy, Kind::Prewarmed]
        .into_iter()
        .map(|kind| Samples {
            kind,
            job1: Vec::new(),
            total: Vec::new(),
            prewarm: Vec::new(),
            inclusive: Vec::new(),
            colds: Vec::new(),
            peak_rss: Vec::new(),
            prewarm_spawns: Vec::new(),
        })
        .collect();
    // One untimed warm-up of the subprocess path (filesystem cache for the interpreter);
    // its first result is the expected signature for every later job.
    let warm = run_variant(&env, Kind::Subprocess, 1, "warmup").await?;
    let expected = warm.signatures.first().cloned().flatten();
    let mut mismatches = Vec::new();
    for trial in 0..config.trials {
        for r in results.iter_mut() {
            let tenant = format!("bench-{trial}");
            let run = run_variant(&env, r.kind, jobs, &tenant).await?;
            r.job1.push(run.job1);
            r.total.push(run.total);
            if let Some(p) = run.prewarm {
                r.prewarm.push(p);
                r.inclusive.push(p + run.total);
                r.prewarm_spawns.push(run.prewarm_spawns);
            }
            r.colds.push(run.colds);
            r.peak_rss.push(run.peak_rss);
            for (job, sig) in run.signatures.iter().enumerate() {
                if expected.is_none() || sig != &expected {
                    mismatches.push(format!("{}#{trial}.{job}", kind_name(r.kind)));
                }
            }
        }
    }
    let variants: Vec<WorkerVariant> = results
        .into_iter()
        .map(|r| WorkerVariant {
            variant: kind_name(r.kind),
            job1: Stats::from_samples(r.job1),
            jobs_total: Stats::from_samples(r.total),
            prewarm: (!r.prewarm.is_empty()).then(|| Stats::from_samples(r.prewarm)),
            prewarm_plus_jobs_total: (!r.inclusive.is_empty())
                .then(|| Stats::from_samples(r.inclusive)),
            cold_spawns_per_trial: r.colds,
            peak_rss_bytes_per_trial: r.peak_rss,
            prewarm_spawns_per_trial: (!r.prewarm_spawns.is_empty()).then_some(r.prewarm_spawns),
        })
        .collect();
    let [sub, lazy, pre] = [&variants[0], &variants[1], &variants[2]];
    let speedups = vec![
        Speedup::new(
            "cold_subprocess.job1",
            &sub.job1,
            "lazy_warm_pool.job1",
            &lazy.job1,
        ),
        Speedup::new(
            "cold_subprocess.job1",
            &sub.job1,
            "prewarmed_pool.job1",
            &pre.job1,
        ),
        Speedup::new(
            "lazy_warm_pool.job1",
            &lazy.job1,
            "prewarmed_pool.job1",
            &pre.job1,
        ),
        Speedup::new(
            "cold_subprocess.jobs_total",
            &sub.jobs_total,
            "lazy_warm_pool.jobs_total",
            &lazy.jobs_total,
        ),
        Speedup::new(
            "cold_subprocess.jobs_total",
            &sub.jobs_total,
            "prewarmed_pool.jobs_total",
            &pre.jobs_total,
        ),
    ];
    let inclusive = pre
        .prewarm_plus_jobs_total
        .as_ref()
        .ok_or("prewarmed variant lacks its inclusive total")?;
    let speedups = speedups
        .into_iter()
        .chain([Speedup::new(
            "cold_subprocess.jobs_total",
            &sub.jobs_total,
            "prewarmed_pool.prewarm_plus_jobs_total",
            inclusive,
        )])
        .collect();
    Ok(WorkerScenario {
        scenario: if import_seconds > 0.0 {
            format!("simulated_import_{}ms", (import_seconds * 1000.0).round())
        } else {
            "interpreter_only".into()
        },
        simulated_import_seconds: import_seconds,
        jobs_per_trial: jobs,
        variants,
        parity_ok: expected.is_some() && mismatches.is_empty(),
        expected_result: expected,
        result_mismatches: mismatches,
        speedups,
    })
}

fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Subprocess => "cold_subprocess",
        Kind::Lazy => "lazy_warm_pool",
        Kind::Prewarmed => "prewarmed_pool",
    }
}

struct VariantRun {
    job1: f64,
    total: f64,
    prewarm: Option<f64>,
    prewarm_spawns: usize,
    colds: usize,
    peak_rss: Option<u64>,
    /// One per job, in order (`None` when the job returned no parsed result).
    signatures: Vec<Option<ResultSignature>>,
}

async fn prewarm(exec: &WorkerExecutor, env: &Venv, tenant: &str) -> Result<(f64, usize), String> {
    let t0 = Instant::now();
    let report = exec
        .prewarm(&env.python, tenant, &["archway_runtime_cli".to_string()])
        .await
        .map_err(err)?;
    let ms = ms_since(t0);
    if report.loaded != ["archway_runtime_cli"] {
        return Err("prewarm did not load the connector module".into());
    }
    if !report.retained {
        return Err("prewarmed worker exceeded the pool RSS limit".into());
    }
    Ok((ms, usize::from(report.cold_spawn)))
}

async fn run_variant(
    env: &Venv,
    kind: Kind,
    jobs: usize,
    tenant: &str,
) -> Result<VariantRun, String> {
    let mode = if kind == Kind::Subprocess {
        WorkerMode::SubprocessFallback
    } else {
        WorkerMode::WarmPool
    };
    let exec = WorkerExecutor::new(mode, WorkerPoolConfig::default()).map_err(err)?;
    let (prewarm, prewarm_spawns) = if kind == Kind::Prewarmed {
        let (ms, spawns) = prewarm(&exec, env, tenant).await?;
        (Some(ms), spawns)
    } else {
        (None, 0)
    };
    let (mut job1, mut colds, mut results) = (0.0, 0, Vec::with_capacity(jobs));
    let mut peak_rss = None;
    let t_all = Instant::now();
    for i in 0..jobs {
        let t0 = Instant::now();
        let out = exec
            .execute(job(&env.python, &env.config_path, tenant))
            .await
            .map_err(err)?;
        let ms = ms_since(t0);
        if !out.success {
            return Err(format!("benchmark job failed: {:?}", out.error));
        }
        if out.cold_spawn {
            colds += 1;
        }
        peak_rss = peak_rss.max(out.rss_bytes);
        // Moved, not inspected: the comparison happens after the timed interval.
        results.push(out.result);
        if i == 0 {
            job1 = ms;
        }
    }
    let total = ms_since(t_all);
    exec.shutdown().await;
    let signatures = results
        .into_iter()
        .map(|r| {
            r.map(|r| ResultSignature {
                status: r.status,
                rows_loaded: r.rows_loaded,
                tables_touched: r.tables_touched,
            })
        })
        .collect();
    Ok(VariantRun {
        job1,
        total,
        prewarm,
        prewarm_spawns,
        colds,
        peak_rss,
        signatures,
    })
}
