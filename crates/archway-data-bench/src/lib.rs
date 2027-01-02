//! Honest, reproducible before-vs-after benchmarks for `archway-data` on synthetic fixtures.
//!
//! Every trial sample is retained and reported (median, nearest-rank p95, min, max), and
//! every ratio carries a `faster` / `flat` / `slower` verdict; regressions are reported,
//! never dropped.
#![forbid(unsafe_code)]

pub mod dag;
pub mod fixtures;
pub mod iceberg;
pub mod manifest_scale;
mod markdown;
pub use markdown::{markdown, shopify_markdown};
pub mod parity;
mod provenance;
pub mod shopify_100k;
mod shopify_e2e;
mod soak;
pub mod stats;
pub mod store;
pub mod worker;

use serde::Serialize;

/// Workload sizes. [`Config::full`] is the published benchmark; [`Config::quick`] is the
/// smoke-test profile.
#[derive(Debug, Clone, Serialize)]
pub struct Config {
    pub quick: bool,
    pub trials: usize,
    /// `(models, orders)` compiled-DAG workloads.
    pub dag_workloads: Vec<(usize, usize)>,
    pub worker_jobs: usize,
    pub worker_import_seconds: Vec<f64>,
    pub store_orders: usize,
    pub iceberg_rows: Vec<usize>,
}

impl Config {
    pub fn full() -> Self {
        Self {
            quick: false,
            trials: 5,
            dag_workloads: vec![(3, 50_000), (30, 50_000), (30, 500_000)],
            worker_jobs: 5,
            worker_import_seconds: vec![0.0, 0.25],
            store_orders: 20_000,
            iceberg_rows: vec![10_000, 50_000],
        }
    }

    pub fn quick() -> Self {
        Self {
            quick: true,
            trials: 2,
            dag_workloads: vec![(3, 2_000), (30, 2_000)],
            worker_jobs: 2,
            worker_import_seconds: vec![0.0],
            store_orders: 1_000,
            iceberg_rows: vec![1_000, 2_000],
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Host {
    pub os: &'static str,
    pub arch: &'static str,
    pub available_parallelism: usize,
    pub default_dag_threads: usize,
    pub profile: &'static str,
}

#[derive(Debug, Serialize)]
pub struct Sections {
    pub manifest_scale: manifest_scale::ManifestScale,
    pub native_rest_vs_worker: worker::startup::Startup,
    pub compiled_dag: Vec<dag::DagWorkload>,
    pub worker_pool: Vec<worker::WorkerScenario>,
    pub store_views: store::StoreViewsBench,
    pub iceberg_export: Vec<iceberg::IcebergBench>,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub schema: &'static str,
    pub config: Config,
    pub host: Host,
    /// Every value-level parity check in every section passed. When `false` the CLI
    /// still prints the full report, then exits non-zero.
    pub parity_ok: bool,
    /// Which checks failed (`section:item`); empty when `parity_ok`.
    pub parity_failures: Vec<String>,
    pub sections: Sections,
    pub notes: Vec<&'static str>,
}

impl Report {
    /// Process exit status for this report: `0` when every parity check passed, `3`
    /// otherwise (the report itself is always emitted first).
    pub fn exit_code(&self) -> i32 {
        if self.parity_ok { 0 } else { 3 }
    }
}

impl Sections {
    /// Labels of every failed parity check.
    pub fn parity_failures(&self) -> Vec<String> {
        let mut out = Vec::new();
        if !self.native_rest_vs_worker.parity_ok {
            out.push("native_rest_vs_worker".into());
        }
        for w in &self.compiled_dag {
            if !w.parity_ok {
                out.push(format!("compiled_dag:{}", w.workload));
            }
        }
        for sc in &self.worker_pool {
            if !sc.parity_ok {
                out.push(format!("worker_pool:{}", sc.scenario));
            }
        }
        if !self.store_views.parity_ok {
            out.push("store_views".into());
            out.extend(
                self.store_views
                    .parity_failures
                    .iter()
                    .map(|f| format!("store_views:{f}")),
            );
        }
        for i in &self.iceberg_export {
            if !i.parity_ok {
                out.push(format!("iceberg_export:{}_rows", i.rows));
                out.extend(
                    i.parity_failures
                        .iter()
                        .map(|f| format!("iceberg_export:{}_rows:{f}", i.rows)),
                );
            }
        }
        out
    }
}

const NOTES: &[&str] = &[
    "All fixtures are synthetic and generated locally; no network, credentials or customer data.",
    "manifest_scale times strict parsing and validation in memory plus backfill planning for 64 connectors over January 2026 in 7-day chunks.",
    "native_rest_vs_worker is a local startup comparison without HTTP. Every trial parses the manifest and rebuilds three DuckDB models over three orders. The worker paths add one synthetic job without import delay. Prewarm is measured separately. All models are compared with a retained direct rebuild.",
    "Every trial sample is retained in samples_ms; verdict is faster (>=1.05x), flat (0.95x..1.05x) or slower (<0.95x) on medians.",
    "compiled_dag.baseline_legacy vs optimized is a profile comparison (comparison_kind), not a release-to-release measurement: the pre-M3 profile replayed through the current crate (load_and_verify + execute_compiled_dag_with_options(legacy): second AST verification, 1 DuckDB thread, per-statement auto-commit). It also pays the current crate's DAG clone + canonical hash and stamp-directory maintenance.",
    "Parity is verified outside every timed interval and never dropped: compiled_dag compares every table and view of every variant's output (every run, including skip ticks) against the retained baseline output with bidirectional EXCEPT ALL + row counts; store_views reads every relation back through attach_store.sql and the snapshot file after the warm-up and after every timed trial, accumulating every mismatch; worker_pool compares status, rows_loaded and tables_touched of every job; iceberg_export re-reads the Parquet files after every trial, and a verifier parity error is recorded in parity_failures instead of aborting the report. Any failure sets parity_ok=false and the CLI exits non-zero after printing the report.",
    "compiled_dag.optimized_with_stamp includes hashing the raw DB, its WAL and the published analytics DB to write the stamp; skip_if_unchanged includes loading and verifying compiled-dag.json, skip_if_unchanged_engine_only is the engine's own wall_ms for the skip tick.",
    "compiled_dag.single_transaction_1_thread is an ablation: the optimized path pinned to 1 DuckDB thread, isolating the single-transaction batching from multi-threading.",
    "Warm-ups: compiled_dag baseline_legacy, single_transaction_1_thread and optimized get one untimed run each; the stamped and skip variants are primed by the trial loop itself. worker_pool runs one untimed cold_subprocess job only; the pool variants get no separate warm-up. Trials of competing variants are interleaved.",
    "worker_pool time.sleep stands in for dlt/duckdb/provider import cost (scenario name states the duration); interpreter_only has no simulated import. job1 and jobs_total are critical-path timings; prewarmed_pool.job1 excludes the prewarm call (it runs before the sync tick), which is reported in prewarm and, inclusively, in prewarm_plus_jobs_total. cold_spawns_per_trial and prewarm_spawns_per_trial list every trial.",
    "Speedup ratios are computed from unrounded medians and then rounded; a zero-duration median yields ratio null and verdict unresolved.",
    "store_views compares two output modes of the current engine; it is not a before/after measurement.",
    "iceberg_export has no pre-M3 baseline in this lane; absolute throughput only. Parity verification re-reads every Parquet file and diffs both directions with EXCEPT ALL.",
];

/// A fault-injection callback: `(trial, path)`.
pub type FaultHook = Box<dyn Fn(usize, &std::path::Path) -> Result<(), String>>;

/// Test seams for proving that parity failures are reported, never hidden. The shipped
/// binary always uses [`Faults::default`] (no hooks).
#[derive(Default)]
pub struct Faults {
    /// Called with the snapshot file after each timed store-views trial, before its
    /// parity check.
    pub store_after_trial: Option<FaultHook>,
    /// Called with the source DB after each Iceberg publish, before its verification.
    pub iceberg_after_publish: Option<FaultHook>,
}

pub fn run(config: Config) -> Result<Report, String> {
    run_with(config, &Faults::default())
}

/// [`run`] with fault hooks.
pub fn run_with(config: Config, faults: &Faults) -> Result<Report, String> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .map_err(fixtures::err)?;
    let none = |_: usize, _: &std::path::Path| Ok(());
    let sections = Sections {
        manifest_scale: manifest_scale::run(config.trials)?,
        native_rest_vs_worker: rt.block_on(worker::startup::run(config.trials))?,
        // On Linux a spawned child can report the parent's peak RSS. Run worker
        // trials before the large DAG fixtures can trigger the pool's RSS limit.
        worker_pool: worker::run(&config, &rt)?,
        compiled_dag: dag::run(&config)?,
        store_views: store::run_with(
            &config,
            faults.store_after_trial.as_deref().unwrap_or(&none),
        )?,
        iceberg_export: iceberg::run_with(
            &config,
            faults.iceberg_after_publish.as_deref().unwrap_or(&none),
        )?,
    };
    let parity_failures = sections.parity_failures();
    Ok(Report {
        schema: "archway.bench-report/1",
        parity_ok: parity_failures.is_empty(),
        parity_failures,
        host: Host {
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            available_parallelism: std::thread::available_parallelism()
                .map_or(1, std::num::NonZeroUsize::get),
            default_dag_threads: archway_data_engine::default_stage_threads(),
            profile: if cfg!(debug_assertions) {
                "debug"
            } else {
                "release"
            },
        },
        config,
        sections,
        notes: NOTES.to_vec(),
    })
}

const USAGE: &str = "usage: archway-data-bench [--json | --markdown] [--quick] [--soak [--extended | [--cycles N] [--orders-per-cycle N]] [--binary PATH] | --shopify-e2e | --shopify-100k [--orders <N>] [--runs <N>]]";

fn parse_count(value: Option<String>, flag: &str, max: usize) -> Result<usize, String> {
    value
        .and_then(|v| v.replace('_', "").parse::<usize>().ok())
        .filter(|n| (1..=max).contains(n))
        .ok_or_else(|| format!("{flag} expects an integer in 1..={max}"))
}

/// The whole CLI: parse `args`, run with `faults`, write the report to `out` and
/// diagnostics to `diag`, and return the process exit status: `0` when every parity
/// check passed, `3` when the full report was written but a parity check failed, `1` when
/// the benchmark could not run or exceeded a soak budget, `2` for a usage error.
///
/// `--shopify-100k` runs only the Shopify-scale load benchmark ([`shopify_100k`]):
/// `--orders` defaults to 100,000 (10,000 with `--quick`).
pub fn cli_main(
    args: impl IntoIterator<Item = String>,
    faults: &Faults,
    out: &mut dyn std::io::Write,
    diag: &mut dyn std::io::Write,
) -> i32 {
    enum Format {
        Text,
        Json,
        Markdown,
    }
    let mut format = Format::Text;
    let mut quick = false;
    let mut shopify = false;
    let mut e2e = false;
    let mut soak = false;
    let mut extended = false;
    let mut cycles = None;
    let mut batch = None;
    let mut binary = None;
    let mut orders = None;
    let mut runs = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--json" if !matches!(format, Format::Markdown) => format = Format::Json,
            "--markdown" if !matches!(format, Format::Json) => format = Format::Markdown,
            "--json" | "--markdown" => {
                let _ = writeln!(diag, "choose one report format. {USAGE}");
                return 2;
            }
            "--quick" => quick = true,
            "--shopify-100k" => shopify = true,
            "--shopify-e2e" => e2e = true,
            "--soak" => soak = true,
            "--extended" => extended = true,
            "--binary" => {
                let Some(path) = args
                    .next()
                    .filter(|p| !p.is_empty() && !p.starts_with("--"))
                else {
                    let _ = writeln!(diag, "--binary expects a path. {USAGE}");
                    return 2;
                };
                binary = Some(std::path::PathBuf::from(path));
            }
            "--cycles" | "--orders-per-cycle" => {
                let (min, max, dest) = if arg == "--cycles" {
                    (3, 1_000, &mut cycles)
                } else {
                    (2, 100_000, &mut batch)
                };
                let Ok(count) = parse_count(args.next(), &arg, max) else {
                    let _ = writeln!(diag, "{arg} expects an integer in {min}..={max}");
                    return 2;
                };
                if count < min {
                    let _ = writeln!(
                        diag,
                        "{arg} must be at least {min} for the interruption drill"
                    );
                    return 2;
                }
                *dest = Some(count);
            }
            "--orders" | "--runs" => {
                let parsed = if arg == "--orders" {
                    parse_count(args.next(), "--orders", shopify_100k::MAX_ORDERS)
                        .map(|n| orders = Some(n))
                } else {
                    parse_count(args.next(), "--runs", 50).map(|n| runs = Some(n))
                };
                if let Err(e) = parsed {
                    let _ = writeln!(diag, "{e}; {USAGE}");
                    return 2;
                }
            }
            "-h" | "--help" => {
                let _ = writeln!(
                    out,
                    "{USAGE}\n\n--soak runs 6 cycles of 500 orders, 4 of 60 with --quick, or 24 of 500 with --extended. It needs at least 3 cycles, 2 orders per cycle, and a sibling archway-data or --binary PATH."
                );
                return 0;
            }
            other => {
                let _ = writeln!(diag, "unknown argument {other:?}; {USAGE}");
                return 2;
            }
        }
    }
    if extended && (!soak || quick || cycles.is_some() || batch.is_some()) {
        let _ = writeln!(
            diag,
            "--extended requires --soak and excludes --quick, --cycles and --orders-per-cycle. {USAGE}"
        );
        return 2;
    }
    if !soak && (cycles.is_some() || batch.is_some() || binary.is_some()) {
        let _ = writeln!(
            diag,
            "--cycles, --orders-per-cycle and --binary require --soak. {USAGE}"
        );
        return 2;
    }
    if e2e && shopify || soak && (e2e || shopify) {
        let _ = writeln!(diag, "choose one Shopify benchmark. {USAGE}");
        return 2;
    }
    if !shopify && (orders.is_some() || runs.is_some()) {
        let _ = writeln!(diag, "--orders and --runs require --shopify-100k; {USAGE}");
        return 2;
    }
    let rendered = if soak {
        let profile = soak::Profile::new(quick, extended, cycles, batch);
        let cycles = profile.cycles;
        let batch = profile.batch;
        if (cycles * batch).div_ceil(soak::page_size(batch)) > 1_000 {
            let _ = writeln!(
                diag,
                "--soak clean reference exceeds the connector limit of 1000 pages"
            );
            return 2;
        }
        soak::run(profile, binary).and_then(|report| {
            let text = match format {
                Format::Json => format!(
                    "{}\n",
                    serde_json::to_string_pretty(&report).map_err(fixtures::err)?
                ),
                Format::Text | Format::Markdown => report.markdown(),
            };
            if let Some(reason) = report.budget_failure() {
                return Ok((text, 1, vec![reason.to_owned()]));
            }
            let failures = report.failures();
            Ok((text, if failures.is_empty() { 0 } else { 3 }, failures))
        })
    } else if e2e {
        shopify_e2e::run(quick).and_then(|report| {
            let text = match format {
                Format::Json => format!(
                    "{}\n",
                    serde_json::to_string_pretty(&report).map_err(fixtures::err)?
                ),
                Format::Text => report.summary(),
                Format::Markdown => markdown::shopify_e2e_markdown(&report),
            };
            Ok((
                text,
                if report.parity_ok { 0 } else { 3 },
                report.parity_failures,
            ))
        })
    } else if shopify {
        let mut config = if quick {
            shopify_100k::ShopifyConfig::quick()
        } else {
            shopify_100k::ShopifyConfig::full()
        };
        config.orders = orders.unwrap_or(config.orders);
        config.runs = runs.unwrap_or(config.runs);
        shopify_100k::run(config).and_then(|report| {
            let text = match format {
                Format::Text => shopify_100k::summary(&report),
                Format::Markdown => shopify_markdown(&report),
                Format::Json => format!(
                    "{}\n",
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| format!("cannot encode report: {e}"))?
                ),
            };
            Ok((text, report.exit_code(), report.parity_failures))
        })
    } else {
        let config = if quick {
            Config::quick()
        } else {
            Config::full()
        };
        run_with(config, faults).and_then(|report| {
            let text = match format {
                Format::Text => summary(&report),
                Format::Markdown => markdown(&report),
                Format::Json => format!(
                    "{}\n",
                    serde_json::to_string_pretty(&report)
                        .map_err(|e| format!("cannot encode report: {e}"))?
                ),
            };
            Ok((text, report.exit_code(), report.parity_failures))
        })
    };
    let (text, code, failures) = match rendered {
        Ok(rendered) => rendered,
        Err(e) => {
            let _ = writeln!(diag, "benchmark failed: {e}");
            return 1;
        }
    };
    // The full report is always emitted first; budget and parity diagnostics follow.
    if out
        .write_all(text.as_bytes())
        .and_then(|()| out.flush())
        .is_err()
    {
        return 1;
    }
    if code == 1 {
        for reason in failures {
            let _ = writeln!(diag, "benchmark failed: {reason}");
        }
    } else if code != 0 {
        let _ = writeln!(diag, "parity check failed: {failures:?}");
    }
    code
}

/// Plain-text summary of the medians and ratios.
pub fn summary(report: &Report) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    let s = &report.sections;
    let _ = writeln!(
        out,
        "archway-data bench ({} profile, {} trials) parity: {}",
        report.host.profile,
        report.config.trials,
        if report.parity_ok {
            "ok".to_string()
        } else {
            format!("FAILED {:?}", report.parity_failures)
        }
    );
    let scale = &s.manifest_scale;
    let _ = writeln!(
        out,
        "\n[manifest_scale] {} connectors, {} backfill chunks | p50 {:.3} ms | p95 {:.3} ms",
        scale.connectors, scale.planned_chunks, scale.p50_ms, scale.timing.p95_ms
    );
    let native = &s.native_rest_vs_worker;
    let _ = writeln!(
        out,
        "\n[native_rest_vs_worker] local manifest + DuckDB rebuild, no HTTP | direct {:.3} ms | with prewarmed job {:.3} ms (prewarm alone {:.3} ms) | with cold subprocess {:.3} ms",
        native.direct.median_ms,
        native.prewarmed_worker.median_ms,
        native.prewarm.median_ms,
        native.cold_subprocess.median_ms
    );
    for w in &s.compiled_dag {
        let _ = writeln!(
            out,
            "\n[compiled_dag] {} ({} tables, {} views; profile comparison)\n  baseline {:.1} ms | single-tx 1 thread {:.1} ms | optimized {:.1} ms | +stamp {:.1} ms | skip {:.3} ms (engine {:.3} ms)\n  verify double {:.3} ms | single {:.3} ms | value parity: {}",
            w.workload,
            w.tables_created,
            w.views_created,
            w.baseline_legacy.median_ms,
            w.single_transaction_1_thread.median_ms,
            w.optimized.median_ms,
            w.optimized_with_stamp.median_ms,
            w.skip_if_unchanged.median_ms,
            w.skip_if_unchanged_engine_only.median_ms,
            w.verify_double_parse.median_ms,
            w.verify_single_parse.median_ms,
            w.parity_ok
        );
        for sp in &w.speedups {
            let _ = writeln!(out, "  {}", speedup_line(sp));
        }
    }
    for sc in &s.worker_pool {
        let _ = writeln!(
            out,
            "\n[worker_pool] {} ({} jobs/trial; result parity: {})",
            sc.scenario, sc.jobs_per_trial, sc.parity_ok
        );
        for v in &sc.variants {
            let _ = writeln!(
                out,
                "  {:16} job1 {:.1} ms | total {:.1} ms{} | cold spawns/trial {:?}",
                v.variant,
                v.job1.median_ms,
                v.jobs_total.median_ms,
                match (&v.prewarm, &v.prewarm_plus_jobs_total) {
                    (Some(p), Some(i)) => format!(
                        " | prewarm {:.1} ms | prewarm+jobs {:.1} ms",
                        p.median_ms, i.median_ms
                    ),
                    _ => String::new(),
                },
                v.cold_spawns_per_trial
            );
        }
        for sp in &sc.speedups {
            let _ = writeln!(out, "  {}", speedup_line(sp));
        }
    }
    let sv = &s.store_views;
    let _ = writeln!(
        out,
        "\n[store_views] {} connectors x {} orders: bootstrap_sql {:.1} ms | snapshot_copy {:.1} ms | mode parity: {}",
        sv.connectors,
        sv.orders_per_connector,
        sv.bootstrap_sql.median_ms,
        sv.snapshot_copy.median_ms,
        sv.parity_ok
    );
    for i in &s.iceberg_export {
        let _ = writeln!(
            out,
            "\n[iceberg_export] {} rows: publish {:.1} ms ({:.0} rows/s, {:.2} MB/s) | parity {:.1} ms | parity ok: {}",
            i.rows,
            i.publish.median_ms,
            i.rows_per_sec,
            i.mb_per_sec,
            i.parity_verification.median_ms,
            i.parity_ok
        );
    }
    out
}

fn speedup_line(sp: &stats::Speedup) -> String {
    match sp.ratio {
        Some(r) => format!(
            "{} -> {}: {r:.2}x ({})",
            sp.baseline, sp.candidate, sp.verdict
        ),
        None => format!("{} -> {}: n/a ({})", sp.baseline, sp.candidate, sp.verdict),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stats::Stats;

    fn report(sections: Sections) -> Report {
        let parity_failures = sections.parity_failures();
        Report {
            schema: "archway.bench-report/1",
            config: Config::quick(),
            host: Host {
                os: "test",
                arch: "test",
                available_parallelism: 1,
                default_dag_threads: 1,
                profile: "debug",
            },
            parity_ok: parity_failures.is_empty(),
            parity_failures,
            sections,
            notes: Vec::new(),
        }
    }

    fn store(parity_ok: bool) -> store::StoreViewsBench {
        store::StoreViewsBench {
            connectors: 3,
            orders_per_connector: 1,
            bootstrap_sql: Stats::from_samples(vec![1.0]),
            snapshot_copy: Stats::from_samples(vec![1.0]),
            bootstrap_catalog_bytes: 1,
            snapshot_bytes: 1,
            parity: Vec::new(),
            revenue_sums: Vec::new(),
            parity_failures: if parity_ok {
                Vec::new()
            } else {
                vec!["trial 1: injected".into()]
            },
            parity_ok,
            speedups: Vec::new(),
        }
    }

    fn sections(store_ok: bool) -> Sections {
        let timing = || Stats::from_samples(vec![1.0]);
        Sections {
            manifest_scale: manifest_scale::ManifestScale {
                connectors: 64,
                planned_chunks: 320,
                p50_ms: 1.0,
                timing: timing(),
            },
            native_rest_vs_worker: worker::startup::Startup {
                workload: "manifest_and_duckdb_rebuild",
                direct: timing(),
                prewarm: timing(),
                prewarmed_worker: timing(),
                cold_subprocess: timing(),
                parity_ok: true,
            },
            compiled_dag: Vec::new(),
            worker_pool: Vec::new(),
            store_views: store(store_ok),
            iceberg_export: Vec::new(),
        }
    }

    #[test]
    fn any_parity_failure_fails_the_exit_code_but_keeps_the_report() {
        let ok = report(sections(true));
        assert!(ok.parity_ok);
        assert_eq!(ok.exit_code(), 0);
        let bad = report(sections(false));
        assert!(!bad.parity_ok);
        assert_eq!(
            bad.parity_failures,
            ["store_views", "store_views:trial 1: injected"]
        );
        assert_eq!(bad.exit_code(), 3);
        assert!(markdown(&bad).contains("Parity failed"));
        // The failing report still serializes in full.
        let json = serde_json::to_value(&bad).unwrap();
        assert_eq!(json["parity_ok"], false);
        assert!(json["sections"]["store_views"].is_object());
    }
}
