//! Compiled DAG: pre-M3 baseline vs verified-once single-transaction multi-thread build vs
//! the skip-if-unchanged stamp.
use crate::Config;
use crate::fixtures::{commerce_dag, commerce_raw_db, err, manifest, model_row_counts, scratch};
use crate::parity::{VariantParity, compare_databases};
use crate::stats::{Speedup, Stats, ms_since};
use archway_data_engine::{
    DagExecutionOptions, VerifiedCompiledDag, execute_compiled_dag_with_options,
    execute_verified_compiled_dag_with_options, load_and_verify_compiled_dag,
    load_verified_compiled_dag,
};
use serde::Serialize;
use std::{fs, time::Instant};

#[derive(Debug, Serialize)]
pub struct DagWorkload {
    pub workload: String,
    pub models: usize,
    pub orders: usize,
    pub tables_created: usize,
    pub views_created: usize,
    pub optimized_threads: usize,
    /// `baseline_legacy` vs `optimized` is a *profile* comparison inside the current crate
    /// (the pre-M3 execution profile replayed through today's code), not a measurement
    /// of the previous release.
    pub comparison_kind: &'static str,
    /// `load_and_verify_compiled_dag` + `execute_compiled_dag_with_options(legacy)`:
    /// two SQL AST passes, 1 DuckDB thread, one auto-commit per statement.
    pub baseline_legacy: Stats,
    /// `load_verified_compiled_dag` + `execute_verified_compiled_dag_with_options(default)`:
    /// one AST pass, single transaction, multi-threaded DuckDB.
    pub optimized: Stats,
    /// Ablation: single transaction and one AST pass, but 1 DuckDB thread.
    pub single_transaction_1_thread: Stats,
    /// The same optimized build with `skip_if_unchanged` (stamp written, untimed priming run).
    pub optimized_with_stamp: Stats,
    /// Load + skip-if-unchanged tick on unchanged inputs (end to end).
    pub skip_if_unchanged: Stats,
    /// The engine's own `wall_ms` for the skip tick (lock + 3 file hashes + stamp read).
    pub skip_if_unchanged_engine_only: Stats,
    /// Verification only: load + verify twice (pre-M3) vs load + verify once.
    pub verify_double_parse: Stats,
    pub verify_single_parse: Stats,
    pub raw_db_bytes: u64,
    pub analytics_db_bytes: u64,
    /// Every model's row count is identical between the baseline and optimized outputs.
    pub output_row_counts_match: bool,
    /// Value-level parity of every variant's output against the retained baseline output
    /// (bidirectional `EXCEPT ALL` + row counts for every table and view), checked after
    /// every run, outside the timed interval.
    pub parity: Vec<VariantParity>,
    /// Every variant matched the baseline on every run, every stamped build rebuilt and
    /// every skip tick skipped.
    pub parity_ok: bool,
    pub speedups: Vec<Speedup>,
}

pub fn run(config: &Config) -> Result<Vec<DagWorkload>, String> {
    config
        .dag_workloads
        .iter()
        .map(|&(models, orders)| workload(config, models, orders))
        .collect()
}

fn workload(config: &Config, models: usize, orders: usize) -> Result<DagWorkload, String> {
    let s = scratch()?;
    let manifest = manifest(&s.root, &["shop"], "bootstrap_sql")?;
    let connector = manifest.connector("shop").ok_or("connector")?;
    let raw = s.root.join("raw_shop.duckdb");
    commerce_raw_db(&raw, orders)?;
    let doc = commerce_dag(models, "bench-key");
    let dag_path = s.root.join("compiled-dag.json");
    fs::write(&dag_path, serde_json::to_vec(&doc).map_err(err)?).map_err(err)?;

    let legacy = DagExecutionOptions::legacy();
    let optimized = DagExecutionOptions::default();
    let one_thread = DagExecutionOptions {
        threads: 1,
        ..optimized
    };
    let stamped = DagExecutionOptions {
        skip_if_unchanged: true,
        ..optimized
    };
    let baseline_once = || -> Result<f64, String> {
        let t0 = Instant::now();
        let dag = load_and_verify_compiled_dag(&dag_path, "bench-key", "bench").map_err(err)?;
        execute_compiled_dag_with_options(&manifest, connector, &dag, &raw, &legacy)
            .map_err(err)?;
        Ok(ms_since(t0))
    };
    let optimized_once = |options: &DagExecutionOptions| -> Result<(f64, f64, bool), String> {
        let t0 = Instant::now();
        let dag = load_verified_compiled_dag(&dag_path, "bench-key", "bench").map_err(err)?;
        let report =
            execute_verified_compiled_dag_with_options(&manifest, connector, &dag, &raw, options)
                .map_err(err)?;
        Ok((ms_since(t0), report.wall_ms, report.skipped_unchanged))
    };

    // Untimed warm-up of the baseline, the 1-thread ablation and the optimized path (page
    // cache, DuckDB extension registry). Stamped/skip variants are primed by the trials.
    baseline_once()?;
    let target = manifest.work_root.join("analytics").join("shop.duckdb");
    let baseline_counts = model_row_counts(&target, &doc)?;
    // Retain the baseline output; every later output is compared against it.
    let retained_dir = s.root.join("retained-baseline");
    fs::create_dir_all(&retained_dir).map_err(err)?;
    let retained = retained_dir.join("shop.duckdb");
    fs::copy(&target, &retained).map_err(err)?;
    let relations: Vec<(String, String)> = doc["nodes"]
        .as_array()
        .ok_or("nodes")?
        .iter()
        .map(|n| {
            Ok((
                n["schema"].as_str().ok_or("schema")?.to_string(),
                n["alias"].as_str().ok_or("alias")?.to_string(),
            ))
        })
        .collect::<Result<_, String>>()?;
    let [mut p_base, mut p_one, mut p_opt, mut p_stamp, mut p_skip] = [
        "baseline_legacy",
        "single_transaction_1_thread",
        "optimized",
        "optimized_with_stamp",
        "skip_if_unchanged",
    ]
    .map(VariantParity::new);
    // Untimed: compare the published analytics DB with the retained baseline.
    let verify = |p: &mut VariantParity| -> Result<(), String> {
        p.record(compare_databases(&retained, &target, &relations)?);
        Ok(())
    };
    optimized_once(&one_thread)?;
    verify(&mut p_one)?;
    optimized_once(&optimized)?;
    verify(&mut p_opt)?;
    let optimized_counts = model_row_counts(&target, &doc)?;

    // Interleave trials so drift (thermal, page cache) hits both variants equally.
    let (mut base, mut opt, mut stamp, mut one) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for _ in 0..config.trials {
        base.push(baseline_once()?);
        verify(&mut p_base)?;
        one.push(optimized_once(&one_thread)?.0);
        verify(&mut p_one)?;
        let (ms, _, skipped) = optimized_once(&optimized)?;
        if skipped {
            p_opt.fail("optimized build unexpectedly skipped");
        }
        opt.push(ms);
        verify(&mut p_opt)?;
        let (ms, _, skipped) = optimized_once(&stamped)?;
        if skipped {
            p_stamp.fail("stamped rebuild unexpectedly skipped");
        }
        stamp.push(ms);
        verify(&mut p_stamp)?;
    }
    // The last stamped build primed the stamp; every tick below must skip.
    let (mut skip, mut skip_engine) = (Vec::new(), Vec::new());
    for _ in 0..config.trials {
        let (ms, engine_ms, skipped) = optimized_once(&stamped)?;
        if !skipped {
            p_skip.fail("skip-if-unchanged did not skip on unchanged inputs");
        }
        skip.push(ms);
        skip_engine.push(engine_ms);
        verify(&mut p_skip)?;
    }
    let parity = vec![p_base, p_one, p_opt, p_stamp, p_skip];
    let output_row_counts_match = baseline_counts == optimized_counts;
    let parity_ok = output_row_counts_match && parity.iter().all(|p| p.ok);

    let (mut double, mut single) = (Vec::new(), Vec::new());
    for _ in 0..config.trials {
        let t0 = Instant::now();
        let dag = load_and_verify_compiled_dag(&dag_path, "bench-key", "bench").map_err(err)?;
        VerifiedCompiledDag::verify(dag).map_err(err)?;
        double.push(ms_since(t0));
        let t0 = Instant::now();
        load_verified_compiled_dag(&dag_path, "bench-key", "bench").map_err(err)?;
        single.push(ms_since(t0));
    }

    let tables = doc["nodes"]
        .as_array()
        .ok_or("nodes")?
        .iter()
        .filter(|n| n["materialized"] == "table" || n["promote_to_table"] == true)
        .count();
    let base = Stats::from_samples(base);
    let opt = Stats::from_samples(opt);
    let one = Stats::from_samples(one);
    let stamp = Stats::from_samples(stamp);
    let skip = Stats::from_samples(skip);
    let skip_engine = Stats::from_samples(skip_engine);
    let double = Stats::from_samples(double);
    let single = Stats::from_samples(single);
    let speedups = vec![
        Speedup::new("baseline_legacy", &base, "optimized", &opt),
        Speedup::new(
            "baseline_legacy",
            &base,
            "single_transaction_1_thread",
            &one,
        ),
        Speedup::new("baseline_legacy", &base, "optimized_with_stamp", &stamp),
        Speedup::new("baseline_legacy", &base, "skip_if_unchanged", &skip),
        Speedup::new(
            "verify_double_parse",
            &double,
            "verify_single_parse",
            &single,
        ),
    ];
    Ok(DagWorkload {
        workload: format!("{models}_model_commerce_{orders}_orders"),
        models,
        orders,
        tables_created: tables,
        views_created: models - tables,
        optimized_threads: optimized.threads,
        comparison_kind: "profile_comparison",
        baseline_legacy: base,
        optimized: opt,
        single_transaction_1_thread: one,
        optimized_with_stamp: stamp,
        skip_if_unchanged: skip,
        skip_if_unchanged_engine_only: skip_engine,
        verify_double_parse: double,
        verify_single_parse: single,
        raw_db_bytes: fs::metadata(&raw).map_err(err)?.len(),
        analytics_db_bytes: fs::metadata(&target).map_err(err)?.len(),
        output_row_counts_match,
        parity,
        parity_ok,
        speedups,
    })
}
