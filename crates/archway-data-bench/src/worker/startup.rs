//! Startup comparison for builds without the REST transport. All three paths rebuild
//! the same local DuckDB file. A synthetic job adds process or RPC cost, never HTTP.
use super::{job, prewarm, venv};
use crate::fixtures::{
    commerce_dag, commerce_raw_db, err, manifest_document, model_row_counts, scratch,
};
use crate::parity::compare_databases;
use crate::stats::{Stats, ms_since};
use archway_data_engine::{execute_verified_compiled_dag, load_verified_compiled_dag};
use archway_data_manifest::parse_manifest_bytes;
use archway_data_worker::{WorkerExecutor, WorkerMode, WorkerPoolConfig};
use serde::Serialize;
use std::{fs, time::Instant};

#[derive(Debug, Serialize)]
pub struct Startup {
    pub workload: &'static str,
    pub direct: Stats,
    pub prewarm: Stats,
    pub prewarmed_worker: Stats,
    pub cold_subprocess: Stats,
    pub parity_ok: bool,
}

pub async fn run(trials: usize) -> Result<Startup, String> {
    let s = scratch()?;
    let env = venv(0.0)?;
    let doc = manifest_document(&s.root, &["shop"], "bootstrap_sql")?;
    let bytes = serde_json::to_vec(&doc).map_err(err)?;
    let raw = s.root.join("raw_shop.duckdb");
    commerce_raw_db(&raw, 3)?;
    let dag = commerce_dag(3, "bench-key");
    let path = s.root.join("compiled-dag.json");
    fs::write(&path, serde_json::to_vec(&dag).map_err(err)?).map_err(err)?;
    let rebuild = |manifest: &archway_data_manifest::StoreManifest| {
        let connector = manifest.connector("shop").ok_or("missing shop")?;
        let verified = load_verified_compiled_dag(&path, "bench-key", "bench").map_err(err)?;
        execute_verified_compiled_dag(manifest, connector, &verified, &raw).map_err(err)
    };
    let baseline = rebuild(&parse_manifest_bytes(&bytes).map_err(err)?)?;
    let retained = s.root.join("baseline.duckdb");
    fs::copy(baseline.analytics_db_path, &retained).map_err(err)?;
    let mut parity_ok = model_row_counts(&retained, &dag)? == [3, 1, 1];
    let relations = [
        ("staging".into(), "stg_orders".into()),
        ("marts".into(), "customer_revenue".into()),
        ("marts".into(), "daily_revenue".into()),
    ];
    let mut direct = Vec::new();
    let mut warm = Vec::new();
    let mut cold = Vec::new();
    let mut startup = Vec::new();
    for _ in 0..trials {
        for (mode, samples) in [
            (None, &mut direct),
            (Some(WorkerMode::WarmPool), &mut warm),
            (Some(WorkerMode::SubprocessFallback), &mut cold),
        ] {
            let exec = mode
                .map(|m| WorkerExecutor::new(m, WorkerPoolConfig::default()))
                .transpose()
                .map_err(err)?;
            if let Some(worker) = &exec
                && worker.mode() == WorkerMode::WarmPool
            {
                let (ms, spawns) = prewarm(worker, &env, "shop").await?;
                startup.push(ms);
                parity_ok &= spawns == 1;
            }
            let start = Instant::now();
            let manifest = parse_manifest_bytes(&bytes).map_err(err)?;
            let outcome = match &exec {
                None => None,
                Some(worker) => Some(
                    worker
                        .execute(job(&env.python, &env.config_path, "shop"))
                        .await
                        .map_err(err)?,
                ),
            };
            let report = rebuild(&manifest)?;
            samples.push(ms_since(start));
            if let (Some(worker), Some(out)) = (exec, outcome) {
                worker.shutdown().await;
                parity_ok &= out.success
                    && out.worker_reused == (worker.mode() == WorkerMode::WarmPool)
                    && out.result.is_some_and(|r| {
                        r.status == "native_loaded"
                            && r.rows_loaded == Some(3)
                            && r.tables_touched == ["orders"]
                    });
            }
            parity_ok &= report.models_executed == 3 && !report.skipped_unchanged;
            parity_ok &= compare_databases(&retained, &report.analytics_db_path, &relations)?
                .iter()
                .all(|p| p.ok());
        }
    }
    Ok(Startup {
        workload: "manifest_and_duckdb_rebuild",
        direct: Stats::from_samples(direct),
        prewarm: Stats::from_samples(startup),
        prewarmed_worker: Stats::from_samples(warm),
        cold_subprocess: Stats::from_samples(cold),
        parity_ok,
    })
}
