//! Store views: `bootstrap_sql` (catalog table + ATTACH script) vs `snapshot_copy` (every
//! relation copied into one self-contained file) across 3 connectors. This is a mode
//! comparison of the current engine, not a before/after measurement.
use crate::Config;
use crate::fixtures::{commerce_dag, commerce_raw_db, err, manifest, scratch};
use crate::parity::{RelationParity, compare_on};
use crate::stats::{Speedup, Stats, ms_since};
use archway_data_engine::{
    VerifiedCompiledDag, execute_verified_compiled_dag, refresh_store_views,
};
use archway_data_ledger::SyncLedger;
use duckdb::Connection;
use serde::Serialize;
use std::{fs, path::Path, time::Instant};

#[derive(Debug, Serialize)]
pub struct StoreViewsBench {
    pub connectors: usize,
    pub orders_per_connector: usize,
    pub bootstrap_sql: Stats,
    pub snapshot_copy: Stats,
    pub bootstrap_catalog_bytes: u64,
    pub snapshot_bytes: u64,
    /// Every relation of every connector read back through both modes: the
    /// `bootstrap_sql` script (`attach_store.sql`) and the `snapshot_copy` file, compared
    /// with bidirectional `EXCEPT ALL` and row counts, plus revenue sums from each side.
    /// Checked after the warm-up and after **every** timed trial, outside the timed
    /// interval; these are the last trial's results.
    pub parity: Vec<RelationParity>,
    pub revenue_sums: Vec<RevenueSum>,
    /// Every mismatch seen in any verification (`trial N: what`), never overwritten by a
    /// later trial. Empty exactly when `parity_ok`.
    pub parity_failures: Vec<String>,
    pub parity_ok: bool,
    pub speedups: Vec<Speedup>,
}

/// Exact `DECIMAL` revenue total of one relation as read through each mode.
#[derive(Debug, Clone, Serialize)]
pub struct RevenueSum {
    pub relation: String,
    pub bootstrap_sql: String,
    pub snapshot_copy: String,
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Query both store modes back through DuckDB and compare them relation by relation.
fn verify_modes(
    dir: &Path,
    script: &str,
    snapshot: &str,
    connectors: &[&str],
    relations: &[(String, String)],
) -> Result<(Vec<RelationParity>, Vec<RevenueSum>), String> {
    let con = Connection::open_in_memory().map_err(err)?;
    let snapshot = dir.join(snapshot);
    let snapshot = snapshot.to_str().ok_or("non-UTF-8 path")?;
    con.execute_batch(&format!(
        "ATTACH '{}' AS parity_snapshot (READ_ONLY)",
        snapshot.replace('\'', "''")
    ))
    .map_err(err)?;
    // The published bootstrap script: ATTACHes the catalog and every analytics DB
    // read-only, then disables external access.
    let script = fs::read_to_string(dir.join(script)).map_err(err)?;
    con.execute_batch(&script).map_err(err)?;
    let (mut parity, mut sums) = (Vec::new(), Vec::new());
    for alias in connectors {
        for (schema, name) in relations {
            let boot = format!("{}.{}.{}", quote(alias), quote(schema), quote(name));
            let snap = format!("parity_snapshot.{}.{}", quote(alias), quote(name));
            let label = format!("{alias}.{schema}.{name}");
            parity.push(compare_on(&con, &label, &boot, &snap)?);
            if name.ends_with("revenue") {
                let sum = |rel: &str| -> Result<String, String> {
                    con.query_row(
                        &format!("SELECT CAST(sum(revenue) AS VARCHAR) FROM {rel}"),
                        [],
                        |r| r.get(0),
                    )
                    .map_err(err)
                };
                sums.push(RevenueSum {
                    relation: label,
                    bootstrap_sql: sum(&boot)?,
                    snapshot_copy: sum(&snap)?,
                });
            }
        }
    }
    Ok((parity, sums))
}

/// Mismatches in one verification pass, labelled with `trial` (0 = warm-up).
fn failures_of(
    trial: usize,
    expected_relations: usize,
    parity: &[RelationParity],
    sums: &[RevenueSum],
) -> Vec<String> {
    let mut out = Vec::new();
    if parity.len() != expected_relations {
        out.push(format!(
            "trial {trial}: compared {} relations, expected {expected_relations}",
            parity.len()
        ));
    }
    for p in parity {
        if !p.ok() || p.baseline_rows <= 0 {
            out.push(format!(
                "trial {trial}: {} rows {}/{}, {} missing, {} unexpected",
                p.relation,
                p.baseline_rows,
                p.candidate_rows,
                p.baseline_minus_candidate,
                p.candidate_minus_baseline
            ));
        }
    }
    for s in sums {
        if s.bootstrap_sql != s.snapshot_copy {
            out.push(format!(
                "trial {trial}: {} revenue sum differs between modes",
                s.relation
            ));
        }
    }
    out
}

pub fn run(config: &Config) -> Result<StoreViewsBench, String> {
    run_with(config, &|_, _| Ok(()))
}

/// [`run`] with `after_trial(trial, snapshot_path)` called after each timed trial's
/// refreshes and before that trial's (untimed) parity check. Used to inject faults.
pub fn run_with(
    config: &Config,
    after_trial: &dyn Fn(usize, &Path) -> Result<(), String>,
) -> Result<StoreViewsBench, String> {
    const CONNECTORS: [&str; 3] = ["shop_a", "shop_b", "shop_c"];
    let s = scratch()?;
    let bootstrap = manifest(&s.root, &CONNECTORS, "bootstrap_sql")?;
    let snapshot = manifest(&s.root, &CONNECTORS, "snapshot_copy")?;
    let doc = commerce_dag(3, "store-key");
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
    let dag: archway_data_core::CompiledDag = serde_json::from_value(doc).map_err(err)?;
    let dag = VerifiedCompiledDag::verify(dag).map_err(err)?;
    for name in CONNECTORS {
        let raw = s.root.join(format!("raw_{name}.duckdb"));
        commerce_raw_db(&raw, config.store_orders)?;
        let connector = bootstrap.connector(name).ok_or("connector")?;
        execute_verified_compiled_dag(&bootstrap, connector, &dag, &raw).map_err(err)?;
    }
    let ledger = SyncLedger::open(&bootstrap.state_root).map_err(err)?;
    let refresh = |m| -> Result<f64, String> {
        let t0 = Instant::now();
        let report = refresh_store_views(m, &ledger).map_err(err)?;
        if report.status != "ok" || report.connectors.as_ref().map(Vec::len) != Some(3) {
            return Err("store views refresh did not publish 3 connectors".into());
        }
        Ok(ms_since(t0))
    };
    let dir = bootstrap.work_root.join("analytics");
    let spec = &bootstrap.store_views;
    let verify = || {
        verify_modes(
            &dir,
            &spec.attach_sql_filename,
            &spec.snapshot_filename,
            &CONNECTORS,
            &relations,
        )
    };
    let expected = CONNECTORS.len() * relations.len();
    refresh(&bootstrap)?;
    refresh(&snapshot)?;
    let (mut parity, mut revenue_sums) = verify()?;
    let mut parity_failures = failures_of(0, expected, &parity, &revenue_sums);
    let (mut boot, mut snap) = (Vec::new(), Vec::new());
    let snapshot_path = dir.join(&spec.snapshot_filename);
    for trial in 1..=config.trials {
        boot.push(refresh(&bootstrap)?);
        snap.push(refresh(&snapshot)?);
        after_trial(trial, &snapshot_path)?;
        // Outside the timed interval; a later refresh can never hide this trial's result.
        (parity, revenue_sums) = verify()?;
        parity_failures.extend(failures_of(trial, expected, &parity, &revenue_sums));
    }
    let parity_ok = parity_failures.is_empty();
    let size = |name: &str| fs::metadata(dir.join(name)).map(|m| m.len()).map_err(err);
    let boot = Stats::from_samples(boot);
    let snap = Stats::from_samples(snap);
    Ok(StoreViewsBench {
        connectors: CONNECTORS.len(),
        orders_per_connector: config.store_orders,
        bootstrap_catalog_bytes: size(&bootstrap.store_views.catalog_filename)?,
        snapshot_bytes: size(&bootstrap.store_views.snapshot_filename)?,
        parity,
        revenue_sums,
        parity_failures,
        parity_ok,
        speedups: vec![Speedup::new("snapshot_copy", &snap, "bootstrap_sql", &boot)],
        bootstrap_sql: boot,
        snapshot_copy: snap,
    })
}
