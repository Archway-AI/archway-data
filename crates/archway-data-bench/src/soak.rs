//! Deterministic, forced scheduler ticks against one evolving loopback source.
mod disk;
mod mock;
mod parity;
mod process;
mod resources;

use crate::fixtures::{err, scratch};
use crate::provenance::Provenance;
use crate::stats::{ms_since, round3};
use archway_data_core::pyfmt::sha256_hex;
use archway_data_ledger::{RawGeneration, SyncLedger};
use mock::{MockStore, Server, Traffic, timestamp};
use process::Cli;
use resources::{CycleMetrics, ResourceBudgets};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, mpsc};
use std::time::Instant;

const DB: &str = "work/duckdb/shopify.duckdb";
const MAX_AMPLIFICATION: f64 = 5.0;
type Totals = BTreeMap<String, (i64, i64)>;

pub(super) struct Profile {
    pub cycles: usize,
    pub batch: usize,
    workload_id: String,
    kills: Vec<usize>,
    failures: &'static [usize],
    throttles: &'static [usize],
}

impl Profile {
    pub(super) fn new(
        quick: bool,
        extended: bool,
        cycles: Option<usize>,
        batch: Option<usize>,
    ) -> Self {
        if extended {
            return Self {
                cycles: 24,
                batch: 500,
                workload_id: "shopify-soak-extended-24c".into(),
                kills: vec![4, 10, 16, 22],
                failures: &[3, 9, 15, 21],
                throttles: &[1, 7, 13, 19],
            };
        }
        let cycles = cycles.unwrap_or(if quick { 4 } else { 6 });
        let batch = batch.unwrap_or(if quick { 60 } else { 500 });
        let workload_id = match (cycles, batch) {
            (4, 60) => "shopify-soak-quick-4c".into(),
            (6, 500) => "shopify-soak-standard-6c".into(),
            _ => format!("shopify-soak-custom-{cycles}c-{batch}"),
        };
        Self {
            cycles,
            batch,
            workload_id,
            kills: vec![2, cycles.min(4)],
            failures: &[3],
            throttles: &[1],
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    Initial,
    Throttle,
    EditUnserved,
    Kill,
    Fail,
    Normal,
}

fn production_sha(db: &Path) -> Result<String, String> {
    if db.with_extension("duckdb.wal").try_exists().map_err(err)? {
        return Err("unexpected production WAL".into());
    }
    Ok(sha256_hex(&fs::read(db).map_err(err)?))
}

fn ledger_generation(root: &Path) -> Result<RawGeneration, String> {
    SyncLedger::open_read_only(root.join("state"))
        .map_err(err)?
        .raw_generation("shopify")
        .map_err(err)?
        .ok_or_else(|| "missing Shopify generation".into())
}

impl Cli {
    fn successful(&mut self, root: &Path, args: &[&str]) -> Result<String, String> {
        let (status, text, stderr) = self.run(root, args, None)?;
        if !status.success() {
            return Err(format!(
                "archway-data {} exited with {status}: {stderr}",
                args[0]
            ));
        }
        Ok(text)
    }

    fn generation(&mut self, root: &Path) -> Result<RawGeneration, String> {
        let text = self.successful(
            root,
            &[
                "generations",
                "--manifest",
                "manifest.json",
                "--format",
                "json",
            ],
        )?;
        let report: Value = serde_json::from_str(&text).map_err(err)?;
        let record = ledger_generation(root)?;
        let sha = production_sha(&root.join(DB))?;
        if !record.complete_sync_verified
            || record.generation_sha256 != sha
            || !report["generations"].as_array().is_some_and(|rows| {
                rows.iter().any(|row| {
                    row["connector"] == "shopify"
                        && row["complete_sync_verified"] == true
                        && row["generation_sha256"] == sha
                        && row["run_id"] == record.run_id
                })
            })
        {
            return Err("production does not match a verified Shopify generation".into());
        }
        Ok(record)
    }

    fn sync(
        &mut self,
        root: &Path,
        server: &Server,
        attempt: Attempt,
        since: u64,
    ) -> Result<Traffic, String> {
        let (result, traffic) = std::thread::scope(|scope| {
            let (blocked, gate) = mpsc::channel();
            let (stop, done) = mpsc::channel();
            let worker = scope.spawn(move || server.serve(attempt, since, blocked, done));
            let result = self.run(
                root,
                &["sync", "--manifest", "manifest.json", "--force"],
                (attempt == Attempt::Kill).then_some(&gate),
            );
            let _ = stop.send(());
            (result, worker.join())
        });
        let (status, text, stderr) = result?;
        let traffic = traffic
            .map_err(|_| "GraphQL server panicked")?
            .map_err(|e| format!("{attempt:?} sync ({status}): {e}: {stderr}"))?;
        if attempt == Attempt::Kill {
            return Ok(traffic);
        }
        let receipt: Value = serde_json::from_str(&text)
            .map_err(|e| format!("invalid sync receipt ({status}): {e}: {stderr}"))?;
        if attempt == Attempt::Fail {
            if status.code() != Some(1)
                || receipt["connectors_failed"] != 1
                || traffic.failures == 0
            {
                return Err(format!(
                    "persistent HTTP 500 did not fail the staged sync ({status}): {stderr}"
                ));
            }
        } else if !status.success()
            || receipt["status"] != "ok"
            || receipt["connectors_ok"] != 1
            || receipt["connectors"][0]["rows_loaded"] != traffic.rows
        {
            return Err(format!("incomplete {attempt:?} sync ({status}): {stderr}"));
        }
        Ok(traffic)
    }
}

// This CLI records only the current raw generation. Keep the previous verified
// bytes and ledger row together, without rewinding the sync history.
struct Checkpoint {
    bytes: Vec<u8>,
    generation: RawGeneration,
}

impl Checkpoint {
    fn save(root: &Path, generation: RawGeneration) -> Result<Self, String> {
        Ok(Self {
            bytes: fs::read(root.join(DB)).map_err(err)?,
            generation,
        })
    }

    fn restore(self, root: &Path, cli: &mut Cli) -> Result<(), String> {
        if sha256_hex(&self.bytes) != self.generation.generation_sha256 {
            return Err("corrupt rollback snapshot".into());
        }
        let work_bytes = process::bytes(&root.join("work")).map_err(err)?;
        cli.peak_disk = cli.peak_disk.max(work_bytes + self.bytes.len() as u64);
        archway_data_core::fs_safe::atomic_write_0600(&root.join(DB), &self.bytes).map_err(err)?;
        SyncLedger::open(root.join("state"))
            .map_err(err)?
            .record_raw_generation(&self.generation)
            .map_err(err)
    }
}

#[derive(Serialize)]
pub(super) struct Report {
    schema: &'static str,
    // Legacy alias for bench_build_profile. A supplied CLI can be built separately.
    build_profile: &'static str,
    bench_build_profile: &'static str,
    binary_version: String,
    provenance: Provenance,
    cycle_metrics: Vec<CycleMetrics>,
    resource_budgets: ResourceBudgets,
    /// Read-only staging and blocked-directory write failures, not literal ENOSPC.
    disk_pressure_drill_passed: bool,
    http_500_cycles: &'static [usize],
    cycles_completed: usize,
    orders_final: usize,
    total_rows_final: usize,
    mutations_applied: usize,
    http_429_recovered: usize,
    http_500_responses: usize,
    sigkill_cycles: Vec<usize>,
    sigkills_injected: usize,
    sigkills_recovered: usize,
    production_preserved_on_kill: bool,
    failed_stage_preserved_production: bool,
    verified_generations: usize,
    rollback_drill_passed: bool,
    rollback_method: &'static str,
    exact_dataset_equality: bool,
    recovery_ms: Vec<f64>,
    recovery_max_ms: f64,
    restore_drill_ms: f64,
    total_wall_ms: f64,
    throughput_rows_per_sec: f64,
    upstream_requests_total: usize,
    upstream_requests_clean_reference: usize,
    request_amplification_ratio: f64,
    peak_rss_mib: f64,
    rss_method: &'static str,
    peak_disk_bytes: u64,
    steady_state_db_bytes: u64,
    storage_amplification_ratio: f64,
    table_parity: Vec<parity::TableParity>,
}

impl Report {
    pub(super) fn budget_failure(&self) -> Option<&str> {
        self.resource_budgets.failure.as_deref()
    }

    pub(super) fn failures(&self) -> Vec<String> {
        self.table_parity
            .iter()
            .filter(|t| !t.passed())
            .map(|t| t.table.clone())
            .collect()
    }

    pub(super) fn markdown(&self) -> String {
        use std::fmt::Write;
        let mut out =
            String::from("## Shopify operational soak\n\n| Metric | Result |\n| --- | --- |\n");
        self.provenance.markdown(&mut out);
        let mut row = |label: &str, value: &dyn std::fmt::Display| {
            let _ = writeln!(out, "| {label} | {value} |");
        };
        row("Bench build profile", &self.bench_build_profile);
        row("CLI", &self.binary_version);
        row("Cycles", &self.cycles_completed);
        row(
            "Final orders / rows",
            &format_args!("{} / {}", self.orders_final, self.total_rows_final),
        );
        row("Upstream mutations", &self.mutations_applied);
        row("HTTP 429 recovered", &self.http_429_recovered);
        row(
            "HTTP 500 cycles",
            &format_args!("{:?}", self.http_500_cycles),
        );
        row("HTTP 500 responses", &self.http_500_responses);
        row(
            "SIGKILL recovered / injected",
            &format_args!("{} / {}", self.sigkills_recovered, self.sigkills_injected),
        );
        row(
            "Interrupted cycles",
            &format_args!("{:?}", self.sigkill_cycles),
        );
        row(
            "Production preserved on kill",
            &self.production_preserved_on_kill,
        );
        row(
            "Production preserved on HTTP 500",
            &self.failed_stage_preserved_production,
        );
        row(
            "Recovery times (ms)",
            &format_args!("{:?}", self.recovery_ms),
        );
        row("Maximum recovery (ms)", &self.recovery_max_ms);
        row(
            "Verified generations before rollback",
            &self.verified_generations,
        );
        row(
            "Rollback passed",
            &format_args!("{} ({})", self.rollback_drill_passed, self.rollback_method),
        );
        row("Forward restore (ms)", &self.restore_drill_ms);
        row("Total wall time (ms)", &self.total_wall_ms);
        row("Final rows per wall second", &self.throughput_rows_per_sec);
        row(
            "Requests, soak / clean reference",
            &format_args!(
                "{} / {}",
                self.upstream_requests_total, self.upstream_requests_clean_reference
            ),
        );
        row(
            "Request amplification",
            &format_args!("{:.3}x", self.request_amplification_ratio),
        );
        row(
            "Peak child RSS (MiB)",
            &format_args!("{} (`{}`)", self.peak_rss_mib, self.rss_method),
        );
        row(
            "Peak work directory / final database (bytes)",
            &format_args!("{} / {}", self.peak_disk_bytes, self.steady_state_db_bytes),
        );
        row(
            "Storage amplification",
            &format_args!("{:.3}x", self.storage_amplification_ratio),
        );
        row(
            "Disk pressure drill passed",
            &self.disk_pressure_drill_passed,
        );
        let b = &self.resource_budgets;
        row("Peak RSS limit (MiB)", &b.max_rss_mib_budget);
        row(
            "Late / early mean RSS and limit",
            &format_args!(
                "{:.3}x / {}x",
                b.rss_growth_ratio, b.rss_growth_ratio_budget
            ),
        );
        row(
            "Storage amplification limit",
            &format_args!("{}x", b.storage_amplification_budget),
        );
        row(
            "Largest ledger increase / limit (bytes per cycle)",
            &format_args!(
                "{} / {}",
                b.max_ledger_growth_bytes, b.ledger_bytes_per_cycle_budget
            ),
        );
        row("Ledger size limit (bytes)", &b.max_ledger_bytes_budget);
        row(
            "Longest recovery / limit (ms)",
            &format_args!("{} / {}", b.max_recovery_ms, b.max_recovery_ms_budget),
        );
        row("All budgets passed", &b.all_budgets_passed);
        row("Exact dataset equality", &self.exact_dataset_equality);
        out.push_str("\n| Cycle | Orders | Wall (ms) | Child RSS (MiB) | DB bytes | Ledger bytes | Work bytes |\n| ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n");
        for m in &self.cycle_metrics {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} |",
                m.cycle,
                m.orders,
                m.wall_ms,
                m.child_rss_mib,
                m.db_bytes,
                m.ledger_bytes,
                m.work_dir_bytes
            );
        }
        out.push_str("\n| Table | Soaked rows | Reference rows | Unique keys | Equal SHA-256 | Money matches store |\n| --- | ---: | ---: | --- | --- | --- |\n");
        for t in &self.table_parity {
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} |",
                t.table,
                t.soaked_rows,
                t.reference_rows,
                t.unique_keys,
                t.digest_equal,
                t.money_matches_store
                    .map_or_else(|| "n/a".to_string(), |ok| ok.to_string())
            );
        }
        out.push_str("\nForced incremental syncs use synthetic loopback data. Wall time includes fault injection, restore, the clean sync and verification. Disk usage covers the soak work directory and the atomic restore. The fallback rollback snapshot uses benchmark memory outside child RSS. A staging write failure preserves the verified generation. A blocked directory at preflight preserves both DuckDB and SQLite bytes.\n");
        out
    }
}

pub(super) fn page_size(orders: usize) -> usize {
    100.min(orders.div_ceil(2))
}

pub(super) fn run(profile: Profile, binary: Option<PathBuf>) -> Result<Report, String> {
    let cycles = profile.cycles;
    let n = profile.batch;
    let mut cli = Cli::new(binary)?;
    let provenance = Provenance::record(&cli.binary, profile.workload_id)?;
    let start = Instant::now();
    let dir = scratch()?;
    let root = &dir.root;
    let db = root.join(DB);
    let binary_version = cli.successful(root, &["--version"])?.trim().to_owned();
    let native_rollback = cli
        .successful(root, &["--help"])?
        .lines()
        .any(|s| s.split_whitespace().next() == Some("rollback"));
    let listener = TcpListener::bind(("127.0.0.1", 0)).map_err(err)?;
    listener.set_nonblocking(true).map_err(err)?;
    let server = Server {
        listener,
        store: Arc::new(RwLock::new(MockStore::default())),
        page: page_size(n),
    };
    mock::project(root, &server.listener, server.page)?;
    let mut requests = 0;
    let mut throttles = 0;
    let mut http_500_responses = 0;
    let mut preserved_failure_cycles = Vec::new();
    let mut read_only_stage_passed = false;
    let mut cycle_metrics = Vec::with_capacity(cycles);
    let mut max_recovery_ms: f64 = 0.;
    let mut sigkill_cycles = Vec::new();
    let mut recovery_ms = Vec::new();
    let mut generations: Vec<RawGeneration> = Vec::new();
    let mut checkpoint = None;
    let mut since = 0;
    for cycle in 1..=cycles {
        let cycle_start = Instant::now();
        cli.cycle_rss = 0;
        server.store.write().map_err(err)?.advance(cycle, n);
        let disk_failure = cycle == 2;
        if disk_failure {
            // Native sync copies production to the resume stage before making
            // any HTTP request, so this failure queues nothing on the listener.
            cli.verify_stage_failure_preserves_generation(root)?;
            read_only_stage_passed = true;
        }
        let failed_stage = profile.failures.contains(&cycle);
        if failed_stage {
            let before = cli.generation(root)?;
            let failed = cli.sync(root, &server, Attempt::Fail, since)?;
            requests += failed.requests;
            http_500_responses += failed.failures;
            if cli.generation(root)? != before {
                return Err("failed stage changed production generation".into());
            }
            preserved_failure_cycles.push(cycle);
        }
        let kill = profile.kills.contains(&cycle);
        if kill {
            requests += cli.sync(root, &server, Attempt::Kill, since)?.requests;
            let active = ledger_generation(root)?;
            if generations.last() != Some(&active)
                || active.generation_sha256 != production_sha(&db)?
            {
                return Err("kill changed active generation".into());
            }
            sigkill_cycles.push(cycle);
        }
        let attempt = match cycle {
            1 => Attempt::Initial,
            3 => Attempt::EditUnserved,
            _ if profile.throttles.contains(&cycle) => Attempt::Throttle,
            _ => Attempt::Normal,
        };
        let recovery_start = Instant::now();
        let traffic = cli.sync(root, &server, attempt, since)?;
        let elapsed = ms_since(recovery_start);
        requests += traffic.requests;
        throttles += traffic.throttles;
        let generation = cli.generation(root)?;
        if generations
            .last()
            .is_some_and(|g| g.generation_sha256 == generation.generation_sha256)
        {
            return Err(format!("cycle {cycle} did not advance production"));
        }
        let (count, first): (i64, i64) = parity::open(&db)?
            .query_row(
                "SELECT count(*), max(updated_at) FILTER (WHERE id=1) FROM src_shopify.orders",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(err)?;
        if count as usize != cycle * n || first != (timestamp(1) + u64::from(cycle > 1)) as i64 {
            return Err(format!("cycle {cycle} lost an order or concurrent edit"));
        }
        if kill || failed_stage || disk_failure || traffic.throttles > 0 {
            max_recovery_ms = max_recovery_ms.max(elapsed);
        }
        if kill {
            recovery_ms.push(round3(elapsed));
        }
        if cycle == cycles - 1 && !native_rollback {
            checkpoint = Some(Checkpoint::save(root, generation.clone())?);
        }
        cycle_metrics.push(CycleMetrics::sample(
            root,
            &cli,
            cycle,
            count as usize,
            cycle_start,
        )?);
        generations.push(generation);
        since = timestamp(cycle);
    }
    if sigkill_cycles != profile.kills
        || recovery_ms.len() != sigkill_cycles.len()
        || throttles != profile.throttles.len()
    {
        return Err("fault schedule did not complete".into());
    }
    let previous = &generations[cycles - 2];
    let rollback_method = if let Some(snapshot) = checkpoint {
        snapshot.restore(root, &mut cli)?;
        "bench snapshot and ledger restore"
    } else {
        cli.successful(
            root,
            &[
                "rollback",
                "--manifest",
                "manifest.json",
                "--connector",
                "shopify",
            ],
        )?;
        "archway-data rollback"
    };
    let rolled_back = cli.generation(root)?.generation_sha256 == previous.generation_sha256;
    if !rolled_back {
        return Err("rollback did not restore the previous verified bytes".into());
    }
    let blocked_directory_passed = cli.preflight_preserves_files(root)?;
    if !blocked_directory_passed {
        return Err("disk pressure changed production DuckDB or SQLite ledger".into());
    }
    let restore_start = Instant::now();
    requests += cli
        .sync(root, &server, Attempt::Normal, timestamp(cycles - 1))?
        .requests;
    let restore_ms = ms_since(restore_start);
    let restore_drill_ms = round3(restore_ms);
    let restored = cli.generation(root)?;
    let forward_restore_passed = restored.generation_sha256 != previous.generation_sha256
        && parity::open(&db)?
            .query_row("SELECT count(*) FROM src_shopify.orders", [], |r| {
                r.get::<_, usize>(0)
            })
            .map_err(err)?
            == cycles * n;
    let disk_pressure_drill_passed =
        read_only_stage_passed && blocked_directory_passed && forward_restore_passed;
    SyncLedger::open_read_only(root.join("state"))
        .map_err(err)?
        .quick_check()
        .map_err(err)?;
    let peak_disk_bytes = cli.peak_disk;
    let steady_state_db_bytes = db.metadata().map_err(err)?.len();
    let reference = scratch()?;
    mock::project(&reference.root, &server.listener, server.page)?;
    let clean = cli
        .sync(&reference.root, &server, Attempt::Normal, 0)?
        .requests;
    let ratio = requests as f64 / clean as f64;
    if ratio > MAX_AMPLIFICATION {
        return Err(format!(
            "request amplification {ratio:.3}x exceeds {MAX_AMPLIFICATION}x"
        ));
    }
    if cli.peak_rss == 0 || peak_disk_bytes < steady_state_db_bytes {
        return Err("missing peak RSS or incomplete work directory samples".into());
    }
    let store = server.store.read().map_err(err)?;
    let table_parity = parity::compare(
        &db,
        &reference.root.join(DB),
        &store.totals(),
        &store.counts(),
    )?;
    let total_rows_final = table_parity.iter().map(|t| t.soaked_rows).sum::<usize>();
    let wall = ms_since(start);
    let peak_rss_mib = cli.peak_rss as f64 / 1048576.;
    let storage_amplification_ratio = peak_disk_bytes as f64 / steady_state_db_bytes as f64;
    let resource_budgets = ResourceBudgets::check(
        &cycle_metrics,
        peak_rss_mib,
        storage_amplification_ratio,
        max_recovery_ms.max(restore_ms),
        disk_pressure_drill_passed,
    );
    let bench_build_profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    Ok(Report {
        schema: "archway.soak-bench/1",
        build_profile: bench_build_profile,
        bench_build_profile,
        binary_version,
        provenance,
        cycle_metrics,
        resource_budgets,
        disk_pressure_drill_passed,
        http_500_cycles: profile.failures,
        cycles_completed: cycles,
        orders_final: cycles * n,
        total_rows_final,
        mutations_applied: store.mutations,
        http_429_recovered: throttles,
        http_500_responses,
        sigkills_injected: sigkill_cycles.len(),
        sigkills_recovered: recovery_ms.len(),
        production_preserved_on_kill: sigkill_cycles == profile.kills,
        sigkill_cycles,
        failed_stage_preserved_production: read_only_stage_passed
            && preserved_failure_cycles == profile.failures,
        verified_generations: generations.len(),
        rollback_drill_passed: rolled_back,
        rollback_method,
        exact_dataset_equality: table_parity.iter().all(parity::TableParity::passed),
        recovery_max_ms: recovery_ms.iter().copied().fold(0., f64::max),
        recovery_ms,
        restore_drill_ms,
        total_wall_ms: round3(wall),
        throughput_rows_per_sec: round3(total_rows_final as f64 * 1000. / wall),
        upstream_requests_total: requests,
        upstream_requests_clean_reference: clean,
        request_amplification_ratio: ratio,
        peak_rss_mib: round3(peak_rss_mib),
        rss_method: process::RSS_METHOD,
        peak_disk_bytes,
        steady_state_db_bytes,
        storage_amplification_ratio,
        table_parity,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extended_profile_keeps_its_fault_schedule() {
        let profile = Profile::new(false, true, None, None);
        assert_eq!((profile.cycles, profile.batch), (24, 500));
        assert_eq!(profile.kills, [4, 10, 16, 22]);
        assert_eq!(profile.failures, [3, 9, 15, 21]);
        assert_eq!(profile.throttles, [1, 7, 13, 19]);
    }

    #[test]
    fn a_wal_fails_preservation_even_when_database_bytes_match() {
        let dir = scratch().unwrap();
        let path = dir.root.join("shopify.duckdb");
        fs::write(&path, b"data").unwrap();
        let original = production_sha(&path).unwrap();
        fs::write(path.with_extension("duckdb.wal"), b"pending").unwrap();
        assert!(production_sha(&path).is_err());
        assert_eq!(original, sha256_hex(&fs::read(path).unwrap()));
    }
}
