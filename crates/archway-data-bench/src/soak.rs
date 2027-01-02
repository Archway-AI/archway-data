//! Deterministic, forced scheduler ticks against one evolving loopback source.
mod mock;
mod parity;
mod process;

use crate::fixtures::{err, scratch};
use crate::stats::{ms_since, round3};
use archway_data_core::pyfmt::sha256_hex;
use archway_data_ledger::{RawGeneration, SyncLedger};
use mock::{MockStore, Server, Traffic, timestamp};
use process::Cli;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    Initial,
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
    file: tempfile::NamedTempFile,
    generation: RawGeneration,
}

impl Checkpoint {
    fn save(root: &Path, generation: RawGeneration) -> Result<Self, String> {
        let file = tempfile::NamedTempFile::new_in(root.join("work")).map_err(err)?;
        fs::copy(root.join(DB), file.path()).map_err(err)?;
        file.as_file().sync_all().map_err(err)?;
        Ok(Self { file, generation })
    }

    fn restore(self, root: &Path) -> Result<(), String> {
        if production_sha(self.file.path())? != self.generation.generation_sha256 {
            return Err("corrupt rollback snapshot".into());
        }
        self.file.persist(root.join(DB)).map_err(err)?;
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
        row("Exact dataset equality", &self.exact_dataset_equality);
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
        out.push_str("\nForced incremental syncs use synthetic loopback data. Wall time includes fault injection, restore, the clean sync and verification. Disk samples cover the soak work directory, including staged files and any rollback snapshot.\n");
        out
    }
}

pub(super) fn page_size(orders: usize) -> usize {
    100.min(orders.div_ceil(2))
}

pub(super) fn run(cycles: usize, n: usize, binary: Option<PathBuf>) -> Result<Report, String> {
    let start = Instant::now();
    let dir = scratch()?;
    let root = &dir.root;
    let db = root.join(DB);
    let mut cli = Cli::new(binary)?;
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
    let mut stage_preserved = false;
    let mut sigkill_cycles = Vec::new();
    let mut recovery_ms = Vec::new();
    let mut generations: Vec<RawGeneration> = Vec::new();
    let mut checkpoint = None;
    let mut since = 0;
    for cycle in 1..=cycles {
        server.store.write().map_err(err)?.advance(cycle, n);
        if cycle == 3 {
            let before = cli.generation(root)?;
            let failed = cli.sync(root, &server, Attempt::Fail, since)?;
            requests += failed.requests;
            http_500_responses = failed.failures;
            stage_preserved = cli.generation(root)? == before;
            if !stage_preserved {
                return Err("failed stage changed production generation".into());
            }
        }
        let kill = cycle == 2 || cycle == cycles.min(4);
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
        if kill {
            recovery_ms.push(round3(elapsed));
        }
        if cycle == cycles - 1 && !native_rollback {
            checkpoint = Some(Checkpoint::save(root, generation.clone())?);
        }
        generations.push(generation);
        since = timestamp(cycle);
    }
    if sigkill_cycles.len() != 2 || recovery_ms.len() != sigkill_cycles.len() || throttles != 1 {
        return Err("fault schedule did not complete".into());
    }
    let previous = &generations[cycles - 2];
    let rollback_method = if let Some(snapshot) = checkpoint {
        snapshot.restore(root)?;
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
    let restore_start = Instant::now();
    requests += cli
        .sync(root, &server, Attempt::Normal, timestamp(cycles - 1))?
        .requests;
    let restore_drill_ms = round3(ms_since(restore_start));
    if cli.generation(root)?.generation_sha256 == previous.generation_sha256 {
        return Err("restore did not advance production".into());
    }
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
        cycles_completed: cycles,
        orders_final: cycles * n,
        total_rows_final,
        mutations_applied: store.mutations,
        http_429_recovered: throttles,
        http_500_responses,
        sigkills_injected: sigkill_cycles.len(),
        sigkills_recovered: recovery_ms.len(),
        production_preserved_on_kill: sigkill_cycles.len() == 2,
        sigkill_cycles,
        failed_stage_preserved_production: stage_preserved,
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
        peak_rss_mib: round3(cli.peak_rss as f64 / 1048576.),
        rss_method: process::RSS_METHOD,
        peak_disk_bytes,
        steady_state_db_bytes,
        storage_amplification_ratio: peak_disk_bytes as f64 / steady_state_db_bytes as f64,
        table_parity,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
