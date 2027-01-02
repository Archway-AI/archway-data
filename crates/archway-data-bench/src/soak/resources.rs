use super::{Cli, DB, process};
use crate::fixtures::err;
use crate::stats::{ms_since, round3};
use archway_data_ledger::LEDGER_FILENAME;
use serde::Serialize;
use std::path::Path;
use std::time::Instant;

#[derive(Serialize)]
pub(super) struct CycleMetrics {
    pub cycle: usize,
    pub orders: usize,
    pub wall_ms: f64,
    pub child_rss_mib: f64,
    pub db_bytes: u64,
    pub ledger_bytes: u64,
    pub work_dir_bytes: u64,
}

impl CycleMetrics {
    pub(super) fn sample(
        root: &Path,
        cli: &Cli,
        cycle: usize,
        orders: usize,
        start: Instant,
    ) -> Result<Self, String> {
        if cli.cycle_rss == 0 {
            return Err(format!("missing child RSS for cycle {cycle}"));
        }
        let state = root.join("state");
        let ledger_bytes = state.join(LEDGER_FILENAME).metadata().map_err(err)?.len();
        let wal = state.join(format!("{LEDGER_FILENAME}-wal"));
        let wal_bytes = if wal.try_exists().map_err(err)? {
            wal.metadata().map_err(err)?.len()
        } else {
            0
        };
        Ok(Self {
            cycle,
            orders,
            wall_ms: round3(ms_since(start)),
            child_rss_mib: round3(cli.cycle_rss as f64 / 1048576.),
            db_bytes: root.join(DB).metadata().map_err(err)?.len(),
            ledger_bytes: ledger_bytes + wal_bytes,
            work_dir_bytes: process::bytes(&root.join("work")).map_err(err)?,
        })
    }
}

#[derive(Debug, Serialize)]
pub(super) struct ResourceBudgets {
    pub max_rss_mib_budget: f64,
    pub rss_growth_ratio: f64,
    pub rss_growth_ratio_budget: f64,
    pub storage_amplification_budget: f64,
    pub ledger_bytes_per_cycle_budget: u64,
    pub max_ledger_growth_bytes: u64,
    pub max_ledger_bytes_budget: u64,
    pub max_recovery_ms_budget: f64,
    pub max_recovery_ms: f64,
    pub disk_pressure_drill_passed: bool,
    pub all_budgets_passed: bool,
    #[serde(skip)]
    pub failure: Option<String>,
}

impl ResourceBudgets {
    pub(super) fn check(
        samples: &[CycleMetrics],
        peak_rss_mib: f64,
        storage: f64,
        max_recovery_ms: f64,
        disk_pressure_drill_passed: bool,
    ) -> Self {
        let half = samples.len() / 2;
        let sum = |rows: &[CycleMetrics]| rows.iter().map(|m| m.child_rss_mib).sum::<f64>();
        let rss_growth_ratio = sum(&samples[samples.len() - half..]) / sum(&samples[..half]);
        let max_ledger_growth_bytes = samples
            .windows(2)
            .map(|pair| pair[1].ledger_bytes.saturating_sub(pair[0].ledger_bytes))
            .max()
            .unwrap_or(0);
        let mut limits = Self {
            max_rss_mib_budget: 256.,
            rss_growth_ratio,
            rss_growth_ratio_budget: 1.6,
            storage_amplification_budget: 3.5,
            ledger_bytes_per_cycle_budget: 65536,
            max_ledger_growth_bytes,
            max_ledger_bytes_budget: 1048576,
            max_recovery_ms_budget: if cfg!(debug_assertions) {
                15000.
            } else {
                5000.
            },
            max_recovery_ms: round3(max_recovery_ms),
            disk_pressure_drill_passed,
            all_budgets_passed: false,
            failure: None,
        };
        if !disk_pressure_drill_passed {
            limits.failure = Some("disk pressure recovery failed".into());
            return limits;
        }
        let peak_ledger = samples.iter().map(|m| m.ledger_bytes).max().unwrap_or(0);
        for (metric, observed, limit) in [
            ("peak RSS (MiB)", peak_rss_mib, limits.max_rss_mib_budget),
            (
                "RSS growth ratio",
                rss_growth_ratio,
                limits.rss_growth_ratio_budget,
            ),
            (
                "storage amplification",
                storage,
                limits.storage_amplification_budget,
            ),
            (
                "ledger growth (bytes/cycle)",
                max_ledger_growth_bytes as f64,
                limits.ledger_bytes_per_cycle_budget as f64,
            ),
            (
                "ledger size (bytes)",
                peak_ledger as f64,
                limits.max_ledger_bytes_budget as f64,
            ),
            (
                "recovery (ms)",
                max_recovery_ms,
                limits.max_recovery_ms_budget,
            ),
        ] {
            if !observed.is_finite() || observed > limit {
                limits.failure = Some(format!(
                    "resource budget exceeded for {metric}: observed {observed}, limit {limit}"
                ));
                return limits;
            }
        }
        limits.all_budgets_passed = true;
        limits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_budget_rejects_a_breach() {
        let mut rows: Vec<_> = (1..=4)
            .map(|cycle| CycleMetrics {
                cycle,
                orders: cycle,
                wall_ms: 1.,
                child_rss_mib: 100.,
                db_bytes: 1,
                ledger_bytes: 1,
                work_dir_bytes: 1,
            })
            .collect();
        let limits = ResourceBudgets::check(&rows, 256., 3.5, 5000., true);
        assert!(limits.all_budgets_passed && limits.failure.is_none());
        let check = |rows: &[CycleMetrics], rss, storage, recovery, disk| {
            let report = ResourceBudgets::check(rows, rss, storage, recovery, disk);
            assert!(!report.all_budgets_passed);
            report.failure.unwrap()
        };
        assert!(check(&rows, 257., 3., 1., true).contains("peak RSS"));
        assert!(check(&rows, 100., 3.51, 1., true).contains("storage"));
        assert!(
            check(&rows, 100., 3., limits.max_recovery_ms_budget + 1., true).contains("recovery")
        );
        assert!(check(&rows, 100., 3., 1., false).contains("disk pressure"));
        rows[3].ledger_bytes += limits.ledger_bytes_per_cycle_budget + 1;
        assert!(check(&rows, 100., 3., 1., true).contains("ledger growth"));
        rows[3].ledger_bytes = 1;
        rows[0].ledger_bytes = limits.max_ledger_bytes_budget + 1;
        assert!(check(&rows, 100., 3., 1., true).contains("ledger size"));
        rows[0].ledger_bytes = 1;
        rows[2].child_rss_mib = 225.;
        assert!(check(&rows, 225., 3., 1., true).contains("RSS growth"));
    }
}
