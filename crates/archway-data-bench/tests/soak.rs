use archway_data_core::pyfmt::sha256_hex;
use serde_json::Value;
use std::path::Path;
use std::process::Command;
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

const BENCH: &str = env!("CARGO_BIN_EXE_archway-data-bench");
static SOAK_LOCK: Mutex<()> = Mutex::new(());

fn soak_lock() -> MutexGuard<'static, ()> {
    SOAK_LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

#[test]
fn invalid_options_fail_before_starting_a_child() {
    let _guard = soak_lock();
    for args in [
        &["--cycles", "4"][..],
        &["--extended"],
        &["--shopify-e2e", "--extended"],
        &["--soak", "--extended", "--quick"],
        &["--soak", "--extended", "--cycles", "4"],
        &["--soak", "--extended", "--orders-per-cycle", "20"],
        &["--orders-per-cycle", "10"],
        &["--binary", "missing"],
        &["--soak", "--binary"],
        &["--soak", "--binary", "--quick"],
        &["--soak", "--cycles", "2"],
        &["--soak", "--orders-per-cycle", "20000"],
        &["--soak", "--orders-per-cycle", "1"],
        &["--soak", "--cycles", "0"],
        &["--soak", "--orders-per-cycle", "NaN"],
        &["--soak", "--orders", "60"],
        &["--soak", "--runs", "1"],
        &["--soak", "--shopify-100k"],
        &["--soak", "--shopify-e2e"],
        &["--soak", "--json", "--markdown"],
    ] {
        let out = Command::new(BENCH).args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(out.stdout.is_empty() && !out.stderr.is_empty());
    }
}

#[test]
fn missing_explicit_binary_never_skips_or_falls_back() {
    let _guard = soak_lock();
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(BENCH)
        .args(["--soak", "--quick", "--binary"])
        .arg(dir.path().join("missing"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("archway-data missing"));
}

fn quick(args: &[&str], explicit: bool) -> Option<String> {
    let cli = Path::new(BENCH).with_file_name("archway-data");
    if !cli.is_file() {
        if std::env::var("ARCHWAY_BENCH_ALLOW_SKIP_MISSING_CLI").as_deref() == Ok("1") {
            eprintln!(
                "Skipping benchmark by explicit opt-in. Missing {}",
                cli.display()
            );
            return None;
        }
        panic!(
            "Missing {}. Run `cargo build --locked -p archway-data-cli --bin archway-data` first.",
            cli.display()
        );
    }
    let mut command = Command::new(BENCH);
    command.arg("--quick").args(args);
    if explicit {
        command.arg("--binary").arg(cli);
    }
    let out = command.output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stderr),
        String::from_utf8_lossy(&out.stdout)
    );
    Some(String::from_utf8(out.stdout).unwrap())
}

fn assert_provenance(report: &Value, workload: &str) {
    static HASHES: LazyLock<[String; 2]> = LazyLock::new(|| {
        let bench = Path::new(BENCH);
        [bench.to_owned(), bench.with_file_name("archway-data")]
            .map(|path| sha256_hex(&std::fs::read(path).unwrap()))
    });
    let provenance = &report["provenance"];
    assert_eq!(provenance["workload_id"], workload);
    assert_eq!(provenance["bench_binary_sha256"], HASHES[0]);
    assert_eq!(provenance["cli_binary_sha256"], HASHES[1]);
    let commit = provenance["git_commit"].as_str().unwrap();
    assert_eq!(commit, env!("ARCHWAY_BENCH_GIT_COMMIT"));
    assert!(
        commit == "unknown"
            || (commit.len() == 40 && commit.bytes().all(|b| b.is_ascii_hexdigit()))
    );
    let dirty = &provenance["git_dirty"];
    assert!(dirty.is_boolean() || dirty == "unknown");
    let recorded = provenance["recorded_at_utc"].as_str().unwrap();
    assert!(recorded.ends_with('Z') || recorded.ends_with("+00:00"));
    assert!(archway_data_ledger::parse_iso_utc(recorded).is_some());
}

#[test]
fn quick_shopify_e2e_identifies_both_executables() {
    let _guard = soak_lock();
    let Some(output) = quick(&["--shopify-e2e", "--json"], false) else {
        return;
    };
    let report: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(report["schema"], "archway.bench-shopify-e2e/1");
    assert_provenance(&report, "shopify-e2e-1000");
}

#[test]
fn quick_json_proves_real_recovery_and_exact_parity() {
    let _guard = soak_lock();
    let Some(output) = quick(&["--soak", "--json"], false) else {
        return;
    };
    let report: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(report["bench_build_profile"], report["build_profile"]);
    assert_eq!(report["schema"], "archway.soak-bench/1");
    assert_provenance(&report, "shopify-soak-quick-4c");
    assert_eq!(report["disk_pressure_drill_passed"], true);
    let budgets = &report["resource_budgets"];
    assert_eq!(budgets["disk_pressure_drill_passed"], true);
    assert_eq!(budgets["all_budgets_passed"], true);
    let metrics = report["cycle_metrics"].as_array().unwrap();
    assert_eq!(metrics.len(), 4);
    for (cycle, sample) in (1..).zip(metrics) {
        assert_eq!(sample["cycle"], cycle);
        assert_eq!(sample["orders"], 60 * cycle);
        for key in [
            "wall_ms",
            "child_rss_mib",
            "db_bytes",
            "ledger_bytes",
            "work_dir_bytes",
        ] {
            assert!(sample[key].as_f64().unwrap() > 0., "{key} at cycle {cycle}");
        }
    }
    assert_eq!(
        report["build_profile"],
        if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        }
    );
    assert!(
        report["binary_version"]
            .as_str()
            .unwrap()
            .contains("archway-data")
    );
    for (field, expected) in [
        ("cycles_completed", 4),
        ("orders_final", 240),
        ("total_rows_final", 807),
        ("mutations_applied", 227),
        ("http_429_recovered", 1),
        ("sigkills_injected", 2),
        ("sigkills_recovered", 2),
        ("upstream_requests_clean_reference", 10),
    ] {
        assert_eq!(report[field], expected, "{field}");
    }
    for field in [
        "production_preserved_on_kill",
        "failed_stage_preserved_production",
        "rollback_drill_passed",
        "exact_dataset_equality",
    ] {
        assert_eq!(report[field], true, "{field}");
    }
    assert_eq!(report["verified_generations"], 4);
    assert_eq!(report["sigkill_cycles"], serde_json::json!([2, 4]));
    let timings = report["recovery_ms"].as_array().unwrap();
    assert_eq!(timings.len(), 2);
    let max = timings
        .iter()
        .map(|v| v.as_f64().unwrap())
        .fold(0., f64::max);
    assert_eq!(report["recovery_max_ms"], max);
    for field in [
        "recovery_max_ms",
        "restore_drill_ms",
        "total_wall_ms",
        "throughput_rows_per_sec",
        "peak_rss_mib",
        "steady_state_db_bytes",
    ] {
        assert!(report[field].as_f64().unwrap() > 0., "{field}");
    }
    assert!(
        report["rss_method"]
            .as_str()
            .is_some_and(|v| v.contains("VmHWM") || v.contains("ps -o rss="))
    );
    assert!(report["http_500_responses"].as_u64().unwrap() >= 1);
    let total = report["upstream_requests_total"].as_u64().unwrap();
    let clean = report["upstream_requests_clean_reference"]
        .as_u64()
        .unwrap();
    assert!(total > clean);
    let ratio = report["request_amplification_ratio"].as_f64().unwrap();
    assert!((1.0..=5.0).contains(&ratio));
    assert!((ratio - total as f64 / clean as f64).abs() < 1e-12);
    let storage = report["peak_disk_bytes"].as_f64().unwrap()
        / report["steady_state_db_bytes"].as_f64().unwrap();
    assert!(storage > 1.);
    assert!((report["storage_amplification_ratio"].as_f64().unwrap() - storage).abs() < 1e-12);
    let tables = report["table_parity"].as_array().unwrap();
    assert_eq!(tables.len(), 4);
    for (name, count) in [
        ("orders", 240),
        ("order_line_items", 480),
        ("refunds", 39),
        ("customers", 48),
    ] {
        let table = tables.iter().find(|t| t["table"] == name).unwrap();
        assert_eq!(table["soaked_rows"], count);
        assert_eq!(table["reference_rows"], count);
        assert_eq!(table["unique_keys"], true);
        assert_eq!(table["digest_equal"], true);
        assert_eq!(table["soaked_sha256"], table["reference_sha256"]);
        assert_eq!(table["soaked_sha256"].as_str().unwrap().len(), 64);
        if matches!(name, "orders" | "refunds") {
            assert_eq!(table["money_matches_store"], true);
        }
    }
}

#[test]
fn quick_markdown_labels_the_profile_and_rollback_method() {
    let _guard = soak_lock();
    let Some(md) = quick(&["--soak", "--markdown"], true) else {
        return;
    };
    let ratio = md
        .lines()
        .find_map(|line| line.strip_prefix("| Request amplification | "))
        .and_then(|value| value.strip_suffix("x |"))
        .expect("missing request amplification multiplier")
        .parse::<f64>()
        .unwrap();
    assert!((1.0..=5.0).contains(&ratio));
    for row in [
        "## Shopify operational soak",
        "| Git commit | ",
        "| CLI SHA-256 | ",
        "| Workload ID | shopify-soak-quick-4c |",
        "| Cycles | 4 |",
        "| Final orders / rows | 240 / 807 |",
        "| SIGKILL recovered / injected | 2 / 2 |",
        "| Production preserved on HTTP 500 | true |",
        "| Rollback passed | true (",
        "| Exact dataset equality | true |",
        "| refunds | 39 | 39 | true | true |",
        if cfg!(debug_assertions) {
            "| Bench build profile | debug |"
        } else {
            "| Bench build profile | release |"
        },
    ] {
        assert!(md.contains(row), "missing {row} in {md}");
    }
}

#[test]
fn custom_smallest_cycle_schedule_still_interrupts_two_different_cycles() {
    let _guard = soak_lock();
    let Some(output) = quick(
        &[
            "--soak",
            "--cycles",
            "3",
            "--orders-per-cycle",
            "2",
            "--json",
        ],
        true,
    ) else {
        return;
    };
    let report: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(report["cycles_completed"], 3);
    assert_eq!(report["orders_final"], 6);
    assert_eq!(report["mutations_applied"], 12);
    assert_eq!(report["sigkill_cycles"], serde_json::json!([2, 3]));
    assert_eq!(report["sigkills_recovered"], 2);
    assert_eq!(report["exact_dataset_equality"], true);
}
