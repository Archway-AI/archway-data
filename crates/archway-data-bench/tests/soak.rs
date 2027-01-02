use serde_json::Value;
use std::path::Path;
use std::process::Command;

const BENCH: &str = env!("CARGO_BIN_EXE_archway-data-bench");

#[test]
fn invalid_options_fail_before_starting_a_child() {
    for args in [
        &["--cycles", "4"][..],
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
        eprintln!("SKIP soak integration test. Build archway-data-cli first.");
        return None;
    }
    let mut command = Command::new(BENCH);
    command.args(["--soak", "--quick"]).args(args);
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

#[test]
fn quick_json_proves_real_recovery_and_exact_parity() {
    let Some(output) = quick(&["--json"], false) else {
        return;
    };
    let report: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(report["schema"], "archway.soak-bench/1");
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
        ("mutations_applied", 226),
        ("http_429_recovered", 1),
        ("http_500_responses", 5),
        ("sigkills_injected", 2),
        ("sigkills_recovered", 2),
        ("upstream_requests_total", 33),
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
            .is_some_and(|v| v.contains("VmHWM") || v.contains("ru_maxrss"))
    );
    assert_eq!(report["request_amplification_ratio"], 3.3);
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
    let Some(md) = quick(&["--markdown"], true) else {
        return;
    };
    for row in [
        "## Shopify operational soak",
        "| Cycles | 4 |",
        "| Final orders / rows | 240 / 807 |",
        "| SIGKILL recovered / injected | 2 / 2 |",
        "| Production preserved on HTTP 500 | true |",
        "| Rollback passed | true (",
        "| Exact dataset equality | true |",
        "| refunds | 39 | 39 | true | true |",
        "| Request amplification | 3.300x |",
        if cfg!(debug_assertions) {
            "| Build profile | debug |"
        } else {
            "| Build profile | release |"
        },
    ] {
        assert!(md.contains(row), "missing {row} in {md}");
    }
}

#[test]
fn custom_smallest_cycle_schedule_still_interrupts_two_different_cycles() {
    let Some(output) = quick(
        &["--cycles", "3", "--orders-per-cycle", "2", "--json"],
        true,
    ) else {
        return;
    };
    let report: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(report["cycles_completed"], 3);
    assert_eq!(report["orders_final"], 6);
    assert_eq!(report["sigkill_cycles"], serde_json::json!([2, 3]));
    assert_eq!(report["sigkills_recovered"], 2);
    assert_eq!(report["exact_dataset_equality"], true);
}
