//! Both report formats run every section end to end with the quick workload.
use serde_json::Value;
use std::process::Command;

fn stats_ok(v: &Value) {
    let trials = v["trials"].as_u64().unwrap();
    assert!(trials >= 1, "{v}");
    assert_eq!(v["samples_ms"].as_array().unwrap().len() as u64, trials);
    let (min, med, p95, max) = (
        v["min_ms"].as_f64().unwrap(),
        v["median_ms"].as_f64().unwrap(),
        v["p95_ms"].as_f64().unwrap(),
        v["max_ms"].as_f64().unwrap(),
    );
    assert!(0.0 <= min && min <= med && med <= p95 && p95 <= max, "{v}");
}

fn speedups_ok(v: &Value) {
    let list = v.as_array().unwrap();
    assert!(!list.is_empty());
    for s in list {
        match s["verdict"].as_str().unwrap() {
            "unresolved" => assert!(s["ratio"].is_null(), "{s}"),
            "faster" | "flat" | "slower" => assert!(s["ratio"].as_f64().unwrap() > 0.0),
            other => panic!("unknown verdict {other}"),
        }
    }
}

#[test]
fn quick_json_report_has_every_section() {
    let out = Command::new(env!("CARGO_BIN_EXE_archway-data-bench"))
        .args(["--quick", "--json"])
        .env_remove("PYTHONPATH")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "bench failed: {stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
    let report: Value = serde_json::from_slice(&out.stdout).expect("stdout is one JSON document");
    assert_eq!(report["schema"], "archway.bench-report/1");
    assert_eq!(report["config"]["quick"], true);
    assert_eq!(report["parity_ok"], true, "{}", report["parity_failures"]);
    assert_eq!(report["parity_failures"], serde_json::json!([]));
    assert!(!report["notes"].as_array().unwrap().is_empty());
    let s = &report["sections"];

    let scale = &s["manifest_scale"];
    assert_eq!(scale["connectors"], 64);
    assert_eq!(scale["planned_chunks"], 320);
    stats_ok(scale);
    assert_eq!(scale["p50_ms"], scale["median_ms"]);

    let native = &s["native_rest_vs_worker"];
    assert_eq!(native["workload"], "manifest_and_duckdb_rebuild");
    assert_eq!(native["parity_ok"], true);
    for key in ["direct", "prewarm", "prewarmed_worker", "cold_subprocess"] {
        stats_ok(&native[key]);
    }

    let dag = s["compiled_dag"].as_array().unwrap();
    assert_eq!(
        dag.iter()
            .map(|w| w["models"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [3, 30]
    );
    for w in dag {
        for key in [
            "baseline_legacy",
            "optimized",
            "single_transaction_1_thread",
            "optimized_with_stamp",
            "skip_if_unchanged",
            "skip_if_unchanged_engine_only",
            "verify_double_parse",
            "verify_single_parse",
        ] {
            stats_ok(&w[key]);
        }
        assert_eq!(w["output_row_counts_match"], true);
        assert_eq!(w["parity_ok"], true);
        assert_eq!(w["comparison_kind"], "profile_comparison");
        let parity = w["parity"].as_array().unwrap();
        assert_eq!(
            parity
                .iter()
                .map(|p| p["variant"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "baseline_legacy",
                "single_transaction_1_thread",
                "optimized",
                "optimized_with_stamp",
                "skip_if_unchanged"
            ]
        );
        for p in parity {
            assert_eq!(p["ok"], true, "{p}");
            assert!(p["comparisons"].as_u64().unwrap() >= 2, "{p}");
        }
        speedups_ok(&w["speedups"]);
    }

    let pool = s["worker_pool"].as_array().unwrap();
    assert!(!pool.is_empty());
    for sc in pool {
        let variants = sc["variants"].as_array().unwrap();
        let names: Vec<_> = variants
            .iter()
            .map(|v| v["variant"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            ["cold_subprocess", "lazy_warm_pool", "prewarmed_pool"]
        );
        for v in variants {
            stats_ok(&v["job1"]);
            stats_ok(&v["jobs_total"]);
        }
        stats_ok(&variants[2]["prewarm"]);
        stats_ok(&variants[2]["prewarm_plus_jobs_total"]);
        let trials = report["config"]["trials"].as_u64().unwrap() as usize;
        for v in variants {
            let peaks = v["peak_rss_bytes_per_trial"].as_array().unwrap();
            assert_eq!(peaks.len(), trials);
            if v["variant"] == "cold_subprocess" {
                assert!(peaks.iter().all(Value::is_null));
            } else {
                assert!(peaks.iter().all(|p| p.as_u64().is_some_and(|n| n > 0)));
            }
        }
        // Prewarm moves the only cold spawn off the critical path, in every trial, and
        // the inclusive accounting still shows it.
        assert_eq!(
            variants[2]["cold_spawns_per_trial"],
            serde_json::json!(vec![0; trials])
        );
        assert_eq!(
            variants[2]["prewarm_spawns_per_trial"],
            serde_json::json!(vec![1; trials])
        );
        assert_eq!(
            variants[1]["cold_spawns_per_trial"],
            serde_json::json!(vec![1; trials])
        );
        assert_eq!(sc["parity_ok"], true);
        assert_eq!(sc["result_mismatches"], serde_json::json!([]));
        assert_eq!(sc["expected_result"]["status"], "native_loaded");
        assert_eq!(sc["expected_result"]["rows_loaded"], 3);
        speedups_ok(&sc["speedups"]);
    }

    let sv = &s["store_views"];
    assert_eq!(sv["connectors"], 3);
    stats_ok(&sv["bootstrap_sql"]);
    stats_ok(&sv["snapshot_copy"]);
    assert_eq!(sv["parity_ok"], true);
    let relations = sv["parity"].as_array().unwrap();
    assert_eq!(relations.len(), 9, "3 connectors x 3 relations");
    for r in relations {
        assert_eq!(r["baseline_rows"], r["candidate_rows"], "{r}");
        assert_eq!(r["baseline_minus_candidate"], 0);
        assert_eq!(r["candidate_minus_baseline"], 0);
    }
    for sum in sv["revenue_sums"].as_array().unwrap() {
        assert_eq!(sum["bootstrap_sql"], sum["snapshot_copy"], "{sum}");
    }
    speedups_ok(&sv["speedups"]);

    let ice = s["iceberg_export"].as_array().unwrap();
    assert_eq!(ice.len(), 2);
    for i in ice {
        stats_ok(&i["publish"]);
        stats_ok(&i["parity_verification"]);
        assert_eq!(i["parity_ok"], true);
        assert!(i["rows_per_sec"].as_f64().unwrap() > 0.0);
        assert!(i["mb_per_sec"].as_f64().unwrap() > 0.0);
    }
}

#[test]
fn quick_markdown_reports_all_sections() {
    let out = Command::new(env!("CARGO_BIN_EXE_archway-data-bench"))
        .args(["--quick", "--markdown"])
        .env_remove("PYTHONPATH")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let table = String::from_utf8(out.stdout).unwrap();
    assert!(table.contains("| Benchmark | Workload | p50 (ms) | p95 (ms) |"));
    assert!(table.contains("Parity passed"));
    assert!(table.contains("64 connectors"));
    assert!(table.contains("DuckDB"));
    for section in [
        "manifest_scale",
        "native_rest_vs_worker",
        "compiled_dag",
        "worker_pool",
        "store_views",
        "iceberg_export",
    ] {
        assert!(
            table
                .lines()
                .any(|line| line.starts_with(&format!("| `{section}` |"))),
            "{table}"
        );
    }
}

#[test]
fn conflicting_formats_fail_before_running_the_benchmark() {
    let out = Command::new(env!("CARGO_BIN_EXE_archway-data-bench"))
        .args(["--markdown", "--json"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("usage:"));
}
