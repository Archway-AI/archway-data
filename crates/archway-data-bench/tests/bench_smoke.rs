use archway_data_bench::{
    shopify_100k::{MoneyTotals, RowCounts, ShopifyHost},
    shopify_e2e, shopify_e2e_markdown,
};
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

fn shopify(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_archway-data-bench"))
        .arg("--shopify-100k")
        .args(args)
        .env_remove("PYTHONPATH")
        .output()
        .unwrap()
}

#[test]
fn quick_shopify_json_reports_exact_decimal_parity() {
    let out = shopify(&["--quick", "--json"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "bench failed: {stderr}");
    let r: Value = serde_json::from_slice(&out.stdout).expect("stdout is one JSON document");
    assert_eq!(r["schema"], "archway.bench-shopify/1");
    assert_eq!(r["config"]["quick"], true);
    assert_eq!(r["config"]["orders"], 10_000);
    assert_eq!(
        r["rows"],
        serde_json::json!({"orders":10_000,"line_items":20_000,"refunds":1_500,"total_rows":31_500})
    );
    assert_eq!(r["parity_ok"], true, "{}", r["parity_failures"]);
    assert_eq!(r["parity_failures"], serde_json::json!([]));
    for key in ["wall_ms", "load_ms", "checkpoint_ms", "parquet_export_ms"] {
        stats_ok(&r[key]);
    }
    assert_eq!(r["wall_ms"]["trials"], 2);
    assert!(r["rows_per_sec"].as_f64().unwrap() > 0.0);
    assert!(r["duckdb_bytes"].as_u64().unwrap() > 0);
    assert!(r["parquet_bytes"].as_u64().unwrap() > 0);
    assert_eq!(r["parquet_files"], 3);
    if cfg!(any(target_os = "linux", target_os = "macos")) {
        assert!(r["peak_rss_bytes"].as_u64().unwrap() > 1_000_000);
    }
    let runs = r["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run["parity_ok"] == true));

    // Exact decimals: net sales = gross - discounts - merchandise returns, with shipping
    // refunds kept separate.
    let units = |key: &str| -> i128 {
        let s = r["totals"][key].as_str().unwrap();
        let (whole, frac) = s.split_once('.').unwrap();
        assert_eq!(frac.len(), 4, "{key} = {s}");
        whole.parse::<i128>().unwrap() * 10_000 + frac.parse::<i128>().unwrap()
    };
    assert_eq!(
        units("net_sales"),
        units("gross_sales") - units("discounts") - units("merchandise_refunds")
    );
    assert_eq!(
        units("total_refunds"),
        units("merchandise_refunds") + units("shipping_refunds") + units("tax_refunds")
    );
    assert!(units("shipping_refunds") > 0);
    let checks = r["parity_checks"].as_array().unwrap();
    for name in [
        "orders_rows",
        "line_items_rows",
        "refunds_rows",
        "gross_sales",
        "merchandise_refunds",
        "shipping_refunds",
        "net_sales_current_subtotal",
        "net_sales_gross_minus_discounts_minus_returns",
        "publish_receipt_rows",
    ] {
        let c = checks.iter().find(|c| c["name"] == name).expect(name);
        assert_eq!(c["ok"], true, "{c}");
        assert_eq!(c["expected"], c["duckdb"], "{c}");
        assert_eq!(c["duckdb"], c["parquet"], "{c}");
    }
    let net = checks
        .iter()
        .find(|c| c["name"] == "net_sales_gross_minus_discounts_minus_returns")
        .unwrap();
    assert_eq!(net["expected"], r["totals"]["net_sales"]);
}

#[test]
fn shopify_markdown_honors_custom_order_count() {
    let out = shopify(&["--markdown", "--orders", "1000", "--runs", "1"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let md = String::from_utf8(out.stdout).unwrap();
    assert!(md.starts_with("## Shopify-scale load benchmark"), "{md}");
    assert!(md.contains("Exact-decimal parity passed"), "{md}");
    for row in [
        "| Orders | 1000 |",
        "| Line items | 2000 |",
        "| Refunds | 150 |",
        "| Total rows | 3150 |",
        "| Parity | ok |",
        "| Rows per second (p50 wall) |",
        "| DuckDB file after CHECKPOINT |",
        "| Parquet lake (ZSTD) |",
        "| Net sales (gross - discounts - returns) |",
        "| Shipping refunds |",
    ] {
        assert!(md.contains(row), "missing {row}: {md}");
    }
}

#[test]
fn shopify_flags_are_validated_before_running() {
    for args in [
        &["--orders", "0"][..],
        &["--orders", "many"],
        &["--orders"],
        &["--runs", "0"],
    ] {
        let out = shopify(args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(out.stdout.is_empty());
    }
    let out = Command::new(env!("CARGO_BIN_EXE_archway-data-bench"))
        .args(["--orders", "10"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("require --shopify-100k"));
}

#[test]
fn shopify_e2e_markdown_preserves_decimal_precision_and_failed_checks() {
    let mut report = shopify_e2e::Report {
        schema: "archway.bench-shopify-e2e/1",
        host: ShopifyHost {
            os: "linux",
            arch: "x86_64",
            cpu: Some("Test CPU".into()),
            available_parallelism: 4,
            profile: "release",
        },
        rows: RowCounts::for_orders(1_000),
        pages: 10,
        http_429s: 1,
        sync_ms: 150.125,
        reconcile_ms: 99.875,
        wall_ms: 250.0,
        rows_per_sec: 12_600.0,
        peak_rss_bytes: 1_572_864,
        peak_rss_method: "cli_vmhwm_sampled",
        expected_totals: MoneyTotals {
            gross_sales: "12345678901234.0001".into(),
            discounts: "0.0001".into(),
            net_sales: "12345678901233.0000".into(),
            total_refunds: "1.0000".into(),
            total_price: "12345678901234.0000".into(),
            ..MoneyTotals::default()
        },
        checks: vec![
            serde_json::json!({"name":"orders","kind":"row_count_parity","status":"ok"}),
            serde_json::json!({"name":"net_sales","kind":"money_parity","status":"mismatch"}),
        ],
        parity_ok: false,
        parity_failures: vec!["net_sales".into()],
    };
    let md = shopify_e2e_markdown(&report);
    for expected in [
        "## Shopify GraphQL end-to-end sync and reconciliation benchmark",
        "linux x86_64 (Test CPU) · 4 logical CPUs · release profile · **Parity failed**",
        "| Sync wall time (ms) | 150.125 |",
        "| Reconcile wall time (ms) | 99.875 |",
        "| Total wall time (ms) | 250.000 |",
        "| Throughput (rows/sec) | 12600.000 |",
        "| Peak CLI RSS | 1.5 MiB (`cli_vmhwm_sampled`) |",
        "| Parity | FAILED |",
        "| Gross sales | 12345678901234.0001 |",
        "| Discounts | 0.0001 |",
        "| Net sales | 12345678901233.0000 |",
        "| Total refunds | 1.0000 |",
        "| Total price | 12345678901234.0000 |",
        "| `orders` | `row_count_parity` | ok |",
        "| `net_sales` | `money_parity` | mismatch |",
        "local loopback HTTP/1.1 GraphQL",
        "HTTP 429 throttling",
        "exact decimal reconciliation",
        "`archway-data-bench --shopify-e2e --quick --markdown`",
    ] {
        assert!(md.contains(expected), "missing {expected}: {md}");
    }
    report.checks[1]["status"] = "ok".into();
    report.parity_ok = true;
    report.parity_failures.clear();
    report.rows = RowCounts::for_orders(10_000);
    report.host.cpu = None;
    let md = shopify_e2e_markdown(&report);
    assert!(md.contains("Exact-decimal parity passed"));
    assert!(md.contains("| Parity | ok |"));
    assert!(!md.contains("mismatch"));
    assert!(md.contains("CPU unavailable"));
    assert!(md.contains("`archway-data-bench --shopify-e2e --markdown`"));
}

#[test]
fn quick_shopify_e2e_markdown_with_sibling_cli() {
    let bench = std::path::Path::new(env!("CARGO_BIN_EXE_archway-data-bench"));
    if !bench.with_file_name("archway-data").is_file() {
        // A standalone test of archway-data-bench builds only the benchmark binary.
        return;
    }
    let out = Command::new(bench)
        .args(["--shopify-e2e", "--quick", "--markdown"])
        .env_remove("PYTHONPATH")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let md = String::from_utf8(out.stdout).unwrap();
    assert!(md.starts_with("## Shopify GraphQL end-to-end sync and reconciliation benchmark"));
    for expected in [
        "Exact-decimal parity passed",
        "| Orders | 1000 |",
        "| Line items | 2000 |",
        "| Refunds | 150 |",
        "| Total rows | 3150 |",
        "| GraphQL pages served | 10 |",
        "| HTTP 429 retries recovered | 1 |",
        "| Parity | ok |",
        "| Net sales | 363555.6200 |",
        "| Total refunds | 13922.5100 |",
    ] {
        assert!(md.contains(expected), "missing {expected}: {md}");
    }
    assert_eq!(md.matches("| `row_count_parity` | ok |").count(), 3, "{md}");
    assert_eq!(md.matches("| `money_parity` | ok |").count(), 5, "{md}");
}
