use crate::{
    Report,
    shopify_100k::{RowCounts, ShopifyReport},
    shopify_e2e,
    stats::Stats,
};
use std::fmt::Write;

/// GitHub table of end-to-end timings. JSON retains the full breakdown and samples.
pub fn markdown(report: &Report) -> String {
    let host = &report.host;
    let mut out = format!(
        "## Archway Data benchmarks\n\n{} {} · {} profile · {} trials per row · {}\n\n",
        host.os,
        host.arch,
        host.profile,
        report.config.trials,
        if report.parity_ok {
            "Parity passed"
        } else {
            "**Parity failed**"
        }
    );
    out.push_str("| Benchmark | Workload | p50 (ms) | p95 (ms) | Min (ms) | Max (ms) |\n");
    out.push_str("| --- | --- | ---: | ---: | ---: | ---: |\n");
    let mut row = |section: &str, workload: &str, stats: &Stats| {
        let _ = writeln!(
            out,
            "| `{section}` | {workload} | {:.3} | {:.3} | {:.3} | {:.3} |",
            stats.median_ms, stats.p95_ms, stats.min_ms, stats.max_ms
        );
    };
    let s = &report.sections;
    let scale = &s.manifest_scale;
    row(
        "manifest_scale",
        &format!(
            "{} connectors, {} backfill chunks",
            scale.connectors, scale.planned_chunks
        ),
        &scale.timing,
    );
    let native = &s.native_rest_vs_worker;
    for (label, timing) in [
        ("Manifest + DuckDB rebuild", &native.direct),
        ("Same rebuild + prewarmed job", &native.prewarmed_worker),
        ("Same rebuild + cold subprocess", &native.cold_subprocess),
        ("Worker prewarm alone", &native.prewarm),
    ] {
        row("native_rest_vs_worker", label, timing);
    }
    for dag in &s.compiled_dag {
        for (label, timing) in [
            ("legacy profile", &dag.baseline_legacy),
            ("optimized", &dag.optimized),
            ("skip tick", &dag.skip_if_unchanged),
        ] {
            row(
                "compiled_dag",
                &format!("{} models, {} orders, {label}", dag.models, dag.orders),
                timing,
            );
        }
    }
    for sc in &s.worker_pool {
        for variant in &sc.variants {
            row(
                "worker_pool",
                &format!(
                    "{} jobs, `{}`, `{}`",
                    sc.jobs_per_trial, sc.scenario, variant.variant
                ),
                &variant.jobs_total,
            );
        }
    }
    let store = &s.store_views;
    for (label, timing) in [
        ("bootstrap SQL", &store.bootstrap_sql),
        ("snapshot copy", &store.snapshot_copy),
    ] {
        row(
            "store_views",
            &format!(
                "{} × {} orders, {label}",
                store.connectors, store.orders_per_connector
            ),
            timing,
        );
    }
    for ice in &s.iceberg_export {
        row(
            "iceberg_export",
            &format!("{} rows, local publish", ice.rows),
            &ice.publish,
        );
    }
    out.push_str("\n`native_rest_vs_worker` measures local startup overhead. All rebuilds use a three-model DAG over three orders. No HTTP requests run. Prewarmed jobs exclude prewarm time.\n");
    if !report.parity_ok {
        let _ = writeln!(
            out,
            "\nFailed checks: {}",
            report.parity_failures.join(", ")
        );
    }
    out
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / 1_048_576.0)
}

fn shopify_verdict(parity_ok: bool) -> &'static str {
    if parity_ok {
        "Exact-decimal parity passed"
    } else {
        "**Parity failed**"
    }
}

fn shopify_counts(out: &mut String, rows: &RowCounts) {
    out.push_str("| Metric | Value |\n| --- | ---: |\n");
    let _ = writeln!(out, "| Orders | {} |", rows.orders);
    let _ = writeln!(out, "| Line items | {} |", rows.line_items);
    let _ = writeln!(out, "| Refunds | {} |", rows.refunds);
    let _ = writeln!(out, "| Total rows | {} |", rows.total_rows);
}

/// GitHub tables for the Shopify-scale load benchmark. JSON keeps every run.
pub fn shopify_markdown(r: &ShopifyReport) -> String {
    let h = &r.host;
    let mut out = format!(
        "## Shopify-scale load benchmark\n\n{} {}{} · {} logical CPUs · {} profile · {} runs · {}\n\n",
        h.os,
        h.arch,
        h.cpu
            .as_deref()
            .map(|c| format!(" ({c})"))
            .unwrap_or_default(),
        h.available_parallelism,
        h.profile,
        r.config.runs,
        shopify_verdict(r.parity_ok),
    );
    shopify_counts(&mut out, &r.rows);
    let mut row = |k: &str, v: String| {
        let _ = writeln!(out, "| {k} | {v} |");
    };
    row(
        "Wall time p50 / min / max (ms)",
        format!(
            "{:.1} / {:.1} / {:.1}",
            r.wall_ms.median_ms, r.wall_ms.min_ms, r.wall_ms.max_ms
        ),
    );
    row(
        "Load / CHECKPOINT / Parquet p50 (ms)",
        format!(
            "{:.1} / {:.1} / {:.1}",
            r.load_ms.median_ms, r.checkpoint_ms.median_ms, r.parquet_export_ms.median_ms
        ),
    );
    row(
        "Rows per second (p50 wall)",
        format!("{:.0}", r.rows_per_sec),
    );
    row(
        &format!("Peak RSS (`{}`)", r.peak_rss_method),
        r.peak_rss_bytes.map_or_else(|| "n/a".into(), mib),
    );
    row("DuckDB file after CHECKPOINT", mib(r.duckdb_bytes));
    row(
        "Parquet lake (ZSTD)",
        format!("{} in {} files", mib(r.parquet_bytes), r.parquet_files),
    );
    row(
        "Parity",
        if r.parity_ok {
            "ok".into()
        } else {
            "FAILED".into()
        },
    );
    out.push_str("\n| Exact total | Amount |\n| --- | ---: |\n");
    let t = &r.totals;
    for (k, v) in [
        ("Gross sales", &t.gross_sales),
        ("Discounts", &t.discounts),
        ("Merchandise refunds (returns)", &t.merchandise_refunds),
        ("Shipping refunds", &t.shipping_refunds),
        ("Tax refunds", &t.tax_refunds),
        ("Net sales (gross - discounts - returns)", &t.net_sales),
        ("Shipping", &t.shipping),
        ("Tax", &t.tax),
        ("Total price", &t.total_price),
    ] {
        let _ = writeln!(out, "| {k} | {v} |");
    }
    if !r.parity_ok {
        let _ = writeln!(out, "\nFailed checks: {}", r.parity_failures.join("; "));
    }
    out
}

/// GitHub tables for one loopback Shopify sync and reconciliation.
pub(super) fn shopify_e2e_markdown(r: &shopify_e2e::Report) -> String {
    let h = &r.host;
    let mut out = format!(
        "## Shopify GraphQL end-to-end sync and reconciliation benchmark\n\n\
         {} {} ({}) · {} logical CPUs · {} profile · {}\n\n",
        h.os,
        h.arch,
        h.cpu.as_deref().unwrap_or("CPU unavailable"),
        h.available_parallelism,
        h.profile,
        shopify_verdict(r.parity_ok),
    );
    shopify_counts(&mut out, &r.rows);
    r.provenance.markdown(&mut out);
    let _ = writeln!(out, "| GraphQL pages served | {} |", r.pages);
    let _ = writeln!(out, "| HTTP 429 retries recovered | {} |", r.http_429s);
    let _ = writeln!(out, "| Sync wall time (ms) | {:.3} |", r.sync_ms);
    let _ = writeln!(out, "| Reconcile wall time (ms) | {:.3} |", r.reconcile_ms);
    let _ = writeln!(out, "| Total wall time (ms) | {:.3} |", r.wall_ms);
    let _ = writeln!(out, "| Throughput (rows/sec) | {:.3} |", r.rows_per_sec);
    let _ = writeln!(
        out,
        "| Peak CLI RSS | {} (`{}`) |",
        mib(r.peak_rss_bytes),
        r.peak_rss_method,
    );
    let _ = writeln!(
        out,
        "| Parity | {} |",
        if r.parity_ok { "ok" } else { "FAILED" }
    );

    out.push_str("\n| Exact expected total | Amount |\n| --- | ---: |\n");
    let t = &r.expected_totals;
    for (name, amount) in [
        ("Gross sales", &t.gross_sales),
        ("Discounts", &t.discounts),
        ("Net sales", &t.net_sales),
        ("Total refunds", &t.total_refunds),
        ("Total price", &t.total_price),
    ] {
        let _ = writeln!(out, "| {name} | {amount} |");
    }

    out.push_str("\n### Reconciliation checks\n\n| Name | Kind | Status |\n| --- | --- | --- |\n");
    for check in &r.checks {
        let field = |key: &str| check[key].as_str().unwrap_or("unknown");
        let _ = writeln!(
            out,
            "| `{}` | `{}` | {} |",
            field("name"),
            field("kind"),
            field("status")
        );
    }
    out.push_str(
        "\nA local loopback HTTP/1.1 GraphQL server returns synthetic orders and injects HTTP 429 throttling on page two. \
         The timer covers `archway-data sync --force` and `archway-data reconcile`, including the retry and exact decimal reconciliation with zero tolerance. \
         Throughput divides all rows by the combined wall time.\n",
    );
    let quick = if r.rows.orders == shopify_e2e::QUICK_ORDERS as u64 {
        " --quick"
    } else {
        ""
    };
    let _ = writeln!(
        out,
        "\nReproduce with `archway-data-bench --shopify-e2e{quick} --markdown` beside `archway-data`."
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shopify_100k::{MoneyTotals, ShopifyHost};

    #[test]
    fn shopify_e2e_markdown_preserves_decimal_precision_and_failed_checks() {
        let mut report = shopify_e2e::Report {
            schema: "archway.bench-shopify-e2e/1",
            provenance: crate::provenance::Provenance::record(
                &std::env::current_exe().unwrap(),
                "shopify-e2e-1000".into(),
            )
            .unwrap(),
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
            "| Workload ID | shopify-e2e-1000 |",
            "| Git commit | ",
            "| CLI SHA-256 | ",
            "| Bench SHA-256 | ",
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
}
