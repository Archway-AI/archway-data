use crate::{Report, shopify_100k::ShopifyReport, stats::Stats};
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
        if r.parity_ok {
            "Exact-decimal parity passed"
        } else {
            "**Parity failed**"
        }
    );
    out.push_str("| Metric | Value |\n| --- | ---: |\n");
    let rows = &r.rows;
    let mut row = |k: &str, v: String| {
        let _ = writeln!(out, "| {k} | {v} |");
    };
    row("Orders", rows.orders.to_string());
    row("Line items", rows.line_items.to_string());
    row("Refunds", rows.refunds.to_string());
    row("Total rows", rows.total_rows.to_string());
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
