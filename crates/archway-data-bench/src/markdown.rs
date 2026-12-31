use crate::{Report, stats::Stats};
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
