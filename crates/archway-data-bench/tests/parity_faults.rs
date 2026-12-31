//! A parity mismatch in any single trial is always reported (never overwritten by a later
//! trial) and never loses the JSON report: the CLI prints it in full, then exits 3.
use archway_data_bench::{Config, Faults, cli_main, store};
use duckdb::Connection;
use serde_json::Value;
use std::path::Path;

/// Bump one revenue value inside the published snapshot file (a stale or corrupted
/// snapshot that the next refresh will overwrite).
fn corrupt_snapshot(snapshot: &Path) -> Result<(), String> {
    let con = Connection::open(snapshot).map_err(|e| e.to_string())?;
    let table: String = con
        .query_row(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'shop_a' AND table_name LIKE '%revenue' \
             ORDER BY table_name LIMIT 1",
            [],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    let changed = con
        .execute(
            &format!("UPDATE shop_a.\"{table}\" SET revenue = revenue + 1"),
            [],
        )
        .map_err(|e| e.to_string())?;
    assert!(changed > 0, "fault touched no rows");
    con.execute_batch("CHECKPOINT").map_err(|e| e.to_string())
}

#[test]
fn store_mismatch_in_trial_one_survives_a_clean_trial_two() {
    let config = Config::quick();
    assert!(config.trials >= 2, "trial 2 must overwrite trial 1");
    let bench = store::run_with(&config, &|trial, snapshot| {
        if trial == 1 {
            corrupt_snapshot(snapshot)?;
        }
        Ok(())
    })
    .unwrap();
    // Trial 2's refresh rewrote the snapshot, so the last comparison is clean ...
    assert!(bench.parity.iter().all(|p| p.ok()), "{:?}", bench.parity);
    assert!(
        bench
            .revenue_sums
            .iter()
            .all(|s| s.bootstrap_sql == s.snapshot_copy)
    );
    // ... yet trial 1's mismatch is still reported.
    assert!(!bench.parity_ok);
    assert!(
        bench
            .parity_failures
            .iter()
            .any(|f| f.starts_with("trial 1: shop_a.")),
        "{:?}",
        bench.parity_failures
    );
    assert!(
        bench
            .parity_failures
            .iter()
            .all(|f| f.starts_with("trial 1: ")),
        "{:?}",
        bench.parity_failures
    );

    let clean = store::run(&config).unwrap();
    assert!(clean.parity_ok && clean.parity_failures.is_empty());
}

#[test]
fn iceberg_parity_error_still_prints_full_json_and_exits_3() {
    let faults = Faults {
        iceberg_after_publish: Some(Box::new(|trial, source| {
            if trial == 1 {
                Connection::open(source)
                    .and_then(|c| {
                        c.execute_batch(
                            "UPDATE orders SET amount = amount + 1 WHERE order_id = 0; CHECKPOINT",
                        )
                    })
                    .map_err(|e| e.to_string())?;
            }
            Ok(())
        })),
        ..Faults::default()
    };
    let (mut out, mut diag) = (Vec::new(), Vec::new());
    let code = cli_main(
        ["--quick", "--json"].map(String::from),
        &faults,
        &mut out,
        &mut diag,
    );
    let diag = String::from_utf8_lossy(&diag);
    assert_eq!(code, 3, "{diag}");
    let report: Value = serde_json::from_slice(&out).expect("stdout is one full JSON document");
    assert_eq!(report["schema"], "archway.bench-report/1");
    assert_eq!(report["parity_ok"], false);
    let s = &report["sections"];
    for section in ["compiled_dag", "worker_pool", "iceberg_export"] {
        assert!(!s[section].as_array().unwrap().is_empty(), "{section}");
    }
    assert_eq!(s["store_views"]["parity_ok"], true);
    let ice = s["iceberg_export"].as_array().unwrap();
    assert_eq!(ice.len(), 2);
    for i in ice {
        assert_eq!(i["parity_ok"], false, "{i}");
        let failures = i["parity_failures"].as_array().unwrap();
        assert!(
            failures.iter().any(|f| f
                .as_str()
                .unwrap()
                .starts_with("trial 1: parity check failed")),
            "{failures:?}"
        );
        // Timings are still complete.
        assert_eq!(
            i["publish"]["samples_ms"].as_array().unwrap().len() as u64,
            report["config"]["trials"].as_u64().unwrap()
        );
    }
    let top: Vec<&str> = report["parity_failures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f.as_str().unwrap())
        .collect();
    assert!(top.contains(&"iceberg_export:1000_rows"), "{top:?}");
    assert!(top.contains(&"iceberg_export:2000_rows"), "{top:?}");
    assert!(diag.contains("parity check failed"), "{diag}");
}
