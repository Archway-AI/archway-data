//! M3: bounded parallel read-only parity checks with deterministic receipt order.
use archway_data_engine::{
    EngineError, MAX_RECONCILE_PARALLELISM, ReconcileOptions, ReferenceEnv, ReferenceRows,
    run_reconcile, run_reconcile_with_options,
};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{StoreManifest, connector_db_path, parse_manifest_bytes};
use duckdb::{Connection, types::Value};
use serde_json::json;
use std::{
    fs,
    sync::{
        Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

/// Nine independent checks; `ok`, `mismatch` and `error` outcomes interleaved.
fn setup() -> (tempfile::TempDir, StoreManifest) {
    setup_named(|i| format!("check_{i:02}"))
}

fn setup_named(name: impl Fn(usize) -> String) -> (tempfile::TempDir, StoreManifest) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let mut checks = Vec::new();
    for i in 0..9 {
        let (kind, local, reference) = match i % 3 {
            0 => (
                "row_count_parity",
                "SELECT count(*) FROM orders",
                "SELECT 3",
            ),
            1 => (
                "money_parity",
                "SELECT sum(amount) FROM orders",
                "SELECT 9.99",
            ),
            _ => (
                "sql_equality",
                "SELECT id FROM orders ORDER BY id",
                if i == 5 {
                    "SELECT 1/0 FROM missing"
                } else {
                    "SELECT * FROM (VALUES (1),(2),(3)) t(id)"
                },
            ),
        };
        checks.push(json!({
            "name": name(i), "connector": "orders", "kind": kind,
            "duckdb_sql": local, "reference_sql": reference
        }));
    }
    let doc = json!({
        "schema": "archway.sync-manifest/2", "merchant_id": "test",
        "work_root": root.join("work"), "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "connectors": [{
            "name":"orders", "provider":"shopify", "consumer_id":"test",
            "account_id":"example", "pipeline_name":"shopify", "dataset_name":"orders",
            "database_filename":"orders_raw.duckdb","venv_python":std::env::current_exe().unwrap(),
            "required_env":["SHOPIFY_ADMIN_ACCESS_TOKEN"],
            "schedule":{"interval_seconds":600},
            "incremental":{"shop_id":"test","shop_url":"https://example.myshopify.com","admin_api_version":"2026-01"}
        }],
        "reconcile":{"enabled":true,"reference_kind":"duckdb","checks":checks}
    });
    let manifest = parse_manifest_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap();
    let raw = connector_db_path(&manifest, &manifest.connectors[0]).unwrap();
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    Connection::open(raw)
        .unwrap()
        .execute_batch(
            "CREATE TABLE orders AS SELECT * FROM (VALUES (1, 1.00), (2, 2.50), (3, 6.49)) t(id, amount)",
        )
        .unwrap();
    (dir, manifest)
}

fn statuses(receipt: &archway_data_engine::ReconcileReceipt) -> Vec<(String, &'static str)> {
    receipt
        .checks
        .iter()
        .map(|c| (c.name.clone(), c.status))
        .collect()
}

#[test]
fn parallel_receipt_is_identical_to_sequential() {
    let (_dir, m) = setup();
    let env = ReferenceEnv::new();
    let ledger = SyncLedger::open(&m.state_root).unwrap();
    let sequential =
        run_reconcile_with_options(&m, &env, None, None, &ReconcileOptions::sequential()).unwrap();
    let expected: Vec<_> = (0..9)
        .map(|i| (format!("check_{i:02}"), if i == 5 { "error" } else { "ok" }))
        .collect();
    assert_eq!(statuses(&sequential), expected);
    assert_eq!(sequential.status, "error");
    for max_parallel in [2, 4, 64] {
        for _ in 0..5 {
            let parallel = run_reconcile_with_options(
                &m,
                &env,
                Some(&ledger),
                None,
                &ReconcileOptions { max_parallel },
            )
            .unwrap();
            assert_eq!(statuses(&parallel), expected);
            assert_eq!(parallel.status, sequential.status);
        }
    }
    let default = run_reconcile(&m, &env, None, None).unwrap();
    assert_eq!(statuses(&default), expected);
    assert_eq!(
        ledger
            .get_connector_state("orders")
            .unwrap()
            .unwrap()
            .last_parity_status
            .as_deref(),
        Some("error")
    );
}

#[test]
fn parallelism_is_bounded_and_order_is_deterministic() {
    let (_dir, m) = setup();
    let active = AtomicUsize::new(0);
    let peak = AtomicUsize::new(0);
    let calls = AtomicUsize::new(0);
    // Deterministic rendezvous: the first worker waits until the second worker
    // has both entered concurrently (proving peak >= 2 without wall-clock sleeps)
    // and completed before it (proving results are re-keyed by check name).
    let gate = (Mutex::new((0usize, false)), Condvar::new());
    let runner = |sql: &str, _: &ReferenceEnv| -> Result<ReferenceRows, EngineError> {
        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
        peak.fetch_max(now, Ordering::SeqCst);
        calls.fetch_add(1, Ordering::SeqCst);
        let entry = {
            let mut state = gate.0.lock().unwrap();
            let entry = state.0;
            state.0 += 1;
            if entry == 0 {
                let (_guard, _) = gate
                    .1
                    .wait_timeout_while(state, Duration::from_secs(5), |s| !s.1)
                    .unwrap();
            }
            entry
        };
        active.fetch_sub(1, Ordering::SeqCst);
        if entry == 1 {
            let mut state = gate.0.lock().unwrap();
            state.1 = true;
            gate.1.notify_all();
        }
        if sql.contains("count") || sql == "SELECT 3" {
            Ok(vec![vec![Value::BigInt(3)]])
        } else if sql == "SELECT 9.99" {
            Ok(vec![vec![Value::Text("9.98".into())]])
        } else if sql.contains("missing") {
            Err(EngineError::Database)
        } else {
            Ok((1..=3).map(|i| vec![Value::Int(i)]).collect())
        }
    };
    let receipt = run_reconcile_with_options(
        &m,
        &ReferenceEnv::new(),
        None,
        Some(&runner),
        &ReconcileOptions { max_parallel: 64 },
    )
    .unwrap();
    let peak = peak.load(Ordering::SeqCst);
    assert!(
        (2..=MAX_RECONCILE_PARALLELISM).contains(&peak),
        "peak {peak}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 9);
    let names: Vec<_> = receipt.checks.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        (0..9).map(|i| format!("check_{i:02}")).collect::<Vec<_>>()
    );
    let got: Vec<_> = receipt.checks.iter().map(|c| c.status).collect();
    assert_eq!(
        got,
        [
            "ok", "mismatch", "ok", "ok", "mismatch", "error", "ok", "mismatch", "ok"
        ]
    );
}

#[test]
fn receipts_are_sorted_by_check_name_whatever_the_manifest_or_completion_order() {
    // Manifest declares check_08 .. check_00 (descending); check_08 is declared first
    // and its reference completes last.
    let (_dir, m) = setup_named(|i| format!("check_{:02}", 8 - i));
    assert_eq!(m.reconcile.checks[0].name, "check_08");
    let calls = AtomicUsize::new(0);
    let runner = |sql: &str, _: &ReferenceEnv| -> Result<ReferenceRows, EngineError> {
        let n = calls.fetch_add(1, Ordering::SeqCst);
        // Reverse completion: earlier submissions sleep longer.
        std::thread::sleep(Duration::from_millis(45u64.saturating_sub(5 * n as u64)));
        if sql.contains("count") || sql == "SELECT 3" {
            Ok(vec![vec![Value::BigInt(3)]])
        } else if sql == "SELECT 9.99" {
            Ok(vec![vec![Value::Text("9.98".into())]])
        } else if sql.contains("missing") {
            Err(EngineError::Database)
        } else {
            Ok((1..=3).map(|i| vec![Value::Int(i)]).collect())
        }
    };
    let ascending: Vec<String> = (0..9).map(|i| format!("check_{i:02}")).collect();
    // Declared index i has name check_{8-i}; its outcome depends on i % 3 (and i == 5).
    let expected_status = |name: &str| {
        let i = 8 - name[6..].parse::<usize>().unwrap();
        match i % 3 {
            0 => "ok",
            1 => "mismatch",
            _ if i == 5 => "error",
            _ => "ok",
        }
    };
    for max_parallel in [1, 4] {
        let receipt = run_reconcile_with_options(
            &m,
            &ReferenceEnv::new(),
            None,
            Some(&runner),
            &ReconcileOptions { max_parallel },
        )
        .unwrap();
        let names: Vec<_> = receipt.checks.iter().map(|c| c.name.clone()).collect();
        assert_eq!(names, ascending, "max_parallel {max_parallel}");
        for c in &receipt.checks {
            assert_eq!(c.status, expected_status(&c.name), "{}", c.name);
        }
    }
    // The local DuckDB reference path sorts identically.
    for options in [
        ReconcileOptions::sequential(),
        ReconcileOptions { max_parallel: 4 },
    ] {
        let receipt =
            run_reconcile_with_options(&m, &ReferenceEnv::new(), None, None, &options).unwrap();
        let names: Vec<_> = receipt.checks.iter().map(|c| c.name.clone()).collect();
        assert_eq!(names, ascending);
    }
    let receipt = run_reconcile(&m, &ReferenceEnv::new(), None, None).unwrap();
    let names: Vec<_> = receipt.checks.iter().map(|c| c.name.clone()).collect();
    assert_eq!(names, ascending);
}
