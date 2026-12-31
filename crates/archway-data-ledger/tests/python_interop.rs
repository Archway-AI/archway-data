//! Cross-engine interop with Python stdlib `sqlite3` using the verbatim SP1 DDL
//! (`tests/fixtures/sp1_ledger_interop.py`).

use std::path::{Path, PathBuf};
use std::process::Command;

use archway_data_ledger::{LEDGER_FILENAME, SyncLedger, SyncResult};
use chrono::{TimeZone, Utc};
use serde_json::Value;

fn harness() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/sp1_ledger_interop.py")
}

fn python(args: &[&str]) -> Option<String> {
    let out = match Command::new("python3")
        .arg("-I")
        .arg("-B")
        .arg(harness())
        .args(args)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .output()
    {
        Ok(o) => o,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => panic!("python3 failed to start: {e}"),
    };
    assert!(
        out.status.success(),
        "python harness failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Some(String::from_utf8(out.stdout).unwrap())
}

fn dump(db: &Path) -> Value {
    serde_json::from_str(&python(&["dump", db.to_str().unwrap()]).unwrap()).unwrap()
}

#[test]
fn rust_and_python_ledgers_are_interchangeable() {
    let dir = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(dir.path()).unwrap();
    let py_root = base.join("py");
    let rs_root = base.join("rs");

    if python(&["seed", py_root.to_str().unwrap()]).is_none() {
        // The workspace contract requires python3 for the dlt worker; this only guards
        // exotic build hosts.
        eprintln!("python3 not found; cross-engine interop not exercised");
        return;
    }
    SyncLedger::open(&rs_root).unwrap();

    // 1. Byte-identical schema (sqlite_master.sql) and user_version.
    let py = dump(&py_root.join(LEDGER_FILENAME));
    let rs = dump(&rs_root.join(LEDGER_FILENAME));
    assert_eq!(
        py["master"], rs["master"],
        "sqlite_master differs between engines"
    );
    assert_eq!(py["user_version"], 2);
    assert_eq!(rs["user_version"], 2);
    assert_eq!(rs["journal_mode"], "wal");

    // 2. Rust reads and updates the Python-created ledger.
    let ledger = SyncLedger::open(&py_root).unwrap();
    let s = ledger.get_connector_state("py_conn").unwrap().unwrap();
    assert_eq!(
        s.last_sync_ok_utc.as_deref(),
        Some("2026-01-01T00:05:00.123456+00:00")
    );
    assert!(s.initialized);
    assert!(
        !ledger
            .is_due(
                "py_conn",
                Utc.with_ymd_and_hms(2026, 1, 1, 0, 59, 59).unwrap()
            )
            .unwrap()
    );
    assert!(
        ledger
            .is_due(
                "py_conn",
                Utc.with_ymd_and_hms(2026, 1, 1, 1, 0, 0).unwrap()
            )
            .unwrap()
    );
    assert_eq!(ledger.list_recent_runs(10).unwrap()[0].run_id, "py-run");
    assert_eq!(
        ledger.oldest_recorded_timestamp_utc().unwrap(),
        Some(Utc.with_ymd_and_hms(2025, 12, 31, 23, 0, 0).unwrap())
    );

    let chunk = ledger
        .claim_next_chunk("py_conn", "primary")
        .unwrap()
        .unwrap();
    assert_eq!(
        (chunk.chunk_start.as_str(), chunk.attempts),
        ("2025-01-01", 1)
    );
    ledger
        .mark_chunk_completed(chunk.id, &["load-a", "load-\u{e9}"])
        .unwrap();
    let t = |h| Utc.with_ymd_and_hms(2026, 1, 2, h, 0, 0).unwrap();
    ledger
        .record_sync_result("py_conn", &SyncResult::new("error", t(1), t(2), t(3)))
        .unwrap();
    drop(ledger);

    // 3. Python reads back what Rust wrote.
    let py = dump(&py_root.join(LEDGER_FILENAME));
    let chunk_row = &py["chunks"][0];
    assert_eq!(chunk_row["status"], "completed");
    assert_eq!(chunk_row["attempts"], 1);
    assert_eq!(
        chunk_row["last_load_ids_json"],
        py["expected_load_ids_json"]
    );
    let state = &py["states"][0];
    assert_eq!(state["last_sync_status"], "error");
    assert_eq!(state["consecutive_failures"], 1);
    assert_eq!(state["initialized"], 1);
    assert_eq!(
        state["last_sync_completed_utc"],
        "2026-01-02T02:00:00+00:00"
    );
    assert_eq!(
        state["last_sync_ok_utc"],
        "2026-01-01T00:05:00.123456+00:00"
    );
    assert_eq!(state["connector_kind"], "archway_package");
    assert_eq!(state["destination_kind"], "duckdb");
    assert_eq!(
        py["master"], rs["master"],
        "Rust upgrade path altered the Python schema"
    );
}

#[test]
fn python_reads_the_original_v2_tables_after_rust_records_observations() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    if python(&["seed", root.to_str().unwrap()]).is_none() {
        return;
    }
    let ledger = SyncLedger::open(&root).unwrap();
    let before = dump(ledger.db_path());
    let now = Utc::now();
    ledger
        .record_telemetry("py_conn", "py-run", 17, 42, 2048, 8192, true, now)
        .unwrap();
    ledger
        .record_and_evaluate_schema_drift(
            "py_conn",
            archway_data_manifest::SchemaDriftPolicy::Freeze,
            &[],
            now,
        )
        .unwrap();

    let after = dump(ledger.db_path());
    assert_eq!(after["user_version"], 2);
    assert_eq!(after["states"][0]["last_rows_loaded"], 17);
    assert_eq!(after["chunks"], before["chunks"]);
    assert_eq!(after["runs"], before["runs"]);
    for entry in before["master"].as_array().unwrap() {
        assert!(after["master"].as_array().unwrap().contains(entry));
    }
}
