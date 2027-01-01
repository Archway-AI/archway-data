//! Ledger behaviour tests: backfill lifecycle, sync results, schema upgrade, and
//! zero-write read-only opens.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use archway_data_core::BackfillOrder;
use archway_data_ledger::{
    BackfillCoverage, BackfillProgress, DEFAULT_PHASE, LEDGER_FILENAME, LedgerError,
    MetadataUpdate, RunRecord, SyncLedger, SyncResult, plan_backfill_chunks,
};
use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use rusqlite::Connection;

fn d(y: i32, m: u32, day: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, day).unwrap()
}

fn t(h: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 1, h, 0, 0).unwrap()
}

fn state_root() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap().join("state");
    (dir, root)
}

fn mode(p: &Path) -> u32 {
    fs::metadata(p).unwrap().permissions().mode() & 0o777
}

fn sidecar(db: &Path, suffix: &str) -> PathBuf {
    PathBuf::from(format!("{}{suffix}", db.display()))
}

#[test]
fn creates_wal_ledger_with_v2_schema_and_0600_perms() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let db = ledger.db_path().to_path_buf();
    assert_eq!(db, root.join(LEDGER_FILENAME));
    assert_eq!(mode(&root), 0o700);
    assert_eq!(mode(&db), 0o600);
    ledger.record_parity_status("c", "ok", t(1)).unwrap();
    for suffix in ["-wal", "-shm"] {
        let p = sidecar(&db, suffix);
        if p.exists() {
            assert_eq!(mode(&p), 0o600, "{suffix}");
        }
    }
    assert_eq!(mode(&sidecar(&db, ".archway-data-runtime.lock")), 0o600);
    let con = Connection::open(&db).unwrap();
    let uv: i64 = con
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(uv, 2);
    let jm: String = con
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(jm, "wal");
    // Re-open is idempotent.
    drop(con);
    SyncLedger::open(&root).unwrap();
}

#[test]
fn backfill_lifecycle_seed_claim_interrupt_reclaim_complete() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let name = "shopify_main";

    let anchor = ledger
        .get_or_set_backfill_anchor(name, d(2025, 1, 30), None)
        .unwrap();
    assert_eq!(anchor, d(2025, 1, 30));
    // A later candidate must not move the anchor.
    assert_eq!(
        ledger
            .get_or_set_backfill_anchor(name, d(2025, 2, 5), None)
            .unwrap(),
        d(2025, 1, 30)
    );
    assert_eq!(
        ledger
            .get_or_set_backfill_anchor(name, d(2025, 2, 5), Some(d(2025, 3, 1)))
            .unwrap(),
        d(2025, 3, 1)
    );

    let chunks =
        plan_backfill_chunks(d(2025, 1, 1), anchor, 10, BackfillOrder::NewestFirst).unwrap();
    assert_eq!(chunks.len(), 3);
    ledger
        .seed_backfill_chunks(name, &chunks, DEFAULT_PHASE)
        .unwrap();
    ledger
        .seed_backfill_chunks(name, &chunks, DEFAULT_PHASE)
        .unwrap(); // idempotent
    assert_eq!(
        ledger.backfill_progress(name, None).unwrap(),
        BackfillProgress {
            total: 3,
            pending: 3,
            ..Default::default()
        }
    );

    // Claim the newest chunk, then "crash" while it is running.
    let first = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    assert_eq!(
        (first.chunk_start.as_str(), first.chunk_end.as_str()),
        ("2025-01-21", "2025-01-30")
    );
    assert_eq!(
        (first.status.as_str(), first.attempts, first.order_index),
        ("running", 1, 0)
    );

    // Normal claims skip running chunks.
    let second = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    assert_eq!(second.order_index, 1);
    ledger
        .mark_chunk_failed(second.id, &"E".repeat(300))
        .unwrap();
    assert_eq!(
        ledger
            .backfill_progress(name, Some(DEFAULT_PHASE))
            .unwrap()
            .failed,
        1
    );

    // Interrupted run recovery reclaims the running + failed + pending chunks in order.
    let reclaimed = ledger
        .reclaim_interrupted(name, DEFAULT_PHASE, None)
        .unwrap();
    assert_eq!(
        reclaimed.iter().map(|c| c.order_index).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert_eq!(
        reclaimed.iter().map(|c| c.attempts).collect::<Vec<_>>(),
        [2, 2, 1]
    );

    // Yield the last one back unstarted.
    ledger.release_yielded_chunk(reclaimed[2].id).unwrap();
    // Partial progress returns to pending.
    ledger
        .mark_chunk_pending(reclaimed[1].id, &["load-1"], Some("repull_deferred"))
        .unwrap();
    ledger
        .mark_chunk_completed(reclaimed[0].id, &["load-a", "load-\u{e9}"])
        .unwrap();
    assert_eq!(
        ledger.backfill_progress(name, None).unwrap(),
        BackfillProgress {
            total: 3,
            completed: 1,
            pending: 2,
            failed: 0,
            running: 0
        }
    );

    let con = Connection::open(ledger.db_path()).unwrap();
    let (ids, err): (String, Option<String>) = con
        .query_row(
            "SELECT last_load_ids_json, last_error_code FROM backfill_chunks WHERE id = ?",
            [reclaimed[0].id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(ids, "[\"load-a\", \"load-\\u00e9\"]");
    assert_eq!(err, None);
    let (attempts, err): (i64, Option<String>) = con
        .query_row(
            "SELECT attempts, last_error_code FROM backfill_chunks WHERE id = ?",
            [reclaimed[2].id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((attempts, err), (0, None));
    drop(con);

    for c in std::iter::from_fn(|| ledger.claim_next_chunk(name, DEFAULT_PHASE).unwrap()) {
        ledger.mark_chunk_completed::<&str>(c.id, &[]).unwrap();
    }
    assert_eq!(
        ledger.backfill_progress(name, None).unwrap(),
        BackfillProgress {
            total: 3,
            completed: 3,
            ..Default::default()
        }
    );

    // Re-seeding a changed plan prunes only unstarted rows; completed rows are kept.
    let replanned = plan_backfill_chunks(
        d(2024, 12, 1),
        d(2024, 12, 31),
        31,
        BackfillOrder::OldestFirst,
    )
    .unwrap();
    ledger
        .seed_backfill_chunks(name, &replanned, DEFAULT_PHASE)
        .unwrap();
    assert_eq!(
        ledger.backfill_progress(name, None).unwrap(),
        BackfillProgress {
            total: 4,
            completed: 3,
            pending: 1,
            ..Default::default()
        }
    );

    ledger.clear_backfill_anchor(name).unwrap();
    assert_eq!(
        ledger
            .get_connector_state(name)
            .unwrap()
            .unwrap()
            .backfill_anchor_end_date,
        None
    );
}

#[test]
fn failed_chunk_error_code_is_truncated_to_128_chars() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    ledger
        .seed_backfill_chunks("c", &[(d(2025, 1, 1), d(2025, 1, 2))], "primary")
        .unwrap();
    let c = ledger.claim_next_chunk("c", "primary").unwrap().unwrap();
    ledger.mark_chunk_failed(c.id, &"x".repeat(500)).unwrap();
    let con = Connection::open(ledger.db_path()).unwrap();
    let code: String = con
        .query_row("SELECT last_error_code FROM backfill_chunks", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(code.len(), 128);
}

#[test]
fn ok_then_failure_preserves_last_sync_ok_utc() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let name = "klaviyo_main";
    assert!(ledger.is_due(name, t(0)).unwrap());

    let mut ok = SyncResult::new("ok", t(1), t(2) + Duration::microseconds(5), t(3));
    ok.metadata = MetadataUpdate {
        connector_kind: Some("archway_package".into()),
        destination_kind: Some("duckdb".into()),
        worker_wall_ms: Some(1234),
        rows_loaded: Some(42),
        last_manifest_cache_key: Some("ck1".into()),
        ..Default::default()
    };
    let s = ledger.record_sync_result(name, &ok).unwrap();
    assert_eq!(s.last_sync_status.as_deref(), Some("ok"));
    assert_eq!(
        s.last_sync_ok_utc.as_deref(),
        Some("2026-03-01T02:00:00.000005+00:00")
    );
    assert_eq!(
        s.last_sync_started_utc.as_deref(),
        Some("2026-03-01T01:00:00+00:00")
    );
    assert_eq!((s.consecutive_failures, s.initialized), (0, true));
    assert_eq!(
        (s.last_worker_wall_ms, s.last_rows_loaded),
        (Some(1234), Some(42))
    );
    assert!(!ledger.is_due(name, t(2)).unwrap());
    assert!(ledger.is_due(name, t(3)).unwrap());

    for i in 1..=2 {
        let fail = SyncResult::new("error", t(4), t(5), t(6));
        let s = ledger.record_sync_result(name, &fail).unwrap();
        assert_eq!(s.last_sync_status.as_deref(), Some("error"));
        assert_eq!(
            s.last_sync_completed_utc.as_deref(),
            Some("2026-03-01T05:00:00+00:00")
        );
        assert_eq!(
            s.last_sync_ok_utc.as_deref(),
            Some("2026-03-01T02:00:00.000005+00:00")
        );
        assert_eq!(s.consecutive_failures, i);
        assert!(s.initialized);
        assert_eq!(s.last_manifest_cache_key.as_deref(), Some("ck1"));
        // Worker metrics are overwritten with the failure's (absent) values; kinds kept.
        assert_eq!(
            (s.last_worker_wall_ms, s.connector_kind.as_str()),
            (None, "archway_package")
        );
        assert_eq!(
            s.last_successful_sync(),
            Some("2026-03-01T02:00:00.000005+00:00")
        );
    }

    // A brand-new connector that only ever failed has no successful sync.
    let s = ledger
        .record_sync_result("never_ok", &SyncResult::new("error", t(1), t(2), t(3)))
        .unwrap();
    assert_eq!(
        (s.last_sync_ok_utc, s.initialized, s.consecutive_failures),
        (None, false, 1)
    );

    ledger.record_parity_status(name, "mismatch", t(7)).unwrap();
    ledger.update_history_cursor(name, "2026-02-01").unwrap();
    let s = ledger.get_connector_state(name).unwrap().unwrap();
    assert_eq!(s.last_parity_status.as_deref(), Some("mismatch"));
    assert_eq!(
        s.last_parity_checked_utc.as_deref(),
        Some("2026-03-01T07:00:00+00:00")
    );
    assert_eq!(s.last_history_cursor_date.as_deref(), Some("2026-02-01"));
    assert_eq!(
        s.last_sync_ok_utc.as_deref(),
        Some("2026-03-01T02:00:00.000005+00:00")
    );
}

#[test]
fn runs_receipts_listing_and_oldest_timestamp() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    assert_eq!(ledger.oldest_recorded_timestamp_utc().unwrap(), None);
    for (i, h) in [(1, 9), (2, 3), (3, 12)] {
        ledger
            .record_run(&RunRecord {
                run_id: format!("run-{i}"),
                mode: "tick".into(),
                started_at_utc: t(h),
                finished_at_utc: t(h + 1),
                connectors_ok: 2,
                connectors_failed: i - 1,
                total_wall_seconds: 1.5,
                receipt_path: Some(format!("/receipts/run-{i}.json")),
                receipt_connector_names: vec!["a".into(), "b".into(), "a".into()],
                receipt_sha256: Some(format!("{i:064}")),
            })
            .unwrap();
    }
    let runs = ledger.list_recent_runs(2).unwrap();
    assert_eq!(
        runs.iter().map(|r| r.run_id.as_str()).collect::<Vec<_>>(),
        ["run-3", "run-1"]
    );
    assert_eq!(runs[0].schema_version, Some(2));
    let states = ledger.list_connector_states().unwrap();
    assert_eq!(
        states
            .iter()
            .map(|s| s.connector_name.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert_eq!(
        states[0].last_receipt_sha256.as_deref(),
        Some(format!("{:064}", 3).as_str())
    );
    assert!(!states[0].initialized);
    // Oldest sample is run-2's start (03:00), older than the connector rows (now).
    assert_eq!(ledger.oldest_recorded_timestamp_utc().unwrap(), Some(t(3)));
}

#[test]
fn upgrades_v2_ledger_missing_last_sync_ok_utc_and_backfills_it() {
    let (_d, root) = state_root();
    fs::create_dir_all(&root).unwrap();
    let db = root.join(LEDGER_FILENAME);
    {
        // An early v2 ledger: user_version = 2 but no last_sync_ok_utc / parity / metrics columns.
        let con = Connection::open(&db).unwrap();
        con.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE connector_state (
                connector_name TEXT PRIMARY KEY, last_sync_started_utc TEXT, last_sync_completed_utc TEXT,
                last_sync_status TEXT, consecutive_failures INTEGER NOT NULL DEFAULT 0, next_due_utc TEXT,
                last_reference_sync_utc TEXT, last_history_cursor_date TEXT, last_transform_completed_utc TEXT,
                last_transform_ms INTEGER, last_manifest_cache_key TEXT, last_receipt_sha256 TEXT,
                backfill_anchor_end_date TEXT, initialized INTEGER NOT NULL DEFAULT 0, updated_at_utc TEXT NOT NULL);
             INSERT INTO connector_state (connector_name, last_sync_completed_utc, last_sync_status, updated_at_utc)
                VALUES ('was_ok', '2026-01-01T00:00:00+00:00', 'ok', '2026-01-01T00:00:00+00:00'),
                       ('was_failed', '2026-01-02T00:00:00+00:00', 'error', '2026-01-02T00:00:00+00:00'),
                       ('ok_no_time', NULL, 'ok', '2026-01-03T00:00:00+00:00');
             PRAGMA user_version = 2;",
        )
        .unwrap();
    }
    // Read-only open sees the old shape with Python dataclass defaults and changes nothing.
    let ro = SyncLedger::open_read_only(&root).unwrap();
    let s = ro.get_connector_state("was_ok").unwrap().unwrap();
    assert_eq!(
        (s.last_sync_ok_utc.as_deref(), s.connector_kind.as_str()),
        (None, "archway_package")
    );
    assert_eq!(s.last_successful_sync(), Some("2026-01-01T00:00:00+00:00"));

    let ledger = SyncLedger::open(&root).unwrap();
    let con = Connection::open(&db).unwrap();
    let cols: Vec<String> = con
        .prepare("PRAGMA table_info(connector_state)")
        .unwrap()
        .query_map([], |r| r.get(1))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for c in [
        "last_sync_ok_utc",
        "connector_kind",
        "destination_kind",
        "last_parity_status",
        "last_rows_loaded",
    ] {
        assert!(cols.iter().any(|x| x == c), "missing {c}");
    }
    let uv: i64 = con
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(uv, 2);
    let get = |n: &str| ledger.get_connector_state(n).unwrap().unwrap();
    assert_eq!(
        get("was_ok").last_sync_ok_utc.as_deref(),
        Some("2026-01-01T00:00:00+00:00")
    );
    assert_eq!(get("was_failed").last_sync_ok_utc, None);
    assert_eq!(get("ok_no_time").last_sync_ok_utc, None);
    // Tables missing from the old ledger are created.
    let n: i64 = con.query_row("SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name IN ('backfill_chunks', 'sync_runs')", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 2);
}

/// `(len, mtime, mode, bytes)` per path, `None` when absent.
type FileSnapshot = Option<(u64, std::time::SystemTime, u32, Vec<u8>)>;

fn snapshot(paths: &[PathBuf]) -> Vec<FileSnapshot> {
    paths
        .iter()
        .map(|p| {
            fs::symlink_metadata(p).ok().map(|m| {
                (
                    m.len(),
                    m.modified().unwrap(),
                    m.permissions().mode(),
                    fs::read(p).unwrap(),
                )
            })
        })
        .collect()
}

#[test]
fn read_only_never_creates_missing_ledger() {
    let (_d, root) = state_root();
    let ro = SyncLedger::open_read_only(&root).unwrap();
    assert!(ro.get_connector_state("x").unwrap().is_none());
    assert_eq!(
        ro.backfill_progress("x", None).unwrap(),
        BackfillProgress::default()
    );
    assert!(ro.list_connector_states().unwrap().is_empty());
    assert!(ro.list_recent_runs(10).unwrap().is_empty());
    assert_eq!(ro.oldest_recorded_timestamp_utc().unwrap(), None);
    assert!(ro.is_due("x", t(0)).unwrap());
    assert!(matches!(
        ro.record_parity_status("x", "ok", t(0)),
        Err(LedgerError::ReadOnly)
    ));
    assert!(!root.exists(), "read-only open created the state root");
}

#[test]
fn read_only_open_with_live_wal_writes_nothing() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let db = ledger.db_path().to_path_buf();

    // Keep a connection open with autocheckpoint off so committed rows stay in the WAL.
    let hold = Connection::open(&db).unwrap();
    hold.execute_batch("PRAGMA wal_autocheckpoint=0;").unwrap();
    // Touch the database so this connection maps the WAL index and pins the WAL open.
    let _: i64 = hold
        .query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))
        .unwrap();
    ledger
        .seed_backfill_chunks(
            "c",
            &[
                (d(2025, 1, 1), d(2025, 1, 5)),
                (d(2025, 1, 6), d(2025, 1, 9)),
            ],
            "primary",
        )
        .unwrap();
    ledger
        .record_sync_result("c", &SyncResult::new("ok", t(1), t(2), t(3)))
        .unwrap();
    ledger
        .record_run(&RunRecord {
            run_id: "r1".into(),
            mode: "tick".into(),
            started_at_utc: t(1),
            finished_at_utc: t(2),
            connectors_ok: 1,
            connectors_failed: 0,
            total_wall_seconds: 0.25,
            receipt_path: None,
            receipt_connector_names: vec![],
            receipt_sha256: None,
        })
        .unwrap();

    let wal = sidecar(&db, "-wal");
    let shm = sidecar(&db, "-shm");
    assert!(
        wal.exists() && fs::metadata(&wal).unwrap().len() > 0,
        "expected a live WAL"
    );
    let watched = vec![
        db.clone(),
        wal.clone(),
        shm.clone(),
        sidecar(&db, ".archway-data-runtime.lock"),
        sidecar(&db, "-journal"),
    ];
    let before = snapshot(&watched);
    let listing_before: Vec<_> = fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    std::thread::sleep(std::time::Duration::from_millis(20));

    let ro = SyncLedger::open_read_only(&root).unwrap();
    let s = ro
        .get_connector_state("c")
        .unwrap()
        .expect("uncheckpointed WAL rows must be visible");
    assert_eq!(s.last_sync_status.as_deref(), Some("ok"));
    assert_eq!(ro.backfill_progress("c", None).unwrap().pending, 2);
    assert_eq!(ro.list_recent_runs(5).unwrap().len(), 1);
    assert_eq!(ro.list_connector_states().unwrap().len(), 1);
    assert_eq!(ro.oldest_recorded_timestamp_utc().unwrap(), Some(t(1)));
    assert!(matches!(
        ro.claim_next_chunk("c", "primary"),
        Err(LedgerError::ReadOnly)
    ));

    assert_eq!(
        snapshot(&watched),
        before,
        "read-only access modified ledger files"
    );
    let mut listing_after: Vec<_> = fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    let mut lb = listing_before;
    lb.sort();
    listing_after.sort();
    assert_eq!(listing_after, lb, "read-only access created files");
    drop(hold);
}

#[test]
fn read_only_without_wal_uses_immutable_and_writes_nothing() {
    let (_d, root) = state_root();
    {
        let ledger = SyncLedger::open(&root).unwrap();
        ledger
            .record_sync_result("c", &SyncResult::new("ok", t(1), t(2), t(3)))
            .unwrap();
    }
    let db = root.join(LEDGER_FILENAME);
    assert!(
        !sidecar(&db, "-wal").exists(),
        "last close should checkpoint and remove the WAL"
    );
    let watched = vec![
        db.clone(),
        sidecar(&db, "-wal"),
        sidecar(&db, "-shm"),
        sidecar(&db, ".archway-data-runtime.lock"),
    ];
    let before = snapshot(&watched);
    let ro = SyncLedger::open_read_only(&root).unwrap();
    assert!(ro.get_connector_state("c").unwrap().is_some());
    assert_eq!(snapshot(&watched), before);
}

#[test]
fn refuses_symlinked_ledger_and_state_root() {
    let (_dir, root) = state_root();
    fs::create_dir_all(&root).unwrap();
    let target = root.with_file_name("elsewhere.sqlite3");
    fs::write(&target, b"").unwrap();
    std::os::unix::fs::symlink(&target, root.join(LEDGER_FILENAME)).unwrap();
    assert!(SyncLedger::open(&root).is_err());
    assert!(SyncLedger::open_read_only(&root).is_err());
    let link_root = root.with_file_name("link-root");
    std::os::unix::fs::symlink(&root, &link_root).unwrap();
    assert!(SyncLedger::open(&link_root).is_err());
}

#[test]
fn count_runs_by_mode_groups_and_works_read_only() {
    let (_d, root) = state_root();
    let ro = SyncLedger::open_read_only(&root).unwrap();
    assert!(ro.count_runs_by_mode().unwrap().is_empty());
    let ledger = SyncLedger::open(&root).unwrap();
    assert!(ledger.count_runs_by_mode().unwrap().is_empty());
    for (i, mode) in ["sync", "sync", "backfill"].into_iter().enumerate() {
        ledger
            .record_run(&RunRecord {
                run_id: format!("cnt-{i}"),
                mode: mode.into(),
                started_at_utc: t(i as u32 + 1),
                finished_at_utc: t(i as u32 + 2),
                connectors_ok: 1,
                connectors_failed: 0,
                total_wall_seconds: 0.5,
                receipt_path: None,
                receipt_connector_names: vec![],
                receipt_sha256: None,
            })
            .unwrap();
    }
    let expected: std::collections::BTreeMap<String, u64> =
        [("backfill".to_string(), 1), ("sync".to_string(), 2)]
            .into_iter()
            .collect();
    assert_eq!(ledger.count_runs_by_mode().unwrap(), expected);
    let ro = SyncLedger::open_read_only(&root).unwrap();
    assert_eq!(ro.count_runs_by_mode().unwrap(), expected);
}

#[test]
fn truncated_chunks_split_atomically_and_survive_reseeding() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let name = "orders";
    let plan =
        plan_backfill_chunks(d(2025, 1, 1), d(2025, 1, 16), 8, BackfillOrder::OldestFirst).unwrap();
    assert_eq!(
        plan,
        vec![
            (d(2025, 1, 1), d(2025, 1, 8)),
            (d(2025, 1, 9), d(2025, 1, 16))
        ]
    );
    ledger
        .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
        .unwrap();
    let wide = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    assert_eq!(wide.chunk_start, "2025-01-01");

    // Halves must exactly tile the claimed window.
    for (a, b) in [
        (
            (d(2025, 1, 1), d(2025, 1, 3)),
            (d(2025, 1, 5), d(2025, 1, 8)),
        ),
        (
            (d(2025, 1, 2), d(2025, 1, 4)),
            (d(2025, 1, 5), d(2025, 1, 8)),
        ),
        (
            (d(2025, 1, 1), d(2025, 1, 4)),
            (d(2025, 1, 5), d(2025, 1, 9)),
        ),
    ] {
        assert!(matches!(
            ledger.split_backfill_chunk(wide.id, a, b),
            Err(LedgerError::InvalidArgument(_))
        ));
    }
    ledger
        .split_backfill_chunk(
            wide.id,
            (d(2025, 1, 1), d(2025, 1, 4)),
            (d(2025, 1, 5), d(2025, 1, 8)),
        )
        .unwrap();
    // A split tombstone is not work: progress counts only its halves.
    let expect = |pending, completed| BackfillProgress {
        total: 3,
        pending,
        completed,
        ..Default::default()
    };
    assert_eq!(ledger.backfill_progress(name, None).unwrap(), expect(3, 0));
    // Reseeding the same plan keeps the halves and never resurrects the wide chunk.
    ledger
        .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
        .unwrap();
    assert_eq!(ledger.backfill_progress(name, None).unwrap(), expect(3, 0));

    let first = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            first.chunk_start.as_str(),
            first.chunk_end.as_str(),
            first.order_index
        ),
        ("2025-01-01", "2025-01-04", 0)
    );
    // Nested splits keep the ancestor's position ahead of later planned chunks.
    ledger
        .split_backfill_chunk(
            first.id,
            (d(2025, 1, 1), d(2025, 1, 2)),
            (d(2025, 1, 3), d(2025, 1, 4)),
        )
        .unwrap();
    assert!(
        ledger
            .split_backfill_chunk(
                first.id,
                (d(2025, 1, 1), d(2025, 1, 2)),
                (d(2025, 1, 3), d(2025, 1, 4))
            )
            .is_err()
    );
    ledger
        .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
        .unwrap();
    let mut order = Vec::new();
    while let Some(chunk) = ledger.claim_next_chunk(name, DEFAULT_PHASE).unwrap() {
        order.push(format!("{}..{}", chunk.chunk_start, chunk.chunk_end));
        ledger.mark_chunk_completed::<&str>(chunk.id, &[]).unwrap();
    }
    assert_eq!(
        order,
        [
            "2025-01-01..2025-01-02",
            "2025-01-03..2025-01-04",
            "2025-01-05..2025-01-08",
            "2025-01-09..2025-01-16"
        ]
    );
    assert_eq!(
        ledger.backfill_progress(name, None).unwrap(),
        BackfillProgress {
            total: 4,
            completed: 4,
            ..Default::default()
        }
    );

    // A replanned range drops stale split trees that no longer lie inside the plan.
    let replanned = [(d(2025, 2, 1), d(2025, 2, 2))];
    ledger
        .seed_backfill_chunks(name, &replanned, DEFAULT_PHASE)
        .unwrap();
    let conn = Connection::open(root.join(LEDGER_FILENAME)).unwrap();
    let splits: i64 = conn
        .query_row(
            "SELECT count(*) FROM backfill_chunks WHERE status = 'split'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(splits, 0);
}

#[test]
fn seeding_never_inserts_a_larger_window_over_existing_sub_chunks() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let name = "orders";
    let narrow = [
        (d(2025, 1, 1), d(2025, 1, 4)),
        (d(2025, 1, 5), d(2025, 1, 8)),
    ];
    ledger
        .seed_backfill_chunks(name, &narrow, DEFAULT_PHASE)
        .unwrap();
    let before = ledger.backfill_progress(name, None).unwrap();
    assert_eq!(before.total, 2);
    // Split the first chunk, then reseed with one larger parent window covering the
    // surviving sub-chunks: the parent must not be inserted on top of them.
    let wide = (d(2025, 1, 1), d(2025, 1, 8));
    let first = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    ledger
        .split_backfill_chunk(
            first.id,
            (d(2025, 1, 1), d(2025, 1, 2)),
            (d(2025, 1, 3), d(2025, 1, 4)),
        )
        .unwrap();
    ledger
        .seed_backfill_chunks(name, &[wide], DEFAULT_PHASE)
        .unwrap();
    let conn = Connection::open(root.join(LEDGER_FILENAME)).unwrap();
    let wide_rows: i64 = conn
        .query_row(
            "SELECT count(*) FROM backfill_chunks WHERE chunk_start = '2025-01-01' AND chunk_end = '2025-01-08'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        wide_rows, 0,
        "larger overlapping window must not be inserted"
    );
    // The days outside the split tombstone are still queued, so nothing is skipped.
    let mut stmt = conn
        .prepare(
            "SELECT chunk_start, chunk_end, status FROM backfill_chunks ORDER BY chunk_start, chunk_end",
        )
        .unwrap();
    let rows: Vec<(String, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let row = |a: &str, b: &str, s: &str| (a.to_owned(), b.to_owned(), s.to_owned());
    assert_eq!(
        rows,
        [
            row("2025-01-01", "2025-01-02", "pending"),
            row("2025-01-01", "2025-01-04", "split"),
            row("2025-01-03", "2025-01-04", "pending"),
            row("2025-01-05", "2025-01-08", "pending"),
        ]
    );
    assert_eq!(ledger.backfill_progress(name, None).unwrap().total, 3);
}

fn chunk_rows(root: &Path) -> Vec<(String, String, String)> {
    let conn = Connection::open(root.join(LEDGER_FILENAME)).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT chunk_start, chunk_end, status FROM backfill_chunks \
             ORDER BY chunk_start, chunk_end",
        )
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn row(a: &str, b: &str, s: &str) -> (String, String, String) {
    (a.to_owned(), b.to_owned(), s.to_owned())
}

#[test]
fn replanning_a_split_range_never_requeues_completed_days() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let name = "orders";
    ledger
        .seed_backfill_chunks(name, &[(d(2025, 1, 1), d(2025, 1, 4))], DEFAULT_PHASE)
        .unwrap();
    let wide = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    ledger
        .split_backfill_chunk(
            wide.id,
            (d(2025, 1, 1), d(2025, 1, 2)),
            (d(2025, 1, 3), d(2025, 1, 4)),
        )
        .unwrap();
    let first = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    assert_eq!(first.chunk_start, "2025-01-01");
    ledger.mark_chunk_completed::<&str>(first.id, &[]).unwrap();

    // Replan Jan 1..4 as Jan 1..3 and Jan 4: completed Jan 1..2 must not be queued again.
    let replanned = [
        (d(2025, 1, 1), d(2025, 1, 3)),
        (d(2025, 1, 4), d(2025, 1, 4)),
    ];
    ledger
        .seed_backfill_chunks(name, &replanned, DEFAULT_PHASE)
        .unwrap();
    assert_eq!(
        chunk_rows(&root),
        [
            row("2025-01-01", "2025-01-02", "completed"),
            row("2025-01-03", "2025-01-03", "pending"),
            row("2025-01-04", "2025-01-04", "pending"),
        ]
    );
    let mut claimed = Vec::new();
    while let Some(chunk) = ledger.claim_next_chunk(name, DEFAULT_PHASE).unwrap() {
        claimed.push(format!("{}..{}", chunk.chunk_start, chunk.chunk_end));
        ledger.mark_chunk_completed::<&str>(chunk.id, &[]).unwrap();
    }
    assert_eq!(
        claimed,
        ["2025-01-03..2025-01-03", "2025-01-04..2025-01-04"]
    );
    assert_eq!(
        ledger
            .backfill_coverage(name, DEFAULT_PHASE, d(2025, 1, 1), d(2025, 1, 4))
            .unwrap(),
        BackfillCoverage::Complete {
            start: d(2025, 1, 1),
            end: d(2025, 1, 4)
        }
    );
    // Reseeding the finished plan queues nothing.
    ledger
        .seed_backfill_chunks(name, &replanned, DEFAULT_PHASE)
        .unwrap();
    assert_eq!(ledger.backfill_progress(name, None).unwrap().pending, 0);
}

#[test]
fn a_completed_chunk_past_a_missing_day_never_counts_as_coverage() {
    // Live cursor Jan 1; backfill Jan 2..4 newest first, one day per chunk.
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let name = "shop";
    let (start, end) = (d(2026, 1, 2), d(2026, 1, 4));
    let plan = plan_backfill_chunks(start, end, 1, BackfillOrder::NewestFirst).unwrap();
    ledger
        .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
        .unwrap();
    assert_eq!(
        ledger
            .backfill_coverage(name, DEFAULT_PHASE, start, end)
            .unwrap(),
        BackfillCoverage::Outstanding { chunks: 3 }
    );
    // `--max-chunks 1` completes Jan 4 first.
    let jan4 = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    assert_eq!(jan4.chunk_start, "2026-01-04");
    ledger.mark_chunk_completed::<&str>(jan4.id, &[]).unwrap();

    // The end date shrinks to Jan 2: reseeding drops pending Jan 3, keeps completed Jan 4.
    let short = plan_backfill_chunks(start, d(2026, 1, 2), 1, BackfillOrder::NewestFirst).unwrap();
    ledger
        .seed_backfill_chunks(name, &short, DEFAULT_PHASE)
        .unwrap();
    assert_eq!(
        chunk_rows(&root),
        [
            row("2026-01-02", "2026-01-02", "pending"),
            row("2026-01-04", "2026-01-04", "completed"),
        ]
    );
    let jan2 = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    ledger.mark_chunk_completed::<&str>(jan2.id, &[]).unwrap();

    // Every chunk is complete (2/2), yet Jan 3 was never loaded: no promotion past it.
    let progress = ledger.backfill_progress(name, None).unwrap();
    assert_eq!((progress.completed, progress.total), (2, 2));
    assert_eq!(
        ledger
            .backfill_coverage(name, DEFAULT_PHASE, start, d(2026, 1, 2))
            .unwrap(),
        BackfillCoverage::Gap {
            from: d(2026, 1, 3),
            to: d(2026, 1, 3)
        }
    );

    // Widening the range back over Jan 3 queues only Jan 3 and then covers Jan 2..4.
    ledger
        .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
        .unwrap();
    let jan3 = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    assert_eq!(jan3.chunk_start, "2026-01-03");
    assert!(
        ledger
            .claim_next_chunk(name, DEFAULT_PHASE)
            .unwrap()
            .is_none()
    );
    ledger.mark_chunk_completed::<&str>(jan3.id, &[]).unwrap();
    assert_eq!(
        ledger
            .backfill_coverage(name, DEFAULT_PHASE, start, end)
            .unwrap(),
        BackfillCoverage::Complete { start, end }
    );
    // A range that starts before every completed chunk is not covered either.
    assert_eq!(
        ledger
            .backfill_coverage(name, DEFAULT_PHASE, d(2026, 1, 1), end)
            .unwrap(),
        BackfillCoverage::Gap {
            from: d(2026, 1, 1),
            to: d(2026, 1, 1)
        }
    );
}

#[test]
fn an_inherited_pending_row_over_completed_days_is_replaced_by_its_uncovered_days() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let name = "orders";
    let plan = [(d(2025, 1, 1), d(2025, 1, 3))];
    ledger
        .seed_backfill_chunks(name, &[(d(2025, 1, 1), d(2025, 1, 2))], DEFAULT_PHASE)
        .unwrap();
    let done = ledger
        .claim_next_chunk(name, DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    ledger.mark_chunk_completed::<&str>(done.id, &[]).unwrap();
    // An older planner left a pending Jan 1..3 row (and a failed Jan 2..5 row) on top of
    // completed Jan 1..2.
    let conn = Connection::open(root.join(LEDGER_FILENAME)).unwrap();
    for (start, end, status) in [
        ("2025-01-01", "2025-01-03", "pending"),
        ("2025-01-02", "2025-01-05", "failed"),
    ] {
        conn.execute(
            "INSERT INTO backfill_chunks (connector_name, phase, chunk_start, chunk_end, \
             order_index, status, attempts, updated_at_utc) \
             VALUES (?, ?, ?, ?, 0, ?, 0, '2025-01-01T00:00:00+00:00')",
            rusqlite::params![name, DEFAULT_PHASE, start, end, status],
        )
        .unwrap();
    }
    drop(conn);

    ledger
        .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
        .unwrap();
    assert_eq!(
        chunk_rows(&root),
        [
            row("2025-01-01", "2025-01-02", "completed"),
            row("2025-01-03", "2025-01-03", "pending"),
        ]
    );
    let mut claimed = Vec::new();
    while let Some(chunk) = ledger.claim_next_chunk(name, DEFAULT_PHASE).unwrap() {
        claimed.push(format!("{}..{}", chunk.chunk_start, chunk.chunk_end));
        ledger.mark_chunk_completed::<&str>(chunk.id, &[]).unwrap();
    }
    assert_eq!(claimed, ["2025-01-03..2025-01-03"]);
    assert_eq!(
        ledger
            .backfill_coverage(name, DEFAULT_PHASE, d(2025, 1, 1), d(2025, 1, 3))
            .unwrap(),
        BackfillCoverage::Complete {
            start: d(2025, 1, 1),
            end: d(2025, 1, 3)
        }
    );
}

#[test]
fn a_pruned_split_child_requeues_its_uncovered_day() {
    for stale_status in ["pending", "failed"] {
        let (_d, root) = state_root();
        let ledger = SyncLedger::open(&root).unwrap();
        let name = "orders";
        let plan = [(d(2025, 1, 1), d(2025, 1, 6))];
        ledger
            .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
            .unwrap();
        let wide = ledger
            .claim_next_chunk(name, DEFAULT_PHASE)
            .unwrap()
            .unwrap();
        ledger
            .split_backfill_chunk(
                wide.id,
                (d(2025, 1, 1), d(2025, 1, 3)),
                (d(2025, 1, 4), d(2025, 1, 6)),
            )
            .unwrap();
        // Jan 1..2 was completed by an earlier plan while Jan 1..3 is still unstarted.
        let conn = Connection::open(root.join(LEDGER_FILENAME)).unwrap();
        conn.execute(
            "UPDATE backfill_chunks SET status = ? \
             WHERE chunk_start = '2025-01-01' AND chunk_end = '2025-01-03'",
            [stale_status],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO backfill_chunks (connector_name, phase, chunk_start, chunk_end, \
             order_index, status, attempts, updated_at_utc) \
             VALUES (?, ?, '2025-01-01', '2025-01-02', 0, 'completed', 1, '2025-01-01T00:00:00Z')",
            [name, DEFAULT_PHASE],
        )
        .unwrap();
        drop(conn);
        assert_eq!(
            chunk_rows(&root),
            [
                row("2025-01-01", "2025-01-02", "completed"),
                row("2025-01-01", "2025-01-03", stale_status),
                row("2025-01-01", "2025-01-06", "split"),
                row("2025-01-04", "2025-01-06", "pending"),
            ]
        );

        // Reseeding drops stale Jan 1..3 and queues only Jan 3, never Jan 1..2 or Jan 4..6.
        ledger
            .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
            .unwrap();
        let expected = [
            row("2025-01-01", "2025-01-02", "completed"),
            row("2025-01-01", "2025-01-06", "split"),
            row("2025-01-03", "2025-01-03", "pending"),
            row("2025-01-04", "2025-01-06", "pending"),
        ];
        assert_eq!(chunk_rows(&root), expected, "{stale_status}");
        ledger
            .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
            .unwrap();
        assert_eq!(chunk_rows(&root), expected, "reseeding is idempotent");

        let mut claimed = Vec::new();
        while let Some(chunk) = ledger.claim_next_chunk(name, DEFAULT_PHASE).unwrap() {
            claimed.push(format!("{}..{}", chunk.chunk_start, chunk.chunk_end));
            ledger.mark_chunk_completed::<&str>(chunk.id, &[]).unwrap();
        }
        claimed.sort();
        assert_eq!(
            claimed,
            ["2025-01-03..2025-01-03", "2025-01-04..2025-01-06"]
        );
        assert_eq!(
            ledger
                .backfill_coverage(name, DEFAULT_PHASE, d(2025, 1, 1), d(2025, 1, 6))
                .unwrap(),
            BackfillCoverage::Complete {
                start: d(2025, 1, 1),
                end: d(2025, 1, 6)
            }
        );
        ledger
            .seed_backfill_chunks(name, &plan, DEFAULT_PHASE)
            .unwrap();
        assert_eq!(ledger.backfill_progress(name, None).unwrap().pending, 0);
    }
}

fn binding(spec: &str, account: &str) -> archway_data_ledger::BackfillBinding {
    archway_data_ledger::BackfillBinding {
        spec_sha256: spec.into(),
        account_id: account.into(),
    }
}

/// `(chunk_start, chunk_end, status, spec_sha256, account_id)` of one chunk.
type BoundChunk = (String, String, String, Option<String>, Option<String>);

fn bound_chunks(root: &Path) -> Vec<BoundChunk> {
    let con = Connection::open(root.join(LEDGER_FILENAME)).unwrap();
    let mut stmt = con
        .prepare(
            "SELECT chunk_start, chunk_end, status, spec_sha256, account_id \
             FROM backfill_chunks ORDER BY chunk_start, chunk_end",
        )
        .unwrap();
    stmt.query_map([], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

#[test]
fn split_children_inherit_the_binding_and_never_move_to_another_account() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let a = binding("spec", "account-a");
    ledger
        .bind_backfill_chunks("shop", DEFAULT_PHASE, &a)
        .unwrap();
    ledger
        .seed_backfill_chunks("shop", &[(d(2024, 1, 1), d(2024, 1, 4))], DEFAULT_PHASE)
        .unwrap();
    ledger
        .stamp_backfill_chunks("shop", DEFAULT_PHASE, &a)
        .unwrap();
    let wide = ledger
        .claim_next_chunk("shop", DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    ledger
        .split_backfill_chunk(
            wide.id,
            (d(2024, 1, 1), d(2024, 1, 2)),
            (d(2024, 1, 3), d(2024, 1, 4)),
        )
        .unwrap();
    while let Some(chunk) = ledger.claim_next_chunk("shop", DEFAULT_PHASE).unwrap() {
        ledger.mark_chunk_completed_bound(chunk.id, &a).unwrap();
    }
    let rows = bound_chunks(&root);
    assert_eq!(rows.len(), 3);
    assert!(
        rows.iter()
            .all(|r| r.3.as_deref() == Some("spec") && r.4.as_deref() == Some("account-a")),
        "{rows:?}"
    );
    assert!(
        !ledger
            .backfill_binding_stale("shop", DEFAULT_PHASE, &a)
            .unwrap()
    );

    // Account B never relabels account A's completed children: everything is invalidated.
    let b = binding("spec", "account-b");
    assert!(
        ledger
            .backfill_binding_stale("shop", DEFAULT_PHASE, &b)
            .unwrap()
    );
    assert_eq!(
        ledger
            .bind_backfill_chunks("shop", DEFAULT_PHASE, &b)
            .unwrap(),
        3
    );
    assert!(bound_chunks(&root).is_empty());
}

#[test]
fn chunks_of_unknown_provenance_are_invalidated_not_adopted() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    // A chunk completed before binding existed (NULL binding).
    ledger
        .seed_backfill_chunks("shop", &[(d(2024, 1, 1), d(2024, 1, 1))], DEFAULT_PHASE)
        .unwrap();
    let legacy = ledger
        .claim_next_chunk("shop", DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    ledger.mark_chunk_completed::<&str>(legacy.id, &[]).unwrap();
    let a = binding("spec", "account-a");
    assert!(
        ledger
            .backfill_binding_stale("shop", DEFAULT_PHASE, &a)
            .unwrap()
    );
    assert_eq!(
        ledger
            .bind_backfill_chunks("shop", DEFAULT_PHASE, &a)
            .unwrap(),
        1
    );
    ledger
        .seed_backfill_chunks("shop", &[(d(2024, 1, 1), d(2024, 1, 1))], DEFAULT_PHASE)
        .unwrap();
    ledger
        .stamp_backfill_chunks("shop", DEFAULT_PHASE, &a)
        .unwrap();
    let rows = bound_chunks(&root);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].2, "pending", "legacy completion must be redone");
    assert_eq!(rows[0].4.as_deref(), Some("account-a"));
}

#[test]
fn every_interrupted_chunk_is_reclaimed_at_once() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    let days: Vec<_> = (1..=3).map(|n| (d(2024, 1, n), d(2024, 1, n))).collect();
    ledger
        .seed_backfill_chunks("shop", &days, DEFAULT_PHASE)
        .unwrap();
    // Three workers died mid-chunk.
    let running = ledger
        .claim_next_chunks("shop", Some(3), DEFAULT_PHASE, false)
        .unwrap();
    assert_eq!(running.len(), 3);
    assert_eq!(
        ledger
            .reset_interrupted_chunks("shop", DEFAULT_PHASE)
            .unwrap(),
        3
    );
    let claimable = ledger
        .claim_next_chunks("shop", None, DEFAULT_PHASE, false)
        .unwrap();
    assert_eq!(claimable.len(), 3);
}

#[test]
fn completed_sub_day_intervals_are_persisted_per_chunk() {
    let (_d, root) = state_root();
    let ledger = SyncLedger::open(&root).unwrap();
    ledger
        .seed_backfill_chunks("shop", &[(d(2024, 1, 5), d(2024, 1, 5))], DEFAULT_PHASE)
        .unwrap();
    let chunk = ledger
        .claim_next_chunk("shop", DEFAULT_PHASE)
        .unwrap()
        .unwrap();
    assert!(ledger.chunk_intervals(chunk.id).unwrap().is_empty());
    let first = ("2024-01-05T00:00:00+00:00", "2024-01-05T12:00:00+00:00");
    let second = ("2024-01-05T12:00:00+00:00", "2024-01-05T18:00:00+00:00");
    for (s, e) in [first, second, first] {
        ledger.record_chunk_interval(chunk.id, s, e).unwrap();
    }
    // A fresh handle (a restarted process) still sees both, once each.
    let reopened = SyncLedger::open_read_only(&root).unwrap();
    assert_eq!(
        reopened.chunk_intervals(chunk.id).unwrap(),
        [
            (first.0.to_owned(), first.1.to_owned()),
            (second.0.to_owned(), second.1.to_owned())
        ]
    );
}
