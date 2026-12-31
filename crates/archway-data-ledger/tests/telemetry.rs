use std::fs;
use std::time::Duration;

use archway_data_core::{OperationLock, lock_sidecar_path};
use archway_data_ledger::{
    ColumnFingerprint, ColumnTypeChange, DriftCounts, LedgerError, SchemaDiff, SchemaDriftOutcome,
    SyncLedger, SyncResult, TelemetryMetrics,
};
use archway_data_manifest::SchemaDriftPolicy::{Evolve, Freeze, Warn};
use chrono::{TimeZone, Utc};
use rusqlite::Connection;

fn column(name: &str) -> ColumnFingerprint {
    ColumnFingerprint {
        schema: "main".into(),
        table: "orders".into(),
        column_name: name.into(),
        data_type: "BIGINT".into(),
        is_nullable: true,
    }
}

#[test]
fn optional_reads_and_quick_check_leave_v2_files_untouched() {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let reader = SyncLedger::open_read_only(&root).unwrap();
    assert!(reader.quick_check().is_err());
    assert_eq!(
        reader.telemetry_metrics().unwrap(),
        TelemetryMetrics::default()
    );
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);

    let ledger = SyncLedger::open(&root).unwrap();
    fs::remove_file(lock_sidecar_path(ledger.db_path())).unwrap();
    let original = fs::read(ledger.db_path()).unwrap();
    reader.quick_check().unwrap();
    assert_eq!(reader.latest_telemetry("shop").unwrap(), None);
    assert_eq!(
        reader.telemetry_metrics().unwrap(),
        TelemetryMetrics::default()
    );
    assert!(matches!(
        reader.record_telemetry("shop", "run", 0, 0, 0, 0, None, Utc::now()),
        Err(LedgerError::ReadOnly)
    ));
    assert!(matches!(
        reader.record_and_evaluate_schema_drift("shop", Evolve, &[], Utc::now()),
        Err(LedgerError::ReadOnly)
    ));
    assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    assert_eq!(fs::read(ledger.db_path()).unwrap(), original);

    fs::write(ledger.db_path(), []).unwrap();
    assert!(reader.quick_check().is_err());
    fs::write(ledger.db_path(), b"corrupt").unwrap();
    assert!(reader.quick_check().is_err());
}

#[test]
fn quick_check_refuses_an_active_writer() {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let ledger = SyncLedger::open(&root).unwrap();
    let _guard = OperationLock::acquire_exclusive(ledger.db_path(), Duration::ZERO).unwrap();
    std::thread::spawn(move || {
        assert!(matches!(
            ledger.quick_check(),
            Err(LedgerError::Core(
                archway_data_core::CoreError::LockTimeout(_)
            ))
        ));
    })
    .join()
    .unwrap();
}

#[test]
fn telemetry_preserves_worker_rows_and_backfills_missing_counts() {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let ledger = SyncLedger::open(&root).unwrap();
    let now = Utc::now();
    for (name, reported, growth, expected) in
        [("merge", Some(5_000), 0, 5_000), ("packaged", None, 17, 17)]
    {
        let mut result = SyncResult::new("ok", now, now, now);
        result.metadata.rows_loaded = reported;
        let state = ledger.record_sync_result(name, &result).unwrap();
        assert_eq!(state.last_rows_loaded, reported);

        ledger
            .record_telemetry(name, "run", growth, 5_000, 0, 8192, None, now)
            .unwrap();
        let telemetry = ledger.latest_telemetry(name).unwrap().unwrap();
        assert_eq!(telemetry.rows_loaded, growth);
        let state = ledger.get_connector_state(name).unwrap().unwrap();
        assert_eq!(state.last_rows_loaded, Some(expected));
    }
}

#[test]
fn telemetry_survives_reopen_and_counts_each_connector_run_once() {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let ledger = SyncLedger::open(&root).unwrap();
    let first = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let last = first + chrono::Duration::nanoseconds(1);
    ledger
        .record_sync_result("shop", &SyncResult::new("ok", first, last, last))
        .unwrap();
    ledger
        .record_telemetry("shop", "second", 3, 23, 4000, 9000, true, last)
        .unwrap();
    ledger
        .record_telemetry("shop", "first", 20, 20, 5000, 5000, false, first)
        .unwrap();
    ledger
        .record_telemetry("shop", "second", 3, 23, 4000, 9000, true, last)
        .unwrap();
    ledger
        .record_telemetry("other", "second", 0, 0, 0, 0, None, last)
        .unwrap();
    let ro = SyncLedger::open_read_only(&root).unwrap();
    let latest = ro.latest_telemetry("shop").unwrap().unwrap();
    assert_eq!(latest.run_id, "second");
    assert_eq!(latest.rows_loaded, 3);
    assert_eq!(latest.total_rows, 23);
    assert_eq!(latest.bytes_written, 4000);
    assert_eq!(latest.db_file_bytes, 9000);
    assert_eq!(latest.worker_reused, Some(true));
    assert_eq!(
        ro.get_connector_state("shop")
            .unwrap()
            .unwrap()
            .last_rows_loaded,
        Some(3)
    );
    assert_eq!(ro.latest_telemetry("missing").unwrap(), None);
    let metrics = ro.telemetry_metrics().unwrap();
    assert_eq!(metrics.latest["shop"], latest);
    assert_eq!(metrics.latest["other"].worker_reused, None);
    assert_eq!(metrics.workers_reused, 1);
    assert_eq!(metrics.cold_spawns, 1);
    assert!(metrics.drift.is_empty());
    let db = Connection::open(ledger.db_path()).unwrap();
    assert_eq!(
        db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
}

#[test]
fn schema_policy_controls_persisted_baseline_and_reports_exact_changes() {
    use SchemaDriftOutcome::*;
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let ledger = SyncLedger::open(&root).unwrap();
    let old = [column("id"), column("obsolete")];
    let new = [
        ColumnFingerprint {
            data_type: "VARCHAR".into(),
            ..column("id")
        },
        column("added"),
    ];
    let expected = SchemaDiff {
        added_columns: vec![new[1].clone()],
        removed_columns: vec![old[1].clone()],
        type_changed_columns: vec![ColumnTypeChange {
            before: old[0].clone(),
            after: new[0].clone(),
        }],
    };
    for (name, policy, outcome, counts) in [
        (
            "e",
            Evolve,
            Evolved {
                diff: expected.clone(),
            },
            DriftCounts {
                evolved: 1,
                ..Default::default()
            },
        ),
        (
            "w",
            Warn,
            Warned {
                diff: expected.clone(),
            },
            DriftCounts {
                warned: 1,
                ..Default::default()
            },
        ),
        (
            "f",
            Freeze,
            FrozenViolation {
                diff: expected.clone(),
            },
            DriftCounts {
                frozen: 1,
                ..Default::default()
            },
        ),
    ] {
        let check = |columns: &[ColumnFingerprint]| {
            ledger
                .record_and_evaluate_schema_drift(name, policy, columns, Utc::now())
                .unwrap()
        };
        assert_eq!(check(&old), Clean);
        assert_eq!(check(&[old[1].clone(), old[0].clone()]), Clean);
        assert_eq!(check(&new), outcome);
        assert_eq!(check(if policy == Freeze { &old } else { &new }), Clean);
        let metrics = SyncLedger::open_read_only(&root)
            .unwrap()
            .telemetry_metrics()
            .unwrap();
        assert_eq!(metrics.drift[name], counts);
        assert!(metrics.latest.is_empty());
    }
}

#[test]
fn freeze_checks_additions_empty_schemas_and_nullability_without_name_collisions() {
    use SchemaDriftOutcome::*;
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let ledger = SyncLedger::open(&root).unwrap();
    let check = |policy, columns: &[ColumnFingerprint]| {
        ledger
            .record_and_evaluate_schema_drift("shop", policy, columns, Utc::now())
            .unwrap()
    };
    assert_eq!(check(Freeze, &[]), Clean);
    let mut columns = [
        column("id"),
        ColumnFingerprint {
            schema: "archive".into(),
            ..column("id")
        },
        ColumnFingerprint {
            table: "customers".into(),
            ..column("id")
        },
    ];
    let FrozenViolation { diff } = check(Freeze, &columns) else {
        panic!("addition passed freeze")
    };
    assert_eq!(diff.added_columns.len(), 3);
    assert_eq!(check(Freeze, &[]), Clean);
    assert!(matches!(check(Evolve, &columns), Evolved { .. }));
    assert!(
        ledger
            .record_and_evaluate_schema_drift(
                "shop",
                Evolve,
                &[column("id"), column("id")],
                Utc::now()
            )
            .is_err()
    );
    columns[1].is_nullable = false;
    let FrozenViolation { diff } = check(Freeze, &columns) else {
        panic!("nullability change passed freeze")
    };
    assert_eq!(diff.type_changed_columns.len(), 1);
    assert_eq!(diff.type_changed_columns[0].after, columns[1]);
    let FrozenViolation { diff } = check(Freeze, &[]) else {
        panic!("removal passed freeze")
    };
    assert_eq!(diff.removed_columns.len(), 3);
    assert!(diff.removed_columns.iter().all(|column| column.is_nullable));
}
