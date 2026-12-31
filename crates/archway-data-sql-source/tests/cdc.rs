use archway_data_sql_source::{
    cdc::{CdcApplier, CdcError, CommitReceipt, DeleteMode},
    pgoutput::{Message, PgLsn, Relation, RelationColumn, TupleValue},
};
use duckdb::Connection;

fn applier(mode: DeleteMode) -> CdcApplier {
    let mut result = CdcApplier::new("orders_slot", mode).unwrap();
    result
        .map_table("public", "orders", "main", "copied_orders")
        .unwrap();
    result
}

fn setup(db: &Connection) {
    db.execute_batch("CREATE TABLE copied_orders(id BIGINT PRIMARY KEY, note VARCHAR)")
        .unwrap();
}
fn relation() -> Message {
    Message::Relation(Relation {
        rel_id: 1,
        namespace: "public".into(),
        name: "orders".into(),
        replica_identity: b'd',
        columns: vec![
            RelationColumn {
                flags: 1,
                name: "id".into(),
                type_oid: 20,
                type_modifier: -1,
            },
            RelationColumn {
                flags: 0,
                name: "note".into(),
                type_oid: 25,
                type_modifier: -1,
            },
        ],
    })
}
fn begin(lsn: u64) -> Message {
    Message::Begin {
        final_lsn: PgLsn(lsn),
        commit_timestamp_us: 12,
        xid: 10,
    }
}
fn commit(lsn: u64) -> Message {
    Message::Commit {
        flags: 0,
        commit_lsn: PgLsn(lsn),
        end_lsn: PgLsn(lsn + 1),
        commit_timestamp_us: 12,
    }
}
fn text(value: &str) -> TupleValue {
    TupleValue::Text(value.to_owned())
}
fn insert(id: &str, note: &str) -> Message {
    Message::Insert {
        rel_id: 1,
        tuple: vec![text(id), text(note)],
    }
}
fn delete(id: &str) -> Message {
    Message::Delete {
        rel_id: 1,
        key_or_old: vec![text(id), TupleValue::Null],
        is_full_old: false,
    }
}
fn checkpoint(db: &Connection) -> PgLsn {
    let value: i64 = db
        .query_row(
            "SELECT confirmed_lsn FROM main._archway_cdc_checkpoints WHERE slot_name='orders_slot'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    PgLsn(value as u64)
}
fn count(db: &Connection) -> i64 {
    db.query_row("SELECT count(*) FROM copied_orders", [], |r| r.get(0))
        .unwrap()
}
fn run(db: &mut Connection, apply: &mut CdcApplier, messages: Vec<Message>) -> CommitReceipt {
    let mut receipt = None;
    for message in messages {
        if let Some(applied) = apply.apply(db, message).unwrap() {
            assert!(receipt.replace(applied).is_none());
        }
    }
    receipt.unwrap()
}

#[test]
fn publication_can_omit_an_excluded_column() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    let mut apply = CdcApplier::new("orders_slot", DeleteMode::HardDelete).unwrap();
    apply
        .map_table_excluding(
            "public",
            "orders",
            "main",
            "copied_orders",
            &["email".into()],
        )
        .unwrap();
    run(
        &mut db,
        &mut apply,
        vec![begin(10), relation(), insert("1", "published"), commit(10)],
    );
    let note: String = db
        .query_row("SELECT note FROM copied_orders WHERE id = 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(note, "published");
    assert_eq!(checkpoint(&db), PgLsn(11));
}

#[test]
fn hard_delete_and_identity_changing_update_with_unchanged_toast() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    let mut apply = applier(DeleteMode::HardDelete);
    let receipt = run(
        &mut db,
        &mut apply,
        vec![
            begin(10),
            relation(),
            insert("1", "kept"),
            insert("2", "discarded"),
            Message::Update {
                rel_id: 1,
                old_key: Some(vec![text("1"), TupleValue::Null]),
                old_tuple: None,
                new_tuple: vec![text("3"), TupleValue::UnchangedToast],
            },
            delete("2"),
            commit(10),
        ],
    );
    assert_eq!(count(&db), 1);
    let row: (i64, String) = db
        .query_row("SELECT * FROM copied_orders", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(row, (3, "kept".into()));
    assert_eq!(receipt.confirmed_lsn, PgLsn(11));
    assert!(!receipt.replayed);
    assert_eq!(checkpoint(&db), PgLsn(11));
    run(
        &mut db,
        &mut apply,
        vec![
            begin(20),
            Message::Truncate {
                options: 3,
                rel_ids: vec![1],
            },
            commit(20),
        ],
    );
    assert_eq!(count(&db), 0);
}

#[test]
fn soft_delete_persists_wal_timestamp_and_allows_reinsertion() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    let mut apply = applier(DeleteMode::SoftDelete);
    run(
        &mut db,
        &mut apply,
        vec![
            begin(10),
            relation(),
            insert("1", "first"),
            Message::Update {
                rel_id: 1,
                old_key: None,
                old_tuple: None,
                new_tuple: vec![text("1"), text("updated")],
            },
            delete("1"),
            commit(10),
        ],
    );
    let row: (String, String) = db
        .query_row(
            "SELECT note,_archway_deleted_at FROM copied_orders",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        row,
        ("updated".into(), "2000-01-01T00:00:00.000012+00:00".into())
    );
    run(
        &mut db,
        &mut apply,
        vec![begin(20), insert("1", "again"), commit(20)],
    );
    let live: String = db
        .query_row(
            "SELECT note FROM copied_orders WHERE _archway_deleted_at IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(live, "again");
}

#[test]
fn durable_checkpoint_handles_crash_before_commit_and_replay_after_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let file = root.join("warehouse.duckdb");
    {
        let mut db = Connection::open(&file).unwrap();
        setup(&db);
        let mut apply = applier(DeleteMode::HardDelete);
        run(
            &mut db,
            &mut apply,
            vec![begin(10), relation(), insert("1", "committed"), commit(10)],
        );
        apply.apply(&mut db, begin(20)).unwrap();
        apply.apply(&mut db, insert("2", "pending")).unwrap();
        assert_eq!(count(&db), 1);
    }
    let mut db = Connection::open(&file).unwrap();
    let mut apply = applier(DeleteMode::HardDelete);
    assert_eq!(count(&db), 1);
    assert_eq!(checkpoint(&db), PgLsn(11));
    let replay = run(
        &mut db,
        &mut apply,
        vec![begin(10), relation(), insert("1", "committed"), commit(10)],
    );
    assert!(replay.replayed);
    assert_eq!(replay.confirmed_lsn, PgLsn(11));
    run(
        &mut db,
        &mut apply,
        vec![begin(20), insert("2", "pending"), commit(20)],
    );
    assert_eq!(count(&db), 2);
    assert_eq!(checkpoint(&db), PgLsn(21));
}

#[test]
fn failed_late_change_rolls_back_earlier_writes_and_checkpoint() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    let mut apply = applier(DeleteMode::HardDelete);
    run(
        &mut db,
        &mut apply,
        vec![begin(10), relation(), insert("1", "committed"), commit(10)],
    );
    for msg in [begin(20), insert("2", "would leak"), delete("99")] {
        apply.apply(&mut db, msg).unwrap();
    }
    assert!(matches!(
        apply.apply(&mut db, commit(20)),
        Err(CdcError::Identity)
    ));
    assert_eq!(count(&db), 1);
    assert_eq!(checkpoint(&db), PgLsn(11));
}

#[test]
fn malformed_input_aborts_the_entire_buffer_and_rejects_late_commit() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    let mut apply = applier(DeleteMode::HardDelete);
    for msg in [begin(10), relation(), insert("1", "buffered")] {
        apply.apply(&mut db, msg).unwrap();
    }
    assert!(apply.apply_bytes(&mut db, b"I").is_err());
    assert!(apply.apply(&mut db, commit(10)).is_err());
    assert_eq!(count(&db), 0);
    let n: i64 = db.query_row("SELECT count(*) FROM information_schema.tables WHERE table_name = '_archway_cdc_checkpoints'", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 0);
}

#[test]
fn full_row_identity_handles_nulls_and_binary_key_using_bound_parameters() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    let mut apply = applier(DeleteMode::HardDelete);
    let mut rel = match relation() {
        Message::Relation(r) => r,
        _ => unreachable!(),
    };
    rel.replica_identity = b'f';
    rel.columns[0].flags = 0;
    let id = TupleValue::Binary(7_i64.to_be_bytes().to_vec());
    run(
        &mut db,
        &mut apply,
        vec![
            begin(10),
            Message::Relation(rel),
            Message::Insert {
                rel_id: 1,
                tuple: vec![id.clone(), TupleValue::Null],
            },
            Message::Update {
                rel_id: 1,
                old_key: None,
                old_tuple: Some(vec![id.clone(), TupleValue::Null]),
                new_tuple: vec![id.clone(), text("it's real")],
            },
            Message::Delete {
                rel_id: 1,
                key_or_old: vec![id, text("it's real")],
                is_full_old: true,
            },
            commit(10),
        ],
    );
    assert_eq!(count(&db), 0);
    assert_eq!(checkpoint(&db), PgLsn(11));
}

#[test]
fn invalid_targets_cannot_write_internal_tables_and_lsns_compare_unsigned() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    let mut apply = applier(DeleteMode::HardDelete);
    for table in ["_Archway_cdc_checkpoints", "bad.name", "t\";--"] {
        assert!(apply.map_table("public", "other", "main", table).is_err());
    }
    let high = u64::MAX - 1;
    run(
        &mut db,
        &mut apply,
        vec![begin(high), relation(), insert("1", "newer"), commit(high)],
    );
    let older = run(
        &mut db,
        &mut apply,
        vec![begin(10), insert("2", "older"), commit(10)],
    );
    assert_eq!(
        older,
        CommitReceipt {
            confirmed_lsn: PgLsn(u64::MAX),
            replayed: true
        }
    );
    assert_eq!(count(&db), 1);
    assert_eq!(checkpoint(&db), PgLsn(u64::MAX));
}

#[test]
fn temporary_shadow_tables_cannot_capture_wal_or_checkpoint() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    db.execute_batch("CREATE TEMP TABLE copied_orders (id BIGINT, note VARCHAR); CREATE TEMP TABLE _archway_cdc_checkpoints (dummy INTEGER)").unwrap();
    let mut apply = applier(DeleteMode::HardDelete);
    for schema in ["temp", "SYSTEM", "information_schema", "pg_catalog"] {
        assert!(
            apply
                .map_table("public", "other", schema, "target")
                .is_err()
        );
    }
    run(
        &mut db,
        &mut apply,
        vec![begin(10), relation(), insert("1", "durable"), commit(10)],
    );
    let saved: i64 = db
        .query_row(
            "SELECT confirmed_lsn FROM main._archway_cdc_state WHERE slot_name='orders_slot'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(saved, 11);
    db.execute_batch(
        "DROP TABLE temp.main.copied_orders; DROP TABLE temp.main._archway_cdc_checkpoints",
    )
    .unwrap();
    assert_eq!(count(&db), 1);
    assert_eq!(checkpoint(&db), PgLsn(11));
}

#[test]
fn empty_wire_namespace_means_pg_catalog_and_ambiguous_columns_fail() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    let mut apply = CdcApplier::new("orders_slot", DeleteMode::HardDelete).unwrap();
    apply
        .map_table("pg_catalog", "orders", "main", "copied_orders")
        .unwrap();
    assert!(
        apply
            .map_table("public", "other", "MAIN", "Copied_Orders")
            .is_err()
    );
    let Message::Relation(mut r) = relation() else {
        unreachable!()
    };
    r.namespace.clear();
    run(
        &mut db,
        &mut apply,
        vec![
            begin(10),
            Message::Relation(r.clone()),
            insert("1", "allowed"),
            commit(10),
        ],
    );
    r.columns[1].name = "Id".into();
    for msg in [begin(20), Message::Relation(r), insert("2", "invalid")] {
        apply.apply(&mut db, msg).unwrap();
    }
    assert!(matches!(
        apply.apply(&mut db, commit(20)),
        Err(CdcError::Relation)
    ));
    assert_eq!(count(&db), 1);
    assert_eq!(checkpoint(&db), PgLsn(11));
}

#[test]
fn soft_deleted_key_can_be_reused_by_primary_key_update() {
    let mut db = Connection::open_in_memory().unwrap();
    setup(&db);
    let mut apply = applier(DeleteMode::SoftDelete);
    run(
        &mut db,
        &mut apply,
        vec![
            begin(10),
            relation(),
            insert("1", "old"),
            delete("1"),
            insert("2", "kept"),
            commit(10),
        ],
    );
    run(
        &mut db,
        &mut apply,
        vec![
            begin(20),
            Message::Update {
                rel_id: 1,
                old_key: Some(vec![text("2"), TupleValue::Null]),
                old_tuple: None,
                new_tuple: vec![text("1"), TupleValue::UnchangedToast],
            },
            commit(20),
        ],
    );
    let row: (i64, String, Option<String>) = db
        .query_row("SELECT * FROM copied_orders", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!(row, (1, "kept".into(), None));
    assert_eq!(count(&db), 1);
}
