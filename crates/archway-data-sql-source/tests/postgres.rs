//! PostgreSQL protocol-v3 peer and DuckDB snapshot integration.
use archway_data_sql_source::{SqlSourceError, SqlWriteDisposition, sync};
use duckdb::Connection;
#[path = "common/postgres_peer.rs"]
mod postgres_peer;
use postgres_peer::{MARKER, Peer, server, spec};

#[tokio::test]
async fn readonly_guard_rejects_role_table_grant_and_writable_session() {
    for peer in [
        Peer {
            elevated: true,
            standby: true,
            ..Default::default()
        },
        Peer {
            writable: true,
            ..Default::default()
        },
        Peer {
            read_only_off: true,
            ..Default::default()
        },
    ] {
        let (env, done) = server(peer);
        let mut db = Connection::open_in_memory().unwrap();
        let err = sync(&spec(), &env, &mut db, "raw").await.unwrap_err();
        assert_eq!(err, SqlSourceError::NotReadOnly);
        tokio::task::spawn_blocking(move || done.join().unwrap())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn copy_one_hundred_thousand_rows() {
    let (env, done) = server(Peer {
        standby: true,
        rows: 100_000,
        ..Default::default()
    });
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let file = root.join("warehouse.duckdb");
    let mut db = Connection::open(&file).unwrap();
    let mut source = spec();
    source.tables[0].write_disposition = SqlWriteDisposition::Replace;
    let result = sync(&source, &env, &mut db, "raw").await.unwrap();
    let t = &result.tables[0];
    assert_eq!(t.rows_extracted, 100_000);
    assert_eq!(t.cursor_after.as_deref(), Some("100000"));
    println!(
        "PostgreSQL COPY: {} rows, {} payload bytes, {} ms, {:.0} rows/second",
        t.rows_extracted, t.bytes_read, t.wall_ms, t.rows_per_second
    );
    drop(db);
    let db = Connection::open(&file).unwrap();
    let totals: (i64, i64, i64) = db
        .query_row(
            "SELECT count(*),sum(id)::BIGINT,count_if(note = 'row-' || id)::BIGINT FROM raw.orders",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(totals, (100_000, 5_000_050_000, 99_996));
    let notes = db
        .prepare("SELECT note FROM raw.orders WHERE id <= 4 ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get::<_, Option<String>>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        notes,
        [
            None,
            Some("\\N".into()),
            Some(String::new()),
            Some("line1,é\nline2\"quoted\"".into())
        ]
    );
    let cols: String = db.query_row("SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'raw' AND table_name = 'orders'",[],|r|r.get(0)).unwrap();
    assert_eq!(cols, "id,note");
    tokio::task::spawn_blocking(move || done.join().unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn merge_resumes_overlapping_cursor_and_replaces_changed_values() {
    let mut db = Connection::open_in_memory().unwrap();
    for (peer, before, after) in [
        (
            Peer {
                rows: 50,
                ..Default::default()
            },
            None,
            "50",
        ),
        (
            Peer {
                resume: true,
                rows: 11,
                ..Default::default()
            },
            Some("50"),
            "60",
        ),
    ] {
        let (env, done) = server(peer);
        let receipt = sync(&spec(), &env, &mut db, "raw").await.unwrap();
        assert_eq!(receipt.tables[0].cursor_before.as_deref(), before);
        assert_eq!(receipt.tables[0].cursor_after.as_deref(), Some(after));
        tokio::task::spawn_blocking(move || done.join().unwrap())
            .await
            .unwrap();
    }
    let result: (i64, i64, String) = db
        .query_row(
            "SELECT count(*),count(DISTINCT id),max(note) FILTER (WHERE id=50) FROM raw.orders",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(result, (60, 60, "revised".to_owned()));
}

#[tokio::test]
async fn remote_error_text_is_discarded_and_partial_copy_is_rolled_back() {
    for peer in [
        Peer {
            auth_failure: true,
            ..Default::default()
        },
        Peer {
            copy_failure: true,
            rows: 3,
            ..Default::default()
        },
    ] {
        let (env, done) = server(peer);
        let mut db = Connection::open_in_memory().unwrap();
        let error = sync(&spec(), &env, &mut db, "raw").await.unwrap_err();
        assert_eq!(error, SqlSourceError::Source);
        for secret in [MARKER, "fixture%2Bmarker", env["SOURCE_PG_DSN"].as_str()] {
            assert!(!format!("{error} {error:?}").contains(secret));
        }
        let tables: i64 = db
            .query_row(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'raw'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(tables, 0);
        tokio::task::spawn_blocking(move || done.join().unwrap())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn replace_rereads_from_the_start_and_commits_an_empty_snapshot() {
    let mut db = Connection::open_in_memory().unwrap();
    let mut source = spec();
    source.tables[0].write_disposition = SqlWriteDisposition::Replace;
    for (n, before, after) in [
        (3, None, Some("3")),
        (1, Some("3"), Some("1")),
        (0, Some("1"), None),
    ] {
        let (env, done) = server(Peer {
            rows: n,
            ..Default::default()
        });
        let receipt = sync(&source, &env, &mut db, "raw").await.unwrap();
        assert_eq!(receipt.tables[0].cursor_before.as_deref(), before);
        assert_eq!(receipt.tables[0].cursor_after.as_deref(), after);
        let count: u32 = db
            .query_row("SELECT count(*) FROM raw.orders", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, n);
        tokio::task::spawn_blocking(move || done.join().unwrap())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn wide_copy_record_preserves_every_byte() {
    let (env, done) = server(Peer {
        rows: 1,
        wide: true,
        ..Default::default()
    });
    let mut db = Connection::open_in_memory().unwrap();
    let receipt = sync(&spec(), &env, &mut db, "raw").await.unwrap();
    assert_eq!(receipt.tables[0].rows_extracted, 1);
    let len: usize = db
        .query_row(
            "SELECT length(note) FROM raw.orders WHERE id = 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(len, 2_500_000);
    tokio::task::spawn_blocking(move || done.join().unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn copy_loads_typed_values_without_installing_extensions() {
    for (ty, csv, predicate) in [
        (
            "jsonb",
            r#""{""n"": 4}""#,
            "typeof(note) = 'JSON' AND note->>'n' = '4'",
        ),
        (
            "uuid",
            "00000000-0000-0000-0000-000000000001",
            "note = UUID '00000000-0000-0000-0000-000000000001'",
        ),
        ("date", "2020-02-29", "note = DATE '2020-02-29'"),
        (
            "timestamptz",
            "2020-02-29 03:14:15.123456+02",
            "note = TIMESTAMPTZ '2020-02-29 01:14:15.123456+00'",
        ),
        ("bool", "t", "note IS TRUE"),
        (
            "numeric",
            "12345678901234567890123456789012345678901.5",
            "note = '12345678901234567890123456789012345678901.5'",
        ),
    ] {
        let (env, done) = server(Peer {
            rows: 1,
            sample: Some((ty, csv)),
            ..Default::default()
        });
        let mut db = Connection::open_in_memory().unwrap();
        db.execute_batch("SET autoinstall_known_extensions = false")
            .unwrap();
        sync(&spec(), &env, &mut db, "raw").await.unwrap();
        let matches: bool = db
            .query_row(&format!("SELECT {predicate} FROM raw.orders"), [], |r| {
                r.get(0)
            })
            .unwrap();
        assert!(matches, "{ty}");
        tokio::task::spawn_blocking(move || done.join().unwrap())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn probe_audits_postgres_grants_even_when_extraction_opted_out() {
    for writable in [false, true] {
        let (env, done) = server(Peer {
            writable,
            ..Default::default()
        });
        let mut source = spec();
        source.require_readonly = false;
        let result = archway_data_sql_source::probe(&source, &env).await;
        assert_eq!(
            result,
            if writable {
                Err(SqlSourceError::NotReadOnly)
            } else {
                Ok(())
            }
        );
        tokio::task::spawn_blocking(move || done.join().unwrap())
            .await
            .unwrap();
    }
}
