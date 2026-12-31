//! Exercise both sides of the PostgreSQL v3 socket, including the publisher's view of feedback.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use archway_data_sql_source::{
    PgCdcReceipt, PgCdcSpec, SqlSourceError, pgoutput::PgLsn, sync_pg_cdc,
};
use duckdb::Connection;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const PRIVATE: &str = "omitted_fixture";
const LIMIT: u64 = 1024 * 1024;

fn spec() -> PgCdcSpec {
    serde_json::from_value(json!({
        "dsn_env": "SOURCE_PG_DSN",
        "slot_name": "orders_slot",
        "publication_name": "orders_pub",
        "tables": [{
            "table": "orders", "primary_key": ["id"],
            "write_disposition": "merge", "exclude_columns": ["private_detail"]
        }],
        "allow_loopback_plaintext": true,
        "snapshot_mode": "never",
        "max_transactions": 2,
        "max_wal_lag_bytes": LIMIT,
    }))
    .unwrap()
}

async fn run<F: Future<Output = ()>>(
    db: &mut Connection,
    spec: &PgCdcSpec,
    publish: impl FnOnce(TcpListener) -> F,
) -> Result<PgCdcReceipt, SqlSourceError> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let dsn = format!(
        "postgresql://reader@{}/app?sslmode=disable",
        listener.local_addr().unwrap()
    );
    let env = BTreeMap::from([("SOURCE_PG_DSN".to_string(), dsn)]);
    tokio::time::timeout(Duration::from_secs(15), async {
        let (result, ()) = tokio::join!(sync_pg_cdc(spec, &env, db, "raw"), publish(listener));
        result
    })
    .await
    .expect("wire peer stalled")
}

struct Peer(TcpStream);

impl Peer {
    async fn frame(&mut self) -> Vec<u8> {
        let len = self.0.read_u32().await.unwrap();
        assert!((4..=65536).contains(&len));
        let mut body = vec![0; len as usize - 4];
        self.0.read_exact(&mut body).await.unwrap();
        body
    }

    async fn send(&mut self, tag: u8, data: &[u8]) {
        let mut frame = vec![tag];
        frame.extend((data.len() as u32 + 4).to_be_bytes());
        frame.extend(data);
        self.0.write_all(&frame).await.unwrap();
    }

    async fn accept(listener: &TcpListener, replication: bool) -> Self {
        let mut peer = Self(listener.accept().await.unwrap().0);
        peer.0.set_nodelay(true).unwrap();
        let startup = peer.frame().await;
        assert_eq!(&startup[..4], &196608_u32.to_be_bytes());
        let params = std::str::from_utf8(&startup[4..]).unwrap();
        assert_eq!(params.contains("replication\0database\0"), replication);
        assert!(params.contains("database\0app\0"));
        peer.send(b'R', &[0; 4]).await;
        peer.send(b'Z', b"I").await;
        peer
    }

    async fn query(&mut self, expected: &str) -> String {
        assert_eq!(self.0.read_u8().await.unwrap(), b'Q');
        let mut body = self.frame().await;
        assert_eq!(body.pop(), Some(0));
        let sql = String::from_utf8(body).unwrap();
        assert!(sql.contains(expected), "expected {expected}, got {sql}");
        sql
    }

    async fn complete(&mut self, command: &[u8], status: &[u8]) {
        self.send(b'C', command).await;
        self.send(b'Z', status).await;
    }

    async fn rows<const N: usize>(&mut self, rows: &[[&str; N]], status: &[u8]) {
        let mut fields = (N as u16).to_be_bytes().to_vec();
        for i in 0..N {
            fields.extend(format!("c{i}\0").as_bytes());
            fields.extend([0; 6]);
            fields.extend(25_u32.to_be_bytes());
            fields.extend([255; 6]);
            fields.extend([0; 2]);
        }
        self.send(b'T', &fields).await;
        for row in rows {
            let mut data = (N as u16).to_be_bytes().to_vec();
            for value in row {
                data.extend((value.len() as u32).to_be_bytes());
                data.extend(value.as_bytes());
            }
            self.send(b'D', &data).await;
        }
        self.complete(b"SELECT\0", status).await;
    }

    async fn role_query(listener: &TcpListener) -> Self {
        let mut peer = Self::accept(listener, true).await;
        peer.query("IDENTIFY_SYSTEM").await;
        peer.rows(&[["123456789", "1", "0/40", "app"]], b"I").await;
        let role = peer.query("rolreplication AND NOT EXISTS").await;
        for predicate in [
            "rolsuper",
            "rolbypassrls",
            "'pg_write_all_data'",
            "'pg_read_server_files'",
            "'pg_write_server_files'",
            "'pg_execute_server_program'",
            "pg_has_role(current_user, r.oid, 'MEMBER')",
        ] {
            assert!(role.contains(predicate), "{role}");
        }
        peer
    }

    async fn identify(listener: &TcpListener) -> Self {
        let mut peer = Self::role_query(listener).await;
        peer.rows(&[["t"]], b"I").await;
        let grants = peer.query("has_table_privilege").await;
        assert!(grants.contains("has_any_column_privilege"));
        assert!(grants.contains("OR has_schema_privilege(current_user, n.oid, 'CREATE')"));
        peer
    }

    async fn columns(&mut self, table: &str, names: &[[&str; 1]]) {
        let sql = self.query("pg_catalog.pg_attribute").await;
        assert!(sql.contains("a.attnum > 0 AND NOT a.attisdropped"));
        assert!(
            sql.contains("n.nspname = 'public'") && sql.contains(&format!("c.relname = '{table}'"))
        );
        self.rows(names, b"I").await;
    }

    async fn preflight(listener: &TcpListener) -> Self {
        let mut peer = Self::identify(listener).await;
        peer.rows(&[["t", "f"]], b"I").await;
        peer.columns("orders", &[["id"], ["private_detail"], ["note"]])
            .await;
        let sql = peer.query("pg_replication_slots").await;
        assert!(sql.contains("pg_wal_lsn_diff") && sql.contains("pg_current_wal_lsn()"));
        peer
    }

    async fn start(&mut self, lsn: &str) {
        let sql = self.query("START_REPLICATION SLOT").await;
        assert!(sql.contains(&format!("LOGICAL {lsn} ")));
        assert!(sql.contains("orders_slot") && sql.contains("proto_version '1'"));
        assert!(sql.contains("publication_names 'orders_pub'"));
        self.send(b'W', &[0; 3]).await;
    }

    async fn existing(listener: &TcpListener, lsn: &str) -> Self {
        let mut peer = Self::preflight(listener).await;
        peer.rows(&[["pgoutput", "t", "f", "0/10", "48"]], b"I")
            .await;
        peer.start(lsn).await;
        peer
    }

    async fn wal(&mut self, payload: &[u8]) {
        self.wal_at(0x40, payload).await;
    }

    async fn wal_at(&mut self, end: u64, payload: &[u8]) {
        let mut body = vec![b'w'];
        body.extend(0x10_u64.to_be_bytes());
        body.extend(end.to_be_bytes());
        body.extend([0; 8]);
        body.extend(payload);
        self.send(b'd', &body).await;
    }

    async fn begin(&mut self, end: u64) {
        let mut data = vec![b'B'];
        data.extend((end - 1).to_be_bytes());
        data.extend([0; 8]);
        data.extend((end as u32).to_be_bytes());
        self.wal(&data).await;
    }

    async fn commit(&mut self, end: u64) {
        let mut data = vec![b'C', 0];
        data.extend((end - 1).to_be_bytes());
        data.extend(end.to_be_bytes());
        data.extend([0; 8]);
        self.wal(&data).await;
    }

    async fn relation(&mut self) {
        let mut data = b"R\0\0\0\x01public\0orders\0d\0\x03".to_vec();
        for (flag, name, oid) in [
            (1, "id", 23_u32),
            (0, "private_detail", 25),
            (0, "note", 25),
        ] {
            data.push(flag);
            data.extend(name.as_bytes());
            data.push(0);
            data.extend(oid.to_be_bytes());
            data.extend((-1_i32).to_be_bytes());
        }
        self.wal(&data).await;
    }

    async fn change(&mut self, tag: u8, id: &str, note: &str) {
        let mut data = vec![tag, 0, 0, 0, 1, b'N', 0, 3];
        for value in [id, PRIVATE, note] {
            data.push(b't');
            data.extend((value.len() as u32).to_be_bytes());
            data.extend(value.as_bytes());
        }
        self.wal(&data).await;
    }

    async fn keepalive(&mut self, end: u64) {
        let mut data = vec![b'k'];
        data.extend(end.to_be_bytes());
        data.extend([0; 8]);
        data.push(1);
        self.send(b'd', &data).await;
    }

    async fn status(&mut self) -> u64 {
        assert_eq!(self.0.read_u8().await.unwrap(), b'd');
        let data = self.frame().await;
        assert_eq!(data.len(), 34);
        assert_eq!(data[0], b'r');
        let lsn = u64::from_be_bytes(data[1..9].try_into().unwrap());
        for position in data[9..25].as_chunks::<8>().0 {
            assert_eq!(*position, lsn.to_be_bytes());
        }
        assert_eq!(data[33], 0);
        lsn
    }

    async fn expect_status(&mut self, lsn: u64) {
        assert_eq!(self.status().await, lsn);
    }

    async fn expect_disconnect(&mut self) {
        assert_eq!(self.0.read(&mut [0; 1]).await.unwrap(), 0);
    }
}

fn target(db: &Connection) {
    db.execute_batch("CREATE SCHEMA raw;
        CREATE TABLE raw.orders(id INTEGER PRIMARY KEY, note VARCHAR, private_detail VARCHAR DEFAULT 'local');
        INSERT INTO raw.orders(id, note) VALUES (3, 'existing')").unwrap();
}

fn checkpoint(db: &Connection) -> i64 {
    db.query_row(
        "SELECT confirmed_lsn FROM main._archway_cdc_state WHERE slot_name = 'orders_slot'",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

fn contents(db: &Connection) -> String {
    db.query_row(
        "SELECT string_agg(id || ':' || note, ',' ORDER BY id) FROM raw.orders",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

#[tokio::test]
async fn idle_keepalive_commits_checkpoint_before_feedback() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("warehouse.duckdb");
    let mut db = Connection::open(&file).unwrap();
    target(&db);
    let observer = db.try_clone().unwrap();
    let mut source = spec();
    source.idle_timeout_ms = 200;
    let receipt = run(&mut db, &source, |listener| async move {
        let mut peer = Peer::existing(&listener, "0/10").await;
        peer.keepalive(0x40).await;
        peer.expect_status(0x40).await;
        assert_eq!(checkpoint(&observer), 0x40);
        peer.expect_disconnect().await;
    })
    .await
    .unwrap();

    assert_eq!(receipt.committed_lsn, PgLsn(0x40));
    assert_eq!(receipt.transactions_applied, 0);
    assert_eq!(receipt.wal_lag_bytes, 0);
    drop(db);
    assert_eq!(checkpoint(&Connection::open(file).unwrap()), 0x40);
}

#[tokio::test]
async fn streams_multiple_transactions_and_excludes_private_values() {
    let mut db = Connection::open_in_memory().unwrap();
    target(&db);
    let receipt = run(&mut db, &spec(), |listener| async move {
        let mut peer = Peer::existing(&listener, "0/10").await;
        peer.begin(0x20).await;
        peer.relation().await;
        peer.wal(b"T\0\0\0\x01\0\0\0\0\x01").await;
        peer.change(b'I', "1", "before").await;
        peer.change(b'I', "2", "remove").await;
        peer.commit(0x20).await;
        peer.expect_status(0x20).await;
        peer.begin(0x30).await;
        peer.change(b'U', "1", "after").await;
        peer.wal(b"D\0\0\0\x01K\0\x03t\0\0\0\x012nn").await;
        peer.keepalive(0x40).await;
        peer.expect_status(0x20).await;
        peer.commit(0x30).await;
        peer.expect_status(0x30).await;
    })
    .await
    .unwrap();

    assert_eq!(contents(&db), "1:after");
    let private: String = db
        .query_row("SELECT private_detail FROM raw.orders", [], |r| r.get(0))
        .unwrap();
    assert_eq!(private, "local");
    assert_eq!(checkpoint(&db), 0x30);
    assert_eq!(receipt.start_lsn, PgLsn(0x10));
    assert_eq!(receipt.committed_lsn, PgLsn(0x30));
    assert_eq!(receipt.transactions_applied, 2);
    assert_eq!(receipt.rows_inserted, 2);
    assert_eq!(receipt.rows_updated, 1);
    assert_eq!(receipt.rows_deleted, 1);
    assert_eq!(receipt.tables_truncated, 1);
    assert_eq!(receipt.status_updates_sent, 3);
    assert_eq!(receipt.wal_lag_bytes, 16);
    assert!(!receipt.snapshot_performed);
    let json = serde_json::to_string(&receipt).unwrap();
    for marker in [PRIVATE, "before", "after", "reader@", "postgresql://"] {
        assert!(!json.contains(marker));
    }
}

async fn publish_two(peer: &mut Peer) {
    peer.begin(0x20).await;
    peer.relation().await;
    peer.change(b'I', "1", "first").await;
    peer.commit(0x20).await;
    peer.expect_status(0x20).await;
    peer.begin(0x30).await;
    peer.change(b'I', "2", "second").await;
    peer.change(b'I', "3", "third").await;
    peer.keepalive(0x40).await;
    peer.expect_status(0x20).await;
    peer.commit(0x30).await;
}

#[tokio::test]
async fn failed_duckdb_commit_never_advances_feedback_and_replay_is_idempotent() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().canonicalize().unwrap().join("warehouse.duckdb");
    {
        let mut db = Connection::open(&file).unwrap();
        target(&db);
        // Row 3 conflicts after row 2 has already been written in the same DuckDB transaction.
        let error = run(&mut db, &spec(), |listener| async move {
            let mut peer = Peer::existing(&listener, "0/10").await;
            publish_two(&mut peer).await;
            peer.expect_disconnect().await;
        })
        .await
        .unwrap_err();
        assert_eq!(error, SqlSourceError::Destination);
        for value in [PRIVATE, "third", "reader@", "postgresql://"] {
            assert!(!format!("{error:?} {error}").contains(value));
        }
    }

    let mut db = Connection::open(&file).unwrap();
    assert_eq!(checkpoint(&db), 0x20);
    assert_eq!(contents(&db), "1:first,3:existing");
    db.execute("DELETE FROM raw.orders WHERE id = 3", [])
        .unwrap();
    let mut resume = spec();
    resume.idle_timeout_ms = 150;
    let receipt = run(&mut db, &resume, |listener| async move {
        // Simulate a publisher that did not record feedback for the first transaction.
        let mut peer = Peer::existing(&listener, "0/20").await;
        publish_two(&mut peer).await;
        peer.expect_status(0x30).await;
        peer.expect_disconnect().await;
    })
    .await
    .unwrap();
    assert_eq!(receipt.start_lsn, PgLsn(0x20));
    assert_eq!(receipt.transactions_applied, 1);
    assert_eq!(receipt.rows_inserted, 2);
    assert_eq!(checkpoint(&db), 0x30);
    assert_eq!(contents(&db), "1:first,2:second,3:third");
}

#[tokio::test]
async fn exported_snapshot_commits_its_consistent_point_before_wal_feedback() {
    let mut db = Connection::open_in_memory().unwrap();
    let mut source = spec();
    source.snapshot_mode = archway_data_sql_source::CdcSnapshotMode::InitialIfNoLsn;
    source.idle_timeout_ms = 200;
    let receipt = run(&mut db, &source, |listener| async move {
        let mut replication = Peer::preflight(&listener).await;
        replication.rows::<5>(&[], b"I").await;
        let create = replication.query("CREATE_REPLICATION_SLOT").await;
        assert!(
            create.contains("orders_slot") && create.contains("LOGICAL pgoutput EXPORT_SNAPSHOT")
        );
        replication
            .rows(
                &[["orders_slot", "0/28", "00000003-00000001-1", "pgoutput"]],
                b"I",
            )
            .await;

        let mut copy = Peer::accept(&listener, false).await;
        let begin = copy.query("BEGIN").await;
        assert!(begin.contains("REPEATABLE READ") && begin.contains("READ ONLY"));
        copy.complete(b"BEGIN\0", b"T").await;
        copy.query("SET TRANSACTION SNAPSHOT '00000003-00000001-1'")
            .await;
        copy.complete(b"SET\0", b"T").await;
        copy.query("information_schema.columns").await;
        copy.rows(
            &[
                ["id", "pg_catalog", "int4", "32", "0"],
                ["private_detail", "custom", "unsupported_type", "", ""],
                ["note", "pg_catalog", "text", "", ""],
            ],
            b"T",
        )
        .await;
        let sql = copy
            .query(r#"COPY (SELECT "id", "note" FROM "public"."orders""#)
            .await;
        assert!(!sql.contains("private_detail"));
        copy.send(b'H', &[0, 0, 2, 0, 0, 0, 0]).await;
        copy.send(b'd', b"\"7\",\"snapshot\"\n").await;
        copy.send(b'c', &[]).await;
        copy.complete(b"COPY 1\0", b"T").await;
        copy.query("COMMIT").await;
        copy.complete(b"COMMIT\0", b"I").await;

        replication.start("0/28").await;
        replication.keepalive(0x28).await;
        replication.expect_status(0x28).await;
        replication.expect_disconnect().await;
    })
    .await
    .unwrap();

    assert!(receipt.snapshot_performed);
    assert_eq!(receipt.start_lsn, PgLsn(0x28));
    assert_eq!(receipt.committed_lsn, PgLsn(0x28));
    assert_eq!(receipt.transactions_applied, 0);
    assert_eq!(contents(&db), "7:snapshot");
    assert_eq!(checkpoint(&db), 0x28);

    source.max_transactions = Some(1);
    let resumed = run(&mut db, &source, |listener| async move {
        let mut peer = Peer::existing(&listener, "0/28").await;
        peer.begin(0x38).await;
        peer.relation().await;
        peer.change(b'U', "7", "streamed").await;
        peer.commit(0x38).await;
        peer.expect_status(0x38).await;
    })
    .await
    .unwrap();
    assert!(!resumed.snapshot_performed);
    assert_eq!(resumed.rows_updated, 1);
    assert_eq!(contents(&db), "7:streamed");
    assert_eq!(checkpoint(&db), 0x38);
}

#[tokio::test]
async fn lag_guard_stops_at_preflight_and_on_both_replication_frame_types() {
    for frame in [None, Some(b'k'), Some(b'w')] {
        let mut db = Connection::open_in_memory().unwrap();
        target(&db);
        let error = run(&mut db, &spec(), |listener| async move {
            let mut peer = if frame.is_none() {
                let mut peer = Peer::preflight(&listener).await;
                peer.rows(&[["pgoutput", "t", "f", "0/10", "1048577"]], b"I")
                    .await;
                peer
            } else {
                let mut peer = Peer::existing(&listener, "0/10").await;
                if frame == Some(b'k') {
                    peer.keepalive(0x10 + LIMIT + 1).await;
                } else {
                    peer.wal_at(0x10 + LIMIT + 1, b"Y\0\0\0\x01public\0kind\0")
                        .await;
                }
                peer
            };
            peer.expect_disconnect().await;
        })
        .await
        .unwrap_err();
        assert_eq!(
            error,
            SqlSourceError::WalLagExceeded {
                lag_bytes: LIMIT + 1,
                limit_bytes: LIMIT
            }
        );
    }
}

#[tokio::test]
async fn never_snapshot_resume_checks_each_exclusion_before_streaming() {
    let mut db = Connection::open_in_memory().unwrap();
    target(&db);
    db.execute_batch("CREATE TABLE raw.lines(id INTEGER PRIMARY KEY)")
        .unwrap();
    let mut source = spec();
    source.max_transactions = Some(1);
    run(&mut db, &source, |listener| async move {
        let mut peer = Peer::existing(&listener, "0/10").await;
        peer.begin(0x20).await;
        peer.relation().await;
        peer.change(b'I', "1", "first").await;
        peer.commit(0x20).await;
        peer.expect_status(0x20).await;
    })
    .await
    .unwrap();

    // Validate every table even when role auditing is disabled and the checkpoint exists.
    source.require_readonly_role = false;
    let mut more = source.tables[0].clone();
    more.table = "lines".into();
    source.tables.push(more);
    for excluded in ["private_details", "PRIVATE_DETAIL", "private_detail"] {
        source.tables[1].exclude_columns = vec!["note".into(), excluded.to_owned()];
        let valid = excluded == "private_detail";
        let result = run(&mut db, &source, |listener| async move {
            let mut peer = Peer::accept(&listener, true).await;
            peer.query("IDENTIFY_SYSTEM").await;
            peer.rows(&[["123456789", "1", "0/40", "app"]], b"I").await;
            peer.columns("orders", &[["id"], ["note"], ["private_detail"]])
                .await;
            peer.columns("lines", &[["id"], ["note"], ["private_detail"]])
                .await;
            if valid {
                peer.query("pg_replication_slots").await;
                peer.rows(&[["pgoutput", "t", "f", "0/20", "32"]], b"I")
                    .await;
                peer.start("0/20").await;
                peer.begin(0x30).await;
                peer.relation().await;
                peer.change(b'U', "1", "updated").await;
                peer.commit(0x30).await;
                peer.expect_status(0x30).await;
            }
            peer.expect_disconnect().await;
        })
        .await;
        if valid {
            assert_eq!(result.unwrap().committed_lsn, PgLsn(0x30));
            assert_eq!(contents(&db), "1:updated,3:existing");
        } else {
            assert_eq!(result.unwrap_err(), SqlSourceError::InvalidSpec);
            assert_eq!(checkpoint(&db), 0x20);
            assert_eq!(contents(&db), "1:first,3:existing");
        }
    }
}

#[tokio::test]
async fn elevated_replication_role_is_refused_before_streaming() {
    let mut db = Connection::open_in_memory().unwrap();
    let error = run(&mut db, &spec(), |listener| async move {
        let mut peer = Peer::role_query(&listener).await;
        peer.rows(&[["f"]], b"I").await;
        peer.expect_disconnect().await;
    })
    .await
    .unwrap_err();
    assert_eq!(error, SqlSourceError::NotReadOnly);
}

#[tokio::test]
async fn oversized_transaction_disconnects_without_advancing_feedback_or_checkpoint() {
    enum OversizeAt {
        Begin,
        Keepalive,
        Commit,
    }
    for at in [OversizeAt::Begin, OversizeAt::Keepalive, OversizeAt::Commit] {
        let mut db = Connection::open_in_memory().unwrap();
        target(&db);
        let error = run(&mut db, &spec(), |listener| async move {
            let mut peer = Peer::existing(&listener, "0/10").await;
            let end = 0x10 + LIMIT + 1;
            if matches!(at, OversizeAt::Begin) {
                peer.begin(end + 1).await;
            } else {
                // BEGIN announces the final LSN, one byte below the commit end in this fixture.
                peer.begin(end).await;
                peer.relation().await;
                peer.change(b'I', "1", "pending").await;
                peer.keepalive(0x40).await;
                peer.expect_status(0x10).await;
                if matches!(at, OversizeAt::Commit) {
                    peer.commit(end).await;
                } else {
                    peer.keepalive(end).await;
                }
            }
            peer.expect_disconnect().await;
        })
        .await
        .unwrap_err();
        assert_eq!(
            error,
            SqlSourceError::WalLagExceeded {
                lag_bytes: LIMIT + 1,
                limit_bytes: LIMIT
            }
        );
        assert_eq!(contents(&db), "3:existing");
        assert_eq!(checkpoint(&db), 0x10);
    }
}

#[tokio::test]
async fn writable_role_and_slot_ahead_of_destination_fail_before_streaming() {
    let mut db = Connection::open_in_memory().unwrap();
    target(&db);
    let error = run(&mut db, &spec(), |listener| async move {
        let mut peer = Peer::identify(&listener).await;
        peer.rows(&[["t", "t"]], b"I").await;
        peer.expect_disconnect().await;
    })
    .await
    .unwrap_err();
    assert_eq!(error, SqlSourceError::NotReadOnly);

    db.execute_batch("CREATE TABLE IF NOT EXISTS main._archway_cdc_checkpoints
        (slot_name VARCHAR PRIMARY KEY, confirmed_lsn BIGINT NOT NULL, updated_at_utc VARCHAR NOT NULL);
        INSERT INTO main._archway_cdc_checkpoints VALUES ('orders_slot', 16, '2026-01-01T00:00:00Z')").unwrap();
    let error = run(&mut db, &spec(), |listener| async move {
        let mut peer = Peer::preflight(&listener).await;
        peer.rows(&[["pgoutput", "t", "f", "0/20", "32"]], b"I")
            .await;
        peer.expect_disconnect().await;
    })
    .await
    .unwrap_err();
    assert_eq!(error, SqlSourceError::CheckpointMismatch);
    assert_eq!(checkpoint(&db), 0x10);
}

#[tokio::test]
async fn plaintext_requires_both_loopback_and_explicit_opt_in() {
    let mut db = Connection::open_in_memory().unwrap();
    for (host, allow) in [
        ("127.0.0.1", false),
        ("192.0.2.1", true),
        ("db.invalid", true),
    ] {
        let mut source = spec();
        source.allow_loopback_plaintext = allow;
        let dsn = format!("postgres://reader@{host}/app?sslmode=disable");
        let env = BTreeMap::from([("SOURCE_PG_DSN".to_owned(), dsn)]);
        let error = sync_pg_cdc(&source, &env, &mut db, "raw")
            .await
            .unwrap_err();
        assert_eq!(error, SqlSourceError::InvalidDsn);
    }
}

#[tokio::test]
async fn periodic_feedback_uses_last_durable_checkpoint_during_open_transaction() {
    let mut db = Connection::open_in_memory().unwrap();
    target(&db);
    let mut source = spec();
    source.status_interval_ms = 100;
    source.max_transactions = Some(1);
    let receipt = run(&mut db, &source, |listener| async move {
        let mut peer = Peer::existing(&listener, "0/10").await;
        peer.begin(0x20).await;
        peer.relation().await;
        peer.change(b'I', "1", "pending").await;
        peer.expect_status(0x10).await;
        peer.commit(0x20).await;
        // The scheduler may have sent more than one heartbeat before the commit.
        loop {
            let lsn = peer.status().await;
            if lsn == 0x20 {
                break;
            }
            assert_eq!(lsn, 0x10);
        }
    })
    .await
    .unwrap();
    assert!(receipt.status_updates_sent >= 2);
    assert_eq!(checkpoint(&db), 0x20);
}

#[tokio::test]
async fn lag_during_copy_rolls_back_the_whole_snapshot() {
    use archway_data_sql_source::CdcSnapshotMode;
    let mut source = spec();
    source.status_interval_ms = 100;
    source.snapshot_mode = CdcSnapshotMode::InitialIfNoLsn;
    let mut db = Connection::open_in_memory().unwrap();
    target(&db);
    let error = run(&mut db, &source, |listener| async move {
        let mut stream = Peer::preflight(&listener).await;
        stream.rows::<5>(&[], b"I").await;
        stream.query("CREATE_REPLICATION_SLOT").await;
        stream
            .rows(
                &[["orders_slot", "0/20", "00000001-00000001-1", "pgoutput"]],
                b"I",
            )
            .await;
        let mut copy = Peer::accept(&listener, false).await;
        copy.query("BEGIN").await;
        copy.complete(b"BEGIN\0", b"T").await;
        copy.query("SET TRANSACTION SNAPSHOT").await;
        copy.complete(b"SET\0", b"T").await;
        copy.query("information_schema.columns").await;
        copy.rows(
            &[
                ["id", "pg_catalog", "int4", "32", "0"],
                ["private_detail", "pg_catalog", "text", "", ""],
            ],
            b"T",
        )
        .await;
        copy.query("COPY").await;
        copy.send(b'H', &[0, 0, 1, 0, 0]).await;
        copy.send(b'd', b"1\n").await;
        stream.query("pg_wal_lsn_diff").await;
        stream
            .rows(&[["pgoutput", "t", "f", "0/20", "1048577"]], b"I")
            .await;
        stream.expect_disconnect().await;
        copy.expect_disconnect().await;
    })
    .await
    .unwrap_err();
    assert_eq!(
        error,
        SqlSourceError::WalLagExceeded {
            lag_bytes: LIMIT + 1,
            limit_bytes: LIMIT
        }
    );
    assert_eq!(contents(&db), "3:existing");
    assert_eq!(
        db.query_row("SELECT count(*) FROM main._archway_cdc_state", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn an_interrupted_transaction_does_not_finish_as_an_idle_tick() {
    let mut db = Connection::open_in_memory().unwrap();
    target(&db);
    let mut source = spec();
    source.idle_timeout_ms = 150;
    let error = run(&mut db, &source, |listener| async move {
        let mut peer = Peer::existing(&listener, "0/10").await;
        peer.begin(0x20).await;
        peer.relation().await;
        peer.change(b'I', "2", "pending").await;
        peer.keepalive(0x40).await;
        peer.expect_status(0x10).await;
        peer.expect_disconnect().await;
    })
    .await
    .unwrap_err();
    assert_eq!(error, SqlSourceError::Timeout);
    assert_eq!(contents(&db), "3:existing");
    assert_eq!(checkpoint(&db), 0x10);
}

#[tokio::test]
async fn server_cannot_downgrade_default_tls() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let dsn = format!("postgres://reader@{}/app", listener.local_addr().unwrap());
    let env = BTreeMap::from([("SOURCE_PG_DSN".to_string(), dsn)]);
    let mut db = Connection::open_in_memory().unwrap();
    let mut source = spec();
    source.allow_loopback_plaintext = false;
    let peer = async {
        let mut socket = listener.accept().await.unwrap().0;
        assert_eq!(socket.read_u32().await.unwrap(), 8);
        assert_eq!(socket.read_u32().await.unwrap(), 80877103);
        socket.write_all(b"N").await.unwrap();
        assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
    };
    let (result, ()) = tokio::join!(sync_pg_cdc(&source, &env, &mut db, "raw"), peer);
    assert_eq!(result.unwrap_err(), SqlSourceError::Source);
}
