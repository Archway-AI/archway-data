use archway_data_ledger::{
    ConnectorLease, LeaseError, LeaseStore, PostgresControlPlaneSpec, PostgresLeaseSql,
    PostgresLeaseStore, SqliteLeaseStore, SyncLedger,
};
use chrono::Utc;
use rusqlite::Connection;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const TTL: Duration = Duration::from_secs(30);

async fn ownership_contract(store: &dyn LeaseStore, peer: &dyn LeaseStore) {
    let merchant = format!("owner-{}", Utc::now().timestamp_micros());
    let other = format!("other-{merchant}");
    let (claim1, claim2) = tokio::join!(
        store.acquire_lease(&merchant, "orders", "a", TTL),
        peer.acquire_lease(&merchant, "orders", "b", TTL)
    );
    let (first, loser) = match (claim1.unwrap(), claim2.unwrap()) {
        (Some(lease), None) => (lease, "b"),
        (None, Some(lease)) => (lease, "a"),
        _ => panic!("expected one lease holder"),
    };
    assert_eq!(first.fencing_token, 1);
    // A separate request by the same owner still contends, even for a fresh lease.
    assert!(
        store
            .acquire_lease(&merchant, "orders", &first.owner_id, TTL)
            .await
            .unwrap()
            .is_none()
    );
    let renewed = store.renew_lease(&first, 2 * TTL).await.unwrap().unwrap();
    assert_eq!(renewed.fencing_token, first.fencing_token);
    assert_eq!(renewed.acquired_at_utc, first.acquired_at_utc);
    assert!(renewed.expires_at_utc > first.expires_at_utc);
    let mut wrong_owner = first.clone();
    wrong_owner.owner_id = loser.to_owned();
    assert!(!store.release_lease(&wrong_owner).await.unwrap());
    assert!(
        store
            .renew_lease(&wrong_owner, TTL)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .acquire_lease(&other, "orders", loser, TTL)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .acquire_lease(&merchant, "invoices", loser, TTL)
            .await
            .unwrap()
            .is_some()
    );

    assert!(store.release_lease(&renewed).await.unwrap());
    assert!(!store.release_lease(&first).await.unwrap());
    let second = store
        .acquire_lease(&merchant, "orders", &first.owner_id, TTL)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.fencing_token, 2);
    assert!(!store.release_lease(&first).await.unwrap());
    assert!(store.renew_lease(&first, TTL).await.unwrap().is_none());
    let second = store
        .renew_lease(&second, Duration::from_millis(1))
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(store.renew_lease(&second, TTL).await.unwrap().is_none());
    let third = store
        .acquire_lease(&merchant, "orders", loser, TTL)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(third.fencing_token, 3);
    assert!(!store.release_lease(&second).await.unwrap());
    assert!(store.renew_lease(&first, TTL).await.unwrap().is_none());
}

#[tokio::test]
async fn sqlite_preserves_v2_until_first_write_and_fences_stale_holders() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let ledger = SyncLedger::open(&root).unwrap();
    let store = SqliteLeaseStore::new(&ledger);
    let table_exists = || {
        let con = Connection::open(ledger.db_path()).unwrap();
        assert_eq!(
            con.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            2
        );
        con.table_exists(None, "connector_leases").unwrap()
    };
    assert!(!table_exists());
    let readonly = SqliteLeaseStore::new(&SyncLedger::open_read_only(&root).unwrap());
    assert!(
        readonly
            .acquire_lease("m", "orders", "a", TTL)
            .await
            .is_err()
    );
    assert!(
        store
            .acquire_lease("m", "orders", "a", Duration::ZERO)
            .await
            .is_err()
    );
    assert!(!table_exists());
    ownership_contract(&store, &SqliteLeaseStore::new(&ledger)).await;
    assert!(table_exists());
}

#[tokio::test]
async fn sqlite_lease_schema_omits_strict_for_older_readers() {
    let tmp = tempfile::tempdir().unwrap();
    let ledger = SyncLedger::open(tmp.path()).unwrap();
    let store = SqliteLeaseStore::new(&ledger);
    store
        .acquire_lease("store", "orders", "worker", TTL)
        .await
        .unwrap()
        .unwrap();
    let con = Connection::open(ledger.db_path()).unwrap();
    let ddl: String = con
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'connector_leases'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!ddl.to_ascii_uppercase().contains("STRICT"));
}

#[test]
fn requires_explicit_loopback_for_plaintext() {
    for dsn in [
        "postgres://db.example.invalid/test?sslmode=disable",
        "postgres://localhost,db.example.invalid/test?sslmode=disable",
        "postgres://localhost/test?sslmode=disable&hostaddr=192.0.2.1",
        "postgres:///test?sslmode=disable",
        "postgres://%2Ftmp/test",
    ] {
        assert!(PostgresControlPlaneSpec::from_dsn(dsn).is_err());
    }
    for dsn in [
        "postgresql://localhost/test?sslmode=disable",
        "postgresql://[::1]/test?sslmode=disable",
        "postgresql://db.example.invalid/test?sslmode=verify-full",
    ] {
        assert!(PostgresControlPlaneSpec::from_dsn(dsn).is_ok());
    }
}

#[test]
fn postgres_rejects_oversized_sslrootcert() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().canonicalize().unwrap().join("ca.pem");
    let dsn = format!("postgres://127.0.0.1/db?sslrootcert={}", path.display());
    let mut pem = include_bytes!("fixtures/ca.pem").to_vec();
    pem.resize(4 * 1024 * 1024, b'\n');
    std::fs::write(&path, &pem).unwrap();
    PostgresControlPlaneSpec::from_dsn(&dsn).unwrap();
    pem.push(b'\n');
    std::fs::write(&path, pem).unwrap();
    assert!(matches!(
        PostgresControlPlaneSpec::from_dsn(&dsn),
        Err(LeaseError::InvalidDsn)
    ));
}

#[test]
fn postgres_reads_only_valid_names_from_supplied_env() {
    let dsn = "postgresql://localhost/test";
    let env = BTreeMap::from([
        ("LEASE_DSN".into(), dsn.into()),
        ("bad name".into(), dsn.into()),
    ]);
    assert!(PostgresControlPlaneSpec::from_env("LEASE_DSN", &env).is_ok());
    assert!(matches!(
        PostgresControlPlaneSpec::from_env("bad name", &env),
        Err(LeaseError::MissingDsn)
    ));
}

#[tokio::test]
async fn server_refusing_tls_receives_no_postgres_startup_or_credentials() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        assert_eq!(stream.read_u32().await.unwrap(), 8);
        assert_eq!(stream.read_u32().await.unwrap(), 80877103); // SSLRequest
        stream.write_all(b"N").await.unwrap();
        let mut data = [0; 1];
        assert_eq!(stream.read(&mut data).await.unwrap(), 0);
    });
    let spec =
        PostgresControlPlaneSpec::from_dsn(&format!("postgresql://test@127.0.0.1:{port}/test"))
            .unwrap();
    assert!(matches!(
        PostgresLeaseStore::connect(&spec).await,
        Err(LeaseError::Postgres)
    ));
    server.await.unwrap();
}

// Run against a disposable local PostgreSQL instance. The test uses
// multiple independent sessions to exercise the actual prepared statements and row locks.
#[tokio::test]
#[ignore = "requires ARCHWAY_LEASE_TEST_PORT on a disposable local PostgreSQL instance"]
async fn postgres_ownership_and_skip_locked_over_real_protocol() {
    let port: u16 = std::env::var("ARCHWAY_LEASE_TEST_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let schema = format!("lease_test_{}", Utc::now().timestamp_micros());
    let dsn = format!(
        "postgresql://lease_test@127.0.0.1:{port}/postgres?sslmode=disable&options=-csearch_path%3D{schema}"
    );
    let (mut client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    // Start both stores against a v0.2.0 table with a released lease.
    client
        .batch_execute(&format!(
            "CREATE SCHEMA {schema};
             CREATE TABLE archway_connector_leases (
                merchant_id text NOT NULL, connector_name text NOT NULL,
                owner_id text, acquired_at_utc timestamptz,
                expires_at_utc timestamptz NOT NULL DEFAULT '-infinity',
                fencing_token bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
                next_due_utc timestamptz, PRIMARY KEY (merchant_id, connector_name)
             );
             INSERT INTO archway_connector_leases (merchant_id, connector_name, fencing_token)
             VALUES ('store', 'orders', 6)"
        ))
        .await
        .unwrap();
    let spec = PostgresControlPlaneSpec::from_dsn(&dsn).unwrap();
    let (a, b) = tokio::join!(
        PostgresLeaseStore::connect(&spec),
        PostgresLeaseStore::connect(&spec)
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    let nonce_sql = "SELECT acquire_nonce FROM archway_connector_leases
                     WHERE merchant_id = 'store' AND connector_name = 'orders'";
    let mut nonce: Option<String> = client.query_one(nonce_sql, &[]).await.unwrap().get(0);
    assert!(nonce.is_none());
    for (store, token) in [(&a, 7), (&b, 8)] {
        let lease = store
            .acquire_lease("store", "orders", "worker-1", TTL)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.fencing_token, token);
        let current: String = client.query_one(nonce_sql, &[]).await.unwrap().get(0);
        assert_eq!(current.len(), 32);
        assert!(current.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(nonce.as_ref() != Some(&current));
        nonce = Some(current);
        assert!(store.release_lease(&lease).await.unwrap());
    }
    a.schedule("store", "orders", Utc::now()).await.unwrap();
    let claimed = a
        .claim_next_due("store", "worker-1", TTL)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.fencing_token, 9);
    let claimed_nonce: Option<String> = client.query_one(nonce_sql, &[]).await.unwrap().get(0);
    assert!(claimed_nonce.is_none());
    ownership_contract(&a, &b).await;
    let now = Utc::now();
    let queue = format!("queue-{}", now.timestamp_micros());
    a.schedule(&queue, "first", now).await.unwrap();
    a.schedule(&queue, "second", now).await.unwrap();
    a.schedule(&queue, "later", now + Duration::from_secs(60))
        .await
        .unwrap();
    let txn = client.transaction().await.unwrap();
    txn.query_one("SELECT 1 FROM archway_connector_leases WHERE merchant_id = $1 AND connector_name = 'first' FOR UPDATE", &[&queue]).await.unwrap();
    let next = tokio::time::timeout(Duration::from_secs(5), b.claim_next_due(&queue, "b", TTL))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(next.connector_name, "second");
    assert_eq!(next.fencing_token, 1);
    assert!(a.claim_next_due(&queue, "a", TTL).await.unwrap().is_none());
    txn.rollback().await.unwrap();
    assert_eq!(
        a.claim_next_due(&queue, "a", TTL)
            .await
            .unwrap()
            .unwrap()
            .connector_name,
        "first"
    );
    a.schedule(&queue, "second", now + Duration::from_secs(60))
        .await
        .unwrap();
    assert!(b.release_lease(&next).await.unwrap());
    assert!(a.claim_next_due(&queue, "a", TTL).await.unwrap().is_none());
    client
        .batch_execute(&format!(
            "DROP TABLE {schema}.archway_connector_leases; DROP SCHEMA {schema}"
        ))
        .await
        .unwrap();
}

async fn pg_message(stream: &mut TcpStream) -> Vec<u8> {
    let len = stream.read_u32().await.unwrap();
    let mut data = vec![0; (len - 4) as usize];
    stream.read_exact(&mut data).await.unwrap();
    data
}

async fn pg_session(listener: &TcpListener, schema: bool) -> TcpStream {
    let (mut stream, _) = listener.accept().await.unwrap();
    let startup = pg_message(&mut stream).await;
    assert_eq!(&startup[..4], &196608_u32.to_be_bytes());
    // AuthenticationOk and ReadyForQuery.
    stream
        .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
        .await
        .unwrap();
    if schema {
        assert_eq!(stream.read_u8().await.unwrap(), b'Q');
        let sql = pg_message(&mut stream).await;
        assert_eq!(
            sql.strip_suffix(&[0]),
            Some(archway_data_ledger::PostgresLeaseSql::SCHEMA.as_bytes())
        );
    }
    stream
}

async fn pg_parse(stream: &mut TcpStream) -> String {
    let mut kind = stream.read_u8().await.unwrap();
    if kind == b'C' {
        pg_message(stream).await;
        assert_eq!(stream.read_u8().await.unwrap(), b'S');
        pg_message(stream).await;
        stream.write_all(b"3\0\0\0\x04Z\0\0\0\x05I").await.unwrap();
        kind = stream.read_u8().await.unwrap();
    }
    assert_eq!(kind, b'P');
    let parse = pg_message(stream).await;
    for kind in b"DS" {
        assert_eq!(stream.read_u8().await.unwrap(), *kind);
        pg_message(stream).await;
    }
    std::str::from_utf8(parse.split(|b| *b == 0).nth(1).unwrap())
        .unwrap()
        .to_owned()
}

async fn pg_parameters(stream: &mut TcpStream, types: &[u32]) {
    // ParseComplete and ParameterDescription.
    let mut message = b"1\0\0\0\x04t".to_vec();
    message.extend((6 + types.len() as u32 * 4).to_be_bytes());
    message.extend((types.len() as u16).to_be_bytes());
    for oid in types {
        message.extend(oid.to_be_bytes());
    }
    stream.write_all(&message).await.unwrap();
}

async fn pg_bind(stream: &mut TcpStream) -> Vec<Vec<u8>> {
    assert_eq!(stream.read_u8().await.unwrap(), b'B');
    let bind = pg_message(stream).await;
    // Skip portal and statement names, then the parameter format codes.
    let mut values = bind.splitn(3, |b| *b == 0).nth(2).unwrap();
    let formats = values.read_u16().await.unwrap();
    values = &values[2 * usize::from(formats)..];
    let mut params = Vec::new();
    for _ in 0..values.read_u16().await.unwrap() {
        let len = values.read_u32().await.unwrap() as usize;
        params.push(values[..len].to_vec());
        values = &values[len..];
    }
    for kind in b"ES" {
        assert_eq!(stream.read_u8().await.unwrap(), *kind);
        pg_message(stream).await;
    }
    params
}

const ACQUIRE_TYPES: &[u32] = &[25, 25, 25, 20, 25];

async fn pg_execute(stream: &mut TcpStream, sql: &str) -> Vec<Vec<u8>> {
    let types: &[u32] = match sql {
        PostgresLeaseSql::ACQUIRE => ACQUIRE_TYPES,
        PostgresLeaseSql::RELEASE => &[25, 25, 25, 20],
        _ => unreachable!(),
    };
    pg_parameters(stream, types).await;
    stream.write_all(b"n\0\0\0\x04Z\0\0\0\x05I").await.unwrap();
    pg_bind(stream).await
}

// Drop the reply after Execute, then report zero affected rows on the new session.
async fn pg_retry(listener: &TcpListener, sql: &str) -> (TcpStream, Vec<Vec<u8>>) {
    let mut first = pg_session(listener, true).await;
    first.write_all(b"Z\0\0\0\x05I").await.unwrap();
    assert_eq!(pg_parse(&mut first).await, sql);
    let params = pg_execute(&mut first, sql).await;
    drop(first);

    let mut retry = pg_session(listener, false).await;
    assert_eq!(pg_parse(&mut retry).await, sql);
    assert!(pg_execute(&mut retry, sql).await == params);
    let reply: &[u8] = match sql {
        PostgresLeaseSql::ACQUIRE => b"2\0\0\0\x04C\0\0\0\x0fINSERT 0 0\0Z\0\0\0\x05I",
        PostgresLeaseSql::RELEASE => b"2\0\0\0\x04C\0\0\0\x0dUPDATE 0\0Z\0\0\0\x05I",
        _ => unreachable!(),
    };
    retry.write_all(reply).await.unwrap();
    (retry, params)
}

async fn pg_acquired(
    stream: &mut TcpStream,
    request: &[Vec<u8>],
    stored_nonce: &str,
    owner: &str,
    age: i64,
) {
    let check = pg_parse(stream)
        .await
        .replace("now()", ":age")
        .replace("::bigint", "");

    let fields: [(&str, u32, &[u8]); 6] = [
        ("fencing_token", 20, &7_i64.to_be_bytes()),
        ("merchant_id", 25, b"store"),
        ("connector_name", 25, b"orders"),
        ("owner_id", 25, b"worker-1"),
        ("acquired_at_utc", 1184, &0_i64.to_be_bytes()),
        ("expires_at_utc", 1184, &30_000_000_i64.to_be_bytes()),
    ];
    let mut description = 6_u16.to_be_bytes().to_vec();
    let mut row = description.clone();
    for (name, oid, value) in fields {
        description.extend(name.as_bytes());
        description.extend([0; 7]); // Name terminator, table OID and column number.
        description.extend(oid.to_be_bytes());
        description.extend([0; 8]); // Type size, modifier and format.
        row.extend((value.len() as u32).to_be_bytes());
        row.extend(value);
    }
    pg_parameters(stream, ACQUIRE_TYPES).await;
    stream.write_u8(b'T').await.unwrap();
    stream
        .write_u32(4 + description.len() as u32)
        .await
        .unwrap();
    stream.write_all(&description).await.unwrap();
    stream.write_all(b"Z\0\0\0\x05I").await.unwrap();
    let params = pg_bind(stream).await;
    assert!(params == request);
    // Evaluate the recovery predicate in SQLite using the wire parameters and time in seconds.
    let sql = format!(
        "WITH archway_connector_leases
        (merchant_id, connector_name, owner_id, fencing_token, acquired_at_utc, expires_at_utc, acquire_nonce)
        AS (VALUES ('store', 'orders', :owner, 7, 0, 30, :nonce)) {check}"
    );
    let found = Connection::open_in_memory()
        .unwrap()
        .prepare(&sql)
        .unwrap()
        .exists(rusqlite::named_params! {
            ":owner": owner, ":age": age, ":nonce": stored_nonce,
            "$1": std::str::from_utf8(&params[0]).unwrap(),
            "$2": std::str::from_utf8(&params[1]).unwrap(),
            "$3": std::str::from_utf8(&params[2]).unwrap(),
            "$4": i64::from_be_bytes(params[3].as_slice().try_into().unwrap()),
            "$5": std::str::from_utf8(&params[4]).unwrap(),
        })
        .unwrap();
    stream.write_all(b"2\0\0\0\x04").await.unwrap();
    if found {
        stream.write_u8(b'D').await.unwrap();
        stream.write_u32(4 + row.len() as u32).await.unwrap();
        stream.write_all(&row).await.unwrap();
    }
    stream
        .write_all(b"C\0\0\0\x0dSELECT 1\0Z\0\0\0\x05I")
        .await
        .unwrap();
}

async fn mock_acquire(port: u16) -> Option<ConnectorLease> {
    let spec = PostgresControlPlaneSpec::from_dsn(&format!(
        "postgres://127.0.0.1:{port}/test?sslmode=disable"
    ))
    .unwrap();
    let store = PostgresLeaseStore::connect(&spec).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        store.acquire_lease("store", "orders", "worker-1", TTL),
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn dropped_acquire_reply_recovers_only_the_original_request_for_a_shared_owner() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut first, request) = pg_retry(&listener, PostgresLeaseSql::ACQUIRE).await;
        let nonce = std::str::from_utf8(&request[4]).unwrap();
        assert_eq!(nonce.len(), 32);
        assert!(nonce.bytes().all(|b| b.is_ascii_hexdigit()));
        pg_acquired(&mut first, &request, nonce, "worker-1", 1).await;

        // A peer's rejected insert also lost its reply. The first request still owns the row.
        let (mut peer, other) = pg_retry(&listener, PostgresLeaseSql::ACQUIRE).await;
        assert!(request[4] != other[4]);
        pg_acquired(&mut peer, &other, nonce, "worker-1", 2).await;
    });
    let acquired_at_utc = chrono::DateTime::from_timestamp(946_684_800, 0).unwrap(); // PostgreSQL epoch
    let lease = ConnectorLease {
        merchant_id: "store".into(),
        connector_name: "orders".into(),
        owner_id: "worker-1".into(),
        acquired_at_utc,
        expires_at_utc: acquired_at_utc + TTL,
        fencing_token: 7,
    };
    assert_eq!(mock_acquire(port).await, Some(lease));
    assert_eq!(mock_acquire(port).await, None);
    server.await.unwrap();
}

#[tokio::test]
async fn dropped_acquire_reply_with_matching_nonce_checks_owner_and_expiry_without_age_limit() {
    for (owner, age, expected) in [
        ("worker-1", 16, Some(7)),
        ("other", 1, None),
        ("worker-1", 30, None),
    ] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut retry, request) = pg_retry(&listener, PostgresLeaseSql::ACQUIRE).await;
            let nonce = std::str::from_utf8(&request[4]).unwrap();
            pg_acquired(&mut retry, &request, nonce, owner, age).await;
        });
        let result = mock_acquire(port).await;
        assert_eq!(result.map(|lease| lease.fencing_token), expected);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn dropped_release_reply_only_succeeds_for_the_same_explicitly_released_lease() {
    for (owner, token, expiry, expected) in [
        ("a", 7, "-infinity", true),
        ("a", 8, "-infinity", false),
        ("b", 7, "-infinity", false),
        ("a", 7, "2026-01-01", false),
        ("a", 7, "2026-01-03", false),
    ] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut retry, _) = pg_retry(&listener, PostgresLeaseSql::RELEASE).await;
            // Evaluate the verification query against the simulated row at a fixed server time.
            let check = pg_parse(&mut retry)
                .await
                .replace("now()", "'2026-01-02'")
                .replace("::timestamptz", "");
            pg_execute(&mut retry, PostgresLeaseSql::RELEASE).await;
            let sql = format!(
                "WITH archway_connector_leases
                (merchant_id, connector_name, owner_id, fencing_token, expires_at_utc)
                AS (VALUES ('store', 'orders', ?, ?, ?)) {check}"
            );
            let found = Connection::open_in_memory()
                .unwrap()
                .prepare(&sql)
                .unwrap()
                .exists(rusqlite::params![
                    owner, token, expiry, "store", "orders", "a", 7
                ])
                .unwrap();
            retry.write_all(b"2\0\0\0\x04").await.unwrap();
            if found {
                retry.write_all(b"D\0\0\0\x06\0\0").await.unwrap();
            }
            retry
                .write_all(b"C\0\0\0\x0dSELECT 1\0Z\0\0\0\x05I")
                .await
                .unwrap();
        });
        let spec = PostgresControlPlaneSpec::from_dsn(&format!(
            "postgres://127.0.0.1:{port}/test?sslmode=disable"
        ))
        .unwrap();
        let store = PostgresLeaseStore::connect(&spec).await.unwrap();
        let lease = ConnectorLease {
            merchant_id: "store".into(),
            connector_name: "orders".into(),
            owner_id: "a".into(),
            fencing_token: 7,
            acquired_at_utc: Utc::now(),
            expires_at_utc: Utc::now() + TTL,
        };
        let result = tokio::time::timeout(Duration::from_secs(5), store.release_lease(&lease))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, expected);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn plaintext_opt_in_sends_schema_and_scrubs_server_errors() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let mut stream = pg_session(&listener, true).await;
        let message = b"SERROR\0C42501\0Mprivate server diagnostics\0\0";
        stream.write_u8(b'E').await.unwrap();
        stream.write_u32(4 + message.len() as u32).await.unwrap();
        stream.write_all(message).await.unwrap();
        stream.write_all(b"Z\0\0\0\x05I").await.unwrap();
    });
    let spec = PostgresControlPlaneSpec::from_dsn(&format!(
        "postgres://test@localhost:{port}/test?sslmode=disable"
    ))
    .unwrap();
    let err = match PostgresLeaseStore::connect(&spec).await {
        Ok(_) => panic!("schema error should fail the connection"),
        Err(err) => err,
    };
    assert_eq!(err.to_string(), "PostgreSQL lease operation failed");
    assert!(!format!("{spec:?}").contains("localhost"));
    server.await.unwrap();
}

#[tokio::test]
async fn manifest_selects_local_or_requires_configured_postgres() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let path = root.join("manifest.json");
    std::fs::write(root.join("source.json"), b"{}").unwrap();
    let doc = serde_json::json!({
        "schema": "archway.sync-manifest/2", "merchant_id": "store",
        "work_root": root.join("work"), "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "ledger_dsn_env": "LEASE_DSN",
        "connectors": [{
            "name": "orders", "kind": "sql_source", "spec_path": "source.json",
            "dataset_name": "src_orders", "database_filename": "orders_raw.duckdb",
            "schedule": {"interval_seconds": 3600}
        }]
    });
    std::fs::write(&path, doc.to_string()).unwrap();
    let mut manifest = archway_data_manifest::load_manifest(&path).unwrap();
    let mut env = BTreeMap::new();
    assert!(matches!(
        archway_data_ledger::open_lease_store(&manifest, &env).await,
        Err(LeaseError::MissingDsn)
    ));
    env.insert("LEASE_DSN".into(), "invalid".into());
    assert!(matches!(
        archway_data_ledger::open_lease_store(&manifest, &env).await,
        Err(LeaseError::InvalidDsn)
    ));
    assert!(!manifest.state_root.exists());
    manifest.ledger_dsn_env = None;
    let store = archway_data_ledger::open_lease_store(&manifest, &env)
        .await
        .unwrap();
    assert!(
        store
            .acquire_lease("store", "orders", "a", TTL)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        manifest
            .state_root
            .join(archway_data_ledger::LEDGER_FILENAME)
            .is_file()
    );
}
