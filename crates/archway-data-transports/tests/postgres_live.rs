//! A loopback PostgreSQL v3 peer exercises the driver. The ignored compatibility
//! test uses a real local server to check view dependencies across table swaps.
use archway_data_destinations::{
    CompatViewsPlan, DestinationBackend, DestinationError, DestinationPublishRequest,
    PostgresDestination, PostgresTransport, RowBatch, TransportErrorCode as Code, TransportFailure,
};
use archway_data_manifest::DestinationSpec;
use archway_data_transports::{LivePostgresTransport, PostgresLiveConfig};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};

const PASSWORD: &str = "synthetic_dsn_password";
const ROW: &str = "some_customer_value";

fn body(stream: &mut TcpStream) -> Vec<u8> {
    let mut len = [0; 4];
    stream.read_exact(&mut len).unwrap();
    let mut body = vec![0; u32::from_be_bytes(len) as usize - 4];
    stream.read_exact(&mut body).unwrap();
    body
}

fn send(stream: &mut TcpStream, kind: u8, payload: &[u8]) {
    let mut frame = vec![kind];
    frame.extend_from_slice(&(payload.len() as u32 + 4).to_be_bytes());
    frame.extend_from_slice(payload);
    stream.write_all(&frame).unwrap();
}

/// Reply helper for post-command teardown frames (`Close`/`Sync`) where the client may
/// legitimately drop the TCP socket right after reading `CommandComplete` (Linux `EPIPE`).
fn try_send(stream: &mut TcpStream, kind: u8, payload: &[u8]) -> bool {
    let mut frame = vec![kind];
    frame.extend_from_slice(&(payload.len() as u32 + 4).to_be_bytes());
    frame.extend_from_slice(payload);
    match stream.write_all(&frame) {
        Ok(()) => true,
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
            ) =>
        {
            false
        }
        Err(e) => panic!("mock peer write failed: {e}"),
    }
}

fn result(stream: &mut TcpStream, width: u16, rows: &[Vec<&str>]) {
    let mut fields = width.to_be_bytes().to_vec();
    for _ in 0..width {
        fields.extend_from_slice(b"value\0");
        fields.extend_from_slice(&[0; 6]); // no table OID, no column ordinal
        fields.extend_from_slice(&25u32.to_be_bytes()); // text
        fields.extend_from_slice(&[255, 255, 255, 255, 255, 255, 0, 0]);
    }
    send(stream, b'T', &fields);
    for row in rows {
        let mut buf = width.to_be_bytes().to_vec();
        for col in row {
            buf.extend_from_slice(&(col.len() as u32).to_be_bytes());
            buf.extend_from_slice(col.as_bytes());
        }
        send(stream, b'D', &buf);
    }
}

fn error(stream: &mut TcpStream, code: &str) {
    let payload = format!("SERROR\0C{code}\0Mraw sql diagnostic {PASSWORD} {ROW}\0\0");
    send(stream, b'E', payload.as_bytes());
}

#[derive(Default)]
struct Peer {
    pending: Option<String>,
    committed: Option<String>,
    copies: Vec<Vec<u8>>,
    commits: usize,
    rollbacks: usize,
    frames: usize,
}

impl Peer {
    fn query(&mut self, stream: &mut TcpStream, sql: &str) {
        if let Some(code) = sql.strip_prefix("SELECT count(*) FROM \"errors\".\"") {
            error(stream, code.trim_end_matches('"'));
            return;
        }
        if sql.starts_with("SELECT a.attname") {
            let cols = [
                "publish_id",
                "connector",
                "table_count",
                "committed_at",
                "request_fingerprint",
                "outcome",
            ];
            result(stream, 2, &cols.map(|name| vec![name, "text"]));
        } else if sql.starts_with("SELECT request_fingerprint") {
            let mut rows = Vec::new();
            if let Some(entry) = &self.committed {
                let parts = entry.split('\'').collect::<Vec<_>>();
                if sql.ends_with(&format!("E'{}'", parts[1])) {
                    rows.push(vec![parts[5], parts[7]]);
                }
            }
            result(stream, 2, &rows);
        } else if sql.starts_with("SELECT c.relname") {
            result(stream, 1, &[vec!["_archway_publish_journal"]]);
        } else if sql.starts_with("SELECT count(*)") {
            result(stream, 1, &[vec!["1"]]);
        } else if sql.starts_with("INSERT INTO") {
            assert!(sql.contains("_archway_publish_journal"));
            self.pending = Some(sql.to_owned());
        } else if sql == "COMMIT" {
            self.commits += 1;
            self.committed = self.pending.take();
        } else if sql == "ROLLBACK" {
            self.rollbacks += 1;
            self.pending = None;
        } else {
            assert!(sql == "BEGIN" || sql.starts_with("CREATE ") || sql.starts_with("ALTER "));
        }
        send(stream, b'C', b"OK\0");
    }

    fn serve(mut self, mut stream: TcpStream) -> Self {
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        stream.set_nodelay(true).unwrap();
        let startup = body(&mut stream);
        assert_eq!(&startup[..4], &196608u32.to_be_bytes());
        assert!(String::from_utf8_lossy(&startup).contains("statement_timeout=120000"));
        send(&mut stream, b'R', &[0; 4]);
        send(&mut stream, b'Z', b"I");
        let mut copying = false;
        let mut tag = [0];
        while stream.read_exact(&mut tag).is_ok() {
            let payload = body(&mut stream);
            match tag[0] {
                b'Q' => {
                    self.query(
                        &mut stream,
                        std::str::from_utf8(&payload[..payload.len() - 1]).unwrap(),
                    );
                    send(&mut stream, b'Z', b"I");
                }
                b'P' => {
                    assert!(String::from_utf8_lossy(&payload).contains("FROM STDIN (FORMAT CSV)"));
                    send(&mut stream, b'1', &[]);
                }
                b'D' => {
                    send(&mut stream, b't', &[0, 0]);
                    send(&mut stream, b'n', &[]);
                }
                b'B' => send(&mut stream, b'2', &[]),
                b'E' => {
                    copying = true;
                    self.copies.push(Vec::new());
                    send(&mut stream, b'G', &[0, 0, 1, 0, 0]);
                }
                b'S' if copying => (),
                b'S' => {
                    if !try_send(&mut stream, b'Z', b"I") {
                        break;
                    }
                }
                b'd' => {
                    self.frames += 1;
                    assert!(payload.len() < 70_000);
                    self.copies.last_mut().unwrap().extend(payload);
                }
                b'c' => {
                    copying = false;
                    if self.copies.len() == 2 {
                        error(&mut stream, "23505");
                    } else {
                        let rows = self
                            .copies
                            .last()
                            .unwrap()
                            .iter()
                            .filter(|&&b| b == b'\n')
                            .count();
                        send(&mut stream, b'C', format!("COPY {rows}\0").as_bytes());
                    }
                }
                b'C' => {
                    if !try_send(&mut stream, b'3', &[]) {
                        break;
                    }
                }
                b'X' => break,
                tag => panic!("unknown frontend tag {tag}"),
            }
        }
        self
    }
}

fn start() -> (String, thread::JoinHandle<Peer>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dsn = format!(
        "postgresql://loader:{PASSWORD}@{}/db?sslmode=disable",
        listener.local_addr().unwrap()
    );
    (
        dsn,
        thread::spawn(move || Peer::default().serve(listener.accept().unwrap().0)),
    )
}

#[test]
fn rejects_nonlocal_plaintext_before_dial() {
    for target in [
        "db.invalid/db?",
        "localhost,db.invalid/db?",
        "localhost/db?hostaddr=192.0.2.10&",
    ] {
        let dsn = format!("postgres://loader:{PASSWORD}@{target}sslmode=disable");
        let err = LivePostgresTransport::connect(&dsn, Default::default())
            .err()
            .unwrap();
        assert_eq!(err.code, Code::PermissionDenied);
        assert!(!format!("{err} {err:?}").contains(PASSWORD));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn sqlstate_mapping_inside_tokio() {
    let (dsn, server) = start();
    let mut transport =
        LivePostgresTransport::connect(&dsn, PostgresLiveConfig::default()).unwrap();
    for (state, expected) in [
        ("28000", Code::AuthFailed),
        ("28P01", Code::AuthFailed),
        ("23505", Code::ConstraintViolation),
        ("23503", Code::ConstraintViolation),
        ("23514", Code::ConstraintViolation),
        ("42P01", Code::TableNotFound),
        ("42501", Code::PermissionDenied),
        ("57014", Code::Timeout),
        ("08006", Code::ConnectionFailed),
        ("XX000", Code::TransportFailed),
    ] {
        let err = transport.table_row_count("errors", state).unwrap_err();
        assert_eq!(err.code, expected);
        for secret in [PASSWORD, ROW, "raw sql diagnostic", "SELECT"] {
            assert!(!format!("{err} {err:?}").contains(secret));
        }
    }
    drop(transport);
    server.join().unwrap();
}

#[test]
fn bulk_copy_uses_bounded_frames_and_preserves_csv_values() {
    let (dsn, server) = start();
    let mut transport = LivePostgresTransport::connect(&dsn, Default::default()).unwrap();
    let row = vec![Some("a,\"b".into()), None, Some(String::new())];
    let n = 50_000;
    let rows = RowBatch(vec![row; n]);
    let columns = ["a", "b", "c"].map(String::from);
    let started = std::time::Instant::now();
    assert_eq!(
        transport.copy_csv_batch("s", "t", &columns, &rows).unwrap(),
        n as u64
    );
    eprintln!("COPY {n} rows in {:?}", started.elapsed());
    drop(transport);
    let peer = server.join().unwrap();
    assert_eq!(peer.copies, [b"\"a,\"\"b\",,\"\"\n".repeat(n)]);
    assert!((2..20).contains(&peer.frames));
}

#[test]
fn publish_replay_and_rollback() {
    let (dsn, server) = start();
    let transport = LivePostgresTransport::connect(&dsn, Default::default()).unwrap();
    let spec = DestinationSpec::Postgres {
        dsn_env: "PG_DSN".into(),
        schema_prefix: "warehouse".into(),
    };
    let mut dest = PostgresDestination::from_spec(
        &spec,
        &BTreeMap::from([("PG_DSN".into(), dsn)]),
        Some(Box::new(transport)),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("source.duckdb");
    duckdb::Connection::open(&path)
        .unwrap()
        .execute_batch(&format!("CREATE TABLE orders AS SELECT '{ROW}' AS item"))
        .unwrap();
    let req = DestinationPublishRequest::new("shop", path).with_publish_id("first");
    let first = dest.publish(&req).unwrap();
    assert_eq!(first.rows_exported, 1);
    assert!(!first.replayed);
    let replay = dest.publish(&req).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.checksums, first.checksums);
    assert_eq!(replay.bytes_written, first.bytes_written);
    let err = dest.publish(&req.with_publish_id("second")).unwrap_err();
    for secret in [ROW, PASSWORD, "raw sql diagnostic"] {
        assert!(!format!("{err} {err:?}").contains(secret));
    }
    drop(dest);
    let peer = server.join().unwrap();
    assert_eq!(peer.commits, 1);
    assert_eq!(peer.rollbacks, 2);
    assert_eq!(peer.copies, vec![format!("\"{ROW}\"\n").into_bytes(); 2]);
}

#[tokio::test]
#[ignore = "requires ARCHWAY_COMPAT_TEST_PORT for an isolated local PostgreSQL server"]
async fn postgres_compat_views_survive_replacement() {
    let port: u16 = std::env::var("ARCHWAY_COMPAT_TEST_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let dsn = format!("postgresql://lease_test@127.0.0.1:{port}/postgres?sslmode=disable");
    let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    let transport = LivePostgresTransport::connect(&dsn, Default::default()).unwrap();
    let spec = DestinationSpec::Postgres {
        dsn_env: "PG_DSN".into(),
        schema_prefix: "raw".into(),
    };
    let mut dest = PostgresDestination::from_spec(
        &spec,
        &BTreeMap::from([("PG_DSN".into(), dsn)]),
        Some(Box::new(transport)),
    )
    .unwrap();
    let provider = format!("shop_{}", rand::random::<u64>());
    let source = dest.target_schema(&provider).unwrap();
    let schema = format!("{provider}_fivetran");
    let view = format!(r#""{schema}"."order""#);
    let plan = CompatViewsPlan {
        view_schema: schema.clone(),
        schema_statement: format!(r#"CREATE SCHEMA IF NOT EXISTS "{schema}""#),
        drop_statements: vec![format!("DROP VIEW IF EXISTS {view}")],
        create_statements: vec![format!(
            r#"CREATE VIEW {view} AS SELECT "_archway_extracted_at" AS "_fivetran_synced", "id" FROM "{source}"."orders""#
        )],
        view_count: 1,
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("source.duckdb");
    let prepare = |id: i64| {
        duckdb::Connection::open(&path).unwrap().execute_batch(&format!(
            "CREATE OR REPLACE TABLE orders AS SELECT {id}::BIGINT AS id, 'batch' AS _archway_extracted_at"
        )).unwrap();
        DestinationPublishRequest::new(&provider, &path)
    };
    let check_view = async |id: i64| {
        let row = client
            .query_one(&format!("SELECT id, _fivetran_synced FROM {view}"), &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, i64>(0), id);
        assert_eq!(row.get::<_, &str>(1), "batch");
    };
    let first = prepare(1);
    let tables = dest.publish(&first).unwrap();
    assert_eq!(tables.compat_views_applied, 0);
    assert_eq!(tables.tables_published, ["orders"]);
    let healed = dest
        .publish(&first.with_compat_views(Some(plan.clone())))
        .unwrap();
    assert!(healed.replayed);
    assert_eq!(healed.compat_views_applied, 1);
    assert_eq!(healed.tables_published, tables.tables_published);
    assert_eq!(healed.rows_exported, tables.rows_exported);
    assert_eq!(healed.bytes_written, tables.bytes_written);
    assert_eq!(healed.checksums, tables.checksums);
    check_view(1).await;

    let replace = prepare(2);
    let mut broken = plan.clone();
    broken.create_statements[0] = format!("CREATE VIEW {view} AS SELECT * FROM {source}.missing");
    let error = dest
        .publish(&replace.clone().with_compat_views(Some(broken)))
        .unwrap_err();
    assert_eq!(
        error,
        DestinationError::Transport(TransportFailure {
            operation: "apply_compat_views",
            code: Code::TableNotFound,
        })
    );
    let old = client
        .query_one(&format!("SELECT id FROM {source}.orders"), &[])
        .await
        .unwrap();
    assert_eq!(old.get::<_, i64>(0), 1);
    check_view(1).await;

    // A view published under an earlier name still reads the table being replaced.
    let renamed = format!(r#""{schema}"."order_renamed""#);
    client
        .batch_execute(&format!(
            r#"CREATE VIEW {renamed} AS SELECT "id" FROM "{source}"."orders""#
        ))
        .await
        .unwrap();
    let receipt = dest
        .publish(&replace.with_compat_views(Some(plan)))
        .unwrap();
    assert!(!receipt.replayed);
    assert_eq!(receipt.compat_views_applied, 1);
    check_view(2).await;
    let stale = client
        .query_one(
            "SELECT count(*) FROM pg_views WHERE schemaname = $1 AND viewname = 'order_renamed'",
            &[&schema],
        )
        .await
        .unwrap();
    assert_eq!(stale.get::<_, i64>(0), 0);
    client.batch_execute(&format!(
        "DROP VIEW {view}; DROP SCHEMA {schema}; DROP TABLE {source}.orders, {source}._archway_publish_journal; DROP SCHEMA {source}"
    )).await.unwrap();
}

#[tokio::test]
#[ignore = "requires ARCHWAY_COMPAT_TEST_PORT for an isolated local PostgreSQL server"]
async fn postgres_stale_compat_views_drop_deepest_first_and_only_in_their_schema() {
    let port: u16 = std::env::var("ARCHWAY_COMPAT_TEST_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let dsn = format!("postgresql://lease_test@127.0.0.1:{port}/postgres?sslmode=disable");
    let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    let transport = LivePostgresTransport::connect(&dsn, Default::default()).unwrap();
    let spec = DestinationSpec::Postgres {
        dsn_env: "PG_DSN".into(),
        schema_prefix: "raw".into(),
    };
    let mut dest = PostgresDestination::from_spec(
        &spec,
        &BTreeMap::from([("PG_DSN".into(), dsn)]),
        Some(Box::new(transport)),
    )
    .unwrap();
    let provider = format!("shop_{}", rand::random::<u64>());
    let source = dest.target_schema(&provider).unwrap();
    let schema = format!("{provider}_fivetran");
    let user = format!("{provider}_reports");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("source.duckdb");
    let publish = |id: i64| {
        duckdb::Connection::open(&path).unwrap().execute_batch(&format!(
            "CREATE OR REPLACE TABLE inventory_levels AS SELECT {id}::BIGINT AS id, 'batch' AS _archway_extracted_at"
        )).unwrap();
        DestinationPublishRequest::new(&provider, &path).with_publish_id(format!("run-{id}"))
    };
    let views = async |names: &[&str]| -> Vec<String> {
        let mut found = Vec::new();
        for name in names {
            let (view_schema, view) = name.split_once('.').unwrap();
            let count: i64 = client
                .query_one(
                    "SELECT count(*) FROM pg_views WHERE schemaname = $1 AND viewname = $2",
                    &[&view_schema, &view],
                )
                .await
                .unwrap()
                .get(0);
            if count == 1 {
                found.push((*name).to_owned());
            }
        }
        found
    };
    let stored = async || -> i64 {
        client
            .query_one(
                &format!(r#"SELECT id FROM "{source}"."inventory_levels""#),
                &[],
            )
            .await
            .unwrap()
            .get(0)
    };
    // `inventory_quantity` reads `inventory_level`, which reads the replaced table.
    let chain = format!(
        r#"CREATE SCHEMA IF NOT EXISTS "{schema}";
        CREATE VIEW "{schema}"."inventory_level" AS SELECT "id" FROM "{source}"."inventory_levels";
        CREATE VIEW "{schema}"."inventory_quantity" AS SELECT "id" FROM "{schema}"."inventory_level""#
    );
    let stale = [
        format!("{schema}.inventory_level"),
        format!("{schema}.inventory_quantity"),
    ];
    let stale: Vec<&str> = stale.iter().map(String::as_str).collect();
    let level = format!(r#""{schema}"."level""#);
    let plan = CompatViewsPlan {
        view_schema: schema.clone(),
        schema_statement: format!(r#"CREATE SCHEMA IF NOT EXISTS "{schema}""#),
        drop_statements: vec![format!("DROP VIEW IF EXISTS {level}")],
        create_statements: vec![format!(
            r#"CREATE VIEW {level} AS SELECT "id" FROM "{source}"."inventory_levels""#
        )],
        view_count: 1,
    };
    let empty = CompatViewsPlan {
        drop_statements: vec![],
        create_statements: vec![],
        view_count: 0,
        ..plan.clone()
    };

    dest.publish(&publish(1)).unwrap();
    client.batch_execute(&chain).await.unwrap();
    assert_eq!(views(&stale).await, stale);
    // (a) The renamed chain is dropped deepest first without CASCADE, then the plan's
    // view is created over the new table.
    let receipt = dest
        .publish(&publish(2).with_compat_views(Some(plan.clone())))
        .unwrap();
    assert_eq!(receipt.compat_views_applied, 1);
    assert!(views(&stale).await.is_empty());
    assert_eq!(stored().await, 2);
    let current: i64 = client
        .query_one(&format!("SELECT id FROM {level}"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(current, 2);

    // (b) A plan with no view left still sweeps the compatibility schema.
    client.batch_execute(&chain).await.unwrap();
    let receipt = dest
        .publish(&publish(3).with_compat_views(Some(empty.clone())))
        .unwrap();
    assert_eq!(receipt.compat_views_applied, 0);
    let level_name = format!("{schema}.level");
    assert!(views(&stale).await.is_empty());
    assert!(views(&[level_name.as_str()]).await.is_empty());
    assert_eq!(stored().await, 3);

    // (c) A user view outside the compatibility schema is never dropped, whether it reads
    // a compatibility view or the table itself, and the failed swap rolls back.
    client.batch_execute(&chain).await.unwrap();
    let mut guarded = stale.clone();
    let through_compat = format!("{user}.stock");
    let direct = format!("{user}.levels");
    client
        .batch_execute(&format!(
            r#"CREATE SCHEMA "{user}";
            CREATE VIEW "{user}"."stock" AS SELECT "id" FROM "{schema}"."inventory_level""#
        ))
        .await
        .unwrap();
    guarded.push(&through_compat);
    for (id, operation) in [(4, "drop_stale_compat_views"), (5, "swap")] {
        if id == 5 {
            client
                .batch_execute(&format!(
                    r#"DROP VIEW "{user}"."stock";
                    CREATE VIEW "{user}"."levels" AS SELECT "id" FROM "{source}"."inventory_levels""#
                ))
                .await
                .unwrap();
            guarded.pop();
            guarded.push(&direct);
        }
        for request in [
            publish(id).with_compat_views(Some(plan.clone())),
            publish(id).with_compat_views(Some(empty.clone())),
        ] {
            let error = dest.publish(&request).unwrap_err();
            assert!(
                matches!(&error, DestinationError::Transport(f) if f.operation == operation),
                "{error:?}"
            );
            assert_eq!(views(&guarded).await, guarded);
            assert_eq!(stored().await, 3);
        }
    }
    let leftovers: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_tables WHERE schemaname = $1 AND tablename <> 'inventory_levels' AND tablename <> '_archway_publish_journal'",
            &[&source],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(leftovers, 0);
    client
        .batch_execute(&format!(
            r#"DROP SCHEMA "{user}" CASCADE; DROP SCHEMA "{schema}" CASCADE; DROP SCHEMA "{source}" CASCADE"#
        ))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires ARCHWAY_COMPAT_TEST_PORT for an isolated local PostgreSQL server"]
async fn postgres_kept_compat_view_is_dropped_after_its_removed_dependent() {
    let port: u16 = std::env::var("ARCHWAY_COMPAT_TEST_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let dsn = format!("postgresql://lease_test@127.0.0.1:{port}/postgres?sslmode=disable");
    let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    let transport = LivePostgresTransport::connect(&dsn, Default::default()).unwrap();
    let spec = DestinationSpec::Postgres {
        dsn_env: "PG_DSN".into(),
        schema_prefix: "raw".into(),
    };
    let mut dest = PostgresDestination::from_spec(
        &spec,
        &BTreeMap::from([("PG_DSN".into(), dsn)]),
        Some(Box::new(transport)),
    )
    .unwrap();
    let provider = format!("shop_{}", rand::random::<u64>());
    let source = dest.target_schema(&provider).unwrap();
    let schema = format!("{provider}_fivetran");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("source.duckdb");
    let publish = |id: i64| {
        duckdb::Connection::open(&path).unwrap().execute_batch(&format!(
            "CREATE OR REPLACE TABLE inventory_levels AS SELECT {id}::BIGINT AS id, 'batch' AS _archway_extracted_at"
        )).unwrap();
        DestinationPublishRequest::new(&provider, &path).with_publish_id(format!("run-{id}"))
    };
    let view = |name: &str| format!(r#""{schema}"."{name}""#);
    // `v_parent` reads the replaced table; each child reads `v_parent`.
    let plan = |children: &[&str]| {
        let mut drops = vec![format!("DROP VIEW IF EXISTS {}", view("v_parent"))];
        let mut creates = vec![format!(
            r#"CREATE VIEW {} AS SELECT "id" FROM "{source}"."inventory_levels""#,
            view("v_parent")
        )];
        for child in children {
            drops.insert(0, format!("DROP VIEW IF EXISTS {}", view(child)));
            creates.push(format!(
                r#"CREATE VIEW {} AS SELECT "id" FROM {}"#,
                view(child),
                view("v_parent")
            ));
        }
        CompatViewsPlan {
            view_schema: schema.clone(),
            schema_statement: format!(r#"CREATE SCHEMA IF NOT EXISTS "{schema}""#),
            view_count: creates.len(),
            drop_statements: drops,
            create_statements: creates,
        }
    };
    let views = async || -> Vec<String> {
        client
            .query(
                "SELECT viewname::text FROM pg_views WHERE schemaname = $1 ORDER BY 1",
                &[&schema],
            )
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect()
    };
    let read = async |name: &str| -> i64 {
        client
            .query_one(&format!("SELECT id FROM {}", view(name)), &[])
            .await
            .unwrap()
            .get(0)
    };

    dest.publish(&publish(1)).unwrap();
    let receipt = dest
        .publish(&publish(2).with_compat_views(Some(plan(&["v_child"]))))
        .unwrap();
    assert_eq!(receipt.compat_views_applied, 2);
    assert_eq!(views().await, ["v_child", "v_parent"]);
    // (a) `v_child` leaves the plan while `v_parent` stays: the stale child is dropped
    // before the plan drops `v_parent`, so PostgreSQL's RESTRICT never fires.
    let receipt = dest
        .publish(&publish(3).with_compat_views(Some(plan(&[]))))
        .unwrap();
    assert_eq!(receipt.compat_views_applied, 1);
    assert_eq!(views().await, ["v_parent"]);
    assert_eq!(read("v_parent").await, 3);
    // (b) A renamed child: `v_kid` is removed and `v_child` is created over the kept parent.
    dest.publish(&publish(4).with_compat_views(Some(plan(&["v_kid"]))))
        .unwrap();
    assert_eq!(views().await, ["v_kid", "v_parent"]);
    dest.publish(&publish(5).with_compat_views(Some(plan(&["v_child"]))))
        .unwrap();
    assert_eq!(views().await, ["v_child", "v_parent"]);
    assert_eq!(read("v_child").await, 5);
    // (c) A stale chain longer than any hop limit is dropped to its last view.
    let mut chain = String::new();
    let mut below = view("v_parent");
    for depth in 0..80 {
        let name = view(&format!("chain_{depth:03}"));
        chain.push_str(&format!(
            r#"CREATE VIEW {name} AS SELECT "id" FROM {below};"#
        ));
        below = name;
    }
    client.batch_execute(&chain).await.unwrap();
    assert_eq!(views().await.len(), 82);
    dest.publish(&publish(6).with_compat_views(Some(plan(&["v_child"]))))
        .unwrap();
    assert_eq!(views().await, ["v_child", "v_parent"]);
    assert_eq!(read("v_child").await, 6);
    client
        .batch_execute(&format!(
            r#"DROP SCHEMA "{schema}" CASCADE; DROP SCHEMA "{source}" CASCADE"#
        ))
        .await
        .unwrap();
}

/// A live destination over `ARCHWAY_COMPAT_TEST_PORT`, a side client, and a fresh provider.
async fn live_compat_fixture() -> (tokio_postgres::Client, PostgresDestination, String, String) {
    let port: u16 = std::env::var("ARCHWAY_COMPAT_TEST_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let dsn = format!("postgresql://lease_test@127.0.0.1:{port}/postgres?sslmode=disable");
    let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    let transport = LivePostgresTransport::connect(&dsn, Default::default()).unwrap();
    let spec = DestinationSpec::Postgres {
        dsn_env: "PG_DSN".into(),
        schema_prefix: "raw".into(),
    };
    let dest = PostgresDestination::from_spec(
        &spec,
        &BTreeMap::from([("PG_DSN".into(), dsn)]),
        Some(Box::new(transport)),
    )
    .unwrap();
    let provider = format!("shop_{}", rand::random::<u64>());
    let source = dest.target_schema(&provider).unwrap();
    (client, dest, provider, source)
}

async fn compat_view_names(client: &tokio_postgres::Client, schema: &str) -> Vec<String> {
    client
        .query(
            "SELECT viewname::text FROM pg_views WHERE schemaname = $1 ORDER BY 1",
            &[&schema],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
}

#[tokio::test]
#[ignore = "requires ARCHWAY_COMPAT_TEST_PORT for an isolated local PostgreSQL server"]
async fn postgres_stale_multi_column_diamond_views_drop_in_linear_time() {
    let (client, mut dest, provider, source) = live_compat_fixture().await;
    let schema = format!("{provider}_fivetran");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("source.duckdb");
    let publish = |id: i64| {
        duckdb::Connection::open(&path).unwrap().execute_batch(&format!(
            "CREATE OR REPLACE TABLE inventory_levels AS SELECT {id}::BIGINT AS id, 'v' AS val, 'batch' AS _archway_extracted_at"
        )).unwrap();
        DestinationPublishRequest::new(&provider, &path).with_publish_id(format!("run-{id}"))
    };
    let view = |name: &str| format!(r#""{schema}"."{name}""#);
    dest.publish(&publish(1)).unwrap();
    // 20 levels of two views, each reading both views below it on two columns. A path
    // walk visits 2^20 paths per top view (times its column edges); a set walk visits 40.
    let mut ddl = format!(r#"CREATE SCHEMA "{schema}";"#);
    let table = format!(r#""{source}"."inventory_levels""#);
    let mut below = [table.clone(), table];
    for level in 0..20 {
        let names = ["a", "b"].map(|side| view(&format!("d{level:02}_{side}")));
        for name in &names {
            ddl.push_str(&format!(
                r#"CREATE VIEW {name} AS SELECT "id", "val" FROM {} UNION ALL SELECT "id", "val" FROM {};"#,
                below[0], below[1]
            ));
        }
        below = names;
    }
    client.batch_execute(&ddl).await.unwrap();
    assert_eq!(compat_view_names(&client, &schema).await.len(), 40);
    let level = view("level");
    let plan = CompatViewsPlan {
        view_schema: schema.clone(),
        schema_statement: format!(r#"CREATE SCHEMA IF NOT EXISTS "{schema}""#),
        drop_statements: vec![format!("DROP VIEW IF EXISTS {level}")],
        create_statements: vec![format!(
            r#"CREATE VIEW {level} AS SELECT "id", "val" FROM "{source}"."inventory_levels""#
        )],
        view_count: 1,
    };
    let started = std::time::Instant::now();
    let receipt = dest
        .publish(&publish(2).with_compat_views(Some(plan)))
        .unwrap();
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_secs(30), "{elapsed:?}");
    assert_eq!(receipt.compat_views_applied, 1);
    assert_eq!(compat_view_names(&client, &schema).await, ["level"]);
    let id: i64 = client
        .query_one(&format!("SELECT id FROM {level}"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(id, 2);
    client
        .batch_execute(&format!(
            r#"DROP SCHEMA "{schema}" CASCADE; DROP SCHEMA "{source}" CASCADE"#
        ))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires ARCHWAY_COMPAT_TEST_PORT for an isolated local PostgreSQL server"]
async fn postgres_plain_drop_view_succeeds_after_the_stale_sweep_dropped_it() {
    let (client, mut dest, provider, source) = live_compat_fixture().await;
    let schema = format!("{provider}_fivetran");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap().join("source.duckdb");
    let publish = |id: i64| {
        duckdb::Connection::open(&path).unwrap().execute_batch(&format!(
            "CREATE OR REPLACE TABLE inventory_levels AS SELECT {id}::BIGINT AS id, 'batch' AS _archway_extracted_at"
        )).unwrap();
        DestinationPublishRequest::new(&provider, &path).with_publish_id(format!("run-{id}"))
    };
    let view = |name: &str| format!(r#""{schema}"."{name}""#);
    dest.publish(&publish(1)).unwrap();
    // A stale `v_child` reads `v_parent`, which reads the replaced table.
    client
        .batch_execute(&format!(
            r#"CREATE SCHEMA "{schema}";
            CREATE VIEW {} AS SELECT "id" FROM "{source}"."inventory_levels";
            CREATE VIEW {} AS SELECT "id" FROM {}"#,
            view("v_parent"),
            view("v_child"),
            view("v_parent"),
        ))
        .await
        .unwrap();
    let plan = |drop: &str| CompatViewsPlan {
        view_schema: schema.clone(),
        schema_statement: format!(r#"CREATE SCHEMA IF NOT EXISTS "{schema}""#),
        // No `IF EXISTS`: the sweep has already dropped `v_parent` by the time this runs.
        drop_statements: vec![format!("DROP VIEW {}", view(drop))],
        create_statements: vec![format!(
            r#"CREATE VIEW {} AS SELECT "id" FROM "{source}"."inventory_levels""#,
            view("v_parent")
        )],
        view_count: 1,
    };
    let receipt = dest
        .publish(&publish(2).with_compat_views(Some(plan("v_parent"))))
        .unwrap();
    assert_eq!(receipt.compat_views_applied, 1);
    assert_eq!(compat_view_names(&client, &schema).await, ["v_parent"]);
    // A plain drop of a view the sweep never dropped still runs and still fails.
    let error = dest
        .publish(&publish(3).with_compat_views(Some(plan("never_existed"))))
        .unwrap_err();
    assert!(
        matches!(&error, DestinationError::Transport(f) if f.operation == "apply_compat_views"),
        "{error:?}"
    );
    assert_eq!(compat_view_names(&client, &schema).await, ["v_parent"]);
    client
        .batch_execute(&format!(
            r#"DROP SCHEMA "{schema}" CASCADE; DROP SCHEMA "{source}" CASCADE"#
        ))
        .await
        .unwrap();
}

#[test]
fn tls_refusal_does_not_fall_back_to_password_startup() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dsn = format!(
        "postgres://loader:{PASSWORD}@{}/db",
        listener.local_addr().unwrap()
    );
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        assert_eq!(body(&mut socket), 80877103u32.to_be_bytes());
        socket.write_all(b"N").unwrap();
        let mut first = [0];
        assert_eq!(socket.read(&mut first).unwrap(), 0);
    });
    let error = LivePostgresTransport::connect(&dsn, Default::default())
        .err()
        .unwrap();
    assert_eq!(error.code, Code::ConnectionFailed);
    server.join().unwrap();
}

#[test]
fn stalled_startup_hits_connect_deadline() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dsn = format!(
        "postgres://loader@{}/db?sslmode=disable",
        listener.local_addr().unwrap()
    );
    let limits = PostgresLiveConfig {
        connect_timeout: Duration::from_millis(100),
        ..Default::default()
    };
    let err = LivePostgresTransport::connect(&dsn, limits).err().unwrap();
    assert_eq!(err.code, Code::Timeout);
}

#[test]
fn pooler_mode_sets_session_before_returning_connection() {
    for reject in [false, true] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let dsn = format!(
            "postgres://loader@{}/db?sslmode=disable",
            listener.local_addr().unwrap()
        );
        let server = thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let startup = body(&mut socket);
            assert!(!startup.split(|&b| b == 0).any(|s| s == b"options"));
            send(&mut socket, b'R', &[0; 4]);
            send(&mut socket, b'Z', b"I");
            let mut tag = [0];
            socket.read_exact(&mut tag).unwrap();
            assert_eq!(tag, *b"Q");
            assert_eq!(
                body(&mut socket),
                b"SET statement_timeout = 3500; SET standard_conforming_strings = on\0"
            );
            if reject {
                error(&mut socket, "42501");
            } else {
                send(&mut socket, b'C', b"SET\0");
                send(&mut socket, b'C', b"SET\0");
            }
            send(&mut socket, b'Z', b"I");
        });
        let limits = PostgresLiveConfig {
            statement_timeout_via_set: true,
            statement_timeout: Duration::from_millis(3500),
            ..Default::default()
        };
        let result = LivePostgresTransport::connect(&dsn, limits);
        server.join().unwrap();
        if reject {
            assert_eq!(result.err().unwrap().code, Code::PermissionDenied);
        } else {
            result.unwrap();
        }
    }
}
