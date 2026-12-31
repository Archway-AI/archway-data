use std::collections::BTreeMap;

use archway_data_sql_source::{SqlSourceError, SqlSourceSpec, sync};
use duckdb::Connection;
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

const OK: &[u8] = &[0, 0, 0, 2, 0, 0, 0];
const EOF: &[u8] = &[0xfe, 0, 0, 2, 0];
const SALT: &[u8] = b"0123456789abcdefghij";
const NATIVE: &[u8] = &[
    107, 62, 70, 221, 60, 153, 166, 201, 71, 231, 101, 89, 99, 31, 103, 25, 144, 242, 82, 197,
];
const SHA2: &[u8] = &[
    227, 153, 101, 31, 120, 242, 186, 107, 191, 6, 255, 112, 116, 4, 28, 246, 34, 197, 22, 249, 89,
    123, 202, 33, 4, 250, 148, 17, 178, 143, 108, 200,
];

async fn packet(io: &mut TcpStream, seq: &mut u8, data: &[u8]) {
    let mut head = (data.len() as u32).to_le_bytes();
    head[3] = *seq;
    *seq = seq.wrapping_add(1);
    io.write_all(&head).await.unwrap();
    io.write_all(data).await.unwrap();
}
async fn read(io: &mut TcpStream, seq: u8) -> Vec<u8> {
    let mut head = [0; 4];
    io.read_exact(&mut head).await.unwrap();
    assert_eq!(head[3], seq);
    let len = u32::from_le_bytes([head[0], head[1], head[2], 0]);
    let mut body = vec![0; len as usize];
    io.read_exact(&mut body).await.unwrap();
    body
}
fn lstring(buf: &mut Vec<u8>, data: &[u8]) {
    if data.len() < 251 {
        buf.push(data.len() as u8)
    } else {
        buf.push(0xfc);
        buf.extend_from_slice(&(data.len() as u16).to_le_bytes());
    }
    buf.extend_from_slice(data);
}
async fn header(io: &mut TcpStream, names: &[&str]) -> u8 {
    let mut seq = 1;
    packet(io, &mut seq, &[names.len() as u8]).await;
    for name in names {
        let mut def = vec![];
        for s in ["def", "warehouse", "items", "items", name, name] {
            lstring(&mut def, s.as_bytes());
        }
        def.extend_from_slice(&[12, 45, 0, 255, 0, 0, 0, 253, 0, 0, 0, 0, 0]);
        packet(io, &mut seq, &def).await;
    }
    packet(io, &mut seq, EOF).await;
    seq
}
async fn result(io: &mut TcpStream, names: &[&str], rows: &[&[&str]]) {
    let mut seq = header(io, names).await;
    for row in rows {
        let mut body = vec![];
        for value in *row {
            lstring(&mut body, value.as_bytes())
        }
        packet(io, &mut seq, &body).await;
    }
    packet(io, &mut seq, EOF).await;
}
#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Probe,
    Initial,
    Resume,
    Writable,
    MandatoryRole,
    UnsupportedType,
    MissingCursor,
    LateError,
    SessionOff,
    FullAuth,
}
async fn server(listener: TcpListener, scenario: Scenario) {
    let (mut io, _) = listener.accept().await.unwrap();
    io.set_nodelay(true).unwrap();
    let native = scenario == Scenario::Initial;
    let plugin = if native {
        "mysql_native_password"
    } else {
        "caching_sha2_password"
    };
    let flags = 0x00088209u32;
    let mut greeting = b"\x0a8.4.0\x00\x01\x00\x00\x00".to_vec();
    greeting.extend_from_slice(&SALT[..8]);
    greeting.push(0);
    greeting.extend_from_slice(&(flags as u16).to_le_bytes());
    greeting.extend_from_slice(&[45, 2, 0]);
    greeting.extend_from_slice(&((flags >> 16) as u16).to_le_bytes());
    greeting.push(21);
    greeting.extend_from_slice(&[0; 10]);
    greeting.extend_from_slice(&SALT[8..]);
    greeting.push(0);
    greeting.extend_from_slice(plugin.as_bytes());
    greeting.push(0);
    let mut seq = 0;
    packet(&mut io, &mut seq, &greeting).await;
    let response = read(&mut io, seq).await;
    seq += 1;
    let mut expected = Vec::from(&b"reader\0"[..]);
    let auth = if native { NATIVE } else { SHA2 };
    expected.push(auth.len() as u8);
    expected.extend_from_slice(auth);
    expected.extend_from_slice(b"warehouse\0");
    expected.extend_from_slice(plugin.as_bytes());
    expected.push(0);
    assert!(
        response.get(32..) == Some(&expected),
        "incorrect MySQL login response"
    );
    if !native {
        if scenario == Scenario::FullAuth {
            packet(&mut io, &mut seq, &[1, 4]).await;
            assert!(read(&mut io, seq).await == b"test+/word\0");
            seq += 1;
        } else {
            packet(&mut io, &mut seq, &[1, 3]).await;
        }
    }
    packet(&mut io, &mut seq, OK).await;
    assert_eq!(query(&mut io).await, "SET SESSION TRANSACTION READ ONLY");
    packet(&mut io, &mut 1, OK).await;
    assert!(query(&mut io).await.starts_with("SHOW SESSION VARIABLES"));
    let state = if scenario == Scenario::SessionOff {
        "OFF"
    } else {
        "ON"
    };
    result(
        &mut io,
        &["Variable_name", "Value"],
        &[
            &["read_only", "OFF"],
            &["super_read_only", "OFF"],
            &["tx_read_only", state],
        ],
    )
    .await;
    if scenario == Scenario::SessionOff {
        return;
    }
    assert_eq!(query(&mut io).await, "SHOW GRANTS FOR CURRENT_USER()");
    result(
        &mut io,
        &["Grants"],
        &[
            &["GRANT USAGE ON *.* TO 'reader'@'%'"],
            &[if scenario == Scenario::Writable {
                "GRANT SELECT, UPDATE ON warehouse.* TO 'reader'@'%'"
            } else {
                "GRANT SELECT ON warehouse.* TO 'reader'@'%'"
            }],
        ],
    )
    .await;
    if scenario == Scenario::Writable {
        return;
    }
    assert_eq!(query(&mut io).await, "SHOW GRANTS");
    result(
        &mut io,
        &["Grants"],
        &[&[if scenario == Scenario::MandatoryRole {
            "GRANT `mandatory`@`%` TO `reader`@`%`"
        } else {
            "GRANT SELECT ON warehouse.* TO 'reader'@'%'"
        }]],
    )
    .await;
    if scenario == Scenario::MandatoryRole {
        return;
    }
    if scenario == Scenario::Probe {
        let mut byte = [0; 1];
        assert_eq!(io.read(&mut byte).await.unwrap(), 0);
        return;
    }
    assert_eq!(query(&mut io).await, "SET SESSION time_zone = '+00:00'");
    packet(&mut io, &mut 1, OK).await;
    let discovery = query(&mut io).await;
    assert!(discovery.contains("INFORMATION_SCHEMA.COLUMNS"));
    assert!(discovery.contains("TABLE_SCHEMA = 'warehouse' AND TABLE_NAME = 'items'"));
    result(
        &mut io,
        &["COLUMN_NAME", "DATA_TYPE", "COLUMN_TYPE"],
        &[
            &["id", "int", "int"],
            &["label", "varchar", "varchar(512)"],
            &["pii", "vector", "vector(64)"],
            &[
                "payload",
                if scenario == Scenario::UnsupportedType {
                    "vector"
                } else {
                    "blob"
                },
                "blob",
            ],
        ],
    )
    .await;
    if matches!(
        scenario,
        Scenario::UnsupportedType | Scenario::MissingCursor
    ) {
        let mut byte = [0; 1];
        assert_eq!(io.read(&mut byte).await.unwrap(), 0);
        return;
    }
    let select = query(&mut io).await;
    assert!(select.starts_with("SELECT `id`, `label`, `payload` FROM `warehouse`.`items`"));
    assert!(!select.contains("pii"));
    assert!(select.ends_with(" ORDER BY `id`"));
    if matches!(scenario, Scenario::Resume | Scenario::LateError) {
        assert!(
            select.contains("WHERE `id` >= CAST(CONVERT(X'32' USING utf8mb4) AS DECIMAL(65,0))")
        )
    } else {
        assert!(!select.contains("WHERE"))
    }
    let mut seq = header(&mut io, &["id", "label", "payload"]).await;
    let rows = if matches!(scenario, Scenario::Resume | Scenario::LateError) {
        [(b'2', Some("updated".to_owned())), (b'3', None)]
    } else {
        [(b'1', Some("a".repeat(300))), (b'2', None)]
    };
    for (id, label) in rows {
        let mut buf = vec![1, id];
        if let Some(s) = label {
            lstring(&mut buf, s.as_bytes())
        } else {
            buf.push(0xfb)
        }
        lstring(&mut buf, &[0, 0xff, id]);
        packet(&mut io, &mut seq, &buf).await;
    }
    if scenario == Scenario::LateError {
        packet(
            &mut io,
            &mut seq,
            b"\xff\x19\x04#HY000test+/word test%2B%2Fword",
        )
        .await
    } else {
        packet(&mut io, &mut seq, EOF).await
    }
}
async fn query(io: &mut TcpStream) -> String {
    let buf = read(io, 0).await;
    assert_eq!(buf[0], 3);
    String::from_utf8(buf[1..].to_vec()).unwrap()
}
fn spec() -> SqlSourceSpec {
    serde_json::from_value(json!({"schema":"archway.sql-source/1","engine":"mysql","name":"local","dsn_env":"SOURCE_URI","tables":[{"table":"items","write_disposition":"merge","cursor_column":"id","primary_key":["id"],"exclude_columns":["pii"],"batch_rows":1}]})).unwrap()
}
async fn start_server(
    scenario: Scenario,
) -> (BTreeMap<String, String>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let dsn = format!(
        "mysql://reader:{}@{addr}/warehouse?sslmode=disable",
        "test%2B%2Fword"
    );
    let env = BTreeMap::from([("SOURCE_URI".to_owned(), dsn)]);
    let server = tokio::spawn(server(listener, scenario));
    (env, server)
}

#[tokio::test]
async fn probe_stops_after_grants_without_reading_tables() {
    for scenario in [Scenario::Probe, Scenario::Writable] {
        let (env, server) = start_server(scenario).await;
        let mut source = spec();
        source.require_readonly = false;
        let result = archway_data_sql_source::probe(&source, &env).await;
        assert_eq!(
            result,
            if scenario == Scenario::Probe {
                Ok(())
            } else {
                Err(SqlSourceError::NotReadOnly)
            }
        );
        server.await.unwrap();
    }
}

async fn run(
    db: &mut Connection,
    scenario: Scenario,
) -> Result<archway_data_sql_source::SqlSyncReceipt, SqlSourceError> {
    let (env, server) = start_server(scenario).await;
    let mut config = spec();
    if scenario == Scenario::MissingCursor {
        config.tables[0].cursor_column = Some("missing_cursor".to_owned());
    }
    let result = sync(&config, &env, db, "raw").await;
    server.await.unwrap();
    result
}

#[tokio::test]
async fn merge_resumes_with_overlap_and_excludes_pii() {
    let mut db = Connection::open_in_memory().unwrap();
    let first = run(&mut db, Scenario::Initial).await.unwrap();
    assert_eq!(first.tables[0].rows_extracted, 2);
    assert_eq!(first.tables[0].cursor_after.as_deref(), Some("2"));
    assert!(first.tables[0].bytes_read > 300);
    let next = run(&mut db, Scenario::Resume).await.unwrap();
    assert_eq!(next.tables[0].cursor_before.as_deref(), Some("2"));
    assert_eq!(next.tables[0].cursor_after.as_deref(), Some("3"));
    assert_eq!(next.tables[0].rows_extracted, 2);
    let mut query = db
        .prepare("SELECT id,label,payload FROM raw.items ORDER BY id")
        .unwrap();
    let rows = query
        .query_map([], |r| {
            Ok((
                r.get::<_, i32>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Vec<u8>>(2)?,
            ))
        })
        .unwrap()
        .collect::<duckdb::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, Some("a".repeat(300)), vec![0, 255, b'1']),
            (2, Some("updated".to_owned()), vec![0, 255, b'2']),
            (3, None, vec![0, 255, b'3'])
        ]
    );
    assert_eq!(db.query_row("SELECT count(*) FROM information_schema.columns WHERE table_schema='raw' AND table_name='items' AND column_name='pii'",[],|r|r.get::<_,u64>(0)).unwrap(),0);
}
#[tokio::test]
async fn writable_grants_and_writable_session_refused() {
    let mut db = Connection::open_in_memory().unwrap();
    for scenario in [
        Scenario::Writable,
        Scenario::SessionOff,
        Scenario::MandatoryRole,
    ] {
        assert_eq!(
            run(&mut db, scenario).await.unwrap_err(),
            SqlSourceError::NotReadOnly
        );
    }
}
#[tokio::test]
async fn late_server_error_rolls_back_batches_and_redacts_diagnostics() {
    let mut db = Connection::open_in_memory().unwrap();
    run(&mut db, Scenario::FullAuth).await.unwrap();
    let err = run(&mut db, Scenario::LateError).await.unwrap_err();
    assert_eq!(err, SqlSourceError::Source);
    for rendered in [err.to_string(), format!("{err:?}")] {
        assert!(!rendered.contains("word"));
        assert!(!rendered.contains("mysql://"));
    }
    let state: (String, u64) = db
        .query_row(
            "SELECT watermark,(SELECT count(*) FROM raw.items) FROM raw._archway_sql_state",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, ("2".into(), 2));
    assert_eq!(
        db.query_row("SELECT label FROM raw.items WHERE id=2", [], |r| r
            .get::<_, Option<String>>(0))
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn tls_required_refuses_plaintext_before_login() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut greeting =
            b"\x0a8.4.0\x00\x01\x00\x00\x00abcdefgh\x00\x09\x82\x2d\x02\x00\x08\x00\x15".to_vec();
        greeting.extend_from_slice(&[0; 10]);
        greeting.extend_from_slice(b"0123456789ab\x00mysql_native_password\x00");
        packet(&mut stream, &mut 0, &greeting).await;
        let mut byte = [0; 1];
        assert_eq!(stream.read(&mut byte).await.unwrap(), 0);
    });
    let env = BTreeMap::from([(
        "SOURCE_URI".to_owned(),
        format!("mysql://reader@{address}/warehouse?sslmode=require"),
    )]);
    let mut db = Connection::open_in_memory().unwrap();
    assert_eq!(
        sync(&spec(), &env, &mut db, "raw").await.unwrap_err(),
        SqlSourceError::Protocol
    );
    task.await.unwrap();
}

#[tokio::test]
async fn discovery_rejects_unsupported_selected_types_and_missing_cursors_before_select() {
    let mut db = Connection::open_in_memory().unwrap();
    for scenario in [Scenario::UnsupportedType, Scenario::MissingCursor] {
        assert_eq!(
            run(&mut db, scenario).await.unwrap_err(),
            SqlSourceError::InvalidSpec
        );
    }
}
