#![forbid(unsafe_code)]
//! A PostgreSQL v3 peer for transactions and typed binary parameters.
use archway_data_destinations::{
    DestinationBackend, DestinationPublishRequest, DuckLakeDestination, WriteMode,
};
use archway_data_manifest::DestinationSpec;
use archway_data_transports::LivePostgresDuckLakeCatalog;
use bytes::Buf;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};

const MARKER: &str = "synthetic_catalog_diagnostic";
const INT8: u32 = 20;
const TEXT: u32 = 25;

fn payload(socket: &mut TcpStream) -> Vec<u8> {
    let mut size = [0; 4];
    socket.read_exact(&mut size).unwrap();
    let mut data = vec![0; u32::from_be_bytes(size) as usize - 4];
    socket.read_exact(&mut data).unwrap();
    data
}

fn send(socket: &mut TcpStream, tag: u8, data: &[u8]) {
    let mut packet = vec![tag];
    packet.extend_from_slice(&(data.len() as u32 + 4).to_be_bytes());
    packet.extend_from_slice(data);
    socket.write_all(&packet).unwrap();
}

fn describe(socket: &mut TcpStream, types: &[u32]) {
    if types.is_empty() {
        send(socket, b'n', &[]);
        return;
    }
    let mut description = (types.len() as u16).to_be_bytes().to_vec();
    for oid in types {
        description.extend_from_slice(b"col\0");
        description.extend_from_slice(&[0; 6]);
        description.extend_from_slice(&oid.to_be_bytes());
        description.extend_from_slice(&[255, 255, 255, 255, 255, 255, 0, 0]);
    }
    send(socket, b'T', &description);
}

fn row(socket: &mut TcpStream, values: &[&[u8]]) {
    let mut data = (values.len() as u16).to_be_bytes().to_vec();
    for value in values {
        // Only the nullable retirement id can be absent in these test rows.
        let len = if value.is_empty() {
            -1
        } else {
            value.len() as i32
        };
        data.extend_from_slice(&len.to_be_bytes());
        data.extend_from_slice(value);
    }
    send(socket, b'D', &data);
}

fn params(mut bytes: &[u8]) -> Vec<Vec<u8>> {
    assert_eq!(bytes.get_u16(), 0); // unnamed portal and statement
    let formats = bytes.get_u16();
    bytes.advance(2 * usize::from(formats));
    (0..bytes.get_u16())
        .map(|_| {
            let len = bytes.get_u32() as usize;
            bytes.copy_to_bytes(len).to_vec()
        })
        .collect()
}

#[derive(Default, Clone)]
struct Catalog {
    snapshots: Vec<Vec<Vec<u8>>>,
    files: Vec<Vec<Vec<u8>>>,
    retirements: Vec<i64>,
    tables: usize,
    columns: usize,
}

#[derive(Default)]
struct Peer {
    committed: Catalog,
    pending: Option<Catalog>,
    commits: usize,
    rollbacks: usize,
    checks: usize,
    initialized: bool,
}

impl Peer {
    fn simple(&mut self, sql: &str) {
        match sql {
            "BEGIN" => {
                assert!(self.pending.is_none());
                self.pending = Some(self.committed.clone());
                self.initialized = false;
            }
            "COMMIT" => {
                assert!(self.initialized);
                self.committed = self.pending.take().unwrap();
                self.commits += 1;
            }
            "ROLLBACK" => {
                assert!(self.pending.take().is_some());
                self.rollbacks += 1;
            }
            _ => {
                assert!(self.pending.is_some());
                assert!(sql.contains("pg_advisory_xact_lock"));
                for name in ["snapshots", "tables", "data_files", "schema_columns"] {
                    assert!(sql.contains(&format!("CREATE TABLE IF NOT EXISTS ducklake_{name}")));
                }
                self.initialized = true;
            }
        }
    }

    fn query(&mut self, socket: &mut TcpStream, sql: &str, p: &[Vec<u8>]) {
        if sql.starts_with("SELECT snapshot_id, created_at_utc") {
            assert!(self.pending.is_none());
            for (index, data) in self.committed.snapshots.iter().enumerate() {
                row(
                    socket,
                    &[
                        &(index as i64 + 1).to_be_bytes(),
                        &data[0],
                        &data[1],
                        &data[2],
                        &data[3],
                        &data[4],
                        &data[5],
                    ],
                );
            }
        } else if sql.starts_with("SELECT snapshot_id FROM") {
            assert!(self.pending.is_none());
            let id = p[0].as_slice().get_i64();
            if (1..=self.committed.snapshots.len() as i64).contains(&id) {
                row(socket, &[&p[0]]);
            }
        } else if sql.starts_with("SELECT path,") {
            assert!(self.pending.is_none());
            assert!(sql.contains("begin_snapshot <= $3") && sql.contains("end_snapshot > $3"));
            let id = p[2].as_slice().get_i64();
            if p[1] == b"invalid_path" {
                let one = 1_i64.to_be_bytes();
                row(
                    socket,
                    &[b"../outside.parquet", &one, &one, &[b'0'; 64], &one, &[]],
                );
            }
            for data in &self.committed.files {
                let begin = data[2].as_slice().get_i64();
                let end = self.committed.retirements.iter().find(|&&r| r > begin);
                if data[..2] == p[..2] && begin <= id && end.is_none_or(|&r| r > id) {
                    let retired = end.map(|r| r.to_be_bytes().to_vec()).unwrap_or_default();
                    row(
                        socket,
                        &[&data[3], &data[4], &data[5], &data[6], &data[2], &retired],
                    );
                }
            }
        } else {
            assert!(self.initialized);
            let tx = self.pending.as_mut().unwrap();
            if sql.starts_with("SELECT snapshot_id, request_fingerprint") {
                assert!(sql.contains("connector_name = $1 AND publish_id = $2"));
                self.checks += 1;
                for (n, data) in tx.snapshots.iter().enumerate() {
                    if data[1..3] == *p {
                        row(socket, &[&(n as i64 + 1).to_be_bytes(), &data[6], &data[5]]);
                    }
                }
            } else if sql.starts_with("INSERT INTO ducklake_snapshots") {
                tx.snapshots.push(p.to_vec());
                row(socket, &[&(tx.snapshots.len() as i64).to_be_bytes()]);
            } else {
                assert_eq!(&p[0], b"shop");
                assert_eq!(&p[1], b"orders");
                assert_eq!(p[2].as_slice().get_i64(), tx.snapshots.len() as i64);
                if sql.starts_with("INSERT INTO ducklake_tables") {
                    tx.tables += 1;
                } else if sql.starts_with("UPDATE ducklake_data_files") {
                    assert!(sql.contains("end_snapshot IS NULL"));
                    tx.retirements.push(p[2].as_slice().get_i64());
                } else if sql.starts_with("INSERT INTO ducklake_data_files") {
                    tx.files.push(p.to_vec());
                } else if sql.starts_with("INSERT INTO ducklake_schema_columns") {
                    assert_eq!(&p[4], b"id");
                    assert_eq!(&p[5], b"INTEGER");
                    if tx.snapshots.last().unwrap()[2] == b"fail" {
                        send(
                            socket,
                            b'E',
                            format!("SERROR\0C42501\0M{MARKER}\0\0").as_bytes(),
                        );
                        return;
                    }
                    tx.columns += 1;
                } else {
                    assert!(sql.starts_with("UPDATE ducklake_schema_columns"));
                }
            }
        }
        send(socket, b'C', b"OK\0");
    }

    fn serve(mut self, mut socket: TcpStream) -> Self {
        socket
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        socket.set_nodelay(true).unwrap();
        assert_eq!(&payload(&mut socket)[..4], &196608u32.to_be_bytes());
        send(&mut socket, b'R', &[0; 4]);
        send(&mut socket, b'Z', b"I");
        let mut tag = [0];
        let mut sql = String::new();
        let mut values = vec![];
        while socket.read_exact(&mut tag).is_ok() {
            let data = payload(&mut socket);
            let status = if self.pending.is_some() { b"T" } else { b"I" };
            match tag[0] {
                b'Q' => {
                    self.simple(std::str::from_utf8(&data[..data.len() - 1]).unwrap());
                    send(&mut socket, b'C', b"OK\0");
                    send(
                        &mut socket,
                        b'Z',
                        if self.pending.is_some() { b"T" } else { b"I" },
                    );
                }
                b'P' => {
                    sql = std::str::from_utf8(data.split(|&b| b == 0).nth(1).unwrap())
                        .unwrap()
                        .into();
                    send(&mut socket, b'1', &[]);
                }
                b'B' => {
                    values = params(&data);
                    send(&mut socket, b'2', &[]);
                }
                b'D' => {
                    send(&mut socket, b't', &[0, 0]);
                    let types: &[u32] =
                        if sql.starts_with("SELECT snapshot_id, request_fingerprint") {
                            &[INT8, TEXT, INT8]
                        } else if sql.starts_with("SELECT snapshot_id, created_at_utc") {
                            &[INT8, TEXT, TEXT, TEXT, INT8, INT8, INT8]
                        } else if sql.starts_with("SELECT path,") {
                            &[TEXT, INT8, INT8, TEXT, INT8, INT8]
                        } else if sql.contains("RETURNING snapshot_id")
                            || sql.starts_with("SELECT snapshot_id FROM")
                        {
                            &[INT8]
                        } else {
                            &[]
                        };
                    describe(&mut socket, types);
                }
                b'E' => self.query(&mut socket, &sql, &values),
                b'S' => send(&mut socket, b'Z', status),
                b'X' => break,
                _ => panic!("unexpected frontend tag"),
            }
        }
        self
    }
}

#[test]
fn typed_pg_snapshot_transaction_replay_retirement_and_rollback() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dsn = format!(
        "postgresql://loader@{}/lake?sslmode=disable",
        listener.local_addr().unwrap()
    );
    let worker = thread::spawn(move || Peer::default().serve(listener.accept().unwrap().0));
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let source = root.join("source.duckdb");
    duckdb::Connection::open(&source)
        .unwrap()
        .execute_batch("CREATE TABLE orders AS SELECT 1 AS id")
        .unwrap();
    let env = BTreeMap::from([("CATALOG".to_string(), dsn)]);
    let transport =
        LivePostgresDuckLakeCatalog::connect(&env["CATALOG"], Default::default()).unwrap();
    let spec = DestinationSpec::DuckLake {
        catalog_dsn_env: "CATALOG".into(),
        data_path: root.join("lake").to_string_lossy().into(),
    };
    let mut dest = DuckLakeDestination::from_spec(&spec, &env)
        .unwrap()
        .with_catalog_transport(Box::new(transport));
    let req = DestinationPublishRequest::new("shop", &source).with_publish_id("first");
    let first = dest.publish(&req).unwrap();
    dest.publish(
        &req.clone()
            .with_publish_id("second")
            .with_write_mode(WriteMode::Append),
    )
    .unwrap();
    dest.publish(&req.clone().with_publish_id("third")).unwrap();
    let replay = dest.publish(&req).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.snapshot_id, first.snapshot_id);
    assert_eq!(replay.bytes_written, first.bytes_written);
    let error = dest.publish(&req.with_publish_id("fail")).unwrap_err();
    assert!(error.to_string().contains("permission_denied"));
    assert!(!format!("{error:?} {error}").contains(MARKER));
    let snapshots = dest.list_snapshots().unwrap();
    assert_eq!(snapshots.len(), 3);
    assert_eq!(snapshots[1].publish_id, "second");
    let reader = dest.reader().unwrap();
    assert_eq!(reader.snapshot_row_count(1, "shop", "orders").unwrap(), 1);
    assert_eq!(reader.snapshot_row_count(2, "shop", "orders").unwrap(), 2);
    assert_eq!(reader.snapshot_row_count(3, "shop", "orders").unwrap(), 1);
    assert_eq!(
        reader.snapshot_files(1, "shop", "orders").unwrap()[0].end_snapshot,
        Some(3)
    );
    assert!(reader.snapshot_files(1, "shop", "invalid_path").is_err());
    drop(reader);
    drop(dest);
    let peer = worker.join().unwrap();
    assert_eq!((peer.commits, peer.rollbacks, peer.checks), (4, 1, 5));
    assert_eq!(peer.committed.retirements, [1, 3]);
    assert_eq!(
        (
            peer.committed.tables,
            peer.committed.files.len(),
            peer.committed.columns
        ),
        (3, 3, 3)
    );
}
