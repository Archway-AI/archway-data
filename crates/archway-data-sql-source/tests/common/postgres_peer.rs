use archway_data_sql_source::SqlSourceSpec;
use serde_json::json;
use std::collections::BTreeMap;
use std::io::{BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

pub const MARKER: &str = "fixture+marker";

#[derive(Default)]
pub struct Peer {
    pub read_only_off: bool,
    pub elevated: bool,
    pub writable: bool,
    pub standby: bool,
    pub auth_failure: bool,
    pub copy_failure: bool,
    pub wide: bool,
    pub sample: Option<(&'static str, &'static str)>,
    pub resume: bool,
    pub rows: u32,
}

fn read_frame(stream: &mut TcpStream) -> Vec<u8> {
    let mut len = [0; 4];
    stream.read_exact(&mut len).unwrap();
    let mut body = vec![0; u32::from_be_bytes(len) as usize - 4];
    stream.read_exact(&mut body).unwrap();
    body
}

fn send(stream: &mut impl Write, tag: u8, payload: &[u8]) -> std::io::Result<()> {
    stream.write_all(&[tag])?;
    stream.write_all(&(payload.len() as u32 + 4).to_be_bytes())?;
    stream.write_all(payload)
}

fn send_rows<const N: usize>(stream: &mut impl Write, rows: &[[&str; N]]) -> std::io::Result<()> {
    let mut fields = (N as u16).to_be_bytes().to_vec();
    for i in 0..N {
        fields.extend_from_slice(format!("c{i}\0").as_bytes());
        fields.extend_from_slice(&[0; 6]);
        fields.extend_from_slice(&25u32.to_be_bytes()); // TEXT
        fields.extend_from_slice(&[255, 255, 255, 255, 255, 255, 0, 0]);
    }
    send(stream, b'T', &fields)?;
    for row in rows {
        let mut data = (N as u16).to_be_bytes().to_vec();
        for value in row {
            data.extend_from_slice(&(value.len() as u32).to_be_bytes());
            data.extend_from_slice(value.as_bytes());
        }
        send(stream, b'D', &data)?;
    }
    send(stream, b'C', b"SELECT\0")
}

impl Peer {
    fn query(&self, stream: &mut impl Write, sql: &str) -> std::io::Result<()> {
        if sql.starts_with("SET ") {
            send(stream, b'C', b"SET\0")
        } else if sql.contains("pg_is_in_recovery") {
            for predicate in [
                "rolsuper",
                "rolbypassrls",
                "'pg_write_all_data'",
                "'pg_read_server_files'",
                "'pg_write_server_files'",
                "'pg_execute_server_program'",
                "pg_has_role(current_user, r.oid, 'MEMBER')",
            ] {
                assert!(sql.contains(predicate), "{sql}");
            }
            send_rows(
                stream,
                &[[
                    if self.read_only_off { "off" } else { "on" },
                    "on",
                    if self.standby { "t" } else { "f" },
                    if self.elevated { "t" } else { "f" },
                ]],
            )
        } else if sql.contains("has_table_privilege") {
            assert!(sql.contains("'INSERT, UPDATE, DELETE, TRUNCATE'"));
            assert!(sql.contains("OR has_schema_privilege(current_user, n.oid, 'CREATE')"));
            assert!(sql.contains("n.nspname = 'public'") && sql.contains("c.relname = 'orders'"));
            send_rows(stream, &[["t", if self.writable { "t" } else { "f" }]])
        } else if sql.contains("information_schema.columns") {
            assert!(!self.elevated && !self.writable && !self.read_only_off);
            send_rows(
                stream,
                &[
                    ["id", "pg_catalog", "int4", "32", "0"],
                    [
                        "note",
                        "pg_catalog",
                        self.sample.map_or("text", |(ty, _)| ty),
                        "",
                        "",
                    ],
                    ["private_detail", "custom", "unsupported_type", "", ""],
                ],
            )
        } else {
            assert_eq!(sql, "SELECT 1");
            send_rows(stream, &[["1"]])
        }
    }

    fn copy(&self, stream: &mut impl Write) -> std::io::Result<()> {
        send(stream, b'H', &[0, 0, 2, 0, 0, 0, 0])?;
        let start = if self.resume { 50 } else { 1 };
        let mut csv = String::new();
        for id in start..start + self.rows {
            csv.clear();
            if let Some((_, csv_value)) = self.sample {
                send(stream, b'd', format!("{id},{csv_value}\n").as_bytes())?;
                continue;
            }
            match id {
                1 if self.wide => {
                    csv.push_str("1,\"");
                    csv.extend(std::iter::repeat_n('x', 2_500_000));
                    csv.push_str("\"\n");
                }
                1 => csv.push_str("1,\\N\n"),
                2 => csv.push_str("2,\"\\N\"\n"),
                3 => csv.push_str("3,\"\"\n"),
                4 => csv.push_str("4,\"line1,é\nline2\"\"quoted\"\"\"\n"),
                50 if self.resume => csv.push_str("50,\"revised\"\n"),
                id => {
                    use std::fmt::Write;
                    writeln!(csv, "\"{id}\",\"row-{id}\"").unwrap();
                }
            }
            send(stream, b'd', csv.as_bytes())?;
        }
        if self.copy_failure {
            send(
                stream,
                b'E',
                format!("SERROR\0C22000\0M{MARKER}\0\0").as_bytes(),
            )
        } else {
            send(stream, b'c', &[])?;
            send(stream, b'C', format!("COPY {}\0", self.rows).as_bytes())
        }
    }

    fn serve(self, mut stream: TcpStream) -> std::io::Result<()> {
        stream.set_read_timeout(Some(Duration::from_secs(15)))?;
        stream.set_nodelay(true)?;
        let mut output = BufWriter::with_capacity(128 * 1024, stream.try_clone()?);
        let startup = read_frame(&mut stream);
        assert_eq!(&startup[..4], &196608u32.to_be_bytes());
        if self.auth_failure {
            send(
                &mut output,
                b'E',
                format!("SERROR\0C28P01\0M{MARKER}\0\0").as_bytes(),
            )?;
            return output.flush();
        }
        send(&mut output, b'R', &[0; 4])?;
        send(&mut output, b'Z', b"I")?;
        output.flush()?;
        let mut first = true;
        let mut tag = [0];
        while stream.read_exact(&mut tag).is_ok() {
            let body = read_frame(&mut stream);
            match tag[0] {
                b'Q' => {
                    let sql = std::str::from_utf8(&body[..body.len() - 1]).unwrap();
                    if first {
                        assert_eq!(sql, "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY");
                    }
                    first = false;
                    self.query(&mut output, sql)?;
                    send(&mut output, b'Z', b"T")?;
                }
                b'P' => {
                    let sql = std::str::from_utf8(body.split(|&b| b == 0).nth(1).unwrap()).unwrap();
                    assert!(
                        sql.starts_with(r#"COPY (SELECT "id", "note" FROM "public"."orders""#),
                        "{sql}"
                    );
                    assert!(!sql.contains("private_detail"));
                    assert!(sql.contains(r#" ORDER BY "id""#));
                    assert_eq!(sql.contains(" WHERE "), self.resume);
                    if self.resume {
                        assert!(sql.contains(r#"WHERE "id" >= E'50'"#));
                    }
                    send(&mut output, b'1', &[])?;
                }
                b'D' => {
                    send(&mut output, b't', &[0, 0])?;
                    send(&mut output, b'n', &[])?;
                }
                b'B' => send(&mut output, b'2', &[])?,
                b'E' => self.copy(&mut output)?,
                b'C' => send(&mut output, b'3', &[])?,
                b'S' => send(&mut output, b'Z', b"T")?,
                b'X' => break,
                other => panic!("unexpected frontend frame {other}"),
            }
            output.flush()?;
        }
        Ok(())
    }
}

pub fn server(peer: Peer) -> (BTreeMap<String, String>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dsn = format!(
        "postgresql://reader:fixture%2Bmarker@{}/app?sslmode=disable",
        listener.local_addr().unwrap()
    );
    let handle = thread::spawn(move || {
        if let Err(e) = peer.serve(listener.accept().unwrap().0) {
            assert!(
                matches!(
                    e.kind(),
                    std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                ),
                "{e}"
            );
        }
    });
    (BTreeMap::from([("SOURCE_PG_DSN".into(), dsn)]), handle)
}

pub fn spec() -> SqlSourceSpec {
    serde_json::from_value(json!({
        "schema":"archway.sql-source/1","engine":"postgres","name":"orders","dsn_env":"SOURCE_PG_DSN",
        "tables":[{"table":"orders","write_disposition":"merge","primary_key":["id"],"cursor_column":"id","exclude_columns":["private_detail"]}]
    })).unwrap()
}
