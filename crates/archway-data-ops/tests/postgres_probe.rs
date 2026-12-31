//! Loopback PostgreSQL wire-protocol integration tests for the native read-only
//! posture probe in `archway-data-ops`.

mod common;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use archway_data_manifest::{canonical_connector_scope, load_manifest};
use archway_data_ops::{ConnectOptions, connect_check};
use common::*;
use serde_json::{Value, json};

const SECRET_PW: &str = "pg_probe_secret_password_99182";

#[derive(Clone)]
struct MockPgProfile {
    tx_ro: &'static str,
    default_tx_ro: &'static str,
    in_recovery: &'static str,
    elevated_role: &'static str,
    table_rows: Vec<(
        &'static str,
        &'static str,
        &'static str,
        &'static str,
        &'static str,
        &'static str,
        &'static str,
    )>,
    auth_error: bool,
}

impl Default for MockPgProfile {
    fn default() -> Self {
        Self {
            tx_ro: "on",
            default_tx_ro: "on",
            in_recovery: "true",
            elevated_role: "false",
            table_rows: vec![(
                "orders", "true", "false", "false", "false", "false", "false",
            )],
            auth_error: false,
        }
    }
}

fn read_body(stream: &mut TcpStream) -> Vec<u8> {
    let mut len = [0u8; 4];
    stream.read_exact(&mut len).unwrap();
    let mut buf = vec![0u8; u32::from_be_bytes(len) as usize - 4];
    stream.read_exact(&mut buf).unwrap();
    buf
}

fn send_frame(stream: &mut TcpStream, kind: u8, payload: &[u8]) {
    let mut frame = vec![kind];
    frame.extend_from_slice(&(payload.len() as u32 + 4).to_be_bytes());
    frame.extend_from_slice(payload);
    let _ = stream.write_all(&frame);
}

fn send_rows(stream: &mut TcpStream, width: u16, rows: &[Vec<&str>]) {
    let mut fields = width.to_be_bytes().to_vec();
    for _ in 0..width {
        fields.extend_from_slice(b"col\0");
        fields.extend_from_slice(&[0; 6]);
        fields.extend_from_slice(&25u32.to_be_bytes());
        fields.extend_from_slice(&[255, 255, 255, 255, 255, 255, 0, 0]);
    }
    send_frame(stream, b'T', &fields);
    for row in rows {
        let mut buf = width.to_be_bytes().to_vec();
        for col in row {
            buf.extend_from_slice(&(col.len() as u32).to_be_bytes());
            buf.extend_from_slice(col.as_bytes());
        }
        send_frame(stream, b'D', &buf);
    }
    send_frame(stream, b'C', b"SELECT\0");
}

fn spawn_mock_pg(profile: MockPgProfile) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let _startup = read_body(&mut stream);
        if profile.auth_error {
            let msg = format!("SERROR\0C28P01\0Mpassword authentication failed {SECRET_PW}\0\0");
            send_frame(&mut stream, b'E', msg.as_bytes());
            return;
        }
        // AuthenticationOk + ReadyForQuery
        send_frame(&mut stream, b'R', &0u32.to_be_bytes());
        send_frame(&mut stream, b'Z', b"I");
        loop {
            let mut kind = [0u8; 1];
            if stream.read_exact(&mut kind).is_err() {
                break;
            }
            let payload = read_body(&mut stream);
            match kind[0] {
                b'Q' => {
                    let sql = String::from_utf8_lossy(&payload);
                    let sql = sql.trim_end_matches('\0');
                    if sql.starts_with("SET SESSION CHARACTERISTICS") {
                        assert!(sql.contains("default_transaction_read_only = on"));
                        assert!(sql.contains("statement_timeout"));
                        send_frame(&mut stream, b'C', b"SET\0");
                        send_frame(&mut stream, b'C', b"SET\0");
                        send_frame(&mut stream, b'C', b"SET\0");
                    } else if sql.contains("pg_is_in_recovery") {
                        send_rows(
                            &mut stream,
                            4,
                            &[vec![
                                profile.tx_ro,
                                profile.default_tx_ro,
                                "5s",
                                profile.in_recovery,
                            ]],
                        );
                    } else if sql.contains("pg_write_all_data") {
                        send_rows(&mut stream, 1, &[vec![profile.elevated_role]]);
                    } else if sql.contains("has_table_privilege") {
                        let rows: Vec<Vec<&str>> = profile
                            .table_rows
                            .iter()
                            .map(|r| vec![r.0, r.1, r.2, r.3, r.4, r.5, r.6])
                            .collect();
                        send_rows(&mut stream, 7, &rows);
                    } else {
                        send_frame(&mut stream, b'C', b"OK\0");
                    }
                    send_frame(&mut stream, b'Z', b"I");
                }
                b'X' => break,
                _ => break,
            }
        }
    });
    port
}

fn pg_connector(allow_primary_readonly: bool, tables: &[&str]) -> Value {
    let (pipeline, dataset) =
        canonical_connector_scope("postgres", MERCHANT, "example-pg", None).unwrap();
    let table_objs: Vec<Value> = tables
        .iter()
        .map(|t| json!({"name": t, "primary_key": ["id"], "mode": "replace"}))
        .collect();
    json!({
        "name": "pg_app",
        "provider": "postgres",
        "consumer_id": MERCHANT,
        "account_id": "example-pg",
        "pipeline_name": pipeline,
        "dataset_name": dataset.unwrap(),
        "database_filename": "pg_app_raw.duckdb",
        "required_env": ["POSTGRES_READONLY_DSN"],
        "schedule": {"interval_seconds": 900},
        "incremental": {
            "allow_primary_readonly": allow_primary_readonly,
            "tables": table_objs
        }
    })
}

fn live_opts(require_readonly: bool) -> ConnectOptions {
    ConnectOptions {
        live_probe: true,
        require_readonly,
        timeout_seconds: 5.0,
        connectors: None,
    }
}

#[tokio::test]
async fn postgres_replica_readonly_role_verifies() {
    let port = spawn_mock_pg(MockPgProfile::default());
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![pg_connector(false, &["orders"])],
        json!({}),
    ))
    .unwrap();
    let dsn = format!("postgresql://ro_user:{SECRET_PW}@127.0.0.1:{port}/app?sslmode=disable");
    let report = connect_check(
        &manifest,
        &env(&[("POSTGRES_READONLY_DSN", &dsn)]),
        &live_opts(true),
    )
    .await
    .unwrap();
    assert_eq!(report.status, "ok", "{:?}", report.to_value());
    assert_eq!(report.exit_code(), 0);
    let probe = &report.connector("pg_app").unwrap()["probe"];
    assert_eq!(probe["ok"], json!(true));
    assert_eq!(probe["in_recovery"], json!(true));
    assert_eq!(probe["write_grants_present"], json!(false));
    assert_eq!(probe["readonly_verified"], json!(true));
    assert_eq!(probe["verified_table_count"], json!(1));
}

#[tokio::test]
async fn postgres_primary_requires_explicit_allow_primary_readonly() {
    let profile = MockPgProfile {
        in_recovery: "false",
        ..MockPgProfile::default()
    };
    let port1 = spawn_mock_pg(profile.clone());
    let (_tmp, root) = temp_root();
    let manifest_strict = load_manifest(&write_manifest(
        &root,
        vec![pg_connector(false, &["orders"])],
        json!({}),
    ))
    .unwrap();
    let dsn1 = format!("postgresql://ro_user:{SECRET_PW}@127.0.0.1:{port1}/app?sslmode=disable");
    let strict = connect_check(
        &manifest_strict,
        &env(&[("POSTGRES_READONLY_DSN", &dsn1)]),
        &live_opts(true),
    )
    .await
    .unwrap();
    assert_eq!(strict.status, "readonly_scope_violation");
    assert_eq!(strict.exit_code(), 2);
    assert_eq!(
        strict.connector("pg_app").unwrap()["probe"]["readonly_verified"],
        json!(false)
    );

    let port2 = spawn_mock_pg(profile);
    let manifest_allowed = load_manifest(&write_manifest(
        &root,
        vec![pg_connector(true, &["orders"])],
        json!({}),
    ))
    .unwrap();
    let dsn2 = format!("postgresql://ro_user:{SECRET_PW}@127.0.0.1:{port2}/app?sslmode=disable");
    let allowed = connect_check(
        &manifest_allowed,
        &env(&[("POSTGRES_READONLY_DSN", &dsn2)]),
        &live_opts(true),
    )
    .await
    .unwrap();
    assert_eq!(allowed.status, "ok", "{:?}", allowed.to_value());
    assert_eq!(
        allowed.connector("pg_app").unwrap()["probe"]["readonly_verified"],
        json!(true)
    );
}

#[tokio::test]
async fn postgres_write_grants_or_superuser_violates_require_readonly() {
    for profile in [
        MockPgProfile {
            elevated_role: "true",
            ..MockPgProfile::default()
        },
        MockPgProfile {
            table_rows: vec![("orders", "true", "true", "false", "false", "false", "false")],
            ..MockPgProfile::default()
        },
    ] {
        let port = spawn_mock_pg(profile);
        let (_tmp, root) = temp_root();
        let manifest = load_manifest(&write_manifest(
            &root,
            vec![pg_connector(true, &["orders"])],
            json!({}),
        ))
        .unwrap();
        let dsn = format!("postgresql://rw_user:{SECRET_PW}@127.0.0.1:{port}/app?sslmode=disable");
        let report = connect_check(
            &manifest,
            &env(&[("POSTGRES_READONLY_DSN", &dsn)]),
            &live_opts(true),
        )
        .await
        .unwrap();
        assert_eq!(report.status, "readonly_scope_violation");
        assert_eq!(report.exit_code(), 2);
        let probe = &report.connector("pg_app").unwrap()["probe"];
        assert_eq!(probe["write_grants_present"], json!(true));
        assert_eq!(probe["readonly_verified"], json!(false));
    }
}

#[tokio::test]
async fn postgres_missing_table_missing_select_tls_and_auth_fail_closed_without_secret_leak() {
    let (_tmp, root) = temp_root();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![pg_connector(false, &["orders"])],
        json!({}),
    ))
    .unwrap();

    // Plaintext on non-loopback host is refused offline before any TCP connect.
    let remote_plain =
        format!("postgresql://ro_user:{SECRET_PW}@db.example.invalid:5432/app?sslmode=disable");
    let tls_report = connect_check(
        &manifest,
        &env(&[("POSTGRES_READONLY_DSN", &remote_plain)]),
        &live_opts(true),
    )
    .await
    .unwrap();
    assert_eq!(tls_report.status, "probe_failed");
    assert_eq!(
        tls_report.connector("pg_app").unwrap()["probe"]["error"],
        json!("postgres_tls_required")
    );
    assert!(!tls_report.to_value().to_string().contains(SECRET_PW));

    // Missing table fails closed.
    let port_missing = spawn_mock_pg(MockPgProfile {
        table_rows: vec![],
        ..MockPgProfile::default()
    });
    let dsn_missing =
        format!("postgresql://ro_user:{SECRET_PW}@127.0.0.1:{port_missing}/app?sslmode=disable");
    let missing = connect_check(
        &manifest,
        &env(&[("POSTGRES_READONLY_DSN", &dsn_missing)]),
        &live_opts(true),
    )
    .await
    .unwrap();
    assert_eq!(missing.status, "probe_failed");
    assert_eq!(
        missing.connector("pg_app").unwrap()["probe"]["error"],
        json!("table_missing")
    );

    // Missing SELECT grant fails closed.
    let port_nosel = spawn_mock_pg(MockPgProfile {
        table_rows: vec![(
            "orders", "false", "false", "false", "false", "false", "false",
        )],
        ..MockPgProfile::default()
    });
    let dsn_nosel =
        format!("postgresql://ro_user:{SECRET_PW}@127.0.0.1:{port_nosel}/app?sslmode=disable");
    let nosel = connect_check(
        &manifest,
        &env(&[("POSTGRES_READONLY_DSN", &dsn_nosel)]),
        &live_opts(true),
    )
    .await
    .unwrap();
    assert_eq!(nosel.status, "probe_failed");
    assert_eq!(
        nosel.connector("pg_app").unwrap()["probe"]["error"],
        json!("select_privilege_missing")
    );

    // Auth error containing password never echoes secret.
    let port_auth = spawn_mock_pg(MockPgProfile {
        auth_error: true,
        ..MockPgProfile::default()
    });
    let dsn_auth =
        format!("postgresql://ro_user:{SECRET_PW}@127.0.0.1:{port_auth}/app?sslmode=disable");
    let auth = connect_check(
        &manifest,
        &env(&[("POSTGRES_READONLY_DSN", &dsn_auth)]),
        &live_opts(true),
    )
    .await
    .unwrap();
    assert_eq!(auth.status, "probe_failed");
    assert_eq!(
        auth.connector("pg_app").unwrap()["probe"]["error"],
        json!("postgres_auth_failed")
    );
    assert!(!auth.to_value().to_string().contains(SECRET_PW));
}
