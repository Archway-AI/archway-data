//! Native read-only PostgreSQL posture probe for `archway-data connect --live-probe`.
//!
//! Mirrors Python `archway_postgres.guard.verify_readonly_posture` +
//! `archway_sync.providers.postgres.live_probe` without shelling out to Python:
//!
//! * Validates the DSN and rejects plaintext (`sslmode=disable`) on non-loopback hosts,
//!   pinning loopback plaintext hosts to their loopback IP so local DNS cannot redirect them.
//! * Enforces `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY`,
//!   `SET default_transaction_read_only = on`, and a bounded `statement_timeout` via
//!   simple query (compatible with PgBouncer / managed poolers).
//! * Audits `pg_is_in_recovery()`, superuser / `pg_write_all_data` role membership, and
//!   per-table `SELECT` plus write (`INSERT`/`UPDATE`/`DELETE`/`TRUNCATE`/column write)
//!   grants in schema `public` for every table declared in `connector.incremental.tables`.
//! * Never echoes DSNs, passwords, hosts, or raw driver diagnostics in error responses.

use std::collections::{BTreeSet, HashMap};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use archway_data_manifest::{ConnectorSpec, urlsplit};
use rustls::RootCertStore;
use serde_json::{Value, json};
use tokio::time::timeout as with_timeout;
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage, SimpleQueryRow};
use tokio_postgres_rustls::MakeRustlsConnect;

const MAX_STATEMENT_TIMEOUT_MS: u64 = 300_000;
const MIN_STATEMENT_TIMEOUT_MS: u64 = 1_000;

const ALLOWED_QUERY_PARAMS: &[&str] = &[
    "sslmode",
    "channel_binding",
    "application_name",
    "target_session_attrs",
    "connect_timeout",
];

const ALLOWED_SSLMODES: &[&str] = &[
    "disable",
    "allow",
    "prefer",
    "require",
    "verify-ca",
    "verify-full",
];

const ALLOWED_TARGET_SESSION_ATTRS: &[&str] = &["read-only", "prefer-standby", "standby"];
const ALLOWED_CHANNEL_BINDING: &[&str] = &["disable", "prefer", "require"];

enum ProbeError {
    InvalidDsn,
    TlsRequired,
    Timeout,
    AuthFailed,
    ConnectFailed,
    SessionNotReadOnly,
    TableMissing,
    SelectPrivilegeMissing,
    InvalidPosture,
    PostureFailed,
}

impl ProbeError {
    fn code(&self) -> &'static str {
        match self {
            ProbeError::InvalidDsn => "invalid_postgres_dsn",
            ProbeError::TlsRequired => "postgres_tls_required",
            ProbeError::Timeout => "postgres_probe_timeout",
            ProbeError::AuthFailed => "postgres_auth_failed",
            ProbeError::ConnectFailed => "postgres_connect_failed",
            ProbeError::SessionNotReadOnly => "session_not_readonly",
            ProbeError::TableMissing => "table_missing",
            ProbeError::SelectPrivilegeMissing => "select_privilege_missing",
            ProbeError::InvalidPosture => "invalid_postgres_posture",
            ProbeError::PostureFailed => "postgres_posture_failed",
        }
    }
}

fn fail(err: ProbeError) -> Value {
    json!({"ok": false, "readonly_verified": false, "error": err.code()})
}

fn is_loopback_config(cfg: &Config) -> bool {
    let hosts_local = cfg.get_hosts().iter().all(|h| match h {
        #[cfg(unix)]
        Host::Unix(_) => true,
        Host::Tcp(name) => {
            name.eq_ignore_ascii_case("localhost")
                || name.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
        }
    });
    let addrs_local = cfg.get_hostaddrs().iter().all(IpAddr::is_loopback);
    hosts_local && addrs_local
}

fn parse_dsn_config(dsn: &str, timeout: Duration) -> Result<Config, ProbeError> {
    if dsn.is_empty()
        || dsn.len() > 16_384
        || dsn.chars().any(|c| c.is_whitespace() || c.is_control())
        || dsn.contains('#')
    {
        return Err(ProbeError::InvalidDsn);
    }
    let split = urlsplit(dsn).map_err(|_| ProbeError::InvalidDsn)?;
    let valid_uri = matches!(split.scheme.as_str(), "postgres" | "postgresql")
        && split.hostname().is_some_and(|h| !h.is_empty())
        && !split.path.trim_matches('/').is_empty()
        && !matches!(split.port(), Ok(Some(0)) | Err(_));
    if !valid_uri {
        return Err(ProbeError::InvalidDsn);
    }

    let (base, query) = dsn.split_once('?').unwrap_or((dsn, ""));
    let mut normalized = base.to_owned();
    let mut seen_sslmode = false;
    let mut first = true;
    for pair in query.split('&').filter(|s| !s.is_empty()) {
        let Some((raw_k, raw_v)) = url::form_urlencoded::parse(pair.as_bytes()).next() else {
            return Err(ProbeError::InvalidDsn);
        };
        let key = raw_k.to_ascii_lowercase();
        let value = raw_v.as_ref();
        if !ALLOWED_QUERY_PARAMS.contains(&key.as_str())
            || value.is_empty()
            || value.len() > 256
            || value.chars().any(char::is_control)
        {
            return Err(ProbeError::InvalidDsn);
        }
        if key == "sslmode" {
            if seen_sslmode || !ALLOWED_SSLMODES.contains(&value) {
                return Err(ProbeError::InvalidDsn);
            }
            seen_sslmode = true;
            normalized.push(if first { '?' } else { '&' });
            first = false;
            // rustls always verifies chain + hostname; map verify-ca/verify-full to require.
            if matches!(value, "verify-ca" | "verify-full") {
                normalized.push_str("sslmode=require");
            } else {
                normalized.push_str(pair);
            }
            continue;
        }
        if key == "target_session_attrs" && !ALLOWED_TARGET_SESSION_ATTRS.contains(&value) {
            return Err(ProbeError::InvalidDsn);
        }
        if key == "channel_binding" && !ALLOWED_CHANNEL_BINDING.contains(&value) {
            return Err(ProbeError::InvalidDsn);
        }
        if key == "connect_timeout" && value.parse::<u64>().is_err() {
            return Err(ProbeError::InvalidDsn);
        }
        normalized.push(if first { '?' } else { '&' });
        first = false;
        normalized.push_str(pair);
    }

    let mut cfg = normalized
        .parse::<Config>()
        .map_err(|_| ProbeError::InvalidDsn)?;
    if cfg.get_hosts().is_empty() {
        for addr in cfg.get_hostaddrs().to_vec() {
            cfg.host(addr.to_string());
        }
    }
    let local = is_loopback_config(&cfg);
    match cfg.get_ssl_mode() {
        SslMode::Disable if !local => return Err(ProbeError::TlsRequired),
        SslMode::Disable => {
            if cfg.get_hostaddrs().is_empty() {
                for host in cfg.get_hosts().to_vec() {
                    if let Host::Tcp(name) = host {
                        let ip = if name.eq_ignore_ascii_case("localhost") {
                            IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
                        } else {
                            name.parse().map_err(|_| ProbeError::TlsRequired)?
                        };
                        cfg.hostaddr(ip);
                    }
                }
            }
        }
        _ => {
            cfg.ssl_mode(SslMode::Require);
        }
    }
    let connect_secs = timeout.as_secs().clamp(1, 60);
    cfg.connect_timeout(Duration::from_secs(connect_secs));
    cfg.application_name("archway-data-connect-probe");
    Ok(cfg)
}

fn classify_pg_err(err: &tokio_postgres::Error) -> ProbeError {
    if let Some(code) = err.code().map(|s| s.code()) {
        if code.starts_with("28") {
            return ProbeError::AuthFailed;
        }
        if code == "57014" || code == "55P03" {
            return ProbeError::Timeout;
        }
        if code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03") {
            return ProbeError::ConnectFailed;
        }
    }
    if err.is_closed() {
        ProbeError::ConnectFailed
    } else {
        ProbeError::PostureFailed
    }
}

fn parse_pg_bool(raw: Option<&str>) -> Option<bool> {
    match raw.map(str::trim) {
        Some("t" | "true" | "TRUE" | "on" | "1") => Some(true),
        Some("f" | "false" | "FALSE" | "off" | "0") => Some(false),
        _ => None,
    }
}

async fn simple_rows(client: &Client, sql: &str) -> Result<Vec<SimpleQueryRow>, ProbeError> {
    let msgs = client
        .simple_query(sql)
        .await
        .map_err(|e| classify_pg_err(&e))?;
    Ok(msgs
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r),
            _ => None,
        })
        .collect())
}

fn configured_tables(conn: &ConnectorSpec) -> Result<BTreeSet<String>, ProbeError> {
    let Some(Value::Array(items)) = conn.incremental.get("tables") else {
        return Err(ProbeError::InvalidPosture);
    };
    let mut out = BTreeSet::new();
    for item in items {
        let Some(name) = item.get("name").and_then(Value::as_str) else {
            return Err(ProbeError::InvalidPosture);
        };
        out.insert(name.to_string());
    }
    if out.is_empty() {
        return Err(ProbeError::InvalidPosture);
    }
    Ok(out)
}

async fn run_audit(
    client: &Client,
    tables: &BTreeSet<String>,
    statement_timeout_ms: u64,
    allow_primary_readonly: bool,
) -> Result<Value, ProbeError> {
    let setup_sql = format!(
        "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY; \
         SET default_transaction_read_only = on; \
         SET statement_timeout = '{statement_timeout_ms}ms';"
    );
    client
        .batch_execute(&setup_sql)
        .await
        .map_err(|e| classify_pg_err(&e))?;

    let posture_rows = simple_rows(
        client,
        "SELECT current_setting('transaction_read_only'), \
                current_setting('default_transaction_read_only'), \
                current_setting('statement_timeout'), \
                pg_catalog.pg_is_in_recovery()::text",
    )
    .await?;
    let Some(posture) = posture_rows.first() else {
        return Err(ProbeError::InvalidPosture);
    };
    let tx_ro = posture.get(0).map(str::trim).unwrap_or("");
    let default_tx_ro = posture.get(1).map(str::trim).unwrap_or("");
    if !tx_ro.eq_ignore_ascii_case("on") || !default_tx_ro.eq_ignore_ascii_case("on") {
        return Err(ProbeError::SessionNotReadOnly);
    }
    let in_recovery = parse_pg_bool(posture.get(3)).ok_or(ProbeError::InvalidPosture)?;

    let role_rows = simple_rows(
        client,
        "SELECT EXISTS ( \
            SELECT 1 FROM pg_catalog.pg_roles r \
            WHERE (r.rolsuper OR r.rolname = 'pg_write_all_data') \
              AND pg_catalog.pg_has_role(current_user, r.oid, 'MEMBER') \
         )::text",
    )
    .await?;
    let elevated_role = role_rows
        .first()
        .and_then(|r| parse_pg_bool(r.get(0)))
        .ok_or(ProbeError::InvalidPosture)?;

    let priv_rows = simple_rows(
        client,
        "SELECT c.relname, \
                pg_catalog.has_table_privilege(current_user, c.oid, 'SELECT')::text, \
                pg_catalog.has_table_privilege(current_user, c.oid, 'INSERT')::text, \
                pg_catalog.has_table_privilege(current_user, c.oid, 'UPDATE')::text, \
                pg_catalog.has_table_privilege(current_user, c.oid, 'DELETE')::text, \
                pg_catalog.has_table_privilege(current_user, c.oid, 'TRUNCATE')::text, \
                pg_catalog.has_any_column_privilege(current_user, c.oid, 'INSERT, UPDATE')::text \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'v', 'm') \
         ORDER BY c.relname",
    )
    .await?;

    let mut found_tables = BTreeSet::new();
    let mut missing_select = false;
    let mut table_write_grants = false;

    for row in &priv_rows {
        let Some(relname) = row.get(0) else {
            continue;
        };
        if !tables.contains(relname) {
            continue;
        }
        found_tables.insert(relname.to_string());
        let can_select = parse_pg_bool(row.get(1)).ok_or(ProbeError::InvalidPosture)?;
        if !can_select {
            missing_select = true;
        }
        for idx in 2..=6 {
            if parse_pg_bool(row.get(idx)).ok_or(ProbeError::InvalidPosture)? {
                table_write_grants = true;
            }
        }
    }

    if found_tables.len() != tables.len() {
        return Err(ProbeError::TableMissing);
    }
    if missing_select {
        return Err(ProbeError::SelectPrivilegeMissing);
    }

    let write_grants_present = elevated_role || table_write_grants;
    let readonly_verified = !write_grants_present && (in_recovery || allow_primary_readonly);

    Ok(json!({
        "ok": true,
        "in_recovery": in_recovery,
        "write_grants_present": write_grants_present,
        "readonly_verified": readonly_verified,
        "verified_table_count": tables.len(),
    }))
}

async fn connect_and_audit(
    cfg: Config,
    tables: BTreeSet<String>,
    statement_timeout_ms: u64,
    allow_primary_readonly: bool,
) -> Result<Value, ProbeError> {
    if cfg.get_ssl_mode() == SslMode::Disable {
        let (client, connection) = cfg.connect(NoTls).await.map_err(|e| classify_pg_err(&e))?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let result = run_audit(
            &client,
            &tables,
            statement_timeout_ms,
            allow_primary_readonly,
        )
        .await;
        drop(client);
        driver.abort();
        result
    } else {
        let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| ProbeError::ConnectFailed)?
        .with_root_certificates(roots)
        .with_no_client_auth();
        let connector = MakeRustlsConnect::new(tls);
        let (client, connection) = cfg
            .connect(connector)
            .await
            .map_err(|e| classify_pg_err(&e))?;
        let driver = tokio::spawn(async move {
            let _ = connection.await;
        });
        let result = run_audit(
            &client,
            &tables,
            statement_timeout_ms,
            allow_primary_readonly,
        )
        .await;
        drop(client);
        driver.abort();
        result
    }
}

/// Run the live read-only PostgreSQL posture probe for `conn`.
pub(crate) async fn probe_postgres(
    conn: &ConnectorSpec,
    env: &HashMap<String, String>,
    timeout: Duration,
) -> Value {
    let dsn = env
        .get("POSTGRES_READONLY_DSN")
        .map(String::as_str)
        .unwrap_or("");
    let cfg = match parse_dsn_config(dsn, timeout) {
        Ok(c) => c,
        Err(err) => return fail(err),
    };
    let tables = match configured_tables(conn) {
        Ok(t) => t,
        Err(err) => return fail(err),
    };
    let allow_primary_readonly = conn
        .incremental
        .get("allow_primary_readonly")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let statement_timeout_ms =
        (timeout.as_millis() as u64).clamp(MIN_STATEMENT_TIMEOUT_MS, MAX_STATEMENT_TIMEOUT_MS);

    match with_timeout(
        timeout,
        connect_and_audit(cfg, tables, statement_timeout_ms, allow_primary_readonly),
    )
    .await
    {
        Ok(Ok(report)) => report,
        Ok(Err(err)) => fail(err),
        Err(_) => fail(ProbeError::Timeout),
    }
}
