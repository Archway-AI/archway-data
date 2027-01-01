//! Synchronous, single-session PostgreSQL transport. Transactions are owned by
//! the destination. The connection is never replaced mid-transaction.
use crate::block_on;
use archway_data_destinations::{
    PostgresOp, PostgresStatement, PostgresTransport, RowBatch, TransportError as Error,
    TransportErrorCode as Code,
    postgres::{JOURNAL_TABLE, JournalEntry, validate_postgres_dsn},
};
use bytes::Bytes;
use futures_util::SinkExt;
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use std::{collections::BTreeSet, future::poll_fn, net::IpAddr, time::Duration};
use tokio::{task::JoinHandle, time::timeout};
use tokio_postgres::{
    Client, Config, SimpleQueryMessage, SimpleQueryRow,
    config::{Host, SslMode},
};
use tokio_postgres_rustls::MakeRustlsConnect;

type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug)]
pub struct PostgresLiveConfig {
    pub allow_insecure_non_loopback: bool,
    pub connect_timeout: Duration,
    pub statement_timeout: Duration,
    /// Additional trusted root certificates in PEM format, alongside WebPKI roots.
    pub root_ca_pem: Option<Vec<u8>>,
    /// Configure the session after connecting for poolers that reject startup options.
    pub statement_timeout_via_set: bool,
}

impl Default for PostgresLiveConfig {
    fn default() -> Self {
        Self {
            allow_insecure_non_loopback: false,
            connect_timeout: Duration::from_secs(15),
            statement_timeout: Duration::from_secs(120),
            root_ca_pem: None,
            statement_timeout_via_set: false,
        }
    }
}

pub(crate) fn classify(err: tokio_postgres::Error) -> Error {
    let state = err.code().map(|s| s.code()).unwrap_or_default();
    Error::new(match state {
        "42501" => Code::PermissionDenied,
        "42P01" | "3F000" => Code::TableNotFound,
        "57014" | "55P03" => Code::Timeout,
        "42P07" | "42710" => Code::ConstraintViolation,
        s if s.starts_with("28") => Code::AuthFailed,
        s if s.starts_with("23") => Code::ConstraintViolation,
        "57P01" | "57P02" | "57P03" => Code::ConnectionFailed,
        s if s.starts_with("08") || err.is_closed() => Code::ConnectionFailed,
        _ => Code::TransportFailed,
    })
}

fn invalid() -> Error {
    Error::new(Code::InvalidResponse)
}

fn trusted_roots(pem: Option<&[u8]>) -> Result<RootCertStore> {
    let mut roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(bundle) = pem {
        let initial = roots.len();
        for cert in CertificateDer::pem_slice_iter(bundle) {
            let der = cert.map_err(|_| Error::new(Code::ConnectionFailed))?;
            roots
                .add(der)
                .map_err(|_| Error::new(Code::ConnectionFailed))?;
        }
        if roots.len() == initial {
            return Err(Error::new(Code::ConnectionFailed));
        }
    }
    Ok(roots)
}

fn connection_config(dsn: &str, limits: &PostgresLiveConfig) -> Result<Config> {
    validate_postgres_dsn("POSTGRES_DSN", dsn).map_err(|_| Error::new(Code::ConnectionFailed))?;
    // tokio-postgres only understands require. Rustls always verifies both
    // chain and hostname, including for verify-ca and require.
    let (base, query) = dsn.split_once('?').unwrap_or((dsn, ""));
    let mut normalized = base.to_owned();
    let mut mode_seen = false;
    for (index, pair) in query.split('&').filter(|s| !s.is_empty()).enumerate() {
        let (key, value) = url::form_urlencoded::parse(pair.as_bytes())
            .next()
            .ok_or_else(invalid)?;
        normalized.push(if index == 0 { '?' } else { '&' });
        if key == "sslmode" {
            if mode_seen {
                return Err(Error::new(Code::PermissionDenied));
            }
            mode_seen = true;
            if matches!(value.as_ref(), "verify-ca" | "verify-full") {
                normalized.push_str("sslmode=require");
                continue;
            }
        }
        normalized.push_str(pair);
    }
    let mut cfg = normalized
        .parse::<Config>()
        .map_err(|_| Error::new(Code::ConnectionFailed))?;
    // With hostaddr alone, give rustls an IP identity to verify.
    if cfg.get_hosts().is_empty() {
        for address in cfg.get_hostaddrs().to_vec() {
            cfg.host(address.to_string());
        }
    }
    let local = cfg.get_hosts().iter().all(|h| match h {
        #[cfg(unix)]
        Host::Unix(_) => true,
        Host::Tcp(name) => {
            name.eq_ignore_ascii_case("localhost")
                || name.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
        }
    }) && cfg.get_hostaddrs().iter().all(IpAddr::is_loopback);
    match cfg.get_ssl_mode() {
        SslMode::Disable if !local && !limits.allow_insecure_non_loopback => {
            return Err(Error::new(Code::PermissionDenied));
        }
        SslMode::Disable => {
            // Never let local DNS settings route an exempt plaintext
            // connection to another machine.
            if local && cfg.get_hostaddrs().is_empty() {
                for host in cfg.get_hosts().to_vec() {
                    if let Host::Tcp(name) = host {
                        let address = if name.eq_ignore_ascii_case("localhost") {
                            IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
                        } else {
                            name.parse()
                                .map_err(|_| Error::new(Code::PermissionDenied))?
                        };
                        cfg.hostaddr(address);
                    }
                }
            }
        }
        _ => {
            cfg.ssl_mode(SslMode::Require);
        }
    }
    let ms = limits.statement_timeout.as_millis();
    if !(1..=i32::MAX as u128).contains(&ms)
        || limits.connect_timeout.is_zero()
        || limits.connect_timeout.as_millis() > i32::MAX as u128
    {
        return Err(Error::new(Code::Timeout));
    }
    if !limits.statement_timeout_via_set {
        let options = format!(
            "{} -c statement_timeout={ms} -c standard_conforming_strings=on",
            cfg.get_options().unwrap_or_default()
        );
        cfg.options(&options);
    }
    cfg.connect_timeout(limits.connect_timeout);
    Ok(cfg)
}

pub struct LivePostgresTransport {
    pub(crate) client: Client,
    driver: JoinHandle<()>,
    limit: Duration,
}

impl Drop for LivePostgresTransport {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

impl LivePostgresTransport {
    /// Check the DSN and its query options against the same parsing and TLS
    /// policy `connect` applies, without any network I/O. The error is a
    /// closed static message that never echoes DSN or password text, so an
    /// invalid configuration can be reported apart from a failed connection.
    pub fn validate_dsn(
        dsn: &str,
        limits: &PostgresLiveConfig,
    ) -> std::result::Result<(), &'static str> {
        connection_config(dsn, limits)
            .map(drop)
            .map_err(|err| match err.code {
                Code::PermissionDenied => {
                    "is a Postgres DSN whose sslmode or host violates the TLS policy"
                }
                Code::Timeout => "cannot be used with the configured Postgres timeouts",
                _ => "is a Postgres DSN with invalid or unsupported connection options",
            })
    }

    pub fn connect(dsn: &str, limits: PostgresLiveConfig) -> Result<Self> {
        let cfg = connection_config(dsn, &limits)?;
        let roots = trusted_roots(limits.root_ca_pem.as_deref())?;
        let tls = rustls::ClientConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_safe_default_protocol_versions()
        .map_err(|_| Error::new(Code::ConnectionFailed))?
        .with_root_certificates(roots)
        .with_no_client_auth();
        block_on(async move {
            let (client, mut connection) = timeout(
                limits.connect_timeout,
                cfg.connect(MakeRustlsConnect::new(tls)),
            )
            .await
            .map_err(|_| Error::new(Code::Timeout))?
            .map_err(|err| {
                if err.code().is_some() {
                    classify(err)
                } else {
                    Error::new(Code::ConnectionFailed)
                }
            })?;
            // Consume notices directly so server-controlled diagnostics are
            // discarded instead of emitted by the driver's default logger.
            let driver = tokio::spawn(async move {
                while let Some(Ok(_)) = poll_fn(|cx| connection.poll_message(cx)).await {}
            });
            let transport = Self {
                client,
                driver,
                limit: limits.statement_timeout,
            };
            if limits.statement_timeout_via_set {
                let sql = format!(
                    "SET statement_timeout = {}; SET standard_conforming_strings = on",
                    transport.limit.as_millis()
                );
                timeout(transport.limit, transport.client.batch_execute(&sql))
                    .await
                    .map_err(|_| Error::new(Code::Timeout))?
                    .map_err(classify)?;
            }
            Ok(transport)
        })
    }

    pub(crate) fn run<T: Send>(&self, op: impl Future<Output = Result<T>> + Send) -> Result<T> {
        block_on(async {
            timeout(self.limit, op).await.map_err(|_| {
                // A dropped future need not cancel the server's statement.
                // Close this session rather than enqueue more work on it.
                self.driver.abort();
                Error::new(Code::Timeout)
            })?
        })
    }

    fn rows(&self, sql: &str) -> Result<Vec<SimpleQueryRow>> {
        self.run(async {
            let messages = self.client.simple_query(sql).await.map_err(classify)?;
            Ok(messages
                .into_iter()
                .filter_map(|message| match message {
                    SimpleQueryMessage::Row(row) => Some(row),
                    _ => None,
                })
                .collect())
        })
    }

    /// Stream one batch using PostgreSQL CSV semantics. A missing value is
    /// unquoted and empty, whereas even the empty string is double quoted.
    pub fn copy_csv_batch(
        &mut self,
        schema: &str,
        table: &str,
        columns: &[String],
        rows: &RowBatch,
    ) -> Result<u64> {
        if columns.is_empty() || rows.0.iter().any(|r| r.len() != columns.len()) {
            return Err(Error::new(Code::ConstraintViolation));
        }
        let names = columns
            .iter()
            .map(|s| ident(s))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "COPY {}.{} ({names}) FROM STDIN (FORMAT CSV)",
            ident(schema),
            ident(table)
        );
        self.run(async {
            const CHUNK: usize = 64 * 1024;
            let sink = self
                .client
                .copy_in::<_, Bytes>(&sql)
                .await
                .map_err(classify)?;
            tokio::pin!(sink);
            let mut buf = Vec::with_capacity(CHUNK);
            for row in &rows.0 {
                for (i, value) in row.iter().enumerate() {
                    if i != 0 {
                        buf.push(b',');
                    }
                    if let Some(value) = value {
                        buf.push(b'"');
                        for byte in value.bytes() {
                            if byte == b'"' {
                                buf.push(byte);
                            }
                            buf.push(byte);
                            if buf.len() >= CHUNK {
                                sink.as_mut()
                                    .feed(Bytes::from(std::mem::replace(
                                        &mut buf,
                                        Vec::with_capacity(CHUNK),
                                    )))
                                    .await
                                    .map_err(classify)?;
                            }
                        }
                        buf.push(b'"');
                    }
                }
                buf.push(b'\n');
                if buf.len() >= CHUNK {
                    sink.as_mut()
                        .feed(Bytes::from(std::mem::replace(
                            &mut buf,
                            Vec::with_capacity(CHUNK),
                        )))
                        .await
                        .map_err(classify)?;
                }
            }
            if !buf.is_empty() {
                sink.as_mut()
                    .feed(Bytes::from(buf))
                    .await
                    .map_err(classify)?;
            }
            let count = sink.as_mut().finish().await.map_err(classify)?;
            if count != rows.0.len() as u64 {
                return Err(invalid());
            }
            Ok(count)
        })
    }
}

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
fn literal(s: &str) -> String {
    format!("E'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}
fn field(row: &SimpleQueryRow, i: usize) -> Result<String> {
    row.try_get(i)
        .map_err(classify)?
        .map(str::to_owned)
        .ok_or_else(invalid)
}

impl PostgresTransport for LivePostgresTransport {
    fn execute_batch(&mut self, statements: &[PostgresStatement]) -> Result<()> {
        for stmt in statements {
            if let PostgresOp::Insert {
                schema,
                table,
                columns,
                rows,
            } = &stmt.op
            {
                self.copy_csv_batch(schema, table, columns, rows)?;
            } else {
                self.run(async { self.client.batch_execute(&stmt.sql).await.map_err(classify) })?;
            }
        }
        Ok(())
    }

    fn table_row_count(&mut self, schema: &str, table: &str) -> Result<u64> {
        let rows = self.rows(&format!(
            "SELECT count(*) FROM {}.{}",
            ident(schema),
            ident(table)
        ))?;
        let [row] = rows.as_slice() else {
            return Err(invalid());
        };
        field(row, 0)?.parse().map_err(|_| invalid())
    }

    fn list_tables(&mut self, schema: &str) -> Result<BTreeSet<String>> {
        let sql = format!(
            "SELECT c.relname FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
             WHERE n.nspname={} AND c.relkind IN ('r','p','f')",
            literal(schema)
        );
        self.rows(&sql)?.iter().map(|row| field(row, 0)).collect()
    }

    fn table_columns(&mut self, schema: &str, table: &str) -> Result<Vec<(String, String)>> {
        let sql = format!(
            "SELECT a.attname, pg_catalog.format_type(a.atttypid,a.atttypmod)
            FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid=a.attrelid
            JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname={} AND c.relname={} AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum",
            literal(schema), literal(table)
        );
        self.rows(&sql)?
            .iter()
            .map(|row| Ok((field(row, 0)?, field(row, 1)?)))
            .collect()
    }

    fn journal_entry(&mut self, schema: &str, publish_id: &str) -> Result<Option<JournalEntry>> {
        let rows = self.rows(&format!(
            "SELECT request_fingerprint, outcome::text FROM {}.{} WHERE publish_id={}",
            ident(schema),
            ident(JOURNAL_TABLE),
            literal(publish_id)
        ))?;
        match rows.as_slice() {
            [] => Ok(None),
            [row] => Ok(Some(JournalEntry {
                request_fingerprint: row.try_get(0).map_err(classify)?.map(str::to_owned),
                outcome: row.try_get(1).map_err(classify)?.map(str::to_owned),
            })),
            _ => Err(invalid()),
        }
    }

    fn stale_compat_views(
        &mut self,
        query: &PostgresStatement,
    ) -> Result<Vec<(String, Option<String>)>> {
        if !matches!(query.op, PostgresOp::FindStaleCompatViews { .. }) {
            return Err(invalid());
        }
        self.rows(&query.sql)?
            .iter()
            .map(|row| {
                let parent = row.try_get(1).map_err(classify)?.map(str::to_owned);
                Ok((field(row, 0)?, parent))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extra_roots_extend_webpki_and_reject_invalid_bundles() {
        let pem = b"-----BEGIN CERTIFICATE-----
MIIBYjCCAQigAwIBAgIUY19nq5WxghY6mLI1MDOR6wvzzVcwCgYIKoZIzj0EAwIw
FzEVMBMGA1UEAwwMdGVzdC5pbnZhbGlkMB4XDTI2MTIyOTA3MjkwNVoXDTM2MTIy
NjA3MjkwNVowFzEVMBMGA1UEAwwMdGVzdC5pbnZhbGlkMFkwEwYHKoZIzj0CAQYI
KoZIzj0DAQcDQgAE1KLtR8YS73EoBUN/yR7HrcuEl7qASD3U/fW23DIo4eoPhWq4
4WxZaObWsESCH9n74zP9Sxos2V7E2aGk9YMa0qMyMDAwHQYDVR0OBBYEFD1q0Hx5
JzZtoznY7Y3oC6nUg4dgMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSAAw
RQIgXSY6AzzSpzoAv20E1dHHS2bFig5uP6SbfRBij3acTTUCIQDlbUyDtSXGE3XN
9StSey454Xck0M2YqQ8D3aJELW7nqw==
-----END CERTIFICATE-----";
        let roots = trusted_roots(Some(pem)).unwrap();
        assert_eq!(roots.len(), webpki_roots::TLS_SERVER_ROOTS.len() + 1);
        assert!(trusted_roots(Some(b"")).is_err());
        assert!(trusted_roots(Some(&pem[..100])).is_err());
    }

    #[test]
    fn requires_tls_unless_plaintext_is_explicit_and_permitted() {
        for suffix in [
            "",
            "?sslmode=prefer",
            "?sslmode=require",
            "?sslmode=verify-ca",
            "?sslmode=verify-full",
        ] {
            let cfg = connection_config(
                &format!("postgres://db.invalid/db{suffix}"),
                &Default::default(),
            )
            .unwrap();
            assert_eq!(cfg.get_ssl_mode(), SslMode::Require);
        }
        for host in ["localhost", "[::1]", "127.0.0.1", "%2Ftmp"] {
            let cfg = connection_config(
                &format!("postgres://{host}/db?sslmode=disable"),
                &Default::default(),
            )
            .unwrap();
            assert_eq!(cfg.get_ssl_mode(), SslMode::Disable);
        }
        let limits = PostgresLiveConfig {
            allow_insecure_non_loopback: true,
            ..Default::default()
        };
        let cfg = connection_config("postgres://db.invalid/db?sslmode=disable", &limits).unwrap();
        assert_eq!(cfg.get_ssl_mode(), SslMode::Disable);
    }

    #[test]
    fn validate_dsn_rejects_bad_options_offline_without_echoing_them() {
        let limits = PostgresLiveConfig::default();
        let password = "pw-validate-dsn-fixture";
        for dsn in [
            "postgres://127.0.0.1/db?sslmode=require",
            "postgres://db.invalid/db?sslmode=verify-full",
            "postgres://localhost/db?sslmode=disable&connect_timeout=5",
        ] {
            assert_eq!(LivePostgresTransport::validate_dsn(dsn, &limits), Ok(()));
        }
        for query in [
            "sslmode=invalid",
            "connect_timeout=abc",
            "sslmode=require&sslmode=disable",
        ] {
            let dsn = format!("postgres://u:{password}@127.0.0.1:1/db?{query}");
            let msg = LivePostgresTransport::validate_dsn(&dsn, &limits).unwrap_err();
            assert!(!msg.contains(password) && !msg.contains(query), "{msg}");
        }
        let plaintext = format!("postgres://u:{password}@db.invalid/db?sslmode=disable");
        assert!(LivePostgresTransport::validate_dsn(&plaintext, &limits).is_err());
        let zero = PostgresLiveConfig {
            connect_timeout: Duration::ZERO,
            ..Default::default()
        };
        assert!(LivePostgresTransport::validate_dsn("postgres://127.0.0.1/db", &zero).is_err());
    }
}
