use super::{ConnectorLease, LeaseError, LeaseFuture, LeaseStore, duration_ms, validate_ids};
use archway_data_core::{read_regular_file_bounded, refuse_symlink_components};
use chrono::{DateTime, Utc};
use rustls::RootCertStore;
use rustls::pki_types::{CertificateDer, pem::PemObject};
use std::collections::BTreeMap;
use std::collections::hash_map::RandomState;
use std::error::Error;
use std::hash::BuildHasher;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};
use tokio::sync::Mutex;
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Config, NoTls, Row};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Validated connection settings. Neither the DSN nor driver errors are printable.
#[derive(Clone)]
pub struct PostgresControlPlaneSpec {
    config: Config,
    roots: Option<RootCertStore>,
}

impl std::fmt::Debug for PostgresControlPlaneSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresControlPlaneSpec")
            .field(
                "tls_required",
                &(self.config.get_ssl_mode() == SslMode::Require),
            )
            .finish_non_exhaustive()
    }
}

fn load_roots(encoded_path: &str) -> Result<RootCertStore, LeaseError> {
    // Decode only this parameter, leaving other query values to tokio-postgres.
    let mut parts = encoded_path.split('%');
    let mut bytes = parts.next().unwrap_or_default().as_bytes().to_vec();
    for part in parts {
        let (hex, rest) = part.split_at_checked(2).ok_or(LeaseError::InvalidDsn)?;
        if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(LeaseError::InvalidDsn);
        }
        bytes.push(u8::from_str_radix(hex, 16).map_err(|_| LeaseError::InvalidDsn)?);
        bytes.extend_from_slice(rest.as_bytes());
    }
    let path = Path::new(std::str::from_utf8(&bytes).map_err(|_| LeaseError::InvalidDsn)?);
    refuse_symlink_components(path).map_err(|_| LeaseError::InvalidDsn)?;
    // pem_file_iter would reopen the path without O_NOFOLLOW.
    let pem =
        read_regular_file_bounded(path, 4 * 1024 * 1024).map_err(|_| LeaseError::InvalidDsn)?;
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(&pem) {
        roots
            .add(cert.map_err(|_| LeaseError::InvalidDsn)?)
            .map_err(|_| LeaseError::InvalidDsn)?;
    }
    if roots.is_empty() {
        return Err(LeaseError::InvalidDsn);
    }
    Ok(roots)
}

impl PostgresControlPlaneSpec {
    pub fn from_env(name: &str, env: &BTreeMap<String, String>) -> Result<Self, LeaseError> {
        archway_data_core::secrets::validate_env_var_name(name)
            .map_err(|_| LeaseError::MissingDsn)?;
        Self::from_dsn(env.get(name).ok_or(LeaseError::MissingDsn)?)
    }

    /// An explicit sslmode=disable opts in to plaintext on loopback TCP only.
    pub fn from_dsn(dsn: &str) -> Result<Self, LeaseError> {
        if !(dsn.starts_with("postgresql://") || dsn.starts_with("postgres://"))
            || dsn.contains('#')
            || dsn.chars().any(char::is_control)
        {
            return Err(LeaseError::InvalidDsn);
        }
        // tokio-postgres calls verified TLS "require". rustls verifies the CA and hostname.
        let (base, query) = dsn.split_once('?').unwrap_or((dsn, ""));
        let mut root_path = None;
        let mut params = Vec::new();
        for param in query.split('&') {
            if let Some(path) = param.strip_prefix("sslrootcert=") {
                if path.is_empty() || root_path.replace(path).is_some() {
                    return Err(LeaseError::InvalidDsn);
                }
            } else {
                params.push(match param {
                    "sslmode=verify-full" | "sslmode=verify-ca" => "sslmode=require",
                    other => other,
                });
            }
        }
        let mut config: Config = format!("{base}?{}", params.join("&"))
            .parse()
            .map_err(|_| LeaseError::InvalidDsn)?;
        if config.get_hosts().is_empty()
            || config
                .get_hosts()
                .iter()
                .any(|host| !matches!(host, Host::Tcp(_)))
        {
            return Err(LeaseError::InvalidDsn);
        }
        if config.get_ssl_mode() == SslMode::Disable {
            if root_path.is_some() {
                return Err(LeaseError::TlsRequired);
            }
            let mut loopbacks = Vec::new();
            for host in config.get_hosts() {
                let Host::Tcp(host) = host else {
                    return Err(LeaseError::TlsRequired);
                };
                let ip = if host.eq_ignore_ascii_case("localhost") {
                    IpAddr::V4(Ipv4Addr::LOCALHOST)
                } else {
                    host.parse::<IpAddr>()
                        .map_err(|_| LeaseError::TlsRequired)?
                };
                if !ip.is_loopback() {
                    return Err(LeaseError::TlsRequired);
                }
                loopbacks.push(ip);
            }
            if !config.get_hostaddrs().iter().all(IpAddr::is_loopback) {
                return Err(LeaseError::TlsRequired);
            }
            // Pin localhost so the resolver cannot redirect a plaintext connection.
            if config.get_hostaddrs().is_empty() {
                for ip in loopbacks {
                    config.hostaddr(ip);
                }
            }
        } else {
            config.ssl_mode(SslMode::Require);
        }
        config.connect_timeout(Duration::from_secs(10));
        Ok(Self {
            config,
            roots: root_path.map(load_roots).transpose()?,
        })
    }
}

/// All values are bound protocol parameters. The server's clock arbitrates ownership.
/// Explicit release preserves the token. A scheduled row with token zero has never run.
pub struct PostgresLeaseSql;

impl PostgresLeaseSql {
    pub const SCHEMA: &str = "BEGIN;
        SELECT pg_advisory_xact_lock(hashtext('archway_connector_leases'));
        CREATE TABLE IF NOT EXISTS archway_connector_leases (
            merchant_id text NOT NULL, connector_name text NOT NULL,
            owner_id text, acquire_nonce text, acquired_at_utc timestamptz,
            expires_at_utc timestamptz NOT NULL DEFAULT '-infinity',
            fencing_token bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
            next_due_utc timestamptz, PRIMARY KEY (merchant_id, connector_name)
        );
        -- Even a no-op ALTER TABLE takes an ACCESS EXCLUSIVE lock.
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'archway_connector_leases'
                  AND column_name = 'acquire_nonce'
            ) THEN
                ALTER TABLE archway_connector_leases ADD COLUMN IF NOT EXISTS acquire_nonce text;
            END IF;
        END $$;
        CREATE INDEX IF NOT EXISTS archway_connector_leases_due
            ON archway_connector_leases (merchant_id, next_due_utc, connector_name)
            WHERE next_due_utc IS NOT NULL;
        COMMIT";

    pub const ACQUIRE: &str = "INSERT INTO archway_connector_leases AS l
        (merchant_id, connector_name, owner_id, acquired_at_utc, expires_at_utc, fencing_token, acquire_nonce)
        VALUES ($1, $2, $3, now(), now() + $4::bigint * interval '1 millisecond', 1, $5)
        ON CONFLICT (merchant_id, connector_name) DO UPDATE SET
            owner_id = excluded.owner_id, acquired_at_utc = excluded.acquired_at_utc,
            expires_at_utc = excluded.expires_at_utc, fencing_token = l.fencing_token + 1,
            acquire_nonce = $5
        WHERE l.expires_at_utc <= now()
        RETURNING fencing_token, merchant_id, connector_name, owner_id, acquired_at_utc, expires_at_utc";

    // Type the TTL so PostgreSQL accepts the same five bindings as ACQUIRE.
    const ACQUIRED: &str = "SELECT fencing_token, merchant_id, connector_name, owner_id,
            acquired_at_utc, expires_at_utc FROM archway_connector_leases
        WHERE merchant_id = $1 AND connector_name = $2 AND owner_id = $3
          AND $4::bigint > 0 AND acquire_nonce = $5 AND expires_at_utc > now()";

    pub const RENEW: &str = "UPDATE archway_connector_leases
        SET expires_at_utc = now() + $5::bigint * interval '1 millisecond'
        WHERE merchant_id = $1 AND connector_name = $2 AND owner_id = $3
          AND fencing_token = $4 AND expires_at_utc > now()
        RETURNING fencing_token, merchant_id, connector_name, owner_id, acquired_at_utc, expires_at_utc";

    pub const RELEASE: &str = "UPDATE archway_connector_leases SET expires_at_utc = '-infinity'
        WHERE merchant_id = $1 AND connector_name = $2 AND owner_id = $3
          AND fencing_token = $4 AND expires_at_utc > now() RETURNING 1";

    const RELEASED: &str = "SELECT 1 FROM archway_connector_leases
        WHERE merchant_id = $1 AND connector_name = $2 AND owner_id = $3
          AND fencing_token = $4 AND expires_at_utc = '-infinity'::timestamptz";

    pub const SCHEDULE: &str = "INSERT INTO archway_connector_leases
        (merchant_id, connector_name, next_due_utc) VALUES ($1, $2, $3)
        ON CONFLICT (merchant_id, connector_name) DO UPDATE SET next_due_utc = excluded.next_due_utc";

    pub const CLAIM_NEXT_DUE: &str = "WITH due AS MATERIALIZED (
            SELECT merchant_id AS due_merchant, connector_name AS due_connector
            FROM archway_connector_leases
            WHERE merchant_id = $1 AND next_due_utc <= now() AND expires_at_utc <= now()
            ORDER BY next_due_utc, connector_name LIMIT 1 FOR UPDATE SKIP LOCKED
        )
        UPDATE archway_connector_leases AS l SET
        owner_id = $2, acquired_at_utc = now(), expires_at_utc = now() + $3::bigint * interval '1 millisecond',
        fencing_token = fencing_token + 1, acquire_nonce = NULL
        FROM due WHERE l.merchant_id = due.due_merchant AND l.connector_name = due.due_connector
        RETURNING fencing_token, merchant_id, connector_name, owner_id, acquired_at_utc, expires_at_utc";
}

pub struct PostgresLeaseStore {
    spec: PostgresControlPlaneSpec,
    client: Mutex<Arc<Client>>,
}

fn acquire_nonce() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let request = (std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
    let state = RandomState::new();
    let high = state.hash_one((request, 0_u8));
    let low = state.hash_one((request, 1_u8));
    format!("{high:016x}{low:016x}")
}

// Pooler/driver errors can contain DSNs and server-controlled text.
fn pg_error(_: tokio_postgres::Error) -> LeaseError {
    LeaseError::Postgres
}

fn connection_error(err: &tokio_postgres::Error) -> bool {
    err.is_closed()
        || err
            .source()
            .is_some_and(|cause| cause.is::<std::io::Error>())
        || err.code().is_some_and(|code| {
            let state = code.code();
            state.starts_with("08") || matches!(state, "57P01" | "57P02")
        })
}

fn pg_timestamp(row: &Row, column: &str) -> Result<DateTime<Utc>, LeaseError> {
    let value = row.try_get::<_, SystemTime>(column).map_err(pg_error)?;
    let micros = match value.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).ok(),
        Err(e) => i64::try_from(e.duration().as_micros()).ok().map(|us| -us),
    };
    micros
        .and_then(DateTime::from_timestamp_micros)
        .ok_or(LeaseError::InvalidLease)
}

fn decode_row(row: Row) -> Result<ConnectorLease, LeaseError> {
    let token: i64 = row.try_get("fencing_token").map_err(pg_error)?;
    Ok(ConnectorLease {
        merchant_id: row.try_get("merchant_id").map_err(pg_error)?,
        connector_name: row.try_get("connector_name").map_err(pg_error)?,
        owner_id: row.try_get("owner_id").map_err(pg_error)?,
        acquired_at_utc: pg_timestamp(&row, "acquired_at_utc")?,
        expires_at_utc: pg_timestamp(&row, "expires_at_utc")?,
        fencing_token: u64::try_from(token).map_err(|_| LeaseError::InvalidLease)?,
    })
}

impl PostgresLeaseStore {
    pub async fn connect(spec: &PostgresControlPlaneSpec) -> Result<Self, LeaseError> {
        let client = Self::open_client(spec).await?;
        client
            .batch_execute(PostgresLeaseSql::SCHEMA)
            .await
            .map_err(pg_error)?;
        Ok(Self {
            spec: spec.clone(),
            client: Mutex::new(Arc::new(client)),
        })
    }

    async fn open_client(spec: &PostgresControlPlaneSpec) -> Result<Client, LeaseError> {
        let config = &spec.config;
        let client = if config.get_ssl_mode() == SslMode::Disable {
            let (client, connection) = config.connect(NoTls).await.map_err(pg_error)?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
        } else {
            let roots = spec.roots.clone().unwrap_or_else(|| {
                RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned())
            });
            let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(|_| LeaseError::Postgres)?
            .with_root_certificates(roots)
            .with_no_client_auth();
            let (client, connection) = config
                .connect(MakeRustlsConnect::new(tls))
                .await
                .map_err(pg_error)?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
        };
        Ok(client)
    }

    async fn query(
        &self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, LeaseError> {
        let client = self.client.lock().await.clone();
        let attempted = !client.is_closed();
        if attempted {
            let err = match client.query_opt(sql, params).await {
                Ok(row) => return Ok(row),
                Err(err) => err,
            };
            // Replaying a claim after a lost reply could acquire a second row.
            if sql == PostgresLeaseSql::CLAIM_NEXT_DUE || !connection_error(&err) {
                return Err(pg_error(err));
            }
        }
        // Serialize reconnection only. Other callers can reuse the replacement client.
        let replacement = {
            let mut current = self.client.lock().await;
            if Arc::ptr_eq(&client, &current) {
                *current = Arc::new(Self::open_client(&self.spec).await?);
            }
            current.clone()
        };
        let row = replacement.query_opt(sql, params).await.map_err(pg_error)?;
        // Only a lost reply can hide a committed write. A pre-closed client never sent it.
        if attempted && row.is_none() {
            let check = match sql {
                PostgresLeaseSql::ACQUIRE => PostgresLeaseSql::ACQUIRED,
                PostgresLeaseSql::RELEASE => PostgresLeaseSql::RELEASED,
                _ => return Ok(None),
            };
            return replacement.query_opt(check, params).await.map_err(pg_error);
        }
        Ok(row)
    }

    /// Set the due time as the scheduler, independently of lease ownership. Workers
    /// use the fenced renew and release operations. An expired lease on due work can be reclaimed.
    pub async fn schedule(
        &self,
        merchant_id: &str,
        connector_name: &str,
        due: DateTime<Utc>,
    ) -> Result<(), LeaseError> {
        validate_ids(&[merchant_id, connector_name])?;
        self.query(
            PostgresLeaseSql::SCHEDULE,
            &[&merchant_id, &connector_name, &SystemTime::from(due)],
        )
        .await?;
        Ok(())
    }

    /// Claim one due connector from this merchant, passing over rows another claimant holds.
    pub async fn claim_next_due(
        &self,
        merchant_id: &str,
        owner_id: &str,
        ttl: Duration,
    ) -> Result<Option<ConnectorLease>, LeaseError> {
        validate_ids(&[merchant_id, owner_id])?;
        self.query(
            PostgresLeaseSql::CLAIM_NEXT_DUE,
            &[&merchant_id, &owner_id, &duration_ms(ttl)?],
        )
        .await?
        .map(decode_row)
        .transpose()
    }
}

impl LeaseStore for PostgresLeaseStore {
    fn acquire_lease<'a>(
        &'a self,
        merchant_id: &'a str,
        connector_name: &'a str,
        owner_id: &'a str,
        ttl: Duration,
    ) -> LeaseFuture<'a, Option<ConnectorLease>> {
        Box::pin(async move {
            validate_ids(&[merchant_id, connector_name, owner_id])?;
            self.query(
                PostgresLeaseSql::ACQUIRE,
                &[
                    &merchant_id,
                    &connector_name,
                    &owner_id,
                    &duration_ms(ttl)?,
                    &acquire_nonce(),
                ],
            )
            .await?
            .map(decode_row)
            .transpose()
        })
    }

    fn renew_lease<'a>(
        &'a self,
        lease: &'a ConnectorLease,
        ttl: Duration,
    ) -> LeaseFuture<'a, Option<ConnectorLease>> {
        Box::pin(async move {
            let token = lease.sql_token()?;
            self.query(
                PostgresLeaseSql::RENEW,
                &[
                    &lease.merchant_id,
                    &lease.connector_name,
                    &lease.owner_id,
                    &token,
                    &duration_ms(ttl)?,
                ],
            )
            .await?
            .map(decode_row)
            .transpose()
        })
    }

    fn release_lease<'a>(&'a self, lease: &'a ConnectorLease) -> LeaseFuture<'a, bool> {
        Box::pin(async move {
            let token = lease.sql_token()?;
            let released = self
                .query(
                    PostgresLeaseSql::RELEASE,
                    &[
                        &lease.merchant_id,
                        &lease.connector_name,
                        &lease.owner_id,
                        &token,
                    ],
                )
                .await?;
            Ok(released.is_some())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;

    const PEM: &str = include_str!("../../tests/fixtures/ca.pem");

    #[test]
    fn custom_ca_bundle_requires_verified_tls() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        fs::write(root.join("custom ca.pem"), format!("{PEM}\n{PEM}\n")).unwrap();
        let dsn = format!(
            "postgres://127.0.0.1/db?sslrootcert={}/custom%20ca.pem",
            root.display()
        );
        for mode in ["", "&sslmode=require", "&sslmode=verify-full"] {
            let spec = PostgresControlPlaneSpec::from_dsn(&format!("{dsn}{mode}")).unwrap();
            assert_eq!(spec.config.get_ssl_mode(), SslMode::Require);
            assert_eq!(spec.roots.as_ref().unwrap().len(), 2);
            assert!(!format!("{spec:?}").contains("custom"));
        }
        assert!(matches!(
            PostgresControlPlaneSpec::from_dsn(&format!("{dsn}&sslmode=disable")),
            Err(LeaseError::TlsRequired)
        ));
        assert!(matches!(
            PostgresControlPlaneSpec::from_dsn(&format!("{dsn}&sslrootcert=other")),
            Err(LeaseError::InvalidDsn)
        ));
    }

    #[test]
    fn invalid_ca_never_falls_back_to_default_trust() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let path = root.join("ca.pem");
        let dsn = format!("postgres://127.0.0.1/db?sslrootcert={}", path.display());
        let check = || {
            assert!(matches!(
                PostgresControlPlaneSpec::from_dsn(&dsn),
                Err(LeaseError::InvalidDsn)
            ))
        };
        check();
        for pem in [
            "",
            "invalid",
            "-----BEGIN CERTIFICATE-----\n",
            "-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----",
        ] {
            fs::write(&path, pem).unwrap();
            check();
        }
        fs::rename(&path, root.join("real.pem")).unwrap();
        fs::write(root.join("real.pem"), PEM).unwrap();
        symlink(root.join("real.pem"), path).unwrap();
        check();
    }
}
