use super::{ConnectorLease, LeaseError, LeaseFuture, LeaseStore, duration_ms, validate_ids};
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::{Client, Config, NoTls, Row};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Validated connection settings. Neither the DSN nor driver errors are printable.
pub struct PostgresControlPlaneSpec {
    config: Config,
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
        let normalized = dsn.split_once('?').map(|(base, query)| {
            let query = query
                .split('&')
                .map(|p| match p {
                    "sslmode=verify-full" | "sslmode=verify-ca" => "sslmode=require",
                    other => other,
                })
                .collect::<Vec<_>>()
                .join("&");
            format!("{base}?{query}")
        });
        let mut config: Config = normalized
            .as_deref()
            .unwrap_or(dsn)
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
        Ok(Self { config })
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
            owner_id text, acquired_at_utc timestamptz,
            expires_at_utc timestamptz NOT NULL DEFAULT '-infinity',
            fencing_token bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
            next_due_utc timestamptz, PRIMARY KEY (merchant_id, connector_name)
        );
        CREATE INDEX IF NOT EXISTS archway_connector_leases_due
            ON archway_connector_leases (merchant_id, next_due_utc, connector_name)
            WHERE next_due_utc IS NOT NULL;
        COMMIT";

    pub const ACQUIRE: &str = "INSERT INTO archway_connector_leases AS l
        (merchant_id, connector_name, owner_id, acquired_at_utc, expires_at_utc, fencing_token)
        VALUES ($1, $2, $3, now(), now() + $4::bigint * interval '1 millisecond', 1)
        ON CONFLICT (merchant_id, connector_name) DO UPDATE SET
            owner_id = excluded.owner_id, acquired_at_utc = excluded.acquired_at_utc,
            expires_at_utc = excluded.expires_at_utc, fencing_token = l.fencing_token + 1
        WHERE l.expires_at_utc <= now()
        RETURNING fencing_token, merchant_id, connector_name, owner_id, acquired_at_utc, expires_at_utc";

    pub const RENEW: &str = "UPDATE archway_connector_leases
        SET expires_at_utc = now() + $5::bigint * interval '1 millisecond'
        WHERE merchant_id = $1 AND connector_name = $2 AND owner_id = $3
          AND fencing_token = $4 AND expires_at_utc > now()
        RETURNING fencing_token, merchant_id, connector_name, owner_id, acquired_at_utc, expires_at_utc";

    pub const RELEASE: &str = "UPDATE archway_connector_leases SET expires_at_utc = '-infinity'
        WHERE merchant_id = $1 AND connector_name = $2 AND owner_id = $3
          AND fencing_token = $4 AND expires_at_utc > now()";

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
        fencing_token = fencing_token + 1
        FROM due WHERE l.merchant_id = due.due_merchant AND l.connector_name = due.due_connector
        RETURNING fencing_token, merchant_id, connector_name, owner_id, acquired_at_utc, expires_at_utc";
}

pub struct PostgresLeaseStore {
    client: Client,
}

// Pooler/driver errors can contain DSNs and server-controlled text.
fn pg_error(_: tokio_postgres::Error) -> LeaseError {
    LeaseError::Postgres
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
        let config = &spec.config;
        let client = if config.get_ssl_mode() == SslMode::Disable {
            let (client, connection) = config.connect(NoTls).await.map_err(pg_error)?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
        } else {
            let roots =
                rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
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
        client
            .batch_execute(PostgresLeaseSql::SCHEMA)
            .await
            .map_err(pg_error)?;
        Ok(Self { client })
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
        self.client
            .execute(
                PostgresLeaseSql::SCHEDULE,
                &[&merchant_id, &connector_name, &SystemTime::from(due)],
            )
            .await
            .map_err(pg_error)?;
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
        self.client
            .query_opt(
                PostgresLeaseSql::CLAIM_NEXT_DUE,
                &[&merchant_id, &owner_id, &duration_ms(ttl)?],
            )
            .await
            .map_err(pg_error)?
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
            self.client
                .query_opt(
                    PostgresLeaseSql::ACQUIRE,
                    &[&merchant_id, &connector_name, &owner_id, &duration_ms(ttl)?],
                )
                .await
                .map_err(pg_error)?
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
            self.client
                .query_opt(
                    PostgresLeaseSql::RENEW,
                    &[
                        &lease.merchant_id,
                        &lease.connector_name,
                        &lease.owner_id,
                        &token,
                        &duration_ms(ttl)?,
                    ],
                )
                .await
                .map_err(pg_error)?
                .map(decode_row)
                .transpose()
        })
    }

    fn release_lease<'a>(&'a self, lease: &'a ConnectorLease) -> LeaseFuture<'a, bool> {
        Box::pin(async move {
            let token = lease.sql_token()?;
            let n = self
                .client
                .execute(
                    PostgresLeaseSql::RELEASE,
                    &[
                        &lease.merchant_id,
                        &lease.connector_name,
                        &lease.owner_id,
                        &token,
                    ],
                )
                .await
                .map_err(pg_error)?;
            Ok(n == 1)
        })
    }
}
