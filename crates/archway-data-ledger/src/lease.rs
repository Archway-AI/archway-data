//! Connector ownership is scoped to (merchant, connector). A release expires the row,
//! preserving its fencing token across reacquisition, including by the same owner.

mod postgres;
pub use postgres::{PostgresControlPlaneSpec, PostgresLeaseSql, PostgresLeaseStore};

use crate::{LedgerError, SyncLedger};
use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// A holder must present both its owner ID and token when renewing or releasing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectorLease {
    pub merchant_id: String,
    pub connector_name: String,
    pub owner_id: String,
    pub acquired_at_utc: DateTime<Utc>,
    pub expires_at_utc: DateTime<Utc>,
    pub fencing_token: u64,
}

impl ConnectorLease {
    fn sql_token(&self) -> Result<i64, LeaseError> {
        i64::try_from(self.fencing_token).map_err(|_| LeaseError::InvalidLease)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LeaseError {
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    #[error("invalid control-plane DSN")]
    InvalidDsn,
    #[error("control-plane DSN environment variable is invalid or missing")]
    MissingDsn,
    #[error("plaintext control-plane connections require a loopback TCP host")]
    TlsRequired,
    #[error("PostgreSQL lease operation failed")]
    Postgres,
    #[error(
        "lease duration must be a positive number of milliseconds within the supported timestamp range"
    )]
    InvalidDuration,
    #[error("invalid connector lease identifier")]
    InvalidIdentifier,
    #[error("invalid stored lease")]
    InvalidLease,
    #[error("lease worker stopped")]
    WorkerStopped,
}

/// A lease operation can be driven through a runtime-selected `dyn LeaseStore`.
pub type LeaseFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, LeaseError>> + Send + 'a>>;

/// Contention and lost ownership return None (or false for release). Both backends
/// timestamp lease decisions at the store, inside the write operation. Use a Tokio runtime.
pub trait LeaseStore: Send + Sync {
    fn acquire_lease<'a>(
        &'a self,
        merchant_id: &'a str,
        connector_name: &'a str,
        owner_id: &'a str,
        ttl: Duration,
    ) -> LeaseFuture<'a, Option<ConnectorLease>>;

    fn renew_lease<'a>(
        &'a self,
        lease: &'a ConnectorLease,
        ttl: Duration,
    ) -> LeaseFuture<'a, Option<ConnectorLease>>;

    fn release_lease<'a>(&'a self, lease: &'a ConnectorLease) -> LeaseFuture<'a, bool>;
}

/// Open the lease backend selected by this manifest. A configured PostgreSQL
/// control plane must be reachable before the caller can claim work.
pub async fn open_lease_store(
    manifest: &archway_data_manifest::StoreManifest,
    env: &BTreeMap<String, String>,
) -> Result<Box<dyn LeaseStore>, LeaseError> {
    if let Some(name) = &manifest.ledger_dsn_env {
        let spec = PostgresControlPlaneSpec::from_env(name, env)?;
        return Ok(Box::new(PostgresLeaseStore::connect(&spec).await?));
    }
    let state_root = manifest.state_root.clone();
    let ledger = tokio::task::spawn_blocking(move || SyncLedger::open(state_root))
        .await
        .map_err(|_| LeaseError::WorkerStopped)??;
    Ok(Box::new(SqliteLeaseStore { ledger }))
}

fn duration_ms(ttl: Duration) -> Result<i64, LeaseError> {
    let ms = i64::try_from(ttl.as_millis()).map_err(|_| LeaseError::InvalidDuration)?;
    let end = Utc::now().timestamp_millis().checked_add(ms);
    if ms == 0
        || end
            .and_then(DateTime::<Utc>::from_timestamp_millis)
            .is_none()
    {
        return Err(LeaseError::InvalidDuration);
    }
    Ok(ms)
}

fn validate_ids(ids: &[&str]) -> Result<(), LeaseError> {
    if ids.iter().any(|id| id.is_empty() || id.contains('\0')) {
        return Err(LeaseError::InvalidIdentifier);
    }
    Ok(())
}

const SQLITE_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS connector_leases (
    merchant_id TEXT NOT NULL, connector_name TEXT NOT NULL, owner_id TEXT NOT NULL,
    acquired_at_utc INTEGER NOT NULL, expires_at_utc INTEGER NOT NULL,
    fencing_token INTEGER NOT NULL CHECK (fencing_token > 0),
    PRIMARY KEY (merchant_id, connector_name)
)";

const SQLITE_ACQUIRE: &str = "INSERT INTO connector_leases
    (merchant_id, connector_name, owner_id, acquired_at_utc, expires_at_utc, fencing_token)
    VALUES (?1, ?2, ?3, ?4, ?5, 1)
    ON CONFLICT(merchant_id, connector_name) DO UPDATE SET
       owner_id = excluded.owner_id, acquired_at_utc = excluded.acquired_at_utc,
       expires_at_utc = excluded.expires_at_utc, fencing_token = fencing_token + 1
    WHERE expires_at_utc <= excluded.acquired_at_utc RETURNING fencing_token";

const SQLITE_RENEW: &str = "UPDATE connector_leases SET expires_at_utc = ?1
    WHERE merchant_id = ?2 AND connector_name = ?3 AND owner_id = ?4
      AND fencing_token = ?5 AND expires_at_utc > ?6 RETURNING acquired_at_utc";

const SQLITE_RELEASE: &str = "UPDATE connector_leases SET expires_at_utc = 0
    WHERE merchant_id = ?2 AND connector_name = ?3 AND owner_id = ?4
      AND fencing_token = ?5 AND expires_at_utc > ?1";

/// Uses the ledger's existing sidecar lock, BEGIN IMMEDIATE and read-only checks.
/// Constructing the store leaves the Python v2 schema untouched.
#[derive(Clone)]
pub struct SqliteLeaseStore {
    ledger: SyncLedger,
}

impl SqliteLeaseStore {
    pub fn new(ledger: &SyncLedger) -> Self {
        Self {
            ledger: ledger.clone(),
        }
    }

    async fn write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, LedgerError> + Send + 'static,
    ) -> Result<T, LeaseError> {
        let ledger = self.ledger.clone();
        tokio::task::spawn_blocking(move || {
            ledger.write_txn(|con| {
                con.execute_batch(SQLITE_SCHEMA)?;
                f(con)
            })
        })
        .await
        .map_err(|_| LeaseError::WorkerStopped)?
        .map_err(Into::into)
    }
}

fn sqlite_timestamp(ms: i64) -> Result<DateTime<Utc>, LedgerError> {
    DateTime::from_timestamp_millis(ms)
        .ok_or_else(|| LedgerError::Integrity("invalid lease timestamp".into()))
}

fn sqlite_window(ms: i64) -> Result<(DateTime<Utc>, DateTime<Utc>), LedgerError> {
    let now = Utc::now().timestamp_millis();
    let end = now
        .checked_add(ms)
        .ok_or_else(|| LedgerError::InvalidArgument("lease duration overflow".into()))?;
    Ok((sqlite_timestamp(now)?, sqlite_timestamp(end)?))
}

impl LeaseStore for SqliteLeaseStore {
    fn acquire_lease<'a>(
        &'a self,
        merchant_id: &'a str,
        connector_name: &'a str,
        owner_id: &'a str,
        ttl: Duration,
    ) -> LeaseFuture<'a, Option<ConnectorLease>> {
        Box::pin(async move {
            validate_ids(&[merchant_id, connector_name, owner_id])?;
            let ms = duration_ms(ttl)?;
            let merchant_id = merchant_id.to_owned();
            let connector_name = connector_name.to_owned();
            let owner_id = owner_id.to_owned();
            self.write(move |con| {
                let (acquired_at_utc, expires_at_utc) = sqlite_window(ms)?;
                let token = con
                    .query_row(
                        SQLITE_ACQUIRE,
                        params![
                            merchant_id,
                            connector_name,
                            owner_id,
                            acquired_at_utc.timestamp_millis(),
                            expires_at_utc.timestamp_millis()
                        ],
                        |r| {
                            let value = r.get::<_, i64>(0)?;
                            u64::try_from(value)
                                .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, value))
                        },
                    )
                    .optional()?;
                Ok(token.map(|fencing_token| ConnectorLease {
                    merchant_id,
                    connector_name,
                    owner_id,
                    acquired_at_utc,
                    expires_at_utc,
                    fencing_token,
                }))
            })
            .await
        })
    }

    fn renew_lease<'a>(
        &'a self,
        lease: &'a ConnectorLease,
        ttl: Duration,
    ) -> LeaseFuture<'a, Option<ConnectorLease>> {
        Box::pin(async move {
            let ms = duration_ms(ttl)?;
            let token = lease.sql_token()?;
            let lease = lease.clone();
            self.write(move |con| {
                let (now, expires_at_utc) = sqlite_window(ms)?;
                let acquired = con
                    .query_row(
                        SQLITE_RENEW,
                        params![
                            expires_at_utc.timestamp_millis(),
                            lease.merchant_id,
                            lease.connector_name,
                            lease.owner_id,
                            token,
                            now.timestamp_millis()
                        ],
                        |r| r.get::<_, i64>(0),
                    )
                    .optional()?;
                acquired
                    .map(|a| {
                        Ok(ConnectorLease {
                            acquired_at_utc: sqlite_timestamp(a)?,
                            expires_at_utc,
                            ..lease
                        })
                    })
                    .transpose()
            })
            .await
        })
    }

    fn release_lease<'a>(&'a self, lease: &'a ConnectorLease) -> LeaseFuture<'a, bool> {
        Box::pin(async move {
            let token = lease.sql_token()?;
            let lease = lease.clone();
            self.write(move |con| {
                let now = Utc::now().timestamp_millis();
                let count = con.execute(
                    SQLITE_RELEASE,
                    params![
                        now,
                        lease.merchant_id,
                        lease.connector_name,
                        lease.owner_id,
                        token
                    ],
                )?;
                Ok(count == 1)
            })
            .await
        })
    }
}
