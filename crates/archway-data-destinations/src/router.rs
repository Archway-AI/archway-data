//! Dispatch a manifest [`DestinationSpec`] to its backend, with no silent fallbacks.
//!
//! * Every kind maps to exactly one backend; a backend that cannot publish in this process
//!   (no transport, object-store storage, remote catalog) reports
//!   [`DestinationCapability::PreflightOnly`] and its `publish` fails closed. The router
//!   never substitutes another destination.
//! * Credentials come only from the scoped environment map given to the router.
//! * [`RoutedDestination`] scrubs every error of the destination's secret values (and
//!   their JSON / URL-encoded variants, plus a DSN's password component).

use std::collections::BTreeMap;

use archway_data_manifest::DestinationSpec;

use crate::bigquery::{BigQueryDestination, BigQueryTransport};
use crate::duckdb_native::DuckDbDestination;
use crate::ducklake::DuckLakeDestination;
use crate::error::Result;
use crate::iceberg::IcebergParquetDestination;
use crate::postgres::{PostgresDestination, PostgresTransport, dsn_secrets};
use crate::{
    ClickHouseConfig, ClickHouseDestination, ClickHouseTransport, DestinationBackend,
    DestinationCapability, DestinationPublishReceipt, DestinationPublishRequest,
    DuckLakeCatalogTransport, ParquetLakeConfig, ParquetLakeDestination, ParquetObjectTransport,
    SharedTransport, SnowflakeConfig, SnowflakeDestination, SnowflakeTransport, share,
};

/// Compatibility input for callers that construct transport configs directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExtendedDestinationSpec {
    Manifest(DestinationSpec),
    ClickHouse(ClickHouseConfig),
    Snowflake(SnowflakeConfig),
    ParquetLake(ParquetLakeConfig),
}

impl ExtendedDestinationSpec {
    fn as_manifest(&self) -> std::borrow::Cow<'_, DestinationSpec> {
        use std::borrow::Cow;
        match self {
            Self::Manifest(spec) => Cow::Borrowed(spec),
            Self::ClickHouse(c) => Cow::Owned(DestinationSpec::ClickHouse(c.clone())),
            Self::Snowflake(c) => Cow::Owned(DestinationSpec::Snowflake(c.clone())),
            Self::ParquetLake(c) => Cow::Owned(DestinationSpec::ParquetLake(c.clone())),
        }
    }
}

/// Routes destination specs to backends.
pub struct DestinationRouter {
    env: BTreeMap<String, String>,
    clickhouse: Option<SharedTransport<dyn ClickHouseTransport>>,
    snowflake: Option<SharedTransport<dyn SnowflakeTransport>>,
    parquet_lake: Option<SharedTransport<dyn ParquetObjectTransport>>,
    ducklake: Option<SharedTransport<dyn DuckLakeCatalogTransport>>,
    postgres: Option<Box<dyn PostgresTransport>>,
    bigquery: Option<Box<dyn BigQueryTransport>>,
    bigquery_staging_root: Option<std::path::PathBuf>,
    pub(crate) last_verification: Option<crate::PostPublishVerification>,
}

impl std::fmt::Debug for DestinationRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DestinationRouter")
            .field("env_names", &self.env.keys().collect::<Vec<_>>())
            .field("postgres_transport", &self.postgres.is_some())
            .field("bigquery_transport", &self.bigquery.is_some())
            .finish()
    }
}

impl DestinationRouter {
    /// Router over a scoped environment (name → value). The process environment is never read.
    pub fn new(env: BTreeMap<String, String>) -> Self {
        DestinationRouter {
            env,
            clickhouse: None,
            snowflake: None,
            parquet_lake: None,
            ducklake: None,
            postgres: None,
            bigquery: None,
            bigquery_staging_root: None,
            last_verification: None,
        }
    }

    #[must_use]
    pub fn with_clickhouse_transport(mut self, transport: Box<dyn ClickHouseTransport>) -> Self {
        self.clickhouse = Some(share(transport));
        self
    }

    #[must_use]
    pub fn with_snowflake_transport(mut self, transport: Box<dyn SnowflakeTransport>) -> Self {
        self.snowflake = Some(share(transport));
        self
    }

    #[must_use]
    pub fn with_parquet_lake_transport(
        mut self,
        transport: Box<dyn ParquetObjectTransport>,
    ) -> Self {
        self.parquet_lake = Some(share(transport));
        self
    }

    #[must_use]
    pub fn with_ducklake_catalog_transport(
        mut self,
        transport: Box<dyn DuckLakeCatalogTransport>,
    ) -> Self {
        self.ducklake = Some(share(transport));
        self
    }

    pub(crate) fn extended_secrets(&self, spec: &ExtendedDestinationSpec) -> Vec<String> {
        self.secrets_for(&spec.as_manifest())
    }

    /// Route a legacy extended spec through the same validation and scrubbing path.
    pub fn route_extended(&mut self, spec: &ExtendedDestinationSpec) -> Result<RoutedDestination> {
        self.route(&spec.as_manifest())
    }

    /// Provide the Postgres transport (consumed by the next Postgres route).
    #[must_use]
    pub fn with_postgres_transport(mut self, transport: Box<dyn PostgresTransport>) -> Self {
        self.postgres = Some(transport);
        self
    }

    /// Provide the BigQuery transport (consumed by the next BigQuery route).
    #[must_use]
    pub fn with_bigquery_transport(mut self, transport: Box<dyn BigQueryTransport>) -> Self {
        self.bigquery = Some(transport);
        self
    }

    /// Stage BigQuery Parquet files under `root`.
    #[must_use]
    pub fn with_bigquery_staging_root(mut self, root: impl Into<std::path::PathBuf>) -> Self {
        self.bigquery_staging_root = Some(root.into());
        self
    }

    /// Secret values referenced by `spec`, with encoded variants.
    pub fn secrets_for(&self, spec: &DestinationSpec) -> Vec<String> {
        let mut out = Vec::new();
        for name in spec.secret_env_names() {
            if let Some(value) = self.env.get(name).filter(|v| !v.is_empty()) {
                if matches!(
                    spec,
                    DestinationSpec::Postgres { .. } | DestinationSpec::DuckLake { .. }
                ) {
                    out.extend(dsn_secrets(value));
                } else {
                    out.extend(crate::util::credential_secrets(std::iter::once(value)));
                }
            }
        }
        out.sort();
        out.dedup();
        out
    }

    /// Build the backend for `spec`.
    pub fn route(&mut self, spec: &DestinationSpec) -> Result<RoutedDestination> {
        let secrets = self.secrets_for(spec);
        let backend: Result<Box<dyn DestinationBackend + Send>> = match spec {
            DestinationSpec::ClickHouse(config) => ClickHouseDestination::from_shared(
                config.clone(),
                &self.env,
                self.clickhouse.clone(),
            )
            .map(|b| Box::new(b) as _),
            DestinationSpec::Snowflake(config) => {
                SnowflakeDestination::from_shared(config.clone(), &self.env, self.snowflake.clone())
                    .map(|b| Box::new(b) as _)
            }
            DestinationSpec::ParquetLake(config) => ParquetLakeDestination::from_shared(
                config.clone(),
                &self.env,
                self.parquet_lake.clone(),
            )
            .map(|b| Box::new(b) as _),
            DestinationSpec::DuckDb { .. } => {
                DuckDbDestination::from_spec(spec).map(|b| Box::new(b) as _)
            }
            DestinationSpec::Iceberg { .. } => {
                IcebergParquetDestination::from_spec(spec, &self.env).map(|b| Box::new(b) as _)
            }
            DestinationSpec::DuckLake { .. } => DuckLakeDestination::from_spec(spec, &self.env)
                .map(|b| {
                    let b = match &self.ducklake {
                        Some(client) => b.with_shared_catalog_transport(client.clone()),
                        None => b,
                    };
                    Box::new(b) as _
                }),
            DestinationSpec::Postgres { .. } => {
                PostgresDestination::from_spec(spec, &self.env, self.postgres.take())
                    .map(|b| Box::new(b) as _)
            }
            DestinationSpec::BigQuery { .. } => {
                BigQueryDestination::from_spec(spec, &self.env, self.bigquery.take()).map(|b| {
                    let b = match &self.bigquery_staging_root {
                        Some(root) => b.with_staging_root(root.clone()),
                        None => b,
                    };
                    Box::new(b) as _
                })
            }
        };
        let backend = backend.map_err(|e| e.scrub(&secrets))?;
        Ok(RoutedDestination { backend, secrets })
    }
}

/// A routed backend whose errors are always scrubbed of the destination's secrets.
pub struct RoutedDestination {
    backend: Box<dyn DestinationBackend + Send>,
    secrets: Vec<String>,
}

impl std::fmt::Debug for RoutedDestination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoutedDestination")
            .field("kind", &self.backend.kind())
            .field("capability", &self.backend.capability())
            .finish()
    }
}

impl DestinationBackend for RoutedDestination {
    fn kind(&self) -> &'static str {
        self.backend.kind()
    }

    fn capability(&self) -> DestinationCapability {
        self.backend.capability()
    }

    fn preflight(&self) -> Result<()> {
        self.backend.preflight().map_err(|e| e.scrub(&self.secrets))
    }

    fn publish(
        &mut self,
        request: &DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt> {
        let secrets = &self.secrets;
        self.backend.publish(request).map_err(|e| e.scrub(secrets))
    }

    fn post_publish_verification(&self) -> Option<crate::PostPublishVerification> {
        let mut verification = self.backend.post_publish_verification()?;
        verification.scrub(&self.secrets);
        Some(verification)
    }
}
