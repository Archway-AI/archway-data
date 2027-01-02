//! Route local publishes and attach per-target live transports.
use std::collections::BTreeMap;
use std::path::Path;

use archway_data_core::secret_variants;
use archway_data_destinations::{
    DestinationBackend, DestinationError, DestinationPublishReceipt, DestinationPublishRequest,
    DestinationRouter, DuckLakeDestination, PostPublishVerification, TransportError,
    postgres::validate_postgres_dsn,
};
use archway_data_lakehouse::{
    HttpOptions, PublishJournal, RemoteIcebergBackend, RemoteIcebergCredentials,
};
use archway_data_manifest::{DestinationSpec, StoreManifest};
use archway_data_transports::{
    LiveClickHouseTransport, LiveParquetObjectTransport, LivePostgresDuckLakeCatalog,
    LivePostgresTransport, LiveSnowflakeTransport, PostgresLiveConfig,
};
use serde_json::Value;

use super::Seams;
use super::recovery::{private_dir, publish_journal_path, transport_error};

#[cfg(test)]
fn http_options(seams: Seams<'_>) -> HttpOptions {
    use std::time::Duration;
    HttpOptions {
        allow_insecure_loopback_for_tests: seams.allow_insecure_loopback_for_tests,
        timeout: Duration::from_secs(30),
        connect_timeout: Duration::from_secs(5),
        ..HttpOptions::default()
    }
}

#[cfg(not(test))]
fn http_options((): Seams<'_>) -> HttpOptions {
    HttpOptions::default()
}

#[cfg(test)]
fn bigquery_transport(
    credentials: Value,
    seams: Seams<'_>,
) -> Result<archway_data_transports::LiveBigQueryTransport, TransportError> {
    let mut builder = archway_data_transports::LiveBigQueryTransport::builder(credentials)
        .allow_insecure_loopback_for_tests(seams.allow_insecure_loopback_for_tests);
    if let Some(origin) = &seams.bigquery_api_base {
        builder = builder.api_base(origin.clone());
    }
    if let Some(uri) = &seams.bigquery_token_uri {
        builder = builder.token_uri(uri.clone());
    }
    builder.build()
}

#[cfg(not(test))]
fn bigquery_transport(
    credentials: Value,
    (): Seams<'_>,
) -> Result<archway_data_transports::LiveBigQueryTransport, TransportError> {
    archway_data_transports::LiveBigQueryTransport::new(credentials)
}

/// Publish through the backend `spec` routes to. `evidence` receives what the attempt
/// verifiably left visible, also after a failure.
pub(super) fn publish_routed(
    mut router: DestinationRouter,
    spec: &DestinationSpec,
    request: &DestinationPublishRequest,
    evidence: &mut Option<PostPublishVerification>,
) -> Result<DestinationPublishReceipt, DestinationError> {
    let mut destination = router.route(spec)?;
    let result = destination.publish(request);
    *evidence = destination.post_publish_verification();
    result
}

/// Secret values inside a remote Iceberg credential document (with encoded variants), so
/// every error is scrubbed of them even before the backend has parsed the document.
pub(super) fn remote_iceberg_secrets(
    spec: &DestinationSpec,
    scoped: &BTreeMap<String, String>,
) -> Vec<String> {
    let DestinationSpec::Iceberg { credential_env, .. } = spec else {
        return Vec::new();
    };
    if !RemoteIcebergBackend::handles(spec) {
        return Vec::new();
    }
    scoped
        .get(credential_env)
        .and_then(|raw| serde_json::from_str::<RemoteIcebergCredentials>(raw).ok())
        .map(|creds| {
            creds
                .secret_values()
                .iter()
                .flat_map(|v| secret_variants(v))
                .collect()
        })
        .unwrap_or_default()
}

/// A non-empty scoped credential value. Absent / empty values attach no transport, so the
/// router reports `MissingEnv` (exit 3) exactly as without `--live`.
fn credential<'a>(scoped: &'a BTreeMap<String, String>, name: &str) -> Option<&'a str> {
    scoped
        .get(name)
        .map(String::as_str)
        .filter(|v| !v.is_empty())
}

pub(super) fn publish_live(
    manifest: &StoreManifest,
    spec: &DestinationSpec,
    scoped: &BTreeMap<String, String>,
    mut router: DestinationRouter,
    request: &DestinationPublishRequest,
    seams: Seams<'_>,
    evidence: &mut Option<PostPublishVerification>,
) -> Result<DestinationPublishReceipt, DestinationError> {
    #[cfg(test)]
    if let (DestinationSpec::Postgres { .. }, Some(pg)) = (spec, &seams.postgres_transport) {
        router = router.with_postgres_transport(Box::new(pg.clone()));
        return publish_routed(router, spec, request, evidence);
    }
    match spec {
        DestinationSpec::ClickHouse(_) => {
            let client = LiveClickHouseTransport::new().map_err(transport_error("clickhouse"))?;
            router = router.with_clickhouse_transport(Box::new(client));
        }
        DestinationSpec::Snowflake(_) => {
            let client = LiveSnowflakeTransport::new().map_err(transport_error("snowflake"))?;
            router = router.with_snowflake_transport(Box::new(client));
        }
        DestinationSpec::ParquetLake(_) => {
            router =
                router.with_parquet_lake_transport(Box::new(LiveParquetObjectTransport::new()));
        }
        DestinationSpec::Postgres { dsn_env, .. }
        | DestinationSpec::DuckLake {
            catalog_dsn_env: dsn_env,
            ..
        } => {
            if let Some(mut dsn) = credential(scoped, dsn_env) {
                let catalog = matches!(spec, DestinationSpec::DuckLake { .. });
                if catalog {
                    let lake = DuckLakeDestination::from_spec(spec, scoped)?;
                    if !lake.uses_postgres_catalog() {
                        return publish_routed(router, spec, request, evidence);
                    }
                    archway_data_core::refuse_symlink_components(lake.data_root()?)?;
                    dsn = dsn.trim();
                }
                // A malformed DSN is invalid configuration (exit 2), never a connect failure.
                validate_postgres_dsn(dsn_env, dsn)?;
                // So are query options the driver rejects (`sslmode=invalid`,
                // `connect_timeout=abc`) and TLS policy violations, all checked offline.
                let pg_cfg = PostgresLiveConfig::default();
                LivePostgresTransport::validate_dsn(dsn, &pg_cfg).map_err(|msg| {
                    DestinationError::InvalidConfig(format!("environment variable {dsn_env} {msg}"))
                })?;
                router = if catalog {
                    let transport = LivePostgresDuckLakeCatalog::connect(dsn, pg_cfg)
                        .map_err(transport_error("connect_catalog"))?;
                    router.with_ducklake_catalog_transport(Box::new(transport))
                } else {
                    let transport = LivePostgresTransport::connect(dsn, pg_cfg)
                        .map_err(transport_error("connect"))?;
                    router.with_postgres_transport(Box::new(transport))
                };
            }
        }
        DestinationSpec::BigQuery { credential_env, .. } => {
            if let Some(raw) = credential(scoped, credential_env) {
                let invalid = |detail: &str| {
                    DestinationError::InvalidConfig(format!(
                        "environment variable {credential_env} {detail}"
                    ))
                };
                let credentials = serde_json::from_str::<Value>(raw)
                    .map_err(|_| invalid("is not a valid JSON credential document"))?;
                // Building the transport only parses the credential document (no network),
                // so a rejection here is a configuration error, not a transport failure.
                let transport = bigquery_transport(credentials, seams).map_err(|e| {
                    invalid(&format!(
                        "was rejected as a BigQuery credential ({})",
                        e.code
                    ))
                })?;
                let staging = private_dir(
                    &manifest.work_root,
                    &[Path::new("staging"), Path::new("bigquery")],
                )?;
                router = router
                    .with_bigquery_transport(Box::new(transport))
                    .with_bigquery_staging_root(staging);
            }
        }
        DestinationSpec::Iceberg {
            catalog_uri,
            warehouse,
            credential_env,
        } if RemoteIcebergBackend::handles(spec) => {
            if credential(scoped, credential_env).is_none() {
                return Err(DestinationError::MissingEnv(credential_env.clone()));
            }
            let journal_path =
                publish_journal_path(manifest, &request.connector_name, catalog_uri, warehouse)?;
            let journal = PublishJournal::open(&journal_path)
                .map_err(|e| e.into_destination_error(&request.publish_id))?;
            let mut backend =
                RemoteIcebergBackend::from_spec(spec, scoped, http_options(seams), journal)?;
            let result = backend.publish(request);
            *evidence = backend.post_publish_verification();
            return result;
        }
        DestinationSpec::DuckDb { .. } | DestinationSpec::Iceberg { .. } => {}
    }
    publish_routed(router, spec, request, evidence)
}
