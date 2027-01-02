//! `archway-data publish`: copy one connector's local DuckDB into its manifest destination
//! and print the `archway.destination-publish/1` receipt.
//!
//! Without `--live` only local destinations publish (DuckDB, `file://` Iceberg, SQLite-catalog
//! DuckLake and local Parquet). Each auto-publish target opts into network access separately.
//! Remote Iceberg keeps a durable `0600` journal under `state_root/publish-journals/`.
//!
//! Exit codes: `0` published, `1` publish / transport / commit-uncertain / conflict / parity /
//! I/O failure, `2` invalid input / configuration / symlink / unsupported input, `3` missing
//! credentials or a destination whose transport is not available in this process.

mod adapters;
mod capabilities;
mod recovery;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use archway_data_core::scrub_str;
use archway_data_destinations::{
    AutoPublishReport, DestinationPublishRequest, PublishTarget, is_valid_publish_id,
    publish_to_targets,
};
use archway_data_manifest::{ConnectorSpec, DestinationSpec, StoreManifest};
use archway_data_ops::NativeSpec;
use serde_json::{Value, json};

use self::capabilities::{AutoPublisher, ScopedDestination};
use self::recovery::verify_generation;
use crate::util::{CliError, collect_secrets, json_line};

pub struct PublishArgs {
    pub connector: String,
    pub source_db: Option<PathBuf>,
    pub publish_id: Option<String>,
    /// Attach the network transports for remote destinations.
    pub live: bool,
    pub apply_compat_views: bool,
    /// Publish a `rest_source` raw database that differs from its recorded generation.
    pub allow_unverified_generation: bool,
}

/// Test-only endpoint overrides so the live paths can run against loopback mock servers.
/// Release builds have no such seam: every endpoint comes from the manifest or the
/// credential document and must be `https://`.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct LiveTestOverrides {
    pub bigquery_api_base: Option<String>,
    pub bigquery_token_uri: Option<String>,
    pub allow_insecure_loopback_for_tests: bool,
    /// Live PostgreSQL publishes go to this simulator instead of a network connection.
    pub postgres_transport: Option<archway_data_destinations::InMemoryPostgresTransport>,
}

#[cfg(test)]
type Seams<'a> = &'a LiveTestOverrides;
#[cfg(not(test))]
type Seams<'a> = ();

/// The local DuckDB layout a connector's data lives in: its own DuckDB destination, else the
/// manifest default if that is DuckDB, else the default `duckdb` / `analytics` subdirectories.
fn local_layout<'a>(
    manifest: &'a StoreManifest,
    connector: &'a ConnectorSpec,
) -> (&'a str, &'a str) {
    match (&connector.destination, &manifest.destination) {
        (
            DestinationSpec::DuckDb {
                raw_subdir,
                analytics_subdir,
            },
            _,
        )
        | (
            _,
            DestinationSpec::DuckDb {
                raw_subdir,
                analytics_subdir,
            },
        ) => (raw_subdir, analytics_subdir),
        _ => ("duckdb", "analytics"),
    }
}

fn is_regular_file(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_file())
}

fn source_paths(manifest: &StoreManifest, connector: &ConnectorSpec) -> (PathBuf, Option<PathBuf>) {
    let (raw_subdir, analytics_subdir) = local_layout(manifest, connector);
    let raw = manifest
        .work_root
        .join(raw_subdir)
        .join(&connector.database_filename);
    let analytics = connector.transform.as_ref().map(|t| {
        manifest
            .work_root
            .join(analytics_subdir)
            .join(&t.analytics_database_filename)
    });
    (raw, analytics)
}

/// Default source: the connector's analytics database when a transform is configured and the
/// file exists, else its raw DuckDB under `work_root`. Never guesses beyond these two paths.
fn default_source(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
) -> Result<PathBuf, CliError> {
    let (raw, analytics) = source_paths(manifest, connector);
    let candidates: Vec<_> = analytics.into_iter().chain([raw]).collect();
    if let Some(found) = candidates.iter().find(|p| is_regular_file(p)) {
        return Ok(found.clone());
    }
    let looked: Vec<String> = candidates.iter().map(|p| p.display().to_string()).collect();
    Err(CliError::failure(format!(
        "no source DuckDB for connector {} (looked for {}); pass --source-db",
        connector.name,
        looked.join(", ")
    )))
}

/// An explicit `--source-db` that does not exist is invalid input (exit 2), like a missing
/// default source. Symlinks and other inspection failures stay with the publisher, which
/// refuses symlinks and reports genuine I/O errors as publish failures.
fn explicit_source(path: PathBuf) -> Result<PathBuf, CliError> {
    match std::fs::symlink_metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(CliError::failure(format!(
            "--source-db {} does not exist",
            path.display()
        ))),
        _ => Ok(path),
    }
}
/// What `publish` prints: the receipt on stdout or the error document on stderr.
pub(crate) struct PublishOutcome {
    pub code: i32,
    pub receipt: Option<Value>,
    pub error: Option<Value>,
}

pub fn publish(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    args: PublishArgs,
) -> Result<i32, CliError> {
    #[cfg(test)]
    let seams = &LiveTestOverrides::default();
    #[cfg(not(test))]
    let seams = ();
    let outcome = run_publish(manifest, env, args, seams)?;
    if let Some(receipt) = &outcome.receipt {
        println!("{}", json_line(receipt));
    }
    if let Some(error) = &outcome.error {
        eprintln!("{}", json_line(error));
    }
    Ok(outcome.code)
}

/// Where compatibility-view planning reads a connector's REST source spec from.
#[derive(Clone, Copy)]
pub(crate) enum ViewSpec<'a> {
    /// A standalone `publish`: read the spec file.
    Load,
    /// Automatic publishing: the invocation's snapshot, the spec that executed and was
    /// recorded (`None` when the run has no valid snapshot). The file is never re-read,
    /// so a spec edited mid-run never changes the views published for that run.
    Snapshot(Option<&'a NativeSpec>),
}

fn run_publish(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    args: PublishArgs,
    seams: Seams<'_>,
) -> Result<PublishOutcome, CliError> {
    let connector = manifest.connector(&args.connector).ok_or_else(|| {
        CliError::failure(format!("unknown connector name(s): {}", args.connector))
    })?;
    if !connector.enabled {
        return Err(CliError::failure(format!(
            "connector {} is disabled",
            connector.name
        )));
    }
    if let Some(id) = &args.publish_id
        && !is_valid_publish_id(id)
    {
        return Err(CliError::failure(
            "--publish-id must match [A-Za-z0-9_-]{1,64}",
        ));
    }
    let spec = &connector.destination;
    let destination = ScopedDestination::new(
        spec,
        env,
        args.live,
        args.apply_compat_views,
        ViewSpec::Load,
    );
    let mut secrets = collect_secrets(manifest, env);
    secrets.extend(destination.secrets());
    secrets.sort_by_key(|s| std::cmp::Reverse(s.chars().count()));
    secrets.dedup();

    let source = match args.source_db {
        Some(path) => explicit_source(path)?,
        None => default_source(manifest, connector)?,
    };
    // Mandatory for every publish, verified or not: an orphaned erasure stage (a full
    // private copy of the raw data) is removed and a pending promotion reconciled, and a
    // stage that cannot be removed fails the publish. --allow-unverified-generation only
    // skips the generation check below.
    crate::native::reconcile_pending_promotion(
        manifest,
        connector,
        &source_paths(manifest, connector).0,
        std::time::Duration::from_secs(120),
    )
    .map_err(CliError::failure)?;
    let verified = if args.allow_unverified_generation {
        Ok(None)
    } else {
        verify_generation(manifest, connector, &source)?
    };
    let snapshot = match verified {
        Ok(snapshot) => snapshot,
        Err(error) => {
            return Ok(PublishOutcome {
                code: 1,
                receipt: None,
                error: Some(json!({
                    "status": "error",
                    "command": "publish",
                    "connector": connector.name,
                    "destination_kind": spec.kind(),
                    "diagnostic_code": "unverified_raw_generation",
                    "error": scrub_str(&error, &secrets),
                })),
            });
        }
    };
    let raw_source = source == source_paths(manifest, connector).0;
    let published = snapshot.as_ref().map_or(source.clone(), |s| s.path.clone());
    let mut request = DestinationPublishRequest::new(&connector.name, &published);
    if let Some(id) = args.publish_id {
        request = request.with_publish_id(id);
    }
    if connector.kind.is_native() && (connector.transform.is_none() || raw_source) {
        request.source_schema.clone_from(&connector.dataset_name);
    }
    let result = destination.publish(manifest, connector, request, seams);
    drop(snapshot);
    recovery::outcome(result, connector, &published, &source, &secrets)
}

/// Publish a run's output to every target of `connector`. `spec` is the invocation's
/// snapshot of the connector's source spec (the one that executed): compatibility views
/// are compiled from it, never from the spec file as it is now.
pub(crate) fn auto_publish(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
    run_id: &str,
    spec: Option<&NativeSpec>,
) -> AutoPublishReport {
    #[cfg(test)]
    let seams = LiveTestOverrides::default();
    let mut publisher = AutoPublisher {
        manifest,
        connector,
        #[cfg(test)]
        seams: &seams,
        last_verification: None,
    };
    auto_publish_with(env, run_id, spec, &mut publisher)
}

fn auto_publish_with<'a>(
    env: &HashMap<String, String>,
    run_id: &str,
    spec: Option<&'a NativeSpec>,
    publisher: &mut AutoPublisher<'a>,
) -> AutoPublishReport {
    let (manifest, connector) = (publisher.manifest, publisher.connector);
    // A successful transform requires its own output. Never fall back to raw
    // data when the configured analytics file is missing.
    let (raw, analytics) = source_paths(manifest, connector);
    let targets: Vec<_> = connector
        .publish_targets
        .iter()
        .map(|target| PublishTarget {
            name: target.name.clone(),
            spec: ScopedDestination::new(
                &target.destination,
                env,
                target.live,
                target.apply_compat_views,
                ViewSpec::Snapshot(spec),
            ),
            write_mode: target.write_mode,
            tables: target.tables.clone(),
            required: target.required,
        })
        .collect();
    publish_to_targets(
        &connector.name,
        analytics.unwrap_or(raw),
        run_id,
        &targets,
        publisher,
    )
}
