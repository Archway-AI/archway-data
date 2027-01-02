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

use std::collections::{BTreeMap, HashMap};
use std::fs::DirBuilder;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};

use archway_data_core::secrets::scrub_protocol_json;
use archway_data_core::{refuse_symlink, scrub_str, secret_variants};
use archway_data_destinations::{
    AutoPublishReport, CompatViewsPlan, DestinationBackend, DestinationCapabilities,
    DestinationError, DestinationPublishReceipt, DestinationPublishRequest, DestinationRouter,
    DuckLakeDestination, PublishTarget, TransportError, TransportFailure,
    auto_publish::TargetPublisher,
    bigquery::target_dataset,
    capabilities_for_spec, is_valid_publish_id,
    postgres::{self, validate_postgres_dsn},
    publish_to_targets, snowflake,
};
use archway_data_lakehouse::{
    HttpOptions, PublishJournal, RemoteIcebergBackend, RemoteIcebergCredentials,
};
use archway_data_manifest::{ConnectorKind, ConnectorSpec, DestinationSpec, StoreManifest};
use archway_data_ops::NativeSpec;
use archway_data_rest::{CompatViewOptions, SqlDialect};
use archway_data_transports::{
    LiveClickHouseTransport, LiveParquetObjectTransport, LivePostgresDuckLakeCatalog,
    LivePostgresTransport, LiveSnowflakeTransport, PostgresLiveConfig,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::util::{CliError, collect_secrets, json_line};

/// Directory under `state_root` holding one durable journal per remote Iceberg destination.
const PUBLISH_JOURNALS_DIR: &str = "publish-journals";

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
}

#[cfg(test)]
type Seams<'a> = &'a LiveTestOverrides;
#[cfg(not(test))]
type Seams<'a> = ();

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

/// A transport error raised while attaching a live transport (before any publish step).
fn transport_error(operation: &'static str) -> impl Fn(TransportError) -> DestinationError {
    move |e| {
        DestinationError::Transport(TransportFailure {
            operation,
            code: e.code,
        })
    }
}

/// Exit code for a destination error.
fn exit_code(e: &DestinationError) -> i32 {
    match e {
        DestinationError::MissingEnv(_) | DestinationError::TransportUnavailable(_) => 3,
        DestinationError::InvalidConfig(_)
        | DestinationError::Symlink(_)
        | DestinationError::Unsupported(_) => 2,
        _ => 1,
    }
}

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

/// A private `0600` copy of a verified raw database whose exact bytes were digested; the
/// destination publishes this copy, never the live file. Removed on drop.
struct VerifiedSnapshot {
    dir: PathBuf,
    path: PathBuf,
}

impl Drop for VerifiedSnapshot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A fresh owner-only directory for one snapshot under `<work_root>/.publish-snapshots`.
fn snapshot_dir(manifest: &StoreManifest) -> Result<PathBuf, CliError> {
    let root = private_dir(&manifest.work_root, &[Path::new(".publish-snapshots")])
        .map_err(|e| CliError::failure(e.to_string()))?;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let dir = root.join(format!("{}-{nanos}", std::process::id()));
    DirBuilder::new()
        .mode(0o700)
        .create(&dir)
        .map_err(|_| CliError::failure("cannot create publish snapshot directory"))?;
    Ok(dir)
}

/// Copy `source` into a brand-new `0600` file (never following a symlink).
fn copy_snapshot(source: &Path, to: &Path) -> Result<(), CliError> {
    use std::os::unix::fs::OpenOptionsExt;
    let fail = |_| CliError::failure("cannot snapshot the raw database");
    let mut src = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(source)
        .map_err(fail)?;
    let mut dst = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(to)
        .map_err(fail)?;
    std::io::copy(&mut src, &mut dst).map_err(fail)?;
    dst.sync_all().map_err(fail)
}

/// Refuse to publish any database of a `rest_source` connector (its raw file, an explicit
/// `--source-db`, or whatever sits at its configured analytics path) unless it is exactly
/// the last generation the ledger recorded, that generation descends from a complete,
/// verified sync, and it was synced for the connector's current account and spec. An
/// unrecorded database or a missing ledger fails closed. Only transform outputs of other
/// connector kinds are exempt.
///
/// Verification never trusts the live file: under a shared lock on `source` it refuses a
/// WAL, copies the main file into a private snapshot and digests those exact bytes. The
/// snapshot (not `source`) is what the destination publishes, so a missing lock sidecar
/// or a writer racing the publish cannot substitute other bytes.
///
/// The caller has already run the mandatory recovery
/// ([`crate::native::reconcile_pending_promotion`]), so a promotion a crash interrupted
/// after its rename is recorded before it is verified.
fn verify_generation(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    source: &Path,
) -> Result<Result<Option<VerifiedSnapshot>, String>, CliError> {
    if connector.kind != ConnectorKind::RestSource {
        return Ok(Ok(None));
    }
    let ledger = archway_data_ledger::SyncLedger::open_read_only(&manifest.state_root)
        .map_err(|e| CliError::failure(format!("ledger error: {e}")))?;
    let spec = crate::native::spec_sha256(connector).map_err(CliError::failure)?;
    let name = &connector.name;
    let recorded = match crate::generation::verify(&ledger, name, &connector.account_id, &spec)
        .map_err(CliError::failure)?
    {
        Ok(recorded) => recorded,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let mismatch = || {
        format!(
            "raw database of connector {name} is not the last complete generation recorded \
             in the ledger; run a complete sync, or pass --allow-unverified-generation"
        )
    };
    let _reader = archway_data_core::OperationLock::acquire_shared_readonly(
        source,
        std::time::Duration::from_secs(120),
    )
    .map_err(|_| CliError::failure("cannot lock raw DuckDB for reading"))?;
    if crate::native::has_wal(source) {
        return Ok(Err(mismatch()));
    }
    let dir = snapshot_dir(manifest)?;
    let file = source
        .file_name()
        .unwrap_or(std::ffi::OsStr::new("source.duckdb"));
    let snapshot = VerifiedSnapshot {
        path: dir.join(file),
        dir,
    };
    copy_snapshot(source, &snapshot.path)?;
    if crate::native::has_wal(source)
        || crate::native::file_sha256(&snapshot.path).map_err(CliError::failure)?
            != recorded.generation_sha256
    {
        return Ok(Err(mismatch()));
    }
    Ok(Ok(Some(snapshot)))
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

fn build_compat_views_plan(
    connector: &ConnectorSpec,
    destination: &DestinationSpec,
    views: ViewSpec<'_>,
) -> Result<Option<CompatViewsPlan>, CliError> {
    if connector.kind != ConnectorKind::RestSource || connector.transform.is_some() {
        return Ok(None);
    }
    let (dialect, source_schema, catalog) = match destination {
        DestinationSpec::Postgres { schema_prefix, .. } => (
            SqlDialect::Postgres,
            postgres::target_schema(schema_prefix, &connector.name)
                .map_err(|e| CliError::failure(e.to_string()))?,
            None,
        ),
        DestinationSpec::BigQuery { project, .. } => (
            SqlDialect::BigQuery,
            target_dataset(&connector.name).map_err(|e| CliError::failure(e.to_string()))?,
            Some(project.clone()),
        ),
        DestinationSpec::Snowflake(config) => {
            let (database, schema) = snowflake::target_schema(config);
            (SqlDialect::Snowflake, schema, Some(database))
        }
        _ => return Ok(None),
    };
    let invalid = || CliError::failure("invalid REST source for compatibility views");
    let loaded;
    let source = match views {
        ViewSpec::Load => {
            loaded = NativeSpec::load(connector).map_err(|_| invalid())?;
            loaded.as_ref()
        }
        ViewSpec::Snapshot(snapshot) => Some(snapshot.ok_or_else(invalid)?),
    };
    let Some(NativeSpec::Rest(spec)) = source else {
        return Ok(None);
    };
    let Some(views) = spec.compat_views.as_ref().filter(|v| v.enabled) else {
        return Ok(None);
    };
    let options = CompatViewOptions {
        dialect,
        source_schema,
        catalog,
        view_schema: views
            .view_schema
            .clone()
            .unwrap_or_else(|| format!("{}_fivetran", connector.provider)),
    };
    // Warehouse views are published only for ERD pack providers. PostgreSQL drops
    // the old views before the table swap and creates the new ones after it.
    if !archway_data_rest::list_erd_packs().contains(&connector.provider.as_str()) {
        return Ok(None);
    }
    let rendered = archway_data_rest::render_source_compat_view_statements(spec, &options)
        .map_err(|_| CliError::failure("cannot compile warehouse compatibility views"))?;
    let (drop_statements, create_statements) = rendered
        .view_statements
        .into_iter()
        .partition(|statement| statement.starts_with("DROP VIEW "));
    Ok(Some(CompatViewsPlan {
        view_schema: rendered.view_schema,
        schema_statement: rendered.schema_ddl,
        drop_statements,
        create_statements,
        view_count: rendered.view_count,
    }))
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
    match result {
        Ok(mut receipt) => {
            // Report the database the operator named, not the private snapshot.
            if receipt.manifest_path.as_deref() == Some(&*published.to_string_lossy()) {
                receipt.manifest_path = Some(source.to_string_lossy().into_owned());
            }
            let mut value =
                serde_json::to_value(&receipt).map_err(|e| CliError::failure(e.to_string()))?;
            scrub_protocol_json(&mut value, &secrets);
            Ok(PublishOutcome {
                code: 0,
                receipt: Some(value),
                error: None,
            })
        }
        Err(e) => {
            let e = e.scrub(&secrets);
            Ok(PublishOutcome {
                code: exit_code(&e),
                receipt: None,
                error: Some(json!({
                    "status": "error",
                    "command": "publish",
                    "connector": connector.name,
                    "destination_kind": spec.kind(),
                    "diagnostic_code": e.diagnostic_code(),
                    "error": scrub_str(&e.to_string(), &secrets),
                })),
            })
        }
    }
}

/// Each target has its own environment and router. A live transport must never
/// reach a preflight-only target, even when both use the same backend.
struct ScopedDestination<'a> {
    spec: &'a DestinationSpec,
    env: BTreeMap<String, String>,
    live: bool,
    apply_compat_views: bool,
    views: ViewSpec<'a>,
}

impl<'a> ScopedDestination<'a> {
    fn new(
        spec: &'a DestinationSpec,
        env: &HashMap<String, String>,
        live: bool,
        apply_compat_views: bool,
        views: ViewSpec<'a>,
    ) -> Self {
        let env = spec
            .env_names()
            .into_iter()
            .filter_map(|name| env.get(name).map(|v| (name.to_owned(), v.clone())))
            .collect();
        Self {
            spec,
            env,
            live,
            apply_compat_views,
            views,
        }
    }

    fn secrets(&self) -> Vec<String> {
        let mut secrets = DestinationRouter::new(self.env.clone()).secrets_for(self.spec);
        secrets.extend(remote_iceberg_secrets(self.spec, &self.env));
        secrets
    }

    fn publish(
        &self,
        manifest: &StoreManifest,
        connector: &ConnectorSpec,
        mut request: DestinationPublishRequest,
        seams: Seams<'_>,
    ) -> Result<DestinationPublishReceipt, DestinationError> {
        if self.apply_compat_views {
            let plan = build_compat_views_plan(connector, self.spec, self.views)
                .map_err(|e| DestinationError::InvalidConfig(e.message))?;
            request = request.with_compat_views(plan);
        }
        let router = DestinationRouter::new(self.env.clone());
        let receipt = if self.live {
            publish_live(manifest, self.spec, &self.env, router, &request, seams)
        } else {
            publish_routed(router, self.spec, &request)
        }?;
        // `publish` and every automatic target pass through here. A receipt replayed
        // from a journal written before capabilities were recorded carries none.
        Ok(receipt.with_capabilities_for_spec(self.spec))
    }
}

struct AutoPublisher<'a> {
    manifest: &'a StoreManifest,
    connector: &'a ConnectorSpec,
    #[cfg(test)]
    seams: Seams<'a>,
}

impl<'a> TargetPublisher for AutoPublisher<'a> {
    type Spec = ScopedDestination<'a>;

    fn secrets(&self, spec: &Self::Spec) -> Vec<String> {
        spec.secrets()
    }

    fn capabilities(&self, spec: &Self::Spec) -> DestinationCapabilities {
        capabilities_for_spec(spec.spec)
    }

    fn publish_target(
        &mut self,
        spec: &Self::Spec,
        mut request: DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt, DestinationError> {
        if self.connector.transform.is_none() {
            request
                .source_schema
                .clone_from(&self.connector.dataset_name);
        }
        #[cfg(test)]
        let seams = self.seams;
        #[cfg(not(test))]
        let seams = ();
        spec.publish(self.manifest, self.connector, request, seams)
    }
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

fn publish_routed(
    mut router: DestinationRouter,
    spec: &DestinationSpec,
    request: &DestinationPublishRequest,
) -> Result<DestinationPublishReceipt, DestinationError> {
    router
        .route(spec)
        .and_then(|mut destination| destination.publish(request))
}

/// Secret values inside a remote Iceberg credential document (with encoded variants), so
/// every error is scrubbed of them even before the backend has parsed the document.
fn remote_iceberg_secrets(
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

fn publish_live(
    manifest: &StoreManifest,
    spec: &DestinationSpec,
    scoped: &BTreeMap<String, String>,
    mut router: DestinationRouter,
    request: &DestinationPublishRequest,
    seams: Seams<'_>,
) -> Result<DestinationPublishReceipt, DestinationError> {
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
                        return publish_routed(router, spec, request);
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
            return backend.publish(request);
        }
        DestinationSpec::DuckDb { .. } | DestinationSpec::Iceberg { .. } => {}
    }
    publish_routed(router, spec, request)
}

/// Create (or verify) `root/<parts...>` as owner-only directories, refusing symlinks on
/// `root` and on every component.
fn private_dir(root: &Path, parts: &[&Path]) -> Result<PathBuf, DestinationError> {
    refuse_symlink(root)?;
    if !root.exists() {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(root)
            .map_err(|e| {
                DestinationError::Io(format!("cannot create {}: {}", root.display(), e.kind()))
            })?;
    }
    let mut dir = root.to_path_buf();
    for part in parts {
        dir.push(part);
        refuse_symlink(&dir)?;
        match std::fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => {
                return Err(DestinationError::Io(format!(
                    "{} is not a directory",
                    dir.display()
                )));
            }
            Err(_) => {
                DirBuilder::new().mode(0o700).create(&dir).map_err(|e| {
                    DestinationError::Io(format!("cannot create {}: {}", dir.display(), e.kind()))
                })?;
            }
        }
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).map_err(|e| {
            DestinationError::Io(format!("cannot secure {}: {}", dir.display(), e.kind()))
        })?;
    }
    Ok(dir)
}

/// The durable, destination-scoped publish journal:
/// `state_root/publish-journals/<sha256(connector \0 catalog_uri \0 warehouse)>.journal.json`.
/// Restarts reuse the same file; connectors and destinations never share one.
fn publish_journal_path(
    manifest: &StoreManifest,
    connector: &str,
    catalog_uri: &str,
    warehouse: &str,
) -> Result<PathBuf, DestinationError> {
    let dir = private_dir(&manifest.state_root, &[Path::new(PUBLISH_JOURNALS_DIR)])?;
    let digest = Sha256::digest(format!("{connector}\0{catalog_uri}\0{warehouse}").as_bytes());
    let name: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    Ok(dir.join(format!("{name}.journal.json")))
}

#[cfg(test)]
mod tests {
    //! Live `publish --live` paths against loopback mock servers (BigQuery + OAuth2, S3 +
    //! Iceberg REST). Every credential below is synthetic.

    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use archway_data_manifest::{DestinationSpec, StoreManifest, load_manifest};
    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::extract::State;
    use axum::http::{HeaderMap, Method, Uri};
    use axum::response::Response;
    use serde_json::{Value, json};

    use super::{LiveTestOverrides, PublishArgs, run_publish};

    const BQ_PROJECT: &str = "synthetic-proj";
    const BQ_CLIENT_SECRET: &str = "synthetic-oauth-client-secret-71c2";
    const BQ_REFRESH_TOKEN: &str = "synthetic-oauth-refresh-token-0b9e";
    const BQ_ACCESS_TOKEN: &str = "synthetic-oauth-access-token-5d4a";
    const S3_ACCESS_KEY: &str = "TESTACCESSKEY0001";
    const S3_SECRET_KEY: &str = "synthetic-s3-secret-value-e3f1";
    const S3_SESSION_TOKEN: &str = "synthetic-s3-session-token-2a7c";
    const CATALOG_TOKEN: &str = "synthetic-catalog-bearer-token-9d0b";
    const WAREHOUSE: &str = "s3://lake-bucket/warehouse";
    const PREFIX: &str = "wh-prefix";

    fn resp(status: u16, body: impl Into<Body>) -> Response {
        Response::builder()
            .status(status)
            .body(body.into())
            .unwrap()
    }

    fn json_resp(status: u16, v: &Value) -> Response {
        Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(Body::from(v.to_string()))
            .unwrap()
    }

    /// Serve `router` on a loopback port from its own thread and runtime.
    fn serve(router: Router) -> String {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send(listener.local_addr().unwrap()).unwrap();
                axum::serve(listener, router).await.unwrap();
            });
        });
        format!(
            "http://{}",
            rx.recv_timeout(Duration::from_secs(10)).unwrap()
        )
    }

    /// A synthetic tenant whose manifest names one connector per live destination.
    struct Tenant {
        _tmp: tempfile::TempDir,
        root: PathBuf,
        manifest: StoreManifest,
    }

    impl Tenant {
        fn new() -> Tenant {
            let tmp = tempfile::tempdir().unwrap();
            let root = fs::canonicalize(tmp.path()).unwrap();
            let python = root.join("stub-python");
            fs::write(&python, "#!/bin/sh\nexit 9\n").unwrap();
            fs::set_permissions(&python, fs::Permissions::from_mode(0o755)).unwrap();
            fs::create_dir_all(root.join("sources")).unwrap();
            fs::write(root.join("sources/source.py"), "raise SystemExit(9)\n").unwrap();
            let connector = |name: &str, destination: Value| {
                json!({
                    "name": name, "kind": "dlt_source", "provider": "dlt_source", "consumer_id": "m3-live",
                    "account_id": format!("{name}-1"), "pipeline_name": format!("p_{name}"), "dataset_name": "src_m3",
                    "database_filename": format!("{name}.duckdb"), "required_env": [],
                    "schedule": {"interval_seconds": 900}, "timeout_seconds": 60,
                    "source": {"entrypoint": {"mode": "script", "path": root.join("sources/source.py")},
                               "args_template": ["--db", "{database_path}", "--result", "{result_path}"],
                               "probe_args": ["--probe"], "readonly_asserted": true},
                    "destination": destination,
                })
            };
            let doc = json!({
                "schema": "archway.sync-manifest/2", "merchant_id": "m3-live", "store_timezone": "UTC",
                "work_root": root.join("work"), "state_root": root.join("state"), "receipt_dir": root.join("receipts"),
                "default_venv_python": python, "max_parallel_connectors": 1,
                "destination": {"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"},
                "connectors": [
                    connector("bq_live", json!({"kind": "bigquery", "project": BQ_PROJECT, "location": "US",
                                                "credential_env": "M3_BQ_CREDENTIALS"})),
                    connector("lake_live", json!({"kind": "iceberg", "catalog_uri": "https://catalog.example.com/api",
                                                  "warehouse": WAREHOUSE, "credential_env": "M3_ICEBERG_CREDENTIALS"})),
                ],
            });
            let path = root.join("manifest.json");
            fs::write(&path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
            let manifest = load_manifest(&path).unwrap();
            Tenant {
                _tmp: tmp,
                root,
                manifest,
            }
        }

        fn source_db(&self) -> PathBuf {
            let path = self.root.join("source.duckdb");
            let conn = duckdb::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE orders (id INTEGER NOT NULL, amount DECIMAL(12,2), sku VARCHAR);
                 INSERT INTO orders VALUES (1, 10.50, 'sku-a'), (2, 3.25, NULL);",
            )
            .unwrap();
            path
        }

        fn set_destination(&mut self, connector: &str, spec: DestinationSpec) {
            let c = self
                .manifest
                .connectors
                .iter_mut()
                .find(|c| c.name == connector)
                .unwrap();
            c.destination = spec;
        }
    }

    fn args(connector: &str, source: &Path) -> PublishArgs {
        PublishArgs {
            connector: connector.into(),
            source_db: Some(source.to_path_buf()),
            publish_id: Some("m3-live-0001".into()),
            live: true,
            apply_compat_views: false,
            allow_unverified_generation: false,
        }
    }

    fn assert_no_secrets(text: &str) {
        for secret in [
            BQ_CLIENT_SECRET,
            BQ_REFRESH_TOKEN,
            BQ_ACCESS_TOKEN,
            S3_SECRET_KEY,
            S3_SESSION_TOKEN,
            CATALOG_TOKEN,
        ] {
            assert!(!text.contains(secret), "secret leaked: {text}");
        }
    }

    #[test]
    fn compatibility_views_use_published_names_for_each_warehouse() {
        use super::{ViewSpec, build_compat_views_plan};
        let mut t = Tenant::new();
        let connector = &mut t.manifest.connectors[0];
        let pg = DestinationSpec::Postgres {
            schema_prefix: "Raw".into(),
            dsn_env: "PG_DSN".into(),
        };
        assert!(
            build_compat_views_plan(connector, &pg, ViewSpec::Load)
                .unwrap()
                .is_none()
        );
        connector.kind = archway_data_manifest::ConnectorKind::RestSource;
        connector.provider = "notion".into();
        let path = t.root.join("sources/notion.json");
        connector.spec_path = Some(path.clone());
        let mut spec = archway_data_rest::generate_erd_pack("notion").unwrap().spec;
        fs::write(&path, serde_json::to_vec(&spec).unwrap()).unwrap();

        let plan = build_compat_views_plan(connector, &pg, ViewSpec::Load)
            .unwrap()
            .unwrap();
        assert_eq!(plan.view_schema, "notion_fivetran");
        assert_eq!(plan.view_count, 3);
        assert_eq!(plan.drop_statements.len(), 3);
        assert_eq!(plan.create_statements.len(), 3);
        assert_eq!(
            plan.drop_statements[0],
            r#"DROP VIEW IF EXISTS "notion_fivetran"."database""#
        );
        assert!(plan.create_statements[0].contains(r#"FROM "raw_bq_live"."databases""#));

        let oversized = DestinationSpec::Postgres {
            schema_prefix: "x".repeat(63 - connector.name.len()),
            dsn_env: "PG_DSN".into(),
        };
        let err = build_compat_views_plan(connector, &oversized, ViewSpec::Load).unwrap_err();
        assert!(err.message.contains("63-byte"));

        let snow = DestinationSpec::Snowflake(
            serde_json::from_value(json!({
                "account":"org-account", "warehouse":"WH", "database":"Shop", "schema":"Raw",
                "user_env":"SF_USER","oauth_token_env":"SF_BEARER"
            }))
            .unwrap(),
        );
        spec.compat_views.as_mut().unwrap().view_schema = Some("custom_views".into());
        fs::write(&path, serde_json::to_vec(&spec).unwrap()).unwrap();
        let plan = build_compat_views_plan(connector, &snow, ViewSpec::Load)
            .unwrap()
            .unwrap();
        assert_eq!(
            plan.schema_statement,
            r#"CREATE SCHEMA IF NOT EXISTS "SHOP"."custom_views""#
        );
        assert_eq!(plan.view_count, 3);
        assert!(plan.create_statements[0].contains(r#"FROM "SHOP"."RAW"."databases""#));

        connector.provider = "custom_source".into();
        assert!(
            build_compat_views_plan(connector, &pg, ViewSpec::Load)
                .unwrap()
                .is_none()
        );
        connector.provider = "notion".into();
        spec.compat_views.as_mut().unwrap().enabled = false;
        fs::write(&path, serde_json::to_vec(&spec).unwrap()).unwrap();
        assert!(
            build_compat_views_plan(connector, &pg, ViewSpec::Load)
                .unwrap()
                .is_none()
        );
        connector.spec_path = None;
        assert!(
            build_compat_views_plan(connector, &t.manifest.destination, ViewSpec::Load)
                .unwrap()
                .is_none()
        );
        connector.transform = Some(archway_data_manifest::TransformSpec {
            dbt_package: "analytics".into(),
            analytics_database_filename: "analytics.duckdb".into(),
            dbt_select: None,
            dbt_vars: Default::default(),
            use_compiled_dag: false,
            raw_attach_alias: "raw_db".into(),
        });
        assert!(
            build_compat_views_plan(connector, &pg, ViewSpec::Load)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn auto_publish_only_loads_view_specs_for_opted_in_targets() {
        use archway_data_manifest::{ConnectorKind, PublishTargetSpec};

        let mut t = Tenant::new();
        let connector = &mut t.manifest.connectors[0];
        connector.kind = ConnectorKind::RestSource;
        connector.spec_path = None;
        let target = |name: &str, apply_compat_views| PublishTargetSpec {
            name: name.into(),
            destination: connector.destination.clone(),
            write_mode: Default::default(),
            tables: None,
            required: true,
            live: true,
            apply_compat_views,
        };
        connector.publish_targets = vec![target("tables", false), target("views", true)];
        let report = super::auto_publish(
            &t.manifest,
            &t.manifest.connectors[0],
            &HashMap::new(),
            "run",
            None,
        );
        let spec_error = "invalid REST source for compatibility views";
        assert!(
            !report.results[0]
                .error
                .as_ref()
                .unwrap()
                .contains(spec_error)
        );
        assert!(
            report.results[1]
                .error
                .as_ref()
                .unwrap()
                .contains(spec_error)
        );
    }

    #[test]
    fn auto_publish_isolates_live_and_offline_clickhouse_targets() {
        use archway_data_manifest::PublishTargetSpec;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let uploads = Arc::new(AtomicUsize::new(0));
        let received = uploads.clone();
        let origin = serve(Router::new().fallback(move |body: Bytes| {
            let received = received.clone();
            async move {
                if body.starts_with(b"PAR1") {
                    received.fetch_add(1, Ordering::Relaxed);
                }
                resp(200, "")
            }
        }));
        let destination = DestinationSpec::ClickHouse(
            serde_json::from_value(json!({
                "endpoint_url": origin, "database":"shop",
                "username_env":"CH_USER", "password_env":"CH_PASS"
            }))
            .unwrap(),
        );
        let target = |name: &str, live| PublishTargetSpec {
            name: name.into(),
            live,
            required: live,
            apply_compat_views: false,
            destination: destination.clone(),
            write_mode: Default::default(),
            tables: Some(vec!["orders".into()]),
        };
        let mut t = Tenant::new();
        let source = t.source_db();
        t.manifest.connectors[0].publish_targets =
            vec![target("online", true), target("offline", false)];
        let connector = &t.manifest.connectors[0];
        let (raw, _) = super::source_paths(&t.manifest, connector);
        fs::create_dir_all(raw.parent().unwrap()).unwrap();
        duckdb::Connection::open(&source)
            .unwrap()
            .execute_batch("CREATE SCHEMA src_m3; CREATE TABLE src_m3.orders AS FROM main.orders; DROP TABLE main.orders;")
            .unwrap();
        fs::rename(source, raw).unwrap();

        let marker = "synthetic_marker";
        let env = HashMap::from([
            ("CH_USER".into(), "orders".into()),
            ("CH_PASS".into(), marker.into()),
        ]);
        let report = super::auto_publish(&t.manifest, connector, &env, marker, None);
        assert!(report.all_required_ok);
        assert_eq!((report.targets_ok, report.targets_failed), (1, 1));
        assert_eq!(uploads.load(Ordering::Relaxed), 1);
        assert_eq!(
            report.results[0].receipt.as_ref().unwrap().tables_published,
            ["orders"]
        );
        assert!(
            report.results[1]
                .error
                .as_ref()
                .unwrap()
                .contains("requires a configured transport")
        );
        assert!(!serde_json::to_string(&report).unwrap().contains(marker));
    }

    #[test]
    fn snowflake_and_remote_parquet_only_contact_the_server_with_live() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let hits = Arc::new(AtomicUsize::new(0));
        let received = hits.clone();
        let origin = serve(Router::new().fallback(move || {
            received.fetch_add(1, Ordering::Relaxed);
            async { resp(403, "synthetic_marker") }
        }));
        let mut t = Tenant::new();
        let source = t.source_db();
        let env = HashMap::from([
            ("SF_USER".into(), "loader".into()),
            ("SF_TOKEN".into(), "synthetic_marker".into()),
            ("S3_KEY".into(), "synthetic_key".into()),
            ("S3_SECRET".into(), "synthetic_marker".into()),
        ]);
        let specs = [
            DestinationSpec::Snowflake(
                serde_json::from_value(json!({
                    "account":"org-account", "warehouse":"WH", "database":"DATA", "schema":"STAGE",
                    "user_env":"SF_USER", "oauth_token_env":"SF_TOKEN", "endpoint_override":origin
                }))
                .unwrap(),
            ),
            DestinationSpec::ParquetLake(
                serde_json::from_value(json!({
                    "base_uri":"s3://bucket/lake", "endpoint_url":origin,
                    "access_key_env":"S3_KEY", "secret_key_env":"S3_SECRET"
                }))
                .unwrap(),
            ),
        ];
        for spec in specs {
            t.set_destination("bq_live", spec);
            for live in [false, true] {
                let before = hits.load(Ordering::Relaxed);
                let mut options = args("bq_live", &source);
                options.live = live;
                let out =
                    run_publish(&t.manifest, &env, options, &LiveTestOverrides::default()).unwrap();
                assert_eq!(out.code, if live { 1 } else { 3 });
                assert_eq!(hits.load(Ordering::Relaxed) > before, live);
                assert!(!out.error.unwrap().to_string().contains("synthetic_marker"));
            }
        }
    }

    #[test]
    fn live_ducklake_validates_postgres_options_and_keeps_sqlite_local() {
        let mut t = Tenant::new();
        let source = t.source_db();
        t.set_destination(
            "lake_live",
            DestinationSpec::DuckLake {
                catalog_dsn_env: "CATALOG".into(),
                data_path: t.root.join("lake").display().to_string(),
            },
        );
        let run = |dsn: &str, live| {
            let env = HashMap::from([("CATALOG".into(), dsn.into())]);
            let mut options = args("lake_live", &source);
            options.live = live;
            run_publish(&t.manifest, &env, options, &LiveTestOverrides::default()).unwrap()
        };
        let invalid = "postgres://localhost/db?sslmode=invalid";
        assert_eq!(run(invalid, false).code, 3);
        assert_eq!(run(invalid, true).code, 2);
        assert_eq!(run("sqlite:", true).code, 0);
    }

    // ------------------------------------------------------------------ BigQuery mock

    #[derive(Default)]
    struct Warehouse {
        tokens: usize,
        datasets: BTreeMap<String, Value>,
        jobs: BTreeMap<String, Value>,
        tables: BTreeMap<String, Value>,
        uploads: usize,
    }
    type SharedWarehouse = Arc<Mutex<Warehouse>>;

    fn find(haystack: &[u8], needle: &[u8]) -> usize {
        haystack
            .windows(needle.len())
            .position(|w| w == needle)
            .unwrap()
    }

    /// The job document of a `multipart/related` upload.
    fn multipart_job(headers: &HeaderMap, body: &[u8]) -> Value {
        let mime = headers["content-type"].to_str().unwrap();
        let boundary = mime.split_once("boundary=").unwrap().1.trim_matches('"');
        let start = find(body, b"\r\n\r\n") + 4;
        let end = start + find(&body[start..], format!("\r\n--{boundary}").as_bytes());
        serde_json::from_slice(&body[start..end]).unwrap()
    }

    fn bq_submit(mock: &mut Warehouse, mut job: Value, upload: bool) -> Response {
        let id = job["jobReference"]["jobId"].as_str().unwrap().to_owned();
        if mock.jobs.contains_key(&id) {
            return resp(409, "");
        }
        let config = job["configuration"].clone();
        if upload {
            let table = config["load"]["destinationTable"]["tableId"]
                .as_str()
                .unwrap();
            let stage = mock.tables.get_mut(table).unwrap();
            stage["numRows"] = json!("2");
            stage["etag"] = json!("loaded");
            mock.uploads += 1;
            job["statistics"] = json!({"load": {"outputRows": "2"}});
        } else if let Some(copy) = config.get("copy") {
            let source = copy["sourceTable"]["tableId"].as_str().unwrap();
            let rows = mock.tables[source]["numRows"].clone();
            let target = copy["destinationTable"]["tableId"]
                .as_str()
                .unwrap()
                .to_owned();
            mock.tables.insert(
                target,
                json!({"tableReference": copy["destinationTable"], "creationTime": "1700000000042",
                       "numRows": rows, "etag": "final"}),
            );
        }
        job["status"] = json!({"state": "DONE"});
        mock.jobs.insert(id, job.clone());
        json_resp(200, &job)
    }

    async fn bq_route(
        State(shared): State<SharedWarehouse>,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let mut mock = shared.lock().unwrap();
        if method == Method::POST && uri.path() == "/token" {
            let form: BTreeMap<_, _> = url_form(&body);
            if form.get("grant_type").map(String::as_str) != Some("refresh_token")
                || form.get("client_secret").map(String::as_str) != Some(BQ_CLIENT_SECRET)
                || form.get("refresh_token").map(String::as_str) != Some(BQ_REFRESH_TOKEN)
            {
                return resp(401, "");
            }
            mock.tokens += 1;
            return json_resp(
                200,
                &json!({"access_token": BQ_ACCESS_TOKEN, "token_type": "Bearer", "expires_in": 3600}),
            );
        }
        if headers.get("authorization").and_then(|v| v.to_str().ok())
            != Some(format!("Bearer {BQ_ACCESS_TOKEN}").as_str())
        {
            return resp(401, "");
        }
        let json_body = || serde_json::from_slice::<Value>(&body).unwrap();
        let found = |item: Option<&Value>| match item {
            Some(v) => json_resp(200, v),
            None => resp(404, ""),
        };
        let parts: Vec<&str> = uri.path().trim_matches('/').split('/').collect();
        if let ["upload", "bigquery", "v2", "projects", BQ_PROJECT, "jobs"] = parts.as_slice() {
            let job = multipart_job(&headers, &body);
            return bq_submit(&mut mock, job, true);
        }
        let ["bigquery", "v2", "projects", BQ_PROJECT, tail @ ..] = parts.as_slice() else {
            return resp(404, "");
        };
        match (method, tail) {
            (Method::GET, ["jobs", id]) => found(mock.jobs.get(*id)),
            (Method::POST, ["jobs"]) => bq_submit(&mut mock, json_body(), false),
            (Method::GET, ["datasets", id]) => found(mock.datasets.get(*id)),
            (Method::POST, ["datasets"]) => {
                let dataset = json_body();
                let id = dataset["datasetReference"]["datasetId"].as_str().unwrap();
                if mock.datasets.contains_key(id) {
                    return resp(409, "");
                }
                mock.datasets.insert(id.to_owned(), dataset.clone());
                json_resp(200, &dataset)
            }
            (Method::POST, ["datasets", _, "tables"]) => {
                let mut table = json_body();
                let name = table["tableReference"]["tableId"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                if mock.tables.contains_key(&name) {
                    return resp(409, "");
                }
                table["creationTime"] = json!("1700000000000");
                table["etag"] = json!("created");
                table["numRows"] = json!("0");
                mock.tables.insert(name, table.clone());
                json_resp(200, &table)
            }
            (Method::GET, ["datasets", _, "tables", name]) => found(mock.tables.get(*name)),
            (Method::DELETE, ["datasets", _, "tables", name]) => {
                let Some(table) = mock.tables.get(*name) else {
                    return resp(404, "");
                };
                let tag = headers
                    .get("if-match")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if tag.trim_matches('"') != table["etag"].as_str().unwrap_or("") {
                    return resp(412, "");
                }
                mock.tables.remove(*name);
                resp(204, "")
            }
            _ => resp(404, ""),
        }
    }

    fn url_form(body: &[u8]) -> BTreeMap<String, String> {
        let decode = |s: &str| {
            let s = s.replace('+', " ");
            let bytes = s.as_bytes();
            let mut out = Vec::with_capacity(bytes.len());
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] == b'%'
                    && i + 2 < bytes.len()
                    && let Ok(b) = u8::from_str_radix(&s[i + 1..i + 3], 16)
                {
                    out.push(b);
                    i += 3;
                    continue;
                }
                out.push(bytes[i]);
                i += 1;
            }
            String::from_utf8(out).unwrap()
        };
        std::str::from_utf8(body)
            .unwrap()
            .split('&')
            .filter_map(|kv| kv.split_once('='))
            .map(|(k, v)| (decode(k), decode(v)))
            .collect()
    }

    fn bigquery_env() -> HashMap<String, String> {
        let credentials = json!({
            "type": "authorized_user", "client_id": "synthetic-client.apps.example",
            "client_secret": BQ_CLIENT_SECRET, "refresh_token": BQ_REFRESH_TOKEN,
        });
        HashMap::from([("M3_BQ_CREDENTIALS".to_string(), credentials.to_string())])
    }

    #[test]
    fn live_bigquery_applies_the_raw_pack_only_when_requested() {
        let state: SharedWarehouse = Arc::default();
        let origin = serve(Router::new().fallback(bq_route).with_state(state.clone()));
        let mut t = Tenant::new();
        let connector = &mut t.manifest.connectors[0];
        connector.kind = archway_data_manifest::ConnectorKind::RestSource;
        connector.provider = "notion".into();
        let path = t.root.join("sources/notion.json");
        let pack = archway_data_rest::generate_erd_pack("notion").unwrap();
        fs::write(&path, serde_json::to_vec(&pack.spec).unwrap()).unwrap();
        connector.spec_path = Some(path);
        let source = t.root.join("source.duckdb");
        let db = duckdb::Connection::open(&source).unwrap();
        db.execute_batch("CREATE SCHEMA src_m3").unwrap();
        for stream in pack.spec.streams {
            db.execute_batch(&format!(
                "CREATE TABLE src_m3.{} AS SELECT * FROM range(2)",
                stream.name
            ))
            .unwrap();
        }
        drop(db);
        // A hand-crafted `rest_source` fixture: no sync ever established its generation.
        let unverified = |connector: &str, source: &Path| PublishArgs {
            allow_unverified_generation: true,
            ..args(connector, source)
        };
        let env = bigquery_env();
        let seams = LiveTestOverrides {
            bigquery_api_base: Some(origin.clone()),
            bigquery_token_uri: Some(format!("{origin}/token")),
            allow_insecure_loopback_for_tests: true,
        };
        let mut opts = unverified("bq_live", &source);
        let out = run_publish(&t.manifest, &env, opts, &seams).unwrap();
        assert_eq!(out.code, 0, "{:?}", out.error);
        let original = out.receipt.unwrap();
        assert!(original.get("compat_views_applied").is_none());
        assert_eq!(state.lock().unwrap().datasets.len(), 1);
        let uploads = state.lock().unwrap().uploads;

        opts = unverified("bq_live", &source);
        opts.apply_compat_views = true;
        let out = run_publish(&t.manifest, &env, opts, &seams).unwrap();
        assert_eq!(out.code, 0, "{:?}", out.error);
        let replay = out.receipt.unwrap();
        assert_eq!(replay["replayed"], true);
        assert_eq!(replay["compat_views_applied"], 3);
        for key in [
            "tables_published",
            "rows_exported",
            "bytes_written",
            "checksums",
        ] {
            assert_eq!(replay[key], original[key]);
        }
        let mock = state.lock().unwrap();
        assert_eq!(mock.uploads, uploads);
        assert_eq!(mock.datasets["notion_fivetran"]["location"], "US");
        assert!(mock.jobs.values().any(|job| {
            job["configuration"]["query"]["query"]
                .as_str()
                .is_some_and(|sql| {
                    sql.starts_with(
                        "CREATE OR REPLACE VIEW `synthetic-proj.notion_fivetran.database`",
                    ) && sql.contains("FROM `synthetic-proj.bq_live.databases`")
                })
        }));
    }

    #[test]
    fn live_bigquery_publish_against_loopback_mock() {
        let state: SharedWarehouse = Arc::default();
        let origin = serve(Router::new().fallback(bq_route).with_state(state.clone()));
        let t = Tenant::new();
        let source = t.source_db();
        let env = bigquery_env();
        let seams = LiveTestOverrides {
            bigquery_api_base: Some(origin.clone()),
            bigquery_token_uri: Some(format!("{origin}/token")),
            allow_insecure_loopback_for_tests: true,
        };
        let out = run_publish(&t.manifest, &env, args("bq_live", &source), &seams).unwrap();
        let text = format!("{:?} {:?}", out.receipt, out.error);
        assert_no_secrets(&text);
        assert_eq!(out.code, 0, "{text}");
        let receipt = out.receipt.unwrap();
        assert_eq!(receipt["schema"], "archway.destination-publish/1");
        assert_eq!(receipt["destination_kind"], "bigquery");
        assert_eq!(receipt["rows_exported"], 2);
        assert_eq!(
            receipt["destination_capabilities"],
            json!({"atomicity_scope": "per_table_load_then_views",
                   "visible_steps": ["table_copy_per_table", "dataset_and_view_statements"],
                   "recovery_mode": "retry_same_publish_id",
                   "supports_idempotent_retry": true, "supports_compat_views": true})
        );
        let mock = state.lock().unwrap();
        assert_eq!(mock.tokens, 1);
        assert_eq!(mock.uploads, 1);
        assert_eq!(mock.tables["orders"]["numRows"], "2");
        // The staging root is owner-only and left empty.
        let staging = t.root.join("work/staging/bigquery");
        let mode = fs::metadata(&staging).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        assert_eq!(fs::read_dir(&staging).unwrap().count(), 0);

        // Without the test seam the same credentials never reach a non-HTTPS origin.
        let out = run_publish(
            &t.manifest,
            &env,
            args("bq_live", &source),
            &LiveTestOverrides {
                bigquery_api_base: Some(origin),
                ..LiveTestOverrides::default()
            },
        )
        .unwrap();
        assert_eq!(out.code, 2, "{:?}", out.error);
        assert_no_secrets(&format!("{:?}", out.error));
    }

    // ------------------------------------------------------------------ S3 + Iceberg REST mock

    #[derive(Default)]
    struct Lake {
        objects: BTreeMap<String, (Vec<u8>, Option<String>)>,
        namespaces: BTreeSet<String>,
        tables: BTreeMap<(String, String), Value>,
        metadata_version: u64,
        commits: usize,
    }
    type SharedLake = Arc<Mutex<Lake>>;

    async fn obj_route(
        State(lake): State<SharedLake>,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !auth.starts_with("AWS4-HMAC-SHA256 ")
            || !auth.contains(S3_ACCESS_KEY)
            || headers
                .get("x-amz-security-token")
                .and_then(|v| v.to_str().ok())
                != Some(S3_SESSION_TOKEN)
        {
            return resp(403, "");
        }
        let mut lake = lake.lock().unwrap();
        let key = uri.path().trim_start_matches('/').to_string();
        match method {
            Method::PUT => {
                if headers.get("if-none-match").is_none_or(|v| v != "*") {
                    return resp(400, "unconditional put refused");
                }
                if lake.objects.contains_key(&key) {
                    return resp(412, "");
                }
                let sha = headers
                    .get("x-amz-meta-archway-sha256")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                lake.objects.insert(key, (body.to_vec(), sha));
                resp(200, "")
            }
            Method::GET | Method::HEAD => match lake.objects.get(&key) {
                None => resp(404, ""),
                Some((data, sha)) => {
                    let mut b = Response::builder().status(200);
                    if let Some(sha) = sha {
                        b = b.header("x-amz-meta-archway-sha256", sha.as_str());
                    }
                    b.body(Body::from(data.clone())).unwrap()
                }
            },
            _ => resp(405, ""),
        }
    }

    fn table_result(meta: &Value, version: u64) -> Value {
        let loc = meta["location"].as_str().unwrap_or("");
        json!({"metadata-location": format!("{loc}/metadata/{version:05}.metadata.json"), "metadata": meta})
    }

    fn main_ref(meta: &Value) -> Option<i64> {
        meta["refs"]["main"]["snapshot-id"].as_i64()
    }

    fn requirements_hold(meta: &Value, reqs: &[Value]) -> bool {
        reqs.iter().all(|r| match r["type"].as_str() {
            Some("assert-table-uuid") => r["uuid"] == meta["table-uuid"],
            Some("assert-ref-snapshot-id") => main_ref(meta) == r["snapshot-id"].as_i64(),
            Some("assert-current-schema-id") => r["current-schema-id"] == meta["current-schema-id"],
            Some("assert-last-assigned-field-id") => {
                r["last-assigned-field-id"] == meta["last-column-id"]
            }
            Some("assert-default-spec-id") => r["default-spec-id"] == meta["default-spec-id"],
            _ => false,
        })
    }

    fn apply_updates(meta: &mut Value, updates: &[Value], lake: &Lake) -> Result<(), u16> {
        let mut last_added_schema = None;
        for u in updates {
            match u["action"].as_str() {
                Some("add-schema") => {
                    let schema = u["schema"].clone();
                    last_added_schema = Some(schema["schema-id"].as_i64().ok_or(400u16)?);
                    meta["schemas"].as_array_mut().ok_or(500u16)?.push(schema);
                    meta["last-column-id"] = u["last-column-id"].clone();
                }
                Some("set-current-schema") => {
                    let id = match u["schema-id"].as_i64() {
                        Some(-1) => last_added_schema.ok_or(400u16)?,
                        Some(id) => id,
                        None => return Err(400),
                    };
                    meta["current-schema-id"] = json!(id);
                }
                Some("add-snapshot") => {
                    let snap = u["snapshot"].clone();
                    let seq = snap["sequence-number"].as_i64().ok_or(400u16)?;
                    let list = snap["manifest-list"].as_str().ok_or(400u16)?;
                    let key = list.strip_prefix("s3://").ok_or(400u16)?;
                    if !lake.objects.contains_key(key) {
                        return Err(400);
                    }
                    meta["last-sequence-number"] = json!(seq);
                    meta["snapshots"].as_array_mut().ok_or(500u16)?.push(snap);
                }
                Some("set-snapshot-ref") => {
                    let id = u["snapshot-id"].as_i64().ok_or(400u16)?;
                    meta["refs"]["main"] = json!({"snapshot-id": id, "type": "branch"});
                    meta["current-snapshot-id"] = json!(id);
                }
                _ => return Err(400),
            }
        }
        Ok(())
    }

    async fn catalog_route(
        State(lake): State<SharedLake>,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        body: Bytes,
    ) -> Response {
        if headers.get("authorization").and_then(|v| v.to_str().ok())
            != Some(format!("Bearer {CATALOG_TOKEN}").as_str())
        {
            return json_resp(
                401,
                &json!({"error": {"message": "bad token", "type": "NotAuthorizedException", "code": 401}}),
            );
        }
        let mut lake = lake.lock().unwrap();
        let path = uri.path().to_string();
        if path == "/v1/config" && method == Method::GET {
            return json_resp(
                200,
                &json!({"defaults": {}, "overrides": {"prefix": PREFIX}}),
            );
        }
        let Some(rest) = path.strip_prefix(&format!("/v1/{PREFIX}/")) else {
            return resp(404, "");
        };
        let segs: Vec<&str> = rest.split('/').collect();
        let req: Value = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        };
        let not_found = |kind: &str| {
            json_resp(
                404,
                &json!({"error": {"message": "missing", "type": kind, "code": 404}}),
            )
        };
        match (method, segs.as_slice()) {
            (Method::GET, ["namespaces", ns]) => {
                if lake.namespaces.contains(*ns) {
                    json_resp(200, &json!({"namespace": [ns], "properties": {}}))
                } else {
                    not_found("NoSuchNamespaceException")
                }
            }
            (Method::POST, ["namespaces"]) => {
                let ns = req["namespace"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join("%1F")
                    })
                    .unwrap_or_default();
                lake.namespaces.insert(ns);
                json_resp(
                    200,
                    &json!({"namespace": req["namespace"], "properties": {}}),
                )
            }
            (Method::POST, ["namespaces", ns, "tables"]) => {
                let name = req["name"].as_str().unwrap_or("").to_string();
                let key = (ns.to_string(), name);
                if lake.tables.contains_key(&key) {
                    return resp(409, "");
                }
                let mut schema = req["schema"].clone();
                schema["schema-id"] = json!(0);
                let last_col = schema["fields"]
                    .as_array()
                    .map(|f| f.iter().filter_map(|x| x["id"].as_i64()).max().unwrap_or(0))
                    .unwrap_or(0);
                let meta = json!({
                    "format-version": 2,
                    "table-uuid": format!("00000000-0000-4000-8000-{:012}", lake.tables.len() + 1),
                    "location": req["location"],
                    "last-sequence-number": 0,
                    "last-updated-ms": 0,
                    "last-column-id": last_col,
                    "current-schema-id": 0,
                    "schemas": [schema],
                    "default-spec-id": 0,
                    "partition-specs": [{"spec-id": 0, "fields": []}],
                    "last-partition-id": 999,
                    "default-sort-order-id": 0,
                    "sort-orders": [{"order-id": 0, "fields": []}],
                    "properties": req["properties"],
                    "current-snapshot-id": -1,
                    "snapshots": [],
                    "snapshot-log": [],
                    "metadata-log": [],
                    "refs": {}
                });
                lake.metadata_version += 1;
                let out = table_result(&meta, lake.metadata_version);
                lake.tables.insert(key, meta);
                json_resp(200, &out)
            }
            (Method::GET, ["namespaces", ns, "tables", t]) => {
                let version = lake.metadata_version;
                match lake.tables.get(&(ns.to_string(), t.to_string())) {
                    Some(meta) => json_resp(200, &table_result(meta, version)),
                    None => not_found("NoSuchTableException"),
                }
            }
            (Method::POST, ["namespaces", ns, "tables", t]) => {
                lake.commits += 1;
                let key = (ns.to_string(), t.to_string());
                let Some(mut meta) = lake.tables.get(&key).cloned() else {
                    return resp(404, "");
                };
                let reqs = req["requirements"].as_array().cloned().unwrap_or_default();
                if !requirements_hold(&meta, &reqs) {
                    return json_resp(
                        409,
                        &json!({"error": {"message": "requirement failed", "type": "CommitFailedException", "code": 409}}),
                    );
                }
                let updates = req["updates"].as_array().cloned().unwrap_or_default();
                if let Err(code) = apply_updates(&mut meta, &updates, &lake) {
                    return resp(code, "");
                }
                lake.metadata_version += 1;
                let out = table_result(&meta, lake.metadata_version);
                lake.tables.insert(key, meta);
                json_resp(200, &out)
            }
            _ => resp(404, ""),
        }
    }

    /// What a REST catalog publish reports, written out so a change to it is deliberate.
    fn remote_capabilities() -> Value {
        json!({"atomicity_scope": "per_table_rest_commit_with_journal",
               "visible_steps": ["namespace_created_if_missing", "empty_table_created_if_missing",
                                 "parquet_and_manifest_upload_per_table",
                                 "durable_journal_entry_per_table", "rest_catalog_commit_per_table"],
               "recovery_mode": "journal_and_snapshot_history_reconciliation",
               "supports_idempotent_retry": true, "supports_compat_views": false})
    }

    fn local_capabilities() -> Value {
        json!({"atomicity_scope": "per_table_version_hint_and_namespace_commit",
               "visible_steps": ["data_and_metadata_files", "namespace_commit_pointer",
                                 "version_hint_per_table"],
               "recovery_mode": "next_publish_rolls_forward_version_hints",
               "supports_idempotent_retry": false, "supports_compat_views": false})
    }

    fn local_iceberg(t: &Tenant) -> DestinationSpec {
        DestinationSpec::Iceberg {
            catalog_uri: String::new(),
            warehouse: format!("file://{}", t.root.join("warehouse").display()),
            credential_env: "M3_ICEBERG_CREDENTIALS".into(),
        }
    }

    /// A loopback object store and REST catalog, the spec that names them and its
    /// credential environment.
    fn remote_iceberg(lake: &SharedLake) -> (DestinationSpec, HashMap<String, String>) {
        let obj_url = serve(Router::new().fallback(obj_route).with_state(lake.clone()));
        let cat_url = serve(
            Router::new()
                .fallback(catalog_route)
                .with_state(lake.clone()),
        );
        let credentials = json!({
            "catalog_token": CATALOG_TOKEN, "catalog_warehouse": "synthetic-warehouse",
            "s3_access_key_id": S3_ACCESS_KEY, "s3_secret_access_key": S3_SECRET_KEY,
            "s3_session_token": S3_SESSION_TOKEN, "s3_region": "us-east-1",
            "s3_endpoint": obj_url, "s3_addressing": "path",
        });
        let spec = DestinationSpec::Iceberg {
            catalog_uri: cat_url,
            warehouse: WAREHOUSE.into(),
            credential_env: "M3_ICEBERG_CREDENTIALS".into(),
        };
        let env = HashMap::from([(
            "M3_ICEBERG_CREDENTIALS".to_string(),
            credentials.to_string(),
        )]);
        (spec, env)
    }

    #[test]
    fn local_iceberg_publish_reports_filesystem_catalog_capabilities_on_every_publish() {
        let mut t = Tenant::new();
        let spec = local_iceberg(&t);
        assert_eq!(
            serde_json::to_value(archway_data_destinations::capabilities_for_spec(&spec)).unwrap(),
            local_capabilities()
        );
        t.set_destination("lake_live", spec);
        let source = t.source_db();
        let seams = LiveTestOverrides::default();
        // Without and with `--live`, then the same publish ID again: the filesystem
        // catalog never replays, so each publish commits a new snapshot.
        let mut snapshots = BTreeSet::new();
        for live in [false, true, true] {
            let publish = PublishArgs {
                live,
                ..args("lake_live", &source)
            };
            let out = run_publish(&t.manifest, &HashMap::new(), publish, &seams).unwrap();
            assert_eq!(out.code, 0, "{:?}", out.error);
            let receipt = out.receipt.unwrap();
            assert_eq!(receipt["destination_kind"], "iceberg");
            assert_eq!(receipt["replayed"], false);
            assert_eq!(receipt["table_outcomes"]["orders"], "committed");
            assert_eq!(receipt["destination_capabilities"], local_capabilities());
            snapshots.insert(receipt["snapshot_id"].as_str().unwrap().to_owned());
        }
        assert_eq!(snapshots.len(), 3);
    }

    #[test]
    fn auto_publish_receipts_carry_local_and_remote_iceberg_capabilities_through_replay() {
        use archway_data_manifest::PublishTargetSpec;

        let lake: SharedLake = Arc::default();
        let mut t = Tenant::new();
        let (remote, env) = remote_iceberg(&lake);
        let target = |name: &str, live, destination| PublishTargetSpec {
            name: name.into(),
            live,
            required: true,
            apply_compat_views: false,
            destination,
            write_mode: Default::default(),
            tables: Some(vec!["orders".into()]),
        };
        t.manifest.connectors[0].publish_targets = vec![
            target("lake_local", false, local_iceberg(&t)),
            target("lake_remote", true, remote),
        ];
        let source = t.source_db();
        let connector = &t.manifest.connectors[0];
        let (raw, _) = super::source_paths(&t.manifest, connector);
        fs::create_dir_all(raw.parent().unwrap()).unwrap();
        duckdb::Connection::open(&source)
            .unwrap()
            .execute_batch("CREATE SCHEMA src_m3; CREATE TABLE src_m3.orders AS FROM main.orders; DROP TABLE main.orders;")
            .unwrap();
        fs::rename(source, raw).unwrap();
        let seams = LiveTestOverrides {
            allow_insecure_loopback_for_tests: true,
            ..LiveTestOverrides::default()
        };

        // The second run repeats the run ID: the REST catalog replays from its journal
        // and snapshot history, the filesystem catalog commits again.
        for replayed in [false, true] {
            let mut publisher = super::AutoPublisher {
                manifest: &t.manifest,
                connector,
                seams: &seams,
            };
            let report = super::auto_publish_with(&env, "run-1", None, &mut publisher);
            let json = serde_json::to_value(&report).unwrap();
            assert_no_secrets(&json.to_string());
            assert!(report.all_required_ok, "{json}");
            assert_eq!((report.targets_ok, report.targets_failed), (2, 0));
            let [local, remote] = json["results"].as_array().unwrap().as_slice() else {
                panic!("expected two target results: {json}");
            };
            assert_eq!(local["receipt"]["destination_kind"], "iceberg");
            assert_eq!(local["receipt"]["replayed"], false);
            assert_eq!(
                local["receipt"]["destination_capabilities"],
                local_capabilities()
            );
            assert_eq!(remote["receipt"]["destination_kind"], "iceberg");
            assert_eq!(remote["receipt"]["replayed"], replayed);
            assert_eq!(remote["receipt"]["rows_exported"], 2);
            assert_eq!(
                remote["receipt"]["destination_capabilities"],
                remote_capabilities()
            );
            assert_eq!(lake.lock().unwrap().commits, 1);
        }
    }

    #[test]
    fn live_remote_iceberg_publish_against_loopback_mock_with_durable_journal() {
        let lake: SharedLake = Arc::default();
        let mut t = Tenant::new();
        let (spec, env) = remote_iceberg(&lake);
        let DestinationSpec::Iceberg {
            catalog_uri: cat_url,
            ..
        } = spec.clone()
        else {
            unreachable!()
        };
        assert_eq!(
            serde_json::to_value(archway_data_destinations::capabilities_for_spec(&spec)).unwrap(),
            remote_capabilities()
        );
        t.set_destination("lake_live", spec);
        let source = t.source_db();
        let seams = LiveTestOverrides {
            allow_insecure_loopback_for_tests: true,
            ..LiveTestOverrides::default()
        };
        let out = run_publish(&t.manifest, &env, args("lake_live", &source), &seams).unwrap();
        let text = format!("{:?} {:?}", out.receipt, out.error);
        assert_no_secrets(&text);
        assert_eq!(out.code, 0, "{text}");
        let receipt = out.receipt.unwrap();
        assert_eq!(receipt["schema"], "archway.destination-publish/1");
        assert_eq!(receipt["destination_kind"], "iceberg");
        assert_eq!(receipt["rows_exported"], 2);
        assert_eq!(receipt["table_outcomes"]["orders"], "created_committed");
        assert_eq!(receipt["destination_capabilities"], remote_capabilities());
        assert_eq!(lake.lock().unwrap().commits, 1);

        // One durable, owner-only journal per destination inside state_root/publish-journals.
        let dir = t.root.join("state/publish-journals");
        assert_eq!(
            fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let journals: Vec<PathBuf> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.to_string_lossy().ends_with(".journal.json"))
            .collect();
        assert_eq!(journals.len(), 1, "{journals:?}");
        let expected =
            super::publish_journal_path(&t.manifest, "lake_live", &cat_url, WAREHOUSE).unwrap();
        assert_eq!(journals[0], expected);
        let meta = fs::symlink_metadata(&journals[0]).unwrap();
        assert!(meta.is_file());
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        assert_no_secrets(&fs::read_to_string(&journals[0]).unwrap());

        // A retry with the same publish id reuses the journal and replays (no second commit).
        let out = run_publish(&t.manifest, &env, args("lake_live", &source), &seams).unwrap();
        assert_eq!(out.code, 0, "{:?}", out.error);
        let replay = out.receipt.unwrap();
        assert_eq!(replay["replayed"], true);
        assert_eq!(replay["table_outcomes"]["orders"], "replayed");
        assert_eq!(replay["destination_capabilities"], remote_capabilities());
        assert_eq!(lake.lock().unwrap().commits, 1);

        // Without the loopback test seam the plain-HTTP catalog is refused (exit 2), scrubbed.
        let out = run_publish(
            &t.manifest,
            &env,
            args("lake_live", &source),
            &LiveTestOverrides::default(),
        )
        .unwrap();
        assert_eq!(out.code, 2, "{:?}", out.error);
        assert_no_secrets(&format!("{:?}", out.error));
    }

    #[test]
    fn journal_paths_are_destination_scoped_and_refuse_symlinks() {
        let t = Tenant::new();
        let a =
            super::publish_journal_path(&t.manifest, "a", "https://c.example", WAREHOUSE).unwrap();
        let b =
            super::publish_journal_path(&t.manifest, "b", "https://c.example", WAREHOUSE).unwrap();
        let c =
            super::publish_journal_path(&t.manifest, "a", "https://d.example", WAREHOUSE).unwrap();
        assert_ne!(a, b);
        assert_ne!(a, c);
        assert_eq!(
            a,
            super::publish_journal_path(&t.manifest, "a", "https://c.example", WAREHOUSE).unwrap()
        );
        let dir = t.root.join("state/publish-journals");
        fs::remove_dir(&dir).unwrap();
        std::os::unix::fs::symlink(&t.root, &dir).unwrap();
        assert!(matches!(
            super::publish_journal_path(&t.manifest, "a", "https://c.example", WAREHOUSE),
            Err(archway_data_destinations::DestinationError::Symlink(_))
        ));
    }
}
