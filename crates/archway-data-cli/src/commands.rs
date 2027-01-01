use std::collections::{BTreeMap, HashMap};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use archway_data_core::{OperationLock, read_regular_file_bounded, refuse_symlink_components};
use archway_data_ops::{HealthOptions, aggregate_fleet_health, sync_pg_cdc_to_path};
use archway_data_rest::{
    CompatViewOptions, GeneratedPack, OfflineTestReport, SqlDialect, builtin_pack,
    builtin_pack_names, erd_blueprint, generate_erd_pack, generate_openapi_pack_with_views,
    generate_with_view_options, list_erd_packs, scaffold_rest_source_at, test_rest_source_offline,
    verify_erd_pack_offline, write_generated_pack,
};
use archway_data_sql_source::{CdcSnapshotMode, PgCdcSpec};
use clap::Subcommand;
use serde_json::{Value, json};

use crate::{CliError, cli_error, load, print, runtime};

// `commands.rs` is a non-`mod.rs` file, so name the sibling file explicitly.
#[path = "sql_cli.rs"]
mod sql_cli;

#[derive(Subcommand)]
pub(super) enum Commands {
    /// Apply a PostgreSQL logical replication stream to a DuckDB file.
    Cdc {
        /// JSON PgCdcSpec with a DSN environment variable name.
        #[arg(long)]
        spec: PathBuf,
        #[arg(long)]
        duckdb: PathBuf,
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        max_transactions: Option<usize>,
        #[arg(long)]
        idle_timeout_ms: Option<u64>,
        /// Auto takes an initial snapshot only when there is no local checkpoint.
        #[arg(long, value_parser = snapshot, value_name = "auto|always|never")]
        snapshot_mode: Option<CdcSnapshotMode>,
        #[arg(long)]
        max_wal_lag_bytes: Option<u64>,
    },
    /// List native REST packs or generate a source with offline fixtures.
    GenerateSource {
        #[arg(long, conflicts_with_all = ["provider", "output_dir", "force", "verify", "dialect", "source_schema", "view_schema"])]
        list: bool,
        #[arg(long, required_unless_present_any = ["list", "from_openapi"])]
        provider: Option<String>,
        /// Generate a connector from a local OpenAPI 3.0 or 3.1 JSON or YAML document.
        #[arg(long, value_name = "PATH", conflicts_with_all = ["list", "provider"])]
        from_openapi: Option<PathBuf>,
        /// Override the inferred OpenAPI connector name with a snake_case identifier.
        #[arg(long, requires = "from_openapi")]
        name: Option<String>,
        #[arg(long, visible_alias = "out", required_unless_present = "list")]
        output_dir: Option<PathBuf>,
        /// SQL dialect for compat_views.sql.
        #[arg(long, value_name = "duckdb|postgres|bigquery|snowflake")]
        dialect: Option<SqlDialect>,
        /// Schema containing the loaded tables (default src_<provider>).
        #[arg(long, value_name = "SCHEMA")]
        source_schema: Option<String>,
        /// Schema for compatibility views (default <provider>_fivetran).
        #[arg(long, value_name = "SCHEMA")]
        view_schema: Option<String>,
        /// Replace existing pack files.
        #[arg(long)]
        force: bool,
        /// Replay the fixtures and check compatibility views offline with DuckDB.
        #[arg(long)]
        verify: bool,
    },
    /// Run one read-only SELECT against a connector's raw (or analytics) DuckDB.
    Sql(sql_cli::SqlArgs),
    /// List tables and compatibility views in each connector's raw DuckDB (read-only).
    Tables(sql_cli::TablesArgs),
    /// List the raw DuckDB generations recorded in the sync ledger (read-only).
    Generations(sql_cli::GenerationsArgs),
    /// Summarize health across tenant manifests without writing to their ledgers.
    Fleet {
        /// Supply once per tenant.
        #[arg(long, required = true)]
        manifest: Vec<PathBuf>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=1000))]
        max_failures: Option<u32>,
        /// Freshness limit in [60, 2592000] seconds, rounded up to whole seconds.
        #[arg(long)]
        max_lag_seconds: Option<f64>,
    },
}

fn snapshot(value: &str) -> Result<CdcSnapshotMode, &'static str> {
    match value {
        "auto" => Ok(CdcSnapshotMode::InitialIfNoLsn),
        "always" => Ok(CdcSnapshotMode::Always),
        "never" => Ok(CdcSnapshotMode::Never),
        _ => Err("expected auto, always or never"),
    }
}

// Expand only the two macOS system links. Leave all user components for symlink checks.
#[cfg(any(target_os = "macos", test))]
fn macos_duckdb_path(path: PathBuf) -> PathBuf {
    let bytes = path.as_os_str().as_encoded_bytes();
    if bytes.starts_with(b"/tmp/") || bytes.starts_with(b"/var/") {
        let mut expanded = std::ffi::OsString::from("/private");
        expanded.push(path);
        return expanded.into();
    }
    path
}

fn cdc_staging() -> Result<tempfile::TempDir, CliError> {
    let dir = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .map_err(|_| CliError::failure("cannot create CDC staging directory"))?;
    // Snapshot COPY uses NamedTempFile::new(). Set its default once in this single-command process.
    tempfile::env::override_temp_dir(dir.path())
        .map_err(|_| CliError::failure("cannot set CDC staging directory"))?;
    Ok(dir)
}

fn summary(pack: &GeneratedPack) -> Value {
    json!({
        "provider": pack.erd_audit.provider,
        "streams": pack.spec.streams.len(),
        "entities": pack.erd_audit.entities.len(),
        "improvements": pack.erd_audit.improvements.len(),
    })
}

fn v1_summary(name: &str) -> Result<Value, CliError> {
    let spec = builtin_pack(name).ok_or_else(|| CliError::failure("unknown REST pack"))?;
    Ok(json!({
        "provider": name, "streams": spec.streams.len(),
        "entities": spec.streams.len(), "improvements": 0,
    }))
}

fn replay_fixtures(root: &Path) -> Result<OfflineTestReport, CliError> {
    let report = runtime()?
        .block_on(test_rest_source_offline(
            &root.join("source.rest.json"),
            &root.join("fixtures"),
        ))
        .map_err(cli_error)?;
    if !report.passed {
        return Err(CliError::failure("REST fixture replay failed"));
    }
    Ok(report)
}

fn generate_v1(name: &str, dir: &Path, verify: bool, force: bool) -> Result<Value, CliError> {
    let mut report = v1_summary(name)?;
    refuse_symlink_components(dir).map_err(cli_error)?;
    if !force && dir.exists() && std::fs::read_dir(dir).map_err(cli_error)?.next().is_some() {
        return Err(cli_error(archway_data_rest::RestError::Exists));
    }
    if verify {
        let tmp = tempfile::tempdir().map_err(cli_error)?;
        let root = tmp.path().canonicalize().map_err(cli_error)?;
        scaffold_rest_source_at(name, Some(name), &root, false).map_err(cli_error)?;
        let offline = replay_fixtures(&root)?;
        report["verification"] = json!({"provider":name, "offline":offline});
    }
    scaffold_rest_source_at(name, Some(name), dir, force).map_err(cli_error)?;
    Ok(report)
}

fn view_options(
    provider: &str,
    dialect: Option<SqlDialect>,
    source_schema: Option<String>,
    view_schema: Option<String>,
) -> CompatViewOptions {
    let defaults = CompatViewOptions::for_provider(provider);
    CompatViewOptions {
        dialect: dialect.unwrap_or(defaults.dialect),
        source_schema: source_schema.unwrap_or(defaults.source_schema),
        view_schema: view_schema.unwrap_or(defaults.view_schema),
        catalog: None,
    }
}

fn write_openapi(
    pack: &GeneratedPack,
    dir: &Path,
    verify: bool,
    force: bool,
) -> Result<Value, CliError> {
    let mut report = summary(pack);
    report["skipped_endpoints"] = json!(pack.skipped_endpoints);
    if verify {
        let staging = tempfile::tempdir().map_err(cli_error)?;
        let root = staging.path().canonicalize().map_err(cli_error)?;
        write_generated_pack(pack, &root, false).map_err(cli_error)?;
        let offline = replay_fixtures(&root)?;
        if offline
            .first_sync
            .streams
            .iter()
            .chain(&offline.second_sync.streams)
            .any(|stream| stream.truncated || stream.rows_loaded == 0)
        {
            return Err(CliError::failure("incomplete OpenAPI fixture replay"));
        }
        report["verification"] = json!({"provider": pack.spec.name, "offline": offline});
    }
    write_generated_pack(pack, dir, force).map_err(cli_error)?;
    Ok(report)
}

fn protect_openapi_input(input: &Path, dir: &Path, pack: &GeneratedPack) -> Result<(), CliError> {
    let source = input.metadata().map_err(cli_error)?;
    let fixtures = dir.join("fixtures");
    let outputs = ["source.rest.json", "erd-audit.json", "compat_views.sql"]
        .into_iter()
        .map(|name| dir.join(name))
        .chain(pack.fixtures.keys().map(|name| fixtures.join(name)));
    for path in outputs {
        match path.symlink_metadata() {
            Ok(meta) if (meta.dev(), meta.ino()) == (source.dev(), source.ino()) => {
                return Err(CliError::failure(
                    "generated output would replace its OpenAPI input",
                ));
            }
            Ok(_) => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(cli_error(e)),
        }
    }
    Ok(())
}

pub(super) fn run(command: Commands, env: &HashMap<String, String>) -> Result<i32, CliError> {
    match command {
        Commands::Sql(args) => return sql_cli::sql(args, env),
        Commands::Tables(args) => return sql_cli::tables(args, env),
        Commands::Generations(args) => return sql_cli::generations(args, env),
        Commands::Cdc {
            spec,
            duckdb,
            dataset,
            max_transactions,
            idle_timeout_ms,
            snapshot_mode,
            max_wal_lag_bytes,
        } => {
            let invalid = |_| CliError::failure("cannot read CDC specification");
            refuse_symlink_components(&spec).map_err(invalid)?;
            let bytes = read_regular_file_bounded(&spec, 256 * 1024).map_err(invalid)?;
            // A serde diagnostic can contain untrusted field names or literal values.
            let mut spec: PgCdcSpec = serde_json::from_slice(&bytes)
                .map_err(|_| CliError::failure("invalid CDC specification"))?;
            spec.max_transactions = max_transactions.or(spec.max_transactions);
            spec.idle_timeout_ms = idle_timeout_ms.unwrap_or(spec.idle_timeout_ms);
            spec.snapshot_mode = snapshot_mode.unwrap_or(spec.snapshot_mode);
            spec.max_wal_lag_bytes = max_wal_lag_bytes.unwrap_or(spec.max_wal_lag_bytes);
            spec.validate().map_err(cli_error)?;
            if dataset.len() > 63
                || !archway_data_manifest::is_safe_identifier(&dataset)
                || ["temp", "system", "pg_catalog", "information_schema"]
                    .iter()
                    .any(|name| dataset.eq_ignore_ascii_case(name))
            {
                return Err(CliError::failure("invalid CDC dataset"));
            }
            let dsn = env
                .get(&spec.dsn_env)
                .filter(|v| !v.trim().is_empty())
                .ok_or_else(|| CliError::missing("missing CDC DSN environment variable"))?;
            let scoped = BTreeMap::from([(spec.dsn_env.clone(), dsn.clone())]);
            #[cfg(target_os = "macos")]
            let duckdb = macos_duckdb_path(duckdb);
            let path = std::path::absolute(duckdb)
                .map_err(|_| CliError::failure("invalid DuckDB path"))?;
            refuse_symlink_components(&path)
                .map_err(|_| CliError::failure("unsafe DuckDB path"))?;
            let _guard = OperationLock::acquire_exclusive(&path, Duration::ZERO)
                .map_err(|_| CliError::failure("cannot lock DuckDB for writing"))?;
            let staging = (spec.snapshot_mode != CdcSnapshotMode::Never)
                .then(cdc_staging)
                .transpose()?;
            let receipt = runtime()?
                .block_on(sync_pg_cdc_to_path(
                    &spec,
                    &scoped,
                    &path,
                    &dataset,
                    staging.as_ref().map(tempfile::TempDir::path),
                ))
                .map_err(cli_error)?;
            print(&json!({"status":"ok", "command":"cdc", "receipt":receipt}));
        }
        Commands::GenerateSource {
            list,
            provider,
            from_openapi,
            name,
            output_dir,
            dialect,
            source_schema,
            view_schema,
            force,
            verify,
        } => {
            let mut report = if list {
                let mut names: Vec<_> = builtin_pack_names().collect();
                names.sort_unstable();
                let mut providers = Vec::with_capacity(names.len());
                for name in names {
                    let mut provider = if list_erd_packs().contains(&name) {
                        summary(&generate_erd_pack(name).map_err(cli_error)?)
                    } else {
                        v1_summary(name)?
                    };
                    provider["certification"] =
                        json!(archway_data_rest::builtin_pack_certification(name));
                    providers.push(provider);
                }
                json!({"providers":providers})
            } else if let Some(path) = from_openapi {
                let dir = output_dir.ok_or_else(|| CliError::failure("provide --out"))?;
                let pack = generate_openapi_pack_with_views(&path, name.as_deref(), |name| {
                    view_options(name, dialect, source_schema, view_schema)
                })
                .map_err(cli_error)?;
                if force {
                    protect_openapi_input(&path, &dir, &pack)?;
                }
                write_openapi(&pack, &dir, verify, force)?
            } else {
                let (Some(name), Some(dir)) = (provider, output_dir) else {
                    return Err(CliError::failure("provide --provider and --output-dir"));
                };
                if !list_erd_packs().contains(&name.as_str()) {
                    if dialect.is_some() || source_schema.is_some() || view_schema.is_some() {
                        return Err(CliError::failure(
                            "compatibility view options require an ERD pack",
                        ));
                    }
                    generate_v1(&name, &dir, verify, force)?
                } else {
                    let options = view_options(&name, dialect, source_schema, view_schema);
                    let pack = generate_with_view_options(
                        &erd_blueprint(&name).map_err(cli_error)?,
                        options,
                    )
                    .map_err(cli_error)?;
                    let mut report = summary(&pack);
                    if verify {
                        let result = verify_erd_pack_offline(&pack).map_err(cli_error)?;
                        report["verification"] = json!(result);
                    }
                    write_generated_pack(&pack, &dir, force).map_err(cli_error)?;
                    report
                }
            };
            report["command"] = json!("generate-source");
            report["status"] = json!("ok");
            print(&report);
        }
        Commands::Fleet {
            manifest,
            max_failures,
            max_lag_seconds,
        } => {
            let mut options = HealthOptions::from_env(env).map_err(CliError::failure)?;
            if let Some(failures) = max_failures {
                options.max_failures = failures;
            }
            if let Some(lag) = max_lag_seconds {
                if !(60.0..=2_592_000.0).contains(&lag) {
                    return Err(CliError::failure(
                        "--max-lag-seconds must be in [60, 2592000]",
                    ));
                }
                options.max_lag_seconds = Some(lag.ceil() as u64);
            }
            let manifests = manifest
                .iter()
                .map(|path| load(path))
                .collect::<Result<Vec<_>, _>>()?;
            let report = aggregate_fleet_health(&manifests, &options).map_err(cli_error)?;
            print(&serde_json::to_value(&report).map_err(cli_error)?);
            return Ok(i32::from(report.unhealthy_tenants != 0));
        }
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn macos_duckdb_path_preserves_every_component_below_the_system_root() {
        for root in ["/tmp", "/var"] {
            let input = format!("{root}/link/../data.duckdb");
            assert_eq!(
                macos_duckdb_path(input.clone().into()),
                PathBuf::from(format!("/private{input}"))
            );
        }
    }

    #[test]
    fn macos_duckdb_path_requires_a_literal_root_prefix() {
        for path in [
            "/tmpdata/db",
            "/variable/db",
            "/private/tmp/db",
            "/home/tmp/db",
            "var/db",
            "/./tmp/db",
        ] {
            assert_eq!(macos_duckdb_path(path.into()), PathBuf::from(path));
        }
    }

    #[test]
    fn cdc_snapshot_mode_accepts_only_the_cli_spellings() {
        let parse = |mode: &str| {
            crate::Cli::try_parse_from([
                "archway-data",
                "cdc",
                "--spec",
                "source.json",
                "--duckdb",
                "raw.duckdb",
                "--dataset",
                "orders",
                "--snapshot-mode",
                mode,
            ])
        };
        for (arg, expected) in [
            ("auto", CdcSnapshotMode::InitialIfNoLsn),
            ("always", CdcSnapshotMode::Always),
            ("never", CdcSnapshotMode::Never),
        ] {
            let crate::Command::Sources(Commands::Cdc { snapshot_mode, .. }) =
                parse(arg).unwrap().command
            else {
                panic!("expected cdc");
            };
            assert_eq!(snapshot_mode, Some(expected));
        }
        assert!(parse("sometimes").is_err());
    }
}
