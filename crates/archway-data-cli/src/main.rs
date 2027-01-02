//! `archway-data` is a single-binary Rust ELT orchestrator.
//!
//! Exit codes are `0` for success, `1` for a failed run, mismatch, or unhealthy status,
//! `2` for invalid input or an operational error, and `3` for missing credentials,
//! a disabled destination, or a missing reference environment.
//! Results default to one line of sorted JSON on stdout. Errors go to
//! stderr as `{"status": "error", "error": ...}` with secrets scrubbed.
#![forbid(unsafe_code)]

mod commands;
mod demo;
mod generation;
mod leases;
mod migrate;
mod native;
mod orchestrator;
mod publish;
mod savings;
mod serve;
mod setup;
mod shadow_diff;
mod transform;
mod util;
mod verify_contents;
mod webhooks;

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use archway_data_core::scrub_str;
use archway_data_engine::{EngineError, VerificationLevel, run_reconcile, run_reconcile_strict};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{
    ConnectorKind, InvocationParams, StoreManifest, ensure_destination_enabled, load_manifest,
};
use archway_data_ops::{
    ConnectOptions, DEFAULT_METRICS_ADDR, HealthOptions, MetricsServer, MetricsState,
    connect_check, healthcheck_from_env, scaffold_new_source_with,
};
use archway_data_rest::{
    builtin_pack_names, init_project, list_bundles, resolve_bundle, scaffold_destination_plugin,
    scaffold_rest_source, test_rest_source_offline,
};
use archway_data_worker::{WorkerExecutor, WorkerMode, WorkerPoolConfig};
use clap::{ArgGroup, Args, Parser, Subcommand};
use serde_json::{Value, json};

use crate::orchestrator::{Orchestrator, Workers, select_connectors};
use crate::util::{CliError, collect_secrets, head_chars, json_line, process_env, round_to};

#[derive(Parser)]
#[command(
    name = "archway-data",
    version,
    about = "Single-binary ELT orchestrator: scheduled sync, resumable backfill, warm dlt workers, native DuckDB compiled-DAG transforms and reconciliation."
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Args, Debug, Clone, Copy)]
#[group(multiple = false)]
struct EngineArgs {
    /// Serve worker jobs from the warm persistent Python worker pool only.
    #[arg(long)]
    warm_pool: bool,
    /// Serve worker jobs as one-shot subprocesses only.
    #[arg(long)]
    subprocess: bool,
}

impl EngineArgs {
    /// Default: warm pool, falling back to a subprocess only for spawn/handshake failures.
    fn mode(self) -> WorkerMode {
        if self.warm_pool {
            WorkerMode::WarmPool
        } else if self.subprocess {
            WorkerMode::SubprocessFallback
        } else {
            WorkerMode::WarmWithFallback
        }
    }
}

#[derive(Subcommand)]
enum Command {
    #[command(flatten)]
    Sources(commands::Commands),
    /// Convert a JSON or YAML inventory into a disabled, editable v2 project.
    Migrate(migrate::Args),
    /// Compare two read-only DuckDB snapshots and issue a cutover certificate.
    ShadowDiff(shadow_diff::Args),
    /// Verify raw DuckDB contents read-only: row digests, key uniqueness, history and money.
    VerifyContents(verify_contents::Args),
    /// Sync 30 days of synthetic commerce data offline and report sales and ad spend.
    Demo(demo::Args),
    /// Estimate monthly and annual savings against hosted ELT pricing (estimates only).
    EstimateSavings(savings::EstimateSavingsArgs),
    /// Receive HMAC-verified Shopify webhooks and merge them into the raw database.
    WebhookServe(webhooks::WebhookServeArgs),
    /// Maintain the customer erasure registry.
    #[command(subcommand)]
    Erasure(webhooks::ErasureCommand),
    /// Open the local setup wizard for a native REST project.
    Setup {
        #[arg(long)]
        dir: PathBuf,
        /// Loopback address for the setup wizard.
        #[arg(long, default_value = archway_data_ui::DEFAULT_UI_ADDR)]
        addr: SocketAddr,
    },
    /// Strictly validate an archway.sync-manifest/1 or /2 file.
    Validate {
        #[arg(long)]
        manifest: PathBuf,
    },
    /// Print the schedule and backfill chunk plan (read-only).
    Plan {
        #[arg(long)]
        manifest: PathBuf,
        /// Restrict to connector name(s); repeatable.
        #[arg(long)]
        connector: Vec<String>,
    },
    /// Show freshness, backfill progress, parity and failure status (read-only).
    Status {
        #[arg(long)]
        manifest: PathBuf,
    },
    /// Check manifest, ledger, connector staleness, and failure counts for monitoring
    Healthcheck {
        /// Defaults to $ARCHWAY_SYNC_MANIFEST.
        #[arg(long)]
        manifest: Option<PathBuf>,
    },
    /// Validate credentials and optionally run strictly read-only live probes.
    Connect {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        connector: Vec<String>,
        #[arg(long)]
        live_probe: bool,
        /// Fail with exit 2 unless every auditable probe proves read-only access.
        #[arg(long)]
        require_readonly: bool,
        /// HTTP probe timeout in seconds, in (0, 300].
        #[arg(long, default_value_t = 15.0)]
        timeout: f64,
    },
    /// Run all due (or forced) connectors, then transforms, store views, receipts and alerts.
    Sync {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        connector: Vec<String>,
        /// Run selected connectors even if not yet due.
        #[arg(long)]
        force: bool,
        /// Rebuild compiled-DAG transforms even when their inputs are provably unchanged.
        #[arg(long)]
        no_skip_unchanged: bool,
        /// Run native connectors as an isolated preview that may be cut short by
        /// max_pages, max_records or max_parents: each loads a copy of its raw database
        /// under `<work_root>/preview/<connector>/` (or `--preview-dir`) and reports
        /// `preview`. Production data, freshness, failure counts and publish targets are
        /// never touched. Without it a truncated sync is `incomplete`: it exits 1, keeps
        /// the previous complete raw generation and skips transforms and publishing.
        #[arg(long)]
        allow_truncated: bool,
        /// Preview root for `--allow-truncated` (each connector writes `<dir>/<connector>/`).
        #[arg(long, requires = "allow_truncated")]
        preview_dir: Option<PathBuf>,
        #[command(flatten)]
        engine: EngineArgs,
    },
    /// Run resumable chunked backfills.
    Backfill {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        connector: Vec<String>,
        /// Maximum chunks per connector this invocation (>= 1).
        #[arg(long)]
        max_chunks: Option<u32>,
        #[command(flatten)]
        engine: EngineArgs,
    },
    /// Run configured read-only parity checks (exit 0 ok/skipped, 1 mismatch, 2 error, 3 missing env).
    Reconcile {
        #[arg(long)]
        manifest: PathBuf,
        /// Exit 0 only at verification_level financially_verified; a weaker passing or
        /// skipped run exits 2 and the ledger records `unverified`.
        #[arg(long)]
        strict: bool,
    },
    /// Scheduler loop with loopback /healthz, /readyz, /metrics and graceful SIGTERM/SIGINT drain.
    Daemon {
        #[arg(long)]
        manifest: PathBuf,
        /// Observability bind address (loopback only).
        #[arg(long, default_value = DEFAULT_METRICS_ADDR)]
        metrics_addr: SocketAddr,
        /// Do not start the observability server.
        #[arg(long)]
        no_metrics: bool,
        /// Seconds between scheduler polls, in [0, 86400].
        #[arg(long, default_value_t = 15.0)]
        poll_interval: f64,
        /// Lease owner ID (defaults to hostname-pid with PostgreSQL). Enables SQLite leases locally.
        #[arg(long, value_name = "ID", value_parser = clap::builder::NonEmptyStringValueParser::new())]
        lease_owner: Option<String>,
        /// Connector lease lifetime in seconds. Renewed every third of the lifetime.
        #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..))]
        lease_ttl_seconds: u64,
        /// Stop cleanly after N ticks.
        #[arg(long)]
        max_ticks: Option<u64>,
        /// Rebuild compiled-DAG transforms even when their inputs are provably unchanged.
        #[arg(long)]
        no_skip_unchanged: bool,
        #[command(flatten)]
        engine: EngineArgs,
    },
    /// Create a REST project with one or more built-in packs.
    Init {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value = "demo")]
        merchant_id: String,
        /// Repeat to select multiple packs. Defaults to hubspot without a bundle.
        #[arg(long, conflicts_with = "bundle", value_parser = clap::builder::PossibleValuesParser::new(builtin_pack_names()))]
        pack: Vec<String>,
        #[arg(long, value_parser = clap::builder::PossibleValuesParser::new(list_bundles()))]
        bundle: Option<String>,
        #[arg(long)]
        force: bool,
    },
    /// Check host configuration and credential availability without connecting.
    Doctor {
        #[arg(long)]
        manifest: PathBuf,
    },
    /// Scaffold a destination plugin contract.
    NewDestination {
        name: String,
        #[arg(long)]
        output_dir: PathBuf,
        #[arg(long)]
        force: bool,
    },
    /// Replay REST fixtures twice against a temporary DuckDB.
    TestConnector {
        #[arg(long)]
        spec: PathBuf,
        #[arg(long)]
        fixtures: PathBuf,
    },
    /// Scaffold a dlt source, a generic REST source or a built-in REST pack.
    NewSource {
        name: String,
        #[arg(long)]
        output_dir: PathBuf,
        #[arg(long, default_value = "dlt", value_parser = clap::builder::PossibleValuesParser::new(["dlt", "rest"].into_iter().chain(builtin_pack_names())))]
        template: String,
        /// Overwrite an existing scaffold.
        #[arg(long)]
        force: bool,
    },
    /// Serve the read-only tenant dashboard (loopback only unless --allow-non-loopback).
    Ui {
        #[arg(long, required_unless_present = "setup", conflicts_with = "setup")]
        manifest: Option<PathBuf>,
        /// Run the loopback-only setup wizard in place of the dashboard.
        #[arg(long, conflicts_with = "allow_non_loopback")]
        setup: bool,
        /// Project directory for --setup.
        #[arg(long, requires = "setup", required_if_eq("setup", "true"))]
        dir: Option<PathBuf>,
        /// Dashboard bind address.
        #[arg(long, default_value = archway_data_ui::DEFAULT_UI_ADDR)]
        addr: SocketAddr,
        /// Permit binding a non-loopback address.
        #[arg(long)]
        allow_non_loopback: bool,
    },
    /// Serve the MCP agent surface over stdio (default) or loopback HTTP.
    ///
    /// `mcp install` registers this binary with an MCP client (Claude, Cursor or Codex).
    #[command(
        group(ArgGroup::new("transport").args(["stdio", "http"]).multiple(false)),
        args_conflicts_with_subcommands = true,
        subcommand_negates_reqs = true
    )]
    Mcp {
        #[command(subcommand)]
        action: Option<serve::McpCommand>,
        #[arg(long, required = true)]
        manifest: Option<PathBuf>,
        /// Newline-delimited JSON-RPC on stdin/stdout (the default transport).
        #[arg(long)]
        stdio: bool,
        /// Serve `POST /mcp` on this address instead of stdio.
        #[arg(long, value_name = "SOCKET_ADDR")]
        http: Option<SocketAddr>,
        /// Permit binding a non-loopback --http address.
        #[arg(long, requires = "http")]
        allow_non_loopback: bool,
        /// Absolute directory data_scaffold_source may write into (unset: tool disabled).
        #[arg(long)]
        allow_scaffold_root: Option<PathBuf>,
        /// data_query_analytics row cap, in [1, 1000].
        #[arg(long, default_value_t = archway_data_mcp::DEFAULT_MAX_QUERY_ROWS as u64,
              value_parser = clap::value_parser!(u64).range(1..=archway_data_mcp::HARD_MAX_QUERY_ROWS as u64))]
        max_query_rows: u64,
        /// Cap in bytes on every JSON-RPC reply on the wire, in [1024, 1048576]: the whole
        /// stdio line (newline excluded) or HTTP body, for every method, error and batch
        /// array. Oversized replies become a compact -32603 error.
        #[arg(long, default_value_t = archway_data_mcp::DEFAULT_MAX_RESPONSE_BYTES)]
        max_response_bytes: usize,
    },
    /// Publish one connector's local DuckDB to its manifest destination (archway.destination-publish/1).
    ///
    /// Local DuckDB, file:// Iceberg, SQLite-catalog DuckLake and file:// Parquet always publish.
    /// Remote destinations are preflight-only unless --live is given.
    Publish {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        connector: String,
        /// Source DuckDB (default: the connector's analytics DB if present, else its raw DB).
        #[arg(long)]
        source_db: Option<PathBuf>,
        /// Idempotency key ([A-Za-z0-9_-]{1,64}); retries with the same id never re-append.
        #[arg(long)]
        publish_id: Option<String>,
        /// Enable network writes for Postgres, BigQuery, Iceberg, ClickHouse, Snowflake,
        /// Parquet Lake and PostgreSQL-backed DuckLake.
        #[arg(long)]
        live: bool,
        /// Apply enabled Fivetran views for raw REST packs on PostgreSQL, BigQuery or Snowflake.
        #[arg(long)]
        apply_compat_views: bool,
        /// Publish a `rest_source` raw database even when it differs from the last
        /// complete generation recorded in the ledger.
        #[arg(long)]
        allow_unverified_generation: bool,
    },
    /// Run only the native compiled-DAG transform for one connector (no ledger writes).
    #[command(hide = true)]
    Transform {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        connector: String,
        /// Rebuild even when the inputs are provably unchanged.
        #[arg(long)]
        no_skip_unchanged: bool,
    },
    /// Time N incremental worker runs for one connector on one engine (no ledger writes).
    #[command(hide = true)]
    BenchWorker {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        connector: String,
        #[arg(long, default_value_t = 5)]
        runs: u32,
        #[command(flatten)]
        engine: EngineArgs,
    },
}

fn main() {
    let cli = Cli::parse();
    let env = process_env();
    let code = match run(cli.command, &env) {
        Ok(code) => code,
        Err(e) => {
            eprintln!(
                "{}",
                json_line(&json!({"status": "error", "error": e.message}))
            );
            e.code
        }
    };
    std::process::exit(code);
}

fn print(value: &Value) {
    println!("{}", json_line(value));
}

fn cli_error(e: impl std::fmt::Display) -> CliError {
    CliError::failure(e.to_string())
}

fn load(path: &Path) -> Result<StoreManifest, CliError> {
    load_manifest(path).map_err(cli_error)
}

fn runtime() -> Result<tokio::runtime::Runtime, CliError> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| CliError::failure(format!("cannot start async runtime: {e}")))
}

/// Exit with code 3 if a selected, enabled connector has a disabled destination.
fn ensure_destinations(manifest: &StoreManifest, names: &[String]) -> Result<(), CliError> {
    for c in select_connectors(manifest, names)? {
        ensure_destination_enabled(&c.destination).map_err(|e| CliError::missing(e.to_string()))?;
    }
    Ok(())
}

/// Refuse a backfill-enabled `rest_source` whose spec cannot be backfilled by date window
/// before the writable ledger is opened or any credential is read. Checks the
/// invocation's spec snapshots, the same ones the run executes.
fn ensure_backfill_specs(
    manifest: &StoreManifest,
    specs: &native::SpecSnapshots,
    names: &[String],
) -> Result<(), CliError> {
    for c in select_connectors(manifest, names)? {
        let enabled = c.backfill.enabled && c.backfill.start_date.is_some();
        if enabled && c.kind == ConnectorKind::RestSource {
            specs
                .get(c)
                .and_then(native::validate_backfill_spec)
                .map_err(|e| {
                    CliError::failure(format!("{}: backfill_spec_invalid: {e}", c.name))
                })?;
        }
    }
    Ok(())
}

fn executor(engine: EngineArgs, manifest: &StoreManifest) -> Result<WorkerExecutor, CliError> {
    let config = WorkerPoolConfig {
        replenish_on_recycle: manifest.worker_pool.replenish_on_recycle.unwrap_or(true),
        ..WorkerPoolConfig::from_manifest_spec(
            &manifest.worker_pool,
            manifest.recommended_idle_ttl_seconds(),
        )
    };
    WorkerExecutor::new(engine.mode(), config).map_err(|e| CliError::failure(e.to_string()))
}

fn run_exit(result: &Value) -> i32 {
    let count = |key: &str| result.get(key).and_then(Value::as_u64).unwrap_or(0);
    let failed = matches!(
        result.get("status").and_then(Value::as_str),
        Some("failed" | "incomplete")
    ) || count("connectors_failed") > 0
        || count("connectors_incomplete") > 0;
    i32::from(failed)
}

fn run(command: Command, env: &HashMap<String, String>) -> Result<i32, CliError> {
    match command {
        Command::Sources(cmd) => commands::run(cmd, env),
        Command::ShadowDiff(args) => shadow_diff::run(args),
        Command::VerifyContents(args) => verify_contents::run(args, env),
        Command::Demo(args) => demo::run(args),
        Command::EstimateSavings(args) => savings::run_estimate_savings(&args),
        Command::WebhookServe(args) => {
            let once = args.once;
            runtime()?
                .block_on(webhooks::run_webhook_serve(args))
                .map_err(CliError::failure)?;
            print(&json!({"command": "webhook-serve", "once": once, "status": "ok"}));
            Ok(0)
        }
        Command::Erasure(webhooks::ErasureCommand::VerifyLegacyKey(args)) => {
            let secret = env.get(&args.secret_env).cloned();
            let receipt = webhooks::run_verify_legacy_key(&args, secret).map_err(|e| {
                let code = if e == webhooks::LEGACY_KEY_MISMATCH {
                    1
                } else {
                    2
                };
                CliError { code, message: e }
            })?;
            print(&receipt);
            Ok(0)
        }
        Command::Migrate(args) => {
            let text = args.text();
            let report = migrate::run(args).map_err(cli_error)?;
            if text {
                println!("{}", migrate::render_text(&report));
            } else {
                print(&report);
            }
            Ok(0)
        }
        Command::Validate { manifest } => validate(&manifest),
        Command::Plan {
            manifest,
            connector,
        } => {
            let m = load(&manifest)?;
            print(&Orchestrator::read_only(&m, env)?.plan(&connector)?);
            Ok(0)
        }
        Command::Status { manifest } => {
            let m = load(&manifest)?;
            print(&Orchestrator::read_only(&m, env)?.status()?);
            Ok(0)
        }
        Command::Healthcheck { manifest } => {
            let (code, report) = healthcheck_from_env(manifest.as_deref(), env);
            println!("{}", report.to_json_line());
            Ok(code)
        }
        Command::Connect {
            manifest,
            connector,
            live_probe,
            require_readonly,
            timeout,
        } => {
            if !timeout.is_finite() || timeout <= 0.0 || timeout > 300.0 {
                return Err(CliError::failure(
                    "--timeout must be a finite number in (0, 300]",
                ));
            }
            if require_readonly && !live_probe {
                return Err(CliError::failure(
                    "--require-readonly requires --live-probe",
                ));
            }
            let m = load(&manifest)?;
            let opts = ConnectOptions {
                live_probe,
                require_readonly,
                timeout_seconds: timeout,
                connectors: (!connector.is_empty()).then_some(connector),
            };
            let report = runtime()?
                .block_on(connect_check(&m, env, &opts))
                .map_err(|e| {
                    CliError::failure(scrub_str(&e.to_string(), &collect_secrets(&m, env)))
                })?;
            print(&report.to_value());
            Ok(report.exit_code())
        }
        Command::Sync {
            manifest,
            connector,
            force,
            no_skip_unchanged,
            allow_truncated,
            preview_dir,
            engine,
        } => {
            let m = load(&manifest)?;
            ensure_destinations(&m, &connector)?;
            let skip = !no_skip_unchanged;
            let preview =
                allow_truncated.then(|| preview_dir.unwrap_or_else(|| m.work_root.join("preview")));
            if let Some(root) = &preview {
                orchestrator::check_preview_receipts(root, &m.receipt_dir)?;
            }
            // The one read of every source spec this invocation validates, scrubs with
            // and executes.
            let specs = native::SpecSnapshots::load(&m);
            with_sync_orchestrator(&m, env, engine, skip, preview, specs, |orch| {
                let result = orch.run_sync(&connector, force, false)?;
                print(&result);
                Ok(run_exit(&result))
            })
        }
        Command::Backfill {
            manifest,
            connector,
            max_chunks,
            engine,
        } => {
            if max_chunks == Some(0) {
                return Err(CliError::failure("--max-chunks must be >= 1"));
            }
            let m = load(&manifest)?;
            let specs = native::SpecSnapshots::load(&m);
            ensure_backfill_specs(&m, &specs, &connector)?;
            ensure_destinations(&m, &connector)?;
            with_sync_orchestrator(&m, env, engine, true, None, specs, |orch| {
                let result = orch.run_backfill(&connector, max_chunks, None, true)?;
                print(&result);
                Ok(run_exit(&result))
            })
        }
        Command::Reconcile { manifest, strict } => reconcile(&manifest, env, strict),
        Command::Daemon {
            manifest,
            metrics_addr,
            no_metrics,
            poll_interval,
            lease_owner,
            lease_ttl_seconds,
            max_ticks,
            no_skip_unchanged,
            engine,
        } => {
            if !poll_interval.is_finite() || !(0.0..=86_400.0).contains(&poll_interval) {
                return Err(CliError::failure(
                    "--poll-interval must be a finite number in [0, 86400]",
                ));
            }
            if max_ticks == Some(0) {
                return Err(CliError::failure("--max-ticks must be >= 1"));
            }
            let m = load(&manifest)?;
            ensure_destinations(&m, &[])?;
            daemon(
                &m,
                env,
                DaemonOptions {
                    metrics_addr: (!no_metrics).then_some(metrics_addr),
                    poll_interval,
                    lease_owner,
                    lease_ttl: Duration::from_secs(lease_ttl_seconds),
                    max_ticks,
                    skip_unchanged: !no_skip_unchanged,
                    engine,
                },
            )
        }
        Command::Init {
            dir,
            merchant_id,
            pack,
            bundle,
            force,
        } => {
            let selected: Vec<_> = pack.iter().map(String::as_str).collect();
            let packs = match bundle {
                Some(name) => {
                    resolve_bundle(&name).ok_or_else(|| CliError::failure("unknown bundle"))?
                }
                None if selected.is_empty() => &["hubspot"],
                None => &selected,
            };
            // Expand macOS `/tmp` and `/var` before any symlink check, write or ledger open.
            let dir = archway_data_core::trusted_system_root(&dir);
            let report = init_project(&dir, &merchant_id, packs, force).map_err(cli_error)?;
            SyncLedger::open(dir.join("state")).map_err(cli_error)?;
            print(&json!(report));
            Ok(0)
        }
        Command::Doctor { manifest } => {
            let report = archway_data_ops::run_doctor(&load(&manifest)?, env);
            print(&json!(report));
            Ok(i32::from(report.status == "fail"))
        }
        Command::NewDestination {
            name,
            output_dir,
            force,
        } => {
            let report =
                scaffold_destination_plugin(&name, &output_dir, force).map_err(cli_error)?;
            print(&json!(report));
            Ok(0)
        }
        Command::TestConnector { spec, fixtures } => {
            match runtime()?.block_on(test_rest_source_offline(&spec, &fixtures)) {
                Ok(report) => {
                    print(&json!(report));
                    Ok(i32::from(!report.passed))
                }
                Err(e) => {
                    print(&json!({"passed":false, "error":e.to_string()}));
                    Ok(1)
                }
            }
        }
        Command::NewSource {
            name,
            output_dir,
            template,
            force,
        } => {
            let mut v = if template == "dlt" {
                json!(scaffold_new_source_with(&name, &output_dir, force).map_err(cli_error)?)
            } else {
                json!(
                    scaffold_rest_source(&name, Some(&template), &output_dir, force)
                        .map_err(cli_error)?
                )
            };
            v["command"] = json!("new-source");
            v["status"] = json!("ok");
            print(&v);
            Ok(0)
        }
        Command::Setup { dir, addr }
        | Command::Ui {
            setup: true,
            dir: Some(dir),
            addr,
            ..
        } => serve::setup(dir, addr, env),
        Command::Ui {
            manifest: Some(manifest),
            addr,
            allow_non_loopback,
            ..
        } => serve::ui(load(&manifest)?, env, addr, allow_non_loopback),
        Command::Ui { .. } => Err(CliError::failure("use --manifest or --setup --dir")),
        Command::Mcp {
            action: Some(serve::McpCommand::Install(args)),
            ..
        } => serve::run_mcp_install(&args, env),
        Command::Mcp { manifest: None, .. } => {
            Err(CliError::failure("use --manifest or mcp install"))
        }
        Command::Mcp {
            action: None,
            manifest: Some(manifest),
            stdio: _,
            http,
            allow_non_loopback,
            allow_scaffold_root,
            max_query_rows,
            max_response_bytes,
        } => {
            let m = load(&manifest)?;
            let transport = match http {
                Some(addr) => serve::McpTransport::Http {
                    addr,
                    allow_non_loopback,
                },
                None => serve::McpTransport::Stdio,
            };
            let opts = serve::McpOptions {
                manifest_path: manifest,
                allow_scaffold_root,
                max_query_rows: usize::try_from(max_query_rows)
                    .map_err(|_| CliError::failure("--max-query-rows is out of range"))?,
                max_response_bytes,
            };
            serve::mcp(&m, env, opts, transport)
        }
        Command::Publish {
            manifest,
            connector,
            source_db,
            publish_id,
            live,
            apply_compat_views,
            allow_unverified_generation,
        } => publish::publish(
            &load(&manifest)?,
            env,
            publish::PublishArgs {
                connector,
                source_db,
                publish_id,
                live,
                apply_compat_views,
                allow_unverified_generation,
            },
        ),
        Command::Transform {
            manifest,
            connector,
            no_skip_unchanged,
        } => {
            let m = load(&manifest)?;
            let conn = m.connector(&connector).ok_or_else(|| {
                CliError::failure(format!("unknown connector name(s): {connector}"))
            })?;
            let ledger = SyncLedger::open_read_only(&m.state_root)
                .map_err(|e| CliError::failure(e.to_string()))?;
            let secrets = collect_secrets(&m, env);
            let started = Instant::now();
            let result = transform::run_native_transform(&m, conn, &ledger, !no_skip_unchanged)
                .map_err(|e| {
                    CliError::failure(format!(
                        "transform_error: {}",
                        head_chars(&scrub_str(&e, &secrets), 300)
                    ))
                })?;
            print(&json!({
                "command": "transform",
                "connector": connector,
                "transform": result,
                "process_wall_ms": round_to(started.elapsed().as_secs_f64() * 1000.0, 3),
            }));
            Ok(0)
        }
        Command::BenchWorker {
            manifest,
            connector,
            runs,
            engine,
        } => {
            let m = load(&manifest)?;
            let conn = m.connector(&connector).ok_or_else(|| {
                CliError::failure(format!("unknown connector name(s): {connector}"))
            })?;
            ensure_destination_enabled(&conn.destination)
                .map_err(|e| CliError::missing(e.to_string()))?;
            with_orchestrator(&m, env, engine, true, |orch| {
                let mut samples = Vec::new();
                for i in 0..runs.max(1) {
                    let t0 = Instant::now();
                    let outcome =
                        orch.execute_job(conn, &InvocationParams::incremental(None), true);
                    let wall = round_to(t0.elapsed().as_secs_f64() * 1000.0, 3);
                    samples.push(match outcome {
                        Ok(o) => json!({
                            "run": i + 1, "wall_ms": wall, "success": o.success, "engine_used": o.engine_used_str(),
                            "worker_pid": o.worker_pid, "cold_spawn": o.cold_spawn, "worker_reused": o.worker_reused,
                        }),
                        Err(e) => json!({"run": i + 1, "wall_ms": wall, "success": false,
                                         "error": head_chars(&scrub_str(&e, orch.secrets()), 300)}),
                    });
                }
                print(&json!({"command": "bench-worker", "connector": connector, "runs": samples}));
                Ok(0)
            })
        }
    }
}

/// Build a runtime + executor, run `f` against a writable orchestrator, then stop warm workers.
fn with_orchestrator<F, T>(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    engine: EngineArgs,
    skip_unchanged: bool,
    f: F,
) -> Result<T, CliError>
where
    F: FnOnce(&Orchestrator<'_>) -> Result<T, CliError>,
{
    let specs = native::SpecSnapshots::load(manifest);
    with_sync_orchestrator(manifest, env, engine, skip_unchanged, None, specs, f)
}

/// [`with_orchestrator`] over the invocation's spec snapshots, optionally running native
/// loads as isolated previews under the `preview` root.
fn with_sync_orchestrator<F, T>(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    engine: EngineArgs,
    skip_unchanged: bool,
    preview: Option<PathBuf>,
    specs: native::SpecSnapshots,
    f: F,
) -> Result<T, CliError>
where
    F: FnOnce(&Orchestrator<'_>) -> Result<T, CliError>,
{
    let rt = runtime()?;
    let exec = {
        let _guard = rt.enter();
        executor(engine, manifest)?
    };
    let result = {
        let workers = Workers {
            executor: &exec,
            handle: rt.handle().clone(),
        };
        // A preview never opens the production ledger for writing.
        let orch = match preview {
            Some(dir) => Orchestrator::preview(manifest, env, workers, dir, specs)?,
            None => Orchestrator::writable_with_specs(manifest, env, workers, specs)?,
        }
        .with_dag_skip_unchanged(skip_unchanged);
        f(&orch)
    };
    rt.block_on(exec.shutdown());
    result
}

fn validate(path: &Path) -> Result<i32, CliError> {
    let m = load_manifest(path).and_then(|manifest| {
        for connector in &manifest.connectors {
            archway_data_ops::NativeSpec::load(connector)
                .map_err(|e| archway_data_manifest::ManifestError::Invalid(e.to_string()))?;
        }
        Ok(manifest)
    });
    let m = match m {
        Ok(m) => m,
        Err(e) => {
            eprintln!(
                "{}",
                json_line(&json!({
                    "status": "error",
                    "command": "validate",
                    "error": e.to_string(),
                    "diagnostic_code": e.diagnostic_code(),
                }))
            );
            return Ok(2);
        }
    };
    let mut providers: Vec<&str> = m.connectors.iter().map(|c| c.provider.as_str()).collect();
    providers.sort_unstable();
    providers.dedup();
    print(&json!({
        "command": "validate",
        "status": "ok",
        "schema": m.schema,
        "merchant_id": m.merchant_id,
        "store_timezone": m.store_timezone,
        "connectors": m.connectors.len(),
        "enabled_connectors": m.enabled_connectors().map(|c| c.name.clone()).collect::<Vec<_>>(),
        "providers": providers,
        "destination": m.destination.kind(),
        "max_parallel_connectors": m.max_parallel_connectors,
        "store_views_enabled": m.store_views.enabled,
        "reconcile_enabled": m.reconcile.enabled,
        "alert_webhook_configured": m.alert_webhook_url_env.is_some(),
    }));
    Ok(0)
}

fn reconcile(path: &Path, env: &HashMap<String, String>, strict: bool) -> Result<i32, CliError> {
    let m = load(path)?;
    let secrets = collect_secrets(&m, env);
    let ledger = SyncLedger::open(&m.state_root).map_err(|e| CliError::failure(e.to_string()))?;
    let run = if strict {
        run_reconcile_strict
    } else {
        run_reconcile
    };
    let mut receipt = match run(&m, env, Some(&ledger), None) {
        Ok(r) => r,
        Err(EngineError::MissingReferenceEnv) => {
            return Err(CliError::missing("missing reference environment"));
        }
        Err(EngineError::Destination) => {
            return Err(CliError::missing("destination is not enabled"));
        }
        Err(e) => return Err(CliError::failure(scrub_str(&e.to_string(), &secrets))),
    };
    // Decide from the typed receipt, never from a redacted JSON map. Strict mode never
    // passes below financial verification, including a disabled (`skipped`) reconcile.
    let certified = receipt.verification_level == VerificationLevel::FinanciallyVerified;
    if strict && !certified && receipt.status == "skipped" {
        receipt.status = "unverified";
    }
    let code = reconcile_exit_code(receipt.status);
    // Only the variable labels are free text; re-scrub them with the CLI's wider secret set.
    // Every other field (`schema`, `status`, `kind`, `checks`, ...) is a fixed protocol literal.
    for check in &mut receipt.checks {
        check.connector = scrub_str(&check.connector, &secrets);
        check.name = scrub_str(&check.name, &secrets);
    }
    if let Some(provenance) = &mut receipt.reference_provenance {
        provenance.reference_id = scrub_str(&provenance.reference_id, &secrets);
        provenance.scope = scrub_str(&provenance.scope, &secrets);
    }
    let mut result =
        serde_json::to_value(&receipt).map_err(|e| CliError::failure(e.to_string()))?;
    if m.alert_webhook_url_env.is_some() {
        let manager = archway_data_ops::AlertManager::from_manifest(&m, env, &secrets);
        result["alert"] = match manager.dispatch(&result, None) {
            Ok(outcome) => outcome.to_value(),
            Err(_) => json!({"sent": false, "error": "alert_dispatch_failed"}),
        };
    }
    print(&result);
    Ok(code)
}

/// `reconcile` exit code for a typed receipt status.
fn reconcile_exit_code(status: &str) -> i32 {
    match status {
        "ok" | "skipped" => 0,
        "mismatch" | "failed" => 1,
        _ => 2,
    }
}

struct DaemonOptions {
    metrics_addr: Option<SocketAddr>,
    poll_interval: f64,
    lease_owner: Option<String>,
    lease_ttl: Duration,
    max_ticks: Option<u64>,
    skip_unchanged: bool,
    engine: EngineArgs,
}

/// Best-effort warm-up of one worker per distinct `(venv, tenant)` of the enabled
/// connectors, so the first tick does not pay the cold spawn. Never fatal: a failure is
/// reported as a scrubbed stderr event and the tick spawns (or falls back) as usual.
fn prewarm_workers(
    rt: &tokio::runtime::Runtime,
    exec: &WorkerExecutor,
    manifest: &StoreManifest,
    secrets: &[String],
) {
    let mut keys: Vec<(PathBuf, String)> = manifest
        .enabled_connectors()
        .filter(|c| !c.kind.is_native())
        .map(|c| {
            (
                c.venv_python.clone(),
                format!("{}:{}", manifest.merchant_id, c.consumer_id),
            )
        })
        .collect();
    keys.sort();
    keys.dedup();
    for (venv, tenant) in keys {
        if let Err(e) = rt.block_on(exec.prewarm(venv, tenant, &[])) {
            eprintln!(
                "{}",
                json_line(&json!({
                    "event": "worker_prewarm_failed",
                    "error": head_chars(&scrub_str(&e.to_string(), secrets), 200),
                }))
            );
        }
    }
}

fn tick_summary(tick: u64, mode: &str, res: &Value) -> Value {
    // Why each skipped connector was skipped (`not_due`, `backfill_in_progress`,
    // `backfill_staging_unreadable`, ...), so a deferred or blocked sync is visible.
    let skipped: Vec<Value> = res
        .get("connectors")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|row| row.get("status").and_then(Value::as_str) == Some("skipped"))
        .map(|row| json!({"name": row.get("name"), "reason": row.get("reason")}))
        .collect();
    json!({
        "tick": tick,
        "mode": mode,
        "run_id": res.get("run_id").cloned().unwrap_or(Value::Null),
        "connectors_ok": res.get("connectors_ok").cloned().unwrap_or(json!(0)),
        "connectors_failed": res.get("connectors_failed").cloned().unwrap_or(json!(0)),
        "connectors_incomplete": res.get("connectors_incomplete").cloned().unwrap_or(json!(0)),
        "connectors_skipped": res.get("connectors_skipped").cloned().unwrap_or(json!(0)),
        "skipped": skipped,
    })
}

/// Scheduler loop: each tick runs due live syncs first, then (unless a stop was requested)
/// at most one bounded backfill pass for connectors that are not due. A connector with
/// pending backfill work (never seeded, chunks outstanding, or a staged backfill awaiting
/// promotion) defers its live sync from the first tick and drains its backfill instead,
/// one chunk per tick unless the manifest's `max_chunks_per_tick` says otherwise, so its
/// schedule never runs an oversized first live sync nor invalidates the staging
/// database; the live sync resumes when next due after the backfill promotes. Backfills also yield to any concurrent sync through the
/// per-connector live marker.
fn daemon(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    opts: DaemonOptions,
) -> Result<i32, CliError> {
    let rt = runtime()?;
    let leases = leases::DaemonLeases::open(&rt, manifest, env, opts.lease_owner, opts.lease_ttl)?;
    let exec = {
        let _guard = rt.enter();
        executor(opts.engine, manifest)?
    };
    let stop = Arc::new(AtomicBool::new(false));
    let (wake_tx, wake_rx) = mpsc::channel::<&'static str>();
    let signal_name = Arc::new(std::sync::Mutex::new(None::<&'static str>));
    {
        let stop = Arc::clone(&stop);
        let signal_name = Arc::clone(&signal_name);
        rt.spawn(async move {
            use tokio::signal::unix::{SignalKind, signal};
            let (Ok(mut term), Ok(mut int)) = (
                signal(SignalKind::terminate()),
                signal(SignalKind::interrupt()),
            ) else {
                return;
            };
            let name = tokio::select! {
                _ = term.recv() => "SIGTERM",
                _ = int.recv() => "SIGINT",
            };
            *signal_name
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(name);
            stop.store(true, Ordering::SeqCst);
            let _ = wake_tx.send(name);
        });
    }
    let orch = Orchestrator::writable(
        manifest,
        env,
        Workers {
            executor: &exec,
            handle: rt.handle().clone(),
        },
    )?
    .with_dag_skip_unchanged(opts.skip_unchanged)
    .with_leases(leases);
    let server = match opts.metrics_addr {
        None => None,
        Some(addr) => {
            let health = HealthOptions::from_env(env).map_err(CliError::failure)?;
            let state =
                MetricsState::new(manifest.clone(), health).with_worker_pool(exec.pool().cloned());
            let server = rt
                .block_on(MetricsServer::bind(addr, false, state.clone()))
                .map_err(|e| CliError::failure(e.to_string()))?;
            state.mark_ready();
            eprintln!(
                "{}",
                json_line(
                    &json!({"event": "metrics_listening", "addr": server.local_addr().to_string()})
                )
            );
            Some(server)
        }
    };

    if !opts.engine.subprocess && manifest.worker_pool.prewarm_on_start.unwrap_or(true) {
        prewarm_workers(&rt, &exec, manifest, orch.secrets());
    }

    let mut ticks: u64 = 0;
    let mut runs: VecDeque<Value> = VecDeque::with_capacity(100);
    let push = |v: Value, runs: &mut VecDeque<Value>| {
        if runs.len() == 100 {
            runs.pop_front();
        }
        runs.push_back(v);
    };
    while !stop.load(Ordering::SeqCst) {
        ticks += 1;
        match orch.run_sync(&[], false, false) {
            Ok(res) => push(tick_summary(ticks, "sync", &res), &mut runs),
            Err(e) => push(
                json!({"tick": ticks, "mode": "sync", "run_id": null, "daemon_tick_error": head_chars(&scrub_str(&e.message, orch.secrets()), 200)}),
                &mut runs,
            ),
        }
        if !stop.load(Ordering::SeqCst) {
            match orch.backfill_candidates() {
                Ok(names) if !names.is_empty() => {
                    match orch.run_backfill(&names, None, Some(1), false) {
                        Ok(res) => push(tick_summary(ticks, "backfill", &res), &mut runs),
                        Err(e) => push(
                            json!({"tick": ticks, "mode": "backfill", "run_id": null, "daemon_tick_error": head_chars(&scrub_str(&e.message, orch.secrets()), 200)}),
                            &mut runs,
                        ),
                    }
                }
                Ok(_) => {}
                Err(e) => push(
                    json!({"tick": ticks, "mode": "backfill", "run_id": null, "daemon_tick_error": head_chars(&scrub_str(&e.message, orch.secrets()), 200)}),
                    &mut runs,
                ),
            }
        }
        if opts.max_ticks.is_some_and(|max| ticks >= max) || stop.load(Ordering::SeqCst) {
            break;
        }
        if opts.poll_interval > 0.0 {
            let wait = Duration::from_secs_f64(opts.poll_interval);
            if let Err(mpsc::RecvTimeoutError::Disconnected) = wake_rx.recv_timeout(wait) {
                // No signal listener (registration failed): plain sleep, never a busy loop.
                std::thread::sleep(wait);
            }
        }
    }
    // Graceful drain: the in-flight tick has finished; stop warm workers and the server.
    rt.block_on(exec.shutdown());
    if let Some(server) = server {
        rt.block_on(server.shutdown());
    }
    let signal = *signal_name
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    print(&json!({
        "command": "daemon",
        "merchant_id": manifest.merchant_id,
        "ticks": ticks,
        "runs": Vec::from(runs),
        "status": "stopped",
        "stop_signal": signal,
        "warm_pool_shutdown": true,
    }));
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_pool_uses_the_schedule_and_replenishes_unless_disabled() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let doc = json!({
            "schema": "archway.sync-manifest/2", "merchant_id": "test",
            "work_root": root.join("work"), "state_root": root.join("state"),
            "receipt_dir": root.join("receipts"),
            "connectors": [{
                "name": "orders", "kind": "dlt_source", "provider": "dlt_source",
                "consumer_id": "test", "account_id": "test", "pipeline_name": "orders",
                "dataset_name": "src_orders", "database_filename": "orders.duckdb",
                "venv_python": std::env::current_exe().unwrap(),
                "source": {"entrypoint": {"mode": "module", "module": "orders"}, "args_template": []},
                "schedule": {"interval_seconds": 900}
            }]
        });
        let mut disabled = doc.clone();
        disabled["worker_pool"] = json!({"prewarm_on_start": false, "replenish_on_recycle": false});
        let engine = EngineArgs {
            warm_pool: false,
            subprocess: false,
        };
        for (input, replenish) in [(doc, true), (disabled, false)] {
            let manifest =
                archway_data_manifest::parse_manifest_bytes(input.to_string().as_bytes()).unwrap();
            let exec = executor(engine, &manifest).unwrap();
            let config = exec.pool().unwrap().config();
            assert_eq!(config.replenish_on_recycle, replenish);
            assert_eq!(config.idle_ttl, Duration::from_secs(1200));
        }
    }
}
