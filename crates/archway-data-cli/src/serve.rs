//! Long-running servers for the dashboard, local setup wizard and MCP, plus the one-shot
//! `mcp install` client configurator.
//!
//! Like `daemon`, a server prints one startup JSON line to stderr, drains on SIGTERM/SIGINT
//! and then prints one `"status": "stopped"` result line to stdout. The exception is
//! `mcp --stdio`, whose stdout carries JSON-RPC frames only.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use archway_data_core::scrub_str;
use archway_data_manifest::{StoreManifest, load_manifest};
use archway_data_mcp::install::{DEFAULT_SERVER_NAME, InstallClient, InstallOptions, install};
use archway_data_mcp::{McpHttpServer, McpServerConfig};
use archway_data_ops::HealthOptions;
use serde_json::{Value, json};
use tokio::signal::unix::{Signal, SignalKind, signal};

use crate::util::{CliError, collect_secrets, json_line};

/// How long in-flight requests may take to finish after a stop signal.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// SIGTERM/SIGINT listeners, registered before any socket is bound.
struct StopSignals {
    term: Signal,
    int: Signal,
}

impl StopSignals {
    fn register() -> Result<Self, CliError> {
        let failed =
            |e: std::io::Error| CliError::failure(format!("cannot install signal handlers: {e}"));
        Ok(StopSignals {
            term: signal(SignalKind::terminate()).map_err(failed)?,
            int: signal(SignalKind::interrupt()).map_err(failed)?,
        })
    }

    async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.term.recv() => "SIGTERM",
            _ = self.int.recv() => "SIGINT",
        }
    }
}

fn listening(event: &str, addr: SocketAddr) {
    eprintln!(
        "{}",
        json_line(
            &json!({"event": event, "addr": addr.to_string(), "url": format!("http://{addr}/")})
        )
    );
}

/// Printed only after the server drained cleanly (every failure exits non-zero instead).
fn stopped(command: &str, signal: &str) {
    println!(
        "{}",
        json_line(
            &json!({"command": command, "status": "stopped", "stop_signal": signal, "drained": true})
        )
    );
}

/// `archway-data ui`: serve the read-only dashboard for one validated manifest.
pub fn ui(
    manifest: StoreManifest,
    env: &HashMap<String, String>,
    addr: SocketAddr,
    allow_non_loopback: bool,
) -> Result<i32, CliError> {
    let options = HealthOptions::from_env(env).map_err(CliError::failure)?;
    let signal = dashboard(manifest, options, addr, allow_non_loopback, |local| {
        listening("ui_listening", local);
    })?;
    stopped("ui", signal);
    Ok(0)
}

pub(super) fn dashboard(
    manifest: StoreManifest,
    options: HealthOptions,
    addr: SocketAddr,
    allow_non_loopback: bool,
    ready: impl FnOnce(SocketAddr),
) -> Result<&'static str, CliError> {
    http_server(addr, allow_non_loopback, ready, |local| {
        Ok(archway_data_ui::router_at(manifest, options, local))
    })
}

pub fn setup(
    dir: PathBuf,
    addr: SocketAddr,
    env: &HashMap<String, String>,
) -> Result<i32, CliError> {
    let service = crate::setup::CliSetupService::new(dir, env)?;
    let signal = http_server(
        addr,
        false,
        |local| listening("setup_listening", local),
        |local| archway_data_ui::setup::router_at(std::sync::Arc::new(service), local),
    )?;
    stopped("setup", signal);
    Ok(0)
}

fn http_server(
    addr: SocketAddr,
    allow_non_loopback: bool,
    ready: impl FnOnce(SocketAddr),
    router: impl FnOnce(SocketAddr) -> std::io::Result<axum::Router>,
) -> Result<&'static str, CliError> {
    crate::runtime()?.block_on(async move {
        let mut signals = StopSignals::register()?;
        let listener = archway_data_ui::bind(addr, allow_non_loopback)
            .await
            .map_err(|e| CliError::failure(format!("cannot bind UI on {addr}: {e}")))?;
        let local = listener
            .local_addr()
            .map_err(|e| CliError::failure(format!("cannot read UI address: {e}")))?;
        let app = router(local).map_err(crate::cli_error)?;
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = stop_rx.await;
                })
                .await
        });
        ready(local);
        supervise("UI", task, stop_tx, signals.recv(), DRAIN_TIMEOUT).await
    })
}

/// Run a spawned server until it exits or `stop` resolves, then trigger its graceful
/// shutdown and wait up to `drain` for it. An exit before any stop signal, a server error
/// while draining, a panicked or cancelled task, and a drain timeout (which aborts the task)
/// are all errors (non-zero exit); only a server that returned `Ok` in time yields the stop
/// signal's name.
async fn supervise<E: std::fmt::Display>(
    label: &str,
    mut task: tokio::task::JoinHandle<Result<(), E>>,
    stop_tx: tokio::sync::oneshot::Sender<()>,
    stop: impl std::future::Future<Output = &'static str>,
    drain: Duration,
) -> Result<&'static str, CliError> {
    let signal = tokio::select! {
        ended = &mut task => {
            let detail = match ended {
                Ok(Ok(())) => "server exited".to_string(),
                Ok(Err(e)) => e.to_string(),
                Err(e) => e.to_string(),
            };
            return Err(CliError::failure(format!("{label} server stopped unexpectedly: {detail}")));
        }
        name = stop => name,
    };
    let _ = stop_tx.send(());
    match tokio::time::timeout(drain, &mut task).await {
        Ok(Ok(Ok(()))) => Ok(signal),
        Ok(Ok(Err(e))) => Err(CliError::failure(format!(
            "{label} server failed while draining after {signal}: {e}"
        ))),
        Ok(Err(e)) => Err(CliError::failure(format!(
            "{label} server task failed while draining after {signal}: {e}"
        ))),
        Err(_) => {
            task.abort();
            Err(CliError::failure(format!(
                "{label} server did not drain within {}s after {signal}",
                drain.as_secs()
            )))
        }
    }
}

/// `mcp` transport.
pub enum McpTransport {
    Stdio,
    Http {
        addr: SocketAddr,
        allow_non_loopback: bool,
    },
}

/// `mcp` options beyond the transport.
pub struct McpOptions {
    pub manifest_path: PathBuf,
    pub allow_scaffold_root: Option<PathBuf>,
    pub max_query_rows: usize,
    pub max_response_bytes: usize,
}

/// `archway-data mcp`: the MCP agent surface pinned to one validated manifest.
pub fn mcp(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    opts: McpOptions,
    transport: McpTransport,
) -> Result<i32, CliError> {
    let secrets = collect_secrets(manifest, env);
    let config = McpServerConfig {
        manifest_path: opts.manifest_path,
        allow_scaffold_root: opts.allow_scaffold_root,
        max_query_rows: opts.max_query_rows,
        max_response_bytes: opts.max_response_bytes,
        secret_values: secrets.clone(),
    };
    config
        .validate()
        .map_err(|e| CliError::failure(scrub_str(&e.to_string(), &secrets)))?;
    let fail =
        |e: archway_data_mcp::McpError| CliError::failure(scrub_str(&e.to_string(), &secrets));
    match transport {
        // stdout is the JSON-RPC channel: no banner, no result line. EOF on stdin ends the session.
        McpTransport::Stdio => archway_data_mcp::run_stdio(config)
            .map(|()| 0)
            .map_err(fail),
        McpTransport::Http {
            addr,
            allow_non_loopback,
        } => crate::runtime()?.block_on(async move {
            let mut signals = StopSignals::register()?;
            let server = McpHttpServer::bind(config, addr, allow_non_loopback)
                .await
                .map_err(fail)?;
            listening("mcp_listening", server.local_addr());
            // Server failure, panic or a drain timeout exits non-zero; "stopped" means drained.
            let signal = server
                .run_until(signals.recv(), DRAIN_TIMEOUT)
                .await
                .map_err(fail)?;
            stopped("mcp", signal);
            Ok(0)
        }),
    }
}

/// `mcp install --client` value.
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "dispatched by the main.rs mcp hook")
)]
pub enum McpClientArg {
    /// Claude Code (`~/.claude.json`), or Claude Desktop with `--desktop`.
    Claude,
    /// Cursor (`~/.cursor/mcp.json`).
    Cursor,
    /// Codex CLI (`~/.codex/config.toml`).
    Codex,
}

impl From<McpClientArg> for InstallClient {
    fn from(value: McpClientArg) -> Self {
        match value {
            McpClientArg::Claude => InstallClient::Claude,
            McpClientArg::Cursor => InstallClient::Cursor,
            McpClientArg::Codex => InstallClient::Codex,
        }
    }
}

/// `archway-data mcp install`: register this binary as a stdio MCP server pinned to one
/// validated manifest. Dry run unless `--write`.
#[derive(clap::Args, Debug, Clone)]
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "dispatched by the main.rs mcp hook")
)]
pub struct McpInstallArgs {
    /// MCP client to configure.
    #[arg(long, value_enum)]
    pub client: McpClientArg,
    /// Manifest the server is pinned to (validated, stored as an absolute path).
    #[arg(long)]
    pub manifest: PathBuf,
    /// MCP server name ([A-Za-z0-9_-]{1,64}).
    #[arg(long, default_value = DEFAULT_SERVER_NAME)]
    pub name: String,
    /// Configure Claude Desktop instead of Claude Code (--client claude only).
    #[arg(long)]
    pub desktop: bool,
    /// Edit this file instead of the client's default config.
    #[arg(long)]
    pub config_path: Option<PathBuf>,
    /// Print the planned change without touching disk (the default).
    #[arg(long, conflicts_with = "write")]
    pub dry_run: bool,
    /// Apply the change: 0600 atomic write with a timestamped 0600 .bak of the old file.
    #[arg(long)]
    pub write: bool,
}

/// `archway-data mcp` subcommands. Hook: add `#[command(subcommand)] action:
/// Option<serve::McpCommand>` to `Command::Mcp` (with `args_conflicts_with_subcommands`
/// and `manifest` made optional) and dispatch `Some(McpCommand::Install(a))` to
/// [`run_mcp_install`].
#[derive(clap::Subcommand, Debug, Clone)]
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "dispatched by the main.rs mcp hook")
)]
pub enum McpCommand {
    /// Register archway-data as an MCP server for Claude, Cursor or Codex.
    Install(McpInstallArgs),
}

/// Run `mcp install` and print its JSON report line on stdout.
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "dispatched by the main.rs mcp hook")
)]
pub fn run_mcp_install(
    args: &McpInstallArgs,
    env: &HashMap<String, String>,
) -> Result<i32, CliError> {
    let exe = std::env::current_exe()
        .and_then(std::fs::canonicalize)
        .map_err(|e| {
            CliError::failure(format!("cannot resolve the archway-data executable: {e}"))
        })?;
    let report = mcp_install(args, env, &exe)?;
    println!("{}", json_line(&report));
    Ok(0)
}

fn absolute(path: &std::path::Path, what: &str) -> Result<PathBuf, CliError> {
    std::path::absolute(path).map_err(|e| CliError::failure(format!("cannot resolve {what}: {e}")))
}

#[cfg_attr(
    not(test),
    allow(dead_code, reason = "dispatched by the main.rs mcp hook")
)]
fn mcp_install(
    args: &McpInstallArgs,
    env: &HashMap<String, String>,
    exe: &std::path::Path,
) -> Result<Value, CliError> {
    let manifest = std::fs::canonicalize(&args.manifest)
        .map_err(|e| CliError::failure(format!("cannot resolve --manifest: {e}")))?;
    // Only a manifest that validates is ever registered.
    load_manifest(&manifest).map_err(|e| {
        CliError::failure(format!(
            "--manifest failed validation ({}): {e}",
            e.diagnostic_code()
        ))
    })?;
    let config_path = args
        .config_path
        .as_deref()
        .map(|p| absolute(p, "--config-path"))
        .transpose()?;
    let home = match env.get("HOME").filter(|h| !h.is_empty()) {
        Some(h) => PathBuf::from(h),
        None if config_path.is_some() => PathBuf::from("/"),
        None => return Err(CliError::failure("HOME is not set; pass --config-path")),
    };
    if config_path.is_none() && !home.is_absolute() {
        return Err(CliError::failure("HOME must be an absolute path"));
    }
    let opts = InstallOptions {
        client: args.client.into(),
        manifest_path: manifest,
        server_name: args.name.clone(),
        desktop: args.desktop,
        config_path,
        write: args.write && !args.dry_run,
        command: exe.to_path_buf(),
        home,
    };
    install(&opts)
        .map(|r| r.to_value())
        .map_err(|e| CliError::failure(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// A fake server that waits for shutdown, then finishes with `outcome`.
    fn server(
        outcome: Result<(), &'static str>,
    ) -> (
        tokio::task::JoinHandle<Result<(), &'static str>>,
        oneshot::Sender<()>,
    ) {
        let (tx, rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = rx.await;
            outcome
        });
        (task, tx)
    }

    #[test]
    fn clean_drain_reports_drained() {
        rt().block_on(async {
            let (task, tx) = server(Ok(()));
            let got = supervise("UI", task, tx, async { "SIGTERM" }, DRAIN_TIMEOUT).await;
            assert_eq!(got.unwrap(), "SIGTERM");
        });
    }

    #[test]
    fn server_error_while_draining_is_propagated() {
        rt().block_on(async {
            let (task, tx) = server(Err("accept loop failed"));
            let err = supervise("UI", task, tx, async { "SIGINT" }, DRAIN_TIMEOUT)
                .await
                .unwrap_err();
            assert_ne!(err.code, 0);
            assert!(
                err.message.contains("accept loop failed"),
                "{}",
                err.message
            );
        });
    }

    #[test]
    fn panicked_server_task_is_propagated() {
        rt().block_on(async {
            let (tx, rx) = oneshot::channel::<()>();
            let task = tokio::spawn(async move {
                let _ = rx.await;
                if true {
                    panic!("boom");
                }
                Ok::<(), &'static str>(())
            });
            let err = supervise("UI", task, tx, async { "SIGTERM" }, DRAIN_TIMEOUT)
                .await
                .unwrap_err();
            assert!(err.message.contains("task failed"), "{}", err.message);
        });
    }

    #[test]
    fn unexpected_server_exit_before_a_signal_is_an_error() {
        rt().block_on(async {
            let task = tokio::spawn(async { Err::<(), _>("bind lost") });
            let (tx, _rx) = oneshot::channel::<()>();
            let err = supervise(
                "UI",
                task,
                tx,
                std::future::pending::<&'static str>(),
                DRAIN_TIMEOUT,
            )
            .await
            .unwrap_err();
            assert!(
                err.message.contains("stopped unexpectedly: bind lost"),
                "{}",
                err.message
            );
        });
    }

    #[test]
    fn drain_timeout_is_an_error() {
        rt().block_on(async {
            let task = tokio::spawn(std::future::pending::<Result<(), &'static str>>());
            let (tx, _rx) = oneshot::channel::<()>();
            let err = supervise(
                "UI",
                task,
                tx,
                async { "SIGTERM" },
                Duration::from_millis(20),
            )
            .await
            .unwrap_err();
            assert!(err.message.contains("did not drain"), "{}", err.message);
        });
    }

    // ------------------------------------------------------------ mcp install

    use std::os::unix::fs::{PermissionsExt, symlink};

    struct InstallFx {
        _tmp: tempfile::TempDir,
        root: PathBuf,
        manifest: PathBuf,
        env: HashMap<String, String>,
        exe: PathBuf,
    }

    fn install_fixture() -> InstallFx {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        std::fs::write(
            root.join("source.json"),
            json!({
                "schema": "archway.rest-source/1", "name": "sales", "base_url": "https://api.example.com",
                "auth": {"type": "bearer", "env": "SALES_KEY"},
                "streams": [{"name": "items", "path": "/items"}]
            })
            .to_string(),
        )
        .unwrap();
        let manifest = root.join("manifest.json");
        std::fs::write(
            &manifest,
            json!({
                "schema": "archway.sync-manifest/2", "merchant_id": "example-store",
                "work_root": root.join("work"), "state_root": root.join("state"),
                "receipt_dir": root.join("receipts"),
                "connectors": [{
                    "name": "sales", "kind": "rest_source", "spec_path": "source.json",
                    "dataset_name": "src_sales", "database_filename": "sales_raw.duckdb",
                    "schedule": {"interval_seconds": 3600}
                }]
            })
            .to_string(),
        )
        .unwrap();
        let home = root.join("home");
        std::fs::create_dir(&home).unwrap();
        let env = HashMap::from([("HOME".to_string(), home.to_string_lossy().into_owned())]);
        InstallFx {
            exe: root.join("bin/archway-data"),
            _tmp: tmp,
            root,
            manifest,
            env,
        }
    }

    fn install_args(fx: &InstallFx, client: McpClientArg) -> McpInstallArgs {
        McpInstallArgs {
            client,
            manifest: fx.manifest.clone(),
            name: DEFAULT_SERVER_NAME.into(),
            desktop: false,
            config_path: None,
            dry_run: false,
            write: false,
        }
    }

    fn mode(path: &std::path::Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn install_dry_run_is_the_default_and_touches_nothing() {
        let fx = install_fixture();
        let report =
            mcp_install(&install_args(&fx, McpClientArg::Cursor), &fx.env, &fx.exe).unwrap();
        let home = fx.root.join("home");
        assert_eq!(report["status"], "would_added");
        assert_eq!(report["dry_run"], true);
        assert_eq!(report["written"], false);
        assert_eq!(report["config_path"], json!(home.join(".cursor/mcp.json")));
        let snippet: Value = serde_json::from_str(report["snippet"].as_str().unwrap()).unwrap();
        assert_eq!(
            snippet["mcpServers"]["archway-data"],
            json!({"command": fx.exe, "args": ["mcp", "--manifest", fx.manifest]})
        );
        assert!(report["diff"].as_str().unwrap().starts_with("+ {"));
        assert!(!home.join(".cursor").exists());
    }

    #[test]
    fn install_claude_write_is_atomic_0600_idempotent_and_backed_up() {
        let fx = install_fixture();
        let config = fx.root.join("home/.claude.json");
        std::fs::write(
            &config,
            r#"{"numStartups": 12, "mcpServers": {"other": {"command": "other-server"}}}"#,
        )
        .unwrap();
        let mut args = install_args(&fx, McpClientArg::Claude);
        args.write = true;
        let first = mcp_install(&args, &fx.env, &fx.exe).unwrap();
        assert_eq!(first["status"], "added");
        assert_eq!(first["other_servers"], json!(["other"]));
        let backup = PathBuf::from(first["backup_path"].as_str().unwrap());
        assert!(
            backup
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .ends_with(".bak")
        );
        assert_eq!(mode(&backup), 0o600);
        assert!(
            std::fs::read_to_string(&backup)
                .unwrap()
                .contains("other-server")
        );
        assert_eq!(mode(&config), 0o600);
        let doc: Value = serde_json::from_str(&std::fs::read_to_string(&config).unwrap()).unwrap();
        assert_eq!(doc["numStartups"], 12);
        assert_eq!(
            doc["mcpServers"]["other"],
            json!({"command": "other-server"})
        );
        assert_eq!(doc["mcpServers"]["archway-data"]["type"], "stdio");

        let before = std::fs::read(&config).unwrap();
        let second = mcp_install(&args, &fx.env, &fx.exe).unwrap();
        assert_eq!(second["status"], "unchanged");
        assert_eq!(second["backup_path"], Value::Null);
        assert_eq!(std::fs::read(&config).unwrap(), before);
        let backups = std::fs::read_dir(fx.root.join("home"))
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".bak")
            })
            .count();
        assert_eq!(backups, 1);
    }

    #[test]
    fn install_codex_upserts_a_toml_section() {
        let fx = install_fixture();
        let config = fx.root.join("home/.codex/config.toml");
        std::fs::create_dir_all(config.parent().unwrap()).unwrap();
        std::fs::write(
            &config,
            "model = \"o4\"\n\n[mcp_servers.other]\ncommand = \"x\"\n",
        )
        .unwrap();
        let mut args = install_args(&fx, McpClientArg::Codex);
        args.write = true;
        let report = mcp_install(&args, &fx.env, &fx.exe).unwrap();
        assert_eq!(report["format"], "toml");
        assert_eq!(report["status"], "added");
        let text = std::fs::read_to_string(&config).unwrap();
        assert!(text.starts_with("model = \"o4\"\n\n[mcp_servers.other]\ncommand = \"x\"\n"));
        assert!(text.contains("[mcp_servers.archway-data]\ncommand = \""));
        assert!(text.contains(&format!("\"--manifest\", \"{}\"]", fx.manifest.display())));
        assert_eq!(
            mcp_install(&args, &fx.env, &fx.exe).unwrap()["status"],
            "unchanged"
        );
    }

    #[test]
    fn install_refuses_symlinks_bad_flags_and_invalid_manifests() {
        let fx = install_fixture();
        let real = fx.root.join("real.json");
        std::fs::write(&real, "{}").unwrap();
        let link = fx.root.join("home/link.json");
        symlink(&real, &link).unwrap();
        let mut args = install_args(&fx, McpClientArg::Cursor);
        args.config_path = Some(link);
        args.write = true;
        let err = mcp_install(&args, &fx.env, &fx.exe).unwrap_err();
        assert!(err.message.contains("symlink"), "{}", err.message);
        assert_eq!(std::fs::read_to_string(&real).unwrap(), "{}");

        let linked_dir = fx.root.join("home/linked");
        symlink(fx.root.join("home"), &linked_dir).unwrap();
        args.config_path = Some(linked_dir.join("mcp.json"));
        assert!(mcp_install(&args, &fx.env, &fx.exe).is_err());

        let mut args = install_args(&fx, McpClientArg::Cursor);
        args.desktop = true;
        assert!(
            mcp_install(&args, &fx.env, &fx.exe)
                .unwrap_err()
                .message
                .contains("--desktop")
        );

        let mut args = install_args(&fx, McpClientArg::Claude);
        args.name = "bad.name".into();
        assert!(mcp_install(&args, &fx.env, &fx.exe).is_err());

        std::fs::write(&fx.manifest, "{}").unwrap();
        let err =
            mcp_install(&install_args(&fx, McpClientArg::Claude), &fx.env, &fx.exe).unwrap_err();
        assert!(err.message.contains("validation"), "{}", err.message);
    }

    #[test]
    fn run_mcp_install_prints_a_dry_run_report() {
        let fx = install_fixture();
        let mut args = install_args(&fx, McpClientArg::Codex);
        let target = fx.root.join("home/codex.toml");
        args.config_path = Some(target.clone());
        args.dry_run = true;
        assert_eq!(run_mcp_install(&args, &fx.env).unwrap(), 0);
        assert!(!target.exists());
    }

    #[test]
    fn install_args_parse_with_clap() {
        use clap::Parser;
        #[derive(Parser)]
        struct Probe {
            #[command(subcommand)]
            command: McpCommand,
        }
        let probe = Probe::try_parse_from([
            "mcp",
            "install",
            "--client",
            "codex",
            "--manifest",
            "m.json",
            "--write",
        ])
        .unwrap();
        let McpCommand::Install(args) = probe.command;
        assert_eq!(args.client, McpClientArg::Codex);
        assert_eq!(args.name, "archway-data");
        assert!(args.write && !args.dry_run);
        assert!(
            Probe::try_parse_from([
                "mcp",
                "install",
                "--client",
                "claude",
                "--manifest",
                "m",
                "--write",
                "--dry-run"
            ])
            .is_err()
        );
    }
}
