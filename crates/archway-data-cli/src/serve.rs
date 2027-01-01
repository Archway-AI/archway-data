//! Long-running servers for the dashboard, local setup wizard and MCP.
//!
//! Like `daemon`, a server prints one startup JSON line to stderr, drains on SIGTERM/SIGINT
//! and then prints one `"status": "stopped"` result line to stdout. The exception is
//! `mcp --stdio`, whose stdout carries JSON-RPC frames only.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use archway_data_core::scrub_str;
use archway_data_manifest::StoreManifest;
use archway_data_mcp::{McpHttpServer, McpServerConfig};
use archway_data_ops::HealthOptions;
use serde_json::json;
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
}
