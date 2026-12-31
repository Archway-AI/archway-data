//! Loopback-only HTTP transport: `POST /mcp` (JSON-RPC) and `GET /healthz`.
//!
//! Binds `127.0.0.1:4121` by default and refuses a non-loopback address unless the caller
//! explicitly opts in. In loopback mode the `Host` header must name a loopback host
//! (DNS-rebinding defence), and `POST /mcp` requires `Content-Type: application/json`
//! plus a loopback (or absent) `Origin`, so a web page cannot drive it cross-origin.
//! Every response (success or rejection) carries `Cache-Control: no-store`,
//! `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY` and
//! `Referrer-Policy: no-referrer`.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::map_response;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::json;
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle};

use crate::protocol::McpServer;
use crate::{
    AGENT_SURFACE_CONTRACT, MAX_REQUEST_BYTES, McpError, McpServerConfig, SERVER_NAME,
    SERVER_VERSION,
};

/// Default bind address (loopback).
pub const DEFAULT_MCP_ADDR: &str = "127.0.0.1:4121";

#[derive(Debug, Clone)]
struct AppState {
    server: Arc<McpServer>,
    loopback_only: bool,
}

fn host_is_loopback(host: &str) -> bool {
    let name = if let Some(rest) = host.strip_prefix('[') {
        rest.split_once(']').map(|(h, _)| h).unwrap_or("")
    } else {
        host.rsplit_once(':').map_or(host, |(h, port)| {
            if port.bytes().all(|b| b.is_ascii_digit()) {
                h
            } else {
                host
            }
        })
    };
    name.eq_ignore_ascii_case("localhost")
        || name
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

fn origin_is_loopback(origin: &str) -> bool {
    origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"))
        .is_some_and(|rest| host_is_loopback(rest.split('/').next().unwrap_or("")))
}

/// Security headers attached to every HTTP response.
pub const SECURITY_HEADERS: [(header::HeaderName, &str); 4] = [
    (header::CACHE_CONTROL, "no-store"),
    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    (header::X_FRAME_OPTIONS, "DENY"),
    (header::REFERRER_POLICY, "no-referrer"),
];

async fn security_headers(mut response: Response) -> Response {
    let headers = response.headers_mut();
    for (name, value) in SECURITY_HEADERS {
        headers.insert(name, HeaderValue::from_static(value));
    }
    response
}

fn header_str(headers: &HeaderMap, name: header::HeaderName) -> Option<&str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

fn refuse(status: StatusCode, message: &'static str) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        json!({"error": message}).to_string(),
    )
        .into_response()
}

fn check_host(state: &AppState, headers: &HeaderMap) -> Result<(), Response> {
    if state.loopback_only && !header_str(headers, header::HOST).is_some_and(host_is_loopback) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "host must be a loopback address",
        ));
    }
    Ok(())
}

async fn healthz(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Err(r) = check_host(&state, &headers) {
        return r;
    }
    let body = json!({"status": "ok", "server": SERVER_NAME, "version": SERVER_VERSION, "contract": AGENT_SURFACE_CONTRACT});
    (
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

async fn mcp(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    if let Err(r) = check_host(&state, &headers) {
        return r;
    }
    if state.loopback_only
        && header_str(&headers, header::ORIGIN).is_some_and(|o| !origin_is_loopback(o))
    {
        return refuse(StatusCode::FORBIDDEN, "cross-origin requests are refused");
    }
    let json_type = header_str(&headers, header::CONTENT_TYPE)
        .and_then(|ct| ct.split(';').next())
        .is_some_and(|ct| ct.trim().eq_ignore_ascii_case("application/json"));
    if !json_type {
        return refuse(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "content-type must be application/json",
        );
    }
    let server = Arc::clone(&state.server);
    match tokio::task::spawn_blocking(move || server.handle_frame(&body)).await {
        Ok(Some(text)) => ([(header::CONTENT_TYPE, "application/json")], text).into_response(),
        Ok(None) => StatusCode::ACCEPTED.into_response(),
        Err(_) => refuse(StatusCode::INTERNAL_SERVER_ERROR, "internal error"),
    }
}

/// The MCP router (`POST /mcp`, `GET /healthz`) with a 1 MiB body limit and uniform
/// security headers on every response (including 404/405/413 rejections).
pub fn router(server: Arc<McpServer>, loopback_only: bool) -> Router {
    Router::new()
        .route("/mcp", post(mcp))
        .route("/healthz", get(healthz))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
        .layer(map_response(security_headers))
        .with_state(AppState {
            server,
            loopback_only,
        })
}

/// A running HTTP MCP server.
#[derive(Debug)]
pub struct McpHttpServer {
    addr: SocketAddr,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}

impl McpHttpServer {
    /// Bind `addr` (port `0` picks a free port) and serve in the background. Refuses a
    /// non-loopback address unless `allow_non_loopback` is set.
    pub async fn bind(
        config: McpServerConfig,
        addr: SocketAddr,
        allow_non_loopback: bool,
    ) -> Result<Self, McpError> {
        if !addr.ip().is_loopback() && !allow_non_loopback {
            return Err(McpError::Config(format!(
                "MCP HTTP server must bind a loopback address (got {}); opt in explicitly to expose it",
                addr.ip()
            )));
        }
        let server = Arc::new(McpServer::new(config)?);
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| McpError::io(format!("cannot bind MCP server on {addr}"), e))?;
        let addr = listener
            .local_addr()
            .map_err(|e| McpError::io("cannot read bound address", e))?;
        let app = router(server, !allow_non_loopback);
        let (shutdown, rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await
        });
        Ok(McpHttpServer {
            addr,
            shutdown,
            task,
        })
    }

    /// Bound address.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Serve until `stop` resolves, then drain in-flight requests for at most `drain`.
    /// Returns `stop`'s output only when the server drained cleanly. A server that exits
    /// on its own before `stop` (whether with an I/O error, a panic or `Ok`), fails while
    /// draining, or does not drain in time is an error.
    pub async fn run_until<F: Future>(
        self,
        stop: F,
        drain: Duration,
    ) -> Result<F::Output, McpError> {
        supervise(self.task, self.shutdown, stop, drain).await
    }

    /// Stop accepting connections and wait (without a deadline) for the server to drain.
    pub async fn shutdown(self) -> Result<(), McpError> {
        let _ = self.shutdown.send(());
        server_exit(self.task.await)
    }

    /// Serve until the server task ends, which only happens on failure.
    pub async fn wait(self) -> Result<(), McpError> {
        server_exit(self.task.await)?;
        Err(unexpected_exit())
    }
}

fn unexpected_exit() -> McpError {
    McpError::io(
        "MCP HTTP server stopped unexpectedly",
        std::io::Error::other("server exited before a stop signal"),
    )
}

/// Map the server task's outcome to a result.
fn server_exit(joined: Result<std::io::Result<()>, JoinError>) -> Result<(), McpError> {
    match joined {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(McpError::io("MCP HTTP server failed", e)),
        Err(e) => Err(McpError::io(
            "MCP HTTP server task failed",
            std::io::Error::other(if e.is_panic() {
                "panicked"
            } else {
                "cancelled"
            }),
        )),
    }
}

/// Race the server task against `stop`; on stop, signal graceful shutdown and wait at most
/// `drain` for the task. Separate from [`McpHttpServer`] so tests can inject a failing task.
async fn supervise<F: Future>(
    mut task: JoinHandle<std::io::Result<()>>,
    shutdown: oneshot::Sender<()>,
    stop: F,
    drain: Duration,
) -> Result<F::Output, McpError> {
    let output = tokio::select! {
        joined = &mut task => {
            server_exit(joined)?;
            return Err(unexpected_exit());
        }
        output = stop => output,
    };
    let _ = shutdown.send(());
    match tokio::time::timeout(drain, &mut task).await {
        Ok(joined) => server_exit(joined).map(|()| output),
        Err(_) => {
            task.abort();
            Err(McpError::io(
                "MCP HTTP server did not drain",
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "in-flight requests still running after {}s",
                        drain.as_secs()
                    ),
                ),
            ))
        }
    }
}

/// Bind and serve until the server fails (it never stops on its own).
pub async fn serve_http(
    config: McpServerConfig,
    addr: SocketAddr,
    allow_non_loopback: bool,
) -> Result<(), McpError> {
    McpHttpServer::bind(config, addr, allow_non_loopback)
        .await?
        .wait()
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_host_detection() {
        for ok in [
            "127.0.0.1:4121",
            "localhost:4121",
            "LOCALHOST",
            "[::1]:4121",
            "127.0.0.1",
        ] {
            assert!(host_is_loopback(ok), "{ok}");
        }
        for bad in [
            "evil.example:4121",
            "10.0.0.1:4121",
            "",
            "[::1",
            "127.0.0.1.evil.example",
        ] {
            assert!(!host_is_loopback(bad), "{bad}");
        }
        assert!(origin_is_loopback("http://localhost:3000"));
        assert!(!origin_is_loopback("https://evil.example"));
        assert!(!origin_is_loopback("null"));
        assert_eq!(DEFAULT_MCP_ADDR.parse::<SocketAddr>().unwrap().port(), 4121);
    }

    const DRAIN: Duration = Duration::from_secs(5);

    fn pending_stop() -> std::future::Pending<&'static str> {
        std::future::pending()
    }

    #[tokio::test]
    async fn supervise_propagates_a_server_error_before_stop() {
        let (tx, _rx) = oneshot::channel();
        let task = tokio::spawn(async { Err(std::io::Error::other("accept loop died")) });
        let err = supervise(task, tx, pending_stop(), DRAIN)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("MCP HTTP server failed: accept loop died"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn supervise_propagates_a_server_panic_and_an_unexpected_clean_exit() {
        let (tx, _rx) = oneshot::channel();
        let task = tokio::spawn(async { panic!("boom") });
        let err = supervise(task, tx, pending_stop(), DRAIN)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("task failed: panicked"), "{err}");

        let (tx, _rx) = oneshot::channel();
        let task = tokio::spawn(async { Ok(()) });
        let err = supervise(task, tx, pending_stop(), DRAIN)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("stopped unexpectedly"), "{err}");
    }

    #[tokio::test]
    async fn supervise_propagates_an_error_raised_while_draining() {
        let (tx, rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = rx.await;
            Err(std::io::Error::other("drain failed"))
        });
        let err = supervise(task, tx, async { "SIGTERM" }, DRAIN)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("drain failed"), "{err}");
    }

    #[tokio::test]
    async fn supervise_errors_when_the_drain_deadline_passes() {
        let (tx, _rx) = oneshot::channel::<()>();
        let task = tokio::spawn(std::future::pending::<std::io::Result<()>>());
        let err = supervise(task, tx, async { "SIGINT" }, Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("did not drain"), "{err}");
    }

    #[tokio::test]
    async fn supervise_returns_the_stop_value_after_a_clean_drain() {
        let (tx, rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = rx.await;
            Ok(())
        });
        assert_eq!(
            supervise(task, tx, async { "SIGTERM" }, DRAIN)
                .await
                .unwrap(),
            "SIGTERM"
        );
    }

    #[tokio::test]
    async fn run_until_drains_a_real_server() {
        let dir = tempfile::tempdir().unwrap();
        let config = McpServerConfig::new(dir.path().join("archway.sync.json"));
        let server = McpHttpServer::bind(config, "127.0.0.1:0".parse().unwrap(), false)
            .await
            .unwrap();
        assert_eq!(server.run_until(async { 7 }, DRAIN).await.unwrap(), 7);
    }
}
