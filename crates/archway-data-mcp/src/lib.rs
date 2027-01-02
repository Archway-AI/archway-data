//! Governed native Model Context Protocol server for `archway-data`
//! (contract tag `archway.agent-surface.v1`).
//!
//! * [`protocol`] — JSON-RPC 2.0 / MCP `2024-11-05` dispatcher ([`McpServer`]).
//! * [`stdio`] — newline-delimited transport over any `BufRead` / `Write` pair.
//! * [`http`] — loopback-only Axum transport (`POST /mcp`, `GET /healthz`).
//! * [`tools`] — the fourteen governed agent tools. Twelve are strictly read-only
//!   (including `data_commerce_metrics`, `data_shadow_diff` and the dry-run preview of
//!   `data_generate_from_openapi`); `data_scaffold_source` and `data_generate_from_openapi`
//!   with an `output_dir` only write files when scaffolding is explicitly enabled.
//! * [`resources`] — read-only `archway://schema/*`, `archway://erd-audit/*` and
//!   `archway://freshness` resources.
//! * [`install`] — one-command MCP client configuration for Claude, Cursor and Codex.
#![forbid(unsafe_code)]

mod commerce;
pub mod http;
pub mod install;
mod paths;
pub mod protocol;
mod query;
pub mod resources;
mod shadow;
pub mod stdio;
pub mod tools;

use std::path::PathBuf;

pub use http::{DEFAULT_MCP_ADDR, McpHttpServer, router, serve_http};
pub use protocol::McpServer;
pub use stdio::{run_stdio, serve_stdio};

/// MCP protocol revision spoken by this server.
pub const PROTOCOL_VERSION: &str = "2024-11-05";
/// `serverInfo.name`.
pub const SERVER_NAME: &str = "archway-data";
/// `serverInfo.version`.
pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");
/// Agent surface contract tag.
pub const AGENT_SURFACE_CONTRACT: &str = "archway.agent-surface.v1";
/// Largest accepted JSON-RPC request frame (1 MiB).
pub const MAX_REQUEST_BYTES: usize = 1024 * 1024;
/// Default `data_query_analytics` row cap.
pub const DEFAULT_MAX_QUERY_ROWS: usize = 500;
/// Hard ceiling for any configured row cap.
pub const HARD_MAX_QUERY_ROWS: usize = 1000;
/// Default cap on every serialized JSON-RPC reply (single response or whole batch array).
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 65_536;
/// Smallest configurable response cap. Large enough that the compact `id: null` oversize
/// error always fits, so no reply can ever exceed the cap.
pub const MIN_RESPONSE_BYTES: usize = 1024;
/// Largest configurable response cap.
pub const MAX_RESPONSE_BYTES: usize = MAX_REQUEST_BYTES;

/// Errors raised while configuring or running a transport. Never carries secret values.
#[derive(Debug, thiserror::Error)]
pub enum McpError {
    /// Invalid server configuration.
    #[error("invalid MCP server configuration: {0}")]
    Config(String),
    /// Transport I/O failure.
    #[error("{context}: {source}")]
    Io {
        /// What was being attempted.
        context: String,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
}

impl McpError {
    pub(crate) fn io(context: impl Into<String>, source: std::io::Error) -> Self {
        McpError::Io {
            context: context.into(),
            source,
        }
    }
}

/// Pinned server configuration. Every tool resolves files from `manifest_path` only;
/// callers can never supply a database or receipt path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpServerConfig {
    /// The tenant manifest every tool is pinned to.
    pub manifest_path: PathBuf,
    /// Root `data_scaffold_source` may draft into (`None` disables the tool).
    pub allow_scaffold_root: Option<PathBuf>,
    /// `data_query_analytics` row cap (`1..=1000`, default `500`).
    pub max_query_rows: usize,
    /// Cap on every reply's exact wire bytes (`1024..=1 MiB`, default `65536`): the UTF-8
    /// JSON of a single response, or of a whole batch array including `[`, `,` and `]`, for
    /// every method and error. The stdio newline is not counted. A single response that does
    /// not fit becomes a compact `-32603` error with the caller's `id` (or `id: null` if even
    /// that cannot fit); a batch that does not fit becomes one `id: null` `-32603` error.
    pub max_response_bytes: usize,
    /// Extra literal secret values scrubbed from every tool result, in addition to the
    /// values of the manifest's credential environment variables.
    pub secret_values: Vec<String>,
}

impl McpServerConfig {
    /// Defaults pinned to `manifest_path` (scaffolding disabled).
    pub fn new(manifest_path: impl Into<PathBuf>) -> Self {
        McpServerConfig {
            manifest_path: manifest_path.into(),
            allow_scaffold_root: None,
            max_query_rows: DEFAULT_MAX_QUERY_ROWS,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            secret_values: Vec::new(),
        }
    }

    /// Check bounds. Called by [`McpServer::new`].
    pub fn validate(&self) -> Result<(), McpError> {
        if self.manifest_path.as_os_str().is_empty() {
            return Err(McpError::Config("manifest_path must not be empty".into()));
        }
        if !(1..=HARD_MAX_QUERY_ROWS).contains(&self.max_query_rows) {
            return Err(McpError::Config(format!(
                "max_query_rows must be in [1, {HARD_MAX_QUERY_ROWS}]"
            )));
        }
        if !(MIN_RESPONSE_BYTES..=MAX_RESPONSE_BYTES).contains(&self.max_response_bytes) {
            return Err(McpError::Config(format!(
                "max_response_bytes must be in [{MIN_RESPONSE_BYTES}, {MAX_RESPONSE_BYTES}]"
            )));
        }
        if let Some(root) = &self.allow_scaffold_root
            && !root.is_absolute()
        {
            return Err(McpError::Config(
                "allow_scaffold_root must be an absolute path".into(),
            ));
        }
        Ok(())
    }
}
