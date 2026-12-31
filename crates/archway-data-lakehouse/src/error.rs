//! Structured, closed-code lakehouse errors.
//!
//! No variant ever carries a raw HTTP response body, a request header value, a URL query
//! string, a bearer token, an access key, a signing key or a signature. Free-form fields
//! hold only `&'static str` diagnostics or validated identifiers (namespace, table and
//! column names), so `Display` and `Debug` are safe to log and to put in receipts.

use archway_data_destinations::{DestinationError, TransportErrorCode, TransportFailure};

/// Transport-level failure class (connection never produced an HTTP status).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransportKind {
    /// TCP / TLS connect failed.
    Connect,
    /// The request or response timed out.
    Timeout,
    /// Sending the request failed.
    Request,
    /// Reading the response body failed or exceeded its bound.
    Body,
}

impl TransportKind {
    /// Stable spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            TransportKind::Connect => "connect",
            TransportKind::Timeout => "timeout",
            TransportKind::Request => "request",
            TransportKind::Body => "body",
        }
    }
}

impl std::fmt::Display for TransportKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Errors raised by the object store, the Iceberg REST client and the publisher.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LakehouseError {
    /// Configuration is invalid.
    #[error("invalid lakehouse configuration: {0}")]
    InvalidConfig(&'static str),
    /// A bucket, key, prefix or URI failed validation (traversal, control chars, ...).
    #[error("invalid object location: {0}")]
    InvalidLocation(&'static str),
    /// Plain HTTP (or a non-loopback HTTP endpoint) was refused.
    #[error("insecure transport refused: {0}")]
    InsecureTransport(&'static str),
    /// A conditional request failed (`409` / `412`): the object already exists.
    #[error("{operation}: precondition failed (HTTP {status}); object already exists")]
    PreconditionFailed {
        /// Operation.
        operation: &'static str,
        /// HTTP status (`409` or `412`).
        status: u16,
    },
    /// The resource does not exist.
    #[error("{operation}: not found")]
    NotFound {
        /// Operation.
        operation: &'static str,
    },
    /// Credentials were rejected (`401` / `403`).
    #[error("{operation}: authentication or authorization rejected (HTTP {status})")]
    AuthRejected {
        /// Operation.
        operation: &'static str,
        /// HTTP status.
        status: u16,
    },
    /// Throttled / unavailable (`429` / `503`) after the bounded retry budget.
    #[error("{operation}: throttled or unavailable (HTTP {status}) after {attempts} attempt(s)")]
    Unavailable {
        /// Operation.
        operation: &'static str,
        /// Last HTTP status.
        status: u16,
        /// Attempts made.
        attempts: u32,
    },
    /// Any other non-success HTTP status (body discarded unread).
    #[error("{operation}: unexpected HTTP status {status}")]
    HttpStatus {
        /// Operation.
        operation: &'static str,
        /// HTTP status.
        status: u16,
    },
    /// No HTTP status was obtained.
    #[error("{operation}: transport failure ({kind})")]
    Transport {
        /// Operation.
        operation: &'static str,
        /// Failure class.
        kind: TransportKind,
    },
    /// The server answered with something unparseable or inconsistent.
    #[error("{operation}: invalid response ({reason})")]
    InvalidResponse {
        /// Operation.
        operation: &'static str,
        /// Fixed diagnostic.
        reason: &'static str,
    },
    /// A stored object does not match the bytes that were uploaded.
    #[error("{operation}: SHA-256 / length verification failed")]
    ChecksumMismatch {
        /// Operation.
        operation: &'static str,
    },
    /// The Iceberg REST catalog refused the optimistic-concurrency commit (`409`).
    #[error(
        "iceberg commit conflict on table {table}: a concurrent writer advanced the table; nothing was overwritten"
    )]
    CommitConflict {
        /// `namespace.table`.
        table: String,
    },
    /// The commit was sent but its outcome is unknown (`500` / `502` / `504` / transport loss).
    #[error("iceberg commit state unknown for table {table}; reload the table before retrying")]
    CommitStateUnknown {
        /// `namespace.table`.
        table: String,
    },
    /// The source schema cannot be written to the existing Iceberg table.
    #[error("incompatible schema change for {table}.{column}: {from} -> {to}")]
    SchemaIncompatible {
        /// Table.
        table: String,
        /// Column.
        column: String,
        /// Existing Iceberg type.
        from: String,
        /// Requested Iceberg type.
        to: String,
    },
    /// Valid input this client deliberately does not support.
    #[error("unsupported: {0}")]
    Unsupported(String),
    /// Local staging (DuckDB export, temp files) failed.
    #[error("local staging failed: {0}")]
    Local(&'static str),
    /// The source pin / inspection failed (destination errors are already secret-free).
    #[error("source error: {0}")]
    Source(DestinationError),
}

impl LakehouseError {
    /// Closed, allowlisted machine-readable code.
    pub fn code(&self) -> &'static str {
        match self {
            LakehouseError::InvalidConfig(_) => "lakehouse_config_invalid",
            LakehouseError::InvalidLocation(_) => "lakehouse_location_invalid",
            LakehouseError::InsecureTransport(_) => "lakehouse_insecure_transport",
            LakehouseError::PreconditionFailed { .. } => "lakehouse_precondition_failed",
            LakehouseError::NotFound { .. } => "lakehouse_not_found",
            LakehouseError::AuthRejected { .. } => "lakehouse_auth_rejected",
            LakehouseError::Unavailable { .. } => "lakehouse_unavailable",
            LakehouseError::HttpStatus { .. } => "lakehouse_http_status",
            LakehouseError::Transport { .. } => "lakehouse_transport_failed",
            LakehouseError::InvalidResponse { .. } => "lakehouse_invalid_response",
            LakehouseError::ChecksumMismatch { .. } => "lakehouse_checksum_mismatch",
            LakehouseError::CommitConflict { .. } => "lakehouse_commit_conflict",
            LakehouseError::CommitStateUnknown { .. } => "lakehouse_commit_state_unknown",
            LakehouseError::SchemaIncompatible { .. } => "lakehouse_schema_incompatible",
            LakehouseError::Unsupported(_) => "lakehouse_unsupported",
            LakehouseError::Local(_) => "lakehouse_local_failed",
            LakehouseError::Source(_) => "lakehouse_source_failed",
        }
    }

    /// Map to the destination-layer error used by [`archway_data_destinations::DestinationBackend`].
    pub fn into_destination_error(self, publish_id: &str) -> DestinationError {
        let transport = |operation: &'static str, code: TransportErrorCode| {
            DestinationError::Transport(TransportFailure { operation, code })
        };
        match self {
            LakehouseError::InvalidConfig(m) => DestinationError::InvalidConfig(m.into()),
            LakehouseError::InvalidLocation(m) => {
                DestinationError::InvalidConfig(format!("invalid object location: {m}"))
            }
            LakehouseError::InsecureTransport(m) => {
                DestinationError::InvalidConfig(format!("insecure transport refused: {m}"))
            }
            LakehouseError::PreconditionFailed { operation, .. } => {
                transport(operation, TransportErrorCode::ConstraintViolation)
            }
            LakehouseError::NotFound { operation } => {
                transport(operation, TransportErrorCode::TableNotFound)
            }
            LakehouseError::AuthRejected { operation, status } => transport(
                operation,
                if status == 403 {
                    TransportErrorCode::PermissionDenied
                } else {
                    TransportErrorCode::AuthFailed
                },
            ),
            LakehouseError::Unavailable { operation, .. }
            | LakehouseError::HttpStatus { operation, .. } => {
                transport(operation, TransportErrorCode::TransportFailed)
            }
            LakehouseError::Transport { operation, kind } => transport(
                operation,
                match kind {
                    TransportKind::Connect => TransportErrorCode::ConnectionFailed,
                    TransportKind::Timeout => TransportErrorCode::Timeout,
                    TransportKind::Request | TransportKind::Body => TransportErrorCode::IoFailed,
                },
            ),
            LakehouseError::InvalidResponse { operation, .. }
            | LakehouseError::ChecksumMismatch { operation } => {
                transport(operation, TransportErrorCode::InvalidResponse)
            }
            e @ LakehouseError::CommitConflict { .. } => DestinationError::Catalog(e.to_string()),
            LakehouseError::CommitStateUnknown { .. } => DestinationError::CommitUncertain {
                publish_id: publish_id.to_string(),
            },
            e @ LakehouseError::SchemaIncompatible { .. } => {
                DestinationError::Unsupported(e.to_string())
            }
            LakehouseError::Unsupported(m) => DestinationError::Unsupported(m),
            LakehouseError::Local(m) => DestinationError::Io(format!("local staging failed: {m}")),
            LakehouseError::Source(e) => e,
        }
    }
}

impl From<DestinationError> for LakehouseError {
    fn from(e: DestinationError) -> Self {
        LakehouseError::Source(e)
    }
}

/// Crate result alias.
pub type Result<T, E = LakehouseError> = std::result::Result<T, E>;

/// A secret string whose `Debug` is redacted and which has no `Display`.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    /// Wrap a secret.
    pub fn new(value: impl Into<String>) -> Self {
        SecretString(value.into())
    }

    /// Borrow the secret value (only for signing / header construction).
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Whether the secret is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl std::fmt::Debug for SecretString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SecretString([REDACTED])")
    }
}

impl From<&str> for SecretString {
    fn from(v: &str) -> Self {
        SecretString::new(v)
    }
}

impl From<String> for SecretString {
    fn from(v: String) -> Self {
        SecretString::new(v)
    }
}
