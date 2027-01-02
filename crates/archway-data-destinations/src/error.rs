//! Destination error type. Messages carry names, paths and fixed diagnostics only: never
//! secret values, raw DSNs, credential contents or customer rows.
//!
//! Driver / transport error text (which can echo DSN query parameters, passwords,
//! service-account key fragments or SQL literals holding customer values) never enters
//! this crate's error values: transports report a closed [`TransportErrorCode`] through
//! [`TransportError`], whose constructors classify and then *discard* any raw text, and
//! the destination surfaces only a [`TransportFailure`] (`operation` + code).

use std::fmt;
use std::path::PathBuf;

use archway_data_core::{CoreError, REDACTED, scrub_str};
use serde::{Deserialize, Serialize};

/// Closed, allowlisted transport failure classes. Nothing else crosses a transport boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportErrorCode {
    /// Could not connect / connection dropped.
    ConnectionFailed,
    /// Authentication or credential rejected.
    AuthFailed,
    /// A constraint (unique, not-null, primary key, check) was violated.
    ConstraintViolation,
    /// A referenced table / dataset / relation does not exist.
    TableNotFound,
    /// The principal lacks a permission.
    PermissionDenied,
    /// The commit request was sent but its outcome is unknown (lost acknowledgement).
    CommitUncertain,
    /// The operation timed out.
    Timeout,
    /// A local or remote I/O operation failed.
    IoFailed,
    /// The server answered with something the client could not interpret.
    InvalidResponse,
    /// Any other transport failure.
    TransportFailed,
}

impl TransportErrorCode {
    /// Stable snake_case spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            TransportErrorCode::ConnectionFailed => "connection_failed",
            TransportErrorCode::AuthFailed => "auth_failed",
            TransportErrorCode::ConstraintViolation => "constraint_violation",
            TransportErrorCode::TableNotFound => "table_not_found",
            TransportErrorCode::PermissionDenied => "permission_denied",
            TransportErrorCode::CommitUncertain => "commit_uncertain",
            TransportErrorCode::Timeout => "timeout",
            TransportErrorCode::IoFailed => "io_failed",
            TransportErrorCode::InvalidResponse => "invalid_response",
            TransportErrorCode::TransportFailed => "transport_failed",
        }
    }

    /// Heuristically classify raw driver text into a code. The text is only inspected,
    /// never stored or returned.
    pub fn classify(raw: &str) -> Self {
        let t = raw.to_ascii_lowercase();
        let has = |needles: &[&str]| needles.iter().any(|n| t.contains(n));
        if has(&[
            "password authentication",
            "authentication failed",
            "invalid_grant",
            "unauthenticated",
            "auth failed",
            "401",
        ]) {
            TransportErrorCode::AuthFailed
        } else if has(&["permission denied", "access denied", "forbidden", "403"]) {
            TransportErrorCode::PermissionDenied
        } else if has(&["timeout", "timed out", "deadline exceeded"]) {
            TransportErrorCode::Timeout
        } else if has(&["violates", "duplicate key", "constraint"]) {
            TransportErrorCode::ConstraintViolation
        } else if has(&["does not exist", "not found", "404"]) {
            TransportErrorCode::TableNotFound
        } else if has(&[
            "connection",
            "connect",
            "refused",
            "reset by peer",
            "broken pipe",
        ]) {
            TransportErrorCode::ConnectionFailed
        } else {
            TransportErrorCode::TransportFailed
        }
    }
}

impl fmt::Display for TransportErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Error returned by [`crate::PostgresTransport`] / [`crate::BigQueryTransport`]
/// implementations. It holds only a closed [`TransportErrorCode`]; raw driver text handed
/// to [`TransportError::from_driver`] is classified and dropped on the spot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
#[error("transport error: {code}")]
pub struct TransportError {
    /// Failure class.
    pub code: TransportErrorCode,
}

impl TransportError {
    /// Error with an explicit code.
    pub fn new(code: TransportErrorCode) -> Self {
        TransportError { code }
    }

    /// Classify raw driver text and discard it.
    pub fn from_driver(raw: &str) -> Self {
        TransportError {
            code: TransportErrorCode::classify(raw),
        }
    }

    /// Use `code`, discarding raw driver text (kept in the signature so adapters can pass
    /// whatever the driver produced without a chance of it surviving).
    pub fn with_code(code: TransportErrorCode, _raw_driver_text: &str) -> Self {
        TransportError { code }
    }
}

/// A transport failure as surfaced by a destination: which step failed and its class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub struct TransportFailure {
    /// Destination step (`"load_job"`, `"commit"`, ...); always a static literal.
    pub operation: &'static str,
    /// Failure class.
    pub code: TransportErrorCode,
}

impl fmt::Display for TransportFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.operation, self.code)
    }
}

/// Map a transport error at `operation` to a [`DestinationError::Transport`].
pub(crate) fn transport(operation: &'static str) -> impl Fn(TransportError) -> DestinationError {
    move |e| {
        DestinationError::Transport(TransportFailure {
            operation,
            code: e.code,
        })
    }
}

/// Errors raised by destination backends and the router.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DestinationError {
    /// The destination spec or publish request is invalid.
    #[error("invalid destination configuration: {0}")]
    InvalidConfig(String),
    /// A required credential/DSN environment variable is unset or empty.
    #[error("required environment variable {0} is unset or empty")]
    MissingEnv(String),
    /// A path (or one of its components) is a symlink where symlinks are refused.
    #[error("path must not be a symlink: {0}")]
    Symlink(PathBuf),
    /// A filesystem operation failed.
    #[error("{0}")]
    Io(String),
    /// A DuckDB operation failed (driver text deliberately dropped).
    #[error("database operation failed: {0}")]
    Database(String),
    /// The operation lock could not be acquired.
    #[error("{0}")]
    Lock(String),
    /// The input is valid but not supported by this backend.
    #[error("unsupported destination input: {0}")]
    Unsupported(String),
    /// The destination needs a transport (network client) that was not configured.
    #[error("destination {0} requires a configured transport; refusing to publish (no fallback)")]
    TransportUnavailable(String),
    /// The transport reported a failure (operation + closed code only; never driver text).
    #[error("destination transport failed during {0}")]
    Transport(TransportFailure),
    /// The commit was sent but its outcome is unknown. Do not blindly retry with a new
    /// publish id: retry with the *same* `publish_id`, which the destination's publish
    /// journal / job history makes idempotent.
    #[error(
        "commit outcome unknown for publish {publish_id}; retry with the same publish_id (idempotent) instead of re-appending"
    )]
    CommitUncertain {
        /// The publish whose commit is uncertain.
        publish_id: String,
    },
    /// Exported data does not match the source.
    #[error("parity check failed: {0}")]
    Parity(String),
    /// A catalog (SQLite / Iceberg metadata) operation failed.
    #[error("catalog operation failed: {0}")]
    Catalog(String),
}

impl DestinationError {
    /// Stable machine-readable code for receipts and alerts.
    pub fn diagnostic_code(&self) -> &'static str {
        match self {
            DestinationError::InvalidConfig(_) => "destination_config_invalid",
            DestinationError::MissingEnv(_) => "missing_credentials",
            DestinationError::Symlink(_) => "destination_symlink_refused",
            DestinationError::Io(_) => "destination_io_failed",
            DestinationError::Database(_) => "destination_database_failed",
            DestinationError::Lock(_) => "destination_lock_timeout",
            DestinationError::Unsupported(_) => "destination_unsupported",
            DestinationError::TransportUnavailable(_) => "destination_transport_unavailable",
            DestinationError::Transport(_) => "destination_transport_failed",
            DestinationError::CommitUncertain { .. } => "destination_commit_uncertain",
            DestinationError::Parity(_) => "destination_parity_mismatch",
            DestinationError::Catalog(_) => "destination_catalog_failed",
        }
    }

    /// True for the classes a backend raises only while validating its configuration or
    /// request, before it writes anything. Used only when the backend reported no progress.
    pub fn is_before_any_write(&self) -> bool {
        matches!(
            self,
            DestinationError::InvalidConfig(_)
                | DestinationError::MissingEnv(_)
                | DestinationError::Symlink(_)
                | DestinationError::Unsupported(_)
                | DestinationError::TransportUnavailable(_)
        )
    }

    /// Redact every occurrence of every secret (and its encoded variants supplied by the
    /// caller) from the error's message payload. Defence in depth: transport failures
    /// carry no free text at all.
    #[must_use]
    pub fn scrub(self, secrets: &[String]) -> Self {
        if secrets.is_empty() {
            return self;
        }
        let s = |v: String| scrub_str(&v, secrets);
        match self {
            DestinationError::InvalidConfig(m) => DestinationError::InvalidConfig(s(m)),
            DestinationError::MissingEnv(m) => DestinationError::MissingEnv(s(m)),
            DestinationError::Symlink(p) => {
                let raw = p.to_string_lossy().into_owned();
                let scrubbed = s(raw.clone());
                if scrubbed == raw {
                    DestinationError::Symlink(p)
                } else {
                    DestinationError::Symlink(PathBuf::from(REDACTED))
                }
            }
            DestinationError::Io(m) => DestinationError::Io(s(m)),
            DestinationError::Database(m) => DestinationError::Database(s(m)),
            DestinationError::Lock(m) => DestinationError::Lock(s(m)),
            DestinationError::Unsupported(m) => DestinationError::Unsupported(s(m)),
            DestinationError::TransportUnavailable(m) => {
                DestinationError::TransportUnavailable(s(m))
            }
            DestinationError::Transport(f) => DestinationError::Transport(f),
            DestinationError::CommitUncertain { publish_id } => DestinationError::CommitUncertain {
                publish_id: s(publish_id),
            },
            DestinationError::Parity(m) => DestinationError::Parity(s(m)),
            DestinationError::Catalog(m) => DestinationError::Catalog(s(m)),
        }
    }
}

impl From<archway_data_manifest::ManifestError> for DestinationError {
    fn from(error: archway_data_manifest::ManifestError) -> Self {
        DestinationError::InvalidConfig(error.to_string())
    }
}

impl From<CoreError> for DestinationError {
    fn from(e: CoreError) -> Self {
        match e {
            CoreError::Symlink(p) => DestinationError::Symlink(p),
            CoreError::LockTimeout(m) => DestinationError::Lock(m),
            other => DestinationError::Io(other.to_string()),
        }
    }
}

/// Wrap an I/O error with context (OS error text only; never file contents).
pub(crate) fn io_err(context: impl std::fmt::Display, e: &std::io::Error) -> DestinationError {
    DestinationError::Io(format!("{context}: {e}"))
}

/// Map a DuckDB error to a context-only error (driver text can echo customer values).
pub(crate) fn db_err(context: &'static str) -> impl Fn(duckdb::Error) -> DestinationError {
    move |_| DestinationError::Database(context.to_string())
}

/// Map a SQLite error to a context-only catalog error.
pub(crate) fn catalog_err(context: &'static str) -> impl Fn(rusqlite::Error) -> DestinationError {
    move |_| DestinationError::Catalog(context.to_string())
}

/// Crate result alias.
pub type Result<T, E = DestinationError> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_errors_drop_driver_text() {
        let raw = "FATAL: password authentication failed for user loader password=abc";
        let e = TransportError::from_driver(raw);
        assert_eq!(e.code, TransportErrorCode::AuthFailed);
        let d = transport("commit")(e);
        for text in [d.to_string(), format!("{d:?}")] {
            assert!(!text.contains("abc") && !text.contains("loader"), "{text}");
        }
        assert_eq!(
            TransportErrorCode::classify("relation x does not exist"),
            TransportErrorCode::TableNotFound
        );
        assert_eq!(
            TransportErrorCode::classify("???"),
            TransportErrorCode::TransportFailed
        );
    }
}
