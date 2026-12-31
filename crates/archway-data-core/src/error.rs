//! Core error type. Messages never contain secret values (only names, paths and limits).

use std::path::PathBuf;

/// Errors raised by `archway-data-core` primitives.
#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    /// An I/O operation failed.
    #[error("{context}: {source}")]
    Io {
        /// What was being attempted (never includes secret material).
        context: String,
        /// Underlying OS error.
        #[source]
        source: std::io::Error,
    },
    /// The path is a symlink (or traverses one) where symlinks are refused.
    #[error("path must not be a symlink: {0}")]
    Symlink(PathBuf),
    /// The path exists but is not a regular file.
    #[error("path must be a regular file: {0}")]
    NotRegularFile(PathBuf),
    /// The file exceeds the configured byte limit.
    #[error("file exceeds max size ({limit} bytes): {path}")]
    TooLarge {
        /// Offending path.
        path: PathBuf,
        /// Byte limit.
        limit: usize,
    },
    /// The operation lock could not be acquired before the timeout.
    #[error("{0}")]
    LockTimeout(String),
    /// A hardlinked target is refused (parity with Python `OperationLock`).
    #[error("DuckDB hardlink storage is unsupported")]
    Hardlink,
    /// The cron expression is invalid or has no match.
    #[error("{0}")]
    Cron(String),
    /// The IANA timezone is invalid or unknown.
    #[error("{0}")]
    Timezone(String),
    /// An environment variable name is syntactically invalid.
    #[error("invalid environment variable name: {0:?}")]
    InvalidEnvName(String),
    /// An environment variable name is forbidden for connector use.
    #[error("forbidden/unsafe environment variable: {0:?}")]
    ForbiddenEnv(String),
    /// A wire/disk contract document failed validation.
    #[error("contract violation: {0}")]
    Contract(String),
    /// An argument was out of range.
    #[error("{0}")]
    InvalidArgument(String),
}

impl CoreError {
    /// Wrap an `io::Error` with a context string.
    pub fn io(context: impl Into<String>, source: std::io::Error) -> Self {
        CoreError::Io {
            context: context.into(),
            source,
        }
    }
}
