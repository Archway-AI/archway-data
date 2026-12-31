//! Ops error type. Messages carry names, paths and limits only — never secret values.

use archway_data_core::CoreError;
use archway_data_ledger::LedgerError;
use archway_data_manifest::ManifestError;

/// Errors raised by `archway-data-ops`.
#[derive(Debug, thiserror::Error)]
pub enum OpsError {
    /// Filesystem, lock or symlink failure from a core primitive.
    #[error(transparent)]
    Core(#[from] CoreError),
    /// Ledger failure.
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    /// Manifest failure.
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    /// Receipt or alert-state invariant violated (Python `ReceiptError`).
    #[error("{0}")]
    Receipt(String),
    /// A caller argument was invalid.
    #[error("{0}")]
    InvalidArgument(String),
    /// Scaffolding refused (unsafe name, existing target, symlink).
    #[error("{0}")]
    Scaffold(String),
    /// I/O failure with context.
    #[error("{context}: {source}")]
    Io {
        /// What was being attempted.
        context: String,
        /// Underlying error.
        #[source]
        source: std::io::Error,
    },
}

impl OpsError {
    pub(crate) fn io(context: impl Into<String>, source: std::io::Error) -> Self {
        OpsError::Io {
            context: context.into(),
            source,
        }
    }
}
