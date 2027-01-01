//! Declarative REST ingestion and offline Connector Studio.
#![forbid(unsafe_code)]

use std::{os::unix::fs::DirBuilderExt, path::Path};

pub mod auth;
pub mod erd_generator;
pub mod executor;
mod http;
mod job;
mod loader;
pub mod openapi;
pub mod packs;
mod page;
pub mod spec;
pub mod studio;
pub mod vars;

pub use erd_generator::*;
pub use executor::*;
pub use openapi::{generate_openapi_pack, generate_openapi_pack_with_views};
pub use packs::*;
pub use spec::*;
pub use studio::*;
pub use vars::{SourceVarSpec, VarFormat, VarNormalizer};

pub type Result<T> = std::result::Result<T, RestError>;

#[derive(Debug, thiserror::Error)]
pub enum RestError {
    #[error("Invalid REST configuration ({0})")]
    Invalid(&'static str),
    #[error("HTTP status {0}")]
    Http(u16),
    #[error("REST transport failed")]
    Transport,
    #[error("Invalid REST response ({0})")]
    Response(&'static str),
    #[error("DuckDB operation failed")]
    Database,
    #[error(
        "backfill_coverage_gap: a held backfill cursor lies past the last gap-free completed day, so it is not promoted; widen backfill start_date/end_date to include the missing days"
    )]
    CoverageGap,
    #[error("File operation failed")]
    Io,
    #[error("Output exists. Use force to replace generated files.")]
    Exists,
}

impl From<duckdb::Error> for RestError {
    fn from(_: duckdb::Error) -> Self {
        Self::Database
    }
}

impl From<std::io::Error> for RestError {
    fn from(_: std::io::Error) -> Self {
        Self::Io
    }
}

fn private_dir(path: &Path) -> Result<()> {
    archway_data_core::refuse_symlink_components(path).map_err(|_| RestError::Io)?;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)?;
    Ok(())
}
