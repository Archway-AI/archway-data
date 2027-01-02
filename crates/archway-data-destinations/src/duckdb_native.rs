//! Native DuckDB destination: the connector's source DuckDB file *is* the destination.
//!
//! Publishing moves no data. It pins one verified snapshot of the file under the source's
//! shared lock (no symlinks, regular file, read-only open with external access disabled),
//! counts the published tables' rows in that snapshot and records its SHA-256 so the
//! receipt proves exactly what was resident.

use std::time::Instant;

use archway_data_manifest::DestinationSpec;

use crate::error::{DestinationError, Result};
use crate::export::inspect_source;
use crate::util::now_ms;
use crate::{
    DestinationBackend, DestinationCapability, DestinationPublishReceipt,
    DestinationPublishRequest, WriteMode,
};

/// Native DuckDB destination (`kind = "duckdb"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuckDbDestination {
    /// Raw database directory name under the work root.
    pub raw_subdir: String,
    /// Analytics database directory name under the work root.
    pub analytics_subdir: String,
}

impl DuckDbDestination {
    /// Build from a manifest `duckdb` destination.
    pub fn from_spec(spec: &DestinationSpec) -> Result<Self> {
        let DestinationSpec::DuckDb {
            raw_subdir,
            analytics_subdir,
        } = spec
        else {
            return Err(DestinationError::InvalidConfig(format!(
                "expected a duckdb destination, got {}",
                spec.kind()
            )));
        };
        Ok(DuckDbDestination {
            raw_subdir: raw_subdir.clone(),
            analytics_subdir: analytics_subdir.clone(),
        })
    }
}

impl DestinationBackend for DuckDbDestination {
    fn kind(&self) -> &'static str {
        "duckdb"
    }

    fn capability(&self) -> DestinationCapability {
        DestinationCapability::ActiveLocal
    }

    fn preflight(&self) -> Result<()> {
        Ok(())
    }

    fn publish(
        &mut self,
        request: &DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt> {
        let started = Instant::now();
        request.validate()?;
        if request.write_mode != WriteMode::Replace {
            return Err(DestinationError::Unsupported(
                "the native DuckDB destination is already resident; append is not applicable"
                    .into(),
            ));
        }
        let pinned = request.pin_source()?;
        let tables = inspect_source(
            pinned.path(),
            &request.source_schema,
            request.tables.as_deref(),
        )?;
        let sha = pinned.sha256().to_string();
        let mut receipt =
            DestinationPublishReceipt::new("duckdb", request, format!("duckdb-{}", now_ms()));
        receipt.tables_published = tables.iter().map(|t| t.name.clone()).collect();
        receipt.rows_exported = tables.iter().map(|t| t.row_count).sum();
        receipt.manifest_path = Some(request.source_duckdb.to_string_lossy().into_owned());
        let name = request.source_duckdb.file_name().map_or_else(
            || "source.duckdb".into(),
            |n| n.to_string_lossy().into_owned(),
        );
        receipt.checksums.insert(name, sha);
        receipt.wall_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        receipt.ensure_verification();
        Ok(receipt)
    }
}
