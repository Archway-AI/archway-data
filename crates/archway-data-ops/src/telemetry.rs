//! Read-only observations of the physical DuckDB tables owned by a connector.

use std::collections::BTreeMap;
use std::path::Path;

use archway_data_core::{refuse_symlink, refuse_symlink_components};
pub use archway_data_ledger::ColumnFingerprint;
use archway_data_manifest::ConnectorKind;
use duckdb::{AccessMode, Config, Connection};

/// Keep the two identifiers separate. Either one can contain a dot.
pub type TableRows = BTreeMap<(String, String), u64>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuckDbTableSnapshot {
    pub table_rows: TableRows,
    pub total_rows: u64,
    pub db_file_bytes: u64,
    pub schema_columns: Vec<ColumnFingerprint>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncTelemetryDelta {
    pub rows_delta: u64,
    pub per_table_deltas: TableRows,
    pub total_rows: u64,
    pub bytes_delta: u64,
    pub db_file_bytes: u64,
    pub schema_columns: Vec<ColumnFingerprint>,
}

/// DuckDB errors can include SQL and data. Only expose the failed operation.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("expected a regular DuckDB file and safe sidecars")]
    InvalidFile,
    #[error("cannot open DuckDB for read-only telemetry")]
    Open,
    #[error("cannot read DuckDB table metadata or counts")]
    Read,
}

/// Source-aware filter over `information_schema.columns` joined with `tables`: base tables
/// of the current catalog, minus the bookkeeping tables and schemas of the source engine.
/// Binds the connector kind (`ConnectorKind::as_str`) and then its `dataset_name`. Shared
/// with [`crate::savings`] so MAR and telemetry always count the same tables.
macro_rules! source_tables_filter {
    () => {
        "table_catalog = current_database() AND table_type = 'BASE TABLE'
      AND CASE ?
        WHEN 'rest_source' THEN lower(table_name) <> '_archway_rest_state'
        WHEN 'sql_source' THEN lower(table_name) NOT IN ('_archway_sql_state', '_archway_cdc_checkpoints')
        ELSE NOT starts_with(lower(table_name), '_dlt_')
             AND (lower(table_schema) = lower(?) OR NOT ends_with(lower(table_schema), '_staging'))
      END"
    };
}
pub(crate) use source_tables_filter;

const COLUMNS: &str = concat!(
    "
    SELECT table_schema, table_name, column_name, data_type, is_nullable = 'YES'
    FROM information_schema.columns
    JOIN information_schema.tables USING (table_catalog, table_schema, table_name)
    WHERE ",
    source_tables_filter!(),
    "
    ORDER BY table_schema, table_name, ordinal_position"
);

fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

impl DuckDbTableSnapshot {
    /// Capture a closed connector database. Missing files are errors, never created.
    pub fn capture(path: impl AsRef<Path>) -> Result<Self, SnapshotError> {
        Self::capture_for_source(path, ConnectorKind::DltSource, "")
    }

    /// Only exclude the bookkeeping tables and schemas used by this source engine.
    pub fn capture_for_source(
        path: impl AsRef<Path>,
        kind: ConnectorKind,
        dataset_name: &str,
    ) -> Result<Self, SnapshotError> {
        let path = path.as_ref();
        let mut wal = path.as_os_str().to_owned();
        wal.push(".wal");
        let wal = Path::new(&wal);
        refuse_symlink_components(path).map_err(|_| SnapshotError::InvalidFile)?;
        refuse_symlink(wal).map_err(|_| SnapshotError::InvalidFile)?;
        if !path.is_file()
            || (wal.try_exists().map_err(|_| SnapshotError::InvalidFile)? && !wal.is_file())
        {
            return Err(SnapshotError::InvalidFile);
        }
        let db = open_read_only(path).map_err(|_| SnapshotError::Open)?;
        let bytes = path
            .metadata()
            .map_err(|_| SnapshotError::InvalidFile)?
            .len();
        Self::read(&db, bytes, kind, dataset_name).map_err(|_| SnapshotError::Read)
    }

    fn read(
        db: &Connection,
        db_file_bytes: u64,
        kind: ConnectorKind,
        dataset_name: &str,
    ) -> duckdb::Result<Self> {
        let schema_columns = db
            .prepare(COLUMNS)?
            .query_map([kind.as_str(), dataset_name], |row| {
                Ok(ColumnFingerprint {
                    schema: row.get(0)?,
                    table: row.get(1)?,
                    column_name: row.get(2)?,
                    data_type: row.get(3)?,
                    is_nullable: row.get(4)?,
                })
            })?
            .collect::<duckdb::Result<Vec<_>>>()?;

        let catalog: String = db.query_row("SELECT current_database()", [], |row| row.get(0))?;
        let mut table_rows = TableRows::new();
        for columns in schema_columns.chunk_by(|a, b| a.schema == b.schema && a.table == b.table) {
            let column = &columns[0];
            let sql = format!(
                "SELECT count(*) FROM {}.{}.{}",
                identifier(&catalog),
                identifier(&column.schema),
                identifier(&column.table)
            );
            let rows = db.query_row(&sql, [], |row| row.get(0))?;
            table_rows.insert((column.schema.clone(), column.table.clone()), rows);
        }
        Ok(Self {
            total_rows: table_rows.values().sum(),
            table_rows,
            db_file_bytes,
            schema_columns,
        })
    }
}

fn open_read_only(path: &Path) -> duckdb::Result<Connection> {
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)?
        .enable_external_access(false)?
        .enable_autoload_extension(false)?
        .threads(1)?;
    Connection::open_with_flags(path, config)
}

/// Measure net growth, not physical writes or updates in place. The first snapshot
/// uses an empty baseline. Each remaining table gets its own non-negative delta.
pub fn compute_sync_delta(
    before: Option<&DuckDbTableSnapshot>,
    after: &DuckDbTableSnapshot,
) -> SyncTelemetryDelta {
    let per_table_deltas = after
        .table_rows
        .iter()
        .map(|(key, rows)| {
            let previous = before
                .and_then(|s| s.table_rows.get(key))
                .copied()
                .unwrap_or(0);
            (key.clone(), rows.saturating_sub(previous))
        })
        .collect();
    SyncTelemetryDelta {
        rows_delta: after
            .total_rows
            .saturating_sub(before.map_or(0, |s| s.total_rows)),
        per_table_deltas,
        total_rows: after.total_rows,
        bytes_delta: after
            .db_file_bytes
            .saturating_sub(before.map_or(0, |s| s.db_file_bytes)),
        db_file_bytes: after.db_file_bytes,
        schema_columns: after.schema_columns.clone(),
    }
}
