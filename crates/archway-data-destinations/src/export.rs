//! Read-only source inspection and the sandboxed DuckDB → ZSTD Parquet exporter.
//!
//! Publishers call these against a [`crate::PinnedSource`] copy, never the live file.
//!
//! * Inspection opens the DuckDB file with `AccessMode::ReadOnly` and
//!   `enable_external_access = false`.
//! * Export uses an isolated in-memory DuckDB whose file access is confined to the
//!   source file (`allowed_paths`) and one owner-only staging directory
//!   (`allowed_directories`) before `enable_external_access = false` is locked in, so
//!   generated SQL cannot read or write anywhere else. Extension autoload/install is off.

use std::path::{Path, PathBuf};

use duckdb::{AccessMode, Config, Connection};

use crate::error::{DestinationError, Result, db_err};
use crate::parquet_lake::ParquetCompression;
use crate::util::{
    is_safe_identifier, path_literal, quote_ident, quote_literal, seal_file_0600, sha256_file,
};

/// One column of a source table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceColumn {
    /// Column name (quoted wherever it is used in SQL).
    pub name: String,
    /// DuckDB `information_schema` data type, e.g. `DECIMAL(12,2)`.
    pub duckdb_type: String,
    /// Whether the column accepts NULL.
    pub nullable: bool,
}

/// One publishable source table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceTable {
    /// Table name (validated ASCII SQL identifier).
    pub name: String,
    /// Columns in ordinal order.
    pub columns: Vec<SourceColumn>,
    /// Row count at inspection time.
    pub row_count: u64,
}

/// A Parquet file produced by the exporter (sealed `0600` and `fsync`ed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedFile {
    /// Source table.
    pub table: String,
    /// Staged file path.
    pub path: PathBuf,
    /// Rows written (verified by reading the Parquet file back).
    pub rows: u64,
    /// File size in bytes.
    pub bytes: u64,
    /// SHA-256 of the file.
    pub sha256: String,
}

fn hardened_config() -> Result<Config> {
    let e = db_err("cannot configure DuckDB");
    Config::default()
        .with("autoinstall_known_extensions", "false")
        .and_then(|c| c.with("autoload_known_extensions", "false"))
        .and_then(|c| c.with("allow_persistent_secrets", "false"))
        .map_err(e)
}

/// Open the source DuckDB file read-only with external access disabled.
pub(crate) fn open_source_read_only(path: &Path) -> Result<Connection> {
    let config = hardened_config()?
        .access_mode(AccessMode::ReadOnly)
        .and_then(|c| c.enable_external_access(false))
        .map_err(db_err("cannot configure read-only DuckDB"))?;
    Connection::open_with_flags(path, config).map_err(db_err("cannot open source DuckDB read-only"))
}

/// An in-memory DuckDB confined to `allowed_paths` files and `allowed_dirs` directories.
pub(crate) fn open_sandbox(allowed_paths: &[&Path], allowed_dirs: &[&Path]) -> Result<Connection> {
    let con = Connection::open_in_memory_with_flags(hardened_config()?)
        .map_err(db_err("cannot open exporter DuckDB"))?;
    let list = |items: &[&Path]| -> Result<String> {
        Ok(format!(
            "[{}]",
            items
                .iter()
                .map(|p| path_literal(p))
                .collect::<Result<Vec<_>>>()?
                .join(", ")
        ))
    };
    let mut sql = String::from("SET threads = 2;");
    if !allowed_dirs.is_empty() {
        sql.push_str(&format!(
            "SET allowed_directories = {};",
            list(allowed_dirs)?
        ));
    }
    if !allowed_paths.is_empty() {
        sql.push_str(&format!("SET allowed_paths = {};", list(allowed_paths)?));
    }
    sql.push_str("SET enable_external_access = false; SET lock_configuration = true;");
    con.execute_batch(&sql)
        .map_err(db_err("cannot sandbox exporter DuckDB"))?;
    Ok(con)
}

fn count(con: &Connection, sql: &str) -> Result<u64> {
    let n: i64 = con
        .query_row(sql, [], |r| r.get(0))
        .map_err(db_err("cannot count rows"))?;
    u64::try_from(n).map_err(|_| DestinationError::Database("negative row count".into()))
}

// The pinned catalog is named "source", which is also a valid dataset name.
fn source_relation(con: &Connection, schema: &str, table: &str) -> Result<String> {
    let catalog: String = con
        .query_row("SELECT current_database()", [], |row| row.get(0))
        .map_err(db_err("cannot identify source catalog"))?;
    Ok(format!(
        "{}.{}.{}",
        quote_ident(&catalog),
        quote_ident(schema),
        quote_ident(table)
    ))
}

/// Connector bookkeeping never published by default: dlt state and every `_archway_*`
/// table (cursors, CDC checkpoints, erasure registries and logs, pending-parent worklists).
fn is_bookkeeping_table(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name.starts_with("_dlt_") || name.starts_with("_archway_")
}

/// Inspect publishable base tables in `schema` of the source DuckDB (read-only).
///
/// With `only = None`, every base table except connector bookkeeping tables is
/// selected; otherwise each named table must exist. All names must be safe identifiers.
pub fn inspect_source(
    source: &Path,
    schema: &str,
    only: Option<&[String]>,
) -> Result<Vec<SourceTable>> {
    crate::util::require_identifier("source_schema", schema)?;
    crate::util::check_source_db(source)?;
    let con = open_source_read_only(source)?;
    let mut stmt = con
        .prepare(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_schema = ? AND table_type = 'BASE TABLE' ORDER BY table_name",
        )
        .map_err(db_err("cannot list source tables"))?;
    let available: Vec<String> = stmt
        .query_map([schema], |r| r.get::<_, String>(0))
        .and_then(|rows| rows.collect())
        .map_err(db_err("cannot list source tables"))?;
    let selected: Vec<String> = match only {
        Some(names) => {
            let mut out = Vec::new();
            for name in names {
                crate::util::require_identifier("table name", name)?;
                if !available.contains(name) {
                    return Err(DestinationError::InvalidConfig(format!(
                        "source table {name} does not exist in schema {schema}"
                    )));
                }
                if !out.contains(name) {
                    out.push(name.clone());
                }
            }
            out
        }
        None => available
            .into_iter()
            .filter(|t| !is_bookkeeping_table(t))
            .collect(),
    };
    if selected.is_empty() {
        return Err(DestinationError::InvalidConfig(
            "source has no publishable tables".into(),
        ));
    }
    let mut tables = Vec::with_capacity(selected.len());
    for name in selected {
        if !is_safe_identifier(&name) {
            return Err(DestinationError::InvalidConfig(
                "source table names must be ASCII SQL identifiers".into(),
            ));
        }
        let mut cols = con
            .prepare(
                "SELECT column_name, data_type, is_nullable FROM information_schema.columns \
                 WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
            )
            .map_err(db_err("cannot list source columns"))?;
        let columns: Vec<SourceColumn> = cols
            .query_map([schema, name.as_str()], |r| {
                Ok(SourceColumn {
                    name: r.get(0)?,
                    duckdb_type: r.get(1)?,
                    nullable: r.get::<_, String>(2)? != "NO",
                })
            })
            .and_then(|rows| rows.collect())
            .map_err(db_err("cannot list source columns"))?;
        if columns.is_empty()
            || columns
                .iter()
                .any(|c| c.name.is_empty() || c.name.chars().any(char::is_control))
        {
            return Err(DestinationError::InvalidConfig(format!(
                "source table {name} has empty or unsafe column names"
            )));
        }
        let relation = source_relation(&con, schema, &name)?;
        let row_count = count(&con, &format!("SELECT count(*) FROM {relation}"))?;
        tables.push(SourceTable {
            name,
            columns,
            row_count,
        });
    }
    Ok(tables)
}

/// One table to export.
#[derive(Debug, Clone)]
pub(crate) struct ExportPlan<'a> {
    /// Source table.
    pub table: &'a SourceTable,
    /// Projection (`*` or a cast list whose output names equal the column names).
    pub projection: String,
    /// Parquet `field_id` per output column (Iceberg); `None` writes no field ids.
    pub field_ids: Option<Vec<(String, i64)>>,
}

impl<'a> ExportPlan<'a> {
    /// `SELECT *` with no field ids.
    pub(crate) fn plain(table: &'a SourceTable) -> Self {
        ExportPlan {
            table,
            projection: "*".into(),
            field_ids: None,
        }
    }
}

/// Attach `source` read-only into a sandbox that may also touch `dirs`.
pub(crate) fn sandbox_with_source(source: &Path, dirs: &[&Path]) -> Result<Connection> {
    let wal = crate::util::sidecar(source, ".wal");
    let con = open_sandbox(&[source, &wal], dirs)?;
    con.execute_batch(&format!(
        "ATTACH {} AS archway_src (READ_ONLY)",
        path_literal(source)?
    ))
    .map_err(db_err("cannot attach source DuckDB read-only"))?;
    Ok(con)
}

/// Export each planned table to `staging_dir/<table>.parquet` (ZSTD, optional Parquet
/// field ids), then seal `0600`, `fsync`, checksum and verify the Parquet row count equals
/// the source row count read in the same session.
pub(crate) fn export_parquet(
    source: &Path,
    schema: &str,
    tables: &[ExportPlan<'_>],
    staging_dir: &Path,
) -> Result<Vec<ExportedFile>> {
    export_parquet_compressed(
        source,
        schema,
        tables,
        staging_dir,
        ParquetCompression::Zstd,
    )
}

pub(crate) fn export_parquet_compressed(
    source: &Path,
    schema: &str,
    tables: &[ExportPlan<'_>],
    staging_dir: &Path,
    compression: ParquetCompression,
) -> Result<Vec<ExportedFile>> {
    let codec = match compression {
        ParquetCompression::Zstd => "zstd",
        ParquetCompression::Snappy => "snappy",
        ParquetCompression::Uncompressed => "uncompressed",
    };
    let con = sandbox_with_source(source, &[staging_dir])?;
    let mut out = Vec::with_capacity(tables.len());
    for plan in tables {
        let table = plan.table;
        let qualified = format!(
            "archway_src.{}.{}",
            quote_ident(schema),
            quote_ident(&table.name)
        );
        let path = staging_dir.join(format!("{}.parquet", table.name));
        let source_rows = count(&con, &format!("SELECT count(*) FROM {qualified}"))?;
        let field_ids = match &plan.field_ids {
            Some(ids) => format!(
                ", FIELD_IDS {{{}}}",
                ids.iter()
                    .map(|(name, id)| format!("{}: {id}", quote_literal(name)))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            None => String::new(),
        };
        con.execute_batch(&format!(
            "COPY (SELECT {} FROM {qualified}) TO {} (FORMAT parquet, COMPRESSION {codec}{field_ids})",
            plan.projection,
            path_literal(&path)?
        ))
        .map_err(db_err("cannot export table to Parquet"))?;
        seal_file_0600(&path)?;
        let rows = count(
            &con,
            &format!(
                "SELECT count(*) FROM read_parquet({})",
                path_literal(&path)?
            ),
        )?;
        if rows != source_rows {
            return Err(DestinationError::Parity(format!(
                "table {} exported {rows} rows but source has {source_rows}",
                table.name
            )));
        }
        let (sha256, bytes) = sha256_file(&path)?;
        out.push(ExportedFile {
            table: table.name.clone(),
            path,
            rows,
            bytes,
            sha256,
        });
    }
    con.execute_batch("DETACH archway_src")
        .map_err(db_err("cannot detach source"))?;
    Ok(out)
}

/// Count rows across Parquet files using a sandbox confined to `root`.
pub fn parquet_row_count(root: &Path, files: &[PathBuf]) -> Result<u64> {
    if files.is_empty() {
        return Ok(0);
    }
    for f in files {
        crate::util::require_within(root, f)?;
    }
    let con = open_sandbox(&[], &[root])?;
    let list = files
        .iter()
        .map(|p| path_literal(p))
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    count(
        &con,
        &format!("SELECT count(*) FROM read_parquet([{list}])"),
    )
}

/// Exact row count of `schema.table` in the source DuckDB (read-only, no external access).
pub fn source_row_count(source: &Path, schema: &str, table: &str) -> Result<u64> {
    crate::util::require_identifier("source_schema", schema)?;
    crate::util::require_identifier("table name", table)?;
    crate::util::check_source_db(source)?;
    let con = open_source_read_only(source)?;
    let relation = source_relation(&con, schema, table)?;
    count(&con, &format!("SELECT count(*) FROM {relation}"))
}

/// Text cells of one row.
pub(crate) type TextRow = Vec<Option<String>>;

/// Stream every row of a source table as text cells, in a deterministic order, to `sink`
/// in batches of at most `batch` rows (BLOBs as `\x<hex>`, everything else
/// `CAST(.. AS VARCHAR)`). Only one batch is buffered at a time. Returns the row count.
pub(crate) fn for_each_text_batch(
    source: &Path,
    schema: &str,
    table: &SourceTable,
    batch: usize,
    mut sink: impl FnMut(Vec<TextRow>) -> Result<()>,
) -> Result<u64> {
    let con = open_source_read_only(source)?;
    let projection = table
        .columns
        .iter()
        .map(|c| {
            if c.duckdb_type.eq_ignore_ascii_case("BLOB") {
                format!("{} || hex({})", quote_literal("\\x"), quote_ident(&c.name))
            } else {
                format!("CAST({} AS VARCHAR)", quote_ident(&c.name))
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let relation = source_relation(&con, schema, &table.name)?;
    let sql = format!("SELECT {projection} FROM {relation} ORDER BY ALL");
    let mut stmt = con
        .prepare(&sql)
        .map_err(db_err("cannot read source rows"))?;
    let width = table.columns.len();
    let mut rows = stmt.query([]).map_err(db_err("cannot read source rows"))?;
    let mut buf = Vec::with_capacity(batch.min(4096));
    let mut total = 0u64;
    while let Some(row) = rows.next().map_err(db_err("cannot read source rows"))? {
        let cells = (0..width)
            .map(|i| row.get::<_, Option<String>>(i))
            .collect::<duckdb::Result<Vec<_>>>();
        buf.push(cells.map_err(db_err("cannot read source rows"))?);
        total += 1;
        if buf.len() >= batch {
            sink(std::mem::take(&mut buf))?;
        }
    }
    if !buf.is_empty() {
        sink(buf)?;
    }
    Ok(total)
}
