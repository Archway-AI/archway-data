//! Sandboxed DuckDB → ZSTD Parquet export with Iceberg `FIELD_IDS`.
//!
//! The exporter runs in an in-memory DuckDB whose file access is confined to the pinned
//! source copy (and its WAL) plus one owner-only staging directory, with
//! `enable_external_access = false` and `lock_configuration = true` set before any
//! generated SQL runs; extension autoload / autoinstall and persistent secrets are off.
//! The source is attached `READ_ONLY`.

use std::fs;
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use duckdb::{Config, Connection};

use crate::error::{LakehouseError, Result};
use crate::schema::ResolvedField;

/// Bound on a single exported Parquet file loaded for upload (4 GiB).
pub const MAX_EXPORT_BYTES: u64 = 4 * 1024 * 1024 * 1024;

fn db(context: &'static str) -> impl Fn(duckdb::Error) -> LakehouseError {
    move |_| LakehouseError::Local(context)
}

pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

pub(crate) fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn path_literal(path: &Path) -> Result<String> {
    let s = path
        .to_str()
        .ok_or(LakehouseError::Local("staging path is not UTF-8"))?;
    if s.chars().any(char::is_control) {
        return Err(LakehouseError::Local(
            "staging path contains control characters",
        ));
    }
    Ok(quote_literal(s))
}

/// A sandboxed exporter bound to one pinned source.
pub(crate) struct Exporter {
    con: Connection,
    staging: PathBuf,
}

/// One exported Parquet file loaded into memory for upload.
pub(crate) struct ExportedParquet {
    pub bytes: Vec<u8>,
    pub rows: u64,
}

impl Exporter {
    pub(crate) fn open(pinned_source: &Path, staging: &Path) -> Result<Self> {
        let config = Config::default()
            .with("autoinstall_known_extensions", "false")
            .and_then(|c| c.with("autoload_known_extensions", "false"))
            .and_then(|c| c.with("allow_persistent_secrets", "false"))
            .map_err(db("cannot configure exporter DuckDB"))?;
        let con = Connection::open_in_memory_with_flags(config)
            .map_err(db("cannot open exporter DuckDB"))?;
        let mut wal = pinned_source.as_os_str().to_owned();
        wal.push(".wal");
        let wal = PathBuf::from(wal);
        con.execute_batch(&format!(
            "SET threads = 2; SET allowed_directories = [{}]; SET allowed_paths = [{}, {}]; \
             SET enable_external_access = false; SET lock_configuration = true;",
            path_literal(staging)?,
            path_literal(pinned_source)?,
            path_literal(&wal)?
        ))
        .map_err(db("cannot sandbox exporter DuckDB"))?;
        con.execute_batch(&format!(
            "ATTACH {} AS archway_src (READ_ONLY)",
            path_literal(pinned_source)?
        ))
        .map_err(db("cannot attach pinned source read-only"))?;
        Ok(Exporter {
            con,
            staging: staging.to_path_buf(),
        })
    }

    fn count(&self, sql: &str) -> Result<u64> {
        let n: i64 = self
            .con
            .query_row(sql, [], |r| r.get(0))
            .map_err(db("cannot count rows"))?;
        u64::try_from(n).map_err(|_| LakehouseError::Local("negative row count"))
    }

    /// Export `schema.table` projected onto `fields` with Parquet field ids.
    pub(crate) fn export(
        &self,
        schema: &str,
        table: &str,
        fields: &[ResolvedField],
        file_stem: &str,
    ) -> Result<ExportedParquet> {
        let qualified = format!("archway_src.{}.{}", quote_ident(schema), quote_ident(table));
        let projection = fields
            .iter()
            .map(|f| {
                let q = quote_ident(&f.name);
                match f.cast {
                    Some(t) => format!("CAST({q} AS {t}) AS {q}"),
                    None => q,
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let ids = fields
            .iter()
            .map(|f| format!("{}: {}", quote_literal(&f.name), f.id))
            .collect::<Vec<_>>()
            .join(", ");
        let path = self.staging.join(format!("{file_stem}.parquet"));
        let source_rows = self.count(&format!("SELECT count(*) FROM {qualified}"))?;
        self.con
            .execute_batch(&format!(
                "COPY (SELECT {projection} FROM {qualified}) TO {} \
                 (FORMAT PARQUET, COMPRESSION ZSTD, FIELD_IDS {{{ids}}})",
                path_literal(&path)?
            ))
            .map_err(db("cannot export table to Parquet"))?;
        let rows = self.count(&format!(
            "SELECT count(*) FROM read_parquet({})",
            path_literal(&path)?
        ))?;
        if rows != source_rows {
            return Err(LakehouseError::Local(
                "exported Parquet row count differs from the source",
            ));
        }
        let mut file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .map_err(|_| LakehouseError::Local("cannot reopen exported Parquet"))?;
        let mut bytes = Vec::new();
        (&mut file)
            .take(MAX_EXPORT_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| LakehouseError::Local("cannot read exported Parquet"))?;
        if bytes.len() as u64 > MAX_EXPORT_BYTES {
            return Err(LakehouseError::Local(
                "exported Parquet exceeds the upload bound",
            ));
        }
        if bytes.len() < 8 || &bytes[..4] != b"PAR1" || &bytes[bytes.len() - 4..] != b"PAR1" {
            return Err(LakehouseError::Local("exported file is not Parquet"));
        }
        let _ = fs::remove_file(&path);
        Ok(ExportedParquet { bytes, rows })
    }
}
