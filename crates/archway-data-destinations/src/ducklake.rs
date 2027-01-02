//! The `ducklake` destination writes Archway's versioned Parquet snapshot catalog
//! (`archway-parquet-snapshot/1`) in SQLite or PostgreSQL. Each publish commits
//! references to immutable, content-addressed Parquet files in one transaction.
//! The upstream DuckLake SQL schema uses `ducklake_metadata`, `ducklake_snapshot`
//! and `ducklake_data_file`. This catalog uses a different schema. Read snapshots
//! with [`DuckLakeCatalog`]. Upstream DuckLake attachment is unsupported.
//!
//! Every table, file path, schema column, retirement and lookup is keyed by
//! `(connector_name, table_name)`, so connectors sharing a table name in one catalog are
//! fully isolated. SQLite catalog tables (`PRAGMA user_version = 1`):
//! * `ducklake_snapshots(snapshot_id, created_at_utc, connector_name, publish_id, tables_published, rows_exported, bytes_written)`
//! * `ducklake_tables(connector_name, table_name, created_snapshot)`
//! * `ducklake_data_files(data_file_id, connector_name, table_name, begin_snapshot, end_snapshot, path, record_count, file_size_bytes, sha256)`
//! * `ducklake_schema_columns(connector_name, table_name, begin_snapshot, end_snapshot, column_index, column_name, column_type, nullable)`
//!
//! Data files live at `data/<connector>/<table>/<sha256>.parquet`. A file is visible at
//! snapshot `s` when `begin_snapshot <= s AND (end_snapshot IS NULL OR end_snapshot > s)`,
//! so earlier snapshots stay readable after later commits (time travel). A crash before
//! the catalog commit leaves only unreferenced Parquet files.
//!
//! SQLite readers take the catalog's shared lock (never creating the sidecar) for each read, so
//! they never observe a writer mid-commit, and open the catalog read-only
//! (`immutable=1`, or heap-only WAL index when a WAL is present) so they never write a byte.
//!
//! The catalog DSN (value of `catalog_dsn_env`) selects the catalog:
//! * `sqlite:` or `local` → `{data_path}/ducklake_catalog.sqlite3`
//! * `sqlite:/abs/path.sqlite3` / `sqlite:///abs/path.sqlite3` → that file
//! * `postgres://` / `postgresql://` → remote catalog (needs a catalog transport)

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

use archway_data_core::pyfmt::py_quote;
use archway_data_core::{OperationLock, refuse_symlink, refuse_symlink_components};
use archway_data_manifest::DestinationSpec;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::Serialize;

use crate::error::{DestinationError, Result, catalog_err, io_err, transport};
use crate::export::{ExportPlan, export_parquet, inspect_source, parquet_row_count};
use crate::util::{
    LOCK_TIMEOUT, StorageLocation, create_dir_0700_all, fsync_dir, parse_storage_location,
    rename_no_replace, require_env, require_identifier, require_within, sidecar,
    verify_existing_0600,
};
use crate::{
    DestinationBackend, DestinationCapability, DestinationPublishReceipt,
    DestinationPublishRequest, FingerprintTable, PostPublishVerification, PublishProgress,
    SharedTransport, SourceColumn, TransportError, TransportErrorCode, WriteMode,
    request_fingerprint, settle_verification,
};

/// Default catalog file name under `data_path`.
pub const DUCKLAKE_CATALOG_FILENAME: &str = "ducklake_catalog.sqlite3";
/// Format of the SQLite and PostgreSQL catalogs for the `ducklake` destination.
pub const CATALOG_FORMAT: &str = "archway-parquet-snapshot/1";
const CATALOG_VERSION: i64 = 1;

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS ducklake_snapshots (
    snapshot_id INTEGER PRIMARY KEY,
    created_at_utc TEXT NOT NULL,
    connector_name TEXT NOT NULL,
    publish_id TEXT NOT NULL,
    tables_published INTEGER NOT NULL,
    rows_exported INTEGER NOT NULL,
    bytes_written INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ducklake_tables (
    connector_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    created_snapshot INTEGER NOT NULL REFERENCES ducklake_snapshots(snapshot_id),
    PRIMARY KEY (connector_name, table_name)
);
CREATE TABLE IF NOT EXISTS ducklake_data_files (
    data_file_id INTEGER PRIMARY KEY AUTOINCREMENT,
    connector_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    begin_snapshot INTEGER NOT NULL REFERENCES ducklake_snapshots(snapshot_id),
    end_snapshot INTEGER REFERENCES ducklake_snapshots(snapshot_id),
    path TEXT NOT NULL,
    record_count INTEGER NOT NULL,
    file_size_bytes INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    FOREIGN KEY (connector_name, table_name) REFERENCES ducklake_tables(connector_name, table_name)
);
CREATE INDEX IF NOT EXISTS ducklake_data_files_live
    ON ducklake_data_files(connector_name, table_name, begin_snapshot, end_snapshot);
CREATE TABLE IF NOT EXISTS ducklake_schema_columns (
    connector_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    begin_snapshot INTEGER NOT NULL REFERENCES ducklake_snapshots(snapshot_id),
    end_snapshot INTEGER REFERENCES ducklake_snapshots(snapshot_id),
    column_index INTEGER NOT NULL,
    column_name TEXT NOT NULL,
    column_type TEXT NOT NULL,
    nullable INTEGER NOT NULL,
    FOREIGN KEY (connector_name, table_name) REFERENCES ducklake_tables(connector_name, table_name)
);
";

/// Where the catalog lives.
#[derive(Clone)]
enum CatalogLocation {
    LocalSqlite(PathBuf),
    RemotePostgres(String),
}

/// A single immutable file plus the ordered source schema at the commit.
pub struct DuckLakeTableCommit<'a> {
    pub name: &'a str,
    pub columns: &'a [SourceColumn],
    pub relative_path: String,
    pub rows: i64,
    pub bytes: i64,
    pub sha256: &'a str,
}

/// All catalog mutations for one publish. Files are sealed and durable before this call.
pub struct DuckLakeSnapshotCommit<'a> {
    pub connector_name: &'a str,
    pub publish_id: &'a str,
    pub created_at_utc: &'a str,
    pub write_mode: WriteMode,
    pub bytes_written: i64,
    pub rows_exported: i64,
    pub tables: Vec<DuckLakeTableCommit<'a>>,
}

impl DuckLakeSnapshotCommit<'_> {
    pub fn fingerprint(&self) -> String {
        let tables: Vec<_> = self
            .tables
            .iter()
            .map(|t| FingerprintTable {
                name: t.name,
                columns: t.columns,
                row_count: t.rows as u64,
                content_sha256: t.sha256,
            })
            .collect();
        request_fingerprint(self.write_mode, &tables)
    }
}

pub struct DuckLakeCommitResult {
    pub snapshot_id: i64,
    pub bytes_written: i64,
    pub replayed: bool,
}

/// A catalog row. Only the destination resolves it to a local path.
#[derive(Clone)]
pub struct DuckLakeFileRecord {
    pub relative_path: String,
    pub record_count: i64,
    pub file_size_bytes: i64,
    pub sha256: String,
    pub begin_snapshot: i64,
    pub end_snapshot: Option<i64>,
}

/// PostgreSQL catalog interface. Implementations must serialize commits across writers.
pub trait DuckLakeCatalogTransport: Send {
    fn validate_dsn(&mut self, dsn: &str) -> Result<(), TransportError>;
    fn commit_snapshot(
        &mut self,
        commit: &DuckLakeSnapshotCommit<'_>,
    ) -> Result<DuckLakeCommitResult, TransportError>;
    fn read_snapshots(&mut self) -> Result<Vec<DuckLakeSnapshot>, TransportError>;
    fn live_files(
        &mut self,
        snapshot: i64,
        connector: &str,
        table: &str,
    ) -> Result<Vec<DuckLakeFileRecord>, TransportError>;
}

/// Deterministic catalog for testing remote publish and time travel without a server.
#[derive(Default)]
pub struct InMemoryDuckLakeCatalogTransport {
    dsn_hash: Option<String>,
    snapshots: Vec<(DuckLakeSnapshot, String)>,
    files: BTreeMap<(String, String), Vec<DuckLakeFileRecord>>,
}

impl InMemoryDuckLakeCatalogTransport {
    pub fn new() -> Self {
        Self::default()
    }
}

impl DuckLakeCatalogTransport for InMemoryDuckLakeCatalogTransport {
    fn validate_dsn(&mut self, dsn: &str) -> Result<(), TransportError> {
        let hash = crate::util::sha256_hex(dsn.as_bytes());
        if self
            .dsn_hash
            .as_ref()
            .is_some_and(|previous| previous != &hash)
        {
            return Err(TransportError::new(TransportErrorCode::PermissionDenied));
        }
        self.dsn_hash = Some(hash);
        Ok(())
    }

    fn commit_snapshot(
        &mut self,
        commit: &DuckLakeSnapshotCommit<'_>,
    ) -> Result<DuckLakeCommitResult, TransportError> {
        let fingerprint = commit.fingerprint();
        if let Some((snapshot, prior)) = self.snapshots.iter().find(|(s, _)| {
            s.connector_name == commit.connector_name && s.publish_id == commit.publish_id
        }) {
            if prior != &fingerprint {
                return Err(TransportError::new(TransportErrorCode::ConstraintViolation));
            }
            return Ok(DuckLakeCommitResult {
                snapshot_id: snapshot.snapshot_id,
                bytes_written: snapshot.bytes_written,
                replayed: true,
            });
        }
        let snapshot_id = self.snapshots.len() as i64 + 1;
        for table in &commit.tables {
            let files = self
                .files
                .entry((commit.connector_name.into(), table.name.into()))
                .or_default();
            if commit.write_mode == WriteMode::Replace {
                for file in files.iter_mut().filter(|f| f.end_snapshot.is_none()) {
                    file.end_snapshot = Some(snapshot_id);
                }
            }
            files.push(DuckLakeFileRecord {
                relative_path: table.relative_path.clone(),
                record_count: table.rows,
                file_size_bytes: table.bytes,
                sha256: table.sha256.into(),
                begin_snapshot: snapshot_id,
                end_snapshot: None,
            });
        }
        self.snapshots.push((
            DuckLakeSnapshot {
                snapshot_id,
                created_at_utc: commit.created_at_utc.into(),
                connector_name: commit.connector_name.into(),
                publish_id: commit.publish_id.into(),
                tables_published: commit.tables.len() as i64,
                rows_exported: commit.rows_exported,
                bytes_written: commit.bytes_written,
            },
            fingerprint,
        ));
        Ok(DuckLakeCommitResult {
            snapshot_id,
            bytes_written: commit.bytes_written,
            replayed: false,
        })
    }

    fn read_snapshots(&mut self) -> Result<Vec<DuckLakeSnapshot>, TransportError> {
        Ok(self
            .snapshots
            .iter()
            .map(|(snapshot, _)| snapshot.clone())
            .collect())
    }

    fn live_files(
        &mut self,
        snapshot: i64,
        connector: &str,
        table: &str,
    ) -> Result<Vec<DuckLakeFileRecord>, TransportError> {
        if !(1..=self.snapshots.len() as i64).contains(&snapshot) {
            return Err(TransportError::new(TransportErrorCode::TableNotFound));
        }
        Ok(self
            .files
            .get(&(connector.into(), table.into()))
            .into_iter()
            .flatten()
            .filter(|file| {
                file.begin_snapshot <= snapshot
                    && file.end_snapshot.is_none_or(|end| snapshot < end)
            })
            .cloned()
            .collect())
    }
}

type Remote = SharedTransport<dyn DuckLakeCatalogTransport>;

fn lock_catalog(
    remote: &Remote,
) -> Result<std::sync::MutexGuard<'_, Box<dyn DuckLakeCatalogTransport>>> {
    remote
        .lock()
        .map_err(|_| DestinationError::Catalog("catalog transport unavailable".into()))
}

/// Test-only fault injection: fail a publish at a fixed point.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DuckLakeFaultPoint {
    /// After the SQLite catalog transaction commits, before its checkpoint, sidecar
    /// permissions and directory `fsync`.
    AfterCatalogCommit,
}

/// Archway Parquet snapshots with a SQLite or PostgreSQL catalog.
#[derive(Clone)]
pub struct DuckLakeDestination {
    catalog_dsn_env: String,
    data: StorageLocation,
    catalog: std::result::Result<CatalogLocation, DestinationError>,
    remote: Option<Remote>,
    fault: Option<DuckLakeFaultPoint>,
    last_verification: Option<PostPublishVerification>,
}

impl std::fmt::Debug for DuckLakeDestination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckLakeDestination")
            .field("catalog_dsn_env", &self.catalog_dsn_env)
            .field("capability", &self.capability())
            .finish_non_exhaustive()
    }
}

fn parse_catalog_dsn(
    env_name: &str,
    value: &str,
    data_root: Option<&Path>,
) -> Result<CatalogLocation> {
    let v = value.trim();
    let lower = v.to_ascii_lowercase();
    if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
        crate::postgres::validate_postgres_dsn(env_name, v)?;
        return Ok(CatalogLocation::RemotePostgres(v.into()));
    }
    let rest = if v == "local" {
        ""
    } else if let Some(r) = v.strip_prefix("sqlite://") {
        r
    } else if let Some(r) = v.strip_prefix("sqlite:") {
        r
    } else {
        return Err(DestinationError::InvalidConfig(format!(
            "{env_name} must be `sqlite:` (catalog under data_path), `sqlite:/absolute/path.sqlite3` or a postgres:// catalog DSN"
        )));
    };
    if rest.is_empty() {
        let root = data_root.ok_or_else(|| {
            DestinationError::InvalidConfig(format!("{env_name}=sqlite: needs a local data_path"))
        })?;
        return Ok(CatalogLocation::LocalSqlite(
            root.join(DUCKLAKE_CATALOG_FILENAME),
        ));
    }
    let path = PathBuf::from(rest);
    if !path.is_absolute()
        || rest.chars().any(char::is_control)
        || path
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
    {
        return Err(DestinationError::InvalidConfig(format!(
            "{env_name} SQLite catalog path must be absolute without '.' or '..' components"
        )));
    }
    Ok(CatalogLocation::LocalSqlite(path))
}

impl DuckLakeDestination {
    /// Build from a manifest `ducklake` destination and the scoped environment.
    /// Configuration errors are deferred to [`DestinationBackend::preflight`].
    pub fn from_spec(spec: &DestinationSpec, env: &BTreeMap<String, String>) -> Result<Self> {
        let DestinationSpec::DuckLake {
            catalog_dsn_env,
            data_path,
        } = spec
        else {
            return Err(DestinationError::InvalidConfig(format!(
                "expected a ducklake destination, got {}",
                spec.kind()
            )));
        };
        let data = parse_storage_location("destination.data_path", data_path)?;
        let local = match &data {
            StorageLocation::Local(p) => Some(p.as_path()),
            StorageLocation::ObjectStore(_) => None,
        };
        let catalog = require_env(env, catalog_dsn_env)
            .and_then(|v| parse_catalog_dsn(catalog_dsn_env, v, local));
        Ok(DuckLakeDestination {
            catalog_dsn_env: catalog_dsn_env.clone(),
            data,
            catalog,
            remote: None,
            fault: None,
            last_verification: None,
        })
    }

    #[doc(hidden)]
    #[must_use]
    pub fn with_fault_point(mut self, point: DuckLakeFaultPoint) -> Self {
        self.fault = Some(point);
        self
    }

    #[must_use]
    pub fn with_catalog_transport(self, transport: Box<dyn DuckLakeCatalogTransport>) -> Self {
        self.with_shared_catalog_transport(crate::share(transport))
    }

    pub(crate) fn with_shared_catalog_transport(mut self, transport: Remote) -> Self {
        if self.uses_postgres_catalog() {
            self.remote = Some(transport);
        }
        self
    }

    /// Whether this catalog can use a PostgreSQL transport.
    pub fn uses_postgres_catalog(&self) -> bool {
        matches!(self.catalog, Ok(CatalogLocation::RemotePostgres(_)))
    }

    /// Local data root (`data_path`).
    pub fn data_root(&self) -> Result<&Path> {
        match &self.data {
            StorageLocation::Local(p) => Ok(p),
            StorageLocation::ObjectStore(_) => Err(DestinationError::TransportUnavailable(
                "ducklake (object-store data_path; configure an object-store transport)".into(),
            )),
        }
    }

    /// Local SQLite catalog path.
    pub fn catalog_path(&self) -> Result<&Path> {
        match &self.catalog {
            Ok(CatalogLocation::LocalSqlite(p)) => Ok(p),
            Ok(CatalogLocation::RemotePostgres(_)) if self.remote.is_some() => Err(
                DestinationError::Unsupported("Postgres catalog has no SQLite path".into()),
            ),
            Ok(CatalogLocation::RemotePostgres(_)) => {
                Err(DestinationError::TransportUnavailable(format!(
                    "ducklake (remote Postgres catalog in {}; configure a catalog transport or use sqlite:)",
                    self.catalog_dsn_env
                )))
            }
            Err(e) => Err(e.clone()),
        }
    }

    /// Read-only catalog handle (never creates or mutates files).
    pub fn reader(&self) -> Result<DuckLakeCatalog> {
        if let Some(remote) = &self.remote {
            self.preflight()?;
            return Ok(DuckLakeCatalog {
                location: ReaderLocation::Postgres(remote.clone()),
                data_root: self.data_root()?.to_path_buf(),
            });
        }
        DuckLakeCatalog::open_read_only(self.catalog_path()?, self.data_root()?)
    }

    /// All committed snapshots, oldest first.
    pub fn list_snapshots(&self) -> Result<Vec<DuckLakeSnapshot>> {
        self.reader()?.list_snapshots()
    }

    /// Data files of `connector.table_name` visible at `snapshot_id`.
    pub fn snapshot_files(
        &self,
        snapshot_id: i64,
        connector: &str,
        table_name: &str,
    ) -> Result<Vec<DuckLakeDataFile>> {
        self.reader()?
            .snapshot_files(snapshot_id, connector, table_name)
    }

    fn publish_local(
        &self,
        req: &DestinationPublishRequest,
        progress: &mut PublishProgress,
    ) -> Result<DestinationPublishReceipt> {
        let started = Instant::now();
        req.validate()?;
        let data_root = self.data_root()?.to_path_buf();
        // Both catalogs serialize content-addressed placement at the warehouse.
        let catalog_path = if self.remote.is_some() {
            data_root.join(DUCKLAKE_CATALOG_FILENAME)
        } else {
            self.catalog_path()?.to_path_buf()
        };
        let pinned = req.pin_source()?;
        let tables = inspect_source(pinned.path(), &req.source_schema, req.tables.as_deref())?;
        progress.plan(tables.iter().map(|t| t.name.as_str()));
        progress.write_mode(req.write_mode);
        if self.remote.is_some() {
            for col in tables.iter().flat_map(|table| &table.columns) {
                require_identifier("column name", &col.name)?;
            }
        }
        create_dir_0700_all(&data_root)?;
        if let Some(parent) = catalog_path.parent() {
            create_dir_0700_all(parent)?;
        }
        let _lock = OperationLock::acquire_exclusive(&catalog_path, LOCK_TIMEOUT)?;
        let staging = tempfile::Builder::new()
            .prefix(".archway-staging-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(&data_root)
            .map_err(|e| io_err("cannot create staging directory", &e))?;
        let plan: Vec<_> = tables.iter().map(ExportPlan::plain).collect();
        let exported = export_parquet(pinned.path(), &req.source_schema, &plan, staging.path())?;

        // Move each file to its immutable content-addressed location.
        let mut placed = Vec::with_capacity(exported.len());
        let size = |n: u64| {
            i64::try_from(n).map_err(|_| DestinationError::Catalog("catalog count overflow".into()))
        };
        let mut new_bytes = 0u64;
        let mut receipt = DestinationPublishReceipt::new("ducklake", req, String::new());
        receipt.warnings.push(format!(
            "catalog_format: {CATALOG_FORMAT}. Upstream DuckLake ATTACH is unsupported."
        ));
        for (table, file) in tables.iter().zip(&exported) {
            let rel = format!(
                "data/{}/{}/{}.parquet",
                req.connector_name, file.table, file.sha256
            );
            let dest = data_root.join(&rel);
            create_dir_0700_all(dest.parent().unwrap_or(&data_root))?;
            if fs::symlink_metadata(&dest).is_ok() {
                verify_existing_0600(&dest, &file.sha256, file.bytes)?;
                receipt.table_outcomes.insert(
                    file.table.clone(),
                    "committed (reused content-addressed file)".into(),
                );
            } else {
                rename_no_replace(&file.path, &dest)?;
                new_bytes += file.bytes;
                receipt
                    .table_outcomes
                    .insert(file.table.clone(), "committed".into());
            }
            receipt.tables_published.push(file.table.clone());
            receipt.checksums.insert(rel.clone(), file.sha256.clone());
            placed.push(DuckLakeTableCommit {
                name: &table.name,
                columns: &table.columns,
                relative_path: rel,
                rows: size(file.rows)?,
                bytes: size(file.bytes)?,
                sha256: &file.sha256,
            });
        }
        drop(staging);

        receipt.rows_exported = exported.iter().map(|f| f.rows).sum();
        let commit = DuckLakeSnapshotCommit {
            connector_name: &req.connector_name,
            publish_id: &req.publish_id,
            write_mode: req.write_mode,
            created_at_utc: &archway_data_core::pyfmt::py_isoformat_utc(&chrono::Utc::now()),
            bytes_written: size(new_bytes)?,
            rows_exported: size(receipt.rows_exported)?,
            tables: placed,
        };
        let outcome = if let Some(remote) = &self.remote {
            lock_catalog(remote)?
                .commit_snapshot(&commit)
                .map_err(|err| {
                    if err.code == TransportErrorCode::CommitUncertain {
                        DestinationError::CommitUncertain {
                            publish_id: req.publish_id.clone(),
                        }
                    } else {
                        transport("commit_snapshot")(err)
                    }
                })?
        } else {
            receipt.manifest_path = Some(catalog_path.to_string_lossy().into_owned());
            Self::commit_sqlite(&catalog_path, &commit, || {
                // The snapshot is visible from here on, whatever fails afterwards.
                progress.all_visible();
                match self.fault {
                    Some(point @ DuckLakeFaultPoint::AfterCatalogCommit) => {
                        Err(DestinationError::Io(format!("injected fault at {point:?}")))
                    }
                    None => Ok(()),
                }
            })?
        };
        progress.all_visible();
        receipt.snapshot_id = outcome.snapshot_id.to_string();
        receipt.bytes_written = u64::try_from(outcome.bytes_written)
            .map_err(|_| DestinationError::Catalog("invalid committed size".into()))?;
        receipt.replayed = outcome.replayed;
        if outcome.replayed {
            for status in receipt.table_outcomes.values_mut() {
                *status = "already_committed".into();
            }
        }
        receipt.wall_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(receipt)
    }

    /// Commit `commit` in one SQLite transaction. `committed` runs right after the
    /// transaction commits, before the checkpoint and the sidecar and directory syncs.
    fn commit_sqlite(
        catalog_path: &Path,
        commit: &DuckLakeSnapshotCommit<'_>,
        committed: impl FnOnce() -> Result<()>,
    ) -> Result<DuckLakeCommitResult> {
        let conn = commit.connector_name;
        let mut con = open_catalog_rw(catalog_path)?;
        let tx = con
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(catalog_err("cannot begin catalog transaction"))?;
        let snapshot_id: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(snapshot_id), 0) + 1 FROM ducklake_snapshots",
                [],
                |r| r.get(0),
            )
            .map_err(catalog_err("cannot allocate snapshot id"))?;
        tx.execute(
            "INSERT INTO ducklake_snapshots VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                snapshot_id,
                commit.created_at_utc,
                conn,
                commit.publish_id,
                commit.tables.len() as i64,
                commit.rows_exported,
                commit.bytes_written
            ],
        )
        .map_err(catalog_err("cannot record snapshot"))?;
        for table in &commit.tables {
            tx.execute(
                "INSERT OR IGNORE INTO ducklake_tables(connector_name, table_name, created_snapshot) VALUES (?1, ?2, ?3)",
                params![conn, table.name, snapshot_id],
            )
            .map_err(catalog_err("cannot register table"))?;
            if commit.write_mode == WriteMode::Replace {
                tx.execute(
                    "UPDATE ducklake_data_files SET end_snapshot = ?1 \
                     WHERE connector_name = ?2 AND table_name = ?3 AND end_snapshot IS NULL",
                    params![snapshot_id, conn, table.name],
                )
                .map_err(catalog_err("cannot retire data files"))?;
            }
            tx.execute(
                "INSERT INTO ducklake_data_files(connector_name, table_name, begin_snapshot, end_snapshot, path, record_count, file_size_bytes, sha256) \
                 VALUES (?1, ?2, ?3, NULL, ?4, ?5, ?6, ?7)",
                params![conn, table.name, snapshot_id, table.relative_path, table.rows, table.bytes, table.sha256],
            )
            .map_err(catalog_err("cannot record data file"))?;
            tx.execute(
                "UPDATE ducklake_schema_columns SET end_snapshot = ?1 \
                 WHERE connector_name = ?2 AND table_name = ?3 AND end_snapshot IS NULL",
                params![snapshot_id, conn, table.name],
            )
            .map_err(catalog_err("cannot retire schema columns"))?;
            for (i, col) in table.columns.iter().enumerate() {
                tx.execute(
                    "INSERT INTO ducklake_schema_columns VALUES (?1, ?2, ?3, NULL, ?4, ?5, ?6, ?7)",
                    params![
                        conn,
                        table.name,
                        snapshot_id,
                        i as i64,
                        col.name,
                        col.duckdb_type,
                        i64::from(col.nullable)
                    ],
                )
                .map_err(catalog_err("cannot record schema column"))?;
            }
        }
        tx.commit()
            .map_err(catalog_err("cannot commit catalog transaction"))?;
        committed()?;
        con.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
            .map_err(catalog_err("cannot checkpoint catalog"))?;
        drop(con);
        enforce_0600_sidecars(catalog_path)?;
        if let Some(parent) = catalog_path.parent() {
            fsync_dir(parent)?;
        }
        Ok(DuckLakeCommitResult {
            snapshot_id,
            bytes_written: commit.bytes_written,
            replayed: false,
        })
    }
}

impl DestinationBackend for DuckLakeDestination {
    fn kind(&self) -> &'static str {
        "ducklake"
    }

    fn capability(&self) -> DestinationCapability {
        match (&self.data, &self.catalog) {
            (StorageLocation::Local(_), Ok(CatalogLocation::LocalSqlite(_))) => {
                DestinationCapability::ActiveLocal
            }
            (StorageLocation::Local(_), Ok(CatalogLocation::RemotePostgres(_)))
                if self.remote.is_some() =>
            {
                DestinationCapability::ActiveWithTransport
            }
            _ => DestinationCapability::PreflightOnly,
        }
    }

    fn preflight(&self) -> Result<()> {
        let data_root = self.data_root()?;
        if let (Some(remote), Ok(CatalogLocation::RemotePostgres(dsn))) =
            (&self.remote, &self.catalog)
        {
            refuse_symlink_components(data_root)?;
            return lock_catalog(remote)?
                .validate_dsn(dsn)
                .map_err(transport("validate_catalog"));
        }
        let catalog = self.catalog_path()?;
        refuse_symlink_components(data_root)?;
        refuse_symlink_components(catalog)?;
        Ok(())
    }

    fn publish(
        &mut self,
        request: &DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt> {
        // One catalog transaction commits every table: they become visible together.
        let mut progress = PublishProgress::default();
        progress.plan(request.tables.iter().flatten());
        let mut result = self
            .preflight()
            .and_then(|()| self.publish_local(request, &mut progress));
        let mut verification = settle_verification("ducklake", &progress, &mut result);
        if let Ok(CatalogLocation::RemotePostgres(dsn)) = &self.catalog {
            let secrets = crate::postgres::dsn_secrets(dsn);
            verification.scrub(&secrets);
            self.last_verification = Some(verification);
            let mut receipt = result.map_err(|err| err.scrub(&secrets))?;
            receipt.scrub(&secrets);
            return Ok(receipt);
        }
        self.last_verification = Some(verification);
        result
    }

    fn post_publish_verification(&self) -> Option<PostPublishVerification> {
        self.last_verification.clone()
    }
}

fn enforce_0600_sidecars(path: &Path) -> Result<()> {
    for suffix in ["", "-wal", "-shm"] {
        let p = sidecar(path, suffix);
        match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&p)
        {
            Ok(f) => {
                let meta = f
                    .metadata()
                    .map_err(|e| io_err("cannot fstat catalog file", &e))?;
                if meta.file_type().is_file() && meta.permissions().mode() & 0o7777 != 0o600 {
                    f.set_permissions(fs::Permissions::from_mode(0o600))
                        .map_err(|e| io_err(format!("cannot chmod {}", p.display()), &e))?;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) if e.raw_os_error() == Some(libc::ELOOP) => {
                return Err(DestinationError::Symlink(p));
            }
            Err(e) => return Err(io_err(format!("cannot open {}", p.display()), &e)),
        }
    }
    Ok(())
}

/// Refuse a catalog whose path (or sidecars) are symlinked, and pin its identity.
fn verify_catalog_path(path: &Path) -> Result<()> {
    refuse_symlink_components(path)?;
    for suffix in ["-wal", "-shm", "-journal"] {
        refuse_symlink(&sidecar(path, suffix))?;
    }
    Ok(())
}

/// Require that `path` still names the inode `held` was opened on (no swap between our
/// `O_NOFOLLOW` open and SQLite's path-based open).
fn require_same_inode(path: &Path, held: &File) -> Result<()> {
    let ours = held
        .metadata()
        .map_err(|e| io_err("cannot fstat catalog", &e))?;
    let now = fs::symlink_metadata(path).map_err(|e| io_err("cannot inspect catalog", &e))?;
    if !now.file_type().is_file() || now.dev() != ours.dev() || now.ino() != ours.ino() {
        return Err(DestinationError::Catalog(
            "catalog path changed while it was being opened".into(),
        ));
    }
    Ok(())
}

fn check_catalog_version(con: &Connection, writable: bool) -> Result<()> {
    let version: i64 = con
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(catalog_err("cannot read catalog version"))?;
    match version {
        CATALOG_VERSION => Ok(()),
        0 if writable => {
            let legacy: Option<String> = con
                .query_row("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'ducklake_snapshots'", [], |r| r.get(0))
                .optional()
                .map_err(catalog_err("cannot inspect catalog"))?;
            if legacy.is_some() {
                return Err(DestinationError::Catalog(
                    "catalog uses an unsupported legacy layout (no connector namespacing)".into(),
                ));
            }
            con.execute_batch(SCHEMA_SQL)
                .map_err(catalog_err("cannot initialise catalog schema"))?;
            con.execute_batch(&format!("PRAGMA user_version = {CATALOG_VERSION}"))
                .map_err(catalog_err("cannot stamp catalog version"))
        }
        _ => Err(DestinationError::Catalog(format!(
            "unsupported catalog version {version}"
        ))),
    }
}

fn open_catalog_rw(path: &Path) -> Result<Connection> {
    verify_catalog_path(path)?;
    // Pre-create 0600 with O_NOFOLLOW so the catalog is never world-readable, and keep the
    // descriptor to prove SQLite opened the same inode.
    let held = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                DestinationError::Symlink(path.to_path_buf())
            } else {
                io_err(format!("cannot create catalog {}", path.display()), &e)
            }
        })?;
    held.set_permissions(fs::Permissions::from_mode(0o600))
        .map_err(|e| io_err("cannot chmod catalog", &e))?;
    let con = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(catalog_err("cannot open catalog"))?;
    require_same_inode(path, &held)?;
    drop(held);
    con.busy_timeout(Duration::from_secs(30))
        .map_err(catalog_err("cannot set busy timeout"))?;
    con.query_row("PRAGMA journal_mode=WAL", [], |_| Ok(()))
        .map_err(catalog_err("cannot enable WAL"))?;
    con.execute_batch("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;")
        .map_err(catalog_err("cannot configure catalog"))?;
    check_catalog_version(&con, true)?;
    enforce_0600_sidecars(path)?;
    Ok(con)
}

/// One committed snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DuckLakeSnapshot {
    /// Monotonic snapshot id (1, 2, ...), global to the catalog.
    pub snapshot_id: i64,
    /// Commit time (UTC ISO-8601).
    pub created_at_utc: String,
    /// Connector that published it.
    pub connector_name: String,
    /// Publish id of the commit.
    pub publish_id: String,
    /// Tables in the publish.
    pub tables_published: i64,
    /// Rows exported by the publish.
    pub rows_exported: i64,
    /// Bytes of newly placed data files.
    pub bytes_written: i64,
}

/// One data file visible at a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DuckLakeDataFile {
    /// Connector.
    pub connector_name: String,
    /// Table name.
    pub table_name: String,
    /// Path relative to the data root.
    pub relative_path: String,
    /// Absolute path (verified under `{data_root}/data`, no symlinks).
    pub path: PathBuf,
    /// Records in the file.
    pub record_count: i64,
    /// File size in bytes.
    pub file_size_bytes: i64,
    /// Content SHA-256 (also the file name).
    pub sha256: String,
    /// Snapshot that added the file.
    pub begin_snapshot: i64,
    /// Snapshot that retired the file, if any.
    pub end_snapshot: Option<i64>,
}

#[derive(Clone)]
enum ReaderLocation {
    Sqlite(PathBuf),
    Postgres(Remote),
}

enum CatalogRead<'a> {
    Sqlite(&'a Connection),
    Postgres(&'a mut dyn DuckLakeCatalogTransport),
}

/// Read-only Archway snapshot catalog. Each SQLite read holds the catalog's shared lock (coordinating
/// with writers, never creating the sidecar) and opens `file:…?mode=ro&immutable=1` (or a
/// heap-only WAL index when a WAL file is present) with `query_only`, so inspection never
/// writes a byte to the catalog, its WAL or its SHM.
#[derive(Clone)]
pub struct DuckLakeCatalog {
    location: ReaderLocation,
    data_root: PathBuf,
}

impl std::fmt::Debug for DuckLakeCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckLakeCatalog").finish_non_exhaustive()
    }
}

impl DuckLakeCatalog {
    /// Validate an existing catalog for read-only use.
    pub fn open_read_only(catalog_path: &Path, data_root: &Path) -> Result<Self> {
        refuse_symlink_components(data_root)?;
        verify_catalog_path(catalog_path)?;
        match fs::symlink_metadata(catalog_path) {
            Ok(m) if m.file_type().is_file() => {}
            Ok(_) => {
                return Err(DestinationError::Catalog(
                    "catalog is not a regular file".into(),
                ));
            }
            Err(_) => {
                return Err(DestinationError::Catalog(
                    "catalog does not exist (no snapshots committed)".into(),
                ));
            }
        }
        let catalog = DuckLakeCatalog {
            location: ReaderLocation::Sqlite(catalog_path.to_path_buf()),
            data_root: data_root.to_path_buf(),
        };
        catalog.with_read(|_| Ok(()))?;
        Ok(catalog)
    }

    /// Hold the SQLite shared file lock or the PostgreSQL session for the read.
    fn with_read<T>(&self, f: impl FnOnce(CatalogRead<'_>) -> Result<T>) -> Result<T> {
        let catalog_path = match &self.location {
            ReaderLocation::Postgres(remote) => {
                return f(CatalogRead::Postgres(lock_catalog(remote)?.as_mut()));
            }
            ReaderLocation::Sqlite(path) => path,
        };
        let _lock = OperationLock::acquire_shared_readonly(catalog_path, LOCK_TIMEOUT)?;
        verify_catalog_path(catalog_path)?;
        let held = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(catalog_path)
            .map_err(|e| {
                if e.raw_os_error() == Some(libc::ELOOP) {
                    DestinationError::Symlink(catalog_path.clone())
                } else {
                    DestinationError::Catalog(
                        "catalog does not exist (no snapshots committed)".into(),
                    )
                }
            })?;
        let live_wal = fs::symlink_metadata(sidecar(catalog_path, "-wal")).is_ok();
        let encoded = py_quote(&catalog_path.to_string_lossy(), "/:");
        let option = if live_wal {
            "vfs=unix-none"
        } else {
            "immutable=1"
        };
        let con = Connection::open_with_flags(
            format!("file:{encoded}?mode=ro&{option}"),
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(catalog_err("cannot open catalog read-only"))?;
        require_same_inode(catalog_path, &held)?;
        if live_wal {
            con.query_row("PRAGMA locking_mode=EXCLUSIVE", [], |_| Ok(()))
                .map_err(catalog_err("cannot configure read-only catalog"))?;
        }
        con.execute_batch("PRAGMA query_only=ON")
            .map_err(catalog_err("cannot configure read-only catalog"))?;
        check_catalog_version(&con, false)?;
        let out = f(CatalogRead::Sqlite(&con))?;
        drop(con);
        drop(held);
        Ok(out)
    }

    /// All committed snapshots, oldest first.
    pub fn list_snapshots(&self) -> Result<Vec<DuckLakeSnapshot>> {
        self.with_read(|reader| {
            let con = match reader {
                CatalogRead::Postgres(remote) => return remote.read_snapshots().map_err(transport("read_snapshots")),
                CatalogRead::Sqlite(con) => con,
            };
            let mut stmt = con
                .prepare(
                    "SELECT snapshot_id, created_at_utc, connector_name, publish_id, tables_published, rows_exported, bytes_written \
                     FROM ducklake_snapshots ORDER BY snapshot_id",
                )
                .map_err(catalog_err("cannot list snapshots"))?;
            stmt.query_map([], |r| {
                Ok(DuckLakeSnapshot {
                    snapshot_id: r.get(0)?,
                    created_at_utc: r.get(1)?,
                    connector_name: r.get(2)?,
                    publish_id: r.get(3)?,
                    tables_published: r.get(4)?,
                    rows_exported: r.get(5)?,
                    bytes_written: r.get(6)?,
                })
            })
            .and_then(|rows| rows.collect())
            .map_err(catalog_err("cannot list snapshots"))
        })
    }

    fn files_locked(
        &self,
        reader: CatalogRead<'_>,
        snapshot_id: i64,
        connector: &str,
        table_name: &str,
    ) -> Result<Vec<DuckLakeDataFile>> {
        require_identifier("connector_name", connector)?;
        require_identifier("table name", table_name)?;
        let rows = match reader {
            CatalogRead::Postgres(remote) => remote
                .live_files(snapshot_id, connector, table_name)
                .map_err(transport("live_files"))?,
            CatalogRead::Sqlite(con) => {
                Self::sqlite_files(con, snapshot_id, connector, table_name)?
            }
        };
        let table_dir = self.data_root.join("data").join(connector).join(table_name);
        rows.into_iter()
            .map(|row| {
                if matches!(self.location, ReaderLocation::Postgres(_))
                    && (row.sha256.len() != 64
                        || !row.sha256.bytes().all(|b| b.is_ascii_hexdigit())
                        || row.relative_path
                            != format!("data/{connector}/{table_name}/{}.parquet", row.sha256)
                        || row.record_count < 0
                        || row.file_size_bytes < 0
                        || !(1..=snapshot_id).contains(&row.begin_snapshot)
                        || row.end_snapshot.is_some_and(|end| end <= snapshot_id))
                {
                    return Err(DestinationError::Catalog(
                        "invalid catalog file record".into(),
                    ));
                }
                let rel_path = Path::new(&row.relative_path);
                if rel_path.is_absolute()
                    || rel_path
                        .components()
                        .any(|c| !matches!(c, Component::Normal(_)))
                {
                    return Err(DestinationError::Catalog(
                        "catalog references an unsafe path".into(),
                    ));
                }
                let path = self.data_root.join(rel_path);
                require_within(&table_dir, &path)?;
                Ok(DuckLakeDataFile {
                    connector_name: connector.to_string(),
                    table_name: table_name.to_string(),
                    relative_path: row.relative_path,
                    path,
                    record_count: row.record_count,
                    file_size_bytes: row.file_size_bytes,
                    sha256: row.sha256,
                    begin_snapshot: row.begin_snapshot,
                    end_snapshot: row.end_snapshot,
                })
            })
            .collect()
    }

    fn sqlite_files(
        con: &Connection,
        snapshot_id: i64,
        connector: &str,
        table_name: &str,
    ) -> Result<Vec<DuckLakeFileRecord>> {
        let exists: Option<i64> = con
            .query_row(
                "SELECT snapshot_id FROM ducklake_snapshots WHERE snapshot_id = ?1",
                [snapshot_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(catalog_err("cannot resolve snapshot"))?;
        if exists.is_none() {
            return Err(DestinationError::Catalog(format!(
                "snapshot {snapshot_id} does not exist"
            )));
        }
        let mut stmt = con
            .prepare(
                "SELECT path, record_count, file_size_bytes, sha256, begin_snapshot, end_snapshot FROM ducklake_data_files \
                 WHERE connector_name = ?1 AND table_name = ?2 AND begin_snapshot <= ?3 \
                   AND (end_snapshot IS NULL OR end_snapshot > ?3) \
                 ORDER BY data_file_id",
            )
            .map_err(catalog_err("cannot resolve snapshot files"))?;
        stmt.query_map(params![connector, table_name, snapshot_id], |r| {
            Ok(DuckLakeFileRecord {
                relative_path: r.get(0)?,
                record_count: r.get(1)?,
                file_size_bytes: r.get(2)?,
                sha256: r.get(3)?,
                begin_snapshot: r.get(4)?,
                end_snapshot: r.get(5)?,
            })
        })
        .and_then(|rows| rows.collect())
        .map_err(catalog_err("cannot resolve snapshot files"))
    }

    /// Data files of `connector.table_name` visible at `snapshot_id` (time travel).
    pub fn snapshot_files(
        &self,
        snapshot_id: i64,
        connector: &str,
        table_name: &str,
    ) -> Result<Vec<DuckLakeDataFile>> {
        self.with_read(|con| self.files_locked(con, snapshot_id, connector, table_name))
    }

    /// Rows of `connector.table_name` at `snapshot_id`, read back from its Parquet files
    /// while the shared lock is held.
    pub fn snapshot_row_count(
        &self,
        snapshot_id: i64,
        connector: &str,
        table_name: &str,
    ) -> Result<u64> {
        self.with_read(|con| {
            let files = self.files_locked(con, snapshot_id, connector, table_name)?;
            let paths: Vec<PathBuf> = files.into_iter().map(|f| f.path).collect();
            parquet_row_count(&self.data_root.join("data"), &paths)
        })
    }
}
