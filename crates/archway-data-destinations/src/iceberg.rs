//! Iceberg v2 Parquet warehouse publisher (filesystem / "hadoop" catalog layout).
//!
//! Layout per table: `{warehouse}/{namespace}/{table}/`
//! * `data/<snapshot_id>-<table>.parquet` — ZSTD Parquet, `0600`, immutable. Every column
//!   carries its Iceberg `field-id` (DuckDB `FIELD_IDS`), so readers resolve columns by id.
//! * `metadata/<uuid>-m0.avro` — Iceberg v2 manifest (Avro OCF, `manifest_entry` schema).
//! * `metadata/snap-<snapshot_id>-1-<uuid>.avro` — Iceberg v2 manifest list (Avro OCF,
//!   `manifest_file` schema).
//! * `metadata/v<N>.metadata.json` — Iceberg v2 table metadata (`0600`). The snapshot
//!   summary records the SHA-256 of the manifest list, manifest and data file.
//! * `metadata/version-hint.text` — current metadata version.
//!
//! Namespace commit (one per publish, under the namespace [`OperationLock`]):
//! `{warehouse}/{namespace}/_archway_namespace_commits/v<seq>.json` records the
//! `publish_id`, every table's committed metadata version and the SHA-256 of each link of
//! its metadata chain; `current.json` (atomically replaced) points at it and is **the**
//! commit point. Per-table version hints are flipped only afterwards; an interrupted flip
//! is detected ([`verify_namespace_pointers`], [`verify_iceberg_table_parity`]) and rolled
//! forward by the next publish or [`IcebergParquetDestination::recover_namespace`].
//! Readers and publish resolve each table's metadata from the committed record under the
//! namespace lock and verify its SHA-256, so a lagging hint never exposes a mixed
//! pre-commit / post-commit namespace.
//!
//! Schema evolution keeps field ids by column name only for identical types or legal
//! Iceberg v2 promotions (`int -> long`, `float -> double`, `decimal(p,s) -> decimal(p2,s)`
//! with `p2 >= p`); any other type change is refused before anything is written.
//!
//! A remote `catalog_uri` (REST / Glue / Hive, ...) is never bypassed: such a destination
//! is `PreflightOnly` and `publish` fails closed before writing a byte.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

use archway_data_core::{OperationLock, read_regular_file_bounded, refuse_symlink_components};
use archway_data_manifest::DestinationSpec;
use duckdb::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::avro::{self, Value as Avro, req_long, req_str};
use crate::error::{DestinationError, Result, db_err, io_err};
use crate::export::{
    ExportPlan, SourceColumn, SourceTable, export_parquet, inspect_source, open_sandbox,
    sandbox_with_source,
};
use crate::util::{
    LOCK_TIMEOUT, StorageLocation, atomic_replace_0600, atomic_replace_0600_then,
    create_dir_0700_all, derive_uuid, file_uri, now_ms, open_nofollow, parse_storage_location,
    path_from_file_uri, path_literal, quote_ident, rename_no_replace, require_identifier,
    require_within, sha256_hex, sha256_reader, write_new_0600,
};
use crate::{
    DestinationBackend, DestinationCapability, DestinationPublishReceipt,
    DestinationPublishRequest, PostPublishVerification, PublishProgress, WriteMode,
    settle_verification,
};

const VERSION_HINT: &str = "version-hint.text";
const MAX_METADATA_BYTES: usize = 16 * 1024 * 1024;
const MAX_HINT_BYTES: usize = 64;
const COMMITS_DIR: &str = "_archway_namespace_commits";
const CURRENT_POINTER: &str = "current.json";
const RECEIPTS_DIR: &str = "_archway_publish";
const COMMIT_SCHEMA: &str = "archway.iceberg-namespace-commit/1";
const POINTER_SCHEMA: &str = "archway.iceberg-namespace-pointer/1";

/// Where the Iceberg catalog lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatalogMode {
    /// No catalog URI / `file://`: the filesystem layout *is* the catalog.
    Local,
    /// A remote catalog: publishing needs a catalog transport.
    Remote,
}

fn parse_catalog_uri(raw: &str) -> Result<CatalogMode> {
    let v = raw.trim();
    if v.is_empty() {
        return Ok(CatalogMode::Local);
    }
    let invalid = || {
        DestinationError::InvalidConfig(
            "destination.catalog_uri must be empty, a file:// path or a remote catalog URI".into(),
        )
    };
    if v.chars().any(char::is_control) {
        return Err(invalid());
    }
    let (scheme, rest) = v.split_once("://").ok_or_else(invalid)?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme == "file" {
        let path = PathBuf::from(archway_data_core::pyfmt::py_unquote(rest));
        if !path.is_absolute()
            || path.components().any(|c| {
                matches!(
                    c,
                    std::path::Component::ParentDir | std::path::Component::CurDir
                )
            })
        {
            return Err(invalid());
        }
        return Ok(CatalogMode::Local);
    }
    let scheme_ok = scheme
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic())
        && scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'));
    if !scheme_ok || rest.is_empty() {
        return Err(invalid());
    }
    Ok(CatalogMode::Remote)
}

/// Fault-injection points for crash-consistency tests.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IcebergFaultPoint {
    /// After every table's files are durable, before the namespace commit record.
    BeforeNamespaceCommit,
    /// After `current.json` flips, before any table version hint.
    AfterNamespaceCommit,
    /// After the first table's version hint is renamed into place, before its directory
    /// `fsync`.
    BeforeFirstTableHintSync,
    /// After the first table's version hint flips.
    AfterFirstTableHint,
}

fn injected(point: IcebergFaultPoint) -> DestinationError {
    DestinationError::Io(format!("injected fault at {point:?}"))
}

/// Iceberg Parquet warehouse destination.
#[derive(Debug, Clone)]
pub struct IcebergParquetDestination {
    warehouse: StorageLocation,
    catalog: CatalogMode,
    credential_env: String,
    credential_present: bool,
    fault: Option<IcebergFaultPoint>,
    last_verification: Option<PostPublishVerification>,
}

impl IcebergParquetDestination {
    /// Build from a manifest `iceberg` destination and the scoped environment. The catalog
    /// URI is classified (local vs remote) and never stored or written anywhere.
    pub fn from_spec(spec: &DestinationSpec, env: &BTreeMap<String, String>) -> Result<Self> {
        let DestinationSpec::Iceberg {
            catalog_uri,
            warehouse,
            credential_env,
        } = spec
        else {
            return Err(DestinationError::InvalidConfig(format!(
                "expected an iceberg destination, got {}",
                spec.kind()
            )));
        };
        Ok(IcebergParquetDestination {
            warehouse: parse_storage_location("destination.warehouse", warehouse)?,
            catalog: parse_catalog_uri(catalog_uri)?,
            credential_env: credential_env.clone(),
            credential_present: env
                .get(credential_env)
                .is_some_and(|v| !v.trim().is_empty()),
            fault: None,
            last_verification: None,
        })
    }

    /// A local warehouse rooted at `warehouse` (absolute path) with the filesystem catalog.
    pub fn local(warehouse: impl AsRef<Path>) -> Result<Self> {
        let raw = warehouse
            .as_ref()
            .to_str()
            .ok_or_else(|| DestinationError::InvalidConfig("warehouse must be UTF-8".into()))?;
        Ok(IcebergParquetDestination {
            warehouse: parse_storage_location("destination.warehouse", raw)?,
            catalog: CatalogMode::Local,
            credential_env: String::new(),
            credential_present: false,
            fault: None,
            last_verification: None,
        })
    }

    #[doc(hidden)]
    #[must_use]
    pub fn with_fault_point(mut self, point: IcebergFaultPoint) -> Self {
        self.fault = Some(point);
        self
    }

    /// Local warehouse root, if the warehouse is local.
    pub fn warehouse_root(&self) -> Option<&Path> {
        match &self.warehouse {
            StorageLocation::Local(p) => Some(p),
            StorageLocation::ObjectStore(_) => None,
        }
    }

    /// `{warehouse}/{namespace}/{table}` for a local warehouse.
    pub fn table_root(&self, namespace: &str, table: &str) -> Result<PathBuf> {
        require_identifier("namespace", namespace)?;
        require_identifier("table name", table)?;
        Ok(self.local_root()?.join(namespace).join(table))
    }

    fn local_root(&self) -> Result<&Path> {
        match &self.warehouse {
            StorageLocation::Local(p) => Ok(p),
            StorageLocation::ObjectStore(_) => Err(DestinationError::TransportUnavailable(
                "iceberg (object-store warehouse; configure an object-store transport)".into(),
            )),
        }
    }

    fn fault(&self, point: IcebergFaultPoint) -> Result<()> {
        if self.fault == Some(point) {
            Err(injected(point))
        } else {
            Ok(())
        }
    }

    /// Roll every table version hint of `namespace` forward to the current namespace
    /// commit (after an interrupted publish). Returns the tables repaired.
    pub fn recover_namespace(&self, namespace: &str) -> Result<Vec<String>> {
        require_identifier("namespace", namespace)?;
        let root = self.local_root()?;
        let ns_root = root.join(namespace);
        refuse_symlink_components(&ns_root)?;
        let _lock =
            OperationLock::acquire_exclusive(&namespace_lock_target(&ns_root)?, LOCK_TIMEOUT)?;
        recover_locked(&ns_root)
    }

    fn publish_local(
        &self,
        root: &Path,
        req: &DestinationPublishRequest,
        progress: &mut PublishProgress,
    ) -> Result<DestinationPublishReceipt> {
        let started = Instant::now();
        req.validate()?;
        if req.write_mode != WriteMode::Replace {
            return Err(DestinationError::Unsupported(
                "iceberg publishes full-table snapshots (write_mode=replace)".into(),
            ));
        }
        let pinned = req.pin_source()?;
        let tables = inspect_source(pinned.path(), &req.source_schema, req.tables.as_deref())?;
        if let Some(t) = tables.iter().find(|t| t.name.starts_with("_archway")) {
            return Err(DestinationError::InvalidConfig(format!(
                "table name {} uses the reserved _archway prefix",
                t.name
            )));
        }
        // Map every type before touching the warehouse so unsupported tables fail closed.
        let typed: Vec<(SourceTable, Vec<IcebergColumn>)> = tables
            .into_iter()
            .map(|t| {
                let cols = t
                    .columns
                    .iter()
                    .map(IcebergColumn::from_source)
                    .collect::<Result<Vec<_>>>()?;
                Ok((t, cols))
            })
            .collect::<Result<_>>()?;
        progress.plan(typed.iter().map(|(t, _)| t.name.as_str()));

        create_dir_0700_all(root)?;
        let ns_root = root.join(&req.connector_name);
        create_dir_0700_all(&ns_root)?;
        let _lock =
            OperationLock::acquire_exclusive(&namespace_lock_target(&ns_root)?, LOCK_TIMEOUT)?;
        let mut warnings: Vec<String> = recover_locked(&ns_root)?
            .into_iter()
            .map(|t| format!("rolled forward interrupted commit for table {t}"))
            .collect();

        // Current state + schema resolution for every table before any table file exists.
        let committed = read_namespace_commit_unlocked(&ns_root)?;
        let mut priors = Vec::with_capacity(typed.len());
        let mut schemas = Vec::with_capacity(typed.len());
        for (table, cols) in &typed {
            let prior = load_current(&ns_root, committed.as_ref(), &table.name)?;
            schemas.push(resolve_schema(prior.as_ref(), cols).map_err(|e| match e {
                DestinationError::Unsupported(m) => {
                    DestinationError::Unsupported(format!("table {}: {m}", table.name))
                }
                other => other,
            })?);
            priors.push(prior);
        }
        for (table, _) in &typed {
            let table_root = ns_root.join(&table.name);
            create_dir_0700_all(&table_root.join("data"))?;
            create_dir_0700_all(&table_root.join("metadata"))?;
        }
        let floor = priors
            .iter()
            .flatten()
            .map(|p| p.current_snapshot_id)
            .max()
            .unwrap_or(0);
        let snapshot_id = chrono::Utc::now().timestamp_micros().max(floor + 1);

        let staging = tempfile::Builder::new()
            .prefix(".archway-staging-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(&ns_root)
            .map_err(|e| io_err("cannot create staging directory", &e))?;
        let plan: Vec<ExportPlan<'_>> = typed
            .iter()
            .zip(&schemas)
            .map(|((t, cols), schema)| ExportPlan {
                table: t,
                projection: cols
                    .iter()
                    .map(IcebergColumn::projection)
                    .collect::<Vec<_>>()
                    .join(", "),
                field_ids: Some(
                    schema
                        .fields
                        .iter()
                        .map(|f| (f.name.clone(), f.id))
                        .collect(),
                ),
            })
            .collect();
        let exported = export_parquet(pinned.path(), &req.source_schema, &plan, staging.path())?;

        let mut receipt = DestinationPublishReceipt::new("iceberg", req, snapshot_id.to_string());
        let mut entries = BTreeMap::new();
        let mut hints = Vec::with_capacity(typed.len());
        let now = now_ms();
        for ((((table, _), prior), schema), file) in
            typed.iter().zip(&priors).zip(&schemas).zip(&exported)
        {
            let table_root = ns_root.join(&table.name);
            let data_rel = format!("data/{snapshot_id}-{}.parquet", table.name);
            let data_path = table_root.join(&data_rel);
            rename_no_replace(&file.path, &data_path)?;
            let meta_dir = table_root.join("metadata");
            let seq = prior.as_ref().map_or(0, |p| p.last_sequence_number) + 1;
            let ctx = SnapshotFiles {
                table_root: &table_root,
                snapshot_id,
                parent_snapshot_id: prior.as_ref().map(|p| p.current_snapshot_id),
                sequence_number: seq,
                schema,
                data_path: &data_path,
                rows: file.rows,
                bytes: file.bytes,
            };
            let manifest = write_manifest(&ctx)?;
            let list = write_manifest_list(&ctx, &manifest)?;
            let metadata = build_metadata(&MetadataInput {
                table_root: &table_root,
                prior: prior.as_ref(),
                schema,
                source_schema: &req.source_schema,
                source_table: &table.name,
                connector: &req.connector_name,
                publish_id: &req.publish_id,
                snapshot_id,
                sequence_number: seq,
                now_ms: now,
                list: &list,
                manifest: &manifest,
                rows: file.rows,
                bytes: file.bytes,
                data_sha256: &file.sha256,
                data_rel: &data_rel,
            })?;
            let version = next_metadata_version(&meta_dir)?;
            let metadata_rel = format!("metadata/v{version}.metadata.json");
            let body = serde_json::to_vec_pretty(&metadata)
                .map_err(|_| DestinationError::Catalog("cannot encode metadata".into()))?;
            let metadata_bytes = write_new_0600(&table_root.join(&metadata_rel), &body)?;
            let metadata_sha = sha256_hex(&body);

            let rel = |p: &str| format!("{}/{}/{p}", req.connector_name, table.name);
            receipt
                .checksums
                .insert(rel(&data_rel), file.sha256.clone());
            receipt
                .checksums
                .insert(rel(&manifest.rel), manifest.sha256.clone());
            receipt
                .checksums
                .insert(rel(&list.rel), list.sha256.clone());
            receipt
                .checksums
                .insert(rel(&metadata_rel), metadata_sha.clone());
            receipt.tables_published.push(table.name.clone());
            receipt.rows_exported += file.rows;
            receipt.bytes_written += file.bytes + manifest.bytes + list.bytes + metadata_bytes;
            entries.insert(
                table.name.clone(),
                NamespaceTableEntry {
                    metadata_version: version,
                    metadata_file: format!("{}/{metadata_rel}", table.name),
                    metadata_sha256: metadata_sha,
                    snapshot_id,
                    published: true,
                    manifest_list_sha256: list.sha256.clone(),
                    manifest_sha256: manifest.sha256.clone(),
                    data_file_sha256: file.sha256.clone(),
                    record_count: file.rows,
                },
            );
            hints.push((table.name.clone(), meta_dir, version));
        }
        drop(staging);

        // Receipt directory exists before any pointer flips.
        let publish_dir = ns_root.join(RECEIPTS_DIR);
        create_dir_0700_all(&publish_dir)?;
        let receipt_rel = format!("{RECEIPTS_DIR}/{snapshot_id}.json");
        self.fault(IcebergFaultPoint::BeforeNamespaceCommit)?;

        // Commit point: the namespace commit record + atomic `current.json` flip.
        let previous = committed;
        let mut tables_map = previous
            .as_ref()
            .map(|c| c.tables.clone())
            .unwrap_or_default();
        for entry in tables_map.values_mut() {
            entry.published = false;
        }
        tables_map.extend(entries);
        let commits_dir = ns_root.join(COMMITS_DIR);
        create_dir_0700_all(&commits_dir)?;
        let sequence = next_commit_sequence(&commits_dir)?
            .max(previous.as_ref().map_or(0, |c| c.sequence) + 1);
        let commit = IcebergNamespaceCommit {
            schema: COMMIT_SCHEMA.into(),
            sequence,
            previous_sequence: previous.as_ref().map(|c| c.sequence),
            publish_id: req.publish_id.clone(),
            snapshot_id,
            connector: req.connector_name.clone(),
            committed_at_ms: now,
            receipt_path: receipt_rel.clone(),
            rows_exported: receipt.rows_exported,
            data_and_metadata_bytes: receipt.bytes_written,
            tables: tables_map,
        };
        let commit_rel = format!("{COMMITS_DIR}/v{sequence}.json");
        let commit_body = serde_json::to_vec_pretty(&commit)
            .map_err(|_| DestinationError::Catalog("cannot encode commit".into()))?;
        let commit_bytes = write_new_0600(&ns_root.join(&commit_rel), &commit_body)?;
        let commit_sha = sha256_hex(&commit_body);
        let pointer = NamespacePointer {
            schema: POINTER_SCHEMA.into(),
            sequence,
            commit_file: commit_rel.clone(),
            commit_sha256: commit_sha.clone(),
        };
        let pointer_body = serde_json::to_vec_pretty(&pointer)
            .map_err(|_| DestinationError::Catalog("cannot encode pointer".into()))?;
        atomic_replace_0600_then(&commits_dir.join(CURRENT_POINTER), &pointer_body, || {
            progress.commit_point_passed();
            Ok(())
        })?;
        receipt
            .checksums
            .insert(format!("{}/{commit_rel}", req.connector_name), commit_sha);
        receipt.bytes_written += commit_bytes + pointer_body.len() as u64;
        self.fault(IcebergFaultPoint::AfterNamespaceCommit)?;

        // Per-table pointers follow the namespace commit.
        for (i, (table, meta_dir, version)) in hints.iter().enumerate() {
            let hint = version.to_string();
            atomic_replace_0600_then(&meta_dir.join(VERSION_HINT), hint.as_bytes(), || {
                progress.visible(table);
                if i == 0 {
                    self.fault(IcebergFaultPoint::BeforeFirstTableHintSync)?;
                }
                Ok(())
            })?;
            receipt
                .table_outcomes
                .insert(table.clone(), "committed".into());
            if i == 0 {
                self.fault(IcebergFaultPoint::AfterFirstTableHint)?;
            }
        }
        receipt.warnings.append(&mut warnings);
        let publish_path = ns_root.join(&receipt_rel);
        receipt.manifest_path = Some(publish_path.to_string_lossy().into_owned());
        receipt.wall_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        receipt.ensure_verification();
        let body = serde_json::to_vec_pretty(&receipt)
            .map_err(|_| DestinationError::Io("cannot encode receipt".into()))?;
        atomic_replace_0600(&publish_path, &body)?;
        Ok(receipt)
    }
}

impl DestinationBackend for IcebergParquetDestination {
    fn kind(&self) -> &'static str {
        "iceberg"
    }

    fn capability(&self) -> DestinationCapability {
        match (&self.warehouse, self.catalog) {
            (StorageLocation::Local(_), CatalogMode::Local) => DestinationCapability::ActiveLocal,
            _ => DestinationCapability::PreflightOnly,
        }
    }

    fn preflight(&self) -> Result<()> {
        if self.catalog == CatalogMode::Remote && !self.credential_present {
            return Err(DestinationError::MissingEnv(self.credential_env.clone()));
        }
        if let StorageLocation::Local(root) = &self.warehouse {
            refuse_symlink_components(root)?;
        }
        Ok(())
    }

    fn publish(
        &mut self,
        request: &DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt> {
        self.preflight()?;
        if self.catalog == CatalogMode::Remote {
            return Err(DestinationError::TransportUnavailable(
                "iceberg (remote catalog_uri configured; refusing to bypass it with a local filesystem commit)".into(),
            ));
        }
        let root = self.local_root()?.to_path_buf();
        let mut progress = PublishProgress::default();
        let mut result = self.publish_local(&root, request, &mut progress);
        self.last_verification = Some(settle_verification("iceberg", &progress, &mut result));
        result
    }

    fn post_publish_verification(&self) -> Option<PostPublishVerification> {
        self.last_verification.clone()
    }
}

/// Lock target sidecar for a namespace: `{warehouse}/{namespace}.iceberg-commit`.
fn namespace_lock_target(ns_root: &Path) -> Result<PathBuf> {
    let name = ns_root
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| DestinationError::Catalog("bad namespace root".into()))?;
    let parent = ns_root
        .parent()
        .ok_or_else(|| DestinationError::Catalog("bad namespace root".into()))?;
    Ok(parent.join(format!("{name}.iceberg-commit")))
}

// ---------------------------------------------------------------- schema

/// One Iceberg schema field derived from a DuckDB column.
#[derive(Debug, Clone, PartialEq, Eq)]
struct IcebergColumn {
    name: String,
    iceberg_type: String,
    /// DuckDB cast target when the Parquet physical type must change (unsigned, ns timestamps).
    cast: Option<&'static str>,
    required: bool,
}

impl IcebergColumn {
    fn from_source(col: &SourceColumn) -> Result<Self> {
        let t = col.duckdb_type.to_ascii_uppercase();
        let (iceberg_type, cast): (String, Option<&'static str>) = match t.as_str() {
            "BOOLEAN" => ("boolean".into(), None),
            "TINYINT" | "SMALLINT" | "UTINYINT" | "USMALLINT" => ("int".into(), Some("INTEGER")),
            "INTEGER" => ("int".into(), None),
            "UINTEGER" => ("long".into(), Some("BIGINT")),
            "BIGINT" => ("long".into(), None),
            "FLOAT" | "REAL" => ("float".into(), None),
            "DOUBLE" => ("double".into(), None),
            "VARCHAR" | "JSON" => (
                "string".into(),
                if t == "JSON" { Some("VARCHAR") } else { None },
            ),
            "DATE" => ("date".into(), None),
            "TIME" => ("time".into(), None),
            "TIMESTAMP" => ("timestamp".into(), None),
            "TIMESTAMP_S" | "TIMESTAMP_MS" | "TIMESTAMP_NS" => {
                ("timestamp".into(), Some("TIMESTAMP"))
            }
            "TIMESTAMP WITH TIME ZONE" => ("timestamptz".into(), None),
            "BLOB" => ("binary".into(), None),
            "UUID" => ("uuid".into(), None),
            other if other.starts_with("DECIMAL(") => {
                match parse_decimal(&other.to_ascii_lowercase()) {
                    Some((p, s)) if p <= 38 && s <= p => (format!("decimal({p}, {s})"), None),
                    _ => return Err(unsupported(col)),
                }
            }
            _ => return Err(unsupported(col)),
        };
        Ok(IcebergColumn {
            name: col.name.clone(),
            iceberg_type,
            cast,
            required: !col.nullable,
        })
    }

    fn projection(&self) -> String {
        let q = quote_ident(&self.name);
        match self.cast {
            Some(target) => format!("CAST({q} AS {target}) AS {q}"),
            None => q,
        }
    }
}

fn unsupported(col: &SourceColumn) -> DestinationError {
    DestinationError::Unsupported(format!(
        "column {} has DuckDB type {} with no Iceberg v2 mapping",
        col.name, col.duckdb_type
    ))
}

/// `decimal(p, s)` / `decimal(p,s)` → `(p, s)`.
fn parse_decimal(t: &str) -> Option<(u8, u8)> {
    let inner = t.strip_prefix("decimal(")?.strip_suffix(')')?;
    let (p, s) = inner.split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

/// Whether `from -> to` keeps the field id under Iceberg v2 schema evolution.
fn legal_promotion(from: &str, to: &str) -> bool {
    if from == to {
        return true;
    }
    match (from, to) {
        ("int", "long") | ("float", "double") => true,
        _ => match (parse_decimal(from), parse_decimal(to)) {
            (Some((p1, s1)), Some((p2, s2))) => s1 == s2 && p2 >= p1,
            _ => false,
        },
    }
}

/// A field of an Iceberg schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IcebergField {
    /// Field id (stable across schema evolution).
    pub id: i64,
    /// Column name.
    pub name: String,
    /// Iceberg primitive type (`long`, `decimal(12, 2)`, ...).
    pub field_type: String,
    /// Whether the field is required.
    pub required: bool,
}

impl IcebergField {
    fn to_json(&self) -> Value {
        json!({"id": self.id, "name": self.name, "required": self.required, "type": self.field_type})
    }

    fn from_json(v: &Value) -> Result<Self> {
        let lacks = |k: &str| DestinationError::Catalog(format!("schema field lacks {k}"));
        Ok(IcebergField {
            id: v["id"].as_i64().ok_or_else(|| lacks("id"))?,
            name: v["name"].as_str().ok_or_else(|| lacks("name"))?.to_string(),
            field_type: v["type"]
                .as_str()
                .ok_or_else(|| lacks("type (primitive)"))?
                .to_string(),
            required: v["required"].as_bool().ok_or_else(|| lacks("required"))?,
        })
    }
}

#[derive(Debug, Clone)]
struct ResolvedSchema {
    schema_id: i64,
    json: Value,
    fields: Vec<IcebergField>,
    last_column_id: i64,
    changed: bool,
}

fn schema_fields(schema: &Value) -> Result<Vec<IcebergField>> {
    schema["fields"]
        .as_array()
        .ok_or_else(|| DestinationError::Catalog("schema lacks fields".into()))?
        .iter()
        .map(IcebergField::from_json)
        .collect()
}

fn find_schema(metadata: &Value, schema_id: i64) -> Result<&Value> {
    req_array(metadata, "schemas")?
        .iter()
        .find(|s| s["schema-id"].as_i64() == Some(schema_id))
        .ok_or_else(|| DestinationError::Catalog(format!("metadata lacks schema {schema_id}")))
}

/// Assign field ids (reusing ids by name only for identical types or legal promotions;
/// refusing anything else) and decide whether the schema changed.
fn resolve_schema(prior: Option<&Prior>, columns: &[IcebergColumn]) -> Result<ResolvedSchema> {
    let (prior_schema, mut last_id) = match prior {
        Some(p) => {
            let id = req_i64(&p.metadata, "current-schema-id")?;
            (
                Some(find_schema(&p.metadata, id)?.clone()),
                req_i64(&p.metadata, "last-column-id")?,
            )
        }
        None => (None, 0),
    };
    let prior_fields: BTreeMap<String, IcebergField> = match &prior_schema {
        Some(s) => schema_fields(s)?
            .into_iter()
            .map(|f| (f.name.clone(), f))
            .collect(),
        None => BTreeMap::new(),
    };
    let mut fields = Vec::with_capacity(columns.len());
    for c in columns {
        let field = match prior_fields.get(&c.name) {
            Some(p) => {
                if !legal_promotion(&p.field_type, &c.iceberg_type) {
                    return Err(DestinationError::Unsupported(format!(
                        "column {} changes type {} -> {}, which is not a legal Iceberg v2 promotion",
                        c.name, p.field_type, c.iceberg_type
                    )));
                }
                // optional -> required is not a legal evolution; keep such fields optional.
                IcebergField {
                    id: p.id,
                    name: c.name.clone(),
                    field_type: c.iceberg_type.clone(),
                    required: p.required && c.required,
                }
            }
            None => {
                last_id += 1;
                IcebergField {
                    id: last_id,
                    name: c.name.clone(),
                    field_type: c.iceberg_type.clone(),
                    required: c.required,
                }
            }
        };
        fields.push(field);
    }
    let field_json: Vec<Value> = fields.iter().map(IcebergField::to_json).collect();
    if let Some(s) = &prior_schema
        && s["fields"] == Value::Array(field_json.clone())
    {
        return Ok(ResolvedSchema {
            schema_id: req_i64(s, "schema-id")?,
            json: s.clone(),
            fields,
            last_column_id: last_id,
            changed: false,
        });
    }
    let schema_id = match prior {
        Some(p) => {
            req_array(&p.metadata, "schemas")?
                .iter()
                .filter_map(|s| s["schema-id"].as_i64())
                .max()
                .unwrap_or(-1)
                + 1
        }
        None => 0,
    };
    Ok(ResolvedSchema {
        schema_id,
        json: json!({"type": "struct", "schema-id": schema_id, "fields": field_json}),
        fields,
        last_column_id: last_id,
        changed: true,
    })
}

// ---------------------------------------------------------------- metadata IO

fn req_i64(v: &Value, k: &str) -> Result<i64> {
    v[k].as_i64()
        .ok_or_else(|| DestinationError::Catalog(format!("metadata lacks {k}")))
}

fn req_text<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str()
        .ok_or_else(|| DestinationError::Catalog(format!("metadata lacks {k}")))
}

fn req_array<'a>(v: &'a Value, k: &str) -> Result<&'a Vec<Value>> {
    v[k].as_array()
        .ok_or_else(|| DestinationError::Catalog(format!("metadata lacks {k}")))
}

fn req_object<'a>(v: &'a Value, k: &str) -> Result<&'a serde_json::Map<String, Value>> {
    v[k].as_object()
        .ok_or_else(|| DestinationError::Catalog(format!("metadata lacks {k}")))
}

/// Every required top-level Iceberg v2 metadata field must be present with the right shape.
fn validate_metadata(m: &Value) -> Result<()> {
    if req_i64(m, "format-version")? != 2 {
        return Err(DestinationError::Catalog(
            "only Iceberg format-version 2 is supported".into(),
        ));
    }
    for k in ["table-uuid", "location"] {
        req_text(m, k)?;
    }
    for k in [
        "last-sequence-number",
        "last-updated-ms",
        "last-column-id",
        "current-schema-id",
        "default-spec-id",
        "last-partition-id",
        "default-sort-order-id",
        "current-snapshot-id",
    ] {
        req_i64(m, k)?;
    }
    for k in [
        "schemas",
        "partition-specs",
        "sort-orders",
        "snapshots",
        "snapshot-log",
        "metadata-log",
    ] {
        req_array(m, k)?;
    }
    for k in ["properties", "refs"] {
        req_object(m, k)?;
    }
    Ok(())
}

/// Current committed state of one table.
#[derive(Debug, Clone)]
struct Prior {
    metadata: Value,
    metadata_path: PathBuf,
    current_snapshot_id: i64,
    last_sequence_number: i64,
}

fn read_bytes_sha(path: &Path, max: usize) -> Result<(Vec<u8>, String)> {
    let bytes = read_regular_file_bounded(path, max)?;
    let sha = sha256_hex(&bytes);
    Ok((bytes, sha))
}

fn read_hint(meta_dir: &Path) -> Result<Option<u64>> {
    let hint = meta_dir.join(VERSION_HINT);
    match fs::symlink_metadata(&hint) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io_err("cannot inspect version hint", &e)),
        Ok(_) => {}
    }
    let raw = read_regular_file_bounded(&hint, MAX_HINT_BYTES)?;
    let text = std::str::from_utf8(&raw)
        .map_err(|_| DestinationError::Catalog("version hint is not UTF-8".into()))?;
    text.trim()
        .parse::<u64>()
        .map(Some)
        .map_err(|_| DestinationError::Catalog("version hint is not an integer".into()))
}

/// One table's metadata as pinned by the authoritative namespace commit, digest-verified.
struct CommittedMetadata {
    version: u64,
    path: PathBuf,
    metadata: Value,
    sha256: String,
    /// `version-hint.text`, which may lag the commit after an interrupted publish.
    hint: Option<u64>,
    entry: NamespaceTableEntry,
}

/// Resolve `table`'s current metadata from the namespace commit (caller holds the namespace
/// lock). The committed `v<N>.metadata.json` must match the commit's SHA-256 whatever the
/// version hint says; a lagging hint is ignored (the commit is authoritative), while a hint
/// ahead of the commit or a hint for a table no commit lists is an inconsistency error.
/// `None` only when the table has neither a commit entry nor a hint (never published).
fn resolve_committed(
    ns_root: &Path,
    commit: Option<&IcebergNamespaceCommit>,
    table: &str,
) -> Result<Option<CommittedMetadata>> {
    require_identifier("table name", table)?;
    let table_root = ns_root.join(table);
    refuse_symlink_components(&table_root)?;
    let hint = read_hint(&table_root.join("metadata"))?;
    let Some(entry) = commit.and_then(|c| c.tables.get(table)) else {
        return match hint {
            None => Ok(None),
            Some(v) => Err(DestinationError::Catalog(format!(
                "table {table} has version hint v{v} but no namespace commit lists it"
            ))),
        };
    };
    let version = entry.metadata_version;
    if entry.metadata_file != format!("{table}/metadata/v{version}.metadata.json") {
        return Err(DestinationError::Catalog(format!(
            "namespace commit records an unexpected metadata file for table {table}"
        )));
    }
    if hint.is_some_and(|h| h > version) {
        return Err(DestinationError::Catalog(format!(
            "table {table} pointer is ahead of the namespace commit"
        )));
    }
    let path = ns_root.join(&entry.metadata_file);
    let (bytes, sha256) = read_bytes_sha(&path, MAX_METADATA_BYTES)?;
    if sha256 != entry.metadata_sha256 {
        return Err(DestinationError::Parity(format!(
            "committed metadata for table {table} fails its checksum"
        )));
    }
    let metadata: Value = serde_json::from_slice(&bytes)
        .map_err(|_| DestinationError::Catalog("invalid metadata JSON".into()))?;
    validate_metadata(&metadata)?;
    Ok(Some(CommittedMetadata {
        version,
        path,
        metadata,
        sha256,
        hint,
        entry: entry.clone(),
    }))
}

fn load_current(
    ns_root: &Path,
    commit: Option<&IcebergNamespaceCommit>,
    table: &str,
) -> Result<Option<Prior>> {
    let Some(c) = resolve_committed(ns_root, commit, table)? else {
        return Ok(None);
    };
    Ok(Some(Prior {
        current_snapshot_id: req_i64(&c.metadata, "current-snapshot-id")?,
        last_sequence_number: req_i64(&c.metadata, "last-sequence-number")?,
        metadata: c.metadata,
        metadata_path: c.path,
    }))
}

fn max_numbered(dir: &Path, prefix: &str, suffix: &str) -> Result<u64> {
    let mut max = 0u64;
    for entry in
        fs::read_dir(dir).map_err(|e| io_err(format!("cannot list {}", dir.display()), &e))?
    {
        let name = entry
            .map_err(|e| io_err(format!("cannot list {}", dir.display()), &e))?
            .file_name();
        if let Some(n) = name
            .to_str()
            .and_then(|s| s.strip_prefix(prefix))
            .and_then(|s| s.strip_suffix(suffix))
            .and_then(|s| s.parse::<u64>().ok())
        {
            max = max.max(n);
        }
    }
    Ok(max)
}

/// Next free `v<N>.metadata.json` (skips versions orphaned by an interrupted publish).
fn next_metadata_version(meta_dir: &Path) -> Result<u64> {
    Ok(max_numbered(meta_dir, "v", ".metadata.json")? + 1)
}

fn next_commit_sequence(commits_dir: &Path) -> Result<u64> {
    Ok(max_numbered(commits_dir, "v", ".json")? + 1)
}

// ---------------------------------------------------------------- Avro manifests

fn manifest_entry_schema() -> Value {
    json!({
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
            {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
            {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
            {"name": "data_file", "field-id": 2, "type": {
                "type": "record",
                "name": "r2",
                "fields": [
                    {"name": "content", "type": "int", "doc": "Contents of the file: 0=data, 1=position deletes, 2=equality deletes", "field-id": 134},
                    {"name": "file_path", "type": "string", "doc": "Location URI with FS scheme", "field-id": 100},
                    {"name": "file_format", "type": "string", "doc": "File format name: avro, orc, or parquet", "field-id": 101},
                    {"name": "partition", "type": {"type": "record", "name": "r102", "fields": []}, "doc": "Partition data tuple, schema based on the partition spec", "field-id": 102},
                    {"name": "record_count", "type": "long", "doc": "Number of records in the file", "field-id": 103},
                    {"name": "file_size_in_bytes", "type": "long", "doc": "Total file size in bytes", "field-id": 104},
                    {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 131},
                    {"name": "split_offsets", "type": ["null", {"type": "array", "items": "long", "element-id": 133}], "default": null, "field-id": 132},
                    {"name": "sort_order_id", "type": ["null", "int"], "default": null, "field-id": 140}
                ]
            }}
        ]
    })
}

fn manifest_file_schema() -> Value {
    json!({
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string", "doc": "Location URI with FS scheme", "field-id": 500},
            {"name": "manifest_length", "type": "long", "doc": "Total file size in bytes", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "doc": "Spec ID used to write", "field-id": 502},
            {"name": "content", "type": "int", "doc": "Contents of the manifest: 0=data, 1=deletes", "field-id": 517},
            {"name": "sequence_number", "type": "long", "doc": "Sequence number when the manifest was added", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "doc": "Lowest sequence number in the manifest", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "doc": "Snapshot ID that added the manifest", "field-id": 503},
            {"name": "added_files_count", "type": "int", "doc": "Added entry count", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "doc": "Existing entry count", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "doc": "Deleted entry count", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "doc": "Added rows count", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "doc": "Existing rows count", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "doc": "Deleted rows count", "field-id": 514},
            {"name": "partitions", "type": ["null", {"type": "array", "element-id": 508, "items": {
                "type": "record",
                "name": "r508",
                "fields": [
                    {"name": "contains_null", "type": "boolean", "field-id": 509},
                    {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
                    {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
                    {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
                ]
            }}], "default": null, "doc": "Summary for each partition", "field-id": 507},
            {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 519}
        ]
    })
}

fn sync_marker(seed: &str) -> [u8; 16] {
    use sha2::{Digest, Sha256};
    let d = Sha256::digest(seed.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&d[..16]);
    out
}

fn some_long(v: i64) -> Avro {
    Avro::Union(1, Box::new(Avro::Long(v)))
}

fn none() -> Avro {
    Avro::Union(0, Box::new(Avro::Null))
}

fn to_i64(v: u64, what: &str) -> Result<i64> {
    i64::try_from(v)
        .map_err(|_| DestinationError::Catalog(format!("{what} exceeds the Avro long range")))
}

struct SnapshotFiles<'a> {
    table_root: &'a Path,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
    schema: &'a ResolvedSchema,
    data_path: &'a Path,
    rows: u64,
    bytes: u64,
}

/// A written Avro metadata file.
struct WrittenFile {
    path: PathBuf,
    rel: String,
    sha256: String,
    bytes: u64,
}

fn write_avro(table_root: &Path, rel: String, body: &[u8]) -> Result<WrittenFile> {
    let path = table_root.join(&rel);
    let bytes = write_new_0600(&path, body)?;
    Ok(WrittenFile {
        path,
        rel,
        sha256: sha256_hex(body),
        bytes,
    })
}

fn write_manifest(ctx: &SnapshotFiles<'_>) -> Result<WrittenFile> {
    let uuid = derive_uuid(&format!("manifest:{}", ctx.snapshot_id));
    let entry = Avro::Record(vec![
        ("status".into(), Avro::Int(1)),
        ("snapshot_id".into(), some_long(ctx.snapshot_id)),
        ("sequence_number".into(), some_long(ctx.sequence_number)),
        (
            "file_sequence_number".into(),
            some_long(ctx.sequence_number),
        ),
        (
            "data_file".into(),
            Avro::Record(vec![
                ("content".into(), Avro::Int(0)),
                ("file_path".into(), Avro::String(file_uri(ctx.data_path))),
                ("file_format".into(), Avro::String("PARQUET".into())),
                ("partition".into(), Avro::Record(vec![])),
                (
                    "record_count".into(),
                    Avro::Long(to_i64(ctx.rows, "record_count")?),
                ),
                (
                    "file_size_in_bytes".into(),
                    Avro::Long(to_i64(ctx.bytes, "file_size_in_bytes")?),
                ),
                ("key_metadata".into(), none()),
                ("split_offsets".into(), none()),
                ("sort_order_id".into(), none()),
            ]),
        ),
    ]);
    let iceberg_schema = serde_json::to_string(&ctx.schema.json)
        .map_err(|_| DestinationError::Catalog("cannot encode schema".into()))?;
    let meta = [
        ("schema", iceberg_schema),
        ("schema-id", ctx.schema.schema_id.to_string()),
        ("partition-spec", "[]".to_string()),
        ("partition-spec-id", "0".to_string()),
        ("format-version", "2".to_string()),
        ("content", "data".to_string()),
    ];
    let body = avro::write_ocf(
        &manifest_entry_schema(),
        &meta,
        &[entry],
        sync_marker(&uuid),
    )?;
    write_avro(ctx.table_root, format!("metadata/{uuid}-m0.avro"), &body)
}

fn write_manifest_list(ctx: &SnapshotFiles<'_>, manifest: &WrittenFile) -> Result<WrittenFile> {
    let uuid = derive_uuid(&format!("manifest-list:{}", ctx.snapshot_id));
    let entry = Avro::Record(vec![
        (
            "manifest_path".into(),
            Avro::String(file_uri(&manifest.path)),
        ),
        (
            "manifest_length".into(),
            Avro::Long(to_i64(manifest.bytes, "manifest_length")?),
        ),
        ("partition_spec_id".into(), Avro::Int(0)),
        ("content".into(), Avro::Int(0)),
        ("sequence_number".into(), Avro::Long(ctx.sequence_number)),
        (
            "min_sequence_number".into(),
            Avro::Long(ctx.sequence_number),
        ),
        ("added_snapshot_id".into(), Avro::Long(ctx.snapshot_id)),
        ("added_files_count".into(), Avro::Int(1)),
        ("existing_files_count".into(), Avro::Int(0)),
        ("deleted_files_count".into(), Avro::Int(0)),
        (
            "added_rows_count".into(),
            Avro::Long(to_i64(ctx.rows, "added_rows_count")?),
        ),
        ("existing_rows_count".into(), Avro::Long(0)),
        ("deleted_rows_count".into(), Avro::Long(0)),
        ("partitions".into(), none()),
        ("key_metadata".into(), none()),
    ]);
    let meta = [
        ("snapshot-id", ctx.snapshot_id.to_string()),
        (
            "parent-snapshot-id",
            ctx.parent_snapshot_id
                .map_or_else(|| "null".to_string(), |p| p.to_string()),
        ),
        ("sequence-number", ctx.sequence_number.to_string()),
        ("format-version", "2".to_string()),
    ];
    let body = avro::write_ocf(&manifest_file_schema(), &meta, &[entry], sync_marker(&uuid))?;
    write_avro(
        ctx.table_root,
        format!("metadata/snap-{}-1-{uuid}.avro", ctx.snapshot_id),
        &body,
    )
}

struct MetadataInput<'a> {
    table_root: &'a Path,
    prior: Option<&'a Prior>,
    schema: &'a ResolvedSchema,
    source_schema: &'a str,
    source_table: &'a str,
    connector: &'a str,
    publish_id: &'a str,
    snapshot_id: i64,
    sequence_number: i64,
    now_ms: i64,
    list: &'a WrittenFile,
    manifest: &'a WrittenFile,
    rows: u64,
    bytes: u64,
    data_sha256: &'a str,
    data_rel: &'a str,
}

fn build_metadata(input: &MetadataInput<'_>) -> Result<Value> {
    let prior_meta = input.prior.map(|p| &p.metadata);
    let array = |key: &str| -> Result<Vec<Value>> {
        match prior_meta {
            Some(m) => Ok(req_array(m, key)?.clone()),
            None => Ok(Vec::new()),
        }
    };
    let mut schemas = array("schemas")?;
    if input.schema.changed {
        schemas.push(input.schema.json.clone());
    }
    let prior_summary = match input.prior {
        Some(p) => Some(
            req_array(&p.metadata, "snapshots")?
                .iter()
                .find(|s| s["snapshot-id"].as_i64() == Some(p.current_snapshot_id))
                .ok_or_else(|| {
                    DestinationError::Catalog("current snapshot missing from metadata".into())
                })?
                .get("summary")
                .cloned()
                .ok_or_else(|| DestinationError::Catalog("snapshot lacks summary".into()))?,
        ),
        None => None,
    };
    let prior_total = |k: &str| -> Result<String> {
        let s = prior_summary
            .as_ref()
            .ok_or_else(|| DestinationError::Catalog("no prior summary".into()))?;
        Ok(req_text(s, k)?.to_string())
    };
    let mut summary = serde_json::Map::new();
    summary.insert(
        "operation".into(),
        json!(if input.prior.is_some() {
            "overwrite"
        } else {
            "append"
        }),
    );
    summary.insert("added-data-files".into(), json!("1"));
    summary.insert("added-records".into(), json!(input.rows.to_string()));
    summary.insert("added-files-size".into(), json!(input.bytes.to_string()));
    if input.prior.is_some() {
        summary.insert(
            "deleted-data-files".into(),
            json!(prior_total("total-data-files")?),
        );
        summary.insert(
            "deleted-records".into(),
            json!(prior_total("total-records")?),
        );
        summary.insert(
            "removed-files-size".into(),
            json!(prior_total("total-files-size")?),
        );
    }
    summary.insert("total-data-files".into(), json!("1"));
    summary.insert("total-delete-files".into(), json!("0"));
    summary.insert("total-records".into(), json!(input.rows.to_string()));
    summary.insert("total-files-size".into(), json!(input.bytes.to_string()));
    summary.insert("archway.publish-id".into(), json!(input.publish_id));
    summary.insert("archway.data-file".into(), json!(input.data_rel));
    summary.insert("archway.data-file-sha256".into(), json!(input.data_sha256));
    summary.insert("archway.manifest".into(), json!(input.manifest.rel));
    summary.insert(
        "archway.manifest-sha256".into(),
        json!(input.manifest.sha256),
    );
    summary.insert(
        "archway.manifest-list-sha256".into(),
        json!(input.list.sha256),
    );

    let mut snapshot = json!({
        "snapshot-id": input.snapshot_id,
        "sequence-number": input.sequence_number,
        "timestamp-ms": input.now_ms,
        "manifest-list": file_uri(&input.list.path),
        "summary": Value::Object(summary),
        "schema-id": input.schema.schema_id,
    });
    if let Some(p) = input.prior {
        snapshot["parent-snapshot-id"] = json!(p.current_snapshot_id);
    }
    let mut snapshots = array("snapshots")?;
    snapshots.push(snapshot);
    let mut snapshot_log = array("snapshot-log")?;
    snapshot_log.push(json!({"timestamp-ms": input.now_ms, "snapshot-id": input.snapshot_id}));
    let mut metadata_log = array("metadata-log")?;
    if let Some(p) = input.prior {
        metadata_log.push(json!({
            "timestamp-ms": req_i64(&p.metadata, "last-updated-ms")?,
            "metadata-file": file_uri(&p.metadata_path),
        }));
    }
    let table_uuid = match prior_meta {
        Some(m) => req_text(m, "table-uuid")?.to_string(),
        None => derive_uuid(&input.table_root.to_string_lossy()),
    };
    Ok(json!({
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": file_uri(input.table_root),
        "last-sequence-number": input.sequence_number,
        "last-updated-ms": input.now_ms,
        "last-column-id": input.schema.last_column_id,
        "current-schema-id": input.schema.schema_id,
        "schemas": schemas,
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {
            "write.format.default": "parquet",
            "write.parquet.compression-codec": "zstd",
            "archway.connector": input.connector,
            "archway.source-schema": input.source_schema,
            "archway.source-table": input.source_table,
        },
        "current-snapshot-id": input.snapshot_id,
        "refs": {"main": {"snapshot-id": input.snapshot_id, "type": "branch"}},
        "snapshots": snapshots,
        "snapshot-log": snapshot_log,
        "metadata-log": metadata_log,
    }))
}

// ---------------------------------------------------------------- namespace commits

/// One table's entry in a namespace commit record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceTableEntry {
    /// Committed `v<N>.metadata.json` version.
    pub metadata_version: u64,
    /// Metadata file path relative to the namespace root.
    pub metadata_file: String,
    /// SHA-256 of the metadata JSON.
    pub metadata_sha256: String,
    /// Committed snapshot id.
    pub snapshot_id: i64,
    /// Whether this commit published the table (false = carried forward).
    pub published: bool,
    /// SHA-256 of the snapshot's Avro manifest list.
    pub manifest_list_sha256: String,
    /// SHA-256 of the snapshot's Avro manifest.
    pub manifest_sha256: String,
    /// SHA-256 of the snapshot's Parquet data file.
    pub data_file_sha256: String,
    /// Rows in the snapshot.
    pub record_count: u64,
}

/// Authoritative multi-table commit record of one Iceberg namespace publish.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergNamespaceCommit {
    /// Always `archway.iceberg-namespace-commit/1`.
    pub schema: String,
    /// Commit sequence (`v<sequence>.json`).
    pub sequence: u64,
    /// Previous commit sequence.
    pub previous_sequence: Option<u64>,
    /// Publish id.
    pub publish_id: String,
    /// Snapshot id shared by the tables published in this commit.
    pub snapshot_id: i64,
    /// Connector (namespace).
    pub connector: String,
    /// Commit time.
    pub committed_at_ms: i64,
    /// Receipt path relative to the namespace root.
    pub receipt_path: String,
    /// Rows exported by this publish.
    pub rows_exported: u64,
    /// Data + table metadata bytes written by this publish (excluding this record).
    pub data_and_metadata_bytes: u64,
    /// Every table of the namespace at this commit.
    pub tables: BTreeMap<String, NamespaceTableEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NamespacePointer {
    schema: String,
    sequence: u64,
    commit_file: String,
    commit_sha256: String,
}

fn read_namespace_commit_unlocked(ns_root: &Path) -> Result<Option<IcebergNamespaceCommit>> {
    let commits_dir = ns_root.join(COMMITS_DIR);
    refuse_symlink_components(&commits_dir)?;
    let pointer_path = commits_dir.join(CURRENT_POINTER);
    match fs::symlink_metadata(&pointer_path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(io_err("cannot inspect namespace pointer", &e)),
        Ok(_) => {}
    }
    let (raw, _) = read_bytes_sha(&pointer_path, 64 * 1024)?;
    let pointer: NamespacePointer = serde_json::from_slice(&raw)
        .map_err(|_| DestinationError::Catalog("namespace pointer is malformed".into()))?;
    if pointer.schema != POINTER_SCHEMA
        || pointer.commit_file != format!("{COMMITS_DIR}/v{}.json", pointer.sequence)
    {
        return Err(DestinationError::Catalog(
            "namespace pointer is malformed".into(),
        ));
    }
    let (body, sha) = read_bytes_sha(&ns_root.join(&pointer.commit_file), MAX_METADATA_BYTES)?;
    if sha != pointer.commit_sha256 {
        return Err(DestinationError::Parity(
            "namespace commit record checksum mismatch".into(),
        ));
    }
    let commit: IcebergNamespaceCommit = serde_json::from_slice(&body)
        .map_err(|_| DestinationError::Catalog("namespace commit record is malformed".into()))?;
    if commit.schema != COMMIT_SCHEMA || commit.sequence != pointer.sequence {
        return Err(DestinationError::Catalog(
            "namespace commit record is malformed".into(),
        ));
    }
    Ok(Some(commit))
}

/// Read and checksum-verify the current namespace commit of `{warehouse}/{namespace}`
/// (`None` before the first publish). Takes the namespace's shared lock; never writes.
pub fn read_namespace_commit(ns_root: &Path) -> Result<Option<IcebergNamespaceCommit>> {
    let _lock = shared_namespace_lock(ns_root)?;
    read_namespace_commit_unlocked(ns_root)
}

/// Whether one table's version hint agrees with the namespace commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NamespaceTableStatus {
    /// Table.
    pub table: String,
    /// Version recorded by the namespace commit.
    pub committed_version: u64,
    /// Version currently in `version-hint.text`.
    pub hint_version: Option<u64>,
    /// `hint_version == committed_version`.
    pub consistent: bool,
}

fn table_statuses(
    ns_root: &Path,
    commit: &IcebergNamespaceCommit,
) -> Result<Vec<NamespaceTableStatus>> {
    commit
        .tables
        .iter()
        .map(|(table, entry)| {
            require_identifier("table name", table)?;
            let hint = read_hint(&ns_root.join(table).join("metadata"))?;
            Ok(NamespaceTableStatus {
                table: table.clone(),
                committed_version: entry.metadata_version,
                hint_version: hint,
                consistent: hint == Some(entry.metadata_version),
            })
        })
        .collect()
}

/// Per-table pointer status against the current namespace commit (partial commits show
/// up as `consistent == false`). Takes the shared lock; never writes.
pub fn verify_namespace_pointers(ns_root: &Path) -> Result<Vec<NamespaceTableStatus>> {
    let _lock = shared_namespace_lock(ns_root)?;
    let commit = read_namespace_commit_unlocked(ns_root)?
        .ok_or_else(|| DestinationError::Catalog("namespace has no commit record".into()))?;
    table_statuses(ns_root, &commit)
}

/// Roll lagging hints forward to the namespace commit (caller holds the exclusive lock).
/// Every committed table's metadata digest is verified first, including tables whose hint
/// already matches, so tampered committed metadata fails closed before any hint moves.
fn recover_locked(ns_root: &Path) -> Result<Vec<String>> {
    let Some(commit) = read_namespace_commit_unlocked(ns_root)? else {
        return Ok(Vec::new());
    };
    let mut lagging = Vec::new();
    for table in commit.tables.keys() {
        let c = resolve_committed(ns_root, Some(&commit), table)?.ok_or_else(|| {
            DestinationError::Catalog(format!("namespace commit lost table {table}"))
        })?;
        if c.hint != Some(c.version) {
            lagging.push((table.clone(), c.version));
        }
    }
    for (table, version) in &lagging {
        atomic_replace_0600(
            &ns_root.join(table).join("metadata").join(VERSION_HINT),
            version.to_string().as_bytes(),
        )?;
    }
    Ok(lagging.into_iter().map(|(t, _)| t).collect())
}

// ---------------------------------------------------------------- readers

/// A data file listed by a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IcebergDataFile {
    /// Local path of the Parquet file (verified to be under `{table_root}/data`).
    pub path: PathBuf,
    /// Records in the file per the manifest.
    pub record_count: u64,
    /// File size per the manifest.
    pub file_size_in_bytes: u64,
    /// SHA-256 recorded at publish time.
    pub sha256: String,
}

/// One committed Iceberg table snapshot with its verified metadata chain.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct IcebergTableSnapshot {
    /// Metadata version pinned by the current namespace commit.
    pub metadata_version: u64,
    /// Path of `v<N>.metadata.json`.
    pub metadata_path: PathBuf,
    /// SHA-256 of the metadata JSON (equal to the namespace commit's record).
    pub metadata_sha256: String,
    /// `format-version` (always 2).
    pub format_version: i64,
    /// `table-uuid`.
    pub table_uuid: String,
    /// `location`.
    pub location: String,
    /// `last-sequence-number`.
    pub last_sequence_number: i64,
    /// `current-snapshot-id`.
    pub current_snapshot_id: i64,
    /// The snapshot this view describes.
    pub snapshot_id: i64,
    /// Number of snapshots retained in metadata.
    pub snapshot_count: usize,
    /// Schema id of the snapshot.
    pub schema_id: i64,
    /// Schema fields of the snapshot, in order.
    pub fields: Vec<IcebergField>,
    /// Source schema recorded in table properties.
    pub source_schema: String,
    /// Source table recorded in table properties.
    pub source_table: String,
    /// Avro manifest list path.
    pub manifest_list_path: PathBuf,
    /// SHA-256 of the manifest list (verified against the snapshot summary).
    pub manifest_list_sha256: String,
    /// Avro manifest path.
    pub manifest_path: PathBuf,
    /// SHA-256 of the manifest (verified against the snapshot summary).
    pub manifest_sha256: String,
    /// Live data files of the snapshot.
    pub data_files: Vec<IcebergDataFile>,
    /// Full metadata document.
    pub metadata: Value,
}

/// `{warehouse}/{namespace}/{table}` → (`{warehouse}/{namespace}`, `table`).
fn split_table_root(table_root: &Path) -> Result<(&Path, &str)> {
    let ns_root = table_root
        .parent()
        .ok_or_else(|| DestinationError::Catalog("table root has no namespace".into()))?;
    let table = table_root
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| DestinationError::Catalog("table root has no name".into()))?;
    Ok((ns_root, table))
}

fn shared_namespace_lock(ns_root: &Path) -> Result<OperationLock> {
    Ok(OperationLock::acquire_shared_readonly(
        &namespace_lock_target(ns_root)?,
        LOCK_TIMEOUT,
    )?)
}

/// Read the current committed snapshot of the table at `table_root`.
pub fn read_iceberg_snapshot_metadata(table_root: &Path) -> Result<IcebergTableSnapshot> {
    read_iceberg_snapshot_at(table_root, None)
}

/// Read snapshot `snapshot_id` (default: current) of the table at `table_root` with no
/// writes, under the namespace's shared lock: namespace commit → metadata JSON → Avro
/// manifest list → Avro manifest → data files. The metadata version comes from the
/// authoritative namespace commit (never from a possibly lagging `version-hint.text`) and
/// every link is checksum-verified; every required field must be present.
pub fn read_iceberg_snapshot_at(
    table_root: &Path,
    snapshot_id: Option<i64>,
) -> Result<IcebergTableSnapshot> {
    let (ns_root, table) = split_table_root(table_root)?;
    let _lock = shared_namespace_lock(ns_root)?;
    Ok(read_snapshot_locked(ns_root, table, snapshot_id)?.0)
}

/// [`read_iceberg_snapshot_at`] for a caller already holding the namespace lock.
fn read_snapshot_locked(
    ns_root: &Path,
    table: &str,
    snapshot_id: Option<i64>,
) -> Result<(IcebergTableSnapshot, CommittedMetadata)> {
    let commit = read_namespace_commit_unlocked(ns_root)?;
    let mut committed = resolve_committed(ns_root, commit.as_ref(), table)?.ok_or_else(|| {
        DestinationError::Catalog(format!("table {table} has no committed snapshot"))
    })?;
    let table_root = ns_root.join(table);
    let meta_dir = table_root.join("metadata");
    let version = committed.version;
    let metadata_path = committed.path.clone();
    let metadata_sha256 = committed.sha256.clone();
    let metadata = std::mem::take(&mut committed.metadata);
    let current_snapshot_id = req_i64(&metadata, "current-snapshot-id")?;
    let target = snapshot_id.unwrap_or(current_snapshot_id);
    let snapshots = req_array(&metadata, "snapshots")?;
    let snap = snapshots
        .iter()
        .find(|s| s["snapshot-id"].as_i64() == Some(target))
        .ok_or_else(|| {
            DestinationError::Catalog(format!("snapshot {target} missing from metadata"))
        })?;
    req_i64(snap, "sequence-number")?;
    req_i64(snap, "timestamp-ms")?;
    let schema_id = req_i64(snap, "schema-id")?;
    let fields = schema_fields(find_schema(&metadata, schema_id)?)?;
    let summary = snap
        .get("summary")
        .ok_or_else(|| DestinationError::Catalog("snapshot lacks summary".into()))?;
    req_text(summary, "operation")?;

    // Manifest list.
    let manifest_list_path = path_from_file_uri(req_text(snap, "manifest-list")?)?;
    require_within(&meta_dir, &manifest_list_path)?;
    let (list_bytes, manifest_list_sha256) =
        read_bytes_sha(&manifest_list_path, MAX_METADATA_BYTES)?;
    if manifest_list_sha256 != req_text(summary, "archway.manifest-list-sha256")? {
        return Err(DestinationError::Parity(
            "manifest list checksum mismatch".into(),
        ));
    }
    let list = avro::read_ocf(&list_bytes)?;
    if list.schema_json != manifest_file_schema()
        || list.meta_str("format-version") != Some("2")
        || list.meta_str("snapshot-id") != Some(target.to_string().as_str())
    {
        return Err(DestinationError::Catalog(
            "manifest list header does not match the snapshot".into(),
        ));
    }
    let [m] = list.records.as_slice() else {
        return Err(DestinationError::Catalog(
            "expected exactly one manifest per snapshot".into(),
        ));
    };
    for k in [
        "manifest_length",
        "partition_spec_id",
        "content",
        "sequence_number",
        "min_sequence_number",
        "added_snapshot_id",
        "added_files_count",
        "existing_files_count",
        "deleted_files_count",
        "added_rows_count",
        "existing_rows_count",
        "deleted_rows_count",
    ] {
        req_long(m, k)?;
    }
    if req_long(m, "content")? != 0 || req_long(m, "added_snapshot_id")? != target {
        return Err(DestinationError::Catalog(
            "manifest list entry does not describe this snapshot's data".into(),
        ));
    }

    // Manifest.
    let manifest_path = path_from_file_uri(req_str(m, "manifest_path")?)?;
    require_within(&meta_dir, &manifest_path)?;
    if manifest_path != table_root.join(req_text(summary, "archway.manifest")?) {
        return Err(DestinationError::Catalog(
            "manifest list points at an unexpected manifest".into(),
        ));
    }
    let (manifest_bytes, manifest_sha256) = read_bytes_sha(&manifest_path, MAX_METADATA_BYTES)?;
    if manifest_bytes.len() as i64 != req_long(m, "manifest_length")?
        || manifest_sha256 != req_text(summary, "archway.manifest-sha256")?
    {
        return Err(DestinationError::Parity(
            "manifest checksum or length mismatch".into(),
        ));
    }
    let manifest = avro::read_ocf(&manifest_bytes)?;
    if manifest.schema_json != manifest_entry_schema()
        || manifest.meta_str("format-version") != Some("2")
        || manifest.meta_str("content") != Some("data")
        || manifest.meta_str("schema").is_none()
    {
        return Err(DestinationError::Catalog(
            "manifest header is not an Iceberg v2 data manifest".into(),
        ));
    }
    let data_dir = table_root.join("data");
    let expected_data = table_root.join(req_text(summary, "archway.data-file")?);
    let expected_sha = req_text(summary, "archway.data-file-sha256")?;
    let mut data_files = Vec::new();
    for entry in &manifest.records {
        if req_long(entry, "status")? == 2 {
            continue;
        }
        let df = entry
            .field("data_file")
            .ok_or_else(|| DestinationError::Catalog("manifest entry lacks data_file".into()))?;
        if req_long(df, "content")? != 0
            || req_str(df, "file_format")? != "PARQUET"
            || df.field("partition").is_none()
        {
            return Err(DestinationError::Catalog(
                "manifest lists a non-Parquet or delete file".into(),
            ));
        }
        let path = path_from_file_uri(req_str(df, "file_path")?)?;
        require_within(&data_dir, &path)?;
        if path != expected_data {
            return Err(DestinationError::Catalog(
                "manifest lists a data file with no recorded checksum".into(),
            ));
        }
        let count = |k: &str| {
            u64::try_from(req_long(df, k)?)
                .map_err(|_| DestinationError::Catalog(format!("negative {k}")))
        };
        data_files.push(IcebergDataFile {
            path,
            record_count: count("record_count")?,
            file_size_in_bytes: count("file_size_in_bytes")?,
            sha256: expected_sha.to_string(),
        });
    }
    let total: u64 = data_files.iter().map(|f| f.record_count).sum();
    if req_text(summary, "total-records")? != total.to_string() {
        return Err(DestinationError::Catalog(
            "snapshot summary disagrees with manifest record counts".into(),
        ));
    }
    let props = &metadata["properties"];
    let snap = IcebergTableSnapshot {
        metadata_version: version,
        metadata_path,
        metadata_sha256,
        format_version: 2,
        table_uuid: req_text(&metadata, "table-uuid")?.to_string(),
        location: req_text(&metadata, "location")?.to_string(),
        last_sequence_number: req_i64(&metadata, "last-sequence-number")?,
        current_snapshot_id,
        snapshot_id: target,
        snapshot_count: snapshots.len(),
        schema_id,
        fields,
        source_schema: req_text(props, "archway.source-schema")?.to_string(),
        source_table: req_text(props, "archway.source-table")?.to_string(),
        manifest_list_path,
        manifest_list_sha256,
        manifest_path,
        manifest_sha256,
        data_files,
        metadata,
    };
    Ok((snap, committed))
}

/// Verify each data file's size and SHA-256 through one `O_NOFOLLOW` descriptor.
fn verify_data_files(snap: &IcebergTableSnapshot) -> Result<usize> {
    for f in &snap.data_files {
        let mut file = open_nofollow(&f.path)?;
        let (sha, bytes) = sha256_reader(&mut file, &f.path)?;
        if sha != f.sha256 || bytes != f.file_size_in_bytes {
            return Err(DestinationError::Parity(format!(
                "checksum mismatch for {}",
                f.path.display()
            )));
        }
    }
    Ok(snap.data_files.len())
}

/// `SELECT` list resolving `fields` in a Parquet file by field id (missing ids read NULL).
fn field_projection(con: &Connection, file: &Path, fields: &[IcebergField]) -> Result<String> {
    let mut stmt = con
        .prepare(&format!(
            "SELECT name, field_id FROM parquet_schema({}) WHERE field_id IS NOT NULL",
            path_literal(file)?
        ))
        .map_err(db_err("cannot read Parquet schema"))?;
    let pairs: Vec<(String, i64)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .and_then(|rows| rows.collect())
        .map_err(db_err("cannot read Parquet schema"))?;
    let mut by_id = BTreeMap::new();
    for (name, id) in pairs {
        if by_id.insert(id, name).is_some() {
            return Err(DestinationError::Parity(
                "Parquet file repeats a field id".into(),
            ));
        }
    }
    Ok(fields
        .iter()
        .map(|f| match by_id.get(&f.id) {
            Some(phys) => format!("{} AS {}", quote_ident(phys), quote_ident(&f.name)),
            None => format!("NULL AS {}", quote_ident(&f.name)),
        })
        .collect::<Vec<_>>()
        .join(", "))
}

fn files_relation(con: &Connection, snap: &IcebergTableSnapshot) -> Result<String> {
    if snap.data_files.is_empty() {
        return Err(DestinationError::Catalog(
            "snapshot lists no data files".into(),
        ));
    }
    let parts = snap
        .data_files
        .iter()
        .map(|f| {
            Ok(format!(
                "SELECT {} FROM read_parquet({})",
                field_projection(con, &f.path, &snap.fields)?,
                path_literal(&f.path)?
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(parts.join(" UNION ALL "))
}

/// Rows of one snapshot read back through Avro manifests and Parquet field ids.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IcebergRows {
    /// Column names of the snapshot's schema, in schema order.
    pub columns: Vec<String>,
    /// Rows as text cells, sorted.
    pub rows: Vec<Vec<Option<String>>>,
}

/// Read every row of snapshot `snapshot_id` (default current) as text, resolving columns by
/// Iceberg field id (so reordered / renamed physical columns read correctly).
pub fn read_iceberg_rows(table_root: &Path, snapshot_id: Option<i64>) -> Result<IcebergRows> {
    let (ns_root, table) = split_table_root(table_root)?;
    let _lock = shared_namespace_lock(ns_root)?;
    let (snap, _) = read_snapshot_locked(ns_root, table, snapshot_id)?;
    verify_data_files(&snap)?;
    let con = open_sandbox(&[], &[&table_root.join("data")])?;
    let relation = files_relation(&con, &snap)?;
    let cols = snap
        .fields
        .iter()
        .map(|f| format!("CAST({} AS VARCHAR)", quote_ident(&f.name)))
        .collect::<Vec<_>>()
        .join(", ");
    let mut stmt = con
        .prepare(&format!("SELECT {cols} FROM ({relation}) ORDER BY ALL"))
        .map_err(db_err("cannot read Iceberg rows"))?;
    let width = snap.fields.len();
    let rows = stmt
        .query_map([], |r| {
            (0..width)
                .map(|i| r.get::<_, Option<String>>(i))
                .collect::<duckdb::Result<Vec<_>>>()
        })
        .and_then(|rows| rows.collect::<duckdb::Result<Vec<_>>>())
        .map_err(db_err("cannot read Iceberg rows"))?;
    Ok(IcebergRows {
        columns: snap.fields.iter().map(|f| f.name.clone()).collect(),
        rows,
    })
}

/// Outcome of [`verify_iceberg_table_parity`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IcebergParityReport {
    /// Source table.
    pub table: String,
    /// Rows in the source DuckDB table.
    pub source_rows: u64,
    /// Sum of manifest `record_count`s.
    pub metadata_records: u64,
    /// Rows read back from the Parquet data files.
    pub parquet_rows: u64,
    /// Data files whose SHA-256 and size matched the manifest.
    pub files_verified: usize,
    /// Checksummed links verified (namespace commit, metadata, manifest list, manifest, data files).
    pub chain_links_verified: usize,
    /// Schema (names, types incl. decimal scale, field ids) verified.
    pub schema_verified: bool,
    /// Source rows missing from the export (`source EXCEPT ALL exported`).
    pub source_minus_exported: u64,
    /// Exported rows absent from the source (`exported EXCEPT ALL source`).
    pub exported_minus_source: u64,
}

fn describe_types(con: &Connection, query: &str) -> Result<Vec<String>> {
    let mut stmt = con
        .prepare(&format!("SELECT column_type FROM (DESCRIBE {query})"))
        .map_err(db_err("cannot describe relation"))?;
    stmt.query_map([], |r| r.get::<_, String>(0))
        .and_then(|rows| rows.collect())
        .map_err(db_err("cannot describe relation"))
}

/// Prove the committed Iceberg snapshot at `table_root` matches its source table:
///
/// 1. the full metadata chain is intact — namespace commit record → metadata JSON →
///    Avro manifest list → Avro manifest → data files, each link SHA-256-verified and the
///    table's version hint equal to the namespace commit (partial commits fail);
/// 2. the schema matches exactly (names, Iceberg types incl. `decimal(p, s)`, nullability,
///    and every Parquet column's `field_id`), as do the read-back DuckDB column types;
/// 3. the typed row multisets are equal in both directions (`EXCEPT ALL`), so duplicates,
///    value changes and offsetting edits are all detected.
pub fn verify_iceberg_table_parity(
    source_duckdb: &Path,
    table_root: &Path,
) -> Result<IcebergParityReport> {
    let (ns_root, table_name) = split_table_root(table_root)?;
    let _lock = shared_namespace_lock(ns_root)?;
    let (snap, committed) = read_snapshot_locked(ns_root, table_name, None)?;
    let entry = &committed.entry;
    if committed.hint != Some(committed.version) || entry.snapshot_id != snap.snapshot_id {
        return Err(DestinationError::Parity(format!(
            "table {table_name} pointer ({}) disagrees with namespace commit (v{}): partial or interrupted commit",
            committed
                .hint
                .map_or_else(|| "missing".to_string(), |h| format!("v{h}")),
            committed.version
        )));
    }
    if entry.manifest_list_sha256 != snap.manifest_list_sha256
        || entry.manifest_sha256 != snap.manifest_sha256
        || snap
            .data_files
            .iter()
            .any(|f| f.sha256 != entry.data_file_sha256)
    {
        return Err(DestinationError::Parity(format!(
            "table {table_name} metadata chain disagrees with the namespace commit"
        )));
    }
    let files_verified = verify_data_files(&snap)?;
    let chain_links_verified = 4 + files_verified;

    // Schema.
    let pinned = crate::util::PinnedSource::capture(source_duckdb)?;
    let source = inspect_source(
        pinned.path(),
        &snap.source_schema,
        Some(std::slice::from_ref(&snap.source_table)),
    )?;
    let table = &source[0];
    let expected = table
        .columns
        .iter()
        .map(IcebergColumn::from_source)
        .collect::<Result<Vec<_>>>()?;
    let schema_ok = expected.len() == snap.fields.len()
        && expected.iter().zip(&snap.fields).all(|(c, f)| {
            c.name == f.name && c.iceberg_type == f.field_type && (!f.required || c.required)
        });
    if !schema_ok {
        return Err(DestinationError::Parity(format!(
            "table {table_name}: schema differs from the source"
        )));
    }
    let data_dir = table_root.join("data");
    let con = sandbox_with_source(pinned.path(), &[&data_dir])?;
    let ids: BTreeSet<i64> = snap.fields.iter().map(|f| f.id).collect();
    for f in &snap.data_files {
        let mut stmt = con
            .prepare(&format!(
                "SELECT field_id FROM parquet_schema({}) WHERE field_id IS NOT NULL",
                path_literal(&f.path)?
            ))
            .map_err(db_err("cannot read Parquet schema"))?;
        let found: BTreeSet<i64> = stmt
            .query_map([], |r| r.get::<_, i64>(0))
            .and_then(|rows| rows.collect())
            .map_err(db_err("cannot read Parquet schema"))?;
        if found != ids {
            return Err(DestinationError::Parity(format!(
                "table {table_name}: Parquet field ids differ from metadata"
            )));
        }
    }
    let src_rel = format!(
        "SELECT {} FROM archway_src.{}.{}",
        expected
            .iter()
            .map(IcebergColumn::projection)
            .collect::<Vec<_>>()
            .join(", "),
        quote_ident(&snap.source_schema),
        quote_ident(&snap.source_table)
    );
    let exp_rel = files_relation(&con, &snap)?;
    if describe_types(&con, &src_rel)? != describe_types(&con, &exp_rel)? {
        return Err(DestinationError::Parity(format!(
            "table {table_name}: exported column types differ from the source"
        )));
    }

    // Counts and two-way typed multiset equality.
    let count = |sql: String| -> Result<u64> {
        let n: i64 = con
            .query_row(&sql, [], |r| r.get(0))
            .map_err(db_err("cannot compare rows"))?;
        u64::try_from(n).map_err(|_| DestinationError::Database("negative row count".into()))
    };
    let source_rows = count(format!("SELECT count(*) FROM ({src_rel})"))?;
    let parquet_rows = count(format!("SELECT count(*) FROM ({exp_rel})"))?;
    let metadata_records: u64 = snap.data_files.iter().map(|f| f.record_count).sum();
    let source_minus_exported = count(format!(
        "SELECT count(*) FROM (({src_rel}) EXCEPT ALL ({exp_rel}))"
    ))?;
    let exported_minus_source = count(format!(
        "SELECT count(*) FROM (({exp_rel}) EXCEPT ALL ({src_rel}))"
    ))?;
    if source_rows != metadata_records
        || source_rows != parquet_rows
        || source_minus_exported != 0
        || exported_minus_source != 0
    {
        return Err(DestinationError::Parity(format!(
            "table {table_name}: source {source_rows} rows, metadata {metadata_records}, parquet {parquet_rows}, \
             {source_minus_exported} source rows missing, {exported_minus_source} unexpected exported rows"
        )));
    }
    Ok(IcebergParityReport {
        table: snap.source_table,
        source_rows,
        metadata_records,
        parquet_rows,
        files_verified,
        chain_links_verified,
        schema_verified: true,
        source_minus_exported,
        exported_minus_source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn promotions_and_catalog_uris() {
        assert!(legal_promotion("int", "long"));
        assert!(legal_promotion("float", "double"));
        assert!(legal_promotion("decimal(9, 2)", "decimal(12, 2)"));
        assert!(!legal_promotion("decimal(12, 2)", "decimal(9, 2)"));
        assert!(!legal_promotion("decimal(9, 2)", "decimal(12, 3)"));
        assert!(!legal_promotion("int", "string"));
        assert!(!legal_promotion("long", "int"));
        assert_eq!(parse_catalog_uri("").unwrap(), CatalogMode::Local);
        assert_eq!(
            parse_catalog_uri("file:///tmp/cat").unwrap(),
            CatalogMode::Local
        );
        assert_eq!(
            parse_catalog_uri("https://catalog.example.invalid/api").unwrap(),
            CatalogMode::Remote
        );
        assert_eq!(
            parse_catalog_uri("thrift://hms.example.invalid:9083").unwrap(),
            CatalogMode::Remote
        );
        let err = parse_catalog_uri("not a uri?token=abc").unwrap_err();
        assert!(!err.to_string().contains("abc"));
        assert!(parse_catalog_uri("file://relative").is_err());
    }
}
