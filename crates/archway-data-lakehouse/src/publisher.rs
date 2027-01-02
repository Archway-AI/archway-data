//! End-to-end remote Iceberg publisher: pinned DuckDB source → ZSTD Parquet with Iceberg
//! field ids → Avro manifest + manifest list → verified conditional uploads to S3 / R2 / GCS
//! → atomic Iceberg REST CAS commit.
//!
//! Ordering guarantees:
//! 1. Every table's schema is resolved against the catalog *before* anything is exported
//!    or uploaded; an incompatible change fails closed with zero object-store writes.
//! 2. Data and metadata objects use unique, never-reused keys and conditional creates, so a
//!    failed or conflicting publish can only leave unreferenced orphans, never corrupt a
//!    committed snapshot.
//! 3. Each table commit asserts the table UUID and the exact `main` snapshot it was planned
//!    against; a concurrent writer yields [`LakehouseError::CommitConflict`] and nothing is
//!    overwritten.
//!
//! 4. Every commit also asserts the planned `current-schema-id` and `default-spec-id`, so a
//!    concurrent schema-only or partition-spec change cannot slip past the CAS.
//! 5. Only unpartitioned Iceberg v2 tables are written; a partitioned default spec or any
//!    other format version (on load *or* on the metadata returned by `create_table`) fails
//!    closed before any object is uploaded.
//!
//! Idempotency / uncertain-commit reconciliation:
//! * Every snapshot summary records `archway.publish-id`, `archway.request-fingerprint`
//!   ([`iceberg_request_fingerprint`]: versioned SHA-256 over the connector, source schema,
//!   namespace, write mode, pinned source digest and sorted table names, columns and row
//!   counts), `archway.rows-exported`, `archway.bytes-written` and the object checksums.
//! * Before anything is uploaded or committed, each table's full snapshot history is
//!   searched for the request's `publish_id`. A match with the same fingerprint is replayed
//!   (`replayed = true`, original snapshot id and metrics, zero uploads, zero commits); a
//!   match with a different fingerprint fails closed with [`LakehouseError::InvalidConfig`].
//! * Before each commit is sent a [`PendingCommit`] (`table_uuid`, expected parent,
//!   fingerprint, intended snapshot id) is conditionally reserved in the publisher's
//!   [`PublishJournal`] (durable and cross-process locked with [`PublishJournal::open`]). The
//!   entry is cleared only by a confirmed commit response or a verified snapshot-history
//!   match — never by a `409` or any other failure. If a retry finds no snapshot for its
//!   `publish_id` but a journal entry whose expected parent is no longer `main` (or whose
//!   table UUID changed), it fails closed with [`LakehouseError::CommitConflict`]: an
//!   uncertain retry is **never** rebased onto a newer head; a deliberate replacement needs
//!   a new `publish_id`.
//!
//! Tables are committed one at a time (the per-table REST endpoint is universally
//! supported); a failure on table *k* leaves tables `< k` committed, which the error and the
//! catalog both reflect.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use archway_data_core::OperationLock;
use archway_data_destinations::{
    DESTINATION_PUBLISH_SCHEMA, DestinationBackend, DestinationCapabilities, DestinationCapability,
    DestinationError, DestinationPublishReceipt, DestinationPublishRequest, PinnedSource,
    SourceTable, WriteMode, inspect_source, is_safe_identifier, is_valid_publish_id,
    remote_iceberg_capabilities,
};
use archway_data_manifest::DestinationSpec;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::avro::{Datum, write_ocf};
use crate::error::{LakehouseError, Result, SecretString};
use crate::export::Exporter;
use crate::http::HttpOptions;
use crate::iceberg_rest::{
    CatalogConfig, IcebergRestCatalog, LoadedTable, NamespaceOutcome, assert_current_schema_id,
    assert_default_spec_id, assert_ref_snapshot_id, assert_table_uuid, validate_identifier,
};
use crate::location::{StorageUri, StoreScheme};
use crate::object_store::{GcsConfig, ObjectStore, PutOutcome, S3Addressing, S3Config};
use crate::schema::{ResolvedSchema, map_table, resolve};
use crate::sigv4::{Credentials, sha256_hex};

/// Per-table commit record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteTableCommit {
    /// Namespace levels.
    pub namespace: Vec<String>,
    /// Table name.
    pub table: String,
    /// Catalog table UUID.
    pub table_uuid: String,
    /// Whether this publish created the table.
    pub created: bool,
    /// Whether this record was reconciled from catalog history (no upload, no commit).
    pub replayed: bool,
    /// Schema id the snapshot was written with.
    pub schema_id: i64,
    /// Whether this publish added a new schema.
    pub schema_evolved: bool,
    /// `main` snapshot before the commit (the CAS precondition).
    pub previous_snapshot_id: Option<i64>,
    /// Committed snapshot id.
    pub snapshot_id: i64,
    /// Snapshot sequence number.
    pub sequence_number: i64,
    /// Rows written.
    pub rows: u64,
    /// Data file URI.
    pub data_file: String,
    /// Data file SHA-256.
    pub data_sha256: String,
    /// Data file size.
    pub data_bytes: u64,
    /// Manifest URI.
    pub manifest: String,
    /// Manifest SHA-256.
    pub manifest_sha256: String,
    /// Manifest size.
    pub manifest_bytes: u64,
    /// Manifest list URI.
    pub manifest_list: String,
    /// Manifest list SHA-256.
    pub manifest_list_sha256: String,
    /// Manifest list size.
    pub manifest_list_bytes: u64,
    /// `sha256(data_sha256 ‖ manifest_sha256 ‖ manifest_list_sha256)`.
    pub chain_sha256: String,
    /// Metadata location reported by the catalog after the commit.
    pub metadata_location: Option<String>,
}

/// `archway.destination-publish/1`-compatible receipt for a remote Iceberg publish.
/// Contains URIs, ids, counts and checksums only: never credentials or row data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteIcebergPublishReceipt {
    /// Always [`DESTINATION_PUBLISH_SCHEMA`].
    pub schema: String,
    /// Always `iceberg`.
    pub destination_kind: String,
    /// Always [`remote_iceberg_capabilities`], for a fresh publish and a replay alike. A
    /// stored value is never read back, so a receipt written before capabilities were
    /// recorded carries them too.
    #[serde(skip_deserializing, default = "remote_iceberg_capabilities")]
    pub destination_capabilities: DestinationCapabilities,
    /// Connector.
    pub connector_name: String,
    /// Publish id.
    pub publish_id: String,
    /// Catalog base URI (no credentials).
    pub catalog_uri: String,
    /// Warehouse root (`s3://bucket/prefix`).
    pub warehouse: String,
    /// Namespace levels.
    pub namespace: Vec<String>,
    /// Namespace outcome (`existing`, `created`, `created_concurrently`).
    pub namespace_outcome: String,
    /// SHA-256 of the pinned source DuckDB.
    pub source_sha256: String,
    /// Tables in publish order.
    pub tables_published: Vec<String>,
    /// Total rows.
    pub rows_exported: u64,
    /// Total bytes uploaded (Parquet + Avro manifests + manifest lists).
    pub bytes_written: u64,
    /// Wall-clock milliseconds.
    pub wall_ms: u64,
    /// SHA-256 keyed by object URI.
    pub checksums: BTreeMap<String, String>,
    /// Per-table commit records.
    pub tables: Vec<RemoteTableCommit>,
    /// Whether every table was reconciled from catalog history (nothing uploaded or committed).
    pub replayed: bool,
    /// Request fingerprint recorded in every snapshot summary.
    pub request_fingerprint: String,
    /// Non-fatal issues.
    pub warnings: Vec<String>,
}

impl RemoteIcebergPublishReceipt {
    /// Project onto the shared [`DestinationPublishReceipt`].
    pub fn to_destination_receipt(&self) -> DestinationPublishReceipt {
        let mut receipt = DestinationPublishReceipt {
            schema: DESTINATION_PUBLISH_SCHEMA.into(),
            destination_kind: "iceberg".into(),
            connector_name: self.connector_name.clone(),
            snapshot_id: self
                .tables
                .iter()
                .map(|t| t.snapshot_id.to_string())
                .collect::<Vec<_>>()
                .join(","),
            publish_id: self.publish_id.clone(),
            replayed: self.replayed,
            tables_published: self.tables_published.clone(),
            rows_exported: self.rows_exported,
            bytes_written: self.bytes_written,
            manifest_path: None,
            wall_ms: self.wall_ms,
            checksums: self.checksums.clone(),
            table_outcomes: self
                .tables
                .iter()
                .map(|t| {
                    (
                        t.table.clone(),
                        if t.replayed {
                            "replayed"
                        } else if t.created {
                            "created_committed"
                        } else {
                            "committed"
                        }
                        .to_string(),
                    )
                })
                .collect(),
            warnings: self.warnings.clone(),
        };
        receipt.destination_capabilities = Some(self.destination_capabilities.clone());
        receipt
    }
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn entropy(context: &str) -> [u8; 32] {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    Sha256::new()
        .chain_update(context.as_bytes())
        .chain_update(nanos.to_le_bytes())
        .chain_update(n.to_le_bytes())
        .chain_update(std::process::id().to_le_bytes())
        .finalize()
        .into()
}

fn new_snapshot_id(context: &str) -> i64 {
    let d = entropy(context);
    let mut b = [0u8; 8];
    b.copy_from_slice(&d[..8]);
    let id = i64::from_le_bytes(b) & i64::MAX;
    if id == 0 { 1 } else { id }
}

fn new_uuid(context: &str) -> String {
    let mut d = entropy(context);
    d[6] = (d[6] & 0x0f) | 0x40;
    d[8] = (d[8] & 0x3f) | 0x80;
    let h = hex::encode(&d[..16]);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

fn sync_marker(seed: &str) -> [u8; 16] {
    let d = Sha256::digest(seed.as_bytes());
    let mut out = [0u8; 16];
    out.copy_from_slice(&d[..16]);
    out
}

fn to_i64(v: u64) -> Result<i64> {
    i64::try_from(v).map_err(|_| LakehouseError::Local("value exceeds the Avro long range"))
}

fn manifest_entry_schema() -> Value {
    json!({
        "type": "record", "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
            {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
            {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
            {"name": "data_file", "field-id": 2, "type": {
                "type": "record", "name": "r2",
                "fields": [
                    {"name": "content", "type": "int", "field-id": 134},
                    {"name": "file_path", "type": "string", "field-id": 100},
                    {"name": "file_format", "type": "string", "field-id": 101},
                    {"name": "partition", "type": {"type": "record", "name": "r102", "fields": []}, "field-id": 102},
                    {"name": "record_count", "type": "long", "field-id": 103},
                    {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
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
        "type": "record", "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "long", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "field-id": 502},
            {"name": "content", "type": "int", "field-id": 517},
            {"name": "sequence_number", "type": "long", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "field-id": 503},
            {"name": "added_files_count", "type": "int", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "field-id": 514},
            {"name": "partitions", "type": ["null", {"type": "array", "element-id": 508, "items": {
                "type": "record", "name": "r508",
                "fields": [
                    {"name": "contains_null", "type": "boolean", "field-id": 509},
                    {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
                    {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
                    {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
                ]
            }}], "default": null, "field-id": 507},
            {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 519}
        ]
    })
}

struct ManifestInput<'a> {
    spec_id: i32,
    snapshot_id: i64,
    parent: Option<i64>,
    sequence_number: i64,
    schema: &'a ResolvedSchema,
    data_uri: &'a str,
    rows: u64,
    bytes: u64,
    uuid: &'a str,
}

fn build_manifest(m: &ManifestInput<'_>) -> Result<Vec<u8>> {
    let entry = Datum::Record(vec![
        Datum::Int(1),
        Datum::some(Datum::Long(m.snapshot_id)),
        Datum::some(Datum::Long(m.sequence_number)),
        Datum::some(Datum::Long(m.sequence_number)),
        Datum::Record(vec![
            Datum::Int(0),
            Datum::String(m.data_uri.to_string()),
            Datum::String("PARQUET".into()),
            Datum::Record(vec![]),
            Datum::Long(to_i64(m.rows)?),
            Datum::Long(to_i64(m.bytes)?),
            Datum::none(),
            Datum::none(),
            Datum::none(),
        ]),
    ]);
    let meta = [
        ("schema", m.schema.json.to_string()),
        ("schema-id", m.schema.schema_id.to_string()),
        ("partition-spec", "[]".to_string()),
        ("partition-spec-id", m.spec_id.to_string()),
        ("format-version", "2".to_string()),
        ("content", "data".to_string()),
    ];
    Ok(write_ocf(
        &manifest_entry_schema(),
        &meta,
        &[entry],
        sync_marker(&format!("manifest:{}", m.uuid)),
    ))
}

fn build_manifest_list(m: &ManifestInput<'_>, manifest: &PutOutcome) -> Result<Vec<u8>> {
    let entry = Datum::Record(vec![
        Datum::String(manifest.uri.clone()),
        Datum::Long(to_i64(manifest.bytes)?),
        Datum::Int(m.spec_id),
        Datum::Int(0),
        Datum::Long(m.sequence_number),
        Datum::Long(m.sequence_number),
        Datum::Long(m.snapshot_id),
        Datum::Int(1),
        Datum::Int(0),
        Datum::Int(0),
        Datum::Long(to_i64(m.rows)?),
        Datum::Long(0),
        Datum::Long(0),
        Datum::none(),
        Datum::none(),
    ]);
    let meta = [
        ("snapshot-id", m.snapshot_id.to_string()),
        (
            "parent-snapshot-id",
            m.parent
                .map_or_else(|| "null".to_string(), |p| p.to_string()),
        ),
        ("sequence-number", m.sequence_number.to_string()),
        ("format-version", "2".to_string()),
    ];
    Ok(write_ocf(
        &manifest_file_schema(),
        &meta,
        &[entry],
        sync_marker(&format!("manifest-list:{}", m.uuid)),
    ))
}

enum TablePlan {
    /// Already committed under this `publish_id` with the same fingerprint.
    Replay(Box<RemoteTableCommit>),
    /// Needs an export, uploads and a CAS commit.
    Publish(Box<PublishPlan>),
}

struct PublishPlan {
    name: String,
    existing: Option<(LoadedTable, i32)>,
    schema: ResolvedSchema,
    columns: Vec<crate::schema::IcebergColumn>,
    /// Entry recorded by a previous uncertain attempt (its snapshot id is reused on a safe
    /// retry, and the reservation is conditional on it being unchanged on disk).
    pending: Option<PendingCommit>,
}

/// A commit about to be (or already) sent whose outcome may not be known yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingCommit {
    /// Table UUID the commit asserted.
    pub table_uuid: String,
    /// `main` snapshot the commit asserted (`None` for an empty table).
    pub expected_parent_snapshot_id: Option<i64>,
    /// Request fingerprint.
    pub fingerprint: String,
    /// Snapshot id the commit tried to add.
    pub intended_snapshot_id: i64,
}

/// Maximum size of a durable journal file (enforced on every read *and* write).
const MAX_JOURNAL_BYTES: u64 = 16 * 1024 * 1024;

/// How long a journal operation waits for the cross-process sidecar lock.
const JOURNAL_LOCK_TIMEOUT: Duration = Duration::from_secs(30);

type JournalEntries = BTreeMap<String, PendingCommit>;

#[derive(Debug)]
enum JournalStorage {
    /// Process-local map (explicitly ephemeral; tests only).
    Memory(JournalEntries),
    /// Owner-only JSON file guarded by a POSIX `flock` sidecar.
    Durable(PathBuf),
}

/// Record of commits that were sent but not (yet) confirmed, keyed by
/// `(publish_id, namespace.table)`. Cloning shares the same journal.
///
/// [`PublishJournal::open`] is the production journal: every operation takes the
/// cross-process [`OperationLock`] sidecar of the journal file (so independent handles and
/// independent processes serialize), reloads the file from disk under that lock, applies a
/// *conditional* change, and — when something changed — writes a bounded `0600` temp file,
/// `fsync`s it, renames it into place and `fsync`s the parent directory before returning.
///
/// [`PublishJournal::ephemeral_in_memory`] forgets everything when the process exits and
/// must only be used by ephemeral unit tests.
#[derive(Debug, Clone)]
pub struct PublishJournal {
    inner: Arc<Mutex<JournalStorage>>,
}

fn journal_key(publish_id: &str, qualified: &str) -> String {
    format!("{publish_id}\u{1f}{qualified}")
}

fn load_journal(path: &Path) -> Result<JournalEntries> {
    let f = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(_) => return Err(LakehouseError::Local("cannot open publish journal")),
    };
    let meta = f
        .metadata()
        .map_err(|_| LakehouseError::Local("cannot stat publish journal"))?;
    if !meta.is_file() || meta.len() > MAX_JOURNAL_BYTES {
        return Err(LakehouseError::Local(
            "publish journal is not a bounded regular file",
        ));
    }
    let mut text = String::new();
    f.take(MAX_JOURNAL_BYTES + 1)
        .read_to_string(&mut text)
        .map_err(|_| LakehouseError::Local("cannot read publish journal"))?;
    if text.len() as u64 > MAX_JOURNAL_BYTES {
        return Err(LakehouseError::Local(
            "publish journal is not a bounded regular file",
        ));
    }
    serde_json::from_str(&text).map_err(|_| LakehouseError::Local("publish journal is corrupt"))
}

fn store_journal(path: &Path, entries: &JournalEntries) -> Result<()> {
    let err = |_| LakehouseError::Local("cannot write publish journal");
    let bytes = serde_json::to_vec(entries)
        .map_err(|_| LakehouseError::Local("cannot encode publish journal"))?;
    if bytes.len() as u64 > MAX_JOURNAL_BYTES {
        return Err(LakehouseError::Local(
            "publish journal would exceed its size bound",
        ));
    }
    let dir = journal_dir(path);
    let mut tmp = tempfile::Builder::new()
        .prefix(".archway-publish-journal-")
        .permissions(fs::Permissions::from_mode(0o600))
        .tempfile_in(dir)
        .map_err(err)?;
    tmp.write_all(&bytes).map_err(err)?;
    tmp.as_file().sync_all().map_err(err)?;
    tmp.persist(path)
        .map_err(|_| LakehouseError::Local("cannot write publish journal"))?;
    sync_parent_dir(path)
}

fn journal_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// `fsync` the directory holding the journal so its last rename is durable.
fn sync_parent_dir(path: &Path) -> Result<()> {
    fs::File::open(journal_dir(path))
        .and_then(|d| d.sync_all())
        .map_err(|_| LakehouseError::Local("cannot sync publish journal directory"))
}

/// Re-establish the durability barrier for a journal already on disk: `fsync` the file and
/// its parent directory. A previous writer may have renamed it into place and then failed
/// before the directory `fsync`, so presence on disk alone proves nothing.
fn sync_existing_journal(path: &Path) -> Result<()> {
    fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .and_then(|f| f.sync_all())
        .map_err(|_| LakehouseError::Local("cannot sync publish journal"))?;
    sync_parent_dir(path)
}

/// What [`PublishJournal::transact`] must do after the closure ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Persist {
    /// Nothing changed.
    No,
    /// Write the entries (temp file, `fsync`, rename, directory `fsync`).
    Write,
    /// Nothing changed, but the on-disk state must be durable before returning.
    Sync,
}

impl PublishJournal {
    /// A process-local journal that is lost on exit. **Ephemeral unit tests only**: a
    /// restarted publisher cannot see uncertain commits recorded here.
    pub fn ephemeral_in_memory() -> Self {
        PublishJournal {
            inner: Arc::new(Mutex::new(JournalStorage::Memory(BTreeMap::new()))),
        }
    }

    /// The durable journal at `path` (created on first write; never follows symlinks).
    /// Validates the existing file under the sidecar lock before returning.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let journal = PublishJournal {
            inner: Arc::new(Mutex::new(JournalStorage::Durable(
                path.as_ref().to_path_buf(),
            ))),
        };
        journal.transact(|_| Ok(((), Persist::No)))?;
        Ok(journal)
    }

    /// Run `f` over the freshly loaded entries under the in-process mutex and (for a
    /// durable journal) the cross-process sidecar lock; persist or sync as `f` requests.
    fn transact<R>(
        &self,
        f: impl FnOnce(&mut JournalEntries) -> Result<(R, Persist)>,
    ) -> Result<R> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| LakehouseError::Local("publish journal lock poisoned"))?;
        match &mut *guard {
            JournalStorage::Memory(entries) => f(entries).map(|(r, _)| r),
            JournalStorage::Durable(path) => {
                let _flock = OperationLock::acquire_exclusive(path, JOURNAL_LOCK_TIMEOUT)
                    .map_err(|_| LakehouseError::Local("cannot lock publish journal"))?;
                let mut entries = load_journal(path)?;
                let (r, persist) = f(&mut entries)?;
                match persist {
                    Persist::No => {}
                    Persist::Write => store_journal(path, &entries)?,
                    Persist::Sync => sync_existing_journal(path)?,
                }
                Ok(r)
            }
        }
    }

    /// Pending entry for `(publish_id, qualified table)`, reloaded from disk under lock.
    pub fn get(&self, publish_id: &str, qualified: &str) -> Result<Option<PendingCommit>> {
        let key = journal_key(publish_id, qualified);
        self.transact(|e| Ok((e.get(&key).cloned(), Persist::No)))
    }

    /// Durably reserve `entry` for `(publish_id, qualified)` — only if the on-disk entry is
    /// still exactly `expected` (`None`: no entry). Any other state means another handle or
    /// process touched this attempt, so the reservation is refused.
    fn reserve(
        &self,
        publish_id: &str,
        qualified: &str,
        expected: Option<&PendingCommit>,
        entry: PendingCommit,
    ) -> Result<()> {
        let key = journal_key(publish_id, qualified);
        self.transact(|e| {
            let current = e.get(&key);
            if current != expected {
                if current.is_some_and(|c| c.fingerprint != entry.fingerprint) {
                    return Err(LakehouseError::InvalidConfig(
                        "publish_id has an uncertain commit with a different request fingerprint; refusing to re-commit",
                    ));
                }
                return Err(LakehouseError::CommitConflict {
                    table: qualified.to_string(),
                });
            }
            if current == Some(&entry) {
                // Already on disk, but an earlier attempt may have failed its directory
                // `fsync`: re-run the durability barrier before any commit is sent.
                return Ok(((), Persist::Sync));
            }
            e.insert(key.clone(), entry);
            Ok(((), Persist::Write))
        })
    }

    /// Remove the entry for `(publish_id, qualified)` only if it records exactly this
    /// confirmed attempt (table UUID, parent snapshot id, fingerprint and snapshot id).
    /// Returns whether it was removed.
    fn remove_matching(
        &self,
        publish_id: &str,
        qualified: &str,
        confirmed: &PendingCommit,
    ) -> Result<bool> {
        let key = journal_key(publish_id, qualified);
        self.transact(|e| {
            let matches = e.get(&key) == Some(confirmed);
            if matches {
                e.remove(&key);
            }
            Ok((matches, if matches { Persist::Write } else { Persist::No }))
        })
    }
}

/// Versioned tag of [`iceberg_request_fingerprint`].
pub const ICEBERG_REQUEST_FINGERPRINT_SCHEMA: &str = "archway.iceberg-request-fingerprint/1";

/// Versioned SHA-256 over canonical JSON identifying exactly what a request publishes:
/// connector, source schema selector, namespace, write mode, the pinned source digest and
/// every table's name, columns and row count. Recorded in every snapshot summary and in the
/// [`PublishJournal`], and compared before anything is uploaded.
pub fn iceberg_request_fingerprint(
    request: &DestinationPublishRequest,
    namespace: &[String],
    tables: &[SourceTable],
    source_sha256: &str,
) -> String {
    let mut sorted: Vec<&SourceTable> = tables.iter().collect();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    let doc = json!({
        "schema": ICEBERG_REQUEST_FINGERPRINT_SCHEMA,
        "connector_name": request.connector_name,
        "source_schema": request.source_schema,
        "namespace": namespace,
        "write_mode": request.write_mode,
        "source_sha256": source_sha256,
        "tables": sorted
            .iter()
            .map(|t| json!({
                "name": t.name,
                "columns": t
                    .columns
                    .iter()
                    .map(|c| json!([c.name, c.duckdb_type, c.nullable]))
                    .collect::<Vec<_>>(),
                "row_count": t.row_count,
            }))
            .collect::<Vec<_>>(),
    });
    sha256_hex(doc.to_string().as_bytes())
}

fn summary_str<'a>(summary: &'a Value, key: &str) -> Option<&'a str> {
    summary.get(key).and_then(Value::as_str)
}

fn is_sha256_hex(v: &str) -> bool {
    v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Publishes DuckDB tables to a remote Iceberg REST catalog + object store.
#[derive(Debug)]
pub struct RemoteIcebergPublisher {
    catalog: IcebergRestCatalog,
    store: ObjectStore,
    table_properties: Map<String, Value>,
    journal: PublishJournal,
}

impl RemoteIcebergPublisher {
    /// Publisher over a connected catalog, an object store rooted at the warehouse and the
    /// pending-commit `journal` used for uncertain-commit reconciliation.
    ///
    /// Restartable publishing requires a durable, destination-scoped
    /// [`PublishJournal::open`]; [`PublishJournal::ephemeral_in_memory`] is for ephemeral
    /// unit tests only.
    pub fn new(catalog: IcebergRestCatalog, store: ObjectStore, journal: PublishJournal) -> Self {
        RemoteIcebergPublisher {
            catalog,
            store,
            table_properties: Map::new(),
            journal,
        }
    }

    /// The pending-commit journal.
    pub fn journal(&self) -> &PublishJournal {
        &self.journal
    }

    /// Validate a catalog table (format v2, location under the warehouse, unpartitioned
    /// default spec) and return its default spec id.
    fn validate_table(&self, name: &str, t: &LoadedTable) -> Result<i32> {
        if t.format_version != 2 {
            return Err(LakehouseError::Unsupported(format!(
                "table {name} has format-version {}; only Iceberg v2 is supported",
                t.format_version
            )));
        }
        self.store.root().key_of_uri(&t.location)?;
        t.unpartitioned_spec_id(name)
    }

    /// Search the table's full snapshot history for `publish_id`.
    fn find_committed(
        &self,
        request: &DestinationPublishRequest,
        namespace: &[String],
        name: &str,
        table: &LoadedTable,
        fingerprint: &str,
    ) -> Result<Option<RemoteTableCommit>> {
        let mut matches = table.snapshots().filter(|s| {
            summary_str(&s["summary"], "archway.publish-id") == Some(&request.publish_id)
        });
        let Some(first) = matches.next() else {
            return Ok(None);
        };
        for s in std::iter::once(first).chain(matches) {
            if summary_str(&s["summary"], "archway.request-fingerprint") != Some(fingerprint) {
                return Err(LakehouseError::InvalidConfig(
                    "publish_id was already committed with a different request fingerprint; refusing to re-commit",
                ));
            }
        }
        let bad = |reason: &'static str| LakehouseError::InvalidResponse {
            operation: "catalog_load_table",
            reason,
        };
        let summary = &first["summary"];
        let num = |key: &str| -> Result<u64> {
            summary_str(summary, key)
                .and_then(|v| v.parse::<u64>().ok())
                .ok_or_else(|| bad("replayed snapshot summary lacks archway metrics"))
        };
        let checked_uri = |v: Option<&str>| -> Result<String> {
            let v = v.ok_or_else(|| bad("replayed snapshot lacks an object URI"))?;
            self.store.root().key_of_uri(v)?;
            Ok(v.to_string())
        };
        let checked_sha = |key: &str| -> Result<String> {
            summary_str(summary, key)
                .filter(|v| is_sha256_hex(v))
                .map(str::to_ascii_lowercase)
                .ok_or_else(|| bad("replayed snapshot summary lacks a checksum"))
        };
        let data_sha256 = checked_sha("archway.data-sha256")?;
        let manifest_sha256 = checked_sha("archway.manifest-sha256")?;
        let manifest_list_sha256 = checked_sha("archway.manifest-list-sha256")?;
        let chain_sha256 =
            sha256_hex(format!("{data_sha256}{manifest_sha256}{manifest_list_sha256}").as_bytes());
        Ok(Some(RemoteTableCommit {
            namespace: namespace.to_vec(),
            table: name.to_string(),
            table_uuid: table.table_uuid.clone(),
            created: false,
            replayed: true,
            schema_id: first["schema-id"]
                .as_i64()
                .ok_or_else(|| bad("replayed snapshot lacks schema-id"))?,
            schema_evolved: false,
            previous_snapshot_id: first.get("parent-snapshot-id").and_then(Value::as_i64),
            snapshot_id: first["snapshot-id"]
                .as_i64()
                .ok_or_else(|| bad("replayed snapshot lacks snapshot-id"))?,
            sequence_number: first["sequence-number"]
                .as_i64()
                .ok_or_else(|| bad("replayed snapshot lacks sequence-number"))?,
            rows: num("archway.rows-exported")?,
            data_file: checked_uri(summary_str(summary, "archway.data-file"))?,
            data_sha256,
            data_bytes: num("archway.data-bytes")?,
            manifest: checked_uri(summary_str(summary, "archway.manifest"))?,
            manifest_sha256,
            manifest_bytes: num("archway.manifest-bytes")?,
            manifest_list: checked_uri(first["manifest-list"].as_str())?,
            manifest_list_sha256,
            manifest_list_bytes: num("archway.manifest-list-bytes")?,
            chain_sha256,
            metadata_location: table.metadata_location.clone(),
        }))
    }

    /// Refuse to retry an uncertain commit whose planned parent is no longer `main` (or
    /// whose fingerprint or table UUID differs). Returns the pending entry to reuse.
    fn check_pending(
        &self,
        request: &DestinationPublishRequest,
        qualified: &str,
        table: Option<&LoadedTable>,
        fingerprint: &str,
    ) -> Result<Option<PendingCommit>> {
        let Some(pending) = self.journal.get(&request.publish_id, qualified)? else {
            return Ok(None);
        };
        if pending.fingerprint != fingerprint {
            return Err(LakehouseError::InvalidConfig(
                "publish_id has an uncertain commit with a different request fingerprint; refusing to re-commit",
            ));
        }
        match table {
            Some(t)
                if t.table_uuid == pending.table_uuid
                    && t.main_snapshot_id == pending.expected_parent_snapshot_id =>
            {
                Ok(Some(pending))
            }
            _ => Err(LakehouseError::CommitConflict {
                table: qualified.to_string(),
            }),
        }
    }

    /// A snapshot for this `publish_id` was found in history: any pending entry must
    /// describe exactly that snapshot (same table UUID, parent snapshot id, fingerprint and
    /// snapshot id).
    fn check_replay_pending(
        &self,
        request: &DestinationPublishRequest,
        qualified: &str,
        done: &RemoteTableCommit,
        fingerprint: &str,
    ) -> Result<()> {
        let Some(pending) = self.journal.get(&request.publish_id, qualified)? else {
            return Ok(());
        };
        if pending.fingerprint != fingerprint {
            return Err(LakehouseError::InvalidConfig(
                "publish_id has an uncertain commit with a different request fingerprint; refusing to re-commit",
            ));
        }
        if pending.table_uuid != done.table_uuid
            || pending.expected_parent_snapshot_id != done.previous_snapshot_id
            || pending.intended_snapshot_id != done.snapshot_id
        {
            return Err(LakehouseError::CommitConflict {
                table: qualified.to_string(),
            });
        }
        Ok(())
    }

    /// Catalog client.
    pub fn catalog(&self) -> &IcebergRestCatalog {
        &self.catalog
    }

    /// Object store.
    pub fn store(&self) -> &ObjectStore {
        &self.store
    }

    /// Publish into namespace `[connector_name]`.
    pub fn publish(
        &self,
        request: &DestinationPublishRequest,
    ) -> Result<RemoteIcebergPublishReceipt> {
        self.publish_to(request, std::slice::from_ref(&request.connector_name))
    }

    /// Publish into `namespace`.
    pub fn publish_to(
        &self,
        request: &DestinationPublishRequest,
        namespace: &[String],
    ) -> Result<RemoteIcebergPublishReceipt> {
        let started = Instant::now();
        if !is_safe_identifier(&request.connector_name)
            || !is_safe_identifier(&request.source_schema)
        {
            return Err(LakehouseError::InvalidConfig(
                "connector_name and source_schema must be ASCII SQL identifiers",
            ));
        }
        if !is_valid_publish_id(&request.publish_id) {
            return Err(LakehouseError::InvalidConfig(
                "publish_id must match [A-Za-z0-9_-]{1,64}",
            ));
        }
        if request.write_mode != WriteMode::Replace {
            return Err(LakehouseError::Unsupported(
                "remote Iceberg publishes support write_mode=replace only".into(),
            ));
        }
        if namespace.is_empty() {
            return Err(LakehouseError::InvalidConfig("namespace must not be empty"));
        }
        for level in namespace {
            validate_identifier(level)?;
        }

        let pinned = PinnedSource::capture(&request.source_duckdb)?;
        let sources = inspect_source(
            pinned.path(),
            &request.source_schema,
            request.tables.as_deref(),
        )?;
        for t in &sources {
            validate_identifier(&t.name)?;
        }

        let fingerprint =
            iceberg_request_fingerprint(request, namespace, &sources, pinned.sha256());

        // Plan: reconcile history and resolve every schema before any export or upload.
        let mut plans = Vec::with_capacity(sources.len());
        for t in &sources {
            let qualified = format!("{}.{}", namespace.join("."), t.name);
            let columns = map_table(t)?;
            let existing = self.catalog.load_table(namespace, &t.name)?;
            let existing = match existing {
                Some(e) => {
                    let spec_id = self.validate_table(&t.name, &e)?;
                    if let Some(done) =
                        self.find_committed(request, namespace, &t.name, &e, &fingerprint)?
                    {
                        self.check_replay_pending(request, &qualified, &done, &fingerprint)?;
                        plans.push(TablePlan::Replay(Box::new(done)));
                        continue;
                    }
                    Some((e, spec_id))
                }
                None => None,
            };
            let pending = self.check_pending(
                request,
                &qualified,
                existing.as_ref().map(|(e, _)| e),
                &fingerprint,
            )?;
            let schema = resolve(&t.name, existing.as_ref().map(|(e, _)| e), &columns)?;
            plans.push(TablePlan::Publish(Box::new(PublishPlan {
                name: t.name.clone(),
                existing,
                schema,
                columns,
                pending,
            })));
        }

        let ns_outcome = self.catalog.ensure_namespace(namespace)?;
        let staging_root = fs::canonicalize(std::env::temp_dir())
            .map_err(|_| LakehouseError::Local("cannot resolve temp directory"))?;
        let staging = tempfile::Builder::new()
            .prefix(".archway-lakehouse-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(&staging_root)
            .map_err(|_| LakehouseError::Local("cannot create staging directory"))?;
        let exporter = Exporter::open(pinned.path(), staging.path())?;

        let mut receipt = RemoteIcebergPublishReceipt {
            schema: DESTINATION_PUBLISH_SCHEMA.into(),
            destination_kind: "iceberg".into(),
            destination_capabilities: remote_iceberg_capabilities(),
            connector_name: request.connector_name.clone(),
            publish_id: request.publish_id.clone(),
            catalog_uri: self.catalog.base_uri(),
            warehouse: self.store.root().root(),
            namespace: namespace.to_vec(),
            namespace_outcome: match ns_outcome {
                NamespaceOutcome::Existing => "existing",
                NamespaceOutcome::Created => "created",
                NamespaceOutcome::CreatedConcurrently => "created_concurrently",
            }
            .into(),
            source_sha256: pinned.sha256().to_string(),
            tables_published: Vec::new(),
            rows_exported: 0,
            bytes_written: 0,
            wall_ms: 0,
            checksums: BTreeMap::new(),
            tables: Vec::new(),
            replayed: false,
            request_fingerprint: fingerprint.clone(),
            warnings: Vec::new(),
        };

        for plan in plans {
            let commit = match plan {
                TablePlan::Replay(done) => {
                    // Verified in catalog history: clear only the matching pending attempt.
                    self.journal.remove_matching(
                        &request.publish_id,
                        &format!("{}.{}", namespace.join("."), done.table),
                        &PendingCommit {
                            table_uuid: done.table_uuid.clone(),
                            expected_parent_snapshot_id: done.previous_snapshot_id,
                            fingerprint: fingerprint.clone(),
                            intended_snapshot_id: done.snapshot_id,
                        },
                    )?;
                    *done
                }
                TablePlan::Publish(plan) => {
                    self.publish_table(request, namespace, *plan, &exporter, &fingerprint)?
                }
            };
            receipt.tables_published.push(commit.table.clone());
            receipt.rows_exported += commit.rows;
            for (uri, sha) in [
                (&commit.data_file, &commit.data_sha256),
                (&commit.manifest, &commit.manifest_sha256),
                (&commit.manifest_list, &commit.manifest_list_sha256),
            ] {
                receipt.checksums.insert(uri.clone(), sha.clone());
            }
            receipt.tables.push(commit);
        }
        receipt.bytes_written = receipt
            .tables
            .iter()
            .map(|t| t.data_bytes + t.manifest_bytes + t.manifest_list_bytes)
            .sum();
        receipt.replayed = !receipt.tables.is_empty() && receipt.tables.iter().all(|t| t.replayed);
        receipt.wall_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(receipt)
    }

    fn publish_table(
        &self,
        request: &DestinationPublishRequest,
        namespace: &[String],
        plan: PublishPlan,
        exporter: &Exporter,
        fingerprint: &str,
    ) -> Result<RemoteTableCommit> {
        let qualified = format!("{}.{}", namespace.join("."), plan.name);
        let (table, spec_id, schema, created) = match plan.existing {
            Some((t, spec_id)) => (t, spec_id, plan.schema, false),
            None => {
                let rel = format!("{}/{}", namespace.join("/"), plan.name);
                let location = self.store.root().uri_for_key(&self.store.root().key(&rel)?);
                let mut props = self.table_properties.clone();
                props.insert("write.format.default".into(), "parquet".into());
                props.insert("write.parquet.compression-codec".into(), "zstd".into());
                let t = self.catalog.create_table(
                    namespace,
                    &plan.name,
                    &plan.schema.json,
                    Some(&location),
                    &props,
                )?;
                // Same validation as a loaded table, before anything is exported or uploaded.
                let spec_id = self.validate_table(&plan.name, &t)?;
                // The catalog may reassign field ids: resolve against what it stored (any
                // difference is committed as a schema update below, never skipped).
                let s = resolve(&plan.name, Some(&t), &plan.columns)?;
                (t, spec_id, s, true)
            }
        };
        let table_key = self.store.root().key_of_uri(&table.location)?;
        let previous = table.main_snapshot_id;
        let snapshot_id = plan
            .pending
            .as_ref()
            .map(|p| p.intended_snapshot_id)
            .unwrap_or_else(|| new_snapshot_id(&format!("{}:{qualified}", request.publish_id)));
        let sequence_number = table.last_sequence_number + 1;
        let uuid = new_uuid(&format!("{}:{qualified}:{snapshot_id}", request.publish_id));

        let exported = exporter.export(
            &request.source_schema,
            &plan.name,
            &schema.fields,
            &format!("{}-{snapshot_id}", plan.name),
        )?;
        let data_key = format!("{table_key}/data/{snapshot_id}-{uuid}.parquet");
        let data = self.store.put_if_absent(&data_key, &exported.bytes)?;

        let input = ManifestInput {
            spec_id,
            snapshot_id,
            parent: previous,
            sequence_number,
            schema: &schema,
            data_uri: &data.uri,
            rows: exported.rows,
            bytes: data.bytes,
            uuid: &uuid,
        };
        let manifest_body = build_manifest(&input)?;
        let manifest = self.store.put_if_absent(
            &format!("{table_key}/metadata/{uuid}-m0.avro"),
            &manifest_body,
        )?;
        let list_body = build_manifest_list(&input, &manifest)?;
        let list = self.store.put_if_absent(
            &format!("{table_key}/metadata/snap-{snapshot_id}-1-{uuid}.avro"),
            &list_body,
        )?;

        let mut requirements = vec![
            assert_table_uuid(&table.table_uuid),
            assert_ref_snapshot_id("main", previous),
            assert_current_schema_id(table.current_schema_id),
            assert_default_spec_id(spec_id),
        ];
        let mut updates = Vec::new();
        if schema.changed {
            requirements.push(json!({"type": "assert-last-assigned-field-id", "last-assigned-field-id": table.last_column_id}));
            updates.push(json!({"action": "add-schema", "schema": schema.json, "last-column-id": schema.last_column_id}));
            updates.push(json!({"action": "set-current-schema", "schema-id": -1}));
        }
        let rows = exported.rows.to_string();
        let size = data.bytes.to_string();
        let bytes_written = data.bytes + manifest.bytes + list.bytes;
        let mut snapshot = json!({
            "snapshot-id": snapshot_id,
            "sequence-number": sequence_number,
            "timestamp-ms": chrono::Utc::now().timestamp_millis(),
            "manifest-list": list.uri,
            "schema-id": schema.schema_id,
            "summary": {
                "operation": "overwrite",
                "added-data-files": "1",
                "added-records": rows,
                "added-files-size": size,
                "total-data-files": "1",
                "total-records": rows,
                "total-files-size": size,
                "total-delete-files": "0",
                "total-position-deletes": "0",
                "total-equality-deletes": "0",
                "archway.publish-id": request.publish_id,
                "archway.connector": request.connector_name,
                "archway.request-fingerprint": fingerprint,
                "archway.rows-exported": rows,
                "archway.bytes-written": bytes_written.to_string(),
                "archway.data-file": data.uri,
                "archway.data-sha256": data.sha256,
                "archway.data-bytes": size,
                "archway.manifest": manifest.uri,
                "archway.manifest-sha256": manifest.sha256,
                "archway.manifest-bytes": manifest.bytes.to_string(),
                "archway.manifest-list-sha256": list.sha256,
                "archway.manifest-list-bytes": list.bytes.to_string(),
            }
        });
        if let Some(p) = previous {
            snapshot["parent-snapshot-id"] = json!(p);
        }
        updates.push(json!({"action": "add-snapshot", "snapshot": snapshot}));
        updates.push(json!({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snapshot_id}));

        // Durably journal the attempt *before* sending it (conditional on the entry this
        // plan saw), so an uncertain outcome can never be retried on top of a different head.
        let intent = PendingCommit {
            table_uuid: table.table_uuid.clone(),
            expected_parent_snapshot_id: previous,
            fingerprint: fingerprint.to_string(),
            intended_snapshot_id: snapshot_id,
        };
        self.journal.reserve(
            &request.publish_id,
            &qualified,
            plan.pending.as_ref(),
            intent.clone(),
        )?;
        // Any failure — including a `409` — keeps the pending intent: a refusal of *this*
        // POST proves nothing about an earlier unknown one, and keeping the original parent
        // blocks every later retry of this `publish_id` once `main` has moved.
        let committed =
            self.catalog
                .commit_table(namespace, &plan.name, &requirements, &updates)?;
        if committed.main_snapshot_id != Some(snapshot_id)
            || committed.table_uuid != table.table_uuid
        {
            return Err(LakehouseError::CommitStateUnknown { table: qualified });
        }
        self.journal
            .remove_matching(&request.publish_id, &qualified, &intent)?;
        let chain =
            sha256_hex(format!("{}{}{}", data.sha256, manifest.sha256, list.sha256).as_bytes());
        Ok(RemoteTableCommit {
            namespace: namespace.to_vec(),
            table: plan.name,
            table_uuid: table.table_uuid,
            created,
            replayed: false,
            schema_id: schema.schema_id,
            schema_evolved: schema.changed && !created,
            previous_snapshot_id: previous,
            snapshot_id,
            sequence_number,
            rows: exported.rows,
            data_file: data.uri,
            data_sha256: data.sha256,
            data_bytes: data.bytes,
            manifest: manifest.uri,
            manifest_sha256: manifest.sha256,
            manifest_bytes: manifest.bytes,
            manifest_list: list.uri,
            manifest_list_sha256: list.sha256,
            manifest_list_bytes: list.bytes,
            chain_sha256: chain,
            metadata_location: committed.metadata_location,
        })
    }
}

/// Credential document stored (as JSON) in the destination's `credential_env` variable.
#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteIcebergCredentials {
    /// Catalog OAuth2 bearer token.
    #[serde(default)]
    pub catalog_token: Option<String>,
    /// Catalog `warehouse` identifier for `/v1/config` (defaults to the spec warehouse).
    #[serde(default)]
    pub catalog_warehouse: Option<String>,
    /// S3 access key id.
    #[serde(default)]
    pub s3_access_key_id: Option<String>,
    /// S3 secret access key.
    #[serde(default)]
    pub s3_secret_access_key: Option<String>,
    /// S3 session token.
    #[serde(default)]
    pub s3_session_token: Option<String>,
    /// S3 region (default `us-east-1`; `auto` for R2).
    #[serde(default)]
    pub s3_region: Option<String>,
    /// S3 endpoint (default AWS regional endpoint).
    #[serde(default)]
    pub s3_endpoint: Option<String>,
    /// `path` or `virtual` (default: virtual for AWS, path for custom endpoints).
    #[serde(default)]
    pub s3_addressing: Option<String>,
    /// GCS OAuth2 access token.
    #[serde(default)]
    pub gcs_token: Option<String>,
    /// GCS endpoint (default `https://storage.googleapis.com`).
    #[serde(default)]
    pub gcs_endpoint: Option<String>,
}

impl std::fmt::Debug for RemoteIcebergCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RemoteIcebergCredentials([REDACTED])")
    }
}

impl RemoteIcebergCredentials {
    /// Every secret value (for defence-in-depth scrubbing).
    pub fn secret_values(&self) -> Vec<String> {
        [
            &self.catalog_token,
            &self.s3_secret_access_key,
            &self.s3_session_token,
            &self.gcs_token,
        ]
        .into_iter()
        .flatten()
        .filter(|s| !s.is_empty())
        .cloned()
        .collect()
    }
}

/// [`DestinationBackend`] adapter routing `DestinationSpec::Iceberg` with an `https://`
/// catalog and an `s3://` / `gs://` warehouse through [`RemoteIcebergPublisher`].
///
/// Construction and `preflight` validate everything offline; `publish` connects to the
/// catalog (network) and runs the publisher. Uses a blocking HTTP client: call it from a
/// plain thread or `spawn_blocking`, never directly on an async runtime worker.
pub struct RemoteIcebergBackend {
    catalog: CatalogConfig,
    store: ObjectStore,
    secrets: Vec<String>,
    journal: PublishJournal,
}

impl std::fmt::Debug for RemoteIcebergBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteIcebergBackend")
            .field("warehouse", &self.store.root().root())
            .finish()
    }
}

fn cfg_err(e: LakehouseError) -> DestinationError {
    e.into_destination_error("")
}

impl RemoteIcebergBackend {
    /// Backend from explicit parts. `journal` is shared by every publish made through
    /// this backend; pass a durable, destination-scoped [`PublishJournal::open`] for
    /// restartable publishing.
    pub fn new(catalog: CatalogConfig, store: ObjectStore, journal: PublishJournal) -> Self {
        let mut secrets = Vec::new();
        if let Some(t) = &catalog.token {
            secrets.push(t.expose().to_string());
        }
        RemoteIcebergBackend {
            catalog,
            store,
            secrets,
            journal,
        }
    }

    /// Whether `spec` targets a remote catalog this backend serves (`https://` catalog
    /// URI, or loopback `http://` under the test flag, and an `s3://` / `gs://` warehouse).
    pub fn handles(spec: &DestinationSpec) -> bool {
        matches!(spec, DestinationSpec::Iceberg { catalog_uri, warehouse, .. }
            if archway_data_destinations::is_rest_catalog_uri(catalog_uri)
                && (warehouse.starts_with("s3://") || warehouse.starts_with("gs://")))
    }

    /// Build from a manifest spec, a scoped environment map (never the process env) and
    /// the pending-commit `journal` (durable [`PublishJournal::open`] in production).
    pub fn from_spec(
        spec: &DestinationSpec,
        env: &BTreeMap<String, String>,
        http: HttpOptions,
        journal: PublishJournal,
    ) -> Result<Self, DestinationError> {
        let DestinationSpec::Iceberg {
            catalog_uri,
            warehouse,
            credential_env,
        } = spec
        else {
            return Err(DestinationError::InvalidConfig(
                "remote Iceberg backend requires an iceberg destination".into(),
            ));
        };
        let raw = env
            .get(credential_env)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| DestinationError::MissingEnv(credential_env.clone()))?;
        let creds: RemoteIcebergCredentials = serde_json::from_str(raw).map_err(|_| {
            DestinationError::InvalidConfig(format!(
                "environment variable {credential_env} is not a valid remote Iceberg credential document"
            ))
        })?;
        let secrets = creds.secret_values();
        let scrub = |e: DestinationError| e.scrub(&secrets);
        let root = StorageUri::parse(warehouse)
            .map_err(cfg_err)
            .map_err(scrub)?;
        let store = match root.scheme {
            StoreScheme::S3 => {
                let (Some(ak), Some(sk)) = (&creds.s3_access_key_id, &creds.s3_secret_access_key)
                else {
                    return Err(DestinationError::InvalidConfig(format!(
                        "{credential_env} lacks s3_access_key_id / s3_secret_access_key"
                    )));
                };
                let mut c = Credentials::new(ak.clone(), SecretString::new(sk.clone()));
                if let Some(t) = &creds.s3_session_token {
                    c = c.with_session_token(SecretString::new(t.clone()));
                }
                let region = creds
                    .s3_region
                    .clone()
                    .unwrap_or_else(|| "us-east-1".into());
                let mut cfg = match &creds.s3_endpoint {
                    Some(ep) => S3Config::custom(ep.clone(), region, c),
                    None => S3Config::aws(region, c),
                };
                match creds.s3_addressing.as_deref() {
                    None => {}
                    Some("path") => cfg.addressing = S3Addressing::PathStyle,
                    Some("virtual") => cfg.addressing = S3Addressing::VirtualHosted,
                    Some(_) => {
                        return Err(DestinationError::InvalidConfig(
                            "s3_addressing must be 'path' or 'virtual'".into(),
                        ));
                    }
                }
                ObjectStore::s3(warehouse, cfg, http)
            }
            StoreScheme::Gcs => {
                let Some(token) = &creds.gcs_token else {
                    return Err(DestinationError::InvalidConfig(format!(
                        "{credential_env} lacks gcs_token"
                    )));
                };
                let mut cfg = GcsConfig::new(SecretString::new(token.clone()));
                if let Some(ep) = &creds.gcs_endpoint {
                    cfg = cfg.with_endpoint(ep.clone());
                }
                ObjectStore::gcs(warehouse, cfg, http)
            }
        }
        .map_err(cfg_err)
        .map_err(scrub)?;
        crate::location::validate_endpoint(catalog_uri, http.allow_insecure_loopback_for_tests)
            .map_err(cfg_err)
            .map_err(scrub)?;
        Ok(RemoteIcebergBackend {
            catalog: CatalogConfig {
                uri: catalog_uri.clone(),
                warehouse: Some(
                    creds
                        .catalog_warehouse
                        .clone()
                        .unwrap_or_else(|| warehouse.clone()),
                ),
                token: creds.catalog_token.clone().map(SecretString::new),
                http,
            },
            store,
            secrets,
            journal,
        })
    }
}

impl DestinationBackend for RemoteIcebergBackend {
    fn kind(&self) -> &'static str {
        "iceberg"
    }

    fn capability(&self) -> DestinationCapability {
        DestinationCapability::ActiveWithTransport
    }

    fn preflight(&self) -> Result<(), DestinationError> {
        crate::location::validate_endpoint(
            &self.catalog.uri,
            self.catalog.http.allow_insecure_loopback_for_tests,
        )
        .map(|_| ())
        .map_err(cfg_err)
        .map_err(|e| e.scrub(&self.secrets))
    }

    fn publish(
        &mut self,
        request: &DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt, DestinationError> {
        let run = || -> Result<RemoteIcebergPublishReceipt> {
            let catalog = IcebergRestCatalog::connect(self.catalog.clone())?;
            RemoteIcebergPublisher::new(catalog, self.store.clone(), self.journal.clone())
                .publish(request)
        };
        run().map(|r| r.to_destination_receipt()).map_err(|e| {
            e.into_destination_error(&request.publish_id)
                .scrub(&self.secrets)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(snapshot: i64, parent: Option<i64>) -> PendingCommit {
        PendingCommit {
            table_uuid: "uuid-1".into(),
            expected_parent_snapshot_id: parent,
            fingerprint: "fp".into(),
            intended_snapshot_id: snapshot,
        }
    }

    #[test]
    fn reservation_and_removal_are_conditional() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let j = PublishJournal::open(&path).unwrap();
        let e1 = entry(11, Some(1));
        j.reserve("A", "ns.t", None, e1.clone()).unwrap();
        // Idempotent re-reservation of the identical attempt.
        j.reserve("A", "ns.t", Some(&e1), e1.clone()).unwrap();
        // A different attempt can neither overwrite nor be reserved over a missing prior.
        assert!(matches!(
            j.reserve("A", "ns.t", None, entry(12, Some(2))),
            Err(LakehouseError::CommitConflict { .. })
        ));
        let other_fp = PendingCommit {
            fingerprint: "other".into(),
            ..entry(13, Some(1))
        };
        assert!(matches!(
            j.reserve("A", "ns.t", None, other_fp),
            Err(LakehouseError::InvalidConfig(_))
        ));
        assert!(matches!(
            j.reserve("B", "ns.t", Some(&e1), e1.clone()),
            Err(LakehouseError::CommitConflict { .. })
        ));
        // Removal only for the exact attempt.
        assert!(!j.remove_matching("A", "ns.t", &entry(99, Some(1))).unwrap());
        assert!(!j.remove_matching("A", "ns.t", &entry(11, None)).unwrap());
        assert!(!j.remove_matching("A", "ns.t", &entry(11, Some(2))).unwrap());
        let other_uuid = PendingCommit {
            table_uuid: "uuid-2".into(),
            ..e1.clone()
        };
        assert!(!j.remove_matching("A", "ns.t", &other_uuid).unwrap());
        let other_fp = PendingCommit {
            fingerprint: "fp2".into(),
            ..e1.clone()
        };
        assert!(!j.remove_matching("A", "ns.t", &other_fp).unwrap());
        assert_eq!(j.get("A", "ns.t").unwrap(), Some(e1.clone()));
        assert!(j.remove_matching("A", "ns.t", &e1).unwrap());
        assert!(j.get("A", "ns.t").unwrap().is_none());
        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn independent_handles_and_threads_serialize_through_the_file_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let threads: Vec<_> = (0..8)
            .map(|i| {
                let path = path.clone();
                std::thread::spawn(move || {
                    // A distinct handle per thread: no shared in-process mutex.
                    let j = PublishJournal::open(&path).unwrap();
                    for k in 0..10 {
                        let id = i * 100 + k;
                        j.reserve(&format!("p{id}"), "ns.t", None, entry(id, None))
                            .unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let j = PublishJournal::open(&path).unwrap();
        for i in 0..8 {
            for k in 0..10 {
                let id = i * 100 + k;
                assert_eq!(
                    j.get(&format!("p{id}"), "ns.t").unwrap(),
                    Some(entry(id, None))
                );
            }
        }
    }

    #[test]
    fn size_bound_is_enforced_on_write_and_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.json");
        let j = PublishJournal::open(&path).unwrap();
        let huge = PendingCommit {
            table_uuid: "x".repeat(MAX_JOURNAL_BYTES as usize),
            ..entry(1, None)
        };
        assert!(matches!(
            j.reserve("A", "ns.t", None, huge),
            Err(LakehouseError::Local(_))
        ));
        assert!(j.get("A", "ns.t").unwrap().is_none());
        fs::write(&path, vec![b' '; MAX_JOURNAL_BYTES as usize + 1]).unwrap();
        assert!(matches!(
            PublishJournal::open(&path),
            Err(LakehouseError::Local(_))
        ));
    }

    #[test]
    fn fingerprint_covers_source_schema_and_is_versioned() {
        let req = |schema: &str| {
            let mut r = DestinationPublishRequest::new("shop", "/nonexistent.duckdb");
            r.source_schema = schema.into();
            r
        };
        let tables = vec![SourceTable {
            name: "orders".into(),
            columns: vec![],
            row_count: 1,
        }];
        let ns = vec!["shop".to_string()];
        let a = iceberg_request_fingerprint(&req("main"), &ns, &tables, "abc");
        let b = iceberg_request_fingerprint(&req("other"), &ns, &tables, "abc");
        assert_ne!(a, b);
        assert_eq!(
            a,
            iceberg_request_fingerprint(&req("main"), &ns, &tables, "abc")
        );
        assert_ne!(
            a,
            iceberg_request_fingerprint(&req("main"), &ns, &tables, "abd")
        );
        assert!(is_sha256_hex(&a));
    }

    fn table_commit(replayed: bool) -> RemoteTableCommit {
        RemoteTableCommit {
            namespace: vec!["shop".into()],
            table: "orders".into(),
            table_uuid: "uuid-1".into(),
            created: !replayed,
            replayed,
            schema_id: 0,
            schema_evolved: false,
            previous_snapshot_id: None,
            snapshot_id: 7_001,
            sequence_number: 1,
            rows: 2,
            data_file: "s3://lake/shop/orders/data/7001.parquet".into(),
            data_sha256: "a".repeat(64),
            data_bytes: 10,
            manifest: "s3://lake/shop/orders/metadata/m0.avro".into(),
            manifest_sha256: "b".repeat(64),
            manifest_bytes: 20,
            manifest_list: "s3://lake/shop/orders/metadata/snap-7001.avro".into(),
            manifest_list_sha256: "c".repeat(64),
            manifest_list_bytes: 30,
            chain_sha256: "d".repeat(64),
            metadata_location: None,
        }
    }

    #[test]
    fn a_catalog_scheme_in_any_case_routes_to_the_remote_backend() {
        let env = BTreeMap::from([(
            "ARCHWAY_ICEBERG_CREDENTIALS".to_string(),
            serde_json::json!({
                "s3_access_key_id": "synthetic-access-key",
                "s3_secret_access_key": "synthetic-secret-key",
            })
            .to_string(),
        )]);
        let http = HttpOptions {
            allow_insecure_loopback_for_tests: true,
            ..HttpOptions::default()
        };
        for catalog_uri in [
            "https://catalog.example.com/api",
            "HTTPS://catalog.example.com/api",
            "HttpS://catalog.example.com/api",
            "http://127.0.0.1:8181",
            "HTTP://127.0.0.1:8181",
        ] {
            let spec = DestinationSpec::Iceberg {
                catalog_uri: catalog_uri.into(),
                warehouse: "s3://lake/warehouse".into(),
                credential_env: "ARCHWAY_ICEBERG_CREDENTIALS".into(),
            };
            assert!(RemoteIcebergBackend::handles(&spec), "{catalog_uri}");
            assert_eq!(
                archway_data_destinations::capabilities_for_spec(&spec),
                remote_iceberg_capabilities(),
                "{catalog_uri}"
            );
            let backend = RemoteIcebergBackend::from_spec(
                &spec,
                &env,
                http,
                PublishJournal::ephemeral_in_memory(),
            )
            .unwrap();
            backend.preflight().unwrap();
        }
        // The local filesystem catalog and a non-object-store warehouse stay out.
        for (catalog_uri, warehouse) in [
            ("file:///synthetic/warehouse", "/synthetic/warehouse"),
            ("", "/synthetic/warehouse"),
            ("HTTPS://catalog.example.com/api", "/synthetic/warehouse"),
        ] {
            let spec = DestinationSpec::Iceberg {
                catalog_uri: catalog_uri.into(),
                warehouse: warehouse.into(),
                credential_env: "ARCHWAY_ICEBERG_CREDENTIALS".into(),
            };
            assert!(!RemoteIcebergBackend::handles(&spec), "{catalog_uri}");
        }
    }

    #[test]
    fn remote_receipts_carry_rest_catalog_capabilities_on_publish_and_replay() {
        let remote = remote_iceberg_capabilities();
        assert_eq!(remote.atomicity_scope, "per_table_rest_commit_with_journal");
        assert_ne!(
            remote,
            archway_data_destinations::capabilities_for_kind("iceberg")
        );
        for replayed in [false, true] {
            let receipt = RemoteIcebergPublishReceipt {
                schema: DESTINATION_PUBLISH_SCHEMA.into(),
                destination_kind: "iceberg".into(),
                destination_capabilities: remote_iceberg_capabilities(),
                connector_name: "shop".into(),
                publish_id: "run-1".into(),
                catalog_uri: "https://catalog.example.invalid/api".into(),
                warehouse: "s3://lake".into(),
                namespace: vec!["shop".into()],
                namespace_outcome: "existing".into(),
                source_sha256: "e".repeat(64),
                tables_published: vec!["orders".into()],
                rows_exported: 2,
                bytes_written: 60,
                wall_ms: 1,
                checksums: BTreeMap::new(),
                tables: vec![table_commit(replayed)],
                replayed,
                request_fingerprint: "f".repeat(64),
                warnings: Vec::new(),
            };
            let mut json = serde_json::to_value(&receipt).unwrap();
            assert_eq!(
                json["destination_capabilities"],
                serde_json::to_value(&remote).unwrap()
            );

            // A receipt stored before capabilities were recorded reads back with them,
            // and a stored value cannot replace them.
            json.as_object_mut()
                .unwrap()
                .remove("destination_capabilities");
            let legacy: RemoteIcebergPublishReceipt = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(legacy, receipt);
            json["destination_capabilities"] =
                serde_json::json!({"atomicity_scope": "fully_atomic"});
            let foreign: RemoteIcebergPublishReceipt = serde_json::from_value(json).unwrap();
            assert_eq!(foreign, receipt);

            let shared = legacy.to_destination_receipt();
            assert_eq!(shared.replayed, replayed);
            assert_eq!(shared.destination_capabilities, Some(remote.clone()));
            let shared = serde_json::to_value(&shared).unwrap();
            assert_eq!(
                shared["destination_capabilities"],
                serde_json::json!({
                    "atomicity_scope": "per_table_rest_commit_with_journal",
                    "visible_steps": ["namespace_created_if_missing",
                        "empty_table_created_if_missing", "parquet_and_manifest_upload_per_table",
                        "durable_journal_entry_per_table", "rest_catalog_commit_per_table"],
                    "recovery_mode": "journal_and_snapshot_history_reconciliation",
                    "supports_idempotent_retry": true, "supports_compat_views": false,
                })
            );
            // The shared receipt keeps them through a journal.
            let journaled: DestinationPublishReceipt = serde_json::from_value(shared).unwrap();
            assert_eq!(journaled.destination_capabilities, Some(remote.clone()));
        }
    }
}
