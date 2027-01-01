//! Native (`rest_source` / `sql_source`) loads and complete-generation promotion.
//!
//! A `rest_source` never writes its production raw DuckDB in place. Each sync or
//! backfill run copies the current generation into a sibling
//! `<stem>.staging.<run_id>.duckdb` (`0600`, symlink-checked), extracts into that copy,
//! checkpoints and closes it, and only a complete load is renamed over the production
//! file (then the parent directory is fsynced and the new generation is recorded in the
//! ledger). A truncated or failed load is discarded, so every production reader keeps
//! seeing the previous complete generation byte for byte. The one exception is a run
//! that leaves an unfinished durable fan-out worklist: its staged copy is kept as a
//! private resume checkpoint (`<stem>.resume.duckdb`) that the next sync continues from,
//! but only while the production file is still the generation it was copied from.
//!
//! `sync --allow-truncated` loads into an isolated preview directory instead and never
//! touches the production file, the ledger or any publish target.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::Read;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use archway_data_core::{OperationLock, read_regular_file_bounded, refuse_symlink_components};
use archway_data_ledger::{BackfillBinding, RawGeneration, SyncLedger};
use archway_data_manifest::{ConnectorSpec, StoreManifest, connector_db_path};
use archway_data_ops::NativeSpec;
use archway_data_rest::{
    BackfillInterval, ExecutionOptions, LoadOutcome, RestSourceExecutor, RestSourceSpec,
};
use chrono::Utc;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::runtime::Handle;

pub(crate) struct NativeLoad {
    pub rows: u64,
    pub wall_ms: u64,
    pub truncated: bool,
    pub outcome: LoadOutcome,
    /// Set for a preview load: the isolated database it wrote.
    pub preview_path: Option<PathBuf>,
}

/// Where a sync writes.
pub(crate) enum Target<'p> {
    /// Stage, then promote only a complete load over the production raw database.
    Production,
    /// Write an isolated copy under this preview root (`<root>/<connector>/`).
    Preview(&'p Path),
}

/// Bounded read of a source spec for its digest (the same cap as `NativeSpec::load`).
const MAX_SPEC_BYTES: usize = 256 * 1024;

/// SHA-256 of the connector's source spec file, or of nothing when it has none.
pub(crate) fn spec_sha256(connector: &ConnectorSpec) -> Result<String, String> {
    let bytes = match &connector.spec_path {
        Some(path) => read_regular_file_bounded(path, MAX_SPEC_BYTES)
            .map_err(|_| "cannot read source spec")?,
        None => Vec::new(),
    };
    Ok(format!("{:x}", Sha256::digest(&bytes)))
}

/// The binding backfill chunk completions are recorded under.
pub(crate) fn backfill_binding(connector: &ConnectorSpec) -> Result<BackfillBinding, String> {
    Ok(BackfillBinding {
        spec_sha256: spec_sha256(connector)?,
        account_id: connector.account_id.clone(),
    })
}

fn sibling(path: &Path, tag: &str) -> Result<PathBuf, String> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("invalid raw database name")?;
    let stem = name.strip_suffix(".duckdb").unwrap_or(name);
    let tag: String = tag
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    Ok(path.with_file_name(format!("{stem}.{tag}.duckdb")))
}

fn wal(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".wal");
    PathBuf::from(name)
}

fn remove_db(path: &Path) {
    for file in [path.to_path_buf(), wal(path)] {
        let _ = fs::remove_file(file);
    }
}

fn private_parent(path: &Path) -> Result<(), String> {
    refuse_symlink_components(path).map_err(|_| "unsafe raw database path")?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path.parent().ok_or("missing raw directory")?)
        .map_err(|_| "cannot create raw directory".into())
}

/// Copy a database (and any unmerged WAL) into a fresh `0600` file at `dst`.
fn copy_db(src: &Path, dst: &Path) -> Result<(), String> {
    refuse_symlink_components(dst).map_err(|_| "unsafe staging path")?;
    remove_db(dst);
    for (from, to) in [(src.to_path_buf(), dst.to_path_buf()), (wal(src), wal(dst))] {
        match fs::symlink_metadata(&from) {
            Ok(meta) if meta.file_type().is_file() => {
                fs::copy(&from, &to).map_err(|_| "cannot stage raw database")?;
                fs::set_permissions(&to, fs::Permissions::from_mode(0o600))
                    .map_err(|_| "cannot protect staged raw database")?;
            }
            Ok(_) => return Err("raw database is not a regular file".into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err("cannot inspect raw database".into()),
        }
    }
    Ok(())
}

/// Atomically replace `prod` with the closed, checkpointed `staged` database.
fn promote(staged: &Path, prod: &Path) -> Result<(), String> {
    if wal(staged).exists() {
        return Err("staged raw database was not checkpointed".into());
    }
    File::open(staged)
        .and_then(|f| f.sync_all())
        .map_err(|_| "cannot flush staged raw database")?;
    // A stale production WAL must never be replayed onto the new generation.
    match fs::remove_file(wal(prod)) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err("cannot retire the previous raw WAL".into()),
    }
    fs::rename(staged, prod).map_err(|_| "cannot promote staged raw database")?;
    File::open(prod.parent().ok_or("missing raw directory")?)
        .and_then(|d| d.sync_all())
        .map_err(|_| "cannot flush raw directory".into())
}

/// Cheap identity of a database file: device, inode, length and modification time.
pub(crate) fn fingerprint(path: &Path) -> Result<Option<String>, String> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(Some(format!(
            "{}:{}:{}:{}",
            meta.dev(),
            meta.ino(),
            meta.len(),
            meta.mtime() as i128 * 1_000_000_000 + i128::from(meta.mtime_nsec())
        ))),
        Ok(_) => Err("raw database is not a regular file".into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err("cannot inspect raw database".into()),
    }
}

pub(crate) fn file_sha256(path: &Path) -> Result<String, String> {
    let mut file = File::open(path).map_err(|_| "cannot read raw database")?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|_| "cannot read raw database")?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Record `path` as the connector's current raw generation.
pub(crate) fn record_generation(
    ledger: &SyncLedger,
    connector: &str,
    run_id: &str,
    source: &str,
    path: &Path,
) -> Result<(), String> {
    let fingerprint = fingerprint(path)?.ok_or("raw database missing after promotion")?;
    let db_bytes = fs::metadata(path)
        .map_err(|_| "cannot inspect raw database")?
        .len();
    ledger
        .record_raw_generation(&RawGeneration {
            connector_name: connector.to_owned(),
            run_id: run_id.to_owned(),
            generation_sha256: file_sha256(path)?,
            fingerprint,
            db_bytes: i64::try_from(db_bytes).unwrap_or(i64::MAX),
            source: source.to_owned(),
            recorded_at_utc: archway_data_core::pyfmt::py_isoformat_utc(&Utc::now()),
        })
        .map_err(|e| format!("cannot record raw generation: {e}"))
}

/// How a raw database compares with the ledger's recorded generation.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum GenerationCheck {
    /// The file is byte-identical to the last promoted generation.
    Verified,
    /// No generation was ever recorded (a database from before generations existed).
    Unrecorded,
    /// The file differs from the last promoted generation.
    Mismatch,
}

pub(crate) fn check_generation(
    ledger: &SyncLedger,
    connector: &str,
    path: &Path,
) -> Result<GenerationCheck, String> {
    let Some(recorded) = ledger
        .raw_generation(connector)
        .map_err(|e| format!("cannot read raw generation: {e}"))?
    else {
        return Ok(GenerationCheck::Unrecorded);
    };
    let Some(current) = fingerprint(path)? else {
        return Ok(GenerationCheck::Mismatch);
    };
    if current == recorded.fingerprint || file_sha256(path)? == recorded.generation_sha256 {
        Ok(GenerationCheck::Verified)
    } else {
        Ok(GenerationCheck::Mismatch)
    }
}

struct Prepared {
    spec: Box<RestSourceSpec>,
    scoped: BTreeMap<String, String>,
    options: ExecutionOptions,
}

fn prepare_rest(
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
) -> Result<Prepared, String> {
    let source = NativeSpec::load(connector)
        .map_err(|e| e.to_string())?
        .ok_or("expected a native source")?;
    check_credentials(&source, connector, env)?;
    let NativeSpec::Rest(spec) = source else {
        return Err("only rest_source connectors support date-window backfill".into());
    };
    Ok(Prepared {
        scoped: NativeSpec::Rest(spec.clone()).scoped_env(env),
        options: NativeSpec::checked_rest_options(env).map_err(|e| e.to_string())?,
        spec,
    })
}

fn check_credentials(
    source: &NativeSpec,
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
) -> Result<(), String> {
    if source
        .required_env_names()
        .into_iter()
        .chain(connector.required_env.iter().map(String::as_str))
        .any(|key| env.get(key).is_none_or(|v| v.trim().is_empty()))
    {
        return Err("missing source credentials".into());
    }
    Ok(())
}

/// One sync: a staged, promoted-only-when-complete load for `rest_source`; a direct load
/// for `sql_source` (which never truncates); or an isolated preview of either.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sync(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
    handle: &Handle,
    lock_timeout: Duration,
    ledger: &SyncLedger,
    run_id: &str,
    target: Target<'_>,
) -> Result<NativeLoad, String> {
    let source = NativeSpec::load(connector)
        .map_err(|e| e.to_string())?
        .ok_or("expected a native source")?;
    check_credentials(&source, connector, env)?;
    let prod = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    private_parent(&prod)?;
    if let Target::Preview(root) = target {
        return preview(connector, env, handle, lock_timeout, &source, &prod, root);
    }
    let _lock = OperationLock::acquire_exclusive(&prod, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for writing")?;
    let spec = match source {
        NativeSpec::Rest(spec) => spec,
        // SQL snapshots replace whole tables atomically and never stop at a cap.
        NativeSpec::Sql(spec) => return sync_sql(connector, env, handle, &spec, &prod),
    };
    clean_orphans(&prod)?;
    let scoped = NativeSpec::Rest(spec.clone()).scoped_env(env);
    let options = NativeSpec::checked_rest_options(env).map_err(|e| e.to_string())?;
    let staged = sibling(&prod, &format!("staging.{run_id}"))?;
    let resume = Resume::new(&prod, connector)?;
    if !resume.take(&staged)? {
        copy_db(&prod, &staged)?;
    }
    let result = handle.block_on(RestSourceExecutor::sync(
        &spec,
        &scoped,
        &staged,
        &connector.dataset_name,
        options,
    ));
    let receipt = match result {
        Ok(receipt) => receipt,
        Err(e) => {
            resume.keep_or_discard(&staged, &connector.dataset_name);
            return Err(e.to_string());
        }
    };
    let truncated = receipt.streams.iter().any(|stream| stream.truncated);
    let promoted = receipt.outcome == LoadOutcome::Complete;
    if promoted {
        if let Err(e) = promote(&staged, &prod) {
            remove_db(&staged);
            return Err(e);
        }
        record_generation(ledger, &connector.name, run_id, "sync", &prod)?;
    } else {
        resume.keep_or_discard(&staged, &connector.dataset_name);
    }
    Ok(NativeLoad {
        rows: receipt.rows_loaded,
        wall_ms: receipt.wall_ms,
        truncated,
        outcome: receipt.outcome,
        preview_path: None,
    })
}

fn sync_sql(
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
    handle: &Handle,
    spec: &archway_data_sql_source::SqlSourceSpec,
    prod: &Path,
) -> Result<NativeLoad, String> {
    let started = Instant::now();
    let scoped = NativeSpec::Sql(spec.clone()).scoped_env(env);
    let receipt = handle
        .block_on(archway_data_sql_source::sync_to_path(
            spec,
            &scoped,
            prod,
            &connector.dataset_name,
        ))
        .map_err(|e| e.to_string())?;
    Ok(NativeLoad {
        rows: receipt.tables.iter().map(|t| t.rows_extracted).sum(),
        wall_ms: started.elapsed().as_millis() as u64,
        truncated: false,
        outcome: LoadOutcome::Complete,
        preview_path: None,
    })
}

/// Remove staged copies left by a killed run. Callers hold the production write lock,
/// so no live run of this database owns one.
fn clean_orphans(prod: &Path) -> Result<(), String> {
    let name = prod
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("invalid raw database name")?;
    let prefix = format!("{}.staging.", name.strip_suffix(".duckdb").unwrap_or(name));
    let dir = prod.parent().ok_or("missing raw directory")?;
    let Ok(entries) = fs::read_dir(dir) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        let file = entry.file_name();
        let Some(file) = file.to_str() else { continue };
        if file.starts_with(&prefix)
            && (file.ends_with(".duckdb") || file.ends_with(".duckdb.wal"))
            && entry.file_type().is_ok_and(|t| t.is_file())
        {
            let _ = fs::remove_file(entry.path());
        }
    }
    Ok(())
}

fn preview(
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
    handle: &Handle,
    lock_timeout: Duration,
    source: &NativeSpec,
    prod: &Path,
    root: &Path,
) -> Result<NativeLoad, String> {
    let file = prod.file_name().ok_or("invalid raw database name")?;
    let path = root.join(&connector.name).join(file);
    private_parent(&path)?;
    let _preview = OperationLock::acquire_exclusive(&path, lock_timeout)
        .map_err(|_| "cannot lock preview DuckDB for writing")?;
    {
        // Start from the current production generation so cursors and tables carry over.
        let _reader = if prod.exists() {
            Some(
                OperationLock::acquire_shared_readonly(prod, lock_timeout)
                    .map_err(|_| "cannot lock raw DuckDB for reading")?,
            )
        } else {
            None
        };
        copy_db(prod, &path)?;
    }
    let started = Instant::now();
    let scoped = source.scoped_env(env);
    let (rows, truncated) = match source {
        NativeSpec::Rest(spec) => {
            let options = NativeSpec::checked_rest_options(env).map_err(|e| e.to_string())?;
            let receipt = handle
                .block_on(RestSourceExecutor::sync(
                    spec,
                    &scoped,
                    &path,
                    &connector.dataset_name,
                    ExecutionOptions {
                        preview: true,
                        ..options
                    },
                ))
                .map_err(|e| e.to_string())?;
            (
                receipt.rows_loaded,
                receipt.streams.iter().any(|stream| stream.truncated),
            )
        }
        NativeSpec::Sql(spec) => {
            let receipt = handle
                .block_on(archway_data_sql_source::sync_to_path(
                    spec,
                    &scoped,
                    &path,
                    &connector.dataset_name,
                ))
                .map_err(|e| e.to_string())?;
            (receipt.tables.iter().map(|t| t.rows_extracted).sum(), false)
        }
    };
    Ok(NativeLoad {
        rows,
        wall_ms: started.elapsed().as_millis() as u64,
        truncated,
        outcome: LoadOutcome::Preview,
        preview_path: Some(path),
    })
}

/// The private resume checkpoint of an interrupted fan-out: a staged copy holding an
/// unfinished durable worklist, valid only on top of the generation it was copied from.
struct Resume {
    db: PathBuf,
    meta: PathBuf,
    base: Option<String>,
    spec: String,
}

impl Resume {
    fn new(prod: &Path, connector: &ConnectorSpec) -> Result<Self, String> {
        let db = sibling(prod, "resume")?;
        let meta = db.with_extension("json");
        refuse_symlink_components(&meta).map_err(|_| "unsafe resume path")?;
        Ok(Self {
            db,
            meta,
            base: fingerprint(prod)?,
            spec: spec_sha256(connector)?,
        })
    }

    fn token(&self) -> serde_json::Value {
        json!({"base_fingerprint": self.base, "spec_sha256": self.spec})
    }

    /// Move a still-valid checkpoint to `staged`. A stale one (production or the spec
    /// changed since) is deleted, and the run starts from the production copy.
    fn take(&self, staged: &Path) -> Result<bool, String> {
        let valid = read_regular_file_bounded(&self.meta, 4096)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|token| token == self.token())
            && fs::symlink_metadata(&self.db).is_ok_and(|m| m.file_type().is_file());
        let _ = fs::remove_file(&self.meta);
        if !valid {
            remove_db(&self.db);
            return Ok(false);
        }
        remove_db(staged);
        for (from, to) in [
            (self.db.clone(), staged.to_path_buf()),
            (wal(&self.db), wal(staged)),
        ] {
            if from.exists() {
                fs::rename(&from, &to).map_err(|_| "cannot resume staged raw database")?;
            }
        }
        Ok(true)
    }

    /// Keep `staged` as the checkpoint when it holds unfinished worklist parents;
    /// otherwise discard it. Production is never touched either way.
    fn keep_or_discard(&self, staged: &Path, dataset: &str) {
        let pending = RestSourceExecutor::pending_parent_count(staged, dataset).unwrap_or(0);
        if pending == 0 {
            remove_db(staged);
            return;
        }
        remove_db(&self.db);
        let kept = fs::rename(staged, &self.db).is_ok()
            && archway_data_core::atomic_write_0600(
                &self.meta,
                self.token().to_string().as_bytes(),
            )
            .is_ok();
        if !kept {
            remove_db(staged);
            remove_db(&self.db);
            let _ = fs::remove_file(&self.meta);
        }
    }
}

/// A backfill run's staged generation: every window of the run loads into one copy of
/// the production database, promoted once at the end of the run (backfills merge or
/// insert rows only, so a partial window never removes complete data).
pub(crate) struct BackfillStage {
    prod: PathBuf,
    staged: PathBuf,
    prepared: Prepared,
    dataset: String,
    loaded: bool,
    _lock: OperationLock,
}

impl BackfillStage {
    pub(crate) fn open(
        manifest: &StoreManifest,
        connector: &ConnectorSpec,
        env: &HashMap<String, String>,
        lock_timeout: Duration,
        run_id: &str,
    ) -> Result<Self, String> {
        let prepared = prepare_rest(connector, env)?;
        let prod = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
        private_parent(&prod)?;
        let lock = OperationLock::acquire_exclusive(&prod, lock_timeout)
            .map_err(|_| "cannot lock raw DuckDB for writing")?;
        clean_orphans(&prod)?;
        let staged = sibling(&prod, &format!("staging.{run_id}"))?;
        copy_db(&prod, &staged)?;
        Ok(Self {
            prod,
            staged,
            prepared,
            dataset: connector.dataset_name.clone(),
            loaded: false,
            _lock: lock,
        })
    }

    /// Load one half-open UTC interval into the staged copy. `truncated` means the
    /// interval hit a page, record or parent cap and must be narrowed.
    pub(crate) fn load(
        &mut self,
        handle: &Handle,
        interval: BackfillInterval,
    ) -> Result<NativeLoad, String> {
        let receipt = handle
            .block_on(RestSourceExecutor::sync(
                &self.prepared.spec,
                &self.prepared.scoped,
                &self.staged,
                &self.dataset,
                ExecutionOptions {
                    backfill_interval: Some(interval),
                    ..self.prepared.options
                },
            ))
            .map_err(|e| e.to_string())?;
        self.loaded = true;
        Ok(NativeLoad {
            rows: receipt.rows_loaded,
            wall_ms: receipt.wall_ms,
            truncated: receipt.streams.iter().any(|stream| stream.truncated),
            outcome: receipt.outcome,
            preview_path: None,
        })
    }

    /// Whether any interval committed into the staged copy.
    pub(crate) fn loaded(&self) -> bool {
        self.loaded
    }

    /// Promote the staged copy and record it as the connector's raw generation.
    pub(crate) fn commit(
        self,
        ledger: &SyncLedger,
        connector: &str,
        run_id: &str,
    ) -> Result<(), String> {
        promote(&self.staged, &self.prod)?;
        record_generation(ledger, connector, run_id, "backfill", &self.prod)
    }
}

impl Drop for BackfillStage {
    fn drop(&mut self) {
        // Committed: the staged path no longer exists. Otherwise discard the copy.
        remove_db(&self.staged);
    }
}

/// Refuse a `rest_source` whose streams cannot be backfilled by date window. Reads only
/// the spec file: no credentials, no raw database.
pub(crate) fn validate_backfill_spec(connector: &ConnectorSpec) -> Result<(), String> {
    let Some(NativeSpec::Rest(spec)) = NativeSpec::load(connector).map_err(|e| e.to_string())?
    else {
        return Err("only rest_source connectors support date-window backfill".into());
    };
    RestSourceExecutor::validate_backfill_spec(&spec).map_err(|e| e.to_string())
}

/// Whether a promotion error is the refusal to move a held cursor past completed coverage.
pub(crate) fn is_coverage_gap(error: &str) -> bool {
    error == archway_data_rest::RestError::CoverageGap.to_string()
}

/// Once completed chunks of a `rest_source` cover every day through `covered_through`
/// without a gap, advance each stream's live cursor to the highest cursor the backfill
/// loaded (never backwards). Individual chunks never move it, so an unfinished older chunk
/// is never skipped by incremental syncs, and a held cursor past `covered_through` is
/// refused rather than promoted. The result is recorded as the new raw generation.
pub(crate) fn promote_backfill_cursors(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    lock_timeout: Duration,
    covered_through: chrono::NaiveDate,
    ledger: &SyncLedger,
    run_id: &str,
) -> Result<usize, String> {
    let Some(NativeSpec::Rest(spec)) = NativeSpec::load(connector).map_err(|e| e.to_string())?
    else {
        return Err("only rest_source connectors support date-window backfill".into());
    };
    let path = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    refuse_symlink_components(&path).map_err(|_| "unsafe raw database path")?;
    let _lock = OperationLock::acquire_exclusive(&path, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for writing")?;
    let promoted = RestSourceExecutor::promote_backfill_cursors(
        &spec,
        &path,
        &connector.dataset_name,
        covered_through,
    )
    .map_err(|e| e.to_string())?;
    record_generation(ledger, &connector.name, run_id, "backfill_promotion", &path)?;
    Ok(promoted)
}

/// Whether a `rest_source` raw database still holds backfill cursors awaiting promotion.
pub(crate) fn has_held_backfill_cursors(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    lock_timeout: Duration,
) -> Result<bool, String> {
    let path = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    refuse_symlink_components(&path).map_err(|_| "unsafe raw database path")?;
    let _lock = OperationLock::acquire_shared_readonly(&path, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for reading")?;
    RestSourceExecutor::has_held_backfill_cursors(&path, &connector.dataset_name)
        .map_err(|e| e.to_string())
}
