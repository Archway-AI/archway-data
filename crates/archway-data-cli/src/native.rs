//! Native (`rest_source` / `sql_source`) loads and complete-generation promotion.
//!
//! A `rest_source` never writes its production raw DuckDB in place. Each sync copies the
//! current generation into a private `0600` working copy, `<stem>.resume.duckdb`, next to
//! a token (`<stem>.resume.json`) naming the generation, spec and account it was copied
//! from. The sync extracts into that copy, checkpoints and closes it, evaluates the
//! schema policy on it, and only a complete, accepted load is renamed over the production
//! file (then the parent directory is fsynced and the generation is recorded in the
//! ledger as complete-sync verified). A truncated, failed or refused load never touches
//! production. The working copy is kept (it is the durable resume checkpoint, also after
//! a crash) while it holds fan-out progress and the production generation, spec and
//! account are unchanged; otherwise it is discarded.
//!
//! Backfills stage each chunk (or sub-day interval) in a fresh `<stem>.staging.<run_id>`
//! copy and promote it only after that unit loads cleanly, so a failed or truncated unit
//! never reaches production.
//!
//! `sync --allow-truncated` loads into an isolated preview directory instead and never
//! touches the production file, the ledger or any publish target.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use archway_data_core::{
    OperationLock, read_regular_file_bounded, refuse_symlink_components, resolve_lenient,
};
use archway_data_ledger::{BackfillBinding, SyncLedger};
use archway_data_manifest::{ConnectorSpec, StoreManifest, connector_db_path};
use archway_data_ops::NativeSpec;
use archway_data_rest::{
    BackfillInterval, ExecutionOptions, LoadOutcome, RestSourceExecutor, RestSourceSpec,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::runtime::Handle;

pub(crate) use crate::generation::{
    GenerationCheck, Provenance, check_generation, file_sha256, fingerprint, has_wal,
    inherited_provenance, record_generation,
};

pub(crate) struct NativeLoad {
    pub rows: u64,
    pub wall_ms: u64,
    pub truncated: bool,
    pub outcome: LoadOutcome,
    /// Set for a preview load: the isolated database it wrote.
    pub preview_path: Option<PathBuf>,
    /// Set when a complete load was refused by the pre-promotion gate (schema policy):
    /// production was left untouched.
    pub blocked: Option<String>,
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
    suffixed(path, ".wal")
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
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

/// Removes a partially written stage on every early return.
struct StageGuard<'p> {
    path: &'p Path,
    armed: bool,
}

impl Drop for StageGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            remove_db(self.path);
        }
    }
}

/// Create `to` as a brand-new `0600` file (never following a symlink) and copy `from`.
fn copy_private(from: &Path, to: &Path) -> Result<(), String> {
    let mut src = File::open(from).map_err(|_| "cannot read raw database")?;
    let mut dst = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(to)
        .map_err(|_| "cannot create staged raw database")?;
    std::io::copy(&mut src, &mut dst).map_err(|_| "cannot stage raw database")?;
    dst.sync_all()
        .map_err(|_| "cannot flush staged raw database".into())
}

/// Copy a database (and any unmerged WAL) into fresh `0600` files at `dst`. The source
/// is inspected before anything at `dst` is touched, and a partial copy is removed.
fn copy_db(src: &Path, dst: &Path) -> Result<(), String> {
    refuse_symlink_components(dst).map_err(|_| "unsafe staging path")?;
    let mut sources = Vec::new();
    for (from, to) in [(src.to_path_buf(), dst.to_path_buf()), (wal(src), wal(dst))] {
        match fs::symlink_metadata(&from) {
            Ok(meta) if meta.file_type().is_file() => sources.push((from, to)),
            Ok(_) => return Err("raw database is not a regular file".into()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err("cannot inspect raw database".into()),
        }
    }
    remove_db(dst);
    let mut guard = StageGuard {
        path: dst,
        armed: true,
    };
    for (from, to) in &sources {
        copy_private(from, to)?;
    }
    guard.armed = false;
    Ok(())
}

/// Atomically replace `prod` with the closed, checkpointed `staged` database and return
/// the promoted generation's SHA-256. The previous production WAL (already merged into
/// the stage when it was copied) is set aside first and deleted only after the rename
/// succeeds; a failed rename restores it, so production is never left without it.
fn promote(staged: &Path, prod: &Path) -> Result<String, String> {
    if has_wal(staged) {
        return Err("staged raw database was not checkpointed".into());
    }
    let _ = fs::remove_file(wal(staged));
    File::open(staged)
        .and_then(|f| f.sync_all())
        .map_err(|_| "cannot flush staged raw database")?;
    let sha = file_sha256(staged)?;
    let prod_wal = wal(prod);
    let retired = suffixed(prod, ".wal.retired");
    let set_aside = match fs::rename(&prod_wal, &retired) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(_) => return Err("cannot retire the previous raw WAL".into()),
    };
    if fs::rename(staged, prod).is_err() {
        if set_aside {
            let _ = fs::rename(&retired, &prod_wal);
        }
        return Err("cannot promote staged raw database".into());
    }
    let _ = fs::remove_file(&retired);
    File::open(prod.parent().ok_or("missing raw directory")?)
        .and_then(|d| d.sync_all())
        .map_err(|_| "cannot flush raw directory")?;
    Ok(sha)
}

/// The webhook secret (`SHOPIFY_WEBHOOK_SECRET`) that keyed legacy erasure receipts.
const LEGACY_ERASURE_SECRET_ENV: &str = "SHOPIFY_WEBHOOK_SECRET";

/// Checked REST options plus the legacy erasure key, so a customer erased before the
/// salted registry existed (only an HMAC receipt in `_archway_erasure_log`) stays erased
/// on replay. The secret is normalised exactly like the webhook's.
fn rest_options(env: &HashMap<String, String>) -> Result<ExecutionOptions, String> {
    let options = NativeSpec::checked_rest_options(env).map_err(|e| e.to_string())?;
    let legacy_erasure_key = env
        .get(LEGACY_ERASURE_SECRET_ENV)
        .map(|v| v.trim_end_matches(['\r', '\n']))
        .filter(|v| !v.trim().is_empty())
        .and_then(|v| archway_data_rest::LegacyErasureKey::new(v.as_bytes()));
    Ok(ExecutionOptions {
        legacy_erasure_key,
        ..options
    })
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
        options: rest_options(env)?,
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

/// The provenance of a complete sync of `connector`.
fn complete_sync(connector: &ConnectorSpec) -> Result<Provenance, String> {
    Ok(Provenance {
        verified: true,
        account_id: Some(connector.account_id.clone()),
        spec_sha256: Some(spec_sha256(connector)?),
    })
}

/// The pre-promotion gate of a complete load: evaluates the closed working copy and
/// refuses promotion with a reason (e.g. a frozen schema violation).
pub(crate) type Gate<'g> = &'g mut dyn FnMut(&Path) -> Result<(), String>;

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
    gate: Gate<'_>,
) -> Result<NativeLoad, String> {
    let source = NativeSpec::load(connector)
        .map_err(|e| e.to_string())?
        .ok_or("expected a native source")?;
    check_credentials(&source, connector, env)?;
    let prod = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    if let Target::Preview(root) = target {
        let path = preview_path(manifest, connector, root, &prod)?;
        return preview(connector, env, handle, lock_timeout, &source, &prod, &path);
    }
    private_parent(&prod)?;
    let _lock = OperationLock::acquire_exclusive(&prod, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for writing")?;
    let spec = match source {
        NativeSpec::Rest(spec) => spec,
        // SQL snapshots replace whole tables atomically and never stop at a cap.
        NativeSpec::Sql(spec) => return sync_sql(connector, env, handle, &spec, &prod),
    };
    clean_orphans(&prod)?;
    let scoped = NativeSpec::Rest(spec.clone()).scoped_env(env);
    let options = rest_options(env)?;
    let resume = Resume::new(&prod, connector)?;
    let work = resume.open(&prod)?;
    let result = handle.block_on(RestSourceExecutor::sync(
        &spec,
        &scoped,
        &work,
        &connector.dataset_name,
        options,
    ));
    let receipt = match result {
        Ok(receipt) => receipt,
        Err(e) => {
            resume.settle(&connector.dataset_name, false);
            return Err(e.to_string());
        }
    };
    let truncated = receipt.streams.iter().any(|stream| stream.truncated);
    let mut load = NativeLoad {
        rows: receipt.rows_loaded,
        wall_ms: receipt.wall_ms,
        truncated,
        outcome: receipt.outcome,
        preview_path: None,
        blocked: None,
    };
    if receipt.outcome != LoadOutcome::Complete {
        // A truncated parent stream leaves unvisited parents the next run must reach.
        let parent_truncated = receipt.streams.iter().any(|s| {
            s.truncated
                && spec.streams.iter().any(|child| {
                    child
                        .parent_stream
                        .as_ref()
                        .is_some_and(|p| p.stream == s.stream_name)
                })
        });
        resume.settle(&connector.dataset_name, parent_truncated);
        return Ok(load);
    }
    // The schema policy judges the staged generation; a refusal leaves production as is.
    if let Err(reason) = gate(&work) {
        resume.discard();
        load.blocked = Some(reason);
        return Ok(load);
    }
    let sha = match promote(&work, &prod) {
        Ok(sha) => sha,
        Err(e) => {
            resume.discard();
            return Err(e);
        }
    };
    resume.discard();
    record_generation(
        ledger,
        &connector.name,
        run_id,
        "sync",
        &prod,
        Some(sha),
        &complete_sync(connector)?,
    )?;
    Ok(load)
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
        blocked: None,
    })
}

/// Remove per-run staged copies (and set-aside WALs) left by a killed run. Callers hold
/// the production write lock, so no live run of this database owns one. The durable
/// resume checkpoint (`<stem>.resume.duckdb`) is not an orphan: [`Resume::open`] keeps or
/// discards it by its token.
fn clean_orphans(prod: &Path) -> Result<(), String> {
    let name = prod
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("invalid raw database name")?;
    let prefix = format!("{}.staging.", name.strip_suffix(".duckdb").unwrap_or(name));
    let retired = format!("{name}.wal.retired");
    let dir = prod.parent().ok_or("missing raw directory")?;
    let Ok(entries) = fs::read_dir(dir) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        let file = entry.file_name();
        let Some(file) = file.to_str() else { continue };
        let staged = file.starts_with(&prefix)
            && (file.ends_with(".duckdb") || file.ends_with(".duckdb.wal"));
        if (staged || file == retired) && entry.file_type().is_ok_and(|t| t.is_file()) {
            let _ = fs::remove_file(entry.path());
        }
    }
    Ok(())
}

/// The preview database of `connector` under `root`, refused when it (or its directory)
/// resolves onto any production raw database of the manifest. Resolved (symlinks and
/// `..` followed) before anything is created, locked, removed or copied.
fn preview_path(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    root: &Path,
    prod: &Path,
) -> Result<PathBuf, String> {
    let file = prod.file_name().ok_or("invalid raw database name")?;
    let path = root.join(&connector.name).join(file);
    let mut production = vec![prod.to_path_buf()];
    production.extend(
        manifest
            .connectors
            .iter()
            .filter_map(|c| connector_db_path(manifest, c).ok()),
    );
    if collides(&path, &production) {
        return Err(
            "preview directory resolves onto a production raw database directory; \
             choose a --preview-dir outside the raw DuckDB directories"
                .into(),
        );
    }
    Ok(path)
}

/// Whether `path`, resolved, is one of `production` or shares a directory with one.
fn collides(path: &Path, production: &[PathBuf]) -> bool {
    let resolved = resolve_lenient(path);
    let dir = resolved.parent().map(Path::to_path_buf);
    production
        .iter()
        .map(|p| resolve_lenient(p))
        .any(|p| p == resolved || p.parent().map(Path::to_path_buf) == dir)
}

fn preview(
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
    handle: &Handle,
    lock_timeout: Duration,
    source: &NativeSpec,
    prod: &Path,
    path: &Path,
) -> Result<NativeLoad, String> {
    private_parent(path)?;
    let _preview = OperationLock::acquire_exclusive(path, lock_timeout)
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
        copy_db(prod, path)?;
    }
    let started = Instant::now();
    let scoped = source.scoped_env(env);
    let (rows, truncated) = match source {
        NativeSpec::Rest(spec) => {
            let options = rest_options(env)?;
            let receipt = handle
                .block_on(RestSourceExecutor::sync(
                    spec,
                    &scoped,
                    path,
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
                    path,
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
        preview_path: Some(path.to_path_buf()),
        blocked: None,
    })
}

/// The durable working copy of a `rest_source` sync and its resume checkpoint: every
/// sync extracts into `<stem>.resume.duckdb`, whose token records the production
/// generation, spec and account it was copied from. Fan-out progress is committed into
/// it as the run goes, so a crash or an interrupted run resumes from it, but only while
/// the token still matches.
struct Resume {
    db: PathBuf,
    meta: PathBuf,
    base: Option<String>,
    spec: String,
    account: String,
}

impl Resume {
    fn new(prod: &Path, connector: &ConnectorSpec) -> Result<Self, String> {
        Self::bound(prod, spec_sha256(connector)?, connector.account_id.clone())
    }

    fn bound(prod: &Path, spec: String, account: String) -> Result<Self, String> {
        let db = sibling(prod, "resume")?;
        let meta = db.with_extension("json");
        refuse_symlink_components(&meta).map_err(|_| "unsafe resume path")?;
        Ok(Self {
            db,
            meta,
            base: fingerprint(prod)?,
            spec,
            account,
        })
    }

    fn token(&self) -> serde_json::Value {
        json!({
            "base_fingerprint": self.base,
            "spec_sha256": self.spec,
            "account_id": self.account,
        })
    }

    /// The working copy to extract into: the still-valid checkpoint, or a fresh copy of
    /// production (a stale checkpoint, from another generation, spec or account, is
    /// deleted). The token is written before extraction starts, so a crash mid-run
    /// leaves a resumable pair.
    fn open(&self, prod: &Path) -> Result<PathBuf, String> {
        let valid = read_regular_file_bounded(&self.meta, 4096)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .is_some_and(|token| token == self.token())
            && fs::symlink_metadata(&self.db).is_ok_and(|m| m.file_type().is_file());
        if valid {
            return Ok(self.db.clone());
        }
        self.discard();
        copy_db(prod, &self.db)?;
        if archway_data_core::atomic_write_0600(&self.meta, self.token().to_string().as_bytes())
            .is_err()
        {
            self.discard();
            return Err("cannot write resume checkpoint token".into());
        }
        Ok(self.db.clone())
    }

    /// After an unpromoted run: keep the working copy as the checkpoint while it holds
    /// fan-out progress (or a parent stream stopped early), otherwise discard it.
    /// Production is never touched either way.
    fn settle(&self, dataset: &str, parent_truncated: bool) {
        let progress = RestSourceExecutor::has_resume_progress(&self.db, dataset).unwrap_or(false);
        if !(progress || parent_truncated) {
            self.discard();
        }
    }

    fn discard(&self) {
        let _ = fs::remove_file(&self.meta);
        remove_db(&self.db);
    }
}

/// A backfill run's staging area. Every unit of work (a whole chunk, or one sub-day
/// interval of a bisected day) loads into a fresh copy of production and is promoted
/// only when it completed cleanly; a failed or truncated unit is discarded, so partial
/// rows never reach production. Each promotion is recorded as a generation that is
/// verified only if the generation it was applied on top of was.
pub(crate) struct BackfillStage {
    prod: PathBuf,
    staged: PathBuf,
    prepared: Prepared,
    dataset: String,
    connector: String,
    provenance: Provenance,
    _lock: OperationLock,
}

impl BackfillStage {
    pub(crate) fn open(
        manifest: &StoreManifest,
        connector: &ConnectorSpec,
        env: &HashMap<String, String>,
        lock_timeout: Duration,
        run_id: &str,
        ledger: &SyncLedger,
    ) -> Result<Self, String> {
        let prepared = prepare_rest(connector, env)?;
        let prod = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
        private_parent(&prod)?;
        let lock = OperationLock::acquire_exclusive(&prod, lock_timeout)
            .map_err(|_| "cannot lock raw DuckDB for writing")?;
        clean_orphans(&prod)?;
        let staged = sibling(&prod, &format!("staging.{run_id}"))?;
        let mut provenance =
            inherited_provenance(ledger, &connector.name, &prod, Some(&connector.account_id))?;
        provenance.spec_sha256 = Some(spec_sha256(connector)?);
        Ok(Self {
            prod,
            staged,
            prepared,
            dataset: connector.dataset_name.clone(),
            connector: connector.name.clone(),
            provenance,
            _lock: lock,
        })
    }

    /// Start a unit of work from the current production generation.
    pub(crate) fn begin(&self) -> Result<(), String> {
        copy_db(&self.prod, &self.staged)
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
        Ok(NativeLoad {
            rows: receipt.rows_loaded,
            wall_ms: receipt.wall_ms,
            truncated: receipt.streams.iter().any(|stream| stream.truncated),
            outcome: receipt.outcome,
            preview_path: None,
            blocked: None,
        })
    }

    /// Drop the current unit of work without touching production.
    pub(crate) fn discard(&self) {
        remove_db(&self.staged);
    }

    /// Promote the current unit and record it as the connector's raw generation.
    pub(crate) fn commit(
        &self,
        ledger: &SyncLedger,
        run_id: &str,
        source: &str,
    ) -> Result<(), String> {
        let sha = match promote(&self.staged, &self.prod) {
            Ok(sha) => sha,
            Err(e) => {
                self.discard();
                return Err(e);
            }
        };
        record_generation(
            ledger,
            &self.connector,
            run_id,
            source,
            &self.prod,
            Some(sha),
            &self.provenance,
        )
    }

    /// Whether production holds backfill cursors awaiting promotion.
    pub(crate) fn has_held_cursors(&self) -> Result<bool, String> {
        RestSourceExecutor::has_held_backfill_cursors(&self.prod, &self.dataset)
            .map_err(|e| e.to_string())
    }

    /// Drop held backfill cursors (loaded under another spec or account) in a staged
    /// unit promoted at once.
    pub(crate) fn clear_held_cursors(
        &self,
        ledger: &SyncLedger,
        run_id: &str,
    ) -> Result<usize, String> {
        self.begin()?;
        let cleared =
            match RestSourceExecutor::clear_held_backfill_cursors(&self.staged, &self.dataset) {
                Ok(n) => n,
                Err(e) => {
                    self.discard();
                    return Err(e.to_string());
                }
            };
        self.commit(ledger, run_id, "backfill_rebind")?;
        Ok(cleared)
    }

    /// Once completed chunks cover every day through `covered_through` without a gap,
    /// advance each stream's live cursor to the highest cursor the backfill loaded (never
    /// backwards), in a staged unit. A held cursor past `covered_through` is refused.
    pub(crate) fn promote_cursors(
        &self,
        covered_through: chrono::NaiveDate,
        ledger: &SyncLedger,
        run_id: &str,
    ) -> Result<usize, String> {
        self.begin()?;
        let promoted = match RestSourceExecutor::promote_backfill_cursors(
            &self.prepared.spec,
            &self.staged,
            &self.dataset,
            covered_through,
        ) {
            Ok(n) => n,
            Err(e) => {
                self.discard();
                return Err(e.to_string());
            }
        };
        self.commit(ledger, run_id, "backfill_promotion")?;
        Ok(promoted)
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

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn mode(path: &Path) -> u32 {
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn staged_copies_are_created_0600_and_a_failed_copy_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        let (src, dst) = (dir.join("prod.duckdb"), dir.join("prod.staging.x.duckdb"));
        fs::write(&src, b"generation").unwrap();
        fs::write(wal(&src), b"wal").unwrap();
        fs::set_permissions(&src, fs::Permissions::from_mode(0o644)).unwrap();
        copy_db(&src, &dst).unwrap();
        assert_eq!(fs::read(&dst).unwrap(), b"generation");
        assert_eq!(fs::read(wal(&dst)).unwrap(), b"wal");
        assert_eq!(mode(&dst), 0o600);
        assert_eq!(mode(&wal(&dst)), 0o600);

        // An unreadable WAL fails the copy after the main file was written: the guard
        // removes the partial stage.
        remove_db(&dst);
        fs::set_permissions(wal(&src), fs::Permissions::from_mode(0o000)).unwrap();
        let unreadable = File::open(wal(&src)).is_err();
        if unreadable {
            assert!(copy_db(&src, &dst).is_err());
            assert!(!dst.exists() && !wal(&dst).exists());
        }
        fs::set_permissions(wal(&src), fs::Permissions::from_mode(0o600)).unwrap();

        // A source that is not a regular file is refused before `dst` is touched.
        fs::write(&dst, b"untouched").unwrap();
        let not_file = dir.join("dir.duckdb");
        fs::create_dir(&not_file).unwrap();
        assert!(copy_db(&not_file, &dst).is_err());
        assert_eq!(fs::read(&dst).unwrap(), b"untouched");
    }

    #[test]
    fn a_failed_promotion_keeps_the_production_wal() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        let staged = dir.join("raw.staging.x.duckdb");
        fs::write(&staged, b"new generation").unwrap();
        // A directory in place of the production file makes the rename fail.
        let prod = dir.join("raw.duckdb");
        fs::create_dir(&prod).unwrap();
        fs::write(prod.join("occupied"), b"x").unwrap();
        fs::write(wal(&prod), b"committed wal").unwrap();
        assert!(promote(&staged, &prod).is_err());
        assert_eq!(fs::read(wal(&prod)).unwrap(), b"committed wal");
        assert!(!suffixed(&prod, ".wal.retired").exists());

        // A successful promotion retires the old WAL only after the rename.
        let prod = dir.join("ok.duckdb");
        fs::write(&prod, b"old").unwrap();
        fs::write(wal(&prod), b"old wal").unwrap();
        let sha = promote(&staged, &prod).unwrap();
        assert_eq!(fs::read(&prod).unwrap(), b"new generation");
        assert_eq!(sha, format!("{:x}", Sha256::digest(b"new generation")));
        assert!(!wal(&prod).exists());
        assert!(!suffixed(&prod, ".wal.retired").exists());
        assert!(!staged.exists());

        // An uncheckpointed stage is never promoted.
        fs::write(&staged, b"stage").unwrap();
        fs::write(wal(&staged), b"pending").unwrap();
        assert!(promote(&staged, &prod).is_err());
        assert_eq!(fs::read(&prod).unwrap(), b"new generation");
    }

    #[test]
    fn a_resume_checkpoint_is_bound_to_generation_spec_and_account() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        let prod = dir.join("raw.duckdb");
        fs::write(&prod, b"generation").unwrap();
        let resume = |account: &str| Resume::bound(&prod, "spec".into(), account.into()).unwrap();
        let work = resume("a").open(&prod).unwrap();
        assert_eq!(mode(&work), 0o600);
        // Progress committed into the working copy (or a crash) leaves it in place.
        fs::write(&work, b"generation+progress").unwrap();
        assert_eq!(
            fs::read(resume("a").open(&prod).unwrap()).unwrap(),
            b"generation+progress"
        );
        // Another account never inherits it: a fresh copy of production.
        assert_eq!(
            fs::read(resume("b").open(&prod).unwrap()).unwrap(),
            b"generation"
        );
        fs::write(&work, b"generation+b").unwrap();
        // Nor does another spec.
        let other = Resume::bound(&prod, "spec2".into(), "b".into()).unwrap();
        assert_eq!(fs::read(other.open(&prod).unwrap()).unwrap(), b"generation");
        // Nor a changed production generation.
        let spec2 = || Resume::bound(&prod, "spec2".into(), "b".into()).unwrap();
        fs::write(&work, b"generation+c").unwrap();
        fs::write(&prod, b"generation-2").unwrap();
        assert_eq!(
            fs::read(spec2().open(&prod).unwrap()).unwrap(),
            b"generation-2"
        );
        spec2().discard();
        assert!(!work.exists());
    }

    #[test]
    fn in_place_writers_inherit_but_never_fabricate_a_verified_generation() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        let ledger = SyncLedger::open(dir.join("state")).unwrap();
        let raw = dir.join("raw.duckdb");
        fs::write(&raw, b"complete").unwrap();
        // No recorded generation: an in-place writer never produces a verified one.
        let none = inherited_provenance(&ledger, "shop", &raw, Some("a")).unwrap();
        assert!(!none.verified);
        let sync = Provenance {
            verified: true,
            account_id: Some("a".into()),
            spec_sha256: Some("spec".into()),
        };
        record_generation(&ledger, "shop", "run", "sync", &raw, None, &sync).unwrap();
        let inherited = inherited_provenance(&ledger, "shop", &raw, Some("a")).unwrap();
        assert_eq!(inherited, sync);
        // Another account does not inherit the verification.
        assert!(
            !inherited_provenance(&ledger, "shop", &raw, Some("b"))
                .unwrap()
                .verified
        );
        // Bytes changed outside a verified writer: unverified.
        fs::write(&raw, b"complete+edited").unwrap();
        assert!(
            !inherited_provenance(&ledger, "shop", &raw, None)
                .unwrap()
                .verified
        );
        // A generation recorded on an unverified base stays unverified.
        let unverified = Provenance::default();
        record_generation(&ledger, "shop", "run2", "webhook", &raw, None, &unverified).unwrap();
        let g = ledger.raw_generation("shop").unwrap().unwrap();
        assert!(!g.complete_sync_verified);
        assert!(matches!(
            check_generation(&ledger, "shop", &raw).unwrap(),
            GenerationCheck::Verified(_)
        ));
        assert!(
            !inherited_provenance(&ledger, "shop", &raw, None)
                .unwrap()
                .verified
        );
        // A WAL sidecar is never vouched for.
        record_generation(&ledger, "shop", "run3", "sync", &raw, None, &sync).unwrap();
        fs::write(wal(&raw), b"pending").unwrap();
        assert_eq!(
            check_generation(&ledger, "shop", &raw).unwrap(),
            GenerationCheck::Mismatch
        );
    }

    #[test]
    fn a_preview_path_onto_a_production_directory_collides() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        let prod = dir.join("work/raw/sales/sales.duckdb");
        let production = [prod.clone()];
        assert!(collides(&prod, &production));
        assert!(collides(
            &dir.join("work/raw/sales/../sales/sales.duckdb"),
            &production
        ));
        assert!(collides(
            &dir.join("work/raw/sales/other.duckdb"),
            &production
        ));
        assert!(!collides(
            &dir.join("work/preview/sales/sales.duckdb"),
            &production
        ));
        // Through a symlinked directory.
        fs::create_dir_all(dir.join("work/raw/sales")).unwrap();
        std::os::unix::fs::symlink(dir.join("work/raw"), dir.join("alias")).unwrap();
        assert!(collides(&dir.join("alias/sales/sales.duckdb"), &production));
    }
}
