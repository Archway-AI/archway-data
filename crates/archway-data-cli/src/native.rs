//! Native (`rest_source` / `sql_source`) loads and complete-generation promotion.
//!
//! A `rest_source` never writes its production raw DuckDB in place. Each sync copies the
//! current generation into a private `0600` working copy, `<stem>.resume.duckdb`, next to
//! a token (`<stem>.resume.json`) naming the generation, spec and account it was copied
//! from. The sync extracts into that copy, stamps the account and spec inside it,
//! checkpoints and closes it, evaluates the schema policy on it, and only a complete,
//! accepted load is renamed over the production file (then the parent directory is
//! fsynced and the generation is recorded in the ledger as complete-sync verified). A
//! truncated, failed or refused load never touches production. The working copy is kept
//! (it is the durable resume checkpoint, also after a crash) while it holds fan-out
//! progress and the production generation, spec and account are unchanged; otherwise it
//! is discarded.
//!
//! Every invocation reads each source spec exactly once ([`SpecSnapshots`]): preflight
//! checks, secret discovery and execution all use that one snapshot, the executed spec
//! and its SHA-256 come from the same bytes, and that one digest binds the working copy,
//! the stamp inside the promoted database and the generation recorded in the ledger. A
//! spec edited mid-run never changes what the run scrubs, executes or records.
//!
//! Tokens bind working copies to production's complete on-disk state: the main file's
//! identity plus its `.wal` (presence, length, SHA-256), so a commit that lands only in
//! production's WAL invalidates a stale copy instead of being replaced by it.
//!
//! Before any rename, committed frames of production's own WAL are merged into its file
//! with `FORCE CHECKPOINT`; if that fails, promotion aborts with production intact. No
//! WAL is ever set aside, renamed or deleted. Syncs, backfills and `erasure
//! verify-legacy-key` (intent source `erasure`) then promote the same way: a durable `<stem>.promote-intent.json` (staged digest, connector, account, spec,
//! verification) is written and fsynced and its directory fsynced (strictly: a failure
//! aborts), the stage is renamed over production and the directory fsynced, the
//! generation is recorded in the ledger, and only then are the intent and the run's token
//! removed. A run (sync, backfill) or standalone `publish` that finds an intent whose
//! digest is production's records that generation first; an intent production does not
//! match (a crash before the rename) is dropped, an `erasure` one only after its
//! `<stem>.erasure-stage.duckdb` and WAL are removed (a failed unlink keeps the intent
//! and fails the run). An intent that cannot be read or is not
//! a complete, exactly typed intent (every key present, no unknown key, 64-digit
//! lowercase hex digests, a non-empty run id) is kept on disk untouched and fails the run.
//!
//! A backfill run accumulates every completed chunk (and sub-day interval) in one durable
//! `<stem>.backfill.duckdb`, bound by `<stem>.backfill.json` to the production state it
//! was seeded from, the spec and the account. Each unit loads into a scratch copy of it
//! and is committed into it only when clean. Production is replaced once, when a run
//! finishes the whole planned range: no failed chunk, no pending chunk, gap-free coverage
//! and promoted cursors. A bounded, yielded, gapped or failed run leaves production
//! byte-for-byte untouched and the next run resumes from the staging database. If the
//! staging database goes stale, the chunks it alone held are returned to `pending`. An
//! unreadable staging token fails the run with staging kept; a malformed or incomplete
//! one (any key missing, unknown or mistyped, or a malformed digest), or a missing one
//! beside a staging database, returns every chunk to `pending` before the untrusted
//! staging database is discarded.
//!
//! When production was written for another account (by its own `meta:account_id` stamp,
//! or the ledger's record for an unstamped file), syncs and backfills share one rebind
//! path: both staging families (resume and backfill, with their tokens) not already
//! rebuilding for the current account are discarded and every backfill chunk returns to
//! `pending`, then the run starts from an empty database that keeps only the erasure
//! registry: no previous-account row, live or held cursor, worklist or resume state
//! survives. The stamp only changes when the rebuilt generation is promoted, so an
//! interrupted rebind is detected (and invalidated) again on the next run.
//!
//! `sync --allow-truncated` loads into an isolated preview directory instead and never
//! touches the production file, the ledger or any publish target.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use archway_data_core::json_strict::{StrictJsonError, parse_unique_json};
use archway_data_core::{
    OperationLock, read_regular_file_bounded, refuse_symlink_components, resolve_lenient,
};
use archway_data_ledger::{BackfillBinding, SyncLedger};
use archway_data_manifest::{
    ConnectorKind, ConnectorSpec, StoreManifest, connector_db_path, parse_strict_json,
};
use archway_data_ops::NativeSpec;
use archway_data_rest::{
    BackfillInterval, ExecutionOptions, LoadOutcome, RestSourceExecutor, RestSourceSpec,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::runtime::Handle;

pub(crate) use crate::generation::{
    Provenance, file_sha256, fingerprint, has_wal, inherited_provenance_bound, record_generation,
    state_fingerprint,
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

/// A native connector's source spec read once, with the SHA-256 of exactly those bytes:
/// the one snapshot an invocation validates, discovers secrets from, executes, stamps
/// and records.
pub(crate) struct LoadedSpec {
    source: NativeSpec,
    sha256: String,
}

impl LoadedSpec {
    /// The binding backfill chunk completions are recorded under.
    pub(crate) fn binding(&self, connector: &ConnectorSpec) -> BackfillBinding {
        BackfillBinding {
            spec_sha256: self.sha256.clone(),
            account_id: connector.account_id.clone(),
        }
    }
}

/// Every native connector's [`LoadedSpec`] of one invocation, read once up front. A spec
/// that failed to load keeps its (content-free) error for the run that needs it.
#[derive(Default)]
pub(crate) struct SpecSnapshots(HashMap<String, Result<LoadedSpec, String>>);

impl SpecSnapshots {
    pub(crate) fn load(manifest: &StoreManifest) -> Self {
        Self(
            manifest
                .connectors
                .iter()
                .filter(|c| c.kind.is_native())
                .map(|c| (c.name.clone(), load_source(c)))
                .collect(),
        )
    }

    /// The snapshot of a native `connector`.
    pub(crate) fn get(&self, connector: &ConnectorSpec) -> Result<&LoadedSpec, String> {
        match self.0.get(&connector.name) {
            Some(Ok(loaded)) => Ok(loaded),
            Some(Err(e)) => Err(e.clone()),
            None => Err(format!("invalid source spec for {}", connector.name)),
        }
    }

    /// The parsed spec secret discovery uses: the same snapshot execution runs.
    pub(crate) fn source(&self, connector: &ConnectorSpec) -> Option<&NativeSpec> {
        match self.0.get(&connector.name) {
            Some(Ok(loaded)) => Some(&loaded.source),
            _ => None,
        }
    }
}

/// Read a native connector's source spec once and parse it from exactly those bytes,
/// returning the spec with their SHA-256: the one immutable `(spec, spec_sha256)` a run
/// executes, stamps and records. Validation matches `NativeSpec::load`; a diagnostic
/// never echoes spec contents.
fn load_source(connector: &ConnectorSpec) -> Result<LoadedSpec, String> {
    let invalid = || format!("invalid source spec for {}", connector.name);
    if !connector.kind.is_native() {
        return Err("expected a native source".into());
    }
    let path = connector.spec_path.as_deref().ok_or_else(invalid)?;
    refuse_symlink_components(path).map_err(|_| invalid())?;
    let bytes = read_regular_file_bounded(path, MAX_SPEC_BYTES).map_err(|_| invalid())?;
    let sha = format!("{:x}", Sha256::digest(&bytes));
    let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
    let doc = parse_strict_json(text).map_err(|_| invalid())?;
    let source = match connector.kind {
        ConnectorKind::RestSource => {
            let spec: RestSourceSpec = serde_json::from_value(doc).map_err(|_| invalid())?;
            spec.validate().map_err(|_| invalid())?;
            NativeSpec::Rest(Box::new(spec))
        }
        ConnectorKind::SqlSource => {
            let spec: archway_data_sql_source::SqlSourceSpec =
                serde_json::from_value(doc).map_err(|_| invalid())?;
            spec.validate().map_err(|_| invalid())?;
            if !spec.require_readonly {
                return Err("SQL sources require read-only verification".into());
            }
            NativeSpec::Sql(spec)
        }
        _ => return Err(invalid()),
    };
    Ok(LoadedSpec {
        source,
        sha256: sha,
    })
}

/// The `rest_source` spec of a backfill run, from the invocation's snapshot.
pub(crate) struct LoadedRest {
    spec: Box<RestSourceSpec>,
    sha256: String,
}

/// Take a backfill run's `rest_source` spec from its snapshot, refusing one whose streams
/// cannot be backfilled by date window.
pub(crate) fn load_rest(loaded: &LoadedSpec) -> Result<LoadedRest, String> {
    let spec = backfill_spec(loaded)?;
    Ok(LoadedRest {
        spec: Box::new(spec.clone()),
        sha256: loaded.sha256.clone(),
    })
}

fn backfill_spec(loaded: &LoadedSpec) -> Result<&RestSourceSpec, String> {
    let NativeSpec::Rest(spec) = &loaded.source else {
        return Err("only rest_source connectors support date-window backfill".into());
    };
    RestSourceExecutor::validate_backfill_spec(spec).map_err(|e| e.to_string())?;
    Ok(spec)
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

/// Remove `<stem>.erasure-stage.duckdb` and its WAL, tolerating only absence. A symlink
/// is unlinked, never followed. Any other failure is returned, so whoever removes the
/// stage before clearing the state that names it keeps that state on failure.
fn remove_erasure_stage_strict(prod: &Path) -> Result<(), String> {
    let stage = erasure_stage(prod)?;
    for file in [wal(&stage), stage] {
        match fs::remove_file(&file) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(format!("cannot remove the erasure stage ({})", e.kind()));
            }
            _ => {}
        }
    }
    Ok(())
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

/// Merge every committed frame of production's WAL into its own file (DuckDB's
/// `FORCE CHECKPOINT`), so replacing the file never discards or orphans a committed write.
/// Fails, leaving production as it is, when the checkpoint fails or a WAL survives it.
fn flush_production_wal(prod: &Path) -> Result<(), String> {
    match fs::symlink_metadata(wal(prod)) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err("cannot inspect the production raw WAL".into()),
        Ok(meta) if !meta.file_type().is_file() => {
            return Err("production raw WAL is not a regular file".into());
        }
        Ok(_) => {}
    }
    if fingerprint(prod)?.is_none() {
        return Err("production raw WAL has no database; promotion aborted".into());
    }
    if has_wal(prod) {
        RestSourceExecutor::checkpoint(prod)
            .map_err(|_| "cannot checkpoint the production raw WAL; promotion aborted")?;
        if has_wal(prod) {
            return Err("production raw WAL survived its checkpoint; promotion aborted".into());
        }
    }
    // Only an empty WAL (no frame) is left: it carries nothing.
    match fs::remove_file(wal(prod)) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err("cannot remove the empty production raw WAL".into()),
    }
}

/// Flush a closed, checkpointed stage to disk and return its SHA-256.
fn seal(staged: &Path) -> Result<String, String> {
    if has_wal(staged) {
        return Err("staged raw database was not checkpointed".into());
    }
    let _ = fs::remove_file(wal(staged));
    File::open(staged)
        .and_then(|f| f.sync_all())
        .map_err(|_| "cannot flush staged raw database")?;
    file_sha256(staged)
}

/// `rename(2)` `from` over `to`, then fsync the directory.
fn replace(from: &Path, to: &Path) -> Result<(), String> {
    fs::rename(from, to).map_err(|_| "cannot promote staged raw database")?;
    File::open(to.parent().ok_or("missing raw directory")?)
        .and_then(|d| d.sync_all())
        .map_err(|_| "cannot flush raw directory".into())
}

/// What a promotion installs, recorded durably before its rename so a crash between the
/// rename and the ledger write is reconciled instead of leaving an unrecorded generation.
struct Intent<'a> {
    connector: &'a str,
    /// `sync` or `backfill`: which run's token described the stage.
    source: &'a str,
    run_id: &'a str,
    provenance: &'a Provenance,
}

/// `<stem>.promote-intent.json` beside production.
fn intent_path(prod: &Path) -> Result<PathBuf, String> {
    let path = sibling(prod, "promote-intent")?.with_extension("json");
    refuse_symlink_components(&path).map_err(|_| "unsafe promotion intent path")?;
    Ok(path)
}

/// The resume checkpoint of `prod` and its token.
fn resume_paths(prod: &Path) -> Result<(PathBuf, PathBuf), String> {
    let db = sibling(prod, "resume")?;
    let token = db.with_extension("json");
    refuse_symlink_components(&token).map_err(|_| "unsafe resume path")?;
    Ok((db, token))
}

/// Seal the closed stage and merge production's committed WAL frames into its file;
/// returns the stage's SHA-256. Any failure leaves production as it was.
fn prepare_promotion(staged: &Path, prod: &Path) -> Result<String, String> {
    let sha = seal(staged)?;
    flush_production_wal(prod)?;
    Ok(sha)
}

/// Durably write the intent (fsynced), `rename(2)` the stage over production and fsync
/// the directory. A failed rename removes the intent again; once the rename happened the
/// intent stays until the generation is recorded.
fn install(staged: &Path, prod: &Path, intent: &Intent<'_>, sha: &str) -> Result<(), String> {
    let path = intent_path(prod)?;
    let doc = json!({
        "connector": intent.connector,
        "source": intent.source,
        "run_id": intent.run_id,
        "sha256": sha,
        "account_id": intent.provenance.account_id,
        "spec_sha256": intent.provenance.spec_sha256,
        "complete_sync_verified": intent.provenance.verified,
    });
    archway_data_core::atomic_write_0600(&path, doc.to_string().as_bytes())
        .map_err(|_| "cannot write the promotion intent")?;
    // The intent's directory entry must be durable before production is replaced, or a
    // crash could leave a renamed generation with no intent to reconcile it.
    if let Err(e) = sync_parent_dir(&path) {
        let _ = fs::remove_file(&path);
        return Err(e);
    }
    if fs::rename(staged, prod).is_err() {
        let _ = fs::remove_file(&path);
        return Err("cannot promote staged raw database".into());
    }
    File::open(prod.parent().ok_or("missing raw directory")?)
        .and_then(|d| d.sync_all())
        .map_err(|_| "cannot flush raw directory".into())
}

/// Record the installed generation in the ledger, then remove the run's `token` (if it
/// has one) and the intent (in that order: until the ledger write succeeded, the intent
/// is what lets a restart record it).
fn record_promotion(
    ledger: &SyncLedger,
    prod: &Path,
    intent: &Intent<'_>,
    sha: String,
    token: Option<&Path>,
) -> Result<(), String> {
    record_generation(
        ledger,
        intent.connector,
        intent.run_id,
        intent.source,
        prod,
        Some(sha),
        intent.provenance,
    )?;
    if let Some(token) = token {
        let _ = fs::remove_file(token);
    }
    // A leftover intent only ever re-records this same generation.
    let _ = fs::remove_file(intent_path(prod)?);
    Ok(())
}

/// Atomically replace `prod` with the closed, checkpointed `staged` database behind a
/// durable intent and return the promoted generation's SHA-256. Production's committed
/// WAL frames are checkpointed into it first; any failure before the rename leaves
/// production as it was.
fn promote(staged: &Path, prod: &Path, intent: &Intent<'_>) -> Result<String, String> {
    let sha = prepare_promotion(staged, prod)?;
    install(staged, prod, intent, &sha)?;
    Ok(sha)
}

/// Finish a promotion a crash interrupted between its rename and its ledger write: when
/// `prod` is exactly the digest its intent names (and carries no WAL), record that
/// generation with the intent's provenance, then drop the run's now-promoted token and
/// the intent. An intent production does not match (a crash before the rename) is
/// dropped without recording anything. An intent that exists but cannot be read, is not
/// a complete, exactly typed intent ([`IntentDoc`]), or names another connector is kept
/// untouched on disk and fails the caller: it is the only provenance of a possibly installed generation. Callers hold
/// the production write lock.
fn reconcile_promotion(ledger: &SyncLedger, connector: &str, prod: &Path) -> Result<(), String> {
    let path = intent_path(prod)?;
    let doc = match read_token(&path) {
        TokenRead::Absent => return Ok(()),
        TokenRead::Unreadable(e) => {
            return Err(format!(
                "cannot read the promotion intent ({}); it was kept for recovery",
                e.kind()
            ));
        }
        TokenRead::Malformed(why) => return Err(format!("{MALFORMED_INTENT} ({why})")),
        TokenRead::Valid(doc) => doc,
    };
    // Validated completely before anything is compared, recorded or deleted.
    let Some(doc) = IntentDoc::parse(&doc) else {
        return Err(format!(
            "{MALFORMED_INTENT} (not a complete promotion intent)"
        ));
    };
    // `erasure`: `erasure verify-legacy-key` installs a staged copy without a run token.
    let token = match doc.source.as_str() {
        "sync" => Some(resume_paths(prod)?.1),
        "backfill" => Some(backfill_paths(prod)?.1),
        "erasure" => None,
        _ => return Err(MALFORMED_INTENT.into()),
    };
    if doc.connector != connector {
        return Err(
            "the promotion intent names another connector; it was kept for recovery".into(),
        );
    }
    if fingerprint(prod)?.is_some() && !has_wal(prod) && file_sha256(prod)? == doc.sha256 {
        let provenance = Provenance {
            verified: doc.complete_sync_verified,
            account_id: doc.account_id,
            spec_sha256: doc.spec_sha256,
        };
        let intent = Intent {
            connector,
            source: &doc.source,
            run_id: &doc.run_id,
            provenance: &provenance,
        };
        return record_promotion(ledger, prod, &intent, doc.sha256, token.as_deref());
    }
    // Production is not the generation the intent names: its rename never happened. An
    // erasure's stage is a full private copy of the raw data: never leave it behind.
    // Drop the stage first: if it cannot be removed, the intent stays and every later
    // `publish`, `sync` and `backfill` fails closed here instead of leaving it behind.
    if doc.source == "erasure" {
        remove_erasure_stage_strict(prod)?;
    }
    fs::remove_file(&path).map_err(|_| "cannot clear the promotion intent")?;
    Ok(())
}

/// The stage `erasure verify-legacy-key` installs over `prod`, `<stem>.erasure-stage.duckdb`
/// (removing it unlinks a symlink, never its target).
fn erasure_stage(prod: &Path) -> Result<PathBuf, String> {
    sibling(prod, "erasure-stage")
}

const MALFORMED_INTENT: &str = "the promotion intent is malformed; it was kept for recovery";

/// Whether `s` is a SHA-256 digest exactly as `{:x}` formats one: 64 lowercase hex digits.
fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether `doc` has exactly the keys `keys`: none missing, none unknown.
fn has_exact_keys(doc: &serde_json::Map<String, serde_json::Value>, keys: &[&str]) -> bool {
    doc.len() == keys.len() && keys.iter().all(|key| doc.contains_key(*key))
}

/// A required non-empty string.
fn non_empty(value: &serde_json::Value) -> Option<String> {
    value.as_str().filter(|s| !s.is_empty()).map(str::to_owned)
}

/// A required key holding `null` or a value `parse` accepts (`None` when neither).
fn nullable<T>(
    value: &serde_json::Value,
    parse: impl FnOnce(&serde_json::Value) -> Option<T>,
) -> Option<Option<T>> {
    if value.is_null() {
        Some(None)
    } else {
        parse(value).map(Some)
    }
}

/// A required lowercase hex SHA-256 digest.
fn digest(value: &serde_json::Value) -> Option<String> {
    value
        .as_str()
        .filter(|s| is_sha256_hex(s))
        .map(str::to_owned)
}

/// `<stem>.promote-intent.json`, parsed strictly: every key [`install`] writes, no other,
/// each with its exact type, and well-formed digests. Anything else is malformed.
#[derive(Debug)]
struct IntentDoc {
    connector: String,
    source: String,
    run_id: String,
    sha256: String,
    account_id: Option<String>,
    spec_sha256: Option<String>,
    complete_sync_verified: bool,
}

impl IntentDoc {
    const KEYS: [&str; 7] = [
        "connector",
        "source",
        "run_id",
        "sha256",
        "account_id",
        "spec_sha256",
        "complete_sync_verified",
    ];

    fn parse(doc: &serde_json::Map<String, serde_json::Value>) -> Option<Self> {
        if !has_exact_keys(doc, &Self::KEYS) {
            return None;
        }
        Some(Self {
            connector: non_empty(&doc["connector"])?,
            source: non_empty(&doc["source"])?,
            run_id: non_empty(&doc["run_id"])?,
            sha256: digest(&doc["sha256"])?,
            account_id: nullable(&doc["account_id"], non_empty)?,
            spec_sha256: nullable(&doc["spec_sha256"], digest)?,
            complete_sync_verified: doc["complete_sync_verified"].as_bool()?,
        })
    }
}

/// Reconcile an interrupted promotion of `connector`'s raw database `prod` before a
/// standalone `publish` verifies its generation. Touches nothing (no ledger write, no
/// lock) unless an intent is present.
pub(crate) fn reconcile_pending_promotion(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    prod: &Path,
    lock_timeout: Duration,
) -> Result<(), String> {
    if connector.kind != ConnectorKind::RestSource {
        return Ok(());
    }
    match fs::symlink_metadata(intent_path(prod)?) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err("cannot inspect the promotion intent".into()),
        Ok(_) => {}
    }
    refuse_symlink_components(prod).map_err(|_| "unsafe raw database path")?;
    let ledger =
        SyncLedger::open(&manifest.state_root).map_err(|e| format!("ledger error: {e}"))?;
    let _lock = OperationLock::acquire_exclusive(prod, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for writing")?;
    reconcile_promotion(&ledger, &connector.name, prod)
}

/// `_archway_rest_state` provenance keys a `rest_source` database records about itself.
const ACCOUNT_META: &str = "account_id";
const SPEC_META: &str = "spec_sha256";

/// Record the connector's account and spec inside a closed stage before promotion.
fn stamp(db: &Path, connector: &ConnectorSpec, spec: &str) -> Result<(), String> {
    RestSourceExecutor::stamp_meta(
        db,
        &connector.dataset_name,
        &[(ACCOUNT_META, &connector.account_id), (SPEC_META, spec)],
    )
    .map_err(|_| "cannot record the raw database account".into())
}

/// Whether production was written for another account than `connector`'s: by the
/// database's own stamp or, for a file that predates the stamp, by the account the ledger
/// recorded for its generation. Reads production read-only. The stamp changes only when a
/// rebuilt generation is promoted, so an interrupted rebind is detected again.
fn account_changed(
    ledger: &SyncLedger,
    connector: &ConnectorSpec,
    prod: &Path,
) -> Result<bool, String> {
    if fingerprint(prod)?.is_none() {
        return Ok(false);
    }
    let recorded =
        match RestSourceExecutor::recorded_meta(prod, &connector.dataset_name, ACCOUNT_META)
            .map_err(|_| "cannot read the raw database account")?
        {
            Some(account) => Some(account),
            None => ledger
                .raw_generation(&connector.name)
                .map_err(|e| format!("cannot read raw generation: {e}"))?
                .and_then(|g| g.account_id),
        };
    Ok(recorded.is_some_and(|account| account != connector.account_id))
}

/// The one account-rebind path of syncs and backfills. When production belongs to another
/// account than `connector`'s, discard every staging copy that is not already rebuilding
/// for the current account (the resume checkpoint and the backfill staging database, each
/// with its token) and return every backfill chunk to `pending` (the ledger first), so no
/// completion recorded against the previous production survives the switch. Production's
/// stamp changes only when the rebuilt generation is promoted, so a crash anywhere before
/// that re-detects the rebind and repeats this idempotently. Returns whether production
/// belongs to another account (the run must start from a fresh database).
fn rebind_account(
    ledger: &SyncLedger,
    connector: &ConnectorSpec,
    prod: &Path,
) -> Result<bool, String> {
    if !account_changed(ledger, connector, prod)? {
        return Ok(false);
    }
    let base = state_fingerprint(prod)?;
    // A copy seeded fresh for this account from this very production state. Everything
    // below is discarded and reset unless proven to be one; an unreadable token fails.
    let rebuilding = |token: &Path| match read_token(token) {
        TokenRead::Valid(t) => Ok(t.get("fresh") == Some(&json!(true))
            && t.get("account_id") == Some(&json!(connector.account_id))
            && t.get("base_fingerprint") == Some(&json!(base))),
        TokenRead::Absent | TokenRead::Malformed(_) => Ok(false),
        TokenRead::Unreadable(e) => Err(format!("cannot read a staging token ({})", e.kind())),
    };
    let (resume_db, resume_token) = resume_paths(prod)?;
    if !rebuilding(&resume_token)? {
        let _ = fs::remove_file(&resume_token);
        remove_db(&resume_db);
    }
    let (staged, token) = backfill_paths(prod)?;
    if !rebuilding(&token)? {
        ledger
            .reset_backfill_chunks(&connector.name, "primary", None)
            .map_err(|e| format!("cannot reset backfill chunks: {e}"))?;
        let _ = fs::remove_file(&token);
        remove_db(&staged);
    }
    Ok(true)
}

/// Whether `connector`'s production raw database belongs to another account, so its
/// backfill history must be rebuilt (the next sync or backfill runs [`rebind_account`]).
/// Read-only, under a shared lock.
pub(crate) fn rebind_pending(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    ledger: &SyncLedger,
    lock_timeout: Duration,
) -> Result<bool, String> {
    let prod = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    refuse_symlink_components(&prod).map_err(|_| "unsafe raw database path")?;
    if fingerprint(&prod)?.is_none() {
        return Ok(false);
    }
    let _lock = OperationLock::acquire_shared_readonly(&prod, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for reading")?;
    account_changed(ledger, connector, &prod)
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
    spec: Box<RestSourceSpec>,
) -> Result<Prepared, String> {
    let source = NativeSpec::Rest(spec);
    check_credentials(&source, connector, env)?;
    let scoped = source.scoped_env(env);
    let NativeSpec::Rest(spec) = source else {
        unreachable!("constructed as a rest_source above")
    };
    Ok(Prepared {
        scoped,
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
    loaded: &LoadedSpec,
) -> Result<NativeLoad, String> {
    // The invocation's one read of the spec: this run executes, stamps and records it.
    let (source, spec_sha) = (&loaded.source, loaded.sha256.clone());
    check_credentials(source, connector, env)?;
    let prod = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    if let Target::Preview(root) = target {
        let path = preview_path(manifest, connector, root, &prod)?;
        return preview(connector, env, handle, lock_timeout, source, &prod, &path);
    }
    private_parent(&prod)?;
    let _lock = OperationLock::acquire_exclusive(&prod, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for writing")?;
    let spec = match source {
        NativeSpec::Rest(spec) => spec,
        // SQL snapshots replace whole tables atomically and never stop at a cap.
        NativeSpec::Sql(spec) => return sync_sql(connector, env, handle, spec, &prod),
    };
    clean_orphans(&prod)?;
    reconcile_promotion(ledger, &connector.name, &prod)?;
    let scoped = source.scoped_env(env);
    let options = rest_options(env)?;
    // Another account's production generation is never the base of this one.
    let rebind = rebind_account(ledger, connector, &prod)?;
    let resume = Resume::new(&prod, connector, &spec_sha, rebind)?;
    let work = resume.open(&prod)?;
    let result = handle.block_on(RestSourceExecutor::sync(
        spec,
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
    if let Err(e) = stamp(&work, connector, &spec_sha) {
        resume.discard();
        return Err(e);
    }
    // The schema policy judges the staged generation; a refusal leaves production as is.
    if let Err(reason) = gate(&work) {
        resume.discard();
        load.blocked = Some(reason);
        return Ok(load);
    }
    let provenance = Provenance {
        verified: true,
        account_id: Some(connector.account_id.clone()),
        spec_sha256: Some(spec_sha),
    };
    let intent = Intent {
        connector: &connector.name,
        source: "sync",
        run_id,
        provenance: &provenance,
    };
    let sha = match promote(&work, &prod, &intent) {
        Ok(sha) => sha,
        Err(e) => {
            resume.discard();
            return Err(e);
        }
    };
    record_promotion(ledger, &prod, &intent, sha, Some(&resume.meta))?;
    resume.discard();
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

/// Remove per-run scratch copies (`<stem>.staging.<run_id>.duckdb` and their WALs) and an
/// erasure stage (`<stem>.erasure-stage.duckdb`, a full private copy of the raw data) left
/// by a killed run. Callers hold the production write lock, so no live run of this
/// database owns one, and no recovery ever reads an erasure stage (an installed one was
/// renamed onto production). Production's own WAL is never touched, and neither are the
/// durable resume checkpoint and backfill staging database: their tokens keep or discard
/// them. Failing to remove the erasure stage (other than its absence) fails the run.
fn clean_orphans(prod: &Path) -> Result<(), String> {
    remove_erasure_stage_strict(prod)?;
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
        let staged = file.starts_with(&prefix)
            && (file.ends_with(".duckdb") || file.ends_with(".duckdb.wal"));
        if staged && entry.file_type().is_ok_and(|t| t.is_file()) {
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
    /// Production's complete state (file and WAL) the copy was taken from.
    base: Option<String>,
    spec: String,
    account: String,
    dataset: String,
    /// Seeded empty (erasure registry only) because production belongs to another account.
    fresh: bool,
}

impl Resume {
    fn new(
        prod: &Path,
        connector: &ConnectorSpec,
        spec: &str,
        fresh: bool,
    ) -> Result<Self, String> {
        let mut resume = Self::bound(prod, spec.to_owned(), connector.account_id.clone(), fresh)?;
        resume.dataset.clone_from(&connector.dataset_name);
        Ok(resume)
    }

    fn bound(prod: &Path, spec: String, account: String, fresh: bool) -> Result<Self, String> {
        let (db, meta) = resume_paths(prod)?;
        Ok(Self {
            db,
            meta,
            base: state_fingerprint(prod)?,
            spec,
            account,
            dataset: "source".into(),
            fresh,
        })
    }

    fn token(&self) -> serde_json::Value {
        json!({
            "base_fingerprint": self.base,
            "spec_sha256": self.spec,
            "account_id": self.account,
            "fresh": self.fresh,
        })
    }

    /// The working copy to extract into: the still-valid checkpoint, or a fresh copy of
    /// production (a stale checkpoint, from another production state, spec or account, is
    /// deleted). When `fresh` (production belongs to another account) the copy is an
    /// empty database keeping only production's erasure registry. The token is written
    /// before extraction starts, so a crash mid-run leaves a resumable pair.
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
        if self.fresh {
            seed_fresh(prod, &self.db, &self.dataset)?;
        } else {
            copy_db(prod, &self.db)?;
        }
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

/// An empty database at `db` keeping only `prod`'s erasure registry (a partial one is
/// removed on failure).
fn seed_fresh(prod: &Path, db: &Path, dataset: &str) -> Result<(), String> {
    refuse_symlink_components(db).map_err(|_| "unsafe staging path")?;
    remove_db(db);
    let mut guard = StageGuard {
        path: db,
        armed: true,
    };
    RestSourceExecutor::seed_fresh(prod, db, dataset)
        .map_err(|_| "cannot create a fresh raw database")?;
    guard.armed = false;
    Ok(())
}

/// The durable backfill staging database of `prod` and its token.
fn backfill_paths(prod: &Path) -> Result<(PathBuf, PathBuf), String> {
    let staged = sibling(prod, "backfill")?;
    let token = staged.with_extension("json");
    refuse_symlink_components(&token).map_err(|_| "unsafe backfill staging path")?;
    Ok((staged, token))
}

/// What a connector's backfill staging token (`<stem>.backfill.json`) looks like to the
/// scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BackfillStaging {
    /// No staging token.
    Absent,
    /// A token exists (readable, or malformed: the next backfill run discards it and
    /// returns its chunks to `pending` by itself).
    Staged,
    /// A token exists but cannot be read (permissions, I/O error, a symlink, a
    /// non-regular file, or over the 1 MiB bound). No backfill run can use or discard it
    /// until an operator intervenes.
    Unreadable,
}

/// Classify the backfill staging token of `connector` without modifying anything.
pub(crate) fn backfill_staging(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
) -> BackfillStaging {
    let Ok(prod) = connector_db_path(manifest, connector) else {
        return BackfillStaging::Absent;
    };
    // A token path through a symlink (the token itself included) is refused by every
    // backfill run, never discarded: it blocks like an unreadable token.
    let Ok((_, token)) = backfill_paths(&prod) else {
        return BackfillStaging::Unreadable;
    };
    match read_token(&token) {
        TokenRead::Absent => BackfillStaging::Absent,
        TokenRead::Unreadable(_) => BackfillStaging::Unreadable,
        TokenRead::Malformed(_) | TokenRead::Valid(_) => BackfillStaging::Staged,
    }
}

/// Whether a backfill staging database awaits promotion (a failed or interrupted run).
pub(crate) fn has_pending_backfill(manifest: &StoreManifest, connector: &ConnectorSpec) -> bool {
    backfill_staging(manifest, connector) != BackfillStaging::Absent
}

/// A backfill's durable staging area, `<stem>.backfill.duckdb`. Every unit of work (a
/// whole chunk, or one sub-day interval of a bisected day) loads into a scratch copy of
/// it (`<stem>.staging.<run_id>.duckdb`) and is committed into it only when the unit
/// completed cleanly; a failed or truncated unit is discarded. Production is replaced
/// once, by [`Self::finish`], which the caller invokes only when the whole planned range
/// is complete (no failed or pending chunk, gap-free coverage, promoted cursors).
///
/// The token (`<stem>.backfill.json`) binds the staging database to the production state
/// (file and WAL) it was seeded from, the spec and the account, and lists the chunks whose
/// rows exist only there. A later run reuses it while the binding holds. Otherwise those
/// chunks go back to `pending` in the ledger before the staging database is discarded and
/// reseeded: from production, or from an empty database when production belongs to
/// another account.
pub(crate) struct BackfillStage {
    prod: PathBuf,
    staged: PathBuf,
    token: PathBuf,
    scratch: PathBuf,
    prepared: Prepared,
    dataset: String,
    connector: String,
    account: String,
    spec: String,
    base: Option<String>,
    /// Seeded empty (erasure registry only) because production belongs to another account.
    fresh: bool,
    /// Chunks completed only in the staging database.
    chunks: Vec<i64>,
    /// The staging database differs from production and must be promoted.
    dirty: bool,
    provenance: Provenance,
    _lock: OperationLock,
}

/// What reading a durable token (staging token, promotion intent) found. Only `Absent`
/// means "no token"; a token that exists but cannot be read or parsed is never mistaken
/// for a missing one.
#[derive(Debug)]
enum TokenRead<T> {
    /// No file (`NotFound`).
    Absent,
    /// The file exists (or could not even be inspected) but cannot be read: permissions,
    /// I/O error, a symlink or a non-regular file, or an oversized token.
    Unreadable(std::io::Error),
    /// Read, but not the expected JSON document.
    Malformed(String),
    Valid(T),
}

/// Read a JSON object token without ever conflating "unreadable" or "malformed" with
/// "absent". A key repeated in any object, at any depth and however it is escaped, is
/// malformed: a last-wins parse would trust whichever copy came last. Diagnostics carry
/// an error kind or a parse position, never token contents.
fn read_token(path: &Path) -> TokenRead<serde_json::Map<String, serde_json::Value>> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return TokenRead::Absent,
        Err(e) => return TokenRead::Unreadable(e),
        Ok(_) => {}
    }
    let bytes = match read_regular_file_bounded(path, 1 << 20) {
        Ok(bytes) => bytes,
        Err(archway_data_core::CoreError::Io { source, .. }) => {
            return TokenRead::Unreadable(source);
        }
        // A symlink, a non-regular file or an oversized token: refused, never read.
        Err(_) => {
            return TokenRead::Unreadable(std::io::Error::from(std::io::ErrorKind::InvalidData));
        }
    };
    let Ok(text) = std::str::from_utf8(&bytes) else {
        return TokenRead::Malformed("not UTF-8".into());
    };
    match parse_unique_json(text) {
        Ok(serde_json::Value::Object(doc)) => TokenRead::Valid(doc),
        Ok(_) => TokenRead::Malformed("not a JSON object".into()),
        Err(StrictJsonError::DuplicateKey(_)) => {
            TokenRead::Malformed("duplicate object key".into())
        }
        Err(StrictJsonError::Syntax(msg)) => TokenRead::Malformed(
            msg.rsplit_once(" at ")
                .map_or_else(|| "invalid JSON".into(), |(_, at)| at.to_owned()),
        ),
    }
}

/// Open `path`'s parent directory and `fsync(2)` it, propagating every failure (unlike
/// the best-effort directory sync of `atomic_write_0600`), so a newly created entry is
/// durable before anything depends on it.
fn sync_parent_dir(path: &Path) -> Result<(), String> {
    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|_| "cannot flush the promotion intent's directory".into())
}

/// `<stem>.backfill.json`, parsed strictly: every key [`BackfillStage::write_token`]
/// writes, no other, each with its exact type. Only a complete token's chunk list is
/// trusted; anything else is malformed.
#[derive(Debug, PartialEq, Eq)]
struct StagingToken {
    base_fingerprint: Option<String>,
    spec_sha256: String,
    account_id: String,
    fresh: bool,
    chunks: Vec<i64>,
    dirty: bool,
}

impl StagingToken {
    const KEYS: [&str; 6] = [
        "base_fingerprint",
        "spec_sha256",
        "account_id",
        "fresh",
        "chunks",
        "dirty",
    ];

    fn parse(doc: &serde_json::Map<String, serde_json::Value>) -> Option<Self> {
        if !has_exact_keys(doc, &Self::KEYS) {
            return None;
        }
        Some(Self {
            base_fingerprint: nullable(&doc["base_fingerprint"], non_empty)?,
            spec_sha256: digest(&doc["spec_sha256"])?,
            account_id: non_empty(&doc["account_id"])?,
            fresh: doc["fresh"].as_bool()?,
            chunks: doc["chunks"]
                .as_array()?
                .iter()
                .map(serde_json::Value::as_i64)
                .collect::<Option<_>>()?,
            dirty: doc["dirty"].as_bool()?,
        })
    }
}

impl BackfillStage {
    /// Lock production and open (reuse or reseed) the staging database for a run of the
    /// spec `loaded` (read once by the caller). `rebound` means this run invalidated
    /// chunks of another spec or account in the ledger, so held backfill cursors inherited
    /// from production are stale too.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open(
        manifest: &StoreManifest,
        connector: &ConnectorSpec,
        env: &HashMap<String, String>,
        lock_timeout: Duration,
        run_id: &str,
        ledger: &SyncLedger,
        rebound: bool,
        loaded: LoadedRest,
    ) -> Result<Self, String> {
        let LoadedRest { spec, sha256 } = loaded;
        let prepared = prepare_rest(connector, env, spec)?;
        let prod = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
        private_parent(&prod)?;
        let lock = OperationLock::acquire_exclusive(&prod, lock_timeout)
            .map_err(|_| "cannot lock raw DuckDB for writing")?;
        clean_orphans(&prod)?;
        // A promotion renamed over production but stopped before recording it: record it.
        reconcile_promotion(ledger, &connector.name, &prod)?;
        // After an account change nothing of production (or of the ledger's chunks) counts.
        let fresh = rebind_account(ledger, connector, &prod)?;
        let (staged, token) = backfill_paths(&prod)?;
        let scratch = sibling(&prod, &format!("staging.{run_id}"))?;
        let spec = sha256;
        let account = connector.account_id.clone();
        let base = state_fingerprint(&prod)?;
        // Anything but a definite `NotFound` counts as an existing staging database.
        let staged_exists = !matches!(
            fs::symlink_metadata(&staged),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound
        );
        // Which chunks only the staging database holds. `None`: unknown (the token is
        // malformed or incomplete, or missing beside an existing staging database), so
        // none of the ledger's completions can be trusted once staging is discarded.
        let (doc, listed) = match read_token(&token) {
            // Fail closed: the token may list chunks whose rows exist only in staging.
            TokenRead::Unreadable(e) => {
                return Err(format!(
                    "cannot read the backfill staging token ({}); staging was kept",
                    e.kind()
                ));
            }
            TokenRead::Absent if staged_exists => (None, None),
            TokenRead::Absent => (None, Some(Vec::new())),
            TokenRead::Malformed(_) => (None, None),
            TokenRead::Valid(doc) => match StagingToken::parse(&doc) {
                Some(doc) => {
                    let ids = doc.chunks.clone();
                    (Some(doc), Some(ids))
                }
                None => (None, None),
            },
        };
        // Verified only when production is a complete sync of this account *and* spec.
        let provenance =
            inherited_provenance_bound(ledger, &connector.name, &prod, &account, &spec)?;
        let valid = doc.as_ref().is_some_and(|d| {
            d.base_fingerprint == base
                && d.spec_sha256 == spec
                && d.account_id == account
                && d.fresh == fresh
        }) && fs::symlink_metadata(&staged).is_ok_and(|m| m.file_type().is_file());
        let mut stage = Self {
            prod,
            staged,
            token,
            scratch,
            prepared,
            dataset: connector.dataset_name.clone(),
            connector: connector.name.clone(),
            account,
            spec,
            base,
            fresh,
            chunks: Vec::new(),
            dirty: false,
            provenance,
            _lock: lock,
        };
        if valid && let Some(listed) = listed {
            stage.dirty = !listed.is_empty() || doc.as_ref().is_some_and(|d| d.dirty);
            stage.chunks = listed;
            return Ok(stage);
        }
        // Stale, missing or untrusted. Chunks only the discarded database held are
        // reloaded (the ledger first); when they are unknown, or after an account change
        // (nothing of production counts), every chunk is.
        let reset = match (&listed, fresh) {
            (Some(ids), false) => Some(ids.as_slice()),
            _ => None,
        };
        if reset.is_none_or(|ids| !ids.is_empty()) {
            ledger
                .reset_backfill_chunks(&stage.connector, "primary", reset)
                .map_err(|e| format!("cannot reset backfill chunks: {e}"))?;
        }
        let _ = fs::remove_file(&stage.token);
        remove_db(&stage.staged);
        if fresh {
            seed_fresh(&stage.prod, &stage.staged, &stage.dataset)?;
            stage.dirty = true;
        } else {
            copy_db(&stage.prod, &stage.staged)?;
            if fs::symlink_metadata(wal(&stage.staged)).is_ok() {
                // Units are renamed over the staging database, so it never keeps a WAL.
                RestSourceExecutor::checkpoint(&stage.staged)
                    .map_err(|_| "cannot checkpoint the backfill staging database")?;
            }
            // Held cursors loaded under another spec are stale.
            let stamped = RestSourceExecutor::recorded_meta(&stage.prod, &stage.dataset, SPEC_META)
                .map_err(|_| "cannot read the raw database spec")?;
            if stage.staged.is_file()
                && (rebound || stamped.is_some_and(|s| s != stage.spec))
                && RestSourceExecutor::clear_held_backfill_cursors(&stage.staged, &stage.dataset)
                    .map_err(|e| e.to_string())?
                    > 0
            {
                stage.dirty = true;
            }
        }
        stage.write_token()?;
        Ok(stage)
    }

    fn write_token(&self) -> Result<(), String> {
        let doc = json!({
            "base_fingerprint": self.base,
            "spec_sha256": self.spec,
            "account_id": self.account,
            "fresh": self.fresh,
            "chunks": self.chunks,
            "dirty": self.dirty,
        });
        archway_data_core::atomic_write_0600(&self.token, doc.to_string().as_bytes())
            .map_err(|_| "cannot write the backfill staging token".into())
    }

    /// Start a unit of work from the staging database.
    pub(crate) fn begin(&self) -> Result<(), String> {
        copy_db(&self.staged, &self.scratch)
    }

    /// Load one half-open UTC interval into the scratch copy. `truncated` means the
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
                &self.scratch,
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

    /// Drop the current unit of work.
    pub(crate) fn discard(&self) {
        remove_db(&self.scratch);
    }

    /// Commit the current unit into the staging database (never into production). A
    /// unit of `chunk` lists it among the chunks only the staging database holds.
    pub(crate) fn commit(&mut self, chunk: Option<i64>) -> Result<(), String> {
        let committed = seal(&self.scratch).and_then(|_| {
            if fs::symlink_metadata(wal(&self.staged)).is_ok() {
                return Err("backfill staging database has a WAL".into());
            }
            replace(&self.scratch, &self.staged)
        });
        if let Err(e) = committed {
            self.discard();
            return Err(e);
        }
        self.dirty = true;
        if let Some(id) = chunk
            && !self.chunks.contains(&id)
        {
            self.chunks.push(id);
        }
        self.write_token()
    }

    /// Whether the staging database holds backfill cursors awaiting promotion.
    pub(crate) fn has_held_cursors(&self) -> Result<bool, String> {
        RestSourceExecutor::has_held_backfill_cursors(&self.staged, &self.dataset)
            .map_err(|e| e.to_string())
    }

    /// Once completed chunks cover every day through `covered_through` without a gap,
    /// advance each stream's live cursor to the highest cursor the backfill loaded (never
    /// backwards), as one unit. A held cursor past `covered_through` is refused.
    pub(crate) fn promote_cursors(
        &mut self,
        covered_through: chrono::NaiveDate,
    ) -> Result<usize, String> {
        self.begin()?;
        let promoted = match RestSourceExecutor::promote_backfill_cursors(
            &self.prepared.spec,
            &self.scratch,
            &self.dataset,
            covered_through,
        ) {
            Ok(n) => n,
            Err(e) => {
                self.discard();
                return Err(e.to_string());
            }
        };
        self.commit(None)?;
        Ok(promoted)
    }

    /// End of a run that completed the whole planned range: stamp the account and spec,
    /// let `gate` (the schema policy) judge the staging database, then promote it over
    /// production behind a durable intent and record the generation, verified only if the
    /// generation it was seeded from is a complete sync of this account and spec. Returns
    /// the gate's refusal, if any (production untouched, staging kept). A run that changed
    /// nothing drops the staging copy and leaves production as is.
    pub(crate) fn finish(
        &mut self,
        ledger: &SyncLedger,
        run_id: &str,
        gate: Gate<'_>,
    ) -> Result<Option<String>, String> {
        if !self.dirty {
            self.drop_staging();
            return Ok(None);
        }
        RestSourceExecutor::stamp_meta(
            &self.staged,
            &self.dataset,
            &[(ACCOUNT_META, &self.account), (SPEC_META, &self.spec)],
        )
        .map_err(|_| "cannot record the raw database account")?;
        if let Err(reason) = gate(&self.staged) {
            return Ok(Some(reason));
        }
        let sha = prepare_promotion(&self.staged, &self.prod)?;
        // The checkpoint may have changed production's state: rebind the token so a crash
        // before the rename still resumes from this staging database.
        self.base = state_fingerprint(&self.prod)?;
        self.write_token()?;
        let intent = Intent {
            connector: &self.connector,
            source: "backfill",
            run_id,
            provenance: &self.provenance,
        };
        install(&self.staged, &self.prod, &intent, &sha)?;
        record_promotion(ledger, &self.prod, &intent, sha, Some(&self.token))?;
        self.chunks.clear();
        self.dirty = false;
        Ok(None)
    }

    fn drop_staging(&self) {
        let _ = fs::remove_file(&self.token);
        remove_db(&self.staged);
    }
}

impl Drop for BackfillStage {
    fn drop(&mut self) {
        // The staging database is durable; only this run's scratch copy is removed.
        remove_db(&self.scratch);
    }
}

/// Refuse a `rest_source` whose streams cannot be backfilled by date window. Reads only
/// the invocation's spec snapshot: no spec file, no credentials, no raw database.
pub(crate) fn validate_backfill_spec(loaded: &LoadedSpec) -> Result<(), String> {
    backfill_spec(loaded).map(|_| ())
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
    use crate::generation::{GenerationCheck, check_generation, inherited_provenance};

    fn intent(provenance: &Provenance) -> Intent<'_> {
        Intent {
            connector: "shop",
            source: "sync",
            run_id: "run",
            provenance,
        }
    }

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

    /// A DuckDB database holding `rows` committed only in its WAL (never checkpointed).
    fn uncheckpointed(path: &Path, rows: &[i64]) {
        let conn = duckdb::Connection::open(path).unwrap();
        conn.execute_batch(
            "PRAGMA disable_checkpoint_on_shutdown; SET checkpoint_threshold = '1GB';
             CREATE TABLE IF NOT EXISTS t (id BIGINT);",
        )
        .unwrap();
        for id in rows {
            conn.execute("INSERT INTO t VALUES (?)", [id]).unwrap();
        }
        drop(conn);
        assert!(
            has_wal(path),
            "the fixture must keep its committed rows in the WAL"
        );
    }

    fn ids(path: &Path) -> Vec<i64> {
        let conn = duckdb::Connection::open(path).unwrap();
        let mut stmt = conn.prepare("SELECT id FROM t ORDER BY id").unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<duckdb::Result<_>>()
            .unwrap()
    }

    #[test]
    fn promotion_checkpoints_the_production_wal_and_never_sets_it_aside() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        let prod = dir.join("raw.duckdb");
        uncheckpointed(&prod, &[1, 2]);
        let (db_bytes, wal_bytes) = (fs::read(&prod).unwrap(), fs::read(wal(&prod)).unwrap());

        // An orphan sweep never touches production's WAL.
        fs::write(dir.join("raw.staging.dead.duckdb"), b"orphan").unwrap();
        fs::write(dir.join("raw.staging.dead.duckdb.wal"), b"orphan").unwrap();
        clean_orphans(&prod).unwrap();
        assert!(!dir.join("raw.staging.dead.duckdb").exists());
        assert!(!dir.join("raw.staging.dead.duckdb.wal").exists());
        assert_eq!(fs::read(&prod).unwrap(), db_bytes);
        assert_eq!(fs::read(wal(&prod)).unwrap(), wal_bytes);

        // A stage that cannot be promoted (uncheckpointed) aborts before production.
        let staged = dir.join("raw.staging.x.duckdb");
        uncheckpointed(&staged, &[7]);
        let provenance = Provenance::default();
        assert!(promote(&staged, &prod, &intent(&provenance)).is_err());
        assert!(
            !intent_path(&prod).unwrap().exists(),
            "no intent before a rename"
        );
        assert_eq!(fs::read(&prod).unwrap(), db_bytes);
        assert_eq!(fs::read(wal(&prod)).unwrap(), wal_bytes);
        remove_db(&staged);

        // The checkpoint runs before the rename: if the rename then fails, production's
        // committed rows are all in its own file and nothing was set aside.
        let blocked = dir.join("blocked.duckdb");
        uncheckpointed(&blocked, &[5]);
        flush_production_wal(&blocked).unwrap();
        assert!(!wal(&blocked).exists());
        assert!(replace(&dir.join("missing.duckdb"), &blocked).is_err());
        assert_eq!(ids(&blocked), [5]);

        // A clean promotion: production's WAL frames are merged into its file first,
        // then the stage replaces it; no WAL is left or renamed anywhere.
        let stage = dir.join("raw.staging.y.duckdb");
        let conn = duckdb::Connection::open(&stage).unwrap();
        conn.execute_batch(
            "CREATE TABLE t AS SELECT 1 AS id UNION ALL SELECT 2 UNION ALL SELECT 3",
        )
        .unwrap();
        drop(conn);
        let sha = promote(&stage, &prod, &intent(&provenance)).unwrap();
        assert_eq!(sha, file_sha256(&prod).unwrap());
        // The intent outlives the rename until the generation is recorded.
        let TokenRead::Valid(written) = read_token(&intent_path(&prod).unwrap()) else {
            panic!("the intent was not written");
        };
        assert_eq!(written["sha256"], json!(sha));
        assert!(!wal(&prod).exists());
        assert!(!stage.exists());
        assert_eq!(ids(&prod), [1, 2, 3]);
        let leftovers: Vec<String> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains("retired"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    #[test]
    fn a_failed_production_checkpoint_aborts_before_the_rename() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        // A WAL DuckDB cannot replay: the checkpoint fails, so nothing is replaced.
        let prod = dir.join("raw.duckdb");
        let conn = duckdb::Connection::open(&prod).unwrap();
        conn.execute_batch("CREATE TABLE t AS SELECT 1 AS id")
            .unwrap();
        drop(conn);
        fs::write(wal(&prod), b"not a duckdb wal").unwrap();
        let before = (fs::read(&prod).unwrap(), fs::read(wal(&prod)).unwrap());
        let stage = dir.join("raw.staging.x.duckdb");
        let conn = duckdb::Connection::open(&stage).unwrap();
        conn.execute_batch("CREATE TABLE t AS SELECT 2 AS id")
            .unwrap();
        drop(conn);
        let provenance = Provenance::default();
        assert!(promote(&stage, &prod, &intent(&provenance)).is_err());
        assert!(stage.exists(), "the stage was never renamed");
        assert!(!intent_path(&prod).unwrap().exists());
        assert_eq!(fs::read(wal(&prod)).unwrap(), before.1);
    }

    #[test]
    fn a_resume_checkpoint_is_bound_to_generation_spec_and_account() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        let prod = dir.join("raw.duckdb");
        fs::write(&prod, b"generation").unwrap();
        let resume =
            |account: &str| Resume::bound(&prod, "spec".into(), account.into(), false).unwrap();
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
        let other = Resume::bound(&prod, "spec2".into(), "b".into(), false).unwrap();
        assert_eq!(fs::read(other.open(&prod).unwrap()).unwrap(), b"generation");
        // Nor a changed production generation.
        let spec2 = || Resume::bound(&prod, "spec2".into(), "b".into(), false).unwrap();
        fs::write(&work, b"generation+c").unwrap();
        fs::write(&prod, b"generation-2").unwrap();
        assert_eq!(
            fs::read(spec2().open(&prod).unwrap()).unwrap(),
            b"generation-2"
        );
        // Nor a commit that changed only production's WAL.
        fs::write(&work, b"generation+d").unwrap();
        fs::write(wal(&prod), b"committed frame").unwrap();
        assert_eq!(
            fs::read(spec2().open(&prod).unwrap()).unwrap(),
            b"generation-2"
        );
        assert_eq!(fs::read(wal(&work)).unwrap(), b"committed frame");
        fs::write(&work, b"generation+e").unwrap();
        fs::write(wal(&prod), b"committed frame 2").unwrap();
        assert_ne!(
            fs::read(spec2().open(&prod).unwrap()).unwrap(),
            b"generation+e"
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

    #[test]
    fn token_reads_never_conflate_unreadable_or_malformed_with_absent() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        let token = dir.join("raw.backfill.json");
        assert!(matches!(read_token(&token), TokenRead::Absent));
        fs::write(&token, b"{not json").unwrap();
        assert!(matches!(read_token(&token), TokenRead::Malformed(_)));
        fs::write(&token, b"[1]").unwrap();
        assert!(matches!(read_token(&token), TokenRead::Malformed(_)));
        let parsed = |doc: &serde_json::Value| {
            fs::write(&token, doc.to_string()).unwrap();
            let TokenRead::Valid(doc) = read_token(&token) else {
                panic!("a JSON object token");
            };
            StagingToken::parse(&doc)
        };
        let complete = json!({"base_fingerprint": null, "spec_sha256": "a".repeat(64),
                              "account_id": "shop", "fresh": false, "chunks": [1, 2],
                              "dirty": true});
        assert_eq!(parsed(&complete).map(|t| t.chunks), Some(vec![1, 2]));
        // A chunk list alone, a list that is not all chunk ids, a missing, mistyped or
        // unknown field, or a malformed digest: never a trustworthy list.
        assert_eq!(parsed(&json!({"chunks": [1, 2]})), None);
        assert_eq!(parsed(&json!({"chunks": []})), None);
        let variants = [
            ("chunks", json!([1, "x"])),
            ("chunks", json!([1.5])),
            ("spec_sha256", json!("spec")),
            ("spec_sha256", json!(null)),
            ("account_id", json!("")),
            ("account_id", json!(null)),
            ("base_fingerprint", json!(7)),
            ("fresh", json!("false")),
            ("dirty", json!(null)),
            ("extra", json!(1)),
        ];
        for (key, value) in variants {
            let mut doc = complete.clone();
            doc[key] = value;
            assert_eq!(parsed(&doc), None, "{doc}");
        }
        for key in StagingToken::KEYS {
            let mut doc = complete.clone();
            doc.as_object_mut().unwrap().remove(key);
            assert_eq!(parsed(&doc), None, "missing {key}");
        }
        // A symlinked token is refused, never followed and never "absent".
        let link = dir.join("link.json");
        std::os::unix::fs::symlink(&token, &link).unwrap();
        assert!(matches!(read_token(&link), TokenRead::Unreadable(_)));
        fs::set_permissions(&token, fs::Permissions::from_mode(0o000)).unwrap();
        if File::open(&token).is_err() {
            let TokenRead::Unreadable(e) = read_token(&token) else {
                panic!("an unreadable token");
            };
            assert_eq!(e.kind(), std::io::ErrorKind::PermissionDenied);
        }
        fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();
    }

    #[test]
    fn a_token_repeating_any_key_at_any_depth_is_malformed() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        let token = dir.join("raw.promote-intent.json");
        let read = |text: &str| {
            fs::write(&token, text).unwrap();
            read_token(&token)
        };
        assert!(matches!(read(r#"{"chunks":[1]}"#), TokenRead::Valid(_)));
        for text in [
            r#"{"chunks":[1],"chunks":[]}"#,
            r#"{"chunks":[1],"\u0063hunks":[]}"#,
            r#"{"\u0073ha256":"a","s\u0068a256":"b"}"#,
            r#"{"outer":{"inner":{"k":1,"k":1}}}"#,
            r#"{"list":[{"a":1},{"b":2,"\u0062":3}]}"#,
        ] {
            let TokenRead::Malformed(why) = read(text) else {
                panic!("{text} was trusted");
            };
            assert_eq!(why, "duplicate object key", "{text}");
        }
        // Distinct keys that only look alike are accepted.
        assert!(matches!(
            read(r#"{"a":{"k":1},"b":{"k":1}}"#),
            TokenRead::Valid(_)
        ));
        // Syntax diagnostics name a position, never token contents.
        let TokenRead::Malformed(why) = read(r#"{"secret-looking-key" 1}"#) else {
            panic!("invalid JSON was trusted");
        };
        assert!(why.starts_with("line 1 column"), "{why}");
        assert!(!why.contains("secret"), "{why}");
        fs::write(&token, b"{\"k\":\"\xff\"}").unwrap();
        assert!(matches!(read_token(&token), TokenRead::Malformed(_)));
    }

    #[test]
    fn the_strict_intent_directory_sync_propagates_errors() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        assert!(sync_parent_dir(&dir.join("raw.promote-intent.json")).is_ok());
        // A directory that cannot be opened is an error, never silently skipped.
        let missing = dir.join("gone").join("raw.promote-intent.json");
        assert!(sync_parent_dir(&missing).is_err());
        let locked = dir.join("locked");
        fs::create_dir(&locked).unwrap();
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
        if File::open(&locked).is_err() {
            assert!(sync_parent_dir(&locked.join("raw.promote-intent.json")).is_err());
        }
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn a_failed_intent_directory_sync_aborts_before_the_rename() {
        let dir = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(dir.path()).unwrap();
        // Production sits in a directory whose entries can be written but not listed
        // (opened for the fsync): the strict sync fails, so nothing is renamed.
        let raw = dir.join("raw");
        fs::create_dir(&raw).unwrap();
        let prod = raw.join("sales.duckdb");
        fs::write(&prod, b"production").unwrap();
        let staged = dir.join("staged.duckdb");
        fs::write(&staged, b"stage").unwrap();
        fs::set_permissions(&raw, fs::Permissions::from_mode(0o300)).unwrap();
        let unsyncable = File::open(&raw).is_err();
        let provenance = Provenance::default();
        let result = install(&staged, &prod, &intent(&provenance), "sha");
        fs::set_permissions(&raw, fs::Permissions::from_mode(0o700)).unwrap();
        if unsyncable {
            assert!(result.is_err());
            assert_eq!(fs::read(&prod).unwrap(), b"production");
            assert!(staged.exists(), "the stage was renamed");
            assert!(!intent_path(&prod).unwrap().exists());
        }
    }

    #[test]
    fn secret_discovery_and_execution_share_one_spec_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let spec_path = root.join("source.json");
        let spec = |env: &str| {
            json!({"schema": "archway.rest-source/1", "name": "sales",
                   "base_url": "https://api.example.com", "auth": {"type": "bearer", "env": env},
                   "streams": [{"name": "orders", "path": "/orders"}]})
            .to_string()
        };
        fs::write(&spec_path, spec("LOADED_TOKEN")).unwrap();
        let loaded_bytes = fs::read(&spec_path).unwrap();
        let doc = json!({
            "schema": "archway.sync-manifest/2", "merchant_id": "m", "store_timezone": "UTC",
            "work_root": root.join("work"), "state_root": root.join("state"),
            "receipt_dir": root.join("receipts"),
            "destination": {"kind": "duckdb", "raw_subdir": "duckdb"},
            "connectors": [{"name": "sales", "kind": "rest_source", "spec_path": spec_path,
                            "dataset_name": "source", "database_filename": "sales.duckdb",
                            "schedule": {"interval_seconds": 600}}],
        });
        let path = root.join("store-manifest.json");
        fs::write(&path, doc.to_string()).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let manifest = archway_data_manifest::load_manifest(&path).unwrap();
        let snapshots = SpecSnapshots::load(&manifest);
        // The file changes after the invocation loaded it.
        fs::write(&spec_path, spec("EDITED_TOKEN")).unwrap();
        let connector = &manifest.connectors[0];
        let names = NativeSpec::manifest_secrets_from(&manifest, |c| snapshots.source(c));
        assert!(names.contains("LOADED_TOKEN"), "{names:?}");
        assert!(!names.contains("EDITED_TOKEN"), "{names:?}");
        // Execution gets that same snapshot: its credentials and its digest.
        let loaded = snapshots.get(connector).unwrap();
        assert_eq!(loaded.source.required_env_names(), ["LOADED_TOKEN"]);
        assert_eq!(
            loaded.sha256,
            format!("{:x}", Sha256::digest(&loaded_bytes))
        );
        assert_eq!(loaded.binding(connector).spec_sha256, loaded.sha256);
        // A spec that failed to load reports a content-free error at the point of use.
        fs::write(&spec_path, b"{\"secret\": \"do-not-echo\"").unwrap();
        let broken = SpecSnapshots::load(&manifest);
        let err = broken.get(connector).err().unwrap();
        assert!(!err.contains("do-not-echo"), "{err}");
        assert!(broken.source(connector).is_none());
    }
}
