//! Raw DuckDB generations: the digest and identity of the file a verified writer last
//! produced, and whether it descends from a complete sync. Shared by native loads,
//! backfills, webhooks and standalone `publish`.
//!
//! This module also owns the one promotion and recovery implementation every writer
//! uses (syncs, backfills, `erasure verify-legacy-key`, the webhook flush and standalone
//! `publish`): the `<stem>.promote-intent.json` format, WAL normalization, the durable
//! install, the ledger commitment, strict stage removal and the recovery of a promotion
//! a crash interrupted.

use std::fs::{self, File};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use archway_data_core::json_strict::{StrictJsonError, parse_unique_json};
use archway_data_core::{
    CoreError, atomic_write_0600, read_regular_file_bounded, refuse_symlink_components,
};
use archway_data_ledger::{RawGeneration, SyncLedger};
use archway_data_rest::RestSourceExecutor;
use chrono::Utc;
use serde_json::json;
use sha2::{Digest, Sha256};

/// Whether `path` has a non-empty WAL sidecar (uncheckpointed writes).
pub(crate) fn has_wal(path: &Path) -> bool {
    let mut wal = path.as_os_str().to_owned();
    wal.push(".wal");
    fs::symlink_metadata(PathBuf::from(wal)).is_ok_and(|m| m.len() > 0 || !m.file_type().is_file())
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

/// Identity of the complete on-disk state of a database: [`fingerprint`] of the main file
/// plus its companion `.wal` (presence, length and SHA-256). A commit that lands only in
/// the WAL changes it even when the main file is untouched, so anything derived from the
/// database (a resume checkpoint, a backfill staging copy) is bound to every committed
/// write. `None` when neither file exists.
// `tests/webhooks.rs` compiles this module without the native loader.
#[cfg_attr(test, allow(dead_code))]
pub(crate) fn state_fingerprint(path: &Path) -> Result<Option<String>, String> {
    let main = fingerprint(path)?;
    let mut wal = path.as_os_str().to_owned();
    wal.push(".wal");
    let wal = PathBuf::from(wal);
    let wal = match fs::symlink_metadata(&wal) {
        Ok(meta) if meta.file_type().is_file() => {
            Some(format!("{}:{}", meta.len(), file_sha256(&wal)?))
        }
        Ok(_) => return Err("raw database WAL is not a regular file".into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => return Err("cannot inspect raw database WAL".into()),
    };
    Ok(match (main, wal) {
        (None, None) => None,
        (main, wal) => Some(format!(
            "{}|wal:{}",
            main.as_deref().unwrap_or("absent"),
            wal.as_deref().unwrap_or("absent")
        )),
    })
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

/// Where a generation's completeness comes from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Provenance {
    /// A complete sync produced it, or it was written on top of such a generation.
    pub verified: bool,
    pub account_id: Option<String>,
    pub spec_sha256: Option<String>,
}

/// Record `path` as the connector's current raw generation. `sha` is the digest computed
/// before promotion (hashing again otherwise).
pub(crate) fn record_generation(
    ledger: &SyncLedger,
    connector: &str,
    run_id: &str,
    source: &str,
    path: &Path,
    sha: Option<String>,
    provenance: &Provenance,
) -> Result<(), String> {
    let fingerprint = fingerprint(path)?.ok_or("raw database missing after promotion")?;
    let db_bytes = fs::metadata(path)
        .map_err(|_| "cannot inspect raw database")?
        .len();
    // A WAL means the main file alone is not the content: never vouch for it.
    let verified = provenance.verified && !has_wal(path);
    let generation_sha256 = match sha {
        Some(sha) => sha,
        None => file_sha256(path)?,
    };
    ledger
        .record_raw_generation(&RawGeneration {
            connector_name: connector.to_owned(),
            run_id: run_id.to_owned(),
            generation_sha256,
            fingerprint,
            db_bytes: i64::try_from(db_bytes).unwrap_or(i64::MAX),
            source: source.to_owned(),
            recorded_at_utc: archway_data_core::pyfmt::py_isoformat_utc(&Utc::now()),
            complete_sync_verified: verified,
            account_id: provenance.account_id.clone(),
            spec_sha256: provenance.spec_sha256.clone(),
        })
        .map_err(|e| format!("cannot record raw generation: {e}"))
}

/// How a raw database compares with the ledger's recorded generation.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum GenerationCheck {
    /// The file is byte-identical to the last recorded generation (and checkpointed).
    Verified(Box<RawGeneration>),
    /// No generation was ever recorded (or there is no ledger).
    Unrecorded,
    /// The file differs from the last recorded generation, is missing, or carries an
    /// uncheckpointed WAL.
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
    if has_wal(path) {
        return Ok(GenerationCheck::Mismatch);
    }
    if current == recorded.fingerprint || file_sha256(path)? == recorded.generation_sha256 {
        Ok(GenerationCheck::Verified(Box::new(recorded)))
    } else {
        Ok(GenerationCheck::Mismatch)
    }
}

/// The provenance an in-place writer (backfill, webhook) inherits from the generation
/// at `path`: verified only when that file is exactly a recorded, verified generation
/// of the same account. Writers never fabricate a verified generation.
pub(crate) fn inherited_provenance(
    ledger: &SyncLedger,
    connector: &str,
    path: &Path,
    account_id: Option<&str>,
) -> Result<Provenance, String> {
    Ok(match check_generation(ledger, connector, path)? {
        GenerationCheck::Verified(g) => Provenance {
            verified: g.complete_sync_verified
                && account_id
                    .is_none_or(|current| g.account_id.as_deref().is_none_or(|a| a == current)),
            account_id: account_id.map(str::to_owned).or(g.account_id),
            spec_sha256: g.spec_sha256,
        },
        GenerationCheck::Unrecorded | GenerationCheck::Mismatch => Provenance {
            verified: false,
            account_id: account_id.map(str::to_owned),
            spec_sha256: None,
        },
    })
}

/// The provenance a backfill run of `account_id` under the spec digest `spec_sha256`
/// inherits from the generation at `path`: verified only when that file is exactly a
/// recorded, complete-sync verified generation of the same account *and* spec. A backfill
/// under another spec is never a complete sync of it, so it stays unverified until a
/// complete sync runs under that spec.
#[cfg_attr(test, allow(dead_code))]
pub(crate) fn inherited_provenance_bound(
    ledger: &SyncLedger,
    connector: &str,
    path: &Path,
    account_id: &str,
    spec_sha256: &str,
) -> Result<Provenance, String> {
    let verified = match check_generation(ledger, connector, path)? {
        GenerationCheck::Verified(g) => {
            g.complete_sync_verified
                && g.account_id.as_deref() == Some(account_id)
                && g.spec_sha256.as_deref() == Some(spec_sha256)
        }
        GenerationCheck::Unrecorded | GenerationCheck::Mismatch => false,
    };
    Ok(Provenance {
        verified,
        account_id: Some(account_id.to_owned()),
        spec_sha256: Some(spec_sha256.to_owned()),
    })
}

/// The recorded generation a standalone publish may vouch for: complete-sync verified,
/// and synced for the connector's current `account_id` and source spec digest. `Err`
/// carries the refusal; the caller still digests the exact bytes it publishes.
// `tests/webhooks.rs` compiles this module without the publisher.
#[cfg_attr(test, allow(dead_code))]
pub(crate) fn verify(
    ledger: &SyncLedger,
    connector: &str,
    account_id: &str,
    spec_sha256: &str,
) -> Result<Result<RawGeneration, String>, String> {
    let Some(recorded) = ledger
        .raw_generation(connector)
        .map_err(|e| format!("cannot read raw generation: {e}"))?
    else {
        return Ok(Err(format!(
            "no complete-sync generation is recorded for connector {connector}, so the raw \
             database's completeness is unknown; run a complete sync, or pass \
             --allow-unverified-generation"
        )));
    };
    if !recorded.complete_sync_verified {
        return Ok(Err(format!(
            "raw database of connector {connector} was not produced by a verified complete \
             sync (it was written on top of an unverified generation); run a complete sync, \
             or pass --allow-unverified-generation"
        )));
    }
    // A generation of another account or spec is not this connector's data.
    if recorded.account_id.as_deref() != Some(account_id) {
        return Ok(Err(format!(
            "the recorded raw generation of connector {connector} was synced for another \
             account_id; run a complete sync, or pass --allow-unverified-generation"
        )));
    }
    if recorded.spec_sha256.as_deref() != Some(spec_sha256) {
        return Ok(Err(format!(
            "the recorded raw generation of connector {connector} was synced with another \
             source spec; run a complete sync, or pass --allow-unverified-generation"
        )));
    }
    Ok(Ok(recorded))
}

// ---------------------------------------------------------------------------------------
// Promotion and recovery.

/// The intent source of `erasure verify-legacy-key`. Its stage is a full private copy of
/// the raw data, so it is removed strictly before the intent that names it.
pub(crate) const ERASURE_SOURCE: &str = "erasure";

/// `<path>.wal`, DuckDB's write-ahead log of `path`.
pub(crate) fn wal_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".wal");
    PathBuf::from(name)
}

/// `<stem>.<suffix>` beside the raw database `prod`.
fn beside(prod: &Path, suffix: &str) -> Result<PathBuf, String> {
    let name = prod
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("invalid raw database name")?;
    let stem = name.strip_suffix(".duckdb").unwrap_or(name);
    Ok(prod.with_file_name(format!("{stem}.{suffix}")))
}

/// `<stem>.promote-intent.json` beside production.
pub(crate) fn intent_path(prod: &Path) -> Result<PathBuf, String> {
    let path = beside(prod, "promote-intent.json")?;
    refuse_symlink_components(&path).map_err(|_| "unsafe promotion intent path")?;
    Ok(path)
}

/// The stage `erasure verify-legacy-key` installs over `prod`,
/// `<stem>.erasure-stage.duckdb` (removing it unlinks a symlink, never its target).
pub(crate) fn erasure_stage_path(prod: &Path) -> Result<PathBuf, String> {
    beside(prod, "erasure-stage.duckdb")
}

/// Remove the database `path` and its WAL, tolerating only absence. A symlink is
/// unlinked, never followed. Any other failure is returned, so whoever removes a stage
/// before clearing the state that names it keeps that state on failure.
pub(crate) fn remove_db_files_strict(path: &Path) -> Result<(), String> {
    for file in [wal_path(path), path.to_path_buf()] {
        match fs::remove_file(&file) {
            Err(e) if e.kind() != ErrorKind::NotFound => {
                return Err(format!(
                    "cannot remove a staged raw database ({})",
                    e.kind()
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Remove the single file `path` (a staging token, a promotion intent), tolerating only
/// absence. A symlink is unlinked, never followed. Any other failure is returned with
/// `what` and the error kind, so the state that depends on the file is kept.
pub(crate) fn remove_file_strict(path: &Path, what: &str) -> Result<(), String> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != ErrorKind::NotFound => {
            Err(format!("cannot remove the {what} ({})", e.kind()))
        }
        _ => Ok(()),
    }
}

/// What reading a durable token (staging token, promotion intent) found. Only `Absent`
/// means "no token"; a token that exists but cannot be read or parsed is never mistaken
/// for a missing one.
#[derive(Debug)]
pub(crate) enum TokenRead<T> {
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
pub(crate) fn read_token(path: &Path) -> TokenRead<serde_json::Map<String, serde_json::Value>> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => return TokenRead::Absent,
        Err(e) => return TokenRead::Unreadable(e),
        Ok(_) => {}
    }
    let bytes = match read_regular_file_bounded(path, 1 << 20) {
        Ok(bytes) => bytes,
        Err(CoreError::Io { source, .. }) => {
            return TokenRead::Unreadable(source);
        }
        // A symlink, a non-regular file or an oversized token: refused, never read.
        Err(_) => {
            return TokenRead::Unreadable(std::io::Error::from(ErrorKind::InvalidData));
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

/// Whether `s` is a SHA-256 digest exactly as `{:x}` formats one: 64 lowercase hex digits.
fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Whether `doc` has exactly the keys `keys`: none missing, none unknown.
pub(crate) fn has_exact_keys(
    doc: &serde_json::Map<String, serde_json::Value>,
    keys: &[&str],
) -> bool {
    doc.len() == keys.len() && keys.iter().all(|key| doc.contains_key(*key))
}

/// A required non-empty string.
pub(crate) fn non_empty(value: &serde_json::Value) -> Option<String> {
    value.as_str().filter(|s| !s.is_empty()).map(str::to_owned)
}

/// A required key holding `null` or a value `parse` accepts (`None` when neither).
pub(crate) fn nullable<T>(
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
pub(crate) fn digest(value: &serde_json::Value) -> Option<String> {
    value
        .as_str()
        .filter(|s| is_sha256_hex(s))
        .map(str::to_owned)
}

/// What a promotion installs, recorded durably before its rename so a crash between the
/// rename and the ledger write is reconciled instead of leaving an unrecorded generation.
pub(crate) struct Intent<'a> {
    pub connector: &'a str,
    /// `sync`, `backfill` or [`ERASURE_SOURCE`]: which run staged the generation.
    pub source: &'a str,
    pub run_id: &'a str,
    pub provenance: &'a Provenance,
}

const MALFORMED_INTENT: &str = "the promotion intent is malformed; it was kept for recovery";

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

/// The token of the run that staged an intent of `source`, removed once its generation
/// is recorded: `<stem>.resume.json` of a sync, `<stem>.backfill.json` of a backfill,
/// none for an erasure. `Err` for a source no promotion writes.
fn run_token(prod: &Path, source: &str) -> Result<Option<PathBuf>, String> {
    let suffix = match source {
        "sync" => "resume.json",
        "backfill" => "backfill.json",
        ERASURE_SOURCE => return Ok(None),
        _ => return Err(MALFORMED_INTENT.into()),
    };
    let token = beside(prod, suffix)?;
    refuse_symlink_components(&token).map_err(|_| "unsafe staging token path")?;
    Ok(Some(token))
}

/// Open `path`'s parent directory and `fsync(2)` it, propagating every failure (unlike
/// the best-effort directory sync of `atomic_write_0600`), so a newly created entry is
/// durable before anything depends on it.
pub(crate) fn sync_parent_dir(path: &Path) -> Result<(), String> {
    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|_| "cannot flush the promotion intent's directory".into())
}

/// Merge every committed frame of production's WAL into its own file (DuckDB's
/// `FORCE CHECKPOINT`), so replacing or copying the file never discards or orphans a
/// committed write. Fails, leaving production as it is, when the checkpoint fails or a
/// WAL survives it.
pub(crate) fn flush_production_wal(prod: &Path) -> Result<(), String> {
    match fs::symlink_metadata(wal_path(prod)) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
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
    match fs::remove_file(wal_path(prod)) {
        Err(e) if e.kind() != ErrorKind::NotFound => {
            Err("cannot remove the empty production raw WAL".into())
        }
        _ => Ok(()),
    }
}

/// Flush a closed, checkpointed stage to disk and return its SHA-256.
pub(crate) fn seal(staged: &Path) -> Result<String, String> {
    if has_wal(staged) {
        return Err("staged raw database was not checkpointed".into());
    }
    // Only an empty WAL can be left; it must not outlive the stage's rename.
    match fs::remove_file(wal_path(staged)) {
        Err(e) if e.kind() != ErrorKind::NotFound => {
            return Err("cannot remove the empty staged raw WAL".into());
        }
        _ => {}
    }
    File::open(staged)
        .and_then(|f| f.sync_all())
        .map_err(|_| "cannot flush staged raw database")?;
    file_sha256(staged)
}

/// Seal the closed stage and merge production's committed WAL frames into its file;
/// returns the stage's SHA-256. Any failure leaves production as it was.
pub(crate) fn prepare_promotion(staged: &Path, prod: &Path) -> Result<String, String> {
    let sha = seal(staged)?;
    flush_production_wal(prod)?;
    Ok(sha)
}

/// An erasure's stage is a full private copy of the raw data: a promotion that fails
/// before its rename removes it, strictly. Other stages belong to their run's token.
fn discard_erasure_stage(staged: &Path, intent: &Intent<'_>) -> Result<(), String> {
    if intent.source == ERASURE_SOURCE {
        remove_db_files_strict(staged)?;
    }
    Ok(())
}

/// Durably write the intent (fsynced), `rename(2)` the stage over production and fsync
/// the directory. A failure before the rename removes the intent again, an erasure's
/// stage strictly first: if that stage cannot be removed, the intent stays so the next
/// run fails closed on it. Once the rename happened the intent stays until the
/// generation is recorded.
pub(crate) fn install(
    staged: &Path,
    prod: &Path,
    intent: &Intent<'_>,
    sha: &str,
) -> Result<(), String> {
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
    let abort = |error: String| match discard_erasure_stage(staged, intent) {
        Err(kept) => kept,
        Ok(()) => {
            let _ = fs::remove_file(&path);
            error
        }
    };
    atomic_write_0600(&path, doc.to_string().as_bytes())
        .map_err(|_| abort("cannot write the promotion intent".into()))?;
    // The intent's directory entry must be durable before production is replaced, or a
    // crash could leave a renamed generation with no intent to reconcile it.
    sync_parent_dir(&path).map_err(&abort)?;
    fs::rename(staged, prod).map_err(|_| abort("cannot promote staged raw database".into()))?;
    File::open(prod.parent().ok_or("missing raw directory")?)
        .and_then(|d| d.sync_all())
        .map_err(|_| "cannot flush raw directory".into())
}

/// Atomically replace `prod` with the closed, checkpointed `staged` database behind a
/// durable intent and return the promoted generation's SHA-256. Production's committed
/// WAL frames are checkpointed into it first; any failure before the rename leaves
/// production as it was.
pub(crate) fn promote(staged: &Path, prod: &Path, intent: &Intent<'_>) -> Result<String, String> {
    let sha = match prepare_promotion(staged, prod) {
        Ok(sha) => sha,
        Err(e) => {
            discard_erasure_stage(staged, intent)?;
            return Err(e);
        }
    };
    install(staged, prod, intent, &sha)?;
    Ok(sha)
}

/// Record the installed generation in the ledger, then remove the run's `token` (if it
/// has one) and the intent, strictly and in that order: until the ledger write succeeded
/// the intent is what lets a restart record it, and until the token is gone the intent is
/// what lets a restart remove it. A removal that fails (anything but absence) fails the
/// caller with the intent still on disk, so the next writer's recovery re-records the
/// same generation and retries both removals.
pub(crate) fn record_promotion(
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
        remove_file_strict(
            token,
            "promoted run's staging token; the promotion intent was kept for recovery",
        )?;
    }
    remove_file_strict(&intent_path(prod)?, "promotion intent")
}

/// The ledger a recovery records into: one the run already holds, or the state root to
/// open it from only when there is a generation to record (so a command that records
/// nothing never writes the ledger).
pub(crate) enum LedgerAccess<'a> {
    // `tests/webhooks.rs` compiles this module without the native loader.
    #[cfg_attr(test, allow(dead_code))]
    Open(&'a SyncLedger),
    StateRoot(&'a Path),
}

impl LedgerAccess<'_> {
    pub(crate) fn with<T>(
        &self,
        f: impl FnOnce(&SyncLedger) -> Result<T, String>,
    ) -> Result<T, String> {
        match self {
            Self::Open(ledger) => f(ledger),
            Self::StateRoot(root) => {
                f(&SyncLedger::open(root).map_err(|e| format!("ledger error: {e}"))?)
            }
        }
    }
}

/// Finish a promotion a crash interrupted between its rename and its ledger write: when
/// `prod` is exactly the digest its intent names (and carries no WAL), record that
/// generation with the intent's provenance, then drop the run's now-promoted token and
/// the intent. An intent production does not match (a crash before the rename) is
/// dropped without recording anything ([`recover_interrupted_promotion`] removed any
/// erasure stage first). An intent that
/// exists but cannot be read, is not a complete, exactly typed intent ([`IntentDoc`]), or
/// names another connector is kept untouched on disk and fails the caller: it is the
/// only provenance of a possibly installed generation. Callers hold the production write
/// lock.
fn reconcile_promotion(
    ledger: &LedgerAccess<'_>,
    connector: &str,
    prod: &Path,
) -> Result<(), String> {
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
    let token = run_token(prod, &doc.source)?;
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
        return ledger
            .with(|ledger| record_promotion(ledger, prod, &intent, doc.sha256, token.as_deref()));
    }
    // Production is not the generation the intent names: its rename never happened.
    remove_file_strict(&path, "promotion intent")
}

/// The one recovery every writer of `prod` runs, under its write lock, before it reads
/// or replaces the raw database. An erasure stage (a full private copy of the raw data
/// left by a run killed before its rename) is removed first, strictly: no recovery ever
/// reads one (an installed stage was renamed onto production), and if it cannot be
/// removed the caller fails with any promotion intent still on disk. Only then is a
/// pending intent reconciled ([`reconcile_promotion`]), so a stage never outlives the
/// intent that names it, nor an intent that cannot be reconciled.
pub(crate) fn recover_interrupted_promotion(
    ledger: &LedgerAccess<'_>,
    connector: &str,
    prod: &Path,
) -> Result<(), String> {
    remove_db_files_strict(&erasure_stage_path(prod)?)?;
    reconcile_promotion(ledger, connector, prod)
}
