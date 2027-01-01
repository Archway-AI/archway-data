//! Raw DuckDB generations: the digest and identity of the file a verified writer last
//! produced, and whether it descends from a complete sync. Shared by native loads,
//! backfills, webhooks and standalone `publish`.

use std::fs::{self, File};
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use archway_data_ledger::{RawGeneration, SyncLedger};
use chrono::Utc;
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
