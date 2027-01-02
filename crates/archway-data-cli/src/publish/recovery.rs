//! Verify raw generations, locate replay journals and assemble scrubbed CLI outcomes.
use std::fs::DirBuilder;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};

use archway_data_core::{refuse_symlink, scrub_str, secrets::scrub_protocol_json};
use archway_data_destinations::{
    DestinationError, DestinationPublishReceipt, TransportError, TransportFailure,
};
use archway_data_manifest::{ConnectorKind, ConnectorSpec, StoreManifest};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::PublishOutcome;
use crate::util::CliError;

/// Directory under `state_root` holding one durable journal per remote Iceberg destination.
const PUBLISH_JOURNALS_DIR: &str = "publish-journals";

/// A transport error raised while attaching a live transport (before any publish step).
pub(super) fn transport_error(
    operation: &'static str,
) -> impl Fn(TransportError) -> DestinationError {
    move |e| {
        DestinationError::Transport(TransportFailure {
            operation,
            code: e.code,
        })
    }
}

/// Exit code for a destination error.
fn exit_code(e: &DestinationError) -> i32 {
    match e {
        DestinationError::MissingEnv(_) | DestinationError::TransportUnavailable(_) => 3,
        DestinationError::InvalidConfig(_)
        | DestinationError::Symlink(_)
        | DestinationError::Unsupported(_) => 2,
        _ => 1,
    }
}

/// A private `0600` copy of a verified raw database whose exact bytes were digested; the
/// destination publishes this copy, never the live file. Removed on drop.
pub(super) struct VerifiedSnapshot {
    dir: PathBuf,
    pub(super) path: PathBuf,
}

impl Drop for VerifiedSnapshot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A fresh owner-only directory for one snapshot under `<work_root>/.publish-snapshots`.
fn snapshot_dir(manifest: &StoreManifest) -> Result<PathBuf, CliError> {
    let root = private_dir(&manifest.work_root, &[Path::new(".publish-snapshots")])
        .map_err(|e| CliError::failure(e.to_string()))?;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let dir = root.join(format!("{}-{nanos}", std::process::id()));
    DirBuilder::new()
        .mode(0o700)
        .create(&dir)
        .map_err(|_| CliError::failure("cannot create publish snapshot directory"))?;
    Ok(dir)
}

/// Copy `source` into a brand-new `0600` file (never following a symlink).
fn copy_snapshot(source: &Path, to: &Path) -> Result<(), CliError> {
    use std::os::unix::fs::OpenOptionsExt;
    let fail = |_| CliError::failure("cannot snapshot the raw database");
    let mut src = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(source)
        .map_err(fail)?;
    let mut dst = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(to)
        .map_err(fail)?;
    std::io::copy(&mut src, &mut dst).map_err(fail)?;
    dst.sync_all().map_err(fail)
}

/// Refuse to publish any database of a `rest_source` connector (its raw file, an explicit
/// `--source-db`, or whatever sits at its configured analytics path) unless it is exactly
/// the last generation the ledger recorded, that generation descends from a complete,
/// verified sync, and it was synced for the connector's current account and spec. An
/// unrecorded database or a missing ledger fails closed. Only transform outputs of other
/// connector kinds are exempt.
///
/// Verification never trusts the live file: under a shared lock on `source` it refuses a
/// WAL, copies the main file into a private snapshot and digests those exact bytes. The
/// snapshot (not `source`) is what the destination publishes, so a missing lock sidecar
/// or a writer racing the publish cannot substitute other bytes.
///
/// The caller has already run the mandatory recovery
/// ([`crate::native::reconcile_pending_promotion`]), so a promotion a crash interrupted
/// after its rename is recorded before it is verified.
pub(super) fn verify_generation(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    source: &Path,
) -> Result<Result<Option<VerifiedSnapshot>, String>, CliError> {
    if connector.kind != ConnectorKind::RestSource {
        return Ok(Ok(None));
    }
    let ledger = archway_data_ledger::SyncLedger::open_read_only(&manifest.state_root)
        .map_err(|e| CliError::failure(format!("ledger error: {e}")))?;
    let spec = crate::native::spec_sha256(connector).map_err(CliError::failure)?;
    let name = &connector.name;
    let recorded = match crate::generation::verify(&ledger, name, &connector.account_id, &spec)
        .map_err(CliError::failure)?
    {
        Ok(recorded) => recorded,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let mismatch = || {
        format!(
            "raw database of connector {name} is not the last complete generation recorded \
             in the ledger; run a complete sync, or pass --allow-unverified-generation"
        )
    };
    let _reader = archway_data_core::OperationLock::acquire_shared_readonly(
        source,
        std::time::Duration::from_secs(120),
    )
    .map_err(|_| CliError::failure("cannot lock raw DuckDB for reading"))?;
    if crate::native::has_wal(source) {
        return Ok(Err(mismatch()));
    }
    let dir = snapshot_dir(manifest)?;
    let file = source
        .file_name()
        .unwrap_or(std::ffi::OsStr::new("source.duckdb"));
    let snapshot = VerifiedSnapshot {
        path: dir.join(file),
        dir,
    };
    copy_snapshot(source, &snapshot.path)?;
    if crate::native::has_wal(source)
        || crate::native::file_sha256(&snapshot.path).map_err(CliError::failure)?
            != recorded.generation_sha256
    {
        return Ok(Err(mismatch()));
    }
    Ok(Ok(Some(snapshot)))
}

/// Create (or verify) `root/<parts...>` as owner-only directories, refusing symlinks on
/// `root` and on every component.
pub(super) fn private_dir(root: &Path, parts: &[&Path]) -> Result<PathBuf, DestinationError> {
    refuse_symlink(root)?;
    if !root.exists() {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(root)
            .map_err(|e| {
                DestinationError::Io(format!("cannot create {}: {}", root.display(), e.kind()))
            })?;
    }
    let mut dir = root.to_path_buf();
    for part in parts {
        dir.push(part);
        refuse_symlink(&dir)?;
        match std::fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => {
                return Err(DestinationError::Io(format!(
                    "{} is not a directory",
                    dir.display()
                )));
            }
            Err(_) => {
                DirBuilder::new().mode(0o700).create(&dir).map_err(|e| {
                    DestinationError::Io(format!("cannot create {}: {}", dir.display(), e.kind()))
                })?;
            }
        }
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).map_err(|e| {
            DestinationError::Io(format!("cannot secure {}: {}", dir.display(), e.kind()))
        })?;
    }
    Ok(dir)
}

/// The durable, destination-scoped publish journal:
/// `state_root/publish-journals/<sha256(connector \0 catalog_uri \0 warehouse)>.journal.json`.
/// Restarts reuse the same file; connectors and destinations never share one.
pub(super) fn publish_journal_path(
    manifest: &StoreManifest,
    connector: &str,
    catalog_uri: &str,
    warehouse: &str,
) -> Result<PathBuf, DestinationError> {
    let dir = private_dir(&manifest.state_root, &[Path::new(PUBLISH_JOURNALS_DIR)])?;
    let digest = Sha256::digest(format!("{connector}\0{catalog_uri}\0{warehouse}").as_bytes());
    let name: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    Ok(dir.join(format!("{name}.journal.json")))
}

pub(super) fn outcome(
    result: Result<DestinationPublishReceipt, DestinationError>,
    connector: &ConnectorSpec,
    published: &Path,
    source: &Path,
    secrets: &[String],
) -> Result<PublishOutcome, CliError> {
    let spec = &connector.destination;
    match result {
        Ok(mut receipt) => {
            // Report the database the operator named, not the private snapshot.
            if receipt.manifest_path.as_deref() == Some(&*published.to_string_lossy()) {
                receipt.manifest_path = Some(source.to_string_lossy().into_owned());
            }
            let mut value =
                serde_json::to_value(&receipt).map_err(|e| CliError::failure(e.to_string()))?;
            scrub_protocol_json(&mut value, secrets);
            Ok(PublishOutcome {
                code: 0,
                receipt: Some(value),
                error: None,
            })
        }
        Err(e) => {
            let e = e.scrub(secrets);
            Ok(PublishOutcome {
                code: exit_code(&e),
                receipt: None,
                error: Some(json!({
                    "status": "error",
                    "command": "publish",
                    "connector": connector.name,
                    "destination_kind": spec.kind(),
                    "diagnostic_code": e.diagnostic_code(),
                    "error": scrub_str(&e.to_string(), secrets),
                })),
            })
        }
    }
}
