//! Shared validation, hashing, owner-only filesystem helpers and source snapshot pinning.

use std::collections::BTreeMap;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use archway_data_core::pyfmt::{py_quote, py_unquote};
use archway_data_core::{OperationLock, refuse_symlink, refuse_symlink_components};
use sha2::{Digest, Sha256};

use crate::error::{DestinationError, Result, io_err};

/// Lock timeout for destination publishes.
pub(crate) const LOCK_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum length of a caller-supplied `publish_id`.
pub const MAX_PUBLISH_ID_LEN: usize = 64;

pub use archway_data_manifest::is_safe_identifier;

/// Fail closed unless `value` is a safe ASCII SQL identifier.
pub(crate) fn require_identifier(field: &str, value: &str) -> Result<()> {
    if is_safe_identifier(value) {
        Ok(())
    } else {
        Err(DestinationError::InvalidConfig(format!(
            "{field} must be an ASCII SQL identifier ([A-Za-z_][A-Za-z0-9_]{{0,127}})"
        )))
    }
}

/// `^[A-Za-z0-9_-]{1,64}$`: accepted publish ids (UUIDs, ULIDs, run ids).
pub fn is_valid_publish_id(id: &str) -> bool {
    (1..=MAX_PUBLISH_ID_LEN).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Short lowercase hex token derived from a publish id, used to make generated staging /
/// backup / job names run-scoped. 16 hex chars = 64 bits.
pub(crate) fn publish_token(publish_id: &str) -> String {
    sha256_hex(publish_id.as_bytes())[..16].to_string()
}

/// Double-quote a SQL identifier.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Single-quote a SQL string literal.
pub(crate) fn quote_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// SQL literal for a filesystem path (UTF-8 required).
pub(crate) fn path_literal(path: &Path) -> Result<String> {
    let s = path
        .to_str()
        .ok_or_else(|| DestinationError::InvalidConfig("paths must be valid UTF-8".into()))?;
    Ok(quote_literal(s))
}

pub(crate) use archway_data_core::pyfmt::{hex_lower as hex, sha256_hex};

fn open_nofollow_with(path: &Path, opts: &mut OpenOptions) -> Result<File> {
    let file = opts
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                DestinationError::Symlink(path.to_path_buf())
            } else {
                io_err(format!("cannot open {}", path.display()), &e)
            }
        })?;
    let meta = file
        .metadata()
        .map_err(|e| io_err("cannot fstat file", &e))?;
    if !meta.file_type().is_file() {
        return Err(DestinationError::Io(format!(
            "path must be a regular file: {}",
            path.display()
        )));
    }
    Ok(file)
}

/// Open a regular file read-only without following symlinks.
pub(crate) fn open_nofollow(path: &Path) -> Result<File> {
    open_nofollow_with(path, OpenOptions::new().read(true))
}

/// Streaming SHA-256 and size of an already-open file (from its current offset).
pub(crate) fn sha256_reader(file: &mut File, label: &Path) -> Result<(String, u64)> {
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 16];
    let mut total = 0u64;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| io_err(format!("cannot read {}", label.display()), &e))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((hex(&hasher.finalize()), total))
}

/// Streaming SHA-256 and size of a regular file opened with `O_NOFOLLOW`.
pub(crate) fn sha256_file(path: &Path) -> Result<(String, u64)> {
    let mut file = open_nofollow(path)?;
    sha256_reader(&mut file, path)
}

/// Force `0600`, then `fsync` a regular file (opened `O_NOFOLLOW`).
pub(crate) fn seal_file_0600(path: &Path) -> Result<()> {
    let file = open_nofollow(path)?;
    file.set_permissions(fs::Permissions::from_mode(0o600))
        .map_err(|e| io_err(format!("cannot chmod {}", path.display()), &e))?;
    file.sync_all()
        .map_err(|e| io_err(format!("cannot fsync {}", path.display()), &e))
}

/// Verify an existing immutable, content-addressed file through one `O_NOFOLLOW`
/// descriptor: restore `0600` on that descriptor if its mode drifted (errors surface),
/// then hash it from the same descriptor and require `sha256` / `bytes`.
pub(crate) fn verify_existing_0600(path: &Path, sha256: &str, bytes: u64) -> Result<()> {
    let mut file = open_nofollow(path)?;
    let meta = file
        .metadata()
        .map_err(|e| io_err("cannot fstat file", &e))?;
    if meta.permissions().mode() & 0o7777 != 0o600 {
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|e| io_err(format!("cannot restore 0600 on {}", path.display()), &e))?;
        file.sync_all()
            .map_err(|e| io_err(format!("cannot fsync {}", path.display()), &e))?;
    }
    let (sha, size) = sha256_reader(&mut file, path)?;
    if sha != sha256 || size != bytes {
        return Err(DestinationError::Parity(format!(
            "content-addressed file {} is corrupt",
            path.display()
        )));
    }
    Ok(())
}

pub(crate) fn canonical_temp_root() -> Result<PathBuf> {
    fs::canonicalize(std::env::temp_dir()).map_err(|e| io_err("cannot resolve temp directory", &e))
}

/// Directory `fsync` (makes creations and renames durable). Errors propagate.
pub(crate) fn fsync_dir(path: &Path) -> Result<()> {
    let dir = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(path)
        .map_err(|e| {
            io_err(
                format!("cannot open directory {} for fsync", path.display()),
                &e,
            )
        })?;
    dir.sync_all()
        .map_err(|e| io_err(format!("cannot fsync directory {}", path.display()), &e))
}

/// Create `path` and any missing ancestors with mode `0700`, refusing symlinked components
/// before and after creation. Every newly created directory and its parent are `fsync`ed;
/// failures propagate.
pub(crate) fn create_dir_0700_all(path: &Path) -> Result<()> {
    refuse_symlink_components(path)?;
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => return Ok(()),
        Ok(_) => {
            return Err(DestinationError::Io(format!(
                "path exists and is not a directory: {}",
                path.display()
            )));
        }
        Err(_) => {}
    }
    let mut missing = Vec::new();
    let mut cur = Some(path);
    while let Some(p) = cur {
        if fs::symlink_metadata(p).is_ok() {
            break;
        }
        missing.push(p.to_path_buf());
        cur = p.parent();
    }
    for dir in missing.iter().rev() {
        match DirBuilder::new().mode(0o700).create(dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => {
                return Err(io_err(
                    format!("cannot create directory {}", dir.display()),
                    &e,
                ));
            }
        }
        refuse_symlink(dir)?;
        fsync_dir(dir)?;
        if let Some(parent) = dir.parent() {
            fsync_dir(parent)?;
        }
    }
    refuse_symlink_components(path)?;
    Ok(())
}

/// Move `from` to `to` (same filesystem), refusing to replace an existing or symlinked
/// target. The caller holds the operation lock, so check-then-rename cannot race a writer.
/// Both parent directories are `fsync`ed (errors propagate).
pub(crate) fn rename_no_replace(from: &Path, to: &Path) -> Result<()> {
    refuse_symlink(to)?;
    if fs::symlink_metadata(to).is_ok() {
        return Err(DestinationError::Io(format!(
            "refusing to overwrite immutable file {}",
            to.display()
        )));
    }
    fs::rename(from, to)
        .map_err(|e| io_err(format!("cannot move file into {}", to.display()), &e))?;
    if let Some(parent) = to.parent() {
        fsync_dir(parent)?;
    }
    if let Some(parent) = from.parent() {
        fsync_dir(parent)?;
    }
    Ok(())
}

/// Atomically replace `path` with `data` (`0600`), then `fsync` the parent (errors propagate).
pub(crate) fn atomic_replace_0600(path: &Path, data: &[u8]) -> Result<()> {
    atomic_replace_0600_then(path, data, || Ok(()))
}

/// [`atomic_replace_0600`] that runs `replaced` as soon as the rename makes `data` visible.
///
/// The steps run in this order: write a unique `O_EXCL | O_NOFOLLOW` temp file, `chmod`
/// it `0600`, `fsync` it, rename it over `path`, call `replaced`, then `fsync` the parent
/// directory once. No directory sync runs before `replaced`, so a durability failure can
/// never hide a replacement that readers may already see.
pub(crate) fn atomic_replace_0600_then(
    path: &Path,
    data: &[u8],
    replaced: impl FnOnce() -> Result<()>,
) -> Result<()> {
    refuse_symlink(path)?;
    if let Ok(meta) = fs::symlink_metadata(path)
        && !meta.file_type().is_file()
    {
        return Err(DestinationError::Io(format!(
            "refusing to replace non-regular file {}",
            path.display()
        )));
    }
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let name = path.file_name().ok_or_else(|| {
        DestinationError::Io(format!("path has no file name: {}", path.display()))
    })?;
    let mut tmp_name = std::ffi::OsString::from(".");
    tmp_name.push(name);
    tmp_name.push(format!(".tmp-{}", derive_uuid("atomic_replace")));
    let tmp = parent.join(tmp_name);
    rename_through_new_temp(&tmp, path, data)?;
    replaced()?;
    fsync_dir(parent)
}

/// Write `data` to the new file `tmp`, then rename it over `path`. `tmp` is removed on
/// failure only after `create_new` succeeded, so a preexisting file there is never touched.
fn rename_through_new_temp(tmp: &Path, path: &Path, data: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(tmp)
        .map_err(|e| {
            let parent = tmp.parent().unwrap_or(Path::new("."));
            io_err(
                format!("cannot create temp file in {}", parent.display()),
                &e,
            )
        })?;
    let staged = (|| -> Result<()> {
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|e| io_err("cannot chmod temp file", &e))?;
        file.write_all(data)
            .map_err(|e| io_err("cannot write temp file", &e))?;
        file.sync_all()
            .map_err(|e| io_err("cannot fsync temp file", &e))?;
        fs::rename(tmp, path)
            .map_err(|e| io_err(format!("cannot rename into {}", path.display()), &e))
    })();
    if staged.is_err() {
        let _ = fs::remove_file(tmp);
    }
    staged
}

/// Write a new immutable `0600` file atomically; refuses to replace an existing path.
/// Returns the byte count. The caller holds the operation lock.
pub(crate) fn write_new_0600(path: &Path, data: &[u8]) -> Result<u64> {
    refuse_symlink(path)?;
    if fs::symlink_metadata(path).is_ok() {
        return Err(DestinationError::Io(format!(
            "refusing to overwrite immutable file {}",
            path.display()
        )));
    }
    atomic_replace_0600(path, data)?;
    Ok(data.len() as u64)
}

/// A validated local filesystem root, or an object-store URI that needs a transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageLocation {
    /// Absolute local directory.
    Local(PathBuf),
    /// Object-store URI (`s3://`, `gs://`, `abfs://`, ...); publishing requires a transport.
    ObjectStore(String),
}

const OBJECT_STORE_SCHEMES: &[&str] = &[
    "s3://", "s3a://", "gs://", "gcs://", "abfs://", "abfss://", "az://", "r2://",
];

/// Parse a warehouse / data path: `file:///abs`, `/abs` (local) or an object-store URI.
/// Relative paths, `..` components and control characters are refused.
pub(crate) fn parse_storage_location(field: &str, raw: &str) -> Result<StorageLocation> {
    if raw.is_empty() || raw.chars().any(char::is_control) {
        return Err(DestinationError::InvalidConfig(format!(
            "{field} must be non-empty without control characters"
        )));
    }
    let lower = raw.to_ascii_lowercase();
    if OBJECT_STORE_SCHEMES.iter().any(|s| lower.starts_with(s)) {
        return Ok(StorageLocation::ObjectStore(raw.to_string()));
    }
    let local = if let Some(rest) = raw.strip_prefix("file://") {
        py_unquote(rest)
    } else if raw.contains("://") {
        return Err(DestinationError::Unsupported(format!(
            "{field} uses an unsupported URI scheme"
        )));
    } else {
        raw.to_string()
    };
    let path = PathBuf::from(&local);
    if !path.is_absolute()
        || path
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
    {
        return Err(DestinationError::InvalidConfig(format!(
            "{field} must be an absolute local path without '.' or '..' components"
        )));
    }
    Ok(StorageLocation::Local(path))
}

/// `file://` URI for an absolute local path (percent-encoded, `/` preserved).
pub(crate) fn file_uri(path: &Path) -> String {
    format!("file://{}", py_quote(&path.to_string_lossy(), "/"))
}

/// Inverse of [`file_uri`]; refuses anything else.
pub(crate) fn path_from_file_uri(uri: &str) -> Result<PathBuf> {
    let rest = uri
        .strip_prefix("file://")
        .ok_or_else(|| DestinationError::Catalog("metadata references a non-local URI".into()))?;
    let path = PathBuf::from(py_unquote(rest));
    if !path.is_absolute()
        || path
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
    {
        return Err(DestinationError::Catalog(
            "metadata references an unsafe path".into(),
        ));
    }
    Ok(path)
}

/// Require `path` to live strictly under `root` (lexically) and contain no symlinks.
pub(crate) fn require_within(root: &Path, path: &Path) -> Result<()> {
    if !path.starts_with(root) || path == root {
        return Err(DestinationError::Catalog(format!(
            "referenced file escapes {}",
            root.display()
        )));
    }
    refuse_symlink_components(path)?;
    Ok(())
}

/// Fetch a required, non-empty environment value from the scoped environment map.
pub(crate) fn require_env<'a>(env: &'a BTreeMap<String, String>, name: &str) -> Result<&'a str> {
    match env.get(name).map(String::as_str) {
        Some(v) if !v.trim().is_empty() => Ok(v),
        _ => Err(DestinationError::MissingEnv(name.to_string())),
    }
}

/// Wall-clock milliseconds since the epoch.
pub(crate) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// RFC 4122 version-4 formatted UUID derived from SHA-256 over time, pid, a process
/// counter and caller-supplied context (no extra RNG dependency; uniqueness, not secrecy).
pub(crate) fn derive_uuid(context: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default();
    let seed = format!(
        "{nanos}:{}:{}:{context}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    );
    let mut b: [u8; 16] = Sha256::digest(seed.as_bytes())[..16]
        .try_into()
        .unwrap_or([0; 16]);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex(&b);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

/// Sidecar path `<path><suffix>`.
pub(crate) fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(suffix);
    PathBuf::from(s)
}

/// Verify a connector's source DuckDB file: no symlinked components (including the WAL
/// sidecar) and a regular file.
pub(crate) fn check_source_db(path: &Path) -> Result<()> {
    refuse_symlink_components(path)?;
    refuse_symlink(&sidecar(path, ".wal"))?;
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(()),
        Ok(_) => Err(DestinationError::InvalidConfig(format!(
            "source DuckDB must be a regular file: {}",
            path.display()
        ))),
        Err(e) => Err(io_err(
            format!("cannot inspect source DuckDB {}", path.display()),
            &e,
        )),
    }
}

/// Identity of one file at one instant: `(dev, ino, size, mtime_ns)`. Two equal fingerprints
/// taken around a copy mean the file was neither replaced, resized nor rewritten meanwhile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileFingerprint {
    dev: u64,
    ino: u64,
    size: u64,
    mtime_ns: i128,
}

impl FileFingerprint {
    fn of(meta: &fs::Metadata) -> Self {
        FileFingerprint {
            dev: meta.dev(),
            ino: meta.ino(),
            size: meta.size(),
            mtime_ns: i128::from(meta.mtime()) * 1_000_000_000 + i128::from(meta.mtime_nsec()),
        }
    }
}

/// Fingerprint of `path` without following symlinks; `None` when the file is absent.
fn fingerprint(path: &Path) -> Result<Option<FileFingerprint>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_file() => Ok(Some(FileFingerprint::of(&meta))),
        Ok(_) => Err(DestinationError::InvalidConfig(format!(
            "source DuckDB file must be a regular file: {}",
            path.display()
        ))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_err(format!("cannot inspect {}", path.display()), &e)),
    }
}

/// The DB file and its `.wal` sidecar fingerprinted together (`wal: None` = no WAL).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SnapshotWindow {
    db: Option<FileFingerprint>,
    wal: Option<FileFingerprint>,
}

impl SnapshotWindow {
    fn take(db: &Path, wal: &Path) -> Result<Self> {
        Ok(SnapshotWindow {
            db: fingerprint(db)?,
            wal: fingerprint(wal)?,
        })
    }
}

/// Copy `from` into a new `0600` file at `to`, returning its SHA-256 and the fingerprint of
/// the opened descriptor, or `None` when the file vanished or changed during the copy.
fn copy_pinned(from: &Path, to: &Path) -> Result<Option<(String, FileFingerprint)>> {
    let mut src = match open_nofollow(from) {
        Ok(f) => f,
        Err(_) if fs::symlink_metadata(from).is_err() => return Ok(None),
        Err(e) => return Err(e),
    };
    let before = FileFingerprint::of(
        &src.metadata()
            .map_err(|e| io_err("cannot fstat source", &e))?,
    );
    let mut dst = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(to)
        .map_err(|e| io_err("cannot create source snapshot file", &e))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 16];
    loop {
        let n = src
            .read(&mut buf)
            .map_err(|e| io_err(format!("cannot read {}", from.display()), &e))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        dst.write_all(&buf[..n])
            .map_err(|e| io_err("cannot write source snapshot", &e))?;
    }
    dst.sync_all()
        .map_err(|e| io_err("cannot fsync source snapshot", &e))?;
    let after = FileFingerprint::of(
        &src.metadata()
            .map_err(|e| io_err("cannot fstat source", &e))?,
    );
    Ok((before == after).then(|| (hex(&hasher.finalize()), before)))
}

/// Remove a partial snapshot file left by a failed attempt (absent is fine).
fn remove_snapshot_file(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io_err("cannot discard source snapshot attempt", &e)),
    }
}

/// Attempts at a consistent DB+WAL window before failing closed.
const SNAPSHOT_ATTEMPTS: u32 = 3;
const SNAPSHOT_RETRY_SLEEP: Duration = Duration::from_millis(50);

/// One verified, private, immutable copy of a connector's source DuckDB (and its WAL, when
/// present). Writers hold the exclusive [`OperationLock`] on the DB path's own sidecar for
/// the whole interval they write it; capture takes the shared lock on that same sidecar, and
/// in every case verifies one atomic DB+WAL window. Every inspection, row read and export of
/// a publish runs against this single snapshot, so the source being rewritten, checkpointed
/// or replaced mid-publish cannot produce a torn or mixed read.
#[derive(Debug)]
pub struct PinnedSource {
    _dir: tempfile::TempDir,
    path: PathBuf,
    sha256: String,
}

impl PinnedSource {
    /// Pin `source`: verify it (no symlinks, regular file), take the shared reader lock on
    /// the DB's sidecar (never creating it), copy the DB and its `.wal` inside one
    /// fingerprinted window, then release the lock.
    pub fn capture(source: &Path) -> Result<Self> {
        Self::capture_with(source, LOCK_TIMEOUT, &mut |_| {})
    }

    /// [`PinnedSource::capture`] with an explicit lock timeout and a hook run between the DB
    /// copy and the WAL copy of each attempt (tests use it to inject a concurrent write).
    fn capture_with(
        source: &Path,
        lock_timeout: Duration,
        between_copies: &mut dyn FnMut(u32),
    ) -> Result<Self> {
        check_source_db(source)?;
        let root = canonical_temp_root()?;
        let dir = tempfile::Builder::new()
            .prefix(".archway-source-snapshot-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(&root)
            .map_err(|e| io_err("cannot create source snapshot directory", &e))?;
        let path = dir.path().join("source.duckdb");
        let pinned_wal = sidecar(&path, ".wal");
        let source_wal = sidecar(source, ".wal");
        let sha256 = {
            let _lock = OperationLock::acquire_shared_readonly(source, lock_timeout)?;
            let mut pinned = None;
            for attempt in 1..=SNAPSHOT_ATTEMPTS {
                if attempt > 1 {
                    remove_snapshot_file(&path)?;
                    remove_snapshot_file(&pinned_wal)?;
                    std::thread::sleep(SNAPSHOT_RETRY_SLEEP);
                }
                check_source_db(source)?;
                pinned = Self::copy_window(source, &source_wal, &path, &pinned_wal, &mut || {
                    between_copies(attempt)
                })?;
                if pinned.is_some() {
                    break;
                }
            }
            pinned.ok_or_else(|| {
                DestinationError::Io(format!(
                    "source DuckDB {} and its WAL changed during every snapshot attempt \
                     (concurrent write or checkpoint); refusing an inconsistent DB+WAL pair",
                    source.display()
                ))
            })?
        };
        fsync_dir(dir.path())?;
        Ok(PinnedSource {
            _dir: dir,
            path,
            sha256,
        })
    }

    /// Copy the DB then its WAL inside one window fingerprinted before and after both copies.
    /// `None` means the pair changed (or the WAL appeared / vanished) and must be retried.
    fn copy_window(
        db: &Path,
        wal: &Path,
        db_to: &Path,
        wal_to: &Path,
        between_copies: &mut dyn FnMut(),
    ) -> Result<Option<String>> {
        let before = SnapshotWindow::take(db, wal)?;
        let Some((sha, db_fp)) = copy_pinned(db, db_to)? else {
            return Ok(None);
        };
        between_copies();
        let wal_fp = match before.wal {
            None => None,
            Some(_) => match copy_pinned(wal, wal_to)? {
                Some((_, fp)) => Some(fp),
                None => return Ok(None),
            },
        };
        let after = SnapshotWindow::take(db, wal)?;
        let copied = SnapshotWindow {
            db: Some(db_fp),
            wal: wal_fp,
        };
        Ok((before == copied && after == copied).then_some(sha))
    }

    /// Path of the pinned copy (read it only through read-only / sandboxed DuckDB).
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// SHA-256 of the pinned DuckDB file (equals the source's bytes at capture time).
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
}

pub(crate) fn credential_secrets<'a>(values: impl Iterator<Item = &'a String>) -> Vec<String> {
    let mut secrets = std::collections::BTreeSet::new();
    for value in values.filter(|v| !v.is_empty()) {
        secrets.extend(archway_data_core::secret_variants(value));
        secrets.insert(value.clone());
        if value.trim_start().starts_with('{') {
            secrets.extend(crate::bigquery::credential_field_secrets(value.as_bytes()));
        } else if value.trim_start().starts_with("-----BEGIN ") {
            for line in value.lines().map(str::trim).filter(|s| s.len() >= 8) {
                secrets.extend(archway_data_core::secret_variants(line));
            }
        }
    }
    secrets.into_iter().collect()
}

pub(crate) fn scrub_verification<'a>(
    mut verification: crate::PostPublishVerification,
    values: impl Iterator<Item = &'a String>,
) -> crate::PostPublishVerification {
    verification.scrub(&credential_secrets(values));
    verification
}

pub(crate) fn scrub_publish<'a>(
    result: Result<crate::DestinationPublishReceipt>,
    values: impl Iterator<Item = &'a String>,
) -> Result<crate::DestinationPublishReceipt> {
    let secrets = credential_secrets(values);
    let mut receipt = result.map_err(|e| e.scrub(&secrets))?;
    receipt.scrub(&secrets);
    Ok(receipt)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temp_cleanup_never_removes_a_preexisting_file() {
        let dir = std::env::temp_dir().join(derive_uuid("util_temp_cleanup_test"));
        fs::create_dir_all(&dir).unwrap();
        let tmp = dir.join(".target.tmp");
        let target = dir.join("target");
        fs::write(&tmp, b"foreign").unwrap();
        rename_through_new_temp(&tmp, &target, b"new").unwrap_err();
        assert_eq!(
            fs::read(&tmp).unwrap(),
            b"foreign",
            "a file the helper did not create stays"
        );
        assert!(!target.exists());

        // A temp file the helper created is removed when a later step fails.
        let fresh = dir.join(".fresh.tmp");
        let blocked = dir.join("blocked");
        fs::create_dir_all(blocked.join("child")).unwrap();
        rename_through_new_temp(&fresh, &blocked, b"new").unwrap_err();
        assert!(!fresh.exists(), "the helper's own temp file is cleaned up");
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn identifiers_and_locations() {
        assert!(is_safe_identifier("orders"));
        assert!(is_safe_identifier("_dlt_loads"));
        assert!(!is_safe_identifier("1abc"));
        assert!(!is_safe_identifier("a-b"));
        assert!(!is_safe_identifier("a.b"));
        assert!(!is_safe_identifier(""));
        assert!(!is_safe_identifier(&"a".repeat(129)));
        assert_eq!(
            parse_storage_location("w", "file:///tmp/wh").unwrap(),
            StorageLocation::Local(PathBuf::from("/tmp/wh"))
        );
        assert!(matches!(
            parse_storage_location("w", "s3://bucket/x").unwrap(),
            StorageLocation::ObjectStore(_)
        ));
        assert!(parse_storage_location("w", "relative/x").is_err());
        assert!(parse_storage_location("w", "/a/../b").is_err());
        assert!(parse_storage_location("w", "/a/\nb").is_err());
        assert!(parse_storage_location("w", "http://x/y").is_err());
        let uri = file_uri(Path::new("/tmp/a b/c"));
        assert_eq!(uri, "file:///tmp/a%20b/c");
        assert_eq!(
            path_from_file_uri(&uri).unwrap(),
            PathBuf::from("/tmp/a b/c")
        );
        let u = derive_uuid("x");
        assert_eq!(u.len(), 36);
        assert_eq!(&u[14..15], "4");
        assert!(is_valid_publish_id(&u));
        assert!(
            !is_valid_publish_id("a b")
                && !is_valid_publish_id("")
                && !is_valid_publish_id(&"a".repeat(65))
        );
        assert_ne!(publish_token("a"), publish_token("b"));
        assert_eq!(publish_token("a").len(), 16);
    }

    fn source_with_wal(db: &[u8], wal: Option<&[u8]>) -> (tempfile::TempDir, PathBuf) {
        let d = tempfile::tempdir().unwrap();
        let src = fs::canonicalize(d.path()).unwrap().join("raw.duckdb");
        fs::write(&src, db).unwrap();
        if let Some(wal) = wal {
            fs::write(sidecar(&src, ".wal"), wal).unwrap();
        }
        (d, src)
    }

    fn append(path: &Path, bytes: &[u8]) {
        let mut f = OpenOptions::new().append(true).open(path).unwrap();
        f.write_all(bytes).unwrap();
    }

    #[test]
    fn absent_sidecar_capture_pins_db_and_wal() {
        let (_d, src) = source_with_wal(b"db-bytes", Some(b"wal-bytes"));
        let pinned = PinnedSource::capture(&src).unwrap();
        assert_eq!(fs::read(pinned.path()).unwrap(), b"db-bytes");
        assert_eq!(
            fs::read(sidecar(pinned.path(), ".wal")).unwrap(),
            b"wal-bytes"
        );
        assert_eq!(pinned.sha256(), sha256_hex(b"db-bytes"));
        assert!(
            !archway_data_core::lock_sidecar_path(&src).exists(),
            "a reader never creates the writer lock sidecar"
        );

        let (_d2, no_wal) = source_with_wal(b"only-db", None);
        let pinned = PinnedSource::capture(&no_wal).unwrap();
        assert_eq!(fs::read(pinned.path()).unwrap(), b"only-db");
        assert!(!sidecar(pinned.path(), ".wal").exists());
    }

    #[test]
    fn capture_waits_for_the_writer_db_path_lock() {
        let (_d, src) = source_with_wal(b"db", Some(b"wal"));
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let writer_src = src.clone();
        let writer = std::thread::spawn(move || {
            let lock = OperationLock::acquire_exclusive(&writer_src, LOCK_TIMEOUT).unwrap();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            // The writer finishes its DB+WAL write before releasing.
            append(&writer_src, b"+committed");
            drop(lock);
        });
        held_rx.recv().unwrap();
        let err =
            PinnedSource::capture_with(&src, Duration::from_millis(150), &mut |_| {}).unwrap_err();
        assert!(matches!(err, DestinationError::Lock(_)), "{err:?}");

        let reader_src = src.clone();
        let reader = std::thread::spawn(move || {
            PinnedSource::capture_with(&reader_src, Duration::from_secs(10), &mut |_| {})
        });
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            !reader.is_finished(),
            "capture must block while the writer holds the lock"
        );
        release_tx.send(()).unwrap();
        writer.join().unwrap();
        let pinned = reader.join().unwrap().unwrap();
        assert_eq!(fs::read(pinned.path()).unwrap(), b"db+committed");
        assert_eq!(fs::read(sidecar(pinned.path(), ".wal")).unwrap(), b"wal");
    }

    #[test]
    fn mutation_between_db_and_wal_copies_fails_closed() {
        let (_d, src) = source_with_wal(b"db", Some(b"wal"));
        let wal = sidecar(&src, ".wal");
        let mut calls = 0;
        let err = PinnedSource::capture_with(&src, LOCK_TIMEOUT, &mut |_| {
            calls += 1;
            append(&wal, b"+frame");
        })
        .unwrap_err();
        assert!(matches!(err, DestinationError::Io(_)), "{err:?}");
        assert!(err.to_string().contains("inconsistent DB+WAL pair"));
        assert_eq!(calls, SNAPSHOT_ATTEMPTS);

        // A checkpoint between copies: the WAL is folded into the DB and removed.
        let (_d, src) = source_with_wal(b"db", Some(b"wal"));
        let wal = sidecar(&src, ".wal");
        let err = PinnedSource::capture_with(&src, LOCK_TIMEOUT, &mut |_| {
            if wal.exists() {
                append(&src, b"+checkpointed");
                fs::remove_file(&wal).unwrap();
            } else {
                fs::write(&wal, b"new-wal").unwrap();
            }
        })
        .unwrap_err();
        assert!(matches!(err, DestinationError::Io(_)), "{err:?}");

        // A WAL created mid-capture (absent before) is also detected.
        let (_d, src) = source_with_wal(b"db", None);
        let wal = sidecar(&src, ".wal");
        let err = PinnedSource::capture_with(&src, LOCK_TIMEOUT, &mut |n| {
            fs::write(&wal, format!("wal-{n}")).unwrap();
            fs::remove_file(&wal).ok();
            append(&src, b"+x");
        })
        .unwrap_err();
        assert!(matches!(err, DestinationError::Io(_)), "{err:?}");
    }

    #[test]
    fn transient_mutation_is_retried_into_a_consistent_pair() {
        let (_d, src) = source_with_wal(b"db", Some(b"wal"));
        let wal = sidecar(&src, ".wal");
        let pinned = PinnedSource::capture_with(&src, LOCK_TIMEOUT, &mut |attempt| {
            if attempt == 1 {
                append(&src, b"+1");
                append(&wal, b"+1");
            }
        })
        .unwrap();
        assert_eq!(fs::read(pinned.path()).unwrap(), b"db+1");
        assert_eq!(fs::read(sidecar(pinned.path(), ".wal")).unwrap(), b"wal+1");
        assert_eq!(pinned.sha256(), sha256_hex(b"db+1"));
    }

    #[test]
    fn fsync_dir_propagates_errors() {
        assert!(fsync_dir(Path::new("/definitely/not/a/dir")).is_err());
        let d = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(d.path()).unwrap();
        let nested = root.join("a/b/c");
        create_dir_0700_all(&nested).unwrap();
        assert_eq!(
            fs::metadata(&nested).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(root.join("a")).unwrap().permissions().mode() & 0o777,
            0o700
        );
        // A regular file in the way is refused (no silent success).
        fs::write(root.join("file"), b"x").unwrap();
        assert!(create_dir_0700_all(&root.join("file/sub")).is_err());
    }
}
