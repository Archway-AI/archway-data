//! Owner-only, symlink-refusing filesystem primitives.

use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use crate::error::CoreError;

/// Refuse `path` when it is itself a symlink (absent paths are accepted).
///
/// Parity with Python `ledger._refuse_symlink` (an `lstat` of the final component).
pub fn refuse_symlink(path: &Path) -> Result<(), CoreError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(CoreError::Symlink(path.to_path_buf())),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(CoreError::io(
            format!("cannot inspect {}", path.display()),
            e,
        )),
    }
}

/// Refuse `path` when it or any existing ancestor component is a symlink.
///
/// Stricter than [`refuse_symlink`]; note that platform roots such as macOS `/var` and
/// `/tmp` are themselves symlinks, so callers should canonicalize trusted roots first.
pub fn refuse_symlink_components(path: &Path) -> Result<(), CoreError> {
    let mut current = PathBuf::new();
    for component in path.components() {
        current.push(component.as_os_str());
        if matches!(component, Component::Normal(_)) {
            refuse_symlink(&current)?;
        }
    }
    Ok(())
}

/// Check the database and its sidecars before and after opening a native writer.
pub fn protect_duckdb_files(path: &Path) -> Result<(), CoreError> {
    refuse_symlink_components(path)?;
    let sidecar = |suffix: &str| {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    };
    refuse_symlink(&sidecar(".tmp"))?;
    for file in [path, &sidecar(".wal")] {
        let handle = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(file)
        {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            result => result.map_err(|e| CoreError::io("cannot open DuckDB file", e))?,
        };
        let meta = handle
            .metadata()
            .map_err(|e| CoreError::io("cannot inspect DuckDB file", e))?;
        if !meta.is_file() {
            return Err(CoreError::NotRegularFile(file.to_owned()));
        }
        if meta.nlink() != 1 {
            return Err(CoreError::Hardlink);
        }
        handle
            .set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|e| CoreError::io("cannot set DuckDB permissions", e))?;
    }
    Ok(())
}

/// Open `path` read-only with `O_NOFOLLOW | O_NONBLOCK`, require a regular file and read
/// at most `max_bytes` bytes (larger files are refused, including growth during the read).
pub fn read_regular_file_bounded(path: &Path, max_bytes: usize) -> Result<Vec<u8>, CoreError> {
    let meta = fs::symlink_metadata(path)
        .map_err(|e| CoreError::io(format!("cannot inspect {}", path.display()), e))?;
    if meta.file_type().is_symlink() {
        return Err(CoreError::Symlink(path.to_path_buf()));
    }
    if !meta.file_type().is_file() {
        return Err(CoreError::NotRegularFile(path.to_path_buf()));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                CoreError::Symlink(path.to_path_buf())
            } else {
                CoreError::io(
                    format!("cannot open {} without following symlinks", path.display()),
                    e,
                )
            }
        })?;
    let fmeta = file
        .metadata()
        .map_err(|e| CoreError::io("cannot fstat opened file", e))?;
    if !fmeta.file_type().is_file() {
        return Err(CoreError::NotRegularFile(path.to_path_buf()));
    }
    if fmeta.len() > max_bytes as u64 {
        return Err(CoreError::TooLarge {
            path: path.to_path_buf(),
            limit: max_bytes,
        });
    }
    let mut buf = Vec::with_capacity(fmeta.len() as usize);
    file.take(max_bytes as u64 + 1)
        .read_to_end(&mut buf)
        .map_err(|e| CoreError::io(format!("cannot read {}", path.display()), e))?;
    if buf.len() > max_bytes {
        return Err(CoreError::TooLarge {
            path: path.to_path_buf(),
            limit: max_bytes,
        });
    }
    Ok(buf)
}

/// Atomically replace `path` with `data`, owner-only (`0600`).
///
/// Refuses a symlinked target, writes a uniquely named `O_EXCL | O_NOFOLLOW` temp file in
/// the same directory, `fsync`s it, renames it over the target and best-effort `fsync`s
/// the parent directory. The temp file is removed on any failure.
pub fn atomic_write_0600(path: &Path, data: &[u8]) -> Result<(), CoreError> {
    refuse_symlink(path)?;
    if let Ok(meta) = fs::symlink_metadata(path)
        && !meta.file_type().is_file()
    {
        return Err(CoreError::NotRegularFile(path.to_path_buf()));
    }
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    };
    let file_name = path.file_name().ok_or_else(|| {
        CoreError::InvalidArgument(format!("path has no file name: {}", path.display()))
    })?;
    let mut attempt = 0u32;
    let (tmp_path, mut file) = loop {
        let mut name = OsString::from(".");
        name.push(file_name);
        name.push(format!(
            ".tmp-{}-{}-{}",
            std::process::id(),
            unique_suffix(),
            attempt
        ));
        let candidate = parent.join(name);
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&candidate)
        {
            Ok(f) => break (candidate, f),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && attempt < 16 => attempt += 1,
            Err(e) => {
                return Err(CoreError::io(
                    format!("cannot create temp file in {}", parent.display()),
                    e,
                ));
            }
        }
    };
    let result = (|| -> Result<(), CoreError> {
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|e| CoreError::io("cannot chmod temp file", e))?;
        file.write_all(data)
            .map_err(|e| CoreError::io("cannot write temp file", e))?;
        file.sync_all()
            .map_err(|e| CoreError::io("cannot fsync temp file", e))?;
        fs::rename(&tmp_path, path)
            .map_err(|e| CoreError::io(format!("cannot rename into {}", path.display()), e))?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp_path);
        return result;
    }
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    if let Ok(dir) = File::open(&parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

fn unique_suffix() -> u128 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    nanos ^ (u128::from(COUNTER.fetch_add(1, Ordering::Relaxed)) << 64)
}

/// Python `os.path.expanduser` for a leading `~` / `~/` (other users are not expanded).
pub fn expand_user(raw: &str) -> PathBuf {
    if (raw == "~" || raw.starts_with("~/"))
        && let Some(home) = std::env::var_os("HOME").filter(|h| !h.is_empty())
    {
        let mut p = PathBuf::from(home);
        if raw.len() > 2 {
            p.push(&raw[2..]);
        }
        return p;
    }
    PathBuf::from(raw)
}

/// Prefix `/private` onto a path under the macOS system links `/tmp/` or `/var/`.
///
/// Only the literal leading `/tmp/` or `/var/` is rewritten; every other component is
/// left as written so symlink checks still see it. Pure and platform-independent; use
/// [`trusted_system_root`] to apply it only on macOS.
pub fn expand_macos_system_root(path: &Path) -> PathBuf {
    let bytes = path.as_os_str().as_encoded_bytes();
    if bytes.starts_with(b"/tmp/") || bytes.starts_with(b"/var/") {
        let mut expanded = OsString::from("/private");
        expanded.push(path);
        return expanded.into();
    }
    path.to_path_buf()
}

/// `path` with this platform's trusted OS root links expanded, ready for symlink checks:
/// [`expand_macos_system_root`] on macOS, unchanged elsewhere.
pub fn trusted_system_root(path: &Path) -> PathBuf {
    if cfg!(target_os = "macos") {
        expand_macos_system_root(path)
    } else {
        path.to_path_buf()
    }
}

/// Python `Path.resolve(strict=False)` / `os.path.realpath`: make absolute, resolve
/// symlinks for every existing component and normalize `.`/`..`, appending any
/// non-existent tail lexically.
pub fn resolve_lenient(path: &Path) -> PathBuf {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };
    let mut pending: Vec<OsString> = absolute
        .components()
        .rev()
        .filter_map(|c| match c {
            Component::Normal(s) => Some(s.to_os_string()),
            Component::ParentDir => Some(OsString::from("..")),
            _ => None,
        })
        .collect();
    let mut resolved = PathBuf::from("/");
    let mut hops = 0u32;
    let mut missing = false;
    while let Some(part) = pending.pop() {
        if part == ".." {
            resolved.pop();
            continue;
        }
        let candidate = resolved.join(&part);
        if missing {
            resolved = candidate;
            continue;
        }
        match fs::symlink_metadata(&candidate) {
            Ok(meta) if meta.file_type().is_symlink() && hops < 40 => {
                hops += 1;
                match fs::read_link(&candidate) {
                    Ok(target) => {
                        if target.is_absolute() {
                            resolved = PathBuf::from("/");
                        }
                        for c in target.components().rev() {
                            match c {
                                Component::Normal(s) => pending.push(s.to_os_string()),
                                Component::ParentDir => pending.push(OsString::from("..")),
                                _ => {}
                            }
                        }
                    }
                    Err(_) => resolved = candidate,
                }
            }
            Ok(_) => resolved = candidate,
            Err(_) => {
                missing = true;
                resolved = candidate;
            }
        }
    }
    resolved
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn expand_macos_system_root_rewrites_only_the_literal_system_links() {
        for root in ["/tmp", "/var"] {
            let input = format!("{root}/link/../data.duckdb");
            assert_eq!(
                expand_macos_system_root(Path::new(&input)),
                PathBuf::from(format!("/private{input}"))
            );
        }
        for unchanged in [
            "/tmp",
            "/var",
            "/tmpx/a",
            "/variable/a",
            "tmp/a",
            "var/a",
            "//tmp/a",
            "/./tmp/a",
            "/TMP/a",
            "/VAR/a",
            "/private/tmp/a",
            "/private/var/a",
            "/home/tmp/a",
            "",
        ] {
            assert_eq!(
                expand_macos_system_root(Path::new(unchanged)),
                PathBuf::from(unchanged),
                "{unchanged}"
            );
        }
    }

    #[test]
    fn trusted_system_root_expands_only_on_macos() {
        let expected = if cfg!(target_os = "macos") {
            "/private/tmp/a"
        } else {
            "/tmp/a"
        };
        assert_eq!(
            trusted_system_root(Path::new("/tmp/a")),
            PathBuf::from(expected)
        );
        assert_eq!(
            trusted_system_root(Path::new("/tmpx/a")),
            PathBuf::from("/tmpx/a")
        );
    }

    #[test]
    fn bounded_read_refuses_symlinks_and_oversize() {
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let real = root.join("real.json");
        fs::write(&real, b"0123456789").unwrap();
        assert_eq!(read_regular_file_bounded(&real, 10).unwrap(), b"0123456789");
        assert!(matches!(
            read_regular_file_bounded(&real, 9),
            Err(CoreError::TooLarge { .. })
        ));
        let link = root.join("link.json");
        symlink(&real, &link).unwrap();
        assert!(matches!(
            read_regular_file_bounded(&link, 100),
            Err(CoreError::Symlink(_))
        ));
        assert!(matches!(refuse_symlink(&link), Err(CoreError::Symlink(_))));
        refuse_symlink(&real).unwrap();
        refuse_symlink(&root.join("absent")).unwrap();
        assert!(matches!(
            read_regular_file_bounded(&root, 100),
            Err(CoreError::NotRegularFile(_))
        ));
        refuse_symlink_components(&real).unwrap();
        assert!(refuse_symlink_components(&link).is_err());
    }

    #[test]
    fn atomic_write_is_0600_and_refuses_symlink_target() {
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let target = root.join("out.json");
        atomic_write_0600(&target, b"one").unwrap();
        atomic_write_0600(&target, b"two").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"two");
        assert_eq!(
            fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let link = root.join("link.json");
        symlink(&target, &link).unwrap();
        assert!(matches!(
            atomic_write_0600(&link, b"x"),
            Err(CoreError::Symlink(_))
        ));
        let leftovers: Vec<_> = fs::read_dir(&root)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp-"))
            .collect();
        assert!(leftovers.is_empty());
    }

    #[test]
    fn native_writer_protects_database_and_rejects_linked_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let db = root.join("raw.duckdb");
        let wal = root.join("raw.duckdb.wal");
        protect_duckdb_files(&db).unwrap();
        assert!(!db.exists());
        fs::write(&db, []).unwrap();
        fs::write(&wal, []).unwrap();
        protect_duckdb_files(&db).unwrap();
        for file in [&db, &wal] {
            assert_eq!(
                fs::metadata(file).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        fs::hard_link(&wal, root.join("other")).unwrap();
        assert!(matches!(
            protect_duckdb_files(&db),
            Err(CoreError::Hardlink)
        ));
        fs::remove_file(&wal).unwrap();
        symlink(&db, &wal).unwrap();
        assert!(protect_duckdb_files(&db).is_err());
        fs::remove_file(&wal).unwrap();
        symlink(&root, root.join("raw.duckdb.tmp")).unwrap();
        assert!(protect_duckdb_files(&db).is_err());
    }

    #[test]
    fn resolve_lenient_matches_realpath() {
        let dir = tempfile::tempdir().unwrap();
        let canon = fs::canonicalize(dir.path()).unwrap();
        fs::create_dir(canon.join("a")).unwrap();
        symlink(canon.join("a"), canon.join("l")).unwrap();
        assert_eq!(
            resolve_lenient(&dir.path().join("l/x/../y")),
            canon.join("a/y")
        );
        assert_eq!(
            resolve_lenient(&dir.path().join("missing/./z")),
            canon.join("missing/z")
        );
    }
}
