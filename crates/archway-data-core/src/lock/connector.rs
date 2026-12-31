//! Non-blocking advisory lock scoped to a connector under one state root.

use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path};

use rustix::fs::{CWD, Mode, OFlags, fchmod, mkdirat, openat};
use rustix::io::Errno;

use super::LOCK_SIDECAR_SUFFIX;
use crate::{CoreError, refuse_symlink_components};

/// Validate a lock key before constructing a path from it.
pub fn validate_connector_lock_name(name: &str) -> Result<(), CoreError> {
    if name.len() <= 64
        && name
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        Ok(())
    } else {
        Err(CoreError::InvalidArgument(
            "connector lock name must match [A-Za-z0-9][A-Za-z0-9_-]{0,63}".into(),
        ))
    }
}

/// Keep each opened directory pinned while resolving its child. This also refuses a
/// symlink substituted after the initial path check.
fn open_locks_dir(path: &Path) -> Result<OwnedFd, CoreError> {
    if path.components().any(|c| c == Component::ParentDir) {
        return Err(CoreError::InvalidArgument(
            "connector lock directory must not contain '..'".into(),
        ));
    }
    refuse_symlink_components(path)?;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let start = if path.is_absolute() { "/" } else { "." };
    let mut dir = openat(CWD, start, flags, Mode::empty())
        .map_err(|e| CoreError::io("cannot open lock directory root", e.into()))?;
    for component in path.components() {
        let Component::Normal(name) = component else {
            continue;
        };
        dir = match openat(&dir, name, flags, Mode::empty()) {
            Err(Errno::NOENT) => {
                match mkdirat(&dir, name, Mode::RWXU) {
                    Ok(()) | Err(Errno::EXIST) => {}
                    Err(e) => return Err(CoreError::io("cannot create lock directory", e.into())),
                }
                openat(&dir, name, flags, Mode::empty())
            }
            result => result,
        }
        .map_err(|e| CoreError::io("cannot open connector lock directory", e.into()))?;
    }
    fchmod(&dir, Mode::RWXU)
        .map_err(|e| CoreError::io("cannot secure connector lock directory", e.into()))?;
    Ok(dir)
}

fn lock_file(dir: &OwnedFd, filename: &str, name: &str) -> Result<File, CoreError> {
    let flags =
        OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let mode = Mode::RUSR | Mode::WUSR;
    let file =
        File::from(openat(dir, filename, flags, mode).map_err(|e| {
            CoreError::io(format!("cannot open lock for connector {name}"), e.into())
        })?);
    let meta = file
        .metadata()
        .map_err(|e| CoreError::io("cannot inspect connector lock", e))?;
    if !meta.is_file() {
        return Err(CoreError::NotRegularFile(Path::new(filename).to_owned()));
    }
    if meta.nlink() != 1 {
        return Err(CoreError::InvalidArgument(
            "connector lock must not have hard links".into(),
        ));
    }
    match fs2::FileExt::try_lock_exclusive(&file) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
            // A holder can be between flock and publishing its PID. Treat file contents
            // as untrusted and only include a successfully parsed number in diagnostics.
            let mut record = String::new();
            let owner = (&file)
                .take(16)
                .read_to_string(&mut record)
                .ok()
                .and_then(|_| record.trim().parse::<u32>().ok());
            let owner_info =
                owner.map_or(String::new(), |pid| format!(", recorded holder PID {pid}"));
            return Err(CoreError::LockTimeout(format!(
                "connector {name} is locked (requesting PID {}{owner_info})",
                std::process::id()
            )));
        }
        Err(e) => return Err(CoreError::io(format!("cannot lock connector {name}"), e)),
    }
    fchmod(&file, mode).map_err(|e| CoreError::io("cannot secure connector lock", e.into()))?;
    Ok(file)
}

/// Holds an exclusive flock on `state_root/locks/<name>.lock` until dropped.
/// The lockfile persists so all contenders continue to address the same inode.
#[derive(Debug)]
#[must_use = "dropping the guard releases the connector lock"]
pub struct ConnectorLock {
    _file: File,
    _legacy_file: File,
}

impl ConnectorLock {
    /// Attempt to acquire a connector's lock once. Acquisitions are non-reentrant.
    pub fn acquire(state_root: &Path, name: &str) -> Result<Self, CoreError> {
        validate_connector_lock_name(name)?;
        let dir = open_locks_dir(&state_root.join("locks"))?;
        let filename = format!("{name}.lock");
        let mut file = lock_file(&dir, &filename, name)?;
        // Existing CLI and Python callers use OperationLock on <name>.lock, which
        // flocks the suffixed sidecar. Hold it too while those callers coexist.
        let legacy_file = lock_file(&dir, &format!("{filename}{LOCK_SIDECAR_SUFFIX}"), name)?;
        file.set_len(0)
            .and_then(|()| writeln!(file, "{}", std::process::id()))
            .map_err(|e| CoreError::io("cannot record connector lock holder", e))?;
        Ok(Self {
            _file: file,
            _legacy_file: legacy_file,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn only_manifest_connector_names_are_accepted() {
        for valid in ["a", "0", "1a_b-C", &"A".repeat(64)] {
            validate_connector_lock_name(valid).unwrap();
        }
        for invalid in [
            "",
            "_a",
            "-b",
            "c/d",
            "c\\d",
            "c\0d",
            "..",
            "a.b",
            "../escape",
            "é",
            &"x".repeat(65),
        ] {
            assert!(validate_connector_lock_name(invalid).is_err());
        }
    }

    #[test]
    fn locks_mixed_case_connector_name() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().canonicalize().unwrap();
        let _guard = ConnectorLock::acquire(&state, "Orders_US").unwrap();
        assert!(state.join("locks/Orders_US.lock").is_file());
    }

    #[test]
    fn connector_locks_contend_only_on_the_same_name() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().canonicalize().unwrap().join("state");
        let guard = ConnectorLock::acquire(&state, "conn_a").unwrap();
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let _other = ConnectorLock::acquire(&state, "conn_b").unwrap();
                    let err = ConnectorLock::acquire(&state, "conn_a")
                        .unwrap_err()
                        .to_string();
                    assert!(err.contains("conn_a"));
                    assert!(err.contains(&format!("holder PID {}", std::process::id())));
                })
                .join()
                .unwrap();
        });
        let dir = state.join("locks");
        assert_eq!(fs::metadata(&dir).unwrap().mode() & 0o777, 0o700);
        assert_eq!(
            fs::metadata(dir.join("conn_a.lock")).unwrap().mode() & 0o777,
            0o600
        );
        drop(guard);
        let _next = ConnectorLock::acquire(&state, "conn_a").unwrap();
    }

    #[test]
    fn connector_lock_coordinates_with_existing_cli_operation_lock() {
        use crate::OperationLock;
        use std::time::Duration;

        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().canonicalize().unwrap();
        let target = state.join("locks/orders.lock");
        let legacy = OperationLock::acquire_exclusive(&target, Duration::ZERO).unwrap();
        assert!(matches!(
            ConnectorLock::acquire(&state, "orders"),
            Err(CoreError::LockTimeout(_))
        ));
        drop(legacy);
        let modern = ConnectorLock::acquire(&state, "orders").unwrap();
        assert!(matches!(
            OperationLock::acquire_exclusive(&target, Duration::ZERO),
            Err(CoreError::LockTimeout(_))
        ));
        drop(modern);
        let _legacy = OperationLock::acquire_exclusive(&target, Duration::ZERO).unwrap();
    }

    #[test]
    fn rejects_traversal_and_linked_lock_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let state = root.join("state");
        fs::create_dir(&state).unwrap();
        symlink(&state, root.join("alias")).unwrap();
        assert!(ConnectorLock::acquire(&root.join("alias"), "a").is_err());
        assert!(ConnectorLock::acquire(&state.join("../state"), "a").is_err());
        assert!(ConnectorLock::acquire(&state, "../a").is_err());
        assert!(!state.join("locks").exists());
        symlink(&root, state.join("locks")).unwrap();
        assert!(ConnectorLock::acquire(&state, "a").is_err());
        fs::remove_file(state.join("locks")).unwrap();
        fs::create_dir(state.join("locks")).unwrap();
        let target = root.join("keep");
        fs::write(&target, b"untouched").unwrap();
        let lock = state.join("locks/a.lock");
        symlink(&target, &lock).unwrap();
        assert!(ConnectorLock::acquire(&state, "a").is_err());
        fs::remove_file(&lock).unwrap();
        fs::hard_link(&target, &lock).unwrap();
        assert!(ConnectorLock::acquire(&state, "a").is_err());
        assert_eq!(fs::read(&target).unwrap(), b"untouched");
        fs::set_permissions(state.join("locks"), fs::Permissions::from_mode(0o755)).unwrap();
        let _b = ConnectorLock::acquire(&state, "b").unwrap();
        assert_eq!(
            fs::metadata(state.join("locks")).unwrap().mode() & 0o777,
            0o700
        );
    }
}
