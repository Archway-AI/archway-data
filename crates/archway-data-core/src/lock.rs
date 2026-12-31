//! POSIX `flock` operation lock over `<target>.archway-data-runtime.lock`.
//!
//! Parity with Python `archway_data_runtime.locks.OperationLock` (exclusive writer) and
//! `SyncLedger._read_lock` (shared reader that never creates the sidecar). Both engines
//! lock the same sidecar path, so Python and Rust processes serialize correctly.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use crate::error::CoreError;
use crate::fs_safe::{expand_user, resolve_lenient};

mod connector;
pub use connector::{ConnectorLock, validate_connector_lock_name};

/// Sidecar suffix appended to the resolved target path.
pub const LOCK_SIDECAR_SUFFIX: &str = ".archway-data-runtime.lock";
const RETRY_SLEEP: Duration = Duration::from_millis(25);

/// The flocked sidecar file for one exclusive acquisition generation. The OS lock is
/// released only when the last `Arc` (the last live guard of that generation) drops.
#[derive(Debug)]
struct HeldLock {
    file: File,
}

impl Drop for HeldLock {
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.file);
    }
}

/// Process-wide record of an exclusively held sidecar.
#[derive(Debug)]
struct ActiveLock {
    /// Thread that performed the outermost acquisition (re-entrancy is per thread).
    owner: ThreadId,
    /// Live guards of this generation, wherever (whichever thread) they now live.
    depth: usize,
    held: Arc<HeldLock>,
}

fn active_locks() -> MutexGuard<'static, HashMap<PathBuf, ActiveLock>> {
    static ACTIVE: OnceLock<Mutex<HashMap<PathBuf, ActiveLock>>> = OnceLock::new();
    ACTIVE
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// The sidecar path Python derives: `f"{Path(target).expanduser().resolve()}.archway-data-runtime.lock"`.
pub fn lock_sidecar_path(target: &Path) -> PathBuf {
    let resolved = resolve_lenient(&expand_user(&target.to_string_lossy()));
    let mut s = resolved.into_os_string();
    s.push(LOCK_SIDECAR_SUFFIX);
    PathBuf::from(s)
}

#[derive(Debug)]
enum Held {
    /// Exclusive acquisition (outermost or re-entrant): shares the generation's flocked file.
    Exclusive(Arc<HeldLock>),
    /// Shared read lock.
    Shared(File),
    /// Read-only acquisition when no sidecar exists yet (no writer has ever run).
    Absent,
}

/// RAII guard for an acquired operation lock; released on drop.
///
/// Exclusive guards of one sidecar share a single flocked file; the lock is held until
/// the last such guard drops, regardless of drop order or the thread it drops on.
#[derive(Debug)]
pub struct OperationLock {
    sidecar: PathBuf,
    held: Held,
}

impl OperationLock {
    /// Acquire the exclusive writer lock for `target`, creating the `0600` sidecar
    /// (`O_NOFOLLOW`) if needed and retrying every 25ms until `timeout` elapses.
    ///
    /// Re-entrant on the acquiring thread (parity with the Python per-context re-entrancy).
    /// Refuses a hardlinked target (`st_nlink > 1`).
    pub fn acquire_exclusive(target: &Path, timeout: Duration) -> Result<OperationLock, CoreError> {
        let resolved = resolve_lenient(&expand_user(&target.to_string_lossy()));
        let sidecar = lock_sidecar_path(&resolved);
        let me = std::thread::current().id();
        {
            let mut active = active_locks();
            if let Some(entry) = active.get_mut(&sidecar)
                && entry.owner == me
            {
                entry.depth += 1;
                return Ok(OperationLock {
                    sidecar,
                    held: Held::Exclusive(Arc::clone(&entry.held)),
                });
            }
        }
        if let Ok(meta) = fs::metadata(&resolved)
            && meta.nlink() > 1
        {
            return Err(CoreError::Hardlink);
        }
        if let Some(parent) = sidecar.parent() {
            fs::create_dir_all(parent).map_err(|e| {
                CoreError::io(
                    format!("cannot create lock directory {}", parent.display()),
                    e,
                )
            })?;
        }
        let existed = fs::symlink_metadata(&sidecar).is_ok();
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&sidecar)
            .map_err(|e| {
                if e.raw_os_error() == Some(libc::ELOOP) {
                    CoreError::Symlink(sidecar.clone())
                } else {
                    CoreError::io(format!("cannot open lock sidecar {}", sidecar.display()), e)
                }
            })?;
        if !existed {
            let _ = file.set_permissions(fs::Permissions::from_mode(0o600));
        }
        // flock conflicts between distinct open file descriptions, even within one
        // process, so only one thread can get past this point per sidecar at a time.
        retry_lock(
            &file,
            timeout,
            true,
            "local DuckDB operation lock contention",
        )?;
        let held = Arc::new(HeldLock { file });
        active_locks().insert(
            sidecar.clone(),
            ActiveLock {
                owner: me,
                depth: 1,
                held: Arc::clone(&held),
            },
        );
        Ok(OperationLock {
            sidecar,
            held: Held::Exclusive(held),
        })
    }

    /// Acquire a shared reader lock without ever creating the sidecar or needing write
    /// access: opens `O_RDONLY | O_NOFOLLOW`; when the sidecar is absent, succeeds with no
    /// lock held (no writer has ever run). Parity with Python `SyncLedger._read_lock`.
    pub fn acquire_shared_readonly(
        target: &Path,
        timeout: Duration,
    ) -> Result<OperationLock, CoreError> {
        let sidecar = lock_sidecar_path(target);
        let me = std::thread::current().id();
        let already_exclusive = active_locks()
            .get(&sidecar)
            .is_some_and(|entry| entry.owner == me);
        if already_exclusive {
            return OperationLock::acquire_exclusive(target, timeout);
        }
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&sidecar)
        {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(OperationLock {
                    sidecar,
                    held: Held::Absent,
                });
            }
            Err(e) if e.raw_os_error() == Some(libc::ELOOP) => {
                return Err(CoreError::Symlink(sidecar));
            }
            Err(e) => {
                return Err(CoreError::io(
                    format!("cannot open lock sidecar {} read-only", sidecar.display()),
                    e,
                ));
            }
        };
        retry_lock(&file, timeout, false, "ledger read lock contention")?;
        Ok(OperationLock {
            sidecar,
            held: Held::Shared(file),
        })
    }

    /// The sidecar lock file path.
    pub fn sidecar(&self) -> &Path {
        &self.sidecar
    }

    /// Whether an OS-level lock is held by this guard (false for an absent read-only sidecar).
    pub fn is_locked(&self) -> bool {
        !matches!(self.held, Held::Absent)
    }
}

fn retry_lock(
    file: &File,
    timeout: Duration,
    exclusive: bool,
    message: &str,
) -> Result<(), CoreError> {
    let deadline = Instant::now() + timeout;
    loop {
        let attempt = if exclusive {
            fs2::FileExt::try_lock_exclusive(file)
        } else {
            fs2::FileExt::try_lock_shared(file)
        };
        match attempt {
            Ok(()) => return Ok(()),
            Err(e)
                if e.kind() == fs2::lock_contended_error().kind()
                    || e.kind() == std::io::ErrorKind::WouldBlock =>
            {
                let now = Instant::now();
                if now >= deadline {
                    return Err(CoreError::LockTimeout(message.to_string()));
                }
                std::thread::sleep(RETRY_SLEEP.min(deadline - now));
            }
            Err(e) => return Err(CoreError::io("flock failed", e)),
        }
    }
}

impl Drop for OperationLock {
    fn drop(&mut self) {
        match &self.held {
            Held::Exclusive(held) => {
                // Remove the entry under the process mutex when the last guard of this
                // generation drops; the flock is released when the final `Arc` goes away.
                let _released = {
                    let mut active = active_locks();
                    match active.get_mut(&self.sidecar) {
                        Some(entry) if Arc::ptr_eq(&entry.held, held) => {
                            entry.depth = entry.depth.saturating_sub(1);
                            if entry.depth == 0 {
                                active.remove(&self.sidecar)
                            } else {
                                None
                            }
                        }
                        _ => None,
                    }
                };
            }
            Held::Shared(file) => {
                let _ = fs2::FileExt::unlock(file);
            }
            Held::Absent => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn exclusive_creates_0600_sidecar_and_is_reentrant() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let target = root.join("db.duckdb");
        let outer = OperationLock::acquire_exclusive(&target, Duration::from_secs(1)).unwrap();
        let inner = OperationLock::acquire_exclusive(&target, Duration::from_millis(50)).unwrap();
        assert!(
            outer
                .sidecar()
                .to_string_lossy()
                .ends_with("db.duckdb.archway-data-runtime.lock")
        );
        assert_eq!(
            fs::metadata(outer.sidecar()).unwrap().permissions().mode() & 0o777,
            0o600
        );
        drop(inner);
        let path = outer.sidecar().to_path_buf();
        let target2 = target.clone();
        let handle = std::thread::spawn(move || {
            OperationLock::acquire_exclusive(&target2, Duration::from_millis(100)).map(|_| ())
        });
        assert!(matches!(
            handle.join().unwrap(),
            Err(CoreError::LockTimeout(_))
        ));
        drop(outer);
        let target3 = target.clone();
        let handle = std::thread::spawn(move || {
            OperationLock::acquire_exclusive(&target3, Duration::from_millis(500)).map(|_| ())
        });
        handle.join().unwrap().unwrap();
        assert!(path.exists());
    }

    #[test]
    fn shared_readonly_never_creates_and_blocks_on_writer() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let target = root.join("ledger.sqlite3");
        let r = OperationLock::acquire_shared_readonly(&target, Duration::from_millis(50)).unwrap();
        assert!(!r.is_locked());
        assert!(!lock_sidecar_path(&target).exists());
        drop(r);
        let (tx, rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let t = target.clone();
        let writer = std::thread::spawn(move || {
            let _w = OperationLock::acquire_exclusive(&t, Duration::from_secs(1)).unwrap();
            tx.send(()).unwrap();
            done_rx.recv().unwrap();
        });
        rx.recv().unwrap();
        let t2 = target.clone();
        let reader = std::thread::spawn(move || {
            OperationLock::acquire_shared_readonly(&t2, Duration::from_millis(100)).map(|_| ())
        });
        assert!(matches!(
            reader.join().unwrap(),
            Err(CoreError::LockTimeout(_))
        ));
        done_tx.send(()).unwrap();
        writer.join().unwrap();
        let a =
            OperationLock::acquire_shared_readonly(&target, Duration::from_millis(100)).unwrap();
        let t3 = target.clone();
        let b = std::thread::spawn(move || {
            OperationLock::acquire_shared_readonly(&t3, Duration::from_millis(100))
                .map(|g| g.is_locked())
        });
        assert!(b.join().unwrap().unwrap());
        assert!(a.is_locked());
    }

    fn competitor_times_out(target: &Path) -> bool {
        let t = target.to_path_buf();
        let r = std::thread::spawn(move || {
            OperationLock::acquire_exclusive(&t, Duration::from_millis(100)).map(|_| ())
        })
        .join()
        .unwrap();
        matches!(r, Err(CoreError::LockTimeout(_)))
    }

    #[test]
    fn out_of_order_reentrant_drop_keeps_lock_until_last_guard() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let target = root.join("ooo.duckdb");
        let g1 = OperationLock::acquire_exclusive(&target, Duration::from_secs(1)).unwrap();
        let g2 = OperationLock::acquire_exclusive(&target, Duration::from_millis(50)).unwrap();
        drop(g1);
        assert!(
            competitor_times_out(&target),
            "lock released while inner guard still alive"
        );
        // Re-entry is still available to the owning thread while g2 lives.
        let g3 = OperationLock::acquire_exclusive(&target, Duration::from_millis(50)).unwrap();
        drop(g2);
        assert!(competitor_times_out(&target));
        drop(g3);
        let t = target.clone();
        std::thread::spawn(move || {
            OperationLock::acquire_exclusive(&t, Duration::from_millis(500)).map(|_| ())
        })
        .join()
        .unwrap()
        .unwrap();
    }

    #[test]
    fn guard_moved_and_dropped_on_other_thread_leaves_no_stale_depth() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let target = root.join("xthread.duckdb");
        let g1 = OperationLock::acquire_exclusive(&target, Duration::from_secs(1)).unwrap();
        // Move g1 to thread B; while it is alive there, other threads stay excluded.
        let (drop_tx, drop_rx) = mpsc::channel::<()>();
        let b = std::thread::spawn(move || {
            drop_rx.recv().unwrap();
            drop(g1);
        });
        assert!(competitor_times_out(&target));
        drop_tx.send(()).unwrap();
        b.join().unwrap();
        // Thread C now takes the lock and holds it.
        let (held_tx, held_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let tc = target.clone();
        let c = std::thread::spawn(move || {
            let _g = OperationLock::acquire_exclusive(&tc, Duration::from_secs(1)).unwrap();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        held_rx.recv().unwrap();
        // Thread A (this thread) must not see a stale re-entrant depth.
        assert!(matches!(
            OperationLock::acquire_exclusive(&target, Duration::from_millis(100)),
            Err(CoreError::LockTimeout(_))
        ));
        assert!(matches!(
            OperationLock::acquire_shared_readonly(&target, Duration::from_millis(100)),
            Err(CoreError::LockTimeout(_))
        ));
        release_tx.send(()).unwrap();
        c.join().unwrap();
        let g = OperationLock::acquire_exclusive(&target, Duration::from_millis(500)).unwrap();
        assert!(g.is_locked());
    }

    #[test]
    fn refuses_symlinked_sidecar_and_hardlinks() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let target = root.join("x.duckdb");
        let evil = root.join("evil");
        fs::write(&evil, b"").unwrap();
        std::os::unix::fs::symlink(&evil, lock_sidecar_path(&target)).unwrap();
        assert!(matches!(
            OperationLock::acquire_exclusive(&target, Duration::from_millis(10)),
            Err(CoreError::Symlink(_))
        ));
        assert!(matches!(
            OperationLock::acquire_shared_readonly(&target, Duration::from_millis(10)),
            Err(CoreError::Symlink(_))
        ));
        let db = root.join("h.duckdb");
        fs::write(&db, b"").unwrap();
        fs::hard_link(&db, root.join("h2.duckdb")).unwrap();
        assert!(matches!(
            OperationLock::acquire_exclusive(&db, Duration::from_millis(10)),
            Err(CoreError::Hardlink)
        ));
    }
}
