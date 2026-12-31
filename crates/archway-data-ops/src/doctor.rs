//! Host preflight. Reports contain check names, counts and configuration names only.
//! No interpreter, connector, or network client runs during a check.

use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use archway_data_core::{CoreError, LOCK_SIDECAR_SUFFIX, refuse_symlink_components};
use archway_data_ledger::{LEDGER_FILENAME, LedgerError, SyncLedger};
use archway_data_manifest::{DestinationSpec, StoreManifest, inspect_connector_shards};
use rustix::fs::{Access, Mode, OFlags, access, open, statvfs};
use serde::Serialize;

use crate::NativeSpec;

const OK: &str = "ok";
const WARN: &str = "warn";
const FAIL: &str = "fail";
const GIB: u64 = 1 << 30;

#[derive(Debug, Clone, Serialize)]
pub struct DoctorCheck {
    pub name: &'static str,
    pub status: &'static str,
    pub message: String,
}

impl DoctorCheck {
    fn new(name: &'static str, status: &'static str, message: impl Into<String>) -> Self {
        Self {
            name,
            status,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct DoctorSummary {
    pub ok: usize,
    pub warn: usize,
    pub fail: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    pub schema: &'static str,
    pub status: &'static str,
    pub checks: Vec<DoctorCheck>,
    pub summary: DoctorSummary,
}

fn disk_status(bytes: u64) -> &'static str {
    if bytes < GIB {
        FAIL
    } else if bytes < 5 * GIB {
        WARN
    } else {
        OK
    }
}

fn check_root(checks: &mut Vec<DoctorCheck>, name: &'static str, path: &Path, disk: bool) -> bool {
    let Ok(meta) = fs::symlink_metadata(path) else {
        checks.push(DoctorCheck::new(
            name,
            FAIL,
            "directory missing or inaccessible",
        ));
        return false;
    };
    if !meta.is_dir() || refuse_symlink_components(path).is_err() {
        checks.push(DoctorCheck::new(
            name,
            FAIL,
            "expected a directory without symlinks",
        ));
        return false;
    }
    let mode = meta.permissions().mode() & 0o7777;
    checks.push(DoctorCheck::new(
        name,
        if mode == 0o700 { OK } else { WARN },
        format!("mode {mode:04o}, expected 0700"),
    ));
    if disk {
        checks.push(match statvfs(path) {
            Ok(stat) => {
                let bytes = stat.f_bavail.saturating_mul(stat.f_frsize);
                DoctorCheck::new(
                    "disk",
                    disk_status(bytes),
                    format!("{name} has {bytes} bytes available"),
                )
            }
            Err(_) => DoctorCheck::new("disk", FAIL, format!("cannot inspect {name} filesystem")),
        });
    }
    true
}

fn check_ledger(state: &Path) -> DoctorCheck {
    let meta = match fs::symlink_metadata(state.join(LEDGER_FILENAME)) {
        Ok(meta) if meta.is_file() => meta,
        _ => return DoctorCheck::new("ledger", FAIL, "missing or non-regular ledger"),
    };
    match SyncLedger::open_read_only(state).and_then(|ledger| ledger.quick_check()) {
        Err(LedgerError::Core(CoreError::LockTimeout(_))) => {
            DoctorCheck::new("ledger", WARN, "ledger busy, quick_check skipped")
        }
        Err(_) => DoctorCheck::new("ledger", FAIL, "ledger unreadable or quick_check failed"),
        Ok(()) => {
            let mode = meta.permissions().mode() & 0o7777;
            DoctorCheck::new(
                "ledger",
                if mode == 0o600 { OK } else { WARN },
                format!("quick_check passed, mode {mode:04o}, expected 0600"),
            )
        }
    }
}

#[derive(Default)]
struct LockAudit {
    connector_lock_files: BTreeSet<String>,
    busy: usize,
    stale: usize,
    unsafe_files: usize,
}

impl LockAudit {
    fn inspect(&mut self, path: &Path, in_locks_dir: bool) -> io::Result<()> {
        if !fs::symlink_metadata(path)?.is_file() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let file = File::from(open(path, flags, Mode::empty())?);
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        match fs2::FileExt::try_lock_exclusive(&file) {
            Err(e) if e.kind() == ErrorKind::WouldBlock => self.busy += 1,
            Err(e) => return Err(e),
            Ok(()) => {
                // Runtime flock files persist after release. Their age alone says nothing.
                let file_name = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default();
                // A released connector lock persists and may contain its last owner's PID.
                if in_locks_dir && self.connector_lock_files.contains(file_name) {
                    return Ok(());
                }
                let unexpected_marker = in_locks_dir && !file_name.ends_with(LOCK_SIDECAR_SUFFIX);
                let target = file_name
                    .strip_suffix(LOCK_SIDECAR_SUFFIX)
                    .or_else(|| file_name.strip_suffix(".lock"));
                let orphan = target.is_some_and(|name| {
                    (name.ends_with(".duckdb") || name.ends_with(".sqlite3"))
                        && fs::symlink_metadata(path.with_file_name(name))
                            .is_err_and(|e| e.kind() == ErrorKind::NotFound)
                });
                if meta.len() != 0 || orphan || unexpected_marker {
                    self.stale += 1;
                }
            }
        }
        Ok(())
    }

    fn scan(&mut self, dir: &Path, in_locks_dir: bool) {
        match fs::symlink_metadata(dir) {
            Err(e) if e.kind() == ErrorKind::NotFound => return,
            Ok(meta) if meta.is_dir() => {}
            _ => {
                self.unsafe_files += 1;
                return;
            }
        }
        let Ok(entries) = fs::read_dir(dir) else {
            self.unsafe_files += 1;
            return;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                self.unsafe_files += 1;
                continue;
            };
            let path = entry.path();
            if (in_locks_dir || entry.file_name().as_encoded_bytes().ends_with(b".lock"))
                && self.inspect(&path, in_locks_dir).is_err()
            {
                self.unsafe_files += 1;
            }
        }
    }

    fn check(&self) -> DoctorCheck {
        let status = if self.unsafe_files > 0 {
            FAIL
        } else if self.stale > 0 {
            WARN
        } else {
            OK
        };
        DoctorCheck::new(
            "locks",
            status,
            format!(
                "{} busy, {} possibly stale, {} unsafe or unreadable",
                self.busy, self.stale, self.unsafe_files
            ),
        )
    }
}

fn check_python(name: &str, python: &Path) -> DoctorCheck {
    let problem = match fs::metadata(python) {
        Ok(m) if m.is_file() => {
            if m.permissions().mode() & 0o002 != 0 {
                Some("world-writable interpreter")
            } else if access(python, Access::EXEC_OK).is_err() {
                Some("interpreter is not executable")
            } else {
                None
            }
        }
        _ => Some("missing or non-regular interpreter"),
    };
    DoctorCheck::new(
        "venv_python",
        if problem.is_some() { FAIL } else { OK },
        format!("{name} {}", problem.unwrap_or("interpreter ready")),
    )
}

/// Audit a validated manifest using only the supplied credential environment.
pub fn run_doctor(manifest: &StoreManifest, env: &HashMap<String, String>) -> DoctorReport {
    let mut checks = Vec::new();
    let work = check_root(&mut checks, "work_root", &manifest.work_root, true);
    let state = check_root(&mut checks, "state_root", &manifest.state_root, true);
    check_root(&mut checks, "receipts_root", &manifest.receipt_dir, false);

    if let Some(dir) = &manifest.connectors_dir {
        checks.push(match inspect_connector_shards(dir) {
            Ok(count) => DoctorCheck::new(
                "connectors_dir",
                OK,
                format!("{count} readable shard files"),
            ),
            Err(_) => DoctorCheck::new(
                "connectors_dir",
                FAIL,
                "connector shards unreadable or invalid",
            ),
        });
    }
    if let Some(name) = &manifest.ledger_dsn_env {
        let present = env.get(name).is_some_and(|value| !value.trim().is_empty());
        checks.push(if present {
            DoctorCheck::new("ledger_dsn_env", OK, format!("{name} present"))
        } else {
            DoctorCheck::new("ledger_dsn_env", FAIL, format!("{name} missing or empty"))
        });
    }

    let mut locks = LockAudit {
        connector_lock_files: manifest
            .connectors
            .iter()
            .map(|c| format!("{}.lock", c.name))
            .collect(),
        ..Default::default()
    };
    if state {
        checks.push(check_ledger(&manifest.state_root));
        locks.scan(&manifest.state_root.join("locks"), true);
        locks.scan(&manifest.state_root, false);
    }
    if work {
        let mut dirs = BTreeSet::from([manifest.work_root.clone()]);
        for dest in std::iter::once(&manifest.destination)
            .chain(manifest.enabled_connectors().map(|c| &c.destination))
        {
            if let DestinationSpec::DuckDb {
                raw_subdir,
                analytics_subdir,
            } = dest
            {
                dirs.insert(manifest.work_root.join(raw_subdir));
                dirs.insert(manifest.work_root.join(analytics_subdir));
            }
        }
        for dir in dirs {
            locks.scan(&dir, false);
        }
    }
    checks.push(locks.check());

    let mut required: BTreeSet<String> = manifest
        .destination
        .env_names()
        .into_iter()
        .map(str::to_owned)
        .collect();
    for c in manifest.enabled_connectors() {
        match NativeSpec::load(c) {
            Ok(Some(spec)) => {
                required.extend(spec.required_env_names().into_iter().map(str::to_owned));
                checks.push(DoctorCheck::new(
                    "source_spec",
                    OK,
                    format!("{} spec valid", c.name),
                ));
            }
            Ok(None) => checks.push(check_python(&c.name, &c.venv_python)),
            Err(error) => checks.push(DoctorCheck::new("source_spec", FAIL, error.to_string())),
        }
        required.extend(c.required_env.iter().cloned());
        required.extend(c.destination.env_names().into_iter().map(str::to_owned));
        for target in &c.publish_targets {
            let missing: Vec<_> = target
                .destination
                .env_names()
                .into_iter()
                .filter(|key| env.get(*key).is_none_or(|v| v.trim().is_empty()))
                .collect();
            if !missing.is_empty() {
                checks.push(DoctorCheck::new(
                    "publish_credentials",
                    if target.required { FAIL } else { WARN },
                    format!(
                        "{} / {} missing or empty {}",
                        c.name,
                        target.name,
                        missing.join(", ")
                    ),
                ));
            }
        }
    }
    let missing: Vec<_> = required
        .into_iter()
        .filter(|name| env.get(name).is_none_or(|v| v.trim().is_empty()))
        .collect();
    checks.push(if missing.is_empty() {
        DoctorCheck::new("credentials", OK, "required variables present")
    } else {
        DoctorCheck::new(
            "credentials",
            FAIL,
            format!("missing or empty {}", missing.join(", ")),
        )
    });

    let ttl = manifest.recommended_idle_ttl_seconds();
    let interval = manifest.max_enabled_interval_seconds();
    checks.push(DoctorCheck::new(
        "worker_pool",
        if manifest.worker_pool.idle_ttl_seconds.is_some() && ttl < interval {
            WARN
        } else {
            OK
        },
        format!("idle_ttl_seconds={ttl}, max_interval_seconds={interval}"),
    ));

    let mut summary = DoctorSummary::default();
    for check in &checks {
        match check.status {
            OK => summary.ok += 1,
            WARN => summary.warn += 1,
            _ => summary.fail += 1,
        }
    }
    let status = if summary.fail > 0 {
        FAIL
    } else if summary.warn > 0 {
        WARN
    } else {
        OK
    };
    DoctorReport {
        schema: "archway.doctor/1",
        status,
        checks,
        summary,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_thresholds_use_available_bytes() {
        assert_eq!(disk_status(GIB - 1), FAIL);
        assert_eq!(disk_status(GIB), WARN);
        assert_eq!(disk_status(5 * GIB - 1), WARN);
        assert_eq!(disk_status(5 * GIB), OK);
    }
}
