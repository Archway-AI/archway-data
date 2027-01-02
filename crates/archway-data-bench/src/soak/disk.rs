use super::{Cli, DB, production_sha};
use crate::fixtures::err;
use archway_data_ledger::SyncLedger;
use serde_json::Value;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

struct ChmodGuard<'a> {
    dir: &'a Path,
    stage_blocker: Option<PathBuf>,
    restored: bool,
}

impl<'a> ChmodGuard<'a> {
    fn read_only(dir: &'a Path) -> std::io::Result<Self> {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o500))?;
        let mut guard = Self {
            dir,
            stage_blocker: None,
            restored: false,
        };
        // Root can bypass mode bits. Occupy the stage filename in that case.
        if tempfile::tempfile_in(dir).is_ok() {
            let stage = dir.join("shopify.resume.duckdb");
            fs::create_dir(&stage)?;
            guard.stage_blocker = Some(stage);
        }
        Ok(guard)
    }

    fn restore(&mut self) -> std::io::Result<()> {
        if !self.restored {
            fs::set_permissions(self.dir, fs::Permissions::from_mode(0o700))?;
            if let Some(stage) = &self.stage_blocker {
                fs::remove_dir(stage)?;
            }
            self.restored = true;
        }
        Ok(())
    }
}

impl Drop for ChmodGuard<'_> {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

struct DirSwapGuard<'a> {
    dir: &'a Path,
    saved: Option<PathBuf>,
    blocked: bool,
}

impl<'a> DirSwapGuard<'a> {
    fn block(dir: &'a Path) -> std::io::Result<Self> {
        let saved = dir.with_file_name("saved");
        fs::rename(dir, &saved)?;
        let mut guard = Self {
            dir,
            saved: Some(saved),
            blocked: false,
        };
        fs::File::create_new(dir)?;
        guard.blocked = true;
        Ok(guard)
    }

    fn restore(&mut self) -> std::io::Result<()> {
        if self.blocked {
            if let Err(error) = fs::remove_file(self.dir)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                return Err(error);
            }
            self.blocked = false;
        }
        if let Some(saved) = &self.saved {
            fs::rename(saved, self.dir)?;
            self.saved = None;
        }
        Ok(())
    }
}

impl Drop for DirSwapGuard<'_> {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

impl Cli {
    pub(super) fn verify_stage_failure_preserves_generation(
        &mut self,
        root: &Path,
    ) -> Result<(), String> {
        let before = self.generation(root)?;
        let dir = root.join("work/duckdb");
        let mut guard = ChmodGuard::read_only(&dir).map_err(err)?;
        let result = self.run(
            root,
            &["sync", "--manifest", "manifest.json", "--force"],
            None,
        );
        guard.restore().map_err(err)?;
        let (status, stdout, _) = result?;
        let receipt: Value = serde_json::from_str(&stdout).map_err(err)?;
        let error = receipt["connectors"][0]["error"]
            .as_str()
            .unwrap_or_default();
        if status.code() != Some(1)
            || receipt["connectors_failed"] != 1
            || !error.contains("staged raw database")
        {
            return Err(format!(
                "expected a staged database write failure ({status}): {error}"
            ));
        }
        if self.generation(root)? != before {
            return Err("unwritable stage changed production generation".into());
        }
        SyncLedger::open_read_only(root.join("state"))
            .map_err(err)?
            .quick_check()
            .map_err(err)
    }

    pub(super) fn preflight_preserves_files(&mut self, root: &Path) -> Result<bool, String> {
        let ledger = SyncLedger::open_read_only(root.join("state")).map_err(err)?;
        let snapshot = || -> Result<_, String> {
            ledger.quick_check().map_err(err)?;
            let wal = ledger.db_path().with_extension("sqlite3-wal");
            if wal.try_exists().map_err(err)? && wal.metadata().map_err(err)?.len() > 0 {
                return Err("uncheckpointed ledger during disk drill".into());
            }
            Ok((
                production_sha(&root.join(DB))?,
                fs::read(ledger.db_path()).map_err(err)?,
            ))
        };
        let before = snapshot()?;
        let stage_dir = root.join("work/duckdb");
        let mut guard = DirSwapGuard::block(&stage_dir).map_err(err)?;
        let result = self.run(
            root,
            &["sync", "--manifest", "manifest.json", "--force"],
            None,
        );
        guard.restore().map_err(err)?;
        let (status, _, stderr) = result?;
        if status.code() != Some(2)
            || !stderr.contains("destination.raw_subdir")
            || !stderr.contains("non-directory")
        {
            return Err(format!(
                "blocked staging directory did not stop sync ({status}): {stderr}"
            ));
        }
        Ok(snapshot()? == before)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn early_return_restores_stage_permissions() {
        fn interrupted_drill(dir: &Path) -> std::io::Result<()> {
            let _guard = ChmodGuard::read_only(dir)?;
            fs::metadata(dir.join("missing"))?;
            Ok(())
        }
        let dir = tempfile::tempdir().unwrap();
        let result = interrupted_drill(dir.path());
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::NotFound);
        assert_eq!(
            dir.path().metadata().unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert!(!dir.path().join("shopify.resume.duckdb").exists());
    }

    #[test]
    fn unwinding_restores_swapped_database_directory() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("duckdb");
        fs::create_dir(&dir).unwrap();
        let db = dir.join("shopify.duckdb");
        fs::write(&db, b"original").unwrap();
        let guard = DirSwapGuard::block(&dir).unwrap();
        assert!(dir.is_file());
        let result = std::panic::catch_unwind(move || {
            let _guard = guard;
            panic!("interrupted drill");
        });
        assert!(result.is_err());
        assert_eq!(fs::read(db).unwrap(), b"original");
        assert!(!root.path().join("saved").exists());
    }
}
