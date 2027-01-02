use super::{Cli, DB, production_sha};
use crate::fixtures::err;
use archway_data_ledger::SyncLedger;
use serde_json::Value;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

impl Cli {
    pub(super) fn verify_stage_failure_preserves_generation(
        &mut self,
        root: &Path,
    ) -> Result<(), String> {
        let before = self.generation(root)?;
        let dir = root.join("work/duckdb");
        let original = dir.metadata().map_err(err)?.permissions();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o500)).map_err(err)?;
        // Root can bypass mode bits. Occupy the stage filename in that case.
        let stage = dir.join("shopify.resume.duckdb");
        let privileged = tempfile::tempfile_in(&dir).is_ok();
        if privileged {
            fs::create_dir(&stage).map_err(err)?;
        }
        let result = self.run(
            root,
            &["sync", "--manifest", "manifest.json", "--force"],
            None,
        );
        fs::set_permissions(&dir, original).map_err(err)?;
        if privileged {
            fs::remove_dir(stage).map_err(err)?;
        }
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

    pub(super) fn verify_preflight_preserves_files(&mut self, root: &Path) -> Result<(), String> {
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
        let saved = root.join("work/saved");
        fs::rename(&stage_dir, &saved).map_err(err)?;
        fs::write(&stage_dir, b"blocked").map_err(err)?;
        let result = self.run(
            root,
            &["sync", "--manifest", "manifest.json", "--force"],
            None,
        );
        fs::remove_file(&stage_dir).map_err(err)?;
        fs::rename(&saved, &stage_dir).map_err(err)?;
        let (status, _, stderr) = result?;
        if status.code() != Some(2)
            || !stderr.contains("destination.raw_subdir")
            || !stderr.contains("non-directory")
        {
            return Err(format!(
                "blocked staging directory did not stop sync ({status}): {stderr}"
            ));
        }
        if snapshot()? != before {
            return Err("disk pressure changed production DuckDB or SQLite ledger".into());
        }
        Ok(())
    }
}
