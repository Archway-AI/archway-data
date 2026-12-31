//! `dlt_source` result files: private per-job directories and a fail-closed reader
//! (parity with SP1 `providers/dlt_source.py`: `O_NOFOLLOW`, regular file, owner-only
//! `0600`, bounded size, `archway.worker-result/1`).

use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Read;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use archway_data_core::WORKER_RESULT_SCHEMA;
use archway_data_manifest::parse_strict_json;
use serde_json::Value;

use crate::error::WorkerError;

/// Maximum accepted result file size.
pub const MAX_RESULT_FILE_BYTES: u64 = 1024 * 1024;

const RESULT_FILE_NAME: &str = "result.json";

/// A fresh owner-only (`0700`) directory holding one job's result file. Removed on drop.
#[derive(Debug)]
pub struct ResultDir {
    dir: PathBuf,
}

impl ResultDir {
    /// Create a uniquely named `0700` directory under `base` (created `0700` if absent).
    /// Refuses a symlinked `base`.
    pub fn create_in(base: &Path) -> Result<ResultDir, WorkerError> {
        DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(base)
            .map_err(|e| {
                WorkerError::Io(format!("cannot create result base {}: {e}", base.display()))
            })?;
        let meta = fs::symlink_metadata(base)
            .map_err(|e| WorkerError::Io(format!("cannot inspect {}: {e}", base.display())))?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(WorkerError::InvalidJob(format!(
                "result base must be a real directory: {}",
                base.display()
            )));
        }
        let dir = tempfile::Builder::new()
            .prefix("worker-result-")
            .tempdir_in(base)
            .map_err(|e| WorkerError::Io(format!("cannot create result directory: {e}")))?
            .keep();
        fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .map_err(|e| WorkerError::Io(format!("cannot chmod result directory: {e}")))?;
        Ok(ResultDir { dir })
    }

    /// The path the job must write its result to (`<dir>/result.json`).
    pub fn result_path(&self) -> PathBuf {
        self.dir.join(RESULT_FILE_NAME)
    }

    /// The directory itself.
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

impl Drop for ResultDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn refuse(msg: &str) -> WorkerError {
    WorkerError::Protocol(format!("dlt_source result file refused: {msg}"))
}

/// Read and strictly parse a result file. Refuses symlinks (including a symlink swapped
/// in between `lstat` and `open`), non-regular files, files not owned by this user,
/// any group/other permission bit, oversized files, non-object JSON and any document
/// without an explicit `"schema": "archway.worker-result/1"`.
pub fn read_result_file(path: &Path) -> Result<Value, WorkerError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(refuse("the job did not write its result file"));
        }
        Err(e) => return Err(refuse(&format!("cannot inspect result file: {e}"))),
    };
    if meta.file_type().is_symlink() {
        return Err(refuse("result file must not be a symlink"));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                refuse("result file must not be a symlink")
            } else {
                refuse(&format!("cannot open result file: {e}"))
            }
        })?;
    let fmeta = file
        .metadata()
        .map_err(|e| refuse(&format!("cannot fstat result file: {e}")))?;
    if !fmeta.file_type().is_file() {
        return Err(refuse("result file must be a regular file"));
    }
    if fmeta.dev() != meta.dev() || fmeta.ino() != meta.ino() {
        return Err(refuse("result file changed while being opened"));
    }
    if fmeta.uid() != rustix::process::getuid().as_raw() {
        return Err(refuse("result file must be owned by the worker user"));
    }
    if fmeta.mode() & 0o077 != 0 {
        return Err(refuse("result file must be 0600 (owner-only)"));
    }
    if fmeta.len() > MAX_RESULT_FILE_BYTES {
        return Err(refuse("result file exceeds the size limit"));
    }
    let mut bytes = Vec::new();
    file.take(MAX_RESULT_FILE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| refuse(&format!("cannot read result file: {e}")))?;
    if bytes.len() as u64 > MAX_RESULT_FILE_BYTES {
        return Err(refuse("result file exceeds the size limit"));
    }
    let text = std::str::from_utf8(&bytes).map_err(|_| refuse("result file is not UTF-8"))?;
    let value = parse_strict_json(text).map_err(|_| refuse("result file is not strict JSON"))?;
    let Value::Object(obj) = &value else {
        return Err(refuse("result file must contain a JSON object"));
    };
    // SP1 `dlt_source._validated_result`: the schema is mandatory here, unlike native
    // `archway_runtime_cli` stdout which the shared normalizer accepts unversioned.
    match obj.get("schema") {
        Some(Value::String(s)) if s == WORKER_RESULT_SCHEMA => {}
        None => {
            return Err(refuse(
                "result file must declare schema archway.worker-result/1",
            ));
        }
        Some(_) => return Err(refuse("result file has an unsupported schema")),
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn write_mode(path: &Path, body: &str, mode: u32) {
        fs::write(path, body).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn reader_enforces_owner_only_regular_strict_json() {
        let tmp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(tmp.path()).unwrap();
        let rd = ResultDir::create_in(&root.join("ops")).unwrap();
        assert_eq!(
            fs::metadata(rd.dir()).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let p = rd.result_path();
        assert!(read_result_file(&p).is_err());

        write_mode(
            &p,
            r#"{"schema":"archway.worker-result/1","status":"loaded"}"#,
            0o600,
        );
        assert_eq!(read_result_file(&p).unwrap()["status"], "loaded");

        write_mode(&p, r#"{"status":"loaded"}"#, 0o644);
        assert!(
            read_result_file(&p)
                .unwrap_err()
                .to_string()
                .contains("0600")
        );

        write_mode(&p, r#"{"status":"a","status":"b"}"#, 0o600);
        assert!(read_result_file(&p).is_err());
        write_mode(&p, r#"{"status":NaN}"#, 0o600);
        assert!(read_result_file(&p).is_err());
        write_mode(&p, r#"[1]"#, 0o600);
        assert!(read_result_file(&p).is_err());
        write_mode(&p, r#"{"schema":"other/1","status":"x"}"#, 0o600);
        assert!(read_result_file(&p).is_err());
        write_mode(&p, r#"{"status":"loaded"}"#, 0o600);
        assert!(
            read_result_file(&p)
                .unwrap_err()
                .to_string()
                .contains("must declare schema")
        );
        write_mode(&p, r#"{"schema":null,"status":"loaded"}"#, 0o600);
        assert!(
            read_result_file(&p)
                .unwrap_err()
                .to_string()
                .contains("unsupported schema")
        );
        write_mode(
            &p,
            r#"{"schema":"archway.worker-result/1","schema":"archway.worker-result/1","status":"x"}"#,
            0o600,
        );
        assert!(read_result_file(&p).is_err());
        write_mode(
            &p,
            r#"{"schema":"archway.worker-result/1","rows_loaded":Infinity,"status":"x"}"#,
            0o600,
        );
        assert!(read_result_file(&p).is_err());

        fs::remove_file(&p).unwrap();
        let target = rd.dir().join("target.json");
        write_mode(&target, r#"{"status":"loaded"}"#, 0o600);
        std::os::unix::fs::symlink(&target, &p).unwrap();
        assert!(
            read_result_file(&p)
                .unwrap_err()
                .to_string()
                .contains("symlink")
        );

        let dir = rd.dir().to_path_buf();
        drop(rd);
        assert!(!dir.exists());
    }
}
