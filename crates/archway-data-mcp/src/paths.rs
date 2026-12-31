//! Path confinement shared by the file-touching tools.

use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};

use archway_data_core::{refuse_symlink, refuse_symlink_components};

use crate::tools::ToolError;

/// Longest caller-supplied relative path accepted.
const MAX_REL_PATH: usize = 1024;

/// Resolve caller input `raw` strictly inside `base` (a canonical directory).
///
/// Accepts a relative path made only of normal components, or an absolute path that is
/// lexically inside `base`. Any `..`, root or prefix component in the relative part is
/// refused, as is a symlink anywhere along the result.
pub(crate) fn confine(base: &Path, raw: &str) -> Result<PathBuf, ToolError> {
    let refuse = || {
        ToolError::new(
            "path_refused",
            "path must stay inside the configured directory",
        )
    };
    if raw.is_empty() || raw.len() > MAX_REL_PATH || raw.contains('\0') {
        return Err(refuse());
    }
    let candidate = Path::new(raw);
    let rel = if candidate.is_absolute() {
        candidate.strip_prefix(base).map_err(|_| refuse())?
    } else {
        candidate
    };
    let mut out = base.to_path_buf();
    let mut normal = 0usize;
    for component in rel.components() {
        match component {
            Component::Normal(part) => {
                out.push(part);
                normal += 1;
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(refuse());
            }
        }
    }
    if normal == 0 {
        return Err(refuse());
    }
    refuse_symlink_components(&out).map_err(|_| {
        ToolError::new(
            "symlink_refused",
            "symlinks are refused inside the configured directory",
        )
    })?;
    Ok(out)
}

/// One plain file name (no separators, not `.`/`..`, not hidden).
pub(crate) fn is_plain_file_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && !name.starts_with('.')
        && !name.contains(['/', '\\', '\0'])
        && Path::new(name).components().count() == 1
}

/// Identity of a file opened without following symlinks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileIdentity {
    dev: u64,
    ino: u64,
}

impl FileIdentity {
    fn of(meta: &fs::Metadata) -> Self {
        FileIdentity {
            dev: meta.dev(),
            ino: meta.ino(),
        }
    }
}

/// Open `path` read-only with `O_NOFOLLOW`, requiring a regular file with no symlinked
/// component. Returns the identity so the caller can verify the same inode afterwards.
pub(crate) fn pin_regular_file(path: &Path) -> Result<(File, FileIdentity), ToolError> {
    let symlink = || {
        ToolError::new(
            "symlink_refused",
            "database path must not be or traverse a symlink",
        )
    };
    refuse_symlink_components(path).map_err(|_| symlink())?;
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(ToolError::new(
                "database_missing",
                "target database does not exist yet",
            ));
        }
        Err(_) => {
            return Err(ToolError::new(
                "database_unreadable",
                "target database cannot be inspected",
            ));
        }
    };
    if meta.file_type().is_symlink() {
        return Err(symlink());
    }
    if !meta.is_file() {
        return Err(ToolError::new(
            "database_unreadable",
            "target database must be a regular file",
        ));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                symlink()
            } else {
                ToolError::new("database_unreadable", "target database cannot be opened")
            }
        })?;
    let fmeta = file.metadata().map_err(|_| {
        ToolError::new("database_unreadable", "target database cannot be inspected")
    })?;
    if !fmeta.is_file() {
        return Err(ToolError::new(
            "database_unreadable",
            "target database must be a regular file",
        ));
    }
    Ok((file, FileIdentity::of(&fmeta)))
}

/// Re-check that `path` still names the pinned inode and is not a symlink.
pub(crate) fn verify_identity(path: &Path, expected: FileIdentity) -> Result<(), ToolError> {
    let changed = || ToolError::new("symlink_refused", "database path changed while opening");
    refuse_symlink(path).map_err(|_| changed())?;
    let meta = fs::symlink_metadata(path).map_err(|_| changed())?;
    if FileIdentity::of(&meta) != expected {
        return Err(changed());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confine_refuses_escapes() {
        let base = Path::new("/nonexistent-archway-base");
        for raw in [
            "",
            "..",
            "../x",
            "a/../../x",
            "/etc/passwd",
            "/nonexistent-archway-base/../etc",
            ".",
            "a\0b",
        ] {
            assert!(confine(base, raw).is_err(), "{raw:?}");
        }
        assert_eq!(confine(base, "a/b.json").unwrap(), base.join("a/b.json"));
        assert_eq!(
            confine(base, "/nonexistent-archway-base/m.json").unwrap(),
            base.join("m.json")
        );
    }

    #[test]
    fn plain_file_names() {
        assert!(is_plain_file_name("store.duckdb"));
        for bad in ["", ".", "..", ".hidden", "a/b", "a\\b"] {
            assert!(!is_plain_file_name(bad), "{bad:?}");
        }
    }
}
