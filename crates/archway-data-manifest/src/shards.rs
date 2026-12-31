//! Read connector shards relative to a pinned directory descriptor.

use std::ffi::OsStr;
use std::fs::File;
use std::io::Read;
use std::os::fd::BorrowedFd;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use rustix::fd::AsFd;
use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, open, openat, statat};
use serde_json::Value;

use crate::{ManifestError, parse_strict_json, util::err};

const MAX_SHARD_BYTES: usize = 256 * 1024;
const MAX_SHARD_FILES: usize = 1024;
pub(super) const MAX_CONNECTORS: usize = 1024;

/// Inspect shard file types, size, strict JSON and object/array structure. Returns the
/// number of matching files. Connector semantics are validated by `load_manifest`.
pub fn inspect_connector_shards(path: &Path) -> Result<usize, ManifestError> {
    read_connector_shards(path, 0, |_| Ok(()))
}

pub(crate) fn read_connector_shards(
    path: &Path,
    mut connector_count: usize,
    mut visit: impl FnMut(&Value) -> Result<(), ManifestError>,
) -> Result<usize, ManifestError> {
    let path = std::path::absolute(path).map_err(|_| err("cannot resolve connectors_dir"))?;
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let dir_error = |_| err("connectors_dir must be a readable directory without symlinks");
    let mut dir = open("/", flags, Mode::empty()).map_err(dir_error)?;
    for component in path.strip_prefix("/").expect("absolute path").components() {
        dir = openat(&dir, component.as_os_str(), flags, Mode::empty()).map_err(dir_error)?;
    }
    let mut names = Vec::new();
    for entry in Dir::read_from(&dir).map_err(dir_error)? {
        let entry = entry.map_err(dir_error)?;
        let name = OsStr::from_bytes(entry.file_name().to_bytes());
        if name.as_bytes().ends_with(b".json") {
            if names.len() == MAX_SHARD_FILES {
                return Err(err("connectors_dir exceeds 1024 shard files"));
            }
            names.push(name.to_os_string());
        }
    }
    names.sort_unstable();
    for name in &names {
        let doc = read_shard(dir.as_fd(), name)?;
        let items = match &doc {
            Value::Object(_) => std::slice::from_ref(&doc),
            Value::Array(items) => items.as_slice(),
            _ => {
                return Err(err(
                    "connector shard must contain an object or an array of objects",
                ));
            }
        };
        connector_count += items.len();
        if connector_count > MAX_CONNECTORS {
            return Err(err("combined connector count exceeds 1024"));
        }
        for item in items {
            if !item.is_object() {
                return Err(err("each connector entry must be a JSON object"));
            }
            visit(item)?;
        }
    }
    Ok(names.len())
}

fn read_shard(dir: BorrowedFd<'_>, name: &OsStr) -> Result<Value, ManifestError> {
    let stat = statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)
        .map_err(|_| err("cannot inspect connector shard"))?;
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        return Err(err(
            "connector shard must be a regular file without symlinks",
        ));
    }
    let file = File::from(
        openat(
            dir,
            name,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|_| err("connector shard must be a readable regular file without symlinks"))?,
    );
    let meta = file
        .metadata()
        .map_err(|_| err("cannot inspect connector shard"))?;
    if !meta.is_file() {
        return Err(err("connector shard must be a regular file"));
    }
    if meta.len() > MAX_SHARD_BYTES as u64 {
        return Err(err("connector shard exceeds 256 KiB"));
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    file.take(MAX_SHARD_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| err("cannot read connector shard"))?;
    if bytes.len() > MAX_SHARD_BYTES {
        return Err(err("connector shard exceeds 256 KiB"));
    }
    let text = std::str::from_utf8(&bytes).map_err(|_| err("invalid connector shard UTF-8"))?;
    parse_strict_json(text).map_err(|_| err("invalid strict JSON in connector shard"))
}
