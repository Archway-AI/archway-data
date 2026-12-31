//! Walk the exact receipt_dir/run_id/summary.json layout relative to pinned directory
//! descriptors. No client path is accepted and no entry is reopened after validation.
use archway_data_core::{RECONCILE_RECEIPT_SCHEMA, SYNC_RECEIPT_SCHEMA};
use rustix::fs::{Dir, Mode, OFlags, open, openat};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::{Component, Path},
};

const LIMIT: u64 = 256 * 1024;

fn valid_id(s: &str) -> bool {
    s.len() <= 128
        && s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
}

pub(super) fn list(path: &Path, secrets: &[String]) -> io::Result<Vec<Value>> {
    if !path.is_absolute() || path == Path::new("/") {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let dir_flags = flags | OFlags::DIRECTORY;
    let mut root = open("/", dir_flags, Mode::empty())?;
    for part in path.components() {
        match part {
            Component::RootDir => continue,
            Component::Normal(name) => {
                root = match openat(&root, name, dir_flags, Mode::empty()) {
                    Ok(dir) => dir,
                    Err(rustix::io::Errno::NOENT) => return Ok(vec![]),
                    Err(err) => return Err(err.into()),
                };
            }
            _ => return Err(io::ErrorKind::InvalidInput.into()),
        }
    }
    let mut newest = BTreeMap::new();
    for entry in Dir::read_from(&root)? {
        let entry = entry?;
        let Ok(id) = entry.file_name().to_str() else {
            continue;
        };
        if !valid_id(id) {
            continue;
        }
        let Ok(dir) = openat(&root, id, dir_flags, Mode::empty()) else {
            continue;
        };
        let Ok(fd) = openat(dir, "summary.json", flags, Mode::empty()) else {
            continue;
        };
        let file = File::from(fd);
        let meta = file.metadata()?;
        if !meta.is_file() || meta.nlink() != 1 || meta.len() > LIMIT {
            continue;
        }
        newest.insert((meta.modified()?, id.to_owned()), file);
        if newest.len() > 20 {
            newest.pop_first();
        }
    }
    let mut result = Vec::new();
    for ((_, id), file) in newest.into_iter().rev() {
        let mut bytes = Vec::new();
        file.take(LIMIT + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > LIMIT {
            continue;
        }
        let Ok(doc) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        if !matches!(
            doc["schema"].as_str(),
            Some(SYNC_RECEIPT_SCHEMA | RECONCILE_RECEIPT_SCHEMA)
        ) || doc["run_id"] != id
        {
            continue;
        }
        // Never serialize arbitrary nested connector payloads, diagnostic text or paths.
        let mut summary =
            json!({"schema":doc["schema"],"run_id":id,"status":super::status(&doc["status"])});
        if let Some(mode) = doc["mode"].as_str() {
            summary["mode"] = super::mode(mode);
        }
        for key in ["started_at_utc", "finished_at_utc"] {
            if let Some(s) = doc[key].as_str() {
                summary[key] = super::timestamp(s);
            }
        }
        for key in [
            "connectors_ok",
            "connectors_failed",
            "connectors_skipped",
            "total_wall_seconds",
        ] {
            if doc[key].is_number() {
                summary[key] = doc[key].clone();
            }
        }
        super::scrub(&mut summary, secrets);
        result.push(summary);
    }
    Ok(result)
}
