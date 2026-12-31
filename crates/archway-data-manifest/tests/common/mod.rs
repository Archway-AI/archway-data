//! Shared helpers for manifest integration tests.
#![allow(dead_code)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use serde_json::Value;

/// Repository-root golden fixture path.
pub fn repo_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures")
        .join(name)
}

/// Crate-local test fixture path.
pub fn crate_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

/// Relocate `/var/lib/archway-sync` and `/opt/archway` under `root` (mirrors the
/// Python parity generator).
pub fn relocate(text: &str, root: &Path) -> String {
    let r = root.display().to_string();
    text.replace("/var/lib/archway-sync", &format!("{r}/var"))
        .replace("/opt/archway", &format!("{r}/opt"))
}

fn make_exe(path: &str) {
    let p = Path::new(path);
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(p, "#!/bin/sh\n").unwrap();
    fs::set_permissions(p, fs::Permissions::from_mode(0o755)).unwrap();
}

/// Relocate a manifest document into `root`, create the referenced interpreters
/// and dbt repo, and write it to `root/manifest.json`.
pub fn stage_doc(doc: &Value, root: &Path) -> PathBuf {
    let text = relocate(&serde_json::to_string_pretty(doc).unwrap(), root);
    let doc: Value = serde_json::from_str(&text).unwrap();
    for key in ["dbt_python", "default_venv_python"] {
        if let Some(Value::String(s)) = doc.get(key) {
            make_exe(s);
        }
    }
    if let Some(conns) = doc.get("connectors").and_then(Value::as_array) {
        for c in conns {
            if let Some(Value::String(s)) = c.get("venv_python") {
                make_exe(s);
            }
        }
    }
    if let Some(Value::String(s)) = doc.get("dbt_packages_repo") {
        fs::create_dir_all(s).unwrap();
    }
    let path = root.join("manifest.json");
    fs::write(&path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    path
}

/// Load a fixture file as a JSON value.
pub fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

/// Canonical temp root (macOS `/var` -> `/private/var`).
pub fn temp_root() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    (dir, root)
}
