//! Native compiled-DAG transform: runs an SP1 `archway.compiled-dag/1` artifact with the
//! Rust DuckDB executor. Zero Python or dbt invocations.
//!
//! SP1 stores the artifact at `state_root/dbt-manifest-cache/<connector>/<cache_key>/
//! compiled-dag.json`. Its cache key mixes in Python-only toolchain facts (duckdb and
//! sqlglot versions, dbt interpreter mtimes), so it cannot be recomputed here. Instead
//! the artifact is trusted only when its `dbt_package_sha256` matches the dbt package
//! tree on disk right now (recomputed natively with SP1's exact walk), and the ledger's
//! `last_manifest_cache_key` picks between multiple valid artifacts. A missing or stale
//! artifact is a clean `skipped` (the next Python `archway-sync` run recompiles it).

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use archway_data_core::pyfmt::sha256_hex;
use archway_data_core::{OperationLock, refuse_symlink};
use archway_data_engine::{
    DagExecutionOptions, VerifiedCompiledDag, execute_verified_compiled_dag_with_options,
    load_verified_compiled_dag,
};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{
    ConnectorSpec, StoreManifest, connector_db_path, ensure_destination_enabled,
};
use serde_json::{Value, json};

use crate::util::round_to;

/// SP1 `transform._IGNORED_TREE_DIRS`.
const IGNORED_TREE_DIRS: &[&str] = &[
    ".git",
    "target",
    "dbt_packages",
    "logs",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    ".venv",
    "venv",
    "examples",
];
const IGNORED_SUFFIXES: &[&str] = &[".duckdb", ".duckdb.wal", ".pyc", ".pyo"];
const CACHE_LOCK_TIMEOUT: Duration = Duration::from_secs(60);

fn skipped(reason: &str) -> Value {
    json!({"status": "skipped", "reason": reason})
}

/// SP1 `_cache_fingerprints` package hash: sha256 over `"{rel}:{sha256(file)}\n"` for every
/// package file in relative-path order, pruning ignored directories and refusing symlinks.
pub fn dbt_package_sha256(repo: &Path, package: &str) -> Result<String, String> {
    let raw_pkg = repo.join(package);
    refuse_symlink(&raw_pkg).map_err(|_| "symlinked dbt package refused".to_string())?;
    let pkg_dir = fs::canonicalize(&raw_pkg)
        .map_err(|_| format!("dbt package directory does not exist: {package:?}"))?;
    let repo_root =
        fs::canonicalize(repo).map_err(|_| "dbt_packages_repo does not exist".to_string())?;
    if pkg_dir == repo_root || !pkg_dir.starts_with(&repo_root) || !pkg_dir.is_dir() {
        return Err(format!(
            "dbt package directory does not exist inside repo: {package:?}"
        ));
    }
    let mut entries: Vec<(String, PathBuf)> = Vec::new();
    walk(&pkg_dir, &pkg_dir, &mut entries)?;
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    let mut lines = String::new();
    for (rel, path) in &entries {
        let bytes = fs::read(path).map_err(|_| format!("cannot read dbt package file {rel:?}"))?;
        lines.push_str(&format!("{rel}:{}\n", sha256_hex(&bytes)));
    }
    Ok(sha256_hex(lines.as_bytes()))
}

fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) -> Result<(), String> {
    let mut items: Vec<_> = fs::read_dir(dir)
        .map_err(|_| "cannot list dbt package".to_string())?
        .filter_map(Result::ok)
        .collect();
    items.sort_by_key(|e| e.file_name());
    for entry in items {
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|_| "cannot inspect dbt package entry".to_string())?;
        // os.walk classifies a symlink by its target: directories go to `dirs`.
        let is_dir = if ft.is_symlink() {
            path.is_dir()
        } else {
            ft.is_dir()
        };
        if is_dir {
            if IGNORED_TREE_DIRS.contains(&name.as_str()) {
                continue;
            }
            if ft.is_symlink() {
                return Err(format!(
                    "symlink directory refused inside dbt package: {name:?}"
                ));
            }
            walk(root, &path, out)?;
            continue;
        }
        if IGNORED_SUFFIXES.iter().any(|s| name.ends_with(s)) || name == ".DS_Store" {
            continue;
        }
        if ft.is_symlink() {
            return Err(format!("symlink file refused inside dbt package: {name:?}"));
        }
        let rel = path
            .strip_prefix(root)
            .map_err(|_| "dbt package path escaped its root".to_string())?
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/");
        out.push((rel, path));
    }
    Ok(())
}

/// A verified compiled-DAG candidate in the SP1 cache.
struct Candidate {
    cache_key: String,
    dag: VerifiedCompiledDag,
    modified: SystemTime,
}

/// Run the connector's compiled DAG natively. `Ok(skipped)` when there is nothing safe to
/// run; `Err` (scrubbed by the caller) when the configured transform is broken.
/// `skip_if_unchanged` lets the engine skip a rebuild whose inputs are provably unchanged.
pub fn run_native_transform(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    ledger: &SyncLedger,
    skip_if_unchanged: bool,
) -> Result<Value, String> {
    let Some(tx) = &connector.transform else {
        return Ok(skipped("no_transform_configured"));
    };
    ensure_destination_enabled(&connector.destination).map_err(|e| e.to_string())?;
    if !tx.use_compiled_dag {
        return Ok(skipped("dbt_run_direct_requires_python"));
    }
    let started = Instant::now();
    let raw_db = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    if !raw_db.exists() {
        return Ok(skipped("raw_duckdb_missing"));
    }
    let repo = manifest
        .dbt_packages_repo
        .as_deref()
        .ok_or_else(|| format!("connector {:?} has no dbt_packages_repo", connector.name))?;
    let package_hash = dbt_package_sha256(repo, &tx.dbt_package)?;

    let cache_root = manifest
        .state_root
        .join("dbt-manifest-cache")
        .join(&connector.name);
    for dir in [
        cache_root.parent().unwrap_or(&cache_root),
        cache_root.as_path(),
    ] {
        refuse_symlink(dir).map_err(|_| "symlinked compiled DAG cache refused".to_string())?;
    }
    let Ok(listing) = fs::read_dir(&cache_root) else {
        return Ok(skipped("compiled_dag_missing"));
    };
    let preferred = ledger
        .get_connector_state(&connector.name)
        .map_err(|e| e.to_string())?
        .and_then(|s| s.last_manifest_cache_key);
    let mut found_any = false;
    let mut valid: Vec<Candidate> = Vec::new();
    for entry in listing.filter_map(Result::ok) {
        let Ok(ft) = entry.file_type() else { continue };
        if !ft.is_dir() {
            continue;
        }
        let cache_key = entry.file_name().to_string_lossy().into_owned();
        let dag_path = entry.path().join("compiled-dag.json");
        let Ok(meta) = fs::symlink_metadata(&dag_path) else {
            continue;
        };
        found_any = true;
        // SP1 writes the artifact under an exclusive lock on the cached manifest.json.
        let _lock = OperationLock::acquire_exclusive(
            &entry.path().join("manifest.json"),
            CACHE_LOCK_TIMEOUT,
        )
        .map_err(|e| e.to_string())?;
        let Ok(dag) = load_verified_compiled_dag(&dag_path, &cache_key, &tx.dbt_package) else {
            continue;
        };
        if dag.dag().dbt_package_sha256 != package_hash
            || dag.dag().raw_attach_alias != tx.raw_attach_alias
        {
            continue;
        }
        valid.push(Candidate {
            cache_key,
            dag,
            modified: meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
        });
    }
    if valid.is_empty() {
        return Ok(skipped(if found_any {
            "compiled_dag_stale"
        } else {
            "compiled_dag_missing"
        }));
    }
    valid.sort_by_key(|c| (Some(&c.cache_key) == preferred.as_ref(), c.modified));
    let chosen = valid.pop().expect("non-empty");
    let options = DagExecutionOptions {
        skip_if_unchanged,
        ..DagExecutionOptions::default()
    };
    let report = execute_verified_compiled_dag_with_options(
        manifest,
        connector,
        &chosen.dag,
        &raw_db,
        &options,
    )
    .map_err(|e| e.to_string())?;
    let mut result = json!({
        "status": "ok",
        "transform_mode": "compiled_dag_cache_hit",
        "engine": "archway-data-native",
        "cache_key": chosen.cache_key,
        "dbt_package": tx.dbt_package,
        "dbt_package_sha256": package_hash,
        "output_db": report.analytics_db_path.to_string_lossy(),
        "models_executed": report.models_executed,
        "model_names": chosen.dag.dag().nodes.iter().map(|n| n.name.clone()).collect::<Vec<_>>(),
        "tables_created": report.tables_created,
        "views_created": report.views_created,
        "dag_elapsed_ms": round_to(report.wall_ms, 3),
        "elapsed_ms": round_to(started.elapsed().as_secs_f64() * 1000.0, 3),
        "skipped_unchanged": report.skipped_unchanged,
    });
    if let Some(warning) = report.stamp_warning {
        result["stamp_warning"] = json!(warning);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn package_hash_matches_sp1_walk_rules() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = fs::canonicalize(tmp.path()).unwrap();
        let pkg = repo.join("pkg");
        fs::create_dir_all(pkg.join("models")).unwrap();
        fs::create_dir_all(pkg.join("target")).unwrap();
        fs::write(pkg.join("dbt_project.yml"), "name: pkg\n").unwrap();
        fs::write(pkg.join("models/a.sql"), "select 1\n").unwrap();
        fs::write(pkg.join("target/ignored.json"), "{}").unwrap();
        fs::write(pkg.join("x.duckdb"), "ignored").unwrap();
        let expected = sha256_hex(
            format!(
                "dbt_project.yml:{}\nmodels/a.sql:{}\n",
                sha256_hex(b"name: pkg\n"),
                sha256_hex(b"select 1\n")
            )
            .as_bytes(),
        );
        assert_eq!(dbt_package_sha256(&repo, "pkg").unwrap(), expected);
        std::os::unix::fs::symlink(pkg.join("models/a.sql"), pkg.join("models/b.sql")).unwrap();
        assert!(
            dbt_package_sha256(&repo, "pkg")
                .unwrap_err()
                .contains("symlink file refused")
        );
        assert!(dbt_package_sha256(&repo, "../outside").is_err());
    }
}
