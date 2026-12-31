mod common;

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use archway_data_core::{ConnectorLock, lock_sidecar_path};
use archway_data_ledger::{LEDGER_FILENAME, SyncLedger};
use archway_data_manifest::{DestinationSpec, StoreManifest, load_manifest};
use archway_data_ops::{DoctorCheck, DoctorReport, run_doctor};
use common::*;
use serde_json::json;

fn setup() -> (tempfile::TempDir, StoreManifest, HashMap<String, String>) {
    let (tmp, root) = temp_root();
    let connectors = vec![
        shopify("shop", "https://example.myshopify.com"),
        dlt_source("custom", &root.join("opt/python"), 60),
    ];
    let manifest = load_manifest(&write_manifest(&root, connectors, json!({}))).unwrap();
    for dir in [&manifest.work_root, &manifest.receipt_dir] {
        fs::create_dir(dir).unwrap();
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    }
    SyncLedger::open(&manifest.state_root).unwrap();
    let env = env(&[
        ("SHOPIFY_ADMIN_ACCESS_TOKEN", "fixture-value-one"),
        ("CUSTOM_API_KEY", "fixture-value-two"),
    ]);
    (tmp, manifest, env)
}

fn check<'a>(report: &'a DoctorReport, name: &str) -> &'a DoctorCheck {
    report.checks.iter().find(|c| c.name == name).unwrap()
}

fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let bytes = fs::read(&path).unwrap();
            (path, bytes)
        })
        .collect()
}

#[test]
fn healthy_host_is_read_only_and_does_not_execute_python() {
    let (_tmp, manifest, env) = setup();
    let interpreter = &manifest.connectors[0].venv_python;
    make_exe(interpreter, "#!/bin/sh\ntouch \"$0.executed\"\n");
    let state = &manifest.state_root;
    fs::remove_file(lock_sidecar_path(&state.join(LEDGER_FILENAME))).unwrap();
    let before = files(state);
    let report = run_doctor(&manifest, &env);
    assert_eq!(files(state), before);
    assert!(!interpreter.with_extension("executed").exists());
    assert_eq!(report.schema, "archway.doctor/1");
    assert_eq!(
        report
            .checks
            .iter()
            .filter(|c| c.name == "venv_python")
            .count(),
        2
    );
    assert_eq!(report.checks.iter().filter(|c| c.name == "disk").count(), 2);
    assert_eq!(check(&report, "ledger").status, "ok");
    assert_eq!(
        check(&report, "worker_pool").message,
        "idle_ttl_seconds=1200, max_interval_seconds=900"
    );
    assert!(
        report
            .checks
            .iter()
            .filter(|c| c.name != "disk")
            .all(|c| c.status == "ok"),
        "{report:?}"
    );
    if fs2::available_space(state).unwrap() >= 5 << 30 {
        assert_eq!(report.status, "ok");
        assert_eq!(report.summary.ok, report.checks.len());
    }
    assert!(
        !serde_json::to_string(&report)
            .unwrap()
            .contains("fixture-value")
    );
}

#[test]
fn loose_permissions_and_short_explicit_ttl_warn() {
    let (_tmp, mut manifest, env) = setup();
    fs::set_permissions(&manifest.work_root, fs::Permissions::from_mode(0o755)).unwrap();
    fs::set_permissions(
        manifest.state_root.join(LEDGER_FILENAME),
        fs::Permissions::from_mode(0o640),
    )
    .unwrap();
    manifest.worker_pool.idle_ttl_seconds = Some(300);
    let report = run_doctor(&manifest, &env);
    for name in ["work_root", "ledger", "worker_pool"] {
        assert_eq!(check(&report, name).status, "warn");
    }
    if fs2::available_space(&manifest.state_root).unwrap() >= 1 << 30 {
        assert_eq!(report.status, "warn");
    }
}

#[test]
fn missing_and_blank_credentials_report_names_only() {
    let (_tmp, mut manifest, mut env) = setup();
    manifest.connectors[0].destination = DestinationSpec::Postgres {
        dsn_env: "DATABASE_DSN".into(),
        schema_prefix: "warehouse".into(),
    };
    env.insert("CUSTOM_API_KEY".into(), "  ".into());
    let report = run_doctor(&manifest, &env);
    assert_eq!(report.status, "fail");
    let creds = check(&report, "credentials");
    assert_eq!(creds.status, "fail");
    assert!(creds.message.contains("CUSTOM_API_KEY"));
    assert!(creds.message.contains("DATABASE_DSN"));
    assert!(
        !serde_json::to_string(&report)
            .unwrap()
            .contains("fixture-value")
    );
}

#[test]
fn missing_non_executable_or_world_writable_python_fails() {
    let (_tmp, mut manifest, env) = setup();
    let python = manifest.connectors[1].venv_python.clone();
    for mode in [0o644, 0o777] {
        fs::set_permissions(&python, fs::Permissions::from_mode(mode)).unwrap();
        assert_eq!(
            check(&run_doctor(&manifest, &env), "venv_python").status,
            "fail"
        );
    }
    fs::remove_file(python).unwrap();
    manifest.connectors[0].enabled = false;
    let report = run_doctor(&manifest, &env);
    let check = check(&report, "venv_python");
    assert_eq!(check.status, "fail");
    assert!(check.message.contains("custom"));
}

#[test]
fn detects_orphaned_and_unsafe_locks_without_removing_them() {
    let (_tmp, manifest, env) = setup();
    let db_dir = manifest.work_root.join("duckdb");
    fs::create_dir(&db_dir).unwrap();
    let orphan = lock_sidecar_path(&db_dir.join("old.duckdb"));
    fs::write(&orphan, []).unwrap();
    assert_eq!(check(&run_doctor(&manifest, &env), "locks").status, "warn");
    let locks = manifest.state_root.join("locks");
    fs::create_dir(&locks).unwrap();
    fs::write(locks.join("old.lock"), []).unwrap();
    drop(ConnectorLock::acquire(&manifest.state_root, "shop").unwrap());
    let live = fs::File::create(lock_sidecar_path(&locks.join("shop.live"))).unwrap();
    fs2::FileExt::lock_shared(&live).unwrap();
    let report = run_doctor(&manifest, &env);
    assert!(check(&report, "locks").message.contains("2 possibly stale"));
    assert!(check(&report, "locks").message.contains("1 busy"));
    symlink(&orphan, locks.join("unsafe.lock")).unwrap();
    fs::create_dir(locks.join("dir.lock")).unwrap();
    let report = run_doctor(&manifest, &env);
    assert_eq!(check(&report, "locks").status, "fail");
    assert!(check(&report, "locks").message.contains("2 unsafe"));
    assert!(orphan.exists());
}

#[test]
fn busy_ledger_returns_immediately_and_leaves_writer_lock_intact() {
    let (_tmp, manifest, env) = setup();
    let path = lock_sidecar_path(&manifest.state_root.join(LEDGER_FILENAME));
    let writer = fs::OpenOptions::new().write(true).open(&path).unwrap();
    fs2::FileExt::lock_exclusive(&writer).unwrap();
    let report = run_doctor(&manifest, &env);
    assert_eq!(check(&report, "ledger").status, "warn");
    assert!(check(&report, "locks").message.contains("1 busy"));
    let other = fs::File::open(path).unwrap();
    assert!(fs2::FileExt::try_lock_shared(&other).is_err());
}

#[test]
fn rejects_symlink_roots_and_missing_or_corrupt_ledger_without_repair() {
    let (_tmp, manifest, env) = setup();
    fs::remove_dir(&manifest.receipt_dir).unwrap();
    symlink(&manifest.work_root, &manifest.receipt_dir).unwrap();
    let path = manifest.state_root.join(LEDGER_FILENAME);
    fs::remove_file(&path).unwrap();
    let report = run_doctor(&manifest, &env);
    assert_eq!(check(&report, "receipts_root").status, "fail");
    assert_eq!(check(&report, "ledger").status, "fail");
    assert!(!path.exists());
    fs::write(&path, b"invalid ledger").unwrap();
    assert_eq!(check(&run_doctor(&manifest, &env), "ledger").status, "fail");
    assert_eq!(fs::read(path).unwrap(), b"invalid ledger");
}

#[test]
fn rechecks_configured_shards_and_control_plane_env_offline() {
    let (_tmp, root) = temp_root();
    let shards = root.join("sources");
    fs::create_dir(&shards).unwrap();
    let shard = shards.join("private-shard-name.json");
    fs::write(
        &shard,
        shopify("shop", "https://example.myshopify.com").to_string(),
    )
    .unwrap();
    let manifest = load_manifest(&write_manifest(
        &root,
        vec![],
        json!({
            "connectors_dir": "sources",
            "ledger_dsn_env": "CONTROL_PLANE_DSN"
        }),
    ))
    .unwrap();
    let env = env(&[("CONTROL_PLANE_DSN", "fixture-dsn-value")]);
    let healthy = run_doctor(&manifest, &env);
    assert_eq!(check(&healthy, "connectors_dir").status, "ok");
    assert!(
        check(&healthy, "connectors_dir")
            .message
            .contains("1 readable shard")
    );
    assert_eq!(check(&healthy, "ledger_dsn_env").status, "ok");
    assert!(
        !serde_json::to_string(&healthy)
            .unwrap()
            .contains("fixture-dsn-value")
    );

    fs::remove_file(&shard).unwrap();
    symlink(root.join("manifest.json"), &shard).unwrap();
    for missing in [
        HashMap::new(),
        HashMap::from([("CONTROL_PLANE_DSN".into(), " ".into())]),
    ] {
        let report = run_doctor(&manifest, &missing);
        assert_eq!(check(&report, "connectors_dir").status, "fail");
        assert_eq!(check(&report, "ledger_dsn_env").status, "fail");
        assert!(
            !serde_json::to_string(&report)
                .unwrap()
                .contains("private-shard-name")
        );
    }
}
