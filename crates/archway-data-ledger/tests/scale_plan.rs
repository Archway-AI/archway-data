//! Run with ARCHWAY_SCALE_CLI set to the built CLI to also time five fresh CLI processes
//! per command, including validation, scheduling, ledger reads and JSON output.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use archway_data_ledger::plan_backfill_chunks;
use archway_data_manifest::load_manifest;
use serde_json::{Value, json};

fn fixture(root: &Path, names: &[String]) -> PathBuf {
    let providers: Value = serde_json::from_str(include_str!(
        "../../archway-data-manifest/tests/fixtures/all-providers.example.json"
    ))
    .unwrap();
    let template = &providers["connectors"][0];
    let shards = root.join("connectors");
    fs::create_dir(&shards).unwrap();
    for (index, names) in names.chunks(50).enumerate() {
        let mut shard = Vec::new();
        for name in names {
            let mut connector = template.clone();
            connector["name"] = json!(name);
            connector["dataset_name"] = json!(name);
            connector["pipeline_name"] = json!(format!("shopify_{name}"));
            connector["incremental"]["shard_id"] = json!(name);
            connector["database_filename"] = json!(format!("raw_{name}.duckdb"));
            connector["backfill"] = json!({
                "enabled": true, "start_date": "2025-01-01", "end_date": "2025-01-21",
                "chunk_days": 7, "order": "oldest_first"
            });
            shard.push(connector);
        }
        fs::write(
            shards.join(format!("{index:02}.json")),
            serde_json::to_vec(&shard).unwrap(),
        )
        .unwrap();
    }
    let python = root.join("python");
    // A plan must never invoke the connector interpreter.
    fs::write(&python, "#!/bin/sh\nexit 1\n").unwrap();
    fs::set_permissions(&python, fs::Permissions::from_mode(0o700)).unwrap();
    let manifest = root.join("manifest.json");
    let doc = json!({
        "schema": "archway.sync-manifest/2", "merchant_id": "scale_fixture",
        "work_root": root.join("work"), "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"), "default_venv_python": python,
        "connectors_dir": "connectors", "connectors": [], "max_parallel_connectors": 128
    });
    fs::write(&manifest, serde_json::to_vec(&doc).unwrap()).unwrap();
    manifest
}

fn measure_cli(binary: &Path, manifest: &Path, names: &[String]) {
    for command in ["validate", "plan"] {
        let mut times = Vec::new();
        for _ in 0..5 {
            let start = Instant::now();
            let output = Command::new(binary)
                .arg(command)
                .arg("--manifest")
                .arg(manifest)
                .output()
                .unwrap();
            times.push(start.elapsed().as_secs_f64() * 1000.0);
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let report: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(report["max_parallel_connectors"], 128);
            if command == "validate" {
                assert_eq!(report["status"], "ok");
                assert_eq!(report["connectors"], names.len());
                assert_eq!(report["enabled_connectors"], json!(names));
            } else {
                let rows = report["connectors"].as_array().unwrap();
                assert_eq!(rows.len(), names.len());
                for (row, name) in rows.iter().zip(names) {
                    assert_eq!(row["name"], name.as_str());
                    assert_eq!(row["backfill"]["chunk_count"], 3);
                }
            }
        }
        println!("{command} wall ms {times:.3?}");
        times.sort_by(f64::total_cmp);
        println!("{command} median {:.3} ms", times[2]);
    }
}

#[test]
fn plan_500_sharded_connectors() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let names: Vec<_> = (0..500).map(|n| format!("shop_{n:03}")).collect();
    let path = fixture(&root, &names);
    let start = Instant::now();
    let manifest = load_manifest(&path).unwrap();
    assert_eq!(manifest.connectors.len(), names.len());
    for (connector, name) in manifest.connectors.iter().zip(&names) {
        assert_eq!(&connector.name, name);
        let bf = &connector.backfill;
        let chunks = plan_backfill_chunks(
            bf.start_date.unwrap(),
            bf.end_date.unwrap(),
            i64::from(bf.chunk_days),
            bf.order,
        )
        .unwrap();
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks.first().unwrap().0, bf.start_date.unwrap());
        assert_eq!(chunks.last().unwrap().1, bf.end_date.unwrap());
    }
    println!(
        "Validated 500 connectors and planned 1,500 chunks in {:.3} ms",
        start.elapsed().as_secs_f64() * 1000.0
    );
    if let Some(binary) = std::env::var_os("ARCHWAY_SCALE_CLI") {
        measure_cli(Path::new(&binary), &path, &names);
    }
    assert!(!manifest.state_root.exists());
}
