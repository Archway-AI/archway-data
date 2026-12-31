//! `new-source` scaffolder tests.

mod common;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;

use archway_data_manifest::{ConnectorKind, DltEntrypoint, parse_manifest_bytes};
use archway_data_ops::{scaffold_new_source, scaffold_new_source_with};
use common::*;
use serde_json::Value;

#[test]
fn generates_a_starter_kit_whose_snippet_parses_cleanly() {
    let (_tmp, root) = temp_root();
    let out = root.join("connectors");
    let report = scaffold_new_source("acme_feed", &out).unwrap();
    assert_eq!(report.dir, out.join("acme_feed"));
    let names: Vec<String> = report
        .files
        .iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        names,
        ["source.py", "test_source.py", "manifest-snippet.json"]
    );
    for f in &report.files {
        assert_eq!(fs::metadata(f).unwrap().permissions().mode() & 0o777, 0o600);
    }
    let source = fs::read_to_string(report.dir.join("source.py")).unwrap();
    for needle in [
        "archway.worker-result/1",
        "--probe",
        "@dlt.resource",
        "os.fchmod(fd, 0o600)",
        "ACME_FEED_API_KEY",
    ] {
        assert!(source.contains(needle), "{needle}");
    }
    assert!(!source.contains("__NAME__") && !source.contains("__ENV__"));

    let snippet: Value =
        serde_json::from_slice(&fs::read(report.dir.join("manifest-snippet.json")).unwrap())
            .unwrap();
    assert_eq!(snippet, report.manifest_snippet);
    let doc = manifest_doc(&root, vec![snippet], serde_json::json!({}));
    let manifest = parse_manifest_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap();
    let c = manifest.connector("acme_feed").unwrap();
    assert_eq!(c.kind, ConnectorKind::DltSource);
    assert_eq!(c.required_env, ["ACME_FEED_API_KEY"]);
    let src = c.source.as_ref().unwrap();
    assert_eq!(
        src.entrypoint,
        DltEntrypoint::Script {
            path: report.dir.join("source.py")
        }
    );
    assert_eq!(src.probe_args, ["--probe"]);
}

#[test]
fn generated_offline_contract_tests_pass_when_python_is_available() {
    let Ok(probe) = Command::new("python3").arg("--version").output() else {
        return;
    };
    if !probe.status.success() {
        return;
    }
    let (_tmp, root) = temp_root();
    let report = scaffold_new_source("demo_source", &root).unwrap();
    let run = Command::new("python3")
        .args(["-I", "-B", "-m", "unittest", "discover", "-s"])
        .arg(&report.dir)
        .args(["-p", "test_*.py"])
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.success(), "{stderr}");
    assert!(stderr.contains("Ran 4 tests"), "{stderr}");
}

#[test]
fn refuses_unsafe_names_existing_dirs_and_symlinks() {
    let (_tmp, root) = temp_root();
    for bad in [
        "",
        "a",
        "Acme",
        "1feed",
        "feed-x",
        "../x",
        "feed/x",
        &"x".repeat(50),
    ] {
        assert!(scaffold_new_source(bad, &root).is_err(), "{bad:?}");
    }
    scaffold_new_source("feed", &root).unwrap();
    fs::write(root.join("feed/source.py"), "custom edits").unwrap();
    assert!(scaffold_new_source("feed", &root).is_err());
    assert_eq!(
        fs::read_to_string(root.join("feed/source.py")).unwrap(),
        "custom edits"
    );
    scaffold_new_source_with("feed", &root, true).unwrap();
    assert_ne!(
        fs::read_to_string(root.join("feed/source.py")).unwrap(),
        "custom edits"
    );

    fs::create_dir(root.join("real")).unwrap();
    std::os::unix::fs::symlink(root.join("real"), root.join("linked")).unwrap();
    assert!(scaffold_new_source_with("linked", &root, true).is_err());
    assert!(scaffold_new_source("feed2", &root.join("linked")).is_err());

    fs::create_dir(root.join("feed3")).unwrap();
    std::os::unix::fs::symlink(root.join("target.py"), root.join("feed3/source.py")).unwrap();
    assert!(scaffold_new_source_with("feed3", &root, true).is_err());
    assert!(!root.join("target.py").exists());
}

#[test]
fn forbidden_prefix_names_get_a_source_prefixed_env_and_round_trip() {
    let (_tmp, root) = temp_root();
    let cases = [
        ("python_feed", "SOURCE_PYTHON_FEED_API_KEY"),
        ("python", "SOURCE_PYTHON_API_KEY"),
        ("uv_index", "SOURCE_UV_INDEX_API_KEY"),
        ("pip_data", "SOURCE_PIP_DATA_API_KEY"),
        ("ld", "SOURCE_LD_API_KEY"),
        ("doppler_feed", "SOURCE_DOPPLER_FEED_API_KEY"),
        ("acme_feed", "ACME_FEED_API_KEY"),
    ];
    for (name, env) in cases {
        let report =
            scaffold_new_source(name, &root.join("out")).unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(report.api_key_env, env, "{name}");
        for file in ["source.py", "manifest-snippet.json"] {
            let text = fs::read_to_string(report.dir.join(file)).unwrap();
            assert!(text.contains(env), "{name}/{file}");
        }
        // test_source.py reads the name from source.py's API_KEY_ENV, so it stays consistent.
        let tests = fs::read_to_string(report.dir.join("test_source.py")).unwrap();
        assert!(
            !tests.contains("__ENV__") && !tests.contains("__NAME__"),
            "{name}"
        );
        let snippet: Value =
            serde_json::from_slice(&fs::read(report.dir.join("manifest-snippet.json")).unwrap())
                .unwrap();
        let doc = manifest_doc(&root, vec![snippet], serde_json::json!({}));
        let manifest = parse_manifest_bytes(&serde_json::to_vec(&doc).unwrap())
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(manifest.connector(name).unwrap().required_env, [env]);
    }
}
