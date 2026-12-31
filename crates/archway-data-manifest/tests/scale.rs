mod common;

use std::fs;
use std::ops::Range;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::time::Instant;

use archway_data_manifest::{
    MANIFEST_SCHEMA_V1, MANIFEST_SCHEMA_V2, inspect_connector_shards, load_manifest,
};
use common::{crate_fixture, read_json, stage_doc, temp_root};
use serde_json::{Value, json};

fn connector(index: usize) -> Value {
    json!({
        "kind": "sql_source",
        "name": format!("source_{index}"),
        "spec_path": "specs/sql.json",
        "dataset_name": "source",
        "database_filename": format!("raw_{index}.duckdb"),
        "schedule": {"interval_seconds": 3600}
    })
}

fn connectors(range: Range<usize>) -> Value {
    Value::Array(range.map(connector).collect())
}

fn manifest() -> Value {
    json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "tenant",
        "work_root": "/var/lib/archway-sync/work",
        "state_root": "/var/lib/archway-sync/state",
        "receipt_dir": "/var/lib/archway-sync/receipts",
        "connectors": [],
        "connectors_dir": "shards",
        "max_parallel_connectors": 128,
        "ledger_dsn_env": "CONTROL_PLANE_DSN"
    })
}

#[track_caller]
fn expect_error(path: &Path, reason: &str) {
    let error = load_manifest(path).unwrap_err().to_string();
    assert!(error.contains(reason), "expected {reason}, got {error}");
}

fn write_json(path: &Path, doc: &Value) {
    fs::write(path, serde_json::to_vec(doc).unwrap()).unwrap();
}

#[test]
fn load_500_sharded_connectors() {
    let (_dir, root) = temp_root();
    let dir = root.join("shards");
    fs::create_dir(&dir).unwrap();
    for chunk in (0..50).rev() {
        let start = 10 * chunk;
        write_json(
            &dir.join(format!("{chunk:02}.json")),
            &connectors(start..start + 10),
        );
    }
    let path = stage_doc(&manifest(), &root);
    let start = Instant::now();
    let parsed = load_manifest(&path).unwrap();
    let elapsed = start.elapsed();
    assert_eq!(parsed.connectors.len(), 500);
    for (index, conn) in parsed.connectors.iter().enumerate() {
        assert_eq!(conn.name, format!("source_{index}"));
        assert_eq!(conn.database_filename, format!("raw_{index}.duckdb"));
        assert_eq!(
            conn.spec_path.as_ref().unwrap(),
            &root.join("specs/sql.json")
        );
    }
    eprintln!(
        "load_manifest validated 500 connectors from 50 shards in {:.3} ms",
        elapsed.as_secs_f64() * 1000.0
    );
}

#[test]
fn merges_inline_objects_and_arrays_in_order_and_checks_global_uniqueness() {
    let (_dir, root) = temp_root();
    let dir = root.join("shards");
    fs::create_dir(&dir).unwrap();
    write_json(&dir.join("b.json"), &connectors(2..4));
    write_json(&dir.join("a.json"), &connector(1));
    fs::write(dir.join("ignored.txt"), "invalid json").unwrap();
    let mut doc = manifest();
    doc["connectors"] = connectors(0..1);
    doc["store_views"] = json!({"schema_map": {"source_3": "last_source"}});
    let path = stage_doc(&doc, &root);
    let parsed = load_manifest(&path).unwrap();
    assert_eq!(parsed.connectors_dir.as_ref(), Some(&dir));
    assert_eq!(inspect_connector_shards(&dir).unwrap(), 2);
    assert_eq!(parsed.ledger_dsn_env.as_deref(), Some("CONTROL_PLANE_DSN"));
    assert!(
        parsed
            .secret_env_names()
            .contains(&"CONTROL_PLANE_DSN".to_string())
    );
    assert_eq!(
        parsed
            .enabled_connectors()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["source_0", "source_1", "source_2", "source_3"]
    );
    for (key, value) in [
        ("name", "source_0"),
        ("name", "source_1"),
        ("database_filename", "RAW_0.duckdb"),
        ("database_filename", "raw_1.duckdb"),
    ] {
        let mut duplicate = connector(4);
        duplicate[key] = json!(value);
        write_json(&dir.join("c.json"), &duplicate);
        expect_error(&path, "duplicat");
    }
}

#[test]
fn enforces_sharded_manifest_size_and_combined_connector_limits() {
    let (_dir, root) = temp_root();
    let dir = root.join("shards");
    fs::create_dir(&dir).unwrap();
    let mut doc = manifest();
    let empty = stage_doc(&doc, &root);
    assert!(load_manifest(&empty).is_err());

    doc["connectors"] = connectors(0..300);
    let path = stage_doc(&doc, &root);
    let shard_path = dir.join("all.json");
    write_json(&shard_path, &connectors(300..1024));
    let mut bytes = fs::read(&shard_path).unwrap();
    bytes.resize(256 * 1024, b' ');
    fs::write(&shard_path, &bytes).unwrap();
    let mut root_bytes = fs::read(&path).unwrap();
    root_bytes.resize(256 * 1024, b' ');
    fs::write(&path, &root_bytes).unwrap();
    assert_eq!(load_manifest(&path).unwrap().connectors.len(), 1024);
    root_bytes.push(b' ');
    fs::write(&path, &root_bytes).unwrap();
    expect_error(&path, "manifest exceeds max size (262144 bytes)");
    fs::write(&path, &root_bytes[..256 * 1024]).unwrap();
    bytes.push(b' ');
    fs::write(&shard_path, bytes).unwrap();
    expect_error(&path, "256 KiB");
    write_json(&shard_path, &connectors(300..1025));
    expect_error(&path, "1024");
    write_json(&shard_path, &json!([]));
    let mut inline = read_json(&path);
    inline["connectors"] = connectors(0..1025);
    write_json(&path, &inline);
    expect_error(&path, "1024");
}

#[test]
fn bounds_shard_file_count_even_for_empty_arrays() {
    let (_dir, root) = temp_root();
    let dir = root.join("shards");
    fs::create_dir(&dir).unwrap();
    let mut doc = manifest();
    doc["connectors"] = connectors(0..1);
    let path = stage_doc(&doc, &root);
    for index in 0..1024 {
        fs::write(dir.join(format!("{index}.json")), "[]").unwrap();
    }
    assert_eq!(load_manifest(&path).unwrap().connectors.len(), 1);
    fs::write(dir.join("extra.json"), "[]").unwrap();
    expect_error(&path, "1024 shard files");
}

fn assert_inline_manifest_limits(schema: &str) {
    let (_dir, root) = temp_root();
    let mut doc = read_json(&crate_fixture("all-providers.example.json"));
    doc["schema"] = json!(schema);
    doc["max_parallel_connectors"] = json!(16);
    let template = doc["connectors"][0].clone();
    doc["connectors"] = Value::Array(
        (0..64)
            .map(|index| {
                let mut spec = template.clone();
                spec["name"] = json!(format!("source_{index}"));
                spec["database_filename"] = json!(format!("raw_{index}.duckdb"));
                spec
            })
            .collect(),
    );
    let path = stage_doc(&doc, &root);
    let mut bytes = fs::read(&path).unwrap();
    bytes.resize(256 * 1024, b' ');
    fs::write(&path, &bytes).unwrap();
    let parsed = load_manifest(&path).unwrap();
    assert_eq!(parsed.connectors.len(), 64);
    assert_eq!(parsed.max_parallel_connectors, 16);

    bytes.push(b' ');
    fs::write(&path, bytes).unwrap();
    assert_eq!(
        load_manifest(&path).unwrap_err().to_string(),
        "manifest exceeds max size (262144 bytes)"
    );

    doc["max_parallel_connectors"] = json!(17);
    assert_eq!(
        load_manifest(&stage_doc(&doc, &root))
            .unwrap_err()
            .to_string(),
        "max_parallel_connectors must be an integer in [1, 16]"
    );
    doc["max_parallel_connectors"] = json!(16);
    doc["connectors"].as_array_mut().unwrap().push(template);
    for count in [65, 0] {
        doc["connectors"].as_array_mut().unwrap().truncate(count);
        assert_eq!(
            load_manifest(&stage_doc(&doc, &root))
                .unwrap_err()
                .to_string(),
            "connectors must be a non-empty list of 1..64 connector specs"
        );
    }
}

#[test]
fn v1_retains_inline_manifest_limits() {
    assert_inline_manifest_limits(MANIFEST_SCHEMA_V1);
}

#[test]
fn v2_without_connectors_dir_retains_inline_manifest_limits() {
    assert_inline_manifest_limits(MANIFEST_SCHEMA_V2);
}

#[test]
fn refuses_traversal_links_and_non_regular_shards() {
    let (_dir, root) = temp_root();
    let dir = root.join("shards");
    fs::create_dir(&dir).unwrap();
    write_json(&dir.join("good.json"), &connector(0));
    symlink(&dir, root.join("alias")).unwrap();
    let mut doc = manifest();
    for invalid in [
        "alias",
        "alias/.",
        "../shards",
        "shards/../shards",
        "shards/good.json",
    ] {
        doc["connectors_dir"] = json!(invalid);
        assert!(load_manifest(&stage_doc(&doc, &root)).is_err(), "{invalid}");
    }
    doc["connectors_dir"] = json!(dir);
    assert!(load_manifest(&stage_doc(&doc, &root)).is_err());
    let path = stage_doc(&manifest(), &root);
    let bad = dir.join("bad.json");
    symlink(dir.join("good.json"), &bad).unwrap();
    expect_error(&path, "symlink");
    fs::remove_file(&bad).unwrap();
    rustix::fs::mkfifoat(rustix::fs::CWD, &bad, rustix::fs::Mode::RUSR).unwrap();
    expect_error(&path, "regular");
    fs::remove_file(&bad).unwrap();
    fs::create_dir(&bad).unwrap();
    expect_error(&path, "regular");
}

#[test]
fn rejects_invalid_shard_json_and_connector_semantics() {
    let (_dir, root) = temp_root();
    let dir = root.join("shards");
    fs::create_dir(&dir).unwrap();
    let mut doc = manifest();
    doc["connectors"] = connectors(0..1);
    let path = stage_doc(&doc, &root);
    let duplicate = serde_json::to_string(&connector(1)).unwrap().replace(
        r#""name":"source_1""#,
        r#""name":"source_1","name":"source_1""#,
    );
    fs::write(dir.join("bad.json"), duplicate).unwrap();
    expect_error(&path, "strict JSON");
    for invalid in [
        b"[NaN]".as_slice(),
        b"Infinity",
        b"false",
        b"[3]",
        b"\xef\xbb\xbf[]",
        b"[\xff]",
        b"{}",
    ] {
        fs::write(dir.join("bad.json"), invalid).unwrap();
        assert!(load_manifest(&path).is_err());
    }
    let mut unknown = connector(1);
    unknown["unknown"] = json!(true);
    write_json(&dir.join("bad.json"), &unknown);
    expect_error(&path, "unknown");
}

#[test]
fn validates_v2_options_and_parallelism_independently_of_the_worker_pool() {
    let (_dir, root) = temp_root();
    let mut doc = manifest();
    fs::create_dir(root.join("shards")).unwrap();
    doc["connectors"] = connectors(0..1);
    for invalid in ["invalid env", "PYTHONPATH", "postgres://invalid"] {
        doc["ledger_dsn_env"] = json!(invalid);
        let error = load_manifest(&stage_doc(&doc, &root))
            .unwrap_err()
            .to_string();
        assert!(error.contains("ledger_dsn_env"));
        assert!(!error.contains(invalid));
    }
    doc.as_object_mut().unwrap().remove("ledger_dsn_env");
    let parsed = load_manifest(&stage_doc(&doc, &root)).unwrap();
    assert_eq!(parsed.max_parallel_connectors, 128);
    let serialized = serde_json::to_value(parsed).unwrap();
    assert!(serialized.get("ledger_dsn_env").is_none());
    for invalid in [0, 129] {
        doc["max_parallel_connectors"] = json!(invalid);
        expect_error(&stage_doc(&doc, &root), "max_parallel_connectors");
    }
    doc["max_parallel_connectors"] = json!(128);
    doc["worker_pool"] = json!({"max_workers_per_venv":17});
    expect_error(&stage_doc(&doc, &root), "max_workers_per_venv");
    doc.as_object_mut().unwrap().remove("worker_pool");
    doc.as_object_mut().unwrap().remove("connectors_dir");
    doc["max_parallel_connectors"] = json!(16);
    let parsed = load_manifest(&stage_doc(&doc, &root)).unwrap();
    assert!(
        serde_json::to_value(parsed)
            .unwrap()
            .get("connectors_dir")
            .is_none()
    );
    doc["schema"] = json!(MANIFEST_SCHEMA_V1);
    for key in ["connectors_dir", "ledger_dsn_env"] {
        doc[key] = Value::Null;
        expect_error(&stage_doc(&doc, &root), "unknown key");
        doc.as_object_mut().unwrap().remove(key);
    }
}
