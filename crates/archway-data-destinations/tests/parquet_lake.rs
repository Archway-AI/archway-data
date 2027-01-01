#![forbid(unsafe_code)]
mod common;

use archway_data_destinations::{
    DestinationBackend, DestinationCapability, DestinationError, DestinationPublishRequest,
    ParquetCompression, ParquetLakeConfig, ParquetLakeDestination, WriteMode,
    parquet_lake::ParquetManifest, parquet_row_count,
};
use common::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, os::unix::fs::symlink, path::PathBuf};

fn config(loc: &std::path::Path) -> ParquetLakeConfig {
    serde_json::from_value(json!({"base_uri":format!("file://{}",loc.display())})).unwrap()
}

#[test]
fn reads_actual_parts_and_replays_only_verified_manifests() {
    let s = scratch();
    let source = s.root.join("source.duckdb");
    shop_db(&source);
    let root = s.root.join("lake");
    let cfg = config(&root);
    assert!(cfg.partition_by_date);
    assert_eq!(cfg.compression, ParquetCompression::Zstd);
    let mut lake = ParquetLakeDestination::new(cfg, &BTreeMap::new(), None).unwrap();
    assert_eq!(lake.capability(), DestinationCapability::ActiveLocal);
    let request = DestinationPublishRequest::new("shop", &source).with_publish_id("batch-1");
    let first = lake.publish(&request).unwrap();
    let path = root.join("shop/_archway_manifests/batch-1.json");
    assert_eq!(first.manifest_path.as_deref(), path.to_str());
    assert_eq!(mode(&path), 0o600);
    let bytes = fs::read(&path).unwrap();
    let manifest: ParquetManifest = serde_json::from_slice(&bytes).unwrap();
    let date = manifest.date.unwrap();
    chrono::NaiveDate::parse_from_str(&date, "%Y-%m-%d").unwrap();
    assert_eq!(manifest.tables.len(), 2);
    assert_eq!(first.rows_exported, 10);
    let mut paths = Vec::new();
    for part in manifest.tables {
        let local = root.join(format!(
            "shop/{}/dt={date}/publish_id=batch-1/part-0000.parquet",
            part.table
        ));
        assert_eq!(part.uri, format!("file://{}", local.display()));
        assert_eq!(mode(&local), 0o600);
        let content = fs::read(&local).unwrap();
        assert_eq!(part.bytes, content.len() as u64);
        assert_eq!(part.sha256, format!("{:x}", Sha256::digest(&content)));
        assert_eq!(part.sha256, first.checksums[&part.uri]);
        assert_eq!(
            parquet_row_count(&root, std::slice::from_ref(&local)).unwrap(),
            part.rows
        );
        paths.push(local);
    }
    let replay = lake.publish(&request).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.bytes_written, 0);
    assert_eq!(replay.checksums, first.checksums);
    assert_eq!(files_under(&root).len(), 3);
    let mut changed = bytes.clone();
    changed.push(b'\n');
    fs::write(&path, changed).unwrap();
    assert!(matches!(
        lake.publish(&request),
        Err(DestinationError::Parity(_))
    ));
    fs::write(&path, &bytes).unwrap();
    fs::write(&paths[0], b"broken").unwrap();
    assert!(matches!(
        lake.publish(&request),
        Err(DestinationError::Parity(_))
    ));
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn rejects_changed_source_and_preserves_orphans_on_conflict() {
    let s = scratch();
    let source = s.root.join("source.duckdb");
    shop_db(&source);
    let root = s.root.join("lake");
    let mut cfg = config(&root);
    cfg.partition_by_date = false;
    let mut lake = ParquetLakeDestination::new(cfg, &BTreeMap::new(), None).unwrap();
    let request = DestinationPublishRequest::new("shop", &source)
        .with_publish_id("one")
        .with_tables(["orders"]);
    let receipt = lake.publish(&request).unwrap();
    let path = PathBuf::from(receipt.manifest_path.unwrap());
    let part = root.join("shop/orders/publish_id=one/part-0000.parquet");
    let content = fs::read(&part).unwrap();
    fs::remove_file(&path).unwrap();
    let resumed = lake.publish(&request).unwrap();
    assert!(!resumed.replayed);
    assert_eq!(resumed.bytes_written, fs::metadata(&path).unwrap().len());
    exec(&source, "UPDATE orders SET amount=0 WHERE order_id=1");
    assert!(matches!(
        lake.publish(&request),
        Err(DestinationError::Parity(_))
    ));
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        lake.publish(&request),
        Err(DestinationError::Parity(_))
    ));
    assert_eq!(fs::read(&part).unwrap(), content);
    assert!(!path.exists());
}

#[test]
fn writes_selected_codec_and_refuses_symlinks() {
    let s = scratch();
    let source = s.root.join("source.duckdb");
    shop_db(&source);
    let root = s.root.join("lake");
    for (codec, expected) in [
        (ParquetCompression::Snappy, "SNAPPY"),
        (ParquetCompression::Uncompressed, "UNCOMPRESSED"),
        (ParquetCompression::Zstd, "ZSTD"),
    ] {
        let mut cfg = config(&root);
        cfg.compression = codec;
        cfg.partition_by_date = false;
        let mut lake = ParquetLakeDestination::new(cfg, &BTreeMap::new(), None).unwrap();
        let request = DestinationPublishRequest::new("shop", &source)
            .with_publish_id(expected)
            .with_tables(["orders"])
            .with_write_mode(WriteMode::Append);
        lake.publish(&request).unwrap();
        let path = root.join(format!(
            "shop/orders/publish_id={expected}/part-0000.parquet"
        ));
        assert_eq!(
            scalar_string(&format!(
                "SELECT compression FROM parquet_metadata({}) LIMIT 1",
                sql_path(&path)
            )),
            expected
        );
        fs::remove_file(&path).unwrap();
        symlink(&source, &path).unwrap();
        assert!(lake.publish(&request).is_err());
    }
    let link = s.root.join("alias");
    symlink(&root, &link).unwrap();
    assert!(config(&link.join("nested")).validate().is_err());
}

#[test]
fn remote_routes_require_explicit_credentials_and_transport() {
    let mut config: ParquetLakeConfig=serde_json::from_value(json!({"base_uri":"s3://bucket/prefix","access_key_env":"ACCESS","secret_key_env":"SECRET"})).unwrap();
    let no_creds = ParquetLakeDestination::new(config.clone(), &BTreeMap::new(), None).unwrap();
    assert!(matches!(
        no_creds.preflight(),
        Err(DestinationError::MissingEnv(_))
    ));
    let env = BTreeMap::from([
        ("ACCESS".into(), "example".into()),
        ("SECRET".into(), "mock".into()),
    ]);
    let mut lake = ParquetLakeDestination::new(config.clone(), &env, None).unwrap();
    assert_eq!(lake.capability(), DestinationCapability::PreflightOnly);
    lake.preflight().unwrap();
    assert!(matches!(
        lake.publish(&DestinationPublishRequest::new("shop", "unused")),
        Err(DestinationError::TransportUnavailable(_))
    ));
    for uri in [
        "r2://bucket/key",
        "s3://bucket/../unsafe",
        "s3://user@bucket",
        "s3://bucket/prefix?key",
        "s3://bucket/%2e%2e",
        "relative",
        "file://host/path",
        "gs://bucket/key",
    ] {
        config.base_uri = uri.into();
        assert!(config.validate().is_err());
    }
    config.base_uri = "s3://bucket".into();
    config.endpoint_url = Some("http://example.invalid".into());
    assert!(config.validate().is_err());
}

#[test]
fn concurrent_writers_commit_one_immutable_manifest() {
    let s = scratch();
    let source = s.root.join("source.duckdb");
    shop_db(&source);
    let root = s.root.join("lake");
    let request = DestinationPublishRequest::new("shop", source).with_publish_id("one");
    let mut cfg = config(&root);
    cfg.partition_by_date = false;
    let publish = || {
        ParquetLakeDestination::new(cfg.clone(), &BTreeMap::new(), None)
            .unwrap()
            .publish(&request)
            .unwrap()
    };
    let (a, b) = std::thread::scope(|scope| {
        let worker = scope.spawn(publish);
        (publish(), worker.join().unwrap())
    });
    assert_ne!(a.replayed, b.replayed);
    assert_eq!(a.checksums, b.checksums);
    assert_eq!(files_under(&root).len(), 3);
    let verified = publish();
    assert!(verified.replayed);
    assert_eq!(a.checksums, verified.checksums);
}

#[test]
fn default_discovery_never_publishes_archway_bookkeeping_tables() {
    let s = scratch();
    let source = s.root.join("source.duckdb");
    shop_db(&source);
    exec(
        &source,
        "CREATE TABLE _archway_rest_state (stream_name VARCHAR);
         CREATE TABLE _archway_erasure_meta (key VARCHAR, value VARCHAR);
         INSERT INTO _archway_erasure_meta VALUES ('salt', 'secret-salt');
         CREATE TABLE _archway_redacted_customers (customer_id_hmac VARCHAR);
         CREATE TABLE _archway_redacted_orders (order_id_hmac VARCHAR);
         CREATE TABLE _archway_erasure_log (customer_id_hash VARCHAR);
         CREATE TABLE _archway_pending_parents (stream_name VARCHAR, parent_key VARCHAR);
         CREATE TABLE _ARCHWAY_Webhook_Batch (delivery_hash VARCHAR);",
    );
    let tables = archway_data_destinations::inspect_source(&source, "main", None).unwrap();
    let mut names: Vec<_> = tables.iter().map(|t| t.name.as_str()).collect();
    names.sort();
    assert_eq!(names, ["line_items", "orders"]);

    let root = s.root.join("lake");
    let mut lake = ParquetLakeDestination::new(config(&root), &BTreeMap::new(), None).unwrap();
    let receipt = lake
        .publish(&DestinationPublishRequest::new("shop", &source).with_publish_id("batch-1"))
        .unwrap();
    let manifest: ParquetManifest =
        serde_json::from_slice(&fs::read(receipt.manifest_path.unwrap()).unwrap()).unwrap();
    assert!(
        manifest
            .tables
            .iter()
            .all(|t| !t.table.to_ascii_lowercase().starts_with("_archway_")),
        "{:?}",
        manifest.tables.iter().map(|t| &t.table).collect::<Vec<_>>()
    );
    assert_eq!(manifest.tables.len(), 2);
}
