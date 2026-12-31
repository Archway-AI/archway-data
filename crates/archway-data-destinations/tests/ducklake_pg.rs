#![forbid(unsafe_code)]
mod common;

use archway_data_destinations::{
    DestinationBackend, DestinationCapability, DestinationError, DestinationPublishRequest,
    DuckLakeDestination, InMemoryDuckLakeCatalogTransport, WriteMode,
};
use archway_data_manifest::DestinationSpec;
use std::collections::BTreeMap;

#[test]
fn remote_catalog_replays_without_replacing_active_files() {
    let dir = common::scratch();
    let source = dir.root.join("shop.duckdb");
    let lake = dir.root.join("lake");
    common::shop_db(&source);
    let spec = DestinationSpec::DuckLake {
        catalog_dsn_env: "CATALOG".into(),
        data_path: lake.to_string_lossy().into_owned(),
    };
    let marker = "synthetic_catalog_marker";
    let env = BTreeMap::from([(
        "CATALOG".into(),
        format!("postgres://worker:{marker}@db.invalid/lake"),
    )]);
    let mut dest = DuckLakeDestination::from_spec(&spec, &env).unwrap();
    let req = DestinationPublishRequest::new("shop", &source).with_publish_id("first");
    assert_eq!(dest.capability(), DestinationCapability::PreflightOnly);
    let error = dest.publish(&req).unwrap_err();
    assert!(matches!(error, DestinationError::TransportUnavailable(_)));
    assert!(!format!("{dest:?} {error} {error:?}").contains(marker));
    assert!(!lake.exists());

    let mut dest = dest.with_catalog_transport(Box::new(InMemoryDuckLakeCatalogTransport::new()));
    assert_eq!(
        dest.capability(),
        DestinationCapability::ActiveWithTransport
    );
    let missing = req.clone().with_tables([marker]);
    assert!(
        !dest
            .publish(&missing)
            .unwrap_err()
            .to_string()
            .contains(marker)
    );
    let first = dest.publish(&req).unwrap();
    assert_eq!(first.rows_exported, 10);
    assert_eq!(first.tables_published, ["line_items", "orders"]);
    assert!(first.manifest_path.is_none());
    assert!(!format!("{first:?} {dest:?}").contains(marker));
    let reader = dest.reader().unwrap();
    let second = req
        .clone()
        .with_publish_id("second")
        .with_write_mode(WriteMode::Append)
        .with_tables(["orders"]);
    dest.publish(&second).unwrap();
    let replay = dest.publish(&second).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.snapshot_id, "2");
    assert_eq!(reader.snapshot_row_count(2, "shop", "orders").unwrap(), 8);

    dest.publish(&req.clone().with_publish_id("third").with_tables(["orders"]))
        .unwrap();
    let replay = dest.publish(&req).unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.snapshot_id, first.snapshot_id);
    assert_eq!(replay.bytes_written, first.bytes_written);
    assert_eq!(replay.checksums, first.checksums);
    assert_eq!(dest.list_snapshots().unwrap().len(), 3);
    assert!(
        dest.snapshot_files(2, "shop", "orders")
            .unwrap()
            .iter()
            .all(|file| file.end_snapshot == Some(3))
    );
    assert_eq!(reader.snapshot_row_count(3, "shop", "orders").unwrap(), 4);
    assert_eq!(
        reader.snapshot_row_count(3, "shop", "line_items").unwrap(),
        6
    );
    assert!(reader.snapshot_files(4, "shop", "orders").is_err());
    assert!(reader.snapshot_files(3, "shop", "../orders").is_err());
    assert!(
        dest.publish(&req.clone().with_write_mode(WriteMode::Append))
            .is_err()
    );
    common::exec(&source, "UPDATE orders SET amount = 0");
    assert!(dest.publish(&req).is_err());
    assert_eq!(reader.list_snapshots().unwrap().len(), 3);
    let mut other = req;
    other.connector_name = "other".into();
    assert!(!dest.publish(&other).unwrap().replayed);
    assert_eq!(reader.snapshot_row_count(4, "shop", "orders").unwrap(), 4);
    assert_eq!(reader.snapshot_row_count(4, "other", "orders").unwrap(), 4);
}

#[test]
fn router_shares_one_catalog_but_refuses_a_different_dsn() {
    let dir = common::scratch();
    let source = dir.root.join("items.duckdb");
    common::exec(&source, "CREATE TABLE items AS SELECT 1 AS id");
    let mut router = archway_data_destinations::DestinationRouter::new(BTreeMap::from([
        ("FIRST".into(), "postgresql://db.invalid/a".into()),
        ("OTHER".into(), "postgresql://db.invalid/b".into()),
        ("LOCAL".into(), "sqlite:".into()),
    ]))
    .with_ducklake_catalog_transport(Box::new(InMemoryDuckLakeCatalogTransport::new()));
    let spec = |name: &str| DestinationSpec::DuckLake {
        catalog_dsn_env: name.into(),
        data_path: dir.root.join("lake").to_string_lossy().into_owned(),
    };
    let req = DestinationPublishRequest::new("inventory", &source);
    assert!(
        !router
            .route(&spec("FIRST"))
            .unwrap()
            .publish(&req)
            .unwrap()
            .replayed
    );
    assert!(
        router
            .route(&spec("FIRST"))
            .unwrap()
            .publish(&req)
            .unwrap()
            .replayed
    );
    assert!(router.route(&spec("OTHER")).unwrap().publish(&req).is_err());
    assert_eq!(
        router.route(&spec("LOCAL")).unwrap().capability(),
        DestinationCapability::ActiveLocal
    );
}
