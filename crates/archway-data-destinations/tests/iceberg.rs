mod common;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use archway_data_destinations::{
    DESTINATION_PUBLISH_SCHEMA, DestinationBackend, DestinationCapability, DestinationError,
    DestinationPublishRequest, DestinationRouter, IcebergFaultPoint, IcebergParquetDestination,
    WriteMode, read_iceberg_rows, read_iceberg_snapshot_at, read_iceberg_snapshot_metadata,
    read_namespace_commit, verify_iceberg_table_parity, verify_namespace_pointers,
};
use archway_data_manifest::DestinationSpec;
use common::{files_under, mode, scalar_string, scratch, shop_db, sql_path};
use rust_decimal::Decimal;
use serde_json::Value;

fn iceberg_spec(catalog_uri: &str, warehouse: &str) -> DestinationSpec {
    DestinationSpec::Iceberg {
        catalog_uri: catalog_uri.into(),
        warehouse: warehouse.into(),
        credential_env: "ICEBERG_TOKEN".into(),
    }
}

fn local_spec(warehouse: &str) -> DestinationSpec {
    iceberg_spec("", warehouse)
}

/// `field_id` of every leaf column of a Parquet file, keyed by column name.
fn parquet_field_ids(path: &std::path::Path) -> BTreeMap<String, i64> {
    let con = duckdb::Connection::open_in_memory().unwrap();
    let mut stmt = con
        .prepare(&format!(
            "SELECT name, field_id FROM parquet_schema({}) WHERE field_id IS NOT NULL",
            sql_path(path)
        ))
        .unwrap();
    stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Replace `table`'s committed metadata with `body` and re-sign the namespace commit record
/// and its pointer, so checks behind the digest chain stay reachable.
fn recommit_metadata(ns: &Path, table: &str, body: &[u8]) {
    let sha = archway_data_core::pyfmt::sha256_hex;
    let pointer_path = ns.join("_archway_namespace_commits/current.json");
    let mut pointer: Value = serde_json::from_slice(&fs::read(&pointer_path).unwrap()).unwrap();
    let commit_path = ns.join(pointer["commit_file"].as_str().unwrap());
    let mut commit: Value = serde_json::from_slice(&fs::read(&commit_path).unwrap()).unwrap();
    let entry = &mut commit["tables"][table];
    fs::write(ns.join(entry["metadata_file"].as_str().unwrap()), body).unwrap();
    entry["metadata_sha256"] = Value::String(sha(body));
    let commit_body = serde_json::to_vec_pretty(&commit).unwrap();
    fs::write(&commit_path, &commit_body).unwrap();
    pointer["commit_sha256"] = Value::String(sha(&commit_body));
    fs::write(&pointer_path, serde_json::to_vec_pretty(&pointer).unwrap()).unwrap();
}

/// Every file under `root` with its bytes.
fn tree_bytes(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    files_under(root)
        .into_iter()
        .map(|f| {
            let bytes = fs::read(&f).unwrap();
            (f, bytes)
        })
        .collect()
}

fn metadata_field_ids(
    snap: &archway_data_destinations::IcebergTableSnapshot,
) -> BTreeMap<String, i64> {
    snap.fields.iter().map(|f| (f.name.clone(), f.id)).collect()
}

#[test]
fn publishes_iceberg_v2_snapshots_with_avro_manifests_field_ids_and_exact_parity() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let warehouse = s.root.join("warehouse");
    let mut router = DestinationRouter::new(BTreeMap::new());
    let mut dest = router
        .route(&local_spec(&format!("file://{}", warehouse.display())))
        .unwrap();
    assert_eq!(dest.kind(), "iceberg");
    assert_eq!(dest.capability(), DestinationCapability::ActiveLocal);

    // --- v1 ---
    let r1 = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_eq!(r1.schema, DESTINATION_PUBLISH_SCHEMA);
    assert_eq!(r1.destination_kind, "iceberg");
    assert_eq!(r1.connector_name, "shop");
    assert_eq!(r1.publish_id.len(), 36);
    assert_eq!(
        r1.tables_published,
        vec!["line_items", "orders"],
        "dlt bookkeeping tables are skipped"
    );
    assert_eq!(r1.rows_exported, 10);
    assert_eq!(
        r1.table_outcomes.get("orders").map(String::as_str),
        Some("committed")
    );
    let publish_manifest = r1.manifest_path.clone().unwrap();
    assert_eq!(mode(publish_manifest.as_ref()), 0o600);

    // bytes_written covers data + Avro manifests + Avro manifest lists + metadata JSON +
    // namespace commit record + its pointer.
    let ns = warehouse.join("shop");
    let artifact_bytes: u64 = r1
        .checksums
        .keys()
        .map(|k| fs::metadata(warehouse.join(k)).unwrap().len())
        .sum();
    let pointer = fs::metadata(ns.join("_archway_namespace_commits/current.json"))
        .unwrap()
        .len();
    assert_eq!(r1.bytes_written, artifact_bytes + pointer);
    assert_eq!(
        r1.checksums.len(),
        2 * 4 + 1,
        "data, manifest, manifest list, metadata per table + commit record"
    );
    for (rel, sha) in &r1.checksums {
        assert_eq!(
            &archway_data_core::pyfmt::sha256_hex(&fs::read(warehouse.join(rel)).unwrap()),
            sha,
            "{rel}"
        );
    }

    let orders_root = ns.join("orders");
    let sid1: i64 = r1.snapshot_id.parse().unwrap();
    let data1 = orders_root.join(format!("data/{sid1}-orders.parquet"));
    assert_eq!(mode(&data1), 0o600);
    assert_eq!(&fs::read(&data1).unwrap()[..4], b"PAR1");
    let codecs = scalar_string(&format!(
        "SELECT string_agg(DISTINCT compression, ',') FROM parquet_metadata({})",
        sql_path(&data1)
    ));
    assert_eq!(codecs, "ZSTD");
    assert_eq!(
        fs::read_to_string(orders_root.join("metadata/version-hint.text")).unwrap(),
        "1"
    );

    let meta: Value =
        serde_json::from_slice(&fs::read(orders_root.join("metadata/v1.metadata.json")).unwrap())
            .unwrap();
    assert_eq!(meta["format-version"], 2);
    assert_eq!(meta["current-snapshot-id"], sid1);
    assert_eq!(
        meta["location"],
        format!("file://{}", orders_root.display())
    );
    assert!(
        meta["properties"]
            .get("archway.manifest-encoding")
            .is_none(),
        "no JSON manifest hack"
    );
    assert!(
        meta["properties"].get("archway.catalog-uri").is_none(),
        "catalog URIs are never persisted"
    );
    let fields = meta["schemas"][0]["fields"].as_array().unwrap();
    let field = |name: &str| fields.iter().find(|f| f["name"] == name).unwrap().clone();
    assert_eq!(field("amount")["type"], "decimal(12, 2)");
    assert_eq!(field("amount")["required"], true);
    assert_eq!(field("order_id")["type"], "int");
    assert_eq!(field("customer")["required"], false);

    // Real Avro OCF manifest list + manifest.
    let snap1 = read_iceberg_snapshot_metadata(&orders_root).unwrap();
    assert_eq!(
        &fs::read(&snap1.manifest_list_path).unwrap()[..4],
        b"Obj\x01"
    );
    assert_eq!(&fs::read(&snap1.manifest_path).unwrap()[..4], b"Obj\x01");
    assert!(
        snap1
            .manifest_list_path
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with(&format!("snap-{sid1}-1-"))
    );
    assert!(snap1.manifest_path.to_str().unwrap().ends_with("-m0.avro"));
    assert!(
        files_under(&orders_root)
            .iter()
            .all(|f| !f.to_string_lossy().ends_with(".json")
                || f.to_string_lossy().ends_with(".metadata.json"))
    );
    assert_eq!(snap1.data_files.len(), 1);
    assert_eq!(snap1.data_files[0].record_count, 4);

    // Every Parquet column carries the metadata field id.
    assert_eq!(parquet_field_ids(&data1), metadata_field_ids(&snap1));

    let parity = verify_iceberg_table_parity(&source, &orders_root).unwrap();
    assert_eq!(
        (
            parity.source_rows,
            parity.metadata_records,
            parity.parquet_rows,
            parity.files_verified
        ),
        (4, 4, 4, 1)
    );
    assert!(parity.schema_verified);
    assert_eq!(
        (parity.source_minus_exported, parity.exported_minus_source),
        (0, 0)
    );
    assert_eq!(parity.chain_links_verified, 5);
    assert_eq!(
        verify_iceberg_table_parity(&source, &ns.join("line_items"))
            .unwrap()
            .parquet_rows,
        6
    );

    // Exact Decimal parity read back from Parquet.
    let parquet_sum = scalar_string(&format!(
        "SELECT CAST(sum(amount) AS VARCHAR) FROM read_parquet({})",
        sql_path(&data1)
    ));
    assert_eq!(
        Decimal::from_str(&parquet_sum).unwrap(),
        Decimal::new(15375, 2)
    );
    assert_eq!(
        scalar_string(&format!(
            "SELECT typeof(amount) FROM read_parquet({}) LIMIT 1",
            sql_path(&data1)
        )),
        "DECIMAL(12,2)"
    );

    // Namespace commit record.
    let commit = read_namespace_commit(&ns).unwrap().unwrap();
    assert_eq!(commit.sequence, 1);
    assert_eq!(commit.publish_id, r1.publish_id);
    assert_eq!(commit.tables["orders"].metadata_version, 1);
    assert!(
        verify_namespace_pointers(&ns)
            .unwrap()
            .iter()
            .all(|t| t.consistent)
    );

    // --- v2: one more order, incremental snapshot of orders only ---
    common::exec(
        &source,
        "INSERT INTO orders VALUES (5, 'synthetic-e', 1.25, NULL)",
    );
    let r2 = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"]))
        .unwrap();
    assert_eq!(r2.tables_published, vec!["orders"]);
    assert_eq!(r2.rows_exported, 5);
    let sid2: i64 = r2.snapshot_id.parse().unwrap();
    assert!(sid2 > sid1);
    let snap2 = read_iceberg_snapshot_metadata(&orders_root).unwrap();
    assert_eq!(
        (
            snap2.metadata_version,
            snap2.last_sequence_number,
            snap2.snapshot_count
        ),
        (2, 2, 2)
    );
    assert_eq!(snap2.table_uuid, snap1.table_uuid);
    assert_eq!(snap2.metadata["snapshots"][1]["parent-snapshot-id"], sid1);
    assert_eq!(
        snap2.metadata["snapshots"][1]["summary"]["operation"],
        "overwrite"
    );
    assert_eq!(
        snap2.metadata["schemas"].as_array().unwrap().len(),
        1,
        "unchanged schema is reused"
    );
    assert!(data1.is_file(), "v1 data file is retained for time travel");
    assert_eq!(
        verify_iceberg_table_parity(&source, &orders_root)
            .unwrap()
            .parquet_rows,
        5
    );
    // Time travel through the Avro chain.
    assert_eq!(
        read_iceberg_rows(&orders_root, Some(sid1))
            .unwrap()
            .rows
            .len(),
        4
    );
    assert_eq!(read_iceberg_rows(&orders_root, None).unwrap().rows.len(), 5);
    let commit2 = read_namespace_commit(&ns).unwrap().unwrap();
    assert_eq!((commit2.sequence, commit2.previous_sequence), (2, Some(1)));
    assert!(
        commit2.tables["orders"].published && !commit2.tables["line_items"].published,
        "carried forward"
    );
    assert_eq!(
        fs::read_to_string(ns.join("line_items/metadata/version-hint.text")).unwrap(),
        "1"
    );

    for f in files_under(&warehouse) {
        assert_eq!(mode(&f), 0o600, "{} must be 0600", f.display());
    }
    assert_eq!(mode(&orders_root), 0o700);
    assert!(
        files_under(&warehouse)
            .iter()
            .all(|f| !f.to_string_lossy().contains(".archway-staging-"))
    );
}

#[test]
fn parity_detects_tampering_drift_value_mutation_and_offsetting_changes() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let mut dest = IcebergParquetDestination::local(s.root.join("wh")).unwrap();
    let r = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"]))
        .unwrap();
    let root = s.root.join("wh/shop/orders");
    verify_iceberg_table_parity(&source, &root).unwrap();

    // Same row count, every amount +1.00.
    common::exec(&source, "UPDATE orders SET amount = amount + 1.00");
    let err = verify_iceberg_table_parity(&source, &root).unwrap_err();
    assert!(matches!(err, DestinationError::Parity(_)), "{err}");
    common::exec(&source, "UPDATE orders SET amount = amount - 1.00");
    verify_iceberg_table_parity(&source, &root).unwrap();

    // Offsetting edits: identical row count AND identical sum.
    let sum = |p: &std::path::Path| {
        scalar_string(&format!(
            "ATTACH {} AS s (READ_ONLY); SELECT CAST(sum(amount) AS VARCHAR) FROM s.orders",
            sql_path(p)
        ))
    };
    let before = sum(&source);
    common::exec(
        &source,
        "UPDATE orders SET amount = amount + 1.00 WHERE order_id = 1; UPDATE orders SET amount = amount - 1.00 WHERE order_id = 2;",
    );
    assert_eq!(sum(&source), before);
    let err = verify_iceberg_table_parity(&source, &root).unwrap_err();
    assert!(matches!(err, DestinationError::Parity(_)), "{err}");
    common::exec(
        &source,
        "UPDATE orders SET amount = amount - 1.00 WHERE order_id = 1; UPDATE orders SET amount = amount + 1.00 WHERE order_id = 2;",
    );
    verify_iceberg_table_parity(&source, &root).unwrap();

    // Duplicate row with an equal-count deletion elsewhere.
    common::exec(
        &source,
        "DELETE FROM orders WHERE order_id = 4; INSERT INTO orders SELECT * FROM orders WHERE order_id = 1;",
    );
    assert!(matches!(
        verify_iceberg_table_parity(&source, &root),
        Err(DestinationError::Parity(_))
    ));
    common::exec(
        &source,
        "DELETE FROM orders WHERE order_id = 1; INSERT INTO orders VALUES (1, 'synthetic-a', 25.50, TIMESTAMP '2026-01-01 10:00:00'), (4, 'synthetic-d', 50.00, NULL);",
    );
    verify_iceberg_table_parity(&source, &root).unwrap();

    // Decimal scale change with identical values.
    let scaled = s.root.join("scaled.duckdb");
    shop_db(&scaled);
    common::exec(
        &scaled,
        "ALTER TABLE orders ALTER amount TYPE DECIMAL(12,3)",
    );
    assert!(matches!(
        verify_iceberg_table_parity(&scaled, &root),
        Err(DestinationError::Parity(_))
    ));

    // Source drift and data-file tampering.
    common::exec(&source, "DELETE FROM orders WHERE order_id = 4");
    assert!(matches!(
        verify_iceberg_table_parity(&source, &root),
        Err(DestinationError::Parity(_))
    ));
    let data = root.join(format!("data/{}-orders.parquet", r.snapshot_id));
    let mut bytes = fs::read(&data).unwrap();
    let last = bytes.len() - 10;
    bytes[last] ^= 0xff;
    fs::write(&data, bytes).unwrap();
    assert!(matches!(
        verify_iceberg_table_parity(&source, &root),
        Err(DestinationError::Parity(_))
    ));
}

#[test]
fn schema_evolution_preserves_field_ids_for_reordered_and_widened_columns_and_rejects_incompatible_changes()
 {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let wh = s.root.join("wh");
    let mut dest = IcebergParquetDestination::local(&wh).unwrap();
    let r1 = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"]))
        .unwrap();
    let root = wh.join("shop/orders");
    let v1 = read_iceberg_snapshot_metadata(&root).unwrap();
    let ids1 = metadata_field_ids(&v1);

    // Reorder columns, widen order_id INT -> BIGINT and amount DECIMAL(12,2) -> DECIMAL(18,2), add a column.
    common::exec(
        &source,
        "CREATE TABLE orders_v2 AS SELECT CAST(amount AS DECIMAL(18,2)) AS amount, ordered_at, customer, CAST(order_id AS BIGINT) AS order_id, 'n' || order_id AS note FROM orders;
         DROP TABLE orders; ALTER TABLE orders_v2 RENAME TO orders;",
    );
    let r2 = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"]))
        .unwrap();
    let v2 = read_iceberg_snapshot_metadata(&root).unwrap();
    let ids2 = metadata_field_ids(&v2);
    for name in ["order_id", "customer", "amount", "ordered_at"] {
        assert_eq!(ids1[name], ids2[name], "{name} keeps its field id");
    }
    assert_eq!(ids2["note"], 5, "new column gets a fresh id");
    assert_eq!(
        v2.fields
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["amount", "ordered_at", "customer", "order_id", "note"]
    );
    assert_eq!(
        v2.fields
            .iter()
            .find(|f| f.name == "order_id")
            .unwrap()
            .field_type,
        "long"
    );
    assert_eq!(
        v2.fields
            .iter()
            .find(|f| f.name == "amount")
            .unwrap()
            .field_type,
        "decimal(18, 2)"
    );
    assert_eq!(v2.metadata["schemas"].as_array().unwrap().len(), 2);
    assert_eq!(parquet_field_ids(&v2.data_files[0].path), ids2);
    assert_eq!(parquet_field_ids(&v1.data_files[0].path), ids1);
    verify_iceberg_table_parity(&source, &root).unwrap();

    // Read both snapshots back through Avro manifests + Parquet field-id resolution.
    let old = read_iceberg_rows(&root, Some(r1.snapshot_id.parse().unwrap())).unwrap();
    assert_eq!(
        old.columns,
        ["order_id", "customer", "amount", "ordered_at"]
    );
    assert_eq!(
        old.rows[0],
        vec![
            Some("1".into()),
            Some("synthetic-a".into()),
            Some("25.50".into()),
            Some("2026-01-01 10:00:00".into())
        ]
    );
    let new = read_iceberg_rows(&root, Some(r2.snapshot_id.parse().unwrap())).unwrap();
    assert_eq!(
        new.columns,
        ["amount", "ordered_at", "customer", "order_id", "note"]
    );
    let first = new
        .rows
        .iter()
        .find(|r| r[3].as_deref() == Some("1"))
        .unwrap();
    assert_eq!(
        first,
        &vec![
            Some("25.50".into()),
            Some("2026-01-01 10:00:00".into()),
            Some("synthetic-a".into()),
            Some("1".into()),
            Some("n1".into())
        ]
    );
    // The old snapshot read with the old schema still resolves by id after the reorder.
    let at_v1 = read_iceberg_snapshot_at(&root, Some(r1.snapshot_id.parse().unwrap())).unwrap();
    assert_eq!(at_v1.schema_id, 0);

    // Incompatible change (VARCHAR -> INTEGER) is refused before anything is written.
    let before = files_under(&root);
    common::exec(
        &source,
        "ALTER TABLE orders DROP COLUMN customer; ALTER TABLE orders ADD COLUMN customer INTEGER;",
    );
    let err = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"]))
        .unwrap_err();
    assert!(matches!(err, DestinationError::Unsupported(_)), "{err}");
    assert!(err.to_string().contains("customer"), "{err}");
    assert_eq!(
        files_under(&root),
        before,
        "no files written for a refused evolution"
    );
    assert_eq!(
        fs::read_to_string(root.join("metadata/version-hint.text")).unwrap(),
        "2"
    );
    // Narrowing (BIGINT -> INTEGER) is refused too.
    common::exec(
        &source,
        "ALTER TABLE orders DROP COLUMN customer; ALTER TABLE orders ALTER order_id TYPE INTEGER;",
    );
    assert!(matches!(
        dest.publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"])),
        Err(DestinationError::Unsupported(_))
    ));
}

#[test]
fn remote_catalog_uri_fails_closed_without_writing_files() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let wh = s.root.join("wh");
    let remote = iceberg_spec(
        "https://catalog.example.invalid/api/v1?token=synthetic-catalog-token",
        wh.to_str().unwrap(),
    );

    let mut router = DestinationRouter::new(BTreeMap::new());
    let d = router.route(&remote).unwrap();
    assert_eq!(d.capability(), DestinationCapability::PreflightOnly);
    assert_eq!(
        d.preflight().unwrap_err(),
        DestinationError::MissingEnv("ICEBERG_TOKEN".into())
    );

    let mut router = DestinationRouter::new(BTreeMap::from([(
        "ICEBERG_TOKEN".to_string(),
        "synthetic-token-value".to_string(),
    )]));
    let mut d = router.route(&remote).unwrap();
    assert_eq!(d.capability(), DestinationCapability::PreflightOnly);
    d.preflight().unwrap();
    let err = d
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap_err();
    assert!(
        matches!(err, DestinationError::TransportUnavailable(_)),
        "{err}"
    );
    let text = format!("{err} {err:?} {d:?}");
    assert!(
        !text.contains("synthetic-catalog-token") && !text.contains("catalog.example.invalid"),
        "{text}"
    );
    assert!(!wh.exists(), "nothing written under the local warehouse");

    // Explicit file:// catalogs are local.
    let local = iceberg_spec(
        &format!("file://{}", s.root.join("cat").display()),
        wh.to_str().unwrap(),
    );
    assert_eq!(
        DestinationRouter::new(BTreeMap::new())
            .route(&local)
            .unwrap()
            .capability(),
        DestinationCapability::ActiveLocal
    );
    assert!(matches!(
        DestinationRouter::new(BTreeMap::new())
            .route(&iceberg_spec("not a uri", wh.to_str().unwrap())),
        Err(DestinationError::InvalidConfig(_))
    ));
}

#[test]
fn namespace_commit_detects_and_recovers_interrupted_multi_table_publishes() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let wh = s.root.join("wh");
    let ns = wh.join("shop");
    let mut dest = IcebergParquetDestination::local(&wh).unwrap();
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    let hint = |t: &str| fs::read_to_string(ns.join(t).join("metadata/version-hint.text")).unwrap();

    // Crash before the namespace commit: nothing becomes visible.
    common::exec(
        &source,
        "INSERT INTO orders VALUES (5, 'synthetic-e', 1.25, NULL)",
    );
    let mut before = IcebergParquetDestination::local(&wh)
        .unwrap()
        .with_fault_point(IcebergFaultPoint::BeforeNamespaceCommit);
    assert!(
        before
            .publish(&DestinationPublishRequest::new("shop", &source))
            .is_err()
    );
    assert_eq!(read_namespace_commit(&ns).unwrap().unwrap().sequence, 1);
    assert_eq!(
        (hint("orders"), hint("line_items")),
        ("1".into(), "1".into())
    );
    assert!(
        verify_namespace_pointers(&ns)
            .unwrap()
            .iter()
            .all(|t| t.consistent)
    );

    // Crash between table hint swaps: the lagging table is reported, never masked.
    let mut mid = IcebergParquetDestination::local(&wh)
        .unwrap()
        .with_fault_point(IcebergFaultPoint::AfterFirstTableHint);
    assert!(
        mid.publish(&DestinationPublishRequest::new("shop", &source))
            .is_err()
    );
    let statuses = verify_namespace_pointers(&ns).unwrap();
    let lagging: Vec<_> = statuses
        .iter()
        .filter(|t| !t.consistent)
        .map(|t| t.table.as_str())
        .collect();
    assert_eq!(lagging, ["orders"], "{statuses:?}");
    let err = verify_iceberg_table_parity(&source, &ns.join("orders")).unwrap_err();
    assert!(
        matches!(err, DestinationError::Parity(_)) && err.to_string().contains("partial"),
        "{err}"
    );
    assert_eq!(dest.recover_namespace("shop").unwrap(), ["orders"]);
    assert!(
        verify_namespace_pointers(&ns)
            .unwrap()
            .iter()
            .all(|t| t.consistent)
    );
    assert_eq!(
        verify_iceberg_table_parity(&source, &ns.join("orders"))
            .unwrap()
            .source_rows,
        5
    );
    verify_iceberg_table_parity(&source, &ns.join("line_items")).unwrap();

    // Crash after the namespace commit, before any hint: the next publish rolls forward.
    common::exec(
        &source,
        "INSERT INTO orders VALUES (6, 'synthetic-f', 2.00, NULL)",
    );
    let mut after = IcebergParquetDestination::local(&wh)
        .unwrap()
        .with_fault_point(IcebergFaultPoint::AfterNamespaceCommit);
    assert!(
        after
            .publish(&DestinationPublishRequest::new("shop", &source))
            .is_err()
    );
    assert_eq!(
        verify_namespace_pointers(&ns)
            .unwrap()
            .iter()
            .filter(|t| !t.consistent)
            .count(),
        2
    );
    let r = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"]))
        .unwrap();
    assert!(
        r.warnings.iter().any(|w| w.contains("rolled forward")),
        "{:?}",
        r.warnings
    );
    assert!(
        verify_namespace_pointers(&ns)
            .unwrap()
            .iter()
            .all(|t| t.consistent)
    );
    verify_iceberg_table_parity(&source, &ns.join("orders")).unwrap();
    verify_iceberg_table_parity(&source, &ns.join("line_items")).unwrap();
}

#[test]
fn ordinary_reads_follow_the_authoritative_namespace_commit_across_interrupted_publishes() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let wh = s.root.join("wh");
    let ns = wh.join("shop");
    let mut dest = IcebergParquetDestination::local(&wh).unwrap();
    dest.publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    let rows = |t: &str| read_iceberg_rows(&ns.join(t), None).unwrap().rows.len();
    let total = || rows("orders") + rows("line_items");
    let hint = |t: &str| fs::read_to_string(ns.join(t).join("metadata/version-hint.text")).unwrap();
    let assert_reads_match = |commit: &archway_data_destinations::IcebergNamespaceCommit| {
        for (t, entry) in &commit.tables {
            let snap = read_iceberg_snapshot_metadata(&ns.join(t)).unwrap();
            assert_eq!(
                (
                    snap.metadata_version,
                    &snap.metadata_sha256,
                    snap.snapshot_id
                ),
                (
                    entry.metadata_version,
                    &entry.metadata_sha256,
                    entry.snapshot_id
                ),
                "{t}"
            );
        }
    };
    assert_eq!(total(), 10);

    // Crash before the namespace commit: the new table files exist on disk, but reads keep
    // showing the prior commit for every table.
    common::exec(
        &source,
        "INSERT INTO orders VALUES (5, 'synthetic-e', 1.25, NULL)",
    );
    assert!(
        IcebergParquetDestination::local(&wh)
            .unwrap()
            .with_fault_point(IcebergFaultPoint::BeforeNamespaceCommit)
            .publish(&DestinationPublishRequest::new("shop", &source))
            .is_err()
    );
    let commit = read_namespace_commit(&ns).unwrap().unwrap();
    assert_eq!((commit.sequence, commit.rows_exported), (1, 10));
    assert!(ns.join("orders/metadata/v2.metadata.json").is_file());
    assert_eq!(total(), 10);
    assert_reads_match(&commit);

    // Crash after the first table hint: seq 2 (11 rows) is authoritative while orders' hint
    // still lags; reads serve seq 2 for every table and repair nothing.
    assert!(
        IcebergParquetDestination::local(&wh)
            .unwrap()
            .with_fault_point(IcebergFaultPoint::AfterFirstTableHint)
            .publish(&DestinationPublishRequest::new("shop", &source))
            .is_err()
    );
    let commit = read_namespace_commit(&ns).unwrap().unwrap();
    assert_eq!((commit.sequence, commit.rows_exported), (2, 11));
    assert_eq!(hint("orders"), "1");
    assert_eq!(
        hint("line_items"),
        commit.tables["line_items"].metadata_version.to_string()
    );
    let before = tree_bytes(&wh);
    assert_eq!(rows("orders"), 5);
    assert_eq!(
        total(),
        11,
        "never 10 rows once the 11-row commit is current"
    );
    assert_reads_match(&commit);
    assert_eq!(tree_bytes(&wh), before, "reads never write");
    let lagging: Vec<_> = verify_namespace_pointers(&ns)
        .unwrap()
        .into_iter()
        .filter(|t| !t.consistent)
        .map(|t| t.table)
        .collect();
    assert_eq!(lagging, ["orders"]);

    // Crash after the namespace commit, before any hint: every hint lags, reads still
    // serve the committed 12 rows; recovery then aligns the hints.
    common::exec(
        &source,
        "INSERT INTO orders VALUES (6, 'synthetic-f', 2.00, NULL)",
    );
    assert!(
        IcebergParquetDestination::local(&wh)
            .unwrap()
            .with_fault_point(IcebergFaultPoint::AfterNamespaceCommit)
            .publish(&DestinationPublishRequest::new("shop", &source))
            .is_err()
    );
    let commit = read_namespace_commit(&ns).unwrap().unwrap();
    assert_eq!((commit.sequence, commit.rows_exported), (3, 12));
    assert_eq!(total(), 12);
    assert_reads_match(&commit);
    assert_eq!(
        dest.recover_namespace("shop").unwrap(),
        ["line_items", "orders"]
    );
    assert_eq!(total(), 12);
    verify_iceberg_table_parity(&source, &ns.join("orders")).unwrap();
}

#[test]
fn tampered_committed_metadata_is_refused_by_reads_and_recovery_even_when_hints_match() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let wh = s.root.join("wh");
    let ns = wh.join("shop");
    let mut dest = IcebergParquetDestination::local(&wh).unwrap();
    let r = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    let sid: i64 = r.snapshot_id.parse().unwrap();
    let orders = ns.join("orders");
    let hint_path = orders.join("metadata/version-hint.text");
    let meta_path = orders.join("metadata/v1.metadata.json");
    let raw = fs::read(&meta_path).unwrap();

    // Valid JSON that differs from the committed digest; the hint still says v1.
    let mut meta: Value = serde_json::from_slice(&raw).unwrap();
    meta["properties"]["archway.source-table"] = Value::String("line_items".into());
    fs::write(&meta_path, serde_json::to_vec(&meta).unwrap()).unwrap();
    assert!(
        verify_namespace_pointers(&ns)
            .unwrap()
            .iter()
            .all(|t| t.consistent)
    );
    let parity = |e: DestinationError| {
        assert!(
            matches!(e, DestinationError::Parity(_)) && e.to_string().contains("checksum"),
            "{e}"
        );
    };
    parity(read_iceberg_snapshot_metadata(&orders).unwrap_err());
    parity(read_iceberg_snapshot_at(&orders, Some(sid)).unwrap_err());
    parity(read_iceberg_rows(&orders, None).unwrap_err());
    parity(dest.recover_namespace("shop").unwrap_err());
    parity(
        dest.publish(&DestinationPublishRequest::new("shop", &source).with_tables(["line_items"]))
            .unwrap_err(),
    );
    assert_eq!(read_namespace_commit(&ns).unwrap().unwrap().sequence, 1);
    fs::write(&meta_path, &raw).unwrap();
    assert!(dest.recover_namespace("shop").unwrap().is_empty());
    assert_eq!(read_iceberg_rows(&orders, None).unwrap().rows.len(), 4);

    // A hint ahead of the commit is an inconsistency, for reads and recovery alike.
    fs::write(&hint_path, "7").unwrap();
    for err in [
        read_iceberg_snapshot_metadata(&orders).unwrap_err(),
        dest.recover_namespace("shop").unwrap_err(),
    ] {
        assert!(
            matches!(err, DestinationError::Catalog(_)) && err.to_string().contains("ahead"),
            "{err}"
        );
    }
    fs::write(&hint_path, "1").unwrap();

    // A hinted table that no namespace commit lists is never served.
    fs::create_dir_all(ns.join("ghost/metadata")).unwrap();
    fs::write(ns.join("ghost/metadata/version-hint.text"), "1").unwrap();
    fs::copy(&meta_path, ns.join("ghost/metadata/v1.metadata.json")).unwrap();
    let err = read_iceberg_snapshot_metadata(&ns.join("ghost")).unwrap_err();
    assert!(
        matches!(err, DestinationError::Catalog(_))
            && err.to_string().contains("no namespace commit"),
        "{err}"
    );
    verify_iceberg_table_parity(&source, &orders).unwrap();
}

#[test]
fn damaged_chains_missing_fields_and_zero_row_tables() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    common::exec(
        &source,
        "CREATE TABLE empty_t (id INTEGER NOT NULL, note VARCHAR)",
    );
    let wh = s.root.join("wh");
    let mut dest = IcebergParquetDestination::local(&wh).unwrap();

    // Zero-row table: valid snapshot, Avro chain and two-way parity.
    let r = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["empty_t"]))
        .unwrap();
    assert_eq!(r.rows_exported, 0);
    let empty = wh.join("shop/empty_t");
    let p = verify_iceberg_table_parity(&source, &empty).unwrap();
    assert_eq!(
        (p.source_rows, p.parquet_rows, p.metadata_records),
        (0, 0, 0)
    );
    assert!(read_iceberg_rows(&empty, None).unwrap().rows.is_empty());

    dest.publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"]))
        .unwrap();
    let root = wh.join("shop/orders");
    let snap = read_iceberg_snapshot_metadata(&root).unwrap();

    // Truncated Avro manifest.
    let manifest = fs::read(&snap.manifest_path).unwrap();
    fs::write(&snap.manifest_path, &manifest[..manifest.len() - 20]).unwrap();
    assert!(read_iceberg_snapshot_metadata(&root).is_err());
    assert!(verify_iceberg_table_parity(&source, &root).is_err());
    fs::write(&snap.manifest_path, &manifest).unwrap();
    read_iceberg_snapshot_metadata(&root).unwrap();

    // Damaged Avro manifest list.
    let list = fs::read(&snap.manifest_list_path).unwrap();
    let mut bad = list.clone();
    bad[6] ^= 0xff;
    fs::write(&snap.manifest_list_path, &bad).unwrap();
    assert!(read_iceberg_snapshot_metadata(&root).is_err());
    fs::write(&snap.manifest_list_path, &list).unwrap();

    // Missing required metadata fields are refused, never defaulted, even behind a
    // consistent (re-signed) digest chain.
    let ns = wh.join("shop");
    let raw = fs::read(&snap.metadata_path).unwrap();
    for key in ["snapshots", "schemas", "metadata-log", "last-column-id"] {
        let mut meta: Value = serde_json::from_slice(&raw).unwrap();
        meta.as_object_mut().unwrap().remove(key);
        recommit_metadata(&ns, "orders", &serde_json::to_vec(&meta).unwrap());
        let err = read_iceberg_snapshot_metadata(&root).unwrap_err();
        assert!(
            matches!(err, DestinationError::Catalog(_)) && err.to_string().contains(key),
            "{key}: {err}"
        );
    }
    let mut meta: Value = serde_json::from_slice(&raw).unwrap();
    meta["snapshots"][0]["summary"]
        .as_object_mut()
        .unwrap()
        .remove("archway.manifest-list-sha256");
    recommit_metadata(&ns, "orders", &serde_json::to_vec(&meta).unwrap());
    assert!(read_iceberg_snapshot_metadata(&root).is_err());
    // A metadata file that parses but differs from the namespace commit's digest is refused
    // by ordinary reads and by parity.
    let mut meta: Value = serde_json::from_slice(&raw).unwrap();
    meta["properties"]["extra"] = Value::String("x".into());
    fs::write(&snap.metadata_path, serde_json::to_vec(&meta).unwrap()).unwrap();
    assert!(matches!(
        read_iceberg_snapshot_metadata(&root),
        Err(DestinationError::Parity(_))
    ));
    assert!(matches!(
        verify_iceberg_table_parity(&source, &root),
        Err(DestinationError::Parity(_))
    ));
    recommit_metadata(&ns, "orders", &raw);
    verify_iceberg_table_parity(&source, &root).unwrap();
}

#[test]
fn exports_one_pinned_snapshot_even_if_the_source_is_replaced_mid_publish() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let replacement = s.root.join("replacement.duckdb");
    common::exec(
        &replacement,
        "CREATE TABLE orders (order_id INTEGER, customer VARCHAR, amount DECIMAL(12,2), ordered_at TIMESTAMP); INSERT INTO orders VALUES (99, 'other', 1.00, NULL);",
    );
    let hook_replacement = replacement.clone();
    let req =
        DestinationPublishRequest::new("shop", &source).with_after_snapshot_hook(move |original| {
            fs::rename(&hook_replacement, original).unwrap();
        });
    let wh = s.root.join("wh");
    let r = IcebergParquetDestination::local(&wh)
        .unwrap()
        .publish(&req)
        .unwrap();
    assert!(
        !replacement.exists(),
        "the hook replaced the source mid-publish"
    );
    assert_eq!(
        r.tables_published,
        vec!["line_items", "orders"],
        "planned tables all come from the pinned snapshot"
    );
    assert_eq!(r.rows_exported, 10);
    let rows = read_iceberg_rows(&wh.join("shop/orders"), None).unwrap();
    assert_eq!(rows.rows.len(), 4);
    assert!(rows.rows.iter().all(|r| r[0].as_deref() != Some("99")));
}

#[test]
fn refuses_symlinks_unsafe_identifiers_and_unsupported_inputs() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);

    fs::create_dir(s.root.join("real_wh")).unwrap();
    symlink(s.root.join("real_wh"), s.root.join("wh_link")).unwrap();
    let mut via_link = IcebergParquetDestination::local(s.root.join("wh_link")).unwrap();
    assert!(matches!(
        via_link.publish(&DestinationPublishRequest::new("shop", &source)),
        Err(DestinationError::Symlink(_))
    ));
    assert!(
        files_under(&s.root.join("real_wh")).is_empty(),
        "nothing written through the symlink"
    );

    symlink(&source, s.root.join("source_link.duckdb")).unwrap();
    let mut dest = IcebergParquetDestination::local(s.root.join("wh")).unwrap();
    assert!(matches!(
        dest.publish(&DestinationPublishRequest::new(
            "shop",
            s.root.join("source_link.duckdb")
        )),
        Err(DestinationError::Symlink(_))
    ));

    fs::create_dir_all(s.root.join("wh/shop")).unwrap();
    fs::create_dir(s.root.join("elsewhere")).unwrap();
    symlink(s.root.join("elsewhere"), s.root.join("wh/shop/orders")).unwrap();
    assert!(matches!(
        dest.publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"])),
        Err(DestinationError::Symlink(_))
    ));
    assert!(files_under(&s.root.join("elsewhere")).is_empty());

    for bad in ["shop-1", "1shop", "shop.x", "../shop", ""] {
        let err = dest
            .publish(&DestinationPublishRequest::new(bad, &source))
            .unwrap_err();
        assert!(
            matches!(err, DestinationError::InvalidConfig(_)),
            "{bad}: {err}"
        );
    }
    let err = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_publish_id("bad id!"))
        .unwrap_err();
    assert!(matches!(err, DestinationError::InvalidConfig(_)));
    let err = dest
        .publish(
            &DestinationPublishRequest::new("shop", &source).with_tables(["orders; DROP TABLE x"]),
        )
        .unwrap_err();
    assert!(matches!(err, DestinationError::InvalidConfig(_)));
    let err = dest
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["missing_table"]))
        .unwrap_err();
    assert!(matches!(err, DestinationError::InvalidConfig(_)));
    let err = dest
        .publish(
            &DestinationPublishRequest::new("shop", &source).with_write_mode(WriteMode::Append),
        )
        .unwrap_err();
    assert!(matches!(err, DestinationError::Unsupported(_)));

    common::exec(&source, "CREATE TABLE nested (id INTEGER, tags VARCHAR[])");
    let fresh = s.root.join("wh_nested");
    let mut d2 = IcebergParquetDestination::local(&fresh).unwrap();
    let err = d2
        .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["nested"]))
        .unwrap_err();
    assert!(matches!(err, DestinationError::Unsupported(_)));
    assert!(!fresh.exists());

    assert!(
        IcebergParquetDestination::from_spec(&local_spec("relative/wh"), &BTreeMap::new()).is_err()
    );
    assert!(
        IcebergParquetDestination::from_spec(&local_spec("/tmp/../etc"), &BTreeMap::new()).is_err()
    );
    let mut router = DestinationRouter::new(BTreeMap::new());
    let mut s3 = router.route(&local_spec("s3://bucket/warehouse")).unwrap();
    assert_eq!(s3.capability(), DestinationCapability::PreflightOnly);
    assert!(matches!(
        s3.publish(&DestinationPublishRequest::new("shop", &source)),
        Err(DestinationError::TransportUnavailable(_))
    ));
}

#[test]
fn native_duckdb_destination_reports_resident_tables() {
    let s = scratch();
    let source = s.root.join("shop.duckdb");
    shop_db(&source);
    let mut router = DestinationRouter::new(BTreeMap::new());
    let mut dest = router.route(&DestinationSpec::default()).unwrap();
    assert_eq!(dest.capability(), DestinationCapability::ActiveLocal);
    let r = dest
        .publish(&DestinationPublishRequest::new("shop", &source))
        .unwrap();
    assert_eq!(r.destination_kind, "duckdb");
    assert_eq!(r.rows_exported, 10);
    assert_eq!(r.bytes_written, 0);
    assert_eq!(
        r.checksums["shop.duckdb"],
        archway_data_core::pyfmt::sha256_hex(&fs::read(&source).unwrap())
    );
}
