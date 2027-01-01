mod common;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use archway_data_destinations::{
    DUCKLAKE_CATALOG_FILENAME, DestinationBackend, DestinationCapability, DestinationError,
    DestinationPublishRequest, DestinationRouter, DuckLakeCatalog, DuckLakeDestination,
    InMemoryDuckLakeCatalogTransport, WriteMode,
};
use archway_data_manifest::DestinationSpec;
use common::{files_under, mode, scratch};

const ENV: &str = "DUCKLAKE_CATALOG_DSN";

fn spec(data_path: &Path) -> DestinationSpec {
    DestinationSpec::DuckLake {
        catalog_dsn_env: ENV.into(),
        data_path: data_path.to_string_lossy().into_owned(),
    }
}

fn env(value: &str) -> BTreeMap<String, String> {
    BTreeMap::from([(ENV.to_string(), value.to_string())])
}

fn events_db(path: &Path) {
    common::exec(
        path,
        "CREATE TABLE events (event_id INTEGER NOT NULL, kind VARCHAR, value DECIMAL(10,2));
         INSERT INTO events VALUES (1, 'view', 1.00), (2, 'cart', 2.50), (3, 'view', 0.75), (4, 'buy', 19.99);",
    );
}

/// (relative path, size, mtime, sha256) of every file: proves byte-level non-mutation.
fn fingerprint(root: &Path) -> Vec<(String, u64, std::time::SystemTime, String)> {
    files_under(root)
        .into_iter()
        .map(|p| {
            let meta = fs::metadata(&p).unwrap();
            (
                p.strip_prefix(root).unwrap().to_string_lossy().into_owned(),
                meta.len(),
                meta.modified().unwrap(),
                archway_data_core::pyfmt::sha256_hex(&fs::read(&p).unwrap()),
            )
        })
        .collect()
}

#[test]
fn publish_identifies_the_archway_catalog_on_both_backends() {
    let s = scratch();
    let source = s.root.join("events.duckdb");
    events_db(&source);
    let request = DestinationPublishRequest::new("events_conn", &source);
    let local = spec(&s.root.join("local"));
    let mut sqlite = DuckLakeDestination::from_spec(&local, &env("sqlite:")).unwrap();
    let mut postgres = DuckLakeDestination::from_spec(
        &spec(&s.root.join("remote")),
        &env("postgresql://localhost/catalog"),
    )
    .unwrap()
    .with_catalog_transport(Box::new(InMemoryDuckLakeCatalogTransport::new()));

    let first = sqlite.publish(&request).unwrap();
    let remote = postgres.publish(&request).unwrap();
    let replay = postgres.publish(&request).unwrap();
    assert!(replay.replayed);
    for receipt in [&first, &remote, &replay] {
        assert_eq!(receipt.destination_kind, "ducklake");
        assert_eq!(receipt.snapshot_id, "1");
        assert!(
            receipt
                .warnings
                .iter()
                .any(|note| note.contains("catalog_format: archway-parquet-snapshot/1"))
        );
    }

    let db = rusqlite::Connection::open_with_flags(
        first.manifest_path.unwrap(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut stmt = db.prepare(
        "SELECT name FROM sqlite_schema WHERE type = 'table' AND name GLOB 'ducklake_*' ORDER BY name",
    ).unwrap();
    let tables = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        tables,
        [
            "ducklake_data_files",
            "ducklake_schema_columns",
            "ducklake_snapshots",
            "ducklake_tables",
        ]
    );
}

#[test]
fn commits_snapshots_and_time_travels() {
    let s = scratch();
    let source = s.root.join("events.duckdb");
    events_db(&source);
    let lake = s.root.join("lake");
    let mut router = DestinationRouter::new(env("sqlite:"));
    let mut dest = router.route(&spec(&lake)).unwrap();
    assert_eq!(dest.kind(), "ducklake");
    assert_eq!(dest.capability(), DestinationCapability::ActiveLocal);

    let r1 = dest
        .publish(&DestinationPublishRequest::new("events_conn", &source))
        .unwrap();
    assert_eq!(r1.snapshot_id, "1");
    assert_eq!(r1.rows_exported, 4);
    assert_eq!(r1.tables_published, vec!["events"]);
    let catalog = lake.join(DUCKLAKE_CATALOG_FILENAME);
    assert_eq!(r1.manifest_path.as_deref(), Some(catalog.to_str().unwrap()));

    common::exec(&source, "INSERT INTO events VALUES (5, 'buy', 5.00)");
    let r2 = dest
        .publish(&DestinationPublishRequest::new("events_conn", &source))
        .unwrap();
    assert_eq!(r2.snapshot_id, "2");
    assert_eq!(r2.rows_exported, 5);

    let header = fs::read(&catalog).unwrap();
    assert_eq!(
        (header[18], header[19]),
        (2, 2),
        "catalog must be in WAL mode"
    );
    for f in files_under(&lake) {
        assert_eq!(mode(&f), 0o600, "{} must be 0600", f.display());
    }

    let d = DuckLakeDestination::from_spec(&spec(&lake), &env("sqlite:")).unwrap();
    let before = fingerprint(&lake);
    let reader = d.reader().unwrap();
    let snaps = reader.list_snapshots().unwrap();
    assert_eq!(
        snaps.iter().map(|s| s.snapshot_id).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!((snaps[0].rows_exported, snaps[1].rows_exported), (4, 5));
    assert_eq!(snaps[0].publish_id, r1.publish_id);
    let v1 = reader.snapshot_files(1, "events_conn", "events").unwrap();
    let v2 = reader.snapshot_files(2, "events_conn", "events").unwrap();
    assert_eq!((v1.len(), v2.len()), (1, 1));
    assert_eq!(v1[0].end_snapshot, Some(2), "v1 file retired by snapshot 2");
    assert_eq!(v2[0].end_snapshot, None);
    for f in v1.iter().chain(&v2) {
        assert_eq!(
            f.relative_path,
            format!("data/events_conn/events/{}.parquet", f.sha256)
        );
        assert_eq!(
            archway_data_core::pyfmt::sha256_hex(&fs::read(&f.path).unwrap()),
            f.sha256
        );
    }
    assert_eq!(
        reader
            .snapshot_row_count(1, "events_conn", "events")
            .unwrap(),
        4
    );
    assert_eq!(
        reader
            .snapshot_row_count(2, "events_conn", "events")
            .unwrap(),
        5
    );
    assert_eq!(d.snapshot_files(1, "events_conn", "events").unwrap(), v1);
    assert!(matches!(
        reader.snapshot_files(99, "events_conn", "events"),
        Err(DestinationError::Catalog(_))
    ));
    assert!(
        reader
            .snapshot_files(1, "events_conn", "nope")
            .unwrap()
            .is_empty()
    );
    assert!(
        reader
            .snapshot_files(1, "other_conn", "events")
            .unwrap()
            .is_empty()
    );
    drop(reader);
    assert_eq!(
        fingerprint(&lake),
        before,
        "read-only inspection mutated nothing"
    );
    assert!(
        !lake
            .join(format!("{DUCKLAKE_CATALOG_FILENAME}-shm"))
            .exists()
    );

    let r3 = dest
        .publish(
            &DestinationPublishRequest::new("events_conn", &source)
                .with_write_mode(WriteMode::Append),
        )
        .unwrap();
    assert_eq!(r3.snapshot_id, "3");
    assert_eq!(
        r3.bytes_written, 0,
        "content-addressed file reused: no new bytes"
    );
    let reader = DuckLakeCatalog::open_read_only(&catalog, &lake).unwrap();
    assert_eq!(
        reader
            .snapshot_files(3, "events_conn", "events")
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        reader
            .snapshot_row_count(3, "events_conn", "events")
            .unwrap(),
        10
    );
    assert_eq!(
        reader
            .snapshot_row_count(1, "events_conn", "events")
            .unwrap(),
        4
    );
    assert!(
        files_under(&lake)
            .iter()
            .all(|f| !f.to_string_lossy().contains(".archway-staging-"))
    );
}

#[test]
fn connectors_sharing_a_table_name_are_fully_isolated() {
    let s = scratch();
    let us = s.root.join("us.duckdb");
    let eu = s.root.join("eu.duckdb");
    common::exec(
        &us,
        "CREATE TABLE orders (id INTEGER, region VARCHAR); INSERT INTO orders VALUES (1, 'us'), (2, 'us');",
    );
    common::exec(
        &eu,
        "CREATE TABLE orders (id INTEGER, region VARCHAR, extra VARCHAR); INSERT INTO orders VALUES (1, 'eu', 'x'), (2, 'eu', 'y'), (3, 'eu', 'z');",
    );
    let lake = s.root.join("lake");
    let mut dest = DuckLakeDestination::from_spec(&spec(&lake), &env("sqlite:")).unwrap();

    let a = dest
        .publish(&DestinationPublishRequest::new("shopify_us", &us))
        .unwrap();
    let b = dest
        .publish(&DestinationPublishRequest::new("shopify_eu", &eu))
        .unwrap();
    let (sa, sb): (i64, i64) = (
        a.snapshot_id.parse().unwrap(),
        b.snapshot_id.parse().unwrap(),
    );
    let r = dest.reader().unwrap();
    // EU replace did not retire US files.
    assert_eq!(r.snapshot_row_count(sb, "shopify_us", "orders").unwrap(), 2);
    assert_eq!(r.snapshot_row_count(sb, "shopify_eu", "orders").unwrap(), 3);
    let us_files = r.snapshot_files(sb, "shopify_us", "orders").unwrap();
    assert!(us_files.iter().all(
        |f| f.relative_path.starts_with("data/shopify_us/orders/") && f.end_snapshot.is_none()
    ));
    assert!(
        r.snapshot_files(sb, "shopify_eu", "orders")
            .unwrap()
            .iter()
            .all(|f| f.relative_path.starts_with("data/shopify_eu/orders/"))
    );
    assert_eq!(r.snapshot_row_count(sa, "shopify_eu", "orders").unwrap(), 0);

    // Append to US: EU unchanged.
    let c = dest
        .publish(
            &DestinationPublishRequest::new("shopify_us", &us).with_write_mode(WriteMode::Append),
        )
        .unwrap();
    let sc: i64 = c.snapshot_id.parse().unwrap();
    assert_eq!(r.snapshot_row_count(sc, "shopify_us", "orders").unwrap(), 4);
    assert_eq!(r.snapshot_row_count(sc, "shopify_eu", "orders").unwrap(), 3);
    // Replace EU: US keeps both appended files.
    common::exec(&eu, "DELETE FROM orders WHERE id = 3");
    let d = dest
        .publish(&DestinationPublishRequest::new("shopify_eu", &eu))
        .unwrap();
    let sd: i64 = d.snapshot_id.parse().unwrap();
    assert_eq!(r.snapshot_row_count(sd, "shopify_us", "orders").unwrap(), 4);
    assert_eq!(r.snapshot_row_count(sd, "shopify_eu", "orders").unwrap(), 2);
    assert_eq!(
        r.snapshot_row_count(sb, "shopify_eu", "orders").unwrap(),
        3,
        "time travel per connector"
    );
}

#[test]
fn reused_content_addressed_file_has_its_mode_restored() {
    let s = scratch();
    let source = s.root.join("events.duckdb");
    events_db(&source);
    let lake = s.root.join("lake");
    let mut dest = DuckLakeDestination::from_spec(&spec(&lake), &env("sqlite:")).unwrap();
    dest.publish(&DestinationPublishRequest::new("c", &source))
        .unwrap();
    let file = dest
        .snapshot_files(1, "c", "events")
        .unwrap()
        .remove(0)
        .path;
    fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(mode(&file), 0o644);
    let r = dest
        .publish(&DestinationPublishRequest::new("c", &source).with_write_mode(WriteMode::Append))
        .unwrap();
    assert!(r.table_outcomes["events"].contains("reused"));
    assert_eq!(
        mode(&file),
        0o600,
        "reused file re-sealed through its descriptor"
    );

    // A corrupted reused file is refused.
    let mut bytes = fs::read(&file).unwrap();
    bytes[10] ^= 0xff;
    fs::write(&file, bytes).unwrap();
    let err = dest
        .publish(&DestinationPublishRequest::new("c", &source))
        .unwrap_err();
    assert!(matches!(err, DestinationError::Parity(_)), "{err}");
}

#[test]
fn readers_coordinate_with_concurrent_writers_and_never_write() {
    let s = scratch();
    let source = s.root.join("events.duckdb");
    events_db(&source);
    let lake = s.root.join("lake");
    let catalog = lake.join(DUCKLAKE_CATALOG_FILENAME);
    let mut dest = DuckLakeDestination::from_spec(&spec(&lake), &env("sqlite:")).unwrap();
    dest.publish(&DestinationPublishRequest::new("c", &source))
        .unwrap();

    let done = Arc::new(AtomicBool::new(false));
    let writer = {
        let (lake, source, done) = (lake.clone(), source.clone(), Arc::clone(&done));
        std::thread::spawn(move || {
            let mut w = DuckLakeDestination::from_spec(&spec(&lake), &env("sqlite:")).unwrap();
            for i in 0..6 {
                let mode = if i % 2 == 0 {
                    WriteMode::Append
                } else {
                    WriteMode::Replace
                };
                w.publish(&DestinationPublishRequest::new("c", &source).with_write_mode(mode))
                    .unwrap();
            }
            done.store(true, Ordering::SeqCst);
        })
    };
    let reader = DuckLakeCatalog::open_read_only(&catalog, &lake).unwrap();
    let mut checks = 0;
    while !(writer.is_finished() && checks >= 3) {
        // Readers are periodic; leave the writer's 25ms lock poll a window.
        std::thread::sleep(std::time::Duration::from_millis(30));
        // Every observed snapshot is complete: its recorded rows match the live files.
        let snaps = reader.list_snapshots().unwrap();
        let last = snaps.last().unwrap();
        let files = reader
            .snapshot_files(last.snapshot_id, "c", "events")
            .unwrap();
        assert!(!files.is_empty());
        let rows = reader
            .snapshot_row_count(last.snapshot_id, "c", "events")
            .unwrap();
        assert_eq!(
            rows as i64,
            files.iter().map(|f| f.record_count).sum::<i64>()
        );
        checks += 1;
    }
    writer.join().unwrap();
    assert!(done.load(Ordering::SeqCst));
    assert_eq!(reader.list_snapshots().unwrap().len(), 7);

    // Quiescent: reads leave every byte, mtime and file set untouched (no -wal / -shm).
    let before = fingerprint(&lake);
    for _ in 0..3 {
        reader.list_snapshots().unwrap();
        reader.snapshot_row_count(7, "c", "events").unwrap();
    }
    assert_eq!(fingerprint(&lake), before);
    assert!(
        !lake
            .join(format!("{DUCKLAKE_CATALOG_FILENAME}-wal"))
            .exists()
    );
    assert!(
        !lake
            .join(format!("{DUCKLAKE_CATALOG_FILENAME}-shm"))
            .exists()
    );
}

#[test]
fn explicit_sqlite_catalog_path_and_fail_closed_dsns() {
    let s = scratch();
    let source = s.root.join("events.duckdb");
    events_db(&source);
    let lake = s.root.join("lake");
    let catalog = s.root.join("catalogs").join("lake.sqlite3");
    let mut router = DestinationRouter::new(env(&format!("sqlite:{}", catalog.display())));
    let mut dest = router.route(&spec(&lake)).unwrap();
    dest.publish(&DestinationPublishRequest::new("events_conn", &source))
        .unwrap();
    assert!(catalog.is_file());
    assert_eq!(mode(&catalog), 0o600);

    let mut router = DestinationRouter::new(BTreeMap::new());
    let mut missing = router.route(&spec(&lake)).unwrap();
    assert_eq!(missing.capability(), DestinationCapability::PreflightOnly);
    assert_eq!(
        missing.preflight().unwrap_err(),
        DestinationError::MissingEnv(ENV.into())
    );
    assert!(matches!(
        missing.publish(&DestinationPublishRequest::new("events_conn", &source)),
        Err(DestinationError::MissingEnv(_))
    ));

    let dsn = "postgresql://lake_user:Sup3rS3cretPw@catalog.example.invalid:5432/lake";
    let mut router = DestinationRouter::new(env(dsn));
    let mut remote = router.route(&spec(&lake)).unwrap();
    assert_eq!(remote.capability(), DestinationCapability::PreflightOnly);
    let err = remote
        .publish(&DestinationPublishRequest::new("events_conn", &source))
        .unwrap_err();
    assert!(
        matches!(err, DestinationError::TransportUnavailable(_)),
        "{err}"
    );
    let text = err.to_string();
    assert!(text.contains("remote Postgres catalog"));
    assert!(
        !text.contains("Sup3rS3cretPw") && !text.contains("lake_user"),
        "{text}"
    );

    for bad in [
        "mysql://x",
        "sqlite:relative/cat.sqlite3",
        "sqlite:/a/../b.sqlite3",
    ] {
        let mut router = DestinationRouter::new(env(bad));
        let err = router.route(&spec(&lake)).unwrap().preflight().unwrap_err();
        assert!(
            matches!(err, DestinationError::InvalidConfig(_)),
            "{bad}: {err}"
        );
        assert!(
            !err.to_string().contains(bad),
            "DSN value must not be echoed: {err}"
        );
    }

    let s3 = DestinationSpec::DuckLake {
        catalog_dsn_env: ENV.into(),
        data_path: "s3://bucket/lake".into(),
    };
    let mut router = DestinationRouter::new(env("sqlite:/tmp/x.sqlite3"));
    let mut d = router.route(&s3).unwrap();
    assert!(matches!(
        d.publish(&DestinationPublishRequest::new("events_conn", &source)),
        Err(DestinationError::TransportUnavailable(_))
    ));
}

#[test]
fn refuses_symlinked_data_roots_catalogs_and_sources() {
    let s = scratch();
    let source = s.root.join("events.duckdb");
    events_db(&source);

    fs::create_dir(s.root.join("real_lake")).unwrap();
    symlink(s.root.join("real_lake"), s.root.join("lake_link")).unwrap();
    let mut router = DestinationRouter::new(env("sqlite:"));
    let mut d = router.route(&spec(&s.root.join("lake_link"))).unwrap();
    assert!(matches!(
        d.publish(&DestinationPublishRequest::new("c", &source)),
        Err(DestinationError::Symlink(_))
    ));
    assert!(files_under(&s.root.join("real_lake")).is_empty());

    let lake = s.root.join("lake");
    fs::create_dir(&lake).unwrap();
    fs::write(s.root.join("target.sqlite3"), b"").unwrap();
    symlink(
        s.root.join("target.sqlite3"),
        s.root.join("cat_link.sqlite3"),
    )
    .unwrap();
    let mut router = DestinationRouter::new(env(&format!(
        "sqlite:{}",
        s.root.join("cat_link.sqlite3").display()
    )));
    let mut d = router.route(&spec(&lake)).unwrap();
    assert!(matches!(
        d.publish(&DestinationPublishRequest::new("c", &source)),
        Err(DestinationError::Symlink(_))
    ));
    assert_eq!(fs::read(s.root.join("target.sqlite3")).unwrap(), b"");

    symlink(&source, s.root.join("src_link.duckdb")).unwrap();
    let mut router = DestinationRouter::new(env("sqlite:"));
    let mut d = router.route(&spec(&lake)).unwrap();
    assert!(matches!(
        d.publish(&DestinationPublishRequest::new(
            "c",
            s.root.join("src_link.duckdb")
        )),
        Err(DestinationError::Symlink(_))
    ));
    assert!(DuckLakeCatalog::open_read_only(&s.root.join("cat_link.sqlite3"), &lake).is_err());
    assert!(
        matches!(
            DuckLakeCatalog::open_read_only(&lake.join(DUCKLAKE_CATALOG_FILENAME), &lake),
            Err(DestinationError::Catalog(_))
        ),
        "reader never creates a catalog"
    );
    assert!(!lake.join(DUCKLAKE_CATALOG_FILENAME).exists());
}
