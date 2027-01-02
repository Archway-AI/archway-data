//! Fixture writer for `examples/iceberg_external_verify/verify_iceberg.py`.
//!
//! `source <path> <generation>` writes one synthetic source DuckDB generation with the
//! same DuckDB library the `archway-data` binary links. The verifier publishes it with the
//! real binary.
//!
//! `interrupt <warehouse> <namespace> <source>` runs the local Iceberg publisher and
//! stops it at the injected `BeforeNamespaceCommit` fault: the data, manifest, manifest
//! list and `v<N>.metadata.json` files are durable, but neither `current.json` nor
//! `version-hint.text` moves. This is the on-disk state of a publish killed right before
//! its commit point.
//!
//! All rows are synthetic.

use std::path::Path;
use std::process::ExitCode;

use archway_data_destinations::{
    DestinationBackend, DestinationError, DestinationPublishRequest, IcebergFaultPoint,
    IcebergParquetDestination,
};

const GENERATIONS: [&str; 4] = [
    // Generation 1: three orders, total 60.75.
    "CREATE TABLE orders (order_id BIGINT NOT NULL, customer VARCHAR, quantity INTEGER,
        total_price DECIMAL(12,2), created_at TIMESTAMP, is_test BOOLEAN);
     INSERT INTO orders VALUES
        (1001, 'synthetic-a', 1, 10.50, TIMESTAMP '2026-01-01 09:00:00', false),
        (1002, 'synthetic-b', 2, 20.25, TIMESTAMP '2026-01-01 10:30:00', false),
        (1003, 'synthetic-c', 3, 30.00, TIMESTAMP '2026-01-02 08:15:00', true);",
    // Generation 2: a replacement with five orders (1002 updated), total 155.00.
    "CREATE TABLE orders (order_id BIGINT NOT NULL, customer VARCHAR, quantity INTEGER,
        total_price DECIMAL(12,2), created_at TIMESTAMP, is_test BOOLEAN);
     INSERT INTO orders VALUES
        (1001, 'synthetic-a', 1, 10.50, TIMESTAMP '2026-01-01 09:00:00', false),
        (1002, 'synthetic-b', 4, 40.50, TIMESTAMP '2026-01-01 10:30:00', false),
        (1003, 'synthetic-c', 3, 30.00, TIMESTAMP '2026-01-02 08:15:00', true),
        (1004, 'synthetic-d', 2, 24.00, TIMESTAMP '2026-01-03 12:00:00', false),
        (1005, 'synthetic-e', 5, 50.00, TIMESTAMP '2026-01-04 18:45:00', false);",
    // Generation 3: the same five orders plus a new nullable column.
    "CREATE TABLE orders (order_id BIGINT NOT NULL, customer VARCHAR, quantity INTEGER,
        total_price DECIMAL(12,2), created_at TIMESTAMP, is_test BOOLEAN, channel_tag VARCHAR);
     INSERT INTO orders VALUES
        (1001, 'synthetic-a', 1, 10.50, TIMESTAMP '2026-01-01 09:00:00', false, 'web'),
        (1002, 'synthetic-b', 4, 40.50, TIMESTAMP '2026-01-01 10:30:00', false, 'pos'),
        (1003, 'synthetic-c', 3, 30.00, TIMESTAMP '2026-01-02 08:15:00', true, NULL),
        (1004, 'synthetic-d', 2, 24.00, TIMESTAMP '2026-01-03 12:00:00', false, 'web'),
        (1005, 'synthetic-e', 5, 50.00, TIMESTAMP '2026-01-04 18:45:00', false, NULL);",
    // Generation 4 (interrupted): seven orders, total 999.99. It must never be read.
    "CREATE TABLE orders (order_id BIGINT NOT NULL, customer VARCHAR, quantity INTEGER,
        total_price DECIMAL(12,2), created_at TIMESTAMP, is_test BOOLEAN, channel_tag VARCHAR);
     INSERT INTO orders VALUES
        (1001, 'synthetic-a', 1, 100.00, TIMESTAMP '2026-01-01 09:00:00', false, 'web'),
        (1002, 'synthetic-b', 1, 100.00, TIMESTAMP '2026-01-01 10:30:00', false, 'web'),
        (1003, 'synthetic-c', 1, 100.00, TIMESTAMP '2026-01-02 08:15:00', false, 'web'),
        (1004, 'synthetic-d', 1, 100.00, TIMESTAMP '2026-01-03 12:00:00', false, 'web'),
        (1005, 'synthetic-e', 1, 100.00, TIMESTAMP '2026-01-04 18:45:00', false, 'web'),
        (1006, 'synthetic-f', 1, 200.00, TIMESTAMP '2026-01-05 09:00:00', false, 'web'),
        (1007, 'synthetic-g', 1, 299.99, TIMESTAMP '2026-01-05 10:00:00', false, 'web');",
];

fn write_source(path: &Path, generation: usize) -> Result<(), String> {
    let sql = generation
        .checked_sub(1)
        .and_then(|i| GENERATIONS.get(i))
        .ok_or_else(|| format!("generation must be 1..={}", GENERATIONS.len()))?;
    if path.exists() {
        return Err(format!("{} already exists", path.display()));
    }
    let conn = duckdb::Connection::open(path).map_err(|_| "cannot create source".to_string())?;
    conn.execute_batch(sql)
        .map_err(|_| "cannot write source rows".to_string())?;
    conn.execute_batch("CHECKPOINT")
        .map_err(|_| "cannot checkpoint source".to_string())
}

fn interrupt(warehouse: &Path, namespace: &str, source: &Path) -> Result<(), String> {
    let mut destination = IcebergParquetDestination::local(warehouse)
        .map_err(|e| e.to_string())?
        .with_fault_point(IcebergFaultPoint::BeforeNamespaceCommit);
    let request = DestinationPublishRequest::new(namespace, source)
        .with_publish_id("external-verify-interrupted");
    match destination.publish(&request) {
        Err(DestinationError::Io(message)) if message.contains("BeforeNamespaceCommit") => {
            let verification = destination
                .post_publish_verification()
                .ok_or("the publisher reported no verification")?;
            println!(
                "{}",
                serde_json::to_string(&verification).map_err(|e| e.to_string())?
            );
            Ok(())
        }
        Err(other) => Err(format!("unexpected failure: {other}")),
        Ok(_) => Err("the publish committed instead of stopping at the fault".into()),
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["source", path, generation] => generation
            .parse()
            .map_err(|_| "generation must be a number".to_string())
            .and_then(|g| write_source(Path::new(path), g)),
        ["interrupt", warehouse, namespace, source] => {
            interrupt(Path::new(warehouse), namespace, Path::new(source))
        }
        _ => Err(
            "usage: iceberg_external_fixture source <path> <generation> | interrupt <warehouse> <namespace> <source>"
                .into(),
        ),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("iceberg_external_fixture: {message}");
            ExitCode::FAILURE
        }
    }
}
