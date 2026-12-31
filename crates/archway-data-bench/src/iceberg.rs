//! Local Iceberg v2 (Avro manifests, ZSTD Parquet) export throughput and parity time.
use crate::Config;
use crate::fixtures::{err, scratch};
use crate::stats::{Stats, ms_since, round3};
use archway_data_destinations::{
    DestinationBackend, DestinationError, DestinationPublishRequest, IcebergParquetDestination,
    verify_iceberg_table_parity,
};
use duckdb::Connection;
use serde::Serialize;
use std::{path::Path, time::Instant};

#[derive(Debug, Serialize)]
pub struct IcebergBench {
    pub rows: u64,
    pub publish: Stats,
    pub parity_verification: Stats,
    pub bytes_written: u64,
    /// `rows / median publish seconds`.
    pub rows_per_sec: f64,
    /// `bytes_written / median publish seconds`, in MB (10^6 bytes).
    pub mb_per_sec: f64,
    /// Every trial's parity check passed (rows, schema, chain, both EXCEPT ALL directions).
    pub parity_ok: bool,
    /// Every failed check (`trial N: what`), including a verifier parity error. Empty
    /// exactly when `parity_ok`.
    pub parity_failures: Vec<String>,
}

pub fn run(config: &Config) -> Result<Vec<IcebergBench>, String> {
    run_with(config, &|_, _| Ok(()))
}

/// [`run`] with `after_publish(trial, source_db)` called after each trial's publish and
/// before its parity verification (trial 0 is the warm-up). Used to inject faults.
pub fn run_with(
    config: &Config,
    after_publish: &dyn Fn(usize, &Path) -> Result<(), String>,
) -> Result<Vec<IcebergBench>, String> {
    config
        .iceberg_rows
        .iter()
        .map(|&rows| bench(config, rows, after_publish))
        .collect()
}

fn bench(
    config: &Config,
    rows: usize,
    after_publish: &dyn Fn(usize, &Path) -> Result<(), String>,
) -> Result<IcebergBench, String> {
    let s = scratch()?;
    let source = s.root.join("shop.duckdb");
    Connection::open(&source)
        .map_err(err)?
        .execute_batch(&format!(
            "CREATE TABLE orders AS SELECT
                i::BIGINT AS order_id,
                'synthetic-' || (i % 997) AS customer,
                (((i * 104729) % 50000) / 100.0)::DECIMAL(12,2) AS amount,
                TIMESTAMP '2026-01-01' + to_seconds(((i * 6151) % 31536000)::BIGINT) AS ordered_at
             FROM range({rows}) t(i);
             CHECKPOINT;"
        ))
        .map_err(err)?;
    let (mut publish, mut parity) = (Vec::new(), Vec::new());
    let (mut bytes, mut exported) = (0, 0);
    let mut parity_failures = Vec::new();
    // Trial 0 is an untimed warm-up.
    for trial in 0..=config.trials {
        let warehouse = s.root.join(format!("wh-{trial}"));
        let mut dest = IcebergParquetDestination::local(&warehouse).map_err(err)?;
        let t0 = Instant::now();
        let receipt = dest
            .publish(&DestinationPublishRequest::new("shop", &source).with_tables(["orders"]))
            .map_err(err)?;
        let publish_ms = ms_since(t0);
        after_publish(trial, &source)?;
        let t0 = Instant::now();
        let verified = verify_iceberg_table_parity(&source, &warehouse.join("shop/orders"));
        let parity_ms = ms_since(t0);
        match verified {
            Ok(report) => {
                if !(report.source_rows == rows as u64
                    && report.parquet_rows == rows as u64
                    && report.metadata_records == rows as u64
                    && report.schema_verified
                    && report.source_minus_exported == 0
                    && report.exported_minus_source == 0)
                {
                    parity_failures.push(format!(
                        "trial {trial}: source {} rows, metadata {}, parquet {}, schema verified {}, {} missing, {} unexpected (expected {rows})",
                        report.source_rows,
                        report.metadata_records,
                        report.parquet_rows,
                        report.schema_verified,
                        report.source_minus_exported,
                        report.exported_minus_source
                    ));
                }
            }
            // A value-level mismatch is a benchmark result, not a crash: record it and
            // keep building the report (the CLI prints it, then exits 3).
            Err(e @ DestinationError::Parity(_)) => {
                parity_failures.push(format!("trial {trial}: {e}"));
            }
            Err(e) => return Err(err(e)),
        }
        if trial > 0 {
            publish.push(publish_ms);
            parity.push(parity_ms);
        }
        bytes = receipt.bytes_written;
        exported = receipt.rows_exported;
    }
    if exported != rows as u64 {
        parity_failures.push(format!(
            "last trial exported {exported} rows, expected {rows}"
        ));
    }
    let publish = Stats::from_samples(publish);
    let seconds = publish.median_ms / 1000.0;
    Ok(IcebergBench {
        rows: rows as u64,
        rows_per_sec: round3(rows as f64 / seconds),
        mb_per_sec: round3(bytes as f64 / 1e6 / seconds),
        publish,
        parity_verification: Stats::from_samples(parity),
        bytes_written: bytes,
        parity_ok: parity_failures.is_empty(),
        parity_failures,
    })
}
