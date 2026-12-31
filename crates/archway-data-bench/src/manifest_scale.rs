//! Strict v2 parsing and backfill planning at the manifest's connector limit.
use crate::fixtures::{err, manifest_document, scratch};
use crate::stats::{Stats, ms_since};
use archway_data_ledger::plan_backfill_chunks;
use archway_data_manifest::parse_manifest_bytes;
use serde::Serialize;
use std::time::Instant;

#[derive(Debug, Serialize)]
pub struct ManifestScale {
    pub connectors: usize,
    pub planned_chunks: usize,
    pub p50_ms: f64,
    #[serde(flatten)]
    pub timing: Stats,
}

pub fn run(trials: usize) -> Result<ManifestScale, String> {
    let s = scratch()?;
    let names: Vec<_> = (0..64).map(|i| format!("shop_{i}")).collect();
    let refs: Vec<_> = names.iter().map(String::as_str).collect();
    let mut doc = manifest_document(&s.root, &refs, "bootstrap_sql")?;
    for connector in doc["connectors"].as_array_mut().ok_or("connectors")? {
        connector["backfill"] = serde_json::json!({
            "enabled":true, "start_date":"2026-01-01", "end_date":"2026-01-31", "chunk_days":7
        });
    }
    let bytes = serde_json::to_vec(&doc).map_err(err)?;
    let mut samples = Vec::with_capacity(trials);
    let mut planned_chunks = 0;
    for _ in 0..trials {
        let start = Instant::now();
        let manifest = parse_manifest_bytes(&bytes).map_err(err)?;
        planned_chunks = 0;
        for connector in &manifest.connectors {
            let bf = &connector.backfill;
            let chunks = plan_backfill_chunks(
                bf.start_date.ok_or("missing backfill start")?,
                bf.end_date.ok_or("missing backfill end")?,
                i64::from(bf.chunk_days),
                bf.order,
            )
            .map_err(err)?;
            planned_chunks += chunks.len();
        }
        samples.push(ms_since(start));
        if manifest.connectors.len() != names.len() || planned_chunks != 5 * names.len() {
            return Err("incomplete manifest plan".into());
        }
    }
    let timing = Stats::from_samples(samples);
    Ok(ManifestScale {
        connectors: names.len(),
        planned_chunks,
        p50_ms: timing.median_ms,
        timing,
    })
}
