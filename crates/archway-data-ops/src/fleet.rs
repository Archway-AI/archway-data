//! Offline fleet health using the same tenant checks as `/healthz`.

use std::{collections::HashSet, time::Duration};

use archway_data_ledger::SyncLedger;
use archway_data_manifest::StoreManifest;
use chrono::Utc;
use serde::Serialize;

use crate::{HealthOptions, OpsError, healthcheck_manifest};

/// One tenant or shard manifest, identified by its validated merchant ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TenantHealthSummary {
    pub merchant_id: String,
    /// The status returned by this manifest's health check.
    pub status: String,
    /// Includes disabled connectors, as does the per-connector metrics exposition.
    pub total_connectors: usize,
    /// Sum of the latest known row counts. Absent when the ledger could not be read.
    pub total_rows: Option<u128>,
}

/// A summary of the supplied tenant manifests, in input order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FleetHealthReport {
    pub total_tenants: usize,
    pub healthy_tenants: usize,
    pub unhealthy_tenants: usize,
    pub total_connectors: usize,
    /// Sum across tenants with available telemetry. See each tenant for coverage.
    pub total_rows: u128,
    pub per_tenant: Vec<TenantHealthSummary>,
}

/// Read each tenant's ledger offline. A failed tenant still contributes its connector count.
/// Reject repeated merchant IDs so each tenant contributes once.
pub fn aggregate_fleet_health(
    manifests: &[StoreManifest],
    opts: &HealthOptions,
) -> Result<FleetHealthReport, OpsError> {
    let mut merchant_ids = HashSet::new();
    for manifest in manifests {
        if !merchant_ids.insert(&manifest.merchant_id) {
            return Err(OpsError::InvalidArgument(format!(
                "duplicate merchant_id in fleet: {}",
                manifest.merchant_id
            )));
        }
    }
    let options = HealthOptions {
        now: Some(opts.now.unwrap_or_else(Utc::now)),
        ..opts.clone()
    };
    let mut fleet = FleetHealthReport {
        total_tenants: manifests.len(),
        healthy_tenants: 0,
        unhealthy_tenants: 0,
        total_connectors: 0,
        total_rows: 0,
        per_tenant: Vec::with_capacity(manifests.len()),
    };
    for manifest in manifests {
        let (_, health) = healthcheck_manifest(manifest, &options);
        let total_rows = health.connectors.as_ref().and_then(|_| {
            let metrics = SyncLedger::open_with(&manifest.state_root, Duration::ZERO, true)
                .and_then(|ledger| ledger.telemetry_metrics())
                .ok()?;
            Some(
                manifest
                    .connectors
                    .iter()
                    .filter_map(|connector| metrics.latest.get(&connector.name))
                    .map(|latest| u128::from(latest.total_rows))
                    .sum(),
            )
        });
        if health.is_healthy() {
            fleet.healthy_tenants += 1;
        } else {
            fleet.unhealthy_tenants += 1;
        }
        fleet.total_rows += total_rows.unwrap_or(0);
        fleet.total_connectors += manifest.connectors.len();
        fleet.per_tenant.push(TenantHealthSummary {
            merchant_id: manifest.merchant_id.clone(),
            status: health.status,
            total_connectors: manifest.connectors.len(),
            total_rows,
        });
    }
    Ok(fleet)
}
