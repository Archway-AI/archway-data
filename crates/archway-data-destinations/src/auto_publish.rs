//! Independent destination commits in caller order.
use std::{collections::BTreeMap, path::Path, time::Instant};

use archway_data_core::scrub_str;
use serde::{Deserialize, Serialize};

use crate::{
    DestinationBackend, DestinationCapabilities, DestinationError, DestinationPublishReceipt,
    DestinationPublishRequest, DestinationRouter, ExtendedDestinationSpec, PostPublishVerification,
    WriteMode, capabilities_for_kind, capabilities_for_spec, util::sha256_hex,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishTarget<S = ExtendedDestinationSpec> {
    pub name: String,
    pub spec: S,
    pub write_mode: WriteMode,
    pub tables: Option<Vec<String>>,
    pub required: bool,
}

/// A batch may share a router or attach a distinct transport for each target.
/// Gather secrets across the whole batch before publishing any target.
pub trait TargetPublisher {
    type Spec;

    fn secrets(&self, spec: &Self::Spec) -> Vec<String>;
    /// The contract of the destination `spec` names. [`publish_to_targets`] records it
    /// on the target's receipt, also when the publisher replayed a receipt without one.
    fn capabilities(&self, spec: &Self::Spec) -> DestinationCapabilities;
    fn publish_target(
        &mut self,
        spec: &Self::Spec,
        request: DestinationPublishRequest,
    ) -> crate::Result<DestinationPublishReceipt>;
    /// What the last [`Self::publish_target`] verifiably left visible. `None` makes
    /// [`publish_to_targets`] derive the evidence from [`Self::capabilities`].
    fn last_verification(&self) -> Option<PostPublishVerification> {
        None
    }
}

impl TargetPublisher for DestinationRouter {
    type Spec = ExtendedDestinationSpec;

    fn secrets(&self, spec: &Self::Spec) -> Vec<String> {
        self.extended_secrets(spec)
    }

    fn capabilities(&self, spec: &Self::Spec) -> DestinationCapabilities {
        match spec {
            ExtendedDestinationSpec::Manifest(spec) => capabilities_for_spec(spec),
            ExtendedDestinationSpec::ClickHouse(_) => capabilities_for_kind("clickhouse"),
            ExtendedDestinationSpec::Snowflake(_) => capabilities_for_kind("snowflake"),
            ExtendedDestinationSpec::ParquetLake(_) => capabilities_for_kind("parquet_lake"),
        }
    }

    fn publish_target(
        &mut self,
        spec: &Self::Spec,
        request: DestinationPublishRequest,
    ) -> crate::Result<DestinationPublishReceipt> {
        self.last_verification = None;
        let mut routed = self.route_extended(spec)?;
        let result = routed.publish(&request);
        self.last_verification = routed.post_publish_verification();
        result
    }

    fn last_verification(&self) -> Option<PostPublishVerification> {
        self.last_verification.clone()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetPublishOutcome {
    pub name: String,
    pub publish_id: String,
    pub required: bool,
    pub ok: bool,
    pub receipt: Option<DestinationPublishReceipt>,
    pub error: Option<String>,
    /// What a failed target verifiably left visible. A successful target carries it in
    /// its receipt instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub post_publish_verification: Option<PostPublishVerification>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoPublishReport {
    pub schema: String,
    pub run_id: String,
    pub connector_name: String,
    pub targets_ok: usize,
    pub targets_failed: usize,
    pub all_required_ok: bool,
    pub results: Vec<TargetPublishOutcome>,
    pub total_wall_ms: u64,
}

pub fn target_publish_id(run_id: &str, name: &str) -> String {
    let raw = format!("{run_id}_{name}");
    let prefix: String = raw
        .chars()
        .take(31)
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let digest = sha256_hex(format!("{}:{raw}", run_id.len()).as_bytes());
    format!("{prefix}_{}", &digest[..32])
}

pub fn publish_to_targets<P: TargetPublisher>(
    connector_name: &str,
    source_duckdb: impl AsRef<Path>,
    run_id: &str,
    targets: &[PublishTarget<P::Spec>],
    router: &mut P,
) -> AutoPublishReport {
    let start = Instant::now();
    let mut secrets = Vec::new();
    let mut counts = BTreeMap::new();
    for target in targets {
        secrets.extend(router.secrets(&target.spec));
        *counts.entry(target.name.as_str()).or_insert(0) += 1;
    }
    let scrub = |s: &str| scrub_str(s, &secrets);
    let mut results = Vec::with_capacity(targets.len());
    for target in targets {
        let id = target_publish_id(run_id, &target.name);
        let tables = target.tables.as_deref().unwrap_or_default();
        let (result, attempt) = if run_id.trim().is_empty()
            || target.name.trim().is_empty()
            || counts[target.name.as_str()] != 1
        {
            // Never routed: the router's evidence belongs to an earlier target.
            (
                Err(DestinationError::InvalidConfig(
                    "expected a nonempty run id and unique nonempty target names".into(),
                )),
                Some(PostPublishVerification::rejected_before_write(tables)),
            )
        } else {
            let mut request =
                DestinationPublishRequest::new(connector_name, source_duckdb.as_ref())
                    .with_publish_id(&id)
                    .with_write_mode(target.write_mode);
            request.tables.clone_from(&target.tables);
            let result = router.publish_target(&target.spec, request);
            (result, router.last_verification())
        };
        let (receipt, error, verification) = match result {
            Ok(mut receipt) => {
                receipt.destination_capabilities = Some(router.capabilities(&target.spec));
                receipt.ensure_verification();
                receipt.scrub(&secrets);
                (Some(receipt), None, None)
            }
            Err(e) => {
                let mut verification = attempt.filter(|v| !v.is_verified()).unwrap_or_else(|| {
                    if e.is_before_any_write() {
                        PostPublishVerification::rejected_before_write(tables)
                    } else {
                        PostPublishVerification::unknown_progress(
                            &router.capabilities(&target.spec),
                            tables,
                        )
                    }
                });
                verification.scrub(&secrets);
                (None, Some(scrub(&e.to_string())), Some(verification))
            }
        };
        results.push(TargetPublishOutcome {
            name: scrub(&target.name),
            publish_id: scrub(&id),
            required: target.required,
            ok: receipt.is_some(),
            receipt,
            error,
            post_publish_verification: verification,
        });
    }
    let targets_ok = results.iter().filter(|r| r.ok).count();
    AutoPublishReport {
        schema: "archway.auto-publish/1".into(),
        run_id: scrub(run_id),
        connector_name: scrub(connector_name),
        targets_ok,
        targets_failed: results.len() - targets_ok,
        all_required_ok: results.iter().all(|r| !r.required || r.ok),
        results,
        total_wall_ms: start.elapsed().as_millis() as u64,
    }
}

#[cfg(test)]
mod tests {
    use super::target_publish_id;

    #[test]
    fn target_ids_distinguish_run_and_name_boundaries() {
        assert_ne!(target_publish_id("a_b", "c"), target_publish_id("a", "b_c"));
    }
}
