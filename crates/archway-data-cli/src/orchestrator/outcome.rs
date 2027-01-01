//! Sync outcome evaluation and publish gating: how one connector's load, schema
//! observation and transform decide its status and whether its targets may publish.

use archway_data_core::WorkerResult;
use archway_data_ledger::SchemaDriftOutcome;
use archway_data_manifest::SchemaDriftPolicy;
use archway_data_ops::SyncTelemetryDelta;
use serde_json::{Value, json};

const SUCCESS_STATUSES: &[&str] = &["native_loaded", "native_no_new_load", "phase_returned"];
const SUCCESS_DIAGS: &[&str] = &[
    "ok",
    "native_loaded",
    "native_no_new_load",
    "native_phase_returned",
];

/// Python `_is_load_success`.
pub(super) fn is_load_success(rc: i32, payload: Option<&WorkerResult>, provider: &str) -> bool {
    let Some(p) = payload else { return false };
    if rc != 0 {
        return false;
    }
    let diag_ok = p
        .diagnostic_code
        .as_deref()
        .is_none_or(|d| SUCCESS_DIAGS.contains(&d));
    if SUCCESS_STATUSES.contains(&p.status.as_str()) && diag_ok {
        return true;
    }
    provider == "klaviyo"
        && p.status == "partial"
        && p.diagnostic_code.as_deref() == Some("repull_deferred")
}

/// One connector's sync outcome. `Incomplete` means the load stopped at a page, record
/// or parent cap: the raw data is partial, so nothing downstream ran, the staged load was
/// discarded and the ledger keeps the last complete sync as the freshness watermark.
/// `Preview` is an explicit `--allow-truncated` load into an isolated preview database:
/// it never publishes, never touches production freshness or failure counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncOutcome {
    Ok,
    Incomplete,
    Failed,
    Preview,
}

impl SyncOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Incomplete => "incomplete",
            Self::Failed => "failed",
            Self::Preview => "preview",
        }
    }

    /// The outcome of a finished (non-preview) sync.
    pub(super) fn of(ok: bool, incomplete: bool) -> Self {
        match (ok, incomplete) {
            (true, _) => Self::Ok,
            (false, true) => Self::Incomplete,
            (false, false) => Self::Failed,
        }
    }

    /// The run-level status from per-connector counts.
    pub(super) fn of_run(failed: usize, incomplete: usize, ok: usize, preview: usize) -> Self {
        if failed > 0 {
            Self::Failed
        } else if incomplete > 0 {
            Self::Incomplete
        } else if preview > 0 && ok == 0 {
            Self::Preview
        } else {
            Self::Ok
        }
    }
}

/// Whether a connector's publish targets may run after its load and transform.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PublishGate {
    /// Nothing to publish, or the sync already failed.
    Skip,
    Publish,
    /// A transform is configured but did not succeed, and a target is required.
    RequiredTransformSkipped,
}

impl PublishGate {
    pub(super) fn decide(
        ok: bool,
        has_targets: bool,
        has_transform: bool,
        transform_ok: bool,
        any_required: bool,
    ) -> Self {
        if !ok || !has_targets {
            Self::Skip
        } else if !has_transform || transform_ok {
            Self::Publish
        } else if any_required {
            Self::RequiredTransformSkipped
        } else {
            Self::Skip
        }
    }
}

/// Evaluate schema changes before downstream work. Write the net growth only
/// after the ledger has stored the final status and the worker's own row count.
pub(super) struct Observation {
    pub(super) delta: Option<SyncTelemetryDelta>,
    pub(super) drift: Result<SchemaDriftOutcome, &'static str>,
}

impl Observation {
    pub(super) fn failure(&self, policy: SchemaDriftPolicy) -> Option<&'static str> {
        match &self.drift {
            Ok(SchemaDriftOutcome::FrozenViolation { .. }) => Some("schema_drift_frozen"),
            Err(reason) if policy == SchemaDriftPolicy::Freeze => Some(reason),
            _ => None,
        }
    }

    pub(super) fn summary(&self) -> Value {
        let (status, diff) = match &self.drift {
            Ok(SchemaDriftOutcome::Clean) => return json!({"status":"clean"}),
            Ok(SchemaDriftOutcome::Evolved { diff }) => ("evolved", diff),
            Ok(SchemaDriftOutcome::Warned { diff }) => ("warned", diff),
            Ok(SchemaDriftOutcome::FrozenViolation { diff }) => ("frozen_violation", diff),
            Err(reason) => return json!({"status":"unavailable","reason":reason}),
        };
        json!({
            "status": status,
            "added_columns": diff.added_columns.len(),
            "removed_columns": diff.removed_columns.len(),
            "type_changed_columns": diff.type_changed_columns.len(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(status: &str, diag: Option<&str>) -> WorkerResult {
        WorkerResult::normalize(
            &json!({"status": status, "diagnostic_code": diag}),
            "stripe",
            1,
        )
        .unwrap()
    }

    #[test]
    fn load_success_matches_python_status_and_diagnostic_sets() {
        assert!(is_load_success(
            0,
            Some(&result("native_loaded", None)),
            "stripe"
        ));
        assert!(is_load_success(
            0,
            Some(&result("phase_returned", Some("native_phase_returned"))),
            "stripe"
        ));
        assert!(!is_load_success(
            1,
            Some(&result("native_loaded", None)),
            "stripe"
        ));
        assert!(!is_load_success(0, Some(&result("loaded", None)), "stripe"));
        assert!(!is_load_success(
            0,
            Some(&result("native_loaded", Some("rate_limited"))),
            "stripe"
        ));
        assert!(!is_load_success(
            0,
            Some(&result("partial", Some("repull_deferred"))),
            "stripe"
        ));
        assert!(is_load_success(
            0,
            Some(&result("partial", Some("repull_deferred"))),
            "klaviyo"
        ));
        assert!(!is_load_success(0, None, "stripe"));
    }

    #[test]
    fn run_status_is_preview_only_without_ok_failed_or_incomplete_connectors() {
        assert_eq!(SyncOutcome::of_run(0, 0, 0, 1), SyncOutcome::Preview);
        assert_eq!(SyncOutcome::of_run(0, 0, 1, 1), SyncOutcome::Ok);
        assert_eq!(SyncOutcome::of_run(0, 1, 0, 1), SyncOutcome::Incomplete);
        assert_eq!(SyncOutcome::of_run(1, 0, 0, 1), SyncOutcome::Failed);
        assert_eq!(SyncOutcome::of_run(0, 0, 0, 0), SyncOutcome::Ok);
    }

    #[test]
    fn publish_gate_requires_a_successful_transform_when_one_is_configured() {
        assert_eq!(
            PublishGate::decide(true, true, false, false, true),
            PublishGate::Publish
        );
        assert_eq!(
            PublishGate::decide(true, true, true, true, true),
            PublishGate::Publish
        );
        assert_eq!(
            PublishGate::decide(true, true, true, false, true),
            PublishGate::RequiredTransformSkipped
        );
        assert_eq!(
            PublishGate::decide(true, true, true, false, false),
            PublishGate::Skip
        );
        assert_eq!(
            PublishGate::decide(false, true, false, false, true),
            PublishGate::Skip
        );
    }
}
