//! Post-publication verification evidence.
//!
//! [`crate::DestinationCapabilities`] states what a destination *can* leave visible.
//! [`PostPublishVerification`] states what one publish attempt *did* leave visible: the
//! tables it verified, the tables that became visible before a failure, the tables that
//! stayed uncommitted or whose commit outcome is unknown, and the recovery steps. A
//! successful receipt carries it in `post_publish_verification`, and
//! [`crate::DestinationBackend::post_publish_verification`] returns it after a failure.
//! It holds table names and fixed text only, never row data or secrets.

use archway_data_core::scrub_str;
use serde::{Deserialize, Serialize};

use crate::{DestinationCapabilities, DestinationError, capabilities_for_kind};

/// Every table the publish committed was verified by the adapter's own readback.
pub const MODE_TRANSACTIONAL_READBACK: &str = "transactional_readback";
/// A stage's loaded row count was read back before a journaled copy job committed it.
pub const MODE_LOAD_ROW_COUNT_AND_JOB_JOURNAL: &str = "load_row_count_and_job_journal";
/// The staged tables and the journal row committed in one transaction request.
pub const MODE_STAGED_JOURNAL_TRANSACTION: &str = "staged_journal_transaction";
/// Each table and its journal entry committed separately.
pub const MODE_PER_TABLE_JOURNAL: &str = "per_table_journal";
/// Table metadata chains are checksummed in a namespace commit or catalog journal.
pub const MODE_METADATA_AND_JOURNAL: &str = "metadata_and_journal";
/// An immutable manifest lists every part with its size and SHA-256.
pub const MODE_MANIFEST_AND_PART_DIGEST: &str = "manifest_and_part_digest";
/// One catalog transaction registered checksummed immutable files.
pub const MODE_CATALOG_TRANSACTION: &str = "catalog_transaction";
/// The resident database was reported from a pinned, digested copy.
pub const MODE_PINNED_SOURCE_DIGEST: &str = "pinned_source_digest";
/// The publish failed before anything became visible.
pub const MODE_NO_VISIBLE_CHANGE: &str = "no_visible_change";
/// The publish failed after part of it became visible, or its commit outcome is unknown.
pub const MODE_UNVERIFIED_PARTIAL: &str = "unverified_partial";

/// The verification mode a successful publish to `kind` uses.
pub fn verification_mode_for_kind(kind: &str) -> &'static str {
    match kind {
        "postgres" => MODE_TRANSACTIONAL_READBACK,
        "bigquery" => MODE_LOAD_ROW_COUNT_AND_JOB_JOURNAL,
        "snowflake" => MODE_STAGED_JOURNAL_TRANSACTION,
        "clickhouse" => MODE_PER_TABLE_JOURNAL,
        "iceberg" => MODE_METADATA_AND_JOURNAL,
        "parquet" | "parquet_lake" => MODE_MANIFEST_AND_PART_DIGEST,
        "ducklake" => MODE_CATALOG_TRANSACTION,
        "duckdb" => MODE_PINNED_SOURCE_DIGEST,
        _ => MODE_UNVERIFIED_PARTIAL,
    }
}

/// What one publish attempt verifiably left visible in the destination.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostPublishVerification {
    /// How the outcome was established: one of the `MODE_*` constants.
    pub verification_mode: String,
    /// Tables this publish committed and verified, in publish order.
    #[serde(default)]
    pub verified_tables: Vec<String>,
    /// Tables that became visible before the publish failed.
    #[serde(default)]
    pub visible_before_failure: Vec<String>,
    /// Tables that did not commit, or whose commit outcome is unknown.
    #[serde(default)]
    pub uncommitted_or_pending: Vec<String>,
    /// Whether an operator must inspect the destination before retrying.
    #[serde(default)]
    pub manual_intervention_required: bool,
    /// Ordered recovery steps. Empty after a verified publish.
    #[serde(default)]
    pub recovery_steps: Vec<String>,
}

impl PostPublishVerification {
    /// A successful publish to `kind` that committed `tables`.
    pub fn verified(kind: &str, tables: &[String]) -> Self {
        PostPublishVerification {
            verification_mode: verification_mode_for_kind(kind).into(),
            verified_tables: tables.to_vec(),
            ..Self::default()
        }
    }

    /// True when the publish left nothing partially visible and needs no recovery.
    pub fn is_verified(&self) -> bool {
        self.visible_before_failure.is_empty()
            && self.uncommitted_or_pending.is_empty()
            && !self.manual_intervention_required
            && self.verification_mode != MODE_UNVERIFIED_PARTIAL
            && self.verification_mode != MODE_NO_VISIBLE_CHANGE
    }

    /// A failed publish to `kind` whose adapter tracked `progress`.
    pub fn after_failure(kind: &str, progress: &PublishProgress, error: &DestinationError) -> Self {
        let uncertain_commit = matches!(error, DestinationError::CommitUncertain { .. });
        let visible = progress.visible.clone();
        let mut pending: Vec<String> = progress
            .planned
            .iter()
            .filter(|t| !visible.contains(t))
            .cloned()
            .collect();
        for table in &progress.uncertain {
            if !pending.contains(table) {
                pending.push(table.clone());
            }
        }
        let views = progress.views_pending;
        let partial = !visible.is_empty()
            || !progress.uncertain.is_empty()
            || uncertain_commit
            || progress.commit_point_passed;
        let verification_mode = if partial || views {
            MODE_UNVERIFIED_PARTIAL
        } else {
            MODE_NO_VISIBLE_CHANGE
        };
        let capabilities = capabilities_for_kind(kind);
        let manual = uncertain_commit
            || !progress.uncertain.is_empty()
            || (partial && !capabilities.supports_idempotent_retry && kind != "iceberg");
        let mut steps = Vec::new();
        if !visible.is_empty() {
            steps.push(format!(
                "tables {} are visible in the destination from this publish; do not assume the destination is unchanged",
                visible.join(", ")
            ));
        }
        if views {
            steps.push(
                "compatibility view statements may be partially applied; a retry with the same publish_id reapplies every view"
                    .into(),
            );
        }
        if !progress.uncertain.is_empty() || uncertain_commit {
            let named = if progress.uncertain.is_empty() {
                pending.clone()
            } else {
                progress.uncertain.clone()
            };
            steps.push(format!(
                "the commit outcome of {} is unknown; inspect the destination before any other publish",
                if named.is_empty() {
                    "this publish".to_string()
                } else {
                    named.join(", ")
                }
            ));
        }
        steps.extend(kind_recovery_steps(kind, partial));
        PostPublishVerification {
            verification_mode: verification_mode.into(),
            verified_tables: Vec::new(),
            visible_before_failure: visible,
            uncommitted_or_pending: pending,
            manual_intervention_required: manual,
            recovery_steps: steps,
        }
    }

    /// A failed publish whose adapter reported no progress: derive the evidence from the
    /// destination contract alone. Every requested table counts as pending, because any
    /// earlier visible step can have committed.
    pub fn unknown_progress(capabilities: &DestinationCapabilities, tables: &[String]) -> Self {
        let mut steps = Vec::new();
        if capabilities.visible_steps.len() > 1 {
            steps.push(format!(
                "a failure can leave these steps visible, in order: {}; inspect the destination",
                capabilities.visible_steps.join(", ")
            ));
        }
        steps.push(format!("recovery mode: {}", capabilities.recovery_mode));
        PostPublishVerification {
            verification_mode: MODE_UNVERIFIED_PARTIAL.into(),
            verified_tables: Vec::new(),
            visible_before_failure: Vec::new(),
            uncommitted_or_pending: tables.to_vec(),
            manual_intervention_required: !capabilities.supports_idempotent_retry,
            recovery_steps: steps,
        }
    }

    /// A publish refused during validation, before it wrote anything.
    pub fn rejected_before_write(tables: &[String]) -> Self {
        PostPublishVerification {
            verification_mode: MODE_NO_VISIBLE_CHANGE.into(),
            uncommitted_or_pending: tables.to_vec(),
            recovery_steps: vec!["fix the destination configuration or request, then retry".into()],
            ..Self::default()
        }
    }

    pub(crate) fn scrub(&mut self, secrets: &[String]) {
        if secrets.is_empty() {
            return;
        }
        for field in self
            .verified_tables
            .iter_mut()
            .chain(&mut self.visible_before_failure)
            .chain(&mut self.uncommitted_or_pending)
            .chain(&mut self.recovery_steps)
        {
            *field = scrub_str(field, secrets);
        }
    }
}

fn kind_recovery_steps(kind: &str, partial: bool) -> Vec<String> {
    let steps: &[&str] = match (kind, partial) {
        ("postgres", _) => &[
            "the transaction rolled back table, view and journal changes together",
            "retry with the same publish_id and input",
        ],
        ("bigquery", _) => &[
            "retry with the same publish_id and input: committed copy jobs are found in job history and skipped",
            "delete leftover __archway_stage tables only if no publish with this publish_id is still running",
        ],
        ("snowflake", true) => &[
            "replacement swaps commit independently: swapped tables hold the new data and their stages hold the previous data",
            "retry with the same publish_id and input, or swap the retained stages back to restore the previous tables",
        ],
        ("snowflake", false) => &["retry with the same publish_id and input"],
        ("clickhouse", true) => &[
            "a table can be exchanged or appended without its journal row: compare the target, stage and _archway_publish_journal",
            "resolve the reservation only after the original writer has stopped, then retry with the same publish_id",
        ],
        ("clickhouse", false) => &["retry with the same publish_id and input"],
        ("iceberg", true) => &[
            "the namespace commit in current.json is authoritative; version hints that lag it are rolled forward by the next publish or recover_namespace",
        ],
        ("iceberg", false) => &[
            "uncommitted data, manifest and metadata files are orphans that version-hint.text and current.json never reference",
            "retry the publish; readers keep the previous snapshot",
        ],
        ("parquet" | "parquet_lake", _) => &[
            "the publish manifest was not written, so consumers keep the previous manifest",
            "retry with the same publish_id and input: matching unreferenced parts are reused",
        ],
        ("ducklake", _) => &[
            "the catalog transaction did not commit; immutable data files without catalog rows are unreferenced",
            "retry the publish",
        ],
        ("duckdb", _) => &["rerun the publish"],
        _ => &["inspect the destination before retrying"],
    };
    steps.iter().map(|s| (*s).to_string()).collect()
}

/// Per-attempt progress an adapter records while it publishes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublishProgress {
    planned: Vec<String>,
    visible: Vec<String>,
    uncertain: Vec<String>,
    views_pending: bool,
    commit_point_passed: bool,
}

impl PublishProgress {
    /// The tables this attempt will publish, in order.
    pub fn plan<I: IntoIterator<Item = S>, S: Into<String>>(&mut self, tables: I) {
        self.planned = tables.into_iter().map(Into::into).collect();
    }

    /// `table` is committed and visible to destination readers.
    pub fn visible(&mut self, table: &str) {
        self.uncertain.retain(|t| t != table);
        if !self.visible.iter().any(|t| t == table) {
            self.visible.push(table.to_string());
        }
    }

    /// Every planned table is committed and visible.
    pub fn all_visible(&mut self) {
        for table in self.planned.clone() {
            self.visible(&table);
        }
    }

    /// The commit outcome of `table` is unknown.
    pub fn uncertain(&mut self, table: &str) {
        if !self.uncertain.iter().any(|t| t == table) {
            self.uncertain.push(table.to_string());
        }
    }

    /// Compatibility view statements are about to run after the tables committed.
    pub fn views_pending(&mut self) {
        self.views_pending = true;
    }

    /// [`Self::views_pending`] when `applies` is true.
    pub fn views_pending_if(&mut self, applies: bool) {
        self.views_pending |= applies;
    }

    /// The publish passed its commit point, but some table pointers can still lag it.
    pub fn commit_point_passed(&mut self) {
        self.commit_point_passed = true;
    }

    /// The tables recorded as planned.
    pub fn planned(&self) -> &[String] {
        &self.planned
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_failure_names_visible_and_pending_tables() {
        let mut progress = PublishProgress::default();
        progress.plan(["orders", "customers"]);
        progress.visible("orders");
        let error = DestinationError::Io("boom".into());
        let v = PostPublishVerification::after_failure("clickhouse", &progress, &error);
        assert_eq!(v.verification_mode, MODE_UNVERIFIED_PARTIAL);
        assert_eq!(v.visible_before_failure, ["orders"]);
        assert_eq!(v.uncommitted_or_pending, ["customers"]);
        assert!(v.manual_intervention_required);
        assert!(!v.is_verified());

        let nothing = PostPublishVerification::after_failure(
            "postgres",
            &{
                let mut p = PublishProgress::default();
                p.plan(["orders"]);
                p
            },
            &error,
        );
        assert_eq!(nothing.verification_mode, MODE_NO_VISIBLE_CHANGE);
        assert!(!nothing.manual_intervention_required);
        assert!(PostPublishVerification::verified("postgres", &["orders".into()]).is_verified());
    }
}
