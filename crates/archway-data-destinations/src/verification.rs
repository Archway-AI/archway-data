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

use crate::{DestinationCapabilities, DestinationError, WriteMode, capabilities_for_kind};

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

/// Stands for the compatibility views in `uncommitted_or_pending` when only their replay
/// commit is unknown.
pub const COMPAT_VIEWS_PENDING: &str = "compat_views";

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
        let outcome = FailureOutcome {
            uncertain: uncertain_commit || !progress.uncertain.is_empty(),
            visible: !visible.is_empty() || progress.commit_point_passed,
            views_pending: progress.views_pending,
            parity: matches!(error, DestinationError::Parity(_)),
            write_mode: progress.write_mode,
            planned: progress.planned.clone(),
            retained_stage_tables: progress.retained_stage_tables.clone(),
            uncertain_stage_tables: progress.uncertain_stage_tables.clone(),
            views_uncertain: progress.views_uncertain,
        };
        let partial = outcome.visible || outcome.uncertain;
        let verification_mode = if partial || outcome.views_pending {
            MODE_UNVERIFIED_PARTIAL
        } else {
            MODE_NO_VISIBLE_CHANGE
        };
        let capabilities = capabilities_for_kind(kind);
        let manual = outcome.uncertain
            || (partial && !capabilities.supports_idempotent_retry && kind != "iceberg")
            || (outcome.visible && outcome.parity);
        let mut steps = Vec::new();
        if !visible.is_empty() {
            steps.push(format!(
                "tables {} are visible in the destination from this publish; do not assume the destination is unchanged",
                visible.join(", ")
            ));
        }
        if outcome.views_pending {
            steps.push(
                "compatibility view statements may be partially applied; a retry with the same publish_id reapplies every view"
                    .into(),
            );
        }
        if outcome.uncertain {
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
        steps.extend(kind_recovery_steps(kind, &outcome));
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

/// What a failed attempt is known to have left behind, as far as recovery advice goes.
struct FailureOutcome {
    /// A commit acknowledgement was lost: the destination may or may not hold the change.
    uncertain: bool,
    /// Some change is confirmed visible (a table, or a passed commit point).
    visible: bool,
    views_pending: bool,
    /// The attempt failed a checksum or row count comparison.
    parity: bool,
    write_mode: Option<WriteMode>,
    /// Every table the attempt planned, in order.
    planned: Vec<String>,
    /// Snowflake tables whose replacement stage still exists and can hold the previous data.
    retained_stage_tables: Vec<String>,
    /// Snowflake tables whose stage `DROP TABLE` outcome is unknown: the stage may be gone.
    uncertain_stage_tables: Vec<String>,
    /// Only the commit of a compatibility view replay over committed tables is unknown.
    views_uncertain: bool,
}

fn kind_recovery_steps(kind: &str, o: &FailureOutcome) -> Vec<String> {
    if kind == "snowflake"
        && (!o.retained_stage_tables.is_empty() || !o.uncertain_stage_tables.is_empty())
    {
        let dropped: Vec<&str> = o
            .planned
            .iter()
            .filter(|t| {
                !o.retained_stage_tables.contains(t) && !o.uncertain_stage_tables.contains(t)
            })
            .map(String::as_str)
            .collect();
        let mut steps = Vec::new();
        if o.retained_stage_tables.is_empty() {
            steps.push("the tables committed and hold the new data; previous table data survives only where a replacement stage still exists".to_string());
        } else {
            steps.push("replacement swaps commit independently: a swapped table holds the new data and its retained stage holds the previous data".to_string());
            steps.push(format!(
                "stages are retained for {}; keep them until those tables are reconciled, then retry with the same publish_id and input, or swap the retained stages back to restore the previous tables",
                o.retained_stage_tables.join(", ")
            ));
        }
        if !o.uncertain_stage_tables.is_empty() {
            steps.push(format!(
                "DROP TABLE cleanup of the stages for {} had an uncertain outcome: Snowflake may have dropped them before the acknowledgement was lost; inspect Snowflake to verify whether those stage tables still exist before assuming their previous data is available for restoration, and drop any leftover stages after reconciling",
                o.uncertain_stage_tables.join(", ")
            ));
        }
        if !dropped.is_empty() {
            steps.push(format!(
                "no stage is retained for {}: those stages were dropped and their previous data is not retained",
                dropped.join(", ")
            ));
        }
        if o.retained_stage_tables.is_empty() {
            steps.push(if o.visible {
                "retry with the same publish_id and input: the journal replays the committed tables and the views are reapplied".to_string()
            } else {
                "retry with the same publish_id and input".to_string()
            });
        }
        return steps;
    }
    let steps: &[&str] = match kind {
        "postgres" if o.views_uncertain => &[
            "an earlier publish with this publish_id committed the tables; only the COMMIT acknowledgement of the compatibility view replay was lost, so the views may or may not be applied",
            "the journal records the committed tables, not the view replay: inspect the compatibility views in the destination, then re-run publish --live --apply-compat-views with the same publish_id",
        ],
        "postgres" if o.uncertain => &[
            "the COMMIT acknowledgement was lost: the transaction applied every table, view and journal change or none of them",
            "look up this publish_id in _archway_publish_journal before retrying or rolling back; a retry with the same publish_id replays a committed publish",
        ],
        "postgres" if o.visible => &[
            "an earlier publish with this publish_id committed the tables; this attempt's changes rolled back",
            "retry with the same publish_id and input",
        ],
        "postgres" => &[
            "the transaction rolled back table, view and journal changes together",
            "retry with the same publish_id and input",
        ],
        "bigquery" => &[
            "retry with the same publish_id and input: committed copy jobs are found in job history and skipped",
            "delete leftover __archway_stage tables only if no publish with this publish_id is still running",
        ],
        "snowflake" if o.uncertain && o.write_mode == Some(WriteMode::Append) => &[
            "the append inserts and the journal row commit in one transaction: every table was appended or none was",
            "look up this publish_id in _ARCHWAY_PUBLISH_JOURNAL before retrying; a retry with the same publish_id skips a committed append",
        ],
        "snowflake" if o.visible => &[
            "the tables committed and their stages were dropped; the previous table data is not retained",
            "retry with the same publish_id and input: the journal replays the committed tables and the views are reapplied",
        ],
        "snowflake" => &["retry with the same publish_id and input"],
        "clickhouse" if o.visible || o.uncertain => &[
            "a table can be exchanged or appended without its journal row: compare the target, stage and _archway_publish_journal",
            "resolve the reservation only after the original writer has stopped, then retry with the same publish_id",
        ],
        "clickhouse" => &["retry with the same publish_id and input"],
        "iceberg" if o.visible || o.uncertain => &[
            "the namespace commit in current.json is authoritative; version hints that lag it are rolled forward by the next publish or recover_namespace",
        ],
        "iceberg" => &[
            "uncommitted data, manifest and metadata files are orphans that version-hint.text and current.json never reference",
            "retry the publish; readers keep the previous snapshot",
        ],
        "parquet" | "parquet_lake" if o.uncertain => &[
            "the publish manifest acknowledgement was lost: the manifest may or may not be visible to consumers",
            "read this publish_id's manifest under _archway_manifests before retrying; a retry with the same publish_id replays a committed manifest and reuses matching parts",
        ],
        "parquet" | "parquet_lake" if o.visible => &[
            "the publish manifest of this publish_id is visible, but a part it references failed verification",
            "do not retry with this publish_id: restore the referenced part or publish under a new publish_id",
        ],
        "parquet" | "parquet_lake" => &[
            "the publish manifest was not written, so consumers keep the previous manifest",
            "retry with the same publish_id and input: matching unreferenced parts are reused",
        ],
        "ducklake" if o.uncertain => &[
            "the catalog commit acknowledgement was lost: the snapshot registered every table or none of them",
            "look up this publish_id in ducklake_snapshots before retrying; only the PostgreSQL catalog replays a committed publish_id",
        ],
        "ducklake" if o.visible => &[
            "the catalog transaction committed the snapshot; a post-commit checkpoint, permission or directory sync step failed",
            "check the catalog files and storage before retrying; a retry to a SQLite catalog adds another snapshot, so never retry an append publish",
        ],
        "ducklake" => &[
            "the catalog transaction did not commit; immutable data files without catalog rows are unreferenced",
            "retry the publish",
        ],
        "duckdb" => &["rerun the publish"],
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
    write_mode: Option<WriteMode>,
    retained_stage_tables: Vec<String>,
    uncertain_stage_tables: Vec<String>,
    views_uncertain: bool,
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

    /// The write mode this attempt publishes with.
    pub fn write_mode(&mut self, mode: WriteMode) {
        self.write_mode = Some(mode);
    }

    /// The replacement stage of `table` was kept and can hold its previous data.
    pub fn stage_retained(&mut self, table: &str) {
        if !self.retained_stage_tables.iter().any(|t| t == table) {
            self.retained_stage_tables.push(table.to_string());
        }
    }

    /// The `DROP TABLE` of the replacement stage of `table` failed in a way that may have
    /// run on the server: the stage may or may not still hold the previous data.
    pub fn stage_cleanup_uncertain(&mut self, table: &str) {
        if !self.uncertain_stage_tables.iter().any(|t| t == table) {
            self.uncertain_stage_tables.push(table.to_string());
        }
    }

    /// The tables were already committed, but the commit of the compatibility view replay
    /// is unknown. Records [`COMPAT_VIEWS_PENDING`] as the uncertain item.
    pub fn views_uncertain(&mut self) {
        self.views_uncertain = true;
        self.uncertain(COMPAT_VIEWS_PENDING);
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
