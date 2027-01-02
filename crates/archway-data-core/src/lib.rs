//! Foundation primitives shared by every `archway-data` crate.
//!
//! * [`contracts`] — frozen wire/disk schema types (`archway.worker-result/1`,
//!   `archway.worker-rpc/1`, `archway.compiled-dag/1`, receipt/health schema ids).
//! * [`secrets`] — forbidden-environment policy, scoped subprocess environments and
//!   deterministic secret scrubbing (parity with Python `archway_sync.orchestrator`).
//! * [`fs_safe`] — symlink refusal, bounded `O_NOFOLLOW` reads and atomic owner-only writes.
//! * [`lock`] — the POSIX `flock` [`OperationLock`] over `<target>.archway-data-runtime.lock`
//!   (parity with Python `archway_data_runtime.locks.OperationLock`).
//! * [`cron_eval`] — 5-field Vixie cron evaluation in IANA timezones (parity with
//!   Python `archway_sync.cron`).
//! * [`pyfmt`] — byte-exact renderings of the Python formatting the on-disk contracts
//!   depend on (`datetime.isoformat()`, `json.dumps`, `urllib.parse.quote`, `str(float)`).
#![forbid(unsafe_code)]

pub mod contracts;
pub mod cron_eval;
pub mod error;
pub mod fs_safe;
pub mod json_strict;
pub mod lock;
pub mod pyfmt;
pub mod secrets;

pub use contracts::*;
pub use cron_eval::{
    CronSchedule, compute_jitter_seconds, next_cron_utc, parse_cron_expression,
    parse_iana_timezone, validate_cron_expression, validate_iana_timezone,
};
pub use error::CoreError;
pub use fs_safe::{
    atomic_write_0600, expand_macos_system_root, read_regular_file_bounded, refuse_symlink,
    refuse_symlink_components, resolve_lenient, trusted_system_root,
};
pub use lock::{
    ConnectorLock, LOCK_SIDECAR_SUFFIX, OperationLock, lock_sidecar_path,
    validate_connector_lock_name,
};
pub use secrets::{
    FORBIDDEN_ENV_EXACT, FORBIDDEN_ENV_PREFIXES, KNOWN_DIAGNOSTIC_CODES, KNOWN_STATUS_LITERALS,
    PROTOCOL_FIXED_FIELDS, PROTOCOL_KEYS, REDACTED, SAFE_BASELINE_ENV, build_scoped_env,
    is_forbidden_env_var, is_valid_env_var_name, missing_required_env, scrub_json,
    scrub_protocol_json, scrub_str, scrub_unless_known_literal, scrub_worker_result_json,
    secret_variants, validate_env_var_name,
};

/// Backfill chunk ordering shared by the manifest (`backfill.order`) and the ledger planner.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Default, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum BackfillOrder {
    /// Newest window first (Python default `"newest_first"`).
    #[default]
    NewestFirst,
    /// Oldest window first (`"oldest_first"`).
    OldestFirst,
}

impl BackfillOrder {
    /// The exact manifest spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            BackfillOrder::NewestFirst => "newest_first",
            BackfillOrder::OldestFirst => "oldest_first",
        }
    }

    /// Parse the exact manifest spelling.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "newest_first" => Some(BackfillOrder::NewestFirst),
            "oldest_first" => Some(BackfillOrder::OldestFirst),
            _ => None,
        }
    }
}
