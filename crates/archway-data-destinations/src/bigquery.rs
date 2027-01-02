//! Transport-qualified BigQuery destination.
//!
//! Preflight validates `project`, `location` (against an explicit region allowlist) and the
//! credential named by `credential_env` (inline JSON or an absolute path to a regular JSON
//! key file opened `O_NOFOLLOW`, both capped at 256 KiB). Both forms go through the same
//! recursive shape check per credential `type`: a strict PEM envelope with a matching footer
//! and an RFC 4648 base64 body of at least 64 DER bytes plus an e-mail for
//! `service_account`, `https://` URLs with a parsed host and port for `external_account`
//! and `impersonated_service_account`, whose `source_credentials` are validated recursively.
//! Key contents are parsed for shape only and never echoed. Every configuration error is a
//! [`DestinationError::InvalidConfig`] raised before any transport check.
//!
//! Publishing exports ZSTD Parquet files from the pinned source snapshot, computes the
//! request fingerprint ([`crate::request_fingerprint`]) and runs a deterministic,
//! retry-idempotent plan through [`BigQueryTransport`]:
//!
//! 0. Read the publish-level record ([`BigQueryDestination::publish_record_id`], scoped to
//!    project, location, dataset and publish id). If it exists with another request
//!    fingerprint the publish fails closed before any write; if it is absent it is
//!    registered create-only (after the read-only checks below, before any staging), so
//!    every later request under that publish id must match it, whatever its table set.
//! 1. Read the job journal. Job ids are `archway_<phase>_<attempt>_<sha256 prefix>` over a
//!    canonical JSON array of (project, location, dataset, table, publish_id, phase,
//!    attempt), so no two targets can share one. Every job record carries its exact target
//!    and a [`BigQueryJobJournal`] (publish id, fingerprint, stage generation, committed
//!    rows / checksum / bytes). A record whose target differs from the requested one, or
//!    whose fingerprint differs from this request's, fails the publish closed before any
//!    write. When every table already has a succeeded copy job the publish is a replay:
//!    skip table writes, apply any requested views and report the original table metrics.
//! 2. `ensure_dataset(project, location, dataset)` where `dataset = connector_name`.
//! 3. Run-scoped staging tables `<table>__archway_stage_<token>` are created create-only;
//!    BigQuery assigns each a unique generation. A live staging table is reused only when
//!    its generation is one this publish's load jobs recorded; any other table under that
//!    name (even with an identical row count) is foreign and fails the publish closed
//!    without being touched.
//! 4. Load every remaining table into its staging table (`WRITE_TRUNCATE`, `CREATE_NEVER`,
//!    conditional on the stage generation) and verify the row count and generation.
//! 5. Copy each staging table onto its final table, conditional on the stage generation. A
//!    copy whose acknowledgement is lost is reconciled through the job journal only when the
//!    recorded job succeeded against this target with this exact journal (fingerprint
//!    included); otherwise the publish reports [`DestinationError::CommitUncertain`].
//! 6. Delete this run's staging tables, conditional on their generation. Cleanup failures
//!    after the commit are receipt warnings, never publish failures.
//! 7. If requested, create the view dataset in the source location and run the view DDL.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::Ipv6Addr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use archway_data_core::{read_regular_file_bounded, refuse_symlink_components, secret_variants};
use archway_data_manifest::DestinationSpec;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::error::{
    DestinationError, Result, TransportError, TransportErrorCode, io_err, transport as tx_err,
};
use crate::export::{ExportPlan, ExportedFile, export_parquet, inspect_source};
use crate::fingerprint::{FingerprintTable, request_fingerprint};
use crate::util::{publish_token, require_env, require_identifier, sha256_file};
use crate::{
    DestinationBackend, DestinationCapability, DestinationPublishReceipt,
    DestinationPublishRequest, PostPublishVerification, PublishProgress, WriteMode,
    settle_verification,
};

/// Maximum size of inline or file-backed credential JSON.
pub const MAX_CREDENTIAL_BYTES: usize = 256 * 1024;
const MAX_NAME_BYTES: usize = 1024;
const MAX_ATTEMPTS: u32 = 16;
const MAX_CREDENTIAL_DEPTH: usize = 4;
const MIN_PEM_DER_BYTES: usize = 64;
const JOB_HASH_HEX_CHARS: usize = 40;
const STAGE_INFIX: &str = "__archway_stage_";
const PUBLISH_RECORD_PHASE: &str = "publish_manifest";

/// SHA-256 prefix ([`JOB_HASH_HEX_CHARS`] hex chars) of a canonical JSON id document.
fn job_hash(doc: &Value) -> String {
    let digest = Sha256::digest(doc.to_string().as_bytes());
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    hex[..JOB_HASH_HEX_CHARS].to_string()
}

/// Transport error (closed code only; see [`TransportError`]).
pub type BigQueryTransportError = TransportError;
type TResult<T> = std::result::Result<T, TransportError>;

/// BigQuery write disposition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WriteDisposition {
    /// Replace table contents.
    WriteTruncate,
    /// Append rows.
    WriteAppend,
}

impl WriteDisposition {
    /// BigQuery API spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            WriteDisposition::WriteTruncate => "WRITE_TRUNCATE",
            WriteDisposition::WriteAppend => "WRITE_APPEND",
        }
    }
}

/// Terminal state of a BigQuery job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum BigQueryJobOutcome {
    /// The job completed and its effect is committed.
    Succeeded,
    /// The job failed; it had no effect.
    Failed,
}

/// Which step of the plan a job belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BigQueryJobPhase {
    /// Load of a staged Parquet file into a staging table.
    Load,
    /// Copy of a staging table onto its final table (the per-table commit).
    Copy,
}

impl BigQueryJobPhase {
    /// Stable spelling used in job ids.
    pub fn as_str(self) -> &'static str {
        match self {
            BigQueryJobPhase::Load => "load",
            BigQueryJobPhase::Copy => "copy",
        }
    }
}

/// The exact table a job wrote to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BigQueryJobTarget {
    /// GCP project.
    pub project: String,
    /// Dataset location.
    pub location: String,
    /// Dataset.
    pub dataset: String,
    /// Destination table (the staging table for loads, the final table for copies; empty
    /// for the publish-level record).
    pub table: String,
}

/// Publish journal entry submitted with every job (real adapters persist it as job labels).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BigQueryJobJournal {
    /// Publish / idempotency id.
    pub publish_id: String,
    /// Request fingerprint ([`crate::request_fingerprint`]).
    pub fingerprint: String,
    /// Generation of the staging table the job read (copy) or wrote (load).
    pub stage_generation: u64,
    /// Rows this job commits for the table.
    pub committed_rows: u64,
    /// SHA-256 of the staged Parquet source.
    pub content_sha256: String,
    /// Size of the staged Parquet source.
    pub source_bytes: u64,
}

/// A job as the transport's job history reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BigQueryJobRecord {
    /// Terminal state.
    pub outcome: BigQueryJobOutcome,
    /// Exact destination the job was submitted against.
    pub target: BigQueryJobTarget,
    /// Journal entry submitted with the job.
    pub journal: BigQueryJobJournal,
}

/// One deterministic load job (into a run-scoped staging table).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BigQueryLoadJob {
    /// Deterministic job id ([`BigQueryDestination::job_id`]).
    pub job_id: String,
    /// GCP project.
    pub project: String,
    /// Dataset location.
    pub location: String,
    /// Dataset.
    pub dataset: String,
    /// Destination (staging) table.
    pub table: String,
    /// The load must only run if the staging table's live generation equals this.
    pub target_generation: u64,
    /// Staged Parquet source (`file://` URI of a local file).
    pub source_uri: String,
    /// Always `PARQUET`.
    pub source_format: &'static str,
    /// Disposition.
    pub write_disposition: WriteDisposition,
    /// Always `CREATE_NEVER` (staging tables are created create-only beforehand).
    pub create_disposition: &'static str,
    /// Rows in the source file.
    pub expected_rows: u64,
    /// SHA-256 of the source file.
    pub source_sha256: String,
    /// Source file size.
    pub source_bytes: u64,
    /// Journal entry to persist with the job.
    pub journal: BigQueryJobJournal,
}

/// One deterministic final copy job (the per-table commit).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BigQueryCopyJob {
    /// Deterministic job id ([`BigQueryDestination::job_id`]).
    pub job_id: String,
    /// GCP project.
    pub project: String,
    /// Dataset location.
    pub location: String,
    /// Dataset.
    pub dataset: String,
    /// Staging table.
    pub source_table: String,
    /// The copy must only run if the staging table's live generation equals this.
    pub source_generation: u64,
    /// Final table.
    pub destination_table: String,
    /// Disposition.
    pub write_disposition: WriteDisposition,
    /// Journal entry to persist with the job.
    pub journal: BigQueryJobJournal,
}

/// Minimal BigQuery client surface used by [`BigQueryDestination`]. Implementations map
/// API errors through [`TransportError::from_driver`] / [`TransportError::with_code`]
/// (never carrying response text), must submit jobs under the given job ids (BigQuery
/// refuses a duplicate job id, which is what makes retries idempotent) and must persist
/// each job's target and [`BigQueryJobJournal`] so [`Self::job`] can return them.
///
/// A table *generation* is a value BigQuery assigns afresh every time a table is created
/// (e.g. its `creationTime` plus table id). Loads, copies and deletes are conditional on
/// it and fail with [`TransportErrorCode::ConstraintViolation`] on a mismatch, leaving the
/// live table untouched.
pub trait BigQueryTransport: Send {
    /// Create the dataset if it does not exist.
    fn ensure_dataset(&mut self, project: &str, location: &str, dataset: &str) -> TResult<()>;
    /// Run a standard SQL DDL job and wait for successful completion.
    fn run_ddl_query(&mut self, project: &str, location: &str, sql: &str) -> TResult<()>;
    /// The job recorded under `job_id`, or `None` when no such job exists.
    fn job(
        &mut self,
        project: &str,
        location: &str,
        job_id: &str,
    ) -> TResult<Option<BigQueryJobRecord>>;
    /// Create-only registration of the publish-level record under `record_id`
    /// ([`BigQueryDestination::publish_record_id`]); it must be returned by [`Self::job`]
    /// afterwards. Fails with `ConstraintViolation`, writing nothing, when any job or record
    /// already exists under that id (real adapters submit a no-op job under the id with the
    /// journal as labels, so BigQuery's duplicate job id refusal makes this atomic).
    fn register_publish(
        &mut self,
        project: &str,
        location: &str,
        record_id: &str,
        record: &BigQueryJobRecord,
    ) -> TResult<()>;
    /// Create an empty table, failing with `ConstraintViolation` if any table of that name
    /// exists. Returns the new table's generation.
    fn create_table(&mut self, project: &str, dataset: &str, table: &str) -> TResult<u64>;
    /// Generation of the live table, or `None` when it does not exist.
    fn table_generation(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
    ) -> TResult<Option<u64>>;
    /// Run a load job from `local_file` (conditional on `job.target_generation`); returns
    /// the job's output row count.
    fn run_load_job(&mut self, job: &BigQueryLoadJob, local_file: &Path) -> TResult<u64>;
    /// Run a copy job (conditional on `job.source_generation`).
    fn run_copy_job(&mut self, job: &BigQueryCopyJob) -> TResult<()>;
    /// Delete a table only if its live generation is `generation`; absent tables are `Ok`.
    fn delete_table(
        &mut self,
        project: &str,
        dataset: &str,
        table: &str,
        generation: u64,
    ) -> TResult<()>;
    /// Row count of a table.
    fn table_row_count(&mut self, project: &str, dataset: &str, table: &str) -> TResult<u64>;
}

/// How the credential was supplied (never its contents).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialSource {
    /// Inline JSON in the environment variable.
    InlineJson,
    /// Path to a regular JSON key file.
    KeyFile,
}

/// BigQuery destination.
pub struct BigQueryDestination {
    project: String,
    location: String,
    credential_env: String,
    credential: Option<String>,
    staging_root: Option<PathBuf>,
    transport: Option<Box<dyn BigQueryTransport>>,
    last_verification: Option<PostPublishVerification>,
}

impl std::fmt::Debug for BigQueryDestination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BigQueryDestination")
            .field("project", &self.project)
            .field("location", &self.location)
            .field("credential_env", &self.credential_env)
            .field(
                "credential",
                &self
                    .credential
                    .as_ref()
                    .map(|_| archway_data_core::REDACTED),
            )
            .field("transport", &self.transport.is_some())
            .finish()
    }
}

/// GCP project id: 6–30 chars, lowercase letter first, `[a-z0-9-]`, no trailing hyphen.
pub fn is_valid_project_id(project: &str) -> bool {
    let b = project.as_bytes();
    (6..=30).contains(&b.len())
        && b[0].is_ascii_lowercase()
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        && b[b.len() - 1] != b'-'
}

/// BigQuery locations this destination accepts.
pub const BIGQUERY_LOCATIONS: &[&str] = &[
    "US",
    "EU",
    "us-central1",
    "us-east1",
    "us-east4",
    "us-east5",
    "us-south1",
    "us-west1",
    "us-west2",
    "us-west3",
    "us-west4",
    "northamerica-northeast1",
    "northamerica-northeast2",
    "southamerica-east1",
    "southamerica-west1",
    "europe-west1",
    "europe-west2",
    "europe-west3",
    "europe-west4",
    "europe-west6",
    "europe-west8",
    "europe-west9",
    "europe-west10",
    "europe-west12",
    "europe-north1",
    "europe-central2",
    "europe-southwest1",
    "asia-south1",
    "asia-south2",
    "asia-southeast1",
    "asia-southeast2",
    "asia-east1",
    "asia-east2",
    "asia-northeast1",
    "asia-northeast2",
    "asia-northeast3",
    "australia-southeast1",
    "australia-southeast2",
    "me-central1",
    "me-central2",
    "me-west1",
    "africa-south1",
];

/// BigQuery location: one of [`BIGQUERY_LOCATIONS`] (the `US` / `EU` multi-regions are
/// also accepted in lowercase, as BigQuery does).
pub fn is_valid_location(location: &str) -> bool {
    matches!(location, "us" | "eu") || BIGQUERY_LOCATIONS.contains(&location)
}

fn required_fields(kind: &str) -> Option<&'static [&'static str]> {
    Some(match kind {
        "service_account" => &["project_id", "client_email", "private_key"],
        "authorized_user" => &["client_id", "client_secret", "refresh_token"],
        "external_account" => &["audience", "subject_token_type", "token_url"],
        "impersonated_service_account" => &["service_account_impersonation_url"],
        _ => return None,
    })
}

/// Labels accepted in a PEM private-key envelope.
const PEM_PRIVATE_KEY_LABELS: &[&str] = &[
    "PRIVATE KEY",
    "RSA PRIVATE KEY",
    "EC PRIVATE KEY",
    "ENCRYPTED PRIVATE KEY",
];

/// Strict RFC 4648 base64 (standard alphabet, padded): the length is a multiple of 4, at
/// most two `=` and only at the very end, and the unused bits of the last symbol are zero.
fn decode_base64_strict(text: &[u8]) -> Option<Vec<u8>> {
    if text.is_empty() || !text.len().is_multiple_of(4) {
        return None;
    }
    let pad = text.iter().rev().take_while(|&&c| c == b'=').count();
    if pad > 2 {
        return None;
    }
    let symbol = |c: u8| -> Option<u32> {
        Some(u32::from(match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        }))
    };
    let data = &text[..text.len() - pad];
    let mut out = Vec::with_capacity(data.len() / 4 * 3 + 2);
    let (mut acc, mut bits) = (0u32, 0u32);
    for &c in data {
        acc = (acc << 6) | symbol(c)?;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((acc >> bits) & 0xff) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    (acc == 0).then_some(out)
}

/// PEM private key: an exact `-----BEGIN <LABEL>-----` first line (label from
/// [`PEM_PRIVATE_KEY_LABELS`]), the exact matching `-----END <LABEL>-----` last line, and a
/// strict RFC 4648 base64 body (no further `-----` lines) decoding to at least
/// [`MIN_PEM_DER_BYTES`] bytes.
fn is_pem_private_key(key: &str) -> bool {
    let ascii_trim = |l: &str| {
        l.trim_matches(|c: char| c.is_ascii_whitespace())
            .to_string()
    };
    let lines: Vec<String> = ascii_trim(key)
        .lines()
        .map(ascii_trim)
        .filter(|l| !l.is_empty())
        .collect();
    let [first, body @ .., last] = lines.as_slice() else {
        return false;
    };
    let Some(label) = first
        .strip_prefix("-----BEGIN ")
        .and_then(|rest| rest.strip_suffix("-----"))
    else {
        return false;
    };
    if !PEM_PRIVATE_KEY_LABELS.contains(&label)
        || *last != format!("-----END {label}-----")
        || body.iter().any(|l| l.contains("-----"))
    {
        return false;
    }
    let encoded: Vec<u8> = body
        .iter()
        .flat_map(|l| l.bytes())
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    decode_base64_strict(&encoded).is_some_and(|der| der.len() >= MIN_PEM_DER_BYTES)
}

fn is_email(email: &str) -> bool {
    let Some((local, domain)) = email.split_once('@') else {
        return false;
    };
    !local.is_empty()
        && domain.contains('.')
        && !domain.starts_with('.')
        && !domain.ends_with('.')
        && !domain.contains('@')
        && email.chars().all(|c| c.is_ascii_graphic())
}

/// DNS hostname or dotted IPv4: non-empty `[A-Za-z0-9-]` labels of at most 63 bytes, none
/// starting or ending with `-` (so no empty, leading or trailing `.` either).
fn is_hostname(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

/// Explicit port: non-empty ASCII digits in `1..=65535`.
fn is_port(port: &str) -> bool {
    !port.is_empty()
        && port.bytes().all(|b| b.is_ascii_digit())
        && port.parse::<u16>().is_ok_and(|p| p >= 1)
}

/// `https://` URL whose authority (before `/`, `?` or `#`) has no userinfo and is a
/// hostname / IPv4 address or a bracketed IPv6 address, with an optional valid port.
fn is_https_url(url: &str) -> bool {
    if !url.chars().all(|c| c.is_ascii_graphic()) {
        return false;
    }
    let Some(rest) = url.strip_prefix("https://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.contains('@') {
        return false;
    }
    let port = if let Some(bracketed) = authority.strip_prefix('[') {
        let Some((ip, tail)) = bracketed.split_once(']') else {
            return false;
        };
        if Ipv6Addr::from_str(ip).is_err() {
            return false;
        }
        match tail {
            "" => None,
            _ => match tail.strip_prefix(':') {
                Some(port) => Some(port),
                None => return false,
            },
        }
    } else {
        let mut parts = authority.split(':');
        let host = parts.next().unwrap_or("");
        let port = parts.next();
        if parts.next().is_some() || !is_hostname(host) {
            return false;
        }
        port
    };
    port.is_none_or(is_port)
}

/// Validate one credential object; the error is a fixed diagnostic (never a value).
fn check_credential_value(value: &Value, depth: usize) -> std::result::Result<(), String> {
    let unrecognised = || "is not a recognised Google credential JSON object".to_string();
    if depth > MAX_CREDENTIAL_DEPTH {
        return Err("nests source_credentials too deeply".into());
    }
    let obj = value.as_object().ok_or_else(unrecognised)?;
    let kind = obj.get("type").and_then(Value::as_str).unwrap_or("");
    let fields = required_fields(kind).ok_or_else(unrecognised)?;
    let field = |f: &str| {
        obj.get(f)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    for f in fields {
        if field(f).is_none() {
            return Err(format!("of type {kind} lacks required field {f}"));
        }
    }
    let check = |ok: bool, f: &str| {
        if ok {
            Ok(())
        } else {
            Err(format!("of type {kind} has a malformed {f}"))
        }
    };
    let text = |f: &str| field(f).unwrap_or("");
    match kind {
        "service_account" => {
            check(is_pem_private_key(text("private_key")), "private_key")?;
            check(is_email(text("client_email")), "client_email")?;
        }
        "external_account" => check(is_https_url(text("token_url")), "token_url")?,
        "impersonated_service_account" => {
            check(
                is_https_url(text("service_account_impersonation_url")),
                "service_account_impersonation_url",
            )?;
            let source = obj
                .get("source_credentials")
                .filter(|v| v.is_object())
                .ok_or_else(|| format!("of type {kind} lacks required field source_credentials"))?;
            check_credential_value(source, depth + 1)
                .map_err(|why| format!("has source_credentials that {why}"))?;
        }
        _ => {}
    }
    Ok(())
}

fn check_key_json(env_name: &str, bytes: &[u8]) -> Result<()> {
    let bad =
        |why: &str| DestinationError::InvalidConfig(format!("credential in {env_name} {why}"));
    if bytes.len() > MAX_CREDENTIAL_BYTES {
        return Err(bad("exceeds 256 KiB"));
    }
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|_| bad("is not a recognised Google credential JSON object"))?;
    check_credential_value(&value, 0).map_err(|why| bad(&why))
}

/// Secret values inside credential JSON (key material and each of its lines), including
/// nested `source_credentials`.
pub(crate) fn credential_field_secrets(bytes: &[u8]) -> Vec<String> {
    fn collect(value: &Value, depth: usize, out: &mut BTreeSet<String>) {
        if depth > MAX_CREDENTIAL_DEPTH {
            return;
        }
        for k in [
            "private_key",
            "private_key_id",
            "client_secret",
            "refresh_token",
        ] {
            if let Some(v) = value.get(k).and_then(Value::as_str) {
                out.extend(secret_variants(v));
                for line in v.lines().map(str::trim).filter(|l| l.len() >= 8) {
                    out.extend(secret_variants(line));
                }
            }
        }
        if let Some(source) = value.get("source_credentials") {
            collect(source, depth + 1, out);
        }
    }
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return Vec::new();
    };
    let mut out = BTreeSet::new();
    collect(&value, 0, &mut out);
    out.into_iter().collect()
}

/// Where the publish stands with one table's staging table.
enum Stage {
    /// No table under the staging name.
    Absent,
    /// A staging table this publish created (its generation is in our load journal).
    Owned { generation: u64, loaded: bool },
}

struct TableRun<'a> {
    file: &'a ExportedFile,
    stage: String,
    /// Journal of the succeeded copy when this publish already committed the table.
    committed: Option<BigQueryJobJournal>,
    next_copy_attempt: u32,
    next_load_attempt: u32,
    /// Stage generations this publish's load jobs targeted, with whether the load succeeded.
    loads: Vec<(u64, bool)>,
}

impl TableRun<'_> {
    fn journal(&self, publish_id: &str, fingerprint: &str, generation: u64) -> BigQueryJobJournal {
        BigQueryJobJournal {
            publish_id: publish_id.to_string(),
            fingerprint: fingerprint.to_string(),
            stage_generation: generation,
            committed_rows: self.file.rows,
            content_sha256: self.file.sha256.clone(),
            source_bytes: self.file.bytes,
        }
    }
}

/// Everything that pins one publish to its targets.
struct Plan<'a> {
    project: &'a str,
    location: &'a str,
    dataset: &'a str,
    publish_id: &'a str,
    fingerprint: &'a str,
}

impl Plan<'_> {
    fn finish(
        &self,
        transport: &mut dyn BigQueryTransport,
        req: &DestinationPublishRequest,
        mut receipt: DestinationPublishReceipt,
        runs: &[TableRun<'_>],
        started: Instant,
    ) -> Result<DestinationPublishReceipt> {
        if let Some(views) = req.compat_views_plan() {
            transport
                .ensure_dataset(self.project, self.location, &views.view_schema)
                .map_err(tx_err("ensure_view_dataset"))?;
            for sql in views.statements() {
                transport
                    .run_ddl_query(self.project, self.location, sql)
                    .map_err(tx_err("apply_compat_views"))?;
            }
            receipt.compat_views_applied = views.view_count;
        }
        for run in runs {
            let Some(journal) = &run.committed else {
                continue;
            };
            if receipt.replayed {
                receipt
                    .table_outcomes
                    .insert(run.file.table.clone(), "already_committed".into());
            }
            receipt.tables_published.push(run.file.table.clone());
            receipt.rows_exported += journal.committed_rows;
            receipt.bytes_written += journal.source_bytes;
            receipt.checksums.insert(
                format!("{}.{}", self.dataset, run.file.table),
                journal.content_sha256.clone(),
            );
        }
        receipt.wall_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(receipt)
    }

    fn job_id(&self, table: &str, phase: BigQueryJobPhase, attempt: u32) -> String {
        BigQueryDestination::job_id(
            self.project,
            self.location,
            self.dataset,
            table,
            self.publish_id,
            phase,
            attempt,
        )
    }

    fn target(&self, table: &str) -> BigQueryJobTarget {
        BigQueryJobTarget {
            project: self.project.to_string(),
            location: self.location.to_string(),
            dataset: self.dataset.to_string(),
            table: table.to_string(),
        }
    }

    /// Fail closed unless `record` is this publish's publish-level record: same scope, same
    /// publish id and the same request fingerprint.
    fn verify_publish_record(&self, record: &BigQueryJobRecord) -> Result<()> {
        if record.target != self.target("") {
            return Err(DestinationError::InvalidConfig(format!(
                "publish record for dataset {} names a different destination; refusing to treat it as this publish",
                self.dataset
            )));
        }
        if record.outcome != BigQueryJobOutcome::Succeeded
            || record.journal.publish_id != self.publish_id
            || record.journal.fingerprint != self.fingerprint
        {
            return Err(DestinationError::InvalidConfig(format!(
                "publish_id {} was already used for a different request (dataset {}: write mode, tables, schema or source content changed); refusing to write. Use a new publish_id",
                self.publish_id, self.dataset
            )));
        }
        Ok(())
    }

    /// Every recorded attempt of `phase` for `table` (whose jobs target `target_table`),
    /// stopping after the first success, and the next free attempt number. Fails closed on
    /// a record for another target or another request.
    fn history(
        &self,
        transport: &mut dyn BigQueryTransport,
        table: &str,
        target_table: &str,
        phase: BigQueryJobPhase,
    ) -> Result<(Vec<BigQueryJobRecord>, u32)> {
        let expected = self.target(target_table);
        let mut records = Vec::new();
        for attempt in 0..MAX_ATTEMPTS {
            let id = self.job_id(table, phase, attempt);
            let Some(record) = transport
                .job(self.project, self.location, &id)
                .map_err(tx_err("job_lookup"))?
            else {
                return Ok((records, attempt));
            };
            if record.target != expected {
                return Err(DestinationError::InvalidConfig(format!(
                    "job history for {}.{table} names a different destination; refusing to treat it as this publish",
                    self.dataset
                )));
            }
            if record.journal.publish_id != self.publish_id
                || record.journal.fingerprint != self.fingerprint
            {
                return Err(DestinationError::InvalidConfig(format!(
                    "publish_id {} was already used for a different request (table {table}: write mode, tables, schema or source content changed); refusing to write. Use a new publish_id",
                    self.publish_id
                )));
            }
            let succeeded = record.outcome == BigQueryJobOutcome::Succeeded;
            records.push(record);
            if succeeded && phase == BigQueryJobPhase::Copy {
                return Ok((records, attempt + 1));
            }
        }
        Err(DestinationError::Unsupported(format!(
            "table {table}: too many {} attempts for this publish_id",
            phase.as_str()
        )))
    }
}

/// BigQuery publishes tables to a dataset named after the connector.
pub fn target_dataset(connector_name: &str) -> Result<String> {
    require_identifier("connector_name", connector_name)?;
    Ok(connector_name.to_owned())
}

impl BigQueryDestination {
    /// Build from a manifest `bigquery` destination, the scoped environment and an
    /// optional transport (without one the backend is `PreflightOnly`).
    pub fn from_spec(
        spec: &DestinationSpec,
        env: &BTreeMap<String, String>,
        transport: Option<Box<dyn BigQueryTransport>>,
    ) -> Result<Self> {
        let DestinationSpec::BigQuery {
            project,
            location,
            credential_env,
        } = spec
        else {
            return Err(DestinationError::InvalidConfig(format!(
                "expected a bigquery destination, got {}",
                spec.kind()
            )));
        };
        Ok(BigQueryDestination {
            project: project.clone(),
            location: location.clone(),
            credential_env: credential_env.clone(),
            credential: env.get(credential_env).cloned(),
            staging_root: None,
            transport,
            last_verification: None,
        })
    }

    /// Stage Parquet files under `root` (default: the system temp directory).
    #[must_use]
    pub fn with_staging_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.staging_root = Some(root.into());
        self
    }

    fn credential_bytes(&self) -> Option<Vec<u8>> {
        let raw = self.credential.as_deref()?.trim();
        if raw.starts_with('{') {
            Some(raw.as_bytes().to_vec())
        } else {
            read_regular_file_bounded(Path::new(raw), MAX_CREDENTIAL_BYTES).ok()
        }
    }

    /// Secret strings to scrub from anything this destination surfaces: the raw env value
    /// and the key material inside inline or file-backed credential JSON.
    pub fn secrets(&self) -> Vec<String> {
        let mut out: BTreeSet<String> = self
            .credential
            .as_deref()
            .map(secret_variants)
            .unwrap_or_default();
        if let Some(bytes) = self.credential_bytes() {
            out.extend(credential_field_secrets(&bytes));
        }
        out.into_iter().collect()
    }

    /// Validate the credential and report how it was supplied.
    pub fn check_credential(&self) -> Result<CredentialSource> {
        let mut env = BTreeMap::new();
        if let Some(c) = &self.credential {
            env.insert(self.credential_env.clone(), c.clone());
        }
        let value = require_env(&env, &self.credential_env)?.trim();
        if value.starts_with('{') {
            check_key_json(&self.credential_env, value.as_bytes())?;
            return Ok(CredentialSource::InlineJson);
        }
        let path = Path::new(value);
        if !path.is_absolute() {
            return Err(DestinationError::InvalidConfig(format!(
                "{} must hold inline credential JSON or an absolute key file path",
                self.credential_env
            )));
        }
        let refused = |e: archway_data_core::CoreError| match e {
            archway_data_core::CoreError::Symlink(_) => DestinationError::InvalidConfig(format!(
                "credential key file named by {} must not be (or traverse) a symlink",
                self.credential_env
            )),
            _ => DestinationError::InvalidConfig(format!(
                "credential key file named by {} must be a readable regular file of at most {MAX_CREDENTIAL_BYTES} bytes",
                self.credential_env
            )),
        };
        refuse_symlink_components(path).map_err(refused)?;
        let bytes = read_regular_file_bounded(path, MAX_CREDENTIAL_BYTES).map_err(refused)?;
        check_key_json(&self.credential_env, &bytes)?;
        Ok(CredentialSource::KeyFile)
    }

    /// Run-scoped staging table name for `table` in publish `publish_id`.
    pub fn staging_table(table: &str, publish_id: &str) -> Result<String> {
        require_identifier("table name", table)?;
        let stage = format!("{table}{STAGE_INFIX}{}", publish_token(publish_id));
        if stage.len() > MAX_NAME_BYTES {
            return Err(DestinationError::InvalidConfig(format!(
                "staging table for {table} exceeds BigQuery's {MAX_NAME_BYTES}-byte limit"
            )));
        }
        Ok(stage)
    }

    /// Deterministic job id: `archway_<phase>_<attempt>_<40 hex>`, the hex being a SHA-256
    /// prefix over a canonical JSON array of every component, so distinct targets (e.g.
    /// `a_b.orders` and `a.b_orders`) can never share a job id. Always within BigQuery's
    /// `[A-Za-z0-9_-]{1,1024}` job id rules.
    pub fn job_id(
        project: &str,
        location: &str,
        dataset: &str,
        table: &str,
        publish_id: &str,
        phase: BigQueryJobPhase,
        attempt: u32,
    ) -> String {
        let doc = serde_json::json!([
            "archway.bigquery-job/1",
            project,
            location,
            dataset,
            table,
            publish_id,
            phase.as_str(),
            attempt
        ]);
        format!("archway_{}_{attempt}_{}", phase.as_str(), job_hash(&doc))
    }

    /// Deterministic id of the publish-level record scoped to exactly
    /// `(project, location, dataset, publish_id)`: `archway_publish_manifest_0_<40 hex>` over
    /// the same canonical JSON array as [`Self::job_id`] with a `null` table and phase
    /// `publish_manifest`, so it can never equal a per-table job id.
    pub fn publish_record_id(
        project: &str,
        location: &str,
        dataset: &str,
        publish_id: &str,
    ) -> String {
        let doc = serde_json::json!([
            "archway.bigquery-job/1",
            project,
            location,
            dataset,
            Value::Null,
            publish_id,
            PUBLISH_RECORD_PHASE,
            0
        ]);
        format!("archway_{PUBLISH_RECORD_PHASE}_0_{}", job_hash(&doc))
    }

    fn publish_inner(
        &mut self,
        req: &DestinationPublishRequest,
        progress: &mut PublishProgress,
    ) -> Result<DestinationPublishReceipt> {
        let started = Instant::now();
        let dataset = target_dataset(&req.connector_name)?;
        let pinned = req.pin_source()?;
        let tables = inspect_source(pinned.path(), &req.source_schema, req.tables.as_deref())?;
        let staging_root = match &self.staging_root {
            Some(root) => root.clone(),
            None => crate::util::canonical_temp_root()?,
        };
        refuse_symlink_components(&staging_root)?;
        let staging = tempfile::Builder::new()
            .prefix(".archway-bq-staging-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(&staging_root)
            .map_err(|e| io_err("cannot create staging directory", &e))?;
        let export_plan: Vec<_> = tables.iter().map(ExportPlan::plain).collect();
        let exported = export_parquet(
            pinned.path(),
            &req.source_schema,
            &export_plan,
            staging.path(),
        )?;
        let fingerprint_tables = exported
            .iter()
            .map(|file| {
                let table = tables
                    .iter()
                    .find(|t| t.name == file.table)
                    .ok_or_else(|| {
                        DestinationError::Parity(format!(
                            "exported table {} is missing from the source",
                            file.table
                        ))
                    })?;
                Ok(FingerprintTable {
                    name: &file.table,
                    columns: &table.columns,
                    row_count: file.rows,
                    content_sha256: &file.sha256,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let fingerprint = request_fingerprint(req.write_mode, &fingerprint_tables);
        let mut runs = exported
            .iter()
            .map(|file| {
                Ok(TableRun {
                    file,
                    stage: Self::staging_table(&file.table, &req.publish_id)?,
                    committed: None,
                    next_copy_attempt: 0,
                    next_load_attempt: 0,
                    loads: Vec::new(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        progress.plan(runs.iter().map(|r| r.file.table.as_str()));
        let finals: BTreeSet<&str> = runs.iter().map(|r| r.file.table.as_str()).collect();
        if let Some(r) = runs.iter().find(|r| finals.contains(r.stage.as_str())) {
            return Err(DestinationError::InvalidConfig(format!(
                "staging table {} collides with a table in the batch",
                r.stage
            )));
        }
        let disposition = match req.write_mode {
            WriteMode::Replace => WriteDisposition::WriteTruncate,
            WriteMode::Append => WriteDisposition::WriteAppend,
        };
        let (project, location) = (self.project.clone(), self.location.clone());
        let plan = Plan {
            project: &project,
            location: &location,
            dataset: &dataset,
            publish_id: &req.publish_id,
            fingerprint: &fingerprint,
        };
        let transport = self
            .transport
            .as_deref_mut()
            .ok_or_else(|| DestinationError::TransportUnavailable("bigquery".into()))?;

        // Publish-level record: the fingerprint is locked per (project, location, dataset,
        // publish_id), so a later request with any other table set, write mode or content
        // fails closed even when it shares no per-table job with the first one.
        let record_id = Self::publish_record_id(&project, &location, &dataset, &req.publish_id);
        let registered = match transport
            .job(&project, &location, &record_id)
            .map_err(tx_err("job_lookup"))?
        {
            Some(record) => {
                plan.verify_publish_record(&record)?;
                true
            }
            None => false,
        };

        // Journal: target + fingerprint verification, committed tables, owned stage
        // generations. Read-only; any mismatch fails closed before the first write.
        for run in &mut runs {
            let table = run.file.table.clone();
            let (copies, next) = plan.history(transport, &table, &table, BigQueryJobPhase::Copy)?;
            run.next_copy_attempt = next;
            run.committed = copies
                .into_iter()
                .find(|r| r.outcome == BigQueryJobOutcome::Succeeded)
                .map(|r| r.journal);
            if run.committed.is_some() {
                progress.visible(&table);
            }
            if run.committed.is_none() {
                let (loads, next) =
                    plan.history(transport, &table, &run.stage, BigQueryJobPhase::Load)?;
                run.next_load_attempt = next;
                run.loads = loads
                    .iter()
                    .map(|r| {
                        (
                            r.journal.stage_generation,
                            r.outcome == BigQueryJobOutcome::Succeeded,
                        )
                    })
                    .collect();
            }
        }

        // Lock the fingerprint for this publish_id before any stage table or job exists, so
        // even a publish that fails midway cannot be resumed with a different request.
        if !registered {
            let record = BigQueryJobRecord {
                outcome: BigQueryJobOutcome::Succeeded,
                target: plan.target(""),
                journal: BigQueryJobJournal {
                    publish_id: req.publish_id.clone(),
                    fingerprint: fingerprint.clone(),
                    stage_generation: 0,
                    committed_rows: runs.iter().map(|r| r.file.rows).sum(),
                    content_sha256: fingerprint.clone(),
                    source_bytes: runs.iter().map(|r| r.file.bytes).sum(),
                },
            };
            if let Err(e) = transport.register_publish(&project, &location, &record_id, &record) {
                // A concurrent publish registered first: accept it only if it is this request.
                let raced = match e.code {
                    TransportErrorCode::ConstraintViolation => transport
                        .job(&project, &location, &record_id)
                        .map_err(tx_err("job_lookup"))?,
                    _ => None,
                };
                match raced {
                    Some(existing) => plan.verify_publish_record(&existing)?,
                    None => return Err(tx_err("register_publish")(e)),
                }
            }
        }

        let mut receipt =
            DestinationPublishReceipt::new("bigquery", req, format!("bq-{}", req.publish_id));
        if runs.iter().all(|r| r.committed.is_some()) {
            receipt.replayed = true;
            progress.views_pending_if(req.compat_views_plan().is_some());
            return plan.finish(transport, req, receipt, &runs, started);
        }

        transport
            .ensure_dataset(&project, &location, &dataset)
            .map_err(tx_err("ensure_dataset"))?;
        let mut stages = Vec::with_capacity(runs.len());
        for run in runs.iter().filter(|r| r.committed.is_none()) {
            let live = transport
                .table_generation(&project, &dataset, &run.stage)
                .map_err(tx_err("table_generation"))?;
            stages.push(match live {
                None => Stage::Absent,
                Some(g) => match run.loads.iter().find(|(lg, _)| *lg == g) {
                    Some(&(generation, succeeded)) => Stage::Owned {
                        generation,
                        loaded: succeeded
                            && transport
                                .table_row_count(&project, &dataset, &run.stage)
                                .map_err(tx_err("row_count"))?
                                == run.file.rows,
                    },
                    None => return Err(foreign_stage(&run.stage)),
                },
            });
        }

        // Staging tables this publish verifiably owns: (name, generation).
        let mut owned: Vec<(String, u64)> = Vec::new();
        let loaded = (|| -> Result<()> {
            for (run, stage) in runs
                .iter_mut()
                .filter(|r| r.committed.is_none())
                .zip(stages)
            {
                let generation = match stage {
                    Stage::Owned {
                        generation,
                        loaded: true,
                    } => {
                        owned.push((run.stage.clone(), generation));
                        continue;
                    }
                    Stage::Owned { generation, .. } => generation,
                    Stage::Absent => transport
                        .create_table(&project, &dataset, &run.stage)
                        .map_err(|e| match e.code {
                            TransportErrorCode::ConstraintViolation => foreign_stage(&run.stage),
                            _ => tx_err("create_stage")(e),
                        })?,
                };
                owned.push((run.stage.clone(), generation));
                if run.next_load_attempt >= MAX_ATTEMPTS {
                    return Err(DestinationError::Unsupported(format!(
                        "table {}: too many load attempts for this publish_id",
                        run.file.table
                    )));
                }
                let job = BigQueryLoadJob {
                    job_id: plan.job_id(
                        &run.file.table,
                        BigQueryJobPhase::Load,
                        run.next_load_attempt,
                    ),
                    project: project.clone(),
                    location: location.clone(),
                    dataset: dataset.clone(),
                    table: run.stage.clone(),
                    target_generation: generation,
                    source_uri: crate::util::file_uri(&run.file.path),
                    source_format: "PARQUET",
                    write_disposition: WriteDisposition::WriteTruncate,
                    create_disposition: "CREATE_NEVER",
                    expected_rows: run.file.rows,
                    source_sha256: run.file.sha256.clone(),
                    source_bytes: run.file.bytes,
                    journal: run.journal(&req.publish_id, &fingerprint, generation),
                };
                run.next_load_attempt += 1;
                let rows =
                    transport
                        .run_load_job(&job, &run.file.path)
                        .map_err(|e| match e.code {
                            TransportErrorCode::ConstraintViolation => {
                                owned.retain(|(s, _)| s != &run.stage);
                                foreign_stage(&run.stage)
                            }
                            _ => tx_err("load_job")(e),
                        })?;
                if transport
                    .table_generation(&project, &dataset, &run.stage)
                    .map_err(tx_err("table_generation"))?
                    != Some(generation)
                {
                    owned.retain(|(s, _)| s != &run.stage);
                    return Err(foreign_stage(&run.stage));
                }
                let counted = transport
                    .table_row_count(&project, &dataset, &run.stage)
                    .map_err(tx_err("row_count"))?;
                if rows != run.file.rows || counted != run.file.rows {
                    return Err(DestinationError::Parity(format!(
                        "load of {} reported {rows} rows ({counted} counted), expected {}",
                        run.file.table, run.file.rows
                    )));
                }
            }
            Ok(())
        })();
        if let Err(e) = loaded {
            let _ = cleanup(transport, &project, &dataset, &owned);
            return Err(e);
        }

        // Commit phase: one deterministic, generation-conditional copy job per table.
        for run in runs.iter().filter(|r| r.committed.is_some()) {
            receipt
                .table_outcomes
                .insert(run.file.table.clone(), "already_committed".into());
            receipt.warnings.push(format!(
                "table {} was already committed by this publish_id; skipped",
                run.file.table
            ));
        }
        for run in runs.iter_mut().filter(|r| r.committed.is_none()) {
            let Some(&(_, generation)) = owned.iter().find(|(s, _)| *s == run.stage) else {
                return Err(foreign_stage(&run.stage));
            };
            if run.next_copy_attempt >= MAX_ATTEMPTS {
                let _ = cleanup(transport, &project, &dataset, &owned);
                return Err(DestinationError::Unsupported(format!(
                    "table {}: too many failed copy attempts for this publish_id",
                    run.file.table
                )));
            }
            let journal = run.journal(&req.publish_id, &fingerprint, generation);
            let job = BigQueryCopyJob {
                job_id: plan.job_id(
                    &run.file.table,
                    BigQueryJobPhase::Copy,
                    run.next_copy_attempt,
                ),
                project: project.clone(),
                location: location.clone(),
                dataset: dataset.clone(),
                source_table: run.stage.clone(),
                source_generation: generation,
                destination_table: run.file.table.clone(),
                write_disposition: disposition,
                journal: journal.clone(),
            };
            if let Err(e) = transport.run_copy_job(&job) {
                match transport.job(&project, &location, &job.job_id) {
                    Ok(Some(record))
                        if record.outcome == BigQueryJobOutcome::Succeeded
                            && record.target == plan.target(&run.file.table)
                            && record.journal == job.journal =>
                    {
                        receipt.warnings.push(format!(
                            "copy acknowledgement for table {} was lost; reconciled via job status",
                            run.file.table
                        ));
                    }
                    Ok(_) if e.code == TransportErrorCode::ConstraintViolation => {
                        owned.retain(|(s, _)| s != &run.stage);
                        let _ = cleanup(transport, &project, &dataset, &owned);
                        return Err(foreign_stage(&run.stage));
                    }
                    Ok(_) if e.code != TransportErrorCode::CommitUncertain => {
                        let _ = cleanup(transport, &project, &dataset, &owned);
                        return Err(tx_err("copy_job")(e));
                    }
                    _ => {
                        progress.uncertain(&run.file.table);
                        return Err(DestinationError::CommitUncertain {
                            publish_id: req.publish_id.clone(),
                        });
                    }
                }
            }
            run.committed = Some(journal);
            progress.visible(&run.file.table);
            receipt
                .table_outcomes
                .insert(run.file.table.clone(), "committed".into());
        }

        // Post-commit, best-effort cleanup: failures are warnings, not publish failures.
        let mut warnings = cleanup(transport, &project, &dataset, &owned);
        receipt.warnings.append(&mut warnings);
        progress.views_pending_if(req.compat_views_plan().is_some());
        plan.finish(transport, req, receipt, &runs, started)
    }
}

fn foreign_stage(stage: &str) -> DestinationError {
    DestinationError::InvalidConfig(format!(
        "staging table {stage} already exists and was not created by this publish; refusing to touch it"
    ))
}

/// Generation-conditional delete of owned staging tables; returns warnings.
fn cleanup(
    transport: &mut dyn BigQueryTransport,
    project: &str,
    dataset: &str,
    owned: &[(String, u64)],
) -> Vec<String> {
    owned
        .iter()
        .filter_map(|(stage, generation)| {
            transport
                .delete_table(project, dataset, stage, *generation)
                .err()
                .map(|e| match e.code {
                    TransportErrorCode::ConstraintViolation => format!(
                        "staging table {stage} was replaced by another writer; left untouched"
                    ),
                    code => {
                        format!("staging table {stage} cleanup failed ({code}); delete it manually")
                    }
                })
        })
        .collect()
}

impl DestinationBackend for BigQueryDestination {
    fn kind(&self) -> &'static str {
        "bigquery"
    }

    fn capability(&self) -> DestinationCapability {
        if self.transport.is_some() {
            DestinationCapability::ActiveWithTransport
        } else {
            DestinationCapability::PreflightOnly
        }
    }

    fn preflight(&self) -> Result<()> {
        if !is_valid_project_id(&self.project) {
            return Err(DestinationError::InvalidConfig(
                "destination.project is not a valid GCP project id".into(),
            ));
        }
        if !is_valid_location(&self.location) {
            return Err(DestinationError::InvalidConfig(
                "destination.location is not a supported BigQuery location".into(),
            ));
        }
        self.check_credential()
            .map(|_| ())
            .map_err(|e| e.scrub(&self.secrets()))
    }

    fn publish(
        &mut self,
        request: &DestinationPublishRequest,
    ) -> Result<DestinationPublishReceipt> {
        self.preflight()?;
        request.validate()?;
        if self.transport.is_none() {
            return Err(DestinationError::TransportUnavailable("bigquery".into()));
        }
        let secrets = self.secrets();
        let mut progress = PublishProgress::default();
        let mut result = self.publish_inner(request, &mut progress);
        let mut verification = settle_verification("bigquery", &progress, &mut result);
        verification.scrub(&secrets);
        self.last_verification = Some(verification);
        result.map_err(|e| e.scrub(&secrets))
    }

    fn post_publish_verification(&self) -> Option<PostPublishVerification> {
        self.last_verification.clone()
    }
}

// ---------------------------------------------------------------- in-memory simulator

#[derive(Debug, Clone, Copy)]
struct SimTable {
    rows: u64,
    generation: u64,
}

#[derive(Debug, Default)]
struct BqState {
    datasets: BTreeMap<String, String>,
    ddl_queries: Vec<(String, String, String)>,
    tables: BTreeMap<(String, String), SimTable>,
    next_generation: u64,
    jobs: BTreeMap<String, BigQueryJobRecord>,
    load_jobs: Vec<BigQueryLoadJob>,
    copy_jobs: Vec<BigQueryCopyJob>,
    loads: usize,
    copies: usize,
    fail_on_load: Option<(usize, TransportErrorCode)>,
    fail_on_copy: Option<(usize, TransportErrorCode)>,
    lose_copy_ack: Option<usize>,
    lost_ack_fingerprint: Option<String>,
    fail_deletes: bool,
    foreign_on_create: BTreeMap<(String, String), u64>,
}

impl BqState {
    /// Create (or replace) a table with a fresh generation.
    fn create(&mut self, dataset: &str, table: &str, rows: u64) -> u64 {
        self.next_generation += 1;
        let generation = self.next_generation;
        self.tables.insert(
            (dataset.into(), table.into()),
            SimTable { rows, generation },
        );
        generation
    }

    fn generation(&self, dataset: &str, table: &str) -> Option<u64> {
        self.tables
            .get(&(dataset.into(), table.into()))
            .map(|t| t.generation)
    }

    fn record(
        &mut self,
        job_id: &str,
        outcome: BigQueryJobOutcome,
        target: BigQueryJobTarget,
        journal: &BigQueryJobJournal,
    ) {
        self.jobs.insert(
            job_id.into(),
            BigQueryJobRecord {
                outcome,
                target,
                journal: journal.clone(),
            },
        );
    }
}

/// Offline BigQuery simulator with a job history (duplicate job ids are refused, as in
/// BigQuery) and table generations (every table creation, including
/// [`Self::seed_table`], gets a fresh one; loads, copies and deletes are conditional on
/// it). `run_load_job` verifies the staged file's SHA-256 and size against the job before
/// "loading" `expected_rows`. Clone handles share state.
#[derive(Debug, Clone, Default)]
pub struct InMemoryBigQueryTransport {
    state: Arc<Mutex<BqState>>,
}

impl InMemoryBigQueryTransport {
    /// Fresh empty project.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, BqState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Fail the `n`th (1-based) load job as the API would with `raw_response` (classified,
    /// then discarded); the job is recorded as failed.
    pub fn fail_on_load(&self, n: usize, raw_response: impl Into<String>) {
        let mut s = self.lock();
        s.loads = 0;
        s.fail_on_load = Some((n, TransportError::from_driver(&raw_response.into()).code));
    }

    /// Fail the `n`th (1-based) copy job without applying it (recorded as failed).
    pub fn fail_on_copy(&self, n: usize, raw_response: impl Into<String>) {
        let mut s = self.lock();
        s.copies = 0;
        s.fail_on_copy = Some((n, TransportError::from_driver(&raw_response.into()).code));
    }

    /// Apply the `n`th (1-based) copy job but lose its acknowledgement.
    pub fn lose_copy_ack(&self, n: usize) {
        let mut s = self.lock();
        s.copies = 0;
        s.lose_copy_ack = Some(n);
    }

    /// Apply the `n`th (1-based) copy job and lose its acknowledgement, but leave the job
    /// history reporting `fingerprint` for it (simulates a journal that does not match the
    /// request, e.g. another writer's job under the same id).
    pub fn lose_copy_ack_with_fingerprint(&self, n: usize, fingerprint: impl Into<String>) {
        let mut s = self.lock();
        s.copies = 0;
        s.lose_copy_ack = Some(n);
        s.lost_ack_fingerprint = Some(fingerprint.into());
    }

    /// Make every `delete_table` fail.
    pub fn fail_deletes(&self, fail: bool) {
        self.lock().fail_deletes = fail;
    }

    /// Clear any injected failure.
    pub fn clear_failure(&self) {
        let mut s = self.lock();
        s.fail_on_load = None;
        s.fail_on_copy = None;
        s.lose_copy_ack = None;
        s.lost_ack_fingerprint = None;
        s.fail_deletes = false;
        s.foreign_on_create.clear();
    }

    /// Create (or replace) a table directly with a fresh generation (simulates a table
    /// created by another writer).
    pub fn seed_table(&self, dataset: &str, table: &str, rows: u64) {
        self.lock().create(dataset, table, rows);
    }

    /// Race injection: the next `create_table` of `dataset.table` finds that another
    /// writer has just created it with `rows` rows, and fails as BigQuery would.
    pub fn foreign_table_on_next_create(&self, dataset: &str, table: &str, rows: u64) {
        self.lock()
            .foreign_on_create
            .insert((dataset.into(), table.into()), rows);
    }

    /// Record an arbitrary job (simulates a job history entry written by someone else).
    pub fn seed_job(&self, job_id: &str, record: BigQueryJobRecord) {
        self.lock().jobs.insert(job_id.into(), record);
    }

    /// Tables and their row counts, keyed by `(dataset, table)`.
    pub fn tables(&self) -> BTreeMap<(String, String), u64> {
        self.lock()
            .tables
            .iter()
            .map(|(k, t)| (k.clone(), t.rows))
            .collect()
    }

    /// Live generation of `dataset.table`.
    pub fn generation_of(&self, dataset: &str, table: &str) -> Option<u64> {
        self.lock().generation(dataset, table)
    }

    /// Datasets and their locations.
    pub fn datasets(&self) -> BTreeMap<String, String> {
        self.lock().datasets.clone()
    }

    /// DDL jobs in submission order, as (project, location, SQL).
    pub fn ddl_queries(&self) -> Vec<(String, String, String)> {
        self.lock().ddl_queries.clone()
    }

    /// Successful load jobs so far.
    pub fn jobs(&self) -> Vec<BigQueryLoadJob> {
        self.lock().load_jobs.clone()
    }

    /// Successful copy jobs so far.
    pub fn copy_jobs(&self) -> Vec<BigQueryCopyJob> {
        self.lock().copy_jobs.clone()
    }
}

impl BigQueryTransport for InMemoryBigQueryTransport {
    fn run_ddl_query(&mut self, project: &str, location: &str, sql: &str) -> TResult<()> {
        self.lock()
            .ddl_queries
            .push((project.into(), location.into(), sql.into()));
        Ok(())
    }

    fn ensure_dataset(&mut self, _project: &str, location: &str, dataset: &str) -> TResult<()> {
        let mut s = self.lock();
        match s.datasets.get(dataset) {
            Some(existing) if existing != location => {
                Err(TransportError::new(TransportErrorCode::InvalidResponse))
            }
            _ => {
                s.datasets.insert(dataset.into(), location.into());
                Ok(())
            }
        }
    }

    fn job(
        &mut self,
        _project: &str,
        _location: &str,
        job_id: &str,
    ) -> TResult<Option<BigQueryJobRecord>> {
        Ok(self.lock().jobs.get(job_id).cloned())
    }

    fn register_publish(
        &mut self,
        _project: &str,
        _location: &str,
        record_id: &str,
        record: &BigQueryJobRecord,
    ) -> TResult<()> {
        let mut s = self.lock();
        if s.jobs.contains_key(record_id) {
            return Err(TransportError::new(TransportErrorCode::ConstraintViolation));
        }
        s.jobs.insert(record_id.into(), record.clone());
        Ok(())
    }

    fn create_table(&mut self, _project: &str, dataset: &str, table: &str) -> TResult<u64> {
        let mut s = self.lock();
        if let Some(rows) = s.foreign_on_create.remove(&(dataset.into(), table.into())) {
            s.create(dataset, table, rows);
        }
        if !s.datasets.contains_key(dataset) {
            return Err(TransportError::new(TransportErrorCode::TableNotFound));
        }
        if s.generation(dataset, table).is_some() {
            return Err(TransportError::new(TransportErrorCode::ConstraintViolation));
        }
        Ok(s.create(dataset, table, 0))
    }

    fn table_generation(
        &mut self,
        _project: &str,
        dataset: &str,
        table: &str,
    ) -> TResult<Option<u64>> {
        Ok(self.lock().generation(dataset, table))
    }

    fn run_load_job(&mut self, job: &BigQueryLoadJob, local_file: &Path) -> TResult<u64> {
        let mut s = self.lock();
        if s.jobs.contains_key(&job.job_id) {
            return Err(TransportError::new(TransportErrorCode::ConstraintViolation));
        }
        let target = BigQueryJobTarget {
            project: job.project.clone(),
            location: job.location.clone(),
            dataset: job.dataset.clone(),
            table: job.table.clone(),
        };
        let fail = |s: &mut BqState, code| {
            s.record(
                &job.job_id,
                BigQueryJobOutcome::Failed,
                target.clone(),
                &job.journal,
            );
            Err(TransportError::new(code))
        };
        s.loads += 1;
        if let Some((n, code)) = s.fail_on_load
            && s.loads == n
        {
            return fail(&mut s, code);
        }
        if !s.datasets.contains_key(&job.dataset) {
            return fail(&mut s, TransportErrorCode::TableNotFound);
        }
        match s.generation(&job.dataset, &job.table) {
            None => return fail(&mut s, TransportErrorCode::TableNotFound),
            Some(g) if g != job.target_generation => {
                return fail(&mut s, TransportErrorCode::ConstraintViolation);
            }
            Some(_) => {}
        }
        let (sha, bytes) = sha256_file(local_file)
            .map_err(|_| TransportError::new(TransportErrorCode::IoFailed))?;
        if sha != job.source_sha256 || bytes != job.source_bytes {
            return fail(&mut s, TransportErrorCode::InvalidResponse);
        }
        let key = (job.dataset.clone(), job.table.clone());
        if let Some(t) = s.tables.get_mut(&key) {
            t.rows = match job.write_disposition {
                WriteDisposition::WriteTruncate => job.expected_rows,
                WriteDisposition::WriteAppend => t.rows + job.expected_rows,
            };
        }
        s.record(
            &job.job_id,
            BigQueryJobOutcome::Succeeded,
            target,
            &job.journal,
        );
        s.load_jobs.push(job.clone());
        Ok(job.expected_rows)
    }

    fn run_copy_job(&mut self, job: &BigQueryCopyJob) -> TResult<()> {
        let mut s = self.lock();
        if s.jobs.contains_key(&job.job_id) {
            return Err(TransportError::new(TransportErrorCode::ConstraintViolation));
        }
        let target = BigQueryJobTarget {
            project: job.project.clone(),
            location: job.location.clone(),
            dataset: job.dataset.clone(),
            table: job.destination_table.clone(),
        };
        let fail = |s: &mut BqState, code| {
            s.record(
                &job.job_id,
                BigQueryJobOutcome::Failed,
                target.clone(),
                &job.journal,
            );
            Err(TransportError::new(code))
        };
        s.copies += 1;
        if let Some((n, code)) = s.fail_on_copy
            && s.copies == n
        {
            return fail(&mut s, code);
        }
        let source = s
            .tables
            .get(&(job.dataset.clone(), job.source_table.clone()))
            .copied();
        let rows = match source {
            None => return fail(&mut s, TransportErrorCode::TableNotFound),
            Some(t) if t.generation != job.source_generation => {
                return fail(&mut s, TransportErrorCode::ConstraintViolation);
            }
            Some(t) => t.rows,
        };
        match s
            .tables
            .get_mut(&(job.dataset.clone(), job.destination_table.clone()))
        {
            Some(dest) => {
                dest.rows = match job.write_disposition {
                    WriteDisposition::WriteTruncate => rows,
                    WriteDisposition::WriteAppend => dest.rows + rows,
                };
            }
            None => {
                s.create(&job.dataset, &job.destination_table, rows);
            }
        }
        s.record(
            &job.job_id,
            BigQueryJobOutcome::Succeeded,
            target,
            &job.journal,
        );
        s.copy_jobs.push(job.clone());
        if s.lose_copy_ack == Some(s.copies) {
            if let Some(fingerprint) = s.lost_ack_fingerprint.clone()
                && let Some(record) = s.jobs.get_mut(&job.job_id)
            {
                record.journal.fingerprint = fingerprint;
            }
            return Err(TransportError::new(TransportErrorCode::CommitUncertain));
        }
        Ok(())
    }

    fn delete_table(
        &mut self,
        _project: &str,
        dataset: &str,
        table: &str,
        generation: u64,
    ) -> TResult<()> {
        let mut s = self.lock();
        if s.fail_deletes {
            return Err(TransportError::new(TransportErrorCode::PermissionDenied));
        }
        match s.generation(dataset, table) {
            None => Ok(()),
            Some(g) if g != generation => {
                Err(TransportError::new(TransportErrorCode::ConstraintViolation))
            }
            Some(_) => {
                s.tables.remove(&(dataset.into(), table.into()));
                Ok(())
            }
        }
    }

    fn table_row_count(&mut self, _project: &str, dataset: &str, table: &str) -> TResult<u64> {
        self.lock()
            .tables
            .get(&(dataset.into(), table.into()))
            .map(|t| t.rows)
            .ok_or(TransportError::new(TransportErrorCode::TableNotFound))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PEM_DASH: &str = "-----";
    const BODY: &str =
        "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCSyntheticFakeKeyBodyForUnitTestsOnly0123456789ABCDEFGHIJ";

    fn synthetic_pem(label: &str, body: &str, footer: &str) -> String {
        format!("{PEM_DASH}BEGIN {label}{PEM_DASH}\n{body}\n{footer}")
    }

    fn pem() -> String {
        synthetic_pem(
            "PRIVATE KEY",
            BODY,
            &format!("{PEM_DASH}END PRIVATE KEY{PEM_DASH}\n"),
        )
    }

    fn sa() -> Value {
        serde_json::json!({
            "type": "service_account",
            "project_id": "p",
            "client_email": "loader@p.iam.gserviceaccount.com",
            "private_key": pem(),
        })
    }

    fn ok(v: &Value) -> bool {
        check_key_json("E", v.to_string().as_bytes()).is_ok()
    }

    fn with(mut v: Value, k: &str, val: Value) -> Value {
        v[k] = val;
        v
    }

    #[test]
    fn locations_are_an_explicit_allowlist() {
        for good in [
            "US",
            "EU",
            "us",
            "eu",
            "us-central1",
            "europe-west2",
            "europe-west12",
            "asia-northeast1",
            "northamerica-northeast2",
            "me-central2",
            "australia-southeast1",
            "africa-south1",
        ] {
            assert!(is_valid_location(good), "{good}");
        }
        for bad in [
            "us central",
            "-us",
            "u",
            "mars-central1",
            "us-central",
            "us-central0",
            "us-central99",
            "us-up1",
            "US-CENTRAL1",
            "us-central123",
            "europe-west5",
            "asia-northwest1",
        ] {
            assert!(!is_valid_location(bad), "{bad}");
        }
    }

    #[test]
    fn credentials_are_validated_recursively_without_echoing_values() {
        assert!(ok(&sa()));
        let short_key = synthetic_pem(
            "PRIVATE KEY",
            "short",
            &format!("{PEM_DASH}END PRIVATE KEY{PEM_DASH}"),
        );
        for (field, value) in [
            ("private_key", "x"),
            ("private_key", short_key.as_str()),
            ("client_email", "e"),
            ("client_email", "a@b"),
            ("project_id", " "),
        ] {
            let bad = with(sa(), field, value.into());
            let err = check_key_json("E", bad.to_string().as_bytes()).unwrap_err();
            assert!(matches!(err, DestinationError::InvalidConfig(_)), "{field}");
            assert!(!err.to_string().contains(BODY));
        }
        assert!(!ok(
            &serde_json::json!({"type":"service_account","project_id":"p","private_key":pem()})
        ));
        assert!(ok(
            &serde_json::json!({"type":"authorized_user","client_id":"a","client_secret":"b","refresh_token":"c"})
        ));
        assert!(!ok(
            &serde_json::json!({"type":"authorized_user","client_id":"a","client_secret":"b"})
        ));
        let ext = serde_json::json!({"type":"external_account","audience":"a","subject_token_type":"b","token_url":"https://sts.googleapis.com/v1/token"});
        assert!(ok(&ext));
        assert!(!ok(&with(ext.clone(), "token_url", "c".into())));
        assert!(!ok(&with(
            ext.clone(),
            "token_url",
            "http://sts.example.invalid".into()
        )));
        assert!(!ok(&with(ext, "audience", "".into())));

        let imp = serde_json::json!({
            "type": "impersonated_service_account",
            "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/x@p.iam.gserviceaccount.com:generateAccessToken",
            "source_credentials": sa(),
        });
        assert!(ok(&imp));
        assert!(!ok(&with(
            imp.clone(),
            "service_account_impersonation_url",
            "ftp://x".into()
        )));
        assert!(!ok(&with(
            imp.clone(),
            "source_credentials",
            serde_json::json!({})
        )));
        assert!(!ok(&with(imp.clone(), "source_credentials", "x".into())));
        assert!(!ok(&with(
            imp.clone(),
            "source_credentials",
            with(sa(), "private_key", "x".into())
        )));
        let mut deep = imp.clone();
        for _ in 0..=MAX_CREDENTIAL_DEPTH {
            deep = with(imp.clone(), "source_credentials", deep);
        }
        assert!(!ok(&deep));

        let big = format!(
            r#"{{"type":"service_account","pad":"{}"}}"#,
            "x".repeat(MAX_CREDENTIAL_BYTES)
        );
        assert!(
            check_key_json("E", big.as_bytes())
                .unwrap_err()
                .to_string()
                .contains("256 KiB")
        );
    }

    #[test]
    fn https_urls_parse_host_and_port_strictly() {
        for good in [
            "https://sts.googleapis.com/v1/token",
            "https://sts.googleapis.com",
            "https://host:443/token",
            "https://host:1",
            "https://host:65535/x?y#z",
            "https://10.0.0.1:8443/token",
            "https://[::1]/token",
            "https://[2001:db8::1]:8443/token",
            "https://a-b.example.com?x",
        ] {
            assert!(is_https_url(good), "{good}");
        }
        for bad in [
            "https://:badport/token",
            "https:///token",
            "https://",
            "https://host:/token",
            "https://host:0/token",
            "https://host:99999/token",
            "https://host:abc/token",
            "https://host:+80/token",
            "https://host:80:81/token",
            "https://[bad]/token",
            "https://[::1/token",
            "https://[::1]x/token",
            "https://[::1]:/token",
            "https://user@host/token",
            "https://.host/token",
            "https://host./token",
            "https://ho..st/token",
            "https://-host/token",
            "https://host-/token",
            "https://ho_st/token",
            "http://host/token",
            "https://host/to ken",
        ] {
            assert!(!is_https_url(bad), "{bad}");
        }
    }

    #[test]
    fn pem_keys_need_matching_envelope_and_strict_base64() {
        assert!(is_pem_private_key(&pem()));
        assert!(is_pem_private_key(&format!(
            "  {PEM_DASH}BEGIN RSA PRIVATE KEY{PEM_DASH}\r\n{}\r\n{}\r\n{PEM_DASH}END RSA PRIVATE KEY{PEM_DASH}  ",
            &BODY[..44],
            &BODY[44..]
        )));
        let wrap = |label: &str, body: &str, footer: &str| {
            format!("{PEM_DASH}BEGIN {label}{PEM_DASH}\n{body}\n{footer}\n")
        };
        let end_full = |label: &str| format!("{PEM_DASH}END {label}{PEM_DASH}");
        for bad in [
            synthetic_pem("PRIVATE KEY", &"=".repeat(256), &format!("{PEM_DASH}END")),
            wrap("PRIVATE KEY", BODY, &format!("{PEM_DASH}END")),
            wrap("PRIVATE KEY", BODY, &format!("{PEM_DASH}END PRIVATE KEY")),
            wrap("RSA PRIVATE KEY", BODY, &end_full("PRIVATE KEY")),
            wrap("PUBLIC KEY", BODY, &end_full("PUBLIC KEY")),
            wrap("PRIVATE KEY", &"=".repeat(256), &end_full("PRIVATE KEY")),
            wrap(
                "PRIVATE KEY",
                &format!("{BODY}!!!!"),
                &end_full("PRIVATE KEY"),
            ),
            wrap("PRIVATE KEY", &BODY[..87], &end_full("PRIVATE KEY")),
            wrap(
                "PRIVATE KEY",
                &format!("{}=A==", &BODY[..84]),
                &end_full("PRIVATE KEY"),
            ),
            wrap(
                "PRIVATE KEY",
                &format!("{}AB==", &BODY[..84]),
                &end_full("PRIVATE KEY"),
            ),
            wrap(
                "PRIVATE KEY",
                &format!("{}A===", &BODY[..84]),
                &end_full("PRIVATE KEY"),
            ),
            wrap(
                "PRIVATE KEY",
                &format!("{BODY}\n{PEM_DASH}X{PEM_DASH}\n{BODY}"),
                &end_full("PRIVATE KEY"),
            ),
            wrap("PRIVATE KEY", &BODY[..80], &end_full("PRIVATE KEY")),
            format!("junk\n{}", pem()),
            format!("{}junk\n", pem()),
        ] {
            assert!(!is_pem_private_key(&bad), "{bad}");
        }
        assert_eq!(decode_base64_strict(b"TWE="), Some(b"Ma".to_vec()));
        assert_eq!(decode_base64_strict(b"TQ=="), Some(b"M".to_vec()));
        assert_eq!(decode_base64_strict(b"TWFu"), Some(b"Man".to_vec()));
        for bad in [
            &b"TWF="[..],
            b"TR==",
            b"T===",
            b"TW=u",
            b"TWE",
            b"",
            b"TW-u",
        ] {
            assert_eq!(decode_base64_strict(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn job_ids_are_unambiguous_and_valid() {
        let id = |dataset, table| {
            BigQueryDestination::job_id(
                "p",
                "US",
                dataset,
                table,
                "same",
                BigQueryJobPhase::Copy,
                0,
            )
        };
        assert_ne!(id("a_b", "orders"), id("a", "b_orders"));
        let one = id("a_b", "orders");
        assert!(one.starts_with("archway_copy_0_"), "{one}");
        assert!(one.len() <= MAX_NAME_BYTES);
        assert!(
            one.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        );
    }
}
