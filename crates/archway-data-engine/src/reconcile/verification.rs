//! What a reconciliation proves: reference freshness and provenance, the four
//! verification levels, and the machine-readable gaps below financial certification.
use std::{
    collections::BTreeMap,
    fs::OpenOptions,
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};

use archway_data_manifest::{
    ReconcileCheckKind, ReferenceCollectedAt, ReferenceDigest, ReferenceMetadataSpec, is_sha256_hex,
};
use chrono::Utc;
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::ReferenceEnv;
use crate::{EngineError, check_source, wal_path};

/// An optional exact ordersCount from the same shop, filters and snapshot as the load.
pub const SHOPIFY_ORDERS_COUNT: &str = "SHOPIFY_ORDERS_COUNT";
/// Optional RFC 3339 UTC time at which [`SHOPIFY_ORDERS_COUNT`] was collected.
pub const SHOPIFY_ORDERS_COUNT_COLLECTED_AT: &str = "SHOPIFY_ORDERS_COUNT_COLLECTED_AT";
/// Maximum age of the collected count in seconds (`1..=604800`, default `86400`).
pub const SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS: &str = "SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS";
const DEFAULT_REFERENCE_MAX_AGE_SECONDS: u64 = 86_400;
const MAX_REFERENCE_MAX_AGE_SECONDS: u64 = 604_800;
// A collection time this far in the future is a clock or input error, not a fresh count.
const REFERENCE_CLOCK_SKEW_SECONDS: i64 = 60;

/// What a passing reconciliation proves, weakest to strongest. A receipt whose status is
/// not `ok` is always [`VerificationLevel::Unverified`]. A multi-connector receipt carries
/// the weakest level any participating connector reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationLevel {
    /// A check failed, was stale or skipped, or nothing ran.
    Unverified,
    /// Every check passed, with no independent count or identity check.
    InternallyConsistent,
    /// An independent or provider count, or independent identity coverage, passed. Money
    /// is not certified per period and currency against an attributed, fresh reference.
    CoverageVerified,
    /// Independent `period_currency_money_parity` and `identity_coverage_parity` both
    /// passed against a reference with fresh `reference_metadata` provenance and, for a
    /// DuckDB reference file, a verified `reference_sha256` digest binding.
    FinanciallyVerified,
}

/// One reason a run falls short of [`VerificationLevel::FinanciallyVerified`].
pub const GAP_CHECKS_NOT_OK: &str = "checks_not_ok";
pub const GAP_PERIOD_CURRENCY: &str = "missing_period_currency_parity";
pub const GAP_IDENTITY: &str = "missing_identity_coverage_parity";
pub const GAP_PROVENANCE: &str = "missing_reference_provenance";
pub const GAP_STALE_PROVENANCE: &str = "stale_reference_provenance";
pub const GAP_RECONCILIATION_DISABLED: &str = "reconciliation_disabled";
pub const GAP_DIGEST_MISSING: &str = "missing_reference_digest_binding";
pub const GAP_DIGEST_MISMATCH: &str = "reference_digest_mismatch";

/// Freshness of the independent reference. Rejected input is never echoed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReferenceFreshness {
    pub source: &'static str,
    /// `fresh`, `stale` or `malformed`.
    pub status: &'static str,
    pub collected_at_utc: Option<String>,
    pub max_age_seconds: Option<u64>,
    pub age_seconds: Option<u64>,
}

impl ReferenceFreshness {
    pub(super) fn fresh(&self) -> bool {
        self.status == "fresh"
    }
}

/// Declared identity and scope of the independent reference, with its freshness.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReferenceProvenance {
    pub reference_id: String,
    pub scope: String,
    pub freshness: ReferenceFreshness,
    /// SHA-256 of the independent reference DuckDB file, present only once the file was
    /// pinned, matched the declared `reference_sha256` and stayed unchanged throughout.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_sha256: Option<String>,
}

/// Grade a collection time: RFC 3339 with a zero UTC offset, not in the future, no
/// older than `max_age` (`None` means the window itself was malformed).
fn assess(source: &'static str, raw: Option<&str>, max_age: Option<u64>) -> ReferenceFreshness {
    let now = Utc::now();
    let collected = raw
        .and_then(|raw| chrono::DateTime::parse_from_rfc3339(raw).ok())
        .filter(|at| at.offset().local_minus_utc() == 0)
        .map(|at| at.with_timezone(&Utc))
        .filter(|at| (*at - now).num_seconds() <= REFERENCE_CLOCK_SKEW_SECONDS);
    let (Some(collected), Some(max_age)) = (collected, max_age) else {
        return ReferenceFreshness {
            source,
            status: "malformed",
            collected_at_utc: None,
            max_age_seconds: max_age,
            age_seconds: None,
        };
    };
    let age = u64::try_from((now - collected).num_seconds()).unwrap_or(0);
    ReferenceFreshness {
        source,
        status: if age > max_age { "stale" } else { "fresh" },
        collected_at_utc: Some(collected.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)),
        max_age_seconds: Some(max_age),
        age_seconds: Some(age),
    }
}

/// Read the optional collection time of [`SHOPIFY_ORDERS_COUNT`] from `env`.
pub(super) fn orders_count_freshness(env: &ReferenceEnv) -> Option<ReferenceFreshness> {
    let raw = env.get(SHOPIFY_ORDERS_COUNT_COLLECTED_AT).map(|v| v.trim());
    let max_age_text = env
        .get(SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS)
        .map(|v| v.trim());
    // A present but blank value is malformed, never omitted: the parsers reject "".
    if raw.is_none() && max_age_text != Some("") {
        return None;
    }
    let max_age = match max_age_text {
        None => Some(DEFAULT_REFERENCE_MAX_AGE_SECONDS),
        Some(text) => text
            .parse::<u64>()
            .ok()
            .filter(|age| (1..=MAX_REFERENCE_MAX_AGE_SECONDS).contains(age)),
    };
    Some(assess(SHOPIFY_ORDERS_COUNT, raw, max_age))
}

/// Provenance of the independent reference from the manifest's `reference_metadata`.
/// An unset or blank `collected_at_env` variable is malformed, never fresh.
pub(super) fn reference_provenance(
    spec: &ReferenceMetadataSpec,
    env: &ReferenceEnv,
    scrub: impl Fn(&str) -> String,
) -> ReferenceProvenance {
    let raw = match &spec.collected_at {
        ReferenceCollectedAt::Utc(text) => Some(text.trim()),
        ReferenceCollectedAt::Env(name) => env.get(name).map(|v| v.trim()),
    };
    let max_age = spec
        .max_age_seconds
        .unwrap_or(DEFAULT_REFERENCE_MAX_AGE_SECONDS);
    ReferenceProvenance {
        reference_id: scrub(&spec.reference_id),
        scope: scrub(&spec.scope),
        freshness: assess(
            "reference_metadata",
            raw,
            Some(max_age).filter(|age| (1..=MAX_REFERENCE_MAX_AGE_SECONDS).contains(age)),
        ),
        reference_sha256: None,
    }
}

/// The declared digest of the reference file, or `None` when the environment variable is
/// unset, blank or not 64 lowercase hex digits (malformed never binds).
pub(super) fn expected_digest(spec: &ReferenceDigest, env: &ReferenceEnv) -> Option<String> {
    let text = match spec {
        ReferenceDigest::Sha256(text) => text.as_str(),
        ReferenceDigest::Env(name) => env.get(name)?.trim(),
    };
    is_sha256_hex(text).then(|| text.to_owned())
}

/// One generation of the reference DuckDB file and its content hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ReferencePin {
    dev: u64,
    ino: u64,
    size: u64,
    mtime: (i64, i64),
    pub sha256: String,
}

/// Pin the reference file: a regular non-symlink file with no active WAL, hashed through
/// one `O_NOFOLLOW` descriptor whose identity matches the path before and after reading.
pub(super) fn pin_reference(path: &Path) -> Result<ReferencePin, EngineError> {
    check_source(path)?;
    let linked = std::fs::symlink_metadata(path)?;
    if !linked.file_type().is_file() {
        return Err(EngineError::InvalidInput);
    }
    if wal_path(path).try_exists()? {
        return Err(EngineError::ActiveWal);
    }
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| EngineError::File)?;
    let generation =
        |m: &std::fs::Metadata| (m.dev(), m.ino(), m.size(), (m.mtime(), m.mtime_nsec()));
    let before = file.metadata()?;
    if !before.file_type().is_file() || (before.dev(), before.ino()) != (linked.dev(), linked.ino())
    {
        return Err(EngineError::InvalidInput);
    }
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1 << 20];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
    }
    if generation(&file.metadata()?) != generation(&before) {
        return Err(EngineError::InvalidInput);
    }
    let (dev, ino, size, mtime) = generation(&before);
    Ok(ReferencePin {
        dev,
        ino,
        size,
        mtime,
        sha256: archway_data_core::pyfmt::hex_lower(&hasher.finalize()),
    })
}

/// Whether the reference DuckDB file is bound to a verified digest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DigestBinding {
    /// No check reads an independent reference DuckDB file.
    NotRequired,
    /// A reference file is read, but `reference_metadata` declares no digest.
    Missing,
    /// The file matched the declared digest and stayed unchanged.
    Verified,
    /// The digest was malformed or unset, disagreed with the file, the file could not be
    /// pinned (symlink, active WAL), or it changed while the checks ran.
    Mismatch,
}

/// State of the reference provenance that independent money evidence relies on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Provenance {
    Missing,
    Stale,
    Fresh,
}

/// One evaluated check, as far as grading is concerned.
pub(super) struct Graded<'a> {
    pub connector: &'a str,
    pub kind: ReconcileCheckKind,
    pub ok: bool,
    pub independent: bool,
}

#[derive(Default)]
struct Evidence {
    coverage: bool,
    identity: bool,
    period_currency: bool,
}

/// Grade what the checks prove, and list what financial certification still lacks.
/// Only an all-`ok` run earns more than `unverified`. Each connector is graded on its own
/// checks and the receipt takes the weakest grade: one connector's evidence never vouches
/// for another connector.
pub(super) fn grade(
    results: &[Graded<'_>],
    provenance: Provenance,
    digest: DigestBinding,
) -> (VerificationLevel, Vec<&'static str>) {
    let all_ok = !results.is_empty() && results.iter().all(|r| r.ok);
    let mut connectors: BTreeMap<&str, Evidence> = BTreeMap::new();
    for r in results {
        let evidence = connectors.entry(r.connector).or_default();
        if !(r.ok && r.independent) {
            continue;
        }
        match r.kind {
            ReconcileCheckKind::RowCountParity => evidence.coverage = true,
            ReconcileCheckKind::IdentityCoverageParity => {
                evidence.coverage = true;
                evidence.identity = true;
            }
            ReconcileCheckKind::PeriodCurrencyMoneyParity => evidence.period_currency = true,
            ReconcileCheckKind::MoneyParity | ReconcileCheckKind::SqlEquality => (),
        }
    }
    let fresh = provenance == Provenance::Fresh
        && matches!(digest, DigestBinding::NotRequired | DigestBinding::Verified);
    let level = if all_ok {
        connectors
            .values()
            .map(|e| {
                if e.period_currency && e.identity && fresh {
                    VerificationLevel::FinanciallyVerified
                } else if e.coverage {
                    VerificationLevel::CoverageVerified
                } else {
                    VerificationLevel::InternallyConsistent
                }
            })
            .min()
            .unwrap_or(VerificationLevel::Unverified)
    } else {
        VerificationLevel::Unverified
    };
    let mut gaps = Vec::new();
    if level == VerificationLevel::FinanciallyVerified {
        return (level, gaps);
    }
    if !all_ok {
        gaps.push(GAP_CHECKS_NOT_OK);
    }
    if connectors.values().any(|e| !e.period_currency) {
        gaps.push(GAP_PERIOD_CURRENCY);
    }
    if connectors.values().any(|e| !e.identity) {
        gaps.push(GAP_IDENTITY);
    }
    match provenance {
        Provenance::Missing => gaps.push(GAP_PROVENANCE),
        Provenance::Stale => gaps.push(GAP_STALE_PROVENANCE),
        Provenance::Fresh => (),
    }
    match digest {
        DigestBinding::Missing => gaps.push(GAP_DIGEST_MISSING),
        DigestBinding::Mismatch => gaps.push(GAP_DIGEST_MISMATCH),
        DigestBinding::NotRequired | DigestBinding::Verified => (),
    }
    (level, gaps)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ReconcileCheckKind::*;

    fn check(kind: ReconcileCheckKind) -> Graded<'static> {
        Graded {
            connector: "shop",
            kind,
            ok: true,
            independent: true,
        }
    }

    #[test]
    fn financial_certification_needs_buckets_identity_and_fresh_provenance() {
        let full = [
            check(PeriodCurrencyMoneyParity),
            check(IdentityCoverageParity),
        ];
        assert_eq!(
            grade(&full, Provenance::Fresh, DigestBinding::Verified),
            (VerificationLevel::FinanciallyVerified, vec![])
        );
        assert_eq!(
            grade(&full, Provenance::Missing, DigestBinding::NotRequired),
            (VerificationLevel::CoverageVerified, vec![GAP_PROVENANCE])
        );
        assert_eq!(
            grade(&full, Provenance::Fresh, DigestBinding::Missing),
            (
                VerificationLevel::CoverageVerified,
                vec![GAP_DIGEST_MISSING]
            )
        );
        let scalar = [check(RowCountParity), check(MoneyParity)];
        assert_eq!(
            grade(&scalar, Provenance::Fresh, DigestBinding::Verified),
            (
                VerificationLevel::CoverageVerified,
                vec![GAP_PERIOD_CURRENCY, GAP_IDENTITY]
            )
        );
        let money_only = [check(PeriodCurrencyMoneyParity)];
        assert_eq!(
            grade(&money_only, Provenance::Fresh, DigestBinding::Verified).0,
            VerificationLevel::InternallyConsistent
        );
        let mut failed = full;
        failed[0].ok = false;
        assert_eq!(
            grade(&failed, Provenance::Fresh, DigestBinding::Verified),
            (
                VerificationLevel::Unverified,
                vec![GAP_CHECKS_NOT_OK, GAP_PERIOD_CURRENCY]
            )
        );
        assert_eq!(
            grade(&[], Provenance::Fresh, DigestBinding::Verified).0,
            VerificationLevel::Unverified
        );
    }
}
