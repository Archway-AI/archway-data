//! SP1 parity checks. Only labels, status and aggregate counts cross the receipt boundary.
mod sets;
mod values;
mod verification;

use std::{
    collections::HashMap,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::Path,
    process::{Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use archway_data_core::{
    RECONCILE_RECEIPT_SCHEMA,
    pyfmt::{py_isoformat_utc, py_unquote},
    scrub_str, secret_variants, validate_env_var_name,
};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{
    ReconcileCheckKind, ReconcileCheckSpec, StoreManifest, connector_db_path,
    ensure_destination_enabled,
};
use chrono::Utc;
use duckdb::{AccessMode, Config, Connection, types::Value};
use serde::Serialize;
use wait_timeout::ChildExt;

pub use self::sets::{BucketSummary, IdentitySummary};
use self::values::{compare, number, scalar};
use self::verification::{
    DigestBinding, Graded, PinnedReference, Provenance, expected_digest, grade,
    orders_count_freshness, pin_reference, reference_provenance,
};
pub use self::verification::{
    ReferenceFreshness, ReferenceProvenance, SHOPIFY_ORDERS_COUNT,
    SHOPIFY_ORDERS_COUNT_COLLECTED_AT, SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS, VerificationLevel,
};
use crate::{
    EngineError, check_source,
    sql_guard::{Dialect, parse_readonly_query},
};

pub type ReferenceRows = Vec<Vec<Value>>;
pub type ReferenceEnv = HashMap<String, String>;

/// The reference runner receives only declared variables and prevalidated SQL.
pub trait ReferenceRunner {
    fn run(&self, sql: &str, env: &ReferenceEnv) -> Result<ReferenceRows, EngineError>;
}

impl<F> ReferenceRunner for F
where
    F: Fn(&str, &ReferenceEnv) -> Result<ReferenceRows, EngineError>,
{
    fn run(&self, sql: &str, env: &ReferenceEnv) -> Result<ReferenceRows, EngineError> {
        self(sql, env)
    }
}

#[derive(Debug, Serialize)]
pub struct ReconcileReceipt {
    pub schema: &'static str,
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checked_at_utc: Option<String>,
    /// How far the passing checks actually prove the data. Anything but `ok` is `unverified`.
    pub verification_level: VerificationLevel,
    /// Age of the independent reference, present when its collection time was supplied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_freshness: Option<ReferenceFreshness>,
    /// Declared identity, scope and freshness of the reference (`reference_metadata`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference_provenance: Option<ReferenceProvenance>,
    /// What keeps the run below `financially_verified`, for example
    /// `missing_period_currency_parity`. Empty (and omitted) once certified.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub financial_certification_gaps: Vec<&'static str>,
    pub checks: Vec<ReconcileCheckResult>,
}

#[derive(Debug, Serialize)]
pub struct ReconcileCheckResult {
    pub connector: String,
    pub name: String,
    pub kind: ReconcileCheckKind,
    pub category: ReconcileCategory,
    pub reference: ReconcileReference,
    pub status: &'static str,
    /// Why a set-valued check could not compare its rows (`null_period`, ...).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'static str>,
    /// Bucket counts of a `period_currency_money_parity` check.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub buckets: Option<BucketSummary>,
    /// ID-set counts of an `identity_coverage_parity` check.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identities: Option<IdentitySummary>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileCategory {
    ExtractionCompleteness,
    InternalConsistency,
    IndependentParity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Severity {
    Ok,
    UnverifiedEmpty,
    /// The independent reference was stale or its collection time was malformed.
    StaleReference,
    Mismatch,
    Error,
}
impl Severity {
    fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::UnverifiedEmpty | Self::StaleReference => "unverified",
            Self::Mismatch => "mismatch",
            Self::Error => "error",
        }
    }

    fn check_label(self) -> &'static str {
        match self {
            Self::UnverifiedEmpty => "unverified_empty",
            Self::StaleReference => "stale_reference",
            _ => self.label(),
        }
    }
}

/// A check's severity, whether its reference was independent of the raw database, and
/// the aggregate summary of a set-valued check.
#[derive(Debug, Clone)]
struct Outcome {
    severity: Severity,
    independent: bool,
    reason: Option<&'static str>,
    buckets: Option<BucketSummary>,
    identities: Option<IdentitySummary>,
}

impl Outcome {
    fn new(severity: Severity, independent: bool) -> Self {
        Self {
            severity,
            independent,
            reason: None,
            buckets: None,
            identities: None,
        }
    }

    fn error() -> Self {
        Self::new(Severity::Error, false)
    }
}

/// Read-only parity connection limited to **one** DuckDB worker thread, so at most
/// [`MAX_RECONCILE_PARALLELISM`] concurrent checks use at most that many DuckDB threads
/// in total (DuckDB otherwise defaults to one thread per core per connection).
fn open_readonly_parity_db(path: &Path) -> Result<Connection, EngineError> {
    check_source(path)?;
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)?
        .enable_external_access(false)?
        .enable_autoload_extension(false)?
        .threads(1)?
        .with("lock_configuration", "true")?;
    Ok(Connection::open_with_flags(path, config)?)
}

fn table_exists(path: &Path, schema: &str, table: &str) -> Result<bool, EngineError> {
    let db = open_readonly_parity_db(path)?;
    let count: i64 = db.query_row(
        "SELECT count(*) FROM information_schema.tables WHERE lower(table_schema) = lower(?) AND lower(table_name) = lower(?)",
        [schema, table],
        |row| row.get(0),
    )?;
    Ok(count > 0)
}

/// Read one aggregate row (counts or scaled integers) from a connector's raw database.
/// Apply the same SQL and connection restrictions as local parity checks.
pub fn read_integer_totals<const N: usize>(
    manifest: &StoreManifest,
    connector: &str,
    sql: &str,
) -> Result<[i64; N], EngineError> {
    let connector = manifest
        .connector(connector)
        .ok_or(EngineError::InvalidInput)?;
    let path = connector_db_path(manifest, connector)?;
    let query = parse_readonly_query(sql, Dialect::DuckDb)?;
    let db = open_readonly_parity_db(&path)?;
    let mut stmt = db.prepare(&query.to_string())?;
    let mut rows = stmt.query([])?;
    let row = rows.next()?.ok_or(EngineError::InvalidInput)?;
    if row.as_ref().column_count() != N {
        return Err(EngineError::InvalidInput);
    }
    let mut totals = [0; N];
    for (i, total) in totals.iter_mut().enumerate() {
        *total = row.get(i)?;
    }
    if rows.next()?.is_some() {
        return Err(EngineError::InvalidInput);
    }
    Ok(totals)
}

fn duckdb_rows(path: &Path, sql: &str) -> Result<ReferenceRows, EngineError> {
    let db = open_readonly_parity_db(path)?;
    let mut stmt = db.prepare(sql)?;
    let mut rows = stmt.query([])?;
    let mut output = Vec::new();
    while let Some(row) = rows.next()? {
        output.push(
            (0..row.as_ref().column_count())
                .map(|i| row.get(i))
                .collect::<duckdb::Result<_>>()?,
        );
    }
    Ok(output)
}

// Same isolated, SELECT-only reference adapter as SP1. The SQL goes over stdin,
// and stderr (which can contain credentials or rows) is never forwarded.
const BIGQUERY: &str = r#"
import json, sys
from google.cloud import bigquery
sql = sys.stdin.read()
with bigquery.Client() as client:
    dry_run = bigquery.QueryJobConfig(use_legacy_sql=False, dry_run=True)
    if client.query(sql, job_config=dry_run).statement_type != 'SELECT':
        raise ValueError('expected a BigQuery SELECT')
    job = client.query(sql, job_config=bigquery.QueryJobConfig(use_legacy_sql=False))
    json.dump([tuple(row) for row in job.result()], sys.stdout, default=str)
"#;

fn bigquery_rows(
    manifest: &StoreManifest,
    sql: &str,
    env: &ReferenceEnv,
) -> Result<ReferenceRows, EngineError> {
    let python = manifest
        .default_venv_python
        .as_deref()
        .unwrap_or(Path::new("python3"));
    let mut child = Command::new(python)
        .args(["-I", "-B", "-c", BIGQUERY])
        .env_clear()
        .envs(env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut input = child.stdin.take().ok_or(EngineError::Database)?;
    let mut output = child.stdout.take().ok_or(EngineError::Database)?;
    let bytes = std::thread::scope(|scope| -> Result<_, EngineError> {
        let writer = scope.spawn(move || input.write_all(sql.as_bytes()));
        let reader = scope.spawn(move || {
            let mut bytes = Vec::new();
            output.read_to_end(&mut bytes).map(|_| bytes)
        });
        match child.wait_timeout(Duration::from_secs(180)) {
            Ok(Some(status)) if status.success() => (),
            Ok(Some(_)) => return Err(EngineError::Database),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(EngineError::Database);
            }
        }
        writer.join().map_err(|_| EngineError::Database)??;
        Ok(reader.join().map_err(|_| EngineError::Database)??)
    })?;
    let rows: Vec<Vec<serde_json::Value>> =
        serde_json::from_slice(&bytes).map_err(|_| EngineError::Database)?;
    rows.into_iter()
        .map(|row| row.into_iter().map(reference_value).collect())
        .collect()
}

fn reference_value(value: serde_json::Value) -> Result<Value, EngineError> {
    use serde_json::Value as Json;
    Ok(match value {
        Json::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::BigInt(i)
            } else if let Some(i) = n.as_u64() {
                Value::UBigInt(i)
            } else {
                Value::Double(n.as_f64().ok_or(EngineError::Database)?)
            }
        }
        Json::Bool(b) => Value::Boolean(b),
        Json::Null => Value::Null,
        Json::String(s) => Value::Text(s),
        Json::Array(values) => Value::List(
            values
                .into_iter()
                .map(reference_value)
                .collect::<Result<_, _>>()?,
        ),
        _ => return Err(EngineError::Database),
    })
}

fn equal_value(a: &Value, b: &Value, bigquery: bool) -> Result<bool, EngineError> {
    if bigquery {
        match a {
            Value::Decimal(v) => return Ok(Value::Text(v.to_string()) == *b),
            Value::Date32(days) => {
                let date =
                    chrono::NaiveDate::from_epoch_days(*days).ok_or(EngineError::InvalidInput)?;
                return Ok(Value::Text(date.to_string()) == *b);
            }
            _ => (),
        }
    }
    if a == b {
        return Ok(true);
    }
    match (number(a), number(b)) {
        (Some(a), Some(b)) => compare(&a, &b, "0", false),
        _ => Ok(false),
    }
}

fn matches(
    check: &ReconcileCheckSpec,
    local: &ReferenceRows,
    reference: &ReferenceRows,
    bigquery: bool,
) -> Result<bool, EngineError> {
    if check.kind == ReconcileCheckKind::SqlEquality {
        if local.len() != reference.len() {
            return Ok(false);
        }
        for (left, right) in local.iter().zip(reference) {
            if left.len() != right.len() {
                return Ok(false);
            }
            for (a, b) in left.iter().zip(right) {
                if !equal_value(a, b, bigquery)? {
                    return Ok(false);
                }
            }
        }
        return Ok(true);
    }
    let counts = check.kind == ReconcileCheckKind::RowCountParity;
    // The manifest keeps the exact decimal; it never passes through f64.
    let tolerance = if counts {
        rust_decimal::Decimal::ZERO
    } else {
        check.tolerance.unwrap_or_default()
    };
    compare(
        &scalar(local)?,
        &scalar(reference)?,
        &tolerance.to_string(),
        counts,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconcileReference {
    Local,
    ProviderCount,
    #[serde(rename = "duckdb")]
    DuckDb,
    #[serde(rename = "bigquery")]
    BigQuery,
    Runner,
}

struct Check<'a> {
    spec: &'a ReconcileCheckSpec,
    category: ReconcileCategory,
    reference: ReconcileReference,
}

// SQL equality can also compare a scalar count. Keep zero-valued money
// deltas and other legitimate zero results distinct from empty coverage.
fn projects_count(query: &sqlparser::ast::Query) -> bool {
    use sqlparser::ast::{Expr, SelectItem};
    let Some(select) = query.body.as_select() else {
        return false;
    };
    let [item] = select.projection.as_slice() else {
        return false;
    };
    let mut expr = match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
        _ => return false,
    };
    while let Expr::Cast { expr: inner, .. } | Expr::Nested(inner) = expr {
        expr = inner;
    }
    matches!(expr, Expr::Function(f) if f.name.0.last().is_some_and(|id| id.value.eq_ignore_ascii_case("count")))
}

/// The DuckDB file that `duckdb` reference checks may open.
#[derive(Debug, Clone, Copy)]
enum ReferenceFile<'a> {
    /// No digest is declared: query the named file. This never certifies.
    Live(&'a Path),
    /// Query only the private snapshot whose bytes matched the declared digest.
    Pinned(&'a PinnedReference),
    /// The declared digest could not be verified: no check opens the reference.
    Refused,
}

impl<'a> ReferenceFile<'a> {
    fn queried(self) -> Option<&'a Path> {
        match self {
            ReferenceFile::Live(path) => Some(path),
            ReferenceFile::Pinned(pin) => Some(pin.snapshot()),
            ReferenceFile::Refused => None,
        }
    }
}

fn run_check(
    manifest: &StoreManifest,
    planned: &Check<'_>,
    scoped: &ReferenceEnv,
    runner: Option<&dyn ReferenceRunner>,
    reference_file: Option<ReferenceFile<'_>>,
) -> Result<Outcome, EngineError> {
    use ReconcileReference::*;
    let check = planned.spec;
    let bigquery = manifest.reconcile.reference_kind.as_deref() == Some("bigquery");
    let sql = check.reference_sql.as_ref().unwrap_or(&check.duckdb_sql);
    // DuckDB prepares and executes intermediate statements in a batch. Give it
    // only the single query reconstructed from the verified AST. A fallback query is
    // verified up front whether or not it is selected.
    let primary_query = parse_readonly_query(&check.duckdb_sql, Dialect::DuckDb)?;
    let fallback = check
        .fallback_if_table_missing
        .as_ref()
        .map(|f| parse_readonly_query(&f.duckdb_sql, Dialect::DuckDb).map(|q| (f, q)))
        .transpose()?;
    let reference_query = parse_readonly_query(
        sql,
        if bigquery {
            Dialect::BigQuery
        } else {
            Dialect::DuckDb
        },
    )?;
    let connector = manifest
        .connector(&check.connector)
        .ok_or(EngineError::InvalidInput)?;
    let path = connector_db_path(manifest, connector)?;
    // Only a genuinely absent table selects the fallback; a primary query that fails at
    // runtime stays a failure.
    let local_query = match fallback {
        Some((f, query)) if !table_exists(&path, &f.schema, &f.table)? => query,
        _ => primary_query,
    };
    let local = duckdb_rows(&path, &local_query.to_string())?;
    let (reference, independent) = match planned.reference {
        Runner => (
            runner.ok_or(EngineError::InvalidInput)?.run(sql, scoped)?,
            true,
        ),
        BigQuery => (bigquery_rows(manifest, sql, scoped)?, true),
        DuckDb => {
            // Independence is a property of the operator's file, not of its snapshot.
            let (other, identity) = match reference_file.ok_or(EngineError::InvalidInput)? {
                ReferenceFile::Live(other) => {
                    let reference = other.metadata()?;
                    (other, (reference.dev(), reference.ino()))
                }
                ReferenceFile::Pinned(pin) => (pin.snapshot(), pin.source_identity()),
                ReferenceFile::Refused => return Err(EngineError::InvalidInput),
            };
            let rows = duckdb_rows(other, &reference_query.to_string())?;
            let raw = path.metadata()?;
            let independent = (raw.dev(), raw.ino()) != identity;
            (rows, independent)
        }
        ProviderCount | Local => {
            // A provider count supplements, never replaces, the local line check.
            let confirmed = planned.reference == ProviderCount;
            if confirmed {
                let expected = scoped[SHOPIFY_ORDERS_COUNT]
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| EngineError::InvalidInput)?;
                if !compare(&scalar(&local)?, &expected.to_string(), "0", true)? {
                    return Ok(Outcome::new(Severity::Mismatch, true));
                }
            }
            if check.reference_sql.is_none() {
                return if confirmed {
                    Ok(Outcome::new(Severity::Ok, true))
                } else {
                    Err(EngineError::InvalidInput)
                };
            }
            (duckdb_rows(&path, &reference_query.to_string())?, confirmed)
        }
    };
    match check.kind {
        ReconcileCheckKind::PeriodCurrencyMoneyParity
        | ReconcileCheckKind::IdentityCoverageParity => {
            return Ok(set_outcome(check, &local, &reference, independent));
        }
        _ => (),
    }
    if !matches(check, &local, &reference, planned.reference == BigQuery)? {
        return Ok(Outcome::new(Severity::Mismatch, independent));
    }
    let coverage = check.kind == ReconcileCheckKind::RowCountParity
        || (local.len() == 1 && projects_count(&local_query));
    if !independent
        && (local.is_empty() || (coverage && compare(&scalar(&local)?, "0", "0", true)?))
    {
        return Ok(Outcome::new(Severity::UnverifiedEmpty, false));
    }
    Ok(Outcome::new(Severity::Ok, independent))
}

/// Evaluate a set-valued check. Unlike scalar checks, an empty result proves nothing even
/// against an independent reference, and NULL, duplicate or misshapen rows fail closed.
fn set_outcome(
    check: &ReconcileCheckSpec,
    local: &ReferenceRows,
    reference: &ReferenceRows,
    independent: bool,
) -> Outcome {
    let mut outcome = Outcome::new(Severity::Ok, independent);
    let ok = if check.kind == ReconcileCheckKind::PeriodCurrencyMoneyParity {
        let tolerance = check.tolerance.unwrap_or_default();
        sets::period_currency_parity(local, reference, &tolerance.to_string()).map(
            |(ok, summary)| {
                outcome.buckets = Some(summary);
                ok
            },
        )
    } else {
        sets::identity_parity(local, reference).map(|(ok, summary)| {
            outcome.identities = Some(summary);
            ok
        })
    };
    outcome.severity = match ok {
        Err(reason) => {
            outcome.reason = Some(reason);
            Severity::Error
        }
        Ok(false) => Severity::Mismatch,
        Ok(true) if local.is_empty() && reference.is_empty() => Severity::UnverifiedEmpty,
        Ok(true) => Severity::Ok,
    };
    outcome
}

fn receipt_secrets(manifest: &StoreManifest, env: &ReferenceEnv) -> Vec<String> {
    let mut secrets = Vec::new();
    for name in manifest.secret_env_names() {
        let Some(value) = env.get(&name) else {
            continue;
        };
        secrets.push(value.clone());
        secrets.extend(secret_variants(value));
        if value.contains("://")
            && let Ok(url) = archway_data_manifest::urlsplit(value)
        {
            secrets.extend(secret_variants(&url.query));
            if let Some((auth, _)) = url.netloc.rsplit_once('@')
                && let Some((_, password)) = auth.split_once(':')
            {
                secrets.extend(secret_variants(password));
                secrets.extend(secret_variants(&py_unquote(password)));
            }
        }
    }
    secrets
}

/// Bounded parallelism for [`run_reconcile_with_options`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileOptions {
    /// Maximum checks evaluated concurrently (clamped to `1..=4`). Every check is
    /// strictly read-only and opens its DuckDB connections with one thread, so the total
    /// DuckDB thread budget is `max_parallel`. The built-in BigQuery adapter (which
    /// spawns a process plus two pipe threads per query) always runs sequentially.
    /// Results are always reported sorted by check name (a stable sort: checks sharing a
    /// name keep manifest order), regardless of completion order. Default
    /// `min(4, available_parallelism)`.
    pub max_parallel: usize,
}

/// Upper bound on concurrent parity checks.
pub const MAX_RECONCILE_PARALLELISM: usize = 4;

impl Default for ReconcileOptions {
    fn default() -> Self {
        Self {
            max_parallel: crate::default_stage_threads().min(MAX_RECONCILE_PARALLELISM),
        }
    }
}

impl ReconcileOptions {
    /// One check at a time (the pre-M3 behaviour).
    pub fn sequential() -> Self {
        Self { max_parallel: 1 }
    }
}

/// Evaluate `eval` for every check on at most `max_parallel` scoped threads, returning
/// severities indexed exactly like `checks`.
fn evaluate_parallel<F>(checks: &[Check<'_>], max_parallel: usize, eval: F) -> Vec<Outcome>
where
    F: Fn(&Check<'_>) -> Outcome + Sync,
{
    let workers = max_parallel
        .clamp(1, MAX_RECONCILE_PARALLELISM)
        .min(checks.len());
    if workers <= 1 {
        return checks.iter().map(&eval).collect();
    }
    let next = AtomicUsize::new(0);
    let mut out = vec![Outcome::error(); checks.len()];
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let Some(check) = checks.get(i) else {
                            return done;
                        };
                        done.push((i, eval(check)));
                    }
                })
            })
            .collect();
        for handle in handles {
            match handle.join() {
                Ok(done) => {
                    for (i, s) in done {
                        out[i] = s;
                    }
                }
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
    });
    out
}

pub fn run_reconcile(
    manifest: &StoreManifest,
    env: &ReferenceEnv,
    ledger: Option<&SyncLedger>,
    reference_runner: Option<&dyn ReferenceRunner>,
) -> Result<ReconcileReceipt, EngineError> {
    reconcile_entry(manifest, env, ledger, reference_runner, false)
}

/// [`run_reconcile`] that reports `ok` only at [`VerificationLevel::FinanciallyVerified`].
/// A passing but weaker result becomes `unverified` with reason
/// `financial_verification_required`, and the ledger records `unverified`. A disabled
/// reconcile is `unverified` with the gap `reconciliation_disabled`, and the ledger records
/// `unverified` for every enabled connector.
pub fn run_reconcile_strict(
    manifest: &StoreManifest,
    env: &ReferenceEnv,
    ledger: Option<&SyncLedger>,
    reference_runner: Option<&dyn ReferenceRunner>,
) -> Result<ReconcileReceipt, EngineError> {
    reconcile_entry(manifest, env, ledger, reference_runner, true)
}

fn reconcile_entry(
    manifest: &StoreManifest,
    env: &ReferenceEnv,
    ledger: Option<&SyncLedger>,
    reference_runner: Option<&dyn ReferenceRunner>,
    strict: bool,
) -> Result<ReconcileReceipt, EngineError> {
    match reference_runner {
        // A caller-supplied runner need not be `Sync`: evaluate it sequentially.
        Some(runner) => reconcile(
            manifest,
            env,
            ledger,
            true,
            strict,
            |checks, scoped, reference_file| {
                checks
                    .iter()
                    .map(|check| {
                        run_check(manifest, check, scoped, Some(runner), reference_file)
                            .unwrap_or_else(|_| Outcome::error())
                    })
                    .collect()
            },
        ),
        None => {
            // Local DuckDB references run in parallel; BigQuery stays one query at a time
            // so this entry point never multiplies remote quota use.
            let options = if manifest.reconcile.reference_kind.as_deref() == Some("bigquery") {
                ReconcileOptions::sequential()
            } else {
                ReconcileOptions::default()
            };
            reconcile_with_options(manifest, env, ledger, None, &options, strict, None)
        }
    }
}

/// [`run_reconcile`] with bounded parallel evaluation of the (read-only) checks.
pub fn run_reconcile_with_options(
    manifest: &StoreManifest,
    env: &ReferenceEnv,
    ledger: Option<&SyncLedger>,
    reference_runner: Option<&(dyn ReferenceRunner + Sync)>,
    options: &ReconcileOptions,
) -> Result<ReconcileReceipt, EngineError> {
    reconcile_with_options(
        manifest,
        env,
        ledger,
        reference_runner,
        options,
        false,
        None,
    )
}

/// A point in a reconciliation at which [`run_reconcile_probed`] calls its probe.
#[doc(hidden)]
#[derive(Debug)]
pub enum ReconcileProbe<'a> {
    /// The checks are about to run. `reference` is the only DuckDB reference file they
    /// may open: the private snapshot when a digest is bound, `None` when it was refused.
    Evaluating { reference: Option<&'a Path> },
    /// Every check has run; the source file has not been re-verified yet.
    Evaluated,
}

/// Sequential reconciliation that calls `probe` around check evaluation, so tests can
/// replace the reference pathname deterministically between pinning and the final
/// source re-verification.
#[doc(hidden)]
pub fn run_reconcile_probed(
    manifest: &StoreManifest,
    env: &ReferenceEnv,
    strict: bool,
    probe: &mut dyn FnMut(ReconcileProbe<'_>),
) -> Result<ReconcileReceipt, EngineError> {
    reconcile_with_options(
        manifest,
        env,
        None,
        None,
        &ReconcileOptions::sequential(),
        strict,
        Some(probe),
    )
}

fn reconcile_with_options(
    manifest: &StoreManifest,
    env: &ReferenceEnv,
    ledger: Option<&SyncLedger>,
    reference_runner: Option<&(dyn ReferenceRunner + Sync)>,
    options: &ReconcileOptions,
    strict: bool,
    mut probe: Option<&mut dyn FnMut(ReconcileProbe<'_>)>,
) -> Result<ReconcileReceipt, EngineError> {
    // The built-in BigQuery adapter costs a process and two I/O threads per query and
    // uses remote quota: keep it one query at a time, whatever the caller asked for.
    let max_parallel = if reference_runner.is_none()
        && manifest.reconcile.reference_kind.as_deref() == Some("bigquery")
    {
        1
    } else {
        options.max_parallel
    };
    reconcile(
        manifest,
        env,
        ledger,
        reference_runner.is_some(),
        strict,
        |checks, scoped, reference_file| {
            if let Some(probe) = probe.as_mut() {
                probe(ReconcileProbe::Evaluating {
                    reference: reference_file.and_then(|r| r.queried()),
                });
            }
            let outcomes = evaluate_parallel(checks, max_parallel, |check| {
                let runner = reference_runner.map(|r| r as &dyn ReferenceRunner);
                run_check(manifest, check, scoped, runner, reference_file)
                    .unwrap_or_else(|_| Outcome::error())
            });
            if let Some(probe) = probe.as_mut() {
                probe(ReconcileProbe::Evaluated);
            }
            outcomes
        },
    )
}

fn reconcile(
    manifest: &StoreManifest,
    env: &ReferenceEnv,
    ledger: Option<&SyncLedger>,
    has_runner: bool,
    strict: bool,
    evaluate: impl FnOnce(&[Check<'_>], &ReferenceEnv, Option<ReferenceFile<'_>>) -> Vec<Outcome>,
) -> Result<ReconcileReceipt, EngineError> {
    let spec = &manifest.reconcile;
    let mut receipt = ReconcileReceipt {
        schema: RECONCILE_RECEIPT_SCHEMA,
        status: "skipped",
        reason: Some("disabled"),
        checked_at_utc: None,
        verification_level: VerificationLevel::Unverified,
        reference_freshness: None,
        reference_provenance: None,
        financial_certification_gaps: Vec::new(),
        checks: Vec::new(),
    };
    if !spec.enabled {
        if strict {
            return disabled_strict(manifest, ledger, receipt);
        }
        return Ok(receipt);
    }
    if spec.checks.is_empty()
        || !matches!(spec.reference_kind.as_deref(), Some("duckdb" | "bigquery"))
    {
        receipt.status = "error";
        receipt.reason = Some("invalid_reconcile_config");
        return Ok(receipt);
    }
    let provider_count = spec.reference_kind.as_deref() == Some("duckdb")
        && spec.reference_env == [SHOPIFY_ORDERS_COUNT];
    let mut scoped = ReferenceEnv::new();
    for name in &spec.reference_env {
        validate_env_var_name(name)?;
        if let Some(value) = env.get(name).filter(|s| !s.trim().is_empty()) {
            scoped.insert(name.clone(), value.clone());
        } else if !provider_count {
            return Err(EngineError::MissingReferenceEnv);
        }
    }
    if spec.reference_kind.as_deref() == Some("bigquery")
        && !has_runner
        && !scoped.contains_key("GOOGLE_APPLICATION_CREDENTIALS")
    {
        return Err(EngineError::MissingReferenceEnv);
    }
    // Keep the manifest's closed key set. A single declared SHOPIFY_ORDERS_COUNT
    // in reference_env selects the optional count source for Shopify coverage.
    let mut checks = Vec::with_capacity(spec.checks.len());
    for check in &spec.checks {
        use ReconcileReference::*;
        let connector = manifest.connector(&check.connector);
        if let Some(c) = connector {
            ensure_destination_enabled(&c.destination)?;
        }
        let count = check.kind == ReconcileCheckKind::RowCountParity;
        let reference = if has_runner {
            Runner
        } else if spec.reference_kind.as_deref() == Some("bigquery") {
            BigQuery
        } else if provider_count {
            if count
                && scoped.contains_key(SHOPIFY_ORDERS_COUNT)
                && connector
                    .is_some_and(|c| matches!(c.provider.as_str(), "shopify" | "shopify_bulk"))
            {
                ProviderCount
            } else {
                Local
            }
        } else if !spec.reference_env.is_empty() {
            DuckDb
        } else {
            Local
        };
        let category = if count || check.kind == ReconcileCheckKind::IdentityCoverageParity {
            ReconcileCategory::ExtractionCompleteness
        } else if reference == Local {
            ReconcileCategory::InternalConsistency
        } else {
            ReconcileCategory::IndependentParity
        };
        checks.push(Check {
            spec: check,
            reference,
            category,
        });
    }
    let secrets = receipt_secrets(manifest, env);
    // A provider count is only as good as its collection time, when one is declared.
    if provider_count && scoped.contains_key(SHOPIFY_ORDERS_COUNT) {
        receipt.reference_freshness = orders_count_freshness(env);
    }
    let stale_count = receipt
        .reference_freshness
        .as_ref()
        .is_some_and(|freshness| !freshness.fresh());
    // Declared provenance binds every independent reference to its freshness window. A
    // reference without it can still prove coverage, never financial certification.
    receipt.reference_provenance = spec
        .reference_metadata
        .as_ref()
        .map(|meta| reference_provenance(meta, env, |text| scrub_str(text, &secrets)));
    let provenance = match &receipt.reference_provenance {
        None => Provenance::Missing,
        Some(p) if p.freshness.fresh() => Provenance::Fresh,
        Some(_) => Provenance::Stale,
    };
    let stale_metadata = provenance == Provenance::Stale;
    // A fresh collection time says nothing about which file was read. Bind the reference
    // DuckDB file to its declared digest: copy it once into a private snapshot, hash
    // exactly the copied bytes, and let checks open only that snapshot. A digest that
    // cannot be verified refuses the reference before DuckDB ever opens it.
    let reference_path = checks
        .iter()
        .any(|c| c.reference == ReconcileReference::DuckDb)
        .then(|| Path::new(&scoped[&spec.reference_env[0]]));
    let declared = spec
        .reference_metadata
        .as_ref()
        .and_then(|meta| meta.reference_sha256.as_ref());
    let pinned = match (reference_path, declared) {
        (Some(path), Some(declared)) => Some(expected_digest(declared, env).and_then(|expected| {
            pin_reference(path)
                .ok()
                .filter(|pin| pin.sha256() == expected)
        })),
        _ => None,
    };
    let reference_file = reference_path.map(|path| match &pinned {
        None => ReferenceFile::Live(path),
        Some(Some(pin)) => ReferenceFile::Pinned(pin),
        Some(None) => ReferenceFile::Refused,
    });
    let mut outcomes = evaluate(&checks, &scoped, reference_file);
    debug_assert_eq!(outcomes.len(), checks.len());
    // The snapshot alone fixes what was read; also require the source to be the same
    // quiescent generation so an operator-visible swap never certifies.
    let digest = match (reference_path, &pinned) {
        (None, _) => DigestBinding::NotRequired,
        (Some(_), None) => DigestBinding::Missing,
        (Some(path), Some(Some(pin))) if pin.source_unchanged(path) => {
            if let Some(provenance) = &mut receipt.reference_provenance {
                provenance.reference_sha256 = Some(pin.sha256().to_owned());
            }
            DigestBinding::Verified
        }
        (Some(_), Some(_)) => DigestBinding::Mismatch,
    };
    drop(pinned);
    let digest_mismatch = digest == DigestBinding::Mismatch;
    for (planned, outcome) in checks.iter().zip(&mut outcomes) {
        let (stale, reason) = match planned.reference {
            ReconcileReference::ProviderCount => (stale_count, None),
            ReconcileReference::Local => (false, None),
            ReconcileReference::DuckDb if digest_mismatch => {
                (true, Some(verification::GAP_DIGEST_MISMATCH))
            }
            _ => (stale_metadata, None),
        };
        if stale {
            *outcome = Outcome::new(Severity::StaleReference, false);
            outcome.reason = reason;
        }
    }
    let stale = stale_count || stale_metadata || digest_mismatch;
    // Deterministic receipts: sort by check name. The sort is stable, so checks that
    // share a name keep manifest declaration order. Completion order never matters.
    let mut paired: Vec<_> = checks.into_iter().zip(outcomes).collect();
    paired.sort_by(|(a, _), (b, _)| a.spec.name.cmp(&b.spec.name));
    let graded: Vec<_> = paired
        .iter()
        .map(|(planned, outcome)| Graded {
            connector: &planned.spec.connector,
            kind: planned.spec.kind,
            ok: outcome.severity == Severity::Ok,
            independent: outcome.independent,
        })
        .collect();
    (
        receipt.verification_level,
        receipt.financial_certification_gaps,
    ) = grade(&graded, provenance, digest);
    let mut statuses = HashMap::new();
    for (planned, outcome) in paired {
        let check = planned.spec;
        let worst = statuses.entry(&check.connector).or_insert(Severity::Ok);
        *worst = outcome.severity.max(*worst);
        receipt.checks.push(ReconcileCheckResult {
            connector: scrub_str(&check.connector, &secrets),
            name: scrub_str(&check.name, &secrets),
            kind: check.kind,
            category: planned.category,
            reference: planned.reference,
            status: outcome.severity.check_label(),
            reason: outcome.reason,
            buckets: outcome.buckets,
            identities: outcome.identities,
        });
    }
    let financially_verified = receipt.verification_level == VerificationLevel::FinanciallyVerified;
    if strict && !financially_verified {
        for status in statuses.values_mut() {
            *status = (*status).max(Severity::UnverifiedEmpty);
        }
    }
    let checked = Utc::now();
    if let Some(ledger) = ledger {
        for (connector, status) in &statuses {
            ledger.record_parity_status(connector, status.label(), checked)?;
        }
    }
    receipt.reason = None;
    receipt.checked_at_utc = Some(py_isoformat_utc(&checked));
    let worst = statuses.into_values().max().unwrap_or(Severity::Error);
    receipt.status = worst.label();
    if stale {
        receipt.reason = Some("stale_reference");
    } else if strict && worst == Severity::UnverifiedEmpty && !financially_verified {
        receipt.reason = Some("financial_verification_required");
    }
    Ok(receipt)
}

/// Strict mode with reconciliation disabled proves nothing: report `unverified`, and
/// overwrite any earlier parity status of every enabled connector in the ledger.
fn disabled_strict(
    manifest: &StoreManifest,
    ledger: Option<&SyncLedger>,
    mut receipt: ReconcileReceipt,
) -> Result<ReconcileReceipt, EngineError> {
    let checked = Utc::now();
    if let Some(ledger) = ledger {
        for connector in manifest.connectors.iter().filter(|c| c.enabled) {
            ledger.record_parity_status(
                &connector.name,
                Severity::UnverifiedEmpty.label(),
                checked,
            )?;
        }
    }
    receipt.status = Severity::UnverifiedEmpty.label();
    receipt.reason = Some("financial_verification_required");
    receipt.checked_at_utc = Some(py_isoformat_utc(&checked));
    receipt.financial_certification_gaps = vec![verification::GAP_RECONCILIATION_DISABLED];
    Ok(receipt)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parity_connections_use_exactly_one_duckdb_thread() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap().join("db.duckdb");
        Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE t AS SELECT 1 AS x; CHECKPOINT")
            .unwrap();
        let db = open_readonly_parity_db(&path).unwrap();
        let threads: i64 = db
            .query_row("SELECT current_setting('threads')", [], |r| r.get(0))
            .unwrap();
        assert_eq!(threads, 1);
        assert_eq!(duckdb_rows(&path, "SELECT x FROM t").unwrap().len(), 1);
    }
}
