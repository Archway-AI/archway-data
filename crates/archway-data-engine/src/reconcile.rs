//! SP1 parity checks. Only labels and status cross the receipt boundary.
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
use num_bigint::BigInt;
use rust_decimal::Decimal;
use serde::Serialize;
use wait_timeout::ChildExt;

use crate::{
    EngineError, check_source,
    sql_guard::{Dialect, parse_readonly_query},
};

pub type ReferenceRows = Vec<Vec<Value>>;
pub type ReferenceEnv = HashMap<String, String>;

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
    pub checks: Vec<ReconcileCheckResult>,
}

/// What a passing reconciliation proves, weakest to strongest. A receipt whose status is
/// not `ok` is always [`VerificationLevel::Unverified`]. A multi-connector receipt carries
/// the weakest level any participating connector reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationLevel {
    /// A check failed, was stale or skipped, or nothing ran.
    Unverified,
    /// Every check passed, with no independent count.
    InternallyConsistent,
    /// An independent or provider count confirmed coverage. No independent money parity.
    CoverageVerified,
    /// An independent count and an independent `money_parity` check both passed.
    FinanciallyVerified,
}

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
    fn fresh(&self) -> bool {
        self.status == "fresh"
    }
}

/// Read the optional collection time of [`SHOPIFY_ORDERS_COUNT`] from `env`.
fn orders_count_freshness(env: &ReferenceEnv) -> Option<ReferenceFreshness> {
    let raw = env.get(SHOPIFY_ORDERS_COUNT_COLLECTED_AT).map(|v| v.trim());
    let max_age_text = env
        .get(SHOPIFY_ORDERS_COUNT_MAX_AGE_SECONDS)
        .map(|v| v.trim());
    // A present but blank value is malformed, never omitted: the parsers below reject "".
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
    let now = Utc::now();
    // RFC 3339 with a zero UTC offset, not in the future.
    let collected = raw
        .and_then(|raw| chrono::DateTime::parse_from_rfc3339(raw).ok())
        .filter(|at| at.offset().local_minus_utc() == 0)
        .map(|at| at.with_timezone(&Utc))
        .filter(|at| (*at - now).num_seconds() <= REFERENCE_CLOCK_SKEW_SECONDS);
    let malformed = ReferenceFreshness {
        source: SHOPIFY_ORDERS_COUNT,
        status: "malformed",
        collected_at_utc: None,
        max_age_seconds: max_age,
        age_seconds: None,
    };
    let (Some(collected), Some(max_age)) = (collected, max_age) else {
        return Some(malformed);
    };
    let age = u64::try_from((now - collected).num_seconds()).unwrap_or(0);
    Some(ReferenceFreshness {
        source: SHOPIFY_ORDERS_COUNT,
        status: if age > max_age { "stale" } else { "fresh" },
        collected_at_utc: Some(collected.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)),
        max_age_seconds: Some(max_age),
        age_seconds: Some(age),
    })
}

#[derive(Debug, Serialize)]
pub struct ReconcileCheckResult {
    pub connector: String,
    pub name: String,
    pub kind: ReconcileCheckKind,
    pub category: ReconcileCategory,
    pub reference: ReconcileReference,
    pub status: &'static str,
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

/// A check's severity and whether its reference was independent of the raw database.
type Outcome = (Severity, bool);

/// Read-only parity connection limited to **one** DuckDB worker thread, so at most
/// [`MAX_RECONCILE_PARALLELISM`] concurrent checks use at most that many DuckDB threads
/// in total (DuckDB otherwise defaults to one thread per core per connection).
fn open_readonly_parity_db(path: &Path) -> Result<Connection, EngineError> {
    check_source(path)?;
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)?
        .enable_external_access(false)?
        .enable_autoload_extension(false)?
        .threads(1)?;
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

fn number(value: &Value) -> Option<String> {
    Some(match value {
        Value::TinyInt(v) => v.to_string(),
        Value::SmallInt(v) => v.to_string(),
        Value::Int(v) => v.to_string(),
        Value::BigInt(v) => v.to_string(),
        Value::HugeInt(v) => v.to_string(),
        Value::UTinyInt(v) => v.to_string(),
        Value::USmallInt(v) => v.to_string(),
        Value::UInt(v) => v.to_string(),
        Value::UBigInt(v) => v.to_string(),
        Value::UHugeInt(v) => v.to_string(),
        Value::Decimal(v) => v.to_string(),
        Value::Float(v) if v.is_finite() => f64::from(*v).to_string(),
        Value::Double(v) if v.is_finite() => v.to_string(),
        _ => return None,
    })
}

fn scalar(rows: &ReferenceRows) -> Result<String, EngineError> {
    if let [row] = rows.as_slice()
        && let [value] = row.as_slice()
    {
        return match value {
            Value::Text(text) => Ok(text.trim().to_owned()),
            _ => number(value).ok_or(EngineError::InvalidInput),
        };
    }
    Err(EngineError::InvalidInput)
}

// DuckDB DECIMAL(38,s) exceeds rust_decimal's 96-bit coefficient. Compare
// scaled integers when either conversion or the subtraction would round.
fn wide_number(text: &str) -> Result<(BigInt, i32), EngineError> {
    let invalid = || EngineError::InvalidInput;
    let (base, exponent) = match text.split_once(['e', 'E']) {
        Some((base, exp)) => (base, exp.parse::<i32>().map_err(|_| invalid())?),
        None => (text, 0),
    };
    let (whole, fraction) = base.split_once('.').unwrap_or((base, ""));
    if base.len() > 1024
        || exponent.unsigned_abs() > 1024
        || !fraction.bytes().all(|c| c.is_ascii_digit())
    {
        return Err(invalid());
    }
    let digits = format!("{whole}{fraction}");
    let value = digits.parse::<BigInt>().map_err(|_| invalid())?;
    Ok((value, fraction.len() as i32 - exponent))
}

fn compare(left: &str, right: &str, tolerance: &str, counts: bool) -> Result<bool, EngineError> {
    let parse = Decimal::from_str_exact;
    if let (Ok(a), Ok(b), Ok(t)) = (parse(left), parse(right), parse(tolerance)) {
        if t < Decimal::ZERO
            || (counts
                && [a, b]
                    .iter()
                    .any(|v| *v < Decimal::ZERO || !v.fract().is_zero()))
        {
            return Err(EngineError::InvalidInput);
        }
        if let Some(diff) = a.checked_sub(b)
            && diff.scale() == a.scale().max(b.scale())
        {
            return Ok(diff.abs() <= t);
        }
    }
    let (a, b, t) = (
        wide_number(left)?,
        wide_number(right)?,
        wide_number(tolerance)?,
    );
    let scale = 0.max(a.1).max(b.1).max(t.1);
    let factor = |n| BigInt::from(10).pow(n as u32);
    let [a, b, t] = [a, b, t].map(|(v, s)| v * factor(scale - s));
    if t < BigInt::ZERO
        || (counts
            && [&a, &b]
                .iter()
                .any(|&v| v < &BigInt::ZERO || v % factor(scale) != BigInt::ZERO))
    {
        return Err(EngineError::InvalidInput);
    }
    Ok(if a >= b { a - b } else { b - a } <= t)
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
    let tolerance = if counts {
        0.0
    } else {
        check.tolerance.unwrap_or(0.0)
    };
    if !tolerance.is_finite() || tolerance < 0.0 {
        return Err(EngineError::InvalidInput);
    }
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

fn run_check(
    manifest: &StoreManifest,
    planned: &Check<'_>,
    scoped: &ReferenceEnv,
    runner: Option<&dyn ReferenceRunner>,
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
            let other = Path::new(&scoped[&manifest.reconcile.reference_env[0]]);
            let rows = duckdb_rows(other, &reference_query.to_string())?;
            let raw = path.metadata()?;
            let reference = other.metadata()?;
            let independent = (raw.dev(), raw.ino()) != (reference.dev(), reference.ino());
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
                    return Ok((Severity::Mismatch, true));
                }
            }
            if check.reference_sql.is_none() {
                return if confirmed {
                    Ok((Severity::Ok, true))
                } else {
                    Err(EngineError::InvalidInput)
                };
            }
            (duckdb_rows(&path, &reference_query.to_string())?, confirmed)
        }
    };
    if !matches(check, &local, &reference, planned.reference == BigQuery)? {
        return Ok((Severity::Mismatch, independent));
    }
    let coverage = check.kind == ReconcileCheckKind::RowCountParity
        || (local.len() == 1 && projects_count(&local_query));
    if !independent
        && (local.is_empty() || (coverage && compare(&scalar(&local)?, "0", "0", true)?))
    {
        return Ok((Severity::UnverifiedEmpty, false));
    }
    Ok((Severity::Ok, independent))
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
    let mut out = vec![(Severity::Error, false); checks.len()];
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
/// `financial_verification_required`, and the ledger records `unverified`.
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
        Some(runner) => reconcile(manifest, env, ledger, true, strict, |checks, scoped| {
            checks
                .iter()
                .map(|check| {
                    run_check(manifest, check, scoped, Some(runner))
                        .unwrap_or((Severity::Error, false))
                })
                .collect()
        }),
        None => {
            // Local DuckDB references run in parallel; BigQuery stays one query at a time
            // so this entry point never multiplies remote quota use.
            let options = if manifest.reconcile.reference_kind.as_deref() == Some("bigquery") {
                ReconcileOptions::sequential()
            } else {
                ReconcileOptions::default()
            };
            reconcile_with_options(manifest, env, ledger, None, &options, strict)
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
    reconcile_with_options(manifest, env, ledger, reference_runner, options, false)
}

fn reconcile_with_options(
    manifest: &StoreManifest,
    env: &ReferenceEnv,
    ledger: Option<&SyncLedger>,
    reference_runner: Option<&(dyn ReferenceRunner + Sync)>,
    options: &ReconcileOptions,
    strict: bool,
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
        |checks, scoped| {
            evaluate_parallel(checks, max_parallel, |check| {
                let runner = reference_runner.map(|r| r as &dyn ReferenceRunner);
                run_check(manifest, check, scoped, runner).unwrap_or((Severity::Error, false))
            })
        },
    )
}

fn reconcile(
    manifest: &StoreManifest,
    env: &ReferenceEnv,
    ledger: Option<&SyncLedger>,
    has_runner: bool,
    strict: bool,
    evaluate: impl FnOnce(&[Check<'_>], &ReferenceEnv) -> Vec<Outcome>,
) -> Result<ReconcileReceipt, EngineError> {
    let spec = &manifest.reconcile;
    let mut receipt = ReconcileReceipt {
        schema: RECONCILE_RECEIPT_SCHEMA,
        status: "skipped",
        reason: Some("disabled"),
        checked_at_utc: None,
        verification_level: VerificationLevel::Unverified,
        reference_freshness: None,
        checks: Vec::new(),
    };
    if !spec.enabled {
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
        let category = if count {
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
    let stale = receipt
        .reference_freshness
        .as_ref()
        .is_some_and(|freshness| !freshness.fresh());
    let mut outcomes = evaluate(&checks, &scoped);
    debug_assert_eq!(outcomes.len(), checks.len());
    for (planned, outcome) in checks.iter().zip(&mut outcomes) {
        if stale && planned.reference == ReconcileReference::ProviderCount {
            *outcome = (Severity::StaleReference, false);
        }
    }
    // Deterministic receipts: sort by check name. The sort is stable, so checks that
    // share a name keep manifest declaration order. Completion order never matters.
    let mut paired: Vec<_> = checks.into_iter().zip(outcomes).collect();
    paired.sort_by(|(a, _), (b, _)| a.spec.name.cmp(&b.spec.name));
    receipt.verification_level = verification_level(&paired);
    let mut statuses = HashMap::new();
    for (planned, (severity, _)) in paired {
        let check = planned.spec;
        let worst = statuses.entry(&check.connector).or_insert(Severity::Ok);
        *worst = severity.max(*worst);
        receipt.checks.push(ReconcileCheckResult {
            connector: scrub_str(&check.connector, &secrets),
            name: scrub_str(&check.name, &secrets),
            kind: check.kind,
            category: planned.category,
            reference: planned.reference,
            status: severity.check_label(),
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

/// Grade what the checks prove. Only an all-`ok` run earns more than `unverified`.
/// Each connector is graded on its own checks, and the receipt takes the weakest grade:
/// one connector's count never vouches for another connector's money.
fn verification_level(results: &[(Check<'_>, Outcome)]) -> VerificationLevel {
    if results.is_empty() || results.iter().any(|(_, (s, _))| *s != Severity::Ok) {
        return VerificationLevel::Unverified;
    }
    // Independent means a provider count, BigQuery, a runner or another DuckDB file.
    let mut connectors: HashMap<&str, (bool, bool)> = HashMap::new();
    for (c, (_, independent)) in results {
        let (coverage, money) = connectors.entry(c.spec.connector.as_str()).or_default();
        if *independent {
            *coverage |= c.spec.kind == ReconcileCheckKind::RowCountParity;
            *money |= c.spec.kind == ReconcileCheckKind::MoneyParity
                && c.category == ReconcileCategory::IndependentParity;
        }
    }
    connectors
        .into_values()
        .map(|evidence| match evidence {
            (true, true) => VerificationLevel::FinanciallyVerified,
            (true, false) => VerificationLevel::CoverageVerified,
            (false, _) => VerificationLevel::InternallyConsistent,
        })
        .min()
        .unwrap_or(VerificationLevel::Unverified)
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
