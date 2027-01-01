//! Native read-only tenant healthcheck (drop-in for Python `deploy/healthcheck.py`).
//!
//! Opens the manifest with the strict validator and the ledger with
//! [`SyncLedger::open_read_only`] (shared `flock` on an existing sidecar only, `immutable=1`
//! or a private WAL index), so a probe never creates or modifies the ledger, its `-wal` /
//! `-shm` files or the lock sidecar.
//!
//! Freshness is judged strictly per connector from its own last *verified* success
//! ([`ConnectorState::last_successful_sync`]); `sync_runs` only dates the ledger for the
//! never-attempted startup grace window and is never borrowed as freshness evidence.

use std::collections::{BTreeMap, HashMap};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use archway_data_core::pyfmt::py_isoformat_utc;
use archway_data_core::{CoreError, HEALTH_SCHEMA, refuse_symlink};
use archway_data_ledger::{
    ConnectorState, LEDGER_FILENAME, LedgerError, SyncLedger, parse_iso_utc,
};
use archway_data_manifest::{ManifestError, StoreManifest, load_manifest};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Map, Value, json};

/// Healthy.
pub const EXIT_HEALTHY: i32 = 0;
/// Degraded or unhealthy.
pub const EXIT_UNHEALTHY: i32 = 1;
/// Misconfigured (cannot judge health).
pub const EXIT_MISCONFIGURED: i32 = 2;

const LOCK_WAIT: Duration = Duration::from_secs(5);
const MAX_FAILURES_BOUNDS: (u32, u32) = (1, 1000);
const MAX_LAG_BOUNDS: (u64, u64) = (60, 30 * 86_400);

/// Healthcheck thresholds.
#[derive(Debug, Clone, PartialEq)]
pub struct HealthOptions {
    /// Consecutive failures that mark a connector unhealthy (default `3`).
    pub max_failures: u32,
    /// Optional freshness ceiling measured from each connector's last verified success.
    pub max_lag_seconds: Option<u64>,
    /// Evaluation instant (defaults to now; tests pin it).
    pub now: Option<DateTime<Utc>>,
}

impl Default for HealthOptions {
    fn default() -> Self {
        HealthOptions {
            max_failures: 3,
            max_lag_seconds: None,
            now: None,
        }
    }
}

fn env_bound(
    env: &HashMap<String, String>,
    name: &str,
    lo: u64,
    hi: u64,
) -> Result<Option<u64>, String> {
    let Some(raw) = env.get(name).filter(|v| !v.is_empty()) else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    let digits = trimmed.strip_prefix(['+', '-']).unwrap_or(trimmed);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit() || b == b'_') {
        return Err(format!("{name} must be an integer"));
    }
    let value: i128 = trimmed
        .replace('_', "")
        .parse()
        .map_err(|_| format!("{name} must be an integer"))?;
    if value < i128::from(lo) || value > i128::from(hi) {
        return Err(format!("{name} must be in [{lo}, {hi}]"));
    }
    Ok(Some(value as u64))
}

impl HealthOptions {
    /// Read `ARCHWAY_HEALTH_MAX_FAILURES` (`[1, 1000]`) and `ARCHWAY_HEALTH_MAX_LAG_SECONDS`
    /// (`[60, 2592000]`) exactly like the Python healthcheck. Errors are misconfiguration
    /// reasons naming the variable (never its value).
    pub fn from_env(env: &HashMap<String, String>) -> Result<Self, String> {
        let (flo, fhi) = MAX_FAILURES_BOUNDS;
        let max_failures = env_bound(
            env,
            "ARCHWAY_HEALTH_MAX_FAILURES",
            u64::from(flo),
            u64::from(fhi),
        )?
        .map_or(3, |v| v as u32);
        let max_lag_seconds = env_bound(
            env,
            "ARCHWAY_HEALTH_MAX_LAG_SECONDS",
            MAX_LAG_BOUNDS.0,
            MAX_LAG_BOUNDS.1,
        )?;
        Ok(HealthOptions {
            max_failures,
            max_lag_seconds,
            now: None,
        })
    }
}

/// One connector row in the health report (names and counters only).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ConnectorHealthRow {
    /// Connector name.
    pub name: String,
    /// Enabled flag.
    pub enabled: bool,
    /// Ledger consecutive failures.
    pub consecutive_failures: i64,
    /// Last recorded status (`None` when never attempted).
    pub last_sync_status: Option<String>,
    /// Seconds since the last verified success, rounded to 0.1s (`None` if none/unparseable).
    pub lag_seconds: Option<f64>,
}

/// `archway.sync-health/1` document.
#[derive(Debug, Clone, PartialEq)]
pub struct HealthReport {
    /// Evaluation instant (`datetime.isoformat()`).
    pub checked_at_utc: String,
    /// `healthy`, `degraded`, `unhealthy` or `misconfigured`.
    pub status: String,
    /// Human-readable reasons (connector names, thresholds; never env values).
    pub reasons: Vec<String>,
    /// Merchant id (present once the manifest validated).
    pub merchant_id: Option<String>,
    /// Validation mode (`archway_sync`: the strict validator ran).
    pub manifest_validation: Option<String>,
    /// Effective failure threshold.
    pub max_failures: Option<u32>,
    /// Effective lag threshold (outer `Some` once the manifest validated).
    pub max_lag_seconds: Option<Option<u64>>,
    /// Per-connector rows (present once the ledger was read).
    pub connectors: Option<Vec<ConnectorHealthRow>>,
}

impl HealthReport {
    fn new(now: DateTime<Utc>) -> Self {
        HealthReport {
            checked_at_utc: py_isoformat_utc(&now),
            status: String::new(),
            reasons: Vec::new(),
            merchant_id: None,
            manifest_validation: None,
            max_failures: None,
            max_lag_seconds: None,
            connectors: None,
        }
    }

    /// The report as a JSON object with sorted keys (Python `sort_keys=True`).
    pub fn to_value(&self) -> Value {
        let mut m: BTreeMap<&str, Value> = BTreeMap::new();
        m.insert("schema", json!(HEALTH_SCHEMA));
        m.insert("checked_at_utc", json!(self.checked_at_utc));
        m.insert("status", json!(self.status));
        m.insert("reasons", json!(self.reasons));
        if let Some(v) = &self.merchant_id {
            m.insert("merchant_id", json!(v));
        }
        if let Some(v) = &self.manifest_validation {
            m.insert("manifest_validation", json!(v));
        }
        if let Some(v) = self.max_failures {
            m.insert("max_failures", json!(v));
        }
        if let Some(v) = self.max_lag_seconds {
            m.insert("max_lag_seconds", json!(v));
        }
        if let Some(rows) = &self.connectors {
            let rows: Vec<Value> = rows
                .iter()
                .map(|r| {
                    let mut o = Map::new();
                    o.insert("consecutive_failures".into(), json!(r.consecutive_failures));
                    o.insert("enabled".into(), json!(r.enabled));
                    o.insert("lag_seconds".into(), json!(r.lag_seconds));
                    o.insert("last_sync_status".into(), json!(r.last_sync_status));
                    o.insert("name".into(), json!(r.name));
                    Value::Object(o)
                })
                .collect();
            m.insert("connectors", Value::Array(rows));
        }
        Value::Object(m.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    }

    /// One compact JSON line (Python `separators=(",", ":")`, sorted keys).
    pub fn to_json_line(&self) -> String {
        serde_json::to_string(&self.to_value()).unwrap_or_else(|_| "{}".into())
    }

    /// Whether the tenant is healthy.
    pub fn is_healthy(&self) -> bool {
        self.status == "healthy"
    }
}

impl Serialize for HealthReport {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_value().serialize(serializer)
    }
}

/// Load and strictly validate the manifest, then evaluate tenant health.
///
/// Returns `(exit_code, report)`: `0` healthy, `1` degraded/unhealthy, `2` misconfigured.
pub fn healthcheck(manifest_path: &Path, opts: &HealthOptions) -> (i32, HealthReport) {
    let now = opts.now.unwrap_or_else(Utc::now);
    if let Err(reason) = validate_options(opts) {
        return misconfigured(now, reason);
    }
    let manifest = match std::fs::symlink_metadata(manifest_path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return misconfigured(now, "manifest file does not exist".into());
        }
        Err(_) => return misconfigured(now, "manifest file cannot be inspected".into()),
        Ok(_) => match load_manifest(manifest_path) {
            Ok(m) => m,
            Err(e) => return misconfigured(now, strict_failure(&e)),
        },
    };
    healthcheck_manifest(
        &manifest,
        &HealthOptions {
            now: Some(now),
            ..opts.clone()
        },
    )
}

/// Resolve the manifest (`manifest_arg` or `ARCHWAY_SYNC_MANIFEST`) and thresholds from
/// `env`, then evaluate — the full CLI contract of `healthcheck.py`.
pub fn healthcheck_from_env(
    manifest_arg: Option<&Path>,
    env: &HashMap<String, String>,
) -> (i32, HealthReport) {
    let now = Utc::now();
    let opts = match HealthOptions::from_env(env) {
        Ok(o) => o,
        Err(reason) => return misconfigured(now, reason),
    };
    if let Some(mode) = env.get("ARCHWAY_HEALTH_STRICT_MANIFEST")
        && !["auto", "0", "1"].contains(&mode.as_str())
    {
        return misconfigured(
            now,
            "ARCHWAY_HEALTH_STRICT_MANIFEST must be auto, 0, or 1".into(),
        );
    }
    let path: PathBuf = match manifest_arg {
        Some(p) => p.to_path_buf(),
        None => match env.get("ARCHWAY_SYNC_MANIFEST").filter(|v| !v.is_empty()) {
            Some(p) => PathBuf::from(p),
            None => {
                return misconfigured(
                    now,
                    "no manifest: pass --manifest or set ARCHWAY_SYNC_MANIFEST".into(),
                );
            }
        },
    };
    healthcheck(
        &path,
        &HealthOptions {
            now: Some(now),
            ..opts
        },
    )
}

fn validate_options(opts: &HealthOptions) -> Result<(), String> {
    let (lo, hi) = MAX_FAILURES_BOUNDS;
    if !(lo..=hi).contains(&opts.max_failures) {
        return Err(format!(
            "ARCHWAY_HEALTH_MAX_FAILURES must be in [{lo}, {hi}]"
        ));
    }
    if let Some(lag) = opts.max_lag_seconds
        && !(MAX_LAG_BOUNDS.0..=MAX_LAG_BOUNDS.1).contains(&lag)
    {
        return Err(format!(
            "ARCHWAY_HEALTH_MAX_LAG_SECONDS must be in [{}, {}]",
            MAX_LAG_BOUNDS.0, MAX_LAG_BOUNDS.1
        ));
    }
    Ok(())
}

fn strict_failure(e: &ManifestError) -> String {
    let msg: String = e.to_string().chars().take(200).collect();
    format!("manifest failed strict validation: {msg}")
}

fn misconfigured(now: DateTime<Utc>, reason: String) -> (i32, HealthReport) {
    let mut report = HealthReport::new(now);
    report.status = "misconfigured".into();
    report.reasons = vec![reason];
    (EXIT_MISCONFIGURED, report)
}

/// Read-only snapshot of the ledger used by the healthcheck and `/metrics`.
#[derive(Debug, Clone)]
pub(crate) struct LedgerSnapshot {
    pub states: HashMap<String, ConnectorState>,
    /// Oldest evidence that the ledger existed (file times and recorded timestamps).
    pub origin: Option<DateTime<Utc>>,
}

fn file_times(meta: &std::fs::Metadata) -> Vec<DateTime<Utc>> {
    let mut out = Vec::new();
    for (secs, nanos) in [
        (meta.mtime(), meta.mtime_nsec()),
        (meta.ctime(), meta.ctime_nsec()),
    ] {
        if let Some(t) = DateTime::from_timestamp(secs, nanos.clamp(0, 999_999_999) as u32) {
            out.push(t);
        }
    }
    if let Ok(birth) = meta.created() {
        let t: DateTime<Utc> = birth.into();
        if t.timestamp() > 0 {
            out.push(t);
        }
    }
    out
}

/// Open the ledger read-only and snapshot it. Errors are `unhealthy` reasons.
pub(crate) fn read_ledger(state_root: &Path) -> Result<LedgerSnapshot, String> {
    let db_path = state_root.join(LEDGER_FILENAME);
    let wal = sidecar(&db_path, "-wal");
    let lock = sidecar(&db_path, archway_data_core::LOCK_SIDECAR_SUFFIX);
    for (path, label) in [
        (state_root, "state_root"),
        (db_path.as_path(), LEDGER_FILENAME),
    ] {
        refuse_symlink(path).map_err(|_| format!("{label} must not be a symlink"))?;
    }
    let db_meta = match std::fs::symlink_metadata(&db_path) {
        Ok(m) if m.file_type().is_file() => m,
        _ => return Err("ledger does not exist yet".into()),
    };
    for path in [&wal, &lock] {
        refuse_symlink(path).map_err(|_| {
            format!(
                "{} must not be a symlink",
                path.file_name()
                    .map(|n| n.to_string_lossy())
                    .unwrap_or_default()
            )
        })?;
    }
    let map_err = |e: LedgerError| match e {
        LedgerError::Core(CoreError::LockTimeout(_)) => "ledger lock busy".to_string(),
        LedgerError::Core(CoreError::Symlink(_)) => "ledger path must not be a symlink".to_string(),
        _ => "ledger is not readable".to_string(),
    };
    let ledger = SyncLedger::open_with(state_root, LOCK_WAIT, true).map_err(map_err)?;
    let states = ledger.list_connector_states().map_err(map_err)?;
    let recorded = ledger.oldest_recorded_timestamp_utc().map_err(map_err)?;
    let origin = file_times(&db_meta).into_iter().chain(recorded).min();
    Ok(LedgerSnapshot {
        states: states
            .into_iter()
            .map(|s| (s.connector_name.clone(), s))
            .collect(),
        origin,
    })
}

fn sidecar(db_path: &Path, suffix: &str) -> PathBuf {
    let mut s = db_path.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

/// Seconds since a stored success timestamp: `None` when absent, `+inf` when unparseable.
pub(crate) fn lag_seconds(completed: Option<&str>, now: DateTime<Utc>) -> Option<f64> {
    let raw = completed.filter(|s| !s.is_empty())?;
    match parse_iso_utc(raw) {
        Some(t) => Some(((now - t).num_microseconds().unwrap_or(i64::MAX) as f64 / 1e6).max(0.0)),
        None => Some(f64::INFINITY),
    }
}

/// Evaluate an already-validated manifest (used by `/healthz`).
pub fn healthcheck_manifest(manifest: &StoreManifest, opts: &HealthOptions) -> (i32, HealthReport) {
    let now = opts.now.unwrap_or_else(Utc::now);
    if let Err(reason) = validate_options(opts) {
        return misconfigured(now, reason);
    }
    let mut report = HealthReport::new(now);
    report.merchant_id = Some(manifest.merchant_id.clone());
    report.manifest_validation = Some("archway_sync".into());
    report.max_failures = Some(opts.max_failures);
    report.max_lag_seconds = Some(opts.max_lag_seconds);
    let snapshot = match read_ledger(&manifest.state_root) {
        Ok(s) => s,
        Err(reason) => {
            report.status = "unhealthy".into();
            report.reasons = vec![reason];
            return (EXIT_UNHEALTHY, report);
        }
    };
    let ledger_age = snapshot
        .origin
        .map(|o| ((now - o).num_milliseconds() as f64 / 1e3).max(0.0))
        .unwrap_or(0.0);
    let max_failures = i64::from(opts.max_failures);
    let mut reasons = Vec::new();
    let mut rows = Vec::new();
    for connector in &manifest.connectors {
        let name = &connector.name;
        let state = snapshot.states.get(name);
        let failures = state.map_or(0, |s| s.consecutive_failures);
        let status = state
            .and_then(|s| s.last_sync_status.clone())
            .filter(|s| !s.is_empty());
        let last_ok = state.and_then(ConnectorState::last_successful_sync);
        let lag = lag_seconds(last_ok, now);
        let never_attempted = last_ok.is_none() && status.is_none();
        let incomplete = status.as_deref() == Some("incomplete");
        rows.push(ConnectorHealthRow {
            name: name.clone(),
            enabled: connector.enabled,
            consecutive_failures: failures,
            last_sync_status: status,
            lag_seconds: lag
                .filter(|l| l.is_finite())
                .map(|l| (l * 10.0).round() / 10.0),
        });
        if !connector.enabled {
            continue;
        }
        if failures >= max_failures {
            reasons.push(format!(
                "{name}: consecutive_failures {failures} >= {max_failures}"
            ));
        }
        // A truncated load left the destination behind its source, even on a first failure.
        if incomplete {
            reasons.push(format!("{name}: last sync incomplete (sync_truncated)"));
        }
        let Some(max_lag) = opts.max_lag_seconds else {
            continue;
        };
        match lag {
            Some(l) => {
                if l > max_lag as f64 {
                    reasons.push(format!("{name}: freshness lag exceeds {max_lag}s"));
                }
            }
            None if never_attempted => {
                // Startup grace: a brand-new ledger gets one max_lag window for the first backfill.
                if ledger_age > max_lag as f64 {
                    reasons.push(format!("{name}: never synced within {max_lag}s"));
                }
            }
            None => reasons.push(format!(
                "{name}: no verified successful sync within {max_lag}s"
            )),
        }
    }
    report.connectors = Some(rows);
    let code = if reasons.is_empty() {
        EXIT_HEALTHY
    } else {
        EXIT_UNHEALTHY
    };
    report.status = if reasons.is_empty() {
        "healthy"
    } else {
        "degraded"
    }
    .into();
    report.reasons = reasons;
    (code, report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_thresholds_follow_python_bounds() {
        let env = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let o = HealthOptions::from_env(&env(&[])).unwrap();
        assert_eq!((o.max_failures, o.max_lag_seconds), (3, None));
        let o = HealthOptions::from_env(&env(&[
            ("ARCHWAY_HEALTH_MAX_FAILURES", " 5 "),
            ("ARCHWAY_HEALTH_MAX_LAG_SECONDS", "3600"),
        ]))
        .unwrap();
        assert_eq!((o.max_failures, o.max_lag_seconds), (5, Some(3600)));
        assert!(HealthOptions::from_env(&env(&[("ARCHWAY_HEALTH_MAX_FAILURES", "0")])).is_err());
        assert!(
            HealthOptions::from_env(&env(&[("ARCHWAY_HEALTH_MAX_LAG_SECONDS", "59")])).is_err()
        );
        assert!(HealthOptions::from_env(&env(&[("ARCHWAY_HEALTH_MAX_FAILURES", "x")])).is_err());
    }

    #[test]
    fn lag_parses_and_flags_garbage() {
        let now = parse_iso_utc("2026-01-01T01:00:00+00:00").unwrap();
        assert_eq!(
            lag_seconds(Some("2026-01-01T00:00:00+00:00"), now),
            Some(3600.0)
        );
        assert_eq!(lag_seconds(Some("2026-01-01T02:00:00Z"), now), Some(0.0));
        assert_eq!(lag_seconds(Some("garbage"), now), Some(f64::INFINITY));
        assert_eq!(lag_seconds(None, now), None);
    }
}
