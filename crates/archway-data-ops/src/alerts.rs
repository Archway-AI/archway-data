//! Run receipts and the stateful incident webhook alerter (parity with Python
//! `archway_sync.receipts`).
//!
//! * [`write_sync_receipt`] writes `summary.json`, `summary.md` and `checksums.sha256`
//!   atomically (`0600`) inside `<receipt_dir>/<run_id>/`, scrubbing every secret before
//!   serialising and refusing symlinks and DuckDB artifacts.
//! * [`AlertManager`] keeps `{state_root}/alert-state.json` (`0600`, under an
//!   [`OperationLock`]) mapping `"{kind}:{connector}"` to a fingerprint of the incident's
//!   stable reason (its `diagnostic_code` or kind — never free-text error output). An
//!   incident alerts once when it opens or its reason changes, stays quiet on repeats and
//!   sends exactly one `resolved` alert on recovery. State only advances after an HTTP
//!   `2xx` delivery, so a failed delivery is retried on the next run.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use archway_data_core::pyfmt::{py_json_dumps_str_list, sha256_hex};
use archway_data_core::{
    OperationLock, SYNC_RECEIPT_SCHEMA, atomic_write_0600, lock_sidecar_path,
    read_regular_file_bounded, refuse_symlink, scrub_protocol_json, scrub_str, secret_variants,
};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{StoreManifest, validate_webhook_url};
use regex::Regex;
use serde_json::{Map, Value, json};

use crate::error::OpsError;
use crate::http::{blocking_client, timeout_duration};
use crate::pyjson::{dumps_pretty_sorted, dumps_sorted, py_str};

static RUN_ID_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$").expect("static regex"));

/// File name of the persisted incident state.
pub const ALERT_STATE_FILENAME: &str = "alert-state.json";
const MAX_ALERT_STATE_BYTES: usize = 1024 * 1024;
const ALERT_LOCK_TIMEOUT: Duration = Duration::from_secs(30);

/// Paths and digests of a written receipt.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ReceiptPaths {
    /// `<receipt_dir>/<run_id>`.
    pub run_dir: PathBuf,
    /// `summary.json`.
    pub json_path: PathBuf,
    /// `summary.md`.
    pub markdown_path: PathBuf,
    /// `checksums.sha256`.
    pub checksums_path: PathBuf,
    /// SHA-256 of `summary.json`.
    pub json_sha256: String,
    /// SHA-256 of `summary.md`.
    pub markdown_sha256: String,
}

fn ensure_safe_dir(path: &Path, label: &str) -> Result<(), OpsError> {
    use std::os::unix::fs::PermissionsExt;
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(path)
                .map_err(|e| OpsError::io(format!("cannot create {label}"), e))?;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700));
            std::fs::symlink_metadata(path)
                .map_err(|e| OpsError::io(format!("cannot inspect {label}"), e))?
        }
        Err(e) => {
            return Err(OpsError::Receipt(format!(
                "{label} cannot be inspected safely: {e}"
            )));
        }
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(OpsError::Receipt(format!(
            "{label} must be a real directory without symlinks"
        )));
    }
    Ok(())
}

fn write_text_0600(target: &Path, content: &str) -> Result<String, OpsError> {
    if let Ok(meta) = std::fs::symlink_metadata(target)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        let name = target
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        return Err(OpsError::Receipt(format!(
            "receipt target must not be a symlink: {name}"
        )));
    }
    atomic_write_0600(target, content.as_bytes())?;
    Ok(sha256_hex(content.as_bytes()))
}

fn render_markdown(summary: &Value) -> String {
    let get = |k: &str| summary.get(k);
    let mut lines = vec![
        format!(
            "# Archway Sync Receipt — `{}`",
            py_str(get("run_id"), "unknown")
        ),
        String::new(),
        format!("- **Merchant:** `{}`", py_str(get("merchant_id"), "")),
        format!("- **Mode:** `{}`", py_str(get("mode"), "")),
        format!("- **Status:** `{}`", py_str(get("status"), "")),
        format!(
            "- **Started (UTC):** `{}`",
            py_str(get("started_at_utc"), "")
        ),
        format!(
            "- **Finished (UTC):** `{}`",
            py_str(get("finished_at_utc"), "")
        ),
        format!(
            "- **Total Wall Time:** `{}s`",
            py_str(get("total_wall_seconds"), "0")
        ),
        format!(
            "- **Connectors:** `{}` ok / `{}` failed / `{}` incomplete / `{}` skipped",
            py_str(get("connectors_ok"), "0"),
            py_str(get("connectors_failed"), "0"),
            py_str(get("connectors_incomplete"), "0"),
            py_str(get("connectors_skipped"), "0")
        ),
        String::new(),
        "| Connector | Provider | Status | Elapsed (s) | Transform | Error |".into(),
        "|---|---|---|---:|---|---|".into(),
    ];
    for c in get("connectors")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let tx_desc = match c.get("transform") {
            Some(Value::Object(tx)) => {
                py_str(tx.get("transform_mode").or_else(|| tx.get("status")), "-")
            }
            _ => "-".into(),
        };
        let err = match c.get("error") {
            None | Some(Value::Null) => "-".to_string(),
            Some(Value::String(s)) if s.is_empty() => "-".to_string(),
            other => py_str(other, "-"),
        };
        let err: String = err
            .replace('\n', " ")
            .replace('|', "\\|")
            .chars()
            .take(120)
            .collect();
        lines.push(format!(
            "| `{}` | `{}` | `{}` | `{}` | `{}` | {} |",
            py_str(c.get("name"), ""),
            py_str(c.get("provider"), ""),
            py_str(c.get("status"), ""),
            py_str(c.get("elapsed_seconds"), "0"),
            tx_desc,
            err
        ));
    }
    lines.push(String::new());
    lines.join("\n")
}

/// Write an atomic `0600`, secret-scrubbed `archway.sync-receipt/1` run receipt.
pub fn write_sync_receipt(
    receipt_dir: &Path,
    receipt: &Value,
    secrets: &[String],
) -> Result<ReceiptPaths, OpsError> {
    let run_id = match receipt.get("run_id") {
        Some(Value::String(r)) if RUN_ID_RE.is_match(r) && !r.contains("..") => r.clone(),
        other => {
            let shown = other
                .map(|v| scrub_str(&v.to_string(), secrets))
                .unwrap_or_else(|| "None".into());
            return Err(OpsError::Receipt(format!(
                "invalid receipt run_id: {shown}"
            )));
        }
    };
    if !receipt.is_object() {
        return Err(OpsError::Receipt("receipt must be a JSON object".into()));
    }
    ensure_safe_dir(receipt_dir, "receipt_dir")?;
    let run_dir = receipt_dir.join(&run_id);
    ensure_safe_dir(&run_dir, "receipt run_dir")?;
    let entries =
        std::fs::read_dir(&run_dir).map_err(|e| OpsError::io("cannot list receipt run_dir", e))?;
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".duckdb") || name.ends_with(".duckdb.wal") {
            return Err(OpsError::Receipt(format!(
                "duckdb artifact refused inside receipt directory: {name}"
            )));
        }
    }
    // Scrub the object before serialising so redaction can never corrupt JSON syntax.
    // Protocol-aware: keys such as `status` / `connectors` and fixed enum values such as
    // `ok` / `failed` / `sync` survive a secret that happens to equal them.
    let mut clean = receipt.clone();
    scrub_protocol_json(&mut clean, secrets);
    if let Value::Object(map) = &mut clean {
        map.insert("schema".into(), json!(SYNC_RECEIPT_SCHEMA));
    }
    let clean_json = dumps_pretty_sorted(&clean) + "\n";
    let clean_md = scrub_str(&render_markdown(&clean), secrets);
    let json_path = run_dir.join("summary.json");
    let markdown_path = run_dir.join("summary.md");
    let checksums_path = run_dir.join("checksums.sha256");
    let json_sha256 = write_text_0600(&json_path, &clean_json)?;
    let markdown_sha256 = write_text_0600(&markdown_path, &clean_md)?;
    write_text_0600(
        &checksums_path,
        &format!("{json_sha256}  summary.json\n{markdown_sha256}  summary.md\n"),
    )?;
    Ok(ReceiptPaths {
        run_dir,
        json_path,
        markdown_path,
        checksums_path,
        json_sha256,
        markdown_sha256,
    })
}

/// Supported incident kinds.
pub const INCIDENT_KINDS: &[&str] = &[
    "sync_failure",
    "backfill_failure",
    "post_transform_failure",
    "parity_mismatch",
    "parity_unverified",
    "reconcile_error",
];

/// One delivery attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    /// `"{kind}:{connector}"`.
    pub key: String,
    /// `open` or `resolved`.
    pub status: String,
    /// Whether the webhook answered `2xx`.
    pub sent: bool,
    /// HTTP status, when a response arrived.
    pub http_status: Option<u16>,
    /// `transport_error` when no response arrived.
    pub reason: Option<String>,
}

impl Delivery {
    fn to_value(&self) -> Value {
        match (self.http_status, &self.reason) {
            (Some(code), _) => json!({"sent": self.sent, "http_status": code}),
            (None, reason) => json!({"sent": self.sent, "reason": reason}),
        }
    }
}

/// Result of one alert dispatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlertOutcome {
    /// Whether every attempted delivery succeeded (false when nothing was sent).
    pub sent: bool,
    /// Why nothing was attempted (`webhook_not_configured`, `webhook_env_unset`,
    /// `invalid_webhook_url`, `no_incident_change`).
    pub reason: Option<String>,
    /// Attempted deliveries in observation order.
    pub deliveries: Vec<Delivery>,
}

impl AlertOutcome {
    fn skipped(reason: &str) -> Self {
        AlertOutcome {
            sent: false,
            reason: Some(reason.into()),
            deliveries: Vec::new(),
        }
    }

    /// Python `send_failure_alert` return shape.
    pub fn to_value(&self) -> Value {
        match self.deliveries.as_slice() {
            [] => {
                json!({"sent": false, "reason": self.reason.as_deref().unwrap_or("no_incident_change")})
            }
            [one] => one.to_value(),
            many => {
                json!({"sent": self.sent, "results": many.iter().map(Delivery::to_value).collect::<Vec<_>>()})
            }
        }
    }
}

/// `(connector, kind, reason)`; `reason == None` is a confirmed recovery.
type Observation = (String, &'static str, Option<String>);

/// Stateful incident alerter for one tenant.
#[derive(Debug, Clone)]
pub struct AlertManager {
    state_root: PathBuf,
    merchant_id: String,
    webhook: Result<String, &'static str>,
    secrets: Vec<String>,
    timeout: Duration,
}

impl AlertManager {
    /// Resolve the webhook from `manifest.alert_webhook_url_env` in `env`. An unset or
    /// invalid webhook is not an error: dispatches report why nothing was sent.
    pub fn from_manifest(
        manifest: &StoreManifest,
        env: &std::collections::HashMap<String, String>,
        secrets: &[String],
    ) -> Self {
        let webhook = match &manifest.alert_webhook_url_env {
            None => Err("webhook_not_configured"),
            Some(var) => match env.get(var).map(|v| v.trim()).filter(|v| !v.is_empty()) {
                None => Err("webhook_env_unset"),
                Some(raw) => Ok(raw.to_string()),
            },
        };
        Self::build(
            manifest.state_root.clone(),
            manifest.merchant_id.clone(),
            webhook,
            secrets,
            Duration::from_secs(10),
        )
    }

    /// Explicit constructor (`timeout_seconds` in `(0, 300]`, fractions preserved).
    pub fn new(
        state_root: impl Into<PathBuf>,
        merchant_id: impl Into<String>,
        webhook_url: &str,
        secrets: &[String],
        timeout_seconds: f64,
    ) -> Result<Self, OpsError> {
        let timeout = timeout_duration(timeout_seconds)?;
        let raw = webhook_url.trim();
        let webhook = if raw.is_empty() {
            Err("webhook_env_unset")
        } else {
            Ok(raw.to_string())
        };
        Ok(Self::build(
            state_root.into(),
            merchant_id.into(),
            webhook,
            secrets,
            timeout,
        ))
    }

    fn build(
        state_root: PathBuf,
        merchant_id: String,
        raw: Result<String, &'static str>,
        secrets: &[String],
        timeout: Duration,
    ) -> Self {
        let mut all: Vec<String> = secrets.to_vec();
        let webhook = raw.and_then(|raw| {
            let safe = validate_webhook_url("alert_webhook_url", &raw);
            for cand in [
                Some(raw.clone()),
                safe.clone().ok(),
                safe.as_ref()
                    .ok()
                    .map(|s| s.trim_end_matches('/').to_string()),
            ]
            .into_iter()
            .flatten()
            {
                all.extend(secret_variants(&cand));
            }
            safe.map_err(|_| "invalid_webhook_url")
        });
        all.sort_by_key(|s| std::cmp::Reverse(s.chars().count()));
        all.dedup();
        AlertManager {
            state_root,
            merchant_id,
            webhook,
            secrets: all,
            timeout,
        }
    }

    /// Path of the persisted incident state.
    pub fn state_path(&self) -> PathBuf {
        self.state_root.join(ALERT_STATE_FILENAME)
    }

    fn scrub(&self, s: &str) -> String {
        scrub_str(s, &self.secrets)
    }

    /// Incident observations for one run summary or reconcile result.
    fn observations(
        &self,
        summary: &Value,
        ledger: Option<&SyncLedger>,
    ) -> Result<Vec<Observation>, OpsError> {
        let mut out = Vec::new();
        if let Some(checks) = summary.get("checks").and_then(Value::as_array) {
            let mut grouped: Vec<(String, Vec<&Value>)> = Vec::new();
            for check in checks {
                let Some(name) = check.get("connector").and_then(Value::as_str) else {
                    continue;
                };
                match grouped.iter_mut().find(|(n, _)| n == name) {
                    Some((_, list)) => list.push(check),
                    None => grouped.push((name.to_string(), vec![check])),
                }
            }
            fn status_of(check: &Value) -> &str {
                match check.get("status").and_then(Value::as_str) {
                    Some("unverified_empty") => "unverified",
                    other => other.unwrap_or_default(),
                }
            }
            for (name, checks) in grouped {
                for (status, kind) in [
                    ("mismatch", "parity_mismatch"),
                    ("unverified", "parity_unverified"),
                    ("error", "reconcile_error"),
                ] {
                    let reasons: std::collections::BTreeSet<String> = checks
                        .iter()
                        .filter(|c| status_of(c) == status)
                        .map(|c| {
                            let code = match c.get("diagnostic_code") {
                                Some(Value::String(s)) if !s.is_empty() => s.clone(),
                                _ => kind.to_string(),
                            };
                            self.scrub(&code)
                        })
                        .collect();
                    if !reasons.is_empty() {
                        let list: Vec<&String> = reasons.iter().collect();
                        out.push((name.clone(), kind, Some(py_json_dumps_str_list(&list))));
                    } else if checks.iter().all(|c| status_of(c) == "ok") {
                        out.push((name.clone(), kind, None));
                    }
                }
            }
            return Ok(out);
        }
        if let Some(hook) = summary.get("post_transform").filter(|h| h.is_object()) {
            match hook.get("status").and_then(Value::as_str) {
                Some("failed" | "error") => {
                    let reason = match hook.get("diagnostic_code") {
                        Some(Value::String(s)) if !s.is_empty() => s.clone(),
                        _ => "post_transform_failure".into(),
                    };
                    out.push((
                        "store_views".into(),
                        "post_transform_failure",
                        Some(self.scrub(&reason)),
                    ));
                }
                Some("ok") => out.push(("store_views".into(), "post_transform_failure", None)),
                _ => {}
            }
        }
        let backfill = summary.get("mode").and_then(Value::as_str) == Some("backfill");
        let kind = if backfill {
            "backfill_failure"
        } else {
            "sync_failure"
        };
        for row in summary
            .get("connectors")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(name) = row.get("name").and_then(Value::as_str) else {
                continue;
            };
            let status = row.get("status").and_then(Value::as_str);
            // Backfills alert immediately and never inherit the sync ledger's status or count.
            let mut count = row
                .get("consecutive_failures")
                .and_then(Value::as_i64)
                .unwrap_or(2);
            if !backfill && let Some(ledger) = ledger {
                let state = ledger.get_connector_state(name)?;
                if let Some(state) = &state
                    && state.last_sync_status.as_deref() != status
                {
                    continue;
                }
                count = state.map_or(0, |s| s.consecutive_failures);
            }
            if status == Some("ok") {
                out.push((name.to_string(), kind, None));
            } else if match status {
                // A truncated load is deterministic, not transient: alert on the first run.
                Some("incomplete") => true,
                Some("failed") => backfill || count >= 2,
                _ => false,
            } {
                let code = match row.get("diagnostic_code") {
                    Some(Value::String(s)) if !s.is_empty() => s.clone(),
                    _ => kind.to_string(),
                };
                out.push((name.to_string(), kind, Some(self.scrub(&code))));
            }
        }
        Ok(out)
    }

    fn load_state(&self, path: &Path) -> Result<BTreeMap<String, Value>, OpsError> {
        match std::fs::symlink_metadata(path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
            Err(e) => return Err(OpsError::io("cannot inspect alert state", e)),
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(OpsError::Receipt("unsafe alert state".into()));
            }
            Ok(_) => {}
        }
        let bytes = read_regular_file_bounded(path, MAX_ALERT_STATE_BYTES)?;
        match serde_json::from_slice::<Value>(&bytes) {
            Ok(Value::Object(map)) => Ok(map.into_iter().collect()),
            _ => Err(OpsError::Receipt("invalid alert state".into())),
        }
    }

    /// Publish incident transitions for `summary` (a sync/backfill run summary, or a
    /// reconcile result with `checks`), persisting only delivered fingerprints.
    ///
    /// Blocking: holds the alert-state lock across delivery, so call it from a plain
    /// thread or [`tokio::task::spawn_blocking`] (see [`AlertManager::dispatch_async`]).
    pub fn dispatch(
        &self,
        summary: &Value,
        ledger: Option<&SyncLedger>,
    ) -> Result<AlertOutcome, OpsError> {
        let url = match &self.webhook {
            Ok(u) => u.clone(),
            Err(reason) => return Ok(AlertOutcome::skipped(reason)),
        };
        ensure_safe_dir(&self.state_root, "state_root")?;
        let path = self.state_path();
        refuse_symlink(&path)
            .map_err(|_| OpsError::Receipt("alert state must not be a symlink".into()))?;
        refuse_symlink(&lock_sidecar_path(&path))
            .map_err(|_| OpsError::Receipt("alert lock must not be a symlink".into()))?;
        let _lock = OperationLock::acquire_exclusive(&path, ALERT_LOCK_TIMEOUT)?;
        let mut active = self.load_state(&path)?;
        let client = blocking_client(self.timeout)?;
        let mut deliveries = Vec::new();
        for (name, kind, reason) in self.observations(summary, ledger)? {
            let key = format!("{kind}:{name}");
            let fingerprint = reason.as_ref().map(|r| sha256_hex(r.as_bytes()));
            let current = active.get(&key).and_then(Value::as_str);
            if current == fingerprint.as_deref() {
                continue;
            }
            let status = if fingerprint.is_none() {
                "resolved"
            } else {
                "open"
            };
            let mut failed = Vec::new();
            if let Some(reason) = &reason
                && matches!(kind, "sync_failure" | "backfill_failure")
            {
                let row = summary
                    .get("connectors")
                    .and_then(Value::as_array)
                    .and_then(|rows| {
                        rows.iter()
                            .find(|c| c.get("name").and_then(Value::as_str) == Some(&name))
                    });
                let pick = |k: &str| match row.and_then(|r| r.get(k)) {
                    Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
                    _ => None,
                };
                let detail = pick("diagnostic_code")
                    .or_else(|| pick("error"))
                    .unwrap_or_else(|| reason.clone());
                failed.push(json!({
                    "name": name,
                    "provider": row.and_then(|r| r.get("provider")).cloned().unwrap_or(Value::Null),
                    "error": self.scrub(&detail).chars().take(240).collect::<String>(),
                }));
            }
            let mut payload = json!({
                "text": format!("Archway Sync {} merchant={} connector={name} {kind}", status.to_uppercase(), self.merchant_id),
                "status": status,
                "alert_kind": kind,
                "connector_name": name,
                "merchant_id": self.merchant_id,
                "run_id": summary.get("run_id").cloned().unwrap_or(Value::Null),
                "mode": summary.get("mode").cloned().unwrap_or_else(|| json!("reconcile")),
                "connectors_ok": summary.get("connectors_ok").cloned().unwrap_or_else(|| json!(0)),
                "connectors_failed": summary.get("connectors_failed").cloned().unwrap_or_else(|| json!(0)),
                "connectors_incomplete": summary.get("connectors_incomplete").cloned().unwrap_or_else(|| json!(0)),
                "failed_connectors": failed,
            });
            scrub_protocol_json(&mut payload, &self.secrets);
            let delivery = self.post(&client, &url, key.clone(), status, dumps_sorted(&payload));
            if delivery.sent {
                match &fingerprint {
                    None => {
                        active.remove(&key);
                    }
                    Some(fp) => {
                        active.insert(key, json!(fp));
                    }
                }
                let doc: Map<String, Value> =
                    active.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                atomic_write_0600(&path, (dumps_sorted(&Value::Object(doc)) + "\n").as_bytes())?;
            }
            deliveries.push(delivery);
        }
        if deliveries.is_empty() {
            return Ok(AlertOutcome::skipped("no_incident_change"));
        }
        Ok(AlertOutcome {
            sent: deliveries.iter().all(|d| d.sent),
            reason: None,
            deliveries,
        })
    }

    /// [`AlertManager::dispatch`] on the blocking pool.
    pub async fn dispatch_async(
        self: Arc<Self>,
        summary: Value,
        ledger: Option<SyncLedger>,
    ) -> Result<AlertOutcome, OpsError> {
        tokio::task::spawn_blocking(move || self.dispatch(&summary, ledger.as_ref()))
            .await
            .map_err(|_| OpsError::InvalidArgument("alert dispatch task failed".into()))?
    }

    fn post(
        &self,
        client: &reqwest::blocking::Client,
        url: &str,
        key: String,
        status: &str,
        body: String,
    ) -> Delivery {
        let resp = client
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ACCEPT, "application/json")
            .body(body)
            .send();
        match resp {
            Ok(r) => {
                let code = r.status().as_u16();
                Delivery {
                    key,
                    status: status.into(),
                    sent: (200..300).contains(&code),
                    http_status: Some(code),
                    reason: None,
                }
            }
            Err(_) => Delivery {
                key,
                status: status.into(),
                sent: false,
                http_status: None,
                reason: Some("transport_error".into()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unverified_reconcile_alert_opens_once_and_resolves() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let hook = axum::Router::new().route(
            "/",
            axum::routing::post(async move |body: String| {
                tx.send(serde_json::from_str::<Value>(&body).unwrap())
                    .unwrap();
            }),
        );
        tokio::spawn(async move { axum::serve(listener, hook).await.unwrap() });
        let root = tempfile::tempdir().unwrap();
        let manager = Arc::new(AlertManager::new(root.path(), "store", &url, &[], 5.0).unwrap());
        let dispatch = async |status: &str, check: &str| {
            let report = json!({
                "status": status,
                "checks": [{"connector": "shop", "status": check}]
            });
            manager.clone().dispatch_async(report, None).await.unwrap()
        };
        for check in ["unverified_empty", "unverified"] {
            assert!(dispatch("unverified", check).await.sent);
            let payload = rx.try_recv().unwrap();
            assert_eq!(payload["alert_kind"], "parity_unverified");
            assert_eq!(payload["connector_name"], "shop");
            assert_eq!(payload["status"], "open");

            assert!(dispatch("unverified", check).await.deliveries.is_empty());
            assert!(dispatch("ok", "ok").await.sent);
            assert_eq!(rx.try_recv().unwrap()["status"], "resolved");
        }
    }
}
