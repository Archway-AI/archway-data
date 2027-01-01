//! Environment hygiene and secret scrubbing.
//!
//! Exact parity with Python `archway_sync.manifest._FORBIDDEN_ENV_EXACT` /
//! `_FORBIDDEN_ENV_PREFIXES` / `_validate_env_var_name` and
//! `archway_sync.orchestrator.build_scoped_env` / `collect_secret_values` / `scrub_obj`.

use std::collections::{BTreeSet, HashMap};

use serde_json::{Map, Value};

use crate::error::CoreError;
use crate::pyfmt::{py_json_str, py_quote, py_quote_plus};

/// Replacement token for scrubbed secret material.
pub const REDACTED: &str = "[REDACTED]";

/// Exact (case-insensitive) environment variable names a connector may never request.
pub const FORBIDDEN_ENV_EXACT: &[&str] = &[
    "PATH",
    "HOME",
    "TMPDIR",
    "TEMP",
    "TMP",
    "BASH_ENV",
    "ENV",
    "NODE_OPTIONS",
    "ENABLE_RUNTIME_TRACE",
    "RUNTIME__DLTHUB_TELEMETRY",
    "DLT_PIPELINE__RUNTIME__DLTHUB_TELEMETRY",
    "DO_NOT_TRACK",
    "DOPPLER_TOKEN",
    "DOPPLER_CONFIG",
    "DOPPLER_PROJECT",
    "DOPPLER_ENVIRONMENT",
];

/// Forbidden (case-insensitive) environment variable name prefixes.
pub const FORBIDDEN_ENV_PREFIXES: &[&str] = &["PYTHON", "LD_", "DYLD_", "UV_", "PIP_", "DOPPLER_"];

/// Baseline variables inherited by every worker subprocess (Python `_SAFE_BASELINE_ENV`).
pub const SAFE_BASELINE_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "TMPDIR",
    "LANG",
    "LC_ALL",
    "TZ",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE",
    "UV_CACHE_DIR",
];

/// Variables forced into every scoped environment (telemetry off, no bytecode).
pub const FORCED_SCOPED_ENV: &[(&str, &str)] = &[
    ("DO_NOT_TRACK", "1"),
    ("PYTHONDONTWRITEBYTECODE", "1"),
    ("ENABLE_RUNTIME_TRACE", "false"),
    ("RUNTIME__DLTHUB_TELEMETRY", "false"),
    ("DLT_PIPELINE__RUNTIME__DLTHUB_TELEMETRY", "false"),
];

/// `^[A-Za-z_][A-Za-z0-9_]{0,127}$` (Python `_ENV_VAR_RE`).
pub fn is_valid_env_var_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

/// True when a connector must never receive `name` (exact set, prefixes, or any
/// `*__RUNTIME__DLTHUB_TELEMETRY` override). Comparison is case-insensitive.
pub fn is_forbidden_env_var(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    FORBIDDEN_ENV_EXACT.contains(&upper.as_str())
        || FORBIDDEN_ENV_PREFIXES.iter().any(|p| upper.starts_with(p))
        || upper.ends_with("__RUNTIME__DLTHUB_TELEMETRY")
}

/// Python `_validate_env_var_name`: syntactically valid and not forbidden.
pub fn validate_env_var_name(name: &str) -> Result<(), CoreError> {
    if !is_valid_env_var_name(name) {
        return Err(CoreError::InvalidEnvName(name.to_string()));
    }
    if is_forbidden_env_var(name) {
        return Err(CoreError::ForbiddenEnv(name.to_string()));
    }
    Ok(())
}

/// Build the minimal isolated environment for a worker subprocess: the safe baseline
/// plus the connector's `required` variables (never `DOPPLER_*`), with telemetry forced off.
///
/// Fails closed when any requested name is invalid or forbidden. Missing variables are
/// simply absent; use [`missing_required_env`] to report them.
pub fn build_scoped_env(
    required: &[String],
    source_env: &HashMap<String, String>,
) -> Result<HashMap<String, String>, CoreError> {
    for name in required {
        validate_env_var_name(name)?;
    }
    let mut scoped = HashMap::new();
    let keys = SAFE_BASELINE_ENV
        .iter()
        .copied()
        .chain(required.iter().map(String::as_str));
    for key in keys {
        if key.to_ascii_uppercase().starts_with("DOPPLER_") {
            continue;
        }
        if let Some(value) = source_env.get(key) {
            scoped.insert(key.to_string(), value.clone());
        }
    }
    for (key, value) in FORCED_SCOPED_ENV {
        scoped.insert((*key).to_string(), (*value).to_string());
    }
    Ok(scoped)
}

/// Names in `required` that are absent or empty in `source_env`.
pub fn missing_required_env(
    required: &[String],
    source_env: &HashMap<String, String>,
) -> Vec<String> {
    required
        .iter()
        .filter(|k| source_env.get(*k).is_none_or(|v| v.is_empty()))
        .cloned()
        .collect()
}

/// The redaction variants Python `collect_secret_values._add_variants` derives from one
/// secret value: raw, stripped, stripped-without-trailing-slash, plus JSON-escaped,
/// `quote(safe="")` and `quote_plus` encodings (each at least 4 characters).
pub fn secret_variants(raw: &str) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let stripped = raw.trim();
    for v in [raw, stripped, stripped.trim_end_matches('/')] {
        if v.chars().count() < 4 {
            continue;
        }
        found.insert(v.to_string());
        let json = py_json_str(v, true);
        let derived = [
            json[1..json.len() - 1].to_string(),
            py_quote(v, ""),
            py_quote_plus(v),
        ];
        for d in derived {
            if d.chars().count() >= 4 {
                found.insert(d);
            }
        }
    }
    found
}

fn ordered_secrets(secrets: &[String]) -> Vec<&str> {
    let mut list: Vec<&str> = secrets
        .iter()
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        .collect();
    // Python `sorted(..., key=len, reverse=True)` counts code points, not UTF-8 bytes.
    list.sort_by(|a, b| {
        b.chars()
            .count()
            .cmp(&a.chars().count())
            .then_with(|| b.len().cmp(&a.len()))
            .then_with(|| a.cmp(b))
    });
    list.dedup();
    list
}

/// Replace every occurrence of every secret with [`REDACTED`], longest secret first by
/// Unicode code-point count (ties broken by byte length, then lexicographically) so overlapping secrets redact deterministically.
pub fn scrub_str(input: &str, secrets: &[String]) -> String {
    let mut out = input.to_string();
    for secret in ordered_secrets(secrets) {
        if out.contains(secret) {
            out = out.replace(secret, REDACTED);
        }
    }
    out
}

/// Object keys emitted by archway-data's own protocol documents: sync/backfill receipts,
/// transform and store-view reports, reconcile receipts, alert payloads and
/// `archway.worker-result/1` documents. [`scrub_protocol_json`] never rewrites these keys,
/// so a short secret such as `"status"` cannot change the document's shape.
pub const PROTOCOL_KEYS: &[&str] = &[
    // envelope
    "schema",
    "status",
    "kind",
    "mode",
    "reason",
    "error",
    "diagnostic_code",
    "detail",
    "op",
    "ok",
    "id",
    "returncode",
    "result",
    "wall_ms",
    "rss_bytes",
    "provider",
    "name",
    "engine",
    // sync / backfill receipts
    "run_id",
    "merchant_id",
    "started_at_utc",
    "finished_at_utc",
    "total_wall_seconds",
    "connectors",
    "connectors_ok",
    "connectors_failed",
    "connectors_incomplete",
    "connectors_skipped",
    "post_transform",
    "receipt",
    "alert",
    "phases_run",
    "load_ids",
    "elapsed_seconds",
    "next_due_utc",
    "transform",
    "worker",
    "rows_extracted",
    "schema_drift",
    "added_columns",
    "removed_columns",
    "type_changed_columns",
    "telemetry_warning",
    "warnings",
    "auto_publish",
    "targets_ok",
    "targets_failed",
    "all_required_ok",
    "publish_id",
    "required",
    "total_wall_ms",
    "progress",
    "chunks_completed_this_run",
    "chunks_deferred_this_run",
    "chunks_failed_this_run",
    "yielded_to_sync",
    "total",
    "completed",
    "pending",
    "failed",
    "running",
    "consecutive_failures",
    "engine_used",
    "worker_pid",
    "worker_reused",
    "cold_spawn",
    "fallback_reason",
    "run_dir",
    "json_path",
    "markdown_path",
    "checksums_path",
    "json_sha256",
    "markdown_sha256",
    // transform / store views
    "transform_mode",
    "cache_key",
    "dbt_package",
    "output_db",
    "models_executed",
    "model_names",
    "tables_created",
    "views_created",
    "dag_elapsed_ms",
    "elapsed_ms",
    // reconcile receipts
    "checked_at_utc",
    "checks",
    "connector",
    // alert payloads and outcomes
    "text",
    "alert_kind",
    "connector_name",
    "failed_connectors",
    "sent",
    "http_status",
    "results",
    // archway.worker-result/1
    "native_load_ids",
    "rows_loaded",
    "tables_touched",
    "cursor_after",
    "preflight",
];

/// Protocol fields whose string values are schema ids or fixed enum literals chosen by
/// archway-data (or validated worker status codes), never free text. [`scrub_protocol_json`]
/// preserves them verbatim so decisions and consumers always see the real value.
pub const PROTOCOL_FIXED_FIELDS: &[&str] = &[
    "schema",
    "status",
    "kind",
    "mode",
    "reason",
    "diagnostic_code",
    "op",
    "provider",
    "engine",
    "engine_used",
    "transform_mode",
    "alert_kind",
];

/// Fixed `archway.worker-result/1` fields preserved by [`scrub_worker_result_json`].
/// `status` / `diagnostic_code` are preserved only when they are recognised literals.
const WORKER_RESULT_FIXED_FIELDS: &[&str] = &["schema", "status", "diagnostic_code", "provider"];

/// Closed set of recognised `status` literals. Only these are preserved verbatim when a
/// secret collides with them; any other `status` string is treated as free text and scrubbed.
/// The Python worker keeps its subset in `KNOWN_STATUSES` in `python/archway_data_worker/server.py`.
pub const KNOWN_STATUS_LITERALS: &[&str] = &[
    "ok",
    "native_loaded",
    "native_no_new_load",
    "phase_returned",
    "loaded",
    "noop",
    "partial",
    "partial_deferred",
    "skipped",
    "failed",
    "incomplete",
    "error",
    "refused",
    "unavailable",
    "timeout",
    "mismatch",
    "unverified",
    "unverified_empty",
    "match",
    "healthy",
    "degraded",
    "unhealthy",
    "misconfigured",
    "missing_credentials",
    "shape_valid",
    "open",
    "resolved",
    "ready",
    "starting",
    "stopped",
    "pending",
    "running",
    "completed",
];

/// Closed set of recognised `diagnostic_code` literals; see [`KNOWN_STATUS_LITERALS`].
/// Mirrored by `KNOWN_DIAGNOSTIC_CODES` in `python/archway_data_worker/server.py`.
pub const KNOWN_DIAGNOSTIC_CODES: &[&str] = &[
    "ok",
    "noop",
    "native_loaded",
    "native_no_new_load",
    "native_phase_returned",
    "failed",
    "error",
    "refused",
    "timeout",
    "probe_timeout",
    "probe_failed",
    "readonly_scope_violation",
    "credentials_unavailable",
    "missing_credentials",
    "destination_not_yet_enabled",
    "manifest_invalid",
    "argument_invalid",
    "invalid_worker_result",
    "repull_deferred",
    "partial_deferred",
    "worker_crashed",
    "alert_dispatch_failed",
    "postgres_guard_unavailable",
    "store_views_refresh_failed",
    "reference_unreachable",
    "sync_truncated",
    "chunk_truncated",
    "async_job_probe_unsafe",
];

/// Keep a `status` / `diagnostic_code` value verbatim only if it is an exact member of
/// `known`; otherwise it is worker-controlled free text and is scrubbed with [`scrub_str`].
pub fn scrub_unless_known_literal(value: &str, known: &[&str], secrets: &[String]) -> String {
    if known.contains(&value) {
        value.to_string()
    } else {
        scrub_str(value, secrets)
    }
}

/// Scrub `value` if `key` is `status` / `diagnostic_code` and the string is not a
/// recognised literal. Returns `true` when `key` is one of those two fields.
fn scrub_literal_field(key: &str, value: &mut Value, secrets: &[String]) -> bool {
    let known = match key {
        "status" => KNOWN_STATUS_LITERALS,
        "diagnostic_code" => KNOWN_DIAGNOSTIC_CODES,
        _ => return false,
    };
    match value {
        Value::String(s) => {
            *s = scrub_unless_known_literal(s, known, secrets);
            true
        }
        _ => false,
    }
}

/// Scrub a protocol document produced by archway-data itself: every free-text string value
/// is scrubbed, but [`PROTOCOL_KEYS`] are never rewritten and the string values of
/// [`PROTOCOL_FIXED_FIELDS`] are kept verbatim (`status` / `diagnostic_code` only when they
/// are recognised literals). Unknown keys are still scrubbed.
///
/// Use [`scrub_json`] instead for opaque, untrusted documents (provider cursors, probe
/// payloads) whose fields carry no protocol meaning.
pub fn scrub_protocol_json(value: &mut Value, secrets: &[String]) {
    if secrets.iter().all(String::is_empty) {
        return;
    }
    match value {
        Value::String(s) => *s = scrub_str(s, secrets),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|v| scrub_protocol_json(v, secrets)),
        Value::Object(map) => {
            let old = std::mem::take(map);
            let mut fresh = Map::with_capacity(old.len());
            for (k, mut v) in old {
                let fixed = PROTOCOL_FIXED_FIELDS.contains(&k.as_str()) && v.is_string();
                if !scrub_literal_field(&k, &mut v, secrets) && !fixed {
                    scrub_protocol_json(&mut v, secrets);
                }
                let key = if PROTOCOL_KEYS.contains(&k.as_str()) {
                    k
                } else {
                    scrub_str(&k, secrets)
                };
                fresh.insert(key, v);
            }
            *map = fresh;
        }
        _ => {}
    }
}

/// Scrub a raw `archway.worker-result/1` (or probe facts) document before it is
/// normalised: top-level protocol keys and the fixed `schema` / `provider` values plus
/// recognised `status` / `diagnostic_code` literals are preserved so classification is never
/// corrupted; every other value (load ids, tables, cursor, preflight, free text) is scrubbed
/// as untrusted data, keys included.
pub fn scrub_worker_result_json(value: &mut Value, secrets: &[String]) {
    if secrets.iter().all(String::is_empty) {
        return;
    }
    let Value::Object(map) = value else {
        scrub_json(value, secrets);
        return;
    };
    let old = std::mem::take(map);
    let mut fresh = Map::with_capacity(old.len());
    for (k, mut v) in old {
        let fixed = WORKER_RESULT_FIXED_FIELDS.contains(&k.as_str()) && v.is_string();
        if !scrub_literal_field(&k, &mut v, secrets) && !fixed {
            scrub_json(&mut v, secrets);
        }
        let key = if PROTOCOL_KEYS.contains(&k.as_str()) {
            k
        } else {
            scrub_str(&k, secrets)
        };
        fresh.insert(key, v);
    }
    *map = fresh;
}

/// Recursively scrub secret substrings from JSON string values and object keys in place.
///
/// For opaque, untrusted documents only: it rewrites keys and enum values alike. Protocol
/// documents must use [`scrub_protocol_json`] or typed field-level scrubbing.
pub fn scrub_json(value: &mut Value, secrets: &[String]) {
    if secrets.iter().all(String::is_empty) {
        return;
    }
    match value {
        Value::String(s) => *s = scrub_str(s, secrets),
        Value::Array(items) => items.iter_mut().for_each(|v| scrub_json(v, secrets)),
        Value::Object(map) => {
            let old = std::mem::take(map);
            let mut fresh = Map::with_capacity(old.len());
            for (k, mut v) in old {
                scrub_json(&mut v, secrets);
                fresh.insert(scrub_str(&k, secrets), v);
            }
            *map = fresh;
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn forbidden_names_match_python_policy() {
        for name in [
            "DOPPLER_TOKEN",
            "doppler_anything",
            "PYTHONPATH",
            "pythonhome",
            "LD_PRELOAD",
            "DYLD_INSERT_LIBRARIES",
            "UV_INDEX",
            "PIP_INDEX_URL",
            "PATH",
            "home",
            "TMPDIR",
            "TEMP",
            "TMP",
            "BASH_ENV",
            "ENV",
            "NODE_OPTIONS",
            "ENABLE_RUNTIME_TRACE",
            "RUNTIME__DLTHUB_TELEMETRY",
            "DLT_PIPELINE__RUNTIME__DLTHUB_TELEMETRY",
            "X__RUNTIME__DLTHUB_TELEMETRY",
            "DO_NOT_TRACK",
            "DOPPLER_CONFIG",
            "DOPPLER_PROJECT",
            "DOPPLER_ENVIRONMENT",
        ] {
            assert!(is_forbidden_env_var(name), "{name}");
            assert!(validate_env_var_name(name).is_err());
        }
        for name in [
            "SHOPIFY_ADMIN_ACCESS_TOKEN",
            "STRIPE_API_KEY",
            "PATHWAY",
            "HOMEPAGE_KEY",
        ] {
            assert!(!is_forbidden_env_var(name), "{name}");
            validate_env_var_name(name).unwrap();
        }
        assert!(validate_env_var_name("1ABC").is_err());
        assert!(validate_env_var_name("A-B").is_err());
        assert!(validate_env_var_name(&"A".repeat(129)).is_err());
    }

    #[test]
    fn scoped_env_is_minimal() {
        let mut src = HashMap::new();
        src.insert("PATH".to_string(), "/usr/bin".to_string());
        src.insert("DOPPLER_TOKEN".to_string(), "dp.st.secret".to_string());
        src.insert("STRIPE_API_KEY".to_string(), "sk_test_x".to_string());
        src.insert("OTHER".to_string(), "nope".to_string());
        let env = build_scoped_env(&["STRIPE_API_KEY".to_string()], &src).unwrap();
        assert_eq!(env.get("PATH").unwrap(), "/usr/bin");
        assert_eq!(env.get("STRIPE_API_KEY").unwrap(), "sk_test_x");
        assert!(!env.contains_key("DOPPLER_TOKEN"));
        assert!(!env.contains_key("OTHER"));
        assert_eq!(env.get("DO_NOT_TRACK").unwrap(), "1");
        assert_eq!(env.get("RUNTIME__DLTHUB_TELEMETRY").unwrap(), "false");
        assert!(build_scoped_env(&["DOPPLER_TOKEN".to_string()], &src).is_err());
        assert!(build_scoped_env(&["LD_PRELOAD".to_string()], &src).is_err());
        assert_eq!(
            missing_required_env(&["NOPE".to_string()], &src),
            vec!["NOPE".to_string()]
        );
    }

    #[test]
    fn scrub_longest_first_and_json_keys() {
        let secrets = vec!["abcd".to_string(), "abcdef".to_string(), String::new()];
        assert_eq!(
            scrub_str("x abcdef y abcd", &secrets),
            "x [REDACTED] y [REDACTED]"
        );
        let mut v = json!({"abcdef": ["abcd", 1, {"k": "zzabcdzz"}]});
        scrub_json(&mut v, &secrets);
        assert_eq!(
            v,
            json!({"[REDACTED]": ["[REDACTED]", 1, {"k": "zz[REDACTED]zz"}]})
        );
        let variants = secret_variants(" p@ss/word/ ");
        assert!(variants.contains("p@ss/word"));
        assert!(variants.contains("p%40ss%2Fword"));
    }

    #[test]
    fn protocol_scrub_preserves_keys_and_fixed_values() {
        let secrets: Vec<String> = ["status", "match", "check", "archway", "native"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let mut v = json!({
            "schema": "archway.reconcile-receipt/1", "status": "mismatch",
            "checks": [{"connector": "c", "name": "n", "kind": "money_parity", "status": "mismatch"}],
            "error": "status check failed", "note-status": "x",
            "transform": {"status": "ok", "engine": "archway-data-native", "checksums_path": "/x"},
        });
        scrub_protocol_json(&mut v, &secrets);
        assert_eq!(v["schema"], "archway.reconcile-receipt/1");
        assert_eq!(v["status"], "mismatch");
        assert_eq!(v["checks"][0]["status"], "mismatch");
        assert_eq!(v["checks"][0]["kind"], "money_parity");
        assert_eq!(v["transform"]["engine"], "archway-data-native");
        assert_eq!(v["transform"]["checksums_path"], "/x");
        assert_eq!(v["error"], "[REDACTED] [REDACTED] failed");
        assert!(v.get("note-[REDACTED]").is_some() && v.get("note-status").is_none());
    }

    #[test]
    fn protocol_scrub_preserves_unverified_reconcile_statuses() {
        let mut receipt = json!({
            "status": "unverified",
            "checks": [{"status": "unverified_empty"}],
            "error": "unverified",
        });
        scrub_protocol_json(&mut receipt, &["unverified".into()]);
        assert_eq!(receipt["status"], "unverified");
        assert_eq!(receipt["checks"][0]["status"], "unverified_empty");
        assert_eq!(receipt["error"], "[REDACTED]");
    }

    #[test]
    fn worker_result_scrub_keeps_classification_fields() {
        let secrets: Vec<String> = ["status", "native", "tok-1234"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let mut v = json!({
            "schema": "archway.worker-result/1", "status": "native_loaded", "diagnostic_code": "native_loaded",
            "native_load_ids": ["native-1"], "tables_touched": ["status_log"], "rows_loaded": 2,
            "cursor_after": {"status": "tok-1234"}, "preflight": {"native": "x"}, "extra_native": 1,
        });
        scrub_worker_result_json(&mut v, &secrets);
        assert_eq!(v["status"], "native_loaded");
        assert_eq!(v["diagnostic_code"], "native_loaded");
        assert_eq!(v["native_load_ids"], json!(["[REDACTED]-1"]));
        assert_eq!(v["tables_touched"], json!(["[REDACTED]_log"]));
        assert_eq!(v["cursor_after"], json!({"[REDACTED]": "[REDACTED]"}));
        assert_eq!(v["preflight"], json!({"[REDACTED]": "x"}));
        assert!(v.get("extra_[REDACTED]").is_some());
    }

    #[test]
    fn scrub_unknown_status_and_diagnostic_literals() {
        for secret in ["native", "status", "unique_marker_999"] {
            let secrets = vec![secret.to_string()];
            let mut v = json!({
                "schema": "archway.worker-result/1", "status": "native_loaded",
                "diagnostic_code": format!("detail_{secret}"), "preflight": {"echo": secret},
            });
            scrub_worker_result_json(&mut v, &secrets);
            assert_eq!(v["status"], "native_loaded");
            assert_eq!(v["diagnostic_code"], "detail_[REDACTED]");
            assert_eq!(v["preflight"]["echo"], "[REDACTED]");
            assert!(!v.to_string().contains("unique_marker_999"));

            let mut v = json!({"status": format!("custom_{secret}"), "diagnostic_code": "ok"});
            scrub_worker_result_json(&mut v, &secrets);
            assert_eq!(v["status"], "custom_[REDACTED]");
            assert_eq!(v["diagnostic_code"], "ok");

            let mut v = json!({"status": format!("custom_{secret}"), "diagnostic_code": format!("detail_{secret}"),
                "checks": [{"status": "mismatch", "diagnostic_code": format!("x_{secret}")}], "kind": "sync"});
            scrub_protocol_json(&mut v, &secrets);
            assert_eq!(v["status"], "custom_[REDACTED]");
            assert_eq!(v["diagnostic_code"], "detail_[REDACTED]");
            assert_eq!(v["checks"][0]["status"], "mismatch");
            assert_eq!(v["checks"][0]["diagnostic_code"], "x_[REDACTED]");
        }
        let secrets = vec!["native".to_string(), "status".to_string()];
        let mut v = json!({"status": "native_loaded", "diagnostic_code": "native_loaded"});
        scrub_protocol_json(&mut v, &secrets);
        assert_eq!(
            v,
            json!({"status": "native_loaded", "diagnostic_code": "native_loaded"})
        );
    }

    #[test]
    fn scrub_orders_by_char_count_not_bytes() {
        // "ééé" is 3 chars / 6 bytes; "abcdx" is 5 chars / 5 bytes. Byte order would
        // redact "ééé" first; char-count order (Python `len`) redacts "abcdx" first.
        let a = "abcdx".to_string();
        let e = "ééé".to_string();
        let overlap = "abcdxééé".to_string(); // 8 chars, contains both
        let secrets = vec![e.clone(), a.clone()];
        assert_eq!(ordered_secrets(&secrets), vec!["abcdx", "ééé"]);
        // Overlapping: "abcdé" (5 chars / 6 bytes) must win over "dééé" (4 chars / 7 bytes).
        let secrets = vec!["dééé".to_string(), "abcdé".to_string()];
        assert_eq!(ordered_secrets(&secrets), vec!["abcdé", "dééé"]);
        assert_eq!(scrub_str("abcdééé", &secrets), "[REDACTED]éé");
        // Equal char counts tie-break by byte length: "ééé" (6 B) before "abc" (3 B),
        // "ŝŝ" (4 B) before "xé" (3 B).
        let secrets = vec![
            "ŝŝ".to_string(),
            "xé".to_string(),
            "abc".to_string(),
            overlap.clone(),
            a,
            e,
        ];
        assert_eq!(
            ordered_secrets(&secrets),
            vec!["abcdxééé", "abcdx", "ééé", "abc", "ŝŝ", "xé"]
        );
        assert_eq!(
            scrub_str("[abcdxééé] abcdxé", &secrets),
            "[[REDACTED]] [REDACTED]é"
        );
    }
}
