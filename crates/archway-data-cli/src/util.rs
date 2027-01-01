//! Small shared helpers: CLI errors, Python-compatible JSON shaping, secret collection
//! and run ids.

use std::collections::{BTreeSet, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

use archway_data_core::pyfmt::py_unquote;
use archway_data_core::{scrub_str, secret_variants};
use archway_data_manifest::{StoreManifest, urlsplit};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

/// A command failure with its exit code. The message is already secret-scrubbed.
#[derive(Debug)]
pub struct CliError {
    pub code: i32,
    pub message: String,
}

impl CliError {
    /// Exit 2: invalid arguments, manifest, or an operational failure.
    pub fn failure(message: impl Into<String>) -> Self {
        CliError {
            code: 2,
            message: message.into(),
        }
    }

    /// Exit 3: a destination that is not enabled yet or missing reference credentials.
    pub fn missing(message: impl Into<String>) -> Self {
        CliError {
            code: 3,
            message: message.into(),
        }
    }
}

/// The process environment as UTF-8 pairs (non-UTF-8 entries are skipped).
pub fn process_env() -> HashMap<String, String> {
    std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect()
}

/// Recursively sort object keys (Python `json.dumps(..., sort_keys=True)`).
pub fn sort_keys(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut items: Vec<(String, Value)> = map.into_iter().collect();
            items.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Object(
                items
                    .into_iter()
                    .map(|(k, v)| (k, sort_keys(v)))
                    .collect::<Map<_, _>>(),
            )
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sort_keys).collect()),
        other => other,
    }
}

/// One compact line of sorted JSON.
pub fn json_line(value: &Value) -> String {
    serde_json::to_string(&sort_keys(value.clone())).unwrap_or_else(|_| "{}".into())
}

/// Python `round(x, digits)` for the small magnitudes used in reports.
pub fn round_to(x: f64, digits: i32) -> f64 {
    let scale = 10f64.powi(digits);
    (x * scale).round() / scale
}

/// The last `max` characters of `s` (char-boundary safe).
pub fn tail_chars(s: &str, max: usize) -> String {
    let count = s.chars().count();
    s.chars().skip(count.saturating_sub(max)).collect()
}

/// The first `max` characters of `s`.
pub fn head_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

/// Every configured secret value and its encodings (Python `collect_secret_values`),
/// including URL passwords and query strings, longest first.
pub fn collect_secrets(manifest: &StoreManifest, env: &HashMap<String, String>) -> Vec<String> {
    collect_secret_values(archway_data_ops::source_and_manifest_secrets(manifest), env)
}

/// [`collect_secrets`] for an already discovered set of secret variable names.
pub fn collect_secret_values(
    names: impl IntoIterator<Item = String>,
    env: &HashMap<String, String>,
) -> Vec<String> {
    let mut found = BTreeSet::new();
    for name in names {
        let Some(value) = env.get(&name).filter(|v| !v.is_empty()) else {
            continue;
        };
        if name == "DOPPLER_TOKEN" {
            found.insert(value.clone());
        }
        found.extend(secret_variants(value));
        if value.contains("://")
            && let Ok(url) = urlsplit(value)
        {
            if !url.query.is_empty() {
                found.extend(secret_variants(&url.query));
            }
            if let Some((auth, _)) = url.netloc.rsplit_once('@')
                && let Some((_, password)) = auth.split_once(':')
                && !password.is_empty()
            {
                found.extend(secret_variants(password));
                found.extend(secret_variants(&py_unquote(password)));
            }
        }
    }
    let mut out: Vec<String> = found.into_iter().filter(|s| !s.is_empty()).collect();
    out.sort_by_key(|s| std::cmp::Reverse(s.chars().count()));
    out
}

/// Scrub, then keep at most `max` trailing characters.
pub fn scrub_tail(s: &str, secrets: &[String], max: usize) -> String {
    tail_chars(&scrub_str(s, secrets), max)
}

/// `{mode}-{YYYYmmddTHHMMSSZ}-{8 hex}` (Python `_finalize_run` run ids).
pub fn new_run_id(mode: &str, started: &chrono::DateTime<chrono::Utc>) -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let digest = Sha256::digest(format!("{nanos}:{}:{n}", std::process::id()).as_bytes());
    let suffix: String = digest.iter().take(4).map(|b| format!("{b:02x}")).collect();
    format!("{mode}-{}-{suffix}", started.format("%Y%m%dT%H%M%SZ"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_ids_match_python_shape_and_are_unique() {
        let now = chrono::Utc::now();
        let a = new_run_id("sync", &now);
        let b = new_run_id("sync", &now);
        assert_ne!(a, b);
        assert!(
            a.starts_with("sync-") && a.len() == "sync-".len() + 16 + 1 + 8,
            "{a}"
        );
    }

    #[test]
    fn tail_and_head_are_char_safe() {
        assert_eq!(tail_chars("héllo", 3), "llo");
        assert_eq!(head_chars("héllo", 2), "hé");
        assert_eq!(round_to(1.25549, 1), 1.3);
    }
}
