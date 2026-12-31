//! Child-process environment construction.
//!
//! Warm workers start with only [`WARM_BASELINE_ENV`]; each job then adds its scoped
//! credentials, a few non-secret baseline extras and the forced telemetry switches for
//! the duration of that job only. Forbidden names (`DOPPLER_*`, `PYTHON*`, `LD_*`, ...)
//! are always stripped, even if a caller passes them.

use std::collections::BTreeMap;

use archway_data_core::secrets::FORCED_SCOPED_ENV;
use archway_data_core::{
    SAFE_BASELINE_ENV, is_forbidden_env_var, is_valid_env_var_name, secret_variants,
};

use crate::error::WorkerError;

/// The only parent variables a warm worker process inherits at spawn time.
pub const WARM_BASELINE_ENV: &[&str] = &["PATH", "HOME", "LC_ALL", "LANG"];

/// Non-secret parent variables forwarded per job (on top of [`WARM_BASELINE_ENV`]).
const JOB_BASELINE_EXTRAS: &[&str] = &[
    "TMPDIR",
    "TZ",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE",
];

fn parent_vars(names: &[&str]) -> Vec<(String, String)> {
    names
        .iter()
        .filter_map(|name| std::env::var(name).ok().map(|v| ((*name).to_string(), v)))
        .collect()
}

/// `(name, value)` pairs a warm worker is spawned with.
pub fn warm_spawn_env() -> Vec<(String, String)> {
    parent_vars(WARM_BASELINE_ENV)
}

/// `(name, value)` pairs a one-shot subprocess inherits before its scoped job env
/// (Python `build_scoped_env` baseline parity).
pub fn subprocess_baseline_env() -> Vec<(String, String)> {
    parent_vars(SAFE_BASELINE_ENV)
        .into_iter()
        .filter(|(k, _)| !k.to_ascii_uppercase().starts_with("DOPPLER_"))
        .collect()
}

/// Scoped credentials with forbidden names removed. Invalid names are refused.
pub fn sanitize_scoped_env(
    scoped: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, WorkerError> {
    let mut out = BTreeMap::new();
    for (key, value) in scoped {
        if !is_valid_env_var_name(key) {
            return Err(WorkerError::InvalidJob(format!(
                "invalid environment variable name {key:?}"
            )));
        }
        if is_forbidden_env_var(key) {
            continue;
        }
        out.insert(key.clone(), value.clone());
    }
    Ok(out)
}

/// The per-job environment overlay: sanitized credentials, non-secret baseline extras
/// and the forced telemetry switches.
pub fn job_env(scoped: &BTreeMap<String, String>) -> Result<BTreeMap<String, String>, WorkerError> {
    let mut env = sanitize_scoped_env(scoped)?;
    for (k, v) in parent_vars(JOB_BASELINE_EXTRAS) {
        env.entry(k).or_insert(v);
    }
    for (k, v) in FORCED_SCOPED_ENV {
        env.insert((*k).to_string(), (*v).to_string());
    }
    Ok(env)
}

/// Every value that must never appear in output: all variants of every scoped value,
/// including the values of stripped forbidden names such as `DOPPLER_TOKEN`.
pub fn secret_values(scoped: &BTreeMap<String, String>) -> Vec<String> {
    let mut out: Vec<String> = scoped.values().flat_map(|v| secret_variants(v)).collect();
    out.sort();
    out.dedup();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_env_strips_forbidden_and_forces_telemetry_off() {
        let mut scoped = BTreeMap::new();
        scoped.insert("DOPPLER_TOKEN".to_string(), "dp.st.fake-value".to_string());
        scoped.insert("PYTHONPATH".to_string(), "/evil".to_string());
        scoped.insert("STRIPE_API_KEY".to_string(), "sk_test_fake".to_string());
        let env = job_env(&scoped).unwrap();
        assert!(!env.contains_key("DOPPLER_TOKEN"));
        assert!(!env.contains_key("PYTHONPATH"));
        assert_eq!(env["STRIPE_API_KEY"], "sk_test_fake");
        assert_eq!(env["DO_NOT_TRACK"], "1");
        let secrets = secret_values(&scoped);
        assert!(secrets.contains(&"dp.st.fake-value".to_string()));
        scoped.insert("BAD-NAME".to_string(), "x".to_string());
        assert!(job_env(&scoped).is_err());
    }

    #[test]
    fn warm_spawn_env_is_allowlisted() {
        for (k, _) in warm_spawn_env() {
            assert!(WARM_BASELINE_ENV.contains(&k.as_str()));
        }
    }
}
