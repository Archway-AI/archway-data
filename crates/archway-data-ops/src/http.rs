//! Hardened HTTP clients shared by probes and alerting.
//!
//! Parity with Python `_make_probe_session` / `_post_alert`: no proxies from the
//! environment (`trust_env = False`), no cookie store, no redirects, zero retries, a
//! strict per-request timeout and bounded response bodies.

use std::time::Duration;

use serde_json::{Map, Value};

use crate::error::OpsError;

/// Largest response body a probe will read (Python `_MAX_PROBE_BYTES`).
pub(crate) const MAX_PROBE_BYTES: usize = 1024 * 1024;

const USER_AGENT: &str = concat!("archway-data/", env!("CARGO_PKG_VERSION"));

/// Validate a request timeout in `(0, 300]` seconds, preserving fractional values
/// (`0.2` stays `200ms`; it is never rounded up to a whole second).
pub(crate) fn timeout_duration(seconds: f64) -> Result<Duration, OpsError> {
    if !seconds.is_finite() || seconds <= 0.0 || seconds > 300.0 {
        return Err(OpsError::InvalidArgument(
            "timeout must be a finite number in (0, 300]".into(),
        ));
    }
    Ok(Duration::from_secs_f64(seconds))
}

/// Async client: no redirects, no proxies, no cookies, strict timeout.
pub(crate) fn async_client(timeout: Duration) -> Result<reqwest::Client, OpsError> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(timeout)
        .connect_timeout(timeout)
        .pool_max_idle_per_host(2)
        .user_agent(USER_AGENT)
        .build()
        .map_err(|_| OpsError::InvalidArgument("cannot build HTTP client".into()))
}

/// Blocking client with the same hardening (alert delivery runs under a POSIX lock and
/// must stay on one OS thread).
pub(crate) fn blocking_client(timeout: Duration) -> Result<reqwest::blocking::Client, OpsError> {
    reqwest::blocking::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(timeout)
        .connect_timeout(timeout)
        .pool_max_idle_per_host(1)
        .user_agent(USER_AGENT)
        .build()
        .map_err(|_| OpsError::InvalidArgument("cannot build HTTP client".into()))
}

/// Read at most [`MAX_PROBE_BYTES`] and parse a JSON object (Python `_read_bounded_json`).
/// Oversized, non-UTF-8, non-JSON or non-object bodies read as `None`.
pub(crate) async fn read_bounded_json(mut resp: reqwest::Response) -> Option<Map<String, Value>> {
    if resp
        .content_length()
        .is_some_and(|n| n > MAX_PROBE_BYTES as u64)
    {
        return None;
    }
    let mut buf: Vec<u8> = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                if buf.len() + chunk.len() > MAX_PROBE_BYTES {
                    return None;
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(_) => return None,
        }
    }
    let text = std::str::from_utf8(&buf).ok()?;
    match serde_json::from_str::<Value>(text).ok()? {
        Value::Object(map) => Some(map),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fractional_timeouts_are_preserved() {
        assert_eq!(timeout_duration(0.2).unwrap(), Duration::from_millis(200));
        assert_eq!(timeout_duration(15.0).unwrap(), Duration::from_secs(15));
        for bad in [0.0, -1.0, f64::NAN, f64::INFINITY, 300.5] {
            assert!(timeout_duration(bad).is_err(), "{bad}");
        }
    }
}
