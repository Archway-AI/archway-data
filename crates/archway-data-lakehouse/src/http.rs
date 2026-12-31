//! Shared blocking HTTP plumbing: hardened client, bounded retries, bounded body reads and
//! status → [`LakehouseError`] mapping that never reads or forwards an error body.

use std::io::Read;
use std::time::Duration;

use reqwest::blocking::{Client, RequestBuilder, Response};

use crate::error::{LakehouseError, Result, TransportKind};

/// Bounded exponential backoff for idempotent `GET` / `HEAD` on `429` / `503` only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total attempts (>= 1).
    pub max_attempts: u32,
    /// First backoff delay.
    pub base_delay: Duration,
    /// Maximum single delay.
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_attempts: 4,
            base_delay: Duration::from_millis(200),
            max_delay: Duration::from_secs(5),
        }
    }
}

impl RetryPolicy {
    /// No retries.
    pub fn none() -> Self {
        RetryPolicy {
            max_attempts: 1,
            ..RetryPolicy::default()
        }
    }

    fn delay(&self, attempt: u32) -> Duration {
        let factor = 1u32 << attempt.saturating_sub(1).min(16);
        self.base_delay.saturating_mul(factor).min(self.max_delay)
    }
}

/// HTTP client options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpOptions {
    /// Allow `http://` for loopback endpoints (tests only).
    pub allow_insecure_loopback_for_tests: bool,
    /// Whole-request timeout.
    pub timeout: Duration,
    /// Connect timeout.
    pub connect_timeout: Duration,
    /// Retry policy for idempotent reads.
    pub retry: RetryPolicy,
}

impl Default for HttpOptions {
    fn default() -> Self {
        HttpOptions {
            allow_insecure_loopback_for_tests: false,
            timeout: Duration::from_secs(300),
            connect_timeout: Duration::from_secs(15),
            retry: RetryPolicy::default(),
        }
    }
}

/// Hardened blocking client: no redirects (credentials never follow a redirect), HTTPS-only
/// unless loopback testing is explicitly enabled, no proxies from the environment.
#[derive(Debug, Clone)]
pub(crate) struct Http {
    pub(crate) client: Client,
    pub(crate) retry: RetryPolicy,
}

impl Http {
    pub(crate) fn new(opts: &HttpOptions) -> Result<Self> {
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .https_only(!opts.allow_insecure_loopback_for_tests)
            .no_proxy()
            .timeout(opts.timeout)
            .connect_timeout(opts.connect_timeout)
            .user_agent(concat!(
                "archway-data-lakehouse/",
                env!("CARGO_PKG_VERSION")
            ))
            .build()
            .map_err(|_| LakehouseError::InvalidConfig("cannot build HTTP client"))?;
        Ok(Http {
            client,
            retry: opts.retry,
        })
    }

    /// Send a request built by `build` (rebuilt and re-signed per attempt). Only when
    /// `idempotent` are `429` / `503` retried. Returns the response for *any* status;
    /// callers map non-success statuses with [`status_error`].
    pub(crate) fn send(
        &self,
        operation: &'static str,
        idempotent: bool,
        build: &dyn Fn() -> Result<RequestBuilder>,
    ) -> Result<Response> {
        let attempts = if idempotent {
            self.retry.max_attempts.max(1)
        } else {
            1
        };
        let mut attempt = 0;
        loop {
            attempt += 1;
            let resp = build()?.send().map_err(|e| LakehouseError::Transport {
                operation,
                kind: classify(&e),
            })?;
            let status = resp.status().as_u16();
            if idempotent && matches!(status, 429 | 503) {
                if attempt < attempts {
                    drop(resp);
                    std::thread::sleep(self.retry.delay(attempt));
                    continue;
                }
                return Err(LakehouseError::Unavailable {
                    operation,
                    status,
                    attempts: attempt,
                });
            }
            return Ok(resp);
        }
    }
}

pub(crate) fn classify(e: &reqwest::Error) -> TransportKind {
    if e.is_timeout() {
        TransportKind::Timeout
    } else if e.is_connect() {
        TransportKind::Connect
    } else if e.is_body() || e.is_decode() {
        TransportKind::Body
    } else {
        TransportKind::Request
    }
}

/// Map a non-success status to an error. The response body is never read.
pub(crate) fn status_error(operation: &'static str, status: u16) -> LakehouseError {
    match status {
        401 | 403 => LakehouseError::AuthRejected { operation, status },
        404 => LakehouseError::NotFound { operation },
        409 | 412 => LakehouseError::PreconditionFailed { operation, status },
        429 | 503 => LakehouseError::Unavailable {
            operation,
            status,
            attempts: 1,
        },
        _ => LakehouseError::HttpStatus { operation, status },
    }
}

/// Read at most `limit` bytes of a successful response body; refuse larger bodies.
pub(crate) fn read_bounded(operation: &'static str, resp: Response, limit: u64) -> Result<Vec<u8>> {
    if resp.content_length().is_some_and(|n| n > limit) {
        return Err(LakehouseError::InvalidResponse {
            operation,
            reason: "response body exceeds the configured bound",
        });
    }
    let mut out = Vec::new();
    resp.take(limit + 1)
        .read_to_end(&mut out)
        .map_err(|_| LakehouseError::Transport {
            operation,
            kind: TransportKind::Body,
        })?;
    if out.len() as u64 > limit {
        return Err(LakehouseError::InvalidResponse {
            operation,
            reason: "response body exceeds the configured bound",
        });
    }
    Ok(out)
}

/// Read a bounded JSON body.
pub(crate) fn read_json(
    operation: &'static str,
    resp: Response,
    limit: u64,
) -> Result<serde_json::Value> {
    let body = read_bounded(operation, resp, limit)?;
    serde_json::from_slice(&body).map_err(|_| LakehouseError::InvalidResponse {
        operation,
        reason: "body is not valid JSON",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_is_bounded() {
        let p = RetryPolicy {
            max_attempts: 10,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_millis(500),
        };
        assert_eq!(p.delay(1), Duration::from_millis(100));
        assert_eq!(p.delay(2), Duration::from_millis(200));
        assert_eq!(p.delay(3), Duration::from_millis(400));
        assert_eq!(p.delay(9), Duration::from_millis(500));
        assert!(matches!(
            status_error("put", 412),
            LakehouseError::PreconditionFailed { status: 412, .. }
        ));
        assert!(matches!(
            status_error("put", 409),
            LakehouseError::PreconditionFailed { status: 409, .. }
        ));
    }
}
