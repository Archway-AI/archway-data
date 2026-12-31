use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, RETRY_AFTER};
use reqwest::{Client, RequestBuilder, StatusCode};
use serde_json::Value;
use url::{Host, Url};

use crate::auth::AuthResolver;
use crate::{ExecutionOptions, HttpMethod, RestError, Result};

pub(crate) const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;

fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => !matches!(
            ip.octets(),
            [0 | 10 | 127 | 224..=255, ..]
                | [100, 64..=127, ..]
                | [169, 254, ..]
                | [172, 16..=31, ..]
                | [192, 0, 0 | 2, _]
                | [192, 88, 99, _]
                | [192, 168, ..]
                | [198, 18 | 19, ..]
                | [198, 51, 100, _]
                | [203, 0, 113, _]
        ),
        IpAddr::V6(ip) => {
            // Global unicast only, excluding special-use, documentation and 6to4.
            let [first, second, ..] = ip.segments();
            (0x2000..=0x3fff).contains(&first)
                && !matches!(
                    (first, second),
                    (0x2001, 0..=0x1ff | 0xdb8) | (0x2002, _) | (0x3fff, 0..=0xfff)
                )
        }
    }
}

pub(crate) fn validate_url(url: &Url, allow_loopback_http: bool) -> Result<()> {
    let invalid = RestError::Invalid("unsafe REST endpoint");
    if !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.port() == Some(0)
    {
        return Err(invalid);
    }
    if allow_loopback_http
        && url.scheme() == "http"
        && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
    {
        return Ok(());
    }
    let public = match url.host() {
        Some(Host::Ipv4(ip)) => is_public(ip.into()),
        Some(Host::Ipv6(ip)) => is_public(ip.into()),
        Some(Host::Domain(host)) => {
            let name = host.trim_end_matches('.');
            !name.is_empty() && name != "localhost" && !name.ends_with(".localhost")
        }
        None => false,
    };
    if url.scheme() != "https" || !public {
        return Err(invalid);
    }
    Ok(())
}

// Check the very addresses the HTTP connector will use. A separate DNS preflight
// could validate a different answer from the one used to establish the socket.
struct PublicDns;

impl Resolve for PublicDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((name.as_str().to_owned(), 0)).await?;
            Ok(Box::new(addrs.filter(|addr| is_public(addr.ip()))) as Addrs)
        })
    }
}

pub(crate) struct Transport {
    client: Client,
    options: ExecutionOptions,
    pub(crate) requests_made: u64,
}

impl Transport {
    pub(crate) fn new(options: ExecutionOptions) -> Result<Self> {
        let mut builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .dns_resolver(Arc::new(PublicDns))
            .timeout(Duration::from_secs(30))
            .user_agent(concat!("archway-data/", env!("CARGO_PKG_VERSION")));
        if options.allow_loopback_http {
            builder = builder.resolve_to_addrs(
                "localhost",
                &[
                    ([127, 0, 0, 1], 0).into(),
                    (std::net::Ipv6Addr::LOCALHOST, 0).into(),
                ],
            );
        }
        let client = builder.build().map_err(|_| RestError::Transport)?;
        Ok(Self {
            client,
            options,
            requests_made: 0,
        })
    }

    pub(crate) async fn request(
        &mut self,
        auth: &mut AuthResolver<'_>,
        method: HttpMethod,
        url: Url,
        headers: &BTreeMap<String, String>,
        body: Option<&Value>,
    ) -> Result<(HeaderMap, Value)> {
        let (headers, bytes) = self.request_bytes(auth, method, url, headers, body).await?;
        Ok((headers, decode_json(&bytes)?))
    }

    pub(crate) async fn request_bytes(
        &mut self,
        auth: &mut AuthResolver<'_>,
        method: HttpMethod,
        url: Url,
        headers: &BTreeMap<String, String>,
        body: Option<&Value>,
    ) -> Result<(HeaderMap, Vec<u8>)> {
        validate_url(&url, self.options.allow_loopback_http)?;
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| RestError::Invalid("invalid header name"))?;
            let value = HeaderValue::from_str(value)
                .map_err(|_| RestError::Invalid("invalid header value"))?;
            map.try_insert(name, value)
                .map_err(|_| RestError::Invalid("too many headers"))?;
        }
        for (name, value) in auth
            .resolve(self)
            .await?
            .into_iter()
            .chain(auth.secondary.clone())
        {
            map.try_insert(name, value)
                .map_err(|_| RestError::Invalid("too many headers"))?;
        }
        let mut request = match method {
            HttpMethod::Get => self.client.get(url),
            HttpMethod::Post => self.client.post(url),
        }
        .headers(map);
        if let Some(body) = body {
            request = request.json(body);
        }
        self.send(request).await
    }

    pub(crate) async fn exchange(&mut self, url: &Url, form: &[(&str, &str)]) -> Result<Value> {
        validate_url(url, self.options.allow_loopback_http)?;
        let request = self.client.post(url.clone()).form(form);
        decode_json(&self.send(request).await?.1)
    }

    async fn send(&mut self, request: RequestBuilder) -> Result<(HeaderMap, Vec<u8>)> {
        let mut retries = 0;
        let mut response = loop {
            let attempt = request.try_clone().ok_or(RestError::Transport)?;
            self.requests_made += 1;
            let response = attempt.send().await.map_err(|_| RestError::Transport)?;
            let status = response.status();
            if status.is_success() {
                break response;
            }
            if retries >= self.options.max_retries
                || !matches!(status.as_u16(), 429 | 500 | 502 | 503 | 504)
            {
                return Err(RestError::Http(status.as_u16()));
            }
            let retry_after = if status == StatusCode::TOO_MANY_REQUESTS {
                response
                    .headers()
                    .get(RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| retry_delay(value, SystemTime::now()))
            } else {
                None
            };
            drop(response);
            let backoff = Duration::from_millis(250_u64.saturating_mul(1_u64 << retries.min(63)));
            let cap = Duration::from_millis(self.options.max_retry_wait_ms);
            tokio::time::sleep(retry_after.unwrap_or(backoff).min(cap)).await;
            retries += 1;
        };

        let limit = self.options.max_response_bytes.min(MAX_RESPONSE_BYTES);
        let oversized = RestError::Response("response exceeds byte limit");
        if response
            .content_length()
            .is_some_and(|length| length > limit as u64)
        {
            return Err(oversized);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| RestError::Transport)? {
            if chunk.len() > limit - bytes.len() {
                return Err(oversized);
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok((std::mem::take(response.headers_mut()), bytes))
    }
}

pub(crate) fn decode_json(bytes: &[u8]) -> Result<Value> {
    serde_json::from_slice(bytes).map_err(|_| RestError::Response("invalid JSON response"))
}

fn retry_delay(value: &str, now: SystemTime) -> Option<Duration> {
    if let Ok(seconds) = value.trim().parse() {
        return Some(Duration::from_secs(seconds));
    }
    let until = httpdate::parse_http_date(value.trim()).ok()?;
    Some(until.duration_since(now).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_accepts_http_dates_and_delta_seconds() {
        let now = SystemTime::UNIX_EPOCH;
        let wait = Duration::from_secs(42);
        let date = httpdate::fmt_http_date(now + wait);
        assert_eq!(retry_delay(&date, now), Some(wait));
        assert_eq!(retry_delay(&date, now + wait * 2), Some(Duration::ZERO));
        assert_eq!(retry_delay("42", now), Some(wait));
        assert_eq!(retry_delay("unavailable", now), None);
    }

    #[test]
    fn only_explicit_loopback_http_is_permitted() {
        for raw in ["http://localhost", "http://127.0.0.1", "http://[::1]"] {
            let url = Url::parse(raw).unwrap();
            assert!(validate_url(&url, true).is_ok());
            assert!(validate_url(&url, false).is_err());
        }
        for raw in [
            "https://127.0.0.1",
            "http://127.0.0.2",
            "https://localhost.",
            "https://[::ffff:127.0.0.1]",
            "https://[::]",
            "https://0.0.0.0",
            "https://[fc00::1]",
            "https://[fe80::1]",
            "https://[ff00::1]",
            "https://169.254.169.254",
            "https://224.1.2.3",
            "https://10.1.2.3",
            "https://172.20.1.1",
            "https://192.168.1.1",
            "https://100.64.0.1",
            "http://example.org",
            "https://user@example.org",
            "file:///tmp/data",
        ] {
            assert!(validate_url(&Url::parse(raw).unwrap(), true).is_err());
        }
        for raw in [
            "https://example.org",
            "https://1.1.1.1",
            "https://[2606:4700:4700::1111]",
        ] {
            assert!(validate_url(&Url::parse(raw).unwrap(), false).is_ok());
        }
    }
}
