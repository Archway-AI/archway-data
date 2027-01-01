use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, RETRY_AFTER};
use reqwest::{Client, RequestBuilder};
use serde_json::Value;
use tokio::time::Instant;
use url::{Host, Url};

use crate::auth::AuthResolver;
use crate::{ExecutionOptions, HttpMethod, RestError, Result};

pub(crate) const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const META_ACCOUNT_FIELDS: &str = "id,name,account_status,currency";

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
    pace_until: Option<Instant>,
    options: ExecutionOptions,
    pub(crate) requests_made: u64,
}

impl Transport {
    pub(crate) fn new(options: ExecutionOptions) -> Result<Self> {
        let timeout = Duration::from_millis(options.request_timeout_ms);
        let mut builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .dns_resolver(Arc::new(PublicDns))
            .connect_timeout(timeout)
            .read_timeout(timeout)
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
            pace_until: None,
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
        let mut retries = 0;
        loop {
            let request = self
                .authenticated(auth, method, url.clone(), headers, body)
                .await?;
            let (response_headers, bytes) = self.request_bytes(request, &mut retries).await?;
            let json = decode_json(&bytes)?;
            let throttled = json
                .get("errors")
                .and_then(Value::as_array)
                .is_some_and(|errors| errors.iter().any(is_throttle));
            let wait = cost_delay(&json, throttled, self.options.max_retry_wait_ms);
            if throttled && retries < self.options.max_retries {
                self.backoff(&mut retries, wait).await;
                continue;
            }
            if !has_errors(&json)
                && let Some(wait) = wait
            {
                self.pace_until = Instant::now().checked_add(wait);
            }
            // Meta returns one object for an ad account lookup.
            if method == HttpMethod::Get
                && let Some(account) = meta_account_request(&url)
            {
                if has_errors(&json) || json.get("error").is_some() || json["id"] != account {
                    return Err(RestError::Response("invalid Meta ad account response"));
                }
                return Ok((response_headers, Value::Array(vec![json])));
            }
            return Ok((response_headers, json));
        }
    }

    async fn authenticated(
        &mut self,
        auth: &mut AuthResolver<'_>,
        method: HttpMethod,
        url: Url,
        headers: &BTreeMap<String, String>,
        body: Option<&Value>,
    ) -> Result<RequestBuilder> {
        validate_url(&url, self.options.allow_loopback_http)?;
        if let Some(until) = self.pace_until.take()
            && until > Instant::now()
        {
            tokio::time::sleep_until(until).await;
        }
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
            .chain(auth.extra_headers.iter().cloned())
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
        Ok(request)
    }

    pub(crate) async fn exchange(&mut self, url: &Url, form: &[(&str, &str)]) -> Result<Value> {
        validate_url(url, self.options.allow_loopback_http)?;
        let request = self.client.post(url.clone()).form(form);
        decode_json(&self.request_bytes(request, &mut 0).await?.1)
    }

    pub(crate) async fn download(
        &mut self,
        auth: &mut AuthResolver<'_>,
        url: Url,
        headers: &BTreeMap<String, String>,
    ) -> Result<RequestBuilder> {
        self.authenticated(auth, HttpMethod::Get, url, headers, None)
            .await
    }

    pub(crate) fn request_stream_anonymous(&self, url: Url) -> Result<RequestBuilder> {
        validate_url(&url, self.options.allow_loopback_http)?;
        Ok(self.client.get(url))
    }

    pub(crate) async fn request_stream<T>(
        &mut self,
        request: RequestBuilder,
        deadline: Instant,
        read: impl AsyncFnMut(Download) -> Result<T>,
    ) -> Result<T> {
        self.send(
            request,
            &mut 0,
            self.options.max_async_download_bytes,
            Some(deadline),
            read,
        )
        .await
    }

    pub(crate) async fn request_bytes(
        &mut self,
        request: RequestBuilder,
        retries: &mut u32,
    ) -> Result<(HeaderMap, Vec<u8>)> {
        let limit = self.options.max_response_bytes.min(MAX_RESPONSE_BYTES);
        self.send(request, retries, limit, None, async |mut download| {
            let bytes = download.bytes().await?;
            Ok((std::mem::take(download.response.headers_mut()), bytes))
        })
        .await
    }

    async fn backoff(&self, retries: &mut u32, delay: Option<Duration>) {
        let backoff = Duration::from_millis(250_u64.saturating_mul(1_u64 << (*retries).min(63)));
        let cap = Duration::from_millis(self.options.max_retry_wait_ms);
        tokio::time::sleep(delay.unwrap_or(backoff).min(cap)).await;
        *retries += 1;
    }

    async fn send<T>(
        &mut self,
        request: RequestBuilder,
        retries: &mut u32,
        limit: usize,
        job_deadline: Option<Instant>,
        mut read: impl AsyncFnMut(Download) -> Result<T>,
    ) -> Result<T> {
        loop {
            let attempt = request.try_clone().ok_or(RestError::Transport)?;
            let timeout = match job_deadline {
                Some(deadline) => deadline
                    .saturating_duration_since(Instant::now())
                    .max(Duration::from_secs(1)),
                None => Duration::from_millis(self.options.request_timeout_ms),
            };
            self.requests_made += 1;
            let response = match attempt.timeout(timeout).send().await {
                Ok(response) => response,
                Err(err)
                    if *retries < self.options.max_retries
                        && (err.is_timeout()
                            || err.is_connect()
                            || err.is_body()
                            || err.is_request()) =>
                {
                    self.backoff(retries, None).await;
                    continue;
                }
                Err(_) => return Err(RestError::Transport),
            };
            let status = response.status();
            if status.is_success() {
                if response
                    .content_length()
                    .is_some_and(|length| length > limit as u64)
                {
                    return Err(OVERSIZED);
                }
                let download = Download {
                    response,
                    remaining: limit,
                };
                match read(download).await {
                    Err(RestError::Transport) if *retries < self.options.max_retries => {
                        self.backoff(retries, None).await;
                        continue;
                    }
                    result => return result,
                }
            }
            let status = status.as_u16();
            if *retries >= self.options.max_retries {
                return Err(RestError::Http(status));
            }
            let retry_after = match status {
                400 | 403 | 429 | 503 => response
                    .headers()
                    .get(RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| retry_delay(value, SystemTime::now()))
                    .max(
                        response
                            .headers()
                            .get("x-business-use-case-usage")
                            .and_then(|header| meta_usage_delay(header.as_bytes())),
                    ),
                500 | 502 | 504 => None,
                _ => return Err(RestError::Http(status)),
            };
            if matches!(status, 400 | 403) {
                let mut error = Download {
                    response,
                    remaining: limit
                        .min(self.options.max_response_bytes)
                        .min(MAX_RESPONSE_BYTES),
                };
                if !error
                    .bytes()
                    .await
                    .is_ok_and(|bytes| is_meta_throttle(&bytes))
                {
                    return Err(RestError::Http(status));
                }
            } else {
                drop(response);
            }
            self.backoff(retries, retry_after).await;
        }
    }
}

const OVERSIZED: RestError = RestError::Response("response exceeds byte limit");

pub(crate) struct Download {
    response: reqwest::Response,
    remaining: usize,
}

impl Download {
    async fn bytes(&mut self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        while let Some(chunk) = self.chunk().await? {
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    pub(crate) fn remaining_bytes(&self) -> usize {
        self.remaining
    }

    pub(crate) fn at_known_end(&self) -> bool {
        self.response.content_length() == Some(0)
    }

    pub(crate) async fn chunk(&mut self) -> Result<Option<axum::body::Bytes>> {
        let chunk = self
            .response
            .chunk()
            .await
            .map_err(|_| RestError::Transport)?;
        if let Some(bytes) = &chunk {
            self.remaining = self.remaining.checked_sub(bytes.len()).ok_or(OVERSIZED)?;
        }
        Ok(chunk)
    }
}

pub(crate) fn has_errors(json: &Value) -> bool {
    json.get("errors")
        .is_some_and(|v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty))
}

fn meta_account_request(url: &Url) -> Option<&str> {
    if !matches!(
        url.host_str(),
        Some("graph.facebook.com" | "localhost" | "127.0.0.1" | "[::1]")
    ) {
        return None;
    }
    let account = url.path().rsplit('/').next()?;
    let id = account.strip_prefix("act_")?;
    (!id.is_empty()
        && id.bytes().all(|b| b.is_ascii_digit())
        && url
            .query_pairs()
            .any(|(k, v)| k == "fields" && v == META_ACCOUNT_FIELDS))
    .then_some(account)
}

fn meta_usage_delay(bytes: &[u8]) -> Option<Duration> {
    let usage = decode_json(bytes).ok()?;
    let minutes = usage
        .as_object()?
        .values()
        .filter_map(Value::as_array)
        .flatten()
        .filter_map(|entry| entry.get("estimated_time_to_regain_access")?.as_u64())
        .max()?;
    (minutes > 0).then(|| Duration::from_secs(minutes.saturating_mul(60)))
}

fn is_meta_throttle(bytes: &[u8]) -> bool {
    let Ok(json) = decode_json(bytes) else {
        return false;
    };
    let error = &json["error"];
    matches!(
        error["code"].as_u64(),
        Some(4 | 17 | 32 | 613 | 80000 | 80003 | 80004 | 80014)
    ) || error["error_subcode"] == 2446079
        || error["is_transient"] == true
}

fn is_throttle(error: &Value) -> bool {
    let Some(code) = error.pointer("/extensions/code").and_then(Value::as_str) else {
        return false;
    };
    ["THROTTLED", "RATELIMITED", "RATE_LIMITED"]
        .iter()
        .any(|name| code.eq_ignore_ascii_case(name))
}

fn cost_delay(json: &Value, throttled: bool, cap_ms: u64) -> Option<Duration> {
    let cost = json.pointer("/extensions/cost")?;
    let status = cost.get("throttleStatus")?;
    let rate = status.get("restoreRate")?.as_f64()?;
    if !rate.is_finite() || rate <= 0.0 {
        return None;
    }
    let available = status.get("currentlyAvailable")?.as_f64()?;
    let requested = cost.get("requestedQueryCost").and_then(Value::as_f64);
    let actual = cost.get("actualQueryCost").and_then(Value::as_f64);
    let seconds = if throttled {
        ((requested.or(actual).unwrap_or(rate) - available) / rate).max(0.5)
    } else {
        (actual.or(requested).unwrap_or(rate) - available) / rate
    };
    let cap = Duration::from_millis(cap_ms);
    (seconds > 0.0).then(|| Duration::try_from_secs_f64(seconds).unwrap_or(cap).min(cap))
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
    fn cost_wait_prefers_requested_on_throttle_and_actual_on_success() {
        let mut json = serde_json::json!({"extensions":{"cost":{
            "requestedQueryCost": 125, "actualQueryCost": 30,
            "throttleStatus":{"currentlyAvailable":25,"restoreRate":100}
        }}});
        assert_eq!(cost_delay(&json, true, 2000), Some(Duration::from_secs(1)));
        assert_eq!(
            cost_delay(&json, false, 2000),
            Some(Duration::from_millis(50))
        );
        json["extensions"]["cost"]["requestedQueryCost"] = Value::Null;
        assert_eq!(
            cost_delay(&json, true, 2000),
            Some(Duration::from_millis(500))
        );
        assert_eq!(cost_delay(&json, true, 40), Some(Duration::from_millis(40)));
        json["extensions"]["cost"]["actualQueryCost"] = Value::from(25);
        assert_eq!(cost_delay(&json, false, 2000), None);
        json["extensions"]["cost"]["throttleStatus"]["restoreRate"] = Value::from(0);
        assert_eq!(cost_delay(&json, true, 2000), None);
    }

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
