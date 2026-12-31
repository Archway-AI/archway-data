//! SSRF and traversal guards for service / webhook URLs.
//!
//! Exact port of Python `archway_sync.manifest._validate_url_common` including CPython
//! 3.13 `urllib.parse.urlsplit` semantics, `ipaddress` global/private classification and
//! BSD `inet_aton` obfuscated-IPv4 detection.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use serde_json::Value;

use crate::ManifestError;
use crate::util::{err, has_control_chars, py_repr};

const LOOPBACK_HOSTS: &[&str] = &["127.0.0.1", "localhost", "::1"];

/// Python `urlsplit` result (only the parts archway validates).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitUrl {
    /// Lowercased scheme (empty when absent).
    pub scheme: String,
    /// Raw network location.
    pub netloc: String,
    /// Path.
    pub path: String,
    /// Query (without `?`).
    pub query: String,
    /// Fragment (without `#`).
    pub fragment: String,
}

impl SplitUrl {
    fn hostinfo(&self) -> &str {
        self.netloc
            .rsplit_once('@')
            .map_or(self.netloc.as_str(), |(_, h)| h)
    }

    fn host_and_port(&self) -> (&str, &str) {
        let hostinfo = self.hostinfo();
        if let Some((_, bracketed)) = hostinfo.split_once('[') {
            let (host, rest) = bracketed.split_once(']').unwrap_or((bracketed, ""));
            let port = rest.split_once(':').map_or("", |(_, p)| p);
            (host, port)
        } else {
            hostinfo.split_once(':').unwrap_or((hostinfo, ""))
        }
    }

    /// Python `SplitResult.hostname` (lowercased host, zone id kept; `None` when empty).
    pub fn hostname(&self) -> Option<String> {
        let (host, _) = self.host_and_port();
        if host.is_empty() {
            return None;
        }
        match host.split_once('%') {
            Some((h, zone)) => Some(format!("{}%{zone}", h.to_lowercase())),
            None => Some(host.to_lowercase()),
        }
    }

    /// Python `SplitResult.username is not None or password is not None`.
    pub fn has_userinfo(&self) -> bool {
        self.netloc.contains('@')
    }

    /// Python `SplitResult.port`: `Ok(None)` when absent, `Err` when invalid / out of range.
    pub fn port(&self) -> Result<Option<u32>, UrlParseError> {
        let (_, port) = self.host_and_port();
        if port.is_empty() {
            return Ok(None);
        }
        if !port.bytes().all(|b| b.is_ascii_digit()) {
            return Err(UrlParseError);
        }
        match port.parse::<u64>() {
            Ok(p) if p <= 65535 => Ok(Some(p as u32)),
            _ => Err(UrlParseError),
        }
    }
}

/// CPython `urlsplit` / `SplitResult.port` would raise `ValueError`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UrlParseError;

impl std::fmt::Display for UrlParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid URL")
    }
}

impl std::error::Error for UrlParseError {}

fn check_bracketed_host(hostname: &str) -> Result<(), UrlParseError> {
    if let Some(rest) = hostname.strip_prefix('v') {
        let (hex, tail) = rest.split_once('.').ok_or(UrlParseError)?;
        if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) || tail.is_empty() {
            return Err(UrlParseError);
        }
        return Ok(());
    }
    match hostname.parse::<IpAddr>() {
        Ok(IpAddr::V6(_)) => Ok(()),
        _ => Err(UrlParseError),
    }
}

/// CPython 3.13 `urllib.parse.urlsplit` for ASCII input; `Err` where CPython raises.
pub fn urlsplit(url: &str) -> Result<SplitUrl, UrlParseError> {
    let mut rest = url;
    let mut scheme = String::new();
    if let Some(i) = url.find(':')
        && i > 0
        && url.as_bytes()[0].is_ascii_alphabetic()
        && url[..i]
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"+-.".contains(&b))
    {
        scheme = url[..i].to_ascii_lowercase();
        rest = &url[i + 1..];
    }
    let mut netloc = String::new();
    if let Some(after) = rest.strip_prefix("//") {
        let delim = after.find(['/', '?', '#']).unwrap_or(after.len());
        netloc = after[..delim].to_string();
        rest = &after[delim..];
        let open = netloc.contains('[');
        let close = netloc.contains(']');
        if open != close {
            return Err(UrlParseError);
        }
        if open {
            let hostport = netloc.rsplit_once('@').map_or(netloc.as_str(), |(_, h)| h);
            let (before, bracketed) = hostport.split_once('[').unwrap_or((hostport, ""));
            if !before.is_empty() {
                return Err(UrlParseError);
            }
            let (host, port) = bracketed.split_once(']').unwrap_or((bracketed, ""));
            if !port.is_empty() && !port.starts_with(':') {
                return Err(UrlParseError);
            }
            check_bracketed_host(host)?;
        }
    }
    let (rest, fragment) = rest.split_once('#').unwrap_or((rest, ""));
    let (path, query) = rest.split_once('?').unwrap_or((rest, ""));
    Ok(SplitUrl {
        scheme,
        netloc,
        path: path.to_string(),
        query: query.to_string(),
        fragment: fragment.to_string(),
    })
}

/// BSD/glibc `inet_aton` acceptance (decimal / octal / hex, 1-4 parts).
pub fn inet_aton_accepts(host: &str) -> bool {
    let parts: Vec<&str> = host.split('.').collect();
    if parts.is_empty() || parts.len() > 4 {
        return false;
    }
    let mut values = Vec::with_capacity(parts.len());
    for part in &parts {
        let bytes = part.as_bytes();
        if bytes.is_empty() || !bytes[0].is_ascii_digit() {
            return false;
        }
        let (digits, radix) =
            if bytes.len() >= 2 && bytes[0] == b'0' && (bytes[1] == b'x' || bytes[1] == b'X') {
                (&part[2..], 16)
            } else if bytes[0] == b'0' {
                (&part[1..], 8)
            } else {
                (*part, 10)
            };
        let mut val: u64 = 0;
        for c in digits.chars() {
            let Some(d) = c.to_digit(radix) else {
                return false;
            };
            val = match val
                .checked_mul(u64::from(radix))
                .and_then(|v| v.checked_add(u64::from(d)))
            {
                Some(v) if v <= 0xffff_ffff => v,
                _ => return false,
            };
        }
        values.push(val);
    }
    let last_max: u64 = match values.len() {
        1 => 0xffff_ffff,
        2 => 0x00ff_ffff,
        3 => 0xffff,
        _ => 0xff,
    };
    let (last, init) = values.split_last().expect("non-empty");
    init.iter().all(|v| *v <= 0xff) && *last <= last_max
}

fn v4_in(addr: Ipv4Addr, net: [u8; 4], prefix: u32) -> bool {
    let mask = if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    };
    (u32::from(addr) & mask) == (u32::from(Ipv4Addr::from(net)) & mask)
}

fn v6_in(addr: Ipv6Addr, net: &str, prefix: u32) -> bool {
    let net: Ipv6Addr = net.parse().expect("static network");
    let mask = if prefix == 0 {
        0
    } else {
        u128::MAX << (128 - prefix)
    };
    (u128::from(addr) & mask) == (u128::from(net) & mask)
}

const V4_PRIVATE: &[([u8; 4], u32)] = &[
    ([0, 0, 0, 0], 8),
    ([10, 0, 0, 0], 8),
    ([127, 0, 0, 0], 8),
    ([169, 254, 0, 0], 16),
    ([172, 16, 0, 0], 12),
    ([192, 0, 0, 0], 24),
    ([192, 0, 0, 170], 31),
    ([192, 0, 2, 0], 24),
    ([192, 168, 0, 0], 16),
    ([198, 18, 0, 0], 15),
    ([198, 51, 100, 0], 24),
    ([203, 0, 113, 0], 24),
    ([240, 0, 0, 0], 4),
    ([255, 255, 255, 255], 32),
];
const V4_PRIVATE_EXCEPTIONS: &[([u8; 4], u32)] = &[([192, 0, 0, 9], 32), ([192, 0, 0, 10], 32)];
const V6_PRIVATE: &[(&str, u32)] = &[
    ("::1", 128),
    ("::", 128),
    ("::ffff:0:0", 96),
    ("64:ff9b:1::", 48),
    ("100::", 64),
    ("2001::", 23),
    ("2001:db8::", 32),
    ("2002::", 16),
    ("3fff::", 20),
    ("fc00::", 7),
    ("fe80::", 10),
];
const V6_PRIVATE_EXCEPTIONS: &[(&str, u32)] = &[
    ("2001:1::1", 128),
    ("2001:1::2", 128),
    ("2001:3::", 32),
    ("2001:4:112::", 48),
    ("2001:20::", 28),
    ("2001:30::", 28),
];
const V6_RESERVED: &[(&str, u32)] = &[
    ("::", 8),
    ("100::", 8),
    ("200::", 7),
    ("400::", 6),
    ("800::", 5),
    ("1000::", 4),
    ("4000::", 3),
    ("6000::", 3),
    ("8000::", 3),
    ("a000::", 3),
    ("c000::", 3),
    ("e000::", 4),
    ("f000::", 5),
    ("f800::", 6),
    ("fe00::", 9),
];

fn v4_is_private(a: Ipv4Addr) -> bool {
    V4_PRIVATE.iter().any(|(n, p)| v4_in(a, *n, *p))
        && !V4_PRIVATE_EXCEPTIONS.iter().any(|(n, p)| v4_in(a, *n, *p))
}

fn v4_is_global(a: Ipv4Addr) -> bool {
    !v4_in(a, [100, 64, 0, 0], 10) && !v4_is_private(a)
}

fn v6_mapped(a: Ipv6Addr) -> Option<Ipv4Addr> {
    let seg = a.segments();
    if seg[..5].iter().all(|s| *s == 0) && seg[5] == 0xffff {
        Some(Ipv4Addr::new(
            (seg[6] >> 8) as u8,
            seg[6] as u8,
            (seg[7] >> 8) as u8,
            seg[7] as u8,
        ))
    } else {
        None
    }
}

/// Python `ip.is_loopback`.
fn is_loopback(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(a) => v4_in(a, [127, 0, 0, 0], 8),
        IpAddr::V6(a) => match v6_mapped(a) {
            Some(v4) => v4_in(v4, [127, 0, 0, 0], 8),
            None => a == Ipv6Addr::LOCALHOST,
        },
    }
}

/// Python `ip.is_multicast or ip.is_reserved or ip.is_unspecified or not ip.is_global`.
fn is_non_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(a) => {
            v4_in(a, [224, 0, 0, 0], 4)
                || v4_in(a, [240, 0, 0, 0], 4)
                || a.is_unspecified()
                || !v4_is_global(a)
        }
        IpAddr::V6(a) => {
            if let Some(v4) = v6_mapped(a) {
                return is_non_public(IpAddr::V4(v4)) || a.is_unspecified();
            }
            let multicast = v6_in(a, "ff00::", 8);
            let reserved = V6_RESERVED.iter().any(|(n, p)| v6_in(a, n, *p));
            let private = V6_PRIVATE.iter().any(|(n, p)| v6_in(a, n, *p))
                && !V6_PRIVATE_EXCEPTIONS.iter().any(|(n, p)| v6_in(a, n, *p));
            multicast || reserved || a.is_unspecified() || private
        }
    }
}

fn finish(value: &str, allow_query: bool) -> String {
    if allow_query {
        value.to_string()
    } else {
        value.trim_end_matches('/').to_string()
    }
}

pub(crate) fn validate_url_value(
    label: &str,
    value: Option<&Value>,
    allow_query: bool,
    allowed_https_hosts: Option<&[&str]>,
    allowed_https_suffix: Option<&str>,
) -> Result<String, ManifestError> {
    let v = match value {
        Some(Value::String(s))
            if !s.is_empty()
                && s.len() <= 1024
                && s.is_ascii()
                && s.bytes().all(|b| (0x21..=0x7e).contains(&b))
                && !has_control_chars(s) =>
        {
            s.as_str()
        }
        _ => {
            return Err(err(format!(
                "{label} must be a bounded printable ASCII URL string"
            )));
        }
    };
    if v.contains('#') || v.contains('\\') {
        return Err(err(format!(
            "{label} must not contain fragment or backslash characters"
        )));
    }
    if !allow_query && v.contains('?') {
        return Err(err(format!("{label} must not contain query characters")));
    }
    let parsed = urlsplit(v).map_err(|_| err(format!("{label} has an invalid host")))?;
    let host = match parsed.hostname() {
        Some(h) if !parsed.netloc.is_empty() => h,
        _ => return Err(err(format!("{label} must include an explicit host"))),
    };
    if parsed.has_userinfo() {
        return Err(err(format!("{label} must not embed userinfo credentials")));
    }
    if !parsed.fragment.is_empty() || (!allow_query && !parsed.query.is_empty()) {
        return Err(err(format!(
            "{label} must not include disallowed query or fragment components"
        )));
    }
    if parsed.hostinfo().ends_with(':') {
        return Err(err(format!("{label} has an empty port")));
    }
    let port = parsed
        .port()
        .map_err(|_| err(format!("{label} has an invalid port")))?;
    if port == Some(0) {
        return Err(err(format!("{label} port must be positive")));
    }
    let decoded = archway_data_core::pyfmt::py_unquote(&parsed.path);
    for candidate in [parsed.path.as_str(), decoded.as_str()] {
        if candidate.contains(';') || candidate.contains('\\') {
            return Err(err(format!(
                "{label} path must not contain semicolon or backslash characters"
            )));
        }
        if candidate.split('/').any(|seg| seg == "." || seg == "..") {
            return Err(err(format!("{label} path must not contain dot segments")));
        }
    }
    let scheme = parsed.scheme.as_str();
    if host.contains('%') {
        return Err(err(format!(
            "{label} host must not contain IPv6 zone identifiers"
        )));
    }
    let ip: Option<IpAddr> = host.parse().ok();
    if let Some(addr) = ip {
        if is_loopback(addr) {
            if scheme != "http" && scheme != "https" {
                return Err(err(format!(
                    "{label} must use https (or http only on loopback)"
                )));
            }
            return Ok(finish(v, allow_query));
        }
        if let IpAddr::V6(a) = addr {
            if v6_mapped(a).is_some() {
                return Err(err(format!(
                    "{label} must not use IPv4-mapped IPv6 literals"
                )));
            }
            if v6_in(a, "::", 96) {
                return Err(err(format!(
                    "{label} must not use deprecated IPv4-compatible IPv6 literals"
                )));
            }
            if v6_in(a, "64:ff9b::", 96) || v6_in(a, "64:ff9b:1::", 48) {
                return Err(err(format!("{label} must not target NAT64 IPv6 prefixes")));
            }
        }
        if is_non_public(addr) {
            return Err(err(format!(
                "{label} must not target private, link-local, multicast, or reserved IP addresses"
            )));
        }
    } else if inet_aton_accepts(&host) {
        return Err(err(format!(
            "{label} must not use non-canonical/obfuscated IPv4 literals"
        )));
    }
    let loopback_name = LOOPBACK_HOSTS.contains(&host.as_str());
    if scheme == "http" {
        if loopback_name {
            return Ok(finish(v, allow_query));
        }
        return Err(err(format!(
            "{label} must use https (or http only on loopback for local tests)"
        )));
    }
    if scheme != "https" {
        return Err(err(format!("{label} must use https")));
    }
    if !loopback_name {
        if ip.is_none() {
            let bad_suffix = [".internal", ".local", ".localhost", ".localdomain", "."]
                .iter()
                .any(|s| host.ends_with(s));
            if !host.contains('.') || bad_suffix {
                return Err(err(format!(
                    "{label} host {} must be a public FQDN",
                    py_repr(&host)
                )));
            }
        }
        if let Some(hosts) = allowed_https_hosts
            && !hosts.contains(&host.as_str())
        {
            let mut sorted: Vec<&str> = hosts.to_vec();
            sorted.sort_unstable();
            let listed: Vec<String> = sorted.iter().map(|h| py_repr(h)).collect();
            return Err(err(format!(
                "{label} host {} is not in the allowed host set [{}]",
                py_repr(&host),
                listed.join(", ")
            )));
        }
        if let Some(suffix) = allowed_https_suffix
            && !(host.ends_with(suffix) && host.len() > suffix.len())
        {
            return Err(err(format!(
                "{label} host {} must match *{suffix}",
                py_repr(&host)
            )));
        }
    }
    Ok(finish(v, allow_query))
}

/// Validate an HTTPS (or loopback HTTP) service URL with SSRF and traversal guards.
/// Returns the URL with trailing `/` stripped (Python `validate_service_url`).
pub fn validate_service_url(
    label: &str,
    value: &str,
    allowed_https_hosts: Option<&[&str]>,
    allowed_https_suffix: Option<&str>,
) -> Result<String, ManifestError> {
    validate_url_value(
        label,
        Some(&Value::String(value.to_string())),
        false,
        allowed_https_hosts,
        allowed_https_suffix,
    )
}

/// Validate an alert webhook URL (query strings permitted; Python `validate_webhook_url`).
pub fn validate_webhook_url(label: &str, value: &str) -> Result<String, ManifestError> {
    validate_url_value(
        label,
        Some(&Value::String(value.to_string())),
        true,
        None,
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ssrf_bypasses_rejected() {
        for bad in [
            "https://169.254.169.254/latest",
            "http://169.254.169.254",
            "https://user@api.stripe.com",
            "https://@api.stripe.com",
            "https://user:pw@api.stripe.com",
            "https://10.0.0.1",
            "https://[::ffff:169.254.169.254]",
            "https://[fe80::1]",
            "https://[64:ff9b::a9fe:a9fe]",
            "https://2852039166",
            "https://0xa9fea9fe",
            "https://169.254.43518",
            "https://0251.0376.0251.0376",
            "https://metadata.google.internal",
            "https://intranet",
            "https://host.local",
            "http://example.com",
            "ftp://example.com",
            "https://example.com/a/../b",
            "https://example.com/a/%2e%2e/b",
            "https://example.com/a;b",
            "https://example.com/?q=1",
            "https://example.com/#f",
            "https://example.com:",
            "https://example.com:0",
            "https://example.com:99999",
            "https://example.com:0x10",
            "https://[zz]",
            "https://[::1",
            "https://exa mple.com",
            "https://ex\u{e9}mple.com",
            "https://[fe80::1%25eth0]",
            "https://100.64.0.1",
        ] {
            assert!(validate_service_url("u", bad, None, None).is_err(), "{bad}");
        }
        assert!(
            validate_service_url(
                "u",
                "https://api.judge.me.evil.com",
                None,
                Some(".judge.me")
            )
            .is_err()
        );
        assert!(
            validate_service_url("u", "https://evil.com", Some(&["api.stripe.com"]), None).is_err()
        );
        assert!(
            validate_service_url("u", "https://myshopify.com", None, Some(".myshopify.com"))
                .is_err()
        );
    }

    #[test]
    fn valid_urls_accepted_and_normalized() {
        assert_eq!(
            validate_service_url("u", "https://a.klaviyo.com/api/", None, None).unwrap(),
            "https://a.klaviyo.com/api"
        );
        assert_eq!(
            validate_service_url("u", "http://127.0.0.1:8080/x", None, None).unwrap(),
            "http://127.0.0.1:8080/x"
        );
        assert_eq!(
            validate_service_url("u", "http://localhost:9/", Some(&["a.com"]), None).unwrap(),
            "http://localhost:9"
        );
        assert_eq!(
            validate_service_url("u", "http://[::1]:5/", None, None).unwrap(),
            "http://[::1]:5"
        );
        validate_service_url("u", "https://8.8.8.8", None, None).unwrap();
        validate_service_url(
            "u",
            "https://shop.myshopify.com",
            None,
            Some(".myshopify.com"),
        )
        .unwrap();
        validate_service_url(
            "u",
            "HTTPS://API.STRIPE.COM/v1",
            Some(&["api.stripe.com"]),
            None,
        )
        .unwrap();
        assert_eq!(
            validate_webhook_url(
                "w",
                "https://chat.googleapis.com/v1/spaces/x/messages?key=k&token=t"
            )
            .unwrap(),
            "https://chat.googleapis.com/v1/spaces/x/messages?key=k&token=t"
        );
    }

    #[test]
    fn inet_aton_semantics() {
        for ok in [
            "1",
            "2852039166",
            "0xa9fea9fe",
            "169.254.43518",
            "1.2.3",
            "0251.0376.0251.0376",
            "0x",
        ] {
            assert!(inet_aton_accepts(ok), "{ok}");
        }
        for bad in [
            "example.com",
            "1.2.3.4.5",
            "256.1.1.1",
            "1..2",
            "08",
            "1.2.3.",
            "4294967296",
            "a1",
        ] {
            assert!(!inet_aton_accepts(bad), "{bad}");
        }
    }
}
