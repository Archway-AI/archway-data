//! URL, bucket and key guards.
//!
//! * Endpoints are HTTPS-only. Plain HTTP is accepted only for loopback hosts and only
//!   when the caller sets `allow_insecure_loopback_for_tests`.
//! * Endpoints may not carry userinfo, a query or a fragment; IP-literal hosts in private,
//!   link-local (cloud metadata), unspecified or multicast ranges are refused unless they
//!   are loopback under the test flag.
//! * Buckets follow the S3 / GCS naming rules; keys and prefixes are restricted to a
//!   conservative character set and may never contain `..`, `.` segments, empty segments,
//!   NUL / control characters or backslashes.

use std::net::IpAddr;

use url::{Host, Url};

use crate::error::{LakehouseError, Result};

/// Object-store scheme.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoreScheme {
    /// `s3://` (AWS S3, Cloudflare R2, MinIO).
    S3,
    /// `gs://` (Google Cloud Storage).
    Gcs,
}

impl StoreScheme {
    /// URI scheme spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            StoreScheme::S3 => "s3",
            StoreScheme::Gcs => "gs",
        }
    }
}

/// A parsed `s3://bucket/prefix` / `gs://bucket/prefix` location.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StorageUri {
    /// Scheme.
    pub scheme: StoreScheme,
    /// Validated bucket.
    pub bucket: String,
    /// Validated key prefix without leading / trailing `/` (may be empty).
    pub prefix: String,
}

impl StorageUri {
    /// Parse and validate.
    pub fn parse(raw: &str) -> Result<Self> {
        check_text(raw)?;
        let (scheme, rest) = if let Some(r) = raw.strip_prefix("s3://") {
            (StoreScheme::S3, r)
        } else if let Some(r) = raw.strip_prefix("gs://") {
            (StoreScheme::Gcs, r)
        } else {
            return Err(LakehouseError::InvalidLocation(
                "storage URI must start with s3:// or gs://",
            ));
        };
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        validate_bucket(scheme, bucket)?;
        let prefix = prefix.trim_end_matches('/');
        if !prefix.is_empty() {
            validate_key(prefix)?;
        }
        Ok(StorageUri {
            scheme,
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
        })
    }

    /// `scheme://bucket[/prefix]`.
    pub fn root(&self) -> String {
        if self.prefix.is_empty() {
            format!("{}://{}", self.scheme.as_str(), self.bucket)
        } else {
            format!("{}://{}/{}", self.scheme.as_str(), self.bucket, self.prefix)
        }
    }

    /// Full URI of a bucket-relative `key`.
    pub fn uri_for_key(&self, key: &str) -> String {
        format!("{}://{}/{key}", self.scheme.as_str(), self.bucket)
    }

    /// Bucket-relative key for `relative` under the prefix (validated).
    pub fn key(&self, relative: &str) -> Result<String> {
        validate_key(relative)?;
        Ok(if self.prefix.is_empty() {
            relative.to_string()
        } else {
            format!("{}/{relative}", self.prefix)
        })
    }

    /// Whether bucket-relative `key` lies at or below the prefix.
    pub fn contains_key(&self, key: &str) -> bool {
        self.prefix.is_empty()
            || key == self.prefix
            || key
                .strip_prefix(&self.prefix)
                .is_some_and(|r| r.starts_with('/'))
    }

    /// Resolve an absolute `scheme://bucket/key` URI to a bucket-relative key inside this
    /// location, refusing other schemes, buckets or prefixes.
    pub fn key_of_uri(&self, uri: &str) -> Result<String> {
        let other = StorageUri::parse(uri)?;
        if other.scheme != self.scheme || other.bucket != self.bucket {
            return Err(LakehouseError::InvalidLocation(
                "location is outside the configured warehouse bucket",
            ));
        }
        if !self.contains_key(&other.prefix) {
            return Err(LakehouseError::InvalidLocation(
                "location is outside the configured warehouse prefix",
            ));
        }
        Ok(other.prefix)
    }
}

fn check_text(raw: &str) -> Result<()> {
    if raw.is_empty() || raw.len() > 2048 {
        return Err(LakehouseError::InvalidLocation(
            "empty or oversized location",
        ));
    }
    if raw.chars().any(|c| c == '\0' || c.is_control()) {
        return Err(LakehouseError::InvalidLocation(
            "location contains NUL or control characters",
        ));
    }
    if raw.contains('\\') {
        return Err(LakehouseError::InvalidLocation(
            "location contains a backslash",
        ));
    }
    Ok(())
}

/// Validate a bucket name (S3: `[a-z0-9.-]{3,63}`; GCS additionally allows `_`).
pub fn validate_bucket(scheme: StoreScheme, bucket: &str) -> Result<()> {
    let ok_char = |c: char| {
        c.is_ascii_lowercase()
            || c.is_ascii_digit()
            || c == '-'
            || c == '.'
            || (scheme == StoreScheme::Gcs && c == '_')
    };
    let edge_ok = |c: Option<char>| c.is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    if !(3..=63).contains(&bucket.len())
        || !bucket.chars().all(ok_char)
        || !edge_ok(bucket.chars().next())
        || !edge_ok(bucket.chars().last())
        || bucket.contains("..")
        || bucket.parse::<std::net::Ipv4Addr>().is_ok()
    {
        return Err(LakehouseError::InvalidLocation("invalid bucket name"));
    }
    Ok(())
}

/// Validate a bucket-relative key or prefix.
pub fn validate_key(key: &str) -> Result<()> {
    check_text(key)?;
    if key.len() > 1024 {
        return Err(LakehouseError::InvalidLocation("key exceeds 1024 bytes"));
    }
    if key.starts_with('/') || key.ends_with('/') {
        return Err(LakehouseError::InvalidLocation(
            "key must not start or end with '/'",
        ));
    }
    for seg in key.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(LakehouseError::InvalidLocation(
                "key contains an empty, '.' or '..' segment",
            ));
        }
        if !seg
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '=' | '+'))
        {
            return Err(LakehouseError::InvalidLocation(
                "key contains characters outside [A-Za-z0-9-_.=+/]",
            ));
        }
    }
    Ok(())
}

fn ip_refused(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || v4.is_documentation()
                || v4.octets()[0] == 100 && (64..128).contains(&v4.octets()[1])
        }
        IpAddr::V6(v6) => {
            v6.is_unspecified()
                || v6.is_multicast()
                || (v6.segments()[0] & 0xfe00) == 0xfc00
                || (v6.segments()[0] & 0xffc0) == 0xfe80
                || v6
                    .to_ipv4_mapped()
                    .is_some_and(|m| ip_refused(IpAddr::V4(m)))
        }
    }
}

fn is_loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

/// Validate an HTTP(S) service endpoint (object store or catalog base URI).
pub fn validate_endpoint(raw: &str, allow_insecure_loopback_for_tests: bool) -> Result<Url> {
    check_text(raw)?;
    if raw.split('/').any(|s| s == ".." || s == ".") {
        return Err(LakehouseError::InvalidLocation(
            "endpoint path must not contain traversal segments",
        ));
    }
    let url =
        Url::parse(raw).map_err(|_| LakehouseError::InvalidLocation("unparseable endpoint URL"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(LakehouseError::InvalidLocation(
            "endpoint URL must not embed credentials",
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(LakehouseError::InvalidLocation(
            "endpoint URL must not carry a query or fragment",
        ));
    }
    if url
        .path()
        .split('/')
        .any(|s| s == ".." || s == "." || s.contains('%'))
    {
        return Err(LakehouseError::InvalidLocation(
            "endpoint path must not contain traversal or encoded segments",
        ));
    }
    let loopback = is_loopback(&url);
    match url.scheme() {
        "https" => {}
        "http" if loopback && allow_insecure_loopback_for_tests => {}
        "http" => {
            return Err(LakehouseError::InsecureTransport(
                "plain HTTP is allowed only for loopback endpoints with allow_insecure_loopback_for_tests",
            ));
        }
        _ => {
            return Err(LakehouseError::InvalidLocation(
                "endpoint scheme must be https",
            ));
        }
    }
    if loopback && !allow_insecure_loopback_for_tests {
        return Err(LakehouseError::InsecureTransport(
            "loopback endpoints require allow_insecure_loopback_for_tests",
        ));
    }
    let ip = match url.host() {
        Some(Host::Ipv4(ip)) => Some(IpAddr::V4(ip)),
        Some(Host::Ipv6(ip)) => Some(IpAddr::V6(ip)),
        Some(Host::Domain(_)) => None,
        None => return Err(LakehouseError::InvalidLocation("endpoint URL has no host")),
    };
    if let Some(ip) = ip
        && !ip.is_loopback()
        && ip_refused(ip)
    {
        return Err(LakehouseError::InvalidLocation(
            "endpoint IP is private, link-local or otherwise non-routable",
        ));
    }
    Ok(url)
}

/// `host[:port]` exactly as an HTTP client sends it in the `Host` header.
pub fn host_header(url: &Url) -> Result<String> {
    let host = url
        .host_str()
        .ok_or(LakehouseError::InvalidLocation("endpoint URL has no host"))?;
    Ok(match url.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_uris() {
        let s = StorageUri::parse("s3://my-bucket/warehouse/prod/").unwrap();
        assert_eq!(s.prefix, "warehouse/prod");
        assert_eq!(
            s.key("ns/t/data/a.parquet").unwrap(),
            "warehouse/prod/ns/t/data/a.parquet"
        );
        assert_eq!(
            s.key_of_uri("s3://my-bucket/warehouse/prod/ns/t").unwrap(),
            "warehouse/prod/ns/t"
        );
        assert!(s.key_of_uri("s3://other-bucket/warehouse/prod/ns").is_err());
        assert!(s.key_of_uri("s3://my-bucket/warehouse/production").is_err());
        assert!(s.key_of_uri("gs://my-bucket/warehouse/prod/x").is_err());
        assert!(StorageUri::parse("gs://g_bucket").is_ok());
        for bad in [
            "s3://my-bucket/../x",
            "s3://my-bucket/a/./b",
            "s3://my-bucket/a//b",
            "s3://my-bucket/a\0b",
            "s3://my-bucket/a\nb",
            "s3://my-bucket/a\\b",
            "s3://My-Bucket/x",
            "s3://ab/x",
            "s3://bad..bucket/x",
            "s3://192.168.0.1/x",
            "http://bucket/x",
            "s3://my-bucket/a b",
        ] {
            assert!(StorageUri::parse(bad).is_err(), "{bad}");
        }
        assert!(validate_key("a/%2e%2e/b").is_err());
    }

    #[test]
    fn endpoints() {
        assert!(validate_endpoint("https://acct.r2.cloudflarestorage.com", false).is_ok());
        assert!(validate_endpoint("https://catalog.example.com/api/catalog", false).is_ok());
        assert!(matches!(
            validate_endpoint("http://catalog.example.com", true),
            Err(LakehouseError::InsecureTransport(_))
        ));
        assert!(matches!(
            validate_endpoint("http://127.0.0.1:9000", false),
            Err(LakehouseError::InsecureTransport(_))
        ));
        assert!(validate_endpoint("http://127.0.0.1:9000", true).is_ok());
        for bad in [
            "https://user:pw@example.com",
            "https://example.com/?x=1",
            "https://example.com/#f",
            "https://169.254.169.254/latest",
            "https://10.0.0.1",
            "https://[fd00::1]",
            "https://example.com/a/../b",
            "ftp://example.com",
            "file:///etc/passwd",
        ] {
            assert!(validate_endpoint(bad, true).is_err(), "{bad}");
        }
    }
}
