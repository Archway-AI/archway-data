//! Lean object-store client: SigV4 S3 / Cloudflare R2 / MinIO and bearer-token GCS (XML API).
//!
//! * Uploads are conditional creates (`If-None-Match: *` on S3, `x-goog-if-generation-match: 0`
//!   on GCS). Uploads are never retried and `409` / `412` always surface as
//!   [`LakehouseError::PreconditionFailed`].
//! * Content integrity is enforced **server-side**:
//!   * S3 / R2 / MinIO: the payload SHA-256 is signed (`x-amz-content-sha256`) and sent as
//!     `x-amz-checksum-sha256`, which the service validates before storing the object.
//!   * GCS: the payload CRC32C is sent as `x-goog-hash: crc32c=…`, which GCS validates before
//!     storing the object; the follow-up `HEAD` must then report the *server-computed*
//!     `x-goog-hash` CRC32C, which is compared with the local value (absent → fail closed).
//! * Every upload also carries an `archway-sha256` user-metadata entry and is followed by a
//!   `HEAD` checking the stored length and that metadata. That metadata is client-asserted:
//!   it proves the object we created is the one we described, not that the service hashed
//!   the bytes (the server-side checks above do that).
//! * `GET` / `HEAD` retry with bounded exponential backoff on `429` / `503` only.
//! * Every key must lie under the configured `s3://bucket/prefix` root.
//! * Error bodies are never read; error values never contain headers or credentials.

use reqwest::Method;
use reqwest::blocking::RequestBuilder;
use sha2::{Digest, Sha256};
use url::Url;

use crate::error::{LakehouseError, Result, SecretString};
use crate::http::{Http, HttpOptions, read_bounded, status_error};
use crate::location::{StorageUri, StoreScheme, host_header, validate_endpoint, validate_key};
use crate::sigv4::{self, Credentials, EMPTY_PAYLOAD_SHA256, SigningRequest, sha256_hex};

/// User-metadata key holding the uploaded payload's hex SHA-256.
pub const SHA256_METADATA_KEY: &str = "archway-sha256";
/// Default bound on `GET` bodies (512 MiB).
pub const DEFAULT_MAX_GET_BYTES: u64 = 512 * 1024 * 1024;

/// S3 bucket addressing style.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3Addressing {
    /// `https://endpoint/bucket/key` (MinIO, R2, test servers).
    PathStyle,
    /// `https://bucket.endpoint/key` (AWS).
    VirtualHosted,
}

/// S3-compatible store configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Config {
    /// Service endpoint (`https://...`).
    pub endpoint: String,
    /// Signing region (`auto` for R2).
    pub region: String,
    /// Credentials.
    pub credentials: Credentials,
    /// Addressing style.
    pub addressing: S3Addressing,
}

impl S3Config {
    /// AWS S3 in `region` (virtual-hosted addressing).
    pub fn aws(region: impl Into<String>, credentials: Credentials) -> Self {
        let region = region.into();
        S3Config {
            endpoint: format!("https://s3.{region}.amazonaws.com"),
            region,
            credentials,
            addressing: S3Addressing::VirtualHosted,
        }
    }

    /// Cloudflare R2 (`https://<account>.r2.cloudflarestorage.com`, region `auto`).
    pub fn r2(account_id: &str, credentials: Credentials) -> Self {
        S3Config {
            endpoint: format!("https://{account_id}.r2.cloudflarestorage.com"),
            region: "auto".into(),
            credentials,
            addressing: S3Addressing::PathStyle,
        }
    }

    /// Any S3-compatible endpoint with path-style addressing (MinIO, test servers).
    pub fn custom(
        endpoint: impl Into<String>,
        region: impl Into<String>,
        credentials: Credentials,
    ) -> Self {
        S3Config {
            endpoint: endpoint.into(),
            region: region.into(),
            credentials,
            addressing: S3Addressing::PathStyle,
        }
    }
}

/// Google Cloud Storage configuration (XML API, OAuth2 bearer token).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcsConfig {
    /// Endpoint (default `https://storage.googleapis.com`).
    pub endpoint: String,
    /// OAuth2 access token.
    pub bearer_token: SecretString,
}

impl GcsConfig {
    /// Production endpoint with `token`.
    pub fn new(bearer_token: impl Into<SecretString>) -> Self {
        GcsConfig {
            endpoint: "https://storage.googleapis.com".into(),
            bearer_token: bearer_token.into(),
        }
    }

    /// Custom endpoint (tests / emulators).
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = endpoint.into();
        self
    }
}

#[derive(Debug, Clone)]
enum Backend {
    S3 {
        endpoint: Url,
        region: String,
        credentials: Credentials,
        addressing: S3Addressing,
    },
    Gcs {
        endpoint: Url,
        token: SecretString,
    },
}

/// Result of a verified conditional upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutOutcome {
    /// Bucket-relative key.
    pub key: String,
    /// Absolute `s3://` / `gs://` URI.
    pub uri: String,
    /// Hex SHA-256 of the uploaded bytes (verified against the stored object).
    pub sha256: String,
    /// Uploaded length.
    pub bytes: u64,
}

/// `HEAD` metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    /// Stored length.
    pub content_length: u64,
    /// Stored `archway-sha256` metadata, when present (client-asserted).
    pub sha256: Option<String>,
    /// GCS only: the server-computed CRC32C (`x-goog-hash: crc32c=…`, base64), when present.
    pub gcs_crc32c: Option<String>,
}

/// Object-store client bound to one `scheme://bucket/prefix` root.
#[derive(Debug, Clone)]
pub struct ObjectStore {
    root: StorageUri,
    backend: Backend,
    http: Http,
    max_get_bytes: u64,
}

fn base64(data: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        out.push(T[(n >> 18) as usize & 63] as char);
        out.push(T[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            T[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            T[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// CRC-32C (Castagnoli) of `data`.
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// Base64 of the big-endian CRC-32C of `data` (the GCS `x-goog-hash: crc32c=` form).
pub fn crc32c_base64(data: &[u8]) -> String {
    base64(&crc32c(data).to_be_bytes())
}

/// Extract the `crc32c=` value from (possibly repeated / comma-joined) `x-goog-hash` headers.
fn goog_crc32c(headers: &reqwest::header::HeaderMap) -> Option<String> {
    headers
        .get_all("x-goog-hash")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .find_map(|part| part.trim().strip_prefix("crc32c="))
        .filter(|v| {
            v.len() == 8
                && v.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/' || b == b'=')
        })
        .map(str::to_string)
}

/// Base64 (standard alphabet, padded) of the raw SHA-256 of `data`.
pub fn sha256_base64(data: &[u8]) -> String {
    base64(&Sha256::digest(data))
}

fn amz_now() -> String {
    chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string()
}

impl ObjectStore {
    /// S3-compatible store rooted at `root` (`s3://bucket/prefix`).
    pub fn s3(root: &str, config: S3Config, opts: HttpOptions) -> Result<Self> {
        let root = StorageUri::parse(root)?;
        if root.scheme != StoreScheme::S3 {
            return Err(LakehouseError::InvalidConfig(
                "S3 object store requires an s3:// root",
            ));
        }
        if config.credentials.access_key_id.is_empty()
            || config.credentials.secret_access_key.is_empty()
        {
            return Err(LakehouseError::InvalidConfig("S3 credentials are empty"));
        }
        if config.region.is_empty()
            || !config
                .region
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-')
        {
            return Err(LakehouseError::InvalidConfig("invalid S3 region"));
        }
        let endpoint = validate_endpoint(&config.endpoint, opts.allow_insecure_loopback_for_tests)?;
        // Dotted buckets break virtual-hosted TLS; fall back to path style.
        let addressing = if root.bucket.contains('.') {
            S3Addressing::PathStyle
        } else {
            config.addressing
        };
        Ok(ObjectStore {
            root,
            backend: Backend::S3 {
                endpoint,
                region: config.region,
                credentials: config.credentials,
                addressing,
            },
            http: Http::new(&opts)?,
            max_get_bytes: DEFAULT_MAX_GET_BYTES,
        })
    }

    /// GCS store rooted at `root` (`gs://bucket/prefix`).
    pub fn gcs(root: &str, config: GcsConfig, opts: HttpOptions) -> Result<Self> {
        let root = StorageUri::parse(root)?;
        if root.scheme != StoreScheme::Gcs {
            return Err(LakehouseError::InvalidConfig(
                "GCS object store requires a gs:// root",
            ));
        }
        if config.bearer_token.is_empty() {
            return Err(LakehouseError::InvalidConfig("GCS bearer token is empty"));
        }
        let endpoint = validate_endpoint(&config.endpoint, opts.allow_insecure_loopback_for_tests)?;
        Ok(ObjectStore {
            root,
            backend: Backend::Gcs {
                endpoint,
                token: config.bearer_token,
            },
            http: Http::new(&opts)?,
            max_get_bytes: DEFAULT_MAX_GET_BYTES,
        })
    }

    /// Override the `GET` body bound.
    #[must_use]
    pub fn with_max_get_bytes(mut self, limit: u64) -> Self {
        self.max_get_bytes = limit;
        self
    }

    /// Configured root.
    pub fn root(&self) -> &StorageUri {
        &self.root
    }

    fn check_key(&self, key: &str) -> Result<()> {
        validate_key(key)?;
        if !self.root.contains_key(key) {
            return Err(LakehouseError::InvalidLocation(
                "key is outside the configured store prefix",
            ));
        }
        Ok(())
    }

    /// `(url, canonical uri, host header)` for `key`.
    fn target(&self, key: &str) -> Result<(Url, String, String)> {
        let encoded_key = sigv4::uri_encode(key, true);
        let bucket = &self.root.bucket;
        let (mut url, path) = match &self.backend {
            Backend::S3 {
                endpoint,
                addressing: S3Addressing::VirtualHosted,
                ..
            } => {
                let mut url = endpoint.clone();
                let host = format!(
                    "{bucket}.{}",
                    endpoint
                        .host_str()
                        .ok_or(LakehouseError::InvalidConfig("endpoint has no host"))?
                );
                url.set_host(Some(&host))
                    .map_err(|_| LakehouseError::InvalidConfig("invalid virtual-hosted host"))?;
                let base = endpoint.path().trim_end_matches('/');
                (url, format!("{base}/{encoded_key}"))
            }
            Backend::S3 { endpoint, .. } | Backend::Gcs { endpoint, .. } => {
                let base = endpoint.path().trim_end_matches('/');
                (
                    endpoint.clone(),
                    format!("{base}/{}/{encoded_key}", sigv4::uri_encode(bucket, false)),
                )
            }
        };
        url.set_path(&path);
        let host = host_header(&url)?;
        Ok((url, path, host))
    }

    fn request(
        &self,
        method: Method,
        key: &str,
        body: Option<&[u8]>,
        extra: &[(String, String)],
    ) -> Result<RequestBuilder> {
        let (url, canonical_uri, host) = self.target(key)?;
        let mut builder = self.http.client.request(method.clone(), url);
        match &self.backend {
            Backend::S3 {
                region,
                credentials,
                ..
            } => {
                let payload_sha = body.map_or_else(|| EMPTY_PAYLOAD_SHA256.to_string(), sha256_hex);
                let amz_date = amz_now();
                let mut headers: Vec<(String, String)> = vec![
                    ("host".into(), host),
                    ("x-amz-content-sha256".into(), payload_sha.clone()),
                    ("x-amz-date".into(), amz_date.clone()),
                ];
                if let Some(token) = &credentials.session_token {
                    headers.push(("x-amz-security-token".into(), token.expose().to_string()));
                }
                headers.extend(extra.iter().cloned());
                let signed = sigv4::sign(
                    credentials,
                    &SigningRequest {
                        method: method.as_str(),
                        canonical_uri: &canonical_uri,
                        query: &[],
                        headers: &headers,
                        payload_sha256: &payload_sha,
                        amz_date: &amz_date,
                        region,
                        service: "s3",
                    },
                );
                for (k, v) in headers.iter().filter(|(k, _)| k != "host") {
                    builder = builder.header(k.as_str(), v.as_str());
                }
                builder = builder.header("authorization", signed.authorization);
            }
            Backend::Gcs { token, .. } => {
                builder = builder.bearer_auth(token.expose());
                for (k, v) in extra {
                    builder = builder.header(k.as_str(), v.as_str());
                }
            }
        }
        if let Some(b) = body {
            builder = builder
                .header("content-type", "application/octet-stream")
                .body(b.to_vec());
        }
        Ok(builder)
    }

    /// Absolute URI of a bucket-relative key.
    pub fn uri(&self, key: &str) -> String {
        self.root.uri_for_key(key)
    }

    /// Conditionally create `key` with `body` (never overwrites), then verify the stored
    /// object's length and SHA-256 metadata with a `HEAD`.
    pub fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<PutOutcome> {
        const OP: &str = "object_put";
        self.check_key(key)?;
        let sha = sha256_hex(body);
        let extra: Vec<(String, String)> = match &self.backend {
            Backend::S3 { .. } => vec![
                ("if-none-match".into(), "*".into()),
                ("x-amz-checksum-sha256".into(), sha256_base64(body)),
                (format!("x-amz-meta-{SHA256_METADATA_KEY}"), sha.clone()),
            ],
            Backend::Gcs { .. } => vec![
                ("x-goog-if-generation-match".into(), "0".into()),
                (
                    "x-goog-hash".into(),
                    format!("crc32c={}", crc32c_base64(body)),
                ),
                (format!("x-goog-meta-{SHA256_METADATA_KEY}"), sha.clone()),
            ],
        };
        let resp = self.http.send(OP, false, &|| {
            self.request(Method::PUT, key, Some(body), &extra)
        })?;
        let status = resp.status().as_u16();
        drop(resp);
        if !(200..300).contains(&status) {
            return Err(status_error(OP, status));
        }
        let meta = self
            .head(key)?
            .ok_or(LakehouseError::ChecksumMismatch { operation: OP })?;
        if meta.content_length != body.len() as u64 || meta.sha256.as_deref() != Some(sha.as_str())
        {
            return Err(LakehouseError::ChecksumMismatch { operation: OP });
        }
        if matches!(self.backend, Backend::Gcs { .. })
            && meta.gcs_crc32c.as_deref() != Some(crc32c_base64(body).as_str())
        {
            return Err(LakehouseError::ChecksumMismatch { operation: OP });
        }
        Ok(PutOutcome {
            key: key.to_string(),
            uri: self.uri(key),
            sha256: sha,
            bytes: body.len() as u64,
        })
    }

    /// `HEAD key`; `None` when absent.
    pub fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        const OP: &str = "object_head";
        self.check_key(key)?;
        let resp = self
            .http
            .send(OP, true, &|| self.request(Method::HEAD, key, None, &[]))?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            return Err(status_error(OP, status));
        }
        let h = resp.headers();
        let content_length = h
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or(LakehouseError::InvalidResponse {
                operation: OP,
                reason: "HEAD response lacks a valid content-length",
            })?;
        let meta_header = match &self.backend {
            Backend::S3 { .. } => format!("x-amz-meta-{SHA256_METADATA_KEY}"),
            Backend::Gcs { .. } => format!("x-goog-meta-{SHA256_METADATA_KEY}"),
        };
        let sha256 = h
            .get(meta_header.as_str())
            .and_then(|v| v.to_str().ok())
            .filter(|v| v.len() == 64 && v.bytes().all(|b| b.is_ascii_hexdigit()))
            .map(str::to_ascii_lowercase);
        let gcs_crc32c = match &self.backend {
            Backend::Gcs { .. } => goog_crc32c(h),
            Backend::S3 { .. } => None,
        };
        Ok(Some(ObjectMeta {
            content_length,
            sha256,
            gcs_crc32c,
        }))
    }

    /// `GET key` (bounded).
    pub fn get(&self, key: &str) -> Result<Vec<u8>> {
        const OP: &str = "object_get";
        self.check_key(key)?;
        let resp = self
            .http
            .send(OP, true, &|| self.request(Method::GET, key, None, &[]))?;
        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(status_error(OP, status));
        }
        read_bounded(OP, resp, self.max_get_bytes)
    }

    /// `GET key` and verify its SHA-256.
    pub fn get_verified(&self, key: &str, sha256: &str) -> Result<Vec<u8>> {
        let body = self.get(key)?;
        if sha256_hex(&body) != sha256 {
            return Err(LakehouseError::ChecksumMismatch {
                operation: "object_get",
            });
        }
        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> ObjectStore {
        ObjectStore::s3(
            "s3://lake-bucket/wh",
            S3Config::custom(
                "http://127.0.0.1:9",
                "us-east-1",
                Credentials::new("TESTACCESSKEY0001", "test-secret-value"),
            ),
            HttpOptions {
                allow_insecure_loopback_for_tests: true,
                ..HttpOptions::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn crc32c_known_vectors() {
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
        let mut h = reqwest::header::HeaderMap::new();
        h.append(
            "x-goog-hash",
            "md5=AAAAAAAAAAAAAAAAAAAAAA==, crc32c=4waSgw=="
                .parse()
                .unwrap(),
        );
        assert_eq!(goog_crc32c(&h).as_deref(), Some("4waSgw=="));
        assert_eq!(crc32c_base64(b"123456789"), "4waSgw==");
    }

    #[test]
    fn base64_rfc4648() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(b"foobar"), "Zm9vYmFy");
    }

    #[test]
    fn keys_are_confined_and_urls_built() {
        let s = store();
        assert!(s.put_if_absent("other/x", b"x").is_err());
        assert!(s.get("wh/../x").is_err());
        assert!(s.head("wh/a\0").is_err());
        let (url, canon, host) = s.target("wh/ns/t/a=b.parquet").unwrap();
        assert_eq!(canon, "/lake-bucket/wh/ns/t/a%3Db.parquet");
        assert_eq!(
            url.as_str(),
            "http://127.0.0.1:9/lake-bucket/wh/ns/t/a%3Db.parquet"
        );
        assert_eq!(host, "127.0.0.1:9");
        assert!(!format!("{s:?}").contains("test-secret-value"));
    }

    #[test]
    fn virtual_hosted_and_insecure_refusals() {
        let creds = Credentials::new("TESTACCESSKEY0001", "x");
        let s = ObjectStore::s3(
            "s3://lake-bucket/wh",
            S3Config::aws("eu-west-1", creds.clone()),
            HttpOptions::default(),
        )
        .unwrap();
        let (url, canon, host) = s.target("wh/a.parquet").unwrap();
        assert_eq!(host, "lake-bucket.s3.eu-west-1.amazonaws.com");
        assert_eq!(canon, "/wh/a.parquet");
        assert_eq!(
            url.as_str(),
            "https://lake-bucket.s3.eu-west-1.amazonaws.com/wh/a.parquet"
        );
        assert!(matches!(
            ObjectStore::s3(
                "s3://lake-bucket",
                S3Config::custom("http://127.0.0.1:9000", "us-east-1", creds.clone()),
                HttpOptions::default()
            ),
            Err(LakehouseError::InsecureTransport(_))
        ));
        assert!(
            ObjectStore::gcs(
                "s3://lake-bucket",
                GcsConfig::new("t"),
                HttpOptions::default()
            )
            .is_err()
        );
        let r2 = S3Config::r2("abc123", creds);
        assert_eq!(r2.endpoint, "https://abc123.r2.cloudflarestorage.com");
        assert_eq!(r2.region, "auto");
    }
}
