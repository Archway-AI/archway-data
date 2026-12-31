//! AWS Signature Version 4 (`AWS4-HMAC-SHA256`) in pure safe Rust (`sha2` + hand-rolled
//! RFC 2104 HMAC).
//!
//! The signer produces the canonical request, the string to sign and the signature
//! exactly as specified by AWS, and is pinned to the official AWS SigV4 test-suite vectors
//! (`get-vanilla`, `get-vanilla-query-order-key-case`) in the unit tests below.
//!
//! [`Credentials`] and [`SigningOutput`] redact secrets / signatures in `Debug`.

use sha2::{Digest, Sha256};

use crate::error::SecretString;

/// Algorithm identifier.
pub const ALGORITHM: &str = "AWS4-HMAC-SHA256";
/// SHA-256 of the empty payload.
pub const EMPTY_PAYLOAD_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// AWS-style credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    /// Access key id (not secret by itself, but never logged in full).
    pub access_key_id: String,
    /// Secret access key.
    pub secret_access_key: SecretString,
    /// Optional STS session token (`x-amz-security-token`).
    pub session_token: Option<SecretString>,
}

impl Credentials {
    /// Static credentials.
    pub fn new(access_key_id: impl Into<String>, secret: impl Into<SecretString>) -> Self {
        Credentials {
            access_key_id: access_key_id.into(),
            secret_access_key: secret.into(),
            session_token: None,
        }
    }

    /// Attach a session token.
    #[must_use]
    pub fn with_session_token(mut self, token: impl Into<SecretString>) -> Self {
        self.session_token = Some(token.into());
        self
    }
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("access_key_id", &"[REDACTED]")
            .field("secret_access_key", &self.secret_access_key)
            .field("session_token", &self.session_token.is_some())
            .finish()
    }
}

/// Lowercase hex SHA-256.
pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

/// HMAC-SHA256 (RFC 2104, block size 64).
pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK];
    let mut opad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let inner = Sha256::new()
        .chain_update(ipad)
        .chain_update(data)
        .finalize();
    let outer = Sha256::new()
        .chain_update(opad)
        .chain_update(inner)
        .finalize();
    outer.into()
}

/// AWS URI-encode: every byte except unreserved `A-Za-z0-9-._~` is `%XX` (uppercase);
/// `/` is kept when `keep_slash`.
pub fn uri_encode(input: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~');
        if unreserved || (keep_slash && b == b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Inputs to one signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SigningRequest<'a> {
    /// HTTP method (uppercase).
    pub method: &'a str,
    /// Canonical (already URI-encoded) absolute path, e.g. `/bucket/key`.
    pub canonical_uri: &'a str,
    /// Query parameters (raw, unencoded); sorted and encoded by the signer.
    pub query: &'a [(String, String)],
    /// Headers to sign (names any case; values raw). Must include `host` and `x-amz-date`.
    pub headers: &'a [(String, String)],
    /// Hex SHA-256 of the payload (or `UNSIGNED-PAYLOAD`).
    pub payload_sha256: &'a str,
    /// `YYYYMMDD'T'HHMMSS'Z'`.
    pub amz_date: &'a str,
    /// Region, e.g. `us-east-1` (`auto` for R2).
    pub region: &'a str,
    /// Service, e.g. `s3`.
    pub service: &'a str,
}

/// Every intermediate artifact of a signature.
#[derive(Clone, PartialEq, Eq)]
pub struct SigningOutput {
    /// Canonical request.
    pub canonical_request: String,
    /// String to sign.
    pub string_to_sign: String,
    /// `date/region/service/aws4_request`.
    pub credential_scope: String,
    /// `;`-joined lowercase signed header names.
    pub signed_headers: String,
    /// Hex signature.
    pub signature: String,
    /// Full `Authorization` header value.
    pub authorization: String,
}

impl std::fmt::Debug for SigningOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SigningOutput")
            .field("credential_scope", &self.credential_scope)
            .field("signed_headers", &self.signed_headers)
            .field("signature", &"[REDACTED]")
            .finish()
    }
}

fn trim_header_value(v: &str) -> String {
    v.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Canonical query string: encode keys and values, sort by encoded key then value.
pub fn canonical_query(query: &[(String, String)]) -> String {
    let mut pairs: Vec<(String, String)> = query
        .iter()
        .map(|(k, v)| (uri_encode(k, false), uri_encode(v, false)))
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// `(canonical headers block, signed header list)`.
pub fn canonical_headers(headers: &[(String, String)]) -> (String, String) {
    let mut h: Vec<(String, String)> = headers
        .iter()
        .map(|(k, v)| (k.to_ascii_lowercase(), trim_header_value(v)))
        .collect();
    h.sort_by(|a, b| a.0.cmp(&b.0));
    let mut merged: Vec<(String, String)> = Vec::with_capacity(h.len());
    for (k, v) in h {
        match merged.last_mut() {
            Some((pk, pv)) if *pk == k => {
                pv.push(',');
                pv.push_str(&v);
            }
            _ => merged.push((k, v)),
        }
    }
    let block = merged
        .iter()
        .map(|(k, v)| format!("{k}:{v}\n"))
        .collect::<String>();
    let names = merged
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");
    (block, names)
}

/// Canonical request and signed header list.
pub fn canonical_request(req: &SigningRequest<'_>) -> (String, String) {
    let (headers, signed) = canonical_headers(req.headers);
    let canonical = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        req.method,
        req.canonical_uri,
        canonical_query(req.query),
        headers,
        signed,
        req.payload_sha256
    );
    (canonical, signed)
}

/// Derive the SigV4 signing key.
pub fn signing_key(secret: &str, date: &str, region: &str, service: &str) -> [u8; 32] {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

/// Sign `req` with `credentials`.
pub fn sign(credentials: &Credentials, req: &SigningRequest<'_>) -> SigningOutput {
    let date = req.amz_date.get(..8).unwrap_or(req.amz_date);
    let credential_scope = format!("{date}/{}/{}/aws4_request", req.region, req.service);
    let (canonical_request, signed_headers) = canonical_request(req);
    let string_to_sign = format!(
        "{ALGORITHM}\n{}\n{credential_scope}\n{}",
        req.amz_date,
        sha256_hex(canonical_request.as_bytes())
    );
    let key = signing_key(
        credentials.secret_access_key.expose(),
        date,
        req.region,
        req.service,
    );
    let signature = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes()));
    let authorization = format!(
        "{ALGORITHM} Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        credentials.access_key_id
    );
    SigningOutput {
        canonical_request,
        string_to_sign,
        credential_scope,
        signed_headers,
        signature,
        authorization,
    }
}

/// Parsed `Authorization: AWS4-HMAC-SHA256 ...` header (used by verifiers and tests).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedAuthorization {
    /// Access key id.
    pub access_key_id: String,
    /// Scope date (`YYYYMMDD`).
    pub date: String,
    /// Region.
    pub region: String,
    /// Service.
    pub service: String,
    /// Signed header names.
    pub signed_headers: Vec<String>,
    /// Hex signature.
    pub signature: String,
}

/// Parse a SigV4 `Authorization` header value.
pub fn parse_authorization(value: &str) -> Option<ParsedAuthorization> {
    let rest = value.strip_prefix(ALGORITHM)?.trim_start();
    let mut credential = None;
    let mut signed = None;
    let mut signature = None;
    for part in rest.split(',') {
        let (k, v) = part.trim().split_once('=')?;
        match k {
            "Credential" => credential = Some(v),
            "SignedHeaders" => signed = Some(v),
            "Signature" => signature = Some(v),
            _ => return None,
        }
    }
    let mut scope = credential?.split('/');
    let access_key_id = scope.next()?.to_string();
    let date = scope.next()?.to_string();
    let region = scope.next()?.to_string();
    let service = scope.next()?.to_string();
    if scope.next()? != "aws4_request" || scope.next().is_some() {
        return None;
    }
    Some(ParsedAuthorization {
        access_key_id,
        date,
        region,
        service,
        signed_headers: signed?.split(';').map(str::to_string).collect(),
        signature: signature?.to_string(),
    })
}

/// Constant-time-ish equality for hex signatures.
pub fn signatures_equal(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    // Official AWS SigV4 test suite credentials (public documentation example values).
    const TEST_ACCESS_KEY: &str = "AKIDEXAMPLE";
    const TEST_SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"; // gitleaks:allow

    fn vanilla_headers() -> Vec<(String, String)> {
        vec![
            ("Host".into(), "example.amazonaws.com".into()),
            ("X-Amz-Date".into(), "20150830T123600Z".into()),
        ]
    }

    #[test]
    fn hmac_rfc4231_case_2() {
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex::encode(mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn aws_sigv4_get_vanilla_vector() {
        let creds = Credentials::new(TEST_ACCESS_KEY, TEST_SECRET);
        let headers = vanilla_headers();
        let req = SigningRequest {
            method: "GET",
            canonical_uri: "/",
            query: &[],
            headers: &headers,
            payload_sha256: EMPTY_PAYLOAD_SHA256,
            amz_date: "20150830T123600Z",
            region: "us-east-1",
            service: "service",
        };
        let out = sign(&creds, &req);
        assert_eq!(
            out.canonical_request,
            "GET\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            out.string_to_sign,
            "AWS4-HMAC-SHA256\n20150830T123600Z\n20150830/us-east-1/service/aws4_request\nbb579772317eb040ac9ed261061d46c1f17a8133879d6129b6e1c25292927e63"
        );
        assert_eq!(
            out.signature,
            "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
        assert_eq!(
            out.authorization,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
        let parsed = parse_authorization(&out.authorization).unwrap();
        assert_eq!(parsed.signed_headers, vec!["host", "x-amz-date"]);
        assert!(!format!("{out:?}").contains(&out.signature));
        assert!(!format!("{creds:?}").contains(TEST_SECRET));
    }

    #[test]
    fn aws_sigv4_get_vanilla_query_order_key_case_vector() {
        let creds = Credentials::new(TEST_ACCESS_KEY, TEST_SECRET);
        let headers = vanilla_headers();
        let query = vec![
            ("Param2".to_string(), "value2".to_string()),
            ("Param1".to_string(), "value1".to_string()),
        ];
        let req = SigningRequest {
            method: "GET",
            canonical_uri: "/",
            query: &query,
            headers: &headers,
            payload_sha256: EMPTY_PAYLOAD_SHA256,
            amz_date: "20150830T123600Z",
            region: "us-east-1",
            service: "service",
        };
        let out = sign(&creds, &req);
        assert!(
            out.canonical_request
                .contains("\nParam1=value1&Param2=value2\n")
        );
        assert_eq!(
            out.signature,
            "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500"
        );
    }

    #[test]
    fn uri_encoding_rules() {
        assert_eq!(uri_encode("a b/c~d", true), "a%20b/c~d");
        assert_eq!(uri_encode("a/b", false), "a%2Fb");
        assert_eq!(uri_encode("é", false), "%C3%A9");
    }
}
