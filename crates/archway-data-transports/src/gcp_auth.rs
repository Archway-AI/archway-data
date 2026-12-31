//! Google credential exchanges. Only the final access token is cached.
//! Credential files are trusted configuration, including their endpoint URLs.
use std::time::{Duration, Instant};

use archway_data_destinations::{TransportError, TransportErrorCode};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::{DateTime, Utc};
use reqwest::{
    Client,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use url::{Host, Url};

use crate::{json_response, send_auth};

type Result<T> = std::result::Result<T, TransportError>;
const BQ: &str = "https://www.googleapis.com/auth/bigquery";
const CLOUD: &str = "https://www.googleapis.com/auth/cloud-platform";
const TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const MAX_SUBJECT: usize = 256 * 1024;
const REFRESH: Duration = Duration::from_secs(300);

fn denied() -> TransportError {
    TransportError::new(TransportErrorCode::AuthFailed)
}
fn field<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(denied)
}

pub(crate) fn endpoint(raw: &str, allow_http: bool) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| denied())?;
    let local = match url.host() {
        Some(Host::Domain("localhost")) => true,
        Some(Host::Ipv4(addr)) => addr.is_loopback(),
        Some(Host::Ipv6(addr)) => addr.is_loopback(),
        _ => false,
    };
    if !(url.scheme() == "https" || (allow_http && local && url.scheme() == "http"))
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(denied());
    }
    Ok(url)
}

enum Grant {
    Service {
        email: String,
        key: Box<RsaKeyPair>,
    },
    Refresh {
        client_id: String,
        secret: String,
        refresh: String,
    },
    Federation {
        audience: String,
        kind: String,
        source: Box<Subject>,
        json_field: Option<String>,
    },
}

enum Subject {
    Inline(String),
    File(String),
    Url(Url, HeaderMap),
}
impl Subject {
    fn parse(value: &Value, allow_http: bool) -> Result<Self> {
        let source = &value["credential_source"];
        match (
            value.get("subject_token"),
            source.get("file"),
            source.get("url"),
        ) {
            (Some(_), None, None) => Ok(Self::Inline(field(value, "subject_token")?.into())),
            (None, Some(_), None) => Ok(Self::File(field(source, "file")?.into())),
            (None, None, Some(_)) => {
                let url = endpoint(field(source, "url")?, allow_http)?;
                let mut headers = HeaderMap::new();
                if let Some(map) = source.get("headers") {
                    for (name, raw) in map.as_object().ok_or_else(denied)? {
                        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| denied())?;
                        let mut value = HeaderValue::from_str(raw.as_str().ok_or_else(denied)?)
                            .map_err(|_| denied())?;
                        value.set_sensitive(true);
                        headers.try_insert(name, value).map_err(|_| denied())?;
                    }
                }
                Ok(Self::Url(url, headers))
            }
            _ => Err(denied()),
        }
    }
    async fn read(&self, client: &Client, json_field: Option<&str>) -> Result<String> {
        let mut bytes = Vec::new();
        match self {
            Self::Inline(token) => return Ok(token.clone()),
            Self::File(path) => {
                let io = |_| TransportError::new(TransportErrorCode::IoFailed);
                let file = tokio::fs::OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                    .open(path)
                    .await
                    .map_err(io)?;
                if !file.metadata().await.map_err(io)?.is_file() {
                    return Err(denied());
                }
                file.take((MAX_SUBJECT + 1) as u64)
                    .read_to_end(&mut bytes)
                    .await
                    .map_err(io)?;
            }
            Self::Url(url, headers) => {
                let mut response =
                    send_auth(|| client.get(url.clone()).headers(headers.clone())).await?;
                while let Some(chunk) = response.chunk().await.map_err(crate::http_error)? {
                    if chunk.len() > MAX_SUBJECT - bytes.len() {
                        return Err(denied());
                    }
                    bytes.extend_from_slice(&chunk);
                }
            }
        }
        if bytes.len() > MAX_SUBJECT {
            return Err(denied());
        }
        if let Some(name) = json_field {
            let json: Value = serde_json::from_slice(&bytes).map_err(|_| denied())?;
            Ok(field(&json, name)?.into())
        } else {
            let text = std::str::from_utf8(&bytes).map_err(|_| denied())?.trim();
            if text.is_empty() {
                return Err(denied());
            }
            Ok(text.into())
        }
    }
}

pub(crate) fn rsa_key(pem: &str) -> Result<RsaKeyPair> {
    let mut lines = pem.lines().map(str::trim).filter(|s| !s.is_empty());
    let label = lines
        .next()
        .and_then(|first| first.strip_prefix("-----BEGIN "))
        .and_then(|s| s.strip_suffix("-----"))
        .ok_or_else(denied)?;
    if lines.next_back() != Some(format!("-----END {label}-----").as_str()) {
        return Err(denied());
    }
    let body: Vec<u8> = lines
        .flat_map(str::bytes)
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    let der = STANDARD.decode(body).map_err(|_| denied())?;
    match label {
        "PRIVATE KEY" => RsaKeyPair::from_pkcs8(&der),
        "RSA PRIVATE KEY" => RsaKeyPair::from_der(&der),
        _ => return Err(denied()),
    }
    .map_err(|_| denied())
}

fn assertion(key: &RsaKeyPair, email: &str, audience: &Url, scope: &str) -> Result<String> {
    let now = Utc::now().timestamp();
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let claims =
        json!({"iss":email,"scope":scope,"aud":audience.as_str(),"iat":now,"exp":now+3600});
    let input = format!("{header}.{}", URL_SAFE_NO_PAD.encode(claims.to_string()));
    let mut signature = vec![0; key.public().modulus_len()];
    key.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        input.as_bytes(),
        &mut signature,
    )
    .map_err(|_| denied())?;
    Ok(format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature)))
}

struct Impersonation {
    url: Url,
    delegates: Vec<String>,
}

pub(crate) struct Auth {
    grant: Grant,
    scope: &'static str,
    url: Url,
    // Ordered from source to final identity.
    chain: Vec<Impersonation>,
    cached: Option<(String, Instant)>,
}

impl Auth {
    pub(crate) fn for_storage(credentials: Value, allow_http: bool) -> Result<Self> {
        if credentials["type"] != "service_account" {
            return Err(denied());
        }
        let mut auth = Self::new(credentials, allow_http, None)?;
        auth.scope = "https://www.googleapis.com/auth/devstorage.read_write";
        Ok(auth)
    }

    pub(crate) fn new(
        credentials: Value,
        allow_http: bool,
        token_override: Option<String>,
    ) -> Result<Self> {
        let mut current = &credentials;
        let mut chain = Vec::new();
        loop {
            let kind = field(current, "type")?;
            let federated = kind == "external_account"
                && current.get("service_account_impersonation_url").is_some();
            if kind != "impersonated_service_account" && !federated {
                break;
            }
            if chain.len() >= 4 {
                return Err(denied());
            }
            let url = endpoint(
                field(current, "service_account_impersonation_url")?,
                allow_http,
            )?;
            if !url.path().ends_with(":generateAccessToken") {
                return Err(denied());
            }
            let mut delegates = Vec::new();
            if let Some(list) = current.get("delegates") {
                for item in list.as_array().ok_or_else(denied)? {
                    delegates.push(item.as_str().ok_or_else(denied)?.into());
                }
            }
            chain.push(Impersonation { url, delegates });
            if kind == "external_account" {
                break;
            }
            current = &current["source_credentials"];
        }
        chain.reverse();
        let grant = match field(current, "type")? {
            "service_account" => Grant::Service {
                email: field(current, "client_email")?.into(),
                key: Box::new(rsa_key(field(current, "private_key")?)?),
            },
            "authorized_user" => Grant::Refresh {
                client_id: field(current, "client_id")?.into(),
                secret: field(current, "client_secret")?.into(),
                refresh: field(current, "refresh_token")?.into(),
            },
            "external_account" => {
                let format = &current["credential_source"]["format"];
                let json_field = if format.is_null() {
                    None
                } else {
                    match field(format, "type")? {
                        "text" => None,
                        "json" => Some(field(format, "subject_token_field_name")?.into()),
                        _ => return Err(denied()),
                    }
                };
                Grant::Federation {
                    audience: field(current, "audience")?.into(),
                    kind: field(current, "subject_token_type")?.into(),
                    source: Box::new(Subject::parse(current, allow_http)?),
                    json_field,
                }
            }
            _ => return Err(denied()),
        };
        let configured = if matches!(grant, Grant::Federation { .. }) {
            field(current, "token_url")?
        } else if current.get("token_uri").is_some() {
            field(current, "token_uri")?
        } else {
            TOKEN_URL
        };
        let url = endpoint(token_override.as_deref().unwrap_or(configured), allow_http)?;
        Ok(Self {
            grant,
            scope: BQ,
            url,
            chain,
            cached: None,
        })
    }

    async fn exchange(&self, client: &Client) -> Result<Value> {
        let scope = if self.chain.is_empty() {
            self.scope
        } else {
            CLOUD
        };
        let body = match &self.grant {
            Grant::Service { email, key } => {
                json!({
                    "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                    "assertion": assertion(key, email, &self.url, scope)?
                })
            }
            Grant::Refresh {
                client_id,
                secret,
                refresh,
            } => {
                json!({
                    "grant_type": "refresh_token",
                    "client_id": client_id,
                    "client_secret": secret,
                    "refresh_token": refresh
                })
            }
            Grant::Federation {
                audience,
                kind,
                source,
                json_field,
            } => json!({
                "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "audience": audience,
                "subject_token_type": kind,
                "scope": scope,
                "subject_token": source.read(client, json_field.as_deref()).await?
            }),
        };
        let response = send_auth(|| client.post(self.url.clone()).form(&body)).await?;
        json_response(response).await
    }

    pub(crate) async fn token(&mut self, client: &Client) -> Result<String> {
        if let Some((token, expires)) = &self.cached
            && expires.saturating_duration_since(Instant::now()) > REFRESH
        {
            return Ok(token.clone());
        }
        let start = Instant::now();
        let grant = self.exchange(client).await?;
        let mut token = field(&grant, "access_token")?.to_owned();
        let ttl = grant["expires_in"]
            .as_u64()
            .filter(|ttl| *ttl > 0)
            .ok_or_else(denied)?;
        let mut expires = start
            .checked_add(Duration::from_secs(ttl))
            .ok_or_else(denied)?;
        for (index, hop) in self.chain.iter().enumerate() {
            let scope = if index + 1 == self.chain.len() {
                self.scope
            } else {
                CLOUD
            };
            let body = json!({"scope":[scope],"lifetime":"3600s","delegates":hop.delegates});
            let response =
                send_auth(|| client.post(hop.url.clone()).bearer_auth(&token).json(&body)).await?;
            let value = json_response(response).await?;
            token = field(&value, "accessToken")?.into();
            let deadline =
                DateTime::parse_from_rfc3339(field(&value, "expireTime")?).map_err(|_| denied())?;
            let remaining = (deadline.to_utc() - Utc::now())
                .to_std()
                .map_err(|_| denied())?;
            expires = Instant::now().checked_add(remaining).ok_or_else(denied)?;
        }
        if expires <= Instant::now() {
            return Err(denied());
        }
        self.cached = Some((token.clone(), expires));
        Ok(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Form, Json, Router, routing::post};
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    #[test]
    fn plaintext_requires_explicit_loopback_and_no_userinfo() {
        for raw in [
            "http://localhost/token",
            "http://127.0.0.1/token",
            "http://[::1]/token",
        ] {
            assert!(endpoint(raw, false).is_err());
            assert!(endpoint(raw, true).is_ok());
        }
        for raw in [
            "http://example.invalid/token",
            "http://localhost.example.invalid/token",
            "http://localhost@example.invalid",
            "https://user@example.invalid",
            "file:///key",
        ] {
            assert!(endpoint(raw, true).is_err());
        }
        assert!(endpoint(TOKEN_URL, false).is_ok());
    }

    #[test]
    fn reject_unusable_federation_source_before_io() {
        for source in [
            json!({}),
            json!({"url":"http://example.invalid/token"}),
            json!({"file":"subject","url":"https://example.invalid/token"}),
        ] {
            let credentials = json!({
                "type": "external_account",
                "token_url": "https://sts.googleapis.com/v1/token",
                "audience": "example",
                "subject_token_type": "jwt",
                "credential_source": source
            });
            assert!(matches!(Auth::new(credentials, true, None), Err(error) if error == denied()));
        }
    }

    #[tokio::test]
    async fn refresh_impersonate_and_exchange_file_subject() {
        let count = Arc::new(AtomicUsize::new(0));
        let calls = count.clone();
        let app=Router::new()
            .route("/token",post(move |Form(form):Form<HashMap<String,String>>|{
                let n=calls.fetch_add(1,Ordering::SeqCst);
                async move{
                    assert_eq!(form["grant_type"],"refresh_token");
                    assert_eq!(form["client_id"],"synthetic");
                    assert_eq!(form["client_secret"],"mock");
                    assert_eq!(form["refresh_token"],"renew");
                    Json(json!({"access_token":format!("short-{n}"),"expires_in":300}))
                }
            }))
            .route("/identity:generateAccessToken",post(|headers:HeaderMap,Json(body):Json<Value>|async move{
                assert_eq!(headers["authorization"],"Bearer short-2");
                assert_eq!(body["scope"],json!([BQ]));
                Json(json!({"accessToken":"delegated","expireTime":(Utc::now()+chrono::Duration::hours(1)).to_rfc3339()}))
            }))
            .route("/sts",post(|Form(form):Form<HashMap<String,String>>|async move{
                assert_eq!(form["grant_type"],"urn:ietf:params:oauth:grant-type:token-exchange");
                assert_eq!(form["subject_token"],"example");
                assert_eq!(form["subject_token_type"],"jwt");
                assert_eq!(form["audience"],"pool");
                assert_eq!(form["scope"],BQ);
                Json(json!({"access_token":"federated","expires_in":3600}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::builder().no_proxy().build().unwrap();
        let user = json!({"type":"authorized_user","client_id":"synthetic","client_secret":"mock","refresh_token":"renew","token_uri":format!("{base}/token")});
        let mut refresh = Auth::new(user.clone(), true, None).unwrap();
        assert_eq!(refresh.token(&client).await.unwrap(), "short-0");
        assert_eq!(refresh.token(&client).await.unwrap(), "short-1");

        let impersonated = json!({"type":"impersonated_service_account","source_credentials":user,"service_account_impersonation_url":format!("{base}/identity:generateAccessToken")});
        let mut iam = Auth::new(impersonated, true, None).unwrap();
        for _ in 0..2 {
            assert_eq!(iam.token(&client).await.unwrap(), "delegated");
        }
        assert_eq!(count.load(Ordering::SeqCst), 3);

        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), br#"{"jwt":"example"}"#).unwrap();
        let external = json!({"type":"external_account","audience":"pool","subject_token_type":"jwt","token_url":format!("{base}/sts"),
            "credential_source":{"file":file.path(),"format":{"type":"json","subject_token_field_name":"jwt"}}});
        let mut sts = Auth::new(external, true, None).unwrap();
        assert_eq!(sts.token(&client).await.unwrap(), "federated");
        server.abort();
    }
}
