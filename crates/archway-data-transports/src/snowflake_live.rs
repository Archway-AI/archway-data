//! Snowflake SQL REST v2. Identity is replaced at each connect. Response
//! bodies and credential material never enter transport errors.
use std::time::Duration;

use archway_data_destinations::{
    SnowflakeConfig, SnowflakeTransport,
    TransportErrorCode::*,
    snowflake::{SnowflakeAuth, SnowflakeStatement},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::Utc;
use reqwest::{Client, StatusCode};
use ring::{
    rand::SystemRandom,
    signature::{KeyPair, RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{Error, Result, block_on, gcp_auth::rsa_key, http_error, json_response};

pub struct LiveSnowflakeTransport {
    client: Client,
    poll_timeout: Duration,
    session: Option<Session>,
}

struct Session {
    url: String,
    config: SnowflakeConfig,
    identity: Identity,
}

enum Identity {
    OAuth(String),
    KeyPair {
        key: Box<RsaKeyPair>,
        subject: String,
        issuer: String,
    },
}

// ring exposes a DER PKCS#1 RSAPublicKey. Snowflake fingerprints its
// SubjectPublicKeyInfo wrapper. Supported RSA keys are 2048 to 8192 bits,
// so both DER lengths occupy two octets.
fn fingerprint(key: &RsaKeyPair) -> String {
    let public = key.public_key().as_ref();
    let algorithm = [
        0x30, 0x0d, 0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00,
    ];
    let mut hash = Sha256::new();
    hash.update([0x30, 0x82]);
    hash.update(((public.len() + algorithm.len() + 5) as u16).to_be_bytes());
    hash.update(algorithm);
    hash.update([0x03, 0x82]);
    hash.update(((public.len() + 1) as u16).to_be_bytes());
    hash.update([0]);
    hash.update(public);
    STANDARD.encode(hash.finalize())
}

impl Identity {
    fn token(&self) -> Result<(&'static str, String)> {
        match self {
            Self::OAuth(token) => Ok(("OAUTH", token.clone())),
            Self::KeyPair {
                key,
                subject,
                issuer,
            } => {
                let now = Utc::now().timestamp();
                let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#);
                let claims = json!({"iss":issuer,"sub":subject,"iat":now,"exp":now+3540});
                let input = format!("{header}.{}", URL_SAFE_NO_PAD.encode(claims.to_string()));
                let mut signature = vec![0; key.public().modulus_len()];
                key.sign(
                    &RSA_PKCS1_SHA256,
                    &SystemRandom::new(),
                    input.as_bytes(),
                    &mut signature,
                )
                .map_err(|_| Error::new(AuthFailed))?;
                Ok((
                    "KEYPAIR_JWT",
                    format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature)),
                ))
            }
        }
    }
}

impl LiveSnowflakeTransport {
    pub fn new() -> Result<Self> {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .resolve("localhost", std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
            .connect_timeout(Duration::from_secs(15))
            .user_agent("archway-data/0.1")
            .build()
            .map_err(|_| Error::new(ConnectionFailed))?;
        Ok(Self {
            client,
            poll_timeout: Duration::from_secs(900),
            session: None,
        })
    }

    #[must_use]
    pub fn with_poll_timeout(mut self, timeout: Duration) -> Self {
        self.poll_timeout = timeout;
        self
    }

    /// Before Snowflake returns a statement handle, a 401 or 403 proves the request was
    /// refused unexecuted. Once a handle is held the statement was accepted and may have
    /// run, so any failure to read its outcome is `CommitUncertain`; only an explicit
    /// non-success `sqlState` on a 200 response confirms a failure.
    async fn submit(&self, session: &Session, body: Value) -> Result<Value> {
        let (kind, token) = session.identity.token()?;
        let mut request = self.client.post(&session.url).json(&body);
        let mut handle: Option<String> = None;
        let mut delay = Duration::from_millis(100);
        loop {
            let accepted = handle.is_some();
            let unconfirmed = |error: Error| {
                if accepted {
                    Error::new(CommitUncertain)
                } else {
                    error
                }
            };
            let response = request
                .bearer_auth(&token)
                .header("X-Snowflake-Authorization-Token-Type", kind)
                .header("Accept", "application/json")
                .send()
                .await
                .map_err(|error| unconfirmed(http_error(error)))?;
            match response.status() {
                StatusCode::OK => {
                    let value = json_response(response).await.map_err(unconfirmed)?;
                    if value.get("sqlState").is_some_and(|s| s != "00000") {
                        return Err(Error::new(InvalidResponse));
                    }
                    if !(value["data"].is_array() || value["statementHandles"].is_array()) {
                        return Err(unconfirmed(Error::new(InvalidResponse)));
                    }
                    return Ok(value);
                }
                StatusCode::ACCEPTED | StatusCode::TOO_MANY_REQUESTS => {
                    let value = json_response(response).await.map_err(unconfirmed)?;
                    let id = value["statementHandle"]
                        .as_str()
                        .filter(|id| {
                            (1..=128).contains(&id.len())
                                && id
                                    .bytes()
                                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
                                && handle.as_deref().is_none_or(|existing| existing == *id)
                        })
                        .ok_or_else(|| unconfirmed(Error::new(InvalidResponse)))?;
                    handle = Some(id.to_string());
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(2));
                    request = self.client.get(format!("{}/{id}", session.url));
                }
                _ if accepted => return Err(Error::new(CommitUncertain)),
                StatusCode::UNAUTHORIZED => return Err(Error::new(AuthFailed)),
                StatusCode::FORBIDDEN => return Err(Error::new(PermissionDenied)),
                _ => return Err(Error::new(TransportFailed)),
            }
        }
    }
}

impl SnowflakeTransport for LiveSnowflakeTransport {
    fn connect(&mut self, config: &SnowflakeConfig, auth: SnowflakeAuth<'_>) -> Result<()> {
        self.session = None;
        config
            .validate()
            .map_err(|_| Error::new(PermissionDenied))?;
        let origin = config
            .endpoint_override
            .clone()
            .unwrap_or_else(|| format!("https://{}.snowflakecomputing.com", config.account));
        let identity = match auth {
            SnowflakeAuth::OAuth(token) => Identity::OAuth(token.into()),
            SnowflakeAuth::KeyPair { user, pem } => {
                let key = rsa_key(pem)?;
                let subject = format!("{}.{}", config.account, user).to_ascii_uppercase();
                let issuer = format!("{subject}.SHA256:{}", fingerprint(&key));
                Identity::KeyPair {
                    key: Box::new(key),
                    subject,
                    issuer,
                }
            }
        };
        self.session = Some(Session {
            url: format!("{}/api/v2/statements", origin.trim_end_matches('/')),
            config: config.clone(),
            identity,
        });
        Ok(())
    }

    fn execute(&mut self, statement: SnowflakeStatement<'_>) -> Result<Option<String>> {
        let session = self
            .session
            .as_ref()
            .ok_or_else(|| Error::new(AuthFailed))?;
        let config = &session.config;
        let mut body = json!({
            "warehouse":config.warehouse.to_ascii_uppercase(),
            "database":config.database.to_ascii_uppercase(),
            "schema":config.schema.to_ascii_uppercase(),
            "statement":statement.sql,
        });
        if let Some(role) = &config.role {
            body["role"] = json!(role.to_ascii_uppercase());
        }
        if statement.statement_count > 1 {
            body["parameters"] =
                json!({"MULTI_STATEMENT_COUNT":statement.statement_count.to_string()});
        }
        if !statement.bindings.is_empty() {
            let mut values = serde_json::Map::new();
            for (i, value) in statement.bindings.iter().flatten().enumerate() {
                values.insert((i + 1).to_string(), json!({"type":"TEXT","value":value}));
            }
            body["bindings"] = Value::Object(values);
        }
        let value = block_on(async {
            tokio::time::timeout(self.poll_timeout, self.submit(session, body))
                .await
                .map_err(|_| Error::new(Timeout))?
        })
        .map_err(|error| {
            if statement.is_commit() && !matches!(error.code, AuthFailed | PermissionDenied) {
                Error::new(CommitUncertain)
            } else {
                error
            }
        })?;
        if statement.is_lookup() {
            let rows = value["data"]
                .as_array()
                .ok_or_else(|| Error::new(InvalidResponse))?;
            return match rows.as_slice() {
                [] => Ok(None),
                [row] => row[0]
                    .as_str()
                    .map(|s| Some(s.to_string()))
                    .ok_or_else(|| Error::new(InvalidResponse)),
                _ => Err(Error::new(InvalidResponse)),
            };
        }
        Ok(None)
    }
}
