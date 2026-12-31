use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use archway_data_core::{scrub_str, secret_variants};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::header::{AUTHORIZATION, HeaderName, HeaderValue};
use serde_json::Value;
use url::Url;

use crate::http::Transport;
use crate::{AuthSpec, RestError, Result};

type Header = (HeaderName, HeaderValue);

struct CachedToken {
    header: HeaderValue,
    requested_at: Instant,
    lifetime: Duration,
}

fn cache_lifetime(seconds: u64) -> Duration {
    let lifetime = Duration::from_secs(seconds);
    lifetime - (lifetime / 2).min(Duration::from_secs(60))
}

enum Credentials<'a> {
    Anonymous,
    Fixed(Header),
    OAuth {
        url: Url,
        form: Vec<(&'static str, &'a str)>,
        cached: Option<CachedToken>,
    },
}

pub(crate) struct AuthResolver<'a> {
    credentials: Credentials<'a>,
    pub(crate) secondary: Option<Header>,
    secrets: Vec<String>,
}

fn remember(secrets: &mut Vec<String>, value: &str) {
    if value.chars().count() < 4 {
        secrets.push(value.to_owned());
    }
    secrets.extend(secret_variants(value));
}

fn sensitive(value: &str) -> Result<HeaderValue> {
    let mut header = HeaderValue::from_str(value)
        .map_err(|_| RestError::Invalid("invalid authentication header"))?;
    header.set_sensitive(true);
    Ok(header)
}

impl<'a> AuthResolver<'a> {
    pub(crate) fn new(spec: &'a AuthSpec, env: &'a BTreeMap<String, String>) -> Result<Self> {
        let mut secrets = Vec::new();
        for value in env.values() {
            remember(&mut secrets, value);
        }
        let credential = |key: &str| {
            env.get(key)
                .map(String::as_str)
                .filter(|s| !s.trim().is_empty())
                .ok_or(RestError::Invalid("missing credential"))
        };
        let mut secondary = None;
        let credentials = match spec {
            AuthSpec::None => Credentials::Anonymous,
            AuthSpec::BearerWithHeader {
                env,
                header,
                header_env,
            } => {
                let name = HeaderName::from_bytes(header.as_bytes())
                    .map_err(|_| RestError::Invalid("secondary auth header"))?;
                secondary = Some((name, sensitive(credential(header_env)?)?));
                Credentials::Fixed((
                    AUTHORIZATION,
                    sensitive(&format!("Bearer {}", credential(env)?))?,
                ))
            }
            AuthSpec::Bearer { env } => {
                let value = format!("Bearer {}", credential(env)?);
                Credentials::Fixed((AUTHORIZATION, sensitive(&value)?))
            }
            AuthSpec::ApiKeyHeader {
                header,
                env,
                prefix,
            } => {
                let name = HeaderName::from_bytes(header.as_bytes())
                    .map_err(|_| RestError::Invalid("invalid API key header name"))?;
                let value = format!(
                    "{}{}",
                    prefix.as_deref().unwrap_or_default(),
                    credential(env)?
                );
                Credentials::Fixed((name, sensitive(&value)?))
            }
            AuthSpec::Basic {
                username_env,
                password_env,
            } => {
                let username = credential(username_env)?;
                if username.contains(':') {
                    return Err(RestError::Invalid("invalid Basic username"));
                }
                let pair = format!("{username}:{}", credential(password_env)?);
                let encoded = STANDARD.encode(pair);
                remember(&mut secrets, &encoded);
                Credentials::Fixed((AUTHORIZATION, sensitive(&format!("Basic {encoded}"))?))
            }
            AuthSpec::OAuth2ClientCredentials {
                token_url,
                client_id_env,
                client_secret_env,
                ..
            }
            | AuthSpec::OAuth2RefreshToken {
                token_url,
                client_id_env,
                client_secret_env,
                ..
            } => {
                let url = Url::parse(token_url)
                    .map_err(|_| RestError::Invalid("invalid token endpoint"))?;
                let mut form = vec![
                    ("client_id", credential(client_id_env)?),
                    ("client_secret", credential(client_secret_env)?),
                ];
                if let AuthSpec::OAuth2RefreshToken {
                    refresh_token_env, ..
                } = spec
                {
                    form.push(("grant_type", "refresh_token"));
                    form.push(("refresh_token", credential(refresh_token_env)?));
                } else {
                    form.push(("grant_type", "client_credentials"));
                    if let AuthSpec::OAuth2ClientCredentials {
                        scope: Some(scope), ..
                    } = spec
                    {
                        form.push(("scope", scope));
                    }
                }
                Credentials::OAuth {
                    url,
                    form,
                    cached: None,
                }
            }
        };
        Ok(Self {
            credentials,
            secondary,
            secrets,
        })
    }

    pub(crate) fn scrub(&self, text: &str) -> String {
        scrub_str(text, &self.secrets)
    }

    pub(crate) async fn resolve(&mut self, transport: &mut Transport) -> Result<Option<Header>> {
        match &mut self.credentials {
            Credentials::Anonymous => Ok(None),
            Credentials::Fixed(header) => Ok(Some(header.clone())),
            Credentials::OAuth { url, form, cached } => {
                if let Some(token) = cached
                    && token.requested_at.elapsed() < token.lifetime
                {
                    return Ok(Some((AUTHORIZATION, token.header.clone())));
                }
                let requested_at = Instant::now();
                let payload = transport.exchange(url, form).await?;
                let invalid = RestError::Response("invalid OAuth token response");
                let Some(token) = payload.get("access_token").and_then(Value::as_str) else {
                    return Err(invalid);
                };
                if token.is_empty()
                    || token.len() > 8192
                    || token.contains(char::is_whitespace)
                    || payload.get("token_type").is_some_and(|kind| {
                        kind.as_str()
                            .is_none_or(|s| !s.eq_ignore_ascii_case("bearer"))
                    })
                {
                    return Err(invalid);
                }
                let seconds = match payload.get("expires_in") {
                    Some(value) => value
                        .as_u64()
                        .or_else(|| value.as_str()?.parse().ok())
                        .ok_or(invalid)?,
                    None => 300,
                };
                let header = sensitive(&format!("Bearer {token}"))?;
                remember(&mut self.secrets, token);
                *cached = Some(CachedToken {
                    header: header.clone(),
                    requested_at,
                    lifetime: cache_lifetime(seconds),
                });
                Ok(Some((AUTHORIZATION, header)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oauth_cache_refreshes_half_a_lifetime_or_one_minute_early() {
        assert_eq!(cache_lifetime(0), Duration::ZERO);
        assert_eq!(cache_lifetime(1), Duration::from_millis(500));
        assert_eq!(cache_lifetime(3600), Duration::from_secs(3540));
    }

    #[test]
    fn scrubs_basic_and_encoded_credential_variants() {
        let spec = AuthSpec::Basic {
            username_env: "USER".into(),
            password_env: "SECRET".into(),
        };
        let env = BTreeMap::from([
            ("USER".into(), "placeholder".into()),
            ("SECRET".into(), "test-placeholder/\" +".into()),
        ]);
        let resolver = AuthResolver::new(&spec, &env).unwrap();
        let encoded = STANDARD.encode(format!("{}:{}", env["USER"], env["SECRET"]));
        for value in [
            &env["SECRET"][..],
            &encoded,
            "test-placeholder%2F%22%20%2B",
            "test-placeholder%2F%22+%2B",
            r#"test-placeholder/\" +"#,
        ] {
            assert!(resolver.scrub(value) == archway_data_core::REDACTED);
        }
    }
}
