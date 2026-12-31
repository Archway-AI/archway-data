use std::collections::{BTreeMap, BTreeSet};

use reqwest::header::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::{RestError::Invalid, Result, http::validate_url};

pub const SOURCE_SCHEMA: &str = "archway.rest-source/1";
type Params = BTreeMap<String, String>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestSourceSpec {
    pub schema: String,
    pub name: String,
    pub base_url: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub default_headers: Params,
    #[serde(default)]
    pub auth: AuthSpec,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub probe: Option<ProbeSpec>,
    pub streams: Vec<RestStreamSpec>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthSpec {
    #[default]
    None,
    Bearer {
        env: String,
    },
    ApiKeyHeader {
        header: String,
        env: String,
        prefix: Option<String>,
    },
    Basic {
        username_env: String,
        password_env: String,
    },
    #[serde(rename = "oauth2_client_credentials")]
    OAuth2ClientCredentials {
        token_url: String,
        client_id_env: String,
        client_secret_env: String,
        scope: Option<String>,
    },
    #[serde(rename = "oauth2_refresh_token")]
    OAuth2RefreshToken {
        token_url: String,
        client_id_env: String,
        client_secret_env: String,
        refresh_token_env: String,
    },
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProbeSpec {
    pub path: String,
    #[serde(default)]
    pub method: HttpMethod,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub query_params: Params,
    #[serde(default)]
    pub records_path: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestStreamSpec {
    pub name: String,
    pub path: String,
    #[serde(default)]
    pub method: HttpMethod,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub query_params: Params,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: Params,
    #[serde(default)]
    pub records_path: String,
    #[serde(default)]
    pub primary_key: Vec<String>,
    #[serde(default)]
    pub write_disposition: WriteDisposition,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incremental: Option<IncrementalSpec>,
    #[serde(default)]
    pub pagination: PaginationSpec,
    #[serde(default = "default_max_pages")]
    pub max_pages: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_records: Option<u64>,
}

fn default_max_pages() -> u32 {
    1000
}

impl Default for RestStreamSpec {
    fn default() -> Self {
        Self {
            name: String::new(),
            path: String::new(),
            method: HttpMethod::Get,
            body: None,
            query_params: Params::new(),
            headers: Params::new(),
            records_path: String::new(),
            primary_key: Vec::new(),
            write_disposition: WriteDisposition::Append,
            incremental: None,
            pagination: PaginationSpec::None,
            max_pages: default_max_pages(),
            max_records: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpMethod {
    #[default]
    #[serde(alias = "GET")]
    Get,
    #[serde(alias = "POST")]
    Post,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteDisposition {
    Merge,
    #[default]
    Append,
    Replace,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IncrementalSpec {
    pub cursor_field: String,
    pub cursor_param: String,
    #[serde(default)]
    pub cursor_location: CursorLocation,
    pub cursor_format: CursorFormat,
    #[serde(default)]
    pub lookback_seconds: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_value: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorLocation {
    #[default]
    QueryParam,
    JsonBodyPlaceholder,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorFormat {
    Iso8601,
    EpochSeconds,
    EpochMillis,
    String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum PaginationSpec {
    #[default]
    None,
    Cursor {
        next_path: String,
        param: String,
        #[serde(default)]
        location: CursorLocation,
    },
    NextLink {
        link_path: String,
    },
    LinkHeader {
        rel: String,
    },
    Offset {
        offset_param: String,
        limit_param: String,
        page_size: u32,
        #[serde(default)]
        start_offset: u64,
    },
    PageNumber {
        page_param: String,
        page_size_param: Option<String>,
        page_size: u32,
        start_page: u32,
    },
}

pub(crate) fn field<'a>(record: &'a Value, path: &str) -> Option<&'a Value> {
    if path.is_empty() {
        return Some(record);
    }
    path.split('.').try_fold(record, |v, key| v.get(key))
}

pub(crate) fn scalar(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
        _ => None,
    }
}

pub(crate) fn source_name(name: &str) -> Result<()> {
    if !(2..=49).contains(&name.len())
        || !name.as_bytes()[0].is_ascii_lowercase()
        || !name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
    {
        return Err(Invalid("source name"));
    }
    Ok(())
}

pub(crate) fn identifier(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 64
        || name.as_bytes()[0].is_ascii_digit()
        || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        || name.to_ascii_lowercase().starts_with("_archway_")
    {
        return Err(Invalid("SQL identifier"));
    }
    Ok(())
}

fn nonempty(s: &str) -> Result<()> {
    if s.trim().is_empty() || s.chars().any(char::is_control) {
        return Err(Invalid("empty or invalid parameter"));
    }
    Ok(())
}

fn dotted(path: &str) -> Result<()> {
    path.split('.').try_for_each(nonempty)
}

fn header(name: &str, value: &str, credential: bool) -> Result<()> {
    let key = HeaderName::try_from(name).map_err(|_| Invalid("header name"))?;
    match key.as_str() {
        "host"
        | "content-length"
        | "connection"
        | "transfer-encoding"
        | "proxy-authorization"
        | "upgrade"
        | "te"
        | "trailer"
        | "expect" => return Err(Invalid("reserved header")),
        "authorization" | "cookie" | "x-api-key" | "access-token" if !credential => {
            return Err(Invalid("use scoped auth"));
        }
        _ => (),
    }
    HeaderValue::try_from(value).map_err(|_| Invalid("header value"))?;
    Ok(())
}

fn validate_endpoint(
    path: &str,
    method: HttpMethod,
    body: Option<&Value>,
    params: &Params,
    records: &str,
) -> Result<()> {
    nonempty(path)?;
    let decoded = percent_encoding::percent_decode_str(path)
        .decode_utf8()
        .map_err(|_| Invalid("path encoding"))?;
    if decoded.starts_with("//")
        || decoded.contains('\\')
        || decoded.chars().any(char::is_control)
        || path.contains(['\\', '#', '?'])
        || Url::parse(path).is_ok()
        || decoded
            .split('/')
            .any(|segment| matches!(segment, "." | ".."))
    {
        return Err(Invalid("relative endpoint path"));
    }
    if method == HttpMethod::Get && body.is_some() {
        return Err(Invalid("GET body"));
    }
    fn read_only_query(value: &Value) -> Result<()> {
        if let Some(items) = value.as_array() {
            return items.iter().try_for_each(read_only_query);
        }
        if let Some(query) = value.get("query").and_then(Value::as_str) {
            let mut words = query.split(|c: char| !c.is_ascii_alphanumeric() && c != '_');
            if words.any(|s| matches!(s, "mutation" | "subscription")) {
                return Err(Invalid("expected a read-only GraphQL query"));
            }
        }
        Ok(())
    }
    if let Some(body) = body {
        read_only_query(body)?;
    }
    for k in params.keys() {
        nonempty(k)?;
    }
    if !records.is_empty() {
        dotted(records)?
    }
    Ok(())
}

impl RestSourceSpec {
    pub fn secret_env_names(&self) -> Vec<&str> {
        match &self.auth {
            AuthSpec::None => vec![],
            AuthSpec::Bearer { env } | AuthSpec::ApiKeyHeader { env, .. } => vec![env],
            AuthSpec::Basic {
                username_env,
                password_env,
            } => vec![username_env, password_env],
            AuthSpec::OAuth2ClientCredentials {
                client_id_env,
                client_secret_env,
                ..
            } => vec![client_id_env, client_secret_env],
            AuthSpec::OAuth2RefreshToken {
                client_id_env,
                client_secret_env,
                refresh_token_env,
                ..
            } => vec![client_id_env, client_secret_env, refresh_token_env],
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_for(true)
    }

    pub(crate) fn validate_for(&self, allow_local: bool) -> Result<()> {
        if self.schema != SOURCE_SCHEMA || self.streams.is_empty() {
            return Err(Invalid("schema or empty streams"));
        }
        source_name(&self.name)?;
        let url = Url::parse(&self.base_url).map_err(|_| Invalid("base URL"))?;
        validate_url(&url, allow_local)?;
        if url.query().is_some() {
            return Err(Invalid("base URL query"));
        }
        for name in self.secret_env_names() {
            archway_data_core::validate_env_var_name(name)
                .map_err(|_| Invalid("credential name"))?
        }
        match &self.auth {
            AuthSpec::ApiKeyHeader {
                header: name,
                prefix,
                ..
            } => header(name, prefix.as_deref().unwrap_or(""), true)?,
            AuthSpec::OAuth2ClientCredentials { token_url, .. }
            | AuthSpec::OAuth2RefreshToken { token_url, .. } => validate_url(
                &Url::parse(token_url).map_err(|_| Invalid("token URL"))?,
                allow_local,
            )?,
            _ => (),
        }
        for (k, v) in &self.default_headers {
            header(k, v, false)?
        }
        if let Some(p) = &self.probe {
            validate_endpoint(
                &p.path,
                p.method,
                p.body.as_ref(),
                &p.query_params,
                &p.records_path,
            )?
        }
        let mut names = BTreeSet::new();
        for s in &self.streams {
            identifier(&s.name)?;
            if !names.insert(s.name.to_ascii_lowercase()) {
                return Err(Invalid("duplicate stream"));
            }
            s.validate()?;
        }
        Ok(())
    }
}

impl RestStreamSpec {
    pub(crate) fn body_key(&self, name: &str) -> Result<String> {
        fn contains(body: &Value, token: &str) -> bool {
            match body {
                Value::String(s) => s.contains(token),
                Value::Array(items) => items.iter().any(|v| contains(v, token)),
                Value::Object(obj) => obj.values().any(|v| contains(v, token)),
                _ => false,
            }
        }
        let body = self.body.as_ref().ok_or(Invalid("missing JSON body"))?;
        [placeholder(name), placeholder("cursor")]
            .into_iter()
            .find(|token| contains(body, token))
            .ok_or(Invalid("missing cursor placeholder"))
    }

    fn validate(&self) -> Result<()> {
        validate_endpoint(
            &self.path,
            self.method,
            self.body.as_ref(),
            &self.query_params,
            &self.records_path,
        )?;
        for (k, v) in &self.headers {
            header(k, v, false)?
        }
        if !(1..=10_000).contains(&self.max_pages) || self.max_records == Some(0) {
            return Err(Invalid("page or record limit"));
        }
        if self.write_disposition == WriteDisposition::Merge && self.primary_key.is_empty() {
            return Err(Invalid("merge requires a primary key"));
        }
        for key in &self.primary_key {
            dotted(key)?
        }
        let mut params = BTreeSet::new();
        match self.pagination {
            PaginationSpec::PageNumber { .. } => {
                params.insert((false, placeholder("page")));
                params.insert((false, placeholder("limit")));
            }
            PaginationSpec::Offset { .. } => {
                params.insert((false, placeholder("offset")));
                params.insert((false, placeholder("limit")));
            }
            _ => (),
        }
        let mut param = |name: &str, location: CursorLocation| {
            nonempty(name)?;
            let mut key = name.to_owned();
            if location == CursorLocation::JsonBodyPlaceholder {
                key = self.body_key(name)?;
            } else if self.query_params.contains_key(name) {
                return Err(Invalid("duplicate query parameter"));
            }
            if !params.insert((location == CursorLocation::QueryParam, key)) {
                return Err(Invalid("duplicate parameter"));
            }
            Ok(())
        };
        if let Some(i) = &self.incremental {
            dotted(&i.cursor_field)?;
            param(&i.cursor_param, i.cursor_location)?;
            if let Some(v) = &i.initial_value {
                i.parse(v).map_err(|_| Invalid("initial cursor"))?;
            }
            if i.cursor_format == CursorFormat::String && i.lookback_seconds != 0 {
                return Err(Invalid("string cursor lookback"));
            }
        }
        let query = CursorLocation::QueryParam;
        match &self.pagination {
            PaginationSpec::None => (),
            PaginationSpec::NextLink { link_path } => dotted(link_path)?,
            PaginationSpec::LinkHeader { rel } => nonempty(rel)?,
            PaginationSpec::Cursor {
                next_path,
                param: name,
                location,
            } => {
                dotted(next_path)?;
                param(name, *location)?;
            }
            PaginationSpec::Offset {
                offset_param,
                limit_param,
                page_size,
                ..
            } => {
                if *page_size == 0 {
                    return Err(Invalid("page size"));
                }
                param(offset_param, query)?;
                param(limit_param, query)?;
            }
            PaginationSpec::PageNumber {
                page_param,
                page_size_param,
                page_size,
                ..
            } => {
                if *page_size == 0 {
                    return Err(Invalid("page size"));
                }
                param(page_param, query)?;
                if let Some(k) = page_size_param {
                    param(k, query)?
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn placeholder(name: &str) -> String {
    format!("{{{{{name}}}}}")
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Cursor {
    Timestamp(chrono::DateTime<chrono::FixedOffset>),
    Epoch(i64),
    Text(String),
}

impl IncrementalSpec {
    pub(crate) fn parse(&self, s: &str) -> Result<Cursor> {
        let err = crate::RestError::Response("invalid cursor value");
        match self.cursor_format {
            CursorFormat::Iso8601 => chrono::DateTime::parse_from_rfc3339(s)
                .map(Cursor::Timestamp)
                .map_err(|_| err),
            CursorFormat::EpochSeconds | CursorFormat::EpochMillis => {
                s.parse().map(Cursor::Epoch).map_err(|_| err)
            }
            CursorFormat::String if !s.is_empty() => Ok(Cursor::Text(s.to_owned())),
            _ => Err(err),
        }
    }

    pub(crate) fn resume(&self, persisted: Option<&str>) -> Result<Option<String>> {
        let Some(raw) = persisted else {
            return Ok(self.initial_value.clone());
        };
        if self.lookback_seconds == 0 {
            return Ok(Some(raw.to_owned()));
        }
        let err = || Invalid("cursor lookback overflow");
        let n = i64::try_from(self.lookback_seconds).map_err(|_| err())?;
        Ok(Some(match self.parse(raw)? {
            Cursor::Timestamp(time) => time
                .checked_sub_signed(chrono::TimeDelta::try_seconds(n).ok_or_else(err)?)
                .ok_or_else(err)?
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            Cursor::Epoch(value) => {
                let scale = if self.cursor_format == CursorFormat::EpochMillis {
                    1000
                } else {
                    1
                };
                value
                    .checked_sub(n.checked_mul(scale).ok_or_else(err)?)
                    .ok_or_else(err)?
                    .to_string()
            }
            Cursor::Text(s) => s,
        }))
    }
}
