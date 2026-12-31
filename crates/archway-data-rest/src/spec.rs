use std::collections::{BTreeMap, BTreeSet};

use reqwest::header::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::{RestError::Invalid, Result, http::validate_url};

pub const SOURCE_SCHEMA: &str = "archway.rest-source/1";
pub const SOURCE_SCHEMA_V2: &str = "archway.rest-source/2";
pub(crate) const MAX_POLL_INTERVAL_MS: u64 = 60_000;
pub(crate) const MAX_PROMOTED_COLUMNS: usize = 512;
type Params = BTreeMap<String, String>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "SourceWire")]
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

// Retain field presence until the schema is known. Empty collections and
// explicit nulls must not let a v2 key through a v1 decoder.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceWire {
    schema: String,
    name: String,
    base_url: String,
    #[serde(default)]
    default_headers: Params,
    #[serde(default)]
    auth: AuthSpec,
    probe: Option<ProbeSpec>,
    streams: Vec<StreamWire>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamWire {
    #[serde(default, deserialize_with = "present")]
    projection: Option<ProjectionSpec>,
    #[serde(default, deserialize_with = "present")]
    parent_stream: Option<Option<ParentStreamSpec>>,
    #[serde(default, deserialize_with = "present")]
    async_job: Option<Option<AsyncJobSpec>>,
    #[serde(default, deserialize_with = "present")]
    column_map: Option<Params>,
    #[serde(default, deserialize_with = "present")]
    child_tables: Option<Vec<ChildTableSpec>>,
    #[serde(flatten)]
    common: RestStreamSpec,
}

fn present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

impl TryFrom<SourceWire> for RestSourceSpec {
    type Error = &'static str;

    fn try_from(source: SourceWire) -> std::result::Result<Self, Self::Error> {
        let mut streams = Vec::with_capacity(source.streams.len());
        for wire in source.streams {
            if source.schema == SOURCE_SCHEMA
                && (wire.projection.is_some()
                    || wire.parent_stream.is_some()
                    || wire.async_job.is_some()
                    || wire.column_map.is_some()
                    || wire.child_tables.is_some())
            {
                return Err("v2 stream field on v1 source");
            }
            streams.push(RestStreamSpec {
                projection: wire.projection,
                parent_stream: wire.parent_stream.flatten(),
                async_job: wire.async_job.flatten(),
                column_map: wire.column_map.unwrap_or_default(),
                child_tables: wire.child_tables.unwrap_or_default(),
                ..wire.common
            });
        }
        Ok(Self {
            schema: source.schema,
            name: source.name,
            base_url: source.base_url,
            default_headers: source.default_headers,
            auth: source.auth,
            probe: source.probe,
            streams,
        })
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthSpec {
    #[default]
    None,
    Bearer {
        env: String,
    },
    BearerWithHeader {
        env: String,
        header: String,
        header_env: String,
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
pub struct ParentStreamSpec {
    pub stream: String,
    pub parent_key: String,
    pub placeholder: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inject_field: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_parents: Option<usize>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AsyncJobSpec {
    pub submit_path: String,
    pub submit_method: HttpMethod,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub submit_body: Option<Value>,
    pub job_id_path: String,
    pub poll_path: String,
    pub status_path: String,
    pub done_values: Vec<String>,
    pub failed_values: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_url_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_path: Option<String>,
    pub format: AsyncDownloadFormat,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub poll_interval_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_polls: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AsyncDownloadFormat {
    Json,
    Ndjson,
    Csv,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildTableSpec {
    pub name: String,
    pub array_path: String,
    pub parent_fk_column: String,
    pub primary_key: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub column_map: Params,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionSpec {
    /// Canonical watermark for _archway_cursor, independent of request filtering.
    pub cursor_field: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestStreamSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub projection: Option<ProjectionSpec>,
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_stream: Option<ParentStreamSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub async_job: Option<AsyncJobSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub column_map: Params,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub child_tables: Vec<ChildTableSpec>,
}

fn default_max_pages() -> u32 {
    1000
}

impl Default for RestStreamSpec {
    fn default() -> Self {
        Self {
            projection: None,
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
            parent_stream: None,
            async_job: None,
            column_map: Params::new(),
            child_tables: Vec::new(),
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
    #[serde(rename = "insert_only")]
    InsertOnly,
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
    Stripe,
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

pub(crate) fn field<'a>(record: &'a Value, path: &str, v2: bool) -> Option<&'a Value> {
    if path.is_empty() {
        return Some(record);
    }
    path.split('.').try_fold(record, |v, key| match v {
        Value::Array(items) if v2 => items.get(key.parse::<usize>().ok()?),
        _ => v.get(key),
    })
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

fn ascii_identifier(name: &str) -> bool {
    !name.is_empty()
        && !name.as_bytes()[0].is_ascii_digit()
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

pub(crate) fn identifier(name: &str) -> Result<()> {
    if name.len() > 64
        || !ascii_identifier(name)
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

pub(crate) fn read_only_query(value: &Value) -> Result<()> {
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
            AuthSpec::BearerWithHeader {
                env, header_env, ..
            } => vec![env, header_env],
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
        if !matches!(self.schema.as_str(), SOURCE_SCHEMA | SOURCE_SCHEMA_V2)
            || self.streams.is_empty()
        {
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
            AuthSpec::BearerWithHeader { header: name, .. } => {
                if self.schema != SOURCE_SCHEMA_V2 || name.eq_ignore_ascii_case("authorization") {
                    return Err(Invalid("secondary auth header"));
                }
                header(name, "", true)?;
            }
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
        let mut tables = BTreeSet::new();
        let mut earlier: BTreeMap<&str, &RestStreamSpec> = BTreeMap::new();
        for s in &self.streams {
            if self.schema == SOURCE_SCHEMA
                && (s.projection.is_some()
                    || s.write_disposition == WriteDisposition::InsertOnly
                    || matches!(s.pagination, PaginationSpec::Stripe)
                    || s.parent_stream.is_some()
                    || s.async_job.is_some()
                    || !s.child_tables.is_empty()
                    || !s.column_map.is_empty())
            {
                return Err(Invalid("v2 stream field on v1 source"));
            }
            let mut ancestor = s.parent_stream.as_ref();
            let mut visited = BTreeSet::new();
            while let Some(parent) = ancestor {
                let stream = earlier
                    .get(parent.stream.as_str())
                    .ok_or(Invalid("parent must be an earlier stream"))?;
                if s.write_disposition != WriteDisposition::Replace {
                    break;
                }
                // Defensive cycle guard. `earlier` contains only validated streams.
                if !visited.insert(parent.stream.as_str()) {
                    return Err(Invalid("parent stream cycle"));
                }
                if stream.incremental.is_some() {
                    return Err(Invalid(
                        "replace child stream cannot depend on incremental parent",
                    ));
                }
                ancestor = stream.parent_stream.as_ref();
            }
            for name in std::iter::once(&s.name).chain(s.child_tables.iter().map(|c| &c.name)) {
                identifier(name)?;
                if !tables.insert(name.to_ascii_lowercase()) {
                    return Err(Invalid("duplicate table name"));
                }
            }
            s.validate()?;
            earlier.insert(s.name.as_str(), s);
        }
        Ok(())
    }
}

fn contains_placeholder(body: &Value, token: &str) -> bool {
    match body {
        Value::String(s) => s.contains(token),
        Value::Array(items) => items.iter().any(|v| contains_placeholder(v, token)),
        Value::Object(obj) => obj.values().any(|v| contains_placeholder(v, token)),
        _ => false,
    }
}

fn validate_columns(map: &Params, injected: Option<&str>) -> Result<()> {
    if map.len() + usize::from(injected.is_some()) > MAX_PROMOTED_COLUMNS {
        return Err(Invalid("too many mapped columns"));
    }
    let mut names = BTreeSet::new();
    if let Some(name) = injected {
        identifier(name)?;
        names.insert(name.to_ascii_lowercase());
    }
    for (source, target) in map {
        dotted(source)?;
        identifier(target)?;
        if injected.is_some_and(|name| name.eq_ignore_ascii_case(source))
            || !names.insert(target.to_ascii_lowercase())
        {
            return Err(Invalid("column collision"));
        }
    }
    Ok(())
}

impl AsyncJobSpec {
    fn validate(&self, stream: &RestStreamSpec) -> Result<()> {
        if stream.body.is_some()
            || stream.parent_stream.is_some()
            || !(matches!(stream.pagination, PaginationSpec::None)
                || (stream.projection.is_some()
                    && self.format == AsyncDownloadFormat::Json
                    && matches!(stream.pagination, PaginationSpec::NextLink { .. })))
        {
            return Err(Invalid("ambiguous async job configuration"));
        }
        if self.format != AsyncDownloadFormat::Json && !stream.records_path.is_empty() {
            return Err(Invalid("records path requires JSON download"));
        }
        let endpoint =
            |path: &str| validate_endpoint(path, HttpMethod::Get, None, &Params::new(), "");
        if !stream.path.is_empty() {
            endpoint(&stream.path)?;
        }
        validate_endpoint(
            &self.submit_path,
            self.submit_method,
            self.submit_body.as_ref(),
            &stream.query_params,
            &stream.records_path,
        )?;
        dotted(&self.job_id_path)?;
        endpoint(&self.poll_path)?;
        dotted(&self.status_path)?;
        match (&self.download_url_path, &self.download_path) {
            (Some(field), None) => dotted(field)?,
            (None, Some(path)) => endpoint(path)?,
            _ => return Err(Invalid("expected exactly one download location")),
        }
        if self.done_values.is_empty() {
            return Err(Invalid("missing completion status"));
        }
        let mut statuses = BTreeSet::new();
        for value in self.done_values.iter().chain(&self.failed_values) {
            nonempty(value)?;
            if !statuses.insert(value) {
                return Err(Invalid("duplicate job status"));
            }
        }
        if self
            .poll_interval_ms
            .is_some_and(|n| !(1..=MAX_POLL_INTERVAL_MS).contains(&n))
            || self.max_polls.is_some_and(|n| !(1..=600).contains(&n))
            || self
                .timeout_seconds
                .is_some_and(|n| !(1..=3600).contains(&n))
        {
            return Err(Invalid("async job limits"));
        }
        Ok(())
    }
}

impl ParentStreamSpec {
    fn validate(&self, stream: &RestStreamSpec) -> Result<()> {
        dotted(&self.parent_key)?;
        if !ascii_identifier(&self.placeholder) {
            return Err(Invalid("parent placeholder identifier"));
        }
        let token = format!("{{{}}}", self.placeholder);
        if !stream.path.contains(&token)
            && !stream.query_params.values().any(|v| v.contains(&token))
            && !stream
                .body
                .as_ref()
                .is_some_and(|body| contains_placeholder(body, &token))
        {
            return Err(Invalid("missing parent placeholder"));
        }
        if self.max_parents.is_some_and(|n| !(1..=10_000).contains(&n)) {
            return Err(Invalid("parent limit"));
        }
        Ok(())
    }
}

impl ChildTableSpec {
    fn validate(&self, disposition: WriteDisposition) -> Result<()> {
        dotted(&self.array_path)?;
        validate_columns(&self.column_map, Some(&self.parent_fk_column))?;
        if disposition == WriteDisposition::Merge && self.primary_key.is_empty() {
            return Err(Invalid("child merge requires a primary key"));
        }
        let mut keys = BTreeSet::new();
        for key in &self.primary_key {
            dotted(key)?;
            if !keys.insert(key)
                || (key.to_ascii_lowercase().starts_with("_archway_")
                    && key != "_archway_array_index")
            {
                return Err(Invalid("invalid child primary key"));
            }
        }
        Ok(())
    }
}

impl RestStreamSpec {
    pub(crate) fn body_key(&self, name: &str) -> Result<String> {
        let body = self
            .body
            .as_ref()
            .or_else(|| self.async_job.as_ref()?.submit_body.as_ref())
            .ok_or(Invalid("missing JSON body"))?;
        [placeholder(name), placeholder("cursor")]
            .into_iter()
            .find(|token| contains_placeholder(body, token))
            .ok_or(Invalid("missing cursor placeholder"))
    }

    fn validate(&self) -> Result<()> {
        if let Some(projection) = &self.projection
            && (self.column_map.is_empty()
                || projection
                    .cursor_field
                    .as_ref()
                    .is_some_and(|c| !self.column_map.values().any(|field| field == c)))
        {
            return Err(Invalid("projected columns or cursor"));
        }
        if let Some(job) = &self.async_job {
            job.validate(self)?;
        } else {
            validate_endpoint(
                &self.path,
                self.method,
                self.body.as_ref(),
                &self.query_params,
                &self.records_path,
            )?;
        }
        if let Some(parent) = &self.parent_stream {
            parent.validate(self)?;
        }
        validate_columns(
            &self.column_map,
            self.parent_stream
                .as_ref()
                .and_then(|p| p.inject_field.as_deref()),
        )?;
        if !self.child_tables.is_empty() && self.primary_key.is_empty() {
            return Err(Invalid("child tables require a parent primary key"));
        }
        for child in &self.child_tables {
            child.validate(self.write_disposition)?;
        }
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
        if let Some(parent) = &self.parent_stream
            && !params.insert((false, placeholder(&parent.placeholder)))
        {
            return Err(Invalid("duplicate parent placeholder"));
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
            PaginationSpec::Stripe => param("starting_after", query)?,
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
