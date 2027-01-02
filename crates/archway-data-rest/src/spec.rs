use std::collections::{BTreeMap, BTreeSet};

use reqwest::header::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::{RestError::Invalid, Result, SourceVarSpec, http::validate_url};

pub const SOURCE_SCHEMA: &str = "archway.rest-source/1";
pub const SOURCE_SCHEMA_V2: &str = "archway.rest-source/2";
pub(crate) const MAX_POLL_INTERVAL_MS: u64 = 60_000;
pub(crate) const MAX_PROMOTED_COLUMNS: usize = 512;
type Params = BTreeMap<String, String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnType {
    Varchar,
    Bigint,
    Double,
    Decimal,
    Boolean,
    Date,
    Timestamptz,
    Json,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompatViewsSpec {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_schema: Option<String>,
}

impl CompatViewsSpec {
    pub fn view_schema(&self, source_name: &str) -> String {
        self.view_schema
            .clone()
            .unwrap_or_else(|| format!("{source_name}_fivetran"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "SourceWire")]
pub struct RestSourceSpec {
    pub schema: String,
    pub name: String,
    pub base_url: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vars: BTreeMap<String, SourceVarSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compat_views: Option<CompatViewsSpec>,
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
    #[serde(default, deserialize_with = "present")]
    vars: Option<BTreeMap<String, SourceVarSpec>>,
    #[serde(default, deserialize_with = "present")]
    compat_views: Option<Option<CompatViewsSpec>>,
    #[serde(default)]
    default_headers: Params,
    #[serde(default)]
    auth: AuthWire,
    probe: Option<ProbeSpec>,
    streams: Vec<StreamWire>,
}

#[derive(Default, Deserialize)]
struct AuthWire {
    #[serde(default, deserialize_with = "present")]
    token_header: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    token_prefix: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    extra_headers: Option<Params>,
    #[serde(default, deserialize_with = "present")]
    optional_extra_headers: Option<Params>,
    #[serde(flatten)]
    common: AuthSpec,
}

impl AuthWire {
    fn into_spec(mut self, schema: &str) -> std::result::Result<AuthSpec, &'static str> {
        if self.token_header.is_some()
            || self.token_prefix.is_some()
            || self.extra_headers.is_some()
            || self.optional_extra_headers.is_some()
        {
            match &mut self.common {
                AuthSpec::OAuth2ClientCredentials {
                    token_header,
                    token_prefix,
                    extra_headers,
                    optional_extra_headers,
                    ..
                }
                | AuthSpec::OAuth2RefreshToken {
                    token_header,
                    token_prefix,
                    extra_headers,
                    optional_extra_headers,
                    ..
                } if schema == SOURCE_SCHEMA_V2 => {
                    *token_header = self.token_header.flatten();
                    *token_prefix = self.token_prefix.flatten();
                    *extra_headers = self.extra_headers.unwrap_or_default();
                    *optional_extra_headers = self.optional_extra_headers.unwrap_or_default();
                }
                _ => return Err("expected v2 OAuth2 auth"),
            }
        }
        Ok(self.common)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamWire {
    incremental: Option<IncrementalWire>,
    #[serde(default, deserialize_with = "present")]
    replace_window: Option<ReplaceWindowSpec>,
    #[serde(default, deserialize_with = "present")]
    column_types: Option<BTreeMap<String, ColumnType>>,
    #[serde(default, deserialize_with = "present")]
    compat_view: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    compat_column_aliases: Option<Params>,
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
    #[serde(default, deserialize_with = "present")]
    replace_by_parent: Option<bool>,
    #[serde(flatten)]
    common: RestStreamSpec,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IncrementalWire {
    #[serde(default, deserialize_with = "present")]
    cursor_template: Option<Option<String>>,
    #[serde(flatten)]
    common: IncrementalSpec,
}

fn present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

impl TryFrom<SourceWire> for RestSourceSpec {
    type Error = &'static str;

    fn try_from(source: SourceWire) -> std::result::Result<Self, Self::Error> {
        if source.schema == SOURCE_SCHEMA
            && (source.vars.is_some() || source.compat_views.is_some())
        {
            return Err("v2 source field on v1 source");
        }
        let mut streams = Vec::with_capacity(source.streams.len());
        for wire in source.streams {
            if source.schema == SOURCE_SCHEMA
                && (wire
                    .incremental
                    .as_ref()
                    .is_some_and(|inc| inc.cursor_template.is_some())
                    || wire.replace_window.is_some()
                    || wire.common.write_disposition == WriteDisposition::Scd2
                    || wire.common.pagination.omit_incremental_on_next_page()
                    || wire.projection.is_some()
                    || wire.parent_stream.is_some()
                    || wire.async_job.is_some()
                    || wire.column_types.is_some()
                    || wire.compat_view.is_some()
                    || wire.compat_column_aliases.is_some()
                    || wire.column_map.is_some()
                    || wire.child_tables.is_some()
                    || wire.replace_by_parent.is_some())
            {
                return Err("v2 stream field on v1 source");
            }
            streams.push(RestStreamSpec {
                incremental: wire.incremental.map(|i| IncrementalSpec {
                    cursor_template: i.cursor_template.flatten(),
                    ..i.common
                }),
                replace_window: wire.replace_window,
                projection: wire.projection,
                parent_stream: wire.parent_stream.flatten(),
                async_job: wire.async_job.flatten(),
                column_types: wire.column_types.unwrap_or_default(),
                compat_view: wire.compat_view.flatten(),
                compat_column_aliases: wire.compat_column_aliases.unwrap_or_default(),
                column_map: wire.column_map.unwrap_or_default(),
                child_tables: wire.child_tables.unwrap_or_default(),
                replace_by_parent: wire.replace_by_parent.unwrap_or_default(),
                ..wire.common
            });
        }
        let auth = source.auth.into_spec(&source.schema)?;
        let mut spec = Self {
            schema: source.schema,
            vars: source.vars.unwrap_or_default(),
            compat_views: source.compat_views.flatten(),
            name: source.name,
            base_url: source.base_url,
            default_headers: source.default_headers,
            auth,
            probe: source.probe,
            streams,
        };
        spec.bind_window_timezones()?;
        Ok(spec)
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_header: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_prefix: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        extra_headers: Params,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        optional_extra_headers: Params,
    },
    #[serde(rename = "oauth2_refresh_token")]
    OAuth2RefreshToken {
        token_url: String,
        client_id_env: String,
        client_secret_env: String,
        refresh_token_env: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_header: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_prefix: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        extra_headers: Params,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        optional_extra_headers: Params,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submit_errors_path: Option<String>,
    pub job_id_path: String,
    pub poll_path: String,
    #[serde(default)]
    pub poll_method: HttpMethod,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_body: Option<Value>,
    pub status_path: String,
    pub done_values: Vec<String>,
    pub failed_values: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_url_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_path: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_download_hosts: Vec<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_empty_download: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ndjson_parent_id_field: Option<String>,
    pub format: AsyncDownloadFormat,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub poll_interval_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_polls: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
    /// Dotted path (in the final poll response) to the number of objects the job
    /// exported, so a download can be checked against the provider's own count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_count_path: Option<String>,
    /// Dotted path (in the final poll response) to the number of root objects exported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_object_count_path: Option<String>,
}

fn is_false(value: &bool) -> bool {
    !value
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ndjson_id_prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ndjson_type_field: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ndjson_type_value: Option<String>,
    pub parent_fk_column: String,
    pub primary_key: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub column_map: Params,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub column_types: BTreeMap<String, ColumnType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compat_view: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub compat_column_aliases: Params,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionSpec {
    /// Canonical watermark for _archway_cursor, independent of request filtering.
    pub cursor_field: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimezoneMismatchPolicy {
    #[default]
    FailClosed,
    UseDiscovered,
    WarnOnly,
}

impl TimezoneMismatchPolicy {
    fn is_default(&self) -> bool {
        *self == Self::FailClosed
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplaceWindowSpec {
    pub date_column: String,
    pub lookback_days: u32,
    #[serde(default)]
    pub partition_columns: Vec<String>,
    /// IANA timezone (`"America/New_York"`, `"UTC"`) in which the replaced report dates
    /// are computed, matching the request's date bounds. `None` keeps UTC dates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    #[serde(default, skip_serializing_if = "TimezoneMismatchPolicy::is_default")]
    pub timezone_mismatch_policy: TimezoneMismatchPolicy,
    /// Replace exactly this many report days, overriding the lookback.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_window_days: Option<u32>,
    /// Include the current local day. Set false for reports ending yesterday.
    #[serde(default = "default_true", skip_serializing_if = "is_true")]
    pub include_today: bool,
}

fn default_true() -> bool {
    true
}

fn is_true(value: &bool) -> bool {
    *value
}

const TIMEZONE_VAR: &str = "{{var.timezone}}";
const WINDOW_TIMEZONE: &str = "\0window.timezone";

// The request resolver interpolates query values. Keep the local binding out of
// both the serialized source and the HTTP request.
fn no_query(params: &Params) -> bool {
    params.is_empty() || (params.len() == 1 && params.contains_key(WINDOW_TIMEZONE))
}

fn serialize_query<S: serde::Serializer>(
    params: &Params,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_map(
        params
            .iter()
            .filter(|(key, _)| key.as_str() != WINDOW_TIMEZONE),
    )
}

/// Highest accepted `max_parents` and `max_pages`: the durable parent worklist and
/// per-parent checkpoints keep memory and replay bounded well past the old 10,000 cap.
pub const MAX_FANOUT_LIMIT: usize = 1_000_000;

impl ReplaceWindowSpec {
    /// Half-open local calendar dates. Subtract whole dates so a DST transition
    /// cannot shift a boundary by an hour.
    pub fn date_range(
        &self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(chrono::NaiveDate, chrono::NaiveDate)> {
        self.date_range_in(now, self.timezone.as_deref())
    }

    pub(crate) fn date_range_in(
        &self,
        now: chrono::DateTime<chrono::Utc>,
        timezone: Option<&str>,
    ) -> Result<(chrono::NaiveDate, chrono::NaiveDate)> {
        let today = match timezone {
            None | Some(TIMEZONE_VAR) => now.date_naive(),
            Some(name) => now
                .with_timezone(
                    &archway_data_core::parse_iana_timezone(name)
                        .map_err(|_| Invalid("replace window timezone"))?,
                )
                .date_naive(),
        };
        let end = if self.include_today {
            today.succ_opt().ok_or(Invalid("window end date"))?
        } else {
            today
        };
        let start = today
            .checked_sub_days(chrono::Days::new(self.days_before_today()?.into()))
            .ok_or(Invalid("window start date"))?;
        Ok((start, end))
    }

    pub(crate) fn days_before_today(&self) -> Result<u32> {
        match self.exact_window_days {
            Some(0) => Err(Invalid("replace window exact_window_days")),
            Some(days) => Ok(days - u32::from(self.include_today)),
            None => Ok(self.lookback_days),
        }
    }

    pub fn start_date(&self, now: chrono::DateTime<chrono::Utc>) -> Result<chrono::NaiveDate> {
        self.date_range(now).map(|(start, _)| start)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestStreamSpec {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replace_window: Option<ReplaceWindowSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub projection: Option<ProjectionSpec>,
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default)]
    pub method: HttpMethod,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "no_query",
        serialize_with = "serialize_query"
    )]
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub column_types: BTreeMap<String, ColumnType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compat_view: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub compat_column_aliases: Params,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub child_tables: Vec<ChildTableSpec>,
    /// Replace each refreshed parent's child rows in the commit that loads them, so
    /// children removed upstream disappear. Requires v2, a parent stream, and merge.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replace_by_parent: bool,
}

fn default_max_pages() -> u32 {
    1000
}

impl Default for RestStreamSpec {
    fn default() -> Self {
        Self {
            replace_window: None,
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
            column_types: BTreeMap::new(),
            compat_view: None,
            compat_column_aliases: Params::new(),
            child_tables: Vec::new(),
            replace_by_parent: false,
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
    #[serde(rename = "scd2")]
    Scd2,
    Replace,
}

impl WriteDisposition {
    pub(crate) fn requires_primary_key(self) -> bool {
        matches!(self, Self::Merge | Self::Scd2)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IncrementalSpec {
    pub cursor_field: String,
    pub cursor_param: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_template: Option<String>,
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
        #[serde(default, skip_serializing_if = "is_false")]
        omit_incremental_on_next_page: bool,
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

impl PaginationSpec {
    pub(crate) fn omit_incremental_on_next_page(&self) -> bool {
        matches!(
            self,
            Self::Cursor {
                omit_incremental_on_next_page: true,
                ..
            }
        )
    }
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
        | "keep-alive"
        | "proxy-connection"
        | "proxy-authenticate"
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

fn read_only(query: &str) -> bool {
    !query
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|s| matches!(s, "mutation" | "subscription"))
}

pub(crate) fn read_only_query(value: &Value) -> Result<()> {
    if let Some(items) = value.as_array() {
        return items.iter().try_for_each(read_only_query);
    }
    if value
        .get("query")
        .and_then(Value::as_str)
        .is_some_and(|s| !read_only(s))
    {
        return Err(Invalid("expected a read-only GraphQL query"));
    }
    Ok(())
}

// Accept a narrow GraphQL subset for export submissions. Consume the whole
// document so aliases, extra operations and sibling fields cannot hide writes.
struct BulkQuery<'a>(&'a str);

impl<'a> BulkQuery<'a> {
    fn skip_ignored(&mut self) {
        loop {
            self.0 = self
                .0
                .trim_start_matches([' ', '\t', '\r', '\n', ',', '\u{feff}']);
            if !self.0.starts_with('#') {
                return;
            }
            self.0 = self.0.split_once(['\r', '\n']).map_or("", |(_, rest)| rest);
        }
    }

    fn take(&mut self, token: &str) -> bool {
        self.skip_ignored();
        if let Some(tail) = self.0.strip_prefix(token) {
            self.0 = tail;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, token: &str) -> Option<()> {
        self.take(token).then_some(())
    }

    fn name(&mut self) -> Option<&'a str> {
        self.skip_ignored();
        let end = self
            .0
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(self.0.len());
        let (name, tail) = self.0.split_at(end);
        if !ascii_identifier(name) {
            return None;
        }
        self.0 = tail;
        Some(name)
    }

    fn literal(&mut self) -> Option<String> {
        if self.take("\"\"\"") {
            let (query, tail) = self.0.split_once("\"\"\"")?;
            self.0 = tail;
            return (!query.ends_with('\\')).then(|| query.to_owned());
        }
        let mut strings = serde_json::Deserializer::from_str(self.0).into_iter::<String>();
        let query = strings.next()?.ok()?;
        self.0 = &self.0[strings.byte_offset()..];
        Some(query)
    }

    fn export(mut self, body: &Value) -> Option<()> {
        if self.name()? != "mutation" {
            return None;
        }
        let _operation_name = self.name();
        let variable = if self.take("(") {
            self.expect("$")?;
            let name = self.name()?;
            self.expect(":")?;
            self.expect("String")?;
            self.take("!");
            self.expect(")")?;
            Some(name)
        } else {
            None
        };
        self.expect("{")?;
        let field = self.name()?;
        let field = if self.take(":") { self.name()? } else { field };
        if field != "bulkOperationRunQuery" {
            return None;
        }
        self.expect("(")?;
        let mut query = None;
        let mut grouped = false;
        while !self.take(")") {
            let argument = self.name()?;
            self.expect(":")?;
            match argument {
                "query" if query.is_none() => {
                    query = Some(if let Some(name) = variable {
                        self.expect("$")?;
                        if self.name()? != name {
                            return None;
                        }
                        body.get("variables")?.get(name)?.as_str()?.to_owned()
                    } else {
                        self.literal()?
                    });
                }
                "groupObjects" if !grouped && matches!(self.name()?, "true" | "false") => {
                    grouped = true;
                }
                _ => return None,
            }
        }
        let inner = query?;
        if inner.trim().is_empty() || !read_only(&inner) {
            return None;
        }
        self.expect("{")?;
        let mut depth = 1_usize;
        while depth > 0 {
            if self.take("{") {
                depth += 1;
            } else if self.take("}") {
                depth -= 1;
            } else if !self.take(":") {
                self.name()?;
            }
        }
        self.expect("}")?;
        self.skip_ignored();
        self.0.is_empty().then_some(())
    }
}

pub(crate) fn validate_submit_body(value: &Value) -> Result<()> {
    if let Some(query) = value.get("query").and_then(Value::as_str)
        && BulkQuery(query).export(value).is_some()
    {
        return Ok(());
    }
    read_only_query(value)
}

pub(crate) fn validate_path(path: &str) -> Result<()> {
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
    Ok(())
}

fn validate_endpoint(
    path: &str,
    method: HttpMethod,
    body: Option<&Value>,
    params: &Params,
    records: &str,
    validate_body: fn(&Value) -> Result<()>,
) -> Result<()> {
    validate_path(path)?;
    if method == HttpMethod::Get && body.is_some() {
        return Err(Invalid("GET body"));
    }
    if let Some(body) = body {
        validate_body(body)?;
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
        let names: Vec<&str> = match &self.auth {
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
                extra_headers,
                ..
            } => [client_id_env, client_secret_env]
                .into_iter()
                .chain(extra_headers.values())
                .map(String::as_str)
                .collect(),
            AuthSpec::OAuth2RefreshToken {
                client_id_env,
                client_secret_env,
                refresh_token_env,
                extra_headers,
                ..
            } => [client_id_env, client_secret_env, refresh_token_env]
                .into_iter()
                .chain(extra_headers.values())
                .map(String::as_str)
                .collect(),
        };
        self.with_var_names(names, |var| var.secret)
    }

    /// Callers may pass these credentials when available.
    pub fn optional_env_names(&self) -> Vec<&str> {
        match &self.auth {
            AuthSpec::OAuth2ClientCredentials {
                optional_extra_headers,
                ..
            }
            | AuthSpec::OAuth2RefreshToken {
                optional_extra_headers,
                ..
            } => optional_extra_headers
                .values()
                .map(String::as_str)
                .collect(),
            _ => vec![],
        }
    }

    pub fn required_env_names(&self) -> Vec<&str> {
        self.with_var_names(self.secret_env_names(), |var| {
            var.required && var.default.is_none()
        })
    }

    pub fn all_env_names(&self) -> Vec<&str> {
        let mut names = self.secret_env_names();
        for name in self.optional_env_names() {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        self.with_var_names(names, |_| true)
    }

    fn with_var_names<'a>(
        &'a self,
        mut names: Vec<&'a str>,
        include: impl Fn(&SourceVarSpec) -> bool,
    ) -> Vec<&'a str> {
        for var in self.vars.values().filter(|var| include(var)) {
            if !names.contains(&var.env.as_str()) {
                names.push(&var.env);
            }
        }
        names
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_for(true)
    }

    pub(crate) fn bind_window_timezones(&mut self) -> std::result::Result<(), &'static str> {
        for stream in &mut self.streams {
            if stream.query_params.contains_key(WINDOW_TIMEZONE) {
                return Err("reserved window timezone parameter");
            }
            if stream
                .replace_window
                .as_ref()
                .and_then(|w| w.timezone.as_deref())
                != Some(TIMEZONE_VAR)
            {
                continue;
            }
            let var = self
                .vars
                .get_mut("timezone")
                .ok_or("unknown timezone variable")?;
            if var.secret {
                return Err("secret window timezone");
            }
            if !var.required && var.default.is_none() {
                var.default = Some("UTC".into());
            }
            stream
                .query_params
                .insert(WINDOW_TIMEZONE.into(), TIMEZONE_VAR.into());
        }
        Ok(())
    }

    pub(crate) fn validate_for(&self, allow_local: bool) -> Result<()> {
        if self
            .streams
            .iter()
            .any(|s| s.query_params.contains_key(WINDOW_TIMEZONE))
        {
            let mut sample = self.clone();
            if let Some(var) = sample.vars.get("timezone") {
                for name in var.default.iter().chain(&var.example) {
                    archway_data_core::parse_iana_timezone(name.trim())
                        .map_err(|_| Invalid("replace window timezone"))?;
                }
            }
            for stream in &mut sample.streams {
                if let Some(window) = &mut stream.replace_window
                    && window.timezone.as_deref() == Some(TIMEZONE_VAR)
                {
                    // The template check rejects unresolved tokens. At runtime window_dates
                    // validates the zone supplied by the executor.
                    window.timezone = Some("UTC".into());
                }
            }
            return crate::vars::resolve(&sample, None)?.validate_resolved(allow_local);
        }
        crate::vars::resolve(self, None)?.validate_resolved(allow_local)
    }

    pub(crate) fn validate_resolved(&self, allow_local: bool) -> Result<()> {
        if self.schema == SOURCE_SCHEMA && (!self.vars.is_empty() || self.compat_views.is_some()) {
            return Err(Invalid("v2 source field on v1 source"));
        }
        if !matches!(self.schema.as_str(), SOURCE_SCHEMA | SOURCE_SCHEMA_V2)
            || self.streams.is_empty()
        {
            return Err(Invalid("schema or empty streams"));
        }
        source_name(&self.name)?;
        if let Some(views) = &self.compat_views {
            identifier(&views.view_schema(&self.name))?;
        }
        let url = Url::parse(&self.base_url).map_err(|_| Invalid("base URL"))?;
        validate_url(&url, allow_local)?;
        if url.query().is_some() {
            return Err(Invalid("base URL query"));
        }
        for name in self
            .secret_env_names()
            .into_iter()
            .chain(self.optional_env_names())
        {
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
            AuthSpec::OAuth2ClientCredentials {
                token_url,
                token_header,
                token_prefix,
                extra_headers,
                optional_extra_headers,
                ..
            }
            | AuthSpec::OAuth2RefreshToken {
                token_url,
                token_header,
                token_prefix,
                extra_headers,
                optional_extra_headers,
                ..
            } => {
                if self.schema != SOURCE_SCHEMA_V2
                    && (token_header.is_some()
                        || token_prefix.is_some()
                        || !extra_headers.is_empty()
                        || !optional_extra_headers.is_empty())
                {
                    return Err(Invalid("v2 OAuth2 field on v1 source"));
                }
                validate_url(
                    &Url::parse(token_url).map_err(|_| Invalid("token URL"))?,
                    allow_local,
                )?;
                let name = token_header.as_deref().unwrap_or("authorization");
                header(name, token_prefix.as_deref().unwrap_or_default(), true)?;
                let mut names = BTreeSet::from([name.to_ascii_lowercase()]);
                for name in extra_headers.keys().chain(optional_extra_headers.keys()) {
                    header(name, "", true)?;
                    if !names.insert(name.to_ascii_lowercase()) {
                        return Err(Invalid("duplicate OAuth2 header"));
                    }
                }
            }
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
                read_only_query,
            )?
        }
        let mut tables = BTreeSet::new();
        let mut views = BTreeSet::new();
        let mut earlier: BTreeMap<&str, &RestStreamSpec> = BTreeMap::new();
        for s in &self.streams {
            if self.schema == SOURCE_SCHEMA
                && (s
                    .incremental
                    .as_ref()
                    .is_some_and(|inc| inc.cursor_template.is_some())
                    || s.replace_window.is_some()
                    || s.pagination.omit_incremental_on_next_page()
                    || s.projection.is_some()
                    || matches!(
                        s.write_disposition,
                        WriteDisposition::InsertOnly | WriteDisposition::Scd2
                    )
                    || matches!(s.pagination, PaginationSpec::Stripe)
                    || s.parent_stream.is_some()
                    || s.async_job.is_some()
                    || !s.child_tables.is_empty()
                    || !s.column_map.is_empty()
                    || !s.column_types.is_empty()
                    || s.compat_view.is_some()
                    || !s.compat_column_aliases.is_empty()
                    || s.replace_by_parent)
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
            for view in s
                .compat_view
                .iter()
                .chain(s.child_tables.iter().filter_map(|c| c.compat_view.as_ref()))
            {
                identifier(view)?;
                if !views.insert(view.to_ascii_lowercase()) {
                    return Err(Invalid("duplicate compatibility view"));
                }
            }
            s.validate(allow_local)?;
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

pub(crate) fn compat_metadata(column: &str, child: bool) -> bool {
    matches!(
        column,
        "_archway_pk" | "_archway_cursor" | "_archway_extracted_at"
    ) || (child && column == "_archway_array_index")
}

fn validate_columns(
    map: &Params,
    injected: Option<&str>,
    types: &BTreeMap<String, ColumnType>,
    aliases: &Params,
    projected: bool,
    child: bool,
) -> Result<()> {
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
    let projected_column =
        |key: &str| injected == Some(key) || map.values().any(|column| column == key);
    let mut typed = BTreeSet::new();
    for column in types.keys() {
        identifier(column)?;
        let folded = column.to_ascii_lowercase();
        if (projected && !projected_column(column)) || !typed.insert(folded) {
            return Err(Invalid("unknown or duplicate typed column"));
        }
    }
    let mut outputs = names.clone();
    outputs.insert("_fivetran_synced".into());
    for (source, alias) in aliases {
        if !compat_metadata(source, child) {
            identifier(source)?;
            if projected && !projected_column(source) {
                return Err(Invalid("unknown compatibility column"));
            }
        }
        identifier(alias)?;
        if !outputs.insert(alias.to_ascii_lowercase()) {
            return Err(Invalid("duplicate compatibility column"));
        }
    }
    Ok(())
}

fn download_host(host: &str, allow_local: bool) -> Result<()> {
    if allow_local && matches!(host, "localhost" | "127.0.0.1" | "[::1]") {
        return Ok(());
    }
    if host.len() > 253
        || host == "localhost"
        || host.ends_with(".localhost")
        || host.split('.').any(|label| {
            !(1..=63).contains(&label.len())
                || label.starts_with('-')
                || label.ends_with('-')
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
        || !matches!(url::Host::parse(host), Ok(url::Host::Domain(domain)) if domain == host)
    {
        return Err(Invalid("download hostname"));
    }
    Ok(())
}

impl AsyncJobSpec {
    fn validate(&self, stream: &RestStreamSpec, allow_local: bool) -> Result<()> {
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
        for path in [
            &self.submit_errors_path,
            &self.object_count_path,
            &self.root_object_count_path,
        ]
        .into_iter()
        .flatten()
        {
            dotted(path)?;
        }
        if let Some(path) = &self.ndjson_parent_id_field {
            if self.format != AsyncDownloadFormat::Ndjson {
                return Err(Invalid("parent ID requires NDJSON download"));
            }
            dotted(path)?;
        }
        for host in &self.allowed_download_hosts {
            download_host(host, allow_local)?;
        }
        if !stream.path.is_empty() {
            validate_path(&stream.path)?;
        }
        validate_endpoint(
            &self.submit_path,
            self.submit_method,
            self.submit_body.as_ref(),
            &stream.query_params,
            &stream.records_path,
            validate_submit_body,
        )?;
        dotted(&self.job_id_path)?;
        validate_endpoint(
            &self.poll_path,
            self.poll_method,
            self.poll_body.as_ref(),
            &Params::new(),
            "",
            read_only_query,
        )?;
        dotted(&self.status_path)?;
        match (&self.download_url_path, &self.download_path) {
            (Some(field), None) => dotted(field)?,
            (None, Some(path)) => validate_path(path)?,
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
        if self
            .max_parents
            .is_some_and(|n| !(1..=MAX_FANOUT_LIMIT).contains(&n))
        {
            return Err(Invalid("parent limit"));
        }
        Ok(())
    }
}

impl ChildTableSpec {
    fn validate(&self, stream: &RestStreamSpec) -> Result<()> {
        if self.ndjson_id_prefix.is_some()
            || self.ndjson_type_field.is_some()
            || self.ndjson_type_value.is_some()
        {
            if stream
                .async_job
                .as_ref()
                .is_none_or(|job| job.ndjson_parent_id_field.is_none())
            {
                return Err(Invalid("child routing requires NDJSON parent ID"));
            }
            if let Some(prefix) = &self.ndjson_id_prefix {
                nonempty(prefix)?;
            }
            match (&self.ndjson_type_field, &self.ndjson_type_value) {
                (Some(field), Some(value)) => {
                    dotted(field)?;
                    nonempty(value)?;
                }
                (None, None) => (),
                _ => return Err(Invalid("incomplete NDJSON child type")),
            }
        }
        dotted(&self.array_path)?;
        validate_columns(
            &self.column_map,
            Some(&self.parent_fk_column),
            &self.column_types,
            &self.compat_column_aliases,
            stream.projection.is_some(),
            true,
        )?;
        if stream.write_disposition.requires_primary_key() && self.primary_key.is_empty() {
            return Err(Invalid("child merge or scd2 requires a primary key"));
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
    /// The injected parent column and its declared type on a `replace_by_parent` stream.
    pub(crate) fn replaced_parent_key(&self) -> Option<(&str, ColumnType)> {
        if !self.replace_by_parent {
            return None;
        }
        let fk = self.parent_stream.as_ref()?.inject_field.as_deref()?;
        Some((fk, *self.column_types.get(fk)?))
    }

    // For a projected [injected parent key, id], children join on the local ID.
    // The complete key still identifies the parent during merge and replacement.
    pub(crate) fn child_fk_index(&self) -> usize {
        let injected = self
            .parent_stream
            .as_ref()
            .and_then(|p| p.inject_field.as_ref());
        match self.primary_key.as_slice() {
            [scope, id] if Some(scope) == injected && id == "id" => 1,
            _ => 0,
        }
    }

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

    pub(crate) fn request_query(&self) -> Params {
        let mut params = self.query_params.clone();
        params.remove(WINDOW_TIMEZONE);
        params
    }

    pub(crate) fn window_dates(
        &self,
        window: &ReplaceWindowSpec,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(chrono::NaiveDate, chrono::NaiveDate)> {
        window.date_range_in(now, self.window_timezone(window)?)
    }

    pub(crate) fn window_timezone<'a>(
        &'a self,
        window: &'a ReplaceWindowSpec,
    ) -> Result<Option<&'a str>> {
        Ok(match window.timezone.as_deref() {
            Some(TIMEZONE_VAR) => Some(
                self.query_params
                    .get(WINDOW_TIMEZONE)
                    .ok_or(Invalid("unbound window timezone"))?
                    .as_str(),
            ),
            literal => literal,
        })
    }

    pub(crate) fn validate(&self, allow_local: bool) -> Result<()> {
        if self.projection.is_none()
            && (self.compat_view.is_some()
                || !self.compat_column_aliases.is_empty()
                || self.child_tables.iter().any(|child| {
                    child.compat_view.is_some() || !child.compat_column_aliases.is_empty()
                }))
        {
            return Err(Invalid(
                "compatibility views and aliases require projection",
            ));
        }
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
            job.validate(self, allow_local)?;
        } else {
            validate_endpoint(
                &self.path,
                self.method,
                self.body.as_ref(),
                &self.request_query(),
                &self.records_path,
                read_only_query,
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
            &self.column_types,
            &self.compat_column_aliases,
            self.projection.is_some(),
            false,
        )?;
        if let Some(window) = &self.replace_window {
            if self.write_disposition != WriteDisposition::Merge
                || self.incremental.is_some()
                || self.parent_stream.is_some()
                || self.async_job.is_some()
                || !self.child_tables.is_empty()
                || self.max_records.is_some()
                || window.lookback_days == 0
                || self.window_dates(window, chrono::Utc::now()).is_err()
                || self.column_types.get(&window.date_column) != Some(&ColumnType::Date)
            {
                return Err(Invalid(
                    "expected a complete merge report with a typed date window",
                ));
            }
            let mut seen = BTreeSet::from([&window.date_column]);
            for column in &window.partition_columns {
                if !seen.insert(column) || !self.column_types.contains_key(column) {
                    return Err(Invalid("unknown or duplicate window partition column"));
                }
            }
        }
        if self.replace_by_parent {
            let fk = self
                .parent_stream
                .as_ref()
                .and_then(|p| p.inject_field.as_ref());
            // Only discrete scalars compare losslessly, so no two parents share a key.
            let typed = fk
                .and_then(|fk| self.column_types.get(fk))
                .is_some_and(|ty| matches!(ty, ColumnType::Bigint | ColumnType::Varchar));
            // A primary key without the parent field lets one parent's merge delete another's row.
            let scoped = fk.is_some_and(|fk| self.primary_key.contains(fk));
            if self.write_disposition != WriteDisposition::Merge
                || !typed
                || !scoped
                || self.incremental.is_some()
                || self.async_job.is_some()
                || self.max_records.is_some()
                || !self.child_tables.is_empty()
            {
                return Err(Invalid(
                    "replace_by_parent needs a complete merge child stream keyed by a bigint or varchar parent column",
                ));
            }
        }
        if !self.child_tables.is_empty() && self.primary_key.is_empty() {
            return Err(Invalid("child tables require a parent primary key"));
        }
        for child in &self.child_tables {
            child.validate(self)?;
        }
        for (k, v) in &self.headers {
            header(k, v, false)?
        }
        if !(1..=MAX_FANOUT_LIMIT as u64).contains(&u64::from(self.max_pages))
            || self.max_records == Some(0)
        {
            return Err(Invalid("page or record limit"));
        }
        if self.write_disposition.requires_primary_key() && self.primary_key.is_empty() {
            return Err(Invalid("merge or scd2 requires a primary key"));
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
            if i.cursor_template
                .as_ref()
                .is_some_and(|t| !t.contains("{{cursor}}") || t.contains(char::is_control))
            {
                return Err(Invalid("incremental cursor template"));
            }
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
                ..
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

pub(crate) fn parse_iso_timestamp(
    text: &str,
) -> chrono::ParseResult<chrono::DateTime<chrono::FixedOffset>> {
    chrono::DateTime::parse_from_rfc3339(text).or_else(|_| {
        chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
            .map(|dt| dt.and_utc().fixed_offset())
    })
}

impl IncrementalSpec {
    pub(crate) fn parse(&self, s: &str) -> Result<Cursor> {
        let err = crate::RestError::Response("invalid cursor value");
        match self.cursor_format {
            CursorFormat::Iso8601 => parse_iso_timestamp(s)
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
