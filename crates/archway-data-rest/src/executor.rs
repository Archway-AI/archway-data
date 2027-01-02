use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    time::Instant,
};

use serde::Serialize;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

pub use crate::loader::{
    ERASURE_META, FULFILLMENT_PII, LEGACY_ERASURE_KEY_REQUIRED, LEGACY_ERASURE_LOG,
    LEGACY_ERASURE_RESOLVED, LEGACY_KEY_CHECK, LegacyErasureKey, LoadOutcome, REDACTED_CUSTOMERS,
    REDACTED_ORDERS, ensure_erasure_registry, erasure_digest, erasure_id, record_erasure,
    record_legacy_key_check, resolve_legacy_receipts,
};
use crate::{
    ColumnType, CompatViewOptions, CursorFormat, ParentStreamSpec, RestError, RestSourceSpec,
    RestStreamSpec, Result, SOURCE_SCHEMA_V2, SqlDialect, WriteDisposition,
    auth::AuthResolver,
    http::{MAX_RESPONSE_BYTES, Transport},
    loader::{self, Batch},
    page::{Bounds, Page, Reply},
    spec::{Cursor, field, identifier, scalar},
};

/// Default cap on one decompressed async-job (bulk export) download.
pub const DEFAULT_MAX_ASYNC_DOWNLOAD_BYTES: usize = 1024 * 1024 * 1024;

/// `_archway_rest_state` rows named `backfill:<stream>` hold the highest cursor a backfill
/// chunk loaded. Stream names are identifiers, so the prefix cannot collide with a stream.
/// Epoch values are held with their unit (`sec:<raw>` or `ms:<raw>`, see [`held_tag`]).
const BACKFILL_STATE_PREFIX: &str = "backfill:";

/// An inclusive range of UTC calendar days for one historical backfill chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DateWindow {
    pub start: chrono::NaiveDate,
    pub end: chrono::NaiveDate,
}

impl DateWindow {
    /// The half-open UTC interval `[start 00:00:00Z, end + 1 day 00:00:00Z)`, formatted
    /// like a cursor of `format`. Adjacent windows share a boundary instant, so no
    /// timestamp (such as `23:59:59.500Z`) falls between them.
    fn bounds(self, format: CursorFormat) -> Result<(String, String)> {
        BackfillInterval::try_from(self)?.bounds(format)
    }
}

/// A half-open UTC interval `[start, end)` for one backfill load. Whole-day chunks come
/// from [`DateWindow`]; a single day that still overflows its caps is bisected into
/// sub-day intervals with [`BackfillInterval::split`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackfillInterval {
    pub start: chrono::DateTime<chrono::Utc>,
    pub end: chrono::DateTime<chrono::Utc>,
}

/// Sub-day bisection steps, widest first: `12h -> 6h -> 3h -> 1h -> 15m -> 1m`.
const SPLIT_STEPS_SECONDS: [i64; 6] = [12 * 3600, 6 * 3600, 3 * 3600, 3600, 15 * 60, 60];

impl TryFrom<DateWindow> for BackfillInterval {
    type Error = RestError;

    fn try_from(window: DateWindow) -> Result<Self> {
        let start = window.start.and_time(chrono::NaiveTime::MIN).and_utc();
        let end = window
            .end
            .succ_opt()
            .ok_or(RestError::Invalid("backfill window end out of range"))?
            .and_time(chrono::NaiveTime::MIN)
            .and_utc();
        Ok(Self { start, end })
    }
}

impl BackfillInterval {
    /// The whole UTC day `[day 00:00:00Z, day + 1 00:00:00Z)`.
    pub fn full_day(day: chrono::NaiveDate) -> Result<Self> {
        DateWindow {
            start: day,
            end: day,
        }
        .try_into()
    }

    /// Split into contiguous pieces of the widest ladder step shorter than this interval,
    /// aligned to `start`. Empty when the interval is already one minute or shorter.
    pub fn split(self) -> Vec<Self> {
        let length = (self.end - self.start).num_seconds();
        let Some(step) = SPLIT_STEPS_SECONDS.into_iter().find(|s| *s < length) else {
            return Vec::new();
        };
        let mut pieces = Vec::new();
        let mut from = self.start;
        while from < self.end {
            let to = (from + chrono::Duration::seconds(step)).min(self.end);
            pieces.push(Self {
                start: from,
                end: to,
            });
            from = to;
        }
        pieces
    }

    /// `[start, end)` formatted like a cursor of `format`.
    fn bounds(self, format: CursorFormat) -> Result<(String, String)> {
        let (start, end) = (self.start, self.end);
        Ok(match format {
            CursorFormat::EpochSeconds => {
                (start.timestamp().to_string(), end.timestamp().to_string())
            }
            CursorFormat::EpochMillis => (
                start.timestamp_millis().to_string(),
                end.timestamp_millis().to_string(),
            ),
            CursorFormat::Iso8601 => (
                start.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                end.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            ),
            CursorFormat::String => return Err(OPAQUE_CURSOR),
        })
    }
}

const OPAQUE_CURSOR: RestError =
    RestError::Invalid("backfill windows need a timestamp or epoch cursor, not an opaque string");

#[derive(Clone, Copy, Debug)]
pub struct ExecutionOptions {
    pub allow_loopback_http: bool,
    pub max_response_bytes: usize,
    pub request_timeout_ms: u64,
    pub max_async_download_bytes: usize,
    pub max_retries: u32,
    pub max_retry_wait_ms: u64,
    /// Persist replay-safe streams at this page interval, retaining the last completed cursor.
    pub checkpoint_every_pages: Option<u32>,
    /// Load only incremental streams (and their child streams) inside this window.
    /// The live cursor never moves: the highest loaded cursor is held until
    /// [`RestSourceExecutor::promote_backfill_cursors`] runs after the last chunk.
    pub backfill_window: Option<DateWindow>,
    /// A sub-day backfill interval; takes precedence over `backfill_window`.
    pub backfill_interval: Option<BackfillInterval>,
    /// Mark the receipt [`LoadOutcome::Preview`] whatever the truncation state.
    pub preview: bool,
    /// The Shopify webhook signing key, when known. Customers erased before the salted
    /// registry existed survive only as keyed receipts in [`LEGACY_ERASURE_LOG`]; with
    /// this key a load recognizes them, drops or scrubs their records, and records their
    /// salted digest so later loads no longer need it.
    pub legacy_erasure_key: Option<LegacyErasureKey>,
}

impl ExecutionOptions {
    /// The backfill interval in effect, if any.
    pub fn effective_backfill(&self) -> Result<Option<BackfillInterval>> {
        match (self.backfill_interval, self.backfill_window) {
            (Some(interval), _) => Ok(Some(interval)),
            (None, Some(window)) => {
                if window.start > window.end {
                    return Err(RestError::Invalid("backfill window start after end"));
                }
                Ok(Some(window.try_into()?))
            }
            (None, None) => Ok(None),
        }
    }
}

impl Default for ExecutionOptions {
    fn default() -> Self {
        Self {
            allow_loopback_http: false,
            max_response_bytes: MAX_RESPONSE_BYTES,
            request_timeout_ms: 30_000,
            max_async_download_bytes: DEFAULT_MAX_ASYNC_DOWNLOAD_BYTES,
            max_retries: 4,
            max_retry_wait_ms: 60_000,
            checkpoint_every_pages: None,
            backfill_window: None,
            backfill_interval: None,
            preview: false,
            legacy_erasure_key: None,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct RestSyncReceipt {
    pub schema: &'static str,
    pub source_name: String,
    pub dataset_name: String,
    pub rows_loaded: u64,
    pub bytes_written: u64,
    pub requests_made: u64,
    pub pages_fetched: u64,
    pub wall_ms: u64,
    pub streams: Vec<StreamSyncReceipt>,
    pub compat_views_applied: usize,
    /// `complete` only when no stream stopped at a cap; `preview` when requested.
    pub outcome: LoadOutcome,
}

#[derive(Debug, Default, Serialize)]
pub struct StreamSyncReceipt {
    pub stream_name: String,
    pub rows_loaded: u64,
    pub bytes_written: u64,
    pub requests_made: u64,
    pub pages_fetched: u64,
    pub truncated: bool,
    /// The report days this run replaced. Present only for a `replace_window` stream.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replace_window_applied: Option<ReplaceWindowReceipt>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// The half-open local report days `[window_start, window_end)` a `replace_window` stream
/// replaced, and the time zone they were computed in.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReplaceWindowReceipt {
    /// The configured IANA time zone, or `UTC` when none is configured.
    pub effective_timezone: String,
    #[serde(serialize_with = "display")]
    pub window_start: chrono::NaiveDate,
    #[serde(serialize_with = "display")]
    pub window_end: chrono::NaiveDate,
    pub include_today: bool,
    /// The single time zone in `<dataset>.accounts.time_zone`, when that column exists
    /// and names exactly one zone.
    pub discovered_account_timezone: Option<String>,
    /// The account's days differ from the replaced days: the discovered zone keeps other
    /// UTC offsets than the effective zone, or the accounts name several zones.
    pub timezone_mismatch: bool,
}

fn display<S: serde::Serializer>(
    date: &chrono::NaiveDate,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.collect_str(date)
}

/// Whether two zones keep the same UTC offset for every hour of the 400 days around `now`.
fn same_offsets(a: &str, b: &str, now: chrono::DateTime<chrono::Utc>) -> bool {
    use chrono::{Offset, TimeZone};
    let (Ok(a), Ok(b)) = (
        archway_data_core::parse_iana_timezone(a),
        archway_data_core::parse_iana_timezone(b),
    ) else {
        return false;
    };
    (-400 * 24..=400 * 24).all(|hour| {
        let at = (now + chrono::Duration::hours(hour)).naive_utc();
        a.offset_from_utc_datetime(&at).fix() == b.offset_from_utc_datetime(&at).fix()
    })
}

impl ReplaceWindowReceipt {
    /// The window `stream` replaces as of `now`, before any account time zone is
    /// discovered. `None` when the stream has no `replace_window`.
    pub fn at(stream: &RestStreamSpec, now: chrono::DateTime<chrono::Utc>) -> Result<Option<Self>> {
        let Some(window) = &stream.replace_window else {
            return Ok(None);
        };
        let (window_start, window_end) = stream.window_dates(window, now)?;
        // A `{{var.timezone}}` window is bound through a query entry no request sends.
        let sent = stream.request_query();
        let effective_timezone = stream
            .query_params
            .iter()
            .find(|(key, _)| !sent.contains_key(*key))
            .map(|(_, zone)| zone.clone())
            .or_else(|| window.timezone.clone())
            .unwrap_or_else(|| "UTC".into());
        Ok(Some(Self {
            effective_timezone,
            window_start,
            window_end,
            include_today: window.include_today,
            discovered_account_timezone: None,
            timezone_mismatch: false,
        }))
    }

    /// Compare against the distinct time zones the dataset's `accounts` table holds and
    /// return the warning for a mismatch.
    fn check_accounts(
        &mut self,
        zones: Vec<String>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Option<String> {
        let effective = &self.effective_timezone;
        match <[String; 1]>::try_from(zones) {
            Ok([account]) => {
                self.timezone_mismatch = !same_offsets(effective, &account, now);
                let warning = self.timezone_mismatch.then(|| {
                    format!(
                        "replace_window uses {effective} calendar days but accounts.time_zone \
                         is {account}; set the replace_window timezone to {account} so the \
                         replaced days match the account's report days"
                    )
                });
                self.discovered_account_timezone = Some(account);
                warning
            }
            Err(zones) if zones.is_empty() => None,
            Err(_) => {
                self.timezone_mismatch = true;
                Some(format!(
                    "replace_window uses {effective} calendar days but accounts.time_zone \
                     lists several time zones; sync each account with its own replace_window \
                     timezone"
                ))
            }
        }
    }
}

#[derive(Debug, Serialize)]
pub struct RestProbeReport {
    pub schema: &'static str,
    pub source_name: String,
    pub records_found: u64,
    pub requests_made: u64,
}

pub struct RestSourceExecutor;

#[derive(Default)]
struct Parents {
    keys: Vec<Value>,
    /// `keys[..queued]` are already in the child's durable worklist.
    queued: usize,
    /// Keys already queued, plus worklist keys completed by an earlier run (skipped).
    seen: HashSet<Value>,
    truncated: bool,
    /// Some parents were skipped because an earlier run completed them.
    resumed: bool,
    /// Set for a `replace_by_parent` child, whose keys take one canonical spelling so
    /// `1` and `"1"` are one parent, one `_archway_pk` and one delete predicate.
    canonical: Option<ColumnType>,
}

impl Parents {
    fn collect(&mut self, spec: &ParentStreamSpec, rows: &[Value]) -> Result<()> {
        for row in rows {
            let key = field(row, &spec.parent_key, true)
                .filter(|v| {
                    v.is_number() || v.is_boolean() || v.as_str().is_some_and(|s| !s.is_empty())
                })
                .ok_or(RestError::Response("missing or invalid parent key"))?;
            let key = match self.canonical {
                Some(ty) => loader::canonical_parent_value(ty, key)?,
                None => key.clone(),
            };
            if self.seen.contains(&key) {
                continue;
            }
            // Keep validating the rest of the page: a full set must still refuse `"01"`.
            if spec.max_parents.is_some_and(|max| self.keys.len() >= max) {
                self.truncated = true;
                continue;
            }
            self.seen.insert(key.clone());
            self.keys.push(key);
        }
        Ok(())
    }
}

/// Set `name` to the parent `key` on every child. A `replace_by_parent` child may already
/// carry the key in another spelling (`1` for `"1"`); it is canonicalized and stored the
/// same way, while a different or non-canonical value (`2`, `"01"`) is a collision.
fn inject(
    records: &mut [Value],
    name: &str,
    key: &Value,
    canonical: Option<ColumnType>,
) -> Result<()> {
    const COLLISION: RestError = RestError::Response("parent field collision");
    for row in records {
        let fields = row
            .as_object_mut()
            .ok_or(RestError::Response("expected record object"))?;
        if let Some((column, value)) = fields
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
        {
            if column != name {
                return Err(COLLISION);
            }
            if let Some(ty) = canonical {
                *value = loader::canonical_parent_value(ty, value).map_err(|_| COLLISION)?;
            }
            if value != key {
                return Err(COLLISION);
            }
        } else {
            fields.insert(name.to_owned(), key.clone());
        }
    }
    Ok(())
}

// Older sources use serialized numbers in primary keys and keyless insert-only
// records. Preserve their spelling across upgrades, including fractional keys.
fn legacy_numbers(value: &mut Value) -> Result<()> {
    match value {
        Value::Number(n) if n.as_str() == "-0" || (!n.is_i64() && !n.is_u64()) => {
            let number = serde_json::from_str::<f64>(n.as_str())
                .ok()
                .and_then(serde_json::Number::from_f64)
                .ok_or(RestError::Response("invalid JSON number"))?;
            *n = number;
        }
        Value::Object(fields) => fields.values_mut().try_for_each(legacy_numbers)?,
        Value::Array(items) => items.iter_mut().try_for_each(legacy_numbers)?,
        _ => (),
    }
    Ok(())
}

// All requests for one stream share a single record budget and high-water mark. The
// page cap applies to each request chain: once for a root stream, once per parent for a
// fan-out child.
struct Window<'a> {
    stream: &'a RestStreamSpec,
    remaining: u64,
    pages: u64,
    maximum: Option<Cursor>,
    high: Option<String>,
    /// Backfill windows keep only records with `floor <= cursor < ceiling`.
    floor: Option<Cursor>,
    ceiling: Option<Cursor>,
}

impl<'a> Window<'a> {
    fn new(
        stream: &'a RestStreamSpec,
        saved: Option<&str>,
        bounds: Option<(&str, &str)>,
    ) -> Result<Self> {
        let parse = |raw: Option<&str>| match (&stream.incremental, raw) {
            (Some(inc), Some(raw)) => inc.parse(raw).map(Some),
            _ => Ok(None),
        };
        Ok(Self {
            stream,
            remaining: stream.max_records.unwrap_or(u64::MAX),
            pages: 0,
            maximum: parse(saved)?,
            high: None,
            floor: parse(bounds.map(|b| b.0))?,
            ceiling: parse(bounds.map(|b| b.1))?,
        })
    }

    fn exhausted(&self) -> bool {
        self.remaining == 0
    }

    fn accept(&mut self, rows: &mut Vec<Value>, parent: Option<&Value>, v2: bool) -> Result<bool> {
        if let (Some(inc), Some(floor), Some(ceiling)) =
            (&self.stream.incremental, &self.floor, &self.ceiling)
        {
            let mut kept = Vec::with_capacity(rows.len());
            for row in rows.drain(..) {
                let raw = field(&row, &inc.cursor_field, v2)
                    .and_then(scalar)
                    .ok_or(RestError::Response("missing incremental cursor"))?;
                let value = inc.parse(&raw)?;
                if *floor <= value && value < *ceiling {
                    kept.push(row);
                }
            }
            *rows = kept;
        }
        let sliced = rows.len() as u64 > self.remaining;
        if sliced {
            rows.truncate(self.remaining as usize);
        }
        self.remaining -= rows.len() as u64;
        let inject_field = self
            .stream
            .parent_stream
            .as_ref()
            .and_then(|p| p.inject_field.as_deref());
        if let (Some(key), Some(name)) = (parent, inject_field) {
            let canonical = self.stream.replaced_parent_key().map(|(_, ty)| ty);
            inject(rows, name, key, canonical)?;
        }
        if let Some(inc) = &self.stream.incremental {
            for row in rows {
                let raw = field(row, &inc.cursor_field, v2)
                    .and_then(scalar)
                    .ok_or(RestError::Response("missing incremental cursor"))?;
                let value = inc.parse(&raw)?;
                if self.maximum.as_ref().is_none_or(|old| *old < value) {
                    self.maximum = Some(value);
                    self.high = Some(raw);
                }
            }
        }
        Ok(sliced)
    }
}

// The HTTP session borrows credentials and stream definitions for its lifetime.
struct ResolvedSource {
    spec: RestSourceSpec,
    secrets: BTreeMap<String, String>,
}

impl ResolvedSource {
    fn new(
        spec: &RestSourceSpec,
        env: &BTreeMap<String, String>,
        options: ExecutionOptions,
    ) -> Result<Self> {
        spec.validate_for(options.allow_loopback_http)?;
        let resolved = crate::vars::resolve(spec, Some(env))?;
        resolved.validate_resolved(options.allow_loopback_http)?;
        Ok(Self {
            spec: resolved,
            secrets: crate::vars::secret_env(spec, env)?,
        })
    }
}

struct Session<'a> {
    spec: &'a RestSourceSpec,
    auth: AuthResolver<'a>,
    http: Transport,
    parents: BTreeMap<&'a str, Parents>,
    /// Durable worklists read at the start of the run: completed and pending keys.
    worklists: BTreeMap<String, (HashSet<Value>, Vec<Value>)>,
    checkpoint_every_pages: Option<u32>,
    backfill_window: Option<BackfillInterval>,
    request_timeout: std::time::Duration,
}

impl<'a> Session<'a> {
    fn new(source: &'a ResolvedSource, options: ExecutionOptions) -> Result<Self> {
        Ok(Self {
            spec: &source.spec,
            auth: AuthResolver::new(&source.spec.auth, &source.secrets)?,
            checkpoint_every_pages: options.checkpoint_every_pages.filter(|n| *n > 0),
            backfill_window: options.effective_backfill()?,
            request_timeout: std::time::Duration::from_millis(options.request_timeout_ms),
            http: Transport::new(options)?,
            parents: BTreeMap::new(),
            worklists: BTreeMap::new(),
        })
    }

    async fn fetch(
        &mut self,
        stream: &RestStreamSpec,
        page: &mut Page,
        first: bool,
        emit: impl AsyncFnMut(Vec<Value>) -> Result<()>,
    ) -> Result<Reply> {
        let headers = self
            .spec
            .default_headers
            .iter()
            .chain(&stream.headers)
            .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
            .collect();
        if let Some(spec) = &stream.async_job {
            return crate::job::Job {
                stream,
                spec,
                headers: &headers,
                base: &self.spec.base_url,
                request_timeout: self.request_timeout,
            }
            .run(&mut self.http, &mut self.auth, page, first, emit)
            .await;
        }
        let (headers, mut json) = self
            .http
            .request(
                &mut self.auth,
                stream.method,
                page.url.clone(),
                &headers,
                page.body.as_ref(),
            )
            .await?;
        if stream.projection.is_some()
            && let Some(obj) = json.as_object_mut()
        {
            // Intercom returns one object per conversation detail request.
            if stream.parent_stream.is_some() && stream.records_path.is_empty() {
                json = Value::Array(vec![json]);
            } else if (stream.records_path == "rows"
                && obj.contains_key("dimensionHeaders")
                && obj.get("rowCount").is_none_or(|n| n == 0))
                || (stream.records_path == "results" && obj.contains_key("fieldMask"))
            {
                // Empty Google reports can omit a repeated field entirely.
                obj.entry(&stream.records_path)
                    .or_insert_with(|| Value::Array(vec![]));
            }
        }
        Reply::extract(
            headers,
            json,
            &stream.records_path,
            self.spec.schema == SOURCE_SCHEMA_V2,
        )
    }

    async fn stream(
        &mut self,
        stream: &RestStreamSpec,
        saved: Option<String>,
        tx: mpsc::Sender<Batch>,
    ) -> Result<(u64, bool, Option<String>, bool)> {
        let (start, end) = match (self.backfill_window, &stream.incremental) {
            (Some(range), Some(inc)) => {
                let (start, end) = range.bounds(inc.cursor_format)?;
                (Some(start), Some(end))
            }
            (_, inc) => (
                inc.as_ref()
                    .map(|i| i.resume(saved.as_deref()))
                    .transpose()?
                    .flatten(),
                None,
            ),
        };
        let bounds = Bounds {
            start: start.as_deref(),
            end: end.as_deref(),
        };
        // Offset and list pagination must see the unfiltered page.
        let windowed = end.is_some();
        let mut window = Window::new(
            stream,
            saved.as_deref(),
            start.as_deref().zip(end.as_deref()),
        )?;
        let base = &self.spec.base_url;
        let mut outputs: Vec<_> = self
            .spec
            .streams
            .iter()
            .filter_map(|child| {
                let parent = child.parent_stream.as_ref()?;
                if parent.stream != stream.name {
                    return None;
                }
                let mut output = Parents {
                    canonical: child.replaced_parent_key().map(|(_, ty)| ty),
                    ..Parents::default()
                };
                // Resume a durable worklist: skip completed parents, revisit pending ones.
                let (done, pending) = self.worklists.remove(&child.name).unwrap_or_default();
                output.resumed = !done.is_empty();
                output.seen = done;
                for key in pending {
                    if output.seen.insert(key.clone()) {
                        output.keys.push(key);
                    }
                }
                output.queued = output.keys.len();
                Some((child.name.as_str(), parent, output))
            })
            .collect();
        let inputs = self
            .parents
            .remove(stream.name.as_str())
            .unwrap_or_default();
        let mut truncated = inputs.truncated;
        // A narrower backfill window reloads these children, so skip the wasted fan-out.
        let skip_children = truncated && self.backfill_window.is_some();
        let worklist = uses_worklist(stream);
        if worklist && !skip_children && !inputs.keys.is_empty() {
            tx.send(Batch::Pending(inputs.keys.clone()))
                .await
                .map_err(|_| RestError::Database)?;
        }
        let legacy = stream.column_types.is_empty()
            && stream
                .child_tables
                .iter()
                .all(|c| c.column_types.is_empty());
        // A regular stream has one request sequence. An empty parent has none.
        let parents = inputs
            .keys
            .iter()
            .filter(|_| !skip_children)
            .map(Some)
            .chain(stream.parent_stream.is_none().then_some(None));
        'parents: for parent in parents {
            if window.exhausted() {
                truncated = true;
                break;
            }
            let mut page = Page::new(base, stream, bounds, 0, None, parent)?;
            let mut finished = false;
            for index in 1..=stream.max_pages {
                // One async download is one page, even if it emits many batches.
                let v2 = self.spec.schema == SOURCE_SCHEMA_V2;
                let mut accept = |rows: &mut Vec<Value>| -> Result<bool> {
                    if legacy {
                        rows.iter_mut().try_for_each(legacy_numbers)?;
                    }
                    let sliced = window.accept(rows, parent, v2)?;
                    for (_, spec, output) in &mut outputs {
                        output.collect(spec, rows)?;
                    }
                    Ok(sliced)
                };
                let mut sliced = false;
                let mut reply = self
                    .fetch(stream, &mut page, index == 1, async |mut rows| {
                        sliced |= accept(&mut rows)?;
                        tx.send(Batch::Page(rows))
                            .await
                            .map_err(|_| RestError::Database)
                    })
                    .await?;
                let unfiltered = if windowed {
                    Some(page.next(base, stream, bounds, index, &reply, parent)?)
                } else {
                    None
                };
                sliced |= accept(&mut reply.records)? || reply.truncated;
                window.pages += 1;
                let next = match unfiltered {
                    _ if sliced => None,
                    Some(next) => next,
                    None => page.next(base, stream, bounds, index, &reply, parent)?,
                };
                tx.send(Batch::Page(reply.records))
                    .await
                    .map_err(|_| RestError::Database)?;
                if matches!(
                    stream.write_disposition,
                    WriteDisposition::Merge | WriteDisposition::InsertOnly
                ) && self
                    .checkpoint_every_pages
                    .is_some_and(|n| window.pages.is_multiple_of(n.into()))
                {
                    tx.send(Batch::Checkpoint)
                        .await
                        .map_err(|_| RestError::Database)?;
                }
                let capped = window.exhausted() || index == stream.max_pages;
                if sliced || (next.is_some() && capped) {
                    truncated = true;
                    break 'parents;
                }
                let Some(next) = next else {
                    finished = true;
                    break;
                };
                page = next;
            }
            // A descendant that reached `max_parents` dropped keys only in memory. This
            // parent, and every later one, stays pending in the durable worklist, so a
            // resumed run revisits them and rediscovers the overflow.
            let overflowed = outputs.iter().any(|(_, _, output)| output.truncated);
            if let (true, true, false, Some(key)) = (worklist, finished, overflowed, parent) {
                // Descendant keys from this parent's rows commit with its completion, so a
                // resumed run still visits the children of parents it skips.
                for (child, _, output) in &mut outputs {
                    if output.keys.len() > output.queued {
                        let keys = output.keys[output.queued..].to_vec();
                        output.queued = output.keys.len();
                        tx.send(Batch::Queue {
                            stream: (*child).to_owned(),
                            keys,
                        })
                        .await
                        .map_err(|_| RestError::Database)?;
                    }
                }
                tx.send(Batch::ParentDone(key.clone()))
                    .await
                    .map_err(|_| RestError::Database)?;
            }
        }
        let overflowed = outputs.iter().any(|(_, _, output)| output.truncated);
        for (child, _, mut output) in outputs {
            output.truncated |= truncated;
            self.parents.insert(child, output);
        }
        if worklist && !truncated && !overflowed {
            tx.send(Batch::Drained)
                .await
                .map_err(|_| RestError::Database)?;
        }
        // The live cursor is held until every stream in the run finishes untruncated. A
        // resumed worklist skipped parents fetched by an earlier run from the old cursor,
        // so this run's high-water mark does not cover them: keep the old cursor.
        let candidate = if truncated || inputs.resumed {
            None
        } else {
            window.high
        };
        tx.send(Batch::Commit(saved))
            .await
            .map_err(|_| RestError::Database)?;
        Ok((window.pages, truncated, candidate, inputs.resumed))
    }
}

impl RestSourceExecutor {
    pub async fn probe(
        spec: &RestSourceSpec,
        env: &BTreeMap<String, String>,
        options: ExecutionOptions,
    ) -> Result<RestProbeReport> {
        let source = ResolvedSource::new(spec, env, options)?;
        let spec = &source.spec;
        let mut session = Session::new(&source, options)?;
        let probe = spec.probe.as_ref().map(|p| RestStreamSpec {
            path: p.path.clone(),
            method: p.method,
            query_params: p.query_params.clone(),
            body: p.body.clone(),
            records_path: p.records_path.clone(),
            ..Default::default()
        });
        let stream = probe.as_ref().unwrap_or(&spec.streams[0]);
        let initial = stream
            .incremental
            .as_ref()
            .and_then(|i| i.initial_value.as_deref());
        let bounds = Bounds {
            start: initial,
            end: None,
        };
        let mut page = Page::new(&spec.base_url, stream, bounds, 0, None, None)?;
        let mut records_found = 0;
        let reply = session
            .fetch(stream, &mut page, true, async |rows| {
                records_found += rows.len() as u64;
                Ok(())
            })
            .await?;
        Ok(RestProbeReport {
            schema: "archway.rest-probe/1",
            source_name: session.auth.scrub(&spec.name),
            records_found: records_found + reply.records.len() as u64,
            requests_made: session.http.requests_made,
        })
    }

    pub async fn sync(
        spec: &RestSourceSpec,
        env: &BTreeMap<String, String>,
        db_path: &Path,
        dataset_name: &str,
        options: ExecutionOptions,
    ) -> Result<RestSyncReceipt> {
        let start = Instant::now();
        identifier(dataset_name)?;
        // Refuse an unsafe backfill before resolving credentials or sending any request.
        let backfill_window = options.effective_backfill()?;
        if backfill_window.is_some() {
            Self::validate_backfill_spec(spec)?;
        }
        let source = ResolvedSource::new(spec, env, options)?;
        let spec = &source.spec;
        let mut session = Session::new(&source, options)?;
        let path = db_path.to_owned();
        let dataset = dataset_name.to_owned();
        // Every child reads its durable keys: its own worklist, plus keys an ancestor
        // queued from parents it completed in an earlier, interrupted run.
        let children: Vec<String> = spec
            .streams
            .iter()
            .filter(|s| s.parent_stream.is_some())
            .map(|s| s.name.clone())
            .collect();
        let (mut db, worklists) = tokio::task::spawn_blocking(move || {
            let db = loader::open(&path, &dataset)?;
            let mut worklists = BTreeMap::new();
            for name in children {
                let list = loader::worklist(&db, &dataset, &name)?;
                worklists.insert(name, list);
            }
            Ok::<_, RestError>((db, worklists))
        })
        .await
        .map_err(|_| RestError::Database)??;
        session.worklists = worklists;
        let mut streams = Vec::new();
        let selected = selected_streams(spec, backfill_window)?;
        let mut deferred = BTreeMap::new();
        let mut any_resumed = false;
        for &stream in &selected {
            let requests = session.http.requests_made;
            let (tx, rx) = mpsc::channel(1);
            let (resume, cursor) = oneshot::channel();
            let target = stream.clone();
            let v2 = spec.schema == SOURCE_SCHEMA_V2;
            let dataset = dataset_name.to_owned();
            let legacy = options.legacy_erasure_key;
            let writer = tokio::task::spawn_blocking(move || {
                let saved = loader::cursor(&db, &dataset, &target.name)?;
                resume.send(saved).map_err(|_| RestError::Database)?;
                let (rows, bytes, started_at) =
                    loader::load(&mut db, &dataset, &target, rx, v2, legacy)?;
                let mut window = ReplaceWindowReceipt::at(&target, started_at)?;
                let warning = match &mut window {
                    Some(window) => window
                        .check_accounts(loader::account_time_zones(&db, &dataset)?, started_at),
                    None => None,
                };
                Ok::<_, RestError>((db, (rows, bytes), window, warning))
            });
            let saved = cursor.await.map_err(|_| RestError::Database)?;
            let result = session.stream(stream, saved, tx).await;
            let loaded = writer.await.map_err(|_| RestError::Database)?;
            let (pages_fetched, truncated, candidate, resumed) = match result {
                Err(RestError::Database) => {
                    return Err(loaded.err().unwrap_or(RestError::Database));
                }
                other => other?,
            };
            let (conn, (rows_loaded, bytes_written), replace_window, warning) = loaded?;
            db = conn;
            any_resumed |= resumed;
            if let Some(cursor) = candidate {
                deferred.insert(stream.name.clone(), cursor);
            }
            streams.push(StreamSyncReceipt {
                stream_name: stream.name.clone(),
                rows_loaded,
                bytes_written,
                pages_fetched,
                truncated,
                requests_made: session.http.requests_made - requests,
                replace_window_applied: replace_window,
                warnings: warning.into_iter().collect(),
            });
        }
        // A truncated stream leaves a gap (and its ancestors must replay their keys), so no
        // cursor advances unless every stream in the run completed.
        let complete = !streams.iter().any(|s| s.truncated);
        // A resumed fan-out skipped parents an earlier run fetched from the old cursor, so
        // a parent updated since then was not revisited: no ancestor cursor may move past it.
        if !complete || any_resumed {
            deferred.clear();
        }
        let outcome = match (options.preview, complete) {
            (true, _) => LoadOutcome::Preview,
            (false, true) => LoadOutcome::Complete,
            (false, false) => LoadOutcome::Incomplete,
        };
        let keep: Vec<String> = source
            .spec
            .streams
            .iter()
            .filter(|s| uses_worklist(s))
            .map(|s| s.name.clone())
            .collect();
        for stream in &mut streams {
            stream.stream_name = session.auth.scrub(&stream.stream_name)
        }
        let source_name = session.auth.scrub(&spec.name);
        let receipt_dataset = session.auth.scrub(dataset_name);
        let requests_made = session.http.requests_made;
        drop(session);
        let dataset = dataset_name.to_owned();
        let backfill = backfill_window.is_some();
        let compat_views_applied = tokio::task::spawn_blocking(move || {
            let tx = db.transaction()?;
            if complete {
                let keep: Vec<&str> = keep.iter().map(String::as_str).collect();
                loader::prune_worklists(&tx, &dataset, &keep)?;
            }
            for (name, cursor) in deferred {
                if backfill {
                    let stream = source.spec.streams.iter().find(|s| s.name == name);
                    let inc = stream.and_then(|s| s.incremental.as_ref());
                    hold_backfill_cursor(&tx, &dataset, inc, &name, &cursor)?;
                } else {
                    loader::set_cursor(&tx, &dataset, &name, &cursor)?;
                }
            }
            // A backfill window loads a subset of streams, so views over the others could
            // reference tables that do not exist yet. The next regular sync installs them.
            let count = if backfill {
                0
            } else {
                apply_compat_views(&tx, &source.spec, dataset)?
            };
            tx.commit()?;
            db.execute_batch("CHECKPOINT;")?;
            db.close().map_err(|_| RestError::Database)?;
            Ok::<_, RestError>(count)
        })
        .await
        .map_err(|_| RestError::Database)??;
        Ok(RestSyncReceipt {
            schema: "archway.rest-sync/1",
            source_name,
            dataset_name: receipt_dataset,
            rows_loaded: streams.iter().map(|s| s.rows_loaded).sum(),
            bytes_written: streams.iter().map(|s| s.bytes_written).sum(),
            requests_made,
            pages_fetched: streams.iter().map(|s| s.pages_fetched).sum(),
            wall_ms: start.elapsed().as_millis() as u64,
            streams,
            compat_views_applied,
            outcome,
        })
    }

    /// Unfinished durable worklist parents left in `db_path` by an interrupted or
    /// truncated run. Checkpoints the database; a missing file holds none.
    pub fn pending_parent_count(db_path: &Path, dataset_name: &str) -> Result<u64> {
        identifier(dataset_name)?;
        loader::pending_parent_count(db_path, dataset_name)
    }

    /// Whether `db_path` holds any durable fan-out progress: a worklist row of any stream,
    /// completed or pending. A parent cap can leave every queued parent completed while
    /// more were never queued, so zero pending parents does not mean drained; only a run
    /// that completes drops the worklist. Checkpoints the database; a missing file holds
    /// none.
    pub fn has_resume_progress(db_path: &Path, dataset_name: &str) -> Result<bool> {
        identifier(dataset_name)?;
        loader::has_worklist_rows(db_path, dataset_name)
    }

    /// Delete every held `backfill:<stream>` cursor without promoting it, for example when
    /// the account or spec the backfill ran under changed. Checkpoints and closes the
    /// database. Returns the number of held cursors removed; a missing file holds none.
    pub fn clear_held_backfill_cursors(db_path: &Path, dataset_name: &str) -> Result<usize> {
        identifier(dataset_name)?;
        if !db_path.is_file() {
            return Ok(0);
        }
        let db = loader::open(db_path, dataset_name)?;
        let removed = db.execute(
            &format!(
                "DELETE FROM {} WHERE starts_with(stream_name, ?)",
                state_table(&db, dataset_name)?
            ),
            [BACKFILL_STATE_PREFIX],
        )?;
        db.execute_batch("CHECKPOINT;")?;
        db.close().map_err(|_| RestError::Database)?;
        Ok(removed)
    }
}

/// Reserved `_archway_rest_state` rows holding a database's own provenance
/// (`meta:account_id`, `meta:spec_sha256`). Stream names are identifiers, so the prefix
/// never collides with a stream, and the state table is excluded from exports and schema
/// drift.
pub const SYNC_META_PREFIX: &str = "meta:";

impl RestSourceExecutor {
    /// The provenance value `key` (`account_id`, `spec_sha256`) a database records about
    /// itself. Read-only: never writes or checkpoints `db_path`; a missing database,
    /// table or row records nothing.
    pub fn recorded_meta(db_path: &Path, dataset_name: &str, key: &str) -> Result<Option<String>> {
        identifier(dataset_name)?;
        loader::state_value(db_path, dataset_name, &format!("{SYNC_META_PREFIX}{key}"))
    }

    /// Record provenance values (`(key, value)`) inside the database, then checkpoint
    /// and close it.
    pub fn stamp_meta(db_path: &Path, dataset_name: &str, entries: &[(&str, &str)]) -> Result<()> {
        identifier(dataset_name)?;
        let keys: Vec<String> = entries
            .iter()
            .map(|(k, _)| format!("{SYNC_META_PREFIX}{k}"))
            .collect();
        let rows: Vec<(&str, &str)> = keys
            .iter()
            .zip(entries)
            .map(|(k, (_, v))| (k.as_str(), *v))
            .collect();
        loader::set_state_values(db_path, dataset_name, &rows)
    }

    /// Merge every committed WAL frame of an existing database into its main file and
    /// close it, so the file alone holds all of its committed data. Creates nothing.
    pub fn checkpoint(db_path: &Path) -> Result<()> {
        loader::force_checkpoint(db_path)
    }

    /// Create an empty database at `fresh` for `dataset_name` that keeps only the erasure
    /// registry of `source` (salted digests and legacy receipts, never raw IDs), so a
    /// database rebuilt for another account starts without any business row or cursor
    /// yet never forgets an erasure. `source` is opened read-only.
    pub fn seed_fresh(source: &Path, fresh: &Path, dataset_name: &str) -> Result<()> {
        identifier(dataset_name)?;
        loader::seed_fresh(source, fresh, dataset_name)
    }
}

/// Fan-out children that keep a durable worklist and commit every
/// [`loader::WORKLIST_COMMIT_EVERY`] parents. Only `merge` and `insert_only` writes are
/// safe to commit part-way: `merge` replaces by key (and a `replace_by_parent` child
/// replaces each completed parent's children atomically), `insert_only` skips existing
/// rows. A `replace` child deletes the whole table on every commit and a report window
/// replaces as a whole, so both must load in one transaction.
fn uses_worklist(stream: &RestStreamSpec) -> bool {
    stream.parent_stream.is_some()
        && stream.replace_window.is_none()
        && matches!(
            stream.write_disposition,
            WriteDisposition::Merge | WriteDisposition::InsertOnly
        )
}

impl RestSourceExecutor {
    /// Refuse a spec whose streams cannot be backfilled by date window, without reading
    /// credentials or touching any database: a non-idempotent write disposition, an opaque
    /// string cursor, or a child stream with its own incremental cursor.
    pub fn validate_backfill_spec(spec: &RestSourceSpec) -> Result<()> {
        backfill_streams(spec).map(drop)
    }

    /// Call once completed backfill chunks cover every day up to `covered_through`
    /// (inclusive, UTC) without a gap. Each incremental stream's live cursor becomes
    /// `max(live, highest backfill cursor)` and every held `backfill:*` cursor is cleared,
    /// in one transaction. Returns the number of streams whose cursor moved.
    ///
    /// A held cursor at or after `covered_through + 1 day 00:00:00Z` came from a chunk the
    /// ledger no longer counts (for example one that committed to DuckDB, then failed and
    /// was pruned when the range shrank). Promoting it would skip the days in between, so
    /// the call refuses with [`RestError::CoverageGap`] and changes nothing. Every held row
    /// is checked, including rows for streams since removed from the spec or no longer
    /// incremental, by the format its tag declares. An untagged integer outside the spec
    /// must lie before the bound as both epoch seconds and epoch milliseconds; an
    /// unparseable held cursor also refuses. A held cursor whose tag no longer matches its
    /// stream's format is checked, then cleared without promotion.
    pub fn promote_backfill_cursors(
        spec: &RestSourceSpec,
        db_path: &Path,
        dataset_name: &str,
        covered_through: chrono::NaiveDate,
    ) -> Result<usize> {
        identifier(dataset_name)?;
        let coverage = DateWindow {
            start: covered_through,
            end: covered_through,
        };
        let mut db = loader::open(db_path, dataset_name)?;
        let tx = db.transaction()?;
        let state = state_table(&tx, dataset_name)?;
        let held: Vec<(String, Option<String>)> = {
            let mut stmt = tx.prepare(&format!(
                "SELECT stream_name, cursor_value FROM {state} \
                 WHERE starts_with(stream_name, ?) ORDER BY stream_name"
            ))?;
            stmt.query_map([BACKFILL_STATE_PREFIX], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<std::result::Result<_, _>>()?
        };
        let bound = covered_through
            .succ_opt()
            .ok_or(RestError::Invalid("backfill window end out of range"))?
            .and_time(chrono::NaiveTime::MIN)
            .and_utc();
        let mut promotions = Vec::new();
        for (key, value) in &held {
            let name = &key[BACKFILL_STATE_PREFIX.len()..];
            let (tag, raw) = untag_held(value.as_deref().ok_or(RestError::CoverageGap)?);
            let inc = spec
                .streams
                .iter()
                .find(|s| s.name == name)
                .and_then(|s| s.incremental.as_ref());
            match inc {
                Some(inc) if tag.is_none_or(|format| format == inc.cursor_format) => {
                    let (_, limit) = coverage.bounds(inc.cursor_format)?;
                    let cursor = inc.parse(raw).map_err(|_| RestError::CoverageGap)?;
                    if cursor >= inc.parse(&limit)? {
                        return Err(RestError::CoverageGap);
                    }
                    promotions.push((name, inc, raw));
                }
                _ => {
                    let formats = match tag {
                        Some(format) => vec![format],
                        None if raw.parse::<i64>().is_ok() => {
                            vec![CursorFormat::EpochSeconds, CursorFormat::EpochMillis]
                        }
                        None => vec![CursorFormat::Iso8601],
                    };
                    for format in formats {
                        if held_instant(format, raw)? >= bound {
                            return Err(RestError::CoverageGap);
                        }
                    }
                }
            }
        }
        let mut promoted = 0;
        for (name, inc, held) in promotions {
            let ahead = match loader::cursor(&tx, dataset_name, name)? {
                Some(live) => inc.parse(held)? > inc.parse(&live)?,
                None => true,
            };
            if ahead {
                upsert_cursor(&tx, &state, name, held)?;
                promoted += 1;
            }
        }
        tx.execute(
            &format!("DELETE FROM {state} WHERE starts_with(stream_name, ?)"),
            [BACKFILL_STATE_PREFIX],
        )?;
        tx.commit()?;
        db.execute_batch("CHECKPOINT;")?;
        db.close().map_err(|_| RestError::Database)?;
        Ok(promoted)
    }

    /// Whether a backfill left held `backfill:<stream>` cursors that were never promoted,
    /// for example when the process stopped between the last chunk and promotion. Opens
    /// the database read-only; a missing database or state table holds nothing.
    pub fn has_held_backfill_cursors(db_path: &Path, dataset_name: &str) -> Result<bool> {
        identifier(dataset_name)?;
        if !db_path.is_file() {
            return Ok(false);
        }
        let config = duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)?
            .threads(1)?
            .enable_external_access(false)?
            .with("allow_persistent_secrets", "false")?
            .with("autoinstall_known_extensions", "false")?
            .with("autoload_known_extensions", "false")?;
        let db = duckdb::Connection::open_with_flags(db_path, config)?;
        let exists: i64 = db.query_row(
            "SELECT count(*) FROM duckdb_tables() WHERE database_name = current_database() \
             AND schema_name = ? AND table_name = '_archway_rest_state'",
            [dataset_name],
            |r| r.get(0),
        )?;
        if exists == 0 {
            return Ok(false);
        }
        let held: i64 = db.query_row(
            &format!(
                "SELECT count(*) FROM {} WHERE starts_with(stream_name, ?)",
                state_table(&db, dataset_name)?
            ),
            [BACKFILL_STATE_PREFIX],
            |r| r.get(0),
        )?;
        Ok(held > 0)
    }
}

/// The tag a held cursor of `format` carries, so its unit survives the spec that wrote it:
/// `-86400000` is a 1967 instant in seconds but 1969-12-31 in milliseconds. RFC 3339
/// timestamps describe themselves and are held raw. The live cursor is never tagged.
fn held_tag(format: CursorFormat) -> &'static str {
    match format {
        CursorFormat::EpochSeconds => "sec:",
        CursorFormat::EpochMillis => "ms:",
        CursorFormat::Iso8601 | CursorFormat::String => "",
    }
}

/// Split a held value into the epoch format its tag declares, if any, and the raw cursor.
fn untag_held(value: &str) -> (Option<CursorFormat>, &str) {
    for format in [CursorFormat::EpochSeconds, CursorFormat::EpochMillis] {
        if let Some(raw) = value.strip_prefix(held_tag(format)) {
            return (Some(format), raw);
        }
    }
    (None, value)
}

/// The UTC instant of a held cursor read strictly as `format`; anything else refuses.
fn held_instant(format: CursorFormat, raw: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    let epoch = || raw.parse::<i64>().ok();
    match format {
        CursorFormat::Iso8601 => crate::spec::parse_iso_timestamp(raw)
            .ok()
            .map(|time| time.to_utc()),
        CursorFormat::EpochSeconds => epoch().and_then(|n| chrono::DateTime::from_timestamp(n, 0)),
        CursorFormat::EpochMillis => epoch().and_then(chrono::DateTime::from_timestamp_millis),
        CursorFormat::String => None,
    }
    .ok_or(RestError::CoverageGap)
}

fn state_table(db: &duckdb::Connection, dataset: &str) -> Result<String> {
    let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    let catalog: String = db.query_row("SELECT current_database()", [], |r| r.get(0))?;
    Ok(format!(
        "{}.{}._archway_rest_state",
        quote(&catalog),
        quote(dataset)
    ))
}

/// Keep the highest cursor any backfill chunk loaded for `stream`, without touching the
/// live cursor that regular syncs resume from.
fn hold_backfill_cursor(
    db: &duckdb::Connection,
    dataset: &str,
    inc: Option<&crate::IncrementalSpec>,
    stream: &str,
    cursor: &str,
) -> Result<()> {
    let inc = inc.ok_or(RestError::Database)?;
    let key = format!("{BACKFILL_STATE_PREFIX}{stream}");
    if let Some(held) = loader::cursor(db, dataset, &key)? {
        let keep = match untag_held(&held) {
            (Some(format), raw) if format != inc.cursor_format => {
                held_instant(format, raw)? >= held_instant(inc.cursor_format, cursor)?
            }
            (_, raw) => inc.parse(raw)? >= inc.parse(cursor)?,
        };
        if keep {
            return Ok(());
        }
    }
    let tagged = format!("{}{cursor}", held_tag(inc.cursor_format));
    upsert_cursor(db, &state_table(db, dataset)?, &key, &tagged)
}

fn upsert_cursor(db: &duckdb::Connection, state: &str, stream: &str, cursor: &str) -> Result<()> {
    db.execute(
        &format!(
            "INSERT INTO {state} VALUES (?, ?, ?, NULL)
             ON CONFLICT (stream_name) DO UPDATE SET
               cursor_value = excluded.cursor_value,
               updated_at_utc = excluded.updated_at_utc"
        ),
        duckdb::params![stream, cursor, chrono::Utc::now().to_rfc3339()],
    )?;
    Ok(())
}

/// Every stream for a regular sync. A backfill window loads root incremental streams and
/// the child streams that fan out from them. The window filters only roots: each child
/// loads its parent's complete history, so a child with its own incremental cursor is
/// refused. Only `merge` and `insert_only` streams are idempotent when a chunk is retried
/// or bisected, so any other disposition is refused.
fn selected_streams(
    spec: &RestSourceSpec,
    window: Option<BackfillInterval>,
) -> Result<Vec<&RestStreamSpec>> {
    let Some(window) = window else {
        return Ok(spec.streams.iter().collect());
    };
    if window.start >= window.end {
        return Err(RestError::Invalid("backfill window start after end"));
    }
    backfill_streams(spec)
}

fn backfill_streams(spec: &RestSourceSpec) -> Result<Vec<&RestStreamSpec>> {
    let mut included = HashSet::new();
    let mut selected = Vec::new();
    for stream in &spec.streams {
        let keep = match &stream.parent_stream {
            Some(parent) => included.contains(parent.stream.as_str()),
            None => stream.incremental.is_some(),
        };
        if !keep {
            continue;
        }
        if stream.parent_stream.is_some() && stream.incremental.is_some() {
            return Err(RestError::Invalid(
                "backfill windows cannot load a child stream with its own incremental cursor: a child updated outside its parent's window would be skipped, so remove the child's incremental spec to load every selected parent's full child history",
            ));
        }
        if !matches!(
            stream.write_disposition,
            WriteDisposition::Merge | WriteDisposition::InsertOnly
        ) {
            return Err(RestError::Invalid(
                "backfill windows need merge or insert_only streams (replace, append and scd2 are not idempotent across retried chunks)",
            ));
        }
        if stream
            .incremental
            .as_ref()
            .is_some_and(|i| i.cursor_format == CursorFormat::String)
        {
            return Err(OPAQUE_CURSOR);
        }
        included.insert(stream.name.as_str());
        selected.push(stream);
    }
    if selected.is_empty() {
        return Err(RestError::Invalid("backfill needs an incremental stream"));
    }
    Ok(selected)
}

fn apply_compat_views(
    db: &duckdb::Connection,
    spec: &RestSourceSpec,
    dataset: String,
) -> Result<usize> {
    let Some(views) = spec.compat_views.as_ref().filter(|views| views.enabled) else {
        return Ok(0);
    };
    let options = CompatViewOptions {
        dialect: SqlDialect::DuckDb,
        source_schema: dataset,
        view_schema: views.view_schema(&spec.name),
        catalog: Some(db.query_row("SELECT current_database()", [], |r| r.get(0))?),
    };
    let (sql, count) = crate::erd_generator::render_source_compat_views(spec, &options)?;
    db.execute_batch(&sql)?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn replaced_parent_keys_collect_under_one_spelling() {
        let spec = ParentStreamSpec {
            stream: "products".into(),
            parent_key: "id".into(),
            placeholder: "product_id".into(),
            inject_field: Some("product_id".into()),
            max_parents: None,
        };
        let rows = [json!({"id": 1}), json!({"id": "1"}), json!({"id": 2})];
        let mut parents = Parents {
            canonical: Some(ColumnType::Bigint),
            ..Parents::default()
        };
        parents.collect(&spec, &rows).unwrap();
        assert_eq!(parents.keys, [json!("1"), json!("2")]);
        let mut records = [json!({"id": "a"})];
        inject(&mut records, "product_id", &parents.keys[0], None).unwrap();
        assert_eq!(records[0]["product_id"], "1");

        let mut padded = Parents {
            canonical: Some(ColumnType::Bigint),
            ..Parents::default()
        };
        assert!(matches!(
            padded.collect(&spec, &[json!({"id": "01"})]),
            Err(RestError::Response("non-canonical parent key"))
        ));
        let mut text = Parents {
            canonical: Some(ColumnType::Varchar),
            ..Parents::default()
        };
        assert!(text.collect(&spec, &[json!({"id": 1})]).is_err());
        // Other children keep the upstream spelling, as before.
        let mut plain = Parents::default();
        plain.collect(&spec, &rows).unwrap();
        assert_eq!(plain.keys, [json!(1), json!("1"), json!(2)]);
    }

    #[test]
    fn child_parent_key_in_another_spelling_is_stored_canonically() {
        let key = json!("1");
        let mut records = [
            json!({"product_id": 1, "id": "a"}),
            json!({"product_id": "1", "id": "b"}),
            json!({"id": "c"}),
        ];
        inject(&mut records, "product_id", &key, Some(ColumnType::Bigint)).unwrap();
        for record in &records {
            assert_eq!(record["product_id"], key, "{record}");
        }
        for value in [json!(2), json!("01"), json!("2"), json!(1.5), json!(true)] {
            let mut records = [json!({"product_id": value, "id": "a"})];
            let failed = inject(&mut records, "product_id", &key, Some(ColumnType::Bigint));
            assert!(
                matches!(failed, Err(RestError::Response("parent field collision"))),
                "{value}: {failed:?}"
            );
        }
        let mut records = [json!({"Product_ID": "1", "id": "a"})];
        assert!(inject(&mut records, "product_id", &key, Some(ColumnType::Bigint)).is_err());
        // Without a typed parent column the spellings stay distinct, as before.
        let mut records = [json!({"product_id": 1, "id": "a"})];
        assert!(inject(&mut records, "product_id", &key, None).is_err());
    }

    #[test]
    fn a_full_parent_set_still_validates_the_rest_of_the_page() {
        let spec = ParentStreamSpec {
            stream: "products".into(),
            parent_key: "id".into(),
            placeholder: "product_id".into(),
            inject_field: Some("product_id".into()),
            max_parents: Some(1),
        };
        let mut parents = Parents {
            canonical: Some(ColumnType::Bigint),
            ..Parents::default()
        };
        let failed = parents.collect(
            &spec,
            &[json!({"id": 1}), json!({"id": 2}), json!({"id": "01"})],
        );
        assert!(
            matches!(failed, Err(RestError::Response("non-canonical parent key"))),
            "{failed:?}"
        );
        let mut parents = Parents {
            canonical: Some(ColumnType::Bigint),
            ..Parents::default()
        };
        let failed = parents.collect(&spec, &[json!({"id": 1}), json!({"id": 2}), json!({})]);
        assert!(matches!(
            failed,
            Err(RestError::Response("missing or invalid parent key"))
        ));
        let mut parents = Parents {
            canonical: Some(ColumnType::Bigint),
            ..Parents::default()
        };
        parents
            .collect(
                &spec,
                &[json!({"id": 1}), json!({"id": "1"}), json!({"id": 2})],
            )
            .unwrap();
        assert_eq!(parents.keys, [json!("1")]);
        assert!(parents.truncated);
        let mut parents = Parents {
            canonical: Some(ColumnType::Bigint),
            ..Parents::default()
        };
        parents
            .collect(&spec, &[json!({"id": 1}), json!({"id": "1"})])
            .unwrap();
        assert!(!parents.truncated);
    }
}
