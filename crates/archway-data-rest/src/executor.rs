use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    time::Instant,
};

use serde::Serialize;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use crate::{
    CompatViewOptions, CursorFormat, ParentStreamSpec, RestError, RestSourceSpec, RestStreamSpec,
    Result, SOURCE_SCHEMA_V2, SqlDialect, WriteDisposition,
    auth::AuthResolver,
    http::{MAX_RESPONSE_BYTES, Transport},
    loader::{self, Batch},
    page::{Bounds, Page, Reply},
    spec::{Cursor, field, identifier, scalar},
};

/// Default cap on one decompressed async-job (bulk export) download.
pub const DEFAULT_MAX_ASYNC_DOWNLOAD_BYTES: usize = 1024 * 1024 * 1024;

/// An inclusive range of UTC calendar days for one historical backfill chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DateWindow {
    pub start: chrono::NaiveDate,
    pub end: chrono::NaiveDate,
}

impl DateWindow {
    /// `start 00:00:00Z` and `end 23:59:59Z` (end of day for epoch cursors), formatted
    /// like a cursor of `format`.
    fn bounds(self, format: CursorFormat) -> (String, String) {
        let start = self.start.and_time(chrono::NaiveTime::MIN).and_utc();
        let end = self
            .end
            .and_hms_milli_opt(23, 59, 59, 999)
            .unwrap_or_default()
            .and_utc();
        match format {
            CursorFormat::EpochSeconds => {
                (start.timestamp().to_string(), end.timestamp().to_string())
            }
            CursorFormat::EpochMillis => (
                start.timestamp_millis().to_string(),
                end.timestamp_millis().to_string(),
            ),
            CursorFormat::Iso8601 | CursorFormat::String => (
                start.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                end.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            ),
        }
    }
}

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
    /// The saved cursor only advances past its current value, never backwards.
    pub backfill_window: Option<DateWindow>,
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
}

#[derive(Debug, Default, Serialize)]
pub struct StreamSyncReceipt {
    pub stream_name: String,
    pub rows_loaded: u64,
    pub bytes_written: u64,
    pub requests_made: u64,
    pub pages_fetched: u64,
    pub truncated: bool,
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
    seen: HashSet<Value>,
    truncated: bool,
}

impl Parents {
    fn collect(&mut self, spec: &ParentStreamSpec, rows: &[Value]) -> Result<()> {
        for row in rows {
            let key = field(row, &spec.parent_key, true)
                .filter(|v| {
                    v.is_number() || v.is_boolean() || v.as_str().is_some_and(|s| !s.is_empty())
                })
                .ok_or(RestError::Response("missing or invalid parent key"))?;
            if self.seen.contains(key) {
                continue;
            }
            if self.keys.len() == spec.max_parents.unwrap_or(1_000) {
                self.truncated = true;
                break;
            }
            self.seen.insert(key.clone());
            self.keys.push(key.clone());
        }
        Ok(())
    }
}

fn inject(records: &mut [Value], name: &str, key: &Value) -> Result<()> {
    for row in records {
        let fields = row
            .as_object_mut()
            .ok_or(RestError::Response("expected record object"))?;
        if let Some((column, value)) = fields.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)) {
            if column != name || value != key {
                return Err(RestError::Response("parent field collision"));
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

// All requests for one stream share a single record budget and high-water mark.
struct Window<'a> {
    stream: &'a RestStreamSpec,
    remaining: u64,
    pages: u32,
    maximum: Option<Cursor>,
    high: Option<String>,
    /// Backfill windows drop records whose cursor lies after the window.
    ceiling: Option<Cursor>,
}

impl<'a> Window<'a> {
    fn new(stream: &'a RestStreamSpec, saved: Option<&str>, end: Option<&str>) -> Result<Self> {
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
            ceiling: parse(end)?,
        })
    }

    fn exhausted(&self) -> bool {
        self.remaining == 0 || self.pages == self.stream.max_pages
    }

    fn accept(&mut self, rows: &mut Vec<Value>, parent: Option<&Value>, v2: bool) -> Result<bool> {
        if let (Some(inc), Some(ceiling)) = (&self.stream.incremental, &self.ceiling) {
            let mut kept = Vec::with_capacity(rows.len());
            for row in rows.drain(..) {
                let raw = field(&row, &inc.cursor_field, v2)
                    .and_then(scalar)
                    .ok_or(RestError::Response("missing incremental cursor"))?;
                if inc.parse(&raw)? <= *ceiling {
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
            inject(rows, name, key)?;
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
    checkpoint_every_pages: Option<u32>,
    backfill_window: Option<DateWindow>,
}

impl<'a> Session<'a> {
    fn new(source: &'a ResolvedSource, options: ExecutionOptions) -> Result<Self> {
        Ok(Self {
            spec: &source.spec,
            auth: AuthResolver::new(&source.spec.auth, &source.secrets)?,
            checkpoint_every_pages: options.checkpoint_every_pages.filter(|n| *n > 0),
            backfill_window: options.backfill_window,
            http: Transport::new(options)?,
            parents: BTreeMap::new(),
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
        defer_cursor: bool,
        tx: mpsc::Sender<Batch>,
    ) -> Result<(u64, bool, Option<String>)> {
        let (start, end) = match (self.backfill_window, &stream.incremental) {
            (Some(range), Some(inc)) => {
                let (start, end) = range.bounds(inc.cursor_format);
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
        let mut window = Window::new(stream, saved.as_deref(), end.as_deref())?;
        let base = &self.spec.base_url;
        let mut outputs: Vec<_> = self
            .spec
            .streams
            .iter()
            .filter_map(|child| {
                let parent = child.parent_stream.as_ref()?;
                (parent.stream == stream.name)
                    .then(|| (child.name.as_str(), parent, Parents::default()))
            })
            .collect();
        let inputs = self
            .parents
            .remove(stream.name.as_str())
            .unwrap_or_default();
        let mut truncated = inputs.truncated;
        // A narrower backfill window reloads these children, so skip the wasted fan-out.
        let skip_children = truncated && self.backfill_window.is_some();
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
                    .is_some_and(|n| window.pages.is_multiple_of(n))
                {
                    tx.send(Batch::Checkpoint)
                        .await
                        .map_err(|_| RestError::Database)?;
                }
                if sliced || (next.is_some() && window.exhausted()) {
                    truncated = true;
                    break 'parents;
                }
                let Some(next) = next else { break };
                page = next;
            }
        }
        for (child, _, mut output) in outputs {
            output.truncated |= truncated;
            self.parents.insert(child, output);
        }
        let candidate = if truncated { None } else { window.high };
        let (cursor, deferred) = if defer_cursor {
            (saved, candidate)
        } else {
            (candidate.or(saved), None)
        };
        tx.send(Batch::Commit(cursor))
            .await
            .map_err(|_| RestError::Database)?;
        Ok((window.pages.into(), truncated, deferred))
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
        let source = ResolvedSource::new(spec, env, options)?;
        let spec = &source.spec;
        let mut session = Session::new(&source, options)?;
        let path = db_path.to_owned();
        let dataset = dataset_name.to_owned();
        let mut db = tokio::task::spawn_blocking(move || loader::open(&path, &dataset))
            .await
            .map_err(|_| RestError::Database)??;
        let mut streams = Vec::new();
        let selected = selected_streams(spec, options.backfill_window)?;
        let has_descendants: HashSet<&str> = selected
            .iter()
            .filter_map(|s| s.parent_stream.as_ref().map(|p| p.stream.as_str()))
            .collect();
        let mut deferred = BTreeMap::new();
        for &stream in &selected {
            let requests = session.http.requests_made;
            let (tx, rx) = mpsc::channel(1);
            let (resume, cursor) = oneshot::channel();
            let target = stream.clone();
            let v2 = spec.schema == SOURCE_SCHEMA_V2;
            let dataset = dataset_name.to_owned();
            let writer = tokio::task::spawn_blocking(move || {
                let saved = loader::cursor(&db, &dataset, &target.name)?;
                resume.send(saved).map_err(|_| RestError::Database)?;
                let stats = loader::load(&mut db, &dataset, &target, rx, v2)?;
                Ok::<_, RestError>((db, stats))
            });
            let saved = cursor.await.map_err(|_| RestError::Database)?;
            let defer_cursor = has_descendants.contains(stream.name.as_str());
            let result = session.stream(stream, saved, defer_cursor, tx).await;
            let loaded = writer.await.map_err(|_| RestError::Database)?;
            let (pages_fetched, truncated, candidate) = match result {
                Err(RestError::Database) => {
                    return Err(loaded.err().unwrap_or(RestError::Database));
                }
                other => other?,
            };
            let (conn, (rows_loaded, bytes_written)) = loaded?;
            db = conn;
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
            });
        }
        // Parents precede their children, so one reverse pass reaches every ancestor
        // whose keys must be replayed for a truncated descendant.
        let mut truncated_ancestors = HashSet::new();
        for (stream, receipt) in selected.iter().zip(&streams).rev() {
            if let Some(parent) = &stream.parent_stream
                && (receipt.truncated || truncated_ancestors.contains(stream.name.as_str()))
            {
                truncated_ancestors.insert(parent.stream.as_str());
                deferred.remove(&parent.stream);
            }
        }
        for stream in &mut streams {
            stream.stream_name = session.auth.scrub(&stream.stream_name)
        }
        let source_name = session.auth.scrub(&spec.name);
        let receipt_dataset = session.auth.scrub(dataset_name);
        let requests_made = session.http.requests_made;
        drop(session);
        let dataset = dataset_name.to_owned();
        let compat_views_applied = tokio::task::spawn_blocking(move || {
            let tx = db.transaction()?;
            for (name, cursor) in deferred {
                loader::set_cursor(&tx, &dataset, &name, &cursor)?;
            }
            let count = apply_compat_views(&tx, &source.spec, dataset)?;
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
        })
    }
}

/// Every stream for a regular sync. A backfill window loads root incremental streams and
/// the child streams that fan out from them, and refuses streams it would overwrite.
fn selected_streams(
    spec: &RestSourceSpec,
    window: Option<DateWindow>,
) -> Result<Vec<&RestStreamSpec>> {
    let Some(window) = window else {
        return Ok(spec.streams.iter().collect());
    };
    if window.start > window.end {
        return Err(RestError::Invalid("backfill window start after end"));
    }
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
        if stream.write_disposition == WriteDisposition::Replace {
            return Err(RestError::Invalid(
                "backfill windows cannot replace a stream",
            ));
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
