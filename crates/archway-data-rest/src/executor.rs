use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    time::Instant,
};

use serde::Serialize;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use crate::{
    ParentStreamSpec, RestError, RestSourceSpec, RestStreamSpec, Result, SOURCE_SCHEMA_V2,
    auth::AuthResolver,
    http::{MAX_RESPONSE_BYTES, Transport},
    loader::{self, Batch},
    page::{Page, Reply},
    spec::{Cursor, field, identifier, scalar},
};

#[derive(Clone, Copy, Debug)]
pub struct ExecutionOptions {
    pub allow_loopback_http: bool,
    pub max_response_bytes: usize,
    pub request_timeout_ms: u64,
    pub max_async_download_bytes: usize,
    pub max_retries: u32,
    pub max_retry_wait_ms: u64,
}

impl Default for ExecutionOptions {
    fn default() -> Self {
        Self {
            allow_loopback_http: false,
            max_response_bytes: MAX_RESPONSE_BYTES,
            request_timeout_ms: 30_000,
            max_async_download_bytes: 256 * 1024 * 1024,
            max_retries: 4,
            max_retry_wait_ms: 60_000,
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

// All requests for one stream share a single record budget and high-water mark.
struct Window<'a> {
    stream: &'a RestStreamSpec,
    remaining: u64,
    pages: u32,
    maximum: Option<Cursor>,
    high: Option<String>,
}

impl<'a> Window<'a> {
    fn new(stream: &'a RestStreamSpec, saved: Option<&str>) -> Result<Self> {
        let maximum = match (&stream.incremental, saved) {
            (Some(inc), Some(raw)) => Some(inc.parse(raw)?),
            _ => None,
        };
        Ok(Self {
            stream,
            remaining: stream.max_records.unwrap_or(u64::MAX),
            pages: 0,
            maximum,
            high: None,
        })
    }

    fn exhausted(&self) -> bool {
        self.remaining == 0 || self.pages == self.stream.max_pages
    }

    fn accept(&mut self, rows: &mut Vec<Value>, parent: Option<&Value>, v2: bool) -> Result<bool> {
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

struct Session<'a> {
    spec: &'a RestSourceSpec,
    auth: AuthResolver<'a>,
    http: Transport,
    parents: BTreeMap<&'a str, Parents>,
}

impl<'a> Session<'a> {
    fn new(
        spec: &'a RestSourceSpec,
        env: &'a BTreeMap<String, String>,
        options: ExecutionOptions,
    ) -> Result<Self> {
        spec.validate_for(options.allow_loopback_http)?;
        Ok(Self {
            spec,
            auth: AuthResolver::new(&spec.auth, env)?,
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
        tx: mpsc::Sender<Batch>,
    ) -> Result<(u64, bool)> {
        let mut window = Window::new(stream, saved.as_deref())?;
        let start = stream
            .incremental
            .as_ref()
            .map(|i| i.resume(saved.as_deref()))
            .transpose()?
            .flatten();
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
        // A regular stream has one request sequence. An empty parent has none.
        let parents = inputs
            .keys
            .iter()
            .map(Some)
            .chain(stream.parent_stream.is_none().then_some(None));
        'parents: for parent in parents {
            if window.exhausted() {
                truncated = true;
                break;
            }
            let mut page = Page::new(base, stream, start.as_deref(), 0, None, parent)?;
            for index in 1..=stream.max_pages {
                // One async download is one page, even if it emits many batches.
                let v2 = self.spec.schema == SOURCE_SCHEMA_V2;
                let mut accept = |rows: &mut Vec<Value>| -> Result<bool> {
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
                sliced |= accept(&mut reply.records)? || reply.truncated;
                window.pages += 1;
                let next = if sliced {
                    None
                } else {
                    page.next(base, stream, start.as_deref(), index, &reply, parent)?
                };
                tx.send(Batch::Page(reply.records))
                    .await
                    .map_err(|_| RestError::Database)?;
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
        let cursor = if truncated {
            saved
        } else {
            window.high.or(saved)
        };
        tx.send(Batch::Commit(cursor))
            .await
            .map_err(|_| RestError::Database)?;
        Ok((window.pages.into(), truncated))
    }
}

impl RestSourceExecutor {
    pub async fn probe(
        spec: &RestSourceSpec,
        env: &BTreeMap<String, String>,
        options: ExecutionOptions,
    ) -> Result<RestProbeReport> {
        let mut session = Session::new(spec, env, options)?;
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
        let mut page = Page::new(&spec.base_url, stream, initial, 0, None, None)?;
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
        let mut session = Session::new(spec, env, options)?;
        let path = db_path.to_owned();
        let dataset = dataset_name.to_owned();
        let mut db = tokio::task::spawn_blocking(move || loader::open(&path, &dataset))
            .await
            .map_err(|_| RestError::Database)??;
        let mut streams = Vec::new();
        for stream in &spec.streams {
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
            let result = session
                .stream(stream, cursor.await.map_err(|_| RestError::Database)?, tx)
                .await;
            let loaded = writer.await.map_err(|_| RestError::Database)?;
            let (pages_fetched, truncated) = match result {
                Err(RestError::Database) => {
                    return Err(loaded.err().unwrap_or(RestError::Database));
                }
                other => other?,
            };
            let (conn, (rows_loaded, bytes_written)) = loaded?;
            db = conn;
            streams.push(StreamSyncReceipt {
                stream_name: stream.name.clone(),
                rows_loaded,
                bytes_written,
                pages_fetched,
                truncated,
                requests_made: session.http.requests_made - requests,
            });
        }
        tokio::task::spawn_blocking(move || drop(db))
            .await
            .map_err(|_| RestError::Database)?;
        for stream in &mut streams {
            stream.stream_name = session.auth.scrub(&stream.stream_name)
        }
        Ok(RestSyncReceipt {
            schema: "archway.rest-sync/1",
            source_name: session.auth.scrub(&spec.name),
            dataset_name: session.auth.scrub(dataset_name),
            rows_loaded: streams.iter().map(|s| s.rows_loaded).sum(),
            bytes_written: streams.iter().map(|s| s.bytes_written).sum(),
            requests_made: session.http.requests_made,
            pages_fetched: streams.iter().map(|s| s.pages_fetched).sum(),
            wall_ms: start.elapsed().as_millis() as u64,
            streams,
        })
    }
}
