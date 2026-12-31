use std::{collections::BTreeMap, path::Path, time::Instant};

use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

use crate::{
    RestError, RestSourceSpec, RestStreamSpec, Result,
    auth::AuthResolver,
    http::Transport,
    loader::{self, Batch},
    page::{Page, Reply},
    spec::{field, identifier, scalar},
};

#[derive(Clone, Copy, Debug)]
pub struct ExecutionOptions {
    pub allow_loopback_http: bool,
    pub max_response_bytes: usize,
    pub max_retries: u32,
    pub max_retry_wait_ms: u64,
}

impl Default for ExecutionOptions {
    fn default() -> Self {
        Self {
            allow_loopback_http: false,
            max_response_bytes: 32 * 1024 * 1024,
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

struct Session<'a> {
    spec: &'a RestSourceSpec,
    auth: AuthResolver<'a>,
    http: Transport,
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
        })
    }

    async fn fetch(&mut self, stream: &RestStreamSpec, page: &Page) -> Result<Reply> {
        let headers = self
            .spec
            .default_headers
            .iter()
            .chain(&stream.headers)
            .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
            .collect();
        let (headers, json) = self
            .http
            .request(
                &mut self.auth,
                stream.method,
                page.url.clone(),
                &headers,
                page.body.as_ref(),
            )
            .await?;
        Reply::extract(headers, json, &stream.records_path)
    }

    async fn stream(
        &mut self,
        stream: &RestStreamSpec,
        saved: Option<String>,
        tx: mpsc::Sender<Batch>,
    ) -> Result<(u64, bool)> {
        let inc = stream.incremental.as_ref();
        let mut high = None;
        let mut maximum = match (inc, &saved) {
            (Some(i), Some(raw)) => Some(i.parse(raw)?),
            _ => None,
        };
        let start = inc
            .map(|i| i.resume(saved.as_deref()))
            .transpose()?
            .flatten();
        let base = &self.spec.base_url;
        let mut page = Page::new(base, stream, start.as_deref(), 0, None)?;
        let mut remaining = stream.max_records.unwrap_or(u64::MAX);
        let mut count = 0;
        let truncated = loop {
            let mut reply = self.fetch(stream, &page).await?;
            count += 1;
            let sliced = reply.records.len() as u64 > remaining;
            if sliced {
                reply.records.truncate(remaining as usize);
            }
            remaining -= reply.records.len() as u64;
            if let Some(i) = inc {
                for row in &reply.records {
                    let raw = field(row, &i.cursor_field)
                        .and_then(scalar)
                        .ok_or(RestError::Response("missing incremental cursor"))?;
                    let value = i.parse(&raw)?;
                    if maximum.as_ref().is_none_or(|old| *old < value) {
                        maximum = Some(value);
                        high = Some(raw);
                    }
                }
            }
            let next = if sliced {
                None
            } else {
                page.next(base, stream, start.as_deref(), count, &reply)?
            };
            tx.send(Batch::Page(reply.records))
                .await
                .map_err(|_| RestError::Database)?;
            let Some(next) = next else { break sliced };
            if remaining == 0 || count == stream.max_pages {
                break true;
            }
            page = next;
        };
        let cursor = if truncated { saved } else { high.or(saved) };
        tx.send(Batch::Commit(cursor))
            .await
            .map_err(|_| RestError::Database)?;
        Ok((count.into(), truncated))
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
        let page = Page::new(&spec.base_url, stream, initial, 0, None)?;
        let reply = session.fetch(stream, &page).await?;
        Ok(RestProbeReport {
            schema: "archway.rest-probe/1",
            source_name: session.auth.scrub(&spec.name),
            records_found: reply.records.len() as u64,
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
            let dataset = dataset_name.to_owned();
            let writer = tokio::task::spawn_blocking(move || {
                let saved = loader::cursor(&db, &dataset, &target.name)?;
                resume.send(saved).map_err(|_| RestError::Database)?;
                let stats = loader::load(&mut db, &dataset, &target, rx)?;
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
