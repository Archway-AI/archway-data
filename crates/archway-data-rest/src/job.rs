use std::{collections::BTreeMap, iter::Peekable, str::Chars, time::Duration};

use serde_json::{Value, json};
use tokio::time::{Instant, sleep, timeout_at};
use url::Url;

use crate::{
    AsyncDownloadFormat, AsyncJobSpec, HttpMethod,
    RestError::Response,
    RestStreamSpec, Result,
    auth::AuthResolver,
    http::{Transport, decode_json, has_errors},
    page::{Page, Reply, endpoint, poll_body, substitute_path},
    spec::{MAX_POLL_INTERVAL_MS, field, scalar},
};

mod ndjson;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Counts {
    objects: Option<u64>,
    roots: Option<u64>,
}

const MISMATCH: crate::RestError = Response("bulk object count mismatch");

fn parse_count(value: &Value) -> Result<u64> {
    match value {
        Value::String(s) if s.bytes().all(|b| b.is_ascii_digit()) => {
            s.parse().map_err(|_| MISMATCH)
        }
        _ => value.as_u64().ok_or(MISMATCH),
    }
}

impl Counts {
    fn parse(status: &Value, job: &AsyncJobSpec) -> Result<Self> {
        let mut counts = if job.format == AsyncDownloadFormat::Ndjson {
            Self::ndjson(status, job)?
        } else {
            Self::default()
        };
        // Configured counts must also agree with any built-in bulk counts.
        for (path, count) in [
            (&job.object_count_path, &mut counts.objects),
            (&job.root_object_count_path, &mut counts.roots),
        ] {
            if let Some(path) = path {
                let value = parse_count(field(status, path, true).ok_or(MISMATCH)?)?;
                if count.is_some_and(|n| n != value) {
                    return Err(MISMATCH);
                }
                *count = Some(value);
            }
        }
        Ok(counts)
    }

    fn ndjson(status: &Value, job: &AsyncJobSpec) -> Result<Self> {
        let parent = job
            .status_path
            .rsplit_once('.')
            .map_or("", |(path, _)| path);
        let node = field(status, parent, true).ok_or(MISMATCH)?;
        let objects = node.get("objectCount").map(parse_count).transpose()?;
        let query = job
            .poll_body
            .as_ref()
            .and_then(|body| body["query"].as_str())
            .unwrap_or_default();
        if job.job_id_path == "data.bulkOperationRunQuery.bulkOperation.id"
            || query.contains("BulkOperation")
        {
            let requests = |field: &str| {
                query
                    .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                    .any(|name| name == field)
            };
            let requires_roots = requests("rootObjectCount");
            if objects.is_none() && (requires_roots || requests("objectCount")) {
                return Err(MISMATCH);
            }
            if requires_roots && node["rootObjectCount"].is_null() {
                return Err(Response("bulk root object count mismatch"));
            }
        }
        Ok(Self {
            objects,
            roots: node.get("rootObjectCount").map(parse_count).transpose()?,
        })
    }

    fn verify(self, objects: u64, roots: u64) -> Result<()> {
        if self.objects.is_some_and(|n| n != objects) || self.roots.is_some_and(|n| n != roots) {
            return Err(MISMATCH);
        }
        Ok(())
    }
}

pub(crate) struct Job<'a> {
    pub stream: &'a RestStreamSpec,
    pub spec: &'a AsyncJobSpec,
    pub headers: &'a BTreeMap<String, String>,
    pub base: &'a str,
    /// Buffered (JSON and CSV) downloads keep the total request timeout.
    pub request_timeout: Duration,
}

impl Job<'_> {
    pub async fn run(
        &self,
        http: &mut Transport,
        auth: &mut AuthResolver<'_>,
        page: &mut Page,
        first: bool,
        mut emit: impl AsyncFnMut(Vec<Value>) -> Result<()>,
    ) -> Result<Reply> {
        let deadline =
            Instant::now() + Duration::from_secs(self.spec.timeout_seconds.unwrap_or(300));
        timeout_at(deadline, async {
            let mut counts = Counts::default();
            if first {
                let Some((url, expected)) = self.submit_and_poll(http, auth, page).await? else {
                    return Reply::extract(Default::default(), Value::Array(vec![]), "", true);
                };
                counts = expected;
                page.url = url;
                page.body = None;
            }
            let mut request = self.download_request(http, auth, &page.url).await?;
            if self.spec.format == AsyncDownloadFormat::Ndjson {
                let (mut reply, spool) = http
                    .request_stream(request, deadline, async |download| {
                        ndjson::read(download, self.stream, counts, &mut emit).await
                    })
                    .await?;
                if let Some(spool) = spool {
                    let refund_query = self.shopify_refund_query();
                    spool
                        .emit(
                            self.stream.max_records,
                            &mut reply,
                            emit,
                            async |root, remaining| match &refund_query {
                                Some(query) => {
                                    self.refund_details(http, auth, query, root, remaining)
                                        .await
                                }
                                None => Ok(0),
                            },
                        )
                        .await?;
                }
                return Ok(reply);
            }
            // Counted JSON may span next links. Keep one download budget and
            // verify the complete export before any page reaches a checkpoint.
            let mut rows = Vec::new();
            let mut used = 0;
            let mut index = 1;
            loop {
                let buffered = deadline.min(Instant::now() + self.request_timeout);
                let download = http.request_stream(request, buffered, async |mut download| {
                    let mut bytes = Vec::new();
                    while let Some(chunk) = download.chunk().await? {
                        if download.remaining_bytes() < used {
                            return Err(Response("response exceeds byte limit"));
                        }
                        bytes.extend_from_slice(&chunk);
                    }
                    Ok(bytes)
                });
                let bytes = timeout_at(buffered, download)
                    .await
                    .map_err(|_| crate::RestError::Transport)??;
                used += bytes.len();
                let json = if self.spec.format == AsyncDownloadFormat::Csv {
                    csv(&bytes)?
                } else {
                    decode_json(&bytes)?
                };
                let mut reply =
                    Reply::extract(Default::default(), json, &self.stream.records_path, true)?;
                if counts == Counts::default() {
                    return Ok(reply);
                }
                let Some(next) = page.next(
                    self.base,
                    self.stream,
                    Default::default(),
                    index,
                    &reply,
                    None,
                )?
                else {
                    let total = (rows.len() + reply.records.len()) as u64;
                    counts.verify(total, total)?;
                    if !rows.is_empty() {
                        rows.append(&mut reply.records);
                        reply.records = rows;
                    }
                    return Ok(reply);
                };
                if index == self.stream.max_pages {
                    return Err(MISMATCH);
                }
                rows.append(&mut reply.records);
                index += 1;
                *page = next;
                request = self.download_request(http, auth, &page.url).await?;
            }
        })
        .await
        .map_err(|_| Response("async job timed out"))?
    }

    async fn download_request(
        &self,
        http: &mut Transport,
        auth: &mut AuthResolver<'_>,
        url: &Url,
    ) -> Result<reqwest::RequestBuilder> {
        // Apply the same credential boundary to every paginated download.
        let origin = Url::parse(self.base)
            .map_err(|_| crate::RestError::Invalid("base URL"))?
            .origin();
        if url.origin() == origin {
            http.download(auth, url.clone(), self.headers).await
        } else if url
            .host_str()
            .is_some_and(|host| self.spec.allowed_download_hosts.iter().any(|h| h == host))
        {
            http.request_stream_anonymous(url.clone())
        } else {
            Err(Response("cross-origin job download"))
        }
    }

    async fn submit_and_poll(
        &self,
        http: &mut Transport,
        auth: &mut AuthResolver<'_>,
        submit: &Page,
    ) -> Result<Option<(Url, Counts)>> {
        let job = self.spec;
        let (_, submitted) = http
            .request(
                auth,
                job.submit_method,
                submit.url.clone(),
                self.headers,
                submit.body.as_ref(),
            )
            .await?;
        if has_errors(&submitted)
            || job
                .submit_errors_path
                .as_ref()
                .and_then(|path| field(&submitted, path, true))
                .and_then(Value::as_array)
                .is_some_and(|errors| !errors.is_empty())
        {
            return Err(Response("async job submission failed"));
        }
        let id = field(&submitted, &job.job_id_path, true)
            .and_then(scalar)
            .filter(|id| !id.trim().is_empty())
            .ok_or(Response("missing job ID"))?;
        let job_url = |path: &str| endpoint(self.base, &substitute_path(path, "{job_id}", &id)?);
        let poll = job_url(&job.poll_path)?;
        let body = poll_body(job, &id)?;
        let mut interval = job.poll_interval_ms.unwrap_or(500);
        for attempt in 0..job.max_polls.unwrap_or(60) {
            if attempt > 0 {
                sleep(Duration::from_millis(interval)).await;
                interval = (interval * 2).min(MAX_POLL_INTERVAL_MS);
            }
            let (_, status) = http
                .request(
                    auth,
                    job.poll_method,
                    poll.clone(),
                    self.headers,
                    body.as_ref(),
                )
                .await?;
            if has_errors(&status) {
                return Err(Response("async job poll failed"));
            }
            let state = field(&status, &job.status_path, true)
                .and_then(scalar)
                .ok_or(Response("missing job status"))?;
            if job.failed_values.contains(&state) {
                return Err(Response("async job failed"));
            }
            if job.done_values.contains(&state) {
                let counts = Counts::parse(&status, job)?;
                let url = match (&job.download_path, &job.download_url_path) {
                    (Some(path), None) => job_url(path)?,
                    (None, Some(key))
                        if job.allow_empty_download
                            && field(&status, key, true) == Some(&Value::Null) =>
                    {
                        if job.format == AsyncDownloadFormat::Ndjson && counts.objects != Some(0) {
                            return Err(MISMATCH);
                        }
                        counts.verify(0, 0)?;
                        return Ok(None);
                    }
                    (None, Some(key)) => download_url(&poll, &status, key)?,
                    _ => return Err(crate::RestError::Invalid("job download endpoint")),
                };
                return Ok(Some((url, counts)));
            }
        }
        Err(Response("async job poll limit exceeded"))
    }

    // Keep follow-ups on the authenticated submission endpoint. Neither the download
    // URL nor any value from the NDJSON participates in composing that endpoint.
    async fn refund_details(
        &self,
        http: &mut Transport,
        auth: &mut AuthResolver<'_>,
        query: &str,
        root: &mut Value,
        budget: usize,
    ) -> Result<usize> {
        let refunds = root["refunds"]
            .as_array()
            .ok_or(Response("invalid bulk refund details"))?
            .len();
        let url = endpoint(self.base, &self.spec.submit_path)?;
        let mut added = 0;
        for i in 0..refunds {
            let id = root["refunds"][i]["id"]
                .as_str()
                .filter(|id| id.starts_with("gid://shopify/Refund/"))
                .ok_or(Response("missing bulk refund ID"))?
                .to_owned();
            let mut variables =
                json!({"id":id,"fetchLines":true,"fetchShipping":true,"fetchAdjustments":true});
            for page in 1..=10_000 {
                let body = json!({"query":query, "variables":variables});
                let (_, mut response) = http
                    .request(
                        auth,
                        HttpMethod::Post,
                        url.clone(),
                        self.headers,
                        Some(&body),
                    )
                    .await?;
                if has_errors(&response) || response["data"]["refund"]["id"] != id {
                    return Err(Response("failed bulk refund query"));
                }
                let mut more = false;
                for (connection, cursor, fetch) in [
                    ("refundLineItems", "lines", "fetchLines"),
                    ("refundShippingLines", "shipping", "fetchShipping"),
                    ("orderAdjustments", "adjustments", "fetchAdjustments"),
                ] {
                    if variables[fetch] == false {
                        continue;
                    }
                    let data = &mut response["data"]["refund"][connection];
                    let info = &data["pageInfo"];
                    match info["hasNextPage"].as_bool() {
                        Some(true) => {
                            let next = info["endCursor"]
                                .as_str()
                                .filter(|v| !v.is_empty() && variables[cursor] != *v)
                                .ok_or(Response("invalid bulk refund cursor"))?;
                            variables[cursor] = json!(next);
                            more = true;
                        }
                        Some(false) => variables[fetch] = json!(false),
                        None => return Err(Response("missing bulk refund page info")),
                    }
                    let target = root[connection]["nodes"]
                        .as_array_mut()
                        .ok_or(Response("missing bulk refund table"))?;
                    let nodes = data["nodes"]
                        .as_array_mut()
                        .ok_or(Response("missing bulk refund nodes"))?;
                    for mut item in nodes.drain(..) {
                        item.as_object_mut()
                            .ok_or(Response("invalid bulk refund item"))?
                            .insert("refund_id".into(), json!(id));
                        added += ndjson::node_weight(&item) + item.to_string().len();
                        if added > budget {
                            return Err(Response("NDJSON root exceeds memory limit"));
                        }
                        target.push(item);
                    }
                }
                if !more {
                    break;
                }
                if page == 10_000 {
                    return Err(Response("bulk refund page limit exceeded"));
                }
            }
        }
        Ok(added)
    }
}

fn download_url(poll: &Url, status: &Value, key: &str) -> Result<Url> {
    let link = field(status, key, true)
        .and_then(Value::as_str)
        .filter(|url| !url.trim().is_empty())
        .ok_or(Response("missing job download URL"))?;
    poll.join(link)
        .map_err(|_| Response("invalid job download URL"))
}

const EXPANSION_LIMIT: usize = 512 * 1024 * 1024;

fn csv(bytes: &[u8]) -> Result<Value> {
    csv_with_limit(bytes, EXPANSION_LIMIT)
}

fn csv_with_limit(bytes: &[u8], limit: usize) -> Result<Value> {
    let text = std::str::from_utf8(bytes).map_err(|_| Response("invalid CSV encoding"))?;
    let mut chars = text
        .strip_prefix('\u{feff}')
        .unwrap_or(text)
        .chars()
        .peekable();
    let exceeded = || Response("CSV expansion exceeds byte limit");

    // Field buffers grow geometrically. Three times the input covers their contents,
    // spare capacity and a temporary allocation during growth. Small allocations
    // and structs are charged separately below.
    let budget = limit
        .checked_sub(bytes.len().saturating_mul(3))
        .ok_or_else(exceeded)?;
    // Headers, a temporary row of Strings, and a sorted list for duplicate detection.
    const SCRATCH_PER_COLUMN: usize = 9 * size_of::<String>();
    let headers = csv_row(&mut chars, budget / SCRATCH_PER_COLUMN)?;
    let mut names: Vec<_> = headers
        .iter()
        .map(|name| name.to_ascii_lowercase())
        .collect();
    names.sort_unstable();
    if names.iter().any(|s| s.trim().is_empty()) || names.windows(2).any(|pair| pair[0] == pair[1])
    {
        return Err(Response("missing or duplicate CSV column"));
    }
    drop(names);
    let budget = budget - headers.len() * SCRATCH_PER_COLUMN;

    // preserve_order stores each key, Value and hash in a dense entry plus a
    // separate hash-table index. Allow for power-of-two buckets, control bytes
    // and allocator rounding of each copied key and cell string.
    const ALLOCATION_OVERHEAD: usize = 4 * size_of::<usize>();
    const ENTRY_BYTES: usize = size_of::<(String, Value, usize)>()
        + 4 * (size_of::<usize>() + 1)
        + 2 * ALLOCATION_OVERHEAD;
    // The row array stores Values (including their Map inline). Cover spare
    // slots during growth and the fixed overhead of the two map allocations.
    let row_cost = 4 * size_of::<Value>()
        + 2 * ALLOCATION_OVERHEAD
        + headers
            .iter()
            .map(|name| name.len() + ENTRY_BYTES)
            .sum::<usize>();
    let max_rows = budget / row_cost;
    let mut rows = Vec::new();
    while chars.peek().is_some() {
        if rows.len() >= max_rows {
            return Err(exceeded());
        }
        let row = csv_row(&mut chars, headers.len())?;
        if row.len() != headers.len() {
            return Err(Response("wrong number of CSV fields"));
        }
        let mut object = serde_json::Map::with_capacity(headers.len());
        object.extend(
            headers
                .iter()
                .cloned()
                .zip(row.into_iter().map(Value::String)),
        );
        rows.push(Value::Object(object));
    }
    Ok(Value::Array(rows))
}

fn csv_row(chars: &mut Peekable<Chars<'_>>, max_fields: usize) -> Result<Vec<String>> {
    let mut row = Vec::new();
    loop {
        if row.len() == max_fields {
            return Err(Response("too many CSV fields"));
        }
        let mut field = String::new();
        if chars.next_if_eq(&'"').is_some() {
            loop {
                match chars.next() {
                    Some('"') if chars.next_if_eq(&'"').is_none() => break,
                    Some(c) => field.push(c),
                    None => return Err(Response("unterminated CSV quote")),
                }
            }
        } else {
            while let Some(c) = chars.next_if(|c| !matches!(c, ',' | '"' | '\r' | '\n')) {
                field.push(c);
            }
        }
        row.push(field);
        match chars.next() {
            Some(',') => (),
            Some('\n') | None => return Ok(row),
            Some('\r') if chars.next_if_eq(&'\n').is_some() => return Ok(row),
            _ => return Err(Response("invalid CSV field")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_csv_expansion_for_wide_rows_and_many_small_rows() {
        assert_eq!(EXPANSION_LIMIT, 512 * 1024 * 1024);
        const LIMIT: usize = 16 * 1024;
        let headers = (0..32)
            .map(|i| format!("c{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let row = ",".repeat(31) + "\n";
        let wide = format!("{headers}\n{}", row.repeat(4));
        let many = format!("id\n{}", "x\n".repeat(128));
        for input in [wide, many] {
            assert!(input.len() < LIMIT);
            assert!(matches!(
                csv_with_limit(input.as_bytes(), LIMIT),
                Err(Response("CSV expansion exceeds byte limit"))
            ));
        }
        assert_eq!(
            csv_with_limit(b"id,name\n1,a\n2,b", LIMIT).unwrap(),
            serde_json::json!([{"id":"1","name":"a"},{"id":"2","name":"b"}])
        );
    }
}
