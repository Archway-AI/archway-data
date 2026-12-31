use std::{
    collections::{BTreeMap, BTreeSet},
    iter::Peekable,
    str::Chars,
    time::Duration,
};

use serde_json::Value;
use tokio::time::{sleep, timeout};
use url::Url;

use crate::{
    AsyncDownloadFormat, AsyncJobSpec, HttpMethod,
    RestError::Response,
    RestStreamSpec, Result,
    auth::AuthResolver,
    http::{Transport, decode_json},
    page::{Page, Reply, endpoint, substitute_path},
    spec::{MAX_POLL_INTERVAL_MS, field, scalar},
};

pub(crate) async fn run(
    http: &mut Transport,
    auth: &mut AuthResolver<'_>,
    stream: &RestStreamSpec,
    job: &AsyncJobSpec,
    headers: &BTreeMap<String, String>,
    submit: &mut Page,
    base: &str,
) -> Result<Reply> {
    let deadline = Duration::from_secs(job.timeout_seconds.unwrap_or(300));
    timeout(deadline, async {
        let origin = submit.url.origin();
        let (_, submitted) = http
            .request(
                auth,
                job.submit_method,
                submit.url.clone(),
                headers,
                submit.body.as_ref(),
            )
            .await?;
        let id = field(&submitted, &job.job_id_path)
            .and_then(scalar)
            .filter(|id| !id.trim().is_empty())
            .ok_or(Response("missing job ID"))?;
        let job_url = |path: &str| endpoint(base, &substitute_path(path, "{job_id}", &id)?);
        let poll = job_url(&job.poll_path)?;
        let mut interval = job.poll_interval_ms.unwrap_or(500);
        for attempt in 0..job.max_polls.unwrap_or(60) {
            if attempt > 0 {
                sleep(Duration::from_millis(interval)).await;
                interval = (interval * 2).min(MAX_POLL_INTERVAL_MS);
            }
            let (_, status) = http
                .request(auth, HttpMethod::Get, poll.clone(), headers, None)
                .await?;
            let state = field(&status, &job.status_path)
                .and_then(scalar)
                .ok_or(Response("missing job status"))?;
            if job.failed_values.contains(&state) {
                return Err(Response("async job failed"));
            }
            if !job.done_values.contains(&state) {
                continue;
            }
            let download = match (&job.download_path, &job.download_url_path) {
                (Some(path), None) => job_url(path)?,
                (None, Some(key)) => download_url(&poll, &status, key)?,
                _ => return Err(crate::RestError::Invalid("job download endpoint")),
            };
            if download.origin() != origin {
                return Err(Response("cross-origin job download"));
            }
            // Resolve relative result links against the download, never the submission.
            submit.url = download.clone();
            submit.body = None;
            let (headers, bytes) = http
                .request_bytes(auth, HttpMethod::Get, download, headers, None)
                .await?;
            return Reply::extract(headers, decode(&bytes, job.format)?, &stream.records_path);
        }
        Err(Response("async job poll limit exceeded"))
    })
    .await
    .map_err(|_| Response("async job timed out"))?
}

fn decode(bytes: &[u8], format: AsyncDownloadFormat) -> Result<Value> {
    match format {
        AsyncDownloadFormat::Json => decode_json(bytes),
        AsyncDownloadFormat::Ndjson => Ok(Value::Array(
            bytes
                .split(|b| *b == b'\n')
                .filter(|line| !line.trim_ascii().is_empty())
                .map(decode_json)
                .collect::<Result<_>>()?,
        )),
        AsyncDownloadFormat::Csv => csv(bytes),
    }
}

fn download_url(poll: &Url, status: &Value, key: &str) -> Result<Url> {
    let link = field(status, key)
        .and_then(Value::as_str)
        .filter(|url| !url.trim().is_empty())
        .ok_or(Response("missing job download URL"))?;
    poll.join(link)
        .map_err(|_| Response("invalid job download URL"))
}

fn csv(bytes: &[u8]) -> Result<Value> {
    const EXPANSION_LIMIT: usize = 512 * 1024 * 1024;
    let text = std::str::from_utf8(bytes).map_err(|_| Response("invalid CSV encoding"))?;
    let mut chars = text
        .strip_prefix('\u{feff}')
        .unwrap_or(text)
        .chars()
        .peekable();
    let headers = csv_row(&mut chars, EXPANSION_LIMIT / size_of::<(String, Value)>())?;
    let mut seen = BTreeSet::new();
    if headers
        .iter()
        .any(|name| name.trim().is_empty() || !seen.insert(name.to_ascii_lowercase()))
    {
        return Err(Response("missing or duplicate CSV column"));
    }
    // Each CSV row becomes a JSON object with a separate copy of every key.
    // The wire byte limit alone cannot bound this expansion for long headers.
    let row_cost: usize = headers
        .iter()
        .map(|name| name.len() + size_of::<(String, Value)>())
        .sum();
    let max_rows = EXPANSION_LIMIT / row_cost;
    let mut rows = Vec::new();
    while chars.peek().is_some() {
        if rows.len() >= max_rows {
            return Err(Response("CSV expansion exceeds byte limit"));
        }
        let row = csv_row(&mut chars, headers.len())?;
        if row.len() != headers.len() {
            return Err(Response("wrong number of CSV fields"));
        }
        rows.push(Value::Object(
            headers
                .iter()
                .cloned()
                .zip(row.into_iter().map(Value::String))
                .collect(),
        ));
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
