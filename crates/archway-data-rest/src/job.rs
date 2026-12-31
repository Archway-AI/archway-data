use std::{collections::BTreeMap, iter::Peekable, str::Chars, time::Duration};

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
        let id = field(&submitted, &job.job_id_path, true)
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
            let state = field(&status, &job.status_path, true)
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
            return Reply::extract(
                headers,
                decode(&bytes, job.format)?,
                &stream.records_path,
                true,
            );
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
