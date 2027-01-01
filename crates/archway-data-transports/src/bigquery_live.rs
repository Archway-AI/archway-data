//! BigQuery REST v2. Jobs are the durable replay journal. Generation checks
//! bracket loads and precede copies. BigQuery jobs have no source-generation
//! precondition, so stage write access must be restricted to this publisher.
use crate::{
    Error, RequestKind, Result, block_on,
    gcp_auth::{Auth, endpoint},
    json_response, send_checked,
};
use archway_data_destinations::{
    TransportErrorCode::*, bigquery::*, is_safe_identifier, is_valid_publish_id,
};
use data_encoding::BASE32_NOPAD;
use futures_util::{StreamExt, stream};
use reqwest::{Body, Client, header};
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs::OpenOptions, io::Read, os::unix::fs::OpenOptionsExt, path::Path, time::Duration};
use tokio_util::io::ReaderStream;

/// Uses a persistent HTTP client and a per-identity OAuth token cache.
pub struct LiveBigQueryTransport {
    client: Client,
    auth: Auth,
    origin: String,
    poll_timeout: Duration,
    upload_timeout: Duration,
}

enum Request<'a> {
    Get,
    Post(&'a Value),
    CreateTable(&'a Value),
    Copy(&'a Value),
    DeleteIfMatch(&'a str),
}

/// Configure a trusted API origin and the OAuth exchange for one identity.
pub struct BigQueryBuilder {
    credentials: Value,
    origin: String,
    poll_timeout: Duration,
    upload_timeout: Duration,
    token_uri: Option<String>,
    allow_http: bool,
}

impl BigQueryBuilder {
    /// Origin only, without the /bigquery/v2 path.
    pub fn api_base(mut self, origin: String) -> Self {
        self.origin = origin;
        self
    }
    /// Override the OAuth or STS issuer. This endpoint receives credentials.
    pub fn token_uri(mut self, uri: String) -> Self {
        self.token_uri = Some(uri);
        self
    }
    pub fn allow_insecure_loopback_for_tests(mut self, allow: bool) -> Self {
        self.allow_http = allow;
        self
    }
    /// Total deadline for each job lookup, including retries and sleeps (default 15 minutes).
    pub fn poll_timeout(mut self, timeout: Duration) -> Self {
        self.poll_timeout = timeout;
        self
    }
    /// Deadline per multipart upload attempt (default one hour).
    pub fn upload_timeout(mut self, timeout: Duration) -> Self {
        self.upload_timeout = timeout;
        self
    }
    pub fn build(self) -> Result<LiveBigQueryTransport> {
        let url = endpoint(&self.origin, self.allow_http)?;
        if url.path() != "/" || url.query().is_some() {
            return Err(Error::new(PermissionDenied));
        }
        let auth = Auth::new(self.credentials, self.allow_http, self.token_uri)?;
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .resolve("localhost", std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
            .connect_timeout(Duration::from_secs(15))
            .build()
            .map_err(|_| Error::new(ConnectionFailed))?;
        Ok(LiveBigQueryTransport {
            origin: url.origin().ascii_serialization(),
            poll_timeout: self.poll_timeout,
            upload_timeout: self.upload_timeout,
            auth,
            client,
        })
    }
}

fn invalid() -> Error {
    Error::new(InvalidResponse)
}
fn io(_: std::io::Error) -> Error {
    Error::new(IoFailed)
}
fn string(v: &Value) -> Result<&str> {
    v.as_str().filter(|s| !s.is_empty()).ok_or_else(invalid)
}
fn number(v: &Value) -> Result<u64> {
    string(v)?.parse().map_err(|_| invalid())
}
fn optional<T>(value: Result<T>) -> Result<Option<T>> {
    match value {
        Err(e) if e.code == TableNotFound => Ok(None),
        other => other.map(Some),
    }
}
fn component(s: &str) -> Result<&str> {
    if s.is_empty()
        || !s
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
    {
        return Err(invalid());
    }
    Ok(s)
}
fn table_ref(p: &str, d: &str, t: &str) -> Value {
    json!({"projectId":p,"datasetId":d,"tableId":t})
}
fn table_path(d: &str, t: &str) -> Result<String> {
    Ok(format!(
        "datasets/{}/tables/{}",
        component(d)?,
        component(t)?
    ))
}
fn generation(v: &Value) -> Result<u64> {
    // ETags change on data writes. creationTime is stable across a stage load.
    let n = number(&v["creationTime"])?;
    if n == 0 {
        return Err(invalid());
    }
    Ok(n)
}

// Label values are lowercase and at most 63 bytes. Base32 preserves the
// case of user-generated IDs and dataset names across API round trips.
fn encode(labels: &mut Value, key: &str, s: &str) {
    let encoded = BASE32_NOPAD.encode(s.as_bytes()).to_ascii_lowercase();
    for (index, chunk) in encoded.as_bytes().chunks(60).enumerate() {
        labels[format!("{key}{index}")] = json!(String::from_utf8_lossy(chunk));
    }
}
fn decode(labels: &Value, key: &str) -> Result<String> {
    let mut encoded = String::new();
    for i in 0..4 {
        let Some(chunk) = labels.get(format!("{key}{i}")) else {
            break;
        };
        encoded.push_str(string(chunk)?);
    }
    let bytes = BASE32_NOPAD
        .decode(encoded.to_ascii_uppercase().as_bytes())
        .map_err(|_| invalid())?;
    String::from_utf8(bytes).map_err(|_| invalid())
}
fn labels(j: &BigQueryJobJournal, dataset: &str) -> Result<Value> {
    if !is_valid_publish_id(&j.publish_id) || !is_safe_identifier(dataset) {
        return Err(invalid());
    }
    let mut v = json!({
        "generation": j.stage_generation.to_string(),
        "rows": j.committed_rows.to_string(),
        "bytes": j.source_bytes.to_string()
    });
    for (key, hash) in [("fp", &j.fingerprint), ("sha", &j.content_sha256)] {
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        {
            return Err(invalid());
        }
        v[format!("{key}0")] = json!(&hash[..32]);
        v[format!("{key}1")] = json!(&hash[32..]);
    }
    encode(&mut v, "publish", &j.publish_id);
    encode(&mut v, "dataset", dataset);
    Ok(v)
}
fn journal(v: &Value, dataset: &str) -> Result<BigQueryJobJournal> {
    let hash = |k: &str| -> Result<String> {
        Ok(format!(
            "{}{}",
            string(&v[format!("{k}0")])?,
            string(&v[format!("{k}1")])?
        ))
    };
    let j = BigQueryJobJournal {
        publish_id: decode(v, "publish")?,
        fingerprint: hash("fp")?,
        content_sha256: hash("sha")?,
        stage_generation: number(&v["generation"])?,
        committed_rows: number(&v["rows"])?,
        source_bytes: number(&v["bytes"])?,
    };
    if labels(&j, dataset)? != *v {
        return Err(invalid());
    }
    Ok(j)
}
fn resource(
    p: &str,
    l: &str,
    id: &str,
    d: &str,
    j: &BigQueryJobJournal,
    mut config: Value,
) -> Result<Value> {
    config["labels"] = labels(j, d)?;
    Ok(json!({
        "jobReference": {
            "projectId": component(p)?,
            "location": component(l)?,
            "jobId": component(id)?
        },
        "configuration": config
    }))
}

fn record(job: &Value, p: &str, l: &str, id: &str) -> Result<BigQueryJobRecord> {
    let config = &job["configuration"];
    let labels = &config["labels"];
    let dataset = decode(labels, "dataset")?;
    let journal = journal(labels, &dataset)?;
    let table = match (config.get("query"), config.get("load"), config.get("copy")) {
        (Some(q), None, None) if q["query"] == "SELECT 1" && journal.stage_generation == 0 => {
            String::new()
        }
        (None, Some(op), None) | (None, None, Some(op)) if journal.stage_generation != 0 => {
            let dest = &op["destinationTable"];
            if dest["projectId"] != p || dest["datasetId"] != dataset {
                return Err(invalid());
            }
            let table = string(&dest["tableId"])?;
            // Recovery can follow a lost POST acknowledgement. Validate the
            // operation on lookup too, before accepting the journal as committed.
            if id.starts_with("archway_copy_") {
                let stage = BigQueryDestination::staging_table(table, &journal.publish_id)
                    .map_err(|_| invalid())?;
                if op["sourceTable"] != table_ref(p, &dataset, &stage)
                    || config.get("copy").is_none()
                {
                    return Err(invalid());
                }
            } else if id.starts_with("archway_load_")
                && (config.get("load").is_none()
                    || op["sourceFormat"] != "PARQUET"
                    || op["createDisposition"] != "CREATE_NEVER")
            {
                return Err(invalid());
            }
            table.to_owned()
        }
        _ => return Err(invalid()),
    };
    let outcome = if job["status"]["errorResult"].is_null() {
        BigQueryJobOutcome::Succeeded
    } else {
        BigQueryJobOutcome::Failed
    };
    Ok(BigQueryJobRecord {
        outcome,
        target: BigQueryJobTarget {
            project: p.into(),
            location: l.into(),
            dataset,
            table,
        },
        journal,
    })
}

impl LiveBigQueryTransport {
    pub fn builder(credentials: Value) -> BigQueryBuilder {
        BigQueryBuilder {
            credentials,
            origin: "https://bigquery.googleapis.com".into(),
            token_uri: None,
            poll_timeout: Duration::from_secs(900),
            upload_timeout: Duration::from_secs(3600),
            allow_http: false,
        }
    }
    pub fn new(credentials: Value) -> Result<Self> {
        Self::builder(credentials).build()
    }

    fn request(&mut self, p: &str, path: &str, op: Request<'_>) -> Result<Value> {
        block_on(self.request_async(p, path, op))
    }

    async fn request_async(&mut self, p: &str, path: &str, op: Request<'_>) -> Result<Value> {
        let kind = match op {
            Request::CreateTable(_) => RequestKind::CreateTable,
            Request::Copy(_) => RequestKind::Copy,
            _ => RequestKind::Metadata,
        };
        let url = format!(
            "{}/bigquery/v2/projects/{}/{}",
            self.origin,
            component(p)?,
            path
        );
        let token = self.auth.token(&self.client).await?;
        let res = send_checked(
            || {
                let request = match op {
                    Request::Get => self.client.get(&url),
                    Request::Post(body) | Request::CreateTable(body) | Request::Copy(body) => {
                        self.client.post(&url).json(body)
                    }
                    Request::DeleteIfMatch(tag) => {
                        self.client.delete(&url).header(header::IF_MATCH, tag)
                    }
                };
                Ok(request.bearer_auth(&token).timeout(Duration::from_secs(60)))
            },
            kind,
        )
        .await?;
        if res.status() == reqwest::StatusCode::CONFLICT {
            Err(Error::new(ConstraintViolation))
        } else if matches!(op, Request::DeleteIfMatch(_)) {
            Ok(Value::Null)
        } else {
            json_response(res).await.map_err(|e| {
                if kind == RequestKind::Copy {
                    Error::new(CommitUncertain)
                } else {
                    e
                }
            })
        }
    }
    fn metadata(&mut self, p: &str, d: &str, t: &str) -> Result<Value> {
        let v = self.request(p, &table_path(d, t)?, Request::Get)?;
        if v["tableReference"] != table_ref(p, d, t) {
            return Err(invalid());
        }
        Ok(v)
    }
    pub fn table_exists(&mut self, p: &str, d: &str, t: &str) -> Result<bool> {
        Ok(optional(self.metadata(p, d, t))?.is_some())
    }
    fn check_stage(&mut self, p: &str, d: &str, t: &str, g: u64) -> Result<()> {
        if self.table_generation(p, d, t)? != Some(g) {
            return Err(Error::new(ConstraintViolation));
        }
        Ok(())
    }
    fn poll(&mut self, p: &str, l: &str, id: &str) -> Result<Value> {
        let path = format!("jobs/{}?location={}", component(id)?, component(l)?);
        let mut delay = Duration::from_millis(100);
        block_on(async {
            tokio::time::timeout(self.poll_timeout, async {
                loop {
                    let job = self.request_async(p, &path, Request::Get).await?;
                    match string(&job["status"]["state"])? {
                        "DONE" => {
                            let reference = &job["jobReference"];
                            if reference["projectId"] != p
                                || reference["jobId"] != id
                                || !string(&reference["location"])?.eq_ignore_ascii_case(l)
                            {
                                return Err(invalid());
                            }
                            return Ok(job);
                        }
                        "RUNNING" | "PENDING" => {
                            tokio::time::sleep(delay).await;
                            delay = (delay * 2).min(Duration::from_secs(4));
                        }
                        _ => return Err(invalid()),
                    }
                }
            })
            .await
            .map_err(|_| Error::new(Timeout))?
        })
    }
    fn completed(&mut self, expected: &Value) -> Result<Value> {
        let r = &expected["jobReference"];
        let (p, l, id) = (
            string(&r["projectId"])?,
            string(&r["location"])?,
            string(&r["jobId"])?,
        );
        let job = self.poll(p, l, id)?;
        let config = &job["configuration"];
        // Only table publish jobs carry a replay journal. View DDL is independent.
        if let Some(labels) = expected["configuration"].get("labels") {
            record(&job, p, l, id)?;
            if config["labels"] != *labels {
                return Err(invalid());
            }
        }
        for kind in ["query", "load", "copy"] {
            if let Some(op) = expected["configuration"].get(kind) {
                for (key, value) in op.as_object().ok_or_else(invalid)? {
                    if config[kind][key] != *value {
                        return Err(invalid());
                    }
                }
            }
        }
        if !job["status"]["errorResult"].is_null() {
            return Err(Error::new(
                match job["status"]["errorResult"]["reason"].as_str() {
                    Some("accessDenied") => PermissionDenied,
                    Some("notFound") => TableNotFound,
                    Some("duplicate") => ConstraintViolation,
                    Some("timeout") => Timeout,
                    _ => TransportFailed,
                },
            ));
        }
        Ok(job)
    }
}

impl BigQueryTransport for LiveBigQueryTransport {
    fn ensure_dataset(&mut self, p: &str, l: &str, d: &str) -> Result<()> {
        let path = format!("datasets/{}", component(d)?);
        let reference = json!({"projectId":p,"datasetId":d});
        let v = match optional(self.request(p, &path, Request::Get))? {
            Some(v) => v,
            None => match self.request(
                p,
                "datasets",
                Request::Post(&json!({"datasetReference":reference,"location":l})),
            ) {
                Err(e) if e.code == ConstraintViolation => self.request(p, &path, Request::Get)?,
                result => result?,
            },
        };
        if v["datasetReference"] != reference || !string(&v["location"])?.eq_ignore_ascii_case(l) {
            return Err(invalid());
        }
        Ok(())
    }
    fn job(&mut self, p: &str, l: &str, id: &str) -> Result<Option<BigQueryJobRecord>> {
        optional(self.poll(p, l, id))?
            .map(|job| record(&job, p, l, id))
            .transpose()
    }
    fn run_ddl_query(&mut self, p: &str, l: &str, sql: &str) -> Result<()> {
        // Reuse this ID on HTTP retries, but never reuse a prior publish's DDL job.
        let mut nonce = [0; 16];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| Error::new(IoFailed))?;
        let job = json!({
            "jobReference": {
                "projectId": component(p)?,
                "location": component(l)?,
                "jobId": format!("archway_ddl_{}", BASE32_NOPAD.encode(&nonce))
            },
            "configuration": {"query": {"query": sql, "useLegacySql": false}}
        });
        if let Err(e) = self.request(p, "jobs", Request::Post(&job))
            && e.code != ConstraintViolation
        {
            return Err(e);
        }
        self.completed(&job)?;
        Ok(())
    }
    fn register_publish(
        &mut self,
        p: &str,
        l: &str,
        id: &str,
        r: &BigQueryJobRecord,
    ) -> Result<()> {
        let v = resource(
            p,
            l,
            id,
            &r.target.dataset,
            &r.journal,
            json!({"query":{"query":"SELECT 1","useLegacySql":false}}),
        )?;
        if record(&v, p, l, id)? != *r {
            return Err(invalid());
        }
        self.request(p, "jobs", Request::Post(&v))?;
        self.completed(&v)?;
        Ok(())
    }
    fn create_table(&mut self, p: &str, d: &str, t: &str) -> Result<u64> {
        let reference = table_ref(p, d, component(t)?);
        let path = format!("datasets/{}/tables", component(d)?);
        let v = self.request(
            p,
            &path,
            Request::CreateTable(&json!({"tableReference":reference})),
        )?;
        if v["tableReference"] != reference {
            return Err(invalid());
        }
        generation(&v)
    }
    fn table_generation(&mut self, p: &str, d: &str, t: &str) -> Result<Option<u64>> {
        optional(self.metadata(p, d, t))?
            .as_ref()
            .map(generation)
            .transpose()
    }
    fn table_row_count(&mut self, p: &str, d: &str, t: &str) -> Result<u64> {
        number(&self.metadata(p, d, t)?["numRows"])
    }
    fn delete_table(&mut self, p: &str, d: &str, t: &str, g: u64) -> Result<()> {
        let Some(meta) = optional(self.metadata(p, d, t))? else {
            return Ok(());
        };
        if generation(&meta)? != g {
            return Err(Error::new(ConstraintViolation));
        }
        let etag = string(&meta["etag"])?;
        if etag.contains(['*', ',']) || etag.trim() != etag {
            return Err(invalid());
        }
        // BigQuery returns the opaque value as a JSON string. HTTP entity tags
        // are quoted, even when the JSON value carries no quotes.
        let tag = if etag.starts_with('"') && etag.ends_with('"') {
            etag.to_owned()
        } else {
            format!("\"{etag}\"")
        };
        optional(self.request(p, &table_path(d, t)?, Request::DeleteIfMatch(&tag)))?;
        Ok(())
    }
    fn run_copy_job(&mut self, j: &BigQueryCopyJob) -> Result<()> {
        let (p, d) = (&j.project, &j.dataset);
        if j.source_generation == 0 || j.source_generation != j.journal.stage_generation {
            return Err(invalid());
        }
        let v = resource(
            p,
            &j.location,
            &j.job_id,
            d,
            &j.journal,
            json!({"copy":{
                "sourceTable":table_ref(p,d,&j.source_table),
                "destinationTable":table_ref(p,d,component(&j.destination_table)?),
                "writeDisposition":j.write_disposition.as_str()
            }}),
        )?;
        self.check_stage(p, d, &j.source_table, j.source_generation)?;
        match self.request(p, "jobs", Request::Copy(&v)) {
            Err(e) if e.code == ConstraintViolation => {
                self.completed(&v)
                    .map_err(|_| Error::new(CommitUncertain))?;
            }
            result => {
                result?;
                self.completed(&v)?;
            }
        }
        Ok(())
    }
    fn run_load_job(&mut self, j: &BigQueryLoadJob, path: &Path) -> Result<u64> {
        let (p, d, t) = (&j.project, &j.dataset, &j.table);
        if j.target_generation == 0
            || j.target_generation != j.journal.stage_generation
            || j.source_sha256 != j.journal.content_sha256
            || j.source_bytes != j.journal.source_bytes
            || j.expected_rows != j.journal.committed_rows
            || j.source_format != "PARQUET"
            || j.create_disposition != "CREATE_NEVER"
        {
            return Err(invalid());
        }
        let v = resource(
            p,
            &j.location,
            &j.job_id,
            d,
            &j.journal,
            json!({"load":{
                "destinationTable":table_ref(p,d,t),"sourceFormat":j.source_format,
                "writeDisposition":j.write_disposition.as_str(),"createDisposition":j.create_disposition
            }}),
        )?;
        let open_source = || {
            let file = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(path)
                .map_err(io)?;
            let meta = file.metadata().map_err(io)?;
            if !meta.is_file() || meta.len() != j.source_bytes {
                return Err(invalid());
            }
            Ok(file)
        };
        let mut file = open_source()?;
        let mut hash = Sha256::new();
        let mut buf = [0; 65536];
        loop {
            let n = file.read(&mut buf).map_err(io)?;
            if n == 0 {
                break;
            }
            hash.update(&buf[..n]);
        }
        if format!("{:x}", hash.finalize()) != j.source_sha256 {
            return Err(invalid());
        }
        drop(file);
        self.check_stage(p, d, t, j.target_generation)?;
        let url = format!(
            "{}/upload/bigquery/v2/projects/{p}/jobs?uploadType=multipart",
            self.origin
        );
        let boundary = format!("archway-{}", &j.source_sha256[..40]);
        let head = format!(
            "--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{v}\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n"
        );
        let tail = format!("\r\n--{boundary}--\r\n");
        let length = j.source_bytes + (head.len() + tail.len()) as u64;
        let conflict = block_on(async {
            let token = self.auth.token(&self.client).await?;
            // A client read timeout also runs while waiting for response headers,
            // even when the request body is still making progress.
            let progress = std::sync::Arc::new(tokio::sync::Notify::new());
            let upload = send_checked(
                || {
                    let progress = progress.clone();
                    let reader = tokio::fs::File::from_std(open_source()?);
                    let data = ReaderStream::with_capacity(
                        tokio::io::AsyncReadExt::take(reader, j.source_bytes),
                        65536,
                    );
                    // Withhold the multipart terminator until the exact bytes sent match the journal.
                    let mut digest = Sha256::new();
                    let expected = j.source_sha256.clone();
                    let end = tail.clone();
                    let verified = data
                        .map(Some)
                        .chain(stream::iter([None]))
                        .map(move |chunk| {
                            if let Some(chunk) = chunk {
                                let bytes = chunk?;
                                digest.update(&bytes);
                                progress.notify_one();
                                Ok(bytes)
                            } else if format!("{:x}", digest.finalize_reset()) == expected {
                                Ok(end.clone().into())
                            } else {
                                Err(std::io::Error::from(std::io::ErrorKind::InvalidData))
                            }
                        });
                    let stream = stream::iter([Ok(head.clone().into())]).chain(verified);
                    Ok(self
                        .client
                        .post(&url)
                        .bearer_auth(&token)
                        .header(
                            header::CONTENT_TYPE,
                            format!("multipart/related; boundary={boundary}"),
                        )
                        .header(header::CONTENT_LENGTH, length)
                        .timeout(self.upload_timeout)
                        .body(Body::wrap_stream(stream)))
                },
                RequestKind::Load,
            );
            tokio::pin!(upload);
            loop {
                tokio::select! {
                    response = &mut upload => return Ok(response?.status() == reqwest::StatusCode::CONFLICT),
                    _ = progress.notified() => (),
                    _ = tokio::time::sleep(Duration::from_secs(60)) => return Err(Error::new(Timeout)),
                }
            }
        })?;
        let done = self.completed(&v).map_err(|e| {
            if conflict {
                Error::new(ConstraintViolation)
            } else {
                e
            }
        })?;
        self.check_stage(p, d, t, j.target_generation)?;
        number(&done["statistics"]["load"]["outputRows"])
    }
}
