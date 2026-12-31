//! Offline end-to-end tests against a stateful loopback S3 / GCS + Iceberg REST mock (`axum`).
//!
//! The mock object server verifies the SigV4 `Authorization` signature and the
//! `x-amz-content-sha256` / `x-amz-checksum-sha256` payload hashes on every S3 request, and
//! the bearer token on every GCS request. The mock catalog implements `/v1/config`,
//! namespaces, table create / load and CAS commits with real requirement checking.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use archway_data_destinations::{
    DestinationBackend, DestinationCapability, DestinationPublishRequest,
};
use archway_data_lakehouse::object_store::{crc32c_base64, sha256_base64};
use archway_data_lakehouse::sigv4::{
    self, EMPTY_PAYLOAD_SHA256, SigningRequest, parse_authorization, sha256_hex, signatures_equal,
};
use archway_data_lakehouse::{
    CatalogConfig, Credentials, GcsConfig, HttpOptions, IcebergRestCatalog, LakehouseError,
    ObjectStore, PublishJournal, RemoteIcebergBackend, RemoteIcebergPublisher, RetryPolicy,
    S3Config,
};
use archway_data_manifest::DestinationSpec;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, Method, Uri};
use axum::response::Response;
use serde_json::{Value, json};

// Clearly synthetic test credentials (never real, never shaped like an AWS access key id).
const ACCESS_KEY: &str = "TESTACCESSKEY0001";
const SECRET_KEY: &str = "test-s3-secret-value-0001-do-not-use";
const SESSION_TOKEN: &str = "test-session-token-0001";
const CATALOG_TOKEN: &str = "test-catalog-bearer-token-0001";
const GCS_TOKEN: &str = "test-gcs-bearer-token-0001";
const REGION: &str = "us-east-1";
const WAREHOUSE: &str = "s3://lake-bucket/warehouse";
const CATALOG_WAREHOUSE: &str = "test-warehouse";
const PREFIX: &str = "wh-prefix";

// ------------------------------------------------------------------ mock state

#[derive(Default)]
struct Stored {
    body: Vec<u8>,
    sha_meta: Option<String>,
    /// Server-computed CRC32C (GCS objects only).
    crc32c: Option<String>,
}

#[derive(Default)]
struct ObjState {
    objects: HashMap<String, Stored>,
    sigv4_verified: u64,
    bearer_verified: u64,
    put_attempts: u64,
    get_attempts: u64,
    throttle_gets: u32,
    throttle_puts: u32,
    hostile: bool,
    /// GCS: report a wrong server-computed CRC32C on HEAD.
    gcs_corrupt_hash: bool,
}

/// One-shot catalog commit behaviour.
#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum CommitMode {
    #[default]
    Normal,
    /// Apply the commit, then answer HTTP 500.
    PersistThen500,
    /// Drop the commit on the floor, then answer HTTP 500.
    Drop500,
    /// Apply the commit, then answer HTTP 200 `{}`.
    PersistThen200Empty,
}

#[derive(Default)]
struct CatState {
    warehouse_seen: Option<String>,
    namespaces: BTreeSet<String>,
    tables: HashMap<(String, String), Value>,
    commits: Vec<Value>,
    race_next_commit: bool,
    race_schema_next_commit: bool,
    commit_mode: CommitMode,
    /// Keys merged into table metadata returned by `create_table`.
    create_overrides: Option<Value>,
    creates: Vec<Value>,
    hostile: bool,
    metadata_version: u64,
}

struct Mock {
    obj_url: String,
    cat_url: String,
    obj: Arc<Mutex<ObjState>>,
    cat: Arc<Mutex<CatState>>,
}

fn resp(status: u16, body: impl Into<Body>) -> Response {
    Response::builder()
        .status(status)
        .body(body.into())
        .unwrap()
}

fn json_resp(status: u16, v: &Value) -> Response {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(v.to_string()))
        .unwrap()
}

fn hostile_body(headers: &HeaderMap) -> String {
    format!(
        "<Error><Message>internal failure; Authorization={} secret={} token={} catalog={} gcs={}</Message></Error>",
        headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or(""),
        SECRET_KEY,
        SESSION_TOKEN,
        CATALOG_TOKEN,
        GCS_TOKEN
    )
}

fn verify_sigv4(method: &Method, uri: &Uri, headers: &HeaderMap, body: &[u8]) -> Result<(), u16> {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .ok_or(403u16)?;
    let parsed = parse_authorization(auth).ok_or(403u16)?;
    if parsed.access_key_id != ACCESS_KEY || parsed.region != REGION || parsed.service != "s3" {
        return Err(403);
    }
    for required in ["host", "x-amz-content-sha256", "x-amz-date"] {
        if !parsed.signed_headers.iter().any(|h| h == required) {
            return Err(403);
        }
    }
    let payload = headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
        .ok_or(400u16)?;
    let expected_payload = if body.is_empty() {
        EMPTY_PAYLOAD_SHA256.to_string()
    } else {
        sha256_hex(body)
    };
    if payload != expected_payload {
        return Err(400);
    }
    let token_present = headers.contains_key("x-amz-security-token");
    if token_present
        != parsed
            .signed_headers
            .iter()
            .any(|h| h == "x-amz-security-token")
    {
        return Err(403);
    }
    if token_present && headers["x-amz-security-token"] != SESSION_TOKEN {
        return Err(403);
    }
    let mut signed = Vec::new();
    for name in &parsed.signed_headers {
        let v = headers.get(name.as_str()).ok_or(403u16)?;
        signed.push((name.clone(), v.to_str().map_err(|_| 403u16)?.to_string()));
    }
    let amz_date = headers
        .get("x-amz-date")
        .and_then(|v| v.to_str().ok())
        .ok_or(403u16)?;
    if amz_date.get(..8) != Some(parsed.date.as_str()) {
        return Err(403);
    }
    let creds = Credentials::new(ACCESS_KEY, SECRET_KEY);
    let out = sigv4::sign(
        &creds,
        &SigningRequest {
            method: method.as_str(),
            canonical_uri: uri.path(),
            query: &[],
            headers: &signed,
            payload_sha256: payload,
            amz_date,
            region: REGION,
            service: "s3",
        },
    );
    if !signatures_equal(&out.signature, &parsed.signature) {
        return Err(403);
    }
    if method == Method::PUT {
        let checksum = headers
            .get("x-amz-checksum-sha256")
            .and_then(|v| v.to_str().ok())
            .ok_or(400u16)?;
        if checksum != sha256_base64(body) {
            return Err(400);
        }
    }
    Ok(())
}

async fn obj_handler(
    State(st): State<Arc<Mutex<ObjState>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut s = st.lock().unwrap();
    if s.hostile {
        return resp(500, hostile_body(&headers));
    }
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let gcs = auth.starts_with("Bearer ");
    let meta_header = if gcs {
        if auth != format!("Bearer {GCS_TOKEN}") {
            return resp(401, "");
        }
        s.bearer_verified += 1;
        "x-goog-meta-archway-sha256"
    } else {
        if let Err(code) = verify_sigv4(&method, &uri, &headers, &body) {
            return resp(code, "signature mismatch");
        }
        s.sigv4_verified += 1;
        "x-amz-meta-archway-sha256"
    };
    let key = uri.path().trim_start_matches('/').to_string();
    match method {
        Method::PUT => {
            s.put_attempts += 1;
            if s.throttle_puts > 0 {
                s.throttle_puts -= 1;
                return resp(503, "");
            }
            let conditional = if gcs {
                headers
                    .get("x-goog-if-generation-match")
                    .is_some_and(|v| v == "0")
            } else {
                headers.get("if-none-match").is_some_and(|v| v == "*")
            };
            if !conditional {
                return resp(400, "unconditional put refused by test server");
            }
            if s.objects.contains_key(&key) {
                return resp(412, "");
            }
            let crc32c = if gcs {
                // GCS validates the client CRC32C before storing anything.
                let server = crc32c_base64(&body);
                let client = headers
                    .get("x-goog-hash")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("crc32c="));
                if client != Some(server.as_str()) {
                    return resp(400, "BadDigest");
                }
                Some(server)
            } else {
                None
            };
            let sha_meta = headers
                .get(meta_header)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            s.objects.insert(
                key,
                Stored {
                    body: body.to_vec(),
                    sha_meta,
                    crc32c,
                },
            );
            resp(200, "")
        }
        Method::GET | Method::HEAD => {
            if method == Method::GET {
                s.get_attempts += 1;
                if s.throttle_gets > 0 {
                    s.throttle_gets -= 1;
                    return resp(503, "");
                }
            }
            match s.objects.get(&key) {
                None => resp(404, ""),
                Some(o) => {
                    let mut b = Response::builder().status(200);
                    if let Some(m) = &o.sha_meta {
                        b = b.header(meta_header, m.as_str());
                    }
                    if let Some(c) = &o.crc32c {
                        let c = if s.gcs_corrupt_hash {
                            crc32c_base64(b"corrupted")
                        } else {
                            c.clone()
                        };
                        b = b.header(
                            "x-goog-hash",
                            format!("md5=AAAAAAAAAAAAAAAAAAAAAA==,crc32c={c}"),
                        );
                    }
                    b.body(Body::from(o.body.clone())).unwrap()
                }
            }
        }
        _ => resp(405, ""),
    }
}

struct CatCtx {
    cat: Arc<Mutex<CatState>>,
    obj: Arc<Mutex<ObjState>>,
}

fn table_result(meta: &Value, version: u64) -> Value {
    let loc = meta["location"].as_str().unwrap_or("");
    json!({"metadata-location": format!("{loc}/metadata/{version:05}.metadata.json"), "metadata": meta})
}

fn main_ref(meta: &Value) -> Option<i64> {
    meta["refs"]["main"]["snapshot-id"].as_i64()
}

fn check_requirements(meta: &Value, reqs: &[Value]) -> Result<(), u16> {
    for r in reqs {
        let ok = match r["type"].as_str() {
            Some("assert-table-uuid") => r["uuid"] == meta["table-uuid"],
            Some("assert-ref-snapshot-id") => {
                if r["ref"] != "main" {
                    return Err(400);
                }
                main_ref(meta) == r["snapshot-id"].as_i64()
            }
            Some("assert-current-schema-id") => r["current-schema-id"] == meta["current-schema-id"],
            Some("assert-last-assigned-field-id") => {
                r["last-assigned-field-id"] == meta["last-column-id"]
            }
            Some("assert-default-spec-id") => r["default-spec-id"] == meta["default-spec-id"],
            _ => return Err(400),
        };
        if !ok {
            return Err(409);
        }
    }
    Ok(())
}

fn apply_updates(meta: &mut Value, updates: &[Value], obj: &ObjState) -> Result<(), u16> {
    let mut last_added_schema = None;
    for u in updates {
        match u["action"].as_str() {
            Some("add-schema") => {
                let schema = u["schema"].clone();
                last_added_schema = Some(schema["schema-id"].as_i64().ok_or(400u16)?);
                meta["schemas"].as_array_mut().ok_or(500u16)?.push(schema);
                meta["last-column-id"] = u["last-column-id"].clone();
            }
            Some("set-current-schema") => {
                let id = match u["schema-id"].as_i64() {
                    Some(-1) => last_added_schema.ok_or(400u16)?,
                    Some(id) => id,
                    None => return Err(400),
                };
                meta["current-schema-id"] = json!(id);
            }
            Some("add-snapshot") => {
                let snap = u["snapshot"].clone();
                let seq = snap["sequence-number"].as_i64().ok_or(400u16)?;
                if seq != meta["last-sequence-number"].as_i64().unwrap_or(0) + 1 {
                    return Err(400);
                }
                // The manifest list must already be durably stored.
                let list = snap["manifest-list"].as_str().ok_or(400u16)?;
                let key = list.strip_prefix("s3://").ok_or(400u16)?;
                if !obj.objects.contains_key(key) {
                    return Err(400);
                }
                if snap["parent-snapshot-id"].as_i64() != main_ref(meta) {
                    return Err(400);
                }
                meta["last-sequence-number"] = json!(seq);
                meta["snapshots"].as_array_mut().ok_or(500u16)?.push(snap);
            }
            Some("set-snapshot-ref") => {
                if u["ref-name"] != "main" || u["type"] != "branch" {
                    return Err(400);
                }
                let id = u["snapshot-id"].as_i64().ok_or(400u16)?;
                let known = meta["snapshots"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|s| s["snapshot-id"].as_i64() == Some(id)));
                if !known {
                    return Err(400);
                }
                meta["refs"]["main"] = json!({"snapshot-id": id, "type": "branch"});
                meta["current-snapshot-id"] = json!(id);
            }
            _ => return Err(400),
        }
    }
    Ok(())
}

fn inject_schema_change(meta: &mut Value) {
    let current = meta["current-schema-id"].as_i64().unwrap();
    let max = meta["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["schema-id"].as_i64())
        .max()
        .unwrap();
    let mut schema = meta["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["schema-id"].as_i64() == Some(current))
        .unwrap()
        .clone();
    schema["schema-id"] = json!(max + 1);
    meta["schemas"].as_array_mut().unwrap().push(schema);
    meta["current-schema-id"] = json!(max + 1);
}

fn inject_competing(meta: &mut Value) -> i64 {
    let competing = 4_242_424_242_i64;
    let seq = meta["last-sequence-number"].as_i64().unwrap_or(0) + 1;
    let parent = main_ref(meta);
    let schema_id = meta["current-schema-id"].clone();
    meta["snapshots"].as_array_mut().unwrap().push(json!({
        "snapshot-id": competing, "parent-snapshot-id": parent, "sequence-number": seq,
        "timestamp-ms": 1, "manifest-list": "s3://lake-bucket/warehouse/other.avro",
        "summary": {"operation": "append"}, "schema-id": schema_id
    }));
    meta["last-sequence-number"] = json!(seq);
    meta["refs"]["main"] = json!({"snapshot-id": competing, "type": "branch"});
    meta["current-snapshot-id"] = json!(competing);
    competing
}

async fn cat_handler(
    State(ctx): State<Arc<CatCtx>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut s = ctx.cat.lock().unwrap();
    if s.hostile {
        return json_resp(
            500,
            &json!({"error": {"message": hostile_body(&headers), "type": "ServerError", "code": 500}}),
        );
    }
    if headers.get("authorization").and_then(|v| v.to_str().ok())
        != Some(format!("Bearer {CATALOG_TOKEN}").as_str())
    {
        return json_resp(
            401,
            &json!({"error": {"message": "bad token", "type": "NotAuthorizedException", "code": 401}}),
        );
    }
    let path = uri.path().to_string();
    if path == "/v1/config" && method == Method::GET {
        s.warehouse_seen = uri.query().and_then(|q| {
            q.split('&')
                .find_map(|kv| kv.strip_prefix("warehouse="))
                .map(str::to_string)
        });
        return json_resp(
            200,
            &json!({"defaults": {"clients": "4"}, "overrides": {"prefix": PREFIX}}),
        );
    }
    let Some(rest) = path.strip_prefix(&format!("/v1/{PREFIX}/")) else {
        return resp(404, "");
    };
    let segs: Vec<&str> = rest.split('/').collect();
    let req: Value = if body.is_empty() {
        Value::Null
    } else {
        match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(_) => return resp(400, ""),
        }
    };
    match (method, segs.as_slice()) {
        (Method::GET, ["namespaces", ns]) => {
            if s.namespaces.contains(*ns) {
                json_resp(200, &json!({"namespace": [ns], "properties": {}}))
            } else {
                json_resp(
                    404,
                    &json!({"error": {"message": "no ns", "type": "NoSuchNamespaceException", "code": 404}}),
                )
            }
        }
        (Method::POST, ["namespaces"]) => {
            let ns = req["namespace"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join("%1F")
                })
                .unwrap_or_default();
            if !s.namespaces.insert(ns) {
                return json_resp(
                    409,
                    &json!({"error": {"message": "exists", "type": "AlreadyExistsException", "code": 409}}),
                );
            }
            json_resp(
                200,
                &json!({"namespace": req["namespace"], "properties": {}}),
            )
        }
        (Method::POST, ["namespaces", ns, "tables"]) => {
            if !s.namespaces.contains(*ns) {
                return resp(404, "");
            }
            let name = req["name"].as_str().unwrap_or("").to_string();
            let k = (ns.to_string(), name.clone());
            if s.tables.contains_key(&k) {
                return resp(409, "");
            }
            s.creates.push(req.clone());
            let mut schema = req["schema"].clone();
            schema["schema-id"] = json!(0);
            let last_col = schema["fields"]
                .as_array()
                .map(|f| f.iter().filter_map(|x| x["id"].as_i64()).max().unwrap_or(0))
                .unwrap_or(0);
            let meta = json!({
                "format-version": 2,
                "table-uuid": format!("00000000-0000-4000-8000-{:012}", s.tables.len() + 1),
                "location": req["location"],
                "last-sequence-number": 0,
                "last-updated-ms": 0,
                "last-column-id": last_col,
                "current-schema-id": 0,
                "schemas": [schema],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "properties": req["properties"],
                "current-snapshot-id": -1,
                "snapshots": [],
                "snapshot-log": [],
                "metadata-log": [],
                "refs": {}
            });
            let mut meta = meta;
            if let Some(Value::Object(o)) = &s.create_overrides {
                for (k, v) in o {
                    meta[k] = v.clone();
                }
            }
            s.metadata_version += 1;
            let out = table_result(&meta, s.metadata_version);
            s.tables.insert(k, meta);
            json_resp(200, &out)
        }
        (Method::GET, ["namespaces", ns, "tables", t]) => {
            let v = s.metadata_version;
            match s.tables.get(&(ns.to_string(), t.to_string())) {
                Some(meta) => json_resp(200, &table_result(meta, v)),
                None => json_resp(
                    404,
                    &json!({"error": {"message": "no table", "type": "NoSuchTableException", "code": 404}}),
                ),
            }
        }
        (Method::POST, ["namespaces", ns, "tables", t]) => {
            s.commits.push(req.clone());
            let race = std::mem::take(&mut s.race_next_commit);
            let race_schema = std::mem::take(&mut s.race_schema_next_commit);
            let mode = std::mem::take(&mut s.commit_mode);
            let k = (ns.to_string(), t.to_string());
            let Some(mut meta) = s.tables.get(&k).cloned() else {
                return resp(404, "");
            };
            if race {
                inject_competing(&mut meta);
                s.tables.insert(k.clone(), meta.clone());
            }
            if race_schema {
                inject_schema_change(&mut meta);
                s.tables.insert(k.clone(), meta.clone());
            }
            if mode == CommitMode::Drop500 {
                return resp(500, "");
            }
            let reqs = req["requirements"].as_array().cloned().unwrap_or_default();
            if let Err(code) = check_requirements(&meta, &reqs) {
                return json_resp(
                    code,
                    &json!({"error": {"message": "Requirement failed: branch main has changed", "type": "CommitFailedException", "code": code}}),
                );
            }
            let updates = req["updates"].as_array().cloned().unwrap_or_default();
            let obj = ctx.obj.lock().unwrap();
            if let Err(code) = apply_updates(&mut meta, &updates, &obj) {
                return resp(code, "");
            }
            drop(obj);
            s.metadata_version += 1;
            let out = table_result(&meta, s.metadata_version);
            s.tables.insert(k, meta);
            match mode {
                CommitMode::PersistThen500 => resp(500, ""),
                CommitMode::PersistThen200Empty => json_resp(200, &json!({})),
                _ => json_resp(200, &out),
            }
        }
        _ => resp(404, ""),
    }
}

fn start_mock() -> Mock {
    let obj = Arc::new(Mutex::new(ObjState::default()));
    let cat = Arc::new(Mutex::new(CatState::default()));
    let (tx, rx) = std::sync::mpsc::channel();
    let (o2, c2) = (obj.clone(), cat.clone());
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            tx.send((l1.local_addr().unwrap(), l2.local_addr().unwrap()))
                .unwrap();
            let obj_app = Router::new().fallback(obj_handler).with_state(o2.clone());
            let cat_app = Router::new()
                .fallback(cat_handler)
                .with_state(Arc::new(CatCtx { cat: c2, obj: o2 }));
            let (a, b) = tokio::join!(axum::serve(l1, obj_app), axum::serve(l2, cat_app));
            a.unwrap();
            b.unwrap();
        });
    });
    let (a1, a2) = rx.recv_timeout(Duration::from_secs(10)).unwrap();
    Mock {
        obj_url: format!("http://{a1}"),
        cat_url: format!("http://{a2}"),
        obj,
        cat,
    }
}

// ------------------------------------------------------------------ helpers

fn http_opts() -> HttpOptions {
    HttpOptions {
        allow_insecure_loopback_for_tests: true,
        timeout: Duration::from_secs(30),
        connect_timeout: Duration::from_secs(5),
        retry: RetryPolicy {
            max_attempts: 3,
            base_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(20),
        },
    }
}

fn s3_store(m: &Mock) -> ObjectStore {
    ObjectStore::s3(
        WAREHOUSE,
        S3Config::custom(
            m.obj_url.clone(),
            REGION,
            Credentials::new(ACCESS_KEY, SECRET_KEY).with_session_token(SESSION_TOKEN),
        ),
        http_opts(),
    )
    .unwrap()
}

fn catalog(m: &Mock) -> IcebergRestCatalog {
    IcebergRestCatalog::connect(CatalogConfig {
        uri: m.cat_url.clone(),
        warehouse: Some(CATALOG_WAREHOUSE.into()),
        token: Some(CATALOG_TOKEN.into()),
        http: http_opts(),
    })
    .unwrap()
}

fn publisher(m: &Mock) -> RemoteIcebergPublisher {
    RemoteIcebergPublisher::new(
        catalog(m),
        s3_store(m),
        PublishJournal::ephemeral_in_memory(),
    )
}

fn durable_publisher(m: &Mock, journal: &Path) -> RemoteIcebergPublisher {
    RemoteIcebergPublisher::new(
        catalog(m),
        s3_store(m),
        PublishJournal::open(journal).unwrap(),
    )
}

fn make_source(dir: &Path, name: &str, sql: &str) -> PathBuf {
    let p = dir.canonicalize().unwrap().join(name);
    let con = duckdb::Connection::open(&p).unwrap();
    con.execute_batch(sql).unwrap();
    drop(con);
    p
}

const V1_SQL: &str =
    "CREATE TABLE orders (id INTEGER NOT NULL, amount DECIMAL(12,2), note VARCHAR);
     INSERT INTO orders VALUES (1, 10.50, 'a'), (2, 20.25, NULL), (3, 30.00, 'c');";

fn object_count(m: &Mock) -> usize {
    m.obj.lock().unwrap().objects.len()
}

fn commit_requirement(commit: &Value, ty: &str) -> Option<Value> {
    commit["requirements"]
        .as_array()?
        .iter()
        .find(|r| r["type"] == ty)
        .cloned()
}

fn assert_no_secrets(text: &str) {
    for s in [
        SECRET_KEY,
        SESSION_TOKEN,
        CATALOG_TOKEN,
        GCS_TOKEN,
        "Authorization=",
        "AWS4-HMAC-SHA256 Credential",
        "Signature=",
    ] {
        assert!(!text.contains(s), "leaked {s:?} in {text}");
    }
}

fn parquet_field_ids(dir: &Path, body: &[u8]) -> Vec<(String, i64)> {
    let pq = dir.join(format!("check-{}.parquet", &sha256_hex(body)[..12]));
    std::fs::write(&pq, body).unwrap();
    let con = duckdb::Connection::open_in_memory().unwrap();
    let mut stmt = con
        .prepare(&format!(
            "SELECT name, field_id FROM parquet_schema('{}') WHERE field_id IS NOT NULL",
            pq.display()
        ))
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// A decoded Avro Object Container File.
struct Ocf {
    meta: HashMap<String, String>,
    records: Vec<Value>,
}

fn avro_long(b: &[u8], pos: &mut usize) -> i64 {
    let (mut z, mut shift) = (0u64, 0);
    loop {
        let byte = b[*pos];
        *pos += 1;
        z |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    ((z >> 1) as i64) ^ -((z & 1) as i64)
}

fn avro_bytes<'a>(b: &'a [u8], pos: &mut usize) -> &'a [u8] {
    let n = usize::try_from(avro_long(b, pos)).unwrap();
    let out = &b[*pos..*pos + n];
    *pos += n;
    out
}

fn avro_decode(schema: &Value, b: &[u8], pos: &mut usize) -> Value {
    match schema {
        Value::String(t) => match t.as_str() {
            "null" => Value::Null,
            "boolean" => {
                *pos += 1;
                json!(b[*pos - 1] != 0)
            }
            "int" | "long" => json!(avro_long(b, pos)),
            "string" => json!(std::str::from_utf8(avro_bytes(b, pos)).unwrap()),
            "bytes" => json!(hex_lower(avro_bytes(b, pos))),
            other => panic!("unsupported avro type {other}"),
        },
        Value::Array(branches) => {
            let i = usize::try_from(avro_long(b, pos)).unwrap();
            avro_decode(&branches[i], b, pos)
        }
        Value::Object(o) => match o["type"].as_str() {
            Some("record") => {
                let mut out = serde_json::Map::new();
                for f in o["fields"].as_array().unwrap() {
                    let v = avro_decode(&f["type"], b, pos);
                    out.insert(f["name"].as_str().unwrap().to_string(), v);
                }
                Value::Object(out)
            }
            Some("array") => {
                let mut items = Vec::new();
                loop {
                    let mut n = avro_long(b, pos);
                    if n == 0 {
                        break;
                    }
                    if n < 0 {
                        n = -n;
                        avro_long(b, pos);
                    }
                    for _ in 0..n {
                        items.push(avro_decode(&o["items"], b, pos));
                    }
                }
                Value::Array(items)
            }
            _ => avro_decode(&o["type"], b, pos),
        },
        other => panic!("bad avro schema {other}"),
    }
}

fn hex_lower(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Strictly decode an OCF: magic, metadata, sync, every block, trailing sync, no slack.
fn decode_ocf(b: &[u8]) -> Ocf {
    assert_eq!(&b[..4], b"Obj\x01");
    let mut pos = 4;
    let mut meta = HashMap::new();
    loop {
        let n = avro_long(b, &mut pos);
        if n == 0 {
            break;
        }
        for _ in 0..n {
            let k = std::str::from_utf8(avro_bytes(b, &mut pos))
                .unwrap()
                .to_string();
            let v = std::str::from_utf8(avro_bytes(b, &mut pos))
                .unwrap()
                .to_string();
            meta.insert(k, v);
        }
    }
    let sync = b[pos..pos + 16].to_vec();
    pos += 16;
    assert_eq!(meta["avro.codec"], "null");
    let schema: Value = serde_json::from_str(&meta["avro.schema"]).unwrap();
    let mut records = Vec::new();
    while pos < b.len() {
        let count = avro_long(b, &mut pos);
        let size = usize::try_from(avro_long(b, &mut pos)).unwrap();
        let end = pos + size;
        for _ in 0..count {
            records.push(avro_decode(&schema, b, &mut pos));
        }
        assert_eq!(pos, end, "block size mismatch");
        assert_eq!(&b[pos..pos + 16], sync.as_slice(), "sync marker mismatch");
        pos += 16;
    }
    assert_eq!(pos, b.len());
    Ocf { meta, records }
}

fn stored(m: &Mock, uri: &str) -> Vec<u8> {
    let key = uri.strip_prefix("s3://").unwrap();
    m.obj.lock().unwrap().objects[key].body.clone()
}

fn puts(m: &Mock) -> u64 {
    m.obj.lock().unwrap().put_attempts
}

fn commits(m: &Mock) -> usize {
    m.cat.lock().unwrap().commits.len()
}

fn orders_meta(m: &Mock) -> Value {
    m.cat.lock().unwrap().tables[&("shop".to_string(), "orders".to_string())].clone()
}

fn with_orders_meta(m: &Mock, f: impl FnOnce(&mut Value)) {
    let mut s = m.cat.lock().unwrap();
    f(s.tables
        .get_mut(&("shop".to_string(), "orders".to_string()))
        .unwrap());
}

fn snapshot_for(meta: &Value, publish_id: &str) -> Option<i64> {
    meta["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["summary"]["archway.publish-id"] == publish_id)
        .and_then(|s| s["snapshot-id"].as_i64())
}

fn req(src: &Path, publish_id: &str) -> DestinationPublishRequest {
    DestinationPublishRequest::new("shop", src).with_publish_id(publish_id)
}

const V2_SQL: &str =
    "CREATE TABLE orders (id INTEGER NOT NULL, amount DECIMAL(12,2), note VARCHAR);
     INSERT INTO orders VALUES (1, 10.50, 'a'), (2, 20.25, NULL), (3, 30.00, 'c'), (4, 1.00, 'd');";

const V3_SQL: &str =
    "CREATE TABLE orders (id INTEGER NOT NULL, amount DECIMAL(12,2), note VARCHAR);
     INSERT INTO orders VALUES (7, 70.00, 'b');";

// ------------------------------------------------------------------ tests

#[test]
fn s3_object_store_sigv4_put_get_head_and_conditional_create() {
    let m = start_mock();
    let store = s3_store(&m);
    let key = "warehouse/test/obj.bin";
    let put = store.put_if_absent(key, b"hello lakehouse").unwrap();
    assert_eq!(put.uri, "s3://lake-bucket/warehouse/test/obj.bin");
    assert_eq!(put.sha256, sha256_hex(b"hello lakehouse"));
    assert_eq!(
        store.get_verified(key, &put.sha256).unwrap(),
        b"hello lakehouse"
    );
    let meta = store.head(key).unwrap().unwrap();
    assert_eq!(meta.content_length, 15);
    assert_eq!(meta.sha256.as_deref(), Some(put.sha256.as_str()));
    assert!(store.head("warehouse/test/missing").unwrap().is_none());
    // Conditional create never overwrites; 412 surfaces as PreconditionFailed.
    let err = store.put_if_absent(key, b"other").unwrap_err();
    assert!(
        matches!(err, LakehouseError::PreconditionFailed { status: 412, .. }),
        "{err:?}"
    );
    assert_eq!(store.get(key).unwrap(), b"hello lakehouse");
    // Every request (put, head, get, head, head, put, get) was SigV4-verified.
    assert!(m.obj.lock().unwrap().sigv4_verified >= 7);
    // A wrong secret is rejected by the verifying server.
    let bad = ObjectStore::s3(
        WAREHOUSE,
        S3Config::custom(
            m.obj_url.clone(),
            REGION,
            Credentials::new(ACCESS_KEY, "wrong-secret"),
        ),
        http_opts(),
    )
    .unwrap();
    assert!(matches!(
        bad.get(key).unwrap_err(),
        LakehouseError::AuthRejected { status: 403, .. }
    ));
    // Keys outside the warehouse prefix or with traversal are refused client-side.
    assert!(matches!(
        store.put_if_absent("other/x", b"x").unwrap_err(),
        LakehouseError::InvalidLocation(_)
    ));
    assert!(store.get("warehouse/../etc").is_err());
}

#[test]
fn retries_only_idempotent_reads_on_429_503() {
    let m = start_mock();
    let store = s3_store(&m);
    store.put_if_absent("warehouse/r/a", b"abc").unwrap();
    m.obj.lock().unwrap().throttle_gets = 2;
    assert_eq!(store.get("warehouse/r/a").unwrap(), b"abc");
    assert_eq!(m.obj.lock().unwrap().get_attempts, 3);
    m.obj.lock().unwrap().throttle_gets = 10;
    assert!(matches!(
        store.get("warehouse/r/a").unwrap_err(),
        LakehouseError::Unavailable {
            status: 503,
            attempts: 3,
            ..
        }
    ));
    // PUTs are never retried.
    let before = m.obj.lock().unwrap().put_attempts;
    m.obj.lock().unwrap().throttle_puts = 1;
    assert!(matches!(
        store.put_if_absent("warehouse/r/b", b"x").unwrap_err(),
        LakehouseError::Unavailable { attempts: 1, .. }
    ));
    assert_eq!(m.obj.lock().unwrap().put_attempts, before + 1);
}

#[test]
fn gcs_bearer_put_get_head_with_generation_precondition() {
    let m = start_mock();
    let store = ObjectStore::gcs(
        "gs://gcs-bucket/lake",
        GcsConfig::new(GCS_TOKEN).with_endpoint(m.obj_url.clone()),
        http_opts(),
    )
    .unwrap();
    let put = store
        .put_if_absent("lake/t/data.parquet", b"PAR1xxPAR1")
        .unwrap();
    assert_eq!(put.uri, "gs://gcs-bucket/lake/t/data.parquet");
    assert_eq!(
        store
            .get_verified("lake/t/data.parquet", &put.sha256)
            .unwrap(),
        b"PAR1xxPAR1"
    );
    assert!(matches!(
        store
            .put_if_absent("lake/t/data.parquet", b"zz")
            .unwrap_err(),
        LakehouseError::PreconditionFailed { .. }
    ));
    assert!(m.obj.lock().unwrap().bearer_verified >= 4);
    let meta = store.head("lake/t/data.parquet").unwrap().unwrap();
    assert_eq!(
        meta.gcs_crc32c.as_deref(),
        Some(crc32c_base64(b"PAR1xxPAR1").as_str())
    );
    // A server-reported CRC32C that disagrees with the uploaded bytes fails closed.
    m.obj.lock().unwrap().gcs_corrupt_hash = true;
    assert!(matches!(
        store
            .put_if_absent("lake/t/other.parquet", b"abc")
            .unwrap_err(),
        LakehouseError::ChecksumMismatch { .. }
    ));
    m.obj.lock().unwrap().gcs_corrupt_hash = false;
    assert!(
        m.obj
            .lock()
            .unwrap()
            .objects
            .contains_key("gcs-bucket/lake/t/data.parquet")
    );
}

#[test]
fn iceberg_rest_publish_v1_then_incremental_v2_cas_commit() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let src = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let p = publisher(&m);
    assert_eq!(p.catalog().settings().prefix.as_deref(), Some(PREFIX));
    assert_eq!(p.catalog().settings().defaults["clients"], "4");

    let r1 = p
        .publish(&DestinationPublishRequest::new("shop", &src).with_publish_id("pub-1"))
        .unwrap();
    assert_eq!(
        m.cat.lock().unwrap().warehouse_seen.as_deref(),
        Some(CATALOG_WAREHOUSE)
    );
    assert_eq!(r1.schema, "archway.destination-publish/1");
    assert_eq!(r1.namespace_outcome, "created");
    assert_eq!(r1.tables_published, vec!["orders"]);
    assert_eq!(r1.rows_exported, 3);
    let t1 = &r1.tables[0];
    assert!(t1.created);
    assert_eq!(t1.previous_snapshot_id, None);
    assert_eq!(t1.sequence_number, 1);
    assert!(
        t1.data_file
            .starts_with("s3://lake-bucket/warehouse/shop/orders/data/")
    );
    assert_eq!(r1.checksums.len(), 3);
    assert!(r1.bytes_written > 0);

    // Stored objects: Parquet magic, Avro OCF magic, checksums match the receipt.
    {
        let o = m.obj.lock().unwrap();
        let mut parquet = 0;
        let mut avro = 0;
        for (k, v) in &o.objects {
            if k.ends_with(".parquet") {
                assert_eq!(&v.body[..4], b"PAR1");
                assert_eq!(&v.body[v.body.len() - 4..], b"PAR1");
                parquet += 1;
            } else if k.ends_with(".avro") {
                assert_eq!(&v.body[..4], b"Obj\x01");
                avro += 1;
            }
            let uri = format!("s3://{k}");
            assert_eq!(r1.checksums.get(&uri), Some(&sha256_hex(&v.body)));
        }
        assert_eq!((parquet, avro), (1, 2));
        assert!(o.sigv4_verified >= 6);
        // Parquet carries the Iceberg field ids.
        let data_key = t1.data_file.strip_prefix("s3://").unwrap();
        let pq = dir.path().join("check.parquet");
        std::fs::write(&pq, &o.objects[data_key].body).unwrap();
        let con = duckdb::Connection::open_in_memory().unwrap();
        let mut stmt = con
            .prepare(&format!(
                "SELECT name, field_id FROM parquet_schema('{}') WHERE field_id IS NOT NULL ORDER BY field_id",
                pq.display()
            ))
            .unwrap();
        let ids: Vec<(String, i64)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            ids,
            vec![("id".into(), 1), ("amount".into(), 2), ("note".into(), 3)]
        );
    }
    // Both Avro files decode cleanly and agree with the receipt.
    let manifest = decode_ocf(&stored(&m, &t1.manifest));
    assert_eq!(manifest.meta["partition-spec-id"], "0");
    assert_eq!(manifest.meta["format-version"], "2");
    assert_eq!(manifest.meta["content"], "data");
    assert_eq!(manifest.records.len(), 1);
    let e = &manifest.records[0];
    assert_eq!(e["status"], 1);
    assert_eq!(e["snapshot_id"], t1.snapshot_id);
    assert_eq!(e["sequence_number"], 1);
    assert_eq!(e["data_file"]["file_path"], json!(t1.data_file));
    assert_eq!(e["data_file"]["file_format"], "PARQUET");
    assert_eq!(e["data_file"]["record_count"], 3);
    assert_eq!(e["data_file"]["file_size_in_bytes"], t1.data_bytes);
    let list = decode_ocf(&stored(&m, &t1.manifest_list));
    assert_eq!(list.meta["snapshot-id"], t1.snapshot_id.to_string());
    assert_eq!(list.meta["parent-snapshot-id"], "null");
    assert_eq!(list.records.len(), 1);
    let l = &list.records[0];
    assert_eq!(l["manifest_path"], json!(t1.manifest));
    assert_eq!(l["manifest_length"], t1.manifest_bytes);
    assert_eq!(l["partition_spec_id"], 0);
    assert_eq!(l["added_snapshot_id"], t1.snapshot_id);
    assert_eq!(l["added_files_count"], 1);
    assert_eq!(l["added_rows_count"], 3);
    assert_eq!(l["partitions"], Value::Null);
    // Table creation requested Iceberg v2 explicitly.
    assert_eq!(
        m.cat.lock().unwrap().creates[0]["properties"]["format-version"],
        "2"
    );

    // v2: incremental snapshot asserting the v1 snapshot as the CAS precondition.
    let src2 = make_source(
        dir.path(),
        "v2.duckdb",
        "CREATE TABLE orders (id INTEGER NOT NULL, amount DECIMAL(12,2), note VARCHAR);
         INSERT INTO orders VALUES (1, 10.50, 'a'), (2, 20.25, NULL), (3, 30.00, 'c'), (4, 1.00, 'd');",
    );
    let r2 = p
        .publish(&DestinationPublishRequest::new("shop", &src2).with_publish_id("pub-2"))
        .unwrap();
    assert_eq!(r2.namespace_outcome, "existing");
    let t2 = &r2.tables[0];
    assert!(!t2.created && !t2.schema_evolved);
    assert_eq!(t2.previous_snapshot_id, Some(t1.snapshot_id));
    assert_eq!(t2.sequence_number, 2);
    assert_eq!(t2.table_uuid, t1.table_uuid);
    assert_eq!(r2.rows_exported, 4);

    let cat = m.cat.lock().unwrap();
    assert_eq!(cat.commits.len(), 2);
    assert_eq!(
        commit_requirement(&cat.commits[0], "assert-ref-snapshot-id").unwrap(),
        json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null})
    );
    assert_eq!(
        commit_requirement(&cat.commits[1], "assert-ref-snapshot-id").unwrap(),
        json!({"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": t1.snapshot_id})
    );
    assert_eq!(
        commit_requirement(&cat.commits[1], "assert-table-uuid").unwrap()["uuid"],
        json!(t1.table_uuid)
    );
    let actions: Vec<&str> = cat.commits[1]["updates"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|u| u["action"].as_str())
        .collect();
    assert_eq!(actions, vec!["add-snapshot", "set-snapshot-ref"]);
    let meta = &cat.tables[&("shop".to_string(), "orders".to_string())];
    assert_eq!(main_ref(meta), Some(t2.snapshot_id));
    assert_eq!(meta["snapshots"].as_array().unwrap().len(), 2);
    assert_eq!(meta["last-sequence-number"], 2);
    let summary = &meta["snapshots"][1]["summary"];
    assert_eq!(summary["operation"], "overwrite");
    assert_eq!(summary["added-records"], "4");
    assert_eq!(summary["archway.publish-id"], "pub-2");
    assert_eq!(summary["archway.rows-exported"], "4");
    assert_eq!(
        summary["archway.bytes-written"],
        r2.bytes_written.to_string()
    );
    assert_eq!(
        summary["archway.request-fingerprint"],
        json!(r2.request_fingerprint)
    );
    assert_eq!(r2.request_fingerprint.len(), 64);
    // Every commit asserts the planned schema and default spec.
    assert_eq!(
        commit_requirement(&cat.commits[1], "assert-current-schema-id").unwrap(),
        json!({"type": "assert-current-schema-id", "current-schema-id": 0})
    );
    assert_eq!(
        commit_requirement(&cat.commits[1], "assert-default-spec-id").unwrap(),
        json!({"type": "assert-default-spec-id", "default-spec-id": 0})
    );
    drop(cat);

    // The projected DestinationPublishReceipt is archway.destination-publish/1.
    let d = r2.to_destination_receipt();
    assert_eq!(d.destination_kind, "iceberg");
    assert_eq!(d.snapshot_id, t2.snapshot_id.to_string());
    assert_eq!(d.publish_id, "pub-2");
    let text = serde_json::to_string(&r2).unwrap();
    assert_no_secrets(&text);
    assert!(!text.contains(ACCESS_KEY));
}

#[test]
fn concurrent_cas_conflict_fails_closed_without_overwrite() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let src = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let p = publisher(&m);
    let r1 = p
        .publish(&DestinationPublishRequest::new("shop", &src).with_publish_id("pub-1"))
        .unwrap();
    let ns = vec!["shop".to_string()];

    // Race: a competing writer commits between our load and our commit.
    m.cat.lock().unwrap().race_next_commit = true;
    let err = p
        .publish(&DestinationPublishRequest::new("shop", &src).with_publish_id("pub-2"))
        .unwrap_err();
    assert_eq!(
        err,
        LakehouseError::CommitConflict {
            table: "shop.orders".into()
        }
    );
    assert_eq!(err.code(), "lakehouse_commit_conflict");
    {
        let cat = m.cat.lock().unwrap();
        let meta = &cat.tables[&("shop".to_string(), "orders".to_string())];
        assert_eq!(
            main_ref(meta),
            Some(4_242_424_242),
            "competing snapshot preserved"
        );
        assert!(
            !meta["snapshots"]
                .as_array()
                .unwrap()
                .iter()
                .any(|s| s["summary"]["archway.publish-id"] == "pub-2"),
            "conflicting snapshot must not be added"
        );
    }

    // Direct catalog CAS with a stale precondition also yields CommitConflict.
    let cat = catalog(&m);
    let stale = cat.load_table(&ns, "orders").unwrap().unwrap();
    {
        let mut s = m.cat.lock().unwrap();
        let meta = s
            .tables
            .get_mut(&("shop".to_string(), "orders".to_string()))
            .unwrap();
        meta["refs"]["main"]["snapshot-id"] = json!(r1.tables[0].snapshot_id + 1);
    }
    let err = cat
        .commit_table(
            &ns,
            "orders",
            &[
                archway_data_lakehouse::iceberg_rest::assert_table_uuid(&stale.table_uuid),
                archway_data_lakehouse::iceberg_rest::assert_ref_snapshot_id(
                    "main",
                    stale.main_snapshot_id,
                ),
            ],
            &[],
        )
        .unwrap_err();
    assert!(matches!(err, LakehouseError::CommitConflict { .. }));
    // Mapped through the destination layer it stays a fail-closed catalog error.
    let d = err.into_destination_error("pub-3");
    assert_eq!(d.diagnostic_code(), "destination_catalog_failed");
}

#[test]
fn schema_evolution_widening_and_reorder_ok_incompatible_fails_before_upload() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    let src1 = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let r1 = p
        .publish(&DestinationPublishRequest::new("shop", &src1).with_publish_id("pub-1"))
        .unwrap();

    // Legal: INT -> BIGINT widening plus reordered columns.
    let src2 = make_source(
        dir.path(),
        "v2.duckdb",
        "CREATE TABLE orders (note VARCHAR, amount DECIMAL(12,2), id BIGINT NOT NULL);
         INSERT INTO orders VALUES ('x', 5.00, 9000000000);",
    );
    let r2 = p
        .publish(&DestinationPublishRequest::new("shop", &src2).with_publish_id("pub-2"))
        .unwrap();
    let t2 = &r2.tables[0];
    assert!(t2.schema_evolved);
    assert_eq!(t2.schema_id, 1);
    assert_eq!(t2.previous_snapshot_id, Some(r1.tables[0].snapshot_id));
    {
        let cat = m.cat.lock().unwrap();
        let commit = cat.commits.last().unwrap();
        let actions: Vec<&str> = commit["updates"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|u| u["action"].as_str())
            .collect();
        assert_eq!(
            actions,
            vec![
                "add-schema",
                "set-current-schema",
                "add-snapshot",
                "set-snapshot-ref"
            ]
        );
        assert!(commit_requirement(commit, "assert-current-schema-id").is_some());
        let schema = &commit["updates"][0]["schema"];
        let fields: Vec<(String, i64, String)> = schema["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                (
                    f["name"].as_str().unwrap().to_string(),
                    f["id"].as_i64().unwrap(),
                    f["type"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        assert_eq!(
            fields,
            vec![
                ("note".into(), 3, "string".into()),
                ("amount".into(), 2, "decimal(12, 2)".into()),
                ("id".into(), 1, "long".into()),
            ]
        );
        let meta = &cat.tables[&("shop".to_string(), "orders".to_string())];
        assert_eq!(meta["current-schema-id"], 1);
    }
    // The reordered Parquet footer carries the *original* field ids in the new order.
    assert_eq!(
        parquet_field_ids(dir.path(), &stored(&m, &t2.data_file)),
        vec![("note".into(), 3), ("amount".into(), 2), ("id".into(), 1)]
    );
    let manifest = decode_ocf(&stored(&m, &t2.manifest));
    assert_eq!(manifest.meta["schema-id"], "1");
    assert_eq!(manifest.records[0]["data_file"]["record_count"], 1);
    let list = decode_ocf(&stored(&m, &t2.manifest_list));
    assert_eq!(
        list.meta["parent-snapshot-id"],
        r1.tables[0].snapshot_id.to_string()
    );
    assert_eq!(list.records[0]["sequence_number"], 2);

    // Illegal: INT/BIGINT -> VARCHAR fails closed before any object-store write.
    let before_objects = object_count(&m);
    let before_puts = m.obj.lock().unwrap().put_attempts;
    let before_commits = m.cat.lock().unwrap().commits.len();
    let src3 = make_source(
        dir.path(),
        "v3.duckdb",
        "CREATE TABLE orders (id VARCHAR, amount DECIMAL(12,2), note VARCHAR);
         INSERT INTO orders VALUES ('abc', 1.00, 'z');",
    );
    let err = p
        .publish(&DestinationPublishRequest::new("shop", &src3).with_publish_id("pub-3"))
        .unwrap_err();
    assert_eq!(
        err,
        LakehouseError::SchemaIncompatible {
            table: "orders".into(),
            column: "id".into(),
            from: "long".into(),
            to: "string".into(),
        }
    );
    assert_eq!(object_count(&m), before_objects);
    assert_eq!(m.obj.lock().unwrap().put_attempts, before_puts);
    assert_eq!(m.cat.lock().unwrap().commits.len(), before_commits);
}

#[test]
fn hostile_error_bodies_never_leak_secrets() {
    let m = start_mock();
    let store = s3_store(&m);
    let cat = catalog(&m);
    m.obj.lock().unwrap().hostile = true;
    m.cat.lock().unwrap().hostile = true;

    let mut errors: Vec<LakehouseError> = vec![
        store.put_if_absent("warehouse/x/y", b"data").unwrap_err(),
        store.get("warehouse/x/y").unwrap_err(),
        store.head("warehouse/x/y").unwrap_err(),
        cat.load_table(&["shop".into()], "orders").unwrap_err(),
        cat.ensure_namespace(&["shop".into()]).unwrap_err(),
        cat.commit_table(&["shop".into()], "orders", &[], &[])
            .unwrap_err(),
    ];
    errors.push(
        IcebergRestCatalog::connect(CatalogConfig {
            uri: m.cat_url.clone(),
            warehouse: Some(CATALOG_WAREHOUSE.into()),
            token: Some(CATALOG_TOKEN.into()),
            http: http_opts(),
        })
        .unwrap_err(),
    );
    let gcs = ObjectStore::gcs(
        "gs://gcs-bucket/lake",
        GcsConfig::new(GCS_TOKEN).with_endpoint(m.obj_url.clone()),
        http_opts(),
    )
    .unwrap();
    errors.push(gcs.put_if_absent("lake/a", b"x").unwrap_err());
    assert!(matches!(
        errors[0],
        LakehouseError::HttpStatus { status: 500, .. }
    ));
    assert!(matches!(
        errors[5],
        LakehouseError::CommitStateUnknown { .. }
    ));
    for e in &errors {
        assert_no_secrets(&e.to_string());
        assert_no_secrets(&format!("{e:?}"));
        assert_no_secrets(&format!("{:?}", e.clone().into_destination_error("p")));
    }
    assert_no_secrets(&format!("{store:?} {cat:?} {gcs:?}"));

    // Through the DestinationBackend adapter (credentials from a scoped env map).
    let dir = tempfile::tempdir().unwrap();
    let src = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let mut backend = RemoteIcebergBackend::from_spec(
        &iceberg_spec(&m),
        &backend_env(&m),
        http_opts(),
        PublishJournal::ephemeral_in_memory(),
    )
    .unwrap();
    let err = backend
        .publish(&DestinationPublishRequest::new("shop", &src).with_publish_id("pub-x"))
        .unwrap_err();
    assert_no_secrets(&err.to_string());
    assert_no_secrets(&format!("{err:?} {backend:?}"));
}

fn iceberg_spec(m: &Mock) -> DestinationSpec {
    DestinationSpec::Iceberg {
        catalog_uri: m.cat_url.clone(),
        warehouse: WAREHOUSE.into(),
        credential_env: "ARCHWAY_ICEBERG_CREDENTIALS".into(),
    }
}

fn backend_env(m: &Mock) -> BTreeMap<String, String> {
    let doc = json!({
        "catalog_token": CATALOG_TOKEN,
        "catalog_warehouse": CATALOG_WAREHOUSE,
        "s3_access_key_id": ACCESS_KEY,
        "s3_secret_access_key": SECRET_KEY,
        "s3_session_token": SESSION_TOKEN,
        "s3_region": REGION,
        "s3_endpoint": m.obj_url,
        "s3_addressing": "path"
    });
    BTreeMap::from([("ARCHWAY_ICEBERG_CREDENTIALS".to_string(), doc.to_string())])
}

#[test]
fn destination_backend_adapter_routes_remote_iceberg_spec() {
    let m = start_mock();
    let spec = iceberg_spec(&m);
    assert!(RemoteIcebergBackend::handles(&spec));
    assert!(!RemoteIcebergBackend::handles(&DestinationSpec::default()));
    let mut backend = RemoteIcebergBackend::from_spec(
        &spec,
        &backend_env(&m),
        http_opts(),
        PublishJournal::ephemeral_in_memory(),
    )
    .unwrap();
    assert_eq!(backend.kind(), "iceberg");
    assert_eq!(
        backend.capability(),
        DestinationCapability::ActiveWithTransport
    );
    backend.preflight().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let src = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let receipt = backend
        .publish(&DestinationPublishRequest::new("shop", &src).with_publish_id("pub-be"))
        .unwrap();
    assert_eq!(receipt.schema, "archway.destination-publish/1");
    assert_eq!(receipt.destination_kind, "iceberg");
    assert_eq!(receipt.rows_exported, 3);
    assert_eq!(receipt.table_outcomes["orders"], "created_committed");
    assert_eq!(receipt.checksums.len(), 3);

    // Missing / malformed credentials and insecure endpoints fail closed without echoing values.
    assert!(matches!(
        RemoteIcebergBackend::from_spec(
            &spec,
            &BTreeMap::new(),
            http_opts(),
            PublishJournal::ephemeral_in_memory()
        )
        .unwrap_err(),
        archway_data_destinations::DestinationError::MissingEnv(_)
    ));
    let bad = BTreeMap::from([(
        "ARCHWAY_ICEBERG_CREDENTIALS".to_string(),
        format!("{{\"s3_secret_access_key\": \"{SECRET_KEY}\", \"unknown\": 1}}"),
    )]);
    let e = RemoteIcebergBackend::from_spec(
        &spec,
        &bad,
        http_opts(),
        PublishJournal::ephemeral_in_memory(),
    )
    .unwrap_err();
    assert_no_secrets(&format!("{e} {e:?}"));
    assert!(
        RemoteIcebergBackend::from_spec(
            &spec,
            &backend_env(&m),
            HttpOptions::default(),
            PublishJournal::ephemeral_in_memory()
        )
        .is_err()
    );
}

#[test]
fn uncertain_commit_persisted_then_newer_writer_is_replayed_not_displaced() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    let src0 = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let src_a = make_source(dir.path(), "a.duckdb", V2_SQL);
    let src_b = make_source(dir.path(), "b.duckdb", V3_SQL);
    p.publish(&req(&src0, "pub-0")).unwrap();

    // A's commit is persisted, but the catalog answers HTTP 500.
    m.cat.lock().unwrap().commit_mode = CommitMode::PersistThen500;
    let err = p.publish(&req(&src_a, "pub-A")).unwrap_err();
    assert!(
        matches!(err, LakehouseError::CommitStateUnknown { .. }),
        "{err:?}"
    );
    assert!(matches!(
        err.into_destination_error("pub-A"),
        archway_data_destinations::DestinationError::CommitUncertain { .. }
    ));
    let a_snap = snapshot_for(&orders_meta(&m), "pub-A").expect("A persisted");

    // Writer B commits on top of A.
    let rb = p.publish(&req(&src_b, "pub-B")).unwrap();
    assert_eq!(rb.tables[0].previous_snapshot_id, Some(a_snap));
    let b_snap = rb.tables[0].snapshot_id;

    // Retrying A reconciles from history: no upload, no commit, B stays `main`.
    let (puts0, commits0) = (puts(&m), commits(&m));
    let ra = p.publish(&req(&src_a, "pub-A")).unwrap();
    assert!(ra.replayed);
    assert!(ra.tables[0].replayed);
    assert_eq!(ra.tables[0].snapshot_id, a_snap);
    assert_eq!(ra.rows_exported, 4);
    assert!(ra.bytes_written > 0);
    assert_eq!(ra.checksums.len(), 3);
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
    assert_eq!(
        main_ref(&orders_meta(&m)),
        Some(b_snap),
        "B must remain main"
    );
    let d = ra.to_destination_receipt();
    assert!(d.replayed);
    assert_eq!(d.snapshot_id, a_snap.to_string());
    assert_eq!(d.table_outcomes["orders"], "replayed");
    assert!(p.journal().get("pub-A", "shop.orders").unwrap().is_none());
}

#[test]
fn uncertain_commit_dropped_then_newer_writer_fails_closed_never_rebases() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let journal_path = dir.path().canonicalize().unwrap().join("journal.json");
    let p = durable_publisher(&m, &journal_path);
    let src0 = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let src_a = make_source(dir.path(), "a.duckdb", V2_SQL);
    let src_b = make_source(dir.path(), "b.duckdb", V3_SQL);
    let r0 = p.publish(&req(&src0, "pub-0")).unwrap();
    let s0 = r0.tables[0].snapshot_id;

    // Safe retry: the commit was dropped and `main` has not moved -> the retry commits,
    // reusing the journaled snapshot id.
    m.cat.lock().unwrap().commit_mode = CommitMode::Drop500;
    let err = p.publish(&req(&src_a, "pub-C")).unwrap_err();
    assert!(matches!(err, LakehouseError::CommitStateUnknown { .. }));
    let pending = p.journal().get("pub-C", "shop.orders").unwrap().unwrap();
    assert_eq!(pending.expected_parent_snapshot_id, Some(s0));
    let rc = p.publish(&req(&src_a, "pub-C")).unwrap();
    assert!(!rc.replayed);
    assert_eq!(rc.tables[0].snapshot_id, pending.intended_snapshot_id);
    assert_eq!(rc.tables[0].previous_snapshot_id, Some(s0));
    assert!(p.journal().get("pub-C", "shop.orders").unwrap().is_none());
    let sc = rc.tables[0].snapshot_id;

    // A's commit is dropped, the catalog answers 500, then B commits.
    m.cat.lock().unwrap().commit_mode = CommitMode::Drop500;
    let err = p.publish(&req(&src_a, "pub-A")).unwrap_err();
    assert!(matches!(err, LakehouseError::CommitStateUnknown { .. }));
    assert!(snapshot_for(&orders_meta(&m), "pub-A").is_none());
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&journal_path)
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        let text = std::fs::read_to_string(&journal_path).unwrap();
        assert!(text.contains("pub-A") && text.contains(&sc.to_string()));
        assert_no_secrets(&text);
    }
    let rb = p.publish(&req(&src_b, "pub-B")).unwrap();
    let b_snap = rb.tables[0].snapshot_id;

    // Retrying A from a *new* publisher (fresh process, durable journal) must not rebase
    // onto B: it fails closed with zero uploads and zero commits.
    let p2 = durable_publisher(&m, &journal_path);
    let (puts0, commits0) = (puts(&m), commits(&m));
    let err = p2.publish(&req(&src_a, "pub-A")).unwrap_err();
    assert_eq!(
        err,
        LakehouseError::CommitConflict {
            table: "shop.orders".into()
        }
    );
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
    let meta = orders_meta(&m);
    assert_eq!(main_ref(&meta), Some(b_snap));
    assert!(snapshot_for(&meta, "pub-A").is_none());
}

#[test]
fn same_publish_id_with_changed_source_fails_closed() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    let src1 = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let changed = make_source(dir.path(), "v1b.duckdb", V2_SQL);
    let r1 = p.publish(&req(&src1, "pub-1")).unwrap();

    let (puts0, commits0) = (puts(&m), commits(&m));
    let err = p.publish(&req(&changed, "pub-1")).unwrap_err();
    assert!(matches!(err, LakehouseError::InvalidConfig(_)), "{err:?}");
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));

    // The identical request replays.
    let again = p.publish(&req(&src1, "pub-1")).unwrap();
    assert!(again.replayed);
    assert_eq!(again.tables[0].snapshot_id, r1.tables[0].snapshot_id);
    assert_eq!(again.tables[0].data_sha256, r1.tables[0].data_sha256);
    assert_eq!(again.tables[0].chain_sha256, r1.tables[0].chain_sha256);
    assert_eq!(again.bytes_written, r1.bytes_written);
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
}

#[test]
fn http_200_unparseable_commit_response_is_state_unknown_and_retry_reconciles() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    let src = make_source(dir.path(), "v1.duckdb", V1_SQL);
    m.cat.lock().unwrap().commit_mode = CommitMode::PersistThen200Empty;
    let err = p.publish(&req(&src, "pub-1")).unwrap_err();
    assert_eq!(
        err,
        LakehouseError::CommitStateUnknown {
            table: "shop.orders".into()
        }
    );
    assert!(matches!(
        err.into_destination_error("pub-1"),
        archway_data_destinations::DestinationError::CommitUncertain { .. }
    ));
    let persisted = snapshot_for(&orders_meta(&m), "pub-1").unwrap();
    let (puts0, commits0) = (puts(&m), commits(&m));
    let r = p.publish(&req(&src, "pub-1")).unwrap();
    assert!(r.replayed);
    assert_eq!(r.tables[0].snapshot_id, persisted);
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
}

#[test]
fn non_zero_unpartitioned_default_spec_id_is_propagated_and_asserted() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    m.cat.lock().unwrap().create_overrides = Some(json!({
        "default-spec-id": 3,
        "partition-specs": [
            {"spec-id": 0, "fields": [{"source-id": 1, "field-id": 1000, "name": "id_bucket", "transform": "bucket[4]"}]},
            {"spec-id": 3, "fields": []}
        ]
    }));
    let src = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let r = p.publish(&req(&src, "pub-1")).unwrap();
    let t = &r.tables[0];
    let manifest = decode_ocf(&stored(&m, &t.manifest));
    assert_eq!(manifest.meta["partition-spec-id"], "3");
    assert_eq!(manifest.meta["partition-spec"], "[]");
    let list = decode_ocf(&stored(&m, &t.manifest_list));
    assert_eq!(list.records[0]["partition_spec_id"], 3);
    let cat = m.cat.lock().unwrap();
    assert_eq!(
        commit_requirement(&cat.commits[0], "assert-default-spec-id").unwrap(),
        json!({"type": "assert-default-spec-id", "default-spec-id": 3})
    );
}

#[test]
fn partitioned_default_spec_fails_closed_with_zero_puts() {
    // (a) An existing table whose default spec 0 is partitioned.
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    let src = make_source(dir.path(), "v1.duckdb", V1_SQL);
    p.publish(&req(&src, "pub-1")).unwrap();
    with_orders_meta(&m, |meta| {
        meta["partition-specs"] = json!([{"spec-id": 0, "fields": [
            {"source-id": 1, "field-id": 1000, "name": "id_bucket", "transform": "bucket[4]"}
        ]}]);
    });
    let (puts0, commits0) = (puts(&m), commits(&m));
    let err = p.publish(&req(&src, "pub-2")).unwrap_err();
    assert!(matches!(err, LakehouseError::Unsupported(_)), "{err:?}");
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));

    // (b) `create_table` hands back a partitioned spec 0.
    let m = start_mock();
    let p = publisher(&m);
    m.cat.lock().unwrap().create_overrides = Some(json!({
        "partition-specs": [{"spec-id": 0, "fields": [
            {"source-id": 1, "field-id": 1000, "name": "id", "transform": "identity"}
        ]}]
    }));
    let err = p.publish(&req(&src, "pub-1")).unwrap_err();
    assert!(matches!(err, LakehouseError::Unsupported(_)), "{err:?}");
    assert_eq!((puts(&m), commits(&m)), (0, 0));
}

#[test]
fn create_table_returning_non_v2_metadata_fails_closed_with_zero_puts() {
    let dir = tempfile::tempdir().unwrap();
    let src = make_source(dir.path(), "v1.duckdb", V1_SQL);
    for version in [1, 3] {
        let m = start_mock();
        let p = publisher(&m);
        m.cat.lock().unwrap().create_overrides = Some(json!({"format-version": version}));
        let err = p.publish(&req(&src, "pub-1")).unwrap_err();
        assert!(matches!(err, LakehouseError::Unsupported(_)), "{err:?}");
        assert_eq!((puts(&m), commits(&m)), (0, 0), "v{version}");
        assert_eq!(
            m.cat.lock().unwrap().creates[0]["properties"]["format-version"],
            "2"
        );
    }
}

#[test]
fn identifier_fields_and_docs_survive_reorder_and_are_protected() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    let src1 = make_source(dir.path(), "v1.duckdb", V1_SQL);
    p.publish(&req(&src1, "pub-1")).unwrap();
    with_orders_meta(&m, |meta| {
        meta["schemas"][0]["identifier-field-ids"] = json!([1]);
        meta["schemas"][0]["fields"][0]["doc"] = json!("order id");
        meta["schemas"][0]["fields"][2]["doc"] = json!("free text");
    });

    // Reordered + widened: identifier ids and docs are carried by field id.
    let src2 = make_source(
        dir.path(),
        "v2.duckdb",
        "CREATE TABLE orders (note VARCHAR, amount DECIMAL(12,2), id BIGINT NOT NULL);
         INSERT INTO orders VALUES ('x', 5.00, 9000000000);",
    );
    p.publish(&req(&src2, "pub-2")).unwrap();
    {
        let cat = m.cat.lock().unwrap();
        let schema = &cat.commits.last().unwrap()["updates"][0]["schema"];
        assert_eq!(schema["identifier-field-ids"], json!([1]));
        let by_name = |n: &str| {
            schema["fields"]
                .as_array()
                .unwrap()
                .iter()
                .find(|f| f["name"] == n)
                .unwrap()
                .clone()
        };
        assert_eq!(by_name("id")["doc"], "order id");
        assert_eq!(by_name("id")["required"], true);
        assert_eq!(by_name("note")["doc"], "free text");
        assert!(by_name("amount").get("doc").is_none());
    }

    let (puts0, commits0) = (puts(&m), commits(&m));
    // Making the identifier nullable is refused.
    let nullable = make_source(
        dir.path(),
        "v3.duckdb",
        "CREATE TABLE orders (id BIGINT, amount DECIMAL(12,2), note VARCHAR);
         INSERT INTO orders VALUES (1, 1.00, 'z');",
    );
    let err = p.publish(&req(&nullable, "pub-3")).unwrap_err();
    assert_eq!(
        err,
        LakehouseError::SchemaIncompatible {
            table: "orders".into(),
            column: "id".into(),
            from: "required identifier".into(),
            to: "optional".into(),
        }
    );
    // Dropping the identifier is refused.
    let dropped = make_source(
        dir.path(),
        "v4.duckdb",
        "CREATE TABLE orders (amount DECIMAL(12,2), note VARCHAR);
         INSERT INTO orders VALUES (1.00, 'z');",
    );
    let err = p.publish(&req(&dropped, "pub-4")).unwrap_err();
    assert!(
        matches!(&err, LakehouseError::SchemaIncompatible { column, to, .. } if column == "field-id 1" && to == "dropped"),
        "{err:?}"
    );
    // A hostile catalog type name is never echoed into the error.
    with_orders_meta(&m, |meta| {
        let current = meta["current-schema-id"].as_i64().unwrap();
        let schema = meta["schemas"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|s| s["schema-id"].as_i64() == Some(current))
            .unwrap();
        for f in schema["fields"].as_array_mut().unwrap() {
            if f["name"] == "note" {
                f["type"] = json!("smuggled-catalog-payload-0001");
            }
        }
    });
    let err = p.publish(&req(&src2, "pub-5")).unwrap_err();
    assert!(
        matches!(&err, LakehouseError::SchemaIncompatible { from, .. } if from == "unrecognized"),
        "{err:?}"
    );
    assert!(!format!("{err} {err:?}").contains("smuggled"));
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
}

#[test]
fn concurrent_schema_only_change_is_rejected_by_current_schema_id() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    let src1 = make_source(dir.path(), "v1.duckdb", V1_SQL);
    let src2 = make_source(dir.path(), "v2.duckdb", V2_SQL);
    let r1 = p.publish(&req(&src1, "pub-1")).unwrap();

    // Same local schema (no add-schema), but a concurrent schema-only evolution lands
    // between our load and our commit.
    m.cat.lock().unwrap().race_schema_next_commit = true;
    let err = p.publish(&req(&src2, "pub-2")).unwrap_err();
    assert_eq!(
        err,
        LakehouseError::CommitConflict {
            table: "shop.orders".into()
        }
    );
    let cat = m.cat.lock().unwrap();
    let commit = cat.commits.last().unwrap();
    assert_eq!(
        commit_requirement(commit, "assert-current-schema-id").unwrap(),
        json!({"type": "assert-current-schema-id", "current-schema-id": 0})
    );
    assert!(
        !commit["updates"]
            .as_array()
            .unwrap()
            .iter()
            .any(|u| u["action"] == "add-schema")
    );
    let meta = &cat.tables[&("shop".to_string(), "orders".to_string())];
    assert_eq!(main_ref(meta), Some(r1.tables[0].snapshot_id));
    assert_eq!(meta["current-schema-id"], 1);
    drop(cat);
    // A 409 never clears the pending intent.
    let pending = p.journal().get("pub-2", "shop.orders").unwrap().unwrap();
    assert_eq!(
        pending.expected_parent_snapshot_id,
        Some(r1.tables[0].snapshot_id)
    );
    // `main` did not move, so the retry is safe: it reuses the journaled snapshot id on the
    // same parent, then clears the entry.
    let r2 = p.publish(&req(&src2, "pub-2")).unwrap();
    assert_eq!(r2.tables[0].snapshot_id, pending.intended_snapshot_id);
    assert_eq!(
        r2.tables[0].previous_snapshot_id,
        Some(r1.tables[0].snapshot_id)
    );
    assert!(p.journal().get("pub-2", "shop.orders").unwrap().is_none());
}

// ------------------------------------------------------------------ round-3 regressions

fn journal_file(dir: &Path) -> PathBuf {
    dir.canonicalize().unwrap().join("journal.json")
}

fn assert_conflict_untouched(
    m: &Mock,
    err: LakehouseError,
    puts0: u64,
    commits0: usize,
    head: i64,
) {
    assert_eq!(
        err,
        LakehouseError::CommitConflict {
            table: "shop.orders".into()
        }
    );
    assert_eq!(
        (puts(m), commits(m)),
        (puts0, commits0),
        "zero PUTs and commit POSTs"
    );
    let meta = orders_meta(m);
    assert_eq!(main_ref(&meta), Some(head), "main untouched");
    assert!(snapshot_for(&meta, "A").is_none());
}

#[test]
fn p0_1_restarted_publisher_on_durable_journal_never_displaces_newer_writer() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let path = journal_file(dir.path());
    let p = durable_publisher(&m, &path);
    let base = make_source(dir.path(), "base.duckdb", V1_SQL);
    let a = make_source(dir.path(), "a.duckdb", V2_SQL);
    let b = make_source(dir.path(), "b.duckdb", V3_SQL);
    p.publish(&req(&base, "base")).unwrap();

    m.cat.lock().unwrap().commit_mode = CommitMode::Drop500;
    let err = p.publish(&req(&a, "A")).unwrap_err();
    assert!(
        matches!(err, LakehouseError::CommitStateUnknown { .. }),
        "{err:?}"
    );
    let pending = p.journal().get("A", "shop.orders").unwrap().unwrap();

    let b_snap = p.publish(&req(&b, "B")).unwrap().tables[0].snapshot_id;
    drop(p);

    // Brand-new publisher (restart) over the same durable journal.
    let r = durable_publisher(&m, &path);
    assert_eq!(
        r.journal().get("A", "shop.orders").unwrap(),
        Some(pending.clone())
    );
    let (puts0, commits0) = (puts(&m), commits(&m));
    let err = r.publish(&req(&a, "A")).unwrap_err();
    assert_conflict_untouched(&m, err, puts0, commits0, b_snap);
    assert_eq!(r.journal().get("A", "shop.orders").unwrap(), Some(pending));
}

#[test]
fn p0_1_backend_from_spec_uses_the_supplied_durable_journal() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let path = journal_file(dir.path());
    let backend = || {
        RemoteIcebergBackend::from_spec(
            &iceberg_spec(&m),
            &backend_env(&m),
            http_opts(),
            PublishJournal::open(&path).unwrap(),
        )
        .unwrap()
    };
    let base = make_source(dir.path(), "base.duckdb", V1_SQL);
    let a = make_source(dir.path(), "a.duckdb", V2_SQL);
    let b = make_source(dir.path(), "b.duckdb", V3_SQL);
    let mut b1 = backend();
    b1.publish(&req(&base, "base")).unwrap();
    m.cat.lock().unwrap().commit_mode = CommitMode::Drop500;
    let e = b1.publish(&req(&a, "A")).unwrap_err();
    assert!(matches!(
        e,
        archway_data_destinations::DestinationError::CommitUncertain { .. }
    ));
    b1.publish(&req(&b, "B")).unwrap();
    let b_snap = main_ref(&orders_meta(&m)).unwrap();
    drop(b1);

    let mut b2 = backend();
    let (puts0, commits0) = (puts(&m), commits(&m));
    let e = b2.publish(&req(&a, "A")).unwrap_err();
    assert_eq!(e.diagnostic_code(), "destination_catalog_failed", "{e}");
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
    assert_eq!(main_ref(&orders_meta(&m)), Some(b_snap));
}

#[test]
fn p0_2_independent_journal_handles_never_erase_each_others_pending_intent() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let path = journal_file(dir.path());
    // Both handles opened before A starts.
    let h1 = durable_publisher(&m, &path);
    let h2 = durable_publisher(&m, &path);
    let base = make_source(dir.path(), "base.duckdb", V1_SQL);
    let a = make_source(dir.path(), "a.duckdb", V2_SQL);
    let b = make_source(dir.path(), "b.duckdb", V3_SQL);
    h1.publish(&req(&base, "base")).unwrap();

    m.cat.lock().unwrap().commit_mode = CommitMode::Drop500;
    let err = h1.publish(&req(&a, "A")).unwrap_err();
    assert!(
        matches!(err, LakehouseError::CommitStateUnknown { .. }),
        "{err:?}"
    );
    let pending = h1.journal().get("A", "shop.orders").unwrap().unwrap();
    // The other handle reloads under lock and sees A.
    assert_eq!(
        h2.journal().get("A", "shop.orders").unwrap(),
        Some(pending.clone())
    );

    // H2 commits B: its reservation and conditional removal leave A intact on disk.
    let b_snap = h2.publish(&req(&b, "B")).unwrap().tables[0].snapshot_id;
    assert!(h2.journal().get("B", "shop.orders").unwrap().is_none());
    assert_eq!(
        h1.journal().get("A", "shop.orders").unwrap(),
        Some(pending.clone())
    );
    assert!(
        std::fs::read_to_string(&path)
            .unwrap()
            .contains("A\\u001fshop.orders")
    );

    let (puts0, commits0) = (puts(&m), commits(&m));
    let err = h1.publish(&req(&a, "A")).unwrap_err();
    assert_conflict_untouched(&m, err, puts0, commits0, b_snap);
    let h3 = durable_publisher(&m, &path);
    assert_eq!(h3.journal().get("A", "shop.orders").unwrap(), Some(pending));
    let err = h3.publish(&req(&a, "A")).unwrap_err();
    assert_conflict_untouched(&m, err, puts0, commits0, b_snap);
}

#[test]
fn p0_3_conflict_on_retry_keeps_pending_intent_and_reopened_retry_fails_closed() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let path = journal_file(dir.path());
    let p = durable_publisher(&m, &path);
    let base = make_source(dir.path(), "base.duckdb", V1_SQL);
    let a = make_source(dir.path(), "a.duckdb", V2_SQL);
    let s0 = p.publish(&req(&base, "base")).unwrap().tables[0].snapshot_id;

    m.cat.lock().unwrap().commit_mode = CommitMode::Drop500;
    let err = p.publish(&req(&a, "A")).unwrap_err();
    assert!(
        matches!(err, LakehouseError::CommitStateUnknown { .. }),
        "{err:?}"
    );
    let pending = p.journal().get("A", "shop.orders").unwrap().unwrap();
    assert_eq!(pending.expected_parent_snapshot_id, Some(s0));

    // Retry while a competitor advances `main` during the POST -> 409.
    m.cat.lock().unwrap().race_next_commit = true;
    let err = p.publish(&req(&a, "A")).unwrap_err();
    assert_eq!(
        err,
        LakehouseError::CommitConflict {
            table: "shop.orders".into()
        }
    );
    let competitor = main_ref(&orders_meta(&m)).unwrap();
    assert_eq!(competitor, 4_242_424_242);
    assert_eq!(
        p.journal().get("A", "shop.orders").unwrap(),
        Some(pending.clone())
    );
    drop(p);

    let r = durable_publisher(&m, &path);
    assert_eq!(
        r.journal().get("A", "shop.orders").unwrap(),
        Some(pending.clone())
    );
    let (puts0, commits0) = (puts(&m), commits(&m));
    let err = r.publish(&req(&a, "A")).unwrap_err();
    assert_conflict_untouched(&m, err, puts0, commits0, competitor);
    assert_eq!(r.journal().get("A", "shop.orders").unwrap(), Some(pending));
}

const TWO_SCHEMAS_SQL: &str = "CREATE SCHEMA other;
     CREATE TABLE main.orders (id INTEGER);
     CREATE TABLE other.orders (id INTEGER);
     INSERT INTO main.orders VALUES (1);
     INSERT INTO other.orders VALUES (2);";

#[test]
fn p1_1_source_schema_change_under_same_publish_id_is_rejected_before_upload() {
    // Committed case.
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    let src = make_source(dir.path(), "two.duckdb", TWO_SCHEMAS_SQL);
    let mut r = req(&src, "A");
    let first = p.publish(&r).unwrap();
    r.source_schema = "other".into();
    let (puts0, commits0) = (puts(&m), commits(&m));
    let err = p.publish(&r).unwrap_err();
    assert!(matches!(err, LakehouseError::InvalidConfig(_)), "{err:?}");
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
    assert_eq!(
        main_ref(&orders_meta(&m)),
        Some(first.tables[0].snapshot_id)
    );
    // The original request still replays.
    r.source_schema = "main".into();
    assert!(p.publish(&r).unwrap().replayed);

    // Pending case.
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = durable_publisher(&m, &journal_file(dir.path()));
    let src = make_source(dir.path(), "two.duckdb", TWO_SCHEMAS_SQL);
    let base = make_source(dir.path(), "base.duckdb", V3_SQL);
    let s0 = p.publish(&req(&base, "base")).unwrap().tables[0].snapshot_id;
    let mut r = req(&src, "A");
    m.cat.lock().unwrap().commit_mode = CommitMode::Drop500;
    let err = p.publish(&r).unwrap_err();
    assert!(
        matches!(err, LakehouseError::CommitStateUnknown { .. }),
        "{err:?}"
    );
    let pending = p.journal().get("A", "shop.orders").unwrap().unwrap();
    r.source_schema = "other".into();
    let (puts0, commits0) = (puts(&m), commits(&m));
    let err = p.publish(&r).unwrap_err();
    assert!(matches!(err, LakehouseError::InvalidConfig(_)), "{err:?}");
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
    assert_eq!(main_ref(&orders_meta(&m)), Some(s0));
    assert_eq!(p.journal().get("A", "shop.orders").unwrap(), Some(pending));
}

#[test]
fn p1_2_unsupported_enum_type_never_leaks_labels() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let p = publisher(&m);
    let src = make_source(
        dir.path(),
        "enum.duckdb",
        "CREATE TYPE kind AS ENUM ('synthetic_marker', 'other');
         CREATE TABLE orders (id kind);
         INSERT INTO orders VALUES ('synthetic_marker');",
    );
    let err = p.publish(&req(&src, "enum")).unwrap_err();
    assert_eq!(err.code(), "lakehouse_unsupported", "{err:?}");
    for rendered in [
        format!("{err}"),
        format!("{err:?}"),
        err.clone().into_destination_error("id").to_string(),
        format!("{:?}", err.clone().into_destination_error("id")),
    ] {
        assert!(!rendered.contains("synthetic_marker"), "{rendered}");
        assert!(!rendered.contains("'other'"), "{rendered}");
    }
    assert!(format!("{err}").contains("ENUM"));
    assert_eq!((puts(&m), commits(&m)), (0, 0));
}

// ------------------------------------------------------------------ round-4 regressions

fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// Restores `0700` on drop so a failed assertion never leaves an unremovable temp dir.
struct RestoreMode<'a>(&'a Path);

impl Drop for RestoreMode<'_> {
    fn drop(&mut self) {
        set_mode(self.0, 0o700);
    }
}

#[test]
fn p0_2_failed_directory_sync_blocks_reopened_retry_until_sync_succeeds() {
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let jdir = dir.path().canonicalize().unwrap().join("journal");
    std::fs::create_dir(&jdir).unwrap();
    set_mode(&jdir, 0o700);
    let path = jdir.join("journal.json");
    let base = make_source(dir.path(), "base.duckdb", V1_SQL);
    let a = make_source(dir.path(), "a.duckdb", V2_SQL);
    let p = durable_publisher(&m, &path);
    let s0 = p.publish(&req(&base, "base")).unwrap().tables[0].snapshot_id;

    // Write + search but no read: the rename lands, the directory `fsync` cannot open it.
    let _restore = RestoreMode(&jdir);
    set_mode(&jdir, 0o300);
    let dir_sync_err = LakehouseError::Local("cannot sync publish journal directory");
    let commits0 = commits(&m);
    let err = p.publish(&req(&a, "A")).unwrap_err();
    assert_eq!(err, dir_sync_err);
    assert_eq!(commits(&m), commits0, "no commit POST before the barrier");
    drop(p);

    // Reopened retry: the identical reservation is already on disk, but the barrier still
    // has to succeed before anything is sent.
    let r = durable_publisher(&m, &path);
    let pending = r.journal().get("A", "shop.orders").unwrap().unwrap();
    assert_eq!(pending.expected_parent_snapshot_id, Some(s0));
    let err = r.publish(&req(&a, "A")).unwrap_err();
    assert_eq!(err, dir_sync_err);
    assert_eq!(commits(&m), commits0, "reopened retry must not commit");
    assert_eq!(main_ref(&orders_meta(&m)), Some(s0));
    assert_eq!(r.journal().get("A", "shop.orders").unwrap(), Some(pending));

    set_mode(&jdir, 0o700);
    let ra = r.publish(&req(&a, "A")).unwrap();
    assert!(!ra.replayed);
    assert_eq!(commits(&m), commits0 + 1);
    assert_eq!(ra.tables[0].previous_snapshot_id, Some(s0));
    assert_eq!(main_ref(&orders_meta(&m)), Some(ra.tables[0].snapshot_id));
    assert!(r.journal().get("A", "shop.orders").unwrap().is_none());
}

fn set_pending_parent(path: &Path, key: &str, parent: Value) {
    let mut doc: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    doc[key]["expected_parent_snapshot_id"] = parent;
    std::fs::write(path, serde_json::to_vec(&doc).unwrap()).unwrap();
}

#[test]
fn p1_replay_rejects_contradictory_pending_parent_and_accepts_matching_parents() {
    // Empty table: the uncertain commit's parent is `None`, and so is the replayed one's.
    {
        let m = start_mock();
        let dir = tempfile::tempdir().unwrap();
        let path = journal_file(dir.path());
        let p = durable_publisher(&m, &path);
        let a = make_source(dir.path(), "a.duckdb", V1_SQL);
        m.cat.lock().unwrap().commit_mode = CommitMode::PersistThen500;
        let err = p.publish(&req(&a, "A")).unwrap_err();
        assert!(
            matches!(err, LakehouseError::CommitStateUnknown { .. }),
            "{err:?}"
        );
        let pending = p.journal().get("A", "shop.orders").unwrap().unwrap();
        assert_eq!(pending.expected_parent_snapshot_id, None);
        let commits0 = commits(&m);
        let ra = durable_publisher(&m, &path).publish(&req(&a, "A")).unwrap();
        assert!(ra.replayed);
        assert_eq!(ra.tables[0].previous_snapshot_id, None);
        assert_eq!(ra.tables[0].snapshot_id, pending.intended_snapshot_id);
        assert_eq!(commits(&m), commits0);
        assert!(p.journal().get("A", "shop.orders").unwrap().is_none());
    }

    // `base` -> uncertain `A`: a pending parent contradicting history fails closed.
    let m = start_mock();
    let dir = tempfile::tempdir().unwrap();
    let path = journal_file(dir.path());
    let p = durable_publisher(&m, &path);
    let base = make_source(dir.path(), "base.duckdb", V1_SQL);
    let a = make_source(dir.path(), "a.duckdb", V2_SQL);
    let s0 = p.publish(&req(&base, "base")).unwrap().tables[0].snapshot_id;
    m.cat.lock().unwrap().commit_mode = CommitMode::PersistThen500;
    let err = p.publish(&req(&a, "A")).unwrap_err();
    assert!(
        matches!(err, LakehouseError::CommitStateUnknown { .. }),
        "{err:?}"
    );
    let pending = p.journal().get("A", "shop.orders").unwrap().unwrap();
    assert_eq!(pending.expected_parent_snapshot_id, Some(s0));
    let a_snap = snapshot_for(&orders_meta(&m), "A").expect("A persisted");
    assert_eq!(a_snap, pending.intended_snapshot_id);

    let key = "A\u{1f}shop.orders";
    set_pending_parent(&path, key, Value::Null);
    let tampered = p.journal().get("A", "shop.orders").unwrap().unwrap();
    assert_eq!(tampered.expected_parent_snapshot_id, None);
    let (puts0, commits0) = (puts(&m), commits(&m));
    let err = p.publish(&req(&a, "A")).unwrap_err();
    assert_eq!(
        err,
        LakehouseError::CommitConflict {
            table: "shop.orders".into()
        }
    );
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
    assert_eq!(
        p.journal().get("A", "shop.orders").unwrap(),
        Some(tampered),
        "contradictory pending entry is preserved"
    );

    // Matching parent restored: the retry replays and clears the entry.
    set_pending_parent(&path, key, json!(s0));
    assert_eq!(p.journal().get("A", "shop.orders").unwrap(), Some(pending));
    let ra = p.publish(&req(&a, "A")).unwrap();
    assert!(ra.replayed);
    assert!(ra.tables[0].replayed);
    assert_eq!(ra.tables[0].snapshot_id, a_snap);
    assert_eq!(ra.tables[0].previous_snapshot_id, Some(s0));
    assert_eq!((puts(&m), commits(&m)), (puts0, commits0));
    assert!(p.journal().get("A", "shop.orders").unwrap().is_none());
}
