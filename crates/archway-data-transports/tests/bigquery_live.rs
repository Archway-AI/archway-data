//! Exercise the production HTTPS client over a deliberately opted-in loopback origin.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use archway_data_destinations::{
    BigQueryDestination, BigQueryTransport, DestinationBackend, DestinationError,
    DestinationPublishRequest, FingerprintTable, TransportErrorCode, WriteMode, inspect_source,
    parquet_row_count, request_fingerprint,
};
use archway_data_manifest::DestinationSpec;
use archway_data_transports::LiveBigQueryTransport;
use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use ring::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use rsa::{PrivateKey, pkcs1::EncodeRsaPublicKey, pkcs8::EncodePrivateKey};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const PEM_DASH: &str = "-----";
const PROJECT: &str = "synthetic-proj";
const EMAIL: &str = "loader@synthetic-proj.iam.gserviceaccount.com";
const TOKEN: &str = "synthetic-loopback-token";
const ROW: &str = "synthetic-example-customer";
static KEY: LazyLock<PrivateKey> =
    LazyLock::new(|| PrivateKey::new(&mut rand::rngs::SysRng, 2048).unwrap());

fn credentials() -> Value {
    let body = STANDARD.encode(KEY.to_pkcs8_der().unwrap().as_bytes());
    let pem = format!(
        "{PEM_DASH}BEGIN PRIVATE KEY{PEM_DASH}\n{body}\n{PEM_DASH}END PRIVATE KEY{PEM_DASH}\n"
    );
    json!({"type":"service_account","client_email":EMAIL,"private_key":pem,"project_id":PROJECT,
        "token_uri":"https://oauth2.googleapis.com/token"})
}

#[derive(Default, Clone, Copy, PartialEq)]
enum Scenario {
    #[default]
    Normal,
    LostCopy,
    RetryJobs,
    ReplaceStage,
    DdlFailure,
}

#[derive(Default)]
struct Warehouse {
    origin: String,
    tokens: usize,
    dataset: Option<Value>,
    jobs: BTreeMap<String, Value>,
    tables: BTreeMap<String, Value>,
    uploads: Vec<Vec<u8>>,
    load_polls: usize,
    ddl_polls: usize,
    deletes: usize,
    submissions: usize,
    change_before_delete: bool,
    failure: Option<StatusCode>,
    attempts: usize,
    scenario: Scenario,
    job_failure: Option<StatusCode>,
    delay_upload: bool,
    replace_on_retry: Option<std::path::PathBuf>,
}
type Shared = Arc<Mutex<Warehouse>>;

fn token(mock: &mut Warehouse, body: &[u8]) -> Response {
    let form = url::form_urlencoded::parse(body).collect::<BTreeMap<_, _>>();
    assert_eq!(
        form["grant_type"],
        "urn:ietf:params:oauth:grant-type:jwt-bearer"
    );
    let (message, signature) = form["assertion"].rsplit_once('.').unwrap();
    let public = KEY.to_public_key().to_pkcs1_der().unwrap();
    UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, public.as_bytes())
        .verify(
            message.as_bytes(),
            &URL_SAFE_NO_PAD.decode(signature).unwrap(),
        )
        .unwrap();
    let (header, payload) = message.split_once('.').unwrap();
    let decode =
        |s: &str| serde_json::from_slice::<Value>(&URL_SAFE_NO_PAD.decode(s).unwrap()).unwrap();
    assert_eq!(decode(header)["alg"], "RS256");
    let claims = decode(payload);
    assert_eq!(claims["iss"], EMAIL);
    assert_eq!(claims["aud"], format!("{}/token", mock.origin));
    assert_eq!(claims["scope"], "https://www.googleapis.com/auth/bigquery");
    let issued = claims["iat"].as_i64().unwrap();
    assert!(chrono::Utc::now().timestamp().abs_diff(issued) < 60);
    assert_eq!(claims["exp"], issued + 3600);
    mock.tokens += 1;
    Json(json!({"access_token":TOKEN,"token_type":"Bearer","expires_in":3600})).into_response()
}

fn multipart<'a>(headers: &HeaderMap, body: &'a [u8]) -> (Value, &'a [u8]) {
    let mime = headers["content-type"].to_str().unwrap();
    assert!(mime.starts_with("multipart/related;"));
    let boundary = mime.split_once("boundary=").unwrap().1.trim_matches('"');
    let split = |bytes: &'a [u8], sep: &[u8]| {
        let pos = bytes
            .windows(sep.len())
            .position(|chunk| chunk == sep)
            .unwrap();
        (&bytes[..pos], &bytes[pos + sep.len()..])
    };
    let start = body
        .strip_prefix(format!("--{boundary}\r\n").as_bytes())
        .unwrap();
    let (metadata, media) = split(start, format!("\r\n--{boundary}\r\n").as_bytes());
    let (kind, doc) = split(metadata, b"\r\n\r\n");
    assert!(
        std::str::from_utf8(kind)
            .unwrap()
            .contains("application/json")
    );
    let (_, content) = split(media, b"\r\n\r\n");
    let (parquet, end) = split(content, format!("\r\n--{boundary}--").as_bytes());
    assert!(end.is_empty() || end == b"\r\n");
    assert!(parquet.starts_with(b"PAR1") && parquet.ends_with(b"PAR1"));
    (serde_json::from_slice(doc).unwrap(), parquet)
}

fn submit(mock: &mut Warehouse, mut job: Value, upload: Option<&[u8]>) -> Response {
    mock.submissions += 1;
    let id = job["jobReference"]["jobId"].as_str().unwrap().to_owned();
    if mock.jobs.contains_key(&id) {
        return StatusCode::CONFLICT.into_response();
    }
    assert_eq!(job["jobReference"]["projectId"], PROJECT);
    if id.starts_with("archway_ddl_") {
        assert_eq!(job["jobReference"]["location"], "europe-west1");
        assert!(upload.is_none());
        job["status"] = json!({"state":"PENDING"});
        mock.jobs.insert(id, job.clone());
        return Json(job).into_response();
    }
    assert_eq!(job["jobReference"]["location"], "US");
    let config = &job["configuration"];
    let labels = &config["labels"];
    for (k, v) in labels.as_object().unwrap() {
        assert!(k.len() <= 63 && v.as_str().unwrap().len() <= 63);
    }
    if let Some(bytes) = upload {
        assert!(id.starts_with("archway_load_0_"));
        let load = &config["load"];
        assert_eq!(load["sourceFormat"], "PARQUET");
        assert_eq!(load["createDisposition"], "CREATE_NEVER");
        assert_eq!(load["writeDisposition"], "WRITE_TRUNCATE");
        let table = load["destinationTable"]["tableId"].as_str().unwrap();
        let stage = mock.tables.get_mut(table).unwrap();
        assert_eq!(stage["tableReference"], load["destinationTable"]);
        stage["numRows"] = json!("2");
        stage["etag"] = json!("loaded");
        mock.uploads.push(bytes.to_vec());
        job["statistics"] = json!({"load":{"outputRows":"2"}});
    } else if let Some(copy) = config.get("copy") {
        assert!(id.starts_with("archway_copy_0_"));
        assert_eq!(
            copy["writeDisposition"],
            if mock.scenario == Scenario::ReplaceStage {
                "WRITE_TRUNCATE"
            } else {
                "WRITE_APPEND"
            }
        );
        let source = copy["sourceTable"]["tableId"].as_str().unwrap();
        let stage = mock.tables.get_mut(source).unwrap();
        assert_eq!(stage["tableReference"], copy["sourceTable"]);
        assert_eq!(stage["numRows"], "2");
        assert_eq!(copy["destinationTable"]["tableId"], "orders");
        if mock.scenario == Scenario::ReplaceStage {
            stage["etag"] = json!("foreign");
            stage["creationTime"] = json!("1700000009999");
            stage["numRows"] = json!("17");
        }
        mock.tables.insert(
            "orders".into(),
            json!({"tableReference":copy["destinationTable"],
            "creationTime":"1700000000042","numRows":"2","etag":"final"}),
        );
    } else {
        assert!(id.starts_with("archway_publish_manifest_0_"));
        assert!(config["query"]["query"].is_string());
    }
    job["status"] = json!({"state":"DONE"});
    mock.jobs.insert(id, job.clone());
    if job["configuration"].get("copy").is_some() && mock.scenario == Scenario::LostCopy {
        let broken = futures_util::stream::once(async {
            Err::<Bytes, _>(std::io::Error::other("lost acknowledgement"))
        });
        return Response::new(axum::body::Body::from_stream(broken));
    }
    if mock.scenario == Scenario::RetryJobs && job["configuration"].get("query").is_none() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    job["status"] = json!({"state":"PENDING"});
    Json(job).into_response()
}

async fn route(
    State(shared): State<Shared>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if uri.path().starts_with("/upload/") && shared.lock().unwrap().delay_upload {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let mut mock = shared.lock().unwrap();
    if method == Method::POST && uri.path() == "/token" {
        return token(&mut mock, &body);
    }
    assert!(headers["authorization"] == format!("Bearer {TOKEN}"));
    if let Some(code) = mock.failure {
        mock.attempts += 1;
        return (
            code,
            format!(
                "{} {TOKEN} {ROW}",
                credentials()["private_key"].as_str().unwrap()
            ),
        )
            .into_response();
    }
    let json_body = || serde_json::from_slice::<Value>(&body).unwrap();
    let found = |item: Option<&Value>| match item {
        Some(v) => Json(v.clone()).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    };
    let parts = uri.path().trim_matches('/').split('/').collect::<Vec<_>>();
    if let ["upload", "bigquery", "v2", "projects", PROJECT, "jobs"] = parts.as_slice() {
        assert_eq!(method, Method::POST);
        assert!(uri.query().unwrap().contains("uploadType=multipart"));
        let (job, bytes) = multipart(&headers, &body);
        if let Some(path) = mock.replace_on_retry.take() {
            let replacement = path.with_extension("new");
            std::fs::write(&replacement, b"PAR1diffPAR1").unwrap();
            std::fs::rename(replacement, path).unwrap();
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        return submit(&mut mock, job, Some(bytes));
    }
    let ["bigquery", "v2", "projects", PROJECT, tail @ ..] = parts.as_slice() else {
        panic!("unexpected path")
    };
    match (method, tail) {
        (Method::GET, ["jobs", id]) => {
            if id.starts_with("archway_ddl_") {
                assert_eq!(uri.query(), Some("location=europe-west1"));
                mock.ddl_polls += 1;
                let fail = mock.scenario == Scenario::DdlFailure;
                let job = mock.jobs.get_mut(*id).unwrap();
                job["status"] = match job["status"]["state"].as_str().unwrap() {
                    "PENDING" => json!({"state":"RUNNING"}),
                    "RUNNING" if fail => json!({"state":"DONE","errorResult":{
                        "reason":"accessDenied","message":ROW
                    }}),
                    "RUNNING" => json!({"state":"DONE"}),
                    _ => panic!("polled a completed DDL job"),
                };
                return Json(job.clone()).into_response();
            }
            assert!(uri.query().unwrap().contains("location=US"));
            if id.starts_with("archway_load_") && mock.jobs.contains_key(*id) {
                mock.load_polls += 1;
                if mock.load_polls == 1 {
                    let mut running = mock.jobs[*id].clone();
                    running["status"] = json!({"state":"RUNNING"});
                    return Json(running).into_response();
                }
            }
            if mock.scenario == Scenario::LostCopy && id.starts_with("archway_copy_") {
                return StatusCode::NOT_FOUND.into_response();
            }
            found(mock.jobs.get(*id))
        }
        (Method::POST, ["jobs"]) => match mock.job_failure {
            Some(status) => status.into_response(),
            None => submit(&mut mock, json_body(), None),
        },
        (Method::GET, ["datasets", "shop"]) => found(mock.dataset.as_ref()),
        (Method::POST, ["datasets"]) => {
            let dataset = json_body();
            assert_eq!(dataset["datasetReference"]["datasetId"], "shop");
            assert_eq!(dataset["location"], "US");
            if mock.dataset.is_some() {
                return StatusCode::CONFLICT.into_response();
            }
            mock.dataset = Some(dataset);
            found(mock.dataset.as_ref())
        }
        (Method::POST, ["datasets", "shop", "tables"]) => {
            let mut table = json_body();
            let name = table["tableReference"]["tableId"]
                .as_str()
                .unwrap()
                .to_owned();
            if mock.tables.contains_key(&name) {
                return StatusCode::CONFLICT.into_response();
            }
            table["creationTime"] = json!("1700000000000");
            table["etag"] = json!("created");
            table["numRows"] = json!("0");
            mock.tables.insert(name, table.clone());
            Json(table).into_response()
        }
        (Method::GET, ["datasets", "shop", "tables", name]) => found(mock.tables.get(*name)),
        (Method::DELETE, ["datasets", "shop", "tables", name]) => {
            mock.deletes += 1;
            if mock.change_before_delete {
                let table = mock.tables.get_mut(*name).unwrap();
                table["etag"] = json!("changed");
                table["creationTime"] = json!("1700000001000");
            }
            let table = &mock.tables[*name];
            if headers["if-match"].to_str().unwrap().trim_matches('"')
                != table["etag"].as_str().unwrap()
            {
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
            mock.tables.remove(*name);
            StatusCode::NO_CONTENT.into_response()
        }
        _ => panic!("unexpected method or resource"),
    }
}

async fn server() -> (Shared, LiveBigQueryTransport) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(Mutex::new(Warehouse {
        origin: origin.clone(),
        ..Default::default()
    }));
    let router = Router::new().fallback(route).with_state(state.clone());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let transport = builder(&origin).build().unwrap();
    (state, transport)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ddl_uses_standard_sql_and_polls_regional_jobs_until_success_or_error() {
    let (state, mut client) = server().await;
    let sql = "CREATE OR REPLACE VIEW `synthetic-proj.shop_fivetran.orders` AS SELECT ';' AS id";
    client.run_ddl_query(PROJECT, "europe-west1", sql).unwrap();
    state.lock().unwrap().scenario = Scenario::DdlFailure;
    let error = client
        .run_ddl_query(PROJECT, "europe-west1", sql)
        .unwrap_err();
    assert_eq!(error.code, TransportErrorCode::PermissionDenied);
    assert!(!error.to_string().contains(ROW));

    let mock = state.lock().unwrap();
    assert_eq!(mock.submissions, 2);
    assert_eq!(mock.ddl_polls, 4);
    assert_eq!(mock.jobs.len(), 2);
    for job in mock.jobs.values() {
        assert_eq!(
            job["configuration"],
            json!({"query":{"query":sql,"useLegacySql":false}})
        );
    }
}

async fn publish(scenario: Scenario) {
    let replace_after_copy = scenario == Scenario::ReplaceStage;
    let (state, transport) = server().await;
    state.lock().unwrap().scenario = scenario;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let source = root.join("source.duckdb");
    duckdb::Connection::open(&source)
        .unwrap()
        .execute_batch(&format!(
            "CREATE TABLE orders AS SELECT * FROM (VALUES ('{ROW}'), ('second')) AS t(customer);
         CREATE TABLE unrelated AS SELECT 1 AS id;"
        ))
        .unwrap();
    let mut dest = BigQueryDestination::from_spec(
        &DestinationSpec::BigQuery {
            project: PROJECT.into(),
            location: "US".into(),
            credential_env: "WAREHOUSE_KEY".into(),
        },
        &BTreeMap::from([("WAREHOUSE_KEY".into(), credentials().to_string())]),
        Some(Box::new(transport)),
    )
    .unwrap()
    .with_staging_root(&root);
    let id = "Replay_UpperCase-0001";
    let mode = if replace_after_copy {
        WriteMode::Replace
    } else {
        WriteMode::Append
    };
    let request = DestinationPublishRequest::new("shop", &source)
        .with_publish_id(id)
        .with_write_mode(mode)
        .with_tables(["orders"]);
    if scenario == Scenario::LostCopy {
        let result = dest.publish(&request);
        let mock = state.lock().unwrap();
        assert_eq!(mock.tables["orders"]["numRows"], "2");
        assert!(
            matches!(result, Err(DestinationError::CommitUncertain { .. })),
            "{result:?}"
        );
        assert!(
            mock.tables
                .contains_key(&BigQueryDestination::staging_table("orders", id).unwrap())
        );
        assert_eq!(mock.deletes, 0);
        return;
    }
    let first = dest.publish(&request).unwrap();
    assert!(!first.replayed);
    assert_eq!(first.rows_exported, 2);
    assert_eq!(first.warnings.is_empty(), !replace_after_copy);
    let again = dest.publish(&request).unwrap();
    assert!(again.replayed);
    assert_eq!(again.rows_exported, first.rows_exported);
    assert_eq!(again.bytes_written, first.bytes_written);
    assert_eq!(again.checksums, first.checksums);
    assert!(matches!(
        dest.publish(&request.with_tables(["unrelated"])),
        Err(DestinationError::InvalidConfig(_))
    ));

    let mock = state.lock().unwrap();
    assert_eq!(mock.tokens, 1);
    assert_eq!(mock.jobs.len(), 3);
    assert_eq!(
        mock.submissions,
        if scenario == Scenario::RetryJobs {
            5
        } else {
            3
        }
    );
    assert_eq!(mock.uploads.len(), 1);
    assert!(mock.load_polls >= 2);
    assert_eq!(mock.tables["orders"]["numRows"], "2");
    let stage = BigQueryDestination::staging_table("orders", id).unwrap();
    if replace_after_copy {
        assert_eq!(mock.tables[&stage]["etag"], "foreign");
        assert_eq!(mock.tables[&stage]["numRows"], "17");
        assert_eq!(mock.deletes, 0);
    } else {
        assert!(!mock.tables.contains_key(&stage));
        assert_eq!(mock.deletes, 1);
    }
    let bytes = &mock.uploads[0];
    let path = root.join("uploaded.parquet");
    std::fs::write(&path, bytes).unwrap();
    assert_eq!(parquet_row_count(&root, &[path]).unwrap(), 2);
    assert_eq!(first.bytes_written, bytes.len() as u64);
    let hash = format!("{:x}", Sha256::digest(bytes));
    assert_eq!(first.checksums["shop.orders"], hash);
    let tables = inspect_source(&source, "main", Some(&["orders".into()])).unwrap();
    let fingerprint = request_fingerprint(
        mode,
        &[FingerprintTable {
            name: "orders",
            columns: &tables[0].columns,
            row_count: 2,
            content_sha256: &hash,
        }],
    );
    for job in mock.jobs.values() {
        let labels = &job["configuration"]["labels"];
        assert_eq!(
            format!(
                "{}{}",
                labels["fp0"].as_str().unwrap(),
                labels["fp1"].as_str().unwrap()
            ),
            fingerprint
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_publish_replay_and_disjoint_request() {
    publish(Scenario::Normal).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_copy_ack_with_invisible_job_preserves_stage() {
    publish(Scenario::LostCopy).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconciles_retried_load_and_copy_inserts() {
    publish(Scenario::RetryJobs).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_table_is_not_retried() {
    let (state, mut transport) = server().await;
    state.lock().unwrap().failure = Some(StatusCode::SERVICE_UNAVAILABLE);
    transport
        .create_table(PROJECT, "shop", "stage")
        .unwrap_err();
    assert_eq!(state.lock().unwrap().attempts, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recreated_stage_survives_cleanup() {
    publish(Scenario::ReplaceStage).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hostile_responses_are_discarded_and_retries_are_bounded() {
    let (state, mut transport) = server().await;
    for (status, expected) in [
        (401, TransportErrorCode::AuthFailed),
        (403, TransportErrorCode::PermissionDenied),
        (404, TransportErrorCode::TableNotFound),
        (409, TransportErrorCode::ConstraintViolation),
        (429, TransportErrorCode::TransportFailed),
        (500, TransportErrorCode::TransportFailed),
    ] {
        {
            let mut mock = state.lock().unwrap();
            mock.failure = Some(StatusCode::from_u16(status).unwrap());
            mock.attempts = 0;
        }
        let error = transport
            .table_row_count(PROJECT, "shop", "orders")
            .unwrap_err();
        assert_eq!(error.code, expected);
        let attempts = state.lock().unwrap().attempts;
        if matches!(status, 429 | 500) {
            assert!((2..=10).contains(&attempts));
        } else {
            assert_eq!(attempts, 1);
        }
        let credential = credentials();
        let key = credential["private_key"]
            .as_str()
            .unwrap()
            .lines()
            .nth(1)
            .unwrap();
        for marker in [TOKEN, ROW, &key[..48]] {
            assert!(!format!("{error} {error:?}").contains(marker));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_conflict_and_delete_race_preserve_other_writer() {
    let (state, mut transport) = server().await;
    transport.ensure_dataset(PROJECT, "US", "shop").unwrap();
    assert!(!transport.table_exists(PROJECT, "shop", "stage").unwrap());
    transport
        .delete_table(PROJECT, "shop", "stage", 123)
        .unwrap();
    let generation = transport.create_table(PROJECT, "shop", "stage").unwrap();
    assert!(transport.table_exists(PROJECT, "shop", "stage").unwrap());
    assert_eq!(
        transport
            .create_table(PROJECT, "shop", "stage")
            .unwrap_err()
            .code,
        TransportErrorCode::ConstraintViolation
    );
    state.lock().unwrap().change_before_delete = true;
    assert_eq!(
        transport
            .delete_table(PROJECT, "shop", "stage", generation)
            .unwrap_err()
            .code,
        TransportErrorCode::ConstraintViolation
    );
    let mock = state.lock().unwrap();
    assert_eq!(mock.deletes, 1);
    assert_eq!(mock.tables["stage"]["etag"], "changed");
}

#[test]
fn api_origin_plaintext_requires_explicit_loopback_opt_in() {
    for (origin, allow) in [
        ("http://127.0.0.1", false),
        ("http://example.invalid", true),
        ("http://127.0.0.1@example.invalid", true),
    ] {
        assert!(
            LiveBigQueryTransport::builder(credentials())
                .api_base(origin.into())
                .allow_insecure_loopback_for_tests(allow)
                .build()
                .is_err()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manifest_is_create_only_and_incomplete_labels_are_rejected() {
    use archway_data_destinations::bigquery::{
        BigQueryJobJournal, BigQueryJobOutcome, BigQueryJobRecord, BigQueryJobTarget,
    };
    let (state, mut transport) = server().await;
    let publish_id = "MiXeD_-0".repeat(8);
    let dataset = "Abcd".repeat(32);
    let id = BigQueryDestination::publish_record_id(PROJECT, "US", &dataset, &publish_id);
    let record = BigQueryJobRecord {
        outcome: BigQueryJobOutcome::Succeeded,
        target: BigQueryJobTarget {
            project: PROJECT.into(),
            location: "US".into(),
            dataset,
            table: String::new(),
        },
        journal: BigQueryJobJournal {
            publish_id,
            fingerprint: "ab".repeat(32),
            content_sha256: "ab".repeat(32),
            stage_generation: 0,
            committed_rows: u64::MAX,
            source_bytes: 123,
        },
    };
    transport
        .register_publish(PROJECT, "US", &id, &record)
        .unwrap();
    let err = transport
        .register_publish(PROJECT, "US", &id, &record)
        .unwrap_err();
    assert_eq!(err.code, TransportErrorCode::ConstraintViolation);
    assert_eq!(transport.job(PROJECT, "US", &id).unwrap(), Some(record));
    state.lock().unwrap().jobs.get_mut(&id).unwrap()["configuration"]["labels"]
        .as_object_mut()
        .unwrap()
        .remove("fp1");
    assert_eq!(
        transport.job(PROJECT, "US", &id).unwrap_err().code,
        TransportErrorCode::InvalidResponse
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn load_rejects_symlinks_and_mismatched_bytes_before_sending() {
    let (state, mut transport) = server().await;
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("file");
    let link = root.join("link");
    std::fs::write(&path, b"PAR1").unwrap();
    std::os::unix::fs::symlink(&path, &link).unwrap();
    let mut j = load_job();
    assert_eq!(
        transport.run_load_job(&j, &link).unwrap_err().code,
        TransportErrorCode::IoFailed
    );
    j.source_sha256 = "ef".repeat(32);
    j.journal.content_sha256 = j.source_sha256.clone();
    assert_eq!(
        transport.run_load_job(&j, &path).unwrap_err().code,
        TransportErrorCode::InvalidResponse
    );
    assert_eq!(state.lock().unwrap().tokens, 0);
}

fn load_job() -> archway_data_destinations::bigquery::BigQueryLoadJob {
    use archway_data_destinations::bigquery::{
        BigQueryJobJournal, BigQueryLoadJob, WriteDisposition,
    };
    BigQueryLoadJob {
        job_id: "archway_load_0_example".into(),
        project: PROJECT.into(),
        location: "US".into(),
        dataset: "shop".into(),
        table: "stage".into(),
        target_generation: 11,
        source_uri: "file:///local".into(),
        source_format: "PARQUET",
        write_disposition: WriteDisposition::WriteTruncate,
        create_disposition: "CREATE_NEVER",
        expected_rows: 2,
        source_sha256: format!("{:x}", Sha256::digest(b"PAR1")),
        source_bytes: 4,
        journal: BigQueryJobJournal {
            publish_id: "run".into(),
            fingerprint: "cd".repeat(32),
            content_sha256: format!("{:x}", Sha256::digest(b"PAR1")),
            stage_generation: 11,
            committed_rows: 2,
            source_bytes: 4,
        },
    }
}

fn stage(state: &Shared) -> archway_data_transports::BigQueryBuilder {
    let mut mock = state.lock().unwrap();
    mock.tables.insert(
        "stage".into(),
        json!({
            "tableReference":{"projectId":PROJECT,"datasetId":"shop","tableId":"stage"},
            "creationTime":"11"
        }),
    );
    builder(&mock.origin)
}

fn builder(origin: &str) -> archway_data_transports::BigQueryBuilder {
    LiveBigQueryTransport::builder(credentials())
        .api_base(origin.to_owned())
        .token_uri(format!("{origin}/token"))
        .allow_insecure_loopback_for_tests(true)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upload_and_poll_deadlines_are_independent() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("file");
    std::fs::write(&path, b"PAR1").unwrap();
    let (state, _) = server().await;
    state.lock().unwrap().delay_upload = true;
    let mut transport = stage(&state)
        .upload_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    assert_eq!(
        transport.run_load_job(&load_job(), &path).unwrap_err().code,
        TransportErrorCode::Timeout
    );
    assert_eq!(state.lock().unwrap().load_polls, 0);

    let (state, _) = server().await;
    let mut transport = stage(&state)
        .poll_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    assert_eq!(
        transport.run_load_job(&load_job(), &path).unwrap_err().code,
        TransportErrorCode::Timeout
    );
    assert_eq!(state.lock().unwrap().load_polls, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_source_on_retry_cannot_finalize_upload() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("file");
    let bytes = b"PAR1origPAR1";
    std::fs::write(&path, bytes).unwrap();
    let mut job = load_job();
    job.source_bytes = bytes.len() as u64;
    job.journal.source_bytes = job.source_bytes;
    job.source_sha256 = format!("{:x}", Sha256::digest(bytes));
    job.journal.content_sha256 = job.source_sha256.clone();
    let (state, _) = server().await;
    state.lock().unwrap().replace_on_retry = Some(path.clone());
    let mut transport = stage(&state).build().unwrap();
    transport.run_load_job(&job, &path).unwrap_err();
    let mock = state.lock().unwrap();
    assert!(mock.replace_on_retry.is_none());
    assert!(mock.uploads.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_definitive_copy_rejections_are_hard_failures() {
    use TransportErrorCode::*;
    use archway_data_destinations::bigquery::{BigQueryCopyJob, WriteDisposition};
    let (state, _) = server().await;
    let mut transport = stage(&state).build().unwrap();
    let job = BigQueryCopyJob {
        job_id: "archway_copy_0_example".into(),
        project: PROJECT.into(),
        location: "US".into(),
        dataset: "shop".into(),
        source_table: "stage".into(),
        source_generation: 11,
        destination_table: "orders".into(),
        write_disposition: WriteDisposition::WriteAppend,
        journal: load_job().journal,
    };
    for (status, expected) in [
        (400, TransportFailed),
        (401, AuthFailed),
        (403, PermissionDenied),
        (404, TableNotFound),
        (408, CommitUncertain),
        (409, CommitUncertain),
        (412, CommitUncertain),
        (503, CommitUncertain),
    ] {
        state.lock().unwrap().job_failure = Some(StatusCode::from_u16(status).unwrap());
        assert_eq!(
            transport.run_copy_job(&job).unwrap_err().code,
            expected,
            "HTTP {status}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflicting_load_requires_matching_labels_and_configuration() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("file");
    std::fs::write(&path, b"PAR1").unwrap();
    let (state, _) = server().await;
    let mut transport = stage(&state).build().unwrap();
    let job = load_job();
    assert_eq!(transport.run_load_job(&job, &path).unwrap(), 2);
    let saved = state.lock().unwrap().jobs[&job.job_id].clone();
    for field in [
        "/configuration/labels",
        "/configuration/load/writeDisposition",
    ] {
        let mut changed = saved.clone();
        *changed.pointer_mut(field).unwrap() = json!("foreign");
        state
            .lock()
            .unwrap()
            .jobs
            .insert(job.job_id.clone(), changed);
        assert_eq!(
            transport.run_load_job(&job, &path).unwrap_err().code,
            TransportErrorCode::ConstraintViolation
        );
    }
    assert_eq!(state.lock().unwrap().uploads.len(), 1);
}
