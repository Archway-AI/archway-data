//! BigQuery mock and live publication tests.

use super::*;

#[derive(Default)]
struct Warehouse {
    tokens: usize,
    datasets: BTreeMap<String, Value>,
    jobs: BTreeMap<String, Value>,
    tables: BTreeMap<String, Value>,
    uploads: usize,
    /// Every copy job into this table finishes with a backend error.
    fail_copy: Option<&'static str>,
    /// The next copy job into this table is lost: never run, acknowledged with garbage.
    lose_copy_ack: Option<&'static str>,
}
type SharedWarehouse = Arc<Mutex<Warehouse>>;

fn find(haystack: &[u8], needle: &[u8]) -> usize {
    haystack
        .windows(needle.len())
        .position(|w| w == needle)
        .unwrap()
}

/// The job document of a `multipart/related` upload.
fn multipart_job(headers: &HeaderMap, body: &[u8]) -> Value {
    let mime = headers["content-type"].to_str().unwrap();
    let boundary = mime.split_once("boundary=").unwrap().1.trim_matches('"');
    let start = find(body, b"\r\n\r\n") + 4;
    let end = start + find(&body[start..], format!("\r\n--{boundary}").as_bytes());
    serde_json::from_slice(&body[start..end]).unwrap()
}

fn bq_submit(mock: &mut Warehouse, mut job: Value, upload: bool) -> Response {
    let id = job["jobReference"]["jobId"].as_str().unwrap().to_owned();
    if mock.jobs.contains_key(&id) {
        return resp(409, "");
    }
    let config = job["configuration"].clone();
    if upload {
        let table = config["load"]["destinationTable"]["tableId"]
            .as_str()
            .unwrap();
        let stage = mock.tables.get_mut(table).unwrap();
        stage["numRows"] = json!("2");
        stage["etag"] = json!("loaded");
        mock.uploads += 1;
        job["statistics"] = json!({"load": {"outputRows": "2"}});
    } else if let Some(copy) = config.get("copy") {
        let target = copy["destinationTable"]["tableId"].as_str().unwrap();
        if mock.lose_copy_ack == Some(target) {
            mock.lose_copy_ack = None;
            return resp(200, "truncated");
        }
        if mock.fail_copy == Some(target) {
            job["status"] = json!({"state": "DONE", "errorResult": {"reason": "backendError"}});
            mock.jobs.insert(id, job.clone());
            return json_resp(200, &job);
        }
        let source = copy["sourceTable"]["tableId"].as_str().unwrap();
        let rows = mock.tables[source]["numRows"].clone();
        let target = copy["destinationTable"]["tableId"]
            .as_str()
            .unwrap()
            .to_owned();
        mock.tables.insert(
            target,
            json!({"tableReference": copy["destinationTable"], "creationTime": "1700000000042",
                   "numRows": rows, "etag": "final"}),
        );
    }
    job["status"] = json!({"state": "DONE"});
    mock.jobs.insert(id, job.clone());
    json_resp(200, &job)
}

async fn bq_route(
    State(shared): State<SharedWarehouse>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut mock = shared.lock().unwrap();
    if method == Method::POST && uri.path() == "/token" {
        let form: BTreeMap<_, _> = url_form(&body);
        if form.get("grant_type").map(String::as_str) != Some("refresh_token")
            || form.get("client_secret").map(String::as_str) != Some(BQ_CLIENT_SECRET)
            || form.get("refresh_token").map(String::as_str) != Some(BQ_REFRESH_TOKEN)
        {
            return resp(401, "");
        }
        mock.tokens += 1;
        return json_resp(
            200,
            &json!({"access_token": BQ_ACCESS_TOKEN, "token_type": "Bearer", "expires_in": 3600}),
        );
    }
    if headers.get("authorization").and_then(|v| v.to_str().ok())
        != Some(format!("Bearer {BQ_ACCESS_TOKEN}").as_str())
    {
        return resp(401, "");
    }
    let json_body = || serde_json::from_slice::<Value>(&body).unwrap();
    let found = |item: Option<&Value>| match item {
        Some(v) => json_resp(200, v),
        None => resp(404, ""),
    };
    let parts: Vec<&str> = uri.path().trim_matches('/').split('/').collect();
    if let ["upload", "bigquery", "v2", "projects", BQ_PROJECT, "jobs"] = parts.as_slice() {
        let job = multipart_job(&headers, &body);
        return bq_submit(&mut mock, job, true);
    }
    let ["bigquery", "v2", "projects", BQ_PROJECT, tail @ ..] = parts.as_slice() else {
        return resp(404, "");
    };
    match (method, tail) {
        (Method::GET, ["jobs", id]) => found(mock.jobs.get(*id)),
        (Method::POST, ["jobs"]) => bq_submit(&mut mock, json_body(), false),
        (Method::GET, ["datasets", id]) => found(mock.datasets.get(*id)),
        (Method::POST, ["datasets"]) => {
            let dataset = json_body();
            let id = dataset["datasetReference"]["datasetId"].as_str().unwrap();
            if mock.datasets.contains_key(id) {
                return resp(409, "");
            }
            mock.datasets.insert(id.to_owned(), dataset.clone());
            json_resp(200, &dataset)
        }
        (Method::POST, ["datasets", _, "tables"]) => {
            let mut table = json_body();
            let name = table["tableReference"]["tableId"]
                .as_str()
                .unwrap()
                .to_owned();
            if mock.tables.contains_key(&name) {
                return resp(409, "");
            }
            table["creationTime"] = json!("1700000000000");
            table["etag"] = json!("created");
            table["numRows"] = json!("0");
            mock.tables.insert(name, table.clone());
            json_resp(200, &table)
        }
        (Method::GET, ["datasets", _, "tables", name]) => found(mock.tables.get(*name)),
        (Method::DELETE, ["datasets", _, "tables", name]) => {
            let Some(table) = mock.tables.get(*name) else {
                return resp(404, "");
            };
            let tag = headers
                .get("if-match")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if tag.trim_matches('"') != table["etag"].as_str().unwrap_or("") {
                return resp(412, "");
            }
            mock.tables.remove(*name);
            resp(204, "")
        }
        _ => resp(404, ""),
    }
}

fn url_form(body: &[u8]) -> BTreeMap<String, String> {
    let decode = |s: &str| {
        let s = s.replace('+', " ");
        let bytes = s.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%'
                && i + 2 < bytes.len()
                && let Ok(b) = u8::from_str_radix(&s[i + 1..i + 3], 16)
            {
                out.push(b);
                i += 3;
                continue;
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8(out).unwrap()
    };
    std::str::from_utf8(body)
        .unwrap()
        .split('&')
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| (decode(k), decode(v)))
        .collect()
}

fn bigquery_env() -> HashMap<String, String> {
    let credentials = json!({
        "type": "authorized_user", "client_id": "synthetic-client.apps.example",
        "client_secret": BQ_CLIENT_SECRET, "refresh_token": BQ_REFRESH_TOKEN,
    });
    HashMap::from([("M3_BQ_CREDENTIALS".to_string(), credentials.to_string())])
}

#[test]
fn live_bigquery_applies_the_raw_pack_only_when_requested() {
    let state: SharedWarehouse = Arc::default();
    let origin = serve(Router::new().fallback(bq_route).with_state(state.clone()));
    let mut t = Tenant::new();
    let connector = &mut t.manifest.connectors[0];
    connector.kind = archway_data_manifest::ConnectorKind::RestSource;
    connector.provider = "notion".into();
    let path = t.root.join("sources/notion.json");
    let pack = archway_data_rest::generate_erd_pack("notion").unwrap();
    fs::write(&path, serde_json::to_vec(&pack.spec).unwrap()).unwrap();
    connector.spec_path = Some(path);
    let source = t.root.join("source.duckdb");
    let db = duckdb::Connection::open(&source).unwrap();
    db.execute_batch("CREATE SCHEMA src_m3").unwrap();
    for stream in pack.spec.streams {
        db.execute_batch(&format!(
            "CREATE TABLE src_m3.{} AS SELECT * FROM range(2)",
            stream.name
        ))
        .unwrap();
    }
    drop(db);
    // A hand-crafted `rest_source` fixture: no sync ever established its generation.
    let unverified = |connector: &str, source: &Path| PublishArgs {
        allow_unverified_generation: true,
        ..args(connector, source)
    };
    let env = bigquery_env();
    let seams = LiveTestOverrides {
        bigquery_api_base: Some(origin.clone()),
        bigquery_token_uri: Some(format!("{origin}/token")),
        allow_insecure_loopback_for_tests: true,
        ..Default::default()
    };
    let mut opts = unverified("bq_live", &source);
    let out = run_publish(&t.manifest, &env, opts, &seams).unwrap();
    assert_eq!(out.code, 0, "{:?}", out.error);
    let original = out.receipt.unwrap();
    assert!(original.get("compat_views_applied").is_none());
    assert_eq!(state.lock().unwrap().datasets.len(), 1);
    let uploads = state.lock().unwrap().uploads;

    opts = unverified("bq_live", &source);
    opts.apply_compat_views = true;
    let out = run_publish(&t.manifest, &env, opts, &seams).unwrap();
    assert_eq!(out.code, 0, "{:?}", out.error);
    let replay = out.receipt.unwrap();
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["compat_views_applied"], 3);
    for key in [
        "tables_published",
        "rows_exported",
        "bytes_written",
        "checksums",
    ] {
        assert_eq!(replay[key], original[key]);
    }
    let mock = state.lock().unwrap();
    assert_eq!(mock.uploads, uploads);
    assert_eq!(mock.datasets["notion_fivetran"]["location"], "US");
    assert!(mock.jobs.values().any(|job| {
        job["configuration"]["query"]["query"]
            .as_str()
            .is_some_and(|sql| {
                sql.starts_with("CREATE OR REPLACE VIEW `synthetic-proj.notion_fivetran.database`")
                    && sql.contains("FROM `synthetic-proj.bq_live.databases`")
            })
    }));
}

#[test]
fn live_bigquery_publish_against_loopback_mock() {
    let state: SharedWarehouse = Arc::default();
    let origin = serve(Router::new().fallback(bq_route).with_state(state.clone()));
    let t = Tenant::new();
    let source = t.source_db();
    let env = bigquery_env();
    let seams = LiveTestOverrides {
        bigquery_api_base: Some(origin.clone()),
        bigquery_token_uri: Some(format!("{origin}/token")),
        allow_insecure_loopback_for_tests: true,
        ..Default::default()
    };
    let out = run_publish(&t.manifest, &env, args("bq_live", &source), &seams).unwrap();
    let text = format!("{:?} {:?}", out.receipt, out.error);
    assert_no_secrets(&text);
    assert_eq!(out.code, 0, "{text}");
    let receipt = out.receipt.unwrap();
    assert_eq!(receipt["schema"], "archway.destination-publish/1");
    assert_eq!(receipt["destination_kind"], "bigquery");
    assert_eq!(receipt["rows_exported"], 2);
    assert_eq!(
        receipt["destination_capabilities"],
        json!({"atomicity_scope": "per_table_load_then_views",
               "visible_steps": ["table_copy_per_table", "dataset_and_view_statements"],
               "recovery_mode": "retry_same_publish_id",
               "supports_idempotent_retry": true, "supports_compat_views": true})
    );
    let mock = state.lock().unwrap();
    assert_eq!(mock.tokens, 1);
    assert_eq!(mock.uploads, 1);
    assert_eq!(mock.tables["orders"]["numRows"], "2");
    // The staging root is owner-only and left empty.
    let staging = t.root.join("work/staging/bigquery");
    let mode = fs::metadata(&staging).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o700);
    assert_eq!(fs::read_dir(&staging).unwrap().count(), 0);

    // Without the test seam the same credentials never reach a non-HTTPS origin.
    let out = run_publish(
        &t.manifest,
        &env,
        args("bq_live", &source),
        &LiveTestOverrides {
            bigquery_api_base: Some(origin),
            ..LiveTestOverrides::default()
        },
    )
    .unwrap();
    assert_eq!(out.code, 2, "{:?}", out.error);
    assert_no_secrets(&format!("{:?}", out.error));
}

/// A tenant whose `bq_live` connector auto-publishes `customers` and `orders` to one live
/// BigQuery target.
fn auto_publish_tenant() -> Tenant {
    use archway_data_manifest::PublishTargetSpec;
    let mut t = Tenant::new();
    let connector = &mut t.manifest.connectors[0];
    connector.publish_targets = vec![PublishTargetSpec {
        name: "warehouse".into(),
        live: true,
        required: true,
        apply_compat_views: false,
        destination: connector.destination.clone(),
        write_mode: Default::default(),
        tables: None,
    }];
    let (raw, _) = super::source_paths(&t.manifest, &t.manifest.connectors[0]);
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    duckdb::Connection::open(&raw)
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA src_m3;
             CREATE TABLE src_m3.customers AS SELECT * FROM range(2) t(id);
             CREATE TABLE src_m3.orders AS SELECT * FROM range(2) t(id);",
        )
        .unwrap();
    t
}

fn auto_publish_bigquery(
    t: &Tenant,
    seams: &LiveTestOverrides,
) -> archway_data_destinations::AutoPublishReport {
    let mut publisher = AutoPublisher {
        manifest: &t.manifest,
        connector: &t.manifest.connectors[0],
        seams,
        last_verification: None,
    };
    auto_publish_with(&bigquery_env(), "run-1", None, &mut publisher)
}

fn target_verification(
    report: &archway_data_destinations::AutoPublishReport,
) -> &archway_data_destinations::PostPublishVerification {
    let outcome = &report.results[0];
    assert!(!outcome.ok, "{outcome:?}");
    assert_no_secrets(&serde_json::to_string(report).unwrap());
    outcome
        .post_publish_verification
        .as_ref()
        .expect("a failed target reports its verification")
}

#[test]
fn auto_publish_keeps_partial_bigquery_evidence_through_exhausted_retries() {
    let state: SharedWarehouse = Arc::default();
    let origin = serve(Router::new().fallback(bq_route).with_state(state.clone()));
    let seams = LiveTestOverrides {
        bigquery_api_base: Some(origin.clone()),
        bigquery_token_uri: Some(format!("{origin}/token")),
        allow_insecure_loopback_for_tests: true,
        ..Default::default()
    };
    let t = auto_publish_tenant();
    state.lock().unwrap().fail_copy = Some("orders");

    let report = auto_publish_bigquery(&t, &seams);
    let v = target_verification(&report);
    assert_eq!(v.verification_mode, "unverified_partial");
    assert!(v.verified_tables.is_empty());
    assert_eq!(v.visible_before_failure, ["customers"]);
    assert_eq!(v.uncommitted_or_pending, ["orders"]);
    assert!(!v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        [
            "tables customers are visible in the destination from this publish; do not assume the destination is unchanged",
            "retry with the same publish_id and input: committed copy jobs are found in job history and skipped",
            "delete leftover __archway_stage tables only if no publish with this publish_id is still running",
        ]
    );
    assert_eq!(state.lock().unwrap().tables["customers"]["etag"], "final");

    // Retries under the same run ID exhaust the copy attempts of `orders`. The resulting
    // `Unsupported` error still reports `customers`, committed by the first attempt.
    let mut report = report;
    for _ in 0..32 {
        if report.results[0]
            .error
            .as_deref()
            .is_some_and(|e| e.contains("too many"))
        {
            break;
        }
        report = auto_publish_bigquery(&t, &seams);
    }
    let error = report.results[0].error.as_deref().unwrap();
    assert!(error.contains("too many"), "{error}");
    let v = target_verification(&report);
    assert_eq!(v.verification_mode, "unverified_partial");
    assert_eq!(v.visible_before_failure, ["customers"]);
    assert_eq!(v.uncommitted_or_pending, ["orders"]);
}

#[test]
fn auto_publish_reports_an_uncertain_bigquery_copy_as_manual() {
    let state: SharedWarehouse = Arc::default();
    let origin = serve(Router::new().fallback(bq_route).with_state(state.clone()));
    let seams = LiveTestOverrides {
        bigquery_api_base: Some(origin.clone()),
        bigquery_token_uri: Some(format!("{origin}/token")),
        allow_insecure_loopback_for_tests: true,
        ..Default::default()
    };
    let t = auto_publish_tenant();
    state.lock().unwrap().lose_copy_ack = Some("orders");

    let report = auto_publish_bigquery(&t, &seams);
    let outcome = &report.results[0];
    assert!(
        outcome
            .error
            .as_deref()
            .is_some_and(|e| e.contains("commit outcome unknown")),
        "{outcome:?}"
    );
    let v = target_verification(&report);
    assert_eq!(v.verification_mode, "unverified_partial");
    assert_eq!(v.visible_before_failure, ["customers"]);
    assert_eq!(v.uncommitted_or_pending, ["orders"]);
    assert!(v.manual_intervention_required);
    assert_eq!(
        v.recovery_steps,
        [
            "tables customers are visible in the destination from this publish; do not assume the destination is unchanged",
            "the commit outcome of orders is unknown; inspect the destination before any other publish",
            "retry with the same publish_id and input: committed copy jobs are found in job history and skipped",
            "delete leftover __archway_stage tables only if no publish with this publish_id is still running",
        ]
    );
}
