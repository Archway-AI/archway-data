//! S3 and Iceberg REST mock and journal tests.

use super::*;

#[derive(Default)]
struct Lake {
    objects: BTreeMap<String, (Vec<u8>, Option<String>)>,
    namespaces: BTreeSet<String>,
    tables: BTreeMap<(String, String), Value>,
    metadata_version: u64,
    commits: usize,
}
type SharedLake = Arc<Mutex<Lake>>;

async fn obj_route(
    State(lake): State<SharedLake>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !auth.starts_with("AWS4-HMAC-SHA256 ")
        || !auth.contains(S3_ACCESS_KEY)
        || headers
            .get("x-amz-security-token")
            .and_then(|v| v.to_str().ok())
            != Some(S3_SESSION_TOKEN)
    {
        return resp(403, "");
    }
    let mut lake = lake.lock().unwrap();
    let key = uri.path().trim_start_matches('/').to_string();
    match method {
        Method::PUT => {
            if headers.get("if-none-match").is_none_or(|v| v != "*") {
                return resp(400, "unconditional put refused");
            }
            if lake.objects.contains_key(&key) {
                return resp(412, "");
            }
            let sha = headers
                .get("x-amz-meta-archway-sha256")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            lake.objects.insert(key, (body.to_vec(), sha));
            resp(200, "")
        }
        Method::GET | Method::HEAD => match lake.objects.get(&key) {
            None => resp(404, ""),
            Some((data, sha)) => {
                let mut b = Response::builder().status(200);
                if let Some(sha) = sha {
                    b = b.header("x-amz-meta-archway-sha256", sha.as_str());
                }
                b.body(Body::from(data.clone())).unwrap()
            }
        },
        _ => resp(405, ""),
    }
}

fn table_result(meta: &Value, version: u64) -> Value {
    let loc = meta["location"].as_str().unwrap_or("");
    json!({"metadata-location": format!("{loc}/metadata/{version:05}.metadata.json"), "metadata": meta})
}

fn main_ref(meta: &Value) -> Option<i64> {
    meta["refs"]["main"]["snapshot-id"].as_i64()
}

fn requirements_hold(meta: &Value, reqs: &[Value]) -> bool {
    reqs.iter().all(|r| match r["type"].as_str() {
        Some("assert-table-uuid") => r["uuid"] == meta["table-uuid"],
        Some("assert-ref-snapshot-id") => main_ref(meta) == r["snapshot-id"].as_i64(),
        Some("assert-current-schema-id") => r["current-schema-id"] == meta["current-schema-id"],
        Some("assert-last-assigned-field-id") => {
            r["last-assigned-field-id"] == meta["last-column-id"]
        }
        Some("assert-default-spec-id") => r["default-spec-id"] == meta["default-spec-id"],
        _ => false,
    })
}

fn apply_updates(meta: &mut Value, updates: &[Value], lake: &Lake) -> Result<(), u16> {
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
                let list = snap["manifest-list"].as_str().ok_or(400u16)?;
                let key = list.strip_prefix("s3://").ok_or(400u16)?;
                if !lake.objects.contains_key(key) {
                    return Err(400);
                }
                meta["last-sequence-number"] = json!(seq);
                meta["snapshots"].as_array_mut().ok_or(500u16)?.push(snap);
            }
            Some("set-snapshot-ref") => {
                let id = u["snapshot-id"].as_i64().ok_or(400u16)?;
                meta["refs"]["main"] = json!({"snapshot-id": id, "type": "branch"});
                meta["current-snapshot-id"] = json!(id);
            }
            _ => return Err(400),
        }
    }
    Ok(())
}

async fn catalog_route(
    State(lake): State<SharedLake>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if headers.get("authorization").and_then(|v| v.to_str().ok())
        != Some(format!("Bearer {CATALOG_TOKEN}").as_str())
    {
        return json_resp(
            401,
            &json!({"error": {"message": "bad token", "type": "NotAuthorizedException", "code": 401}}),
        );
    }
    let mut lake = lake.lock().unwrap();
    let path = uri.path().to_string();
    if path == "/v1/config" && method == Method::GET {
        return json_resp(
            200,
            &json!({"defaults": {}, "overrides": {"prefix": PREFIX}}),
        );
    }
    let Some(rest) = path.strip_prefix(&format!("/v1/{PREFIX}/")) else {
        return resp(404, "");
    };
    let segs: Vec<&str> = rest.split('/').collect();
    let req: Value = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body).unwrap()
    };
    let not_found = |kind: &str| {
        json_resp(
            404,
            &json!({"error": {"message": "missing", "type": kind, "code": 404}}),
        )
    };
    match (method, segs.as_slice()) {
        (Method::GET, ["namespaces", ns]) => {
            if lake.namespaces.contains(*ns) {
                json_resp(200, &json!({"namespace": [ns], "properties": {}}))
            } else {
                not_found("NoSuchNamespaceException")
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
            lake.namespaces.insert(ns);
            json_resp(
                200,
                &json!({"namespace": req["namespace"], "properties": {}}),
            )
        }
        (Method::POST, ["namespaces", ns, "tables"]) => {
            let name = req["name"].as_str().unwrap_or("").to_string();
            let key = (ns.to_string(), name);
            if lake.tables.contains_key(&key) {
                return resp(409, "");
            }
            let mut schema = req["schema"].clone();
            schema["schema-id"] = json!(0);
            let last_col = schema["fields"]
                .as_array()
                .map(|f| f.iter().filter_map(|x| x["id"].as_i64()).max().unwrap_or(0))
                .unwrap_or(0);
            let meta = json!({
                "format-version": 2,
                "table-uuid": format!("00000000-0000-4000-8000-{:012}", lake.tables.len() + 1),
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
            lake.metadata_version += 1;
            let out = table_result(&meta, lake.metadata_version);
            lake.tables.insert(key, meta);
            json_resp(200, &out)
        }
        (Method::GET, ["namespaces", ns, "tables", t]) => {
            let version = lake.metadata_version;
            match lake.tables.get(&(ns.to_string(), t.to_string())) {
                Some(meta) => json_resp(200, &table_result(meta, version)),
                None => not_found("NoSuchTableException"),
            }
        }
        (Method::POST, ["namespaces", ns, "tables", t]) => {
            lake.commits += 1;
            let key = (ns.to_string(), t.to_string());
            let Some(mut meta) = lake.tables.get(&key).cloned() else {
                return resp(404, "");
            };
            let reqs = req["requirements"].as_array().cloned().unwrap_or_default();
            if !requirements_hold(&meta, &reqs) {
                return json_resp(
                    409,
                    &json!({"error": {"message": "requirement failed", "type": "CommitFailedException", "code": 409}}),
                );
            }
            let updates = req["updates"].as_array().cloned().unwrap_or_default();
            if let Err(code) = apply_updates(&mut meta, &updates, &lake) {
                return resp(code, "");
            }
            lake.metadata_version += 1;
            let out = table_result(&meta, lake.metadata_version);
            lake.tables.insert(key, meta);
            json_resp(200, &out)
        }
        _ => resp(404, ""),
    }
}

/// What a REST catalog publish reports, written out so a change to it is deliberate.
fn remote_capabilities() -> Value {
    json!({"atomicity_scope": "per_table_rest_commit_with_journal",
           "visible_steps": ["namespace_created_if_missing", "empty_table_created_if_missing",
                             "parquet_and_manifest_upload_per_table",
                             "durable_journal_entry_per_table", "rest_catalog_commit_per_table"],
           "recovery_mode": "journal_and_snapshot_history_reconciliation",
           "supports_idempotent_retry": true, "supports_compat_views": false})
}

fn local_capabilities() -> Value {
    json!({"atomicity_scope": "per_table_version_hint_and_namespace_commit",
           "visible_steps": ["data_and_metadata_files", "namespace_commit_pointer",
                             "version_hint_per_table"],
           "recovery_mode": "next_publish_rolls_forward_version_hints",
           "supports_idempotent_retry": false, "supports_compat_views": false})
}

fn local_iceberg(t: &Tenant) -> DestinationSpec {
    DestinationSpec::Iceberg {
        catalog_uri: String::new(),
        warehouse: format!("file://{}", t.root.join("warehouse").display()),
        credential_env: "M3_ICEBERG_CREDENTIALS".into(),
    }
}

/// A loopback object store and REST catalog, the spec that names them and its
/// credential environment.
fn remote_iceberg(lake: &SharedLake) -> (DestinationSpec, HashMap<String, String>) {
    let obj_url = serve(Router::new().fallback(obj_route).with_state(lake.clone()));
    let cat_url = serve(
        Router::new()
            .fallback(catalog_route)
            .with_state(lake.clone()),
    );
    let credentials = json!({
        "catalog_token": CATALOG_TOKEN, "catalog_warehouse": "synthetic-warehouse",
        "s3_access_key_id": S3_ACCESS_KEY, "s3_secret_access_key": S3_SECRET_KEY,
        "s3_session_token": S3_SESSION_TOKEN, "s3_region": "us-east-1",
        "s3_endpoint": obj_url, "s3_addressing": "path",
    });
    let spec = DestinationSpec::Iceberg {
        catalog_uri: cat_url,
        warehouse: WAREHOUSE.into(),
        credential_env: "M3_ICEBERG_CREDENTIALS".into(),
    };
    let env = HashMap::from([(
        "M3_ICEBERG_CREDENTIALS".to_string(),
        credentials.to_string(),
    )]);
    (spec, env)
}

#[test]
fn local_iceberg_publish_reports_filesystem_catalog_capabilities_on_every_publish() {
    let mut t = Tenant::new();
    let spec = local_iceberg(&t);
    assert_eq!(
        serde_json::to_value(archway_data_destinations::capabilities_for_spec(&spec)).unwrap(),
        local_capabilities()
    );
    t.set_destination("lake_live", spec);
    let source = t.source_db();
    let seams = LiveTestOverrides::default();
    // Without and with `--live`, then the same publish ID again: the filesystem
    // catalog never replays, so each publish commits a new snapshot.
    let mut snapshots = BTreeSet::new();
    for live in [false, true, true] {
        let publish = PublishArgs {
            live,
            ..args("lake_live", &source)
        };
        let out = run_publish(&t.manifest, &HashMap::new(), publish, &seams).unwrap();
        assert_eq!(out.code, 0, "{:?}", out.error);
        let receipt = out.receipt.unwrap();
        assert_eq!(receipt["destination_kind"], "iceberg");
        assert_eq!(receipt["replayed"], false);
        assert_eq!(receipt["table_outcomes"]["orders"], "committed");
        assert_eq!(receipt["destination_capabilities"], local_capabilities());
        snapshots.insert(receipt["snapshot_id"].as_str().unwrap().to_owned());
    }
    assert_eq!(snapshots.len(), 3);
}

#[test]
fn auto_publish_receipts_carry_local_and_remote_iceberg_capabilities_through_replay() {
    use archway_data_manifest::PublishTargetSpec;

    let lake: SharedLake = Arc::default();
    let mut t = Tenant::new();
    let (remote, env) = remote_iceberg(&lake);
    let target = |name: &str, live, destination| PublishTargetSpec {
        name: name.into(),
        live,
        required: true,
        apply_compat_views: false,
        destination,
        write_mode: Default::default(),
        tables: Some(vec!["orders".into()]),
    };
    t.manifest.connectors[0].publish_targets = vec![
        target("lake_local", false, local_iceberg(&t)),
        target("lake_remote", true, remote),
    ];
    let source = t.source_db();
    let connector = &t.manifest.connectors[0];
    let (raw, _) = super::source_paths(&t.manifest, connector);
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    duckdb::Connection::open(&source)
        .unwrap()
        .execute_batch("CREATE SCHEMA src_m3; CREATE TABLE src_m3.orders AS FROM main.orders; DROP TABLE main.orders;")
        .unwrap();
    fs::rename(source, raw).unwrap();
    let seams = LiveTestOverrides {
        allow_insecure_loopback_for_tests: true,
        ..LiveTestOverrides::default()
    };

    // The second run repeats the run ID: the REST catalog replays from its journal
    // and snapshot history, the filesystem catalog commits again.
    for replayed in [false, true] {
        let mut publisher = super::AutoPublisher {
            manifest: &t.manifest,
            connector,
            seams: &seams,
            last_verification: None,
        };
        let report = super::auto_publish_with(&env, "run-1", None, &mut publisher);
        let json = serde_json::to_value(&report).unwrap();
        assert_no_secrets(&json.to_string());
        assert!(report.all_required_ok, "{json}");
        assert_eq!((report.targets_ok, report.targets_failed), (2, 0));
        let [local, remote] = json["results"].as_array().unwrap().as_slice() else {
            panic!("expected two target results: {json}");
        };
        assert_eq!(local["receipt"]["destination_kind"], "iceberg");
        assert_eq!(local["receipt"]["replayed"], false);
        assert_eq!(
            local["receipt"]["destination_capabilities"],
            local_capabilities()
        );
        assert_eq!(remote["receipt"]["destination_kind"], "iceberg");
        assert_eq!(remote["receipt"]["replayed"], replayed);
        assert_eq!(remote["receipt"]["rows_exported"], 2);
        assert_eq!(
            remote["receipt"]["destination_capabilities"],
            remote_capabilities()
        );
        assert_eq!(lake.lock().unwrap().commits, 1);
    }
}

#[test]
fn live_remote_iceberg_publish_against_loopback_mock_with_durable_journal() {
    let lake: SharedLake = Arc::default();
    let mut t = Tenant::new();
    let (spec, env) = remote_iceberg(&lake);
    let DestinationSpec::Iceberg {
        catalog_uri: cat_url,
        ..
    } = spec.clone()
    else {
        unreachable!()
    };
    assert_eq!(
        serde_json::to_value(archway_data_destinations::capabilities_for_spec(&spec)).unwrap(),
        remote_capabilities()
    );
    t.set_destination("lake_live", spec);
    let source = t.source_db();
    let seams = LiveTestOverrides {
        allow_insecure_loopback_for_tests: true,
        ..LiveTestOverrides::default()
    };
    let out = run_publish(&t.manifest, &env, args("lake_live", &source), &seams).unwrap();
    let text = format!("{:?} {:?}", out.receipt, out.error);
    assert_no_secrets(&text);
    assert_eq!(out.code, 0, "{text}");
    let receipt = out.receipt.unwrap();
    assert_eq!(receipt["schema"], "archway.destination-publish/1");
    assert_eq!(receipt["destination_kind"], "iceberg");
    assert_eq!(receipt["rows_exported"], 2);
    assert_eq!(receipt["table_outcomes"]["orders"], "created_committed");
    assert_eq!(receipt["destination_capabilities"], remote_capabilities());
    assert_eq!(lake.lock().unwrap().commits, 1);

    // One durable, owner-only journal per destination inside state_root/publish-journals.
    let dir = t.root.join("state/publish-journals");
    assert_eq!(
        fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let journals: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.to_string_lossy().ends_with(".journal.json"))
        .collect();
    assert_eq!(journals.len(), 1, "{journals:?}");
    let expected =
        super::publish_journal_path(&t.manifest, "lake_live", &cat_url, WAREHOUSE).unwrap();
    assert_eq!(journals[0], expected);
    let meta = fs::symlink_metadata(&journals[0]).unwrap();
    assert!(meta.is_file());
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    assert_no_secrets(&fs::read_to_string(&journals[0]).unwrap());

    // A retry with the same publish id reuses the journal and replays (no second commit).
    let out = run_publish(&t.manifest, &env, args("lake_live", &source), &seams).unwrap();
    assert_eq!(out.code, 0, "{:?}", out.error);
    let replay = out.receipt.unwrap();
    assert_eq!(replay["replayed"], true);
    assert_eq!(replay["table_outcomes"]["orders"], "replayed");
    assert_eq!(replay["destination_capabilities"], remote_capabilities());
    assert_eq!(lake.lock().unwrap().commits, 1);

    // Without the loopback test seam the plain-HTTP catalog is refused (exit 2), scrubbed.
    let out = run_publish(
        &t.manifest,
        &env,
        args("lake_live", &source),
        &LiveTestOverrides::default(),
    )
    .unwrap();
    assert_eq!(out.code, 2, "{:?}", out.error);
    assert_no_secrets(&format!("{:?}", out.error));
}

#[test]
fn journal_paths_are_destination_scoped_and_refuse_symlinks() {
    let t = Tenant::new();
    let a = super::publish_journal_path(&t.manifest, "a", "https://c.example", WAREHOUSE).unwrap();
    let b = super::publish_journal_path(&t.manifest, "b", "https://c.example", WAREHOUSE).unwrap();
    let c = super::publish_journal_path(&t.manifest, "a", "https://d.example", WAREHOUSE).unwrap();
    assert_ne!(a, b);
    assert_ne!(a, c);
    assert_eq!(
        a,
        super::publish_journal_path(&t.manifest, "a", "https://c.example", WAREHOUSE).unwrap()
    );
    let dir = t.root.join("state/publish-journals");
    fs::remove_dir(&dir).unwrap();
    std::os::unix::fs::symlink(&t.root, &dir).unwrap();
    assert!(matches!(
        super::publish_journal_path(&t.manifest, "a", "https://c.example", WAREHOUSE),
        Err(archway_data_destinations::DestinationError::Symlink(_))
    ));
}
