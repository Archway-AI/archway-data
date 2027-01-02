#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use archway_data_core::OperationLock;
use archway_data_ledger::{SyncLedger, SyncResult};
use chrono::Utc;
use serde_json::{Value, json};

fn cli(root: &Path, args: &[&str], env: &[(&str, &str)], code: i32) -> Value {
    let out = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(root)
        .env_clear()
        .envs(env.iter().copied())
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(!stdout.contains("invalid_marker") && !stderr.contains("invalid_marker"));
    assert_eq!(out.status.code(), Some(code), "{args:?} {stdout} {stderr}");
    let line = if (code == 2 || code == 3) && args[0] != "connect" {
        assert!(stdout.is_empty());
        stderr
    } else {
        stdout
    };
    assert_eq!(line.lines().count(), 1);
    serde_json::from_str(&line).unwrap()
}

const CDC: &[&str] = &[
    "cdc",
    "--spec",
    "cdc.json",
    "--duckdb",
    "raw.duckdb",
    "--dataset",
    "src_orders",
];

fn spec() -> Value {
    json!({
        "dsn_env": "SOURCE_PG_DSN",
        "slot_name": "orders_slot",
        "publication_name": "orders_pub",
        "tables": [{"table":"orders", "primary_key":["id"], "write_disposition":"merge"}]
    })
}

#[test]
fn cdc_applies_overrides_before_validation_and_requires_dsn_before_writing() {
    let tmp = tempfile::tempdir().unwrap();
    let root = &tmp.path().canonicalize().unwrap();
    let mut doc = spec();
    doc["max_transactions"] = json!(0);
    doc["idle_timeout_ms"] = json!(0);
    doc["max_wal_lag_bytes"] = json!(0);
    fs::write(root.join("cdc.json"), doc.to_string()).unwrap();
    cli(root, CDC, &[], 2);
    for mode in ["auto", "always", "never"] {
        let mut args = CDC.to_vec();
        args.extend([
            "--max-transactions",
            "10",
            "--idle-timeout-ms",
            "200",
            "--snapshot-mode",
            mode,
            "--max-wal-lag-bytes",
            "1048576",
        ]);
        let report = cli(root, &args, &[], 3);
        assert!(report["error"].as_str().unwrap().contains("DSN"));
    }
    assert_eq!(fs::read_dir(root).unwrap().count(), 1);
}

#[test]
fn cdc_rejects_bad_json_fields_and_locks_the_target_before_sync() {
    let tmp = tempfile::tempdir().unwrap();
    let root = &tmp.path().canonicalize().unwrap();
    let file = root.join("cdc.json");
    fs::write(&file, r#"{"invalid_marker":"unexpected"}"#).unwrap();
    cli(root, CDC, &[], 2);
    fs::write(&file, spec().to_string()).unwrap();
    let mut reserved = CDC.to_vec();
    *reserved.last_mut().unwrap() = "pg_catalog";
    cli(root, &reserved, &[], 2);
    let db = root.join("raw.duckdb");
    let lock = OperationLock::acquire_exclusive(&db, Duration::ZERO).unwrap();
    let env = &[("SOURCE_PG_DSN", "invalid_marker")];
    let busy = cli(root, CDC, env, 2);
    assert!(busy["error"].as_str().unwrap().contains("lock"));
    assert!(!db.exists());
    drop(lock);
    let invalid = cli(root, CDC, env, 2);
    assert!(
        invalid["error"]
            .as_str()
            .unwrap()
            .contains("connection settings")
    );
}

#[test]
fn generate_source_lists_all_providers_with_counts_in_name_order() {
    let tmp = tempfile::tempdir().unwrap();
    let root = &tmp.path().canonicalize().unwrap();
    let report = cli(root, &["generate-source", "--list"], &[], 0);
    let providers = report["providers"].as_array().unwrap();
    let mut expected = archway_data_rest::list_builtin_packs();
    assert_eq!(expected.len(), 31);
    assert_eq!(providers.len(), expected.len());
    expected.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    for (pack, summary) in providers.iter().zip(expected) {
        let name = summary.name.as_str();
        assert_eq!(pack["provider"], name);
        assert_eq!(pack["certification"], summary.certification, "{name}");
        for field in ["streams", "entities"] {
            assert!(pack[field].as_u64().unwrap() > 0);
        }
        assert_eq!(
            pack["improvements"].as_u64().unwrap() > 0,
            archway_data_rest::list_erd_packs().contains(&name)
        );
    }
    assert_eq!(fs::read_dir(root).unwrap().count(), 0);
}

#[test]
fn generate_source_verification_failure_leaves_output_absent() {
    let tmp = tempfile::tempdir().unwrap();
    let root = &tmp.path().canonicalize().unwrap();
    // Offline verification needs a temporary workspace.
    let invalid = root.join("not-a-directory");
    fs::write(&invalid, []).unwrap();
    cli(
        root,
        &[
            "generate-source",
            "--provider",
            "stripe",
            "--output-dir",
            "pack",
            "--verify",
        ],
        &[("TMPDIR", invalid.to_str().unwrap())],
        2,
    );
    assert!(!root.join("pack").exists());
}

#[test]
fn generate_source_writes_and_verifies_stripe_and_requires_force_to_overwrite() {
    let tmp = tempfile::tempdir().unwrap();
    let root = &tmp.path().canonicalize().unwrap();
    let mut args = vec![
        "generate-source",
        "--provider",
        "stripe",
        "--output-dir",
        "pack",
        "--verify",
    ];
    let report = cli(root, &args, &[], 0);
    assert_eq!(report["verification"]["offline"]["passed"], true);
    let views = report["verification"]["view_rows"].as_object().unwrap();
    assert_eq!(views.len(), 15);
    let dir = root.join("pack");
    let read = |name: &str| fs::read(dir.join(name)).unwrap();
    let spec: archway_data_rest::RestSourceSpec =
        serde_json::from_slice(&read("source.rest.json")).unwrap();
    spec.validate().unwrap();
    let audit: archway_data_rest::ErdPackAudit =
        serde_json::from_slice(&read("erd-audit.json")).unwrap();
    assert_eq!(audit.provider, "stripe");
    assert_eq!(audit.entities.len(), views.len());
    for entity in &audit.entities {
        assert!(views.contains_key(&entity.compat_view));
    }
    let sql = String::from_utf8(read("compat_views.sql")).unwrap();
    assert!(sql.contains(r#"FROM "src_stripe"."customers""#));
    assert!(fs::read_dir(dir.join("fixtures")).unwrap().count() > 0);
    args.pop();
    cli(root, &args, &[], 2);
    args.push("--force");
    cli(root, &args, &[], 0);
}

#[test]
fn generate_source_verifies_custom_schemas_and_exports_bigquery_views() {
    let tmp = tempfile::tempdir().unwrap();
    let root = &tmp.path().canonicalize().unwrap();
    let report = cli(
        root,
        &[
            "generate-source",
            "--provider",
            "shopify",
            "--output-dir",
            "pack",
            "--source-schema",
            "orders_raw",
            "--view-schema",
            "migration",
            "--dialect",
            "bigquery",
            "--verify",
        ],
        &[],
        0,
    );
    assert_eq!(report["verification"]["offline"]["passed"], true);
    let pack = root.join("pack");
    let sql = fs::read_to_string(pack.join("compat_views.sql")).unwrap();
    assert!(sql.contains("CREATE SCHEMA IF NOT EXISTS `migration`"));
    assert!(sql.contains("FROM `orders_raw.orders`"));
    let spec: serde_json::Value =
        serde_json::from_slice(&fs::read(pack.join("source.rest.json")).unwrap()).unwrap();
    assert_eq!(spec["compat_views"]["view_schema"], "migration");
    assert_eq!(spec["compat_views"]["enabled"], true);
}

#[test]
fn fleet_counts_healthy_and_degraded_tenants_and_rejects_duplicates() {
    let tmp = tempfile::tempdir().unwrap();
    let root = &tmp.path().canonicalize().unwrap();
    for id in ["first", "second"] {
        cli(root, &["init", "--dir", id, "--merchant-id", id], &[], 0);
    }
    let mut args = vec![
        "fleet",
        "--manifest",
        "first/store-manifest.json",
        "--manifest",
        "second/store-manifest.json",
    ];
    let healthy = cli(root, &args, &[], 0);
    assert_eq!(healthy["total_tenants"], 2);
    assert_eq!(healthy["healthy_tenants"], 2);
    assert_eq!(healthy["total_connectors"], 2);

    let now = Utc::now();
    SyncLedger::open(root.join("second/state"))
        .unwrap()
        .record_sync_result("hubspot", &SyncResult::new("failed", now, now, now))
        .unwrap();
    cli(root, &args, &[], 0);
    args.extend(["--max-failures", "1"]);
    let degraded = cli(root, &args, &[], 1);
    assert_eq!(degraded["healthy_tenants"], 1);
    assert_eq!(degraded["unhealthy_tenants"], 1);
    assert_eq!(degraded["per_tenant"][1]["status"], "degraded");
    assert_eq!(degraded["per_tenant"][1]["merchant_id"], "second");
    args.extend(["--max-lag-seconds", "3600.5"]);
    cli(root, &args, &[], 1);
    args.extend(["--manifest", "first/store-manifest.json"]);
    cli(root, &args, &[], 2);
}

fn check_project(dir: &Path, expected: &[&str]) {
    use std::collections::BTreeSet;
    use std::os::unix::fs::PermissionsExt;
    let manifest = archway_data_manifest::load_manifest(&dir.join("store-manifest.json")).unwrap();
    assert_eq!(manifest.connectors.len(), expected.len());
    if expected.contains(&"shopify") {
        assert!(manifest.reconcile.enabled);
        assert_eq!(manifest.reconcile.checks.len(), 3);
        for check in &manifest.reconcile.checks {
            assert_eq!(check.connector, "shopify");
        }
    }
    let mut keys = BTreeSet::new();
    let mut required = BTreeSet::new();
    for (connector, name) in manifest.connectors.iter().zip(expected) {
        assert_eq!(connector.name, *name);
        assert_eq!(connector.kind.as_str(), "rest_source");
        assert!(connector.enabled && connector.venv_python.as_os_str().is_empty());
        let source = dir.join("sources").join(name);
        assert_eq!(
            connector.spec_path.as_ref().unwrap(),
            &source.join("source.rest.json")
        );
        let spec: archway_data_rest::RestSourceSpec =
            serde_json::from_slice(&fs::read(source.join("source.rest.json")).unwrap()).unwrap();
        spec.validate().unwrap();
        assert_eq!(spec.name, *name);
        assert_eq!(connector.required_env, spec.required_env_names());
        assert!(
            !connector
                .required_env
                .iter()
                .any(|k| k == "GOOGLE_ADS_LOGIN_CUSTOMER_ID")
        );
        keys.extend(spec.all_env_names().into_iter().map(str::to_owned));
        required.extend(connector.required_env.iter().cloned());
        if archway_data_rest::list_erd_packs().contains(name) {
            let sql = fs::read_to_string(source.join("compat_views.sql")).unwrap();
            assert!(sql.contains(&format!("FROM \"src_{name}\".")));
            let audit: archway_data_rest::ErdPackAudit =
                serde_json::from_slice(&fs::read(source.join("erd-audit.json")).unwrap()).unwrap();
            assert_eq!(audit.provider, *name);
            assert!(!audit.entities.is_empty());
        }
    }
    for name in ["work", "state", "receipts"] {
        assert_eq!(
            fs::metadata(dir.join(name)).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    let env = fs::read_to_string(dir.join(".env.example")).unwrap();
    let lines: Vec<_> = env.lines().collect();
    assert_eq!(lines.len(), keys.len());
    for (line, key) in lines.iter().zip(keys) {
        assert_eq!(
            *line,
            if required.contains(&key) {
                format!("{key}=")
            } else {
                format!("{key}= # optional")
            }
        );
    }
}

#[test]
fn named_bundles_write_complete_native_projects_and_distinguish_optional_credentials() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let providers = [
        "shopify",
        "klaviyo",
        "meta_ads",
        "google_ads",
        "stripe",
        "recharge",
        "gorgias",
        "shipbob",
        "loop_returns",
        "google_search_console",
        "postscript",
        "attentive",
        "yotpo",
        "okendo",
        "pinterest_ads",
        "snapchat_ads",
    ];
    for (bundle, count) in [
        ("shopify-growth", 5),
        ("shopify-subs", 6),
        ("shopify-plus", 11),
        ("shopify-dtc", 16),
    ] {
        cli(
            &root,
            &["init", "--dir", bundle, "--bundle", bundle],
            &[],
            0,
        );
        let project = root.join(bundle);
        check_project(&project, &providers[..count]);
        let env = fs::read_to_string(project.join(".env.example")).unwrap();
        for line in [
            "SHOPIFY_SHOP_DOMAIN=",
            "META_ADS_ACCOUNT_ID=",
            "GOOGLE_ADS_CUSTOMER_ID=",
            "GOOGLE_ADS_DEVELOPER_TOKEN=",
            "GOOGLE_ADS_LOGIN_CUSTOMER_ID= # optional",
        ] {
            assert!(env.lines().any(|s| s == line), "missing {line}");
        }
        if bundle == "shopify-dtc" {
            for line in [
                "YOTPO_APP_KEY=",
                "OKENDO_SUBSCRIBER_ID=",
                "PINTEREST_AD_ACCOUNT_ID=",
                "SNAPCHAT_AD_ACCOUNT_ID=",
            ] {
                assert!(env.lines().any(|s| s == line), "missing {line}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn meta_ads_get_probe_succeeds_but_insights_requires_post() {
    use axum::{Json, Router, routing::get};
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    cli(
        &root,
        &["init", "--dir", "shop", "--pack", "meta_ads"],
        &[],
        0,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = root.join("shop/sources/meta_ads/source.rest.json");
    let mut spec: Value = serde_json::from_slice(&fs::read(&source).unwrap()).unwrap();
    spec["base_url"] = json!(format!("http://{}", listener.local_addr().unwrap()));
    fs::write(&source, spec.to_string()).unwrap();
    let app = Router::new().route(
        "/v27.0/act_42",
        get(|| async { Json(json!({"id":"act_42"})) }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let env = [
        ("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1"),
        ("META_ADS_ACCOUNT_ID", "42"),
        ("META_ADS_ACCESS_TOKEN", "offline-placeholder"),
    ];
    for (strict, status, code) in [(false, "ok", 0), (true, "readonly_scope_violation", 2)] {
        let mut args = vec![
            "connect",
            "--manifest",
            "shop/store-manifest.json",
            "--live-probe",
        ];
        if strict {
            args.push("--require-readonly");
        }
        let result = cli(&root, &args, &env, code);
        assert_eq!(result["status"], status);
        let probe = &result["connectors"][0]["probe"];
        assert_eq!(probe["ok"], true);
        assert_eq!(probe["requests_made"], 1);
        assert_eq!(probe["readonly_verified"], false);
    }
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_console_get_probe_does_not_certify_the_post_stream_as_readonly() {
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    cli(
        &root,
        &["init", "--dir", "shop", "--pack", "google_search_console"],
        &[],
        0,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let source = root.join("shop/sources/google_search_console/source.rest.json");
    let mut spec: Value = serde_json::from_slice(&fs::read(&source).unwrap()).unwrap();
    spec["base_url"] = json!(base);
    spec["auth"]["token_url"] = json!(format!("{base}/token"));
    fs::write(source, spec.to_string()).unwrap();
    let app = Router::new()
        .route(
            "/token",
            post(|| async { Json(json!({"access_token":"offline-placeholder"})) }),
        )
        .route(
            "/webmasters/v3/sites",
            get(|| async { Json(json!({"siteEntry":[{"siteUrl":"sc-domain:shop.example"}]})) }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let result = cli(
        &root,
        &[
            "connect",
            "--manifest",
            "shop/store-manifest.json",
            "--live-probe",
            "--require-readonly",
        ],
        &[
            ("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1"),
            ("GSC_CLIENT_ID", "offline-client"),
            ("GSC_CLIENT_SECRET", "offline-placeholder"),
            ("GSC_REFRESH_TOKEN", "offline-refresh"),
            ("GSC_SITE_URL", "sc-domain%3Ashop.example"),
            ("GSC_START_DATE", "2026-01-01"),
            ("GSC_END_DATE", "2026-01-31"),
        ],
        2,
    );
    server.abort();
    assert_eq!(result["status"], "readonly_scope_violation");
    let probe = &result["connectors"][0]["probe"];
    assert_eq!(probe["ok"], true);
    assert_eq!(probe["records_found"], 1);
    assert_eq!(probe["readonly_verified"], false);
}

#[test]
fn individual_packs_work_in_init_and_new_source() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    for name in archway_data_rest::builtin_pack_names() {
        cli(&root, &["init", "--dir", name, "--pack", name], &[], 0);
        check_project(&root.join(name), &[name]);
        let report = cli(
            &root,
            &[
                "new-source",
                name,
                "--template",
                name,
                "--output-dir",
                "scaffolds",
            ],
            &[],
            0,
        );
        assert_eq!(report["manifest_snippet"]["kind"], "rest_source");
        let scaffold = root.join("scaffolds").join(name);
        assert!(scaffold.join("manifest-snippet.json").is_file());
        assert!(scaffold.join("README.md").is_file());
        assert!(
            fs::read_dir(scaffold.join("fixtures"))
                .unwrap()
                .next()
                .is_some()
        );
        let files = ["source.rest.json", "compat_views.sql", "erd-audit.json"];
        let count = if archway_data_rest::list_erd_packs().contains(&name) {
            3
        } else {
            1
        };
        for file in &files[..count] {
            assert_eq!(
                fs::read(scaffold.join(file)).unwrap(),
                fs::read(root.join(name).join("sources").join(name).join(file)).unwrap()
            );
        }
    }
}

#[test]
fn generate_source_replays_v1_packs_before_writing() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    for name in ["hubspot", "github", "linear", "tiktok_ads", "posthog"] {
        let args = [
            "generate-source",
            "--provider",
            name,
            "--output-dir",
            name,
            "--verify",
        ];
        let report = cli(&root, &args, &[], 0);
        assert_eq!(report["verification"]["offline"]["passed"], true);
        assert!(root.join(name).join("fixtures/page1.json").is_file());
        assert!(root.join(name).join("source.rest.json").is_file());
        cli(&root, &args, &[], 2);
    }
}

#[test]
fn generate_source_from_openapi_replays_json_and_yaml_and_writes_the_same_pack() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let response = json!({
        "description": "Inventory items",
        "content": {"application/json": {"schema": {
            "type": "object", "properties": {"items": {
                "type": "array", "items": {"$ref": "#/components/schemas/Item"}
            }}
        }}}
    });
    let components = json!({
        "schemas": {
            "Identity": {"type":"object", "properties":{"id":{"type":"integer"}}},
            "Item": {"allOf": [
                {"$ref": "#/components/schemas/Identity"},
                {"type":"object", "properties":{"price":{"type":"number"}, "email":{"type":"string"}}}
            ]}
        },
        "securitySchemes": {"api": {"type":"http", "scheme":"bearer"}}
    });
    let spec = json!({
        "openapi": "3.0.3", "info": {"title":"Inventory", "version":"1"},
        "servers": [{"url":"https://inventory.example.com"}],
        "security": [{"api":[]}], "components": components,
        "paths": {"/unsupported": {"get": {"responses":{"200":{"content":{
            "application/json":{"schema":false}
        }}}}}, "/items": {"get": {
            "parameters": [{"in":"query", "name":"limit", "schema":{"type":"integer"}}],
            "responses": {"200":response}
        }}}
    });
    fs::write(root.join("inventory.json"), spec.to_string()).unwrap();
    let yaml = format!(
        "openapi: 3.1.0
info: {{title: Warehouse, version: '1'}}
servers:
  - url: https://inventory.example.com
security:
  - api: []
components: {components}
paths:
  /items:
    get:
      parameters:
        - in: query
          name: limit
          schema: {{type: integer}}
      responses:
        '200': {response}
"
    );
    fs::write(root.join("warehouse.yaml"), yaml).unwrap();
    for (input, out) in [
        ("inventory.json", "from_json"),
        ("warehouse.yaml", "from_yaml"),
    ] {
        let mut args = vec![
            "generate-source",
            "--from-openapi",
            input,
            "--out",
            out,
            "--verify",
        ];
        if input == "warehouse.yaml" {
            args.extend(["--name", "inventory"]);
        }
        let report = cli(&root, &args, &[], 0);
        assert_eq!(report["provider"], "inventory");
        if input == "inventory.json" {
            assert_eq!(
                report["skipped_endpoints"]["/unsupported"],
                "invalid OpenAPI response schema"
            );
        }
        let offline = &report["verification"]["offline"];
        assert_eq!(offline["passed"], true);
        let stream = &offline["streams"][0];
        assert_eq!(stream["duplicate_merge_keys"], 0);
        assert!(stream["rows_after_first"].as_u64().unwrap() > 0);
        assert_eq!(stream["rows_after_first"], stream["rows_after_second"]);
        let dir = root.join(out);
        let read_json = |name: &str| -> Value {
            serde_json::from_slice(&fs::read(dir.join(name)).unwrap()).unwrap()
        };
        let generated = read_json("source.rest.json");
        assert_eq!(generated["schema"], "archway.rest-source/2");
        assert_eq!(generated["name"], "inventory");
        assert_eq!(generated["auth"]["type"], "bearer");
        assert_eq!(generated["probe"]["method"], "get");
        assert_eq!(generated["probe"]["query_params"]["limit"], "1");
        let stream = &generated["streams"][0];
        assert_eq!(stream["primary_key"], json!(["id"]));
        assert_eq!(stream["column_types"]["price"], "decimal");
        assert_eq!(stream["records_path"], "items");
        let audit = read_json("erd-audit.json");
        assert_eq!(audit["entities"][0]["pii_columns"], json!(["email"]));
        let name = stream["name"].as_str().unwrap();
        let fixture_path = format!("fixtures/{name}_page1.json");
        assert!(
            !read_json(&fixture_path)["items"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        if out == "from_yaml" {
            for file in [
                "source.rest.json",
                "erd-audit.json",
                "compat_views.sql",
                &fixture_path,
            ] {
                assert_eq!(
                    fs::read(dir.join(file)).unwrap(),
                    fs::read(root.join("from_json").join(file)).unwrap(),
                    "{file}"
                );
            }
        }
    }
}

#[test]
fn generate_source_rejects_mixed_input_modes_and_invalid_openapi_before_writing() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    for extra in [vec!["--list"], vec!["--provider", "stripe"]] {
        let result = Command::new(env!("CARGO_BIN_EXE_archway-data"))
            .current_dir(&root)
            .args([
                "generate-source",
                "--from-openapi",
                "missing.json",
                "--out",
                "pack",
            ])
            .args(extra)
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(2));
        assert!(
            String::from_utf8(result.stderr)
                .unwrap()
                .contains("cannot be used with")
        );
    }
    for input in [
        b"{".to_vec(),
        br#"{"openapi":"2.0","info":{"title":"Legacy"}}"#.to_vec(),
        vec![b' '; 2 * 1024 * 1024 + 1],
    ] {
        fs::write(root.join("api.json"), input).unwrap();
        cli(
            &root,
            &[
                "generate-source",
                "--from-openapi",
                "api.json",
                "--out",
                "pack",
                "--verify",
            ],
            &[],
            2,
        );
        assert!(!root.join("pack").exists());
    }
}

fn catalog_openapi(server: &str) -> Value {
    json!({
        "openapi": "3.1.0", "info": {"title":"Catalog", "version":"1"},
        "servers":[{"url":server}],
        "paths":{"/parts":{"get":{
            "parameters":[{"in":"query","name":"limit","schema":{"type":"integer"}}],
            "responses":{"200":{"description":"Parts","content":{"application/json":{"schema":{
                "type":"array","items":{"type":"object","properties":{"id":{"type":"integer"}}}
            }}}}}
        }}}
    })
}

#[test]
fn openapi_force_preserves_input_at_generated_artifact_paths() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let input = catalog_openapi("https://catalog.example.com").to_string();
    fs::create_dir_all(root.join("pack/fixtures")).unwrap();
    for name in [
        "source.rest.json",
        "erd-audit.json",
        "compat_views.sql",
        "fixtures/parts_page1.json",
    ] {
        let path = format!("pack/{name}");
        fs::write(root.join(&path), &input).unwrap();
        let report = cli(
            &root,
            &[
                "generate-source",
                "--from-openapi",
                &path,
                "--out",
                "pack/fixtures/..",
                "--force",
            ],
            &[],
            2,
        );
        assert!(
            report["error"]
                .as_str()
                .unwrap()
                .contains("replace its OpenAPI input")
        );
        assert_eq!(fs::read_to_string(root.join(&path)).unwrap(), input);
    }
}

#[test]
fn openapi_view_options_and_strict_readonly_probe_use_the_generated_pack() {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let input = catalog_openapi(&format!("http://{}", listener.local_addr().unwrap()));
    fs::write(root.join("catalog.json"), input.to_string()).unwrap();
    let args = [
        "generate-source",
        "--from-openapi",
        "catalog.json",
        "--out",
        "pack",
    ];
    let mut invalid = args.to_vec();
    invalid.extend(["--view-schema", "not.a.schema"]);
    cli(&root, &invalid, &[], 2);
    assert!(!root.join("pack").exists());
    let mut custom = args.to_vec();
    custom.extend([
        "--source-schema",
        "catalog_raw",
        "--view-schema",
        "catalog_views",
        "--dialect",
        "bigquery",
    ]);
    cli(&root, &custom, &[], 0);
    let sql = fs::read_to_string(root.join("pack/compat_views.sql")).unwrap();
    assert!(sql.contains("CREATE SCHEMA IF NOT EXISTS `catalog_views`"));
    assert!(sql.contains("FROM `catalog_raw.parts`"));
    let spec: Value =
        serde_json::from_slice(&fs::read(root.join("pack/source.rest.json")).unwrap()).unwrap();
    assert_eq!(spec["compat_views"]["view_schema"], "catalog_views");

    cli(&root, &["init", "--dir", "project"], &[], 0);
    fs::rename(root.join("pack"), root.join("project/pack")).unwrap();
    let manifest_path = root.join("project/store-manifest.json");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    manifest["connectors"] = json!([{
        "name":"catalog", "kind":"rest_source", "spec_path":"pack/source.rest.json",
        "dataset_name":"catalog_raw", "database_filename":"catalog.duckdb",
        "schedule":{"interval_seconds":600}
    }]);
    fs::write(&manifest_path, manifest.to_string()).unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut lines = BufReader::new(&socket).lines();
        assert_eq!(
            lines.next().unwrap().unwrap(),
            "GET /parts?limit=1 HTTP/1.1"
        );
        while !lines.next().unwrap().unwrap().is_empty() {}
        let body = r#"[{"id":1}]"#;
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    });
    let result = cli(
        &root,
        &[
            "connect",
            "--manifest",
            "project/store-manifest.json",
            "--live-probe",
            "--require-readonly",
        ],
        &[("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")],
        0,
    );
    let probe = &result["connectors"][0]["probe"];
    assert_eq!(probe["readonly_proven"], true);
    assert_eq!(probe["records_found"], 1);
    server.join().unwrap();
}

/// macOS `/tmp` and `/var` are OS symlinks into `/private`: `init --dir` under them (and
/// under the per-user `$TMPDIR` in `/var/folders`) succeeds, while a symlink of the
/// user's own below them is still refused without writing through it.
#[cfg(target_os = "macos")]
#[test]
fn init_accepts_macos_system_temp_roots_but_refuses_links_below_them() {
    use std::os::unix::fs::symlink;
    let cwd = tempfile::tempdir().unwrap();
    let cwd = cwd.path().canonicalize().unwrap();
    let env_tmp = std::env::temp_dir();
    let mut bases = vec![
        tempfile::Builder::new()
            .prefix("archway-init-")
            .tempdir_in("/tmp")
            .unwrap(),
        tempfile::Builder::new()
            .prefix("archway-init-")
            .tempdir_in("/var/tmp")
            .unwrap(),
    ];
    if env_tmp.starts_with("/var/folders") {
        bases.push(tempfile::tempdir().unwrap());
    }
    for base in &bases {
        // The un-canonicalized spelling a user types: `/tmp/...`, `/var/...`.
        let base = base.path();
        assert!(
            base.starts_with("/tmp") || base.starts_with("/var"),
            "{}",
            base.display()
        );
        let project = base.join("project");
        let report = cli(&cwd, &["init", "--dir", project.to_str().unwrap()], &[], 0);
        assert!(report["manifest_path"].as_str().is_some(), "{report}");
        assert!(project.join("store-manifest.json").is_file());
        assert!(project.join("state").is_dir());
        let manifest: Value =
            serde_json::from_slice(&fs::read(project.join("store-manifest.json")).unwrap())
                .unwrap();
        let work_root = manifest["work_root"].as_str().unwrap();
        assert!(work_root.starts_with("/private/"), "{work_root}");

        let real = base.join("real");
        fs::create_dir(&real).unwrap();
        symlink(&real, base.join("evil_link")).unwrap();
        let through = base.join("evil_link/project");
        let error = cli(&cwd, &["init", "--dir", through.to_str().unwrap()], &[], 2);
        assert_eq!(error["status"], "error", "{error}");
        assert_eq!(
            fs::read_dir(&real).unwrap().count(),
            0,
            "wrote through a link"
        );
        let private = Path::new("/private").join(base.strip_prefix("/").unwrap());
        let through = private.join("evil_link/project");
        cli(&cwd, &["init", "--dir", through.to_str().unwrap()], &[], 2);
        assert_eq!(
            fs::read_dir(&real).unwrap().count(),
            0,
            "wrote through a link"
        );
    }
}
