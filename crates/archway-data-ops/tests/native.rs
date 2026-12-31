mod common;

use std::{fs, os::unix::fs::symlink, path::Path};

use archway_data_ledger::SyncLedger;
use archway_data_manifest::{StoreManifest, load_manifest};
use archway_data_ops::{
    ConnectOptions, NativeSpec, collect_secret_values, connect_check, run_doctor,
    source_and_manifest_secrets,
};
use common::*;
use serde_json::{Value, json};

fn source(root: &Path, kind: &str, doc: &Value) -> StoreManifest {
    fs::write(root.join("source.json"), doc.to_string()).unwrap();
    let connector = json!({
        "name":"sales", "kind":kind, "spec_path":"source.json",
        "dataset_name":"src_sales", "database_filename":"sales_raw.duckdb",
        "schedule":{"interval_seconds":3600}
    });
    let mut manifest = manifest_doc(root, vec![connector], json!({}));
    manifest
        .as_object_mut()
        .unwrap()
        .remove("default_venv_python");
    let path = root.join("manifest.json");
    fs::write(&path, manifest.to_string()).unwrap();
    load_manifest(&path).unwrap()
}

fn rest(url: &str, method: &str) -> Value {
    json!({
        "schema":"archway.rest-source/1", "name":"sales", "base_url":url,
        "auth":{"type":"bearer","env":"SALES_KEY"},
        "streams":[{"name":"items","path":"/items","method":method}]
    })
}

fn sql() -> Value {
    json!({
        "schema":"archway.sql-source/1", "name":"sales", "engine":"postgres",
        "dsn_env":"SALES_URI", "tables":[{"table":"items","write_disposition":"replace"}]
    })
}

fn live(require_readonly: bool) -> ConnectOptions {
    ConnectOptions {
        live_probe: true,
        require_readonly,
        ..Default::default()
    }
}

#[tokio::test]
async fn get_proves_readonly_and_only_uses_scoped_credentials() {
    let (_tmp, root) = temp_root();
    let server = MockServer::start(|_| Reply::json(200, json!([{"id":1}]))).await;
    let m = source(&root, "rest_api", &rest(&server.url(), "GET"));
    let mut credentials = env(&[("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")]);
    let missing = connect_check(&m, &credentials, &live(true)).await.unwrap();
    assert_eq!(missing.missing_env, ["SALES_KEY"]);
    assert_eq!(missing.exit_code(), 3);
    assert!(server.requests().is_empty());
    credentials.insert("SALES_KEY".into(), "fixture-value".into());
    let report = connect_check(&m, &credentials, &live(true)).await.unwrap();
    assert_eq!(report.exit_code(), 0);
    let probe = &report.connector("sales").unwrap()["probe"];
    assert_eq!(probe["readonly_proven"], true);
    assert_eq!(probe["records_found"], 1);
    assert!(!report.to_value().to_string().contains("fixture-value"));
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].headers["authorization"], "Bearer fixture-value");
}

#[tokio::test]
async fn optional_oauth_header_is_forwarded_when_present_and_scrubbed() {
    let (_tmp, root) = temp_root();
    let server = MockServer::start(|req| match req.path.as_str() {
        "/token" => Reply::json(200, json!({"access_token":"fixture-access"})),
        "/items" => Reply::json(200, json!([{"id":1}])),
        _ => Reply::json(404, json!({})),
    })
    .await;
    let mut doc = rest(&server.url(), "GET");
    doc["schema"] = json!("archway.rest-source/2");
    doc["auth"] = json!({
        "type":"oauth2_client_credentials", "token_url":format!("{}/token", server.url()),
        "client_id_env":"SALES_ID", "client_secret_env":"SALES_KEY",
        "optional_extra_headers":{"login-customer-id":"GOOGLE_ADS_LOGIN_CUSTOMER_ID"}
    });
    let m = source(&root, "rest_source", &doc);
    fs::create_dir(&m.work_root).unwrap();
    fs::create_dir(&m.receipt_dir).unwrap();
    SyncLedger::open(&m.state_root).unwrap();
    let mut credentials = env(&[
        ("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1"),
        ("SALES_ID", "fixture-id"),
        ("SALES_KEY", "fixture-value"),
    ]);
    assert!(source_and_manifest_secrets(&m).contains("GOOGLE_ADS_LOGIN_CUSTOMER_ID"));
    for (value, expected) in [
        (None, None),
        (Some(" "), None),
        (Some("fixture-customer"), Some("fixture-customer")),
    ] {
        if let Some(value) = value {
            credentials.insert("GOOGLE_ADS_LOGIN_CUSTOMER_ID".into(), value.into());
        }
        assert_eq!(run_doctor(&m, &credentials).summary.fail, 0);
        let report = connect_check(&m, &credentials, &live(true)).await.unwrap();
        assert_eq!(report.exit_code(), 0);
        let requests = server.requests();
        let [exchange, items] = requests.last_chunk().unwrap();
        assert_eq!(exchange.path, "/token");
        assert!(!exchange.headers.contains_key("login-customer-id"));
        assert_eq!(items.path, "/items");
        assert_eq!(
            items.headers.get("login-customer-id").map(String::as_str),
            expected
        );
    }
    assert!(
        collect_secret_values(&m, &credentials)
            .iter()
            .any(|v| v == "fixture-customer")
    );
}

#[tokio::test]
async fn post_does_not_prove_readonly_and_strict_probe_refuses_to_send_it() {
    let (_tmp, root) = temp_root();
    let server = MockServer::start(|_| Reply::json(200, json!([]))).await;
    let m = source(&root, "rest_source", &rest(&server.url(), "POST"));
    let credentials = env(&[
        ("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1"),
        ("SALES_KEY", "fixture-value"),
    ]);
    let strict = connect_check(&m, &credentials, &live(true)).await.unwrap();
    assert_eq!(strict.status, "readonly_scope_violation");
    assert!(server.requests().is_empty());
    let report = connect_check(&m, &credentials, &live(false)).await.unwrap();
    assert_eq!(report.exit_code(), 0);
    assert_eq!(
        report.connector("sales").unwrap()["probe"]["readonly_proven"],
        false
    );
    assert_eq!(server.requests()[0].method, "POST");
}

#[tokio::test]
async fn sql_probe_rejects_invalid_credentials_and_unverified_sessions() {
    let (_tmp, root) = temp_root();
    let m = source(&root, "sql_source", &sql());
    let missing = connect_check(&m, &env(&[]), &live(true)).await.unwrap();
    assert_eq!(missing.missing_env, ["SALES_URI"]);
    let invalid = env(&[("SALES_URI", "fixture-invalid-uri")]);
    let report = connect_check(&m, &invalid, &live(true)).await.unwrap();
    assert_eq!(report.status, "probe_failed");
    assert_eq!(
        report.connector("sales").unwrap()["probe"]["readonly_proven"],
        false
    );
    assert!(
        !report
            .to_value()
            .to_string()
            .contains("fixture-invalid-uri")
    );
    let mut unsafe_spec = sql();
    unsafe_spec["require_readonly"] = json!(false);
    fs::write(root.join("source.json"), unsafe_spec.to_string()).unwrap();
    assert!(connect_check(&m, &invalid, &live(true)).await.is_err());
}

#[test]
fn doctor_requires_native_credentials_and_skips_python() {
    let (_tmp, root) = temp_root();
    let m = source(&root, "rest_source", &rest("https://example.org", "GET"));
    fs::create_dir(&m.work_root).unwrap();
    fs::create_dir(&m.receipt_dir).unwrap();
    SyncLedger::open(&m.state_root).unwrap();
    let report = run_doctor(&m, &env(&[]));
    assert!(
        report
            .checks
            .iter()
            .any(|c| c.status == "fail" && c.message.contains("SALES_KEY"))
    );
    let report = run_doctor(&m, &env(&[("SALES_KEY", "fixture-value")]));
    assert!(!report.checks.iter().any(|c| c.name == "venv_python"));
    assert!(
        report
            .checks
            .iter()
            .any(|c| c.name == "credentials" && c.status == "ok")
    );
    assert!(
        !serde_json::to_string(&report)
            .unwrap()
            .contains("fixture-value")
    );
}

#[test]
fn rechecks_file_type_size_json_keys_and_environment_names_at_use() {
    let (_tmp, root) = temp_root();
    let m = source(&root, "sql_source", &sql());
    let path = root.join("source.json");
    let check = || assert!(NativeSpec::load(&m.connectors[0]).is_err());
    let mut forbidden = sql();
    forbidden["dsn_env"] = json!("DOPPLER_TEST");
    fs::write(&path, forbidden.to_string()).unwrap();
    check();
    let duplicate = sql()
        .to_string()
        .replace("\"name\":", "\"name\":\"repeated\",\"name\":");
    fs::write(&path, duplicate).unwrap();
    check();
    fs::write(&path, format!("{}{}", sql(), " ".repeat(262144))).unwrap();
    check();
    fs::write(&path, sql().to_string()).unwrap();
    let other = root.join("other.json");
    fs::rename(&path, &other).unwrap();
    symlink(other, &path).unwrap();
    check();
}
