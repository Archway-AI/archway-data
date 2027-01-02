use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
};

use archway_data_rest::{
    RestError, RestSourceSpec, init_project, list_builtin_packs, scaffold_destination_plugin,
    scaffold_rest_source, test_rest_source_offline,
};
use serde_json::{Value, json};

fn check_private(dir: &Path, files: &[std::path::PathBuf]) {
    assert_eq!(
        fs::metadata(dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    for path in files {
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[tokio::test]
async fn every_generated_template_replays_with_no_external_credentials() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let packs = list_builtin_packs();
    for template in packs.iter().map(|p| Some(p.name.as_str())).chain([None]) {
        let out = root.join(template.unwrap_or("generic"));
        let scaffold = scaffold_rest_source("local_copy", template, &out, false).unwrap();
        check_private(&scaffold.directory, &scaffold.files);
        let fixtures = scaffold.directory.join("fixtures");
        let file = scaffold.directory.join("source.rest.json");
        let source: RestSourceSpec = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        assert_eq!(source.name, "local_copy");
        let report = test_rest_source_offline(&file, &fixtures).await.unwrap();
        assert!(report.passed && report.secrets_scrubbed);
        if source.schema == archway_data_rest::SOURCE_SCHEMA_V2 {
            assert!(scaffold.directory.join("erd-audit.json").is_file());
            let sql = fs::read_to_string(scaffold.directory.join("compat_views.sql")).unwrap();
            assert!(sql.contains(r#"FROM "src_local_copy"."#));
            for stream in &source.streams {
                assert!(
                    fixtures
                        .join(format!("{}_page1.json", stream.name))
                        .is_file()
                );
            }
        } else {
            assert_eq!(scaffold.files.len(), 4);
            assert_eq!(report.probe.requests_made, 1);
            assert_eq!(report.first_sync.rows_loaded, source.streams.len() as u64);
        }
        assert_eq!(report.streams.len(), source.streams.len());
        for stream in report.streams {
            assert!(stream.rows_after_first > 0);
            assert_eq!(stream.rows_after_second, stream.rows_after_first);
            assert_eq!(stream.duplicate_merge_keys, 0);
            assert_ne!(stream.cursor_persisted, Some(false));
        }
    }
}

#[tokio::test]
async fn offline_refresh_token_replays_numbered_pages_with_duplicate_keys() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let scaffold = scaffold_rest_source("offline", None, &root, false).unwrap();
    let fixtures = scaffold.directory.join("fixtures");
    let file = scaffold.directory.join("source.rest.json");
    let mut source: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    source["auth"] = json!({"type":"oauth2_refresh_token","token_url":"https://offline.invalid/token",
        "client_id_env":"CLIENT_ID","client_secret_env":"CLIENT_SECRET","refresh_token_env":"REFRESH"});
    fs::write(&file, source.to_string()).unwrap();
    for (n, ids, next) in [(1, vec![1, 2], Some("p2")), (2, vec![2, 3], None)] {
        let rows = ids
            .into_iter()
            .map(|id| json!({"id":id,"updatedAt":format!("2026-01-0{n}T12:00:00Z")}))
            .collect::<Vec<_>>();
        fs::write(
            fixtures.join(format!("items_page{n}.json")),
            json!({"results":rows,"next":next}).to_string(),
        )
        .unwrap();
    }
    let report = test_rest_source_offline(&file, &fixtures).await.unwrap();
    assert!(report.passed);
    assert_eq!(report.probe.records_found, 2);
    assert_eq!(report.first_sync.requests_made, 3);
    assert_eq!(report.second_sync.pages_fetched, 2);
    assert_eq!(report.streams[0].rows_after_second, 3);
    assert_eq!(report.streams[0].cursor_persisted, Some(true));
    assert!(
        !serde_json::to_string(&report)
            .unwrap()
            .contains("test-offline")
    );
}

#[tokio::test]
async fn offline_client_credentials_replays_bulk_json_arrays_and_raw_ndjson() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let spec_file = root.join("source.rest.json");
    let mut streams = Vec::new();
    for (name, url, ext) in [
        ("orders", "{{mock_download_url}}", "json"),
        ("customers", "/__archway_bulk_download", "jsonl"),
        ("legacy", "/download", "json"),
        (
            "products",
            "http://localhost:1/__archway_bulk_download",
            "ndjson",
        ),
    ] {
        streams.push(json!({
            "name":name, "primary_key":["id"], "write_disposition":"merge",
            "async_job":{
                "submit_path":"/jobs", "submit_method":"post", "job_id_path":"job.id",
                "poll_path":"/jobs/{job_id}", "status_path":"job.status",
                "done_values":["done"], "failed_values":["failed"], "poll_interval_ms":1,
                "download_url_path":"job.download.url", "format":"ndjson",
                "allowed_download_hosts":["storage.example.com"]
            }
        }));
        let fixtures = [
            json!({"job":{"id":"batch"}}),
            json!({"job":{"status":"running"}}),
            json!({"job":{"status":"done","download":{"url":url}}}),
        ];
        for (index, fixture) in fixtures.iter().enumerate() {
            let path = root.join(format!("{name}_page{}.json", index + 1));
            fs::write(path, fixture.to_string()).unwrap();
        }
        let download = if name == "orders" {
            r#"[{"id":1},{"id":2}]"#
        } else {
            "{\"id\":1}\n{\"id\":2}\n"
        };
        fs::write(root.join(format!("{name}_page4.{ext}")), download).unwrap();
    }
    let source = json!({
        "name":"bulk_fixture", "schema":"archway.rest-source/2", "base_url":"https://api.invalid",
        "auth":{"type":"oauth2_client_credentials","token_url":"https://auth.invalid/token",
            "client_id_env":"CLIENT_ID","client_secret_env":"CLIENT_SECRET"},
        "streams":streams
    });
    fs::write(&spec_file, source.to_string()).unwrap();
    let report = test_rest_source_offline(&spec_file, &root).await.unwrap();
    assert!(report.passed && report.secrets_scrubbed);
    assert_eq!(report.probe.records_found, 2);
    assert_eq!(report.probe.requests_made, 5);
    assert_eq!(report.streams.len(), 4);
    for stream in report.streams {
        assert_eq!(stream.rows_after_first, 2);
        assert_eq!(stream.rows_after_second, 2);
        assert_eq!(stream.duplicate_merge_keys, 0);
    }
}

#[test]
fn project_includes_only_requested_packs_and_blank_environment_values() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let dir = root.join("new");
    let packs = ["github", "posthog"];
    let project = init_project(&dir, "merchant-1", &packs, false).unwrap();
    check_private(&dir, &project.files);
    assert_eq!(project.files.len(), 5);
    let manifest: Value =
        serde_json::from_slice(&fs::read(&project.manifest_path).unwrap()).unwrap();
    assert_eq!(manifest["merchant_id"], "merchant-1");
    assert!(manifest.get("reconcile").is_none());
    for (i, name) in packs.iter().enumerate() {
        let entry = &manifest["connectors"][i];
        let bytes = fs::read(dir.join(entry["spec_path"].as_str().unwrap())).unwrap();
        let spec: RestSourceSpec = serde_json::from_slice(&bytes).unwrap();
        spec.validate().unwrap();
        assert_eq!(spec.name, *name);
        assert_eq!(entry["required_env"], json!(spec.secret_env_names()));
    }
    assert_eq!(
        fs::read_to_string(dir.join(".env.example")).unwrap(),
        "GITHUB_TOKEN=\nPOSTHOG_API_KEY=\n"
    );
    assert!(init_project(&dir, "tenant", &packs, false).is_err());
    assert!(init_project(&dir, "tenant", &["posthog", "missing"], true).is_err());
    assert!(init_project(&dir, "tenant", &["github", "github"], true).is_err());
    assert!(init_project(&dir, "tenant", &packs, true).is_ok());
}

#[test]
fn force_preflights_all_files_and_rejects_symlinks() {
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let report = scaffold_destination_plugin("warehouse", &root, false).unwrap();
    check_private(&report.directory, &report.files);
    assert_eq!(report.files.len(), 3);
    let file = report.directory.join("destination.config.json");
    fs::write(&file, "custom").unwrap();
    assert!(matches!(
        scaffold_destination_plugin("warehouse", &root, false),
        Err(RestError::Exists)
    ));
    assert_eq!(fs::read_to_string(&file).unwrap(), "custom");
    scaffold_destination_plugin("warehouse", &root, true).unwrap();
    assert!(fs::read_to_string(&file).unwrap().contains("warehouse"));
    let output = root.join("source");
    fs::create_dir(&output).unwrap();
    symlink(&file, output.join("README.md")).unwrap();
    assert!(scaffold_rest_source("source", None, &root, true).is_err());
    assert!(!output.join("source.rest.json").exists());
    symlink(&output, root.join("link")).unwrap();
    assert!(scaffold_destination_plugin("link", &root, true).is_err());
    assert!(scaffold_rest_source("../escape", None, &root, true).is_err());
}

#[tokio::test]
async fn reference_example_replays_as_written() {
    let doc = include_str!("../../../docs/declarative-rest-sources.md");
    let mut examples = doc
        .split("```json\n")
        .skip(1)
        .map(|s| s.split_once("```").unwrap().0);
    let tmp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let path = root.join("source.rest.json");
    fs::write(&path, examples.next().unwrap()).unwrap();
    fs::write(root.join("page1.json"), examples.next().unwrap()).unwrap();
    let report = test_rest_source_offline(&path, &root).await.unwrap();
    assert!(report.passed);
    assert_eq!(report.streams[0].rows_after_second, 1);
}

#[tokio::test]
async fn v2_examples_replay_parent_requests_child_tables_and_csv_exports() {
    let doc = include_str!("../../../docs/declarative-rest-sources.md");
    let example = |section: &str| {
        let (_, section) = doc.split_once(section).unwrap();
        let (_, code) = section.split_once("```json\n").unwrap();
        code.split_once("```").unwrap().0
    };
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let path = root.join("source.rest.json");
    fs::write(&path, example("### Parent requests and nested tables")).unwrap();
    fs::write(root.join("shops_page1.json"), r#"[{"id":10},{"id":11}]"#).unwrap();
    for n in [1, 2] {
        let row = json!([{"id":n,"customer":{"id":42},"data":{"items":[{"product":{"code":"ABC"}},{"product":{"code":"XYZ"}}]}}]);
        fs::write(root.join(format!("orders_page{n}.json")), row.to_string()).unwrap();
    }
    let report = test_rest_source_offline(&path, &root).await.unwrap();
    assert!(report.passed && report.secrets_scrubbed);
    assert_eq!(report.first_sync.requests_made, 3);
    assert_eq!(report.streams[1].rows_after_second, 2);
    assert_eq!(report.streams[1].duplicate_merge_keys, 0);

    fs::write(&path, example("### Asynchronous reports")).unwrap();
    for (n, text) in [
        (1, r#"{"job":{"id":"42"}}"#),
        (
            2,
            r#"{"job":{"status":"ready"},"result":{"url":"/download"}}"#,
        ),
        (3, "id,description\r\n01,\"blue, large\"\r\n02,small\r\n"),
    ] {
        fs::write(root.join(format!("sales_page{n}.json")), text).unwrap();
    }
    let report = test_rest_source_offline(&path, &root).await.unwrap();
    assert!(report.passed && report.secrets_scrubbed);
    assert_eq!(report.probe.records_found, 2);
    assert_eq!(report.probe.requests_made, 3);
    assert_eq!(report.second_sync.requests_made, 3);
    assert_eq!(report.streams[0].rows_after_second, 2);
}

#[tokio::test]
async fn offline_replays_tenant_variables_with_examples_defaults_and_format_samples() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let scaffold = scaffold_rest_source("offline", None, &root, false).unwrap();
    let file = scaffold.directory.join("source.rest.json");
    let mut doc: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    doc["schema"] = json!("archway.rest-source/2");
    doc["base_url"] = json!("https://{{var.domain}}");
    doc["vars"] = json!({
        "domain":{"env":"SHOP_DOMAIN","format":"hostname","example":"example.com"},
        "tenant":{"env":"TENANT_ID","format":"path_segment","default":"offline"},
        "account":{"env":"ACCOUNT_ID","format":"prefixed_digits","normalizers":[{"ensure_prefix":"act_"}]}
    });
    doc["streams"][0]["path"] = json!("/{{var.tenant}}/{{var.account}}/items");
    fs::write(&file, doc.to_string()).unwrap();
    let report = test_rest_source_offline(&file, &scaffold.directory.join("fixtures"))
        .await
        .unwrap();
    assert!(report.passed && report.secrets_scrubbed);
    assert_eq!(report.probe.source_name, "offline");
    assert_eq!(report.first_sync.source_name, "offline");
    assert_eq!(report.second_sync.source_name, "offline");
}

#[test]
fn shopify_projects_enable_three_working_reconcile_checks() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let project = init_project(&root, "store", &["shopify", "stripe"], false).unwrap();
    let manifest: Value =
        serde_json::from_slice(&fs::read(project.manifest_path).unwrap()).unwrap();
    let reconcile = &manifest["reconcile"];
    assert_eq!(reconcile["enabled"], true);
    assert_eq!(reconcile["reference_kind"], "duckdb");
    let checks = reconcile["checks"].as_array().unwrap();
    assert_eq!(checks.len(), 3);
    let db = duckdb::Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE SCHEMA src_shopify;
        CREATE TABLE src_shopify.orders AS SELECT 1 id, 'USD' currency, 95.00 subtotal_price,
            5.00 total_discounts, 75.00 current_subtotal_price UNION ALL SELECT 2, 'EUR', 50.00, 0.00, 50.00;
        CREATE TABLE src_shopify.order_line_items AS SELECT 1 order_id, 50.00 price, 2 quantity
            UNION ALL SELECT 2, 50.00, 1;
        CREATE TABLE src_shopify.refunds AS SELECT 3 id, 1 order_id;
        CREATE TABLE src_shopify.order_line_refunds AS SELECT 3 refund_id, 20.00 subtotal;
        CREATE TABLE src_shopify.order_adjustments (refund_id BIGINT, reason VARCHAR, amount DECIMAL(18,4))"
    ).unwrap();
    let scalar = |sql: &Value| -> i64 {
        let sql = sql.as_str().unwrap();
        assert!(!sql.contains(char::is_control));
        db.query_row(&format!("SELECT ({sql})::BIGINT"), [], |r| r.get(0))
            .unwrap()
    };
    for (check, (name, expected)) in checks.iter().zip([
        ("shopify_orders_line_parity", 2),
        ("shopify_gross_sales_parity", 0),
        ("shopify_net_sales_parity", 0),
    ]) {
        assert_eq!(check["name"], name);
        assert_eq!(check["connector"], "shopify");
        for key in ["duckdb_sql", "reference_sql"] {
            assert_eq!(scalar(&check[key]), expected);
        }
    }
    // A pre-stream raw database has no order_adjustments table; the money checks carry a
    // fallback that reconciles it without naming that table.
    db.execute_batch("DROP TABLE src_shopify.order_adjustments")
        .unwrap();
    for check in &checks[1..] {
        let fallback = &check["fallback_if_table_missing"];
        assert_eq!(fallback["schema"], "src_shopify");
        assert_eq!(fallback["table"], "order_adjustments");
        assert_eq!(scalar(&fallback["duckdb_sql"]), 0);
    }
    db.execute_batch(
        "CREATE TABLE src_shopify.order_adjustments (refund_id BIGINT, reason VARCHAR, amount DECIMAL(18,4))",
    )
    .unwrap();
    // Equal and opposite errors in different currencies must not cancel.
    db.execute_batch(
        "UPDATE src_shopify.orders SET subtotal_price = subtotal_price
        + CASE WHEN currency = 'USD' THEN 1 ELSE -1 END",
    )
    .unwrap();
    for check in &checks[1..] {
        assert_eq!(scalar(&check["duckdb_sql"]), 1);
    }
}
