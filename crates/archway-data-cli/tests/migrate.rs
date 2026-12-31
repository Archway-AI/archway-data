#![forbid(unsafe_code)]

use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

const MARKER: &str = "synthetic-migration-marker";

fn run(root: &Path, args: &[&str], success: bool) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(root)
        .env_clear()
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stdout.contains(MARKER) && !stderr.contains(MARKER));
    if success {
        assert_eq!(output.status.code(), Some(0), "{stderr}");
        assert_eq!(stdout.lines().count(), 1);
        let value: Value = serde_json::from_str(&stdout).unwrap();
        let keys = value.as_object().unwrap().keys().collect::<Vec<_>>();
        assert!(keys.is_sorted());
        value
    } else {
        assert_eq!(output.status.code(), Some(2));
        assert!(stdout.is_empty());
        serde_json::from_str(&stderr).unwrap()
    }
}

fn check_tree(path: &Path) {
    for entry in fs::read_dir(path).unwrap() {
        let child = entry.unwrap().path();
        assert!(!child.to_string_lossy().contains(MARKER));
        if child.is_dir() {
            check_tree(&child);
        } else {
            assert!(!fs::read_to_string(child).unwrap().contains(MARKER));
        }
    }
}

fn migrate(platform: &str, input: &str) -> (Value, Value) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::write(root.join("export"), input).unwrap();
    let report = run(
        &root,
        &[
            "migrate",
            "--from",
            platform,
            "--input",
            "export",
            "--output-dir",
            "out",
        ],
        true,
    );
    assert_eq!(report["schema"], "archway.migrate-report/1");
    assert_eq!(report["source_platform"], platform);
    let output = root.join("out");
    check_tree(&output);
    for dir in ["work", "state", "receipts"] {
        assert!(output.join(dir).is_dir());
    }
    let valid = run(
        &root,
        &["validate", "--manifest", "out/store-manifest.json"],
        true,
    );
    assert_eq!(valid["schema"], "archway.sync-manifest/2");
    assert_eq!(
        valid["connectors"],
        report["migrated_connectors"].as_array().unwrap().len()
    );
    let env = fs::read_to_string(output.join(".env.example")).unwrap();
    assert!(env.lines().all(|s| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
    }));
    let manifest: Value =
        serde_json::from_slice(&fs::read(output.join("store-manifest.json")).unwrap()).unwrap();
    for connector in manifest["connectors"].as_array().unwrap() {
        assert_eq!(connector["enabled"], false);
        for var in connector["required_env"].as_array().unwrap() {
            assert!(env.lines().any(|s| s == var.as_str().unwrap()));
        }
        if let Some(file) = connector["spec_path"].as_str() {
            assert!(file.starts_with("sources/"));
            let spec: Value =
                serde_json::from_slice(&fs::read(output.join(file)).unwrap()).unwrap();
            assert_eq!(spec["name"], connector["name"]);
            if connector["kind"] == "sql_source" {
                assert!(file.ends_with(".sql.json"));
                assert_eq!(spec["require_readonly"], true);
                assert_eq!(
                    spec["engine"],
                    if connector["provider"] == "postgres" {
                        "postgres"
                    } else {
                        "mysql"
                    }
                );
            } else {
                assert!(file.ends_with(".rest.json"));
                if connector["provider"] == "github" {
                    assert_eq!(spec["base_url"], "https://api.github.com");
                }
            }
        }
    }
    (report, manifest)
}

#[test]
fn airbyte_json_uses_only_known_provider_data_and_counts_nested_secrets() {
    let input = json!({"connections":[
        {"name": MARKER, "source":{"sourceDefinitionName":"GitHub", "connectionConfiguration":{
            "credentials":{"access_token":MARKER, "clientSecret": MARKER}, "private-key":MARKER}}},
        {"source":{"name":"PostgreSQL","password":MARKER}},
        {"source":{"dockerRepository":"airbyte/source-shopify","api_key":MARKER}},
        {"source":{"name":MARKER, "url":format!("https://example.org/{MARKER}")}}
    ]});
    let (r, m) = migrate("airbyte", &input.to_string());
    assert_eq!(r["native_rust_count"], 2);
    assert_eq!(r["dlt_adapter_count"], 1);
    assert_eq!(r["stub_count"], 1);
    assert_eq!(r["scrubbed_secret_fields"], 6);
    assert!(!r["manual_followups"].as_array().unwrap().is_empty());
    assert_eq!(m["connectors"][0]["provider"], "github");
    assert_eq!(m["connectors"][1]["kind"], "sql_source");
    assert_eq!(m["connectors"][2]["kind"], "archway_package");
    assert_eq!(m["connectors"][3]["kind"], "rest_source");
}

#[test]
fn airbyte_yaml_resolves_source_ids_and_keeps_duplicate_connections_distinct() {
    let (r, m) = migrate(
        "airbyte",
        r#"
sources:
  - sourceId: one
    sourceName: 'HubSpot'
    connectionConfiguration:
      refresh_token: synthetic-migration-marker
      private_key: |-
        synthetic-migration-marker
        name: ignored
connections:
  - sourceId: one
    name: sales
  - sourceId: one
    name: reporting
  - source:
      name: MariaDB
      password: synthetic-migration-marker
"#,
    );
    assert_eq!(r["native_rust_count"], 3);
    assert_eq!(r["scrubbed_secret_fields"], 3);
    assert_eq!(m["connectors"][0]["provider"], "hubspot");
    assert_ne!(m["connectors"][0]["name"], m["connectors"][1]["name"]);
    assert_ne!(
        m["connectors"][0]["required_env"],
        m["connectors"][1]["required_env"]
    );
    assert_eq!(m["connectors"][2]["provider"], "mariadb");
}

#[test]
fn fivetran_dbt_yaml_maps_sources_only() {
    let (r, m) = migrate(
        "fivetran",
        r#"
version: 2
sources:
- name: stripe
  schema: "{{ var('stripe_schema', 'stripe') }}"
  tables:
    - name: charges
- name: facebook_ads
  meta: {apiKey: synthetic-migration-marker}
- name: custom_saas
  tables: [{name: orders}]
- name: github
  secret: synthetic-migration-marker
"#,
    );
    assert_eq!(r["scrubbed_secret_fields"], 2);
    assert_eq!(r["native_rust_count"], 1);
    assert_eq!(r["dlt_adapter_count"], 2);
    assert_eq!(r["stub_count"], 1);
    assert_eq!(m["connectors"][1]["provider"], "meta_ads");
}

#[test]
fn fivetran_inventory_supports_all_packs_and_adapters() {
    let services = [
        "hubspot",
        "github",
        "linear",
        "tiktok_ads",
        "posthog",
        "postgres",
        "mysql",
        "mariadb",
        "shopify",
        "klaviyo",
        "stripe",
        "meta_ads",
        "google_ads",
        "recharge",
        "gorgias",
        "okendo",
        "search_console",
        "bigquery_export",
        "judgeme",
        "richpanel",
    ];
    let items = services.map(|service| json!({"service":service,"config":{"password":MARKER}}));
    let (r, m) = migrate("fivetran", &json!({"data":{"items":items}}).to_string());
    assert_eq!(r["scrubbed_secret_fields"], 20);
    assert_eq!(r["native_rust_count"], 8);
    assert_eq!(r["dlt_adapter_count"], 12);
    assert_eq!(r["stub_count"], 0);
    for (i, service) in services.iter().enumerate() {
        assert_eq!(m["connectors"][i]["provider"], *service);
    }
}

#[test]
fn force_preserves_unrelated_files_and_refuses_symlinks() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let output = root.join("out");
    fs::create_dir(&output).unwrap();
    fs::write(output.join("keep"), "original").unwrap();
    fs::write(root.join("input"), "connectors:\n  - service: github").unwrap();
    let args = [
        "migrate",
        "--from",
        "fivetran",
        "--input",
        "input",
        "--output-dir",
        "out",
        "--force",
    ];
    run(&root, &args[..7], false);
    run(&root, &args, true);
    assert_eq!(fs::read_to_string(output.join("keep")).unwrap(), "original");
    symlink(&root, root.join("link")).unwrap();
    let mut linked = args;
    linked[4] = "link/input";
    run(&root, &linked, false);
    linked = args;
    linked[6] = "link/out";
    run(&root, &linked, false);
    fs::rename(output.join("sources"), output.join("saved")).unwrap();
    symlink(output.join("saved"), output.join("sources")).unwrap();
    run(&root, &args, false);
}

#[test]
fn rejects_invalid_or_oversized_exports_without_echoing_input() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    for input in [
        r#"{"sources":[],"sources":[{"name":"synthetic-migration-marker"}]}"#,
        "sources: []",
        "sources: &synthetic-migration-marker",
        &"x".repeat(1024 * 1024 + 1),
        &json!(vec!["github"; 65]).to_string(),
    ] {
        fs::write(root.join("export"), input).unwrap();
        run(
            &root,
            &[
                "migrate",
                "--from",
                "airbyte",
                "--input",
                "export",
                "--output-dir",
                "out",
            ],
            false,
        );
        assert!(!root.join("out/store-manifest.json").exists());
    }
}
