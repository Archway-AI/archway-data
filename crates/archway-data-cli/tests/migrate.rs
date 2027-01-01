#![forbid(unsafe_code)]

use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::process::Command;

use archway_data_manifest::load_manifest;
use archway_data_rest::{RestSourceSpec, generate_erd_pack, list_erd_packs};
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
            assert!(!String::from_utf8_lossy(&fs::read(child).unwrap()).contains(MARKER));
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
    let readme = fs::read_to_string(output.join("README.md")).unwrap();
    for connector in report["migrated_connectors"].as_array().unwrap() {
        if connector["kind"] == "archway_package" {
            let step = format!(
                "{} requires an external Python runtime or a custom dlt_source.",
                connector["name"].as_str().unwrap()
            );
            assert!(readme.contains(&step));
            assert!(
                report["manual_followups"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(step))
            );
        }
    }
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
    load_manifest(&output.join("store-manifest.json")).unwrap();
    let doctor = run(
        &root,
        &["doctor", "--manifest", "out/store-manifest.json"],
        true,
    );
    assert_eq!(doctor["summary"]["fail"], 0);
    let env = fs::read_to_string(output.join(".env.example")).unwrap();
    let keys: Vec<_> = env
        .lines()
        .map(|s| {
            let (name, value) = s.split_once('=').unwrap();
            assert!(matches!(value, "" | " # optional"));
            assert!(
                !name.is_empty()
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
            );
            name
        })
        .collect();
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    let manifest: Value =
        serde_json::from_slice(&fs::read(output.join("store-manifest.json")).unwrap()).unwrap();
    for connector in manifest["connectors"].as_array().unwrap() {
        assert_eq!(connector["enabled"], false);
        for var in connector["required_env"].as_array().unwrap() {
            assert!(
                env.lines()
                    .any(|s| s == format!("{}=", var.as_str().unwrap()))
            );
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
                let provider = connector["provider"].as_str().unwrap();
                let name = connector["name"].as_str().unwrap();
                let rest: RestSourceSpec = serde_json::from_value(spec.clone()).unwrap();
                rest.validate().unwrap();
                assert_eq!(connector["required_env"], json!(rest.required_env_names()));
                for var in rest.all_env_names() {
                    assert!(keys.contains(&var), "{var}");
                }
                if list_erd_packs().contains(&provider) {
                    assert_eq!(file, format!("sources/{name}/source.rest.json"));
                    let dir = output.join("sources").join(name);
                    let sql = fs::read_to_string(dir.join("compat_views.sql")).unwrap();
                    assert!(sql.contains(&format!("\"src_{name}\".")));
                    let audit: Value =
                        serde_json::from_slice(&fs::read(dir.join("erd-audit.json")).unwrap())
                            .unwrap();
                    assert!(!audit["entities"].as_array().unwrap().is_empty());
                    if name == provider {
                        let expected = generate_erd_pack(provider).unwrap();
                        assert_eq!(sql, expected.compat_views_sql);
                        assert_eq!(spec, json!(expected.spec));
                    }
                }
                if provider == "google_ads" && name == provider {
                    assert!(
                        env.lines()
                            .any(|s| s == "GOOGLE_ADS_LOGIN_CUSTOMER_ID= # optional")
                    );
                    assert!(env.lines().any(|s| s == "GOOGLE_ADS_CUSTOMER_ID="));
                    assert!(env.lines().any(|s| s == "GOOGLE_ADS_DEVELOPER_TOKEN="));
                }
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
    assert_eq!(r["native_rust_count"], 3);
    assert_eq!(r["dlt_adapter_count"], 0);
    assert_eq!(r["stub_count"], 1);
    assert_eq!(r["scrubbed_secret_fields"], 6);
    assert!(!r["manual_followups"].as_array().unwrap().is_empty());
    assert_eq!(m["connectors"][0]["provider"], "github");
    assert_eq!(m["connectors"][1]["kind"], "sql_source");
    assert_eq!(m["connectors"][2]["kind"], "rest_source");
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
    assert_eq!(r["native_rust_count"], 3);
    assert_eq!(r["dlt_adapter_count"], 0);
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
        "shopify_bulk",
        "ga4",
        "braze",
        "salesforce",
        "zendesk",
        "intercom",
        "jira",
        "asana",
        "notion",
        "gong",
        "gorgias",
        "okendo",
        "search_console",
        "bigquery_export",
        "judgeme",
        "richpanel",
    ];
    let items = services.map(|service| json!({"service":service,"config":{"password":MARKER}}));
    let (r, m) = migrate("fivetran", &json!({"data":{"items":items}}).to_string());
    assert_eq!(r["scrubbed_secret_fields"], 30);
    assert_eq!(r["native_rust_count"], 24);
    assert_eq!(r["dlt_adapter_count"], 6);
    assert_eq!(r["stub_count"], 0);
    for (i, service) in services.iter().enumerate() {
        let connector = &m["connectors"][i];
        assert_eq!(connector["provider"], *service);
        assert_eq!(
            connector["kind"],
            match i {
                5..=7 => "sql_source",
                24.. => "archway_package",
                _ => "rest_source",
            }
        );
    }
}

#[test]
fn commerce_exports_use_native_rest_packs_without_python() {
    let services = [
        "shopify",
        "klaviyo",
        "facebook_ads",
        "google_ads",
        "ga4",
        "stripe",
        "recharge",
    ];
    let fivetran = "version: 2\nsources:\n".to_owned()
        + &services.map(|name| format!("  - name: {name}\n")).concat();
    let airbyte = json!({"connections": services.map(|name| json!({
        "source":{"sourceDefinition":{"dockerRepository":format!("airbyte/source-{}", name.replace('_', "-"))}}
    }))}).to_string();
    for (platform, input) in [("fivetran", fivetran), ("airbyte", airbyte)] {
        let (report, manifest) = migrate(platform, &input);
        assert_eq!(report["native_rust_count"], 7);
        assert_eq!(report["dlt_adapter_count"], 0);
        assert_eq!(report["stub_count"], 0);
        assert!(manifest.get("default_venv_python").is_none());
        for (i, name) in services.iter().enumerate() {
            let connector = &manifest["connectors"][i];
            assert_eq!(connector["kind"], "rest_source");
            assert_eq!(
                connector["provider"],
                if *name == "facebook_ads" {
                    "meta_ads"
                } else {
                    name
                }
            );
        }
    }
}

#[test]
fn alternate_service_names_keep_account_settings_distinct() {
    let (report, manifest) = migrate(
        "airbyte",
        &json!({"connections":[
            "facebook", "facebook_marketing", "adwords", "google_adwords",
            "google_analytics", "google_analytics_4", "google_analytics_data_api",
            "jira", "jira"
        ]})
        .to_string(),
    );
    assert_eq!(report["native_rust_count"], 9);
    let connectors = manifest["connectors"].as_array().unwrap();
    for (index, provider) in [
        "meta_ads",
        "meta_ads",
        "google_ads",
        "google_ads",
        "ga4",
        "ga4",
        "ga4",
        "jira",
        "jira",
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(connectors[index]["provider"], *provider);
        assert_eq!(connectors[index]["kind"], "rest_source");
        if index > 0 && connectors[index - 1]["provider"] == *provider {
            let previous = connectors[index - 1]["required_env"].as_array().unwrap();
            assert!(
                connectors[index]["required_env"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|key| !previous.contains(key))
            );
        }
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
    fs::rename(output.join("sources/github"), output.join("saved-github")).unwrap();
    symlink(output.join("saved-github"), output.join("sources/github")).unwrap();
    run(&root, &args, false);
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

fn tree(path: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for entry in fs::read_dir(path).unwrap() {
        let child = entry.unwrap().path();
        out.push(child.display().to_string());
        if child.is_dir() {
            out.extend(tree(&child));
        }
    }
    out.sort();
    out
}

#[test]
fn fivetran_assessment_is_read_only_and_classifies_every_provider() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let table = |mode: &str| json!({"enabled": true, "sync_mode": mode});
    let items = json!([
        {"service": "shopify", "schema": "shopify", "paused": false,
         "config": {"api_password": MARKER},
         "schemas": {"shopify": {"enabled": true, "tables": {
             "order": table("SOFT_DELETE"), "order_line": table("SOFT_DELETE"),
             "customer": table("HISTORY"), "abandoned_checkout": {"enabled": false},
             "Free text with spaces": table("LIVE")}}}},
        {"service": "stripe", "schemas": {"stripe": {"enabled": true, "tables": {
             "charge": table("SOFT_DELETE"), "balance_transaction": table("LIVE")}},
             "stripe_archive": {"enabled": false, "tables": {"charge": table("SOFT_DELETE")}}}},
        {"service": "postgres", "paused": true, "config": {"password": MARKER}},
        {"service": "gorgias"},
        {"service": "netsuite_suiteanalytics"},
        {"service": "shopify", "schema": "second_store"}
    ]);
    fs::write(
        root.join("export"),
        json!({"data": {"items": items}}).to_string(),
    )
    .unwrap();
    let before = tree(&root);
    let args = [
        "migrate", "--from", "fivetran", "--input", "export", "--assess",
    ];
    let report = run(&root, &args, true);
    assert_eq!(tree(&root), before, "assessment must write nothing");
    assert_eq!(report["schema"], "archway.migration-assessment/1");
    assert_eq!(
        (report["read_only"].clone(), report["files_written"].clone()),
        (json!(true), json!(0))
    );
    assert_eq!(report["readiness"], "needs_custom_sources");
    assert_eq!(report["scrubbed_secret_fields"], 2);
    assert_eq!(
        report["summary"],
        json!({"connectors": 6, "native_rust": 4, "dlt_adapter": 1, "unsupported": 1,
               "paused": 1, "tables_enabled": 6, "tables_excluded": 2, "history_mode_tables": 1})
    );
    let expected = [
        ("shopify", "native_rust", "rest_source"),
        ("stripe", "native_rust", "rest_source"),
        ("postgres", "native_rust", "sql_source"),
        ("gorgias", "dlt_adapter", "archway_package"),
        ("custom_rest", "unsupported", "custom_rest_source"),
        ("shopify_2", "native_rust", "rest_source"),
    ];
    let connectors = report["connectors"].as_array().unwrap();
    assert_eq!(connectors.len(), expected.len());
    for (c, (name, class, kind)) in connectors.iter().zip(expected) {
        assert_eq!(
            (
                c["name"].as_str(),
                c["classification"].as_str(),
                c["archway_kind"].as_str()
            ),
            (Some(name), Some(class), Some(kind))
        );
        let native_rest = kind == "rest_source";
        assert_eq!(c["recommended_backfill"].is_object(), native_rest, "{name}");
        assert_eq!(
            !c["native_streams"].as_array().unwrap().is_empty(),
            native_rest
        );
        assert!(!c["deletion_semantics"].as_str().unwrap().is_empty());
    }
    let shop = &connectors[0];
    assert_eq!(
        shop["tables"]["enabled"],
        json!(["customer", "order", "order_line"])
    );
    assert_eq!(shop["tables"]["excluded"], json!(["abandoned_checkout"]));
    assert_eq!(shop["tables"]["unnamed_enabled"], 1);
    assert_eq!(
        shop["fivetran_sync_modes"],
        json!({"history": 1, "live": 1, "soft_delete": 2})
    );
    assert!(
        shop["history_mode_recommendation"]
            .as_str()
            .unwrap()
            .contains("scd2")
    );
    assert_eq!(shop["recommended_backfill"]["chunk_days"], 14);
    assert!(
        shop["native_streams"]
            .as_array()
            .unwrap()
            .contains(&json!("orders"))
    );
    let stripe = &connectors[1];
    assert_eq!(
        stripe["schemas"],
        json!({"enabled": ["stripe"], "excluded": ["stripe_archive"]})
    );
    assert_eq!(stripe["tables"]["excluded"], json!(["charge"]));
    assert_eq!(connectors[2]["paused"], true);
    assert!(
        connectors[2]["deletion_semantics"]
            .as_str()
            .unwrap()
            .contains("CDC")
    );
    let steps = report["cutover_checklist"].as_array().unwrap();
    assert!(
        steps
            .iter()
            .any(|s| s.as_str().unwrap().contains("reconcile"))
    );
    assert!(
        steps
            .iter()
            .any(|s| s.as_str().unwrap().contains("Dual-run"))
    );

    // Text output is equally read-only and never echoes free-text table names.
    let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(&root)
        .env_clear()
        .args(args)
        .args(["--format", "text"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.starts_with("Migration readiness (fivetran): needs_custom_sources"));
    assert!(text.contains("- gorgias [dlt_adapter -> archway_package]"));
    assert!(!text.contains(MARKER) && !text.contains("Free text"));
    assert_eq!(tree(&root), before);

    // An assessment never mixes with project generation.
    let mixed = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(&root)
        .env_clear()
        .args(args)
        .args(["--output-dir", "out"])
        .output()
        .unwrap();
    assert_eq!(mixed.status.code(), Some(2));
    assert_eq!(tree(&root), before);
}
