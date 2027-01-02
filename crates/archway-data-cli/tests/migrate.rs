#![forbid(unsafe_code)]

use std::collections::BTreeMap;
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
    assert_eq!(r["native_rust_count"], 26);
    assert_eq!(r["dlt_adapter_count"], 4);
    assert_eq!(r["stub_count"], 0);
    for (i, service) in services.iter().enumerate() {
        let connector = &m["connectors"][i];
        assert_eq!(connector["provider"], *service);
        assert_eq!(
            connector["kind"],
            match *service {
                "postgres" | "mysql" | "mariadb" => "sql_source",
                "search_console" | "bigquery_export" | "judgeme" | "richpanel" => {
                    "archway_package"
                }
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
        "gorgias",
        "shipbob",
        "loop_returns",
        "google_search_console",
        "postscript",
    ];
    let fivetran = "version: 2\nsources:\n".to_owned()
        + &services.map(|name| format!("  - name: {name}\n")).concat();
    let airbyte = json!({"connections": services.map(|name| json!({
        "source":{"sourceDefinition":{"dockerRepository":format!("airbyte/source-{}", name.replace('_', "-"))}}
    }))}).to_string();
    for (platform, input) in [("fivetran", fivetran), ("airbyte", airbyte)] {
        let (report, manifest) = migrate(platform, &input);
        assert_eq!(report["native_rust_count"], 12);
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
        {"service": "google_search_console"},
        {"service": "search_console"},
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
    // Every named table maps; the free-text name is referenced by position, never echoed.
    assert_eq!(
        report["blocking_gaps"],
        json!(["shopify:shopify.<unnamed:1>"])
    );
    assert_eq!(report["scrubbed_secret_fields"], 2);
    assert_eq!(
        report["summary"],
        json!({"connectors": 8, "native_rust": 6, "dlt_adapter": 1, "unsupported": 1,
               "paused": 1, "tables_enabled": 6, "tables_excluded": 2, "history_mode_tables": 1,
               "tables_supported": 5, "tables_unsupported": 1, "unnamed_unmapped_tables": 1,
               "history_mode_gaps": 1, "incomplete_inventories": 6,
               "connectors_without_enabled_tables": 0})
    );
    let expected = [
        ("shopify", "native_rust", "rest_source"),
        ("stripe", "native_rust", "rest_source"),
        ("postgres", "native_rust", "sql_source"),
        ("gorgias", "native_rust", "rest_source"),
        ("google_search_console", "native_rust", "rest_source"),
        ("search_console", "dlt_adapter", "archway_package"),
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
        assert_eq!(
            c["recommended_backfill"].is_object(),
            matches!(name, "shopify" | "shopify_2" | "stripe"),
            "{name}"
        );
        assert_eq!(
            !c["native_streams"].as_array().unwrap().is_empty(),
            native_rest
        );
        assert!(!c["deletion_semantics"].as_str().unwrap().is_empty());
    }
    let shop = &connectors[0];
    assert_eq!(
        shop["tables"]["enabled"],
        json!(["shopify.customer", "shopify.order", "shopify.order_line"])
    );
    assert_eq!(
        shop["tables"]["excluded"],
        json!(["shopify.abandoned_checkout"])
    );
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
    assert_eq!(
        stripe["tables"]["excluded"],
        json!(["stripe_archive.charge"])
    );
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
    assert!(text.contains("- gorgias [native_rust -> rest_source]"));
    assert!(text.contains("- google_search_console [native_rust -> rest_source]"));
    assert!(text.contains("- search_console [dlt_adapter -> archway_package]"));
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

fn assess(input_name: &str, input: &str) -> Value {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::write(root.join(input_name), input).unwrap();
    run(
        &root,
        &[
            "migrate", "--from", "fivetran", "--input", input_name, "--assess",
        ],
        true,
    )
}

#[test]
fn recommended_backfill_snippet_passes_real_manifest_validation() {
    let input = json!({"data": {"items": [{"service": "shopify"}]}}).to_string();
    let report = assess("export", &input);
    let shop = &report["connectors"][0];
    let mut snippet = shop["recommended_backfill"].clone();
    assert!(snippet.is_object());
    assert!(snippet.get("note").is_none(), "{snippet}");
    assert!(shop["recommended_backfill_note"].is_string());
    snippet["start_date"] = json!("2024-01-01");

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::write(root.join("export"), &input).unwrap();
    run(
        &root,
        &[
            "migrate",
            "--from",
            "fivetran",
            "--input",
            "export",
            "--output-dir",
            "out",
        ],
        true,
    );
    let path = root.join("out/store-manifest.json");
    let mut doc: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    doc["connectors"][0]["backfill"] = snippet;
    fs::write(&path, doc.to_string()).unwrap();
    let manifest = load_manifest(&path).unwrap();
    assert!(manifest.connectors[0].backfill.enabled);
}

#[test]
fn assessment_recommends_backfill_only_for_providers_with_incremental_roots() {
    let items = ["shopify_bulk", "tiktok_ads", "stripe", "postgres", "mysql"]
        .map(|service| json!({"service": service}));
    let report = assess("export", &json!({"data": {"items": items}}).to_string());
    let connectors = report["connectors"].as_array().unwrap();
    for c in &connectors[..2] {
        assert!(c["recommended_backfill"].is_null(), "{c}");
        assert!(c["recommended_backfill_note"].is_null(), "{c}");
    }
    assert!(connectors[2]["recommended_backfill"].is_object());
    // Generated SQL snapshots merge and keep keys that vanish from the source.
    for c in &connectors[3..] {
        let text = c["deletion_semantics"].as_str().unwrap();
        assert!(text.contains("merge") && text.contains("retain"), "{text}");
        assert!(!text.contains("replace"), "{text}");
    }
    // Checklist: no chunked backfill for providers without windows, enable before probing.
    let steps = report["cutover_checklist"].as_array().unwrap();
    let joined = steps
        .iter()
        .map(|s| s.as_str().unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(joined.contains("enable each connector"), "{joined}");
    assert!(joined.contains("skips disabled"), "{joined}");
    assert!(!joined.contains("--include-disabled"), "{joined}");
}

#[test]
fn assessment_parses_yaml_booleans_and_dedupes_tables_by_schema() {
    let yaml = r#"
data:
  items:
    - service: shopify
      paused: true
      schemas:
        shop_a:
          enabled: false
          tables:
            order: {enabled: true}
        shop_b:
          enabled: true
          tables:
            order: {enabled: true, sync_mode: HISTORY}
            customer: {enabled: false}
        shop_c:
          enabled: true
          tables:
            order: {enabled: true}
"#;
    let report = assess("export.yaml", yaml);
    let shop = &report["connectors"][0];
    assert_eq!(shop["paused"], true);
    assert_eq!(report["summary"]["paused"], 1);
    // `order` in shop_b and shop_c are two tables; shop_a's is excluded by its schema.
    assert_eq!(report["summary"]["tables_enabled"], 2);
    assert_eq!(report["summary"]["tables_excluded"], 2);
    // Listed names keep their schema, so the two enabled `order` tables stay distinct.
    assert_eq!(
        shop["tables"]["enabled"],
        json!(["shop_b.order", "shop_c.order"])
    );
    assert_eq!(
        shop["tables"]["excluded"],
        json!(["shop_a.order", "shop_b.customer"])
    );
    // History tables wait for the backfill: scd2 is not offered alongside chunked backfill.
    let history = shop["history_mode_recommendation"].as_str().unwrap();
    assert!(
        history.contains("after the backfill completes"),
        "{history}"
    );
}

#[test]
fn assessment_parses_capitalized_yaml_booleans() {
    let yaml = r#"
data:
  items:
    - service: stripe
      paused: True
      schemas:
        billing:
          enabled: TRUE
          tables:
            charge: {enabled: False}
            invoice: {enabled: True}
        legacy:
          enabled: FALSE
          tables:
            charge: {enabled: true}
"#;
    let report = assess("export.yaml", yaml);
    let stripe = &report["connectors"][0];
    assert_eq!(stripe["paused"], true);
    assert_eq!(stripe["tables"]["enabled"], json!(["billing.invoice"]));
    assert_eq!(
        stripe["tables"]["excluded"],
        json!(["billing.charge", "legacy.charge"])
    );
    assert_eq!(stripe["schemas"]["excluded"], json!(["legacy"]));
    assert_eq!(report["summary"]["tables_enabled"], 1);
    assert_eq!(report["summary"]["tables_excluded"], 2);
}

#[test]
fn history_and_probe_guidance_match_each_native_pack() {
    let history = |service: &str| {
        json!({"service": service, "schemas": {"main": {"tables": {
            "events": {"sync_mode": "HISTORY"}}}}})
    };
    let services = [
        "stripe",
        "github",
        "tiktok_ads",
        "shopify",
        "shopify_bulk",
        "google_ads",
        "ga4",
        "postgres",
        "klaviyo",
    ];
    let items: Vec<Value> = services.iter().map(|s| history(s)).collect();
    let report = assess("export", &json!({"data": {"items": items}}).to_string());
    let by_name = |name: &str| {
        report["connectors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap()
            .clone()
    };
    // SCD2 is recommended only for archway.rest-source/2 packs.
    let stripe = by_name("stripe")["history_mode_recommendation"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(stripe.contains("write_disposition \"scd2\""), "{stripe}");
    assert!(stripe.contains("NULL history metadata"), "{stripe}");
    for v1 in ["github", "tiktok_ads"] {
        let text = by_name(v1)["history_mode_recommendation"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(text.contains("archway.rest-source/1"), "{v1}: {text}");
        assert!(
            text.contains("archway.rest-source/2 before enabling scd2"),
            "{v1}: {text}"
        );
        assert!(!text.contains("set write_disposition"), "{v1}: {text}");
    }
    // --require-readonly only where a strict probe can pass.
    let strict = "connect --live-probe --require-readonly";
    for name in ["stripe", "github", "postgres"] {
        assert_eq!(by_name(name)["live_probe_recommendation"], strict, "{name}");
    }
    for name in ["shopify", "shopify_bulk", "google_ads", "ga4"] {
        let probe = by_name(name)["live_probe_recommendation"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(
            probe.starts_with("connect --live-probe (without --require-readonly"),
            "{name}: {probe}"
        );
        assert!(probe.contains("read-only scopes"), "{name}: {probe}");
    }
    let steps = report["cutover_checklist"].to_string();
    assert!(
        !steps.contains("--require-readonly for every connector"),
        "{steps}"
    );
}

#[test]
fn async_probe_history_and_cutover_guidance_follow_each_pack() {
    let history = |service: &str| {
        json!({"service": service, "schemas": {"main": {"tables": {
            "events": {"sync_mode": "HISTORY"}}}}})
    };
    let items: Vec<Value> = ["meta_ads", "shopify_bulk", "shopify"]
        .iter()
        .map(|s| history(s))
        .collect();
    let report = assess("export", &json!({"data": {"items": items}}).to_string());
    let c = |i: usize| report["connectors"][i].clone();

    for connector in [c(0), c(1)] {
        let advice = connector["live_probe_recommendation"].as_str().unwrap();
        assert!(
            advice.starts_with("connect --live-probe (without --require-readonly"),
            "{advice}"
        );
        assert!(advice.contains("read-only scopes"), "{advice}");
        assert!(!advice.contains("async_job_probe_unsafe"), "{advice}");
    }

    // shopify_bulk has no incremental root: no backfill, so no "backfill first" advice.
    assert!(c(1)["recommended_backfill"].is_null());
    let bulk_history = c(1)["history_mode_recommendation"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(!bulk_history.contains("backfill first"), "{bulk_history}");
    assert!(
        !bulk_history.contains("after the backfill completes"),
        "{bulk_history}"
    );
    assert!(
        bulk_history.contains("write_disposition \"scd2\""),
        "{bulk_history}"
    );
    let shop_history = c(2)["history_mode_recommendation"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(shop_history.contains("backfill first"), "{shop_history}");

    // Cutover needs a clean exit as well as equal progress counts.
    let steps = report["cutover_checklist"].to_string();
    assert!(steps.contains("exits 0 with status \\\"ok\\\""), "{steps}");
    assert!(steps.contains("backfill_coverage_gap"), "{steps}");
    assert!(
        steps.contains("progress.completed equals progress.total"),
        "{steps}"
    );
}

fn shopify_export(tables: &[(&str, &str)]) -> String {
    let tables: serde_json::Map<String, Value> = tables
        .iter()
        .map(|&(name, mode)| (name.to_owned(), json!({"enabled": true, "sync_mode": mode})))
        .collect();
    json!({"data": {"items": [{"service": "shopify", "schema": "shopify",
        "schemas": {"shopify": {"enabled": true, "tables": tables}}}]}})
    .to_string()
}

#[test]
fn assessment_is_ready_when_every_enabled_table_maps_to_the_pack() {
    let input = shopify_export(&[
        ("order", "SOFT_DELETE"),
        ("order_line", "SOFT_DELETE"),
        ("customer", "SOFT_DELETE"),
        ("product", "SOFT_DELETE"),
        ("refund", "SOFT_DELETE"),
    ]);
    let report = assess("export", &input);
    assert_eq!(report["readiness"], "ready");
    assert_eq!(report["blocking_gaps"], json!([]));
    let shop = &report["connectors"][0];
    assert_eq!(
        shop["supported_tables"],
        json!([
            "shopify.customer",
            "shopify.order",
            "shopify.order_line",
            "shopify.product",
            "shopify.refund"
        ])
    );
    assert_eq!(shop["unsupported_tables"], json!([]));
    assert_eq!(shop["history_mode_gaps"], json!([]));
    let status = &shop["table_status"]["shopify.order_line"];
    assert_eq!(
        (
            &status["status"],
            &status["archway_table"],
            &status["compat_view"]
        ),
        (
            &json!("supported"),
            &json!("order_line_items"),
            &json!("order_line")
        )
    );
    // No view emits _fivetran_deleted, so every soft-delete table is a named deletion gap.
    let deletions = shop["deletion_semantics_gaps"].as_array().unwrap();
    assert_eq!(deletions.len(), 5);
    assert!(
        deletions
            .iter()
            .all(|g| g["fivetran_sync_mode"] == "soft_delete"
                && !g["archway_delete_semantics"].as_str().unwrap().is_empty())
    );
    assert_eq!(report["summary"]["tables_supported"], 5);
    assert_eq!(report["summary"]["tables_unsupported"], 0);
}

#[test]
fn assessment_blocks_cutover_and_names_each_missing_table() {
    let input = shopify_export(&[
        ("order", "SOFT_DELETE"),
        ("payout", "SOFT_DELETE"),
        ("metafield", "SOFT_DELETE"),
        ("order_tag", "SOFT_DELETE"),
        ("customer", "HISTORY"),
    ]);
    let report = assess("export", &input);
    assert_eq!(report["readiness"], "blocked_missing_tables");
    assert_eq!(
        report["blocking_gaps"],
        json!(["shopify:shopify.metafield", "shopify:shopify.payout"])
    );
    let shop = &report["connectors"][0];
    assert_eq!(
        shop["unsupported_tables"],
        json!(["shopify.metafield", "shopify.payout"])
    );
    assert_eq!(
        shop["supported_tables"],
        json!(["shopify.customer", "shopify.order", "shopify.order_tag"])
    );
    assert_eq!(
        shop["table_status"]["shopify.payout"]["status"],
        "unsupported"
    );
    // A derived array view maps to its parent stream.
    assert_eq!(
        shop["table_status"]["shopify.order_tag"]["archway_table"],
        "orders"
    );
    let gaps = shop["history_mode_gaps"].as_array().unwrap();
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0]["table"], "shopify.customer");
    assert_eq!(gaps[0]["archway_table"], "customers");
    assert!(gaps[0]["remedy"].as_str().unwrap().contains("scd2"));
    assert_eq!(report["summary"]["tables_unsupported"], 2);

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::write(root.join("export"), &input).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .current_dir(&root)
        .env_clear()
        .args([
            "migrate", "--from", "fivetran", "--input", "export", "--assess", "--format", "text",
        ])
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.starts_with("Migration readiness (fivetran): blocked_missing_tables"),
        "{text}"
    );
    assert!(
        text.contains("blocking: shopify:shopify.metafield, shopify:shopify.payout"),
        "{text}"
    );
}

#[test]
fn assessment_uses_history_profiles_and_blocks_unmappable_names() {
    let input = json!({"data": {"items": [
        {"service": "stripe", "schemas": {"stripe": {"tables": {
            "subscription_history": {"sync_mode": "HISTORY"},
            "charge": {"sync_mode": "HISTORY"},
            "Free text": {"enabled": true}}}}},
        {"service": "postgres", "schemas": {"public": {"tables": {"orders": {}}}}}
    ]}})
    .to_string();
    let report = assess("export", &input);
    // An unnamed enabled table cannot be matched, so cutover stays blocked.
    assert_eq!(report["readiness"], "blocked_missing_tables");
    assert_eq!(report["summary"]["unnamed_unmapped_tables"], 1);
    // The unmappable name is still a named, deterministic blocker that never echoes it.
    let gaps = report["blocking_gaps"].as_array().unwrap();
    assert!(!gaps.is_empty());
    assert_eq!(
        report["blocking_gaps"],
        json!(["stripe:stripe.<unnamed:1>"])
    );
    let stripe = &report["connectors"][0];
    let gaps: BTreeMap<String, String> = stripe["history_mode_gaps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| {
            (
                g["table"].as_str().unwrap().to_owned(),
                g["remedy"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert!(gaps["stripe.subscription_history"].contains("scd2_history profile"));
    assert!(gaps["stripe.charge"].contains("No history profile covers charges"));
    // SQL snapshots mirror their source tables.
    assert_eq!(
        report["connectors"][1]["supported_tables"],
        json!(["public.orders"])
    );
}

fn assess_from(platform: &str, input: &str) -> Value {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::write(root.join("export"), input).unwrap();
    run(
        &root,
        &[
            "migrate", "--from", platform, "--input", "export", "--assess",
        ],
        true,
    )
}

#[test]
fn airbyte_assessment_reads_selected_streams_and_blocks_unsupported_ones() {
    let input = json!({"connections": [{
        "connectionId": "c1",
        "source": {"dockerRepository": "airbyte/source-shopify"},
        "syncCatalog": {"streams": [
            {"stream": {"name": "orders"},
             "config": {"selected": true, "syncMode": "incremental", "destinationSyncMode": "append_dedup"}},
            {"stream": {"name": "metafield"},
             "config": {"selected": true, "syncMode": "full_refresh", "destinationSyncMode": "overwrite"}},
            {"stream": {"name": "payout"}, "config": {"selected": false, "syncMode": "full_refresh"}}
        ]}
    }]})
    .to_string();
    let report = assess_from("airbyte", &input);
    assert_eq!(report["readiness"], "blocked_missing_tables");
    assert_eq!(
        report["blocking_gaps"],
        json!(["shopify:shopify.metafield"])
    );
    let shop = &report["connectors"][0];
    assert_eq!(shop["inventory"]["status"], "verified");
    assert_eq!(shop["tables"]["enabled"], json!(["metafield", "orders"]));
    assert_eq!(shop["tables"]["excluded"], json!(["payout"]));
    assert_eq!(shop["supported_tables"], json!(["shopify.orders"]));
    assert_eq!(shop["unsupported_tables"], json!(["shopify.metafield"]));
    assert_eq!(
        shop["table_status"]["shopify.orders"]["source_sync_mode"],
        "incremental_append_dedup"
    );
    assert_eq!(
        shop["fivetran_sync_modes"],
        json!({"live": 1, "soft_delete": 1})
    );
    // Project generation still accepts the same export.
    let (r, m) = migrate("airbyte", &input);
    assert_eq!(r["native_rust_count"], 1);
    assert_eq!(m["connectors"][0]["provider"], "shopify");
}

#[test]
fn airbyte_assessment_is_ready_when_every_configured_stream_maps() {
    for catalog in [
        // Public API: the listed streams are the selected ones.
        json!({"configurations": {"streams": [
            {"name": "orders", "syncMode": "incremental_deduped_history"},
            {"name": "customers", "syncMode": "full_refresh_overwrite"}]}}),
        // Protocol configured catalog with namespaces.
        json!({"configured_catalog": {"streams": [
            {"stream": {"name": "orders", "namespace": "shop"},
             "sync_mode": "incremental", "destination_sync_mode": "append_dedup"},
            {"stream": {"name": "customers", "namespace": "shop"},
             "sync_mode": "full_refresh", "destination_sync_mode": "overwrite"}]}}),
    ] {
        let mut connection = catalog.clone();
        connection["source"] = json!({"sourceDefinition": {"name": "Shopify"}});
        let report = assess_from("airbyte", &json!({"connections": [connection]}).to_string());
        assert_eq!(report["readiness"], "ready", "{report}");
        assert_eq!(report["blocking_gaps"], json!([]));
        assert_eq!(report["summary"]["tables_supported"], 2, "{report}");
        if catalog.get("configured_catalog").is_some() {
            assert_eq!(
                report["connectors"][0]["tables"]["enabled"],
                json!(["shop.customers", "shop.orders"])
            );
        }
    }
}

#[test]
fn assessment_never_reports_ready_without_a_verified_table_inventory() {
    let cases = [
        (json!({"service": "shopify"}), "missing"),
        (json!({"service": "shopify", "schemas": {}}), "empty"),
        (
            json!({"service": "shopify", "schemas": {"shopify": {"tables": "order"}}}),
            "malformed",
        ),
        (
            json!({"service": "shopify", "schemas": {"shopify": {"tables": {
                "order": {"enabled": true}, "customer": "yes"}}}}),
            "malformed",
        ),
    ];
    for (item, status) in cases {
        let report = assess("export", &json!({"data": {"items": [item]}}).to_string());
        assert_eq!(
            report["readiness"], "blocked_incomplete_inventory",
            "{status}"
        );
        assert_eq!(report["connectors"][0]["inventory"]["status"], status);
        assert_eq!(
            report["inventory_gaps"],
            json!([format!("shopify:inventory_{status}")])
        );
        assert_eq!(report["summary"]["incomplete_inventories"], 1);
    }
    // A well-formed inventory with every table disabled is explicit, not incomplete, but
    // the report still needs at least one verified enabled table.
    let report = assess(
        "export",
        &shopify_export(&[]).replace(
            "\"tables\":{}",
            "\"tables\":{\"order\":{\"enabled\":false}}",
        ),
    );
    assert_eq!(
        report["connectors"][0]["inventory"]["status"],
        "verified_no_enabled_tables"
    );
    assert_eq!(report["readiness"], "blocked_incomplete_inventory");
    assert_eq!(
        report["inventory_gaps"],
        json!(["report:no_enabled_tables"])
    );
}

#[test]
fn blocking_gaps_keep_each_connection_and_every_unmappable_name() {
    let store = |schema: &str| {
        json!({"service": "shopify", "schemas": {schema: {"tables": {
            "metafield": {}, "order": {}, "Free text #1": {}, "Free text #2": {}}}}})
    };
    let report = assess(
        "export",
        &json!({"data": {"items": [store("shopify"), store("shopify")]}}).to_string(),
    );
    assert_eq!(report["readiness"], "blocked_missing_tables");
    assert_eq!(
        report["blocking_gaps"],
        json!([
            "shopify:shopify.<unnamed:1>",
            "shopify:shopify.<unnamed:2>",
            "shopify:shopify.metafield",
            "shopify_2:shopify.<unnamed:1>",
            "shopify_2:shopify.<unnamed:2>",
            "shopify_2:shopify.metafield"
        ])
    );
    assert!(!report.to_string().contains("Free text"));
}

#[test]
fn non_boolean_enabled_selected_and_non_string_sync_modes_fail_closed() {
    let airbyte = |streams: Value| {
        json!({"connections": [{
            "source": {"dockerRepository": "airbyte/source-shopify"},
            "syncCatalog": {"streams": streams}
        }]})
        .to_string()
    };
    let stream = |config: Value| json!([{"stream": {"name": "orders"}, "config": config}]);
    let cases = [
        (
            "fivetran",
            shopify_export(&[])
                .replace("\"tables\":{}", "\"tables\":{\"order\":{\"enabled\":null}}"),
        ),
        (
            "fivetran",
            json!({"data": {"items": [{"service": "shopify",
                "schemas": {"shopify": {"enabled": null, "tables": {"order": {}}}}}]}})
            .to_string(),
        ),
        (
            "fivetran",
            json!({"data": {"items": [{"service": "shopify",
                "tables": [{"name": "order", "enabled": "yes"}]}]}})
            .to_string(),
        ),
        ("airbyte", airbyte(stream(json!({"selected": null})))),
        (
            "airbyte",
            airbyte(stream(json!({"selected": true, "syncMode": 42}))),
        ),
        (
            "airbyte",
            airbyte(stream(json!({"selected": true, "syncMode": null}))),
        ),
        (
            "airbyte",
            airbyte(stream(json!({"selected": null, "syncMode": 42}))),
        ),
        (
            "airbyte",
            airbyte(json!([{"name": "orders", "selected": true, "sync_mode": 42}])),
        ),
    ];
    for (platform, input) in cases {
        let report = assess_from(platform, &input);
        assert_eq!(
            report["readiness"], "blocked_incomplete_inventory",
            "{input}"
        );
        assert_eq!(
            report["connectors"][0]["inventory"]["status"], "malformed",
            "{input}"
        );
        assert_eq!(
            report["inventory_gaps"],
            json!(["shopify:inventory_malformed"])
        );
    }
    // The same streams with well-typed values stay ready.
    let report = assess_from(
        "airbyte",
        &airbyte(stream(json!({"selected": true, "syncMode": "incremental"}))),
    );
    assert_eq!(report["readiness"], "ready", "{report}");
}

#[test]
fn explicit_null_fivetran_sync_mode_is_malformed_not_a_default() {
    let null_mode = shopify_export(&[]).replace(
        "\"tables\":{}",
        "\"tables\":{\"order\":{\"enabled\":true,\"sync_mode\":null}}",
    );
    let report = assess("export", &null_mode);
    assert_eq!(
        report["readiness"], "blocked_incomplete_inventory",
        "{report}"
    );
    assert_eq!(report["connectors"][0]["inventory"]["status"], "malformed");
    assert_eq!(
        report["inventory_gaps"],
        json!(["shopify:inventory_malformed"])
    );
    // Only an absent sync_mode takes the default.
    let absent =
        shopify_export(&[]).replace("\"tables\":{}", "\"tables\":{\"order\":{\"enabled\":true}}");
    assert_eq!(assess("export", &absent)["readiness"], "ready");
}

#[test]
fn airbyte_default_and_explicit_namespaces_stay_distinct_blockers() {
    let input = json!({"connections": [{
        "source": {"dockerRepository": "airbyte/source-shopify"},
        "syncCatalog": {"streams": [
            {"stream": {"name": "metafield"}, "config": {"selected": true}},
            {"stream": {"name": "metafield", "namespace": "shopify"}, "config": {"selected": true}},
            {"stream": {"name": "orders"}, "config": {"selected": true}}
        ]}
    }]})
    .to_string();
    let report = assess_from("airbyte", &input);
    assert_eq!(report["readiness"], "blocked_missing_tables");
    let shop = &report["connectors"][0];
    assert_eq!(
        shop["tables"]["enabled"],
        json!(["metafield", "orders", "shopify.metafield"])
    );
    let status = shop["table_status"].as_object().unwrap();
    assert_eq!(status.len(), 3, "{status:?}");
    assert_eq!(
        shop["unsupported_tables"].as_array().unwrap().len(),
        2,
        "{shop}"
    );
    let gaps = report["blocking_gaps"].as_array().unwrap();
    assert_eq!(gaps.len(), 2, "{gaps:?}");
    assert!(
        gaps.contains(&json!("shopify:shopify.metafield")),
        "{gaps:?}"
    );
    assert!(
        gaps.contains(&json!("shopify:shopify.<default>.metafield")),
        "{gaps:?}"
    );
    assert_eq!(report["summary"]["tables_unsupported"], 2);
}

#[test]
fn sql_tables_with_non_identifier_names_block_with_positional_gaps() {
    let input = json!({"data": {"items": [{"service": "postgres",
        "schemas": {"public": {"tables": {"Free text": {"enabled": true}}}}}]}})
    .to_string();
    let report = assess("export", &input);
    assert_eq!(report["readiness"], "blocked_missing_tables");
    let pg = &report["connectors"][0];
    assert_eq!(pg["supported_tables"], json!([]));
    assert_eq!(pg["unnamed_unmapped_tables"], 1);
    assert_eq!(
        report["blocking_gaps"],
        json!(["postgres:public.<unnamed:1>"])
    );
    assert_eq!(report["summary"]["tables_unsupported"], 1);
    assert!(!report.to_string().contains("Free text"));
}

#[test]
fn history_remedies_follow_each_stream_capability() {
    let history = |service: &str, table: &str| {
        json!({"service": service, "schemas": {"main": {"tables": {
            table: {"sync_mode": "HISTORY"}}}}})
    };
    let items = [
        history("github", "issues"),
        history("google_ads", "campaign_stats"),
        history("shopify", "fulfillment"),
    ];
    let report = assess("export", &json!({"data": {"items": items}}).to_string());
    let gap = |i: usize| {
        let gaps = report["connectors"][i]["history_mode_gaps"]
            .as_array()
            .unwrap();
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        (
            gaps[0]["archway_table"].as_str().unwrap().to_owned(),
            gaps[0]["remedy"].as_str().unwrap().to_owned(),
        )
    };
    let suggests_scd2 = |remedy: &str| {
        remedy.contains("Set write_disposition \"scd2\"") || remedy.contains("scd2_history profile")
    };

    // (a) A raw v1 pack rejects scd2, so the remedy is to port, snapshot or keep Fivetran.
    let (table, remedy) = gap(0);
    assert_eq!(table, "issues");
    assert!(
        remedy.contains("raw archway.rest-source/1 pack"),
        "{remedy}"
    );
    assert!(!suggests_scd2(&remedy), "{remedy}");

    // (b) A replace_window report stream requires merge.
    let (table, remedy) = gap(1);
    assert_eq!(table, "campaign_stats");
    assert!(
        remedy.contains("replaces a trailing report window"),
        "{remedy}"
    );
    assert!(remedy.contains("write_disposition \"merge\""), "{remedy}");
    assert!(!suggests_scd2(&remedy), "{remedy}");

    // (c) An embedded child table follows its parent stream.
    let (table, remedy) = gap(2);
    assert_eq!(table, "fulfillments");
    assert!(remedy.contains("embedded in orders rows"), "{remedy}");
    assert!(
        remedy.contains("takes no write_disposition of its own"),
        "{remedy}"
    );
    assert!(remedy.contains("covers orders"), "{remedy}");
    assert!(!remedy.contains("on fulfillments"), "{remedy}");
}

// ---------------------------------------------------------------------------------------
// Wave 8B: split conclusions; history gaps block readiness.

fn assess_with(input: &str, extra: &[&str]) -> Value {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::write(root.join("export"), input).unwrap();
    let mut args = vec![
        "migrate", "--from", "fivetran", "--input", "export", "--assess",
    ];
    args.extend_from_slice(extra);
    run(&root, &args, true)
}

fn stripe_export(tables: &[(&str, &str)]) -> String {
    let tables: serde_json::Map<String, Value> = tables
        .iter()
        .map(|&(name, mode)| (name.to_owned(), json!({"enabled": true, "sync_mode": mode})))
        .collect();
    json!({"data": {"items": [{"service": "stripe", "schema": "stripe",
        "schemas": {"stripe": {"enabled": true, "tables": tables}}}]}})
    .to_string()
}

const ACCEPT: &[&str] = &["--accept-prospective-history"];

#[test]
fn fully_mapped_history_tables_block_readiness_until_history_is_resolved() {
    // Every table maps, so nothing but the history gap stands between this and "ready".
    for (input, table, coverage, conclusion) in [
        (
            stripe_export(&[
                ("subscription_history", "HISTORY"),
                ("charge", "SOFT_DELETE"),
            ]),
            "stripe:stripe.subscription_history",
            "prospective_only",
            "prospective_only_blocked",
        ),
        (
            shopify_export(&[("order", "SOFT_DELETE"), ("customer", "HISTORY")]),
            "shopify:shopify.customer",
            "unsupported",
            "unsupported_blocked",
        ),
    ] {
        let report = assess_with(&input, &[]);
        assert_eq!(report["blocking_gaps"], json!([]), "{report}");
        assert_eq!(report["inventory_gaps"], json!([]), "{report}");
        assert_eq!(report["summary"]["tables_unsupported"], 0);
        assert_eq!(report["summary"]["history_mode_gaps"], 1);
        let conclusions = &report["conclusions"];
        assert_eq!(conclusions["inventory_completeness"], "complete");
        assert_eq!(conclusions["table_mapping_coverage"], "complete");
        assert_eq!(conclusions["historical_coverage"], conclusion, "{report}");
        assert_eq!(conclusions["cutover_readiness"], "blocked_history_gaps");
        assert_eq!(report["readiness"], "blocked_history_gaps", "{report}");
        assert_eq!(report["accepted_history_loss"], false);
        assert_eq!(
            report["history_blockers"],
            json!([format!("{table} ({coverage})")])
        );
        assert_eq!(
            report["connectors"][0]["history_mode_gaps"][0]["coverage"],
            coverage
        );
    }
}

#[test]
fn accepting_prospective_history_unblocks_only_tables_with_an_scd2_profile() {
    // Stripe's subscription_history has an scd2 profile: the operator may accept that
    // row versions start at cutover, and the report records that choice.
    let prospective = stripe_export(&[
        ("subscription_history", "HISTORY"),
        ("charge", "SOFT_DELETE"),
    ]);
    let report = assess_with(&prospective, ACCEPT);
    assert_eq!(report["accepted_history_loss"], true);
    assert_eq!(
        report["conclusions"]["historical_coverage"],
        "prospective_only_accepted"
    );
    assert_eq!(report["conclusions"]["cutover_readiness"], "ready");
    assert_eq!(report["readiness"], "ready", "{report}");
    assert_eq!(report["history_blockers"], json!([]));
    // The gap itself is still reported, with its remedy.
    assert_eq!(report["summary"]["history_mode_gaps"], 1);
    let gap = &report["connectors"][0]["history_mode_gaps"][0];
    assert_eq!(gap["coverage"], "prospective_only");
    assert!(gap["remedy"].as_str().unwrap().contains("scd2_history"));

    // No profile covers Shopify's customer (or Stripe's charge): the flag accepts nothing
    // there and cutover stays blocked.
    for (input, blockers) in [
        (
            shopify_export(&[("order", "SOFT_DELETE"), ("customer", "HISTORY")]),
            json!(["shopify:shopify.customer (unsupported)"]),
        ),
        (
            stripe_export(&[("subscription_history", "HISTORY"), ("charge", "HISTORY")]),
            json!(["stripe:stripe.charge (unsupported)"]),
        ),
    ] {
        let report = assess_with(&input, ACCEPT);
        assert_eq!(report["readiness"], "blocked_history_gaps", "{report}");
        assert_eq!(
            report["conclusions"]["historical_coverage"],
            "unsupported_blocked"
        );
        assert_eq!(report["history_blockers"], blockers);
    }
    let report = assess_with(
        &shopify_export(&[("order", "SOFT_DELETE"), ("customer", "HISTORY")]),
        ACCEPT,
    );
    assert_eq!(report["accepted_history_loss"], false, "nothing to accept");

    // A SQL snapshot has no SCD2 mode at all: its history tables block too.
    let sql = json!({"data": {"items": [{"service": "postgres", "schemas": {"public": {
        "tables": {"orders": {"sync_mode": "HISTORY"}}}}}]}})
    .to_string();
    for extra in [&[][..], ACCEPT] {
        let report = assess_with(&sql, extra);
        assert_eq!(report["readiness"], "blocked_history_gaps", "{report}");
        assert_eq!(
            report["history_blockers"],
            json!(["postgres:public.orders (unsupported)"])
        );
    }
}

#[test]
fn a_fully_mapped_inventory_without_history_tables_is_ready() {
    let input = shopify_export(&[("order", "SOFT_DELETE"), ("product", "LIVE")]);
    for extra in [&[][..], ACCEPT] {
        let report = assess_with(&input, extra);
        assert_eq!(report["readiness"], "ready", "{report}");
        assert_eq!(report["accepted_history_loss"], false);
        assert_eq!(report["history_blockers"], json!([]));
        assert_eq!(
            report["conclusions"],
            json!({
                "inventory_completeness": "complete",
                "table_mapping_coverage": "complete",
                "historical_coverage": "not_required",
                "deletion_compatibility": "divergent",
                "transformation_compatibility": "compat_views_available",
                "cutover_readiness": "ready",
            })
        );
    }
}

#[test]
fn conclusions_stay_orthogonal_when_tables_are_missing_or_inventories_incomplete() {
    // Missing tables outrank the history gap in `readiness`; each conclusion still
    // answers only its own question.
    let report = assess_with(
        &shopify_export(&[
            ("order", "SOFT_DELETE"),
            ("payout", "SOFT_DELETE"),
            ("customer", "HISTORY"),
        ]),
        &[],
    );
    assert_eq!(report["readiness"], "blocked_missing_tables");
    let conclusions = &report["conclusions"];
    assert_eq!(conclusions["cutover_readiness"], "blocked_missing_tables");
    assert_eq!(conclusions["table_mapping_coverage"], "partial");
    assert_eq!(conclusions["historical_coverage"], "unsupported_blocked");
    assert_eq!(
        conclusions["transformation_compatibility"],
        "partial_compat_views"
    );

    let report = assess_with(
        &json!({"data": {"items": [{"service": "shopify"}]}}).to_string(),
        &[],
    );
    assert_eq!(report["readiness"], "blocked_incomplete_inventory");
    let conclusions = &report["conclusions"];
    assert_eq!(conclusions["inventory_completeness"], "incomplete");
    assert_eq!(conclusions["table_mapping_coverage"], "unsupported");
    assert_eq!(conclusions["historical_coverage"], "not_required");
    assert_eq!(conclusions["deletion_compatibility"], "not_applicable");
    assert_eq!(conclusions["transformation_compatibility"], "unknown");
    assert_eq!(
        conclusions["cutover_readiness"],
        "blocked_incomplete_inventory"
    );
}

#[test]
fn text_assessment_shows_the_split_conclusions_and_history_blockers() {
    let text = |extra: &[&str]| {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        fs::write(
            root.join("export"),
            stripe_export(&[
                ("subscription_history", "HISTORY"),
                ("charge", "SOFT_DELETE"),
            ]),
        )
        .unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
            .current_dir(&root)
            .env_clear()
            .args([
                "migrate", "--from", "fivetran", "--input", "export", "--assess", "--format",
                "text",
            ])
            .args(extra)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(0));
        String::from_utf8(output.stdout).unwrap()
    };
    let blocked = text(&[]);
    assert!(
        blocked.starts_with("Migration readiness (fivetran): blocked_history_gaps"),
        "{blocked}"
    );
    for line in [
        "  inventory completeness: complete",
        "  table mapping coverage: complete",
        "  historical coverage: prospective_only_blocked",
        "  deletion compatibility: divergent",
        "  transformation compatibility: compat_views_available",
        "downstream models still require execution",
        "  cutover readiness: blocked_history_gaps",
        "History blockers: stripe:stripe.subscription_history (prospective_only)",
        "rerun with --accept-prospective-history",
    ] {
        assert!(blocked.contains(line), "missing {line:?} in {blocked}");
    }
    let accepted = text(ACCEPT);
    assert!(
        accepted.starts_with("Migration readiness (fivetran): ready"),
        "{accepted}"
    );
    assert!(
        accepted.contains("  historical coverage: prospective_only_accepted"),
        "{accepted}"
    );
    assert!(
        accepted.contains("Accepted history loss: yes"),
        "{accepted}"
    );
    assert!(accepted.contains("History blockers: -"), "{accepted}");
}

#[test]
fn an_adapter_history_table_is_never_ready_even_when_its_name_cannot_be_mapped() {
    for table in ["site_report", "Free text"] {
        let input = json!({"data": {"items": [{"service": "search_console", "schemas": {
            "gsc": {"tables": {table: {"sync_mode": "HISTORY"}}}}}]}})
        .to_string();
        for extra in [&[][..], ACCEPT] {
            let report = assess_with(&input, extra);
            assert_eq!(report["readiness"], "blocked_history_gaps", "{report}");
            assert_eq!(
                report["conclusions"]["historical_coverage"],
                "unsupported_blocked"
            );
            assert_eq!(
                report["conclusions"]["cutover_readiness"],
                "blocked_history_gaps"
            );
        }
    }
}

// ---------------------------------------------------------------------------------------
// Wave 8B R2: honest transformation conclusions; conflicting inventory locations.

#[test]
fn transformation_compatibility_never_claims_models_were_verified() {
    // Every mapped table has a compatibility view, but no model ever ran.
    let report = assess_with(
        &shopify_export(&[("order", "SOFT_DELETE"), ("product", "LIVE")]),
        &[],
    );
    let conclusion = &report["conclusions"]["transformation_compatibility"];
    assert_eq!(conclusion, "compat_views_available", "{report}");
    assert_ne!(conclusion, "verified");
    // A mapped SQL table has no compatibility view at all.
    let sql = json!({"data": {"items": [{"service": "postgres", "schemas": {"public": {
        "tables": {"orders": {"sync_mode": "SOFT_DELETE"}}}}}]}})
    .to_string();
    let report = assess_with(&sql, &[]);
    assert_eq!(
        report["conclusions"]["transformation_compatibility"], "none",
        "{report}"
    );
}

/// A Stripe export declaring `subscription_history` in two recognized inventory
/// locations, `/schemas` with `first` and `/schema_config/schemas` with `second`.
fn conflicting_export(first: &str, second: &str) -> String {
    let schema = |mode: &str| {
        json!({"stripe": {"enabled": true, "tables": {
            "subscription_history": {"enabled": true, "sync_mode": mode},
            "charge": {"enabled": true, "sync_mode": "SOFT_DELETE"},
        }}})
    };
    json!({"data": {"items": [{"service": "stripe", "schema": "stripe",
        "schemas": schema(first), "schema_config": {"schemas": schema(second)}}]}})
    .to_string()
}

#[test]
fn conflicting_sync_modes_across_inventory_locations_block_and_keep_history() {
    let gap = "stripe:sync_mode_conflict:stripe.subscription_history(history|soft_delete)";
    for (first, second) in [("SOFT_DELETE", "HISTORY"), ("HISTORY", "SOFT_DELETE")] {
        for extra in [&[][..], ACCEPT] {
            let report = assess_with(&conflicting_export(first, second), extra);
            let context = format!("{first} then {second} {extra:?}: {report}");
            assert_eq!(
                report["inventory_gaps"],
                json!(["stripe:inventory_conflicting", gap]),
                "{context}"
            );
            assert_eq!(
                report["conclusions"]["inventory_completeness"], "incomplete",
                "{context}"
            );
            assert_eq!(
                report["readiness"], "blocked_incomplete_inventory",
                "{context}"
            );
            assert_eq!(
                report["conclusions"]["cutover_readiness"], "blocked_incomplete_inventory",
                "{context}"
            );
            let shop = &report["connectors"][0];
            assert_eq!(shop["inventory"]["status"], "conflicting", "{context}");
            // The history requirement survives whichever location came first.
            assert_eq!(
                shop["table_status"]["stripe.subscription_history"]["fivetran_sync_mode"],
                "history",
                "{context}"
            );
            assert_eq!(report["summary"]["history_mode_tables"], 1, "{context}");
            assert_eq!(report["summary"]["history_mode_gaps"], 1, "{context}");
            assert_eq!(shop["fivetran_sync_modes"]["history"], 1, "{context}");
            assert_eq!(shop["fivetran_sync_modes"]["soft_delete"], 1, "{context}");
            if extra.is_empty() {
                assert_eq!(
                    report["history_blockers"],
                    json!(["stripe:stripe.subscription_history (prospective_only)"]),
                    "{context}"
                );
                assert_eq!(
                    report["conclusions"]["historical_coverage"], "prospective_only_blocked",
                    "{context}"
                );
            } else {
                assert_eq!(
                    report["conclusions"]["historical_coverage"], "prospective_only_accepted",
                    "{context}"
                );
                assert_eq!(report["accepted_history_loss"], true, "{context}");
            }
        }
    }
    // Agreeing locations are not a conflict.
    let report = assess_with(&conflicting_export("HISTORY", "HISTORY"), ACCEPT);
    assert_eq!(report["inventory_gaps"], json!([]), "{report}");
    assert_eq!(report["readiness"], "ready", "{report}");
}

#[test]
fn assessment_schedule_matches_the_fivetran_runbook_word_for_word() {
    let schedule = "Dual-run for 7 days. Days 1 and 2 connect and backfill. \
        Days 3 through 6 run four consecutive daily shadow-diff parity gates. Day 7 is cutover.";
    let runbook = fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/migrating-from-fivetran.md"),
    )
    .unwrap();
    assert!(runbook.contains(schedule), "runbook lost the schedule");
    let items = [json!({"service": "shopify"})];
    let report = assess("export", &json!({"data": {"items": items}}).to_string());
    let steps = report["cutover_checklist"].as_array().unwrap();
    let dual_run = steps
        .iter()
        .filter_map(Value::as_str)
        .find(|s| s.starts_with("Dual-run"))
        .unwrap();
    assert!(dual_run.starts_with(schedule), "{dual_run}");
    let joined = report["cutover_checklist"].to_string();
    assert!(joined.contains("four consecutive daily shadow-diff ready_to_cutover"));
    assert!(!joined.contains("3 consecutive days"), "{joined}");
    assert!(!joined.contains("at least 7 days"), "{joined}");
}
