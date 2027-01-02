//! Scaffold a disabled project and render migration reports.
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use archway_data_core::atomic_write_0600;
use archway_data_manifest::{Provider, canonical_connector_scope, load_manifest};
use archway_data_ops::NativeSpec;
use archway_data_rest::{AuthSpec, RestSourceSpec, SOURCE_SCHEMA, env_example, project_pack};
use serde_json::{Value, json};

use super::{Args, INVALID, IO_ERROR, MANIFEST, Result, Source, directory, install};

// Use synthetic account settings. The manifest validator enforces canonical
// pipeline and dataset names even on disabled package connectors.
fn package(connector: &mut Value, provider: Provider, name: &str) -> Result<()> {
    let env = match provider {
        Provider::SearchConsole => &["GSC_ACCESS_TOKEN"][..],
        Provider::BigQueryExport => &["BIGQUERY_EXPORT_ACCESS_TOKEN"][..],
        _ => provider.required_env(),
    };
    let (pipeline, dataset) =
        canonical_connector_scope(provider.as_str(), "store", name, None).map_err(|_| INVALID)?;
    connector["kind"] = json!("archway_package");
    connector["consumer_id"] = json!("store");
    connector["account_id"] = json!(name);
    connector["pipeline_name"] = json!(pipeline);
    if let Some(dataset) = dataset {
        connector["dataset_name"] = json!(dataset);
    }
    connector["required_env"] = json!(env);
    connector["incremental"] = match provider {
        Provider::Gorgias => json!({"base_url":"https://example.gorgias.com/"}),
        Provider::Judgeme => json!({"shop_domain":"example.myshopify.com"}),
        Provider::SearchConsole => json!({"site_urls":["sc-domain:example.com"]}),
        Provider::BigQueryExport => {
            json!({"source_project":"example-project","source_dataset":"analytics","tables":["events"]})
        }
        _ => json!({}),
    };
    Ok(())
}

// Keep duplicate connections independent, including tenant settings and optional headers.
fn scope_env(spec: &mut RestSourceSpec, provider: &str) {
    let prefix = format!("{}_", provider.to_ascii_uppercase());
    let target = spec.name.to_ascii_uppercase();
    let rename = |key: &mut String| {
        *key = format!("{target}_{}", key.strip_prefix(&prefix).unwrap_or(key));
    };
    for var in spec.vars.values_mut() {
        rename(&mut var.env);
    }
    if let AuthSpec::OAuth2RefreshToken {
        refresh_token_env, ..
    } = &mut spec.auth
    {
        rename(refresh_token_env);
    }
    match &mut spec.auth {
        AuthSpec::None => {}
        AuthSpec::Bearer { env } | AuthSpec::ApiKeyHeader { env, .. } => rename(env),
        AuthSpec::Basic {
            username_env: env,
            password_env: other,
        }
        | AuthSpec::BearerWithHeader {
            env,
            header_env: other,
            ..
        } => {
            rename(env);
            rename(other);
        }
        AuthSpec::OAuth2ClientCredentials {
            client_id_env,
            client_secret_env,
            extra_headers,
            optional_extra_headers,
            ..
        }
        | AuthSpec::OAuth2RefreshToken {
            client_id_env,
            client_secret_env,
            extra_headers,
            optional_extra_headers,
            ..
        } => {
            rename(client_id_env);
            rename(client_secret_env);
            for key in extra_headers
                .values_mut()
                .chain(optional_extra_headers.values_mut())
            {
                rename(key);
            }
        }
    }
}

fn write_json(path: &Path, value: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec_pretty(value).map_err(|_| INVALID)?;
    bytes.push(b'\n');
    atomic_write_0600(path, &bytes).map_err(|_| IO_ERROR)
}

pub(super) fn generate(
    args: &Args,
    sources: &[Source],
    scrubbed: usize,
    root: &Path,
    dir: &Path,
) -> Result<Value> {
    let mut files = Vec::new();
    let mut connectors = Vec::new();
    let mut migrated = Vec::new();
    let mut counts = BTreeMap::new();
    let mut followups = vec![
        "Review the store ID, UTC timezone and hourly schedules. Set the listed environment variables before enabling connectors.".to_owned(),
    ];
    let mut packages = 0;
    let mut stubs = 0;
    for (i, source) in sources.iter().copied().enumerate() {
        let provider = source.provider();
        let n = counts.entry(provider).or_insert(0);
        *n += 1;
        let name = if *n == 1 {
            provider.to_owned()
        } else {
            format!("{provider}_{n}")
        };
        let mut connector = json!({
            "name":name, "enabled":false, "provider":provider,
            "database_filename":format!("{name}_raw.duckdb"),
            "dataset_name":format!("src_{name}"),"schedule":{"interval_seconds":3600}
        });
        match source {
            Source::Package(p) => {
                packages += 1;
                package(&mut connector, p, &name)?;
                followups.push(format!(
                    "{name} requires an external Python runtime or a custom dlt_source."
                ));
            }
            Source::Rest(pack) => {
                let mut project = project_pack(pack, &name).map_err(|_| INVALID)?;
                if name != pack {
                    scope_env(&mut project.spec, pack);
                }
                let folder = format!("sources/{name}");
                directory(&dir.join(&folder))?;
                for (file, contents) in project.files {
                    let path = format!("{folder}/{file}");
                    atomic_write_0600(&dir.join(&path), contents.as_bytes())
                        .map_err(|_| IO_ERROR)?;
                    files.push(path);
                }
                let path = format!("{folder}/source.rest.json");
                connector["kind"] = json!("rest_source");
                connector["spec_path"] = json!(path);
                connector["required_env"] = json!(project.spec.required_env_names());
                write_json(&dir.join(&path), &json!(project.spec))?;
                followups.push(format!(
                    "Check the region, streams and path placeholders in {path}."
                ));
                files.push(path);
            }
            Source::Sql(engine) => {
                let path = format!("sources/{name}.sql.json");
                let dsn = format!("{}_READONLY_DSN", name.to_ascii_uppercase());
                let spec = json!({
                    "schema":"archway.sql-source/1","name":name,
                    "engine": if engine == "mariadb" {"mysql"} else {engine},
                    "dsn_env":dsn,"require_readonly":true,
                    "tables":[{"table":"items","primary_key":["id"],"write_disposition":"merge"}]
                });
                connector["kind"] = json!("sql_source");
                connector["spec_path"] = json!(path);
                connector["required_env"] = json!([dsn]);
                write_json(&dir.join(&path), &spec)?;
                followups.push(format!("Set tables, primary keys and cursors in {path}."));
                files.push(path);
            }
            Source::Stub => {
                stubs += 1;
                let path = format!("sources/{name}.rest.json");
                let key = format!("{}_ACCESS_TOKEN", name.to_ascii_uppercase());
                let spec = json!({
                    "schema":SOURCE_SCHEMA,"name":name,"base_url":"https://api.example.com",
                    "auth":{"type":"bearer","env":key},
                    "streams":[{"name":"items","path":"/items","records_path":"results",
                        "primary_key":["id"],"write_disposition":"merge"}]
                });
                connector["kind"] = json!("rest_source");
                connector["spec_path"] = json!(path);
                connector["required_env"] = json!([key]);
                write_json(&dir.join(&path), &spec)?;
                followups.push(format!(
                    "Replace the example URL, auth and streams in {path}."
                ));
                files.push(path);
            }
        }
        migrated.push(json!({
            "input_index":i, "name":name, "kind":connector["kind"],
            "provider":provider, "stub":matches!(source,Source::Stub)
        }));
        connectors.push(connector);
    }
    let mut manifest = json!({
        "schema":"archway.sync-manifest/2", "merchant_id":"store","store_timezone":"UTC",
        "work_root":root.join("work"), "state_root":root.join("state"), "receipt_dir":root.join("receipts"),
        "connectors":connectors
    });
    if packages > 0 {
        let python = [
            "/usr/bin/python3",
            "/usr/local/bin/python3",
            "/opt/homebrew/bin/python3",
        ]
        .into_iter()
        .find(|p| Path::new(p).is_file())
        .ok_or("packaged connectors require Python 3")?;
        manifest["default_venv_python"] = json!(python);
        followups.push("Set default_venv_python to the adapter environment. Review account IDs, canonical scopes and incremental settings for packaged connectors.".to_owned());
    }
    write_json(&dir.join(MANIFEST), &manifest)?;
    let validated = load_manifest(&dir.join(MANIFEST)).map_err(|_| INVALID)?;
    let mut all = BTreeSet::new();
    let mut required = BTreeSet::new();
    for connector in &validated.connectors {
        required.extend(connector.required_env.iter().cloned());
        if let Some(spec) = NativeSpec::load(connector).map_err(|_| INVALID)? {
            all.extend(spec.all_env_names().into_iter().map(str::to_owned));
        }
    }
    let readme = format!(
        "# Migrated project\n\nAll connectors start disabled. See `.env.example` for environment settings.\n\n- {}\n",
        followups.join("\n- ")
    );
    atomic_write_0600(&dir.join("README.md"), readme.as_bytes()).map_err(|_| IO_ERROR)?;
    atomic_write_0600(
        &dir.join(".env.example"),
        env_example(&all, &required).as_bytes(),
    )
    .map_err(|_| IO_ERROR)?;
    files.extend([
        "README.md".to_owned(),
        ".env.example".to_owned(),
        MANIFEST.to_owned(),
    ]);
    install(&args.input, root, dir, files)?;
    Ok(json!({
        "schema":"archway.migrate-report/1","source_platform":args.from,
        "migrated_connectors":migrated,"native_rust_count":sources.len()-packages-stubs,
        "dlt_adapter_count":packages,"stub_count":stubs,"scrubbed_secret_fields":scrubbed,
        "manual_followups":followups
    }))
}

/// Plain-text rendering of an assessment for operators.
pub(super) fn text(report: &Value) -> String {
    let s = |v: &Value| v.as_str().unwrap_or_default().to_owned();
    let n = |v: &Value| v.as_u64().unwrap_or(0);
    let list = |v: &Value| {
        let items: Vec<String> = v
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|x| x.as_str().map(str::to_owned))
            .collect();
        if items.is_empty() {
            "-".to_owned()
        } else {
            items.join(", ")
        }
    };
    let sum = &report["summary"];
    let mut out = vec![
        format!(
            "Migration readiness ({}): {}",
            s(&report["source_platform"]),
            s(&report["readiness"])
        ),
        format!(
            "Connectors: {} (native Rust {}, dlt adapter {}, unsupported {}, paused {})",
            n(&sum["connectors"]),
            n(&sum["native_rust"]),
            n(&sum["dlt_adapter"]),
            n(&sum["unsupported"]),
            n(&sum["paused"])
        ),
        format!(
            "Tables: {} enabled, {} excluded, {} in history mode",
            n(&sum["tables_enabled"]),
            n(&sum["tables_excluded"]),
            n(&sum["history_mode_tables"])
        ),
        format!(
            "Table mapping: {} supported, {} unsupported; blocking: {}",
            n(&sum["tables_supported"]),
            n(&sum["tables_unsupported"]),
            list(&report["blocking_gaps"])
        ),
        format!("Inventory gaps: {}", list(&report["inventory_gaps"])),
        format!("History blockers: {}", list(&report["history_blockers"])),
    ];
    if report["conclusions"]["historical_coverage"] == "prospective_only_blocked" {
        out.push("  An scd2 profile keeps row versions from cutover on only. To accept losing earlier versions, rerun with --accept-prospective-history.".to_owned());
    }
    if report["accepted_history_loss"] == true {
        out.push("Accepted history loss: yes (row versions start at cutover)".to_owned());
    }
    out.push("Conclusions:".to_owned());
    for (label, key) in [
        ("inventory completeness", "inventory_completeness"),
        ("table mapping coverage", "table_mapping_coverage"),
        ("historical coverage", "historical_coverage"),
        ("deletion compatibility", "deletion_compatibility"),
        (
            "transformation compatibility",
            "transformation_compatibility",
        ),
        ("cutover readiness", "cutover_readiness"),
    ] {
        out.push(format!("  {label}: {}", s(&report["conclusions"][key])));
    }
    if report["conclusions"]["transformation_compatibility"] != "unknown" {
        out.push("  (transformation compatibility checks compatibility views only; downstream models still require execution)".to_owned());
    }
    out.push(String::new());
    for c in report["connectors"].as_array().into_iter().flatten() {
        out.push(format!(
            "- {} [{} -> {}]{}",
            s(&c["name"]),
            s(&c["classification"]),
            s(&c["archway_kind"]),
            if c["paused"] == true { " (paused)" } else { "" }
        ));
        out.push(format!(
            "  enabled tables: {}",
            list(&c["tables"]["enabled"])
        ));
        out.push(format!(
            "  excluded tables: {}",
            list(&c["tables"]["excluded"])
        ));
        out.push(format!(
            "  unsupported tables: {}",
            list(&c["unsupported_tables"])
        ));
        out.push(format!("  inventory: {}", s(&c["inventory"]["status"])));
        out.push(format!("  deletes: {}", s(&c["deletion_semantics"])));
        out.push(format!(
            "  history: {}",
            s(&c["history_mode_recommendation"])
        ));
        if let Some(probe) = c["live_probe_recommendation"].as_str() {
            out.push(format!("  live probe: {probe}"));
        }
        if let Some(days) = c["recommended_backfill"]["chunk_days"].as_u64() {
            out.push(format!("  backfill: newest_first, {days}-day chunks"));
        }
    }
    out.push(String::new());
    out.push("Cutover checklist:".to_owned());
    for (i, step) in report["cutover_checklist"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        out.push(format!("{}. {}", i + 1, s(step)));
    }
    out.join("\n")
}
