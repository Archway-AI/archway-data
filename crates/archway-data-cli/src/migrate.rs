//! Convert an export to a project without carrying over any user-supplied text.
//! Only the selected templates and their positions survive inventory parsing.
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};

use archway_data_core::{atomic_write_0600, read_regular_file_bounded, refuse_symlink_components};
use archway_data_ledger::{LEDGER_FILENAME, SyncLedger};
use archway_data_manifest::{
    Provider, canonical_connector_scope, load_manifest, parse_strict_json,
};
use archway_data_ops::NativeSpec;
use archway_data_rest::{
    AuthSpec, RestSourceSpec, SOURCE_SCHEMA, builtin_pack_names, env_example, project_pack,
};
use serde_json::{Value, json};

type Result<T> = std::result::Result<T, &'static str>;
const MANIFEST: &str = "store-manifest.json";
const IO_ERROR: &str = "cannot write migration project";
const INVALID: &str = "generated project failed validation";
const MAX_BYTES: usize = 1024 * 1024;

#[derive(clap::Args)]
#[command(
    after_help = "Example: archway-data migrate --from fivetran --input sources.yml --output-dir ./project\n\nUse strict JSON or one YAML document with maps, lists and quoted or plain values. YAML anchors, aliases and tags are unsupported. Only connector types are imported. Review the generated specs and disabled connectors before syncing."
)]
pub struct Args {
    #[arg(long, value_parser = ["airbyte", "fivetran"])]
    from: String,
    /// Connection export, connector inventory or dbt sources.yml (up to 1 MiB, 1-64 sources).
    #[arg(long, alias = "input-file")]
    input: PathBuf,
    /// Project directory. Existing directories must be empty unless --force is used.
    #[arg(long)]
    output_dir: PathBuf,
    /// Replace generated files without removing unrelated files.
    #[arg(long)]
    force: bool,
}

#[derive(Clone, Copy)]
enum Source {
    Rest(&'static str),
    Sql(&'static str),
    Package(Provider),
    Stub,
}

impl Source {
    fn provider(self) -> &'static str {
        match self {
            Self::Rest(name) | Self::Sql(name) => name,
            Self::Package(provider) => provider.as_str(),
            Self::Stub => "custom_rest",
        }
    }

    fn identify(label: &str) -> Self {
        let label = label.split_once("->").map_or(label, |(source, _)| source);
        let normalized = label
            .trim()
            .to_ascii_lowercase()
            .replace([' ', '-', '.'], "_");
        let mut label = normalized.as_str();
        for prefix in ["airbyte/", "airbyte_", "fivetran_", "source_"] {
            label = label.strip_prefix(prefix).unwrap_or(label);
        }
        let label = label
            .split([':', '→'])
            .next()
            .unwrap_or_default()
            .trim_end_matches('_');
        let label = match label {
            "hub_spot" => "hubspot",
            "git_hub" => "github",
            "post_hog" => "posthog",
            "tiktok" | "tik_tok_ads" | "tiktok_marketing" => "tiktok_ads",
            "facebook_ads" | "facebook_marketing" | "facebook" => "meta_ads",
            "google_adwords" | "adwords" => "google_ads",
            "google_analytics_4" | "google_analytics" | "google_analytics_data_api" => "ga4",
            other => other,
        };
        if let Some(pack) = builtin_pack_names().find(|name| *name == label) {
            return Self::Rest(pack);
        }
        match label {
            "postgres" | "postgresql" | "postgre_sql" | "postgres_rds" => Self::Sql("postgres"),
            "mysql" | "my_sql" => Self::Sql("mysql"),
            "mariadb" | "maria_db" => Self::Sql("mariadb"),
            "google_search_console" => Self::Package(Provider::SearchConsole),
            "bigquery" | "google_bigquery" => Self::Package(Provider::BigQueryExport),
            "judge_me" => Self::Package(Provider::Judgeme),
            other => match Provider::parse(other) {
                Some(Provider::DltSource) | None => Self::Stub,
                Some(p) => Self::Package(p),
            },
        }
    }
}

fn scrub_fields(value: &mut Value) -> usize {
    match value {
        Value::Array(values) => values.iter_mut().map(scrub_fields).sum(),
        Value::Object(fields) => fields
            .iter_mut()
            .map(|(key, value)| {
                let nested = scrub_fields(value);
                let key = key.to_ascii_lowercase().replace(['_', '-', ' '], "");
                if [
                    "token",
                    "secret",
                    "password",
                    "passwd",
                    "apikey",
                    "privatekey",
                    "credential",
                    "authorization",
                    "accesskey",
                    "dsn",
                ]
                .iter()
                .any(|pattern| key.contains(pattern))
                {
                    *value = Value::Null;
                    nested + 1
                } else {
                    nested
                }
            })
            .sum(),
        _ => 0,
    }
}

fn source_id(item: &Value) -> Option<&str> {
    item.get("sourceId")
        .or_else(|| item.get("source_id"))?
        .as_str()
}

fn identify(item: &Value) -> Result<Source> {
    if let Some(label) = item.as_str().filter(|s| !s.trim().is_empty()) {
        return Ok(Source::identify(label));
    }
    let mut found = false;
    for path in [
        "/sourceDefinition/name",
        "/sourceDefinition/dockerRepository",
        "/sourceDefinition",
        "/source_definition",
        "/definition/name",
        "/definition",
        "/source_definition/name",
        "/sourceDefinitionName",
        "/source_definition_name",
        "/dockerRepository",
        "/docker_repository",
        "/service",
        "/sourceType",
        "/source_type",
        "/sourceConnector",
        "/source_connector",
        "/connectorType",
        "/connector_type",
        "/provider",
        "/sourceName",
        "/source_name",
        "/connector",
        "/connectorName",
        "/connector_name",
        "/type",
        "/name",
        "/schema",
    ] {
        if let Some(label) = item
            .pointer(path)
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            found = true;
            let source = Source::identify(label);
            if !matches!(source, Source::Stub) {
                return Ok(source);
            }
        }
    }
    if found || source_id(item).is_some() {
        Ok(Source::Stub)
    } else {
        Err("each inventory entry needs a source name or type")
    }
}

fn inventory(args: &Args) -> Result<(Vec<Source>, usize)> {
    let bytes = read_regular_file_bounded(&args.input, MAX_BYTES)
        .map_err(|_| "expected a regular export file of at most 1 MiB")?;
    let text = std::str::from_utf8(&bytes).map_err(|_| "expected UTF-8 export")?;
    let mut doc = if text.trim_start().starts_with(['[', '{']) {
        parse_strict_json(text).map_err(|_| "invalid inventory JSON")?
    } else {
        yaml::parse(text)?
    };
    let count = scrub_fields(&mut doc);
    let paths: &[&str] = match args.from.as_str() {
        "airbyte" => &[
            "/connections",
            "/connection",
            "/sources",
            "/connectors",
            "/data",
        ],
        _ => &[
            "/connectors",
            "/data/items",
            "/data/connectors",
            "/items",
            "/sources",
            "/data",
        ],
    };
    let entries = paths
        .iter()
        .find_map(|path| doc.pointer(path))
        .unwrap_or(&doc);
    let items = match entries {
        Value::Array(items) => items.as_slice(),
        Value::Object(_) => std::slice::from_ref(entries),
        _ => return Err("expected an inventory object or list"),
    };
    if !(1..=64).contains(&items.len()) {
        return Err("expected 1 to 64 connectors");
    }
    let mut sources = Vec::new();
    for item in items {
        let reference = source_id(item).and_then(|id| {
            doc.get("sources")?
                .as_array()?
                .iter()
                .find(|s| source_id(s) == Some(id))
        });
        let nested = item
            .get("source")
            .or(reference)
            .and_then(|s| identify(s).ok());
        sources.push(match nested {
            Some(Source::Stub) => identify(item).unwrap_or(Source::Stub),
            Some(template) => template,
            None => identify(item)?,
        });
    }
    Ok((sources, count))
}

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

fn safe_path(path: &Path) -> Result<()> {
    refuse_symlink_components(path).map_err(|_| "inaccessible path or symlink component")
}

fn directory(path: &Path) -> Result<()> {
    safe_path(path)?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .map_err(|_| IO_ERROR)
}

pub fn run(args: Args) -> Result<Value> {
    safe_path(&args.input)?;
    let (sources, scrubbed) = inventory(&args)?;
    directory(&args.output_dir)?;
    let root = args.output_dir.canonicalize().map_err(|_| IO_ERROR)?;
    if root.to_str().is_none() {
        return Err("the project directory must have a UTF-8 path");
    }
    if !args.force && fs::read_dir(&root).map_err(|_| IO_ERROR)?.next().is_some() {
        return Err("output directory is not empty. Use --force to replace generated files");
    }
    let stage = tempfile::tempdir_in(&root).map_err(|_| IO_ERROR)?;
    let dir = stage.path();
    directory(&dir.join("sources"))?;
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
    install(&args.input, &root, dir, files)?;
    Ok(json!({
        "schema":"archway.migrate-report/1","source_platform":args.from,
        "migrated_connectors":migrated,"native_rust_count":sources.len()-packages-stubs,
        "dlt_adapter_count":packages,"stub_count":stubs,"scrubbed_secret_fields":scrubbed,
        "manual_followups":followups
    }))
}

fn install(input: &Path, root: &Path, dir: &Path, files: Vec<String>) -> Result<()> {
    let input = input
        .canonicalize()
        .map_err(|_| "cannot resolve input file")?;
    for file in &files {
        let path = root.join(file);
        safe_path(&path)?;
        if path == input || (path.exists() && !path.is_file()) {
            return Err("output file conflicts with input or an existing directory");
        }
    }
    // Publish only a validated project, with the manifest last.
    for name in ["sources", "work", "state", "receipts"] {
        directory(&root.join(name))?;
    }
    let state = root.join("state");
    let ledger = state.join(LEDGER_FILENAME);
    safe_path(&ledger)?;
    if !ledger.try_exists().map_err(|_| IO_ERROR)? {
        for suffix in [
            "-wal",
            "-shm",
            "-journal",
            archway_data_core::LOCK_SIDECAR_SUFFIX,
        ] {
            let sidecar = state.join(format!("{LEDGER_FILENAME}{suffix}"));
            safe_path(&sidecar)?;
            if sidecar == input || sidecar.try_exists().map_err(|_| IO_ERROR)? {
                return Err("cannot initialize ledger over existing sidecars");
            }
        }
        SyncLedger::open(state).map_err(|_| IO_ERROR)?;
    }
    for file in files {
        let path = root.join(&file);
        directory(path.parent().ok_or(IO_ERROR)?)?;
        safe_path(&path)?;
        fs::rename(dir.join(file), path).map_err(|_| IO_ERROR)?;
    }
    Ok(())
}

// A single YAML document with block or single-line flow collections. Keep scalar
// text as text so e.g. a numeric identifier never loses leading zeroes.
mod yaml {
    use serde_json::{Map, Value};

    type Result<T> = std::result::Result<T, &'static str>;
    const INVALID: &str = "invalid or unsupported inventory YAML";
    const LIMIT: &str = "inventory YAML exceeds nesting or line limit";
    const MAX_DEPTH: usize = 32;

    #[derive(Clone, Copy)]
    struct Line<'a> {
        indent: usize,
        text: &'a str,
    }

    pub(super) fn parse(input: &str) -> Result<Value> {
        let mut lines = Vec::new();
        let mut started = false;
        let mut ended = false;
        let mut block_indent = None;
        for raw in input.lines() {
            let indent = raw.len() - raw.trim_start_matches(' ').len();
            // Never interpret a multiline description or private key as inventory.
            if block_indent.is_some_and(|n| indent > n || raw.trim().is_empty()) {
                continue;
            }
            block_indent = None;
            let (raw, _) = split(raw, '#')?;
            let text = raw.trim_matches(' ');
            if text.is_empty() {
                continue;
            }
            if ended || raw.chars().any(char::is_control) {
                return Err(INVALID);
            }
            if text == "---" && !started {
                started = true;
                continue;
            }
            started = true;
            if text == "..." {
                ended = true;
                continue;
            }
            if text == "---" {
                return Err(INVALID);
            }
            // Treat "- name: x" as a dash followed by an indented map.
            let mut line = if let Some(item) = text.strip_prefix("- ") {
                lines.push(Line { indent, text: "-" });
                let item = item.trim_start();
                Line {
                    indent: indent + text.len() - item.len(),
                    text: item,
                }
            } else {
                Line { indent, text }
            };
            if let (_, Some("|" | "|-" | "|+" | ">" | ">-" | ">+")) = split(line.text, ':')? {
                block_indent = Some(line.indent);
                line.text = line.text.trim_end_matches(['|', '>', '-', '+', ' ']);
            }
            lines.push(line);
            if lines.len() > 32_768 {
                return Err(LIMIT);
            }
        }
        let mut rest = lines.as_slice();
        let value = block(&mut rest, 0)?;
        if !rest.is_empty() {
            return Err(INVALID);
        }
        Ok(value)
    }

    fn block(lines: &mut &[Line<'_>], depth: usize) -> Result<Value> {
        if depth > MAX_DEPTH {
            return Err(LIMIT);
        }
        let Line { indent, text } = *lines.first().ok_or(INVALID)?;
        if text == "-" {
            let mut items = Vec::new();
            while lines
                .first()
                .is_some_and(|l| l.indent == indent && l.text == "-")
            {
                *lines = &lines[1..];
                if lines.first().is_none_or(|l| l.indent <= indent) {
                    return Err(INVALID);
                }
                items.push(block(lines, depth + 1)?);
            }
            return Ok(Value::Array(items));
        }
        let mut map = Map::new();
        while let Some(line) = lines
            .first()
            .filter(|l| l.indent == indent && l.text != "-")
        {
            let (key, tail) = split(line.text, ':')?;
            *lines = &lines[1..];
            let Some(tail) = tail else {
                if !map.is_empty() {
                    return Err(INVALID);
                }
                return inline(key, depth);
            };
            let value = if !tail.is_empty() {
                inline(tail, depth + 1)?
            } else if lines
                .first()
                .is_some_and(|l| l.indent > indent || (l.indent == indent && l.text == "-"))
            {
                block(lines, depth + 1)?
            } else {
                Value::Null
            };
            insert(&mut map, key, value)?;
        }
        Ok(Value::Object(map))
    }

    fn insert(map: &mut Map<String, Value>, key: &str, value: Value) -> Result<()> {
        let key = scalar(key)?;
        if key.is_empty() || key == "<<" || map.insert(key, value).is_some() {
            return Err(INVALID);
        }
        Ok(())
    }

    fn inline(text: &str, depth: usize) -> Result<Value> {
        if depth > MAX_DEPTH {
            return Err(LIMIT);
        }
        let object = text.starts_with('{');
        if !object && !text.starts_with('[') {
            return scalar(text).map(Value::String);
        }
        let mut rest = text[1..]
            .strip_suffix(if object { '}' } else { ']' })
            .ok_or(INVALID)?
            .trim();
        let mut fields = Map::new();
        let mut items = Vec::new();
        while !rest.is_empty() {
            let (item, more) = split(rest, ',')?;
            if object {
                let (key, tail) = split(item, ':')?;
                insert(&mut fields, key, inline(tail.ok_or(INVALID)?, depth + 1)?)?;
            } else {
                items.push(inline(item, depth + 1)?);
            }
            rest = more.unwrap_or_default();
        }
        Ok(if object {
            Value::Object(fields)
        } else {
            Value::Array(items)
        })
    }

    fn scalar(text: &str) -> Result<String> {
        if text.starts_with('"') {
            return serde_json::from_str(text).map_err(|_| INVALID);
        }
        if let Some(inner) = text.strip_prefix('\'') {
            let inner = inner.strip_suffix('\'').ok_or(INVALID)?;
            if inner.replace("''", "").contains('\'') {
                return Err(INVALID);
            }
            return Ok(inner.replace("''", "'"));
        }
        if text.is_empty()
            || text.starts_with(['&', '*', '!', '|', '>', '%', '?', '`', '@', '[', '{'])
            || text.contains(": ")
        {
            return Err(INVALID);
        }
        Ok(text.to_owned())
    }

    // Ignore delimiters inside quoted text and nested flow collections.
    fn split(text: &str, delim: char) -> Result<(&str, Option<&str>)> {
        let mut quote = None;
        let mut closing = Vec::new();
        let mut chars = text.char_indices().peekable();
        while let Some((i, ch)) = chars.next() {
            if let Some(q) = quote {
                if q == '"' && ch == '\\' {
                    chars.next().ok_or(INVALID)?;
                } else if ch == q {
                    if q == '\'' && chars.next_if(|(_, c)| *c == q).is_some() {
                        continue;
                    }
                    quote = None;
                }
                continue;
            }
            if ch == delim && closing.is_empty() {
                let before = &text[..i];
                let after = &text[i + 1..];
                if (ch != '#' || before.is_empty() || before.ends_with(' '))
                    && (ch != ':'
                        || after.is_empty()
                        || after.starts_with(' ')
                        || before.ends_with(['"', '\'']))
                {
                    return Ok((before.trim_end_matches(' '), Some(after.trim())));
                }
            }
            match ch {
                '"' | '\'' if i == 0 || text[..i].ends_with([' ', ',', '[', '{', ':']) => {
                    quote = Some(ch)
                }
                '[' => closing.push(']'),
                '{' => closing.push('}'),
                ']' | '}' if closing.pop() != Some(ch) => return Err(INVALID),
                _ => {}
            }
            if closing.len() > MAX_DEPTH {
                return Err(LIMIT);
            }
        }
        if quote.is_some() || !closing.is_empty() {
            return Err(INVALID);
        }
        Ok((text.trim_end_matches(' '), None))
    }

    #[cfg(test)]
    mod tests {
        use super::parse;
        use serde_json::json;

        #[test]
        fn nested_sources_with_indented_and_indentless_lists() {
            let input = r#"---
version: 2
sources:
- name: 'a''b # c' # ignored
  tables:
    - name: "items: one"
- name: github
  config: {tags: [a, "b, c"], api_key: sample#value}
next: []
...
"#;
            assert_eq!(
                parse(input).unwrap(),
                json!({
                    "version":"2", "sources":[
                        {"name":"a'b # c","tables":[{"name":"items: one"}]},
                        {"name":"github","config":{"tags":["a", "b, c"],"api_key":"sample#value"}}
                    ], "next":[]
                })
            );
        }

        #[test]
        fn rejects_ambiguous_or_excessive_yaml() {
            for text in [
                "a: b\n'a': c",
                "a: {b: c, b: d}",
                "a: &item b",
                "a: [*item]",
                "a: !tag b",
                "a: b\n---\na: c",
                "a: b\n  c: d",
                "a: 'broken",
                "a: [b}",
                "a:\n\t- b",
                "a: {b: [c}",
                "a: b\n...\nc: d",
            ] {
                assert!(parse(text).is_err(), "{text}");
            }
            assert!(parse(&format!("a: {}{}", "[".repeat(40), "]".repeat(40))).is_err());
            assert!(parse(&"- name: test\n".repeat(20_000)).is_err());
        }
    }
}
