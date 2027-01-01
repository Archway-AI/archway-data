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
    after_help = "Example: archway-data migrate --from fivetran --input sources.yml --output-dir ./project\n         archway-data migrate --from fivetran --input connectors.json --assess --format text\n\nUse strict JSON or one YAML document with maps, lists and quoted or plain values. YAML anchors, aliases and tags are unsupported. Only connector types are imported. Review the generated specs and disabled connectors before syncing."
)]
pub struct Args {
    #[arg(long, value_parser = ["airbyte", "fivetran"])]
    from: String,
    /// Connection export, connector inventory or dbt sources.yml (up to 1 MiB, 1-64 sources).
    #[arg(long, alias = "input-file")]
    input: PathBuf,
    /// Project directory. Existing directories must be empty unless --force is used.
    #[arg(long, required_unless_present = "assess")]
    output_dir: Option<PathBuf>,
    /// Replace generated files without removing unrelated files.
    #[arg(long)]
    force: bool,
    /// Print a read-only migration readiness assessment and write no files.
    #[arg(long, conflicts_with_all = ["output_dir", "force"])]
    assess: bool,
    /// Assessment output format.
    #[arg(long, value_parser = ["json", "text"], default_value = "json", requires = "assess")]
    format: String,
    /// Accept that history-mode tables with an scd2 profile keep row versions only from
    /// cutover on (earlier versions are not migrated). Tables without one stay blocked.
    #[arg(long, requires = "assess")]
    accept_prospective_history: bool,
}

impl Args {
    /// Whether the report should be printed as plain text.
    pub fn text(&self) -> bool {
        self.format == "text"
    }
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
    let (doc, count) = document(args)?;
    let sources = entries(&doc, &args.from)?
        .iter()
        .map(|item| classify(&doc, item))
        .collect::<Result<_>>()?;
    Ok((sources, count))
}

/// The export with every secret-like field nulled, and how many fields were nulled.
fn document(args: &Args) -> Result<(Value, usize)> {
    let bytes = read_regular_file_bounded(&args.input, MAX_BYTES)
        .map_err(|_| "expected a regular export file of at most 1 MiB")?;
    let text = std::str::from_utf8(&bytes).map_err(|_| "expected UTF-8 export")?;
    let mut doc = if text.trim_start().starts_with(['[', '{']) {
        parse_strict_json(text).map_err(|_| "invalid inventory JSON")?
    } else {
        yaml::parse(text)?
    };
    let count = scrub_fields(&mut doc);
    Ok((doc, count))
}

fn entries<'d>(doc: &'d Value, from: &str) -> Result<&'d [Value]> {
    let paths: &[&str] = match from {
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
        .unwrap_or(doc);
    let items = match entries {
        Value::Array(items) => items.as_slice(),
        Value::Object(_) => std::slice::from_ref(entries),
        _ => return Err("expected an inventory object or list"),
    };
    if !(1..=64).contains(&items.len()) {
        return Err("expected 1 to 64 connectors");
    }
    Ok(items)
}

fn classify(doc: &Value, item: &Value) -> Result<Source> {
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
    Ok(match nested {
        Some(Source::Stub) => identify(item).unwrap_or(Source::Stub),
        Some(template) => template,
        None => identify(item)?,
    })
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
    if args.assess {
        return assess::report(&args);
    }
    let (sources, scrubbed) = inventory(&args)?;
    let output_dir = args
        .output_dir
        .as_deref()
        .ok_or("--output-dir is required")?;
    directory(output_dir)?;
    let root = output_dir.canonicalize().map_err(|_| IO_ERROR)?;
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

/// A read-only readiness report for moving an export to archway-data. It reads only the
/// input file and reports identifier-shaped names; any other user text is counted, never
/// echoed.
mod assess {
    use std::collections::{BTreeMap, BTreeSet};

    use archway_data_rest::{
        HttpMethod, PackCompatibility, ProjectPack, RestSourceSpec, RestStreamSpec,
        SOURCE_SCHEMA_V2, WriteDisposition, pack_table_mapping, project_pack,
    };
    use serde_json::{Value, json};

    use super::{Args, Result, Source, classify, document, entries};

    const SCHEMA: &str = "archway.migration-assessment/1";

    /// Keep source-defined names such as `order_line`; count anything else.
    fn identifier(text: &str) -> Option<&str> {
        let first = text.chars().next()?;
        (text.len() <= 64
            && (first.is_ascii_alphabetic() || first == '_')
            && text.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        .then_some(text)
    }

    /// Which upstream table inventories an entry carried and whether each parsed cleanly.
    /// Presence and parse completeness are tracked apart from enabled-table counts, so a
    /// missing or unreadable inventory can never pass as a verified empty selection.
    #[derive(Default)]
    struct Inventory {
        /// Recognized inventory locations present on the entry, well-formed or not.
        sources: usize,
        /// Table or stream entries read from those locations.
        entries: usize,
        /// Locations or entries of the wrong shape. Any makes the inventory incomplete.
        malformed: usize,
    }

    #[derive(Default)]
    struct Tables {
        /// `schema.table` (or `table` without a schema), so equal names never collapse.
        enabled: Vec<String>,
        excluded: Vec<String>,
        /// `(schema, table)` pairs; the same table name in two schemas is two tables.
        enabled_pairs: BTreeSet<(String, String)>,
        excluded_pairs: BTreeSet<(String, String)>,
        /// Sync-mode bucket of each enabled, named table.
        enabled_modes: BTreeMap<(String, String), &'static str>,
        /// Airbyte `syncMode[_destinationSyncMode]` of each enabled, named stream.
        source_modes: BTreeMap<(String, String), &'static str>,
        unnamed_enabled: usize,
        unnamed_excluded: usize,
        /// Safe positional labels (`schema.<unnamed:N>`) for enabled non-identifier names.
        unnamed_enabled_refs: Vec<String>,
        schemas_enabled: Vec<String>,
        schemas_excluded: Vec<String>,
        modes: BTreeMap<&'static str, usize>,
        /// Enabled tables that two recognized inventory locations declare with different
        /// sync modes, by qualified name. Any makes the inventory incomplete.
        conflicts: BTreeMap<String, BTreeSet<&'static str>>,
        inventory: Inventory,
    }

    /// How much a sync mode demands of the destination: history keeps every row version,
    /// soft delete keeps deleted rows, live keeps neither. A conflict keeps the highest.
    fn mode_rank(mode: &str) -> u8 {
        match mode {
            "history" => 2,
            "live" => 0,
            _ => 1,
        }
    }

    /// Fivetran `sync_mode` to its bucket.
    fn fivetran_mode(mode: Option<&str>) -> &'static str {
        match mode.map(str::to_ascii_uppercase).as_deref() {
            Some("HISTORY") => "history",
            Some("LIVE") => "live",
            _ => "soft_delete",
        }
    }

    /// Airbyte sync modes to a bucket and a fixed label. Airbyte has no history mode:
    /// overwrite drops rows the source stops returning (`live`); dedup and append keep them
    /// (`soft_delete`). Unknown text is never echoed.
    fn airbyte_mode(sync: Option<&str>, destination: Option<&str>) -> (&'static str, &'static str) {
        let norm = |s: Option<&str>| s.map(|s| s.trim().to_ascii_lowercase().replace('-', "_"));
        match (norm(sync).as_deref(), norm(destination).as_deref()) {
            (Some("full_refresh"), Some("overwrite")) | (Some("full_refresh_overwrite"), _) => {
                ("live", "full_refresh_overwrite")
            }
            (Some("full_refresh"), Some("overwrite_dedup")) => {
                ("live", "full_refresh_overwrite_dedup")
            }
            (Some("full_refresh"), Some("append")) | (Some("full_refresh_append"), _) => {
                ("soft_delete", "full_refresh_append")
            }
            (Some("incremental"), Some("append_dedup"))
            | (Some("incremental_deduped_history" | "incremental_append_dedup"), _) => {
                ("soft_delete", "incremental_append_dedup")
            }
            (Some("incremental"), Some("append")) | (Some("incremental_append"), _) => {
                ("soft_delete", "incremental_append")
            }
            (Some("full_refresh"), None) => ("live", "full_refresh"),
            (Some("incremental"), None) => ("soft_delete", "incremental"),
            _ => ("soft_delete", "unknown"),
        }
    }

    impl Tables {
        fn add(&mut self, schema: &str, name: &str, enabled: bool, mode: &'static str) {
            self.inventory.entries += 1;
            let qualified = match (schema, identifier(name)) {
                (_, None) => None,
                ("", Some(n)) => Some(n.to_owned()),
                (schema, Some(n)) => identifier(schema).map(|s| format!("{s}.{n}")),
            };
            match (qualified, enabled) {
                (Some(q), true) => {
                    let pair = (schema.to_owned(), name.to_owned());
                    if !self.enabled_pairs.insert(pair.clone()) {
                        // Declared again by another location. Equal modes agree; unequal
                        // ones are never resolved by declaration order: the inventory is
                        // conflicting, and the most demanding mode (history over soft
                        // delete over live) stays, so no requirement is suppressed.
                        let recorded = self.enabled_modes.get(&pair).copied().unwrap_or(mode);
                        if recorded != mode {
                            self.conflicts
                                .entry(q)
                                .or_default()
                                .extend([recorded, mode]);
                            if mode_rank(mode) > mode_rank(recorded) {
                                self.enabled_modes.insert(pair, mode);
                                if let Some(n) = self.modes.get_mut(recorded) {
                                    *n -= 1;
                                }
                                *self.modes.entry(mode).or_default() += 1;
                            }
                        }
                        return;
                    }
                    self.enabled.push(q);
                    self.enabled_modes.insert(pair, mode);
                }
                (Some(q), false) => {
                    if !self
                        .excluded_pairs
                        .insert((schema.to_owned(), name.to_owned()))
                    {
                        return;
                    }
                    self.excluded.push(q);
                }
                (None, true) => {
                    self.unnamed_enabled += 1;
                    let label = format!("<unnamed:{}>", self.unnamed_enabled);
                    self.unnamed_enabled_refs.push(match identifier(schema) {
                        Some(s) => format!("{s}.{label}"),
                        None => label,
                    });
                }
                (None, false) => self.unnamed_excluded += 1,
            }
            if !enabled {
                return;
            }
            *self.modes.entry(mode).or_default() += 1;
        }

        /// An absent `enabled` defaults to true; anything but a boolean, including an
        /// explicit null, is malformed.
        fn flag(&mut self, value: &Value, key: &str) -> Option<bool> {
            match value.get(key) {
                None => Some(true),
                Some(Value::Bool(b)) => Some(*b),
                Some(_) => {
                    self.inventory.malformed += 1;
                    None
                }
            }
        }

        // Fivetran schema config: {"schemas": {schema: {"enabled", "tables": {table: {...}}}}},
        // dbt sources.yml: {"tables": [{"name": table}]}, and Airbyte configured streams.
        // Every recognized location is read, so an empty map never hides a populated one.
        fn collect(item: &Value) -> Self {
            let mut out = Self::default();
            for path in ["/schemas", "/schema_config/schemas", "/config/schemas"] {
                let Some(found) = item.pointer(path) else {
                    continue;
                };
                out.inventory.sources += 1;
                let Some(schemas) = found.as_object() else {
                    out.inventory.malformed += 1;
                    continue;
                };
                for (schema, config) in schemas {
                    out.fivetran_schema(schema, config);
                }
            }
            if let Some(found) = item.get("tables") {
                out.inventory.sources += 1;
                match found.as_array() {
                    Some(tables) => {
                        for table in tables {
                            match table.get("name").and_then(Value::as_str) {
                                Some(name) => {
                                    if let Some(enabled) = out.flag(table, "enabled") {
                                        out.add("", name, enabled, "soft_delete");
                                    }
                                }
                                None => out.inventory.malformed += 1,
                            }
                        }
                    }
                    None => out.inventory.malformed += 1,
                }
            }
            for path in [
                "/configurations/streams",
                "/syncCatalog/streams",
                "/sync_catalog/streams",
                "/configured_catalog/streams",
                "/configuredCatalog/streams",
            ] {
                let Some(found) = item.pointer(path) else {
                    continue;
                };
                out.inventory.sources += 1;
                let Some(streams) = found.as_array() else {
                    out.inventory.malformed += 1;
                    continue;
                };
                for stream in streams {
                    out.airbyte_stream(stream);
                }
            }
            for list in [
                &mut out.enabled,
                &mut out.excluded,
                &mut out.schemas_enabled,
                &mut out.schemas_excluded,
            ] {
                list.sort();
                list.dedup();
            }
            out
        }

        fn fivetran_schema(&mut self, schema: &str, config: &Value) {
            if !config.is_object() {
                self.inventory.malformed += 1;
                return;
            }
            let Some(enabled) = self.flag(config, "enabled") else {
                return;
            };
            if let Some(name) = identifier(schema) {
                if enabled {
                    self.schemas_enabled.push(name.to_owned());
                } else {
                    self.schemas_excluded.push(name.to_owned());
                }
            }
            let tables = match config.get("tables") {
                None | Some(Value::Null) => return,
                Some(Value::Object(tables)) => tables,
                Some(_) => {
                    self.inventory.malformed += 1;
                    return;
                }
            };
            for (table, spec) in tables {
                if !spec.is_object() {
                    self.inventory.malformed += 1;
                    continue;
                }
                let Some(table_enabled) = self.flag(spec, "enabled") else {
                    continue;
                };
                let mode = match spec.get("sync_mode") {
                    None => fivetran_mode(None),
                    Some(Value::String(mode)) => fivetran_mode(Some(mode)),
                    Some(_) => {
                        self.inventory.malformed += 1;
                        continue;
                    }
                };
                self.add(schema, table, enabled && table_enabled, mode);
            }
        }

        // {"stream": {"name", "namespace"}, "config": {"selected", "syncMode", ...}} or the
        // flat public-API and protocol shapes.
        fn airbyte_stream(&mut self, entry: &Value) {
            fn text(value: Option<&Value>) -> Option<&str> {
                value.and_then(Value::as_str)
            }
            let pick = |keys: &[&str]| {
                keys.iter()
                    .find_map(|k| entry.pointer(k).filter(|v| !v.is_null()))
            };
            let name = text(pick(&["/stream/name", "/name"]));
            let namespace = pick(&["/stream/namespace", "/namespace"]);
            let (Some(name), true) = (name, namespace.is_none_or(Value::is_string)) else {
                self.inventory.malformed += 1;
                return;
            };
            // Every present spelling must have the expected type. An explicit null is
            // malformed, never a default.
            let typed = |keys: &[&str], ok: fn(&Value) -> bool| {
                let mut found = None;
                for value in keys.iter().filter_map(|k| entry.pointer(k)) {
                    if !ok(value) {
                        return Err(());
                    }
                    found.get_or_insert(value);
                }
                Ok(found)
            };
            let (Ok(selected), Ok(sync), Ok(destination)) = (
                typed(&["/config/selected", "/selected"], Value::is_boolean),
                typed(
                    &["/config/syncMode", "/syncMode", "/sync_mode"],
                    Value::is_string,
                ),
                typed(
                    &[
                        "/config/destinationSyncMode",
                        "/destinationSyncMode",
                        "/destination_sync_mode",
                    ],
                    Value::is_string,
                ),
            ) else {
                self.inventory.malformed += 1;
                return;
            };
            let selected = selected.and_then(Value::as_bool).unwrap_or(true);
            let (sync, destination) = (text(sync), text(destination));
            let (bucket, label) = airbyte_mode(sync, destination);
            let schema = text(namespace).unwrap_or_default();
            self.add(schema, name, selected, bucket);
            if selected {
                self.source_modes
                    .insert((schema.to_owned(), name.to_owned()), label);
            }
        }

        /// `missing`, `empty`, `malformed` and `conflicting` (one table declared with two
        /// sync modes) are incomplete. A well-formed inventory that disables every table is
        /// `verified_no_enabled_tables`.
        fn inventory_status(&self) -> &'static str {
            let inv = &self.inventory;
            if inv.sources == 0 {
                "missing"
            } else if inv.malformed > 0 {
                "malformed"
            } else if !self.conflicts.is_empty() {
                "conflicting"
            } else if inv.entries == 0 {
                "empty"
            } else if self.enabled_count() == 0 {
                "verified_no_enabled_tables"
            } else {
                "verified"
            }
        }

        fn inventory_complete(&self) -> bool {
            self.inventory_status().starts_with("verified")
        }

        fn enabled_count(&self) -> usize {
            self.enabled_pairs.len() + self.unnamed_enabled
        }

        fn excluded_count(&self) -> usize {
            self.excluded_pairs.len() + self.unnamed_excluded
        }
    }

    fn deletion_semantics(source: Source) -> &'static str {
        match source {
            Source::Rest("shopify" | "shopify_bulk") => {
                "Orders and products merge by id. Deleted products and cancelled orders stay as rows; Fivetran's _fivetran_deleted flag has no equivalent, so filter parity queries on status instead."
            }
            Source::Rest("stripe") => {
                "Stripe objects merge by id. Stripe deletes few objects, and deleted customers stay in raw tables until a full re-sync; compare on _fivetran_deleted = false."
            }
            Source::Rest(_) => {
                "Streams merge by primary key. Rows deleted at the source stay until a full re-sync, where Fivetran soft-deletes them with _fivetran_deleted. Compare parity on _fivetran_deleted = false."
            }
            Source::Sql("postgres") => {
                "PostgreSQL snapshots merge by key and retain keys absent from the snapshot, so hard deletes are not removed. Logical-replication CDC propagates hard deletes; use CDC where Fivetran used soft deletes."
            }
            Source::Sql(_) => {
                "MySQL snapshots merge by key and retain keys absent from the snapshot, so hard deletes are not removed and are not soft-deleted either."
            }
            Source::Package(_) => {
                "The dlt adapter decides delete handling per resource. Verify it against _fivetran_deleted before cutover."
            }
            Source::Stub => {
                "No native connector. Define primary keys and a delete strategy in a custom rest_source or dlt_source."
            }
        }
    }

    /// The connector's built-in native pack, if it has one.
    fn native_pack(source: Source) -> Option<ProjectPack> {
        match source {
            Source::Rest(provider) => project_pack(provider, "assess_probe").ok(),
            _ => None,
        }
    }

    const SCD2_INITIALIZATION: &str = "Switching an already-populated merge table to scd2 leaves its existing rows with NULL history metadata, so unchanged rows drop out of active-row views: backfill that metadata, or load scd2 streams into a fresh table (or re-sync) instead.";

    /// Only the streams in `history_mode_gaps` that accept scd2 may take it. Report-window
    /// and replace-by-parent streams require merge, and embedded child tables follow their
    /// parent stream.
    const CAPABILITY: &str = "Follow each table's history_mode_gaps remedy: report-window and replace-by-parent streams require merge, and embedded child tables follow their parent stream.";

    fn history(source: Source, tables: &Tables, map: &TableMap) -> String {
        let n = tables.modes.get("history").copied().unwrap_or(0);
        let pack = native_pack(source);
        let v2 = pack.is_some_and(|p| p.spec.schema == SOURCE_SCHEMA_V2);
        // Every mapped history table lives on a stream that cannot take scd2.
        let blocked = !map.history_gaps.is_empty() && map.scd2_streams.is_empty();
        match (n, source) {
            (0, _) => "No Fivetran history-mode tables. Merge disposition matches.".to_owned(),
            (_, Source::Rest(_)) if v2 && blocked => format!(
                "{n} history-mode table(s): none of the matching Archway streams accepts write_disposition \"scd2\". {CAPABILITY} Snapshot those tables or keep Fivetran for their history."
            ),
            (_, Source::Rest(_)) if v2 && !backfill(source).is_null() => {
                format!(
                    "{n} history-mode table(s): chunked backfill supports only merge and insert_only, so backfill first and set write_disposition \"scd2\" on the matching streams only after the backfill completes. {CAPABILITY} Row versions start from that point. {SCD2_INITIALIZATION}"
                )
            }
            (_, Source::Rest(_)) if v2 => {
                format!(
                    "{n} history-mode table(s): set write_disposition \"scd2\" on the matching streams. {CAPABILITY} This pack has no incremental root stream and so no chunked backfill, so row versions start from the first sync with scd2 enabled. {SCD2_INITIALIZATION}"
                )
            }
            (_, Source::Rest(_)) => format!(
                "{n} history-mode table(s): this connector's native pack uses archway.rest-source/1, which rejects write_disposition \"scd2\". Port the source to archway.rest-source/2 before enabling scd2, snapshot the raw tables, or keep Fivetran for those tables. {SCD2_INITIALIZATION}"
            ),
            _ => format!(
                "{n} history-mode table(s): this connector has no native SCD2 mode. Snapshot the raw tables or keep Fivetran for those tables."
            ),
        }
    }

    const STRICT: &str = "connect --live-probe --require-readonly";
    const SCOPES: &str = "connect --live-probe (without --require-readonly because the source uses POST), then confirm the credential has only read-only scopes in the provider's admin console";

    fn rest_probe(spec: &RestSourceSpec) -> &'static str {
        if spec.probe.is_none() && spec.streams.iter().any(|s| s.async_job.is_some()) {
            return "connect --live-probe refuses this source with async_job_probe_unsafe. Add an explicit probe to the spec to avoid starting an export job. Confirm read-only scopes in the provider's admin console.";
        }
        let effective = |s: &RestStreamSpec| {
            s.async_job
                .as_ref()
                .map_or(s.method, |job| job.submit_method)
        };
        let get_only = spec
            .probe
            .as_ref()
            .is_none_or(|probe| probe.method == HttpMethod::Get)
            && spec.streams.iter().all(|s| effective(s) == HttpMethod::Get);
        if get_only { STRICT } else { SCOPES }
    }

    fn live_probe(source: Source) -> Value {
        match source {
            Source::Sql(_) => json!(STRICT),
            Source::Rest(_) => {
                json!(native_pack(source).map_or(SCOPES, |pack| rest_probe(&pack.spec)))
            }
            Source::Package(_) => json!(
                "connect --live-probe, then confirm the credential has only read-only scopes in the provider's admin console"
            ),
            Source::Stub => Value::Null,
        }
    }

    /// Chunked backfill windows root streams by their incremental cursor, so a provider whose
    /// built-in pack has no incremental root stream gets no recommendation.
    fn backfill(source: Source) -> Value {
        let has_incremental_root = native_pack(source).is_some_and(|p| {
            p.spec
                .streams
                .iter()
                .any(|s| s.parent_stream.is_none() && s.incremental.is_some())
        });
        let (Source::Rest(provider), true) = (source, has_incremental_root) else {
            return Value::Null;
        };
        let chunk_days = match provider {
            "shopify" | "stripe" | "klaviyo" | "recharge" => 14,
            _ => 30,
        };
        json!({
            "enabled": true, "order": "newest_first", "chunk_days": chunk_days,
            "start_date": "<first day of the Fivetran historical sync>",
        })
    }

    const BACKFILL_NOTE: &str = "Windows that hit a page, record or parent cap bisect automatically down to one day, and each half starts with a fresh budget. A child stream's page and record caps are one budget shared by every parent in the window, so a one-day window that still truncates needs higher caps. Use merge or insert_only dispositions while backfill is enabled.";

    /// `history_mode_gaps[].coverage`: an scd2 profile keeps row versions from cutover on,
    /// but versions Fivetran already holds are not migrated.
    const PROSPECTIVE_ONLY: &str = "prospective_only";
    /// `history_mode_gaps[].coverage`: nothing generated keeps row versions for the table.
    const UNSUPPORTED_HISTORY: &str = "unsupported";

    /// Per-table status of every enabled upstream table against the native pack.
    #[derive(Default)]
    struct TableMap {
        supported: Vec<String>,
        unsupported: Vec<String>,
        history_gaps: Vec<Value>,
        /// `(table, coverage)` of every history gap, in `history_gaps` order.
        history_coverage: Vec<(String, &'static str)>,
        /// Streams a history gap's remedy puts on scd2 (directly or through the profile).
        scd2_streams: BTreeSet<String>,
        /// History-mode tables whose Archway table already keeps row versions (scd2).
        history_preserved: usize,
        /// Enabled tables the Python adapter maps.
        adapter_defined: usize,
        /// Enabled tables with a DuckDB-verified compatibility view.
        compat_views: usize,
        /// Enabled tables whose deletes do not behave as they did upstream.
        deletion_divergent: usize,
        deletion_gaps: Vec<Value>,
        statuses: BTreeMap<String, Value>,
    }

    /// The history remedy for a stream, from what the stream can actually do, and the
    /// stream the remedy switches to scd2, if any.
    fn stream_remedy(
        stream: &RestStreamSpec,
        pack: Option<&PackCompatibility>,
    ) -> (String, Option<String>) {
        let name = &stream.name;
        if stream.replace_window.is_some() {
            return (
                format!(
                    "{name} replaces a trailing report window and requires write_disposition \"merge\", so it cannot keep row versions. Keep merge (restated days are replaced, older days stay), snapshot the table, or keep Fivetran for its history."
                ),
                None,
            );
        }
        if stream.replace_by_parent {
            return (
                format!(
                    "{name} replaces the rows of each refreshed parent and requires write_disposition \"merge\", so it cannot keep row versions. Snapshot the table or keep Fivetran for its history."
                ),
                None,
            );
        }
        let profile = pack
            .and_then(|p| p.table(name))
            .is_some_and(|t| t.history_mode == "scd2_available");
        let remedy = if profile {
            format!(
                "Generate the pack with the scd2_history profile, which sets write_disposition \"scd2\" on {name}."
            )
        } else {
            format!(
                "No history profile covers {name}. Set write_disposition \"scd2\" on that stream before cutover, or keep Fivetran for this table."
            )
        };
        (remedy, Some(name.clone()))
    }

    /// The history remedy for an Archway table. Raw v1 packs reject scd2, and an embedded
    /// child table has no disposition of its own.
    fn history_remedy(
        spec: Option<&RestSourceSpec>,
        pack: Option<&PackCompatibility>,
        table: &str,
    ) -> (String, Option<String>) {
        let Some(spec) = spec else {
            return (
                format!(
                    "No native pack defines {table}. Snapshot the raw table or keep Fivetran for its history."
                ),
                None,
            );
        };
        if spec.schema != SOURCE_SCHEMA_V2 {
            return (
                format!(
                    "{table} comes from a raw {} pack, which rejects write_disposition \"scd2\". Port the source to archway.rest-source/2, snapshot the raw table, or keep Fivetran for this table.",
                    spec.schema
                ),
                None,
            );
        }
        let same = |name: &str| name.eq_ignore_ascii_case(table);
        if let Some(parent) = spec
            .streams
            .iter()
            .find(|s| s.child_tables.iter().any(|c| same(&c.name)))
        {
            let (remedy, stream) = stream_remedy(parent, pack);
            return (
                format!(
                    "{table} is embedded in {} rows and inherits their lifecycle, so it takes no write_disposition of its own. {remedy}",
                    parent.name
                ),
                stream,
            );
        }
        match spec.streams.iter().find(|s| same(&s.name)) {
            Some(stream) => stream_remedy(stream, pack),
            None => (
                format!(
                    "No stream defines {table}. Snapshot the raw table or keep Fivetran for its history."
                ),
                None,
            ),
        }
    }

    fn map_tables(source: Source, connector: &str, tables: &Tables) -> TableMap {
        let pack: Option<PackCompatibility> = match source {
            Source::Rest(provider) => pack_table_mapping(provider).ok(),
            _ => None,
        };
        let spec = native_pack(source).map(|p| p.spec);
        let mut out = TableMap::default();
        for ((schema, name), &mode) in &tables.enabled_modes {
            // An unqualified table takes the connector name as its schema unless an
            // explicitly namespaced table already has that label.
            let qualified = if schema.is_empty() {
                if tables
                    .enabled_modes
                    .contains_key(&(connector.to_owned(), name.clone()))
                {
                    format!("{connector}.<default>.{name}")
                } else {
                    format!("{connector}.{name}")
                }
            } else {
                format!("{schema}.{name}")
            };
            let mapped = pack.as_ref().and_then(|p| p.table(name));
            let status = match (source, mapped) {
                (Source::Rest(_), Some(_)) | (Source::Sql(_), _) => "supported",
                (Source::Package(_), _) => "adapter_defined",
                _ => "unsupported",
            };
            match status {
                "supported" => out.supported.push(qualified.clone()),
                "unsupported" => out.unsupported.push(qualified.clone()),
                _ => out.adapter_defined += 1,
            }
            let mut entry = json!({"status": status, "fivetran_sync_mode": mode});
            if let Some(&label) = tables.source_modes.get(&(schema.clone(), name.clone())) {
                entry["source_sync_mode"] = json!(label);
            }
            if let Some(t) = mapped {
                let stream = t.derived_from.as_deref().map_or(t.table.as_str(), |view| {
                    pack.as_ref()
                        .and_then(|p| p.table(view))
                        .map_or(view, |parent| parent.table.as_str())
                });
                entry["archway_table"] = json!(stream);
                entry["compat_view"] = json!(t.compat_view);
                entry["history_mode"] = json!(t.history_mode);
                if mode == "history" && t.history_mode != "scd2" {
                    let (remedy, scd2) = history_remedy(spec.as_ref(), pack.as_ref(), stream);
                    // Only a profile-backed scd2 stream keeps row versions without a
                    // hand-edited spec, and even then only from cutover on.
                    let profiled = scd2.as_deref().is_some_and(|s| {
                        pack.as_ref()
                            .and_then(|p| p.table(s))
                            .is_some_and(|t| t.history_mode == "scd2_available")
                    });
                    let coverage = if profiled {
                        PROSPECTIVE_ONLY
                    } else {
                        UNSUPPORTED_HISTORY
                    };
                    out.scd2_streams.extend(scd2);
                    out.history_coverage.push((qualified.clone(), coverage));
                    out.history_gaps.push(json!({
                        "table": qualified, "archway_table": stream, "remedy": remedy,
                        "coverage": coverage,
                    }));
                }
                out.history_preserved += usize::from(mode == "history" && t.history_mode == "scd2");
                out.compat_views += usize::from(t.compat_view.is_some());
                // A replaced table drops rows deleted upstream, as Fivetran's live mode
                // does. Every other pairing keeps or flags deleted rows differently.
                let replaces = mode == "live" && t.write_disposition == WriteDisposition::Replace;
                out.deletion_divergent += usize::from(!replaces);
                out.deletion_gaps.push(json!({
                    "table": qualified,
                    "fivetran_sync_mode": mode,
                    "archway_delete_semantics": t.delete_semantics,
                }));
            } else {
                // No verified pack table: the delete behaviour is not established.
                out.deletion_divergent += 1;
                if mode == "history" && status != "unsupported" {
                    out.history_coverage
                        .push((qualified.clone(), UNSUPPORTED_HISTORY));
                    out.history_gaps.push(json!({
                        "table": qualified, "archway_table": name,
                        "remedy": format!(
                            "This connector has no native SCD2 mode for {name}. Snapshot the raw table or keep Fivetran for its history."
                        ),
                        "coverage": UNSUPPORTED_HISTORY,
                    }));
                }
            }
            out.statuses.insert(qualified, entry);
        }
        out
    }

    pub(super) fn report(args: &Args) -> Result<Value> {
        let (doc, scrubbed) = document(args)?;
        let items = entries(&doc, &args.from)?;
        let mut counts = BTreeMap::new();
        let mut connectors = Vec::new();
        let mut totals: BTreeMap<&str, usize> = BTreeMap::new();
        let mut blocking = Vec::new();
        let mut inventory_gaps = Vec::new();
        let mut history_gaps: Vec<(String, &'static str)> = Vec::new();
        for (i, item) in items.iter().enumerate() {
            let source = classify(&doc, item)?;
            let provider = source.provider();
            let n = counts.entry(provider).or_insert(0);
            *n += 1;
            let name = if *n == 1 {
                provider.to_owned()
            } else {
                format!("{provider}_{n}")
            };
            let (classification, kind) = match source {
                Source::Rest(_) => ("native_rust", "rest_source"),
                Source::Sql(_) => ("native_rust", "sql_source"),
                Source::Package(_) => ("dlt_adapter", "archway_package"),
                Source::Stub => ("unsupported", "custom_rest_source"),
            };
            let streams: Vec<String> = match source {
                Source::Rest(pack) => project_pack(pack, &name)
                    .map(|p| p.spec.streams.into_iter().map(|s| s.name).collect())
                    .unwrap_or_default(),
                _ => Vec::new(),
            };
            let tables = Tables::collect(item);
            let mut map = map_tables(source, &name, &tables);
            // A name that is not an identifier cannot be matched to any Archway table. It
            // stays a blocker under a positional label, so free text is never echoed.
            let unnamed_gap = if !matches!(source, Source::Package(_)) {
                map.unsupported
                    .extend(tables.unnamed_enabled_refs.iter().map(|label| {
                        if label.starts_with('<') {
                            format!("{name}.{label}")
                        } else {
                            label.clone()
                        }
                    }));
                tables.unnamed_enabled
            } else {
                0
            };
            // `connector:schema.table`, so equal tables in two connections stay distinct.
            blocking.extend(map.unsupported.iter().map(|t| format!("{name}:{t}")));
            let inventory = tables.inventory_status();
            if !tables.inventory_complete() {
                inventory_gaps.push(format!("{name}:inventory_{inventory}"));
                // Each conflict names its table and every mode declared for it.
                inventory_gaps.extend(tables.conflicts.iter().map(|(table, modes)| {
                    let modes: Vec<&str> = modes.iter().copied().collect();
                    format!("{name}:sync_mode_conflict:{table}({})", modes.join("|"))
                }));
                *totals.entry("incomplete_inventories").or_default() += 1;
            } else if tables.enabled_count() == 0 {
                *totals
                    .entry("connectors_without_enabled_tables")
                    .or_default() += 1;
            }
            *totals.entry("tables_supported").or_default() += map.supported.len();
            *totals.entry("tables_unsupported").or_default() += map.unsupported.len();
            *totals.entry("unnamed_unmapped_tables").or_default() += unnamed_gap;
            *totals.entry("history_mode_gaps").or_default() += map.history_gaps.len();
            *totals.entry("tables_adapter_defined").or_default() += map.adapter_defined;
            *totals.entry("compat_views").or_default() += map.compat_views;
            *totals.entry("history_preserved").or_default() += map.history_preserved;
            *totals.entry("deletion_divergent").or_default() += map.deletion_divergent;
            history_gaps.extend(
                map.history_coverage
                    .iter()
                    .map(|(table, coverage)| (format!("{name}:{table}"), *coverage)),
            );
            let paused = item.get("paused").and_then(Value::as_bool).unwrap_or(false);
            *totals.entry(classification).or_default() += 1;
            *totals.entry("paused").or_default() += usize::from(paused);
            *totals.entry("tables_enabled").or_default() += tables.enabled_count();
            *totals.entry("tables_excluded").or_default() += tables.excluded_count();
            *totals.entry("history_mode_tables").or_default() +=
                tables.modes.get("history").copied().unwrap_or(0);
            connectors.push(json!({
                "input_index": i, "name": name, "provider": provider,
                "classification": classification, "archway_kind": kind, "paused": paused,
                "native_streams": streams,
                "schemas": {"enabled": tables.schemas_enabled, "excluded": tables.schemas_excluded},
                "tables": {
                    "enabled": tables.enabled, "excluded": tables.excluded,
                    "unnamed_enabled": tables.unnamed_enabled,
                    "unnamed_excluded": tables.unnamed_excluded,
                },
                "inventory": {
                    "status": inventory,
                    "sources": tables.inventory.sources,
                    "table_entries": tables.inventory.entries,
                    "malformed_entries": tables.inventory.malformed,
                },
                "fivetran_sync_modes": tables.modes,
                "supported_tables": map.supported,
                "unsupported_tables": map.unsupported,
                "unnamed_unmapped_tables": unnamed_gap,
                "history_mode_gaps": map.history_gaps,
                "deletion_semantics_gaps": map.deletion_gaps,
                "table_status": map.statuses,
                "deletion_semantics": deletion_semantics(source),
                "history_mode_recommendation": history(source, &tables, &map),
                "live_probe_recommendation": live_probe(source),
                "recommended_backfill": backfill(source),
                "recommended_backfill_note": if backfill(source).is_null() {
                    Value::Null
                } else {
                    json!(BACKFILL_NOTE)
                },
            }));
        }
        let count = |key: &str| totals.get(key).copied().unwrap_or(0);
        // Never "ready" while any enabled upstream table has no Archway table or view, or
        // while any table inventory is missing, empty or malformed. Precedence: custom
        // sources, then named missing tables (both actionable from the report), then
        // unverifiable inventories, then Python adapters. A well-formed inventory that
        // disables every table is explicit and does not block its connector, but the report
        // needs at least one verified enabled table before it can be ready.
        blocking.sort();
        blocking.dedup();
        if inventory_gaps.is_empty() && count("tables_enabled") == 0 {
            inventory_gaps.push("report:no_enabled_tables".to_owned());
        }
        // History gaps: a profile-backed (prospective-only) gap blocks until the operator
        // accepts the loss of earlier row versions; a gap nothing covers always blocks.
        let accept = args.accept_prospective_history;
        let prospective = history_gaps
            .iter()
            .filter(|(_, coverage)| *coverage == PROSPECTIVE_ONLY)
            .count();
        let mut history_blockers: Vec<String> = history_gaps
            .iter()
            .filter(|(_, coverage)| !(accept && *coverage == PROSPECTIVE_ONLY))
            .map(|(table, coverage)| format!("{table} ({coverage})"))
            .collect();
        history_blockers.sort();
        let accepted_history_loss = accept && prospective > 0;
        // Every history-mode table is preserved, prospective-only or uncovered. A table
        // with no Archway table at all is a missing table first, and uncovered here.
        let history_tables = count("history_mode_tables");
        let historical_coverage = if history_tables == 0 {
            "not_required"
        } else if history_tables > count("history_preserved") + prospective {
            "unsupported_blocked"
        } else if prospective == 0 {
            "preserved"
        } else if accept {
            "prospective_only_accepted"
        } else {
            "prospective_only_blocked"
        };
        // Precedence: custom sources, then named missing tables, then unverifiable
        // inventories, then unresolved history, then Python adapters.
        let readiness = if count("unsupported") > 0 {
            "needs_custom_sources"
        } else if count("tables_unsupported") > 0 {
            "blocked_missing_tables"
        } else if !inventory_gaps.is_empty() {
            "blocked_incomplete_inventory"
        } else if historical_coverage.ends_with("_blocked") {
            "blocked_history_gaps"
        } else if count("dlt_adapter") > 0 {
            "needs_python_adapters"
        } else {
            "ready"
        };
        // The same verdict in the conclusions' own vocabulary.
        let cutover_readiness = match readiness {
            "needs_custom_sources" => "blocked_unsupported_connectors",
            "needs_python_adapters" => "ready_with_python_adapter",
            other => other,
        };
        let mapped = count("tables_supported") + count("tables_adapter_defined");
        let table_mapping_coverage = match (mapped, count("tables_unsupported")) {
            (0, _) => "unsupported",
            (_, 0) => "complete",
            _ => "partial",
        };
        let deletion_compatibility = if count("tables_enabled") == 0 {
            "not_applicable"
        } else if count("deletion_divergent") > 0 {
            "divergent"
        } else {
            "compatible"
        };
        // Only compatibility-view availability is checked: no downstream model is ever
        // executed, so this never claims the transformations are verified. Every mapped
        // table having a view still leaves the models to be run against them.
        let views = count("compat_views");
        let transformation_compatibility = if mapped == 0 {
            "unknown"
        } else if views == 0 {
            "none"
        } else if views == mapped && count("tables_unsupported") == 0 {
            "compat_views_available"
        } else {
            "partial_compat_views"
        };
        let conclusions = json!({
            "inventory_completeness": if inventory_gaps.is_empty() { "complete" } else { "incomplete" },
            "table_mapping_coverage": table_mapping_coverage,
            "historical_coverage": historical_coverage,
            "deletion_compatibility": deletion_compatibility,
            "transformation_compatibility": transformation_compatibility,
            "cutover_readiness": cutover_readiness,
        });
        let checklist = [
            "Generate the project: archway-data migrate --from <platform> --input <export> --output-dir <dir>. Connectors start disabled.",
            "Set credentials and enable each connector. The connect --live-probe command skips disabled connectors. Run doctor and follow each connector's live_probe_recommendation.",
            "Add the recommended backfill block where one is given and rerun backfill until it exits 0 with status \"ok\" (no backfill_coverage_gap or other error) and progress.completed equals progress.total. Equal counts alone are not enough: a run can report every retained chunk completed and still fail on a coverage gap. Providers without an incremental root stream get no chunked backfill.",
            "Dual-run for at least 7 days: keep the Fivetran connector active and schedule archway-data sync into a separate schema.",
            "Gate cutover on reconcile: exact decimal parity for revenue tables on 3 consecutive days, excluding _fivetran_deleted rows.",
            "Repoint BI and dbt sources, pause (do not delete) the Fivetran connector, and keep it 14 days for rollback.",
        ];
        Ok(json!({
            "schema": SCHEMA,
            "source_platform": args.from,
            "read_only": true,
            "files_written": 0,
            "readiness": readiness,
            "conclusions": conclusions,
            "accepted_history_loss": accepted_history_loss,
            "blocking_gaps": blocking,
            "inventory_gaps": inventory_gaps,
            "history_blockers": history_blockers,
            "summary": {
                "connectors": connectors.len(),
                "native_rust": count("native_rust"),
                "dlt_adapter": count("dlt_adapter"),
                "unsupported": count("unsupported"),
                "paused": count("paused"),
                "tables_enabled": count("tables_enabled"),
                "tables_excluded": count("tables_excluded"),
                "history_mode_tables": count("history_mode_tables"),
                "tables_supported": count("tables_supported"),
                "tables_unsupported": count("tables_unsupported"),
                "unnamed_unmapped_tables": count("unnamed_unmapped_tables"),
                "history_mode_gaps": count("history_mode_gaps"),
                "incomplete_inventories": count("incomplete_inventories"),
                "connectors_without_enabled_tables": count("connectors_without_enabled_tables"),
            },
            "connectors": connectors,
            "cutover_checklist": checklist,
            "scrubbed_secret_fields": scrubbed,
        }))
    }

    /// Plain-text rendering of [`report`] for operators.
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

    #[test]
    fn custom_async_source_without_a_probe_requires_one_before_connecting() {
        let spec = serde_json::from_value(json!({
            "schema": SOURCE_SCHEMA_V2,
            "name": "custom_export",
            "base_url": "https://api.example.com",
            "streams": [{
                "name": "sales",
                "async_job": {
                    "submit_path": "/reports", "submit_method": "POST",
                    "job_id_path": "id", "poll_path": "/reports/{job_id}",
                    "status_path": "status", "done_values": ["ready"], "failed_values": ["failed"],
                    "download_url_path": "result.url", "format": "csv"
                }
            }]
        }))
        .unwrap();
        let advice = rest_probe(&spec);
        assert!(advice.contains("async_job_probe_unsafe"), "{advice}");
        assert!(
            !advice.starts_with("connect --live-probe (without"),
            "{advice}"
        );
        assert!(!advice.contains("--require-readonly"), "{advice}");
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn status(item: Value) -> &'static str {
            Tables::collect(&item).inventory_status()
        }

        #[test]
        fn inventory_status_separates_missing_empty_and_malformed_from_verified() {
            assert_eq!(status(json!({"service": "shopify"})), "missing");
            assert_eq!(status(json!({"schemas": {}})), "empty");
            assert_eq!(status(json!({"tables": []})), "empty");
            assert_eq!(status(json!({"syncCatalog": {"streams": []}})), "empty");
            assert_eq!(
                status(json!({"schemas": {"s": {"enabled": true}}})),
                "empty"
            );
            for malformed in [
                json!({"schemas": "shopify"}),
                json!({"schemas": {"s": "enabled"}}),
                json!({"schemas": {"s": {"tables": "order"}}}),
                json!({"schemas": {"s": {"tables": 3}}}),
                json!({"schemas": {"s": {"tables": {"order": 1}}}}),
                json!({"schemas": {"s": {"tables": {"order": {"enabled": "yes"}}}}}),
                json!({"schemas": {"s": {"tables": {"order": {"sync_mode": 1}}}}}),
                json!({"tables": [{"name": 5}]}),
                json!({"tables": {"name": "order"}}),
                json!({"syncCatalog": {"streams": [{"stream": {}}]}}),
                json!({"syncCatalog": {"streams": [{"stream": {"name": "orders", "namespace": 1}}]}}),
                json!({"syncCatalog": {"streams": [{"stream": {"name": "orders"}, "config": {"selected": "no"}}]}}),
                json!({"configured_catalog": {"streams": {"name": "orders"}}}),
            ] {
                assert_eq!(status(malformed.clone()), "malformed", "{malformed}");
            }
            // One malformed entry makes the whole inventory incomplete.
            let partial = Tables::collect(&json!({"schemas": {"s": {"tables": {
                "order": {}, "customer": "yes"}}}}));
            assert_eq!(partial.enabled, ["s.order"]);
            assert!(!partial.inventory_complete());
            assert_eq!(
                status(json!({"schemas": {"s": {"tables": {"order": {"enabled": false}}}}})),
                "verified_no_enabled_tables"
            );
            assert_eq!(
                status(json!({"schemas": {"s": {"tables": {"order": {}}}}})),
                "verified"
            );
        }

        #[test]
        fn an_empty_schema_map_never_hides_a_populated_alternative() {
            for item in [
                json!({"schemas": {}, "config": {"schemas": {"shopify": {"tables": {"order": {}}}}}}),
                json!({"schemas": {}, "schema_config": {"schemas": {"shopify": {"tables": {"order": {}}}}}}),
                json!({"configurations": {"streams": []},
                       "syncCatalog": {"streams": [{"stream": {"name": "order", "namespace": "shopify"}}]}}),
            ] {
                let tables = Tables::collect(&item);
                assert_eq!(tables.enabled, ["shopify.order"], "{item}");
                assert_eq!(tables.inventory_status(), "verified", "{item}");
            }
        }

        fn history_gap(provider: &'static str, schema: &str, table: &str) -> (String, TableMap) {
            let item = json!({"schemas": {schema: {"tables": {table: {"sync_mode": "HISTORY"}}}}});
            let tables = Tables::collect(&item);
            let map = map_tables(Source::Rest(provider), provider, &tables);
            assert_eq!(map.history_gaps.len(), 1, "{provider}.{table}");
            let remedy = map.history_gaps[0]["remedy"].as_str().unwrap().to_owned();
            let text = history(Source::Rest(provider), &tables, &map);
            // The connector summary never contradicts the table remedy.
            if map.scd2_streams.is_empty() {
                assert!(!text.contains("set write_disposition"), "{text}");
            }
            (remedy, map)
        }

        #[test]
        fn v1_raw_packs_never_get_scd2_advice() {
            for (provider, table) in [("github", "issues"), ("tiktok_ads", "campaigns")] {
                let Some(stream) = pack_table_mapping(provider)
                    .unwrap()
                    .tables
                    .iter()
                    .map(|t| t.table.clone())
                    .find(|t| t == table)
                else {
                    panic!("{provider} has no {table}");
                };
                let (remedy, map) = history_gap(provider, "main", &stream);
                assert!(
                    remedy.contains("rejects write_disposition \"scd2\""),
                    "{remedy}"
                );
                assert!(remedy.contains("archway.rest-source/2"), "{remedy}");
                assert!(!remedy.contains("Set write_disposition"), "{remedy}");
                assert!(!remedy.contains("scd2_history profile"), "{remedy}");
                assert!(map.scd2_streams.is_empty());
            }
        }

        #[test]
        fn report_window_streams_keep_merge_and_never_get_scd2() {
            for (provider, table) in [
                ("google_ads", "campaign_stats"),
                ("ga4", "property_daily_metrics"),
            ] {
                let (remedy, map) = history_gap(provider, provider, table);
                assert!(
                    remedy.contains("requires write_disposition \"merge\""),
                    "{remedy}"
                );
                assert!(!remedy.contains("Set write_disposition"), "{remedy}");
                assert!(!remedy.contains("scd2_history profile"), "{remedy}");
                assert!(map.scd2_streams.is_empty());
            }
        }

        #[test]
        fn embedded_child_tables_follow_their_parent_stream() {
            for table in ["balance_transaction_fees", "fee"] {
                let (remedy, map) = history_gap("stripe", "stripe", table);
                assert!(
                    remedy.starts_with(
                        "balance_transaction_fees is embedded in balance_transactions rows"
                    ),
                    "{remedy}"
                );
                assert!(
                    remedy.contains("takes no write_disposition of its own"),
                    "{remedy}"
                );
                assert!(!remedy.contains("on balance_transaction_fees"), "{remedy}");
                assert!(
                    remedy.contains("No history profile covers balance_transactions"),
                    "{remedy}"
                );
                assert_eq!(
                    map.scd2_streams.iter().collect::<Vec<_>>(),
                    ["balance_transactions"]
                );
            }
            // A profile-covered stream points at the profile.
            let spec = native_pack(Source::Rest("stripe")).unwrap().spec;
            let pack = pack_table_mapping("stripe").unwrap();
            let (remedy, stream) = history_remedy(Some(&spec), Some(&pack), "subscriptions");
            assert!(remedy.contains("scd2_history profile"), "{remedy}");
            assert_eq!(stream.as_deref(), Some("subscriptions"));
        }
    }
}

/// Plain-text rendering of an assessment report.
pub fn render_text(report: &Value) -> String {
    assess::text(report)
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
            let plain = scalar(text)?;
            return Ok(match (text, plain.as_str()) {
                ("true" | "True" | "TRUE", _) => Value::Bool(true),
                ("false" | "False" | "FALSE", _) => Value::Bool(false),
                _ => Value::String(plain),
            });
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
