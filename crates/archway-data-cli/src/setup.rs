//! The setup server owns one project directory. Only declared source settings
//! and the optional order count cross from its local .env file into a run.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use archway_data_core::{
    atomic_write_0600, is_forbidden_env_var, is_valid_env_var_name, read_regular_file_bounded,
    refuse_symlink_components, scrub_str, secret_variants,
};
use archway_data_engine::{
    ReconcileCategory, ReconcileReference, SHOPIFY_ORDERS_COUNT, run_reconcile,
};
use archway_data_ledger::{LedgerError, SyncLedger, SyncRun};
use archway_data_manifest::{StoreManifest, load_manifest};
use archway_data_ops::{ConnectOptions, NativeSpec, connect_check};
use archway_data_rest::{
    builtin_pack, init_project, list_builtin_packs, list_bundles, resolve_bundle,
};
use archway_data_ui::setup::SetupService;
use serde_json::{Value, json};

use crate::{CliError, EngineArgs, cli_error, runtime, with_orchestrator};

const MANIFEST: &str = "store-manifest.json";
const ENV_LIMIT: usize = 256 * 1024;
const ENV_ERROR: &str = "Cannot read the project .env. Check file permissions and KEY=value lines.";

pub struct CliSetupService {
    dir: PathBuf,
    allow_loopback_http: bool,
}

struct Project {
    manifest: StoreManifest,
    allowed: BTreeSet<String>,
    required: BTreeSet<String>,
    env: BTreeMap<String, String>,
}

fn check_path(path: &Path) -> Result<(), String> {
    refuse_symlink_components(path)
        .map_err(|_| "Check project permissions and remove symlinks.".into())
}

// Write literal POSIX shell assignments. Never evaluate the file or expand variables.
fn quote(value: &str) -> String {
    if value
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || b"_./=+@:-".contains(&c))
    {
        value.to_owned()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

fn read_env(path: &Path) -> Result<BTreeMap<String, String>, String> {
    check_path(path)?;
    let mut env = BTreeMap::new();
    if !path.try_exists().map_err(|_| ENV_ERROR)? {
        return Ok(env);
    }
    let bytes = read_regular_file_bounded(path, ENV_LIMIT).map_err(|_| ENV_ERROR)?;
    for line in std::str::from_utf8(&bytes).map_err(|_| ENV_ERROR)?.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, raw) = line.split_once('=').ok_or(ENV_ERROR)?;
        if !is_valid_env_var_name(key) || is_forbidden_env_var(key) || raw.contains(['\0', '\r']) {
            return Err(ENV_ERROR.into());
        }
        let raw = raw.trim();
        let value = if raw.starts_with('\'') {
            raw.strip_prefix('\'')
                .and_then(|s| s.strip_suffix('\''))
                .ok_or(ENV_ERROR)?
                .replace("'\\''", "'")
        } else if raw.starts_with('"') {
            serde_json::from_str::<String>(raw).map_err(|_| ENV_ERROR)?
        } else if raw.starts_with('#') {
            String::new()
        } else {
            raw.to_owned()
        };
        if value.contains(['\0', '\r', '\n']) || env.insert(key.to_owned(), value).is_some() {
            return Err(ENV_ERROR.into());
        }
    }
    Ok(env)
}

impl CliSetupService {
    pub fn new(dir: PathBuf, env: &HashMap<String, String>) -> Result<Self, CliError> {
        let dir = std::path::absolute(dir).map_err(cli_error)?;
        check_path(&dir).map_err(CliError::failure)?;
        Ok(Self {
            dir,
            allow_loopback_http: env
                .get("ARCHWAY_ALLOW_LOOPBACK_HTTP")
                .is_some_and(|v| v == "1"),
        })
    }

    fn project(&self) -> Result<Project, String> {
        let path = self.dir.join(MANIFEST);
        check_path(&path)?;
        let manifest =
            load_manifest(&path).map_err(|_| "Check store-manifest.json before continuing.")?;
        let mut allowed = BTreeSet::new();
        let mut required = BTreeSet::new();
        for connector in manifest.enabled_connectors() {
            let Some(NativeSpec::Rest(spec)) = NativeSpec::load(connector)
                .map_err(|_| "Check the project's source specifications.")?
            else {
                return Err("Guided setup supports native REST sources only.".into());
            };
            allowed.extend(spec.all_env_names().into_iter().map(str::to_owned));
            required.extend(spec.required_env_names().into_iter().map(str::to_owned));
        }
        if manifest.reconcile.enabled
            && manifest.reconcile.reference_kind.as_deref() == Some("duckdb")
            && manifest.reconcile.reference_env == [SHOPIFY_ORDERS_COUNT]
        {
            allowed.insert(SHOPIFY_ORDERS_COUNT.into());
        }
        let env = read_env(&self.dir.join(".env"))?;
        Ok(Project {
            manifest,
            allowed,
            required,
            env,
        })
    }

    fn execute(
        &self,
        connectors: &[String],
        run: impl FnOnce(&StoreManifest, &HashMap<String, String>) -> Result<Value, String>,
    ) -> Result<Value, String> {
        let project = self.project()?;
        if connectors
            .iter()
            .any(|name| !project.manifest.connector(name).is_some_and(|c| c.enabled))
        {
            return Err("Select enabled connectors from this project.".into());
        }
        let mut env: HashMap<_, _> = project
            .env
            .iter()
            .filter(|(key, _)| project.allowed.contains(*key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        if self.allow_loopback_http {
            env.insert("ARCHWAY_ALLOW_LOOPBACK_HTTP".into(), "1".into());
        }
        project.scrub(run(&project.manifest, &env))
    }
}

impl Project {
    fn present(&self, key: &str) -> bool {
        self.env.get(key).is_some_and(|v| !v.trim().is_empty())
    }

    fn scrub(&self, result: Result<Value, String>) -> Result<Value, String> {
        let secrets: Vec<_> = self
            .env
            .iter()
            .filter(|(key, value)| {
                key.as_str() != SHOPIFY_ORDERS_COUNT || value.parse::<u64>().is_err()
            })
            .flat_map(|(_, value)| {
                let mut variants = secret_variants(value);
                variants.insert(value.clone());
                variants
            })
            .collect();
        let mut body = result.map_err(|error| scrub_str(&error, &secrets))?;
        scrub_fields(&mut body, &secrets);
        Ok(body)
    }
}

// Response keys are fixed or validated source variable names. Keep the schema
// intact even when an entered value happens to be a substring of a key.
fn scrub_fields(value: &mut Value, secrets: &[String]) {
    match value {
        Value::String(text) => *text = scrub_str(text, secrets),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| scrub_fields(item, secrets)),
        Value::Object(fields) => {
            for (key, field) in fields {
                // These fields contain only internal result codes.
                if !matches!(key.as_str(), "status" | "schema_status" | "parity") {
                    scrub_fields(field, secrets);
                }
            }
        }
        _ => {}
    }
}

fn millis(seconds: f64) -> u64 {
    (seconds * 1000.0).round() as u64
}

fn latest_sync(ledger: &SyncLedger) -> Result<Option<SyncRun>, LedgerError> {
    // Backfills share the run history. Read farther only when they precede the latest sync.
    let mut limit = 1;
    loop {
        let runs = ledger.list_recent_runs(limit)?;
        let exhausted = runs.len() < limit as usize || limit == u32::MAX;
        let sync = runs.into_iter().find(|run| run.mode == "sync");
        if sync.is_some() || exhausted {
            return Ok(sync);
        }
        limit = limit.saturating_mul(4);
    }
}

fn native_catalog() -> Value {
    let bundles: Vec<_> = list_bundles()
        .into_iter()
        .map(|name| json!({"name": name, "packs": resolve_bundle(name)}))
        .collect();
    let packs: Vec<_> = list_builtin_packs()
        .into_iter()
        .map(|pack| {
            let spec = builtin_pack(&pack.name).expect("registered native pack");
            let required = spec.required_env_names();
            let mut optional: Vec<_> = spec
                .all_env_names()
                .into_iter()
                .filter(|key| !required.contains(key))
                .collect();
            let mut vars: BTreeMap<_, _> = spec
                .vars
                .iter()
                .filter(|(_, var)| !var.secret)
                .map(|(name, var)| {
                    let description = match var.env.as_str() {
                        "SHOPIFY_SHOP_DOMAIN" => "Shopify store domain without a path",
                        "META_ADS_ACCOUNT_ID" => "Meta ad account ID, with or without act_",
                        "GOOGLE_ADS_CUSTOMER_ID" => {
                            "Google Ads customer ID, with or without dashes"
                        }
                        "GA4_PROPERTY_ID" => "Google Analytics 4 property ID",
                        _ => name,
                    };
                    (
                        var.env.as_str(),
                        json!({"description": description, "example": var.example}),
                    )
                })
                .collect();
            if pack.name == "shopify" {
                optional.push(SHOPIFY_ORDERS_COUNT);
                vars.insert(SHOPIFY_ORDERS_COUNT, json!({
                    "description": "Exact Shopify ordersCount for the same shop and time range. Refresh before each sync. Leave unset to check only local data."
                }));
            }
            json!({"name": pack.name, "stream_count": pack.streams.len(),
                "required_env": required, "optional_env": optional, "vars": vars})
        })
        .collect();
    json!({"bundles": bundles, "packs": packs})
}

impl SetupService for CliSetupService {
    fn catalog(&self) -> Value {
        static CATALOG: LazyLock<Value> = LazyLock::new(native_catalog);
        CATALOG.clone()
    }

    fn project_status(&self) -> Result<Value, String> {
        let path = self.dir.join(MANIFEST);
        check_path(&path)?;
        if !path
            .try_exists()
            .map_err(|_| "Cannot inspect the project directory.")?
        {
            return Ok(json!({"exists": false, "connectors": [], "env": {}, "latest_sync": null}));
        }
        let project = self.project()?;
        let manifest = &project.manifest;
        let names: Vec<_> = manifest.enabled_connectors().map(|c| &c.name).collect();
        let env: BTreeMap<_, _> = project
            .allowed
            .iter()
            .map(|k| (k, project.present(k)))
            .collect();
        let ledger = SyncLedger::open_read_only(&manifest.state_root)
            .map_err(|_| "Cannot open the project ledger.")?;
        let latest = latest_sync(&ledger).map_err(|_| "Cannot read the project ledger.")?.map(|run| {
            json!({
                "status": if run.connectors_failed == 0 { "ok" } else { "failed" },
                "wall_ms": millis(run.total_wall_seconds), "finished_at_utc": run.finished_at_utc,
                "connectors_ok": run.connectors_ok, "connectors_failed": run.connectors_failed
            })
        });
        let path = quote(path.to_str().ok_or("Expected a UTF-8 project path.")?);
        project.scrub(Ok(json!({
            "exists": true, "merchant_id": manifest.merchant_id, "connectors": names,
            "env": env, "latest_sync": latest, "ui_command": format!("archway-data ui --manifest {path}"),
            "daemon_command": format!("archway-data daemon --manifest {path}")
        })))
    }

    fn init_project(
        &self,
        merchant_id: &str,
        packs: &[String],
        force: bool,
    ) -> Result<Value, String> {
        let packs: Vec<_> = packs.iter().map(String::as_str).collect();
        for name in ["work", "state", "receipts", ".env"] {
            check_path(&self.dir.join(name))?;
        }
        init_project(&self.dir, merchant_id, &packs, force).map_err(|e| e.to_string())?;
        for name in ["work", "state", "receipts"] {
            let path = self.dir.join(name);
            check_path(&path)?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                .map_err(|_| "Cannot protect project directories.")?;
        }
        SyncLedger::open(self.dir.join("state"))
            .map_err(|_| "Cannot initialize the project ledger.")?;
        Ok(json!({"exists": true}))
    }

    fn save_env(&self, entries: &BTreeMap<String, String>) -> Result<Value, String> {
        let mut project = self.project()?;
        for (key, value) in entries {
            if !is_valid_env_var_name(key)
                || is_forbidden_env_var(key)
                || !project.allowed.contains(key)
            {
                return Err("Only variables declared by this project can be saved.".into());
            }
            if key == SHOPIFY_ORDERS_COUNT && !value.is_empty() && value.parse::<u64>().is_err() {
                return Err("Enter a non-negative whole number for Shopify ordersCount.".into());
            }
            if value.contains(['\0', '\r', '\n']) {
                return Err("Settings must be single-line values without NUL characters.".into());
            }
        }
        project.env.extend(entries.clone());
        let data: String = project
            .env
            .iter()
            .map(|(k, v)| format!("{k}={}\n", quote(v)))
            .collect();
        if data.len() > ENV_LIMIT {
            return Err("The merged .env exceeds 256 KiB.".into());
        }
        let path = self.dir.join(".env");
        check_path(&path)?;
        atomic_write_0600(&path, data.as_bytes()).map_err(|_| "Cannot save the project .env.")?;
        let missing: Vec<_> = project
            .required
            .iter()
            .filter(|key| !project.present(key))
            .collect();
        project.scrub(Ok(
            json!({"saved_keys": entries.keys().collect::<Vec<_>>(), "missing_required": missing}),
        ))
    }

    fn probe_connections(&self, connectors: &[String]) -> Result<Value, String> {
        self.execute(connectors, |manifest, env| {
            let options = ConnectOptions {
                live_probe: true,
                connectors: (!connectors.is_empty()).then(|| connectors.to_vec()),
                ..Default::default()
            };
            let report = runtime()
                .map_err(|e| e.message)?
                .block_on(connect_check(manifest, env, &options))
                .map_err(|e| e.to_string())?;
            let rows: Vec<_> = report
                .connectors
                .iter()
                .filter(|row| row["enabled"] == true)
                .map(|row| {
                    json!({
                        "name": row["name"], "ok": row["probe"]["ok"] == true,
                        "missing_env": row["missing_env"], "error": row["probe"]["error"],
                        "missing_scopes": row["probe"]["missing_scopes"]
                    })
                })
                .collect();
            Ok(json!({"status": report.status, "connectors": rows}))
        })
    }

    fn run_first_sync(&self, connectors: &[String]) -> Result<Value, String> {
        self.execute(connectors, |manifest, env| {
            let engine = EngineArgs {
                warm_pool: false,
                subprocess: false,
            };
            let sync = with_orchestrator(manifest, env, engine, true, |orch| {
                orch.run_sync(connectors, true, false)
            })
            .map_err(|e| e.message)?;
            let mut parity = "disabled";
            let mut checks = HashMap::new();
            let mut issues = Vec::new();
            let mut local_count_only = false;
            if manifest.reconcile.enabled {
                let result = SyncLedger::open(&manifest.state_root)
                    .map_err(archway_data_engine::EngineError::from)
                    .and_then(|ledger| run_reconcile(manifest, env, Some(&ledger), None));
                match result {
                    Ok(receipt) => {
                        parity = receipt.status;
                        for check in receipt.checks {
                            local_count_only |= check.category == ReconcileCategory::ExtractionCompleteness
                                && check.reference == ReconcileReference::Local;
                            if check.status != "ok" {
                                issues.push(json!(check));
                            }
                            let status = checks.entry(check.connector).or_insert("ok");
                            *status = match (*status, check.status) {
                                ("error", _) | (_, "error") => "error",
                                ("mismatch", _) | (_, "mismatch") => "mismatch",
                                ("unverified", _) | (_, "unverified_empty") => "unverified",
                                _ => "ok",
                            };
                        }
                    }
                    Err(_) => parity = "error",
                }
            }
            let results = sync["connectors"]
                .as_array()
                .ok_or("Missing sync results.")?;
            let fallback = match parity {
                "disabled" => "disabled",
                "error" if checks.is_empty() => "error",
                _ => "skipped",
            };
            let rows: Vec<_> = results.iter().map(|row| {
                let name = row["name"].as_str().unwrap_or_default();
                json!({
                    "name": name, "status": row["status"], "error": row["error"],
                    "rows": row["rows_loaded"].as_u64().unwrap_or_default(),
                    "wall_ms": millis(row["elapsed_seconds"].as_f64().unwrap_or_default()),
                    "schema_status": row["schema_drift"]["status"].as_str().unwrap_or("unavailable"),
                    "parity": checks.get(name).copied().unwrap_or(fallback)
                })
            }).collect();
            Ok(json!({"status": sync["status"], "connectors": rows, "parity": parity, "parity_issues": issues,
                "local_count_only": local_count_only,
                "wall_ms": millis(sync["total_wall_seconds"].as_f64().unwrap_or_default())}))
        })
    }
}
