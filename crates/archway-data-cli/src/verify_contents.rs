//! `archway-data verify-contents`: read-only destination-content and primary-key
//! uniqueness receipt (`archway.content-verification/1`).
//!
//! Exit `0` when every table verifies, `1` for any anomaly (duplicate or NULL keys,
//! history anomalies, malformed or lossy money, an unverifiable table, a table the
//! `rest_source` spec declares but the database lacks, or a database that is not the
//! generation the ledger promoted), `2` for invalid input, a missing database,
//! an active WAL or a database that changed during verification.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use archway_data_core::json_strict::parse_strict_json;
use archway_data_core::{read_regular_file_bounded, refuse_symlink_components, scrub_json};
use archway_data_engine::{ContentTarget, EngineError, verify_contents};
use archway_data_ledger::{LEDGER_FILENAME, SyncLedger};
use archway_data_manifest::{
    ConnectorKind, ConnectorSpec, DestinationSpec, StoreManifest, connector_db_path,
    ensure_destination_enabled,
};
use archway_data_rest::{RestSourceSpec, WriteDisposition, builtin_pack};
use archway_data_sql_source::SqlSourceSpec;
use serde_json::json;

use crate::util::collect_secrets;
use crate::{CliError, load, print};

/// Same cap as the native loader's spec read.
const MAX_SPEC_BYTES: usize = 256 * 1024;

const PROJECT_MANIFEST: &str = "store-manifest.json";

#[derive(clap::Args)]
pub struct Args {
    /// Store manifest to verify.
    #[arg(long, conflicts_with = "project", required_unless_present = "project")]
    manifest: Option<PathBuf>,
    /// Project directory holding `store-manifest.json` (instead of `--manifest`).
    #[arg(long, value_name = "DIR")]
    project: Option<PathBuf>,
    /// Restrict to one connector (default: every enabled connector).
    #[arg(long)]
    connector: Option<String>,
    /// Emit the JSON receipt (the default output; accepted explicitly for scripts).
    #[arg(long)]
    json: bool,
    /// Indent the JSON receipt.
    #[arg(long)]
    pretty: bool,
}

/// The manifest path from `--manifest`, or `<DIR>/store-manifest.json` from `--project`.
fn manifest_path(args: &Args) -> Result<PathBuf, CliError> {
    if let Some(path) = &args.manifest {
        return Ok(path.clone());
    }
    let dir = args
        .project
        .as_deref()
        .ok_or_else(|| CliError::failure("pass --manifest or --project"))?;
    let dir = archway_data_core::trusted_system_root(dir);
    refuse_symlink_components(&dir)
        .map_err(|_| CliError::failure("project directory must not be symlinked"))?;
    if !dir.is_dir() {
        return Err(CliError::failure("project directory does not exist"));
    }
    Ok(dir.join(PROJECT_MANIFEST))
}

/// Table names (lower case) a spec loads with `write_disposition: scd2`, children included.
fn spec_scd2_tables(spec: &RestSourceSpec) -> BTreeSet<String> {
    spec.streams
        .iter()
        .filter(|stream| stream.write_disposition == WriteDisposition::Scd2)
        .flat_map(|stream| {
            std::iter::once(stream.name.to_ascii_lowercase()).chain(
                stream
                    .child_tables
                    .iter()
                    .map(|c| c.name.to_ascii_lowercase()),
            )
        })
        .collect()
}

/// Table name (lower case) to declared key, from every stream and child table.
fn spec_keys(spec: &RestSourceSpec) -> BTreeMap<String, Vec<String>> {
    let mut keys = BTreeMap::new();
    for stream in &spec.streams {
        keys.insert(stream.name.to_ascii_lowercase(), stream.primary_key.clone());
        for child in &stream.child_tables {
            keys.insert(child.name.to_ascii_lowercase(), child.primary_key.clone());
        }
    }
    keys.retain(|_, key| !key.is_empty());
    keys
}

/// Every raw table (lower case) a `rest_source` spec loads: each stream's `name` and each
/// of its `child_tables`, exactly as the native loader names them.
fn spec_tables(spec: &RestSourceSpec) -> BTreeSet<String> {
    spec.streams
        .iter()
        .flat_map(|stream| {
            std::iter::once(stream.name.to_ascii_lowercase()).chain(
                stream
                    .child_tables
                    .iter()
                    .map(|c| c.name.to_ascii_lowercase()),
            )
        })
        .collect()
}

/// Declared keys, history tables and, for a `rest_source`, the required table set.
struct Declared {
    primary_keys: BTreeMap<String, Vec<String>>,
    scd2_tables: BTreeSet<String>,
    expected_tables: Option<BTreeSet<String>>,
}

/// Target table name (lower case) to declared key, from every `sql_source` table.
fn sql_spec_keys(spec: &SqlSourceSpec) -> BTreeMap<String, Vec<String>> {
    spec.tables
        .iter()
        .filter(|table| !table.primary_key.is_empty())
        .map(|table| {
            (
                table.target().to_ascii_lowercase(),
                table.primary_key.clone(),
            )
        })
        .collect()
}

/// The connector's declarative spec document, read bounded and parsed strictly.
fn spec_document(connector: &ConnectorSpec) -> Result<serde_json::Value, CliError> {
    let invalid = || CliError::failure(format!("invalid source spec for {}", connector.name));
    let path = connector.spec_path.as_deref().ok_or_else(invalid)?;
    refuse_symlink_components(path).map_err(|_| invalid())?;
    let bytes = read_regular_file_bounded(path, MAX_SPEC_BYTES).map_err(|_| invalid())?;
    let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
    parse_strict_json(text).map_err(|_| invalid())
}

/// Keys and history tables from the connector's declarative `rest_source` or `sql_source`
/// spec, else its built-in pack. Physical DuckDB `PRIMARY KEY` constraints are discovered
/// by the engine on top of these. Only a `rest_source` spec declares the complete table
/// set; other sources report `expected_tables_source: undeclared`.
fn declared(connector: &ConnectorSpec) -> Result<Declared, CliError> {
    let invalid = || CliError::failure(format!("invalid source spec for {}", connector.name));
    let (spec, expected) = match connector.kind {
        ConnectorKind::RestSource => {
            let spec = serde_json::from_value::<RestSourceSpec>(spec_document(connector)?)
                .map_err(|_| invalid())?;
            let tables = spec_tables(&spec);
            (Some(spec), Some(tables))
        }
        ConnectorKind::SqlSource => {
            let spec = serde_json::from_value::<SqlSourceSpec>(spec_document(connector)?)
                .map_err(|_| invalid())?;
            return Ok(Declared {
                primary_keys: sql_spec_keys(&spec),
                scd2_tables: BTreeSet::new(),
                expected_tables: None,
            });
        }
        _ => (builtin_pack(&connector.provider), None),
    };
    Ok(Declared {
        primary_keys: spec.as_ref().map(spec_keys).unwrap_or_default(),
        scd2_tables: spec.as_ref().map(spec_scd2_tables).unwrap_or_default(),
        expected_tables: expected,
    })
}

/// `work_root/<raw_subdir>/<database_filename>`, plain names only, inside `work_root`.
fn raw_path(manifest: &StoreManifest, connector: &ConnectorSpec) -> Result<PathBuf, CliError> {
    let unsafe_path = || {
        CliError::failure(format!(
            "connector {} raw database must be a plain file inside work_root",
            connector.name
        ))
    };
    let DestinationSpec::DuckDb { raw_subdir, .. } = &connector.destination else {
        return Err(unsafe_path());
    };
    let plain = |name: &str| {
        !name.is_empty() && !name.starts_with('.') && !name.contains(['/', '\\', '\0'])
    };
    if !plain(raw_subdir) || !plain(&connector.database_filename) {
        return Err(unsafe_path());
    }
    let path = connector_db_path(manifest, connector).map_err(|_| unsafe_path())?;
    if !path.starts_with(&manifest.work_root) {
        return Err(unsafe_path());
    }
    Ok(path)
}

/// Latest recorded raw generation digest, reading the ledger only when it exists.
fn generation(state_root: &Path, connector: &str) -> Result<Option<String>, CliError> {
    if !state_root.join(LEDGER_FILENAME).is_file() {
        return Ok(None);
    }
    let unreadable = |_| CliError::failure("cannot read the sync ledger");
    let ledger = SyncLedger::open_read_only(state_root).map_err(unreadable)?;
    Ok(ledger
        .raw_generation(connector)
        .map_err(unreadable)?
        .map(|g| g.generation_sha256))
}

fn engine_error(connector: &str, error: &EngineError) -> CliError {
    let reason = match error {
        EngineError::ActiveWal => "refusing a raw database with an outstanding WAL",
        EngineError::InvalidInput => {
            "raw database is missing, not a regular file, symlinked or has an unsafe schema name"
        }
        EngineError::Changed => "database changed during read-only verification",
        EngineError::File => "raw database could not be read",
        _ => "raw database could not be verified",
    };
    CliError::failure(format!("connector {connector}: {reason}"))
}

pub fn run(args: Args, env: &HashMap<String, String>) -> Result<i32, CliError> {
    let manifest = load(&manifest_path(&args)?)?;
    let secrets = collect_secrets(&manifest, env);
    let selected: Vec<&ConnectorSpec> = match args.connector.as_deref() {
        Some(name) => vec![
            manifest
                .connector(name)
                .ok_or_else(|| CliError::failure("connector is not declared in the manifest"))?,
        ],
        None => manifest.enabled_connectors().collect(),
    };
    let mut targets = Vec::new();
    let mut skipped = Vec::new();
    for connector in selected {
        if ensure_destination_enabled(&connector.destination).is_err()
            || !matches!(connector.destination, DestinationSpec::DuckDb { .. })
        {
            if args.connector.is_some() {
                return Err(CliError::failure(
                    "connector destination is not an enabled local DuckDB database",
                ));
            }
            skipped.push(json!({"connector": connector.name, "reason": "destination_not_duckdb"}));
            continue;
        }
        let declared = declared(connector)?;
        targets.push(ContentTarget {
            connector: connector.name.clone(),
            provider: connector.provider.clone(),
            dataset_name: connector.dataset_name.clone(),
            db_path: raw_path(&manifest, connector)?,
            primary_keys: declared.primary_keys,
            scd2_tables: declared.scd2_tables,
            generation_sha256: generation(&manifest.state_root, &connector.name)?,
            expected_tables: declared.expected_tables,
        });
    }
    if targets.is_empty() {
        return Err(CliError::failure(
            "no connector has a local DuckDB database",
        ));
    }
    let mut report = Vec::with_capacity(targets.len());
    for target in &targets {
        let one = verify_contents(std::slice::from_ref(target))
            .map_err(|e| engine_error(&target.connector, &e))?;
        report.extend(one.connectors);
    }
    let ok = report.iter().all(|c| c.status == "ok");
    let mut receipt = json!({
        "schema": archway_data_engine::CONTENT_VERIFICATION_SCHEMA,
        "command": "verify-contents",
        "status": if ok { "ok" } else { "anomaly" },
        "connectors": report,
        "skipped": skipped,
    });
    scrub_json(&mut receipt, &secrets);
    // JSON is the only output format; `--json` states it explicitly.
    let _ = args.json;
    if args.pretty {
        let text = serde_json::to_string_pretty(&crate::util::sort_keys(receipt))
            .map_err(|_| CliError::failure("cannot render receipt"))?;
        println!("{text}");
    } else {
        print(&receipt);
    }
    Ok(i32::from(!ok))
}
