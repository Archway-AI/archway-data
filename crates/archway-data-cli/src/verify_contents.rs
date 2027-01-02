//! `archway-data verify-contents`: read-only destination-content and primary-key
//! uniqueness receipt (`archway.content-verification/1`).
//!
//! Exit `0` when every table verifies, `1` for duplicate keys, history anomalies or an
//! unverifiable table, `2` for invalid input, a missing database or an active WAL.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use archway_data_core::json_strict::parse_strict_json;
use archway_data_core::{read_regular_file_bounded, refuse_symlink_components, scrub_json};
use archway_data_engine::{ContentTarget, EngineError, verify_contents};
use archway_data_ledger::{LEDGER_FILENAME, SyncLedger};
use archway_data_manifest::{
    ConnectorKind, ConnectorSpec, DestinationSpec, StoreManifest, connector_db_path,
    ensure_destination_enabled,
};
use archway_data_rest::{RestSourceSpec, builtin_pack};
use serde_json::json;

use crate::util::collect_secrets;
use crate::{CliError, load, print};

/// Same cap as the native loader's spec read.
const MAX_SPEC_BYTES: usize = 256 * 1024;

#[derive(clap::Args)]
pub struct Args {
    #[arg(long)]
    manifest: PathBuf,
    /// Restrict to one connector (default: every enabled connector).
    #[arg(long)]
    connector: Option<String>,
    /// Indent the JSON receipt.
    #[arg(long)]
    pretty: bool,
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

/// Keys from the connector's declarative `rest_source` spec, else its built-in pack.
fn primary_keys(connector: &ConnectorSpec) -> Result<BTreeMap<String, Vec<String>>, CliError> {
    if connector.kind == ConnectorKind::RestSource {
        let invalid = || CliError::failure(format!("invalid source spec for {}", connector.name));
        let path = connector.spec_path.as_deref().ok_or_else(invalid)?;
        refuse_symlink_components(path).map_err(|_| invalid())?;
        let bytes = read_regular_file_bounded(path, MAX_SPEC_BYTES).map_err(|_| invalid())?;
        let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
        let doc = parse_strict_json(text).map_err(|_| invalid())?;
        let spec: RestSourceSpec = serde_json::from_value(doc).map_err(|_| invalid())?;
        return Ok(spec_keys(&spec));
    }
    Ok(builtin_pack(&connector.provider)
        .map(|spec| spec_keys(&spec))
        .unwrap_or_default())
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
        EngineError::File => "raw database could not be read or changed during verification",
        _ => "raw database could not be verified",
    };
    CliError::failure(format!("connector {connector}: {reason}"))
}

pub fn run(args: Args, env: &HashMap<String, String>) -> Result<i32, CliError> {
    let manifest = load(&args.manifest)?;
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
        targets.push(ContentTarget {
            connector: connector.name.clone(),
            provider: connector.provider.clone(),
            dataset_name: connector.dataset_name.clone(),
            db_path: raw_path(&manifest, connector)?,
            primary_keys: primary_keys(connector)?,
            generation_sha256: generation(&manifest.state_root, &connector.name)?,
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
        "status": if ok { "ok" } else { "failed" },
        "connectors": report,
        "skipped": skipped,
    });
    scrub_json(&mut receipt, &secrets);
    if args.pretty {
        let text = serde_json::to_string_pretty(&crate::util::sort_keys(receipt))
            .map_err(|_| CliError::failure("cannot render receipt"))?;
        println!("{text}");
    } else {
        print(&receipt);
    }
    Ok(i32::from(!ok))
}
