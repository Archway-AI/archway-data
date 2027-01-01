//! Publish the store catalog with read-only attachments or a self-contained snapshot.
use std::{
    collections::HashSet,
    fs::DirBuilder,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::Duration,
};

use archway_data_core::{
    OperationLock, atomic_write_0600, pyfmt::py_isoformat_utc, refuse_symlink_components,
};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{
    ConnectorSpec, DestinationSpec, StoreManifest, StoreViewsMode, ensure_destination_enabled,
};
use chrono::Utc;
use duckdb::{Connection, params};
use serde::Serialize;

use crate::{
    EngineError, StageOptions, analytics_path, catalog_name, check_source, default_stage_threads,
    ident, literal, stage_database_with,
};

#[derive(Debug, Serialize)]
pub struct StoreViewsReport {
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<StoreViewsMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connectors: Option<Vec<String>>,
}

struct Source<'a> {
    connector: &'a ConnectorSpec,
    alias: &'a str,
    path: PathBuf,
}

fn valid_name(name: &str, allow_hyphen: bool) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || (allow_hyphen && b == b'-'))
}

fn validate_outputs(manifest: &StoreManifest) -> Result<(), EngineError> {
    let spec = &manifest.store_views;
    let mut reserved = HashSet::new();
    for (name, extension) in [
        (&spec.catalog_filename, ".duckdb"),
        (&spec.snapshot_filename, ".duckdb"),
        (&spec.attach_sql_filename, ".sql"),
    ] {
        let stem = name
            .strip_suffix(extension)
            .ok_or(EngineError::InvalidInput)?;
        if stem.len() > 120
            || !valid_name(stem, true)
            || matches!(
                stem.to_ascii_lowercase().as_str(),
                "main" | "main_db" | "memory" | "temp" | "system"
            )
            || !reserved.insert(name.to_ascii_lowercase())
        {
            return Err(EngineError::InvalidInput);
        }
    }
    for connector in &manifest.connectors {
        if reserved.contains(&connector.database_filename.to_ascii_lowercase())
            || connector.transform.as_ref().is_some_and(|t| {
                reserved.contains(&t.analytics_database_filename.to_ascii_lowercase())
            })
        {
            return Err(EngineError::InvalidInput);
        }
    }
    Ok(())
}

fn ready_sources(manifest: &StoreManifest) -> Result<Vec<Source<'_>>, EngineError> {
    let spec = &manifest.store_views;
    let mut aliases = HashSet::from(
        [
            "store_catalog",
            "memory",
            "temp",
            "system",
            "main",
            "information_schema",
            "pg_catalog",
        ]
        .map(String::from),
    );
    if spec.mode == StoreViewsMode::SnapshotCopy {
        aliases.insert(catalog_name(Path::new(&spec.snapshot_filename))?.to_ascii_lowercase());
    }
    let mut sources = Vec::new();
    for connector in manifest
        .enabled_connectors()
        .filter(|c| c.transform.is_some())
    {
        let path = analytics_path(manifest, connector)?;
        refuse_symlink_components(&path)?;
        if !path.try_exists()? {
            continue;
        }
        check_source(&path)?;
        let alias = spec
            .schema_map
            .iter()
            .find(|(name, _)| name == &connector.name)
            .map_or(connector.name.as_str(), |(_, alias)| alias.as_str());
        if alias.len() > 63
            || !valid_name(alias, false)
            || !aliases.insert(alias.to_ascii_lowercase())
        {
            return Err(EngineError::InvalidInput);
        }
        sources.push(Source {
            connector,
            alias,
            path,
        });
    }
    Ok(sources)
}

fn attach(path: &Path, alias: &str) -> Result<String, EngineError> {
    Ok(format!(
        "ATTACH {} AS {} (READ_ONLY);\n",
        literal(path)?,
        ident(alias)
    ))
}

fn write_catalog(
    db: &Connection,
    ledger: &SyncLedger,
    sources: &[Source<'_>],
) -> Result<(), EngineError> {
    db.execute_batch(
        "CREATE TABLE main.store_catalog (
        connector_name VARCHAR PRIMARY KEY, provider VARCHAR, schema_alias VARCHAR,
        analytics_db_path VARCHAR, last_sync_completed_utc VARCHAR, last_receipt_sha256 VARCHAR,
        last_transform_completed_utc VARCHAR, last_parity_status VARCHAR, updated_at_utc VARCHAR
    )",
    )?;
    let now = py_isoformat_utc(&Utc::now());
    let mut insert =
        db.prepare("INSERT INTO main.store_catalog VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)")?;
    for source in sources {
        let state = ledger.get_connector_state(&source.connector.name)?;
        let state = state.as_ref();
        insert.execute(params![
            source.connector.name,
            source.connector.provider,
            source.alias,
            source.path.to_str().ok_or(EngineError::InvalidInput)?,
            state.and_then(|s| s.last_sync_completed_utc.as_deref()),
            state.and_then(|s| s.last_receipt_sha256.as_deref()),
            state.and_then(|s| s.last_transform_completed_utc.as_deref()),
            state.and_then(|s| s.last_parity_status.as_deref()),
            now,
        ])?;
    }
    Ok(())
}

fn copy_relations(db: &Connection, source: &Source<'_>, target: &str) -> Result<(), EngineError> {
    let schema = format!("{}.{}", ident(target), ident(source.alias));
    db.execute_batch(&format!("CREATE SCHEMA {schema}"))?;
    let catalog = catalog_name(&source.path)?;
    // Archway bookkeeping (erasure registries, worklists, cursor state) never leaves
    // its source database.
    let mut statement = db.prepare(
        "SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = ? AND NOT internal
           AND NOT starts_with(lower(table_name), '_archway_')
         UNION ALL
         SELECT schema_name, view_name FROM duckdb_views() WHERE database_name = ? AND NOT internal
           AND NOT starts_with(lower(view_name), '_archway_')"
    )?;
    let relations = statement
        .query_map([catalog, catalog], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    for (original_schema, name) in relations {
        let name = ident(&name);
        // Deliberately fail the entire refresh on duplicate names across schemas.
        db.execute_batch(&format!(
            "CREATE TABLE {schema}.{name} AS SELECT * FROM {}.{}.{name}",
            ident(catalog),
            ident(&original_schema)
        ))?;
    }
    Ok(())
}

pub fn refresh_store_views(
    manifest: &StoreManifest,
    ledger: &SyncLedger,
) -> Result<StoreViewsReport, EngineError> {
    let spec = &manifest.store_views;
    if !spec.enabled {
        return Ok(StoreViewsReport {
            status: "skipped",
            reason: Some("disabled"),
            mode: None,
            connectors: None,
        });
    }
    validate_outputs(manifest)?;
    ensure_destination_enabled(&manifest.destination)?;
    let DestinationSpec::DuckDb {
        analytics_subdir, ..
    } = &manifest.destination
    else {
        return Err(EngineError::InvalidInput);
    };
    if Path::new(analytics_subdir).file_name() != Some(analytics_subdir.as_ref()) {
        return Err(EngineError::InvalidInput);
    }
    let directory = manifest.work_root.join(analytics_subdir);
    let catalog = directory.join(&spec.catalog_filename);
    let snapshot = directory.join(&spec.snapshot_filename);
    let script = directory.join(&spec.attach_sql_filename);
    for output in [&catalog, &snapshot, &script] {
        refuse_symlink_components(output)?;
        if output.try_exists()? && !output.is_file() {
            return Err(EngineError::InvalidInput);
        }
    }
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&directory)?;
    let _lock = OperationLock::acquire_exclusive(&catalog, Duration::from_secs(60))?;
    let sources = ready_sources(manifest)?;
    const DISABLE_EXTERNAL: &str = "SET enable_external_access = false;\n";
    // One explicit transaction per staged file (one commit, then one CHECKPOINT).
    let stage = StageOptions {
        threads: default_stage_threads(),
        single_transaction: true,
    };
    match spec.mode {
        StoreViewsMode::BootstrapSql => {
            let mut sql = attach(&catalog, "store_catalog")?;
            for source in &sources {
                sql.push_str(&attach(&source.path, source.alias)?);
            }
            sql.push_str(DISABLE_EXTERNAL);
            stage_database_with(
                &catalog,
                stage,
                |db| db.execute_batch(DISABLE_EXTERNAL).map_err(Into::into),
                |db| write_catalog(db, ledger, &sources),
            )?;
            atomic_write_0600(&script, sql.as_bytes())?;
        }
        StoreViewsMode::SnapshotCopy => {
            stage_database_with(
                &snapshot,
                stage,
                |db| {
                    // Persisted views may refer to their original catalog by name.
                    for source in &sources {
                        db.execute_batch(&attach(&source.path, catalog_name(&source.path)?)?)?;
                    }
                    db.execute_batch(DISABLE_EXTERNAL).map_err(Into::into)
                },
                |db| {
                    write_catalog(db, ledger, &sources)?;
                    let target = catalog_name(&snapshot)?;
                    for source in &sources {
                        copy_relations(db, source, target)?;
                    }
                    Ok(())
                },
            )?;
        }
    }
    Ok(StoreViewsReport {
        status: "ok",
        reason: None,
        mode: Some(spec.mode),
        connectors: Some(sources.iter().map(|s| s.connector.name.clone()).collect()),
    })
}
