use std::collections::HashMap;
use std::os::unix::fs::DirBuilderExt;
use std::time::{Duration, Instant};

use archway_data_core::{OperationLock, refuse_symlink_components};
use archway_data_manifest::{ConnectorSpec, StoreManifest, connector_db_path};
use archway_data_ops::NativeSpec;
use archway_data_rest::{DateWindow, RestSourceExecutor};
use chrono::NaiveDate;
use tokio::runtime::Handle;

pub(crate) struct NativeLoad {
    pub rows: u64,
    pub wall_ms: u64,
    pub truncated: bool,
}

pub(crate) fn sync(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
    handle: &Handle,
    lock_timeout: Duration,
) -> Result<NativeLoad, String> {
    load(manifest, connector, env, handle, lock_timeout, None)
}

/// Load one inclusive backfill window of a `rest_source`. `truncated` means the window
/// hit a page, record or parent cap and must be narrowed before it counts as complete.
pub(crate) fn backfill_chunk(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
    handle: &Handle,
    lock_timeout: Duration,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<NativeLoad, String> {
    load(
        manifest,
        connector,
        env,
        handle,
        lock_timeout,
        Some(DateWindow { start, end }),
    )
}

/// Refuse a `rest_source` whose streams cannot be backfilled by date window. Reads only
/// the spec file: no credentials, no raw database.
pub(crate) fn validate_backfill_spec(connector: &ConnectorSpec) -> Result<(), String> {
    let Some(NativeSpec::Rest(spec)) = NativeSpec::load(connector).map_err(|e| e.to_string())?
    else {
        return Err("only rest_source connectors support date-window backfill".into());
    };
    RestSourceExecutor::validate_backfill_spec(&spec).map_err(|e| e.to_string())
}

/// Whether a promotion error is the refusal to move a held cursor past completed coverage.
pub(crate) fn is_coverage_gap(error: &str) -> bool {
    error == archway_data_rest::RestError::CoverageGap.to_string()
}

/// Once completed chunks of a `rest_source` cover every day through `covered_through`
/// without a gap, advance each stream's live cursor to the highest cursor the backfill
/// loaded (never backwards). Individual chunks never move it, so an unfinished older chunk
/// is never skipped by incremental syncs, and a held cursor past `covered_through` is
/// refused rather than promoted.
pub(crate) fn promote_backfill_cursors(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    lock_timeout: Duration,
    covered_through: NaiveDate,
) -> Result<usize, String> {
    let Some(NativeSpec::Rest(spec)) = NativeSpec::load(connector).map_err(|e| e.to_string())?
    else {
        return Err("only rest_source connectors support date-window backfill".into());
    };
    let path = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    refuse_symlink_components(&path).map_err(|_| "unsafe raw database path")?;
    let _lock = OperationLock::acquire_exclusive(&path, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for writing")?;
    RestSourceExecutor::promote_backfill_cursors(
        &spec,
        &path,
        &connector.dataset_name,
        covered_through,
    )
    .map_err(|e| e.to_string())
}

/// Whether a `rest_source` raw database still holds backfill cursors awaiting promotion.
pub(crate) fn has_held_backfill_cursors(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    lock_timeout: Duration,
) -> Result<bool, String> {
    let path = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    refuse_symlink_components(&path).map_err(|_| "unsafe raw database path")?;
    let _lock = OperationLock::acquire_shared_readonly(&path, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for reading")?;
    RestSourceExecutor::has_held_backfill_cursors(&path, &connector.dataset_name)
        .map_err(|e| e.to_string())
}

fn load(
    manifest: &StoreManifest,
    connector: &ConnectorSpec,
    env: &HashMap<String, String>,
    handle: &Handle,
    lock_timeout: Duration,
    window: Option<DateWindow>,
) -> Result<NativeLoad, String> {
    let source = NativeSpec::load(connector)
        .map_err(|e| e.to_string())?
        .ok_or("expected a native source")?;
    if source
        .required_env_names()
        .into_iter()
        .chain(connector.required_env.iter().map(String::as_str))
        .any(|key| env.get(key).is_none_or(|v| v.trim().is_empty()))
    {
        return Err("missing source credentials".into());
    }
    if window.is_some() && !matches!(source, NativeSpec::Rest(_)) {
        return Err("only rest_source connectors support date-window backfill".into());
    }
    let scoped = source.scoped_env(env);
    let path = connector_db_path(manifest, connector).map_err(|e| e.to_string())?;
    refuse_symlink_components(&path).map_err(|_| "unsafe raw database path")?;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path.parent().ok_or("missing raw directory")?)
        .map_err(|_| "cannot create raw directory")?;
    let _lock = OperationLock::acquire_exclusive(&path, lock_timeout)
        .map_err(|_| "cannot lock raw DuckDB for writing")?;
    match source {
        NativeSpec::Rest(spec) => {
            let options = NativeSpec::checked_rest_options(env).map_err(|e| e.to_string())?;
            let receipt = handle
                .block_on(RestSourceExecutor::sync(
                    &spec,
                    &scoped,
                    &path,
                    &connector.dataset_name,
                    archway_data_rest::ExecutionOptions {
                        backfill_window: window,
                        ..options
                    },
                ))
                .map_err(|e| e.to_string())?;
            Ok(NativeLoad {
                rows: receipt.rows_loaded,
                wall_ms: receipt.wall_ms,
                truncated: receipt.streams.iter().any(|stream| stream.truncated),
            })
        }
        NativeSpec::Sql(spec) => {
            let started = Instant::now();
            let receipt = handle
                .block_on(archway_data_sql_source::sync_to_path(
                    &spec,
                    &scoped,
                    &path,
                    &connector.dataset_name,
                ))
                .map_err(|e| e.to_string())?;
            Ok(NativeLoad {
                rows: receipt.tables.iter().map(|t| t.rows_extracted).sum(),
                wall_ms: started.elapsed().as_millis() as u64,
                truncated: false,
            })
        }
    }
}
