use std::collections::HashMap;
use std::os::unix::fs::DirBuilderExt;
use std::time::{Duration, Instant};

use archway_data_core::{OperationLock, refuse_symlink_components};
use archway_data_manifest::{ConnectorSpec, StoreManifest, connector_db_path};
use archway_data_ops::{NativeSpec, rest_options};
use archway_data_rest::RestSourceExecutor;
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
    let source = NativeSpec::load(connector)
        .map_err(|e| e.to_string())?
        .ok_or("expected a native source")?;
    let names = source.env_names();
    if names
        .iter()
        .copied()
        .chain(connector.required_env.iter().map(String::as_str))
        .any(|key| env.get(key).is_none_or(|v| v.trim().is_empty()))
    {
        return Err("missing source credentials".into());
    }
    let scoped = names
        .into_iter()
        .map(|key| (key.to_owned(), env[key].clone()))
        .collect();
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
            let receipt = handle
                .block_on(RestSourceExecutor::sync(
                    &spec,
                    &scoped,
                    &path,
                    &connector.dataset_name,
                    rest_options(env),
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
