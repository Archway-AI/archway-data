//! Run with ARCHWAY_SYNC_MANIFEST set in the tenant's scoped launcher.
#![forbid(unsafe_code)]

use archway_data_manifest::load_manifest;
use archway_data_ops::HealthOptions;
use archway_data_ui::{DEFAULT_UI_ADDR, serve};
use std::{env, path::PathBuf};

#[tokio::main]
async fn main() -> Result<(), String> {
    let path = env::var_os("ARCHWAY_SYNC_MANIFEST").ok_or("Set ARCHWAY_SYNC_MANIFEST")?;
    let manifest =
        load_manifest(&PathBuf::from(path)).map_err(|_| "Cannot load tenant manifest")?;
    let thresholds = [
        "ARCHWAY_HEALTH_MAX_FAILURES",
        "ARCHWAY_HEALTH_MAX_LAG_SECONDS",
    ]
    .into_iter()
    .filter_map(|name| env::var(name).ok().map(|value| (name.to_owned(), value)))
    .collect();
    let options = HealthOptions::from_env(&thresholds)?;
    serve(manifest, options, DEFAULT_UI_ADDR.parse().unwrap(), false)
        .await
        .map_err(|_| format!("Cannot serve dashboard at {DEFAULT_UI_ADDR}"))
}
