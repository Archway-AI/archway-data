use archway_data_manifest::{StoreManifest, parse_manifest_bytes};
use serde_json::json;
use std::path::Path;

pub fn manifest(root: &Path) -> StoreManifest {
    let connector = |name: &str| {
        json!({
            "name":name, "provider":"dlt_source","kind":"dlt_source",
            "source":{"entrypoint":{"mode":"module","module":"mock"},"args_template":[],"readonly_asserted":true},
            "consumer_id":"test","account_id":"synthetic","pipeline_name":name,"dataset_name":"src",
            "database_filename":format!("raw_{name}.duckdb"),"schedule":{"interval_seconds":600},
            "incremental":{"lookback_days":1},
            "transform":{"dbt_package":"test","analytics_database_filename":format!("{name}.duckdb")}
        })
    };
    let exe = std::env::current_exe().unwrap();
    let doc = json!({
        "schema":"archway.sync-manifest/2","merchant_id":"test",
        "work_root":root.join("test's work"),"state_root":root.join("state"),"receipt_dir":root.join("receipts"),
        "dbt_packages_repo":root,"dbt_python":exe,"default_venv_python":exe,
        "connectors":[connector("first"),connector("second"),connector("missing")],
        "store_views":{"enabled":true,"mode":"bootstrap_sql","schema_map":{"first":"sales","second":"refunds"}}
    });
    parse_manifest_bytes(&serde_json::to_vec(&doc).unwrap()).unwrap()
}
