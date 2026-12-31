//! Synthetic, deterministic fixtures. No real customer data and no credentials.
use archway_data_core::pyfmt::sha256_hex;
use archway_data_manifest::{StoreManifest, parse_manifest_bytes};
use duckdb::Connection;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

/// A canonical (symlink-free) scratch root; macOS `/var` is a symlink.
pub struct Scratch {
    _dir: tempfile::TempDir,
    pub root: PathBuf,
}

pub fn scratch() -> Result<Scratch, String> {
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let root = dir.path().canonicalize().map_err(|e| e.to_string())?;
    Ok(Scratch { _dir: dir, root })
}

pub fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

/// `archway.sync-manifest/2` with one `dlt_source` connector per name, each with a
/// transform (`dbt_package = "bench"`) and a DuckDB destination.
pub fn manifest(
    root: &Path,
    connectors: &[&str],
    store_mode: &str,
) -> Result<StoreManifest, String> {
    let doc = manifest_document(root, connectors, store_mode)?;
    parse_manifest_bytes(&serde_json::to_vec(&doc).map_err(err)?).map_err(err)
}

pub(crate) fn manifest_document(
    root: &Path,
    connectors: &[&str],
    store_mode: &str,
) -> Result<Value, String> {
    let exe = std::env::current_exe().map_err(err)?;
    let connector = |name: &str| {
        json!({
            "name":name, "provider":"dlt_source","kind":"dlt_source",
            "source":{"entrypoint":{"mode":"module","module":"synthetic"},"args_template":[],"readonly_asserted":true},
            "consumer_id":"bench","account_id":"synthetic","pipeline_name":name,"dataset_name":"src",
            "database_filename":format!("raw_{name}.duckdb"),"schedule":{"interval_seconds":600},
            "incremental":{"lookback_days":1},
            "transform":{"dbt_package":"bench","analytics_database_filename":format!("{name}.duckdb")}
        })
    };
    Ok(json!({
        "schema":"archway.sync-manifest/2","merchant_id":"bench",
        "work_root":root.join("work"),"state_root":root.join("state"),"receipt_dir":root.join("receipts"),
        "dbt_packages_repo":root,"dbt_python":exe,"default_venv_python":exe,
        "connectors":connectors.iter().map(|c| connector(c)).collect::<Vec<_>>(),
        "store_views":{"enabled":true,"mode":store_mode}
    }))
}

/// Raw commerce DB: `orders` (n rows), `customers` (n/10), `line_items` (2n).
pub fn commerce_raw_db(path: &Path, orders: usize) -> Result<(), String> {
    let customers = (orders / 10).max(1);
    let con = Connection::open(path).map_err(err)?;
    con.execute_batch(&format!(
        "CREATE TABLE customers AS
           SELECT i::INTEGER AS customer_id,
                  ['retail','wholesale','vip','staff'][1 + i % 4] AS segment,
                  ['US','CA','GB','DE','AU'][1 + (i * 7) % 5] AS country
           FROM range({customers}) t(i);
         CREATE TABLE orders AS
           SELECT i::BIGINT AS order_id,
                  ((i * 7919) % {customers})::INTEGER AS customer_id,
                  ['paid','refunded','pending','shipped','cancelled'][1 + (i * 31) % 5] AS status,
                  (((i * 104729) % 50000) / 100.0)::DECIMAL(12,2) AS total,
                  TIMESTAMP '2026-01-01' + to_seconds(((i * 6151) % 31536000)::BIGINT) AS created_at
           FROM range({orders}) t(i);
         CREATE TABLE line_items AS
           SELECT (i // 2)::BIGINT AS order_id,
                  'SKU-' || ((i * 13) % 200) AS sku,
                  (1 + i % 4)::INTEGER AS qty,
                  (((i * 15485863) % 20000) / 100.0)::DECIMAL(12,2) AS price
           FROM range({}) t(i);
         CHECKPOINT;",
        orders * 2
    ))
    .map_err(err)
}

fn node(name: &str, schema: &str, materialized: &str, sql: &str, promote: bool) -> Value {
    json!({
        "unique_id":format!("model.bench.{name}"),"name":name,"alias":name,"schema":schema,
        "materialized":materialized,"compiled_sql":sql,"sql_sha256":sha256_hex(sql.as_bytes()),
        "promote_to_table":promote
    })
}

/// A synthetic `archway.compiled-dag/1` with 3 or 30 models over [`commerce_raw_db`].
pub fn commerce_dag(models: usize, cache_key: &str) -> Value {
    let mut nodes = vec![node(
        "stg_orders",
        "staging",
        "view",
        "SELECT order_id, customer_id, status, total, created_at FROM raw_db.main.orders",
        true,
    )];
    if models == 3 {
        nodes.push(node(
            "customer_revenue",
            "marts",
            "table",
            "SELECT customer_id, count(*) AS orders, sum(total) AS revenue FROM staging.stg_orders GROUP BY customer_id",
            false,
        ));
        nodes.push(node(
            "daily_revenue",
            "marts",
            "view",
            "SELECT date_trunc('day', created_at) AS day, sum(total) AS revenue FROM staging.stg_orders GROUP BY 1",
            false,
        ));
    } else {
        nodes.push(node(
            "stg_customers",
            "staging",
            "view",
            "SELECT customer_id, segment, country FROM raw_db.main.customers",
            true,
        ));
        nodes.push(node(
            "stg_line_items",
            "staging",
            "view",
            "SELECT order_id, sku, qty, price, qty * price AS line_total FROM raw_db.main.line_items",
            true,
        ));
        let mut i = 0;
        while nodes.len() < models {
            let k = i / 3;
            let (name, materialized, sql) = match i % 3 {
                0 => (
                    format!("rev_status_{k}"),
                    "table",
                    format!(
                        "SELECT status, count(*) AS n, sum(total) AS revenue, avg(total) AS aov \
                         FROM staging.stg_orders WHERE total >= {} GROUP BY status",
                        k * 25
                    ),
                ),
                1 => (
                    format!("rev_segment_{k}"),
                    "table",
                    format!(
                        "SELECT c.segment, c.country, count(*) AS n, sum(o.total) AS revenue \
                         FROM staging.stg_orders o JOIN staging.stg_customers c USING (customer_id) \
                         WHERE o.customer_id % 9 = {k} GROUP BY c.segment, c.country"
                    ),
                ),
                _ => (
                    format!("sku_{k}"),
                    "view",
                    format!(
                        "SELECT sku, sum(qty) AS units, sum(line_total) AS gross \
                         FROM staging.stg_line_items WHERE order_id % 9 = {k} GROUP BY sku"
                    ),
                ),
            };
            nodes.push(node(&name, "marts", materialized, &sql, false));
            i += 1;
        }
    }
    json!({
        "schema":"archway.compiled-dag/1","cache_key":cache_key,"dbt_package":"bench",
        "dbt_package_sha256":sha256_hex(b"synthetic bench package"),"duckdb_version":"1",
        "standalone_analytics_db":true,"raw_attach_alias":"raw_db","nodes":nodes
    })
}

/// Row count of every model in a built analytics DB, in DAG order.
pub fn model_row_counts(db: &Path, dag: &Value) -> Result<Vec<i64>, String> {
    let con = Connection::open_with_flags(
        db,
        duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)
            .map_err(err)?,
    )
    .map_err(err)?;
    let mut counts = Vec::new();
    for node in dag["nodes"].as_array().ok_or("dag nodes")? {
        let sql = format!(
            "SELECT count(*) FROM \"{}\".\"{}\"",
            node["schema"].as_str().ok_or("schema")?,
            node["alias"].as_str().ok_or("alias")?
        );
        counts.push(con.query_row(&sql, [], |r| r.get(0)).map_err(err)?);
    }
    Ok(counts)
}
