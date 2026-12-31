//! Synthetic fixtures (no real customer data or credentials).
#![allow(dead_code)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

/// A canonicalized temp dir (macOS `/var` is a symlink and would trip symlink refusal).
pub struct Scratch {
    _dir: tempfile::TempDir,
    pub root: PathBuf,
}

pub fn scratch() -> Scratch {
    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    Scratch { _dir: dir, root }
}

/// `orders` (4 rows, DECIMAL(12,2) amounts summing to 153.75) and `line_items` (6 rows),
/// plus a dlt bookkeeping table that default publishes must skip.
pub fn shop_db(path: &Path) {
    let con = duckdb::Connection::open(path).unwrap();
    con.execute_batch(
        "CREATE TABLE orders (
            order_id INTEGER NOT NULL,
            customer VARCHAR,
            amount DECIMAL(12,2) NOT NULL,
            ordered_at TIMESTAMP
        );
        INSERT INTO orders VALUES
            (1, 'synthetic-a', 25.50, TIMESTAMP '2026-01-01 10:00:00'),
            (2, 'synthetic-b', 40.25, TIMESTAMP '2026-01-02 11:30:00'),
            (3, NULL,          38.00, TIMESTAMP '2026-01-03 09:15:00'),
            (4, 'synthetic-d', 50.00, NULL);
        CREATE TABLE line_items (
            line_id BIGINT NOT NULL,
            order_id INTEGER NOT NULL,
            sku VARCHAR,
            qty SMALLINT,
            unit_price DECIMAL(12,2)
        );
        INSERT INTO line_items VALUES
            (10, 1, 'SKU-1', 1, 25.50),
            (11, 2, 'SKU-2', 1, 20.25),
            (12, 2, 'SKU-3', 2, 10.00),
            (13, 3, 'SKU-1', 1, 38.00),
            (14, 4, 'SKU-4', 5, 6.00),
            (15, 4, 'SKU-5', 2, 10.00);
        CREATE TABLE _dlt_loads (load_id VARCHAR);
        INSERT INTO _dlt_loads VALUES ('synthetic-load');",
    )
    .unwrap();
}

pub fn exec(path: &Path, sql: &str) {
    duckdb::Connection::open(path)
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

pub fn mode(path: &Path) -> u32 {
    fs::symlink_metadata(path).unwrap().permissions().mode() & 0o777
}

/// Every regular file under `root`, recursively.
pub fn files_under(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let p = entry.unwrap().path();
            let meta = fs::symlink_metadata(&p).unwrap();
            if meta.is_dir() {
                stack.push(p);
            } else {
                out.push(p);
            }
        }
    }
    out.sort();
    out
}

/// Run a scalar query against an in-memory DuckDB (test-side reader, unrestricted).
pub fn scalar_string(sql: &str) -> String {
    duckdb::Connection::open_in_memory()
        .unwrap()
        .query_row(sql, [], |r| r.get::<_, String>(0))
        .unwrap()
}

pub fn sql_path(p: &Path) -> String {
    format!("'{}'", p.display().to_string().replace('\'', "''"))
}
