#![forbid(unsafe_code)]
//! Native `rest_source` backfills at scale: sub-day bisection of a single overflowing day
//! and ledger chunks bound to the source spec and account they were completed under.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread;

use duckdb::Connection;
use serde_json::{Value, json};
use tempfile::TempDir;

const MANIFEST: &str = "store-manifest.json";
/// 2024-01-05T00:00:00Z
const DAY_START: i64 = 1_704_412_800;

fn cli(root: &Path, args: &[&str], code: i32) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .env_clear()
        .current_dir(root)
        .env("PATH", "")
        .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(
        output.status.code(),
        Some(code),
        "{args:?} {stdout} {stderr}"
    );
    serde_json::from_str(if stdout.is_empty() { &stderr } else { &stdout }).unwrap()
}

fn iso(epoch: i64) -> String {
    chrono::DateTime::from_timestamp(epoch, 0)
        .unwrap()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

fn decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            out.push(u8::from_str_radix(&text[i + 1..i + 3], 16).unwrap());
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

/// A loopback orders API filtering by `[updated_at_min, updated_at_max)`.
struct Shop {
    orders: Vec<(i64, String)>,
    windows: Mutex<Vec<(String, String)>>,
}

impl Shop {
    fn at(times: impl Iterator<Item = i64>) -> Arc<Self> {
        Arc::new(Shop {
            orders: times
                .enumerate()
                .map(|(i, t)| (1 + i as i64, iso(t)))
                .collect(),
            windows: Mutex::new(Vec::new()),
        })
    }

    fn respond(&self, query: &BTreeMap<String, String>) -> Value {
        let min = query.get("updated_at_min").map_or("", String::as_str);
        let max = query.get("updated_at_max").map_or("~", String::as_str);
        let limit: usize = query["limit"].parse().unwrap();
        let page: usize = query["page"].parse().unwrap();
        if page == 1 {
            self.windows
                .lock()
                .unwrap()
                .push((min.to_owned(), max.to_owned()));
        }
        let rows: Vec<Value> = self
            .orders
            .iter()
            .filter(|(_, t)| min <= t.as_str() && t.as_str() < max)
            .skip((page - 1) * limit)
            .take(limit)
            .map(|(id, t)| json!({"id": id, "updated_at": t, "total_price": "1.00"}))
            .collect();
        json!({ "orders": rows })
    }

    fn serve(self: &Arc<Self>) -> String {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let shop = Arc::clone(self);
        thread::spawn(move || {
            for socket in listener.incoming() {
                let Ok(mut socket) = socket else { break };
                let mut lines = BufReader::new(&socket).lines();
                let Some(Ok(head)) = lines.next() else {
                    continue;
                };
                while lines.next().is_some_and(|l| l.is_ok_and(|l| !l.is_empty())) {}
                let target = head.split(' ').nth(1).unwrap_or_default().to_owned();
                let raw = target.split_once('?').map_or("", |(_, q)| q);
                let query: BTreeMap<String, String> = raw
                    .split('&')
                    .filter_map(|kv| kv.split_once('='))
                    .map(|(k, v)| (decode(k), decode(v)))
                    .collect();
                let data = shop.respond(&query).to_string();
                let _ = write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",
                    data.len()
                );
            }
        });
        url
    }

    fn take_windows(&self) -> Vec<(String, String)> {
        std::mem::take(&mut self.windows.lock().unwrap())
    }
}

fn write_spec(root: &Path, url: &str, page_size: u32, max_pages: u32) {
    let spec = json!({
        "schema": "archway.rest-source/2", "name": "shop", "base_url": url,
        "streams": [
            {"name": "orders", "path": "/admin/orders.json", "records_path": "orders",
             "primary_key": ["id"], "write_disposition": "merge",
             "incremental": {"cursor_field": "updated_at", "cursor_param": "updated_at_min",
                             "cursor_format": "iso8601"},
             "pagination": {"type": "page_number", "page_param": "page", "page_size_param": "limit",
                            "page_size": page_size, "start_page": 1},
             "max_pages": max_pages}
        ]
    });
    fs::write(root.join("source.json"), spec.to_string()).unwrap();
}

fn write_manifest(root: &Path, backfill: &Value, account_id: &str) {
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"] = json!([{
        "name": "shop", "kind": "rest_source", "provider": "shopify", "spec_path": "source.json",
        "dataset_name": "src_shop", "database_filename": "shop.duckdb", "account_id": account_id,
        "schedule": {"interval_seconds": 600}, "backfill": backfill
    }]);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    cli(root, &["validate", "--manifest", MANIFEST], 0);
}

fn project(url: &str, page_size: u32, max_pages: u32, backfill: &Value) -> (TempDir, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    cli(&root, &["init", "--dir", "."], 0);
    write_spec(&root, url, page_size, max_pages);
    write_manifest(&root, backfill, "shop");
    (tmp, root)
}

fn scalar(root: &Path, sql: &str) -> i64 {
    Connection::open(root.join("work/duckdb/shop.duckdb"))
        .unwrap()
        .query_row(sql, [], |r| r.get(0))
        .unwrap()
}

fn staged_files(root: &Path) -> Vec<String> {
    fs::read_dir(root.join("work/duckdb"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".staging.") || n.contains(".resume."))
        .collect()
}

#[test]
fn fifteen_thousand_orders_on_one_day_bisect_below_a_day_and_load_exactly() {
    const ORDERS: i64 = 15_001;
    // Evenly spread over 2024-01-05 against a 10,000-row window cap (250 x 40 pages):
    // the whole day truncates, each 12-hour half fits.
    let shop = Shop::at((0..ORDERS).map(|i| DAY_START + i * 86_400 / ORDERS));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-05", "end_date": "2024-01-05",
                          "chunk_days": 1, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 250, 40, &backfill);

    let result = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    let row = &result["connectors"][0];
    assert_eq!(row["status"], "ok", "{row}");
    assert_eq!(row["chunks_failed_this_run"], 0);
    assert_eq!(row["progress"]["completed"], row["progress"]["total"]);

    assert_eq!(
        scalar(&root, "SELECT count(*) FROM src_shop.orders"),
        ORDERS
    );
    assert_eq!(
        scalar(&root, "SELECT count(DISTINCT id) FROM src_shop.orders"),
        ORDERS
    );
    // The full day was tried, then two half-open 12-hour intervals covering it exactly.
    let windows = shop.take_windows();
    assert_eq!(
        windows,
        [
            ("2024-01-05T00:00:00Z".into(), "2024-01-06T00:00:00Z".into()),
            ("2024-01-05T00:00:00Z".into(), "2024-01-05T12:00:00Z".into()),
            ("2024-01-05T12:00:00Z".into(), "2024-01-06T00:00:00Z".into()),
        ]
    );
    assert!(staged_files(&root).is_empty());

    // A rerun has nothing left to do.
    let rerun = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(rerun["connectors"][0]["chunks_completed_this_run"], 0);
    assert!(shop.take_windows().is_empty());
}

#[test]
fn a_changed_spec_or_account_invalidates_completed_chunks() {
    // One order at noon on each of three days.
    let shop = Shop::at((0..3).map(|d| DAY_START + d * 86_400 + 43_200));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-05", "end_date": "2024-01-07",
                          "chunk_days": 1, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 250, 10, &backfill);
    let run = || cli(&root, &["backfill", "--manifest", MANIFEST], 0)["connectors"][0].clone();

    assert_eq!(run()["chunks_completed_this_run"], 3);
    assert_eq!(shop.take_windows().len(), 3);
    // Unchanged spec and account: the completed chunks stand.
    assert_eq!(run()["chunks_completed_this_run"], 0);
    assert!(shop.take_windows().is_empty());

    // Editing the source spec re-plans every chunk under the new spec.
    write_spec(&root, &url, 100, 10);
    let row = run();
    assert_eq!(row["chunks_completed_this_run"], 3, "{row}");
    assert_eq!(shop.take_windows().len(), 3);
    assert_eq!(run()["chunks_completed_this_run"], 0);

    // So does pointing the connector at another account.
    write_manifest(&root, &backfill, "other-account");
    assert_eq!(run()["chunks_completed_this_run"], 3);
    assert_eq!(shop.take_windows().len(), 3);
    assert_eq!(run()["chunks_completed_this_run"], 0);
    assert_eq!(scalar(&root, "SELECT count(*) FROM src_shop.orders"), 3);
}
