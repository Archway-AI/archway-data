#![forbid(unsafe_code)]
//! Native `rest_source` date-window backfills against a loopback Shopify-like API:
//! automatic bisection of truncated windows, convergence, and crash recovery.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use duckdb::Connection;
use serde_json::{Value, json};
use tempfile::TempDir;

const MANIFEST: &str = "store-manifest.json";
/// 2024-01-01T00:00:00Z .. 2024-03-31T23:59:59Z
const EPOCH_START: i64 = 1_704_067_200;
const SPAN_SECONDS: i64 = 91 * 86_400;
const LINES_PER_ORDER: i64 = 2;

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
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                out.push(u8::from_str_radix(&text[i + 1..i + 3], 16).unwrap());
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).unwrap()
}

/// A deterministic shop whose orders are spread evenly over Q1 2024.
struct Shop {
    orders: Vec<(i64, String)>,
    /// Line-item requests for orders with an id at or above this value return 404.
    fail_children_from: AtomicI64,
    /// Serve every order after `updated_at_min`, like an API without an upper-bound filter.
    ignore_upper_bound: AtomicBool,
    /// Only orders with an id below this value exist yet.
    visible_below: AtomicI64,
    requests: Mutex<Vec<(String, BTreeMap<String, String>)>>,
    /// Run once, on the next order page request, before it is answered.
    on_orders: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Shop {
    fn evenly(count: i64) -> Self {
        let step = SPAN_SECONDS / (count + 1);
        Self::at((1..=count).map(|i| EPOCH_START + i * step))
    }

    fn at(times: impl Iterator<Item = i64>) -> Self {
        Shop {
            orders: times
                .enumerate()
                .map(|(i, t)| (1000 + i as i64, iso(t)))
                .collect(),
            fail_children_from: AtomicI64::new(i64::MAX),
            ignore_upper_bound: AtomicBool::new(false),
            visible_below: AtomicI64::new(i64::MAX),
            requests: Mutex::new(Vec::new()),
            on_orders: Mutex::new(None),
        }
    }

    fn order(&self, id: i64, updated: &str) -> Value {
        json!({
            "id": id, "name": format!("#{id}"), "updated_at": updated,
            "total_price": format!("{}.{:02}", id % 500, id % 100),
            "financial_status": if id % 3 == 0 { "refunded" } else { "paid" },
        })
    }

    fn respond(&self, path: &str, query: &BTreeMap<String, String>) -> (u16, Value) {
        if path == "/admin/orders.json" {
            if let Some(hook) = self.on_orders.lock().unwrap().take() {
                hook();
            }
            let min = query.get("updated_at_min").map_or("", String::as_str);
            let max = match query.get("updated_at_max") {
                Some(max) if !self.ignore_upper_bound.load(Ordering::SeqCst) => max.as_str(),
                _ => "~",
            };
            let limit: usize = query["limit"].parse().unwrap();
            let page: usize = query["page"].parse().unwrap();
            let visible = self.visible_below.load(Ordering::SeqCst);
            let rows: Vec<Value> = self
                .orders
                .iter()
                .filter(|(id, _)| *id < visible)
                .filter(|(_, t)| min <= t.as_str() && t.as_str() <= max)
                .skip((page - 1) * limit)
                .take(limit)
                .map(|(id, t)| self.order(*id, t))
                .collect();
            return (200, json!({ "orders": rows }));
        }
        let id: i64 = path
            .strip_prefix("/admin/orders/")
            .and_then(|p| p.strip_suffix("/line_items.json"))
            .unwrap()
            .parse()
            .unwrap();
        if id >= self.fail_children_from.load(Ordering::SeqCst) {
            return (404, json!({"errors": "Not Found"}));
        }
        let lines: Vec<Value> = (1..=LINES_PER_ORDER)
            .map(|n| json!({"id": id * 10 + n, "quantity": n, "sku": format!("SKU-{n}")}))
            .collect();
        (200, json!({ "line_items": lines }))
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
                let (path, raw) = target.split_once('?').unwrap_or((&target, ""));
                let query: BTreeMap<String, String> = raw
                    .split('&')
                    .filter_map(|kv| kv.split_once('='))
                    .map(|(k, v)| (decode(k), decode(v)))
                    .collect();
                let (status, body) = shop.respond(path, &query);
                shop.requests.lock().unwrap().push((path.to_owned(), query));
                let data = body.to_string();
                let _ = write!(
                    socket,
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",
                    data.len()
                );
            }
        });
        url
    }

    fn take_requests(&self) -> Vec<(String, BTreeMap<String, String>)> {
        std::mem::take(&mut self.requests.lock().unwrap())
    }
}

fn project(url: &str, page_size: u32, max_pages: u32, backfill: Value) -> (TempDir, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    cli(&root, &["init", "--dir", "."], 0);
    let spec = json!({
        "schema": "archway.rest-source/2", "name": "shop", "base_url": url,
        "streams": [
            {"name": "orders", "path": "/admin/orders.json", "records_path": "orders",
             "primary_key": ["id"], "write_disposition": "merge",
             "incremental": {"cursor_field": "updated_at", "cursor_param": "updated_at_min",
                             "cursor_format": "iso8601"},
             "pagination": {"type": "page_number", "page_param": "page", "page_size_param": "limit",
                            "page_size": page_size, "start_page": 1},
             "max_pages": max_pages},
            {"name": "order_line_items", "path": "/admin/orders/{order_id}/line_items.json",
             "records_path": "line_items", "primary_key": ["id"], "write_disposition": "merge",
             "parent_stream": {"stream": "orders", "parent_key": "id", "placeholder": "order_id",
                               "inject_field": "order_id", "max_parents": 600}}
        ]
    });
    fs::write(root.join("source.json"), spec.to_string()).unwrap();
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"] = json!([{
        "name": "shop", "kind": "rest_source", "provider": "shopify", "spec_path": "source.json",
        "dataset_name": "src_shop", "database_filename": "shop.duckdb",
        "schedule": {"interval_seconds": 600}, "backfill": backfill
    }]);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    cli(&root, &["validate", "--manifest", MANIFEST], 0);
    (tmp, root)
}

fn q1(chunk_days: u32, order: &str) -> Value {
    json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-03-31",
           "chunk_days": chunk_days, "order": order})
}

fn db(root: &Path) -> Connection {
    Connection::open(root.join("work/duckdb/shop.duckdb")).unwrap()
}

fn scalar(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// Every loaded business column, in key order, without per-run extraction timestamps.
fn dump(root: &Path) -> String {
    let conn = db(root);
    let mut out = String::new();
    for (table, key) in [("orders", "id"), ("order_line_items", "id")] {
        let sql = format!(
            "SELECT to_json(t)::VARCHAR FROM (SELECT * EXCLUDE (_archway_extracted_at) \
             FROM src_shop.{table}) t ORDER BY {key}"
        );
        let mut stmt = conn.prepare(&sql).unwrap();
        for row in stmt.query_map([], |r| r.get::<_, String>(0)).unwrap() {
            out.push_str(&row.unwrap());
            out.push('\n');
        }
    }
    let cursors = "SELECT stream_name || '=' || coalesce(cursor_value, '') \
                   FROM src_shop._archway_rest_state \
                   WHERE NOT starts_with(stream_name, 'meta:') ORDER BY stream_name";
    let mut stmt = conn.prepare(cursors).unwrap();
    for row in stmt.query_map([], |r| r.get::<_, String>(0)).unwrap() {
        out.push_str(&row.unwrap());
        out.push('\n');
    }
    out
}

/// `(chunk_start, chunk_end, status, attempts)` for every ledger chunk.
fn chunks(root: &Path) -> Vec<(String, String, String, i64)> {
    let conn = rusqlite::Connection::open_with_flags(
        root.join("state")
            .join(archway_data_ledger::LEDGER_FILENAME),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT chunk_start, chunk_end, status, attempts FROM backfill_chunks \
             ORDER BY chunk_start, chunk_end",
        )
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn order_windows(requests: &[(String, BTreeMap<String, String>)]) -> Vec<(String, String)> {
    let mut windows: Vec<_> = requests
        .iter()
        .filter(|(path, q)| path == "/admin/orders.json" && q["page"] == "1")
        .map(|(_, q)| (q["updated_at_min"].clone(), q["updated_at_max"].clone()))
        .collect();
    windows.dedup();
    windows
}

#[test]
fn wide_history_bisects_truncated_windows_and_loads_every_order_and_child() {
    const ORDERS: i64 = 10_080;
    let shop = Arc::new(Shop::evenly(ORDERS));
    let url = shop.serve();
    // About 111 orders a day against a 500-order window cap: 30-day chunks must bisect to
    // four days before a window fits. Newest-first order proves older windows never
    // move the incremental cursor backwards.
    let (_tmp, root) = project(&url, 250, 2, q1(30, "newest_first"));
    let result = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    let row = &result["connectors"][0];
    assert_eq!(row["status"], "ok", "{row}");
    assert_eq!(row["chunks_failed_this_run"], 0);
    let split = row["chunks_split_this_run"].as_u64().unwrap();
    let completed = row["chunks_completed_this_run"].as_u64().unwrap();
    assert!(split >= 9, "{row}");
    assert_eq!(row["progress"]["completed"], row["progress"]["total"]);
    assert_eq!(row["progress"]["total"].as_u64(), Some(completed));

    // Zero missed rows, zero duplicates, every child attached to its order.
    let conn = db(&root);
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM src_shop.orders"),
        ORDERS
    );
    assert_eq!(
        scalar(&conn, "SELECT count(DISTINCT id) FROM src_shop.orders"),
        ORDERS
    );
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM src_shop.order_line_items"),
        ORDERS * LINES_PER_ORDER
    );
    assert_eq!(
        scalar(
            &conn,
            "SELECT count(*) FROM src_shop.orders o WHERE (SELECT count(*) \
             FROM src_shop.order_line_items l WHERE l.order_id = o.id) <> 2"
        ),
        0
    );
    // The incremental cursor only moves forward: it ends at the newest order.
    let cursor: String = conn
        .query_row(
            "SELECT cursor_value FROM src_shop._archway_rest_state WHERE stream_name = 'orders'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cursor, shop.orders.last().unwrap().1);
    drop(conn);

    // Every window was a bounded half-open day range, no window ran twice, and no chunk
    // was retried.
    let requests = shop.take_requests();
    let windows = order_windows(&requests);
    assert!(
        windows
            .iter()
            .all(|(lo, hi)| lo.ends_with("T00:00:00Z") && hi.ends_with("T00:00:00Z") && lo < hi)
    );
    let mut unique = windows.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), windows.len());
    assert_eq!(windows.len() as u64, split + completed);
    let ledger = chunks(&root);
    assert!(ledger.iter().all(|(_, _, _, attempts)| *attempts == 1));
    assert_eq!(
        ledger.iter().filter(|c| c.2 == "split").count() as u64,
        split
    );
    // Truncated windows skip their child fan-out: each order's lines were fetched once.
    let child_requests = requests
        .iter()
        .filter(|(path, _)| path.ends_with("/line_items.json"))
        .count() as i64;
    assert_eq!(child_requests, ORDERS);

    // A rerun has nothing left to do.
    let rerun = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(rerun["connectors"][0]["chunks_completed_this_run"], 0);
    assert!(shop.take_requests().is_empty());
}

#[test]
fn a_single_day_that_still_overflows_fails_closed_without_looping() {
    // 120 orders in the same second against a 100-order window cap can never fit: the
    // day bisects down to one-minute intervals (12h, 6h, 3h, 1h, 15m, 1m) and then fails.
    let day = EPOCH_START + 4 * 86_400 + 3_600;
    let shop = Arc::new(Shop::at((0..120).map(|_| day)));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-08",
                          "chunk_days": 8, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 50, 2, backfill);
    for attempt in 1..=2 {
        let result = cli(&root, &["backfill", "--manifest", MANIFEST], 1);
        let row = &result["connectors"][0];
        assert_eq!(row["status"], "failed");
        assert_eq!(row["error"], "chunk_truncated");
        let failed: Vec<_> = chunks(&root)
            .into_iter()
            .filter(|c| c.2 == "failed")
            .collect();
        assert_eq!(
            failed,
            [(
                "2024-01-05".into(),
                "2024-01-05".into(),
                "failed".into(),
                attempt
            )]
        );
    }
    // A failed run never touches production: nothing was promoted at all, and the
    // completed days wait in the durable staging database.
    let dir = root.join("work/duckdb");
    assert!(!dir.join("shop.duckdb").exists());
    assert!(dir.join("shop.backfill.duckdb").is_file());
    assert!(dir.join("shop.backfill.json").is_file());
    // Days before the overflow completed; the bisection depth is bounded by log2(8).
    let ledger = chunks(&root);
    assert_eq!(ledger.iter().filter(|c| c.2 == "split").count(), 3);
    assert!(
        ledger
            .iter()
            .any(|c| c.0 == "2024-01-01" && c.2 == "completed")
    );
}

#[test]
fn interrupted_backfill_resumes_without_rerunning_completed_chunks() {
    const ORDERS: i64 = 900;
    let shop = Arc::new(Shop::evenly(ORDERS));
    let url = shop.serve();
    // This API ignores the upper bound: the window filter alone must drop later orders
    // while pagination still walks the unfiltered pages.
    shop.ignore_upper_bound.store(true, Ordering::SeqCst);
    let (_tmp, root) = project(&url, 250, 10, q1(30, "oldest_first"));
    let backfill = ["backfill", "--manifest", MANIFEST];

    // Stop after the first chunk.
    let first = cli(&root, &[&backfill[..], &["--max-chunks", "1"]].concat(), 0);
    assert_eq!(first["connectors"][0]["chunks_completed_this_run"], 1);
    let first_windows = order_windows(&shop.take_requests());
    assert_eq!(
        first_windows,
        [("2024-01-01T00:00:00Z".into(), "2024-01-31T00:00:00Z".into())]
    );

    // Crash inside the last chunk: its orders land but a child request fails.
    let march = shop
        .orders
        .iter()
        .find(|(_, t)| t.as_str() >= "2024-03-01")
        .unwrap()
        .0;
    shop.fail_children_from.store(march, Ordering::SeqCst);
    let crashed = cli(&root, &backfill, 1);
    let row = &crashed["connectors"][0];
    assert_eq!(row["status"], "failed");
    assert_eq!(row["chunks_completed_this_run"], 1);
    assert!(
        row["error"]
            .as_str()
            .unwrap()
            .starts_with("backfill_chunk_failed")
    );
    let windows = order_windows(&shop.take_requests());
    assert!(!windows.contains(&first_windows[0]));

    // Restart: only the failed chunk and the untouched last one run.
    shop.fail_children_from.store(i64::MAX, Ordering::SeqCst);
    let resumed = cli(&root, &backfill, 0);
    assert_eq!(resumed["connectors"][0]["chunks_completed_this_run"], 2);
    assert_eq!(
        order_windows(&shop.take_requests()),
        [
            ("2024-03-01T00:00:00Z".into(), "2024-03-31T00:00:00Z".into()),
            ("2024-03-31T00:00:00Z".into(), "2024-04-01T00:00:00Z".into())
        ]
    );
    // 30-day chunks over Q1 2024: Jan 1-30, Jan 31-Feb 29, Mar 1-30, Mar 31.
    let attempts: Vec<i64> = chunks(&root).into_iter().map(|c| c.3).collect();
    assert_eq!(attempts, [1, 1, 2, 1]);
    assert!(chunks(&root).iter().all(|c| c.2 == "completed"));

    // A clean, uninterrupted backfill of the same shop produces identical tables and cursor.
    let clean_shop = Arc::new(Shop::evenly(ORDERS));
    let clean_url = clean_shop.serve();
    let (_clean_tmp, clean_root) = project(&clean_url, 250, 10, q1(30, "oldest_first"));
    let clean = cli(&clean_root, &backfill, 0);
    assert_eq!(clean["connectors"][0]["chunks_completed_this_run"], 4);
    let (resumed_dump, clean_dump) = (dump(&root), dump(&clean_root));
    assert_eq!(
        resumed_dump.lines().count() as i64,
        ORDERS + ORDERS * LINES_PER_ORDER + 2
    );
    assert_eq!(resumed_dump, clean_dump);
}

fn cursor(root: &Path, stream: &str) -> Option<String> {
    db(root)
        .query_row(
            "SELECT cursor_value FROM src_shop._archway_rest_state WHERE stream_name = ?",
            [stream],
            |r| r.get(0),
        )
        .ok()
}

/// The durable backfill staging database, read-only (a bounded or failed run keeps its
/// completed chunks there instead of in production).
fn staged(root: &Path) -> Connection {
    read_only(&root.join("work/duckdb/shop.backfill.duckdb"))
}

fn staged_cursor(root: &Path, stream: &str) -> Option<String> {
    staged(root)
        .query_row(
            "SELECT cursor_value FROM src_shop._archway_rest_state WHERE stream_name = ?",
            [stream],
            |r| r.get(0),
        )
        .ok()
}

/// Seed the raw database with a live incremental cursor, as a regular sync would leave it.
fn seed_live_cursor(root: &Path, value: &str) {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let dir = root.join("work/duckdb");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .unwrap();
    let path = dir.join("shop.duckdb");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE SCHEMA src_shop;
         CREATE TABLE src_shop._archway_rest_state (
           stream_name VARCHAR PRIMARY KEY, cursor_value VARCHAR,
           updated_at_utc VARCHAR, rows_total BIGINT
         )",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO src_shop._archway_rest_state VALUES ('orders', ?, 'seed', 0)",
        [value],
    )
    .unwrap();
    drop(conn);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
}

#[test]
fn a_partial_backfill_never_moves_the_live_cursor_past_an_unfinished_chunk() {
    // One order at noon on each day of January 2024.
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    let shop = Arc::new(Shop::at((0..31).map(noon)));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-31",
                          "chunk_days": 1, "order": "newest_first"});
    let (_tmp, root) = project(&url, 250, 10, backfill);
    seed_live_cursor(&root, "2024-01-01T00:00:00Z");
    let backfill = ["backfill", "--manifest", MANIFEST];

    // Newest first: Jan 31 completes while Jan 1..30 are still pending.
    let first = cli(&root, &[&backfill[..], &["--max-chunks", "1"]].concat(), 0);
    assert_eq!(first["connectors"][0]["chunks_completed_this_run"], 1);
    assert_eq!(
        order_windows(&shop.take_requests()),
        [("2024-01-31T00:00:00Z".into(), "2024-02-01T00:00:00Z".into())]
    );
    // The live cursor must not jump to Jan 31, or incremental syncs would skip Jan 2..30.
    // A bounded run never replaces production: the chunk waits in the staging database.
    let prod = root.join("work/duckdb/shop.duckdb");
    let seeded = sha256(&prod);
    assert_eq!(
        staged_cursor(&root, "orders").as_deref(),
        Some("2024-01-01T00:00:00Z")
    );
    assert_eq!(
        staged_cursor(&root, "backfill:orders"),
        Some(iso(noon(30))),
        "the chunk's high-water mark is held for promotion"
    );
    assert_eq!(
        scalar(&staged(&root), "SELECT count(*) FROM src_shop.orders"),
        1
    );
    assert_eq!(sha256(&prod), seeded);

    // A few more chunks still leave a gap (Jan 2..27), so the cursor stays put.
    let more = cli(&root, &[&backfill[..], &["--max-chunks", "3"]].concat(), 0);
    assert_eq!(more["connectors"][0]["chunks_completed_this_run"], 3);
    assert_eq!(
        staged_cursor(&root, "orders").as_deref(),
        Some("2024-01-01T00:00:00Z")
    );
    assert_eq!(sha256(&prod), seeded);

    // Once Jan 1..30 finish too, the live cursor advances to the newest loaded order.
    let rest = cli(&root, &backfill, 0);
    let row = &rest["connectors"][0];
    assert_eq!(row["chunks_completed_this_run"], 27, "{row}");
    assert_eq!(row["progress"]["completed"], 31);
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(30))));
    assert_eq!(cursor(&root, "backfill:orders"), None);
    assert_eq!(
        scalar(&db(&root), "SELECT count(*) FROM src_shop.orders"),
        31
    );
}

#[test]
fn a_crash_between_the_duckdb_commit_and_the_ledger_update_converges() {
    const ORDERS: i64 = 300;
    let shop = Arc::new(Shop::evenly(ORDERS));
    let url = shop.serve();
    let (_tmp, root) = project(&url, 250, 10, q1(30, "oldest_first"));
    let backfill = ["backfill", "--manifest", MANIFEST];
    let first = cli(&root, &[&backfill[..], &["--max-chunks", "1"]].concat(), 0);
    assert_eq!(first["connectors"][0]["chunks_completed_this_run"], 1);
    let loaded = scalar(&staged(&root), "SELECT count(*) FROM src_shop.orders");
    assert!(loaded > 0);
    assert!(!root.join("work/duckdb/shop.duckdb").exists());

    // The chunk's rows are committed to DuckDB, but the process died before SQLite
    // recorded the chunk as completed: it is still `running`.
    let ledger = rusqlite::Connection::open(
        root.join("state")
            .join(archway_data_ledger::LEDGER_FILENAME),
    )
    .unwrap();
    let reset = ledger
        .execute(
            "UPDATE backfill_chunks SET status = 'running' WHERE chunk_start = '2024-01-01'",
            [],
        )
        .unwrap();
    assert_eq!(reset, 1);
    drop(ledger);

    // The rerun reclaims the interrupted chunk, reloads it idempotently and finishes.
    let resumed = cli(&root, &backfill, 0);
    let row = &resumed["connectors"][0];
    assert_eq!(row["status"], "ok", "{row}");
    assert_eq!(row["chunks_completed_this_run"], 4);
    let ledger = chunks(&root);
    assert!(ledger.iter().all(|c| c.2 == "completed"));
    assert_eq!(ledger.iter().map(|c| c.3).collect::<Vec<_>>(), [2, 1, 1, 1]);
    let conn = db(&root);
    assert_eq!(
        scalar(&conn, "SELECT count(DISTINCT id) FROM src_shop.orders"),
        ORDERS
    );
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM src_shop.orders"),
        ORDERS
    );
    drop(conn);

    // Identical to a clean, uninterrupted backfill.
    let clean_shop = Arc::new(Shop::evenly(ORDERS));
    let clean_url = clean_shop.serve();
    let (_clean_tmp, clean_root) = project(&clean_url, 250, 10, q1(30, "oldest_first"));
    cli(&clean_root, &backfill, 0);
    assert_eq!(dump(&root), dump(&clean_root));
}

fn set_backfill(root: &Path, backfill: Value) {
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"][0]["backfill"] = backfill;
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
}

#[test]
fn a_shortened_range_never_promotes_a_cursor_across_a_missing_day() {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    // One order at noon on each of Jan 2, 3 and 4 2024.
    let shop = Arc::new(Shop::at((1..4).map(noon)));
    let url = shop.serve();
    let range = |end: &str| {
        json!({"enabled": true, "start_date": "2024-01-02", "end_date": end,
               "chunk_days": 1, "order": "newest_first"})
    };
    let (_tmp, root) = project(&url, 250, 10, range("2024-01-04"));
    seed_live_cursor(&root, "2024-01-01T00:00:00Z");
    let backfill = ["backfill", "--manifest", MANIFEST];

    // Jan 4 completes first.
    let first = cli(&root, &[&backfill[..], &["--max-chunks", "1"]].concat(), 0);
    assert_eq!(first["connectors"][0]["chunks_completed_this_run"], 1);
    assert_eq!(staged_cursor(&root, "backfill:orders"), Some(iso(noon(3))));

    // The end date shrinks to Jan 2, dropping pending Jan 3 but keeping completed Jan 4.
    set_backfill(&root, range("2024-01-02"));
    let shortened = cli(&root, &backfill, 1);
    let row = &shortened["connectors"][0];
    assert_eq!(row["status"], "failed", "{row}");
    assert_eq!(row["chunks_completed_this_run"], 1);
    assert_eq!(row["progress"]["completed"], 2);
    assert_eq!(row["progress"]["total"], 2);
    let error = row["error"].as_str().unwrap();
    assert!(
        error
            .starts_with("backfill_coverage_gap: no completed chunk covers 2024-01-03..2024-01-03"),
        "{error}"
    );
    // Jan 4's cursor is never promoted over the unloaded Jan 3, and production is never
    // replaced while the gap stands.
    assert_eq!(
        cursor(&root, "orders").as_deref(),
        Some("2024-01-01T00:00:00Z")
    );
    assert_eq!(cursor(&root, "backfill:orders"), None);
    assert_eq!(
        staged_cursor(&root, "orders").as_deref(),
        Some("2024-01-01T00:00:00Z")
    );
    assert_eq!(staged_cursor(&root, "backfill:orders"), Some(iso(noon(3))));
    assert_eq!(
        scalar(&staged(&root), "SELECT count(*) FROM src_shop.orders"),
        2
    );

    // Restoring the range loads only Jan 3, then promotes.
    shop.take_requests();
    set_backfill(&root, range("2024-01-04"));
    let restored = cli(&root, &backfill, 0);
    assert_eq!(restored["connectors"][0]["chunks_completed_this_run"], 1);
    assert_eq!(
        order_windows(&shop.take_requests()),
        [("2024-01-03T00:00:00Z".into(), "2024-01-04T00:00:00Z".into())]
    );
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(3))));
    assert_eq!(cursor(&root, "backfill:orders"), None);
    assert_eq!(
        scalar(&db(&root), "SELECT count(*) FROM src_shop.orders"),
        3
    );
}

#[test]
fn the_daemon_finishes_an_interrupted_cursor_promotion() {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    let shop = Arc::new(Shop::at((0..5).map(noon)));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-05",
                          "chunk_days": 1, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 250, 10, backfill);
    seed_live_cursor(&root, "2024-01-01T00:00:00Z");
    let done = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(done["connectors"][0]["progress"]["completed"], 5);
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(4))));

    // The process stopped after the last chunk but before promotion: every chunk is
    // completed, the live cursor is still old, and the held cursor remains.
    let conn = db(&root);
    conn.execute_batch(&format!(
        "UPDATE src_shop._archway_rest_state SET cursor_value = '2024-01-01T00:00:00Z' \
         WHERE stream_name = 'orders';
         INSERT INTO src_shop._archway_rest_state VALUES ('backfill:orders', '{}', 'seed', 0)",
        iso(noon(4))
    ))
    .unwrap();
    drop(conn);
    // Keep the connector off the live-sync schedule so only the backfill path can act.
    let ledger = rusqlite::Connection::open(
        root.join("state")
            .join(archway_data_ledger::LEDGER_FILENAME),
    )
    .unwrap();
    ledger
        .execute(
            "UPDATE connector_state SET next_due_utc = '2999-01-01T00:00:00+00:00'",
            [],
        )
        .unwrap();
    drop(ledger);
    shop.take_requests();

    let daemon = cli(
        &root,
        &[
            "daemon",
            "--manifest",
            MANIFEST,
            "--max-ticks",
            "1",
            "--poll-interval",
            "0",
        ],
        0,
    );
    let runs = daemon["runs"].as_array().unwrap();
    assert!(
        runs.iter()
            .any(|r| r["mode"] == "backfill" && r["connectors_ok"] == 1),
        "{daemon}"
    );
    assert!(shop.take_requests().is_empty(), "promotion reloads nothing");
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(4))));
    assert_eq!(cursor(&root, "backfill:orders"), None);

    // With nothing held, the daemon no longer selects the finished connector.
    let idle = cli(
        &root,
        &[
            "daemon",
            "--manifest",
            MANIFEST,
            "--max-ticks",
            "1",
            "--poll-interval",
            "0",
        ],
        0,
    );
    assert!(
        idle["runs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["mode"] != "backfill"),
        "{idle}"
    );
}

#[test]
fn a_held_cursor_from_a_pruned_failed_chunk_is_never_promoted() {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    // One order at noon on each of Jan 2, 3 and 4 2024.
    let shop = Arc::new(Shop::at((1..4).map(noon)));
    let url = shop.serve();
    let range = |end: &str| {
        json!({"enabled": true, "start_date": "2024-01-02", "end_date": end,
               "chunk_days": 1, "order": "newest_first"})
    };
    // 1. The live cursor is at Jan 1 and Jan 2..4 backfill newest first.
    let (_tmp, root) = project(&url, 250, 10, range("2024-01-04"));
    seed_live_cursor(&root, "2024-01-01T00:00:00Z");
    let backfill = ["backfill", "--manifest", MANIFEST];

    // 2. Jan 4 commits its held cursor to the staging database...
    let first = cli(&root, &[&backfill[..], &["--max-chunks", "1"]].concat(), 0);
    assert_eq!(first["connectors"][0]["chunks_completed_this_run"], 1);
    assert_eq!(staged_cursor(&root, "backfill:orders"), Some(iso(noon(3))));
    // 3. ...but SQLite never records it, and its reclaimed retry fails.
    let ledger = rusqlite::Connection::open(
        root.join("state")
            .join(archway_data_ledger::LEDGER_FILENAME),
    )
    .unwrap();
    let reset = ledger
        .execute(
            "UPDATE backfill_chunks SET status = 'failed' \
             WHERE chunk_start = '2024-01-04'",
            [],
        )
        .unwrap();
    assert_eq!(reset, 1);
    drop(ledger);

    // 4. The end date shrinks to Jan 2, pruning pending Jan 3 and failed Jan 4.
    set_backfill(&root, range("2024-01-02"));
    shop.take_requests();
    // 5. Jan 2 completes, so the ledger alone reports complete coverage of Jan 2.
    let shortened = cli(&root, &backfill, 1);
    let row = &shortened["connectors"][0];
    assert_eq!(
        chunks(&root)
            .into_iter()
            .map(|c| (c.0, c.2))
            .collect::<Vec<_>>(),
        [("2024-01-02".to_owned(), "completed".to_owned())]
    );
    assert_eq!(
        order_windows(&shop.take_requests()),
        [("2024-01-02T00:00:00Z".into(), "2024-01-03T00:00:00Z".into())]
    );
    // 6. Promotion refuses: Jan 4's held cursor lies past Jan 2 and would skip Jan 3.
    assert_eq!(row["status"], "failed", "{row}");
    assert_eq!(row["chunks_completed_this_run"], 1);
    let error = row["error"].as_str().unwrap();
    assert!(error.starts_with("backfill_coverage_gap"), "{error}");
    assert_eq!(
        staged_cursor(&root, "orders").as_deref(),
        Some("2024-01-01T00:00:00Z")
    );
    assert_eq!(staged_cursor(&root, "backfill:orders"), Some(iso(noon(3))));
    assert_eq!(
        cursor(&root, "orders").as_deref(),
        Some("2024-01-01T00:00:00Z")
    );

    // Widening the range back queues Jan 3 and Jan 4; then the held cursor is covered.
    set_backfill(&root, range("2024-01-04"));
    let restored = cli(&root, &backfill, 0);
    let row = &restored["connectors"][0];
    assert_eq!(row["status"], "ok", "{row}");
    assert_eq!(row["chunks_completed_this_run"], 2);
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(3))));
    assert_eq!(cursor(&root, "backfill:orders"), None);
    assert_eq!(
        scalar(&db(&root), "SELECT count(*) FROM src_shop.orders"),
        3
    );
}

#[test]
fn an_incremental_child_is_refused_before_credentials_or_the_raw_database() {
    let shop = Arc::new(Shop::evenly(10));
    let url = shop.serve();
    let (_tmp, root) = project(&url, 250, 10, q1(30, "oldest_first"));
    // The child stream gets its own incremental cursor, which windows cannot bound.
    let spec_path = root.join("source.json");
    let mut spec: Value = serde_json::from_slice(&fs::read(&spec_path).unwrap()).unwrap();
    spec["streams"][1]["incremental"] = json!({"cursor_field": "updated_at",
        "cursor_param": "updated_at_min", "cursor_format": "iso8601"});
    fs::write(&spec_path, spec.to_string()).unwrap();
    // The connector needs a credential the environment does not provide.
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"][0]["required_env"] = json!(["SHOP_TOKEN"]);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    // An existing raw database.
    seed_live_cursor(&root, "2024-01-01T00:00:00Z");
    let raw_dir = root.join("work/duckdb");
    let raw = raw_dir.join("shop.duckdb");
    let listing = || {
        let mut names: Vec<_> = fs::read_dir(&raw_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let (bytes, modified, files) = (
        fs::read(&raw).unwrap(),
        fs::metadata(&raw).unwrap().modified().unwrap(),
        listing(),
    );

    let state = root.join("state");
    let ledger = state.join(archway_data_ledger::LEDGER_FILENAME);
    assert!(ledger.is_file(), "init created the ledger");
    let state_files = || {
        let mut files: Vec<(std::ffi::OsString, Vec<u8>)> = match fs::read_dir(&state) {
            Ok(dir) => dir
                .map(|e| e.unwrap())
                .filter(|e| e.file_type().unwrap().is_file())
                .map(|e| (e.file_name(), fs::read(e.path()).unwrap()))
                .collect(),
            Err(_) => Vec::new(),
        };
        files.sort();
        files
    };
    let before = state_files();

    let out = cli(&root, &["backfill", "--manifest", MANIFEST], 2);
    assert_eq!(out["status"], "error", "{out}");
    let error = out["error"].as_str().unwrap();
    assert!(
        error.starts_with("shop: backfill_spec_invalid")
            && error.contains("child stream with its own incremental cursor"),
        "{error}"
    );
    assert!(
        !out.to_string().contains("missing source credentials"),
        "{out}"
    );
    assert!(shop.take_requests().is_empty());
    assert_eq!(fs::read(&raw).unwrap(), bytes);
    assert_eq!(fs::metadata(&raw).unwrap().modified().unwrap(), modified);
    assert_eq!(listing(), files, "no WAL or lock file was created");
    assert_eq!(
        state_files(),
        before,
        "ledger, WAL and lock bytes are unchanged"
    );
}

/// `(chunk_start, completed sub-day intervals)` for every ledger chunk that recorded some.
fn chunk_intervals(root: &Path) -> Vec<(String, Vec<(String, String)>)> {
    let conn = rusqlite::Connection::open_with_flags(
        root.join("state")
            .join(archway_data_ledger::LEDGER_FILENAME),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT chunk_start, completed_intervals_json FROM backfill_chunks \
             WHERE completed_intervals_json IS NOT NULL ORDER BY chunk_start",
        )
        .unwrap();
    stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .unwrap()
        .map(|row| {
            let (start, json) = row.unwrap();
            (start, serde_json::from_str(&json).unwrap())
        })
        .collect()
}

fn instant(text: &str) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&chrono::Utc)
}

/// Opens a database read-only, so inspecting it never changes a byte.
fn read_only(path: &Path) -> Connection {
    let config = duckdb::Config::default()
        .access_mode(duckdb::AccessMode::ReadOnly)
        .unwrap();
    Connection::open_with_flags(path, config).unwrap()
}

fn sha256(path: &Path) -> String {
    use sha2::Digest;
    format!("{:x}", sha2::Sha256::digest(fs::read(path).unwrap()))
}

#[test]
fn a_failed_backfill_leaves_verified_production_untouched_and_the_resume_promotes_once() {
    const ORDERS: i64 = 500;
    let shop = Arc::new(Shop::evenly(ORDERS));
    let url = shop.serve();
    let (_tmp, root) = project(&url, 250, 10, q1(30, "oldest_first"));
    let dir = root.join("work/duckdb");
    let prod = dir.join("shop.duckdb");

    // A complete sync establishes a verified production generation while only the first
    // 250 orders exist.
    shop.visible_below.store(1000 + 250, Ordering::SeqCst);
    let synced = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    let ledger = || archway_data_ledger::SyncLedger::open_read_only(root.join("state")).unwrap();
    let verified = ledger().raw_generation("shop").unwrap().unwrap();
    assert!(verified.complete_sync_verified);
    let before = sha256(&prod);
    assert_eq!(verified.generation_sha256, before);

    // (a) Every order exists now. Chunks 1 (Jan 1-30) and 2 (Jan 31-Feb 29) complete,
    // then chunk 3 (Mar 1-30) fails on its line items.
    shop.visible_below.store(i64::MAX, Ordering::SeqCst);
    let march = shop
        .orders
        .iter()
        .find(|(_, t)| t.as_str() >= "2024-03-01")
        .unwrap()
        .0;
    shop.fail_children_from.store(march, Ordering::SeqCst);
    shop.take_requests();
    let failed = cli(&root, &["backfill", "--manifest", MANIFEST], 1);
    let row = &failed["connectors"][0];
    assert_eq!(row["status"], "failed", "{row}");
    assert_eq!(row["chunks_completed_this_run"], 2);
    // Production is byte-for-byte untouched and keeps its verified generation.
    assert_eq!(sha256(&prod), before);
    assert!(!dir.join("shop.duckdb.wal").exists());
    assert_eq!(ledger().raw_generation("shop").unwrap().unwrap(), verified);
    // Chunks 1 and 2 are durable in the ledger and the staging database.
    let statuses: Vec<String> = chunks(&root).into_iter().map(|c| c.2).collect();
    assert_eq!(statuses, ["completed", "completed", "failed", "pending"]);
    let staged = dir.join("shop.backfill.duckdb");
    let before_march = shop
        .orders
        .iter()
        .filter(|(_, t)| t.as_str() < "2024-03-01")
        .count() as i64;
    let conn = read_only(&staged);
    assert_eq!(
        scalar(
            &conn,
            "SELECT count(*) FROM src_shop.orders WHERE updated_at < '2024-03-01'"
        ),
        before_march
    );
    // Nothing of the failed chunk reached the staging database either.
    assert_eq!(
        scalar(
            &conn,
            &format!("SELECT count(*) FROM src_shop.order_line_items WHERE order_id >= {march}")
        ),
        0
    );
    drop(conn);
    let leftovers: Vec<String> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".staging.") || n.contains("retired"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");

    // (b) The resume reruns only chunk 3 and the untouched chunk 4, never chunks 1-2.
    shop.fail_children_from.store(i64::MAX, Ordering::SeqCst);
    shop.take_requests();
    let resumed = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(resumed["connectors"][0]["chunks_completed_this_run"], 2);
    let requests = shop.take_requests();
    assert_eq!(
        order_windows(&requests),
        [
            ("2024-03-01T00:00:00Z".into(), "2024-03-31T00:00:00Z".into()),
            ("2024-03-31T00:00:00Z".into(), "2024-04-01T00:00:00Z".into())
        ]
    );
    assert!(
        requests
            .iter()
            .filter(|(path, _)| path.ends_with("/line_items.json"))
            .all(|(path, _)| {
                let id: i64 = path
                    .trim_start_matches("/admin/orders/")
                    .trim_end_matches("/line_items.json")
                    .parse()
                    .unwrap();
                id >= march
            }),
        "chunks 1-2 were fetched again"
    );
    // The complete result was promoted once, atomically, on top of the verified sync.
    let promoted = ledger().raw_generation("shop").unwrap().unwrap();
    assert_eq!(promoted.source, "backfill");
    assert_eq!(promoted.generation_sha256, sha256(&prod));
    assert!(promoted.complete_sync_verified);
    let conn = db(&root);
    assert_eq!(
        scalar(&conn, "SELECT count(DISTINCT id) FROM src_shop.orders"),
        ORDERS
    );
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM src_shop.order_line_items"),
        ORDERS * LINES_PER_ORDER
    );
    drop(conn);
    for gone in [
        "shop.backfill.duckdb",
        "shop.backfill.json",
        "shop.duckdb.wal",
    ] {
        assert!(!dir.join(gone).exists(), "{gone}");
    }
}

#[test]
fn completed_sub_day_intervals_survive_a_restart_and_are_never_reloaded() {
    // 120 orders in one second overflow a 100-order cap: the day bisects to minutes and
    // fails on the overflowing minute. Every clean interval before it was promoted and
    // recorded, so the retry reloads none of them.
    let day = EPOCH_START + 4 * 86_400 + 3_600;
    let shop = Arc::new(Shop::at((0..120).map(|_| day)));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-05", "end_date": "2024-01-05",
                          "chunk_days": 1, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 50, 2, backfill);
    cli(&root, &["backfill", "--manifest", MANIFEST], 1);
    let recorded = chunk_intervals(&root);
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    let done: Vec<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)> = recorded[0]
        .1
        .iter()
        .map(|(s, e)| (instant(s), instant(e)))
        .collect();
    // 00:00-01:00 (the 12h/6h/3h/1h ladder) precedes the overflow at 01:00:00.
    assert!(!done.is_empty());
    assert!(
        done.iter()
            .all(|(_, e)| *e <= instant("2024-01-05T01:00:00Z"))
    );
    shop.take_requests();

    cli(&root, &["backfill", "--manifest", MANIFEST], 1);
    let windows = order_windows(&shop.take_requests());
    assert!(!windows.is_empty());
    for (lo, hi) in &windows {
        let (lo, hi) = (instant(lo), instant(hi));
        assert!(
            !done.iter().any(|(s, e)| *s <= lo && hi <= *e),
            "recorded interval {lo}..{hi} was reloaded"
        );
    }
    // The recorded intervals are unchanged or extended, never lost.
    let again = chunk_intervals(&root);
    assert!(again[0].1.len() >= recorded[0].1.len());
}

#[test]
fn an_account_change_invalidates_completed_chunks_and_the_daemon_reruns_them() {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    let shop = Arc::new(Shop::at((0..3).map(noon)));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-03",
                          "chunk_days": 1, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 250, 10, backfill);
    let done = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(done["connectors"][0]["chunks_completed_this_run"], 3);
    let ledger = rusqlite::Connection::open(
        root.join("state")
            .join(archway_data_ledger::LEDGER_FILENAME),
    )
    .unwrap();
    ledger
        .execute(
            "UPDATE connector_state SET next_due_utc = '2999-01-01T00:00:00+00:00'",
            [],
        )
        .unwrap();
    drop(ledger);
    let daemon = |root: &Path| {
        cli(
            root,
            &[
                "daemon",
                "--manifest",
                MANIFEST,
                "--max-ticks",
                "1",
                "--poll-interval",
                "0",
                "--no-metrics",
            ],
            0,
        )
    };
    // Finished under account A: the daemon leaves it alone.
    let idle = daemon(&root);
    assert!(
        idle["runs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["mode"] != "backfill"),
        "{idle}"
    );
    // A held cursor loaded under account A (left by an interrupted promotion).
    db(&root)
        .execute_batch(
            "INSERT INTO src_shop._archway_rest_state \
             VALUES ('backfill:orders', '2099-01-01T00:00:00Z', 'seed', 0)",
        )
        .unwrap();
    assert_eq!(meta(&root, "account_id").as_deref(), Some("shop"));
    // A different account must never inherit account A's completed coverage.
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"][0]["account_id"] = json!("other-account");
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    // An earlier rebind stopped right after stamping the ledger's chunk bindings with
    // the new account, so the ledger alone no longer shows the change; the database's
    // own account stamp still does.
    let ledger = rusqlite::Connection::open(
        root.join("state")
            .join(archway_data_ledger::LEDGER_FILENAME),
    )
    .unwrap();
    ledger
        .execute(
            "UPDATE backfill_chunks SET account_id = 'other-account'",
            [],
        )
        .unwrap();
    drop(ledger);
    shop.take_requests();
    let rerun = daemon(&root);
    assert!(
        rerun["runs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["mode"] == "backfill" && r["connectors_ok"] == 1),
        "{rerun}"
    );
    // A daemon tick is bounded to one chunk: the first chunk reran under the new account.
    assert_eq!(order_windows(&shop.take_requests()).len(), 1);
    let conn = rusqlite::Connection::open_with_flags(
        root.join("state")
            .join(archway_data_ledger::LEDGER_FILENAME),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let accounts: Vec<String> = conn
        .prepare("SELECT DISTINCT account_id FROM backfill_chunks")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(accounts, ["other-account"]);
    let statuses: Vec<String> = conn
        .prepare("SELECT status FROM backfill_chunks ORDER BY chunk_start")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(statuses, ["completed", "pending", "pending"]);
    // A bounded tick never replaces production: it still holds account A's verified
    // generation, while the staging database was rebuilt from empty for the new account:
    // zero account A rows (Jan 2 and 3 were only ever loaded under A), no account A live
    // cursor and no account A held cursor. Only the new account's Jan 1 row and its own
    // held cursor.
    drop(conn);
    assert_eq!(meta(&root, "account_id").as_deref(), Some("shop"));
    assert_eq!(
        scalar(&db(&root), "SELECT count(*) FROM src_shop.orders"),
        3
    );
    let dir = root.join("work/duckdb");
    assert!(dir.join("shop.backfill.duckdb").is_file());
    assert_eq!(
        scalar(&staged(&root), "SELECT count(*) FROM src_shop.orders"),
        1
    );
    assert_eq!(
        scalar(
            &staged(&root),
            "SELECT count(*) FROM src_shop.order_line_items"
        ),
        LINES_PER_ORDER
    );
    assert_eq!(staged_cursor(&root, "orders"), None);
    assert_eq!(staged_cursor(&root, "backfill:orders"), Some(iso(noon(0))));

    // The finishing run loads the rest under the new account and promotes once.
    let finished = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(finished["connectors"][0]["chunks_completed_this_run"], 2);
    assert_eq!(order_windows(&shop.take_requests()).len(), 2);
    assert_eq!(meta(&root, "account_id").as_deref(), Some("other-account"));
    assert_eq!(
        scalar(&db(&root), "SELECT count(*) FROM src_shop.orders"),
        3
    );
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(2))));
    assert_eq!(cursor(&root, "backfill:orders"), None);
    assert!(!dir.join("shop.backfill.duckdb").exists());
    assert!(!dir.join("shop.resume.duckdb").exists());
}

fn meta(root: &Path, key: &str) -> Option<String> {
    cursor(root, &format!("meta:{key}"))
}

fn set_account(root: &Path, account: &str) {
    let mut doc: Value = serde_json::from_slice(&fs::read(root.join(MANIFEST)).unwrap()).unwrap();
    doc["connectors"][0]["account_id"] = json!(account);
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
}

/// Publish the raw database to a local Parquet lake (syncs and backfills write only to a
/// DuckDB destination, so the lake is configured for the publish alone).
fn publish_to_lake(root: &Path, code: i32) -> Value {
    let manifest = fs::read(root.join(MANIFEST)).unwrap();
    let mut doc: Value = serde_json::from_slice(&manifest).unwrap();
    doc["connectors"][0]["destination"] = json!({
        "kind": "parquet_lake",
        "base_uri": format!("file://{}", root.join("lake").display()),
    });
    fs::write(root.join(MANIFEST), doc.to_string()).unwrap();
    let out = cli(
        root,
        &["publish", "--manifest", MANIFEST, "--connector", "shop"],
        code,
    );
    fs::write(root.join(MANIFEST), manifest).unwrap();
    out
}

fn generation(root: &Path) -> archway_data_ledger::RawGeneration {
    archway_data_ledger::SyncLedger::open_read_only(root.join("state"))
        .unwrap()
        .raw_generation("shop")
        .unwrap()
        .unwrap()
}

#[test]
fn bounded_and_gapped_backfills_never_replace_verified_production() {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    // One order at noon on each of Jan 2, 3 and 4 2024.
    let shop = Arc::new(Shop::at((1..4).map(noon)));
    let url = shop.serve();
    let range = |end: &str| {
        json!({"enabled": true, "start_date": "2024-01-02", "end_date": end,
               "chunk_days": 1, "order": "newest_first"})
    };
    let (_tmp, root) = project(&url, 250, 10, range("2024-01-04"));
    let synced = cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    let dir = root.join("work/duckdb");
    let prod = dir.join("shop.duckdb");
    let verified = generation(&root);
    assert!(verified.complete_sync_verified);
    let bytes = sha256(&prod);
    let untouched = |stage: &str| {
        assert_eq!(sha256(&prod), bytes, "{stage} replaced production");
        assert_eq!(generation(&root), verified, "{stage} recorded a generation");
        assert!(!dir.join("shop.duckdb.wal").exists(), "{stage}");
        assert!(dir.join("shop.backfill.duckdb").is_file(), "{stage}");
        assert!(dir.join("shop.backfill.json").is_file(), "{stage}");
    };
    let backfill = ["backfill", "--manifest", MANIFEST];

    // A run bounded by max_chunks stops with chunks pending.
    let bounded = cli(&root, &[&backfill[..], &["--max-chunks", "1"]].concat(), 0);
    assert_eq!(bounded["connectors"][0]["chunks_completed_this_run"], 1);
    assert_eq!(bounded["connectors"][0]["progress"]["pending"], 2);
    untouched("a bounded run");

    // A coverage gap (the shortened range dropped pending Jan 3 behind completed Jan 4)
    // fails without replacing production either.
    set_backfill(&root, range("2024-01-02"));
    let gapped = cli(&root, &backfill, 1);
    let row = &gapped["connectors"][0];
    assert!(
        row["error"]
            .as_str()
            .unwrap()
            .starts_with("backfill_coverage_gap"),
        "{row}"
    );
    untouched("a run with a coverage gap");

    // The finishing run covers every day with no failure and promotes once, reusing the
    // staged chunks.
    shop.take_requests();
    set_backfill(&root, range("2024-01-04"));
    let done = cli(&root, &backfill, 0);
    assert_eq!(done["connectors"][0]["chunks_completed_this_run"], 1);
    assert_eq!(
        order_windows(&shop.take_requests()),
        [("2024-01-03T00:00:00Z".into(), "2024-01-04T00:00:00Z".into())]
    );
    let promoted = generation(&root);
    assert_eq!(promoted.source, "backfill");
    assert_eq!(promoted.generation_sha256, sha256(&prod));
    assert!(promoted.complete_sync_verified);
    assert!(!dir.join("shop.backfill.duckdb").exists());
    assert!(!dir.join("shop.backfill.json").exists());
}

#[test]
fn a_backfill_under_another_spec_never_inherits_complete_sync_verification() {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    let shop = Arc::new(Shop::at((0..3).map(noon)));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-03",
                          "chunk_days": 1, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 250, 10, backfill);
    // Spec A: a complete sync is verified and publishes.
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert!(generation(&root).complete_sync_verified);
    publish_to_lake(&root, 0);

    // Spec B: a complete backfill on top of spec A's generation is not a complete sync
    // of spec B.
    let spec_path = root.join("source.json");
    let mut spec_b = fs::read(&spec_path).unwrap();
    spec_b.extend_from_slice(b"\n");
    fs::write(&spec_path, &spec_b).unwrap();
    let done = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(done["connectors"][0]["status"], "ok", "{done}");
    let recorded = generation(&root);
    assert_eq!(recorded.source, "backfill");
    assert_eq!(
        recorded.spec_sha256.as_deref(),
        Some(sha256(&spec_path).as_str())
    );
    assert!(!recorded.complete_sync_verified, "{recorded:?}");
    let refused = publish_to_lake(&root, 1);
    assert_eq!(
        refused["diagnostic_code"], "unverified_raw_generation",
        "{refused}"
    );

    // A complete sync under spec B certifies it.
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert!(generation(&root).complete_sync_verified);
    publish_to_lake(&root, 0);
}

#[test]
fn a_sync_for_another_account_invalidates_the_first_accounts_backfill() {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    let shop = Arc::new(Shop::at((0..3).map(noon)));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-03",
                          "chunk_days": 1, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 250, 10, backfill);
    // Account A completes its backfill.
    let done = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(done["connectors"][0]["chunks_completed_this_run"], 3);
    assert!(chunks(&root).iter().all(|c| c.2 == "completed"));
    // Account B syncs (production is rebuilt for B), then account A syncs again
    // (rebuilt from empty for A: A's history is gone from production).
    set_account(&root, "account-b");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(meta(&root, "account_id").as_deref(), Some("account-b"));
    set_account(&root, "shop");
    cli(&root, &["sync", "--manifest", MANIFEST, "--force"], 0);
    assert_eq!(meta(&root, "account_id").as_deref(), Some("shop"));
    // A's old completions no longer describe production: they were invalidated, so the
    // backfill reloads A's history instead of skipping it.
    let statuses: Vec<String> = chunks(&root).into_iter().map(|c| c.2).collect();
    assert!(statuses.iter().all(|s| s != "completed"), "{statuses:?}");
    shop.take_requests();
    let reloaded = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(reloaded["connectors"][0]["chunks_completed_this_run"], 3);
    assert_eq!(order_windows(&shop.take_requests()).len(), 3);
    assert!(chunks(&root).iter().all(|c| c.2 == "completed"));
}

// ---------------------------------------------------------------------------------------
// Wave 6A round 5.

/// One order at noon on each of Jan 2, 3 and 4 2024; a one-day-chunk backfill of them
/// with no production generation yet, so production holds only what a backfill promotes.
fn three_days() -> (Arc<Shop>, TempDir, PathBuf) {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    let shop = Arc::new(Shop::at((1..4).map(noon)));
    let url = shop.serve();
    let range = json!({"enabled": true, "start_date": "2024-01-02", "end_date": "2024-01-04",
                       "chunk_days": 1, "order": "newest_first"});
    let (tmp, root) = project(&url, 250, 10, range);
    (shop, tmp, root)
}

/// Chunk A (Jan 4) completes in the staging database only.
fn stage_one_chunk(root: &Path) {
    let bounded = cli(
        root,
        &["backfill", "--manifest", MANIFEST, "--max-chunks", "1"],
        0,
    );
    assert_eq!(bounded["connectors"][0]["chunks_completed_this_run"], 1);
    let statuses: Vec<String> = chunks(root).into_iter().map(|c| c.2).collect();
    assert_eq!(statuses, ["pending", "pending", "completed"]);
    assert!(!root.join("work/duckdb/shop.duckdb").exists());
    assert!(root.join("work/duckdb/shop.backfill.duckdb").is_file());
}

#[test]
fn an_untrusted_staging_token_never_lets_a_staged_only_chunk_survive_its_discard() {
    type Corrupt = fn(&Path);
    let corruptions: [(&str, Corrupt); 9] = [
        ("malformed", |token| fs::write(token, b"{not json").unwrap()),
        ("not a token", |token| {
            fs::write(token, b"[1, 2, 3]").unwrap()
        }),
        ("absent", |token| fs::remove_file(token).unwrap()),
        // Well-formed JSON with a chunk list but none of the binding fields: the empty
        // list must not be trusted as "staging held no chunks".
        ("structurally incomplete", |token| {
            fs::write(token, br#"{"chunks":[]}"#).unwrap()
        }),
        ("partial binding", |token| {
            fs::write(token, br#"{"chunks":[],"fresh":false,"dirty":false}"#).unwrap()
        }),
        ("mistyped binding", |token| {
            let mut doc: serde_json::Value =
                serde_json::from_slice(&fs::read(token).unwrap()).unwrap();
            doc["chunks"] = json!([]);
            doc["spec_sha256"] = json!(42);
            fs::write(token, doc.to_string()).unwrap();
        }),
        // A complete, exactly typed token whose `chunks` key repeats: a last-wins parse
        // would trust the empty list and never reset chunk A.
        ("duplicate chunks", |token| {
            duplicate_key(token, r#""chunks":[1],"chunks":[]"#)
        }),
        ("duplicate staged chunks", |token| {
            let doc: Value = serde_json::from_slice(&fs::read(token).unwrap()).unwrap();
            duplicate_key(token, &format!(r#""chunks":{},"chunks":[]"#, doc["chunks"]))
        }),
        ("escaped duplicate chunks", |token| {
            duplicate_key(token, r#""chunks":[1],"\u0063hunks":[]"#)
        }),
    ];
    for (label, corrupt) in corruptions {
        let (_shop, _tmp, root) = three_days();
        // 1. Chunk A completes in staging.
        stage_one_chunk(&root);
        // 2. Its staging token is corrupted (or lost) while the staging database stays.
        corrupt(&root.join("work/duckdb/shop.backfill.json"));
        // 3. The next run cannot trust the staging database, so it must not trust the
        //    ledger's staged-only completion of chunk A either.
        let done = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
        assert_eq!(done["connectors"][0]["status"], "ok", "{label}: {done}");
        // Every chunk, chunk A included, was reset to pending and loaded again.
        assert_eq!(
            done["connectors"][0]["chunks_completed_this_run"], 3,
            "{label}: {done}"
        );
        // 4. Production is promoted with chunk A's rows, never without them.
        assert_eq!(
            scalar(&db(&root), "SELECT count(DISTINCT id) FROM src_shop.orders"),
            3,
            "{label}: production was promoted missing chunk A"
        );
        assert!(chunks(&root).iter().all(|c| c.2 == "completed"), "{label}");
        assert_eq!(generation(&root).source, "backfill", "{label}");
    }
}

/// Rewrite the staging token so it starts with `pairs` (members repeating a key) and
/// otherwise keeps every binding field, exactly typed, minus its own `chunks`.
fn duplicate_key(token: &Path, pairs: &str) {
    let mut doc: Value = serde_json::from_slice(&fs::read(token).unwrap()).unwrap();
    doc.as_object_mut().unwrap().remove("chunks");
    let rest = doc.to_string();
    let rest = rest.strip_prefix('{').unwrap();
    assert_ne!(rest, "}", "the token carries binding fields");
    fs::write(token, format!("{{{pairs},{rest}")).unwrap();
}

#[test]
fn an_unreadable_staging_token_fails_closed_and_keeps_the_staging_database() {
    use std::os::unix::fs::PermissionsExt;
    let (_shop, _tmp, root) = three_days();
    stage_one_chunk(&root);
    let dir = root.join("work/duckdb");
    let (staged, token) = (
        dir.join("shop.backfill.duckdb"),
        dir.join("shop.backfill.json"),
    );
    let (staged_bytes, token_bytes) = (sha256(&staged), fs::read(&token).unwrap());
    fs::set_permissions(&token, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::File::open(&token).is_ok() {
        // Permissions are not enforced for this user (root): nothing to prove.
        fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();
        return;
    }
    let refused = cli(&root, &["backfill", "--manifest", MANIFEST], 1);
    let row = &refused["connectors"][0];
    assert_eq!(row["status"], "failed", "{row}");
    assert!(
        row["error"]
            .as_str()
            .unwrap()
            .contains("backfill staging token"),
        "{row}"
    );
    fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();
    // Nothing was discarded, reset or promoted.
    assert_eq!(fs::read(&token).unwrap(), token_bytes);
    assert_eq!(sha256(&staged), staged_bytes);
    let statuses: Vec<String> = chunks(&root).into_iter().map(|c| c.2).collect();
    assert_eq!(statuses, ["pending", "pending", "completed"]);
    assert!(!dir.join("shop.duckdb").exists());
    // Once readable again, the staged chunk is reused and the range promotes once.
    let done = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    assert_eq!(done["connectors"][0]["chunks_completed_this_run"], 2);
    assert_eq!(
        scalar(&db(&root), "SELECT count(DISTINCT id) FROM src_shop.orders"),
        3
    );
}

#[test]
fn a_backfill_keeps_an_unreadable_or_malformed_promotion_intent_and_fails() {
    use std::os::unix::fs::PermissionsExt;
    let (_shop, _tmp, root) = three_days();
    stage_one_chunk(&root);
    let intent = root.join("work/duckdb/shop.promote-intent.json");
    let backfill = ["backfill", "--manifest", MANIFEST];
    for bytes in [
        &b"{\"connector\": \"shop\", \"source\": \"backf"[..],
        &b"{\"connector\": \"shop\"}"[..],
    ] {
        fs::write(&intent, bytes).unwrap();
        let refused = cli(&root, &backfill, 1);
        assert_eq!(refused["connectors"][0]["status"], "failed", "{refused}");
        assert_eq!(fs::read(&intent).unwrap(), bytes, "the intent was dropped");
    }
    fs::set_permissions(&intent, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::File::open(&intent).is_err() {
        let refused = cli(&root, &backfill, 1);
        assert_eq!(refused["connectors"][0]["status"], "failed", "{refused}");
    }
    fs::set_permissions(&intent, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(intent.exists(), "the unreadable intent was dropped");
    // The staged chunk was never discarded meanwhile.
    let statuses: Vec<String> = chunks(&root).into_iter().map(|c| c.2).collect();
    assert_eq!(statuses, ["pending", "pending", "completed"]);
}

// ---------------------------------------------------------------------------------------
// Wave 6A round 6.

/// Every way a promotion intent can be well-formed JSON yet not a complete, exactly
/// typed intent: each is kept untouched on disk and fails the run. `base` is a valid
/// intent.
fn incomplete_intents(base: &Value) -> Vec<(String, Value)> {
    let mut cases = Vec::new();
    for key in ["account_id", "spec_sha256", "run_id", "sha256", "source"] {
        let mut doc = base.clone();
        doc.as_object_mut().unwrap().remove(key);
        cases.push((format!("missing {key}"), doc));
    }
    let edits = [
        ("sha256", json!("")),
        ("sha256", json!("not-a-digest")),
        ("sha256", json!("A".repeat(64))),
        ("spec_sha256", json!("")),
        ("spec_sha256", json!("not-a-digest")),
        ("run_id", json!("")),
        ("run_id", json!(7)),
        ("account_id", json!(7)),
        ("account_id", json!(true)),
        ("account_id", json!({"id": "x"})),
        ("account_id", json!("")),
        ("complete_sync_verified", json!("yes")),
        ("unexpected", json!(1)),
    ];
    for (key, value) in edits {
        let mut doc = base.clone();
        doc[key] = value.clone();
        cases.push((format!("{key} = {value}"), doc));
    }
    cases
}

#[test]
fn a_backfill_keeps_an_incomplete_or_invalid_digest_promotion_intent_and_fails() {
    let (_shop, _tmp, root) = three_days();
    stage_one_chunk(&root);
    let intent = root.join("work/duckdb/shop.promote-intent.json");
    let base = json!({
        "connector": "shop", "source": "backfill", "run_id": "crashed-run",
        "sha256": "a".repeat(64), "account_id": "shop",
        "spec_sha256": sha256(&root.join("source.json")),
        "complete_sync_verified": false,
    });
    for (label, doc) in incomplete_intents(&base) {
        let bytes = doc.to_string();
        fs::write(&intent, &bytes).unwrap();
        let refused = cli(&root, &["backfill", "--manifest", MANIFEST], 1);
        assert_eq!(
            refused["connectors"][0]["status"], "failed",
            "{label}: {refused}"
        );
        assert_eq!(
            fs::read_to_string(&intent).unwrap(),
            bytes,
            "{label}: the intent was dropped"
        );
        let statuses: Vec<String> = chunks(&root).into_iter().map(|c| c.2).collect();
        assert_eq!(statuses, ["pending", "pending", "completed"], "{label}");
        assert!(!root.join("work/duckdb/shop.duckdb").exists(), "{label}");
    }
}

// ---------------------------------------------------------------------------------------
// Integration lane 39B: daemon backfill drain and incremental handoff.

/// Make the connector due for a live sync now, as a frequent schedule would be.
fn make_due(root: &Path) {
    let ledger = rusqlite::Connection::open(
        root.join("state")
            .join(archway_data_ledger::LEDGER_FILENAME),
    )
    .unwrap();
    ledger
        .execute(
            "UPDATE connector_state SET next_due_utc = '2000-01-01T00:00:00+00:00'",
            [],
        )
        .unwrap();
}

fn daemon_ticks(root: &Path, ticks: u32) -> Vec<Value> {
    let out = cli(
        root,
        &[
            "daemon",
            "--manifest",
            MANIFEST,
            "--max-ticks",
            &ticks.to_string(),
            "--poll-interval",
            "0",
            "--no-metrics",
        ],
        0,
    );
    out["runs"].as_array().unwrap().clone()
}

/// `updated_at_min` of every live (unbounded) first-page order request.
fn live_windows(requests: &[(String, BTreeMap<String, String>)]) -> Vec<Option<String>> {
    requests
        .iter()
        .filter(|(path, q)| {
            path == "/admin/orders.json" && q["page"] == "1" && !q.contains_key("updated_at_max")
        })
        .map(|(_, q)| q.get("updated_at_min").cloned())
        .collect()
}

fn staging_exists(root: &Path) -> bool {
    let dir = root.join("work/duckdb");
    dir.join("shop.backfill.duckdb").exists() || dir.join("shop.backfill.json").exists()
}

#[test]
fn the_daemon_drains_a_multi_tick_backfill_while_a_due_live_sync_defers() {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    // History: one order at noon on each of Jan 1..5 2024. Two more orders (Jan 10, 11)
    // arrive only after the backfill finished.
    let shop = Arc::new(Shop::at((0..5).chain([9, 10]).map(noon)));
    shop.visible_below.store(1005, Ordering::SeqCst);
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-05",
                          "chunk_days": 1, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 250, 10, backfill);
    let dir = root.join("work/duckdb");

    // The first chunk is staged; production does not exist yet.
    let first = cli(
        &root,
        &["backfill", "--manifest", MANIFEST, "--max-chunks", "1"],
        0,
    );
    assert_eq!(first["connectors"][0]["chunks_completed_this_run"], 1);
    assert!(staging_exists(&root));
    assert!(!dir.join("shop.duckdb").exists());
    shop.take_requests();

    // The live schedule is due on every tick. Each tick defers the live sync and drains
    // one chunk instead; no chunk is invalidated or rerun.
    make_due(&root);
    let runs = daemon_ticks(&root, 3);
    let syncs: Vec<&Value> = runs.iter().filter(|r| r["mode"] == "sync").collect();
    let backfills: Vec<&Value> = runs.iter().filter(|r| r["mode"] == "backfill").collect();
    assert_eq!(syncs.len(), 3, "{runs:?}");
    assert!(
        syncs
            .iter()
            .all(|r| r["connectors_ok"] == 0 && r["connectors_skipped"] == 1),
        "a live sync ran during the backfill: {runs:?}"
    );
    assert_eq!(backfills.len(), 3, "{runs:?}");
    assert!(
        backfills.iter().all(|r| r["connectors_ok"] == 1),
        "{runs:?}"
    );
    let requests = shop.take_requests();
    assert!(live_windows(&requests).is_empty(), "{requests:?}");
    assert_eq!(
        order_windows(&requests),
        [
            ("2024-01-02T00:00:00Z".into(), "2024-01-03T00:00:00Z".into()),
            ("2024-01-03T00:00:00Z".into(), "2024-01-04T00:00:00Z".into()),
            ("2024-01-04T00:00:00Z".into(), "2024-01-05T00:00:00Z".into()),
        ]
    );
    let ledger = chunks(&root);
    assert_eq!(
        ledger.iter().map(|c| c.2.as_str()).collect::<Vec<_>>(),
        [
            "completed",
            "completed",
            "completed",
            "completed",
            "pending"
        ]
    );
    assert_eq!(
        ledger.iter().map(|c| c.3).collect::<Vec<_>>(),
        [1, 1, 1, 1, 0],
        "no chunk was invalidated and rerun"
    );
    // Production is untouched until the final chunk: it still does not exist.
    assert!(!dir.join("shop.duckdb").exists());
    assert_eq!(
        scalar(&staged(&root), "SELECT count(*) FROM src_shop.orders"),
        4
    );

    // New orders arrive. The next tick drains the final chunk and promotes production and
    // the held cursor; the tick after runs the live incremental sync from that cursor.
    shop.visible_below.store(i64::MAX, Ordering::SeqCst);
    make_due(&root);
    let runs = daemon_ticks(&root, 1);
    assert!(
        runs.iter()
            .any(|r| r["mode"] == "sync" && r["connectors_skipped"] == 1),
        "{runs:?}"
    );
    assert!(
        runs.iter()
            .any(|r| r["mode"] == "backfill" && r["connectors_ok"] == 1),
        "{runs:?}"
    );
    assert!(!staging_exists(&root));
    assert!(chunks(&root).iter().all(|c| c.2 == "completed"));
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(4))));
    assert_eq!(cursor(&root, "backfill:orders"), None);
    assert_eq!(
        scalar(&db(&root), "SELECT count(*) FROM src_shop.orders"),
        5
    );
    shop.take_requests();

    make_due(&root);
    let runs = daemon_ticks(&root, 1);
    assert!(
        runs.iter()
            .any(|r| r["mode"] == "sync" && r["connectors_ok"] == 1),
        "{runs:?}"
    );
    assert!(runs.iter().all(|r| r["mode"] != "backfill"), "{runs:?}");
    let requests = shop.take_requests();
    assert_eq!(live_windows(&requests), [Some(iso(noon(4)))]);
    assert!(order_windows_bounded(&requests).is_empty());
    let conn = db(&root);
    assert_eq!(scalar(&conn, "SELECT count(*) FROM src_shop.orders"), 7);
    assert_eq!(
        scalar(&conn, "SELECT count(DISTINCT id) FROM src_shop.orders"),
        7
    );
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM src_shop.order_line_items"),
        7 * LINES_PER_ORDER
    );
    drop(conn);
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(10))));
}

/// Bounded (backfill) first-page order windows.
fn order_windows_bounded(requests: &[(String, BTreeMap<String, String>)]) -> Vec<(String, String)> {
    let bounded: Vec<_> = requests
        .iter()
        .filter(|(_, q)| q.contains_key("updated_at_max"))
        .cloned()
        .collect();
    order_windows(&bounded)
}

fn line_item_order_ids(requests: &[(String, BTreeMap<String, String>)]) -> Vec<i64> {
    requests
        .iter()
        .filter_map(|(path, _)| {
            path.strip_prefix("/admin/orders/")?
                .strip_suffix("/line_items.json")?
                .parse()
                .ok()
        })
        .collect()
}

#[test]
fn an_interrupted_history_with_an_oversized_day_resumes_promotes_and_hands_off_to_live_sync() {
    const DAYS: i64 = 28;
    const PER_DAY: i64 = 60;
    const SPIKE: i64 = 400;
    const NEW: i64 = 50;
    // Four weeks of history at 60 orders a day, plus a 400-order spike on Jan 15 that no
    // whole-day window can hold under the 200-order cap (100 per page, 2 pages). Fifty
    // more orders (Feb 10) only arrive after the backfill.
    let mut times: Vec<i64> = (0..DAYS)
        .flat_map(|day| (0..PER_DAY).map(move |i| EPOCH_START + day * 86_400 + i * 1_440 + 720))
        .chain((0..SPIKE).map(|i| EPOCH_START + 14 * 86_400 + i * 216 + 100))
        .chain((0..NEW).map(|i| EPOCH_START + 40 * 86_400 + i * 600))
        .collect();
    times.sort_unstable();
    let history = DAYS * PER_DAY + SPIKE;
    let shop = Arc::new(Shop::at(times.into_iter()));
    shop.visible_below.store(1000 + history, Ordering::SeqCst);
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-28",
                          "chunk_days": 7, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 100, 2, backfill);
    let dir = root.join("work/duckdb");
    let last_history = shop.orders[history as usize - 1].1.clone();

    // A transient outage hits the last week's line items: weeks 1-3 (including the
    // bisected spike) complete into staging, week 4 fails, production is never created.
    let outage = shop
        .orders
        .iter()
        .find(|(_, t)| t.as_str() >= "2024-01-22")
        .unwrap()
        .0;
    shop.fail_children_from.store(outage, Ordering::SeqCst);
    let failed = cli(&root, &["backfill", "--manifest", MANIFEST], 1);
    let row = &failed["connectors"][0];
    assert_eq!(row["status"], "failed", "{row}");
    assert!(row["chunks_split_this_run"].as_u64().unwrap() > 0, "{row}");
    assert!(!dir.join("shop.duckdb").exists());
    assert!(staging_exists(&root));
    let first = shop.take_requests();
    let first_windows = order_windows(&first);
    // The spike day bisected below a day: 12h still overflows, 6h windows fit.
    let spike: Vec<&(String, String)> = first_windows
        .iter()
        .filter(|(lo, _)| lo.starts_with("2024-01-15"))
        .collect();
    assert!(
        spike
            .iter()
            .any(|(lo, hi)| lo == "2024-01-15T00:00:00Z" && hi == "2024-01-15T06:00:00Z"),
        "{spike:?}"
    );
    assert!(first_windows.iter().all(|(lo, hi)| lo < hi
        && lo.as_str() >= "2024-01-01"
        && hi.as_str() <= "2024-01-29T00:00:00Z"));
    let before_outage = shop
        .orders
        .iter()
        .filter(|(_, t)| t.as_str() < "2024-01-22")
        .count() as i64;
    assert_eq!(
        scalar(
            &staged(&root),
            "SELECT count(DISTINCT id) FROM src_shop.orders"
        ),
        before_outage
    );
    assert_eq!(
        scalar(
            &staged(&root),
            &format!("SELECT count(*) FROM src_shop.order_line_items WHERE order_id >= {outage}")
        ),
        0
    );

    // While the outage lasts, a due live schedule defers to the staged backfill instead of
    // syncing over it: the daemon retries the failed week, production stays absent, and
    // the completed weeks stay staged.
    make_due(&root);
    let runs = daemon_ticks(&root, 1);
    assert!(
        runs.iter()
            .any(|r| r["mode"] == "sync" && r["connectors_skipped"] == 1),
        "{runs:?}"
    );
    assert!(
        runs.iter()
            .any(|r| r["mode"] == "backfill" && r["connectors_failed"] == 1),
        "{runs:?}"
    );
    let retried = shop.take_requests();
    assert!(live_windows(&retried).is_empty());
    assert!(
        order_windows(&retried)
            .iter()
            .all(|(lo, _)| lo.as_str() >= "2024-01-22")
    );
    assert!(!dir.join("shop.duckdb").exists());
    assert_eq!(
        scalar(
            &staged(&root),
            "SELECT count(DISTINCT id) FROM src_shop.orders"
        ),
        before_outage
    );

    // The outage clears. The resume loads only the failed week: no window or line item of
    // a completed chunk is fetched again.
    shop.fail_children_from.store(i64::MAX, Ordering::SeqCst);
    let resumed = cli(&root, &["backfill", "--manifest", MANIFEST], 0);
    let row = &resumed["connectors"][0];
    assert_eq!(row["status"], "ok", "{row}");
    assert_eq!(row["progress"]["completed"], row["progress"]["total"]);
    let second = shop.take_requests();
    let second_windows = order_windows(&second);
    assert!(!second_windows.is_empty());
    assert!(
        second_windows
            .iter()
            .all(|(lo, _)| lo.as_str() >= "2024-01-22"),
        "{second_windows:?}"
    );
    assert!(line_item_order_ids(&second).iter().all(|id| *id >= outage));
    assert!(live_windows(&second).is_empty());

    // The complete history was promoted once, atomically, with its held cursor.
    assert!(!staging_exists(&root));
    assert!(!dir.join("shop.resume.duckdb").exists());
    assert!(!dir.join("shop.promote-intent.json").exists());
    let promoted = generation(&root);
    assert_eq!(promoted.source, "backfill");
    assert_eq!(promoted.generation_sha256, sha256(&dir.join("shop.duckdb")));
    let conn = db(&root);
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM src_shop.orders"),
        history
    );
    assert_eq!(
        scalar(&conn, "SELECT count(DISTINCT id) FROM src_shop.orders"),
        history
    );
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM src_shop.order_line_items"),
        history * LINES_PER_ORDER
    );
    drop(conn);
    assert_eq!(cursor(&root, "orders"), Some(last_history.clone()));
    assert_eq!(cursor(&root, "backfill:orders"), None);

    // New orders arrive; the next scheduled daemon tick hands off to the live incremental
    // sync, which starts at the promoted cursor and loads only the new orders.
    shop.visible_below.store(i64::MAX, Ordering::SeqCst);
    make_due(&root);
    let runs = daemon_ticks(&root, 1);
    assert!(
        runs.iter()
            .any(|r| r["mode"] == "sync" && r["connectors_ok"] == 1),
        "{runs:?}"
    );
    assert!(runs.iter().all(|r| r["mode"] != "backfill"), "{runs:?}");
    let live = shop.take_requests();
    assert_eq!(live_windows(&live), [Some(last_history)]);
    assert!(order_windows_bounded(&live).is_empty());
    // Only the last history order (the inclusive cursor boundary) and the new ones.
    let fetched = line_item_order_ids(&live);
    assert_eq!(fetched.len() as i64, NEW + 1, "{fetched:?}");
    assert!(fetched.iter().all(|id| *id >= 1000 + history - 1));

    // Zero duplicates and zero gaps across history and handoff.
    let total = history + NEW;
    let conn = db(&root);
    assert_eq!(scalar(&conn, "SELECT count(*) FROM src_shop.orders"), total);
    assert_eq!(
        scalar(&conn, "SELECT count(DISTINCT id) FROM src_shop.orders"),
        total
    );
    assert_eq!(
        scalar(&conn, "SELECT max(id) - min(id) + 1 FROM src_shop.orders"),
        total
    );
    assert_eq!(
        scalar(&conn, "SELECT count(*) FROM src_shop.order_line_items"),
        total * LINES_PER_ORDER
    );
    assert_eq!(
        scalar(
            &conn,
            "SELECT count(*) FROM src_shop.orders o WHERE (SELECT count(*) \
             FROM src_shop.order_line_items l WHERE l.order_id = o.id) <> 2"
        ),
        0
    );
    drop(conn);
    assert_eq!(
        cursor(&root, "orders"),
        Some(shop.orders.last().unwrap().1.clone())
    );
}

// ---------------------------------------------------------------------------------------
// Integration lane 39B round 2: backfill-first scheduling and blocked staging.

/// The skip reasons a daemon tick summary reports.
fn skip_reasons(run: &Value) -> Vec<String> {
    run["skipped"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["reason"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn a_fresh_project_backfills_first_and_hands_off_to_live_sync() {
    let noon = |day: i64| EPOCH_START + day * 86_400 + 43_200;
    // History: one order at noon on each of Jan 1..3 2024. One more order (Jan 10)
    // arrives only after the backfill finished.
    let shop = Arc::new(Shop::at((0..3).chain([9]).map(noon)));
    shop.visible_below.store(1003, Ordering::SeqCst);
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-03",
                          "chunk_days": 1, "order": "oldest_first"});
    // An untouched project: no sync, no backfill, no staging, no ledger row yet. The live
    // schedule is due from the very first tick, alongside the backfill.
    let (_tmp, root) = project(&url, 250, 10, backfill);
    let dir = root.join("work/duckdb");
    assert!(!staging_exists(&root));
    assert!(chunks(&root).is_empty());

    // A scheduled `sync` defers to the unseeded backfill instead of loading the whole
    // history in one live window.
    let deferred = cli(&root, &["sync", "--manifest", MANIFEST], 0);
    assert_eq!(
        deferred["connectors"][0]["reason"], "backfill_in_progress",
        "{deferred}"
    );
    assert!(shop.take_requests().is_empty());

    // From tick 1 every live sync defers and the backfill drains one chunk per tick; the
    // last chunk promotes production and its held cursor.
    let runs = daemon_ticks(&root, 3);
    let syncs: Vec<&Value> = runs.iter().filter(|r| r["mode"] == "sync").collect();
    let backfills: Vec<&Value> = runs.iter().filter(|r| r["mode"] == "backfill").collect();
    assert_eq!(syncs.len(), 3, "{runs:?}");
    for sync in &syncs {
        assert_eq!(sync["connectors_ok"], 0, "{runs:?}");
        assert_eq!(skip_reasons(sync), ["backfill_in_progress"], "{runs:?}");
    }
    assert_eq!(backfills.len(), 3, "{runs:?}");
    assert!(
        backfills.iter().all(|r| r["connectors_ok"] == 1),
        "{runs:?}"
    );
    let requests = shop.take_requests();
    assert!(
        live_windows(&requests).is_empty(),
        "a live sync ran before the backfill: {requests:?}"
    );
    assert_eq!(
        order_windows(&requests),
        [
            ("2024-01-01T00:00:00Z".into(), "2024-01-02T00:00:00Z".into()),
            ("2024-01-02T00:00:00Z".into(), "2024-01-03T00:00:00Z".into()),
            ("2024-01-03T00:00:00Z".into(), "2024-01-04T00:00:00Z".into()),
        ]
    );
    let ledger = chunks(&root);
    assert!(ledger.iter().all(|c| c.2 == "completed"), "{ledger:?}");
    assert_eq!(
        ledger.iter().map(|c| c.3).collect::<Vec<_>>(),
        [1, 1, 1],
        "no chunk was invalidated and rerun"
    );
    assert!(!staging_exists(&root));
    assert!(!dir.join("shop.promote-intent.json").exists());
    assert_eq!(generation(&root).source, "backfill");
    assert_eq!(
        scalar(&db(&root), "SELECT count(*) FROM src_shop.orders"),
        3
    );
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(2))));
    assert_eq!(cursor(&root, "backfill:orders"), None);

    // The live sync runs cleanly afterwards, incrementally from the promoted cursor.
    shop.visible_below.store(i64::MAX, Ordering::SeqCst);
    make_due(&root);
    let runs = daemon_ticks(&root, 1);
    assert!(
        runs.iter()
            .any(|r| r["mode"] == "sync" && r["connectors_ok"] == 1),
        "{runs:?}"
    );
    assert!(runs.iter().all(|r| r["mode"] != "backfill"), "{runs:?}");
    let live = shop.take_requests();
    assert_eq!(live_windows(&live), [Some(iso(noon(2)))]);
    assert!(order_windows_bounded(&live).is_empty());
    let conn = db(&root);
    assert_eq!(scalar(&conn, "SELECT count(*) FROM src_shop.orders"), 4);
    assert_eq!(
        scalar(&conn, "SELECT count(DISTINCT id) FROM src_shop.orders"),
        4
    );
    drop(conn);
    assert_eq!(cursor(&root, "orders"), Some(iso(noon(9))));
}

#[test]
fn an_unreadable_or_oversized_staging_token_blocks_live_sync_with_an_actionable_reason() {
    use std::os::unix::fs::PermissionsExt;
    let (_shop, _tmp, root) = three_days();
    stage_one_chunk(&root);
    let token = root.join("work/duckdb/shop.backfill.json");
    let original = fs::read(&token).unwrap();
    let sync = ["sync", "--manifest", MANIFEST];
    let blocked = |label: &str| {
        let out = cli(&root, &sync, 0);
        let row = &out["connectors"][0];
        assert_eq!(row["status"], "skipped", "{label}: {row}");
        assert_eq!(
            row["reason"], "backfill_staging_unreadable",
            "{label}: {row}"
        );
        let action = row["action"].as_str().unwrap();
        // Same-account `sync --force` leaves the unreadable token in place: never offered.
        assert!(!action.contains("sync --force"), "{label}: {row}");
        assert!(action.contains("move aside only"), "{label}: {row}");
        assert!(action.contains("docs/connectors.md"), "{label}: {row}");
        let runs = daemon_ticks(&root, 1);
        let tick = runs.iter().find(|r| r["mode"] == "sync").unwrap();
        assert_eq!(
            skip_reasons(tick),
            ["backfill_staging_unreadable"],
            "{label}: {runs:?}"
        );
        // Nothing was promoted or reset.
        assert!(!root.join("work/duckdb/shop.duckdb").exists(), "{label}");
        let statuses: Vec<String> = chunks(&root).into_iter().map(|c| c.2).collect();
        assert_eq!(statuses, ["pending", "pending", "completed"], "{label}");
    };

    // Oversized: over the 1 MiB token bound, refused unread.
    let mut padded = original.clone();
    padded.extend(std::iter::repeat_n(b' ', 1 << 20));
    fs::write(&token, &padded).unwrap();
    blocked("oversized");
    fs::write(&token, &original).unwrap();

    // Unreadable: no read permission.
    fs::set_permissions(&token, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::File::open(&token).is_err() {
        blocked("unreadable");
    }
    fs::set_permissions(&token, fs::Permissions::from_mode(0o600)).unwrap();

    // Readable again: an ordinary active backfill, which the scheduled sync defers to.
    let out = cli(&root, &sync, 0);
    assert_eq!(
        out["connectors"][0]["reason"], "backfill_in_progress",
        "{out}"
    );
}

// ---------------------------------------------------------------------------------------
// Integration lane 39B round 3: effective range and symlinked staging tokens.

/// Persist `anchor` as the connector's backfill anchor, as a first open-ended backfill
/// run would have.
fn persist_anchor(root: &Path, anchor: &str) {
    let ledger = archway_data_ledger::SyncLedger::open(root.join("state")).unwrap();
    let anchor = chrono::NaiveDate::parse_from_str(anchor, "%Y-%m-%d").unwrap();
    assert_eq!(
        ledger
            .get_or_set_backfill_anchor("shop", anchor, None)
            .unwrap(),
        anchor
    );
}

#[test]
fn an_invalid_effective_range_never_defers_a_scheduled_live_sync() {
    let sync = ["sync", "--manifest", MANIFEST];
    let runs_live = |root: &Path, label: &str| {
        make_due(root);
        let out = cli(root, &sync, 0);
        let row = &out["connectors"][0];
        assert_eq!(row["status"], "ok", "{label}: {out}");
        assert!(row.get("reason").is_none(), "{label}: {out}");
    };
    let open_ended = json!({"enabled": true, "start_date": "2024-01-02", "chunk_days": 1,
                            "order": "newest_first"});

    // 1. Never seeded: the persisted anchor (not today) ends the range before it starts.
    let (_shop, _tmp, root) = three_days();
    set_backfill(&root, open_ended.clone());
    persist_anchor(&root, "2024-01-01");
    let refused = cli(&root, &["backfill", "--manifest", MANIFEST], 1);
    assert_eq!(
        refused["connectors"][0]["error"], "backfill_start_after_end",
        "{refused}"
    );
    runs_live(&root, "never seeded");

    // 2. Staged and outstanding chunks behind the same invalid range: no backfill run can
    //    drain them, so they must not hold the live sync back either.
    let (_shop, _tmp, root) = three_days();
    stage_one_chunk(&root);
    set_backfill(&root, open_ended);
    persist_anchor(&root, "2024-01-01");
    assert!(staging_exists(&root));
    let refused = cli(&root, &["backfill", "--manifest", MANIFEST], 1);
    assert_eq!(
        refused["connectors"][0]["error"], "backfill_start_after_end",
        "{refused}"
    );
    runs_live(&root, "staged and outstanding");
}

#[test]
fn a_symlinked_staging_token_blocks_live_sync_as_unreadable() {
    let (_shop, _tmp, root) = three_days();
    stage_one_chunk(&root);
    let dir = root.join("work/duckdb");
    let token = dir.join("shop.backfill.json");
    let target = root.join("elsewhere.json");
    fs::rename(&token, &target).unwrap();
    std::os::unix::fs::symlink(&target, &token).unwrap();

    let out = cli(&root, &["sync", "--manifest", MANIFEST], 0);
    let row = &out["connectors"][0];
    assert_eq!(row["status"], "skipped", "{row}");
    assert_eq!(row["reason"], "backfill_staging_unreadable", "{row}");
    let runs = daemon_ticks(&root, 1);
    let tick = runs.iter().find(|r| r["mode"] == "sync").unwrap();
    assert_eq!(
        skip_reasons(tick),
        ["backfill_staging_unreadable"],
        "{runs:?}"
    );
    // Nothing was promoted or reset, and the symlink was never followed or replaced.
    assert!(!dir.join("shop.duckdb").exists());
    let statuses: Vec<String> = chunks(&root).into_iter().map(|c| c.2).collect();
    assert_eq!(statuses, ["pending", "pending", "completed"]);
    assert!(
        fs::symlink_metadata(&token)
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

#[test]
fn an_unremovable_truncated_scratch_copy_fails_a_bounded_run_instead_of_exiting_ok() {
    // Eight orders a day against a 20-order window cap: the first four-day chunk is
    // truncated, so its unit is discarded and the chunk would split right before the
    // max_chunks bound ends the run without `finish`.
    let noon = |i: i64| EPOCH_START + (i / 8) * 86_400 + 43_200 + (i % 8) * 60;
    let shop = Arc::new(Shop::at((0..64).map(noon)));
    let url = shop.serve();
    let backfill = json!({"enabled": true, "start_date": "2024-01-01", "end_date": "2024-01-08",
                          "chunk_days": 4, "order": "oldest_first"});
    let (_tmp, root) = project(&url, 10, 2, backfill);
    let dir = root.join("work/duckdb");
    // While the chunk loads, its scratch copy becomes a non-empty directory (the load
    // keeps writing the moved file it already opened), so no unlink can discard it.
    let blocker = Arc::new(Mutex::new(None::<PathBuf>));
    {
        let (dir, moved, blocker) = (dir.clone(), root.join("moved.duckdb"), blocker.clone());
        *shop.on_orders.lock().unwrap() = Some(Box::new(move || {
            let scratch = fs::read_dir(&dir)
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|p| {
                    let name = p.file_name().unwrap().to_str().unwrap();
                    name.starts_with("shop.staging.") && name.ends_with(".duckdb")
                })
                .expect("the unit's scratch copy exists while it loads");
            fs::rename(&scratch, &moved).unwrap();
            fs::create_dir(&scratch).unwrap();
            fs::write(scratch.join("keep"), b"keep").unwrap();
            *blocker.lock().unwrap() = Some(scratch);
        }));
    }
    let backfill = ["backfill", "--manifest", MANIFEST];
    let failed = cli(&root, &[&backfill[..], &["--max-chunks", "1"]].concat(), 1);
    let row = &failed["connectors"][0];
    assert_eq!(row["status"], "failed", "{row}");
    assert!(
        row["error"]
            .as_str()
            .unwrap()
            .contains("cannot remove a staged raw database"),
        "{row}"
    );
    assert_eq!(row["chunks_failed_this_run"], 1, "{row}");
    assert_eq!(row["chunks_split_this_run"], 0, "{row}");
    let blocked = blocker.lock().unwrap().take().expect("the hook ran");
    assert!(blocked.is_dir(), "the blocker was removed");
    // The chunk failed instead of splitting, and production was never written.
    let ledger = chunks(&root);
    assert!(ledger.iter().all(|c| c.2 != "split"), "{ledger:?}");
    assert!(
        ledger
            .iter()
            .any(|c| c.0 == "2024-01-01" && c.1 == "2024-01-04" && c.2 == "failed"),
        "{ledger:?}"
    );
    assert!(!dir.join("shop.duckdb").exists());

    // Once the blocker is gone, the failed chunk is retried and the backfill converges.
    fs::remove_dir_all(&blocked).unwrap();
    let done = cli(&root, &backfill, 0);
    assert_eq!(done["connectors"][0]["status"], "ok", "{done}");
    assert_eq!(
        scalar(&db(&root), "SELECT count(*) FROM src_shop.orders"),
        64
    );
    let leftovers: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("shop.staging."))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}
