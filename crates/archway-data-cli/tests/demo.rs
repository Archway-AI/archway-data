#![forbid(unsafe_code)]

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::Duration;

use archway_data_manifest::{connector_db_path, load_manifest};
use duckdb::{AccessMode, Config, Connection};
use serde_json::Value;

const MANIFEST: &str = "store-manifest.json";

fn cli(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_archway-data"));
    cmd.current_dir(root).env_clear();
    cmd
}

fn run(cmd: &mut Command) -> Value {
    let out = cmd.output().unwrap();
    assert!(
        out.status.success(),
        "{cmd:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert_eq!(stdout.lines().count(), 1);
    let value: Value = serde_json::from_str(&stdout).unwrap();
    let mut sorted = value.clone();
    sorted.sort_all_objects();
    assert_eq!(value.to_string(), sorted.to_string());
    value
}

fn query(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |r| r.get(0)).unwrap()
}

#[test]
fn offline_demo_syncs_publishes_and_reconciles_real_databases() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let result = run(cli(&root).args(["demo", "--dir", "."]));
    assert_eq!(result["directory"], root.to_str().unwrap());
    assert_eq!(
        result["manifest_path"],
        root.join(MANIFEST).to_str().unwrap()
    );
    assert!(result.get("ui_url").is_none());
    let k = &result["kpis"];
    assert_eq!(k["currency"], "USD");
    assert_eq!(k["orders"], 24);
    assert_eq!(k["gross_sales"], 1844.0);
    assert_eq!(k["discounts"], 43.0);
    assert_eq!(k["subtotal"], 1801.0);
    assert_eq!(k["refunds"], 162.0);
    assert_eq!(k["total_refunded"], 162.0);
    assert_eq!(k["merchandise_returns"], 162.0);
    assert_eq!(k["shipping_refunds"], 0.0);
    assert_eq!(k["tax_refunds"], 0.0);
    assert_eq!(k["net_sales"], 1639.0);
    assert_eq!(k["aov"], 68.29);
    assert_eq!(k["meta_ads_spend"], 191.25);
    assert_eq!(k["google_ads_spend"], 159.06);
    assert_eq!(k["total_ad_spend"], 350.31);
    assert_eq!(k["attributed_ad_revenue"], 1350.75);
    assert_eq!(k["blended_roas"], 3.86);
    assert_eq!(k["blended_mer"], 4.68);
    assert_eq!(k["total_rows"], 564);
    assert_eq!(k["parquet_files"], 57);
    assert!(k["sync_wall_ms"].as_f64().unwrap() > 0.0);
    assert_eq!(k["connectors_ok"], 5);
    assert_eq!(k["reconcile_checks_passed"], 4);
    assert_eq!(k["reconcile_status"], "ok");
    assert_eq!(k["doctor_status"], result["doctor"]["status"]);
    let manifest = load_manifest(&root.join(MANIFEST)).unwrap();
    assert_eq!(manifest.enabled_connectors().count(), 5);
    for dir in ["work", "state", "receipts", "sources", "lake"] {
        assert_eq!(
            fs::metadata(root.join(dir)).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    for connector in manifest.enabled_connectors() {
        assert!(connector.required_env.is_empty());
        let path = connector.spec_path.as_ref().unwrap();
        let spec: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(spec["auth"]["type"], "none");
        assert_eq!(
            spec["base_url"],
            format!("https://{}.demo.invalid", connector.name)
        );
        assert!(spec.get("vars").is_none());
        assert_eq!(spec["compat_views"]["enabled"], true);
        assert!(path.with_file_name("compat_views.sql").is_file());
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let path = connector_db_path(&manifest, connector).unwrap();
        let db = Connection::open_with_flags(
            path,
            Config::default().access_mode(AccessMode::ReadOnly).unwrap(),
        )
        .unwrap();
        let views = format!(
            "SELECT count(*) FROM information_schema.views WHERE table_schema = '{}_fivetran'",
            connector.name
        );
        assert!(query(&db, &views) > 0);
        match connector.name.as_str() {
            "shopify" => {
                assert_eq!(
                    query(
                        &db,
                        "SELECT count(*) FROM shopify_fivetran.discount_allocation"
                    ),
                    6
                );
                assert_eq!(
                    query(&db, r#"SELECT count(*) FROM shopify_fivetran."order""#),
                    24
                );
                assert_eq!(
                    query(&db, "SELECT count(*) FROM src_shopify.order_line_refunds"),
                    3
                );
                assert_eq!(query(&db, "SELECT count(*) FROM src_shopify.customers"), 12);
            }
            "klaviyo" => {
                assert_eq!(query(&db, "SELECT count(*) FROM src_klaviyo.profiles"), 12);
                assert_eq!(
                    query(
                        &db,
                        "SELECT count(*) FROM klaviyo_fivetran.campaign c
                        JOIN klaviyo_fivetran.campaign_message m ON m.campaign_id = c.id
                        JOIN klaviyo_fivetran.campaign_audience a
                          ON a.campaign_id = c.id AND a.id = m.audience_id
                        WHERE m.id = (c.message_ids->>'$[0].id')
                          AND a.id = (c.audience_ids->>'$[0].id')
                          AND m.status = 'sent' AND m.send_time IS NOT NULL"
                    ),
                    2
                );
            }
            "meta_ads" => assert_eq!(
                query(
                    &db,
                    "SELECT count(DISTINCT date) FROM src_meta_ads.insights"
                ),
                30
            ),
            "google_ads" => assert_eq!(
                query(
                    &db,
                    "SELECT count(DISTINCT date) FROM src_google_ads.campaign_stats"
                ),
                30
            ),
            "stripe" => assert_eq!(
                query(
                    &db,
                    "SELECT sum(amount - amount_refunded)::BIGINT FROM src_stripe.charges"
                ),
                175900
            ),
            other => panic!("unexpected connector {other}"),
        }
    }
    let orders = root.join("lake/shopify/orders/**/*.parquet");
    let published: i64 = Connection::open_in_memory()
        .unwrap()
        .query_row(
            "SELECT count(*) FROM read_parquet(?)",
            [orders.to_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(published, 24);
    let doctor = run(cli(&root).args(["doctor", "--manifest", MANIFEST]));
    assert_eq!(doctor["summary"]["fail"], 0);
    for check in doctor["checks"].as_array().unwrap() {
        if check["name"] != "disk" {
            assert_eq!(check["status"], "ok", "{check}");
        }
    }
    assert_eq!(
        run(cli(&root).args(["reconcile", "--manifest", MANIFEST]))["status"],
        "ok"
    );
    assert_eq!(
        run(cli(&root).args(["healthcheck", "--manifest", MANIFEST]))["status"],
        "healthy"
    );
    assert_eq!(
        run(cli(&root)
            .arg("healthcheck")
            .env("ARCHWAY_SYNC_MANIFEST", root.join(MANIFEST)))["status"],
        "healthy"
    );

    // A changed subtotal breaks both per-order consistency checks.
    let path = connector_db_path(&manifest, manifest.connector("shopify").unwrap()).unwrap();
    Connection::open(path)
        .unwrap()
        .execute_batch("UPDATE src_shopify.orders SET subtotal_price = subtotal_price + 1")
        .unwrap();
    let mismatch = cli(&root)
        .args(["reconcile", "--manifest", MANIFEST])
        .output()
        .unwrap();
    assert_eq!(mismatch.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&mismatch.stdout).unwrap();
    assert_eq!(report["status"], "mismatch");
    assert!(
        !cli(&root)
            .args(["demo", "--dir", "."])
            .output()
            .unwrap()
            .status
            .success()
    );
    fs::write(root.join("unrelated.txt"), "keep").unwrap();
    let fresh = run(cli(&root).args(["demo", "--dir", ".", "--force"]));
    assert_eq!(fresh["kpis"]["net_sales"], k["net_sales"]);
    assert_eq!(fresh["kpis"]["parquet_files"], k["parquet_files"]);
    assert_eq!(fs::read_dir(root.join("receipts")).unwrap().count(), 1);
    assert_eq!(
        fs::read_to_string(root.join("unrelated.txt")).unwrap(),
        "keep"
    );
}

fn sales_fixture(fixture: &str) -> Connection {
    static SALES: OnceLock<String> = OnceLock::new();
    let sql = SALES.get_or_init(|| {
        let tmp = tempfile::tempdir().unwrap();
        run(cli(tmp.path()).args(["demo", "--dir", "."]));
        fs::read_to_string(tmp.path().join("sources/shopify/sales.sql")).unwrap()
    });
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE SCHEMA src_shopify;
         SET schema = 'src_shopify';
         CREATE TABLE orders (id BIGINT, currency VARCHAR, total_discounts DECIMAL(18,4),
                              subtotal_price DECIMAL(18,4), current_subtotal_price DECIMAL(18,4),
                              test BOOLEAN DEFAULT false, taxes_included BOOLEAN DEFAULT false);
         CREATE TABLE order_line_items (order_id BIGINT, price DECIMAL(18,4), quantity BIGINT,
             id VARCHAR, gift_card BOOLEAN DEFAULT false, discount_allocations JSON,
             total_discount DECIMAL(18,4), tax_lines JSON);
         CREATE TABLE refunds (id VARCHAR, order_id BIGINT, total_refunded DECIMAL(18,4));
         CREATE TABLE order_line_refunds (refund_id VARCHAR, subtotal DECIMAL(18,4),
             total_tax DECIMAL(18,4), order_line_id VARCHAR);
         CREATE TABLE refund_shipping_lines (refund_id VARCHAR, subtotal DECIMAL(18,4), total_tax DECIMAL(18,4));
         CREATE TABLE order_adjustments (refund_id VARCHAR, reason VARCHAR, amount DECIMAL(18,4), tax_amount DECIMAL(18,4));
         INSERT INTO orders (id,currency,total_discounts,subtotal_price) VALUES (1, 'USD', 10, 90);
         INSERT INTO order_line_items (order_id,price,quantity) VALUES (1, 50, 2);",
    )
    .unwrap();
    db.execute_batch(fixture).unwrap();
    db.execute_batch(&format!("CREATE VIEW sales AS {sql}"))
        .unwrap();
    db
}

fn check_sales(fixture: &str, expected: [&str; 5]) {
    let db = sales_fixture(fixture);
    let actual: [String; 5] = db
        .query_row(
            "SELECT merchandise_returns::VARCHAR, shipping_refunds::VARCHAR,
                    tax_refunds::VARCHAR, total_refunded::VARCHAR, net_sales::VARCHAR
             FROM sales",
            [],
            |row| {
                Ok([
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ])
            },
        )
        .unwrap();
    assert_eq!(actual, expected);
}

#[test]
fn shipping_only_refund_preserves_net_sales() {
    check_sales(
        "INSERT INTO refunds VALUES ('a', 1, 5.1234);
         INSERT INTO order_adjustments VALUES ('a', 'SHIPPING_REFUND', 5.1234, 0);",
        ["0.0000", "5.1234", "0.0000", "5.1234", "90.0000"],
    );
}

#[test]
fn tax_only_refund_preserves_net_sales() {
    check_sales(
        "INSERT INTO refunds VALUES ('a', 1, 3.4567);
         INSERT INTO order_line_refunds (refund_id,subtotal,total_tax) VALUES ('a', 0, 1.2345);
         INSERT INTO order_adjustments VALUES ('a', 'Tax refund', 2.2222, 0);",
        ["0.0000", "0.0000", "3.4567", "3.4567", "90.0000"],
    );
}

#[test]
fn tax_adjustment_with_both_amounts_counts_the_refund_once() {
    check_sales(
        "INSERT INTO refunds VALUES ('a', 1, 2.2222);
         INSERT INTO order_adjustments VALUES ('a', 'Tax refund', 2.2222, 2.2222);",
        ["0.0000", "0.0000", "2.2222", "2.2222", "90.0000"],
    );
}

#[test]
fn no_usd_orders_returns_zero_totals() {
    let db = sales_fixture("UPDATE orders SET currency = 'EUR'");
    assert_eq!(
        query(
            &db,
            "SELECT count(*) FROM sales
             WHERE orders = 0 AND gross_sales = 0 AND discounts = 0 AND subtotal = 0
               AND total_refunded = 0 AND merchandise_returns = 0 AND shipping_refunds = 0
               AND tax_refunds = 0 AND net_sales = 0"
        ),
        1
    );
}

#[test]
fn refund_without_a_breakdown_does_not_imply_a_merchandise_return() {
    check_sales(
        "INSERT INTO refunds VALUES ('a', 1, 7.25);",
        ["0.0000", "0.0000", "0.0000", "7.2500", "90.0000"],
    );
}

#[test]
fn partial_return_uses_the_discounted_line_subtotal_once() {
    check_sales(
        "INSERT INTO refunds VALUES ('a', 1, 48.2501);
         INSERT INTO order_line_refunds (refund_id,subtotal,total_tax) VALUES ('a', 45, 2);
         INSERT INTO order_adjustments VALUES ('a', 'Restocking fee', -2, 0),
                                              ('a', 'Shipping refund', 3, 0.2501);",
        ["43.0000", "3.0000", "2.2501", "48.2501", "47.0000"],
    );
}

#[test]
fn shipping_lines_and_tax_credits_do_not_multiply_returned_merchandise() {
    check_sales(
        "INSERT INTO refunds VALUES ('a', 1, 53.9501);
         INSERT INTO order_line_refunds (refund_id,subtotal,total_tax) VALUES ('a', 45, 2);
         INSERT INTO refund_shipping_lines VALUES ('a', 4, 0.15), ('a', 1, 0.05);
         INSERT INTO order_adjustments VALUES ('a', 'Restocking fee', -2, 0),
                                              ('a', 'Shipping refund', 3, 0.2501),
                                              ('a', 'REFUND_DISCREPANCY', 0, -0.50);",
        ["43.0000", "8.0000", "2.9501", "53.9501", "47.0000"],
    );
}

#[test]
fn usd_sales_exclude_eur_orders_lines_and_refunds() {
    check_sales(
        "INSERT INTO orders (id,currency,total_discounts,subtotal_price) VALUES (2, 'EUR', 1, 19);
         INSERT INTO order_line_items (order_id,price,quantity) VALUES (2, 20, 1);
         INSERT INTO refunds VALUES ('b', 2, 15);
         INSERT INTO order_line_refunds (refund_id,subtotal,total_tax) VALUES ('b', 10, 1);
         INSERT INTO order_adjustments VALUES ('b', 'shipping', 4, 0);",
        ["0.0000", "0.0000", "0.0000", "0.0000", "90.0000"],
    );
}

fn assert_force_refused(root: &Path) {
    let out = cli(root)
        .args(["demo", "--dir", ".", "--force"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let error: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(
        error["error"],
        "refusing to use --force on a non-empty directory without a valid .archway-demo marker"
    );
    assert_eq!(fs::read_dir(root).unwrap().count(), 1);
}

#[test]
fn force_refuses_to_claim_a_directory_with_an_unrelated_file() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let unrelated = root.join("unrelated.txt");
    fs::write(&unrelated, "keep").unwrap();
    assert_force_refused(&root);
    assert!(!root.join(".archway-demo").exists());
    assert_eq!(fs::read_to_string(unrelated).unwrap(), "keep");
}

#[test]
fn force_requires_exact_marker_contents_without_overwriting_invalid_markers() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let marker = root.join(".archway-demo");
    for fake in [
        "archway-data demo\nextra",
        "archway-data demo!",
        "archway-data demo",
    ] {
        fs::write(&marker, fake).unwrap();
        assert_force_refused(&root);
        assert_eq!(fs::read_to_string(&marker).unwrap(), fake);
    }
}

#[test]
fn force_refuses_symlinked_paths_and_unrelated_projects() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::create_dir(root.join("existing")).unwrap();
    fs::create_dir(root.join("existing/work")).unwrap();
    fs::write(root.join("existing/work/data"), "keep").unwrap();
    symlink(root.join("existing"), root.join("link")).unwrap();
    symlink(root.join("existing/work"), root.join("lake")).unwrap();
    for dir in ["link/subdir", "existing", "."] {
        assert!(
            !cli(&root)
                .args(["demo", "--dir", dir, "--force"])
                .output()
                .unwrap()
                .status
                .success()
        );
    }
    assert!(!root.join("existing/subdir").exists());
    assert_eq!(
        fs::read_to_string(root.join("existing/work/data")).unwrap(),
        "keep"
    );
    assert!(
        !cli(&root)
            .args(["demo", "--serve", "--addr", "0.0.0.0:0"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(!root.join("archway-demo").exists());
}

struct Dashboard(Child);

impl Drop for Dashboard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn get(addr: &str, path: &str) -> Value {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{path} {response}");
    serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[test]
fn demo_serves_live_dashboard_until_sigterm() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let mut server = Dashboard(
        cli(&root)
            .args(["demo", "--serve", "--addr", "127.0.0.1:0"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
    let summary: Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
    let addr = summary["ui_url"]
        .as_str()
        .unwrap()
        .strip_prefix("http://")
        .unwrap();
    assert_eq!(summary["studio_url"], format!("http://{addr}/studio"));
    assert!(summary.get("browser").is_none());
    assert_eq!(get(addr, "/healthz")["status"], "healthy");
    let overview = get(addr, "/api/overview");
    assert_eq!(overview["status"], "healthy");
    assert!(!overview["recent_runs"].as_array().unwrap().is_empty());
    let connectors = overview["connectors"].as_array().unwrap();
    assert_eq!(connectors.len(), 5);
    for row in connectors {
        assert_eq!(row["last_sync_status"], "ok");
        assert!(row["schema_drift"].is_object());
        assert_eq!(
            row["publish_targets"][0]["destination_kind"],
            "parquet_lake"
        );
        if matches!(row["name"].as_str(), Some("shopify" | "meta_ads")) {
            assert_eq!(row["last_parity_status"], "ok");
        }
    }
    let receipts = get(addr, "/api/receipts");
    let receipt = &receipts["receipts"][0];
    assert_eq!(receipt["schema"], "archway.sync-receipt/1");
    let publishes = receipt["publishes"].as_array().unwrap();
    assert_eq!(publishes.len(), 5);
    assert!(
        publishes
            .iter()
            .all(|p| p["ok"] == true && p["rows_exported"].as_u64().unwrap() > 0)
    );
    let raw = root
        .join("archway-demo/receipts")
        .join(receipt["run_id"].as_str().unwrap())
        .join("summary.json");
    let doc: Value = serde_json::from_slice(&fs::read(raw).unwrap()).unwrap();
    for row in doc["connectors"].as_array().unwrap() {
        assert_eq!(row["auto_publish"]["schema"], "archway.auto-publish/1");
        assert_eq!(row["auto_publish"]["results"][0]["ok"], true);
    }
    assert_eq!(get(addr, "/api/doctor")["summary"]["fail"], 0);
    assert!(
        Command::new("kill")
            .args(["-TERM", &server.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(server.0.wait().unwrap().success());
    assert!(lines.next().is_none());
}

struct Reply {
    code: u16,
    headers: String,
    body: String,
}

impl Reply {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim())
        })
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|e| panic!("{e}: {}", self.body))
    }
}

fn http(addr: &str, method: &str, path: &str, extra: &[(&str, &str)], body: &str) -> Reply {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut request = format!("{method} {path} HTTP/1.1\r\nConnection: close\r\n");
    if !extra
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("host"))
    {
        request.push_str(&format!("Host: {addr}\r\n"));
    }
    for (name, value) in extra {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
    // A server may answer an oversized body before reading all of it.
    let _ = stream.write_all(request.as_bytes());
    let mut raw = Vec::new();
    let _ = stream.read_to_end(&mut raw);
    let raw = String::from_utf8(raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    Reply {
        code: head[9..12].parse().unwrap(),
        headers: head.to_owned(),
        body: body.to_owned(),
    }
}

fn studio_query(addr: &str, connector: &str, sql: &str) -> Reply {
    let body = serde_json::json!({"connector": connector, "sql": sql}).to_string();
    http(
        addr,
        "POST",
        "/api/studio/query",
        &[("Content-Type", "application/json")],
        &body,
    )
}

fn header_digest(page: &str, tag: &str) -> String {
    use base64::Engine;
    use sha2::Digest;
    let inner = page
        .split_once(&format!("<{tag}>"))
        .unwrap()
        .1
        .split_once(&format!("</{tag}>"))
        .unwrap()
        .0;
    base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(inner))
}

fn stop(mut server: Dashboard) {
    assert!(
        Command::new("kill")
            .args(["-TERM", &server.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(server.0.wait().unwrap().success());
}

fn db_files(root: &Path) -> Vec<(String, u64, std::time::SystemTime)> {
    let mut files: Vec<_> = fs::read_dir(root.join("archway-demo/work/duckdb"))
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            let meta = e.metadata().unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                meta.len(),
                meta.modified().unwrap(),
            )
        })
        .collect();
    files.sort();
    files
}

#[test]
fn demo_open_serves_the_studio_cockpit_read_only() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let mut server = Dashboard(
        cli(&root)
            .args(["demo", "--open", "--addr", "127.0.0.1:0"])
            .env("ARCHWAY_NO_BROWSER", "1")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
    let summary: Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
    let mut sorted = summary.clone();
    sorted.sort_all_objects();
    assert_eq!(summary.to_string(), sorted.to_string());
    assert_eq!(summary["browser"], "disabled");
    let studio_url = summary["studio_url"].as_str().unwrap();
    let addr = studio_url
        .strip_prefix("http://127.0.0.1:")
        .and_then(|rest| rest.strip_suffix("/studio"))
        .map(|port| format!("127.0.0.1:{port}"))
        .unwrap();
    assert_eq!(summary["ui_url"], format!("http://{addr}"));
    let before = db_files(&root);
    let work = root.join("archway-demo/work");
    let work = work.to_str().unwrap();

    // Page: self-contained, pinned by exact script and style digests.
    let page = http(&addr, "GET", "/studio", &[], "");
    assert_eq!(page.code, 200);
    assert!(
        page.header("content-type")
            .unwrap()
            .starts_with("text/html")
    );
    assert_eq!(page.header("x-frame-options"), Some("DENY"));
    assert_eq!(page.header("x-content-type-options"), Some("nosniff"));
    assert_eq!(page.header("referrer-policy"), Some("no-referrer"));
    let csp = page.header("content-security-policy").unwrap();
    for tag in ["script", "style"] {
        let digest = header_digest(&page.body, tag);
        assert!(
            csp.contains(&format!("{tag}-src 'sha256-{digest}'")),
            "{tag} digest missing from {csp}"
        );
    }
    assert!(csp.contains("default-src 'none'"));
    assert!(!page.body.contains("https://"));

    // KPIs: the same totals the demo printed, a 30-day series and parity.
    let kpis = http(&addr, "GET", "/api/studio/kpis", &[], "").json();
    assert_eq!(kpis["status"], "ok");
    assert_eq!(kpis["merchant_id"], "northwind-goods");
    assert_eq!(kpis["active_connectors"], 5);
    assert_eq!(kpis["parity"]["status"], "ok");
    let t = &kpis["totals"];
    assert_eq!(t["orders"], 24);
    assert_eq!(t["net_sales"], 1639.0);
    assert_eq!(t["refunds"], 162.0);
    assert_eq!(t["ad_spend"], 350.31);
    assert_eq!(t["blended_roas"], 3.86);
    assert_eq!(t["mer"], 4.68);
    assert_eq!(t["net_sales"], summary["kpis"]["net_sales"]);
    let daily = kpis["daily"].as_array().unwrap();
    assert_eq!(daily.len(), 30);
    let spend: f64 = daily.iter().map(|d| d["ad_spend"].as_f64().unwrap()).sum();
    assert!((spend - 350.31).abs() < 0.005, "{spend}");
    assert_eq!(
        daily
            .iter()
            .map(|d| d["orders"].as_i64().unwrap())
            .sum::<i64>(),
        24
    );

    // Schema: raw tables and Fivetran-compatible views for every connector.
    let schema = http(&addr, "GET", "/api/studio/schema", &[], "").json();
    let connectors = schema["connectors"].as_array().unwrap();
    assert_eq!(connectors.len(), 5);
    for c in connectors {
        assert_eq!(c["status"], "ok", "{c}");
        let objects = c["objects"].as_array().unwrap();
        let name = c["connector"].as_str().unwrap();
        assert!(objects.iter().any(|o| o["kind"] == "table"));
        assert!(objects.iter().any(|o| o["kind"] == "view"
            && o["schema"] == format!("{name}_fivetran")
            && o["compat_view"] == true));
    }
    let shopify = &connectors
        .iter()
        .find(|c| c["connector"] == "shopify")
        .unwrap()["objects"];
    let order = shopify
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["schema"] == "shopify_fivetran" && o["name"] == "order")
        .unwrap();
    assert!(
        order["columns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "current_subtotal_price" && c["type"] == "DECIMAL(18,4)")
    );

    // Savings: live what-if pricing with a bounded MAR.
    let savings = http(&addr, "GET", "/api/studio/savings?mar=5000000", &[], "");
    assert_eq!(savings.code, 200);
    assert_eq!(savings.json()["savings"]["vs_fivetran_annual_usd"], 29856.0);
    assert_eq!(
        http(&addr, "GET", "/api/studio/savings?mar=1000000001", &[], "").code,
        400
    );

    // Query: a valid SELECT, the four presets and the row cap.
    let count = studio_query(
        &addr,
        "shopify",
        r#"SELECT count(*) AS n FROM shopify_fivetran."order";"#,
    );
    assert_eq!(count.code, 200, "{}", count.body);
    let count = count.json();
    assert_eq!(count["rows"], serde_json::json!([[24]]));
    assert_eq!(
        count["columns"][0],
        serde_json::json!({"name": "n", "type": "BIGINT"})
    );
    assert_eq!(count["truncated"], false);
    assert!(count["elapsed_ms"].is_u64());
    for (connector, sql) in [
        (
            "shopify",
            "SELECT CAST(left(CAST(created_at AS VARCHAR), 10) AS DATE) AS day, count(*) AS orders, sum(current_subtotal_price) AS net_sales FROM src_shopify.orders WHERE currency = 'USD' GROUP BY 1 ORDER BY 1",
        ),
        (
            "shopify",
            "SELECT l.title AS product_title, o.currency, sum(l.quantity) AS units, sum(l.price * l.quantity) AS gross_revenue FROM src_shopify.order_line_items AS l JOIN src_shopify.orders AS o ON o.id = l.order_id WHERE NOT coalesce(l.gift_card, false) AND NOT coalesce(o.test, false) GROUP BY l.title, o.currency ORDER BY o.currency, gross_revenue DESC LIMIT 10",
        ),
        ("google_ads", channel_performance_preset().as_str()),
        (
            "shopify",
            "SELECT id, name, created_at, currency, subtotal_price, current_subtotal_price, financial_status FROM shopify_fivetran.\"order\" ORDER BY created_at LIMIT 25 -- preview",
        ),
    ] {
        let reply = studio_query(&addr, connector, sql);
        assert_eq!(reply.code, 200, "{sql}: {}", reply.body);
        assert!(reply.json()["row_count"].as_u64().unwrap() > 0, "{sql}");
    }
    let capped = http(
        &addr,
        "POST",
        "/api/studio/query",
        &[("Content-Type", "application/json")],
        r#"{"connector":"shopify","sql":"SELECT * FROM src_shopify.orders","limit":5}"#,
    )
    .json();
    assert_eq!(capped["row_count"], 5);
    assert_eq!(capped["truncated"], true);

    // Refusals: writes, file readers, unknown connectors and malformed requests.
    for sql in [
        "DROP TABLE src_shopify.orders",
        "DELETE FROM src_shopify.orders",
        "UPDATE src_shopify.orders SET subtotal_price = 0",
        "CREATE TABLE src_shopify.x AS SELECT 1",
        "COPY src_shopify.orders TO 'leak.csv'",
        "EXPORT DATABASE 'leak'",
        "ATTACH 'other.duckdb' AS other",
        "PRAGMA database_list",
        "SET enable_external_access = true",
        "SELECT * FROM read_csv_auto('/etc/passwd')",
        "SELECT * FROM '/etc/passwd.csv'",
        "SELECT getenv('HOME')",
        "SELECT * FROM duckdb_secrets()",
        "SELECT 1; DROP TABLE src_shopify.orders",
    ] {
        let reply = studio_query(&addr, "shopify", sql);
        assert_eq!(reply.code, 400, "{sql}: {}", reply.body);
        assert_eq!(reply.json()["status"], "rejected", "{sql}");
    }
    assert_eq!(studio_query(&addr, "nope", "SELECT 1").code, 400);
    let missing = studio_query(&addr, "shopify", "SELECT * FROM src_shopify.no_such_table");
    assert_eq!(missing.code, 400);
    assert!(!missing.body.contains(work), "{}", missing.body);
    let big = format!(
        r#"{{"connector":"shopify","sql":"SELECT 1 {}"}}"#,
        " ".repeat(40 * 1024)
    );
    assert_eq!(
        http(
            &addr,
            "POST",
            "/api/studio/query",
            &[("Content-Type", "application/json")],
            &big
        )
        .code,
        413
    );
    assert_eq!(
        http(
            &addr,
            "POST",
            "/api/studio/query",
            &[("Content-Type", "text/plain")],
            r#"{"connector":"shopify","sql":"SELECT 1"}"#
        )
        .code,
        415
    );
    for path in ["/studio", "/api/studio/kpis"] {
        assert_eq!(
            http(&addr, "GET", path, &[("Host", "evil.example")], "").code,
            421
        );
    }
    assert_eq!(
        http(
            &addr,
            "POST",
            "/api/studio/query",
            &[
                ("Content-Type", "application/json"),
                ("Origin", "http://evil.example")
            ],
            r#"{"connector":"shopify","sql":"SELECT 1"}"#
        )
        .code,
        403
    );

    // Nothing was written: same files, sizes and modification times, same data.
    assert_eq!(db_files(&root), before);
    stop(server);
    assert!(lines.next().is_none());
    let manifest = load_manifest(&root.join("archway-demo").join(MANIFEST)).unwrap();
    let shop = connector_db_path(&manifest, manifest.connector("shopify").unwrap()).unwrap();
    let db = Connection::open_with_flags(
        shop,
        Config::default().access_mode(AccessMode::ReadOnly).unwrap(),
    )
    .unwrap();
    assert_eq!(query(&db, "SELECT count(*) FROM src_shopify.orders"), 24);
    drop(db);

    // `archway-data ui` serves the same cockpit and scrubs manifest secrets from results.
    const SECRET: &str = "northwind-studio-secret-value";
    let path = root.join("archway-demo").join(MANIFEST);
    let mut doc: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    doc["connectors"][0]["required_env"] = serde_json::json!(["STUDIO_DEMO_TOKEN"]);
    fs::write(&path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    let mut ui = Dashboard(
        cli(&root)
            .args(["ui", "--manifest"])
            .arg(&path)
            .args(["--addr", "127.0.0.1:0"])
            .env("STUDIO_DEMO_TOKEN", SECRET)
            .stderr(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(ui.0.stderr.as_mut().unwrap())
        .read_line(&mut line)
        .unwrap();
    let started: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(started["event"], "ui_listening");
    let addr = started["addr"].as_str().unwrap().to_owned();
    assert_eq!(started["studio_url"], format!("http://{addr}/studio"));
    assert_eq!(http(&addr, "GET", "/studio", &[], "").code, 200);
    let leaked = studio_query(
        &addr,
        "shopify",
        &format!("SELECT '{SECRET}' AS token, count(*) AS n FROM src_shopify.orders"),
    );
    assert_eq!(leaked.code, 200, "{}", leaked.body);
    assert!(!leaked.body.contains(SECRET));
    assert_eq!(leaked.json()["rows"][0][0], "[REDACTED]");
    let failed = studio_query(
        &addr,
        "shopify",
        &format!("SELECT CAST('{SECRET}' AS INTEGER)"),
    );
    assert_eq!(failed.code, 400);
    assert!(!failed.body.contains(SECRET), "{}", failed.body);
    for path in ["/api/studio/kpis", "/api/studio/schema"] {
        let reply = http(&addr, "GET", path, &[], "");
        assert_eq!(reply.code, 200, "{path}");
        assert!(!reply.body.contains(SECRET));
    }
    stop(ui);
}

// ------------------------------------------------------------ studio financial regressions

/// A synced demo project in its own directory, ready for fixture edits.
fn demo_project() -> (tempfile::TempDir, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    run(cli(&root).args(["demo", "--dir", "."]));
    (tmp, root)
}

fn demo_db(root: &Path, connector: &str) -> std::path::PathBuf {
    let manifest = load_manifest(&root.join(MANIFEST)).unwrap();
    connector_db_path(&manifest, manifest.connector(connector).unwrap()).unwrap()
}

/// Apply `sql` to a connector database while no server holds it open.
fn edit_db(root: &Path, connector: &str, sql: &str) {
    Connection::open(demo_db(root, connector))
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

fn serve_ui(cwd: &Path, manifest: &Path) -> (Dashboard, String) {
    let mut ui = Dashboard(
        cli(cwd)
            .args(["ui", "--manifest"])
            .arg(manifest)
            .args(["--addr", "127.0.0.1:0"])
            .stderr(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(ui.0.stderr.as_mut().unwrap())
        .read_line(&mut line)
        .unwrap();
    let started: Value = serde_json::from_str(&line).unwrap_or_else(|e| panic!("{e}: {line}"));
    assert_eq!(started["event"], "ui_listening", "{line}");
    let addr = started["addr"].as_str().unwrap().to_owned();
    (ui, addr)
}

fn kpis(addr: &str) -> Value {
    let reply = http(addr, "GET", "/api/studio/kpis", &[], "");
    assert_eq!(reply.code, 200, "{}", reply.body);
    reply.json()
}

const SHOPIFY_EVENTS_FIXTURE: &str = r#"
    DELETE FROM src_shopify.order_adjustments;
    DELETE FROM src_shopify.order_line_refunds;
    DELETE FROM src_shopify.refund_shipping_lines;
    DELETE FROM src_shopify.refunds;
    DELETE FROM src_shopify.order_line_items;
    DELETE FROM src_shopify.orders;
    INSERT INTO src_shopify.orders (_archway_pk, id, currency, created_at, processed_at,
                                    total_discounts, subtotal_price, test, taxes_included) VALUES
        ('1', 1, 'USD', '2026-03-01 10:00:00+00', '2026-03-01 10:00:00+00', 10, 90, false, false),
        ('2', 2, 'USD', '2026-03-01 11:00:00+00', '2026-03-01 11:00:00+00', 0, 500, true, false),
        ('3', 3, 'USD', '2026-03-01 12:00:00+00', NULL, 0, 70, NULL, false),
        ('4', 4, 'USD', '2026-03-03 09:00:00+00', '2026-03-03 09:00:00+00', 0, 120, false, true),
        ('5', 5, 'EUR', '2026-03-02 09:00:00+00', '2026-03-02 09:00:00+00', 0, 999, false, false);
    INSERT INTO src_shopify.order_line_items (_archway_pk, id, order_id, price, quantity, gift_card,
                                              tax_lines, discount_allocations, total_discount) VALUES
        ('l1', 'l1', 1, 100, 1, false, '[]', '[]', 10),
        ('l2', 'l2', 2, 500, 1, false, '[]', '[]', 0),
        ('l3a', 'l3a', 3, 50, 1, true, '[]', '[]', 0),
        ('l3b', 'l3b', 3, 20, 1, false, '[]', '[]', 0),
        ('l4', 'l4', 4, 60, 2, false, '[{"priceSet":{"shopMoney":{"amount":"20.00"}}}]', '[]', 0),
        ('l5', 'l5', 5, 999, 1, false, '[]', '[]', 0);
    INSERT INTO src_shopify.refunds (_archway_pk, id, order_id, created_at, processed_at, total_refunded) VALUES
        ('r1', 'r1', 1, '2026-03-01 23:00:00+00', '2026-03-02 08:00:00+00', 45),
        ('r2', 'r2', 4, '2026-03-05 10:00:00+00', NULL, 60),
        ('r3', 'r3', 2, '2026-03-02 10:00:00+00', '2026-03-02 10:00:00+00', 500);
    INSERT INTO src_shopify.order_line_refunds (_archway_pk, id, refund_id, order_line_id, quantity,
                                                subtotal, total_tax) VALUES
        ('c1', 'c1', 'r1', 'l1', 1, 40, 0),
        ('c2', 'c2', 'r2', 'l4', 1, 60, 10),
        ('c3', 'c3', 'r3', 'l2', 1, 500, 0);
    INSERT INTO src_shopify.order_adjustments (_archway_pk, id, refund_id, reason, amount, tax_amount) VALUES
        ('a1', 'a1', 'r1', 'SHIPPING_REFUND', 5, 0);
"#;

#[test]
fn studio_kpis_use_event_dated_accounting_per_currency() {
    let (_tmp, root) = demo_project();
    edit_db(&root, "shopify", SHOPIFY_EVENTS_FIXTURE);
    // A EUR ad account never joins USD totals.
    edit_db(
        &root,
        "meta_ads",
        "UPDATE src_meta_ads.accounts SET currency = 'EUR'",
    );
    let (ui, addr) = serve_ui(&root, &root.join(MANIFEST));
    let k = kpis(&addr);
    assert_eq!(k["status"], "ok", "{k}");
    assert_eq!(k["currency"], "USD");
    assert_eq!(k["multi_currency"], true);
    assert_eq!(k["currencies"], serde_json::json!(["EUR", "USD"]));
    let eur = k["by_currency"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["currency"] == "EUR")
        .unwrap();
    assert_eq!(eur["orders"], 1);
    assert_eq!(eur["net_sales"], 999.0);

    // Test order 2 and its refund are excluded, the gift card line is not merchandise, the
    // tax-inclusive order drops its $20 tax and each refund lands on its own event date.
    let t = &k["totals"];
    assert_eq!(t["orders"], 3, "{t}");
    assert_eq!(t["gross_sales"], 220.0);
    assert_eq!(t["discounts"], 10.0);
    assert_eq!(t["returns"], 90.0);
    assert_eq!(t["net_sales"], 120.0);
    assert_eq!(t["refunds"], 105.0);
    assert_eq!(t["ad_spend"], Value::Null);
    assert_eq!(t["blended_roas"], Value::Null);
    assert_eq!(t["mer"], Value::Null);
    assert_eq!(t["meta_ads_spend"], Value::Null);
    assert_eq!(t["google_ads_spend"], 159.06);
    let reason = k["ad_spend_unavailable_reason"].as_str().unwrap();
    assert!(
        reason.contains("meta_ads") && reason.contains("EUR"),
        "{reason}"
    );

    // A contiguous 30-day calendar window ending on the latest event, zero-filled.
    let daily = k["daily"].as_array().unwrap();
    assert_eq!(daily.len(), 30);
    assert_eq!(daily[0]["date"], "2026-02-04");
    assert_eq!(daily[29]["date"], "2026-03-05");
    assert_eq!(k["daily_window"]["start"], "2026-02-04");
    assert_eq!(k["daily_window"]["end"], "2026-03-05");
    assert_eq!(k["daily_window"]["observed_days"], 4);
    let day = |date: &str| daily.iter().find(|d| d["date"] == date).unwrap().clone();
    let expect = |date: &str, orders: i64, net: f64, returns: f64, refunds: f64| {
        let d = day(date);
        assert_eq!(d["orders"], orders, "{d}");
        assert_eq!(d["net_sales"], net, "{d}");
        assert_eq!(d["returns"], returns, "{d}");
        assert_eq!(d["refunds"], refunds, "{d}");
        assert_eq!(d["ad_spend"], Value::Null, "{d}");
    };
    expect("2026-03-01", 2, 110.0, 0.0, 0.0);
    expect("2026-03-02", 0, -40.0, 40.0, 45.0);
    expect("2026-03-03", 1, 100.0, 0.0, 0.0);
    expect("2026-03-04", 0, 0.0, 0.0, 0.0);
    expect("2026-03-05", 0, -50.0, 50.0, 60.0);
    expect("2026-02-04", 0, 0.0, 0.0, 0.0);
    let net: f64 = daily.iter().map(|d| d["net_sales"].as_f64().unwrap()).sum();
    assert_eq!(net, 120.0);

    // The Daily net sales preset is the very same query, in exact decimals.
    let preset = k["presets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["label"] == "Daily net sales")
        .unwrap();
    assert_eq!(preset["connector"], "shopify");
    let rows = studio_query(&addr, "shopify", preset["sql"].as_str().unwrap());
    assert_eq!(rows.code, 200, "{}", rows.body);
    let rows = rows.json();
    let names: Vec<_> = rows["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        names,
        [
            "event_date",
            "currency",
            "orders",
            "gross_sales",
            "discounts",
            "order_edits",
            "returns",
            "net_sales",
            "refunds"
        ]
    );
    assert_eq!(
        rows["rows"],
        serde_json::json!([
            [
                "2026-03-01",
                "USD",
                2,
                "120.0000",
                "10.0000",
                "0.0000",
                "0.0000",
                "110.0000",
                "0.0000"
            ],
            [
                "2026-03-02",
                "EUR",
                1,
                "999.0000",
                "0.0000",
                "0.0000",
                "0.0000",
                "999.0000",
                "0.0000"
            ],
            [
                "2026-03-02",
                "USD",
                0,
                "0.0000",
                "0.0000",
                "0.0000",
                "40.0000",
                "-40.0000",
                "45.0000"
            ],
            [
                "2026-03-03",
                "USD",
                1,
                "100.0000",
                "0.0000",
                "0.0000",
                "0.0000",
                "100.0000",
                "0.0000"
            ],
            [
                "2026-03-05",
                "USD",
                0,
                "0.0000",
                "0.0000",
                "0.0000",
                "50.0000",
                "-50.0000",
                "60.0000"
            ]
        ])
    );
    stop(ui);
}

/// The page's fallback preset `id`, unescaped from its JavaScript string literal.
fn fallback_preset(id: &str) -> String {
    let page = archway_data_ui::studio::STUDIO_HTML;
    let literal = page
        .split_once(&format!("{{ id: \"{id}\", label: "))
        .unwrap()
        .1
        .split_once(" sql:")
        .unwrap()
        .1
        .trim_start()
        .strip_prefix('"')
        .unwrap()
        .split_once("\" }")
        .unwrap()
        .0;
    assert!(
        !literal
            .replace("\\n", "")
            .replace("\\\"", "")
            .contains('\\'),
        "unexpected escape"
    );
    literal.replace("\\n", "\n").replace("\\\"", "\"")
}

/// The page's own Channel performance fallback preset.
fn channel_performance_preset() -> String {
    fallback_preset("channel_performance")
}

/// The server's preset `id` from a KPI document.
fn server_preset<'a>(k: &'a Value, id: &str) -> &'a Value {
    k["presets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == id)
        .unwrap_or_else(|| panic!("no preset {id}: {}", k["presets"]))
}

fn channel<'a>(k: &'a Value, connector: &str) -> &'a Value {
    k["channels"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["connector"] == connector)
        .unwrap_or_else(|| panic!("no channel {connector}: {k}"))
}

#[test]
fn studio_combines_ad_spend_only_in_the_verified_shopify_currency() {
    let (_tmp, root) = demo_project();
    let manifest = root.join(MANIFEST);
    let check = |meta_sql: &str, google_sql: &str| {
        edit_db(&root, "meta_ads", meta_sql);
        edit_db(&root, "google_ads", google_sql);
        let (ui, addr) = serve_ui(&root, &manifest);
        let k = kpis(&addr);
        stop(ui);
        k
    };
    let no_blend = |k: &Value| {
        let t = &k["totals"];
        assert_eq!(t["ad_spend"], Value::Null, "{k}");
        assert_eq!(t["mer"], Value::Null, "{k}");
        assert_eq!(t["blended_roas"], Value::Null, "{k}");
        assert_eq!(t["attributed_revenue"], Value::Null, "{k}");
        assert!(
            k["daily"]
                .as_array()
                .unwrap()
                .iter()
                .all(|d| d["ad_spend"].is_null())
        );
    };

    // Spend rows that really belong to an EUR account make the channel mixed. An unused
    // account in another currency would not: every contributing row is checked.
    let mixed = check(
        "UPDATE src_meta_ads.accounts SET currency = 'USD'",
        "INSERT INTO src_google_ads.accounts (_archway_pk, id, currency_code) VALUES ('2', 2, 'EUR');
         UPDATE src_google_ads.campaign_stats SET customer_id = 2 WHERE date <= DATE '2026-01-10'",
    );
    assert_eq!(mixed["status"], "ok");
    no_blend(&mixed);
    assert_eq!(mixed["totals"]["meta_ads_spend"], 191.25);
    assert_eq!(mixed["totals"]["google_ads_spend"], Value::Null);
    let reason = mixed["ad_spend_unavailable_reason"].as_str().unwrap();
    assert!(
        reason.contains("google_ads") && reason.contains("multiple"),
        "{reason}"
    );
    let google = channel(&mixed, "google_ads");
    assert_eq!(google["channel"], "google_ads");
    assert_eq!(google["currency_status"], "mixed");
    assert_eq!(google["currency"], Value::Null);
    assert_eq!(google["spend"], Value::Null, "never a cross-currency sum");
    assert_eq!(google["attributed_revenue"], Value::Null);
    assert_eq!(google["roas"], Value::Null);
    assert_eq!(google["currencies"], serde_json::json!(["EUR", "USD"]));
    let split = google["by_currency"].as_array().unwrap();
    assert_eq!(split.len(), 2, "{google}");
    let split_total: f64 = split.iter().map(|c| c["spend"].as_f64().unwrap()).sum();
    assert!((split_total - 159.06).abs() < 1e-9, "{google}");
    assert!(split.iter().all(|c| c["spend"].as_f64().unwrap() > 0.0));
    assert_eq!(channel(&mixed, "meta_ads")["currency_status"], "verified");

    // A whitespace-only account currency is unknown, not a currency.
    let blank = check(
        "SELECT 1",
        "UPDATE src_google_ads.campaign_stats SET customer_id = 1234567890;
         DELETE FROM src_google_ads.accounts WHERE id = 2;
         UPDATE src_google_ads.accounts SET currency_code = '   '",
    );
    no_blend(&blank);
    let reason = blank["ad_spend_unavailable_reason"].as_str().unwrap();
    assert!(
        reason.contains("google_ads") && reason.contains("unknown"),
        "{reason}"
    );
    let google = channel(&blank, "google_ads");
    assert_eq!(google["currency_status"], "incomplete");
    assert_eq!(google["spend"], Value::Null);
    // Rows without a valid currency are only counted, never summed into a subtotal.
    assert_eq!(google["by_currency"], serde_json::json!([]), "{google}");
    assert_eq!(google["unverified_row_count"], 30);

    // Spend rows with no matching account are unverified too, for both networks.
    let unmatched = check(
        "UPDATE src_meta_ads.insights SET account_id = '999' WHERE date = DATE '2026-01-03'",
        "UPDATE src_google_ads.accounts SET currency_code = 'USD';
         UPDATE src_google_ads.campaign_stats SET customer_id = 999 WHERE date = DATE '2026-01-05'",
    );
    no_blend(&unmatched);
    assert_eq!(unmatched["totals"]["meta_ads_spend"], Value::Null);
    assert_eq!(unmatched["totals"]["google_ads_spend"], Value::Null);
    for name in ["meta_ads", "google_ads"] {
        let c = channel(&unmatched, name);
        assert_eq!(c["currency_status"], "incomplete", "{c}");
        assert_eq!(c["spend"], Value::Null, "{c}");
        assert_eq!(c["currencies"], serde_json::json!(["USD"]), "{c}");
        let split = c["by_currency"].as_array().unwrap();
        assert!(split.iter().all(|b| b["currency"] == "USD"), "{c}");
        assert_eq!(c["unverified_row_count"], 1, "{c}");
    }

    // Every row matched to one valid code (trimmed and upper-cased) combines again.
    let verified = check(
        "UPDATE src_meta_ads.insights SET account_id = '1234567890';
         UPDATE src_meta_ads.accounts SET currency = ' usd '",
        "UPDATE src_google_ads.campaign_stats SET customer_id = 1234567890",
    );
    let t = &verified["totals"];
    assert_eq!(
        verified["ad_spend_unavailable_reason"],
        Value::Null,
        "{verified}"
    );
    assert_eq!(t["ad_spend"], 350.31);
    assert_eq!(t["blended_roas"], 3.86);
    assert_eq!(t["mer"], 4.68);
    for channel in verified["channels"].as_array().unwrap() {
        assert_eq!(channel["currency"], "USD", "{channel}");
        assert_eq!(channel["currency_status"], "verified", "{channel}");
    }
}

/// Add an enabled copy of the `google_ads` connector under `name`.
fn add_google_connector(manifest: &Path, name: &str) {
    let mut doc: Value = serde_json::from_slice(&fs::read(manifest).unwrap()).unwrap();
    let connectors = doc["connectors"].as_array_mut().unwrap();
    let mut copy = connectors
        .iter()
        .find(|c| c["name"] == "google_ads")
        .unwrap()
        .clone();
    copy["name"] = Value::String(name.to_owned());
    copy["database_filename"] = Value::String(format!("{name}_raw.duckdb"));
    connectors.push(copy);
    fs::write(manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
}

#[test]
fn studio_inspects_every_enabled_ad_connector() {
    let (_tmp, root) = demo_project();
    let manifest = root.join(MANIFEST);
    add_google_connector(&manifest, "google_ads_eu");
    let second = demo_db(&root, "google_ads_eu");
    assert!(!second.exists());
    for corrupt in [false, true] {
        if corrupt {
            fs::write(&second, b"not a duckdb database").unwrap();
        }
        let (ui, addr) = serve_ui(&root, &manifest);
        let k = kpis(&addr);
        stop(ui);
        assert_eq!(k["status"], "partial", "{k}");
        assert_eq!(k["failed_sources"], serde_json::json!(["google_ads_eu"]));
        assert_eq!(k["sources"]["google_ads"]["status"], "ok");
        assert_eq!(k["sources"]["google_ads_eu"]["status"], "failed");
        assert_eq!(k["sources"]["google_ads_eu"]["kind"], "google_ads");
        assert!(k["sources"]["google_ads_eu"]["reason"].is_string());
        let t = &k["totals"];
        assert_eq!(t["net_sales"], 1639.0);
        assert_eq!(t["meta_ads_spend"], 191.25);
        assert_eq!(t["google_ads_spend"], Value::Null, "{t}");
        assert_eq!(t["ad_spend"], Value::Null, "{t}");
        assert_eq!(t["blended_roas"], Value::Null);
        assert_eq!(t["mer"], Value::Null);
        assert_eq!(t["attributed_revenue"], Value::Null);
        assert!(k["reason"].as_str().unwrap().contains("google_ads_eu"));
        assert!(
            k["ad_spend_unavailable_reason"]
                .as_str()
                .unwrap()
                .contains("google_ads_eu")
        );
        assert_eq!(channel(&k, "google_ads")["status"], "ok");
        assert_eq!(channel(&k, "google_ads_eu")["status"], "failed");
    }

    // Once the second account has data it is counted, not ignored.
    fs::copy(demo_db(&root, "google_ads"), &second).unwrap();
    let (ui, addr) = serve_ui(&root, &manifest);
    let k = kpis(&addr);
    stop(ui);
    assert_eq!(k["status"], "ok", "{k}");
    assert_eq!(k["failed_sources"], serde_json::json!([]));
    assert_eq!(k["totals"]["google_ads_spend"], 318.12);
    assert_eq!(k["totals"]["ad_spend"], 509.37);
}

#[test]
fn studio_reads_a_commerce_connector_by_provider_from_its_own_dataset_name() {
    let (_tmp, root) = demo_project();
    let manifest = root.join(MANIFEST);
    add_google_connector(&manifest, "gads_custom");
    let mut doc: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    for c in doc["connectors"].as_array_mut().unwrap() {
        if c["name"] == "gads_custom" {
            assert_eq!(c["provider"], "google_ads");
            c["dataset_name"] = Value::String("custom_google_ads".to_owned());
        }
    }
    fs::write(&manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    let custom = demo_db(&root, "gads_custom");

    // Never synced, then a database without the connector's dataset: both fail loudly.
    for present in [false, true] {
        if present {
            fs::copy(demo_db(&root, "google_ads"), &custom).unwrap();
        }
        let (ui, addr) = serve_ui(&root, &manifest);
        let k = kpis(&addr);
        stop(ui);
        assert_eq!(k["status"], "partial", "{k}");
        assert_eq!(k["failed_sources"], serde_json::json!(["gads_custom"]));
        assert_eq!(k["sources"]["gads_custom"]["kind"], "google_ads");
        assert_eq!(k["sources"]["gads_custom"]["status"], "failed");
        assert_eq!(k["sources"]["google_ads"]["status"], "ok");
        assert_eq!(k["totals"]["google_ads_spend"], Value::Null, "{k}");
        assert_eq!(k["totals"]["ad_spend"], Value::Null);
        assert_eq!(channel(&k, "gads_custom")["status"], "failed");
    }

    // The custom dataset (here with doubled costs) is what gets aggregated.
    Connection::open(&custom)
        .unwrap()
        .execute_batch(
            "CREATE SCHEMA custom_google_ads;
             CREATE TABLE custom_google_ads.accounts AS SELECT * FROM src_google_ads.accounts;
             CREATE TABLE custom_google_ads.campaign_stats AS
                 SELECT * REPLACE (cost_micros * 2 AS cost_micros) FROM src_google_ads.campaign_stats;",
        )
        .unwrap();
    let (ui, addr) = serve_ui(&root, &manifest);
    let k = kpis(&addr);
    stop(ui);
    assert_eq!(k["status"], "ok", "{k}");
    assert_eq!(k["failed_sources"], serde_json::json!([]));
    assert_eq!(channel(&k, "gads_custom")["spend"], 318.12, "{k}");
    assert_eq!(channel(&k, "google_ads")["spend"], 159.06);
    assert_eq!(k["totals"]["google_ads_spend"], 477.18);
    assert_eq!(k["totals"]["ad_spend"], 668.43);
}

/// Rename a connector: a copy under `name` reading `dataset`, the original disabled.
fn rename_connector(root: &Path, from: &str, name: &str, dataset: &str) {
    let manifest = root.join(MANIFEST);
    let mut doc: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    let connectors = doc["connectors"].as_array_mut().unwrap();
    let original = connectors.iter_mut().find(|c| c["name"] == from).unwrap();
    let mut copy = original.clone();
    original["enabled"] = Value::Bool(false);
    copy["name"] = Value::String(name.to_owned());
    copy["dataset_name"] = Value::String(dataset.to_owned());
    copy["database_filename"] = Value::String(format!("{name}_raw.duckdb"));
    connectors.push(copy);
    fs::write(&manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    // The renamed connector's database holds only its own dataset: no src_* or default
    // Fivetran schema is left for a hard-coded preset to fall back on.
    let target = demo_db(root, name);
    fs::copy(demo_db(root, from), &target).unwrap();
    let db = Connection::open(&target).unwrap();
    let tables: Vec<String> = db
        .prepare(&format!(
            "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'src_{from}'"
        ))
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let mut sql = format!("CREATE SCHEMA {dataset};");
    for table in tables {
        sql.push_str(&format!(
            "CREATE TABLE {dataset}.\"{table}\" AS SELECT * FROM src_{from}.\"{table}\";"
        ));
    }
    if from == "shopify" {
        sql.push_str(&format!(
            "CREATE TABLE {dataset}.fivetran_order AS SELECT * FROM shopify_fivetran.\"order\";
             DROP SCHEMA shopify_fivetran CASCADE;
             CREATE SCHEMA custom_fivetran;
             CREATE VIEW custom_fivetran.\"order\" AS SELECT * FROM {dataset}.fivetran_order;"
        ));
    }
    sql.push_str(&format!("DROP SCHEMA src_{from} CASCADE;"));
    db.execute_batch(&sql).unwrap();
}

#[test]
fn studio_presets_follow_custom_connector_names_and_datasets() {
    let (_tmp, root) = demo_project();
    // The default demo names first: every server preset matches the page's fallback.
    let (ui, addr) = serve_ui(&root, &root.join(MANIFEST));
    let k = kpis(&addr);
    stop(ui);
    for (id, dataset) in [
        ("top_products", "src_shopify"),
        ("channel_performance", "src_google_ads"),
        ("fivetran_orders", "shopify_fivetran"),
    ] {
        let sql = server_preset(&k, id)["sql"].as_str().unwrap();
        let unquoted = sql.replace(&format!("\"{dataset}\""), dataset);
        assert_eq!(unquoted, fallback_preset(id), "{id}");
    }

    rename_connector(&root, "shopify", "custom_shopify", "custom_shop");
    rename_connector(&root, "google_ads", "custom_google_ads", "custom_gads");
    let (ui, addr) = serve_ui(&root, &root.join(MANIFEST));
    let k = kpis(&addr);
    assert_eq!(k["sources"]["custom_shopify"]["status"], "ok", "{k}");
    assert_eq!(k["sources"]["custom_google_ads"]["status"], "ok", "{k}");
    let presets = k["presets"].as_array().unwrap();
    let ids: Vec<&str> = presets.iter().map(|p| p["id"].as_str().unwrap()).collect();
    assert_eq!(
        ids,
        [
            "daily_net_sales",
            "top_products",
            "channel_performance",
            "fivetran_orders"
        ]
    );
    for preset in presets {
        let (id, sql) = (
            preset["id"].as_str().unwrap(),
            preset["sql"].as_str().unwrap(),
        );
        let (connector, schema) = match id {
            "channel_performance" => ("custom_google_ads", "\"custom_gads\"."),
            "fivetran_orders" => ("custom_shopify", "\"custom_fivetran\".\"order\""),
            _ => ("custom_shopify", "\"custom_shop\"."),
        };
        assert_eq!(preset["connector"], connector, "{id}");
        assert!(sql.contains(schema), "{id}: {sql}");
        assert!(
            !sql.contains("src_") && !sql.contains("shopify_fivetran"),
            "{id}"
        );
        let reply = studio_query(&addr, connector, sql);
        assert_eq!(reply.code, 200, "{id}: {}", reply.body);
        assert!(reply.json()["row_count"].as_u64().unwrap() > 0, "{id}");
    }
    assert_eq!(
        server_preset(&k, "fivetran_orders")["label"],
        "custom_fivetran.order"
    );
    // The page's hard-coded fallbacks would not run here: only the server's presets work.
    let fallback = studio_query(&addr, "custom_shopify", &fallback_preset("top_products"));
    assert_ne!(fallback.code, 200, "{}", fallback.body);
    stop(ui);
}

#[test]
fn channel_performance_preset_joins_only_single_currency_accounts() {
    let (_tmp, root) = demo_project();
    // Account 2 has conflicting currency rows, account 3 only a blank one and 999 none.
    // Account 5's 'EURO' is not a three-letter code and account 6 has both 'USD' and NULL.
    edit_db(
        &root,
        "google_ads",
        "INSERT INTO src_google_ads.accounts (_archway_pk, id, currency_code) VALUES
             ('2a', 2, 'USD'), ('2b', 2, 'EUR'), ('3', 3, '  '), ('4a', 4, 'gbp'), ('4b', 4, ' GBP '),
             ('5', 5, 'EURO'), ('6a', 6, 'USD'), ('6b', 6, NULL);
         UPDATE src_google_ads.campaign_stats SET customer_id = 2 WHERE date <= DATE '2026-01-05';
         UPDATE src_google_ads.campaign_stats SET customer_id = 3
             WHERE date > DATE '2026-01-05' AND date <= DATE '2026-01-10';
         UPDATE src_google_ads.campaign_stats SET customer_id = 999
             WHERE date > DATE '2026-01-10' AND date <= DATE '2026-01-15';
         UPDATE src_google_ads.campaign_stats SET customer_id = 4
             WHERE date > DATE '2026-01-15' AND date <= DATE '2026-01-20';
         UPDATE src_google_ads.campaign_stats SET customer_id = 5
             WHERE date > DATE '2026-01-20' AND date <= DATE '2026-01-23';
         UPDATE src_google_ads.campaign_stats SET customer_id = 6
             WHERE date > DATE '2026-01-23' AND date <= DATE '2026-01-26';",
    );
    let expected = |filter: &str| -> Vec<Value> {
        let db = Connection::open(demo_db(&root, "google_ads")).unwrap();
        let mut stmt = db
            .prepare(&format!(
                "SELECT CAST(round(sum(cost_micros) / 1e6, 2) AS VARCHAR) FROM src_google_ads.campaign_stats \
                 WHERE {filter}"
            ))
            .unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|v| Value::String(v.unwrap()))
            .collect()
    };
    let usd = expected("customer_id = 1234567890");
    let gbp = expected("customer_id = 4");
    let excluded = expected("customer_id IN (5, 6)");
    let (ui, addr) = serve_ui(&root, &root.join(MANIFEST));
    let reply = studio_query(&addr, "google_ads", &channel_performance_preset());
    // The server's preset enforces the very same rule and returns the very same rows.
    let server = server_preset(&kpis(&addr), "channel_performance").clone();
    let server_reply = studio_query(&addr, "google_ads", server["sql"].as_str().unwrap());
    stop(ui);
    assert_eq!(reply.code, 200, "{}", reply.body);
    assert_eq!(server_reply.code, 200, "{}", server_reply.body);
    assert_eq!(server["connector"], "google_ads");
    let rows = reply.json()["rows"].as_array().unwrap().clone();
    assert_eq!(server_reply.json()["rows"].as_array().unwrap(), &rows);
    assert!(!rows.is_empty());
    // Never a NULL currency group, never the conflicting account's EUR or duplicated spend,
    // never 'EURO', and never the partly NULL account 6's spend under USD.
    let currencies: std::collections::BTreeSet<&str> =
        rows.iter().map(|r| r[1].as_str().unwrap()).collect();
    assert_eq!(currencies, ["GBP", "USD"].into_iter().collect(), "{rows:?}");
    assert!(!currencies.contains("EURO"));
    let total = |code: &str| -> f64 {
        rows.iter()
            .filter(|r| r[1] == code)
            .map(|r| r[2].as_f64().unwrap())
            .sum()
    };
    let parse = |v: &[Value]| v[0].as_str().unwrap().parse::<f64>().unwrap();
    assert!(
        parse(&excluded) > 0.0,
        "accounts 5 and 6 have spend that could leak"
    );
    assert!(
        (total("USD") - parse(&usd)).abs() < 0.05,
        "{rows:?} vs {usd:?}"
    );
    assert!(
        (total("GBP") - parse(&gbp)).abs() < 0.05,
        "{rows:?} vs {gbp:?}"
    );
}

#[test]
fn studio_order_edit_proration_rounds_half_to_even_like_the_model() {
    let (_tmp, root) = demo_project();
    edit_db(
        &root,
        "shopify",
        &format!(
            "{SHOPIFY_EVENTS_FIXTURE}
            -- Order 7: one of 2 units removed; its 0.0005 line discount prorates to a tie.
            -- Order 8 (tax inclusive): one of 2 units removed; 1.0005 tax prorates to a tie.
            INSERT INTO src_shopify.orders (_archway_pk, id, currency, created_at, processed_at,
                updated_at, total_discounts, subtotal_price, test, taxes_included) VALUES
                ('7', 7, 'USD', '2026-03-07 09:00:00+00', '2026-03-07 09:00:00+00',
                 '2026-03-08 12:00:00+00', 0.0005, 2, false, false),
                ('8', 8, 'USD', '2026-03-07 10:00:00+00', '2026-03-07 10:00:00+00',
                 '2026-03-08 13:00:00+00', 0, 6, false, true);
            INSERT INTO src_shopify.order_line_items (_archway_pk, id, order_id, price, quantity,
                current_quantity, gift_card, tax_lines, discount_allocations, total_discount) VALUES
                ('l7', 'l7', 7, 1, 2, 1, false, '[]', '[]', 0.0005),
                ('l8', 'l8', 8, 3, 2, 1, false,
                 '[{{\"priceSet\":{{\"shopMoney\":{{\"amount\":\"1.0005\"}}}}}}]', '[]', 0);"
        ),
    );
    let (ui, addr) = serve_ui(&root, &root.join(MANIFEST));
    let k = kpis(&addr);
    // decimal_division(-0.0005, 2, 4) = -0.0002 and decimal_division(-1.0005, 2, 4) = -0.5002
    // (ties to even), so the edits are -1 + 0.0002 and -3 + 0.5002: -3.4996 in total.
    assert_eq!(k["totals"]["order_edits"], -3.4996, "{}", k["totals"]);
    let daily = k["daily"].as_array().unwrap();
    let edits = daily.iter().find(|d| d["date"] == "2026-03-08").unwrap();
    assert_eq!(edits["order_edits"], -3.4996, "{edits}");
    assert_eq!(edits["net_sales"], -3.4996, "{edits}");

    let preset = k["presets"][0]["sql"].as_str().unwrap().to_owned();
    let rows = studio_query(&addr, "shopify", &preset);
    stop(ui);
    assert_eq!(rows.code, 200, "{}", rows.body);
    let rows = rows.json();
    let day = rows["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r[0] == "2026-03-08" && r[1] == "USD")
        .unwrap()
        .clone();
    assert_eq!(day[5], "-3.4996", "{day}");
    assert_eq!(day[7], "-3.4996", "{day}");
}

#[test]
fn studio_net_sales_account_for_order_edits() {
    let (_tmp, root) = demo_project();
    edit_db(
        &root,
        "shopify",
        &format!(
            "{SHOPIFY_EVENTS_FIXTURE}
            -- Order 6: 3 units, 2 removed by an order edit without any refund.
            INSERT INTO src_shopify.orders (_archway_pk, id, currency, created_at, processed_at,
                updated_at, total_discounts, subtotal_price, test, taxes_included) VALUES
                ('6', 6, 'USD', '2026-03-04 09:00:00+00', '2026-03-04 09:00:00+00',
                 '2026-03-05 12:00:00+00', 6, 84, false, false);
            INSERT INTO src_shopify.order_line_items (_archway_pk, id, order_id, price, quantity,
                current_quantity, gift_card, tax_lines, discount_allocations, total_discount) VALUES
                ('l6', 'l6', 6, 30, 3, 1, false, '[]', '[]', 6);
            -- l1 was fully refunded: no edit. l4 lost 2 units, 1 of them refunded: 1 edited.
            UPDATE src_shopify.order_line_items SET current_quantity = 0 WHERE id IN ('l1', 'l4');
            UPDATE src_shopify.orders SET updated_at = '2026-03-06 08:00:00+00' WHERE id = 4;"
        ),
    );
    let (ui, addr) = serve_ui(&root, &root.join(MANIFEST));
    let k = kpis(&addr);

    // Order 6 edit: -2 x 30 + 2/3 of the 6 line discount = -56. Order 4 (tax inclusive): one
    // unit of 60 less its 10 tax = -50. USD net: 120 + 84 - 56 - 50 = 98.
    let t = &k["totals"];
    assert_eq!(t["orders"], 4, "{t}");
    assert_eq!(t["gross_sales"], 310.0);
    assert_eq!(t["discounts"], 16.0);
    assert_eq!(t["order_edits"], -106.0);
    assert_eq!(t["returns"], 90.0);
    assert_eq!(t["net_sales"], 98.0);

    let daily = k["daily"].as_array().unwrap();
    assert_eq!(k["daily_window"]["end"], "2026-03-06");
    let day = |date: &str| daily.iter().find(|d| d["date"] == date).unwrap().clone();
    let expect = |date: &str, net: f64, edits: f64| {
        let d = day(date);
        assert_eq!(d["net_sales"], net, "{d}");
        assert_eq!(d["order_edits"], edits, "{d}");
    };
    expect("2026-03-01", 110.0, 0.0);
    expect("2026-03-02", -40.0, 0.0);
    expect("2026-03-03", 100.0, 0.0);
    expect("2026-03-04", 84.0, 0.0);
    expect("2026-03-05", -106.0, -56.0);
    expect("2026-03-06", -50.0, -50.0);
    let net: f64 = daily.iter().map(|d| d["net_sales"].as_f64().unwrap()).sum();
    assert_eq!(net, 98.0);

    let preset = k["presets"][0]["sql"].as_str().unwrap().to_owned();
    let rows = studio_query(&addr, "shopify", &preset);
    stop(ui);
    assert_eq!(rows.code, 200, "{}", rows.body);
    let rows = rows.json();
    let usd: Vec<&Value> = rows["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r[1] == "USD" && r[0].as_str().unwrap() >= "2026-03-04")
        .collect();
    assert_eq!(
        usd,
        [
            &serde_json::json!([
                "2026-03-04",
                "USD",
                1,
                "90.0000",
                "6.0000",
                "0.0000",
                "0.0000",
                "84.0000",
                "0.0000"
            ]),
            &serde_json::json!([
                "2026-03-05",
                "USD",
                0,
                "0.0000",
                "0.0000",
                "-56.0000",
                "50.0000",
                "-106.0000",
                "60.0000"
            ]),
            &serde_json::json!([
                "2026-03-06",
                "USD",
                0,
                "0.0000",
                "0.0000",
                "-50.0000",
                "0.0000",
                "-50.0000",
                "0.0000"
            ]),
        ]
    );
}

#[test]
fn studio_partial_source_failure_suppresses_blended_metrics() {
    let (_tmp, root) = demo_project();
    let manifest = root.join(MANIFEST);
    let google = demo_db(&root, "google_ads");
    let original = fs::read(&google).unwrap();
    for broken in [Some(&b"not a duckdb database"[..]), None] {
        match broken {
            Some(bytes) => fs::write(&google, bytes).unwrap(),
            None => fs::remove_file(&google).unwrap(),
        }
        let (ui, addr) = serve_ui(&root, &manifest);
        let k = kpis(&addr);
        let page = http(&addr, "GET", "/studio", &[], "").body;
        stop(ui);
        assert_eq!(k["status"], "partial", "{k}");
        assert_eq!(k["failed_sources"], serde_json::json!(["google_ads"]));
        assert_eq!(k["sources"]["shopify"]["status"], "ok");
        assert_eq!(k["sources"]["meta_ads"]["status"], "ok");
        assert_eq!(k["sources"]["google_ads"]["status"], "failed");
        assert!(k["sources"]["google_ads"]["reason"].is_string());
        let t = &k["totals"];
        assert_eq!(t["net_sales"], 1639.0);
        assert_eq!(t["meta_ads_spend"], 191.25);
        assert_eq!(t["google_ads_spend"], Value::Null);
        assert_eq!(t["ad_spend"], Value::Null, "failed spend is never zero");
        assert_eq!(t["blended_roas"], Value::Null);
        assert_eq!(t["mer"], Value::Null);
        assert_eq!(t["attributed_revenue"], Value::Null);
        let reason = k["ad_spend_unavailable_reason"].as_str().unwrap();
        assert!(reason.contains("google_ads"), "{reason}");
        assert!(
            k["daily"]
                .as_array()
                .unwrap()
                .iter()
                .all(|d| d["ad_spend"].is_null())
        );
        assert!(page.contains("id=\"partial-warning\""));
    }

    // An unconfigured connector is not a failure.
    fs::write(&google, &original).unwrap();
    let mut doc: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    for connector in doc["connectors"].as_array_mut().unwrap() {
        if connector["name"] == "google_ads" {
            connector["enabled"] = Value::Bool(false);
        }
    }
    fs::write(&manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    let (ui, addr) = serve_ui(&root, &manifest);
    let k = kpis(&addr);
    stop(ui);
    assert_eq!(k["status"], "ok", "{k}");
    assert_eq!(k["sources"]["google_ads"]["status"], "unconfigured");
    assert_eq!(k["failed_sources"], serde_json::json!([]));
    assert_eq!(k["totals"]["ad_spend"], 191.25);
    assert_eq!(k["totals"]["mer"], 8.57);
}

#[test]
fn studio_query_keeps_64_bit_integers_exact_and_schema_flags_estimates_and_wide_tables() {
    let (_tmp, root) = demo_project();
    let columns: Vec<String> = (0..501).map(|i| format!("1 AS c{i}")).collect();
    edit_db(
        &root,
        "stripe",
        &format!(
            "CREATE TABLE src_stripe.wide AS SELECT {}",
            columns.join(", ")
        ),
    );
    let (ui, addr) = serve_ui(&root, &root.join(MANIFEST));
    let reply = studio_query(
        &addr,
        "shopify",
        "SELECT 9007199254740993::BIGINT AS id, -9007199254740993::BIGINT AS neg,
                9007199254740991::BIGINT AS max_safe, 18446744073709551615::UBIGINT AS ubig,
                42::HUGEINT AS small, [9007199254740993]::BIGINT[] AS ids",
    );
    assert_eq!(reply.code, 200, "{}", reply.body);
    let body = reply.json();
    assert_eq!(
        body["rows"],
        serde_json::json!([[
            "9007199254740993",
            "-9007199254740993",
            9_007_199_254_740_991_i64,
            "18446744073709551615",
            42,
            ["9007199254740993"]
        ]])
    );
    assert!(reply.body.contains("\"9007199254740993\""));
    assert_eq!(
        body["column_types"],
        // DuckDB reports HUGEINT through Arrow as DECIMAL(38,0).
        serde_json::json!([
            "BIGINT",
            "BIGINT",
            "BIGINT",
            "UBIGINT",
            "DECIMAL(38,0)",
            "LIST"
        ])
    );

    let schema = http(&addr, "GET", "/api/studio/schema", &[], "").json();
    stop(ui);
    let connector = |name: &str| {
        schema["connectors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["connector"] == name)
            .unwrap()
            .clone()
    };
    let stripe = connector("stripe");
    assert_eq!(stripe["objects_truncated"], false);
    assert_eq!(stripe["columns_truncated"], true);
    assert_eq!(stripe["truncated"], true);
    let wide = stripe["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["name"] == "wide")
        .unwrap()
        .clone();
    assert_eq!(wide["columns"].as_array().unwrap().len(), 500);
    assert_eq!(wide["column_count"], 501);
    assert_eq!(wide["columns_truncated"], true);
    let shopify = connector("shopify");
    assert_eq!(shopify["truncated"], false);
    assert_eq!(shopify["columns_truncated"], false);
    let orders = shopify["objects"]
        .as_array()
        .unwrap()
        .iter()
        .find(|o| o["schema"] == "src_shopify" && o["name"] == "orders")
        .unwrap()
        .clone();
    assert_eq!(orders["row_count_exact"], false);
    assert_eq!(orders["columns_truncated"], false);
}

#[test]
fn demo_and_studio_accept_macos_tmp_roots_but_refuse_user_symlinks() {
    // On macOS /tmp and /var are system links into /private. Only those are expanded.
    let tmp = tempfile::Builder::new()
        .prefix("archway-w7b-")
        .tempdir_in("/tmp")
        .unwrap();
    let base = Path::new("/tmp").join(tmp.path().file_name().unwrap());
    let dir = base.join("demo");
    let result = run(cli(&base).args(["demo", "--dir"]).arg(&dir));
    let canonical = dir.canonicalize().unwrap();
    assert_eq!(result["directory"], canonical.to_str().unwrap());

    // Serve a manifest whose data roots are spelled through /tmp. Manifest loading itself
    // refuses symlinked spec paths, so those stay canonical.
    let manifest = canonical.join(MANIFEST);
    let mut doc: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    for key in ["work_root", "state_root", "receipt_dir"] {
        let spelled = doc[key]
            .as_str()
            .unwrap()
            .replace(canonical.to_str().unwrap(), dir.to_str().unwrap());
        assert!(spelled.starts_with("/tmp/"), "{spelled}");
        doc[key] = Value::String(spelled);
    }
    for connector in doc["connectors"].as_array_mut().unwrap() {
        let spec = canonical.join(connector["spec_path"].as_str().unwrap());
        connector["spec_path"] = Value::String(spec.to_str().unwrap().to_owned());
    }
    let spelled = canonical.join("tmp-manifest.json");
    fs::write(&spelled, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    let (ui, addr) = serve_ui(&base, &spelled);
    let k = kpis(&addr);
    assert_eq!(k["status"], "ok", "{k}");
    assert_eq!(k["totals"]["net_sales"], 1639.0);
    let schema = http(&addr, "GET", "/api/studio/schema", &[], "").json();
    for c in schema["connectors"].as_array().unwrap() {
        assert_eq!(c["status"], "ok", "{c}");
    }

    // A user symlink to the database file is refused.
    let duck = canonical.join("work/duckdb");
    let meta = duck.join("meta_ads_raw.duckdb");
    let copy = canonical.join("meta_copy.duckdb");
    fs::rename(&meta, &copy).unwrap();
    symlink(&copy, &meta).unwrap();
    let k = kpis(&addr);
    assert_eq!(k["status"], "partial", "{k}");
    assert_eq!(k["sources"]["meta_ads"]["status"], "failed");
    assert!(
        k["sources"]["meta_ads"]["reason"]
            .as_str()
            .unwrap()
            .contains("symlink")
    );
    fs::remove_file(&meta).unwrap();
    fs::rename(&copy, &meta).unwrap();

    // So is a symlinked directory anywhere below the root: the raw database directory...
    let real = canonical.join("work/duckdb-real");
    fs::rename(&duck, &real).unwrap();
    symlink(&real, &duck).unwrap();
    let refused = |k: &Value, needle: &str| {
        assert_eq!(k["status"], "unavailable", "{k}");
        for source in ["shopify", "meta_ads", "google_ads"] {
            assert_eq!(k["sources"][source]["status"], "failed", "{k}");
            let reason = k["sources"][source]["reason"].as_str().unwrap();
            assert!(reason.contains(needle), "{reason}");
        }
    };
    refused(&kpis(&addr), "DuckDB");
    fs::remove_file(&duck).unwrap();
    fs::rename(&real, &duck).unwrap();
    assert_eq!(kpis(&addr)["status"], "ok");

    // ...and the work root itself.
    let work = canonical.join("work");
    let moved = canonical.join("work-real");
    fs::rename(&work, &moved).unwrap();
    symlink(&moved, &work).unwrap();
    refused(&kpis(&addr), "symlink");
    let schema = http(&addr, "GET", "/api/studio/schema", &[], "").json();
    for c in schema["connectors"].as_array().unwrap() {
        assert_eq!(c["status"], "unavailable", "{c}");
        assert!(c["reason"].as_str().unwrap().contains("symlink"), "{c}");
    }
    stop(ui);

    // The demo refuses a symlinked directory below /tmp too.
    fs::create_dir(base.join("real")).unwrap();
    symlink(base.join("real"), base.join("link")).unwrap();
    let out = cli(&base)
        .args(["demo", "--dir"])
        .arg(base.join("link/demo"))
        .output()
        .unwrap();
    assert!(!out.status.success());
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(
        error.contains("must not be a symlink") && error.contains("/link"),
        "{error}"
    );
    assert!(!base.join("real/demo").exists());
}

#[test]
fn demo_open_hands_the_exact_studio_url_to_the_opener_without_blocking() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let bin = root.join("bin");
    fs::create_dir(&bin).unwrap();
    let args = root.join("opener-args");
    let done = root.join("opener-done");
    let script = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{0}.tmp'\n/bin/mv '{0}.tmp' '{0}'\n/bin/sleep 3\n: > '{1}'\n",
        args.display(),
        done.display()
    );
    for name in ["open", "xdg-open"] {
        let path = bin.join(name);
        fs::write(&path, &script).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    fs::create_dir(root.join("project")).unwrap();
    let started = std::time::Instant::now();
    let mut server = Dashboard(
        cli(&root.join("project"))
            .args(["demo", "--open", "--dir", ".", "--addr", "127.0.0.1:0"])
            .env("PATH", &bin)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
    let summary: Value = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
    assert_eq!(summary["browser"], "launched");
    assert!(!done.exists(), "the demo waited for the opener");
    let studio = summary["studio_url"].as_str().unwrap().to_owned();
    assert!(studio.starts_with("http://127.0.0.1:") && studio.ends_with("/studio"));
    while !args.exists() {
        assert!(started.elapsed() < Duration::from_secs(60));
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(fs::read_to_string(&args).unwrap(), format!("{studio}\n"));
    let addr = studio
        .strip_prefix("http://")
        .and_then(|s| s.strip_suffix("/studio"))
        .unwrap();
    assert_eq!(http(addr, "GET", "/studio", &[], "").code, 200);
    stop(server);
}
