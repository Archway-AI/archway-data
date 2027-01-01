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
            "SELECT title AS product, sum(quantity) AS units, sum(price * quantity) AS gross_revenue FROM src_shopify.order_line_items WHERE NOT coalesce(gift_card, false) GROUP BY 1 ORDER BY gross_revenue DESC LIMIT 10",
        ),
        (
            "google_ads",
            "SELECT coalesce(ad_network_type, 'UNKNOWN') AS channel, round(sum(cost_micros) / 1e6, 2) AS spend, round(sum(CAST(conversions_value AS DOUBLE)), 2) AS conversion_value, round(sum(CAST(conversions_value AS DOUBLE)) / nullif(sum(cost_micros) / 1e6, 0), 2) AS roas FROM src_google_ads.campaign_stats GROUP BY 1 ORDER BY spend DESC",
        ),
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
