#![forbid(unsafe_code)]

use archway_data_ledger::LEDGER_FILENAME;
use serde_json::{Value, json};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

fn cli() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_archway-data"));
    cmd.env_clear();
    cmd
}

struct Wizard {
    child: Child,
    addr: String,
    csrf: String,
}

impl Drop for Wizard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Wizard {
    fn start(dir: &Path, args: &[&str]) -> Self {
        let mut child = cli()
            .args(args)
            .arg("--dir")
            .arg(dir)
            .args(["--addr", "127.0.0.1:0"])
            .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
            .env("SHOPIFY_ACCESS_TOKEN", "ambient-fixture")
            .stderr(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        BufReader::new(child.stderr.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        let ready: Value = serde_json::from_str(&ready).unwrap();
        assert_eq!(ready["event"], "setup_listening");
        let mut app = Self {
            child,
            addr: ready["addr"].as_str().unwrap().into(),
            csrf: String::new(),
        };
        let html = app.request("/", None, 200);
        app.csrf = html
            .split_once(r#"<meta name="archway-csrf" content=""#)
            .unwrap()
            .1
            .split_once('"')
            .unwrap()
            .0
            .into();
        app
    }

    fn request(&self, path: &str, body: Option<Value>, expected: u16) -> String {
        let mut stream = TcpStream::connect(&self.addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        let method = if body.is_some() { "POST" } else { "GET" };
        let body = body.map(|b| b.to_string()).unwrap_or_default();
        let addr = &self.addr;
        write!(stream, "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nOrigin: http://{addr}\r\nContent-Type: application/json\r\nX-Archway-Csrf: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", self.csrf, body.len()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {expected} ")),
            "unexpected status for {path}"
        );
        response.split_once("\r\n\r\n").unwrap().1.into()
    }

    fn api(&self, action: &str, body: impl Into<Option<Value>>) -> Value {
        let response = self.request(&format!("/api/setup/{action}"), body.into(), 200);
        serde_json::from_str(&response).unwrap()
    }
}

#[test]
fn setup_requires_an_explicit_directory_and_a_loopback_listener() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    for args in [
        &["setup"][..],
        &["setup", "--dir", ".", "--addr", "0.0.0.0:0"],
        &["ui", "--setup"],
        &["ui", "--setup", "--dir", ".", "--allow-non-loopback"],
        &["ui", "--setup", "--dir", ".", "--manifest", "conflict"],
        &["ui", "--dir", "."],
    ] {
        let output = cli().args(args).current_dir(&root).output().unwrap();
        assert_eq!(output.status.code(), Some(2));
    }
    assert_eq!(fs::read_dir(root).unwrap().count(), 0);
}

#[test]
fn catalog_and_initialization_match_the_native_project() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp
        .path()
        .canonicalize()
        .unwrap()
        .join("merchant's project");
    let app = Wizard::start(&root, &["setup"]);
    assert_eq!(app.api("status", None)["exists"], false);
    let catalog = app.api("catalog", None);
    assert!(!root.exists());
    let packs = catalog["packs"].as_array().unwrap();
    assert_eq!(packs.len(), 31);
    for pack in packs {
        let spec = archway_data_rest::builtin_pack(pack["name"].as_str().unwrap()).unwrap();
        assert_eq!(pack["stream_count"], spec.streams.len());
        assert_eq!(pack["required_env"], json!(spec.required_env_names()));
        for name in spec.all_env_names() {
            assert!(
                pack["required_env"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(name))
                    || pack["optional_env"]
                        .as_array()
                        .unwrap()
                        .contains(&json!(name))
            );
        }
        for secret in spec.secret_env_names() {
            assert!(pack["vars"].get(secret).is_none());
        }
    }
    let shopify = packs.iter().find(|p| p["name"] == "shopify").unwrap();
    assert!(
        shopify["optional_env"]
            .as_array()
            .unwrap()
            .contains(&json!("SHOPIFY_ORDERS_COUNT"))
    );
    assert_eq!(
        shopify["vars"]["SHOPIFY_SHOP_DOMAIN"]["example"],
        "example-shop.myshopify.com"
    );
    let growth = json!(["shopify", "klaviyo", "meta_ads", "google_ads", "stripe"]);
    assert_eq!(
        catalog["bundles"][0],
        json!({"name":"shopify-growth","packs":growth})
    );
    assert_eq!(
        catalog["bundles"][1],
        json!({"name":"shopify-subs","packs":["shopify","klaviyo","meta_ads","google_ads","stripe","recharge"]})
    );
    let bundles = catalog["bundles"].as_array().unwrap();
    assert_eq!(bundles.len(), 4);
    assert_eq!(bundles[3]["name"], "shopify-dtc");
    assert_eq!(bundles[3]["packs"].as_array().unwrap().len(), 16);
    let page = include_str!("../../archway-data-ui/src/setup.html");
    for bundle in bundles {
        let name = bundle["name"].as_str().unwrap();
        assert!(
            page.contains(&format!("'{name}': '")),
            "{name} has no title"
        );
    }
    let init = json!({"merchant_id":"test-store","packs":growth});
    app.api("init", init.clone());
    app.request("/api/setup/init", Some(init), 400);
    for file in [
        "store-manifest.json",
        ".env.example",
        "sources/shopify/source.rest.json",
        "sources/shopify/compat_views.sql",
        "sources/shopify/erd-audit.json",
    ] {
        assert!(root.join(file).is_file(), "{file}");
    }
    assert!(root.join("state").join(LEDGER_FILENAME).is_file());
    for dir in ["work", "state", "receipts"] {
        assert_eq!(
            fs::metadata(root.join(dir)).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    let status = app.api("status", None);
    assert_eq!(status["connectors"], growth);
    assert_eq!(status["env"]["SHOPIFY_ACCESS_TOKEN"], false);
    assert!(
        status["ui_command"]
            .as_str()
            .unwrap()
            .starts_with("archway-data ui --manifest '")
    );
    assert!(
        status["daemon_command"]
            .as_str()
            .unwrap()
            .ends_with("project/store-manifest.json'")
    );
    let probe = app.api("probe", json!({"connectors":["shopify"]}));
    let rows = probe["connectors"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["ok"], false);
    assert!(
        rows[0]["missing_env"]
            .as_array()
            .unwrap()
            .contains(&json!("SHOPIFY_ACCESS_TOKEN"))
    );
    assert!(!root.join(".env").exists());
}

#[test]
fn env_is_atomic_scoped_private_and_never_returned() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let app = Wizard::start(&root, &["ui", "--setup"]);
    app.api(
        "init",
        json!({"merchant_id":"test-store","packs":["shopify"]}),
    );
    let path = root.join(".env");
    let original = "fixture-domain.myshopify.com";
    let first = app.api("env", json!({"entries":{"SHOPIFY_SHOP_DOMAIN":original}}));
    assert_eq!(
        first,
        json!({"saved_keys":["SHOPIFY_SHOP_DOMAIN"],"missing_required":["SHOPIFY_ACCESS_TOKEN"]})
    );
    let before = fs::read(&path).unwrap();
    for (key, value) in [
        ("DOPPLER_TOKEN", "fixture-input"),
        ("LD_PRELOAD", "fixture-input"),
        ("NOT-A-KEY", "fixture-input"),
        ("UNDECLARED", "fixture-input"),
        ("GITHUB_TOKEN", "fixture-input"),
        ("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1"),
        ("SHOPIFY_ACCESS_TOKEN", "fixture-input\nNEXT=bad"),
        ("SHOPIFY_ACCESS_TOKEN", "fixture-input\r"),
        ("SHOPIFY_ACCESS_TOKEN", "fixture-input\0"),
    ] {
        let body = json!({"entries":{"SHOPIFY_SHOP_DOMAIN":"changed", (key):value}});
        let response = app.request("/api/setup/env", Some(body), 400);
        assert!(!response.contains("fixture-input"));
        assert!(fs::read(&path).unwrap() == before);
    }
    let saved = app.api(
        "env",
        json!({"entries":{"SHOPIFY_ACCESS_TOKEN":"test-store"}}),
    );
    assert_eq!(
        saved,
        json!({"saved_keys":["SHOPIFY_ACCESS_TOKEN"],"missing_required":[]})
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert!(fs::read_to_string(&path).unwrap().contains(original));
    let status = app.api("status", None);
    assert_eq!(
        status["env"],
        json!({"SHOPIFY_ACCESS_TOKEN":true,"SHOPIFY_SHOP_DOMAIN":true,"SHOPIFY_ORDERS_COUNT":false})
    );
    assert!(!status.to_string().contains(original));
    assert!(!status.to_string().contains("test-store"));
    app.api("env", json!({"entries":{"SHOPIFY_ORDERS_COUNT":"12345"}}));
    let status = app.api("status", None);
    assert_eq!(status["env"]["SHOPIFY_ORDERS_COUNT"], true);
    assert!(!status.to_string().contains("12345"));
    for short in ["key", "env"] {
        let response = app.api("env", json!({"entries":{"SHOPIFY_ACCESS_TOKEN":short}}));
        assert_eq!(response["saved_keys"], json!(["SHOPIFY_ACCESS_TOKEN"]));
        assert_eq!(app.api("status", None)["env"]["SHOPIFY_ACCESS_TOKEN"], true);
    }
    let other = root.join("untouched");
    fs::rename(&path, &other).unwrap();
    let before = fs::read(&other).unwrap();
    symlink(&other, &path).unwrap();
    app.request(
        "/api/setup/env",
        Some(json!({"entries":{"SHOPIFY_ACCESS_TOKEN":"changed"}})),
        400,
    );
    assert!(path.is_symlink());
    assert!(fs::read(other).unwrap() == before);
}

#[test]
fn probe_and_first_sync_use_saved_credentials_and_record_parity() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let app = Wizard::start(&root, &["setup"]);
    app.api("init", json!({"merchant_id":"example","packs":["github"]}));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let path = root.join("sources/github/source.rest.json");
    let mut spec: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    spec["base_url"] = json!(format!("http://{}", listener.local_addr().unwrap()));
    spec["streams"].as_array_mut().unwrap().truncate(1);
    fs::write(path, spec.to_string()).unwrap();
    let path = root.join("store-manifest.json");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    manifest["reconcile"] = json!({"enabled":true,"reference_kind":"duckdb","reference_env":[],
        "checks":[{"name":"repo_count","connector":"github","kind":"row_count_parity",
        "duckdb_sql":"SELECT count(*) FROM src_github.repositories","reference_sql":"SELECT 2"}]});
    fs::write(&path, manifest.to_string()).unwrap();

    let fixture = "synthetic-'$#=value";
    let upstream = std::thread::spawn(move || {
        for _ in 0..5 {
            let (mut stream, _) = listener.accept().unwrap();
            let mut lines = BufReader::new(&stream).lines().map(Result::unwrap);
            assert!(lines.next().unwrap().starts_with("GET /user/repos"));
            let headers: Vec<_> = lines.take_while(|line| !line.is_empty()).collect();
            assert!(headers.iter().any(|line| {
                line.eq_ignore_ascii_case(&format!("authorization: Bearer {fixture}"))
            }));
            let body = r#"[{"id":1,"name":"private-row"},{"id":2,"name":"another-row"}]"#;
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    app.api("env", json!({"entries":{"GITHUB_TOKEN":fixture}}));
    let selected = json!({"connectors":["github"]});
    let probe = app.api("probe", selected.clone());
    assert_eq!(probe["connectors"][0]["ok"], true);
    let sync = app.api("sync", selected.clone());
    for report in [&probe, &sync] {
        assert!(!report.to_string().contains(fixture));
        assert!(!report.to_string().contains("private-row"));
    }
    assert_eq!(sync["status"], "ok");
    let row = &sync["connectors"][0];
    assert_eq!(row["rows"], 2);
    assert!(row["wall_ms"].is_u64());
    assert_eq!(row["schema_status"], "clean");
    assert_eq!(row["parity"], "ok");
    assert_eq!(sync["parity"], "ok");
    assert_eq!(sync["local_count_only"], true);
    assert_eq!(sync["parity_issues"], json!([]));
    let latest = app.api("status", None);
    assert_eq!(latest["latest_sync"]["connectors_ok"], 1);
    for (query, parity, issue, exit) in [
        ("SELECT 3", "mismatch", "mismatch", 1),
        ("SELECT missing", "error", "error", 2),
        ("SELECT 0", "unverified", "unverified_empty", 2),
    ] {
        let check = &mut manifest["reconcile"]["checks"][0];
        check["reference_sql"] = json!(query);
        if parity == "unverified" {
            check["duckdb_sql"] = json!("SELECT count(*) FROM src_github.repositories WHERE false");
        }
        fs::write(&path, manifest.to_string()).unwrap();
        let report = app.api("sync", selected.clone());
        assert_eq!(report["status"], "ok");
        assert_eq!(report["connectors"][0]["status"], "ok");
        assert_eq!(report["connectors"][0]["parity"], parity);
        assert_eq!(report["parity"], parity);
        let detail = &report["parity_issues"][0];
        assert_eq!(detail["status"], issue);
        assert_eq!(detail["category"], "extraction_completeness");
        assert_eq!(detail["name"], "repo_count");
        assert!(!report.to_string().contains("SELECT"));
        let result = cli()
            .args(["reconcile", "--manifest"])
            .arg(&path)
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(exit));
        let receipt: Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(receipt["status"], parity);
    }
    upstream.join().unwrap();
}

#[test]
fn generated_shopify_checks_use_the_provider_count_and_refund_adjustment() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let app = Wizard::start(&root, &["setup"]);
    app.api("init", json!({"merchant_id":"example","packs":["shopify"]}));
    let manifest = root.join("store-manifest.json");
    let raw = root.join("work/duckdb/shopify_raw.duckdb");
    fs::create_dir_all(raw.parent().unwrap()).unwrap();
    let execute = |sql| {
        duckdb::Connection::open(&raw)
            .unwrap()
            .execute_batch(sql)
            .unwrap()
    };
    execute(
        r#"CREATE SCHEMA src_shopify;
        CREATE TABLE src_shopify.orders AS SELECT 1 id, 'USD' currency, false test,
            100.00 subtotal_price, 0.00 total_discounts, 62.00 current_subtotal_price;
        CREATE TABLE src_shopify.order_line_items AS SELECT 1 order_id, 100.00 price, 1 quantity;
        CREATE TABLE src_shopify.refunds AS SELECT 2 id, 1 order_id,
            '{"orderAdjustments":{"nodes":[{"reason":"RETURN_FEE","amountSet":{"shopMoney":{"amount":"-2.00"}}}],"pageInfo":{"hasNextPage":false}}}' _archway_raw_json;
        CREATE TABLE src_shopify.order_line_refunds AS SELECT 2 refund_id, 40.00 subtotal;
        CREATE TABLE src_shopify.order_adjustments (
            id BIGINT, refund_id BIGINT, reason VARCHAR, amount DECIMAL(18,4), _archway_raw_json VARCHAR
        );"#,
    );
    let reconcile = |count: Option<&str>, exit| {
        let mut cmd = cli();
        if let Some(value) = count {
            cmd.env("SHOPIFY_ORDERS_COUNT", value);
        }
        let output = cmd
            .args(["reconcile", "--manifest"])
            .arg(&manifest)
            .output()
            .unwrap();
        let receipt: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(output.status.code(), Some(exit), "{receipt}");
        receipt
    };
    assert_eq!(reconcile(Some("1"), 0)["status"], "ok");
    let missing = reconcile(Some("2"), 1);
    let coverage = missing["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["category"] == "extraction_completeness")
        .unwrap();
    assert_eq!(coverage["reference"], "provider_count");
    assert_eq!(coverage["status"], "mismatch");
    execute(
        "UPDATE src_shopify.refunds SET _archway_raw_json = replace(_archway_raw_json, 'false', 'true')",
    );
    assert_eq!(reconcile(Some("1"), 2)["status"], "error");
    // An uncertified partial normalized child set must not satisfy a truncated refund snapshot.
    execute("INSERT INTO src_shopify.order_adjustments VALUES (1, 2, 'RETURN_FEE', -2.00, '{}')");
    assert_eq!(reconcile(Some("1"), 2)["status"], "error");
    // Paginated child rows (>100 distinct IDs with terminal completion count) replace the truncated snapshot.
    execute(
        r#"INSERT INTO src_shopify.order_adjustments
         SELECT i, 2, 'RETURN_FEE', 0.00,
                CASE WHEN i = 101 THEN '{"_archway_complete_adjustments":101}' ELSE '{}' END
         FROM range(2, 102) t(i)"#,
    );
    assert_eq!(reconcile(Some("1"), 0)["status"], "ok");
    execute(
        "DELETE FROM src_shopify.orders; DELETE FROM src_shopify.order_line_items;
             DELETE FROM src_shopify.refunds; DELETE FROM src_shopify.order_line_refunds;
             DELETE FROM src_shopify.order_adjustments",
    );
    assert_eq!(reconcile(None, 2)["status"], "unverified");
    assert_eq!(reconcile(Some("0"), 0)["status"], "ok");
}
