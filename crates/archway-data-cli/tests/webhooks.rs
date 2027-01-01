#![forbid(unsafe_code)]

#[path = "../src/generation.rs"]
mod generation;
#[path = "../src/webhooks.rs"]
mod webhooks;

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use archway_data_core::ConnectorLock;
use base64::{Engine, engine::general_purpose::STANDARD};
use clap::Parser;
use duckdb::Connection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;
use webhooks::{
    ErasureCommand, LEGACY_KEY_MISMATCH, Receiver, WebhookServeArgs, run_verify_legacy_key,
    run_webhook_serve,
};

#[derive(Parser)]
struct Cli {
    #[command(flatten)]
    args: WebhookServeArgs,
}

struct Shop {
    _temp: tempfile::TempDir,
    args: WebhookServeArgs,
    state: PathBuf,
    spool: PathBuf,
    db: PathBuf,
}

impl Shop {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let state = root.join("state");
        let manifest = root.join("manifest.json");
        let doc = json!({
            "schema":"archway.sync-manifest/2", "merchant_id":"test-shop", "store_timezone":"UTC",
            "work_root":root.join("work"), "state_root":state, "receipt_dir":root.join("receipts"),
            "destination":{"kind":"duckdb", "raw_subdir":"duckdb", "analytics_subdir":"analytics"},
            "connectors":[{
                "name":"shopify", "kind":"rest_source", "provider":"shopify",
                "dataset_name":"src_shopify", "database_filename":"shopify_raw.duckdb",
                "spec_path":"shopify.rest.json", "schedule":{"interval_seconds":3600}
            }]
        });
        fs::write(&manifest, doc.to_string()).unwrap();
        let args =
            Cli::parse_from(["webhook-serve", "--manifest", manifest.to_str().unwrap()]).args;
        Self {
            _temp: temp,
            args,
            spool: state.join("webhooks/shopify"),
            state,
            db: root.join("work/duckdb/shopify_raw.duckdb"),
        }
    }

    fn test_key(&self) -> String {
        format!(
            "{:x}",
            Sha256::digest(self.state.as_os_str().as_encoded_bytes())
        )
    }

    fn start(&self) -> Server {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let key: [u8; 64] = self.test_key().into_bytes().try_into().unwrap();
        let receiver = Receiver::new(&self.args, key.to_vec()).unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let router = receiver.router();
        runtime.spawn(async move { axum::serve(listener, router).await.unwrap() });
        Server {
            _runtime: runtime,
            receiver,
            addr,
            key,
        }
    }

    fn pending(&self) -> Vec<PathBuf> {
        if !self.spool.exists() {
            return vec![];
        }
        fs::read_dir(&self.spool)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "ndjson"))
            .collect()
    }
}

struct Server {
    _runtime: Runtime,
    receiver: Receiver,
    addr: SocketAddr,
    key: [u8; 64],
}

impl Server {
    fn mac(&self, message: &str) -> Vec<u8> {
        let inner = Sha256::new()
            .chain_update(self.key.map(|b| b ^ 0x36))
            .chain_update(message)
            .finalize();
        Sha256::new()
            .chain_update(self.key.map(|b| b ^ 0x5c))
            .chain_update(inner)
            .finalize()
            .to_vec()
    }

    fn sign(&self, body: &str) -> String {
        STANDARD.encode(self.mac(body))
    }

    fn request(&self, line: &str, headers: &str, body: &str, expected: u16) -> String {
        let mut stream = TcpStream::connect(self.addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        write!(stream,
            "{line} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{headers}\r\n{body}",
            body.len()
        ).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let (head, data) = response
            .split_once("\r\n\r\n")
            .expect("complete HTTP response");
        assert_eq!(
            head.split_whitespace()
                .nth(1)
                .unwrap()
                .parse::<u16>()
                .unwrap(),
            expected
        );
        let head = head.to_ascii_lowercase();
        for header in [
            "x-content-type-options: nosniff",
            "x-frame-options: deny",
            "cache-control: no-store",
        ] {
            assert!(head.lines().any(|line| line == header), "missing {header}");
        }
        assert!(!response.contains("private-fixture"));
        data.to_owned()
    }

    fn post(&self, topic: &str, id: &str, body: &str, signature: Option<&str>, expected: u16) {
        let mut headers = format!("X-Shopify-Topic: {topic}\r\nX-Shopify-Webhook-Id: {id}\r\n");
        if let Some(mac) = signature {
            headers.push_str(&format!("X-Shopify-Hmac-Sha256: {mac}\r\n"));
        }
        self.request("POST /webhooks/shopify", &headers, body, expected);
    }

    fn deliver(&self, topic: &str, id: &str, body: &str) {
        self.post(topic, id, body, Some(&self.sign(body)), 200);
    }

    fn health(&self) -> Value {
        serde_json::from_str(&self.request("GET /healthz", "", "", 200)).unwrap()
    }
}

#[test]
fn defaults_require_a_secret_and_non_loopback_requires_opt_in() {
    let mut shop = Shop::new();
    assert_eq!(shop.args.connector, "shopify");
    assert_eq!(shop.args.addr.to_string(), "127.0.0.1:4122");
    assert_eq!(shop.args.flush_interval_ms, 2000);
    assert_eq!(shop.args.secret_env, "SHOPIFY_WEBHOOK_SECRET");
    assert!(!shop.args.allow_non_loopback && !shop.args.once);
    assert!(Receiver::new(&shop.args, vec![]).is_err());
    shop.args.addr = "0.0.0.0:4122".parse().unwrap();
    let Err(error) = Receiver::new(&shop.args, vec![1; 32]) else {
        panic!("accepted a non-loopback bind");
    };
    assert!(error.contains("non-loopback"));
    shop.args.allow_non_loopback = true;
    Receiver::new(&shop.args, vec![1; 32]).unwrap();
}

#[test]
fn once_drains_the_spool_without_binding() {
    // Each child gets its own environment so other tests can run in parallel.
    const KEY: &str = "ARCHWAY_TEST_SIGNING_KEY";
    const PATH: &str = "ARCHWAY_TEST_ONCE_MANIFEST";
    if let Ok(manifest) = std::env::var(PATH) {
        let addr = std::env::var("ARCHWAY_TEST_ONCE_ADDR").unwrap();
        let args = Cli::parse_from([
            "webhook-serve",
            "--manifest",
            &manifest,
            "--addr",
            &addr,
            "--secret-env",
            KEY,
            "--once",
        ])
        .args;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(run_webhook_serve(args));
        if std::env::var(KEY).unwrap_or_default().is_empty() {
            assert!(result.is_err());
        } else {
            result.unwrap();
        }
        return;
    }

    let shop = Shop::new();
    shop.start().deliver("orders/updated", "change", ORDER);
    let busy = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap());
    child
        .args(["--exact", "once_drains_the_spool_without_binding"])
        .env_clear()
        .env(PATH, &shop.args.manifest)
        .env(
            "ARCHWAY_TEST_ONCE_ADDR",
            busy.local_addr().unwrap().to_string(),
        );
    assert!(child.status().unwrap().success());
    assert!(child.env(KEY, "").status().unwrap().success());
    assert_eq!(shop.pending().len(), 1);
    assert!(child.env(KEY, shop.test_key()).status().unwrap().success());
    assert!(shop.pending().is_empty());
    let db = Connection::open(&shop.db).unwrap();
    assert_eq!(
        count(&db, "SELECT count(*) FROM src_shopify.orders WHERE id = 21"),
        1
    );
}

#[test]
fn invalid_signatures_and_oversized_bodies_leave_no_deliveries() {
    let shop = Shop::new();
    let server = shop.start();
    let body = r#"{"id":21,"email":"private-fixture@example.invalid"}"#;
    for signature in [
        None,
        Some("!"),
        Some(server.sign(&format!("{body}\n")).as_str()),
    ] {
        server.post("orders/updated", "test-id", body, signature, 401);
    }
    let oversized = body.to_owned() + &" ".repeat(1024 * 1024 + 1 - body.len());
    server.post(
        "orders/updated",
        "test-id",
        &oversized,
        Some(&server.sign(&oversized)),
        413,
    );
    assert!(!shop.spool.exists());
    assert!(!shop.db.exists());
    let health = server.health();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["events_processed"], 0);
    assert_eq!(health["spool_pending"], 0);
    assert_eq!(health["duplicates_ignored"], 0);
}

const ORDER: &str = r#"{
    "id":21, "customer":{"id":301}, "financial_status":"paid",
    "total_price":"98765432109876.5432", "subtotal_price":"98765432109876.5431",
    "total_tax":"0.0001", "updated_at":"2026-01-01T00:00:00Z"
}"#;

fn count(db: &Connection, query: &str) -> i64 {
    db.query_row(query, [], |row| row.get(0)).unwrap()
}

#[test]
fn durable_order_cancellation_and_refund_replay_across_restarts() {
    let shop = Shop::new();
    {
        let server = shop.start();
        server.deliver("orders/updated", "change", ORDER);
        server.deliver("orders/updated", "change", ORDER);
        let pending = shop.pending();
        assert_eq!(pending.len(), 1);
        for dir in [&shop.spool, shop.spool.parent().unwrap()] {
            assert_eq!(dir.metadata().unwrap().permissions().mode() & 0o777, 0o700);
        }
        assert_eq!(
            pending[0].metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
        let record = fs::read_to_string(&pending[0]).unwrap();
        assert_eq!(record.lines().count(), 1);
        assert!(serde_json::from_str::<Value>(&record).is_ok());
        assert_eq!(server.health()["duplicates_ignored"], 1);
    }
    {
        let server = shop.start();
        assert_eq!(server.health()["spool_pending"], 1);
        server.deliver(
            "orders/cancelled",
            "cancel",
            r#"{"id":21,"cancelled_at":"2026-01-03T00:00:00Z",
            "financial_status":"voided","updated_at":"2026-01-04T00:00:00Z"}"#,
        );
        server.deliver(
            "refunds/create",
            "first-refund",
            r#"{"id":500,"order_id":21,"amount":"21.3400"}"#,
        );
        server.deliver(
            "refunds/create",
            "refund",
            r#"{"id":500,"order_id":21,
            "transactions":[{"kind":"refund","status":"success","amount":"21.3456"}]}"#,
        );
        assert_eq!(server.health()["spool_pending"], 4);
        let guard = ConnectorLock::acquire(&shop.state, "shopify").unwrap();
        assert!(server.receiver.flush().is_err());
        assert_eq!(shop.pending().len(), 4);
        drop(guard);
        server.receiver.flush().unwrap();
        assert!(shop.pending().is_empty());
        assert_eq!(server.health()["events_processed"], 4);
    }
    let server = shop.start();
    server.deliver("orders/updated", "change", ORDER);
    let health = server.health();
    assert_eq!(health["duplicates_ignored"], 1);
    assert_eq!(health["spool_pending"], 0);
    server.receiver.flush().unwrap();
    let mut header = [0; 20];
    fs::File::open(&shop.db)
        .unwrap()
        .read_exact(&mut header)
        .unwrap();
    assert_eq!(&header[8..12], b"DUCK");
    // DuckDB StorageVersion::V1_4_0 in the main file header.
    assert_eq!(u64::from_le_bytes(header[12..20].try_into().unwrap()), 67);
    let db = Connection::open(&shop.db).unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM src_shopify.orders"), 1);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.orders
        WHERE id = 21 AND _archway_pk IS NOT NULL AND customer_id = 301
        AND financial_status = 'voided' AND cancelled_at = TIMESTAMPTZ '2026-01-03 00:00:00+00'
        AND updated_at = TIMESTAMPTZ '2026-01-04 00:00:00+00'
        AND typeof(total_price) = 'DECIMAL(18,4)' AND total_price = 98765432109876.5432
        AND subtotal_price = 98765432109876.5431 AND total_tax = 0.0001"
        ),
        1
    );
    assert_eq!(count(&db, "SELECT count(*) FROM src_shopify.refunds"), 1);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.refunds
        WHERE id = 'gid://shopify/Refund/500' AND order_id = 21 AND _archway_pk IS NOT NULL
        AND typeof(amount) = 'DECIMAL(18,4)' AND amount = 21.3456 AND total_refunded = 21.3456"
        ),
        1
    );
}

#[test]
fn redaction_removes_only_the_linked_customer_and_leaves_a_keyed_receipt() {
    let shop = Shop::new();
    let server = shop.start();
    fs::create_dir_all(shop.db.parent().unwrap()).unwrap();
    let config = duckdb::Config::default()
        .with("storage_compatibility_version", "v1.4.0")
        .unwrap();
    Connection::open_with_flags(&shop.db, config).unwrap().execute_batch(
        "CREATE SCHEMA src_shopify;
         CREATE TABLE src_shopify.customers (id BIGINT, email VARCHAR);
         INSERT INTO src_shopify.customers VALUES (301, 'private-fixture@example.invalid'), (302, 'keep');
         CREATE TABLE src_shopify.orders (id BIGINT, customer_id BIGINT, email VARCHAR, phone VARCHAR,
            first_name VARCHAR, last_name VARCHAR, _archway_raw_json VARCHAR);
         INSERT INTO src_shopify.orders VALUES
            (21, 301, 'private-fixture@example.invalid', '555', 'TestFirst', 'TestLast', '{}'),
            (22, 302, 'keep', '555', 'Other', 'Person', '{}');"
    ).unwrap();
    let body = r#"{"customer":{"id":301,"email":"private-fixture@example.invalid"},"orders_to_redact":[21]}"#;
    server.deliver("customers/redact", "erase", body);
    assert!(
        !fs::read_to_string(&shop.pending()[0])
            .unwrap()
            .contains("private-fixture")
    );
    server.receiver.flush().unwrap();
    server.deliver("customers/redact", "erase", body);
    server.deliver(
        "orders/updated",
        "late",
        r#"{"id":21,"customer_id":null,"email":"private-fixture@example.invalid"}"#,
    );
    server.deliver(
        "orders/updated",
        "late-new",
        r#"{"id":23,"customer":{"id":301,"phone":"555"}}"#,
    );
    server.receiver.flush().unwrap();
    assert!(shop.pending().is_empty());
    let db = Connection::open(&shop.db).unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.orders
        WHERE id = 23 AND phone IS NULL AND _archway_raw_json IS NULL"
        ),
        1
    );
    assert_eq!(count(&db, "SELECT count(*) FROM src_shopify.customers"), 1);
    assert_eq!(count(&db, "SELECT id FROM src_shopify.customers"), 302);
    assert_eq!(count(&db, "SELECT count(*) FROM src_shopify.orders WHERE id = 21 AND email IS NULL
        AND phone IS NULL AND first_name IS NULL AND last_name IS NULL AND _archway_raw_json IS NULL"), 1);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.orders WHERE id = 22 AND email = 'keep'
        AND _archway_raw_json IS NOT NULL"
        ),
        1
    );
    assert_eq!(
        count(&db, "SELECT count(*) FROM src_shopify._archway_erasure_log"),
        1
    );
    let (hash, receipt): (String, String) = db
        .query_row(
            "SELECT customer_id_hash, CAST(e AS VARCHAR) FROM src_shopify._archway_erasure_log e",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let keyed: String = server
        .mac("301")
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(hash, keyed);
    assert_ne!(hash, format!("{:x}", Sha256::digest(b"301")));
    for pii in ["private-fixture", "TestFirst", "TestLast"] {
        assert!(!receipt.contains(pii));
    }
}

#[test]
fn symlinked_spool_component_cannot_redirect_deliveries() {
    let shop = Shop::new();
    let elsewhere = shop.state.with_file_name("elsewhere");
    fs::create_dir(&elsewhere).unwrap();
    fs::create_dir(&shop.state).unwrap();
    symlink(&elsewhere, shop.state.join("webhooks")).unwrap();
    assert!(Receiver::new(&shop.args, vec![1; 32]).is_err());
    assert!(fs::read_dir(elsewhere).unwrap().next().is_none());
}

#[test]
fn restart_between_checkpoint_and_cleanup_does_not_reapply_an_order() {
    let shop = Shop::new();
    let marker = shop
        .spool
        .join("seen")
        .join(format!("{:x}", Sha256::digest(b"change")));
    {
        let server = shop.start();
        server.deliver("orders/updated", "change", ORDER);
        fs::create_dir(&marker).unwrap();
        assert!(server.receiver.flush().is_err());
        assert_eq!(shop.pending().len(), 1);
        fs::remove_dir(marker).unwrap();
    }
    {
        let db = Connection::open(&shop.db).unwrap();
        assert_eq!(
            db.execute(
                "UPDATE src_shopify.orders SET financial_status='newer' WHERE id=21",
                []
            )
            .unwrap(),
            1
        );
    }
    let server = shop.start();
    server.receiver.flush().unwrap();
    assert!(shop.pending().is_empty());
    let db = Connection::open(&shop.db).unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.orders WHERE id=21 AND financial_status='newer'"
        ),
        1
    );
}

#[test]
fn malformed_signed_deliveries_do_not_block_the_queue() {
    let shop = Shop::new();
    let server = shop.start();
    for (topic, body) in [
        ("orders/updated", "invalid"),
        ("orders/updated", r#"{"id":21,"total_price":"1.00001"}"#),
        ("orders/cancelled", r#"{"id":21,"cancelled_at":"bad"}"#),
        ("customers/redact", ORDER),
        (
            "refunds/create",
            r#"{"id":9,"order_id":21,"amount":"100000000000000.00"}"#,
        ),
        ("unsupported", ORDER),
    ] {
        server.post(topic, "change", body, Some(&server.sign(body)), 400);
    }
    assert!(!shop.spool.exists());
    server.deliver("orders/updated", "change", ORDER);
    assert_eq!(server.health()["spool_pending"], 1);
}

#[test]
fn updates_native_keys_and_rejects_stale_order_changes() {
    let shop = Shop::new();
    let server = shop.start();
    fs::create_dir_all(shop.db.parent().unwrap()).unwrap();
    let config = duckdb::Config::default()
        .with("storage_compatibility_version", "v1.4.0")
        .unwrap();
    Connection::open_with_flags(&shop.db, config).unwrap().execute_batch(
        r#"CREATE SCHEMA src_shopify;
         CREATE TABLE src_shopify.orders (_archway_pk VARCHAR, currency VARCHAR);
         INSERT INTO src_shopify.orders VALUES ('["21"]', 'USD');
         CREATE TABLE src_shopify.refunds (id VARCHAR, order_id BIGINT, total_refunded DECIMAL(18,4));
         INSERT INTO src_shopify.refunds VALUES ('gid://shopify/Refund/500',21,1.0000);"#
    ).unwrap();
    server.deliver("orders/updated", "order", ORDER);
    server.deliver(
        "orders/updated",
        "older",
        r#"{"id":21,"updated_at":"2025-12-31T00:00:00Z","financial_status":"pending"}"#,
    );
    server.deliver("refunds/create", "refund", r#"{"id":500,"order_id":21,"transactions":[{"amount":"0.1001"},{"amount":"0.2002"},{"status":"failure","amount":"2"}]}"#);
    server.receiver.flush().unwrap();
    let db = Connection::open(&shop.db).unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM src_shopify.orders"), 1);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.orders WHERE id = 21 AND currency='USD' AND financial_status='paid'"
        ),
        1
    );
    assert_eq!(count(&db, "SELECT count(*) FROM src_shopify.refunds"), 1);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.refunds WHERE id = 'gid://shopify/Refund/500' AND total_refunded = 0.3003"
        ),
        1
    );
}

fn seed(shop: &Shop, sql: &str) {
    fs::create_dir_all(shop.db.parent().unwrap()).unwrap();
    let config = duckdb::Config::default()
        .with("storage_compatibility_version", "v1.4.0")
        .unwrap();
    Connection::open_with_flags(&shop.db, config)
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

#[test]
fn redaction_erases_customer_pii_across_orders_refunds_and_fulfillments() {
    let shop = Shop::new();
    let server = shop.start();
    seed(
        &shop,
        r#"CREATE SCHEMA src_shopify;
        CREATE TABLE src_shopify.customers (id BIGINT, email VARCHAR, _archway_raw_json VARCHAR);
        INSERT INTO src_shopify.customers VALUES
            (301, 'private-fixture@example.invalid', '{"first_name":"Jane"}'), (302, 'keep', '{}');
        CREATE TABLE src_shopify.orders (id BIGINT, customer_id BIGINT, email VARCHAR,
            note VARCHAR, _archway_raw_json VARCHAR);
        INSERT INTO src_shopify.orders VALUES
            (21, 301, 'private-fixture@example.invalid', 'leave at 12 Elm St', '{"note":"12 Elm St"}'),
            (24, 301, 'private-fixture@example.invalid', NULL, '{}'),
            (22, 302, 'keep', 'keep note', '{}');
        CREATE TABLE src_shopify.refunds (id VARCHAR, order_id BIGINT, note VARCHAR,
            _archway_raw_json VARCHAR);
        INSERT INTO src_shopify.refunds VALUES
            ('gid://shopify/Refund/501', 21, 'customer Jane at 12 Elm St',
             '{"note":"customer Jane at 12 Elm St"}'),
            ('gid://shopify/Refund/502', 24, 'customer Jane at 12 Elm St', '{}'),
            ('gid://shopify/Refund/503', 22, 'keep note', '{}');
        CREATE TABLE src_shopify.fulfillments (id VARCHAR, order_id BIGINT,
            tracking_company VARCHAR, tracking_number VARCHAR, tracking_url VARCHAR,
            tracking_numbers VARCHAR, tracking_urls VARCHAR, _archway_raw_json VARCHAR);
        INSERT INTO src_shopify.fulfillments VALUES
            ('gid://shopify/Fulfillment/601', 21, 'Carrier', 'TRACK-JANE',
             'https://track.example.invalid/TRACK-JANE', '["TRACK-JANE"]',
             '["https://track.example.invalid/TRACK-JANE"]', '{"number":"TRACK-JANE"}'),
            ('gid://shopify/Fulfillment/602', 22, 'Carrier', 'TRACK-KEEP', 'keep', '[]', '[]', '{}');"#,
    );
    // Order 24 is linked only by customer_id, not by orders_to_redact.
    server.deliver(
        "customers/redact",
        "erase",
        r#"{"customer":{"id":301},"orders_to_redact":[21]}"#,
    );
    server.receiver.flush().unwrap();
    // A late refund for a redacted order must not reintroduce its note.
    server.deliver(
        "refunds/create",
        "late-refund",
        r#"{"id":504,"order_id":21,"amount":"1.00","note":"customer Jane at 12 Elm St"}"#,
    );
    server.receiver.flush().unwrap();
    let db = Connection::open(&shop.db).unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.customers WHERE id = 301"
        ),
        0
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.orders WHERE id IN (21, 24) AND email IS NULL
            AND note IS NULL AND _archway_raw_json IS NULL AND _archway_redacted"
        ),
        2
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.refunds WHERE order_id IN (21, 24)
            AND note IS NULL AND _archway_raw_json IS NULL"
        ),
        3
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.refunds
            WHERE id = 'gid://shopify/Refund/504' AND amount = 1.0000"
        ),
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.fulfillments WHERE order_id = 21
            AND tracking_number IS NULL AND tracking_url IS NULL AND tracking_numbers IS NULL
            AND tracking_urls IS NULL AND _archway_raw_json IS NULL AND tracking_company IS NULL"
        ),
        1
    );
    // The unrelated customer's rows are untouched.
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.orders o JOIN src_shopify.refunds r ON r.order_id = o.id
            JOIN src_shopify.fulfillments f ON f.order_id = o.id
            WHERE o.id = 22 AND o.note = 'keep note' AND r.note = 'keep note'
            AND f.tracking_number = 'TRACK-KEEP' AND f._archway_raw_json IS NOT NULL"
        ),
        1
    );
    let dump: String = db
        .query_row(
            "SELECT string_agg(CAST(t AS VARCHAR), '|') FROM (
                SELECT CAST(o AS VARCHAR) AS t FROM src_shopify.orders o
                UNION ALL SELECT CAST(r AS VARCHAR) FROM src_shopify.refunds r
                UNION ALL SELECT CAST(f AS VARCHAR) FROM src_shopify.fulfillments f
                UNION ALL SELECT CAST(c AS VARCHAR) FROM src_shopify.customers c)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    for pii in ["Jane", "12 Elm St", "TRACK-JANE", "private-fixture"] {
        assert!(!dump.contains(pii), "{pii} survived redaction");
    }
}

#[test]
fn legacy_numeric_refund_ids_migrate_to_graphql_gids() {
    for (column, legacy, untouched) in [("BIGINT", "500", "502"), ("VARCHAR", "'500'", "'502'")] {
        let shop = Shop::new();
        let server = shop.start();
        seed(
            &shop,
            &format!(
                "CREATE SCHEMA src_shopify;
                CREATE TABLE src_shopify.refunds (id {column}, order_id BIGINT,
                    total_refunded DECIMAL(18,4));
                INSERT INTO src_shopify.refunds VALUES ({legacy}, 21, 1.0000), (NULL, 22, 2.0000),
                    ({untouched}, 23, 4.0000);"
            ),
        );
        server.deliver(
            "refunds/create",
            "refund",
            r#"{"id":500,"order_id":21,"amount":"3.50"}"#,
        );
        server.deliver(
            "refunds/create",
            "new-refund",
            r#"{"id":501,"order_id":21,"amount":"1.25"}"#,
        );
        server.receiver.flush().unwrap();
        let db = Connection::open(&shop.db).unwrap();
        let ty: String = db
            .query_row(
                "SELECT data_type FROM information_schema.columns
                WHERE table_schema = 'src_shopify' AND table_name = 'refunds' AND column_name = 'id'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ty, "VARCHAR", "{column}");
        assert_eq!(
            count(&db, "SELECT count(*) FROM src_shopify.refunds"),
            4,
            "{column}"
        );
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM src_shopify.refunds WHERE
                id = 'gid://shopify/Refund/500' AND order_id = 21 AND total_refunded = 3.5000"
            ),
            1,
            "{column}"
        );
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM src_shopify.refunds WHERE
                id = 'gid://shopify/Refund/501' AND order_id = 21 AND total_refunded = 1.2500"
            ),
            1,
            "{column}"
        );
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM src_shopify.refunds WHERE
                id = 'gid://shopify/Refund/502' AND order_id = 23 AND total_refunded = 4.0000"
            ),
            1,
            "{column}"
        );
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM src_shopify.refunds WHERE
                id IS NULL AND order_id = 22 AND total_refunded = 2.0000"
            ),
            1,
            "{column}"
        );
    }
}

#[test]
fn refunds_table_without_id_column_gains_graphql_gid_column() {
    let shop = Shop::new();
    let server = shop.start();
    seed(
        &shop,
        "CREATE SCHEMA src_shopify;
        CREATE TABLE src_shopify.refunds (order_id BIGINT, total_refunded DECIMAL(18,4));
        INSERT INTO src_shopify.refunds VALUES (25, 9.0000);",
    );
    server.deliver(
        "refunds/create",
        "refund",
        r#"{"id":503,"order_id":25,"amount":"2.75"}"#,
    );
    server.receiver.flush().unwrap();
    let db = Connection::open(&shop.db).unwrap();
    let ty: String = db
        .query_row(
            "SELECT data_type FROM information_schema.columns
            WHERE table_schema = 'src_shopify' AND table_name = 'refunds' AND column_name = 'id'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ty, "VARCHAR");
    assert_eq!(count(&db, "SELECT count(*) FROM src_shopify.refunds"), 2);
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.refunds WHERE
            id = 'gid://shopify/Refund/503' AND order_id = 25 AND total_refunded = 2.7500"
        ),
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM src_shopify.refunds WHERE
            id IS NULL AND order_id = 25 AND total_refunded = 9.0000"
        ),
        1
    );
}

#[test]
fn data_request_body_replayed_as_redaction_is_rejected() {
    let shop = Shop::new();
    let server = shop.start();
    let body = r#"{"shop_id":1,"shop_domain":"test.example.invalid",
        "customer":{"id":301,"email":"private-fixture@example.invalid"},
        "orders_requested":[21],"data_request":{"id":9}}"#;
    server.post(
        "customers/redact",
        "replay",
        body,
        Some(&server.sign(body)),
        400,
    );
    let wrong_type = r#"{"customer":{"id":301},"orders_to_redact":21}"#;
    server.post(
        "customers/redact",
        "replay",
        wrong_type,
        Some(&server.sign(wrong_type)),
        400,
    );
    assert!(!shop.spool.exists());
    server.deliver(
        "customers/redact",
        "erase",
        r#"{"customer":{"id":301},"orders_to_redact":[]}"#,
    );
    assert_eq!(server.health()["spool_pending"], 1);
}

#[test]
fn health_reports_degraded_flushes_and_recovers() {
    let shop = Shop::new();
    let server = shop.start();
    let health = server.health();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["consecutive_flush_failures"], 0);
    assert!(health["last_flush_error"].is_null());
    assert!(health["oldest_pending_age_seconds"].is_null());
    server.deliver("orders/updated", "change", ORDER);
    let guard = ConnectorLock::acquire(&shop.state, "shopify").unwrap();
    for failures in 1..=2 {
        assert!(server.receiver.flush().is_err());
        let health = server.health();
        assert_eq!(health["status"], "degraded");
        assert_eq!(health["consecutive_flush_failures"], failures);
        assert_eq!(health["last_flush_error"], "connector_lock_unavailable");
        assert!(health["oldest_pending_age_seconds"].is_u64());
        assert_eq!(health["spool_pending"], 1);
    }
    drop(guard);
    server.receiver.flush().unwrap();
    let health = server.health();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["consecutive_flush_failures"], 0);
    assert!(health["last_flush_error"].is_null());
    assert!(health["oldest_pending_age_seconds"].is_null());
    assert_eq!(health["events_processed"], 1);
}

/// A loopback Shopify-like API serving one fixed snapshot for every request. Customers,
/// and the customer on Jane's orders and checkout, use the Shopify GraphQL shape the
/// generated pack reads (`legacyResourceId`, `customer.legacyResourceId`).
fn serve_snapshot() -> String {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let jane = json!({"legacyResourceId": "301", "email": "private-fixture@example.invalid",
                      "first_name": "Jane", "last_name": "Doe"});
    let address = json!({"address1": "12 Elm St", "first_name": "Jane"});
    let snapshot = move |path: &str| -> Value {
        match path {
            "/customers.json" => json!({"customers": [
                {"legacyResourceId": "301", "email": "private-fixture@example.invalid", "first_name": "Jane",
                 "last_name": "Doe", "phone": "+15550100", "updated_at": "2024-01-05T09:00:00Z"},
                {"legacyResourceId": "302", "email": "keep@example.invalid", "first_name": "Kept",
                 "last_name": "Customer", "phone": null, "updated_at": "2024-01-05T09:00:00Z"}]}),
            "/orders.json" => json!({"orders": [
                {"id": 21, "customer": jane, "email": "private-fixture@example.invalid",
                 "note": "leave at 12 Elm St", "shipping_address": address, "billing_address": address, "updated_at": "2024-01-05T10:00:00Z"},
                {"id": 24, "customer": jane, "email": "private-fixture@example.invalid",
                 "note": null, "shipping_address": address, "billing_address": null, "updated_at": "2024-01-05T11:00:00Z"},
                {"id": 22, "customer_id": 302, "customer": {"id": 302}, "email": "keep@example.invalid",
                 "note": "keep note", "shipping_address": null, "billing_address": null, "updated_at": "2024-01-05T12:00:00Z"}]}),
            "/refunds.json" => json!({"refunds": [
                {"id": "gid://shopify/Refund/501", "order_id": 21, "note": "customer Jane at 12 Elm St"},
                {"id": "gid://shopify/Refund/502", "order_id": 24, "note": "customer Jane at 12 Elm St"},
                {"id": "gid://shopify/Refund/503", "order_id": 22, "note": "keep note"}]}),
            "/checkouts.json" => json!({"checkouts": [
                {"id": 701, "customer": jane, "email": "private-fixture@example.invalid",
                 "shipping_address": address},
                {"id": 702, "customer": {"id": 302}, "email": "keep@example.invalid",
                 "shipping_address": null}]}),
            _ => json!({}),
        }
    };
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let Ok(mut socket) = socket else { break };
            let mut reader = std::io::BufReader::new(&socket);
            let mut head = String::new();
            std::io::BufRead::read_line(&mut reader, &mut head).unwrap();
            loop {
                let mut line = String::new();
                if std::io::BufRead::read_line(&mut reader, &mut line).unwrap() == 0
                    || line == "\r\n"
                {
                    break;
                }
            }
            let target = head.split(' ').nth(1).unwrap_or_default();
            let path = target.split_once('?').map_or(target, |(p, _)| p);
            let data = snapshot(path).to_string();
            let _ = write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",
                data.len()
            );
        }
    });
    url
}

fn archway(manifest: &std::path::Path, args: &[&str]) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .env_clear()
        .env("PATH", "")
        .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
        .args(args)
        .args(["--manifest", manifest.to_str().unwrap()])
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{args:?} {stdout} {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_str(&stdout).unwrap()
}

#[test]
fn redacted_customers_stay_erased_when_the_original_snapshot_and_a_backfill_replay() {
    let shop = Shop::new();
    let root = shop.state.parent().unwrap().to_path_buf();
    let url = serve_snapshot();
    let stream = |name: &str, path: &str, records: &str| {
        json!({"name": name, "path": path, "records_path": records, "primary_key": ["id"],
               "write_disposition": "merge"})
    };
    let mut orders = stream("orders", "/orders.json", "orders");
    orders["incremental"] = json!({"cursor_field": "updated_at", "cursor_param": "updated_at_min",
                                   "cursor_format": "iso8601"});
    let mut customers = stream("customers", "/customers.json", "customers");
    customers["column_map"] = json!({"legacyResourceId": "id"});
    customers["column_types"] = json!({"id": "bigint"});
    let spec = json!({
        "schema": "archway.rest-source/2", "name": "shopify", "base_url": url,
        "streams": [
            customers, orders,
            stream("refunds", "/refunds.json", "refunds"),
            stream("abandoned_checkouts", "/checkouts.json", "checkouts")
        ]
    });
    fs::write(root.join("shopify.rest.json"), spec.to_string()).unwrap();
    let mut doc: Value = serde_json::from_slice(&fs::read(&shop.args.manifest).unwrap()).unwrap();
    doc["connectors"][0]["backfill"] = json!({"enabled": true, "start_date": "2024-01-05",
        "end_date": "2024-01-05", "chunk_days": 1, "order": "oldest_first"});
    fs::write(&shop.args.manifest, doc.to_string()).unwrap();

    let first = archway(&shop.args.manifest, &["sync", "--force"]);
    assert_eq!(first["status"], "ok", "{first}");
    let dump = || {
        let db = Connection::open(&shop.db).unwrap();
        let dump: String = db
            .query_row(
                "SELECT string_agg(t, '|') FROM (
                    SELECT CAST(c AS VARCHAR) AS t FROM src_shopify.customers c
                    UNION ALL SELECT CAST(o AS VARCHAR) FROM src_shopify.orders o
                    UNION ALL SELECT CAST(r AS VARCHAR) FROM src_shopify.refunds r
                    UNION ALL SELECT CAST(a AS VARCHAR) FROM src_shopify.abandoned_checkouts a)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        (db, dump)
    };
    assert!(dump().1.contains("private-fixture"));

    {
        let server = shop.start();
        server.deliver(
            "customers/redact",
            "erase",
            r#"{"customer":{"id":301},"orders_to_redact":[21]}"#,
        );
        server.receiver.flush().unwrap();
    }

    let check = |stage: &str| {
        let (db, dump) = dump();
        for pii in ["private-fixture", "Jane", "Doe", "12 Elm St", "+15550100"] {
            assert!(
                !dump.contains(pii),
                "{pii} survived redaction after {stage}"
            );
        }
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM src_shopify.customers WHERE id = 301"
            ),
            0,
            "{stage}"
        );
        // Everything else is untouched: the kept customer, order, refund, and checkout.
        assert_eq!(
            count(
                &db,
                "SELECT (SELECT count(*) FROM src_shopify.customers WHERE id = 302
                           AND email = 'keep@example.invalid')
                      + (SELECT count(*) FROM src_shopify.orders WHERE id = 22 AND note = 'keep note')
                      + (SELECT count(*) FROM src_shopify.refunds WHERE id = 'gid://shopify/Refund/503' AND note = 'keep note')
                      + (SELECT count(*) FROM src_shopify.abandoned_checkouts WHERE id = 702
                           AND email = 'keep@example.invalid')"
            ),
            4,
            "{stage}"
        );
        // Redacted rows stay present; only their PII is gone.
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM src_shopify.orders WHERE id IN (21, 24)"
            ),
            2
        );
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM src_shopify.refunds WHERE id IN ('gid://shopify/Refund/501', 'gid://shopify/Refund/502')"
            ),
            2
        );
    };
    check("the redaction webhook");

    // Replaying the original REST snapshot cannot reintroduce the customer or their PII.
    let replay = archway(&shop.args.manifest, &["sync", "--force"]);
    assert_eq!(replay["status"], "ok", "{replay}");
    check("a full snapshot replay");

    // Neither can a historical backfill over the redacted orders' window.
    let backfill = archway(&shop.args.manifest, &["backfill"]);
    assert_eq!(backfill["connectors"][0]["status"], "ok", "{backfill}");
    check("a historical backfill");
}

// ---------------------------------------------------------------------------------------
// `erasure verify-legacy-key`.

#[derive(Parser)]
struct ErasureCli {
    #[command(subcommand)]
    command: ErasureCommand,
}

const LEGACY_SECRET: &str = "synthetic-legacy-webhook-secret";

/// `archway-data <args> --manifest <manifest>` with only `env` set: exit code, stdout,
/// stderr.
fn run_archway(
    manifest: &std::path::Path,
    args: &[&str],
    env: &[(&str, &str)],
) -> (i32, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_archway-data"))
        .env_clear()
        .env("PATH", "")
        .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
        .envs(env.iter().copied())
        .args(args)
        .args(["--manifest", manifest.to_str().unwrap()])
        .output()
        .unwrap();
    (
        output.status.code().unwrap(),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

/// A Shopify project over the snapshot API whose raw database predates the salted
/// registry: it holds only the keyed legacy receipt of customer 301, under
/// [`LEGACY_SECRET`].
fn legacy_shop() -> Shop {
    let shop = Shop::new();
    let root = shop.state.parent().unwrap().to_path_buf();
    let url = serve_snapshot();
    let stream = |name: &str, path: &str, records: &str| {
        json!({"name": name, "path": path, "records_path": records, "primary_key": ["id"],
               "write_disposition": "merge"})
    };
    let mut customers = stream("customers", "/customers.json", "customers");
    customers["column_map"] = json!({"legacyResourceId": "id"});
    customers["column_types"] = json!({"id": "bigint"});
    let spec = json!({
        "schema": "archway.rest-source/2", "name": "shopify", "base_url": url,
        "streams": [customers, stream("orders", "/orders.json", "orders")]
    });
    fs::write(root.join("shopify.rest.json"), spec.to_string()).unwrap();
    let dir = shop.db.parent().unwrap();
    fs::create_dir_all(dir).unwrap();
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    let db = Connection::open(&shop.db).unwrap();
    db.execute_batch(
        "CREATE SCHEMA src_shopify;
         CREATE TABLE src_shopify._archway_erasure_log(
            customer_id_hash VARCHAR PRIMARY KEY, erased_at TIMESTAMPTZ NOT NULL);",
    )
    .unwrap();
    let key = archway_data_rest::LegacyErasureKey::new(LEGACY_SECRET.as_bytes()).unwrap();
    db.execute(
        "INSERT INTO src_shopify._archway_erasure_log VALUES (?, current_timestamp)",
        [key.receipt("301")],
    )
    .unwrap();
    db.execute_batch("CHECKPOINT;").unwrap();
    drop(db);
    fs::set_permissions(&shop.db, fs::Permissions::from_mode(0o600)).unwrap();
    shop
}

fn file_sha256(path: &std::path::Path) -> String {
    format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
}

fn read_only_db(path: &std::path::Path) -> Connection {
    let config = duckdb::Config::default()
        .access_mode(duckdb::AccessMode::ReadOnly)
        .unwrap();
    Connection::open_with_flags(path, config).unwrap()
}

fn key_verifiers(path: &std::path::Path) -> i64 {
    let db = read_only_db(path);
    if count(
        &db,
        "SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'src_shopify' \
         AND table_name = '_archway_erasure_meta'",
    ) == 0
    {
        return 0;
    }
    count(
        &db,
        "SELECT count(*) FROM src_shopify._archway_erasure_meta WHERE key = 'legacy_key_check'",
    )
}

fn customer_301_present(path: &std::path::Path) -> bool {
    let db = read_only_db(path);
    count(
        &db,
        "SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'src_shopify' \
         AND table_name = 'customers'",
    ) > 0
        && count(
            &db,
            "SELECT count(*) FROM src_shopify.customers WHERE id = 301",
        ) > 0
}

/// Neither the secret nor the customer ID ever reaches the output.
fn assert_private(stdout: &str, stderr: &str) {
    for leak in [LEGACY_SECRET, "301"] {
        assert!(!stdout.contains(leak), "{leak} leaked: {stdout}");
        assert!(!stderr.contains(leak), "{leak} leaked: {stderr}");
    }
}

fn sync_fails_closed(shop: &Shop, secret: &str) {
    let (code, stdout, stderr) = run_archway(
        &shop.args.manifest,
        &["sync", "--force"],
        &[("SHOPIFY_WEBHOOK_SECRET", secret)],
    );
    assert_eq!(code, 1, "{stdout} {stderr}");
    let result: Value = serde_json::from_str(&stdout).unwrap();
    let row = &result["connectors"][0];
    assert_eq!(row["status"], "failed", "{result}");
    assert!(
        row["error"]
            .as_str()
            .unwrap()
            .contains("unmigrated legacy customer erasure receipts"),
        "{row}"
    );
    assert!(!customer_301_present(&shop.db));
    assert_eq!(key_verifiers(&shop.db), 0);
}

#[test]
fn a_wrong_legacy_key_is_refused_without_writes_and_sync_stays_fail_closed() {
    let shop = legacy_shop();
    // An untouched legacy database refuses even the original secret until it is verified.
    sync_fails_closed(&shop, LEGACY_SECRET);
    let before = file_sha256(&shop.db);
    let wal = shop.db.with_extension("duckdb.wal");
    let verify = [
        "erasure",
        "verify-legacy-key",
        "--connector",
        "shopify",
        "--customer-id",
    ];

    // A wrong secret, and the right secret for a customer the legacy webhook never
    // erased, both fail with the mismatch (exit 1) and leave every byte unchanged.
    for (secret, customer) in [("another-secret", "301"), (LEGACY_SECRET, "302")] {
        let (code, stdout, stderr) = run_archway(
            &shop.args.manifest,
            &[&verify[..], &[customer]].concat(),
            &[("SHOPIFY_WEBHOOK_SECRET", secret)],
        );
        assert_eq!(code, 1, "{stdout} {stderr}");
        assert!(stdout.is_empty(), "{stdout}");
        let error: Value = serde_json::from_str(&stderr).unwrap();
        assert_eq!(error["status"], "error");
        assert_eq!(error["error"], LEGACY_KEY_MISMATCH);
        assert_private(&stdout, &stderr);
        assert_eq!(
            file_sha256(&shop.db),
            before,
            "a refusal wrote the database"
        );
        assert!(!wal.exists());
    }
    // A missing secret is an operational error (exit 2), and the secret is never
    // accepted on the command line.
    let (code, stdout, stderr) =
        run_archway(&shop.args.manifest, &[&verify[..], &["301"]].concat(), &[]);
    assert_eq!(code, 2, "{stdout} {stderr}");
    assert!(stderr.contains("missing webhook secret"), "{stderr}");
    let (code, stdout, stderr) = run_archway(
        &shop.args.manifest,
        &[&verify[..], &["301", "--secret", LEGACY_SECRET]].concat(),
        &[],
    );
    assert_eq!(code, 2, "{stdout} {stderr}");
    assert!(stdout.is_empty());
    assert_eq!(file_sha256(&shop.db), before);

    // While another writer holds the connector, even the right key is refused untouched.
    {
        let _held = ConnectorLock::acquire(&shop.state, "shopify").unwrap();
        let cli = ErasureCli::parse_from([
            "erasure",
            "verify-legacy-key",
            "--manifest",
            shop.args.manifest.to_str().unwrap(),
            "--connector",
            "shopify",
            "--customer-id",
            "gid://shopify/Customer/301",
        ]);
        let ErasureCommand::VerifyLegacyKey(args) = cli.command;
        let error = run_verify_legacy_key(&args, Some(LEGACY_SECRET.into())).unwrap_err();
        assert_eq!(error, "connector lock unavailable");
    }
    assert_eq!(file_sha256(&shop.db), before);
    assert_eq!(key_verifiers(&shop.db), 0);

    // Nothing was verified, so the sync still fails closed.
    sync_fails_closed(&shop, LEGACY_SECRET);
}

#[test]
fn a_verified_legacy_key_lets_sync_migrate_receipts_and_keep_the_customer_erased() {
    let shop = legacy_shop();
    sync_fails_closed(&shop, LEGACY_SECRET);
    let env = [("SHOPIFY_WEBHOOK_SECRET", LEGACY_SECRET)];
    let verify = [
        "erasure",
        "verify-legacy-key",
        "--connector",
        "shopify",
        "--customer-id",
        "301",
    ];
    let (code, stdout, stderr) = run_archway(&shop.args.manifest, &verify, &env);
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_eq!(stdout.lines().count(), 1, "{stdout}");
    let receipt: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(
        receipt,
        json!({"command": "erasure verify-legacy-key", "status": "ok",
               "connector": "shopify", "verified": true})
    );
    assert_private(&stdout, &stderr);
    assert_eq!(key_verifiers(&shop.db), 1);
    // Checkpointed: no WAL, and the file is the connector's recorded raw generation.
    assert!(!shop.db.with_extension("duckdb.wal").exists());
    let ledger = archway_data_ledger::SyncLedger::open_read_only(&shop.state).unwrap();
    let generation = ledger.raw_generation("shopify").unwrap().unwrap();
    assert_eq!(generation.source, "erasure");
    assert_eq!(generation.generation_sha256, file_sha256(&shop.db));
    assert!(!generation.complete_sync_verified);
    drop(ledger);

    // Verifying again is idempotent and writes nothing.
    let verified = file_sha256(&shop.db);
    let (code, stdout, stderr) = run_archway(&shop.args.manifest, &verify, &env);
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_eq!(serde_json::from_str::<Value>(&stdout).unwrap(), receipt);
    assert_eq!(file_sha256(&shop.db), verified);
    // A recorded verifier is never replaced by another key.
    let (code, _, stderr) = run_archway(
        &shop.args.manifest,
        &verify,
        &[("SHOPIFY_WEBHOOK_SECRET", "another-secret")],
    );
    assert_eq!(code, 1, "{stderr}");
    assert_eq!(file_sha256(&shop.db), verified);

    // The verified secret now migrates the legacy receipt: the sync succeeds and keeps
    // customer 301 and their PII out, while everyone else loads.
    let check = |stage: &str| {
        assert!(!customer_301_present(&shop.db), "{stage}");
        let db = read_only_db(&shop.db);
        let all: String = db
            .query_row(
                "SELECT string_agg(t, '|') FROM (
                    SELECT CAST(c AS VARCHAR) AS t FROM src_shopify.customers c
                    UNION ALL SELECT CAST(o AS VARCHAR) FROM src_shopify.orders o)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        for pii in ["private-fixture", "Jane", "Doe", "+15550100", "12 Elm St"] {
            assert!(!all.contains(pii), "{pii} survived {stage}");
        }
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM src_shopify.customers WHERE id = 302 \
                 AND email = 'keep@example.invalid'"
            ),
            1,
            "{stage}"
        );
        assert_eq!(
            count(
                &db,
                "SELECT count(*) FROM src_shopify._archway_redacted_customers"
            ),
            1,
            "{stage}"
        );
    };
    let (code, stdout, stderr) = run_archway(&shop.args.manifest, &["sync", "--force"], &env);
    assert_eq!(code, 0, "{stdout} {stderr}");
    let result: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(result["connectors"][0]["status"], "ok", "{result}");
    assert!(!stdout.contains(LEGACY_SECRET) && !stderr.contains(LEGACY_SECRET));
    check("a sync with the verified key");
    // Every receipt is resolved: later syncs need no key at all.
    let (code, stdout, stderr) = run_archway(&shop.args.manifest, &["sync", "--force"], &[]);
    assert_eq!(code, 0, "{stdout} {stderr}");
    check("a sync without the key after migration");
}

// ---------------------------------------------------------------------------------------
// Integration lane 39B round 2.

/// Parsed `erasure verify-legacy-key` arguments for customer 301 of `shop`.
fn verify_301(shop: &Shop) -> webhooks::VerifyLegacyKeyArgs {
    let cli = ErasureCli::parse_from([
        "erasure",
        "verify-legacy-key",
        "--manifest",
        shop.args.manifest.to_str().unwrap(),
        "--connector",
        "shopify",
        "--customer-id",
        "301",
    ]);
    let ErasureCommand::VerifyLegacyKey(args) = cli.command;
    args
}

#[test]
fn an_already_recorded_key_still_verifies_the_named_customers_receipt() {
    let shop = legacy_shop();
    let env = [("SHOPIFY_WEBHOOK_SECRET", LEGACY_SECRET)];
    let verify = |customer: &str| {
        run_archway(
            &shop.args.manifest,
            &[
                "erasure",
                "verify-legacy-key",
                "--connector",
                "shopify",
                "--customer-id",
                customer,
            ],
            &env,
        )
    };
    let (code, stdout, stderr) = verify("301");
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_eq!(key_verifiers(&shop.db), 1);
    let verified = file_sha256(&shop.db);

    // The same (recorded) secret for customer 302, whom the legacy webhook never erased:
    // refused with the mismatch, not vouched for, and nothing is written.
    let (code, stdout, stderr) = verify("302");
    assert_eq!(code, 1, "{stdout} {stderr}");
    assert!(stdout.is_empty(), "{stdout}");
    let error: Value = serde_json::from_str(&stderr).unwrap();
    assert_eq!(error["status"], "error");
    assert_eq!(error["error"], LEGACY_KEY_MISMATCH);
    assert!(!stderr.contains("302") && !stderr.contains(LEGACY_SECRET));
    assert_eq!(file_sha256(&shop.db), verified);

    // The named erased customer still verifies, idempotently.
    let (code, stdout, stderr) = verify("gid://shopify/Customer/301");
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_eq!(file_sha256(&shop.db), verified);
}

/// A Shopify project whose raw database is a complete-sync verified generation that also
/// holds customer 301's keyed legacy receipt under [`LEGACY_SECRET`].
fn verified_legacy_shop() -> Shop {
    let shop = legacy_shop();
    // Start from a real complete sync: no legacy log yet.
    fs::remove_file(&shop.db).unwrap();
    let synced = archway(&shop.args.manifest, &["sync", "--force"]);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    let ledger = archway_data_ledger::SyncLedger::open(&shop.state).unwrap();
    let complete = ledger.raw_generation("shopify").unwrap().unwrap();
    assert!(complete.complete_sync_verified);
    assert_eq!(complete.generation_sha256, file_sha256(&shop.db));
    // The receipt a legacy webhook left, recorded as part of that verified generation.
    let key = archway_data_rest::LegacyErasureKey::new(LEGACY_SECRET.as_bytes()).unwrap();
    let db = Connection::open(&shop.db).unwrap();
    db.execute_batch(
        "CREATE TABLE src_shopify._archway_erasure_log(
            customer_id_hash VARCHAR PRIMARY KEY, erased_at TIMESTAMPTZ NOT NULL);",
    )
    .unwrap();
    db.execute(
        "INSERT INTO src_shopify._archway_erasure_log VALUES (?, current_timestamp)",
        [key.receipt("301")],
    )
    .unwrap();
    db.execute_batch("CHECKPOINT;").unwrap();
    drop(db);
    generation::record_generation(
        &ledger,
        "shopify",
        "verified-fixture",
        "sync",
        &shop.db,
        None,
        &generation::Provenance {
            verified: true,
            account_id: complete.account_id.clone(),
            spec_sha256: complete.spec_sha256.clone(),
        },
    )
    .unwrap();
    let recorded = ledger.raw_generation("shopify").unwrap().unwrap();
    assert!(recorded.complete_sync_verified);
    assert_eq!(recorded.generation_sha256, file_sha256(&shop.db));
    shop
}

/// Point the manifest at a local parquet lake and run a standalone `publish` of the
/// connector without `--allow-unverified-generation`.
fn publish_verified(shop: &Shop) -> (i32, String, String) {
    let root = shop.state.parent().unwrap();
    let mut doc: Value = serde_json::from_slice(&fs::read(&shop.args.manifest).unwrap()).unwrap();
    doc["destination"] = json!({"kind": "parquet_lake",
        "base_uri": format!("file://{}", root.join("lake").display())});
    fs::write(&shop.args.manifest, doc.to_string()).unwrap();
    run_archway(
        &shop.args.manifest,
        &["publish", "--connector", "shopify"],
        &[],
    )
}

fn intent_path(shop: &Shop) -> PathBuf {
    shop.db.with_file_name("shopify_raw.promote-intent.json")
}

#[test]
fn verifying_a_legacy_key_keeps_a_verified_generation_verified() {
    let shop = verified_legacy_shop();
    let (code, stdout, stderr) = run_archway(
        &shop.args.manifest,
        &[
            "erasure",
            "verify-legacy-key",
            "--connector",
            "shopify",
            "--customer-id",
            "301",
        ],
        &[("SHOPIFY_WEBHOOK_SECRET", LEGACY_SECRET)],
    );
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_eq!(key_verifiers(&shop.db), 1);
    let ledger = archway_data_ledger::SyncLedger::open_read_only(&shop.state).unwrap();
    let generation = ledger.raw_generation("shopify").unwrap().unwrap();
    drop(ledger);
    assert_eq!(generation.source, "erasure");
    assert_eq!(generation.generation_sha256, file_sha256(&shop.db));
    // Positive inheritance: the verifier was written on top of a verified generation.
    assert!(generation.complete_sync_verified);
    assert!(!intent_path(&shop).exists());
    assert!(!shop.db.with_extension("duckdb.wal").exists());
    assert!(
        !shop
            .db
            .with_file_name("shopify_raw.erasure-stage.duckdb")
            .exists()
    );
    assert_eq!(
        fs::metadata(&shop.db).unwrap().permissions().mode() & 0o777,
        0o600
    );
    // A standalone publish vouches for it without --allow-unverified-generation.
    let (code, stdout, stderr) = publish_verified(&shop);
    assert_eq!(code, 0, "{stdout} {stderr}");
}

#[test]
fn a_crash_between_the_checkpoint_and_the_ledger_write_is_recovered_without_forging() {
    let crash = |shop: &Shop| {
        let before = archway_data_ledger::SyncLedger::open_read_only(&shop.state)
            .unwrap()
            .raw_generation("shopify")
            .unwrap();
        webhooks::CRASH_BEFORE_LEDGER.set(true);
        let crashed = run_verify_legacy_key(&verify_301(shop), Some(LEGACY_SECRET.into()));
        webhooks::CRASH_BEFORE_LEDGER.set(false);
        assert!(crashed.is_err());
        // The verifier is installed and checkpointed, the intent survives, and the
        // ledger still names the previous generation.
        assert_eq!(key_verifiers(&shop.db), 1);
        assert!(!shop.db.with_extension("duckdb.wal").exists());
        assert!(intent_path(shop).is_file());
        let after = archway_data_ledger::SyncLedger::open_read_only(&shop.state)
            .unwrap()
            .raw_generation("shopify")
            .unwrap();
        assert_eq!(after, before);
        assert_ne!(
            after.as_ref().map(|g| g.generation_sha256.clone()),
            Some(file_sha256(&shop.db))
        );
    };
    let recorded = |shop: &Shop| {
        archway_data_ledger::SyncLedger::open_read_only(&shop.state)
            .unwrap()
            .raw_generation("shopify")
            .unwrap()
            .unwrap()
    };

    // 1. Verified base: the retried verification records the installed generation with
    //    the verification it inherited, so a standalone publish still vouches for it.
    let shop = verified_legacy_shop();
    crash(&shop);
    let (code, stdout, stderr) = run_archway(
        &shop.args.manifest,
        &[
            "erasure",
            "verify-legacy-key",
            "--connector",
            "shopify",
            "--customer-id",
            "301",
        ],
        &[("SHOPIFY_WEBHOOK_SECRET", LEGACY_SECRET)],
    );
    assert_eq!(code, 0, "{stdout} {stderr}");
    let generation = recorded(&shop);
    assert_eq!(generation.source, "erasure");
    assert_eq!(generation.generation_sha256, file_sha256(&shop.db));
    assert!(generation.complete_sync_verified);
    assert!(!intent_path(&shop).exists());
    let (code, stdout, stderr) = publish_verified(&shop);
    assert_eq!(code, 0, "{stdout} {stderr}");

    // 2. A standalone publish reconciles the same interrupted verification by itself.
    let shop = verified_legacy_shop();
    crash(&shop);
    let (code, stdout, stderr) = publish_verified(&shop);
    assert_eq!(code, 0, "{stdout} {stderr}");
    let generation = recorded(&shop);
    assert_eq!(generation.source, "erasure");
    assert_eq!(generation.generation_sha256, file_sha256(&shop.db));
    assert!(generation.complete_sync_verified);
    assert!(!intent_path(&shop).exists());

    // 3. Unverified base: recovery records the generation, but never as verified.
    let shop = legacy_shop();
    crash(&shop);
    let (code, stdout, stderr) = run_archway(
        &shop.args.manifest,
        &[
            "erasure",
            "verify-legacy-key",
            "--connector",
            "shopify",
            "--customer-id",
            "301",
        ],
        &[("SHOPIFY_WEBHOOK_SECRET", LEGACY_SECRET)],
    );
    assert_eq!(code, 0, "{stdout} {stderr}");
    let generation = recorded(&shop);
    assert_eq!(generation.generation_sha256, file_sha256(&shop.db));
    assert!(!generation.complete_sync_verified);
    assert!(!intent_path(&shop).exists());

    // 4. An intent the raw database does not match (a crash before the rename) is
    //    dropped without vouching for anything, and the verification proceeds.
    let shop = verified_legacy_shop();
    let before = recorded(&shop);
    fs::write(
        intent_path(&shop),
        json!({"connector": "shopify", "source": "erasure", "run_id": "x",
               "sha256": "0".repeat(64), "account_id": before.account_id,
               "spec_sha256": before.spec_sha256, "complete_sync_verified": true})
        .to_string(),
    )
    .unwrap();
    run_verify_legacy_key(&verify_301(&shop), Some(LEGACY_SECRET.into())).unwrap();
    let generation = recorded(&shop);
    assert_eq!(generation.generation_sha256, file_sha256(&shop.db));
    assert!(generation.complete_sync_verified);
    assert!(!intent_path(&shop).exists());
}

// ---------------------------------------------------------------------------------------
// Integration lane 39B round 3.

fn erasure_stage(shop: &Shop) -> PathBuf {
    shop.db.with_file_name("shopify_raw.erasure-stage.duckdb")
}

/// A full private copy of the raw database left at `<stem>.erasure-stage.duckdb` (and a
/// WAL) by an erasure verification killed before its rename, optionally with the stale
/// intent it wrote (naming a generation production never became).
fn crash_before_erasure_rename(shop: &Shop, with_intent: bool) {
    let stage = erasure_stage(shop);
    fs::copy(&shop.db, &stage).unwrap();
    fs::write(stage.with_extension("duckdb.wal"), b"orphan").unwrap();
    if with_intent {
        let recorded = archway_data_ledger::SyncLedger::open_read_only(&shop.state)
            .unwrap()
            .raw_generation("shopify")
            .unwrap()
            .unwrap();
        fs::write(
            intent_path(shop),
            json!({"connector": "shopify", "source": "erasure", "run_id": "x",
                   "sha256": "0".repeat(64), "account_id": recorded.account_id,
                   "spec_sha256": recorded.spec_sha256, "complete_sync_verified": true})
            .to_string(),
        )
        .unwrap();
    }
}

fn assert_no_erasure_leftovers(shop: &Shop, label: &str) {
    let stage = erasure_stage(shop);
    assert!(!stage.exists(), "{label}: the erasure stage survived");
    assert!(
        !stage.with_extension("duckdb.wal").exists(),
        "{label}: the erasure stage WAL survived"
    );
    assert!(!intent_path(shop).exists(), "{label}: the intent survived");
}

#[test]
fn an_erasure_stage_left_before_its_rename_is_removed_by_sync_and_publish() {
    let shop = legacy_shop();
    fs::remove_file(&shop.db).unwrap();
    let synced = archway(&shop.args.manifest, &["sync", "--force"]);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");

    // 1. A stale erasure intent plus its stage: the sync drops both before loading.
    crash_before_erasure_rename(&shop, true);
    let synced = archway(&shop.args.manifest, &["sync", "--force"]);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    assert_no_erasure_leftovers(&shop, "sync with a stale intent");
    let recorded = archway_data_ledger::SyncLedger::open_read_only(&shop.state)
        .unwrap()
        .raw_generation("shopify")
        .unwrap()
        .unwrap();
    assert_eq!(
        recorded.source, "sync",
        "nothing was recorded from the stale intent"
    );
    assert_ne!(recorded.generation_sha256, "0".repeat(64));

    // 2. A stage whose intent was never written (killed while staging): the orphan sweep
    //    removes it.
    crash_before_erasure_rename(&shop, false);
    let synced = archway(&shop.args.manifest, &["sync", "--force"]);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    assert_no_erasure_leftovers(&shop, "sync without an intent");

    // 3. A standalone publish reconciles the stale intent and drops the stage with it.
    crash_before_erasure_rename(&shop, true);
    let (code, stdout, stderr) = publish_verified(&shop);
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_no_erasure_leftovers(&shop, "publish with a stale intent");
}

// ---------------------------------------------------------------------------------------
// Integration lane 39B round 4.

/// A sync whose erasure stage cannot be removed fails and keeps the stale intent.
fn sync_keeps_the_intent(shop: &Shop, label: &str) {
    let (code, stdout, stderr) = run_archway(&shop.args.manifest, &["sync", "--force"], &[]);
    assert_ne!(code, 0, "{label}: {stdout} {stderr}");
    let result: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(
        result["connectors"][0]["status"], "failed",
        "{label}: {result}"
    );
    assert!(
        intent_path(shop).exists(),
        "{label}: the stale intent was cleared"
    );
}

/// Replace `path` with a non-empty directory, which no file unlink can remove.
fn make_unremovable(path: &std::path::Path) {
    let _ = fs::remove_file(path);
    fs::create_dir(path).unwrap();
    fs::write(path.join("keep"), b"keep").unwrap();
}

#[test]
fn an_unremovable_erasure_stage_keeps_the_stale_intent_and_fails_closed() {
    let shop = legacy_shop();
    fs::remove_file(&shop.db).unwrap();
    let synced = archway(&shop.args.manifest, &["sync", "--force"]);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    let stage = erasure_stage(&shop);
    let stage_wal = stage.with_extension("duckdb.wal");

    // 1. The stage itself cannot be unlinked: sync fails, the intent stays.
    crash_before_erasure_rename(&shop, true);
    make_unremovable(&stage);
    sync_keeps_the_intent(&shop, "sync, unremovable stage");
    fs::remove_dir_all(&stage).unwrap();

    // 2. Only its WAL cannot be unlinked: sync still fails and keeps the intent.
    crash_before_erasure_rename(&shop, true);
    make_unremovable(&stage_wal);
    sync_keeps_the_intent(&shop, "sync, unremovable WAL");
    fs::remove_dir_all(&stage_wal).unwrap();

    // 3. A standalone publish reconciling the stale intent fails the same way, for the
    //    stage and for its WAL.
    for blocked in [&stage, &stage_wal] {
        crash_before_erasure_rename(&shop, true);
        make_unremovable(blocked);
        let (code, stdout, stderr) = publish_verified(&shop);
        assert_ne!(code, 0, "{stdout} {stderr}");
        assert!(
            intent_path(&shop).exists(),
            "publish cleared the stale intent before removing {}",
            blocked.display()
        );
        fs::remove_dir_all(blocked).unwrap();
    }

    // 4. Once the stage is removable, the next publish drops it and then the intent.
    let (code, stdout, stderr) = publish_verified(&shop);
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_no_erasure_leftovers(&shop, "publish after the stage became removable");
}

#[test]
fn a_symlinked_erasure_stage_is_unlinked_without_touching_its_target() {
    let shop = legacy_shop();
    fs::remove_file(&shop.db).unwrap();
    let synced = archway(&shop.args.manifest, &["sync", "--force"]);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    let outside = tempfile::tempdir().unwrap();
    let target = outside.path().join("sentinel.duckdb");
    let target_wal = outside.path().join("sentinel.duckdb.wal");
    let stage = erasure_stage(&shop);
    let stage_wal = stage.with_extension("duckdb.wal");
    let plant = |with_intent: bool| {
        crash_before_erasure_rename(&shop, with_intent);
        fs::remove_file(&stage).unwrap();
        fs::remove_file(&stage_wal).unwrap();
        fs::write(&target, b"external sentinel").unwrap();
        fs::write(&target_wal, b"external sentinel wal").unwrap();
        symlink(&target, &stage).unwrap();
        symlink(&target_wal, &stage_wal).unwrap();
    };
    let assert_targets_untouched = |label: &str| {
        assert!(
            fs::symlink_metadata(&stage).is_err(),
            "{label}: the stage symlink survived"
        );
        assert!(
            fs::symlink_metadata(&stage_wal).is_err(),
            "{label}: the WAL symlink survived"
        );
        assert_eq!(fs::read(&target).unwrap(), b"external sentinel", "{label}");
        assert_eq!(
            fs::read(&target_wal).unwrap(),
            b"external sentinel wal",
            "{label}"
        );
    };

    // 1. The orphan sweep of a sync (no intent).
    plant(false);
    let synced = archway(&shop.args.manifest, &["sync", "--force"]);
    assert_eq!(synced["connectors"][0]["status"], "ok", "{synced}");
    assert_targets_untouched("sync");
    assert_no_erasure_leftovers(&shop, "sync");

    // 2. A standalone publish reconciling a stale erasure intent.
    plant(true);
    let (code, stdout, stderr) = publish_verified(&shop);
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_targets_untouched("publish");
    assert_no_erasure_leftovers(&shop, "publish");
}

// ---------------------------------------------------------------------------------------
// Wave 8B: `erasure verify-legacy-key` shares the native loader's strict recovery.

/// `archway-data erasure verify-legacy-key` for customer 301 under [`LEGACY_SECRET`].
fn verify_legacy_key_cli(shop: &Shop) -> (i32, String, String) {
    run_archway(
        &shop.args.manifest,
        &[
            "erasure",
            "verify-legacy-key",
            "--connector",
            "shopify",
            "--customer-id",
            "301",
        ],
        &[("SHOPIFY_WEBHOOK_SECRET", LEGACY_SECRET)],
    )
}

/// The command failed operationally (exit 2, a JSON error, nothing on stdout) and left
/// the raw database byte-for-byte as it was.
fn assert_verify_fails_closed(shop: &Shop, before: &str, label: &str) {
    let (code, stdout, stderr) = verify_legacy_key_cli(shop);
    assert_eq!(code, 2, "{label}: {stdout} {stderr}");
    assert!(stdout.is_empty(), "{label}: reported success: {stdout}");
    let error: Value = serde_json::from_str(&stderr).unwrap();
    assert_eq!(error["status"], "error", "{label}");
    assert_private(&stdout, &stderr);
    assert_eq!(file_sha256(&shop.db), before, "{label}: wrote the database");
}

#[test]
fn verify_legacy_key_fails_closed_on_an_unremovable_stage_left_before_its_intent() {
    let shop = legacy_shop();
    let before = file_sha256(&shop.db);
    let stage = erasure_stage(&shop);
    let stage_wal = stage.with_extension("duckdb.wal");
    for blocked in [&stage, &stage_wal] {
        let label = format!("unremovable {}", blocked.display());
        crash_before_erasure_rename(&shop, false);
        make_unremovable(blocked);
        assert_verify_fails_closed(&shop, &before, &label);
        assert_eq!(key_verifiers(&shop.db), 0, "{label}");
        assert!(!intent_path(&shop).exists(), "{label}");
        assert!(blocked.is_dir(), "{label}: the blocker was removed");
        fs::remove_dir_all(blocked).unwrap();
    }
    // Once the stage is removable the verification sweeps it and completes.
    crash_before_erasure_rename(&shop, false);
    let (code, stdout, stderr) = verify_legacy_key_cli(&shop);
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_eq!(key_verifiers(&shop.db), 1);
    assert_no_erasure_leftovers(&shop, "verify after the stage became removable");
}

#[test]
fn verify_legacy_key_keeps_the_intent_of_an_unremovable_stage_left_before_its_rename() {
    let shop = verified_legacy_shop();
    let before = file_sha256(&shop.db);
    let stage = erasure_stage(&shop);
    let stage_wal = stage.with_extension("duckdb.wal");
    for blocked in [&stage, &stage_wal] {
        let label = format!("unremovable {}", blocked.display());
        crash_before_erasure_rename(&shop, true);
        let intent = fs::read(intent_path(&shop)).unwrap();
        make_unremovable(blocked);
        assert_verify_fails_closed(&shop, &before, &label);
        assert_eq!(
            fs::read(intent_path(&shop)).unwrap(),
            intent,
            "{label}: the recovery intent was cleared or rewritten"
        );
        assert_eq!(key_verifiers(&shop.db), 0, "{label}");
        fs::remove_dir_all(blocked).unwrap();
    }
}

#[test]
fn verify_legacy_key_of_a_recorded_key_fails_closed_on_an_unremovable_stale_stage() {
    let shop = verified_legacy_shop();
    let (code, stdout, stderr) = verify_legacy_key_cli(&shop);
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_eq!(key_verifiers(&shop.db), 1);
    let verified = file_sha256(&shop.db);
    let stage = erasure_stage(&shop);
    let stage_wal = stage.with_extension("duckdb.wal");
    for with_intent in [false, true] {
        for blocked in [&stage, &stage_wal] {
            let label = format!("intent {with_intent}, unremovable {}", blocked.display());
            crash_before_erasure_rename(&shop, with_intent);
            make_unremovable(blocked);
            assert_verify_fails_closed(&shop, &verified, &label);
            assert_eq!(intent_path(&shop).exists(), with_intent, "{label}");
            fs::remove_dir_all(blocked).unwrap();
        }
    }
    // Removable again: the already-recorded key verifies and nothing is left behind.
    let (code, stdout, stderr) = verify_legacy_key_cli(&shop);
    assert_eq!(code, 0, "{stdout} {stderr}");
    assert_eq!(file_sha256(&shop.db), verified);
    assert_no_erasure_leftovers(&shop, "recorded key after the stage became removable");
}

#[test]
fn verify_legacy_key_recovers_a_crash_before_its_rename_and_completes() {
    for with_intent in [false, true] {
        let shop = verified_legacy_shop();
        crash_before_erasure_rename(&shop, with_intent);
        let (code, stdout, stderr) = verify_legacy_key_cli(&shop);
        assert_eq!(code, 0, "intent {with_intent}: {stdout} {stderr}");
        assert_no_erasure_leftovers(&shop, &format!("verify, intent {with_intent}"));
        assert_eq!(key_verifiers(&shop.db), 1);
        assert!(!shop.db.with_extension("duckdb.wal").exists());
        let ledger = archway_data_ledger::SyncLedger::open_read_only(&shop.state).unwrap();
        let generation = ledger.raw_generation("shopify").unwrap().unwrap();
        assert_eq!(generation.source, "erasure");
        assert_eq!(generation.generation_sha256, file_sha256(&shop.db));
        // The stale intent vouched for nothing: verification is inherited from the
        // recorded generation the verifier was written on top of.
        assert!(generation.complete_sync_verified);
    }
}

#[test]
fn a_webhook_flush_fails_closed_on_an_unremovable_erasure_stage_and_keeps_its_deliveries() {
    let shop = Shop::new();
    let server = shop.start();
    server.deliver("orders/updated", "change", ORDER);
    fs::create_dir_all(shop.db.parent().unwrap()).unwrap();
    let stage = erasure_stage(&shop);
    let stage_wal = stage.with_extension("duckdb.wal");
    for blocked in [&stage, &stage_wal] {
        make_unremovable(blocked);
        assert!(server.receiver.flush().is_err());
        let health = server.health();
        assert_eq!(health["last_flush_error"], "promotion_recovery_failed");
        assert_eq!(health["spool_pending"], 1);
        assert!(!shop.db.exists(), "a delivery was applied beside the stage");
        fs::remove_dir_all(blocked).unwrap();
    }
    // A removable stale stage is swept before the delivery is applied.
    fs::write(&stage, b"stale private copy").unwrap();
    fs::write(&stage_wal, b"orphan").unwrap();
    server.receiver.flush().unwrap();
    assert!(!stage.exists() && !stage_wal.exists());
    assert_eq!(server.health()["events_processed"], 1);
}

#[test]
fn an_erasure_stage_never_outlives_an_intent_that_cannot_be_reconciled() {
    let shop = verified_legacy_shop();
    let before = file_sha256(&shop.db);
    crash_before_erasure_rename(&shop, false);
    fs::write(intent_path(&shop), b"{not an intent").unwrap();
    let stage = erasure_stage(&shop);
    // The verification and a sync both fail on the malformed intent and keep it, but
    // the private copy of the raw data is gone either way.
    assert_verify_fails_closed(&shop, &before, "malformed intent");
    assert!(!stage.exists() && !stage.with_extension("duckdb.wal").exists());
    crash_before_erasure_rename(&shop, false);
    sync_keeps_the_intent(&shop, "sync, malformed intent");
    assert!(!stage.exists() && !stage.with_extension("duckdb.wal").exists());
    assert_eq!(fs::read(intent_path(&shop)).unwrap(), b"{not an intent");
}

// ---------------------------------------------------------------------------------------
// Wave 8B round 2: strict token and intent removal after an installed promotion, and
// cross-source intents through `erasure verify-legacy-key`.

fn make_unremovable_dir(path: &std::path::Path) {
    fs::create_dir(path).unwrap();
    fs::write(path.join("keep"), b"keep").unwrap();
}

#[test]
fn a_failed_token_or_intent_removal_after_the_ledger_write_keeps_the_intent_and_converges() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let raw = root.join("raw");
    let state = root.join("state");
    fs::create_dir(&raw).unwrap();
    fs::create_dir(&state).unwrap();
    let prod = raw.join("shop.duckdb");
    let intent_file = raw.join("shop.promote-intent.json");
    let ledger = archway_data_ledger::SyncLedger::open(&state).unwrap();
    let access = generation::LedgerAccess::Open(&ledger);
    let provenance = generation::Provenance {
        verified: true,
        account_id: Some("acct".into()),
        spec_sha256: Some("a".repeat(64)),
    };
    let stage = |source: &str| {
        let staged = raw.join("shop.staged.duckdb");
        fs::write(&staged, format!("generation of {source}")).unwrap();
        staged
    };

    // 1. The run token cannot be removed once the ledger recorded the generation: the
    //    promotion fails with the intent kept, a retry while still blocked fails the same
    //    way, and the first retry after it became removable converges.
    for (source, token_name) in [
        ("sync", "shop.resume.json"),
        ("backfill", "shop.backfill.json"),
    ] {
        let run_id = format!("run-{source}");
        let intent = generation::Intent {
            connector: "shop",
            source,
            run_id: &run_id,
            provenance: &provenance,
        };
        let sha = generation::promote(&stage(source), &prod, &intent).unwrap();
        let token = raw.join(token_name);
        make_unremovable_dir(&token);
        let error =
            generation::record_promotion(&ledger, &prod, &intent, sha.clone(), Some(&token))
                .unwrap_err();
        assert!(error.contains("kept for recovery"), "{source}: {error}");
        let recorded = ledger.raw_generation("shop").unwrap().unwrap();
        assert_eq!(
            (
                recorded.generation_sha256.as_str(),
                recorded.source.as_str()
            ),
            (sha.as_str(), source),
            "the ledger write happened before the token removal"
        );
        assert!(
            intent_file.is_file(),
            "{source}: the intent was removed first"
        );
        assert!(generation::recover_interrupted_promotion(&access, "shop", &prod).is_err());
        assert!(
            intent_file.is_file(),
            "{source}: a blocked retry dropped the intent"
        );
        fs::remove_dir_all(&token).unwrap();
        fs::write(&token, b"{}").unwrap();
        generation::recover_interrupted_promotion(&access, "shop", &prod).unwrap();
        assert!(!token.exists(), "{source}: the token survived the retry");
        assert!(
            !intent_file.exists(),
            "{source}: the intent survived the retry"
        );
        let retried = ledger.raw_generation("shop").unwrap().unwrap();
        assert_eq!(retried.generation_sha256, sha);
        assert_eq!(retried.source, source);
        assert_eq!(retried.run_id, run_id);
        assert!(retried.complete_sync_verified);
    }

    // 2. The intent itself cannot be removed (its directory is read-only) after the ledger
    //    write: the promotion fails, and the retry re-records the same generation and
    //    removes the intent.
    let intent = generation::Intent {
        connector: "shop",
        source: generation::ERASURE_SOURCE,
        run_id: "run-erasure",
        provenance: &provenance,
    };
    let sha = generation::promote(&stage("erasure"), &prod, &intent).unwrap();
    fs::set_permissions(&raw, fs::Permissions::from_mode(0o500)).unwrap();
    let result = generation::record_promotion(&ledger, &prod, &intent, sha.clone(), None);
    fs::set_permissions(&raw, fs::Permissions::from_mode(0o700)).unwrap();
    let error = result.unwrap_err();
    assert!(error.contains("promotion intent"), "{error}");
    assert_eq!(
        ledger
            .raw_generation("shop")
            .unwrap()
            .unwrap()
            .generation_sha256,
        sha
    );
    assert!(intent_file.is_file());
    generation::recover_interrupted_promotion(&access, "shop", &prod).unwrap();
    assert!(!intent_file.exists());
    let retried = ledger.raw_generation("shop").unwrap().unwrap();
    assert_eq!(
        (retried.generation_sha256, retried.source.as_str()),
        (sha, generation::ERASURE_SOURCE)
    );
}

/// The run token and staging copy `<stem>.resume.*` of a sync or `<stem>.backfill.*` of
/// a backfill.
fn run_files(shop: &Shop, source: &str) -> (PathBuf, PathBuf) {
    let suffix = if source == "sync" {
        "resume"
    } else {
        "backfill"
    };
    (
        shop.db.with_file_name(format!("shopify_raw.{suffix}.json")),
        shop.db
            .with_file_name(format!("shopify_raw.{suffix}.duckdb")),
    )
}

/// Write a `source` promotion intent naming `sha256` with the recorded generation's
/// account and spec.
fn write_cross_intent(shop: &Shop, source: &str, sha256: &str, verified: bool) {
    let recorded = archway_data_ledger::SyncLedger::open_read_only(&shop.state)
        .unwrap()
        .raw_generation("shopify")
        .unwrap()
        .unwrap();
    fs::write(
        intent_path(shop),
        json!({"connector": "shopify", "source": source, "run_id": format!("crashed-{source}"),
               "sha256": sha256, "account_id": recorded.account_id,
               "spec_sha256": recorded.spec_sha256, "complete_sync_verified": verified})
        .to_string(),
    )
    .unwrap();
}

#[test]
fn verify_legacy_key_recovers_installed_and_pre_rename_sync_and_backfill_intents() {
    let raw_generation = |shop: &Shop| {
        archway_data_ledger::SyncLedger::open_read_only(&shop.state)
            .unwrap()
            .raw_generation("shopify")
            .unwrap()
            .unwrap()
    };
    for source in ["sync", "backfill"] {
        let other = if source == "sync" { "backfill" } else { "sync" };
        // The installed intents alternate provenance so the ledger shows the intent's own.
        let verified = source == "sync";
        for recorded_key in [false, true] {
            for installed in [true, false] {
                let label = format!("{source}, installed {installed}, recorded {recorded_key}");
                let shop = verified_legacy_shop();
                if recorded_key {
                    let (code, stdout, stderr) = verify_legacy_key_cli(&shop);
                    assert_eq!(code, 0, "{label}: {stdout} {stderr}");
                }
                let before = raw_generation(&shop);
                let (token, staging) = run_files(&shop, source);
                let (other_token, other_staging) = run_files(&shop, other);
                // Unrelated state of the other run kind is never touched.
                fs::write(&other_token, b"{\"unrelated\": true}").unwrap();
                fs::write(&other_staging, b"unrelated staging").unwrap();
                fs::write(&token, b"{\"own\": true}").unwrap();
                if installed {
                    // The run's staging copy was renamed onto production as a new
                    // generation; the ledger still names the previous one.
                    let db = Connection::open(&shop.db).unwrap();
                    db.execute_batch(
                        "CREATE TABLE src_shopify.crash_marker AS SELECT 1 AS id; CHECKPOINT;",
                    )
                    .unwrap();
                    drop(db);
                    write_cross_intent(&shop, source, &file_sha256(&shop.db), verified);
                } else {
                    // Killed before the rename: the staging copy still waits beside its
                    // token, and the intent names bytes production never became.
                    fs::write(&staging, b"own staging").unwrap();
                    write_cross_intent(&shop, source, &"0".repeat(64), true);
                }
                let installed_sha = file_sha256(&shop.db);

                let (code, stdout, stderr) = verify_legacy_key_cli(&shop);
                assert_eq!(code, 0, "{label}: {stdout} {stderr}");
                assert_private(&stdout, &stderr);
                assert!(!intent_path(&shop).exists(), "{label}: intent survived");
                assert_eq!(key_verifiers(&shop.db), 1, "{label}");
                assert_eq!(
                    fs::read(&other_token).unwrap(),
                    b"{\"unrelated\": true}",
                    "{label}"
                );
                assert_eq!(
                    fs::read(&other_staging).unwrap(),
                    b"unrelated staging",
                    "{label}"
                );
                let generation = raw_generation(&shop);
                if installed {
                    // Recorded from the intent, then its run token removed.
                    assert!(
                        !token.exists(),
                        "{label}: the promoted run's token survived"
                    );
                    if recorded_key {
                        assert_eq!(file_sha256(&shop.db), installed_sha, "{label}");
                        assert_eq!(generation.source, source, "{label}");
                        assert_eq!(generation.run_id, format!("crashed-{source}"), "{label}");
                        assert_eq!(generation.generation_sha256, installed_sha, "{label}");
                        assert_eq!(generation.complete_sync_verified, verified, "{label}");
                        assert_eq!(generation.account_id, before.account_id, "{label}");
                        assert_eq!(generation.spec_sha256, before.spec_sha256, "{label}");
                    } else {
                        // The verifier was written on top of the recovered generation and
                        // inherits exactly its provenance.
                        assert_eq!(generation.source, "erasure", "{label}");
                        assert_eq!(
                            generation.generation_sha256,
                            file_sha256(&shop.db),
                            "{label}"
                        );
                        assert_eq!(generation.complete_sync_verified, verified, "{label}");
                    }
                } else {
                    // Nothing was recorded from the stale intent; the run's own token and
                    // staging copy are its run's to resume or discard.
                    assert_eq!(fs::read(&token).unwrap(), b"{\"own\": true}", "{label}");
                    assert_eq!(fs::read(&staging).unwrap(), b"own staging", "{label}");
                    if recorded_key {
                        assert_eq!(generation, before, "{label}");
                        assert_eq!(file_sha256(&shop.db), installed_sha, "{label}");
                    } else {
                        assert_eq!(generation.source, "erasure", "{label}");
                        assert!(generation.complete_sync_verified, "{label}");
                    }
                    assert_ne!(generation.generation_sha256, "0".repeat(64), "{label}");
                }
            }
        }
    }
}
