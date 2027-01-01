//! `estimate-savings` and `webhook-serve` run through the compiled `archway-data` binary.
#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use base64::{Engine, engine::general_purpose::STANDARD};
use duckdb::Connection;
use serde_json::Value;
use sha2::{Digest, Sha256};

const SECRET: &str = "synthetic-webhook-signing-key";
const ORDER: &str = r#"{"id":21,"financial_status":"paid","total_price":"12.3400",
    "updated_at":"2026-01-01T00:00:00Z"}"#;

fn cli(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_archway-data"));
    cmd.current_dir(root).env_clear();
    cmd
}

fn json(out: Output) -> Value {
    assert!(
        out.status.success(),
        "exit {:?}: {}",
        out.status.code(),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert_eq!(stdout.lines().count(), 1, "{stdout}");
    serde_json::from_str(&stdout).unwrap()
}

fn tempdir() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    (dir, root)
}

#[test]
fn estimate_savings_what_if_reports_positive_savings() {
    let (_dir, root) = tempdir();
    let v = json(
        cli(&root)
            .args(["estimate-savings", "--mar", "5000000", "--format", "json"])
            .output()
            .unwrap(),
    );
    assert_eq!(v["schema"], "archway.savings/1");
    assert_eq!(v["estimates_only"], true);
    assert_eq!(v["total_mar"], 5_000_000);
    assert!(v["savings"]["vs_fivetran_annual_usd"].as_f64().unwrap() > 0.0);
    assert!(v["savings"]["vs_fivetran_monthly_usd"].as_f64().unwrap() > 0.0);

    let out = cli(&root).args(["estimate-savings"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn estimate_savings_measures_a_demo_project() {
    let (_dir, root) = tempdir();
    let demo = json(cli(&root).args(["demo", "--dir", "."]).output().unwrap());
    let manifest = demo["manifest_path"].as_str().unwrap();
    let v = json(
        cli(&root)
            .args([
                "estimate-savings",
                "--manifest",
                manifest,
                "--format",
                "json",
            ])
            .output()
            .unwrap(),
    );
    assert_eq!(v["mode"], "measured");
    assert_eq!(v["estimates_only"], true);
    assert!(!v["connectors"].as_array().unwrap().is_empty());
    assert!(v["total_mar"].as_u64().unwrap() > 0);
}

#[test]
fn webhook_serve_help_documents_its_flags() {
    let (_dir, root) = tempdir();
    let out = cli(&root)
        .args(["webhook-serve", "--help"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let help = String::from_utf8(out.stdout).unwrap();
    for flag in ["--manifest", "--addr", "--once", "--allow-non-loopback"] {
        assert!(help.contains(flag), "missing {flag} in {help}");
    }
    let top = String::from_utf8(cli(&root).arg("--help").output().unwrap().stdout).unwrap();
    assert!(top.contains("estimate-savings") && top.contains("webhook-serve"));
}

fn sign(body: &str) -> String {
    let mut block = [0u8; 64];
    block[..SECRET.len()].copy_from_slice(SECRET.as_bytes());
    let inner = Sha256::new()
        .chain_update(block.map(|b| b ^ 0x36))
        .chain_update(body)
        .finalize();
    let mac = Sha256::new()
        .chain_update(block.map(|b| b ^ 0x5c))
        .chain_update(inner)
        .finalize();
    STANDARD.encode(mac)
}

fn status(addr: &str, request: &str) -> Option<u16> {
    let mut stream = TcpStream::connect(addr).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    stream.write_all(request.as_bytes()).ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    response.split_whitespace().nth(1)?.parse().ok()
}

fn orders(db: &Path) -> i64 {
    Connection::open(db)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM src_shopify.orders WHERE id = 21",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[test]
fn webhook_serve_once_drains_empty_and_seeded_queues() {
    let (_dir, root) = tempdir();
    let project = root.join("shop");
    json(
        cli(&root)
            .args([
                "init",
                "--dir",
                project.to_str().unwrap(),
                "--pack",
                "shopify",
            ])
            .output()
            .unwrap(),
    );
    let manifest = project.join("store-manifest.json");
    let manifest = manifest.to_str().unwrap();
    let once = || {
        cli(&root)
            .env("SHOPIFY_WEBHOOK_SECRET", SECRET)
            .args(["webhook-serve", "--once", "--manifest", manifest])
            .output()
            .unwrap()
    };

    let missing = cli(&root)
        .args(["webhook-serve", "--once", "--manifest", manifest])
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&missing.stderr).contains("missing webhook secret"));

    let empty = json(once());
    assert_eq!(empty["command"], "webhook-serve");
    assert_eq!(empty["once"], true);
    assert_eq!(empty["status"], "ok");

    // Spool one signed delivery, then kill the listener before its first flush.
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let mut server = cli(&root)
        .env("SHOPIFY_WEBHOOK_SECRET", SECRET)
        .args(["webhook-serve", "--manifest", manifest, "--addr", &addr])
        .args(["--flush-interval-ms", "600000"])
        .spawn()
        .unwrap();
    let health = "GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let deadline = Instant::now() + Duration::from_secs(30);
    while status(&addr, health) != Some(200) {
        assert!(Instant::now() < deadline, "webhook listener did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    let delivery = format!(
        "POST /webhooks/shopify HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nX-Shopify-Topic: orders/updated\r\n\
         X-Shopify-Webhook-Id: wiring-1\r\nX-Shopify-Hmac-Sha256: {}\r\n\r\n{ORDER}",
        ORDER.len(),
        sign(ORDER)
    );
    assert_eq!(status(&addr, &delivery), Some(200));
    server.kill().unwrap();
    server.wait().unwrap();

    let spool = project.join("state/webhooks/shopify");
    let pending = |spool: &Path| {
        std::fs::read_dir(spool)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "ndjson")
            })
            .count()
    };
    assert_eq!(pending(&spool), 1);
    assert_eq!(json(once())["status"], "ok");
    assert_eq!(pending(&spool), 0);
    assert_eq!(orders(&project.join("work/duckdb/shopify_raw.duckdb")), 1);
}

#[test]
fn erasure_verify_legacy_key_reads_the_secret_only_from_the_environment() {
    let (_dir, root) = tempdir();
    let out = cli(&root).args(["erasure", "--help"]).output().unwrap();
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("verify-legacy-key"));
    let out = cli(&root)
        .args(["erasure", "verify-legacy-key", "--help"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let help = String::from_utf8(out.stdout).unwrap();
    for flag in ["--manifest", "--connector", "--customer-id", "--secret-env"] {
        assert!(help.contains(flag), "{flag} missing: {help}");
    }
    assert!(help.contains("SHOPIFY_WEBHOOK_SECRET"), "{help}");
    // No flag takes the secret itself.
    assert!(!help.contains("--secret "), "{help}");
    let out = cli(&root)
        .args([
            "erasure",
            "verify-legacy-key",
            "--manifest",
            "missing.json",
            "--connector",
            "shopify",
            "--customer-id",
            "301",
            "--secret",
            SECRET,
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&out.stderr).contains(SECRET));
    // Without the variable it refuses before reading anything.
    let out = cli(&root)
        .args([
            "erasure",
            "verify-legacy-key",
            "--manifest",
            "missing.json",
            "--connector",
            "shopify",
            "--customer-id",
            "301",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.contains("missing webhook secret"), "{stderr}");
    assert!(!stderr.contains("301"), "{stderr}");
}
