//! Shared helpers: canonical temp roots, manifest staging, ledger seeding and a tiny
//! loopback HTTP/1.1 mock server built on `tokio::net::TcpListener`.
#![allow(dead_code)]

use std::collections::HashMap;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use archway_data_manifest::canonical_connector_scope;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const MERCHANT: &str = "example-store";

/// Canonical temp root (macOS `/var` -> `/private/var`).
pub fn temp_root() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    (dir, root)
}

pub fn make_exe(path: &Path, body: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

/// A v2 manifest under `root` with the given connectors and extra top-level keys.
pub fn manifest_doc(root: &Path, connectors: Vec<Value>, extra: Value) -> Value {
    let python = root.join("opt/python");
    if !python.exists() {
        make_exe(&python, "#!/bin/sh\nexit 0\n");
    }
    let mut doc = json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": MERCHANT,
        "work_root": root.join("work"),
        "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "default_venv_python": python,
        "connectors": connectors,
    });
    if let Value::Object(extra) = extra {
        for (k, v) in extra {
            doc[k] = v;
        }
    }
    doc
}

pub fn write_manifest(root: &Path, connectors: Vec<Value>, extra: Value) -> PathBuf {
    let doc = manifest_doc(root, connectors, extra);
    let path = root.join("manifest.json");
    fs::write(&path, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();
    path
}

pub fn shopify(name: &str, shop_url: &str) -> Value {
    let (pipeline, _) =
        canonical_connector_scope("shopify", MERCHANT, "example-shop", None).unwrap();
    json!({
        "name": name, "provider": "shopify", "consumer_id": MERCHANT, "account_id": "example-shop",
        "pipeline_name": pipeline, "dataset_name": format!("src_{name}"),
        "database_filename": format!("{name}_raw.duckdb"),
        "required_env": ["SHOPIFY_ADMIN_ACCESS_TOKEN"], "schedule": {"interval_seconds": 900},
        "incremental": {"shop_id": MERCHANT, "shop_url": shop_url, "admin_api_version": "2025-10"}
    })
}

pub fn stripe(name: &str, base_url: &str) -> Value {
    let (pipeline, _) =
        canonical_connector_scope("stripe", MERCHANT, "acct_TEST1234", None).unwrap();
    json!({
        "name": name, "provider": "stripe", "consumer_id": MERCHANT, "account_id": "acct_TEST1234",
        "pipeline_name": pipeline, "dataset_name": format!("src_{name}"),
        "database_filename": format!("{name}_raw.duckdb"),
        "required_env": ["STRIPE_API_KEY"], "schedule": {"interval_seconds": 900},
        "incremental": {"base_url": base_url, "stripe_version": "2024-06-20.acacia"}
    })
}

pub fn klaviyo(name: &str, api_base_url: &str) -> Value {
    let (pipeline, dataset) =
        canonical_connector_scope("klaviyo", MERCHANT, "example-klaviyo", None).unwrap();
    json!({
        "name": name, "provider": "klaviyo", "consumer_id": MERCHANT, "account_id": "example-klaviyo",
        "pipeline_name": pipeline, "dataset_name": dataset.unwrap(),
        "database_filename": format!("{name}_raw.duckdb"),
        "required_env": ["KLAVIYO_API_KEY"], "schedule": {"interval_seconds": 900},
        "incremental": {"api_base_url": api_base_url, "api_revision": "2026-01-15"}
    })
}

pub fn gorgias(name: &str, base_url: &str) -> Value {
    let (pipeline, _) = canonical_connector_scope("gorgias", MERCHANT, "example-gg", None).unwrap();
    json!({
        "name": name, "provider": "gorgias", "consumer_id": MERCHANT, "account_id": "example-gg",
        "pipeline_name": pipeline, "dataset_name": pipeline,
        "database_filename": format!("{name}_raw.duckdb"),
        "required_env": ["GORGIAS_API_LOGIN", "GORGIAS_API_KEY"], "schedule": {"interval_seconds": 900},
        "incremental": {"base_url": base_url}
    })
}

pub fn dlt_source(name: &str, python: &Path, timeout_seconds: u32) -> Value {
    json!({
        "name": name, "provider": "dlt_source", "kind": "dlt_source", "consumer_id": MERCHANT,
        "account_id": name, "pipeline_name": name, "dataset_name": format!("src_{name}"),
        "database_filename": format!("{name}_raw.duckdb"), "venv_python": python,
        "required_env": ["CUSTOM_API_KEY"], "schedule": {"interval_seconds": 900},
        "incremental": {"lookback_days": 3}, "timeout_seconds": timeout_seconds,
        "source": {
            "entrypoint": {"mode": "module", "module": "example.feed"},
            "args_template": ["--out", "{result_path}"], "probe_args": ["--probe"]
        }
    })
}

pub fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// One request seen by the mock server.
#[derive(Debug, Clone)]
pub struct Seen {
    pub method: String,
    pub path: String,
    pub headers: HashMap<String, String>,
    pub body: String,
}

/// Canned response.
#[derive(Debug, Clone)]
pub struct Reply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Reply {
    pub fn json(status: u16, body: Value) -> Self {
        Reply {
            status,
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: body.to_string(),
        }
    }

    pub fn with_header(mut self, k: &str, v: &str) -> Self {
        self.headers.push((k.into(), v.into()));
        self
    }
}

type Handler = Arc<dyn Fn(&Seen) -> Reply + Send + Sync>;

/// Loopback HTTP/1.1 mock server; every connection serves one request then closes.
pub struct MockServer {
    pub addr: SocketAddr,
    pub seen: Arc<Mutex<Vec<Seen>>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockServer {
    pub async fn start(handler: impl Fn(&Seen) -> Reply + Send + Sync + 'static) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let handler: Handler = Arc::new(handler);
        let seen_task = Arc::clone(&seen);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                let seen = Arc::clone(&seen_task);
                tokio::spawn(async move {
                    let Some(req) = read_request(&mut sock).await else {
                        return;
                    };
                    let reply = handler(&req);
                    seen.lock().unwrap().push(req);
                    let reason = match reply.status {
                        200 => "OK",
                        302 => "Found",
                        500 => "Internal Server Error",
                        _ => "Status",
                    };
                    let mut head = format!("HTTP/1.1 {} {reason}\r\n", reply.status);
                    for (k, v) in &reply.headers {
                        head.push_str(&format!("{k}: {v}\r\n"));
                    }
                    head.push_str(&format!(
                        "Content-Length: {}\r\nConnection: close\r\n\r\n",
                        reply.body.len()
                    ));
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(reply.body.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        MockServer { addr, seen, task }
    }

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }

    pub fn requests(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read_request(sock: &mut tokio::net::TcpStream) -> Option<Seen> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        let n = sock.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut first = lines.next()?.split(' ');
    let method = first.next()?.to_string();
    let path = first.next()?.to_string();
    let headers: HashMap<String, String> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut body = buf[header_end..].to_vec();
    while body.len() < len {
        let n = sock.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    Some(Seen {
        method,
        path,
        headers,
        body: String::from_utf8_lossy(&body).into_owned(),
    })
}
