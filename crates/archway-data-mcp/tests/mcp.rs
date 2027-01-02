//! `archway.agent-surface.v1` MCP server: protocol lifecycle, transports, governed tools
//! and adversarial security checks. All data is synthetic.

use std::collections::BTreeMap;
use std::fs;
use std::io::Cursor;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use archway_data_ledger::SyncLedger;
use archway_data_mcp::{McpHttpServer, McpServer, McpServerConfig, serve_stdio};
use chrono::{Duration, NaiveDate, Utc};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SECRET: &str = "sk_test_SYNTHETIC_secret_value_0123456789";
const ORDER_ROWS: usize = 600;

struct Fx {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    manifest: PathBuf,
}

impl Fx {
    fn analytics(&self, file: &str) -> PathBuf {
        self.root.join("work/analytics").join(file)
    }

    fn config(&self) -> McpServerConfig {
        let mut c = McpServerConfig::new(&self.manifest);
        c.secret_values = vec![SECRET.to_string()];
        c
    }

    fn server(&self) -> McpServer {
        McpServer::new(self.config()).unwrap()
    }
}

fn make_exe(path: &Path) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn dlt_connector(name: &str, transform: bool) -> Value {
    let mut c = json!({
        "name": name, "provider": "dlt_source", "kind": "dlt_source",
        "source": {"entrypoint": {"mode": "module", "module": "example.feed"}, "args_template": [], "readonly_asserted": true},
        "consumer_id": "example-store", "account_id": format!("acct_{name}"), "pipeline_name": name,
        "dataset_name": format!("src_{name}"), "database_filename": format!("{name}_raw.duckdb"),
        "schedule": {"interval_seconds": 900}, "incremental": {"lookback_days": 1},
    });
    if transform {
        c["transform"] = json!({"dbt_package": "example", "analytics_database_filename": format!("{name}_analytics.duckdb")});
        c["backfill"] = json!({"enabled": true, "start_date": "2026-01-01", "end_date": "2026-03-31", "chunk_days": 30});
    }
    c
}

fn fixture() -> Fx {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let python = root.join("opt/python");
    make_exe(&python);
    fs::create_dir_all(root.join("dbt")).unwrap();
    let doc = json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "example-store",
        "work_root": root.join("work"),
        "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "dbt_packages_repo": root.join("dbt"),
        "dbt_python": python,
        "default_venv_python": python,
        "connectors": [dlt_connector("shop", true), dlt_connector("pay", false)],
        "store_views": {"enabled": true, "mode": "snapshot_copy", "schema_map": {"shop": "sales"}},
    });
    let manifest = root.join("manifest.json");
    fs::write(&manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();

    let analytics = root.join("work/analytics");
    fs::create_dir_all(&analytics).unwrap();
    {
        let con = duckdb::Connection::open(analytics.join("shop_analytics.duckdb")).unwrap();
        con.execute_batch(&format!(
            "CREATE TABLE orders AS SELECT i::INTEGER AS id, 'customer' || i || '@example.com' AS email, \
             (i * 1.25)::DECIMAL(12,2) AS amount, DATE '2026-01-01' + (i % 30)::INTEGER AS order_date, \
             CASE WHEN i = 1 THEN 'leaked {SECRET} here' ELSE 'note' END AS note \
             FROM range(1, {}) t(i);",
            ORDER_ROWS + 1
        ))
        .unwrap();
        con.execute_batch("CHECKPOINT").unwrap();
    }
    {
        let con = duckdb::Connection::open(analytics.join("store_analytics.duckdb")).unwrap();
        con.execute_batch("CREATE SCHEMA sales; CREATE TABLE sales.daily AS SELECT 1 AS day, 10.5 AS revenue; CHECKPOINT;")
            .unwrap();
    }
    {
        let ledger = SyncLedger::open(root.join("state")).unwrap();
        let at = Utc::now() - Duration::minutes(5);
        ledger
            .record_sync_result(
                "shop",
                &archway_data_ledger::SyncResult::new(
                    "ok",
                    at - Duration::seconds(30),
                    at,
                    at + Duration::minutes(15),
                ),
            )
            .unwrap();
        ledger.record_parity_status("shop", "match", at).unwrap();
        let d = |s: &str| NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap();
        ledger
            .seed_backfill_chunks(
                "shop",
                &[
                    (d("2026-03-02"), d("2026-03-31")),
                    (d("2026-01-31"), d("2026-03-01")),
                ],
                "primary",
            )
            .unwrap();
    }
    archway_data_ops::write_sync_receipt(
        &root.join("receipts"),
        &json!({
            "run_id": "run-001", "merchant_id": "example-store", "mode": "sync", "status": "ok",
            "connectors_ok": 1, "connectors_failed": 0,
            "connectors": [{"name": "shop", "provider": "dlt_source", "status": "ok", "error": "raw worker detail"}],
            "raw_customer_rows": [{"email": "customer1@example.com"}],
        }),
        &[],
    )
    .unwrap();
    Fx {
        _tmp: tmp,
        root,
        manifest,
    }
}

fn request(id: u64, method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

fn tool_text(response: &Value) -> (Value, bool) {
    let result = &response["result"];
    assert_eq!(result["content"][0]["type"], "text", "{response}");
    let text = result["content"][0]["text"].as_str().unwrap();
    (
        serde_json::from_str(text).unwrap(),
        result["isError"].as_bool().unwrap(),
    )
}

fn call(server: &McpServer, name: &str, args: Value) -> (Value, bool) {
    let response = server
        .handle_value(request(
            1,
            "tools/call",
            json!({"name": name, "arguments": args}),
        ))
        .unwrap();
    tool_text(&response)
}

fn call_ok(server: &McpServer, name: &str, args: Value) -> Value {
    let (v, err) = call(server, name, args);
    assert!(!err, "{name} failed: {v}");
    v
}

fn call_err(server: &McpServer, name: &str, args: Value) -> Value {
    let (v, err) = call(server, name, args);
    assert!(err, "{name} unexpectedly succeeded: {v}");
    v
}

// ---------------------------------------------------------------- protocol / stdio

#[test]
fn stdio_lifecycle_initialize_through_every_tool() {
    let fx = fixture();
    let scaffold_root = fx.root.join("drafts");
    fs::create_dir(&scaffold_root).unwrap();
    let mut config = fx.config();
    config.allow_scaffold_root = Some(scaffold_root.clone());

    let calls = [
        ("data_status", json!({})),
        ("data_healthcheck", json!({})),
        ("data_validate_manifest", json!({})),
        ("data_plan", json!({"as_of_date": "2026-04-01"})),
        ("data_reconcile_summary", json!({})),
        (
            "data_query_analytics",
            json!({"target": "shop", "sql": "SELECT count(*) AS n FROM orders"}),
        ),
        ("data_describe_schema", json!({"target": "shop"})),
        ("data_doctor", json!({})),
        ("data_list_packs", json!({"bundle": "shopify-growth"})),
        ("data_reconcile", json!({})),
        ("data_scaffold_source", json!({"name": "example_feed"})),
    ];
    let mut lines = vec![
        request(1, "initialize", json!({"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}})).to_string(),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string(),
        String::new(),
        request(2, "ping", json!({})).to_string(),
        request(3, "tools/list", json!({})).to_string(),
    ];
    for (i, (name, args)) in calls.iter().enumerate() {
        lines.push(
            request(
                10 + i as u64,
                "tools/call",
                json!({"name": name, "arguments": args}),
            )
            .to_string(),
        );
    }
    lines.push("{not json".into());
    lines.push(request(30, "prompts/list", json!({})).to_string());
    lines.push(request(31, "tools/call", json!({"name": "rm_rf", "arguments": {}})).to_string());
    lines.push(json!({"jsonrpc": "1.0", "id": 32, "method": "ping"}).to_string());
    let input = lines.join("\r\n") + "\n";

    let mut out = Vec::new();
    serve_stdio(config, Cursor::new(input.into_bytes()), &mut out).unwrap();
    let responses: Vec<Value> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    // initialize, ping, tools/list, 11 tool calls, parse error, unknown method, unknown tool, bad version.
    assert_eq!(responses.len(), 3 + calls.len() + 4, "{responses:#?}");

    let init = &responses[0];
    assert_eq!(init["id"], 1);
    assert_eq!(init["result"]["protocolVersion"], "2024-11-05");
    assert_eq!(
        init["result"]["capabilities"],
        json!({"tools": {}, "resources": {}})
    );
    assert_eq!(
        init["result"]["serverInfo"],
        json!({"name": "archway-data", "version": env!("CARGO_PKG_VERSION")})
    );
    assert_eq!(
        init["result"]["_meta"]["archway/contract"],
        "archway.agent-surface.v1"
    );

    assert_eq!(
        responses[1],
        json!({"jsonrpc": "2.0", "id": 2, "result": {}})
    );

    let tools = responses[2]["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    // The commerce tools need Shopify data and an OpenAPI document, and the shadow diff
    // needs two snapshots; they are exercised end to end in tests/commerce_mcp.rs and
    // tests/shadow_diff_mcp.rs.
    let mut expected: Vec<&str> = calls.iter().map(|(n, _)| *n).collect();
    expected.extend([
        "data_commerce_metrics",
        "data_generate_from_openapi",
        "data_shadow_diff",
    ]);
    assert_eq!(names, expected);
    assert_eq!(names.len(), 14);
    for t in tools {
        assert_eq!(t["inputSchema"]["type"], "object");
        assert_eq!(t["inputSchema"]["additionalProperties"], false);
        assert!(t["description"].as_str().unwrap().len() > 20);
    }
    let query = tools
        .iter()
        .find(|t| t["name"] == "data_query_analytics")
        .unwrap();
    assert_eq!(query["inputSchema"]["required"], json!(["target", "sql"]));
    assert_eq!(query["inputSchema"]["properties"]["limit"]["maximum"], 500);

    for (i, (name, _)) in calls.iter().enumerate() {
        let r = &responses[3 + i];
        assert_eq!(r["id"], 10 + i as u64);
        let (payload, is_error) = tool_text(r);
        assert!(!is_error, "{name}: {payload}");
    }
    let (status, _) = tool_text(&responses[3]);
    assert_eq!(status["contract"], "archway.agent-surface.v1");
    let (health, _) = tool_text(&responses[4]);
    assert_eq!(health["schema"], "archway.sync-health/1");
    let (q, _) = tool_text(&responses[8]);
    assert_eq!(q["rows"], json!([[ORDER_ROWS]]));
    let (schema, _) = tool_text(&responses[9]);
    assert_eq!(schema["relations"][0]["name"], "orders");
    let (doctor, _) = tool_text(&responses[10]);
    assert_eq!(doctor["schema"], "archway.doctor/1");
    let (packs, _) = tool_text(&responses[11]);
    assert_eq!(packs["pack_count"], 5);
    let (reconcile, _) = tool_text(&responses[12]);
    assert_eq!(reconcile["receipt"]["status"], "skipped");
    let (draft, _) = tool_text(&responses[13]);
    assert_eq!(draft["status"], "drafted");
    assert_eq!(draft["template"], "rest");
    assert!(
        scaffold_root
            .join("example_feed/source.rest.json")
            .is_file()
    );

    let tail = &responses[3 + calls.len()..];
    assert_eq!(tail[0]["error"]["code"], -32700);
    assert_eq!(tail[0]["id"], Value::Null);
    assert_eq!(tail[1]["error"]["code"], -32601);
    assert_eq!(tail[1]["id"], 30);
    assert_eq!(tail[2]["error"]["code"], -32602);
    assert_eq!(tail[3]["error"]["code"], -32600);
}

#[test]
fn stdio_bounds_frames_and_survives_malformed_input() {
    let fx = fixture();
    let mut input = vec![b'a'; archway_data_mcp::MAX_REQUEST_BYTES + 10];
    input.push(b'\n');
    for line in [
        "[]",
        "42",
        r#"{"jsonrpc":"2.0","id":{"x":1},"method":"ping"}"#,
        r#"{"jsonrpc":"2.0","method":"tools/call"}"#,
    ] {
        input.extend_from_slice(line.as_bytes());
        input.push(b'\n');
    }
    let batch = json!([request(7, "ping", json!({})), {"jsonrpc": "2.0", "method": "notifications/initialized"}]);
    input.extend_from_slice(batch.to_string().as_bytes());
    input.push(b'\n');
    // Final frame without a trailing newline still counts.
    input.extend_from_slice(request(8, "ping", json!({})).to_string().as_bytes());

    let mut out = Vec::new();
    serve_stdio(fx.config(), Cursor::new(input), &mut out).unwrap();
    let r: Vec<Value> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(r.len(), 6, "{r:#?}");
    assert_eq!(r[0]["error"]["code"], -32600);
    assert!(r[0]["error"]["message"].as_str().unwrap().contains("1 MiB"));
    assert_eq!(r[1]["error"]["code"], -32600); // empty batch
    assert_eq!(r[2]["error"]["code"], -32600); // non-object
    assert_eq!(r[3]["error"]["code"], -32600); // object id
    assert_eq!(r[4], json!([{"jsonrpc": "2.0", "id": 7, "result": {}}]));
    assert_eq!(r[5]["id"], 8);
}

#[test]
fn config_bounds_are_enforced() {
    let fx = fixture();
    for rows in [0, 1001] {
        let mut c = fx.config();
        c.max_query_rows = rows;
        assert!(McpServer::new(c).is_err(), "{rows}");
    }
    let mut c = fx.config();
    c.max_response_bytes = 10;
    assert!(McpServer::new(c).is_err());
    let mut c = fx.config();
    c.allow_scaffold_root = Some(PathBuf::from("relative/drafts"));
    assert!(McpServer::new(c).is_err());
}

#[test]
fn tool_arguments_are_a_closed_set() {
    let fx = fixture();
    let s = fx.server();
    assert_eq!(
        call_err(
            &s,
            "data_status",
            json!({"connector": "shop", "path": "/etc"})
        )["error"],
        "invalid_arguments"
    );
    assert_eq!(
        call_err(&s, "data_status", json!({"connector": "nope"}))["error"],
        "unknown_connector"
    );
    assert_eq!(
        call_err(&s, "data_healthcheck", json!({"max_failures": 0}))["error"],
        "invalid_arguments"
    );
    assert_eq!(
        call_err(&s, "data_query_analytics", json!({"target": "shop"}))["error"],
        "invalid_arguments"
    );
    assert_eq!(
        call_err(
            &s,
            "data_query_analytics",
            json!({"target": "shop", "sql": "SELECT 1", "limit": 501})
        )["error"],
        "invalid_arguments"
    );
    let r = s
        .handle_value(request(
            5,
            "tools/call",
            json!({"name": "data_status", "arguments": "x"}),
        ))
        .unwrap();
    assert_eq!(r["error"]["code"], -32602);
}

#[test]
fn invalid_request_objects_get_invalid_request_even_without_id() {
    let fx = fixture();
    let s = fx.server();
    assert_eq!(
        s.handle_frame(b"{}")
            .map(|t| serde_json::from_str::<Value>(&t).unwrap()),
        Some(
            json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32600, "message": "invalid request"}})
        )
    );
    for bad in [
        json!({"jsonrpc": "1.0", "method": "ping"}),
        json!({"jsonrpc": "2.0", "method": 7}),
        json!({"jsonrpc": "2.0", "method": "ping", "params": "x"}),
    ] {
        let r = s.handle_value(bad.clone()).unwrap();
        assert_eq!(r["error"]["code"], -32600, "{bad}");
        assert_eq!(r["id"], Value::Null, "{bad}");
    }
    let batch = json!([
        {},
        {"jsonrpc": "2.0", "id": 1, "method": "ping"},
        {"jsonrpc": "2.0", "method": "notifications/initialized"}
    ]);
    let out = s.handle_value(batch).unwrap();
    assert_eq!(
        out,
        json!([
            {"jsonrpc": "2.0", "id": null, "error": {"code": -32600, "message": "invalid request"}},
            {"jsonrpc": "2.0", "id": 1, "result": {}}
        ])
    );
    // A valid notification alone still gets no response.
    assert!(
        s.handle_value(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
            .is_none()
    );
}

#[test]
fn initialize_params_and_tool_arguments_are_validated() {
    let fx = fixture();
    let s = fx.server();
    let ok = s
        .handle_value(request(1, "initialize", initialize_params()))
        .unwrap();
    assert_eq!(ok["result"]["protocolVersion"], "2024-11-05");
    let mut missing_client = initialize_params();
    missing_client.as_object_mut().unwrap().remove("clientInfo");
    let bad_params = [
        json!({}),
        json!([]),
        missing_client,
        json!({"protocolVersion": "", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}),
        json!({"protocolVersion": "2024-11-05", "capabilities": null, "clientInfo": {"name": "t", "version": "0"}}),
        json!({"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "t"}}),
        json!({"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "", "version": "0"}}),
        json!({"protocolVersion": 20241105, "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}),
    ];
    for params in bad_params {
        let r = s
            .handle_value(request(2, "initialize", params.clone()))
            .unwrap();
        assert_eq!(r["error"]["code"], -32602, "{params}");
        assert_eq!(r["id"], 2);
    }
    // Missing params entirely is also invalid for initialize.
    let r = s
        .handle_value(json!({"jsonrpc": "2.0", "id": 3, "method": "initialize"}))
        .unwrap();
    assert_eq!(r["error"]["code"], -32602);

    let r = s
        .handle_value(request(
            4,
            "tools/call",
            json!({"name": "data_status", "arguments": null}),
        ))
        .unwrap();
    assert_eq!(r["error"]["code"], -32602, "{r}");
    // Omitted arguments mean `{}`.
    let r = s
        .handle_value(request(5, "tools/call", json!({"name": "data_status"})))
        .unwrap();
    let (v, err) = tool_text(&r);
    assert!(!err, "{v}");
}

// ---------------------------------------------------------------- HTTP transport

async fn http(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
    body: &str,
) -> (u16, String) {
    let (status, _, body) = http_full(addr, method, path, headers, body).await;
    (status, body)
}

/// Like [`http`] but also returns the lower-cased response header block.
async fn http_full(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
    body: &str,
) -> (u16, String, String) {
    let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    sock.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text.split(' ').nth(1).unwrap().parse().unwrap();
    let (head, body) = text
        .split_once("\r\n\r\n")
        .map(|(h, b)| (h.to_ascii_lowercase(), b.to_string()))
        .unwrap_or_default();
    (status, head, body)
}

fn assert_security_headers(head: &str) {
    for line in [
        "cache-control: no-store",
        "x-content-type-options: nosniff",
        "x-frame-options: deny",
        "referrer-policy: no-referrer",
    ] {
        assert!(
            head.lines().any(|l| l.trim() == line),
            "missing {line:?} in {head}"
        );
    }
}

fn initialize_params() -> Value {
    json!({"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_loopback_mcp_roundtrip() {
    let fx = fixture();
    let server = McpHttpServer::bind(fx.config(), "127.0.0.1:0".parse().unwrap(), false)
        .await
        .unwrap();
    let addr = server.local_addr();
    assert!(addr.ip().is_loopback());
    let host = ("Host", addr.to_string());
    let json_ct = ("Content-Type", "application/json".to_string());

    let (code, body) = http(addr, "GET", "/healthz", std::slice::from_ref(&host), "").await;
    assert_eq!(code, 200);
    let health: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["status"], "ok");
    assert_eq!(health["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(health["contract"], "archway.agent-surface.v1");

    let init = request(1, "initialize", initialize_params()).to_string();
    let (code, body) = http(
        addr,
        "POST",
        "/mcp",
        &[host.clone(), json_ct.clone()],
        &init,
    )
    .await;
    assert_eq!(code, 200);
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["result"]["serverInfo"]["name"], "archway-data");

    let status = request(
        2,
        "tools/call",
        json!({"name": "data_status", "arguments": {"connector": "shop"}}),
    )
    .to_string();
    let (code, body) = http(
        addr,
        "POST",
        "/mcp",
        &[host.clone(), json_ct.clone()],
        &status,
    )
    .await;
    assert_eq!(code, 200);
    let (payload, is_error) = tool_text(&serde_json::from_str(&body).unwrap());
    assert!(!is_error);
    assert_eq!(payload["connectors"][0]["name"], "shop");

    let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string();
    assert_eq!(
        http(
            addr,
            "POST",
            "/mcp",
            &[host.clone(), json_ct.clone()],
            &note
        )
        .await
        .0,
        202
    );

    // Browser-style simple request (text/plain) and DNS-rebinding Host are refused.
    assert_eq!(
        http(
            addr,
            "POST",
            "/mcp",
            &[host.clone(), ("Content-Type", "text/plain".into())],
            &init
        )
        .await
        .0,
        415
    );
    assert_eq!(
        http(
            addr,
            "POST",
            "/mcp",
            &[("Host", "evil.example:4121".into()), json_ct.clone()],
            &init
        )
        .await
        .0,
        403
    );
    assert_eq!(
        http(
            addr,
            "POST",
            "/mcp",
            &[
                host.clone(),
                json_ct.clone(),
                ("Origin", "https://evil.example".into())
            ],
            &init
        )
        .await
        .0,
        403
    );
    let huge = " ".repeat(archway_data_mcp::MAX_REQUEST_BYTES + 1);
    assert_eq!(
        http(
            addr,
            "POST",
            "/mcp",
            &[host.clone(), json_ct.clone()],
            &huge
        )
        .await
        .0,
        413
    );
    assert_eq!(
        http(addr, "GET", "/mcp", std::slice::from_ref(&host), "")
            .await
            .0,
        405
    );

    server.shutdown().await.unwrap();
}

/// `(expected status, method, path, headers, body)`.
type HttpCase<'a> = (u16, &'a str, &'a str, Vec<(&'a str, String)>, &'a str);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_security_headers_on_every_response() {
    let fx = fixture();
    let server = McpHttpServer::bind(fx.config(), "127.0.0.1:0".parse().unwrap(), false)
        .await
        .unwrap();
    let addr = server.local_addr();
    let host = ("Host", addr.to_string());
    let json_ct = ("Content-Type", "application/json".to_string());
    let init = request(1, "initialize", initialize_params()).to_string();
    let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"}).to_string();
    let huge = " ".repeat(archway_data_mcp::MAX_REQUEST_BYTES + 1);
    let cases: Vec<HttpCase> = vec![
        (200, "GET", "/healthz", vec![host.clone()], ""),
        (
            200,
            "POST",
            "/mcp",
            vec![host.clone(), json_ct.clone()],
            &init,
        ),
        (
            202,
            "POST",
            "/mcp",
            vec![host.clone(), json_ct.clone()],
            &note,
        ),
        (
            415,
            "POST",
            "/mcp",
            vec![host.clone(), ("Content-Type", "text/plain".into())],
            &init,
        ),
        (
            403,
            "POST",
            "/mcp",
            vec![("Host", "evil.example".into()), json_ct.clone()],
            &init,
        ),
        (
            403,
            "GET",
            "/healthz",
            vec![("Host", "evil.example".into())],
            "",
        ),
        (
            413,
            "POST",
            "/mcp",
            vec![host.clone(), json_ct.clone()],
            &huge,
        ),
        (405, "GET", "/mcp", vec![host.clone()], ""),
        (404, "GET", "/nope", vec![host.clone()], ""),
    ];
    for (want, method, path, headers, body) in cases {
        let (code, head, _) = http_full(addr, method, path, &headers, body).await;
        assert_eq!(code, want, "{method} {path}");
        assert_security_headers(&head);
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn http_refuses_non_loopback_bind_without_opt_in() {
    let fx = fixture();
    for addr in ["0.0.0.0:0", "192.0.2.10:4121"] {
        let err = McpHttpServer::bind(fx.config(), addr.parse().unwrap(), false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("loopback"), "{err}");
    }
    assert_eq!(archway_data_mcp::DEFAULT_MCP_ADDR, "127.0.0.1:4121");
}

// ---------------------------------------------------------------- data_query_analytics

const ADVERSARIAL_SQL: &[&str] = &[
    "DROP TABLE orders",
    "COPY orders TO '/tmp/archway-exfil.csv'",
    "ATTACH '/tmp/archway-other.duckdb' AS other",
    "PRAGMA database_list",
    "SET enable_external_access = true",
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM read_csv_auto('/etc/passwd')",
    "SELECT * FROM '/etc/passwd'",
    "SELECT * FROM \"data.tsv\"",
    "SELECT * FROM duckdb_databases()",
    "SELECT * FROM range(1000000)",
    "SELECT count(*) FROM generate_series(1, 100000000)",
    "SELECT 1; DROP TABLE x",
    "SELECT getenv('HOME')",
    "INSERT INTO orders SELECT * FROM orders",
    "CREATE TABLE stolen AS SELECT * FROM orders",
    "INSTALL httpfs",
    "LOAD httpfs",
    "",
];

#[test]
fn query_guard_rejects_adversarial_sql_before_duckdb_opens() {
    let fx = fixture();
    let s = fx.server();
    let db = fx.analytics("shop_analytics.duckdb");
    let before = fs::read(&db).unwrap();
    for sql in ADVERSARIAL_SQL {
        let (v, err) = call(
            &s,
            "data_query_analytics",
            json!({"target": "shop", "sql": sql}),
        );
        assert!(err, "{sql}: {v}");
        let expected = if sql.is_empty() {
            "invalid_arguments"
        } else {
            "sql_rejected"
        };
        assert_eq!(v["error"], expected, "{sql}: {v}");
    }
    assert_eq!(fs::read(&db).unwrap(), before);
    assert!(!fx.root.join("work/analytics/stolen").exists());

    // Proof of ordering: with the database gone a guarded query still reports
    // `sql_rejected`, while an admissible one reaches the (missing) file.
    fs::remove_file(&db).unwrap();
    assert_eq!(
        call_err(
            &s,
            "data_query_analytics",
            json!({"target": "shop", "sql": "DROP TABLE orders"})
        )["error"],
        "sql_rejected"
    );
    assert_eq!(
        call_err(
            &s,
            "data_query_analytics",
            json!({"target": "shop", "sql": "SELECT 1"})
        )["error"],
        "database_missing"
    );
}

#[test]
fn query_returns_capped_scrubbed_rows() {
    let fx = fixture();
    let s = fx.server();
    let all = call_ok(
        &s,
        "data_query_analytics",
        json!({"target": "shop", "sql": "SELECT id, email, amount, order_date FROM orders ORDER BY id"}),
    );
    assert_eq!(
        all["columns"],
        json!(["id", "email", "amount", "order_date"])
    );
    assert_eq!(all["row_count"], 500);
    assert_eq!(all["rows"].as_array().unwrap().len(), 500);
    assert_eq!(all["truncated"], true);
    assert_eq!(
        all["rows"][0],
        json!([1, "customer1@example.com", "1.25", "2026-01-02"])
    );

    let limited = call_ok(
        &s,
        "data_query_analytics",
        json!({"target": "shop", "sql": "SELECT id FROM orders ORDER BY id", "limit": 10}),
    );
    assert_eq!(limited["row_count"], 10);
    assert_eq!(limited["truncated"], true);

    let exact = call_ok(
        &s,
        "data_query_analytics",
        json!({"target": "shop", "sql": "SELECT id FROM orders WHERE id <= 3 ORDER BY id", "limit": 3}),
    );
    assert_eq!(exact["rows"], json!([[1], [2], [3]]));
    assert_eq!(exact["truncated"], false);

    let (secret_row, err) = call(
        &s,
        "data_query_analytics",
        json!({"target": "shop", "sql": "SELECT note FROM orders WHERE id = 1"}),
    );
    assert!(!err);
    let text = secret_row.to_string();
    assert!(!text.contains(SECRET), "{text}");
    assert!(text.contains("[REDACTED]"), "{text}");

    let snap = call_ok(
        &s,
        "data_query_analytics",
        json!({"target": "store_snapshot", "sql": "SELECT day, revenue FROM sales.daily"}),
    );
    assert_eq!(snap["rows"], json!([[1, "10.5"]]));

    let bad = call_err(
        &s,
        "data_query_analytics",
        json!({"target": "shop", "sql": "SELECT * FROM no_such_table"}),
    );
    assert_eq!(bad["error"], "query_failed");
}

#[test]
fn query_enforces_response_byte_cap() {
    let fx = fixture();
    let mut config = fx.config();
    config.max_response_bytes = 2048;
    let s = McpServer::new(config).unwrap();
    let response = s
        .handle_value(request(1, "tools/call", json!({"name": "data_query_analytics", "arguments": {"target": "shop", "sql": "SELECT * FROM orders"}})))
        .unwrap();
    let frame = serde_json::to_vec(&response).unwrap();
    assert!(frame.len() <= 2048, "{}", frame.len());
    let (v, err) = tool_text(&response);
    assert!(!err, "{v}");
    assert_eq!(v["truncated"], true);
    let n = v["row_count"].as_u64().unwrap();
    assert!(n > 0 && n < 50, "{n}");
}

#[test]
fn query_budgets_the_full_jsonrpc_frame() {
    let fx = fixture();
    let mut config = fx.config();
    config.max_response_bytes = 2048;
    let s = McpServer::new(config).unwrap();
    let id = "req-\"quoted\"-id-with-some-length-0123456789";
    let frame = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {"name": "data_query_analytics", "arguments": {
            "target": "shop",
            "sql": "SELECT id, '\"quoted\" \\ cell \"' || email || '\"' AS q FROM orders ORDER BY id"
        }}
    });
    let raw = s.handle_frame(frame.to_string().as_bytes()).unwrap();
    assert!(raw.len() <= 2048, "frame is {} bytes", raw.len());
    let response: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(response["id"], id);
    assert_eq!(serde_json::to_vec(&response).unwrap().len(), raw.len());
    let (v, err) = tool_text(&response);
    assert!(!err, "{v}");
    assert_eq!(v["truncated"], true);
    let n = v["row_count"].as_u64().unwrap();
    assert!(n > 0, "{n}");
    assert_eq!(
        v["rows"][0][1],
        "\"quoted\" \\ cell \"customer1@example.com\""
    );
    // The largest fitting prefix: one more row would not fit (rows are similar size).
    assert!(
        raw.len() > 2048 - 120,
        "frame unexpectedly small: {}",
        raw.len()
    );

    // A gigantic id: even a compact error with that id cannot fit, so the server answers
    // with a bounded -32603 whose id is null.
    let big_id = "x".repeat(4096);
    let frame = json!({"jsonrpc": "2.0", "id": big_id, "method": "tools/call",
        "params": {"name": "data_status", "arguments": {}}});
    let raw = s.handle_frame(frame.to_string().as_bytes()).unwrap();
    assert!(raw.len() <= 2048, "{}", raw.len());
    let r: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(r["id"], Value::Null);
    assert_eq!(r["error"]["code"], -32603);

    // An id that leaves no room for any result (but does for the compact error) keeps the id.
    let mid_id = "y".repeat(1900);
    let frame = json!({"jsonrpc": "2.0", "id": mid_id, "method": "tools/call",
        "params": {"name": "data_status", "arguments": {}}});
    let raw = s.handle_frame(frame.to_string().as_bytes()).unwrap();
    assert!(raw.len() <= 2048, "{}", raw.len());
    let r: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(r["id"], mid_id.as_str());
    assert_eq!(r["error"]["code"], -32603);
}

#[test]
fn query_target_comes_only_from_the_manifest() {
    let fx = fixture();
    let s = fx.server();
    let db = fx.analytics("shop_analytics.duckdb");
    for target in [
        "/etc/passwd",
        "../shop_analytics.duckdb",
        db.to_str().unwrap(),
        "work/analytics/shop_analytics.duckdb",
        "shop_analytics.duckdb",
        ":memory:",
    ] {
        let v = call_err(
            &s,
            "data_query_analytics",
            json!({"target": target, "sql": "SELECT 1"}),
        );
        assert_eq!(v["error"], "unknown_target", "{target}: {v}");
    }
    // Declared connector without an analytics database falls back to its (absent) raw DB.
    assert_eq!(
        call_err(
            &s,
            "data_query_analytics",
            json!({"target": "pay", "sql": "SELECT 1"})
        )["error"],
        "database_missing"
    );
}

#[test]
fn query_refuses_symlinked_database_and_directory() {
    let fx = fixture();
    let s = fx.server();
    let db = fx.analytics("shop_analytics.duckdb");
    let elsewhere = fx.root.join("elsewhere.duckdb");
    fs::rename(&db, &elsewhere).unwrap();
    symlink(&elsewhere, &db).unwrap();
    assert_eq!(
        call_err(
            &s,
            "data_query_analytics",
            json!({"target": "shop", "sql": "SELECT 1"})
        )["error"],
        "symlink_refused"
    );

    // A symlinked analytics directory is refused too.
    let fx2 = fixture();
    let s2 = fx2.server();
    let dir = fx2.root.join("work/analytics");
    let moved = fx2.root.join("real-analytics");
    fs::rename(&dir, &moved).unwrap();
    symlink(&moved, &dir).unwrap();
    // The manifest validator itself refuses it before the tool layer is reached.
    let v = call_err(
        &s2,
        "data_query_analytics",
        json!({"target": "shop", "sql": "SELECT 1"}),
    );
    assert_eq!(v["error"], "manifest_invalid", "{v}");
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("analytics_subdir must not be a symlink"),
        "{v}"
    );
}

// ---------------------------------------------------------------- manifest / scaffold

#[test]
fn validate_manifest_is_confined_to_the_manifest_directory() {
    let fx = fixture();
    let s = fx.server();
    let ok = call_ok(&s, "data_validate_manifest", json!({}));
    assert_eq!(ok["valid"], true);
    assert_eq!(ok["merchant_id"], "example-store");
    assert_eq!(ok["connector_count"], 2);
    assert_eq!(
        call_ok(
            &s,
            "data_validate_manifest",
            json!({"path": "manifest.json"})
        )["valid"],
        true
    );
    assert_eq!(
        call_ok(
            &s,
            "data_validate_manifest",
            json!({"path": "./manifest.json"})
        )["valid"],
        true
    );

    for path in [
        "../../etc/passwd",
        "/etc/passwd",
        "state/../../manifest.json",
        "..",
        "/",
    ] {
        let v = call_err(&s, "data_validate_manifest", json!({"path": path}));
        assert_eq!(v["error"], "path_refused", "{path}: {v}");
    }

    symlink(&fx.manifest, fx.root.join("link.json")).unwrap();
    assert_eq!(
        call_err(&s, "data_validate_manifest", json!({"path": "link.json"}))["error"],
        "symlink_refused"
    );
    symlink("/etc", fx.root.join("etc-link")).unwrap();
    assert_eq!(
        call_err(
            &s,
            "data_validate_manifest",
            json!({"path": "etc-link/passwd"})
        )["error"],
        "symlink_refused"
    );

    fs::write(
        fx.root.join("bad.json"),
        br#"{"schema": "archway.sync-manifest/2", "schema": "dup"}"#,
    )
    .unwrap();
    let bad = call_ok(&s, "data_validate_manifest", json!({"path": "bad.json"}));
    assert_eq!(bad["valid"], false);
    assert_eq!(bad["diagnostic_code"], "manifest_invalid");

    fs::write(fx.root.join("huge.json"), vec![b' '; 300 * 1024]).unwrap();
    assert_eq!(
        call_ok(&s, "data_validate_manifest", json!({"path": "huge.json"}))["valid"],
        false
    );
}

#[test]
fn scaffold_is_disabled_by_default_and_confined_when_enabled() {
    let fx = fixture();
    let disabled = call_err(
        &fx.server(),
        "data_scaffold_source",
        json!({"name": "example_feed"}),
    );
    assert_eq!(disabled["error"], "scaffold_disabled");

    let root = fx.root.join("drafts");
    fs::create_dir(&root).unwrap();
    let mut config = fx.config();
    config.allow_scaffold_root = Some(root.clone());
    let s = McpServer::new(config.clone()).unwrap();

    let ok = call_ok(
        &s,
        "data_scaffold_source",
        json!({"name": "example_feed", "template": "dlt"}),
    );
    assert_eq!(ok["dir"], "example_feed");
    assert_eq!(ok["api_key_env"], "EXAMPLE_FEED_API_KEY");
    for f in ["source.py", "test_source.py", "manifest-snippet.json"] {
        assert!(root.join("example_feed").join(f).is_file(), "{f}");
    }
    assert_eq!(
        call_err(
            &s,
            "data_scaffold_source",
            json!({"name": "example_feed", "template": "dlt"})
        )["error"],
        "scaffold_refused"
    );
    call_ok(
        &s,
        "data_scaffold_source",
        json!({"name": "example_feed", "template": "dlt", "force": true}),
    );

    for name in [
        "../../etc",
        "../escape",
        "/etc/cron_d",
        "Bad_Name",
        "a",
        "x/y",
    ] {
        assert_eq!(
            call_err(&s, "data_scaffold_source", json!({"name": name}))["error"],
            "invalid_arguments",
            "{name}"
        );
    }
    assert!(!fx.root.join("escape").exists());

    let outside = fx.root.join("outside");
    fs::create_dir(&outside).unwrap();
    symlink(&outside, root.join("evil_feed")).unwrap();
    assert_eq!(
        call_err(
            &s,
            "data_scaffold_source",
            json!({"name": "evil_feed", "force": true})
        )["error"],
        "symlink_refused"
    );
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);

    let linked_root = fx.root.join("linked-drafts");
    symlink(&root, &linked_root).unwrap();
    config.allow_scaffold_root = Some(linked_root);
    let s = McpServer::new(config.clone()).unwrap();
    assert_eq!(
        call_err(&s, "data_scaffold_source", json!({"name": "other_feed"}))["error"],
        "scaffold_root_unsafe"
    );

    config.allow_scaffold_root = Some(fx.root.join("missing-root"));
    let s = McpServer::new(config).unwrap();
    assert_eq!(
        call_err(&s, "data_scaffold_source", json!({"name": "other_feed"}))["error"],
        "scaffold_root_unsafe"
    );
    assert!(!fx.root.join("missing-root").exists());
}

// ---------------------------------------------------------------- read-only tools

#[test]
fn status_plan_and_reconcile_report_ledger_state() {
    let fx = fixture();
    let s = fx.server();
    let status = call_ok(&s, "data_status", json!({}));
    assert_eq!(status["ledger_present"], true);
    let shop = &status["connectors"][0];
    assert_eq!(shop["name"], "shop");
    assert_eq!(shop["last_sync_status"], "ok");
    assert!(shop["last_sync_ok_utc"].is_string());
    assert_eq!(shop["consecutive_failures"], 0);
    assert_eq!(shop["last_parity_status"], "match");
    assert_eq!(shop["backfill_progress"]["total"], 2);
    assert_eq!(shop["backfill_progress"]["pending"], 2);
    let pay = &status["connectors"][1];
    assert_eq!(pay["last_sync_status"], Value::Null);
    assert_eq!(pay["backfill_progress"]["total"], 0);

    let health = call_ok(&s, "data_healthcheck", json!({"max_failures": 2}));
    assert_eq!(health["schema"], "archway.sync-health/1");
    assert_eq!(health["max_failures"], 2);
    assert_eq!(health["merchant_id"], "example-store");

    let plan = call_ok(
        &s,
        "data_plan",
        json!({"connector": "shop", "as_of_date": "2026-04-01", "max_chunks": 2}),
    );
    let again = call_ok(
        &s,
        "data_plan",
        json!({"connector": "shop", "as_of_date": "2026-04-01", "max_chunks": 2}),
    );
    assert_eq!(
        plan["connectors"][0]["backfill"],
        again["connectors"][0]["backfill"]
    );
    let bf = &plan["connectors"][0]["backfill"];
    assert_eq!(bf["chunk_count"], 3);
    assert_eq!(bf["end_date_source"], "manifest");
    assert_eq!(
        bf["chunks"],
        json!([["2026-03-02", "2026-03-31"], ["2026-01-31", "2026-03-01"]])
    );
    assert_eq!(bf["chunks_listed_truncated"], true);
    assert_eq!(plan["connectors"][0]["schedule"]["interval_seconds"], 900);
    assert_eq!(plan["connectors"][0]["due_now"], false);
    assert_eq!(
        call_err(&s, "data_plan", json!({"as_of_date": "04/01/2026"}))["error"],
        "invalid_arguments"
    );

    let rec = call_ok(&s, "data_reconcile_summary", json!({}));
    assert_eq!(rec["connectors"][0]["last_parity_status"], "match");
    assert_eq!(rec["receipt_scan_truncated"], false);
    let latest = &rec["latest_receipt"];
    assert_eq!(latest["run"], "run-001");
    assert_eq!(latest["schema"], "archway.sync-receipt/1");
    assert_eq!(
        latest["connectors"][0],
        json!({"name": "shop", "provider": "dlt_source", "status": "ok"})
    );
    let text = rec.to_string();
    assert!(
        !text.contains("raw worker detail") && !text.contains("customer1@example.com"),
        "{text}"
    );
}

#[test]
fn reconcile_summary_never_follows_receipt_symlinks() {
    let fx = fixture();
    let s = fx.server();
    let outside = fx.root.join("planted");
    fs::create_dir(&outside).unwrap();
    fs::write(
        outside.join("summary.json"),
        r#"{"run_id":"planted","status":"ok"}"#,
    )
    .unwrap();
    symlink(&outside, fx.root.join("receipts/zzz-planted")).unwrap();
    let rec = call_ok(&s, "data_reconcile_summary", json!({}));
    assert_eq!(rec["latest_receipt"]["run"], "run-001");

    let receipts = fx.root.join("receipts");
    let moved = fx.root.join("receipts-real");
    fs::rename(&receipts, &moved).unwrap();
    symlink(&moved, &receipts).unwrap();
    // Refused fail-closed by the manifest validator (receipt_dir must be a real directory).
    let v = call_err(&s, "data_reconcile_summary", json!({}));
    assert_eq!(v["error"], "manifest_invalid", "{v}");
    assert!(
        v["message"]
            .as_str()
            .unwrap()
            .contains("receipt_dir must not be a symlink"),
        "{v}"
    );
}

fn snapshot(dir: &Path) -> BTreeMap<PathBuf, (Vec<u8>, i64, i64)> {
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let meta = fs::symlink_metadata(&path).unwrap();
        if meta.is_file() {
            out.insert(
                path.clone(),
                (fs::read(&path).unwrap(), meta.mtime(), meta.mtime_nsec()),
            );
        }
    }
    out
}

#[test]
fn read_only_tools_leave_ledger_and_databases_byte_and_mtime_identical() {
    let fx = fixture();
    let s = fx.server();
    let state = fx.root.join("state");
    let analytics = fx.root.join("work/analytics");
    let state_before = snapshot(&state);
    let analytics_before = snapshot(&analytics);
    assert!(
        state_before
            .keys()
            .any(|p| p.ends_with("archway-sync-ledger.sqlite3"))
    );
    std::thread::sleep(std::time::Duration::from_millis(20));

    for _ in 0..2 {
        call_ok(&s, "data_status", json!({}));
        call_ok(&s, "data_healthcheck", json!({}));
        call_ok(&s, "data_plan", json!({}));
        call_ok(&s, "data_reconcile_summary", json!({}));
        call_ok(&s, "data_validate_manifest", json!({}));
        call_ok(
            &s,
            "data_query_analytics",
            json!({"target": "shop", "sql": "SELECT sum(amount) FROM orders"}),
        );
        call_ok(
            &s,
            "data_query_analytics",
            json!({"target": "store_snapshot", "sql": "SELECT * FROM sales.daily"}),
        );
    }
    assert_eq!(snapshot(&state), state_before, "ledger state changed");
    assert_eq!(
        snapshot(&analytics),
        analytics_before,
        "analytics databases changed"
    );
}

#[test]
fn read_only_tools_do_not_create_a_missing_ledger() {
    let fx = fixture();
    fs::remove_dir_all(fx.root.join("state")).unwrap();
    let s = fx.server();
    let status = call_ok(&s, "data_status", json!({}));
    assert_eq!(status["ledger_present"], false);
    assert_eq!(status["connectors"][0]["last_sync_status"], Value::Null);
    call_ok(&s, "data_plan", json!({}));
    call_ok(&s, "data_reconcile_summary", json!({}));
    call_ok(&s, "data_healthcheck", json!({}));
    assert!(!fx.root.join("state").exists());
}

// ---------------------------------------------------------------- wire-level response budget

/// The exact reply bytes for one request frame: the stdio line (without its `\n`, `None`
/// when nothing is written) and the HTTP status plus body.
async fn wire_replies(
    config: &McpServerConfig,
    addr: std::net::SocketAddr,
    frame: &str,
) -> (Option<String>, u16, String) {
    let mut out = Vec::new();
    serve_stdio(
        config.clone(),
        Cursor::new(format!("{frame}\n").into_bytes()),
        &mut out,
    )
    .unwrap();
    let stdio = String::from_utf8(out).unwrap();
    let stdio = (!stdio.is_empty()).then(|| {
        let line = stdio
            .strip_suffix('\n')
            .expect("one newline-terminated reply");
        assert!(!line.contains('\n'), "more than one reply line: {stdio}");
        line.to_string()
    });
    let headers = [
        ("Host", addr.to_string()),
        ("Content-Type", "application/json".to_string()),
    ];
    let (code, body) = http(addr, "POST", "/mcp", &headers, frame).await;
    (stdio, code, body)
}

/// Assert both transports sent the same JSON reply within `max` bytes, and return it.
async fn bounded_reply(
    config: &McpServerConfig,
    addr: std::net::SocketAddr,
    frame: &str,
    max: usize,
) -> Value {
    let (stdio, code, body) = wire_replies(config, addr, frame).await;
    let stdio = stdio.expect("a reply over stdio");
    assert_eq!(code, 200);
    assert!(
        stdio.len() <= max,
        "stdio reply is {} bytes: {stdio}",
        stdio.len()
    );
    assert!(
        body.len() <= max,
        "HTTP body is {} bytes: {body}",
        body.len()
    );
    let value: Value = serde_json::from_str(&stdio).unwrap();
    assert_eq!(value, serde_json::from_str::<Value>(&body).unwrap());
    value
}

fn assert_oversize_error(reply: &Value, id: Value) {
    assert_eq!(
        reply,
        &json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32603, "message": "response exceeds max_response_bytes"}})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_budget_bounds_every_method_batch_and_id_over_stdio_and_http() {
    const MAX: usize = 1024;
    let fx = fixture();
    let mut config = fx.config();
    config.max_response_bytes = MAX;
    let server = McpHttpServer::bind(config.clone(), "127.0.0.1:0".parse().unwrap(), false)
        .await
        .unwrap();
    let addr = server.local_addr();
    let unbounded = fx.server();

    // (a) 16 tools/call errors: over budget unbounded, one compact id:null error bounded.
    let errors: Vec<Value> = (0..16)
        .map(|i| request(i, "tools/call", json!({"name": "no_such_tool"})))
        .collect();
    let batch = Value::Array(errors).to_string();
    let full = unbounded.handle_frame(batch.as_bytes()).unwrap();
    assert!(
        full.len() > MAX,
        "fixture batch must exceed the budget: {}",
        full.len()
    );
    let reply = bounded_reply(&config, addr, &batch, MAX).await;
    assert_oversize_error(&reply, Value::Null);

    // (b) tools/list: over budget unbounded, compact error keeping the caller's id bounded.
    let list = request(9, "tools/list", json!({})).to_string();
    assert!(unbounded.handle_frame(list.as_bytes()).unwrap().len() > MAX);
    let reply = bounded_reply(&config, addr, &list, MAX).await;
    assert_oversize_error(&reply, json!(9));

    // initialize and ping fit, and a batch that fits is the exact array.
    let init = request(1, "initialize", initialize_params()).to_string();
    let reply = bounded_reply(&config, addr, &init, MAX).await;
    assert_eq!(reply["result"]["protocolVersion"], "2024-11-05");
    let pings = json!([request(1, "ping", json!({})), request(2, "ping", json!({}))]).to_string();
    let (stdio, _, body) = wire_replies(&config, addr, &pings).await;
    let exact = r#"[{"jsonrpc":"2.0","id":1,"result":{}},{"jsonrpc":"2.0","id":2,"result":{}}]"#;
    assert_eq!(stdio.as_deref(), Some(exact));
    assert_eq!(body, exact);

    // A tools/call inside a batch is budgeted to the bytes still free in the array.
    let mut items = vec![request(
        1,
        "tools/call",
        json!({"name": "data_status", "arguments": {}}),
    )];
    items.extend((2..6).map(|i| request(i, "ping", json!({}))));
    let reply = bounded_reply(&config, addr, &Value::Array(items).to_string(), MAX).await;
    assert_eq!(reply.as_array().map(Vec::len), Some(5), "{reply}");

    // (c) notification-only single messages and batches stay silent on both transports.
    let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    for silent in [
        note.to_string(),
        json!([note, note, {"jsonrpc": "2.0", "method": "tools/call", "params": {"name": "data_status"}}])
            .to_string(),
    ] {
        let (stdio, code, body) = wire_replies(&config, addr, &silent).await;
        assert_eq!(stdio, None, "{silent}");
        assert_eq!((code, body.as_str()), (202, ""), "{silent}");
    }

    // Oversized single-request ids: the compact error keeps an id that still fits, and
    // falls back to id:null when the caller's id alone exhausts the budget.
    let fits_id = "i".repeat(900);
    let frame = json!({"jsonrpc": "2.0", "id": fits_id, "method": "tools/list"}).to_string();
    let reply = bounded_reply(&config, addr, &frame, MAX).await;
    assert_oversize_error(&reply, json!(fits_id));
    let huge_id = "h".repeat(MAX);
    for method in ["ping", "tools/list", "no/such/method"] {
        let frame = json!({"jsonrpc": "2.0", "id": huge_id, "method": method}).to_string();
        let reply = bounded_reply(&config, addr, &frame, MAX).await;
        assert_oversize_error(&reply, Value::Null);
    }

    server.shutdown().await.unwrap();
}

#[test]
fn mutating_tools_never_run_when_their_reply_could_be_undeliverable() {
    let fx = fixture();
    let root = fx.root.join("drafts");
    fs::create_dir(&root).unwrap();
    let mut config = fx.config();
    config.allow_scaffold_root = Some(root.clone());
    config.max_response_bytes = 1024;
    let s = McpServer::new(config).unwrap();
    let scaffold = |id: Value, name: &str| {
        json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": {"name": "data_scaffold_source", "arguments": {"name": name}}})
    };

    // Refused inside any batch, even alone, while the batch's other items still run.
    for batch in [
        json!([
            scaffold(json!(1), "batched_feed"),
            request(2, "ping", json!({}))
        ]),
        json!([scaffold(json!(1), "batched_feed")]),
    ] {
        let reply = s.handle_value(batch).unwrap();
        assert_eq!(reply[0]["id"], 1);
        assert_eq!(reply[0]["error"]["code"], -32600, "{reply}");
        assert!(
            reply[0]["error"]["message"]
                .as_str()
                .unwrap()
                .contains("single request")
        );
    }
    assert!(!root.join("batched_feed").exists());

    // A single request whose id leaves no room even for the compact error is refused.
    let reply = s
        .handle_value(scaffold(json!("z".repeat(1000)), "huge_id_feed"))
        .unwrap();
    assert_oversize_error(&reply, Value::Null);
    assert!(!root.join("huge_id_feed").exists());

    // A normal single request drafts and is delivered as a success: the full report is
    // over the 1 KiB frame, so a compact receipt replaces it instead of a tool error.
    let reply = s.handle_value(scaffold(json!(3), "single_feed")).unwrap();
    assert_eq!(reply["id"], 3);
    assert!(reply.get("error").is_none(), "{reply}");
    assert_eq!(reply["result"]["isError"], false, "{reply}");
    assert!(reply.to_string().len() <= 1024, "{reply}");
    let receipt: Value =
        serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(receipt["status"], "drafted", "{receipt}");
    assert_eq!(receipt["connector"], "single_feed");
    assert_eq!(receipt["template"], "rest");
    assert!(receipt["files_created"].as_u64().unwrap() >= 1, "{receipt}");
    assert!(root.join("single_feed/source.rest.json").is_file());
}

#[test]
fn scaffold_with_a_long_id_either_succeeds_or_writes_nothing() {
    let fx = fixture();
    let root = fx.root.join("drafts");
    fs::create_dir(&root).unwrap();
    let mut config = fx.config();
    config.allow_scaffold_root = Some(root.clone());
    config.max_response_bytes = 1024;
    let s = McpServer::new(config).unwrap();
    for template in ["rest", "dlt"] {
        let name = format!("long_id_{template}_feed");
        let id = json!("a".repeat(900));
        let reply = s
            .handle_value(json!({"jsonrpc": "2.0", "id": id, "method": "tools/call",
                "params": {"name": "data_scaffold_source",
                    "arguments": {"name": name, "template": template}}}))
            .unwrap();
        assert!(reply.to_string().len() <= 1024, "{reply}");
        let succeeded = reply.get("error").is_none() && reply["result"]["isError"] == false;
        if succeeded {
            assert!(root.join(&name).is_dir(), "{reply}");
        } else {
            assert!(
                !root.join(&name).exists(),
                "refused but wrote files: {reply}"
            );
            assert_eq!(fs::read_dir(&root).unwrap().count(), 0, "{reply}");
        }
    }
}
