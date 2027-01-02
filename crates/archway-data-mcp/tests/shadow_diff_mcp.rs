//! `data_shadow_diff`: the read-only `archway.shadow-diff/1` report over MCP, with both
//! databases confined inside the pinned manifest's `work_root`. All data is synthetic.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use archway_data_mcp::{McpServer, McpServerConfig};
use serde_json::{Value, json};

const PII: &str = "buyer@example.invalid";

struct Fx {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    server: McpServer,
}

fn snapshot(path: &Path, schema: &str, total: &str) {
    duckdb::Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            "CREATE SCHEMA {schema}; SET schema='{schema}';
             CREATE TABLE payments AS SELECT * FROM (VALUES
               ('{PII}', DATE '2026-03-04', 'USD', {total}::DECIMAL(18,4)),
               ('second@example.invalid', DATE '2026-03-04', 'EUR', 1.0000::DECIMAL(18,4))
             ) AS t(id, paid_at, currency, amount);
             CHECKPOINT;"
        ))
        .unwrap();
}

fn fixture() -> Fx {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let work = root.join("work");
    fs::create_dir_all(work.join("shadow")).unwrap();
    snapshot(&work.join("shadow/archway.duckdb"), "current", "14.9900");
    snapshot(&work.join("shadow/same.duckdb"), "legacy", "14.9900");
    snapshot(&work.join("shadow/off.duckdb"), "legacy", "14.9800");
    snapshot(&root.join("outside.duckdb"), "legacy", "14.9900");
    let doc = json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "example-store",
        "work_root": work,
        "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "connectors": [{
            "name": "shop", "kind": "rest_source", "provider": "shopify",
            "spec_path": "source.rest.json", "dataset_name": "src_shop",
            "database_filename": "shop_raw.duckdb", "schedule": {"interval_seconds": 3600}
        }],
    });
    let spec = json!({
        "schema": "archway.rest-source/1", "name": "shop", "base_url": "https://api.example.com",
        "streams": [{"name": "items", "path": "/items"}]
    });
    fs::write(root.join("source.rest.json"), spec.to_string()).unwrap();
    let manifest = root.join("manifest.json");
    fs::write(&manifest, doc.to_string()).unwrap();
    let mut config = McpServerConfig::new(&manifest);
    config.max_response_bytes = 262_144;
    Fx {
        _tmp: tmp,
        root,
        server: McpServer::new(config).unwrap(),
    }
}

fn call(server: &McpServer, args: Value) -> (Value, bool) {
    let response = server
        .handle_value(json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "data_shadow_diff", "arguments": args}}))
        .unwrap();
    let result = &response["result"];
    let text = result["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("{response}"));
    assert!(!text.contains(PII), "{text}");
    (
        serde_json::from_str(text).unwrap(),
        result["isError"].as_bool().unwrap(),
    )
}

fn args(reference: &str) -> Value {
    json!({
        "archway_db": "shadow/archway.duckdb",
        "reference_db": reference,
        "archway_schema": "current",
        "reference_schema": "legacy",
        "tables": [{"name": "payments", "primary_key": ["id"], "money_columns": ["amount"],
                    "date_column": "paid_at", "currency_column": "currency"}]
    })
}

/// Every file below `root` with its bytes.
fn tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                stack.push(path);
            } else {
                out.insert(path.clone(), fs::read(&path).unwrap_or_default());
            }
        }
    }
    out
}

#[test]
fn tools_list_advertises_a_closed_read_only_schema() {
    let fx = fixture();
    let response = fx
        .server
        .handle_value(json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}))
        .unwrap();
    let tools = response["result"]["tools"].as_array().unwrap();
    let tool = tools
        .iter()
        .find(|t| t["name"] == "data_shadow_diff")
        .unwrap();
    assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    assert_eq!(
        tool["inputSchema"]["required"],
        json!(["archway_db", "reference_db"])
    );
    assert!(!archway_data_mcp::tools::is_mutating("data_shadow_diff"));
}

#[test]
fn matching_snapshots_are_ready_to_cutover_and_mismatches_are_reported() {
    let fx = fixture();
    let before = tree(&fx.root);
    let (report, is_error) = call(&fx.server, args("shadow/same.duckdb"));
    assert!(!is_error, "{report}");
    assert_eq!(report["schema"], "archway.shadow-diff/1");
    assert_eq!(report["verdict"], "ready_to_cutover", "{report}");
    assert_eq!(report["tables"][0]["archway_rows"], 2);
    assert_eq!(report["certificate_sha256"].as_str().unwrap().len(), 64);

    // Absolute paths inside work_root are accepted too.
    let mut absolute = args(fx.root.join("work/shadow/off.duckdb").to_str().unwrap());
    absolute["sample_limit"] = json!(0);
    let (report, is_error) = call(&fx.server, absolute);
    assert!(!is_error, "{report}");
    assert_eq!(report["verdict"], "mismatch");
    let usd = report["tables"][0]["money_comparisons"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["currency"] == "USD")
        .unwrap()
        .clone();
    assert_eq!(usd["delta"], "0.0100");
    assert_eq!(usd["within_tolerance"], false);

    let mut tolerant = args("shadow/off.duckdb");
    tolerant["tolerance"] = json!("0.01");
    assert_eq!(call(&fx.server, tolerant).0["verdict"], "ready_to_cutover");

    assert_eq!(tree(&fx.root), before, "the tool wrote or changed a file");
}

const SIDES: [&str; 2] = ["archway_db", "reference_db"];

/// Valid arguments with `path` on `side` (the other side stays a valid database).
fn args_on(side: &str, path: &str) -> Value {
    let mut value = args("shadow/same.duckdb");
    value[side] = json!(path);
    value
}

#[test]
fn paths_outside_work_root_are_refused_on_both_sides() {
    let fx = fixture();
    let outside = fx.root.join("outside.duckdb");
    let before = tree(&fx.root);
    for side in SIDES {
        for path in [
            "../outside.duckdb",
            "shadow/../../outside.duckdb",
            outside.to_str().unwrap(),
            "/etc/passwd",
        ] {
            let (error, is_error) = call(&fx.server, args_on(side, path));
            assert!(is_error, "{side} {path}: {error}");
            assert_eq!(error["error"], "path_refused", "{side} {path}: {error}");
        }
    }
    assert_eq!(tree(&fx.root), before);
}

#[test]
fn final_and_intermediate_symlinks_are_refused_on_both_sides() {
    let fx = fixture();
    let outside = fx.root.join("outside.duckdb");
    symlink(&outside, fx.root.join("work/shadow/link.duckdb")).unwrap();
    symlink(fx.root.join("work/shadow"), fx.root.join("work/alias")).unwrap();
    let before = tree(&fx.root);
    for side in SIDES {
        for path in [
            "shadow/link.duckdb",
            "alias/same.duckdb",
            "alias/archway.duckdb",
        ] {
            let (error, is_error) = call(&fx.server, args_on(side, path));
            assert!(is_error, "{side} {path}: {error}");
            assert_eq!(error["error"], "symlink_refused", "{side} {path}: {error}");
        }
    }
    assert_eq!(tree(&fx.root), before);
}

#[test]
fn missing_databases_are_refused_on_both_sides() {
    let fx = fixture();
    fs::create_dir(fx.root.join("work/shadow/dir.duckdb")).unwrap();
    for side in SIDES {
        for path in [
            "shadow/absent.duckdb",
            "shadow/dir.duckdb",
            "nowhere/x.duckdb",
        ] {
            let (error, is_error) = call(&fx.server, args_on(side, path));
            assert!(is_error, "{side} {path}: {error}");
            assert_eq!(error["error"], "database_missing", "{side} {path}: {error}");
            assert!(!fx.root.join("work").join(path).is_file());
        }
    }
}

#[test]
fn active_wals_are_refused_on_both_sides() {
    let fx = fixture();
    for (side, database) in [
        ("archway_db", "shadow/archway.duckdb"),
        ("reference_db", "shadow/same.duckdb"),
    ] {
        let wal = fx.root.join("work").join(format!("{database}.wal"));
        fs::write(&wal, b"pending").unwrap();
        let (error, is_error) = call(&fx.server, args_on(side, database));
        assert!(is_error, "{side}: {error}");
        assert_eq!(error["error"], "active_wal", "{side}: {error}");
        assert_eq!(fs::read(&wal).unwrap(), b"pending");
        fs::remove_file(&wal).unwrap();
    }
    // Both databases clean again: the comparison runs.
    let (report, is_error) = call(&fx.server, args("shadow/same.duckdb"));
    assert!(!is_error, "{report}");
}

#[test]
fn unknown_arguments_and_missing_tables_are_refused() {
    let fx = fixture();
    let mut unknown = args("shadow/same.duckdb");
    unknown["out_md"] = json!("cert.md");
    let (error, _) = call(&fx.server, unknown);
    assert_eq!(error["error"], "invalid_arguments", "{error}");
    let (error, _) = call(
        &fx.server,
        json!({"archway_db": "shadow/archway.duckdb", "reference_db": "shadow/same.duckdb"}),
    );
    assert_eq!(error["error"], "invalid_arguments", "{error}");
}

fn preset_snapshot(path: &Path, schema: &str, order: &str, others: bool) {
    let others = if others {
        r#"CREATE TABLE order_line (id VARCHAR); CREATE TABLE refund (id VARCHAR);
           CREATE TABLE customer (id VARCHAR); CREATE TABLE product (id VARCHAR);
           CREATE TABLE "transaction" (id VARCHAR);"#
    } else {
        ""
    };
    duckdb::Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            r#"CREATE SCHEMA {schema}; SET schema='{schema}';
               CREATE TABLE "order" AS SELECT 1 AS id{order}; {others} CHECKPOINT;"#
        ))
        .unwrap();
}

fn preset_args(archway: &str, reference: &str) -> Value {
    json!({"archway_db": archway, "reference_db": reference, "preset": "shopify_fivetran"})
}

#[test]
fn preset_coverage_gates_the_cutover_verdict() {
    let fx = fixture();
    let dir = fx.root.join("work/shadow");
    preset_snapshot(
        &dir.join("full_a.duckdb"),
        "shopify_fivetran",
        ", 5.00 AS total_price",
        true,
    );
    preset_snapshot(
        &dir.join("full_r.duckdb"),
        "shopify",
        ", 5.00 AS total_price",
        true,
    );
    preset_snapshot(
        &dir.join("taxed_r.duckdb"),
        "shopify",
        ", 5.00 AS total_price, 1.00 AS total_tax",
        true,
    );
    preset_snapshot(&dir.join("order_a.duckdb"), "shopify_fivetran", "", false);
    preset_snapshot(&dir.join("order_r.duckdb"), "shopify", "", false);
    let before = tree(&fx.root);

    // The full matching preset is the only ready_to_cutover.
    let (report, is_error) = call(
        &fx.server,
        preset_args("shadow/full_a.duckdb", "shadow/full_r.duckdb"),
    );
    assert!(!is_error, "{report}");
    assert_eq!(report["verdict"], "ready_to_cutover");
    assert_eq!(report["coverage"]["mode"], "full_preset");
    assert_eq!(report["coverage"]["complete"], true);
    assert_eq!(report["coverage"]["one_sided_money_columns"], json!([]));

    // A money column on one side only is incomplete.
    let (report, _) = call(
        &fx.server,
        preset_args("shadow/full_a.duckdb", "shadow/taxed_r.duckdb"),
    );
    assert_eq!(report["verdict"], "incomplete");
    assert_eq!(
        report["coverage"]["one_sided_money_columns"],
        json!([{"table": "order", "column": "total_tax", "present_on": "reference_only"}])
    );

    // Missing preset tables are incomplete unless partial results are allowed.
    let mut partial = preset_args("shadow/order_a.duckdb", "shadow/order_r.duckdb");
    let (report, _) = call(&fx.server, partial.clone());
    assert_eq!(report["verdict"], "incomplete");
    assert_eq!(
        report["coverage"]["omitted_tables"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    partial["allow_partial"] = json!(true);
    let (report, _) = call(&fx.server, partial.clone());
    assert_eq!(report["verdict"], "ready_to_cutover_partial");
    partial["allow_partial"] = json!("yes");
    let (error, is_error) = call(&fx.server, partial);
    assert!(is_error);
    assert_eq!(error["error"], "invalid_arguments");

    // A custom subset says so.
    let (report, _) = call(&fx.server, args("shadow/same.duckdb"));
    assert_eq!(report["coverage"]["mode"], "custom_tables");
    assert_eq!(report["coverage"]["complete"], true);
    assert_eq!(tree(&fx.root), before, "the tool wrote or changed a file");
}

#[test]
fn an_explicit_one_sided_money_column_goes_through_the_coverage_policy() {
    let fx = fixture();
    duckdb::Connection::open(fx.root.join("work/shadow/extra.duckdb"))
        .unwrap()
        .execute_batch(&format!(
            "CREATE SCHEMA legacy; SET schema='legacy';
             CREATE TABLE payments AS SELECT * FROM (VALUES
               ('{PII}', DATE '2026-03-04', 'USD', 14.9900::DECIMAL(18,4), 1.00::DECIMAL(18,2)),
               ('second@example.invalid', DATE '2026-03-04', 'EUR', 1.0000::DECIMAL(18,4), 0.00::DECIMAL(18,2))
             ) AS t(id, paid_at, currency, amount, fee);
             CHECKPOINT;"
        ))
        .unwrap();
    let before = tree(&fx.root);
    let mut request = args("shadow/extra.duckdb");
    request["tables"][0]["money_columns"] = json!(["amount", "fee"]);
    let (report, is_error) = call(&fx.server, request.clone());
    assert!(!is_error, "{report}");
    assert_eq!(report["schema"], "archway.shadow-diff/1");
    assert_eq!(report["verdict"], "incomplete", "{report}");
    assert_eq!(report["coverage"]["complete"], false);
    assert_eq!(
        report["coverage"]["one_sided_money_columns"],
        json!([{"table": "payments", "column": "fee", "present_on": "reference_only"}])
    );
    assert_eq!(report["tables"][0]["status"], "match");
    assert_eq!(report["tables"][0]["money_columns"], json!(["amount"]));

    request["allow_partial"] = json!(true);
    let (report, is_error) = call(&fx.server, request.clone());
    assert!(!is_error, "{report}");
    assert_eq!(report["verdict"], "ready_to_cutover_partial", "{report}");

    // A money column on neither side is still refused as invalid input.
    request["tables"][0]["money_columns"] = json!(["amount", "no_such_amount"]);
    let (_, is_error) = call(&fx.server, request);
    assert!(is_error);
    assert_eq!(tree(&fx.root), before, "the tool wrote or changed a file");
}
