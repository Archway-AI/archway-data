//! Agent surface v2: raw and `*_fivetran` read-only queries, the schema / doctor / packs /
//! reconcile tools, templated scaffolding and MCP resources. All data is synthetic.

use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use archway_data_ledger::SyncLedger;
use archway_data_mcp::{McpServer, McpServerConfig};
use serde_json::{Value, json};

const SECRET: &str = "sk_test_SYNTHETIC_v2_secret_value_0123456789";

struct Fx {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    manifest: PathBuf,
}

impl Fx {
    fn raw(&self, file: &str) -> PathBuf {
        self.root.join("work/duckdb").join(file)
    }

    fn config(&self) -> McpServerConfig {
        let mut c = McpServerConfig::new(&self.manifest);
        c.secret_values = vec![SECRET.to_string()];
        c
    }

    fn server(&self) -> McpServer {
        McpServer::new(self.config()).unwrap()
    }

    fn scaffold_server(&self) -> (McpServer, PathBuf) {
        let root = self.root.join("drafts");
        fs::create_dir_all(&root).unwrap();
        let mut c = self.config();
        c.allow_scaffold_root = Some(root.clone());
        (McpServer::new(c).unwrap(), root)
    }
}

fn make_exe(path: &Path) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn rest_spec(name: &str) -> Value {
    json!({
        "schema": "archway.rest-source/1", "name": name, "base_url": "https://api.example.com",
        "auth": {"type": "bearer", "env": format!("{}_KEY", name.to_uppercase())},
        "streams": [{"name": "items", "path": "/items"}]
    })
}

fn rest_connector(name: &str, provider: &str, spec_path: &str) -> Value {
    json!({
        "name": name, "kind": "rest_source", "provider": provider, "spec_path": spec_path,
        "dataset_name": format!("src_{name}"), "database_filename": format!("{name}_raw.duckdb"),
        "schedule": {"interval_seconds": 3600}
    })
}

fn fixture() -> Fx {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let python = root.join("opt/python");
    make_exe(&python);
    fs::create_dir_all(root.join("dbt")).unwrap();
    fs::create_dir_all(root.join("sources/sales")).unwrap();
    fs::create_dir_all(root.join("sources/billing")).unwrap();
    fs::write(
        root.join("sources/sales/source.rest.json"),
        rest_spec("sales").to_string(),
    )
    .unwrap();
    fs::write(
        root.join("sources/billing/source.rest.json"),
        rest_spec("billing").to_string(),
    )
    .unwrap();
    fs::write(
        root.join("sources/sales/erd-audit.json"),
        json!({"provider": "sales", "entities": [{"table_name": "items", "note": format!("token {SECRET}")}]})
            .to_string(),
    )
    .unwrap();
    let doc = json!({
        "schema": "archway.sync-manifest/2",
        "merchant_id": "example-store",
        "work_root": root.join("work"),
        "state_root": root.join("state"),
        "receipt_dir": root.join("receipts"),
        "dbt_packages_repo": root.join("dbt"),
        "dbt_python": python,
        "default_venv_python": python,
        "connectors": [
            rest_connector("sales", "sales", "sources/sales/source.rest.json"),
            rest_connector("billing", "stripe", "sources/billing/source.rest.json"),
            {
                "name": "shop", "provider": "dlt_source", "kind": "dlt_source",
                "source": {"entrypoint": {"mode": "module", "module": "example.feed"}, "args_template": [], "readonly_asserted": true},
                "consumer_id": "example-store", "account_id": "acct_shop", "pipeline_name": "shop",
                "dataset_name": "src_shop", "database_filename": "shop_raw.duckdb",
                "schedule": {"interval_seconds": 900}, "incremental": {"lookback_days": 1},
                "transform": {"dbt_package": "example", "analytics_database_filename": "shop_analytics.duckdb"}
            }
        ],
        "reconcile": {"enabled": true, "reference_kind": "duckdb", "checks": [{
            "name": "items_total", "connector": "sales", "kind": "money_parity",
            "duckdb_sql": "SELECT sum(amount) FROM src_sales.items", "reference_sql": "SELECT 6.00"
        }]},
    });
    let manifest = root.join("manifest.json");
    fs::write(&manifest, serde_json::to_vec_pretty(&doc).unwrap()).unwrap();

    let raw = root.join("work/duckdb");
    fs::create_dir_all(&raw).unwrap();
    {
        let con = duckdb::Connection::open(raw.join("sales_raw.duckdb")).unwrap();
        con.execute_batch(&format!(
            "CREATE SCHEMA src_sales; \
             CREATE TABLE src_sales.items AS SELECT i::INTEGER AS id, (i * 1.00)::DECIMAL(12,2) AS amount, \
               CASE WHEN i = 1 THEN 'leak {SECRET}' ELSE 'ok' END AS note FROM range(1, 4) t(i); \
             CREATE SCHEMA sales_fivetran; \
             CREATE VIEW sales_fivetran.items AS SELECT id AS item_id, amount FROM src_sales.items; \
             CREATE VIEW sales_fivetran.\"odd\"\"name\" AS SELECT 1 AS x; \
             CHECKPOINT;"
        ))
        .unwrap();
    }
    {
        let con = duckdb::Connection::open(raw.join("shop_raw.duckdb")).unwrap();
        con.execute_batch(
            "CREATE SCHEMA src_shop; CREATE TABLE src_shop.orders AS SELECT 1 AS id; CHECKPOINT;",
        )
        .unwrap();
    }
    SyncLedger::open(root.join("state")).unwrap();
    fs::create_dir_all(root.join("receipts")).unwrap();
    Fx {
        _tmp: tmp,
        root,
        manifest,
    }
}

fn request(id: u64, method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

fn call(server: &McpServer, name: &str, args: Value) -> (Value, bool) {
    let response = server
        .handle_value(request(
            1,
            "tools/call",
            json!({"name": name, "arguments": args}),
        ))
        .unwrap();
    let result = &response["result"];
    let text = result["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("{response}"));
    (
        serde_json::from_str(text).unwrap(),
        result["isError"].as_bool().unwrap(),
    )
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

fn query(server: &McpServer, target: &str, sql: &str) -> (Value, bool) {
    call(
        server,
        "data_query_analytics",
        json!({"target": target, "sql": sql}),
    )
}

fn raw_item_count(fx: &Fx) -> i64 {
    let con = duckdb::Connection::open(fx.raw("sales_raw.duckdb")).unwrap();
    con.query_row("SELECT count(*) FROM src_sales.items", [], |r| r.get(0))
        .unwrap()
}

// ---------------------------------------------------------------- raw / fivetran queries

#[test]
fn native_connectors_query_raw_tables_and_fivetran_views_read_only() {
    let fx = fixture();
    let s = fx.server();
    let (v, err) = query(&s, "sales", "SELECT count(*) AS n FROM src_sales.items");
    assert!(!err, "{v}");
    assert_eq!(v["database"], "raw");
    assert_eq!(v["rows"], json!([[3]]));

    let (v, err) = query(
        &s,
        "sales",
        "SELECT item_id, amount FROM sales_fivetran.items ORDER BY item_id",
    );
    assert!(!err, "{v}");
    assert_eq!(v["columns"], json!(["item_id", "amount"]));
    assert_eq!(v["rows"][2], json!([3, "3.00"]));

    let (v, err) = query(
        &s,
        "raw:sales",
        "SELECT note FROM src_sales.items WHERE id = 1",
    );
    assert!(!err, "{v}");
    assert_eq!(v["database"], "raw");
    let text = v.to_string();
    assert!(!text.contains(SECRET), "{text}");
    assert!(text.contains("leak"));

    for target in [
        "raw:",
        "raw:nope",
        "raw:../sales",
        "nope",
        "raw:/etc/passwd",
    ] {
        let (v, err) = query(&s, target, "SELECT 1");
        assert!(err);
        assert_eq!(v["error"], "unknown_target", "{target}: {v}");
    }
}

#[test]
fn write_sql_is_refused_before_the_raw_database_is_opened() {
    let fx = fixture();
    let s = fx.server();
    for sql in [
        "DROP TABLE src_sales.items",
        "DELETE FROM src_sales.items",
        "INSERT INTO src_sales.items VALUES (9, 9.00, 'x')",
        "UPDATE src_sales.items SET amount = 0",
        "CREATE TABLE src_sales.x AS SELECT 1",
        "CREATE OR REPLACE VIEW sales_fivetran.items AS SELECT 1",
        "COPY src_sales.items TO '/tmp/archway-leak.csv'",
        "ATTACH '/tmp/other.duckdb' AS o",
        "SELECT * FROM read_csv('/etc/passwd')",
        "SELECT 1; DROP TABLE src_sales.items",
        "PRAGMA enable_external_access",
        "SET enable_external_access = true",
    ] {
        for target in ["sales", "raw:sales"] {
            let (v, err) = query(&s, target, sql);
            assert!(err, "{sql}");
            assert_eq!(v["error"], "sql_rejected", "{sql}: {v}");
        }
    }
    assert_eq!(raw_item_count(&fx), 3);
}

#[test]
fn transform_connectors_prefer_analytics_and_fall_back_to_raw() {
    let fx = fixture();
    let s = fx.server();
    let (v, err) = query(&s, "shop", "SELECT count(*) FROM src_shop.orders");
    assert!(!err, "{v}");
    assert_eq!(v["database"], "raw");

    let analytics = fx.root.join("work/analytics");
    fs::create_dir_all(&analytics).unwrap();
    {
        let con = duckdb::Connection::open(analytics.join("shop_analytics.duckdb")).unwrap();
        con.execute_batch("CREATE TABLE fct_orders AS SELECT 7 AS n; CHECKPOINT;")
            .unwrap();
    }
    let (v, err) = query(&s, "shop", "SELECT n FROM fct_orders");
    assert!(!err, "{v}");
    assert_eq!(v["database"], "analytics");
    assert_eq!(v["rows"], json!([[7]]));
    // The raw database stays reachable explicitly.
    let (v, err) = query(&s, "raw:shop", "SELECT count(*) FROM src_shop.orders");
    assert!(!err, "{v}");
    assert_eq!(v["database"], "raw");
}

#[test]
fn raw_targets_refuse_symlinks() {
    let fx = fixture();
    let s = fx.server();
    let db = fx.raw("sales_raw.duckdb");
    let elsewhere = fx.root.join("elsewhere.duckdb");
    fs::rename(&db, &elsewhere).unwrap();
    symlink(&elsewhere, &db).unwrap();
    for target in ["sales", "raw:sales"] {
        let (v, err) = query(&s, target, "SELECT 1");
        assert!(err);
        assert_eq!(v["error"], "symlink_refused", "{v}");
        let v = call_err(&s, "data_describe_schema", json!({"target": target}));
        assert_eq!(v["error"], "symlink_refused", "{v}");
    }
}

// ---------------------------------------------------------------- data_describe_schema

#[test]
fn describe_schema_lists_tables_fivetran_views_columns_and_counts() {
    let fx = fixture();
    let s = fx.server();
    let v = call_ok(&s, "data_describe_schema", json!({"target": "sales"}));
    assert_eq!(v["database"], "raw");
    assert_eq!(v["schemas"], json!(["sales_fivetran", "src_sales"]));
    assert_eq!(v["compat_view_schemas"], json!(["sales_fivetran"]));
    assert_eq!(v["table_count"], 1);
    assert_eq!(v["view_count"], 2);
    assert_eq!(v["truncated"], false);
    assert_eq!(v["row_counts_complete"], true);
    let find = |schema: &str, name: &str| {
        v["relations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["schema"] == schema && r["name"] == name)
            .unwrap_or_else(|| panic!("{schema}.{name} missing: {v}"))
            .clone()
    };
    let table = find("src_sales", "items");
    assert_eq!(table["type"], "table");
    assert_eq!(table["compat_view"], false);
    assert_eq!(table["row_count"], 3);
    assert_eq!(
        table["columns"],
        json!([
            {"name": "id", "type": "INTEGER"},
            {"name": "amount", "type": "DECIMAL(12,2)"},
            {"name": "note", "type": "VARCHAR"}
        ])
    );
    let view = find("sales_fivetran", "items");
    assert_eq!(view["type"], "view");
    assert_eq!(view["compat_view"], true);
    assert_eq!(view["row_count"], 3);
    // Catalog identifiers are quoted, never spliced.
    assert_eq!(find("sales_fivetran", "odd\"name")["row_count"], 1);

    let v = call_ok(&s, "data_describe_schema", json!({"target": "raw:shop"}));
    assert_eq!(v["relations"][0]["name"], "orders");

    for (args, code) in [
        (json!({}), "invalid_arguments"),
        (
            json!({"target": "sales", "sql": "DROP TABLE x"}),
            "invalid_arguments",
        ),
        (json!({"target": "/etc/passwd"}), "unknown_target"),
        (json!({"target": "store_snapshot"}), "database_missing"),
    ] {
        assert_eq!(call_err(&s, "data_describe_schema", args)["error"], code);
    }
    assert_eq!(raw_item_count(&fx), 3);
}

#[test]
fn describe_schema_trims_relations_to_the_frame_budget() {
    let fx = fixture();
    {
        let con = duckdb::Connection::open(fx.raw("sales_raw.duckdb")).unwrap();
        let mut sql = String::from("CREATE SCHEMA wide;");
        for i in 0..80 {
            sql.push_str(&format!(
                "CREATE TABLE wide.t{i:03} (id INTEGER, label VARCHAR, amount DECIMAL(12,2));"
            ));
        }
        sql.push_str("CHECKPOINT;");
        con.execute_batch(&sql).unwrap();
    }
    let mut config = fx.config();
    config.max_response_bytes = 4096;
    let s = McpServer::new(config).unwrap();
    let raw = s
        .handle_frame(
            request(
                5,
                "tools/call",
                json!({"name": "data_describe_schema", "arguments": {"target": "sales"}}),
            )
            .to_string()
            .as_bytes(),
        )
        .unwrap();
    assert!(raw.len() <= 4096, "{}", raw.len());
    let response: Value = serde_json::from_str(&raw).unwrap();
    let v: Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(v["truncated"], true, "{v}");
    assert_eq!(v["table_count"], 81);
    let listed = v["relations_listed"].as_u64().unwrap();
    assert!(listed > 0 && listed < 83, "{listed}");
    assert_eq!(v["relations"].as_array().unwrap().len() as u64, listed);
}

// ---------------------------------------------------------------- doctor / packs / reconcile

#[test]
fn doctor_returns_the_scrubbed_doctor_document() {
    let fx = fixture();
    let v = call_ok(&fx.server(), "data_doctor", json!({}));
    assert_eq!(v["schema"], "archway.doctor/1");
    assert!(!v["checks"].as_array().unwrap().is_empty());
    assert!(["ok", "warn", "fail"].contains(&v["status"].as_str().unwrap()));
    assert!(!v.to_string().contains(SECRET));
    assert_eq!(
        call_err(&fx.server(), "data_doctor", json!({"manifest": "/etc/x"}))["error"],
        "invalid_arguments"
    );
}

#[test]
fn list_packs_reports_builtin_packs_bundles_and_compat_views() {
    let fx = fixture();
    let s = fx.server();
    let v = call_ok(&s, "data_list_packs", json!({}));
    let packs = v["packs"].as_array().unwrap();
    assert_eq!(packs.len(), 31);
    assert_eq!(v["pack_count"].as_u64().unwrap() as usize, packs.len());
    let mut names: Vec<&str> = packs.iter().map(|p| p["name"].as_str().unwrap()).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), packs.len());
    let pack = |name: &str| packs.iter().find(|p| p["name"] == name).unwrap();
    for (name, certification) in [
        ("shopify", "upstream_dbt_ci"),
        ("stripe", "upstream_dbt_ci"),
        ("klaviyo", "upstream_dbt_ci"),
        ("meta_ads", "offline_typed"),
        ("hubspot", "offline_raw"),
        ("gorgias", "preview"),
        ("shipbob", "preview"),
        ("loop_returns", "preview"),
        ("google_search_console", "preview"),
        ("postscript", "preview"),
    ] {
        assert_eq!(pack(name)["certification"], certification, "{name}");
    }
    let stripe = pack("stripe");
    assert_eq!(stripe["erd_generated"], true);
    assert_eq!(stripe["compat_views"], true);
    assert_eq!(stripe["compat_view_schema"], "stripe_fivetran");
    assert!(stripe["stream_count"].as_u64().unwrap() >= 10);
    assert!(
        stripe["bundles"]
            .as_array()
            .unwrap()
            .contains(&json!("shopify-growth"))
    );
    let hubspot = pack("hubspot");
    assert_eq!(hubspot["erd_generated"], false);
    assert_eq!(hubspot["secret_env_names"], json!(["HUBSPOT_ACCESS_TOKEN"]));
    let bundles: Vec<&str> = v["bundles"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["name"].as_str().unwrap())
        .collect();
    assert!(bundles.contains(&"shopify-growth") && bundles.contains(&"shopify-subs"));

    let subs = call_ok(&s, "data_list_packs", json!({"bundle": "shopify-subs"}));
    let subs_names: Vec<&str> = subs["packs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    assert!(subs_names.contains(&"recharge") && subs_names.contains(&"shopify"));
    assert!(!subs_names.contains(&"hubspot"));
    assert_eq!(
        call_err(&s, "data_list_packs", json!({"bundle": "nope"}))["error"],
        "unknown_bundle"
    );
}

/// One filesystem entry: relative path, kind, mode, size, mtime and full contents.
type FileSnapshot = (PathBuf, &'static str, u32, u64, Option<SystemTime>, Vec<u8>);

/// Every entry under `dirs` (recursive, symlinks not followed), sorted by path.
fn snapshot_tree(base: &Path, dirs: &[&str]) -> Vec<FileSnapshot> {
    fn walk(base: &Path, dir: &Path, out: &mut Vec<FileSnapshot>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let meta = fs::symlink_metadata(&path).unwrap();
            let rel = path.strip_prefix(base).unwrap().to_path_buf();
            let mode = meta.permissions().mode();
            let mtime = meta.modified().ok();
            if meta.is_dir() {
                out.push((rel, "dir", mode, 0, None, Vec::new()));
                walk(base, &path, out);
            } else if meta.file_type().is_symlink() {
                let target = fs::read_link(&path).unwrap();
                let bytes = target.as_os_str().as_encoded_bytes().to_vec();
                out.push((rel, "symlink", mode, meta.len(), mtime, bytes));
            } else {
                let bytes = fs::read(&path).unwrap();
                out.push((rel, "file", mode, meta.len(), mtime, bytes));
            }
        }
    }
    let mut out = Vec::new();
    for dir in dirs {
        walk(base, &base.join(dir), &mut out);
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

#[test]
fn reconcile_runs_live_checks_without_writing_the_ledger() {
    let fx = fixture();
    let s = fx.server();
    let ledger_file = fx
        .root
        .join("state")
        .join(archway_data_ledger::LEDGER_FILENAME);
    let before = fs::read(&ledger_file).unwrap();
    // work/ includes the raw DuckDB directory (work/duckdb), asserted just below.
    let watched = ["work", "state", "receipts"];
    let tree_before = snapshot_tree(&fx.root, &watched);
    assert!(
        tree_before
            .iter()
            .any(|e| e.0.ends_with("sales_raw.duckdb") && e.1 == "file")
    );
    let v = call_ok(&s, "data_reconcile", json!({}));
    assert_eq!(v["ledger_written"], false);
    assert_eq!(v["receipt"]["schema"], "archway.reconcile-receipt/1");
    assert_eq!(v["receipt"]["status"], "ok", "{v}");
    assert_eq!(v["receipt"]["checks"][0]["name"], "items_total");

    let v = call_ok(&s, "data_reconcile", json!({"connector": "sales"}));
    assert_eq!(v["receipt"]["status"], "ok");
    // Strict mode: local checks are internally consistent, never financially verified.
    let v = call_ok(&s, "data_reconcile", json!({"strict": true}));
    assert_eq!(v["strict"], true);
    assert_eq!(v["ledger_written"], false);
    assert_eq!(v["receipt"]["status"], "unverified", "{v}");
    assert_eq!(v["receipt"]["reason"], "financial_verification_required");
    assert_eq!(v["receipt"]["verification_level"], "internally_consistent");
    assert_eq!(
        v["receipt"]["financial_certification_gaps"],
        json!([
            "missing_period_currency_parity",
            "missing_identity_coverage_parity",
            "missing_reference_provenance"
        ])
    );
    let v = call_ok(
        &s,
        "data_reconcile",
        json!({"connector": "billing", "strict": true}),
    );
    assert_eq!(v["receipt"]["status"], "unverified");
    assert_eq!(
        call_err(&s, "data_reconcile", json!({"strict": "yes"}))["error"],
        "invalid_arguments"
    );
    let v = call_ok(&s, "data_reconcile", json!({"connector": "billing"}));
    assert_eq!(v["receipt"]["status"], "skipped");
    assert_eq!(v["receipt"]["reason"], "no_checks_for_connector");
    assert_eq!(
        call_err(&s, "data_reconcile", json!({"connector": "nope"}))["error"],
        "unknown_connector"
    );

    // Zero mutations: no file added, removed, resized, re-timed, re-moded or rewritten.
    let tree_after = snapshot_tree(&fx.root, &watched);
    let names = |t: &[FileSnapshot]| t.iter().map(|e| e.0.clone()).collect::<Vec<_>>();
    assert_eq!(names(&tree_after), names(&tree_before));
    for (a, b) in tree_before.iter().zip(&tree_after) {
        assert!(a == b, "{} changed during data_reconcile", a.0.display());
    }

    let ledger = SyncLedger::open_read_only(fx.root.join("state")).unwrap();
    assert!(
        ledger
            .get_connector_state("sales")
            .unwrap()
            .is_none_or(|s| s.last_parity_status.is_none())
    );
    drop(ledger);
    assert_eq!(fs::read(&ledger_file).unwrap(), before);
    assert_eq!(fs::read_dir(fx.root.join("receipts")).unwrap().count(), 0);
    assert_eq!(raw_item_count(&fx), 3);
}

// ---------------------------------------------------------------- data_scaffold_source

#[test]
fn scaffold_defaults_to_native_rest_and_accepts_packs_and_dlt() {
    let fx = fixture();
    let (s, root) = fx.scaffold_server();
    let v = call_ok(&s, "data_scaffold_source", json!({"name": "acme_feed"}));
    assert_eq!(v["template"], "rest");
    assert_eq!(v["dir"], "acme_feed");
    assert_eq!(v["required_env"], json!(["ACME_FEED_ACCESS_TOKEN"]));
    for f in [
        "source.rest.json",
        "manifest-snippet.json",
        "README.md",
        "fixtures/page1.json",
    ] {
        assert!(root.join("acme_feed").join(f).is_file(), "{f}");
    }
    assert!(!root.join("acme_feed/source.py").exists());
    let spec: Value =
        serde_json::from_slice(&fs::read(root.join("acme_feed/source.rest.json")).unwrap())
            .unwrap();
    assert_eq!(spec["name"], "acme_feed");
    assert_eq!(
        fs::metadata(root.join("acme_feed/source.rest.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        call_err(&s, "data_scaffold_source", json!({"name": "acme_feed"}))["error"],
        "scaffold_refused"
    );
    call_ok(
        &s,
        "data_scaffold_source",
        json!({"name": "acme_feed", "force": true}),
    );

    let v = call_ok(
        &s,
        "data_scaffold_source",
        json!({"name": "my_shop", "template": "shopify"}),
    );
    assert_eq!(v["template"], "shopify");
    assert!(root.join("my_shop/erd-audit.json").is_file());
    let spec: Value =
        serde_json::from_slice(&fs::read(root.join("my_shop/source.rest.json")).unwrap()).unwrap();
    assert_eq!(spec["name"], "my_shop");

    let v = call_ok(
        &s,
        "data_scaffold_source",
        json!({"name": "legacy_feed", "template": "dlt"}),
    );
    assert_eq!(v["template"], "dlt");
    assert!(root.join("legacy_feed/source.py").is_file());

    for template in ["nope", "../rest", "/etc", "REST", ""] {
        assert_eq!(
            call_err(
                &s,
                "data_scaffold_source",
                json!({"name": "other_feed", "template": template})
            )["error"],
            "invalid_arguments",
            "{template:?}"
        );
    }
    assert!(!root.join("other_feed").exists());
}

#[test]
fn scaffold_templates_stay_confined_and_single_request() {
    let fx = fixture();
    let (s, root) = fx.scaffold_server();
    let outside = fx.root.join("outside");
    fs::create_dir(&outside).unwrap();
    symlink(&outside, root.join("evil_feed")).unwrap();
    for template in ["rest", "stripe", "dlt"] {
        assert_eq!(
            call_err(
                &s,
                "data_scaffold_source",
                json!({"name": "evil_feed", "template": template, "force": true})
            )["error"],
            "symlink_refused"
        );
    }
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);
    for name in ["../escape", "/etc/x", "Bad"] {
        assert_eq!(
            call_err(
                &s,
                "data_scaffold_source",
                json!({"name": name, "template": "rest"})
            )["error"],
            "invalid_arguments"
        );
    }
    let reply = s
        .handle_value(json!([{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": "data_scaffold_source", "arguments": {"name": "batched_feed", "template": "rest"}}}]))
        .unwrap();
    assert_eq!(reply[0]["error"]["code"], -32600, "{reply}");
    assert!(!root.join("batched_feed").exists());

    let mut config = fx.config();
    let linked = fx.root.join("linked-drafts");
    symlink(&root, &linked).unwrap();
    config.allow_scaffold_root = Some(linked);
    let s = McpServer::new(config).unwrap();
    assert_eq!(
        call_err(&s, "data_scaffold_source", json!({"name": "x_feed"}))["error"],
        "scaffold_root_unsafe"
    );
}

// ---------------------------------------------------------------- resources

fn resource_text(server: &McpServer, uri: &str) -> Value {
    let reply = server
        .handle_value(request(3, "resources/read", json!({"uri": uri})))
        .unwrap();
    let content = &reply["result"]["contents"][0];
    assert_eq!(content["uri"], uri, "{reply}");
    assert_eq!(content["mimeType"], "application/json");
    serde_json::from_str(content["text"].as_str().unwrap()).unwrap()
}

fn resource_error(server: &McpServer, params: Value) -> Value {
    let reply = server
        .handle_value(request(4, "resources/read", params))
        .unwrap();
    assert!(reply.get("result").is_none(), "{reply}");
    reply["error"].clone()
}

#[test]
fn resources_list_and_read_schema_erd_audit_and_freshness() {
    let fx = fixture();
    let s = fx.server();
    let list = s
        .handle_value(request(1, "resources/list", json!({})))
        .unwrap();
    let uris: Vec<&str> = list["result"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["uri"].as_str().unwrap())
        .collect();
    assert_eq!(
        uris,
        [
            "archway://schema/store_snapshot",
            "archway://schema/sales",
            "archway://schema/billing",
            "archway://schema/shop",
            "archway://erd-audit/sales",
            "archway://erd-audit/billing",
            "archway://freshness",
        ]
    );
    let templates = s
        .handle_value(request(2, "resources/templates/list", json!({})))
        .unwrap();
    assert_eq!(
        templates["result"]["resourceTemplates"][0]["uriTemplate"],
        "archway://schema/{target}"
    );

    let schema = resource_text(&s, "archway://schema/sales");
    assert_eq!(schema["compat_view_schemas"], json!(["sales_fivetran"]));
    assert_eq!(schema["view_count"], 2);
    let raw = resource_text(&s, "archway://schema/raw:shop");
    assert_eq!(raw["relations"][0]["name"], "orders");

    let erd = resource_text(&s, "archway://erd-audit/sales");
    assert_eq!(erd["source"], "file");
    assert_eq!(erd["audit"]["entities"][0]["table_name"], "items");
    assert!(!erd.to_string().contains(SECRET));
    let generated = resource_text(&s, "archway://erd-audit/billing");
    assert!(
        generated["source"]
            .as_str()
            .unwrap()
            .starts_with("generated_blueprint"),
        "{generated}"
    );
    assert_eq!(generated["provider"], "stripe");

    let fresh = resource_text(&s, "archway://freshness");
    assert_eq!(fresh["schema"], "archway.sync-health/1");
}

#[test]
fn erd_audit_resources_are_listed_only_when_readable() {
    let fx = fixture();
    let s = fx.server();
    let erd_uris = |s: &McpServer| -> Vec<String> {
        let list = s
            .handle_value(request(1, "resources/list", json!({})))
            .unwrap();
        list["result"]["resources"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r["uri"].as_str())
            .filter(|u| u.starts_with("archway://erd-audit/"))
            .map(str::to_string)
            .collect()
    };
    // `sales` has a spec file but no built-in blueprint for its provider: once its
    // erd-audit.json is gone it must not be advertised. `billing` keeps its blueprint.
    fs::remove_file(fx.root.join("sources/sales/erd-audit.json")).unwrap();
    assert_eq!(erd_uris(&s), ["archway://erd-audit/billing"]);
    assert!(
        [-32002, -32603].contains(
            &resource_error(&s, json!({"uri": "archway://erd-audit/sales"}))["code"]
                .as_i64()
                .unwrap()
        )
    );
    // A directory named erd-audit.json is not a readable audit either.
    fs::create_dir(fx.root.join("sources/sales/erd-audit.json")).unwrap();
    assert_eq!(erd_uris(&s), ["archway://erd-audit/billing"]);
}

#[test]
fn erd_audit_list_and_read_agree_when_a_blueprint_connector_has_a_bad_audit_path() {
    let fx = fixture();
    let s = fx.server();
    let listed = |s: &McpServer| -> bool {
        let list = s
            .handle_value(request(1, "resources/list", json!({})))
            .unwrap();
        list["result"]["resources"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["uri"] == "archway://erd-audit/billing")
    };
    let readable = |s: &McpServer| -> bool {
        let reply = s
            .handle_value(request(
                2,
                "resources/read",
                json!({"uri": "archway://erd-audit/billing"}),
            ))
            .unwrap();
        reply.get("result").is_some()
    };
    // `billing` (provider stripe) has a built-in blueprint: listed and readable.
    assert!(listed(&s) && readable(&s));
    // A directory named erd-audit.json beside its spec is refused by read, so list must
    // drop it too rather than advertise a resource that fails.
    let audit = fx.root.join("sources/billing/erd-audit.json");
    fs::create_dir(&audit).unwrap();
    assert!(!readable(&s));
    assert!(!listed(&s));
    let e = resource_error(&s, json!({"uri": "archway://erd-audit/billing"}));
    assert!(
        e["message"].as_str().unwrap().contains("regular file"),
        "{e}"
    );
    // Same for a symlink.
    fs::remove_dir(&audit).unwrap();
    symlink(fx.root.join("sources/sales/erd-audit.json"), &audit).unwrap();
    assert_eq!(listed(&s), readable(&s));
    assert!(!listed(&s));
    // Removing it restores the blueprint in both.
    fs::remove_file(&audit).unwrap();
    assert!(listed(&s) && readable(&s));
}

#[test]
fn resources_refuse_unknown_uris_traversal_and_symlinks() {
    let fx = fixture();
    let s = fx.server();
    for uri in [
        "archway://nope",
        "file:///etc/passwd",
        "archway://schema/../../etc/passwd",
        "archway://schema/raw:nope",
        "archway://erd-audit/nope",
        "archway://erd-audit/shop",
    ] {
        let e = resource_error(&s, json!({"uri": uri}));
        assert!(
            [-32002, -32603].contains(&e["code"].as_i64().unwrap()),
            "{uri}: {e}"
        );
    }
    assert_eq!(
        resource_error(&s, json!({"uri": "archway://nope"}))["code"],
        -32002
    );
    assert_eq!(resource_error(&s, json!({}))["code"], -32602);
    assert_eq!(resource_error(&s, json!({"uri": 7}))["code"], -32602);

    let audit = fx.root.join("sources/sales/erd-audit.json");
    let elsewhere = fx.root.join("secret.json");
    fs::rename(&audit, &elsewhere).unwrap();
    symlink(&elsewhere, &audit).unwrap();
    let e = resource_error(&s, json!({"uri": "archway://erd-audit/sales"}));
    assert!(e["message"].as_str().unwrap().contains("symlink"), "{e}");
}

#[test]
fn resources_fit_the_frame_budget_and_work_in_batches() {
    let fx = fixture();
    let mut config = fx.config();
    config.max_response_bytes = 2048;
    let s = McpServer::new(config).unwrap();
    let batch = json!([
        request(1, "resources/read", json!({"uri": "archway://freshness"})),
        request(
            2,
            "resources/read",
            json!({"uri": "archway://schema/sales"})
        ),
    ]);
    let raw = s.handle_frame(batch.to_string().as_bytes()).unwrap();
    assert!(raw.len() <= 2048, "{}", raw.len());
    let raw = s
        .handle_frame(
            request(
                3,
                "resources/read",
                json!({"uri": "archway://erd-audit/billing"}),
            )
            .to_string()
            .as_bytes(),
        )
        .unwrap();
    assert!(raw.len() <= 2048, "{}", raw.len());
}
