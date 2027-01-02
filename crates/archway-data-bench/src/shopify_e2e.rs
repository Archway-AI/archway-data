//! Loopback GraphQL extraction through the sibling archway-data binary.
use crate::fixtures::{err, manifest_document, scratch};
use crate::provenance::Provenance;
use crate::shopify_100k::{
    Cents, MoneyTotals, RowCounts, ShopifyHost, linux_vmhwm, order, ps_rss, totals,
};
use crate::stats::{ms_since, round3};
use serde::Serialize;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Seek, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const PAGE_SIZE: usize = 100;
pub(super) const QUICK_ORDERS: usize = 1_000;
const CLI_TIMEOUT: Duration = Duration::from_secs(120);
const QUERY: &str = "query Orders($first: Int!, $after: String) {
  orders(first: $first, after: $after) {
    pageInfo { hasNextPage endCursor }
    nodes {
      id: legacyResourceId totalPriceSet { shopMoney { amount } }
      currentSubtotalPriceSet { shopMoney { amount } }
      lineItems(first: 2) { nodes {
        id quantity originalUnitPriceSet { shopMoney { amount } }
        totalDiscountSet { shopMoney { amount } }
      } }
      refunds { id totalRefundedSet { shopMoney { amount } } }
    }
  }
}";

fn source(url: &str) -> Value {
    json!({
        "schema":"archway.rest-source/2", "name":"shopify", "base_url":url,
        "streams":[{
            "name":"orders", "method":"post", "path":"/graphql.json",
            "body":{"query":QUERY,"variables":{"first":PAGE_SIZE,"after":"{{after}}"}},
            "records_path":"data.orders.nodes", "write_disposition":"merge", "primary_key":["id"],
            "pagination":{"type":"cursor","location":"json_body_placeholder","param":"after",
                "next_path":"data.orders.pageInfo.endCursor"},
            "projection":{},
            "column_map":{"id":"id","totalPriceSet.shopMoney.amount":"total_price",
                          "currentSubtotalPriceSet.shopMoney.amount":"current_subtotal_price"},
            "column_types":{"id":"bigint","total_price":"decimal","current_subtotal_price":"decimal"},
            "child_tables":[
                {"name":"order_line_items","array_path":"lineItems.nodes","parent_fk_column":"order_id",
                 "primary_key":["id"], "column_map":{"id":"id","quantity":"quantity",
                    "originalUnitPriceSet.shopMoney.amount":"price","totalDiscountSet.shopMoney.amount":"discount"},
                 "column_types":{"order_id":"bigint","quantity":"bigint","price":"decimal","discount":"decimal"}},
                {"name":"refunds","array_path":"refunds","parent_fk_column":"order_id",
                 "primary_key":["id"],"column_map":{"id":"id","totalRefundedSet.shopMoney.amount":"amount"},
                 "column_types":{"order_id":"bigint","amount":"decimal"}}
            ]
        }]
    })
}

fn node(index: usize, cents: &mut Cents) -> Value {
    let row = order(index as u64, cents);
    let money = |v: &Value| json!({"shopMoney":{"amount":v}});
    let lines: Vec<_> = row.lines.iter().map(|line| json!({
        "id":format!("gid://shopify/LineItem/{}",line["id"]), "quantity":line["quantity"],
        "originalUnitPriceSet":money(&line["price"]), "totalDiscountSet":money(&line["total_discount"])
    })).collect();
    let refunds: Vec<_> = row.refund.iter().map(|r| json!({
        "id":format!("gid://shopify/Refund/{}",r["id"]), "totalRefundedSet":money(&r["total_refunded"])
    })).collect();
    json!({
        "id":row.record["id"].to_string(), "totalPriceSet":money(&row.record["total_price"]),
        "currentSubtotalPriceSet":money(&row.record["current_subtotal_price"]),
        "lineItems":{"nodes":lines}, "refunds":refunds
    })
}

fn checks(rows: RowCounts, expected: &MoneyTotals) -> Vec<Value> {
    let mut checks = Vec::new();
    for (table, count) in [
        ("orders", rows.orders),
        ("order_line_items", rows.line_items),
        ("refunds", rows.refunds),
    ] {
        checks.push(
            json!({"connector":"shopify","name":table,"kind":"row_count_parity",
            "duckdb_sql":format!("SELECT count(*) FROM src_shopify.{table}"),
            "reference_sql":format!("SELECT {count}")}),
        );
    }
    for (name, sql, amount) in [
        (
            "total_price",
            "sum(total_price) FROM src_shopify.orders",
            &expected.total_price,
        ),
        (
            "net_sales",
            "sum(current_subtotal_price) FROM src_shopify.orders",
            &expected.net_sales,
        ),
        (
            "gross_sales",
            "sum(price * quantity) FROM src_shopify.order_line_items",
            &expected.gross_sales,
        ),
        (
            "discounts",
            "sum(discount) FROM src_shopify.order_line_items",
            &expected.discounts,
        ),
        (
            "total_refunds",
            "sum(amount) FROM src_shopify.refunds",
            &expected.total_refunds,
        ),
    ] {
        checks.push(
            json!({"connector":"shopify","name":name,"kind":"money_parity","tolerance":0,
            "duckdb_sql":format!("SELECT {sql}"),"reference_sql":format!("SELECT {amount}")}),
        );
    }
    checks
}

pub(super) fn request(socket: &TcpStream) -> Result<Value, String> {
    let mut input = BufReader::new(socket.take(16 * 1024));
    let mut lines = input.by_ref().lines();
    let head = lines.next().ok_or("missing HTTP request")?.map_err(err)?;
    if head != "POST /graphql.json HTTP/1.1" {
        return Err("expected an HTTP/1.1 GraphQL POST".into());
    }
    let mut length = None;
    for line in lines {
        let line = line.map_err(err)?;
        if line.is_empty() {
            break;
        }
        if let Some((key, value)) = line.split_once(':')
            && key.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse::<u64>().ok();
        }
    }
    serde_json::from_reader(input.take(length.ok_or("missing content length")?)).map_err(err)
}

fn serve(listener: TcpListener, pages: &[Vec<u8>]) -> Result<usize, String> {
    let mut page = 0;
    let mut throttles = 0;
    while page < pages.len() {
        let (mut socket, _) = listener.accept().map_err(err)?;
        let timeout = Some(Duration::from_secs(5));
        socket.set_read_timeout(timeout).map_err(err)?;
        socket.set_write_timeout(timeout).map_err(err)?;
        let body = request(&socket)?;
        let cursor = (page > 0).then(|| format!("page-{page}"));
        if body != json!({"query":QUERY,"variables":{"first":PAGE_SIZE,"after":cursor}}) {
            return Err(format!("unexpected query or cursor for page {}", page + 1));
        }
        let (status, data): (_, &[u8]) = if page == 1 && throttles == 0 {
            throttles += 1;
            ("429 Too Many Requests\r\nRetry-After: 0", b"{}")
        } else {
            page += 1;
            ("200 OK", &pages[page - 1])
        };
        write!(socket, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",data.len()).map_err(err)?;
        socket.write_all(data).map_err(err)?;
    }
    Ok(throttles)
}

fn cli(binary: &Path, root: &Path, args: &[&str], peak: &mut u64) -> Result<Value, String> {
    let mut stdout = tempfile::tempfile_in(root).map_err(err)?;
    let mut child = Command::new(binary)
        .env_clear()
        .env("ARCHWAY_ALLOW_LOOPBACK_HTTP", "1")
        .current_dir(root)
        .args(args)
        .args(["--manifest", "store-manifest.json"])
        .stdout(stdout.try_clone().map_err(err)?)
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("build archway-data-cli beside archway-data-bench: {e}"))?;
    let pid = child.id();
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().map_err(err)? {
            break status;
        }
        if start.elapsed() >= CLI_TIMEOUT {
            child.kill().map_err(err)?;
            child.wait().map_err(err)?;
            return Err(format!("{} timed out after {CLI_TIMEOUT:?}", args[0]));
        }
        let sample = if cfg!(target_os = "linux") {
            linux_vmhwm(pid)
        } else {
            ps_rss(pid)
        };
        *peak = (*peak).max(sample.unwrap_or_default());
        thread::sleep(Duration::from_millis(5));
    };
    stdout.rewind().map_err(err)?;
    let receipt: Value = serde_json::from_reader(BufReader::new(stdout)).map_err(|e| {
        format!(
            "{} exited with {status} without a valid receipt: {e}",
            args[0]
        )
    })?;
    if !status.success() && receipt["status"] != "mismatch" {
        return Err(format!("{} exited with {status}: {receipt}", args[0]));
    }
    Ok(receipt)
}

fn cpu_model() -> Option<String> {
    if cfg!(target_os = "macos") {
        let output = Command::new("/usr/sbin/sysctl")
            .args(["-n", "machdep.cpu.brand_string"])
            .env_clear()
            .output()
            .ok()?;
        let model = String::from_utf8(output.stdout).ok()?.trim().to_owned();
        return (!model.is_empty()).then_some(model);
    }
    std::fs::read_to_string("/proc/cpuinfo")
        .ok()?
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once(':')?;
            (key.trim() == "model name").then(|| value.trim().to_owned())
        })
}

#[derive(Debug, Serialize)]
pub(super) struct Report {
    pub(super) schema: &'static str,
    pub(super) provenance: Provenance,
    pub(super) host: ShopifyHost,
    pub(super) rows: RowCounts,
    pub(super) pages: usize,
    pub(super) http_429s: usize,
    pub(super) sync_ms: f64,
    pub(super) reconcile_ms: f64,
    pub(super) wall_ms: f64,
    pub(super) rows_per_sec: f64,
    pub(super) peak_rss_bytes: u64,
    pub(super) peak_rss_method: &'static str,
    pub(super) expected_totals: MoneyTotals,
    pub(super) checks: Vec<Value>,
    pub(super) parity_ok: bool,
    pub(super) parity_failures: Vec<String>,
}

impl Report {
    pub(super) fn summary(&self) -> String {
        format!(
            "Shopify GraphQL sync and reconcile | {} pages, {} HTTP 429 | {} rows in {} ms | {} rows/s | peak CLI RSS {} bytes ({}) | parity {}\n",
            self.pages,
            self.http_429s,
            self.rows.total_rows,
            self.wall_ms,
            self.rows_per_sec,
            self.peak_rss_bytes,
            self.peak_rss_method,
            self.parity_ok
        )
    }
}

pub(super) fn run(quick: bool) -> Result<Report, String> {
    let dir = scratch()?;
    let orders = if quick { QUICK_ORDERS } else { 10_000 };
    let binary = std::env::current_exe()
        .map_err(err)?
        .with_file_name("archway-data");
    let provenance = Provenance::record(&binary, format!("shopify-e2e-{orders}"))?;
    let rows = RowCounts::for_orders(orders);
    let mut cents = Cents::default();
    let mut pages = Vec::new();
    for start in (0..orders).step_by(PAGE_SIZE) {
        let end = (start + PAGE_SIZE).min(orders);
        let nodes: Vec<_> = (start..end).map(|i| node(i, &mut cents)).collect();
        pages.push(serde_json::to_vec(&json!({"data":{"orders":{
            "nodes":nodes, "pageInfo":{"hasNextPage":end<orders,"endCursor":format!("page-{}",pages.len()+1)}
        }}})).map_err(err)?);
    }
    let totals = totals(&cents);
    let checks = checks(rows, &totals);
    let listener = TcpListener::bind(("127.0.0.1", 0)).map_err(err)?;
    let addr = listener.local_addr().map_err(err)?;
    let mut manifest = manifest_document(&dir.root, &[], "bootstrap_sql")?;
    manifest["store_views"]["enabled"] = json!(false);
    manifest["connectors"] = json!([{
        "name":"shopify","kind":"rest_source","provider":"shopify","spec_path":"source.json",
        "dataset_name":"src_shopify","database_filename":"shopify.duckdb","schedule":{"interval_seconds":600}
    }]);
    manifest["reconcile"] = json!({"enabled":true,"reference_kind":"duckdb","checks":checks});
    std::fs::write(
        dir.root.join("source.json"),
        source(&format!("http://{addr}")).to_string(),
    )
    .map_err(err)?;
    std::fs::write(dir.root.join("store-manifest.json"), manifest.to_string()).map_err(err)?;

    let mut peak = 0;
    let start = Instant::now();
    let http_429s = thread::scope(|scope| {
        let server = scope.spawn(|| serve(listener, &pages));
        let sync = cli(&binary, &dir.root, &["sync", "--force"], &mut peak);
        // Wake accept if sync failed before the last request.
        if !server.is_finished() {
            drop(TcpStream::connect(addr));
        }
        let served = server.join().map_err(|_| "GraphQL server panicked")?;
        let sync = sync?;
        if sync["status"] != "ok"
            || sync["connectors_ok"] != 1
            || sync["connectors"][0]["rows_loaded"] != rows.orders
        {
            return Err("sync did not load every order".into());
        }
        served
    })?;
    if http_429s != 1 {
        return Err("missing 429 retry".into());
    }
    let sync_ms = ms_since(start);
    let receipt = cli(&binary, &dir.root, &["reconcile"], &mut peak)?;
    let wall_ms = ms_since(start);
    if peak == 0 {
        return Err("unable to measure CLI peak RSS".into());
    }
    let results = receipt["checks"]
        .as_array()
        .ok_or("missing reconciliation checks")?;
    if receipt["schema"] != archway_data_core::RECONCILE_RECEIPT_SCHEMA
        || results.len() != checks.len()
    {
        return Err("incomplete reconciliation".into());
    }
    let parity_failures: Vec<_> = checks
        .iter()
        .filter(|expected| {
            !results.iter().any(|r| {
                r["name"] == expected["name"]
                    && r["kind"] == expected["kind"]
                    && r["status"] == "ok"
            })
        })
        .filter_map(|c| c["name"].as_str().map(str::to_owned))
        .collect();
    Ok(Report {
        schema: "archway.bench-shopify-e2e/1",
        provenance,
        host: ShopifyHost {
            os: std::env::consts::OS,
            arch: std::env::consts::ARCH,
            cpu: cpu_model(),
            available_parallelism: thread::available_parallelism()
                .map_or(1, std::num::NonZeroUsize::get),
            profile: if cfg!(debug_assertions) {
                "debug"
            } else {
                "release"
            },
        },
        rows,
        pages: pages.len(),
        http_429s,
        sync_ms: round3(sync_ms),
        reconcile_ms: round3(wall_ms - sync_ms),
        wall_ms: round3(wall_ms),
        rows_per_sec: round3(rows.total_rows as f64 * 1000.0 / wall_ms),
        peak_rss_bytes: peak,
        peak_rss_method: if cfg!(target_os = "linux") {
            "cli_vmhwm_sampled"
        } else {
            "cli_ps_rss_sampled"
        },
        expected_totals: totals,
        checks: results.clone(),
        parity_ok: receipt["status"] == "ok" && parity_failures.is_empty(),
        parity_failures,
    })
}
