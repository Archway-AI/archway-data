//! Offline commerce demo. Only the upstream HTTP responses are synthetic.
mod fixtures;

use std::collections::HashMap;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};

use archway_data_core::{
    atomic_write_0600, pyfmt::py_quote, read_regular_file_bounded, refuse_symlink_components,
};
use archway_data_engine::{read_integer_totals, run_reconcile};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::StoreManifest;
use archway_data_ops::{HealthOptions, run_doctor};
use archway_data_rest::{resolve_bundle, shopify_demo_sales_sql, shopify_reconcile};
use serde_json::{Value, json};

use crate::{
    CliError, EngineArgs, cli_error, load, print, round_to, runtime, serve, with_orchestrator,
};

#[derive(clap::Args)]
pub struct Args {
    /// Directory for the manifest, source specs, databases, receipts and Parquet files.
    #[arg(long, default_value = "./archway-demo")]
    dir: PathBuf,
    /// Keep the read-only dashboard running until SIGINT or SIGTERM.
    #[arg(long)]
    serve: bool,
    /// Serve the dashboard and open the Studio cockpit in the default browser (implies
    /// --serve). Set ARCHWAY_NO_BROWSER=1 to skip launching a browser.
    #[arg(long)]
    open: bool,
    #[arg(long, default_value = archway_data_ui::DEFAULT_UI_ADDR)]
    addr: SocketAddr,
    /// Permit the dashboard to listen on a non-loopback interface.
    #[arg(long)]
    allow_non_loopback: bool,
    /// Reset a previous demo in this directory.
    #[arg(long)]
    force: bool,
}

const MANIFEST: &str = "store-manifest.json";
const DIRS: [&str; 5] = ["work", "state", "receipts", "sources", "lake"];
const MARKER: &[u8] = b"archway-data demo\n";

fn private_dir(path: &Path) -> Result<(), CliError> {
    // Only the OS root links (/tmp and /var on macOS) are expanded. Any other symlink fails.
    let path = serve::trusted_system_root(path);
    refuse_symlink_components(&path).map_err(cli_error)?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&path)
        .map_err(cli_error)
}

fn prepare(dir: &Path, force: bool) -> Result<PathBuf, CliError> {
    private_dir(dir)?;
    let root = dir.canonicalize().map_err(cli_error)?;
    let non_empty = fs::read_dir(&root).map_err(cli_error)?.next().is_some();
    if non_empty && !force {
        return Err(CliError::failure(
            "demo directory is not empty. Use --force to reset a previous demo",
        ));
    }

    // Never remove a user's existing project, even when --force targets the wrong directory.
    let marker = root.join(".archway-demo");
    refuse_symlink_components(&marker).map_err(cli_error)?;
    let owned = match fs::symlink_metadata(&marker) {
        Ok(meta) => {
            meta.is_file()
                && meta.len() == MARKER.len() as u64
                && read_regular_file_bounded(&marker, MARKER.len()).map_err(cli_error)? == MARKER
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(cli_error(e)),
    };
    if non_empty && !owned {
        return Err(CliError::failure(
            "refusing to use --force on a non-empty directory without a valid .archway-demo marker",
        ));
    }
    for name in DIRS.into_iter().chain([MANIFEST]) {
        let path = root.join(name);
        refuse_symlink_components(&path).map_err(cli_error)?;
        if path.try_exists().map_err(cli_error)? && !owned {
            return Err(CliError::failure(
                "refusing to replace files from another project",
            ));
        }
    }
    atomic_write_0600(&marker, MARKER).map_err(cli_error)?;
    for name in DIRS {
        let path = root.join(name);
        if owned && path.try_exists().map_err(cli_error)? {
            fs::remove_dir_all(&path).map_err(cli_error)?;
        }
        private_dir(&path)?;
    }
    Ok(root)
}

fn parity_checks() -> Value {
    let mut checks = shopify_reconcile();
    checks["reference_env"] = json!([]);
    checks["checks"].as_array_mut().unwrap().push(json!({
        "name": "meta_ads_spend_parity", "connector": "meta_ads", "kind": "money_parity", "tolerance": 0.01,
        "duckdb_sql": "SELECT sum(spend) FROM src_meta_ads.insights",
        "reference_sql": format!("SELECT {} * 0.01", fixtures::META_SPEND_CENTS)
    }));
    checks
}

fn sync(root: &Path) -> Result<(StoreManifest, Value), CliError> {
    let rt = runtime()?;
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .map_err(cli_error)?;
    let addr = listener.local_addr().map_err(cli_error)?;
    let mut router = axum::Router::new();
    let mut connectors = Vec::new();
    let mut specs = Vec::new();
    let lake = root.join("lake");
    let uri = format!(
        "file://{}",
        py_quote(
            lake.to_str()
                .ok_or_else(|| CliError::failure("expected a UTF-8 demo path"))?,
            "/"
        )
    );
    for &name in resolve_bundle("shopify-growth").expect("built-in demo bundle") {
        let (pack, routes) =
            fixtures::build(name, &format!("http://{addr}/{name}")).map_err(cli_error)?;
        router = router.nest(&format!("/{name}"), routes);
        let dir = root.join("sources").join(name);
        private_dir(&dir)?;
        atomic_write_0600(
            &dir.join("compat_views.sql"),
            pack.compat_views_sql.as_bytes(),
        )
        .map_err(cli_error)?;
        let path = format!("sources/{name}/source.rest.json");
        specs.push((root.join(&path), pack.spec));
        connectors.push(json!({
            "name": name, "provider": name, "kind": "rest_source", "enabled": true,
            "spec_path": path, "required_env": [], "schedule": {"interval_seconds": 3600},
            "dataset_name": format!("src_{name}"), "database_filename": format!("{name}_raw.duckdb"),
            "publish_targets": [{"name": "lake", "required": true, "write_mode": "replace",
                "destination": {"kind": "parquet_lake", "base_uri": uri, "compression": "snappy"}}]
        }));
    }
    atomic_write_0600(
        &root.join("sources/shopify/sales.sql"),
        shopify_demo_sales_sql().as_bytes(),
    )
    .map_err(cli_error)?;
    let manifest_path = root.join(MANIFEST);
    let doc = json!({
        "schema": "archway.sync-manifest/2", "merchant_id": "northwind-goods", "store_timezone": "UTC",
        "work_root": root.join("work"), "state_root": root.join("state"), "receipt_dir": root.join("receipts"),
        "destination": {"kind": "duckdb", "raw_subdir": "duckdb", "analytics_subdir": "analytics"},
        "max_parallel_connectors": connectors.len(), "connectors": connectors, "reconcile": parity_checks()
    });
    atomic_write_0600(
        &manifest_path,
        &serde_json::to_vec_pretty(&doc).map_err(cli_error)?,
    )
    .map_err(cli_error)?;
    let manifest = load(&manifest_path)?;
    let server = rt.spawn(async move { axum::serve(listener, router).await });
    let result = (|| {
        for (path, spec) in &specs {
            atomic_write_0600(path, &serde_json::to_vec_pretty(spec).map_err(cli_error)?)
                .map_err(cli_error)?;
        }
        let env = HashMap::from([("ARCHWAY_ALLOW_LOOPBACK_HTTP".into(), "1".into())]);
        let engine = EngineArgs {
            warm_pool: false,
            subprocess: false,
        };
        with_orchestrator(&manifest, &env, engine, true, |orch| {
            orch.run_sync(&[], true, false)
        })
    })();
    // Retire the temporary endpoints even if a connector or a publish failed.
    for (path, mut spec) in specs {
        spec.base_url = format!("https://{}.demo.invalid", spec.name);
        atomic_write_0600(&path, &serde_json::to_vec_pretty(&spec).map_err(cli_error)?)
            .map_err(cli_error)?;
    }
    server.abort();
    let summary = result?;
    if summary["status"] != "ok" || summary["connectors_ok"] != manifest.connectors.len() {
        let failed = summary["connectors"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|c| c["status"] == "failed")
            .map(|c| format!("{} ({})", c["name"], c["error"]))
            .collect::<Vec<_>>();
        return Err(CliError::failure(format!(
            "demo sync failed for {}",
            failed.join(", ")
        )));
    }
    Ok((manifest, summary))
}

fn count_parquet(dir: &Path) -> std::io::Result<usize> {
    let mut count = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            count += count_parquet(&entry.path())?;
        } else if kind.is_file() && entry.path().extension().is_some_and(|e| e == "parquet") {
            count += 1;
        }
    }
    Ok(count)
}

fn commerce(manifest: &StoreManifest) -> Result<Value, CliError> {
    let sales_sql = format!(
        "SELECT orders, CAST(gross_sales * 10000 AS BIGINT), CAST(discounts * 10000 AS BIGINT),
                CAST(subtotal * 10000 AS BIGINT), CAST(total_refunded * 10000 AS BIGINT),
                CAST(merchandise_returns * 10000 AS BIGINT), CAST(shipping_refunds * 10000 AS BIGINT),
                CAST(tax_refunds * 10000 AS BIGINT), CAST(net_sales * 10000 AS BIGINT)
         FROM ({}) AS sales", shopify_demo_sales_sql()
    );
    const META: &str =
        "SELECT (SELECT CAST(sum(spend) * 100 AS BIGINT) FROM src_meta_ads.insights),
            CAST(sum(CAST(json_extract_string(a.value, 'value') AS DECIMAL(18,2))) * 100 AS BIGINT)
         FROM src_meta_ads.insights i CROSS JOIN json_each(i.action_values) AS a
         WHERE json_extract_string(a.value, 'action_type') = 'purchase'";
    const GOOGLE: &str = "SELECT CAST(sum(cost_micros) / 10000 AS BIGINT),
            CAST(sum(CAST(conversions_value AS DECIMAL(18,2))) * 100 AS BIGINT)
         FROM src_google_ads.campaign_stats";
    let (sales, meta_ads, google_ads) = std::thread::scope(|scope| {
        let meta = scope.spawn(|| read_integer_totals(manifest, "meta_ads", META));
        let google = scope.spawn(|| read_integer_totals(manifest, "google_ads", GOOGLE));
        let sales = read_integer_totals(manifest, "shopify", &sales_sql);
        (sales, meta.join(), google.join())
    });
    let [
        orders,
        gross,
        discounts,
        subtotal,
        refunds,
        merchandise,
        shipping,
        tax,
        net,
    ] = sales.map_err(cli_error)?;
    let query_failed = |_| CliError::failure("ad spend query thread failed");
    let [meta, purchases] = meta_ads.map_err(query_failed)?.map_err(cli_error)?;
    let [google, conversions] = google_ads.map_err(query_failed)?.map_err(cli_error)?;
    let spend = meta + google;
    let attributed = purchases + conversions;
    if orders == 0 || spend == 0 {
        return Err(CliError::failure("demo has no orders or ad spend"));
    }
    let dollars = |cents: i64| cents as f64 / 100.0;
    let shop_money = |units: i64| units as f64 / 10_000.0;
    Ok(json!({
        "orders": orders, "currency": "USD", "gross_sales": shop_money(gross), "discounts": shop_money(discounts),
        "subtotal": shop_money(subtotal), "refunds": shop_money(refunds), "total_refunded": shop_money(refunds),
        "merchandise_returns": shop_money(merchandise), "shipping_refunds": shop_money(shipping),
        "tax_refunds": shop_money(tax), "net_sales": shop_money(net),
        "aov": round_to(shop_money(net) / orders as f64, 2),
        "meta_ads_spend": dollars(meta), "google_ads_spend": dollars(google),
        "total_ad_spend": dollars(spend), "attributed_ad_revenue": dollars(attributed),
        "blended_roas": round_to(attributed as f64 / spend as f64, 2),
        "blended_mer": round_to(shop_money(net) / dollars(spend), 2)
    }))
}

/// Studio URL that is safe to hand to a browser opener: the listener's own loopback address
/// (an explicit `127.0.0.2` stays `127.0.0.2`), or loopback for an unspecified bind.
fn browser_url(addr: SocketAddr) -> Option<String> {
    (addr.ip().is_loopback() || addr.ip().is_unspecified())
        .then(|| format!("{}/studio", serve::dashboard_url(addr)))
}

fn browser_opener() -> Option<&'static str> {
    if cfg!(target_os = "macos") {
        Some("open")
    } else if cfg!(any(
        target_os = "linux",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    )) {
        Some("xdg-open")
    } else {
        None
    }
}

/// Launch the platform opener without waiting for it. A missing opener or GUI never fails
/// the server; the outcome is reported in the summary instead.
fn open_browser(addr: SocketAddr, disabled: bool) -> &'static str {
    if disabled {
        return "disabled";
    }
    match browser_opener() {
        Some(opener) => launch_opener(std::ffi::OsStr::new(opener), addr),
        None => "unsupported",
    }
}

fn launch_opener(opener: &std::ffi::OsStr, addr: SocketAddr) -> &'static str {
    let Some(url) = browser_url(addr) else {
        return "unsupported";
    };
    match std::process::Command::new(opener)
        .arg(&url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(mut child) => {
            // Reap the opener in the background so it never becomes a zombie.
            std::thread::spawn(move || {
                let _ = child.wait();
            });
            "launched"
        }
        Err(_) => "unavailable",
    }
}

pub fn run(args: Args) -> Result<i32, CliError> {
    let serve_dashboard = args.serve || args.open;
    if serve_dashboard && !args.addr.ip().is_loopback() && !args.allow_non_loopback {
        return Err(CliError::failure(
            "non-loopback dashboard requires --allow-non-loopback",
        ));
    }
    let root = prepare(&args.dir, args.force)?;
    let (manifest, sync) = sync(&root)?;
    let parity = {
        let ledger = SyncLedger::open(&manifest.state_root).map_err(cli_error)?;
        run_reconcile(&manifest, &HashMap::new(), Some(&ledger), None).map_err(cli_error)?
    };
    if parity.status != "ok" {
        return Err(CliError::failure(format!(
            "demo reconciliation {}",
            parity.status
        )));
    }
    let doctor = run_doctor(&manifest, &HashMap::new());
    if let Some(check) = doctor
        .checks
        .iter()
        .find(|c| c.name != "disk" && c.status != "ok")
    {
        return Err(CliError::failure(format!(
            "demo doctor check {} returned {}",
            check.name, check.status
        )));
    }
    let mut kpis = commerce(&manifest)?;
    let rows: u64 = sync["connectors"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| c["rows_loaded"].as_u64())
        .sum();
    kpis["connectors_ok"] = sync["connectors_ok"].clone();
    kpis["total_rows"] = json!(rows);
    kpis["parquet_files"] = json!(count_parquet(&root.join("lake")).map_err(cli_error)?);
    kpis["sync_wall_ms"] =
        json!((sync["total_wall_seconds"].as_f64().unwrap_or_default() * 1000.0).round() as u64);
    kpis["reconcile_status"] = json!(parity.status);
    kpis["reconcile_checks_passed"] =
        json!(parity.checks.iter().filter(|c| c.status == "ok").count());
    kpis["doctor_status"] = json!(doctor.status);
    let path = root.join(MANIFEST);
    let mut summary = json!({
        "command": "demo", "status": "ok", "directory": root, "manifest_path": path, "kpis": kpis,
        "reconcile": parity, "doctor": {"status": doctor.status, "summary": doctor.summary}
    });
    eprintln!(
        "Northwind Goods   30 days   {} orders   USD",
        kpis["orders"]
    );
    for (label, key) in [
        ("Gross sales", "gross_sales"),
        ("Discounts", "discounts"),
        ("Refunds", "refunds"),
        ("Net sales", "net_sales"),
        ("Ad spend", "total_ad_spend"),
        ("ROAS", "blended_roas"),
        ("MER", "blended_mer"),
    ] {
        eprintln!("{label:<14} {:>10.2}", kpis[key].as_f64().unwrap());
    }
    eprintln!(
        "{} connectors synced, {} parity checks passed, doctor {}",
        kpis["connectors_ok"], kpis["reconcile_checks_passed"], doctor.status
    );
    if serve_dashboard {
        let open = args.open;
        let no_browser = std::env::var_os("ARCHWAY_NO_BROWSER").is_some_and(|v| v == "1");
        serve::dashboard(
            manifest,
            HealthOptions::default(),
            args.addr,
            args.allow_non_loopback,
            |addr| {
                let url = serve::dashboard_url(addr);
                let studio = format!("{url}/studio");
                eprintln!("Dashboard  {url}");
                eprintln!("Studio     {studio}");
                summary["ui_url"] = json!(url);
                summary["studio_url"] = json!(studio);
                if open {
                    summary["browser"] = json!(open_browser(addr, no_browser));
                }
                print(&summary);
            },
        )?;
    } else {
        eprintln!(
            "Open the dashboard with archway-data ui --manifest \"{}\"",
            path.display()
        );
        print(&summary);
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, Instant};

    fn addr(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }

    #[test]
    fn browser_url_keeps_an_explicit_loopback_bind() {
        for (bind, url) in [
            ("127.0.0.2:4120", Some("http://127.0.0.2:4120/studio")),
            ("127.0.0.1:4120", Some("http://127.0.0.1:4120/studio")),
            ("0.0.0.0:4120", Some("http://127.0.0.1:4120/studio")),
            ("[::1]:4120", Some("http://[::1]:4120/studio")),
            ("[::]:4120", Some("http://[::1]:4120/studio")),
            ("192.0.2.10:4120", None),
        ] {
            assert_eq!(browser_url(addr(bind)).as_deref(), url, "{bind}");
        }
    }

    #[test]
    fn opener_receives_the_exact_url_and_never_blocks_the_server() {
        let tmp = tempfile::tempdir().unwrap();
        let args = tmp.path().join("args");
        let done = tmp.path().join("done");
        let opener = tmp.path().join("fake-open");
        fs::write(
            &opener,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{0}.tmp'\n/bin/mv '{0}.tmp' '{0}'\n/bin/sleep 5\n: > '{1}'\n",
                args.display(),
                done.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&opener, fs::Permissions::from_mode(0o700)).unwrap();
        let started = Instant::now();
        assert_eq!(
            launch_opener(opener.as_os_str(), addr("127.0.0.2:4120")),
            "launched"
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(!done.exists());
        while !args.exists() {
            assert!(started.elapsed() < Duration::from_secs(30));
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            fs::read_to_string(&args).unwrap(),
            "http://127.0.0.2:4120/studio\n"
        );
        assert_eq!(
            launch_opener(tmp.path().join("missing").as_os_str(), addr("127.0.0.1:1")),
            "unavailable"
        );
        assert_eq!(
            launch_opener(opener.as_os_str(), addr("192.0.2.10:4120")),
            "unsupported"
        );
        assert_eq!(open_browser(addr("127.0.0.1:1"), true), "disabled");
    }
}
