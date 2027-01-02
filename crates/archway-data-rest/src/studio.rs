//! File generators and loopback fixture replay.
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use archway_data_core::{
    atomic_write_0600, read_regular_file_bounded, refuse_symlink, refuse_symlink_components,
    secret_variants, trusted_system_root,
};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode, Uri, header::LINK},
    response::IntoResponse,
    routing::post,
};
use serde::Serialize;
use serde_json::{Value, json};

use crate::{
    AsyncDownloadFormat, AsyncJobSpec, AuthSpec, CompatViewOptions, ExecutionOptions,
    PaginationSpec, RestError, RestProbeReport, RestSourceExecutor, RestSourceSpec,
    RestSyncReceipt, Result, SOURCE_SCHEMA, WriteDisposition, builtin_pack, erd_blueprint,
    erd_generator::fixture_files, generate_with_view_options, list_erd_packs, loader, private_dir,
    spec::source_name,
};

/// Parse the access-scope response shared by native and packaged Shopify connectors.
pub fn shopify_scope_handles(payload: &Value) -> Result<Vec<String>> {
    let invalid = || RestError::Response("invalid Shopify access scopes");
    payload["access_scopes"]
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(|scope| {
            scope["handle"]
                .as_str()
                .map(str::trim)
                .filter(|handle| !handle.is_empty())
                .map(str::to_owned)
                .ok_or_else(invalid)
        })
        .collect()
}

/// Fetch only the scope handles. The generic probe discards records after counting them.
pub async fn probe_shopify_scopes(
    spec: &RestSourceSpec,
    env: &BTreeMap<String, String>,
    options: ExecutionOptions,
) -> Result<(Vec<String>, u64)> {
    spec.validate_for(options.allow_loopback_http)?;
    let source = crate::vars::resolve(spec, Some(env))?;
    source.validate_resolved(options.allow_loopback_http)?;
    let secrets = crate::vars::secret_env(spec, env)?;
    let mut auth = crate::auth::AuthResolver::new(&source.auth, &secrets)?;
    let mut http = crate::http::Transport::new(options)?;
    let url = crate::page::endpoint(&source.base_url, "/admin/oauth/access_scopes.json")?;
    let (_, payload) = http
        .request(
            &mut auth,
            crate::HttpMethod::Get,
            url,
            &source.default_headers,
            None,
        )
        .await?;
    let mut handles = shopify_scope_handles(&payload)?;
    for handle in &mut handles {
        *handle = auth.scrub(handle);
    }
    Ok((handles, http.requests_made))
}

#[derive(Debug, Serialize)]
pub struct RestScaffoldReport {
    pub directory: PathBuf,
    pub files: Vec<PathBuf>,
    pub manifest_snippet: Value,
}

pub type DestinationScaffoldReport = RestScaffoldReport;

#[derive(Debug, Serialize)]
pub struct InitReport {
    pub directory: PathBuf,
    pub files: Vec<PathBuf>,
    pub manifest_path: PathBuf,
}

pub(crate) fn write_all(
    dir: &Path,
    files: Vec<(String, String)>,
    force: bool,
) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for (name, _) in &files {
        let path = dir.join(name);
        refuse_symlink_components(&path).map_err(|_| RestError::Io)?;
        if path.try_exists()? {
            if !force {
                return Err(RestError::Exists);
            }
            if !path.is_file() {
                return Err(RestError::Io);
            }
        }
        paths.push(path);
    }
    for (path, (_, data)) in paths.iter().zip(files) {
        private_dir(path.parent().ok_or(RestError::Io)?)?;
        refuse_symlink(path).map_err(|_| RestError::Io)?;
        atomic_write_0600(path, data.as_bytes()).map_err(|_| RestError::Io)?;
    }
    Ok(paths)
}

pub(crate) fn pretty(value: &impl Serialize) -> Result<String> {
    serde_json::to_string_pretty(value)
        .map(|v| v + "\n")
        .map_err(|_| RestError::Invalid("cannot encode JSON"))
}

fn connector(spec: &RestSourceSpec, path: &str) -> Value {
    json!({
        "name": spec.name,
        "kind": "rest_source",
        "provider": spec.name,
        "enabled": true,
        "spec_path": path,
        "dataset_name": format!("src_{}",spec.name),
        "database_filename": format!("{}_raw.duckdb",spec.name),
        "required_env": spec.required_env_names(),
        "schedule": {"interval_seconds":3600},
        "timeout_seconds": 900
    })
}

const SETUP: &str = "Use a read-only credential for each source. Replace OWNER and REPO for GitHub, ADVERTISER_ID for TikTok Ads, and PROJECT_ID for PostHog where present. Check the API region and base URL. Pass credentials through the scoped environment map. Keep credentials out of JSON and version control.\n";

/// A named project source and its ERD review files, relative to the source directory.
pub struct ProjectPack {
    pub spec: RestSourceSpec,
    pub files: Vec<(String, String)>,
    fixtures: BTreeMap<String, Value>,
}

pub fn project_pack(provider: &str, name: &str) -> Result<ProjectPack> {
    source_name(name)?;
    let (mut spec, files, fixtures) = if list_erd_packs().contains(&provider) {
        let pack = generate_with_view_options(
            &erd_blueprint(provider)?,
            CompatViewOptions::for_provider(name),
        )?;
        let files = pack.review_files()?;
        (pack.spec, files, pack.fixtures)
    } else {
        let spec = builtin_pack(provider).ok_or(RestError::Invalid("unknown pack"))?;
        (spec, Vec::new(), BTreeMap::new())
    };
    spec.name = name.into();
    spec.validate()?;
    Ok(ProjectPack {
        spec,
        files,
        fixtures,
    })
}

pub fn env_example(all: &BTreeSet<String>, required: &BTreeSet<String>) -> String {
    all.union(required)
        .map(|name| {
            let note = if required.contains(name) {
                ""
            } else {
                " # optional"
            };
            format!("{name}={note}\n")
        })
        .collect()
}

pub fn scaffold_rest_source(
    name: &str,
    template: Option<&str>,
    output_dir: &Path,
    force: bool,
) -> Result<RestScaffoldReport> {
    scaffold_rest_source_at(name, template, &output_dir.join(name), force)
}

/// Write a scaffold directly into the requested directory, as used by generate-source.
pub fn scaffold_rest_source_at(
    name: &str,
    template: Option<&str>,
    directory: &Path,
    force: bool,
) -> Result<RestScaffoldReport> {
    let ProjectPack {
        spec,
        mut files,
        fixtures,
    } = match template {
        Some(key) if key != "rest" => project_pack(key, name)?,
        _ => ProjectPack {
            spec: generic_source(name)?,
            files: Vec::new(),
            fixtures: BTreeMap::new(),
        },
    };
    let manifest_snippet = connector(&spec, "source.rest.json");
    if fixtures.is_empty() {
        files.push((
            "fixtures/page1.json".into(),
            pretty(&sample_page(template, &spec))?,
        ));
    } else {
        files.extend(fixture_files(&fixtures)?);
    }
    let readme = format!(
        "# {name}\n\nRun `archway-data test-connector --spec source.rest.json --fixtures fixtures`. \
         Use `<stream>_page1.json` and subsequent pages for each stream.\n\n{SETUP}\n\
         Use `archway-data connect --manifest store-manifest.json --live-probe` before sync.\n"
    );
    files.extend([
        ("source.rest.json".into(), pretty(&spec)?),
        ("manifest-snippet.json".into(), pretty(&manifest_snippet)?),
        ("README.md".into(), readme),
    ]);
    let files = write_all(directory, files, force)?;
    Ok(RestScaffoldReport {
        directory: directory.to_owned(),
        files,
        manifest_snippet,
    })
}

fn generic_source(name: &str) -> Result<RestSourceSpec> {
    source_name(name)?;
    let spec: RestSourceSpec = serde_json::from_value(json!({
        "schema": SOURCE_SCHEMA,
        "name": name,
        "base_url": "https://api.example.com",
        "auth": {"type": "bearer", "env": format!("{}_ACCESS_TOKEN", name.to_ascii_uppercase())},
        "streams": [{
            "name": "items",
            "path": "/items",
            "records_path": "results",
            "primary_key": ["id"],
            "write_disposition": "merge",
            "incremental": {"cursor_field":"updatedAt", "cursor_param":"since", "cursor_format":"iso8601"},
            "pagination": {"type":"cursor", "next_path":"next", "param":"after"}
        }]
    })).map_err(|_| RestError::Invalid("generic template"))?;
    spec.validate()?;
    Ok(spec)
}

fn sample_page(template: Option<&str>, spec: &RestSourceSpec) -> Value {
    let stamp = "2025-01-01T00:00:00Z";
    match template {
        Some("github") => {
            json!([{"id":1,"sha":"example","updated_at":stamp,"commit":{"committer":{"date":stamp}}}])
        }
        Some("linear") => {
            let mut page = json!({"data":{}});
            for s in &spec.streams {
                page["data"][&s.name] = json!({"nodes":[{"id":"example","updatedAt":stamp}],"pageInfo":{"hasNextPage":false}});
            }
            page
        }
        Some("tiktok_ads") => {
            json!({"code":0,"data":{"list":[{"ad_id":"1","adgroup_id":"1","campaign_id":"1","dimensions":{"campaign_id":"1"}}]}})
        }
        Some("posthog") => {
            json!({"results":[{"id":1,"uuid":"example","timestamp":stamp}],"next":null})
        }
        _ => json!({"results":[{"id":1,"updatedAt":stamp}]}),
    }
}

pub fn scaffold_destination_plugin(
    name: &str,
    output_dir: &Path,
    force: bool,
) -> Result<DestinationScaffoldReport> {
    source_name(name)?;
    let directory = output_dir.join(name);
    let manifest_snippet =
        json!({"destination":{"kind":name,"config_path":"destination.config.json"}});
    let config = json!({"kind":name,"required_env":[],"write_mode":"replace"});
    let files = write_all(
        &directory,
        vec![
            ("destination.config.json".into(), pretty(&config)?),
            (
                "contract_checklist.md".into(),
                format!(
                    "# {name} destination contract\n\n- [ ] Validate configuration and scoped credentials.\n- [ ] Probe access without writes.\n- [ ] Publish from a read-only snapshot.\n- [ ] Verify atomic replacement, retries, and rollback.\n- [ ] Report row counts without credentials or customer data.\n- [ ] Register the destination kind before using the manifest snippet.\n"
                ),
            ),
            ("manifest-snippet.json".into(), pretty(&manifest_snippet)?),
        ],
        force,
    )?;
    Ok(RestScaffoldReport {
        directory,
        files,
        manifest_snippet,
    })
}

// Compare each order on Shopify's subtotal basis. Reconciliation validates
// normalized adjustments and falls back to complete legacy snapshots.
fn order_sales(adjustments: &str) -> String {
    format!(
        "WITH lines AS (
        SELECT order_id, sum(price * quantity) AS gross
        FROM src_shopify.order_line_items GROUP BY order_id
    ), credits AS (
        SELECT refund_id, subtotal AS merchandise FROM src_shopify.order_line_refunds
        UNION ALL
        SELECT refund_id, amount FROM ({adjustments}) AS adjustments
        WHERE lower(replace(reason, ' ', '_')) IN ('restock','restocking_fee','return_fee')
    ), refunded AS (
        SELECT r.order_id, sum(c.merchandise) AS merchandise
        FROM src_shopify.refunds r JOIN credits c ON c.refund_id = r.id GROUP BY r.order_id
    )
    SELECT o.id, o.currency, l.gross AS gross_sales, o.total_discounts AS discounts,
           o.subtotal_price AS subtotal, o.current_subtotal_price,
           coalesce(r.merchandise, 0) AS merchandise_returns,
           o.subtotal_price - coalesce(r.merchandise, 0) AS net_sales
    FROM src_shopify.orders o LEFT JOIN lines l ON l.order_id = o.id
    LEFT JOIN refunded r ON r.order_id = o.id
    WHERE NOT coalesce(cast(json_extract_string(to_json(o), 'test') AS BOOLEAN), false)"
    )
}

/// USD lifetime KPIs for the offline demo. Aggregate refunds separately so
/// two shipping lines cannot duplicate an item or an adjustment.
pub fn shopify_demo_sales_sql() -> String {
    let sales = order_sales("SELECT refund_id, reason, amount FROM src_shopify.order_adjustments");
    format!("WITH sales AS ({sales}), usd AS (
        SELECT s.*, o.taxes_included FROM sales s JOIN src_shopify.orders o ON s.id = o.id
        WHERE s.currency = 'USD'
    ), excluded AS (
        SELECT
            coalesce(sum(CASE WHEN l.gift_card THEN l.price * l.quantity ELSE 0 END), 0) AS cards,
            coalesce(sum(CASE WHEN l.gift_card THEN coalesce((
                SELECT sum(cast(json_extract_string(d.value, '$.allocatedAmountSet.shopMoney.amount') AS DECIMAL(18,4)))
                FROM json_each(l.discount_allocations) d
            ), l.total_discount, 0) ELSE 0 END), 0) AS card_discounts,
            coalesce(sum(CASE WHEN o.taxes_included THEN (
                SELECT sum(cast(json_extract_string(t.value, '$.priceSet.shopMoney.amount') AS DECIMAL(18,4)))
                FROM json_each(l.tax_lines) t
            ) ELSE 0 END), 0) AS included_tax
        FROM src_shopify.order_line_items l JOIN usd o ON o.id = l.order_id
    ), refunds AS (
        SELECT r.id, r.order_id, r.total_refunded, o.taxes_included
        FROM src_shopify.refunds r JOIN usd o ON o.id = r.order_id
    ), excluded_returns AS (
        SELECT coalesce(sum(CASE WHEN l.gift_card THEN c.subtotal
            WHEN r.taxes_included THEN c.total_tax ELSE 0 END), 0) AS amount
        FROM src_shopify.order_line_refunds c JOIN refunds r ON r.id = c.refund_id
        LEFT JOIN src_shopify.order_line_items l ON l.order_id = r.order_id AND l.id = c.order_line_id
    ), credits AS (
        SELECT refund_id, 0 AS shipping, total_tax AS tax FROM src_shopify.order_line_refunds
        UNION ALL
        SELECT refund_id, subtotal - CASE WHEN r.taxes_included THEN total_tax ELSE 0 END, total_tax
        FROM src_shopify.refund_shipping_lines f JOIN refunds r ON r.id = f.refund_id
        UNION ALL
        SELECT refund_id, CASE WHEN kind = 'shipping_refund' THEN amount ELSE 0 END,
               CASE WHEN kind = 'tax_refund' THEN coalesce(nullif(tax_amount, 0), amount)
                    WHEN kind IN ('refund_discrepancy', 'pending_refund_discrepancy', 'full_return_balancing_adjustment') THEN -tax_amount ELSE tax_amount END
        FROM (SELECT refund_id, lower(replace(reason, ' ', '_')) AS kind, amount, tax_amount
              FROM src_shopify.order_adjustments) AS adjustments
    )
    SELECT count(*) AS orders,
         coalesce(sum(gross_sales), 0) - (SELECT cards + included_tax FROM excluded) AS gross_sales,
         coalesce(sum(discounts), 0) - (SELECT card_discounts FROM excluded) AS discounts,
         coalesce(sum(subtotal), 0) - (SELECT cards - card_discounts + included_tax FROM excluded) AS subtotal,
         (SELECT coalesce(sum(total_refunded), 0) FROM refunds) AS total_refunded,
         coalesce(sum(merchandise_returns), 0) - (SELECT amount FROM excluded_returns) AS merchandise_returns,
         (SELECT coalesce(sum(shipping), 0) FROM credits JOIN refunds ON refund_id = id) AS shipping_refunds,
         (SELECT coalesce(sum(tax), 0) FROM credits JOIN refunds ON refund_id = id) AS tax_refunds,
         coalesce(sum(net_sales), 0) - (SELECT cards - card_discounts + included_tax FROM excluded)
             + (SELECT amount FROM excluded_returns) AS net_sales
         FROM usd")
}

pub fn shopify_reconcile() -> Value {
    // The embedded first-100 refund snapshot, rejected when partial even if none of the
    // visible adjustments affect the subtotal.
    let snapshot = |refunds: &str| {
        format!(
            "SELECT f.id AS refund_id, json_extract_string(a.value, 'reason') AS reason,
               cast(json_extract_string(a.value, '$.amountSet.shopMoney.amount') AS DECIMAL(18,4)) AS amount
        FROM (SELECT id, json_extract_string(to_json(r), '_archway_raw_json') AS raw,
                     json_extract_string(to_json(r), 'order_adjustments_truncated') AS truncated
              FROM src_shopify.refunds r{refunds}) f
        CROSS JOIN json_each(CASE
            WHEN f.truncated = 'true' OR json_extract_string(f.raw, '$.orderAdjustments.pageInfo.hasNextPage') = 'true'
                THEN error('incomplete adjustment snapshot')
            ELSE json_extract(f.raw, '$.orderAdjustments.nodes') END) a"
        )
    };
    // A terminal-page count certifies traversal of a truncated refund. Compare it
    // with persisted distinct keys, not just the existence of some normalized rows.
    // JSON lookup also binds against old raw tables without the marker or ID column.
    let sales = order_sales(&format!(
        "WITH normalized AS (
            SELECT refund_id, count(*) AS n, count(DISTINCT json_extract_string(to_json(a), 'id')) AS ids,
                max(cast(json_extract_string(json_extract_string(to_json(a), '_archway_raw_json'),
                    '$._archway_complete_adjustments') AS BIGINT)) AS expected
            FROM src_shopify.order_adjustments a GROUP BY refund_id
        ), snapshots AS (
            SELECT id, json_extract_string(to_json(r), '_archway_raw_json') AS raw,
                   json_extract_string(to_json(r), 'order_adjustments_truncated') AS truncated
            FROM src_shopify.refunds r
        )
        SELECT a.refund_id, CASE
            WHEN expected IS NOT NULL AND (n <> ids OR n <> expected)
                THEN error('incomplete normalized adjustments')
            WHEN (r.truncated = 'true' OR json_extract_string(r.raw, '$.orderAdjustments.pageInfo.hasNextPage') = 'true')
                AND (n <= 100 OR expected IS NULL)
                THEN error('incomplete normalized adjustments')
            WHEN expected IS NULL
                AND json_extract_string(r.raw, '$.orderAdjustments.pageInfo.hasNextPage') = 'false'
                AND n <> json_array_length(r.raw, '$.orderAdjustments.nodes')
                THEN error('incomplete normalized adjustments')
            WHEN coalesce(json_array_length(r.raw, '$.orderAdjustments.nodes'), 0) > n
                THEN error('incomplete normalized adjustments')
            ELSE a.reason END AS reason, a.amount
        FROM src_shopify.order_adjustments a JOIN snapshots r ON r.id = a.refund_id
        JOIN normalized c ON c.refund_id = a.refund_id
        UNION ALL
        {}",
        snapshot(
            "
              WHERE NOT EXISTS (SELECT 1 FROM src_shopify.order_adjustments c
                                WHERE c.refund_id = r.id)"
        )
    ))
    .replace('\n', " ");
    // A raw database that predates the order_adjustments stream has no such table, so the
    // primary query cannot bind. The engine runs this snapshot-only query instead, and
    // only when the table is genuinely absent.
    let legacy_sales = order_sales(&snapshot("")).replace('\n', " ");
    let gross = |sales: &str| {
        format!(
            "SELECT coalesce(max(abs(gross_sales - subtotal - discounts)), 0) \
            AS internal_consistency FROM ({sales}) AS sales"
        )
    };
    let net = |sales: &str| {
        format!(
            "SELECT coalesce(max(abs(net_sales - current_subtotal_price)), 0) \
            AS internal_consistency FROM ({sales}) AS sales"
        )
    };
    let fallback = |sql: String| json!({"schema": "src_shopify", "table": "order_adjustments", "duckdb_sql": sql});
    json!({
        "enabled": true, "reference_kind": "duckdb", "reference_env": ["SHOPIFY_ORDERS_COUNT"],
        "checks": [
            {
                "name": "shopify_orders_line_parity", "connector": "shopify", "kind": "row_count_parity",
                "duckdb_sql": "SELECT count(*) AS extraction_completeness FROM src_shopify.orders",
                "reference_sql": "SELECT count(*) FROM src_shopify.orders o \
                    JOIN (SELECT DISTINCT order_id FROM src_shopify.order_line_items) l ON l.order_id = o.id"
            },
            {
                "name": "shopify_gross_sales_parity", "connector": "shopify", "kind": "money_parity",
                "duckdb_sql": gross(&sales),
                "reference_sql": "SELECT 0",
                "fallback_if_table_missing": fallback(gross(&legacy_sales))
            },
            {
                "name": "shopify_net_sales_parity", "connector": "shopify", "kind": "money_parity",
                "duckdb_sql": net(&sales),
                "reference_sql": "SELECT 0",
                "fallback_if_table_missing": fallback(net(&legacy_sales))
            }
        ]
    })
}

pub fn init_project(
    dir: &Path,
    merchant_id: &str,
    pack_names: &[&str],
    force: bool,
) -> Result<InitReport> {
    if merchant_id.is_empty()
        || merchant_id.len() > 64
        || !merchant_id.as_bytes()[0].is_ascii_alphanumeric()
        || !merchant_id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        || pack_names.is_empty()
    {
        return Err(RestError::Invalid("merchant ID or empty pack list"));
    }
    // macOS `/tmp` and `/var` are OS-owned symlinks into `/private`; expand them before
    // the symlink checks so a temp-dir project works while links below them still fail.
    let dir = &trusted_system_root(dir);
    let mut files = Vec::new();
    let mut all = BTreeSet::new();
    let mut required = BTreeSet::new();
    let mut connectors = Vec::new();
    let mut names = BTreeSet::new();
    for name in pack_names {
        if !names.insert(name) {
            return Err(RestError::Invalid("duplicate pack"));
        }
        let pack = project_pack(name, name)?;
        let spec = pack.spec;
        let path = format!("sources/{name}/source.rest.json");
        connectors.push(connector(&spec, &path));
        files.push((path, pretty(&spec)?));
        files.extend(
            pack.files
                .into_iter()
                .map(|(file, data)| (format!("sources/{name}/{file}"), data)),
        );
        all.extend(spec.all_env_names().into_iter().map(str::to_owned));
        required.extend(spec.required_env_names().into_iter().map(str::to_owned));
    }
    let root = std::path::absolute(dir)?;
    let mut manifest = json!({"schema":"archway.sync-manifest/2","merchant_id":merchant_id,"store_timezone":"UTC",
        "work_root":root.join("work"),"state_root":root.join("state"),"receipt_dir":root.join("receipts"),
        "destination":{"kind":"duckdb","raw_subdir":"duckdb","analytics_subdir":"analytics"},"connectors":connectors});
    if pack_names.contains(&"shopify") {
        manifest["reconcile"] = shopify_reconcile();
    }
    files.push(("store-manifest.json".into(), pretty(&manifest)?));
    files.push((".env.example".into(), env_example(&all, &required)));
    files.push(("README.md".into(),format!("# {merchant_id}\n\n{SETUP}\nUse the keys in `.env.example` with the Rust executor. The paths in `store-manifest.json` are relative to this file unless absolute. Run `archway-data doctor --manifest store-manifest.json` before sync.\n")));
    let files = write_all(dir, files, force)?;
    for name in ["work", "state", "receipts"] {
        private_dir(&dir.join(name))?;
    }
    Ok(InitReport {
        directory: dir.to_owned(),
        files,
        manifest_path: dir.join("store-manifest.json"),
    })
}

#[derive(Debug, Serialize)]
pub struct OfflineTestReport {
    pub passed: bool,
    pub probe: RestProbeReport,
    pub first_sync: RestSyncReceipt,
    pub second_sync: RestSyncReceipt,
    pub streams: Vec<OfflineStreamReport>,
    pub secrets_scrubbed: bool,
}

#[derive(Debug, Serialize)]
pub struct OfflineStreamReport {
    pub stream_name: String,
    pub rows_after_first: u64,
    pub rows_after_second: u64,
    pub duplicate_merge_keys: u64,
    pub cursor_persisted: Option<bool>,
    pub passed: bool,
}

struct Fixtures {
    root: PathBuf,
    base: url::Url,
    streams: BTreeMap<String, FixtureStream>,
    first: String,
    probe_fixture: bool,
    pages: Mutex<BTreeMap<String, u32>>,
}

struct FixtureStream {
    link_rel: Option<String>,
    ndjson_job: Option<AsyncJobSpec>,
}

const FIXTURE_HEADER: &str = "x-archway-fixture-stream";
const TOKEN_PATH: &str = "/__archway_oauth_token";
const BULK_DOWNLOAD_PATH: &str = "/__archway_bulk_download";
const MOCK_TOKEN: &str = "fixture-access-token";

fn fixture_path(root: &Path, stream: &str, page: u32) -> std::io::Result<PathBuf> {
    for stem in [format!("{stream}_page{page}"), format!("page{page}")] {
        for ext in ["json", "jsonl", "ndjson"] {
            let path = root.join(format!("{stem}.{ext}"));
            match path.symlink_metadata() {
                Ok(_) => return Ok(path),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => return Err(e),
            }
        }
    }
    Err(std::io::ErrorKind::NotFound.into())
}

fn bulk_fixture(
    bytes: Vec<u8>,
    job: &AsyncJobSpec,
    is_download: bool,
    base: &url::Url,
) -> std::result::Result<Vec<u8>, StatusCode> {
    if is_download {
        if !bytes.trim_ascii_start().starts_with(b"[") {
            return Ok(bytes);
        }
        let rows: Vec<Value> =
            serde_json::from_slice(&bytes).map_err(|_| StatusCode::BAD_REQUEST)?;
        let mut lines = Vec::new();
        for row in rows {
            serde_json::to_writer(&mut lines, &row).map_err(|_| StatusCode::BAD_REQUEST)?;
            lines.push(b'\n');
        }
        return Ok(lines);
    }

    let mut value: Value = serde_json::from_slice(&bytes).map_err(|_| StatusCode::BAD_REQUEST)?;
    let status = crate::spec::field(&value, &job.status_path, true).and_then(crate::spec::scalar);
    if !status.is_some_and(|state| job.done_values.contains(&state)) {
        return Ok(bytes);
    }
    let Some(path) = &job.download_url_path else {
        return Ok(bytes);
    };
    let pointer = format!(
        "/{}",
        path.replace('~', "~0").replace('/', "~1").replace('.', "/")
    );
    if let Some(field) = value.pointer_mut(&pointer)
        && let Some(link) = field.as_str()
        && !link.trim().is_empty()
    {
        if link != "{{mock_download_url}}" {
            let url = base.join(link).map_err(|_| StatusCode::BAD_REQUEST)?;
            let fixture_url = url.origin() == base.origin()
                || (url.path() == BULK_DOWNLOAD_PATH
                    && matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")));
            if !fixture_url {
                return Err(StatusCode::BAD_REQUEST);
            }
        }
        *field = Value::String(format!(
            "{}{BULK_DOWNLOAD_PATH}",
            base.origin().ascii_serialization()
        ));
        return serde_json::to_vec(&value).map_err(|_| StatusCode::BAD_REQUEST);
    }
    Ok(bytes)
}

async fn serve_fixture(
    State(fixtures): State<Arc<Fixtures>>,
    uri: Uri,
    request: HeaderMap,
) -> std::result::Result<impl IntoResponse, StatusCode> {
    let name = request
        .get(FIXTURE_HEADER)
        .and_then(|h| h.to_str().ok())
        .unwrap_or(&fixtures.first);
    if !fixtures.streams.contains_key(name) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let page = {
        let mut pages = fixtures
            .pages
            .lock()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let n = pages.entry(name.to_owned()).or_default();
        *n += 1;
        *n
    };
    let name = name.to_owned();
    tokio::task::spawn_blocking(move || {
        let path = if fixtures.probe_fixture && !request.contains_key(FIXTURE_HEADER) {
            fixtures.root.join("probe.json")
        } else {
            fixture_path(&fixtures.root, &name, page).map_err(|_| StatusCode::NOT_FOUND)?
        };
        let bytes =
            read_regular_file_bounded(&path, ExecutionOptions::default().max_response_bytes)
                .map_err(|_| StatusCode::NOT_FOUND)?;
        let mut headers = HeaderMap::new();
        let stream = &fixtures.streams[&name];
        let bytes = if let Some(job) = &stream.ndjson_job
            && page > 1
            && path.extension().is_some_and(|ext| ext == "json")
        {
            bulk_fixture(bytes, job, uri.path() == BULK_DOWNLOAD_PATH, &fixtures.base)?
        } else {
            bytes
        };
        if let Some(rel) = &stream.link_rel
            && fixture_path(&fixtures.root, &name, page + 1).is_ok()
        {
            let link = format!("</_fixture/{}>; rel=\"{rel}\"", page + 1);
            headers.insert(LINK, link.parse().map_err(|_| StatusCode::BAD_REQUEST)?);
        }
        Ok((headers, bytes))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
}

#[derive(PartialEq)]
struct TableCounts {
    total: u64,
    current: u64,
    distinct: u64,
}

type ChildCounts = BTreeMap<String, TableCounts>;

fn append_children_match(first: &ChildCounts, second: &ChildCounts) -> bool {
    first.len() == second.len()
        && first.iter().all(|(name, a)| {
            second
                .get(name)
                .is_some_and(|b| b.total == 2 * a.total && a.distinct == b.distinct)
        })
}

struct Snapshot {
    rows: TableCounts,
    cursor: Option<String>,
    state_rows: u64,
    child_counts: ChildCounts,
}

async fn snapshot(path: &Path, spec: &RestSourceSpec, dataset: &str) -> Result<Vec<Snapshot>> {
    let path = path.to_owned();
    let dataset = dataset.to_owned();
    let names: Vec<_> = spec
        .streams
        .iter()
        .map(|s| {
            let children: Vec<_> = s
                .child_tables
                .iter()
                .map(|child| child.name.clone())
                .collect();
            (s.name.clone(), children, s.write_disposition)
        })
        .collect();
    tokio::task::spawn_blocking(move || {
        let config = duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)?
            .threads(1)?
            .enable_external_access(false)?
            .enable_autoload_extension(false)?;
        let db = duckdb::Connection::open_with_flags(path, config)?;
        names
            .into_iter()
            .map(|(name, children, disposition)| {
                let current = if disposition == WriteDisposition::Scd2 {
                    " FILTER (WHERE _archway_is_current)"
                } else {
                    ""
                };
                let counts = |name: &str| {
                    db.query_row(
                        &format!("SELECT count(*), count(*){current}, count(DISTINCT _archway_pk){current}
                                  FROM \"{dataset}\".\"{name}\""),
                        [],
                        |r| Ok(TableCounts { total: r.get(0)?, current: r.get(1)?, distinct: r.get(2)? }),
                    )
                };
                let rows = counts(&name)?;
                let child_counts = children
                    .into_iter()
                    .map(|child| counts(&child).map(|pair| (child, pair)))
                    .collect::<duckdb::Result<_>>()?;
                let state_rows = db.query_row(
                    &format!("SELECT rows_total FROM \"{dataset}\"._archway_rest_state WHERE stream_name=?"),
                    [&name],
                    |r| r.get(0),
                )?;
                Ok(Snapshot {
                    rows,
                    cursor: loader::cursor(&db, &dataset, &name)?,
                    state_rows,
                    child_counts,
                })
            })
            .collect()
    })
    .await
    .map_err(|_| RestError::Database)?
}

struct Server(tokio::task::JoinHandle<()>);

impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub async fn test_rest_source_offline(
    spec_path: &Path,
    fixtures_dir: &Path,
) -> Result<OfflineTestReport> {
    let temp = tempfile::tempdir()?;
    let report = test_rest_source_offline_in_dir(spec_path, fixtures_dir, temp.path()).await;
    // Closed here, not dropped, and checked before the report, so a directory that
    // cannot be removed is an error even when the replay itself failed.
    temp.close().map_err(|_| RestError::Io)?;
    report
}

/// [`test_rest_source_offline`] with its DuckDB created inside the existing directory
/// `dir`, which the caller owns and removes.
pub async fn test_rest_source_offline_in_dir(
    spec_path: &Path,
    fixtures_dir: &Path,
    dir: &Path,
) -> Result<OfflineTestReport> {
    let path = dir.canonicalize()?.join("offline.duckdb");
    test_rest_source_offline_at(spec_path, fixtures_dir, &path, "studio").await
}

pub(crate) async fn test_rest_source_offline_at(
    spec_path: &Path,
    fixtures_dir: &Path,
    path: &Path,
    dataset: &str,
) -> Result<OfflineTestReport> {
    refuse_symlink_components(spec_path).map_err(|_| RestError::Io)?;
    refuse_symlink_components(fixtures_dir).map_err(|_| RestError::Io)?;
    let bytes = read_regular_file_bounded(spec_path, 256 * 1024).map_err(|_| RestError::Io)?;
    let mut spec: RestSourceSpec =
        serde_json::from_slice(&bytes).map_err(|_| RestError::Invalid("source JSON"))?;
    spec.validate()?;
    let mut env: BTreeMap<_, _> = spec
        .secret_env_names()
        .into_iter()
        .enumerate()
        .map(|(i, k)| (k.to_owned(), format!("test-offline-placeholder-{i}")))
        .collect();
    env.extend(crate::vars::sample_env(&spec));
    let secrets = crate::vars::secret_env(&spec, &env)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    spec.base_url = format!("http://{}", listener.local_addr()?);
    if let AuthSpec::OAuth2ClientCredentials { token_url, .. }
    | AuthSpec::OAuth2RefreshToken { token_url, .. } = &mut spec.auth
    {
        *token_url = format!("{}{TOKEN_PATH}", spec.base_url);
    }
    let mut streams = BTreeMap::new();
    for s in &mut spec.streams {
        s.headers.insert(FIXTURE_HEADER.into(), s.name.clone());
        let link_rel = match &s.pagination {
            PaginationSpec::LinkHeader { rel } => Some(rel.clone()),
            _ => None,
        };
        if let Some(job) = &mut s.async_job
            && !job.allowed_download_hosts.is_empty()
        {
            job.allowed_download_hosts = vec!["127.0.0.1".into(), "localhost".into()];
        }
        let ndjson_job = s
            .async_job
            .as_ref()
            .filter(|job| {
                job.format == AsyncDownloadFormat::Ndjson && job.download_url_path.is_some()
            })
            .cloned();
        streams.insert(
            s.name.clone(),
            FixtureStream {
                link_rel,
                ndjson_job,
            },
        );
    }
    let fixtures = Arc::new(Fixtures {
        root: fixtures_dir.to_owned(),
        first: spec.streams[0].name.clone(),
        probe_fixture: spec.probe.is_some() && fixtures_dir.join("probe.json").try_exists()?,
        base: url::Url::parse(&spec.base_url).map_err(|_| RestError::Io)?,
        streams,
        pages: Mutex::default(),
    });
    let router = Router::new()
        .route(
            TOKEN_PATH,
            post(|| async {
                Json(json!({"access_token":MOCK_TOKEN,"token_type":"Bearer","expires_in":3600}))
            }),
        )
        .fallback(serve_fixture)
        .with_state(fixtures.clone());
    let _server = Server(tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    }));
    let options = ExecutionOptions {
        allow_loopback_http: true,
        max_retries: 0,
        ..Default::default()
    };
    let probe = RestSourceExecutor::probe(&spec, &env, options).await?;
    let replay = || async {
        fixtures.pages.lock().map_err(|_| RestError::Io)?.clear();
        let receipt = RestSourceExecutor::sync(&spec, &env, path, dataset, options).await?;
        let state = snapshot(path, &spec, dataset).await?;
        Ok::<_, RestError>((receipt, state))
    };
    let (first_sync, first) = replay().await?;
    let (second_sync, second) = replay().await?;
    let mut streams = Vec::new();
    for (idx, (a, b)) in first.iter().zip(&second).enumerate() {
        let stream = &spec.streams[idx];
        let keyed = stream.write_disposition.requires_primary_key();
        let duplicate_merge_keys = if keyed {
            b.rows.current - b.rows.distinct
        } else {
            0
        };
        let expected = match stream.write_disposition {
            WriteDisposition::Append => a.rows.total + second_sync.streams[idx].rows_loaded,
            WriteDisposition::Replace => second_sync.streams[idx].rows_loaded,
            WriteDisposition::Merge | WriteDisposition::InsertOnly | WriteDisposition::Scd2 => {
                a.rows.total
            }
        };
        let cursor_persisted = stream.incremental.as_ref().map(|_| {
            let complete = !first_sync.streams[idx].truncated && a.rows.total > 0;
            a.cursor.is_some() == complete && a.cursor == b.cursor
        });
        let children_passed = match stream.write_disposition {
            WriteDisposition::Append => append_children_match(&a.child_counts, &b.child_counts),
            _ => {
                a.child_counts == b.child_counts
                    && (!keyed || b.child_counts.values().all(|c| c.current == c.distinct))
            }
        };
        let passed = a.rows.total == first_sync.streams[idx].rows_loaded
            && a.state_rows == a.rows.total
            && b.state_rows == b.rows.total
            && b.rows.total == expected
            && (!keyed || a.rows.current == a.rows.distinct)
            && children_passed
            && duplicate_merge_keys == 0
            && cursor_persisted != Some(false);
        streams.push(OfflineStreamReport {
            stream_name: first_sync.streams[idx].stream_name.clone(),
            rows_after_first: a.rows.total,
            rows_after_second: b.rows.total,
            duplicate_merge_keys,
            cursor_persisted,
            passed,
        });
    }
    let mut report = OfflineTestReport {
        passed: streams.iter().all(|s| s.passed),
        probe,
        first_sync,
        second_sync,
        streams,
        secrets_scrubbed: true,
    };
    let text = pretty(&report)?;
    report.secrets_scrubbed = secrets
        .values()
        .map(String::as_str)
        .chain([MOCK_TOKEN])
        .flat_map(secret_variants)
        .all(|v| !text.contains(&v));
    if !report.secrets_scrubbed {
        return Err(RestError::Response(
            "offline receipt failed redaction check",
        ));
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_replay_requires_the_same_child_tables() {
        let counts = |total| TableCounts {
            total,
            current: total,
            distinct: 2,
        };
        let first = ChildCounts::from([("items".into(), counts(3))]);
        let mut second = ChildCounts::from([("items".into(), counts(6))]);
        assert!(append_children_match(&first, &second));
        second.insert("extras".into(), counts(6));
        assert!(!append_children_match(&first, &second));
        second.remove("items");
        assert!(!append_children_match(&first, &second));
        second.clear();
        assert!(!append_children_match(&first, &second));
    }
}
