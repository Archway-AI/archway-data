//! `connect` pre-flight: offline credential/manifest checks plus strictly read-only,
//! SSRF-hardened live probes (parity with Python `archway_sync.connect` and each
//! provider's `live_probe`).
//!
//! Every probe URL is re-validated with [`validate_service_url`] against the provider's
//! host allowlist, redirects are never followed (a `3xx` is a failed probe), bodies are
//! read up to 1 MiB, transport errors collapse to `transport_error` (a `reqwest` error can
//! echo a URL that carries a token, so its text is never surfaced) and every result is
//! scrubbed of every credential value and its encodings.

use std::collections::{BTreeSet, HashMap};
use std::path::Component;
use std::process::Stdio;
use std::sync::LazyLock;
use std::time::Duration;

use archway_data_core::pyfmt::{py_quote, py_quote_plus};
use archway_data_core::{build_scoped_env, refuse_symlink, scrub_json, secret_variants};
use archway_data_manifest::{
    ConnectorKind, ConnectorSpec, DltEntrypoint, Provider, StoreManifest,
    ensure_destination_enabled, urlsplit, validate_service_url, validate_webhook_url,
};
use archway_data_rest::{
    HttpMethod, RestError, RestSourceExecutor, RestSourceSpec, RestStreamSpec,
    probe_shopify_scopes, shopify_scope_handles,
};
use archway_data_sql_source::SqlSourceError;
use regex::Regex;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{Map, Value, json};
use tokio::io::AsyncReadExt;

use crate::NativeSpec;
use crate::error::OpsError;
use crate::http::{MAX_PROBE_BYTES, async_client, read_bounded_json, timeout_duration};

/// Exit code: every selected connector is ready.
pub const CONNECT_EXIT_OK: i32 = 0;
/// Exit code: probe failure, invalid webhook or read-only scope violation.
pub const CONNECT_EXIT_FAILED: i32 = 2;
/// Exit code: missing credentials or a destination that is not yet enabled.
pub const CONNECT_EXIT_MISSING: i32 = 3;

const MAX_DLT_PROBE_OUTPUT: usize = 1024 * 1024;

static RATE_LIMIT_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[0-9]+/[0-9]+$").expect("static regex"));

/// `connect` options.
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectOptions {
    /// Perform live read-only HTTP probes.
    pub live_probe: bool,
    /// Fail when an auditable probe cannot verify a read-only credential.
    pub require_readonly: bool,
    /// Per-request timeout in `(0, 300]` seconds; fractional values are preserved.
    pub timeout_seconds: f64,
    /// Restrict to these connector names (`None` = all).
    pub connectors: Option<Vec<String>>,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        ConnectOptions {
            live_probe: false,
            require_readonly: false,
            timeout_seconds: 15.0,
            connectors: None,
        }
    }
}

/// `connect` report (Python `run_connect_check` document).
#[derive(Debug, Clone, PartialEq)]
pub struct ConnectReport {
    /// `ok`, `missing_credentials`, `destination_not_yet_enabled`, `invalid_webhook_url`,
    /// `probe_failed` or `readonly_scope_violation`.
    pub status: String,
    /// Merchant id.
    pub merchant_id: String,
    /// Whether live probes ran.
    pub live_probe: bool,
    /// Whether read-only verification was required.
    pub require_readonly: bool,
    /// Sorted missing env var names (names only).
    pub missing_env: Vec<String>,
    /// Alert webhook configuration facts (never the URL).
    pub alert_webhook: Option<Value>,
    /// Per-connector entries (scrubbed).
    pub connectors: Vec<Value>,
}

impl ConnectReport {
    /// CLI exit code: `0` ok, `3` missing credentials / destination not enabled, `2` otherwise.
    pub fn exit_code(&self) -> i32 {
        match self.status.as_str() {
            "ok" => CONNECT_EXIT_OK,
            "missing_credentials" | "destination_not_yet_enabled" => CONNECT_EXIT_MISSING,
            _ => CONNECT_EXIT_FAILED,
        }
    }

    /// The report as a JSON object with recursively sorted keys.
    pub fn to_value(&self) -> Value {
        sort_keys(json!({
            "command": "connect",
            "merchant_id": self.merchant_id,
            "status": self.status,
            "live_probe": self.live_probe,
            "require_readonly": self.require_readonly,
            "missing_env": self.missing_env,
            "alert_webhook": self.alert_webhook,
            "connectors": self.connectors,
        }))
    }

    /// The per-connector entry for `name`.
    pub fn connector(&self, name: &str) -> Option<&Value> {
        self.connectors
            .iter()
            .find(|c| c.get("name").and_then(Value::as_str) == Some(name))
    }
}

pub(crate) fn sort_keys(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut items: Vec<(String, Value)> = map.into_iter().collect();
            items.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Object(items.into_iter().map(|(k, v)| (k, sort_keys(v))).collect())
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sort_keys).collect()),
        other => other,
    }
}

/// Every credential value (and its JSON/URL encodings) a report must never contain.
pub fn collect_secret_values(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
) -> Vec<String> {
    let names = crate::source_and_manifest_secrets(manifest);
    let mut out = BTreeSet::new();
    for name in names {
        if let Some(v) = env.get(&name) {
            out.extend(secret_variants(v));
        }
    }
    out.into_iter().collect()
}

fn present(env: &HashMap<String, String>, key: &str) -> bool {
    env.get(key).is_some_and(|v| !v.trim().is_empty())
}

/// Validate credentials (and optionally probe live, read-only) for the selected enabled
/// connectors, before touching any disk state.
pub async fn connect_check(
    manifest: &StoreManifest,
    env: &HashMap<String, String>,
    opts: &ConnectOptions,
) -> Result<ConnectReport, OpsError> {
    if opts.require_readonly && !opts.live_probe {
        return Err(OpsError::InvalidArgument(
            "require_readonly requires live_probe".into(),
        ));
    }
    let timeout = timeout_duration(opts.timeout_seconds)?;
    if let Some(selected) = &opts.connectors {
        for name in selected {
            if manifest.connector(name).is_none() {
                return Err(OpsError::InvalidArgument(format!(
                    "unknown connector: {name:?}"
                )));
            }
        }
    }
    let mut secrets = collect_secret_values(manifest, env);

    let alert_webhook = manifest.alert_webhook_url_env.as_ref().map(|var| {
        let raw = env.get(var).map(|v| v.trim()).unwrap_or("");
        if raw.is_empty() {
            json!({"env_var": var, "configured": false, "valid": true})
        } else {
            secrets.extend(secret_variants(raw));
            let valid = validate_webhook_url("alert_webhook_url", raw).is_ok();
            json!({"env_var": var, "configured": true, "valid": valid})
        }
    });

    let client = if opts.live_probe {
        Some(async_client(timeout)?)
    } else {
        None
    };
    let mut missing_env: Vec<String> = Vec::new();
    let mut entries = Vec::new();
    let mut all_probes_ok = true;
    let mut readonly_violated = false;
    let mut destination_disabled = false;
    for conn in &manifest.connectors {
        if opts
            .connectors
            .as_ref()
            .is_some_and(|sel| !sel.contains(&conn.name))
        {
            continue;
        }
        if !conn.enabled {
            entries.push(json!({"name": conn.name, "provider": conn.provider, "enabled": false, "status": "skipped"}));
            continue;
        }
        let native = NativeSpec::load(conn)?;
        let mut conn_missing: Vec<String> = conn
            .required_env
            .iter()
            .filter(|k| !present(env, k))
            .cloned()
            .collect();
        if let Some(source) = &native {
            for name in source.required_env_names() {
                if !present(env, name) && !conn_missing.iter().any(|key| key == name) {
                    conn_missing.push(name.to_owned());
                }
            }
        }
        for var in &conn_missing {
            if !missing_env.contains(var) {
                missing_env.push(var.clone());
            }
        }
        let dest_ok = ensure_destination_enabled(&conn.destination).is_ok();
        destination_disabled |= !dest_ok;
        let mut entry = Map::new();
        entry.insert("name".into(), json!(conn.name));
        entry.insert("provider".into(), json!(conn.provider));
        entry.insert("enabled".into(), json!(true));
        entry.insert(
            "required_env_present".into(),
            json!(conn_missing.is_empty()),
        );
        entry.insert("missing_env".into(), json!(conn_missing));
        entry.insert("destination_kind".into(), json!(conn.destination.kind()));
        entry.insert("destination_enabled".into(), json!(dest_ok));
        if let Some(client) = &client
            && conn_missing.is_empty()
        {
            let mut probe = if let Some(source) = &native {
                probe_native(conn, source, env, timeout, opts.require_readonly).await
            } else {
                let scoped = conn
                    .required_env
                    .iter()
                    .filter_map(|k| env.get(k).map(|v| (k.clone(), v.clone())))
                    .collect();
                probe_connector(conn, &scoped, client, timeout).await
            };
            scrub_json(&mut probe, &secrets);
            let audit = native.is_some()
                || conn.kind == ConnectorKind::DltSource
                || Provider::parse(&conn.provider).is_some_and(Provider::supports_readonly_audit);
            let ok = probe.get("ok") == Some(&Value::Bool(true));
            if opts.require_readonly
                && audit
                && (ok || probe["error"] == "readonly_scope_violation")
                && probe.get("readonly_verified") != Some(&Value::Bool(true))
            {
                readonly_violated = true;
                entry.insert("readonly_scope_violation".into(), json!(true));
            } else if !ok {
                all_probes_ok = false;
            }
            entry.insert("probe".into(), probe);
        }
        let mut entry = Value::Object(entry);
        scrub_json(&mut entry, &secrets);
        entries.push(entry);
    }

    let webhook_invalid = alert_webhook
        .as_ref()
        .is_some_and(|w| w.get("valid") == Some(&Value::Bool(false)));
    let status = if !missing_env.is_empty() {
        "missing_credentials"
    } else if destination_disabled {
        "destination_not_yet_enabled"
    } else if webhook_invalid {
        "invalid_webhook_url"
    } else if opts.live_probe && !all_probes_ok {
        "probe_failed"
    } else if opts.live_probe && readonly_violated {
        "readonly_scope_violation"
    } else {
        "ok"
    };
    missing_env.sort();
    Ok(ConnectReport {
        status: status.into(),
        merchant_id: manifest.merchant_id.clone(),
        live_probe: opts.live_probe,
        require_readonly: opts.require_readonly,
        missing_env,
        alert_webhook,
        connectors: entries,
    })
}

async fn probe_native(
    conn: &ConnectorSpec,
    source: &NativeSpec,
    env: &HashMap<String, String>,
    timeout: Duration,
    require_readonly: bool,
) -> Value {
    let scoped = source.scoped_env(env);
    let failed = |error: &str| json!({"ok":false, "readonly_verified":false, "readonly_proven":false, "error":error});
    match source {
        NativeSpec::Rest(spec) => {
            // An async job submits its export request (for example a Shopify bulk mutation)
            // with `submit_method`, whatever the stream's own method says.
            let effective = |s: &RestStreamSpec| {
                s.async_job
                    .as_ref()
                    .map_or(s.method, |job| job.submit_method)
            };
            // Without an explicit probe, a connectivity check would start a real export job.
            if spec.probe.is_none() && spec.streams.iter().any(|s| s.async_job.is_some()) {
                return failed("async_job_probe_unsafe");
            }
            let method = spec
                .probe
                .as_ref()
                .map_or_else(|| effective(&spec.streams[0]), |p| p.method);
            // An unverified POST could write. A strict probe must refuse it before transmission.
            if require_readonly && method != HttpMethod::Get {
                return failed("readonly_scope_violation");
            }
            let proven = method == HttpMethod::Get
                && spec.streams.iter().all(|s| effective(s) == HttpMethod::Get);
            let Ok(mut options) = crate::native::try_rest_options(env) else {
                return failed("invalid_async_download_cap");
            };
            options.max_retries = 0;
            options.max_response_bytes = MAX_PROBE_BYTES;
            if spec.probe.as_ref().is_some_and(|probe| {
                probe.method == HttpMethod::Get
                    && probe.path.trim_start_matches('/') == "admin/oauth/access_scopes.json"
            }) {
                let probe = probe_shopify_scopes(spec, &scoped, options);
                return match tokio::time::timeout(timeout, probe).await {
                    Ok(Ok((handles, requests))) => {
                        let mut report = shopify_scope_report(conn, Some(spec), handles, proven);
                        report["requests_made"] = json!(requests);
                        report["readonly_proven"] = report["readonly_verified"].clone();
                        if report["ok"] == Value::Bool(true) {
                            shopify_capability_checks(spec, &scoped, options, timeout, &mut report)
                                .await;
                        }
                        report
                    }
                    Ok(Err(RestError::Response("invalid Shopify access scopes"))) => {
                        failed("invalid_shopify_scopes_response")
                    }
                    Ok(Err(_)) => failed("rest_probe_failed"),
                    Err(_) => failed("probe_timeout"),
                };
            }
            match tokio::time::timeout(timeout, RestSourceExecutor::probe(spec, &scoped, options))
                .await
            {
                Ok(Ok(report)) => json!({
                    "ok":true, "readonly_verified":proven, "readonly_proven":proven,
                    "records_found":report.records_found, "requests_made":report.requests_made
                }),
                Ok(Err(_)) => failed("rest_probe_failed"),
                Err(_) => failed("probe_timeout"),
            }
        }
        NativeSpec::Sql(spec) => {
            match tokio::time::timeout(timeout, archway_data_sql_source::probe(spec, &scoped)).await
            {
                Ok(Ok(())) => json!({"ok":true, "readonly_verified":true, "readonly_proven":true}),
                Ok(Err(SqlSourceError::NotReadOnly)) => failed("readonly_scope_violation"),
                Ok(Err(SqlSourceError::InvalidDsn)) => failed("invalid_sql_dsn"),
                Ok(Err(SqlSourceError::Timeout)) | Err(_) => failed("probe_timeout"),
                Ok(Err(_)) => failed("sql_probe_failed"),
            }
        }
    }
}

/// Shopify `2026-10` Admin GraphQL access contract for one stream.
///
/// `any_of` lists OAuth scopes that each grant the stream on their own. Some roots are also
/// gated at runtime by a staff/admin permission or a field-level grant that
/// `access_scopes.json` cannot show. Those carry a read-only `first: 1` capability query.
#[derive(Clone, Copy)]
struct ShopifyCapability {
    any_of: &'static [&'static str],
    admin_permission: Option<&'static str>,
    check: Option<CapabilityQuery>,
}

#[derive(Clone, Copy)]
struct CapabilityQuery {
    root: &'static str,
    query: &'static str,
}

const SHOPIFY_GRAPHQL_PATH: &str = "/admin/api/2026-10/graphql.json";
const ORDERS: &[&str] = &["read_orders"];
const ALL_ORDERS: &[&str] = &["read_all_orders"];
// Shopify 2026-10: "Required access: read_locations access scope or read_markets_home
// access scope."
const LOCATIONS: &[&str] = &["read_locations", "read_markets_home"];
const ABANDONED_CHECKOUTS_CHECK: CapabilityQuery = CapabilityQuery {
    root: "abandonedCheckouts",
    query: "query ArchwayCapabilityAbandonedCheckouts { abandonedCheckouts(first: 1) { nodes { id } } }",
};
const LOCATIONS_CHECK: CapabilityQuery = CapabilityQuery {
    root: "locations",
    query: "query ArchwayCapabilityLocations { locations(first: 1) { nodes { legacyResourceId name } } }",
};

fn shopify_stream_capability(stream: &str) -> Option<ShopifyCapability> {
    let plain = |any_of| ShopifyCapability {
        any_of,
        admin_permission: None,
        check: None,
    };
    Some(match stream {
        "orders"
        | "order_line_items"
        | "order_shipping_lines"
        | "order_sales_agreements"
        | "order_sales"
        | "refunds"
        | "order_line_refunds"
        | "order_adjustments"
        | "refund_shipping_lines"
        | "transactions"
        | "fulfillments"
        | "order_discount_codes" => plain(ORDERS),
        "customers" => plain(&["read_customers"]),
        "products" | "product_variants" | "collections" => plain(&["read_products"]),
        "inventory_items" | "inventory_levels" => plain(&["read_inventory"]),
        "locations" => ShopifyCapability {
            check: Some(LOCATIONS_CHECK),
            ..plain(LOCATIONS)
        },
        // abandonedCheckouts needs read_orders. Shopify has no read_checkouts scope.
        "abandoned_checkouts" | "checkouts" => ShopifyCapability {
            any_of: ORDERS,
            admin_permission: Some("manage_abandoned_checkouts"),
            check: Some(ABANDONED_CHECKOUTS_CHECK),
        },
        _ => return None,
    })
}

/// Every `(stream, capability)` the connector needs, in a stable order.
fn required_shopify_capabilities(
    conn: &ConnectorSpec,
    source: Option<&RestSourceSpec>,
) -> Vec<(String, ShopifyCapability)> {
    let mut required: Vec<(String, ShopifyCapability)> = Vec::new();
    if let Some(spec) = source {
        for stream in &spec.streams {
            let names = std::iter::once(stream.name.as_str())
                .chain(stream.child_tables.iter().map(|c| c.name.as_str()));
            for name in names {
                if let Some(capability) = shopify_stream_capability(name) {
                    required.push((name.to_owned(), capability));
                }
            }
        }
    } else {
        // The packaged connector exposes order windows but no stream list.
        required.push((
            "orders".into(),
            shopify_stream_capability("orders").unwrap(),
        ));
    }
    let bulk = conn.provider == "shopify_bulk"
        || source.is_some_and(|spec| {
            spec.name == "shopify_bulk" || spec.streams.iter().any(|s| s.async_job.is_some())
        });
    let initial = match source {
        Some(spec) => spec
            .streams
            .iter()
            .find(|s| s.name == "orders")
            .and_then(|s| s.incremental.as_ref())
            .and_then(|cursor| cursor.initial_value.as_deref()),
        None => conn
            .incremental
            .get("created_at_min")
            .and_then(Value::as_str),
    };
    let initial_date = initial.and_then(|timestamp| {
        chrono::DateTime::parse_from_rfc3339(timestamp)
            .map(|dt| dt.naive_utc().date())
            .or_else(|_| {
                chrono::NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%dT%H:%M:%S%.f")
                    .map(|dt| dt.date())
            })
            .ok()
    });
    let today = chrono::Utc::now().date_naive();
    let historical = [conn.backfill.start_date, initial_date]
        .into_iter()
        .flatten()
        .any(|start| today.signed_duration_since(start).num_days() > 60);
    if bulk || historical {
        // Orders older than 60 days need both read_orders and read_all_orders.
        for any_of in [ORDERS, ALL_ORDERS] {
            required.push((
                "orders".into(),
                ShopifyCapability {
                    any_of,
                    admin_permission: None,
                    check: None,
                },
            ));
        }
    }
    let mut seen = BTreeSet::new();
    required.retain(|(stream, capability)| seen.insert((stream.clone(), capability.any_of)));
    required.sort_by(|a, b| (&a.0, a.1.any_of).cmp(&(&b.0, b.1.any_of)));
    required
}

fn shopify_scope_report(
    conn: &ConnectorSpec,
    source: Option<&RestSourceSpec>,
    handles: Vec<String>,
    readonly_methods: bool,
) -> Value {
    let records_found = handles.len();
    let granted: BTreeSet<_> = handles.into_iter().collect();
    let mut missing_capabilities = Vec::new();
    let mut satisfied_alternatives = Vec::new();
    let mut missing_scopes = BTreeSet::new();
    for (stream, capability) in required_shopify_capabilities(conn, source) {
        let satisfied_by: Vec<_> = capability
            .any_of
            .iter()
            .filter(|scope| granted.contains(**scope))
            .collect();
        if satisfied_by.is_empty() {
            // Older callers read missing_scopes. Report the primary scope of each gap.
            missing_scopes.insert(capability.any_of[0]);
            missing_capabilities.push(json!({
                "stream": stream,
                "required_any_of": capability.any_of,
                "admin_permission": capability.admin_permission,
            }));
        } else if capability.any_of.len() > 1 {
            satisfied_alternatives.push(json!({
                "stream": stream,
                "required_any_of": capability.any_of,
                "satisfied_by": satisfied_by,
            }));
        }
    }
    let writes: Vec<_> = granted
        .iter()
        .filter(|handle| {
            let name = handle.to_ascii_lowercase();
            name.starts_with("write_") || name.contains("_write_")
        })
        .collect();
    let mut report = json!({
        "ok": missing_capabilities.is_empty(),
        "http_status": 200,
        "readonly_verified": readonly_methods && writes.is_empty(),
        "write_scopes": writes,
        "granted_scopes": granted,
        "missing_scopes": missing_scopes,
        "missing_capabilities": missing_capabilities,
        "satisfied_alternatives": satisfied_alternatives,
        "capability_checks": [],
        "total_scopes": granted.len(),
        "records_found": records_found,
    });
    if !missing_capabilities.is_empty() {
        report["error"] = json!("missing_shopify_scopes");
    }
    report
}

/// Run the read-only `first: 1` GraphQL capability queries for streams whose access
/// depends on an admin permission or field grant that `access_scopes.json` cannot show.
/// Each query is a fixed `query` literal (never a mutation) sent through the source's own
/// transport, so auth, URL guards and the response cap match the real sync.
async fn shopify_capability_checks(
    spec: &RestSourceSpec,
    env: &std::collections::BTreeMap<String, String>,
    options: archway_data_rest::ExecutionOptions,
    timeout: Duration,
    report: &mut Value,
) {
    let mut checks: Vec<(&str, ShopifyCapability, CapabilityQuery)> = Vec::new();
    for stream in &spec.streams {
        if let Some(capability) = shopify_stream_capability(&stream.name)
            && let Some(check) = capability.check
            && !checks.iter().any(|(_, _, c)| c.root == check.root)
        {
            checks.push((stream.name.as_str(), capability, check));
        }
    }
    checks.sort_by_key(|(stream, ..)| *stream);
    let mut results = Vec::new();
    let mut requests = 0;
    let mut verdict: Option<&str> = None;
    for (stream, capability, check) in checks {
        debug_assert!(check.query.starts_with("query ") && !check.query.contains("mutation"));
        let mut probe_spec = spec.clone();
        probe_spec.probe = Some(archway_data_rest::ProbeSpec {
            path: SHOPIFY_GRAPHQL_PATH.into(),
            method: HttpMethod::Post,
            body: Some(json!({"query": check.query})),
            records_path: format!("data.{}.nodes", check.root),
            ..Default::default()
        });
        let outcome = tokio::time::timeout(
            timeout,
            RestSourceExecutor::probe(&probe_spec, env, options),
        )
        .await;
        let error = match outcome {
            Ok(Ok(probe)) => {
                requests += probe.requests_made;
                None
            }
            // Shopify answers a missing grant with HTTP 200 and GraphQL `ACCESS_DENIED`. Only
            // that allowlisted code is a denial; throttling and other errors are failures.
            Ok(Err(RestError::Response("GraphQL ACCESS_DENIED"))) => {
                requests += 1;
                Some("access_denied")
            }
            Ok(Err(RestError::Response("GraphQL THROTTLED"))) => {
                requests += 1;
                Some("graphql_throttled")
            }
            Ok(Err(RestError::Response("API returned errors"))) => {
                requests += 1;
                Some("graphql_error")
            }
            Ok(Err(RestError::Response(_))) => {
                requests += 1;
                Some("invalid_graphql_response")
            }
            Ok(Err(RestError::Http(_))) => {
                requests += 1;
                Some("http_status")
            }
            Ok(Err(_)) => Some("graphql_probe_failed"),
            Err(_) => Some("probe_timeout"),
        };
        let mut result = json!({
            "stream": stream,
            "query_root": check.root,
            "admin_permission": capability.admin_permission,
            "ok": error.is_none(),
        });
        if let Some(error) = error {
            result["error"] = json!(error);
            verdict = match (verdict, error) {
                (_, "access_denied") | (Some("shopify_capability_denied"), _) => {
                    Some("shopify_capability_denied")
                }
                _ => Some("shopify_capability_probe_failed"),
            };
        }
        results.push(result);
    }
    report["capability_checks"] = Value::Array(results);
    if let Some(total) = report["requests_made"].as_u64() {
        report["requests_made"] = json!(total + requests);
    }
    if let Some(error) = verdict {
        report["ok"] = json!(false);
        report["error"] = json!(error);
    }
}

/// Why a probe could not produce a provider verdict.
enum Fail {
    /// Network / TLS / timeout failure.
    Transport,
    /// Local refusal (URL guard, malformed header value, ...).
    Refused,
}

type ProbeResult = Result<Value, Fail>;

async fn probe_connector(
    conn: &ConnectorSpec,
    env: &HashMap<String, String>,
    client: &reqwest::Client,
    timeout: Duration,
) -> Value {
    if conn.kind == ConnectorKind::DltSource {
        return probe_dlt_source(conn, env, timeout).await;
    }
    let ctx = Ctx { conn, env, client };
    let outcome = match Provider::parse(&conn.provider) {
        Some(Provider::Shopify) => ctx.shopify().await,
        Some(Provider::Klaviyo) => ctx.klaviyo().await,
        Some(Provider::MetaAds) => ctx.meta_ads().await,
        Some(Provider::Stripe) => ctx.stripe().await,
        Some(Provider::GoogleAds) => ctx.google_ads().await,
        Some(Provider::Recharge) => ctx.recharge().await,
        Some(Provider::Gorgias) => ctx.gorgias().await,
        Some(Provider::Okendo) => ctx.okendo().await,
        Some(Provider::SearchConsole) => ctx.search_console().await,
        Some(Provider::BigQueryExport) => ctx.bigquery_export().await,
        Some(Provider::Judgeme) => ctx.judgeme().await,
        Some(Provider::Richpanel) => ctx.richpanel().await,
        Some(Provider::Postgres) => {
            Ok(crate::postgres_probe::probe_postgres(conn, env, timeout).await)
        }
        Some(Provider::DltSource) | None => Ok(json!({"ok": true, "mode": "env_only"})),
    };
    match outcome {
        Ok(v) => v,
        Err(Fail::Transport) => json!({"ok": false, "error": "transport_error"}),
        Err(Fail::Refused) => json!({"ok": false, "error": "probe_error"}),
    }
}

fn header(
    name: &'static str,
    value: &str,
    sensitive: bool,
) -> Result<(HeaderName, HeaderValue), Fail> {
    let mut v = HeaderValue::from_str(value).map_err(|_| Fail::Refused)?;
    v.set_sensitive(sensitive);
    Ok((HeaderName::from_static(name), v))
}

fn headers(pairs: Vec<(HeaderName, HeaderValue)>) -> HeaderMap {
    let mut map = HeaderMap::new();
    map.insert(
        reqwest::header::ACCEPT,
        HeaderValue::from_static("application/json"),
    );
    for (k, v) in pairs {
        map.insert(k, v);
    }
    map
}

fn query(params: &[(&str, &str)]) -> String {
    let parts: Vec<String> = params
        .iter()
        .map(|(k, v)| format!("{}={}", py_quote_plus(k), py_quote_plus(v)))
        .collect();
    format!("?{}", parts.join("&"))
}

fn guard(
    label: &str,
    url: &str,
    hosts: Option<&[&str]>,
    suffix: Option<&str>,
) -> Result<String, Fail> {
    validate_service_url(label, url, hosts, suffix).map_err(|_| Fail::Refused)
}

async fn send(rb: reqwest::RequestBuilder) -> Result<reqwest::Response, Fail> {
    rb.send().await.map_err(|_| Fail::Transport)
}

/// `(status, bounded JSON object when status == 200)` — Python `bearer_get` shape.
async fn get_json(
    client: &reqwest::Client,
    url: String,
    h: HeaderMap,
) -> Result<(u16, Option<Map<String, Value>>), Fail> {
    let resp = send(client.get(url).headers(h)).await?;
    let status = resp.status().as_u16();
    let payload = if status == 200 {
        read_bounded_json(resp).await
    } else {
        None
    };
    Ok((status, payload))
}

struct Ctx<'a> {
    conn: &'a ConnectorSpec,
    env: &'a HashMap<String, String>,
    client: &'a reqwest::Client,
}

impl Ctx<'_> {
    fn inc(&self, key: &str) -> Option<&str> {
        self.conn.incremental.get(key).and_then(Value::as_str)
    }

    fn secret(&self, key: &str) -> String {
        self.env
            .get(key)
            .map(|v| v.trim().to_string())
            .unwrap_or_default()
    }

    async fn shopify(&self) -> ProbeResult {
        let base = guard(
            "shopify.shop_url",
            self.inc("shop_url").unwrap_or(""),
            None,
            Some(".myshopify.com"),
        )?;
        let token = self.secret("SHOPIFY_ADMIN_ACCESS_TOKEN");
        let h = headers(vec![header("x-shopify-access-token", &token, true)?]);
        let resp = send(
            self.client
                .get(format!("{base}/admin/oauth/access_scopes.json"))
                .headers(h),
        )
        .await?;
        let status = resp.status().as_u16();
        if status != 200 {
            return Ok(
                json!({"ok": false, "http_status": status, "readonly_verified": false, "error": "shopify_probe_failed"}),
            );
        }
        let invalid = json!({"ok": false, "http_status": 200, "readonly_verified": false, "error": "invalid_shopify_scopes_response"});
        let Some(payload) = read_bounded_json(resp).await else {
            return Ok(invalid);
        };
        let Ok(handles) = shopify_scope_handles(&Value::Object(payload)) else {
            return Ok(invalid);
        };
        Ok(shopify_scope_report(self.conn, None, handles, true))
    }

    async fn klaviyo(&self) -> ProbeResult {
        let base = guard(
            "klaviyo.api_base_url",
            self.inc("api_base_url")
                .unwrap_or("https://a.klaviyo.com/api"),
            Some(&["a.klaviyo.com"]),
            None,
        )?;
        let key = self.secret("KLAVIYO_API_KEY");
        let h = headers(vec![
            header("authorization", &format!("Klaviyo-API-Key {key}"), true)?,
            header("revision", self.inc("api_revision").unwrap_or(""), false)?,
        ]);
        // Klaviyo's `/api/metrics/` endpoint rejects `page[size]` with HTTP 400
        // ("'page_size' is not a valid field for the resource 'metric'.").
        let resp = send(self.client.get(format!("{base}/metrics/")).headers(h)).await?;
        let status = resp.status().as_u16();
        Ok(json!({"ok": status == 200, "http_status": status}))
    }

    async fn meta_ads(&self) -> ProbeResult {
        let base = guard(
            "meta_ads.probe_base_url",
            self.inc("probe_base_url")
                .unwrap_or("https://graph.facebook.com"),
            Some(&["graph.facebook.com"]),
            None,
        )?;
        let token = self.secret("META_ADS_ACCESS_TOKEN");
        let acct = &self.conn.account_id;
        let act = if acct.starts_with("act_") {
            acct.clone()
        } else {
            format!("act_{acct}")
        };
        let url = format!(
            "{base}/{}/{}{}",
            py_quote(self.inc("api_version").unwrap_or(""), ""),
            py_quote(&act, ""),
            query(&[("fields", "id,account_status,currency")])
        );
        let h = headers(vec![header(
            "authorization",
            &format!("Bearer {token}"),
            true,
        )?]);
        let (status, payload) = get_json(self.client, url, h).await?;
        let mut out = json!({"ok": status == 200, "http_status": status});
        if let Some(currency) = payload
            .as_ref()
            .and_then(|p| p.get("currency"))
            .and_then(Value::as_str)
        {
            out["currency"] = json!(currency);
        }
        Ok(out)
    }

    async fn stripe(&self) -> ProbeResult {
        let base = guard(
            "stripe.base_url",
            self.inc("base_url").unwrap_or("https://api.stripe.com/v1"),
            Some(&["api.stripe.com"]),
            None,
        )?;
        let key = self.secret("STRIPE_API_KEY");
        let mut pairs = vec![header("authorization", &format!("Bearer {key}"), true)?];
        if let Some(acct) = self.inc("stripe_account").filter(|s| !s.is_empty()) {
            pairs.push(header("stripe-account", acct, false)?);
        }
        if let Some(ver) = self.inc("stripe_version").filter(|s| !s.is_empty()) {
            pairs.push(header("stripe-version", ver, false)?);
        }
        let url = format!("{base}/balance_transactions{}", query(&[("limit", "1")]));
        let resp = send(self.client.get(url).headers(headers(pairs))).await?;
        let status = resp.status().as_u16();
        Ok(json!({"ok": status == 200, "http_status": status}))
    }

    async fn oauth_refresh(
        &self,
        token_url: &str,
        client_id: &str,
        secret: &str,
        refresh: &str,
    ) -> Result<(u16, Option<Map<String, Value>>), Fail> {
        let url = guard(
            "oauth.token_url",
            token_url,
            Some(&["oauth2.googleapis.com"]),
            None,
        )?;
        let body = format!(
            "grant_type=refresh_token&client_id={}&client_secret={}&refresh_token={}",
            py_quote_plus(client_id),
            py_quote_plus(secret),
            py_quote_plus(refresh)
        );
        let mut h = headers(vec![]);
        h.insert(
            reqwest::header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        let resp = send(self.client.post(url).headers(h).body(body)).await?;
        let status = resp.status().as_u16();
        let payload = if status == 200 {
            read_bounded_json(resp).await
        } else {
            None
        };
        Ok((status, payload))
    }

    async fn google_ads(&self) -> ProbeResult {
        let token_url = self
            .inc("token_url")
            .unwrap_or("https://oauth2.googleapis.com/token");
        let (status, payload) = self
            .oauth_refresh(
                token_url,
                &self.secret("GOOGLE_ADS_CLIENT_ID"),
                &self.secret("GOOGLE_ADS_CLIENT_SECRET"),
                &self.secret("GOOGLE_ADS_REFRESH_TOKEN"),
            )
            .await?;
        let has_token = payload
            .as_ref()
            .and_then(|p| p.get("access_token"))
            .and_then(Value::as_str)
            .is_some_and(|t| !t.is_empty());
        Ok(
            json!({"ok": status == 200 && has_token, "http_status": status, "oauth_refresh_verified": has_token}),
        )
    }

    /// Python `google_bearer`: a bearer token (never surfaced) plus facts about its origin.
    async fn google_bearer(
        &self,
        prefix: &str,
    ) -> Result<(Option<String>, Map<String, Value>), Fail> {
        let mut facts = Map::new();
        let access = self.secret(&format!("{prefix}_ACCESS_TOKEN"));
        if !access.is_empty() {
            facts.insert("auth_mode".into(), json!("access_token"));
            return Ok((Some(access), facts));
        }
        facts.insert("auth_mode".into(), json!("oauth_refresh"));
        let (id, secret, refresh) = (
            self.secret(&format!("{prefix}_CLIENT_ID")),
            self.secret(&format!("{prefix}_CLIENT_SECRET")),
            self.secret(&format!("{prefix}_REFRESH_TOKEN")),
        );
        if id.is_empty() || secret.is_empty() || refresh.is_empty() {
            facts.insert("oauth_refresh_verified".into(), json!(false));
            facts.insert("error".into(), json!("credentials_incomplete"));
            return Ok((None, facts));
        }
        let token_url = self
            .inc("token_url")
            .unwrap_or("https://oauth2.googleapis.com/token");
        let (status, payload) = self
            .oauth_refresh(token_url, &id, &secret, &refresh)
            .await?;
        let token = payload
            .as_ref()
            .and_then(|p| p.get("access_token"))
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty() && t.is_ascii() && !t.chars().any(char::is_whitespace))
            .map(str::to_string);
        facts.insert("oauth_refresh_verified".into(), json!(token.is_some()));
        facts.insert("token_http_status".into(), json!(status));
        Ok((token, facts))
    }

    async fn bearer_probe(
        &self,
        prefix: &str,
        url: String,
        mut extra: Map<String, Value>,
    ) -> ProbeResult {
        let (token, facts) = self.google_bearer(prefix).await?;
        let Some(token) = token else {
            let mut out = Map::new();
            out.insert("ok".into(), json!(false));
            out.extend(facts);
            return Ok(Value::Object(out));
        };
        let h = headers(vec![header(
            "authorization",
            &format!("Bearer {token}"),
            true,
        )?]);
        let (status, payload) = get_json(self.client, url, h).await?;
        let mut out = Map::new();
        out.insert("ok".into(), json!(status == 200 && payload.is_some()));
        out.insert("http_status".into(), json!(status));
        out.append(&mut extra);
        out.extend(facts);
        Ok(Value::Object(out))
    }

    async fn search_console(&self) -> ProbeResult {
        let base = guard(
            "search_console.base_url",
            self.inc("base_url")
                .unwrap_or("https://searchconsole.googleapis.com/webmasters/v3"),
            Some(&["searchconsole.googleapis.com"]),
            None,
        )?;
        self.bearer_probe("GSC", format!("{base}/sites"), Map::new())
            .await
    }

    async fn bigquery_export(&self) -> ProbeResult {
        let base = guard(
            "bigquery_export.base_url",
            self.inc("base_url")
                .unwrap_or("https://bigquery.googleapis.com/bigquery/v2"),
            Some(&["bigquery.googleapis.com"]),
            None,
        )?;
        // Metadata-only tables.list: zero bytes billed, never jobs.query.
        let url = format!(
            "{base}/projects/{}/datasets/{}/tables{}",
            py_quote(self.inc("source_project").unwrap_or(""), ""),
            py_quote(self.inc("source_dataset").unwrap_or(""), ""),
            query(&[("maxResults", "1")])
        );
        let mut extra = Map::new();
        extra.insert("api".into(), json!("tables.list"));
        self.bearer_probe("BIGQUERY_EXPORT", url, extra).await
    }

    async fn recharge(&self) -> ProbeResult {
        let base = guard(
            "recharge.base_url",
            self.inc("base_url")
                .unwrap_or("https://api.rechargeapps.com"),
            Some(&["api.rechargeapps.com"]),
            None,
        )?;
        let h = headers(vec![
            header(
                "x-recharge-access-token",
                &self.secret("RECHARGE_API_TOKEN"),
                true,
            )?,
            header(
                "x-recharge-version",
                self.inc("api_version").unwrap_or("2021-11"),
                false,
            )?,
        ]);
        let resp = send(
            self.client
                .get(format!("{base}/customers{}", query(&[("limit", "1")])))
                .headers(h),
        )
        .await?;
        let status = resp.status().as_u16();
        let ok = status == 200 && read_bounded_json(resp).await.is_some();
        Ok(json!({"ok": ok, "http_status": status}))
    }

    async fn gorgias(&self) -> ProbeResult {
        let raw = self.inc("base_url").unwrap_or("");
        if !raw.ends_with('/') {
            return Err(Fail::Refused);
        }
        let base = guard("gorgias.base_url", raw, None, Some(".gorgias.com"))? + "/";
        let url = format!("{base}tickets{}", query(&[("limit", "1")]));
        let rb = self.client.get(url).headers(headers(vec![])).basic_auth(
            self.secret("GORGIAS_API_LOGIN"),
            Some(self.secret("GORGIAS_API_KEY")),
        );
        let resp = send(rb).await?;
        let status = resp.status().as_u16();
        let limit = ["x-gorgias-account-api-call-limit", "x-ratelimit-limit"]
            .iter()
            .filter_map(|h| resp.headers().get(*h).and_then(|v| v.to_str().ok()))
            .find(|v| !v.is_empty())
            .filter(|v| v.len() <= 32 && RATE_LIMIT_RE.is_match(v))
            .map(str::to_string);
        let ok = status == 200 && read_bounded_json(resp).await.is_some();
        let mut out = json!({"ok": ok, "http_status": status});
        if let Some(limit) = limit {
            out["rate_limit"] = json!(limit);
        }
        Ok(out)
    }

    async fn okendo(&self) -> ProbeResult {
        let base = guard(
            "okendo.base_url",
            self.inc("base_url").unwrap_or("https://api.okendo.io/v1"),
            Some(&["api.okendo.io"]),
            None,
        )?;
        let mut pairs = Vec::new();
        match self.env.get("OKENDO_API_KEY").filter(|k| !k.is_empty()) {
            Some(key) => pairs.push(header("authorization", key, true)?),
            None => {
                let public = self
                    .conn
                    .incremental
                    .get("allow_public_reviews")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if !public {
                    return Ok(json!({"ok": false, "error": "missing_credentials"}));
                }
            }
        }
        let url = format!(
            "{base}/stores/{}/reviews{}",
            py_quote(&self.conn.account_id, ""),
            query(&[("limit", "1")])
        );
        let (status, payload) = get_json(self.client, url, headers(pairs)).await?;
        let ok = payload.is_some_and(|p| p.get("reviews").is_some_and(Value::is_array));
        Ok(json!({"ok": ok, "http_status": status}))
    }

    async fn judgeme(&self) -> ProbeResult {
        let base = guard(
            "judgeme.base_url",
            self.inc("base_url")
                .unwrap_or("https://api.judge.me/api/v1"),
            None,
            None,
        )?;
        let host = urlsplit(&base)
            .ok()
            .and_then(|u| u.hostname())
            .unwrap_or_default()
            .to_lowercase();
        let loopback = matches!(host.as_str(), "127.0.0.1" | "::1" | "localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if !loopback && host != "judge.me" && !host.ends_with(".judge.me") {
            return Err(Fail::Refused);
        }
        // Judge.me authenticates by query string; the URL never leaves this function.
        let token = self.secret("JUDGEME_API_TOKEN");
        let url = format!(
            "{base}/reviews{}",
            query(&[
                ("shop_domain", self.inc("shop_domain").unwrap_or("")),
                ("per_page", "1"),
                ("api_token", &token)
            ])
        );
        let (status, payload) = get_json(self.client, url, headers(vec![])).await?;
        Ok(json!({"ok": status == 200 && payload.is_some(), "http_status": status}))
    }

    async fn richpanel(&self) -> ProbeResult {
        let base = guard(
            "richpanel.base_url",
            self.inc("base_url")
                .unwrap_or("https://api.richpanel.com/v1"),
            Some(&["api.richpanel.com"]),
            None,
        )?;
        let h = headers(vec![header(
            "x-richpanel-key",
            &self.secret("RICHPANEL_API_KEY"),
            true,
        )?]);
        let (status, payload) = get_json(
            self.client,
            format!("{base}/tickets{}", query(&[("limit", "1")])),
            h,
        )
        .await?;
        Ok(json!({"ok": status == 200 && payload.is_some(), "http_status": status}))
    }
}

fn dlt_refused() -> Value {
    json!({"ok": false, "mode": "probe", "error": "probe_refused", "readonly_verified": false})
}

fn dlt_entrypoint_argv(conn: &ConnectorSpec) -> Option<Vec<String>> {
    let source = conn.source.as_ref()?;
    let mut argv = vec![
        conn.venv_python.to_string_lossy().into_owned(),
        "-I".into(),
        "-B".into(),
    ];
    match &source.entrypoint {
        DltEntrypoint::Module { module } => {
            let ok = module.is_ascii()
                && module.split('.').all(|p| {
                    p.chars()
                        .next()
                        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                        && p.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                });
            if !ok {
                return None;
            }
            argv.extend(["-m".to_string(), module.clone()]);
        }
        DltEntrypoint::Script { path } => {
            if !path.is_absolute()
                || path.components().any(|c| matches!(c, Component::ParentDir))
                || path.extension().is_none_or(|e| e != "py")
                || path.ancestors().any(|p| refuse_symlink(p).is_err())
                || !std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_file())
            {
                return None;
            }
            argv.push(path.to_string_lossy().into_owned());
        }
    }
    for token in &source.probe_args {
        if token.contains('{') || token.contains('}') || token.contains('\0') {
            return None;
        }
        argv.push(token.clone());
    }
    Some(argv)
}

/// Python `_last_json_line`: the last JSON object line among the final 200 lines.
fn last_json_line(text: &str) -> Option<Map<String, Value>> {
    let lines: Vec<&str> = text.trim().lines().collect();
    let start = lines.len().saturating_sub(200);
    lines[start..].iter().rev().find_map(|line| {
        let line = line.trim();
        if !(line.starts_with('{') && line.ends_with('}')) || line.len() > MAX_DLT_PROBE_OUTPUT {
            return None;
        }
        match serde_json::from_str::<Value>(line) {
            Ok(Value::Object(m)) => Some(m),
            _ => None,
        }
    })
}

async fn probe_dlt_source(
    conn: &ConnectorSpec,
    env: &HashMap<String, String>,
    requested: Duration,
) -> Value {
    let Some(source) = conn.source.as_ref() else {
        return dlt_refused();
    };
    if source.probe_args.is_empty() {
        return json!({"ok": true, "mode": "env_only", "readonly_verified": source.readonly_asserted});
    }
    let Some(argv) = dlt_entrypoint_argv(conn) else {
        return dlt_refused();
    };
    let configured = Duration::from_secs(u64::from(conn.timeout_seconds));
    // Keep a positive fractional request (e.g. 0.2s from connect); never inflate it.
    let timeout = if requested.is_zero() {
        configured
    } else {
        requested.min(configured)
    };
    // Baseline variables (PATH, HOME, locale) come from this process; credentials only from the caller.
    let mut parent: HashMap<String, String> = std::env::vars()
        .filter(|(k, _)| !conn.required_env.contains(k))
        .collect();
    parent.extend(
        env.iter()
            .filter(|(k, _)| conn.required_env.contains(k))
            .map(|(k, v)| (k.clone(), v.clone())),
    );
    let Ok(scoped) = build_scoped_env(&conn.required_env, &parent) else {
        return dlt_refused();
    };
    let mut cmd = tokio::process::Command::new(&argv[0]);
    cmd.args(&argv[1..])
        .env_clear()
        .envs(&scoped)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let Ok(mut child) = cmd.spawn() else {
        return json!({"ok": false, "mode": "probe", "error": "probe_spawn_failed", "readonly_verified": false});
    };
    let run = async {
        let mut out = Vec::new();
        if let Some(stdout) = child.stdout.take() {
            let _ = stdout
                .take(MAX_DLT_PROBE_OUTPUT as u64 * 4)
                .read_to_end(&mut out)
                .await;
        }
        let status = child.wait().await;
        (out, status)
    };
    let (out, status) = match tokio::time::timeout(timeout, run).await {
        Ok(r) => r,
        Err(_) => {
            return json!({"ok": false, "mode": "probe", "error": "probe_timeout", "readonly_verified": false});
        }
    };
    let Ok(status) = status else {
        return dlt_refused();
    };
    let code = status.code().unwrap_or_else(|| {
        use std::os::unix::process::ExitStatusExt;
        -status.signal().unwrap_or(1)
    });
    let payload = last_json_line(&String::from_utf8_lossy(&out));
    let ok = code == 0
        && payload
            .as_ref()
            .is_some_and(|p| p.get("ok").is_none_or(|v| v == &Value::Bool(true)));
    json!({
        "ok": ok,
        "mode": "probe",
        "returncode": code,
        "readonly_verified": payload.as_ref().is_some_and(|p| p.get("readonly_verified") == Some(&Value::Bool(true))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_json_line_picks_final_object() {
        let text =
            "noise\n{\"ok\": true}\n[1]\n{\"ok\": false, \"readonly_verified\": true}\ntrailer\n";
        let m = last_json_line(text).unwrap();
        assert_eq!(m.get("ok"), Some(&Value::Bool(false)));
        assert!(last_json_line("nothing here").is_none());
    }

    #[test]
    fn query_matches_requests_encoding() {
        assert_eq!(
            query(&[("page[size]", "1"), ("fields", "id,currency")]),
            "?page%5Bsize%5D=1&fields=id%2Ccurrency"
        );
    }

    #[test]
    fn exit_codes() {
        let mut r = ConnectReport {
            status: "ok".into(),
            merchant_id: "m".into(),
            live_probe: false,
            require_readonly: false,
            missing_env: vec![],
            alert_webhook: None,
            connectors: vec![],
        };
        assert_eq!(r.exit_code(), 0);
        for (s, code) in [
            ("missing_credentials", 3),
            ("destination_not_yet_enabled", 3),
            ("probe_failed", 2),
            ("readonly_scope_violation", 2),
            ("invalid_webhook_url", 2),
        ] {
            r.status = s.into();
            assert_eq!(r.exit_code(), code, "{s}");
        }
    }
}
