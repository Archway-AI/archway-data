//! Provider adapters: closed incremental key sets, canonical scopes, binding rules and
//! native CLI argument builders for all 13 packaged providers plus `dlt_source`.
//!
//! Each function is a line-by-line port of `archway_sync/providers/<provider>.py`.

use std::sync::LazyLock;

use chrono::{DateTime, Duration, NaiveDate, Utc};
use regex::Regex;
use serde_json::{Map, Value, json};

use archway_data_core::pyfmt::{
    py_date_iso, py_float_str, py_isoformat_utc_z, py_json_compact_str_list, sha256_hex,
};

use crate::ManifestError;
use crate::model::{ConnectorKind, ConnectorSpec};
use crate::url_guard::{urlsplit, validate_url_value};
use crate::util::{
    Obj, SQL_IDENT_RE, as_int, as_number, bool_field, closed_object, err, has_control_chars,
    incremental_fields, int_bound, parse_aware, py_repr, reject_unknown_keys, req_str,
    validate_iso_timestamp,
};

/// The five Core providers.
pub const CORE_PROVIDERS: &[&str] = &["shopify", "klaviyo", "meta_ads", "stripe", "google_ads"];
/// Every packaged provider (Core 5 + 8 wave-2/3 providers).
pub const ALL_PROVIDERS: &[&str] = &[
    "shopify",
    "klaviyo",
    "meta_ads",
    "stripe",
    "google_ads",
    "postgres",
    "gorgias",
    "recharge",
    "okendo",
    "search_console",
    "judgeme",
    "richpanel",
    "bigquery_export",
];

/// A known provider adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Provider {
    /// Shopify Admin API.
    Shopify,
    /// Klaviyo.
    Klaviyo,
    /// Meta Ads.
    MetaAds,
    /// Stripe.
    Stripe,
    /// Google Ads.
    GoogleAds,
    /// Read-only Postgres replica.
    Postgres,
    /// Recharge.
    Recharge,
    /// Gorgias.
    Gorgias,
    /// Okendo.
    Okendo,
    /// Google Search Console.
    SearchConsole,
    /// BigQuery export (e.g. GA4).
    BigQueryExport,
    /// Judge.me.
    Judgeme,
    /// Richpanel.
    Richpanel,
    /// Generic external dlt module/script.
    DltSource,
}

impl Provider {
    /// Parse a provider name (`None` for unknown names).
    pub fn parse(name: &str) -> Option<Provider> {
        Some(match name {
            "shopify" => Provider::Shopify,
            "klaviyo" => Provider::Klaviyo,
            "meta_ads" => Provider::MetaAds,
            "stripe" => Provider::Stripe,
            "google_ads" => Provider::GoogleAds,
            "postgres" => Provider::Postgres,
            "recharge" => Provider::Recharge,
            "gorgias" => Provider::Gorgias,
            "okendo" => Provider::Okendo,
            "search_console" => Provider::SearchConsole,
            "bigquery_export" => Provider::BigQueryExport,
            "judgeme" => Provider::Judgeme,
            "richpanel" => Provider::Richpanel,
            "dlt_source" => Provider::DltSource,
            _ => return None,
        })
    }

    /// Manifest spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Provider::Shopify => "shopify",
            Provider::Klaviyo => "klaviyo",
            Provider::MetaAds => "meta_ads",
            Provider::Stripe => "stripe",
            Provider::GoogleAds => "google_ads",
            Provider::Postgres => "postgres",
            Provider::Recharge => "recharge",
            Provider::Gorgias => "gorgias",
            Provider::Okendo => "okendo",
            Provider::SearchConsole => "search_console",
            Provider::BigQueryExport => "bigquery_export",
            Provider::Judgeme => "judgeme",
            Provider::Richpanel => "richpanel",
            Provider::DltSource => "dlt_source",
        }
    }

    /// Canonical credential env vars the connector's `required_env` must include
    /// (empty for `search_console` / `bigquery_export`, which accept either a token or the
    /// OAuth triple, and for `dlt_source`).
    pub fn required_env(self) -> &'static [&'static str] {
        match self {
            Provider::Shopify => &["SHOPIFY_ADMIN_ACCESS_TOKEN"],
            Provider::Klaviyo => &["KLAVIYO_API_KEY"],
            Provider::MetaAds => &["META_ADS_ACCESS_TOKEN"],
            Provider::Stripe => &["STRIPE_API_KEY"],
            Provider::GoogleAds => &[
                "GOOGLE_ADS_CLIENT_ID",
                "GOOGLE_ADS_CLIENT_SECRET",
                "GOOGLE_ADS_REFRESH_TOKEN",
                "GOOGLE_ADS_DEVELOPER_TOKEN",
            ],
            Provider::Postgres => &["POSTGRES_READONLY_DSN"],
            Provider::Recharge => &["RECHARGE_API_TOKEN"],
            Provider::Gorgias => &["GORGIAS_API_LOGIN", "GORGIAS_API_KEY"],
            Provider::Okendo => &["OKENDO_API_KEY"],
            Provider::Judgeme => &["JUDGEME_API_TOKEN"],
            Provider::Richpanel => &["RICHPANEL_API_KEY"],
            Provider::SearchConsole | Provider::BigQueryExport | Provider::DltSource => &[],
        }
    }

    /// Whether the adapter supports a read-only posture audit (`supports_readonly_audit`).
    pub fn supports_readonly_audit(self) -> bool {
        matches!(
            self,
            Provider::Shopify | Provider::Postgres | Provider::DltSource
        )
    }
}

fn re(pattern: &str) -> Regex {
    Regex::new(pattern).expect("static regex")
}

static SHOPIFY_API_VER_RE: LazyLock<Regex> =
    LazyLock::new(|| re(r"^20[0-9]{2}-(?:0[1-9]|1[0-2])$"));
static SHOPIFY_SHARD_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^[A-Za-z0-9_]{1,64}$"));
static KLAVIYO_REV_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"));
static META_API_VER_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^v[1-9][0-9]*\.0$"));
static META_ACCOUNT_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^(?:act_)?[0-9]{1,32}$"));
static STRIPE_ACCT_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^acct_[A-Za-z0-9]{4,64}$"));
static STRIPE_VER_RE: LazyLock<Regex> =
    LazyLock::new(|| re(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}(?:\.[A-Za-z0-9_-]{1,32})?$"));
static GOOGLE_CUSTOMER_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^[0-9]{10}$"));
static GOOGLE_API_VER_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^v[1-9][0-9]{0,2}$"));
static OKENDO_ACCOUNT_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^[A-Za-z0-9._-]{1,128}$"));
static NATIVE_ACCOUNT_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^[A-Za-z0-9._-]{1,128}$"));
static JUDGEME_DOMAIN_RE: LazyLock<Regex> = LazyLock::new(|| {
    re(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$")
});
static GSC_DOMAIN_RE: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+$",
    )
});
const BQ_PROJECT_PAT: &str = r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$";
const BQ_DATASET_PAT: &str = r"^[A-Za-z0-9_]{1,128}$";
const BQ_TABLE_PAT: &str = r"^[A-Za-z_][A-Za-z0-9_]{0,127}$";
const BQ_PREFIX_PAT: &str = r"^[A-Za-z_][A-Za-z0-9_]{0,100}$";
static BQ_PROJECT_RE: LazyLock<Regex> = LazyLock::new(|| re(BQ_PROJECT_PAT));
static BQ_DATASET_RE: LazyLock<Regex> = LazyLock::new(|| re(BQ_DATASET_PAT));
static BQ_TABLE_RE: LazyLock<Regex> = LazyLock::new(|| re(BQ_TABLE_PAT));
static BQ_PREFIX_RE: LazyLock<Regex> = LazyLock::new(|| re(BQ_PREFIX_PAT));
static BQ_DUCKDB_DATASET_RE: LazyLock<Regex> = LazyLock::new(|| re(r"^[a-z][a-z0-9_]{0,127}$"));
static DLT_PLACEHOLDER_RE: LazyLock<Regex> = LazyLock::new(|| {
    re(
        r"\{(mode|chunk_start|chunk_end|lookback_days|dataset_name|database_path|state_root|result_path)\}",
    )
});

const DLT_LATE_PLACEHOLDERS: &[&str] = &["database_path", "state_root", "result_path"];
const DLT_SHELL_META: &[char] = &[';', '|', '&', '$', '`', '<', '>', '\\'];

const GSC_MAX_TAIL_TOKENS: usize = 128;
const GSC_MAX_TAIL_TOKEN_CHARS: usize = 2048;
const GSC_MAX_TAIL_CHARS: usize = 16_384;
const GSC_MAX_TAIL_BYTES: usize = 65_536;
const MAX_NATIVE_LOOKBACK_DAYS: i64 = 90;

const KLAVIYO_DEFAULT_BASE: &str = "https://a.klaviyo.com/api";
const STRIPE_DEFAULT_BASE: &str = "https://api.stripe.com/v1";
const RECHARGE_DEFAULT_BASE: &str = "https://api.rechargeapps.com";
const OKENDO_DEFAULT_BASE: &str = "https://api.okendo.io/v1";
const JUDGEME_DEFAULT_BASE: &str = "https://api.judge.me/api/v1";
const RICHPANEL_DEFAULT_BASE: &str = "https://api.richpanel.com/v1";
const GSC_DEFAULT_BASE: &str = "https://searchconsole.googleapis.com/webmasters/v3";
const BQ_DEFAULT_BASE: &str = "https://bigquery.googleapis.com/bigquery/v2";
const GOOGLE_DEFAULT_TOKEN: &str = "https://oauth2.googleapis.com/token";

fn q(name: &str) -> String {
    py_repr(name)
}

fn s(v: impl Into<String>) -> Value {
    Value::String(v.into())
}

// ---------------------------------------------------------------------------
// Canonical scopes
// ---------------------------------------------------------------------------

fn sha24(payload: &str) -> String {
    sha256_hex(payload.as_bytes())[..24].to_string()
}

fn scope_ids_ok(consumer_id: &str, account_id: &str, allow_inner_space: bool) -> bool {
    [consumer_id, account_id].iter().all(|v| {
        !v.is_empty()
            && !has_control_chars(v)
            && if allow_inner_space {
                !crate::util::not_stripped(v)
            } else {
                !v.chars().any(char::is_whitespace)
            }
    })
}

fn recharge_slug(value: &str) -> String {
    let normalized: String = value
        .chars()
        .flat_map(|c| {
            if c.is_alphanumeric() {
                c.to_lowercase().collect::<Vec<_>>()
            } else {
                vec!['_']
            }
        })
        .collect();
    normalized
        .split('_')
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>()
        .join("_")
}

/// Canonical `(pipeline_name, required_dataset_name)` enforced for a packaged provider
/// (Python `canonical_connector_scope`). Byte-identical hashes to Python.
pub fn canonical_connector_scope(
    provider: &str,
    consumer_id: &str,
    account_id: &str,
    shard_id: Option<&str>,
) -> Result<(String, Option<String>), ManifestError> {
    let unsupported = || {
        err(format!(
            "canonical_connector_scope does not support provider {}",
            q(provider)
        ))
    };
    let p = Provider::parse(provider).ok_or_else(unsupported)?;
    Ok(match p {
        Provider::Shopify => (
            shard_id.map_or_else(|| "shopify".to_string(), |s| format!("shopify_{s}")),
            None,
        ),
        Provider::Klaviyo => {
            let scope = format!(
                "klaviyo_{}",
                sha24(&py_json_compact_str_list(&[consumer_id, account_id], false))
            );
            (scope.clone(), Some(scope))
        }
        Provider::MetaAds => ("meta_ads".into(), Some("src_dlt_meta_ads".into())),
        Provider::Stripe => (
            format!(
                "stripe_{}",
                sha24(&py_json_compact_str_list(
                    &["stripe", consumer_id, account_id],
                    false
                ))
            ),
            None,
        ),
        Provider::GoogleAds => {
            let digest =
                &sha256_hex(format!("{}|{account_id}", consumer_id.trim()).as_bytes())[..12];
            let scope = format!("google_ads_{account_id}_{digest}");
            (scope.clone(), Some(scope))
        }
        Provider::Postgres => {
            if !scope_ids_ok(consumer_id, account_id, true) {
                return Err(err("invalid Postgres scope identifier"));
            }
            let scope = format!(
                "postgres_{}",
                sha24(&py_json_compact_str_list(&[consumer_id, account_id], false))
            );
            (scope.clone(), Some(scope))
        }
        Provider::Recharge => {
            if !scope_ids_ok(consumer_id, account_id, false) {
                return Err(err("invalid Recharge scope identifier"));
            }
            let digest =
                &sha256_hex(py_json_compact_str_list(&[consumer_id, account_id], true).as_bytes())
                    [..16];
            let pipeline = format!(
                "recharge_{}_{}_{digest}",
                recharge_slug(consumer_id),
                recharge_slug(account_id)
            );
            let dataset = format!("{pipeline}_raw");
            (pipeline, Some(dataset))
        }
        Provider::Gorgias => {
            if !scope_ids_ok(consumer_id, account_id, false) {
                return Err(err("invalid Gorgias scope identifier"));
            }
            let scope = format!(
                "gorgias_{}",
                sha24(&py_json_compact_str_list(&[consumer_id, account_id], false))
            );
            (scope.clone(), Some(scope))
        }
        Provider::Okendo => {
            if !scope_ids_ok(consumer_id, account_id, false) {
                return Err(err("invalid Okendo scope identifier"));
            }
            (
                format!(
                    "okendo_{}",
                    sha24(&py_json_compact_str_list(&[consumer_id, account_id], false))
                ),
                None,
            )
        }
        Provider::SearchConsole => (
            format!(
                "search_console_{}",
                sha24(&py_json_compact_str_list(&[consumer_id, account_id], false))
            ),
            None,
        ),
        Provider::Judgeme => (
            format!(
                "judgeme_{}",
                sha24(&py_json_compact_str_list(
                    &["judgeme", consumer_id, account_id],
                    false
                ))
            ),
            None,
        ),
        Provider::Richpanel => (
            format!(
                "richpanel_{}",
                sha24(&py_json_compact_str_list(
                    &["richpanel", consumer_id, account_id],
                    false
                ))
            ),
            None,
        ),
        Provider::BigQueryExport => (
            format!(
                "bq_export_{}",
                sha24(&py_json_compact_str_list(
                    &["bigquery_export", consumer_id.trim(), account_id.trim()],
                    false
                ))
            ),
            None,
        ),
        Provider::DltSource => return Err(unsupported()),
    })
}

// ---------------------------------------------------------------------------
// Incremental validation
// ---------------------------------------------------------------------------

fn choice(raw: &Obj, key: &str, default: &str, allowed: &[&str]) -> Option<String> {
    match raw.get(key) {
        None => Some(default.to_string()),
        Some(Value::String(v)) if allowed.contains(&v.as_str()) => Some(v.clone()),
        _ => None,
    }
}

fn opt_bool(
    raw: &Obj,
    key: &str,
    default: Option<bool>,
    name: &str,
) -> Result<Option<bool>, ManifestError> {
    let value = match raw.get(key) {
        None => default.map(Value::Bool).unwrap_or(Value::Null),
        Some(v) => v.clone(),
    };
    if value.is_null() && default.is_none() {
        return Ok(None);
    }
    match value {
        Value::Bool(b) => Ok(Some(b)),
        _ => Err(err(format!(
            "connector {} incremental.{key} must be a boolean",
            q(name)
        ))),
    }
}

fn req_bool(raw: &Obj, key: &str, default: bool, name: &str) -> Result<bool, ManifestError> {
    Ok(opt_bool(raw, key, Some(default), name)?.unwrap_or(default))
}

fn url_or_default(
    raw: &Obj,
    key: &str,
    default: &str,
    label: &str,
    hosts: Option<&[&str]>,
    suffix: Option<&str>,
) -> Result<String, ManifestError> {
    let fallback = s(default);
    validate_url_value(
        label,
        Some(raw.get(key).unwrap_or(&fallback)),
        false,
        hosts,
        suffix,
    )
}

fn lookback_at_least_one(raw: Option<&Value>, name: &str) -> Result<(Obj, i64), ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    if lookback < 1 {
        return Err(err(format!(
            "connector {} incremental.lookback_days must be an integer in [1, 90]",
            q(name)
        )));
    }
    Ok((raw, lookback))
}

fn validate_shopify(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    reject_unknown_keys(
        &raw,
        &[
            "lookback_days",
            "shop_id",
            "shop_url",
            "admin_api_version",
            "tier",
            "items_per_page",
            "created_at_min",
            "shard_id",
        ],
        &format!("connector {} incremental", q(name)),
    )?;
    let shop_id = req_str(&raw, "shop_id", 128, true)?;
    let shop_url = validate_url_value(
        &format!("{name}.incremental.shop_url"),
        raw.get("shop_url"),
        false,
        None,
        Some(".myshopify.com"),
    )?;
    let parsed = urlsplit(&shop_url).map_err(|_| err("shop_url is invalid"))?;
    let host = parsed.hostname().unwrap_or_default();
    if parsed.scheme == "https" && !["127.0.0.1", "localhost", "::1"].contains(&host.as_str()) {
        if !parsed.path.is_empty() && parsed.path != "/" {
            return Err(err(format!(
                "connector {} incremental.shop_url must not include a non-root path",
                q(name)
            )));
        }
        if !matches!(parsed.port(), Ok(None) | Ok(Some(443))) {
            return Err(err(format!(
                "connector {} incremental.shop_url must not use a non-443 port",
                q(name)
            )));
        }
    }
    let api_ver = req_str(&raw, "admin_api_version", 16, true)?;
    if !SHOPIFY_API_VER_RE.is_match(&api_ver) {
        return Err(err(format!(
            "connector {} incremental.admin_api_version must match 20YY-MM (01..12)",
            q(name)
        )));
    }
    let tier = choice(&raw, "tier", "all", &["all", "fast", "slow"]).ok_or_else(|| {
        err(format!(
            "connector {} incremental.tier must be all, fast, or slow",
            q(name)
        ))
    })?;
    let items = int_bound(&raw, "items_per_page", 250, 1, 250, name)?;
    let mut out = Obj::new();
    out.insert("lookback_days".into(), json!(lookback));
    out.insert("shop_id".into(), s(shop_id));
    out.insert("shop_url".into(), s(shop_url));
    out.insert("admin_api_version".into(), s(api_ver));
    out.insert("tier".into(), s(tier));
    out.insert("items_per_page".into(), json!(items));
    if raw.get("created_at_min").is_some_and(|v| !v.is_null()) {
        let ts = validate_iso_timestamp(
            &format!("{name}.incremental.created_at_min"),
            raw.get("created_at_min"),
        )?;
        out.insert("created_at_min".into(), s(ts));
    }
    if raw.get("shard_id").is_some_and(|v| !v.is_null()) {
        let shard = req_str(&raw, "shard_id", 64, true)?;
        if !SHOPIFY_SHARD_RE.is_match(&shard) {
            return Err(err(format!(
                "connector {} incremental.shard_id is invalid",
                q(name)
            )));
        }
        out.insert("shard_id".into(), s(shard));
    }
    Ok(out)
}

fn validate_klaviyo(raw: Option<&Value>, name: &str, store_tz: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    reject_unknown_keys(
        &raw,
        &[
            "lookback_days",
            "api_base_url",
            "api_revision",
            "timezone",
            "max_requests",
            "reference_max_requests",
            "reference_interval_seconds",
            "profiles_initial_value",
            "event_floor",
            "timeout_seconds",
            "events_max_extract_seconds",
            "fast_lag_seconds",
            "catchup_after_seconds",
            "steady_page_size",
            "catchup_page_size",
            "repull_days",
            "repull_page_size",
            "repull_p95_seconds",
            "repull_margin_seconds",
            "repull_max_per_local_day",
        ],
        &format!("connector {} incremental", q(name)),
    )?;
    let base = url_or_default(
        &raw,
        "api_base_url",
        KLAVIYO_DEFAULT_BASE,
        &format!("{name}.incremental.api_base_url"),
        Some(&["a.klaviyo.com"]),
        None,
    )?;
    let rev = req_str(&raw, "api_revision", 16, true)?;
    if !KLAVIYO_REV_RE.is_match(&rev) {
        return Err(err(format!(
            "connector {} incremental.api_revision must match YYYY-MM-DD",
            q(name)
        )));
    }
    let tz = match raw.get("timezone") {
        None => archway_data_core::validate_iana_timezone(store_tz),
        Some(Value::String(t)) => archway_data_core::validate_iana_timezone(t),
        Some(_) => Err(archway_data_core::CoreError::Timezone(
            "timezone must be a non-empty IANA timezone name".into(),
        )),
    }
    .map_err(|e| err(format!("connector {} incremental.timezone: {e}", q(name))))?;
    let timeout_s = int_bound(&raw, "timeout_seconds", 600, 30, 900, name)?;
    let p95 = int_bound(&raw, "repull_p95_seconds", 120, 1, 3600, name)?;
    let margin = int_bound(&raw, "repull_margin_seconds", 60, 1, 1800, name)?;
    if timeout_s <= p95 + margin {
        return Err(err(format!(
            "connector {} incremental.timeout_seconds ({timeout_s}) must exceed repull_p95_seconds + repull_margin_seconds ({})",
            q(name),
            p95 + margin
        )));
    }
    let mut out = Obj::new();
    out.insert("lookback_days".into(), json!(lookback));
    out.insert("api_base_url".into(), s(base));
    out.insert("api_revision".into(), s(rev));
    out.insert("timezone".into(), s(tz));
    let ints: [(&str, i64, i64, i64); 4] = [
        ("max_requests", 500, 10, 20_000),
        ("reference_max_requests", 2000, 10, 20_000),
        ("reference_interval_seconds", 86400, 3600, 604_800),
        ("timeout_seconds", 600, 30, 900),
    ];
    for (key, d, lo, hi) in ints {
        out.insert(key.into(), json!(int_bound(&raw, key, d, lo, hi, name)?));
    }
    let more: [(&str, i64, i64, i64); 6] = [
        ("events_max_extract_seconds", 300, 10, 3600),
        ("fast_lag_seconds", 900, 60, 86_400),
        ("catchup_after_seconds", 7200, 300, 604_800),
        ("steady_page_size", 100, 1, 200),
        ("catchup_page_size", 200, 1, 200),
        ("repull_days", lookback.clamp(1, 7), 1, 30),
    ];
    for (key, d, lo, hi) in more {
        out.insert(key.into(), json!(int_bound(&raw, key, d, lo, hi, name)?));
    }
    out.insert(
        "repull_page_size".into(),
        json!(int_bound(&raw, "repull_page_size", 100, 1, 200, name)?),
    );
    out.insert("repull_p95_seconds".into(), json!(p95));
    out.insert("repull_margin_seconds".into(), json!(margin));
    out.insert(
        "repull_max_per_local_day".into(),
        json!(int_bound(&raw, "repull_max_per_local_day", 2, 1, 24, name)?),
    );
    for key in ["profiles_initial_value", "event_floor"] {
        if raw.get(key).is_some_and(|v| !v.is_null()) {
            let ts = validate_iso_timestamp(&format!("{name}.incremental.{key}"), raw.get(key))?;
            out.insert(key.into(), s(ts));
        }
    }
    Ok(out)
}

fn validate_meta_ads(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    reject_unknown_keys(
        &raw,
        &[
            "lookback_days",
            "api_version",
            "tier",
            "use_history_updated_since",
            "probe_base_url",
        ],
        &format!("connector {} incremental", q(name)),
    )?;
    let api_ver = req_str(&raw, "api_version", 16, true)?;
    if !META_API_VER_RE.is_match(&api_ver) {
        return Err(err(format!(
            "connector {} incremental.api_version must match vN.0 (e.g. v25.0)",
            q(name)
        )));
    }
    let tier =
        choice(&raw, "tier", "fast", &["fast", "slow", "signal", "all"]).ok_or_else(|| {
            err(format!(
                "connector {} incremental.tier must be fast, slow, signal, or all",
                q(name)
            ))
        })?;
    let use_hist = match raw.get("use_history_updated_since") {
        None => true,
        Some(Value::Bool(b)) => *b,
        Some(_) => {
            return Err(err(format!(
                "connector {} incremental.use_history_updated_since must be boolean",
                q(name)
            )));
        }
    };
    let mut out = Obj::new();
    out.insert("lookback_days".into(), json!(lookback));
    out.insert("api_version".into(), s(api_ver));
    out.insert("tier".into(), s(tier));
    out.insert("use_history_updated_since".into(), json!(use_hist));
    if raw.get("probe_base_url").is_some_and(|v| !v.is_null()) {
        let url = validate_url_value(
            &format!("{name}.incremental.probe_base_url"),
            raw.get("probe_base_url"),
            false,
            Some(&["graph.facebook.com"]),
            None,
        )?;
        out.insert("probe_base_url".into(), s(url));
    }
    Ok(out)
}

fn validate_stripe(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    reject_unknown_keys(
        &raw,
        &[
            "lookback_days",
            "base_url",
            "include_disputes",
            "include_payouts",
            "page_size",
            "max_pages",
            "stripe_account",
            "stripe_version",
            "timeout_seconds",
            "max_retries",
        ],
        &format!("connector {} incremental", q(name)),
    )?;
    let base = url_or_default(
        &raw,
        "base_url",
        STRIPE_DEFAULT_BASE,
        &format!("{name}.incremental.base_url"),
        Some(&["api.stripe.com"]),
        None,
    )?;
    let flag = |key: &str| match raw.get(key) {
        None => Some(true),
        Some(Value::Bool(b)) => Some(*b),
        Some(_) => None,
    };
    let (Some(inc_d), Some(inc_p)) = (flag("include_disputes"), flag("include_payouts")) else {
        return Err(err(format!(
            "connector {} stripe include_disputes/include_payouts must be booleans",
            q(name)
        )));
    };
    let mut out = Obj::new();
    out.insert("lookback_days".into(), json!(lookback));
    out.insert("base_url".into(), s(base));
    out.insert("include_disputes".into(), json!(inc_d));
    out.insert("include_payouts".into(), json!(inc_p));
    out.insert(
        "page_size".into(),
        json!(int_bound(&raw, "page_size", 100, 1, 100, name)?),
    );
    out.insert(
        "max_pages".into(),
        json!(int_bound(&raw, "max_pages", 500, 1, 10_000, name)?),
    );
    out.insert(
        "timeout_seconds".into(),
        json!(int_bound(&raw, "timeout_seconds", 30, 5, 300, name)?),
    );
    out.insert(
        "max_retries".into(),
        json!(int_bound(&raw, "max_retries", 4, 0, 8, name)?),
    );
    if raw.get("stripe_account").is_some_and(|v| !v.is_null()) {
        let acct = req_str(&raw, "stripe_account", 64, true)?;
        if !STRIPE_ACCT_RE.is_match(&acct) {
            return Err(err(format!(
                "connector {} incremental.stripe_account must match acct_...",
                q(name)
            )));
        }
        out.insert("stripe_account".into(), s(acct));
    }
    if raw.get("stripe_version").is_some_and(|v| !v.is_null()) {
        let ver = req_str(&raw, "stripe_version", 48, true)?;
        if !STRIPE_VER_RE.is_match(&ver) {
            return Err(err(format!(
                "connector {} incremental.stripe_version is invalid",
                q(name)
            )));
        }
        out.insert("stripe_version".into(), s(ver));
    }
    Ok(out)
}

fn validate_google_ads(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    reject_unknown_keys(
        &raw,
        &[
            "lookback_days",
            "customer_id",
            "api_version",
            "completed_window_policy",
            "token_url",
        ],
        &format!("connector {} incremental", q(name)),
    )?;
    let cust = req_str(&raw, "customer_id", 16, true)?;
    if !GOOGLE_CUSTOMER_RE.is_match(&cust) {
        return Err(err(format!(
            "connector {} incremental.customer_id must be a 10-digit Google Ads ID",
            q(name)
        )));
    }
    let api_ver = req_str(&raw, "api_version", 16, true)?;
    if !GOOGLE_API_VER_RE.is_match(&api_ver) {
        return Err(err(format!(
            "connector {} incremental.api_version must match vN",
            q(name)
        )));
    }
    let policy = match raw.get("completed_window_policy") {
        None => "replace_completed_window_v1".to_string(),
        Some(Value::String(p)) if p == "replace_completed_window_v1" => p.clone(),
        Some(_) => {
            return Err(err(format!(
                "connector {} incremental.completed_window_policy is unsupported",
                q(name)
            )));
        }
    };
    let mut out = Obj::new();
    out.insert("lookback_days".into(), json!(lookback));
    out.insert("customer_id".into(), s(cust));
    out.insert("api_version".into(), s(api_ver));
    out.insert("completed_window_policy".into(), s(policy));
    if raw.get("token_url").is_some_and(|v| !v.is_null()) {
        let url = validate_url_value(
            &format!("{name}.incremental.token_url"),
            raw.get("token_url"),
            false,
            Some(&["oauth2.googleapis.com"]),
            None,
        )?;
        out.insert("token_url".into(), s(url));
    }
    Ok(out)
}

fn pg_identifier(value: Option<&Value>, label: &str) -> Result<String, ManifestError> {
    match value {
        Some(Value::String(v)) if SQL_IDENT_RE.is_match(v) => Ok(v.clone()),
        _ => Err(err(format!("{label} must be an ASCII SQL identifier"))),
    }
}

fn pg_columns(values: Option<&Value>, label: &str) -> Result<Vec<String>, ManifestError> {
    let Some(Value::Array(items)) = values else {
        return Err(err(format!("{label} must be a list")));
    };
    let cols = items
        .iter()
        .map(|v| pg_identifier(Some(v), label))
        .collect::<Result<Vec<_>, _>>()?;
    let distinct: std::collections::HashSet<String> =
        cols.iter().map(|c| c.to_lowercase()).collect();
    if distinct.len() != cols.len() {
        return Err(err(format!("{label} must contain distinct columns")));
    }
    Ok(cols)
}

fn pg_table_spec(value: &Value, label: &str) -> Result<Obj, ManifestError> {
    let raw = closed_object(
        Some(value),
        label,
        &[
            "name",
            "primary_key",
            "mode",
            "cursor_column",
            "exclude_columns",
            "tombstone_column",
        ],
    )?;
    let name = pg_identifier(raw.get("name"), &format!("{label}.name"))?;
    let mode = match raw.get("mode") {
        Some(Value::String(m)) if m == "replace" || m == "merge" => m.clone(),
        _ => return Err(err(format!("{label}.mode must be replace or merge"))),
    };
    let pk = pg_columns(raw.get("primary_key"), &format!("{label}.primary_key"))?;
    let empty = Value::Array(vec![]);
    let excluded = pg_columns(
        Some(raw.get("exclude_columns").unwrap_or(&empty)),
        &format!("{label}.exclude_columns"),
    )?;
    let keys: std::collections::HashSet<String> = pk.iter().map(|c| c.to_lowercase()).collect();
    let omitted: std::collections::HashSet<String> =
        excluded.iter().map(|c| c.to_lowercase()).collect();
    if keys.is_empty() || !keys.is_disjoint(&omitted) {
        return Err(err(format!(
            "{label}.primary_key must be nonempty and cannot be excluded"
        )));
    }
    if mode == "replace"
        && (raw.contains_key("cursor_column") || raw.contains_key("tombstone_column"))
    {
        return Err(err(format!(
            "{label} replace forbids cursor_column and tombstone_column"
        )));
    }
    if mode == "merge" {
        let cursor = pg_identifier(raw.get("cursor_column"), &format!("{label}.cursor_column"))?;
        if omitted.contains(&cursor.to_lowercase()) {
            return Err(err(format!("{label}.cursor_column cannot be excluded")));
        }
        if raw.contains_key("tombstone_column") {
            let tomb = pg_identifier(
                raw.get("tombstone_column"),
                &format!("{label}.tombstone_column"),
            )?;
            let t = tomb.to_lowercase();
            if keys.contains(&t) || omitted.contains(&t) {
                return Err(err(format!(
                    "{label}.tombstone_column cannot be a key or excluded"
                )));
            }
        }
    }
    let mut out = raw.clone();
    out.insert("name".into(), s(name));
    out.insert("primary_key".into(), json!(pk));
    out.insert("exclude_columns".into(), json!(excluded));
    Ok(out)
}

fn validate_postgres(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let label = format!("connector {} incremental", q(name));
    let raw = closed_object(
        raw,
        &label,
        &[
            "tables",
            "lookback_days",
            "timeout_seconds",
            "chunk_size",
            "max_rows_per_table",
            "allow_primary_readonly",
        ],
    )?;
    let tables = match raw.get("tables") {
        Some(Value::Array(t)) if (1..=64).contains(&t.len()) => t,
        _ => return Err(err(format!("{label}.tables must contain 1..64 tables"))),
    };
    let specs = tables
        .iter()
        .enumerate()
        .map(|(i, t)| pg_table_spec(t, &format!("{label}.tables[{i}]")))
        .collect::<Result<Vec<_>, _>>()?;
    let names: std::collections::HashSet<String> = specs
        .iter()
        .map(|t| t["name"].as_str().unwrap_or_default().to_lowercase())
        .collect();
    if names.len() != specs.len() {
        return Err(err(format!("{label}.tables must contain distinct names")));
    }
    let timeout = match raw.get("timeout_seconds") {
        None => 300.0,
        Some(v) => match as_number(v) {
            Some(t) if (1.0..=300.0).contains(&t) => t,
            _ => {
                return Err(err(format!(
                    "{label}.timeout_seconds must be between 1 and 300"
                )));
            }
        },
    };
    let mut out = Obj::new();
    out.insert(
        "tables".into(),
        Value::Array(specs.into_iter().map(Value::Object).collect()),
    );
    out.insert(
        "allow_primary_readonly".into(),
        json!(bool_field(raw, "allow_primary_readonly", &label)?),
    );
    out.insert(
        "lookback_days".into(),
        json!(int_bound(raw, "lookback_days", 7, 1, 90, name)?),
    );
    out.insert("timeout_seconds".into(), json!(timeout));
    out.insert(
        "chunk_size".into(),
        json!(int_bound(raw, "chunk_size", 10_000, 100, 50_000, name)?),
    );
    out.insert(
        "max_rows_per_table".into(),
        json!(int_bound(
            raw,
            "max_rows_per_table",
            1_000_000,
            1,
            5_000_000,
            name
        )?),
    );
    Ok(out)
}

fn validate_recharge(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    reject_unknown_keys(
        &raw,
        &["api_version", "lookback_days", "base_url"],
        &format!("connector {} incremental", q(name)),
    )?;
    if lookback == 0 {
        return Err(err(format!(
            "connector {} incremental.lookback_days must be positive",
            q(name)
        )));
    }
    if raw.get("api_version") != Some(&s("2021-11")) {
        return Err(err(format!(
            "connector {} incremental.api_version must be 2021-11",
            q(name)
        )));
    }
    let base = raw
        .get("base_url")
        .cloned()
        .unwrap_or_else(|| s(RECHARGE_DEFAULT_BASE));
    if base != s(RECHARGE_DEFAULT_BASE) && base != s(format!("{RECHARGE_DEFAULT_BASE}/")) {
        return Err(err(
            "recharge.base_url must be the Recharge API root origin",
        ));
    }
    let mut out = Obj::new();
    out.insert("api_version".into(), s("2021-11"));
    out.insert("lookback_days".into(), json!(lookback));
    out.insert("base_url".into(), s(RECHARGE_DEFAULT_BASE));
    Ok(out)
}

fn validate_gorgias(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    reject_unknown_keys(
        &raw,
        &["base_url", "lookback_days", "page_limit", "max_requests"],
        &format!("connector {} incremental", q(name)),
    )?;
    if lookback == 0 {
        return Err(err(format!(
            "connector {} incremental.lookback_days must be positive",
            q(name)
        )));
    }
    let base = match raw.get("base_url") {
        Some(Value::String(b)) if b.ends_with('/') => {
            validate_url_value(
                "gorgias.base_url",
                raw.get("base_url"),
                false,
                None,
                Some(".gorgias.com"),
            )? + "/"
        }
        _ => return Err(err("gorgias.base_url must end with /")),
    };
    let mut out = Obj::new();
    out.insert("base_url".into(), s(base));
    out.insert("lookback_days".into(), json!(lookback));
    out.insert(
        "page_limit".into(),
        json!(int_bound(&raw, "page_limit", 100, 1, 100, name)?),
    );
    out.insert(
        "max_requests".into(),
        json!(int_bound(&raw, "max_requests", 500, 1, 10_000, name)?),
    );
    Ok(out)
}

fn validate_okendo(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    let label = format!("connector {} incremental", q(name));
    reject_unknown_keys(
        &raw,
        &[
            "base_url",
            "lookback_days",
            "page_size",
            "max_pages",
            "timeout_seconds",
            "max_retries",
            "allow_public_reviews",
        ],
        &label,
    )?;
    if lookback < 1 {
        return Err(err(format!("{label}.lookback_days must be at least 1")));
    }
    let timeout = match raw.get("timeout_seconds") {
        None => 30.0,
        Some(v) => match as_number(v) {
            Some(t) if (1.0..=300.0).contains(&t) => t,
            _ => {
                return Err(err(format!(
                    "{label}.timeout_seconds must be a number in [1, 300]"
                )));
            }
        },
    };
    let base = url_or_default(
        &raw,
        "base_url",
        OKENDO_DEFAULT_BASE,
        &format!("{label}.base_url"),
        Some(&["api.okendo.io"]),
        None,
    )?;
    let base = if base.ends_with("/v1") {
        base
    } else {
        format!("{base}/v1")
    };
    let mut out = Obj::new();
    out.insert("base_url".into(), s(base));
    out.insert("lookback_days".into(), json!(lookback));
    out.insert(
        "page_size".into(),
        json!(int_bound(&raw, "page_size", 100, 1, 100, name)?),
    );
    out.insert(
        "max_pages".into(),
        json!(int_bound(&raw, "max_pages", 500, 1, 10_000, name)?),
    );
    out.insert("timeout_seconds".into(), json!(timeout));
    out.insert(
        "max_retries".into(),
        json!(int_bound(&raw, "max_retries", 4, 0, 8, name)?),
    );
    out.insert(
        "allow_public_reviews".into(),
        json!(bool_field(&raw, "allow_public_reviews", &label)?),
    );
    Ok(out)
}

fn judgeme_base_url(label: &str, value: Option<&Value>) -> Result<String, ManifestError> {
    let url = validate_url_value(label, value, false, None, None)?;
    let host = urlsplit(&url)
        .ok()
        .and_then(|p| p.hostname())
        .unwrap_or_default();
    let loopback = match host.parse::<std::net::IpAddr>() {
        Ok(ip) => {
            ip.is_loopback()
                || matches!(ip, std::net::IpAddr::V6(v6) if v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback()))
        }
        Err(_) => ["127.0.0.1", "localhost", "::1"].contains(&host.as_str()),
    };
    if !loopback && host != "judge.me" && !host.ends_with(".judge.me") {
        return Err(err(format!(
            "{label} host {} must be judge.me or *.judge.me",
            py_repr(&host)
        )));
    }
    Ok(url)
}

fn validate_judgeme(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let raw = match raw {
        None | Some(Value::Null) => Obj::new(),
        Some(Value::Object(m)) => m.clone(),
        Some(_) => {
            return Err(err(format!(
                "connector {} incremental must be an object",
                q(name)
            )));
        }
    };
    reject_unknown_keys(
        &raw,
        &[
            "shop_domain",
            "base_url",
            "per_page",
            "max_pages",
            "include_products",
            "published",
            "timeout_seconds",
            "max_retries",
        ],
        &format!("connector {} incremental", q(name)),
    )?;
    let shop = match raw.get("shop_domain") {
        Some(Value::String(d)) if d.chars().count() <= 253 && JUDGEME_DOMAIN_RE.is_match(d) => {
            d.clone()
        }
        _ => {
            return Err(err(format!(
                "connector {} incremental.shop_domain must be a lowercase DNS domain",
                q(name)
            )));
        }
    };
    let fallback = s(JUDGEME_DEFAULT_BASE);
    let base = judgeme_base_url(
        &format!("{name}.incremental.base_url"),
        Some(raw.get("base_url").unwrap_or(&fallback)),
    )?;
    let mut out = Obj::new();
    out.insert("shop_domain".into(), s(shop));
    out.insert("base_url".into(), s(base));
    out.insert(
        "per_page".into(),
        json!(int_bound(&raw, "per_page", 100, 1, 100, name)?),
    );
    out.insert(
        "max_pages".into(),
        json!(int_bound(&raw, "max_pages", 500, 1, 5000, name)?),
    );
    out.insert(
        "include_products".into(),
        json!(req_bool(&raw, "include_products", true, name)?),
    );
    out.insert(
        "timeout_seconds".into(),
        json!(int_bound(&raw, "timeout_seconds", 30, 1, 300, name)?),
    );
    out.insert(
        "max_retries".into(),
        json!(int_bound(&raw, "max_retries", 4, 0, 8, name)?),
    );
    if let Some(published) = opt_bool(&raw, "published", None, name)? {
        out.insert("published".into(), json!(published));
    }
    Ok(out)
}

fn validate_richpanel(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = lookback_at_least_one(raw, name)?;
    reject_unknown_keys(
        &raw,
        &[
            "base_url",
            "lookback_days",
            "page_size",
            "max_pages",
            "lookback_minutes",
            "include_customers",
            "timeout_seconds",
            "max_retries",
        ],
        &format!("connector {} incremental", q(name)),
    )?;
    let base = url_or_default(
        &raw,
        "base_url",
        RICHPANEL_DEFAULT_BASE,
        &format!("{name}.incremental.base_url"),
        Some(&["api.richpanel.com"]),
        None,
    )?;
    let mut out = Obj::new();
    out.insert("base_url".into(), s(base));
    out.insert("lookback_days".into(), json!(lookback));
    out.insert(
        "page_size".into(),
        json!(int_bound(&raw, "page_size", 50, 1, 100, name)?),
    );
    out.insert(
        "max_pages".into(),
        json!(int_bound(&raw, "max_pages", 500, 1, 5000, name)?),
    );
    out.insert(
        "lookback_minutes".into(),
        json!(int_bound(&raw, "lookback_minutes", 15, 0, 10_080, name)?),
    );
    out.insert(
        "include_customers".into(),
        json!(req_bool(&raw, "include_customers", true, name)?),
    );
    out.insert(
        "timeout_seconds".into(),
        json!(int_bound(&raw, "timeout_seconds", 30, 1, 300, name)?),
    );
    out.insert(
        "max_retries".into(),
        json!(int_bound(&raw, "max_retries", 4, 0, 8, name)?),
    );
    Ok(out)
}

fn check_runtime_tail(tail: &[String], label: &str) -> Result<(), ManifestError> {
    if tail.is_empty() || tail.len() > GSC_MAX_TAIL_TOKENS {
        return Err(err(format!(
            "{label} renders {} provider CLI tokens; the native runtime accepts at most {GSC_MAX_TAIL_TOKENS}",
            tail.len()
        )));
    }
    if tail
        .iter()
        .any(|t| t.chars().count() > GSC_MAX_TAIL_TOKEN_CHARS)
    {
        return Err(err(format!(
            "{label} renders a provider CLI token longer than {GSC_MAX_TAIL_TOKEN_CHARS} characters"
        )));
    }
    let chars: usize = tail.iter().map(|t| t.chars().count()).sum();
    if chars > GSC_MAX_TAIL_CHARS {
        return Err(err(format!(
            "{label} renders {chars} provider CLI characters; the native runtime accepts at most {GSC_MAX_TAIL_CHARS}"
        )));
    }
    let bytes: usize = tail.iter().map(String::len).sum();
    if bytes > GSC_MAX_TAIL_BYTES {
        return Err(err(format!(
            "{label} renders {bytes} provider CLI bytes; the native runtime accepts at most {GSC_MAX_TAIL_BYTES}"
        )));
    }
    Ok(())
}

fn optional_choice_list(
    raw: &Obj,
    key: &str,
    allowed: &[&str],
    name: &str,
) -> Result<Option<Vec<String>>, ManifestError> {
    let Some(values) = raw.get(key).filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let fail = || {
        let mut sorted = allowed.to_vec();
        sorted.sort_unstable();
        let listed: Vec<String> = sorted.iter().map(|a| py_repr(a)).collect();
        err(format!(
            "connector {} incremental.{key} must be a non-empty list of unique values from [{}]",
            q(name),
            listed.join(", ")
        ))
    };
    let Value::Array(items) = values else {
        return Err(fail());
    };
    let mut out: Vec<String> = Vec::new();
    for item in items {
        match item {
            Value::String(v) if allowed.contains(&v.as_str()) && !out.contains(v) => {
                out.push(v.clone())
            }
            _ => return Err(fail()),
        }
    }
    if out.is_empty() {
        return Err(fail());
    }
    Ok(Some(out))
}

fn validate_site_url(value: &Value, name: &str) -> Result<String, ManifestError> {
    let label = format!("connector {} incremental.site_urls", q(name));
    let v = match value {
        Value::String(v)
            if !v.is_empty()
                && v.chars().count() <= 512
                && v.is_ascii()
                && !v
                    .chars()
                    .any(|c| c.is_whitespace() || ('\x1c'..='\x1f').contains(&c))
                && !has_control_chars(v) =>
        {
            v
        }
        _ => {
            return Err(err(format!(
                "{label} entries must be bounded ASCII property URLs without whitespace"
            )));
        }
    };
    if let Some(domain) = v.strip_prefix("sc-domain:") {
        if domain.len() > 253 || !GSC_DOMAIN_RE.is_match(domain) {
            return Err(err(format!(
                "{label} sc-domain entries must name a valid domain"
            )));
        }
        return Ok(v.clone());
    }
    let parsed = urlsplit(v).map_err(|_| {
        err(format!(
            "{label} entries must be https:// URLs or sc-domain: properties"
        ))
    })?;
    if parsed.scheme != "https" || parsed.hostname().is_none() {
        return Err(err(format!(
            "{label} entries must be https:// URLs or sc-domain: properties"
        )));
    }
    if parsed.has_userinfo()
        || !parsed.query.is_empty()
        || !parsed.fragment.is_empty()
        || v.contains('#')
    {
        return Err(err(format!(
            "{label} entries must not carry credentials, query or fragment"
        )));
    }
    if parsed.port().is_err() {
        return Err(err(format!("{label} entries contain an invalid port")));
    }
    if parsed.path.split('/').any(|seg| seg == "." || seg == "..") {
        return Err(err(format!(
            "{label} entries must not contain dot segments"
        )));
    }
    Ok(v.clone())
}

fn validate_search_console(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = lookback_at_least_one(raw, name)?;
    reject_unknown_keys(
        &raw,
        &[
            "site_urls",
            "lookback_days",
            "search_types",
            "data_state",
            "reports",
            "base_url",
            "token_url",
            "row_limit",
            "max_pages_per_query",
            "timeout_seconds",
            "max_retries",
        ],
        &format!("connector {} incremental", q(name)),
    )?;
    let sites = match raw.get("site_urls") {
        Some(Value::Array(s)) if (1..=64).contains(&s.len()) => s,
        _ => {
            return Err(err(format!(
                "connector {} incremental.site_urls must be a list of 1..64 property URLs",
                q(name)
            )));
        }
    };
    let validated = sites
        .iter()
        .map(|v| validate_site_url(v, name))
        .collect::<Result<Vec<_>, _>>()?;
    let unique: std::collections::HashSet<&String> = validated.iter().collect();
    if unique.len() != validated.len() {
        return Err(err(format!(
            "connector {} incremental.site_urls must not contain duplicates",
            q(name)
        )));
    }
    let data_state = choice(&raw, "data_state", "all", &["all", "final"]).ok_or_else(|| {
        err(format!(
            "connector {} incremental.data_state must be 'all' or 'final'",
            q(name)
        ))
    })?;
    let mut out = Obj::new();
    out.insert("site_urls".into(), json!(validated));
    out.insert("lookback_days".into(), json!(lookback));
    out.insert("data_state".into(), s(data_state));
    out.insert(
        "base_url".into(),
        s(url_or_default(
            &raw,
            "base_url",
            GSC_DEFAULT_BASE,
            &format!("{name}.incremental.base_url"),
            Some(&["searchconsole.googleapis.com"]),
            None,
        )?),
    );
    out.insert(
        "token_url".into(),
        s(url_or_default(
            &raw,
            "token_url",
            GOOGLE_DEFAULT_TOKEN,
            &format!("{name}.incremental.token_url"),
            Some(&["oauth2.googleapis.com"]),
            None,
        )?),
    );
    out.insert(
        "row_limit".into(),
        json!(int_bound(&raw, "row_limit", 25_000, 1, 25_000, name)?),
    );
    out.insert(
        "max_pages_per_query".into(),
        json!(int_bound(&raw, "max_pages_per_query", 200, 1, 1000, name)?),
    );
    out.insert(
        "timeout_seconds".into(),
        json!(int_bound(&raw, "timeout_seconds", 30, 1, 300, name)?),
    );
    out.insert(
        "max_retries".into(),
        json!(int_bound(&raw, "max_retries", 4, 0, 8, name)?),
    );
    let search_types = ["web", "image", "video", "news"];
    let reports = [
        "site_report_by_site",
        "page_report",
        "keyword_site_report_by_site",
        "keyword_page_report",
        "sitemap",
    ];
    for (key, allowed) in [
        ("search_types", &search_types[..]),
        ("reports", &reports[..]),
    ] {
        if let Some(values) = optional_choice_list(&raw, key, allowed, name)? {
            out.insert(key.into(), json!(values));
        }
    }
    let worst = render_gsc_tail(
        &out,
        NaiveDate::MAX_ISO,
        NaiveDate::MAX_ISO,
        MAX_NATIVE_LOOKBACK_DAYS,
    );
    check_runtime_tail(&worst[1..], &format!("connector {} incremental", q(name)))?;
    Ok(out)
}

/// `date.max` (`9999-12-31`) used for worst-case tail sizing.
trait MaxIso {
    const MAX_ISO: NaiveDate;
}
impl MaxIso for NaiveDate {
    const MAX_ISO: NaiveDate = match NaiveDate::from_ymd_opt(9999, 12, 31) {
        Some(d) => d,
        None => panic!("date.max"),
    };
}

fn bq_match(
    raw: &Obj,
    key: &str,
    re: &Regex,
    pattern: &str,
    name: &str,
) -> Result<String, ManifestError> {
    match raw.get(key) {
        Some(Value::String(v)) if re.is_match(v) => Ok(v.clone()),
        _ => Err(err(format!(
            "connector {} incremental.{key} must match {pattern}",
            q(name)
        ))),
    }
}

fn validate_bigquery_export(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = lookback_at_least_one(raw, name)?;
    reject_unknown_keys(
        &raw,
        &[
            "source_project",
            "source_dataset",
            "tables",
            "table_prefix",
            "lookback_days",
            "include_intraday",
            "prune_graduated_intraday",
            "skip_unchanged",
            "base_url",
            "token_url",
            "page_size",
            "max_pages_per_table",
            "max_rows_per_table",
            "max_tables",
            "timeout_seconds",
            "max_retries",
        ],
        &format!("connector {} incremental", q(name)),
    )?;
    let empty = Value::Array(vec![]);
    let tables = match raw.get("tables").unwrap_or(&empty) {
        Value::Array(t) if t.len() <= 500 => t,
        _ => {
            return Err(err(format!(
                "connector {} incremental.tables must be a list of at most 500 table names",
                q(name)
            )));
        }
    };
    let mut seen = std::collections::HashSet::new();
    let mut table_names = Vec::new();
    for t in tables {
        let Value::String(table) = t else {
            return Err(err(format!(
                "connector {} incremental.tables entries must match {BQ_TABLE_PAT}",
                q(name)
            )));
        };
        if !BQ_TABLE_RE.is_match(table) {
            return Err(err(format!(
                "connector {} incremental.tables entries must match {BQ_TABLE_PAT}",
                q(name)
            )));
        }
        let lowered = table.to_lowercase();
        if lowered == "bigquery_export_manifest" || lowered.starts_with("_dlt_") {
            return Err(err(format!(
                "connector {} incremental.tables entry {} is reserved",
                q(name),
                py_repr(table)
            )));
        }
        if !seen.insert(lowered) {
            return Err(err(format!(
                "connector {} incremental.tables has a case-insensitive duplicate {}",
                q(name),
                py_repr(table)
            )));
        }
        table_names.push(table.clone());
    }
    let prefix = if raw.get("table_prefix").is_some_and(|v| !v.is_null()) {
        Some(bq_match(
            &raw,
            "table_prefix",
            &BQ_PREFIX_RE,
            BQ_PREFIX_PAT,
            name,
        )?)
    } else {
        None
    };
    if table_names.is_empty() && prefix.is_none() {
        return Err(err(format!(
            "connector {} incremental requires tables or table_prefix",
            q(name)
        )));
    }
    let mut out = Obj::new();
    out.insert(
        "source_project".into(),
        s(bq_match(
            &raw,
            "source_project",
            &BQ_PROJECT_RE,
            BQ_PROJECT_PAT,
            name,
        )?),
    );
    out.insert(
        "source_dataset".into(),
        s(bq_match(
            &raw,
            "source_dataset",
            &BQ_DATASET_RE,
            BQ_DATASET_PAT,
            name,
        )?),
    );
    out.insert("tables".into(), json!(table_names));
    out.insert("lookback_days".into(), json!(lookback));
    out.insert(
        "include_intraday".into(),
        json!(req_bool(&raw, "include_intraday", false, name)?),
    );
    out.insert(
        "prune_graduated_intraday".into(),
        json!(req_bool(&raw, "prune_graduated_intraday", true, name)?),
    );
    out.insert(
        "skip_unchanged".into(),
        json!(req_bool(&raw, "skip_unchanged", true, name)?),
    );
    out.insert(
        "base_url".into(),
        s(url_or_default(
            &raw,
            "base_url",
            BQ_DEFAULT_BASE,
            &format!("{name}.incremental.base_url"),
            Some(&["bigquery.googleapis.com"]),
            None,
        )?),
    );
    out.insert(
        "token_url".into(),
        s(url_or_default(
            &raw,
            "token_url",
            GOOGLE_DEFAULT_TOKEN,
            &format!("{name}.incremental.token_url"),
            Some(&["oauth2.googleapis.com"]),
            None,
        )?),
    );
    out.insert(
        "page_size".into(),
        json!(int_bound(&raw, "page_size", 1000, 1, 10_000, name)?),
    );
    out.insert(
        "max_pages_per_table".into(),
        json!(int_bound(
            &raw,
            "max_pages_per_table",
            500,
            1,
            10_000,
            name
        )?),
    );
    out.insert(
        "max_rows_per_table".into(),
        json!(int_bound(
            &raw,
            "max_rows_per_table",
            250_000,
            1,
            5_000_000,
            name
        )?),
    );
    out.insert(
        "max_tables".into(),
        json!(int_bound(&raw, "max_tables", 100, 1, 500, name)?),
    );
    out.insert(
        "timeout_seconds".into(),
        json!(int_bound(&raw, "timeout_seconds", 30, 1, 300, name)?),
    );
    out.insert(
        "max_retries".into(),
        json!(int_bound(&raw, "max_retries", 4, 0, 8, name)?),
    );
    if let Some(p) = prefix {
        out.insert("table_prefix".into(), s(p));
    }
    let worst = render_bq_tail(&out, Some((NaiveDate::MAX_ISO, NaiveDate::MAX_ISO)));
    check_runtime_tail(&worst[1..], &format!("connector {} incremental", q(name)))?;
    Ok(out)
}

fn validate_dlt_source_incremental(raw: Option<&Value>, name: &str) -> Result<Obj, ManifestError> {
    let (raw, lookback) = incremental_fields(raw, name)?;
    reject_unknown_keys(
        &raw,
        &["lookback_days"],
        &format!("connector {} incremental", q(name)),
    )?;
    let mut out = Obj::new();
    out.insert("lookback_days".into(), json!(lookback));
    Ok(out)
}

/// Provider `validate_incremental`: closed key set, bounds, defaults filled, key order
/// identical to Python.
pub(crate) fn validate_incremental(
    provider: Provider,
    raw: Option<&Value>,
    name: &str,
    store_tz: &str,
) -> Result<Obj, ManifestError> {
    match provider {
        Provider::Shopify => validate_shopify(raw, name),
        Provider::Klaviyo => validate_klaviyo(raw, name, store_tz),
        Provider::MetaAds => validate_meta_ads(raw, name),
        Provider::Stripe => validate_stripe(raw, name),
        Provider::GoogleAds => validate_google_ads(raw, name),
        Provider::Postgres => validate_postgres(raw, name),
        Provider::Recharge => validate_recharge(raw, name),
        Provider::Gorgias => validate_gorgias(raw, name),
        Provider::Okendo => validate_okendo(raw, name),
        Provider::SearchConsole => validate_search_console(raw, name),
        Provider::BigQueryExport => validate_bigquery_export(raw, name),
        Provider::Judgeme => validate_judgeme(raw, name),
        Provider::Richpanel => validate_richpanel(raw, name),
        Provider::DltSource => validate_dlt_source_incremental(raw, name),
    }
}

// ---------------------------------------------------------------------------
// Bindings
// ---------------------------------------------------------------------------

fn validate_required_env(c: &ConnectorSpec, required: &[&str]) -> Result<(), ManifestError> {
    let missing: Vec<&str> = required
        .iter()
        .copied()
        .filter(|k| !c.required_env.iter().any(|r| r == k))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(err(format!(
        "connector {} ({}) required_env must include canonical variable(s): {}",
        q(&c.name),
        c.provider,
        missing.join(", ")
    )))
}

fn validate_either_env(
    c: &ConnectorSpec,
    access_env: &str,
    oauth_env: &[&str],
) -> Result<(), ManifestError> {
    let declared = |k: &str| c.required_env.iter().any(|r| r == k);
    if declared(access_env) || oauth_env.iter().all(|k| declared(k)) {
        return Ok(());
    }
    Err(err(format!(
        "connector {} ({}) required_env must include {access_env} or all of {}",
        q(&c.name),
        c.provider,
        oauth_env.join(", ")
    )))
}

fn validate_native_account_id(c: &ConnectorSpec, provider: &str) -> Result<(), ManifestError> {
    if NATIVE_ACCOUNT_RE.is_match(&c.account_id) {
        return Ok(());
    }
    Err(err(format!(
        "connector {} ({provider}) account_id must match [A-Za-z0-9._-]{{1,128}}",
        q(&c.name)
    )))
}

fn inc_str<'a>(c: &'a ConnectorSpec, key: &str) -> &'a str {
    c.incremental.get(key).and_then(Value::as_str).unwrap_or("")
}

fn dlt_is_config_override(token: &str) -> bool {
    let lowered = token.trim().to_lowercase();
    lowered.starts_with("--conf") || (lowered.starts_with("-c") && !lowered.starts_with("--"))
}

/// Python `dlt_source._check_token`.
pub(crate) fn dlt_check_token(
    token: &str,
    label: &str,
    allow_placeholders: bool,
) -> Result<(), ManifestError> {
    if token.chars().count() > 1024 || has_control_chars(token) {
        return Err(err(format!(
            "dlt_source {label} must contain bounded strings without control characters"
        )));
    }
    if dlt_is_config_override(token) {
        return Err(err(format!(
            "dlt_source {label} must not override --config or -c"
        )));
    }
    if token.contains(DLT_SHELL_META) {
        return Err(err(format!(
            "dlt_source {label} must not contain shell metacharacters"
        )));
    }
    let literal = if allow_placeholders {
        DLT_PLACEHOLDER_RE.replace_all(token, "").into_owned()
    } else {
        token.to_string()
    };
    if literal.contains('{') || literal.contains('}') {
        return Err(err(format!(
            "dlt_source {label} contains an unsupported placeholder"
        )));
    }
    Ok(())
}

/// Provider `validate_bindings`: canonical scope, required env and account-id rules.
pub(crate) fn validate_bindings(
    provider: Provider,
    c: &ConnectorSpec,
) -> Result<(), ManifestError> {
    let name = q(&c.name);
    match provider {
        Provider::Shopify => {
            validate_required_env(c, provider.required_env())?;
            let shop_id = inc_str(c, "shop_id");
            if c.consumer_id != shop_id {
                return Err(err(format!(
                    "connector {name} (shopify) consumer_id {} must equal incremental.shop_id {}",
                    py_repr(&c.consumer_id),
                    py_repr(shop_id)
                )));
            }
            let shard = c.incremental.get("shard_id").and_then(Value::as_str);
            let (expected, _) =
                canonical_connector_scope("shopify", &c.consumer_id, &c.account_id, shard)?;
            if c.pipeline_name != expected {
                return Err(err(format!(
                    "connector {name} (shopify) pipeline_name must be {}, got {}",
                    py_repr(&expected),
                    py_repr(&c.pipeline_name)
                )));
            }
        }
        Provider::Klaviyo | Provider::GoogleAds => {
            validate_required_env(c, provider.required_env())?;
            if provider == Provider::GoogleAds {
                let cust = inc_str(c, "customer_id");
                if c.account_id != cust {
                    return Err(err(format!(
                        "connector {name} (google_ads) account_id {} must equal incremental.customer_id {}",
                        py_repr(&c.account_id),
                        py_repr(cust)
                    )));
                }
            }
            let (pipe, ds) =
                canonical_connector_scope(provider.as_str(), &c.consumer_id, &c.account_id, None)?;
            if c.pipeline_name != pipe || Some(&c.dataset_name) != ds.as_ref() {
                return Err(err(format!(
                    "connector {name} ({}) pipeline_name and dataset_name must both equal canonical scope {}",
                    provider.as_str(),
                    py_repr(&pipe)
                )));
            }
        }
        Provider::MetaAds => {
            validate_required_env(c, provider.required_env())?;
            if !META_ACCOUNT_RE.is_match(&c.account_id) {
                return Err(err(format!(
                    "connector {name} (meta_ads) account_id must match ^(?:act_)?[0-9]+$"
                )));
            }
            if c.pipeline_name != "meta_ads" || c.dataset_name != "src_dlt_meta_ads" {
                return Err(err(format!(
                    "connector {name} (meta_ads) must use pipeline_name='meta_ads' and dataset_name='src_dlt_meta_ads'"
                )));
            }
        }
        Provider::Stripe => {
            validate_required_env(c, provider.required_env())?;
            let (expected, _) =
                canonical_connector_scope("stripe", &c.consumer_id, &c.account_id, None)?;
            if c.pipeline_name != expected {
                return Err(err(format!(
                    "connector {name} (stripe) pipeline_name must equal canonical scope {}, got {}",
                    py_repr(&expected),
                    py_repr(&c.pipeline_name)
                )));
            }
        }
        Provider::Postgres => {
            validate_required_env(c, provider.required_env())?;
            let (expected, _) =
                canonical_connector_scope("postgres", &c.consumer_id, &c.account_id, None)?;
            if c.pipeline_name != expected || c.dataset_name != expected {
                return Err(err(format!(
                    "connector {name} pipeline_name and dataset_name must equal {}",
                    py_repr(&expected)
                )));
            }
        }
        Provider::Recharge | Provider::Gorgias => {
            validate_required_env(c, provider.required_env())?;
            let (pipe, ds) =
                canonical_connector_scope(provider.as_str(), &c.consumer_id, &c.account_id, None)?;
            let ds = ds.unwrap_or_default();
            if c.pipeline_name != pipe {
                return Err(err(format!(
                    "connector {name} ({}) pipeline_name must be {}",
                    provider.as_str(),
                    py_repr(&pipe)
                )));
            }
            if c.dataset_name != ds {
                return Err(err(format!(
                    "connector {name} ({}) dataset_name must be {}",
                    provider.as_str(),
                    py_repr(&ds)
                )));
            }
        }
        Provider::Okendo => {
            let public = c
                .incremental
                .get("allow_public_reviews")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !c.required_env.is_empty() || !public {
                validate_required_env(c, provider.required_env())?;
            }
            let account = &c.account_id;
            if !OKENDO_ACCOUNT_RE.is_match(account) || account == "." || account.contains("..") {
                return Err(err(format!(
                    "connector {name} (okendo) account_id must be a safe subscriber ID"
                )));
            }
            let (expected, _) = canonical_connector_scope("okendo", &c.consumer_id, account, None)?;
            if c.pipeline_name != expected {
                return Err(err(format!(
                    "connector {name} (okendo) pipeline_name must equal {}",
                    py_repr(&expected)
                )));
            }
            if !SQL_IDENT_RE.is_match(&c.dataset_name) {
                return Err(err(format!(
                    "connector {name} (okendo) dataset_name must be a valid SQL identifier"
                )));
            }
        }
        Provider::Judgeme | Provider::Richpanel | Provider::SearchConsole => {
            if provider == Provider::SearchConsole {
                validate_either_env(
                    c,
                    "GSC_ACCESS_TOKEN",
                    &["GSC_CLIENT_ID", "GSC_CLIENT_SECRET", "GSC_REFRESH_TOKEN"],
                )?;
            } else {
                validate_required_env(c, provider.required_env())?;
            }
            validate_native_account_id(c, provider.as_str())?;
            let (expected, _) =
                canonical_connector_scope(provider.as_str(), &c.consumer_id, &c.account_id, None)?;
            if c.pipeline_name != expected {
                return Err(err(format!(
                    "connector {name} ({}) pipeline_name must equal canonical scope {}, got {}",
                    provider.as_str(),
                    py_repr(&expected),
                    py_repr(&c.pipeline_name)
                )));
            }
        }
        Provider::BigQueryExport => {
            validate_either_env(
                c,
                "BIGQUERY_EXPORT_ACCESS_TOKEN",
                &[
                    "BIGQUERY_EXPORT_CLIENT_ID",
                    "BIGQUERY_EXPORT_CLIENT_SECRET",
                    "BIGQUERY_EXPORT_REFRESH_TOKEN",
                ],
            )?;
            let (expected, _) =
                canonical_connector_scope("bigquery_export", &c.consumer_id, &c.account_id, None)?;
            if c.pipeline_name != expected {
                return Err(err(format!(
                    "connector {name} (bigquery_export) pipeline_name must equal canonical scope {}, got {}",
                    py_repr(&expected),
                    py_repr(&c.pipeline_name)
                )));
            }
            if !BQ_DUCKDB_DATASET_RE.is_match(&c.dataset_name) {
                return Err(err(format!(
                    "connector {name} (bigquery_export) dataset_name must be lowercase snake_case"
                )));
            }
        }
        Provider::DltSource => {
            let Some(source) = c
                .source
                .as_ref()
                .filter(|_| c.kind == ConnectorKind::DltSource)
            else {
                return Err(err(format!(
                    "connector {name} provider dlt_source requires kind dlt_source and source"
                )));
            };
            for token in &source.args_template {
                dlt_check_token(token, "args_template", true)?;
            }
            for token in &source.probe_args {
                dlt_check_token(token, "probe_args", false)?;
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// CLI argument builders
// ---------------------------------------------------------------------------

/// Invocation mode for [`build_cli_args`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InvocationMode {
    /// One historical backfill chunk (`chunk_start`/`chunk_end` required).
    Backfill,
    /// Steady-state incremental tick.
    Incremental,
}

impl InvocationMode {
    /// Python spelling (`"backfill"` / `"incremental"`).
    pub fn as_str(self) -> &'static str {
        match self {
            InvocationMode::Backfill => "backfill",
            InvocationMode::Incremental => "incremental",
        }
    }
}

/// Parameters of Python `build_provider_invocation`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvocationParams {
    /// Mode.
    pub mode: InvocationMode,
    /// Inclusive chunk start (backfill).
    pub chunk_start: Option<NaiveDate>,
    /// Inclusive chunk end (backfill).
    pub chunk_end: Option<NaiveDate>,
    /// Provider phase (Klaviyo: `fast` / `reference` / `all` / ...).
    pub phase: Option<String>,
    /// Clock override (defaults to now).
    pub now_utc: Option<DateTime<Utc>>,
    /// Meta Ads history cursor date.
    pub history_cursor_date: Option<String>,
    /// First chunk of a backfill run.
    pub is_first_chunk: bool,
}

impl InvocationParams {
    /// Incremental tick at `now_utc`.
    pub fn incremental(now_utc: Option<DateTime<Utc>>) -> Self {
        InvocationParams {
            mode: InvocationMode::Incremental,
            chunk_start: None,
            chunk_end: None,
            phase: None,
            now_utc,
            history_cursor_date: None,
            is_first_chunk: false,
        }
    }

    /// Backfill chunk `[start, end]`.
    pub fn backfill(start: NaiveDate, end: NaiveDate, now_utc: Option<DateTime<Utc>>) -> Self {
        InvocationParams {
            mode: InvocationMode::Backfill,
            chunk_start: Some(start),
            chunk_end: Some(end),
            phase: None,
            now_utc,
            history_cursor_date: None,
            is_first_chunk: false,
        }
    }
}

fn invocation_err(msg: impl Into<String>) -> ManifestError {
    ManifestError::Invocation(msg.into())
}

/// Python `str(value)` for incremental JSON scalars.
fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) if n.is_i64() || n.is_u64() => n.to_string(),
        Value::Number(n) => py_float_str(n.as_f64().unwrap_or(0.0)),
        Value::Bool(true) => "True".into(),
        Value::Bool(false) => "False".into(),
        Value::Null => "None".into(),
        other => other.to_string(),
    }
}

fn get_or(inc: &Map<String, Value>, key: &str, default: Value) -> String {
    py_str(inc.get(key).unwrap_or(&default))
}

fn inc_i64(inc: &Map<String, Value>, key: &str, default: i64) -> i64 {
    inc.get(key).and_then(as_int).unwrap_or(default)
}

fn truthy(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Number(n)) => n.as_f64() != Some(0.0),
        Some(Value::Array(a)) => !a.is_empty(),
        Some(Value::Object(o)) => !o.is_empty(),
    }
}

fn tf(b: bool) -> String {
    if b { "true".into() } else { "false".into() }
}

fn midnight_z(d: NaiveDate) -> String {
    format!("{}T00:00:00Z", py_date_iso(&d))
}

fn chunk_pair(
    p: &InvocationParams,
    provider: &str,
) -> Result<(NaiveDate, NaiveDate), ManifestError> {
    match (p.chunk_start, p.chunk_end) {
        (Some(a), Some(b)) => Ok((a, b)),
        _ => Err(invocation_err(format!(
            "{provider} backfill requires chunk_start and chunk_end"
        ))),
    }
}

fn days(n: i64) -> Duration {
    Duration::days(n)
}

fn render_gsc_tail(
    inc: &Map<String, Value>,
    start: NaiveDate,
    end: NaiveDate,
    lookback: i64,
) -> Vec<String> {
    let mut args = vec!["--search-console-args".to_string()];
    for site in inc
        .get("site_urls")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        args.extend(["--site-url".into(), py_str(site)]);
    }
    args.extend([
        "--start-date".into(),
        py_date_iso(&start),
        "--end-date".into(),
        py_date_iso(&end),
        "--lookback-days".into(),
        lookback.to_string(),
    ]);
    for t in inc
        .get("search_types")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        args.extend(["--search-type".into(), py_str(t)]);
    }
    args.extend(["--data-state".into(), get_or(inc, "data_state", s("all"))]);
    for r in inc
        .get("reports")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        args.extend(["--report".into(), py_str(r)]);
    }
    args.extend([
        "--base-url".into(),
        get_or(inc, "base_url", s(GSC_DEFAULT_BASE)),
        "--token-url".into(),
        get_or(inc, "token_url", s(GOOGLE_DEFAULT_TOKEN)),
        "--row-limit".into(),
        get_or(inc, "row_limit", json!(25_000)),
        "--max-pages-per-query".into(),
        get_or(inc, "max_pages_per_query", json!(200)),
        "--timeout-seconds".into(),
        get_or(inc, "timeout_seconds", json!(30)),
        "--max-retries".into(),
        get_or(inc, "max_retries", json!(4)),
    ]);
    args
}

fn render_bq_tail(inc: &Map<String, Value>, window: Option<(NaiveDate, NaiveDate)>) -> Vec<String> {
    let mut args = vec![
        "--bigquery-export-args".to_string(),
        "--source-project".into(),
        py_str(&inc["source_project"]),
        "--source-dataset".into(),
        py_str(&inc["source_dataset"]),
    ];
    for t in inc
        .get("tables")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        args.extend(["--table".into(), py_str(t)]);
    }
    let prefix = inc.get("table_prefix");
    if truthy(prefix)
        && let Some((start, end)) = window
    {
        args.extend([
            "--table-prefix".into(),
            py_str(prefix.expect("checked")),
            "--start-date".into(),
            start.format("%Y%m%d").to_string(),
            "--end-date".into(),
            end.format("%Y%m%d").to_string(),
        ]);
    }
    args.extend([
        "--include-intraday".into(),
        tf(inc
            .get("include_intraday")
            .and_then(Value::as_bool)
            .unwrap_or(false)),
        "--prune-graduated-intraday".into(),
        tf(inc
            .get("prune_graduated_intraday")
            .and_then(Value::as_bool)
            .unwrap_or(true)),
        "--skip-unchanged".into(),
        tf(inc
            .get("skip_unchanged")
            .and_then(Value::as_bool)
            .unwrap_or(true)),
        "--base-url".into(),
        get_or(inc, "base_url", s(BQ_DEFAULT_BASE)),
        "--token-url".into(),
        get_or(inc, "token_url", s(GOOGLE_DEFAULT_TOKEN)),
        "--page-size".into(),
        get_or(inc, "page_size", json!(1000)),
        "--max-pages-per-table".into(),
        get_or(inc, "max_pages_per_table", json!(500)),
        "--max-rows-per-table".into(),
        get_or(inc, "max_rows_per_table", json!(250_000)),
        "--max-tables".into(),
        get_or(inc, "max_tables", json!(100)),
        "--timeout-seconds".into(),
        get_or(inc, "timeout_seconds", json!(30)),
        "--max-retries".into(),
        get_or(inc, "max_retries", json!(4)),
    ]);
    args
}

fn utc_window(
    p: &InvocationParams,
    lookback: i64,
    now: DateTime<Utc>,
    label: &str,
) -> Result<(NaiveDate, NaiveDate), ManifestError> {
    if p.mode == InvocationMode::Backfill {
        return chunk_pair(p, label);
    }
    let today = now.date_naive();
    Ok((today - days(lookback), today))
}

/// Python `dlt_source.render_args`: substitute allowlisted `{name}` tokens; names in
/// `keep` stay verbatim for a later stage; any other placeholder is refused.
pub fn render_dlt_args(
    tokens: &[String],
    values: &[(&str, String)],
    keep: &[&str],
    label: &str,
) -> Result<Vec<String>, ManifestError> {
    let mut out = Vec::with_capacity(tokens.len());
    for token in tokens {
        dlt_check_token(token, label, true)?;
        let mut failure: Option<String> = None;
        let rendered = DLT_PLACEHOLDER_RE.replace_all(token, |caps: &regex::Captures<'_>| {
            let name = &caps[1];
            if let Some((_, v)) = values.iter().find(|(k, _)| *k == name) {
                v.clone()
            } else if keep.contains(&name) {
                caps[0].to_string()
            } else {
                failure = Some(format!(
                    "dlt_source {label} placeholder {{{name}}} is not available here"
                ));
                String::new()
            }
        });
        if let Some(f) = failure {
            return Err(err(f));
        }
        if has_control_chars(&rendered) {
            return Err(err(format!(
                "dlt_source {label} rendered a control character"
            )));
        }
        out.push(rendered.into_owned());
    }
    Ok(out)
}

/// Late `dlt_source` placeholders filled by the worker once runtime paths are known.
pub const DLT_SOURCE_LATE_PLACEHOLDERS: &[&str] = DLT_LATE_PLACEHOLDERS;

/// Python `build_provider_invocation`: the exact provider CLI tail for
/// `archway_runtime_cli run` (or the `dlt_source` argv with late placeholders kept).
pub fn build_cli_args(
    c: &ConnectorSpec,
    p: &InvocationParams,
) -> Result<Vec<String>, ManifestError> {
    let Some(provider) = Provider::parse(&c.provider) else {
        return Ok(c.raw_cli_args.clone());
    };
    let now = p.now_utc.unwrap_or_else(Utc::now);
    let inc = &c.incremental;
    let lookback = inc_i64(inc, "lookback_days", 7);
    let backfill = p.mode == InvocationMode::Backfill;
    let bf_start = if c.backfill.enabled {
        c.backfill.start_date
    } else {
        None
    };
    let args: Vec<String> = match provider {
        Provider::Shopify => {
            let historical_floor = if truthy(inc.get("created_at_min")) {
                py_str(&inc["created_at_min"])
            } else if let Some(d) = bf_start {
                midnight_z(d)
            } else {
                "2019-01-01T00:00:00Z".into()
            };
            let (start_iso, end_iso, created_at_min) = if backfill {
                let (cs, ce) = chunk_pair(p, "shopify")?;
                let start_iso = midnight_z(cs);
                let end_iso = midnight_z(ce + days(1));
                let floor_dt = parse_aware(&historical_floor)
                    .ok_or_else(|| invocation_err("invalid created_at_min"))?;
                let end_dt = parse_aware(&end_iso).ok_or_else(|| invocation_err("invalid end"))?;
                let cam = if floor_dt <= end_dt {
                    historical_floor.clone()
                } else {
                    start_iso.clone()
                };
                (start_iso, end_iso, cam)
            } else {
                let start_day = now.date_naive() - days(lookback);
                (
                    midnight_z(start_day),
                    now.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                    historical_floor.clone(),
                )
            };
            let mut args = vec![
                "--shopify-args".to_string(),
                "--shop-id".into(),
                py_str(&inc["shop_id"]),
                "--shop-url".into(),
                py_str(&inc["shop_url"]),
                "--admin-api-version".into(),
                py_str(&inc["admin_api_version"]),
                "--start-date".into(),
                start_iso,
                "--end-date".into(),
                end_iso,
                "--created-at-min".into(),
                created_at_min,
                "--items-per-page".into(),
                get_or(inc, "items_per_page", json!(250)),
                "--tier".into(),
                get_or(inc, "tier", s("all")),
            ];
            if truthy(inc.get("shard_id")) {
                args.extend(["--shard-id".into(), py_str(&inc["shard_id"])]);
            }
            args
        }
        Provider::Klaviyo => {
            let phase = p.phase.clone().unwrap_or_else(|| {
                if backfill {
                    "all".into()
                } else {
                    "fast".into()
                }
            });
            let max_req = if phase == "reference" {
                get_or(inc, "reference_max_requests", json!(2000))
            } else {
                get_or(inc, "max_requests", json!(500))
            };
            let floor_iso = if let Some(cs) = p.chunk_start {
                midnight_z(cs)
            } else if let Some(d) = bf_start {
                midnight_z(d)
            } else {
                midnight_z(now.date_naive() - days(lookback.max(30)))
            };
            vec![
                "--klaviyo-args".to_string(),
                "--phase".into(),
                phase,
                "--profiles-initial-value".into(),
                get_or(inc, "profiles_initial_value", s(floor_iso.clone())),
                "--event-floor".into(),
                get_or(inc, "event_floor", s(floor_iso)),
                "--api-base-url".into(),
                format!("{}/", py_str(&inc["api_base_url"]).trim_end_matches('/')),
                "--api-revision".into(),
                py_str(&inc["api_revision"]),
                "--max-requests".into(),
                max_req,
                "--timeout-seconds".into(),
                get_or(inc, "timeout_seconds", json!(600)),
                "--events-max-extract-seconds".into(),
                get_or(inc, "events_max_extract_seconds", json!(300)),
                "--fast-lag-seconds".into(),
                get_or(inc, "fast_lag_seconds", json!(900)),
                "--catchup-after-seconds".into(),
                get_or(inc, "catchup_after_seconds", json!(7200)),
                "--steady-page-size".into(),
                get_or(inc, "steady_page_size", json!(100)),
                "--catchup-page-size".into(),
                get_or(inc, "catchup_page_size", json!(200)),
                "--repull-days".into(),
                get_or(inc, "repull_days", json!(lookback.clamp(1, 7))),
                "--timezone".into(),
                py_str(&inc["timezone"]),
                "--repull-page-size".into(),
                get_or(inc, "repull_page_size", json!(100)),
                "--repull-p95-seconds".into(),
                get_or(inc, "repull_p95_seconds", json!(120)),
                "--repull-margin-seconds".into(),
                get_or(inc, "repull_margin_seconds", json!(60)),
                "--repull-max-per-local-day".into(),
                get_or(inc, "repull_max_per_local_day", json!(2)),
            ]
        }
        Provider::MetaAds => {
            let (since, until) = if backfill {
                let (cs, ce) = chunk_pair(p, "meta_ads")?;
                (py_date_iso(&cs), py_date_iso(&ce))
            } else {
                (
                    py_date_iso(&(now.date_naive() - days(lookback))),
                    py_date_iso(&now.date_naive()),
                )
            };
            let mut args = vec![
                "--meta-args".to_string(),
                "--insights-since".into(),
                since,
                "--insights-until".into(),
                until,
                "--api-version".into(),
                py_str(&inc["api_version"]),
                "--tier".into(),
                get_or(inc, "tier", s("fast")),
            ];
            let use_hist = inc
                .get("use_history_updated_since")
                .is_none_or(|v| truthy(Some(v)));
            if let Some(cursor) = p
                .history_cursor_date
                .as_ref()
                .filter(|c| use_hist && !c.is_empty())
            {
                args.extend(["--history-updated-since".into(), cursor.clone()]);
            }
            args
        }
        Provider::Stripe => {
            let mut args = vec![
                "--stripe-args".to_string(),
                "--base-url".into(),
                get_or(inc, "base_url", s(STRIPE_DEFAULT_BASE)),
                "--page-size".into(),
                get_or(inc, "page_size", json!(100)),
                "--max-pages".into(),
                get_or(inc, "max_pages", json!(500)),
                "--lookback-days".into(),
                lookback.to_string(),
                "--include-disputes".into(),
                tf(inc.get("include_disputes").is_none_or(|v| truthy(Some(v)))),
                "--include-payouts".into(),
                tf(inc.get("include_payouts").is_none_or(|v| truthy(Some(v)))),
                "--timeout-seconds".into(),
                get_or(inc, "timeout_seconds", json!(30)),
                "--max-retries".into(),
                get_or(inc, "max_retries", json!(4)),
            ];
            if truthy(inc.get("stripe_account")) {
                args.extend(["--stripe-account".into(), py_str(&inc["stripe_account"])]);
            }
            if truthy(inc.get("stripe_version")) {
                args.extend(["--stripe-version".into(), py_str(&inc["stripe_version"])]);
            }
            if backfill {
                let (cs, ce) = chunk_pair(p, "stripe")?;
                args.extend([
                    "--created-since".into(),
                    midnight_z(cs),
                    "--created-until".into(),
                    format!("{}T23:59:59Z", py_date_iso(&ce)),
                ]);
            }
            args
        }
        Provider::GoogleAds => {
            let ref_date = py_date_iso(&now.date_naive());
            let (start, end, full_sweep) = if backfill {
                let (cs, ce) = chunk_pair(p, "google_ads")?;
                (py_date_iso(&cs), py_date_iso(&ce), "true")
            } else {
                (
                    py_date_iso(&(now.date_naive() - days(lookback))),
                    ref_date.clone(),
                    "false",
                )
            };
            vec![
                "--google-ads-args".to_string(),
                "--customer-id".into(),
                py_str(&inc["customer_id"]),
                "--api-version".into(),
                py_str(&inc["api_version"]),
                "--start-date".into(),
                start,
                "--end-date".into(),
                end,
                "--reference-date".into(),
                ref_date,
                "--lookback-days".into(),
                lookback.max(1).to_string(),
                "--full-sweep".into(),
                full_sweep.into(),
                "--completed-window-policy".into(),
                get_or(
                    inc,
                    "completed_window_policy",
                    s("replace_completed_window_v1"),
                ),
            ]
        }
        Provider::Postgres => {
            let mut args = vec!["--postgres-args".to_string()];
            if truthy(inc.get("allow_primary_readonly")) {
                args.push("--allow-primary-readonly".into());
            }
            let mut has_merge = false;
            for table in inc
                .get("tables")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let t = table
                    .as_object()
                    .ok_or_else(|| invocation_err("postgres table spec must be an object"))?;
                let name = py_str(&t["name"]);
                let pk: Vec<String> = t["primary_key"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(py_str)
                    .collect();
                let mode = py_str(&t["mode"]);
                let mut spec = format!("{name}:{}:{mode}", pk.join(","));
                if mode == "merge" {
                    has_merge = true;
                    spec.push(':');
                    spec.push_str(&py_str(&t["cursor_column"]));
                }
                args.extend(["--table".into(), spec]);
                for col in t["exclude_columns"].as_array().into_iter().flatten() {
                    args.extend(["--exclude".into(), format!("{name}:{}", py_str(col))]);
                }
                if let Some(tomb) = t.get("tombstone_column") {
                    args.extend(["--tombstone".into(), format!("{name}:{}", py_str(tomb))]);
                }
            }
            let timeout = inc
                .get("timeout_seconds")
                .and_then(Value::as_f64)
                .unwrap_or(300.0);
            args.extend([
                "--statement-timeout-ms".into(),
                format!("{}", (timeout * 1000.0).round_ties_even() as i64),
                "--chunk-size".into(),
                py_str(&inc["chunk_size"]),
                "--max-rows-per-table".into(),
                py_str(&inc["max_rows_per_table"]),
            ]);
            if has_merge {
                let (start, end) = if backfill {
                    match (p.chunk_start, p.chunk_end) {
                        (Some(a), Some(b)) if a <= b => (midnight_z(a), midnight_z(b + days(1))),
                        _ => {
                            return Err(invocation_err(
                                "postgres backfill requires ordered chunk_start and chunk_end",
                            ));
                        }
                    }
                } else {
                    (
                        py_isoformat_utc_z(&(now - days(lookback))),
                        py_isoformat_utc_z(&now),
                    )
                };
                args.extend(["--start-at".into(), start, "--end-at".into(), end]);
            }
            if args.len() - 1 > 128
                || args.iter().any(|a| a.chars().count() > 2048)
                || args[1..].iter().map(|a| a.chars().count()).sum::<usize>() > 16_384
            {
                return Err(invocation_err(
                    "postgres arguments exceed native CLI limits",
                ));
            }
            args
        }
        Provider::Recharge => {
            let (start, end) = if backfill {
                match (p.chunk_start, p.chunk_end) {
                    (Some(a), Some(b)) if a <= b => (bf_start.unwrap_or(a), b + days(1)),
                    _ => {
                        return Err(invocation_err(
                            "recharge backfill requires chunk_start <= chunk_end",
                        ));
                    }
                }
            } else {
                let today = now.date_naive();
                let start = bf_start.unwrap_or(today - days(lookback));
                (start, today.max(start) + days(1))
            };
            if start >= end {
                return Err(invocation_err(
                    "recharge start_date must be earlier than end_date",
                ));
            }
            vec![
                "--recharge-api-version".to_string(),
                py_str(&inc["api_version"]),
                "--recharge-start-date".into(),
                py_date_iso(&start),
                "--recharge-end-date".into(),
                py_date_iso(&end),
            ]
        }
        Provider::Gorgias => {
            if backfill && p.chunk_start.is_none() {
                return Err(invocation_err("gorgias backfill requires chunk_start"));
            }
            let floor = bf_start.or(if backfill { p.chunk_start } else { None });
            let initial = match floor {
                Some(f) => midnight_z(f),
                None => py_isoformat_utc_z(&(now - days(lookback))),
            };
            vec![
                "--base-url".to_string(),
                py_str(&inc["base_url"]),
                "--initial-value".into(),
                initial,
                "--page-limit".into(),
                py_str(&inc["page_limit"]),
                "--max-requests".into(),
                py_str(&inc["max_requests"]),
            ]
        }
        Provider::Okendo => {
            let (since, until) = if backfill {
                match (p.chunk_start, p.chunk_end) {
                    (Some(a), Some(b)) if a <= b => (midnight_z(a), midnight_z(b + days(1))),
                    _ => {
                        return Err(invocation_err(
                            "okendo backfill requires chunk_start <= chunk_end",
                        ));
                    }
                }
            } else {
                (
                    py_isoformat_utc_z(&(now - days(lookback))),
                    py_isoformat_utc_z(&now),
                )
            };
            let mut args = vec![
                "--okendo-args".to_string(),
                "--base-url".into(),
                py_str(&inc["base_url"]),
                "--page-size".into(),
                py_str(&inc["page_size"]),
                "--max-pages".into(),
                py_str(&inc["max_pages"]),
                "--timeout-seconds".into(),
                py_str(&inc["timeout_seconds"]),
                "--max-retries".into(),
                py_str(&inc["max_retries"]),
                "--since".into(),
                since,
                "--until".into(),
                until,
            ];
            if truthy(inc.get("allow_public_reviews")) {
                args.push("--allow-public-reviews".into());
            }
            args
        }
        Provider::Judgeme => {
            let mut args = vec![
                "--judgeme-args".to_string(),
                "--shop-domain".into(),
                py_str(&inc["shop_domain"]),
                "--base-url".into(),
                get_or(inc, "base_url", s(JUDGEME_DEFAULT_BASE)),
                "--per-page".into(),
                get_or(inc, "per_page", json!(100)),
                "--max-pages".into(),
                get_or(inc, "max_pages", json!(500)),
                "--include-products".into(),
                tf(inc.get("include_products").is_none_or(|v| truthy(Some(v)))),
            ];
            if let Some(published) = inc.get("published").filter(|v| !v.is_null()) {
                args.extend(["--published".into(), tf(truthy(Some(published)))]);
            }
            args.extend([
                "--timeout-seconds".into(),
                get_or(inc, "timeout_seconds", json!(30)),
                "--max-retries".into(),
                get_or(inc, "max_retries", json!(4)),
            ]);
            args
        }
        Provider::Richpanel => {
            let since = if backfill {
                let (cs, _) = chunk_pair(p, "richpanel")?;
                midnight_z(cs)
            } else {
                let trimmed = now.with_nanosecond_zero();
                (trimmed - days(lookback))
                    .format("%Y-%m-%dT%H:%M:%SZ")
                    .to_string()
            };
            vec![
                "--richpanel-args".to_string(),
                "--base-url".into(),
                get_or(inc, "base_url", s(RICHPANEL_DEFAULT_BASE)),
                "--page-size".into(),
                get_or(inc, "page_size", json!(50)),
                "--max-pages".into(),
                get_or(inc, "max_pages", json!(500)),
                "--lookback-minutes".into(),
                get_or(inc, "lookback_minutes", json!(15)),
                "--include-customers".into(),
                tf(inc.get("include_customers").is_none_or(|v| truthy(Some(v)))),
                "--updated-since".into(),
                since,
                "--timeout-seconds".into(),
                get_or(inc, "timeout_seconds", json!(30)),
                "--max-retries".into(),
                get_or(inc, "max_retries", json!(4)),
            ]
        }
        Provider::SearchConsole => {
            let (start, end) = utc_window(p, lookback, now, "search_console")?;
            let mut lb = lookback;
            if backfill {
                let span = (end - start).num_days() + 1;
                lb = lb.max(span);
                if lb > MAX_NATIVE_LOOKBACK_DAYS {
                    return Err(invocation_err(format!(
                        "search_console backfill chunk spans {span} days; the native lookback cap is {MAX_NATIVE_LOOKBACK_DAYS}"
                    )));
                }
            }
            render_gsc_tail(inc, start, end, lb)
        }
        Provider::BigQueryExport => {
            let window = if truthy(inc.get("table_prefix")) {
                Some(utc_window(p, lookback, now, "bigquery_export")?)
            } else {
                None
            };
            render_bq_tail(inc, window)
        }
        Provider::DltSource => {
            let source = c.source.as_ref().ok_or_else(|| {
                err(format!(
                    "connector {} has no dlt_source definition",
                    q(&c.name)
                ))
            })?;
            let (start, end) = if backfill {
                chunk_pair(p, "dlt_source")?
            } else {
                let end = now.date_naive();
                (end - days(lookback), end)
            };
            let values = [
                ("mode", p.mode.as_str().to_string()),
                ("chunk_start", py_date_iso(&start)),
                ("chunk_end", py_date_iso(&end)),
                ("lookback_days", lookback.to_string()),
                ("dataset_name", c.dataset_name.clone()),
            ];
            render_dlt_args(
                &source.args_template,
                &values,
                DLT_LATE_PLACEHOLDERS,
                "args_template",
            )?
        }
    };
    Ok(args)
}

trait WithNanosZero {
    fn with_nanosecond_zero(self) -> Self;
}

impl WithNanosZero for DateTime<Utc> {
    fn with_nanosecond_zero(self) -> Self {
        use chrono::Timelike;
        self.with_nanosecond(0).unwrap_or(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_scopes_match_python_fixtures() {
        let cases: &[(&str, &str, &str, &str, Option<&str>)] = &[
            (
                "klaviyo",
                "example-store",
                "EXAMPLE_KLAVIYO_ACCT",
                "klaviyo_86a48f983c2675b0cedb7cc1",
                Some("klaviyo_86a48f983c2675b0cedb7cc1"),
            ),
            (
                "google_ads",
                "example-store",
                "1111111111",
                "google_ads_1111111111_ca5ec800a911",
                Some("google_ads_1111111111_ca5ec800a911"),
            ),
            (
                "postgres",
                "example-store",
                "example-app-db",
                "postgres_5de4abf1b52d4133d24d1efa",
                Some("postgres_5de4abf1b52d4133d24d1efa"),
            ),
            (
                "recharge",
                "example-store",
                "example-recharge",
                "recharge_example_store_example_recharge_24f4957ba327fd57",
                Some("recharge_example_store_example_recharge_24f4957ba327fd57_raw"),
            ),
            (
                "gorgias",
                "example-store",
                "example-helpdesk",
                "gorgias_68343441ebe5568091afada6",
                Some("gorgias_68343441ebe5568091afada6"),
            ),
            (
                "okendo",
                "example-store",
                "example-reviews-store",
                "okendo_9b3cef58027644ce5f97ac72",
                None,
            ),
            (
                "bigquery_export",
                "example-store",
                "example-ga4-export",
                "bq_export_65ede0c4280b3cb99f582b8d",
                None,
            ),
            (
                "stripe",
                "tenant2-internal",
                "acct_EXAMPLETENANT2",
                "stripe_fb1ec292583fd926063e5599",
                None,
            ),
            (
                "postgres",
                "tenant2-internal",
                "tenant2-example-db",
                "postgres_061b4cbc83c773c0f773ed0a",
                Some("postgres_061b4cbc83c773c0f773ed0a"),
            ),
            ("shopify", "x", "y", "shopify", None),
            ("meta_ads", "x", "y", "meta_ads", Some("src_dlt_meta_ads")),
        ];
        for (provider, consumer, account, pipe, ds) in cases {
            let (p, d) = canonical_connector_scope(provider, consumer, account, None).unwrap();
            assert_eq!(&p, pipe, "{provider}");
            assert_eq!(d.as_deref(), *ds, "{provider}");
        }
        assert_eq!(
            canonical_connector_scope("shopify", "x", "y", Some("eu"))
                .unwrap()
                .0,
            "shopify_eu"
        );
        assert!(canonical_connector_scope("dlt_source", "x", "y", None).is_err());
        assert!(canonical_connector_scope("nope", "x", "y", None).is_err());
        assert!(canonical_connector_scope("recharge", "a b", "y", None).is_err());
    }

    #[test]
    fn dlt_tokens() {
        dlt_check_token("--start={chunk_start}", "args_template", true).unwrap();
        for bad in [
            "a;b",
            "$(x)",
            "a|b",
            "`x`",
            "a>b",
            "--config=x",
            "--conf",
            "-c",
            "-cfoo",
            "{evil}",
            "{mode",
        ] {
            assert!(
                dlt_check_token(bad, "args_template", true).is_err(),
                "{bad}"
            );
        }
        assert!(dlt_check_token("{mode}", "probe_args", false).is_err());
        let rendered = render_dlt_args(
            &["--m={mode}".into(), "{database_path}".into()],
            &[("mode", "incremental".into())],
            DLT_LATE_PLACEHOLDERS,
            "args_template",
        )
        .unwrap();
        assert_eq!(rendered, vec!["--m=incremental", "{database_path}"]);
        assert!(render_dlt_args(&["{database_path}".into()], &[], &[], "cli_args").is_err());
    }
}
