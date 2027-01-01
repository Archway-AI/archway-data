//! Commerce & Migration Cockpit (`/studio`), mounted on the read-only dashboard router.
//!
//! This crate links no database driver. A [`StudioBackend`] supplies KPIs, schema metadata
//! and read-only query results. Every route inherits the dashboard's Host/Origin guard,
//! security headers and blocking-task semaphore, and every string value in a response is
//! scrubbed against the manifest's secrets before it leaves the process.

use super::{Dashboard, scrub, status};
use archway_data_ledger::SyncLedger;
use archway_data_manifest::{StoreManifest, parse_strict_json};
use archway_data_ops::savings::{Pricing, what_if};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, RawQuery, State},
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::SystemTime};

/// Read-only data access for the cockpit. Implementations must never create or modify a
/// database, must confine themselves to the manifest's local DuckDB files, and must
/// enforce their own read-only SQL admission in [`StudioBackend::query`]. Error strings
/// are shown to the operator after secret scrubbing, so they must not contain row data.
pub trait StudioBackend: Send + Sync {
    /// Commerce KPIs: `totals`, `channels`, `sources` and a contiguous `daily` calendar
    /// series of at most 30 days. An optional `status` must be one of [`KPI_STATUSES`]:
    /// a configured source that failed makes the document `partial`, never `ok`. Money
    /// from different currencies is never summed.
    fn kpis(&self, manifest: &StoreManifest) -> Result<Value, String>;
    /// Tables and views per enabled connector, with `objects_truncated`,
    /// `columns_truncated` and `row_count_exact` flags.
    fn schema(&self, manifest: &StoreManifest) -> Result<Value, String>;
    /// `{columns, column_types, rows, row_count, truncated}` for at most `limit` rows.
    /// Integers beyond JavaScript's safe range are decimal strings.
    fn query(
        &self,
        manifest: &StoreManifest,
        connector: &str,
        sql: &str,
        limit: usize,
    ) -> Result<Value, String>;
}

pub const STUDIO_HTML: &str = include_str!("studio.html");

/// Hashes of the single inline `<script>` and `<style>` element in [`STUDIO_HTML`].
/// `tests/studio.rs` recomputes both digests from the page.
pub const STUDIO_CSP: &str = concat!(
    "default-src 'none'; ",
    "script-src 'sha256-A+pD55MKA/c3KKMI+0x+qEBr8qbjk521I5zXHTeexQg='; ",
    "style-src 'sha256-tkrSsLQSXBADbGAZXKXIww41ph+IG/dFSVzolNt8CW0='; ",
    "img-src 'self'; connect-src 'self'; ",
    "frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
);

/// Statuses a backend may report for its KPI document. Absent means `ok`.
pub const KPI_STATUSES: [&str; 4] = ["ok", "partial", "empty", "unavailable"];

pub const MAX_QUERY_BODY_BYTES: usize = 32 * 1024;
pub const MAX_SQL_BYTES: usize = 16 * 1024;
pub const DEFAULT_QUERY_LIMIT: usize = 100;
pub const MAX_QUERY_LIMIT: usize = 500;
pub const MAX_SAVINGS_MAR: u64 = 1_000_000_000;

pub(super) fn routes() -> Router<Arc<Dashboard>> {
    Router::new()
        .route("/studio", get(page))
        .route("/api/studio/kpis", get(kpis))
        .route("/api/studio/schema", get(schema))
        .route("/api/studio/savings", get(savings))
        .route(
            "/api/studio/query",
            post(query).layer(DefaultBodyLimit::max(MAX_QUERY_BODY_BYTES)),
        )
}

async fn page() -> Response {
    let mut response = Html(STUDIO_HTML).into_response();
    // The dashboard header layer keeps a policy the handler already set.
    response.headers_mut().insert(
        header::CONTENT_SECURITY_POLICY,
        header::HeaderValue::from_static(STUDIO_CSP),
    );
    response
}

type Output = (StatusCode, Json<Value>);

fn reply(code: StatusCode, body: Value) -> Output {
    (code, Json(body))
}

fn rejected(code: StatusCode, message: &str) -> Output {
    reply(code, json!({"status": "rejected", "error": message}))
}

fn no_backend() -> Output {
    reply(
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"status": "unavailable", "reason": "Studio data backend is not configured"}),
    )
}

/// Run `work` on the bounded blocking pool and scrub every string value it returns.
async fn blocking(
    app: Arc<Dashboard>,
    work: impl FnOnce(&Dashboard) -> Output + Send + 'static,
) -> Output {
    let Ok(permit) = app.blocking_slots.clone().acquire_owned().await else {
        return super::unavailable();
    };
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let (code, Json(mut body)) = work(&app);
        scrub(&mut body, &app.secrets);
        (code, Json(body))
    })
    .await
    .unwrap_or_else(|_| super::unavailable())
}

async fn kpis(State(app): State<Arc<Dashboard>>) -> Output {
    blocking(app, |app| {
        let manifest = &app.manifest;
        let connectors: Vec<_> = manifest
            .enabled_connectors()
            .map(|c| c.name.clone())
            .collect();
        let mut body = json!({
            "schema": "archway.studio-kpis/1",
            "merchant_id": manifest.merchant_id,
            "version": env!("CARGO_PKG_VERSION"),
            "active_connectors": connectors.len(),
            "connectors": connectors,
            "parity": parity(manifest),
        });
        let data = match &app.studio {
            None => Err("Studio data backend is not configured".to_owned()),
            Some(backend) => backend.kpis(manifest),
        };
        match data {
            Ok(Value::Object(fields))
                if fields
                    .get("status")
                    .is_some_and(|s| !s.as_str().is_some_and(|s| KPI_STATUSES.contains(&s))) =>
            {
                body["status"] = json!("unavailable");
                body["reason"] = json!("Studio backend returned an invalid KPI status");
            }
            Ok(Value::Object(fields)) => {
                body["status"] = json!("ok");
                for (key, value) in fields {
                    if !matches!(
                        key.as_str(),
                        "merchant_id" | "version" | "parity" | "schema"
                    ) {
                        body[key] = value;
                    }
                }
            }
            Ok(_) => {
                body["status"] = json!("unavailable");
                body["reason"] = json!("Studio backend returned an invalid KPI document");
            }
            Err(reason) => {
                body["status"] = json!("unavailable");
                body["reason"] = json!(reason);
            }
        }
        reply(StatusCode::OK, body)
    })
    .await
}

/// Latest reconciliation outcome per enabled connector from the read-only ledger.
fn parity(manifest: &StoreManifest) -> Value {
    let Ok(ledger) = SyncLedger::open_read_only(&manifest.state_root) else {
        return json!({"status": "unknown", "connectors": []});
    };
    let mut rows = Vec::new();
    let mut overall = "unknown";
    for connector in manifest.enabled_connectors() {
        let Ok(state) = ledger.get_connector_state(&connector.name) else {
            return json!({"status": "unknown", "connectors": []});
        };
        let value = status(&json!(
            state.as_ref().and_then(|s| s.last_parity_status.as_deref())
        ));
        match value.as_str() {
            Some("ok") if overall == "unknown" => overall = "ok",
            Some("ok") | None => {}
            Some(_) => overall = "attention",
        }
        rows.push(json!({"connector": connector.name, "status": value}));
    }
    json!({"status": overall, "connectors": rows})
}

async fn schema(State(app): State<Arc<Dashboard>>) -> Output {
    blocking(app, |app| {
        let Some(backend) = &app.studio else {
            return no_backend();
        };
        match backend.schema(&app.manifest) {
            Ok(value) => reply(StatusCode::OK, value),
            Err(reason) => reply(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"status": "unavailable", "reason": reason}),
            ),
        }
    })
    .await
}

fn parse_mar(query: Option<&str>) -> Result<u64, &'static str> {
    let mut mar = None;
    for pair in query
        .unwrap_or_default()
        .split('&')
        .filter(|p| !p.is_empty())
    {
        match pair.split_once('=') {
            Some(("mar", value)) if mar.is_none() => mar = Some(value),
            _ => return Err("Expected exactly one mar query parameter"),
        }
    }
    let value = mar.ok_or("Expected exactly one mar query parameter")?;
    if value.is_empty() || value.len() > 10 || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err("mar must be an integer between 0 and 1000000000");
    }
    value
        .parse::<u64>()
        .ok()
        .filter(|m| *m <= MAX_SAVINGS_MAR)
        .ok_or("mar must be an integer between 0 and 1000000000")
}

async fn savings(RawQuery(query): RawQuery) -> Output {
    let mar = match parse_mar(query.as_deref()) {
        Ok(mar) => mar,
        Err(message) => return rejected(StatusCode::BAD_REQUEST, message),
    };
    match what_if(mar, Pricing::default(), SystemTime::now().into())
        .map_err(drop)
        .and_then(|report| serde_json::to_value(report).map_err(drop))
    {
        Ok(report) => reply(StatusCode::OK, report),
        Err(()) => rejected(StatusCode::BAD_REQUEST, "Cannot price this MAR value"),
    }
}

struct QueryRequest {
    connector: String,
    sql: String,
    limit: usize,
}

fn parse_query(body: &[u8]) -> Result<QueryRequest, &'static str> {
    const INVALID: &str = "Expected a JSON object with connector, sql and optional limit";
    let text = std::str::from_utf8(body).map_err(|_| INVALID)?;
    // Keep parser diagnostics, which can quote request data, off the wire.
    let Value::Object(mut fields) = parse_strict_json(text).map_err(|_| INVALID)? else {
        return Err(INVALID);
    };
    let connector = match fields.remove("connector") {
        Some(Value::String(s)) => s,
        _ => return Err(INVALID),
    };
    let sql = match fields.remove("sql") {
        Some(Value::String(s)) => s,
        _ => return Err(INVALID),
    };
    let limit = match fields.remove("limit") {
        None | Some(Value::Null) => DEFAULT_QUERY_LIMIT,
        Some(Value::Number(n)) => match (n.as_u64(), n.as_i64()) {
            (Some(n), _) => usize::try_from(n).unwrap_or(MAX_QUERY_LIMIT),
            (None, Some(_)) => 1,
            _ => return Err(INVALID),
        }
        .clamp(1, MAX_QUERY_LIMIT),
        Some(_) => return Err(INVALID),
    };
    if !fields.is_empty() {
        return Err(INVALID);
    }
    if sql.trim().is_empty() || sql.len() > MAX_SQL_BYTES {
        return Err("sql must be non-empty and at most 16384 bytes");
    }
    Ok(QueryRequest {
        connector,
        sql,
        limit,
    })
}

fn json_content_type(headers: &HeaderMap) -> bool {
    let mut types = headers.get_all(header::CONTENT_TYPE).iter();
    types.next().and_then(|h| h.to_str().ok()).is_some_and(|s| {
        s.split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .eq_ignore_ascii_case("application/json")
    }) && types.next().is_none()
}

fn same_origin_fetch(headers: &HeaderMap) -> bool {
    let mut sites = headers.get_all("sec-fetch-site").iter();
    match sites.next() {
        None => true,
        Some(site) => site == "same-origin" && sites.next().is_none(),
    }
}

async fn query(State(app): State<Arc<Dashboard>>, headers: HeaderMap, body: Bytes) -> Output {
    if !same_origin_fetch(&headers) {
        return rejected(StatusCode::FORBIDDEN, "Cross-site requests are not allowed");
    }
    if !json_content_type(&headers) {
        return rejected(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Content-Type must be application/json",
        );
    }
    let request = match parse_query(&body) {
        Ok(request) => request,
        Err(message) => return rejected(StatusCode::BAD_REQUEST, message),
    };
    if !app
        .manifest
        .enabled_connectors()
        .any(|c| c.name == request.connector)
    {
        return rejected(
            StatusCode::BAD_REQUEST,
            "connector must name an enabled connector in this manifest",
        );
    }
    if app.studio.is_none() {
        return no_backend();
    }
    blocking(app, move |app| {
        let Some(backend) = &app.studio else {
            return no_backend();
        };
        let started = std::time::Instant::now();
        match backend.query(
            &app.manifest,
            &request.connector,
            &request.sql,
            request.limit,
        ) {
            Ok(Value::Object(mut fields)) => {
                fields.insert(
                    "elapsed_ms".into(),
                    json!(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)),
                );
                fields.insert("connector".into(), json!(request.connector));
                fields.insert("limit".into(), json!(request.limit));
                reply(StatusCode::OK, Value::Object(fields))
            }
            Ok(_) => rejected(
                StatusCode::BAD_GATEWAY,
                "Studio backend returned an invalid result",
            ),
            Err(message) => rejected(StatusCode::BAD_REQUEST, &message),
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mar_parameter_is_bounded_and_strict() {
        assert_eq!(parse_mar(Some("mar=0")), Ok(0));
        assert_eq!(parse_mar(Some("mar=1000000000")), Ok(1_000_000_000));
        for bad in [
            None,
            Some(""),
            Some("mar="),
            Some("mar=1000000001"),
            Some("mar=-1"),
            Some("mar=1e6"),
            Some("mar=+5"),
            Some("mar=1&mar=2"),
            Some("mar=1&x=2"),
            Some("mar=99999999999999999999"),
        ] {
            assert!(parse_mar(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn query_body_has_a_closed_key_set_and_clamped_limit() {
        let parse = |s: &str| parse_query(s.as_bytes());
        let ok = parse(r#"{"connector":"a","sql":"SELECT 1"}"#).unwrap();
        assert_eq!(ok.limit, DEFAULT_QUERY_LIMIT);
        assert_eq!(
            parse(r#"{"connector":"a","sql":"SELECT 1","limit":0}"#)
                .unwrap()
                .limit,
            1
        );
        assert_eq!(
            parse(r#"{"connector":"a","sql":"SELECT 1","limit":-5}"#)
                .unwrap()
                .limit,
            1
        );
        assert_eq!(
            parse(r#"{"connector":"a","sql":"SELECT 1","limit":99999}"#)
                .unwrap()
                .limit,
            500
        );
        for bad in [
            r#"{"connector":"a","sql":"SELECT 1","extra":1}"#,
            r#"{"connector":"a","connector":"b","sql":"SELECT 1"}"#,
            r#"{"connector":"a","sql":"   "}"#,
            r#"{"connector":1,"sql":"SELECT 1"}"#,
            r#"{"connector":"a","sql":"SELECT 1","limit":1.5}"#,
            r#"{"connector":"a","sql":"SELECT 1","limit":"5"}"#,
            r#"["a"]"#,
            "not json",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        let long = format!(
            r#"{{"connector":"a","sql":"SELECT {}"}}"#,
            "1".repeat(MAX_SQL_BYTES)
        );
        assert!(parse(&long).is_err());
    }
}
