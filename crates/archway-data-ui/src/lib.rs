//! Read-only tenant dashboard. The caller supplies one validated manifest per server.
#![forbid(unsafe_code)]

mod receipts;
pub mod setup;
pub mod studio;

pub use studio::StudioBackend;

use archway_data_core::secrets::{KNOWN_STATUS_LITERALS, scrub_str, secret_variants};
use archway_data_ledger::{LedgerError, SyncLedger, parse_iso_utc};
use archway_data_manifest::StoreManifest;
use archway_data_ops::{
    HealthOptions, NativeSpec, healthcheck_manifest, run_doctor, source_and_manifest_secrets,
};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::{Next, from_fn_with_state, map_response},
    response::{Html, Response},
    routing::get,
};
use serde_json::{Value, json};
use std::{collections::HashMap, io, net::SocketAddr, sync::Arc};
use tokio::{net::TcpListener, sync::Semaphore};

pub const DEFAULT_UI_ADDR: &str = "127.0.0.1:4120";

pub async fn bind(addr: SocketAddr, allow_non_loopback: bool) -> io::Result<TcpListener> {
    if !addr.ip().is_loopback() && !allow_non_loopback {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "UI requires a loopback address",
        ));
    }
    TcpListener::bind(addr).await
}

pub async fn serve(
    manifest: StoreManifest,
    options: HealthOptions,
    addr: SocketAddr,
    allow_non_loopback: bool,
) -> io::Result<()> {
    let listener = bind(addr, allow_non_loopback).await?;
    let app = router_at(manifest, options, listener.local_addr()?);
    axum::serve(listener, app).await
}

struct Dashboard {
    manifest: StoreManifest,
    options: HealthOptions,
    secrets: Vec<String>,
    present_env: HashMap<String, String>,
    blocking_slots: Arc<Semaphore>,
    studio: Option<Arc<dyn StudioBackend>>,
}

pub fn router(manifest: StoreManifest, options: HealthOptions) -> Router {
    router_at(manifest, options, DEFAULT_UI_ADDR.parse().unwrap())
}

/// Use the listener's actual local address, including the assigned port for a port-zero bind.
pub fn router_at(manifest: StoreManifest, options: HealthOptions, addr: SocketAddr) -> Router {
    router_at_with_studio(manifest, options, addr, None)
}

/// [`router_at`] plus the `/studio` cockpit. Without a backend the cockpit page still loads
/// and its data endpoints answer with a structured `unavailable` status.
pub fn router_at_with_studio(
    manifest: StoreManifest,
    options: HealthOptions,
    addr: SocketAddr,
    studio: Option<Arc<dyn StudioBackend>>,
) -> Router {
    let port = addr.port();
    let bound = addr.to_string();
    let (ip, _) = bound.rsplit_once(':').unwrap();
    let mut authorities = Vec::new();
    for host in [ip, "127.0.0.1", "localhost", "[::1]"] {
        authorities.push(format!("{host}:{port}"));
        if port == 80 {
            authorities.push(host.to_owned());
        }
    }
    let mut names = source_and_manifest_secrets(&manifest);
    // Doctor also checks non-secret transport settings such as usernames.
    for destination in std::iter::once(&manifest.destination).chain(
        manifest.connectors.iter().flat_map(|connector| {
            std::iter::once(&connector.destination)
                .chain(connector.publish_targets.iter().map(|t| &t.destination))
        }),
    ) {
        names.extend(destination.env_names().into_iter().map(str::to_owned));
    }
    let mut secrets = Vec::new();
    let mut present_env = HashMap::new();
    for name in names {
        if let Ok(value) = std::env::var(&name)
            && !value.trim().is_empty()
        {
            secrets.extend(secret_variants(&value));
            // The offline checks only need presence. Keep values out of their input.
            present_env.insert(name, "present".to_owned());
        }
    }
    for connector in manifest.enabled_connectors() {
        if let Ok(Some(source)) = NativeSpec::load(connector) {
            for name in source
                .required_env_names()
                .into_iter()
                .chain(connector.required_env.iter().map(String::as_str))
            {
                if !present_env.contains_key(name)
                    && std::env::var(name).is_ok_and(|value| !value.trim().is_empty())
                {
                    present_env.insert(name.to_owned(), "present".to_owned());
                }
            }
        }
    }
    Router::new()
        .route("/", get(async || Html(include_str!("index.html"))))
        .route(
            "/api/overview",
            get(|state| endpoint(state, Page::Overview)),
        )
        .route("/healthz", get(|state| endpoint(state, Page::Health)))
        .route("/api/doctor", get(|state| endpoint(state, Page::Doctor)))
        .route(
            "/api/receipts",
            get(|state| endpoint(state, Page::Receipts)),
        )
        .merge(studio::routes())
        .layer(from_fn_with_state(
            Arc::<[String]>::from(authorities),
            guard,
        ))
        .layer(map_response(headers))
        .with_state(Arc::new(Dashboard {
            manifest,
            options,
            secrets,
            present_env,
            blocking_slots: Arc::new(Semaphore::new(4)),
            studio,
        }))
}

async fn guard(
    State(authorities): State<Arc<[String]>>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let allowed = |value: &str| authorities.iter().any(|s| s.eq_ignore_ascii_case(value));
    let mut hosts = request.headers().get_all(header::HOST).iter();
    if !hosts
        .next()
        .and_then(|h| h.to_str().ok())
        .is_some_and(allowed)
        || hosts.next().is_some()
    {
        return Err(StatusCode::MISDIRECTED_REQUEST);
    }
    let mut origins = request.headers().get_all(header::ORIGIN).iter();
    if let Some(origin) = origins.next() {
        let (scheme, authority) = origin
            .to_str()
            .ok()
            .and_then(|s| s.split_once("://"))
            .ok_or(StatusCode::FORBIDDEN)?;
        if origins.next().is_some() || !matches!(scheme, "http" | "https") || !allowed(authority) {
            return Err(StatusCode::FORBIDDEN);
        }
    }
    Ok(next.run(request).await)
}

async fn headers(mut response: Response) -> Response {
    for (name, value) in [
        ("x-content-type-options", "nosniff"),
        ("x-frame-options", "DENY"),
        ("referrer-policy", "no-referrer"),
        (
            "content-security-policy",
            concat!(
                "default-src 'self'; style-src 'unsafe-inline'; ",
                "script-src 'sha256-hO5xKLNNQQBUYfvuMzB0EpwRFC0BkSiJd83kVx5B1cU='; ",
                "frame-ancestors 'none'; base-uri 'none'; form-action 'none'; connect-src 'self'",
            ),
        ),
        ("cache-control", "no-store"),
    ] {
        // `/studio` sets its own stricter policy. Handlers never set any other header here.
        if name == "content-security-policy" && response.headers().contains_key(name) {
            continue;
        }
        response.headers_mut().insert(name, value.parse().unwrap());
    }
    response
}

type Output = (StatusCode, Json<Value>);

fn unavailable() -> Output {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"status":"unhealthy","reasons":["Dashboard data unavailable"]})),
    )
}

enum Page {
    Overview,
    Health,
    Receipts,
    Doctor,
}

async fn endpoint(State(app): State<Arc<Dashboard>>, page: Page) -> Output {
    let Ok(permit) = app.blocking_slots.clone().acquire_owned().await else {
        return unavailable();
    };
    tokio::task::spawn_blocking(move || {
        // A disconnected request can leave its blocking task running.
        let _permit = permit;
        if matches!(page, Page::Receipts) {
            return match receipts::list(&app.manifest, &app.secrets) {
                Ok(items) => (StatusCode::OK, Json(json!({"receipts":items}))),
                Err(_) => unavailable(),
            };
        }
        if matches!(page, Page::Doctor) {
            let report = run_doctor(&app.manifest, &app.present_env);
            let checks: Vec<_> = report.checks.iter().map(|c| json!({
                "name": c.name, "status": c.status, "detail": scrub_str(&c.message, &app.secrets)
            })).collect();
            return (
                StatusCode::OK,
                Json(json!({
                    "schema": report.schema, "status": report.status,
                    "summary": report.summary, "checks": checks
                })),
            );
        }
        let (_, report) = healthcheck_manifest(&app.manifest, &app.options);
        let mut body = report.to_value();
        if let Some(rows) = body.get_mut("connectors").and_then(Value::as_array_mut) {
            for row in rows.iter_mut() {
                row["last_sync_status"] = status(&row["last_sync_status"]);
            }
        }
        if matches!(page, Page::Overview) && add_overview(&app.manifest, &mut body).is_err() {
            return unavailable();
        }
        scrub(&mut body, &app.secrets);
        let code = if matches!(page, Page::Health) && !report.is_healthy() {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::OK
        };
        (code, Json(body))
    })
    .await
    .unwrap_or_else(|_| unavailable())
}

// Only values can contain tenant text. All output keys are defined by this crate or ops.
fn scrub(value: &mut Value, secrets: &[String]) {
    match value {
        Value::String(s) => *s = scrub_str(s, secrets),
        Value::Array(a) => a.iter_mut().for_each(|v| scrub(v, secrets)),
        Value::Object(m) => m.values_mut().for_each(|v| scrub(v, secrets)),
        _ => (),
    }
}

fn status(v: &Value) -> Value {
    json!(v.as_str().filter(|s| KNOWN_STATUS_LITERALS.contains(s)))
}
fn mode(s: &str) -> Value {
    json!(
        matches!(
            s,
            "sync"
                | "backfill"
                | "reconcile"
                | "incremental"
                | "reference"
                | "daemon"
                | "run"
                | "tick"
                | "history"
        )
        .then_some(s)
    )
}
fn timestamp(s: &str) -> Value {
    json!(parse_iso_utc(s).map(|t| t.to_rfc3339()))
}

fn add_overview(manifest: &StoreManifest, body: &mut Value) -> Result<(), LedgerError> {
    let mut rows = match body["connectors"].take() {
        Value::Array(mut rows) => {
            body["recent_runs"] = enrich(manifest, &mut rows)?;
            rows
        }
        // Configuration remains useful before the first run creates a ledger.
        _ => manifest
            .connectors
            .iter()
            .map(|c| json!({"name": c.name, "enabled": c.enabled}))
            .collect(),
    };
    for (row, connector) in rows.iter_mut().zip(&manifest.connectors) {
        row["kind"] = json!(connector.kind);
        row["schema_drift_policy"] = json!(connector.schema_drift_policy);
        row["publish_targets"] = connector
            .publish_targets
            .iter()
            .map(|t| json!({"name": t.name, "destination_kind": t.destination.kind()}))
            .collect();
    }
    body["connectors"] = Value::Array(rows);
    Ok(())
}

fn enrich(manifest: &StoreManifest, rows: &mut [Value]) -> Result<Value, LedgerError> {
    let ledger = SyncLedger::open_read_only(&manifest.state_root)?;
    let metrics = ledger.telemetry_metrics()?;
    for (row, connector) in rows.iter_mut().zip(&manifest.connectors) {
        let name = &connector.name;
        row["schema_drift"] = json!(metrics.drift.get(name));
        let state = ledger.get_connector_state(name)?;
        let backfill = ledger.backfill_progress(name, None)?;
        row["backfill"] = json!(backfill);
        row["last_parity_status"] = status(&json!(
            state.as_ref().and_then(|s| s.last_parity_status.as_deref())
        ));
        row["last_sync_ok_utc"] = state
            .as_ref()
            .and_then(|s| s.last_successful_sync())
            .map(timestamp)
            .unwrap_or_default();
    }
    let runs = ledger.list_recent_runs(20)?;
    Ok(runs
        .iter()
        .map(|run| {
            json!({
                "mode": mode(&run.mode),
                "started_at_utc": timestamp(&run.started_at_utc),
                "finished_at_utc": timestamp(&run.finished_at_utc),
                "connectors_ok": run.connectors_ok,
                "connectors_failed": run.connectors_failed,
                "total_wall_seconds": run.total_wall_seconds
            })
        })
        .collect())
}
