//! Read-only tenant dashboard. The caller supplies one validated manifest per server.
#![forbid(unsafe_code)]

mod receipts;

use archway_data_core::secrets::{KNOWN_STATUS_LITERALS, scrub_str};
use archway_data_ledger::{LedgerError, SyncLedger, parse_iso_utc};
use archway_data_manifest::StoreManifest;
use archway_data_ops::{HealthOptions, collect_secret_values, healthcheck_manifest};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::{Next, from_fn_with_state, map_response},
    response::{Html, Response},
    routing::get,
};
use serde_json::{Value, json};
use std::{io, net::SocketAddr, sync::Arc};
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
    blocking_slots: Arc<Semaphore>,
}

pub fn router(manifest: StoreManifest, options: HealthOptions) -> Router {
    router_at(manifest, options, DEFAULT_UI_ADDR.parse().unwrap())
}

/// Use the listener's actual local address, including the assigned port for a port-zero bind.
pub fn router_at(manifest: StoreManifest, options: HealthOptions, addr: SocketAddr) -> Router {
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
    let names = manifest.secret_env_names().into_iter();
    let env = names
        .filter_map(|name| std::env::var(&name).ok().map(|v| (name, v)))
        .collect();
    let secrets = collect_secret_values(&manifest, &env);
    Router::new()
        .route("/", get(async || Html(include_str!("index.html"))))
        .route(
            "/api/overview",
            get(|state| endpoint(state, Page::Overview)),
        )
        .route("/healthz", get(|state| endpoint(state, Page::Health)))
        .route(
            "/api/receipts",
            get(|state| endpoint(state, Page::Receipts)),
        )
        .layer(from_fn_with_state(
            Arc::<[String]>::from(authorities),
            guard,
        ))
        .layer(map_response(headers))
        .with_state(Arc::new(Dashboard {
            manifest,
            options,
            secrets,
            blocking_slots: Arc::new(Semaphore::new(4)),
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
                "script-src 'sha256-KpJWZ4P8n56qTNBwixVCyPMB4lUj717ZC8yLsjNrqbU='; ",
                "frame-ancestors 'none'; base-uri 'none'; form-action 'none'; connect-src 'self'",
            ),
        ),
        ("cache-control", "no-store"),
    ] {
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
}

async fn endpoint(State(app): State<Arc<Dashboard>>, page: Page) -> Output {
    let Ok(permit) = app.blocking_slots.clone().acquire_owned().await else {
        return unavailable();
    };
    tokio::task::spawn_blocking(move || {
        // A disconnected request can leave its blocking task running.
        let _permit = permit;
        if matches!(page, Page::Receipts) {
            return match receipts::list(&app.manifest.receipt_dir, &app.secrets) {
                Ok(items) => (StatusCode::OK, Json(json!({"receipts":items}))),
                Err(_) => unavailable(),
            };
        }
        let (_, report) = healthcheck_manifest(&app.manifest, &app.options);
        let mut body = report.to_value();
        if let Some(rows) = body.get_mut("connectors").and_then(Value::as_array_mut) {
            for row in rows.iter_mut() {
                row["last_sync_status"] = status(&row["last_sync_status"]);
            }
            if matches!(page, Page::Overview) {
                let Ok(runs) = enrich(&app.manifest, rows) else {
                    return unavailable();
                };
                body["recent_runs"] = runs;
            }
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

fn enrich(manifest: &StoreManifest, rows: &mut [Value]) -> Result<Value, LedgerError> {
    let ledger = SyncLedger::open_read_only(&manifest.state_root)?;
    for (row, connector) in rows.iter_mut().zip(&manifest.connectors) {
        let name = &connector.name;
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
