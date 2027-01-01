//! Opt-in local setup. The read-only dashboard never mounts these routes.

use archway_data_core::{scrub_json, scrub_str, secret_variants};
use archway_data_manifest::parse_strict_json;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Request, State},
    http::{Method, StatusCode, header},
    middleware::{Next, from_fn_with_state, map_response},
    response::{Html, Response},
    routing::{MethodRouter, get, post},
};
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Read},
    net::SocketAddr,
    sync::Arc,
};
use tokio::sync::Semaphore;

/// Implementations own project I/O and must scrub stored credentials from results and errors.
/// The router also scrubs submitted credentials, including when a save fails.
pub trait SetupService: Send + Sync + 'static {
    fn catalog(&self) -> Value;
    fn project_status(&self) -> Result<Value, String>;
    fn init_project(
        &self,
        merchant_id: &str,
        packs: &[String],
        force: bool,
    ) -> Result<Value, String>;
    fn save_env(&self, entries: &BTreeMap<String, String>) -> Result<Value, String>;
    fn probe_connections(&self, connectors: &[String]) -> Result<Value, String>;
    fn run_first_sync(&self, connectors: &[String]) -> Result<Value, String>;
}

struct Setup {
    service: Arc<dyn SetupService>,
    mutation: Arc<Semaphore>,
    csrf: String,
}

pub async fn serve_setup(service: Arc<dyn SetupService>, addr: SocketAddr) -> io::Result<()> {
    let listener = super::bind(addr, false).await?;
    let app = router_at(service, listener.local_addr()?)?;
    axum::serve(listener, app).await
}

/// Use the actual bound socket address, including the port assigned by a port-zero bind.
pub fn router_at(service: Arc<dyn SetupService>, addr: SocketAddr) -> io::Result<Router> {
    if !addr.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "setup requires a loopback address",
        ));
    }
    let mut random = [0u8; 32];
    File::open("/dev/urandom")?.read_exact(&mut random)?;
    let app = Arc::new(Setup {
        service,
        mutation: Arc::new(Semaphore::new(1)),
        csrf: random.iter().map(|b| format!("{b:02x}")).collect(),
    });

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

    Ok(Router::new()
        .route(
            "/",
            get(|State(app): State<Arc<Setup>>| async move {
                Html(include_str!("setup.html").replace("{{CSRF_TOKEN}}", &app.csrf))
            }),
        )
        .route(
            "/api/setup/catalog",
            get(|State(app)| run(app, Action::Catalog)),
        )
        .route(
            "/api/setup/status",
            get(|State(app)| run(app, Action::Status)),
        )
        .route(
            "/api/setup/init",
            mutation(|fields| {
                Some(Action::Init {
                    merchant: fields.remove("merchant_id")?.as_str()?.to_owned(),
                    packs: serde_json::from_value(fields.remove("packs")?).ok()?,
                    force: fields
                        .remove("force")
                        .unwrap_or(Value::Bool(false))
                        .as_bool()?,
                })
            }),
        )
        .route(
            "/api/setup/env",
            mutation(|fields| {
                Some(Action::Save(
                    serde_json::from_value(fields.remove("entries")?).ok()?,
                ))
            }),
        )
        .route(
            "/api/setup/probe",
            mutation(|fields| {
                Some(Action::Probe(
                    serde_json::from_value(fields.remove("connectors")?).ok()?,
                ))
            }),
        )
        .route(
            "/api/setup/sync",
            mutation(|fields| {
                Some(Action::Sync(
                    serde_json::from_value(fields.remove("connectors")?).ok()?,
                ))
            }),
        )
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(from_fn_with_state(app.clone(), guard))
        .layer(from_fn_with_state(
            Arc::<[String]>::from(authorities),
            super::guard,
        ))
        .layer(map_response(headers))
        .with_state(app))
}

async fn headers(response: Response) -> Response {
    let mut response = super::headers(response).await;
    response.headers_mut().insert(
        header::CONTENT_SECURITY_POLICY,
        header::HeaderValue::from_static(concat!(
            "default-src 'self'; style-src 'unsafe-inline'; ",
            "script-src 'sha256-12LaglTlcgPIoIlQcuodnexgTdfbg9/bjoK2S4yajy4='; ",
            "frame-ancestors 'none'; base-uri 'none'; form-action 'none'; connect-src 'self'",
        )),
    );
    response
}

async fn guard(
    State(app): State<Arc<Setup>>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    // The outer dashboard guard already validated the single Host and optional Origin.
    let headers = request.headers();
    let post = request.method() == Method::POST;
    let mut sites = headers.get_all("sec-fetch-site").iter();
    if let Some(site) = sites.next()
        && (sites.next().is_some() || !(site == "same-origin" || (!post && site == "none")))
    {
        return Err(StatusCode::FORBIDDEN);
    }
    if post || headers.contains_key(header::ORIGIN) {
        let host = headers[header::HOST]
            .to_str()
            .map_err(|_| StatusCode::MISDIRECTED_REQUEST)?;
        if !headers.get(header::ORIGIN).is_some_and(|v| {
            v.as_bytes()
                .eq_ignore_ascii_case(format!("http://{host}").as_bytes())
        }) {
            return Err(StatusCode::FORBIDDEN);
        }
    }
    if post {
        let mut types = headers.get_all(header::CONTENT_TYPE).iter();
        if !types.next().and_then(|h| h.to_str().ok()).is_some_and(|s| {
            s.split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .eq_ignore_ascii_case("application/json")
        }) || types.next().is_some()
        {
            return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
        }
        let mut tokens = headers.get_all("x-archway-csrf").iter();
        if !tokens.next().is_some_and(|h| h == app.csrf.as_str()) || tokens.next().is_some() {
            return Err(StatusCode::FORBIDDEN);
        }
    }
    Ok(next.run(request).await)
}

enum Action {
    Catalog,
    Status,
    Init {
        merchant: String,
        packs: Vec<String>,
        force: bool,
    },
    Save(BTreeMap<String, String>),
    Probe(Vec<String>),
    Sync(Vec<String>),
}

type Error = (StatusCode, Json<Value>);

fn error(status: StatusCode, message: &str) -> Error {
    (status, Json(json!({"error": message})))
}

// Keep JSON parser diagnostics (which can include arbitrary request data) off the wire.
fn mutation(parse: fn(&mut Map<String, Value>) -> Option<Action>) -> MethodRouter<Arc<Setup>> {
    post(move |State(app), body: String| async move {
        let invalid = || error(StatusCode::BAD_REQUEST, "Invalid setup request");
        let Value::Object(mut fields) = parse_strict_json(&body).map_err(|_| invalid())? else {
            return Err(invalid());
        };
        let action = parse(&mut fields)
            .filter(|_| fields.is_empty())
            .ok_or_else(invalid)?;
        run(app, action).await
    })
}

async fn run(app: Arc<Setup>, action: Action) -> Result<Json<Value>, Error> {
    let permit = match action {
        Action::Catalog | Action::Status => None,
        _ => Some(app.mutation.clone().try_acquire_owned().map_err(|_| {
            error(
                StatusCode::CONFLICT,
                "Another setup operation is in progress",
            )
        })?),
    };
    tokio::task::spawn_blocking(move || {
        // A client disconnect must not release the permit while the operation is still running.
        let _permit = permit;
        let service = &app.service;
        let mut submitted = Vec::new();
        let result = match action {
            Action::Catalog => Ok(service.catalog()),
            Action::Status => service.project_status(),
            Action::Init {
                merchant,
                packs,
                force,
            } => service.init_project(&merchant, &packs, force),
            Action::Save(entries) => {
                for value in entries.values() {
                    submitted.extend(secret_variants(value));
                    submitted.push(value.clone());
                }
                service.save_env(&entries)
            }
            Action::Probe(names) => service.probe_connections(&names),
            Action::Sync(names) => service.run_first_sync(&names),
        };
        let mut value = result
            .map_err(|message| error(StatusCode::BAD_REQUEST, &scrub_str(&message, &submitted)))?;
        // A short credential can be part of a fixed field name, e.g. "key" in "saved_keys".
        if let Value::Object(fields) = &mut value
            && fields
                .keys()
                .all(|k| matches!(k.as_str(), "saved_keys" | "missing_required"))
        {
            for field in fields.values_mut() {
                scrub_json(field, &submitted);
            }
        } else {
            scrub_json(&mut value, &submitted);
        }
        Ok(Json(value))
    })
    .await
    .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "Setup operation failed"))?
}
