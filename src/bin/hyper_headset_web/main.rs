//! Local web UI for HyperX headsets. Binds to 127.0.0.1 only.

mod worker;

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use clap::{Arg, Command};
use serde_json::json;
use tokio::sync::oneshot;

use worker::{Command as WorkerCommand, Settings, Shared, Status};

const INDEX_HTML: &str = include_str!("index.html");
const FAVICON_SVG: &str = include_str!("favicon.svg");
const DEFAULT_PORT: u16 = 8710;
/// How long a settings request waits for the device thread (a refresh can block for seconds).
const WRITE_TIMEOUT: Duration = Duration::from_secs(20);

struct App {
    status: Shared,
    commands: Sender<WorkerCommand>,
    allowed_hosts: Vec<String>,
}

type AppState = Arc<App>;

#[tokio::main]
async fn main() {
    let matches = Command::new("hyper_headset_web")
        .version(env!("CARGO_PKG_VERSION"))
        .about("Local web UI for monitoring and managing HyperX headsets (127.0.0.1 only).")
        .arg(
            Arg::new("port")
                .long("port")
                .help("Port to listen on (127.0.0.1 only).")
                .default_value("8710")
                .value_parser(clap::value_parser!(u16).range(1..)),
        )
        .arg(
            Arg::new("refresh-interval")
                .long("refresh-interval")
                .alias("refresh_interval")
                .help("Seconds between headset refreshes. Querying too often can destabilise the headset.")
                .default_value("3")
                .value_parser(clap::value_parser!(u64).range(1..)),
        )
        .get_matches();
    let port = *matches.get_one::<u16>("port").unwrap_or(&DEFAULT_PORT);
    let refresh = Duration::from_secs(*matches.get_one::<u64>("refresh-interval").unwrap_or(&3));

    let shared: Shared = Arc::new(std::sync::Mutex::new(Status::disconnected()));
    let (tx, rx) = worker::channel();
    worker::spawn(refresh, shared.clone(), rx);

    let state: AppState = Arc::new(App {
        status: shared,
        commands: tx,
        allowed_hosts: vec![format!("127.0.0.1:{port}"), format!("localhost:{port}")],
    });

    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let listener = match tokio::net::TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Failed to bind {addr}: {e}");
            std::process::exit(1);
        }
    };
    println!("HyperX web UI: http://{addr}");
    if let Err(e) = axum::serve(listener, router(state)).await {
        eprintln!("Server error: {e}");
        std::process::exit(1);
    }
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/favicon.svg", get(favicon))
        .route("/favicon.ico", get(favicon_ico))
        .route("/api/status", get(get_status))
        .route("/api/settings", axum::routing::post(post_settings))
        .layer(DefaultBodyLimit::max(16 * 1024))
        .layer(middleware::from_fn_with_state(state.clone(), guard))
        .with_state(state)
}

fn error(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({ "ok": false, "error": message.into() })),
    )
        .into_response()
}

/// Rejects requests whose `Host` is not our own localhost address (DNS rebinding) and
/// state-changing requests from other origins (CSRF). Adds hardening headers.
async fn guard(State(app): State<AppState>, req: Request, next: Next) -> Response {
    let headers = req.headers();
    let host_ok = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .is_some_and(|h| app.allowed_hosts.iter().any(|a| a.eq_ignore_ascii_case(h)));
    if !host_ok {
        return error(StatusCode::FORBIDDEN, "Invalid Host header");
    }

    let state_changing = !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
    if state_changing {
        // Browsers always send Origin on cross-origin POSTs; non-browser clients (curl)
        // send none and are allowed. Anything present must be exactly our own origin.
        if let Some(origin) = headers.get(header::ORIGIN) {
            let ok = origin.to_str().ok().is_some_and(|o| {
                app.allowed_hosts
                    .iter()
                    .any(|h| o.eq_ignore_ascii_case(&format!("http://{h}")))
            });
            if !ok {
                return error(StatusCode::FORBIDDEN, "Cross-origin request rejected");
            }
        }
        if let Some(site) = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok()) {
            if !matches!(site, "same-origin" | "none") {
                return error(StatusCode::FORBIDDEN, "Cross-site request rejected");
            }
        }
    }

    let mut resp = next.run(req).await;
    let h = resp.headers_mut();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; \
             img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        ),
    );
    resp
}

async fn index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn favicon() -> Response {
    ([(header::CONTENT_TYPE, "image/svg+xml")], FAVICON_SVG).into_response()
}

/// Browsers probe `/favicon.ico` by default; point them at the SVG instead of a 404.
async fn favicon_ico() -> Response {
    (
        StatusCode::TEMPORARY_REDIRECT,
        [(header::LOCATION, "/favicon.svg")],
    )
        .into_response()
}

async fn get_status(State(app): State<AppState>) -> Response {
    let status = app.status.lock().map(|s| s.clone());
    match status {
        Ok(s) => Json(s).into_response(),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, "State unavailable"),
    }
}

fn is_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|m| m.trim().eq_ignore_ascii_case("application/json"))
        })
}

async fn post_settings(
    State(app): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if !is_json(&headers) {
        return error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Content-Type must be application/json",
        );
    }
    let settings: Settings = match serde_json::from_slice(&body) {
        Ok(s) => s,
        Err(e) => return error(StatusCode::BAD_REQUEST, format!("Invalid settings: {e}")),
    };
    if settings.is_empty() {
        return error(StatusCode::BAD_REQUEST, "No settings given");
    }
    if let Err(e) = settings.validate_values() {
        return error(StatusCode::BAD_REQUEST, e);
    }

    // Check against the current snapshot; nothing here reaches the device.
    let status = match app.status.lock() {
        Ok(s) => s.clone(),
        Err(_) => return error(StatusCode::INTERNAL_SERVER_ERROR, "State unavailable"),
    };
    if !status.headset_found {
        return error(StatusCode::SERVICE_UNAVAILABLE, "No headset found");
    }
    if status.read_only {
        let msg = status
            .read_only_reason
            .unwrap_or("This connection is read-only");
        return error(StatusCode::CONFLICT, msg);
    }
    let unsupported: Vec<&str> = settings
        .requested()
        .into_iter()
        .filter(|name| !status.capabilities.writable(name).unwrap_or(false))
        .collect();
    if !unsupported.is_empty() {
        return error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("Not supported by this headset: {}", unsupported.join(", ")),
        );
    }

    let (reply, rx) = oneshot::channel();
    if app
        .commands
        .send(WorkerCommand { settings, reply })
        .is_err()
    {
        return error(StatusCode::INTERNAL_SERVER_ERROR, "Device thread stopped");
    }
    match tokio::time::timeout(WRITE_TIMEOUT, rx).await {
        Ok(Ok(Ok(()))) => {
            let status = app
                .status
                .lock()
                .map(|s| s.clone())
                .unwrap_or_else(|_| Status::disconnected());
            Json(json!({ "ok": true, "status": status })).into_response()
        }
        Ok(Ok(Err(e))) => error(StatusCode::BAD_GATEWAY, e),
        Ok(Err(_)) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Device thread dropped the request",
        ),
        Err(_) => error(
            StatusCode::GATEWAY_TIMEOUT,
            "Timed out waiting for the headset",
        ),
    }
}
