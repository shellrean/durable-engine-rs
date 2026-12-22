//! Embedded web monitoring UI and JSON API for `durable-engine`.
//!
//! Provides both an embeddable Axum [`Router`] and a standalone CLI binary (`durable-ui`,
//! gated behind the default `cli` feature) for inspecting workflows, paginated lists,
//! execution journals, waterfall timelines, signals, and cancellations.
//!
//! # Mounting inside an existing Axum application
//!
//! ```no_run
//! use std::sync::Arc;
//! use std::time::Duration;
//! use axum::Router;
//! use durable_core::InMemoryStorage;
//! use durable_ui::UiConfig;
//!
//! # async fn example() {
//! let storage = Arc::new(InMemoryStorage::new());
//! let config = UiConfig::default()
//!     .with_read_only(false)
//!     .with_auth_token("replace-with-secret")
//!     .with_request_timeout(Duration::from_secs(15));
//!
//! let app = Router::new().nest("/durable", durable_ui::router_with_config(storage, config));
//! # let _ = app;
//! # }
//! ```
//!
//! # Running standalone
//!
//! ```no_run
//! use std::sync::Arc;
//! use durable_core::InMemoryStorage;
//! use durable_ui::UiConfig;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let storage = Arc::new(InMemoryStorage::new());
//! durable_ui::serve_with_config(
//!     "127.0.0.1:3100",
//!     storage,
//!     UiConfig::default().with_read_only(true),
//! )
//! .await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Standalone CLI Options (`durable-ui`)
//!
//! - `--demo`: Run with live in-memory sample workflows (no database required).
//! - `--bind <ADDR>` / `DURABLE_UI_BIND`: Listen address (default `127.0.0.1:3100`).
//! - `--database-url <URL>` / `DATABASE_URL`: PostgreSQL connection string.
//! - `--migrate`: Opt-in flag to run PostgreSQL schema migrations on startup.
//! - `--read-only` / `DURABLE_UI_READ_ONLY`: Reject mutating endpoints (`403 Forbidden`).
//! - `--auth-token <TOKEN>` / `DURABLE_UI_AUTH_TOKEN`: Require `Authorization: Bearer <TOKEN>`
//!   on all `/api/*` routes.
//!
//! # HTTP API & Security Headers
//!
//! | Method & Path | Description |
//! | --- | --- |
//! | `GET /` | Embedded single-file HTML/CSS/JS monitoring UI |
//! | `GET /api/summary` | Lightweight aggregate status counts & discovered task queues |
//! | `GET /api/workflows` | Paginated listing (`status`, `queue`, `q`, `limit`, `offset`) |
//! | `GET /api/workflows/{id}` | Workflow record and ordered execution journal |
//! | `POST /api/workflows/{id}/signals` | Send a signal (`{"name": "...", "payload": ...}`) |
//! | `POST /api/workflows/{id}/cancel` | Cancel a non-terminal workflow |
//!
//! All responses include `Content-Security-Policy`, `X-Frame-Options: DENY`,
//! `X-Content-Type-Options: nosniff`, and `Referrer-Policy: no-referrer`. Mutating `POST`
//! routes enforce CSRF protection: requests must send `X-Durable-UI: 1` (or
//! `Content-Type: application/json` for `/signals`).

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, Request, State};
use axum::http::header::{
    AUTHORIZATION, CONTENT_SECURITY_POLICY, CONTENT_TYPE, HeaderName, HeaderValue, REFERRER_POLICY,
    WWW_AUTHENTICATE, X_CONTENT_TYPE_OPTIONS, X_FRAME_OPTIONS,
};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use durable_core::{
    DurableError, JournalEntry, ListWorkflowsQuery, Storage, WorkflowRecord, WorkflowStatus,
    WorkflowSummary,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::ToSocketAddrs;
use tracing::{error, info, warn};

const INDEX_HTML: &str = include_str!("../assets/index.html");

/// Default page size for `GET /api/workflows` when `limit` is omitted or `0`.
pub const DEFAULT_LIST_LIMIT: u32 = 50;

/// Maximum page size allowed by `GET /api/workflows`.
pub const MAX_LIST_LIMIT: u32 = 200;

const CSRF_HEADER: HeaderName = HeaderName::from_static("x-durable-ui");

const CSP_VALUE: HeaderValue = HeaderValue::from_static(
    "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'",
);

/// Security and operational configuration for [`router_with_config`] and [`serve_with_config`].
#[derive(Debug, Clone)]
pub struct UiConfig {
    /// When `true`, mutating endpoints (`POST .../signals`, `POST .../cancel`) are rejected
    /// with `403 Forbidden`.
    pub read_only: bool,
    /// Optional bearer token required on all `/api/*` requests via
    /// `Authorization: Bearer <token>`.
    pub auth_token: Option<String>,
    /// Maximum duration allowed for handling a request before returning `504 Gateway Timeout`.
    /// A zero duration disables the timeout.
    pub request_timeout: Duration,
}

impl Default for UiConfig {
    fn default() -> Self {
        Self {
            read_only: false,
            auth_token: None,
            request_timeout: Duration::from_secs(30),
        }
    }
}

impl UiConfig {
    /// Enable or disable read-only mode (blocking signal and cancel mutations).
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Require `Authorization: Bearer <token>` on all `/api/*` routes.
    pub fn with_auth_token(mut self, token: impl Into<String>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    /// Override the per-request timeout applied to API handlers.
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }
}

#[derive(Clone)]
struct AppState {
    storage: Arc<dyn Storage>,
    config: Arc<UiConfig>,
}

/// Build an Axum [`Router`] serving the monitoring UI and JSON API for `storage`
/// with default [`UiConfig`].
///
/// All frontend API requests use paths relative to the mount point, so this router can
/// be served at `/` or nested under any prefix (for example `.nest("/durable", ...)`).
pub fn router(storage: Arc<dyn Storage>) -> Router {
    router_with_config(storage, UiConfig::default())
}

/// Build an Axum [`Router`] serving the monitoring UI and JSON API with explicit [`UiConfig`].
pub fn router_with_config(storage: Arc<dyn Storage>, config: UiConfig) -> Router {
    let state = AppState {
        storage,
        config: Arc::new(config),
    };

    let mutating_api = Router::new()
        .route("/api/workflows/{id}/signals", post(send_signal_handler))
        .route("/api/workflows/{id}/cancel", post(cancel_workflow_handler))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            mutation_guard_middleware,
        ));

    let api_routes = Router::new()
        .route("/api/summary", get(summary_handler))
        .route("/api/workflows", get(list_workflows_handler))
        .route("/api/workflows/{id}", get(get_workflow_handler))
        .merge(mutating_api)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            timeout_middleware,
        ));

    Router::new()
        .route("/", get(index_handler))
        .merge(api_routes)
        .layer(middleware::from_fn(security_headers_middleware))
        .with_state(state)
}

/// Convenience helper that wraps a concrete [`Storage`] value in `Arc` and returns [`router`].
pub fn router_from<S: Storage>(storage: S) -> Router {
    router(Arc::new(storage))
}

/// Bind a TCP listener on `addr` and serve the monitoring UI until interrupted
/// (`SIGINT`/`SIGTERM`), using default [`UiConfig`].
pub async fn serve<A: ToSocketAddrs>(
    addr: A,
    storage: Arc<dyn Storage>,
) -> Result<(), std::io::Error> {
    serve_with_config(addr, storage, UiConfig::default()).await
}

/// Bind a TCP listener on `addr` and serve the monitoring UI with `config` until
/// gracefully shut down by `SIGINT` or `SIGTERM`.
pub async fn serve_with_config<A: ToSocketAddrs>(
    addr: A,
    storage: Arc<dyn Storage>,
    config: UiConfig,
) -> Result<(), std::io::Error> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    info!(
        url = %format!("http://{local_addr}"),
        read_only = config.read_only,
        auth_enabled = config.auth_token.is_some(),
        "durable-ui listening"
    );
    axum::serve(listener, router_with_config(storage, config))
        .with_graceful_shutdown(shutdown_signal())
        .await
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            error!(error = %err, "failed to install Ctrl+C handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                error!(error = %err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("durable-ui shutting down gracefully");
}

/// Aggregate workflow counts by status and discovered task queues.
pub type SummaryResponse = WorkflowSummary;

/// Paginated workflow listing returned by `GET /api/workflows`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListWorkflowsResponse {
    pub workflows: Vec<WorkflowRecord>,
    pub total: u64,
    pub limit: u32,
    pub offset: u64,
    pub has_more: bool,
}

/// Detailed view of a single workflow alongside its ordered execution journal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowDetailResponse {
    pub record: WorkflowRecord,
    pub journal: Vec<JournalEntry>,
}

/// Response returned by `POST /api/workflows/{id}/cancel`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CancelResponse {
    pub cancelled: bool,
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    status: Option<String>,
    queue: Option<String>,
    q: Option<String>,
    limit: Option<u32>,
    offset: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct SendSignalRequest {
    name: String,
    #[serde(default)]
    payload: Value,
}

struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message)
    }
}

impl From<DurableError> for ApiError {
    fn from(err: DurableError) -> Self {
        match err {
            DurableError::WorkflowNotFound(id) => {
                Self::not_found(format!("workflow '{id}' not found"))
            }
            DurableError::WorkflowTerminal {
                workflow_id,
                status,
            } => Self::conflict(format!(
                "workflow '{workflow_id}' is already in terminal status '{status}'"
            )),
            other => {
                error!(error = %other, "durable-ui storage operation failed");
                Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal storage error")
            }
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

async fn security_headers_middleware(req: Request, next: Next) -> Response {
    let mut resp = next.run(req).await;
    let headers = resp.headers_mut();
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(CONTENT_SECURITY_POLICY, CSP_VALUE);
    resp
}

async fn timeout_middleware(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let timeout = state.config.request_timeout;
    if timeout.is_zero() {
        return next.run(req).await;
    }

    match tokio::time::timeout(timeout, next.run(req)).await {
        Ok(resp) => resp,
        Err(_) => {
            warn!(
                timeout_ms = timeout.as_millis(),
                "durable-ui request timed out"
            );
            ApiError::new(StatusCode::GATEWAY_TIMEOUT, "request timed out").into_response()
        }
    }
}

async fn auth_middleware(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let Some(expected) = state.config.auth_token.as_deref() else {
        return next.run(req).await;
    };

    let provided = req
        .headers()
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));

    match provided {
        Some(token) if constant_time_eq(token.as_bytes(), expected.as_bytes()) => {
            next.run(req).await
        }
        _ => {
            let mut resp = ApiError::new(StatusCode::UNAUTHORIZED, "unauthorized").into_response();
            resp.headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
            resp
        }
    }
}

async fn mutation_guard_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    if state.config.read_only {
        return ApiError::new(StatusCode::FORBIDDEN, "UI is running in read-only mode")
            .into_response();
    }

    if !has_csrf_protection(req.headers()) {
        return ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "mutating requests require Content-Type: application/json or X-Durable-UI: 1",
        )
        .into_response();
    }

    next.run(req).await
}

fn has_csrf_protection(headers: &HeaderMap) -> bool {
    let has_custom_header = headers
        .get(&CSRF_HEADER)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim() == "1");

    let has_json_content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            let media_type = ct.split(';').next().unwrap_or("").trim();
            media_type.eq_ignore_ascii_case("application/json")
        });

    has_custom_header || has_json_content_type
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = a.len() ^ b.len();
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    diff == 0
}

async fn index_handler() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn summary_handler(State(state): State<AppState>) -> Result<Json<SummaryResponse>, ApiError> {
    let summary = state.storage.workflow_summary().await?;
    Ok(Json(summary))
}

async fn list_workflows_handler(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<ListWorkflowsResponse>, ApiError> {
    let status = match query.status.as_deref().map(str::trim) {
        None | Some("") | Some("all") => None,
        Some(raw) => Some(
            WorkflowStatus::parse(raw)
                .ok_or_else(|| ApiError::bad_request(format!("unknown status filter '{raw}'")))?,
        ),
    };

    let queue = query
        .queue
        .as_deref()
        .map(str::trim)
        .filter(|q| !q.is_empty() && *q != "all")
        .map(str::to_string);

    let search = query
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let limit = match query.limit {
        None | Some(0) => DEFAULT_LIST_LIMIT,
        Some(n) => n.min(MAX_LIST_LIMIT),
    };
    let offset = query.offset.unwrap_or(0);

    let page = state
        .storage
        .list_workflows_page(&ListWorkflowsQuery {
            status,
            queue,
            search,
            limit,
            offset,
        })
        .await?;

    Ok(Json(ListWorkflowsResponse {
        workflows: page.workflows,
        total: page.total,
        limit,
        offset,
        has_more: page.has_more,
    }))
}

async fn get_workflow_handler(
    State(state): State<AppState>,
    Path(workflow_id): Path<String>,
) -> Result<Json<WorkflowDetailResponse>, ApiError> {
    let record = state
        .storage
        .get_workflow(&workflow_id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("workflow '{workflow_id}' not found")))?;
    let journal = state.storage.get_journal(&workflow_id).await?;
    Ok(Json(WorkflowDetailResponse { record, journal }))
}

async fn send_signal_handler(
    State(state): State<AppState>,
    Path(workflow_id): Path<String>,
    Json(body): Json<SendSignalRequest>,
) -> Result<Json<Value>, ApiError> {
    let name = body.name.trim();
    if name.is_empty() {
        return Err(ApiError::bad_request("signal name must not be empty"));
    }

    state
        .storage
        .send_signal(&workflow_id, name, body.payload)
        .await?;

    Ok(Json(json!({ "ok": true })))
}

async fn cancel_workflow_handler(
    State(state): State<AppState>,
    Path(workflow_id): Path<String>,
) -> Result<Json<CancelResponse>, ApiError> {
    let cancelled = state.storage.cancel_workflow(&workflow_id).await?;
    Ok(Json(CancelResponse { cancelled }))
}
