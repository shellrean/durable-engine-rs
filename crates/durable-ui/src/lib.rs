//! Embedded web monitoring UI and JSON API for `durable-engine`.
//!
//! # Mounting inside an existing Axum application
//!
//! ```no_run
//! use std::sync::Arc;
//! use axum::Router;
//! use durable_core::InMemoryStorage;
//!
//! # async fn example() {
//! let storage = Arc::new(InMemoryStorage::new());
//! let app = Router::new().nest("/durable", durable_ui::router(storage));
//! # let _ = app;
//! # }
//! ```
//!
//! # Running standalone
//!
//! ```no_run
//! use std::sync::Arc;
//! use durable_core::InMemoryStorage;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let storage = Arc::new(InMemoryStorage::new());
//! durable_ui::serve("127.0.0.1:3100", storage).await?;
//! # Ok(())
//! # }
//! ```

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use durable_core::{DurableError, JournalEntry, Storage, WorkflowRecord, WorkflowStatus};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::ToSocketAddrs;
use tracing::info;

const INDEX_HTML: &str = include_str!("../assets/index.html");

#[derive(Clone)]
struct AppState {
    storage: Arc<dyn Storage>,
}

/// Build an Axum [`Router`] serving the monitoring UI and JSON API for `storage`.
///
/// All frontend API requests use paths relative to the mount point, so this router can
/// be served at `/` or nested under any prefix (for example `.nest("/durable", ...)`).
pub fn router(storage: Arc<dyn Storage>) -> Router {
    let state = AppState { storage };

    Router::new()
        .route("/", get(index_handler))
        .route("/api/summary", get(summary_handler))
        .route("/api/workflows", get(list_workflows_handler))
        .route("/api/workflows/{id}", get(get_workflow_handler))
        .route("/api/workflows/{id}/signals", post(send_signal_handler))
        .route("/api/workflows/{id}/cancel", post(cancel_workflow_handler))
        .with_state(state)
}

/// Convenience helper that wraps a concrete [`Storage`] value in `Arc` and returns [`router`].
pub fn router_from<S: Storage>(storage: S) -> Router {
    router(Arc::new(storage))
}

/// Bind a TCP listener on `addr` and serve the monitoring UI until interrupted.
pub async fn serve<A: ToSocketAddrs>(
    addr: A,
    storage: Arc<dyn Storage>,
) -> Result<(), std::io::Error> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    info!(url = %format!("http://{local_addr}"), "durable-ui listening");
    axum::serve(listener, router(storage)).await
}

/// Aggregate workflow counts by status and discovered task queues.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryResponse {
    pub total: usize,
    pub pending: usize,
    pub running: usize,
    pub suspended: usize,
    pub completed: usize,
    pub failed: usize,
    pub cancelled: usize,
    pub queues: Vec<String>,
}

/// Detailed view of a single workflow alongside its ordered execution journal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowDetailResponse {
    pub record: WorkflowRecord,
    pub journal: Vec<JournalEntry>,
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    status: Option<String>,
    queue: Option<String>,
    q: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SendSignalRequest {
    name: String,
    #[serde(default)]
    payload: Value,
}

#[derive(Debug, Serialize)]
struct CancelResponse {
    cancelled: bool,
}

struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }
}

impl From<DurableError> for ApiError {
    fn from(err: DurableError) -> Self {
        match err {
            DurableError::WorkflowNotFound(id) => {
                Self::not_found(format!("workflow '{id}' not found"))
            }
            other => Self {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message: other.to_string(),
            },
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

async fn index_handler() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn summary_handler(State(state): State<AppState>) -> Result<Json<SummaryResponse>, ApiError> {
    let workflows = state.storage.list_workflows(None).await?;

    let mut summary = SummaryResponse {
        total: workflows.len(),
        pending: 0,
        running: 0,
        suspended: 0,
        completed: 0,
        failed: 0,
        cancelled: 0,
        queues: Vec::new(),
    };

    let mut queues = BTreeSet::new();
    for wf in &workflows {
        queues.insert(wf.queue.clone());
        match wf.status {
            WorkflowStatus::Pending => summary.pending += 1,
            WorkflowStatus::Running => summary.running += 1,
            WorkflowStatus::Suspended => summary.suspended += 1,
            WorkflowStatus::Completed => summary.completed += 1,
            WorkflowStatus::Failed => summary.failed += 1,
            WorkflowStatus::Cancelled => summary.cancelled += 1,
        }
    }
    summary.queues = queues.into_iter().collect();

    Ok(Json(summary))
}

async fn list_workflows_handler(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Vec<WorkflowRecord>>, ApiError> {
    let status_filter = match query.status.as_deref().map(str::trim) {
        None | Some("") | Some("all") => None,
        Some(raw) => Some(
            WorkflowStatus::parse(raw)
                .ok_or_else(|| ApiError::bad_request(format!("unknown status filter '{raw}'")))?,
        ),
    };

    let queue_filter = query
        .queue
        .as_deref()
        .map(str::trim)
        .filter(|q| !q.is_empty() && *q != "all");

    let search = query
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_lowercase);

    let mut workflows = state.storage.list_workflows(status_filter).await?;
    workflows.retain(|wf| {
        if let Some(q) = queue_filter
            && wf.queue != q
        {
            return false;
        }
        if let Some(needle) = &search {
            let id_match = wf.id.to_lowercase().contains(needle);
            let type_match = wf.workflow_type.to_lowercase().contains(needle);
            let queue_match = wf.queue.to_lowercase().contains(needle);
            if !id_match && !type_match && !queue_match {
                return false;
            }
        }
        true
    });

    // Show most recently updated workflows first.
    workflows.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    Ok(Json(workflows))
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
        .send_signal(&workflow_id, name, body.payload, Utc::now())
        .await?;

    Ok(Json(json!({ "ok": true })))
}

async fn cancel_workflow_handler(
    State(state): State<AppState>,
    Path(workflow_id): Path<String>,
) -> Result<Json<CancelResponse>, ApiError> {
    let cancelled = state
        .storage
        .cancel_workflow(&workflow_id, Utc::now())
        .await?;
    Ok(Json(CancelResponse { cancelled }))
}
