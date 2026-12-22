use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use chrono::{DateTime, Utc};
use durable_core::{
    ClaimedWorkflow, DurableEngine, DurableError, DurableResult, InMemoryStorage, JournalEntry,
    ListWorkflowsPage, ListWorkflowsQuery, SignalValidator, Storage, SuspendReason, WorkerConfig,
    WorkflowContext, WorkflowRecord, WorkflowSummary, async_trait,
};
use durable_ui::{
    CancelResponse, ListWorkflowsResponse, MAX_LIST_LIMIT, SummaryResponse, UiConfig,
    WorkflowDetailResponse,
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn read_json<T: serde::de::DeserializeOwned>(resp: axum::response::Response) -> T {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

fn assert_security_headers(headers: &axum::http::HeaderMap) {
    assert_eq!(
        headers
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert_eq!(
        headers
            .get(header::X_FRAME_OPTIONS)
            .and_then(|v| v.to_str().ok()),
        Some("DENY")
    );
    assert_eq!(
        headers
            .get(header::REFERRER_POLICY)
            .and_then(|v| v.to_str().ok()),
        Some("no-referrer")
    );
    let csp = headers
        .get(header::CONTENT_SECURITY_POLICY)
        .and_then(|v| v.to_str().ok())
        .expect("Content-Security-Policy header must be present");
    assert!(csp.contains("default-src 'self'"));
    assert!(csp.contains("frame-ancestors 'none'"));
}

async fn wait_until_status(
    storage: &Arc<dyn Storage>,
    workflow_id: &str,
    expected: durable_core::WorkflowStatus,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(rec) = storage.get_workflow(workflow_id).await.unwrap()
            && rec.status == expected
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for workflow '{workflow_id}' to reach {expected}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn index_serves_embedded_html_with_security_headers() {
    let app = durable_ui::router_from(InMemoryStorage::new());
    let resp = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    assert_security_headers(resp.headers());
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let html = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(html.contains("Durable Engine"));
}

#[tokio::test]
async fn summary_and_workflow_filtering() {
    let storage = Arc::new(InMemoryStorage::new());
    let storage_dyn: Arc<dyn Storage> = storage.clone();

    let engine = DurableEngine::builder_with_arc(storage_dyn.clone())
        .register_fn("fast", |ctx: WorkflowContext, v: String| async move {
            ctx.step("echo", || async { Ok(v.clone()) }).await
        })
        .register_fn("waiter", |ctx: WorkflowContext, _: ()| async move {
            let _: Value = ctx.wait_signal("go").await?;
            Ok(())
        })
        .build();

    let w_orders = engine.spawn_worker(
        WorkerConfig::default()
            .with_queue("orders")
            .with_poll_interval(Duration::from_millis(10)),
    );
    let w_billing = engine.spawn_worker(
        WorkerConfig::default()
            .with_queue("billing")
            .with_poll_interval(Duration::from_millis(10)),
    );

    engine
        .start_by_name_with_id_on_queue("ord-1", "fast", "orders", "ok".to_string())
        .await
        .unwrap();
    engine
        .start_by_name_with_id_on_queue("bill-1", "waiter", "billing", ())
        .await
        .unwrap();

    let _: String = engine
        .wait_for_result("ord-1", Duration::from_secs(3))
        .await
        .unwrap();
    wait_until_status(
        &storage_dyn,
        "bill-1",
        durable_core::WorkflowStatus::Suspended,
    )
    .await;

    let app = durable_ui::router(storage_dyn);

    // 1. Summary
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/summary")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_security_headers(resp.headers());
    let summary: SummaryResponse = read_json(resp).await;
    assert_eq!(summary.total, 2);
    assert_eq!(summary.completed, 1);
    assert_eq!(summary.suspended, 1);
    assert_eq!(summary.queues, vec!["billing", "orders"]);

    // 2. Filter by queue + search (paginated response)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/workflows?queue=orders&q=ord")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let page: ListWorkflowsResponse = read_json(resp).await;
    assert_eq!(page.total, 1);
    assert!(!page.has_more);
    assert_eq!(page.limit, 50);
    assert_eq!(page.offset, 0);
    assert_eq!(page.workflows.len(), 1);
    assert_eq!(page.workflows[0].id, "ord-1");

    // 3. Invalid status -> 400
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/workflows?status=not-a-status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // 4. Workflow detail + journal
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/workflows/ord-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let detail: WorkflowDetailResponse = read_json(resp).await;
    assert_eq!(detail.record.id, "ord-1");
    assert_eq!(detail.journal.len(), 1);

    // 5. Missing workflow -> 404
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/workflows/does-not-exist")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    w_orders.shutdown().await;
    w_billing.shutdown().await;
}

#[tokio::test]
async fn send_signal_and_cancel_endpoints_and_edge_cases() {
    let storage = Arc::new(InMemoryStorage::new());
    let storage_dyn: Arc<dyn Storage> = storage.clone();

    let engine = DurableEngine::builder_with_arc(storage_dyn.clone())
        .register_fn("sig-wf", |ctx: WorkflowContext, _: ()| async move {
            let payload: Value = ctx.wait_signal("approve").await?;
            Ok(payload)
        })
        .build();

    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));

    engine
        .start_by_name_with_id("wf-signal", "sig-wf", ())
        .await
        .unwrap();
    engine
        .start_by_name_with_id("wf-cancel", "sig-wf", ())
        .await
        .unwrap();

    wait_until_status(
        &storage_dyn,
        "wf-signal",
        durable_core::WorkflowStatus::Suspended,
    )
    .await;
    wait_until_status(
        &storage_dyn,
        "wf-cancel",
        durable_core::WorkflowStatus::Suspended,
    )
    .await;

    let app = durable_ui::router(storage_dyn);

    // Empty / whitespace signal name -> 400
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-signal/signals")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "name": "   ", "payload": {} })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Signal to missing workflow -> 404
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/missing-wf/signals")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "name": "approve", "payload": {} })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Cancel missing workflow -> 404
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/missing-wf/cancel")
                .header("x-durable-ui", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Send signal via HTTP API -> wakes wf-signal and completes it
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-signal/signals")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-durable-ui", "1")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "name": "approve",
                        "payload": { "by": "admin" }
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let output: Value = engine
        .wait_for_result("wf-signal", Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(output, json!({ "by": "admin" }));

    // Signal to terminal (Completed) workflow -> 409 Conflict
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-signal/signals")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "name": "approve", "payload": {} })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);

    // Cancel wf-cancel via HTTP API (with JSON Content-Type)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-cancel/cancel")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: CancelResponse = read_json(resp).await;
    assert!(body.cancelled);

    // Cancel already-terminal workflow -> 200 { cancelled: false }
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-cancel/cancel")
                .header("x-durable-ui", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: CancelResponse = read_json(resp).await;
    assert!(!body.cancelled);

    worker.shutdown().await;
}

#[tokio::test]
async fn csrf_protection_rejects_simple_cross_origin_cancel() {
    let storage = Arc::new(InMemoryStorage::new());
    let now = Utc::now();
    storage
        .create_workflow(WorkflowRecord::new(
            "wf-csrf".into(),
            "demo".into(),
            json!({}),
            now,
        ))
        .await
        .unwrap();

    let app = durable_ui::router(storage);

    // Missing Content-Type: application/json and X-Durable-UI: 1 -> 415
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-csrf/cancel")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // Simple HTML form Content-Type -> still rejected (415)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-csrf/cancel")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // Custom header X-Durable-UI: 1 -> allowed
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-csrf/cancel")
                .header("x-durable-ui", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn read_only_mode_blocks_mutations_and_allows_reads() {
    let storage = Arc::new(InMemoryStorage::new());
    storage
        .create_workflow(WorkflowRecord::new(
            "wf-ro".into(),
            "demo".into(),
            json!({}),
            Utc::now(),
        ))
        .await
        .unwrap();

    let app = durable_ui::router_with_config(storage, UiConfig::default().with_read_only(true));

    // Reads succeed
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/workflows")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Signal blocked with 403
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-ro/signals")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"name":"go","payload":null}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Cancel blocked with 403
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-ro/cancel")
                .header("x-durable-ui", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn auth_token_protects_api_routes() {
    let storage = Arc::new(InMemoryStorage::new());
    let app = durable_ui::router_with_config(
        storage,
        UiConfig::default().with_auth_token("super-secret-token"),
    );

    // HTML shell still loads without auth header
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Missing token -> 401 with WWW-Authenticate: Bearer
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/summary")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_security_headers(resp.headers());
    assert_eq!(
        resp.headers()
            .get(header::WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok()),
        Some("Bearer")
    );

    // Wrong token -> 401
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/summary")
                .header(header::AUTHORIZATION, "Bearer wrong-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Valid token -> 200
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/summary")
                .header(header::AUTHORIZATION, "Bearer super-secret-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn pagination_limit_offset_and_clamping() {
    let storage = Arc::new(InMemoryStorage::new());
    for i in 0..7 {
        storage
            .create_workflow(WorkflowRecord::new(
                format!("wf-{i:02}"),
                "batch".into(),
                json!({ "i": i }),
                Utc::now(),
            ))
            .await
            .unwrap();
    }

    let app = durable_ui::router(storage);

    // Page 1: limit=3, offset=0
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/workflows?limit=3&offset=0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let p1: ListWorkflowsResponse = read_json(resp).await;
    assert_eq!(p1.total, 7);
    assert_eq!(p1.limit, 3);
    assert_eq!(p1.offset, 0);
    assert!(p1.has_more);
    assert_eq!(p1.workflows.len(), 3);

    // Last page: limit=3, offset=6
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/workflows?limit=3&offset=6")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let p3: ListWorkflowsResponse = read_json(resp).await;
    assert_eq!(p3.total, 7);
    assert_eq!(p3.offset, 6);
    assert!(!p3.has_more);
    assert_eq!(p3.workflows.len(), 1);

    // Excessive limit is clamped to MAX_LIST_LIMIT (200)
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/workflows?limit=99999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let clamped: ListWorkflowsResponse = read_json(resp).await;
    assert_eq!(clamped.limit, MAX_LIST_LIMIT);
    assert_eq!(clamped.workflows.len(), 7);
}

#[tokio::test]
async fn nested_router_mount_works() {
    let storage = Arc::new(InMemoryStorage::new());
    storage
        .create_workflow(WorkflowRecord::new(
            "nested-1".into(),
            "demo".into(),
            json!(null),
            Utc::now(),
        ))
        .await
        .unwrap();

    let app = Router::new().nest("/durable", durable_ui::router(storage));

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/durable")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_security_headers(resp.headers());

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/durable/api/summary")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let summary: SummaryResponse = read_json(resp).await;
    assert_eq!(summary.total, 1);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/durable/api/workflows/nested-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let detail: WorkflowDetailResponse = read_json(resp).await;
    assert_eq!(detail.record.id, "nested-1");
}

struct FailingStorage;

#[async_trait]
impl Storage for FailingStorage {
    async fn server_now(&self) -> DurableResult<DateTime<Utc>> {
        Err(DurableError::Storage(
            "postgres://admin:supersecret@10.0.0.5:5432/prod connection refused".into(),
        ))
    }
    async fn create_workflow(&self, _: WorkflowRecord) -> DurableResult<()> {
        unimplemented!()
    }
    async fn get_workflow(&self, _: &str) -> DurableResult<Option<WorkflowRecord>> {
        Err(DurableError::Storage(
            "sqlx error on table durable_workflows: password authentication failed".into(),
        ))
    }
    async fn list_workflows_page(
        &self,
        _: &ListWorkflowsQuery,
    ) -> DurableResult<ListWorkflowsPage> {
        Err(DurableError::Storage(
            "postgres://admin:supersecret@10.0.0.5:5432/prod connection refused".into(),
        ))
    }
    async fn workflow_summary(&self) -> DurableResult<WorkflowSummary> {
        Err(DurableError::Storage(
            "postgres://admin:supersecret@10.0.0.5:5432/prod connection refused".into(),
        ))
    }
    async fn claim_next_workflow(
        &self,
        _: &str,
        _: &str,
        _: Duration,
    ) -> DurableResult<Option<ClaimedWorkflow>> {
        unimplemented!()
    }
    async fn renew_lease(&self, _: &str, _: &str, _: u32, _: Duration) -> DurableResult<bool> {
        unimplemented!()
    }
    async fn release_lease(
        &self,
        _: &str,
        _: &str,
        _: u32,
        _: Duration,
        _: bool,
    ) -> DurableResult<()> {
        unimplemented!()
    }
    async fn append_journal(&self, _: &str, _: &str, _: u32, _: JournalEntry) -> DurableResult<()> {
        unimplemented!()
    }
    async fn get_journal(&self, _: &str) -> DurableResult<Vec<JournalEntry>> {
        unimplemented!()
    }
    async fn complete_workflow(&self, _: &str, _: &str, _: u32, _: Value) -> DurableResult<()> {
        unimplemented!()
    }
    async fn fail_workflow(&self, _: &str, _: &str, _: u32, _: String) -> DurableResult<()> {
        unimplemented!()
    }
    async fn suspend_workflow(
        &self,
        _: &str,
        _: &str,
        _: u32,
        _: SuspendReason,
    ) -> DurableResult<()> {
        unimplemented!()
    }
    async fn cancel_workflow(&self, _: &str) -> DurableResult<bool> {
        unimplemented!()
    }
    async fn send_signal(&self, _: &str, _: &str, _: Value) -> DurableResult<()> {
        unimplemented!()
    }
    async fn consume_signal_and_journal(
        &self,
        _: &str,
        _: &str,
        _: u32,
        _: &str,
        _: u64,
        _: Option<SignalValidator<'_>>,
    ) -> DurableResult<Option<Value>> {
        unimplemented!()
    }
}

#[tokio::test]
async fn internal_storage_errors_are_sanitized() {
    let app = durable_ui::router_from(FailingStorage);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/summary")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_security_headers(resp.headers());
    let body: Value = read_json(resp).await;
    assert_eq!(body["error"], "internal storage error");
    let serialized = body.to_string();
    assert!(!serialized.contains("postgres"));
    assert!(!serialized.contains("supersecret"));
    assert!(!serialized.contains("10.0.0.5"));
}

#[tokio::test]
async fn patch_entry_and_replayer_history_snapshot_roundtrip() {
    let storage = Arc::new(InMemoryStorage::new());
    let storage_dyn: Arc<dyn Storage> = storage.clone();

    let engine = DurableEngine::builder_with_arc(storage_dyn.clone())
        .register_fn(
            "patched-wf",
            |ctx: WorkflowContext, input: String| async move {
                let suffix = if ctx.patched("v2-suffix").await? {
                    ctx.step("compute-v2", || async { Ok(format!("{input}-v2")) })
                        .await?
                } else {
                    ctx.step("compute-v1", || async { Ok(format!("{input}-v1")) })
                        .await?
                };
                Ok(suffix)
            },
        )
        .build();

    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));

    engine
        .start_by_name_with_id("wf-patch-1", "patched-wf", "order".to_string())
        .await
        .unwrap();

    let out: String = engine
        .wait_for_result("wf-patch-1", Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(out, "order-v2");

    let app = durable_ui::router(storage_dyn);
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/workflows/wf-patch-1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let raw_bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let raw_json = String::from_utf8(raw_bytes.to_vec()).unwrap();

    // Verify wire JSON shape for EntryKind::Patch.
    let parsed: Value = serde_json::from_str(&raw_json).unwrap();
    assert_eq!(parsed["journal"][0]["kind"]["kind"], "patch");
    assert_eq!(parsed["journal"][0]["kind"]["id"], "v2-suffix");

    // Verify raw GET /api/workflows/{id} response feeds directly into WorkflowHistory::from_json
    // and replays cleanly in Strict mode without executing any live closures.
    let history = durable_core::WorkflowHistory::from_json(&raw_json).unwrap();
    assert_eq!(history.workflow_id, "wf-patch-1");
    assert_eq!(history.workflow_type, "patched-wf");
    assert_eq!(history.journal.len(), 2);
    assert!(matches!(
        &history.journal[0].kind,
        durable_core::EntryKind::Patch { id } if id == "v2-suffix"
    ));

    let replayer = durable_core::Replayer::new().register_fn(
        "patched-wf",
        |ctx: WorkflowContext, _input: String| async move {
            let res = if ctx.patched("v2-suffix").await? {
                ctx.step("compute-v2", || async {
                    panic!("live closure must never execute during offline replay");
                    #[allow(unreachable_code)]
                    Ok(String::new())
                })
                .await?
            } else {
                unreachable!("history recorded patch v2-suffix");
            };
            Ok(res)
        },
    );

    let outcome = replayer
        .replay_json(&raw_json, durable_core::ReplayMode::Strict)
        .await
        .unwrap();
    match outcome {
        durable_core::ReplayOutcome::Completed(val) => assert_eq!(val, json!("order-v2")),
        other => panic!("expected ReplayOutcome::Completed, got {other:?}"),
    }

    worker.shutdown().await;
}
