use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use durable_core::{DurableEngine, InMemoryStorage, Storage, WorkerConfig, WorkflowContext};
use durable_ui::{SummaryResponse, WorkflowDetailResponse};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn read_json<T: serde::de::DeserializeOwned>(resp: axum::response::Response) -> T {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn index_serves_embedded_html() {
    let app = durable_ui::router_from(InMemoryStorage::new());
    let resp = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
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
    tokio::time::sleep(Duration::from_millis(60)).await;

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
    let summary: SummaryResponse = read_json(resp).await;
    assert_eq!(summary.total, 2);
    assert_eq!(summary.completed, 1);
    assert_eq!(summary.suspended, 1);
    assert_eq!(summary.queues, vec!["billing", "orders"]);

    // 2. Filter by queue + search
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
    let list: Vec<Value> = read_json(resp).await;
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["id"], "ord-1");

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
async fn send_signal_and_cancel_endpoints() {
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

    tokio::time::sleep(Duration::from_millis(60)).await;

    let app = durable_ui::router(storage_dyn);

    // Send signal via HTTP API -> wakes wf-signal and completes it!
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-signal/signals")
                .header("content-type", "application/json")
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

    // Cancel wf-cancel via HTTP API
    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/workflows/wf-cancel/cancel")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = read_json(resp).await;
    assert_eq!(body["cancelled"], true);

    worker.shutdown().await;
}
