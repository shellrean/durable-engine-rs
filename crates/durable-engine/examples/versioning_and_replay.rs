//! Demonstrates zero-downtime workflow versioning (`ctx.patched` / `ctx.deprecate_patch`)
//! across the full 3-phase evolution lifecycle, plus offline CI history verification with
//! [`Replayer`].
//!
//! Run with:
//! ```bash
//! cargo run -p durable-engine --example versioning_and_replay
//! # Or without PostgreSQL compiled in:
//! cargo run -p durable-engine --no-default-features --example versioning_and_replay
//! ```

use std::time::Duration;

use chrono::Utc;
use durable_engine::prelude::*;

const ONE_HOUR: Duration = Duration::from_secs(3600);

/// V1: Original workflow before fraud screening was introduced.
struct OrderWorkflowV1;

#[async_trait]
impl Workflow for OrderWorkflowV1 {
    const NAME: &'static str = "order-workflow";
    type Input = String;
    type Output = String;

    async fn run(&self, ctx: WorkflowContext, order_id: String) -> DurableResult<String> {
        let reservation = ctx
            .step("reserve-inventory", || async {
                Ok(format!("res-{order_id}"))
            })
            .no_retry()
            .await?;

        ctx.sleep("cooling-period", ONE_HOUR).await?;

        ctx.step("ship-order", || async {
            Ok(format!("shipped({reservation})"))
        })
        .no_retry()
        .await
    }
}

/// V2 (Phase 1): Introduces `ctx.patched("add-fraud-check")` so in-flight V1 workflows
/// continue safely along the legacy path while new runs record `EntryKind::Patch` and execute
/// fraud screening.
struct OrderWorkflowV2;

#[async_trait]
impl Workflow for OrderWorkflowV2 {
    const NAME: &'static str = "order-workflow";
    type Input = String;
    type Output = String;

    async fn run(&self, ctx: WorkflowContext, order_id: String) -> DurableResult<String> {
        let reservation = ctx
            .step("reserve-inventory", || async {
                Ok(format!("res-{order_id}"))
            })
            .no_retry()
            .await?;

        let fraud_status = if ctx.patched("add-fraud-check").await? {
            ctx.step("fraud-check", || async { Ok("verified".to_string()) })
                .no_retry()
                .await?
        } else {
            "legacy-bypass".to_string()
        };

        ctx.sleep("cooling-period", ONE_HOUR).await?;

        ctx.step("ship-order", || async {
            Ok(format!("shipped({reservation}, fraud={fraud_status})"))
        })
        .no_retry()
        .await
    }
}

/// V3 (Phase 2): Once all pre-patch V1 workflows have finished, replace `if ctx.patched(...)`
/// with `ctx.deprecate_patch("add-fraud-check")`. Existing V2 histories containing the `Patch`
/// marker replay cleanly, while new V3 runs omit the marker so it can later be removed entirely.
struct OrderWorkflowV3;

#[async_trait]
impl Workflow for OrderWorkflowV3 {
    const NAME: &'static str = "order-workflow";
    type Input = String;
    type Output = String;

    async fn run(&self, ctx: WorkflowContext, order_id: String) -> DurableResult<String> {
        let reservation = ctx
            .step("reserve-inventory", || async {
                Ok(format!("res-{order_id}"))
            })
            .no_retry()
            .await?;

        ctx.deprecate_patch("add-fraud-check").await?;
        let fraud_status: String = ctx
            .step("fraud-check", || async { Ok("verified".to_string()) })
            .no_retry()
            .await?;

        ctx.sleep("cooling-period", ONE_HOUR).await?;

        ctx.step("ship-order", || async {
            Ok(format!("shipped({reservation}, fraud={fraud_status})"))
        })
        .no_retry()
        .await
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (storage, clock) = InMemoryStorage::with_manual_clock(Utc::now());

    // --- Step 1: Start an order on V1 and park it on the 1-hour cooling timer ---
    let engine_v1 = DurableEngine::builder(storage.clone())
        .register(OrderWorkflowV1)
        .build();
    let v1_handle = engine_v1
        .start_with_id::<OrderWorkflowV1>("ord-v1", "ord-v1".into())
        .await?;
    engine_v1
        .run_once(
            "worker-v1",
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await?;
    println!(
        "[V1] ord-v1 parked with status {:?}",
        v1_handle.record().await?.unwrap().status
    );

    // --- Step 2: Deploy V2 (`ctx.patched`) ---
    let engine_v2 = DurableEngine::builder(storage.clone())
        .register(OrderWorkflowV2)
        .build();

    // CI check BEFORE deploying V2: replay suspended V1 snapshot in Partial mode!
    let v1_snapshot = WorkflowHistory::from_record(
        &v1_handle.record().await?.unwrap(),
        v1_handle.journal().await?,
    );
    let partial_check = engine_v2
        .replay_history(&v1_snapshot, ReplayMode::Partial)
        .await?;
    println!("[CI Replayer] V1 in-flight snapshot against V2 -> {partial_check:?}");
    assert!(matches!(partial_check, ReplayOutcome::Suspended(_)));

    // Start a brand-new order on V2 (takes the patched branch and parks on cooling).
    let v2_handle = engine_v2
        .start_with_id::<OrderWorkflowV2>("ord-v2", "ord-v2".into())
        .await?;
    engine_v2
        .run_once(
            "worker-v2",
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await?;

    // Fast-forward 1 hour: V2 worker resumes in-flight V1 workflow cleanly!
    clock.advance(ONE_HOUR + Duration::from_secs(1));
    engine_v2
        .run_once(
            "worker-v2",
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await?;
    println!(
        "[V2] Resumed legacy V1 workflow -> {}",
        v1_handle.wait(Duration::from_secs(1)).await?
    );

    // --- Step 3: Deploy V3 (`ctx.deprecate_patch`) once V1 runs are done ---
    let engine_v3 = DurableEngine::builder(storage.clone())
        .register(OrderWorkflowV3)
        .build();

    // V3 resumes suspended V2 workflow (consuming its Patch marker) and completes it!
    engine_v3
        .run_once(
            "worker-v3",
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await?;
    println!(
        "[V3] Resumed V2 workflow -> {}",
        v2_handle.wait(Duration::from_secs(1)).await?
    );

    // New V3 workflow writes NO Patch marker.
    let v3_handle = engine_v3
        .start_with_id::<OrderWorkflowV3>("ord-v3", "ord-v3".into())
        .await?;
    engine_v3
        .run_once(
            "worker-v3",
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await?;
    clock.advance(ONE_HOUR + Duration::from_secs(1));
    engine_v3
        .run_once(
            "worker-v3",
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await?;
    println!(
        "[V3] New V3 workflow -> {} (journal entries: {})",
        v3_handle.wait(Duration::from_secs(1)).await?,
        v3_handle.journal().await?.len()
    );

    // --- Step 4: Offline CI Strict Replay Verification ---
    let v2_completed = WorkflowHistory::from_record(
        &v2_handle.record().await?.unwrap(),
        v2_handle.journal().await?,
    );
    let strict_v3 = engine_v3
        .replay_history(&v2_completed, ReplayMode::Strict)
        .await?;
    println!("[CI Replayer] Strict replay of completed V2 history on V3 -> {strict_v3:?}");
    assert!(matches!(strict_v3, ReplayOutcome::Completed(_)));

    // Demonstrate that a broken unpatched change is immediately caught in CI!
    let broken_replayer = Replayer::new().register_fn(
        "order-workflow",
        |ctx: WorkflowContext, order_id: String| async move {
            ctx.step("wrong-step-name", || async { Ok(order_id.clone()) })
                .no_retry()
                .await
        },
    );
    let broken_check = broken_replayer
        .replay(&v2_completed, ReplayMode::Strict)
        .await;
    println!("[CI Replayer] Broken code caught cleanly -> {broken_check:?}");
    assert!(matches!(
        broken_check,
        Err(DurableError::NonDeterminism { .. })
    ));

    Ok(())
}
