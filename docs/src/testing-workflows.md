# Testing Workflows & Custom Storage

Because `durable-engine` abstracts persistence behind the [`Storage`](https://docs.rs/durable-core/latest/durable_core/trait.Storage.html) trait and anchors all workflow time to the storage clock, you can test multi-day workflows, timeouts, signals, and crash recoveries deterministically in milliseconds — without running PostgreSQL or waiting on real wall-clock sleeps.

## Fast Deterministic Tests with `ManualClock`

Use `InMemoryStorage::with_manual_clock(start)` together with `engine.run_once(...)` to drive workflows turn-by-turn while advancing virtual time instantaneously:

```rust
use std::time::Duration;
use chrono::Utc;
use durable_engine::prelude::*;

#[tokio::test]
async fn test_24_hour_escalation_in_milliseconds() -> DurableResult<()> {
    let (storage, clock) = InMemoryStorage::with_manual_clock(Utc::now());

    let engine = DurableEngine::builder(storage)
        .register_fn("escalation", |ctx: WorkflowContext, ticket_id: String| async move {
            // Wait up to 24 hours for an acknowledgement signal.
            let ack: Option<String> = ctx
                .wait_signal_timeout("ack", Duration::from_secs(24 * 3600))
                .await?;

            if let Some(owner) = ack {
                Ok(format!("{ticket_id}:acked-by-{owner}"))
            } else {
                ctx.step("page-oncall", || async { Ok::<_, StepError>(()) }).await?;
                Ok(format!("{ticket_id}:escalated"))
            }
        })
        .build();

    let wf_id = engine.start_by_name("escalation", "TKT-42".to_string()).await?;

    // Turn 1: workflow records Timer and suspends.
    assert!(
        engine
            .run_once("test-worker", Duration::from_secs(30), Duration::from_secs(10))
            .await?
    );
    assert_eq!(
        engine.get_workflow(&wf_id).await?.unwrap().status,
        WorkflowStatus::Suspended
    );

    // Jump 24 hours + 1 second instantly!
    clock.advance(Duration::from_secs(24 * 3600 + 1));

    // Turn 2: timer elapsed -> records Timeout, runs `page-oncall`, and completes.
    assert!(
        engine
            .run_once("test-worker", Duration::from_secs(30), Duration::from_secs(10))
            .await?
    );

    let output: String = engine.wait_for_result(&wf_id, Duration::from_secs(1)).await?;
    assert_eq!(output, "TKT-42:escalated");
    Ok(())
}
```

See the full runnable example in `crates/durable-engine/examples/testing_manual_clock.rs`:

```bash
cargo run -p durable-engine --example testing_manual_clock
```

## Simulating Crashes, Lease Expiry & Fencing

`ManualClock` also makes it trivial to test crash recovery and split-brain fencing deterministically:

1. Claim a workflow directly with `storage.claim_next_workflow("worker-1", DEFAULT_QUEUE, Duration::from_secs(30))`.
2. Advance virtual time past the lease (`clock.advance(Duration::from_secs(31))`).
3. Verify that `worker-1`'s stale `attempt` is fenced out (`DurableError::LeaseLost` on writes, `Ok(false)` on `renew_lease`) even before another worker reclaims.
4. Claim again with `"worker-2"` (or even `"worker-1"` to verify ABA self-reclaim protection) and assert that `attempt` incremented and `consecutive_failures == 1`.

For end-to-end worker tests with `engine.spawn_worker(...)`, use `WorkerHandle::abort()` to abruptly cancel in-flight workflow and heartbeat tasks and watch a second worker reclaim and finish the workflow.

## Validating Custom `Storage` Backends (`conformance::run_all`)

If you implement [`Storage`](https://docs.rs/durable-core/latest/durable_core/trait.Storage.html) for another database (for example, SQLite, MySQL, FoundationDB, or DynamoDB), enable the `conformance` feature on `durable-core` in `[dev-dependencies]` and run the official 11-test conformance suite against your backend:

```toml
[dev-dependencies]
durable-core = { version = "0.2", features = ["conformance"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

```rust,no_run
#[tokio::test]
async fn my_storage_passes_conformance() {
    let storage = MyCustomStorage::connect().await.unwrap();
    durable_core::conformance::run_all(&storage).await;
}
```

`durable_core::conformance::run_all` verifies all critical durability and concurrency invariants using unique workflow IDs and queue names (safe against shared test databases):

1. Duplicate workflow ID rejection (`WorkflowAlreadyExists`).
2. Queue isolation and journal loading on subsequent claims.
3. Cross-worker fencing across every mutating method (`renew_lease`, `append_journal`, `consume_signal_and_journal`, `release_lease`, `suspend_workflow`, `fail_workflow`, `complete_workflow`).
4. ABA same-worker fencing (`attempt` check) and expired-lease rejection *before* reclaim.
5. Out-of-order journal sorting and typed `DuplicateSeq` enforcement.
6. FIFO signal ordering, atomic `DuplicateSeq` rollback without signal loss, `SignalValidator` malformed payload dead-lettering, and `WorkflowTerminal` rejection.
7. Anti-lost-wakeup on `Timer`, `Signal`, and `SignalOrTimer` suspensions, unrelated signal isolation, and timer `wake_at` eligibility.
8. Cancellation lifecycle on `Running` and `Suspended` workflows plus post-cancel fencing.
9. `release_lease` backoff, `consecutive_failures` counting, and reset on healthy suspend.
10. Paginated `list_workflows_page` filtering/search and `workflow_summary`.
11. 8-way concurrent `claim_next_workflow` mutual exclusion.
