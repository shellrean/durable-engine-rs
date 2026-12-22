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

## CI Replay Compatibility Testing (`Replayer`)

Before deploying updated workflow code over running or suspended production instances, verify replay compatibility offline in CI using [`Replayer`](https://docs.rs/durable-core/latest/durable_core/struct.Replayer.html) and [`WorkflowHistory`](https://docs.rs/durable-core/latest/durable_core/struct.WorkflowHistory.html).

> **Safety guarantee**: `Replayer` executes against an internal sentinel `ReplayOnlyStorage` and **never runs live step closures or touches a database**. Any attempt to execute an unrecorded step, timer, signal, or side effect stops immediately before invoking user closures.

### `ReplayMode::Strict` vs `ReplayMode::Partial`

| Mode | Intended snapshot | Behavior at end of recorded journal |
| --- | --- | --- |
| `ReplayMode::Strict` | Completed (or terminally failed) workflow snapshots | Every operation must replay from `journal`, **and** every recorded entry in `journal` must be consumed before completion (catching deleted trailing steps as well as inserted or renamed steps). Attempting a live op or leaving unconsumed entries returns `Err(DurableError::NonDeterminism { .. })`. |
| `ReplayMode::Partial` | In-flight or suspended workflow snapshots | Every recorded entry must still match deterministically (`Err(DurableError::NonDeterminism { .. })` on mismatch). Parking on a recorded wait returns `Ok(ReplayOutcome::Suspended(reason))`; reaching the end of history before the next live operation stops cleanly and returns `Ok(ReplayOutcome::ReachedHistoryEnd { replayed_entries, next_operation })`. |

In **both** modes, determinism violations are returned as `Err(DurableError::NonDeterminism { .. })`, so `assert!(replayer.replay(&history, mode).await.is_ok())` fails CI on any compatibility regression. Expected business errors returned by the workflow after deterministic replay are surfaced as `Ok(ReplayOutcome::Failed(err))`.

### Using `Replayer` and `DurableEngine` Helpers

You can construct a standalone `Replayer` (no `Storage` required) or call the convenience helpers directly on an existing `DurableEngine`:

```rust
use durable_engine::prelude::*;

#[tokio::test]
async fn production_histories_replay_cleanly() -> DurableResult<()> {
    // 1. Standalone offline Replayer (supports typed `Workflow` or `register_fn`):
    let replayer = Replayer::new()
        .register(OrderWorkflowV2);

    // Exported directly from `durable-ui`'s `GET /api/workflows/{id}` or "Copy History JSON":
    let snapshot_json = include_str!("fixtures/order_v1_completed.json");

    let outcome = replayer
        .replay_json(snapshot_json, ReplayMode::Strict)
        .await?;
    assert!(matches!(outcome, ReplayOutcome::Completed(_)));

    // 2. Or parse explicitly with `WorkflowHistory::from_json` / `from_record`:
    let in_flight = WorkflowHistory::from_json(include_str!("fixtures/order_v1_suspended.json"))?;
    let partial = replayer.replay(&in_flight, ReplayMode::Partial).await?;
    assert!(matches!(
        partial,
        ReplayOutcome::Suspended(_) | ReplayOutcome::ReachedHistoryEnd { .. }
    ));

    // 3. Or replay directly via an existing DurableEngine:
    // engine.replay_history(&in_flight, ReplayMode::Partial).await?;
    // engine.replay_journal::<OrderWorkflowV2>(&input, journal, ReplayMode::Strict).await?;
    Ok(())
}
```

### Exporting Production Snapshots from `durable-ui`

`WorkflowHistory::from_json` accepts **both** the direct `WorkflowHistory` JSON shape and the `{ "record": ..., "journal": [...] }` JSON returned by `durable-ui`'s `GET /api/workflows/{id}` endpoint (or copied with the **Copy History JSON** button in the workflow detail panel). Check representative snapshots into your test suite so every pull request validates backwards compatibility automatically.

If you need to pin a specific simulated clock during timer replay, chain `.with_replay_time(timestamp)` on `Replayer` (by default `Replayer` infers timer completion from the recorded journal structure so both `ManualClock` and suspended-timer snapshots replay cleanly regardless of current wall-clock time).

See the full runnable example in `crates/durable-engine/examples/versioning_and_replay.rs`:

```bash
cargo run -p durable-engine --example versioning_and_replay
```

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
