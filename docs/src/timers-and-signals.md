# Timers & Signals

Long-running workflows frequently need to pause for hours or days, or wait for external events such as webhook callbacks, human approvals, or payment confirmations. `durable-engine` makes both primitives first-class and zero-cost on worker concurrency slots.

## Durable Timers (`ctx.sleep`)

```rust
use std::time::Duration;
use durable_engine::prelude::*;

async fn trial_reminder(ctx: WorkflowContext) -> DurableResult<()> {
    ctx.sleep("wait-7-days", Duration::from_secs(7 * 24 * 3600)).await?;
    ctx.step("send-reminder", || async { Ok::<_, StepError>(()) }).await?;
    Ok(())
}
```

What happens under the hood:
1. On first execution, `WorkflowContext` computes `fire_at = server_now + duration` (anchored to the storage backend's authoritative `claimed_at` timestamp, not the worker's potentially skewed wall clock) and appends `EntryKind::Timer { name, fire_at }`.
2. If `fire_at` is still in the future, `ctx.sleep` parks via `Poll::Pending` with `SuspendReason::Timer { wake_at: fire_at }`.
3. The worker calls `Storage::suspend_workflow(...)`, which transitions the workflow to `Suspended` with `wake_at = fire_at` (and `runnable_at = fire_at` in PostgreSQL) and releases the worker slot immediately.
4. Once `NOW() >= wake_at`, any worker polling that queue claims the workflow, replays `EntryKind::Timer`, sees `server_now >= fire_at`, and proceeds directly to the next line.
5. **Anti-lost-wakeup**: If `wake_at <= NOW()` by the time `suspend_workflow` commits, storage immediately transitions the workflow to `Pending` instead of `Suspended`.

## Waiting for External Signals (`ctx.wait_signal`)

Signals are durable, named JSON messages delivered to a workflow by ID from HTTP handlers, message consumers, CLI tools, or other workflows:

```rust
use serde::{Deserialize, Serialize};
use durable_engine::prelude::*;

#[derive(Debug, Serialize, Deserialize)]
struct Approval {
    approved: bool,
    reviewer: String,
}

async fn approval_flow(ctx: WorkflowContext) -> DurableResult<String> {
    let decision: Approval = ctx.wait_signal("manager-approval").await?;
    if decision.approved {
        Ok(format!("approved by {}", decision.reviewer))
    } else {
        Ok(format!("rejected by {}", decision.reviewer))
    }
}
```

Deliver signals from anywhere with access to `DurableEngine` or a `WorkflowHandle`:

```rust
// Via DurableEngine:
engine
    .send_signal(
        "order-1001",
        "manager-approval",
        Approval {
            approved: true,
            reviewer: "alice".into(),
        },
    )
    .await?;

// Or via a typed WorkflowHandle:
handle
    .send_signal(
        "manager-approval",
        Approval {
            approved: true,
            reviewer: "alice".into(),
        },
    )
    .await?;
```

### FIFO Buffering & Race-Free Delivery

- **Buffered before wait**: Signals sent *before* the workflow calls `ctx.wait_signal("manager-approval")` are stored in `durable_signals` and consumed in strict FIFO order (`ORDER BY id ASC`) when the workflow reaches `wait_signal`.
- **Race-free wakeup**: Both `send_signal` and `suspend_workflow` run inside explicit `READ COMMITTED` transactions and lock the `durable_workflows` row `FOR UPDATE`. Whether the signal commits slightly before or slightly after the workflow tries to suspend, the workflow is guaranteed to wake up (`Pending`) with zero lost-wakeup races.
- **Atomic consume + journal**: Consuming a signal from `durable_signals` and inserting `EntryKind::Signal` into `durable_journal` happen in a single ACID transaction (`Storage::consume_signal_and_journal`).

## Signals with Deadlines (`ctx.wait_signal_timeout`)

Combine a signal wait and a durable timer cleanly with `ctx.wait_signal_timeout`:

```rust
use std::time::Duration;
use durable_engine::prelude::*;

async fn await_payment(ctx: WorkflowContext) -> DurableResult<String> {
    match ctx
        .wait_signal_timeout::<Approval>("payment-confirmed", Duration::from_secs(3600))
        .await?
    {
        Some(approval) => Ok(format!("confirmed by {}", approval.reviewer)),
        None => {
            ctx.step("cancel-unpaid-order", || async { Ok::<_, StepError>(()) })
                .await?;
            Ok("timed-out".into())
        }
    }
}
```

- **Fast path**: If a valid `"payment-confirmed"` signal is already buffered when `wait_signal_timeout` first runs, it consumes and journals `EntryKind::Signal` immediately without writing an unnecessary `EntryKind::Timer` row.
- **Slow path**: Otherwise it records `EntryKind::Timer`, suspends with `SuspendReason::SignalOrTimer { name, wake_at }`, and wakes on whichever arrives first — recording either `EntryKind::Signal` (`Ok(Some(payload))`) or `EntryKind::Timeout` (`Ok(None)`). Both paths replay deterministically.

## Malformed Signal Dead-Lettering (`SignalValidator`)

External callers or webhooks occasionally send malformed payloads that cannot deserialize into the workflow's expected type `T`.

Rather than consuming and journaling garbage (which would permanently fail the workflow on every replay) or leaving a poison signal stuck at the head of the FIFO queue, `WorkflowContext` passes a `SignalValidator` into `Storage::consume_signal_and_journal`:

1. Storage scans unconsumed signals for `(workflow_id, signal_name)` in FIFO order.
2. If `serde_json::from_value::<T>` rejects a payload, storage logs a warning, marks that signal `consumed = TRUE` (dead-lettered **without** appending to `durable_journal`), and advances to the next buffered signal.
3. The first valid signal is atomically consumed and journaled; if none are valid, the workflow parks and waits for a valid signal.

## Signals on Terminal Workflows (`WorkflowTerminal`)

Sending a signal to a workflow that has already reached a terminal status (`Completed`, `Failed`, or `Cancelled`) is rejected with `DurableError::WorkflowTerminal { workflow_id, status }` (and HTTP `409 Conflict` in `durable-ui`). This prevents undeliverable signals from silently accumulating in `durable_signals`.
