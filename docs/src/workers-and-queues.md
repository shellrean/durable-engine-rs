# Workers & Task Queues

Workers are embedded Tokio background loops spawned directly inside your Rust application via `engine.spawn_worker(WorkerConfig)`. You can run multiple worker processes across machines pointing at the same PostgreSQL database for horizontal scaling and high availability.

## Configuring `WorkerConfig`

`WorkerConfig::default()` provides production-safe defaults, and every parameter can be tuned via builder methods:

```rust
use std::time::Duration;
use durable_engine::prelude::*;

let config = WorkerConfig::default()
    .with_worker_id("orders-worker-pod-1")
    .with_queue("orders")
    .with_concurrency(32)
    .with_poll_interval(Duration::from_millis(50))
    .with_lease_duration(Duration::from_secs(30))
    .with_heartbeat_interval(Duration::from_secs(10))
    .with_max_workflow_attempts(Some(10))
    .with_shutdown_timeout(Some(Duration::from_secs(30)))
    .with_release_backoff(Duration::from_millis(250));

config.validate().expect("invalid worker configuration");
let worker = engine.spawn_worker(config);
```

### Reference Table

| Field | Default | Purpose |
| --- | --- | --- |
| `worker_id` | `"worker-<uuid>"` | Recorded as `lease_owner`. Safe to reuse across restarts because fencing also checks monotonic `attempt`. |
| `queue` | `"default"` | Task queue polled by this worker pool. |
| `concurrency` | `16` | Maximum concurrent workflow turns (clamped to `[1, Semaphore::MAX_PERMITS]`). |
| `poll_interval` | `25ms` | Sleep delay when no runnable workflows exist in `queue`. |
| `lease_duration` | `30s` | Lease TTL granted on claim and on each renewal. |
| `heartbeat_interval` | `10s` | Background lease renewal cadence (must be strictly `< lease_duration`). |
| `max_workflow_attempts` | `Some(10)` | Max consecutive crashes/panics/infra failures (`consecutive_failures`) before failing a workflow (`None` disables the cap). Reset to `0` whenever a turn suspends cleanly. |
| `shutdown_timeout` | `Some(30s)` | Max wait during `WorkerHandle::shutdown()` before aborting remaining in-flight tasks. |
| `release_backoff` | `250ms` | Delay before another worker reclaims a workflow whose lease was released due to `WorkflowNotRegistered`, a panic, or a transient `Storage` error. |

Always call `config.validate()` during startup to catch misconfigurations such as `heartbeat_interval >= lease_duration` or empty queue/worker names early.

## Lease Heartbeats & Crash Recovery

While a workflow turn executes, the worker spawns a dedicated heartbeat task that calls `Storage::renew_lease(workflow_id, worker_id, attempt, lease_duration)` every `heartbeat_interval`:

- **Lost lease (`Ok(false)`)**: If the workflow was cancelled or reclaimed, the heartbeat task immediately signals `lease_lost_tx` and aborts the local workflow future.
- **Network partition / TCP blackhole**: The heartbeat task tracks a local monotonic `lease_deadline` and wraps `renew_lease` in `tokio::time::timeout_at(lease_deadline, ...)`. Even if a network outage hangs a database connection past `lease_duration`, the worker aborts local execution on time instead of running as a zombie.
- **Panic isolation & crash-loop protection**: User workflow futures are wrapped in `catch_unwind`. A panicking workflow never leaks its heartbeat task or spins CPU; it increments `consecutive_failures` and releases its lease with `release_backoff`. Once `consecutive_failures >= max_workflow_attempts`, the worker permanently marks the workflow `Failed`.

## Task Queues (`Workflow::QUEUE`)

Use task queues to isolate workloads with different resource profiles (for example, GPU jobs vs fast webhooks, or separate microservices sharing one PostgreSQL database):

```rust
use durable_engine::prelude::*;

struct BillingWorkflow;

#[async_trait]
impl Workflow for BillingWorkflow {
    const NAME: &'static str = "billing";
    const QUEUE: &'static str = "billing";
    type Input = String;
    type Output = ();

    async fn run(&self, ctx: WorkflowContext, invoice_id: String) -> DurableResult<()> {
        ctx.step("finalize", || async { Ok::<_, StepError>(()) }).await?;
        let _ = invoice_id;
        Ok(())
    }
}
```

- `engine.start::<BillingWorkflow>(input)` automatically enqueues on `BillingWorkflow::QUEUE` (`"billing"`).
- `engine.start_on_queue::<BillingWorkflow>("billing-priority", input)` and `engine.start_with_id_on_queue::<BillingWorkflow>(id, queue, input)` let you override the queue per run.
- Spawn dedicated worker pools per queue with `.with_queue("billing")`.

## Rolling Deploys & `WorkflowNotRegistered`

During a rolling deployment, newly deployed API nodes may enqueue a brand-new `Workflow::NAME` before older worker replicas have finished restarting.

When an older worker claims a workflow type it does not have registered, it does **not** fail the workflow. Instead, it calls `Storage::release_lease(..., release_backoff, /* count_failure = */ false)`, parking the workflow briefly so a newly rolled-out worker that *does* register that type can claim and complete it cleanly.

Similarly, transient database errors (`DurableError::Storage`) during a turn release the lease with `release_backoff` instead of permanently failing the workflow.

## Graceful `shutdown()` vs `abort()`

`engine.spawn_worker(...)` returns a [`WorkerHandle`](https://docs.rs/durable-engine/latest/durable_engine/struct.WorkerHandle.html):

- **`worker.shutdown().await`**: Stops polling for new work and waits up to `shutdown_timeout` for in-flight workflow turns to finish cleanly before aborting any stragglers. Always hook this into your application's `SIGINT`/`SIGTERM` handler.
- **`worker.abort()`**: Immediately cancels the poll loop and aborts all tracked in-flight workflow and heartbeat tasks (via Tokio `JoinSet` + `AbortOnDrop`). Useful for simulating abrupt crashes in tests.
- **`Drop`**: Dropping a `WorkerHandle` signals shutdown automatically so background polling tasks never spin or leak.
