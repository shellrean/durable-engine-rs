# Workflows & Determinism

Durable execution works by **replaying** your workflow function from the beginning whenever a workflow resumes after a suspension, worker crash, or lease recovery. Understanding how replay and suspension work is the single most important prerequisite for writing reliable workflows.

## How Journal Replay Works

Each workflow instance owns an append-only journal of ordered `JournalEntry` rows (`seq = 0, 1, 2, ...`). Every `WorkflowContext` primitive corresponds to an `EntryKind`:

| `WorkflowContext` call | `EntryKind` recorded |
| --- | --- |
| `ctx.step(name, f)` | `EntryKind::Step { name, outcome: StepOutcome::Ok(val) \| Err(msg) }` |
| `ctx.sleep(name, dur)` | `EntryKind::Timer { name, fire_at }` |
| `ctx.wait_signal(name)` | `EntryKind::Signal { name, payload }` |
| `ctx.wait_signal_timeout(name, dur)` | Fast path: `EntryKind::Signal`; slow path: `EntryKind::Timer`, then `EntryKind::Signal` or `EntryKind::Timeout` |
| `ctx.now()` | `EntryKind::SideEffect { name: "clock:now", value }` |
| `ctx.uuid()` | `EntryKind::SideEffect { name: "uuid:v4", value }` |
| `ctx.side_effect(name, f)` | `EntryKind::SideEffect { name, value }` |
| `ctx.patched(id)` | `EntryKind::Patch { id }` (live runs & patched replays only; legacy histories return `Ok(false)` without advancing cursor) |
| `ctx.deprecate_patch(id)` | Consumes optional `EntryKind::Patch { id }` on replay; writes no marker on live runs |

When a worker claims a workflow:
1. Storage returns `ClaimedWorkflow { record, journal, claimed_at }`.
2. `WorkflowContext` initializes its replay cursor to `cursor = 0`.
3. Every time your workflow calls a `ctx.*` method:
   - **Replay path (`cursor < journal.len()`)**: `WorkflowContext` verifies that `journal[cursor].seq == cursor` and that the recorded `EntryKind` and `name` match what your code is requesting. If they match, `cursor` advances and the persisted result is returned immediately **without re-executing the step closure**. If they diverge, `DurableError::NonDeterminism` is recorded as a sticky fatal error.
   - **Live path (`cursor == journal.len()`)**: The operation executes, appends a new entry at `seq = cursor` via fenced `Storage::append_journal`, and advances `cursor`.

## How `Poll::Pending` Suspension Works

Unlike some durable engines that use panic/exception unwinding to pause workflows, `durable-engine` suspends cleanly at Rust's `Future` polling boundary:

1. When `ctx.sleep` or `ctx.wait_signal` must wait, it records a `SuspendReason` (`Timer`, `Signal`, or `SignalOrTimer`) and parks on `std::future::pending::<()>()`.
2. The worker wraps your workflow future inside `DurableFuture`.
3. Whenever `DurableFuture::poll` observes `Poll::Pending` with zero in-flight I/O operations (`in_flight_io == 0`) and a recorded `SuspendReason`, it yields `TurnOutcome::Suspended(reason)` to the worker.
4. The worker drops the workflow future, releases its concurrency slot, and calls `Storage::suspend_workflow(...)`.

Because suspension never masquerades as `Err(...)`, normal Rust error handling (`?`, `match`, saga rollback blocks) cannot accidentally intercept or break workflow suspension.

## Golden Rules of Determinism

Follow these rules in every `Workflow::run` body:

### 1. Never read wall-clock time or randomness directly

```rust
// BAD — produces different values on replay!
let now = chrono::Utc::now();
let id = uuid::Uuid::new_v4();

// GOOD — persisted to the journal on first run, replayed identically thereafter.
let now = ctx.now().await?;
let id = ctx.uuid().await?;
```

For any other synchronous non-deterministic computation (for example, sampling a random seed or reading a feature flag snapshot once per run), wrap it in `ctx.side_effect("my-seed", || ...)`.

### 2. Route all I/O and external calls through `ctx.step`

Database queries, HTTP calls, filesystem reads, environment lookups, and queue publishes inside `Workflow::run` must live inside `ctx.step("...", || async { ... })`. Code *outside* `ctx.step` runs again on every replay turn.

### 3. Make external step side effects idempotent (at-least-once guarantee)

Steps execute **at-least-once** across hard process crashes. If a worker executes a payment API call and the process crashes (`SIGKILL` / OOM / power loss) *before* `Storage::append_journal` commits, the reclaiming worker will run the step closure again.

Always pass a deterministic idempotency key — such as `ctx.workflow_id()` or a value from `ctx.uuid().await?` — to downstream payment, email, or provisioning APIs:

```rust
let charge_key = format!("charge-{}", ctx.workflow_id());
ctx.step("charge-card", || {
    let key = charge_key.clone();
    async move { payment_api.charge(&key, amount).await.map_err(StepError::from_err) }
})
.await?;
```

### 4. Keep step names and call order stable for in-flight workflows

Replaying a journal checks both the entry kind (`step`, `timer`, `signal`, `side_effect`) and the exact `name` at each `seq`. Changing code while workflows are suspended or running can trigger `DurableError::NonDeterminism` if you:
- Rename an existing step, timer, or signal.
- Insert a new `ctx.*` call before an already-completed step.
- Remove or reorder `ctx.*` calls.
- Branch on non-deterministic state (e.g., `HashMap` iteration order or an un-journaled config flag) to decide which steps to run.

When deploying workflow changes while instances are still running or suspended, use [`ctx.patched` & `ctx.deprecate_patch`](#evolving-long-running-workflows-ctxpatched--ctxdeprecate_patch) below to keep older histories replay-safe — or introduce a new `Workflow::NAME` for major input/output schema rewrites.

### 5. Do not mutate `WorkflowContext` concurrently or recursively

- **No recursive `ctx` calls inside steps**: Never call `ctx.step`, `ctx.sleep`, or `ctx.now` from inside a `ctx.step` closure — `WorkflowContext` holds an internal async `op_lock` to serialize journal cursor mutations, so recursive calls inside a step will deadlock.
- **Avoid `tokio::join!` across `ctx.*` calls**: While `WorkflowContext`'s `op_lock` prevents `seq` corruption if two cloned contexts call `ctx.step` concurrently, completion order between branches is non-deterministic across replays. Keep durable operations sequential; if you need parallel external calls, run `tokio::try_join!` *inside a single* `ctx.step` closure!
- **`tokio::select!` with waits**: `SuspendGuard` clears `pending_suspend` automatically if a losing wait branch is dropped, preventing stale suspension leaks, but prefer built-in `ctx.wait_signal_timeout` over hand-rolled `select!(sleep, wait_signal)`.

### 6. Never swallow runtime/control-flow errors

`DurableError::LeaseLost`, `DurableError::NonDeterminism`, `DurableError::DuplicateSeq`, and `DurableError::Storage` are runtime errors, not business errors. `WorkflowContext` enforces a sticky `fatal_error` so even if user code accidentally ignores an error, `DurableFuture` aborts the turn on the next poll — however, you should always check `err.is_business_error()` when catching step failures (see [Steps, Retries & Sagas](steps-retries-sagas.md)).

## Evolving Long-Running Workflows (`ctx.patched` & `ctx.deprecate_patch`)

Workflows that sleep for days or wait on human approvals frequently outlive individual deployments. Rather than forcing a brand-new `Workflow::NAME` for every logic tweak, `durable-engine` provides Temporal-style in-place patching via `ctx.patched(id)` and `ctx.deprecate_patch(id)` backed by `EntryKind::Patch { id }`.

> **Zero SQL migration required**: `EntryKind::Patch { id }` serializes inside the existing `JSONB` `durable_journal.kind` column as `{"kind": "patch", "id": "<id>"}`.

### The 3-Phase Safe Upgrade Lifecycle

Suppose `OrderWorkflow` originally ran `reserve-inventory` → `cooling-period` → `ship-order`, and you want to insert a new `fraud-check` step before `cooling-period` while V1 instances are already parked on `cooling-period`.

#### Phase 1 — Deploy `ctx.patched("add-fraud-check")`

```rust
let reservation = ctx
    .step("reserve-inventory", || async { Ok(format!("res-{order_id}")) })
    .await?;

let fraud_status = if ctx.patched("add-fraud-check").await? {
    ctx.step("fraud-check", || async { Ok("verified".to_string()) })
        .await?
} else {
    "legacy-bypass".to_string()
};

ctx.sleep("cooling-period", ONE_HOUR).await?;
```

How `ctx.patched("add-fraud-check")` behaves across all cases:
- **Replaying an in-flight V1 workflow**: The next recorded journal entry at `cursor` is `Timer { name: "cooling-period" }` (not `Patch { id: "add-fraud-check" }`). `ctx.patched` **does not advance `cursor`**, caches `false` for `"add-fraud-check"`, and returns `Ok(false)` so the workflow safely follows the legacy branch.
- **Starting a brand-new V2 workflow**: `cursor == journal.len()` (live frontier). `ctx.patched` appends `EntryKind::Patch { id: "add-fraud-check" }` to the journal, caches `true`, and returns `Ok(true)`.
- **Replaying a V2 workflow**: The entry at `cursor` matches `EntryKind::Patch { id: "add-fraud-check" }`. `ctx.patched` advances `cursor += 1`, caches `true`, and returns `Ok(true)`.

#### Phase 2 — Deploy `ctx.deprecate_patch("add-fraud-check")`

Once all pre-patch V1 workflows have finished (verify via `durable-ui` or `Storage::list_workflows_page`), remove the legacy `else` branch and replace `ctx.patched` with `ctx.deprecate_patch`:

```rust
let reservation = ctx
    .step("reserve-inventory", || async { Ok(format!("res-{order_id}")) })
    .await?;

ctx.deprecate_patch("add-fraud-check").await?;
let fraud_status: String = ctx
    .step("fraud-check", || async { Ok("verified".to_string()) })
    .await?;

ctx.sleep("cooling-period", ONE_HOUR).await?;
```

- **Replaying an in-flight V2 workflow**: Consumes the recorded `EntryKind::Patch { id: "add-fraud-check" }` marker (`cursor += 1`) cleanly.
- **Starting a new V3 workflow**: Writes **no** `Patch` marker to the journal.

#### Phase 3 — Remove `ctx.deprecate_patch("add-fraud-check")`

Once all V2 workflows carrying the `Patch` marker have completed, delete the `ctx.deprecate_patch("add-fraud-check").await?;` line completely. All remaining V3 histories contain no `Patch` marker and replay cleanly.

### Memoization & Multiple Patches

- **Memoized per run**: Calling `ctx.patched("add-fraud-check").await?` multiple times in the same workflow turn returns the cached `bool` decision without writing duplicate `EntryKind::Patch` entries — useful when one feature flag guards two separate code blocks in the same workflow.
- **Multiple independent patches**: You can introduce as many distinct patch IDs as needed (`"add-fraud-check"`, `"notify-slack-v2"`, etc.); each is tracked independently by ID.

### When to Still Use a New `Workflow::NAME`

Use a new `Workflow::NAME` (for example `"order-fulfillment-v2"`) instead of `ctx.patched` when:
- `Workflow::Input` or `Workflow::Output` changes incompatibly (breaking `serde` deserialization of persisted `input`/`output` JSONB).
- You are replacing most of the workflow control-flow graph and want a clean slate while letting old runs drain on the previous registration.

Always pair workflow upgrades with offline CI history checks using [`Replayer`](testing-workflows.md#ci-replay-compatibility-testing-replayer), and see the complete runnable walkthrough in `crates/durable-engine/examples/versioning_and_replay.rs`.
