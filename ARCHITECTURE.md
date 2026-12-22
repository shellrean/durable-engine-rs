# Architecture

This document describes the high-level architecture of `durable-engine`. If you want to familiarize yourself with the codebase, you are in the right place.

The goal here is to give you a map of where things live and which invariants must hold, rather than a line-by-line tour.

## Bird's Eye View

`durable-engine` is an embedded library, not a standalone server. Your application compiles the engine directly into its binary and points it at PostgreSQL (or another `Storage` implementation).

Instead of checkpointing process memory, durability works by **journaling and replaying**:

```text
  Caller                       Storage (PostgreSQL)                      Worker
    |                                   |                                   |
    |-- start_workflow() -------------->|  INSERT workflow (pending)        |
    |                                   |<------ claim_next_workflow() -----|
    |                                   |  UPDATE status=running + lease    |
    |                                   |  SELECT journal ORDER BY seq      |
    |                                   |                                   |
    |                                   |           [replay journal]        |
    |                                   |<------ append_journal(seq) -------|
    |                                   |<------ renew_lease() (heartbeat) -|
    |                                   |<------ suspend / complete --------|
```

On every worker turn, the workflow's `async fn` runs from the beginning with a `WorkflowContext` holding the persisted journal and a `cursor` starting at `0`. Operations already present in the journal return their stored values without re-running side effects; new operations execute live and append to the journal.

## Code Map

Dependency direction is strictly one-way:

```text
  durable-engine  (facade, examples, integration tests)
     |       \
     v        v
durable-core  durable-postgres        durable-ui (Axum monitoring UI + CLI)
     ^             |                    |     |
     |             v                    v     v
     +------- durable-core <------------+   durable-postgres (optional)
```

### `crates/durable-core`

Storage-agnostic runtime and public API types. No database driver dependencies belong here.

* `src/workflow.rs`: The `Workflow` trait (`NAME`, `QUEUE`, `Input`, `Output`, `run`).
* `src/types.rs`: Wire/persistence data model (`WorkflowRecord`, `WorkflowStatus`, `JournalEntry`, `EntryKind`, `SuspendReason`, `SignalRecord`, `DEFAULT_QUEUE`).
* `src/error.rs`: `DurableError` and `StepError` (retryable vs. terminal step errors).
* `src/retry.rs`: `RetryPolicy` calculation (fixed, exponential backoff, equal jitter).
* `src/storage.rs`: The `Storage` trait defining the persistence contract.
* `src/conformance.rs`: Reusable storage conformance suite (`conformance::run_all`, behind the `conformance` feature) that verifies all storage invariants against any backend.
* `src/context.rs`: `WorkflowContext` and `StepBuilder`. Owns the replay cursor, non-determinism checks, retry loop, timer recording, signal consumption, and `PollTracker`.
* `src/future.rs`: `DurableFuture` and `TurnOutcome`. Wraps a workflow future during a worker turn and intercepts `Poll::Pending` to detect durable suspension.
* `src/worker.rs`: `WorkerConfig`, `WorkerHandle`, polling loop (bounded by a Tokio `Semaphore`), background lease heartbeat task, and state-transition commits.
* `src/engine.rs`: `DurableEngine`, `DurableEngineBuilder`, and typed `WorkflowHandle<Out>`.
* `src/memory.rs`: `InMemoryStorage`, a mutex-backed reference implementation of `Storage` used for fast unit/integration testing.

### `crates/durable-postgres`

PostgreSQL implementation of `durable_core::Storage` using `sqlx`.

* `migrations/0001_init.sql`: Schema for `durable_workflows`, `durable_journal`, and `durable_signals`, including partial indexes on active states so completed history does not slow down polling.
* `src/lib.rs`: `PostgresStorage` (`connect`, `from_pool`, `migrate`) and all SQL transactions.

### `crates/durable-ui`

Optional web monitoring UI and JSON API built on Axum.

* `src/lib.rs`: `durable_ui::router(storage)` and `durable_ui::serve(addr, storage)`, exposing `/api/summary`, `/api/workflows`, `/api/workflows/{id}`, `/api/workflows/{id}/signals`, and `/api/workflows/{id}/cancel`.
* `src/main.rs`: Standalone `durable-ui` binary supporting PostgreSQL (`DATABASE_URL`) and `--demo` in-memory mode.
* `assets/index.html`: Self-contained single-file HTML/CSS/JS frontend embedded at compile time via `include_str!`.

### `crates/durable-engine`

Thin facade crate that users depend on directly.

* `src/lib.rs`: Re-exports `durable-core` (and `durable-postgres` behind the default `postgres` feature) plus a `prelude`.
* `tests/integration.rs`: End-to-end tests covering replay, retries, timers, signals, timeouts, crash recovery, heartbeats, fan-out, and non-determinism detection.
* `examples/order_fulfillment.rs`: Standalone example using `PostgresStorage` when `DATABASE_URL` is set, or `InMemoryStorage` otherwise.

## Architectural Invariants

These invariants must be preserved across all changes:

1. **`durable-core` stays storage-agnostic.** Do not add `sqlx` or any database client dependency to `durable-core`.
2. **Suspension never leaks into `DurableError`.** Durable waits (`sleep`, `wait_signal`, `wait_signal_timeout`) park via `std::future::pending()` and are intercepted by `DurableFuture` once `in_flight_io == 0`. User error handling must never be able to catch or swallow a suspension.
3. **Every mutating storage write is fenced.** `append_journal`, `complete_workflow`, `fail_workflow`, `suspend_workflow`, and `consume_signal_and_journal` must verify `status == Running && lease_owner == worker_id` inside the same lock/transaction, returning `DurableError::LeaseLost` otherwise. A stalled worker whose lease expired must never overwrite work reclaimed by another worker.
4. **No lost signal wakeups.** `send_signal` and `suspend_workflow` must serialize on the workflow record (e.g., `SELECT ... FOR UPDATE` in PostgreSQL). If a matching unconsumed signal already exists when `suspend_workflow` runs, the workflow must transition to `Pending` rather than `Suspended`.
5. **Signal consumption and journaling are atomic.** `consume_signal_and_journal` marks the signal consumed and appends `EntryKind::Signal` in one transaction so a crash cannot drop a signal between pop and journal write.
6. **Journal sequence numbers are strictly sequential per workflow.** `(workflow_id, seq)` is unique. Any mismatch during replay between the recorded `EntryKind`/name and the workflow's call must fail immediately with `DurableError::NonDeterminism`.
7. **Workers only claim from their subscribed task queue.** `claim_next_workflow` filters by `queue`, allowing multiple services with distinct registered workflows to share one database safely.

## Cross-Cutting Concerns

* **Error handling**: `thiserror` is used for structured errors in `durable-core`. Avoid `anyhow` in library crates.
* **Serialization**: Payloads and journal entries are serialized as `serde_json::Value` (`JSONB` in PostgreSQL).
* **Observability**: Internal lifecycle events use `tracing` (`info`, `debug`, `warn`, `error`) without prescribing a subscriber.
* **Delivery semantics**: Steps execute *at-least-once* across hard crashes (if a worker dies after an external side effect succeeds but before `append_journal` commits). External calls should be idempotent, e.g. keyed with `ctx.uuid()`.
