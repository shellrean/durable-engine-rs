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
    |                                   |<------ append_journal(attempt) ---|
    |                                   |<------ renew_lease(attempt) ------|
    |                                   |<------ suspend / complete --------|
```

On every worker turn, the workflow's `async fn` runs from the beginning with a `WorkflowContext` holding the persisted journal, an authoritative `claimed_at` timestamp, and a `cursor` starting at `0`. Operations already present in the journal return their stored values without re-running side effects; new operations execute live and append to the journal.

## Code Map

Dependency direction is strictly one-way:

```text
  durable-engine (facade, examples, integration tests)
     |        \
     v         v
durable-postgres   durable-ui (Axum monitoring UI + CLI)
     |              |       |
     |    (optional)|       |
     |  <-----------+       |
     v                      v
  durable-core <------------+
```

### `crates/durable-core`

Storage-agnostic runtime and public API types. No database driver dependencies belong here.

* `src/workflow.rs`: The `Workflow` trait (`NAME`, `QUEUE`, `Input`, `Output`, `run`).
* `src/types.rs`: Wire/persistence data model (`WorkflowRecord` with monotonic `attempt` and `consecutive_failures`, `WorkflowStatus`, `JournalEntry`, `EntryKind`, `SuspendReason`, `SignalRecord`, `ListWorkflowsQuery`, `ListWorkflowsPage`, `WorkflowSummary`, `DEFAULT_QUEUE`).
* `src/error.rs`: `DurableError` (classified into control-flow, retryable infrastructure, and business errors) and `StepError` (retryable vs. terminal step errors).
* `src/retry.rs`: `RetryPolicy` calculation (fixed, exponential backoff, equal jitter) hardened against extreme/non-finite parameters.
* `src/storage.rs`: The `Storage` trait and `SignalValidator` defining the authoritative-clock, attempt-fenced persistence contract.
* `src/conformance.rs`: Reusable storage conformance suite (`conformance::run_all`, behind the `conformance` feature) verifying queue isolation, ABA/expired-lease fencing, journal uniqueness, atomic signal validation, anti-lost-wakeup, pagination, and concurrent claim mutual exclusion.
* `src/context.rs`: `WorkflowContext` and `StepBuilder`. Owns the replay cursor, async `op_lock` serialization, `SuspendGuard` drop cleanup, sticky `fatal_error` latch, non-determinism checks, retry loop, authoritative-clock timer recording, and validated signal consumption.
* `src/future.rs`: `DurableFuture`, `CatchUnwind`, and `TurnOutcome`. Wraps a workflow future during a worker turn to intercept durable `Poll::Pending` suspension, enforce sticky runtime errors, and isolate panics.
* `src/worker.rs`: `WorkerConfig`, `WorkerHandle` (with `JoinSet`-tracked tasks, `AbortOnDrop` heartbeats, graceful `shutdown_timeout`, and `max_workflow_attempts`), background heartbeat task with conservative local lease-expiry deadline, and state-transition commits (`complete`/`suspend`/`release_lease`/`fail`).
* `src/engine.rs`: `DurableEngine`, `DurableEngineBuilder`, and typed `WorkflowHandle<Out>`.
* `src/memory.rs`: `InMemoryStorage` and `ManualClock`, a mutex-backed reference implementation of `Storage` used for fast unit/integration testing.

### `crates/durable-postgres`

PostgreSQL implementation of `durable_core::Storage` using `sqlx` (with `tls-rustls`).

* `migrations/`: Versioned SQL migrations applied under a PostgreSQL advisory lock (`durable_schema_migrations`), defining `durable_workflows` (including `consecutive_failures` and unified `runnable_at` partial indexing), `durable_journal`, and `durable_signals` (including a `workflow_id` index for cascade deletes).
* `src/lib.rs`: `PostgresStorage`, `PostgresConfig`, and all SQL transactions using PostgreSQL `NOW()` for authoritative lease/timer timekeeping.

### `crates/durable-ui`

Optional web monitoring UI and JSON API built on Axum.

* `src/lib.rs`: `durable_ui::router(storage)`, `durable_ui::router_with_config(...)`, and `durable_ui::serve(addr, storage)`, exposing paginated `/api/workflows`, lightweight `/api/summary`, `/api/workflows/{id}`, `/api/workflows/{id}/signals`, and `/api/workflows/{id}/cancel`, with optional read-only mode, auth hook/token support, CSRF mitigation, and security headers.
* `src/main.rs`: Standalone `durable-ui` binary (behind the default `cli` feature) supporting PostgreSQL (`DATABASE_URL`) and `--demo` in-memory mode.
* `assets/index.html`: Self-contained single-file HTML/CSS/JS frontend embedded at compile time via `include_str!`.

### `crates/durable-engine`

Thin facade crate that users depend on directly.

* `src/lib.rs`: Re-exports `durable-core` (and `durable-postgres` behind the default `postgres` feature) plus a `prelude`.
* `tests/integration.rs`: End-to-end tests covering replay, retries, sagas, timers, signals, timeouts, mid-step cancellation, zombie/ABA fencing, heartbeat partition abort, panic isolation, transient storage recovery, multi-worker fan-out, and non-determinism detection.
* `examples/order_fulfillment.rs`: Standalone example using `PostgresStorage` when `DATABASE_URL` is set (and the `postgres` feature is enabled), or `InMemoryStorage` otherwise.

## Architectural Invariants

These invariants must be preserved across all changes:

1. **`durable-core` stays storage-agnostic.** Do not add `sqlx` or any database client dependency to `durable-core`.
2. **Suspension and runtime errors never get swallowed.** Durable waits (`sleep`, `wait_signal`, `wait_signal_timeout`) park via `std::future::pending()` with an RAII `SuspendGuard` and are intercepted by `DurableFuture` once `in_flight_io == 0`. Runtime control-flow and storage errors (`LeaseLost`, `NonDeterminism`, `DuplicateSeq`, `Storage`) latch a sticky `fatal_error` on `WorkflowContext` that `DurableFuture` enforces even if user code discards the `Result`.
3. **Every mutating storage write and lease renewal is strictly fenced.** `renew_lease`, `append_journal`, `complete_workflow`, `fail_workflow`, `suspend_workflow`, `release_lease`, and `consume_signal_and_journal` verify `status == Running && lease_owner == worker_id && attempt == expected && lease_expires_at > NOW()` inside the same lock/transaction. Workers also enforce a conservative local `lease_deadline` so a network-partitioned worker aborts local execution once its lease elapses.
4. **Authoritative storage clock.** Lease expiration, timer eligibility, and ordering use the storage backend's own clock (PostgreSQL `NOW()` / `InMemoryStorage`'s clock), never client wall-clock timestamps. `WorkflowContext` anchors turn-local time to `claimed_at + Instant::elapsed()`.
5. **No lost signal wakeups, and safe signal validation.** `send_signal` and `suspend_workflow` serialize on the workflow record (`SELECT ... FOR UPDATE`). Terminal workflows reject new signals with `DurableError::WorkflowTerminal`. `consume_signal_and_journal` validates duplicate `seq` before mutating signals, dead-letters malformed payloads via `SignalValidator` without polluting the journal, and atomically marks valid signals consumed while appending `EntryKind::Signal`.
6. **Journal sequence numbers are strictly sequential per workflow.** `(workflow_id, seq)` is unique (`DurableError::DuplicateSeq`). `WorkflowContext` serializes journal operations via `op_lock` and verifies `entry.seq == cursor`, `EntryKind`, and name before advancing `cursor`, failing with `DurableError::NonDeterminism` on divergence.
7. **Transient errors and unregistered workflows do not kill workflows.** Workers release leases via `release_lease` on `WorkflowNotRegistered` (for rolling deploys) and transient `DurableError::Storage` errors, while isolating panics with `catch_unwind` and bounding consecutive failures via `max_workflow_attempts` (`consecutive_failures`, reset to `0` on healthy suspend).
8. **Workers only claim from their subscribed task queue.** `claim_next_workflow` filters by `queue`, allowing multiple services with distinct registered workflows to share one database safely.

## Cross-Cutting Concerns

* **Error handling**: `thiserror` is used for structured errors in `durable-core`. Avoid `anyhow` in library crates.
* **Serialization**: Payloads and journal entries are serialized as `serde_json::Value` (`JSONB` in PostgreSQL).
* **Observability**: Internal lifecycle events use `tracing` (`info`, `debug`, `warn`, `error`) without prescribing a subscriber.
* **Delivery semantics**: Steps execute *at-least-once* across hard crashes (if a worker dies after an external side effect succeeds but before `append_journal` commits). External calls should be idempotent, e.g. keyed with `ctx.uuid()`.
