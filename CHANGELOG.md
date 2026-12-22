# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Workflow versioning (`ctx.patched` & `ctx.deprecate_patch`)**:
  - Added `EntryKind::Patch { id: String }` (stored in existing `JSONB` `durable_journal.kind` — zero SQL migration required) for Temporal-style 3-phase zero-downtime workflow evolution.
  - Added memoized `WorkflowContext::patched(&self, id: &str)` and `WorkflowContext::deprecate_patch(&self, id: &str)` so in-flight legacy histories replay safely while new runs take patched code paths.
- **Offline CI history `Replayer`**:
  - Added `Replayer`, `WorkflowHistory` (`new`, `from_record`, `from_json`), `ReplayMode::{Strict, Partial}`, and `ReplayOutcome::{Completed, Suspended, ReachedHistoryEnd, Failed}` in `durable-core` (re-exported in `durable_engine::prelude`), plus `DurableEngine::{replayer, replay_history, replay_journal}`.
  - Backed by a sentinel `ReplayOnlyStorage` so offline replay never executes live step closures or touches a database; `WorkflowHistory::from_json` accepts both direct `WorkflowHistory` JSON and `durable-ui`'s `GET /api/workflows/{id}` `{ record, journal }` payload.
  - Added runnable example `crates/durable-engine/examples/versioning_and_replay.rs`.
- **`durable-ui` versioning & snapshot export**:
  - Added distinct `PATCH` badge, color palette, and inspector support for `EntryKind::Patch` entries in the execution waterfall.
  - Added a **Copy History JSON** button in the workflow detail panel to export `{ record, journal }` snapshots directly for `Replayer` CI tests.
- **Benchmarks**:
  - Added zero-dependency micro-benchmarks (`crates/durable-engine/benches/engine_bench.rs`) and release load benchmark runner (`crates/durable-engine/examples/benchmark.rs`) supporting both `InMemoryStorage` and `PostgresStorage`.

## [0.2.0] - 2026-12-22

### Added
- **`durable-ui` crate**: Embedded Axum web monitoring UI and standalone `durable-ui` CLI binary with Zipkin-style execution waterfall, payload inspector, clickable status summary cards, pagination (`limit`/`offset`/`has_more`), `#workflow=<id>` URL hash deep-linking, lease/attempt/failure metadata, signal delivery, and workflow cancellation.
  - Added `UiConfig` (`read_only`, `auth_token`, `request_timeout`) with `router_with_config` and `serve_with_config`.
  - Added security headers (`X-Content-Type-Options`, `X-Frame-Options`, `Referrer-Policy`, `Content-Security-Policy`), constant-time Bearer token auth on `/api/*`, CSRF protection (`X-Durable-UI: 1` or `Content-Type: application/json`), sanitized HTTP 500 errors, and graceful `SIGINT`/`SIGTERM` shutdown.
  - Added hardened CLI flags (`--help`, `--demo`, `--bind`, `--database-url`, opt-in `--migrate`, `--read-only`, `--auth-token`) and non-loopback bind warnings.
- **PostgreSQL production hardening (`durable-postgres`)**:
  - Added `PostgresConfig` (`max_connections`, `min_connections`, `acquire_timeout`, `idle_timeout`, `max_lifetime`) and `PostgresStorage::connect_with_config`.
  - Enabled TLS out of the box via `sqlx` `tls-rustls` (ready for managed PostgreSQL providers requiring `sslmode=require`).
  - Added migration `0002_hardening.sql` with `consecutive_failures`, a unified `runnable_at` column and `idx_durable_workflows_runnable` partial index for `O(log N)` claiming, `CHECK` constraints on status/attempt/failures/seq, pagination indexes, and an index on `durable_signals(workflow_id)` for `ON DELETE CASCADE`.
  - Serialized schema migrations with `pg_advisory_xact_lock` and tracked applied versions in `durable_schema_migrations`.
  - Added poison-row quarantine during `claim_next_workflow` so corrupted rows fail cleanly instead of starving a queue.
- **Core engine & storage primitives (`durable-core`)**:
  - Added `ManualClock`, `InMemoryStorage::with_clock`, and `InMemoryStorage::with_manual_clock` for fast deterministic tests of long timers and lease expiry.
  - Added paginated listing & aggregate summary APIs: `ListWorkflowsQuery`, `ListWorkflowsPage`, `WorkflowSummary`, `Storage::list_workflows_page`, `Storage::workflow_summary`, and `DurableEngine::{list_workflows_page, workflow_summary}`.
  - Added `Storage::server_now` and `Storage::release_lease` (for non-terminal backoff/requeue on transient storage errors or unregistered workflow types during rolling deploys).
  - Added `WorkflowRecord::consecutive_failures` alongside monotonic `attempt` fencing tokens.
  - Added `DurableError::DuplicateSeq`, `DurableError::WorkflowTerminal`, `DurableError::is_retryable_infra()`, and `DurableError::is_runtime_error()`.
  - Added `SignalValidator` on `Storage::consume_signal_and_journal` to dead-letter malformed signal payloads without failing the workflow or blocking valid signals.
  - Added `WorkerConfig` tuning knobs: `max_workflow_attempts` (default `Some(10)`), `shutdown_timeout` (default `Some(30s)`), `release_backoff` (default `250ms`), and `WorkerConfig::validate()`.
  - Expanded `durable_core::conformance::run_all` to 11 storage invariant tests (including ABA same-worker fencing, expired-lease rejection, duplicate-seq rollback, malformed signal skipping, terminal signal rejection, and 8-way concurrent claim mutual exclusion).
- **Documentation & Packaging**:
  - Declared `rust-version = "1.88"` (MSRV) across the workspace and added `[package.metadata.docs.rs]` configuration.
  - Packaged `LICENSE-MIT` and `LICENSE-APACHE` in all 4 `.crate` archives.
  - Added runnable examples `saga_compensation` and `testing_manual_clock` alongside `order_fulfillment`, plus the `mdBook` user guide (*The Durable Engine Book*).

### Fixed
- **Worker spin-loops & task lifecycle**: Fixed `watch::Receiver::changed()` busy-loops when senders are dropped; tracked in-flight workflow tasks in a `JoinSet` with `AbortOnDrop` heartbeats so `WorkerHandle::abort()` genuinely stops tasks and `Drop` halts polling.
- **Panic isolation & poison-pill protection**: Wrapped workflow execution in `catch_unwind` / `CatchUnwind` and capped crash-looping workflows via `max_workflow_attempts` checked against `consecutive_failures`.
- **Transient infrastructure resilience**: Released leases with backoff on `DurableError::Storage` and `WorkflowNotRegistered` instead of permanently failing workflows.
- **Replay & concurrency safety**: Added `op_lock` serialization in `WorkflowContext`, `SuspendGuard` cleanup when wait futures are dropped in `tokio::select!`, sticky `fatal_error` enforcement so user code cannot swallow `LeaseLost`/`NonDeterminism`/`DuplicateSeq`, strict `entry.seq == cursor` checks, and `wait_signal_timeout` fast-path skipping redundant `Timer` writes when a signal is already buffered.
- **Authoritative clock & lease expiry fencing**: Eliminated client/worker clock skew by enforcing `NOW()` on the storage side and checking `(lease_owner, attempt, lease_expires_at > now)` on every write and renewal, plus a conservative local lease deadline in the worker heartbeat loop.
- **Feature-flag & dependency hygiene**: Guarded `PostgresStorage` in `durable-engine` examples and integration tests so `--no-default-features --all-targets` compiles cleanly; trimmed workspace `tokio` and `sqlx` feature sets; made `tracing-subscriber` optional behind the `cli` feature on `durable-ui`.
- **UI waterfall & polling reliability**: Prevented overlapping auto-refresh polls, fixed `Timer` span duration attribution in the waterfall timeline, preserved workflow selection on transient non-404 errors, disabled `Send Signal` on terminal workflows, and checked `CancelResponse.cancelled` accurately.

### Migration Guide (0.1 -> 0.2)
- **`Storage` trait (custom backend implementors)**:
  - Remove client-supplied `now: DateTime<Utc>` parameters from all `Storage` methods and implement `Storage::server_now(&self)` using the backend's authoritative clock.
  - Add `attempt: u32` fencing parameters to `renew_lease`, `append_journal`, `complete_workflow`, `fail_workflow`, `suspend_workflow`, and `consume_signal_and_journal`, enforcing `status == Running && lease_owner == worker_id && attempt == expected && lease_expires_at > now`.
  - Implement `release_lease`, `list_workflows_page`, and `workflow_summary` (`list_workflows` now has a default implementation delegating to `list_workflows_page`).
  - Update `consume_signal_and_journal` to accept `validate: Option<SignalValidator<'_>>`, check `DuplicateSeq` before mutating signal rows, and dead-letter payloads rejected by `validate`.
  - Return `DurableError::WorkflowTerminal` from `send_signal` when targeting a `Completed`, `Failed`, or `Cancelled` workflow, and `DurableError::DuplicateSeq` on journal `(workflow_id, seq)` collisions.
  - Populate `ClaimedWorkflow::claimed_at` and `WorkflowRecord::consecutive_failures`.
- **`DurableError` matches**:
  - Exhaustive `match` arms on `DurableError` must handle the new `DuplicateSeq` and `WorkflowTerminal` variants.
  - In workflow error handlers (such as saga compensation), prefer `err.is_business_error()` (which excludes both control-flow errors and retryable `DurableError::Storage` infrastructure errors via `is_runtime_error()` / `is_retryable_infra()`).
- **PostgreSQL upgrades**:
  - Call `storage.migrate().await?` once during deployment. It runs under `pg_advisory_xact_lock`, creates `durable_schema_migrations`, backfills `runnable_at`, and applies `0002_hardening.sql` idempotently.
- **`durable-ui` deployments & API clients**:
  - The standalone `durable-ui` binary no longer runs schema migrations automatically on startup; pass `--migrate` explicitly if you want the UI binary to run them.
  - `GET /api/workflows` now returns a paginated object `{ workflows, total, limit, offset, has_more }` instead of a bare JSON array (accepting `?limit=` up to `200` and `?offset=`).
  - Mutating `POST` endpoints (`/api/workflows/{id}/signals` and `/api/workflows/{id}/cancel`) now enforce CSRF protection and require either `Content-Type: application/json` or `X-Durable-UI: 1` (returning `415 Unsupported Media Type` otherwise).

## [0.1.0] - 2026-12-21

### Added
- Initial workspace release comprising `durable-core`, `durable-postgres`, and `durable-engine`.
- Deterministic journal/replay execution engine with `Workflow` trait, `WorkflowContext` (`step`, `sleep`, `wait_signal`, `wait_signal_timeout`, `now`, `uuid`), and `Poll::Pending` suspension interception.
- Retryable vs. terminal `StepError` handling with configurable `RetryPolicy` (fixed and exponential backoff with jitter).
- Concurrent task-queue-scoped worker pool (`WorkerConfig` / `WorkerHandle`) with background lease heartbeats and crash recovery.
- `Storage` trait with `InMemoryStorage`, PostgreSQL `PostgresStorage` (`0001_init.sql`, `FOR UPDATE SKIP LOCKED`, row-level fencing), and reusable `conformance` test suite.

[Unreleased]: https://github.com/shellrean/durable-engine-rs/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/shellrean/durable-engine-rs/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/shellrean/durable-engine-rs/releases/tag/v0.1.0
