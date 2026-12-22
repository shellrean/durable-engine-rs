# Introduction

**`durable-engine`** is an embedded journal/replay durable execution framework for Rust. It lets you write long-running, crash-resilient business workflows as ordinary Rust `async fn` code — backed directly by your existing PostgreSQL database, with no external orchestrator cluster, no sidecar daemon, and no custom DSL.

> **Pre-1.0 Status (`0.x`)**: `durable-engine` is currently at version `0.2`. The storage protocol, wire formats, and public Rust APIs may evolve between minor `0.x` releases. Check [`CHANGELOG.md`](https://github.com/shellrean/durable-engine-rs/blob/main/CHANGELOG.md) before upgrading.

## What Problem Does It Solve?

Distributed business processes — order fulfillment, billing lifecycles, approval chains, provisioning pipelines, and saga compensations — often span minutes, days, or weeks and touch multiple unreliable external APIs.

Without durable execution, you typically stitch together database state machines, cron tables, message queues, distributed locks, and ad-hoc retry workers. With `durable-engine`, you express the entire process sequentially in Rust:

- **Journal & replay**: Every step result, timer deadline, external signal, and deterministic side effect is appended to an ordered journal. When a worker crashes or restarts, another worker replays the journal to restore execution state without re-running already-journaled steps.
- **Zero-slot suspension**: Durable timers (`ctx.sleep`) and signal waits (`ctx.wait_signal`, `ctx.wait_signal_timeout`) intercept `Poll::Pending` at the `Future` layer, park the workflow row in storage, and release the worker slot immediately.
- **Multi-worker safety**: PostgreSQL `FOR UPDATE SKIP LOCKED`, monotonic `attempt` fencing tokens, server-side `NOW()` lease expiry, and background heartbeats prevent duplicate execution and split-brain writes.

## When to Use `durable-engine`

**Great fit:**
- Rust services already running on Tokio and PostgreSQL that want reliable workflows embedded directly in their binary.
- Order fulfillment, payment orchestration, onboarding drips, human-in-the-loop approvals, and multi-step sagas.
- Teams that want zero additional infrastructure beyond PostgreSQL.

**Consider alternatives when:**
- You need polyglot workflows (e.g., Go + Python + TypeScript workers sharing one orchestrator) or hundreds of thousands of workflow transitions per second across dedicated sharded clusters — dedicated engines like Temporal or Restate may fit better.
- Your workflow requires safe parallel fan-out inside a single workflow turn (currently `WorkflowContext` serializes durable operations sequentially; see [Workflows & Determinism](workflows-and-determinism.md)).

## Crate Overview

The workspace is split into four focused crates (MSRV **Rust 1.88**, Rust Edition **2024**):

| Crate | Purpose |
| --- | --- |
| [`durable-engine`](https://docs.rs/durable-engine) | Facade crate re-exporting `durable-core` and (by default) `durable-postgres`, plus `durable_engine::prelude`. |
| [`durable-core`](https://docs.rs/durable-core) | Storage-agnostic replay engine, `Workflow`, `WorkflowContext`, `DurableEngine`, `WorkerConfig`, `RetryPolicy`, `Storage` trait, `InMemoryStorage`, `ManualClock`, and the `conformance` test suite. |
| [`durable-postgres`](https://docs.rs/durable-postgres) | Production PostgreSQL `Storage` implementation (`PostgresStorage`, `PostgresConfig`) with TLS (`rustls`), advisory-locked versioned migrations, monotonic `attempt` fencing, and unified `runnable_at` indexing. |
| [`durable-ui`](https://docs.rs/durable-ui) | Optional embedded Axum monitoring dashboard + JSON API (`router`, `router_with_config`, `UiConfig`) and standalone `durable-ui` CLI binary. |

## Where to Go Next

- Start running a workflow in 5 minutes in [Quick Start](getting-started.md).
- Read [Workflows & Determinism](workflows-and-determinism.md) before writing production workflows — understanding the replay model prevents subtle bugs.
- Browse full API docs on [docs.rs/durable-engine](https://docs.rs/durable-engine).
