# Durable Engine

[![Crates.io][crates-badge]][crates-url]
[![Docs.rs][docs-badge]][docs-url]
[![CI][ci-badge]][ci-url]
[![License][license-badge]](#license)

[crates-badge]: https://img.shields.io/crates/v/durable-engine.svg
[crates-url]: https://crates.io/crates/durable-engine
[docs-badge]: https://docs.rs/durable-engine/badge.svg
[docs-url]: https://docs.rs/durable-engine
[ci-badge]: https://github.com/shellrean/durable-engine-rs/actions/workflows/ci.yml/badge.svg
[ci-url]: https://github.com/shellrean/durable-engine-rs/actions/workflows/ci.yml
[license-badge]: https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg

An embedded durable execution framework for writing crash-resilient, long-running workflows with Rust and Tokio.

> **Status:** Early development (`0.x` pre-1.0). Core primitives are tested, but public APIs and storage schemas may still evolve across minor `0.x` releases.

At a high level, it provides:

* **Deterministic replay** over an append-only execution journal so committed steps are returned from history on replay instead of re-running (steps execute *at-least-once* across hard crashes between a side effect and its journal commit, so external calls should be idempotent).
* **Durable timers and signals** that suspend workflows at the `Future` layer without holding worker tasks in memory.
* **PostgreSQL persistence** using `FOR UPDATE SKIP LOCKED`, task queues, leases, heartbeats, and row-level fencing for multi-worker execution.

## Overview

`durable-engine` lets you write multi-step business workflows as regular Rust `async fn` code instead of manually wiring database state tables, cron pollers, and retry queues.

The main components are:

* A `Workflow` trait and `WorkflowContext` exposing durable primitives (`step`, `sleep`, `wait_signal`, `wait_signal_timeout`, `now`, `uuid`).
* A concurrent worker pool (`WorkerConfig` / `WorkerHandle`) scoped by task queue that claims work, renews leases in the background, and recovers workflows from crashed workers.
* A pluggable `Storage` trait with a production PostgreSQL backend (`durable-postgres`) and an in-memory backend (`InMemoryStorage`) for tests.

## Example

Add `durable-engine` to your `Cargo.toml`:

```toml
[dependencies]
durable-engine = "0.2"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

Then define a workflow, start a worker, and run it:

```rust
use std::time::Duration;
use durable_engine::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Order {
    id: String,
}

#[derive(Serialize, Deserialize)]
struct PaymentApproved {
    tx_id: String,
}

struct OrderWorkflow;

#[async_trait]
impl Workflow for OrderWorkflow {
    const NAME: &'static str = "order-workflow";
    type Input = Order;
    type Output = String;

    async fn run(&self, ctx: WorkflowContext, order: Order) -> DurableResult<String> {
        let reservation = ctx
            .step("reserve-inventory", || async {
                Ok(format!("res-{}", order.id))
            })
            .retry(RetryPolicy::exponential(3, Duration::from_millis(100)))
            .await?;

        ctx.sleep("cooling-period", Duration::from_secs(30)).await?;

        let payment: Option<PaymentApproved> = ctx
            .wait_signal_timeout("payment-approved", Duration::from_secs(86_400))
            .await?;
        let Some(payment) = payment else {
            return Err(DurableError::Custom("payment timed out".into()));
        };

        let tracking = ctx
            .step("ship-order", || async {
                Ok(format!("trk-{}-{}", reservation, payment.tx_id))
            })
            .await?;

        Ok(tracking)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let storage = PostgresStorage::connect(&std::env::var("DATABASE_URL")?).await?;
    storage.migrate().await?;

    let engine = DurableEngine::builder(storage)
        .register(OrderWorkflow)
        .build();

    let worker = engine.spawn_worker(WorkerConfig::default());

    let handle = engine
        .start_with_id::<OrderWorkflow>("ord-1001", Order { id: "ord-1001".into() })
        .await?;

    handle
        .send_signal("payment-approved", PaymentApproved { tx_id: "tx-42".into() })
        .await?;

    let tracking = handle.wait(Duration::from_secs(60)).await?;
    println!("shipped: {tracking}");

    worker.shutdown().await;
    Ok(())
}
```

More runnable code can be found in [`crates/durable-engine/examples/order_fulfillment.rs`](https://github.com/shellrean/durable-engine-rs/blob/main/crates/durable-engine/examples/order_fulfillment.rs).

## Workspace Crates

* [`durable-core`](https://github.com/shellrean/durable-engine-rs/tree/main/crates/durable-core): Core replay engine, `Workflow` trait, worker runtime, `Storage` trait, and `InMemoryStorage`.
* [`durable-postgres`](https://github.com/shellrean/durable-engine-rs/tree/main/crates/durable-postgres): PostgreSQL `Storage` implementation built on `sqlx` (with TLS via `rustls`).
* [`durable-ui`](https://github.com/shellrean/durable-engine-rs/tree/main/crates/durable-ui): Embedded web monitoring UI (Axum router and standalone binary) for inspecting workflows, journals, signals, and cancellations.
* [`durable-engine`](https://github.com/shellrean/durable-engine-rs/tree/main/crates/durable-engine): Top-level facade crate re-exporting `durable-core` and `durable-postgres` (via the default `postgres` feature).

## Monitoring UI

Run the standalone monitoring UI against PostgreSQL or in-memory demo mode:

```bash
# Demo mode (no database required)
cargo run -p durable-ui --bin durable-ui -- --demo

# Connected to PostgreSQL
DATABASE_URL=postgres://postgres:postgres@localhost:5432/durable \
  cargo run -p durable-ui --bin durable-ui
```

Or mount it inside an existing Axum server with `Router::new().nest("/durable", durable_ui::router(storage))`.

## Running Tests

```bash
cargo test --workspace
```

To run the PostgreSQL integration test against a live database:

```bash
DATABASE_URL=postgres://postgres:postgres@localhost:5432/durable \
  cargo test --workspace -- --ignored
```

## Contributing

Thanks for your interest in contributing! See [CONTRIBUTING.md](https://github.com/shellrean/durable-engine-rs/blob/main/CONTRIBUTING.md) for development instructions and [ARCHITECTURE.md](https://github.com/shellrean/durable-engine-rs/blob/main/ARCHITECTURE.md) for a map of the codebase.

## License

This project is dual-licensed under either:

* MIT license
* Apache License, Version 2.0

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this project by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
