# Quick Start

This chapter walks through adding `durable-engine` to a Rust project, writing a strongly-typed `Workflow`, and running it with both `InMemoryStorage` and `PostgresStorage`.

## 1. Add Dependencies

Add `durable-engine`, `serde`, and `tokio` to your `Cargo.toml`:

```toml
[dependencies]
durable-engine = "0.2"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

By default, `durable-engine` enables the `postgres` feature (which includes `durable-postgres` and `sqlx` with `tls-rustls`). If you only need the in-memory backend or a custom `Storage` implementation, disable default features:

```toml
[dependencies]
durable-engine = { version = "0.2", default-features = false }
```

> **Minimum Supported Rust Version**: Rust **1.88** (Edition 2024).

## 2. Write Your First `Workflow`

Implement the [`Workflow`](https://docs.rs/durable-engine/latest/durable_engine/trait.Workflow.html) trait on a struct. Using a struct makes it easy to inject shared dependencies such as HTTP clients, database pools, or domain services:

```rust
use std::time::Duration;
use durable_engine::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct WelcomeInput {
    user_id: String,
    email: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct WelcomeOutput {
    sent_at: String,
}

struct WelcomeWorkflow {
    sender_name: String,
}

#[async_trait]
impl Workflow for WelcomeWorkflow {
    const NAME: &'static str = "welcome-email";
    type Input = WelcomeInput;
    type Output = WelcomeOutput;

    async fn run(&self, ctx: WorkflowContext, input: Self::Input) -> DurableResult<Self::Output> {
        let sender = self.sender_name.clone();
        let email = input.email.clone();

        // 1. Durable step: executes with retries and persists the result to the journal.
        ctx.step("send-welcome", || {
            let sender = sender.clone();
            let email = email.clone();
            async move {
                println!("Sending welcome email to {email} from {sender}");
                Ok::<_, StepError>(())
            }
        })
        .await?;

        // 2. Durable timestamp: replays identically across crashes or suspensions.
        let sent_at = ctx.now().await?.to_rfc3339();

        // 3. Durable timer: releases the worker slot while parked.
        ctx.sleep("wait-followup", Duration::from_millis(50)).await?;

        Ok(WelcomeOutput { sent_at })
    }
}
```

You can also register lightweight closure-based workflows using `DurableEngineBuilder::register_fn`:

```rust
let engine = DurableEngine::builder(InMemoryStorage::new())
    .register_fn("greet", |ctx: WorkflowContext, name: String| async move {
        ctx.step("format", || async { Ok(format!("Hello, {name}!")) }).await
    })
    .build();
```

## 3. Run Locally with `InMemoryStorage`

```rust
use std::time::Duration;
use durable_engine::prelude::*;

#[tokio::main]
async fn main() -> DurableResult<()> {
    let storage = InMemoryStorage::new();

    let engine = DurableEngine::builder(storage)
        .register(WelcomeWorkflow {
            sender_name: "Team".into(),
        })
        .build();

    let worker = engine.spawn_worker(WorkerConfig::default());

    let handle = engine
        .start::<WelcomeWorkflow>(WelcomeInput {
            user_id: "usr-42".into(),
            email: "alice@example.com".into(),
        })
        .await?;

    let output = handle.wait(Duration::from_secs(5)).await?;
    println!("Workflow {} completed at {}", handle.id(), output.sent_at);

    worker.shutdown().await;
    Ok(())
}
```

To enforce idempotent workflow starts (for example, one fulfillment workflow per order ID), call `engine.start_with_id::<MyWorkflow>("order-1001", input).await`. Starting a second workflow with the same ID returns `Err(DurableError::WorkflowAlreadyExists(...))`.

## 4. Switch to PostgreSQL

Replacing `InMemoryStorage` with `PostgresStorage` requires only a few lines — your workflow code stays identical:

```rust,no_run
use std::time::Duration;
use durable_engine::prelude::*;

#[tokio::main]
async fn main() -> DurableResult<()> {
    let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    let storage = PostgresStorage::connect_with_config(
        &db_url,
        PostgresConfig::default().with_max_connections(32),
    )
    .await?;

    // Applies versioned schema migrations under pg_advisory_xact_lock.
    storage.migrate().await?;

    let engine = DurableEngine::builder(storage)
        .register(WelcomeWorkflow {
            sender_name: "Team".into(),
        })
        .build();

    let worker = engine.spawn_worker(WorkerConfig::default());

    // ... start workflows and handle requests ...

    worker.shutdown().await;
    Ok(())
}
```

## 5. Run the Built-In Examples

The repository includes three runnable examples you can try immediately:

```bash
# End-to-end order fulfillment (uses Postgres if DATABASE_URL is set, otherwise InMemoryStorage)
cargo run -p durable-engine --example order_fulfillment

# Saga compensation on terminal step failure
cargo run -p durable-engine --example saga_compensation

# Deterministic 24-hour workflow test using ManualClock in milliseconds
cargo run -p durable-engine --example testing_manual_clock
```
