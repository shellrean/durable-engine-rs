# Steps, Retries & Sagas

Durable steps (`ctx.step`) are the building blocks of every workflow. They encapsulate external side effects, retry transient failures automatically, persist outcomes to the journal, and compose cleanly into saga compensations.

## Using `StepBuilder`

Calling `ctx.step(name, closure)` returns a [`StepBuilder`](https://docs.rs/durable-engine/latest/durable_engine/struct.StepBuilder.html) that implements `IntoFuture`. You can await it directly (using the engine's default [`RetryPolicy`](https://docs.rs/durable-engine/latest/durable_engine/struct.RetryPolicy.html)) or customize retries per step:

```rust
use std::time::Duration;
use durable_engine::prelude::*;

async fn run_steps(ctx: &WorkflowContext) -> DurableResult<String> {
    // Uses the engine's default retry policy (exponential, 3 attempts, 100ms initial delay).
    let reservation_id: String = ctx
        .step("reserve-inventory", || async {
            Ok::<_, StepError>("res-123".to_string())
        })
        .await?;

    // Override with an explicit exponential backoff policy.
    let charge_id: String = ctx
        .step("charge-card", || async {
            Ok::<_, StepError>("chg-456".to_string())
        })
        .retry(
            RetryPolicy::exponential(5, Duration::from_millis(200))
                .with_max_delay(Duration::from_secs(10))
                .with_multiplier(2.0)
                .with_jitter(true),
        )
        .await?;

    // Disable retries completely (max_attempts = 1).
    ctx.step("emit-audit-log", || async { Ok::<_, StepError>(()) })
        .no_retry()
        .await?;

    Ok(format!("{reservation_id}:{charge_id}"))
}
```

Set a workspace-wide default policy on [`DurableEngineBuilder::default_retry`](https://docs.rs/durable-engine/latest/durable_engine/struct.DurableEngineBuilder.html#method.default_retry):

```rust
let engine = DurableEngine::builder(storage)
    .default_retry(RetryPolicy::exponential(4, Duration::from_millis(250)))
    .register(my_workflow)
    .build();
```

## Configuring `RetryPolicy`

`RetryPolicy` supports three constructors and chainable modifiers:

- `RetryPolicy::none()` — runs once (`max_attempts = 1`), zero delay.
- `RetryPolicy::fixed(max_attempts, delay)` — constant delay between retries, no jitter.
- `RetryPolicy::exponential(max_attempts, initial_delay)` — defaults to `multiplier = 2.0`, `max_delay = 30s.max(initial_delay)`, `jitter = true`.
- `.with_max_delay(Duration)`, `.with_multiplier(f64)` (clamped to `>= 1.0`, safe against `NaN`/infinity), `.with_jitter(bool)` (equal jitter in `[delay / 2, delay]` to spread thundering herds).

> **Note**: Step retries sleep in-memory inside the active worker turn while heartbeats keep the lease alive. For long backoff waits (minutes or hours), prefer returning a step outcome or explicit retry loop paired with durable `ctx.sleep(...)` so the workflow releases its worker slot while waiting.

## `StepError::retryable` vs `StepError::terminal`

Your step closure returns `StepResult<T>` (`Result<T, StepError>`). Distinguishing retryable infrastructure errors from permanent business errors avoids wasting retry attempts on failures that will never succeed:

| Constructor / Conversion | `retryable` | When to use |
| --- | --- | --- |
| `StepError::retryable(msg)` / `StepError::from_err(err)` | `true` | Network timeouts, HTTP 429/5xx, temporary DB locks. |
| `StepError::terminal(msg)` / `StepError::terminal_err(err)` | `false` | Card declined, invalid address, HTTP 400/404, business rule violation. |
| `From<String>`, `From<&str>`, `From<std::io::Error>` | `true` | Convenient `?` propagation for transient I/O errors. |
| `From<serde_json::Error>` | `false` | Malformed JSON payloads fail immediately without retrying. |

When a step fails terminally or exhausts `max_attempts`, `StepOutcome::Err(message)` is persisted in the journal and `ctx.step(...).await` returns `Err(DurableError::StepFailed { name, message })`. On any subsequent replay, that exact `StepFailed` error is replayed deterministically without re-running the step closure.

## Saga Compensation Pattern

Because `StepFailed` is a normal journaled business error, you can catch it and run durable compensation steps in reverse order (the Saga pattern).

**Critical rule**: Always check `err.is_business_error()` (or `!err.is_runtime_error()`) before running compensations! You must **never** treat runtime/infrastructure errors (`LeaseLost`, `NonDeterminism`, `DuplicateSeq`, or transient `Storage` errors) as business failures:

- `err.is_control_flow()` — `LeaseLost`, `NonDeterminism`, `DuplicateSeq`
- `err.is_retryable_infra()` — `Storage`
- `err.is_runtime_error()` — `is_control_flow() || is_retryable_infra()`
- `err.is_business_error()` — `!is_runtime_error()` (e.g., `StepFailed`, `Custom`, `Serialization`)

```rust
use durable_engine::prelude::*;

async fn book_trip(ctx: WorkflowContext, trip_id: String) -> DurableResult<String> {
    let flight_id: String = ctx
        .step("book-flight", || async { Ok::<_, StepError>("FL-101".into()) })
        .await?;

    let hotel_res: DurableResult<String> = ctx
        .step("book-hotel", || async {
            Err::<String, _>(StepError::terminal("hotel sold out"))
        })
        .await;

    let hotel_id = match hotel_res {
        Ok(id) => id,
        Err(err) if err.is_business_error() => {
            // Run idempotent compensation as a durable step so it survives crashes too.
            let fid = flight_id.clone();
            ctx.step("cancel-flight", || {
                let fid = fid.clone();
                async move {
                    println!("Compensating flight {fid}");
                    Ok::<_, StepError>(())
                }
            })
            .await?;

            return Err(err);
        }
        // Propagate LeaseLost / NonDeterminism / Storage errors immediately!
        Err(runtime_err) => return Err(runtime_err),
    };

    Ok(format!("{trip_id}:{flight_id}:{hotel_id}"))
}
```

See the complete runnable example in `crates/durable-engine/examples/saga_compensation.rs`:

```bash
cargo run -p durable-engine --example saga_compensation
```
