//! Embedded journal/replay durable execution framework for Rust and Tokio.
//!
//! `durable-engine` lets you write crash-resilient, long-running workflows as ordinary
//! Rust `async fn` code without deploying an external workflow server. Completed steps are
//! memoized in an append-only execution journal, while durable timers and external signals
//! suspend workflows cleanly at the `Future` layer (`Poll::Pending`) without holding worker
//! tasks in memory.
//!
//! For full conceptual guides and production checklists, see
//! **[The Durable Engine Book](https://shellrean.github.io/durable-engine-rs/)**.
//!
//! # Feature Flags
//!
//! | Feature | Default | Description |
//! | --- | --- | --- |
//! | `postgres` | **Yes** | Re-exports `PostgresStorage` and `PostgresConfig` from `durable-postgres` (built on `sqlx` with `tls-rustls`). Disable with `default-features = false` for storage-agnostic or `InMemoryStorage`-only builds. |
//!
//! # Quickstart
//!
//! ```rust
//! use std::time::Duration;
//! use durable_engine::prelude::*;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct WelcomeInput {
//!     user_id: String,
//! }
//!
//! struct OnboardingWorkflow;
//!
//! #[async_trait]
//! impl Workflow for OnboardingWorkflow {
//!     const NAME: &'static str = "onboarding";
//!     type Input = WelcomeInput;
//!     type Output = String;
//!
//!     async fn run(&self, ctx: WorkflowContext, input: WelcomeInput) -> DurableResult<String> {
//!         let token = ctx.uuid().await?;
//!         let greeting = ctx
//!             .step("send-welcome-email", || async {
//!                 Ok(format!("welcomed {} ({token})", input.user_id))
//!             })
//!             .retry(RetryPolicy::exponential(3, Duration::from_millis(20)))
//!             .await?;
//!         Ok(greeting)
//!     }
//! }
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let engine = DurableEngine::builder(InMemoryStorage::new())
//!     .register(OnboardingWorkflow)
//!     .build();
//!
//! let worker = engine.spawn_worker(
//!     WorkerConfig::default().with_poll_interval(Duration::from_millis(10)),
//! );
//!
//! let handle = engine
//!     .start_with_id::<OnboardingWorkflow>(
//!         "user-42",
//!         WelcomeInput { user_id: "user-42".into() },
//!     )
//!     .await?;
//!
//! let output = handle.wait(Duration::from_secs(5)).await?;
//! assert!(output.starts_with("welcomed user-42"));
//!
//! worker.shutdown().await;
//! # Ok(())
//! # }
//! ```
//!
//! # Determinism Rules
//!
//! On every resume or crash-recovery turn, the workflow's `run` function replays from the
//! beginning against its persisted journal. Keep replay deterministic by following these rules:
//!
//! 1. **Route side effects through [`WorkflowContext::step`]**: Never perform HTTP requests,
//!    database writes, or filesystem I/O directly inside `run`.
//! 2. **Use deterministic time and IDs**: Call [`WorkflowContext::now`] instead of
//!    `Utc::now()`, [`WorkflowContext::uuid`] instead of `Uuid::new_v4()`, and
//!    [`WorkflowContext::side_effect`] for other synchronous non-deterministic values.
//! 3. **Preserve operation names and sequence order**: Changing the kind, name, or order of
//!    recorded operations for an in-flight workflow fails replay with
//!    [`DurableError::NonDeterminism`].
//! 4. **Make external side effects idempotent**: Steps provide *at-least-once* execution across
//!    hard crashes (if a worker dies after an external call succeeds but before `append_journal`
//!    commits). Key external API calls with a durable ID from [`WorkflowContext::uuid`].
//!
//! # Retries & Saga Compensation
//!
//! Steps distinguish transient ([`StepError::retryable`]) from permanent
//! ([`StepError::terminal`]) failures. Because step failures are journaled, workflows can
//! catch business errors via [`DurableError::is_business_error`] and run compensating steps
//! deterministically—never swallow runtime errors where [`DurableError::is_runtime_error`] is
//! `true`.
//!
//! ```rust
//! use std::time::Duration;
//! use durable_engine::prelude::*;
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let engine = DurableEngine::builder(InMemoryStorage::new())
//!     .register_fn("booking-saga", |ctx: WorkflowContext, order_id: String| async move {
//!         let payment_id = ctx
//!             .step("charge-card", || async { Ok(format!("pay-{order_id}")) })
//!             .no_retry()
//!             .await?;
//!
//!         let ticket: DurableResult<String> = ctx
//!             .step("issue-ticket", || async {
//!                 Err(StepError::terminal("airline inventory sold out"))
//!             })
//!             .retry(RetryPolicy::fixed(3, Duration::from_millis(10)))
//!             .await;
//!
//!         match ticket {
//!             Ok(id) => Ok(id),
//!             Err(err) if err.is_business_error() => {
//!                 ctx.step("refund-card", || async { Ok(format!("refunded:{payment_id}")) })
//!                     .await
//!             }
//!             Err(err) => Err(err),
//!         }
//!     })
//!     .build();
//!
//! let worker = engine.spawn_worker(
//!     WorkerConfig::default().with_poll_interval(Duration::from_millis(10)),
//! );
//! let wf_id = engine.start_by_name("booking-saga", "ord-9".to_string()).await?;
//! let outcome: String = engine.wait_for_result(&wf_id, Duration::from_secs(5)).await?;
//! assert_eq!(outcome, "refunded:pay-ord-9");
//! worker.shutdown().await;
//! # Ok(())
//! # }
//! ```
//!
//! # Timers & Signals
//!
//! Durable waits (`ctx.sleep`, `ctx.wait_signal`, `ctx.wait_signal_timeout`) suspend the
//! workflow in storage without holding a worker concurrency slot. Signals are buffered FIFO,
//! validated via [`SignalValidator`] before journaling, and rejected on terminal workflows
//! with [`DurableError::WorkflowTerminal`].
//!
//! ```rust
//! use std::time::Duration;
//! use durable_engine::prelude::*;
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let engine = DurableEngine::builder(InMemoryStorage::new())
//!     .register_fn("approval-flow", |ctx: WorkflowContext, _: ()| async move {
//!         ctx.sleep("cooldown", Duration::from_millis(15)).await?;
//!         let approved: Option<bool> = ctx
//!             .wait_signal_timeout("manager-decision", Duration::from_secs(60))
//!             .await?;
//!         Ok(approved.unwrap_or(false))
//!     })
//!     .build();
//!
//! let worker = engine.spawn_worker(
//!     WorkerConfig::default().with_poll_interval(Duration::from_millis(10)),
//! );
//! let wf_id = engine.start_by_name("approval-flow", ()).await?;
//! engine.send_signal(&wf_id, "manager-decision", true).await?;
//!
//! let approved: bool = engine.wait_for_result(&wf_id, Duration::from_secs(5)).await?;
//! assert!(approved);
//! worker.shutdown().await;
//! # Ok(())
//! # }
//! ```
//!
//! # Testing with `ManualClock`
//!
//! Test multi-hour sleeps and signal deadlines in milliseconds using
//! [`InMemoryStorage::with_manual_clock`] and [`DurableEngine::run_once`]:
//!
//! ```rust
//! use std::time::Duration;
//! use chrono::Utc;
//! use durable_engine::prelude::*;
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let (storage, clock) = InMemoryStorage::with_manual_clock(Utc::now());
//! let engine = DurableEngine::builder(storage)
//!     .register_fn("daily-reminder", |ctx: WorkflowContext, _: ()| async move {
//!         ctx.sleep("wait-24h", Duration::from_secs(86_400)).await?;
//!         ctx.step("notify", || async { Ok("sent".to_string()) }).await
//!     })
//!     .build();
//!
//! let wf_id = engine.start_by_name("daily-reminder", ()).await?;
//!
//! // Turn 1: records the 24-hour timer and suspends immediately.
//! assert!(engine.run_once("test-w", Duration::from_secs(30), Duration::from_secs(10)).await?);
//! assert_eq!(engine.get_workflow(&wf_id).await?.unwrap().status, WorkflowStatus::Suspended);
//!
//! // Fast-forward past the 24-hour timer without sleeping!
//! clock.advance(Duration::from_secs(86_401));
//!
//! // Turn 2: timer is now due; workflow replays and completes immediately.
//! assert!(engine.run_once("test-w", Duration::from_secs(30), Duration::from_secs(10)).await?);
//! let out: String = engine.wait_for_result(&wf_id, Duration::from_secs(1)).await?;
//! assert_eq!(out, "sent");
//! # Ok(())
//! # }
//! ```
//!
//! # PostgreSQL & Production Config
//!
//! With the default `postgres` feature enabled, connect to PostgreSQL (including TLS via
//! `rustls`), apply advisory-locked migrations, and run a tuned worker pool:
//!
//! ```rust,no_run
//! # #[cfg(feature = "postgres")]
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use std::time::Duration;
//! use durable_engine::prelude::*;
//!
//! let storage = PostgresStorage::connect_with_config(
//!     &std::env::var("DATABASE_URL")?,
//!     PostgresConfig::default()
//!         .with_max_connections(32)
//!         .with_acquire_timeout(Duration::from_secs(10)),
//! )
//! .await?;
//! storage.migrate().await?;
//!
//! let engine = DurableEngine::builder(storage).build();
//! let worker = engine.spawn_worker(
//!     WorkerConfig::default()
//!         .with_concurrency(16)
//!         .with_lease_duration(Duration::from_secs(30))
//!         .with_heartbeat_interval(Duration::from_secs(10))
//!         .with_max_workflow_attempts(Some(10))
//!         .with_shutdown_timeout(Some(Duration::from_secs(30))),
//! );
//!
//! // Graceful shutdown drains in-flight tasks up to `shutdown_timeout`.
//! worker.shutdown().await;
//! # Ok(())
//! # }
//! # fn main() {}
//! ```
//!
//! # Monitoring UI & Further Reading
//!
//! * Embed or run [`durable-ui`](https://docs.rs/durable-ui) to inspect workflows,
//!   journals, waterfall timelines, signals, and cancellations.
//! * Read **[The Durable Engine Book](https://shellrean.github.io/durable-engine-rs/)**
//!   for detailed guides on determinism, sagas, PostgreSQL operations, and testing.

pub use durable_core::*;

#[cfg(feature = "postgres")]
pub use durable_postgres::{PostgresConfig, PostgresStorage};

pub mod prelude {
    pub use durable_core::{
        ClaimedWorkflow, DEFAULT_QUEUE, DurableEngine, DurableEngineBuilder, DurableError,
        DurableResult, EntryKind, InMemoryStorage, JournalEntry, ListWorkflowsPage,
        ListWorkflowsQuery, ManualClock, ReplayMode, ReplayOutcome, Replayer, RetryPolicy,
        SignalValidator, StepBuilder, StepError, StepOutcome, StepResult, Storage, SuspendReason,
        WorkerConfig, WorkerHandle, Workflow, WorkflowContext, WorkflowHandle, WorkflowHistory,
        WorkflowRecord, WorkflowStatus, WorkflowSummary, async_trait,
    };

    #[cfg(feature = "postgres")]
    pub use durable_postgres::{PostgresConfig, PostgresStorage};
}
