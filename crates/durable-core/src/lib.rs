//! Storage-agnostic journal/replay durable execution primitives.
//!
//! Most applications should depend on the top-level
//! [`durable-engine`](https://docs.rs/durable-engine) facade crate. Depend on `durable-core`
//! directly when building custom [`Storage`] backends, lightweight test harnesses, or
//! database-driver-free domain crates.
//!
//! # Architecture Overview
//!
//! - [`Workflow`] & [`WorkflowContext`]: Define deterministic workflows with durable
//!   [`WorkflowContext::step`], [`WorkflowContext::sleep`], [`WorkflowContext::wait_signal`],
//!   [`WorkflowContext::wait_signal_timeout`], [`WorkflowContext::now`], and
//!   [`WorkflowContext::uuid`] primitives. Durable waits park via `Poll::Pending` with an
//!   RAII `SuspendGuard`, while runtime errors (`LeaseLost`, `NonDeterminism`, `DuplicateSeq`,
//!   `Storage`) latch a sticky fatal error so user code cannot swallow them.
//! - [`DurableEngine`] & [`WorkflowHandle`]: Start workflows (with optional idempotency keys
//!   and task queues), send signals, cancel runs, inspect journals, and query paginated
//!   listings ([`ListWorkflowsQuery`] / [`WorkflowSummary`]).
//! - [`WorkerConfig`] & [`WorkerHandle`]: Concurrent `Semaphore`-bounded worker pools with
//!   `JoinSet` task tracking, conservative local lease-deadline heartbeating, panic isolation
//!   (`max_workflow_attempts`), and graceful timed shutdown.
//! - [`Storage`] & [`InMemoryStorage`]: Pluggable persistence contract enforced by monotonic
//!   `attempt` fencing, `lease_expires_at > now` checks, and an authoritative storage clock.
//!
//! # Implementing a Custom `Storage` Backend
//!
//! Enable the `conformance` feature in `[dev-dependencies]` and run
//! `durable_core::conformance::run_all(&storage).await` in your backend's test suite to
//! verify queue isolation, ABA/expired-lease fencing, journal uniqueness, atomic signal
//! validation, anti-lost-wakeup, pagination, and concurrent claim mutual exclusion.
//!
//! # Deterministic Testing with `ManualClock`
//!
//! ```rust
//! use std::time::Duration;
//! use chrono::Utc;
//! use durable_core::{
//!     DurableEngine, InMemoryStorage, WorkflowContext, WorkflowStatus,
//! };
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let (storage, clock) = InMemoryStorage::with_manual_clock(Utc::now());
//! let engine = DurableEngine::builder(storage)
//!     .register_fn("scheduled-job", |ctx: WorkflowContext, _: ()| async move {
//!         let started = ctx.now().await?;
//!         ctx.sleep("one-hour", Duration::from_secs(3600)).await?;
//!         ctx.step("finish", || async { Ok(started.to_rfc3339()) }).await
//!     })
//!     .build();
//!
//! let wf_id = engine.start_by_name("scheduled-job", ()).await?;
//! assert!(engine.run_once("w1", Duration::from_secs(30), Duration::from_secs(10)).await?);
//! assert_eq!(engine.get_workflow(&wf_id).await?.unwrap().status, WorkflowStatus::Suspended);
//!
//! // Advance past the 1-hour timer (including sub-millisecond turn execution time).
//! clock.advance(Duration::from_secs(3601));
//! assert!(engine.run_once("w1", Duration::from_secs(30), Duration::from_secs(10)).await?);
//!
//! let timestamp: String = engine.wait_for_result(&wf_id, Duration::from_secs(1)).await?;
//! assert!(!timestamp.is_empty());
//! # Ok(())
//! # }
//! ```

#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
pub mod context;
pub mod engine;
pub mod error;
pub(crate) mod future;
pub mod memory;
pub mod replayer;
pub mod retry;
pub mod storage;
pub mod types;
pub mod worker;
pub mod workflow;

pub use async_trait::async_trait;
pub use context::{StepBuilder, WorkflowContext};
pub use engine::{DurableEngine, DurableEngineBuilder, WorkflowHandle};
pub use error::{DurableError, DurableResult, StepError, StepResult};
pub use memory::{InMemoryStorage, ManualClock};
pub use replayer::{ReplayMode, ReplayOutcome, Replayer, WorkflowHistory};
pub use retry::RetryPolicy;
pub use storage::{SignalValidator, Storage};
pub use types::{
    ClaimedWorkflow, DEFAULT_QUEUE, EntryKind, JournalEntry, ListWorkflowsPage, ListWorkflowsQuery,
    SignalRecord, StepOutcome, SuspendReason, WorkflowRecord, WorkflowStatus, WorkflowSummary,
};
pub use worker::{WorkerConfig, WorkerHandle};
pub use workflow::Workflow;
