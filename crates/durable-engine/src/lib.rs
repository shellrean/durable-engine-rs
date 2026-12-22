//! Embedded journal/replay durable execution framework for Rust.
//!
//! # Core Capabilities
//! - **Deterministic Journal & Replay**: Write workflows as normal Rust `async fn` logic via
//!   [`Workflow`] structs or inline closures, using [`WorkflowContext::step`],
//!   [`WorkflowContext::sleep`], [`WorkflowContext::wait_signal`],
//!   [`WorkflowContext::wait_signal_timeout`], [`WorkflowContext::now`], and
//!   [`WorkflowContext::uuid`].
//! - **`Poll::Pending` Suspension Interception**: Durable waits park cleanly at the `Future`
//!   layer without leaking suspension into error handling.
//! - **Retries & Exponential Backoff**: Built-in [`RetryPolicy`] with jitter and terminal vs
//!   retryable [`StepError`] distinction.
//! - **Durable Timers & Buffered Signals**: Workflows suspend without holding worker slots and
//!   resume cleanly across restarts with race-free signal delivery.
//! - **PostgreSQL ACID Persistence**: Multi-worker `FOR UPDATE SKIP LOCKED`, `JSONB`,
//!   `TIMESTAMPTZ`, heartbeats, fencing, and automatic lease crash recovery.

pub use durable_core::*;

#[cfg(feature = "postgres")]
pub use durable_postgres::PostgresStorage;

pub mod prelude {
    pub use durable_core::{
        ClaimedWorkflow, DEFAULT_QUEUE, DurableEngine, DurableEngineBuilder, DurableError,
        DurableResult, EntryKind, InMemoryStorage, JournalEntry, ListWorkflowsPage,
        ListWorkflowsQuery, ManualClock, RetryPolicy, SignalValidator, StepBuilder, StepError,
        StepOutcome, StepResult, Storage, SuspendReason, WorkerConfig, WorkerHandle, Workflow,
        WorkflowContext, WorkflowHandle, WorkflowRecord, WorkflowStatus, WorkflowSummary,
        async_trait,
    };

    #[cfg(feature = "postgres")]
    pub use durable_postgres::PostgresStorage;
}
