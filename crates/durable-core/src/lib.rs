//! Core journal/replay durable execution primitives.
//!
//! This crate is storage-agnostic and defines:
//! - [`Workflow`] and [`WorkflowContext`] for writing deterministic durable workflows
//! - [`DurableEngine`] and [`WorkflowHandle`] for starting, signaling, and inspecting runs
//! - [`WorkerConfig`] and [`WorkerHandle`] for running concurrent leased worker pools
//! - [`Storage`] for implementing pluggable persistence backends, plus [`InMemoryStorage`]

#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
pub mod context;
pub mod engine;
pub mod error;
pub(crate) mod future;
pub mod memory;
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
pub use retry::RetryPolicy;
pub use storage::{SignalValidator, Storage};
pub use types::{
    ClaimedWorkflow, DEFAULT_QUEUE, EntryKind, JournalEntry, ListWorkflowsPage, ListWorkflowsQuery,
    SignalRecord, StepOutcome, SuspendReason, WorkflowRecord, WorkflowStatus, WorkflowSummary,
};
pub use worker::{WorkerConfig, WorkerHandle};
pub use workflow::Workflow;
