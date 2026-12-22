//! Offline deterministic workflow history [`Replayer`] for CI compatibility testing.
//!
//! [`Replayer`] replays recorded [`WorkflowHistory`] snapshots against updated workflow
//! code **without executing any live step closures or touching a database**. Use it in CI
//! pipelines to catch [`DurableError::NonDeterminism`] regressions before deploying new
//! workflow versions over in-flight runs.

use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::warn;

use crate::context::{ExecutionMode, WorkflowContext};
use crate::engine::BoxedWorkflowFn;
use crate::error::{DurableError, DurableResult};
use crate::future::{CatchUnwind, DurableFuture, TurnOutcome, panic_payload_to_string};
use crate::retry::RetryPolicy;
use crate::storage::{SignalValidator, Storage};
use crate::types::{
    ClaimedWorkflow, JournalEntry, ListWorkflowsPage, ListWorkflowsQuery, SuspendReason,
    WorkflowRecord, WorkflowStatus, WorkflowSummary,
};
use crate::workflow::Workflow;

fn default_replay_id() -> String {
    "replay".to_string()
}

/// Serializable snapshot of a workflow execution's input and journal for offline replay.
///
/// Can be constructed from a [`WorkflowRecord`] via [`Self::from_record`] or parsed from
/// JSON via [`Self::from_json`] (accepting both direct `WorkflowHistory` JSON and the
/// `{ "record": ..., "journal": [...] }` response format exported by `durable-ui`'s
/// `GET /api/workflows/{id}`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowHistory {
    #[serde(default = "default_replay_id")]
    pub workflow_id: String,
    pub workflow_type: String,
    pub input: Value,
    pub journal: Vec<JournalEntry>,
    #[serde(default)]
    pub status: Option<WorkflowStatus>,
}

#[derive(Deserialize)]
struct UiDetailSnapshot {
    record: WorkflowRecord,
    journal: Vec<JournalEntry>,
}

impl WorkflowHistory {
    /// Construct a [`WorkflowHistory`] snapshot manually.
    pub fn new(
        workflow_id: impl Into<String>,
        workflow_type: impl Into<String>,
        input: Value,
        journal: Vec<JournalEntry>,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            workflow_type: workflow_type.into(),
            input,
            journal,
            status: None,
        }
    }

    /// Construct a [`WorkflowHistory`] snapshot from a persisted [`WorkflowRecord`] and its journal.
    pub fn from_record(record: &WorkflowRecord, journal: Vec<JournalEntry>) -> Self {
        Self {
            workflow_id: record.id.clone(),
            workflow_type: record.workflow_type.clone(),
            input: record.input.clone(),
            journal,
            status: Some(record.status),
        }
    }

    /// Parse a [`WorkflowHistory`] from JSON.
    ///
    /// Supports both direct [`WorkflowHistory`] JSON and `durable-ui`'s
    /// `GET /api/workflows/{id}` `{ "record": ..., "journal": [...] }` payload.
    pub fn from_json(json: &str) -> DurableResult<Self> {
        match serde_json::from_str::<Self>(json) {
            Ok(history) => Ok(history),
            Err(primary_err) => match serde_json::from_str::<UiDetailSnapshot>(json) {
                Ok(detail) => Ok(Self::from_record(&detail.record, detail.journal)),
                Err(_) => Err(DurableError::Serialization(primary_err)),
            },
        }
    }
}

/// Controls how [`Replayer`] behaves when replay reaches the end of a recorded journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayMode {
    /// Strict verification for completed workflow snapshots:
    /// - Every operation must replay from `journal` (reaching the end and attempting a live
    ///   step/timer/signal/side_effect returns `Err(DurableError::NonDeterminism)` without
    ///   running any closure).
    /// - Every recorded entry in `journal` must be consumed before completion.
    Strict,
    /// Partial verification for in-flight or suspended workflow snapshots:
    /// - All recorded entries must still match deterministically (`NonDeterminism` fails immediately).
    /// - Parking on a recorded wait returns `Ok(ReplayOutcome::Suspended(reason))`.
    /// - Attempting a new unrecorded operation stops immediately without executing any closure
    ///   and returns `Ok(ReplayOutcome::ReachedHistoryEnd { .. })`.
    Partial,
}

/// Result of a deterministic offline replay via [`Replayer`].
///
/// Note that determinism violations (`DurableError::NonDeterminism`) are always returned as
/// `Err(...)` so `assert!(replayer.replay(...).is_ok())` fails CI on any compatibility break.
#[derive(Debug)]
pub enum ReplayOutcome {
    /// Workflow replayed cleanly to completion with its serialized output payload.
    Completed(Value),
    /// Workflow replayed cleanly and suspended on a durable timer or external signal.
    Suspended(SuspendReason),
    /// Workflow replayed all recorded entries cleanly and stopped before executing the next
    /// unrecorded live operation (`ReplayMode::Partial` only).
    ReachedHistoryEnd {
        replayed_entries: usize,
        next_operation: String,
    },
    /// Workflow replayed deterministically and returned an expected business/application error.
    Failed(DurableError),
}

/// Offline deterministic workflow history replayer for CI compatibility testing.
///
/// Never executes live step closures or writes to any storage backend.
#[derive(Clone, Default)]
pub struct Replayer {
    workflows: Arc<HashMap<String, BoxedWorkflowFn>>,
    replay_time: Option<DateTime<Utc>>,
}

impl Replayer {
    /// Create an empty [`Replayer`]. Register workflows via [`Self::register`] or
    /// [`Self::register_fn`].
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn from_workflows(workflows: Arc<HashMap<String, BoxedWorkflowFn>>) -> Self {
        Self {
            workflows,
            replay_time: None,
        }
    }

    /// Register a strongly-typed [`Workflow`] implementation to test against recorded histories.
    pub fn register<W: Workflow>(mut self, workflow: W) -> Self {
        let workflow = Arc::new(workflow);
        let boxed: BoxedWorkflowFn = Arc::new(move |ctx: WorkflowContext, raw_input: Value| {
            let workflow = Arc::clone(&workflow);
            Box::pin(async move {
                let input: W::Input = serde_json::from_value(raw_input)?;
                let output: W::Output = workflow.run(ctx, input).await?;
                Ok(serde_json::to_value(output)?)
            })
        });
        let map = Arc::make_mut(&mut self.workflows);
        if map.insert(W::NAME.to_string(), boxed).is_some() {
            warn!(workflow_type = %W::NAME, "overwriting previously registered workflow on Replayer");
        }
        self
    }

    /// Register a closure-based workflow handler under `workflow_type`.
    pub fn register_fn<In, Out, F, Fut>(
        mut self,
        workflow_type: impl Into<String>,
        handler: F,
    ) -> Self
    where
        In: DeserializeOwned + Send + 'static,
        Out: Serialize + Send + 'static,
        F: Fn(WorkflowContext, In) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = DurableResult<Out>> + Send + 'static,
    {
        let name = workflow_type.into();
        let handler = Arc::new(handler);
        let boxed: BoxedWorkflowFn = Arc::new(move |ctx: WorkflowContext, raw_input: Value| {
            let handler = Arc::clone(&handler);
            Box::pin(async move {
                let input: In = serde_json::from_value(raw_input)?;
                let output: Out = handler(ctx, input).await?;
                Ok(serde_json::to_value(output)?)
            })
        });
        let map = Arc::make_mut(&mut self.workflows);
        if map.insert(name.clone(), boxed).is_some() {
            warn!(workflow_type = %name, "overwriting previously registered workflow on Replayer");
        }
        self
    }

    /// Explicitly pin the simulated clock timestamp used when evaluating timers during replay.
    ///
    /// When unset (the default), `Replayer` infers timer completion automatically from the
    /// recorded journal structure so both completed `ManualClock` snapshots and suspended
    /// timer snapshots replay accurately regardless of current wall-clock time.
    pub fn with_replay_time(mut self, time: DateTime<Utc>) -> Self {
        self.replay_time = Some(time);
        self
    }

    /// Replay a [`WorkflowHistory`] snapshot under `mode`.
    pub async fn replay(
        &self,
        history: &WorkflowHistory,
        mode: ReplayMode,
    ) -> DurableResult<ReplayOutcome> {
        let handler = self
            .workflows
            .get(&history.workflow_type)
            .cloned()
            .ok_or_else(|| DurableError::WorkflowNotRegistered(history.workflow_type.clone()))?;

        let (claimed_at, explicit_clock) = match self.replay_time {
            Some(ts) => (ts, true),
            None => (
                history
                    .journal
                    .last()
                    .map(|e| e.created_at)
                    .unwrap_or_else(Utc::now),
                false,
            ),
        };

        let ctx = WorkflowContext::with_mode(
            history.workflow_id.clone(),
            "replayer".to_string(),
            0,
            claimed_at,
            ExecutionMode::Replay {
                mode,
                explicit_clock,
            },
            Arc::new(ReplayOnlyStorage),
            history.journal.clone(),
            RetryPolicy::none(),
        );

        let workflow_fut = std::panic::catch_unwind(AssertUnwindSafe(|| {
            handler(ctx.clone(), history.input.clone())
        }))
        .map_err(|payload| {
            DurableError::Custom(format!(
                "workflow '{}' panicked during replay: {}",
                history.workflow_type,
                panic_payload_to_string(payload)
            ))
        })?;

        let outcome = CatchUnwind(DurableFuture::new(ctx.clone(), workflow_fut))
            .await
            .map_err(|payload| {
                DurableError::Custom(format!(
                    "workflow '{}' panicked during replay: {}",
                    history.workflow_type,
                    panic_payload_to_string(payload)
                ))
            })?;

        match outcome {
            TurnOutcome::Finished(Ok(output)) => {
                if mode == ReplayMode::Strict
                    && let Some((seq, found)) = ctx.first_unconsumed_entry()?
                {
                    return Err(DurableError::NonDeterminism {
                        workflow_id: history.workflow_id.clone(),
                        seq,
                        expected: "<workflow completion>".to_string(),
                        found,
                    });
                }
                Ok(ReplayOutcome::Completed(output))
            }
            TurnOutcome::Finished(Err(err)) => {
                if err.is_control_flow() {
                    Err(err)
                } else {
                    if mode == ReplayMode::Strict
                        && let Some((seq, found)) = ctx.first_unconsumed_entry()?
                    {
                        return Err(DurableError::NonDeterminism {
                            workflow_id: history.workflow_id.clone(),
                            seq,
                            expected: "<workflow error termination>".to_string(),
                            found,
                        });
                    }
                    Ok(ReplayOutcome::Failed(err))
                }
            }
            TurnOutcome::Suspended(reason) => {
                if mode == ReplayMode::Strict {
                    return Err(DurableError::NonDeterminism {
                        workflow_id: history.workflow_id.clone(),
                        seq: ctx.cursor(),
                        expected: format!("completion (suspended on {reason:?})"),
                        found: "<end of journal>".to_string(),
                    });
                }
                Ok(ReplayOutcome::Suspended(reason))
            }
            TurnOutcome::ReachedHistoryEnd {
                replayed_entries,
                next_operation,
            } => Ok(ReplayOutcome::ReachedHistoryEnd {
                replayed_entries,
                next_operation,
            }),
        }
    }

    /// Convenience helper to replay a typed [`Workflow`]'s journal directly.
    pub async fn replay_journal<W: Workflow>(
        &self,
        input: &W::Input,
        journal: Vec<JournalEntry>,
        mode: ReplayMode,
    ) -> DurableResult<ReplayOutcome> {
        let history = WorkflowHistory::new(
            default_replay_id(),
            W::NAME,
            serde_json::to_value(input)?,
            journal,
        );
        self.replay(&history, mode).await
    }

    /// Parse a JSON snapshot via [`WorkflowHistory::from_json`] and replay it under `mode`.
    pub async fn replay_json(&self, json: &str, mode: ReplayMode) -> DurableResult<ReplayOutcome> {
        let history = WorkflowHistory::from_json(json)?;
        self.replay(&history, mode).await
    }
}

/// Defense-in-depth sentinel [`Storage`] that guarantees offline replay never performs I/O.
struct ReplayOnlyStorage;

fn replay_storage_err() -> DurableError {
    DurableError::Storage("storage access is disabled during offline replay".to_string())
}

#[async_trait]
impl Storage for ReplayOnlyStorage {
    async fn server_now(&self) -> DurableResult<DateTime<Utc>> {
        Err(replay_storage_err())
    }
    async fn create_workflow(&self, _: WorkflowRecord) -> DurableResult<()> {
        Err(replay_storage_err())
    }
    async fn get_workflow(&self, _: &str) -> DurableResult<Option<WorkflowRecord>> {
        Err(replay_storage_err())
    }
    async fn list_workflows_page(
        &self,
        _: &ListWorkflowsQuery,
    ) -> DurableResult<ListWorkflowsPage> {
        Err(replay_storage_err())
    }
    async fn workflow_summary(&self) -> DurableResult<WorkflowSummary> {
        Err(replay_storage_err())
    }
    async fn claim_next_workflow(
        &self,
        _: &str,
        _: &str,
        _: Duration,
    ) -> DurableResult<Option<ClaimedWorkflow>> {
        Err(replay_storage_err())
    }
    async fn renew_lease(&self, _: &str, _: &str, _: u32, _: Duration) -> DurableResult<bool> {
        Err(replay_storage_err())
    }
    async fn release_lease(
        &self,
        _: &str,
        _: &str,
        _: u32,
        _: Duration,
        _: bool,
    ) -> DurableResult<()> {
        Err(replay_storage_err())
    }
    async fn append_journal(&self, _: &str, _: &str, _: u32, _: JournalEntry) -> DurableResult<()> {
        Err(replay_storage_err())
    }
    async fn get_journal(&self, _: &str) -> DurableResult<Vec<JournalEntry>> {
        Err(replay_storage_err())
    }
    async fn complete_workflow(&self, _: &str, _: &str, _: u32, _: Value) -> DurableResult<()> {
        Err(replay_storage_err())
    }
    async fn fail_workflow(&self, _: &str, _: &str, _: u32, _: String) -> DurableResult<()> {
        Err(replay_storage_err())
    }
    async fn suspend_workflow(
        &self,
        _: &str,
        _: &str,
        _: u32,
        _: SuspendReason,
    ) -> DurableResult<()> {
        Err(replay_storage_err())
    }
    async fn cancel_workflow(&self, _: &str) -> DurableResult<bool> {
        Err(replay_storage_err())
    }
    async fn send_signal(&self, _: &str, _: &str, _: Value) -> DurableResult<()> {
        Err(replay_storage_err())
    }
    async fn consume_signal_and_journal(
        &self,
        _: &str,
        _: &str,
        _: u32,
        _: &str,
        _: u64,
        _: Option<SignalValidator<'_>>,
    ) -> DurableResult<Option<Value>> {
        Err(replay_storage_err())
    }
}
