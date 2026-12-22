use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::error::DurableResult;
use crate::types::{ClaimedWorkflow, JournalEntry, SuspendReason, WorkflowRecord, WorkflowStatus};

/// Pluggable persistence backend for durable workflows, journals, timers, signals, and leases.
///
/// Implementations must guarantee atomic lease claiming, fencing verification
/// (`lease_owner == worker_id`), and unique `(workflow_id, seq)` journal entries.
#[async_trait]
pub trait Storage: Send + Sync + 'static {
    /// Persist a new workflow record. Returns `WorkflowAlreadyExists` if the ID is taken.
    async fn create_workflow(&self, record: WorkflowRecord) -> DurableResult<()>;

    /// Fetch a workflow record by ID.
    async fn get_workflow(&self, workflow_id: &str) -> DurableResult<Option<WorkflowRecord>>;

    /// List workflow records, optionally filtered by status.
    async fn list_workflows(
        &self,
        status: Option<WorkflowStatus>,
    ) -> DurableResult<Vec<WorkflowRecord>>;

    /// Atomically claim the next runnable workflow in `queue` for `worker_id` with a lease
    /// of `lease_duration`.
    ///
    /// Eligible workflows in `queue` are:
    /// 1. `Pending`
    /// 2. `Suspended` whose `wake_at <= now`
    /// 3. `Running` whose `lease_expires_at <= now` (crash recovery)
    async fn claim_next_workflow(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
        now: DateTime<Utc>,
    ) -> DurableResult<Option<ClaimedWorkflow>>;

    /// Extend the lease for `workflow_id` if still owned by `worker_id`.
    /// Returns `Ok(false)` if the lease was lost or the workflow is no longer running.
    async fn renew_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        lease_duration: Duration,
        now: DateTime<Utc>,
    ) -> DurableResult<bool>;

    /// Append a journal entry at `entry.seq` after verifying `worker_id` still holds the lease.
    async fn append_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        entry: JournalEntry,
    ) -> DurableResult<()>;

    /// Read the full ordered journal for `workflow_id`.
    async fn get_journal(&self, workflow_id: &str) -> DurableResult<Vec<JournalEntry>>;

    /// Mark a workflow as `Completed` with `output` if owned by `worker_id`.
    async fn complete_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        output: Value,
        now: DateTime<Utc>,
    ) -> DurableResult<()>;

    /// Mark a workflow as `Failed` with `error` if owned by `worker_id`.
    async fn fail_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        error: String,
        now: DateTime<Utc>,
    ) -> DurableResult<()>;

    /// Transition a workflow to `Suspended` and release its lease.
    ///
    /// To prevent lost-wakeup races, implementations MUST transition the workflow back
    /// to `Pending` instead of `Suspended` when:
    /// - `reason` is `Timer { wake_at }` and `wake_at <= now`,
    /// - `reason` is `Signal { name }` and an unconsumed signal for `(workflow_id, name)` exists, or
    /// - `reason` is `SignalOrTimer { name, wake_at }` and either condition holds.
    async fn suspend_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        reason: SuspendReason,
        now: DateTime<Utc>,
    ) -> DurableResult<()>;

    /// Cancel a non-terminal workflow. Returns `true` if the workflow was cancelled.
    async fn cancel_workflow(&self, workflow_id: &str, now: DateTime<Utc>) -> DurableResult<bool>;

    /// Enqueue an external signal for `workflow_id`.
    ///
    /// If the workflow is currently `Suspended` waiting for `signal_name`, it MUST be
    /// atomically transitioned back to `Pending`.
    async fn send_signal(
        &self,
        workflow_id: &str,
        signal_name: &str,
        payload: Value,
        now: DateTime<Utc>,
    ) -> DurableResult<()>;

    /// Atomically pop the oldest unconsumed signal for `(workflow_id, signal_name)` and
    /// append its corresponding `EntryKind::Signal` journal entry at `seq`.
    ///
    /// Returns `Ok(None)` if no unconsumed signal is currently buffered.
    async fn consume_signal_and_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        signal_name: &str,
        seq: u64,
        now: DateTime<Utc>,
    ) -> DurableResult<Option<Value>>;
}
