use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::error::DurableResult;
use crate::types::{
    ClaimedWorkflow, JournalEntry, ListWorkflowsPage, ListWorkflowsQuery, SuspendReason,
    WorkflowRecord, WorkflowStatus, WorkflowSummary,
};

/// Optional payload validator invoked inside [`Storage::consume_signal_and_journal`]
/// before consuming and journaling a signal.
pub type SignalValidator<'a> = &'a (dyn Fn(&Value) -> Result<(), String> + Send + Sync);

/// Pluggable persistence backend for durable workflows, journals, timers, signals, and leases.
///
/// Implementations must guarantee:
/// - Authoritative server-side timestamps for all lease, timer, and ordering comparisons.
/// - Atomic lease claiming that monotonically increments `attempt` on every claim.
/// - Strict fencing on every worker write and renewal:
///   `status == Running && lease_owner == worker_id && attempt == expected && lease_expires_at > now`.
/// - Unique `(workflow_id, seq)` journal entries returning [`crate::DurableError::DuplicateSeq`].
#[async_trait]
pub trait Storage: Send + Sync + 'static {
    /// Return the authoritative current UTC timestamp of the storage backend.
    async fn server_now(&self) -> DurableResult<DateTime<Utc>>;

    /// Persist a new workflow record, stamping `created_at` and `updated_at` using the
    /// storage's authoritative clock. Returns `WorkflowAlreadyExists` if the ID is taken.
    async fn create_workflow(&self, record: WorkflowRecord) -> DurableResult<()>;

    /// Fetch a workflow record by ID.
    async fn get_workflow(&self, workflow_id: &str) -> DurableResult<Option<WorkflowRecord>>;

    /// Paginated, filtered listing of workflows ordered deterministically by
    /// `(updated_at DESC, id DESC)`.
    async fn list_workflows_page(
        &self,
        query: &ListWorkflowsQuery,
    ) -> DurableResult<ListWorkflowsPage>;

    /// Lightweight aggregate counts by status and discovered task queues.
    async fn workflow_summary(&self) -> DurableResult<WorkflowSummary>;

    /// Convenience wrapper returning up to [`ListWorkflowsQuery::MAX_LIMIT`] workflows
    /// matching `status`, ordered by `(updated_at DESC, id DESC)`.
    async fn list_workflows(
        &self,
        status: Option<WorkflowStatus>,
    ) -> DurableResult<Vec<WorkflowRecord>> {
        let page = self
            .list_workflows_page(&ListWorkflowsQuery {
                status,
                limit: ListWorkflowsQuery::MAX_LIMIT,
                ..Default::default()
            })
            .await?;
        Ok(page.workflows)
    }

    /// Atomically claim the next runnable workflow in `queue` for `worker_id` with a lease
    /// of `lease_duration`, evaluated against the storage's authoritative clock.
    ///
    /// Eligible workflows in `queue` are:
    /// 1. `Pending`
    /// 2. `Suspended` whose `wake_at <= now`
    /// 3. `Running` whose `lease_expires_at <= now` (crash recovery; increments `consecutive_failures`)
    ///
    /// Increments `attempt` monotonically on every claim and returns `claimed_at`.
    async fn claim_next_workflow(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
    ) -> DurableResult<Option<ClaimedWorkflow>>;

    /// Extend the lease for `workflow_id` if still owned by `(worker_id, attempt)` and
    /// unexpired (`lease_expires_at > now`).
    /// Returns `Ok(false)` if the lease was lost, expired, or the workflow is no longer running.
    async fn renew_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        lease_duration: Duration,
    ) -> DurableResult<bool>;

    /// Release an active lease back to runnable/backoff state without failing the workflow.
    ///
    /// Fenced by `(worker_id, attempt)` and `lease_expires_at > now`.
    /// - If `backoff` is zero, transitions to `Pending`.
    /// - If `backoff` is non-zero, transitions to `Suspended` with `wake_at = now + backoff`.
    /// - If `count_failure` is `true`, increments `consecutive_failures`.
    async fn release_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        backoff: Duration,
        count_failure: bool,
    ) -> DurableResult<()>;

    /// Append a journal entry at `entry.seq` after verifying `(worker_id, attempt)` holds
    /// an unexpired lease (`lease_expires_at > now`).
    ///
    /// Returns [`crate::DurableError::DuplicateSeq`] if `(workflow_id, entry.seq)` already exists.
    async fn append_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        entry: JournalEntry,
    ) -> DurableResult<()>;

    /// Read the full ordered journal for `workflow_id`.
    async fn get_journal(&self, workflow_id: &str) -> DurableResult<Vec<JournalEntry>>;

    /// Mark a workflow as `Completed` with `output` if `(worker_id, attempt)` holds an
    /// unexpired lease.
    async fn complete_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        output: Value,
    ) -> DurableResult<()>;

    /// Mark a workflow as `Failed` with `error` (clearing `output`) if `(worker_id, attempt)`
    /// holds an unexpired lease.
    async fn fail_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        error: String,
    ) -> DurableResult<()>;

    /// Transition a workflow to `Suspended`, release its lease, and reset `consecutive_failures`
    /// to `0` if `(worker_id, attempt)` holds an unexpired lease.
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
        attempt: u32,
        reason: SuspendReason,
    ) -> DurableResult<()>;

    /// Cancel a non-terminal workflow. Returns `true` if the workflow was cancelled,
    /// or `false` if it was already in a terminal status.
    async fn cancel_workflow(&self, workflow_id: &str) -> DurableResult<bool>;

    /// Enqueue an external signal for `workflow_id`.
    ///
    /// Returns [`crate::DurableError::WorkflowTerminal`] if the workflow is already in a
    /// terminal status (`Completed`, `Failed`, or `Cancelled`).
    /// If the workflow is currently `Suspended` waiting for `signal_name`, it MUST be
    /// atomically transitioned back to `Pending`.
    async fn send_signal(
        &self,
        workflow_id: &str,
        signal_name: &str,
        payload: Value,
    ) -> DurableResult<()>;

    /// Atomically pop the oldest valid unconsumed signal for `(workflow_id, signal_name)` and
    /// append its corresponding `EntryKind::Signal` journal entry at `seq`, fenced by
    /// `(worker_id, attempt)` and `lease_expires_at > now`.
    ///
    /// If `validate` is `Some(f)` and `f(&payload)` returns `Err(_)`, that malformed signal is
    /// marked consumed (dead-lettered without journaling) and scanning continues to the next
    /// unconsumed signal so a bad signal neither kills the workflow nor blocks subsequent ones.
    ///
    /// Returns `Ok(None)` if no valid unconsumed signal is currently buffered.
    /// Returns [`crate::DurableError::DuplicateSeq`] if `seq` already exists without losing
    /// any unconsumed signal.
    async fn consume_signal_and_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        signal_name: &str,
        seq: u64,
        validate: Option<SignalValidator<'_>>,
    ) -> DurableResult<Option<Value>>;
}
