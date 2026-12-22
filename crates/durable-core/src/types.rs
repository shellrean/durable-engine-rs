use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Lifecycle status of a workflow instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowStatus {
    /// Queued and ready to be claimed by a worker.
    Pending,
    /// Actively leased and executing on a worker.
    Running,
    /// Parked waiting on a durable timer or external signal without holding a worker slot.
    Suspended,
    /// Finished successfully with an output payload.
    Completed,
    /// Terminated permanently with an error message.
    Failed,
    /// Explicitly cancelled before completion.
    Cancelled,
}

impl WorkflowStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            WorkflowStatus::Pending => "pending",
            WorkflowStatus::Running => "running",
            WorkflowStatus::Suspended => "suspended",
            WorkflowStatus::Completed => "completed",
            WorkflowStatus::Failed => "failed",
            WorkflowStatus::Cancelled => "cancelled",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "pending" => Some(WorkflowStatus::Pending),
            "running" => Some(WorkflowStatus::Running),
            "suspended" => Some(WorkflowStatus::Suspended),
            "completed" => Some(WorkflowStatus::Completed),
            "failed" => Some(WorkflowStatus::Failed),
            "cancelled" => Some(WorkflowStatus::Cancelled),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            WorkflowStatus::Completed | WorkflowStatus::Failed | WorkflowStatus::Cancelled
        )
    }
}

impl std::fmt::Display for WorkflowStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reason why a workflow suspended its execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SuspendReason {
    /// Waiting until the deterministic timestamp `wake_at`.
    Timer { wake_at: DateTime<Utc> },
    /// Waiting until an external signal with `name` is delivered.
    Signal { name: String },
    /// Waiting for an external signal `name`, or until `wake_at` elapses (whichever comes first).
    SignalOrTimer {
        name: String,
        wake_at: DateTime<Utc>,
    },
}

/// Default task queue name used when a workflow or worker does not specify one.
pub const DEFAULT_QUEUE: &str = "default";

/// Persisted metadata and current state of a workflow execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowRecord {
    pub id: String,
    pub workflow_type: String,
    pub queue: String,
    pub input: Value,
    pub status: WorkflowStatus,
    pub output: Option<Value>,
    pub error: Option<String>,
    pub wake_at: Option<DateTime<Utc>>,
    pub waiting_signal: Option<String>,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// Monotonic claim counter serving as a fencing token for lease-checked mutations.
    pub attempt: u32,
    /// Number of consecutive claims that ended in a crash, panic, or failure-counted
    /// lease release. Reset to `0` whenever a turn suspends cleanly.
    #[serde(default)]
    pub consecutive_failures: u32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl WorkflowRecord {
    /// Create a new `Pending` workflow record on [`DEFAULT_QUEUE`].
    pub fn new(id: String, workflow_type: String, input: Value, now: DateTime<Utc>) -> Self {
        Self::new_on_queue(id, workflow_type, DEFAULT_QUEUE.to_string(), input, now)
    }

    /// Create a new `Pending` workflow record targeting a specific task `queue`.
    pub fn new_on_queue(
        id: String,
        workflow_type: String,
        queue: String,
        input: Value,
        now: DateTime<Utc>,
    ) -> Self {
        Self {
            id,
            workflow_type,
            queue,
            input,
            status: WorkflowStatus::Pending,
            output: None,
            error: None,
            wake_at: None,
            waiting_signal: None,
            lease_owner: None,
            lease_expires_at: None,
            attempt: 0,
            consecutive_failures: 0,
            created_at: now,
            updated_at: now,
        }
    }
}

/// Recorded outcome of a durable step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", content = "data", rename_all = "snake_case")]
pub enum StepOutcome {
    Ok(Value),
    Err(String),
}

/// Discriminated entry in a workflow's append-only execution journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EntryKind {
    /// Result of a durable step/activity.
    Step { name: String, outcome: StepOutcome },
    /// Durable timer with its deterministic wake timestamp.
    Timer {
        name: String,
        fire_at: DateTime<Utc>,
    },
    /// External signal consumed by the workflow.
    Signal { name: String, payload: Value },
    /// Recorded when a `wait_signal_timeout` expired before a signal arrived.
    Timeout { name: String },
    /// Deterministic side effect such as `ctx.now()` or `ctx.uuid()`.
    SideEffect { name: String, value: Value },
    /// Workflow versioning marker recorded by `WorkflowContext::patched`.
    Patch { id: String },
}

impl EntryKind {
    /// Short human-readable descriptor used in non-determinism diagnostics.
    pub fn descriptor(&self) -> String {
        match self {
            EntryKind::Step { name, .. } => format!("step:{name}"),
            EntryKind::Timer { name, .. } => format!("timer:{name}"),
            EntryKind::Signal { name, .. } => format!("signal:{name}"),
            EntryKind::Timeout { name } => format!("timeout:{name}"),
            EntryKind::SideEffect { name, .. } => format!("side_effect:{name}"),
            EntryKind::Patch { id } => format!("patch:{id}"),
        }
    }
}

/// Single append-only record in a workflow's execution history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalEntry {
    pub workflow_id: String,
    pub seq: u64,
    pub kind: EntryKind,
    pub created_at: DateTime<Utc>,
}

/// Queued external signal targeted at a workflow instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalRecord {
    pub id: i64,
    pub workflow_id: String,
    pub name: String,
    pub payload: Value,
    pub consumed: bool,
    pub created_at: DateTime<Utc>,
}

/// Workflow record bundled with its full journal and authoritative claim timestamp.
#[derive(Debug, Clone)]
pub struct ClaimedWorkflow {
    pub record: WorkflowRecord,
    pub journal: Vec<JournalEntry>,
    /// Authoritative storage timestamp recorded when this workflow was claimed.
    pub claimed_at: DateTime<Utc>,
}

/// Query parameters for paginated workflow listing.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListWorkflowsQuery {
    pub status: Option<WorkflowStatus>,
    pub queue: Option<String>,
    /// Case-insensitive substring filter matching `id`, `workflow_type`, or `queue`.
    pub search: Option<String>,
    /// Maximum records to return (`0` uses [`Self::DEFAULT_LIMIT`]; capped at [`Self::MAX_LIMIT`]).
    pub limit: u32,
    /// Number of matching records to skip.
    pub offset: u64,
}

impl ListWorkflowsQuery {
    pub const DEFAULT_LIMIT: u32 = 50;
    pub const MAX_LIMIT: u32 = 500;

    pub fn new() -> Self {
        Self {
            status: None,
            queue: None,
            search: None,
            limit: Self::DEFAULT_LIMIT,
            offset: 0,
        }
    }

    pub fn effective_limit(&self) -> u32 {
        if self.limit == 0 {
            Self::DEFAULT_LIMIT
        } else {
            self.limit.min(Self::MAX_LIMIT)
        }
    }
}

/// Paginated page of workflow records returned by [`crate::Storage::list_workflows_page`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListWorkflowsPage {
    pub workflows: Vec<WorkflowRecord>,
    pub total: u64,
    pub has_more: bool,
}

/// Lightweight aggregate workflow counts by status and discovered task queues.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowSummary {
    pub total: u64,
    pub pending: u64,
    pub running: u64,
    pub suspended: u64,
    pub completed: u64,
    pub failed: u64,
    pub cancelled: u64,
    pub queues: Vec<String>,
}
