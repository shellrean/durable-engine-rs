use thiserror::Error;

use crate::types::WorkflowStatus;

/// Result type used across durable-engine workflow and client APIs.
pub type DurableResult<T> = Result<T, DurableError>;

/// Result type returned by durable step closures.
pub type StepResult<T> = Result<T, StepError>;

/// Error returned by user-provided step closures.
#[derive(Debug, Clone, Error)]
#[error("{message}")]
pub struct StepError {
    pub message: String,
    pub retryable: bool,
}

impl StepError {
    /// Create a retryable error (retried according to [`crate::RetryPolicy`]).
    pub fn retryable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: true,
        }
    }

    /// Create a terminal (non-retryable) error that immediately fails the step.
    pub fn terminal(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
        }
    }

    /// Wrap any displayable error as a retryable [`StepError`].
    pub fn from_err<E: std::fmt::Display>(err: E) -> Self {
        Self::retryable(err.to_string())
    }

    /// Wrap any displayable error as a non-retryable [`StepError`].
    pub fn terminal_err<E: std::fmt::Display>(err: E) -> Self {
        Self::terminal(err.to_string())
    }
}

impl From<String> for StepError {
    fn from(message: String) -> Self {
        Self::retryable(message)
    }
}

impl From<&str> for StepError {
    fn from(message: &str) -> Self {
        Self::retryable(message)
    }
}

impl From<std::io::Error> for StepError {
    fn from(err: std::io::Error) -> Self {
        Self::retryable(err.to_string())
    }
}

impl From<serde_json::Error> for StepError {
    fn from(err: serde_json::Error) -> Self {
        Self::terminal(err.to_string())
    }
}

/// Core error type for the durable execution engine.
#[derive(Debug, Error)]
pub enum DurableError {
    /// Step exhausted retries or returned a terminal failure.
    #[error("step '{name}' failed: {message}")]
    StepFailed { name: String, message: String },

    /// Workflow code diverged from its persisted execution journal during replay.
    #[error(
        "non-determinism detected in workflow '{workflow_id}' at seq {seq}: expected {expected}, found {found}"
    )]
    NonDeterminism {
        workflow_id: String,
        seq: u64,
        expected: String,
        found: String,
    },

    /// Worker lost its lease (fenced out by expiration, attempt mismatch, or another worker).
    #[error("lease lost for workflow '{workflow_id}' by worker '{worker_id}'")]
    LeaseLost {
        workflow_id: String,
        worker_id: String,
    },

    /// Attempted to append a journal entry at a sequence number that already exists.
    #[error("duplicate journal sequence {seq} for workflow '{workflow_id}'")]
    DuplicateSeq { workflow_id: String, seq: u64 },

    /// Operation is invalid because the workflow has already reached a terminal status.
    #[error("workflow '{workflow_id}' is already in terminal status '{status}'")]
    WorkflowTerminal {
        workflow_id: String,
        status: WorkflowStatus,
    },

    /// Workflow instance was not found in storage.
    #[error("workflow '{0}' not found")]
    WorkflowNotFound(String),

    /// Workflow instance with the same ID already exists.
    #[error("workflow '{0}' already exists")]
    WorkflowAlreadyExists(String),

    /// Workflow type has not been registered on the engine.
    #[error("workflow type '{0}' is not registered")]
    WorkflowNotRegistered(String),

    /// Workflow finished in `Failed` status.
    #[error("workflow failed: {0}")]
    WorkflowFailed(String),

    /// Workflow was cancelled.
    #[error("workflow '{0}' was cancelled")]
    WorkflowCancelled(String),

    /// Waiting for a workflow result timed out.
    #[error("timed out waiting for workflow '{0}'")]
    Timeout(String),

    /// Serialization/deserialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Underlying storage error.
    #[error("storage error: {0}")]
    Storage(String),

    /// Arbitrary workflow-level application error.
    #[error("{0}")]
    Custom(String),
}

impl DurableError {
    /// Returns `true` if this error represents an internal runtime control-flow interruption
    /// (lost lease, non-determinism, or duplicate sequence) that must propagate to the runtime
    /// rather than be treated as a business error.
    pub fn is_control_flow(&self) -> bool {
        matches!(
            self,
            DurableError::LeaseLost { .. }
                | DurableError::NonDeterminism { .. }
                | DurableError::DuplicateSeq { .. }
        )
    }

    /// Returns `true` if this error represents a transient infrastructure error (such as a
    /// temporary database outage) that should release the lease for retry rather than
    /// permanently failing the workflow.
    pub fn is_retryable_infra(&self) -> bool {
        matches!(self, DurableError::Storage(_))
    }

    /// Returns `true` if this error is an engine/infrastructure error rather than a workflow
    /// business error.
    pub fn is_runtime_error(&self) -> bool {
        self.is_control_flow() || self.is_retryable_infra()
    }

    /// Returns `true` if the error is a business/step failure that a workflow may handle.
    pub fn is_business_error(&self) -> bool {
        !self.is_runtime_error()
    }
}
