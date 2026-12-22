use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tracing::warn;
use uuid::Uuid;

use crate::context::WorkflowContext;
use crate::error::{DurableError, DurableResult};
use crate::replayer::{ReplayMode, ReplayOutcome, Replayer, WorkflowHistory};
use crate::retry::RetryPolicy;
use crate::storage::Storage;
use crate::types::{
    ClaimedWorkflow, DEFAULT_QUEUE, JournalEntry, ListWorkflowsPage, ListWorkflowsQuery,
    WorkflowRecord, WorkflowStatus, WorkflowSummary,
};
use crate::worker::{
    DEFAULT_MAX_WORKFLOW_ATTEMPTS, DEFAULT_RELEASE_BACKOFF, WorkerConfig, WorkerHandle,
    execute_claimed_workflow, spawn_worker_loop,
};
use crate::workflow::Workflow;

pub(crate) type BoxedWorkflowFn = Arc<
    dyn Fn(WorkflowContext, Value) -> Pin<Box<dyn Future<Output = DurableResult<Value>> + Send>>
        + Send
        + Sync,
>;

/// Builder for configuring and constructing a [`DurableEngine`].
pub struct DurableEngineBuilder {
    storage: Arc<dyn Storage>,
    workflows: HashMap<String, BoxedWorkflowFn>,
    default_retry: RetryPolicy,
}

impl DurableEngineBuilder {
    pub fn new<S: Storage>(storage: S) -> Self {
        Self {
            storage: Arc::new(storage),
            workflows: HashMap::new(),
            default_retry: RetryPolicy::default(),
        }
    }

    pub fn from_arc(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            workflows: HashMap::new(),
            default_retry: RetryPolicy::default(),
        }
    }

    /// Set the default [`RetryPolicy`] used by `ctx.step(...)` when not overridden.
    pub fn default_retry(mut self, policy: RetryPolicy) -> Self {
        self.default_retry = policy;
        self
    }

    /// Register a strongly-typed [`Workflow`] struct (supports dependency injection).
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
        if self.workflows.insert(W::NAME.to_string(), boxed).is_some() {
            warn!(workflow_type = %W::NAME, "overwriting previously registered workflow");
        }
        self
    }

    /// Register an inline closure-based durable workflow under `workflow_type`.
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
        if self.workflows.insert(name.clone(), boxed).is_some() {
            warn!(workflow_type = %name, "overwriting previously registered workflow");
        }
        self
    }

    pub fn build(self) -> DurableEngine {
        DurableEngine {
            storage: self.storage,
            workflows: Arc::new(self.workflows),
            default_retry: self.default_retry,
        }
    }
}

/// Strongly-typed handle to a running or completed workflow instance.
pub struct WorkflowHandle<Out> {
    engine: DurableEngine,
    id: String,
    _output: PhantomData<fn() -> Out>,
}

impl<Out> Clone for WorkflowHandle<Out> {
    fn clone(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            id: self.id.clone(),
            _output: PhantomData,
        }
    }
}

impl<Out> WorkflowHandle<Out> {
    /// Workflow instance ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Deliver an external signal to this workflow.
    pub async fn send_signal<P: Serialize>(
        &self,
        signal_name: &str,
        payload: P,
    ) -> DurableResult<()> {
        self.engine
            .send_signal(&self.id, signal_name, payload)
            .await
    }

    /// Cancel this workflow if it has not reached a terminal state.
    pub async fn cancel(&self) -> DurableResult<bool> {
        self.engine.cancel_workflow(&self.id).await
    }

    /// Fetch the latest [`WorkflowRecord`] from storage.
    pub async fn record(&self) -> DurableResult<Option<WorkflowRecord>> {
        self.engine.get_workflow(&self.id).await
    }

    /// Fetch the persisted execution journal for this workflow.
    pub async fn journal(&self) -> DurableResult<Vec<JournalEntry>> {
        self.engine.get_journal(&self.id).await
    }
}

impl<Out: DeserializeOwned> WorkflowHandle<Out> {
    /// Poll storage until this workflow completes, fails, is cancelled, or `timeout` elapses.
    pub async fn wait(&self, timeout: Duration) -> DurableResult<Out> {
        self.engine.wait_for_result(&self.id, timeout).await
    }
}

/// Embedded durable execution engine.
///
/// Cheap to clone (`Arc`-backed) so it can be shared across HTTP handlers, background
/// tasks, and multiple worker pools.
#[derive(Clone)]
pub struct DurableEngine {
    pub(crate) storage: Arc<dyn Storage>,
    pub(crate) workflows: Arc<HashMap<String, BoxedWorkflowFn>>,
    pub(crate) default_retry: RetryPolicy,
}

impl DurableEngine {
    /// Create a [`DurableEngineBuilder`] backed by `storage`.
    pub fn builder<S: Storage>(storage: S) -> DurableEngineBuilder {
        DurableEngineBuilder::new(storage)
    }

    /// Create a [`DurableEngineBuilder`] from a shared `Arc<dyn Storage>`.
    pub fn builder_with_arc(storage: Arc<dyn Storage>) -> DurableEngineBuilder {
        DurableEngineBuilder::from_arc(storage)
    }

    /// Access the underlying storage backend.
    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    /// Start a strongly-typed [`Workflow`] with a generated UUID v4 identifier.
    pub async fn start<W: Workflow>(
        &self,
        input: W::Input,
    ) -> DurableResult<WorkflowHandle<W::Output>> {
        let id = Uuid::new_v4().to_string();
        self.start_with_id::<W>(id, input).await
    }

    /// Start a strongly-typed [`Workflow`] with a caller-supplied idempotency key (`workflow_id`)
    /// on its declared [`Workflow::QUEUE`].
    pub async fn start_with_id<W: Workflow>(
        &self,
        workflow_id: impl Into<String>,
        input: W::Input,
    ) -> DurableResult<WorkflowHandle<W::Output>> {
        self.start_with_id_on_queue::<W>(workflow_id, W::QUEUE, input)
            .await
    }

    /// Start a strongly-typed [`Workflow`] targeting an explicit task `queue`.
    pub async fn start_on_queue<W: Workflow>(
        &self,
        queue: &str,
        input: W::Input,
    ) -> DurableResult<WorkflowHandle<W::Output>> {
        let id = Uuid::new_v4().to_string();
        self.start_with_id_on_queue::<W>(id, queue, input).await
    }

    /// Start a strongly-typed [`Workflow`] with an explicit `workflow_id` and task `queue`.
    pub async fn start_with_id_on_queue<W: Workflow>(
        &self,
        workflow_id: impl Into<String>,
        queue: &str,
        input: W::Input,
    ) -> DurableResult<WorkflowHandle<W::Output>> {
        let id = self
            .start_by_name_with_id_on_queue(workflow_id, W::NAME, queue, input)
            .await?;
        Ok(self.handle::<W>(id))
    }

    /// Construct a typed [`WorkflowHandle`] for an existing workflow ID.
    pub fn handle<W: Workflow>(&self, workflow_id: impl Into<String>) -> WorkflowHandle<W::Output> {
        WorkflowHandle {
            engine: self.clone(),
            id: workflow_id.into(),
            _output: PhantomData,
        }
    }

    /// Start a workflow registered by name (`register_fn`) on [`DEFAULT_QUEUE`].
    pub async fn start_by_name<In: Serialize>(
        &self,
        workflow_type: &str,
        input: In,
    ) -> DurableResult<String> {
        let id = Uuid::new_v4().to_string();
        self.start_by_name_with_id(id, workflow_type, input).await
    }

    /// Start a workflow registered by name on [`DEFAULT_QUEUE`] with an explicit `workflow_id`.
    ///
    /// Returns [`DurableError::WorkflowAlreadyExists`] if the ID is already taken.
    pub async fn start_by_name_with_id<In: Serialize>(
        &self,
        workflow_id: impl Into<String>,
        workflow_type: &str,
        input: In,
    ) -> DurableResult<String> {
        self.start_by_name_with_id_on_queue(workflow_id, workflow_type, DEFAULT_QUEUE, input)
            .await
    }

    /// Start a workflow registered by name on an explicit task `queue` with an explicit `workflow_id`.
    ///
    /// Returns [`DurableError::WorkflowAlreadyExists`] if the ID is already taken.
    pub async fn start_by_name_with_id_on_queue<In: Serialize>(
        &self,
        workflow_id: impl Into<String>,
        workflow_type: &str,
        queue: &str,
        input: In,
    ) -> DurableResult<String> {
        if !self.workflows.contains_key(workflow_type) {
            return Err(DurableError::WorkflowNotRegistered(
                workflow_type.to_string(),
            ));
        }

        let workflow_id = workflow_id.into();
        let raw_input = serde_json::to_value(input)?;
        // Timestamps are stamped authoritatively by `Storage::create_workflow`.
        let record = WorkflowRecord::new_on_queue(
            workflow_id.clone(),
            workflow_type.to_string(),
            queue.to_string(),
            raw_input,
            Utc::now(),
        );
        self.storage.create_workflow(record).await?;
        Ok(workflow_id)
    }

    /// Deliver a durable signal to a workflow instance.
    ///
    /// Returns [`DurableError::WorkflowTerminal`] if the workflow is already in a terminal state.
    pub async fn send_signal<P: Serialize>(
        &self,
        workflow_id: &str,
        signal_name: &str,
        payload: P,
    ) -> DurableResult<()> {
        let raw_payload = serde_json::to_value(payload)?;
        self.storage
            .send_signal(workflow_id, signal_name, raw_payload)
            .await
    }

    /// Cancel a non-terminal workflow. Returns `true` if transitioned to `Cancelled`.
    pub async fn cancel_workflow(&self, workflow_id: &str) -> DurableResult<bool> {
        self.storage.cancel_workflow(workflow_id).await
    }

    /// Inspect a workflow record by ID.
    pub async fn get_workflow(&self, workflow_id: &str) -> DurableResult<Option<WorkflowRecord>> {
        self.storage.get_workflow(workflow_id).await
    }

    /// Inspect the append-only execution journal for a workflow.
    pub async fn get_journal(&self, workflow_id: &str) -> DurableResult<Vec<JournalEntry>> {
        self.storage.get_journal(workflow_id).await
    }

    /// List up to [`ListWorkflowsQuery::MAX_LIMIT`] workflow records, optionally filtered by
    /// [`WorkflowStatus`].
    pub async fn list_workflows(
        &self,
        status: Option<WorkflowStatus>,
    ) -> DurableResult<Vec<WorkflowRecord>> {
        self.storage.list_workflows(status).await
    }

    /// Paginated, filtered listing of workflows ordered by `(updated_at DESC, id DESC)`.
    pub async fn list_workflows_page(
        &self,
        query: &ListWorkflowsQuery,
    ) -> DurableResult<ListWorkflowsPage> {
        self.storage.list_workflows_page(query).await
    }

    /// Lightweight aggregate counts by status and discovered task queues.
    pub async fn workflow_summary(&self) -> DurableResult<WorkflowSummary> {
        self.storage.workflow_summary().await
    }

    /// Poll storage with adaptive backoff (`20ms..=250ms`) until `workflow_id` reaches a
    /// terminal status or `timeout` elapses.
    pub async fn wait_for_result<Out: DeserializeOwned>(
        &self,
        workflow_id: &str,
        timeout: Duration,
    ) -> DurableResult<Out> {
        const MIN_POLL: Duration = Duration::from_millis(20);
        const MAX_POLL: Duration = Duration::from_millis(250);

        let deadline = Instant::now().checked_add(timeout);
        let mut poll_interval = MIN_POLL;

        loop {
            let record = self
                .storage
                .get_workflow(workflow_id)
                .await?
                .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;

            match record.status {
                WorkflowStatus::Completed => {
                    let output = record.output.unwrap_or(Value::Null);
                    return Ok(serde_json::from_value(output)?);
                }
                WorkflowStatus::Failed => {
                    return Err(DurableError::WorkflowFailed(
                        record
                            .error
                            .unwrap_or_else(|| "unknown workflow error".to_string()),
                    ));
                }
                WorkflowStatus::Cancelled => {
                    return Err(DurableError::WorkflowCancelled(workflow_id.to_string()));
                }
                WorkflowStatus::Pending | WorkflowStatus::Running | WorkflowStatus::Suspended => {
                    let sleep_for = match deadline {
                        Some(dl) => {
                            let now = Instant::now();
                            if now >= dl {
                                return Err(DurableError::Timeout(workflow_id.to_string()));
                            }
                            poll_interval.min(dl.saturating_duration_since(now))
                        }
                        None => poll_interval,
                    };
                    tokio::time::sleep(sleep_for).await;
                    poll_interval = poll_interval.saturating_mul(2).min(MAX_POLL);
                }
            }
        }
    }

    /// Spawn an embedded background worker pool that claims, executes, heartbeats,
    /// and recovers workflows concurrently.
    pub fn spawn_worker(&self, config: WorkerConfig) -> WorkerHandle {
        spawn_worker_loop(self.clone(), config)
    }

    /// Build a [`Replayer`] pre-populated with all workflows registered on this engine.
    pub fn replayer(&self) -> Replayer {
        Replayer::from_workflows(Arc::clone(&self.workflows))
    }

    /// Replay a recorded [`WorkflowHistory`] snapshot offline against this engine's registered
    /// workflows without executing live step closures or writing to storage.
    pub async fn replay_history(
        &self,
        history: &WorkflowHistory,
        mode: ReplayMode,
    ) -> DurableResult<ReplayOutcome> {
        self.replayer().replay(history, mode).await
    }

    /// Replay a typed [`Workflow`]'s recorded journal offline without executing live step
    /// closures or writing to storage.
    pub async fn replay_journal<W: Workflow>(
        &self,
        input: &W::Input,
        journal: Vec<JournalEntry>,
        mode: ReplayMode,
    ) -> DurableResult<ReplayOutcome> {
        self.replayer()
            .replay_journal::<W>(input, journal, mode)
            .await
    }

    /// Claim and execute at most one runnable workflow on [`DEFAULT_QUEUE`] inline.
    pub async fn run_once(
        &self,
        worker_id: &str,
        lease_duration: Duration,
        heartbeat_interval: Duration,
    ) -> DurableResult<bool> {
        self.run_once_on_queue(worker_id, DEFAULT_QUEUE, lease_duration, heartbeat_interval)
            .await
    }

    /// Claim and execute at most one runnable workflow from `queue` inline.
    pub async fn run_once_on_queue(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
        heartbeat_interval: Duration,
    ) -> DurableResult<bool> {
        let Some(claimed) = self
            .storage
            .claim_next_workflow(worker_id, queue, lease_duration)
            .await?
        else {
            return Ok(false);
        };

        self.run_claimed(
            claimed,
            worker_id.to_string(),
            lease_duration,
            heartbeat_interval,
        )
        .await;
        Ok(true)
    }

    pub(crate) async fn run_claimed(
        &self,
        claimed: ClaimedWorkflow,
        worker_id: String,
        lease_duration: Duration,
        heartbeat_interval: Duration,
    ) {
        execute_claimed_workflow(
            self.clone(),
            claimed,
            worker_id,
            lease_duration,
            heartbeat_interval,
            Some(DEFAULT_MAX_WORKFLOW_ATTEMPTS),
            DEFAULT_RELEASE_BACKOFF,
        )
        .await;
    }
}
