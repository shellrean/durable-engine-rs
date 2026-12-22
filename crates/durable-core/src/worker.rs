//! Embedded concurrent worker runtime with lease heartbeats and crash recovery.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use serde_json::Value;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::context::WorkflowContext;
use crate::engine::DurableEngine;
use crate::error::DurableError;
use crate::future::{DurableFuture, TurnOutcome};
use crate::storage::Storage;
use crate::types::{ClaimedWorkflow, DEFAULT_QUEUE};

/// Configuration for an embedded durable worker pool.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Unique worker identifier recorded as `lease_owner`.
    pub worker_id: String,
    /// Task queue that this worker claims workflows from (defaults to `"default"`).
    pub queue: String,
    /// Maximum number of workflows executed concurrently by this worker.
    pub concurrency: usize,
    /// Sleep interval when no runnable workflows are found.
    pub poll_interval: Duration,
    /// Lease duration granted when claiming a workflow.
    pub lease_duration: Duration,
    /// Interval at which active leases are renewed in the background.
    pub heartbeat_interval: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: format!("worker-{}", Uuid::new_v4()),
            queue: DEFAULT_QUEUE.to_string(),
            concurrency: 16,
            poll_interval: Duration::from_millis(25),
            lease_duration: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(10),
        }
    }
}

impl WorkerConfig {
    pub fn with_worker_id(mut self, id: impl Into<String>) -> Self {
        self.worker_id = id.into();
        self
    }

    pub fn with_queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency.max(1);
        self
    }

    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    pub fn with_lease_duration(mut self, lease_duration: Duration) -> Self {
        self.lease_duration = lease_duration;
        self
    }

    pub fn with_heartbeat_interval(mut self, heartbeat_interval: Duration) -> Self {
        self.heartbeat_interval = heartbeat_interval;
        self
    }
}

/// Handle controlling a running background worker pool.
pub struct WorkerHandle {
    worker_id: String,
    shutdown_tx: watch::Sender<bool>,
    join_handle: JoinHandle<()>,
}

impl WorkerHandle {
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// Gracefully stop polling for new workflows and wait for all in-flight tasks to finish.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.join_handle.await;
    }

    /// Immediately abort the worker loop without draining in-flight tasks.
    /// Useful for simulating an abrupt process crash in tests.
    pub fn abort(self) {
        let _ = self.shutdown_tx.send(true);
        self.join_handle.abort();
    }
}

pub(crate) fn spawn_worker_loop(engine: DurableEngine, config: WorkerConfig) -> WorkerHandle {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let worker_id = config.worker_id.clone();
    let concurrency = config.concurrency.max(1);
    let semaphore = Arc::new(Semaphore::new(concurrency));

    let join_handle = tokio::spawn(async move {
        info!(
            worker_id = %config.worker_id,
            queue = %config.queue,
            concurrency,
            lease_ms = config.lease_duration.as_millis(),
            heartbeat_ms = config.heartbeat_interval.as_millis(),
            "durable worker started"
        );

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            let permit = tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    continue;
                }
                permit = Arc::clone(&semaphore).acquire_owned() => match permit {
                    Ok(p) => p,
                    Err(_) => break,
                }
            };

            match engine
                .storage
                .claim_next_workflow(
                    &config.worker_id,
                    &config.queue,
                    config.lease_duration,
                    Utc::now(),
                )
                .await
            {
                Ok(Some(claimed)) => {
                    let task_engine = engine.clone();
                    let task_worker_id = config.worker_id.clone();
                    let lease_duration = config.lease_duration;
                    let heartbeat_interval = config.heartbeat_interval;

                    tokio::spawn(async move {
                        let _permit = permit;
                        execute_claimed_workflow(
                            task_engine,
                            claimed,
                            task_worker_id,
                            lease_duration,
                            heartbeat_interval,
                        )
                        .await;
                    });
                }
                Ok(None) => {
                    drop(permit);
                    if wait_or_shutdown(&mut shutdown_rx, config.poll_interval).await {
                        break;
                    }
                }
                Err(err) => {
                    drop(permit);
                    error!(
                        worker_id = %config.worker_id,
                        error = %err,
                        "failed to claim workflow from storage"
                    );
                    if wait_or_shutdown(&mut shutdown_rx, config.poll_interval).await {
                        break;
                    }
                }
            }
        }

        // Wait for all in-flight tasks to release their permits before exiting.
        let _ = semaphore.acquire_many(concurrency as u32).await;
        info!(worker_id = %config.worker_id, "durable worker stopped cleanly");
    });

    WorkerHandle {
        worker_id,
        shutdown_tx,
        join_handle,
    }
}

async fn wait_or_shutdown(shutdown_rx: &mut watch::Receiver<bool>, interval: Duration) -> bool {
    tokio::select! {
        _ = shutdown_rx.changed() => *shutdown_rx.borrow(),
        _ = tokio::time::sleep(interval) => false,
    }
}

pub(crate) async fn execute_claimed_workflow(
    engine: DurableEngine,
    claimed: ClaimedWorkflow,
    worker_id: String,
    lease_duration: Duration,
    heartbeat_interval: Duration,
) {
    let workflow_id = claimed.record.id.clone();
    let workflow_type = claimed.record.workflow_type.clone();
    let input = claimed.record.input.clone();

    let Some(handler) = engine.workflows.get(&workflow_type).cloned() else {
        let msg =
            format!("workflow type '{workflow_type}' is not registered on worker '{worker_id}'");
        error!(workflow_id = %workflow_id, %msg);
        let _ = engine
            .storage
            .fail_workflow(&workflow_id, &worker_id, msg, Utc::now())
            .await;
        return;
    };

    debug!(
        workflow_id = %workflow_id,
        workflow_type = %workflow_type,
        worker_id = %worker_id,
        attempt = claimed.record.attempt,
        journal_len = claimed.journal.len(),
        "executing workflow"
    );

    let ctx = WorkflowContext::new(
        workflow_id.clone(),
        worker_id.clone(),
        Arc::clone(&engine.storage),
        claimed.journal,
        engine.default_retry.clone(),
    );

    let (hb_stop_tx, mut lease_lost_rx, hb_handle) = spawn_heartbeat_task(
        Arc::clone(&engine.storage),
        workflow_id.clone(),
        worker_id.clone(),
        lease_duration,
        heartbeat_interval,
    );

    let workflow_fut = handler(ctx.clone(), input);
    let durable_fut = DurableFuture::new(ctx, workflow_fut);
    let execution = tokio::select! {
        outcome = durable_fut => Some(outcome),
        Ok(_) = lease_lost_rx.wait_for(|lost| *lost) => None,
    };

    let _ = hb_stop_tx.send(true);
    let _ = hb_handle.await;

    let Some(outcome) = execution else {
        warn!(
            workflow_id = %workflow_id,
            worker_id = %worker_id,
            "aborted local workflow execution due to lost lease"
        );
        return;
    };

    commit_turn_outcome(&engine.storage, &workflow_id, &worker_id, outcome).await;
}

fn spawn_heartbeat_task(
    storage: Arc<dyn Storage>,
    workflow_id: String,
    worker_id: String,
    lease_duration: Duration,
    heartbeat_interval: Duration,
) -> (watch::Sender<bool>, watch::Receiver<bool>, JoinHandle<()>) {
    let (lease_lost_tx, lease_lost_rx) = watch::channel(false);
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let interval = heartbeat_interval.max(Duration::from_millis(10));

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = stop_rx.changed() => {
                    if *stop_rx.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(interval) => {
                    match storage
                        .renew_lease(&workflow_id, &worker_id, lease_duration, Utc::now())
                        .await
                    {
                        Ok(true) => {
                            debug!(workflow_id = %workflow_id, worker_id = %worker_id, "lease renewed");
                        }
                        Ok(false) => {
                            warn!(workflow_id = %workflow_id, worker_id = %worker_id, "lease lost during heartbeat");
                            let _ = lease_lost_tx.send(true);
                            break;
                        }
                        Err(err) => {
                            warn!(
                                workflow_id = %workflow_id,
                                worker_id = %worker_id,
                                error = %err,
                                "transient error renewing lease"
                            );
                        }
                    }
                }
            }
        }
    });

    (stop_tx, lease_lost_rx, handle)
}

async fn commit_turn_outcome(
    storage: &Arc<dyn Storage>,
    workflow_id: &str,
    worker_id: &str,
    outcome: TurnOutcome<Value>,
) {
    let now = Utc::now();
    match outcome {
        TurnOutcome::Finished(Ok(output)) => {
            if let Err(err) = storage
                .complete_workflow(workflow_id, worker_id, output, now)
                .await
            {
                log_commit_error("complete", workflow_id, worker_id, err);
            }
        }
        TurnOutcome::Suspended(reason) => {
            debug!(workflow_id = %workflow_id, ?reason, "suspending workflow");
            if let Err(err) = storage
                .suspend_workflow(workflow_id, worker_id, reason, now)
                .await
            {
                log_commit_error("suspend", workflow_id, worker_id, err);
            }
        }
        TurnOutcome::Finished(Err(DurableError::LeaseLost { .. })) => {
            warn!(
                workflow_id = %workflow_id,
                worker_id = %worker_id,
                "workflow execution stopped because lease was lost"
            );
        }
        TurnOutcome::Finished(Err(err)) => {
            warn!(workflow_id = %workflow_id, error = %err, "workflow failed");
            if let Err(storage_err) = storage
                .fail_workflow(workflow_id, worker_id, err.to_string(), now)
                .await
            {
                log_commit_error("fail", workflow_id, worker_id, storage_err);
            }
        }
    }
}

fn log_commit_error(action: &str, workflow_id: &str, worker_id: &str, err: DurableError) {
    if matches!(err, DurableError::LeaseLost { .. }) {
        warn!(
            workflow_id = %workflow_id,
            worker_id = %worker_id,
            action,
            "lease lost before state transition commit"
        );
    } else {
        error!(
            workflow_id = %workflow_id,
            action,
            error = %err,
            "failed to commit workflow state transition"
        );
    }
}
