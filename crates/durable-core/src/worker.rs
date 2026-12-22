//! Embedded concurrent worker runtime with lease heartbeats, panic isolation, and crash recovery.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::{Semaphore, watch};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::context::WorkflowContext;
use crate::engine::DurableEngine;
use crate::error::DurableError;
use crate::future::{CatchUnwind, DurableFuture, TurnOutcome, panic_payload_to_string};
use crate::storage::Storage;
use crate::types::{ClaimedWorkflow, DEFAULT_QUEUE};

/// Default maximum consecutive crash/panic/infra-failure attempts before failing a workflow.
pub const DEFAULT_MAX_WORKFLOW_ATTEMPTS: u32 = 10;

/// Default backoff used when releasing a lease due to unregistered workflow or transient error.
pub const DEFAULT_RELEASE_BACKOFF: Duration = Duration::from_millis(250);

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
    /// Maximum consecutive crash/panic/infra-failure attempts before permanently failing
    /// a workflow (`None` disables the cap). Healthy suspend/resume turns reset the counter.
    pub max_workflow_attempts: Option<u32>,
    /// Maximum time `WorkerHandle::shutdown()` waits for in-flight tasks before aborting them.
    /// `None` waits indefinitely.
    pub shutdown_timeout: Option<Duration>,
    /// Backoff applied when releasing a lease (unregistered workflow type, panic, or transient
    /// storage error).
    pub release_backoff: Duration,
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
            max_workflow_attempts: Some(DEFAULT_MAX_WORKFLOW_ATTEMPTS),
            shutdown_timeout: Some(Duration::from_secs(30)),
            release_backoff: DEFAULT_RELEASE_BACKOFF,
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
        self.concurrency = concurrency.clamp(1, max_supported_concurrency());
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

    pub fn with_max_workflow_attempts(mut self, max_attempts: Option<u32>) -> Self {
        self.max_workflow_attempts = max_attempts.map(|n| n.max(1));
        self
    }

    pub fn with_shutdown_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    pub fn with_release_backoff(mut self, backoff: Duration) -> Self {
        self.release_backoff = backoff;
        self
    }

    /// Validate that configuration values are sensible for production operation.
    pub fn validate(&self) -> Result<(), String> {
        if self.worker_id.trim().is_empty() {
            return Err("worker_id must not be empty".to_string());
        }
        if self.queue.trim().is_empty() {
            return Err("queue must not be empty".to_string());
        }
        if self.concurrency == 0 || self.concurrency > max_supported_concurrency() {
            return Err(format!(
                "concurrency must be between 1 and {}",
                max_supported_concurrency()
            ));
        }
        if self.lease_duration.is_zero() {
            return Err("lease_duration must be non-zero".to_string());
        }
        if self.heartbeat_interval >= self.lease_duration {
            return Err(format!(
                "heartbeat_interval ({:?}) must be strictly less than lease_duration ({:?})",
                self.heartbeat_interval, self.lease_duration
            ));
        }
        Ok(())
    }
}

fn max_supported_concurrency() -> usize {
    (u32::MAX as usize).min(Semaphore::MAX_PERMITS)
}

/// RAII guard that aborts a background task (e.g., lease heartbeat) if dropped unexpectedly.
struct AbortOnDrop(Option<JoinHandle<()>>);

impl AbortOnDrop {
    fn new(handle: JoinHandle<()>) -> Self {
        Self(Some(handle))
    }

    fn disarm(mut self) -> Option<JoinHandle<()>> {
        self.0.take()
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Handle controlling a running background worker pool.
///
/// Dropping a `WorkerHandle` without calling [`Self::shutdown`] or [`Self::abort`]
/// signals the worker loop to stop polling cleanly.
pub struct WorkerHandle {
    worker_id: String,
    shutdown_tx: watch::Sender<bool>,
    join_handle: Option<JoinHandle<()>>,
}

impl WorkerHandle {
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// Gracefully stop polling for new workflows and wait for in-flight tasks to finish
    /// (bounded by [`WorkerConfig::shutdown_timeout`]).
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.await;
        }
    }

    /// Immediately abort the worker loop and all in-flight workflow & heartbeat tasks
    /// without draining. Useful for simulating an abrupt process crash in tests.
    pub fn abort(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self.join_handle.take() {
            handle.abort();
        }
    }
}

impl Drop for WorkerHandle {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

pub(crate) fn spawn_worker_loop(engine: DurableEngine, config: WorkerConfig) -> WorkerHandle {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let worker_id = config.worker_id.clone();
    let concurrency = config.concurrency.clamp(1, max_supported_concurrency());
    let lease_duration = config.lease_duration.max(Duration::from_millis(1));
    let heartbeat_interval = config.heartbeat_interval;
    let max_workflow_attempts = config.max_workflow_attempts.map(|n| n.max(1));
    let shutdown_timeout = config.shutdown_timeout;
    let release_backoff = config.release_backoff;
    let semaphore = Arc::new(Semaphore::new(concurrency));

    if heartbeat_interval >= lease_duration {
        warn!(
            worker_id = %config.worker_id,
            lease_ms = lease_duration.as_millis(),
            heartbeat_ms = heartbeat_interval.as_millis(),
            "heartbeat_interval >= lease_duration; leases will expire before renewal"
        );
    }

    let join_handle = tokio::spawn(async move {
        // Tracking all spawned workflow tasks in a JoinSet ensures dropping the worker loop
        // (via WorkerHandle::abort()) immediately aborts every in-flight workflow & heartbeat.
        let mut tasks = JoinSet::new();

        info!(
            worker_id = %config.worker_id,
            queue = %config.queue,
            concurrency,
            lease_ms = lease_duration.as_millis(),
            heartbeat_ms = heartbeat_interval.as_millis(),
            "durable worker started"
        );

        loop {
            while tasks.try_join_next().is_some() {}

            if *shutdown_rx.borrow() {
                break;
            }

            let permit = tokio::select! {
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                    continue;
                }
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {
                    continue;
                }
                permit = Arc::clone(&semaphore).acquire_owned() => match permit {
                    Ok(p) => p,
                    Err(_) => break,
                }
            };

            match engine
                .storage
                .claim_next_workflow(&config.worker_id, &config.queue, lease_duration)
                .await
            {
                Ok(Some(claimed)) => {
                    let task_engine = engine.clone();
                    let task_worker_id = config.worker_id.clone();

                    tasks.spawn(async move {
                        let _permit = permit;
                        execute_claimed_workflow(
                            task_engine,
                            claimed,
                            task_worker_id,
                            lease_duration,
                            heartbeat_interval,
                            max_workflow_attempts,
                            release_backoff,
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

        // Gracefully drain in-flight tasks, bounded by shutdown_timeout if configured.
        let drain = async { while tasks.join_next().await.is_some() {} };
        if let Some(timeout) = shutdown_timeout {
            if tokio::time::timeout(timeout, drain).await.is_err() {
                warn!(
                    worker_id = %config.worker_id,
                    remaining = tasks.len(),
                    timeout_ms = timeout.as_millis(),
                    "shutdown timeout elapsed; aborting remaining in-flight tasks"
                );
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
            }
        } else {
            drain.await;
        }

        info!(worker_id = %config.worker_id, "durable worker stopped cleanly");
    });

    WorkerHandle {
        worker_id,
        shutdown_tx,
        join_handle: Some(join_handle),
    }
}

async fn wait_or_shutdown(shutdown_rx: &mut watch::Receiver<bool>, interval: Duration) -> bool {
    tokio::select! {
        res = shutdown_rx.changed() => res.is_err() || *shutdown_rx.borrow(),
        _ = tokio::time::sleep(interval) => false,
    }
}

pub(crate) async fn execute_claimed_workflow(
    engine: DurableEngine,
    claimed: ClaimedWorkflow,
    worker_id: String,
    lease_duration: Duration,
    heartbeat_interval: Duration,
    max_workflow_attempts: Option<u32>,
    release_backoff: Duration,
) {
    let workflow_id = claimed.record.id.clone();
    let workflow_type = claimed.record.workflow_type.clone();
    let attempt = claimed.record.attempt;
    let consecutive_failures = claimed.record.consecutive_failures;
    let input = claimed.record.input.clone();

    if let Some(max) = max_workflow_attempts
        && consecutive_failures >= max
    {
        let msg = format!("workflow exceeded maximum consecutive failure attempts ({max})");
        error!(
            workflow_id = %workflow_id,
            attempt,
            consecutive_failures,
            max_workflow_attempts = max,
            "{msg}"
        );
        if let Err(err) = engine
            .storage
            .fail_workflow(&workflow_id, &worker_id, attempt, msg)
            .await
        {
            log_commit_error("fail", &workflow_id, &worker_id, err);
        }
        return;
    }

    let Some(handler) = engine.workflows.get(&workflow_type).cloned() else {
        warn!(
            workflow_id = %workflow_id,
            workflow_type = %workflow_type,
            worker_id = %worker_id,
            attempt,
            "workflow type is not registered on this worker; releasing lease with backoff"
        );
        if let Err(err) = engine
            .storage
            .release_lease(&workflow_id, &worker_id, attempt, release_backoff, false)
            .await
        {
            log_commit_error("release_lease", &workflow_id, &worker_id, err);
        }
        return;
    };

    debug!(
        workflow_id = %workflow_id,
        workflow_type = %workflow_type,
        worker_id = %worker_id,
        attempt,
        consecutive_failures,
        journal_len = claimed.journal.len(),
        "executing workflow"
    );

    let ctx = WorkflowContext::new(
        workflow_id.clone(),
        worker_id.clone(),
        attempt,
        claimed.claimed_at,
        Arc::clone(&engine.storage),
        claimed.journal,
        engine.default_retry.clone(),
    );

    let (hb_stop_tx, mut lease_lost_rx, hb_handle) = spawn_heartbeat_task(
        Arc::clone(&engine.storage),
        workflow_id.clone(),
        worker_id.clone(),
        attempt,
        lease_duration,
        heartbeat_interval,
    );
    let hb_guard = AbortOnDrop::new(hb_handle);

    let workflow_fut =
        match std::panic::catch_unwind(AssertUnwindSafe(|| handler(ctx.clone(), input))) {
            Ok(fut) => fut,
            Err(payload) => {
                let _ = hb_stop_tx.send(true);
                drop(hb_guard);
                handle_workflow_panic(
                    &engine.storage,
                    &workflow_id,
                    &worker_id,
                    attempt,
                    consecutive_failures,
                    max_workflow_attempts,
                    release_backoff,
                    panic_payload_to_string(payload),
                )
                .await;
                return;
            }
        };

    let durable_fut = CatchUnwind(DurableFuture::new(ctx, workflow_fut));
    let execution = tokio::select! {
        outcome = durable_fut => Some(outcome),
        Ok(_) = lease_lost_rx.wait_for(|lost| *lost) => None,
    };

    let _ = hb_stop_tx.send(true);
    if let Some(hb_handle) = hb_guard.disarm() {
        let _ = hb_handle.await;
    }

    let Some(outcome_or_panic) = execution else {
        warn!(
            workflow_id = %workflow_id,
            worker_id = %worker_id,
            attempt,
            "aborted local workflow execution due to lost lease"
        );
        return;
    };

    let outcome = match outcome_or_panic {
        Ok(outcome) => outcome,
        Err(payload) => {
            handle_workflow_panic(
                &engine.storage,
                &workflow_id,
                &worker_id,
                attempt,
                consecutive_failures,
                max_workflow_attempts,
                release_backoff,
                panic_payload_to_string(payload),
            )
            .await;
            return;
        }
    };

    commit_turn_outcome(
        &engine.storage,
        &workflow_id,
        &worker_id,
        attempt,
        release_backoff,
        outcome,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn handle_workflow_panic(
    storage: &Arc<dyn Storage>,
    workflow_id: &str,
    worker_id: &str,
    attempt: u32,
    consecutive_failures: u32,
    max_workflow_attempts: Option<u32>,
    release_backoff: Duration,
    panic_msg: String,
) {
    let next_failures = consecutive_failures.saturating_add(1);
    error!(
        workflow_id = %workflow_id,
        worker_id = %worker_id,
        attempt,
        consecutive_failures = next_failures,
        panic = %panic_msg,
        "workflow execution panicked"
    );

    if let Some(max) = max_workflow_attempts
        && next_failures >= max
    {
        let err_msg =
            format!("workflow panicked ({next_failures}/{max} consecutive failures): {panic_msg}");
        if let Err(err) = storage
            .fail_workflow(workflow_id, worker_id, attempt, err_msg)
            .await
        {
            log_commit_error("fail", workflow_id, worker_id, err);
        }
    } else if let Err(err) = storage
        .release_lease(workflow_id, worker_id, attempt, release_backoff, true)
        .await
    {
        log_commit_error("release_lease", workflow_id, worker_id, err);
    }
}

fn spawn_heartbeat_task(
    storage: Arc<dyn Storage>,
    workflow_id: String,
    worker_id: String,
    attempt: u32,
    lease_duration: Duration,
    heartbeat_interval: Duration,
) -> (watch::Sender<bool>, watch::Receiver<bool>, JoinHandle<()>) {
    let (lease_lost_tx, lease_lost_rx) = watch::channel(false);
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let interval = heartbeat_interval.max(Duration::from_millis(10));

    let handle = tokio::spawn(async move {
        // Conservative local deadline: refreshed using the Instant captured BEFORE each
        // successful renew_lease RPC so network latency never overestimates remaining lease.
        let mut lease_deadline = Instant::now().checked_add(lease_duration);

        loop {
            let now = Instant::now();
            if lease_deadline.is_some_and(|dl| now >= dl) {
                warn!(
                    workflow_id = %workflow_id,
                    worker_id = %worker_id,
                    attempt,
                    "local lease deadline elapsed; aborting local execution"
                );
                let _ = lease_lost_tx.send(true);
                break;
            }

            let next_hb = now.checked_add(interval);
            let sleep_until_instant = match (next_hb, lease_deadline) {
                (Some(h), Some(d)) => h.min(d),
                (Some(h), None) => h,
                (None, Some(d)) => d,
                (None, None) => now,
            };

            tokio::select! {
                res = stop_rx.changed() => {
                    if res.is_err() || *stop_rx.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(sleep_until_instant)) => {
                    let renew_start = Instant::now();
                    if lease_deadline.is_some_and(|dl| renew_start >= dl) {
                        warn!(
                            workflow_id = %workflow_id,
                            worker_id = %worker_id,
                            attempt,
                            "local lease deadline elapsed before heartbeat renewal"
                        );
                        let _ = lease_lost_tx.send(true);
                        break;
                    }

                    let renew_fut =
                        storage.renew_lease(&workflow_id, &worker_id, attempt, lease_duration);
                    let renew_res = tokio::select! {
                        res = stop_rx.changed() => {
                            if res.is_err() || *stop_rx.borrow() {
                                break;
                            }
                            continue;
                        }
                        outcome = async {
                            match lease_deadline {
                                Some(dl) => tokio::time::timeout_at(
                                    tokio::time::Instant::from_std(dl),
                                    renew_fut,
                                )
                                .await
                                .ok(),
                                None => Some(renew_fut.await),
                            }
                        } => match outcome {
                            Some(res) => res,
                            None => {
                                warn!(
                                    workflow_id = %workflow_id,
                                    worker_id = %worker_id,
                                    attempt,
                                    "heartbeat renewal timed out past local lease deadline; aborting local execution"
                                );
                                let _ = lease_lost_tx.send(true);
                                break;
                            }
                        }
                    };

                    match renew_res {
                        Ok(true) => {
                            lease_deadline = renew_start.checked_add(lease_duration);
                            debug!(workflow_id = %workflow_id, worker_id = %worker_id, attempt, "lease renewed");
                        }
                        Ok(false) => {
                            warn!(workflow_id = %workflow_id, worker_id = %worker_id, attempt, "lease lost during heartbeat");
                            let _ = lease_lost_tx.send(true);
                            break;
                        }
                        Err(err) => {
                            warn!(
                                workflow_id = %workflow_id,
                                worker_id = %worker_id,
                                attempt,
                                error = %err,
                                "transient error renewing lease"
                            );
                            if lease_deadline.is_some_and(|dl| Instant::now() >= dl) {
                                warn!(
                                    workflow_id = %workflow_id,
                                    worker_id = %worker_id,
                                    attempt,
                                    "local lease deadline elapsed during transient heartbeat errors"
                                );
                                let _ = lease_lost_tx.send(true);
                                break;
                            }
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
    attempt: u32,
    release_backoff: Duration,
    outcome: TurnOutcome<Value>,
) {
    match outcome {
        TurnOutcome::Finished(Ok(output)) => {
            if let Err(err) = storage
                .complete_workflow(workflow_id, worker_id, attempt, output)
                .await
            {
                log_commit_error("complete", workflow_id, worker_id, err);
            }
        }
        TurnOutcome::Suspended(reason) => {
            debug!(workflow_id = %workflow_id, ?reason, "suspending workflow");
            if let Err(err) = storage
                .suspend_workflow(workflow_id, worker_id, attempt, reason)
                .await
            {
                log_commit_error("suspend", workflow_id, worker_id, err);
            }
        }
        TurnOutcome::ReachedHistoryEnd { .. } => {
            unreachable!("ReachedHistoryEnd is only produced in offline replay mode");
        }
        TurnOutcome::Finished(Err(DurableError::LeaseLost { .. })) => {
            warn!(
                workflow_id = %workflow_id,
                worker_id = %worker_id,
                attempt,
                "workflow execution stopped because lease was lost"
            );
        }
        TurnOutcome::Finished(Err(err)) if err.is_retryable_infra() => {
            warn!(
                workflow_id = %workflow_id,
                worker_id = %worker_id,
                attempt,
                error = %err,
                "transient infrastructure error during workflow turn; releasing lease for retry"
            );
            if let Err(release_err) = storage
                .release_lease(workflow_id, worker_id, attempt, release_backoff, true)
                .await
            {
                log_commit_error("release_lease", workflow_id, worker_id, release_err);
            }
        }
        TurnOutcome::Finished(Err(err)) => {
            warn!(workflow_id = %workflow_id, error = %err, "workflow failed");
            if let Err(storage_err) = storage
                .fail_workflow(workflow_id, worker_id, attempt, err.to_string())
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
