//! Deterministic execution context and replay engine for durable workflows.

use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::error::{DurableError, DurableResult, StepResult};
use crate::retry::RetryPolicy;
use crate::storage::Storage;
use crate::types::{EntryKind, JournalEntry, StepOutcome, SuspendReason};

type StepMarker<Fut, T> = PhantomData<fn() -> (Fut, T)>;

struct ReplayState {
    journal: Vec<JournalEntry>,
    cursor: u64,
}

#[derive(Default)]
struct PollTracker {
    /// Count of real async I/O operations (step closures, storage calls, retry backoffs)
    /// currently in flight.
    in_flight_io: usize,
    /// Durable wait recorded right before parking via `std::future::pending()`.
    pending_suspend: Option<SuspendReason>,
}

struct ContextInner {
    workflow_id: String,
    worker_id: String,
    storage: Arc<dyn Storage>,
    state: Mutex<ReplayState>,
    tracker: Mutex<PollTracker>,
    default_retry: RetryPolicy,
}

/// RAII guard that increments `in_flight_io` on creation and decrements it on drop.
struct IoGuard {
    inner: Arc<ContextInner>,
}

impl Drop for IoGuard {
    fn drop(&mut self) {
        if let Ok(mut tracker) = self.inner.tracker.lock() {
            tracker.in_flight_io = tracker.in_flight_io.saturating_sub(1);
        }
    }
}

/// Execution context passed into every durable workflow function.
///
/// Route all side effects, timers, signal waits, timestamps, and UUIDs through
/// `WorkflowContext` so that replaying a workflow after a crash or suspension produces
/// identical results without re-executing completed side effects.
#[derive(Clone)]
pub struct WorkflowContext {
    inner: Arc<ContextInner>,
}

impl WorkflowContext {
    pub(crate) fn new(
        workflow_id: String,
        worker_id: String,
        storage: Arc<dyn Storage>,
        journal: Vec<JournalEntry>,
        default_retry: RetryPolicy,
    ) -> Self {
        Self {
            inner: Arc::new(ContextInner {
                workflow_id,
                worker_id,
                storage,
                state: Mutex::new(ReplayState { journal, cursor: 0 }),
                tracker: Mutex::new(PollTracker::default()),
                default_retry,
            }),
        }
    }

    /// Unique identifier of the running workflow instance.
    pub fn workflow_id(&self) -> &str {
        &self.inner.workflow_id
    }

    /// Identifier of the worker currently holding the lease for this run.
    pub fn worker_id(&self) -> &str {
        &self.inner.worker_id
    }

    /// Number of journal entries replayed or recorded so far in this turn.
    pub fn cursor(&self) -> u64 {
        self.inner.state.lock().unwrap().cursor
    }

    /// Execute a durable step (activity) returning [`StepResult<T>`].
    ///
    /// On first execution, `f` runs with retry/backoff and its serialized outcome is
    /// persisted to the workflow journal. On replay, the persisted outcome is returned
    /// immediately without invoking `f`.
    ///
    /// Await directly for the engine's default [`RetryPolicy`], or chain `.retry(...)` /
    /// `.no_retry()`.
    pub fn step<'a, F, Fut, T>(
        &'a self,
        name: impl Into<String>,
        f: F,
    ) -> StepBuilder<'a, F, Fut, T>
    where
        F: FnMut() -> Fut + Send + 'a,
        Fut: Future<Output = StepResult<T>> + Send + 'a,
        T: Serialize + DeserializeOwned + Send + 'static,
    {
        StepBuilder {
            ctx: self,
            name: name.into(),
            policy: self.inner.default_retry.clone(),
            f,
            _marker: PhantomData,
        }
    }

    /// Durably sleep for `duration`.
    ///
    /// The wake timestamp (`Utc::now() + duration`) is recorded in the journal on first
    /// execution. If `fire_at` is in the future, this future parks via `Poll::Pending`
    /// and is intercepted by the worker runtime to suspend the workflow without holding
    /// a worker slot.
    pub async fn sleep(&self, name: impl Into<String>, duration: Duration) -> DurableResult<()> {
        let fire_at = self.resolve_or_record_timer(name.into(), duration).await?;
        if Utc::now() < fire_at {
            self.park_suspended(SuspendReason::Timer { wake_at: fire_at })
                .await;
        }
        Ok(())
    }

    /// Wait durably for an external signal named `signal_name`.
    ///
    /// If a signal has already been delivered (buffered), it is consumed and journaled
    /// atomically. Otherwise this future parks via `Poll::Pending` and the worker suspends
    /// the workflow until a matching signal is delivered.
    pub async fn wait_signal<T>(&self, signal_name: impl Into<String>) -> DurableResult<T>
    where
        T: DeserializeOwned,
    {
        let signal_name = signal_name.into();
        let expected = format!("signal:{signal_name}");

        if let Some((seq, entry)) = self.try_replay_next()? {
            return match entry.kind {
                EntryKind::Signal {
                    name: recorded,
                    payload,
                } if recorded == signal_name => {
                    debug!(workflow_id = %self.inner.workflow_id, seq, signal = %signal_name, "replayed durable signal");
                    Ok(serde_json::from_value(payload)?)
                }
                other => Err(self.non_determinism(seq, expected, &other)),
            };
        }

        if let Some(payload) = self.try_consume_signal(&signal_name).await? {
            return Ok(serde_json::from_value(payload)?);
        }

        self.park_suspended(SuspendReason::Signal { name: signal_name })
            .await;
    }

    /// Wait durably for an external signal `signal_name`, or time out after `timeout`.
    ///
    /// Returns `Ok(Some(payload))` if a signal arrived before the deadline, or `Ok(None)`
    /// if the durable timer elapsed first. Both outcomes are persisted to the journal so
    /// subsequent replays always observe the exact same result even if a late signal arrives.
    pub async fn wait_signal_timeout<T>(
        &self,
        signal_name: impl Into<String>,
        timeout: Duration,
    ) -> DurableResult<Option<T>>
    where
        T: DeserializeOwned,
    {
        let signal_name = signal_name.into();
        let timer_name = format!("signal_timeout:{signal_name}");
        let fire_at = self.resolve_or_record_timer(timer_name, timeout).await?;

        let expected = format!("signal_or_timeout:{signal_name}");
        if let Some((seq, entry)) = self.try_replay_next()? {
            return match entry.kind {
                EntryKind::Signal {
                    name: recorded,
                    payload,
                } if recorded == signal_name => {
                    debug!(workflow_id = %self.inner.workflow_id, seq, signal = %signal_name, "replayed durable signal");
                    Ok(Some(serde_json::from_value(payload)?))
                }
                EntryKind::Timeout { name: recorded } if recorded == signal_name => {
                    debug!(workflow_id = %self.inner.workflow_id, seq, signal = %signal_name, "replayed signal timeout");
                    Ok(None)
                }
                other => Err(self.non_determinism(seq, expected, &other)),
            };
        }

        if let Some(payload) = self.try_consume_signal(&signal_name).await? {
            return Ok(Some(serde_json::from_value(payload)?));
        }

        if Utc::now() >= fire_at {
            self.commit_new_entry(EntryKind::Timeout { name: signal_name })
                .await?;
            return Ok(None);
        }

        self.park_suspended(SuspendReason::SignalOrTimer {
            name: signal_name,
            wake_at: fire_at,
        })
        .await;
    }

    /// Durable current UTC timestamp that replays identically across crashes.
    pub async fn now(&self) -> DurableResult<DateTime<Utc>> {
        self.side_effect("clock:now", Utc::now).await
    }

    /// Durable v4 UUID generator that replays identically across crashes.
    pub async fn uuid(&self) -> DurableResult<Uuid> {
        self.side_effect("uuid:v4", Uuid::new_v4).await
    }

    /// Record any deterministic-on-replay synchronous side effect (e.g., clock or random seed).
    pub async fn side_effect<T, F>(&self, name: impl Into<String>, f: F) -> DurableResult<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> T,
    {
        let name = name.into();
        let expected = format!("side_effect:{name}");

        if let Some((seq, entry)) = self.try_replay_next()? {
            return match entry.kind {
                EntryKind::SideEffect {
                    name: recorded,
                    value,
                } if recorded == name => Ok(serde_json::from_value(value)?),
                other => Err(self.non_determinism(seq, expected, &other)),
            };
        }

        let value = f();
        let json = serde_json::to_value(&value)?;
        self.commit_new_entry(EntryKind::SideEffect { name, value: json })
            .await?;
        Ok(value)
    }

    pub(crate) async fn execute_step<'a, F, Fut, T>(
        &self,
        name: String,
        policy: RetryPolicy,
        mut f: F,
    ) -> DurableResult<T>
    where
        F: FnMut() -> Fut + Send + 'a,
        Fut: Future<Output = StepResult<T>> + Send + 'a,
        T: Serialize + DeserializeOwned + Send + 'static,
    {
        let expected = format!("step:{name}");

        if let Some((seq, entry)) = self.try_replay_next()? {
            return match entry.kind {
                EntryKind::Step {
                    name: recorded,
                    outcome,
                } if recorded == name => {
                    debug!(workflow_id = %self.inner.workflow_id, seq, step = %name, "replayed durable step");
                    match outcome {
                        StepOutcome::Ok(val) => Ok(serde_json::from_value(val)?),
                        StepOutcome::Err(msg) => {
                            Err(DurableError::StepFailed { name, message: msg })
                        }
                    }
                }
                other => Err(self.non_determinism(seq, expected, &other)),
            };
        }

        let outcome = self.run_with_retries(&name, &policy, &mut f).await;
        match outcome {
            Ok(val) => {
                let json = serde_json::to_value(&val)?;
                self.commit_new_entry(EntryKind::Step {
                    name,
                    outcome: StepOutcome::Ok(json),
                })
                .await?;
                Ok(val)
            }
            Err(message) => {
                self.commit_new_entry(EntryKind::Step {
                    name: name.clone(),
                    outcome: StepOutcome::Err(message.clone()),
                })
                .await?;
                Err(DurableError::StepFailed { name, message })
            }
        }
    }

    async fn run_with_retries<'a, F, Fut, T>(
        &self,
        step_name: &str,
        policy: &RetryPolicy,
        f: &mut F,
    ) -> Result<T, String>
    where
        F: FnMut() -> Fut + Send + 'a,
        Fut: Future<Output = StepResult<T>> + Send + 'a,
    {
        let _io = self.enter_io();
        let max_attempts = policy.max_attempts.max(1);
        let mut last_error = String::new();

        for attempt in 1..=max_attempts {
            match f().await {
                Ok(val) => return Ok(val),
                Err(step_err) => {
                    last_error = step_err.message.clone();
                    if !step_err.retryable || attempt >= max_attempts {
                        break;
                    }
                    let delay = policy.delay_for_attempt(attempt);
                    warn!(
                        workflow_id = %self.inner.workflow_id,
                        step = %step_name,
                        attempt,
                        max_attempts,
                        delay_ms = delay.as_millis(),
                        error = %step_err.message,
                        "step attempt failed; retrying with backoff"
                    );
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                }
            }
        }

        Err(last_error)
    }

    async fn resolve_or_record_timer(
        &self,
        name: String,
        duration: Duration,
    ) -> DurableResult<DateTime<Utc>> {
        let expected = format!("timer:{name}");

        if let Some((seq, entry)) = self.try_replay_next()? {
            return match entry.kind {
                EntryKind::Timer {
                    name: recorded,
                    fire_at,
                } if recorded == name => {
                    debug!(workflow_id = %self.inner.workflow_id, seq, timer = %name, "replayed durable timer");
                    Ok(fire_at)
                }
                other => Err(self.non_determinism(seq, expected, &other)),
            };
        }

        let now = Utc::now();
        let delta = chrono::Duration::from_std(duration)
            .map_err(|e| DurableError::Custom(format!("invalid sleep duration: {e}")))?;
        let fire_at = now + delta;

        self.commit_new_entry_at(EntryKind::Timer { name, fire_at }, now)
            .await?;
        Ok(fire_at)
    }

    async fn try_consume_signal(&self, signal_name: &str) -> DurableResult<Option<Value>> {
        let seq = self.next_seq()?;
        let now = Utc::now();

        let maybe_payload = {
            let _io = self.enter_io();
            self.inner
                .storage
                .consume_signal_and_journal(
                    &self.inner.workflow_id,
                    &self.inner.worker_id,
                    signal_name,
                    seq,
                    now,
                )
                .await?
        };

        if let Some(payload) = maybe_payload {
            self.push_local_entry(JournalEntry {
                workflow_id: self.inner.workflow_id.clone(),
                seq,
                kind: EntryKind::Signal {
                    name: signal_name.to_string(),
                    payload: payload.clone(),
                },
                created_at: now,
            })?;
            return Ok(Some(payload));
        }

        Ok(None)
    }

    async fn park_suspended(&self, reason: SuspendReason) -> ! {
        {
            let mut tracker = self.inner.tracker.lock().unwrap();
            tracker.pending_suspend = Some(reason);
        }
        std::future::pending::<()>().await;
        unreachable!("suspended durable future must never complete")
    }

    fn enter_io(&self) -> IoGuard {
        let mut tracker = self.inner.tracker.lock().unwrap();
        tracker.in_flight_io += 1;
        IoGuard {
            inner: Arc::clone(&self.inner),
        }
    }

    pub(crate) fn take_ready_suspend(&self) -> Option<SuspendReason> {
        let mut tracker = self.inner.tracker.lock().unwrap();
        if tracker.in_flight_io == 0 {
            tracker.pending_suspend.take()
        } else {
            None
        }
    }

    fn non_determinism(&self, seq: u64, expected: String, found: &EntryKind) -> DurableError {
        DurableError::NonDeterminism {
            workflow_id: self.inner.workflow_id.clone(),
            seq,
            expected,
            found: found.descriptor(),
        }
    }

    fn try_replay_next(&self) -> DurableResult<Option<(u64, JournalEntry)>> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|e| DurableError::Storage(format!("replay state lock poisoned: {e}")))?;

        let idx = state.cursor as usize;
        if idx < state.journal.len() {
            let entry = state.journal[idx].clone();
            let seq = state.cursor;
            state.cursor += 1;
            Ok(Some((seq, entry)))
        } else {
            Ok(None)
        }
    }

    fn next_seq(&self) -> DurableResult<u64> {
        let state = self
            .inner
            .state
            .lock()
            .map_err(|e| DurableError::Storage(format!("replay state lock poisoned: {e}")))?;
        Ok(state.cursor)
    }

    async fn commit_new_entry(&self, kind: EntryKind) -> DurableResult<()> {
        self.commit_new_entry_at(kind, Utc::now()).await
    }

    async fn commit_new_entry_at(
        &self,
        kind: EntryKind,
        created_at: DateTime<Utc>,
    ) -> DurableResult<()> {
        let entry = JournalEntry {
            workflow_id: self.inner.workflow_id.clone(),
            seq: self.next_seq()?,
            kind,
            created_at,
        };
        {
            let _io = self.enter_io();
            self.inner
                .storage
                .append_journal(
                    &self.inner.workflow_id,
                    &self.inner.worker_id,
                    entry.clone(),
                )
                .await?;
        }
        self.push_local_entry(entry)
    }

    fn push_local_entry(&self, entry: JournalEntry) -> DurableResult<()> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|e| DurableError::Storage(format!("replay state lock poisoned: {e}")))?;
        state.journal.push(entry);
        state.cursor += 1;
        Ok(())
    }
}

/// Fluent builder for configuring and awaiting a durable step.
pub struct StepBuilder<'a, F, Fut, T> {
    ctx: &'a WorkflowContext,
    name: String,
    policy: RetryPolicy,
    f: F,
    _marker: StepMarker<Fut, T>,
}

impl<'a, F, Fut, T> StepBuilder<'a, F, Fut, T> {
    /// Override the [`RetryPolicy`] used for this step.
    pub fn retry(mut self, policy: RetryPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Disable retries for this step (`max_attempts = 1`).
    pub fn no_retry(mut self) -> Self {
        self.policy = RetryPolicy::none();
        self
    }
}

impl<'a, F, Fut, T> IntoFuture for StepBuilder<'a, F, Fut, T>
where
    F: FnMut() -> Fut + Send + 'a,
    Fut: Future<Output = StepResult<T>> + Send + 'a,
    T: Serialize + DeserializeOwned + Send + 'static,
{
    type Output = DurableResult<T>;
    type IntoFuture = Pin<Box<dyn Future<Output = DurableResult<T>> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        let ctx = self.ctx;
        let name = self.name;
        let policy = self.policy;
        let f = self.f;
        Box::pin(async move { ctx.execute_step(name, policy, f).await })
    }
}
