//! Deterministic execution context and replay engine for durable workflows.

use std::collections::HashMap;
use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::error::{DurableError, DurableResult, StepResult};
use crate::replayer::ReplayMode;
use crate::retry::RetryPolicy;
use crate::storage::Storage;
use crate::types::{EntryKind, JournalEntry, StepOutcome, SuspendReason};

type StepMarker<Fut, T> = PhantomData<fn() -> (Fut, T)>;

struct ReplayState {
    journal: Vec<JournalEntry>,
    cursor: u64,
    patches: HashMap<String, bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExecutionMode {
    Live,
    Replay {
        mode: ReplayMode,
        explicit_clock: bool,
    },
}

#[derive(Clone)]
enum FatalError {
    LeaseLost {
        workflow_id: String,
        worker_id: String,
    },
    NonDeterminism {
        workflow_id: String,
        seq: u64,
        expected: String,
        found: String,
    },
    DuplicateSeq {
        workflow_id: String,
        seq: u64,
    },
    Storage(String),
}

impl FatalError {
    fn from_durable(err: &DurableError) -> Option<Self> {
        match err {
            DurableError::LeaseLost {
                workflow_id,
                worker_id,
            } => Some(Self::LeaseLost {
                workflow_id: workflow_id.clone(),
                worker_id: worker_id.clone(),
            }),
            DurableError::NonDeterminism {
                workflow_id,
                seq,
                expected,
                found,
            } => Some(Self::NonDeterminism {
                workflow_id: workflow_id.clone(),
                seq: *seq,
                expected: expected.clone(),
                found: found.clone(),
            }),
            DurableError::DuplicateSeq { workflow_id, seq } => Some(Self::DuplicateSeq {
                workflow_id: workflow_id.clone(),
                seq: *seq,
            }),
            DurableError::Storage(msg) => Some(Self::Storage(msg.clone())),
            _ => None,
        }
    }

    fn to_durable(&self) -> DurableError {
        match self {
            Self::LeaseLost {
                workflow_id,
                worker_id,
            } => DurableError::LeaseLost {
                workflow_id: workflow_id.clone(),
                worker_id: worker_id.clone(),
            },
            Self::NonDeterminism {
                workflow_id,
                seq,
                expected,
                found,
            } => DurableError::NonDeterminism {
                workflow_id: workflow_id.clone(),
                seq: *seq,
                expected: expected.clone(),
                found: found.clone(),
            },
            Self::DuplicateSeq { workflow_id, seq } => DurableError::DuplicateSeq {
                workflow_id: workflow_id.clone(),
                seq: *seq,
            },
            Self::Storage(msg) => DurableError::Storage(msg.clone()),
        }
    }
}

#[derive(Default)]
struct PollTracker {
    /// Count of real async I/O operations (step closures, storage calls, retry backoffs)
    /// currently in flight.
    in_flight_io: usize,
    /// Monotonic token identifying each parked suspension so dropping a cancelled
    /// wait branch clears only its own pending suspend.
    next_suspend_token: u64,
    /// Durable wait recorded right before parking via `std::future::pending()`.
    pending_suspend: Option<(u64, SuspendReason)>,
    /// Recorded in partial replay mode when execution reaches the end of the journal
    /// and attempts the next unrecorded live operation.
    history_end: Option<(usize, String)>,
    /// Sticky runtime/infrastructure error that cannot be swallowed by user code.
    fatal_error: Option<FatalError>,
}

struct ContextInner {
    workflow_id: String,
    worker_id: String,
    attempt: u32,
    claimed_at: DateTime<Utc>,
    claimed_instant: Instant,
    mode: ExecutionMode,
    storage: Arc<dyn Storage>,
    /// Serializes journal-advancing operations so concurrent polls on a cloned
    /// `WorkflowContext` (e.g., `tokio::join!`) cannot race on `seq` / `cursor`.
    op_lock: tokio::sync::Mutex<()>,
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
        let mut tracker = self.inner.tracker.lock().unwrap_or_else(|e| e.into_inner());
        tracker.in_flight_io = tracker.in_flight_io.saturating_sub(1);
    }
}

/// RAII guard that clears `pending_suspend` if a parked durable wait future is dropped
/// (e.g., a losing branch of `tokio::select!`) before `DurableFuture` consumes it.
struct SuspendGuard {
    inner: Arc<ContextInner>,
    token: u64,
}

impl Drop for SuspendGuard {
    fn drop(&mut self) {
        let mut tracker = self.inner.tracker.lock().unwrap_or_else(|e| e.into_inner());
        if tracker
            .pending_suspend
            .as_ref()
            .is_some_and(|(tok, _)| *tok == self.token)
        {
            tracker.pending_suspend = None;
        }
    }
}

/// Execution context passed into every durable workflow function.
///
/// Route all side effects, timers, signal waits, timestamps, and UUIDs through
/// `WorkflowContext` so that replaying a workflow after a crash or suspension produces
/// identical results without re-executing completed side effects.
///
/// Note: Durable operations are serialized sequentially against the workflow's journal
/// cursor. Do not invoke `WorkflowContext` methods recursively from inside a `ctx.step`
/// closure.
#[derive(Clone)]
pub struct WorkflowContext {
    inner: Arc<ContextInner>,
}

impl WorkflowContext {
    pub(crate) fn new(
        workflow_id: String,
        worker_id: String,
        attempt: u32,
        claimed_at: DateTime<Utc>,
        storage: Arc<dyn Storage>,
        journal: Vec<JournalEntry>,
        default_retry: RetryPolicy,
    ) -> Self {
        Self::with_mode(
            workflow_id,
            worker_id,
            attempt,
            claimed_at,
            ExecutionMode::Live,
            storage,
            journal,
            default_retry,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_mode(
        workflow_id: String,
        worker_id: String,
        attempt: u32,
        claimed_at: DateTime<Utc>,
        mode: ExecutionMode,
        storage: Arc<dyn Storage>,
        journal: Vec<JournalEntry>,
        default_retry: RetryPolicy,
    ) -> Self {
        Self {
            inner: Arc::new(ContextInner {
                workflow_id,
                worker_id,
                attempt,
                claimed_at,
                claimed_instant: Instant::now(),
                mode,
                storage,
                op_lock: tokio::sync::Mutex::new(()),
                state: Mutex::new(ReplayState {
                    journal,
                    cursor: 0,
                    patches: HashMap::new(),
                }),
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

    /// Monotonic claim/fencing attempt number for this turn.
    pub fn attempt(&self) -> u32 {
        self.inner.attempt
    }

    /// Number of journal entries replayed or recorded so far in this turn.
    pub fn cursor(&self) -> u64 {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .cursor
    }

    /// Authoritative current timestamp anchored to the storage backend's `claimed_at`
    /// clock and advanced monotonically via `Instant::elapsed()`.
    fn server_now(&self) -> DateTime<Utc> {
        let elapsed = chrono::Duration::from_std(self.inner.claimed_instant.elapsed())
            .unwrap_or_else(|_| chrono::Duration::zero());
        self.inner
            .claimed_at
            .checked_add_signed(elapsed)
            .unwrap_or_else(Utc::now)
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
    /// The wake timestamp (`server_now + duration`) is recorded in the journal on first
    /// execution. If `fire_at` is in the future, this future parks via `Poll::Pending`
    /// and is intercepted by the worker runtime to suspend the workflow without holding
    /// a worker slot.
    pub async fn sleep(&self, name: impl Into<String>, duration: Duration) -> DurableResult<()> {
        let name = name.into();
        let (fire_at, should_suspend) = {
            let _op = self.inner.op_lock.lock().await;
            self.check_fatal_error()?;
            let fire_at = match self
                .resolve_or_record_timer_locked(name.clone(), duration)
                .await?
            {
                Some(fire_at) => fire_at,
                None => {
                    drop(_op);
                    self.park_history_end(format!("timer:{name}")).await;
                }
            };
            let should_suspend = self.timer_should_suspend(fire_at)?;
            (fire_at, should_suspend)
        };
        if should_suspend {
            self.park_suspended(SuspendReason::Timer { wake_at: fire_at })
                .await;
        }
        Ok(())
    }

    /// Wait durably for an external signal named `signal_name`.
    ///
    /// If a valid signal has already been delivered (buffered), it is consumed and journaled
    /// atomically. Malformed signal payloads that fail deserialization into `T` are discarded
    /// with a warning without failing the workflow or polluting the journal. Otherwise this
    /// future parks via `Poll::Pending` and the worker suspends the workflow until a matching
    /// signal is delivered.
    pub async fn wait_signal<T>(&self, signal_name: impl Into<String>) -> DurableResult<T>
    where
        T: DeserializeOwned,
    {
        let signal_name = signal_name.into();
        let expected = format!("signal:{signal_name}");

        {
            let _op = self.inner.op_lock.lock().await;
            self.check_fatal_error()?;

            if let Some(val) = self.try_replay_with(&expected, |seq, kind| match kind {
                EntryKind::Signal {
                    name: recorded,
                    payload,
                } if *recorded == signal_name => {
                    debug!(workflow_id = %self.inner.workflow_id, seq, signal = %signal_name, "replayed durable signal");
                    Some(serde_json::from_value(payload.clone()).map_err(DurableError::from))
                }
                _ => None,
            })? {
                return Ok(val);
            }

            match self.inner.mode {
                ExecutionMode::Live => {
                    if let Some(val) = self.try_consume_signal_locked::<T>(&signal_name).await? {
                        return Ok(val);
                    }
                }
                ExecutionMode::Replay {
                    mode: ReplayMode::Strict,
                    ..
                } => {
                    return Err(self.replay_end_non_determinism(&expected)?);
                }
                ExecutionMode::Replay {
                    mode: ReplayMode::Partial,
                    ..
                } => {
                    // A suspended workflow waiting on `wait_signal` has no trailing journal
                    // entry, so partial replay surfaces `ReplayOutcome::Suspended(Signal)`.
                }
            }
        }

        self.park_suspended(SuspendReason::Signal { name: signal_name })
            .await;
    }

    /// Wait durably for an external signal `signal_name`, or time out after `timeout`.
    ///
    /// Returns `Ok(Some(payload))` if a valid signal arrived before the deadline, or `Ok(None)`
    /// if the durable timer elapsed first. If a valid signal is already buffered on first
    /// execution, it is consumed directly without recording an unnecessary timer entry.
    /// Both fast-path and timer-suspended histories replay deterministically.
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

        let fire_at = {
            let _op = self.inner.op_lock.lock().await;
            self.check_fatal_error()?;

            enum FirstEntry<T> {
                FastSignal(T),
                Timer(DateTime<Utc>),
            }

            let expected_first = format!("timer:{timer_name} or signal:{signal_name}");
            let first = self.try_replay_with(&expected_first, |seq, kind| match kind {
                EntryKind::Signal {
                    name: recorded,
                    payload,
                } if *recorded == signal_name => {
                    debug!(workflow_id = %self.inner.workflow_id, seq, signal = %signal_name, "replayed fast-path durable signal");
                    Some(
                        serde_json::from_value::<T>(payload.clone())
                            .map(FirstEntry::FastSignal)
                            .map_err(DurableError::from),
                    )
                }
                EntryKind::Timer {
                    name: recorded,
                    fire_at,
                } if *recorded == timer_name => {
                    debug!(workflow_id = %self.inner.workflow_id, seq, timer = %timer_name, "replayed durable signal timeout timer");
                    Some(Ok(FirstEntry::Timer(*fire_at)))
                }
                _ => None,
            })?;

            match first {
                Some(FirstEntry::FastSignal(val)) => return Ok(Some(val)),
                Some(FirstEntry::Timer(fire_at)) => {
                    // Slow-path replay: check next journal entry for Signal or Timeout.
                    let expected_outcome = format!("signal_or_timeout:{signal_name}");
                    if let Some(outcome) =
                        self.try_replay_with(&expected_outcome, |seq, kind| match kind {
                            EntryKind::Signal {
                                name: recorded,
                                payload,
                            } if *recorded == signal_name => {
                                debug!(workflow_id = %self.inner.workflow_id, seq, signal = %signal_name, "replayed durable signal");
                                Some(
                                    serde_json::from_value::<T>(payload.clone())
                                        .map(Some)
                                        .map_err(DurableError::from),
                                )
                            }
                            EntryKind::Timeout { name: recorded } if *recorded == signal_name => {
                                debug!(workflow_id = %self.inner.workflow_id, seq, signal = %signal_name, "replayed signal timeout");
                                Some(Ok(None))
                            }
                            _ => None,
                        })?
                    {
                        return Ok(outcome);
                    }

                    // Woke up from suspension: check signal first, then deadline.
                    match self.inner.mode {
                        ExecutionMode::Live => {
                            if let Some(val) =
                                self.try_consume_signal_locked::<T>(&signal_name).await?
                            {
                                return Ok(Some(val));
                            }

                            if self.server_now() >= fire_at {
                                self.commit_new_entry_locked(EntryKind::Timeout {
                                    name: signal_name,
                                })
                                .await?;
                                return Ok(None);
                            }

                            fire_at
                        }
                        ExecutionMode::Replay {
                            mode: ReplayMode::Strict,
                            ..
                        } => {
                            return Err(self.replay_end_non_determinism(&expected_outcome)?);
                        }
                        ExecutionMode::Replay {
                            mode: ReplayMode::Partial,
                            explicit_clock,
                        } => {
                            if explicit_clock && self.server_now() >= fire_at {
                                drop(_op);
                                self.park_history_end(format!("timeout:{signal_name}"))
                                    .await;
                            }
                            fire_at
                        }
                    }
                }
                None => {
                    match self.inner.mode {
                        ExecutionMode::Live => {
                            // First live execution: fast-path check for an already-buffered valid signal.
                            if let Some(val) =
                                self.try_consume_signal_locked::<T>(&signal_name).await?
                            {
                                return Ok(Some(val));
                            }

                            // No signal buffered yet: record the deterministic deadline timer.
                            let fire_at = self.record_new_timer_locked(timer_name, timeout).await?;

                            if self.server_now() >= fire_at {
                                self.commit_new_entry_locked(EntryKind::Timeout {
                                    name: signal_name,
                                })
                                .await?;
                                return Ok(None);
                            }

                            fire_at
                        }
                        ExecutionMode::Replay {
                            mode: ReplayMode::Strict,
                            ..
                        } => {
                            return Err(self.replay_end_non_determinism(&expected_first)?);
                        }
                        ExecutionMode::Replay {
                            mode: ReplayMode::Partial,
                            ..
                        } => {
                            drop(_op);
                            self.park_history_end(format!("timer:{timer_name}")).await;
                        }
                    }
                }
            }
        };

        self.park_suspended(SuspendReason::SignalOrTimer {
            name: signal_name,
            wake_at: fire_at,
        })
        .await;
    }

    /// Durable current UTC timestamp (anchored to storage time) that replays identically
    /// across crashes.
    pub async fn now(&self) -> DurableResult<DateTime<Utc>> {
        let now = self.server_now();
        self.side_effect("clock:now", move || now).await
    }

    /// Durable v4 UUID generator that replays identically across crashes.
    pub async fn uuid(&self) -> DurableResult<Uuid> {
        self.side_effect("uuid:v4", Uuid::new_v4).await
    }

    /// Check whether a workflow code patch `id` is enabled for this execution, enabling safe
    /// zero-downtime evolution of long-running workflows without triggering
    /// [`DurableError::NonDeterminism`].
    ///
    /// # 3-Phase Evolution Lifecycle
    /// 1. **Introduce (`patched`)**: Branch new vs. legacy logic on `if ctx.patched("id").await?`.
    ///    - In-flight workflows recorded before the patch replay `Ok(false)` (without advancing
    ///      the journal cursor) and continue along the legacy branch.
    ///    - New workflows (and workflows reaching this point for the first time) record an
    ///      [`EntryKind::Patch`] marker and take the `true` branch.
    /// 2. **Deprecate (`deprecate_patch`)**: Once all pre-patch workflows have finished, remove
    ///    the legacy `else` branch and call [`Self::deprecate_patch`] instead.
    /// 3. **Remove**: Once all workflows containing the `Patch` marker have finished, remove
    ///    the `deprecate_patch` call completely.
    ///
    /// Repeated calls with the same `id` within a single workflow execution are memoized and
    /// return the same decision without writing duplicate markers.
    pub async fn patched(&self, id: &str) -> DurableResult<bool> {
        let _op = self.inner.op_lock.lock().await;
        self.check_fatal_error()?;

        {
            let mut state = self.lock_state()?;
            if let Some(&decision) = state.patches.get(id) {
                return Ok(decision);
            }

            let idx = state.cursor as usize;
            if idx < state.journal.len() {
                let seq = state.cursor;
                let entry = &state.journal[idx];
                if entry.seq != seq {
                    let err = DurableError::NonDeterminism {
                        workflow_id: self.inner.workflow_id.clone(),
                        seq,
                        expected: format!("seq:{seq} (patch:{id})"),
                        found: format!("seq:{} ({})", entry.seq, entry.kind.descriptor()),
                    };
                    self.record_fatal(&err);
                    return Err(err);
                }

                if matches!(&entry.kind, EntryKind::Patch { id: recorded } if recorded == id) {
                    state.cursor += 1;
                    state.patches.insert(id.to_owned(), true);
                    debug!(
                        workflow_id = %self.inner.workflow_id,
                        seq,
                        patch = %id,
                        "replayed workflow patch marker (enabled)"
                    );
                    return Ok(true);
                }

                // Older workflow history recorded before this patch existed: keep cursor intact.
                state.patches.insert(id.to_owned(), false);
                debug!(
                    workflow_id = %self.inner.workflow_id,
                    seq,
                    patch = %id,
                    "replaying pre-patch workflow history (disabled)"
                );
                return Ok(false);
            }
        }

        // Frontier (`cursor == journal.len()`): live execution writes the patch marker.
        match self.inner.mode {
            ExecutionMode::Live => {
                self.commit_new_entry_locked(EntryKind::Patch { id: id.to_owned() })
                    .await?;
                self.lock_state()?.patches.insert(id.to_owned(), true);
                Ok(true)
            }
            ExecutionMode::Replay {
                mode: ReplayMode::Strict,
                ..
            } => {
                // Completed history ended without this patch marker -> legacy branch.
                self.lock_state()?.patches.insert(id.to_owned(), false);
                Ok(false)
            }
            ExecutionMode::Replay {
                mode: ReplayMode::Partial,
                ..
            } => {
                drop(_op);
                self.park_history_end(format!("patch:{id}")).await;
            }
        }
    }

    /// Consume an optional legacy [`EntryKind::Patch`] marker for `id` during Phase 2 of
    /// workflow versioning without writing new markers on live executions.
    ///
    /// Once all workflows started before [`Self::patched`] have completed, replace
    /// `if ctx.patched(id).await? { new } else { old }` with `ctx.deprecate_patch(id).await?; new`.
    /// Existing histories with the `Patch` marker advance past it cleanly, while new runs write
    /// no marker so the call can later be deleted once all marked histories finish.
    pub async fn deprecate_patch(&self, id: &str) -> DurableResult<()> {
        let _op = self.inner.op_lock.lock().await;
        self.check_fatal_error()?;

        let mut state = self.lock_state()?;
        if state.patches.contains_key(id) {
            return Ok(());
        }

        let idx = state.cursor as usize;
        if idx < state.journal.len() {
            let seq = state.cursor;
            let entry = &state.journal[idx];
            if entry.seq != seq {
                let err = DurableError::NonDeterminism {
                    workflow_id: self.inner.workflow_id.clone(),
                    seq,
                    expected: format!("seq:{seq} (deprecated patch:{id})"),
                    found: format!("seq:{} ({})", entry.seq, entry.kind.descriptor()),
                };
                self.record_fatal(&err);
                return Err(err);
            }

            if matches!(&entry.kind, EntryKind::Patch { id: recorded } if recorded == id) {
                state.cursor += 1;
                debug!(
                    workflow_id = %self.inner.workflow_id,
                    seq,
                    patch = %id,
                    "consumed deprecated workflow patch marker"
                );
            }
        }

        state.patches.insert(id.to_owned(), true);
        Ok(())
    }

    /// Record any deterministic-on-replay synchronous side effect (e.g., clock or random seed).
    pub async fn side_effect<T, F>(&self, name: impl Into<String>, f: F) -> DurableResult<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> T,
    {
        let _op = self.inner.op_lock.lock().await;
        self.check_fatal_error()?;

        let name = name.into();
        let expected = format!("side_effect:{name}");

        if let Some(val) = self.try_replay_with(&expected, |_seq, kind| match kind {
            EntryKind::SideEffect {
                name: recorded,
                value,
            } if *recorded == name => {
                Some(serde_json::from_value(value.clone()).map_err(DurableError::from))
            }
            _ => None,
        })? {
            return Ok(val);
        }

        match self.inner.mode {
            ExecutionMode::Live => {
                let value = f();
                let json = serde_json::to_value(&value)?;
                self.commit_new_entry_locked(EntryKind::SideEffect { name, value: json })
                    .await?;
                Ok(value)
            }
            ExecutionMode::Replay {
                mode: ReplayMode::Strict,
                ..
            } => Err(self.replay_end_non_determinism(&expected)?),
            ExecutionMode::Replay {
                mode: ReplayMode::Partial,
                ..
            } => {
                drop(_op);
                self.park_history_end(expected).await;
            }
        }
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
        let _op = self.inner.op_lock.lock().await;
        self.check_fatal_error()?;

        let expected = format!("step:{name}");

        if let Some(val) = self.try_replay_with(&expected, |seq, kind| match kind {
            EntryKind::Step {
                name: recorded,
                outcome,
            } if *recorded == name => {
                debug!(workflow_id = %self.inner.workflow_id, seq, step = %name, "replayed durable step");
                let res = match outcome {
                    StepOutcome::Ok(val) => serde_json::from_value(val.clone()).map_err(DurableError::from),
                    StepOutcome::Err(msg) => Err(DurableError::StepFailed {
                        name: name.clone(),
                        message: msg.clone(),
                    }),
                };
                Some(res)
            }
            _ => None,
        })? {
            return Ok(val);
        }

        match self.inner.mode {
            ExecutionMode::Live => {
                let outcome = self.run_with_retries(&name, &policy, &mut f).await;
                match outcome {
                    Ok(val) => {
                        let json = serde_json::to_value(&val)?;
                        self.commit_new_entry_locked(EntryKind::Step {
                            name,
                            outcome: StepOutcome::Ok(json),
                        })
                        .await?;
                        Ok(val)
                    }
                    Err(message) => {
                        self.commit_new_entry_locked(EntryKind::Step {
                            name: name.clone(),
                            outcome: StepOutcome::Err(message.clone()),
                        })
                        .await?;
                        Err(DurableError::StepFailed { name, message })
                    }
                }
            }
            ExecutionMode::Replay {
                mode: ReplayMode::Strict,
                ..
            } => Err(self.replay_end_non_determinism(&expected)?),
            ExecutionMode::Replay {
                mode: ReplayMode::Partial,
                ..
            } => {
                drop(_op);
                self.park_history_end(expected).await;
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

    async fn resolve_or_record_timer_locked(
        &self,
        name: String,
        duration: Duration,
    ) -> DurableResult<Option<DateTime<Utc>>> {
        let expected = format!("timer:{name}");

        if let Some(fire_at) = self.try_replay_with(&expected, |seq, kind| match kind {
            EntryKind::Timer {
                name: recorded,
                fire_at,
            } if *recorded == name => {
                debug!(workflow_id = %self.inner.workflow_id, seq, timer = %name, "replayed durable timer");
                Some(Ok(*fire_at))
            }
            _ => None,
        })? {
            return Ok(Some(fire_at));
        }

        match self.inner.mode {
            ExecutionMode::Live => Ok(Some(self.record_new_timer_locked(name, duration).await?)),
            ExecutionMode::Replay {
                mode: ReplayMode::Strict,
                ..
            } => Err(self.replay_end_non_determinism(&expected)?),
            ExecutionMode::Replay {
                mode: ReplayMode::Partial,
                ..
            } => Ok(None),
        }
    }

    fn timer_should_suspend(&self, fire_at: DateTime<Utc>) -> DurableResult<bool> {
        match self.inner.mode {
            ExecutionMode::Live => Ok(self.server_now() < fire_at),
            ExecutionMode::Replay {
                mode: ReplayMode::Strict,
                explicit_clock,
            } => {
                if explicit_clock {
                    Ok(self.server_now() < fire_at)
                } else {
                    // In Strict replay without an explicit clock override, recorded timers in
                    // completed histories are treated as elapsed (even for ManualClock futures).
                    Ok(false)
                }
            }
            ExecutionMode::Replay {
                mode: ReplayMode::Partial,
                explicit_clock,
            } => {
                if explicit_clock {
                    return Ok(self.server_now() < fire_at);
                }
                let state = self.lock_state()?;
                // If subsequent journal entries exist, this timer already fired in history;
                // if this timer is the final entry, the snapshot was parked on it.
                Ok((state.cursor as usize) >= state.journal.len())
            }
        }
    }

    fn replay_end_non_determinism(&self, expected: &str) -> DurableResult<DurableError> {
        let seq = self.next_seq()?;
        let err = DurableError::NonDeterminism {
            workflow_id: self.inner.workflow_id.clone(),
            seq,
            expected: expected.to_string(),
            found: "<end of journal>".to_string(),
        };
        self.record_fatal(&err);
        Ok(err)
    }

    async fn park_history_end(&self, next_operation: String) -> ! {
        let replayed_entries = self.cursor() as usize;
        {
            let mut tracker = self.lock_tracker();
            tracker.history_end = Some((replayed_entries, next_operation));
        }
        std::future::pending::<()>().await;
        unreachable!("partial replay history-end future must never complete")
    }

    pub(crate) fn take_history_end(&self) -> Option<(usize, String)> {
        let mut tracker = self.lock_tracker();
        tracker.history_end.take()
    }

    pub(crate) fn first_unconsumed_entry(&self) -> DurableResult<Option<(u64, String)>> {
        let state = self.lock_state()?;
        let idx = state.cursor as usize;
        if idx < state.journal.len() {
            Ok(Some((state.cursor, state.journal[idx].kind.descriptor())))
        } else {
            Ok(None)
        }
    }

    async fn record_new_timer_locked(
        &self,
        name: String,
        duration: Duration,
    ) -> DurableResult<DateTime<Utc>> {
        let now = self.server_now();
        let delta = chrono::Duration::from_std(duration)
            .map_err(|e| DurableError::Custom(format!("invalid sleep duration: {e}")))?;
        let fire_at = now.checked_add_signed(delta).ok_or_else(|| {
            DurableError::Custom("sleep duration overflows timestamp range".into())
        })?;

        self.commit_new_entry_at_locked(EntryKind::Timer { name, fire_at }, now)
            .await?;
        Ok(fire_at)
    }

    async fn try_consume_signal_locked<T: DeserializeOwned>(
        &self,
        signal_name: &str,
    ) -> DurableResult<Option<T>> {
        let seq = self.next_seq()?;
        let wf_id = self.inner.workflow_id.clone();
        let sig_name = signal_name.to_string();

        let validate = move |payload: &Value| -> Result<(), String> {
            match serde_json::from_value::<T>(payload.clone()) {
                Ok(_) => Ok(()),
                Err(err) => {
                    warn!(
                        workflow_id = %wf_id,
                        signal = %sig_name,
                        error = %err,
                        "discarding malformed signal payload that failed deserialization"
                    );
                    Err(err.to_string())
                }
            }
        };

        let maybe_payload = {
            let _io = self.enter_io();
            match self
                .inner
                .storage
                .consume_signal_and_journal(
                    &self.inner.workflow_id,
                    &self.inner.worker_id,
                    self.inner.attempt,
                    signal_name,
                    seq,
                    Some(&validate),
                )
                .await
            {
                Ok(p) => p,
                Err(err) => {
                    self.record_fatal(&err);
                    return Err(err);
                }
            }
        };

        if let Some(payload) = maybe_payload {
            let typed: T = serde_json::from_value(payload.clone())?;
            self.push_local_entry(JournalEntry {
                workflow_id: self.inner.workflow_id.clone(),
                seq,
                kind: EntryKind::Signal {
                    name: signal_name.to_string(),
                    payload,
                },
                created_at: self.server_now(),
            })?;
            return Ok(Some(typed));
        }

        Ok(None)
    }

    async fn park_suspended(&self, reason: SuspendReason) -> ! {
        let token = {
            let mut tracker = self.lock_tracker();
            tracker.next_suspend_token = tracker.next_suspend_token.wrapping_add(1);
            let tok = tracker.next_suspend_token;
            tracker.pending_suspend = Some((tok, reason));
            tok
        };
        let _guard = SuspendGuard {
            inner: Arc::clone(&self.inner),
            token,
        };
        std::future::pending::<()>().await;
        unreachable!("suspended durable future must never complete")
    }

    fn enter_io(&self) -> IoGuard {
        let mut tracker = self.lock_tracker();
        tracker.in_flight_io += 1;
        IoGuard {
            inner: Arc::clone(&self.inner),
        }
    }

    pub(crate) fn take_ready_suspend(&self) -> Option<SuspendReason> {
        let mut tracker = self.lock_tracker();
        if tracker.in_flight_io == 0 {
            tracker.pending_suspend.take().map(|(_, reason)| reason)
        } else {
            None
        }
    }

    pub(crate) fn take_fatal_error(&self) -> Option<DurableError> {
        let mut tracker = self.lock_tracker();
        tracker.fatal_error.take().map(|f| f.to_durable())
    }

    fn check_fatal_error(&self) -> DurableResult<()> {
        let tracker = self.lock_tracker();
        if let Some(ref fatal) = tracker.fatal_error {
            return Err(fatal.to_durable());
        }
        Ok(())
    }

    fn record_fatal(&self, err: &DurableError) {
        if let Some(fatal) = FatalError::from_durable(err) {
            let mut tracker = self.lock_tracker();
            if tracker.fatal_error.is_none() {
                tracker.fatal_error = Some(fatal);
            }
        }
    }

    fn lock_tracker(&self) -> MutexGuard<'_, PollTracker> {
        self.inner.tracker.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn lock_state(&self) -> DurableResult<MutexGuard<'_, ReplayState>> {
        self.inner
            .state
            .lock()
            .map_err(|e| DurableError::Storage(format!("replay state lock poisoned: {e}")))
    }

    fn non_determinism(&self, seq: u64, expected: String, found: &EntryKind) -> DurableError {
        DurableError::NonDeterminism {
            workflow_id: self.inner.workflow_id.clone(),
            seq,
            expected,
            found: found.descriptor(),
        }
    }

    /// Inspect the next journal entry at `cursor`, validating `entry.seq == cursor` and the
    /// caller's `EntryKind` predicate BEFORE advancing `cursor`.
    fn try_replay_with<R, F>(&self, expected: &str, f: F) -> DurableResult<Option<R>>
    where
        F: FnOnce(u64, &EntryKind) -> Option<DurableResult<R>>,
    {
        let mut state = self.lock_state()?;
        let idx = state.cursor as usize;
        if idx >= state.journal.len() {
            return Ok(None);
        }

        let seq = state.cursor;
        let entry = &state.journal[idx];
        if entry.seq != seq {
            let err = DurableError::NonDeterminism {
                workflow_id: self.inner.workflow_id.clone(),
                seq,
                expected: format!("seq:{seq} ({expected})"),
                found: format!("seq:{} ({})", entry.seq, entry.kind.descriptor()),
            };
            self.record_fatal(&err);
            return Err(err);
        }

        match f(seq, &entry.kind) {
            Some(result) => {
                state.cursor += 1;
                result.map(Some)
            }
            None => {
                let err = self.non_determinism(seq, expected.to_string(), &entry.kind);
                self.record_fatal(&err);
                Err(err)
            }
        }
    }

    fn next_seq(&self) -> DurableResult<u64> {
        let state = self.lock_state()?;
        Ok(state.cursor)
    }

    async fn commit_new_entry_locked(&self, kind: EntryKind) -> DurableResult<()> {
        self.commit_new_entry_at_locked(kind, self.server_now())
            .await
    }

    async fn commit_new_entry_at_locked(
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
            if let Err(err) = self
                .inner
                .storage
                .append_journal(
                    &self.inner.workflow_id,
                    &self.inner.worker_id,
                    self.inner.attempt,
                    entry.clone(),
                )
                .await
            {
                self.record_fatal(&err);
                return Err(err);
            }
        }
        self.push_local_entry(entry)
    }

    fn push_local_entry(&self, entry: JournalEntry) -> DurableResult<()> {
        let mut state = self.lock_state()?;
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
