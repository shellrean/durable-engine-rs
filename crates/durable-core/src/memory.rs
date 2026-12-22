//! Thread-safe in-memory [`Storage`] implementation for unit tests and local prototyping.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::error::{DurableError, DurableResult};
use crate::storage::{SignalValidator, Storage};
use crate::types::{
    ClaimedWorkflow, EntryKind, JournalEntry, ListWorkflowsPage, ListWorkflowsQuery, SignalRecord,
    SuspendReason, WorkflowRecord, WorkflowStatus, WorkflowSummary,
};

type ClockFn = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

/// Deterministic controllable clock for testing [`InMemoryStorage`] without real-time sleeps.
#[derive(Clone)]
pub struct ManualClock {
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl ManualClock {
    pub fn new(start: DateTime<Utc>) -> Self {
        Self {
            now: Arc::new(Mutex::new(start)),
        }
    }

    pub fn now(&self) -> DateTime<Utc> {
        *self.now.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn set(&self, time: DateTime<Utc>) {
        *self.now.lock().unwrap_or_else(|e| e.into_inner()) = time;
    }

    pub fn advance(&self, delta: Duration) {
        let mut guard = self.now.lock().unwrap_or_else(|e| e.into_inner());
        let chrono_delta = chrono::Duration::from_std(delta)
            .expect("manual clock advance duration overflows chrono::Duration");
        *guard = guard
            .checked_add_signed(chrono_delta)
            .expect("manual clock timestamp overflow");
    }
}

#[derive(Default)]
struct Inner {
    workflows: HashMap<String, WorkflowRecord>,
    journals: HashMap<String, Vec<JournalEntry>>,
    signals: HashMap<String, Vec<SignalRecord>>,
    next_signal_id: i64,
}

/// Thread-safe in-memory [`Storage`] backend suitable for tests, prototyping,
/// and ephemeral single-process workloads.
#[derive(Clone)]
pub struct InMemoryStorage {
    inner: Arc<Mutex<Inner>>,
    clock: ClockFn,
}

impl Default for InMemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryStorage {
    pub fn new() -> Self {
        Self::with_clock(Utc::now)
    }

    /// Create an [`InMemoryStorage`] backed by a custom authoritative clock function.
    pub fn with_clock<F>(clock: F) -> Self
    where
        F: Fn() -> DateTime<Utc> + Send + Sync + 'static,
    {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
            clock: Arc::new(clock),
        }
    }

    /// Create an [`InMemoryStorage`] driven by a [`ManualClock`] for deterministic tests.
    pub fn with_manual_clock(start: DateTime<Utc>) -> (Self, ManualClock) {
        let clock = ManualClock::new(start);
        let c = clock.clone();
        let storage = Self::with_clock(move || c.now());
        (storage, clock)
    }

    fn now(&self) -> DateTime<Utc> {
        (self.clock)()
    }

    fn lock(&self) -> DurableResult<MutexGuard<'_, Inner>> {
        self.inner
            .lock()
            .map_err(|e| DurableError::Storage(format!("in-memory storage lock poisoned: {e}")))
    }

    fn checked_add_duration(
        now: DateTime<Utc>,
        duration: Duration,
    ) -> DurableResult<DateTime<Utc>> {
        let delta = chrono::Duration::from_std(duration)
            .map_err(|e| DurableError::Storage(format!("invalid duration: {e}")))?;
        now.checked_add_signed(delta)
            .ok_or_else(|| DurableError::Storage("timestamp overflow adding duration".into()))
    }

    fn verify_lease(
        inner: &Inner,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        now: DateTime<Utc>,
    ) -> DurableResult<()> {
        let record = inner
            .workflows
            .get(workflow_id)
            .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;

        let unexpired = record.lease_expires_at.is_some_and(|exp| exp > now);
        if record.status != WorkflowStatus::Running
            || record.lease_owner.as_deref() != Some(worker_id)
            || record.attempt != attempt
            || !unexpired
        {
            return Err(DurableError::LeaseLost {
                workflow_id: workflow_id.to_string(),
                worker_id: worker_id.to_string(),
            });
        }
        Ok(())
    }

    fn has_unconsumed_signal(inner: &Inner, workflow_id: &str, signal_name: &str) -> bool {
        inner
            .signals
            .get(workflow_id)
            .is_some_and(|sigs| sigs.iter().any(|s| !s.consumed && s.name == signal_name))
    }

    fn clear_transient_state(wf: &mut WorkflowRecord) {
        wf.lease_owner = None;
        wf.lease_expires_at = None;
        wf.wake_at = None;
        wf.waiting_signal = None;
    }
}

#[async_trait]
impl Storage for InMemoryStorage {
    async fn server_now(&self) -> DurableResult<DateTime<Utc>> {
        Ok(self.now())
    }

    async fn create_workflow(&self, mut record: WorkflowRecord) -> DurableResult<()> {
        let mut inner = self.lock()?;

        if inner.workflows.contains_key(&record.id) {
            return Err(DurableError::WorkflowAlreadyExists(record.id));
        }

        let now = self.now();
        record.created_at = now;
        record.updated_at = now;

        let id = record.id.clone();
        inner.workflows.insert(id.clone(), record);
        inner.journals.insert(id, Vec::new());
        Ok(())
    }

    async fn get_workflow(&self, workflow_id: &str) -> DurableResult<Option<WorkflowRecord>> {
        Ok(self.lock()?.workflows.get(workflow_id).cloned())
    }

    async fn list_workflows_page(
        &self,
        query: &ListWorkflowsQuery,
    ) -> DurableResult<ListWorkflowsPage> {
        let inner = self.lock()?;
        let queue_filter = query
            .queue
            .as_deref()
            .map(str::trim)
            .filter(|q| !q.is_empty());
        let search_filter = query
            .search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_lowercase);

        let mut matching: Vec<WorkflowRecord> = inner
            .workflows
            .values()
            .filter(|w| {
                if let Some(status) = query.status
                    && w.status != status
                {
                    return false;
                }
                if let Some(q) = queue_filter
                    && w.queue != q
                {
                    return false;
                }
                if let Some(needle) = &search_filter {
                    let hit = w.id.to_lowercase().contains(needle)
                        || w.workflow_type.to_lowercase().contains(needle)
                        || w.queue.to_lowercase().contains(needle);
                    if !hit {
                        return false;
                    }
                }
                true
            })
            .cloned()
            .collect();

        matching.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| b.id.cmp(&a.id))
        });

        let total = matching.len() as u64;
        let offset = (query.offset as usize).min(matching.len());
        let limit = query.effective_limit() as usize;
        let end = offset.saturating_add(limit).min(matching.len());
        let workflows = matching[offset..end].to_vec();
        let has_more = (end as u64) < total;

        Ok(ListWorkflowsPage {
            workflows,
            total,
            has_more,
        })
    }

    async fn workflow_summary(&self) -> DurableResult<WorkflowSummary> {
        let inner = self.lock()?;
        let mut summary = WorkflowSummary {
            total: inner.workflows.len() as u64,
            ..Default::default()
        };
        let mut queues = BTreeSet::new();
        for wf in inner.workflows.values() {
            queues.insert(wf.queue.clone());
            match wf.status {
                WorkflowStatus::Pending => summary.pending += 1,
                WorkflowStatus::Running => summary.running += 1,
                WorkflowStatus::Suspended => summary.suspended += 1,
                WorkflowStatus::Completed => summary.completed += 1,
                WorkflowStatus::Failed => summary.failed += 1,
                WorkflowStatus::Cancelled => summary.cancelled += 1,
            }
        }
        summary.queues = queues.into_iter().collect();
        Ok(summary)
    }

    async fn claim_next_workflow(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
    ) -> DurableResult<Option<ClaimedWorkflow>> {
        let mut inner = self.lock()?;
        let now = self.now();

        let candidate_id = inner
            .workflows
            .values()
            .filter(|w| {
                w.queue == queue
                    && match w.status {
                        WorkflowStatus::Pending => true,
                        WorkflowStatus::Suspended => w.wake_at.is_some_and(|wake| wake <= now),
                        WorkflowStatus::Running => w.lease_expires_at.is_some_and(|exp| exp <= now),
                        _ => false,
                    }
            })
            .min_by_key(|w| (w.updated_at, w.id.clone()))
            .map(|w| w.id.clone());

        let Some(workflow_id) = candidate_id else {
            return Ok(None);
        };

        let lease_expires_at = Self::checked_add_duration(now, lease_duration)?;

        let record = {
            let wf = inner
                .workflows
                .get_mut(&workflow_id)
                .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.clone()))?;
            let was_expired_running = wf.status == WorkflowStatus::Running;
            Self::clear_transient_state(wf);
            wf.status = WorkflowStatus::Running;
            wf.lease_owner = Some(worker_id.to_string());
            wf.lease_expires_at = Some(lease_expires_at);
            wf.attempt = wf.attempt.saturating_add(1);
            if was_expired_running {
                wf.consecutive_failures = wf.consecutive_failures.saturating_add(1);
            }
            wf.updated_at = now;
            wf.clone()
        };

        let journal = inner
            .journals
            .get(&workflow_id)
            .cloned()
            .unwrap_or_default();

        Ok(Some(ClaimedWorkflow {
            record,
            journal,
            claimed_at: now,
        }))
    }

    async fn renew_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        lease_duration: Duration,
    ) -> DurableResult<bool> {
        let mut inner = self.lock()?;
        let now = self.now();
        let new_expiry = Self::checked_add_duration(now, lease_duration)?;

        let Some(wf) = inner.workflows.get_mut(workflow_id) else {
            return Ok(false);
        };

        let unexpired = wf.lease_expires_at.is_some_and(|exp| exp > now);
        if wf.status != WorkflowStatus::Running
            || wf.lease_owner.as_deref() != Some(worker_id)
            || wf.attempt != attempt
            || !unexpired
        {
            return Ok(false);
        }

        wf.lease_expires_at = Some(new_expiry);
        wf.updated_at = now;
        Ok(true)
    }

    async fn release_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        backoff: Duration,
        count_failure: bool,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        let now = self.now();
        Self::verify_lease(&inner, workflow_id, worker_id, attempt, now)?;

        let wake_at = if backoff.is_zero() {
            None
        } else {
            Some(Self::checked_add_duration(now, backoff)?)
        };

        let wf = inner
            .workflows
            .get_mut(workflow_id)
            .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;
        Self::clear_transient_state(wf);
        if count_failure {
            wf.consecutive_failures = wf.consecutive_failures.saturating_add(1);
        }
        if let Some(wake) = wake_at {
            wf.status = WorkflowStatus::Suspended;
            wf.wake_at = Some(wake);
        } else {
            wf.status = WorkflowStatus::Pending;
        }
        wf.updated_at = now;
        Ok(())
    }

    async fn append_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        mut entry: JournalEntry,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        let now = self.now();
        Self::verify_lease(&inner, workflow_id, worker_id, attempt, now)?;

        if entry.workflow_id != workflow_id {
            return Err(DurableError::Storage(format!(
                "journal entry workflow_id '{}' does not match target workflow '{}'",
                entry.workflow_id, workflow_id
            )));
        }

        let journal = inner.journals.entry(workflow_id.to_string()).or_default();
        if journal.iter().any(|e| e.seq == entry.seq) {
            return Err(DurableError::DuplicateSeq {
                workflow_id: workflow_id.to_string(),
                seq: entry.seq,
            });
        }
        entry.created_at = now;
        journal.push(entry);
        journal.sort_by_key(|e| e.seq);
        Ok(())
    }

    async fn get_journal(&self, workflow_id: &str) -> DurableResult<Vec<JournalEntry>> {
        let inner = self.lock()?;
        if !inner.workflows.contains_key(workflow_id) {
            return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
        }
        Ok(inner.journals.get(workflow_id).cloned().unwrap_or_default())
    }

    async fn complete_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        output: Value,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        let now = self.now();
        Self::verify_lease(&inner, workflow_id, worker_id, attempt, now)?;

        let wf = inner
            .workflows
            .get_mut(workflow_id)
            .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;
        Self::clear_transient_state(wf);
        wf.status = WorkflowStatus::Completed;
        wf.output = Some(output);
        wf.error = None;
        wf.consecutive_failures = 0;
        wf.updated_at = now;
        Ok(())
    }

    async fn fail_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        error: String,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        let now = self.now();
        Self::verify_lease(&inner, workflow_id, worker_id, attempt, now)?;

        let wf = inner
            .workflows
            .get_mut(workflow_id)
            .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;
        Self::clear_transient_state(wf);
        wf.status = WorkflowStatus::Failed;
        wf.output = None;
        wf.error = Some(error);
        wf.consecutive_failures = 0;
        wf.updated_at = now;
        Ok(())
    }

    async fn suspend_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        reason: SuspendReason,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        let now = self.now();
        Self::verify_lease(&inner, workflow_id, worker_id, attempt, now)?;

        let (wake_at, waiting_signal, should_requeue) = match reason {
            SuspendReason::Timer { wake_at } => (Some(wake_at), None, wake_at <= now),
            SuspendReason::Signal { name } => {
                let ready = Self::has_unconsumed_signal(&inner, workflow_id, &name);
                (None, Some(name), ready)
            }
            SuspendReason::SignalOrTimer { name, wake_at } => {
                let ready =
                    wake_at <= now || Self::has_unconsumed_signal(&inner, workflow_id, &name);
                (Some(wake_at), Some(name), ready)
            }
        };

        let wf = inner
            .workflows
            .get_mut(workflow_id)
            .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;
        Self::clear_transient_state(wf);
        wf.consecutive_failures = 0;
        wf.updated_at = now;

        if should_requeue {
            wf.status = WorkflowStatus::Pending;
        } else {
            wf.status = WorkflowStatus::Suspended;
            wf.wake_at = wake_at;
            wf.waiting_signal = waiting_signal;
        }
        Ok(())
    }

    async fn cancel_workflow(&self, workflow_id: &str) -> DurableResult<bool> {
        let mut inner = self.lock()?;
        let now = self.now();
        let Some(wf) = inner.workflows.get_mut(workflow_id) else {
            return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
        };

        if wf.status.is_terminal() {
            return Ok(false);
        }

        Self::clear_transient_state(wf);
        wf.status = WorkflowStatus::Cancelled;
        wf.updated_at = now;
        Ok(true)
    }

    async fn send_signal(
        &self,
        workflow_id: &str,
        signal_name: &str,
        payload: Value,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        let now = self.now();
        let Some(wf) = inner.workflows.get(workflow_id) else {
            return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
        };
        if wf.status.is_terminal() {
            return Err(DurableError::WorkflowTerminal {
                workflow_id: workflow_id.to_string(),
                status: wf.status,
            });
        }

        inner.next_signal_id += 1;
        let id = inner.next_signal_id;
        inner
            .signals
            .entry(workflow_id.to_string())
            .or_default()
            .push(SignalRecord {
                id,
                workflow_id: workflow_id.to_string(),
                name: signal_name.to_string(),
                payload,
                consumed: false,
                created_at: now,
            });

        if let Some(wf) = inner.workflows.get_mut(workflow_id)
            && wf.status == WorkflowStatus::Suspended
            && wf.waiting_signal.as_deref() == Some(signal_name)
        {
            Self::clear_transient_state(wf);
            wf.status = WorkflowStatus::Pending;
            wf.updated_at = now;
        }

        Ok(())
    }

    async fn consume_signal_and_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        signal_name: &str,
        seq: u64,
        validate: Option<SignalValidator<'_>>,
    ) -> DurableResult<Option<Value>> {
        let mut inner = self.lock()?;
        let now = self.now();
        Self::verify_lease(&inner, workflow_id, worker_id, attempt, now)?;

        // Check duplicate seq BEFORE mutating any signal so a conflict never drops a signal.
        let has_dup_seq = inner
            .journals
            .get(workflow_id)
            .is_some_and(|j| j.iter().any(|e| e.seq == seq));
        if has_dup_seq {
            return Err(DurableError::DuplicateSeq {
                workflow_id: workflow_id.to_string(),
                seq,
            });
        }

        let mut chosen: Option<Value> = None;
        if let Some(sigs) = inner.signals.get_mut(workflow_id) {
            for sig in sigs.iter_mut() {
                if sig.consumed || sig.name != signal_name {
                    continue;
                }
                if let Some(check) = validate
                    && check(&sig.payload).is_err()
                {
                    // Dead-letter malformed signal without journaling so it neither kills
                    // the workflow nor blocks valid subsequent signals.
                    sig.consumed = true;
                    continue;
                }
                sig.consumed = true;
                chosen = Some(sig.payload.clone());
                break;
            }
        }

        let Some(payload) = chosen else {
            return Ok(None);
        };

        let journal = inner.journals.entry(workflow_id.to_string()).or_default();
        journal.push(JournalEntry {
            workflow_id: workflow_id.to_string(),
            seq,
            kind: EntryKind::Signal {
                name: signal_name.to_string(),
                payload: payload.clone(),
            },
            created_at: now,
        });
        journal.sort_by_key(|e| e.seq);

        Ok(Some(payload))
    }
}

#[cfg(test)]
mod tests {
    use super::InMemoryStorage;

    #[tokio::test]
    async fn in_memory_storage_passes_conformance_suite() {
        let storage = InMemoryStorage::new();
        crate::conformance::run_all(&storage).await;
    }
}
