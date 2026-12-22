//! Thread-safe in-memory [`Storage`] implementation for unit tests and local prototyping.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::error::{DurableError, DurableResult};
use crate::storage::Storage;
use crate::types::{
    ClaimedWorkflow, EntryKind, JournalEntry, SignalRecord, SuspendReason, WorkflowRecord,
    WorkflowStatus,
};

#[derive(Default)]
struct Inner {
    workflows: HashMap<String, WorkflowRecord>,
    journals: HashMap<String, Vec<JournalEntry>>,
    signals: HashMap<String, Vec<SignalRecord>>,
    next_signal_id: i64,
}

/// Thread-safe in-memory [`Storage`] backend suitable for tests, prototyping,
/// and ephemeral single-process workloads.
#[derive(Clone, Default)]
pub struct InMemoryStorage {
    inner: Arc<Mutex<Inner>>,
}

impl InMemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> DurableResult<MutexGuard<'_, Inner>> {
        self.inner
            .lock()
            .map_err(|e| DurableError::Storage(format!("in-memory storage lock poisoned: {e}")))
    }

    fn verify_lease(inner: &Inner, workflow_id: &str, worker_id: &str) -> DurableResult<()> {
        let record = inner
            .workflows
            .get(workflow_id)
            .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.to_string()))?;

        if record.status != WorkflowStatus::Running
            || record.lease_owner.as_deref() != Some(worker_id)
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
    async fn create_workflow(&self, record: WorkflowRecord) -> DurableResult<()> {
        let mut inner = self.lock()?;

        if inner.workflows.contains_key(&record.id) {
            return Err(DurableError::WorkflowAlreadyExists(record.id));
        }

        let id = record.id.clone();
        inner.workflows.insert(id.clone(), record);
        inner.journals.insert(id, Vec::new());
        Ok(())
    }

    async fn get_workflow(&self, workflow_id: &str) -> DurableResult<Option<WorkflowRecord>> {
        Ok(self.lock()?.workflows.get(workflow_id).cloned())
    }

    async fn list_workflows(
        &self,
        status: Option<WorkflowStatus>,
    ) -> DurableResult<Vec<WorkflowRecord>> {
        let inner = self.lock()?;
        let mut list: Vec<WorkflowRecord> = inner
            .workflows
            .values()
            .filter(|w| status.is_none_or(|s| w.status == s))
            .cloned()
            .collect();
        list.sort_by_key(|w| w.created_at);
        Ok(list)
    }

    async fn claim_next_workflow(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
        now: DateTime<Utc>,
    ) -> DurableResult<Option<ClaimedWorkflow>> {
        let mut inner = self.lock()?;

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

        let lease_delta = chrono::Duration::from_std(lease_duration)
            .map_err(|e| DurableError::Storage(format!("invalid lease duration: {e}")))?;

        let record = {
            let wf = inner
                .workflows
                .get_mut(&workflow_id)
                .ok_or_else(|| DurableError::WorkflowNotFound(workflow_id.clone()))?;
            Self::clear_transient_state(wf);
            wf.status = WorkflowStatus::Running;
            wf.lease_owner = Some(worker_id.to_string());
            wf.lease_expires_at = Some(now + lease_delta);
            wf.attempt = wf.attempt.saturating_add(1);
            wf.updated_at = now;
            wf.clone()
        };

        let journal = inner
            .journals
            .get(&workflow_id)
            .cloned()
            .unwrap_or_default();

        Ok(Some(ClaimedWorkflow { record, journal }))
    }

    async fn renew_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        lease_duration: Duration,
        now: DateTime<Utc>,
    ) -> DurableResult<bool> {
        let mut inner = self.lock()?;
        let lease_delta = chrono::Duration::from_std(lease_duration)
            .map_err(|e| DurableError::Storage(format!("invalid lease duration: {e}")))?;

        let Some(wf) = inner.workflows.get_mut(workflow_id) else {
            return Ok(false);
        };

        if wf.status != WorkflowStatus::Running || wf.lease_owner.as_deref() != Some(worker_id) {
            return Ok(false);
        }

        wf.lease_expires_at = Some(now + lease_delta);
        wf.updated_at = now;
        Ok(true)
    }

    async fn append_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        entry: JournalEntry,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        Self::verify_lease(&inner, workflow_id, worker_id)?;

        let journal = inner.journals.entry(workflow_id.to_string()).or_default();
        if journal.iter().any(|e| e.seq == entry.seq) {
            return Err(DurableError::Storage(format!(
                "duplicate journal seq {} for workflow '{}'",
                entry.seq, workflow_id
            )));
        }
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
        output: Value,
        now: DateTime<Utc>,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        Self::verify_lease(&inner, workflow_id, worker_id)?;

        let wf = inner.workflows.get_mut(workflow_id).unwrap();
        Self::clear_transient_state(wf);
        wf.status = WorkflowStatus::Completed;
        wf.output = Some(output);
        wf.error = None;
        wf.updated_at = now;
        Ok(())
    }

    async fn fail_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        error: String,
        now: DateTime<Utc>,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        Self::verify_lease(&inner, workflow_id, worker_id)?;

        let wf = inner.workflows.get_mut(workflow_id).unwrap();
        Self::clear_transient_state(wf);
        wf.status = WorkflowStatus::Failed;
        wf.error = Some(error);
        wf.updated_at = now;
        Ok(())
    }

    async fn suspend_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        reason: SuspendReason,
        now: DateTime<Utc>,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        Self::verify_lease(&inner, workflow_id, worker_id)?;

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

        let wf = inner.workflows.get_mut(workflow_id).unwrap();
        Self::clear_transient_state(wf);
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

    async fn cancel_workflow(&self, workflow_id: &str, now: DateTime<Utc>) -> DurableResult<bool> {
        let mut inner = self.lock()?;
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
        now: DateTime<Utc>,
    ) -> DurableResult<()> {
        let mut inner = self.lock()?;
        if !inner.workflows.contains_key(workflow_id) {
            return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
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
        signal_name: &str,
        seq: u64,
        now: DateTime<Utc>,
    ) -> DurableResult<Option<Value>> {
        let mut inner = self.lock()?;
        Self::verify_lease(&inner, workflow_id, worker_id)?;

        let payload = inner
            .signals
            .get_mut(workflow_id)
            .and_then(|sigs| {
                sigs.iter_mut()
                    .find(|s| !s.consumed && s.name == signal_name)
            })
            .map(|sig| {
                sig.consumed = true;
                sig.payload.clone()
            });

        let Some(payload) = payload else {
            return Ok(None);
        };

        let journal = inner.journals.entry(workflow_id.to_string()).or_default();
        if journal.iter().any(|e| e.seq == seq) {
            return Err(DurableError::Storage(format!(
                "duplicate journal seq {seq} for workflow '{workflow_id}'"
            )));
        }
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
