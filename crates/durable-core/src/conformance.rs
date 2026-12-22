//! Reusable conformance test suite for [`Storage`] implementations.
//!
//! Any storage backend (in-memory, PostgreSQL, or third-party) can validate that it
//! satisfies all core invariants by enabling the `conformance` feature on `durable-core`
//! in `[dev-dependencies]` and calling [`run_all`].
//!
//! Each test uses unique workflow IDs and queue names so the suite is safe to run
//! repeatedly against a shared database instance.

use std::time::Duration;

use chrono::Utc;
use serde_json::json;
use uuid::Uuid;

use crate::error::DurableError;
use crate::storage::Storage;
use crate::types::{
    EntryKind, JournalEntry, StepOutcome, SuspendReason, WorkflowRecord, WorkflowStatus,
};

fn uid(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4())
}

/// Run the full [`Storage`] conformance test suite against `storage`.
pub async fn run_all<S: Storage>(storage: &S) {
    duplicate_workflow_id_rejected(storage).await;
    claim_respects_queue_isolation(storage).await;
    fencing_rejects_stale_worker_writes(storage).await;
    journal_seq_uniqueness_and_ordering(storage).await;
    signal_fifo_and_atomic_consume_journal(storage).await;
    suspend_anti_lost_wakeup(storage).await;
    cancel_workflow_lifecycle(storage).await;
}

async fn duplicate_workflow_id_rejected<S: Storage>(storage: &S) {
    let wf_id = uid("dup");
    let queue = uid("q-dup");
    let now = Utc::now();

    let rec = WorkflowRecord::new_on_queue(wf_id.clone(), "wf".into(), queue, json!({}), now);
    storage.create_workflow(rec.clone()).await.unwrap();

    let err = storage.create_workflow(rec).await.unwrap_err();
    assert!(
        matches!(err, DurableError::WorkflowAlreadyExists(_)),
        "expected WorkflowAlreadyExists, got {err:?}"
    );
}

async fn claim_respects_queue_isolation<S: Storage>(storage: &S) {
    let queue_a = uid("q-a");
    let queue_b = uid("q-b");
    let wf_id = uid("wf-a");
    let now = Utc::now();

    storage
        .create_workflow(WorkflowRecord::new_on_queue(
            wf_id.clone(),
            "wf".into(),
            queue_a.clone(),
            json!(1),
            now,
        ))
        .await
        .unwrap();

    // Worker polling queue B must not claim work from queue A.
    let none = storage
        .claim_next_workflow("worker-b", &queue_b, Duration::from_secs(30), now)
        .await
        .unwrap();
    assert!(none.is_none(), "worker on queue B claimed queue A workflow");

    // Worker polling queue A claims it cleanly.
    let claimed = storage
        .claim_next_workflow("worker-a", &queue_a, Duration::from_secs(30), now)
        .await
        .unwrap()
        .expect("worker on queue A should claim workflow");
    assert_eq!(claimed.record.id, wf_id);
    assert_eq!(claimed.record.queue, queue_a);
    assert_eq!(claimed.record.lease_owner.as_deref(), Some("worker-a"));

    storage
        .complete_workflow(&wf_id, "worker-a", json!("done"), now)
        .await
        .unwrap();
}

async fn fencing_rejects_stale_worker_writes<S: Storage>(storage: &S) {
    let queue = uid("q-fence");
    let wf_id = uid("wf-fence");
    let t0 = Utc::now();

    storage
        .create_workflow(WorkflowRecord::new_on_queue(
            wf_id.clone(),
            "wf".into(),
            queue.clone(),
            json!(null),
            t0,
        ))
        .await
        .unwrap();

    // Worker 1 claims with a 1-second lease.
    let claimed1 = storage
        .claim_next_workflow("worker-1", &queue, Duration::from_secs(1), t0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed1.record.attempt, 1);

    // After lease expires at t1, Worker 2 reclaims the workflow.
    let t1 = t0 + chrono::Duration::seconds(5);
    let claimed2 = storage
        .claim_next_workflow("worker-2", &queue, Duration::from_secs(30), t1)
        .await
        .unwrap()
        .expect("worker-2 should reclaim expired lease");
    assert_eq!(claimed2.record.id, wf_id);
    assert_eq!(claimed2.record.attempt, 2);

    // Every mutating operation from stale Worker 1 must be fenced out.
    assert!(
        !storage
            .renew_lease(&wf_id, "worker-1", Duration::from_secs(30), t1)
            .await
            .unwrap()
    );

    let append_err = storage
        .append_journal(
            &wf_id,
            "worker-1",
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 0,
                kind: EntryKind::Step {
                    name: "stale".into(),
                    outcome: StepOutcome::Ok(json!(true)),
                },
                created_at: t1,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(append_err, DurableError::LeaseLost { .. }));

    let suspend_err = storage
        .suspend_workflow(
            &wf_id,
            "worker-1",
            SuspendReason::Timer {
                wake_at: t1 + chrono::Duration::seconds(10),
            },
            t1,
        )
        .await
        .unwrap_err();
    assert!(matches!(suspend_err, DurableError::LeaseLost { .. }));

    let fail_err = storage
        .fail_workflow(&wf_id, "worker-1", "stale error".into(), t1)
        .await
        .unwrap_err();
    assert!(matches!(fail_err, DurableError::LeaseLost { .. }));

    let complete_err = storage
        .complete_workflow(&wf_id, "worker-1", json!("stale"), t1)
        .await
        .unwrap_err();
    assert!(matches!(complete_err, DurableError::LeaseLost { .. }));

    // Worker 2 still holds a valid lease and can complete cleanly.
    assert!(
        storage
            .renew_lease(&wf_id, "worker-2", Duration::from_secs(30), t1)
            .await
            .unwrap()
    );
    storage
        .complete_workflow(&wf_id, "worker-2", json!("winner"), t1)
        .await
        .unwrap();
}

async fn journal_seq_uniqueness_and_ordering<S: Storage>(storage: &S) {
    let queue = uid("q-journal");
    let wf_id = uid("wf-journal");
    let now = Utc::now();

    storage
        .create_workflow(WorkflowRecord::new_on_queue(
            wf_id.clone(),
            "wf".into(),
            queue.clone(),
            json!(null),
            now,
        ))
        .await
        .unwrap();

    storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30), now)
        .await
        .unwrap()
        .unwrap();

    for seq in [0u64, 1, 2] {
        storage
            .append_journal(
                &wf_id,
                "w1",
                JournalEntry {
                    workflow_id: wf_id.clone(),
                    seq,
                    kind: EntryKind::Step {
                        name: format!("step-{seq}"),
                        outcome: StepOutcome::Ok(json!(seq)),
                    },
                    created_at: now,
                },
            )
            .await
            .unwrap();
    }

    // Duplicate seq must fail.
    let dup_err = storage
        .append_journal(
            &wf_id,
            "w1",
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 1,
                kind: EntryKind::Step {
                    name: "dup".into(),
                    outcome: StepOutcome::Ok(json!(99)),
                },
                created_at: now,
            },
        )
        .await;
    assert!(dup_err.is_err(), "duplicate journal seq must fail");

    let journal = storage.get_journal(&wf_id).await.unwrap();
    assert_eq!(journal.len(), 3);
    assert_eq!(
        journal.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );

    storage
        .complete_workflow(&wf_id, "w1", json!(null), now)
        .await
        .unwrap();
}

async fn signal_fifo_and_atomic_consume_journal<S: Storage>(storage: &S) {
    let queue = uid("q-sig");
    let wf_id = uid("wf-sig");
    let now = Utc::now();

    storage
        .create_workflow(WorkflowRecord::new_on_queue(
            wf_id.clone(),
            "wf".into(),
            queue.clone(),
            json!(null),
            now,
        ))
        .await
        .unwrap();

    // Buffer two signals in FIFO order before claiming.
    storage
        .send_signal(&wf_id, "evt", json!("first"), now)
        .await
        .unwrap();
    storage
        .send_signal(&wf_id, "evt", json!("second"), now)
        .await
        .unwrap();

    storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30), now)
        .await
        .unwrap()
        .unwrap();

    let p1 = storage
        .consume_signal_and_journal(&wf_id, "w1", "evt", 0, now)
        .await
        .unwrap();
    let p2 = storage
        .consume_signal_and_journal(&wf_id, "w1", "evt", 1, now)
        .await
        .unwrap();
    let p3 = storage
        .consume_signal_and_journal(&wf_id, "w1", "evt", 2, now)
        .await
        .unwrap();

    assert_eq!(p1, Some(json!("first")));
    assert_eq!(p2, Some(json!("second")));
    assert_eq!(p3, None);

    let journal = storage.get_journal(&wf_id).await.unwrap();
    assert_eq!(journal.len(), 2);
    assert_eq!(
        journal[0].kind,
        EntryKind::Signal {
            name: "evt".into(),
            payload: json!("first"),
        }
    );
    assert_eq!(
        journal[1].kind,
        EntryKind::Signal {
            name: "evt".into(),
            payload: json!("second"),
        }
    );

    storage
        .complete_workflow(&wf_id, "w1", json!(null), now)
        .await
        .unwrap();
}

async fn suspend_anti_lost_wakeup<S: Storage>(storage: &S) {
    let queue = uid("q-wake");
    let wf_id = uid("wf-wake");
    let now = Utc::now();

    storage
        .create_workflow(WorkflowRecord::new_on_queue(
            wf_id.clone(),
            "wf".into(),
            queue.clone(),
            json!(null),
            now,
        ))
        .await
        .unwrap();

    // 1. Timer already elapsed -> suspend_workflow MUST transition to Pending.
    storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30), now)
        .await
        .unwrap()
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "w1",
            SuspendReason::Timer {
                wake_at: now - chrono::Duration::seconds(1),
            },
            now,
        )
        .await
        .unwrap();
    assert_eq!(
        storage.get_workflow(&wf_id).await.unwrap().unwrap().status,
        WorkflowStatus::Pending
    );

    // 2. Unconsumed signal already present -> SignalOrTimer suspend MUST transition to Pending.
    storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30), now)
        .await
        .unwrap()
        .unwrap();
    storage
        .send_signal(&wf_id, "ready", json!(true), now)
        .await
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "w1",
            SuspendReason::SignalOrTimer {
                name: "ready".into(),
                wake_at: now + chrono::Duration::seconds(60),
            },
            now,
        )
        .await
        .unwrap();
    assert_eq!(
        storage.get_workflow(&wf_id).await.unwrap().unwrap().status,
        WorkflowStatus::Pending
    );

    // 3. Normal SignalOrTimer suspend wakes immediately when send_signal arrives.
    storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30), now)
        .await
        .unwrap()
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "w1",
            SuspendReason::SignalOrTimer {
                name: "later".into(),
                wake_at: now + chrono::Duration::seconds(60),
            },
            now,
        )
        .await
        .unwrap();
    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Suspended);
    assert_eq!(rec.waiting_signal.as_deref(), Some("later"));
    assert!(rec.wake_at.is_some());

    storage
        .send_signal(&wf_id, "later", json!("arrived"), now)
        .await
        .unwrap();
    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Pending);
    assert!(rec.waiting_signal.is_none());
    assert!(rec.wake_at.is_none());

    storage.cancel_workflow(&wf_id, now).await.unwrap();
}

async fn cancel_workflow_lifecycle<S: Storage>(storage: &S) {
    let queue = uid("q-cancel");
    let wf_id = uid("wf-cancel");
    let now = Utc::now();

    storage
        .create_workflow(WorkflowRecord::new_on_queue(
            wf_id.clone(),
            "wf".into(),
            queue,
            json!(null),
            now,
        ))
        .await
        .unwrap();

    assert!(storage.cancel_workflow(&wf_id, now).await.unwrap());
    assert_eq!(
        storage.get_workflow(&wf_id).await.unwrap().unwrap().status,
        WorkflowStatus::Cancelled
    );
    // Cancelling an already terminal workflow returns Ok(false).
    assert!(!storage.cancel_workflow(&wf_id, now).await.unwrap());
}
