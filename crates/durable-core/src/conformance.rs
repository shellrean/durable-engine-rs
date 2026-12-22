//! Reusable conformance test suite for [`Storage`] implementations.
//!
//! Any storage backend (in-memory, PostgreSQL, or third-party) can validate that it
//! satisfies all core invariants by enabling the `conformance` feature on `durable-core`
//! in `[dev-dependencies]` and calling [`run_all`].
//!
//! Each test uses unique workflow IDs and queue names so the suite is safe to run
//! repeatedly against a shared database instance.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uuid::Uuid;

use crate::error::DurableError;
use crate::storage::Storage;
use crate::types::{
    EntryKind, JournalEntry, ListWorkflowsQuery, StepOutcome, SuspendReason, WorkflowRecord,
    WorkflowStatus,
};

fn uid(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4())
}

/// Run the full [`Storage`] conformance test suite against `storage`.
pub async fn run_all<S: Storage>(storage: &S) {
    duplicate_workflow_id_rejected(storage).await;
    claim_respects_queue_isolation_and_returns_journal(storage).await;
    fencing_rejects_stale_worker_writes(storage).await;
    fencing_rejects_aba_same_worker_and_expired_lease(storage).await;
    journal_seq_uniqueness_and_ordering(storage).await;
    signal_fifo_atomic_consume_validation_and_terminal_rejection(storage).await;
    suspend_anti_lost_wakeup_and_timer_eligibility(storage).await;
    cancel_workflow_lifecycle_and_fencing(storage).await;
    release_lease_backoff_and_failure_counting(storage).await;
    pagination_and_workflow_summary(storage).await;
    concurrent_claim_mutual_exclusion(storage).await;
}

async fn duplicate_workflow_id_rejected<S: Storage>(storage: &S) {
    let wf_id = uid("dup");
    let queue = uid("q-dup");
    let now = storage.server_now().await.unwrap();

    let rec = WorkflowRecord::new_on_queue(wf_id.clone(), "wf".into(), queue, json!({}), now);
    storage.create_workflow(rec.clone()).await.unwrap();

    let err = storage.create_workflow(rec).await.unwrap_err();
    assert!(
        matches!(err, DurableError::WorkflowAlreadyExists(_)),
        "expected WorkflowAlreadyExists, got {err:?}"
    );
}

async fn claim_respects_queue_isolation_and_returns_journal<S: Storage>(storage: &S) {
    let queue_a = uid("q-a");
    let queue_b = uid("q-b");
    let wf_id = uid("wf-a");
    let now = storage.server_now().await.unwrap();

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
        .claim_next_workflow("worker-b", &queue_b, Duration::from_secs(30))
        .await
        .unwrap();
    assert!(none.is_none(), "worker on queue B claimed queue A workflow");

    // Worker polling queue A claims it cleanly.
    let claimed = storage
        .claim_next_workflow("worker-a", &queue_a, Duration::from_secs(30))
        .await
        .unwrap()
        .expect("worker on queue A should claim workflow");
    assert_eq!(claimed.record.id, wf_id);
    assert_eq!(claimed.record.queue, queue_a);
    assert_eq!(claimed.record.lease_owner.as_deref(), Some("worker-a"));
    assert_eq!(claimed.record.attempt, 1);
    assert!(claimed.journal.is_empty());

    // Append a journal entry, release cleanly, and verify next claim returns the journal.
    storage
        .append_journal(
            &wf_id,
            "worker-a",
            claimed.record.attempt,
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 0,
                kind: EntryKind::Step {
                    name: "init".into(),
                    outcome: StepOutcome::Ok(json!("ok")),
                },
                created_at: claimed.claimed_at,
            },
        )
        .await
        .unwrap();

    storage
        .release_lease(
            &wf_id,
            "worker-a",
            claimed.record.attempt,
            Duration::ZERO,
            false,
        )
        .await
        .unwrap();

    let claimed2 = storage
        .claim_next_workflow("worker-a", &queue_a, Duration::from_secs(30))
        .await
        .unwrap()
        .expect("should reclaim released workflow");
    assert_eq!(claimed2.record.attempt, 2);
    assert_eq!(claimed2.journal.len(), 1);
    assert_eq!(claimed2.journal[0].seq, 0);

    storage
        .complete_workflow(&wf_id, "worker-a", claimed2.record.attempt, json!("done"))
        .await
        .unwrap();
}

async fn fencing_rejects_stale_worker_writes<S: Storage>(storage: &S) {
    let queue = uid("q-fence");
    let wf_id = uid("wf-fence");
    let now = storage.server_now().await.unwrap();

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
        .send_signal(&wf_id, "evt", json!("sig-1"))
        .await
        .unwrap();

    // Worker 1 claims with a short lease.
    let claimed1 = storage
        .claim_next_workflow("worker-1", &queue, Duration::from_millis(60))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed1.record.attempt, 1);

    // Wait for lease to expire, then Worker 2 reclaims.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let claimed2 = storage
        .claim_next_workflow("worker-2", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .expect("worker-2 should reclaim expired lease");
    assert_eq!(claimed2.record.id, wf_id);
    assert_eq!(claimed2.record.attempt, 2);
    assert_eq!(
        claimed2.record.consecutive_failures, 1,
        "reclaiming expired running lease must increment consecutive_failures"
    );

    // Every mutating operation from stale Worker 1 must be fenced out.
    assert!(
        !storage
            .renew_lease(&wf_id, "worker-1", 1, Duration::from_secs(30))
            .await
            .unwrap()
    );

    let append_err = storage
        .append_journal(
            &wf_id,
            "worker-1",
            1,
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 0,
                kind: EntryKind::Step {
                    name: "stale".into(),
                    outcome: StepOutcome::Ok(json!(true)),
                },
                created_at: claimed2.claimed_at,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(append_err, DurableError::LeaseLost { .. }));

    let consume_err = storage
        .consume_signal_and_journal(&wf_id, "worker-1", 1, "evt", 0, None)
        .await
        .unwrap_err();
    assert!(matches!(consume_err, DurableError::LeaseLost { .. }));

    let release_err = storage
        .release_lease(&wf_id, "worker-1", 1, Duration::ZERO, false)
        .await
        .unwrap_err();
    assert!(matches!(release_err, DurableError::LeaseLost { .. }));

    let suspend_err = storage
        .suspend_workflow(
            &wf_id,
            "worker-1",
            1,
            SuspendReason::Timer {
                wake_at: claimed2.claimed_at + chrono::Duration::seconds(10),
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(suspend_err, DurableError::LeaseLost { .. }));

    let fail_err = storage
        .fail_workflow(&wf_id, "worker-1", 1, "stale error".into())
        .await
        .unwrap_err();
    assert!(matches!(fail_err, DurableError::LeaseLost { .. }));

    let complete_err = storage
        .complete_workflow(&wf_id, "worker-1", 1, json!("stale"))
        .await
        .unwrap_err();
    assert!(matches!(complete_err, DurableError::LeaseLost { .. }));

    // Worker 2 with valid attempt 2 still succeeds.
    assert!(
        storage
            .renew_lease(&wf_id, "worker-2", 2, Duration::from_secs(30))
            .await
            .unwrap()
    );
    storage
        .complete_workflow(&wf_id, "worker-2", 2, json!("winner"))
        .await
        .unwrap();
}

async fn fencing_rejects_aba_same_worker_and_expired_lease<S: Storage>(storage: &S) {
    let queue = uid("q-aba");
    let wf_id = uid("wf-aba");
    let now = storage.server_now().await.unwrap();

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

    // Same worker claims with a short lease.
    let c1 = storage
        .claim_next_workflow("same-worker", &queue, Duration::from_millis(60))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c1.record.attempt, 1);

    // Let lease expire WITHOUT any other worker reclaiming it yet.
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Expired lease MUST be rejected even before another worker reclaims!
    assert!(
        !storage
            .renew_lease(&wf_id, "same-worker", 1, Duration::from_secs(30))
            .await
            .unwrap(),
        "expired lease must not be renewable"
    );
    let exp_err = storage
        .append_journal(
            &wf_id,
            "same-worker",
            1,
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 0,
                kind: EntryKind::Step {
                    name: "after-expiry".into(),
                    outcome: StepOutcome::Ok(json!(1)),
                },
                created_at: c1.claimed_at,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(exp_err, DurableError::LeaseLost { .. }));

    // Now the SAME worker_id reclaims (attempt 2): ABA scenario.
    let c2 = storage
        .claim_next_workflow("same-worker", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c2.record.attempt, 2);

    // Stale attempt 1 from the SAME worker_id MUST be rejected!
    assert!(
        !storage
            .renew_lease(&wf_id, "same-worker", 1, Duration::from_secs(30))
            .await
            .unwrap()
    );
    let aba_complete = storage
        .complete_workflow(&wf_id, "same-worker", 1, json!("stale-aba"))
        .await
        .unwrap_err();
    assert!(matches!(aba_complete, DurableError::LeaseLost { .. }));

    // Active attempt 2 succeeds.
    storage
        .complete_workflow(&wf_id, "same-worker", 2, json!("fresh-attempt"))
        .await
        .unwrap();
}

async fn journal_seq_uniqueness_and_ordering<S: Storage>(storage: &S) {
    let queue = uid("q-journal");
    let wf_id = uid("wf-journal");
    let now = storage.server_now().await.unwrap();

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

    let claimed = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let attempt = claimed.record.attempt;

    // Append out-of-order seqs to verify get_journal returns ascending order.
    for seq in [2u64, 0, 1] {
        storage
            .append_journal(
                &wf_id,
                "w1",
                attempt,
                JournalEntry {
                    workflow_id: wf_id.clone(),
                    seq,
                    kind: EntryKind::Step {
                        name: format!("step-{seq}"),
                        outcome: StepOutcome::Ok(json!(seq)),
                    },
                    created_at: claimed.claimed_at,
                },
            )
            .await
            .unwrap();
    }

    // Duplicate seq must fail with DuplicateSeq.
    let dup_err = storage
        .append_journal(
            &wf_id,
            "w1",
            attempt,
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 1,
                kind: EntryKind::Step {
                    name: "dup".into(),
                    outcome: StepOutcome::Ok(json!(99)),
                },
                created_at: claimed.claimed_at,
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(dup_err, DurableError::DuplicateSeq { seq: 1, .. }),
        "expected DuplicateSeq, got {dup_err:?}"
    );

    let journal = storage.get_journal(&wf_id).await.unwrap();
    assert_eq!(journal.len(), 3);
    assert_eq!(
        journal.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );

    // Missing workflow returns WorkflowNotFound.
    let missing = storage.get_journal(&uid("missing")).await.unwrap_err();
    assert!(matches!(missing, DurableError::WorkflowNotFound(_)));

    storage
        .complete_workflow(&wf_id, "w1", attempt, json!(null))
        .await
        .unwrap();
}

async fn signal_fifo_atomic_consume_validation_and_terminal_rejection<S: Storage>(storage: &S) {
    let queue = uid("q-sig");
    let wf_id = uid("wf-sig");
    let now = storage.server_now().await.unwrap();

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

    // Buffer signals in FIFO order (including one malformed payload between valid ones).
    storage
        .send_signal(&wf_id, "evt", json!("first"))
        .await
        .unwrap();
    storage
        .send_signal(&wf_id, "evt", json!(12345))
        .await
        .unwrap();
    storage
        .send_signal(&wf_id, "evt", json!("second"))
        .await
        .unwrap();

    let claimed = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    let attempt = claimed.record.attempt;

    let p1 = storage
        .consume_signal_and_journal(&wf_id, "w1", attempt, "evt", 0, None)
        .await
        .unwrap();
    assert_eq!(p1, Some(json!("first")));

    // Duplicate seq MUST fail with DuplicateSeq AND preserve unconsumed signals (atomic rollback).
    let dup = storage
        .consume_signal_and_journal(&wf_id, "w1", attempt, "evt", 0, None)
        .await
        .unwrap_err();
    assert!(
        matches!(dup, DurableError::DuplicateSeq { seq: 0, .. }),
        "expected DuplicateSeq, got {dup:?}"
    );

    // Validator rejects integer `12345` (dead-lettering it without journaling) and consumes `"second"`.
    let only_strings = |val: &Value| -> Result<(), String> {
        if val.is_string() {
            Ok(())
        } else {
            Err("expected string".into())
        }
    };
    let p2 = storage
        .consume_signal_and_journal(&wf_id, "w1", attempt, "evt", 1, Some(&only_strings))
        .await
        .unwrap();
    assert_eq!(p2, Some(json!("second")));

    let p3 = storage
        .consume_signal_and_journal(&wf_id, "w1", attempt, "evt", 2, None)
        .await
        .unwrap();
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
        .complete_workflow(&wf_id, "w1", attempt, json!(null))
        .await
        .unwrap();

    // Sending a signal to a terminal workflow MUST be rejected with WorkflowTerminal.
    let term_err = storage
        .send_signal(&wf_id, "evt", json!("late"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            term_err,
            DurableError::WorkflowTerminal {
                status: WorkflowStatus::Completed,
                ..
            }
        ),
        "expected WorkflowTerminal, got {term_err:?}"
    );
}

async fn suspend_anti_lost_wakeup_and_timer_eligibility<S: Storage>(storage: &S) {
    let queue = uid("q-wake");
    let wf_id = uid("wf-wake");
    let now = storage.server_now().await.unwrap();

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
    let c = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "w1",
            c.record.attempt,
            SuspendReason::Timer {
                wake_at: c.claimed_at - chrono::Duration::seconds(1),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        storage.get_workflow(&wf_id).await.unwrap().unwrap().status,
        WorkflowStatus::Pending
    );

    // 2. Pure Signal suspend with pre-existing signal -> MUST transition to Pending.
    let c = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .send_signal(&wf_id, "pre-buf", json!(1))
        .await
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "w1",
            c.record.attempt,
            SuspendReason::Signal {
                name: "pre-buf".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        storage.get_workflow(&wf_id).await.unwrap().unwrap().status,
        WorkflowStatus::Pending
    );

    // 3. SignalOrTimer suspend with pre-existing signal -> MUST transition to Pending.
    let c = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .send_signal(&wf_id, "ready", json!(true))
        .await
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "w1",
            c.record.attempt,
            SuspendReason::SignalOrTimer {
                name: "ready".into(),
                wake_at: c.claimed_at + chrono::Duration::seconds(60),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        storage.get_workflow(&wf_id).await.unwrap().unwrap().status,
        WorkflowStatus::Pending
    );

    // 4. SignalOrTimer suspend: wrong signal name does NOT wake; matching signal DOES wake.
    let c = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "w1",
            c.record.attempt,
            SuspendReason::SignalOrTimer {
                name: "later".into(),
                wake_at: c.claimed_at + chrono::Duration::seconds(60),
            },
        )
        .await
        .unwrap();
    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Suspended);
    assert_eq!(rec.waiting_signal.as_deref(), Some("later"));

    storage
        .send_signal(&wf_id, "unrelated", json!(0))
        .await
        .unwrap();
    assert_eq!(
        storage.get_workflow(&wf_id).await.unwrap().unwrap().status,
        WorkflowStatus::Suspended,
        "unrelated signal must not wake suspended workflow"
    );

    storage
        .send_signal(&wf_id, "later", json!("arrived"))
        .await
        .unwrap();
    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Pending);
    assert!(rec.waiting_signal.is_none());
    assert!(rec.wake_at.is_none());

    // 5. Future timer is NOT claimable before wake_at and IS claimable once elapsed.
    let c = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "w1",
            c.record.attempt,
            SuspendReason::Timer {
                wake_at: c.claimed_at + chrono::Duration::milliseconds(80),
            },
        )
        .await
        .unwrap();
    assert!(
        storage
            .claim_next_workflow("w1", &queue, Duration::from_secs(30))
            .await
            .unwrap()
            .is_none(),
        "future timer must not be claimed early"
    );
    tokio::time::sleep(Duration::from_millis(130)).await;
    let woken = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .expect("elapsed timer must become claimable");
    assert_eq!(woken.record.id, wf_id);

    storage.cancel_workflow(&wf_id).await.unwrap();
}

async fn cancel_workflow_lifecycle_and_fencing<S: Storage>(storage: &S) {
    let queue = uid("q-cancel");
    let wf_running = uid("wf-cancel-run");
    let wf_susp = uid("wf-cancel-susp");
    let now = storage.server_now().await.unwrap();

    // Cancel Running workflow -> clears lease & fences in-flight worker.
    storage
        .create_workflow(WorkflowRecord::new_on_queue(
            wf_running.clone(),
            "wf".into(),
            queue.clone(),
            json!(null),
            now,
        ))
        .await
        .unwrap();
    let c = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    assert!(storage.cancel_workflow(&wf_running).await.unwrap());
    let rec = storage.get_workflow(&wf_running).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Cancelled);
    assert!(rec.lease_owner.is_none());
    assert!(rec.lease_expires_at.is_none());

    assert!(
        !storage
            .renew_lease(&wf_running, "w1", c.record.attempt, Duration::from_secs(30))
            .await
            .unwrap()
    );
    let write_err = storage
        .complete_workflow(&wf_running, "w1", c.record.attempt, json!("late"))
        .await
        .unwrap_err();
    assert!(matches!(write_err, DurableError::LeaseLost { .. }));

    // Cancelling an already terminal workflow returns Ok(false).
    assert!(!storage.cancel_workflow(&wf_running).await.unwrap());

    // Sending a signal to a Cancelled workflow returns WorkflowTerminal.
    let sig_err = storage
        .send_signal(&wf_running, "evt", json!(1))
        .await
        .unwrap_err();
    assert!(matches!(
        sig_err,
        DurableError::WorkflowTerminal {
            status: WorkflowStatus::Cancelled,
            ..
        }
    ));

    // Cancel Suspended workflow -> clears wake_at and waiting_signal.
    storage
        .create_workflow(WorkflowRecord::new_on_queue(
            wf_susp.clone(),
            "wf".into(),
            queue.clone(),
            json!(null),
            now,
        ))
        .await
        .unwrap();
    let c = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .suspend_workflow(
            &wf_susp,
            "w1",
            c.record.attempt,
            SuspendReason::SignalOrTimer {
                name: "sig".into(),
                wake_at: c.claimed_at + chrono::Duration::seconds(60),
            },
        )
        .await
        .unwrap();
    assert!(storage.cancel_workflow(&wf_susp).await.unwrap());
    let rec = storage.get_workflow(&wf_susp).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Cancelled);
    assert!(rec.wake_at.is_none());
    assert!(rec.waiting_signal.is_none());

    // Cancel non-existent workflow -> WorkflowNotFound.
    let missing = storage
        .cancel_workflow(&uid("no-such-wf"))
        .await
        .unwrap_err();
    assert!(matches!(missing, DurableError::WorkflowNotFound(_)));
}

async fn release_lease_backoff_and_failure_counting<S: Storage>(storage: &S) {
    let queue = uid("q-release");
    let wf_id = uid("wf-release");
    let now = storage.server_now().await.unwrap();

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

    // Release with zero backoff and count_failure = false -> immediately Pending, failures = 0.
    let c1 = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .release_lease(&wf_id, "w1", c1.record.attempt, Duration::ZERO, false)
        .await
        .unwrap();
    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Pending);
    assert_eq!(rec.consecutive_failures, 0);

    // Release with backoff and count_failure = true -> Suspended until backoff elapses, failures = 1.
    let c2 = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .release_lease(
            &wf_id,
            "w1",
            c2.record.attempt,
            Duration::from_millis(80),
            true,
        )
        .await
        .unwrap();
    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Suspended);
    assert_eq!(rec.consecutive_failures, 1);

    assert!(
        storage
            .claim_next_workflow("w1", &queue, Duration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );
    tokio::time::sleep(Duration::from_millis(130)).await;
    let c3 = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .expect("workflow should become claimable after release backoff");
    assert_eq!(c3.record.consecutive_failures, 1);

    // Healthy suspend_workflow resets consecutive_failures back to 0.
    storage
        .suspend_workflow(
            &wf_id,
            "w1",
            c3.record.attempt,
            SuspendReason::Timer {
                wake_at: c3.claimed_at - chrono::Duration::seconds(1),
            },
        )
        .await
        .unwrap();
    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Pending);
    assert_eq!(rec.consecutive_failures, 0);

    // fail_workflow clears output and marks Failed.
    let c4 = storage
        .claim_next_workflow("w1", &queue, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .fail_workflow(&wf_id, "w1", c4.record.attempt, "boom".into())
        .await
        .unwrap();
    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Failed);
    assert!(rec.output.is_none());
    assert_eq!(rec.error.as_deref(), Some("boom"));
}

async fn pagination_and_workflow_summary<S: Storage>(storage: &S) {
    let queue = uid("q-page");
    let prefix = uid("pg");
    let now = storage.server_now().await.unwrap();

    for i in 0..5 {
        let id = format!("{prefix}-{i}");
        storage
            .create_workflow(WorkflowRecord::new_on_queue(
                id,
                if i % 2 == 0 {
                    "alpha".into()
                } else {
                    "beta".into()
                },
                queue.clone(),
                json!(i),
                now,
            ))
            .await
            .unwrap();
    }

    // Complete 2 of them.
    for _ in 0..2 {
        let c = storage
            .claim_next_workflow("w1", &queue, Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        storage
            .complete_workflow(&c.record.id, "w1", c.record.attempt, json!("ok"))
            .await
            .unwrap();
    }

    // Paginate with limit=2 over this isolated queue.
    let p1 = storage
        .list_workflows_page(&ListWorkflowsQuery {
            queue: Some(queue.clone()),
            limit: 2,
            offset: 0,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(p1.total, 5);
    assert_eq!(p1.workflows.len(), 2);
    assert!(p1.has_more);

    let p2 = storage
        .list_workflows_page(&ListWorkflowsQuery {
            queue: Some(queue.clone()),
            limit: 2,
            offset: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(p2.total, 5);
    assert_eq!(p2.workflows.len(), 2);
    assert!(p2.has_more);

    let p3 = storage
        .list_workflows_page(&ListWorkflowsQuery {
            queue: Some(queue.clone()),
            limit: 2,
            offset: 4,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(p3.total, 5);
    assert_eq!(p3.workflows.len(), 1);
    assert!(!p3.has_more);

    // Filter by status + search.
    let completed = storage
        .list_workflows_page(&ListWorkflowsQuery {
            status: Some(WorkflowStatus::Completed),
            queue: Some(queue.clone()),
            search: Some(prefix.to_uppercase()),
            limit: 10,
            offset: 0,
        })
        .await
        .unwrap();
    assert_eq!(completed.total, 2);
    assert_eq!(completed.workflows.len(), 2);

    // Summary reflects queues and non-zero totals.
    let summary = storage.workflow_summary().await.unwrap();
    assert!(summary.queues.contains(&queue));
    assert!(summary.total >= 5);
    assert!(summary.completed >= 2);
    assert!(summary.pending >= 3);
}

async fn concurrent_claim_mutual_exclusion<S: Storage>(storage: &S) {
    let queue = uid("q-race");
    let wf_id = uid("wf-race");
    let now = storage.server_now().await.unwrap();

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

    // Launch 8 concurrent claims on the same queue; exactly 1 must win.
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut futs = Vec::new();
    for i in 0..8 {
        let b = Arc::clone(&barrier);
        let q = queue.clone();
        futs.push(async move {
            b.wait().await;
            storage
                .claim_next_workflow(&format!("racer-{i}"), &q, Duration::from_secs(30))
                .await
                .unwrap()
        });
    }

    // Drive all 8 futures concurrently using tokio::join! via FuturesUnordered-free Vec polling.
    let results = join_all(futs).await;
    let winners: Vec<_> = results.into_iter().flatten().collect();
    assert_eq!(
        winners.len(),
        1,
        "exactly one concurrent claimant must win the workflow"
    );
    let winner = &winners[0];
    assert_eq!(winner.record.id, wf_id);
    storage
        .complete_workflow(
            &wf_id,
            winner.record.lease_owner.as_deref().unwrap(),
            winner.record.attempt,
            json!("won"),
        )
        .await
        .unwrap();
}

/// Minimal dependency-free `join_all` for driving a Vec of identical futures concurrently.
async fn join_all<F, T>(futs: Vec<F>) -> Vec<T>
where
    F: std::future::Future<Output = T>,
    T: Unpin,
{
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct JoinAll<F, T> {
        elems: Vec<Option<Pin<Box<F>>>>,
        outputs: Vec<Option<T>>,
    }

    impl<F: std::future::Future<Output = T>, T: Unpin> std::future::Future for JoinAll<F, T> {
        type Output = Vec<T>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let mut all_done = true;
            let this = self.as_mut().get_mut();
            for (slot, out) in this.elems.iter_mut().zip(this.outputs.iter_mut()) {
                if let Some(fut) = slot.as_mut() {
                    match fut.as_mut().poll(cx) {
                        Poll::Ready(val) => {
                            *out = Some(val);
                            *slot = None;
                        }
                        Poll::Pending => {
                            all_done = false;
                        }
                    }
                }
            }
            if all_done {
                Poll::Ready(this.outputs.drain(..).map(|o| o.unwrap()).collect())
            } else {
                Poll::Pending
            }
        }
    }

    let len = futs.len();
    JoinAll {
        elems: futs.into_iter().map(|f| Some(Box::pin(f))).collect(),
        outputs: (0..len).map(|_| None).collect(),
    }
    .await
}
