use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use durable_core::{
    DurableEngine, DurableError, EntryKind, InMemoryStorage, JournalEntry, ListWorkflowsPage,
    ListWorkflowsQuery, RetryPolicy, SignalValidator, StepError, StepOutcome, Storage,
    SuspendReason, WorkerConfig, WorkflowContext, WorkflowRecord, WorkflowStatus, WorkflowSummary,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[cfg(feature = "conformance")]
#[tokio::test]
async fn in_memory_storage_passes_full_conformance_suite() {
    let storage = InMemoryStorage::new();
    durable_core::conformance::run_all(&storage).await;
}

#[tokio::test]
async fn manual_clock_drives_in_memory_lease_and_timer_deterministically() {
    let start = Utc::now();
    let (storage, clock) = InMemoryStorage::with_manual_clock(start);
    storage
        .create_workflow(WorkflowRecord::new(
            "wf-clock".into(),
            "wf".into(),
            json!(null),
            start,
        ))
        .await
        .unwrap();

    let c1 = storage
        .claim_next_workflow("w1", "default", Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c1.claimed_at, start);

    // Advance 9s: lease is still valid.
    clock.advance(Duration::from_secs(9));
    assert!(
        storage
            .renew_lease("wf-clock", "w1", 1, Duration::from_secs(10))
            .await
            .unwrap()
    );

    // Advance 10s: lease expired at t=19s.
    clock.advance(Duration::from_secs(10));
    assert!(
        !storage
            .renew_lease("wf-clock", "w1", 1, Duration::from_secs(10))
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn dropping_worker_handle_stops_loop_without_busy_spin() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage).build();

    // Drop WorkerHandle directly without calling shutdown() or abort().
    {
        let _worker = engine
            .spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(20)));
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    // Give the runtime time to observe shutdown_tx drop and terminate the loop cleanly.
    tokio::time::sleep(Duration::from_millis(50)).await;
}

#[tokio::test]
async fn worker_abort_stops_in_flight_workflow_and_heartbeat_tasks() {
    let storage = InMemoryStorage::new();
    let started = Arc::new(AtomicBool::new(false));
    let completed_after_abort = Arc::new(AtomicBool::new(false));

    let s = Arc::clone(&started);
    let c = Arc::clone(&completed_after_abort);
    let engine = DurableEngine::builder(storage.clone())
        .register_fn("long-wf", move |ctx: WorkflowContext, _: ()| {
            let s = Arc::clone(&s);
            let c = Arc::clone(&c);
            async move {
                ctx.step("slow", || {
                    let s = Arc::clone(&s);
                    let c = Arc::clone(&c);
                    async move {
                        s.store(true, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        c.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                })
                .no_retry()
                .await
            }
        })
        .build();

    let wf_id = engine.start_by_name("long-wf", ()).await.unwrap();
    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("w-abort")
            .with_lease_duration(Duration::from_millis(120))
            .with_heartbeat_interval(Duration::from_millis(30))
            .with_poll_interval(Duration::from_millis(10)),
    );

    // Wait for step to start executing.
    for _ in 0..50 {
        if started.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(started.load(Ordering::SeqCst));

    // Abort immediately: must abort both workflow task AND heartbeat task.
    worker.abort();

    // Wait past lease_duration (120ms) and step duration (400ms).
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert!(
        !completed_after_abort.load(Ordering::SeqCst),
        "in-flight workflow task must be aborted when WorkerHandle::abort() is called"
    );

    // Lease must have expired because heartbeat task was also aborted, allowing reclaim.
    let reclaimed = storage
        .claim_next_workflow("w-new", "default", Duration::from_secs(10))
        .await
        .unwrap();
    assert!(
        reclaimed.is_some() && reclaimed.unwrap().record.id == wf_id,
        "expired lease must be reclaimable after abort"
    );
}

#[tokio::test]
async fn panicking_workflow_is_caught_and_fails_at_max_attempts() {
    let storage = InMemoryStorage::new();
    let attempts = Arc::new(AtomicU32::new(0));
    let a = Arc::clone(&attempts);

    let engine = DurableEngine::builder(storage.clone())
        .register_fn("panic-wf", move |_ctx: WorkflowContext, _: ()| {
            let a = Arc::clone(&a);
            async move {
                a.fetch_add(1, Ordering::SeqCst);
                panic!("boom inside workflow");
                #[allow(unreachable_code)]
                Ok(())
            }
        })
        .build();

    let wf_id = engine.start_by_name("panic-wf", ()).await.unwrap();
    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_poll_interval(Duration::from_millis(10))
            .with_release_backoff(Duration::from_millis(15))
            .with_max_workflow_attempts(Some(3)),
    );

    let err = engine
        .wait_for_result::<()>(&wf_id, Duration::from_secs(5))
        .await
        .unwrap_err();
    worker.shutdown().await;

    assert!(
        matches!(err, DurableError::WorkflowFailed(msg) if msg.contains("boom inside workflow"))
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn healthy_workflow_with_many_sleeps_does_not_hit_max_workflow_attempts() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage)
        .register_fn(
            "many-sleeps",
            |ctx: WorkflowContext, count: u32| async move {
                for i in 0..count {
                    ctx.sleep(format!("s-{i}"), Duration::from_millis(5))
                        .await?;
                }
                Ok(count)
            },
        )
        .build();

    let wf_id = engine.start_by_name("many-sleeps", 5u32).await.unwrap();
    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_poll_interval(Duration::from_millis(5))
            .with_max_workflow_attempts(Some(2)), // Only 2 max failures, yet 5 sleeps must succeed!
    );

    let res: u32 = engine
        .wait_for_result(&wf_id, Duration::from_secs(5))
        .await
        .unwrap();
    worker.shutdown().await;
    assert_eq!(res, 5);
}

#[tokio::test]
async fn unregistered_workflow_releases_lease_instead_of_failing() {
    let storage = InMemoryStorage::new();

    // Producer engine knows the workflow type; old worker does NOT.
    let producer = DurableEngine::builder(storage.clone())
        .register_fn(
            "v2-wf",
            |_ctx: WorkflowContext, x: i32| async move { Ok(x + 1) },
        )
        .build();
    let old_worker_engine = DurableEngine::builder(storage.clone()).build();

    let wf_id = producer.start_by_name("v2-wf", 41).await.unwrap();

    // Old worker claims it, sees it's unregistered, releases lease with backoff (does NOT fail!).
    let claimed = old_worker_engine
        .run_once(
            "old-worker",
            Duration::from_secs(10),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
    assert!(claimed);

    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    assert_ne!(
        rec.status,
        WorkflowStatus::Failed,
        "unregistered workflow must not be permanently failed"
    );

    // Wait for release backoff, then new worker executes and completes it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let new_worker = producer
        .spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let out: i32 = producer
        .wait_for_result(&wf_id, Duration::from_secs(5))
        .await
        .unwrap();
    new_worker.shutdown().await;
    assert_eq!(out, 42);
}

/// Wrapper storage that injects a transient `DurableError::Storage` on the first `append_journal`.
#[derive(Clone)]
struct FlakyAppendStorage {
    inner: InMemoryStorage,
    fail_once: Arc<AtomicBool>,
}

#[async_trait]
impl Storage for FlakyAppendStorage {
    async fn server_now(&self) -> Result<DateTime<Utc>, DurableError> {
        self.inner.server_now().await
    }
    async fn create_workflow(&self, record: WorkflowRecord) -> Result<(), DurableError> {
        self.inner.create_workflow(record).await
    }
    async fn get_workflow(&self, id: &str) -> Result<Option<WorkflowRecord>, DurableError> {
        self.inner.get_workflow(id).await
    }
    async fn list_workflows_page(
        &self,
        query: &ListWorkflowsQuery,
    ) -> Result<ListWorkflowsPage, DurableError> {
        self.inner.list_workflows_page(query).await
    }
    async fn workflow_summary(&self) -> Result<WorkflowSummary, DurableError> {
        self.inner.workflow_summary().await
    }
    async fn claim_next_workflow(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
    ) -> Result<Option<durable_core::ClaimedWorkflow>, DurableError> {
        self.inner
            .claim_next_workflow(worker_id, queue, lease_duration)
            .await
    }
    async fn renew_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        lease_duration: Duration,
    ) -> Result<bool, DurableError> {
        self.inner
            .renew_lease(workflow_id, worker_id, attempt, lease_duration)
            .await
    }
    async fn release_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        backoff: Duration,
        count_failure: bool,
    ) -> Result<(), DurableError> {
        self.inner
            .release_lease(workflow_id, worker_id, attempt, backoff, count_failure)
            .await
    }
    async fn append_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        entry: JournalEntry,
    ) -> Result<(), DurableError> {
        if self.fail_once.swap(false, Ordering::SeqCst) {
            return Err(DurableError::Storage("simulated transient DB reset".into()));
        }
        self.inner
            .append_journal(workflow_id, worker_id, attempt, entry)
            .await
    }
    async fn get_journal(&self, workflow_id: &str) -> Result<Vec<JournalEntry>, DurableError> {
        self.inner.get_journal(workflow_id).await
    }
    async fn complete_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        output: Value,
    ) -> Result<(), DurableError> {
        self.inner
            .complete_workflow(workflow_id, worker_id, attempt, output)
            .await
    }
    async fn fail_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        error: String,
    ) -> Result<(), DurableError> {
        self.inner
            .fail_workflow(workflow_id, worker_id, attempt, error)
            .await
    }
    async fn suspend_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        reason: SuspendReason,
    ) -> Result<(), DurableError> {
        self.inner
            .suspend_workflow(workflow_id, worker_id, attempt, reason)
            .await
    }
    async fn cancel_workflow(&self, workflow_id: &str) -> Result<bool, DurableError> {
        self.inner.cancel_workflow(workflow_id).await
    }
    async fn send_signal(
        &self,
        workflow_id: &str,
        signal_name: &str,
        payload: Value,
    ) -> Result<(), DurableError> {
        self.inner
            .send_signal(workflow_id, signal_name, payload)
            .await
    }
    async fn consume_signal_and_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        signal_name: &str,
        seq: u64,
        validate: Option<SignalValidator<'_>>,
    ) -> Result<Option<Value>, DurableError> {
        self.inner
            .consume_signal_and_journal(workflow_id, worker_id, attempt, signal_name, seq, validate)
            .await
    }
}

#[tokio::test]
async fn transient_storage_error_releases_lease_and_recovers_even_if_swallowed() {
    let flaky = FlakyAppendStorage {
        inner: InMemoryStorage::new(),
        fail_once: Arc::new(AtomicBool::new(true)),
    };

    let engine = DurableEngine::builder(flaky.clone())
        .register_fn("swallow-wf", |ctx: WorkflowContext, _: ()| async move {
            // Deliberately try to swallow any error (simulating careless user code).
            let val = ctx
                .step("s1", || async { Ok::<_, StepError>("good".to_string()) })
                .no_retry()
                .await
                .unwrap_or_else(|_| "swallowed-fallback".to_string());
            Ok(val)
        })
        .build();

    let wf_id = engine.start_by_name("swallow-wf", ()).await.unwrap();
    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_poll_interval(Duration::from_millis(10))
            .with_release_backoff(Duration::from_millis(20)),
    );

    // First turn hits simulated DB error; sticky fatal error prevents completing with
    // "swallowed-fallback", releases lease, and second turn succeeds with "good"!
    let result: String = engine
        .wait_for_result(&wf_id, Duration::from_secs(5))
        .await
        .unwrap();
    worker.shutdown().await;
    assert_eq!(result, "good");
}

#[tokio::test]
async fn swallowed_non_determinism_cannot_escape_and_does_not_corrupt_cursor() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage.clone())
        .register_fn("nondet-swallow", |ctx: WorkflowContext, _: ()| async move {
            // Swallows NonDeterminism error on first step and tries to return Ok!
            let _ = ctx
                .step("step-b", || async { Ok::<_, StepError>(2) })
                .no_retry()
                .await;
            Ok("should-not-succeed".to_string())
        })
        .build();

    let wf_id = engine.start_by_name("nondet-swallow", ()).await.unwrap();
    // Seed a conflicting journal entry at seq 0 (`step-a`).
    let c = storage
        .claim_next_workflow("seed", "default", Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .append_journal(
            &wf_id,
            "seed",
            c.record.attempt,
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 0,
                kind: EntryKind::Step {
                    name: "step-a".into(),
                    outcome: StepOutcome::Ok(json!(1)),
                },
                created_at: c.claimed_at,
            },
        )
        .await
        .unwrap();
    storage
        .release_lease(&wf_id, "seed", c.record.attempt, Duration::ZERO, false)
        .await
        .unwrap();

    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let err = engine
        .wait_for_result::<String>(&wf_id, Duration::from_secs(5))
        .await
        .unwrap_err();
    worker.shutdown().await;

    assert!(
        matches!(err, DurableError::WorkflowFailed(ref msg) if msg.contains("non-determinism")),
        "expected WorkflowFailed(non-determinism), got {err:?}"
    );
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Approval {
    approved_by: String,
}

#[tokio::test]
async fn malformed_signal_is_skipped_without_failing_workflow_or_polluting_journal() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage.clone())
        .register_fn("sig-wf", |ctx: WorkflowContext, _: ()| async move {
            let approval: Approval = ctx.wait_signal("approval").await?;
            Ok(approval.approved_by)
        })
        .build();

    let wf_id = engine.start_by_name("sig-wf", ()).await.unwrap();
    // Send a malformed payload first, then a valid payload.
    engine
        .send_signal(&wf_id, "approval", json!({ "wrong_field": 123 }))
        .await
        .unwrap();
    engine
        .send_signal(
            &wf_id,
            "approval",
            Approval {
                approved_by: "alice".into(),
            },
        )
        .await
        .unwrap();

    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let out: String = engine
        .wait_for_result(&wf_id, Duration::from_secs(5))
        .await
        .unwrap();
    worker.shutdown().await;

    assert_eq!(out, "alice");
    let journal = engine.get_journal(&wf_id).await.unwrap();
    assert_eq!(
        journal.len(),
        1,
        "only the valid signal should be journaled"
    );
}

#[tokio::test]
async fn wait_signal_timeout_fast_path_avoids_timer_entry_and_replays_cleanly() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage)
        .register_fn("fast-sig", |ctx: WorkflowContext, _: ()| async move {
            let got: Option<String> = ctx
                .wait_signal_timeout("ping", Duration::from_secs(60))
                .await?;
            ctx.sleep("after", Duration::from_millis(15)).await?;
            Ok(got.unwrap_or_default())
        })
        .build();

    let wf_id = engine.start_by_name("fast-sig", ()).await.unwrap();
    // Deliver signal BEFORE worker starts so fast-path hits on Turn 1, then Turn 2 replays it!
    engine.send_signal(&wf_id, "ping", "pong").await.unwrap();

    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let out: String = engine
        .wait_for_result(&wf_id, Duration::from_secs(5))
        .await
        .unwrap();
    worker.shutdown().await;

    assert_eq!(out, "pong");
    let journal = engine.get_journal(&wf_id).await.unwrap();
    assert_eq!(
        journal.len(),
        2,
        "fast path should record [Signal, Timer(after)] without redundant timeout timer"
    );
    assert!(matches!(journal[0].kind, EntryKind::Signal { .. }));
    assert!(matches!(journal[1].kind, EntryKind::Timer { .. }));
}

#[tokio::test]
async fn concurrent_join_on_workflow_context_serializes_cleanly_without_seq_collision() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage)
        .register_fn("join-wf", |ctx: WorkflowContext, _: ()| async move {
            let (a, b) = tokio::try_join!(
                ctx.step("a", || async {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    Ok::<_, StepError>(10)
                })
                .no_retry(),
                ctx.step("b", || async { Ok::<_, StepError>(20) })
                    .no_retry(),
            )?;
            ctx.sleep("pause", Duration::from_millis(15)).await?;
            Ok(a + b)
        })
        .build();

    let wf_id = engine.start_by_name("join-wf", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let out: i32 = engine
        .wait_for_result(&wf_id, Duration::from_secs(5))
        .await
        .unwrap();
    worker.shutdown().await;
    assert_eq!(out, 30);
}

#[tokio::test]
async fn select_dropping_parked_sleep_does_not_leak_stale_suspend() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage)
        .register_fn("select-drop", |ctx: WorkflowContext, _: ()| async move {
            // Branch 1 parks a sleep (setting pending_suspend), branch 2 completes immediately
            // and drops branch 1, then we yield_now() with in_flight_io == 0.
            // Without SuspendGuard, yield_now() would spuriously suspend the workflow!
            let winner = tokio::select! {
                biased;
                _ = ctx.sleep("cancelled-sleep", Duration::from_secs(60)) => "sleep".to_string(),
                res = ctx.step("fast", || async {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    Ok::<_, StepError>("fast".to_string())
                }).no_retry() => res?,
            };
            tokio::task::yield_now().await;
            Ok(winner)
        })
        .build();

    let wf_id = engine.start_by_name("select-drop", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let out: String = engine
        .wait_for_result(&wf_id, Duration::from_secs(3))
        .await
        .unwrap();
    worker.shutdown().await;
    assert_eq!(out, "fast");
}

#[test]
fn retry_policy_handles_extreme_values_without_panic() {
    let extreme = RetryPolicy {
        max_attempts: 5,
        initial_delay: Duration::MAX,
        max_delay: Duration::MAX,
        multiplier: f64::NAN,
        jitter: true,
    };
    let d = extreme.delay_for_attempt(10);
    assert!(d > Duration::ZERO);

    let neg = RetryPolicy {
        max_attempts: 3,
        initial_delay: Duration::from_millis(50),
        max_delay: Duration::from_secs(1),
        multiplier: -5.0,
        jitter: false,
    };
    assert_eq!(neg.delay_for_attempt(2), Duration::from_millis(50));
}

#[tokio::test]
async fn sleep_duration_overflow_returns_error_instead_of_panicking() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage)
        .register_fn("overflow-sleep", |ctx: WorkflowContext, _: ()| async move {
            ctx.sleep("huge", Duration::from_secs(i64::MAX as u64 / 2))
                .await
        })
        .build();

    let wf_id = engine.start_by_name("overflow-sleep", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let err = engine
        .wait_for_result::<()>(&wf_id, Duration::from_secs(3))
        .await
        .unwrap_err();
    worker.shutdown().await;
    assert!(matches!(err, DurableError::WorkflowFailed(_)));
}

#[tokio::test]
async fn wait_for_result_with_duration_max_does_not_panic() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage)
        .register_fn("quick", |_ctx: WorkflowContext, _: ()| async move {
            Ok("done".to_string())
        })
        .build();

    let wf_id = engine.start_by_name("quick", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let out: String = engine.wait_for_result(&wf_id, Duration::MAX).await.unwrap();
    worker.shutdown().await;
    assert_eq!(out, "done");
}

#[test]
fn error_classification_treats_storage_as_retryable_infra_not_business() {
    let storage_err = DurableError::Storage("conn reset".into());
    assert!(storage_err.is_retryable_infra());
    assert!(storage_err.is_runtime_error());
    assert!(!storage_err.is_business_error());

    let dup_err = DurableError::DuplicateSeq {
        workflow_id: "w".into(),
        seq: 0,
    };
    assert!(dup_err.is_control_flow());
    assert!(!dup_err.is_business_error());

    let step_err = DurableError::StepFailed {
        name: "s".into(),
        message: "bad".into(),
    };
    assert!(step_err.is_business_error());
    assert!(!step_err.is_runtime_error());
}

#[derive(Clone)]
struct FlakyRenewStorage {
    inner: InMemoryStorage,
    hang_forever: bool,
}

#[async_trait]
impl Storage for FlakyRenewStorage {
    async fn server_now(&self) -> Result<DateTime<Utc>, DurableError> {
        self.inner.server_now().await
    }
    async fn create_workflow(&self, record: WorkflowRecord) -> Result<(), DurableError> {
        self.inner.create_workflow(record).await
    }
    async fn get_workflow(&self, id: &str) -> Result<Option<WorkflowRecord>, DurableError> {
        self.inner.get_workflow(id).await
    }
    async fn list_workflows_page(
        &self,
        query: &ListWorkflowsQuery,
    ) -> Result<ListWorkflowsPage, DurableError> {
        self.inner.list_workflows_page(query).await
    }
    async fn workflow_summary(&self) -> Result<WorkflowSummary, DurableError> {
        self.inner.workflow_summary().await
    }
    async fn claim_next_workflow(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
    ) -> Result<Option<durable_core::ClaimedWorkflow>, DurableError> {
        self.inner
            .claim_next_workflow(worker_id, queue, lease_duration)
            .await
    }
    async fn renew_lease(
        &self,
        _workflow_id: &str,
        _worker_id: &str,
        _attempt: u32,
        _lease_duration: Duration,
    ) -> Result<bool, DurableError> {
        if self.hang_forever {
            std::future::pending::<()>().await;
        }
        Err(DurableError::Storage("simulated network partition".into()))
    }
    async fn release_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        backoff: Duration,
        count_failure: bool,
    ) -> Result<(), DurableError> {
        self.inner
            .release_lease(workflow_id, worker_id, attempt, backoff, count_failure)
            .await
    }
    async fn append_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        entry: JournalEntry,
    ) -> Result<(), DurableError> {
        self.inner
            .append_journal(workflow_id, worker_id, attempt, entry)
            .await
    }
    async fn get_journal(&self, workflow_id: &str) -> Result<Vec<JournalEntry>, DurableError> {
        self.inner.get_journal(workflow_id).await
    }
    async fn complete_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        output: Value,
    ) -> Result<(), DurableError> {
        self.inner
            .complete_workflow(workflow_id, worker_id, attempt, output)
            .await
    }
    async fn fail_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        error: String,
    ) -> Result<(), DurableError> {
        self.inner
            .fail_workflow(workflow_id, worker_id, attempt, error)
            .await
    }
    async fn suspend_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        reason: SuspendReason,
    ) -> Result<(), DurableError> {
        self.inner
            .suspend_workflow(workflow_id, worker_id, attempt, reason)
            .await
    }
    async fn cancel_workflow(&self, workflow_id: &str) -> Result<bool, DurableError> {
        self.inner.cancel_workflow(workflow_id).await
    }
    async fn send_signal(
        &self,
        workflow_id: &str,
        signal_name: &str,
        payload: Value,
    ) -> Result<(), DurableError> {
        self.inner
            .send_signal(workflow_id, signal_name, payload)
            .await
    }
    async fn consume_signal_and_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        signal_name: &str,
        seq: u64,
        validate: Option<SignalValidator<'_>>,
    ) -> Result<Option<Value>, DurableError> {
        self.inner
            .consume_signal_and_journal(workflow_id, worker_id, attempt, signal_name, seq, validate)
            .await
    }
}

#[tokio::test]
async fn partitioned_worker_aborts_local_execution_when_lease_deadline_elapses() {
    let storage = FlakyRenewStorage {
        inner: InMemoryStorage::new(),
        hang_forever: false,
    };
    let finished_step = Arc::new(AtomicBool::new(false));
    let f = Arc::clone(&finished_step);

    let engine = DurableEngine::builder(storage)
        .register_fn("partitioned", move |ctx: WorkflowContext, _: ()| {
            let f = Arc::clone(&f);
            async move {
                ctx.step("long", || {
                    let f = Arc::clone(&f);
                    async move {
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        f.store(true, Ordering::SeqCst);
                        Ok::<_, StepError>(())
                    }
                })
                .no_retry()
                .await
            }
        })
        .build();

    engine.start_by_name("partitioned", ()).await.unwrap();
    let start = std::time::Instant::now();
    // lease = 100ms, heartbeat = 30ms (always errors); local execution must abort around ~100ms,
    // NOT run the full 400ms step!
    engine
        .run_once(
            "w-part",
            Duration::from_millis(100),
            Duration::from_millis(30),
        )
        .await
        .unwrap();
    let elapsed = start.elapsed();

    assert!(
        !finished_step.load(Ordering::SeqCst),
        "step must be aborted locally once lease_duration elapses under transient renew errors"
    );
    assert!(
        elapsed < Duration::from_millis(300),
        "expected abort near 100ms lease deadline, took {elapsed:?}"
    );
}

#[tokio::test]
async fn worker_shutdown_respects_shutdown_timeout() {
    let storage = InMemoryStorage::new();
    let started = Arc::new(AtomicBool::new(false));
    let s = Arc::clone(&started);

    let engine = DurableEngine::builder(storage)
        .register_fn("hung", move |ctx: WorkflowContext, _: ()| {
            let s = Arc::clone(&s);
            async move {
                ctx.step("hang", || {
                    let s = Arc::clone(&s);
                    async move {
                        s.store(true, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        Ok::<_, StepError>(())
                    }
                })
                .no_retry()
                .await
            }
        })
        .build();

    engine.start_by_name("hung", ()).await.unwrap();
    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_poll_interval(Duration::from_millis(10))
            .with_shutdown_timeout(Some(Duration::from_millis(80))),
    );

    for _ in 0..50 {
        if started.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(started.load(Ordering::SeqCst));

    let start = std::time::Instant::now();
    worker.shutdown().await;
    assert!(
        start.elapsed() < Duration::from_millis(400),
        "shutdown should abort hung tasks after shutdown_timeout"
    );
}

#[tokio::test]
async fn blackholed_renew_lease_aborts_local_execution_at_lease_deadline() {
    let storage = FlakyRenewStorage {
        inner: InMemoryStorage::new(),
        hang_forever: true,
    };
    let finished_step = Arc::new(AtomicBool::new(false));
    let f = Arc::clone(&finished_step);

    let engine = DurableEngine::builder(storage)
        .register_fn("blackhole", move |ctx: WorkflowContext, _: ()| {
            let f = Arc::clone(&f);
            async move {
                ctx.step("long", || {
                    let f = Arc::clone(&f);
                    async move {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        f.store(true, Ordering::SeqCst);
                        Ok::<_, StepError>(())
                    }
                })
                .no_retry()
                .await
            }
        })
        .build();

    engine.start_by_name("blackhole", ()).await.unwrap();
    let start = std::time::Instant::now();
    engine
        .run_once(
            "w-blackhole",
            Duration::from_millis(100),
            Duration::from_millis(25),
        )
        .await
        .unwrap();

    assert!(
        !finished_step.load(Ordering::SeqCst),
        "blackholed renew_lease must still abort execution at local lease_deadline"
    );
    assert!(
        start.elapsed() < Duration::from_millis(300),
        "expected abort near 100ms lease deadline, took {:?}",
        start.elapsed()
    );
}

// ---------------------------------------------------------------------------
// Workflow Versioning (patched / deprecate_patch) & Offline Replayer Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn patch_full_three_phase_lifecycle_v1_v2_v3_v4() {
    use durable_core::{ReplayMode, ReplayOutcome, Replayer, WorkflowHistory};

    let (storage, clock) = InMemoryStorage::with_manual_clock(Utc::now());

    // V1: step-1 -> sleep(1h) -> step-2
    let engine_v1 = DurableEngine::builder(storage.clone())
        .register_fn("order-wf", |ctx: WorkflowContext, id: String| async move {
            let a: String = ctx
                .step("reserve", || async { Ok(format!("res-{id}")) })
                .no_retry()
                .await?;
            ctx.sleep("cooldown", Duration::from_secs(3600)).await?;
            let b: String = ctx
                .step("ship", || async { Ok(format!("{a}:shipped-v1")) })
                .no_retry()
                .await?;
            Ok(b)
        })
        .build();

    // Start V1 workflow and suspend on cooldown timer.
    let v1_wf = engine_v1
        .start_by_name("order-wf", "ord-1".to_string())
        .await
        .unwrap();
    assert!(
        engine_v1
            .run_once("w-v1", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    assert_eq!(
        storage.get_workflow(&v1_wf).await.unwrap().unwrap().status,
        WorkflowStatus::Suspended
    );

    // Phase 1 (V2): deploy `ctx.patched("add-fraud-check")` BEFORE cooldown.
    let engine_v2 = DurableEngine::builder(storage.clone())
        .register_fn("order-wf", |ctx: WorkflowContext, id: String| async move {
            let a: String = ctx
                .step("reserve", || async { Ok(format!("res-{id}")) })
                .no_retry()
                .await?;
            let fraud = if ctx.patched("add-fraud-check").await? {
                ctx.step("fraud-check", || async { Ok("clean".to_string()) })
                    .no_retry()
                    .await?
            } else {
                "skipped".to_string()
            };
            ctx.sleep("cooldown", Duration::from_secs(3600)).await?;
            let b: String = ctx
                .step("ship", || async { Ok(format!("{a}:{fraud}:shipped")) })
                .no_retry()
                .await?;
            Ok(b)
        })
        .build();

    // Advance clock before starting V2 so v1_wf (wake_at = t0+3600s) matures strictly before
    // v2_wf (wake_at = t0+3610s), avoiding any tie-break ambiguity on claim order.
    clock.advance(Duration::from_secs(10));

    // Start a brand-new workflow on V2 -> runs fraud-check, records Patch, suspends on cooldown.
    let v2_wf = engine_v2
        .start_by_name("order-wf", "ord-2".to_string())
        .await
        .unwrap();
    assert!(
        engine_v2
            .run_once("w-v2", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    let v2_journal_mid = storage.get_journal(&v2_wf).await.unwrap();
    assert!(v2_journal_mid.iter().any(|e| matches!(
        &e.kind,
        EntryKind::Patch { id } if id == "add-fraud-check"
    )));

    // Advance to t0+3605s: ONLY v1_wf is due; V2 worker resumes it on the legacy `false` branch!
    clock.advance(Duration::from_secs(3595));
    assert!(
        engine_v2
            .run_once("w-v2", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    let v1_out: String = engine_v2
        .wait_for_result(&v1_wf, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(v1_out, "res-ord-1:skipped:shipped");

    // Phase 2 (V3): all V1 workflows finished -> switch to `ctx.deprecate_patch("add-fraud-check")`.
    let engine_v3 = DurableEngine::builder(storage.clone())
        .register_fn("order-wf", |ctx: WorkflowContext, id: String| async move {
            let a: String = ctx
                .step("reserve", || async { Ok(format!("res-{id}")) })
                .no_retry()
                .await?;
            ctx.deprecate_patch("add-fraud-check").await?;
            let fraud: String = ctx
                .step("fraud-check", || async { Ok("clean".to_string()) })
                .no_retry()
                .await?;
            ctx.sleep("cooldown", Duration::from_secs(3600)).await?;
            let b: String = ctx
                .step("ship", || async { Ok(format!("{a}:{fraud}:shipped")) })
                .no_retry()
                .await?;
            Ok(b)
        })
        .build();

    // Advance to t0+3615s: v2_wf becomes due; V3 resumes it (consuming Patch marker) and completes!
    clock.advance(Duration::from_secs(10));
    assert!(
        engine_v3
            .run_once("w-v3", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    let v2_out: String = engine_v3
        .wait_for_result(&v2_wf, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(v2_out, "res-ord-2:clean:shipped");

    // Brand-new workflow on V3 writes NO Patch marker!
    let v3_wf = engine_v3
        .start_by_name("order-wf", "ord-3".to_string())
        .await
        .unwrap();
    assert!(
        engine_v3
            .run_once("w-v3", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    clock.advance(Duration::from_secs(3601));
    assert!(
        engine_v3
            .run_once("w-v3", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    let v3_out: String = engine_v3
        .wait_for_result(&v3_wf, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(v3_out, "res-ord-3:clean:shipped");
    let v3_journal = storage.get_journal(&v3_wf).await.unwrap();
    assert!(
        !v3_journal
            .iter()
            .any(|e| matches!(e.kind, EntryKind::Patch { .. })),
        "deprecate_patch must not write Patch markers on new runs"
    );

    // Phase 3 (V4): remove `deprecate_patch` completely -> replays V3 history cleanly in Replayer!
    let replayer_v4 =
        Replayer::new().register_fn("order-wf", |ctx: WorkflowContext, id: String| async move {
            let a: String = ctx
                .step("reserve", || async { Ok(format!("res-{id}")) })
                .no_retry()
                .await?;
            let fraud: String = ctx
                .step("fraud-check", || async { Ok("clean".to_string()) })
                .no_retry()
                .await?;
            ctx.sleep("cooldown", Duration::from_secs(3600)).await?;
            let b: String = ctx
                .step("ship", || async { Ok(format!("{a}:{fraud}:shipped")) })
                .no_retry()
                .await?;
            Ok(b)
        });
    let v3_rec = storage.get_workflow(&v3_wf).await.unwrap().unwrap();
    let v3_hist = WorkflowHistory::from_record(&v3_rec, v3_journal);
    let outcome = replayer_v4
        .replay(&v3_hist, ReplayMode::Strict)
        .await
        .unwrap();
    assert!(
        matches!(outcome, ReplayOutcome::Completed(v) if v == json!("res-ord-3:clean:shipped"))
    );
}

#[tokio::test]
async fn repeated_patched_calls_are_memoized_and_multiple_patches_coexist() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage.clone())
        .register_fn("multi-patch", |ctx: WorkflowContext, _: ()| async move {
            let p1_first = ctx.patched("patch-a").await?;
            let p1_second = ctx.patched("patch-a").await?;
            assert_eq!(p1_first, p1_second);
            let p2 = ctx.patched("patch-b").await?;
            let p1_third = ctx.patched("patch-a").await?;
            assert_eq!(p1_first, p1_third);
            Ok((p1_first, p2))
        })
        .build();

    let wf_id = engine.start_by_name("multi-patch", ()).await.unwrap();
    assert!(
        engine
            .run_once("w", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );

    let out: (bool, bool) = engine
        .wait_for_result(&wf_id, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(out, (true, true));

    let journal = storage.get_journal(&wf_id).await.unwrap();
    assert_eq!(
        journal.len(),
        2,
        "repeated patched('patch-a') must write only ONE Patch marker"
    );
    assert_eq!(
        journal[0].kind,
        EntryKind::Patch {
            id: "patch-a".into()
        }
    );
    assert_eq!(
        journal[1].kind,
        EntryKind::Patch {
            id: "patch-b".into()
        }
    );
}

#[tokio::test]
async fn replayer_never_executes_live_closures_in_strict_or_partial_mode() {
    use durable_core::{ReplayMode, ReplayOutcome, Replayer, WorkflowHistory};

    let storage = InMemoryStorage::new();
    let v1_engine = DurableEngine::builder(storage.clone())
        .register_fn("invoice", |ctx: WorkflowContext, n: u32| async move {
            let v: u32 = ctx
                .step("calc", move || async move { Ok(n * 2) })
                .no_retry()
                .await?;
            Ok(v)
        })
        .build();

    let wf_id = v1_engine.start_by_name("invoice", 21u32).await.unwrap();
    assert!(
        v1_engine
            .run_once("w", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    let rec = storage.get_workflow(&wf_id).await.unwrap().unwrap();
    let journal = storage.get_journal(&wf_id).await.unwrap();
    let history = WorkflowHistory::from_record(&rec, journal);

    // JSON round-trip check.
    let json_str = serde_json::to_string(&history).unwrap();
    let parsed = WorkflowHistory::from_json(&json_str).unwrap();
    assert_eq!(parsed.workflow_id, history.workflow_id);
    assert_eq!(parsed.journal.len(), 1);

    // Broken V2 renames step -> NonDeterminism AND closure must NEVER execute.
    let side_effects = Arc::new(AtomicU32::new(0));
    let se = Arc::clone(&side_effects);
    let broken_replayer =
        Replayer::new().register_fn("invoice", move |ctx: WorkflowContext, n: u32| {
            let se = Arc::clone(&se);
            async move {
                let v: u32 = ctx
                    .step("renamed-calc", move || {
                        let se = Arc::clone(&se);
                        async move {
                            se.fetch_add(1, Ordering::SeqCst);
                            Ok(n * 2)
                        }
                    })
                    .no_retry()
                    .await?;
                Ok(v)
            }
        });
    let err = broken_replayer
        .replay(&parsed, ReplayMode::Strict)
        .await
        .unwrap_err();
    assert!(matches!(err, DurableError::NonDeterminism { .. }));
    assert_eq!(side_effects.load(Ordering::SeqCst), 0);

    // V2 adds an unpatched extra step at the end -> Strict fails with NonDeterminism,
    // Partial returns ReachedHistoryEnd, and closure NEVER runs in either mode!
    let se2 = Arc::clone(&side_effects);
    let extended_replayer =
        Replayer::new().register_fn("invoice", move |ctx: WorkflowContext, n: u32| {
            let se2 = Arc::clone(&se2);
            async move {
                let v: u32 = ctx
                    .step("calc", move || async move { Ok(n * 2) })
                    .no_retry()
                    .await?;
                let extra: u32 = ctx
                    .step("new-tail-step", move || {
                        let se2 = Arc::clone(&se2);
                        async move {
                            se2.fetch_add(1, Ordering::SeqCst);
                            Ok(v + 1)
                        }
                    })
                    .no_retry()
                    .await?;
                Ok(extra)
            }
        });

    let strict_err = extended_replayer
        .replay(&parsed, ReplayMode::Strict)
        .await
        .unwrap_err();
    assert!(matches!(strict_err, DurableError::NonDeterminism { .. }));

    let partial_out = extended_replayer
        .replay(&parsed, ReplayMode::Partial)
        .await
        .unwrap();
    assert!(matches!(
        partial_out,
        ReplayOutcome::ReachedHistoryEnd {
            replayed_entries: 1,
            ref next_operation,
        } if next_operation == "step:new-tail-step"
    ));
    assert_eq!(side_effects.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn replayer_partial_mode_surfaces_suspended_timer_and_signal() {
    use durable_core::{ReplayMode, ReplayOutcome, WorkflowHistory};

    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage.clone())
        .register_fn("wait-timer", |ctx: WorkflowContext, _: ()| async move {
            ctx.step("s0", || async { Ok(1u32) }).no_retry().await?;
            ctx.sleep("long-wait", Duration::from_secs(3600)).await?;
            Ok(())
        })
        .register_fn("wait-sig", |ctx: WorkflowContext, _: ()| async move {
            ctx.step("s0", || async { Ok(1u32) }).no_retry().await?;
            let _: String = ctx.wait_signal("approved").await?;
            Ok(())
        })
        .build();

    let id_timer = engine.start_by_name("wait-timer", ()).await.unwrap();
    engine
        .run_once("w", Duration::from_secs(30), Duration::from_secs(10))
        .await
        .unwrap();
    let timer_hist = WorkflowHistory::from_record(
        &storage.get_workflow(&id_timer).await.unwrap().unwrap(),
        storage.get_journal(&id_timer).await.unwrap(),
    );
    let out_timer = engine
        .replay_history(&timer_hist, ReplayMode::Partial)
        .await
        .unwrap();
    assert!(matches!(
        out_timer,
        ReplayOutcome::Suspended(SuspendReason::Timer { .. })
    ));

    let id_sig = engine.start_by_name("wait-sig", ()).await.unwrap();
    engine
        .run_once("w", Duration::from_secs(30), Duration::from_secs(10))
        .await
        .unwrap();
    let sig_hist = WorkflowHistory::from_record(
        &storage.get_workflow(&id_sig).await.unwrap().unwrap(),
        storage.get_journal(&id_sig).await.unwrap(),
    );
    let out_sig = engine
        .replay_history(&sig_hist, ReplayMode::Partial)
        .await
        .unwrap();
    assert!(matches!(
        out_sig,
        ReplayOutcome::Suspended(SuspendReason::Signal { ref name }) if name == "approved"
    ));
}
