use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use durable_engine::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Approval {
    approved: bool,
    reviewer: String,
}

struct GreetWorkflow {
    prefix: String,
}

#[async_trait]
impl Workflow for GreetWorkflow {
    const NAME: &'static str = "greet";
    type Input = String;
    type Output = String;

    async fn run(&self, ctx: WorkflowContext, name: String) -> DurableResult<String> {
        let prefix = self.prefix.clone();
        let greeting = ctx
            .step("format-greeting", || async {
                Ok(format!("{prefix}, {name}!"))
            })
            .await?;
        Ok(greeting)
    }
}

#[tokio::test]
async fn typed_workflow_trait_and_handle() {
    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register(GreetWorkflow {
            prefix: "Hello".into(),
        })
        .build();

    let worker = engine.spawn_worker(WorkerConfig::default());

    let handle = engine.start::<GreetWorkflow>("Rust".into()).await.unwrap();
    let out = handle.wait(Duration::from_secs(3)).await.unwrap();
    assert_eq!(out, "Hello, Rust!");

    let journal = handle.journal().await.unwrap();
    assert_eq!(journal.len(), 1);

    worker.shutdown().await;
}

#[tokio::test]
async fn retry_exponential_backoff_and_terminal_error() {
    let flaky_attempts = Arc::new(AtomicUsize::new(0));
    let terminal_attempts = Arc::new(AtomicUsize::new(0));

    let flaky_c = Arc::clone(&flaky_attempts);
    let term_c = Arc::clone(&terminal_attempts);

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("flaky-wf", move |ctx: WorkflowContext, _: ()| {
            let flaky_c = Arc::clone(&flaky_c);
            async move {
                let value = ctx
                    .step("flaky-call", || {
                        let c = Arc::clone(&flaky_c);
                        async move {
                            let n = c.fetch_add(1, Ordering::SeqCst) + 1;
                            if n < 3 {
                                Err(StepError::retryable(format!("transient failure #{n}")))
                            } else {
                                Ok(format!("ok-on-attempt-{n}"))
                            }
                        }
                    })
                    .retry(
                        RetryPolicy::exponential(4, Duration::from_millis(15)).with_jitter(false),
                    )
                    .await?;
                Ok(value)
            }
        })
        .register_fn("terminal-wf", move |ctx: WorkflowContext, _: ()| {
            let term_c = Arc::clone(&term_c);
            async move {
                let _: String = ctx
                    .step("invalid-card", || {
                        let c = Arc::clone(&term_c);
                        async move {
                            c.fetch_add(1, Ordering::SeqCst);
                            Err(StepError::terminal("card permanently declined"))
                        }
                    })
                    .retry(RetryPolicy::fixed(5, Duration::from_millis(10)))
                    .await?;
                Ok(())
            }
        })
        .build();

    let worker = engine.spawn_worker(WorkerConfig::default());

    let id1 = engine.start_by_name("flaky-wf", ()).await.unwrap();
    let res: String = engine
        .wait_for_result(&id1, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(res, "ok-on-attempt-3");
    assert_eq!(flaky_attempts.load(Ordering::SeqCst), 3);

    let id2 = engine.start_by_name("terminal-wf", ()).await.unwrap();
    let err = engine
        .wait_for_result::<()>(&id2, Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(matches!(err, DurableError::WorkflowFailed(_)));
    assert_eq!(terminal_attempts.load(Ordering::SeqCst), 1);

    worker.shutdown().await;
}

#[tokio::test]
async fn durable_timer_and_deterministic_uuid_across_replay() {
    let storage = InMemoryStorage::new();
    let step1_runs = Arc::new(AtomicUsize::new(0));
    let step2_runs = Arc::new(AtomicUsize::new(0));
    let captured_ids = Arc::new(Mutex::new(Vec::<Uuid>::new()));

    let s1 = Arc::clone(&step1_runs);
    let s2 = Arc::clone(&step2_runs);
    let ids = Arc::clone(&captured_ids);

    let engine = DurableEngine::builder(storage)
        .register_fn("timer-wf", move |ctx: WorkflowContext, name: String| {
            let s1 = Arc::clone(&s1);
            let s2 = Arc::clone(&s2);
            let ids = Arc::clone(&ids);
            async move {
                let correlation_id = ctx.uuid().await?;
                ids.lock().await.push(correlation_id);

                let first = ctx
                    .step("step-before-sleep", || {
                        let s1 = Arc::clone(&s1);
                        let name = name.clone();
                        async move {
                            s1.fetch_add(1, Ordering::SeqCst);
                            Ok(format!("prepared-{name}"))
                        }
                    })
                    .await?;

                ctx.sleep("cooling-period", Duration::from_millis(180))
                    .await?;

                let second = ctx
                    .step("step-after-sleep", || {
                        let s2 = Arc::clone(&s2);
                        let first = first.clone();
                        async move {
                            s2.fetch_add(1, Ordering::SeqCst);
                            Ok(format!("{first}-finalized"))
                        }
                    })
                    .await?;

                Ok(second)
            }
        })
        .build();

    let id = engine
        .start_by_name("timer-wf", "order-42".to_string())
        .await
        .unwrap();

    // First turn: executes step 1, records timer, suspends.
    let ran = engine
        .run_once("worker-1", Duration::from_secs(10), Duration::from_secs(3))
        .await
        .unwrap();
    assert!(ran);

    let rec = engine.get_workflow(&id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Suspended);
    assert!(rec.wake_at.is_some());
    assert_eq!(step1_runs.load(Ordering::SeqCst), 1);

    // Second worker resumes once timer matures.
    let worker2 = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("worker-2")
            .with_poll_interval(Duration::from_millis(15)),
    );

    let out: String = engine
        .wait_for_result(&id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(out, "prepared-order-42-finalized");
    assert_eq!(step1_runs.load(Ordering::SeqCst), 1);
    assert_eq!(step2_runs.load(Ordering::SeqCst), 1);

    let seen_ids = captured_ids.lock().await;
    assert_eq!(seen_ids.len(), 2);
    assert_eq!(seen_ids[0], seen_ids[1]);

    worker2.shutdown().await;
}

#[tokio::test]
async fn signals_suspended_and_prebuffered_fifo() {
    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("approval-wf", |ctx: WorkflowContext, _: ()| async move {
            let first: Approval = ctx.wait_signal("approval").await?;
            let second: Approval = ctx.wait_signal("approval").await?;
            Ok(vec![first, second])
        })
        .build();

    // Case A: Workflow suspends waiting, then receives signals.
    let id_suspend = engine.start_by_name("approval-wf", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));

    tokio::time::sleep(Duration::from_millis(50)).await;
    let rec = engine.get_workflow(&id_suspend).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Suspended);
    assert_eq!(rec.waiting_signal.as_deref(), Some("approval"));

    engine
        .send_signal(
            &id_suspend,
            "approval",
            Approval {
                approved: true,
                reviewer: "alice".into(),
            },
        )
        .await
        .unwrap();
    engine
        .send_signal(
            &id_suspend,
            "approval",
            Approval {
                approved: true,
                reviewer: "bob".into(),
            },
        )
        .await
        .unwrap();

    let approvals: Vec<Approval> = engine
        .wait_for_result(&id_suspend, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(approvals[0].reviewer, "alice");
    assert_eq!(approvals[1].reviewer, "bob");
    worker.shutdown().await;

    // Case B: Pre-buffered FIFO signals sent before worker runs.
    let id_buffered = engine.start_by_name("approval-wf", ()).await.unwrap();
    engine
        .send_signal(
            &id_buffered,
            "approval",
            Approval {
                approved: true,
                reviewer: "first".into(),
            },
        )
        .await
        .unwrap();
    engine
        .send_signal(
            &id_buffered,
            "approval",
            Approval {
                approved: false,
                reviewer: "second".into(),
            },
        )
        .await
        .unwrap();

    let worker2 =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let approvals2: Vec<Approval> = engine
        .wait_for_result(&id_buffered, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(approvals2[0].reviewer, "first");
    assert_eq!(approvals2[1].reviewer, "second");
    worker2.shutdown().await;
}

#[tokio::test]
async fn crash_recovery_after_lease_expiration_skips_committed_steps() {
    let step1_runs = Arc::new(AtomicUsize::new(0));
    let step2_runs = Arc::new(AtomicUsize::new(0));
    let stall_once = Arc::new(AtomicUsize::new(0));

    let s1 = Arc::clone(&step1_runs);
    let s2 = Arc::clone(&step2_runs);
    let stall = Arc::clone(&stall_once);

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("crash-recovery", move |ctx: WorkflowContext, _: ()| {
            let s1 = Arc::clone(&s1);
            let s2 = Arc::clone(&s2);
            let stall = Arc::clone(&stall);

            async move {
                let first = ctx
                    .step("step-1", || {
                        let s1 = Arc::clone(&s1);
                        async move {
                            s1.fetch_add(1, Ordering::SeqCst);
                            Ok("step1-done".to_string())
                        }
                    })
                    .await?;

                let second = ctx
                    .step("step-2", || {
                        let s2 = Arc::clone(&s2);
                        let stall = Arc::clone(&stall);
                        let first = first.clone();
                        async move {
                            if stall.fetch_add(1, Ordering::SeqCst) == 0 {
                                // Simulate stalled/crashed worker exceeding its lease before committing.
                                tokio::time::sleep(Duration::from_millis(600)).await;
                            }
                            s2.fetch_add(1, Ordering::SeqCst);
                            Ok(format!("{first}+step2-done"))
                        }
                    })
                    .await?;

                Ok(second)
            }
        })
        .build();

    let id = engine.start_by_name("crash-recovery", ()).await.unwrap();

    // Worker 1 has short lease & no heartbeat -> commits step-1, then stalls in step-2.
    let w1 = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("worker-1")
            .with_lease_duration(Duration::from_millis(120))
            .with_heartbeat_interval(Duration::from_secs(60))
            .with_poll_interval(Duration::from_millis(10)),
    );

    tokio::time::sleep(Duration::from_millis(200)).await;
    w1.abort();

    // Worker 2 reclaims expired lease, replays step-1 from journal (does NOT re-run!), completes step-2.
    let w2 = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("worker-2")
            .with_lease_duration(Duration::from_secs(10))
            .with_heartbeat_interval(Duration::from_secs(3))
            .with_poll_interval(Duration::from_millis(15)),
    );

    let out: String = engine
        .wait_for_result(&id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(out, "step1-done+step2-done");
    assert_eq!(step1_runs.load(Ordering::SeqCst), 1);
    assert_eq!(step2_runs.load(Ordering::SeqCst), 1);

    w2.shutdown().await;
}

#[tokio::test]
async fn heartbeat_keeps_lease_alive_during_long_step() {
    let executions = Arc::new(AtomicUsize::new(0));
    let exec_c = Arc::clone(&executions);

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("long-step", move |ctx: WorkflowContext, _: ()| {
            let exec_c = Arc::clone(&exec_c);
            async move {
                let res = ctx
                    .step("slow-work", || {
                        let exec_c = Arc::clone(&exec_c);
                        async move {
                            let n = exec_c.fetch_add(1, Ordering::SeqCst) + 1;
                            tokio::time::sleep(Duration::from_millis(360)).await;
                            Ok(n)
                        }
                    })
                    .await?;
                Ok(res)
            }
        })
        .build();

    let id = engine.start_by_name("long-step", ()).await.unwrap();

    let w1 = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("worker-1")
            .with_lease_duration(Duration::from_millis(160))
            .with_heartbeat_interval(Duration::from_millis(40))
            .with_poll_interval(Duration::from_millis(15)),
    );
    let w2 = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("worker-2")
            .with_lease_duration(Duration::from_millis(160))
            .with_heartbeat_interval(Duration::from_millis(40))
            .with_poll_interval(Duration::from_millis(15)),
    );

    let res: usize = engine
        .wait_for_result(&id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(res, 1);
    assert_eq!(executions.load(Ordering::SeqCst), 1);

    w1.shutdown().await;
    w2.shutdown().await;
}

#[tokio::test]
async fn multi_worker_concurrent_fanout() {
    let total_step_runs = Arc::new(AtomicUsize::new(0));
    let runs_c = Arc::clone(&total_step_runs);

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("square", move |ctx: WorkflowContext, n: u64| {
            let runs_c = Arc::clone(&runs_c);
            async move {
                let squared = ctx
                    .step("compute", || {
                        let runs_c = Arc::clone(&runs_c);
                        async move {
                            runs_c.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            Ok(n * n)
                        }
                    })
                    .await?;
                Ok(squared)
            }
        })
        .build();

    let mut ids = Vec::new();
    for i in 1..=20u64 {
        let id = engine.start_by_name("square", i).await.unwrap();
        ids.push((i, id));
    }

    let w1 = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("w1")
            .with_concurrency(4),
    );
    let w2 = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("w2")
            .with_concurrency(4),
    );
    let w3 = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("w3")
            .with_concurrency(4),
    );

    for (i, id) in ids {
        let out: u64 = engine
            .wait_for_result(&id, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(out, i * i);
    }
    assert_eq!(total_step_runs.load(Ordering::SeqCst), 20);

    w1.shutdown().await;
    w2.shutdown().await;
    w3.shutdown().await;
}

#[tokio::test]
async fn detects_non_determinism_on_replay() {
    let storage = InMemoryStorage::new();
    let wf_id = "nondet-1".to_string();

    let mut rec = WorkflowRecord::new(
        wf_id.clone(),
        "diverged".into(),
        serde_json::json!(null),
        Utc::now(),
    );
    rec.status = WorkflowStatus::Running;
    rec.lease_owner = Some("seed-worker".into());
    rec.lease_expires_at = Some(Utc::now() + chrono::Duration::seconds(30));
    storage.create_workflow(rec).await.unwrap();
    storage
        .append_journal(
            &wf_id,
            "seed-worker",
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 0,
                kind: EntryKind::Step {
                    name: "step-a".into(),
                    outcome: StepOutcome::Ok(serde_json::json!("ok")),
                },
                created_at: Utc::now(),
            },
        )
        .await
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "seed-worker",
            SuspendReason::Timer {
                wake_at: Utc::now() - chrono::Duration::seconds(1),
            },
            Utc::now(),
        )
        .await
        .unwrap();

    let engine = DurableEngine::builder(storage)
        .register_fn("diverged", |ctx: WorkflowContext, _: ()| async move {
            let _: String = ctx
                .step("step-b", || async { Ok("oops".to_string()) })
                .await?;
            Ok(())
        })
        .build();

    let ran = engine
        .run_once(
            "replay-worker",
            Duration::from_secs(10),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
    assert!(ran);

    let err = engine
        .wait_for_result::<()>(&wf_id, Duration::from_secs(2))
        .await
        .unwrap_err();
    match err {
        DurableError::WorkflowFailed(msg) => {
            assert!(msg.contains("non-determinism"), "unexpected error: {msg}");
        }
        other => panic!("expected WorkflowFailed(non-determinism), got {other:?}"),
    }
}

#[tokio::test]
async fn idempotency_key_and_cancellation() {
    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("waiter", |ctx: WorkflowContext, _: ()| async move {
            let _: String = ctx.wait_signal("never").await?;
            Ok(())
        })
        .build();

    engine
        .start_by_name_with_id("order-key-1", "waiter", ())
        .await
        .unwrap();

    let dup = engine
        .start_by_name_with_id("order-key-1", "waiter", ())
        .await
        .unwrap_err();
    assert!(matches!(dup, DurableError::WorkflowAlreadyExists(_)));

    assert!(engine.cancel_workflow("order-key-1").await.unwrap());

    let res = engine
        .wait_for_result::<()>("order-key-1", Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(matches!(res, DurableError::WorkflowCancelled(_)));
}

#[tokio::test]
async fn wait_signal_timeout_receives_signal_before_deadline() {
    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("sig-or-timeout", |ctx: WorkflowContext, _: ()| async move {
            let approval: Option<Approval> = ctx
                .wait_signal_timeout("approval", Duration::from_secs(30))
                .await?;
            Ok(approval)
        })
        .build();

    let id = engine.start_by_name("sig-or-timeout", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));

    tokio::time::sleep(Duration::from_millis(50)).await;
    let rec = engine.get_workflow(&id).await.unwrap().unwrap();
    assert_eq!(rec.status, WorkflowStatus::Suspended);
    assert_eq!(rec.waiting_signal.as_deref(), Some("approval"));
    assert!(rec.wake_at.is_some());

    engine
        .send_signal(
            &id,
            "approval",
            Approval {
                approved: true,
                reviewer: "carol".into(),
            },
        )
        .await
        .unwrap();

    let res: Option<Approval> = engine
        .wait_for_result(&id, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(
        res,
        Some(Approval {
            approved: true,
            reviewer: "carol".into(),
        })
    );

    worker.shutdown().await;
}

#[tokio::test]
async fn wait_signal_timeout_expires_and_replays_deterministically_even_if_late_signal_arrives() {
    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn(
            "timeout-then-sleep",
            |ctx: WorkflowContext, _: ()| async move {
                let approval: Option<Approval> = ctx
                    .wait_signal_timeout("approval", Duration::from_millis(80))
                    .await?;

                // Force a second suspend + replay AFTER timeout was journaled.
                ctx.sleep("post-timeout-pause", Duration::from_millis(80))
                    .await?;

                Ok(approval.is_some())
            },
        )
        .build();

    let id = engine
        .start_by_name("timeout-then-sleep", ())
        .await
        .unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));

    // Wait until timeout fires and workflow enters post-timeout-pause, then deliver a LATE signal.
    tokio::time::sleep(Duration::from_millis(120)).await;
    engine
        .send_signal(
            &id,
            "approval",
            Approval {
                approved: true,
                reviewer: "too-late".into(),
            },
        )
        .await
        .unwrap();

    // Must still return false (timed out) on replay despite the late signal!
    let got_signal: bool = engine
        .wait_for_result(&id, Duration::from_secs(3))
        .await
        .unwrap();
    assert!(!got_signal);

    worker.shutdown().await;
}

#[tokio::test]
async fn poll_pending_suspension_cannot_be_swallowed_by_ignoring_result() {
    let after_sleep_runs = Arc::new(AtomicUsize::new(0));
    let runs_c = Arc::clone(&after_sleep_runs);

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("swallow-test", move |ctx: WorkflowContext, _: ()| {
            let runs_c = Arc::clone(&runs_c);
            async move {
                // Intentionally ignore the Result (no `?`!) — Poll::Pending interceptor MUST still suspend!
                let _ = ctx.sleep("must-suspend", Duration::from_millis(120)).await;
                let count = ctx
                    .step("after-sleep", || {
                        let runs_c = Arc::clone(&runs_c);
                        async move { Ok(runs_c.fetch_add(1, Ordering::SeqCst) + 1) }
                    })
                    .await?;
                Ok(count)
            }
        })
        .build();

    let id = engine.start_by_name("swallow-test", ()).await.unwrap();

    // Run 1 turn: must suspend BEFORE reaching `after-sleep`.
    let ran = engine
        .run_once("w1", Duration::from_secs(5), Duration::from_secs(2))
        .await
        .unwrap();
    assert!(ran);
    assert_eq!(after_sleep_runs.load(Ordering::SeqCst), 0);
    assert_eq!(
        engine.get_workflow(&id).await.unwrap().unwrap().status,
        WorkflowStatus::Suspended
    );

    // Worker finishes once timer matures.
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(15)));
    let count: usize = engine
        .wait_for_result(&id, Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(count, 1);
    worker.shutdown().await;
}

/// Runs end-to-end against a real PostgreSQL instance when `DATABASE_URL` is configured:
/// `DATABASE_URL=postgres://user:pass@localhost/db cargo test -- --ignored`
#[tokio::test]
#[ignore = "requires a running PostgreSQL instance via DATABASE_URL"]
async fn postgres_end_to_end_and_conformance() {
    let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let storage = PostgresStorage::connect(&db_url).await.unwrap();
    storage.migrate().await.unwrap();

    // Verify all Storage invariants against live PostgreSQL.
    durable_core::conformance::run_all(&storage).await;

    let engine = DurableEngine::builder(storage)
        .register(GreetWorkflow {
            prefix: "Postgres".into(),
        })
        .build();

    let worker = engine.spawn_worker(WorkerConfig::default());

    let handle = engine
        .start::<GreetWorkflow>("Durable".into())
        .await
        .unwrap();
    let out = handle.wait(Duration::from_secs(5)).await.unwrap();
    assert_eq!(out, "Postgres, Durable!");

    worker.shutdown().await;
}

#[tokio::test]
async fn in_memory_storage_passes_conformance_suite() {
    let storage = InMemoryStorage::new();
    durable_core::conformance::run_all(&storage).await;
}

struct OrdersWorkflow;

#[async_trait]
impl Workflow for OrdersWorkflow {
    const NAME: &'static str = "orders-wf";
    const QUEUE: &'static str = "orders";
    type Input = String;
    type Output = String;

    async fn run(&self, ctx: WorkflowContext, input: String) -> DurableResult<String> {
        ctx.step("handle-order", || async { Ok(format!("order:{input}")) })
            .await
    }
}

struct PaymentsWorkflow;

#[async_trait]
impl Workflow for PaymentsWorkflow {
    const NAME: &'static str = "payments-wf";
    const QUEUE: &'static str = "payments";
    type Input = String;
    type Output = String;

    async fn run(&self, ctx: WorkflowContext, input: String) -> DurableResult<String> {
        ctx.step("handle-payment", || async {
            Ok(format!("payment:{input}"))
        })
        .await
    }
}

#[tokio::test]
async fn task_queue_isolates_workers_sharing_same_storage() {
    let shared_storage = InMemoryStorage::new();

    // System A only registers OrdersWorkflow and polls the "orders" queue.
    let engine_a = DurableEngine::builder(shared_storage.clone())
        .register(OrdersWorkflow)
        .build();

    // System B only registers PaymentsWorkflow and polls the "payments" queue.
    let engine_b = DurableEngine::builder(shared_storage)
        .register(PaymentsWorkflow)
        .build();

    let order_handle = engine_a
        .start::<OrdersWorkflow>("101".into())
        .await
        .unwrap();
    let pay_handle = engine_b
        .start::<PaymentsWorkflow>("202".into())
        .await
        .unwrap();

    // Start System B worker first — it must NEVER claim System A's workflow!
    let worker_b = engine_b.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("system-b-worker")
            .with_queue("payments")
            .with_poll_interval(Duration::from_millis(10)),
    );

    assert_eq!(
        pay_handle.wait(Duration::from_secs(3)).await.unwrap(),
        "payment:202"
    );
    // System A's workflow must still be Pending, untouched by System B.
    assert_eq!(
        order_handle.record().await.unwrap().unwrap().status,
        WorkflowStatus::Pending
    );

    let worker_a = engine_a.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("system-a-worker")
            .with_queue("orders")
            .with_poll_interval(Duration::from_millis(10)),
    );

    assert_eq!(
        order_handle.wait(Duration::from_secs(3)).await.unwrap(),
        "order:101"
    );

    worker_a.shutdown().await;
    worker_b.shutdown().await;
}
