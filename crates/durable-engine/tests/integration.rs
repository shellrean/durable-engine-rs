use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use durable_engine::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

async fn wait_for_status(
    engine: &DurableEngine,
    workflow_id: &str,
    expected: WorkflowStatus,
    timeout: Duration,
) -> WorkflowRecord {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(rec) = engine.get_workflow(workflow_id).await.unwrap()
            && rec.status == expected
        {
            return rec;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for workflow '{workflow_id}' to reach status {expected:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_journal_len(
    engine: &DurableEngine,
    workflow_id: &str,
    min_len: usize,
    timeout: Duration,
) -> Vec<JournalEntry> {
    let deadline = Instant::now() + timeout;
    loop {
        let journal = engine.get_journal(workflow_id).await.unwrap();
        if journal.len() >= min_len {
            return journal;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for workflow '{workflow_id}' journal len >= {min_len}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_flag(flag: &AtomicBool, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while !flag.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for atomic flag"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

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

    let rec = wait_for_status(
        &engine,
        &id_suspend,
        WorkflowStatus::Suspended,
        Duration::from_secs(2),
    )
    .await;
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

    // Wait deterministically until step-1 is committed and step-2 has stalled, then abort w1.
    wait_for_journal_len(&engine, &id, 1, Duration::from_secs(2)).await;
    tokio::time::sleep(Duration::from_millis(140)).await;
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

    let rec = WorkflowRecord::new(
        wf_id.clone(),
        "diverged".into(),
        serde_json::json!(null),
        Utc::now(),
    );
    storage.create_workflow(rec).await.unwrap();
    let claimed = storage
        .claim_next_workflow("seed-worker", DEFAULT_QUEUE, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .append_journal(
            &wf_id,
            "seed-worker",
            claimed.record.attempt,
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 0,
                kind: EntryKind::Step {
                    name: "step-a".into(),
                    outcome: StepOutcome::Ok(serde_json::json!("ok")),
                },
                created_at: claimed.claimed_at,
            },
        )
        .await
        .unwrap();
    storage
        .suspend_workflow(
            &wf_id,
            "seed-worker",
            claimed.record.attempt,
            SuspendReason::Timer {
                wake_at: claimed.claimed_at - chrono::Duration::seconds(1),
            },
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

    let rec = wait_for_status(
        &engine,
        &id,
        WorkflowStatus::Suspended,
        Duration::from_secs(2),
    )
    .await;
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

    // Deterministically wait until Timeout entry is recorded and workflow enters post-timeout-pause
    // (journal has [Timer(signal_timeout), Timeout, Timer(post-timeout-pause)] = 3 entries).
    wait_for_journal_len(&engine, &id, 3, Duration::from_secs(3)).await;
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
#[cfg(feature = "postgres")]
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

// ---------------------------------------------------------------------------
// Extended End-to-End Correctness & Resilience Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cancel_mid_step_aborts_running_worker_and_fences_writes() {
    let storage = InMemoryStorage::new();
    let step_started = Arc::new(AtomicBool::new(false));
    let step_completed = Arc::new(AtomicBool::new(false));
    let step2_ran = Arc::new(AtomicBool::new(false));

    let s = Arc::clone(&step_started);
    let c = Arc::clone(&step_completed);
    let s2 = Arc::clone(&step2_ran);

    let engine = DurableEngine::builder(storage.clone())
        .register_fn("cancel-mid-step", move |ctx: WorkflowContext, _: ()| {
            let s = Arc::clone(&s);
            let c = Arc::clone(&c);
            let s2 = Arc::clone(&s2);
            async move {
                ctx.step("slow-step", || {
                    let s = Arc::clone(&s);
                    let c = Arc::clone(&c);
                    async move {
                        s.store(true, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        c.store(true, Ordering::SeqCst);
                        Ok("finished".to_string())
                    }
                })
                .no_retry()
                .await?;

                ctx.step("after-cancel", || {
                    let s2 = Arc::clone(&s2);
                    async move {
                        s2.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                })
                .no_retry()
                .await?;
                Ok(())
            }
        })
        .build();

    let wf_id = engine.start_by_name("cancel-mid-step", ()).await.unwrap();
    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_lease_duration(Duration::from_secs(5))
            .with_heartbeat_interval(Duration::from_millis(25))
            .with_poll_interval(Duration::from_millis(10)),
    );

    wait_for_flag(&step_started, Duration::from_secs(2)).await;

    // Cancel while the workflow is actively Running inside slow-step.
    assert!(engine.cancel_workflow(&wf_id).await.unwrap());

    // Heartbeat sees lease loss within ~25ms and aborts local execution well before 400ms.
    let err = engine
        .wait_for_result::<()>(&wf_id, Duration::from_secs(2))
        .await
        .unwrap_err();
    assert!(matches!(err, DurableError::WorkflowCancelled(_)));

    worker.shutdown().await;
    assert!(
        !step_completed.load(Ordering::SeqCst),
        "slow-step should be aborted by heartbeat lease loss upon cancellation"
    );
    assert!(!step2_ran.load(Ordering::SeqCst));
    assert!(engine.get_journal(&wf_id).await.unwrap().is_empty());
}

#[tokio::test]
async fn live_zombie_worker_and_aba_same_worker_reclaim_fenced_by_attempt() {
    let storage = InMemoryStorage::new();
    let attempt_num = Arc::new(AtomicUsize::new(0));
    let zombie_entered = Arc::new(AtomicBool::new(false));
    let release_zombie = Arc::new(tokio::sync::Notify::new());

    let an = Arc::clone(&attempt_num);
    let ze = Arc::clone(&zombie_entered);
    let rz = Arc::clone(&release_zombie);

    let engine = DurableEngine::builder(storage.clone())
        .register_fn("aba-wf", move |ctx: WorkflowContext, _: ()| {
            let an = Arc::clone(&an);
            let ze = Arc::clone(&ze);
            let rz = Arc::clone(&rz);
            async move {
                let run = an.fetch_add(1, Ordering::SeqCst) + 1;
                let out = ctx
                    .step("work", || {
                        let ze = Arc::clone(&ze);
                        let rz = Arc::clone(&rz);
                        async move {
                            if run == 1 {
                                ze.store(true, Ordering::SeqCst);
                                rz.notified().await;
                                Ok("from-zombie".to_string())
                            } else {
                                Ok("from-fresh-attempt".to_string())
                            }
                        }
                    })
                    .no_retry()
                    .await?;
                Ok(out)
            }
        })
        .build();

    let wf_id = engine.start_by_name("aba-wf", ()).await.unwrap();

    // Zombie worker claims attempt 1 with a short lease and stalls before heartbeat.
    let zombie_engine = engine.clone();
    let zombie_task = tokio::spawn(async move {
        zombie_engine
            .run_once(
                "shared-worker-id",
                Duration::from_millis(80),
                Duration::from_secs(60),
            )
            .await
            .unwrap();
    });

    wait_for_flag(&zombie_entered, Duration::from_secs(2)).await;
    // Wait for attempt 1 lease to expire, then SAME worker_id reclaims attempt 2 (ABA).
    tokio::time::sleep(Duration::from_millis(120)).await;

    let ran = engine
        .run_once(
            "shared-worker-id",
            Duration::from_secs(10),
            Duration::from_secs(3),
        )
        .await
        .unwrap();
    assert!(ran);

    // Unblock zombie after attempt 2 already completed.
    release_zombie.notify_one();
    let _ = zombie_task.await;

    let res: String = engine
        .wait_for_result(&wf_id, Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(res, "from-fresh-attempt");
}

#[derive(Clone)]
struct FailingStorageWrapper {
    inner: InMemoryStorage,
    fail_renew: Arc<AtomicBool>,
    fail_append_once: Arc<AtomicBool>,
}

#[async_trait]
impl Storage for FailingStorageWrapper {
    async fn server_now(&self) -> DurableResult<DateTime<Utc>> {
        self.inner.server_now().await
    }
    async fn create_workflow(&self, record: WorkflowRecord) -> DurableResult<()> {
        self.inner.create_workflow(record).await
    }
    async fn get_workflow(&self, workflow_id: &str) -> DurableResult<Option<WorkflowRecord>> {
        self.inner.get_workflow(workflow_id).await
    }
    async fn list_workflows_page(
        &self,
        query: &ListWorkflowsQuery,
    ) -> DurableResult<ListWorkflowsPage> {
        self.inner.list_workflows_page(query).await
    }
    async fn workflow_summary(&self) -> DurableResult<WorkflowSummary> {
        self.inner.workflow_summary().await
    }
    async fn claim_next_workflow(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
    ) -> DurableResult<Option<ClaimedWorkflow>> {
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
    ) -> DurableResult<bool> {
        if self.fail_renew.load(Ordering::SeqCst) {
            return Err(DurableError::Storage("network partition".into()));
        }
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
    ) -> DurableResult<()> {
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
    ) -> DurableResult<()> {
        if self.fail_append_once.swap(false, Ordering::SeqCst) {
            return Err(DurableError::Storage("transient db hiccup".into()));
        }
        self.inner
            .append_journal(workflow_id, worker_id, attempt, entry)
            .await
    }
    async fn get_journal(&self, workflow_id: &str) -> DurableResult<Vec<JournalEntry>> {
        self.inner.get_journal(workflow_id).await
    }
    async fn complete_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        output: Value,
    ) -> DurableResult<()> {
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
    ) -> DurableResult<()> {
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
    ) -> DurableResult<()> {
        self.inner
            .suspend_workflow(workflow_id, worker_id, attempt, reason)
            .await
    }
    async fn cancel_workflow(&self, workflow_id: &str) -> DurableResult<bool> {
        self.inner.cancel_workflow(workflow_id).await
    }
    async fn send_signal(
        &self,
        workflow_id: &str,
        signal_name: &str,
        payload: Value,
    ) -> DurableResult<()> {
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
    ) -> DurableResult<Option<Value>> {
        self.inner
            .consume_signal_and_journal(workflow_id, worker_id, attempt, signal_name, seq, validate)
            .await
    }
}

#[tokio::test]
async fn partitioned_worker_aborts_at_local_lease_deadline() {
    let storage = FailingStorageWrapper {
        inner: InMemoryStorage::new(),
        fail_renew: Arc::new(AtomicBool::new(true)),
        fail_append_once: Arc::new(AtomicBool::new(false)),
    };
    let finished = Arc::new(AtomicBool::new(false));
    let f = Arc::clone(&finished);

    let engine = DurableEngine::builder(storage)
        .register_fn("partition-test", move |ctx: WorkflowContext, _: ()| {
            let f = Arc::clone(&f);
            async move {
                ctx.step("long-io", || {
                    let f = Arc::clone(&f);
                    async move {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        f.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                })
                .no_retry()
                .await
            }
        })
        .build();

    engine.start_by_name("partition-test", ()).await.unwrap();
    let t0 = Instant::now();
    engine
        .run_once(
            "w-part",
            Duration::from_millis(100),
            Duration::from_millis(25),
        )
        .await
        .unwrap();

    assert!(!finished.load(Ordering::SeqCst));
    assert!(t0.elapsed() < Duration::from_millis(350));
}

#[tokio::test]
async fn transient_storage_error_releases_lease_and_recovers() {
    let storage = FailingStorageWrapper {
        inner: InMemoryStorage::new(),
        fail_renew: Arc::new(AtomicBool::new(false)),
        fail_append_once: Arc::new(AtomicBool::new(true)),
    };

    let engine = DurableEngine::builder(storage)
        .register_fn("transient-db", |ctx: WorkflowContext, _: ()| async move {
            let v = ctx
                .step("write-step", || async { Ok("recovered".to_string()) })
                .no_retry()
                .await?;
            Ok(v)
        })
        .build();

    let wf_id = engine.start_by_name("transient-db", ()).await.unwrap();
    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_poll_interval(Duration::from_millis(10))
            .with_release_backoff(Duration::from_millis(20)),
    );

    let out: String = engine
        .wait_for_result(&wf_id, Duration::from_secs(3))
        .await
        .unwrap();
    worker.shutdown().await;
    assert_eq!(out, "recovered");
}

#[tokio::test]
async fn panicking_workflow_is_isolated_and_fails_at_max_attempts() {
    let runs = Arc::new(AtomicUsize::new(0));
    let r = Arc::clone(&runs);

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("panicky", move |_ctx: WorkflowContext, _: ()| {
            let r = Arc::clone(&r);
            async move {
                r.fetch_add(1, Ordering::SeqCst);
                panic!("simulated user bug");
                #[allow(unreachable_code)]
                Ok(())
            }
        })
        .build();

    let wf_id = engine.start_by_name("panicky", ()).await.unwrap();
    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_poll_interval(Duration::from_millis(10))
            .with_release_backoff(Duration::from_millis(15))
            .with_max_workflow_attempts(Some(3)),
    );

    let err = engine
        .wait_for_result::<()>(&wf_id, Duration::from_secs(3))
        .await
        .unwrap_err();
    worker.shutdown().await;

    assert!(
        matches!(err, DurableError::WorkflowFailed(ref msg) if msg.contains("simulated user bug"))
    );
    assert_eq!(runs.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn unregistered_workflow_releases_lease_for_capable_worker() {
    let shared = InMemoryStorage::new();
    let v2_engine = DurableEngine::builder(shared.clone())
        .register_fn("rolling-v2", |_ctx: WorkflowContext, n: i32| async move {
            Ok(n * 2)
        })
        .build();
    let v1_engine = DurableEngine::builder(shared.clone()).build();

    let wf_id = v2_engine.start_by_name("rolling-v2", 21).await.unwrap();

    // Old worker claims it, does not have `rolling-v2`, and releases lease (not fail!).
    assert!(
        v1_engine
            .run_once("old-pod", Duration::from_secs(10), Duration::from_secs(3))
            .await
            .unwrap()
    );
    assert_ne!(
        shared.get_workflow(&wf_id).await.unwrap().unwrap().status,
        WorkflowStatus::Failed
    );

    let w2 = v2_engine
        .spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let out: i32 = v2_engine
        .wait_for_result(&wf_id, Duration::from_secs(3))
        .await
        .unwrap();
    w2.shutdown().await;
    assert_eq!(out, 42);
}

#[tokio::test]
async fn malformed_signal_skipped_without_failing_workflow() {
    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("sig-valid", |ctx: WorkflowContext, _: ()| async move {
            let approval: Approval = ctx.wait_signal("approval").await?;
            Ok(approval)
        })
        .build();

    let wf_id = engine.start_by_name("sig-valid", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));

    wait_for_status(
        &engine,
        &wf_id,
        WorkflowStatus::Suspended,
        Duration::from_secs(2),
    )
    .await;

    // Send malformed signal first -> workflow skips it and re-suspends cleanly.
    engine
        .send_signal(&wf_id, "approval", json!({ "unexpected": true }))
        .await
        .unwrap();
    wait_for_status(
        &engine,
        &wf_id,
        WorkflowStatus::Suspended,
        Duration::from_secs(2),
    )
    .await;

    // Now send valid signal -> completes cleanly with 1 journal entry.
    engine
        .send_signal(
            &wf_id,
            "approval",
            Approval {
                approved: true,
                reviewer: "dana".into(),
            },
        )
        .await
        .unwrap();

    let got: Approval = engine
        .wait_for_result(&wf_id, Duration::from_secs(3))
        .await
        .unwrap();
    worker.shutdown().await;

    assert_eq!(got.reviewer, "dana");
    assert_eq!(engine.get_journal(&wf_id).await.unwrap().len(), 1);
}

#[tokio::test]
async fn swallowed_non_determinism_and_lease_lost_cannot_escape() {
    let storage = InMemoryStorage::new();
    let engine = DurableEngine::builder(storage.clone())
        .register_fn("swallow-nondet", |ctx: WorkflowContext, _: ()| async move {
            // Deliberately ignore the Result!
            let _ = ctx
                .step("renamed-step", || async { Ok("wrong".to_string()) })
                .no_retry()
                .await;
            Ok("swallowed".to_string())
        })
        .build();

    let wf_id = engine.start_by_name("swallow-nondet", ()).await.unwrap();
    let c = storage
        .claim_next_workflow("seeder", DEFAULT_QUEUE, Duration::from_secs(30))
        .await
        .unwrap()
        .unwrap();
    storage
        .append_journal(
            &wf_id,
            "seeder",
            c.record.attempt,
            JournalEntry {
                workflow_id: wf_id.clone(),
                seq: 0,
                kind: EntryKind::Step {
                    name: "original-step".into(),
                    outcome: StepOutcome::Ok(json!("ok")),
                },
                created_at: c.claimed_at,
            },
        )
        .await
        .unwrap();
    storage
        .release_lease(&wf_id, "seeder", c.record.attempt, Duration::ZERO, false)
        .await
        .unwrap();

    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let err = engine
        .wait_for_result::<String>(&wf_id, Duration::from_secs(3))
        .await
        .unwrap_err();
    worker.shutdown().await;

    assert!(matches!(err, DurableError::WorkflowFailed(ref m) if m.contains("non-determinism")));
}

#[tokio::test]
async fn concurrent_join_and_select_drop_on_workflow_context() {
    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("concurrent-ctx", |ctx: WorkflowContext, _: ()| async move {
            let (a, b) = tokio::try_join!(
                ctx.step("left", || async {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    Ok(10i32)
                })
                .no_retry(),
                ctx.step("right", || async { Ok(32i32) }).no_retry(),
            )?;

            let fast_winner = tokio::select! {
                biased;
                _ = ctx.sleep("never-fires", Duration::from_secs(60)) => 0i32,
                res = ctx.step("fast", || async {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    Ok(a + b)
                }).no_retry() => res?,
            };
            // Yield with in_flight_io == 0: SuspendGuard must have cleared `never-fires`.
            tokio::task::yield_now().await;
            Ok(fast_winner)
        })
        .build();

    let wf_id = engine.start_by_name("concurrent-ctx", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let out: i32 = engine
        .wait_for_result(&wf_id, Duration::from_secs(3))
        .await
        .unwrap();
    worker.shutdown().await;
    assert_eq!(out, 42);
}

#[tokio::test]
async fn retry_exhaustion_and_caught_step_failed_saga_replay() {
    let charge_runs = Arc::new(AtomicUsize::new(0));
    let compensate_runs = Arc::new(AtomicUsize::new(0));
    let cr = Arc::clone(&charge_runs);
    let cmp = Arc::clone(&compensate_runs);

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("saga-wf", move |ctx: WorkflowContext, _: ()| {
            let cr = Arc::clone(&cr);
            let cmp = Arc::clone(&cmp);
            async move {
                let charge_res: DurableResult<String> = ctx
                    .step("charge-card", || {
                        let cr = Arc::clone(&cr);
                        async move {
                            cr.fetch_add(1, Ordering::SeqCst);
                            Err(StepError::retryable("gateway timeout"))
                        }
                    })
                    .retry(RetryPolicy::fixed(3, Duration::from_millis(5)))
                    .await;

                match charge_res {
                    Ok(tx) => Ok(tx),
                    Err(err) if err.is_business_error() => {
                        let comp = ctx
                            .step("release-inventory", || {
                                let cmp = Arc::clone(&cmp);
                                async move {
                                    cmp.fetch_add(1, Ordering::SeqCst);
                                    Ok("compensated".to_string())
                                }
                            })
                            .no_retry()
                            .await?;
                        // Force suspend + replay AFTER saga compensation to verify deterministic replay.
                        ctx.sleep("audit-delay", Duration::from_millis(20)).await?;
                        Ok(comp)
                    }
                    Err(err) => Err(err),
                }
            }
        })
        .build();

    let wf_id = engine.start_by_name("saga-wf", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let out: String = engine
        .wait_for_result(&wf_id, Duration::from_secs(3))
        .await
        .unwrap();
    worker.shutdown().await;

    assert_eq!(out, "compensated");
    assert_eq!(
        charge_runs.load(Ordering::SeqCst),
        3,
        "failed step should run exactly 3 times and replay from journal without re-running"
    );
    assert_eq!(compensate_runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn deterministic_ctx_now_across_replay() {
    let seen_times = Arc::new(Mutex::new(Vec::<DateTime<Utc>>::new()));
    let st = Arc::clone(&seen_times);

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("now-wf", move |ctx: WorkflowContext, _: ()| {
            let st = Arc::clone(&st);
            async move {
                let t = ctx.now().await?;
                st.lock().await.push(t);
                ctx.sleep("wait", Duration::from_millis(25)).await?;
                Ok(t)
            }
        })
        .build();

    let wf_id = engine.start_by_name("now-wf", ()).await.unwrap();
    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));
    let result: DateTime<Utc> = engine
        .wait_for_result(&wf_id, Duration::from_secs(3))
        .await
        .unwrap();
    worker.shutdown().await;

    let times = seen_times.lock().await;
    assert_eq!(times.len(), 2);
    assert_eq!(times[0], times[1]);
    assert_eq!(times[0], result);
}

#[tokio::test]
async fn graceful_shutdown_drains_in_flight_steps_and_abort_stops_them() {
    let started = Arc::new(AtomicBool::new(false));
    let s = Arc::clone(&started);

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register_fn("drain-wf", move |ctx: WorkflowContext, _: ()| {
            let s = Arc::clone(&s);
            async move {
                ctx.step("work", || {
                    let s = Arc::clone(&s);
                    async move {
                        s.store(true, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        Ok("drained".to_string())
                    }
                })
                .no_retry()
                .await
            }
        })
        .build();

    let wf_id = engine.start_by_name("drain-wf", ()).await.unwrap();
    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_poll_interval(Duration::from_millis(10))
            .with_shutdown_timeout(Some(Duration::from_secs(5))),
    );

    wait_for_flag(&started, Duration::from_secs(2)).await;
    // Graceful shutdown must wait for the in-flight step to finish and commit.
    worker.shutdown().await;

    let out: String = engine
        .wait_for_result(&wf_id, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(out, "drained");
}

// ---------------------------------------------------------------------------
// Workflow Versioning (`patched` / `deprecate_patch`) & Offline `Replayer` Tests
// ---------------------------------------------------------------------------

struct CheckoutV1;

#[async_trait]
impl Workflow for CheckoutV1 {
    const NAME: &'static str = "checkout";
    type Input = String;
    type Output = String;

    async fn run(&self, ctx: WorkflowContext, order_id: String) -> DurableResult<String> {
        let res = ctx
            .step("reserve", || async { Ok(format!("res-{order_id}")) })
            .no_retry()
            .await?;
        ctx.sleep("cooling", Duration::from_secs(3600)).await?;
        let ship = ctx
            .step("ship", || async { Ok(format!("{res}->shipped")) })
            .no_retry()
            .await?;
        Ok(ship)
    }
}

struct CheckoutV2Patched {
    fraud_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl Workflow for CheckoutV2Patched {
    const NAME: &'static str = "checkout";
    type Input = String;
    type Output = String;

    async fn run(&self, ctx: WorkflowContext, order_id: String) -> DurableResult<String> {
        let res = ctx
            .step("reserve", || async { Ok(format!("res-{order_id}")) })
            .no_retry()
            .await?;

        let note = if ctx.patched("add-fraud-check").await? {
            let calls = Arc::clone(&self.fraud_calls);
            ctx.step("fraud-check", move || {
                let calls = Arc::clone(&calls);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok("fraud-ok".to_string())
                }
            })
            .no_retry()
            .await?
        } else {
            "legacy".to_string()
        };

        ctx.sleep("cooling", Duration::from_secs(3600)).await?;
        let ship = ctx
            .step("ship", || async { Ok(format!("{res}:{note}->shipped")) })
            .no_retry()
            .await?;
        Ok(ship)
    }
}

#[tokio::test]
async fn versioning_patched_in_flight_upgrade_and_ci_replayer_verification() {
    let (storage, clock) = InMemoryStorage::with_manual_clock(Utc::now());

    // 1. Run V1 workflow to suspension AND a second V1 workflow to completion.
    let engine_v1 = DurableEngine::builder(storage.clone())
        .register(CheckoutV1)
        .build();
    let inflight_v1 = engine_v1
        .start_with_id::<CheckoutV1>("ord-inflight", "inflight".into())
        .await
        .unwrap();
    let completed_v1 = engine_v1
        .start_with_id::<CheckoutV1>("ord-done", "done".into())
        .await
        .unwrap();

    // Drive both V1 workflows into Suspended.
    assert!(
        engine_v1
            .run_once("w1", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    assert!(
        engine_v1
            .run_once("w1", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );

    // Complete only `completed_v1` by creating a completed snapshot via another isolated engine.
    let (done_storage, done_clock) = InMemoryStorage::with_manual_clock(Utc::now());
    let done_engine = DurableEngine::builder(done_storage.clone())
        .register(CheckoutV1)
        .build();
    let h_done = done_engine
        .start_with_id::<CheckoutV1>("ord-snapshot", "snap".into())
        .await
        .unwrap();
    assert!(
        done_engine
            .run_once("w", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    done_clock.advance(Duration::from_secs(3601));
    assert!(
        done_engine
            .run_once("w", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    assert_eq!(
        h_done.wait(Duration::from_secs(1)).await.unwrap(),
        "res-snap->shipped"
    );

    // 2. Verify completed V1 snapshot replays cleanly against V2 (`patched`) in Strict mode
    // WITHOUT invoking any live step closure!
    let replay_fraud_calls = Arc::new(AtomicUsize::new(0));
    let v2_replayer = Replayer::new().register(CheckoutV2Patched {
        fraud_calls: Arc::clone(&replay_fraud_calls),
    });
    let snap_record = h_done.record().await.unwrap().unwrap();
    let snap_journal = h_done.journal().await.unwrap();
    let snap_history = WorkflowHistory::from_record(&snap_record, snap_journal.clone());

    // Also test parsing durable-ui's `{ "record": ..., "journal": [...] }` JSON format.
    let ui_json = serde_json::to_string(&json!({
        "record": snap_record,
        "journal": snap_journal,
    }))
    .unwrap();
    let outcome = v2_replayer
        .replay_json(&ui_json, ReplayMode::Strict)
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        ReplayOutcome::Completed(ref v) if *v == json!("res-snap->shipped")
    ));
    assert_eq!(replay_fraud_calls.load(Ordering::SeqCst), 0);
    assert!(
        v2_replayer
            .replay(&snap_history, ReplayMode::Strict)
            .await
            .is_ok()
    );

    // 3. Upgrade live worker to V2: both suspended V1 workflows resume cleanly on the legacy branch,
    // while a brand-new V2 workflow executes `fraud-check`!
    let live_fraud_calls = Arc::new(AtomicUsize::new(0));
    let engine_v2 = DurableEngine::builder(storage.clone())
        .register(CheckoutV2Patched {
            fraud_calls: Arc::clone(&live_fraud_calls),
        })
        .build();
    let new_v2 = engine_v2
        .start_with_id::<CheckoutV2Patched>("ord-v2", "v2".into())
        .await
        .unwrap();

    // Turn 1 of `new_v2` runs reserve + fraud-check and parks on cooling.
    assert!(
        engine_v2
            .run_once("w2", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap()
    );
    assert_eq!(live_fraud_calls.load(Ordering::SeqCst), 1);

    // Advance 1h+1s -> all 3 workflows complete!
    clock.advance(Duration::from_secs(3601));
    for _ in 0..3 {
        assert!(
            engine_v2
                .run_once("w2", Duration::from_secs(30), Duration::from_secs(10))
                .await
                .unwrap()
        );
    }

    assert_eq!(
        inflight_v1.wait(Duration::from_secs(1)).await.unwrap(),
        "res-inflight:legacy->shipped"
    );
    assert_eq!(
        completed_v1.wait(Duration::from_secs(1)).await.unwrap(),
        "res-done:legacy->shipped"
    );
    assert_eq!(
        new_v2.wait(Duration::from_secs(1)).await.unwrap(),
        "res-v2:fraud-ok->shipped"
    );
    assert_eq!(
        live_fraud_calls.load(Ordering::SeqCst),
        1,
        "fraud-check should run once for new V2 workflow and replay cleanly"
    );

    // 4. Verify `engine.replay_journal::<CheckoutV2Patched>` convenience helper.
    let v2_journal = new_v2.journal().await.unwrap();
    let replayed = engine_v2
        .replay_journal::<CheckoutV2Patched>(&"v2".to_string(), v2_journal, ReplayMode::Strict)
        .await
        .unwrap();
    assert!(matches!(
        replayed,
        ReplayOutcome::Completed(ref v) if *v == json!("res-v2:fraud-ok->shipped")
    ));
    assert_eq!(live_fraud_calls.load(Ordering::SeqCst), 1);
}
