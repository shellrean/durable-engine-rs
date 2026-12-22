//! End-to-end load benchmark runner supporting both [`InMemoryStorage`] and
//! PostgreSQL (`PostgresStorage`, when `DATABASE_URL` is set and the `postgres` feature
//! is enabled).
//!
//! # Running
//!
//! ```bash
//! # In-memory benchmark (zero setup)
//! cargo run --release -p durable-engine --example benchmark
//!
//! # PostgreSQL benchmark
//! DATABASE_URL=postgres://postgres:postgres@localhost:5432/durable \
//!   cargo run --release -p durable-engine --example benchmark
//!
//! # Customize workload via environment variables
//! BENCH_WORKFLOWS=1000 BENCH_STEPS=5 BENCH_CONCURRENCY=16 \
//!   cargo run --release -p durable-engine --example benchmark
//! ```

use std::process::Command;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use durable_engine::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, Semaphore};
use uuid::Uuid;

struct BenchConfig {
    workflows: usize,
    steps: usize,
    concurrency: usize,
    signal_workflows: usize,
    suspended: usize,
}

impl BenchConfig {
    fn from_env(is_postgres: bool) -> Self {
        let parse = |key: &str, default: usize| -> usize {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse().ok())
                .filter(|&v| v > 0)
                .unwrap_or(default)
        };
        Self {
            workflows: parse("BENCH_WORKFLOWS", if is_postgres { 500 } else { 1000 }),
            steps: parse("BENCH_STEPS", 5),
            concurrency: parse("BENCH_CONCURRENCY", 16),
            signal_workflows: parse("BENCH_SIGNAL_WORKFLOWS", 100),
            suspended: parse("BENCH_SUSPENDED", 1000),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StepWorkflowInput {
    idx: usize,
    steps: usize,
}

struct LatencySummary {
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
}

impl LatencySummary {
    fn compute(mut samples: Vec<Duration>) -> Self {
        assert!(!samples.is_empty());
        samples.sort_unstable();
        let n = samples.len();
        let pct = |p: f64| -> f64 {
            let idx = (((n as f64) * p).ceil() as usize)
                .saturating_sub(1)
                .min(n - 1);
            samples[idx].as_secs_f64() * 1_000.0
        };
        Self {
            p50_ms: pct(0.50),
            p95_ms: pct(0.95),
            p99_ms: pct(0.99),
        }
    }
}

fn unique_queue(tag: &str) -> String {
    let suffix = &Uuid::new_v4().simple().to_string()[..8];
    format!("bench-{tag}-{suffix}")
}

/// Best-effort process resident set size (RSS) in KiB via `ps`.
fn current_rss_kib() -> Option<u64> {
    let pid = std::process::id().to_string();
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .ok()
}

async fn wait_for_queue_status_count(
    storage: &Arc<dyn Storage>,
    queue: &str,
    status: WorkflowStatus,
    expected: u64,
    timeout: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + timeout;
    loop {
        let page = storage
            .list_workflows_page(&ListWorkflowsQuery {
                status: Some(status),
                queue: Some(queue.to_string()),
                search: None,
                limit: 1,
                offset: 0,
            })
            .await?;
        if page.total >= expected {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for {expected} workflows in queue '{queue}' to reach {status} (got {})",
                page.total
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn build_storage()
-> Result<(Arc<dyn Storage>, &'static str, bool), Box<dyn std::error::Error>> {
    #[cfg(feature = "postgres")]
    if let Ok(db_url) = std::env::var("DATABASE_URL") {
        let storage = PostgresStorage::connect_with_config(
            &db_url,
            PostgresConfig::default().with_max_connections(64),
        )
        .await?;
        storage.migrate().await?;
        return Ok((Arc::new(storage), "PostgreSQL (PostgresStorage)", true));
    }

    #[cfg(not(feature = "postgres"))]
    if std::env::var("DATABASE_URL").is_ok() {
        eprintln!(
            "Built without the `postgres` feature — ignoring DATABASE_URL and using InMemoryStorage."
        );
    }

    Ok((Arc::new(InMemoryStorage::new()), "InMemoryStorage", false))
}

struct ThroughputResult {
    workers: usize,
    total_concurrency: usize,
    elapsed: Duration,
    wf_per_sec: f64,
    steps_per_sec: f64,
    latency: LatencySummary,
}

async fn run_throughput_scenario(
    storage: Arc<dyn Storage>,
    num_workflows: usize,
    num_steps: usize,
    num_workers: usize,
    per_worker_concurrency: usize,
) -> Result<ThroughputResult, Box<dyn std::error::Error>> {
    let queue = unique_queue(&format!("tp-{num_workers}w"));
    let starts: Arc<Mutex<Vec<Option<Instant>>>> = Arc::new(Mutex::new(vec![None; num_workflows]));
    let latencies: Arc<Mutex<Vec<Duration>>> =
        Arc::new(Mutex::new(Vec::with_capacity(num_workflows)));
    let finished_count = Arc::new(AtomicUsize::new(0));
    let all_done = Arc::new(Notify::new());

    let s_ref = Arc::clone(&starts);
    let l_ref = Arc::clone(&latencies);
    let fc_ref = Arc::clone(&finished_count);
    let done_ref = Arc::clone(&all_done);

    let engine = DurableEngine::builder_with_arc(Arc::clone(&storage))
        .register_fn(
            "bench-steps",
            move |ctx: WorkflowContext, input: StepWorkflowInput| {
                let s_ref = Arc::clone(&s_ref);
                let l_ref = Arc::clone(&l_ref);
                let fc_ref = Arc::clone(&fc_ref);
                let done_ref = Arc::clone(&done_ref);
                async move {
                    let mut sum = 0u64;
                    for step_idx in 0..input.steps {
                        let v: u64 = ctx
                            .step(format!("step-{step_idx}"), move || async move {
                                Ok((step_idx as u64) + 1)
                            })
                            .no_retry()
                            .await?;
                        sum += v;
                    }
                    if let Some(started) = s_ref.lock().unwrap()[input.idx] {
                        l_ref.lock().unwrap().push(started.elapsed());
                    }
                    if fc_ref.fetch_add(1, Ordering::SeqCst) + 1 == num_workflows {
                        done_ref.notify_waiters();
                    }
                    Ok(sum)
                }
            },
        )
        .build();

    // Spawn worker pool before enqueueing so end-to-end latency reflects live processing.
    let mut workers = Vec::with_capacity(num_workers);
    for w in 0..num_workers {
        workers.push(
            engine.spawn_worker(
                WorkerConfig::default()
                    .with_worker_id(format!("{queue}-w{w}"))
                    .with_queue(&queue)
                    .with_concurrency(per_worker_concurrency)
                    .with_poll_interval(Duration::from_millis(5)),
            ),
        );
    }

    let wall_start = Instant::now();
    let enqueue_sem = Arc::new(Semaphore::new(32));
    let mut enqueue_handles = Vec::with_capacity(num_workflows);
    for idx in 0..num_workflows {
        let permit = Arc::clone(&enqueue_sem).acquire_owned().await?;
        let eng = engine.clone();
        let q = queue.clone();
        let s_ref = Arc::clone(&starts);
        enqueue_handles.push(tokio::spawn(async move {
            let _permit = permit;
            let wf_id = format!("{q}-{idx}");
            s_ref.lock().unwrap()[idx] = Some(Instant::now());
            eng.start_by_name_with_id_on_queue(
                wf_id,
                "bench-steps",
                &q,
                StepWorkflowInput {
                    idx,
                    steps: num_steps,
                },
            )
            .await
        }));
    }
    for h in enqueue_handles {
        h.await??;
    }

    // Wait for all workflow bodies to finish, then confirm all `Completed` commits in storage.
    if finished_count.load(Ordering::SeqCst) < num_workflows {
        all_done.notified().await;
    }
    wait_for_queue_status_count(
        &storage,
        &queue,
        WorkflowStatus::Completed,
        num_workflows as u64,
        Duration::from_secs(60),
    )
    .await?;
    let elapsed = wall_start.elapsed();

    for w in workers {
        w.shutdown().await;
    }

    let samples = std::mem::take(&mut *latencies.lock().unwrap());
    let secs = elapsed.as_secs_f64();
    Ok(ThroughputResult {
        workers: num_workers,
        total_concurrency: num_workers * per_worker_concurrency,
        elapsed,
        wf_per_sec: (num_workflows as f64) / secs,
        steps_per_sec: ((num_workflows * num_steps) as f64) / secs,
        latency: LatencySummary::compute(samples),
    })
}

async fn run_signal_wakeup_scenario(
    storage: Arc<dyn Storage>,
    num_workflows: usize,
    concurrency: usize,
) -> Result<LatencySummary, Box<dyn std::error::Error>> {
    let queue = unique_queue("signal");
    let engine = DurableEngine::builder_with_arc(Arc::clone(&storage))
        .register_fn("bench-signal", |ctx: WorkflowContext, _: ()| async move {
            let v: u64 = ctx.wait_signal("go").await?;
            Ok(v)
        })
        .build();

    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id(format!("{queue}-w0"))
            .with_queue(&queue)
            .with_concurrency(concurrency)
            .with_poll_interval(Duration::from_millis(5)),
    );

    let mut ids = Vec::with_capacity(num_workflows);
    for idx in 0..num_workflows {
        let id = format!("{queue}-{idx}");
        engine
            .start_by_name_with_id_on_queue(id.clone(), "bench-signal", &queue, ())
            .await?;
        ids.push(id);
    }

    // Wait until every workflow is durably parked in `Suspended` before timing signal wakeup.
    wait_for_queue_status_count(
        &storage,
        &queue,
        WorkflowStatus::Suspended,
        num_workflows as u64,
        Duration::from_secs(30),
    )
    .await?;

    // Measure true end-to-end `send_signal -> Completed in storage` wakeup latency.
    let mut wakeup_latencies = Vec::with_capacity(num_workflows);
    for (idx, wf_id) in ids.iter().enumerate() {
        let t0 = Instant::now();
        engine.send_signal(wf_id, "go", idx as u64).await?;
        loop {
            if let Some(rec) = storage.get_workflow(wf_id).await?
                && rec.status == WorkflowStatus::Completed
            {
                wakeup_latencies.push(t0.elapsed());
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    worker.shutdown().await;
    Ok(LatencySummary::compute(wakeup_latencies))
}

struct SuspendedFootprintResult {
    count: usize,
    park_elapsed: Duration,
    rss_before_kib: Option<u64>,
    rss_after_kib: Option<u64>,
}

async fn run_suspended_footprint_scenario(
    storage: Arc<dyn Storage>,
    num_suspended: usize,
    concurrency: usize,
) -> Result<SuspendedFootprintResult, Box<dyn std::error::Error>> {
    let queue = unique_queue("suspended");
    let engine = DurableEngine::builder_with_arc(Arc::clone(&storage))
        .register_fn("bench-sleep-1h", |ctx: WorkflowContext, _: ()| async move {
            ctx.sleep("park-1h", Duration::from_secs(3600)).await?;
            Ok(())
        })
        .build();

    let rss_before_kib = current_rss_kib();
    let t0 = Instant::now();

    let worker = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id(format!("{queue}-w0"))
            .with_queue(&queue)
            .with_concurrency(concurrency)
            .with_poll_interval(Duration::from_millis(5)),
    );

    let sem = Arc::new(Semaphore::new(32));
    let mut ids = Vec::with_capacity(num_suspended);
    let mut handles = Vec::with_capacity(num_suspended);
    for idx in 0..num_suspended {
        let wf_id = format!("{queue}-{idx}");
        ids.push(wf_id.clone());
        let permit = Arc::clone(&sem).acquire_owned().await?;
        let eng = engine.clone();
        let q = queue.clone();
        handles.push(tokio::spawn(async move {
            let _permit = permit;
            eng.start_by_name_with_id_on_queue(wf_id, "bench-sleep-1h", &q, ())
                .await
        }));
    }
    for h in handles {
        h.await??;
    }

    wait_for_queue_status_count(
        &storage,
        &queue,
        WorkflowStatus::Suspended,
        num_suspended as u64,
        Duration::from_secs(60),
    )
    .await?;
    let park_elapsed = t0.elapsed();

    // Stop the worker completely: all N workflows stay durably suspended with 0 active tasks.
    worker.shutdown().await;
    let rss_after_kib = current_rss_kib();

    // Clean up parked benchmark workflows so shared databases aren't left polluted.
    let mut cancel_handles = Vec::with_capacity(ids.len());
    for wf_id in ids {
        let permit = Arc::clone(&sem).acquire_owned().await?;
        let st = Arc::clone(&storage);
        cancel_handles.push(tokio::spawn(async move {
            let _permit = permit;
            st.cancel_workflow(&wf_id).await
        }));
    }
    for h in cancel_handles {
        let _ = h.await?;
    }

    Ok(SuspendedFootprintResult {
        count: num_suspended,
        park_elapsed,
        rss_before_kib,
        rss_after_kib,
    })
}

fn fmt_rss_delta(before: Option<u64>, after: Option<u64>) -> String {
    match (before, after) {
        (Some(b), Some(a)) => {
            let delta_kib = a.saturating_sub(b);
            format!(
                "+{:.2} MiB ({:.2} -> {:.2} MiB)",
                (delta_kib as f64) / 1024.0,
                (b as f64) / 1024.0,
                (a as f64) / 1024.0,
            )
        }
        _ => "N/A".to_string(),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (storage, backend_name, is_postgres) = build_storage().await?;
    let cfg = BenchConfig::from_env(is_postgres);

    println!("# durable-engine End-to-End Load Benchmark\n");
    println!("- **Backend**: `{backend_name}`");
    println!(
        "- **Config**: `BENCH_WORKFLOWS={}`, `BENCH_STEPS={}`, `BENCH_CONCURRENCY={}`, `BENCH_SIGNAL_WORKFLOWS={}`, `BENCH_SUSPENDED={}`\n",
        cfg.workflows, cfg.steps, cfg.concurrency, cfg.signal_workflows, cfg.suspended
    );

    // Scenario 1: Throughput & End-to-End Latency (1 worker vs 4 workers).
    let tp_1 = run_throughput_scenario(
        Arc::clone(&storage),
        cfg.workflows,
        cfg.steps,
        1,
        cfg.concurrency,
    )
    .await?;
    let tp_4 = run_throughput_scenario(
        Arc::clone(&storage),
        cfg.workflows,
        cfg.steps,
        4,
        cfg.concurrency,
    )
    .await?;

    println!("## Scenario 1 — Throughput & End-to-End Latency (`1` vs `4` Workers)\n");
    println!(
        "| Workers | Total Concurrency | Workflows | Steps | Wall Time | Workflows/sec | Steps/sec | Latency p50 | Latency p95 | Latency p99 |"
    );
    println!("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for r in [&tp_1, &tp_4] {
        println!(
            "| {} | {} | {} | {} | {:.2}s | {:.1} | {:.1} | {:.2} ms | {:.2} ms | {:.2} ms |",
            r.workers,
            r.total_concurrency,
            cfg.workflows,
            cfg.workflows * cfg.steps,
            r.elapsed.as_secs_f64(),
            r.wf_per_sec,
            r.steps_per_sec,
            r.latency.p50_ms,
            r.latency.p95_ms,
            r.latency.p99_ms,
        );
    }
    println!();

    // Scenario 2: Signal Wakeup Latency.
    let sig =
        run_signal_wakeup_scenario(Arc::clone(&storage), cfg.signal_workflows, cfg.concurrency)
            .await?;

    println!("## Scenario 2 — Signal Wakeup Latency (`send_signal -> Completed`)\n");
    println!("| Workflows | Worker Poll Interval | Wakeup p50 | Wakeup p95 | Wakeup p99 |");
    println!("| ---: | ---: | ---: | ---: | ---: |");
    println!(
        "| {} | 5 ms | {:.2} ms | {:.2} ms | {:.2} ms |\n",
        cfg.signal_workflows, sig.p50_ms, sig.p95_ms, sig.p99_ms
    );

    // Scenario 3: Suspended Workflows Footprint.
    let susp =
        run_suspended_footprint_scenario(Arc::clone(&storage), cfg.suspended, cfg.concurrency)
            .await?;

    println!("## Scenario 3 — Suspended Workflows Footprint (`1h` Durable Sleep)\n");
    println!(
        "| Suspended Workflows | Time to Park All | Active Worker Tasks While Parked | Process RSS Delta |"
    );
    println!("| ---: | ---: | ---: | --- |");
    println!(
        "| {} | {:.2}s | 0 | {} |",
        susp.count,
        susp.park_elapsed.as_secs_f64(),
        fmt_rss_delta(susp.rss_before_kib, susp.rss_after_kib)
    );

    Ok(())
}
