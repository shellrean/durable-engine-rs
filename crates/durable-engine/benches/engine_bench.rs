//! Zero-dependency micro-benchmark suite for `durable-engine`.
//!
//! Run with:
//! ```bash
//! cargo bench -p durable-engine
//! ```

use std::hint::black_box;
use std::time::{Duration, Instant};

use chrono::Utc;
use durable_engine::prelude::*;
use serde_json::json;

struct Stats {
    samples: usize,
    min: Duration,
    mean: Duration,
    p50: Duration,
    p95: Duration,
    p99: Duration,
}

impl Stats {
    fn compute(mut durations: Vec<Duration>) -> Self {
        assert!(!durations.is_empty(), "benchmark must have >= 1 sample");
        durations.sort_unstable();
        let n = durations.len();
        let total: Duration = durations.iter().copied().sum();
        let mean = total / (n as u32);
        let pct = |p: f64| -> Duration {
            let idx = (((n as f64) * p).ceil() as usize)
                .saturating_sub(1)
                .min(n - 1);
            durations[idx]
        };
        Self {
            samples: n,
            min: durations[0],
            mean,
            p50: pct(0.50),
            p95: pct(0.95),
            p99: pct(0.99),
        }
    }
}

fn fmt_dur(d: Duration) -> String {
    let nanos = d.as_nanos();
    if nanos < 1_000 {
        format!("{nanos} ns")
    } else if nanos < 1_000_000 {
        format!("{:.1} µs", (nanos as f64) / 1_000.0)
    } else {
        format!("{:.2} ms", (nanos as f64) / 1_000_000.0)
    }
}

fn fmt_rate(ops: f64) -> String {
    if ops >= 1_000_000.0 {
        format!("{:.2}M/s", ops / 1_000_000.0)
    } else if ops >= 1_000.0 {
        format!("{:.1}k/s", ops / 1_000.0)
    } else {
        format!("{ops:.0}/s")
    }
}

async fn bench_replay_latency(step_counts: &[usize]) {
    println!("### 1. Replay Latency vs Journal Length (`InMemoryStorage`)\n");
    println!("| Journal Steps | Samples | Min | Mean | p50 | p95 | p99 | µs / Step |");
    println!("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");

    for &steps in step_counts {
        let warmup = 5;
        let iters = if steps <= 100 { 60 } else { 25 };
        let mut samples = Vec::with_capacity(iters);

        // Pre-build the step names & journal template once outside timing.
        let step_names: Vec<String> = (0..steps).map(|i| format!("s-{i}")).collect();

        for iter in 0..(warmup + iters) {
            let storage = InMemoryStorage::new();
            let now = Utc::now();
            let wf_id = format!("replay-{steps}-{iter}");
            storage
                .create_workflow(WorkflowRecord::new(
                    wf_id.clone(),
                    "replay-wf".into(),
                    json!(steps),
                    now,
                ))
                .await
                .unwrap();

            // Pre-seed N already-committed journal entries, then release back to Pending.
            let claimed = storage
                .claim_next_workflow("seeder", DEFAULT_QUEUE, Duration::from_secs(60))
                .await
                .unwrap()
                .unwrap();
            for (i, name) in step_names.iter().enumerate() {
                storage
                    .append_journal(
                        &wf_id,
                        "seeder",
                        claimed.record.attempt,
                        JournalEntry {
                            workflow_id: wf_id.clone(),
                            seq: i as u64,
                            kind: EntryKind::Step {
                                name: name.clone(),
                                outcome: StepOutcome::Ok(json!(i as u64)),
                            },
                            created_at: claimed.claimed_at,
                        },
                    )
                    .await
                    .unwrap();
            }
            storage
                .release_lease(
                    &wf_id,
                    "seeder",
                    claimed.record.attempt,
                    Duration::ZERO,
                    false,
                )
                .await
                .unwrap();

            let names_clone = step_names.clone();
            let engine = DurableEngine::builder(storage)
                .register_fn("replay-wf", move |ctx: WorkflowContext, count: usize| {
                    let names = names_clone.clone();
                    async move {
                        let mut acc = 0u64;
                        for (i, name) in names.iter().take(count).enumerate() {
                            let val: u64 = ctx
                                .step(name.clone(), move || async move { Ok(i as u64) })
                                .no_retry()
                                .await?;
                            acc += val;
                        }
                        Ok(black_box(acc))
                    }
                })
                .build();

            let t0 = Instant::now();
            let ran = engine
                .run_once("bench-w", Duration::from_secs(60), Duration::from_secs(20))
                .await
                .unwrap();
            let elapsed = t0.elapsed();
            assert!(black_box(ran));

            if iter >= warmup {
                samples.push(elapsed);
            }
        }

        let stats = Stats::compute(samples);
        let us_per_step = (stats.mean.as_secs_f64() * 1_000_000.0) / (steps as f64);
        println!(
            "| {steps} | {} | {} | {} | {} | {} | {} | {:.2} µs |",
            stats.samples,
            fmt_dur(stats.min),
            fmt_dur(stats.mean),
            fmt_dur(stats.p50),
            fmt_dur(stats.p95),
            fmt_dur(stats.p99),
            us_per_step,
        );
    }
    println!();
}

async fn bench_live_step_execution(step_counts: &[usize]) {
    println!("### 2. Live Sequential Step Execution (`start -> run_once -> complete`)\n");
    println!(
        "| Steps / Workflow | Samples | Min | Mean | p50 | p95 | p99 | µs / Step | Throughput |"
    );
    println!("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");

    for &steps in step_counts {
        let warmup = 5;
        let iters = match steps {
            0..=1 => 150,
            2..=10 => 80,
            _ => 40,
        };
        let mut samples = Vec::with_capacity(iters);

        for iter in 0..(warmup + iters) {
            let storage = InMemoryStorage::new();
            let engine = DurableEngine::builder(storage)
                .register_fn("live-wf", |ctx: WorkflowContext, count: usize| async move {
                    let mut acc = 0u64;
                    for i in 0..count {
                        let val: u64 = ctx
                            .step(format!("step-{i}"), move || async move {
                                Ok(black_box((i as u64) + 1))
                            })
                            .no_retry()
                            .await?;
                        acc += val;
                    }
                    Ok(black_box(acc))
                })
                .build();

            let t0 = Instant::now();
            let wf_id = engine.start_by_name("live-wf", steps).await.unwrap();
            let ran = engine
                .run_once("bench-w", Duration::from_secs(60), Duration::from_secs(20))
                .await
                .unwrap();
            let elapsed = t0.elapsed();
            assert!(black_box(ran));
            black_box(wf_id);

            if iter >= warmup {
                samples.push(elapsed);
            }
        }

        let stats = Stats::compute(samples);
        let us_per_step = (stats.mean.as_secs_f64() * 1_000_000.0) / (steps as f64);
        let wf_per_sec = 1.0 / stats.mean.as_secs_f64();
        println!(
            "| {steps} | {} | {} | {} | {} | {} | {} | {:.2} µs | {} wf |",
            stats.samples,
            fmt_dur(stats.min),
            fmt_dur(stats.mean),
            fmt_dur(stats.p50),
            fmt_dur(stats.p95),
            fmt_dur(stats.p99),
            us_per_step,
            fmt_rate(wf_per_sec),
        );
    }
    println!();
}

async fn bench_suspend_resume_roundtrip() {
    println!("### 3. Suspend & Resume Round-Trip (`Poll::Pending` + `ManualClock`)\n");
    println!("| Scenario | Samples | Min | Mean | p50 | p95 | p99 | Throughput |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");

    let warmup = 10;
    let iters = 100;
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..(warmup + iters) {
        let (storage, clock) = InMemoryStorage::with_manual_clock(Utc::now());
        let engine = DurableEngine::builder(storage)
            .register_fn("sleep-rt", |ctx: WorkflowContext, _: ()| async move {
                let before: u64 = ctx
                    .step("before", || async { Ok(black_box(1u64)) })
                    .no_retry()
                    .await?;
                ctx.sleep("wait-1h", Duration::from_secs(3600)).await?;
                let after: u64 = ctx
                    .step("after", move || async move { Ok(black_box(before + 1)) })
                    .no_retry()
                    .await?;
                Ok(black_box(after))
            })
            .build();

        let t0 = Instant::now();
        let wf_id = engine.start_by_name("sleep-rt", ()).await.unwrap();
        let ran1 = engine
            .run_once("bench-w", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap();
        clock.advance(Duration::from_secs(3601));
        let ran2 = engine
            .run_once("bench-w", Duration::from_secs(30), Duration::from_secs(10))
            .await
            .unwrap();
        let elapsed = t0.elapsed();
        assert!(black_box(ran1 && ran2));
        black_box(wf_id);

        if iter >= warmup {
            samples.push(elapsed);
        }
    }

    let stats = Stats::compute(samples);
    let rt_per_sec = 1.0 / stats.mean.as_secs_f64();
    println!(
        "| `step -> sleep(1h) -> resume -> step` | {} | {} | {} | {} | {} | {} | {} rt |",
        stats.samples,
        fmt_dur(stats.min),
        fmt_dur(stats.mean),
        fmt_dur(stats.p50),
        fmt_dur(stats.p95),
        fmt_dur(stats.p99),
        fmt_rate(rt_per_sec),
    );
    println!();
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build Tokio runtime");

    println!("# durable-engine Micro-Benchmarks\n");
    let suite_start = Instant::now();

    rt.block_on(async {
        bench_replay_latency(&[10, 100, 500, 1000]).await;
        bench_live_step_execution(&[1, 10, 50]).await;
        bench_suspend_resume_roundtrip().await;
    });

    println!(
        "_Completed in {:.2}s._",
        suite_start.elapsed().as_secs_f64()
    );
}
