//! Demonstrates deterministic, millisecond-fast testing of long-running workflows
//! (a 24-hour durable sleep + a 7-day signal deadline) using [`InMemoryStorage::with_manual_clock`]
//! and [`DurableEngine::run_once`].
//!
//! Run with:
//! ```bash
//! cargo run -p durable-engine --example testing_manual_clock
//! # Or without PostgreSQL compiled in:
//! cargo run -p durable-engine --no-default-features --example testing_manual_clock
//! ```

use std::time::{Duration, Instant};

use chrono::Utc;
use durable_engine::prelude::*;
use serde::{Deserialize, Serialize};

const ONE_DAY: Duration = Duration::from_secs(86_400);
const SEVEN_DAYS: Duration = Duration::from_secs(7 * 86_400);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TrialOutcome {
    user_id: String,
    converted: bool,
    started_at: String,
}

struct TrialReminderWorkflow;

#[async_trait]
impl Workflow for TrialReminderWorkflow {
    const NAME: &'static str = "trial-reminder";
    type Input = String;
    type Output = TrialOutcome;

    async fn run(&self, ctx: WorkflowContext, user_id: String) -> DurableResult<TrialOutcome> {
        let started_at = ctx.now().await?.to_rfc3339();

        // Wait 24 hours before sending the first onboarding reminder.
        ctx.sleep("day-1-reminder-delay", ONE_DAY).await?;
        ctx.step("send-day-1-email", || async { Ok(()) })
            .no_retry()
            .await?;

        // Give the user 7 days to upgrade before expiring the trial.
        let upgraded: Option<bool> = ctx
            .wait_signal_timeout("subscription-upgraded", SEVEN_DAYS)
            .await?;

        let converted = upgraded.unwrap_or(false);
        let step_name = if converted {
            "activate-pro-plan"
        } else {
            "expire-trial"
        };
        ctx.step(step_name, || async { Ok(()) }).no_retry().await?;

        Ok(TrialOutcome {
            user_id,
            converted,
            started_at,
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let wall_start = Instant::now();
    let (storage, clock) = InMemoryStorage::with_manual_clock(Utc::now());

    let engine = DurableEngine::builder(storage)
        .register(TrialReminderWorkflow)
        .build();

    let handle = engine
        .start_with_id::<TrialReminderWorkflow>("trial-alice", "alice".into())
        .await?;

    // Turn 1 (T+0): records `ctx.now()` and the 24-hour timer, then suspends.
    assert!(
        engine
            .run_once(
                "test-worker",
                Duration::from_secs(30),
                Duration::from_secs(10)
            )
            .await?
    );
    assert_eq!(
        handle.record().await?.unwrap().status,
        WorkflowStatus::Suspended
    );

    // T+12h: still too early — worker finds nothing runnable.
    clock.advance(Duration::from_secs(12 * 3600));
    assert!(
        !engine
            .run_once(
                "test-worker",
                Duration::from_secs(30),
                Duration::from_secs(10)
            )
            .await?
    );

    // T+24h (+1s margin for turn execution time): day-1 timer fires -> sends email and suspends on the 7-day signal deadline.
    clock.advance(Duration::from_secs(12 * 3600 + 1));
    assert!(
        engine
            .run_once(
                "test-worker",
                Duration::from_secs(30),
                Duration::from_secs(10)
            )
            .await?
    );
    let rec = handle.record().await?.unwrap();
    assert_eq!(rec.status, WorkflowStatus::Suspended);
    assert_eq!(rec.waiting_signal.as_deref(), Some("subscription-upgraded"));

    // Fast-forward past 7 days with no signal -> trial expires deterministically!
    clock.advance(SEVEN_DAYS + Duration::from_secs(1));
    assert!(
        engine
            .run_once(
                "test-worker",
                Duration::from_secs(30),
                Duration::from_secs(10)
            )
            .await?
    );

    let outcome = handle.wait(Duration::from_secs(1)).await?;
    println!("Completed 8 simulated days in {:?}!", wall_start.elapsed());
    println!("Outcome: {outcome:#?}");
    assert!(!outcome.converted);

    let journal = handle.journal().await?;
    println!("\nJournal ({} entries):", journal.len());
    for entry in journal {
        println!("  seq {}: {:?}", entry.seq, entry.kind);
    }

    Ok(())
}
