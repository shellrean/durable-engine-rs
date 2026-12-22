//! Demonstrates the Saga compensation pattern with durable steps, terminal vs. retryable
//! [`StepError`]s, and replay-safe compensating actions.
//!
//! Run with:
//! ```bash
//! cargo run -p durable-engine --example saga_compensation
//! # Or without PostgreSQL compiled in:
//! cargo run -p durable-engine --no-default-features --example saga_compensation
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use durable_engine::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BookingRequest {
    booking_id: String,
    flight_code: String,
    amount_cents: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum BookingOutcome {
    Confirmed {
        ticket_id: String,
    },
    Compensated {
        reason: String,
        refund_id: String,
        seat_released: String,
    },
}

struct TravelBookingWorkflow {
    refund_calls: Arc<AtomicUsize>,
    release_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl Workflow for TravelBookingWorkflow {
    const NAME: &'static str = "travel-booking-saga";
    type Input = BookingRequest;
    type Output = BookingOutcome;

    async fn run(
        &self,
        ctx: WorkflowContext,
        req: BookingRequest,
    ) -> DurableResult<BookingOutcome> {
        // Generate a durable idempotency key so retries/replays reuse the exact same key.
        let idempotency_key = ctx.uuid().await?;

        // 1. Reserve a seat on the flight.
        let seat_hold_id = ctx
            .step("reserve-seat", || async {
                println!(
                    "[step] Reserving seat on {} (key={idempotency_key})",
                    req.flight_code
                );
                Ok(format!("seat-hold-{}", req.booking_id))
            })
            .retry(RetryPolicy::exponential(3, Duration::from_millis(20)))
            .await?;

        // 2. Charge the customer's payment method.
        let payment_id = ctx
            .step("charge-payment", || async {
                println!(
                    "[step] Charging {} cents for {} (key={idempotency_key})",
                    req.amount_cents, req.booking_id
                );
                Ok(format!("pay-{}", req.booking_id))
            })
            .retry(RetryPolicy::exponential(3, Duration::from_millis(20)))
            .await?;

        // 3. Downstream ticketing provider rejects the booking with a terminal business error.
        let ticket_res: DurableResult<String> = ctx
            .step("issue-ticket", || async {
                println!(
                    "[step] Requesting airline ticket for {}...",
                    req.flight_code
                );
                Err(StepError::terminal("airline fare class sold out"))
            })
            .retry(RetryPolicy::fixed(3, Duration::from_millis(10)))
            .await;

        match ticket_res {
            Ok(ticket_id) => Ok(BookingOutcome::Confirmed { ticket_id }),
            // Only compensate on business errors — always propagate runtime/control-flow errors!
            Err(err) if err.is_business_error() => {
                println!("[saga] Downstream step failed ({err}); running compensations...");

                let refund_calls = Arc::clone(&self.refund_calls);
                let refund_id = ctx
                    .step("refund-payment", || {
                        let refund_calls = Arc::clone(&refund_calls);
                        let payment_id = payment_id.clone();
                        async move {
                            refund_calls.fetch_add(1, Ordering::SeqCst);
                            println!("[compensate] Refunding {payment_id} (key={idempotency_key})");
                            Ok(format!("refund-{payment_id}"))
                        }
                    })
                    .retry(RetryPolicy::exponential(5, Duration::from_millis(20)))
                    .await?;

                let release_calls = Arc::clone(&self.release_calls);
                let seat_released = ctx
                    .step("release-seat", || {
                        let release_calls = Arc::clone(&release_calls);
                        let seat_hold_id = seat_hold_id.clone();
                        async move {
                            release_calls.fetch_add(1, Ordering::SeqCst);
                            println!("[compensate] Releasing {seat_hold_id}");
                            Ok(format!("released-{seat_hold_id}"))
                        }
                    })
                    .retry(RetryPolicy::exponential(5, Duration::from_millis(20)))
                    .await?;

                // Suspend and replay AFTER compensations to prove they are memoized and never re-run.
                ctx.sleep("audit-settlement-window", Duration::from_millis(50))
                    .await?;

                Ok(BookingOutcome::Compensated {
                    reason: err.to_string(),
                    refund_id,
                    seat_released,
                })
            }
            Err(runtime_err) => Err(runtime_err),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let refund_calls = Arc::new(AtomicUsize::new(0));
    let release_calls = Arc::new(AtomicUsize::new(0));

    let engine = DurableEngine::builder(InMemoryStorage::new())
        .register(TravelBookingWorkflow {
            refund_calls: Arc::clone(&refund_calls),
            release_calls: Arc::clone(&release_calls),
        })
        .build();

    let worker =
        engine.spawn_worker(WorkerConfig::default().with_poll_interval(Duration::from_millis(10)));

    let handle = engine
        .start::<TravelBookingWorkflow>(BookingRequest {
            booking_id: "bk-204".into(),
            flight_code: "GA-402".into(),
            amount_cents: 45_000,
        })
        .await?;

    let outcome = handle.wait(Duration::from_secs(5)).await?;
    println!("\nFinal outcome: {outcome:#?}");

    // Verify each compensating step executed strictly once across suspend + replay.
    assert_eq!(refund_calls.load(Ordering::SeqCst), 1);
    assert_eq!(release_calls.load(Ordering::SeqCst), 1);

    let journal = handle.journal().await?;
    println!("\nJournal ({} entries):", journal.len());
    for entry in journal {
        println!("  seq {}: {:?}", entry.seq, entry.kind);
    }

    worker.shutdown().await;
    Ok(())
}
