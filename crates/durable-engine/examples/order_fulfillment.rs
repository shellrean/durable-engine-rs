use std::time::Duration;

use durable_engine::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OrderRequest {
    order_id: String,
    item: String,
    amount_cents: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PaymentWebhook {
    approved: bool,
    tx_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OrderReceipt {
    order_id: String,
    reservation_id: String,
    tracking_id: String,
}

/// Strongly-typed workflow struct (can hold DB pools, HTTP clients, etc.).
struct OrderFulfillmentWorkflow;

#[async_trait]
impl Workflow for OrderFulfillmentWorkflow {
    const NAME: &'static str = "order-fulfillment";
    type Input = OrderRequest;
    type Output = OrderReceipt;

    async fn run(&self, ctx: WorkflowContext, order: OrderRequest) -> DurableResult<OrderReceipt> {
        // 1. Reserve inventory with exponential backoff retry
        let reservation_id = ctx
            .step("reserve-inventory", || async {
                println!("[step] Reserving '{}' for {}", order.item, order.order_id);
                Ok(format!("res-{}", order.order_id))
            })
            .retry(RetryPolicy::exponential(3, Duration::from_millis(50)))
            .await?;

        // 2. Durable sleep (suspends without holding a worker slot)
        ctx.sleep("fraud-cooldown", Duration::from_millis(150))
            .await?;

        // 3. Wait for external payment webhook signal with a durable deadline
        let webhook: Option<PaymentWebhook> = ctx
            .wait_signal_timeout("payment-webhook", Duration::from_secs(60))
            .await?;
        let Some(webhook) = webhook else {
            return Err(DurableError::Custom("payment webhook timed out".into()));
        };
        if !webhook.approved {
            return Err(DurableError::Custom("payment rejected".into()));
        }

        // 4. Create shipment
        let tracking_id = ctx
            .step("create-shipment", || async {
                println!("[step] Creating shipment for tx {}", webhook.tx_id);
                Ok(format!("TRK-{}", order.order_id))
            })
            .await?;

        Ok(OrderReceipt {
            order_id: order.order_id,
            reservation_id,
            tracking_id,
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter("info,durable_core=debug")
        .init();

    // Uses PostgreSQL when DATABASE_URL is set and the `postgres` feature is enabled,
    // otherwise falls back to InMemoryStorage so you can run
    // `cargo run -p durable-engine --example order_fulfillment` with zero setup.
    let engine = build_engine().await?;

    let worker = engine.spawn_worker(WorkerConfig::default());

    let workflow_id = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("ORDER_WORKFLOW_ID").ok())
        .unwrap_or_else(|| {
            let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
            format!("ord-{suffix}")
        });

    let handle = engine
        .start_with_id::<OrderFulfillmentWorkflow>(
            workflow_id.clone(),
            OrderRequest {
                order_id: workflow_id,
                item: "Mechanical Keyboard".into(),
                amount_cents: 150_000,
            },
        )
        .await?;

    // Deliver external payment webhook signal after cooldown
    tokio::time::sleep(Duration::from_millis(250)).await;
    handle
        .send_signal(
            "payment-webhook",
            PaymentWebhook {
                approved: true,
                tx_id: "tx-9988".into(),
            },
        )
        .await?;

    let receipt = handle.wait(Duration::from_secs(5)).await?;
    println!("\nFinal receipt: {receipt:#?}");

    let journal = handle.journal().await?;
    println!("\nPersisted journal ({} entries):", journal.len());
    for entry in journal {
        println!("  seq {}: {:?}", entry.seq, entry.kind);
    }

    worker.shutdown().await;
    Ok(())
}

async fn build_engine() -> Result<DurableEngine, Box<dyn std::error::Error>> {
    #[cfg(feature = "postgres")]
    if let Ok(db_url) = std::env::var("DATABASE_URL") {
        let storage = PostgresStorage::connect(&db_url).await?;
        storage.migrate().await?;
        return Ok(DurableEngine::builder(storage)
            .register(OrderFulfillmentWorkflow)
            .build());
    }

    #[cfg(not(feature = "postgres"))]
    if std::env::var("DATABASE_URL").is_ok() {
        println!(
            "Built without the `postgres` feature — ignoring DATABASE_URL and using InMemoryStorage.\n"
        );
    }

    println!("Running example with InMemoryStorage.\n");
    Ok(DurableEngine::builder(InMemoryStorage::new())
        .register(OrderFulfillmentWorkflow)
        .build())
}
