use std::sync::Arc;
use std::time::Duration;

use durable_core::{
    DurableEngine, DurableError, InMemoryStorage, RetryPolicy, StepError, Storage, WorkerConfig,
    WorkflowContext,
};
use serde_json::{Value, json};
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "info,durable_ui=info".into()),
        )
        .init();

    let args: Vec<String> = std::env::args().collect();
    let demo_mode = args.iter().any(|a| a == "--demo");
    let bind_addr = arg_value(&args, "--bind")
        .or_else(|| std::env::var("DURABLE_UI_BIND").ok())
        .unwrap_or_else(|| "127.0.0.1:3100".to_string());

    if demo_mode {
        let storage = Arc::new(InMemoryStorage::new());
        let _workers = start_demo_cluster(Arc::clone(&storage)).await?;
        info!("starting durable-ui in --demo mode with live in-memory workflows");
        durable_ui::serve(&bind_addr, storage).await?;
        return Ok(());
    }

    #[cfg(feature = "postgres")]
    {
        let db_url = arg_value(&args, "--database-url")
            .or_else(|| std::env::var("DATABASE_URL").ok())
            .ok_or(
                "DATABASE_URL is required (or pass --demo to run with in-memory sample workflows)",
            )?;

        let storage = durable_postgres::PostgresStorage::connect(&db_url).await?;
        storage.migrate().await?;
        durable_ui::serve(&bind_addr, Arc::new(storage)).await?;
        Ok(())
    }

    #[cfg(not(feature = "postgres"))]
    {
        Err(
            "postgres feature is disabled; pass --demo to run with in-memory sample workflows"
                .into(),
        )
    }
}

fn arg_value(args: &[String], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|pair| pair[0] == flag)
        .map(|pair| pair[1].clone())
}

/// Seed realistic live workflows across multiple queues so users can explore the UI,
/// send signals, watch durable timers fire, and cancel workflows immediately.
async fn start_demo_cluster(
    storage: Arc<InMemoryStorage>,
) -> Result<Vec<durable_core::WorkerHandle>, Box<dyn std::error::Error>> {
    let storage_dyn: Arc<dyn Storage> = storage;

    let engine = DurableEngine::builder_with_arc(storage_dyn)
        .register_fn(
            "order-fulfillment",
            |ctx: WorkflowContext, input: Value| async move {
                let order_id = input["order_id"].as_str().unwrap_or("unknown").to_string();
                let wait_secs = input["cooldown_secs"].as_u64().unwrap_or(0);
                let require_signal = input["require_signal"].as_bool().unwrap_or(false);
                let should_fail = input["should_fail"].as_bool().unwrap_or(false);

                let reservation = ctx
                    .step("reserve-inventory", || async {
                        tokio::time::sleep(Duration::from_millis(85)).await;
                        Ok(json!({ "reservation_id": format!("res-{order_id}"), "warehouse": "us-east-1" }))
                    })
                    .retry(RetryPolicy::exponential(3, Duration::from_millis(50)))
                    .await?;

                if wait_secs > 0 {
                    ctx.sleep("fraud-cooldown", Duration::from_secs(wait_secs))
                        .await?;
                }

                let payment = if require_signal {
                    let sig: Option<Value> = ctx
                        .wait_signal_timeout("payment-approved", Duration::from_secs(3600))
                        .await?;
                    match sig {
                        Some(payload) => payload,
                        None => return Err(DurableError::Custom("payment approval timed out".into())),
                    }
                } else {
                    ctx.step("charge-card", || async {
                        tokio::time::sleep(Duration::from_millis(160)).await;
                        if should_fail {
                            return Err(StepError::terminal("insufficient funds (card declined)"));
                        }
                        Ok(json!({ "tx_id": format!("tx-{order_id}"), "captured": true }))
                    })
                    .no_retry()
                    .await?
                };

                let tracking = ctx
                    .step("create-shipment", || async {
                        tokio::time::sleep(Duration::from_millis(110)).await;
                        Ok(json!({ "carrier": "fedex", "tracking": format!("TRK-{order_id}") }))
                    })
                    .await?;

                Ok(json!({
                    "order_id": order_id,
                    "reservation": reservation,
                    "payment": payment,
                    "shipment": tracking,
                }))
            },
        )
        .register_fn(
            "invoice-reconciliation",
            |ctx: WorkflowContext, input: Value| async move {
                let batch = input["batch"].as_str().unwrap_or("daily").to_string();
                let _ = ctx
                    .step("fetch-ledger", || async {
                        tokio::time::sleep(Duration::from_millis(120)).await;
                        Ok(json!({ "batch": batch, "rows": 1482 }))
                    })
                    .await?;
                ctx.sleep("settlement-window", Duration::from_secs(120))
                    .await?;
                ctx.step("finalize-report", || async {
                    Ok(json!({ "status": "balanced", "discrepancies": 0 }))
                })
                .await
            },
        )
        .build();

    // Seed diverse workflow states across two queues: "orders" and "billing".
    engine
        .start_by_name_with_id_on_queue(
            "ord-1001",
            "order-fulfillment",
            "orders",
            json!({ "order_id": "ord-1001", "item": "Mechanical Keyboard", "amount_cents": 15900 }),
        )
        .await?;

    engine
        .start_by_name_with_id_on_queue(
            "ord-1002",
            "order-fulfillment",
            "orders",
            json!({ "order_id": "ord-1002", "item": "4K Monitor", "amount_cents": 69900, "require_signal": true }),
        )
        .await?;

    engine
        .start_by_name_with_id_on_queue(
            "ord-1003",
            "order-fulfillment",
            "orders",
            json!({ "order_id": "ord-1003", "item": "USB-C Dock", "amount_cents": 22000, "should_fail": true }),
        )
        .await?;

    engine
        .start_by_name_with_id_on_queue(
            "ord-1004",
            "order-fulfillment",
            "orders",
            json!({ "order_id": "ord-1004", "item": "Ergonomic Chair", "amount_cents": 89000, "cooldown_secs": 45 }),
        )
        .await?;

    engine
        .start_by_name_with_id_on_queue(
            "inv-2026-12",
            "invoice-reconciliation",
            "billing",
            json!({ "batch": "2026-12-22", "currency": "USD" }),
        )
        .await?;

    let w_orders = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("demo-orders-1")
            .with_queue("orders")
            .with_poll_interval(Duration::from_millis(50)),
    );
    let w_billing = engine.spawn_worker(
        WorkerConfig::default()
            .with_worker_id("demo-billing-1")
            .with_queue("billing")
            .with_poll_interval(Duration::from_millis(50)),
    );

    Ok(vec![w_orders, w_billing])
}
