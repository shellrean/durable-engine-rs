use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use durable_core::{
    DurableEngine, DurableError, InMemoryStorage, RetryPolicy, StepError, Storage, WorkerConfig,
    WorkflowContext,
};
use durable_ui::UiConfig;
use serde_json::{Value, json};
use tracing::{info, warn};

const USAGE: &str = "\
durable-ui — Embedded web monitoring UI for durable-engine

USAGE:
    durable-ui [OPTIONS]

OPTIONS:
    -h, --help                  Print this help message and exit
    --demo                      Run with live in-memory sample workflows (no database required)
    --bind <ADDR>               Socket address to bind [env: DURABLE_UI_BIND] [default: 127.0.0.1:3100]
    --database-url <URL>        PostgreSQL connection URL [env: DATABASE_URL]
    --migrate                   Run PostgreSQL schema migrations before serving (opt-in)
    --read-only                 Disable mutating API actions (signal/cancel) [env: DURABLE_UI_READ_ONLY]
    --auth-token <TOKEN>        Require Authorization: Bearer <TOKEN> on /api/* [env: DURABLE_UI_AUTH_TOKEN]
";

#[derive(Debug, Default)]
struct CliOptions {
    help: bool,
    demo: bool,
    migrate: bool,
    read_only: bool,
    bind: Option<String>,
    database_url: Option<String>,
    auth_token: Option<String>,
}

fn parse_bool_env(name: &str) -> Result<bool, String> {
    match std::env::var(name) {
        Ok(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" | "" => Ok(false),
            _ => Err(format!(
                "invalid boolean value '{raw}' for environment variable {name}"
            )),
        },
        Err(_) => Ok(false),
    }
}

fn parse_args<I, S>(args: I) -> Result<CliOptions, String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut opts = CliOptions::default();
    let mut iter = args.into_iter().map(Into::into);
    // Skip binary name.
    let _ = iter.next();

    while let Some(arg) = iter.next() {
        if let Some(val) = arg.strip_prefix("--bind=") {
            if val.is_empty() {
                return Err("--bind requires a non-empty address".into());
            }
            opts.bind = Some(val.to_string());
        } else if let Some(val) = arg.strip_prefix("--database-url=") {
            if val.is_empty() {
                return Err("--database-url requires a non-empty URL".into());
            }
            opts.database_url = Some(val.to_string());
        } else if let Some(val) = arg.strip_prefix("--auth-token=") {
            if val.is_empty() {
                return Err("--auth-token requires a non-empty token".into());
            }
            opts.auth_token = Some(val.to_string());
        } else {
            match arg.as_str() {
                "-h" | "--help" => opts.help = true,
                "--demo" => opts.demo = true,
                "--migrate" => opts.migrate = true,
                "--read-only" => opts.read_only = true,
                "--bind" => {
                    let val = next_flag_value(&mut iter, "--bind", true)?;
                    opts.bind = Some(val);
                }
                "--database-url" => {
                    let val = next_flag_value(&mut iter, "--database-url", true)?;
                    opts.database_url = Some(val);
                }
                "--auth-token" => {
                    let val = next_flag_value(&mut iter, "--auth-token", false)?;
                    opts.auth_token = Some(val);
                }
                other => {
                    return Err(format!("unknown argument '{other}'"));
                }
            }
        }
    }

    Ok(opts)
}

fn next_flag_value(
    iter: &mut impl Iterator<Item = String>,
    flag: &str,
    reject_flag_like: bool,
) -> Result<String, String> {
    let Some(val) = iter.next() else {
        return Err(format!("missing value for {flag}"));
    };
    if val.is_empty() || (reject_flag_like && val.starts_with('-')) {
        return Err(format!("missing value for {flag} (found '{val}')"));
    }
    Ok(val)
}

fn is_loopback_bind(addr: &str) -> bool {
    if let Ok(sa) = addr.parse::<SocketAddr>() {
        return sa.ip().is_loopback();
    }
    let host = if let Some(rest) = addr.strip_prefix('[') {
        rest.split(']').next().unwrap_or("")
    } else {
        addr.rsplit_once(':').map_or(addr, |(h, _)| h)
    };
    host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "::1"
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let opts = match parse_args(std::env::args()) {
        Ok(o) => o,
        Err(msg) => {
            eprintln!("error: {msg}\n\n{USAGE}");
            std::process::exit(2);
        }
    };

    if opts.help {
        print!("{USAGE}");
        return Ok(());
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "info,durable_ui=info".into()),
        )
        .init();

    let bind_addr = opts
        .bind
        .or_else(|| std::env::var("DURABLE_UI_BIND").ok())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "127.0.0.1:3100".to_string());

    let read_only = opts.read_only || parse_bool_env("DURABLE_UI_READ_ONLY")?;
    let auth_token = opts
        .auth_token
        .or_else(|| std::env::var("DURABLE_UI_AUTH_TOKEN").ok())
        .filter(|s| !s.is_empty());

    let mut config = UiConfig::default().with_read_only(read_only);
    if let Some(token) = auth_token {
        config = config.with_auth_token(token);
    }

    if !is_loopback_bind(&bind_addr) {
        if config.auth_token.is_none() && !config.read_only {
            warn!(
                bind = %bind_addr,
                "binding durable-ui to a non-loopback address without --auth-token or --read-only; \
                 workflow inspection, signal injection, and cancellation endpoints are unauthenticated"
            );
        } else if config.auth_token.is_none() {
            warn!(
                bind = %bind_addr,
                "binding durable-ui to a non-loopback address without --auth-token; \
                 workflow records and payloads are readable without authentication"
            );
        }
    }

    if opts.demo {
        let storage = Arc::new(InMemoryStorage::new());
        let _workers = start_demo_cluster(Arc::clone(&storage)).await?;
        info!("starting durable-ui in --demo mode with live in-memory workflows");
        durable_ui::serve_with_config(&bind_addr, storage, config).await?;
        return Ok(());
    }

    #[cfg(feature = "postgres")]
    {
        let db_url = opts
            .database_url
            .or_else(|| std::env::var("DATABASE_URL").ok())
            .filter(|s| !s.trim().is_empty())
            .ok_or(
                "DATABASE_URL is required (pass --database-url, set DATABASE_URL, or pass --demo)",
            )?;

        let storage = durable_postgres::PostgresStorage::connect(&db_url).await?;
        if opts.migrate {
            info!("running PostgreSQL schema migrations (--migrate)");
            storage.migrate().await?;
        }
        durable_ui::serve_with_config(&bind_addr, Arc::new(storage), config).await?;
        Ok(())
    }

    #[cfg(not(feature = "postgres"))]
    {
        let _ = opts.migrate;
        Err(
            "postgres feature is disabled; pass --demo to run with in-memory sample workflows"
                .into(),
        )
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_flags_and_equals_syntax() {
        let opts = parse_args([
            "durable-ui",
            "--demo",
            "--migrate",
            "--read-only",
            "--bind",
            "0.0.0.0:8080",
            "--database-url=postgres://localhost/db",
            "--auth-token",
            "secret-token",
        ])
        .unwrap();

        assert!(opts.demo);
        assert!(opts.migrate);
        assert!(opts.read_only);
        assert_eq!(opts.bind.as_deref(), Some("0.0.0.0:8080"));
        assert_eq!(
            opts.database_url.as_deref(),
            Some("postgres://localhost/db")
        );
        assert_eq!(opts.auth_token.as_deref(), Some("secret-token"));
    }

    #[test]
    fn rejects_unknown_flags_and_missing_values() {
        assert!(parse_args(["durable-ui", "--bogus"]).is_err());
        assert!(parse_args(["durable-ui", "--bind"]).is_err());
        assert!(parse_args(["durable-ui", "--bind", "--demo"]).is_err());
        assert!(parse_args(["durable-ui", "--auth-token"]).is_err());
        assert!(parse_args(["durable-ui", "--auth-token="]).is_err());
    }

    #[test]
    fn loopback_detection() {
        assert!(is_loopback_bind("127.0.0.1:3100"));
        assert!(is_loopback_bind("[::1]:3100"));
        assert!(is_loopback_bind("localhost:3100"));
        assert!(!is_loopback_bind("0.0.0.0:3100"));
        assert!(!is_loopback_bind("[::]:3100"));
        assert!(!is_loopback_bind("192.168.1.10:3100"));
    }
}
