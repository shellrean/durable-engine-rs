# Monitoring UI

`durable-ui` provides a zero-build, single-file embedded web dashboard and JSON API for inspecting workflows, viewing execution waterfalls, delivering signals, and cancelling runs.

## Embedding Inside an Existing Axum App

Mount `durable-ui` at `/` or under any path prefix with `.nest(...)` — all frontend requests use relative URLs:

```rust,no_run
use std::sync::Arc;
use std::time::Duration;
use axum::Router;
use durable_engine::prelude::*;
use durable_ui::UiConfig;

# async fn serve_app(storage: PostgresStorage) -> Result<(), Box<dyn std::error::Error>> {
let storage: Arc<dyn Storage> = Arc::new(storage);

let ui_config = UiConfig::default()
    .with_read_only(false)
    .with_auth_token(std::env::var("DURABLE_UI_AUTH_TOKEN")?)
    .with_request_timeout(Duration::from_secs(30));

let app = Router::new()
    .nest("/durable", durable_ui::router_with_config(storage, ui_config));

let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
axum::serve(listener, app).await?;
# Ok(())
# }
```

For quick local prototyping without authentication or custom timeouts, use `durable_ui::router(storage)` or `durable_ui::router_from(storage)`.

## Running the Standalone `durable-ui` CLI

Run the demo dashboard immediately with live sample workflows (no PostgreSQL required):

```bash
cargo run -p durable-ui -- --demo
```

Or connect to a PostgreSQL database:

```bash
cargo run -p durable-ui -- \
  --database-url "$DATABASE_URL" \
  --bind 127.0.0.1:3100 \
  --read-only \
  --auth-token "your-secret-token"
```

### CLI Flags & Environment Variables

| Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `--demo` | — | `false` | Run with live in-memory sample workflows. |
| `--bind <ADDR>` | `DURABLE_UI_BIND` | `127.0.0.1:3100` | Socket address to bind (`SIGINT`/`SIGTERM` graceful shutdown). |
| `--database-url <URL>` | `DATABASE_URL` | — | PostgreSQL connection URL. |
| `--migrate` | — | `false` | Opt-in: apply PostgreSQL schema migrations before serving. |
| `--read-only` | `DURABLE_UI_READ_ONLY` | `false` | Block mutating routes (`POST .../signals`, `POST .../cancel`) with `403 Forbidden`. |
| `--auth-token <TOKEN>` | `DURABLE_UI_AUTH_TOKEN` | — | Require `Authorization: Bearer <TOKEN>` (constant-time check) on `/api/*`. |

When binding to a non-loopback address without `--auth-token`, the CLI logs a startup warning.

If you embed `durable-ui` as a library and do not need the CLI binary or `tracing-subscriber`, disable default features:

```toml
durable-ui = { version = "0.2", default-features = false }
```

## Security Controls & HTTP API

Every response from `durable-ui` includes hardening headers:
- `X-Content-Type-Options: nosniff`
- `X-Frame-Options: DENY`
- `Referrer-Policy: no-referrer`
- `Content-Security-Policy: default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'`

Internal storage errors are logged via `tracing::error!` and sanitized to a generic `"internal storage error"` HTTP `500` body so raw `sqlx` details are never leaked to clients.

### CSRF Protection on Mutating Routes

All mutating `POST` endpoints require **either** `Content-Type: application/json` **or** the custom header `X-Durable-UI: 1` (rejecting cross-origin HTML form / `no-cors` CSRF requests with `415 Unsupported Media Type`):

```bash
# Send a signal
curl -X POST http://127.0.0.1:3100/api/workflows/order-1001/signals \
  -H "Authorization: Bearer your-secret-token" \
  -H "Content-Type: application/json" \
  -H "X-Durable-UI: 1" \
  -d '{"name":"manager-approval","payload":{"approved":true,"reviewer":"alice"}}'

# Cancel a workflow
curl -X POST http://127.0.0.1:3100/api/workflows/order-1001/cancel \
  -H "Authorization: Bearer your-secret-token" \
  -H "X-Durable-UI: 1"
```

### JSON Endpoints

| Endpoint | Description |
| --- | --- |
| `GET /` | Embedded single-file monitoring UI (supports `#workflow=<id>` URL hash deep-linking, auto-refresh with in-flight guard, clickable status summary cards, pagination, and journal waterfall inspector). |
| `GET /api/summary` | Lightweight aggregate counts (`total`, `pending`, `running`, `suspended`, `completed`, `failed`, `cancelled`, `queues`) via `Storage::workflow_summary()`. |
| `GET /api/workflows?status=&queue=&q=&limit=50&offset=0` | Paginated workflow list (`limit` default `50`, max `200`) returning `{ workflows, total, limit, offset, has_more }`. |
| `GET /api/workflows/{id}` | Full `WorkflowRecord` (including `attempt`, `consecutive_failures`, `lease_owner`, `lease_expires_at`, `updated_at`) and ordered `journal`. |
| `POST /api/workflows/{id}/signals` | Deliver a signal (`{"name":"...","payload":...}`). Returns `409 Conflict` if the workflow is already terminal. |
| `POST /api/workflows/{id}/cancel` | Cancel a non-terminal workflow (`{"cancelled": true \| false}`). |
