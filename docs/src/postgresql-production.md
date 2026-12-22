# PostgreSQL in Production

`durable-postgres` turns a standard PostgreSQL database (version 14+ recommended) into an ACID-compliant durable execution backend with zero external brokers or coordinators.

## Connection Pooling & TLS (`PostgresConfig`)

`durable-postgres` enables `sqlx` with `tls-rustls` out of the box, so `sslmode=require` and `sslmode=verify-full` work directly against managed PostgreSQL providers (AWS RDS, Google Cloud SQL, Azure Database for PostgreSQL, Neon, Supabase).

Configure pool limits explicitly using [`PostgresConfig`](https://docs.rs/durable-postgres/latest/durable_postgres/struct.PostgresConfig.html):

```rust,no_run
use std::time::Duration;
use durable_engine::prelude::*;

# async fn connect() -> DurableResult<PostgresStorage> {
let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

let storage = PostgresStorage::connect_with_config(
    &db_url,
    PostgresConfig::default()
        .with_max_connections(32)
        .with_min_connections(4)
        .with_acquire_timeout(Duration::from_secs(10))
        .with_idle_timeout(Some(Duration::from_secs(600)))
        .with_max_lifetime(Some(Duration::from_secs(1800))),
)
.await?;
# Ok(storage)
# }
```

You can also share your application's existing `sqlx::PgPool` via `PostgresStorage::from_pool(pool)`.

### Pool Sizing Rule of Thumb

Each worker pool with concurrency `C` can hold concurrent connections for active journal appends, heartbeats, polling, and signal delivery. Size `max_connections` comfortably above `worker.concurrency` (for example, `max_connections = 32` for `concurrency = 16`, or higher when sharing the pool with HTTP handlers and `durable-ui`).

## Schema & Advisory-Locked Versioned Migrations

Calling `storage.migrate().await?` executes versioned SQL migrations inside a single transaction guarded by `pg_advisory_xact_lock`, recording applied versions in `durable_schema_migrations`:

1. **`0001_init`**: Creates `durable_workflows`, `durable_journal`, `durable_signals`, and `idx_durable_signals_unconsumed`.
2. **`0002_hardening`**:
   - Adds `consecutive_failures` and unified `runnable_at` (backfilling pre-existing rows).
   - Enforces `CHECK` constraints on `status`, `attempt >= 0`, `consecutive_failures >= 0`, and `seq >= 0`.
   - Replaces legacy 3-way `OR` and redundant waiting-signal indexes with:
     - `idx_durable_workflows_runnable (queue, runnable_at, id) WHERE runnable_at IS NOT NULL`
     - `idx_durable_workflows_updated_at (updated_at DESC, id DESC)`
     - `idx_durable_workflows_status_updated (status, updated_at DESC, id DESC)`
     - `idx_durable_workflows_queue_updated (queue, updated_at DESC, id DESC)`
     - `idx_durable_signals_workflow_id (workflow_id)` (prevents sequential scans during `ON DELETE CASCADE`)

Because `migrate()` acquires a transaction-scoped advisory lock, multiple application replicas starting simultaneously will serialize cleanly without racing on DDL catalog creation (`pg_type_typname_nsp_index`).

> **Best Practice**: Run `storage.migrate()` from your deployment migration job or primary app startup — not from read-only monitoring instances (`durable-ui` keeps `--migrate` opt-in for this reason).

## Consistency & Scheduling Guarantees

### Monotonic `attempt` Fencing + Server `NOW()`

- Every claim atomically increments `attempt = attempt + 1` and sets `lease_expires_at = NOW() + $lease_interval` using PostgreSQL's single authoritative clock (`NOW()`), completely eliminating cross-worker clock skew lease stealing.
- Every mutating write (`append_journal`, `complete_workflow`, `fail_workflow`, `suspend_workflow`, `consume_signal_and_journal`, `release_lease`) locks the workflow row `FOR UPDATE` and verifies:
  ```sql
  status = 'running'
    AND lease_owner = $worker_id
    AND attempt = $expected_attempt
    AND lease_expires_at > NOW()
  ```
- `renew_lease` enforces the exact same predicate, so an expired or superseded attempt — even from the **same `worker_id`** (ABA / self-reclaim) — can never renew or write.
- All multi-statement transactions explicitly set `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`, so signal anti-lost-wakeup guarantees hold even if your PostgreSQL server defaults to `REPEATABLE READ` or `SERIALIZABLE`.

### Unified `runnable_at` Index & 1-Round-Trip Idle Polls

Every workflow state transition maintains `runnable_at`:
- `Pending` → `NOW()`
- `Suspended` with timer (`Timer` / `SignalOrTimer`) → `wake_at`
- `Suspended` waiting purely on a signal (`Signal`) → `NULL`
- `Running` → `lease_expires_at`
- Terminal (`Completed`, `Failed`, `Cancelled`) → `NULL`

`claim_next_workflow` executes a single autocommit `WITH next_wf AS (...) UPDATE ... RETURNING` statement using `idx_durable_workflows_runnable`:

```sql
SELECT id
FROM durable_workflows
WHERE queue = $1
  AND runnable_at IS NOT NULL
  AND runnable_at <= NOW()
ORDER BY runnable_at ASC, id ASC
FOR UPDATE SKIP LOCKED
LIMIT 1
```

This delivers O(log N) index-ordered claiming regardless of backlog depth, and idle polls cost **1 database round-trip** (no empty `BEGIN`/`COMMIT`).

### Poison-Row Quarantine

If a claimed workflow row or one of its `durable_journal` `JSONB` entries fails deserialization (for example, due to corrupted data or a dropped legacy `EntryKind` variant), `PostgresStorage` distinguishes `DecodeError::Corrupt` from transient database errors (`DecodeError::Transient`):
- Corrupt rows are quarantined as `status = 'failed'` (`runnable_at = NULL`) with a diagnostic error message, and the worker advances to claim the next healthy workflow — preventing head-of-line queue starvation.
- Transient connection errors propagate without failing the workflow.

## Production Operations Checklist

- **Autovacuum tuning**: `durable_workflows` sees frequent updates from heartbeats (`renew_lease`) and status transitions. For high-throughput deployments, lower `autovacuum_vacuum_scale_factor` (e.g., `0.02`–`0.05`) and set `fillfactor = 80` on `durable_workflows` to keep dead tuples low.
- **Retention & archival**: `durable_workflows`, `durable_journal`, and `durable_signals` do not auto-delete completed history. Schedule periodic batched cleanup of old terminal workflows:
  ```sql
  DELETE FROM durable_workflows
  WHERE id IN (
      SELECT id
      FROM durable_workflows
      WHERE status IN ('completed', 'failed', 'cancelled')
        AND updated_at < NOW() - INTERVAL '30 days'
      LIMIT 1000
  );
  ```
  `ON DELETE CASCADE` removes associated `durable_journal` and `durable_signals` rows efficiently via `durable_journal`'s primary key and `idx_durable_signals_workflow_id`.
- **Keep payloads compact**: Avoid storing multi-megabyte blobs directly in step outputs or signal payloads (every turn loads the workflow's journal). Store large artifacts in object storage (S3/GCS) and persist only the object key/URI in the journal.
- **Tune `poll_interval`**: On low-traffic queues with many worker replicas, raise `WorkerConfig::poll_interval` from `25ms` to `100ms`–`250ms` to reduce idle database QPS.
