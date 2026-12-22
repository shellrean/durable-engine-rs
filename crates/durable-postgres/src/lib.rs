//! PostgreSQL ACID persistence backend for `durable-engine`.
//!
//! Built on `sqlx` with TLS enabled via `rustls` (`tls-rustls`), making it ready for
//! managed PostgreSQL providers (RDS, Cloud SQL, Neon, Supabase) requiring `sslmode=require`.
//!
//! # Key Design Choices
//! - **Unified `runnable_at` Partial Index + `FOR UPDATE SKIP LOCKED`**: Multiple workers claim
//!   runnable workflows (pending, due timers, expired leases) in `O(log N)` index order without
//!   blocking each other or sorting backlog rows. Idle polls execute a single statement with no
//!   explicit transaction wrapper.
//! - **Monotonic Fencing (`attempt`) + Server-Side Expiry (`lease_expires_at > NOW()`)**: Every
//!   journal append, lease renewal, and state transition verifies `status == 'running'`,
//!   `lease_owner == worker_id`, `attempt == expected`, and `lease_expires_at > NOW()` against
//!   PostgreSQL's authoritative `NOW()` clock, eliminating clock-skew lease stealing and ABA
//!   split-brain.
//! - **Race-Free Signals**: Both `suspend_workflow` and `send_signal` run under explicit
//!   `READ COMMITTED` transactions and lock the workflow row `FOR UPDATE`, preventing lost-wakeup
//!   races, preserving FIFO signal ordering, and rejecting signals on terminal workflows.
//! - **Advisory-Locked Versioned Migrations**: [`PostgresStorage::migrate`] serializes schema
//!   upgrades with `pg_advisory_xact_lock` and tracks applied versions in
//!   `durable_schema_migrations`, making concurrent multi-replica startup safe.
//! - **Poison-Row Quarantine**: Corrupted workflow or journal rows encountered during
//!   `claim_next_workflow` are quarantined as `failed` instead of rolling back and starving
//!   healthy workflows behind them in the queue.
//!
//! # Connecting & Running Migrations
//!
//! ```rust,no_run
//! use std::time::Duration;
//! use durable_postgres::{PostgresConfig, PostgresStorage};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! // Connect with default pool settings (max_connections = 32, acquire_timeout = 10s).
//! let url = std::env::var("DATABASE_URL")?;
//! let storage = PostgresStorage::connect(&url).await?;
//! storage.migrate().await?;
//!
//! // Or customize connection pool sizing & lifetimes explicitly.
//! let tuned = PostgresStorage::connect_with_config(
//!     &url,
//!     PostgresConfig::default()
//!         .with_max_connections(32)
//!         .with_min_connections(4)
//!         .with_acquire_timeout(Duration::from_secs(10))
//!         .with_idle_timeout(Some(Duration::from_secs(300)))
//!         .with_max_lifetime(Some(Duration::from_secs(1800))),
//! )
//! .await?;
//! tuned.migrate().await?;
//! # Ok(())
//! # }
//! ```
//!
//! You can also share an existing application `sqlx::PgPool` via [`PostgresStorage::from_pool`].

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use durable_core::{
    ClaimedWorkflow, DurableError, DurableResult, EntryKind, JournalEntry, ListWorkflowsPage,
    ListWorkflowsQuery, SignalValidator, Storage, SuspendReason, WorkflowRecord, WorkflowStatus,
    WorkflowSummary,
};
use serde_json::Value;
use sqlx::postgres::types::PgInterval;
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::{PgPool, Postgres, Row, Transaction};

const INIT_SQL: &str = include_str!("../migrations/0001_init.sql");
const HARDENING_SQL: &str = include_str!("../migrations/0002_hardening.sql");

const MIGRATIONS: &[(i32, &str, &str)] = &[
    (1, "0001_init", INIT_SQL),
    (2, "0002_hardening", HARDENING_SQL),
];

/// Distinct 64-bit PostgreSQL advisory lock key used to serialize schema migrations.
const MIGRATION_LOCK_KEY: i64 = 0x6475_7261_626c_6501;

/// Maximum duration accepted when converting Rust [`Duration`] into PostgreSQL `INTERVAL`
/// (~100,000 years, safely within both PostgreSQL `TIMESTAMPTZ` and `chrono::DateTime<Utc>`).
const MAX_INTERVAL_SECS: u64 = 100_000 * 365 * 86_400;

/// Maximum consecutive corrupted/poison rows quarantined during a single `claim_next_workflow` call.
const MAX_QUARANTINE_PER_CLAIM: usize = 16;

const WORKFLOW_SELECT_COLS: &str = "id, workflow_type, queue, input, status, output, error,
    wake_at, waiting_signal, lease_owner, lease_expires_at,
    attempt, consecutive_failures, created_at, updated_at";

/// Connection pool configuration for [`PostgresStorage`].
#[derive(Debug, Clone)]
pub struct PostgresConfig {
    /// Maximum number of connections in the pool (default: `32`).
    pub max_connections: u32,
    /// Minimum number of idle connections maintained in the pool (default: `0`).
    pub min_connections: u32,
    /// Maximum time to wait when acquiring a connection from the pool (default: `10s`).
    pub acquire_timeout: Duration,
    /// Optional idle connection timeout before closing (default: `Some(10m)`).
    pub idle_timeout: Option<Duration>,
    /// Optional maximum connection lifetime (default: `Some(30m)`).
    pub max_lifetime: Option<Duration>,
}

impl Default for PostgresConfig {
    fn default() -> Self {
        Self {
            max_connections: 32,
            min_connections: 0,
            acquire_timeout: Duration::from_secs(10),
            idle_timeout: Some(Duration::from_secs(600)),
            max_lifetime: Some(Duration::from_secs(1800)),
        }
    }
}

impl PostgresConfig {
    pub fn with_max_connections(mut self, max_connections: u32) -> Self {
        self.max_connections = max_connections.max(1);
        self
    }

    pub fn with_min_connections(mut self, min_connections: u32) -> Self {
        self.min_connections = min_connections;
        self
    }

    pub fn with_acquire_timeout(mut self, acquire_timeout: Duration) -> Self {
        self.acquire_timeout = acquire_timeout;
        self
    }

    pub fn with_idle_timeout(mut self, idle_timeout: Option<Duration>) -> Self {
        self.idle_timeout = idle_timeout;
        self
    }

    pub fn with_max_lifetime(mut self, max_lifetime: Option<Duration>) -> Self {
        self.max_lifetime = max_lifetime;
        self
    }
}

/// Production PostgreSQL persistence backend for `durable-engine`.
///
/// Can either open a dedicated connection pool via [`PostgresStorage::connect`] /
/// [`PostgresStorage::connect_with_config`] or share your application's existing [`PgPool`] via
/// [`PostgresStorage::from_pool`].
#[derive(Clone)]
pub struct PostgresStorage {
    pool: PgPool,
}

impl PostgresStorage {
    /// Connect to PostgreSQL using `database_url` with sensible production defaults
    /// ([`PostgresConfig::default`]).
    pub async fn connect(database_url: &str) -> DurableResult<Self> {
        Self::connect_with_config(database_url, PostgresConfig::default()).await
    }

    /// Connect to PostgreSQL using `database_url` and custom [`PostgresConfig`] pool settings.
    pub async fn connect_with_config(
        database_url: &str,
        config: PostgresConfig,
    ) -> DurableResult<Self> {
        let max_conns = config.max_connections.max(1);
        let min_conns = config.min_connections.min(max_conns);

        let pool = PgPoolOptions::new()
            .max_connections(max_conns)
            .min_connections(min_conns)
            .acquire_timeout(config.acquire_timeout)
            .idle_timeout(config.idle_timeout)
            .max_lifetime(config.max_lifetime)
            .connect(database_url)
            .await
            .map_err(pg_err)?;
        Ok(Self { pool })
    }

    /// Wrap an existing application [`PgPool`].
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Access the underlying [`PgPool`].
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Idempotently apply versioned `durable_*` schema migrations under a PostgreSQL
    /// transaction-scoped advisory lock (`pg_advisory_xact_lock`).
    ///
    /// Safe to invoke concurrently from multiple replicas during startup and safe to run
    /// against databases previously initialized with unversioned `0001_init.sql`.
    pub async fn migrate(&self) -> DurableResult<()> {
        let mut tx = begin_read_committed_tx(&self.pool).await?;

        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(MIGRATION_LOCK_KEY)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS durable_schema_migrations (
                version    INTEGER PRIMARY KEY,
                name       TEXT NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
        )
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;

        for &(version, name, sql) in MIGRATIONS {
            let applied = sqlx::query_scalar::<_, i32>(
                "SELECT 1 FROM durable_schema_migrations WHERE version = $1",
            )
            .bind(version)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_err)?;

            if applied.is_some() {
                continue;
            }

            sqlx::raw_sql(sql).execute(&mut *tx).await.map_err(pg_err)?;

            sqlx::query("INSERT INTO durable_schema_migrations (version, name) VALUES ($1, $2)")
                .bind(version)
                .bind(name)
                .execute(&mut *tx)
                .await
                .map_err(pg_err)?;
        }

        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }
}

fn pg_err(err: sqlx::Error) -> DurableError {
    DurableError::Storage(err.to_string())
}

fn is_unique_violation(err: &sqlx::Error) -> bool {
    matches!(
        err,
        sqlx::Error::Database(db_err) if db_err.code().as_deref() == Some("23505")
    )
}

fn i32_from_u32(val: u32, field: &str) -> DurableResult<i32> {
    i32::try_from(val)
        .map_err(|_| DurableError::Storage(format!("{field} value {val} exceeds i32::MAX")))
}

fn i64_from_u64(val: u64, field: &str) -> DurableResult<i64> {
    i64::try_from(val)
        .map_err(|_| DurableError::Storage(format!("{field} value {val} exceeds i64::MAX")))
}

fn duration_to_pg_interval(duration: Duration) -> DurableResult<PgInterval> {
    if duration.is_zero() {
        return Ok(PgInterval {
            months: 0,
            days: 0,
            microseconds: 0,
        });
    }
    if duration.as_secs() > MAX_INTERVAL_SECS {
        return Err(DurableError::Storage(format!(
            "duration {duration:?} exceeds maximum supported PostgreSQL interval"
        )));
    }
    let micros = duration
        .as_secs()
        .checked_mul(1_000_000)
        .and_then(|s| s.checked_add(u64::from(duration.subsec_micros())))
        .and_then(|us| i64::try_from(us).ok())
        .ok_or_else(|| DurableError::Storage(format!("duration {duration:?} overflows i64")))?;
    // Preserve non-zero sub-microsecond durations as 1 microsecond so leases/backoffs don't
    // collapse to zero.
    Ok(PgInterval {
        months: 0,
        days: 0,
        microseconds: micros.max(1),
    })
}

fn escape_ilike_pattern(raw: &str) -> String {
    let mut escaped = String::with_capacity(raw.len() + 2);
    escaped.push('%');
    for ch in raw.chars() {
        match ch {
            '\\' | '%' | '_' => {
                escaped.push('\\');
                escaped.push(ch);
            }
            other => escaped.push(other),
        }
    }
    escaped.push('%');
    escaped
}

async fn begin_read_committed_tx(pool: &PgPool) -> DurableResult<Transaction<'_, Postgres>> {
    let mut tx = pool.begin().await.map_err(pg_err)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;
    Ok(tx)
}

enum DecodeError {
    Corrupt(String),
    Transient(DurableError),
}

impl From<DecodeError> for DurableError {
    fn from(err: DecodeError) -> Self {
        match err {
            DecodeError::Corrupt(msg) => DurableError::Storage(msg),
            DecodeError::Transient(err) => err,
        }
    }
}

fn decode_workflow_row(row: &PgRow) -> Result<WorkflowRecord, DecodeError> {
    let col_err = |e: sqlx::Error| DecodeError::Corrupt(format!("corrupt workflow row: {e}"));

    let status_str: String = row.try_get("status").map_err(col_err)?;
    let status = WorkflowStatus::parse(&status_str)
        .ok_or_else(|| DecodeError::Corrupt(format!("unknown workflow status: {status_str}")))?;
    let attempt_i32: i32 = row.try_get("attempt").map_err(col_err)?;
    let attempt = u32::try_from(attempt_i32)
        .map_err(|_| DecodeError::Corrupt(format!("negative workflow attempt: {attempt_i32}")))?;
    let failures_i32: i32 = row.try_get("consecutive_failures").map_err(col_err)?;
    let consecutive_failures = u32::try_from(failures_i32).map_err(|_| {
        DecodeError::Corrupt(format!("negative consecutive_failures: {failures_i32}"))
    })?;

    Ok(WorkflowRecord {
        id: row.try_get("id").map_err(col_err)?,
        workflow_type: row.try_get("workflow_type").map_err(col_err)?,
        queue: row.try_get("queue").map_err(col_err)?,
        input: row.try_get("input").map_err(col_err)?,
        status,
        output: row.try_get("output").map_err(col_err)?,
        error: row.try_get("error").map_err(col_err)?,
        wake_at: row.try_get("wake_at").map_err(col_err)?,
        waiting_signal: row.try_get("waiting_signal").map_err(col_err)?,
        lease_owner: row.try_get("lease_owner").map_err(col_err)?,
        lease_expires_at: row.try_get("lease_expires_at").map_err(col_err)?,
        attempt,
        consecutive_failures,
        created_at: row.try_get("created_at").map_err(col_err)?,
        updated_at: row.try_get("updated_at").map_err(col_err)?,
    })
}

fn row_to_workflow(row: &PgRow) -> DurableResult<WorkflowRecord> {
    decode_workflow_row(row).map_err(Into::into)
}

async fn load_journal_pool(
    pool: &PgPool,
    workflow_id: &str,
) -> Result<Vec<JournalEntry>, DecodeError> {
    let rows = sqlx::query(
        "SELECT workflow_id, seq, kind, created_at
         FROM durable_journal
         WHERE workflow_id = $1
         ORDER BY seq ASC",
    )
    .bind(workflow_id)
    .fetch_all(pool)
    .await
    .map_err(|e| DecodeError::Transient(pg_err(e)))?;

    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        let col_err = |e: sqlx::Error| DecodeError::Corrupt(format!("corrupt journal row: {e}"));
        let seq_i64: i64 = row.try_get("seq").map_err(col_err)?;
        let seq = u64::try_from(seq_i64)
            .map_err(|_| DecodeError::Corrupt(format!("negative journal seq: {seq_i64}")))?;
        let kind_val: Value = row.try_get("kind").map_err(col_err)?;
        let kind: EntryKind = serde_json::from_value(kind_val).map_err(|e| {
            DecodeError::Corrupt(format!("corrupt journal entry at seq {seq}: {e}"))
        })?;
        entries.push(JournalEntry {
            workflow_id: row.try_get("workflow_id").map_err(col_err)?,
            seq,
            kind,
            created_at: row.try_get("created_at").map_err(col_err)?,
        });
    }
    Ok(entries)
}

async fn quarantine_poison_workflow(
    pool: &PgPool,
    workflow_id: &str,
    attempt: i32,
    reason: &str,
) -> DurableResult<()> {
    sqlx::query(
        "UPDATE durable_workflows
         SET status = 'failed',
             output = NULL,
             error = $1,
             lease_owner = NULL,
             lease_expires_at = NULL,
             wake_at = NULL,
             waiting_signal = NULL,
             runnable_at = NULL,
             consecutive_failures = 0,
             updated_at = NOW()
         WHERE id = $2 AND attempt = $3",
    )
    .bind(format!("quarantined corrupt workflow record: {reason}"))
    .bind(workflow_id)
    .bind(attempt)
    .execute(pool)
    .await
    .map_err(pg_err)?;
    Ok(())
}

/// Lock the workflow row `FOR UPDATE`, verify `(worker_id, attempt)` holds an unexpired lease
/// against PostgreSQL `NOW()`, and return the authoritative `db_now`.
async fn verify_lease_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow_id: &str,
    worker_id: &str,
    attempt: u32,
) -> DurableResult<DateTime<Utc>> {
    let row = sqlx::query(
        "SELECT status, lease_owner, attempt, lease_expires_at, NOW() AS db_now
         FROM durable_workflows
         WHERE id = $1
         FOR UPDATE",
    )
    .bind(workflow_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(pg_err)?;

    let Some(row) = row else {
        return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
    };

    let status: String = row.try_get("status").map_err(pg_err)?;
    let owner: Option<String> = row.try_get("lease_owner").map_err(pg_err)?;
    let db_attempt: i32 = row.try_get("attempt").map_err(pg_err)?;
    let lease_expires_at: Option<DateTime<Utc>> =
        row.try_get("lease_expires_at").map_err(pg_err)?;
    let db_now: DateTime<Utc> = row.try_get("db_now").map_err(pg_err)?;

    let attempt_matches = u32::try_from(db_attempt).is_ok_and(|a| a == attempt);
    let unexpired = lease_expires_at.is_some_and(|exp| exp > db_now);

    if status != WorkflowStatus::Running.as_str()
        || owner.as_deref() != Some(worker_id)
        || !attempt_matches
        || !unexpired
    {
        return Err(DurableError::LeaseLost {
            workflow_id: workflow_id.to_string(),
            worker_id: worker_id.to_string(),
        });
    }

    Ok(db_now)
}

async fn has_unconsumed_signal_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow_id: &str,
    signal_name: &str,
) -> DurableResult<bool> {
    let pending_sig = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM durable_signals
         WHERE workflow_id = $1 AND name = $2 AND consumed = FALSE
         ORDER BY id ASC
         LIMIT 1",
    )
    .bind(workflow_id)
    .bind(signal_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(pg_err)?;
    Ok(pending_sig.is_some())
}

async fn requeue_workflow_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow_id: &str,
) -> DurableResult<()> {
    sqlx::query(
        "UPDATE durable_workflows
         SET status = 'pending',
             wake_at = NULL,
             waiting_signal = NULL,
             lease_owner = NULL,
             lease_expires_at = NULL,
             runnable_at = NOW(),
             consecutive_failures = 0,
             updated_at = NOW()
         WHERE id = $1",
    )
    .bind(workflow_id)
    .execute(&mut **tx)
    .await
    .map_err(pg_err)?;
    Ok(())
}

async fn park_workflow_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow_id: &str,
    wake_at: Option<DateTime<Utc>>,
    waiting_signal: Option<&str>,
) -> DurableResult<()> {
    sqlx::query(
        "UPDATE durable_workflows
         SET status = 'suspended',
             wake_at = $1,
             waiting_signal = $2,
             lease_owner = NULL,
             lease_expires_at = NULL,
             runnable_at = $1,
             consecutive_failures = 0,
             updated_at = NOW()
         WHERE id = $3",
    )
    .bind(wake_at)
    .bind(waiting_signal)
    .bind(workflow_id)
    .execute(&mut **tx)
    .await
    .map_err(pg_err)?;
    Ok(())
}

#[async_trait]
impl Storage for PostgresStorage {
    async fn server_now(&self) -> DurableResult<DateTime<Utc>> {
        sqlx::query_scalar::<_, DateTime<Utc>>("SELECT NOW()")
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)
    }

    async fn create_workflow(&self, record: WorkflowRecord) -> DurableResult<()> {
        let attempt = i32_from_u32(record.attempt, "attempt")?;
        let consecutive_failures =
            i32_from_u32(record.consecutive_failures, "consecutive_failures")?;
        let status_str = record.status.as_str();

        let res = sqlx::query(
            "INSERT INTO durable_workflows (
                id, workflow_type, queue, input, status, output, error,
                wake_at, waiting_signal, lease_owner, lease_expires_at,
                attempt, consecutive_failures, runnable_at, created_at, updated_at
             )
             VALUES (
                $1, $2, $3, $4, $5, $6, $7,
                $8, $9, $10, $11,
                $12, $13,
                CASE
                    WHEN $5 = 'pending' THEN NOW()
                    WHEN $5 = 'suspended' THEN $8
                    WHEN $5 = 'running' THEN $11
                    ELSE NULL
                END,
                NOW(), NOW()
             )",
        )
        .bind(&record.id)
        .bind(&record.workflow_type)
        .bind(&record.queue)
        .bind(&record.input)
        .bind(status_str)
        .bind(&record.output)
        .bind(&record.error)
        .bind(record.wake_at)
        .bind(&record.waiting_signal)
        .bind(&record.lease_owner)
        .bind(record.lease_expires_at)
        .bind(attempt)
        .bind(consecutive_failures)
        .execute(&self.pool)
        .await;

        match res {
            Ok(_) => Ok(()),
            Err(err) if is_unique_violation(&err) => {
                Err(DurableError::WorkflowAlreadyExists(record.id))
            }
            Err(err) => Err(pg_err(err)),
        }
    }

    async fn get_workflow(&self, workflow_id: &str) -> DurableResult<Option<WorkflowRecord>> {
        let sql = format!("SELECT {WORKFLOW_SELECT_COLS} FROM durable_workflows WHERE id = $1");
        let row = sqlx::query(&sql)
            .bind(workflow_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(pg_err)?;

        row.as_ref().map(row_to_workflow).transpose()
    }

    async fn list_workflows_page(
        &self,
        query: &ListWorkflowsQuery,
    ) -> DurableResult<ListWorkflowsPage> {
        let status_filter = query.status.map(|s| s.as_str());
        let queue_filter = query
            .queue
            .as_deref()
            .map(str::trim)
            .filter(|q| !q.is_empty());
        let search_pattern = query
            .search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(escape_ilike_pattern);

        let limit = i64::from(query.effective_limit());
        let offset = i64::try_from(query.offset).unwrap_or(i64::MAX);

        let sql = format!(
            "SELECT {WORKFLOW_SELECT_COLS}, COUNT(*) OVER() AS total_count
             FROM durable_workflows
             WHERE ($1::TEXT IS NULL OR status = $1)
               AND ($2::TEXT IS NULL OR queue = $2)
               AND (
                   $3::TEXT IS NULL
                   OR id ILIKE $3 ESCAPE '\\'
                   OR workflow_type ILIKE $3 ESCAPE '\\'
                   OR queue ILIKE $3 ESCAPE '\\'
               )
             ORDER BY updated_at DESC, id DESC
             LIMIT $4 OFFSET $5"
        );

        let rows = sqlx::query(&sql)
            .bind(status_filter)
            .bind(queue_filter)
            .bind(search_pattern.as_deref())
            .bind(limit)
            .bind(offset)
            .fetch_all(&self.pool)
            .await
            .map_err(pg_err)?;

        let total = if let Some(first) = rows.first() {
            let cnt: i64 = first.try_get("total_count").map_err(pg_err)?;
            u64::try_from(cnt).unwrap_or(0)
        } else if query.offset > 0 {
            let cnt = sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*)::BIGINT
                 FROM durable_workflows
                 WHERE ($1::TEXT IS NULL OR status = $1)
                   AND ($2::TEXT IS NULL OR queue = $2)
                   AND (
                       $3::TEXT IS NULL
                       OR id ILIKE $3 ESCAPE '\\'
                       OR workflow_type ILIKE $3 ESCAPE '\\'
                       OR queue ILIKE $3 ESCAPE '\\'
                   )",
            )
            .bind(status_filter)
            .bind(queue_filter)
            .bind(search_pattern.as_deref())
            .fetch_one(&self.pool)
            .await
            .map_err(pg_err)?;
            u64::try_from(cnt).unwrap_or(0)
        } else {
            0
        };

        let workflows: Vec<WorkflowRecord> = rows
            .iter()
            .map(row_to_workflow)
            .collect::<DurableResult<_>>()?;
        let has_more = query.offset.saturating_add(workflows.len() as u64) < total;

        Ok(ListWorkflowsPage {
            workflows,
            total,
            has_more,
        })
    }

    async fn workflow_summary(&self) -> DurableResult<WorkflowSummary> {
        let count_rows = sqlx::query(
            "SELECT status, COUNT(*)::BIGINT AS cnt
             FROM durable_workflows
             GROUP BY status",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;

        let mut summary = WorkflowSummary::default();
        for row in count_rows {
            let status_str: String = row.try_get("status").map_err(pg_err)?;
            let cnt_i64: i64 = row.try_get("cnt").map_err(pg_err)?;
            let cnt = u64::try_from(cnt_i64).unwrap_or(0);
            summary.total = summary.total.saturating_add(cnt);
            match WorkflowStatus::parse(&status_str) {
                Some(WorkflowStatus::Pending) => summary.pending = cnt,
                Some(WorkflowStatus::Running) => summary.running = cnt,
                Some(WorkflowStatus::Suspended) => summary.suspended = cnt,
                Some(WorkflowStatus::Completed) => summary.completed = cnt,
                Some(WorkflowStatus::Failed) => summary.failed = cnt,
                Some(WorkflowStatus::Cancelled) => summary.cancelled = cnt,
                None => {}
            }
        }

        let queues = sqlx::query_scalar::<_, String>(
            "SELECT DISTINCT queue FROM durable_workflows ORDER BY queue ASC",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(pg_err)?;
        summary.queues = queues;

        Ok(summary)
    }

    async fn claim_next_workflow(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
    ) -> DurableResult<Option<ClaimedWorkflow>> {
        let lease_interval = duration_to_pg_interval(lease_duration)?;

        for _ in 0..MAX_QUARANTINE_PER_CLAIM {
            // Single autocommit statement: 1 round-trip on idle poll (no BEGIN/COMMIT).
            let row = sqlx::query(
                "WITH next_wf AS (
                    SELECT id
                    FROM durable_workflows
                    WHERE queue = $1
                      AND runnable_at IS NOT NULL
                      AND runnable_at <= NOW()
                    ORDER BY runnable_at ASC, id ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                )
                UPDATE durable_workflows w
                SET status = 'running',
                    lease_owner = $2,
                    lease_expires_at = NOW() + $3,
                    runnable_at = NOW() + $3,
                    wake_at = NULL,
                    waiting_signal = NULL,
                    attempt = w.attempt + 1,
                    consecutive_failures = CASE
                        WHEN w.status = 'running' THEN LEAST(w.consecutive_failures, 2147483646) + 1
                        ELSE w.consecutive_failures
                    END,
                    updated_at = NOW()
                FROM next_wf
                WHERE w.id = next_wf.id
                RETURNING w.id, w.workflow_type, w.queue, w.input, w.status, w.output, w.error,
                          w.wake_at, w.waiting_signal, w.lease_owner, w.lease_expires_at,
                          w.attempt, w.consecutive_failures, w.created_at, w.updated_at,
                          NOW() AS claimed_at",
            )
            .bind(queue)
            .bind(worker_id)
            .bind(lease_interval)
            .fetch_optional(&self.pool)
            .await
            .map_err(pg_err)?;

            let Some(row) = row else {
                return Ok(None);
            };

            let wf_id: String = row.try_get("id").map_err(pg_err)?;
            let attempt_i32: i32 = row.try_get("attempt").map_err(pg_err)?;
            let claimed_at: DateTime<Utc> = row.try_get("claimed_at").map_err(pg_err)?;

            let record = match decode_workflow_row(&row) {
                Ok(rec) => rec,
                Err(DecodeError::Corrupt(reason)) => {
                    quarantine_poison_workflow(&self.pool, &wf_id, attempt_i32, &reason).await?;
                    continue;
                }
                Err(DecodeError::Transient(err)) => return Err(err),
            };

            let journal = match load_journal_pool(&self.pool, &record.id).await {
                Ok(entries) => entries,
                Err(DecodeError::Corrupt(reason)) => {
                    quarantine_poison_workflow(&self.pool, &wf_id, attempt_i32, &reason).await?;
                    continue;
                }
                Err(DecodeError::Transient(err)) => return Err(err),
            };

            return Ok(Some(ClaimedWorkflow {
                record,
                journal,
                claimed_at,
            }));
        }

        Ok(None)
    }

    async fn renew_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        lease_duration: Duration,
    ) -> DurableResult<bool> {
        let Ok(attempt_i32) = i32::try_from(attempt) else {
            return Ok(false);
        };
        let lease_interval = duration_to_pg_interval(lease_duration)?;

        let res = sqlx::query(
            "UPDATE durable_workflows
             SET lease_expires_at = NOW() + $1,
                 runnable_at = NOW() + $1,
                 updated_at = NOW()
             WHERE id = $2
               AND status = 'running'
               AND lease_owner = $3
               AND attempt = $4
               AND lease_expires_at IS NOT NULL
               AND lease_expires_at > NOW()",
        )
        .bind(lease_interval)
        .bind(workflow_id)
        .bind(worker_id)
        .bind(attempt_i32)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;

        Ok(res.rows_affected() > 0)
    }

    async fn release_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        backoff: Duration,
        count_failure: bool,
    ) -> DurableResult<()> {
        let mut tx = begin_read_committed_tx(&self.pool).await?;
        verify_lease_tx(&mut tx, workflow_id, worker_id, attempt).await?;

        if backoff.is_zero() {
            sqlx::query(
                "UPDATE durable_workflows
                 SET status = 'pending',
                     wake_at = NULL,
                     waiting_signal = NULL,
                     lease_owner = NULL,
                     lease_expires_at = NULL,
                     runnable_at = NOW(),
                     consecutive_failures = CASE
                         WHEN $1 THEN LEAST(consecutive_failures, 2147483646) + 1
                         ELSE consecutive_failures
                     END,
                     updated_at = NOW()
                 WHERE id = $2",
            )
            .bind(count_failure)
            .bind(workflow_id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        } else {
            let backoff_interval = duration_to_pg_interval(backoff)?;
            sqlx::query(
                "UPDATE durable_workflows
                 SET status = 'suspended',
                     wake_at = NOW() + $1,
                     waiting_signal = NULL,
                     lease_owner = NULL,
                     lease_expires_at = NULL,
                     runnable_at = NOW() + $1,
                     consecutive_failures = CASE
                         WHEN $2 THEN LEAST(consecutive_failures, 2147483646) + 1
                         ELSE consecutive_failures
                     END,
                     updated_at = NOW()
                 WHERE id = $3",
            )
            .bind(backoff_interval)
            .bind(count_failure)
            .bind(workflow_id)
            .execute(&mut *tx)
            .await
            .map_err(pg_err)?;
        }

        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn append_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        entry: JournalEntry,
    ) -> DurableResult<()> {
        if entry.workflow_id != workflow_id {
            return Err(DurableError::Storage(format!(
                "journal entry workflow_id '{}' does not match target workflow '{}'",
                entry.workflow_id, workflow_id
            )));
        }
        let seq_i64 = i64_from_u64(entry.seq, "seq")?;
        let kind_val = serde_json::to_value(&entry.kind)?;

        let mut tx = begin_read_committed_tx(&self.pool).await?;
        verify_lease_tx(&mut tx, workflow_id, worker_id, attempt).await?;

        let res = sqlx::query(
            "INSERT INTO durable_journal (workflow_id, seq, kind, created_at)
             VALUES ($1, $2, $3, NOW())",
        )
        .bind(workflow_id)
        .bind(seq_i64)
        .bind(kind_val)
        .execute(&mut *tx)
        .await;

        match res {
            Ok(_) => {
                tx.commit().await.map_err(pg_err)?;
                Ok(())
            }
            Err(err) if is_unique_violation(&err) => Err(DurableError::DuplicateSeq {
                workflow_id: workflow_id.to_string(),
                seq: entry.seq,
            }),
            Err(err) => Err(pg_err(err)),
        }
    }

    async fn get_journal(&self, workflow_id: &str) -> DurableResult<Vec<JournalEntry>> {
        let entries = load_journal_pool(&self.pool, workflow_id).await?;
        if entries.is_empty() {
            let exists =
                sqlx::query_scalar::<_, i32>("SELECT 1 FROM durable_workflows WHERE id = $1")
                    .bind(workflow_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(pg_err)?;
            if exists.is_none() {
                return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
            }
        }
        Ok(entries)
    }

    async fn complete_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        output: Value,
    ) -> DurableResult<()> {
        let mut tx = begin_read_committed_tx(&self.pool).await?;
        verify_lease_tx(&mut tx, workflow_id, worker_id, attempt).await?;

        sqlx::query(
            "UPDATE durable_workflows
             SET status = 'completed',
                 output = $1,
                 error = NULL,
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 wake_at = NULL,
                 waiting_signal = NULL,
                 runnable_at = NULL,
                 consecutive_failures = 0,
                 updated_at = NOW()
             WHERE id = $2",
        )
        .bind(output)
        .bind(workflow_id)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn fail_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        error: String,
    ) -> DurableResult<()> {
        let mut tx = begin_read_committed_tx(&self.pool).await?;
        verify_lease_tx(&mut tx, workflow_id, worker_id, attempt).await?;

        sqlx::query(
            "UPDATE durable_workflows
             SET status = 'failed',
                 output = NULL,
                 error = $1,
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 wake_at = NULL,
                 waiting_signal = NULL,
                 runnable_at = NULL,
                 consecutive_failures = 0,
                 updated_at = NOW()
             WHERE id = $2",
        )
        .bind(error)
        .bind(workflow_id)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn suspend_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        attempt: u32,
        reason: SuspendReason,
    ) -> DurableResult<()> {
        let mut tx = begin_read_committed_tx(&self.pool).await?;
        let db_now = verify_lease_tx(&mut tx, workflow_id, worker_id, attempt).await?;

        let (wake_at, waiting_signal, should_requeue) = match reason {
            SuspendReason::Timer { wake_at } => (Some(wake_at), None, wake_at <= db_now),
            SuspendReason::Signal { name } => {
                let ready = has_unconsumed_signal_tx(&mut tx, workflow_id, &name).await?;
                (None, Some(name), ready)
            }
            SuspendReason::SignalOrTimer { name, wake_at } => {
                let ready = wake_at <= db_now
                    || has_unconsumed_signal_tx(&mut tx, workflow_id, &name).await?;
                (Some(wake_at), Some(name), ready)
            }
        };

        if should_requeue {
            requeue_workflow_tx(&mut tx, workflow_id).await?;
        } else {
            park_workflow_tx(&mut tx, workflow_id, wake_at, waiting_signal.as_deref()).await?;
        }

        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn cancel_workflow(&self, workflow_id: &str) -> DurableResult<bool> {
        let mut tx = begin_read_committed_tx(&self.pool).await?;
        let status_opt = sqlx::query_scalar::<_, String>(
            "SELECT status FROM durable_workflows WHERE id = $1 FOR UPDATE",
        )
        .bind(workflow_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;

        let Some(status_str) = status_opt else {
            return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
        };

        let status = WorkflowStatus::parse(&status_str).ok_or_else(|| {
            DurableError::Storage(format!("unknown workflow status: {status_str}"))
        })?;
        if status.is_terminal() {
            tx.commit().await.map_err(pg_err)?;
            return Ok(false);
        }

        sqlx::query(
            "UPDATE durable_workflows
             SET status = 'cancelled',
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 wake_at = NULL,
                 waiting_signal = NULL,
                 runnable_at = NULL,
                 updated_at = NOW()
             WHERE id = $1",
        )
        .bind(workflow_id)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;
        Ok(true)
    }

    async fn send_signal(
        &self,
        workflow_id: &str,
        signal_name: &str,
        payload: Value,
    ) -> DurableResult<()> {
        let mut tx = begin_read_committed_tx(&self.pool).await?;

        // Lock the workflow row to serialize cleanly with concurrent suspend_workflow() calls
        // and preserve BIGSERIAL FIFO ordering per workflow.
        let status_opt = sqlx::query_scalar::<_, String>(
            "SELECT status FROM durable_workflows WHERE id = $1 FOR UPDATE",
        )
        .bind(workflow_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;

        let Some(status_str) = status_opt else {
            return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
        };

        let status = WorkflowStatus::parse(&status_str).ok_or_else(|| {
            DurableError::Storage(format!("unknown workflow status: {status_str}"))
        })?;
        if status.is_terminal() {
            return Err(DurableError::WorkflowTerminal {
                workflow_id: workflow_id.to_string(),
                status,
            });
        }

        sqlx::query(
            "INSERT INTO durable_signals (workflow_id, name, payload, consumed, created_at)
             VALUES ($1, $2, $3, FALSE, NOW())",
        )
        .bind(workflow_id)
        .bind(signal_name)
        .bind(payload)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;

        sqlx::query(
            "UPDATE durable_workflows
             SET status = 'pending',
                 wake_at = NULL,
                 waiting_signal = NULL,
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 runnable_at = NOW(),
                 updated_at = NOW()
             WHERE id = $1
               AND status = 'suspended'
               AND waiting_signal = $2",
        )
        .bind(workflow_id)
        .bind(signal_name)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;
        Ok(())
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
        let seq_i64 = i64_from_u64(seq, "seq")?;

        let mut tx = begin_read_committed_tx(&self.pool).await?;
        verify_lease_tx(&mut tx, workflow_id, worker_id, attempt).await?;

        // Check duplicate seq BEFORE consuming any signal so a conflict never drops signals.
        let seq_exists = sqlx::query_scalar::<_, i32>(
            "SELECT 1 FROM durable_journal WHERE workflow_id = $1 AND seq = $2",
        )
        .bind(workflow_id)
        .bind(seq_i64)
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;

        if seq_exists.is_some() {
            return Err(DurableError::DuplicateSeq {
                workflow_id: workflow_id.to_string(),
                seq,
            });
        }

        let mut last_id = i64::MIN;
        loop {
            let sig_row = sqlx::query(
                "SELECT id, payload
                 FROM durable_signals
                 WHERE workflow_id = $1
                   AND name = $2
                   AND consumed = FALSE
                   AND id > $3
                 ORDER BY id ASC
                 FOR UPDATE
                 LIMIT 1",
            )
            .bind(workflow_id)
            .bind(signal_name)
            .bind(last_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_err)?;

            let Some(sig_row) = sig_row else {
                tx.commit().await.map_err(pg_err)?;
                return Ok(None);
            };

            let sig_id: i64 = sig_row.try_get("id").map_err(pg_err)?;
            let payload: Value = sig_row.try_get("payload").map_err(pg_err)?;

            sqlx::query("UPDATE durable_signals SET consumed = TRUE WHERE id = $1")
                .bind(sig_id)
                .execute(&mut *tx)
                .await
                .map_err(pg_err)?;

            if let Some(check) = validate
                && check(&payload).is_err()
            {
                // Dead-letter malformed signal without journaling and continue scanning FIFO.
                last_id = sig_id;
                continue;
            }

            let kind = EntryKind::Signal {
                name: signal_name.to_string(),
                payload: payload.clone(),
            };
            let kind_val = serde_json::to_value(&kind)?;

            let insert_res = sqlx::query(
                "INSERT INTO durable_journal (workflow_id, seq, kind, created_at)
                 VALUES ($1, $2, $3, NOW())",
            )
            .bind(workflow_id)
            .bind(seq_i64)
            .bind(kind_val)
            .execute(&mut *tx)
            .await;

            match insert_res {
                Ok(_) => {
                    tx.commit().await.map_err(pg_err)?;
                    return Ok(Some(payload));
                }
                Err(err) if is_unique_violation(&err) => {
                    return Err(DurableError::DuplicateSeq {
                        workflow_id: workflow_id.to_string(),
                        seq,
                    });
                }
                Err(err) => return Err(pg_err(err)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrations_are_strictly_increasing_and_non_empty() {
        let mut prev = 0;
        for &(version, name, sql) in MIGRATIONS {
            assert!(version > prev, "migration versions must strictly increase");
            assert!(!name.is_empty());
            assert!(!sql.trim().is_empty());
            prev = version;
        }
    }

    #[test]
    fn escape_ilike_escapes_wildcards_and_backslashes() {
        assert_eq!(escape_ilike_pattern("order_1"), "%order\\_1%");
        assert_eq!(escape_ilike_pattern("100%"), "%100\\%%");
        assert_eq!(escape_ilike_pattern(r"a\b"), r"%a\\b%");
    }

    #[test]
    fn duration_to_pg_interval_handles_zero_submicro_and_overflow() {
        let zero = duration_to_pg_interval(Duration::ZERO).unwrap();
        assert_eq!(zero.microseconds, 0);

        let sub_us = duration_to_pg_interval(Duration::from_nanos(250)).unwrap();
        assert_eq!(sub_us.microseconds, 1);

        let normal = duration_to_pg_interval(Duration::from_millis(125)).unwrap();
        assert_eq!(normal.microseconds, 125_000);

        assert!(duration_to_pg_interval(Duration::MAX).is_err());
    }

    #[test]
    fn postgres_config_builders_clamp_safely() {
        let cfg = PostgresConfig::default()
            .with_max_connections(0)
            .with_min_connections(4)
            .with_acquire_timeout(Duration::from_secs(5))
            .with_idle_timeout(None)
            .with_max_lifetime(Some(Duration::from_secs(60)));
        assert_eq!(cfg.max_connections, 1);
        assert_eq!(cfg.acquire_timeout, Duration::from_secs(5));
        assert!(cfg.idle_timeout.is_none());
        assert_eq!(cfg.max_lifetime, Some(Duration::from_secs(60)));
    }
}
