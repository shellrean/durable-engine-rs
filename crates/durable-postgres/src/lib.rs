//! PostgreSQL ACID persistence backend for `durable-engine`.
//!
//! # Key Design Choices
//! - **`FOR UPDATE SKIP LOCKED`**: Multiple workers claim runnable workflows concurrently
//!   without blocking each other.
//! - **Row-level Fencing (`FOR UPDATE`)**: Every journal append and state transition locks
//!   the workflow row and verifies `status == 'running' && lease_owner == worker_id`, so a
//!   paused or zombie worker can never corrupt a workflow reclaimed by another worker.
//! - **Race-Free Signals**: Both `suspend_workflow` and `send_signal` lock the workflow row
//!   with `FOR UPDATE`, preventing lost-wakeup races under PostgreSQL `READ COMMITTED`.
//! - **Partial Indexes**: Completed workflow history never degrades polling performance.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use durable_core::{
    ClaimedWorkflow, DurableError, DurableResult, EntryKind, JournalEntry, Storage, SuspendReason,
    WorkflowRecord, WorkflowStatus,
};
use serde_json::Value;
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::{PgPool, Postgres, Row, Transaction};

const INIT_SQL: &str = include_str!("../migrations/0001_init.sql");

const WORKFLOW_SELECT_COLS: &str = "id, workflow_type, queue, input, status, output, error,
    wake_at, waiting_signal, lease_owner, lease_expires_at,
    attempt, created_at, updated_at";

/// Production PostgreSQL persistence backend for `durable-engine`.
///
/// Can either open a dedicated connection pool via [`PostgresStorage::connect`] or share
/// your application's existing [`PgPool`] via [`PostgresStorage::from_pool`].
#[derive(Clone)]
pub struct PostgresStorage {
    pool: PgPool,
}

impl PostgresStorage {
    /// Connect to PostgreSQL using `database_url` with sensible default pool settings.
    pub async fn connect(database_url: &str) -> DurableResult<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(16)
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

    /// Idempotently create required `durable_*` tables and partial indexes.
    pub async fn migrate(&self) -> DurableResult<()> {
        sqlx::raw_sql(INIT_SQL)
            .execute(&self.pool)
            .await
            .map_err(pg_err)?;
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

fn row_to_workflow(row: &PgRow) -> DurableResult<WorkflowRecord> {
    let status_str: String = row.try_get("status").map_err(pg_err)?;
    let status = WorkflowStatus::parse(&status_str)
        .ok_or_else(|| DurableError::Storage(format!("unknown workflow status: {status_str}")))?;
    let attempt: i32 = row.try_get("attempt").map_err(pg_err)?;

    Ok(WorkflowRecord {
        id: row.try_get("id").map_err(pg_err)?,
        workflow_type: row.try_get("workflow_type").map_err(pg_err)?,
        queue: row.try_get("queue").map_err(pg_err)?,
        input: row.try_get("input").map_err(pg_err)?,
        status,
        output: row.try_get("output").map_err(pg_err)?,
        error: row.try_get("error").map_err(pg_err)?,
        wake_at: row.try_get("wake_at").map_err(pg_err)?,
        waiting_signal: row.try_get("waiting_signal").map_err(pg_err)?,
        lease_owner: row.try_get("lease_owner").map_err(pg_err)?,
        lease_expires_at: row.try_get("lease_expires_at").map_err(pg_err)?,
        attempt: attempt.max(0) as u32,
        created_at: row.try_get("created_at").map_err(pg_err)?,
        updated_at: row.try_get("updated_at").map_err(pg_err)?,
    })
}

async fn verify_lease_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow_id: &str,
    worker_id: &str,
) -> DurableResult<()> {
    let row = sqlx::query(
        "SELECT status, lease_owner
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

    if status != WorkflowStatus::Running.as_str() || owner.as_deref() != Some(worker_id) {
        return Err(DurableError::LeaseLost {
            workflow_id: workflow_id.to_string(),
            worker_id: worker_id.to_string(),
        });
    }

    Ok(())
}

async fn load_journal_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow_id: &str,
) -> DurableResult<Vec<JournalEntry>> {
    let rows = sqlx::query(
        "SELECT workflow_id, seq, kind, created_at
         FROM durable_journal
         WHERE workflow_id = $1
         ORDER BY seq ASC",
    )
    .bind(workflow_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(pg_err)?;

    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        let seq: i64 = row.try_get("seq").map_err(pg_err)?;
        let kind_val: Value = row.try_get("kind").map_err(pg_err)?;
        let kind: EntryKind = serde_json::from_value(kind_val)?;
        entries.push(JournalEntry {
            workflow_id: row.try_get("workflow_id").map_err(pg_err)?,
            seq: seq as u64,
            kind,
            created_at: row.try_get("created_at").map_err(pg_err)?,
        });
    }
    Ok(entries)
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
    now: DateTime<Utc>,
) -> DurableResult<()> {
    sqlx::query(
        "UPDATE durable_workflows
         SET status = 'pending',
             wake_at = NULL,
             waiting_signal = NULL,
             lease_owner = NULL,
             lease_expires_at = NULL,
             updated_at = $1
         WHERE id = $2",
    )
    .bind(now)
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
    now: DateTime<Utc>,
) -> DurableResult<()> {
    sqlx::query(
        "UPDATE durable_workflows
         SET status = 'suspended',
             wake_at = $1,
             waiting_signal = $2,
             lease_owner = NULL,
             lease_expires_at = NULL,
             updated_at = $3
         WHERE id = $4",
    )
    .bind(wake_at)
    .bind(waiting_signal)
    .bind(now)
    .bind(workflow_id)
    .execute(&mut **tx)
    .await
    .map_err(pg_err)?;
    Ok(())
}

#[async_trait]
impl Storage for PostgresStorage {
    async fn create_workflow(&self, record: WorkflowRecord) -> DurableResult<()> {
        let sql = format!(
            "INSERT INTO durable_workflows ({WORKFLOW_SELECT_COLS})
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)"
        );
        let res = sqlx::query(&sql)
            .bind(&record.id)
            .bind(&record.workflow_type)
            .bind(&record.queue)
            .bind(&record.input)
            .bind(record.status.as_str())
            .bind(&record.output)
            .bind(&record.error)
            .bind(record.wake_at)
            .bind(&record.waiting_signal)
            .bind(&record.lease_owner)
            .bind(record.lease_expires_at)
            .bind(record.attempt as i32)
            .bind(record.created_at)
            .bind(record.updated_at)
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

    async fn list_workflows(
        &self,
        status: Option<WorkflowStatus>,
    ) -> DurableResult<Vec<WorkflowRecord>> {
        let rows = if let Some(status) = status {
            let sql = format!(
                "SELECT {WORKFLOW_SELECT_COLS}
                 FROM durable_workflows
                 WHERE status = $1
                 ORDER BY created_at ASC"
            );
            sqlx::query(&sql)
                .bind(status.as_str())
                .fetch_all(&self.pool)
                .await
                .map_err(pg_err)?
        } else {
            let sql = format!(
                "SELECT {WORKFLOW_SELECT_COLS}
                 FROM durable_workflows
                 ORDER BY created_at ASC"
            );
            sqlx::query(&sql)
                .fetch_all(&self.pool)
                .await
                .map_err(pg_err)?
        };

        rows.iter().map(row_to_workflow).collect()
    }

    async fn claim_next_workflow(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
        now: DateTime<Utc>,
    ) -> DurableResult<Option<ClaimedWorkflow>> {
        let lease_delta = chrono::Duration::from_std(lease_duration)
            .map_err(|e| DurableError::Storage(format!("invalid lease duration: {e}")))?;
        let expires_at = now + lease_delta;

        let mut tx = self.pool.begin().await.map_err(pg_err)?;

        let row = sqlx::query(
            "WITH next_wf AS (
                SELECT id
                FROM durable_workflows
                WHERE queue = $4
                  AND (
                      status = 'pending'
                      OR (status = 'suspended' AND wake_at IS NOT NULL AND wake_at <= $1)
                      OR (status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= $1)
                  )
                ORDER BY updated_at ASC, id ASC
                FOR UPDATE SKIP LOCKED
                LIMIT 1
            )
            UPDATE durable_workflows w
            SET status = 'running',
                lease_owner = $2,
                lease_expires_at = $3,
                wake_at = NULL,
                waiting_signal = NULL,
                attempt = w.attempt + 1,
                updated_at = $1
            FROM next_wf
            WHERE w.id = next_wf.id
            RETURNING w.id, w.workflow_type, w.queue, w.input, w.status, w.output, w.error,
                      w.wake_at, w.waiting_signal, w.lease_owner, w.lease_expires_at,
                      w.attempt, w.created_at, w.updated_at",
        )
        .bind(now)
        .bind(worker_id)
        .bind(expires_at)
        .bind(queue)
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;

        let Some(row) = row else {
            tx.commit().await.map_err(pg_err)?;
            return Ok(None);
        };

        let record = row_to_workflow(&row)?;
        let journal = load_journal_tx(&mut tx, &record.id).await?;
        tx.commit().await.map_err(pg_err)?;

        Ok(Some(ClaimedWorkflow { record, journal }))
    }

    async fn renew_lease(
        &self,
        workflow_id: &str,
        worker_id: &str,
        lease_duration: Duration,
        now: DateTime<Utc>,
    ) -> DurableResult<bool> {
        let lease_delta = chrono::Duration::from_std(lease_duration)
            .map_err(|e| DurableError::Storage(format!("invalid lease duration: {e}")))?;
        let expires_at = now + lease_delta;

        let res = sqlx::query(
            "UPDATE durable_workflows
             SET lease_expires_at = $1,
                 updated_at = $2
             WHERE id = $3 AND status = 'running' AND lease_owner = $4",
        )
        .bind(expires_at)
        .bind(now)
        .bind(workflow_id)
        .bind(worker_id)
        .execute(&self.pool)
        .await
        .map_err(pg_err)?;

        Ok(res.rows_affected() > 0)
    }

    async fn append_journal(
        &self,
        workflow_id: &str,
        worker_id: &str,
        entry: JournalEntry,
    ) -> DurableResult<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        verify_lease_tx(&mut tx, workflow_id, worker_id).await?;

        let kind_val = serde_json::to_value(&entry.kind)?;
        sqlx::query(
            "INSERT INTO durable_journal (workflow_id, seq, kind, created_at)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(workflow_id)
        .bind(entry.seq as i64)
        .bind(kind_val)
        .bind(entry.created_at)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn get_journal(&self, workflow_id: &str) -> DurableResult<Vec<JournalEntry>> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let exists = sqlx::query_scalar::<_, i32>("SELECT 1 FROM durable_workflows WHERE id = $1")
            .bind(workflow_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(pg_err)?;

        if exists.is_none() {
            return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
        }

        let entries = load_journal_tx(&mut tx, workflow_id).await?;
        tx.commit().await.map_err(pg_err)?;
        Ok(entries)
    }

    async fn complete_workflow(
        &self,
        workflow_id: &str,
        worker_id: &str,
        output: Value,
        now: DateTime<Utc>,
    ) -> DurableResult<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        verify_lease_tx(&mut tx, workflow_id, worker_id).await?;

        sqlx::query(
            "UPDATE durable_workflows
             SET status = 'completed',
                 output = $1,
                 error = NULL,
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 wake_at = NULL,
                 waiting_signal = NULL,
                 updated_at = $2
             WHERE id = $3",
        )
        .bind(output)
        .bind(now)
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
        error: String,
        now: DateTime<Utc>,
    ) -> DurableResult<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        verify_lease_tx(&mut tx, workflow_id, worker_id).await?;

        sqlx::query(
            "UPDATE durable_workflows
             SET status = 'failed',
                 error = $1,
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 wake_at = NULL,
                 waiting_signal = NULL,
                 updated_at = $2
             WHERE id = $3",
        )
        .bind(error)
        .bind(now)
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
        reason: SuspendReason,
        now: DateTime<Utc>,
    ) -> DurableResult<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        verify_lease_tx(&mut tx, workflow_id, worker_id).await?;

        let (wake_at, waiting_signal, should_requeue) = match reason {
            SuspendReason::Timer { wake_at } => (Some(wake_at), None, wake_at <= now),
            SuspendReason::Signal { name } => {
                let ready = has_unconsumed_signal_tx(&mut tx, workflow_id, &name).await?;
                (None, Some(name), ready)
            }
            SuspendReason::SignalOrTimer { name, wake_at } => {
                let ready =
                    wake_at <= now || has_unconsumed_signal_tx(&mut tx, workflow_id, &name).await?;
                (Some(wake_at), Some(name), ready)
            }
        };

        if should_requeue {
            requeue_workflow_tx(&mut tx, workflow_id, now).await?;
        } else {
            park_workflow_tx(
                &mut tx,
                workflow_id,
                wake_at,
                waiting_signal.as_deref(),
                now,
            )
            .await?;
        }

        tx.commit().await.map_err(pg_err)?;
        Ok(())
    }

    async fn cancel_workflow(&self, workflow_id: &str, now: DateTime<Utc>) -> DurableResult<bool> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        let status = sqlx::query_scalar::<_, String>(
            "SELECT status FROM durable_workflows WHERE id = $1 FOR UPDATE",
        )
        .bind(workflow_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;

        let Some(status_str) = status else {
            return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
        };

        if WorkflowStatus::parse(&status_str).is_some_and(|s| s.is_terminal()) {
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
                 updated_at = $1
             WHERE id = $2",
        )
        .bind(now)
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
        now: DateTime<Utc>,
    ) -> DurableResult<()> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;

        // Lock the workflow row to serialize cleanly with concurrent suspend_workflow() calls.
        let exists = sqlx::query_scalar::<_, i32>(
            "SELECT 1 FROM durable_workflows WHERE id = $1 FOR UPDATE",
        )
        .bind(workflow_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(pg_err)?;

        if exists.is_none() {
            return Err(DurableError::WorkflowNotFound(workflow_id.to_string()));
        }

        sqlx::query(
            "INSERT INTO durable_signals (workflow_id, name, payload, consumed, created_at)
             VALUES ($1, $2, $3, FALSE, $4)",
        )
        .bind(workflow_id)
        .bind(signal_name)
        .bind(payload)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;

        sqlx::query(
            "UPDATE durable_workflows
             SET status = 'pending',
                 wake_at = NULL,
                 waiting_signal = NULL,
                 updated_at = $1
             WHERE id = $2
               AND status = 'suspended'
               AND waiting_signal = $3",
        )
        .bind(now)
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
        signal_name: &str,
        seq: u64,
        now: DateTime<Utc>,
    ) -> DurableResult<Option<Value>> {
        let mut tx = self.pool.begin().await.map_err(pg_err)?;
        verify_lease_tx(&mut tx, workflow_id, worker_id).await?;

        let sig_row = sqlx::query(
            "SELECT id, payload
             FROM durable_signals
             WHERE workflow_id = $1 AND name = $2 AND consumed = FALSE
             ORDER BY id ASC
             FOR UPDATE
             LIMIT 1",
        )
        .bind(workflow_id)
        .bind(signal_name)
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

        let kind = EntryKind::Signal {
            name: signal_name.to_string(),
            payload: payload.clone(),
        };
        let kind_val = serde_json::to_value(&kind)?;

        sqlx::query(
            "INSERT INTO durable_journal (workflow_id, seq, kind, created_at)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(workflow_id)
        .bind(seq as i64)
        .bind(kind_val)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(pg_err)?;

        tx.commit().await.map_err(pg_err)?;
        Ok(Some(payload))
    }
}
