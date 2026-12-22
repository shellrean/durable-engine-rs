-- Hardening migration for durable-engine PostgreSQL backend:
-- 1. Add consecutive_failures tracking and unified runnable_at scheduling column.
-- 2. Enforce CHECK constraints on status, attempt, consecutive_failures, and journal seq.
-- 3. Replace 3-way OR partial indexes and redundant waiting_signal index with a single
--    index-ordered runnable_at partial index plus pagination and ON DELETE CASCADE indexes.

ALTER TABLE durable_workflows
    ADD COLUMN IF NOT EXISTS consecutive_failures INTEGER NOT NULL DEFAULT 0;

ALTER TABLE durable_workflows
    ADD COLUMN IF NOT EXISTS runnable_at TIMESTAMPTZ;

-- Backfill runnable_at for rows created before migration 0002.
UPDATE durable_workflows
SET runnable_at = CASE
    WHEN status = 'pending' THEN updated_at
    WHEN status = 'suspended' THEN wake_at
    WHEN status = 'running' THEN lease_expires_at
    ELSE NULL
END
WHERE runnable_at IS NULL
  AND status IN ('pending', 'suspended', 'running');

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_durable_workflows_status'
          AND conrelid = 'durable_workflows'::regclass
    ) THEN
        ALTER TABLE durable_workflows
            ADD CONSTRAINT chk_durable_workflows_status
            CHECK (status IN ('pending', 'running', 'suspended', 'completed', 'failed', 'cancelled'));
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_durable_workflows_attempt'
          AND conrelid = 'durable_workflows'::regclass
    ) THEN
        ALTER TABLE durable_workflows
            ADD CONSTRAINT chk_durable_workflows_attempt
            CHECK (attempt >= 0);
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_durable_workflows_consecutive_failures'
          AND conrelid = 'durable_workflows'::regclass
    ) THEN
        ALTER TABLE durable_workflows
            ADD CONSTRAINT chk_durable_workflows_consecutive_failures
            CHECK (consecutive_failures >= 0);
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'chk_durable_journal_seq'
          AND conrelid = 'durable_journal'::regclass
    ) THEN
        ALTER TABLE durable_journal
            ADD CONSTRAINT chk_durable_journal_seq
            CHECK (seq >= 0);
    END IF;
END $$;

-- Drop superseded 3-way OR indexes and redundant PK-prefixed waiting_signal index.
DROP INDEX IF EXISTS idx_durable_workflows_pending;
DROP INDEX IF EXISTS idx_durable_workflows_timer;
DROP INDEX IF EXISTS idx_durable_workflows_lease;
DROP INDEX IF EXISTS idx_durable_workflows_waiting_signal;

-- Single partial index supporting O(log N) index-ordered claiming with FOR UPDATE SKIP LOCKED.
CREATE INDEX IF NOT EXISTS idx_durable_workflows_runnable
    ON durable_workflows (queue, runnable_at, id)
    WHERE runnable_at IS NOT NULL;

-- Pagination & filtered listing indexes for list_workflows_page().
CREATE INDEX IF NOT EXISTS idx_durable_workflows_updated_at
    ON durable_workflows (updated_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_durable_workflows_status_updated
    ON durable_workflows (status, updated_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_durable_workflows_queue_updated
    ON durable_workflows (queue, updated_at DESC, id DESC);

-- Full workflow_id index so ON DELETE CASCADE on durable_workflows avoids sequential scans.
CREATE INDEX IF NOT EXISTS idx_durable_signals_workflow_id
    ON durable_signals (workflow_id);
