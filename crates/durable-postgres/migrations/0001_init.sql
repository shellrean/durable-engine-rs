-- Durable Execution Engine schema for PostgreSQL

CREATE TABLE IF NOT EXISTS durable_workflows (
    id               TEXT PRIMARY KEY,
    workflow_type    TEXT NOT NULL,
    queue            TEXT NOT NULL DEFAULT 'default',
    input            JSONB NOT NULL,
    status           TEXT NOT NULL,
    output           JSONB,
    error            TEXT,
    wake_at          TIMESTAMPTZ,
    waiting_signal   TEXT,
    lease_owner      TEXT,
    lease_expires_at TIMESTAMPTZ,
    attempt          INTEGER NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_durable_workflows_pending
    ON durable_workflows (queue, updated_at, id)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_durable_workflows_timer
    ON durable_workflows (queue, wake_at, updated_at, id)
    WHERE status = 'suspended' AND wake_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_durable_workflows_lease
    ON durable_workflows (queue, lease_expires_at, updated_at, id)
    WHERE status = 'running' AND lease_expires_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_durable_workflows_waiting_signal
    ON durable_workflows (id, waiting_signal)
    WHERE status = 'suspended' AND waiting_signal IS NOT NULL;

CREATE TABLE IF NOT EXISTS durable_journal (
    workflow_id TEXT NOT NULL REFERENCES durable_workflows(id) ON DELETE CASCADE,
    seq         BIGINT NOT NULL,
    kind        JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (workflow_id, seq)
);

CREATE TABLE IF NOT EXISTS durable_signals (
    id          BIGSERIAL PRIMARY KEY,
    workflow_id TEXT NOT NULL REFERENCES durable_workflows(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,
    payload     JSONB NOT NULL,
    consumed    BOOLEAN NOT NULL DEFAULT FALSE,
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_durable_signals_unconsumed
    ON durable_signals (workflow_id, name, id)
    WHERE consumed = FALSE;
