CREATE TABLE camille_executions (
    id TEXT COLLATE "C" PRIMARY KEY,
    workflow_name TEXT NOT NULL,
    queue TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    status TEXT NOT NULL,
    version BIGINT NOT NULL,
    lease_owner TEXT NOT NULL,
    lease_token BIGINT NOT NULL,
    lease_expires_at TIMESTAMPTZ,
    wakeup_at TIMESTAMPTZ,
    waiting_signal TEXT NOT NULL,
    attempt BIGINT NOT NULL,
    max_attempts BIGINT NOT NULL,
    cancel_requested BOOLEAN NOT NULL,
    last_commit_id TEXT NOT NULL,
    input BYTEA,
    output BYTEA,
    error TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX camille_executions_ready_idx
    ON camille_executions (queue, created_at, id)
    WHERE status IN ('pending', 'waiting');

CREATE INDEX camille_executions_running_idx
    ON camille_executions (queue, created_at, id)
    WHERE status = 'running';

CREATE INDEX camille_executions_created_idx
    ON camille_executions (created_at, id);

CREATE INDEX camille_executions_queue_created_idx
    ON camille_executions (queue, created_at, id);

CREATE INDEX camille_executions_status_created_idx
    ON camille_executions (status, created_at, id);

CREATE TABLE camille_journal_events (
    execution_id TEXT COLLATE "C" NOT NULL REFERENCES camille_executions (id) ON DELETE CASCADE,
    seq BIGINT NOT NULL,
    type TEXT NOT NULL,
    step_key TEXT NOT NULL,
    attempt BIGINT NOT NULL,
    payload BYTEA,
    error TEXT NOT NULL,
    wakeup_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (execution_id, seq)
);

CREATE TABLE camille_signals (
    execution_id TEXT COLLATE "C" NOT NULL REFERENCES camille_executions (id) ON DELETE CASCADE,
    id TEXT COLLATE "C" NOT NULL,
    seq BIGINT GENERATED ALWAYS AS IDENTITY,
    name TEXT NOT NULL,
    payload BYTEA,
    consumed_seq BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (execution_id, id)
);

CREATE INDEX camille_signals_unconsumed_idx
    ON camille_signals (execution_id, seq)
    WHERE consumed_seq = 0;
