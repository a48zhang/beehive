CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    parent_id TEXT REFERENCES sessions(id),
    fork_at INTEGER CHECK (fork_at IS NULL OR (fork_at >= 0 AND parent_id IS NOT NULL)),
    created_at INTEGER NOT NULL,
    revision INTEGER NOT NULL CHECK (revision >= COALESCE(fork_at, 0)),
    config TEXT NOT NULL,
    metadata TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS events (
    id TEXT NOT NULL UNIQUE,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    sequence INTEGER NOT NULL CHECK (sequence > 0),
    timestamp INTEGER NOT NULL,
    kind TEXT NOT NULL,
    task_id TEXT,
    source TEXT,
    idempotency_key TEXT,
    wakeup_id TEXT,
    PRIMARY KEY (session_id, sequence),
    UNIQUE (source, idempotency_key)
) WITHOUT ROWID;

CREATE UNIQUE INDEX IF NOT EXISTS events_input_task
    ON events(task_id) WHERE source IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_task
    ON events(task_id, sequence) WHERE task_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS wakeups (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    trigger_sequence INTEGER NOT NULL,
    task_id TEXT,
    due_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL CHECK (state IN ('pending', 'running', 'done', 'cancelled')),
    lease_token TEXT,
    expires_at INTEGER,
    FOREIGN KEY (session_id, trigger_sequence) REFERENCES events(session_id, sequence),
    CHECK ((state = 'running') = (lease_token IS NOT NULL AND expires_at IS NOT NULL))
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS wakeups_pending ON wakeups(due_at, id)
    WHERE state = 'pending';
CREATE UNIQUE INDEX IF NOT EXISTS wakeups_one_running ON wakeups(session_id)
    WHERE state = 'running';
CREATE INDEX IF NOT EXISTS wakeups_task ON wakeups(task_id)
    WHERE task_id IS NOT NULL;
