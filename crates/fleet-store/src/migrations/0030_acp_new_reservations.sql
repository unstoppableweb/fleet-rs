CREATE TABLE acp_new_reservations (
    session_id BLOB PRIMARY KEY NOT NULL CHECK (typeof(session_id) = 'blob' AND length(session_id) = 16),
    attempt_id BLOB NOT NULL UNIQUE CHECK (typeof(attempt_id) = 'blob' AND length(attempt_id) = 16),
    agent TEXT NOT NULL CHECK (length(agent) > 0),
    store TEXT NOT NULL CHECK (store = 'primary' OR (store = 'routed' AND agent = 'antigravity' AND endpoint IS NOT NULL)),
    endpoint TEXT,
    row_generation BLOB CHECK (row_generation IS NULL OR length(row_generation) = 16),
    native_id TEXT CHECK (native_id IS NULL OR (length(native_id) > 0 AND row_generation IS NOT NULL))
) WITHOUT ROWID;

CREATE UNIQUE INDEX acp_new_target ON acp_new_reservations (agent, store, native_id)
    WHERE native_id IS NOT NULL;

CREATE TABLE acp_abandoned_news (
    attempt_id BLOB PRIMARY KEY NOT NULL,
    session_id BLOB NOT NULL,
    agent TEXT NOT NULL,
    store TEXT NOT NULL,
    endpoint TEXT,
    native_id TEXT
) WITHOUT ROWID;

CREATE INDEX acp_abandoned_new_target ON acp_abandoned_news (agent, store, native_id)
    WHERE native_id IS NOT NULL;

ALTER TABLE sessions ADD COLUMN reopen_generation BLOB;
UPDATE sessions SET reopen_generation = randomblob(16);

CREATE TRIGGER session_reopen_generation_change
    AFTER UPDATE OF data, acp_generation, acp_binding_store, acp_binding_endpoint ON sessions
    WHEN OLD.data IS NOT NEW.data OR OLD.acp_generation IS NOT NEW.acp_generation
        OR OLD.acp_binding_store IS NOT NEW.acp_binding_store
        OR OLD.acp_binding_endpoint IS NOT NEW.acp_binding_endpoint BEGIN
    UPDATE sessions SET reopen_generation = randomblob(16) WHERE id = NEW.id;
END;

CREATE TABLE acp_archived_bindings (
    agent TEXT NOT NULL,
    store TEXT NOT NULL,
    native_id TEXT NOT NULL,
    session_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    left_at TEXT NOT NULL,
    endpoint TEXT,
    generation BLOB NOT NULL CHECK (length(generation) = 16),
    PRIMARY KEY (agent, store, native_id)
) WITHOUT ROWID;

CREATE INDEX acp_archived_by_session ON acp_archived_bindings (session_id);

ALTER TABLE session_forks ADD COLUMN acp_fork_source TEXT;
ALTER TABLE session_forks ADD COLUMN acp_fork_attempt BLOB;
ALTER TABLE session_forks ADD COLUMN acp_late_cleanup INTEGER NOT NULL DEFAULT 0 CHECK (acp_late_cleanup IN (0, 1));
ALTER TABLE session_forks ADD COLUMN acp_discard_dispatch BLOB CHECK (length(acp_discard_dispatch) = 16);
ALTER TABLE session_forks ADD COLUMN acp_discard_failure TEXT;
ALTER TABLE session_forks ADD COLUMN acp_discard_tries INTEGER NOT NULL DEFAULT 0;
ALTER TABLE session_forks ADD COLUMN acp_discard_retry_at INTEGER NOT NULL DEFAULT 0;

CREATE UNIQUE INDEX acp_fork_attempt_receipts ON session_forks (acp_fork_attempt)
    WHERE acp_fork_source IS NOT NULL;

CREATE INDEX acp_active_fork_discards ON session_forks (child)
    WHERE acp_fork_source IS NOT NULL AND acp_fork_attempt IS NOT NULL AND acp_discard_failure IS NULL;

CREATE UNIQUE INDEX acp_checked_fork_targets ON session_forks (
    json_extract(acp_fork_source, '$[0]'),
    json_extract(acp_fork_source, '$[1]'),
    json_extract(native, '$.id')
) WHERE acp_fork_source IS NOT NULL;
