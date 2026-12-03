ALTER TABLE sessions ADD COLUMN acp_native_id TEXT GENERATED ALWAYS AS (
    CASE WHEN harness = 'acp' AND json_valid(data) THEN
        CASE WHEN json_type(data, '$.native.id') = 'text'
                   AND json_extract(data, '$.native.id') <> ''
             THEN json_extract(data, '$.native.id') END
    END
) VIRTUAL;

ALTER TABLE sessions ADD COLUMN acp_agent TEXT GENERATED ALWAYS AS (
    CASE WHEN acp_native_id IS NOT NULL AND json_type(data, '$.harness.agent') = 'text'
              AND json_extract(data, '$.harness.agent') <> ''
         THEN json_extract(data, '$.harness.agent') END
) VIRTUAL;

ALTER TABLE sessions ADD COLUMN acp_binding_store TEXT
    CHECK (acp_binding_store IN ('primary', 'routed', 'unresolved'));
ALTER TABLE sessions ADD COLUMN acp_binding_endpoint TEXT;

ALTER TABLE sessions ADD COLUMN acp_declared_store TEXT GENERATED ALWAYS AS (
    CASE WHEN acp_native_id IS NOT NULL THEN
        CASE
            WHEN json_type(data, '$.native.extra.acp_namespace') IS NOT NULL THEN
                CASE WHEN json_type(data, '$.native.extra.acp_namespace.agent') = 'text'
                           AND json_extract(data, '$.native.extra.acp_namespace.agent') = acp_agent
                           AND (json_extract(data, '$.native.extra.acp_namespace.store') = 'primary'
                             OR (acp_agent = 'antigravity'
                               AND json_extract(data, '$.native.extra.acp_namespace.store') = 'routed'))
                     THEN json_extract(data, '$.native.extra.acp_namespace.store') END
            WHEN acp_agent IS NOT NULL THEN
                CASE
                    WHEN acp_agent <> 'antigravity'
                         OR json_type(data, '$.endpoint') IS NULL
                         OR json_type(data, '$.endpoint') = 'null'
                    THEN 'primary'
                    WHEN json_type(data, '$.endpoint') = 'text'
                    THEN 'routed'
                END
        END
    END
) VIRTUAL;

ALTER TABLE sessions ADD COLUMN acp_namespace TEXT GENERATED ALWAYS AS (
    CASE WHEN acp_agent IS NOT NULL THEN
        CASE coalesce(acp_binding_store, acp_declared_store)
            WHEN 'primary' THEN json_array(acp_agent, 'primary')
            WHEN 'routed' THEN
                CASE WHEN acp_agent = 'antigravity' AND acp_binding_endpoint <> ''
                     THEN json_array(acp_agent, 'routed') END
        END
    END
) VIRTUAL;

ALTER TABLE sessions ADD COLUMN acp_generation BLOB
    CHECK (acp_generation IS NULL OR (typeof(acp_generation) = 'blob' AND length(acp_generation) = 16));

UPDATE sessions SET acp_generation = randomblob(16),
       acp_binding_endpoint = CASE WHEN json_type(data, '$.endpoint') = 'text'
                                   THEN json_extract(data, '$.endpoint') END
WHERE acp_native_id IS NOT NULL;

CREATE INDEX sessions_acp_identity ON sessions (acp_native_id, acp_namespace, id)
    WHERE acp_native_id IS NOT NULL;

CREATE TABLE acp_session_operations (
    namespace  TEXT NOT NULL,
    native_id  TEXT NOT NULL,
    session_id BLOB NOT NULL CHECK (length(session_id) = 16),
    generation BLOB NOT NULL CHECK (typeof(generation) = 'blob' AND length(generation) = 16),
    endpoint   TEXT,
    attempt_id BLOB NOT NULL UNIQUE CHECK (length(attempt_id) = 16),
    kind       TEXT NOT NULL CHECK (kind IN ('detach', 'close', 'restore', 'fork')),
    status     TEXT NOT NULL CHECK (status IN ('pending', 'failed')),
    failure    TEXT,
    settled    INTEGER,
    prior_attempt_id BLOB,
    reply_deadline INTEGER,
    PRIMARY KEY (namespace, native_id),
    CHECK (json_extract(namespace, '$[1]') IS NOT 'routed'
        OR (endpoint IS NOT NULL AND endpoint <> '')),
    CHECK (CASE WHEN status = 'pending' AND kind = 'close'
        THEN typeof(reply_deadline) = 'integer' AND reply_deadline >= 0
        ELSE reply_deadline IS NULL END),
    CHECK ((status = 'pending' AND prior_attempt_id IS NULL AND failure IS NULL AND settled IS NULL)
        OR (status = 'pending' AND prior_attempt_id IS NOT NULL AND length(prior_attempt_id) = 16
            AND prior_attempt_id <> attempt_id AND kind = 'close' AND failure IS NOT NULL
            AND settled IS NOT NULL AND settled = 1)
        OR (status = 'failed' AND prior_attempt_id IS NULL AND failure IS NOT NULL
            AND settled IS NOT NULL AND settled IN (0, 1)))
) WITHOUT ROWID;

CREATE UNIQUE INDEX acp_operation_prior_attempt ON acp_session_operations (prior_attempt_id)
    WHERE prior_attempt_id IS NOT NULL;

CREATE TRIGGER acp_operation_reserve_attempt_insert
BEFORE INSERT ON acp_session_operations
WHEN EXISTS (SELECT 1 FROM acp_session_operations
    WHERE attempt_id = NEW.prior_attempt_id OR prior_attempt_id = NEW.attempt_id)
BEGIN
    SELECT RAISE(ABORT, 'ACP operation attempt already reserved');
END;

CREATE TRIGGER acp_operation_reserve_attempt_update
BEFORE UPDATE OF attempt_id, prior_attempt_id ON acp_session_operations
WHEN EXISTS (SELECT 1 FROM acp_session_operations
    WHERE (attempt_id = NEW.prior_attempt_id OR prior_attempt_id = NEW.attempt_id)
      AND attempt_id <> OLD.attempt_id)
BEGIN
    SELECT RAISE(ABORT, 'ACP operation attempt already reserved');
END;
