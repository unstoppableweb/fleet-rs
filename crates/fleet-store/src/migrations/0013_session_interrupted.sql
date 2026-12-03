-- Schema v13: make interrupted-session listings keyset-pageable without
-- decoding each session's JSON.
--
-- The indexed timestamp mirrors `$.interrupted.at`; the partial index only
-- contains sessions that have an interruption record.
ALTER TABLE sessions ADD COLUMN interrupted_at INTEGER;
UPDATE sessions
   SET interrupted_at = json_extract(data, '$.interrupted.at');
CREATE INDEX sessions_interrupted ON sessions (id)
    WHERE interrupted_at IS NOT NULL;
CREATE INDEX sessions_interrupted_root ON sessions (root_id, id)
    WHERE interrupted_at IS NOT NULL;

-- An accepted continuation can outlive its interruption record. Keep its
-- identity until the turn ends, so a crash cannot continue it twice.
CREATE TABLE session_restart_turns (
    session_id BLOB PRIMARY KEY NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id BLOB NOT NULL
) WITHOUT ROWID;
