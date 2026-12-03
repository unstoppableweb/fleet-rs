-- Schema v14: messages the daemon sends to a session at a due time.
--
-- `data` is the JSON `ScheduledSend`; `state`, `due_at` and `updated_at`
-- mirror it so the open records load and listings page without decoding.
-- A session's scheduled sends go with it.
CREATE TABLE scheduled_sends (
    id         BLOB PRIMARY KEY NOT NULL,
    session_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    state      TEXT NOT NULL,
    due_at     INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    data       TEXT NOT NULL CHECK (json_valid(data))
) WITHOUT ROWID;
CREATE INDEX scheduled_sends_due ON scheduled_sends (due_at, id);
CREATE INDEX scheduled_sends_session ON scheduled_sends (session_id, due_at, id);
CREATE INDEX scheduled_sends_open ON scheduled_sends (due_at, id)
    WHERE state IN ('pending', 'sending');
