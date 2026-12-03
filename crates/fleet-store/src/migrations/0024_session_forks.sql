CREATE TABLE session_forks (
    child BLOB PRIMARY KEY NOT NULL,
    source BLOB NOT NULL,
    source_data TEXT NOT NULL,
    native TEXT,
    committed INTEGER NOT NULL DEFAULT 0,
    reap_confirmed INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

CREATE TABLE session_history_pending (
    session_id BLOB PRIMARY KEY NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id BLOB
) WITHOUT ROWID;
