CREATE TABLE session_restart_reports (
    parent_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    child_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    interrupted_at INTEGER NOT NULL,
    accepted INTEGER NOT NULL DEFAULT 0 CHECK (accepted IN (0, 1)),
    PRIMARY KEY (parent_id, child_id)
) WITHOUT ROWID;
CREATE INDEX session_restart_child ON session_restart_reports (child_id);
