ALTER TABLE session_history_pending RENAME TO session_history_pending_0024;

CREATE TABLE session_history_pending (
    session_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id BLOB,
    native_started INTEGER NOT NULL DEFAULT 0,
    process_exited INTEGER NOT NULL DEFAULT 0,
    write_failed INTEGER NOT NULL DEFAULT 0,
    transcript_complete INTEGER NOT NULL DEFAULT 0,
    native_harness TEXT,
    native_id TEXT,
    marker_open BLOB,
    process_pid INTEGER,
    process_start_time BLOB
);
CREATE UNIQUE INDEX pending_dispatch_turn ON session_history_pending (session_id, turn_id);
CREATE UNIQUE INDEX pending_turnless_marker ON session_history_pending (session_id) WHERE turn_id IS NULL;

INSERT INTO session_history_pending (session_id, turn_id)
SELECT session_id, turn_id FROM session_history_pending_0024;
DROP TABLE session_history_pending_0024;

CREATE TABLE session_dispatch_unconfirmed (
    session_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id BLOB NOT NULL,
    native_harness TEXT,
    native_id TEXT,
    PRIMARY KEY (session_id, turn_id)
);
