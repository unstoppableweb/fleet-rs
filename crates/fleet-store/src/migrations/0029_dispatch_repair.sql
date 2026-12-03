ALTER TABLE session_history_pending ADD COLUMN repair_generation BLOB;
ALTER TABLE session_history_pending ADD COLUMN repair_disposition INTEGER NOT NULL DEFAULT 0 CHECK (repair_disposition IN (0, 1, 2));
ALTER TABLE session_history_pending ADD COLUMN promotion BLOB;
ALTER TABLE session_history_pending ADD COLUMN native_closed INTEGER NOT NULL DEFAULT 0;

UPDATE session_history_pending SET repair_generation = randomblob(16);

CREATE TRIGGER dispatch_checkpoint_initial_revision AFTER INSERT ON session_history_pending
WHEN NEW.repair_generation IS NULL
BEGIN
    UPDATE session_history_pending SET repair_generation = randomblob(16),
        promotion = coalesce(NEW.promotion, CASE WHEN NEW.turn_id IS NOT NULL THEN randomblob(16) END)
    WHERE rowid = NEW.rowid;
END;

CREATE TRIGGER dispatch_checkpoint_repair_revision AFTER UPDATE OF
    native_started, process_exited, native_closed, write_failed, transcript_complete,
    marker_open, process_pid, process_start_time, repair_disposition, native_harness, native_id ON session_history_pending
WHEN NEW.native_started <> OLD.native_started OR NEW.process_exited <> OLD.process_exited
    OR NEW.native_closed <> OLD.native_closed OR NEW.write_failed <> OLD.write_failed
    OR NEW.transcript_complete <> OLD.transcript_complete
    OR NEW.marker_open IS NOT OLD.marker_open OR NEW.process_pid IS NOT OLD.process_pid
    OR NEW.process_start_time IS NOT OLD.process_start_time
    OR NEW.repair_disposition <> OLD.repair_disposition
    OR NEW.native_harness IS NOT OLD.native_harness OR NEW.native_id IS NOT OLD.native_id
BEGIN
    UPDATE session_history_pending SET repair_generation = randomblob(16)
    WHERE rowid = NEW.rowid;
END;

CREATE TRIGGER dispatch_checkpoint_lifecycle_revision AFTER UPDATE OF state, data ON sessions
WHEN (OLD.state IN ('parked', 'failed', 'stopped')) <> (NEW.state IN ('parked', 'failed', 'stopped'))
BEGIN
    UPDATE session_history_pending SET repair_generation = randomblob(16), repair_disposition = 0
    WHERE session_id = NEW.id AND turn_id IS NOT NULL;
END;

CREATE TABLE session_dispatch_failure (
    session_id BLOB PRIMARY KEY REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id BLOB NOT NULL,
    transition BLOB NOT NULL
) WITHOUT ROWID;

CREATE TABLE session_dispatch_interruption (
    session_id BLOB PRIMARY KEY,
    turn_id BLOB NOT NULL,
    FOREIGN KEY (session_id, turn_id) REFERENCES session_history_pending(session_id, turn_id) ON DELETE CASCADE
) WITHOUT ROWID;

CREATE TRIGGER session_dispatch_interruption_superseded AFTER UPDATE OF data ON sessions
WHEN json_extract(OLD.data, '$.interrupted.mid_turn') = 1
    AND (json_extract(OLD.data, '$.interrupted.at') IS NOT json_extract(NEW.data, '$.interrupted.at')
        OR json_extract(OLD.data, '$.interrupted.cause') IS NOT json_extract(NEW.data, '$.interrupted.cause')
        OR json_extract(NEW.data, '$.interrupted.mid_turn') IS NOT 1)
BEGIN
    DELETE FROM session_dispatch_interruption WHERE session_id = NEW.id;
END;

CREATE TRIGGER session_dispatch_failure_superseded AFTER UPDATE OF state, data ON sessions
WHEN OLD.state <> NEW.state OR json_extract(OLD.data, '$.state') IS NOT json_extract(NEW.data, '$.state')
BEGIN
    DELETE FROM session_dispatch_failure WHERE session_id = NEW.id;
END;

CREATE TABLE session_dispatch_repairs (
    sequence INTEGER PRIMARY KEY,
    session_id BLOB NOT NULL,
    turn_id BLOB NOT NULL,
    generation BLOB NOT NULL,
    attempt BLOB NOT NULL UNIQUE,
    local_uid INTEGER NOT NULL,
    repaired_ms INTEGER NOT NULL,
    prior_state TEXT NOT NULL,
    prior_native_started INTEGER NOT NULL,
    prior_write_failed INTEGER NOT NULL,
    prior_transcript_complete INTEGER NOT NULL,
    parked INTEGER NOT NULL,
    UNIQUE (session_id, turn_id)
);
CREATE INDEX session_dispatch_repairs_by_session ON session_dispatch_repairs(session_id, sequence DESC);

CREATE TABLE session_dispatch_repair_fences (
    session_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id BLOB NOT NULL,
    generation BLOB NOT NULL,
    PRIMARY KEY (session_id, turn_id)
) WITHOUT ROWID;

DROP INDEX scheduled_sends_final;
CREATE INDEX scheduled_sends_final ON scheduled_sends(updated_at)
    WHERE state IN ('sent', 'failed', 'outcome_unknown', 'cancelled')
       OR (state = 'sending' AND json_extract(data, '$.error.code') = 'accepted_turn_pending');

ALTER TABLE turns ADD COLUMN acceptance_only INTEGER NOT NULL DEFAULT 0 CHECK (acceptance_only IN (0, 1));
