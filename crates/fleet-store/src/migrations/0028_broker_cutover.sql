ALTER TABLE broker_delivery_activation ADD COLUMN cutover INTEGER NOT NULL DEFAULT 0
    CHECK (cutover IN (0, 1) AND (cutover = 0 OR activated = 1));

ALTER TABLE broker_delivery_generations ADD COLUMN projected INTEGER NOT NULL DEFAULT 0
    CHECK (projected IN (0, 1));

CREATE INDEX broker_delivery_unprojected ON broker_delivery_generations (parent_id, child_id, generation)
    WHERE state = 'settled' AND operation IS NOT NULL AND projected = 0;

CREATE INDEX broker_delivery_inspection_reports ON broker_delivery_generations (parent_id, child_id, generation)
    WHERE report = 1;

CREATE TABLE broker_delivery_cutover_dispositions (
    child_id BLOB NOT NULL,
    parent_id BLOB NOT NULL,
    generation INTEGER NOT NULL,
    disposition TEXT NOT NULL CHECK (disposition IN ('delivery_unknown', 'requires_new_request', 'storage_error')),
    PRIMARY KEY (child_id, parent_id, generation)
) WITHOUT ROWID;

CREATE INDEX broker_delivery_disposition_parent
    ON broker_delivery_cutover_dispositions (parent_id, child_id, generation);

CREATE TABLE broker_delivery_steers (
    operation BLOB PRIMARY KEY NOT NULL,
    parent_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    parent_generation INTEGER,
    owner_key TEXT NOT NULL,
    life_id INTEGER NOT NULL,
    turn_id BLOB NOT NULL,
    turn_revision INTEGER NOT NULL,
    steer_id BLOB NOT NULL UNIQUE,
    method TEXT NOT NULL CHECK (method IN ('native_wait', 'codex_transport')),
    phase TEXT NOT NULL CHECK (phase IN ('reserved', 'submitted', 'unresolved', 'released', 'accepted'))
) WITHOUT ROWID;

CREATE INDEX broker_delivery_steer_parent ON broker_delivery_steers (parent_id);
CREATE INDEX broker_delivery_steer_pending ON broker_delivery_steers (operation)
    WHERE phase IN ('reserved', 'submitted');

CREATE TABLE broker_delivery_steer_reports (
    parent_id BLOB NOT NULL,
    child_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    generation INTEGER NOT NULL,
    operation BLOB NOT NULL REFERENCES broker_delivery_steers(operation) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    PRIMARY KEY (parent_id, child_id, generation),
    UNIQUE (operation, position)
) WITHOUT ROWID;

CREATE INDEX broker_delivery_steer_child ON broker_delivery_steer_reports (child_id);

CREATE TRIGGER broker_delivery_cutover_session_deleted BEFORE DELETE ON sessions
BEGIN
    UPDATE broker_delivery_steers SET phase = 'unresolved'
        WHERE phase IN ('reserved', 'submitted') AND operation IN (
            SELECT operation FROM broker_delivery_steer_reports WHERE child_id = OLD.id
        );
    DELETE FROM broker_delivery_cutover_dispositions WHERE child_id = OLD.id OR parent_id = OLD.id;
END;

CREATE TABLE broker_delivery_owner_operations (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    operation_id BLOB UNIQUE,
    session_id BLOB NOT NULL,
    session_incarnation INTEGER,
    reservation_id BLOB,
    fork_reservation_id BLOB UNIQUE REFERENCES session_forks(child) ON DELETE CASCADE,
    parent_id BLOB,
    parent_incarnation INTEGER,
    root_id BLOB,
    root_incarnation INTEGER,
    generation INTEGER,
    kind TEXT NOT NULL,
    request_fingerprint BLOB,
    outcome TEXT,
    launch_listing TEXT,
    followup_target BLOB,
    pending_effects INTEGER NOT NULL DEFAULT 0,
    CHECK ((kind = 'incarnation') = (operation_id IS NULL)),
    CHECK (kind = 'incarnation' OR session_incarnation > 0),
    CHECK ((kind = 'held_followup') = (followup_target IS NOT NULL)),
    CHECK ((kind = 'provisional_fork_life') = (fork_reservation_id IS NOT NULL)),
    CHECK (fork_reservation_id IS NULL OR fork_reservation_id = session_id),
    CHECK (kind <> 'launch_grant' OR (
        parent_id IS NOT NULL AND parent_incarnation IS NOT NULL
        AND root_id IS NOT NULL AND root_incarnation IS NOT NULL AND generation IS NOT NULL
    ))
);

CREATE INDEX broker_delivery_owner_operation_session
    ON broker_delivery_owner_operations (session_id, session_incarnation);
CREATE INDEX broker_delivery_owner_operation_reservation
    ON broker_delivery_owner_operations (reservation_id) WHERE reservation_id IS NOT NULL;
CREATE INDEX broker_delivery_pending_grants_parent
    ON broker_delivery_owner_operations (parent_id, parent_incarnation)
    WHERE kind = 'launch_grant' AND outcome = 'pending';
CREATE INDEX broker_delivery_terminal_launches_parent
    ON broker_delivery_owner_operations (parent_id, session_id)
    WHERE kind = 'launch_grant'
      AND outcome IN ('launch_cancelled_before_session', 'launch_failed_before_session');
CREATE INDEX broker_delivery_terminal_launches_root
    ON broker_delivery_owner_operations (root_id)
    WHERE kind = 'launch_grant'
      AND outcome IN ('launch_cancelled_before_session', 'launch_failed_before_session');
CREATE INDEX broker_delivery_pending_followups
    ON broker_delivery_owner_operations (sequence)
    WHERE kind = 'held_followup' AND outcome = 'held';
CREATE INDEX broker_delivery_pending_followups_target
    ON broker_delivery_owner_operations (followup_target)
    WHERE kind = 'held_followup' AND outcome = 'held';

CREATE TABLE broker_delivery_turn_owners (
    session_id BLOB PRIMARY KEY NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    session_incarnation INTEGER NOT NULL UNIQUE CHECK (session_incarnation > 0),
    parent_id BLOB,
    parent_incarnation INTEGER,
    root_id BLOB,
    root_incarnation INTEGER,
    generation INTEGER,
    legacy_harness_session TEXT,
    reservation_id BLOB,
    revision INTEGER NOT NULL DEFAULT 0 CHECK (typeof(revision) = 'integer' AND revision >= 0),
    life_id INTEGER,
    turn_life_id INTEGER,
    turn_id BLOB,
    turn_revision INTEGER,
    dispatch_attempt INTEGER,
    provider_fence_id BLOB,
    wait_id BLOB,
    phase TEXT NOT NULL DEFAULT 'idle' CHECK (phase IN (
        'idle', 'reserved', 'input_committed', 'submitting', 'running',
        'waiting', 'wait_expiring', 'wait_closed', 'unresolved', 'recovery_only'
    )),
    reopening INTEGER NOT NULL DEFAULT 0 CHECK (reopening IN (0, 1)),
    slot_held INTEGER NOT NULL DEFAULT 0 CHECK (slot_held IN (0, 1)),
    CHECK ((parent_id IS NULL) = (generation IS NULL)),
    CHECK (reservation_id IS NULL OR generation IS NOT NULL),
    CHECK (slot_held = 0 OR (generation IS NOT NULL AND root_id IS NOT NULL)),
    CHECK (phase <> 'recovery_only' OR generation IS NULL OR legacy_harness_session IS NOT NULL),
    CHECK ((turn_id IS NULL) = (turn_life_id IS NULL)),
    CHECK ((turn_id IS NULL) = (turn_revision IS NULL)),
    CHECK (phase NOT IN ('wait_expiring', 'wait_closed') OR (
        generation IS NOT NULL AND wait_id IS NOT NULL AND turn_id IS NOT NULL
        AND slot_held = 0 AND reopening = 0 AND provider_fence_id IS NULL AND dispatch_attempt IS NULL
    ))
) WITHOUT ROWID;

CREATE VIEW broker_delivery_terminal_launches AS
SELECT receipt.session_id AS child_id, receipt.parent_id, receipt.root_id,
       receipt.launch_listing AS data
FROM broker_delivery_owner_operations AS receipt
JOIN broker_delivery_turn_owners AS parent ON parent.session_id = receipt.parent_id
    AND parent.session_incarnation = receipt.parent_incarnation
JOIN broker_delivery_turn_owners AS root ON root.session_id = receipt.root_id
    AND root.session_incarnation = receipt.root_incarnation
WHERE receipt.kind = 'launch_grant'
  AND receipt.outcome IN ('launch_cancelled_before_session', 'launch_failed_before_session');

INSERT INTO broker_delivery_owner_operations (session_id, kind)
SELECT id, 'incarnation' FROM sessions ORDER BY id;

INSERT INTO broker_delivery_turn_owners (session_id, session_incarnation, phase)
SELECT sessions.id, journal.sequence,
       CASE WHEN sessions.state IN ('starting', 'running', 'awaiting_approval')
                 OR EXISTS (SELECT 1 FROM turns WHERE session_id = sessions.id AND ended_at IS NULL)
                 OR EXISTS (
                     SELECT 1 FROM session_history_pending AS checkpoint
                     WHERE checkpoint.session_id = sessions.id AND checkpoint.process_exited = 0
                       AND (checkpoint.turn_id IS NOT NULL OR checkpoint.marker_open IS NOT NULL
                            OR checkpoint.process_pid IS NOT NULL)
                 )
            THEN 'recovery_only' ELSE 'idle' END
FROM sessions JOIN broker_delivery_owner_operations AS journal
    ON journal.session_id = sessions.id AND journal.kind = 'incarnation';

WITH legacy_active AS (
    SELECT child_id, parent_id, generation, NULL AS root_id
    FROM broker_delivery_generations WHERE state = 'active'
    UNION ALL
    SELECT child_id, parent_id, json_extract(data, '$.generation'), root_id
    FROM delegations WHERE status = 'running' AND NOT EXISTS (
        SELECT 1 FROM broker_delivery_generations AS delivery
        WHERE delivery.child_id = delegations.child_id AND delivery.state = 'active'
    )
), unique_active AS (
    SELECT child_id, parent_id, generation, root_id
    FROM legacy_active GROUP BY child_id HAVING COUNT(*) = 1
), legacy_refs AS (
    SELECT active.*, child.harness, child.root_id AS session_root,
           CASE WHEN json_valid(child.data) THEN child.data ELSE '{}' END AS session_data
    FROM unique_active AS active JOIN sessions AS child ON child.id = active.child_id
), legacy_ids AS (
    SELECT refs.*, CASE WHEN json_type(session_data, '$.endpoint') = 'text'
                             AND length(json_extract(session_data, '$.endpoint')) = 29
                             AND substr(json_extract(session_data, '$.endpoint'), 1, 3) = 'ep_'
                             AND lower(substr(json_extract(session_data, '$.endpoint'), 4))
                                 NOT GLOB '*[^0-9a-v]*'
                             AND lower(substr(json_extract(session_data, '$.endpoint'), -1)) GLOB '[048cgkos]'
                        THEN json_extract(session_data, '$.endpoint') END AS endpoint_id
    FROM legacy_refs AS refs
)
UPDATE broker_delivery_turn_owners AS owner
SET legacy_harness_session = json_object(
        'harness', active.harness,
        'agent', CASE WHEN json_type(active.session_data, '$.harness.agent') = 'text'
                      THEN NULLIF(json_extract(active.session_data, '$.harness.agent'), '') END,
        'endpoint', active.endpoint_id,
        'native_id', CASE WHEN (active.endpoint_id IS NOT NULL
                                   OR COALESCE(json_type(active.session_data, '$.endpoint'), 'null') = 'null')
                               AND json_type(active.session_data, '$.native.id') = 'text'
                          THEN NULLIF(json_extract(active.session_data, '$.native.id'), '') END
    ),
    parent_id = CASE WHEN owner.phase = 'recovery_only' THEN active.parent_id END,
    parent_incarnation = CASE WHEN owner.phase = 'recovery_only' THEN parent_owner.session_incarnation END,
    root_id = CASE WHEN owner.phase = 'recovery_only' THEN COALESCE(active.root_id, active.session_root) END,
    root_incarnation = CASE WHEN owner.phase = 'recovery_only' THEN root_owner.session_incarnation END,
    generation = CASE WHEN owner.phase = 'recovery_only' THEN active.generation END,
    slot_held = (owner.phase = 'recovery_only')
FROM legacy_ids AS active
LEFT JOIN broker_delivery_turn_owners AS parent_owner ON parent_owner.session_id = active.parent_id
LEFT JOIN broker_delivery_turn_owners AS root_owner
    ON root_owner.session_id = COALESCE(active.root_id, active.session_root)
WHERE owner.session_id = active.child_id;

CREATE TRIGGER broker_delivery_immutable_legacy_harness_session
BEFORE UPDATE OF legacy_harness_session ON broker_delivery_turn_owners
WHEN NEW.legacy_harness_session IS NOT OLD.legacy_harness_session
BEGIN
    SELECT RAISE(ABORT, 'legacy harness session is immutable');
END;

CREATE TRIGGER broker_delivery_guard_fork_publication BEFORE INSERT ON sessions
WHEN EXISTS (SELECT 1 FROM broker_delivery_owner_operations
             WHERE fork_reservation_id = NEW.id AND outcome = 'pending')
BEGIN
    SELECT RAISE(ABORT, 'fork life requires publication');
END;

CREATE TRIGGER broker_delivery_seed_turn_owner AFTER INSERT ON sessions
WHEN NOT EXISTS (SELECT 1 FROM broker_delivery_owner_operations
                 WHERE session_id = NEW.id AND kind = 'launch_grant' AND outcome = 'materializing')
  AND NOT EXISTS (SELECT 1 FROM broker_delivery_owner_operations
                  WHERE fork_reservation_id = NEW.id AND outcome = 'publishing')
BEGIN
    INSERT INTO broker_delivery_owner_operations (session_id, kind) VALUES (NEW.id, 'incarnation');
    INSERT INTO broker_delivery_turn_owners (session_id, session_incarnation)
    VALUES (NEW.id, last_insert_rowid());
END;
