CREATE TABLE broker_delivery_activation (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    import_id BLOB NOT NULL,
    activated INTEGER NOT NULL CHECK (activated IN (0, 1))
);

CREATE TABLE broker_delivery_inputs (
    operation BLOB PRIMARY KEY NOT NULL,
    parent_id BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    turn_id   BLOB NOT NULL,
    steer_id  BLOB NOT NULL,
    data      TEXT NOT NULL CHECK (json_valid(data)),
    UNIQUE (parent_id, turn_id, steer_id)
) WITHOUT ROWID;

CREATE TABLE broker_delivery_generations (
    parent_id BLOB NOT NULL,
    child_id  BLOB NOT NULL,
    generation INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'settled', 'delivery_unknown', 'repair_pending', 'quarantined')),
    unknown_reason TEXT CHECK (unknown_reason IN ('unproven', 'pruned')),
    legacy_frozen INTEGER NOT NULL DEFAULT 0 CHECK (legacy_frozen IN (0, 1)),
    data TEXT NOT NULL CHECK (json_valid(data)),
    operation BLOB UNIQUE,
    requested_report INTEGER NOT NULL DEFAULT 0 CHECK (requested_report IN (0, 1)),
    receipt_report INTEGER NOT NULL DEFAULT 0 CHECK (receipt_report IN (0, 1)),
    report INTEGER NOT NULL DEFAULT 0 CHECK (report IN (0, 1)),
    accepted_by BLOB REFERENCES broker_delivery_inputs(operation),
    CHECK (report = 0 OR state = 'settled'),
    CHECK ((state = 'delivery_unknown') = (unknown_reason IS NOT NULL)),
    CHECK (state != 'repair_pending' OR legacy_frozen = 1),
    CHECK (accepted_by IS NULL OR report = 1),
    PRIMARY KEY (parent_id, child_id, generation)
) WITHOUT ROWID;

CREATE UNIQUE INDEX broker_delivery_active ON broker_delivery_generations (parent_id, child_id)
    WHERE state = 'active';
CREATE INDEX broker_delivery_unread ON broker_delivery_generations (parent_id, child_id, generation)
    WHERE report = 1 AND accepted_by IS NULL;
CREATE INDEX broker_delivery_accepted ON broker_delivery_generations (accepted_by)
    WHERE accepted_by IS NOT NULL;
CREATE INDEX broker_delivery_generation_child ON broker_delivery_generations (child_id);

CREATE TABLE broker_delivery_legacy_proof (
    parent_id BLOB NOT NULL,
    child_id BLOB NOT NULL,
    generation INTEGER NOT NULL,
    result TEXT NOT NULL CHECK (json_valid(result)),
    PRIMARY KEY (parent_id, child_id, generation)
) WITHOUT ROWID;

CREATE INDEX broker_delivery_legacy_child ON broker_delivery_legacy_proof (child_id);

CREATE INDEX acp_operation_session ON acp_session_operations (session_id);

CREATE TRIGGER broker_delivery_session_deleted BEFORE DELETE ON sessions
BEGIN
    DELETE FROM broker_delivery_generations WHERE child_id = OLD.id;
    DELETE FROM broker_delivery_legacy_proof WHERE child_id = OLD.id;
    UPDATE broker_delivery_generations
    SET report = 0, accepted_by = NULL
    WHERE parent_id = OLD.id AND report = 1;
END;
