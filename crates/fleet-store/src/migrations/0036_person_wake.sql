ALTER TABLE broker_delivery_owner_operations ADD COLUMN person_key BLOB;
ALTER TABLE broker_delivery_owner_operations ADD COLUMN person_request BLOB;
ALTER TABLE broker_delivery_owner_operations ADD COLUMN person_turn BLOB;
ALTER TABLE broker_delivery_owner_operations ADD COLUMN person_verdict TEXT;
ALTER TABLE broker_delivery_owner_operations ADD COLUMN person_ended_at INTEGER;

CREATE UNIQUE INDEX broker_person_wake_key
    ON broker_delivery_owner_operations(session_id, person_key) WHERE person_key IS NOT NULL;
CREATE INDEX broker_person_wake_expiry
    ON broker_delivery_owner_operations(person_ended_at) WHERE person_ended_at IS NOT NULL;

CREATE TRIGGER broker_person_wake_deleted AFTER DELETE ON sessions
BEGIN
    UPDATE broker_delivery_owner_operations
    SET person_key = NULL, person_request = NULL, person_turn = NULL,
        person_verdict = NULL, person_ended_at = NULL
    WHERE session_id = OLD.id AND person_key IS NOT NULL;
END;
