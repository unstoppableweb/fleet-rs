CREATE INDEX broker_send_turn ON broker_delivery_owner_operations
    (session_id, person_turn) WHERE person_turn IS NOT NULL;
