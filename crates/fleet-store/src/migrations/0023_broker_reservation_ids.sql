ALTER TABLE broker_delivery_generations ADD COLUMN reservation_id BLOB
    CHECK (reservation_id IS NULL OR (typeof(reservation_id) = 'blob' AND length(reservation_id) = 16));

CREATE TABLE broker_delivery_consumed_reservations (
    id BLOB PRIMARY KEY CHECK (typeof(id) = 'blob' AND length(id) = 16)
) WITHOUT ROWID;
