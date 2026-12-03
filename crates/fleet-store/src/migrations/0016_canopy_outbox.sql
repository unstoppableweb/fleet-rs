-- Schema v16: the Canopy telemetry-ingest outbox (Phase 10b).
--
-- One row is one ready ingest request body (one worktree's batch of at most
-- 100 turns' metadata, never content). `id` is a UUIDv7, so id order is
-- creation order. Rows are bound to the origin key and the Canopy account id
-- they were recorded under and are deleted once Canopy accepts them.
-- `rejections` counts consecutive server errors for the row and `not_before`
-- (Unix ms) is when it may be retried, so one failing row never blocks the
-- others.
CREATE TABLE canopy_outbox (
    id         BLOB PRIMARY KEY NOT NULL,
    origin     TEXT NOT NULL,
    account    TEXT NOT NULL,
    turns      INTEGER NOT NULL,
    rejections INTEGER NOT NULL DEFAULT 0,
    not_before INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    body       TEXT NOT NULL CHECK (json_valid(body))
) WITHOUT ROWID;
CREATE INDEX canopy_outbox_due ON canopy_outbox (origin, account, not_before, id);
