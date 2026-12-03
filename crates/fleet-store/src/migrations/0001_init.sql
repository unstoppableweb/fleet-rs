-- Schema v1. Ids are 16-byte UUIDv7 blobs (creation order == byte order, so
-- keyset paging by id walks entities oldest-first). Timestamps are INTEGER ms.
-- `data` columns hold the full serde JSON of the fleet-core entity; the other
-- columns are denormalized copies used for lookup and filtering.

CREATE TABLE projects (
    id         BLOB PRIMARY KEY,
    slug       TEXT NOT NULL UNIQUE,
    name       TEXT NOT NULL,
    data       TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE worktrees (
    id         BLOB PRIMARY KEY,
    project_id BLOB NOT NULL REFERENCES projects(id),
    slug       TEXT NOT NULL,
    state      TEXT NOT NULL,
    data       TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (project_id, slug)
);
-- Keyset paging of a project's worktrees in creation order.
CREATE INDEX worktrees_project_id ON worktrees (project_id, id);

-- No foreign keys: sessions outlive worktrees (archival) and the items hot
-- path must not pay a parent lookup per upsert.
CREATE TABLE sessions (
    id             BLOB PRIMARY KEY,
    parent_id      BLOB,
    root_id        BLOB NOT NULL,
    project_id     BLOB,
    worktree_id    BLOB,
    harness        TEXT NOT NULL,
    state          TEXT NOT NULL,
    data           TEXT NOT NULL,
    created_at     INTEGER NOT NULL,
    last_active_at INTEGER NOT NULL
);
CREATE INDEX sessions_project  ON sessions (project_id, id);
CREATE INDEX sessions_worktree ON sessions (worktree_id, id);
CREATE INDEX sessions_parent   ON sessions (parent_id, id);
CREATE INDEX sessions_root     ON sessions (root_id, id);
CREATE INDEX sessions_state    ON sessions (state, id);

CREATE TABLE turns (
    session_id BLOB NOT NULL,
    turn_id    BLOB NOT NULL,
    started_at INTEGER NOT NULL,
    ended_at   INTEGER,
    outcome    TEXT,
    PRIMARY KEY (session_id, turn_id)
) WITHOUT ROWID;

-- `seq` is the insertion order within a session; updates keep it, so the
-- transcript order is the order of first appearance.
CREATE TABLE items (
    session_id BLOB NOT NULL,
    item_id    BLOB NOT NULL,
    seq        INTEGER NOT NULL,
    turn_id    BLOB,
    data       BLOB NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (session_id, item_id)
) WITHOUT ROWID;
CREATE UNIQUE INDEX items_session_seq ON items (session_id, seq);

CREATE TABLE delegations (
    child_id   BLOB PRIMARY KEY,
    parent_id  BLOB NOT NULL,
    root_id    BLOB NOT NULL,
    status     TEXT NOT NULL,
    data       TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX delegations_parent ON delegations (parent_id, child_id);

-- Ledger of accepted work.
CREATE TABLE operations (
    id              BLOB PRIMARY KEY,
    kind            TEXT NOT NULL,
    idempotency_key TEXT UNIQUE,
    state           TEXT NOT NULL,
    data            TEXT NOT NULL,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
);

CREATE TABLE endpoint_profiles (
    id   BLOB PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    data TEXT NOT NULL
);

CREATE TABLE kv (
    key   TEXT PRIMARY KEY,
    value BLOB NOT NULL
);
