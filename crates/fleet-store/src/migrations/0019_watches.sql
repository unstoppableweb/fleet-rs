-- Schema v19: watches. A watcher session subscribes to session
-- trees; the daemon logs events per watch and delivers them in batches.
--
-- `watches.data` is the JSON `Watch`; `watcher`, `state`, `by_session` and
-- `members` (its current (watch, root) memberships) mirror it for admission
-- limits. `watch_events.seq` is never reused (AUTOINCREMENT), so it is the
-- `after_seq` cursor; `key` dedupes per watch. `n` counts the events an
-- `overflow` row stands for. A batch holds one watch's events; a failed
-- batch's `announced_by` is the latest notice that names its seq range, and
-- `announced_at` is set when that notice is delivered. `watch_trees`
-- holds the stored observation (JSON `WatchTree`) per watched root.
-- Everything goes with its watch; nothing references a session, so a
-- deleted watcher or root leaves the log readable until it is pruned.
CREATE TABLE watches (
    id         BLOB PRIMARY KEY NOT NULL,
    watcher    BLOB NOT NULL,
    state      TEXT NOT NULL,
    by_session INTEGER NOT NULL,
    members    INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    ended_at   INTEGER,
    -- When the watcher session was deleted or failed (`MarkWatcherGone`).
    watcher_gone_at INTEGER,
    -- Overflow not yet in an `overflow` row (the watch had its maximum).
    overflow_due INTEGER NOT NULL DEFAULT 0,
    -- Its retained `state` rows, kept by the triggers below: what an ended
    -- watch still holds of the membership caps (README D5).
    state_rows INTEGER NOT NULL DEFAULT 0,
    -- Its limited rows in `watch_keys` (not `state` keys), kept by the
    -- triggers below.
    keys INTEGER NOT NULL DEFAULT 0,
    -- The last `overflow` row number; never reset, so an overflow key is
    -- never used twice, also after prune.
    overflow_seq INTEGER NOT NULL DEFAULT 0,
    data       TEXT NOT NULL CHECK (json_valid(data))
) WITHOUT ROWID;
CREATE INDEX watches_watcher ON watches (watcher, state, id);
CREATE INDEX watches_state ON watches (state, id);

CREATE TABLE watch_batches (
    id           BLOB PRIMARY KEY NOT NULL,
    watch_id     BLOB NOT NULL REFERENCES watches(id) ON DELETE CASCADE,
    watcher      BLOB NOT NULL,
    attempt      INTEGER NOT NULL,
    state        TEXT NOT NULL,
    last         INTEGER NOT NULL,
    announced_by BLOB,
    turn         BLOB,
    error        TEXT,
    announced_at INTEGER,
    created_at   INTEGER NOT NULL,
    updated_at   INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX watch_batches_watcher ON watch_batches (watcher, state);
CREATE INDEX watch_batches_watch ON watch_batches (watch_id, state);
CREATE INDEX watch_batches_state ON watch_batches (state, updated_at);
CREATE INDEX watch_batches_announcer ON watch_batches (announced_by)
    WHERE announced_by IS NOT NULL;

CREATE TABLE watch_events (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    watch_id BLOB NOT NULL REFERENCES watches(id) ON DELETE CASCADE,
    at       INTEGER NOT NULL,
    kind     TEXT NOT NULL,
    root     BLOB,
    session  BLOB,
    key      TEXT NOT NULL,
    line     TEXT NOT NULL,
    n        INTEGER,
    batch_id BLOB REFERENCES watch_batches(id),
    UNIQUE (watch_id, key)
);
CREATE INDEX watch_events_watch ON watch_events (watch_id, seq);
CREATE INDEX watch_events_batch ON watch_events (batch_id) WHERE batch_id IS NOT NULL;
CREATE INDEX watch_events_open ON watch_events (watch_id) WHERE batch_id IS NULL;
CREATE INDEX watch_events_overflow ON watch_events (watch_id) WHERE kind = 'overflow';

CREATE TABLE watch_trees (
    watch_id BLOB NOT NULL REFERENCES watches(id) ON DELETE CASCADE,
    root     BLOB NOT NULL,
    data     TEXT NOT NULL CHECK (json_valid(data)),
    PRIMARY KEY (watch_id, root)
) WITHOUT ROWID;

-- Retained limited rows (every kind but `state`, `overflow` and `ended`),
-- kept by the triggers below so a tick reads its row limits by key.
-- `scope` is a watcher's id, x'00' for all rows, or x'01' for the rows of
-- watches that sessions created. A watch's events are deleted before the
-- watch row (trigger `watches_deleted`), so the delete trigger finds its
-- watcher.
CREATE TABLE watch_row_counts (
    scope BLOB PRIMARY KEY NOT NULL,
    n     INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TRIGGER watch_events_counted AFTER INSERT ON watch_events
WHEN NEW.kind NOT IN ('state', 'overflow', 'ended')
BEGIN
    INSERT INTO watch_row_counts (scope, n) VALUES (x'00', 1)
        ON CONFLICT(scope) DO UPDATE SET n = n + 1;
    INSERT INTO watch_row_counts (scope, n)
        SELECT watcher, 1 FROM watches WHERE id = NEW.watch_id
        ON CONFLICT(scope) DO UPDATE SET n = n + 1;
    INSERT INTO watch_row_counts (scope, n)
        SELECT x'01', 1 FROM watches WHERE id = NEW.watch_id AND by_session
        ON CONFLICT(scope) DO UPDATE SET n = n + 1;
END;
CREATE TRIGGER watch_events_uncounted AFTER DELETE ON watch_events
WHEN OLD.kind NOT IN ('state', 'overflow', 'ended')
BEGIN
    UPDATE watch_row_counts SET n = n - 1 WHERE scope = x'00';
    UPDATE watch_row_counts SET n = n - 1
        WHERE scope = (SELECT watcher FROM watches WHERE id = OLD.watch_id);
    UPDATE watch_row_counts SET n = n - 1
        WHERE scope = x'01' AND (SELECT by_session FROM watches WHERE id = OLD.watch_id);
    DELETE FROM watch_row_counts WHERE n = 0 AND scope IN
        (x'00', x'01', (SELECT watcher FROM watches WHERE id = OLD.watch_id));
END;
CREATE TRIGGER watch_events_state_counted AFTER INSERT ON watch_events
WHEN NEW.kind = 'state'
BEGIN
    UPDATE watches SET state_rows = state_rows + 1 WHERE id = NEW.watch_id;
END;
CREATE TRIGGER watch_events_state_uncounted AFTER DELETE ON watch_events
WHEN OLD.kind = 'state'
BEGIN
    UPDATE watches SET state_rows = state_rows - 1 WHERE id = OLD.watch_id;
END;

-- The dedupe keys of a watch's logged events, kept for the watch's whole
-- life (never trimmed), so a key is logged once per watch even when its
-- event is gone (README D3). A tick logs no new limited key past
-- `WatchRowLimits::keys_per_watch`; those events count as overflow.
-- `limited` marks the keys of limited events (every tick kind but `state`);
-- only those count toward the limit. Store-owned rows (`overflow`, `ended`)
-- have `store:` keys, which a tick cannot use, and no row here.
CREATE TABLE watch_keys (
    watch_id BLOB NOT NULL REFERENCES watches(id) ON DELETE CASCADE,
    key      TEXT NOT NULL,
    limited  INTEGER NOT NULL,
    UNIQUE (watch_id, key)
);
CREATE TRIGGER watch_keys_counted AFTER INSERT ON watch_keys
WHEN NEW.limited
BEGIN
    UPDATE watches SET keys = keys + 1 WHERE id = NEW.watch_id;
END;
CREATE TRIGGER watch_keys_uncounted AFTER DELETE ON watch_keys
WHEN OLD.limited
BEGIN
    UPDATE watches SET keys = keys - 1 WHERE id = OLD.watch_id;
END;

-- A watch's events go before its row, whatever deletes it, so the event
-- delete triggers above still find its watcher and creator.
CREATE TRIGGER watches_deleted BEFORE DELETE ON watches
BEGIN
    DELETE FROM watch_events WHERE watch_id = OLD.id;
END;
