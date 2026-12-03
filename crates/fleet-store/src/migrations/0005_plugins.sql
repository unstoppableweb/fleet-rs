-- Schema v5: the plugin catalog and plugin selections (ARCHITECTURE section 10).
--
-- `plugins` is the daemon's catalog of ingested plugins, keyed by manifest
-- name; `data` is the JSON `PluginEntry` (source, content id, inventory).
-- `plugin_selections` holds which plugins (and which of their skills) a
-- session, or a project as the default for its new sessions, has switched
-- on; `data` is the JSON `SelectionRecord`. `scope` is 'session' or
-- 'project', `scope_id` the 16-byte id. No foreign keys: a session's rows
-- are deleted with the session by the writer, and a stale selection of a
-- vanished entity is harmless.

CREATE TABLE plugins (
    name     TEXT PRIMARY KEY,
    data     TEXT NOT NULL,
    added_at INTEGER NOT NULL
);

CREATE TABLE plugin_selections (
    scope      TEXT NOT NULL,
    scope_id   BLOB NOT NULL,
    data       TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (scope, scope_id)
) WITHOUT ROWID;
