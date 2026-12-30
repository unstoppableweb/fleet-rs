CREATE TABLE extension_state (
    session BLOB NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    plugin TEXT NOT NULL REFERENCES plugins(name) ON DELETE CASCADE,
    version INTEGER NOT NULL DEFAULT 1,
    revision INTEGER NOT NULL CHECK (revision > 0),
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    data BLOB NOT NULL CHECK (length(data) <= 1048576),
    PRIMARY KEY (session, plugin)
) STRICT;
CREATE INDEX extension_state_plugin ON extension_state(plugin);
