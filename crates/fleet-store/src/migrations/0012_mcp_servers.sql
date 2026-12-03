-- Schema v12: the daemon's managed MCP server catalog.
--
-- `data` is the JSON MCP server config only. Revision and timestamps stay in
-- columns so status can be derived on read and writes can use revision CAS.

CREATE TABLE mcp_servers (
    name       TEXT PRIMARY KEY,
    data       TEXT NOT NULL CHECK (json_valid(data)),
    revision   INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
) WITHOUT ROWID;
