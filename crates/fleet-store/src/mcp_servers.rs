//! Read helpers for the managed MCP server catalog.

use fleet_core::Timestamp;
use fleet_core::mcp_servers::{McpServerConfig, McpServerEntry, McpServerName};
use rusqlite::types::Value;
use rusqlite::{Connection, Row};

use crate::error::{Result, StoreError};
use crate::repo::{fixed_json_col, query_opt, query_rows};

/// Fetches a catalog entry by its validated name.
pub fn get(conn: &Connection, name: &McpServerName) -> Result<Option<McpServerEntry>> {
    query_opt(
        conn,
        "SELECT name, data, revision, created_at, updated_at \
         FROM mcp_servers WHERE name = ?1",
        vec![Value::Text(name.as_str().to_owned())],
        entry_from_row,
    )
}

/// Every catalog entry, ordered by name.
pub fn list(conn: &Connection) -> Result<Vec<McpServerEntry>> {
    query_rows(
        conn,
        "SELECT name, data, revision, created_at, updated_at \
         FROM mcp_servers ORDER BY name",
        Vec::new(),
        entry_from_row,
    )
}

fn entry_from_row(row: &Row<'_>) -> Result<McpServerEntry> {
    let name: String = row.get(0)?;
    let config: McpServerConfig = fixed_json_col(row, 1, "cannot read the MCP server (internal)")?;
    if config.name.as_str() != name {
        return Err(StoreError::Corrupt(
            "mcp_servers row name does not match its config".into(),
        ));
    }
    config
        .validate()
        .map_err(|_| StoreError::Corrupt("mcp_servers contains an invalid server config".into()))?;

    let revision: i64 = row.get(2)?;
    let revision = u64::try_from(revision)
        .map_err(|_| StoreError::Corrupt("mcp_servers revision is negative".into()))?;
    let created_at = Timestamp(row.get(3)?);
    let updated_at = Timestamp(row.get(4)?);
    let status = config.status();

    Ok(McpServerEntry {
        config,
        revision,
        created_at,
        updated_at,
        status,
        auth_state: fleet_core::mcp_servers::McpAuthState::None,
    })
}
