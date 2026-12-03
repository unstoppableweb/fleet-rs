//! Read helpers for the `plugins` catalog and `plugin_selections` tables.

use fleet_core::plugins::{PluginEntry, SelectionRecord};
use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::Result;
use crate::repo::{blob, json_col, query_opt, query_rows};
use crate::types::SelectionScope;

/// Fetches a catalog plugin by name.
pub fn get(conn: &Connection, name: &str) -> Result<Option<PluginEntry>> {
    query_opt(
        conn,
        "SELECT data FROM plugins WHERE name = ?1",
        vec![Value::Text(name.to_owned())],
        |row| json_col(row, 0),
    )
}

/// Every catalog plugin, ordered by name. The catalog is small (a handful of
/// plugins), so it is not paged.
pub fn list(conn: &Connection) -> Result<Vec<PluginEntry>> {
    query_rows(
        conn,
        "SELECT data FROM plugins ORDER BY name",
        Vec::new(),
        |row| json_col::<PluginEntry>(row, 0),
    )
}

/// The stored selection of `scope`, if one was ever set.
pub fn selection(conn: &Connection, scope: SelectionScope) -> Result<Option<SelectionRecord>> {
    query_opt(
        conn,
        "SELECT data FROM plugin_selections WHERE scope = ?1 AND scope_id = ?2",
        vec![Value::Text(scope.tag().to_owned()), blob(&scope.id_bytes())],
        |row| json_col(row, 0),
    )
}

/// Every stored selection of the given kind with the plugins it enables
/// (used to scrub a removed plugin out of all selections).
pub fn selections(conn: &Connection) -> Result<Vec<(String, [u8; 16], SelectionRecord)>> {
    query_rows(
        conn,
        "SELECT scope, scope_id, data FROM plugin_selections",
        Vec::new(),
        |row| {
            let scope: String = row.get(0)?;
            let id: Vec<u8> = row.get(1)?;
            let id = <[u8; 16]>::try_from(id.as_slice()).map_err(|_| {
                crate::error::StoreError::Corrupt(
                    "plugin_selections.scope_id is not 16 bytes".into(),
                )
            })?;
            Ok((scope, id, json_col::<SelectionRecord>(row, 2)?))
        },
    )
}
