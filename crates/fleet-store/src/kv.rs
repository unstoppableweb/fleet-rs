//! Read helpers for the `kv` table.

use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::Result;
use crate::repo::query_opt;

pub fn external_root_key(id: fleet_core::SessionId) -> String {
    format!("remote.external-root/{id}")
}

/// Metadata key for a durable session transcript gap.
pub fn transcript_gap_key(id: fleet_core::SessionId) -> String {
    format!("session-transcript-gap:{id}")
}

/// Whether a known gap has been recorded for a session.
pub fn transcript_gap(conn: &Connection, id: fleet_core::SessionId) -> Result<bool> {
    Ok(get(conn, &transcript_gap_key(id))?.is_some())
}

/// Fetches the value stored under `key`.
pub fn get(conn: &Connection, key: &str) -> Result<Option<Vec<u8>>> {
    query_opt(
        conn,
        "SELECT value FROM kv WHERE key = ?1",
        vec![Value::Text(key.to_owned())],
        |row| Ok(row.get::<_, Vec<u8>>(0)?),
    )
}

/// Whether a key starts with `prefix`.
pub fn has_prefix(conn: &Connection, prefix: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM kv WHERE key >= ?1 AND key < ?2)",
        (prefix, format!("{prefix}\u{10ffff}")),
        |row| row.get(0),
    )?)
}

/// Lists keys under `prefix` whose value matches exactly.
pub fn keys_with_value(conn: &Connection, prefix: &str, value: &[u8]) -> Result<Vec<String>> {
    let mut statement = conn.prepare_cached(
        "SELECT key FROM kv WHERE key >= ?1 AND key < ?2 AND value = ?3 ORDER BY key",
    )?;
    Ok(statement
        .query_map((prefix, format!("{prefix}\u{10ffff}"), value), |row| {
            row.get(0)
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Lists keys and values under `prefix`.
pub fn entries_with_prefix(conn: &Connection, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
    let mut statement =
        conn.prepare_cached("SELECT key, value FROM kv WHERE key >= ?1 AND key < ?2 ORDER BY key")?;
    Ok(statement
        .query_map((prefix, format!("{prefix}\u{10ffff}")), |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect::<rusqlite::Result<_>>()?)
}
