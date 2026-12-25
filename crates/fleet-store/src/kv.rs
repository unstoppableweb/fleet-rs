//! Read helpers for the `kv` table.

use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::Result;
use crate::repo::query_opt;

pub fn external_root_key(id: fleet_core::SessionId) -> String {
    format!("remote.external-root/{id}")
}

/// Prefix of all hosted message ID entries belonging to `session`.
pub fn hosted_message_prefix(session: fleet_core::SessionId) -> String {
    format!("remote.hosted-message/{session}/")
}

/// Key for the remote client message ID of a hosted send turn.
pub fn hosted_message_key(session: fleet_core::SessionId, turn: fleet_core::TurnId) -> String {
    format!("remote.hosted-message/{session}/{turn}")
}

/// Reads the durable hosted message ID for `(session, turn)`, if any.
/// Malformed or out-of-bounds values are ignored so reads still succeed.
pub fn hosted_message(
    conn: &Connection,
    session: fleet_core::SessionId,
    turn: fleet_core::TurnId,
) -> Result<Option<String>> {
    let Some(bytes) = get(conn, &hosted_message_key(session, turn))? else {
        return Ok(None);
    };
    let Ok(id) = String::from_utf8(bytes) else {
        return Ok(None);
    };
    Ok(fleet_core::remote::valid_hosted_message_id(&id).then_some(id))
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
