//! Read helpers for the `operations` ledger.

use fleet_core::OperationId;
use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::Result;
use crate::repo::{blob, json_col, query_opt};
use crate::types::Operation;

/// Fetches an operation by id.
pub fn get(conn: &Connection, id: OperationId) -> Result<Option<Operation>> {
    query_opt(
        conn,
        "SELECT data FROM operations WHERE id = ?1",
        vec![blob(id.as_bytes())],
        |row| json_col(row, 0),
    )
}

/// Fetches the operation recorded for an idempotency key, if any.
pub fn by_idempotency_key(conn: &Connection, key: &str) -> Result<Option<Operation>> {
    query_opt(
        conn,
        "SELECT data FROM operations WHERE idempotency_key = ?1",
        vec![Value::Text(key.to_owned())],
        |row| json_col(row, 0),
    )
}
