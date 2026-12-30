//! Row-decoding and query helpers shared by the repository modules.

use rusqlite::types::Value;
use rusqlite::{Connection, Row, params_from_iter};
use serde::de::DeserializeOwned;

use crate::error::{Result, StoreError};
use crate::page::{Cursor, Page, Paged};

pub(crate) type IdBytes = [u8; 16];

pub(crate) fn blob(id: &IdBytes) -> Value {
    Value::Blob(id.to_vec())
}

/// Decodes a JSON `TEXT` column straight from SQLite's buffer.
pub(crate) fn json_col<T: DeserializeOwned>(row: &Row<'_>, idx: usize) -> Result<T> {
    let text = row
        .get_ref(idx)?
        .as_str()
        .map_err(|e| StoreError::Corrupt(e.to_string()))?;
    Ok(serde_json::from_str(text)?)
}

pub(crate) fn fixed_json_col<T: DeserializeOwned>(
    row: &Row<'_>,
    idx: usize,
    message: &str,
) -> Result<T> {
    json_col(row, idx).map_err(|error| match error {
        StoreError::Serde(_) => StoreError::Serde(message.into()),
        StoreError::Corrupt(_) => StoreError::Corrupt(message.into()),
        other => other,
    })
}

/// Runs a prepared (cached) query and decodes every row.
pub(crate) fn query_rows<T>(
    conn: &Connection,
    sql: &str,
    params: Vec<Value>,
    mut decode: impl FnMut(&Row<'_>) -> Result<T>,
) -> Result<Vec<T>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = stmt.query(params_from_iter(params))?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(decode(row)?);
    }
    Ok(out)
}

/// Runs a prepared (cached) query expected to yield at most one row.
pub(crate) fn query_opt<T>(
    conn: &Connection,
    sql: &str,
    params: Vec<Value>,
    decode: impl FnOnce(&Row<'_>) -> Result<T>,
) -> Result<Option<T>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = stmt.query(params_from_iter(params))?;
    rows.next()?.map(decode).transpose()
}

/// Appends the keyset predicate state for an id-ordered listing and returns
/// the lower bound (all-zero id when starting at the beginning).
pub(crate) fn after_id(page: &Page) -> Result<IdBytes> {
    page.after.as_ref().map_or(Ok([0u8; 16]), Cursor::to_id)
}

/// Appends after an ordered `(key, id)` row. The minimum key and zero id put
/// the cursor before every `UUIDv7` row, including those whose key is `i64::MIN`.
pub(crate) fn after_order(page: &Page) -> Result<(i64, IdBytes)> {
    page.after
        .as_ref()
        .map_or(Ok((i64::MIN, [0u8; 16])), Cursor::to_order)
}

/// Collects an over-fetched (`limit + 1`) id-ordered listing into a [`Paged`].
pub(crate) fn id_paged<T>(
    rows: Vec<T>,
    page: &Page,
    id_of: impl FnOnce(&T) -> &IdBytes,
) -> Paged<T> {
    Paged::from_overfetched(rows, page.clamped_limit(), |last| {
        Cursor::from_id(id_of(last))
    })
}
