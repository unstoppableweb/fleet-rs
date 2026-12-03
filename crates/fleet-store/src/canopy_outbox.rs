//! Read helpers for the Canopy telemetry-ingest outbox (migration 0016).

use fleet_core::Timestamp;
use rusqlite::types::Value;
use rusqlite::{Connection, Row};

use crate::error::Result;
use crate::repo::query_opt;

/// Most rows the outbox keeps per origin; a newer row trims the oldest.
pub const MAX_ROWS_PER_ORIGIN: u32 = 1_000;

/// One queued ingest request body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanopyOutboxRow {
    /// `UUIDv7` bytes: id order is creation order.
    pub id: [u8; 16],
    /// The origin key the batch was recorded under.
    pub origin: String,
    /// The Canopy account id the batch was recorded under.
    pub account: String,
    /// Turns in the batch (for the delivery gauges).
    pub turns: u32,
    /// Consecutive server errors for this row.
    pub rejections: u32,
    /// Not retried before this time.
    pub not_before: Timestamp,
    /// When the row was written.
    pub created_at: Timestamp,
    /// The JSON request body, exactly as it is sent.
    pub body: String,
}

const COLUMNS: &str = "id, origin, account, turns, rejections, not_before, created_at, body";

fn decode(row: &Row<'_>) -> Result<CanopyOutboxRow> {
    let id: Vec<u8> = row.get(0)?;
    Ok(CanopyOutboxRow {
        id: id
            .try_into()
            .map_err(|_| crate::StoreError::Corrupt("canopy_outbox id is not 16 bytes".into()))?,
        origin: row.get(1)?,
        account: row.get(2)?,
        turns: row.get(3)?,
        rejections: row.get(4)?,
        not_before: Timestamp(row.get(5)?),
        created_at: Timestamp(row.get(6)?),
        body: row.get(7)?,
    })
}

/// The row of `origin` and `account` due first at `now`: the earliest
/// `not_before`, then the oldest id.
pub fn next_due(
    conn: &Connection,
    origin: &str,
    account: &str,
    now: Timestamp,
) -> Result<Option<CanopyOutboxRow>> {
    query_opt(
        conn,
        &format!(
            "SELECT {COLUMNS} FROM canopy_outbox \
             WHERE origin = ?1 AND account = ?2 AND not_before <= ?3 \
             ORDER BY not_before, id LIMIT 1"
        ),
        vec![
            Value::Text(origin.to_owned()),
            Value::Text(account.to_owned()),
            Value::Integer(now.as_millis()),
        ],
        decode,
    )
}

/// The earliest `not_before` among the rows of `origin` and `account`, or
/// `None` when there are none.
pub fn next_wake(conn: &Connection, origin: &str, account: &str) -> Result<Option<Timestamp>> {
    let earliest: Option<i64> = conn
        .prepare_cached(
            "SELECT MIN(not_before) FROM canopy_outbox WHERE origin = ?1 AND account = ?2",
        )?
        .query_row([origin, account], |row| row.get(0))?;
    Ok(earliest.map(Timestamp))
}

/// Rows queued for `origin`, of any account.
pub fn count(conn: &Connection, origin: &str) -> Result<u64> {
    let count: i64 = conn
        .prepare_cached("SELECT count(*) FROM canopy_outbox WHERE origin = ?1")?
        .query_row([origin], |row| row.get(0))?;
    Ok(u64::try_from(count).unwrap_or(0))
}
