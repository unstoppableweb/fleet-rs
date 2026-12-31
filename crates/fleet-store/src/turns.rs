//! Read helpers for the `turns` table.

use fleet_core::{ItemId, SessionId, Timestamp, TurnId, event::TurnOutcome, model::LastTurn};
use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension};

use crate::error::{Result, StoreError};
use crate::page::{Page, Paged};
use crate::repo::{IdBytes, after_id, blob, id_paged, query_opt, query_rows};
use crate::types::TurnRecord;

fn usage_col(
    row: &rusqlite::Row<'_>,
    column: usize,
) -> Result<Option<fleet_core::usage::TokenUsage>> {
    row.get_ref(column)?
        .as_str_or_null()
        .map_err(|error| StoreError::Corrupt(error.to_string()))?
        .map(serde_json::from_str)
        .transpose()
        .map_err(Into::into)
}

fn decode(session: SessionId, row: &rusqlite::Row<'_>) -> Result<TurnRecord> {
    decode_row(session, row).map_err(|e| e.in_table("turns"))
}

fn decode_row(session: SessionId, row: &rusqlite::Row<'_>) -> Result<TurnRecord> {
    let turn_bytes: IdBytes = row
        .get_ref(0)?
        .as_blob()
        .map_err(|e| StoreError::Corrupt(e.to_string()))?
        .try_into()
        .map_err(|_| StoreError::Corrupt("turn id is not 16 bytes".into()))?;
    let outcome = row
        .get_ref(3)?
        .as_str_or_null()
        .map_err(|e| StoreError::Corrupt(e.to_string()))?
        .map(serde_json::from_str::<TurnOutcome>)
        .transpose()?;
    Ok(TurnRecord {
        session,
        turn: TurnId::from_uuid(uuid_from(turn_bytes)),
        started_at: Timestamp(row.get(1)?),
        ended_at: row.get::<_, Option<i64>>(2)?.map(Timestamp),
        outcome,
        token_usage: usage_col(row, 4)?.map(Box::new),
        native_end: row
            .get::<_, Option<String>>(5)?
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?,
    })
}

fn uuid_from(bytes: IdBytes) -> uuid::Uuid {
    uuid::Uuid::from_bytes(bytes)
}

/// Fetches one turn.
pub fn get(conn: &Connection, session: SessionId, turn: TurnId) -> Result<Option<TurnRecord>> {
    query_opt(
        conn,
        "SELECT turn_id, started_at, ended_at, outcome, token_usage, native_end FROM turns \
         WHERE session_id = ?1 AND turn_id = ?2",
        vec![blob(session.as_bytes()), blob(turn.as_bytes())],
        |row| decode(session, row),
    )
}

/// The user item that started `turn` (`turns.user_item`): the id a remote
/// controller names the turn by. `None` for an unknown turn, a turn whose
/// prompt item was never stored, and a turn from before the column existed.
pub fn user_item(conn: &Connection, session: SessionId, turn: TurnId) -> Result<Option<ItemId>> {
    let item: rusqlite::Result<Option<Value>> = conn
        .prepare_cached("SELECT user_item FROM turns WHERE session_id = ?1 AND turn_id = ?2")?
        .query_row(
            rusqlite::params![session.as_bytes(), turn.as_bytes()],
            |row| row.get(0),
        )
        .optional();
    let bytes = match item {
        Ok(None | Some(Value::Null)) => return Ok(None),
        Ok(Some(Value::Blob(bytes))) => bytes.try_into().ok(),
        Ok(Some(_)) | Err(rusqlite::Error::Utf8Error(..)) => None,
        Err(error) => return Err(error.into()),
    };
    let bytes = bytes.ok_or_else(|| StoreError::Corrupt("turns.user_item is not an id".into()))?;
    Ok(Some(ItemId::from_uuid(uuid_from(bytes))))
}

/// Finds the most recent durable native outcome, excluding local ends.
pub fn last_native_end(conn: &Connection, session: SessionId) -> Result<Option<LastTurn>> {
    let last = query_opt(
        conn,
        "SELECT turn_id, started_at, ended_at, outcome, token_usage, native_end FROM turns \
         WHERE session_id = ?1 AND ended_at IS NOT NULL AND json_type(native_end, '$.Native') = 'object' \
         ORDER BY transcript_seq DESC, turn_id DESC LIMIT 1",
        vec![blob(session.as_bytes())],
        |row| decode(session, row),
    )?;
    Ok(last.and_then(visible_outcome))
}

/// Finds the most recent durable user-visible outcome, including legacy and local ends.
pub fn last_visible_end(conn: &Connection, session: SessionId) -> Result<Option<LastTurn>> {
    let last = query_opt(
        conn,
        "SELECT turn_id, started_at, ended_at, outcome, token_usage, native_end FROM turns \
         WHERE session_id = ?1 AND ended_at IS NOT NULL \
         ORDER BY transcript_seq DESC, turn_id DESC LIMIT 1",
        vec![blob(session.as_bytes())],
        |row| decode(session, row),
    )?;
    Ok(last.and_then(visible_outcome))
}

/// Whether the first turn has a durable transcript position after the second.
pub fn follows(
    conn: &Connection,
    session: SessionId,
    turn: TurnId,
    earlier: TurnId,
) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM turns AS candidate JOIN turns AS prior USING (session_id) \
         WHERE candidate.session_id = ?1 AND candidate.turn_id = ?2 AND prior.turn_id = ?3 \
         AND candidate.transcript_seq > prior.transcript_seq)",
        )?
        .query_row(
            [session.as_bytes(), turn.as_bytes(), earlier.as_bytes()],
            |row| row.get(0),
        )?)
}

fn visible_outcome(record: TurnRecord) -> Option<LastTurn> {
    Some(LastTurn::new(
        record.turn,
        record.ended_at?,
        &record.outcome?,
    ))
}

/// Checks the copy boundary for a provider that can only fork the latest point.
pub fn is_latest_ended(conn: &Connection, session: SessionId, turn: TurnId) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT turn_id = ?2 AND ended_at IS NOT NULL AND transcript_seq IS NOT NULL \
             FROM turns WHERE session_id = ?1 \
             ORDER BY (ended_at IS NULL OR transcript_seq IS NULL) DESC, transcript_seq DESC LIMIT 1",
        )?
        .query_row([session.as_bytes(), turn.as_bytes()], |row| row.get(0))
        .optional()?
        .unwrap_or(false))
}

/// Whether `session` has started any turn, ignoring acceptance-only rows.
/// A session that has not holds no
/// conversation on the harness side yet (Claude Code, for one, only writes a
/// conversation once it has a message), so there is nothing to resume.
pub fn any(conn: &Connection, session: SessionId) -> Result<bool> {
    let found = query_opt(
        conn,
        "SELECT 1 FROM turns WHERE session_id = ?1 AND acceptance_only = 0 LIMIT 1",
        vec![blob(session.as_bytes())],
        |_| Ok(()),
    )?;
    Ok(found.is_some())
}

/// Lists a session's turns in start order.
pub fn list(conn: &Connection, session: SessionId, page: &Page) -> Result<Paged<TurnRecord>> {
    let rows = query_rows(
        conn,
        "SELECT turn_id, started_at, ended_at, outcome, token_usage, native_end FROM turns \
         WHERE session_id = ?1 AND turn_id > ?2 ORDER BY turn_id LIMIT ?3",
        vec![
            blob(session.as_bytes()),
            blob(&after_id(page)?),
            Value::Integer(i64::from(page.clamped_limit()) + 1),
        ],
        |row| decode(session, row),
    )?;
    Ok(id_paged(rows, page, |t| t.turn.as_bytes()))
}

/// Lists a session's turns in start order.
pub fn list_usage(conn: &Connection, session: SessionId, page: &Page) -> Result<Paged<TurnRecord>> {
    let rows = query_rows(
        conn,
        "SELECT turn_id, started_at, ended_at, outcome, token_usage, native_end FROM turns \
         WHERE session_id = ?1 AND token_usage_inherited = 0 AND turn_id > ?2 ORDER BY turn_id LIMIT ?3",
        vec![
            blob(session.as_bytes()),
            blob(&after_id(page)?),
            Value::Integer(i64::from(page.clamped_limit()) + 1),
        ],
        |row| decode(session, row),
    )?;
    Ok(id_paged(rows, page, |t| t.turn.as_bytes()))
}

/// Strict totals from this session's turn ledger. Memory use is constant.
/// A missing turn report makes each total counter unknown. Context comes from
/// the most recently started turn. No provider or event payloads are scanned.
pub fn usage_total(
    conn: &Connection,
    session: SessionId,
) -> Result<(fleet_core::usage::TokenUsage, u64, u64)> {
    use fleet_core::usage::TokenUsage;
    let mut stmt = conn.prepare_cached(
        "SELECT token_usage FROM turns WHERE session_id = ?1 AND token_usage_inherited = 0 ORDER BY turn_id",
    )?;
    let mut rows = stmt.query([session.as_bytes().as_slice()])?;
    let mut total: Option<TokenUsage> = None;
    let mut recorded = 0;
    let mut reported = 0;
    while let Some(row) = rows.next()? {
        let usage = usage_col(row, 0)?;
        recorded += 1;
        reported += u64::from(usage.is_some());
        let mut usage = usage.unwrap_or_default();
        usage.models.clear();
        if let Some(total) = &mut total {
            total.accumulate(&usage);
        } else {
            total = Some(usage);
        }
    }
    Ok((total.unwrap_or_default(), recorded, reported))
}
