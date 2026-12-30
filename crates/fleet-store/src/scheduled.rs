//! Read helpers for scheduled sends (migration 0014).

use std::collections::HashMap;
use std::fmt::Write as _;

use fleet_core::event::TurnInput;
use fleet_core::scheduled::{ScheduledBy, ScheduledSend, ScheduledState};
use fleet_core::{ScheduledSendId, SessionId, Timestamp};
use rusqlite::types::Value;
use rusqlite::{Connection, params_from_iter};
use uuid::Uuid;

use crate::error::{Result, StoreError};
use crate::page::{Cursor, Page, Paged};
use crate::repo::{after_order, blob, fixed_json_col, query_opt, query_rows};

/// Which scheduled sends [`list`] returns. Empty fields do not restrict.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScheduledFilter {
    /// Only this session's.
    pub session: Option<SessionId>,
    /// Only these states.
    pub states: Vec<ScheduledState>,
    /// Show a stand-in for an unreadable record. If not set, it is an error.
    pub stand_ins: bool,
}

fn send_col(row: &rusqlite::Row<'_>) -> Result<ScheduledSend> {
    fixed_json_col(row, 0, "cannot decode the scheduled send (internal)")
}

/// Pending and recoverable sending records, soonest due first. One-shot
/// sends with known acceptance and a pending receipt stay in history.
/// Logs and skips unreadable ones; the map has the last change of those that
/// were `sending`, by session, because they may have been sent.
pub fn open(conn: &Connection) -> Result<(Vec<ScheduledSend>, HashMap<SessionId, Timestamp>)> {
    let mut maybe_sent = HashMap::new();
    let sends = query_rows(
        conn,
        "SELECT data, id, session_id, state = 'sending', updated_at FROM scheduled_sends INDEXED BY scheduled_sends_open \
         WHERE state IN ('pending', 'sending') \
           AND (state <> 'sending' OR json_extract(data, '$.error.code') IS NOT 'accepted_turn_pending' \
                OR json_extract(data, '$.every_s') IS NOT NULL) \
         ORDER BY due_at, id",
        Vec::new(),
        |row| match send_col(row) {
            Err(StoreError::Serde(_) | StoreError::Corrupt(_)) => {
                let id = ScheduledSendId::from_uuid(Uuid::from_bytes(row.get(1)?));
                let session = SessionId::from_uuid(Uuid::from_bytes(row.get(2)?));
                tracing::warn!(%id, %session, "unreadable scheduled send");
                if row.get(3)? {
                    let at = Timestamp(row.get(4)?);
                    let last = maybe_sent.entry(session).or_insert(at);
                    *last = at.max(*last);
                }
                Ok(None)
            }
            send => send.map(Some),
        },
    )?;
    Ok((sends.into_iter().flatten().collect(), maybe_sent))
}

/// Checks known acceptance before a competing usage-limit retry can fire.
/// For one `made` by the daemon, also an unknown outcome since that time.
pub fn accepted_usage_sibling(
    conn: &Connection,
    session: SessionId,
    stop_at: Option<Timestamp>,
    made: Option<i64>,
) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM scheduled_sends WHERE session_id = ?1 \
           AND (state = 'sending' AND json_extract(data, '$.error.code') = 'accepted_turn_pending' \
             OR state = 'outcome_unknown' AND updated_at >= ?3) \
           AND json_extract(data, '$.created_by.kind') = 'usage_limit' \
           AND (?2 IS NULL OR json_extract(data, '$.created_by.stop_at') = ?2 \
             OR (json_extract(data, '$.created_by.stop_at') IS NULL \
               AND json_extract(data, '$.created_at') >= ?2)))",
        rusqlite::params![session.as_bytes(), stop_at.map(Timestamp::as_millis), made],
        |row| row.get(0),
    )?)
}

/// One record by id.
pub fn get(conn: &Connection, id: ScheduledSendId) -> Result<Option<ScheduledSend>> {
    query_opt(
        conn,
        "SELECT data FROM scheduled_sends WHERE id = ?1",
        vec![blob(id.as_bytes())],
        send_col,
    )
}

/// What a client list shows for an unreadable record: its columns and a fixed
/// text, nothing from its data.
fn stand_in(row: &rusqlite::Row<'_>) -> Result<ScheduledSend> {
    let text = "This scheduled send cannot be read.";
    Ok(serde_json::from_value(serde_json::json!({
        "id": ScheduledSendId::from_uuid(Uuid::from_bytes(row.get(1)?)),
        "session": SessionId::from_uuid(Uuid::from_bytes(row.get(2)?)),
        "state": row.get::<_, String>(3)?,
        "due_at": row.get::<_, i64>(4)?,
        "created_at": row.get::<_, i64>(5)?,
        "updated_at": row.get::<_, i64>(5)?,
        "input": TurnInput::text(text),
        "created_by": ScheduledBy::Unknown,
        "error": { "code": "unreadable", "message": text },
        "revision": 0,
    }))?)
}

/// The records matching `filter`, soonest due first (then by id), keyset
/// paged on `(due_at, id)`. A page also stops once its records' JSON passes
/// `max_bytes` (it always holds at least one record), so a page of large
/// messages fits a frame; `next` then resumes after the last one returned.
pub fn list(
    conn: &Connection,
    filter: &ScheduledFilter,
    page: &Page,
    max_bytes: usize,
) -> Result<Paged<ScheduledSend>> {
    let (sql, params) = list_query(filter, page)?;
    // Rows are decoded one at a time and the read stops at the budget, so
    // memory is bounded by it too, not only the answer.
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut found = stmt.query(params_from_iter(params))?;
    let mut bytes = 0;
    let mut full = false;
    let mut rows = Vec::new();
    while let Some(row) = found.next()? {
        bytes += row.get_ref(0)?.as_bytes().map_or(0, <[u8]>::len);
        if !rows.is_empty() && bytes > max_bytes {
            full = true;
            break;
        }
        rows.push(match send_col(row) {
            Err(StoreError::Serde(_) | StoreError::Corrupt(_)) if filter.stand_ins => {
                stand_in(row)?
            }
            send => send?,
        });
    }
    let cursor_of =
        |last: &ScheduledSend| Cursor::from_order(last.due_at.as_millis(), last.id.as_bytes());
    if full {
        let next = rows.last().map(cursor_of);
        return Ok(Paged { rows, next });
    }
    Ok(Paged::from_overfetched(
        rows,
        page.clamped_limit(),
        cursor_of,
    ))
}

/// The SQL and parameters of [`list`].
fn list_query(filter: &ScheduledFilter, page: &Page) -> Result<(String, Vec<Value>)> {
    let (due, id) = after_order(page)?;
    let mut params = vec![Value::Integer(due), blob(&id)];
    let mut sql = String::from(
        "SELECT data, id, session_id, state, due_at, updated_at FROM scheduled_sends WHERE (due_at, id) > (?1, ?2)",
    );
    if let Some(session) = filter.session {
        params.push(blob(session.as_bytes()));
        let _ = write!(sql, " AND session_id = ?{}", params.len());
    }
    if !filter.states.is_empty() {
        sql.push_str(" AND state IN (");
        for (i, state) in filter.states.iter().enumerate() {
            params.push(Value::Text(state.as_str().to_owned()));
            let _ = write!(sql, "{}?{}", if i == 0 { "" } else { "," }, params.len());
        }
        sql.push(')');
        // SQLite uses the partial index of open records only for this exact
        // term, so a pending-only listing does not walk every final row.
        if filter
            .states
            .iter()
            .all(|s| matches!(s, ScheduledState::Pending | ScheduledState::Sending))
        {
            sql.push_str(" AND state IN ('pending', 'sending')");
        }
    }
    params.push(Value::Integer(i64::from(page.clamped_limit()) + 1));
    let _ = write!(sql, " ORDER BY due_at, id LIMIT ?{}", params.len());
    Ok((sql, params))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The query `list` builds for a pending-only listing uses the partial
    /// index of open records, not every final row.
    #[test]
    fn a_pending_listing_uses_the_open_index() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            crate::Store::open(dir.path().join("fleet.db"), crate::StoreConfig::default()).unwrap();
        for states in [
            vec![ScheduledState::Pending],
            vec![ScheduledState::Pending, ScheduledState::Sending],
        ] {
            let filter = ScheduledFilter {
                session: None,
                states,
                stand_ins: false,
            };
            let (sql, params) = list_query(&filter, &Page::default()).unwrap();
            let plan = store
                .read_blocking(move |conn| {
                    let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let rows =
                        stmt.query_map(params_from_iter(params), |row| row.get::<_, String>(3))?;
                    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?.join("; "))
                })
                .unwrap();
            assert!(plan.contains("scheduled_sends_open"), "{plan}");
        }
    }
}
