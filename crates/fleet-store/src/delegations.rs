//! Read helpers for the `delegations` table.

use fleet_core::SessionId;
use fleet_core::model::{Delegation, DelegationPhase, DelegationStatus};
use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::Result;
use crate::page::{Page, Paged};
use crate::repo::{after_id, blob, id_paged, json_col, query_opt, query_rows};

pub(crate) const UPSERT_SQL: &str = "INSERT INTO delegations
    (child_id, parent_id, root_id, status, notified, data, updated_at)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
    ON CONFLICT(child_id) DO UPDATE SET parent_id = excluded.parent_id,
    root_id = excluded.root_id, status = excluded.status, notified = excluded.notified,
    data = excluded.data, updated_at = excluded.updated_at";

/// Fetches the delegation record of a child session.
pub fn get(conn: &Connection, child: SessionId) -> Result<Option<Delegation>> {
    query_opt(
        conn,
        "SELECT data FROM delegations WHERE child_id = ?1",
        vec![blob(child.as_bytes())],
        |row| json_col(row, 0),
    )
}

/// The read-only projection of a delegate, including retired work.
pub fn inspect(conn: &Connection, child: SessionId) -> Result<Option<Delegation>> {
    query_opt(
        conn,
        "SELECT legacy.data, retired.disposition FROM delegations AS legacy
         LEFT JOIN broker_delivery_cutover_dispositions AS retired
           ON retired.child_id = legacy.child_id AND retired.parent_id = legacy.parent_id
             AND retired.generation = json_extract(legacy.data, '$.generation')
         WHERE legacy.child_id = ?1
         UNION ALL
         SELECT data, NULL FROM broker_delivery_terminal_launches WHERE child_id = ?1",
        vec![blob(child.as_bytes())],
        inspection_row,
    )
}

/// Lists the delegations whose parent is `parent`, in child creation order.
pub fn children(conn: &Connection, parent: SessionId, page: &Page) -> Result<Paged<Delegation>> {
    children_by(conn, parent, page, false)
}

/// [`children`], optionally only those still queued or running.
pub fn children_by(
    conn: &Connection,
    parent: SessionId,
    page: &Page,
    only_active: bool,
) -> Result<Paged<Delegation>> {
    let sql = if only_active {
        "SELECT data, NULL FROM delegations AS legacy WHERE parent_id = ?1 AND child_id > ?2
         AND status IN ('queued', 'running')
         AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions AS retired
             WHERE retired.child_id = legacy.child_id AND retired.parent_id = legacy.parent_id
               AND retired.generation = json_extract(legacy.data, '$.generation'))
         ORDER BY child_id LIMIT ?3"
    } else {
        "SELECT data, disposition FROM (
             SELECT legacy.child_id, legacy.data, retired.disposition FROM delegations AS legacy
             LEFT JOIN broker_delivery_cutover_dispositions AS retired
               ON retired.child_id = legacy.child_id AND retired.parent_id = legacy.parent_id
                 AND retired.generation = json_extract(legacy.data, '$.generation')
             WHERE legacy.parent_id = ?1 AND legacy.child_id > ?2
             UNION ALL
             SELECT child_id, data, NULL FROM broker_delivery_terminal_launches
             WHERE parent_id = ?1 AND child_id > ?2
         ) ORDER BY child_id LIMIT ?3"
    };
    let rows = query_rows(
        conn,
        sql,
        vec![
            blob(parent.as_bytes()),
            blob(&after_id(page)?),
            Value::Integer(i64::from(page.clamped_limit()) + 1),
        ],
        inspection_row,
    )?;
    Ok(id_paged(rows, page, |d| d.child.as_bytes()))
}

fn inspection_row(row: &rusqlite::Row<'_>) -> Result<Delegation> {
    let mut rec = json_col::<Delegation>(row, 0)?;
    if let Some(disposition) = row.get::<_, Option<String>>(1)? {
        rec.status = DelegationStatus::Stopped;
        rec.phase = DelegationPhase::Idle;
        rec.waiting_on = None;
        rec.reason = Some(disposition.into());
    }
    Ok(rec)
}

/// How many delegations the tree under `root` has ever created (the
/// lifetime-cap counter).
pub fn count_in_tree(conn: &Connection, root: SessionId) -> Result<u64> {
    let n: i64 = conn
        .prepare_cached(
            "SELECT (SELECT COUNT(*) FROM delegations WHERE root_id = ?1) +
                    (SELECT COUNT(*) FROM broker_delivery_owner_operations AS receipt
                     JOIN broker_delivery_turn_owners AS root ON root.session_id = receipt.root_id
                         AND root.session_incarnation = receipt.root_incarnation
                     WHERE receipt.root_id = ?1 AND receipt.kind = 'launch_grant'
                       AND receipt.outcome IN ('launch_cancelled_before_session', 'launch_failed_before_session'))",
        )?
        .query_row([root.as_bytes().as_slice()], |row| row.get(0))?;
    Ok(u64::try_from(n).unwrap_or(0))
}

/// Delegations that were queued or running when the previous daemon ended;
/// the broker settles them at startup. At most `limit`.
pub fn active(conn: &Connection, limit: u32) -> Result<Vec<Delegation>> {
    query_rows(
        conn,
        "SELECT data FROM delegations AS legacy WHERE status IN ('queued', 'running')
         AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions AS retired
             WHERE retired.child_id = legacy.child_id AND retired.parent_id = legacy.parent_id
               AND retired.generation = json_extract(legacy.data, '$.generation'))
         ORDER BY child_id LIMIT ?1",
        vec![Value::Integer(i64::from(limit))],
        |row| json_col::<Delegation>(row, 0),
    )
}

/// The settled delegations of `parent` whose completion notice was never
/// delivered, ordered by child id. At most `limit`. Unlike [`held_notices`]
/// this does not look at the parent's state: it is for a parent that has just
/// been reopened.
pub fn undelivered_of(conn: &Connection, parent: SessionId, limit: u32) -> Result<Vec<Delegation>> {
    undelivered_of_after(conn, parent, None, limit)
}

/// [`undelivered_of`] after the delegation of child `after`, for paging
/// through all of them.
pub fn undelivered_of_after(
    conn: &Connection,
    parent: SessionId,
    after: Option<SessionId>,
    limit: u32,
) -> Result<Vec<Delegation>> {
    query_rows(
        conn,
        "SELECT data FROM delegations WHERE parent_id = ?1 AND notified = 0 \
         AND status IN ('completed', 'failed', 'stopped') AND child_id > ?3 \
         ORDER BY child_id LIMIT ?2",
        vec![
            blob(parent.as_bytes()),
            Value::Integer(i64::from(limit)),
            blob(&after.map_or([0u8; 16], |id| *id.as_bytes())),
        ],
        |row| json_col::<Delegation>(row, 0),
    )
}

/// `(parent, child)` of every settled delegation whose completion notice was
/// never delivered and whose parent can still take one (not stopped, failed
/// or hidden), oldest first. At most `limit`.
pub fn held_notices(conn: &Connection, limit: u32) -> Result<Vec<(SessionId, SessionId)>> {
    held_notices_after(conn, None, limit)
}

/// [`held_notices`] after the delegation `after` (ordered by child id), for
/// paging through all of them.
pub fn held_notices_after(
    conn: &Connection,
    after: Option<SessionId>,
    limit: u32,
) -> Result<Vec<(SessionId, SessionId)>> {
    use uuid::Uuid;
    let decode = |row: &rusqlite::Row<'_>| -> Result<(SessionId, SessionId)> {
        let id = |idx: usize| -> Result<SessionId> {
            let bytes: Vec<u8> = row.get(idx)?;
            let bytes = <[u8; 16]>::try_from(bytes.as_slice())
                .map_err(|_| crate::error::StoreError::Corrupt("id is not 16 bytes".into()))?;
            Ok(SessionId::from_uuid(Uuid::from_bytes(bytes)))
        };
        Ok((id(0)?, id(1)?))
    };
    query_rows(
        conn,
        "SELECT d.parent_id, d.child_id FROM delegations d \
         JOIN sessions s ON s.id = d.parent_id \
         WHERE d.notified = 0 AND d.status IN ('completed', 'failed', 'stopped') \
           AND s.state NOT IN ('stopped', 'failed') AND s.hidden = 0 \
           AND d.child_id > ?2 \
         ORDER BY d.child_id LIMIT ?1",
        vec![
            Value::Integer(i64::from(limit)),
            blob(&after.map_or([0u8; 16], |id| *id.as_bytes())),
        ],
        decode,
    )
}
