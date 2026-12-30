//! Read helpers for the `sessions` table.

use std::collections::HashSet;
use std::fmt::Write as _;

use fleet_core::model::{Session, SessionState};
use fleet_core::{ProjectId, SessionId, TurnId, WorktreeId};
use rusqlite::Connection;
use rusqlite::types::Value;
use uuid::Uuid;

use crate::error::{Result, StoreError};
use crate::page::{Cursor, Page, Paged};
use crate::repo::{after_id, after_order, blob, id_paged, json_col, query_opt, query_rows};
use crate::types::SessionStateTag;

/// Server-side session filter; unset fields match everything.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionFilter {
    /// Only sessions of this project.
    pub project: Option<ProjectId>,
    /// Only sessions in this worktree.
    pub worktree: Option<WorktreeId>,
    /// Only direct children of this session.
    pub parent: Option<SessionId>,
    /// Only sessions in this delegation tree.
    pub root: Option<SessionId>,
    /// Only sessions in one of these states (empty = any).
    pub states: Vec<SessionStateTag>,
    /// Only top-level sessions (`parent_id IS NULL`).
    pub top_level: bool,
    /// Also list hidden (closed) sessions; they are excluded by default.
    pub include_hidden: bool,
    /// Only sessions a daemon shutdown or crash interrupted.
    pub interrupted: bool,
    /// Only pinned sessions (`$.pinned`).
    pub pinned: bool,
}

impl SessionFilter {
    /// Whether the listing is a worktree's tabs or a parent's delegates:
    /// ordered by `(tab_order, id)` and paged with order cursors instead of by id.
    #[must_use]
    pub const fn is_tab_order(&self) -> bool {
        self.parent.is_some() || (self.top_level && self.worktree.is_some())
    }
}

/// The cursor that resumes a listing under `filter` right after `session`.
#[must_use]
pub fn cursor_of(filter: &SessionFilter, session: &Session) -> Cursor {
    if filter.is_tab_order() {
        Cursor::from_order(session.tab_order, session.id.as_bytes())
    } else {
        Cursor::from_id(session.id.as_bytes())
    }
}

fn decode(row: &rusqlite::Row<'_>) -> Result<Session> {
    json_col(row, 0).map_err(|e| e.in_table("sessions"))
}

/// Fetches a session by id.
pub fn get(conn: &Connection, id: SessionId) -> Result<Option<Session>> {
    query_opt(
        conn,
        "SELECT data FROM sessions WHERE id = ?1",
        vec![blob(id.as_bytes())],
        decode,
    )
}

pub(super) fn fail_parked(conn: &Connection, id: SessionId, reason: &str) -> Result<bool> {
    let failed = serde_json::to_string(&SessionState::Failed {
        reason: reason.into(),
    })?;
    Ok(conn
        .prepare_cached(
            "UPDATE sessions SET state = 'failed', data = json_set(data, '$.state', json(?2))
         WHERE id = ?1 AND state = 'parked' AND json_extract(data, '$.state.state') = 'parked'
           AND NOT EXISTS (SELECT 1 FROM session_dispatch_failure WHERE session_id = ?1)",
        )?
        .execute(rusqlite::params![id.as_uuid(), failed])?
        == 1)
}

/// The number a new event emitter for `id` must stay above: the larger of the
/// highest event sequence number the session recorded
/// (`WriteCmd::SetSessionEventSeq`) and the highest transcript `seq` it has
/// stored (item positions are event sequence numbers). 0 for an unknown or
/// brand-new session.
pub fn event_seq_floor(conn: &Connection, id: SessionId) -> Result<u64> {
    let recorded: Option<i64> = conn
        .prepare_cached("SELECT event_seq FROM sessions WHERE id = ?1")?
        .query_map([blob(id.as_bytes())], |row| row.get(0))?
        .next()
        .transpose()?;
    let recorded = u64::try_from(recorded.unwrap_or(0))
        .map_err(|_| StoreError::Corrupt("negative event_seq".into()))?;
    Ok(recorded.max(crate::items::max_seq(conn, id)?))
}

/// Lists sessions matching `filter` in creation order, or in tab order
/// (`tab_order`, then id) when `filter` is [`SessionFilter::is_tab_order`].
/// Hidden sessions are left out unless `include_hidden`.
pub fn list(conn: &Connection, filter: &SessionFilter, page: &Page) -> Result<Paged<Session>> {
    let tabs = filter.is_tab_order();
    let mut params = Vec::new();
    // SQLite otherwise prefers a project/root index and may visit every
    // ordinary row in that scope before finding an interrupted session.
    // The same holds for pinned sessions: few rows, so their own index wins.
    let mut sql = String::from(
        match (filter.pinned, filter.interrupted, filter.root.is_some()) {
            (true, _, _) => "SELECT data FROM sessions INDEXED BY sessions_pinned WHERE ",
            (false, true, true) => {
                "SELECT data FROM sessions INDEXED BY sessions_interrupted_root WHERE "
            }
            (false, true, false) => {
                "SELECT data FROM sessions INDEXED BY sessions_interrupted WHERE "
            }
            (false, false, _) => "SELECT data FROM sessions WHERE ",
        },
    );
    if tabs {
        let (order, id) = after_order(page)?;
        params.push(Value::Integer(order));
        params.push(blob(&id));
        sql.push_str("(tab_order, id) > (?1, ?2)");
    } else {
        params.push(blob(&after_id(page)?));
        sql.push_str("id > ?1");
    }
    let mut push_id = |sql: &mut String, column: &str, id: &[u8; 16]| {
        params.push(blob(id));
        // Writing to a String cannot fail.
        let _ = write!(sql, " AND {column} = ?{}", params.len());
    };
    if let Some(id) = filter.project {
        push_id(&mut sql, "project_id", id.as_bytes());
    }
    if let Some(id) = filter.worktree {
        push_id(&mut sql, "worktree_id", id.as_bytes());
    }
    if let Some(id) = filter.parent {
        push_id(&mut sql, "parent_id", id.as_bytes());
    }
    if let Some(id) = filter.root {
        push_id(&mut sql, "root_id", id.as_bytes());
    }
    if filter.top_level {
        sql.push_str(" AND parent_id IS NULL");
    }
    if !filter.include_hidden {
        sql.push_str(" AND hidden = 0");
    }
    if filter.interrupted {
        // Matches the partial index from migration 0013.
        sql.push_str(" AND interrupted_at IS NOT NULL");
    }
    if filter.pinned {
        // Matches the partial index from migration 0032.
        sql.push_str(" AND json_extract(data, '$.pinned') = 1");
    }
    if !filter.states.is_empty() {
        sql.push_str(" AND state IN (");
        for (i, state) in filter.states.iter().enumerate() {
            params.push(Value::Text(state.as_str().to_owned()));
            let _ = write!(sql, "{}?{}", if i == 0 { "" } else { "," }, params.len());
        }
        sql.push(')');
    }
    params.push(Value::Integer(i64::from(page.clamped_limit()) + 1));
    sql.push_str(if tabs {
        " ORDER BY tab_order, id LIMIT ?"
    } else {
        " ORDER BY id LIMIT ?"
    });
    let _ = write!(sql, "{}", params.len());

    let rows = query_rows(conn, &sql, params, decode)?;
    if tabs {
        Ok(Paged::from_overfetched(
            rows,
            page.clamped_limit(),
            |last| cursor_of(filter, last),
        ))
    } else {
        Ok(id_paged(rows, page, |s| s.id.as_bytes()))
    }
}

/// Every session of `worktree`, in any state and also hidden: bound to it, or started by
/// directory in it. A row from before 2026-11-12 has no `$.checkout`: its folder and age decide.
pub fn in_worktree(conn: &Connection, worktree: WorktreeId) -> Result<Vec<SessionId>> {
    let sql = "SELECT id FROM sessions WHERE worktree_id = ?1 UNION ALL \
        SELECT s.id FROM sessions s, worktrees w WHERE s.worktree_id IS NULL AND w.id = ?1 \
        AND (json_extract(s.data, '$.checkout') = ?2 OR json_extract(s.data, '$.checkout') IS NULL \
        AND w.origin = 'owned' AND w.created_at <= s.created_at \
        AND instr(json_extract(s.data, '$.cwd') || '/', json_extract(w.data, '$.path') || '/') = 1)";
    let params = vec![blob(worktree.as_bytes()), worktree.to_string().into()];
    query_rows(conn, sql, params, |row| {
        Ok(SessionId::from_uuid(row.get(0)?))
    })
}

/// A session found below a root by [`descendants`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TreeNode {
    /// The descendant.
    pub id: SessionId,
    /// Its stored state.
    pub state: SessionStateTag,
    /// Distance from the root (1 = direct child).
    pub depth: u32,
}

/// The descendants of `root` (not `root` itself), breadth first, found by
/// walking the `parent_id` index level by level: O(subtree), iterative, no
/// recursion. Stops after `limit` nodes and says so (`true`).
pub fn descendants(
    conn: &Connection,
    root: SessionId,
    limit: usize,
) -> Result<(Vec<TreeNode>, bool)> {
    /// Parents looked up per statement.
    const CHUNK: usize = 100;
    let mut out: Vec<TreeNode> = Vec::new();
    let mut seen: HashSet<[u8; 16]> = HashSet::from([*root.as_bytes()]);
    let mut level: Vec<[u8; 16]> = vec![*root.as_bytes()];
    let mut depth = 0u32;
    while !level.is_empty() {
        depth += 1;
        let mut next = Vec::new();
        for parents in level.chunks(CHUNK) {
            let mut sql = String::from("SELECT id, state FROM sessions WHERE parent_id IN (");
            let params: Vec<Value> = parents.iter().map(blob).collect();
            for i in 0..params.len() {
                sql.push_str(if i == 0 { "?" } else { ",?" });
            }
            sql.push(')');
            let found = query_rows(conn, &sql, params, |row| {
                let id: Vec<u8> = row.get(0)?;
                let state: String = row.get(1)?;
                let id = <[u8; 16]>::try_from(id.as_slice())
                    .map_err(|_| StoreError::Corrupt("session id is not 16 bytes".into()))?;
                let tag = SessionStateTag::parse(&state).ok_or_else(|| {
                    StoreError::Corrupt(format!("unknown session state `{state}`"))
                })?;
                Ok((id, tag))
            })?;
            for (id, state) in found {
                if !seen.insert(id) {
                    continue;
                }
                if out.len() >= limit {
                    return Ok((out, true));
                }
                out.push(TreeNode {
                    id: SessionId::from_uuid(Uuid::from_bytes(id)),
                    state,
                    depth,
                });
                next.push(id);
            }
        }
        level = next;
    }
    Ok((out, false))
}

/// The accepted restart continuation still in flight, if any.
pub fn restart_turn(conn: &Connection, session: SessionId) -> Result<Option<TurnId>> {
    query_opt(
        conn,
        "SELECT turn_id FROM session_restart_turns WHERE session_id = ?1",
        vec![blob(session.as_bytes())],
        |row| {
            let bytes: Vec<u8> = row.get(0)?;
            let bytes = bytes
                .try_into()
                .map_err(|_| StoreError::Corrupt("restart turn id is not 16 bytes".into()))?;
            Ok(TurnId::from_uuid(Uuid::from_bytes(bytes)))
        },
    )
}
