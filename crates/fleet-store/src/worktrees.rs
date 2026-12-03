//! Read helpers for the `worktrees` table.

use std::path::PathBuf;

use fleet_core::model::Worktree;
use fleet_core::{ProjectId, WorktreeId};
use rusqlite::Connection;
use rusqlite::types::Value;
use uuid::Uuid;

use crate::error::{Result, StoreError};
use crate::page::{Cursor, Page, Paged};
use crate::repo::{after_order, blob, json_col, query_opt, query_rows};

/// Cursor positioned after `worktree` in its project's persisted order.
#[must_use]
pub fn cursor_of(worktree: &Worktree) -> Cursor {
    Cursor::from_order(
        worktree.rank.unwrap_or(worktree.created_at.as_millis()),
        worktree.id.as_bytes(),
    )
}

/// Fetches a worktree by id.
pub fn get(conn: &Connection, id: WorktreeId) -> Result<Option<Worktree>> {
    query_opt(
        conn,
        "SELECT data FROM worktrees WHERE id = ?1",
        vec![blob(id.as_bytes())],
        |row| json_col(row, 0),
    )
}

/// Fetches a project's worktree by slug.
pub fn get_by_slug(conn: &Connection, project: ProjectId, slug: &str) -> Result<Option<Worktree>> {
    query_opt(
        conn,
        "SELECT data FROM worktrees WHERE project_id = ?1 AND slug = ?2",
        vec![blob(project.as_bytes()), Value::Text(slug.to_owned())],
        |row| json_col(row, 0),
    )
}

/// Lists a project's worktrees in user order (`rank` or creation time), then
/// id; only the pinned ones with `pinned` (filtered before the page limit,
/// through the `worktrees_pinned` index).
pub fn list_by_project(
    conn: &Connection,
    project: ProjectId,
    page: &Page,
    pinned: bool,
) -> Result<Paged<Worktree>> {
    let (key, id) = after_order(page)?;
    let rows = query_rows(
        conn,
        if pinned {
            "SELECT data FROM worktrees INDEXED BY worktrees_pinned \
             WHERE project_id = ?1 AND (sort_key, id) > (?2, ?3) \
             AND json_extract(data, '$.pinned') = 1 ORDER BY sort_key, id LIMIT ?4"
        } else {
            "SELECT data FROM worktrees WHERE project_id = ?1 AND (sort_key, id) > (?2, ?3) \
             ORDER BY sort_key, id LIMIT ?4"
        },
        vec![
            blob(project.as_bytes()),
            Value::Integer(key),
            blob(&id),
            Value::Integer(i64::from(page.clamped_limit()) + 1),
        ],
        |row| json_col::<Worktree>(row, 0),
    )?;
    Ok(Paged::from_overfetched(
        rows,
        page.clamped_limit(),
        cursor_of,
    ))
}

/// Where an attached worktree keeps its git state in the user's repository,
/// as recorded by [`WriteCmd::SetWorktreeGit`](crate::WriteCmd).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitAttachment {
    /// The attached worktree.
    pub id: WorktreeId,
    /// Canonical git common dir of the user's repository.
    pub common: PathBuf,
    /// Admin dir name under `<common>/worktrees/`, or `.` for the main
    /// checkout.
    pub admin: String,
}

/// The recorded git state locations of a project's attached worktrees. An
/// attached worktree without a record (written before migration 0009, or
/// never resolved) is simply absent.
pub fn git_attachments(conn: &Connection, project: ProjectId) -> Result<Vec<GitAttachment>> {
    query_rows(
        conn,
        "SELECT id, git_common, git_admin FROM worktrees \
         WHERE project_id = ?1 AND origin = 'attached' AND git_common IS NOT NULL \
         AND git_admin IS NOT NULL",
        vec![blob(project.as_bytes())],
        |row| {
            let id: Vec<u8> = row.get(0)?;
            let id = <[u8; 16]>::try_from(id.as_slice())
                .map_err(|_| StoreError::Corrupt("worktree id is not 16 bytes".into()))?;
            Ok(GitAttachment {
                id: WorktreeId::from_uuid(Uuid::from_bytes(id)),
                common: PathBuf::from(row.get::<_, String>(1)?),
                admin: row.get(2)?,
            })
        },
    )
}
