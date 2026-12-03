//! Read helpers for the `worktree_groups` table (migration 0017).

use fleet_core::{ProjectId, WorktreeGroup, WorktreeGroupId};
use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::Result;
use crate::repo::{blob, json_col, query_opt, query_rows};

/// Lists one project's groups in persisted order, then id.
pub fn list(conn: &Connection, project: ProjectId) -> Result<Vec<WorktreeGroup>> {
    query_rows(
        conn,
        "SELECT data FROM worktree_groups WHERE project_id = ?1 ORDER BY sort_key, id",
        vec![blob(project.as_bytes())],
        |row| json_col(row, 0),
    )
}

/// Lists every group's row in daemon boot order: project, sort key, then id.
pub fn list_all(conn: &Connection) -> Result<Vec<WorktreeGroup>> {
    query_rows(
        conn,
        "SELECT data FROM worktree_groups ORDER BY project_id, sort_key, id",
        Vec::new(),
        |row| json_col(row, 0),
    )
}

/// Fetches a worktree group by id.
pub fn get(conn: &Connection, id: WorktreeGroupId) -> Result<Option<WorktreeGroup>> {
    query_opt(
        conn,
        "SELECT data FROM worktree_groups WHERE id = ?1",
        vec![Value::Text(id.to_string())],
        |row| json_col(row, 0),
    )
}
