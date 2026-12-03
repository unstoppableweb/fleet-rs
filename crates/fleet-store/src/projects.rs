//! Read helpers for the `projects` table.

use fleet_core::ProjectId;
use fleet_core::model::Project;
use rusqlite::Connection;
use rusqlite::types::Value;

use crate::error::Result;
use crate::page::{Cursor, Page, Paged};
use crate::repo::{after_order, blob, json_col, query_opt, query_rows};

/// Cursor positioned after `project` in persisted project order.
#[must_use]
pub fn cursor_of(project: &Project) -> Cursor {
    Cursor::from_order(
        project.rank.unwrap_or(project.created_at.as_millis()),
        project.id.as_bytes(),
    )
}

/// Fetches a project by id.
pub fn get(conn: &Connection, id: ProjectId) -> Result<Option<Project>> {
    query_opt(
        conn,
        "SELECT data FROM projects WHERE id = ?1",
        vec![blob(id.as_bytes())],
        |row| json_col(row, 0),
    )
}

/// Fetches a project by its unique slug.
pub fn get_by_slug(conn: &Connection, slug: &str) -> Result<Option<Project>> {
    query_opt(
        conn,
        "SELECT data FROM projects WHERE slug = ?1",
        vec![Value::Text(slug.to_owned())],
        |row| json_col(row, 0),
    )
}

/// Lists projects in user order (`rank` or creation time), then id.
pub fn list(conn: &Connection, page: &Page) -> Result<Paged<Project>> {
    let (key, id) = after_order(page)?;
    let rows = query_rows(
        conn,
        "SELECT data FROM projects WHERE (sort_key, id) > (?1, ?2) \
         ORDER BY sort_key, id LIMIT ?3",
        vec![
            Value::Integer(key),
            blob(&id),
            Value::Integer(i64::from(page.clamped_limit()) + 1),
        ],
        |row| json_col::<Project>(row, 0),
    )?;
    Ok(Paged::from_overfetched(
        rows,
        page.clamped_limit(),
        cursor_of,
    ))
}
