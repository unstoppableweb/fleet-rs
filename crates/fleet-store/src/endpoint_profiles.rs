//! Read helpers for the `endpoint_profiles` table.

use fleet_core::EndpointId;
use fleet_core::endpoint::EndpointProfile;
use rusqlite::types::Value;
use rusqlite::{Connection, params_from_iter};

use crate::error::Result;
use crate::page::{Page, Paged};
use crate::repo::{IdBytes, after_id, blob, id_paged, json_col, query_opt};

/// Fetches a profile by id.
pub fn get(conn: &Connection, id: EndpointId) -> Result<Option<EndpointProfile>> {
    query_opt(
        conn,
        "SELECT data FROM endpoint_profiles WHERE id = ?1",
        vec![blob(id.as_bytes())],
        |row| json_col(row, 0),
    )
}

/// Fetches a profile by its unique name.
pub fn get_by_name(conn: &Connection, name: &str) -> Result<Option<EndpointProfile>> {
    query_opt(
        conn,
        "SELECT data FROM endpoint_profiles WHERE name = ?1",
        vec![Value::Text(name.to_owned())],
        |row| json_col(row, 0),
    )
}

/// Lists readable profiles in creation order, skipping malformed rows.
pub fn list(conn: &Connection, page: &Page) -> Result<Paged<EndpointProfile>> {
    let (sql, after) = if page.after.is_some() {
        (
            "SELECT id, data FROM endpoint_profiles WHERE id > ?1 ORDER BY id",
            Some(blob(&after_id(page)?)),
        )
    } else {
        ("SELECT id, data FROM endpoint_profiles ORDER BY id", None)
    };
    let mut stmt = conn.prepare_cached(sql)?;
    let mut scan = stmt.query(params_from_iter(after))?;
    let limit = page.clamped_limit() as usize + 1;
    let mut rows = Vec::with_capacity(limit);
    while rows.len() < limit {
        let Some(row) = scan.next()? else { break };
        let Ok(id) = row.get::<_, IdBytes>(0) else {
            tracing::warn!("ignoring a stored endpoint profile with an unreadable ID");
            continue;
        };
        let profile = if let Ok(profile) = json_col(row, 1) {
            Some(profile)
        } else {
            tracing::warn!("ignoring an unreadable stored endpoint profile");
            None
        };
        rows.push((id, profile));
    }
    let paged = id_paged(rows, page, |(id, _)| id);
    Ok(Paged {
        rows: paged
            .rows
            .into_iter()
            .filter_map(|(_, profile)| profile)
            .collect(),
        next: paged.next,
    })
}
