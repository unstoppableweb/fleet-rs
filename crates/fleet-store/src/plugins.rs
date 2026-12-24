//! Read helpers for the `plugins` catalog and `plugin_selections` tables.

use fleet_core::plugins::{
    ApprovalCursor, ApprovalKey, ApprovalPage, ApprovalRow, ApprovalScope, PluginEntry,
    SelectionRecord,
};
use fleet_core::{ProjectId, SessionId};
use rusqlite::Connection;
use rusqlite::types::Value;
use uuid::Uuid;

use crate::error::Result;
use crate::repo::{blob, json_col, query_opt, query_rows};
use crate::types::SelectionScope;

/// Fetches a catalog plugin by name.
pub fn get(conn: &Connection, name: &str) -> Result<Option<PluginEntry>> {
    query_opt(
        conn,
        "SELECT data FROM plugins WHERE name = ?1",
        vec![Value::Text(name.to_owned())],
        |row| json_col(row, 0),
    )
}

/// Every catalog plugin, ordered by name. The catalog is small (a handful of
/// plugins), so it is not paged.
pub fn list(conn: &Connection) -> Result<Vec<PluginEntry>> {
    query_rows(
        conn,
        "SELECT data FROM plugins ORDER BY name",
        Vec::new(),
        |row| json_col::<PluginEntry>(row, 0),
    )
}

fn visit_approvals(
    conn: &Connection,
    mut visit: impl FnMut(ApprovalRow, Option<ProjectId>),
) -> Result<()> {
    let snapshot = conn.unchecked_transaction()?;
    let catalog: std::collections::HashMap<_, _> = list(&snapshot)?
        .into_iter()
        .map(|entry| (entry.name.clone(), entry))
        .collect();
    let mut stmt = snapshot.prepare_cached(
        "SELECT p.scope, p.scope_id, p.data, s.project_id FROM plugin_selections p
         LEFT JOIN sessions s ON p.scope='session' AND s.id=p.scope_id
         WHERE json_array_length(p.data,'$.selection.extensions') > 0 AND
         (s.id IS NOT NULL OR (p.scope='project' AND EXISTS(SELECT 1 FROM projects WHERE id=p.scope_id)))")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let id = Uuid::from_bytes(row.get(1)?);
        let project = row
            .get::<_, Option<[u8; 16]>>(3)?
            .map(|bytes| ProjectId::from_uuid(Uuid::from_bytes(bytes)));
        let scope = if row.get::<_, String>(0)? == "session" {
            ApprovalScope::Session(SessionId::from_uuid(id))
        } else {
            ApprovalScope::Project(ProjectId::from_uuid(id))
        };
        let SelectionRecord {
            mut selection,
            generation,
        } = json_col(row, 2)?;
        for approval in std::mem::take(&mut selection.extensions) {
            if (matches!(scope, ApprovalScope::Project(_)) || selection.is_enabled(&approval.id))
                && catalog
                    .get(&approval.id)
                    .is_some_and(|entry| approval.matches(entry))
            {
                let key = ApprovalKey {
                    scope,
                    id: approval.id.clone(),
                    generation,
                };
                visit(ApprovalRow { key, approval }, project);
            }
        }
    }
    Ok(())
}

pub fn approvals(conn: &Connection, after: Option<&ApprovalCursor>) -> Result<ApprovalPage> {
    let mut page = ApprovalPage::default();
    let mut rows = std::collections::BTreeMap::new();
    visit_approvals(conn, |row, _| {
        page.unseen += usize::from(!row.approval.stamp.seen);
        let key = (
            row.approval.stamp.changed_at,
            row.key.scope,
            row.key.id.clone(),
        );
        if after.is_none_or(|cursor| &key < cursor) {
            rows.insert(key, row);
            if rows.len() > 32 {
                rows.pop_first();
                page.next = rows.first_key_value().map(|(key, _)| key.clone());
            }
        }
    })?;
    page.rows = rows.into_values().rev().collect();
    Ok(page)
}

pub fn session_approval_count(conn: &Connection, project: ProjectId, id: &str) -> Result<usize> {
    let mut count = 0;
    visit_approvals(conn, |row, owner| {
        if owner == Some(project) && row.key.id == id {
            count += 1;
        }
    })?;
    Ok(count)
}

/// The stored selection of `scope`, if one was ever set.
pub fn selection(conn: &Connection, scope: SelectionScope) -> Result<Option<SelectionRecord>> {
    query_opt(
        conn,
        "SELECT data FROM plugin_selections WHERE scope = ?1 AND scope_id = ?2",
        vec![Value::Text(scope.tag().to_owned()), blob(&scope.id_bytes())],
        |row| json_col(row, 0),
    )
}

/// Every stored selection of the given kind with the plugins it enables
/// (used to scrub a removed plugin out of all selections).
pub fn selections(conn: &Connection) -> Result<Vec<(String, [u8; 16], SelectionRecord)>> {
    query_rows(
        conn,
        "SELECT scope, scope_id, data FROM plugin_selections",
        Vec::new(),
        |row| {
            let scope: String = row.get(0)?;
            let id: Vec<u8> = row.get(1)?;
            let id = <[u8; 16]>::try_from(id.as_slice()).map_err(|_| {
                crate::error::StoreError::Corrupt(
                    "plugin_selections.scope_id is not 16 bytes".into(),
                )
            })?;
            Ok((scope, id, json_col::<SelectionRecord>(row, 2)?))
        },
    )
}
