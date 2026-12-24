//! Read helpers for the `plugins` catalog and `plugin_selections` tables.

use fleet_core::event::clip_chars;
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

pub(crate) fn revoke_pending(conn: &Connection, project: ProjectId, next: &str) -> Result<()> {
    let mut removed = conn.prepare_cached(
        "SELECT item.value->>'id' FROM plugin_selections p, json_each(p.data,'$.selection.extensions') item
         WHERE p.scope='project' AND p.scope_id=?1
         EXCEPT SELECT value->>'id' FROM json_each(?2,'$.selection.extensions')")?;
    let mut ids = removed.query(rusqlite::params![project.as_bytes(), next])?;
    while let Some(row) = ids.next()? {
        conn.prepare_cached(
            "UPDATE plugin_selections AS pending SET data=json_remove(pending.data, copy.fullkey)
             FROM (SELECT p.scope_id, item.fullkey FROM plugin_selections p, json_each(p.data,'$.selection.extensions') item
                   WHERE p.scope='session' AND NOT EXISTS(SELECT 1 FROM sessions WHERE id=p.scope_id)
                   AND item.value->>'inherited_from'=?1 AND item.value->>'id'=?2) copy
             WHERE pending.scope='session' AND pending.scope_id=copy.scope_id")?
            .execute(rusqlite::params![project.to_string(), row.get::<_, String>(0)?])?;
    }
    Ok(())
}

fn visit_approvals(
    conn: &Connection,
    mut visit: impl FnMut(ApprovalRow, Option<ProjectId>),
) -> Result<()> {
    let catalog: std::collections::HashMap<_, _> = list(conn)?
        .into_iter()
        .map(|entry| (entry.name.clone(), entry))
        .collect();
    let mut stmt = conn.prepare_cached(
        "SELECT p.scope, p.scope_id, p.data, s.project_id,
         CASE WHEN p.scope='project' THEN 'project ' || pr.slug ELSE
         coalesce('project ' || pr.slug || ' · ', '') || 'session ' || (s.data->>'title') END
         FROM plugin_selections p
         LEFT JOIN sessions s ON p.scope='session' AND s.id=p.scope_id
         LEFT JOIN projects pr ON pr.id=CASE WHEN p.scope='project' THEN p.scope_id ELSE s.project_id END
         WHERE json_array_length(p.data,'$.selection.extensions') > 0 AND
         (s.id IS NOT NULL OR (p.scope='project' AND pr.id IS NOT NULL))")?;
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
            let enabled = selection.is_enabled(&approval.id);
            if (matches!(scope, ApprovalScope::Project(_)) || enabled)
                && catalog
                    .get(&approval.id)
                    .is_some_and(|entry| approval.matches(entry))
            {
                let key = ApprovalKey {
                    scope,
                    id: approval.id.clone(),
                    generation,
                };
                let label = clip_chars(&row.get::<_, String>(4)?, 512);
                let scope_label = match scope {
                    ApprovalScope::Session(id) => format!("{label} {id}"),
                    ApprovalScope::Project(_) => label,
                };
                let requester = None;
                visit(
                    ApprovalRow {
                        key,
                        approval,
                        enabled,
                        scope_label,
                        requester,
                    },
                    project,
                );
            }
        }
    }
    Ok(())
}

pub fn approvals(conn: &Connection, after: Option<&ApprovalCursor>) -> Result<ApprovalPage> {
    let snapshot = conn.unchecked_transaction()?;
    let mut page = ApprovalPage::default();
    let mut rows = std::collections::BTreeMap::new();
    visit_approvals(&snapshot, |row, _| {
        page.unseen += usize::from(!row.approval.stamp.seen);
        let key = (
            row.approval.stamp.changed_at,
            row.key.scope,
            row.key.id.clone(),
        );
        if after.is_none_or(|cursor| &key < cursor) {
            rows.insert(key, row);
            if rows.len() > 33 {
                rows.pop_first();
            }
        }
    })?;
    let mut bytes = 0;
    let mut last = None;
    for (key, mut row) in rows.into_iter().rev() {
        if let Some(session) = row.approval.stamp.session {
            row.requester = query_opt(
                &snapshot,
                "SELECT data->>'title' FROM sessions WHERE id=?1",
                vec![blob(session.as_bytes())],
                |row| Ok(clip_chars(&row.get::<_, String>(0)?, 512)),
            )?;
        }
        let json = serde_json::to_vec(&row)?.len();
        bytes += json.max(rmp_serde::to_vec_named(&row)?.len()) + 1;
        if page.rows.len() == 32 || (bytes > 64 * 1024 && !page.rows.is_empty()) {
            page.next = last;
            break;
        }
        page.rows.push(row);
        last = Some(key);
    }
    Ok(page)
}

pub fn session_approval_count(conn: &Connection, project: ProjectId, id: &str) -> Result<usize> {
    let snapshot = conn.unchecked_transaction()?;
    let mut count = 0;
    visit_approvals(&snapshot, |row, owner| {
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
