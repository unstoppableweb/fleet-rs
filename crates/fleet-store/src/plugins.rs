//! Read helpers for the `plugins` catalog and `plugin_selections` tables.

use std::collections::{BTreeSet, VecDeque};

use fleet_core::plugins::{
    ApprovalKey, ApprovalPage, ApprovalRow, ApprovalScope, PluginEntry, SelectionRecord,
};
use fleet_core::source::clean_label_with_limit;
use fleet_core::{ProjectId, SessionId};
use rusqlite::Connection;
use rusqlite::types::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::error::{Result, StoreError};
use crate::repo::{blob, fixed_json_col, query_opt, query_rows};
use crate::types::SelectionScope;

pub const MAX_EXTENSION_STATE: usize = 1024 * 1024;

#[derive(Clone, Default)]
pub struct ExtensionState {
    pub id: Option<[u8; 16]>,
    pub revision: i64,
    pub data: Vec<u8>,
}

impl std::fmt::Debug for ExtensionState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ExtensionState(<redacted>)")
    }
}

pub fn extension_state(
    conn: &Connection,
    session: SessionId,
    plugin: &str,
) -> Result<Option<ExtensionState>> {
    query_opt(
        conn,
        "SELECT revision, CASE WHEN version=1 AND typeof(data)='blob' AND length(data)<=?3
         AND length(digest)=32 THEN data END, CASE WHEN length(digest)=32 THEN digest END,
         CASE WHEN length(mark)=16 THEN mark END
         FROM extension_state WHERE session=?1 AND plugin=?2",
        vec![
            blob(session.as_bytes()),
            Value::Text(plugin.to_owned()),
            Value::Integer(i64::try_from(MAX_EXTENSION_STATE).unwrap_or_default()),
        ],
        |row| {
            let revision = row.get(0)?;
            let id: Option<[u8; 16]> = row.get(3)?;
            let data: Option<Vec<u8>> = row.get(1)?;
            if let Some(data) = data
                && id.is_some()
                && revision > 0
                && Sha256::digest(&data)[..] == row.get::<_, [u8; 32]>(2)?
            {
                return Ok(ExtensionState { id, revision, data });
            }
            Err(StoreError::Corrupt("invalid extension state".into()))
        },
    )
}

pub fn check_plugin_removal(conn: &Connection, plugin: &str) -> Result<()> {
    let count = conn.query_row(
        "SELECT count(*) FROM extension_state WHERE plugin=?1",
        [plugin],
        |row| row.get::<_, i64>(0),
    )?;
    if count > 0 {
        return Err(StoreError::SavedLists {
            plugin: plugin.to_owned(),
            count,
        });
    }
    Ok(())
}

const CATALOG_DECODE_MESSAGE: &str = "cannot decode the plugin catalog entry (internal)";

/// Fetches a catalog plugin by name.
pub fn get(conn: &Connection, name: &str) -> Result<Option<PluginEntry>> {
    query_opt(
        conn,
        "SELECT data FROM plugins WHERE name = ?1",
        vec![Value::Text(name.to_owned())],
        |row| fixed_json_col(row, 0, CATALOG_DECODE_MESSAGE),
    )
}

/// `None` for a row that does not decode; every other error stays an error.
pub fn readable<T>(row: Result<T>) -> Result<Option<T>> {
    match row {
        Err(StoreError::Serde(_) | StoreError::Corrupt(_)) => Ok(None),
        row => row.map(Some),
    }
}

/// Every readable catalog plugin, ordered by name. The catalog is small (a
/// handful of plugins), so it is not paged.
pub fn list(conn: &Connection) -> Result<Vec<PluginEntry>> {
    Ok(catalog(conn)?.0)
}

/// [`list`] and the names of the unreadable plugins.
pub fn catalog(conn: &Connection) -> Result<(Vec<PluginEntry>, BTreeSet<String>)> {
    let mut unreadable = BTreeSet::new();
    let sql = "SELECT data, name FROM plugins ORDER BY name";
    let entries = query_rows(conn, sql, Vec::new(), |row| {
        let entry = readable(fixed_json_col(row, 0, CATALOG_DECODE_MESSAGE))?;
        if entry.is_none() {
            unreadable.insert(row.get(1)?);
        }
        Ok(entry)
    })?;
    Ok((entries.into_iter().flatten().collect(), unreadable))
}

pub(crate) fn register_selection_check(conn: &Connection) -> Result<()> {
    use rusqlite::functions::FunctionFlags;

    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DIRECTONLY;
    conn.create_scalar_function("selection_decodes", 1, flags, |ctx| {
        Ok(ctx
            .get_raw(0)
            .as_str()
            .is_ok_and(|text| serde_json::from_str::<SelectionRecord>(text).is_ok()))
    })?;
    Ok(())
}

pub(crate) fn revoke_pending(
    conn: &Connection,
    project: ProjectId,
    next: &str,
) -> Result<Vec<SessionId>> {
    let mut affected = Vec::new();
    let mut removed = conn.prepare_cached(
        "SELECT item.value->>'id', item.value->>'mode', item.value->>'digest', item.value->>'grants'
         FROM plugin_selections p, json_each(p.data,'$.selection.extensions') item
         WHERE p.scope='project' AND p.scope_id=?1
         EXCEPT SELECT value->>'id', value->>'mode', value->>'digest', value->>'grants'
         FROM json_each(?2,'$.selection.extensions')")?;
    let mut ids = removed.query(rusqlite::params![project.as_bytes(), next])?;
    while let Some(row) = ids.next()? {
        let mut update = conn.prepare_cached(
            "UPDATE plugin_selections AS pending SET data=json_set(json_remove(pending.data, copy.fullkey),
                '$.generation', coalesce(pending.data->>'generation',0)+1)
             FROM (SELECT p.scope_id, item.fullkey FROM plugin_selections p,
                   json_each(CASE WHEN json_valid(p.data) AND selection_decodes(p.data) THEN p.data END,
                             '$.selection.extensions') item
                   WHERE p.scope='session' AND instr(p.data,'pending_from')
                   AND item.value->>'pending_from'=?1 AND item.value->>'id'=?2) copy
             WHERE pending.scope='session' AND pending.scope_id=copy.scope_id RETURNING scope_id")?;
        let id: String = row.get(0)?;
        let mut changed = update.query(rusqlite::params![project.to_string(), id])?;
        while let Some(session) = changed.next()? {
            affected.push(SessionId::from_uuid(Uuid::from_bytes(session.get(0)?)));
        }
    }
    affected.sort_unstable();
    affected.dedup();
    Ok(affected)
}

type Counts = std::collections::HashMap<(ProjectId, String), (usize, usize, usize)>;

fn visit_approvals(
    conn: &Connection,
    check: impl Fn() -> Result<()>,
    mut visit: impl FnMut(ApprovalRow, Option<ProjectId>) -> Result<()>,
) -> Result<(usize, Vec<String>)> {
    check()?;
    let mut stale_count = 0;
    let mut stale_labels = Vec::new();
    let catalog: std::collections::HashMap<_, _> = list(conn)?
        .into_iter()
        .map(|entry| (entry.name.clone(), entry))
        .collect();
    let mut stmt = conn.prepare_cached(
        "SELECT p.scope, p.scope_id, p.data, s.project_id,
         CASE WHEN p.scope='project' THEN 'project ' || pr.slug ELSE
         coalesce('project ' || pr.slug || ' · ', '') || 'session' END, s.data->>'title'
         FROM plugin_selections p
         LEFT JOIN sessions s ON p.scope='session' AND s.id=p.scope_id
         LEFT JOIN projects pr ON pr.id=CASE WHEN p.scope='project' THEN p.scope_id ELSE s.project_id END
         WHERE json_array_length(p.data,'$.selection.extensions') > 0 AND
         (s.id IS NOT NULL OR (p.scope='project' AND pr.id IS NOT NULL))")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        check()?;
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
        } = selection_col(row, 2)?;
        for approval in std::mem::take(&mut selection.extensions) {
            if approval.stale {
                stale_count += 1;
                if stale_labels.len() == 5 {
                    continue;
                }
            }
            let enabled = selection.is_enabled(&approval.id);
            let entry = catalog.get(&approval.id);
            if approval.stale || entry.is_some_and(|entry| approval.matches(entry)) {
                let key = ApprovalKey {
                    scope,
                    id: approval.id.clone(),
                    generation,
                };
                let label = clean_label_with_limit(&row.get::<_, String>(4)?, 512);
                let scope_label = match scope {
                    ApprovalScope::Session(id) => {
                        let title = clean_label_with_limit(&row.get::<_, String>(5)?, 512);
                        format!("{label} {title:?} {id}")
                    }
                    ApprovalScope::Project(id) if approval.stale => format!("{label} {id}"),
                    ApprovalScope::Project(_) => label.into(),
                };
                if approval.stale {
                    let name =
                        clean_label_with_limit(&approval.id, fleet_core::plugins::MAX_NAME_LEN);
                    let mode = approval.mode.as_str();
                    stale_labels.push(format!("{name} ({mode}) · {scope_label}"));
                    continue;
                }
                visit(
                    ApprovalRow {
                        key,
                        approval,
                        enabled,
                        scope_label,
                        requester: None,
                        session_copies: None,
                    },
                    project,
                )?;
            }
        }
    }
    Ok((stale_count, stale_labels))
}

fn count(counts: &mut Counts, row: &ApprovalRow, owner: Option<ProjectId>) {
    if let Some(owner) = owner {
        let (on, off, pending) = counts.entry((owner, row.key.id.to_string())).or_default();
        *on += usize::from(row.enabled);
        *off += usize::from(!row.enabled);
        *pending += usize::from(row.approval.stamp.pending_from.is_some());
    }
}

fn check_limit(found: usize, limit: usize, unit: &str) -> Result<()> {
    if found > limit {
        return Err(StoreError::Exhausted(format!(
            "Approval list limit: {limit} {unit}. Found at least {found} {unit}. \
             `fleet project plugins <project> --disable-extension <id>` removes the project approval and \
             pending copies, not ready copies. `fleet plugin rm <name>` removes the plugin and its approvals everywhere."
        )));
    }
    Ok(())
}

pub fn approvals(conn: &Connection, check: impl Fn() -> Result<()>) -> Result<VecDeque<Box<[u8]>>> {
    const MAX_ROWS: usize = 16_384;
    const MAX_BYTES: usize = 16 * 1024 * 1024;
    let snapshot = conn.unchecked_transaction()?;
    let mut page = ApprovalPage::default();
    let mut totals = (0, 0);
    let mut rows = std::collections::BTreeMap::new();
    let mut counts = Counts::new();
    let mut found = 0;
    let mut bytes = 0;
    let (stale_count, labels) = visit_approvals(&snapshot, &check, |mut row, owner| {
        found += 1;
        if found > MAX_ROWS || bytes > MAX_BYTES {
            return Ok(());
        }
        count(&mut counts, &row, owner);
        if matches!(row.key.scope, ApprovalScope::Session(_)) {
            totals.0 += usize::from(row.enabled);
            totals.1 += usize::from(!row.enabled);
        }
        page.unseen += usize::from(!row.approval.stamp.seen);
        let id = row.key.id.clone();
        let key = (row.approval.stamp.changed_at, row.key.scope, id);
        if let Some(session) = row.approval.stamp.session {
            row.requester = query_opt(
                &snapshot,
                "SELECT data->>'title' FROM sessions WHERE id=?1",
                vec![blob(session.as_bytes())],
                |row| Ok(clean_label_with_limit(&row.get::<_, String>(0)?, 512).into()),
            )?;
        }
        let len = serde_json::to_vec(&row)?.len();
        bytes += len;
        rows.insert(key, (row, len));
        Ok(())
    })?;
    check_limit(found, MAX_ROWS, "rows")?;
    check_limit(bytes, MAX_BYTES, "bytes")?;
    drop(snapshot);
    page.session_totals = Some(totals);
    page.stale_count = Some(stale_count);
    page.stale_labels = labels;
    let mut pages = VecDeque::new();
    let mut encoded = 0;
    let mut save = |page: &ApprovalPage| -> Result<()> {
        let data = serde_json::to_vec(page)?;
        encoded += data.len().max(rmp_serde::to_vec_named(page)?.len());
        check_limit(encoded, MAX_BYTES, "bytes")?;
        pages.push_back(data.into_boxed_slice());
        Ok(())
    };
    let mut used = 0;
    for (mut row, mut len) in rows.into_values().rev() {
        check()?;
        if let ApprovalScope::Project(project) = row.key.scope {
            row.session_copies = Some(copy_summary(&counts, project, &row.key.id, true));
            len = serde_json::to_vec(&row)?.len();
        }
        let size = len.max(rmp_serde::to_vec_named(&row)?.len()) + 1;
        check_limit(size, 64 * 1024, "bytes per row")?;
        if page.rows.len() == 32 || used + size > 64 * 1024 {
            if let Some(last) = page.rows.last() {
                page.next = Some((
                    last.approval.stamp.changed_at,
                    last.key.scope,
                    Uuid::now_v7().to_string().into(),
                ));
            }
            save(&page)?;
            page.rows.clear();
            page.next = None;
            used = 0;
        }
        used += size;
        page.rows.push(row);
    }
    save(&page)?;
    Ok(pages)
}

pub fn summary(counts: &Counts, project: ProjectId, id: &str) -> String {
    copy_summary(counts, project, id, false)
}

fn copy_summary(counts: &Counts, project: ProjectId, id: &str, include_pending: bool) -> String {
    let key = (project, id.to_owned());
    let (on, off, pending) = counts.get(&key).copied().unwrap_or_default();
    if include_pending && pending > 0 {
        format!("{on} on, {off} off ({pending} pending)")
    } else {
        format!("{on} on, {off} off")
    }
}

pub fn session_approval_counts(conn: &Connection) -> Result<Counts> {
    let snapshot = conn.unchecked_transaction()?;
    let mut counts = Counts::new();
    visit_approvals(
        &snapshot,
        || Ok(()),
        |row, owner| {
            count(&mut counts, &row, owner);
            Ok(())
        },
    )?;
    Ok(counts)
}

fn selection_col(row: &rusqlite::Row<'_>, index: usize) -> Result<SelectionRecord> {
    fixed_json_col(row, index, "cannot decode the plugin selection (internal)")
}

/// The stored selection of `scope`, if one was ever set.
pub fn selection(conn: &Connection, scope: SelectionScope) -> Result<Option<SelectionRecord>> {
    query_opt(
        conn,
        "SELECT data FROM plugin_selections WHERE scope = ?1 AND scope_id = ?2",
        vec![Value::Text(scope.tag().to_owned()), blob(&scope.id_bytes())],
        |row| selection_col(row, 0),
    )
}

type SelectionRow = (String, [u8; 16], SelectionRecord);

/// Every stored selection of the given kind with the plugins it enables
/// (used to scrub a removed plugin out of all selections).
pub fn selections(conn: &Connection) -> Result<Vec<(String, [u8; 16], SelectionRecord)>> {
    selections_for(conn, false)
}

/// [`selections`]; the daemon `start` skips and logs each unreadable one.
pub fn selections_for(conn: &Connection, start: bool) -> Result<Vec<SelectionRow>> {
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
            let record = selection_col(row, 2);
            if start && record.is_err() {
                tracing::warn!(%scope, id = %Uuid::from_bytes(id), "unreadable plugin selection");
                return Ok(None);
            }
            Ok(Some((scope, id, record?)))
        },
    )
    .map(|rows| rows.into_iter().flatten().collect())
}
