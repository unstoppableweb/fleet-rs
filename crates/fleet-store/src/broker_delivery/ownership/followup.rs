use fleet_core::event::{Item, ItemBody, Notice, Severity};
use fleet_core::{ItemId, SessionId};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use crate::Result;
use crate::broker_delivery::refused;

pub(in crate::broker_delivery) fn hold(
    conn: &Connection,
    id: Uuid,
    sender: SessionId,
    target: SessionId,
) -> Result<()> {
    let changed = conn
        .prepare_cached(
            "INSERT INTO broker_delivery_owner_operations
             (operation_id, session_id, session_incarnation, followup_target, kind, outcome)
         SELECT ?1, owner.session_id, owner.session_incarnation, ?3, 'held_followup', 'held'
         FROM broker_delivery_turn_owners AS owner WHERE owner.session_id = ?2",
        )?
        .execute(params![id, sender.as_uuid(), target.as_uuid()])?;
    if changed != 1 {
        return Err(refused("followup_sender_stale"));
    }
    Ok(())
}

pub(in crate::broker_delivery) fn discard(conn: &Connection, id: Uuid) -> Result<()> {
    conn.prepare_cached(
        "UPDATE broker_delivery_owner_operations SET outcome = 'not_held'
         WHERE operation_id = ?1 AND kind = 'held_followup' AND outcome = 'held'",
    )?
    .execute([id])?;
    Ok(())
}

pub(in crate::broker_delivery) fn admit(
    conn: &Connection,
    target: SessionId,
    ids: &[Uuid],
) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let mut claim = conn.prepare_cached(
        "UPDATE broker_delivery_owner_operations SET outcome = 'admitted'
         WHERE operation_id = ?1 AND followup_target = ?2 AND kind = 'held_followup'
           AND outcome = 'held'",
    )?;
    for id in ids {
        if claim.execute(params![id, target.as_uuid()])? != 1 {
            return Err(refused("followup_stale"));
        }
    }
    Ok(())
}

pub(in crate::broker_delivery) fn pending(conn: &Connection, limit: u32) -> Result<Vec<Uuid>> {
    let mut page = conn.prepare_cached(
        "SELECT operation_id FROM broker_delivery_owner_operations
         WHERE kind = 'held_followup' AND outcome = 'held' ORDER BY sequence LIMIT ?1",
    )?;
    let rows = page.query_map([limit], |row| row.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// The follow-ups for `target` with an id up to `until` (they grow with time)
/// that its harness did not take.
pub fn held(conn: &Connection, target: SessionId, until: Uuid) -> Result<Vec<Uuid>> {
    let mut rows = conn.prepare_cached(
        "SELECT operation_id FROM broker_delivery_owner_operations
         WHERE followup_target = ?1 AND kind = 'held_followup' AND outcome = 'held'
           AND operation_id <= ?2 ORDER BY operation_id",
    )?;
    let rows = rows.query_map(params![target.as_uuid(), until], |row| row.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(in crate::broker_delivery) fn pending_for(
    conn: &Connection,
    target: SessionId,
) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM broker_delivery_owner_operations
         WHERE followup_target = ?1 AND kind = 'held_followup' AND outcome = 'held')",
        )?
        .query_row([target.as_uuid()], |row| row.get(0))?)
}

pub(in crate::broker_delivery) fn recover(
    conn: &Connection,
    id: Uuid,
    restarted: bool,
) -> Result<Option<(SessionId, Item)>> {
    let entry = conn
        .prepare_cached(
            "UPDATE broker_delivery_owner_operations
         SET outcome = CASE WHEN EXISTS (
             SELECT 1 FROM broker_delivery_turn_owners AS sender
             WHERE sender.session_id = broker_delivery_owner_operations.session_id
               AND sender.session_incarnation = broker_delivery_owner_operations.session_incarnation
         ) THEN 'requires_new_request' ELSE 'sender_deleted' END
         WHERE operation_id = ?1 AND kind = 'held_followup' AND outcome = 'held'
         RETURNING session_id, followup_target, outcome = 'requires_new_request'",
        )?
        .query_row([id], |row| {
            Ok((
                SessionId::from_uuid(row.get(0)?),
                SessionId::from_uuid(row.get(1)?),
                row.get(2)?,
            ))
        })
        .optional()?;
    let Some((sender, target, true)) = entry else {
        return Ok(None);
    };
    let notice = Notice {
        severity: Severity::Warning,
        code: "followup_requires_new_request".into(),
        message: if restarted {
            format!(
                "Follow-up {id} to {target} was not admitted before restart. Send a new request to continue."
            )
        } else {
            format!("Follow-up {id} to {target} was not sent. Send a new request to continue.")
        },
        limit: None,
        compaction: None,
    };
    Ok(Some((
        sender,
        Item {
            created_at: None,
            source: None,
            id: ItemId::from_uuid(id),
            turn: None,
            body: ItemBody::Notice(notice),
            native_id: None,
            parent: None,
            order: None,
            hosted_message_id: None,
        },
    )))
}
