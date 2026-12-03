use fleet_core::SessionId;
use rusqlite::{Connection, named_params, params};
use uuid::Uuid;

use crate::Result;
use crate::broker_delivery::{InputOwner, refused};

pub(in crate::broker_delivery) fn claim(
    conn: &Connection,
    operation: Uuid,
    session: SessionId,
    key: InputOwner,
) -> Result<bool> {
    let kind = "delete_session";
    let fingerprint = super::fingerprint((session, key))?;
    if let Some(matches) = super::operation_matches(conn, operation, kind, &fingerprint)? {
        return if matches {
            Ok(false)
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    let changed = conn
        .prepare_cached(
            "DELETE FROM broker_delivery_turn_owners
             WHERE session_id = :session AND session_incarnation = :incarnation
               AND revision = :revision AND life_id IS :life
               AND parent_id IS :parent AND parent_incarnation IS :parent_incarnation
               AND reservation_id IS :reservation AND generation IS :generation
               AND phase = 'idle' AND reopening = 0 AND slot_held = 0
               AND generation IS NULL AND turn_id IS NULL AND wait_id IS NULL
               AND dispatch_attempt IS NULL AND provider_fence_id IS NULL",
        )?
        .execute(named_params! {
            ":session": session.as_uuid(),
            ":incarnation": key.incarnation,
            ":revision": key.revision,
            ":life": key.life,
            ":parent": key.parent.map(|parent| parent.as_uuid()),
            ":parent_incarnation": key.parent_incarnation,
            ":reservation": key.reservation.map(|reservation| reservation.as_uuid()),
            ":generation": key.generation,
        })?;
    if changed != 1 {
        return Err(refused(
            if super::reopen::owner_snapshot(conn, session)?.is_some_and(|owner| owner.key == key) {
                "dispatch_in_flight"
            } else {
                super::mismatch(conn, session, key)?
            },
        ));
    }
    super::launch::cancel_for_deleted_parent(conn, session, key.incarnation)?;
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
         (operation_id, session_id, session_incarnation, kind, request_fingerprint, outcome)
         VALUES (?1, ?2, ?3, ?4, ?5, 'session_deleted')",
    )?
    .execute(params![
        operation,
        session.as_uuid(),
        key.incarnation,
        kind,
        fingerprint.as_slice()
    ])?;
    Ok(true)
}
