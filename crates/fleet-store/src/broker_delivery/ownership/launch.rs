use fleet_core::model::Delegation;
use fleet_core::{ReservationId, SessionId, Timestamp};
use rusqlite::{Connection, OptionalExtension, named_params, params};
use serde::Serialize;
use uuid::Uuid;

use crate::Result;
use crate::broker_delivery::{GenerationId, refused};

/// The parent and root incarnations observed before queuing a launch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct LaunchLineage {
    pub parent: i64,
    pub root: i64,
}

/// Reads both launch ancestors from one snapshot.
///
/// # Errors
/// Returns a store error if the ancestry cannot be read.
pub fn lineage(
    conn: &Connection,
    parent: SessionId,
    root: SessionId,
) -> Result<Option<LaunchLineage>> {
    Ok(conn
        .prepare_cached(
            "SELECT parent.session_incarnation, root.session_incarnation FROM sessions AS row
         JOIN broker_delivery_turn_owners AS parent ON parent.session_id = row.id
         JOIN broker_delivery_turn_owners AS root ON root.session_id = row.root_id
         WHERE row.id = ?1 AND row.root_id = ?2",
        )?
        .query_row(params![parent.as_uuid(), root.as_uuid()], |row| {
            Ok(LaunchLineage {
                parent: row.get(0)?,
                root: row.get(1)?,
            })
        })
        .optional()?)
}

pub(in crate::broker_delivery) fn issue(
    conn: &Connection,
    operation: Uuid,
    record: &Delegation,
    reservation: ReservationId,
    expected: LaunchLineage,
    followups: &[Uuid],
) -> Result<()> {
    let key = (record.child, record.parent, record.root, record.generation);
    let fingerprint = super::fingerprint((key, reservation, expected, followups))?;
    if let Some(matches) = super::operation_matches(conn, operation, "launch_grant", &fingerprint)?
    {
        return if matches {
            Ok(())
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    if lineage(conn, record.parent, record.root)? != Some(expected) {
        return Err(refused("reservation_stale"));
    }
    let exhausted: bool = conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM sqlite_sequence
                        WHERE name = 'broker_delivery_owner_operations' AND seq = ?1)",
        )?
        .query_row([i64::MAX], |row| row.get(0))?;
    if exhausted {
        return Err(refused("owner_epoch_exhausted"));
    }
    let sequence = conn
        .prepare_cached(
            "INSERT INTO broker_delivery_owner_operations
            (operation_id, session_id, reservation_id, parent_id, parent_incarnation,
             root_id, root_incarnation, generation, kind, request_fingerprint, outcome, launch_listing)
         SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'launch_grant', ?9, 'pending', ?10
         WHERE NOT EXISTS (SELECT 1 FROM sessions WHERE id = ?2)
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_owner_operations
                           WHERE reservation_id = ?3 AND kind = 'launch_grant')
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_owner_operations
                           WHERE session_id = ?2 AND kind = 'launch_grant' AND outcome = 'pending')
         RETURNING sequence",
        )?
        .query_row(
            params![
                operation,
                record.child.as_uuid(),
                reservation.as_uuid(),
                record.parent.as_uuid(),
                expected.parent,
                record.root.as_uuid(),
                expected.root,
                record.generation,
                fingerprint.as_slice(),
                serde_json::to_string(record)?,
            ],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .ok_or_else(|| refused("reservation_stale"))?;
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_owner_operations SET session_incarnation = ?1
         WHERE sequence = ?1 AND operation_id = ?2 AND session_incarnation IS NULL",
        )?
        .execute(params![sequence, operation])?;
    if changed != 1 {
        return Err(refused("reservation_stale"));
    }
    Ok(())
}

pub(in crate::broker_delivery) fn claim_materialization(
    conn: &Connection,
    operation: Uuid,
    record: &Delegation,
    reservation: ReservationId,
    expected: LaunchLineage,
    followups: &[Uuid],
) -> Result<i64> {
    let key = (record.child, record.parent, record.root, record.generation);
    let fingerprint = super::fingerprint((key, reservation, expected, followups))?;
    if super::operation_matches(conn, operation, "launch_grant", &fingerprint)? == Some(false) {
        return Err(refused("operation_mismatch"));
    }
    if lineage(conn, record.parent, record.root)? != Some(expected) {
        return Err(refused("reservation_stale"));
    }
    conn.prepare_cached(
        "UPDATE broker_delivery_owner_operations SET outcome = 'materializing'
         WHERE operation_id = ?1 AND session_id = ?2 AND reservation_id = ?3
           AND parent_id = ?4 AND parent_incarnation = ?5 AND root_id = ?6
           AND root_incarnation = ?7 AND generation = ?8 AND sequence = session_incarnation
           AND kind = 'launch_grant' AND outcome = 'pending'
           AND NOT EXISTS (SELECT 1 FROM sessions WHERE id = ?2)
         RETURNING session_incarnation",
    )?
    .query_row(
        params![
            operation,
            record.child.as_uuid(),
            reservation.as_uuid(),
            record.parent.as_uuid(),
            expected.parent,
            record.root.as_uuid(),
            expected.root,
            record.generation
        ],
        |row| row.get(0),
    )
    .optional()?
    .ok_or_else(|| refused("reservation_stale"))
}

pub(in crate::broker_delivery) fn finish_materialization(
    conn: &Connection,
    operation: Uuid,
    child: SessionId,
    incarnation: i64,
) -> Result<()> {
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_owner_operations SET outcome = 'materialized', launch_listing = NULL
         WHERE operation_id = ?1 AND session_id = ?2 AND session_incarnation = ?3
           AND kind = 'launch_grant' AND outcome = 'materializing'",
        )?
        .execute(params![operation, child.as_uuid(), incarnation])?;
    if changed != 1 {
        return Err(refused("reservation_stale"));
    }
    Ok(())
}

/// The exact durable charge for a launch whose session does not yet exist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LaunchGrant {
    sequence: i64,
    operation: Uuid,
    child: SessionId,
    incarnation: i64,
    reservation: ReservationId,
    parent: SessionId,
    parent_incarnation: i64,
    root: SessionId,
    root_incarnation: i64,
    generation: u32,
}

pub(in crate::broker_delivery) fn pending(
    conn: &Connection,
    limit: u32,
) -> Result<Vec<LaunchGrant>> {
    let mut query = conn.prepare_cached(
        "SELECT sequence, operation_id, session_id, session_incarnation, reservation_id,
                parent_id, parent_incarnation, root_id, root_incarnation, generation
         FROM broker_delivery_owner_operations
         WHERE kind = 'launch_grant' AND outcome = 'pending'
         ORDER BY parent_id, parent_incarnation, sequence LIMIT ?1",
    )?;
    let grants = query.query_map([limit], grant_from_row)?;
    Ok(grants.collect::<rusqlite::Result<_>>()?)
}

fn grant_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<LaunchGrant> {
    Ok(LaunchGrant {
        sequence: row.get(0)?,
        operation: row.get(1)?,
        child: SessionId::from_uuid(row.get(2)?),
        incarnation: row.get(3)?,
        reservation: ReservationId::from_uuid(row.get(4)?),
        parent: SessionId::from_uuid(row.get(5)?),
        parent_incarnation: row.get(6)?,
        root: SessionId::from_uuid(row.get(7)?),
        root_incarnation: row.get(8)?,
        generation: row.get(9)?,
    })
}

pub(super) fn cancel_for_deleted_parent(
    conn: &Connection,
    parent: SessionId,
    incarnation: i64,
) -> Result<()> {
    let mut query = conn.prepare_cached(
        "SELECT sequence, operation_id, session_id, session_incarnation, reservation_id,
                parent_id, parent_incarnation, root_id, root_incarnation, generation
         FROM broker_delivery_owner_operations
         WHERE kind = 'launch_grant' AND outcome = 'pending'
           AND parent_id = ?1 AND parent_incarnation = ?2 LIMIT 256",
    )?;
    loop {
        let grants = query
            .query_map(params![parent.as_uuid(), incarnation], grant_from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if grants.is_empty() {
            return Ok(());
        }
        for grant in grants {
            finish_grant(conn, grant, false, "ancestor_deleted")?;
        }
    }
}

pub(in crate::broker_delivery) fn cancel_rowless(
    conn: &Connection,
    grant: LaunchGrant,
) -> Result<()> {
    finish_grant(conn, grant, false, "daemon_restarted")?;
    crate::broker_delivery::legacy::report_not_started(conn, grant.child)
}

pub(in crate::broker_delivery) fn finish_rowless(
    conn: &Connection,
    operation: Uuid,
    reservation: ReservationId,
    failed: bool,
    reason: &str,
) -> Result<()> {
    let (grant, _) =
        grant_by_operation(conn, operation)?.ok_or_else(|| refused("launch_grant_not_issued"))?;
    if grant.reservation != reservation {
        return Err(refused("reservation_stale"));
    }
    finish_grant(conn, grant, failed, reason)
}

pub(in crate::broker_delivery) fn require_no_grant(
    conn: &Connection,
    id: GenerationId,
) -> Result<()> {
    let granted = conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM broker_delivery_owner_operations
         WHERE session_id = ?1 AND parent_id = ?2 AND generation = ?3 AND kind = 'launch_grant')",
        )?
        .query_row(
            params![id.child.as_uuid(), id.parent.as_uuid(), id.generation],
            |row| row.get::<_, bool>(0),
        )?;
    if granted {
        Err(refused("turn_owner_mismatch"))
    } else {
        Ok(())
    }
}

fn grant_by_operation(conn: &Connection, operation: Uuid) -> Result<Option<(LaunchGrant, String)>> {
    Ok(conn
        .prepare_cached(
            "SELECT sequence, operation_id, session_id, session_incarnation, reservation_id,
                parent_id, parent_incarnation, root_id, root_incarnation, generation, outcome
         FROM broker_delivery_owner_operations WHERE operation_id = ?1 AND kind = 'launch_grant'",
        )?
        .query_row([operation], |row| Ok((grant_from_row(row)?, row.get(10)?)))
        .optional()?)
}

fn finish_grant(conn: &Connection, grant: LaunchGrant, failed: bool, reason: &str) -> Result<()> {
    let (outcome, status) = if failed {
        ("launch_failed_before_session", "failed")
    } else {
        ("launch_cancelled_before_session", "stopped")
    };
    let exact = named_params! {
        ":sequence": grant.sequence,
        ":operation": grant.operation,
        ":child": grant.child.as_uuid(),
        ":incarnation": grant.incarnation,
        ":reservation": grant.reservation.as_uuid(),
        ":parent": grant.parent.as_uuid(),
        ":parent_incarnation": grant.parent_incarnation,
        ":root": grant.root.as_uuid(),
        ":root_incarnation": grant.root_incarnation,
        ":generation": grant.generation,
        ":outcome": outcome,
        ":status": status,
        ":reason": reason,
        ":at": Timestamp::now().0,
    };
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_owner_operations SET outcome = :outcome,
               launch_listing = json_set(launch_listing, '$.status', :status, '$.phase', 'idle',
                   '$.reason', :reason, '$.notified', json('false'), '$.waiting_on', NULL,
                   '$.updated_at', :at)
         WHERE sequence = :sequence AND operation_id = :operation AND session_id = :child
           AND session_incarnation = :incarnation AND reservation_id = :reservation
           AND parent_id = :parent AND parent_incarnation = :parent_incarnation
           AND root_id = :root AND root_incarnation = :root_incarnation AND generation = :generation
           AND kind = 'launch_grant' AND outcome = 'pending'
           AND NOT EXISTS (SELECT 1 FROM sessions WHERE id = :child)",
        )?
        .execute(exact)?;
    if changed == 1 {
        conn.prepare_cached(
            "DELETE FROM delegations WHERE child_id = ?1 AND parent_id = ?2 AND root_id = ?3
               AND json_extract(data, '$.generation') = ?4 AND status IN ('queued', 'running')",
        )?
        .execute(params![
            grant.child.as_uuid(),
            grant.parent.as_uuid(),
            grant.root.as_uuid(),
            grant.generation
        ])?;
        return Ok(());
    }
    let outcome = grant_by_operation(conn, grant.operation)?
        .filter(|(prior, _)| *prior == grant)
        .map(|(_, outcome)| outcome);
    match outcome.as_deref() {
        Some("launch_cancelled_before_session" | "launch_failed_before_session") => Ok(()),
        Some("pending" | "materialized") => Err(refused("launch_already_materialized")),
        _ => Err(refused("reservation_stale")),
    }
}
