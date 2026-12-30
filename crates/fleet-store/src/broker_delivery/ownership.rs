use fleet_core::model::Delegation;
use fleet_core::{ReservationId, SessionId};
use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    Acceptance, GenerationId, GenerationState, InputConditions, InputOwner, StartOwner,
    check_input_deadline, generation, refused, session_visibility,
};
use crate::slot_reservation::{ReservationAuthority, SlotReservationProof, ValidatedReservation};
use crate::{Result, StoreError};

pub(super) mod delete;
pub(super) mod dispatch;
pub(super) mod end;
pub(super) mod followup;
pub(super) mod launch;
pub(super) mod legacy_recovery;
pub(super) mod reopen;
pub(super) mod wake;

fn input_kind(conditions: &InputConditions) -> &'static str {
    if conditions.compaction {
        "compact_input"
    } else {
        "accept_input"
    }
}

pub(super) fn input_receipt_matches(
    conn: &Connection,
    operation: Uuid,
    acceptance: &Acceptance,
    owner: InputOwner,
    conditions: &InputConditions,
) -> Result<Option<bool>> {
    operation_matches(
        conn,
        operation,
        input_kind(conditions),
        &input_fingerprint(owner, conditions, acceptance)?,
    )
}

pub(super) fn operation_matches(
    conn: &Connection,
    operation: Uuid,
    kind: &str,
    fingerprint: &[u8; 32],
) -> Result<Option<bool>> {
    Ok(conn
        .prepare_cached(
            "SELECT kind = ?2 AND request_fingerprint = ?3 FROM broker_delivery_owner_operations
             WHERE operation_id = ?1",
        )?
        .query_row(params![operation, kind, fingerprint.as_slice()], |row| {
            row.get(0)
        })
        .optional()?)
}

/// Decodes the outcome of a stored owner operation.
fn operation_outcome<T: serde::de::DeserializeOwned>(outcome: &str) -> Result<T> {
    serde_json::from_str(outcome)
        .map_err(|e| StoreError::from(e).in_table("broker_delivery_owner_operations"))
}

pub(super) fn fingerprint(request: impl serde::Serialize) -> Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(&request)?).into())
}

fn input_fingerprint(
    owner: InputOwner,
    conditions: &InputConditions,
    acceptance: &Acceptance,
) -> Result<[u8; 32]> {
    if let Some(send) = &conditions.send {
        return fingerprint((
            owner,
            conditions.waiting,
            acceptance,
            conditions.handoff,
            conditions.superseding,
            conditions.followups.as_ref(),
            send,
        ));
    }
    if !conditions.followups.is_empty() {
        return fingerprint((
            owner,
            conditions.waiting,
            acceptance,
            conditions.handoff,
            conditions.superseding,
            conditions.followups.as_ref(),
        ));
    }
    if let Some(superseding) = conditions.superseding {
        return fingerprint((
            owner,
            conditions.waiting,
            acceptance,
            conditions.handoff,
            superseding,
        ));
    }
    match conditions.handoff {
        Some(handoff) => fingerprint((owner, conditions.waiting, acceptance, handoff)),
        None => fingerprint((owner, conditions.waiting, acceptance)),
    }
}

pub(super) fn accept(
    conn: &Connection,
    operation: Uuid,
    acceptance: &Acceptance,
    data: &str,
    owner: InputOwner,
    conditions: &InputConditions,
) -> Result<bool> {
    if acceptance.target.steer.is_some()
        || (conditions.send.is_some() && (conditions.compaction || conditions.waiting.is_some()))
        || (conditions.compaction
            && (owner.parent.is_some()
                || owner.reservation.is_some()
                || owner.generation.is_some()
                || conditions.waiting.is_some()
                || conditions.superseding.is_some()
                || conditions.handoff.is_some()
                || !conditions.followups.is_empty()
                || !acceptance.reports.is_empty()))
    {
        return Err(refused("turn_owner_mismatch"));
    }
    let kind = input_kind(conditions);
    let fingerprint = input_fingerprint(owner, conditions, acceptance)?;
    if let Some(matches) = operation_matches(conn, operation, kind, &fingerprint)? {
        return if matches {
            Ok(false)
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    if super::acceptance_receipt(conn, operation)?.is_some() {
        return Err(refused("operation_mismatch"));
    }
    check_input_deadline(conditions.deadline)?;
    let waiting = conditions.waiting;
    let superseding = conditions.superseding;
    if waiting.is_some() && superseding.is_some() {
        return Err(refused("turn_owner_mismatch"));
    }
    let predecessor = superseding.or_else(|| waiting.map(|waiting| waiting.stamp));

    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_turn_owners AS owning
         SET phase = 'input_committed', turn_id = :turn, turn_life_id = owning.life_id,
             turn_revision = owning.revision, dispatch_attempt = NULL, wait_id = NULL
         WHERE session_id = :session AND session_incarnation = :incarnation
           AND parent_id IS :parent AND parent_incarnation IS :parent_incarnation
           AND reservation_id IS :reservation AND generation IS :generation
           AND revision = :revision AND life_id = :life
           AND reopening = 0 AND provider_fence_id IS NULL
           AND turn_id IS :waiting_turn AND turn_life_id IS :waiting_life
           AND turn_revision IS :waiting_revision AND wait_id IS :wait
           AND ((:reservation IS NULL AND :generation IS NULL AND :wait IS NULL
                 AND slot_held = 0
                 AND ((:superseding = 0 AND phase = 'idle' AND dispatch_attempt IS NULL)
                      OR (:superseding = 1 AND phase = 'unresolved' AND dispatch_attempt IS NOT NULL))
                 AND NOT EXISTS (SELECT 1 FROM broker_delivery_generations AS delivery
                    WHERE delivery.child_id = owning.session_id AND delivery.state = 'active'))
                OR (:reservation IS NOT NULL AND phase = 'reserved' AND slot_held = 1
                 AND :superseding = 0 AND dispatch_attempt IS NULL
                 AND EXISTS (SELECT 1 FROM broker_delivery_generations AS delivery
                    WHERE delivery.child_id = owning.session_id AND delivery.parent_id = :parent
                      AND delivery.generation = :generation AND delivery.state = 'active')))",
        )?
        .execute(rusqlite::named_params! {
            ":turn": acceptance.target.turn.as_uuid(),
            ":session": acceptance.parent.as_uuid(),
            ":incarnation": owner.incarnation,
            ":parent": owner.parent.map(|parent| parent.as_uuid()),
            ":parent_incarnation": owner.parent_incarnation,
            ":reservation": owner.reservation.map(|reservation| reservation.as_uuid()),
            ":generation": owner.generation,
            ":revision": owner.revision,
            ":life": owner.life,
            ":superseding": superseding.is_some(),
            ":waiting_turn": predecessor.map(|turn| turn.turn.as_uuid()),
            ":waiting_life": predecessor.map(|turn| turn.life),
            ":waiting_revision": predecessor.map(|turn| turn.revision),
            ":wait": waiting.map(|waiting| waiting.wait),
        })?;
    if changed != 1 {
        return Err(refused(mismatch(conn, acceptance.parent, owner)?));
    }
    if waiting.is_some() {
        wake::consume(conn, acceptance.parent, owner, acceptance.target.turn)?;
    }
    if let Some(handoff) = conditions.handoff {
        if acceptance.input.meta.echo() != Some(handoff.echo) {
            return Err(refused("handoff_echo_mismatch"));
        }
        let changed = conn
            .prepare_cached(
                "UPDATE sessions SET data = json_set(data, '$.handoff.due_sent', ?3)
             WHERE id = ?1 AND json_extract(data, '$.handoff.due') = ?2
               AND json_extract(data, '$.handoff.due_sent') IS NULL",
            )?
            .execute(params![
                acceptance.parent.as_bytes(),
                handoff.due.to_string(),
                handoff.echo.to_string(),
            ])?;
        if changed != 1 {
            return Err(refused("handoff_debt_changed"));
        }
    }
    followup::admit(conn, acceptance.parent, &conditions.followups)?;
    if conditions.send.as_ref().is_some_and(|send| send.hosted) {
        conn.execute(
            "INSERT INTO kv(key,value) VALUES (?1,X'') ON CONFLICT(key) DO NOTHING",
            [crate::kv::external_root_key(acceptance.parent)],
        )?;
    }
    super::accept(conn, operation, acceptance, data, false)?;
    let send = conditions.send.as_ref();
    if let Some(binding) = send {
        wake::prune_person_wakes(conn, Some((acceptance.parent, &binding.key)))?;
    }
    let inserted = conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
             (operation_id, session_id, session_incarnation, reservation_id, kind, request_fingerprint,
              outcome, person_key, person_request, person_turn)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'input_committed', ?7, ?8, ?9)
         ON CONFLICT(session_id, person_key) WHERE person_key IS NOT NULL DO NOTHING",
    )?.execute(params![
        operation,
        acceptance.parent.as_uuid(),
        owner.incarnation,
        owner.reservation.map(|reservation| reservation.as_uuid()),
        kind,
        fingerprint.as_slice(),
        send.map(|binding| binding.key.as_slice()),
        send.map(|binding| binding.request.as_slice()),
        send.map(|_| acceptance.target.turn.as_uuid()),
    ])?;
    if inserted != 1 {
        return Err(refused("send_key_in_use"));
    }
    if let Some(msg) = send
        .filter(|b| b.hosted)
        .and_then(|b| b.hosted_message.as_deref())
    {
        let mut kv = conn.prepare_cached(
            "INSERT INTO kv(key,value) VALUES (?1,?2) ON CONFLICT(key) DO NOTHING",
        )?;
        let owner_key = crate::kv::hosted_message_owner_key(acceptance.parent, msg);
        if kv.execute(params![
            owner_key,
            acceptance.target.turn.as_bytes().as_slice()
        ])? != 1
        {
            return Err(refused("hosted_message_in_use"));
        }
        let turn_key = crate::kv::hosted_message_key(acceptance.parent, acceptance.target.turn);
        kv.execute(params![turn_key, msg.as_bytes()])?;
    }
    Ok(true)
}

/// Captures the receiver life, lineage and generation predecessor for a follow-up.
/// Without a live actor identity, only a cold receiver can supply the snapshot.
pub fn start_owner(
    conn: &Connection,
    key: GenerationId,
    root: SessionId,
    live: Option<(i64, i64)>,
) -> Result<Option<StartOwner>> {
    let (incarnation, life) = live.unzip();
    Ok(conn
        .prepare_cached(
            "SELECT receiver.session_incarnation, receiver.life_id, receiver.revision,
                parent.session_incarnation, root.session_incarnation,
                (SELECT MAX(generation) FROM broker_delivery_generations
                 WHERE child_id = receiver.session_id AND parent_id = parent.session_id)
         FROM broker_delivery_turn_owners AS receiver
         JOIN sessions AS child ON child.id = receiver.session_id AND child.hidden = 0
         JOIN sessions AS parent_row ON parent_row.id = ?2 AND parent_row.root_id = ?3
         JOIN broker_delivery_turn_owners AS parent ON parent.session_id = parent_row.id
         JOIN broker_delivery_turn_owners AS root ON root.session_id = parent_row.root_id
         WHERE receiver.session_id = ?1
           AND ((receiver.session_incarnation = ?4 AND receiver.life_id = ?5)
                OR (?4 IS NULL AND child.state IN ('parked', 'stopped')))",
        )?
        .query_row(
            params![
                key.child.as_bytes(),
                key.parent.as_bytes(),
                root.as_bytes(),
                incarnation,
                life
            ],
            |row| {
                Ok(StartOwner {
                    incarnation: row.get(0)?,
                    life: row.get(1)?,
                    revision: row.get(2)?,
                    parent_incarnation: row.get(3)?,
                    root_incarnation: row.get(4)?,
                    predecessor: row.get(5)?,
                })
            },
        )
        .optional()?)
}

pub(super) fn reserve(
    conn: &Connection,
    record: &Delegation,
    expected: StartOwner,
    reservation: ReservationId,
) -> Result<()> {
    let next = expected
        .revision
        .checked_add(1)
        .ok_or_else(|| refused("owner_epoch_exhausted"))?;
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_turn_owners AS owning
         SET revision = :next, parent_id = :parent, parent_incarnation = :parent_incarnation,
             root_id = :root, root_incarnation = :root_incarnation, generation = :generation,
             reservation_id = :reservation, phase = 'reserved', slot_held = 1
         WHERE session_id = :session AND session_incarnation = :incarnation
           AND revision = :revision AND life_id IS :life AND phase = 'idle' AND reopening = 0
           AND slot_held = 0 AND parent_id IS NULL AND parent_incarnation IS NULL
           AND root_id IS NULL AND root_incarnation IS NULL AND generation IS NULL
           AND reservation_id IS NULL AND turn_id IS NULL AND provider_fence_id IS NULL
           AND dispatch_attempt IS NULL AND wait_id IS NULL
           AND EXISTS (SELECT 1 FROM broker_delivery_turn_owners
                       WHERE session_id = :parent AND session_incarnation = :parent_incarnation)
           AND EXISTS (SELECT 1 FROM broker_delivery_turn_owners
                       WHERE session_id = :root AND session_incarnation = :root_incarnation)
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_generations
                           WHERE child_id = owning.session_id AND state = 'active')
           AND (SELECT MAX(generation) FROM broker_delivery_generations
                WHERE child_id = owning.session_id AND parent_id = :parent) IS :predecessor",
        )?
        .execute(rusqlite::named_params! {
            ":session": record.child.as_uuid(),
            ":incarnation": expected.incarnation,
            ":revision": expected.revision,
            ":next": next,
            ":life": expected.life,
            ":parent": record.parent.as_uuid(),
            ":parent_incarnation": expected.parent_incarnation,
            ":root": record.root.as_uuid(),
            ":root_incarnation": expected.root_incarnation,
            ":reservation": reservation.as_uuid(),
            ":generation": record.generation,
            ":predecessor": expected.predecessor,
        })?;
    if changed != 1 {
        return Err(refused(start_mismatch(conn, record.child, expected)?));
    }
    Ok(())
}

pub(super) fn replace_unused_reservation(
    conn: &Connection,
    operation: Uuid,
    child: SessionId,
    expected: InputOwner,
    replacement: ReservationId,
    proof: &SlotReservationProof,
    authority: Option<&ReservationAuthority>,
) -> Result<Option<ValidatedReservation>> {
    let kind = "replace_unused_reservation";
    let request = fingerprint((child, expected, replacement))?;
    if let Some(matches) = operation_matches(conn, operation, kind, &request)? {
        return if matches {
            Ok(None)
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    let (Some(parent), Some(generation_number), Some(previous)) =
        (expected.parent, expected.generation, expected.reservation)
    else {
        return Err(refused("reservation_stale"));
    };
    let record = generation(
        conn,
        GenerationId {
            parent,
            child,
            generation: generation_number,
        },
    )?
    .filter(|active| active.state == GenerationState::Active)
    .ok_or_else(|| refused("reservation_stale"))?
    .record;
    let grant = proof.validate(&record, authority)?;
    if grant.id() != replacement || replacement == previous {
        return Err(refused("reservation_stale"));
    }
    let next = expected
        .revision
        .checked_add(1)
        .ok_or_else(|| refused("owner_epoch_exhausted"))?;
    let Some(lineage) = launch::lineage(conn, parent, record.root)? else {
        return Err(refused("reservation_stale"));
    };
    if Some(lineage.parent) != expected.parent_incarnation {
        return Err(refused("reservation_stale"));
    }
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_turn_owners
         SET reservation_id = :replacement, revision = :next
         WHERE session_id = :child AND session_incarnation = :incarnation
           AND parent_id = :parent AND parent_incarnation = :parent_incarnation
           AND root_id = :root AND root_incarnation = :root_incarnation
           AND generation = :generation AND reservation_id = :previous
           AND revision = :revision AND life_id IS :life
           AND phase = 'reserved' AND slot_held = 1 AND reopening = 0
           AND turn_id IS NULL AND wait_id IS NULL AND dispatch_attempt IS NULL
           AND provider_fence_id IS NULL",
        )?
        .execute(rusqlite::named_params! {
            ":replacement": replacement.as_uuid(),
            ":next": next,
            ":child": child.as_uuid(),
            ":incarnation": expected.incarnation,
            ":parent": parent.as_uuid(),
            ":parent_incarnation": lineage.parent,
            ":root": record.root.as_uuid(),
            ":root_incarnation": lineage.root,
            ":generation": generation_number,
            ":previous": previous.as_uuid(),
            ":revision": expected.revision,
            ":life": expected.life,
        })?;
    if changed != 1 {
        return Err(refused(mismatch(conn, child, expected)?));
    }
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
          (operation_id, session_id, session_incarnation, reservation_id, kind, request_fingerprint, outcome)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'reserved')",
    )?.execute(params![operation, child.as_uuid(), expected.incarnation, replacement.as_uuid(), kind, request.as_slice()])?;
    Ok(Some(grant))
}

fn start_mismatch(
    conn: &Connection,
    child: SessionId,
    expected: StartOwner,
) -> Result<&'static str> {
    let snapshot = conn
        .prepare_cached(
            "SELECT session_incarnation, revision, life_id, reopening,
                phase != 'idle' OR provider_fence_id IS NOT NULL
         FROM broker_delivery_turn_owners WHERE session_id = ?1",
        )?
        .query_row([child.as_uuid()], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, bool>(3)?,
                row.get::<_, bool>(4)?,
            ))
        })
        .optional()?;
    Ok(match snapshot {
        None if session_visibility(conn, child)?.is_none() => "receiver_deleted",
        None => return Err(StoreError::Corrupt("session has no broker owner".into())),
        Some((incarnation, _, _, _, _)) if incarnation != expected.incarnation => {
            "reservation_stale"
        }
        Some((_, revision, _, _, _)) if revision != expected.revision => "reopen_revision_changed",
        Some((_, _, life, _, _)) if life != expected.life => "turn_owner_mismatch",
        Some((_, _, _, true, _)) => "reopen_in_progress",
        Some((_, _, _, _, true)) => "receiver_busy",
        Some(_) => "reservation_stale",
    })
}

fn mismatch(conn: &Connection, session: SessionId, expected: InputOwner) -> Result<&'static str> {
    let snapshot = conn
        .prepare_cached(
            "SELECT (session_incarnation = ?2 AND parent_id IS ?3 AND parent_incarnation IS ?4
                 AND reservation_id IS ?5 AND generation IS ?6), revision, life_id, reopening
         FROM broker_delivery_turn_owners WHERE session_id = ?1",
        )?
        .query_row(
            params![
                session.as_uuid(),
                expected.incarnation,
                expected.parent.map(|parent| parent.as_uuid()),
                expected.parent_incarnation,
                expected
                    .reservation
                    .map(|reservation| reservation.as_uuid()),
                expected.generation,
            ],
            |row| {
                Ok((
                    row.get::<_, bool>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, bool>(3)?,
                ))
            },
        )
        .optional()?;
    Ok(match snapshot {
        None if session_visibility(conn, session)?.is_none() => "receiver_deleted",
        None => return Err(StoreError::Corrupt("session has no broker owner".into())),
        Some((false, _, _, _)) => "reservation_stale",
        Some((_, revision, _, _)) if revision != expected.revision => "reopen_revision_changed",
        Some((_, _, life, _)) if life != expected.life => "turn_owner_mismatch",
        Some((_, _, _, true)) => "reopen_in_progress",
        Some(_) => "receiver_busy",
    })
}
