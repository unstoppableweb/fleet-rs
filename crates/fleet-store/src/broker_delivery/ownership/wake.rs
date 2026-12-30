use fleet_core::{ReservationId, SessionId, Timestamp, TurnId};
use rusqlite::{Connection, OptionalExtension, named_params, params};
use uuid::Uuid;

use crate::Result;
use crate::broker_delivery::{
    GenerationId, GenerationState, InputOwner, OwnerSnapshot, WakeReservation, generation, refused,
};
use crate::slot_reservation::{ReservationAuthority, SlotReservationProof, ValidatedReservation};

const CLAIM: &str = "claim_wake";
const UNDO: &str = "undo_wake";

#[derive(Debug, Clone, Copy)]
pub struct PersonWake {
    pub key: [u8; 32],
    pub request: [u8; 32],
    pub turn: TurnId,
}

#[derive(Debug)]
pub enum PersonVerdict {
    Sent(TurnId),
    Unknown,
    Mismatch,
}

fn cutoff(now: Timestamp) -> i64 {
    now.0 - 7 * 24 * 60 * 60 * 1000
}

pub fn person_wake_session(conn: &Connection, key: [u8; 32]) -> Result<Option<SessionId>> {
    Ok(conn
        .prepare_cached(
            "SELECT session_id FROM broker_delivery_owner_operations INDEXED BY broker_person_wake_key
             WHERE person_key = ?1 AND person_verdict IS NOT 'unsent'
               AND (person_ended_at IS NULL OR person_ended_at > ?2) LIMIT 1",
        )?
        .query_row(params![key.as_slice(), cutoff(Timestamp::now())], |row| {
            Ok(SessionId::from_uuid(row.get(0)?))
        })
        .optional()?)
}

pub fn person_verdict(
    conn: &Connection,
    receiver: SessionId,
    key: [u8; 32],
    request: [u8; 32],
) -> Result<Option<PersonVerdict>> {
    person_verdict_at(conn, receiver, key, request, Timestamp::now())
}

pub(in crate::broker_delivery) fn person_verdict_at(
    conn: &Connection,
    receiver: SessionId,
    key: [u8; 32],
    request: [u8; 32],
    now: Timestamp,
) -> Result<Option<PersonVerdict>> {
    Ok(conn
        .prepare_cached(
            "SELECT person_request IS ?3, person_turn, person_verdict IS 'sent' OR EXISTS (
                 SELECT 1 FROM turns WHERE session_id = ?1 AND turn_id = person_turn
                   AND ended_at IS NOT NULL AND json_type(native_end, '$.Native') = 'object')
             FROM broker_delivery_owner_operations WHERE session_id = ?1 AND person_key = ?2
               AND (person_ended_at IS NULL OR person_ended_at > ?4)",
        )?
        .query_row(
            params![
                receiver.as_uuid(),
                key.as_slice(),
                request.as_slice(),
                cutoff(now)
            ],
            |row| {
                Ok(if !row.get::<_, bool>(0)? {
                    PersonVerdict::Mismatch
                } else if row.get::<_, bool>(2)? {
                    PersonVerdict::Sent(TurnId::from_uuid(row.get(1)?))
                } else {
                    PersonVerdict::Unknown
                })
            },
        )
        .optional()?)
}

pub(crate) fn prune_person_wakes(
    conn: &Connection,
    adding: Option<(SessionId, &[u8])>,
) -> Result<()> {
    conn.prepare_cached(
        "UPDATE broker_delivery_owner_operations
         SET person_key = NULL, person_request = NULL, person_turn = NULL,
             person_verdict = NULL, person_ended_at = NULL
         WHERE sequence IN (SELECT sequence FROM broker_delivery_owner_operations
                            WHERE person_ended_at <= ?1 ORDER BY person_ended_at LIMIT ?2)
            OR (session_id = ?3 AND person_key = ?4
                AND (person_ended_at <= ?1 OR person_verdict = 'unsent'))",
    )?
    .execute(params![
        cutoff(Timestamp::now()),
        if adding.is_some() { 32 } else { -1 },
        adding.map(|(session, _)| session.as_uuid()),
        adding.map(|(_, key)| key)
    ])?;
    Ok(())
}

pub(super) fn consume(
    conn: &Connection,
    receiver: SessionId,
    owner: InputOwner,
    turn: TurnId,
) -> Result<()> {
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_owner_operations SET outcome = 'input_committed'
         WHERE session_id = ?1 AND session_incarnation = ?2 AND reservation_id = ?3
           AND kind = ?4 AND json_valid(outcome) AND (person_turn IS NULL OR person_turn = ?5)",
        )?
        .execute(params![
            receiver.as_uuid(),
            owner.incarnation,
            owner.reservation.map(|reservation| reservation.as_uuid()),
            CLAIM,
            turn.as_uuid()
        ])?;
    if changed != 1 {
        return Err(refused("reservation_stale"));
    }
    Ok(())
}

pub(in crate::broker_delivery) fn claim(
    conn: &Connection,
    wake: WakeReservation,
    proof: &SlotReservationProof,
    authority: Option<&ReservationAuthority>,
    person: Option<PersonWake>,
) -> Result<Option<ValidatedReservation>> {
    let fingerprint = super::fingerprint(wake)?;
    if let Some(matches) = super::operation_matches(conn, wake.operation, CLAIM, &fingerprint)? {
        let same_person = conn
            .prepare_cached(
                "SELECT person_key IS ?2 AND person_request IS ?3 AND person_turn IS ?4
             FROM broker_delivery_owner_operations WHERE operation_id = ?1",
            )?
            .query_row(
                params![
                    wake.operation,
                    person.as_ref().map(|send| send.key.as_slice()),
                    person.as_ref().map(|send| send.request.as_slice()),
                    person.map(|send| send.turn.as_uuid())
                ],
                |row| row.get::<_, bool>(0),
            )?;
        return if matches && same_person {
            Ok(None)
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    let current = wake.predecessor;
    let (Some(parent), Some(active_generation)) = (current.parent, current.generation) else {
        return Err(refused("reservation_stale"));
    };
    let active = generation(
        conn,
        GenerationId {
            parent,
            child: wake.receiver,
            generation: active_generation,
        },
    )?
    .filter(|active| active.state == GenerationState::Active)
    .ok_or_else(|| refused("reservation_stale"))?;
    let grant = proof.validate(&active.record, authority)?;
    if grant.id() != wake.reservation || current.reservation == Some(wake.reservation) {
        return Err(refused("reservation_stale"));
    }
    transition(conn, wake, current, Some(wake.reservation), true)?;
    journal(
        conn,
        wake,
        wake.operation,
        CLAIM,
        &fingerprint,
        &serde_json::to_string(&wake)?,
    )?;
    if let Some(send) = person {
        prune_person_wakes(conn, Some((wake.receiver, &send.key)))?;
        let mut bound = conn.prepare_cached(
            "SELECT 1 FROM broker_delivery_owner_operations
             WHERE session_id = ?1 AND person_key = ?2",
        )?;
        if bound.exists(params![wake.receiver.as_uuid(), send.key.as_slice()])? {
            return Err(refused("send_key_in_use"));
        }
        conn.prepare_cached(
            "UPDATE broker_delivery_owner_operations
             SET person_key = ?2, person_request = ?3, person_turn = ?4 WHERE operation_id = ?1",
        )?
        .execute(params![
            wake.operation,
            send.key.as_slice(),
            send.request.as_slice(),
            send.turn.as_uuid()
        ])?;
    }
    Ok(Some(grant))
}

/// The receipt of the claim that `owner` holds. `None`: it is missing or not valid. A failure of
/// the database is an error.
pub(in crate::broker_delivery) fn reserved_wake(
    conn: &Connection,
    session: SessionId,
    owner: OwnerSnapshot,
) -> Result<Option<WakeReservation>> {
    let Some(reservation) = owner.key.reservation else {
        return Ok(None);
    };
    let row: Option<Option<(WakeReservation, Vec<u8>)>> = conn
        .prepare_cached(
            "SELECT outcome, request_fingerprint FROM broker_delivery_owner_operations
             WHERE session_id = ?1 AND session_incarnation = ?2 AND reservation_id = ?3
               AND kind = ?4 AND json_valid(outcome)",
        )?
        .query_row(
            params![
                session.as_uuid(),
                owner.key.incarnation,
                reservation.as_uuid(),
                CLAIM
            ],
            |row| {
                let wake = row.get_ref(0)?.as_str().ok();
                let wake = wake.and_then(|text| serde_json::from_str(text).ok());
                Ok(wake.zip(row.get_ref(1)?.as_blob().ok().map(<[u8]>::to_vec)))
            },
        )
        .optional()?;
    let Some((wake, fingerprint)) = row.flatten() else {
        return Ok(None);
    };
    Ok((fingerprint == super::fingerprint(wake)?
        && wake.receiver == session
        && wake.reservation == reservation
        && Some(wake.waiting.stamp) == owner.turn
        && Some(wake.waiting.wait) == owner.wait)
        .then_some(wake))
}

pub(in crate::broker_delivery) fn undo(
    conn: &Connection,
    operation: Uuid,
    wake: WakeReservation,
    owner: InputOwner,
) -> Result<()> {
    let fingerprint = super::fingerprint((wake, owner))?;
    if let Some(matches) = super::operation_matches(conn, operation, UNDO, &fingerprint)? {
        return if matches {
            Ok(())
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    let consumed = conn.prepare_cached(
        "UPDATE broker_delivery_owner_operations SET outcome = 'unused',
             person_key = NULL, person_request = NULL, person_turn = NULL,
             person_verdict = NULL, person_ended_at = NULL
         WHERE operation_id = ?1 AND kind = ?2 AND request_fingerprint = ?3 AND json_valid(outcome)",
    )?.execute(params![wake.operation, CLAIM, super::fingerprint(wake)?.as_slice()])?;
    if consumed != 1 {
        return Err(refused("reservation_stale"));
    }
    if owner.reservation != Some(wake.reservation)
        || owner.incarnation != wake.predecessor.incarnation
        || owner.parent != wake.predecessor.parent
        || owner.parent_incarnation != wake.predecessor.parent_incarnation
        || owner.generation != wake.predecessor.generation
    {
        return Err(refused("reservation_stale"));
    }
    transition(conn, wake, owner, wake.predecessor.reservation, false)?;
    journal(conn, wake, operation, UNDO, &fingerprint, "waiting")
}

fn transition(
    conn: &Connection,
    wake: WakeReservation,
    owner: InputOwner,
    reservation: Option<ReservationId>,
    charge: bool,
) -> Result<()> {
    let (phase, next_phase) = if charge {
        ("waiting", "reserved")
    } else {
        ("reserved", "waiting")
    };
    let revision = owner
        .revision
        .checked_add(1)
        .ok_or_else(|| refused("owner_epoch_exhausted"))?;
    let changed = conn.prepare_cached(
        "UPDATE broker_delivery_turn_owners AS owning
         SET phase = :next_phase, revision = :next_revision, reservation_id = :new, slot_held = :charge
         WHERE session_id = :session AND session_incarnation = :incarnation
           AND parent_id IS :parent AND parent_incarnation IS :parent_incarnation
           AND reservation_id IS :reservation AND generation IS :generation
           AND revision = :revision AND life_id IS :life AND turn_life_id = :turn_life
           AND turn_id = :turn AND turn_revision = :turn_revision AND wait_id = :wait
           AND phase = :phase AND slot_held != :charge AND reopening = 0
           AND dispatch_attempt IS NULL AND provider_fence_id IS NULL
           AND EXISTS (SELECT 1 FROM broker_delivery_generations AS delivery
                       WHERE delivery.child_id = owning.session_id AND delivery.parent_id = :parent
                         AND delivery.generation = :generation AND delivery.state = 'active')
           AND (:charge = 0 OR NOT EXISTS (SELECT 1 FROM broker_delivery_owner_operations
                                          WHERE kind = 'claim_wake' AND reservation_id = :new))",
    )?.execute(named_params! {
        ":session": wake.receiver.as_uuid(),
        ":incarnation": owner.incarnation,
        ":parent": owner.parent.map(|parent| parent.as_uuid()),
        ":parent_incarnation": owner.parent_incarnation,
        ":reservation": owner.reservation.map(|reservation| reservation.as_uuid()),
        ":generation": owner.generation,
        ":revision": owner.revision,
        ":life": owner.life,
        ":turn_life": wake.waiting.stamp.life,
        ":turn": wake.waiting.stamp.turn.as_uuid(),
        ":turn_revision": wake.waiting.stamp.revision,
        ":wait": wake.waiting.wait,
        ":phase": phase,
        ":next_phase": next_phase,
        ":next_revision": revision,
        ":new": reservation.map(|reservation| reservation.as_uuid()),
        ":charge": charge,
    })?;
    if changed != 1 {
        return Err(refused(super::mismatch(conn, wake.receiver, owner)?));
    }
    Ok(())
}

fn journal(
    conn: &Connection,
    wake: WakeReservation,
    operation: Uuid,
    kind: &str,
    fingerprint: &[u8; 32],
    outcome: &str,
) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
         (operation_id, session_id, session_incarnation, reservation_id, kind, request_fingerprint, outcome)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?.execute(params![operation, wake.receiver.as_uuid(), wake.predecessor.incarnation,
        wake.reservation.as_uuid(), kind, fingerprint.as_slice(), outcome])?;
    Ok(())
}
