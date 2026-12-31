use fleet_core::SessionId;
use fleet_core::model::{Delegation, DelegationPhase, DelegationStatus};
use rusqlite::{Connection, OptionalExtension, named_params, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Result;
use crate::broker_delivery::{
    DeliveryTransaction, DispatchAttempt, DispatchTransport, GenerationId, InputOwner, OwnerPhase,
    OwnerSnapshot, TurnStamp, WaitingTurn, generation, guard_children,
    legacy::EFFECT_PROJECT_SETTLEMENT, owner_snapshot, refused, settle,
};

const BACKGROUND_WAIT_TIMEOUT: &str = "background_wait_timeout";

/// Direct transport evidence. A stopped row or adapter-local end is not proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum EndEvidence {
    Confirmed(DispatchAttempt),
    RestartCessation(DispatchAttempt),
    DefinitelyUnsent(Option<DispatchAttempt>),
    /// The exact wait retained when a confirmed end released the charge.
    Waiting(Uuid),
    /// The operation that recorded confirmed idle Park for this exact wait.
    ConfirmedIdlePark {
        wait: Uuid,
        witness: Uuid,
    },
    /// Explicit override of a stale dispatch by the authenticated person.
    PersonStop {
        connection: u64,
        attempt: DispatchAttempt,
    },
    PersonStopWaiting {
        connection: u64,
        wait: Uuid,
    },
}

/// End an uncharged turn, retain a confirmed wait, or settle a generation.
#[derive(Debug, Clone, Serialize)]
pub enum EndDisposition {
    Idle,
    Wait(Uuid),
    ExpireWait(Option<DispatchTransport>),
    FailReleasedWait,
    FailParkedWait,
    ConfirmExpiredWaitClose,
    Settle {
        record: Box<Delegation>,
        report: bool,
    },
    /// The exact end is proved, but its result could not be stored.
    Quarantine,
}

/// An exact end and the transition that consumes it in the same transaction.
#[derive(Debug, Clone, Serialize)]
pub struct EndOwner {
    pub operation: Uuid,
    pub session: SessionId,
    pub owner: InputOwner,
    pub turn: TurnStamp,
    pub evidence: EndEvidence,
    pub disposition: EndDisposition,
}

pub(in crate::broker_delivery) fn settle_unused(
    conn: &Connection,
    operation: Uuid,
    record: &Delegation,
    owner: InputOwner,
    (report, restart): (bool, bool),
    data: &str,
    delivery: &mut DeliveryTransaction<'_>,
) -> Result<u64> {
    let kind = "settle_unused";
    let fingerprint = super::fingerprint((record, owner, report, restart))?;
    if let Some(matches) = super::operation_matches(conn, operation, kind, &fingerprint)? {
        return if matches {
            Ok(0)
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    let session = record.child;
    let Some(reservation) = owner.reservation.filter(|_| {
        owner.parent == Some(record.parent) && owner.generation == Some(record.generation)
    }) else {
        return Err(refused("reservation_stale"));
    };
    if !matches!(
        record.status,
        DelegationStatus::Stopped | DelegationStatus::Failed
    ) {
        return Err(refused("end_unconfirmed"));
    }
    let revision = owner
        .revision
        .checked_add(1)
        .ok_or_else(|| refused("owner_epoch_exhausted"))?;
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_turn_owners
         SET phase = 'idle', slot_held = 0, revision = :next_revision, reopening = 0,
             parent_id = NULL, parent_incarnation = NULL, root_id = NULL, root_incarnation = NULL,
             reservation_id = NULL, generation = NULL, turn_id = NULL, turn_life_id = NULL,
             turn_revision = NULL, wait_id = NULL
         WHERE session_id = :session AND session_incarnation = :incarnation
           AND parent_id = :parent AND parent_incarnation IS :parent_incarnation
           AND reservation_id = :reservation AND generation = :generation
           AND revision = :revision AND life_id IS :life
           AND phase = 'reserved' AND slot_held = 1 AND dispatch_attempt IS NULL
           AND ((turn_id IS NULL AND wait_id IS NULL) OR (:restart AND provider_fence_id IS NULL))",
        )?
        .execute(named_params! {
            ":session": session.as_uuid(),
            ":incarnation": owner.incarnation,
            ":parent": record.parent.as_uuid(),
            ":parent_incarnation": owner.parent_incarnation,
            ":reservation": reservation.as_uuid(),
            ":generation": record.generation,
            ":revision": owner.revision,
            ":next_revision": revision,
            ":life": owner.life,
            ":restart": restart,
        })?;
    if changed != 1 {
        return Err(refused(super::mismatch(conn, session, owner)?));
    }
    if restart {
        conn.prepare_cached("DELETE FROM session_restart_turns WHERE session_id = ?1")?
            .execute([session.as_bytes().as_slice()])?;
        // Its first run had no input: no turn was cut, so nothing can continue it without a task.
        conn.prepare_cached(
            "UPDATE sessions SET data = json_remove(data, '$.interrupted.mid_turn')
             WHERE id = ?1 AND ?2 = 1",
        )?
        .execute(params![session.as_bytes(), record.generation])?;
    }
    let same_parent = owner_snapshot(conn, record.parent)?
        .is_some_and(|parent| Some(parent.key.incarnation) == owner.parent_incarnation);
    if !settle(
        &guard_children(conn, [session])?,
        operation,
        record,
        data,
        report && same_parent,
        false,
    )? {
        return Err(refused("operation_mismatch"));
    }
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
         (operation_id, session_id, session_incarnation, reservation_id, kind, request_fingerprint,
          outcome, pending_effects)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'cancelled_before_submission', ?7)",
    )?
    .execute(params![
        operation,
        session.as_uuid(),
        owner.incarnation,
        reservation.as_uuid(),
        kind,
        fingerprint.as_slice(),
        EFFECT_PROJECT_SETTLEMENT
    ])?;
    delivery.new_settlements.push(operation);
    Ok(1)
}

pub(in crate::broker_delivery) fn refuse_unowned_settlement(
    conn: &Connection,
    id: GenerationId,
) -> Result<()> {
    if let Some(owner) = owner_snapshot(conn, id.child)?.filter(|owner| {
        owner.key.parent == Some(id.parent) && owner.key.generation == Some(id.generation)
    }) {
        if owner.phase == OwnerPhase::RecoveryOnly {
            return Err(refused("legacy_owner_fenced"));
        }
        if owner.turn.is_some() || owner.slot_held {
            return Err(refused("turn_owner_mismatch"));
        }
    }
    Ok(())
}

pub(in crate::broker_delivery) fn apply(
    conn: &Connection,
    end: &EndOwner,
    data: &str,
    delivery: &mut DeliveryTransaction<'_>,
    fence: Option<&crate::broker_delivery::cutover::RestartFence>,
) -> Result<u64> {
    let fingerprint = super::fingerprint(end)?;
    if matches!(
        end.disposition,
        EndDisposition::ExpireWait(_)
            | EndDisposition::FailReleasedWait
            | EndDisposition::FailParkedWait
            | EndDisposition::ConfirmExpiredWaitClose
    ) {
        return transition_expired_wait(conn, end, &fingerprint);
    }
    if let Some(matches) = super::operation_matches(conn, end.operation, "end_owner", &fingerprint)?
    {
        return if matches {
            Ok(0)
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    let owner = end.owner;
    let Some(current) = owner_snapshot(conn, end.session)?.filter(|current| current.key == owner)
    else {
        return Err(refused(super::mismatch(conn, end.session, owner)?));
    };
    if current.turn != Some(end.turn) {
        return Err(refused("turn_owner_mismatch"));
    }
    if matches!(end.evidence, EndEvidence::RestartCessation(_))
        && matches!(end.disposition, EndDisposition::Wait(_))
    {
        return Err(refused("end_unconfirmed"));
    }
    let cold = matches!(end.evidence, EndEvidence::ConfirmedIdlePark { .. });
    let (is_confirmed, attempt, previous_wait) = match end.evidence {
        EndEvidence::Confirmed(attempt) | EndEvidence::RestartCessation(attempt) => {
            (true, Some(attempt), None)
        }
        EndEvidence::DefinitelyUnsent(attempt) => (false, attempt, None),
        EndEvidence::Waiting(wait) => (false, None, Some(wait)),
        EndEvidence::ConfirmedIdlePark { wait, witness } => {
            check_parked_timeout(conn, end, current, wait, witness)?;
            (false, None, Some(wait))
        }
        EndEvidence::PersonStop { attempt, .. }
            if current.has_dispatch_fence()
                && ((!current.slot_held && matches!(end.disposition, EndDisposition::Idle))
                    || (current.slot_held
                        && matches!(&end.disposition, EndDisposition::Settle { record, .. }
                            if record.reason.as_deref() == Some("stale_owner_released")))) =>
        {
            (true, Some(attempt), None)
        }
        EndEvidence::PersonStopWaiting { wait, .. }
            if current.phase == OwnerPhase::WaitExpiring
                && matches!(&end.disposition, EndDisposition::Settle { record, .. }
                    if record.reason.as_deref() == Some("stale_owner_released")) =>
        {
            (false, None, Some(wait))
        }
        EndEvidence::PersonStop { .. } | EndEvidence::PersonStopWaiting { .. } => {
            return Err(refused("end_unconfirmed"));
        }
    };
    let attempt = attempt.map(|attempt| match attempt {
        DispatchAttempt::First => 1_i64,
        DispatchAttempt::Retry => 2_i64,
    });
    let (outcome, next_wait) = match &end.disposition {
        EndDisposition::Idle
            if !current.slot_held && owner.generation.is_none() && previous_wait.is_none() =>
        {
            ("idle", None)
        }
        EndDisposition::Wait(wait) if current.slot_held && is_confirmed => ("waiting", Some(*wait)),
        EndDisposition::Settle { record, .. }
            if current.slot_held != previous_wait.is_some()
                && record.child == end.session
                && Some(record.parent) == owner.parent
                && Some(record.generation) == owner.generation =>
        {
            ("settled", None)
        }
        EndDisposition::Quarantine
            if current.slot_held != previous_wait.is_some() && owner.generation.is_some() =>
        {
            ("quarantined", None)
        }
        _ => return Err(refused("turn_owner_mismatch")),
    };
    let timeout = matches!(&end.disposition, EndDisposition::Settle { record, .. }
        if record.reason.as_deref() == Some(BACKGROUND_WAIT_TIMEOUT));
    let released = timeout
        && matches!(end.evidence, EndEvidence::Waiting(_))
        && current.phase == OwnerPhase::WaitExpiring
        && wait_expiry(conn, end.session, current)?.is_some_and(|expiry| expiry.released_only);
    // The IDs of one process grow: a turn of the agent since this end began refuses it, also when
    // that turn is over. An ID above a new one is of a process before the clock was set back.
    // The newest mark of the session is enough: the marks of a session stand in their order.
    if previous_wait.is_some()
        && current.phase == OwnerPhase::Waiting
        && matches!(&end.disposition, EndDisposition::Settle { record, .. }
            if record.status == DelegationStatus::Completed)
        && conn
            .prepare_cached(
                "SELECT operation_id BETWEEN ?1 AND ?3 FROM broker_delivery_owner_operations
                 WHERE session_id = ?2 AND session_incarnation = ?4 AND kind = 'provider_fence'
                 ORDER BY sequence DESC LIMIT 1",
            )?
            .query_row(
                params![
                    end.operation,
                    end.session.as_uuid(),
                    Uuid::now_v7(),
                    owner.incarnation
                ],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(false)
    {
        return Err(refused("provider_turn_busy"));
    }
    let revision = owner
        .revision
        .checked_add(1)
        .ok_or_else(|| refused("owner_epoch_exhausted"))?;
    let reservation = owner.reservation.map(|id| id.as_uuid());
    let restarting = matches!(
        end.evidence,
        EndEvidence::RestartCessation(_)
            | EndEvidence::PersonStop { .. }
            | EndEvidence::PersonStopWaiting { .. }
    );
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_turn_owners AS owning
         SET phase = CASE WHEN :next_wait IS NULL THEN 'idle' ELSE 'waiting' END,
             slot_held = 0, revision = :next_revision, dispatch_attempt = NULL, wait_id = :next_wait,
             reopening = 0,
             turn_id = CASE WHEN :next_wait IS NOT NULL THEN turn_id END,
             turn_life_id = CASE WHEN :next_wait IS NOT NULL THEN turn_life_id END,
             turn_revision = CASE WHEN :next_wait IS NOT NULL THEN turn_revision END,
             reservation_id = CASE WHEN :next_wait IS NOT NULL THEN reservation_id END,
             generation = CASE WHEN :next_wait IS NOT NULL THEN generation END,
             parent_id = CASE WHEN :next_wait IS NOT NULL THEN parent_id END,
             parent_incarnation = CASE WHEN :next_wait IS NOT NULL THEN parent_incarnation END,
             root_id = CASE WHEN :next_wait IS NOT NULL THEN root_id END,
             root_incarnation = CASE WHEN :next_wait IS NOT NULL THEN root_incarnation END
         WHERE session_id = :session AND session_incarnation = :incarnation
           AND parent_id IS :parent AND parent_incarnation IS :parent_incarnation
           AND reservation_id IS :reservation AND generation IS :generation
           AND revision = :revision AND life_id IS :life
           AND turn_id = :turn AND turn_life_id = :turn_life AND turn_revision = :turn_revision
           AND wait_id IS :previous_wait AND dispatch_attempt IS :attempt AND slot_held = :charged
           AND (:restarting = 0 OR provider_fence_id IS NULL)
           AND ((:confirmed = 1 AND phase IN ('submitting', 'running', 'unresolved'))
                OR (:confirmed = 0 AND :previous_wait IS NULL AND phase = 'input_committed')
                OR (:previous_wait IS NOT NULL AND provider_fence_id IS NULL
                    AND (phase = CASE WHEN :timeout = 1 AND :cold = 0
                                      THEN 'wait_closed' ELSE 'waiting' END
                         OR ((:restarting = 1 OR :released) AND phase = 'wait_expiring'))))
           AND (:next_wait IS NULL OR EXISTS (
                SELECT 1 FROM broker_delivery_generations AS delivery
                WHERE delivery.parent_id = owning.parent_id AND delivery.child_id = owning.session_id
                  AND delivery.generation = owning.generation AND delivery.state = 'active'))",
        )?
        .execute(named_params! {
            ":session": end.session.as_uuid(),
            ":incarnation": owner.incarnation,
            ":parent": owner.parent.map(|id| id.as_uuid()),
            ":parent_incarnation": owner.parent_incarnation,
            ":reservation": reservation,
            ":generation": owner.generation,
            ":revision": owner.revision,
            ":next_revision": revision,
            ":life": owner.life,
            ":turn": end.turn.turn.as_uuid(),
            ":turn_life": end.turn.life,
            ":turn_revision": end.turn.revision,
            ":attempt": attempt,
            ":charged": current.slot_held,
            ":confirmed": is_confirmed,
            ":previous_wait": previous_wait,
            ":timeout": timeout,
            ":released": released,
            ":cold": cold,
            ":next_wait": next_wait,
            ":restarting": restarting,
        })?;
    if changed != 1 {
        if previous_wait.is_some() && current.provider_fence.is_some() {
            return Err(refused("provider_turn_busy"));
        }
        return Err(refused("end_unconfirmed"));
    }
    if matches!(end.evidence, EndEvidence::DefinitelyUnsent(_)) {
        let freed = current.provider_fence.is_none()
            && fence.is_some_and(|proof| {
                attempt.is_none()
                    || super::dispatch::submission_transport(conn, end.session, current)
                        .is_ok_and(|transport| transport.is_some_and(|id| proof.ended(id)))
            });
        let cleared = conn.prepare_cached(
            "UPDATE broker_delivery_owner_operations
             SET person_key = NULL, person_request = NULL, person_turn = NULL,
                 person_verdict = NULL, person_ended_at = NULL
             WHERE reservation_id IS ?1 AND person_turn = ?2 AND session_id = ?3
               AND session_incarnation = ?4 AND (reservation_id IS NOT NULL OR (?5 AND person_verdict IS NULL))",
        )?
        .execute(params![
            reservation,
            end.turn.turn.as_uuid(),
            end.session.as_uuid(),
            owner.incarnation,
            freed
        ])?;
        if cleared != 0 {
            crate::kv::delete_hosted_message(conn, end.session, end.turn.turn)?;
        }
        clear_unsent_handoff(conn, end)?;
        conn.prepare_cached(
            "DELETE FROM session_restart_turns WHERE session_id = ?1 AND turn_id = ?2",
        )?
        .execute(params![end.session.as_bytes(), end.turn.turn.as_bytes()])?;
    }
    if reservation.is_none() || !matches!(end.evidence, EndEvidence::DefinitelyUnsent(_)) {
        // The owner update above accepts this end only if every attempt of the turn was refused.
        let unsent = matches!(end.evidence, EndEvidence::DefinitelyUnsent(_))
            && fence.is_none()
            && current.provider_fence.is_none()
            && crate::kv::hosted_message(conn, end.session, end.turn.turn)?.is_none();
        conn.prepare_cached(
            "UPDATE broker_delivery_owner_operations SET person_ended_at = ?4,
                 person_verdict = CASE WHEN ?6 THEN COALESCE(person_verdict, 'unsent')
                                       ELSE person_verdict END
             WHERE reservation_id IS ?1 AND person_turn = ?2 AND session_id = ?3
               AND session_incarnation = ?5 AND person_ended_at IS NULL",
        )?
        .execute(params![
            reservation,
            end.turn.turn.as_uuid(),
            end.session.as_uuid(),
            fleet_core::Timestamp::now().0,
            owner.incarnation,
            unsent
        ])?;
    }
    if let EndDisposition::Settle { record, report } = &end.disposition {
        if cold {
            if !crate::sessions::fail_parked(conn, end.session, BACKGROUND_WAIT_TIMEOUT)? {
                return Err(refused("parked_session_mismatch"));
            }
        } else {
            conn.prepare_cached(
                "DELETE FROM broker_delivery_cutover_dispositions
                 WHERE child_id = ?1 AND parent_id = ?2 AND generation = ?3
                   AND disposition = 'storage_error'",
            )?
            .execute(params![
                record.child.as_bytes(),
                record.parent.as_bytes(),
                record.generation
            ])?;
        }
        let same_parent = owner_snapshot(conn, record.parent)?
            .is_some_and(|parent| Some(parent.key.incarnation) == owner.parent_incarnation);
        if !settle(
            &guard_children(conn, [end.session])?,
            end.operation,
            record,
            data,
            (cold || *report) && same_parent,
            false,
        )? {
            return Err(refused("operation_mismatch"));
        }
        delivery.new_settlements.push(end.operation);
        // Nobody hears of this end, so automatic recovery does not continue the
        // turn that a stop cut. A message still starts the next one.
        if !*report && record.reason.as_deref() == Some("daemon_restarted") {
            conn.prepare_cached(
                "UPDATE sessions SET data = json_set(data, '$.interrupted.continued', json('true'))
                 WHERE id = ?1 AND json_extract(data, '$.interrupted.mid_turn') = 1",
            )?
            .execute([end.session.as_bytes().as_slice()])?;
        }
    }
    if matches!(end.disposition, EndDisposition::Quarantine) {
        let (Some(parent), Some(generation)) = (owner.parent, owner.generation) else {
            return Err(refused("turn_owner_mismatch"));
        };
        let changed = conn
            .prepare_cached(
                "UPDATE broker_delivery_generations SET state = 'quarantined', operation = ?4
             WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3 AND state = 'active'",
            )?
            .execute(params![
                parent.as_bytes(),
                end.session.as_bytes(),
                generation,
                end.operation
            ])?;
        if changed != 1 {
            return Err(refused("turn_owner_mismatch"));
        }
        conn.prepare_cached(
            "INSERT INTO broker_delivery_cutover_dispositions (child_id, parent_id, generation, disposition)
             VALUES (?1, ?2, ?3, 'storage_error') ON CONFLICT DO NOTHING",
        )?.execute(params![end.session.as_bytes(), parent.as_bytes(), generation])?;
    }
    let audit;
    let outcome = if let EndEvidence::PersonStop { connection, .. }
    | EndEvidence::PersonStopWaiting { connection, .. } = end.evidence
    {
        audit = serde_json::json!({"actor": "person", "connection": connection, "reason": "stale_owner_released"}).to_string();
        &audit
    } else {
        outcome
    };
    let pending = match end.disposition {
        EndDisposition::Settle { .. } => EFFECT_PROJECT_SETTLEMENT,
        _ => 0,
    };
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
            (operation_id, session_id, session_incarnation, reservation_id, kind,
             request_fingerprint, outcome, pending_effects)
         VALUES (?1, ?2, ?3, ?4, 'end_owner', ?5, ?6, ?7)",
    )?
    .execute(params![
        end.operation,
        end.session.as_uuid(),
        owner.incarnation,
        reservation,
        fingerprint.as_slice(),
        outcome,
        pending
    ])?;
    Ok(1)
}

fn check_parked_timeout(
    conn: &Connection,
    end: &EndOwner,
    current: OwnerSnapshot,
    wait: Uuid,
    witness: Uuid,
) -> Result<()> {
    let EndDisposition::Settle { record, .. } = &end.disposition else {
        return Err(refused("end_unconfirmed"));
    };
    let owner = end.owner;
    if current.reopening
        || owner.life != Some(end.turn.life)
        || end.turn.life <= 0
        || owner.reservation.is_none()
        || owner.parent_incarnation.is_none()
    {
        return Err(refused("end_unconfirmed"));
    }
    let fingerprint = super::fingerprint((
        owner,
        WaitingTurn {
            stamp: end.turn,
            wait,
        },
    ))?;
    let confirmed = conn
        .prepare_cached(
            "SELECT EXISTS (SELECT 1 FROM broker_delivery_owner_operations AS park
         JOIN broker_delivery_turn_owners AS owning ON owning.session_id = ?2
         WHERE park.operation_id = ?1 AND park.kind = 'confirmed_idle_park'
           AND park.session_id = owning.session_id AND park.request_fingerprint = ?3
           AND park.session_incarnation = owning.session_incarnation
           AND park.reservation_id = owning.reservation_id
           AND park.root_id = owning.root_id AND park.root_incarnation = owning.root_incarnation)",
        )?
        .query_row(
            params![witness, end.session.as_uuid(), fingerprint.as_slice()],
            |row| row.get::<_, bool>(0),
        )?;
    if !confirmed {
        return Err(refused("park_witness_mismatch"));
    }
    let Some((result, earlier)) = record.results.split_last() else {
        return Err(refused("parked_timeout_result_mismatch"));
    };
    if record.status != DelegationStatus::Failed
        || record.reason.as_deref() != Some(BACKGROUND_WAIT_TIMEOUT)
        || result.reason != record.reason
        || result.item.is_some()
        || !result.excerpt.is_empty()
        || earlier
            .iter()
            .any(|entry| entry.generation >= record.generation)
    {
        return Err(refused("parked_timeout_result_mismatch"));
    }
    let Some(mut previous) = generation(conn, GenerationId::from(record.as_ref()))? else {
        return Err(refused("parked_timeout_result_mismatch"));
    };
    let expected = &mut previous.record;
    expected.status = DelegationStatus::Failed;
    expected.phase = DelegationPhase::Idle;
    expected.reason.clone_from(&record.reason);
    expected.updated_at = result.finished_at;
    expected.waiting_on = None;
    expected.notified = false;
    expected.push_result(result.clone());
    if expected != record.as_ref() {
        return Err(refused("parked_timeout_result_mismatch"));
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub(in crate::broker_delivery) struct WaitExpiry {
    #[serde(default)]
    pub released_only: bool,
    reason: String,
    owner: InputOwner,
    turn: TurnStamp,
    wait: Uuid,
    pub transport: Option<DispatchTransport>,
}

fn transition_expired_wait(
    conn: &Connection,
    end: &EndOwner,
    fingerprint: &[u8; 32],
) -> Result<u64> {
    let EndEvidence::Waiting(wait) = end.evidence else {
        return Err(refused("end_unconfirmed"));
    };
    let owner = end.owner;
    let expiry;
    let (kind, outcome, before, after, revision) = match end.disposition {
        EndDisposition::ExpireWait(_)
        | EndDisposition::FailReleasedWait
        | EndDisposition::FailParkedWait => {
            let revision = owner
                .revision
                .checked_add(1)
                .ok_or_else(|| refused("owner_epoch_exhausted"))?;
            expiry = serde_json::to_string(&WaitExpiry {
                released_only: !matches!(end.disposition, EndDisposition::ExpireWait(_)),
                reason: "background_wait_timeout".into(),
                owner: InputOwner { revision, ..owner },
                turn: end.turn,
                wait,
                transport: match end.disposition {
                    EndDisposition::ExpireWait(transport) => transport,
                    _ => None,
                },
            })?;
            (
                "expire_wait",
                expiry.as_str(),
                "waiting",
                "wait_expiring",
                revision,
            )
        }
        EndDisposition::ConfirmExpiredWaitClose => (
            "confirm_expired_wait_close",
            "background_wait_closed",
            "wait_expiring",
            "wait_closed",
            owner.revision,
        ),
        _ => return Err(refused("turn_owner_mismatch")),
    };
    if let Some(matches) = super::operation_matches(conn, end.operation, kind, fingerprint)? {
        return if matches {
            Ok(0)
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    let reservation = owner.reservation.map(|reservation| reservation.as_uuid());
    let changed = conn.prepare_cached(
        "UPDATE broker_delivery_turn_owners AS owning SET phase = :after, revision = :next_revision
         WHERE session_id = :session AND session_incarnation = :incarnation
           AND parent_id IS :parent AND parent_incarnation IS :parent_incarnation
           AND reservation_id IS :reservation AND generation IS :generation
           AND revision = :revision AND life_id IS :life
           AND turn_id = :turn AND turn_life_id = :turn_life AND turn_revision = :turn_revision
           AND wait_id = :wait AND phase = :before AND reopening = 0
           AND provider_fence_id IS NULL AND dispatch_attempt IS NULL AND slot_held = 0
           AND (NOT :parked OR EXISTS (SELECT 1 FROM sessions
                                       WHERE id = owning.session_id AND state = 'parked'))
           AND EXISTS (SELECT 1 FROM broker_delivery_generations AS delivery
                       WHERE delivery.child_id = owning.session_id AND delivery.parent_id = :parent
                         AND delivery.generation = :generation AND delivery.state = 'active')",
    )?.execute(named_params! {
        ":session": end.session.as_uuid(),
        ":incarnation": owner.incarnation,
        ":parent": owner.parent.map(|parent| parent.as_uuid()),
        ":parent_incarnation": owner.parent_incarnation,
        ":reservation": reservation,
        ":generation": owner.generation,
        ":revision": owner.revision,
        ":next_revision": revision,
        ":life": owner.life,
        ":turn": end.turn.turn.as_uuid(),
        ":turn_life": end.turn.life,
        ":turn_revision": end.turn.revision,
        ":wait": wait,
        ":before": before,
        ":parked": matches!(end.disposition, EndDisposition::FailParkedWait),
        ":after": after,
    })?;
    if changed != 1 {
        return Err(refused(super::mismatch(conn, end.session, owner)?));
    }
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
         (operation_id, session_id, session_incarnation, reservation_id, kind, request_fingerprint, outcome)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?.execute(params![end.operation, end.session.as_uuid(), owner.incarnation, reservation,
        kind, fingerprint, outcome])?;
    Ok(1)
}

pub(in crate::broker_delivery) fn wait_expiry(
    conn: &Connection,
    session: SessionId,
    owner: OwnerSnapshot,
) -> Result<Option<WaitExpiry>> {
    let receipt = conn
        .prepare_cached(
            "SELECT outcome FROM broker_delivery_owner_operations
         WHERE session_id = ?1 AND session_incarnation = ?2 AND reservation_id IS ?3
           AND kind = 'expire_wait' ORDER BY sequence DESC LIMIT 1",
        )?
        .query_row(
            params![
                session.as_uuid(),
                owner.key.incarnation,
                owner
                    .key
                    .reservation
                    .map(|reservation| reservation.as_uuid())
            ],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    let Some(receipt) = receipt else {
        return Ok(None);
    };
    let receipt: WaitExpiry = super::operation_outcome(&receipt)?;
    Ok(Some(receipt).filter(|receipt| {
        receipt.owner == owner.key
            && Some(receipt.turn) == owner.turn
            && Some(receipt.wait) == owner.wait
    }))
}

fn clear_unsent_handoff(conn: &Connection, end: &EndOwner) -> Result<()> {
    conn.prepare_cached(
        "UPDATE sessions AS receiver SET data = json_remove(data, '$.handoff.due_sent')
         WHERE id = ?1 AND json_extract(data, '$.handoff.due_sent') IS NOT NULL
           AND EXISTS (
               SELECT 1 FROM broker_delivery_inputs AS input
               JOIN broker_delivery_owner_operations AS receipt ON receipt.operation_id = input.operation
               WHERE input.parent_id = receiver.id AND input.turn_id = ?2 AND input.steer_id = ?3
                 AND receipt.kind = 'accept_input' AND receipt.session_id = receiver.id
                 AND receipt.session_incarnation = ?4 AND receipt.reservation_id IS ?5
                 AND json_extract(input.data, '$.handoff_input.due') = json_extract(receiver.data, '$.handoff.due')
                 AND json_extract(input.data, '$.handoff_input.echo') = json_extract(receiver.data, '$.handoff.due_sent')
           )",
    )?.execute(params![
        end.session.as_uuid(),
        end.turn.turn.as_uuid(),
        Uuid::nil(),
        end.owner.incarnation,
        end.owner.reservation.map(|grant| grant.as_uuid()),
    ])?;
    Ok(())
}
