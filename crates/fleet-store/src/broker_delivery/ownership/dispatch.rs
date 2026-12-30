use fleet_core::SessionId;
use rusqlite::{Connection, OptionalExtension, named_params, params};
use serde::{Deserialize, Deserializer, Serialize};
use uuid::Uuid;

use crate::Result;
use crate::broker_delivery::{InputOwner, OwnerSnapshot, TurnStamp, owner_snapshot, refused};

/// A checked send attempt within one immutable turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum DispatchAttempt {
    First,
    Retry,
}

/// What the adapter knows about enqueue for the exact attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum DispatchVerdict {
    Sent,
    DefinitelyRefused,
    Unknown,
    #[serde(rename = "UnchargedTimeout")]
    RetireUnchargedUnknown,
}

/// The supervisor's process identity, never just a PID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TransportProcess {
    pub pid: u32,
    pub start_time: u64,
}

/// Positive evidence about where the exact submission executes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DispatchTransport {
    InProcess,
    Process(TransportProcess),
    /// Only read, never stored: a process of another boot of the computer. It is gone.
    #[serde(skip)]
    Ended,
}

impl DispatchTransport {
    /// No process outlives its boot, but its group ID can name another program after it. When
    /// one of the two boots is not known, the process itself decides.
    pub(in crate::broker_delivery) fn of_boot(self, then: Option<Uuid>, now: Option<Uuid>) -> Self {
        match (self, then.zip(now)) {
            (Self::Process(_), Some((then, now))) if then != now => Self::Ended,
            _ => self,
        }
    }
}

/// Claim transport permission, or record its outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum DispatchUpdate {
    Submit,
    SubmitWithTransport(DispatchTransport),
    Resolve(DispatchVerdict),
}

#[derive(Serialize, Deserialize)]
struct Submission {
    turn: TurnStamp,
    attempt: i64,
    transport: DispatchTransport,
    /// Missing in rows written before this field existed.
    #[serde(default, deserialize_with = "stored_boot")]
    boot: Option<Uuid>,
}

/// A boot that is nil or not readable counts as none: the process itself decides.
pub(super) fn stored_boot<'de, D: Deserializer<'de>>(row: D) -> Result<Option<Uuid>, D::Error> {
    let boot = serde_json::from_value(serde_json::Value::deserialize(row)?).ok();
    Ok(boot.filter(|id: &Uuid| !id.is_nil()))
}

pub(in crate::broker_delivery) fn submission_transport(
    conn: &Connection,
    session: SessionId,
    owner: OwnerSnapshot,
) -> Result<Option<DispatchTransport>> {
    let outcome: Option<String> = conn
        .prepare_cached(
            "SELECT outcome FROM broker_delivery_owner_operations
         WHERE session_id = ?1 AND session_incarnation = ?2 AND reservation_id IS ?3
           AND kind = 'dispatch' AND (outcome = 'submitting' OR substr(outcome, 1, 1) = '{')
         ORDER BY sequence DESC LIMIT 1",
        )?
        .query_row(
            params![
                session.as_uuid(),
                owner.key.incarnation,
                owner.key.reservation.map(|id| id.as_uuid())
            ],
            |row| row.get(0),
        )
        .optional()?;
    let Some(outcome) = outcome.filter(|value| value != "submitting") else {
        return Ok(None);
    };
    let submission: Submission = super::operation_outcome(&outcome)?;
    let transport = (submission.transport).of_boot(submission.boot, *crate::kv::BOOT);
    Ok(
        (Some(submission.turn) == owner.turn && Some(submission.attempt) == owner.dispatch_attempt)
            .then_some(transport),
    )
}

/// A dispatch transition for the owner and turn captured by the actor.
/// Only a newly committed `Submit` (one affected row) permits enqueue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct DispatchOwner {
    pub operation: Uuid,
    pub session: SessionId,
    pub owner: InputOwner,
    pub turn: TurnStamp,
    pub attempt: DispatchAttempt,
    pub update: DispatchUpdate,
}

/// Compares the journal receipt to an exact transition. A receipt is evidence
/// for recovery, not permission to call the adapter.
pub fn dispatch_receipt_matches(conn: &Connection, change: DispatchOwner) -> Result<Option<bool>> {
    super::operation_matches(
        conn,
        change.operation,
        "dispatch",
        &super::fingerprint(change)?,
    )
}

pub(in crate::broker_delivery) fn apply(conn: &Connection, change: DispatchOwner) -> Result<u64> {
    let DispatchOwner {
        operation,
        session,
        owner,
        turn,
        attempt,
        update,
    } = change;
    let fingerprint = super::fingerprint(change)?;
    if let Some(matches) = super::operation_matches(conn, operation, "dispatch", &fingerprint)? {
        return if matches {
            Ok(0)
        } else {
            Err(refused("operation_mismatch"))
        };
    }

    let number: i64 = match attempt {
        DispatchAttempt::First => 1,
        DispatchAttempt::Retry => 2,
    };
    let prior = match attempt {
        DispatchAttempt::First => None,
        DispatchAttempt::Retry => Some(1_i64),
    };
    let retire_uncharged = matches!(
        update,
        DispatchUpdate::Resolve(DispatchVerdict::RetireUnchargedUnknown)
    );
    let revision = if retire_uncharged {
        owner
            .revision
            .checked_add(1)
            .ok_or_else(|| refused("owner_epoch_exhausted"))?
    } else {
        owner.revision
    };
    let (submit, phase, next_phase, prior_attempt, outcome) = match update {
        DispatchUpdate::Submit | DispatchUpdate::SubmitWithTransport(_) => {
            (true, "input_committed", "submitting", prior, "submitting")
        }
        DispatchUpdate::Resolve(verdict) => {
            let (next_phase, outcome) = match verdict {
                DispatchVerdict::Sent => ("running", "sent"),
                DispatchVerdict::DefinitelyRefused => ("input_committed", "definitely_refused"),
                DispatchVerdict::Unknown => ("unresolved", "submission_unknown"),
                DispatchVerdict::RetireUnchargedUnknown => ("idle", "submission_unknown"),
            };
            (false, "submitting", next_phase, Some(number), outcome)
        }
    };
    let reservation = owner.reservation.map(|id| id.as_uuid());
    let changed = conn.prepare_cached(
        "UPDATE broker_delivery_turn_owners
         SET phase = :next_phase, revision = :next_revision,
             dispatch_attempt = CASE WHEN :retire_uncharged = 0 THEN :attempt END,
             turn_id = CASE WHEN :retire_uncharged = 0 THEN turn_id END,
             turn_life_id = CASE WHEN :retire_uncharged = 0 THEN turn_life_id END,
             turn_revision = CASE WHEN :retire_uncharged = 0 THEN turn_revision END
         WHERE session_id = :session AND session_incarnation = :incarnation
           AND parent_id IS :parent AND parent_incarnation IS :parent_incarnation
           AND reservation_id IS :reservation AND generation IS :generation
           AND revision = :revision AND life_id IS :life
           AND turn_id = :turn AND turn_life_id = :turn_life AND turn_revision = :turn_revision
           AND phase = :phase AND dispatch_attempt IS :prior_attempt
           AND (:retire_uncharged = 0 OR (generation IS NULL AND slot_held = 0 AND wait_id IS NULL))
           AND (:submit = 0 OR (reopening = 0 AND provider_fence_id IS NULL AND turn_life_id = life_id))",
    )?.execute(named_params! {
        ":session": session.as_uuid(),
        ":incarnation": owner.incarnation,
        ":parent": owner.parent.map(|id| id.as_uuid()),
        ":parent_incarnation": owner.parent_incarnation,
        ":reservation": reservation,
        ":generation": owner.generation,
        ":revision": owner.revision,
        ":next_revision": revision,
        ":retire_uncharged": retire_uncharged,
        ":life": owner.life,
        ":turn": turn.turn.as_uuid(),
        ":turn_life": turn.life,
        ":turn_revision": turn.revision,
        ":attempt": number,
        ":prior_attempt": prior_attempt,
        ":phase": phase,
        ":next_phase": next_phase,
        ":submit": submit,
    })?;
    if changed != 1 {
        let current = owner_snapshot(conn, session)?;
        let reason = match current {
            Some(current) if current.key == owner => match update {
                _ if current.turn != Some(turn) => "turn_owner_mismatch",
                _ if retire_uncharged && (current.slot_held || owner.generation.is_some()) => {
                    "receiver_busy"
                }
                _ if submit && current.reopening => "reopen_in_progress",
                _ if submit && current.provider_fence.is_some() => "provider_turn_busy",
                _ if submit && current.dispatch_attempt.is_some_and(|n| n >= number) => {
                    "dispatch_attempt_already_claimed"
                }
                _ if submit && attempt == DispatchAttempt::Retry => "dispatch_retry_not_proven",
                _ => "turn_owner_mismatch",
            },
            _ => super::mismatch(conn, session, owner)?,
        };
        return Err(refused(reason));
    }
    let submission;
    let outcome = if let DispatchUpdate::SubmitWithTransport(transport) = update {
        submission = serde_json::to_string(&Submission {
            turn,
            attempt: number,
            transport,
            boot: *crate::kv::BOOT,
        })?;
        &submission
    } else {
        outcome
    };
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
            (operation_id, session_id, session_incarnation, reservation_id, kind, request_fingerprint, outcome)
         VALUES (?1, ?2, ?3, ?4, 'dispatch', ?5, ?6)",
    )?.execute(params![operation, session.as_uuid(), owner.incarnation, reservation, fingerprint.as_slice(), outcome])?;
    Ok(1)
}
