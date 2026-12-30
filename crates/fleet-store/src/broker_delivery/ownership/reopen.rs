use fleet_core::{ReservationId, SessionId, TurnId};
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ValueRef};
use rusqlite::{Connection, OptionalExtension, named_params, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Result;
use crate::broker_delivery::{DispatchTransport, InputOwner, TurnStamp, refused};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum OwnerPhase {
    Idle,
    Reserved,
    InputCommitted,
    Submitting,
    Running,
    Waiting,
    WaitExpiring,
    WaitClosed,
    Unresolved,
    RecoveryOnly,
}

impl FromSql for OwnerPhase {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value.as_str()? {
            "idle" => Ok(Self::Idle),
            "reserved" => Ok(Self::Reserved),
            "input_committed" => Ok(Self::InputCommitted),
            "submitting" => Ok(Self::Submitting),
            "running" => Ok(Self::Running),
            "waiting" => Ok(Self::Waiting),
            "wait_expiring" => Ok(Self::WaitExpiring),
            "wait_closed" => Ok(Self::WaitClosed),
            "unresolved" => Ok(Self::Unresolved),
            "recovery_only" => Ok(Self::RecoveryOnly),
            _ => Err(FromSqlError::InvalidType),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct OwnerSnapshot {
    pub key: InputOwner,
    pub turn: Option<TurnStamp>,
    pub wait: Option<Uuid>,
    pub phase: OwnerPhase,
    pub reopening: bool,
    pub slot_held: bool,
    pub dispatch_attempt: Option<i64>,
    pub provider_fence: Option<Uuid>,
}

impl OwnerSnapshot {
    /// A persisted dispatch cannot be forgotten just because its actor is gone.
    pub fn has_dispatch_fence(self) -> bool {
        self.turn.is_some()
            && matches!(
                self.phase,
                OwnerPhase::Submitting | OwnerPhase::Running | OwnerPhase::Unresolved
            )
    }

    /// A cold owner needs exact proof or an audited person override.
    pub fn has_execution_fence(self) -> bool {
        self.has_dispatch_fence()
            || self.provider_fence.is_some()
            || self.phase == OwnerPhase::WaitExpiring
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ReopenUpdate {
    Begin,
    Abort,
    FinishRow,
    InstallLife,
    InstallFreshLife,
    ReleaseUnusedLife,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ReopenOwner {
    pub operation: Uuid,
    pub session: SessionId,
    pub expected: OwnerSnapshot,
    pub update: ReopenUpdate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ProviderFence {
    pub operation: Uuid,
    pub session: SessionId,
    pub owner: InputOwner,
    pub turn: TurnId,
    pub update: ProviderFenceUpdate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ProviderFenceUpdate {
    Start(Option<DispatchTransport>),
    End,
    RestartCessation { start: Uuid },
    PersonStop { connection: u64 },
}

#[derive(Serialize, Deserialize)]
struct ProviderObservation {
    life: i64,
    turn: TurnId,
    transport: Option<DispatchTransport>,
    /// Missing in rows written before this field existed.
    #[serde(default, deserialize_with = "super::dispatch::stored_boot")]
    boot: Option<Uuid>,
}

pub(in crate::broker_delivery) fn provider_transport(
    conn: &Connection,
    session: SessionId,
    owner: OwnerSnapshot,
) -> Result<Option<(Uuid, DispatchTransport)>> {
    let Some(turn) = owner.provider_fence else {
        return Ok(None);
    };
    let latest: Option<(Uuid, String)> = conn
        .prepare_cached(
            "SELECT operation_id, outcome FROM broker_delivery_owner_operations
         WHERE session_id = ?1 AND session_incarnation = ?2 AND kind = 'provider_fence'
         ORDER BY sequence DESC LIMIT 1",
        )?
        .query_row(params![session.as_uuid(), owner.key.incarnation], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;
    let Some((operation, outcome)) = latest.filter(|(_, outcome)| outcome.starts_with('{')) else {
        return Ok(None);
    };
    let observed: ProviderObservation = super::operation_outcome(&outcome)?;
    Ok(observed.transport.and_then(|transport| {
        let transport = transport.of_boot(observed.boot, *crate::kv::BOOT);
        (Some(observed.life) == owner.key.life && observed.turn.as_uuid() == turn)
            .then_some((operation, transport))
    }))
}

pub(in crate::broker_delivery) fn provider_fence(
    conn: &Connection,
    change: ProviderFence,
) -> Result<()> {
    let ProviderFence {
        operation,
        session,
        owner,
        turn,
        update,
    } = change;
    let kind = "provider_fence";
    let fingerprint = super::fingerprint(change)?;
    if let Some(matches) = super::operation_matches(conn, operation, kind, &fingerprint)? {
        return if matches {
            Ok(())
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    if let ProviderFenceUpdate::RestartCessation { start } = update {
        let current = owner_snapshot(conn, session)?.filter(|current| {
            current.key == owner && current.provider_fence == Some(turn.as_uuid())
        });
        let Some(current) = current else {
            return Err(refused("provider_cessation_mismatch"));
        };
        if provider_transport(conn, session, current)?
            .is_none_or(|(operation, _)| operation != start)
        {
            return Err(refused("provider_cessation_mismatch"));
        }
    }
    if matches!(update, ProviderFenceUpdate::PersonStop { .. })
        && !owner_snapshot(conn, session)?.is_some_and(|current| {
            current.key == owner && current.provider_fence == Some(turn.as_uuid())
        })
    {
        return Err(refused("provider_cessation_mismatch"));
    }
    let life = owner.life.ok_or_else(|| refused("actor_life_stale"))?;
    let starts = matches!(update, ProviderFenceUpdate::Start(_));
    let next = starts.then(|| turn.as_uuid());
    let expected = (!starts).then(|| turn.as_uuid());
    let reservation = owner.reservation.map(|reservation| reservation.as_uuid());
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_turn_owners SET provider_fence_id = :next
         WHERE session_id = :session AND session_incarnation = :incarnation
           AND parent_id IS :parent AND parent_incarnation IS :parent_incarnation
           AND reservation_id IS :reservation AND generation IS :generation
           AND revision = :revision AND life_id = :life
           AND phase NOT IN ('recovery_only', 'wait_expiring', 'wait_closed')
           AND (provider_fence_id IS :expected OR provider_fence_id IS :next)",
        )?
        .execute(named_params! {
            ":next": next,
            ":session": session.as_uuid(),
            ":incarnation": owner.incarnation,
            ":parent": owner.parent.map(|parent| parent.as_uuid()),
            ":parent_incarnation": owner.parent_incarnation,
            ":reservation": reservation,
            ":generation": owner.generation,
            ":revision": owner.revision,
            ":life": owner.life,
            ":expected": expected,
        })?;
    if changed != 1 {
        return Err(refused(super::mismatch(conn, session, owner)?));
    }
    let observation;
    let outcome = match update {
        ProviderFenceUpdate::Start(transport) => {
            observation = serde_json::to_string(&ProviderObservation {
                life,
                turn,
                transport,
                boot: *crate::kv::BOOT,
            })?;
            &observation
        }
        ProviderFenceUpdate::End => "provider_ended",
        ProviderFenceUpdate::RestartCessation { .. } => "provider_restart_cessation",
        ProviderFenceUpdate::PersonStop { connection } => {
            observation = serde_json::json!({
                "actor": "person", "connection": connection, "reason": "stale_owner_released",
                "turn": turn,
            })
            .to_string();
            &observation
        }
    };
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
         (operation_id, session_id, session_incarnation, reservation_id, kind, request_fingerprint, outcome)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?.execute(params![operation, session.as_uuid(), owner.incarnation, reservation, kind,
        fingerprint.as_slice(), outcome])?;
    Ok(())
}

pub fn owner_snapshot(conn: &Connection, session: SessionId) -> Result<Option<OwnerSnapshot>> {
    let owner = conn
        .prepare_cached(
            "SELECT session_incarnation, parent_id, parent_incarnation, reservation_id, generation,
                revision, life_id, turn_id, turn_life_id, turn_revision, wait_id, phase,
                reopening, slot_held, dispatch_attempt, provider_fence_id
         FROM broker_delivery_turn_owners WHERE session_id = ?1",
        )?
        .query_row([session.as_uuid()], |row| {
            let turn = row
                .get::<_, Option<Uuid>>(7)?
                .map(|turn| -> rusqlite::Result<_> {
                    Ok(TurnStamp {
                        turn: TurnId::from_uuid(turn),
                        life: row.get(8)?,
                        revision: row.get(9)?,
                    })
                })
                .transpose()?;
            Ok(OwnerSnapshot {
                key: InputOwner {
                    incarnation: row.get(0)?,
                    parent: row.get::<_, Option<Uuid>>(1)?.map(SessionId::from_uuid),
                    parent_incarnation: row.get(2)?,
                    reservation: row.get::<_, Option<Uuid>>(3)?.map(ReservationId::from_uuid),
                    generation: row.get(4)?,
                    revision: row.get(5)?,
                    life: row.get(6)?,
                },
                turn,
                wait: row.get(10)?,
                phase: row.get(11)?,
                reopening: row.get(12)?,
                slot_held: row.get(13)?,
                dispatch_attempt: row.get(14)?,
                provider_fence: row.get(15)?,
            })
        })
        .optional();
    owner.map_err(|e| crate::StoreError::from(e).in_table("broker_delivery_turn_owners"))
}

pub(in crate::broker_delivery) fn apply(conn: &Connection, change: ReopenOwner) -> Result<()> {
    let ReopenOwner {
        operation,
        session,
        expected,
        update,
    } = change;
    let kind = "reopen_owner";
    let fingerprint = super::fingerprint((session, expected, update))?;
    if let Some(matches) = super::operation_matches(conn, operation, kind, &fingerprint)? {
        return if matches {
            Ok(())
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    let key = expected.key;
    let outcome = if update == ReopenUpdate::Abort {
        if !expected.reopening {
            return Err(refused("turn_owner_mismatch"));
        }
        let changed = conn.prepare_cached(
            "UPDATE broker_delivery_turn_owners SET reopening = 0
             WHERE session_id = ?1 AND session_incarnation = ?2 AND revision = ?3 AND reopening = 1",
        )?.execute(params![session.as_uuid(), key.incarnation, key.revision])?;
        if changed == 0 {
            return Ok(());
        }
        "reopen_aborted"
    } else {
        advance_reopen(conn, session, expected, update)?
    };
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
         (operation_id, session_id, session_incarnation, reservation_id, kind, request_fingerprint, outcome)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?.execute(params![operation, session.as_uuid(), key.incarnation,
        key.reservation.map(|reservation| reservation.as_uuid()), kind, fingerprint.as_slice(), outcome])?;
    Ok(())
}

fn advance_reopen(
    conn: &Connection,
    session: SessionId,
    expected: OwnerSnapshot,
    update: ReopenUpdate,
) -> Result<&'static str> {
    if owner_snapshot(conn, session)? != Some(expected) {
        return Err(refused(super::mismatch(conn, session, expected.key)?));
    }
    if expected.phase == OwnerPhase::RecoveryOnly {
        return Err(refused("legacy_owner_fenced"));
    }
    let key = expected.key;
    let settled = matches!(
        expected.phase,
        OwnerPhase::Idle | OwnerPhase::Reserved | OwnerPhase::Waiting
    ) && expected.dispatch_attempt.is_none()
        && expected.provider_fence.is_none();
    let (revision, life, reopening, outcome) = match (update, expected.reopening) {
        (ReopenUpdate::ReleaseUnusedLife, false)
            if settled
                && matches!(expected.phase, OwnerPhase::Idle | OwnerPhase::Reserved)
                && key.life == Some(key.revision)
                && expected.turn.is_none()
                && expected.wait.is_none() =>
        {
            let revision = key
                .revision
                .checked_add(1)
                .ok_or_else(|| refused("owner_epoch_exhausted"))?;
            (revision, None, false, "unused_life_released")
        }
        (ReopenUpdate::InstallFreshLife, false)
            if settled
                && matches!(expected.phase, OwnerPhase::Idle | OwnerPhase::Reserved)
                && key.life.is_none()
                && expected.turn.is_none()
                && expected.wait.is_none() =>
        {
            let revision = key
                .revision
                .checked_add(1)
                .ok_or_else(|| refused("owner_epoch_exhausted"))?;
            (revision, Some(revision), false, "actor_installed")
        }
        (ReopenUpdate::Begin, false) if settled => {
            let revision = key
                .revision
                .checked_add(1)
                .ok_or_else(|| refused("owner_epoch_exhausted"))?;
            (revision, key.life, true, "reopen_begun")
        }
        (ReopenUpdate::Begin, true) => return Err(refused("reopen_in_progress")),
        (ReopenUpdate::FinishRow, true) if settled => {
            (key.revision, key.life, false, "reopen_finished")
        }
        (ReopenUpdate::InstallLife, true) if settled => {
            (key.revision, Some(key.revision), false, "actor_installed")
        }
        (_, false) if update != ReopenUpdate::Begin => return Err(refused("turn_owner_mismatch")),
        _ => return Err(refused("receiver_busy")),
    };
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_turn_owners SET revision = ?1, life_id = ?2, reopening = ?3
         WHERE session_id = ?4 AND session_incarnation = ?5 AND revision = ?6
           AND reopening = ?7 AND life_id IS ?8 AND parent_id IS ?9 AND parent_incarnation IS ?10
           AND reservation_id IS ?11 AND generation IS ?12",
        )?
        .execute(params![
            revision,
            life,
            reopening,
            session.as_uuid(),
            key.incarnation,
            key.revision,
            expected.reopening,
            key.life,
            key.parent.map(|parent| parent.as_uuid()),
            key.parent_incarnation,
            key.reservation.map(|reservation| reservation.as_uuid()),
            key.generation
        ])?;
    if changed != 1 {
        return Err(refused(super::mismatch(conn, session, key)?));
    }
    Ok(outcome)
}
