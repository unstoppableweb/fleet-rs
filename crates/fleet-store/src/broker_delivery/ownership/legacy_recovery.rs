use fleet_core::model::{
    Delegation, DelegationPhase, DelegationResult, DelegationStatus, HarnessKind,
};
use fleet_core::{EndpointId, ReservationId, SessionId, Timestamp};
use rusqlite::{Connection, named_params, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Result;
use crate::broker_delivery::{
    DeliveryTransaction, GenerationId, GenerationState, InputOwner, OwnerPhase, UnknownReason,
    generation, guard_children, legacy::EFFECT_PROJECT_SETTLEMENT, owner_snapshot, refused, settle,
};

/// The identifier-only snapshot captured by the upgrade, not the current session row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyHarnessSession {
    pub harness: HarnessKind,
    pub agent: Option<String>,
    pub endpoint: Option<EndpointId>,
    pub native_id: Option<String>,
}

/// Direct provider evidence or an override from the authenticated person Stop route.
#[derive(Debug, Clone, Serialize)]
pub enum LegacyReleaseEvidence {
    ConfirmedCessation(LegacyHarnessSession),
    PersonStop { connection: u64 },
}

/// A release of one exact legacy owner. Replays do not change a successor.
#[derive(Debug, Clone, Serialize)]
pub struct ReleaseLegacyOwner {
    pub operation: Uuid,
    pub session: SessionId,
    pub owner: InputOwner,
    pub evidence: LegacyReleaseEvidence,
    pub at: Timestamp,
}

#[derive(Debug, Clone, Copy)]
pub struct RecoveredCharge {
    pub session: SessionId,
    pub root: SessionId,
    incarnation: i64,
    reservation: Option<ReservationId>,
    generation: Option<u32>,
}

impl RecoveredCharge {
    pub fn matches(self, owner: InputOwner) -> bool {
        self.incarnation == owner.incarnation
            && self.reservation == owner.reservation
            && self.generation == owner.generation
    }
}

/// A page of the charges the broker must restore before admitting work.
pub fn recovery_charges(
    conn: &Connection,
    after: Option<SessionId>,
) -> Result<Vec<RecoveredCharge>> {
    let mut query = conn.prepare_cached(
        "SELECT owner.session_id, owner.root_id, owner.session_incarnation,
                owner.reservation_id, owner.generation
         FROM broker_delivery_turn_owners AS owner
         WHERE owner.slot_held = 1 AND owner.session_id > ?1
           AND (owner.phase = 'recovery_only' OR EXISTS (
               SELECT 1 FROM broker_delivery_generations AS delivery
               WHERE delivery.parent_id = owner.parent_id AND delivery.child_id = owner.session_id
                 AND delivery.generation = owner.generation AND delivery.state = 'active'))
         ORDER BY owner.session_id LIMIT 256",
    )?;
    let cursor = after
        .as_ref()
        .map_or(&[][..], |id| id.as_bytes().as_slice());
    let rows = query.query_map([cursor], |row| {
        Ok(RecoveredCharge {
            session: SessionId::from_uuid(row.get(0)?),
            root: SessionId::from_uuid(row.get(1)?),
            incarnation: row.get(2)?,
            reservation: row.get::<_, Option<Uuid>>(3)?.map(ReservationId::from_uuid),
            generation: row.get(4)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// The session still has a legacy execution fence, even if its row says stopped.
pub fn legacy_owner(conn: &Connection, session: SessionId) -> Result<Option<InputOwner>> {
    Ok(owner_snapshot(conn, session)?
        .filter(|owner| owner.phase == OwnerPhase::RecoveryOnly)
        .map(|owner| owner.key))
}

pub(in crate::broker_delivery) fn apply(
    conn: &Connection,
    release: &ReleaseLegacyOwner,
    delivery: &mut DeliveryTransaction<'_>,
) -> Result<u64> {
    const KIND: &str = "release_legacy_owner";
    let fingerprint = super::fingerprint(release)?;
    if let Some(matches) = super::operation_matches(conn, release.operation, KIND, &fingerprint)? {
        return if matches {
            Ok(0)
        } else {
            Err(refused("operation_mismatch"))
        };
    }
    let owner = release.owner;
    let session = release.session;
    let Some(current) = owner_snapshot(conn, session)?.filter(|current| current.key == owner)
    else {
        return Err(refused(super::mismatch(conn, session, owner)?));
    };
    if current.phase != OwnerPhase::RecoveryOnly || current.turn.is_some() || current.reopening {
        return Err(refused("legacy_owner_fenced"));
    }
    let (reason, audit) = match &release.evidence {
        LegacyReleaseEvidence::ConfirmedCessation(confirmed) => {
            let identity: Option<String> = conn.prepare_cached(
                "SELECT legacy_harness_session FROM broker_delivery_turn_owners WHERE session_id = ?1",
            )?.query_row([session.as_uuid()], |row| row.get(0))?;
            let identity = identity.as_deref().map(serde_json::from_str).transpose()?;
            if confirmed.native_id.as_ref().is_none_or(String::is_empty)
                || identity.as_ref() != Some(confirmed)
            {
                return Err(refused("legacy_cessation_mismatch"));
            }
            let reason = "legacy_provider_ceased";
            (
                reason,
                serde_json::json!({"actor": "provider", "reason": reason, "at": release.at}),
            )
        }
        LegacyReleaseEvidence::PersonStop { connection } => {
            let reason = "stale_legacy_owner_released";
            (
                reason,
                serde_json::json!({"actor": "person", "connection": connection, "reason": reason, "at": release.at}),
            )
        }
    };
    let next = owner
        .revision
        .checked_add(1)
        .ok_or_else(|| refused("owner_epoch_exhausted"))?;
    let changed = conn.prepare_cached(
        "UPDATE broker_delivery_turn_owners
         SET phase = 'idle', revision = :next, slot_held = 0, reservation_id = NULL,
             generation = NULL, parent_id = NULL, parent_incarnation = NULL,
             root_id = NULL, root_incarnation = NULL
         WHERE session_id = :session AND session_incarnation = :incarnation
           AND parent_id IS :parent AND parent_incarnation IS :parent_incarnation
           AND reservation_id IS :reservation AND generation IS :generation
           AND revision = :revision AND life_id IS :life AND slot_held = :held
           AND phase = 'recovery_only' AND reopening = 0 AND turn_id IS NULL
           AND wait_id IS NULL AND dispatch_attempt IS NULL AND provider_fence_id IS NULL",
    )?.execute(named_params! {
        ":session": session.as_uuid(), ":incarnation": owner.incarnation,
        ":parent": owner.parent.map(|id| id.as_uuid()), ":parent_incarnation": owner.parent_incarnation,
        ":reservation": owner.reservation.map(|id| id.as_uuid()), ":generation": owner.generation,
        ":revision": owner.revision, ":life": owner.life, ":held": current.slot_held,
        ":next": next,
    })?;
    if changed != 1 {
        return Err(refused("legacy_owner_fenced"));
    }
    match (current.slot_held, owner.parent, owner.generation) {
        (true, Some(parent), Some(number)) => {
            let id = GenerationId {
                parent,
                child: session,
                generation: number,
            };
            let (record, prestart) = match generation(conn, id)? {
                Some(active) if active.state == GenerationState::Active => (active.record, false),
                Some(imported)
                    if imported.state
                        == GenerationState::DeliveryUnknown(UnknownReason::Unproven)
                        && imported.record.status == DelegationStatus::Running =>
                {
                    let changed = conn
                        .prepare_cached(
                            "UPDATE broker_delivery_generations
                         SET state = 'active', unknown_reason = NULL, legacy_frozen = 0
                         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3
                           AND state = 'delivery_unknown' AND operation IS NULL",
                        )?
                        .execute(params![parent.as_uuid(), session.as_uuid(), number])?;
                    if changed != 1 {
                        return Err(refused("reservation_stale"));
                    }
                    (imported.record, false)
                }
                None => (
                    crate::delegations::get(conn, session)?
                        .filter(|record| {
                            GenerationId::from(record) == id && !record.status.is_terminal()
                        })
                        .ok_or_else(|| refused("reservation_stale"))?,
                    true,
                ),
                Some(_) => return Err(refused("reservation_stale")),
            };
            let record = stopped(record, reason, release.at);
            if !settle(
                &guard_children(conn, [session])?,
                release.operation,
                &record,
                &serde_json::to_string(&record)?,
                false,
                prestart,
            )? {
                return Err(refused("operation_mismatch"));
            }
            delivery.new_settlements.push(release.operation);
        }
        (false, None, None) => {}
        _ => return Err(refused("legacy_owner_fenced")),
    }
    let effects = if current.slot_held {
        EFFECT_PROJECT_SETTLEMENT
    } else {
        0
    };
    conn.prepare_cached(
        "INSERT INTO broker_delivery_owner_operations
         (operation_id, session_id, session_incarnation, reservation_id, kind, request_fingerprint,
          outcome, pending_effects)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?
    .execute(params![
        release.operation,
        session.as_uuid(),
        owner.incarnation,
        owner.reservation.map(|id| id.as_uuid()),
        KIND,
        fingerprint.as_slice(),
        audit.to_string(),
        effects
    ])?;
    Ok(1)
}

fn stopped(mut record: Delegation, reason: &str, now: Timestamp) -> Delegation {
    record.status = DelegationStatus::Stopped;
    record.phase = DelegationPhase::Idle;
    record.reason = Some(reason.into());
    record.waiting_on = None;
    record.notified = false;
    record.updated_at = now;
    record.push_result(DelegationResult {
        unconfirmed_children: Vec::new(),
        generation: record.generation,
        status: record.status,
        item: None,
        excerpt: String::new(),
        reason: record.reason.clone(),
        finished_at: now,
    });
    record
}
