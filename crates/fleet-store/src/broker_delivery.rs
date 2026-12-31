//! Durable records for the delegation broker. Legacy delivery does not use
//! these records. Only a completed import enables the new store operations.

use std::sync::Arc;
use std::time::Instant;

use fleet_core::event::TurnInput;
use fleet_core::model::{Delegation, DelegationResult, DelegationStatus, Session};
use fleet_core::{ItemId, ReservationId, SessionId, Timestamp, TurnId};
use parking_lot::MutexGuard;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::ops::{ItemSeqs, Op};
use crate::slot_reservation::{ReservationAuthority, SlotReservationProof, ValidatedReservation};
use crate::{MAX_PAGE_LIMIT, Result, StoreError, WriteCmd};

pub mod cutover;
mod legacy;
mod ownership;
pub mod steer;

pub use ownership::dispatch::{
    DispatchAttempt, DispatchOwner, DispatchTransport, DispatchUpdate, DispatchVerdict,
    TransportProcess, dispatch_receipt_matches,
};
pub use ownership::end::{EndDisposition, EndEvidence, EndOwner};
pub use ownership::followup::held as held_followups;
pub use ownership::launch::{LaunchGrant, LaunchLineage, lineage as launch_lineage};
pub use ownership::legacy_recovery::{
    LegacyHarnessSession, LegacyReleaseEvidence, RecoveredCharge, ReleaseLegacyOwner, legacy_owner,
    recovery_charges,
};
pub use ownership::start_owner;
pub(crate) use ownership::wake::prune_person_wakes;
pub use ownership::wake::{PersonVerdict, PersonWake, person_verdict, person_wake_session};

#[derive(Debug)]
pub enum WaitExpiryState {
    Clear,
    Marked,
    Legacy,
}

pub fn wait_expiry_state(conn: &Connection, child: SessionId) -> Result<WaitExpiryState> {
    let snapshot = conn.unchecked_transaction()?;
    if !wait_expired(&snapshot, child)? {
        return Ok(WaitExpiryState::Clear);
    }
    if let Some(owner) = owner_snapshot(&snapshot, child)?
        && owner.phase == OwnerPhase::WaitExpiring
        && ownership::end::wait_expiry(&snapshot, child, owner)?
            .is_some_and(|mark| mark.released_only)
    {
        return Ok(WaitExpiryState::Marked);
    }
    Ok(WaitExpiryState::Legacy)
}

pub fn wait_expired(conn: &Connection, child: SessionId) -> Result<bool> {
    Ok(conn.prepare_cached(
        "SELECT EXISTS (
           SELECT 1 FROM broker_delivery_turn_owners AS owner
           JOIN sessions AS child ON child.id = owner.session_id
           WHERE owner.session_id = ?1 AND (owner.phase IN ('wait_expiring', 'wait_closed') OR EXISTS (
               SELECT 1 FROM broker_delivery_generations AS gen
               JOIN broker_delivery_owner_operations AS ended ON ended.operation_id = gen.operation
               JOIN broker_delivery_owner_operations AS closed ON closed.reservation_id = ended.reservation_id
               WHERE gen.child_id = child.id AND gen.parent_id = child.parent_id
                 AND gen.generation = (SELECT max(generation) FROM broker_delivery_generations
                     WHERE child_id = child.id AND parent_id = child.parent_id)
                 AND gen.state = 'settled' AND json_extract(gen.data, '$.reason') = 'background_wait_timeout'
                 AND ended.kind = 'end_owner' AND ended.session_id = owner.session_id
                 AND ended.session_incarnation = owner.session_incarnation
                 AND closed.session_id = ended.session_id AND closed.session_incarnation = ended.session_incarnation
                 AND closed.kind = 'confirm_expired_wait_close' AND closed.sequence < ended.sequence)))",
    )?.query_row([child.as_uuid()], |row| row.get(0))?)
}

/// The exact launch request used to issue and transfer a rowless grant.
#[derive(Debug, Clone)]
pub struct LaunchAdmission {
    pub operation: Uuid,
    pub record: Delegation,
    pub reservation: SlotReservationProof,
    pub lineage: LaunchLineage,
    pub followups: Arc<[Uuid]>,
}

/// The receiver owner that an input attempt observed before its next await.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputOwner {
    pub incarnation: i64,
    pub parent: Option<SessionId>,
    pub parent_incarnation: Option<i64>,
    pub reservation: Option<ReservationId>,
    pub generation: Option<u32>,
    pub revision: i64,
    pub life: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnStamp {
    pub life: i64,
    pub turn: TurnId,
    pub revision: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WaitingTurn {
    pub stamp: TurnStamp,
    pub wait: Uuid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeReservation {
    pub operation: Uuid,
    pub receiver: SessionId,
    pub predecessor: InputOwner,
    pub waiting: WaitingTurn,
    pub reservation: ReservationId,
}

pub use ownership::reopen::{
    OwnerPhase, OwnerSnapshot, ProviderFence, ProviderFenceUpdate, ReopenOwner, ReopenUpdate,
    owner_snapshot,
};

/// An idle receiver and its expected lineage before admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct StartOwner {
    pub incarnation: i64,
    pub revision: i64,
    pub life: Option<i64>,
    pub parent_incarnation: i64,
    pub root_incarnation: i64,
    pub predecessor: Option<u32>,
}

/// Stable identity and paging key for one child's generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationId {
    pub parent: SessionId,
    pub child: SessionId,
    pub generation: u32,
}

impl From<&Delegation> for GenerationId {
    fn from(record: &Delegation) -> Self {
        Self {
            parent: record.parent,
            child: record.child,
            generation: record.generation,
        }
    }
}

/// Durable disposition of one generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationState {
    Active,
    Settled,
    DeliveryUnknown(UnknownReason),
    RepairPending,
    Quarantined,
}

/// Why a legacy generation has no eligible report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnknownReason {
    Unproven,
    Pruned,
}

/// A generation snapshot with its report disposition, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Generation {
    pub state: GenerationState,
    pub record: Delegation,
    pub report: bool,
    pub accepted_by: Option<Uuid>,
    /// The starting slot grant, not an indication that a slot is still held.
    pub reservation: Option<ReservationId>,
    /// A steer with this report ended without an echo. Only the unread reads tell it.
    pub repeat: bool,
}

/// Durable state of the one-time import.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Activation {
    Inactive,
    Importing(Uuid),
    Active(Uuid),
}

/// Slot on a turn that accepted the input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputTarget {
    pub turn: TurnId,
    pub steer: Option<Uuid>,
}

/// The input and the exact ordered report IDs accepted with it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Acceptance {
    pub parent: SessionId,
    pub target: InputTarget,
    pub input: TurnInput,
    pub reports: Vec<GenerationId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct HandoffInput {
    pub due: ItemId,
    pub echo: ItemId,
}

#[derive(Serialize)]
struct OwnedAcceptanceData<'a> {
    #[serde(flatten)]
    acceptance: &'a Acceptance,
    handoff_input: HandoffInput,
}

#[derive(Debug, Clone, Serialize)]
pub struct SendBinding {
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub hosted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hosted_message: Option<String>,
    pub key: [u8; 32],
    pub request: [u8; 32],
}

#[derive(Debug, Clone, Default)]
pub struct InputConditions {
    pub send: Option<SendBinding>,
    pub compaction: bool,
    pub waiting: Option<WaitingTurn>,
    pub superseding: Option<TurnStamp>,
    pub deadline: Option<Instant>,
    pub handoff: Option<HandoffInput>,
    pub followups: Arc<[Uuid]>,
}

/// Writes performed by the store's group-committing writer.
#[derive(Debug, Clone)]
pub enum Write {
    BeginImport(Uuid),
    /// Record an independently observed settlement after the legacy sender
    /// is fenced. The caller owns the fence and must never infer this from a
    /// legacy row, mark, or missing transcript item.
    RecordFencedSettlement {
        import: Uuid,
        generation: GenerationId,
        result: DelegationResult,
    },
    ImportLegacy {
        import: Uuid,
        child: SessionId,
    },
    UpsertLegacy {
        import: Uuid,
        record: Delegation,
    },
    Activate(Uuid),
    /// Activates legacy snapshots for inspection without importing runnable reports.
    ActivateCutover(Uuid),
    RecordRepairProof {
        import: Uuid,
        generation: GenerationId,
        result: DelegationResult,
    },
    RepairLegacy {
        import: Uuid,
        generation: GenerationId,
    },
    Start(Delegation),
    /// Start a generation using the broker's live slot grant for its child.
    StartReserved {
        record: Delegation,
        reservation: SlotReservationProof,
    },
    StartOwned {
        operation: Uuid,
        record: Delegation,
        reservation: SlotReservationProof,
        reservation_id: ReservationId,
        expected: StartOwner,
    },
    ReplaceUnusedReservation {
        operation: Uuid,
        child: SessionId,
        expected: InputOwner,
        replacement: ReservationId,
        proof: SlotReservationProof,
    },
    ClaimWake {
        wake: WakeReservation,
        proof: SlotReservationProof,
        person: Option<PersonWake>,
    },
    UndoWake {
        operation: Uuid,
        wake: WakeReservation,
        owner: InputOwner,
    },
    ReopenOwner(Box<ReopenOwner>),
    ProviderFence(Box<ProviderFence>),
    IssueLaunch(Box<LaunchAdmission>),
    MaterializeLaunch {
        admission: Box<LaunchAdmission>,
        session: Box<Session>,
    },
    CancelRowlessLaunch(LaunchGrant),
    FinishRowlessLaunch {
        operation: Uuid,
        reservation: ReservationId,
        failed: bool,
        reason: String,
    },
    HoldFollowup {
        id: Uuid,
        sender: SessionId,
        target: SessionId,
    },
    DiscardHeldFollowup(Uuid),
    RecoverHeldFollowup(Uuid),
    FailHeldFollowup(Uuid),
    /// Marks the reports of cut runs that recovery does not continue (`cutover::tell_left`).
    TellLeft(Timestamp),
    DeleteOwnedSession {
        operation: Uuid,
        session: SessionId,
        owner: InputOwner,
    },
    Settle {
        operation: Uuid,
        record: Delegation,
        report: bool,
    },
    SettleBroker {
        operation: Uuid,
        record: Delegation,
        report: bool,
    },
    ProjectSettlement {
        operation: Uuid,
        generation: GenerationId,
    },
    Accept {
        operation: Uuid,
        acceptance: Acceptance,
    },
    AcceptOwned {
        operation: Uuid,
        acceptance: Acceptance,
        owner: InputOwner,
        conditions: InputConditions,
    },
    DispatchOwner(Box<DispatchOwner>),
    EndOwner(Box<EndOwner>),
    RestartEnd(Box<EndOwner>, cutover::RestartFence),
    SettleUnused {
        operation: Uuid,
        record: Delegation,
        owner: InputOwner,
        report: bool,
        restart: bool,
    },
    ReleaseLegacyOwner(Box<ReleaseLegacyOwner>),
    Steer(steer::Write),
    Quarantine {
        operation: Uuid,
        generation: GenerationId,
    },
    RecordStorageError(GenerationId),
    RecordOwnedSettlementError {
        generation: GenerationId,
        owner: InputOwner,
        turn: TurnStamp,
    },
}

#[derive(Debug)]
pub(crate) enum Prepared {
    Command {
        command: Box<Write>,
        data: String,
    },
    Materialize {
        admission: Box<LaunchAdmission>,
        row: Box<Op>,
        record_json: String,
    },
}

pub(crate) struct DeliveryTransaction<'writer> {
    authority: Option<&'writer ReservationAuthority>,
    reservations: Vec<ValidatedReservation>,
    new_settlements: Vec<Uuid>,
    pub(crate) input_deadline: Option<Instant>,
}

impl<'writer> DeliveryTransaction<'writer> {
    pub(crate) fn new(authority: Option<&'writer ReservationAuthority>) -> Self {
        Self {
            authority,
            reservations: Vec::new(),
            new_settlements: Vec::new(),
            input_deadline: None,
        }
    }

    pub(crate) fn mark(&self) -> (usize, usize, Option<Instant>) {
        (
            self.reservations.len(),
            self.new_settlements.len(),
            self.input_deadline,
        )
    }

    pub(crate) fn rollback_to(
        &mut self,
        (reservations, settlements, deadline): (usize, usize, Option<Instant>),
    ) {
        self.reservations.truncate(reservations);
        self.new_settlements.truncate(settlements);
        self.input_deadline = deadline;
    }

    pub(crate) fn lock_reservations(&mut self) -> Result<Vec<MutexGuard<'_, bool>>> {
        ValidatedReservation::lock_for_commit(&mut self.reservations)
    }
}

pub(crate) fn check_input_deadline(deadline: Option<Instant>) -> Result<()> {
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(refused("reopen_timeout"));
    }
    Ok(())
}

impl Write {
    pub(crate) fn prepare(self: Box<Self>, now: Timestamp) -> Result<Prepared> {
        if let Self::MaterializeLaunch { admission, session } = *self {
            let record = &admission.record;
            if session.id != record.child
                || session.parent != Some(record.parent)
                || session.root != record.root
                || session.depth != record.depth
            {
                return Err(refused("reservation_stale"));
            }
            let row = WriteCmd::create_session(*session);
            return Ok(Prepared::Materialize {
                record_json: serde_json::to_string(record)?,
                admission,
                row: Box::new(row.prepare(now)?),
            });
        }
        let data = match self.as_ref() {
            Self::RecordFencedSettlement { result, .. }
            | Self::RecordRepairProof { result, .. } => serde_json::to_string(result)?,
            Self::Start(record)
            | Self::StartReserved { record, .. }
            | Self::StartOwned { record, .. }
            | Self::Settle { record, .. }
            | Self::SettleUnused { record, .. }
            | Self::SettleBroker { record, .. }
            | Self::UpsertLegacy { record, .. } => serde_json::to_string(record)?,
            Self::EndOwner(end) => match &end.disposition {
                EndDisposition::Settle { record, .. } => serde_json::to_string(record)?,
                _ => String::new(),
            },
            Self::AcceptOwned {
                acceptance,
                conditions:
                    InputConditions {
                        handoff: Some(handoff_input),
                        ..
                    },
                ..
            } => serde_json::to_string(&OwnedAcceptanceData {
                acceptance,
                handoff_input: *handoff_input,
            })?,
            Self::Accept { acceptance, .. }
            | Self::AcceptOwned { acceptance, .. }
            | Self::Steer(steer::Write::Echo { acceptance, .. }) => {
                serde_json::to_string(acceptance)?
            }
            _ => String::new(),
        };
        Ok(Prepared::Command {
            command: self,
            data,
        })
    }
}

/// Reads whether the records are authoritative.
pub fn activation(conn: &Connection) -> Result<Activation> {
    let value = conn
        .prepare_cached(
            "SELECT import_id, activated FROM broker_delivery_activation WHERE singleton = 1",
        )?
        .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    Ok(match value {
        Some((import, true)) => Activation::Active(import),
        Some((import, false)) => Activation::Importing(import),
        None => Activation::Inactive,
    })
}

fn require_active(conn: &Connection) -> Result<()> {
    if matches!(activation(conn)?, Activation::Active(_)) {
        Ok(())
    } else {
        Err(refused("broker delivery is not active"))
    }
}

pub(crate) fn claim_current_session_deletion(conn: &Connection, session: SessionId) -> Result<()> {
    if matches!(activation(conn)?, Activation::Active(_)) {
        if let Some(owner) = owner_snapshot(conn, session)? {
            ownership::delete::claim(conn, Uuid::now_v7(), session, owner.key)?;
        } else if session_visibility(conn, session)?.is_some() {
            return Err(StoreError::Corrupt("session has no broker owner".into()));
        }
    }
    Ok(())
}

fn require_import(conn: &Connection, import: Uuid) -> Result<()> {
    if activation(conn)? == Activation::Importing(import) {
        Ok(())
    } else {
        Err(refused("broker delivery import is not current"))
    }
}

pub(crate) fn require_ordinary_delegation_write(
    conn: &Connection,
    id: GenerationId,
    terminal: bool,
) -> Result<()> {
    match activation(conn)? {
        Activation::Importing(_) => Err(refused("legacy delegation write requires the import ID")),
        Activation::Active(_) if terminal => Err(refused("legacy settlement writes are sealed")),
        Activation::Active(_) => {
            require_open_legacy_generation(conn, id)?;
            let retired_or_newer: bool = conn.prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM broker_delivery_generations
                 WHERE parent_id = ?1 AND child_id = ?2 AND (generation > ?3 OR (generation = ?3 AND (
                   state IN ('settled', 'repair_pending', 'quarantined')
                   OR json_extract(data, '$.status') IN ('completed', 'failed', 'stopped')))))",
            )?.query_row(params![id.parent.as_bytes(), id.child.as_bytes(), id.generation], |row| row.get(0))?;
            if retired_or_newer {
                return Err(refused(
                    "delegation generation is retired or no longer current",
                ));
            }
            Ok(())
        }
        Activation::Inactive => Ok(()),
    }
}

fn require_open_legacy_generation(conn: &Connection, id: GenerationId) -> Result<()> {
    let retired_or_newer: bool = conn.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM delegations WHERE child_id = ?2 AND (
           parent_id != ?1 OR json_extract(data, '$.generation') > ?3 OR
           (json_extract(data, '$.generation') = ?3 AND status IN ('completed', 'failed', 'stopped'))))
         OR EXISTS (SELECT 1 FROM broker_delivery_owner_operations WHERE session_id = ?2
           AND parent_id = ?1 AND generation = ?3 AND kind = 'launch_grant'
           AND outcome IN ('launch_cancelled_before_session', 'launch_failed_before_session'))",
    )?.query_row(params![id.parent.as_bytes(), id.child.as_bytes(), id.generation], |row| row.get(0))?;
    if retired_or_newer {
        return Err(refused(
            "delegation generation is retired or no longer current",
        ));
    }
    Ok(())
}

fn refused(reason: &str) -> StoreError {
    StoreError::Refused(reason.into())
}

fn session_visibility(conn: &Connection, session: SessionId) -> Result<Option<bool>> {
    Ok(conn
        .prepare_cached("SELECT hidden = 0 FROM sessions WHERE id = ?1")?
        .query_row([session.as_bytes().as_slice()], |row| row.get(0))
        .optional()?)
}

struct ChildWrite<'conn>(&'conn Connection);

fn guard_children(
    conn: &Connection,
    children: impl IntoIterator<Item = SessionId>,
) -> Result<ChildWrite<'_>> {
    for child in children {
        if session_visibility(conn, child)?.is_none() {
            return Err(refused("child session does not exist"));
        }
    }
    Ok(ChildWrite(conn))
}

fn read_generation(row: &rusqlite::Row<'_>) -> Result<Generation> {
    let state: String = row.get(0)?;
    let state = match state.as_str() {
        "active" => GenerationState::Active,
        "settled" => GenerationState::Settled,
        "delivery_unknown" => {
            GenerationState::DeliveryUnknown(match row.get::<_, String>(4)?.as_str() {
                "unproven" => UnknownReason::Unproven,
                "pruned" => UnknownReason::Pruned,
                _ => return Err(StoreError::Corrupt("unknown legacy disposition".into())),
            })
        }
        "repair_pending" => GenerationState::RepairPending,
        "quarantined" => GenerationState::Quarantined,
        _ => {
            return Err(StoreError::Corrupt(
                "unknown broker generation state".into(),
            ));
        }
    };
    Ok(Generation {
        state,
        record: crate::repo::json_col(row, 1)
            .map_err(|e| e.in_table("broker_delivery_generations"))?,
        report: row.get(2)?,
        accepted_by: row.get(3)?,
        reservation: row.get::<_, Option<Uuid>>(5)?.map(ReservationId::from_uuid),
        repeat: row.as_ref().column_count() > 6 && row.get(6)?,
    })
}

/// Reads one generation, including non-runnable legacy rows.
pub fn generation(conn: &Connection, id: GenerationId) -> Result<Option<Generation>> {
    let mut statement = conn.prepare_cached(
        "SELECT state, data, report, accepted_by, unknown_reason, reservation_id FROM broker_delivery_generations
         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3",
    )?;
    let mut rows = statement.query(params![
        id.parent.as_bytes(),
        id.child.as_bytes(),
        id.generation
    ])?;
    rows.next()?.map(read_generation).transpose()
}

/// Reads the original settlement receipt, before any acceptance or cleanup.
pub fn settlement_receipt(conn: &Connection, operation: Uuid) -> Result<Option<Generation>> {
    let mut statement = conn.prepare_cached(
        "SELECT state, data, receipt_report, NULL, unknown_reason, reservation_id FROM broker_delivery_generations
         WHERE state = 'settled' AND operation = ?1",
    )?;
    let mut rows = statement.query([operation])?;
    rows.next()?.map(read_generation).transpose()
}

/// Checks whether this exact owned settlement committed as a quarantine.
pub fn owned_quarantine_receipt(
    conn: &Connection,
    operation: Uuid,
    generation: GenerationId,
) -> Result<bool> {
    Ok(conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM broker_delivery_generations AS delivery
         JOIN broker_delivery_owner_operations AS journal ON journal.operation_id = delivery.operation
         WHERE delivery.operation = ?1 AND delivery.parent_id = ?2 AND delivery.child_id = ?3
           AND delivery.generation = ?4 AND delivery.state = 'quarantined'
           AND journal.session_id = delivery.child_id AND journal.kind = 'end_owner'
           AND journal.outcome = 'quarantined')",
    )?.query_row(params![operation, generation.parent.as_bytes(), generation.child.as_bytes(), generation.generation], |row| row.get(0))?)
}

/// Reads the original input and report IDs of a committed acceptance.
pub fn acceptance_receipt(conn: &Connection, operation: Uuid) -> Result<Option<Acceptance>> {
    let data: Option<String> = conn
        .prepare_cached("SELECT data FROM broker_delivery_inputs WHERE operation = ?1")?
        .query_row([operation], |row| row.get(0))
        .optional()?;
    data.map(|data| serde_json::from_str(&data).map_err(Into::into))
        .transpose()
}

/// Lists active markers in stable key order, optionally restricted to one parent.
pub fn active(
    conn: &Connection,
    parent: Option<SessionId>,
    after: Option<GenerationId>,
    limit: u32,
) -> Result<Vec<Generation>> {
    page(conn, parent, after, limit, false)
}

/// Lists only unaccepted reports of a visible parent after activation.
pub fn unread(
    conn: &Connection,
    parent: SessionId,
    after: Option<GenerationId>,
    limit: u32,
) -> Result<Vec<Generation>> {
    if !matches!(activation(conn)?, Activation::Active(_)) {
        return Ok(Vec::new());
    }
    page(conn, Some(parent), after, limit, true)
}

/// Reads one runnable unread report by its exact generation.
pub fn unread_generation(conn: &Connection, id: GenerationId) -> Result<Option<Generation>> {
    if !matches!(activation(conn)?, Activation::Active(_)) {
        return Ok(None);
    }
    let mut statement = conn.prepare_cached(
        "SELECT state, data, report, accepted_by, unknown_reason, reservation_id, EXISTS (SELECT 1 FROM broker_delivery_steer_reports AS r WHERE (r.parent_id, r.child_id, r.generation) = (broker_delivery_generations.parent_id, broker_delivery_generations.child_id, broker_delivery_generations.generation)) FROM broker_delivery_generations
         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3
           AND report = 1 AND accepted_by IS NULL
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_steer_reports AS fence
               WHERE fence.parent_id = ?1 AND fence.child_id = ?2 AND fence.generation = ?3 AND (SELECT phase FROM broker_delivery_steers WHERE operation = fence.operation) <> 'released')
           AND EXISTS (SELECT 1 FROM sessions WHERE id = ?1 AND hidden = 0)",
    )?;
    let mut rows = statement.query(params![
        id.parent.as_bytes(),
        id.child.as_bytes(),
        id.generation
    ])?;
    rows.next()?.map(read_generation).transpose()
}

/// Why a turn is refused that names a report which is not unread.
pub const NOT_UNREAD: &str = "report is not unread for this parent";

/// Those of `ids` that a turn or an echo has accepted. No report becomes unread again after that.
pub fn accepted(conn: &Connection, ids: &[GenerationId]) -> Result<Vec<GenerationId>> {
    let mut taken = conn.prepare_cached(
        "SELECT 1 FROM broker_delivery_generations
         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3 AND accepted_by IS NOT NULL",
    )?;
    let mut accepted = Vec::new();
    for id in ids {
        if taken.exists(params![
            id.parent.as_bytes(),
            id.child.as_bytes(),
            id.generation
        ])? {
            accepted.push(*id);
        }
    }
    Ok(accepted)
}

/// Pages visible idle or running parents with potentially runnable reports.
pub fn unread_wake_parents(
    conn: &Connection,
    after: Option<SessionId>,
    limit: u32,
) -> Result<Vec<SessionId>> {
    let after = after.map_or([0; 16], |id| *id.as_bytes());
    let mut query = conn.prepare_cached(
        "SELECT parent.id FROM sessions AS parent
         WHERE parent.id > ?1 AND parent.hidden = 0 AND parent.state IN ('idle', 'running')
           AND EXISTS (SELECT 1 FROM broker_delivery_generations AS report
                       WHERE report.parent_id = parent.id
                         AND report.report = 1 AND report.accepted_by IS NULL)
         ORDER BY parent.id LIMIT ?2",
    )?;
    let parents = query
        .query_map(params![after, limit.min(MAX_PAGE_LIMIT)], |row| {
            Ok(SessionId::from_uuid(row.get(0)?))
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(parents)
}

fn page(
    conn: &Connection,
    parent: Option<SessionId>,
    after: Option<GenerationId>,
    limit: u32,
    unread: bool,
) -> Result<Vec<Generation>> {
    if let (Some(parent), Some(after)) = (parent, after)
        && parent != after.parent
    {
        return Err(StoreError::BadCursor);
    }
    let parent_bytes = parent.map(|id| *id.as_bytes());
    let after_parent = after.map_or([0; 16], |id| *id.parent.as_bytes());
    let after_child = after.map_or([0; 16], |id| *id.child.as_bytes());
    let after_generation = after.map_or(-1, |id| i64::from(id.generation));
    let sql = match (unread, parent.is_some()) {
        (true, _) => {
            "SELECT state, data, report, accepted_by, unknown_reason, reservation_id, EXISTS (SELECT 1 FROM broker_delivery_steer_reports AS r WHERE (r.parent_id, r.child_id, r.generation) = (broker_delivery_generations.parent_id, broker_delivery_generations.child_id, broker_delivery_generations.generation)) FROM broker_delivery_generations
         WHERE report = 1 AND accepted_by IS NULL AND parent_id = ?1
         AND NOT EXISTS (SELECT 1 FROM broker_delivery_steer_reports AS fence
             WHERE fence.parent_id = broker_delivery_generations.parent_id
               AND fence.child_id = broker_delivery_generations.child_id
               AND fence.generation = broker_delivery_generations.generation AND (SELECT phase FROM broker_delivery_steers WHERE operation = fence.operation) <> 'released')
         AND EXISTS(SELECT 1 FROM sessions WHERE id = ?1 AND hidden = 0)
         AND (parent_id, child_id, generation) > (?2, ?3, ?4)
         ORDER BY parent_id, child_id, generation LIMIT ?5"
        }
        (false, true) => {
            "SELECT state, data, report, accepted_by, unknown_reason, reservation_id FROM broker_delivery_generations
         WHERE state = 'active' AND parent_id = ?1
         AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions AS failed
             WHERE failed.child_id = broker_delivery_generations.child_id
               AND failed.parent_id = ?1
               AND failed.generation = broker_delivery_generations.generation
               AND failed.disposition = 'storage_error')
         AND (parent_id, child_id, generation) > (?2, ?3, ?4)
         ORDER BY parent_id, child_id, generation LIMIT ?5"
        }
        (false, false) => {
            "SELECT state, data, report, accepted_by, unknown_reason, reservation_id FROM broker_delivery_generations
         WHERE state = 'active' AND (parent_id, child_id, generation) > (?2, ?3, ?4)
         AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions AS failed
             WHERE failed.child_id = broker_delivery_generations.child_id
               AND failed.parent_id = broker_delivery_generations.parent_id
               AND failed.generation = broker_delivery_generations.generation
               AND failed.disposition = 'storage_error')
         ORDER BY parent_id, child_id, generation LIMIT ?5"
        }
    };
    let mut statement = conn.prepare_cached(sql)?;
    let mut rows = statement.query(params![
        parent_bytes,
        after_parent,
        after_child,
        after_generation,
        limit.min(MAX_PAGE_LIMIT)
    ])?;
    let mut output = Vec::new();
    while let Some(row) = rows.next()? {
        output.push(read_generation(row)?);
    }
    Ok(output)
}

/// Counts only active markers of this parent, not retired legacy generations.
pub fn count_active_children(conn: &Connection, parent: SessionId) -> Result<u64> {
    let count: i64 = conn.prepare_cached(
        "SELECT COUNT(*) FROM broker_delivery_generations WHERE parent_id = ?1 AND state = 'active'
         AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions AS failed
             WHERE failed.child_id = broker_delivery_generations.child_id
               AND failed.parent_id = ?1
               AND failed.generation = broker_delivery_generations.generation
               AND failed.disposition = 'storage_error')",
    )?.query_row([parent.as_bytes().as_slice()], |row| row.get(0))?;
    u64::try_from(count).map_err(|_| StoreError::Corrupt("invalid active generation count".into()))
}

impl Prepared {
    pub(crate) fn needs_own_transaction(&self) -> bool {
        match self {
            Self::Materialize { .. } => true,
            Self::Command { command, .. } => matches!(
                command.as_ref(),
                Write::StartReserved { .. }
                    | Write::StartOwned { .. }
                    | Write::ReplaceUnusedReservation { .. }
                    | Write::AcceptOwned { .. }
                    | Write::DispatchOwner(_)
                    | Write::EndOwner(_)
                    | Write::RestartEnd(..)
                    | Write::SettleUnused { .. }
                    | Write::RecordOwnedSettlementError { .. }
                    | Write::ReleaseLegacyOwner(_)
                    | Write::ClaimWake { .. }
                    | Write::UndoWake { .. }
                    | Write::ReopenOwner(_)
                    | Write::ProviderFence(_)
                    | Write::IssueLaunch(_)
                    | Write::CancelRowlessLaunch(_)
                    | Write::FinishRowlessLaunch { .. }
                    | Write::HoldFollowup { .. }
                    | Write::DiscardHeldFollowup(_)
                    | Write::RecoverHeldFollowup(_)
                    | Write::FailHeldFollowup(_)
                    | Write::DeleteOwnedSession { .. }
            ),
        }
    }

    pub(crate) fn apply(
        &self,
        conn: &Connection,
        seqs: &mut ItemSeqs,
        close_deadline: &mut crate::acp_lifecycle::CommitDeadline,
        delivery: &mut DeliveryTransaction<'_>,
    ) -> Result<u64> {
        let (command, data) = match self {
            Self::Command { command, data } => (command.as_ref(), data),
            Self::Materialize {
                admission,
                row,
                record_json,
            } => {
                require_active(conn)?;
                let record = &admission.record;
                let reservation = admission.reservation.validate(record, delivery.authority)?;
                let id = reservation.id();
                let incarnation = ownership::launch::claim_materialization(
                    conn,
                    admission.operation,
                    record,
                    id,
                    admission.lineage,
                    &admission.followups,
                )?;
                row.apply(conn, seqs, close_deadline, delivery)?;
                conn.prepare_cached(
                    "INSERT INTO broker_delivery_turn_owners (session_id, session_incarnation)
                     VALUES (?1, ?2)",
                )?
                .execute(params![record.child.as_uuid(), incarnation])?;
                let expected = StartOwner {
                    incarnation,
                    revision: 0,
                    life: None,
                    parent_incarnation: admission.lineage.parent,
                    root_incarnation: admission.lineage.root,
                    predecessor: None,
                };
                ownership::reserve(conn, record, expected, id)?;
                start(
                    &guard_children(conn, [record.child])?,
                    record,
                    record_json,
                    Some(id.as_uuid()),
                )?;
                ownership::launch::finish_materialization(
                    conn,
                    admission.operation,
                    record.child,
                    incarnation,
                )?;
                delivery.reservations.push(reservation);
                return Ok(1);
            }
        };
        match command {
            Write::BeginImport(import) => {
                conn.prepare_cached(
                    "INSERT INTO broker_delivery_activation (singleton, import_id, activated)
                     VALUES (1, ?1, 0) ON CONFLICT DO NOTHING",
                )?
                .execute([import])?;
                require_import(conn, *import)?;
            }
            Write::RecordFencedSettlement {
                import,
                generation,
                result,
            } => {
                require_import(conn, *import)?;
                let writer = guard_children(conn, [generation.child])?;
                legacy::record_fenced_settlement(&writer, *generation, result, data)?;
            }
            Write::ImportLegacy { import, child } => {
                require_import(conn, *import)?;
                legacy::import_legacy(conn, *child)?;
            }
            Write::UpsertLegacy { import, record } => {
                require_import(conn, *import)?;
                let writer = guard_children(conn, [record.child])?;
                legacy::upsert_legacy(&writer, record, data)?;
            }
            Write::Activate(import) => legacy::activate(conn, *import)?,
            Write::ActivateCutover(import) => cutover::activate(conn, *import)?,
            Write::RecordRepairProof {
                import,
                generation,
                result,
            } => {
                legacy::require_repair(conn, *import)?;
                let writer = guard_children(conn, [generation.child])?;
                legacy::record_repair_proof(&writer, *generation, result, data)?;
            }
            Write::RepairLegacy { import, generation } => {
                legacy::require_repair(conn, *import)?;
                let writer = guard_children(conn, [generation.child])?;
                legacy::repair(&writer, *generation)?;
            }
            Write::IssueLaunch(admission) => {
                require_active(conn)?;
                let record = &admission.record;
                let reservation = admission.reservation.validate(record, delivery.authority)?;
                ownership::launch::issue(
                    conn,
                    admission.operation,
                    record,
                    reservation.id(),
                    admission.lineage,
                    &admission.followups,
                )?;
                delivery.reservations.push(reservation);
            }
            Write::MaterializeLaunch { .. } => {
                return Err(StoreError::Corrupt(
                    "unprepared launch materialization".into(),
                ));
            }
            Write::Start(record) => {
                require_active(conn)?;
                start(&guard_children(conn, [record.child])?, record, data, None)?;
            }
            Write::StartReserved {
                record,
                reservation,
            } => {
                require_active(conn)?;
                if cutover::inspection_only(conn)? {
                    return Err(refused("turn_owner_required"));
                }
                let writer = guard_children(conn, [record.child])?;
                require_open_legacy_generation(conn, GenerationId::from(record))?;
                let reservation = reservation.validate(record, delivery.authority)?;
                let id = reservation.id();
                #[cfg(test)]
                tests::pause_reserved_insert(id);
                start(&writer, record, data, Some(id.as_uuid()))?;
                delivery.reservations.push(reservation);
            }
            Write::StartOwned {
                operation,
                record,
                reservation,
                reservation_id,
                expected,
            } => {
                require_active(conn)?;
                let fingerprint = ownership::fingerprint((expected, reservation_id, record))?;
                if let Some(matches) =
                    ownership::operation_matches(conn, *operation, "start_owner", &fingerprint)?
                {
                    return if matches {
                        Ok(1)
                    } else {
                        Err(refused("operation_mismatch"))
                    };
                }
                let reservation = reservation.validate(record, delivery.authority)?;
                if reservation.id() != *reservation_id {
                    return Err(refused("reservation_stale"));
                }
                ownership::reserve(conn, record, *expected, *reservation_id)?;
                let writer = guard_children(conn, [record.child])?;
                #[cfg(test)]
                tests::pause_reserved_insert(*reservation_id);
                start(&writer, record, data, Some(reservation_id.as_uuid()))?;
                conn.prepare_cached(
                    "INSERT INTO broker_delivery_owner_operations
                     (operation_id, session_id, session_incarnation, reservation_id, kind,
                      request_fingerprint, outcome)
                     VALUES (?1, ?2, ?3, ?4, 'start_owner', ?5, 'reserved')",
                )?
                .execute(params![
                    operation,
                    record.child.as_uuid(),
                    expected.incarnation,
                    reservation_id.as_uuid(),
                    fingerprint.as_slice()
                ])?;
                delivery.reservations.push(reservation);
            }
            Write::ReplaceUnusedReservation {
                operation,
                child,
                expected,
                replacement,
                proof,
            } => {
                require_active(conn)?;
                if let Some(grant) = ownership::replace_unused_reservation(
                    conn,
                    *operation,
                    *child,
                    *expected,
                    *replacement,
                    proof,
                    delivery.authority,
                )? {
                    delivery.reservations.push(grant);
                }
            }
            Write::ClaimWake {
                wake,
                proof,
                person,
            } => {
                require_active(conn)?;
                if let Some(grant) =
                    ownership::wake::claim(conn, *wake, proof, delivery.authority, *person)?
                {
                    delivery.reservations.push(grant);
                }
            }
            Write::UndoWake {
                operation,
                wake,
                owner,
            } => {
                require_active(conn)?;
                ownership::wake::undo(conn, *operation, *wake, *owner)?;
            }
            Write::ReopenOwner(update) => {
                require_active(conn)?;
                ownership::reopen::apply(conn, **update)?;
            }
            Write::ProviderFence(change) => {
                require_active(conn)?;
                ownership::reopen::provider_fence(conn, **change)?;
            }
            Write::CancelRowlessLaunch(grant) => {
                require_active(conn)?;
                ownership::launch::cancel_rowless(conn, *grant)?;
            }
            Write::FinishRowlessLaunch {
                operation,
                reservation,
                failed,
                reason,
            } => {
                require_active(conn)?;
                ownership::launch::finish_rowless(conn, *operation, *reservation, *failed, reason)?;
            }
            Write::HoldFollowup { id, sender, target } => {
                require_active(conn)?;
                ownership::followup::hold(conn, *id, *sender, *target)?;
            }
            Write::DiscardHeldFollowup(id) => {
                require_active(conn)?;
                ownership::followup::discard(conn, *id)?;
            }
            Write::RecoverHeldFollowup(id) | Write::FailHeldFollowup(id) => {
                require_active(conn)?;
                let restarted = matches!(command, Write::RecoverHeldFollowup(_));
                if let Some((session, item)) = ownership::followup::recover(conn, *id, restarted)? {
                    return (WriteCmd::UpsertItem { session, item })
                        .prepare(Timestamp::now())?
                        .apply(conn, seqs, close_deadline, delivery);
                }
            }
            Write::TellLeft(since) => {
                require_active(conn)?;
                cutover::tell_left(conn, *since)?;
            }
            Write::DeleteOwnedSession {
                operation,
                session,
                owner,
            } => {
                require_active(conn)?;
                return if ownership::delete::claim(conn, *operation, *session, *owner)? {
                    crate::ops::delete_session_rows(conn, seqs, session.as_bytes())
                } else {
                    Ok(0)
                };
            }
            Write::Settle {
                operation,
                record,
                report,
            }
            | Write::SettleBroker {
                operation,
                record,
                report,
            } => {
                require_active(conn)?;
                ownership::end::refuse_unowned_settlement(conn, GenerationId::from(record))?;
                let prestart = matches!(command, Write::SettleBroker { .. });
                if prestart && session_visibility(conn, record.child)?.is_none() {
                    ownership::launch::require_no_grant(conn, GenerationId::from(record))?;
                    legacy::settle_rowless(conn, record, data)?;
                    return Ok(1);
                }
                if settle(
                    &guard_children(conn, [record.child])?,
                    *operation,
                    record,
                    data,
                    *report,
                    prestart,
                )? {
                    delivery.new_settlements.push(*operation);
                }
            }
            Write::ProjectSettlement {
                operation,
                generation,
            } => {
                require_active(conn)?;
                let writer = guard_children(conn, [generation.child])?;
                if delivery.new_settlements.contains(operation) {
                    return Err(refused(
                        "projection requires a committed settlement receipt",
                    ));
                }
                return legacy::project_settlement(&writer, *generation, *operation);
            }
            Write::Accept {
                operation,
                acceptance,
            } => {
                require_active(conn)?;
                if cutover::inspection_only(conn)? {
                    return Err(refused("turn_owner_required"));
                }
                accept(conn, *operation, acceptance, data, false)?;
            }
            Write::AcceptOwned {
                operation,
                acceptance,
                owner,
                conditions,
            } => {
                require_active(conn)?;
                if ownership::accept(conn, *operation, acceptance, data, *owner, conditions)?
                    && let Some(deadline) = conditions.deadline
                {
                    delivery.input_deadline = Some(
                        delivery
                            .input_deadline
                            .map_or(deadline, |previous| previous.min(deadline)),
                    );
                }
            }
            Write::DispatchOwner(change) => {
                require_active(conn)?;
                return ownership::dispatch::apply(conn, **change);
            }
            Write::EndOwner(end) => {
                require_active(conn)?;
                return ownership::end::apply(conn, end, data, delivery, None);
            }
            Write::RestartEnd(end, fence) => {
                require_active(conn)?;
                return ownership::end::apply(conn, end, data, delivery, Some(fence));
            }
            Write::SettleUnused {
                operation,
                record,
                owner,
                report,
                restart,
            } => {
                require_active(conn)?;
                return ownership::end::settle_unused(
                    conn,
                    *operation,
                    record,
                    *owner,
                    (*report, *restart),
                    data,
                    delivery,
                );
            }
            Write::ReleaseLegacyOwner(release) => {
                require_active(conn)?;
                return ownership::legacy_recovery::apply(conn, release, delivery);
            }
            Write::Steer(command) => steer::apply(conn, command, data)?,
            Write::Quarantine {
                operation,
                generation,
            } => {
                require_active(conn)?;
                ownership::end::refuse_unowned_settlement(conn, *generation)?;
                let writer = guard_children(conn, [generation.child])?;
                let changed = writer.0.prepare_cached(
                    "UPDATE broker_delivery_generations SET state = 'quarantined', operation = ?4
                     WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3
                       AND (state = 'active' OR (state = 'quarantined' AND operation = ?4))",
                )?.execute(params![generation.parent.as_bytes(), generation.child.as_bytes(), generation.generation, operation])?;
                if changed != 1 {
                    return Err(refused("generation cannot be quarantined"));
                }
            }
            Write::RecordStorageError(generation) => {
                require_active(conn)?;
                record_storage_error(conn, *generation)?;
            }
            Write::RecordOwnedSettlementError {
                generation,
                owner,
                turn,
            } => {
                require_active(conn)?;
                if owner.generation != Some(generation.generation)
                    || owner.parent != Some(generation.parent)
                    || !owner_snapshot(conn, generation.child)?
                        .is_some_and(|current| current.key == *owner && current.turn == Some(*turn))
                {
                    return Err(refused("turn_owner_mismatch"));
                }
                record_storage_error(conn, *generation)?;
            }
        }
        Ok(1)
    }
}

fn record_storage_error(conn: &Connection, generation: GenerationId) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO broker_delivery_cutover_dispositions (child_id, parent_id, generation, disposition)
         SELECT ?1, ?2, ?3, 'storage_error' WHERE EXISTS (SELECT 1 FROM sessions WHERE id = ?1)
         AND EXISTS (SELECT 1 FROM broker_delivery_generations
                      WHERE child_id = ?1 AND parent_id = ?2 AND generation = ?3
                        AND state IN ('active', 'quarantined'))
         ON CONFLICT DO NOTHING",
    )?.execute(params![generation.child.as_bytes(), generation.parent.as_bytes(), generation.generation])?;
    Ok(())
}

fn start(
    writer: &ChildWrite<'_>,
    record: &Delegation,
    data: &str,
    reservation: Option<Uuid>,
) -> Result<()> {
    if record.status != DelegationStatus::Running {
        return Err(refused("active marker requires an admitted generation"));
    }
    if cutover::disposition(writer.0, GenerationId::from(record))?
        == Some(cutover::Disposition::StorageError)
    {
        return Err(refused("generation has a terminal storage outcome"));
    }
    let active: Option<(u32, String, Option<Uuid>)> = writer
        .0
        .prepare_cached(
            "SELECT generation, data, reservation_id FROM broker_delivery_generations
         WHERE parent_id = ?1 AND child_id = ?2 AND state = 'active'",
        )?
        .query_row(
            params![record.parent.as_bytes(), record.child.as_bytes()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    if let Some((generation, previous, previous_reservation)) = active {
        return if generation == record.generation
            && previous == data
            && previous_reservation == reservation
        {
            Ok(())
        } else {
            Err(refused("another admission is already active"))
        };
    }
    require_open_legacy_generation(writer.0, GenerationId::from(record))?;
    if let Some(id) = reservation {
        let inserted = writer
            .0
            .prepare_cached(
                "INSERT INTO broker_delivery_consumed_reservations (id) VALUES (?1)
                 ON CONFLICT(id) DO NOTHING",
            )?
            .execute([id])?;
        if inserted != 1 {
            return Err(refused("slot reservation was already consumed"));
        }
    }
    let changed = writer
        .0
        .prepare_cached(
            "INSERT INTO broker_delivery_generations (parent_id, child_id, generation, state, data, reservation_id)
         SELECT ?1, ?2, ?3, 'active', ?4, ?5 WHERE NOT EXISTS (
             SELECT 1 FROM broker_delivery_generations
             WHERE parent_id = ?1 AND child_id = ?2 AND generation >= ?3
         )",
        )?
        .execute(params![
            record.parent.as_bytes(),
            record.child.as_bytes(),
            record.generation,
            data,
            reservation
        ])?;
    if changed != 1 {
        return Err(refused("generation already exists"));
    }
    writer
        .0
        .prepare_cached(
            "DELETE FROM broker_delivery_cutover_dispositions
         WHERE child_id = ?1 AND parent_id = ?2 AND generation = ?3
           AND disposition = 'requires_new_request'",
        )?
        .execute(params![
            record.child.as_bytes(),
            record.parent.as_bytes(),
            record.generation
        ])?;
    Ok(())
}

fn settle(
    writer: &ChildWrite<'_>,
    operation: Uuid,
    record: &Delegation,
    data: &str,
    report: bool,
    prestart: bool,
) -> Result<bool> {
    let conn = writer.0;
    require_terminal_result(record)?;
    let previous: Option<(String, bool)> = conn
        .prepare_cached(
            "SELECT data, requested_report FROM broker_delivery_generations
         WHERE operation = ?1 AND state = 'settled'",
        )?
        .query_row([operation], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    if let Some((previous, requested)) = previous {
        return if previous == data && requested == report {
            Ok(false)
        } else {
            Err(refused("settlement operation differs"))
        };
    }
    let changed = conn
        .prepare_cached(
            "UPDATE broker_delivery_generations SET state = 'settled', data = ?4,
            operation = ?5, requested_report = ?6, receipt_report = ?7, report = ?7
         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3 AND state = 'active'
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions
                           WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3
                             AND disposition = 'storage_error')",
        )?
        .execute(params![
            record.parent.as_bytes(),
            record.child.as_bytes(),
            record.generation,
            data,
            operation,
            report,
            report && session_visibility(conn, record.parent)?.is_some()
        ])?;
    if changed == 1 {
        return Ok(true);
    }
    if prestart {
        legacy::require_current_pending(conn, record)?;
        let held_on_shutdown = record.reason.as_deref() == Some("daemon_restarted")
            && ownership::followup::pending_for(conn, record.child)?;
        let changed = conn.prepare_cached(
            "INSERT INTO broker_delivery_generations
              (parent_id, child_id, generation, state, data, operation, requested_report, receipt_report, report)
             SELECT ?1, ?2, ?3, 'settled', ?4, ?5, ?6, ?7, ?7
             WHERE NOT EXISTS (SELECT 1 FROM broker_delivery_generations
                               WHERE parent_id = ?1 AND child_id = ?2
                                 AND (generation >= ?3 OR state = 'active'))
               AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions
                               WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3
                                 AND disposition = 'storage_error')",
        )?.execute(params![
            record.parent.as_bytes(), record.child.as_bytes(), record.generation, data,
            operation, report, report && !held_on_shutdown && session_visibility(conn, record.parent)?.is_some(),
        ])?;
        if changed == 1 {
            return Ok(true);
        }
    }
    Err(refused("settlement does not match an active generation"))
}

fn require_terminal_result(record: &Delegation) -> Result<()> {
    if record.status.is_terminal()
        && record
            .results
            .iter()
            .any(|result| result.generation == record.generation && result.status == record.status)
    {
        Ok(())
    } else {
        Err(refused(
            "settlement does not contain the generation's terminal result",
        ))
    }
}

fn accept(
    conn: &Connection,
    operation: Uuid,
    acceptance: &Acceptance,
    data: &str,
    echo: bool,
) -> Result<()> {
    let previous: Option<String> = conn
        .prepare_cached("SELECT data FROM broker_delivery_inputs WHERE operation = ?1")?
        .query_row([operation], |row| row.get(0))
        .optional()?;
    if let Some(previous) = previous {
        return if previous == data {
            Ok(())
        } else {
            Err(refused("acceptance operation differs"))
        };
    }
    if session_visibility(conn, acceptance.parent)? != Some(true)
        || acceptance.target.steer == Some(Uuid::nil())
    {
        return Err(refused("acceptance target is not available"));
    }
    let writer = ChildWrite(conn);
    if !echo
        && conn
            .prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM broker_delivery_steers WHERE operation = ?1)",
            )?
            .query_row([operation], |row| row.get::<_, bool>(0))?
    {
        return Err(refused("acceptance operation is reserved for a steer"));
    }
    writer
        .0
        .prepare_cached(
            "INSERT INTO broker_delivery_inputs (operation, parent_id, turn_id, steer_id, data)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        )?
        .execute(params![
            operation,
            acceptance.parent.as_bytes(),
            acceptance.target.turn.as_bytes(),
            acceptance.target.steer.unwrap_or_else(Uuid::nil),
            data
        ])?;
    let mut mark = writer.0.prepare_cached(
        "UPDATE broker_delivery_generations SET accepted_by = ?4
         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3
           AND report = 1 AND accepted_by IS NULL
           AND (operation IS NULL OR EXISTS (SELECT 1 FROM sessions WHERE id = ?2))
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_steer_reports AS fence
               WHERE fence.parent_id = ?1 AND fence.child_id = ?2 AND fence.generation = ?3 AND (SELECT phase FROM broker_delivery_steers WHERE operation = fence.operation) <> 'released'
                 AND NOT (?5 AND fence.operation = ?4))",
    )?;
    for id in &acceptance.reports {
        if id.parent != acceptance.parent
            || mark.execute(params![
                id.parent.as_bytes(),
                id.child.as_bytes(),
                id.generation,
                operation,
                echo
            ])? != 1
        {
            return Err(refused(NOT_UNREAD));
        }
        legacy::project_acceptance(&writer, *id)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
