//! Durable submission ownership for an exact batch of reports.

use fleet_core::{SessionId, TurnId};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use super::{
    Acceptance, GenerationId, InputOwner, OwnerPhase, TurnStamp, accept, acceptance_receipt,
    cutover, guard_children, owner_snapshot,
};
use super::{refused, require_active, session_visibility};
use crate::{MAX_PAGE_LIMIT, Result, StoreError};

/// Boundary at which the adapter must establish non-delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    NativeWait,
    CodexTransport,
}

impl Method {
    fn tag(self) -> &'static str {
        match self {
            Self::NativeWait => "native_wait",
            Self::CodexTransport => "codex_transport",
        }
    }
}

/// Identity of one steer in one live actor turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identity {
    pub operation: Uuid,
    pub parent: SessionId,
    pub owner: InputOwner,
    pub stamp: TurnStamp,
    pub steer: Uuid,
    pub method: Method,
}

impl Identity {
    pub fn turn(self) -> TurnId {
        self.stamp.turn
    }
}

/// A steer that has no committed acceptance or non-delivery verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pending {
    Reserved,
    Submitted,
}

/// Final outcome of an exact steer fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    Accepted,
    Released,
    Unresolved,
}

/// Reads a final verdict for this exact identity, if one has committed.
pub fn resolution(conn: &Connection, identity: Identity) -> Result<Option<Resolution>> {
    Ok(match phase(conn, identity)?.as_deref() {
        Some("accepted") => Some(Resolution::Accepted),
        Some("released") => Some(Resolution::Released),
        Some("unresolved") => Some(Resolution::Unresolved),
        _ => None,
    })
}

/// Evidence that permits a resolution without accepting a steer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The writer never granted permission to submit this steer.
    NeverSubmitted,
    /// The adapter established that this exact steer never crossed submission.
    NativeWaitNotSubmitted,
    /// The adapter established that this exact command never reached transport.
    CodexTransportNotReached,
    /// The provider ended the Codex turn without an echo. Delivery is possible.
    CodexEndedWithoutEcho,
    /// No acceptance or non-delivery record was established by the deadline.
    Unresolved,
}

/// Serialized writes for steering. Only the actor owning the life can request
/// `Submit`, and it must receive the committed reply before crossing submission.
#[derive(Debug, Clone)]
pub enum Write {
    Reserve {
        identity: Identity,
        reports: Vec<GenerationId>,
    },
    Submit(Identity),
    Resolve {
        identity: Identity,
        verdict: Verdict,
    },
    Echo {
        identity: Identity,
        acceptance: Acceptance,
    },
}

fn phase(conn: &Connection, id: Identity) -> Result<Option<String>> {
    Ok(conn
        .prepare_cached(
            "SELECT phase FROM broker_delivery_steers
             WHERE operation = ?1 AND parent_id = ?2 AND owner_key = ?3 AND life_id = ?4
               AND turn_id = ?5 AND turn_revision = ?6 AND steer_id = ?7 AND method = ?8",
        )?
        .query_row(
            params![
                id.operation,
                id.parent.as_bytes(),
                serde_json::to_string(&id.owner)?,
                id.stamp.life,
                id.turn().as_bytes(),
                id.stamp.revision,
                id.steer,
                id.method.tag()
            ],
            |row| row.get(0),
        )
        .optional()?)
}

fn reports(conn: &Connection, parent: SessionId, operation: Uuid) -> Result<Vec<GenerationId>> {
    let mut query = conn.prepare_cached(
        "SELECT child_id, generation FROM broker_delivery_steer_reports
         WHERE operation = ?1 ORDER BY position",
    )?;
    Ok(query
        .query_map([operation], |row| {
            Ok(GenerationId {
                parent,
                child: SessionId::from_uuid(row.get(0)?),
                generation: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?)
}

/// Pages steers requiring a verdict before unread-report recovery.
pub fn pending(
    conn: &Connection,
    after: Option<Uuid>,
    limit: u32,
) -> Result<Vec<(Identity, Pending)>> {
    let mut query = conn.prepare_cached(
        "SELECT operation, parent_id, owner_key, life_id, turn_id, turn_revision, steer_id, method, phase
         FROM broker_delivery_steers WHERE phase IN ('reserved', 'submitted') AND operation > ?1
         ORDER BY operation LIMIT ?2",
    )?;
    let mut rows = query.query(params![
        after.unwrap_or_default(),
        limit.min(MAX_PAGE_LIMIT)
    ])?;
    let mut pending = Vec::new();
    while let Some(row) = rows.next()? {
        let identity = Identity {
            operation: row.get(0)?,
            parent: SessionId::from_uuid(row.get(1)?),
            owner: serde_json::from_str(&row.get::<_, String>(2)?)?,
            stamp: TurnStamp {
                life: row.get(3)?,
                turn: TurnId::from_uuid(row.get(4)?),
                revision: row.get(5)?,
            },
            steer: row.get(6)?,
            method: match row.get::<_, String>(7)?.as_str() {
                "native_wait" => Method::NativeWait,
                "codex_transport" => Method::CodexTransport,
                _ => return Err(StoreError::Corrupt("unknown steer method".into())),
            },
        };
        let phase = match row.get::<_, String>(8)?.as_str() {
            "reserved" => Pending::Reserved,
            "submitted" => Pending::Submitted,
            _ => return Err(StoreError::Corrupt("unknown steer phase".into())),
        };
        pending.push((identity, phase));
    }
    Ok(pending)
}

/// Pages exact unresolved report IDs without making them runnable.
pub fn unresolved(
    conn: &Connection,
    parent: SessionId,
    after: Option<GenerationId>,
    limit: u32,
) -> Result<Vec<GenerationId>> {
    if after.is_some_and(|id| id.parent != parent) {
        return Err(StoreError::BadCursor);
    }
    let mut query = conn.prepare_cached(
        "SELECT r.child_id, r.generation FROM broker_delivery_steer_reports AS r
         JOIN broker_delivery_steers AS s USING (operation)
         WHERE r.parent_id = ?1 AND s.phase = 'unresolved'
           AND (r.child_id, r.generation) > (?2, ?3)
         ORDER BY r.child_id, r.generation LIMIT ?4",
    )?;
    let key = after.map_or([0; 16], |id| *id.child.as_bytes());
    let generation = after.map_or(-1, |id| i64::from(id.generation));
    Ok(query
        .query_map(
            params![
                parent.as_bytes(),
                key,
                generation,
                limit.min(MAX_PAGE_LIMIT)
            ],
            |row| {
                Ok(GenerationId {
                    parent,
                    child: SessionId::from_uuid(row.get(0)?),
                    generation: row.get(1)?,
                })
            },
        )?
        .collect::<rusqlite::Result<_>>()?)
}

pub(super) fn apply(conn: &Connection, command: &Write, data: &str) -> Result<()> {
    require_active(conn)?;
    if !cutover::inspection_only(conn)? {
        return Err(refused("steer requires broker delivery cutover"));
    }
    match command {
        Write::Reserve { identity, reports } => reserve(conn, *identity, reports),
        Write::Submit(identity) => {
            require_phase(conn, *identity, "reserved")?;
            require_live_owner(conn, *identity)?;
            if session_visibility(conn, identity.parent)? != Some(true) {
                return Err(refused("steer target is not available"));
            }
            transition(conn, identity.operation, "submitted", true)
        }
        Write::Resolve { identity, verdict } => resolve(conn, *identity, *verdict),
        Write::Echo {
            identity,
            acceptance,
        } => echo(conn, *identity, acceptance, data),
    }
}

fn require_live_owner(conn: &Connection, id: Identity) -> Result<()> {
    if !owner_snapshot(conn, id.parent)?.is_some_and(|owner| {
        owner.key == id.owner
            && owner.turn == Some(id.stamp)
            && owner.key.life == Some(id.stamp.life)
            && matches!(owner.phase, OwnerPhase::Submitting | OwnerPhase::Running)
            && !owner.reopening
            && owner.provider_fence.is_none()
    }) {
        return Err(refused("turn_owner_mismatch"));
    }
    Ok(())
}

fn reserve(conn: &Connection, id: Identity, batch: &[GenerationId]) -> Result<()> {
    if id.operation.is_nil()
        || id.steer.is_nil()
        || batch.is_empty()
        || batch.len() > MAX_PAGE_LIMIT as usize
        || session_visibility(conn, id.parent)? != Some(true)
        || acceptance_receipt(conn, id.operation)?.is_some()
    {
        return Err(refused("invalid steer reservation"));
    }
    let writer = guard_children(conn, batch.iter().map(|report| report.child))?;
    let conn = writer.0;
    if phase(conn, id)?.as_deref() == Some("reserved")
        && reports(conn, id.parent, id.operation)? == batch
    {
        return Ok(());
    }
    require_live_owner(conn, id)?;
    conn.prepare_cached(
        "INSERT INTO broker_delivery_steers
         (operation, parent_id, parent_generation, owner_key, life_id, turn_id, turn_revision,
          steer_id, method, phase)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'reserved')",
    )?
    .execute(params![
        id.operation,
        id.parent.as_bytes(),
        id.owner.generation,
        serde_json::to_string(&id.owner)?,
        id.stamp.life,
        id.turn().as_bytes(),
        id.stamp.revision,
        id.steer,
        id.method.tag()
    ])?;
    let mut reserve = conn.prepare_cached(
        "INSERT INTO broker_delivery_steer_reports (parent_id, child_id, generation, operation, position)
         SELECT parent_id, child_id, generation, ?4, ?5 FROM broker_delivery_generations
         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3 AND report = 1 AND accepted_by IS NULL
         ON CONFLICT (parent_id, child_id, generation) DO NOTHING",
    )?;
    for (position, report) in batch.iter().enumerate() {
        if report.parent != id.parent
            || reserve.execute(params![
                report.parent.as_bytes(),
                report.child.as_bytes(),
                report.generation,
                id.operation,
                i64::try_from(position).map_err(|_| refused("invalid steer report position"))?
            ])? != 1
        {
            return Err(refused("steer report is not available"));
        }
    }
    Ok(())
}

/// Formats the exact report keys for a failed wait. The inspection view keeps
/// every key even when the settlement excerpt reaches its size limit. `kept` bytes stay free.
pub fn unresolved_detail(ids: impl IntoIterator<Item = (SessionId, u32)>, kept: usize) -> String {
    const INSPECTION: &str = "See fleet_delegates status:delivery for the full list.";
    let limit = fleet_core::model::MAX_RESULT_EXCERPT - kept;
    let mut detail = "Delivery unresolved; not retried. Exact IDs: ".to_owned();
    for (child, generation) in ids {
        let id = format!("{child} run {generation}; ");
        if detail.len() + id.len() + INSPECTION.len() > limit {
            break;
        }
        detail.push_str(&id);
    }
    detail.push_str(INSPECTION);
    detail
}

pub(super) fn unresolved_for_run(
    conn: &Connection,
    run: GenerationId,
    turn: Option<TurnId>,
) -> Result<Option<String>> {
    let mut query = conn.prepare_cached(
        "SELECT r.child_id, r.generation FROM broker_delivery_steers AS s
         JOIN broker_delivery_steer_reports AS r USING (operation)
         WHERE s.parent_id = ?1 AND s.parent_generation = ?2 AND s.phase = 'unresolved'
           AND (?3 IS NULL OR s.turn_id = ?3)
         ORDER BY r.child_id, r.generation LIMIT ?4",
    )?;
    let ids = query
        .query_map(
            params![
                run.child.as_bytes(),
                run.generation,
                turn.map(|turn| turn.as_uuid()),
                MAX_PAGE_LIMIT
            ],
            |row| Ok((SessionId::from_uuid(row.get(0)?), row.get(1)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((!ids.is_empty()).then(|| unresolved_detail(ids, 0)))
}

fn require_phase(conn: &Connection, id: Identity, expected: &str) -> Result<()> {
    if phase(conn, id)?.as_deref() != Some(expected) {
        return Err(refused("steer phase or identity differs"));
    }
    Ok(())
}

fn transition(conn: &Connection, operation: Uuid, next: &str, keep: bool) -> Result<()> {
    conn.prepare_cached("UPDATE broker_delivery_steers SET phase = ?2 WHERE operation = ?1")?
        .execute(params![operation, next])?;
    if !keep {
        conn.prepare_cached("DELETE FROM broker_delivery_steer_reports WHERE operation = ?1")?
            .execute([operation])?;
    }
    Ok(())
}

fn resolve(conn: &Connection, id: Identity, verdict: Verdict) -> Result<()> {
    let (expected, next) = match verdict {
        Verdict::NeverSubmitted => ("reserved", "released"),
        Verdict::NativeWaitNotSubmitted if id.method == Method::NativeWait => {
            ("submitted", "released")
        }
        Verdict::CodexTransportNotReached if id.method == Method::CodexTransport => {
            ("submitted", "released")
        }
        Verdict::CodexEndedWithoutEcho => ("submitted", "released"),
        Verdict::Unresolved => ("submitted", "unresolved"),
        _ => return Err(refused("steer verdict does not match adapter")),
    };
    if phase(conn, id)?.as_deref() == Some(next) {
        return Ok(());
    }
    require_phase(conn, id, expected)?;
    // Reports that may have arrived keep their rows: no steer takes them a second time.
    let keep = next == "unresolved" || verdict == Verdict::CodexEndedWithoutEcho;
    transition(conn, id.operation, next, keep)
}

fn echo(conn: &Connection, id: Identity, receipt: &Acceptance, data: &str) -> Result<()> {
    if receipt.parent != id.parent
        || receipt.target.turn != id.turn()
        || receipt.target.steer != Some(id.steer)
    {
        return Err(refused("steer echo does not match target"));
    }
    if phase(conn, id)?.as_deref() == Some("accepted") {
        return accept(conn, id.operation, receipt, data, true);
    }
    require_phase(conn, id, "submitted")?;
    require_live_owner(conn, id)?;
    if reports(conn, id.parent, id.operation)? != receipt.reports {
        return Err(refused("steer echo does not match report IDs"));
    }
    accept(conn, id.operation, receipt, data, true)?;
    transition(conn, id.operation, "accepted", false)
}
