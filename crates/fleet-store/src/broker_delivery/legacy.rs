use std::borrow::Cow;

use fleet_core::SessionId;
use fleet_core::model::{
    Delegation, DelegationPhase, DelegationResult, DelegationStatus, MAX_RESULT_HISTORY,
};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use super::{
    Activation, ChildWrite, Generation, GenerationId, GenerationState, UnknownReason, activation,
    generation, guard_children, refused, require_import, require_terminal_result,
    session_visibility, settlement_receipt,
};
use crate::Result;

pub(super) const EFFECT_PROJECT_SETTLEMENT: i64 = 1;

pub(super) fn proof(conn: &Connection, id: GenerationId) -> Result<Option<String>> {
    Ok(conn
        .prepare_cached(
            "SELECT result FROM broker_delivery_legacy_proof
             WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3",
        )?
        .query_row(key(id), |row| row.get(0))
        .optional()?)
}

fn key(id: GenerationId) -> ([u8; 16], [u8; 16], u32) {
    (*id.parent.as_bytes(), *id.child.as_bytes(), id.generation)
}

fn insert_proof(
    writer: &ChildWrite<'_>,
    id: GenerationId,
    result: &DelegationResult,
    data: &str,
) -> Result<()> {
    if result.generation != id.generation || !result.status.is_terminal() {
        return Err(refused("legacy evidence does not name a settlement"));
    }
    match proof(writer.0, id)? {
        Some(existing) if existing != data => Err(refused("legacy settlement evidence differs")),
        Some(_) => Ok(()),
        None => {
            writer
                .0
                .prepare_cached("INSERT INTO broker_delivery_legacy_proof VALUES (?1, ?2, ?3, ?4)")?
                .execute(params![
                    id.parent.as_bytes(),
                    id.child.as_bytes(),
                    id.generation,
                    data
                ])?;
            Ok(())
        }
    }
}

pub(super) fn record_fenced_settlement(
    writer: &ChildWrite<'_>,
    id: GenerationId,
    result: &DelegationResult,
    data: &str,
) -> Result<()> {
    let legacy = crate::delegations::get(writer.0, id.child)?;
    match evidence_source(writer.0, legacy.as_ref(), id)? {
        EvidenceSource::Retained(snapshot) => {
            insert_proof(writer, id, result, data)?;
            if snapshot.status != DelegationStatus::Queued {
                reconcile(writer, &snapshot, Some(data), false)?;
            }
            Ok(())
        }
        EvidenceSource::Evicted(Some(snapshot)) => {
            check_terminal_evidence(&snapshot, data)?;
            insert_proof(writer, id, result, data)?;
            reconcile(writer, &snapshot, Some(data), false)
        }
        EvidenceSource::Evicted(None) => {
            if proof(writer.0, id)?.as_deref() == Some(data) {
                Ok(())
            } else {
                Err(refused("legacy evidence has no retained terminal snapshot"))
            }
        }
        EvidenceSource::Pending => insert_proof(writer, id, result, data),
    }
}

pub(super) fn upsert_legacy(
    writer: &ChildWrite<'_>,
    record: &Delegation,
    data: &str,
) -> Result<()> {
    upsert_projection(writer, record, data)?;
    reconcile_child(writer, record, false)
}

pub(super) fn project_settlement(
    writer: &ChildWrite<'_>,
    id: GenerationId,
    operation: Uuid,
) -> Result<u64> {
    let receipt = settlement_receipt(writer.0, operation)?
        .filter(|receipt| GenerationId::from(&receipt.record) == id)
        .ok_or_else(|| refused("projection requires a matching settlement receipt"))?;
    let claimed = writer
        .0
        .prepare_cached(
            "UPDATE broker_delivery_generations SET projected = 1
             WHERE operation = ?1 AND projected = 0",
        )?
        .execute([operation])?;
    if claimed == 0 {
        return Ok(0);
    }
    let superseded = crate::delegations::get(writer.0, id.child)?
        .is_some_and(|current| current.parent != id.parent || current.generation > id.generation);
    if !superseded {
        upsert_projection(
            writer,
            &receipt.record,
            &serde_json::to_string(&receipt.record)?,
        )?;
        project_acceptance(writer, id)?;
    }
    writer
        .0
        .prepare_cached(
            "UPDATE broker_delivery_owner_operations SET pending_effects = pending_effects & ~?2
         WHERE operation_id = ?1",
        )?
        .execute(params![operation, EFFECT_PROJECT_SETTLEMENT])?;
    Ok(u64::from(!superseded))
}

pub(super) fn project_acceptance(writer: &ChildWrite<'_>, id: GenerationId) -> Result<()> {
    writer
        .0
        .prepare_cached(
            "UPDATE delegations SET notified = 1,
           data = json_set(data, '$.notified', json('true'), '$.waiting_on', NULL)
         WHERE parent_id = ?1 AND child_id = ?2 AND notified = 0
           AND status IN ('completed', 'failed', 'stopped')
           AND json_extract(data, '$.generation') = ?3
           AND EXISTS (SELECT 1 FROM broker_delivery_generations
                       WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3
                         AND accepted_by IS NOT NULL)",
        )?
        .execute(params![
            id.parent.as_bytes(),
            id.child.as_bytes(),
            id.generation
        ])?;
    Ok(())
}

fn upsert_projection(writer: &ChildWrite<'_>, record: &Delegation, data: &str) -> Result<()> {
    if let Some(previous) = crate::delegations::get(writer.0, record.child)?
        && (previous.parent != record.parent || previous.generation > record.generation)
    {
        return Err(refused(
            "legacy write does not match the current delegation",
        ));
    }
    writer
        .0
        .prepare_cached(crate::delegations::UPSERT_SQL)?
        .execute(params![
            record.child.as_bytes(),
            record.parent.as_bytes(),
            record.root.as_bytes(),
            crate::ops::delegation_status_tag(record.status),
            record.notified,
            data,
            record.updated_at.as_millis(),
        ])?;
    Ok(())
}

pub(super) fn require_current_pending(conn: &Connection, record: &Delegation) -> Result<()> {
    if crate::delegations::get(conn, record.child)?.is_some_and(|current| {
        GenerationId::from(&current) == GenerationId::from(record) && !current.status.is_terminal()
    }) {
        Ok(())
    } else {
        Err(refused("settlement does not match pending admission"))
    }
}

pub(super) fn settle_rowless(conn: &Connection, record: &Delegation, data: &str) -> Result<()> {
    require_terminal_result(record)?;
    if has_admission_evidence(conn, record)? {
        return Err(refused("settlement requires the admitted child session"));
    }
    if crate::delegations::get(conn, record.child)?.as_ref() == Some(record) {
        return Ok(());
    }
    require_current_pending(conn, record)?;
    conn.prepare_cached(
        "UPDATE delegations SET status = ?2, notified = ?3, data = ?4, updated_at = ?5
         WHERE child_id = ?1",
    )?
    .execute(params![
        record.child.as_bytes(),
        crate::ops::delegation_status_tag(record.status),
        record.notified,
        data,
        record.updated_at.as_millis(),
    ])?;
    report_not_started(conn, record.child)
}

/// The report of a delegate that a restart ended before it had a session, which is proved here, in
/// the transaction that ends it. While Fleet runs, a line tells its parent. It has no operation,
/// because the pending record is its receipt.
pub(super) fn report_not_started(conn: &Connection, child: SessionId) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO broker_delivery_generations
            (parent_id, child_id, generation, state, data, report)
         SELECT parent_id, child_id, data ->> '$.generation', 'settled',
                json_set(data, '$.results', json_array(json_object(
                    'generation', data ->> '$.generation', 'status', data ->> '$.status',
                    'reason', 'daemon_restarted_not_started',
                    'finished_at', data ->> '$.updated_at'))), 1
         FROM (SELECT parent_id, child_id, data FROM delegations
               UNION ALL SELECT parent_id, child_id, data FROM broker_delivery_terminal_launches)
         WHERE child_id = ?1 AND data ->> '$.reason' = 'daemon_restarted'
           AND parent_id IN (SELECT id FROM sessions)
           AND NOT EXISTS (SELECT 1 FROM sessions WHERE id = ?1)
         ON CONFLICT DO NOTHING",
    )?
    .execute([child.as_bytes()])?;
    Ok(())
}

pub(super) fn import_legacy(conn: &Connection, child: SessionId) -> Result<()> {
    let record = crate::delegations::get(conn, child)?
        .ok_or_else(|| refused("legacy delegation is missing"))?;
    if let Some(writer) = legacy_child_writer(conn, &record)? {
        reconcile_child(&writer, &record, false)?;
    }
    Ok(())
}

fn legacy_child_writer<'conn>(
    conn: &'conn Connection,
    record: &Delegation,
) -> Result<Option<ChildWrite<'conn>>> {
    if session_visibility(conn, record.child)?.is_none()
        && (record.status == DelegationStatus::Queued
            || (record.status.is_terminal() && !has_admission_evidence(conn, record)?))
    {
        Ok(None)
    } else {
        guard_children(conn, [record.child]).map(Some)
    }
}

fn has_admission_evidence(conn: &Connection, record: &Delegation) -> Result<bool> {
    if record
        .results
        .iter()
        .any(|result| result.item.is_some() || !result.excerpt.is_empty())
    {
        return Ok(true);
    }
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS (
           SELECT 1 FROM broker_delivery_generations WHERE child_id = ?1
           UNION ALL SELECT 1 FROM broker_delivery_legacy_proof WHERE child_id = ?1
           UNION ALL SELECT 1 FROM turns WHERE session_id = ?1
           UNION ALL SELECT 1 FROM items WHERE session_id = ?1
           UNION ALL SELECT 1 FROM acp_session_operations WHERE session_id = ?1
         )",
        )?
        .query_row([record.child.as_bytes()], |row| row.get::<_, bool>(0))?)
}

fn earlier_snapshot(record: &Delegation, result: &DelegationResult) -> Delegation {
    let mut snapshot = record.clone();
    snapshot.generation = result.generation;
    snapshot.status = result.status;
    snapshot.phase = DelegationPhase::Idle;
    snapshot.waiting_on = None;
    snapshot.reason.clone_from(&result.reason);
    snapshot.updated_at = result.finished_at;
    snapshot.results = vec![result.clone()];
    snapshot.notified = false;
    snapshot
}

fn snapshot_for(record: &Delegation, id: GenerationId) -> Option<Cow<'_, Delegation>> {
    if record.parent != id.parent {
        return None;
    }
    match id.generation.cmp(&record.generation) {
        std::cmp::Ordering::Equal => Some(Cow::Borrowed(record)),
        std::cmp::Ordering::Less => record
            .result_of(id.generation)
            .map(|result| Cow::Owned(earlier_snapshot(record, result))),
        std::cmp::Ordering::Greater => None,
    }
}

fn terminal_result(record: &Delegation) -> Option<&DelegationResult> {
    record
        .status
        .is_terminal()
        .then(|| record.result_of(record.generation))
        .flatten()
}

fn matches_result(record: &Delegation, evidence: &str) -> Result<bool> {
    if let Some(result) = terminal_result(record)
        && record.status == result.status
        && !record.notified
    {
        return Ok(serde_json::to_string(result)? == evidence);
    }
    Ok(false)
}

fn retained_floor(record: &Delegation) -> Option<u32> {
    if record.results.len() == MAX_RESULT_HISTORY
        && record
            .results
            .iter()
            .all(|result| result.status.is_terminal())
        && record
            .results
            .windows(2)
            .all(|pair| pair[0].generation < pair[1].generation)
        && record
            .results
            .last()
            .is_some_and(|last| last.generation <= record.generation)
    {
        record.results.first().map(|oldest| oldest.generation)
    } else {
        None
    }
}

enum EvidenceSource<'record> {
    Retained(Cow<'record, Delegation>),
    Evicted(Option<Delegation>),
    Pending,
}

fn evidence_source<'record>(
    conn: &Connection,
    legacy: Option<&'record Delegation>,
    id: GenerationId,
) -> Result<EvidenceSource<'record>> {
    if let Some(record) = legacy.filter(|record| record.parent == id.parent) {
        if let Some(snapshot) = snapshot_for(record, id) {
            return Ok(EvidenceSource::Retained(snapshot));
        }
        if retained_floor(record).is_some_and(|floor| id.generation < floor) {
            let terminal = generation(conn, id)?
                .map(|snapshot| snapshot.record)
                .filter(|snapshot| terminal_result(snapshot).is_some());
            return Ok(EvidenceSource::Evicted(terminal));
        }
    }
    Ok(EvidenceSource::Pending)
}

fn check_terminal_evidence(snapshot: &Delegation, evidence: &str) -> Result<()> {
    if matches_result(snapshot, evidence)? {
        Ok(())
    } else {
        Err(refused("legacy evidence differs from the terminal result"))
    }
}

fn reconcile_child(writer: &ChildWrite<'_>, record: &Delegation, freeze: bool) -> Result<()> {
    for result in record
        .results
        .iter()
        .filter(|result| result.generation < record.generation)
    {
        let snapshot = earlier_snapshot(record, result);
        let evidence = proof(writer.0, GenerationId::from(&snapshot))?;
        reconcile(writer, &snapshot, evidence.as_deref(), freeze)?;
    }
    let id = GenerationId::from(record);
    if record.status == DelegationStatus::Queued {
        writer
            .0
            .prepare_cached(
                "DELETE FROM broker_delivery_generations
             WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3
               AND state = 'delivery_unknown' AND json_extract(data, '$.status') = 'running'",
            )?
            .execute(key(id))?;
        if generation(writer.0, id)?.is_some() {
            return Err(refused("queued delegation names a retired generation"));
        }
    } else {
        let evidence = proof(writer.0, id)?;
        reconcile(writer, record, evidence.as_deref(), freeze)?;
    }
    if freeze && let Some(floor) = retained_floor(record) {
        writer.0.prepare_cached(
            "UPDATE broker_delivery_generations SET unknown_reason = 'pruned', legacy_frozen = 0
             WHERE parent_id = ?1 AND child_id = ?2 AND generation < ?3 AND state = 'delivery_unknown'",
        )?.execute(params![record.parent.as_bytes(), record.child.as_bytes(), floor])?;
    }
    Ok(())
}

fn reconcile(
    writer: &ChildWrite<'_>,
    record: &Delegation,
    evidence: Option<&str>,
    freeze: bool,
) -> Result<()> {
    let matched = if let Some(evidence) = evidence {
        matches_result(record, evidence)?
    } else {
        false
    };
    let (state, reason) = if matched {
        ("settled", None)
    } else {
        ("delivery_unknown", Some("unproven"))
    };
    let report = matched && session_visibility(writer.0, record.parent)?.is_some();
    let frozen = freeze && terminal_result(record).is_some();
    writer
        .0
        .prepare_cached(
            "INSERT INTO broker_delivery_generations
            (parent_id, child_id, generation, state, data, report, unknown_reason, legacy_frozen)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT (parent_id, child_id, generation) DO UPDATE SET
            state = excluded.state, data = excluded.data, report = excluded.report,
            unknown_reason = excluded.unknown_reason, legacy_frozen = excluded.legacy_frozen
         WHERE broker_delivery_generations.state = 'delivery_unknown'",
        )?
        .execute(params![
            record.parent.as_bytes(),
            record.child.as_bytes(),
            record.generation,
            state,
            serde_json::to_string(record)?,
            report,
            reason,
            frozen
        ])?;
    Ok(())
}

fn verify_proofs(conn: &Connection) -> Result<()> {
    let mut statement = conn.prepare_cached(
        "SELECT parent_id, child_id, generation, result FROM broker_delivery_legacy_proof",
    )?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let id = GenerationId {
            parent: SessionId::from_uuid(row.get(0)?),
            child: SessionId::from_uuid(row.get(1)?),
            generation: row.get(2)?,
        };
        let evidence: String = row.get(3)?;
        let legacy = crate::delegations::get(conn, id.child)?;
        match evidence_source(conn, legacy.as_ref(), id)? {
            EvidenceSource::Retained(snapshot) if terminal_result(&snapshot).is_some() => {
                check_terminal_evidence(&snapshot, &evidence)?;
            }
            EvidenceSource::Evicted(Some(snapshot)) => {
                check_terminal_evidence(&snapshot, &evidence)?;
            }
            EvidenceSource::Evicted(None) => {}
            _ => {
                return Err(refused(
                    "legacy evidence is waiting for its terminal result",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn activate(conn: &Connection, import: Uuid) -> Result<()> {
    if activation(conn)? == Activation::Active(import) {
        return Ok(());
    }
    require_import(conn, import)?;
    let mut statement = conn.prepare_cached("SELECT data FROM delegations")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let record: Delegation = crate::repo::json_col(row, 0)?;
        let Some(writer) = legacy_child_writer(conn, &record)? else {
            continue;
        };
        if record.status != DelegationStatus::Queued {
            let id = GenerationId::from(&record);
            let imported: bool = conn
                .prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM broker_delivery_generations
                 WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3)",
                )?
                .query_row(key(id), |row| row.get(0))?;
            if !imported {
                return Err(refused("legacy snapshot has not been imported"));
            }
        }
        reconcile_child(&writer, &record, true)?;
    }
    verify_proofs(conn)?;
    conn.prepare_cached("UPDATE broker_delivery_activation SET activated = 1 WHERE singleton = 1")?
        .execute([])?;
    Ok(())
}

pub(super) fn require_repair(conn: &Connection, import: Uuid) -> Result<()> {
    if activation(conn)? == Activation::Active(import) {
        Ok(())
    } else {
        Err(refused("legacy repair does not match the active import"))
    }
}

fn repair_snapshot(writer: &ChildWrite<'_>, id: GenerationId) -> Result<Generation> {
    if session_visibility(writer.0, id.parent)?.is_none() {
        return Err(refused("report parent does not exist"));
    }
    let frozen: Option<bool> = writer
        .0
        .prepare_cached(
            "SELECT legacy_frozen FROM broker_delivery_generations
         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3",
        )?
        .query_row(key(id), |row| row.get(0))
        .optional()?;
    if frozen != Some(true) {
        return Err(refused("legacy repair requires a frozen terminal snapshot"));
    }
    generation(writer.0, id)?.ok_or_else(|| refused("legacy repair snapshot is missing"))
}

pub(super) fn record_repair_proof(
    writer: &ChildWrite<'_>,
    id: GenerationId,
    result: &DelegationResult,
    data: &str,
) -> Result<()> {
    let snapshot = repair_snapshot(writer, id)?;
    if !matches!(
        snapshot.state,
        GenerationState::DeliveryUnknown(UnknownReason::Unproven) | GenerationState::RepairPending
    ) || !matches_result(&snapshot.record, data)?
    {
        return Err(refused(
            "legacy repair proof does not match an unproven result",
        ));
    }
    insert_proof(writer, id, result, data)?;
    writer.0.prepare_cached(
        "UPDATE broker_delivery_generations SET state = 'repair_pending', unknown_reason = NULL
         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3 AND unknown_reason = 'unproven'",
    )?.execute(key(id))?;
    Ok(())
}

pub(super) fn repair(writer: &ChildWrite<'_>, id: GenerationId) -> Result<()> {
    let snapshot = repair_snapshot(writer, id)?;
    if snapshot.state == GenerationState::Settled {
        return Ok(());
    }
    if snapshot.state != GenerationState::RepairPending
        || !match proof(writer.0, id)? {
            Some(evidence) => matches_result(&snapshot.record, &evidence)?,
            None => false,
        }
    {
        return Err(refused("legacy repair proof is not ready"));
    }
    writer
        .0
        .prepare_cached(
            "UPDATE broker_delivery_generations SET state = 'settled', report = ?4
         WHERE parent_id = ?1 AND child_id = ?2 AND generation = ?3 AND state = 'repair_pending'",
        )?
        .execute(params![
            id.parent.as_bytes(),
            id.child.as_bytes(),
            id.generation,
            !super::cutover::inspection_only(writer.0)?
        ])?;
    Ok(())
}
