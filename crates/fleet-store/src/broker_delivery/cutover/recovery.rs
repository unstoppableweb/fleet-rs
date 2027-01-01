use std::collections::HashSet;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::model::{Delegation, DelegationPhase, DelegationResult, DelegationStatus};
use fleet_core::{SessionId, Timestamp, TurnId};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use super::{ACTIVATION_BUDGET, OPERATION_BUDGET, PAGE_SIZE, command, inspection_only, write};
use crate::broker_delivery::{
    Activation, DispatchAttempt, DispatchTransport, EndDisposition, EndEvidence, EndOwner,
    Generation, GenerationId, GenerationState, InputOwner, OwnerPhase, OwnerSnapshot,
    ProviderFence, ProviderFenceUpdate, ReopenOwner, ReopenUpdate, TransportProcess, TurnStamp,
    Write, activation, active, generation, owner_snapshot,
    ownership::dispatch::submission_transport, ownership::end::wait_expiry,
    ownership::reopen::provider_transport, ownership::wake::reserved_wake, refused, steer,
};
use crate::{NativeTurnEnd, Result, Store, WriteCmd};

const ATTEMPTS: usize = 2;
/// The start of the last daemon that ended every wait left by the one before it.
const RUN_STARTED_KEY: &str = "broker.run-started";
/// The age limit of a wait that is still news while no such start is recorded.
const UNRECORDED_RUN_MS: i64 = 24 * 60 * 60 * 1000;
const SETTLEMENT_STEP_BUDGET: Duration = Duration::from_secs(5);
/// The parent reads this text as the reason of the failure.
const NO_WAKE_RECEIPT: &str =
    "Fleet cannot read its record of the last message to this delegate, which was not sent";

/// The bounded verdict for an individual settlement operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettlementCommit {
    /// The matching receipt committed. `report` says it originally owed a report.
    Committed { report: bool },
    /// A pending delegation without a child session closed. It has a report only if a restart
    /// ended it (`legacy::report_not_started`).
    ClosedBeforeAdmission,
    /// The generation closed without a settlement receipt or report.
    Quarantined,
    /// The operation ID belongs to a different request.
    Refused,
    /// A turn that the agent started itself refused the completed end of a wait.
    OwnTurn,
    /// Storage did not establish a verdict within the budget.
    Unresolved,
}

/// Writes a settlement, resolving its exact receipt even if the reply is lost.
///
/// Keep `operation` and its payload fixed across retries. A failed or
/// unresolved attempt does not grant permission to publish a report.
pub async fn commit_settlement(
    store: &Store,
    operation: Uuid,
    record: Delegation,
    report: bool,
) -> SettlementCommit {
    commit(store, operation, record, report, false).await
}

/// Commits a broker outcome, including a pending admission that ended before dispatch.
pub async fn commit_broker_settlement(
    store: &Store,
    operation: Uuid,
    record: Delegation,
    report: bool,
) -> SettlementCommit {
    commit(store, operation, record, report, true).await
}

async fn commit(
    store: &Store,
    operation: Uuid,
    record: Delegation,
    report: bool,
    prestart: bool,
) -> SettlementCommit {
    let generation = GenerationId::from(&record);
    let Ok(data) = serde_json::to_string(&record) else {
        return SettlementCommit::Refused;
    };
    let settle = if prestart {
        Write::SettleBroker {
            operation,
            record,
            report,
        }
    } else {
        Write::Settle {
            operation,
            record,
            report,
        }
    };
    retry(
        store,
        settle,
        SETTLEMENT_STEP_BUDGET,
        "commit delivery settlement",
    )
    .await;
    if let Some(verdict) = committed(store, operation, data.clone(), report).await {
        return verdict;
    }
    if prestart && closed_before_admission(store, generation, data.clone()).await {
        return SettlementCommit::ClosedBeforeAdmission;
    }
    if retry(
        store,
        Write::Quarantine {
            operation,
            generation,
        },
        SETTLEMENT_STEP_BUDGET,
        "quarantine delivery generation",
    )
    .await
    {
        record_storage_error(store, generation).await;
        return SettlementCommit::Quarantined;
    }
    record_storage_error(store, generation).await;
    committed(store, operation, data, report)
        .await
        .unwrap_or(SettlementCommit::Unresolved)
}

async fn closed_before_admission(store: &Store, id: GenerationId, data: String) -> bool {
    let read = store.read(move |conn| {
        Ok(conn
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM delegations WHERE child_id = ?1 AND data = ?2
               AND NOT EXISTS (SELECT 1 FROM sessions WHERE id = ?1))",
            )?
            .query_row(params![id.child.as_bytes(), data], |row| row.get(0))?)
    });
    matches!(
        tokio::time::timeout(SETTLEMENT_STEP_BUDGET, read).await,
        Ok(Ok(true))
    )
}

async fn record_storage_error(store: &Store, generation: GenerationId) {
    if let Err(error) = write(
        store,
        command(Write::RecordStorageError(generation)),
        SETTLEMENT_STEP_BUDGET,
        "record delivery storage outcome",
    )
    .await
    {
        tracing::error!(?generation, %error, "storage_error: delivery outcome not recorded");
    }
}

async fn committed(
    store: &Store,
    operation: Uuid,
    data: String,
    report: bool,
) -> Option<SettlementCommit> {
    tokio::time::timeout(
        SETTLEMENT_STEP_BUDGET,
        store.read(move |conn| {
            Ok(conn
                .prepare_cached(
                    "SELECT data = ?2 AND requested_report = ?3, receipt_report
                     FROM broker_delivery_generations WHERE state = 'settled' AND operation = ?1",
                )?
                .query_row(params![operation, data, report], |row| {
                    if row.get(0)? {
                        Ok(SettlementCommit::Committed {
                            report: row.get(1)?,
                        })
                    } else {
                        Ok(SettlementCommit::Refused)
                    }
                })
                .optional()?)
        }),
    )
    .await
    .ok()?
    .ok()?
}

/// Reconciles durable generations before starting the broker or loading wakes.
///
/// Requires exclusive daemon ownership with no active admission. Potentially
/// executing legacy owners are kept fenced. Other interruptions get a settlement
/// receipt. A projection failure does not remove its receipt or unread report.
/// Returned IDs need a per-generation storage-error outcome; unrelated generations
/// continue to recover even if quarantine also failed.
///
/// # Errors
/// Refuses startup if the activation marker or recovery pages cannot be read.
pub async fn recover_generations(
    store: &Store,
    import: Uuid,
    now: Timestamp,
) -> Result<Vec<GenerationId>> {
    recover(store, import, now, None).await
}

/// Recovers under a new daemon instance fence, with the exact child identities
/// proven gone by its startup sweep.
///
/// # Errors
/// Refuses startup if the activation marker or recovery pages cannot be read.
pub async fn recover_generations_after_restart(
    store: &Store,
    import: Uuid,
    now: Timestamp,
    gone: impl IntoIterator<Item = TransportProcess>,
) -> Result<Vec<GenerationId>> {
    recover(
        store,
        import,
        now,
        Some(Arc::new(gone.into_iter().collect())),
    )
    .await
}

async fn recover(
    store: &Store,
    import: Uuid,
    now: Timestamp,
    gone: Option<Arc<HashSet<TransportProcess>>>,
) -> Result<Vec<GenerationId>> {
    tokio::time::timeout(ACTIVATION_BUDGET, async {
        let since = read(store, move |conn| {
            if activation(conn)? != Activation::Active(import) || !inspection_only(conn)? {
                return Err(refused("generation recovery requires committed cutover"));
            }
            Ok(crate::kv::get(conn, RUN_STARTED_KEY)?
                .and_then(|value| serde_json::from_slice(&value).ok())
                .unwrap_or(Timestamp(now.as_millis() - UNRECORDED_RUN_MS)))
        })
        .await?;
        recover_reopen_markers(store).await?;
        if let Some(gone) = &gone {
            recover_provider_fences(store, gone).await?;
        }
        let mut failed = Vec::new();
        let mut after = None;
        loop {
            let gone = gone.clone();
            let (cursor, interrupted) = read(store, move |conn| {
                let page = active(conn, None, after, PAGE_SIZE)?;
                let cursor = page.last().map(|row| GenerationId::from(&row.record));
                let mut interrupted = Vec::new();
                for row in page {
                    let owner = owner_snapshot(conn, row.record.child)?.filter(|owner| {
                        owner.key.parent == Some(row.record.parent)
                            && owner.key.generation == Some(row.record.generation)
                    });
                    let cessation = match (owner, &gone) {
                        (Some(owner), Some(gone)) => {
                            restart_evidence(conn, row.record.child, owner, gone)?
                        }
                        _ => None,
                    };
                    let released = matches!(owner, Some(current)
                        if current.phase == OwnerPhase::WaitExpiring
                            && wait_expiry(conn, row.record.child, current)?
                                .is_some_and(|expiry| expiry.released_only));
                    interrupted.push((row.record, owner, cessation, released));
                }
                Ok((cursor, interrupted))
            })
            .await?;
            let Some(cursor) = cursor else { break };
            after = Some(cursor);
            for (record, owner, cessation, released) in interrupted {
                let id = GenerationId::from(&record);
                if !interrupt(store, record, (now, since), owner, cessation, released).await {
                    failed.push(id);
                }
            }
        }
        let mut after = [0; 16];
        loop {
            let page = read(store, move |conn| pending_admission(conn, after)).await;
            let page = page.map_err(|e| e.in_table("delegations"))?;
            let Some(last) = page.last() else { break };
            after = *last.child.as_bytes();
            for record in page {
                let id = GenerationId::from(&record);
                let outcome = commit_broker_settlement(
                    store,
                    Uuid::now_v7(),
                    interrupted_record(record, now, None, false),
                    true,
                )
                .await;
                if !matches!(
                    outcome,
                    SettlementCommit::Committed { .. } | SettlementCommit::ClosedBeforeAdmission
                ) {
                    failed.push(id);
                }
            }
        }
        // All ends are stored, and their copies in the delegations come after this.
        let left = command(Write::TellLeft(since));
        let told = write(store, left, OPERATION_BUDGET, "tell who was left").await;
        if let Err(error) = &told {
            tracing::error!(%error, "could not mark the reports of delegates that this restart cut: an idle parent can stay silent until its next turn or the next start, and the reports may not name lost follow-ups");
        }
        reconcile(store, import, Projection::Settlement, &mut failed).await?;
        reconcile(store, import, Projection::LegacyRepair, &mut failed).await?;
        if let Some(gone) = gone {
            recover_uncharged(store, gone).await?;
        }
        // Not after a failure: the next start judges what remains by the same limit.
        if failed.is_empty() && told.is_ok() {
            let started = WriteCmd::PutKv {
                key: RUN_STARTED_KEY.into(),
                value: serde_json::to_vec(&now)?,
            };
            write(store, started, OPERATION_BUDGET, "record the daemon start").await?;
        }
        Ok(failed)
    })
    .await
    .map_err(|_| refused("recover delivery generations: recovery deadline expired"))?
}

async fn recover_reopen_markers(store: &Store) -> Result<()> {
    let mut after = [0_u8; 16];
    loop {
        let page = loop {
            let result = read(store, move |conn| {
                let mut query = conn.prepare_cached(
                    "SELECT session_id FROM broker_delivery_turn_owners
                     WHERE session_id > ?1 AND reopening = 1 ORDER BY session_id LIMIT ?2",
                )?;
                let page = query.query_map(params![after, PAGE_SIZE], |row| {
                    row.get::<_, Uuid>(0).map(SessionId::from_uuid)
                })?;
                let mut markers = Vec::new();
                for session in page {
                    let session = session?;
                    let expected = owner_snapshot(conn, session)?
                        .filter(|owner| owner.reopening)
                        .ok_or_else(|| refused("reopen_marker_changed"))?;
                    markers.push(ReopenOwner {
                        operation: Uuid::now_v7(),
                        session,
                        expected,
                        update: ReopenUpdate::Abort,
                    });
                }
                Ok(markers)
            })
            .await;
            match result {
                Ok(page) => break page,
                // A repeat cannot repair a row.
                Err(error @ crate::StoreError::Corrupt(_)) => return Err(error),
                Err(error) => {
                    tracing::warn!(%error, "could not read persisted reopen markers");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        };
        let Some(last) = page.last() else {
            return Ok(());
        };
        after = *last.session.as_bytes();
        for change in page {
            let operation = Write::ReopenOwner(Box::new(change));
            while !retry(
                store,
                operation.clone(),
                SETTLEMENT_STEP_BUDGET,
                "abort interrupted reopen",
            )
            .await
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

async fn recover_provider_fences(
    store: &Store,
    gone: &Arc<HashSet<TransportProcess>>,
) -> Result<()> {
    let mut after = [0_u8; 16];
    loop {
        let gone = Arc::clone(gone);
        let (cursor, ended) = read(store, move |conn| {
            let mut query = conn.prepare_cached(
                "SELECT session_id FROM broker_delivery_turn_owners
                 WHERE session_id > ?1 AND provider_fence_id IS NOT NULL
                 ORDER BY session_id LIMIT ?2",
            )?;
            let page = query.query_map(params![after, PAGE_SIZE], |row| {
                row.get::<_, Uuid>(0).map(SessionId::from_uuid)
            })?;
            let mut cursor = None;
            let mut ended = Vec::new();
            for session in page {
                let session = session?;
                cursor = Some(*session.as_bytes());
                if let Some(owner) = owner_snapshot(conn, session)?
                    && let Some(turn) = owner.provider_fence
                    && let Some((start, transport)) = provider_transport(conn, session, owner)?
                    && ceased(transport, &gone)
                {
                    ended.push(ProviderFence {
                        operation: Uuid::now_v7(),
                        session,
                        owner: owner.key,
                        turn: TurnId::from_uuid(turn),
                        update: ProviderFenceUpdate::RestartCessation { start },
                    });
                }
            }
            Ok((cursor, ended))
        })
        .await?;
        let Some(cursor) = cursor else { return Ok(()) };
        after = cursor;
        for change in ended {
            if !retry(
                store,
                Write::ProviderFence(Box::new(change)),
                SETTLEMENT_STEP_BUDGET,
                "recover exact provider cessation",
            )
            .await
            {
                tracing::error!(session = %change.session, turn = %change.turn, "storage_error: provider fence remains");
            }
        }
    }
}

fn ceased(transport: DispatchTransport, gone: &HashSet<TransportProcess>) -> bool {
    match transport {
        DispatchTransport::InProcess | DispatchTransport::Ended => true,
        DispatchTransport::Process(identity) => gone.contains(&identity),
    }
}

/// The process that ran the open turn of `owner`, if one was recorded that can still run.
pub fn owner_process(
    conn: &Connection,
    session: SessionId,
    owner: OwnerSnapshot,
) -> Result<Option<TransportProcess>> {
    let transport = if owner.provider_fence.is_some() {
        provider_transport(conn, session, owner)?.map(|(_, transport)| transport)
    } else {
        submission_transport(conn, session, owner)?
    };
    Ok(match transport {
        Some(DispatchTransport::Process(process)) => Some(process),
        _ => None,
    })
}

/// The recorded process of each turn without an end, but not that of an expiring wait.
pub fn open_turn_processes(conn: &Connection) -> Result<Vec<TransportProcess>> {
    let mut processes = Vec::new();
    let mut page = process_recovery_page(conn, None)?;
    while let Some(&last) = page.last() {
        for session in page {
            if let Some(owner) = owner_snapshot(conn, session)? {
                processes.extend(owner_process(conn, session, owner)?);
            }
        }
        page = process_recovery_page(conn, Some(last))?;
    }
    Ok(processes)
}

/// Page the owners which can depend on orphan process evidence.
pub fn process_recovery_page(
    conn: &Connection,
    after: Option<SessionId>,
) -> Result<Vec<SessionId>> {
    let mut query = conn.prepare_cached(
        "SELECT session_id FROM broker_delivery_turn_owners
         WHERE session_id > ?1 AND (provider_fence_id IS NOT NULL
           OR phase IN ('submitting', 'running', 'unresolved', 'wait_expiring', 'wait_closed'))
         ORDER BY session_id LIMIT ?2",
    )?;
    let cursor = after
        .as_ref()
        .map_or(&[][..], |id| id.as_bytes().as_slice());
    let page = query.query_map(params![cursor, PAGE_SIZE], |row| {
        row.get::<_, Uuid>(0).map(SessionId::from_uuid)
    })?;
    Ok(page.collect::<rusqlite::Result<_>>()?)
}

/// Build the next exact writer transition for a later sweep. Unlike startup,
/// this cannot infer that in-process work ended or queued input was unsent.
pub fn process_recovery_write(
    conn: &Connection,
    session: SessionId,
    gone: &HashSet<TransportProcess, impl BuildHasher>,
    now: Timestamp,
) -> Result<Option<Write>> {
    let Some(owner) = owner_snapshot(conn, session)? else {
        return Ok(None);
    };
    let proved = |transport| match transport {
        DispatchTransport::InProcess => false,
        DispatchTransport::Process(id) => gone.contains(&id),
        DispatchTransport::Ended => true,
    };
    let operation = Uuid::now_v7();
    if let Some(fence) = owner.provider_fence {
        return Ok(provider_transport(conn, session, owner)?
            .filter(|(_, transport)| proved(*transport))
            .map(|(start, _)| {
                Write::ProviderFence(Box::new(ProviderFence {
                    operation,
                    session,
                    owner: owner.key,
                    turn: TurnId::from_uuid(fence),
                    update: ProviderFenceUpdate::RestartCessation { start },
                }))
            }));
    }
    let Some(turn) = owner.turn else {
        return Ok(None);
    };
    let expiry = matches!(
        owner.phase,
        OwnerPhase::WaitExpiring | OwnerPhase::WaitClosed
    );
    let evidence = if expiry {
        if !wait_expiry(conn, session, owner)?
            .and_then(|row| row.transport)
            .is_some_and(proved)
        {
            return Ok(None);
        }
        let Some(wait) = owner.wait else {
            return Ok(None);
        };
        EndEvidence::Waiting(wait)
    } else {
        if !matches!(
            owner.phase,
            OwnerPhase::Submitting | OwnerPhase::Running | OwnerPhase::Unresolved
        ) || !submission_transport(conn, session, owner)?.is_some_and(proved)
        {
            return Ok(None);
        }
        let attempt = match owner.dispatch_attempt {
            Some(1) => DispatchAttempt::First,
            Some(2) => DispatchAttempt::Retry,
            _ => return Ok(None),
        };
        EndEvidence::RestartCessation(attempt)
    };
    let disposition = match (owner.phase, owner.key.parent, owner.key.generation) {
        (OwnerPhase::WaitExpiring, _, _) => EndDisposition::ConfirmExpiredWaitClose,
        (_, Some(parent), Some(number)) => {
            let id = GenerationId {
                parent,
                child: session,
                generation: number,
            };
            let entry = generation(conn, id)?
                .filter(|entry| entry.state == GenerationState::Active)
                .ok_or_else(|| refused("reservation_stale"))?;
            let unresolved = steer::unresolved_for_run(conn, id, Some(turn.turn))?;
            let again = continuation_cut(conn, session, Some(turn.turn))?;
            let mut record = interrupted_record(entry.record, now, unresolved, again);
            if expiry {
                record.status = DelegationStatus::Failed;
                record.reason = Some("background_wait_timeout".into());
                if let Some(result) = record.results.last_mut() {
                    result.status = record.status;
                    result.reason.clone_from(&record.reason);
                }
            }
            EndDisposition::Settle {
                record: Box::new(record),
                report: true,
            }
        }
        _ => EndDisposition::Idle,
    };
    Ok(Some(Write::EndOwner(Box::new(EndOwner {
        operation,
        session,
        owner: owner.key,
        turn,
        evidence,
        disposition,
    }))))
}

/// What the store knows of a run in which nothing works any more.
#[derive(Debug)]
pub enum StuckRun {
    /// The end is stored already.
    Ended(Box<Generation>),
    /// No turn is stored under the slot, and no other turn of the session can be open.
    Unused,
    /// The exact end of the stored turn, or of the wait.
    Proved(InputOwner, TurnStamp, EndEvidence),
    /// Nothing proves an end.
    Open,
}

/// The proof of a restart, for one run in a running daemon. Here the process can still live. So
/// the end that the agent reported for this turn stands for its exit.
pub fn stuck_run(conn: &Connection, id: GenerationId) -> Result<StuckRun> {
    if let Some(row) = generation(conn, id)?.filter(|row| row.record.status.is_terminal()) {
        return Ok(StuckRun::Ended(Box::new(row)));
    }
    let owner = owner_snapshot(conn, id.child)?;
    // A turn of the agent itself, or a reopen. It can belong to any run.
    if owner.is_some_and(|owner| owner.provider_fence.is_some() || owner.reopening) {
        return Ok(StuckRun::Open);
    }
    let ours = owner.filter(|owner| {
        (owner.key.parent, owner.key.generation) == (Some(id.parent), Some(id.generation))
    });
    let Some((owner, turn)) = ours.and_then(|owner| Some((owner, owner.turn?))) else {
        let open = owner.filter(|owner| owner.has_dispatch_fence());
        return Ok(open.map_or(StuckRun::Unused, |_| StuckRun::Open));
    };
    let attempt = match owner.dispatch_attempt {
        Some(1) => Some(DispatchAttempt::First),
        Some(2) => Some(DispatchAttempt::Retry),
        _ => None,
    };
    let evidence = match owner.phase {
        OwnerPhase::Waiting => owner.wait.map(EndEvidence::Waiting),
        OwnerPhase::InputCommitted => Some(EndEvidence::DefinitelyUnsent(attempt)),
        OwnerPhase::Submitting | OwnerPhase::Running | OwnerPhase::Unresolved => {
            let row = crate::turns::get(conn, id.child, turn.turn)?;
            row.filter(|row| matches!(row.native_end, Some(NativeTurnEnd::Native { .. })))
                .and(attempt.map(EndEvidence::Confirmed))
        }
        _ => None,
    };
    Ok(evidence.map_or(StuckRun::Open, |evidence| {
        StuckRun::Proved(owner.key, turn, evidence)
    }))
}

fn restart_evidence(
    conn: &Connection,
    session: fleet_core::SessionId,
    owner: OwnerSnapshot,
    gone: &HashSet<TransportProcess>,
) -> Result<Option<EndEvidence>> {
    if owner.turn.is_none() || owner.provider_fence.is_some() {
        return Ok(None);
    }
    if owner.phase == OwnerPhase::WaitExpiring {
        let proved = wait_expiry(conn, session, owner)?
            .and_then(|row| row.transport)
            .is_some_and(|transport| ceased(transport, gone));
        return Ok(owner.wait.filter(|_| proved).map(EndEvidence::Waiting));
    }
    let attempt = match owner.dispatch_attempt {
        Some(1) => Some(DispatchAttempt::First),
        Some(2) => Some(DispatchAttempt::Retry),
        _ => None,
    };
    if owner.phase == OwnerPhase::InputCommitted {
        return Ok(Some(EndEvidence::DefinitelyUnsent(attempt)));
    }
    if !matches!(
        owner.phase,
        OwnerPhase::Submitting | OwnerPhase::Running | OwnerPhase::Unresolved
    ) {
        return Ok(None);
    }
    let proved = submission_transport(conn, session, owner)?
        .is_some_and(|transport| ceased(transport, gone));
    Ok(attempt
        .filter(|_| proved)
        .map(EndEvidence::RestartCessation))
}

#[derive(Debug, Clone)]
pub struct RestartFence(Arc<HashSet<TransportProcess>>);

impl RestartFence {
    pub(in crate::broker_delivery) fn ended(&self, transport: DispatchTransport) -> bool {
        ceased(transport, &self.0)
    }
}

async fn recover_uncharged(store: &Store, gone: Arc<HashSet<TransportProcess>>) -> Result<()> {
    let mut after = [0_u8; 16];
    let restart = |end| Write::RestartEnd(end, RestartFence(Arc::clone(&gone)));
    loop {
        let gone = Arc::clone(&gone);
        let (cursor, ended) = read(store, move |conn| {
            let mut query = conn.prepare_cached(
                "SELECT session_id FROM broker_delivery_turn_owners
                 WHERE session_id > ?1 AND generation IS NULL AND turn_id IS NOT NULL
                 ORDER BY session_id LIMIT ?2",
            )?;
            let page = query.query_map(params![after, PAGE_SIZE], |row| {
                row.get::<_, Uuid>(0).map(fleet_core::SessionId::from_uuid)
            })?;
            let mut cursor = None;
            let mut ended = Vec::new();
            for session in page {
                let session = session?;
                cursor = Some(*session.as_bytes());
                if let Some(owner) = owner_snapshot(conn, session)?
                    && let Some(turn) = owner.turn
                    && let Some(evidence) = restart_evidence(conn, session, owner, &gone)?
                {
                    ended.push((session, owner.key, turn, evidence));
                }
            }
            Ok((cursor, ended))
        })
        .await?;
        let Some(cursor) = cursor else { return Ok(()) };
        after = cursor;
        for (session, owner, turn, evidence) in ended {
            if !retry(
                store,
                restart(Box::new(EndOwner {
                    operation: Uuid::now_v7(),
                    session,
                    owner,
                    turn,
                    evidence,
                    disposition: EndDisposition::Idle,
                })),
                SETTLEMENT_STEP_BUDGET,
                "recover exact uncharged turn",
            )
            .await
            {
                tracing::error!(%session, "storage_error: uncharged restart end did not commit");
            }
        }
    }
}

fn pending_admission(conn: &Connection, after: [u8; 16]) -> Result<Vec<Delegation>> {
    let mut query = conn.prepare_cached(
        "SELECT candidate.data FROM delegations AS candidate
         WHERE candidate.status IN ('queued', 'running') AND candidate.child_id > ?1
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_turn_owners AS owner
                           WHERE owner.session_id = candidate.child_id AND owner.phase = 'recovery_only'
                             AND owner.parent_id = candidate.parent_id
                             AND owner.generation = json_extract(candidate.data, '$.generation'))
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_generations AS generation
                           WHERE generation.child_id = candidate.child_id
                             AND generation.parent_id = candidate.parent_id
                             AND generation.generation >= json_extract(candidate.data, '$.generation'))
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions AS disposition
                           WHERE disposition.child_id = candidate.child_id
                             AND disposition.parent_id = candidate.parent_id
                             AND disposition.generation = json_extract(candidate.data, '$.generation'))
         ORDER BY candidate.child_id LIMIT ?2",
    )?;
    let data = query.query_map(params![after, PAGE_SIZE], |row| row.get::<_, String>(0))?;
    data.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
}

async fn interrupt(
    store: &Store,
    record: Delegation,
    (now, since): (Timestamp, Timestamp),
    mut owner: Option<OwnerSnapshot>,
    mut cessation: Option<EndEvidence>,
    released: bool,
) -> bool {
    if let Some(reserved) = owner.filter(|owner| {
        owner.phase == OwnerPhase::Reserved && owner.slot_held && owner.provider_fence.is_none()
    }) {
        let session = record.child;
        let id = GenerationId::from(&record);
        let turn = reserved.turn.map(|turn| turn.turn);
        let Ok((wake, unresolved, again)) = read(store, move |conn| {
            let wake = reserved_wake(conn, session, reserved)?;
            let unresolved = steer::unresolved_for_run(conn, id, turn)?;
            Ok((wake, unresolved, continuation_cut(conn, session, None)?))
        })
        .await
        else {
            return false;
        };
        // The phase alone proves that the agent did not get the input of this slot.
        let Some(wake) = wake else {
            let mut record = interrupted_record(record, now, unresolved, again);
            if turn.is_some() {
                tracing::error!(%session, "storage_error: a wake receipt in broker_delivery_owner_operations is missing or unreadable");
                record.status = DelegationStatus::Failed;
                record.reason = Some(NO_WAKE_RECEIPT.into());
                if let Some(result) = record.results.last_mut() {
                    (result.status, result.reason) = (record.status, record.reason.clone());
                }
            } else if record.generation == 1
                && let Some(result) = record.results.last_mut()
            {
                // Its first slot is unused, so no input was accepted.
                result.reason = Some("daemon_restarted_not_started".into());
            }
            return retry(
                store,
                Write::SettleUnused {
                    operation: Uuid::now_v7(),
                    record,
                    owner: reserved.key,
                    report: true,
                    restart: true,
                },
                SETTLEMENT_STEP_BUDGET,
                "recover unused charged reservation",
            )
            .await;
        };
        if !retry(
            store,
            Write::UndoWake {
                operation: Uuid::now_v7(),
                wake,
                owner: reserved.key,
            },
            SETTLEMENT_STEP_BUDGET,
            "recover unused charged wake",
        )
        .await
        {
            return false;
        }
        let Ok(Some(restored)) = read(store, move |conn| owner_snapshot(conn, session)).await
        else {
            return false;
        };
        owner = Some(restored);
    }
    if let Some(current) = owner
        .as_mut()
        .filter(|owner| !released && owner.phase == OwnerPhase::WaitExpiring)
    {
        let (Some(EndEvidence::Waiting(wait)), Some(turn)) = (cessation.take(), current.turn)
        else {
            return true;
        };
        if !retry(
            store,
            Write::EndOwner(Box::new(EndOwner {
                operation: Uuid::now_v7(),
                session: record.child,
                owner: current.key,
                turn,
                evidence: EndEvidence::Waiting(wait),
                disposition: EndDisposition::ConfirmExpiredWaitClose,
            })),
            SETTLEMENT_STEP_BUDGET,
            "recover exact expired background close",
        )
        .await
        {
            return false;
        }
        current.phase = OwnerPhase::WaitClosed;
    }
    if owner.is_some_and(|owner| {
        owner.phase == OwnerPhase::RecoveryOnly
            || owner.provider_fence.is_some()
            || (owner.turn.is_some()
                && !released
                && !matches!(owner.phase, OwnerPhase::Waiting | OwnerPhase::WaitClosed)
                && cessation.is_none())
    }) {
        return true;
    }
    let id = GenerationId::from(&record);
    let turn = owner.and_then(|owner| owner.turn).map(|turn| turn.turn);
    let sent = turn.filter(|_| !matches!(cessation, Some(EndEvidence::DefinitelyUnsent(_))));
    let Ok((unresolved, again)) = read(store, move |conn| {
        let unresolved = steer::unresolved_for_run(conn, id, turn)?;
        Ok((unresolved, continuation_cut(conn, id.child, sent)?))
    })
    .await
    else {
        return false;
    };
    if let Some(evidence) = cessation
        && let Some(owner) = owner
        && let Some(turn) = owner.turn
    {
        return retry(
            store,
            Write::EndOwner(Box::new(EndOwner {
                operation: Uuid::now_v7(),
                session: id.child,
                owner: owner.key,
                turn,
                evidence,
                disposition: EndDisposition::Settle {
                    record: Box::new(interrupted_record(record, now, unresolved, again)),
                    report: true,
                },
            })),
            SETTLEMENT_STEP_BUDGET,
            "recover exact interrupted turn",
        )
        .await;
    }
    if let Some(owner) = owner
        .filter(|row| released || matches!(row.phase, OwnerPhase::Waiting | OwnerPhase::WaitClosed))
    {
        let (Some(turn), Some(wait)) = (owner.turn, owner.wait) else {
            return false;
        };
        let expired = released || owner.phase == OwnerPhase::WaitClosed;
        // The broker reserves UUID version 8 for retry wait IDs.
        let retry_wait = wait.get_version() == Some(uuid::Version::Custom);
        let open_wait = !expired && !retry_wait && unresolved.is_none();
        let mut record = interrupted_record(record, now, unresolved, false);
        let mut report = true;
        if expired || retry_wait {
            record.status = DelegationStatus::Failed;
            if expired {
                record.reason = Some("background_wait_timeout".into());
            } else {
                record.reason = Some("daemon_restarted".into());
            }
        } else if open_wait {
            let Ok((heard, own_turn)) =
                read(store, move |conn| open_wait_end(conn, id, wait, since)).await
            else {
                return false;
            };
            report = heard;
            if again || !own_turn {
                record.reason = Some("daemon_restarted_waiting".into());
            }
        }
        if let Some(result) = record.results.last_mut() {
            result.status = record.status;
            result.reason.clone_from(&record.reason);
        }
        return retry(
            store,
            Write::EndOwner(Box::new(EndOwner {
                operation: Uuid::now_v7(),
                session: id.child,
                owner: owner.key,
                turn,
                evidence: EndEvidence::Waiting(wait),
                disposition: EndDisposition::Settle {
                    record: Box::new(record),
                    report,
                },
            })),
            SETTLEMENT_STEP_BUDGET,
            "recover exact wait",
        )
        .await;
    }
    matches!(
        commit_settlement(
            store,
            Uuid::now_v7(),
            interrupted_record(record, now, unresolved, again),
            true
        )
        .await,
        SettlementCommit::Committed { .. },
    )
}

/// How the start ends an open wait. First: whether the parent hears of it,
/// which needs a wait of the last run and both sessions still in use. Second:
/// whether a turn of the delegate's own was cut, which recovery continues.
fn open_wait_end(
    conn: &Connection,
    id: GenerationId,
    wait: Uuid,
    since: Timestamp,
) -> Result<(bool, bool)> {
    let (in_use, own_turn): (bool, bool) = conn
        .prepare_cached(
            "SELECT child.state NOT IN ('stopped', 'failed') AND EXISTS (
                 SELECT 1 FROM sessions AS parent
                 WHERE parent.id = ?2 AND parent.state NOT IN ('stopped', 'failed')),
               child.state IN ('running', 'awaiting_approval') OR IFNULL(
                 json_extract(child.data, '$.interrupted.mid_turn') = 1
                   AND json_extract(child.data, '$.interrupted.continued') IS NOT 1, 0)
             FROM sessions AS child WHERE child.id = ?1",
        )?
        .query_row(params![id.child.as_bytes(), id.parent.as_bytes()], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    // A UUIDv7 starts with its time in milliseconds (48 bits).
    let began = i64::try_from(wait.as_u128() >> 80).unwrap_or_default();
    Ok((in_use && began >= since.as_millis(), own_turn))
}

/// Whether the cut turn was itself a restart continuation: automatic recovery
/// does not continue it again. A stop marks the session. After a crash its
/// stored continuation is still the turn.
fn continuation_cut(conn: &Connection, child: SessionId, turn: Option<TurnId>) -> Result<bool> {
    let marked: Option<bool> = conn
        .prepare_cached(
            "SELECT IFNULL(json_extract(data, '$.interrupted.mid_turn') = 1
                 AND json_extract(data, '$.interrupted.continued') = 1, 0)
             FROM sessions WHERE id = ?1",
        )?
        .query_row([child.as_bytes().as_slice()], |row| row.get(0))
        .optional()?;
    Ok(marked == Some(true)
        || (turn.is_some() && crate::sessions::restart_turn(conn, child)? == turn))
}

fn interrupted_record(
    mut record: Delegation,
    now: Timestamp,
    unresolved: Option<String>,
    again: bool,
) -> Delegation {
    let id = GenerationId::from(&record);
    record.status = if unresolved.is_some() {
        DelegationStatus::Failed
    } else {
        DelegationStatus::Stopped
    };
    record.phase = DelegationPhase::Idle;
    record.reason = Some(
        if unresolved.is_some() {
            "resume_failed"
        } else if again {
            "daemon_restarted_again"
        } else {
            "daemon_restarted"
        }
        .into(),
    );
    record.waiting_on = None;
    record.notified = false;
    record.updated_at = now;
    record.push_result(DelegationResult {
        unconfirmed_children: Vec::new(),
        generation: id.generation,
        status: record.status,
        item: None,
        excerpt: unresolved.unwrap_or_default(),
        reason: record.reason.clone(),
        finished_at: now,
    });
    record
}

#[derive(Clone, Copy)]
enum Projection {
    Settlement,
    LegacyRepair,
}

impl Projection {
    fn page(
        self,
        conn: &Connection,
        after: Option<GenerationId>,
    ) -> Result<Vec<(GenerationId, Option<Uuid>)>> {
        let sql = match self {
            Self::Settlement => {
                "SELECT parent_id, child_id, generation, operation FROM broker_delivery_generations
                 WHERE state = 'settled' AND operation IS NOT NULL AND projected = 0
                   AND (parent_id, child_id, generation) > (?1, ?2, ?3)
                 ORDER BY parent_id, child_id, generation LIMIT ?4"
            }
            Self::LegacyRepair => {
                "SELECT parent_id, child_id, generation, NULL FROM broker_delivery_generations
                 WHERE state = 'repair_pending' AND (parent_id, child_id, generation) > (?1, ?2, ?3)
                 ORDER BY parent_id, child_id, generation LIMIT ?4"
            }
        };
        let parent = after.map_or([0; 16], |id| *id.parent.as_bytes());
        let child = after.map_or([0; 16], |id| *id.child.as_bytes());
        let generation = after.map_or(-1, |id| i64::from(id.generation));
        let page = conn
            .prepare_cached(sql)?
            .query_map(params![parent, child, generation, PAGE_SIZE], |row| {
                Ok((
                    GenerationId {
                        parent: fleet_core::SessionId::from_uuid(row.get(0)?),
                        child: fleet_core::SessionId::from_uuid(row.get(1)?),
                        generation: row.get(2)?,
                    },
                    row.get(3)?,
                ))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(page)
    }
}

async fn reconcile(
    store: &Store,
    import: Uuid,
    projection: Projection,
    failed: &mut Vec<GenerationId>,
) -> Result<()> {
    let mut after = None;
    loop {
        let page = read(store, move |conn| projection.page(conn, after)).await?;
        let Some((last, _)) = page.last() else {
            return Ok(());
        };
        after = Some(*last);
        for (generation, operation) in page {
            let work = match operation {
                Some(operation) => Write::ProjectSettlement {
                    operation,
                    generation,
                },
                None => Write::RepairLegacy { import, generation },
            };
            if !retry(store, work, OPERATION_BUDGET, "recover delivery projection").await {
                failed.push(generation);
            }
        }
    }
}

async fn retry(store: &Store, operation: Write, budget: Duration, stage: &str) -> bool {
    for _ in 0..ATTEMPTS {
        if write(store, command(operation.clone()), budget, stage)
            .await
            .is_ok()
        {
            return true;
        }
    }
    false
}

async fn read<R: Send + 'static>(
    store: &Store,
    page: impl FnOnce(&Connection) -> Result<R> + Send + 'static,
) -> Result<R> {
    tokio::time::timeout(OPERATION_BUDGET, store.read(page))
        .await
        .map_err(|_| refused("recover delivery generations: read deadline expired"))?
}
