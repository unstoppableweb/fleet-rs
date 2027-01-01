//! One-way startup activation and the inspectable disposition of legacy work.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use fleet_core::model::{DelegationDeliveryOutcome, DelegationDeliveryState};
use fleet_core::{SessionId, Timestamp};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use super::{
    Acceptance, Activation, GenerationId, InputConditions, InputOwner, Write, acceptance_receipt,
    activation, legacy, ownership, refused, require_import, steer,
};
use crate::{Cursor, Page, Paged, Result, Store, StoreError, WriteCmd};

mod recovery;
pub use recovery::RestartFence;
pub use recovery::{
    SettlementCommit, StuckRun, commit_broker_settlement, commit_settlement, process_recovery_page,
    process_recovery_write, recover_generations, recover_generations_after_restart, stuck_run,
};
pub use recovery::{open_turn_processes, owner_process};

const PAGE_SIZE: u32 = 256;
const OPERATION_BUDGET: Duration = Duration::from_secs(30);
const ACTIVATION_BUDGET: Duration = Duration::from_secs(120);
const INPUT_STEP_BUDGET: Duration = Duration::from_secs(5);

/// The writer's verdict for the exact input and report IDs of an attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InputCommit {
    /// The input belongs to its original turn.
    Committed,
    /// This attempt did not commit.
    Rejected,
    /// The writer definitively refused this ownership attempt for a named reason.
    Refused(String),
    /// Shutdown ended the wait after the writer took the claim. Do not replay it.
    Unresolved,
}

/// Commits a serialized actor's input if it still owns the claim.
///
/// Check the claim without waiting on the writer thread. The actor owns a
/// single attempt at a time. Once claimed by the writer, it stays pending
/// until its exact verdict is known. A commit wins over later cancellation.
pub async fn commit_input(
    store: &Store,
    operation: Uuid,
    acceptance: Acceptance,
    current_claim: impl Fn() -> bool + Send + Sync + 'static,
) -> InputCommit {
    commit_input_attempt(
        store,
        operation,
        acceptance,
        None,
        move |fence| current_claim() && fence.claim(),
        std::future::pending(),
    )
    .await
}

/// Commits input using the owner captured by the attempt.
///
/// The guard may refuse the write due to cancellation or a deadline. It
/// cannot authorize the write; the writer compares the exact owner.
pub async fn commit_owned_input(
    store: &Store,
    operation: Uuid,
    acceptance: Acceptance,
    owner: InputOwner,
    conditions: InputConditions,
    not_cancelled: impl Fn() -> bool + Send + Sync + 'static,
) -> InputCommit {
    commit_owned_input_until_shutdown(
        store,
        operation,
        acceptance,
        owner,
        conditions,
        not_cancelled,
        std::future::pending(),
    )
    .await
}

/// Commits owned input without blocking daemon shutdown on the writer verdict.
/// Shutdown after the writer claimed the input is not a refusal.
pub async fn commit_owned_input_until_shutdown(
    store: &Store,
    operation: Uuid,
    acceptance: Acceptance,
    owner: InputOwner,
    conditions: InputConditions,
    not_cancelled: impl Fn() -> bool + Send + Sync + 'static,
    shutdown: impl Future<Output = ()>,
) -> InputCommit {
    commit_owned_input_with_fence(
        store,
        operation,
        acceptance,
        owner,
        conditions,
        move |fence| not_cancelled() && fence.claim(),
        shutdown,
    )
    .await
}

/// A writer admission step with the input deadline and cancellation fence.
#[derive(Debug)]
pub struct InputWriterFence<'a> {
    claimed: &'a AtomicBool,
    deadline: Instant,
}

impl InputWriterFence<'_> {
    /// Returns true when this writer wins the input fence.
    pub fn claim(self) -> bool {
        Instant::now() < self.deadline && !self.claimed.swap(true, Ordering::AcqRel)
    }
}

/// Commits owned input with a callback at the writer fence.
pub async fn commit_owned_input_with_fence(
    store: &Store,
    operation: Uuid,
    acceptance: Acceptance,
    owner: InputOwner,
    conditions: InputConditions,
    admit: impl Fn(InputWriterFence<'_>) -> bool + Send + Sync + 'static,
    shutdown: impl Future<Output = ()>,
) -> InputCommit {
    commit_input_attempt(
        store,
        operation,
        acceptance,
        Some((owner, conditions)),
        admit,
        shutdown,
    )
    .await
}

async fn commit_input_attempt(
    store: &Store,
    operation: Uuid,
    acceptance: Acceptance,
    owner: Option<(InputOwner, InputConditions)>,
    admit: impl Fn(InputWriterFence<'_>) -> bool + Send + Sync + 'static,
    shutdown: impl Future<Output = ()>,
) -> InputCommit {
    let fence = InputFence(Arc::new(AtomicBool::new(false)));
    let writer = Arc::clone(&fence.0);
    let deadline = Instant::now() + INPUT_STEP_BUDGET;
    let command = match &owner {
        Some((owner, conditions)) => Write::AcceptOwned {
            operation,
            acceptance: acceptance.clone(),
            owner: *owner,
            conditions: conditions.clone(),
        },
        None => Write::Accept {
            operation,
            acceptance: acceptance.clone(),
        },
    };
    let write = store.write_if(self::command(command), move || {
        let admitted = admit(InputWriterFence {
            claimed: &writer,
            deadline,
        });
        #[cfg(test)]
        if admitted {
            super::tests::pause_input_after_writer_claim(operation);
        }
        admitted
    });
    tokio::pin!(write, shutdown);
    let response = tokio::select! {
        biased;
        response = tokio::time::timeout(INPUT_STEP_BUDGET, &mut write) => response,
        () = &mut shutdown => {
            return if fence.0.swap(true, Ordering::AcqRel) {
                InputCommit::Unresolved
            } else {
                InputCommit::Rejected
            };
        }
    };
    let cancelled_before_writer = !fence.0.swap(true, Ordering::AcqRel);
    let response = match response {
        Ok(result) => result,
        Err(_) if cancelled_before_writer => Err(StoreError::GuardRefused),
        Err(_) => tokio::select! {
            biased;
            response = &mut write => response,
            () = &mut shutdown => return InputCommit::Unresolved,
        },
    };
    let lost_verdict = match response {
        Ok(_) => return InputCommit::Committed,
        Err(StoreError::Refused(reason)) if owner.is_some() => {
            return InputCommit::Refused(reason);
        }
        Err(StoreError::Closed) => !cancelled_before_writer,
        Err(_) => false,
    };
    let exact = Arc::new((acceptance, owner));
    let mut delay = Duration::from_millis(50);
    loop {
        let exact = Arc::clone(&exact);
        let read = store.read(move |conn| {
            let (acceptance, owner) = &*exact;
            match owner {
                Some((owner, conditions)) => ownership::input_receipt_matches(
                    conn, operation, acceptance, *owner, conditions,
                ),
                None => {
                    Ok(acceptance_receipt(conn, operation)?.map(|receipt| &receipt == acceptance))
                }
            }
        });
        let interrupted = if lost_verdict {
            InputCommit::Unresolved
        } else {
            InputCommit::Rejected
        };
        let result = tokio::select! {
            biased;
            result = tokio::time::timeout(INPUT_STEP_BUDGET, read) => result,
            () = &mut shutdown => return interrupted,
        };
        match result {
            Ok(Ok(Some(true))) => return InputCommit::Committed,
            Ok(Ok(_)) => return InputCommit::Rejected,
            _ if !lost_verdict => return InputCommit::Rejected,
            _ => {
                tokio::select! {
                    () = tokio::time::sleep(delay) => {}
                    () = &mut shutdown => return interrupted,
                }
                delay = (delay * 2).min(Duration::from_secs(2));
            }
        }
    }
}

struct InputFence(Arc<AtomicBool>);

impl Drop for InputFence {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// A legacy generation's disposition at activation, not a completion report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    /// An interrupted legacy generation whose delivery cannot be established.
    DeliveryUnknown,
    /// A request that still needs input from its caller before it can run.
    RequiresNewRequest,
    /// No settlement receipt could be committed for this generation.
    StorageError,
}

/// Pages reports and delivery outcomes for `parent` in exact generation order.
pub fn outcomes(
    conn: &Connection,
    parent: SessionId,
    page: &Page,
) -> Result<Paged<DelegationDeliveryOutcome>> {
    let (generation, child) = page
        .after
        .as_ref()
        .map(Cursor::to_order)
        .transpose()?
        .unwrap_or((-1, [0; 16]));
    let limit = page.clamped_limit();
    let mut query = conn.prepare_cached(
        "SELECT child_id, generation, disposition FROM broker_delivery_cutover_dispositions
           WHERE parent_id = ?1 AND (child_id, generation) > (?2, ?3)
         UNION ALL
         SELECT r.child_id, r.generation, 'delivery_unresolved' FROM broker_delivery_steer_reports AS r
           JOIN broker_delivery_steers AS s USING (operation)
           WHERE r.parent_id = ?1 AND s.phase = 'unresolved' AND (r.child_id, r.generation) > (?2, ?3)
             AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions AS d
                              WHERE (d.parent_id, d.child_id, d.generation) = (r.parent_id, r.child_id, r.generation))
         UNION ALL
         SELECT g.child_id, g.generation,
                CASE WHEN g.accepted_by IS NULL THEN 'report_unread' ELSE 'report_accepted' END
           FROM broker_delivery_generations AS g
           WHERE g.parent_id = ?1 AND g.report = 1 AND (g.child_id, g.generation) > (?2, ?3)
             AND NOT EXISTS (SELECT 1 FROM broker_delivery_cutover_dispositions AS d
                              WHERE (d.parent_id, d.child_id, d.generation) = (g.parent_id, g.child_id, g.generation))
             AND NOT EXISTS (SELECT 1 FROM broker_delivery_steer_reports AS r
                               JOIN broker_delivery_steers AS s USING (operation)
                              WHERE (r.parent_id, r.child_id, r.generation) = (g.parent_id, g.child_id, g.generation)
                                AND s.phase = 'unresolved')
         ORDER BY child_id, generation LIMIT ?4",
    )?;
    let mut result = Vec::new();
    let mut rows = query.query(params![parent.as_bytes(), child, generation, limit + 1])?;
    while let Some(row) = rows.next()? {
        let outcome = match row.get::<_, String>(2)?.as_str() {
            "report_unread" => DelegationDeliveryState::ReportUnread,
            "report_accepted" => DelegationDeliveryState::ReportAccepted,
            "delivery_unknown" => DelegationDeliveryState::DeliveryUnknown,
            "requires_new_request" => DelegationDeliveryState::RequiresNewRequest,
            "delivery_unresolved" => DelegationDeliveryState::DeliveryUnresolved,
            "storage_error" => DelegationDeliveryState::StorageError,
            _ => return Err(StoreError::Corrupt("invalid delivery outcome".into())),
        };
        result.push(DelegationDeliveryOutcome {
            parent,
            child: SessionId::from_uuid(row.get(0)?),
            generation: row.get(1)?,
            outcome,
        });
    }
    Ok(Paged::from_overfetched(result, limit, |last| {
        Cursor::from_order(i64::from(last.generation), last.child.as_bytes())
    }))
}

/// Reads the durable cutover outcome of this exact legacy generation.
pub fn disposition(conn: &Connection, id: GenerationId) -> Result<Option<Disposition>> {
    let value: Option<String> = conn
        .prepare_cached(
            "SELECT disposition FROM broker_delivery_cutover_dispositions
             WHERE child_id = ?1 AND parent_id = ?2 AND generation = ?3",
        )?
        .query_row(
            params![id.child.as_bytes(), id.parent.as_bytes(), id.generation],
            |row| row.get(0),
        )
        .optional()?;
    value
        .map(|value| match value.as_str() {
            "delivery_unknown" => Ok(Disposition::DeliveryUnknown),
            "requires_new_request" => Ok(Disposition::RequiresNewRequest),
            "storage_error" => Ok(Disposition::StorageError),
            _ => Err(StoreError::Corrupt("invalid cutover disposition".into())),
        })
        .transpose()
}

pub(super) fn inspection_only(conn: &Connection) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT cutover FROM broker_delivery_activation WHERE singleton = 1")?
        .query_row([], |row| row.get(0))
        .optional()?
        .unwrap_or(false))
}

pub(super) fn activate(conn: &Connection, import: Uuid) -> Result<()> {
    if activation(conn)? == Activation::Active(import) && inspection_only(conn)? {
        return Ok(());
    }
    require_import(conn, import)?;
    let ambiguous: bool = conn.query_row(
        "SELECT EXISTS (
            SELECT child_id FROM broker_delivery_generations
            WHERE state = 'active' GROUP BY child_id HAVING COUNT(*) > 1
         )",
        [],
        |row| row.get(0),
    )?;
    if ambiguous {
        return Err(refused("owner_ambiguous"));
    }
    legacy::activate(conn, import)?;
    conn.execute(
        "UPDATE broker_delivery_generations SET report = 0
         WHERE report = 1 AND operation IS NULL",
        [],
    )?;
    conn.execute(
        "INSERT INTO broker_delivery_cutover_dispositions
         SELECT child_id, parent_id, json_extract(data, '$.generation'),
                CASE status WHEN 'queued' THEN 'requires_new_request' ELSE 'delivery_unknown' END
         FROM delegations WHERE status IN ('queued', 'running')",
        [],
    )?;
    conn.execute(
        "UPDATE broker_delivery_activation SET cutover = 1 WHERE singleton = 1",
        [],
    )?;
    Ok(())
}

fn command(write: Write) -> WriteCmd {
    WriteCmd::BrokerDelivery(Box::new(write))
}

async fn write(store: &Store, command: WriteCmd, budget: Duration, stage: &str) -> Result<()> {
    match tokio::time::timeout(budget, store.write(command)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(StoreError::Refused(reason))) => Err(refused(&format!("{stage}: {reason}"))),
        Ok(Err(_)) => Err(refused(&format!("{stage}: store write failed"))),
        Err(_) => Err(refused(&format!("{stage}: store verdict deadline expired"))),
    }
}

/// Cancels the preceding daemon's unmaterialized launch grants before admission.
///
/// Call with exclusive daemon ownership. A materialized child must use turn
/// recovery instead; its session row is not proof of an unused grant.
///
/// # Errors
/// Refuses startup if the exact grant cannot be reconciled or recovery times out.
pub async fn recover_launch_grants(store: &Store) -> Result<()> {
    const STAGE: &str = "recover launch grants";
    tokio::time::timeout(ACTIVATION_BUDGET, async {
        loop {
            let page = tokio::time::timeout(
                OPERATION_BUDGET,
                store.read(|conn| ownership::launch::pending(conn, PAGE_SIZE)),
            )
            .await
            .map_err(|_| refused("recover launch grants: page deadline expired"))?
            .map_err(|e| e.in_table("broker_delivery_owner_operations"))?;
            if page.is_empty() {
                return Ok(());
            }
            let batch = WriteCmd::Batch(
                page.into_iter()
                    .map(|grant| command(Write::CancelRowlessLaunch(grant)))
                    .collect(),
            );
            write(store, batch, OPERATION_BUDGET, STAGE).await?;
        }
    })
    .await
    .map_err(|_| refused("recover launch grants: recovery deadline expired"))?
}

/// Records which held requests the sender must submit again after restart.
///
/// # Errors
/// Returns a refusal if the dispositions cannot be committed before startup.
pub async fn recover_held_followups(store: &Store) -> Result<()> {
    const STAGE: &str = "recover held follow-ups";
    tokio::time::timeout(ACTIVATION_BUDGET, async {
        loop {
            let page = tokio::time::timeout(
                OPERATION_BUDGET,
                store.read(|conn| ownership::followup::pending(conn, PAGE_SIZE)),
            )
            .await
            .map_err(|_| refused("recover held follow-ups: page deadline expired"))??;
            if page.is_empty() {
                return Ok(());
            }
            let batch = WriteCmd::Batch(
                page.into_iter()
                    .map(|id| command(Write::RecoverHeldFollowup(id)))
                    .collect(),
            );
            write(store, batch, OPERATION_BUDGET, STAGE).await?;
        }
    })
    .await
    .map_err(|_| refused("recover held follow-ups: recovery deadline expired"))?
}

/// Before recovery changes a session, the start writes for each run that the restart cut who tells
/// its parent. Recovery continues a delegate only for a turn that its row still owes, and not at an
/// open usage limit. In each other case the report itself is news. The end `_unsent` says that
/// follow-ups for the delegate are lost: the journal still has them as `held`. A report from `since`
/// or before is of an earlier restart, and so is the report of a run that has a later one. A stop has
/// copied the end to `delegations` before this, so the copy is made again.
pub(super) fn tell_left(conn: &Connection, since: Timestamp) -> Result<()> {
    conn.prepare_cached(
        "UPDATE broker_delivery_generations AS cut INDEXED BY broker_delivery_unread
         SET projected = 0, data = json_set(data, '$.results[#-1].reason', data ->> '$.results[#-1].reason'
             || iif(data ->> '$.results[#-1].reason' = 'daemon_restarted' AND NOT EXISTS (
                 SELECT 1 FROM sessions AS child
                 WHERE child.id = child_id AND child.data ->> '$.interrupted.cause' IS NOT 'usage_limit'
                     AND (child.state IN ('running', 'awaiting_approval')
                     OR (child.data ->> '$.interrupted.mid_turn' = 1
                         AND child.data ->> '$.interrupted.continued' IS NOT 1))), '_left', '')
             || iif(EXISTS (
                 SELECT 1 FROM broker_delivery_owner_operations
                 WHERE followup_target = child_id AND kind = 'held_followup' AND outcome = 'held'
             ), '_unsent', ''))
         WHERE report = 1 AND accepted_by IS NULL AND data ->> '$.status' = 'stopped'
           AND data ->> '$.results[#-1].reason' IN
               ('daemon_restarted', 'daemon_restarted_again', 'daemon_restarted_waiting')
           AND data ->> '$.results[#-1].finished_at' > ?1
           AND NOT EXISTS (SELECT 1 FROM broker_delivery_generations AS later
               WHERE later.child_id = cut.child_id AND later.generation > cut.generation)",
    )?
    .execute([since.as_millis()])?;
    Ok(())
}

/// Resolves the preceding daemon's submission fences before loading wakes.
///
/// Call only with exclusive daemon ownership, after confirming the previous
/// daemon cannot dispatch. A reservation that never granted permission can
/// be released. A steer granted permission remains unresolved without proof.
///
/// # Errors
/// Returns a refusal on a failed store operation or expired recovery budget.
pub async fn recover_steers(store: &Store) -> Result<()> {
    tokio::time::timeout(ACTIVATION_BUDGET, async {
        let mut after = None;
        loop {
            let page = tokio::time::timeout(
                OPERATION_BUDGET,
                store.read(move |conn| steer::pending(conn, after, PAGE_SIZE)),
            )
            .await
            .map_err(|_| refused("recover steer submissions: page deadline expired"))?
            .map_err(|e| e.in_table("broker_delivery_steers"))?;
            let Some((last, _)) = page.last() else {
                return Ok(());
            };
            after = Some(last.operation);
            let batch = WriteCmd::Batch(
                page.into_iter()
                    .map(|(identity, phase)| {
                        let verdict = match phase {
                            steer::Pending::Reserved => steer::Verdict::NeverSubmitted,
                            steer::Pending::Submitted => steer::Verdict::Unresolved,
                        };
                        command(Write::Steer(steer::Write::Resolve { identity, verdict }))
                    })
                    .collect(),
            );
            write(store, batch, OPERATION_BUDGET, "recover steer submissions").await?;
        }
    })
    .await
    .map_err(|_| refused("recover steer submissions: recovery deadline expired"))?
}

/// Imports legacy snapshots and activates the broker under an external daemon fence.
///
/// Call only with exclusive daemon ownership and both senders disabled. A
/// failed or unknown verdict is not permission to serve; retry startup from
/// the durable phase instead.
///
/// # Errors
/// Returns a refusal if the phase, an import page, or activation cannot commit.
pub async fn activate_store(store: &Store) -> Result<Uuid> {
    let (phase, cutover) = tokio::time::timeout(
        OPERATION_BUDGET,
        store.read(|conn| Ok((activation(conn)?, inspection_only(conn)?))),
    )
    .await
    .map_err(|_| refused("delivery cutover: phase read deadline expired"))?
    .map_err(|_| refused("delivery cutover: phase read failed"))?;
    let import = match phase {
        Activation::Active(import) if cutover => return Ok(import),
        Activation::Active(_) => return Err(refused("delivery cutover: unexpected active policy")),
        Activation::Importing(import) => import,
        Activation::Inactive => {
            let import = Uuid::now_v7();
            write(
                store,
                command(Write::BeginImport(import)),
                OPERATION_BUDGET,
                "begin delivery import",
            )
            .await?;
            import
        }
    };
    let mut after = [0; 16];
    loop {
        let page = tokio::time::timeout(
            OPERATION_BUDGET,
            store.read(move |conn| {
                let mut query = conn.prepare_cached(
                "SELECT child_id FROM delegations WHERE child_id > ?1 ORDER BY child_id LIMIT ?2",
            )?;
                let page = query
                    .query_map(params![after, PAGE_SIZE], |row| row.get::<_, [u8; 16]>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(page)
            }),
        )
        .await
        .map_err(|_| refused("delivery import: page read deadline expired"))?
        .map_err(|_| refused("delivery import: page read failed"))?;
        let Some(last) = page.last() else { break };
        after = *last;
        let batch = WriteCmd::Batch(
            page.into_iter()
                .map(|id| {
                    command(Write::ImportLegacy {
                        import,
                        child: SessionId::from_uuid(Uuid::from_bytes(id)),
                    })
                })
                .collect(),
        );
        write(store, batch, OPERATION_BUDGET, "delivery import page").await?;
    }
    write(
        store,
        command(Write::ActivateCutover(import)),
        ACTIVATION_BUDGET,
        "activate delivery import",
    )
    .await?;
    Ok(import)
}
