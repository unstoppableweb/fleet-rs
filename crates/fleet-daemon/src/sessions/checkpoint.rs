use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use fleet_core::model::LastTurn;
use fleet_core::{SessionId, TurnId};
use fleet_protocol::response::DispatchRepairResult;
use fleet_store::dispatch_repair::{CheckpointStamp, checkpoint_stamp};
use fleet_store::{
    HistoryMarkerOwner, HistoryWriteFailure, NativeTurnEnd, StoreError, TurnRecord, WriteCmd,
    forks, sessions, turns,
};

use super::env::Env;
use crate::error::{ServiceError, ServiceResult};

const RECONCILE_LIMIT: Duration = Duration::from_secs(5);
// Starts when the close begins, or after the exit wait when no close is in progress.
const MARKER_BUDGET: Duration = Duration::from_secs(20);
const PROOF_TIMEOUT: &str = "session close: checkpoint exit proof write timed out";

const NO_EXIT_PROOF: &str =
    "process exit not confirmed; the local person can preview dispatch repair";
const RESTORE_PENDING: &str = "checkpoint restore not confirmed";

fn has_native_end(record: &TurnRecord) -> bool {
    record.ended_at.is_some() && matches!(record.native_end, Some(NativeTurnEnd::Native { .. }))
}

pub(super) type WriteHook = Arc<dyn Fn() + Send + Sync>;

pub(super) async fn write_settlement(
    env: &Env,
    id: SessionId,
    turn: TurnId,
    include_turnless: bool,
    command: WriteCmd,
) -> fleet_store::Result<fleet_store::WriteOutcome> {
    write_settlement_with_hook(env, id, turn, include_turnless, command, None).await
}

pub(super) async fn write_settlement_with_hook(
    env: &Env,
    id: SessionId,
    turn: TurnId,
    include_turnless: bool,
    command: WriteCmd,
    on_write: Option<WriteHook>,
) -> fleet_store::Result<fleet_store::WriteOutcome> {
    let store = env.store();
    tokio::time::timeout(RECONCILE_LIMIT, async {
        let command = env
            .guard_dispatch_write(id, turn, include_turnless, command)
            .await?;
        let write = |cmd| async {
            match on_write.clone() {
                Some(hook) => {
                    store
                        .write_if(cmd, move || {
                            hook();
                            true
                        })
                        .await
                }
                None => store.write(cmd).await,
            }
        };
        if let Ok(outcome) = write(command.clone()).await {
            Ok(outcome)
        } else {
            #[cfg(feature = "test-support")]
            env.checkpoint_retry_pause.pause(id).await;
            write(command).await
        }
    })
    .await
    .unwrap_or_else(|_| {
        Err(StoreError::Refused(
            "checkpoint settlement not confirmed".into(),
        ))
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Restore {
    pub(super) turn: TurnId,
}

impl Restore {
    async fn confirmed(self, env: &Env, id: SessionId) -> bool {
        let store = env.store();
        let command = WriteCmd::RestoreHistoryTurn(id, self.turn);
        let restore = async {
            if let Ok(command) = env
                .guard_dispatch_write(id, self.turn, false, command)
                .await
            {
                let _ = store.write(command).await;
            }
            store
                .read(move |conn| Ok(!forks::turn_checkpoint(conn, id, self.turn)?))
                .await
        };
        matches!(
            tokio::time::timeout(RECONCILE_LIMIT, restore).await,
            Ok(Ok(true))
        )
    }
}

impl Env {
    pub(super) async fn note_history_closure(
        self: &std::sync::Arc<Self>,
        id: SessionId,
        turn: TurnId,
    ) {
        if !self.source_uses.keep_closure(id, turn) || self.persist_history_closure(id, turn).await
        {
            return;
        }
        let env = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = env.deps.shutdown.cancelled() => return,
                    () = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
                let _hold = env.source_uses.invalidate(id).await;
                if env.persist_history_closure(id, turn).await {
                    return;
                }
            }
        });
    }

    async fn persist_history_closure(&self, id: SessionId, turn: TurnId) -> bool {
        let Ok(outcome) = write_settlement(
            self,
            id,
            turn,
            false,
            WriteCmd::ConfirmHistoryClosure(id, turn),
        )
        .await
        else {
            return false;
        };
        if outcome.rows == 0 && self.source_uses.has_unresolved_write(id, turn) {
            let acknowledged = self.store().read(move |conn| {
                Ok(forks::pending_dispatches(conn, id)?
                    .into_iter()
                    .any(|row| row.turn == turn && row.native_closed)
                    || turns::get(conn, id, turn)?
                        .as_ref()
                        .is_some_and(has_native_end))
            });
            if !matches!(
                tokio::time::timeout(RECONCILE_LIMIT, acknowledged).await,
                Ok(Ok(true))
            ) {
                return false;
            }
        }
        self.source_uses.clear_closure(id, turn);
        true
    }

    pub(super) async fn write_promotion(
        &self,
        session: SessionId,
        turn: TurnId,
        promotion: fleet_core::RequestId,
        admitted: std::sync::Weak<()>,
        fallback: bool,
    ) -> fleet_store::Result<()> {
        self.store()
            .write_if(
                WriteCmd::PromoteDispatch(session, turn, promotion, fallback),
                move || admitted.strong_count() != 0,
            )
            .await?;
        Ok(())
    }

    pub(super) async fn guard_dispatch_write(
        &self,
        id: SessionId,
        turn: TurnId,
        include_turnless: bool,
        command: WriteCmd,
    ) -> fleet_store::Result<WriteCmd> {
        let stamps = tokio::time::timeout(
            RECONCILE_LIMIT,
            self.store().read(move |conn| {
                let mut stamps = vec![
                    checkpoint_stamp(conn, id, Some(turn))?
                        .unwrap_or_else(|| CheckpointStamp::missing(id, Some(turn))),
                ];
                if include_turnless {
                    stamps.push(
                        checkpoint_stamp(conn, id, None)?
                            .unwrap_or_else(|| CheckpointStamp::missing(id, None)),
                    );
                }
                Ok(stamps)
            }),
        )
        .await
        .map_err(|_| revision_timeout())??;
        Ok(WriteCmd::GuardHistory(stamps, Box::new(command)))
    }

    pub(super) async fn mark_history_write_failed(
        &self,
        id: SessionId,
        turn: Option<TurnId>,
        failure: HistoryWriteFailure,
    ) {
        self.mark_history_write_failed_with_owner(id, turn, failure, None)
            .await;
    }

    pub(super) async fn mark_history_write_failed_with_owner(
        &self,
        id: SessionId,
        turn: Option<TurnId>,
        failure: HistoryWriteFailure,
        owner: Option<HistoryMarkerOwner>,
    ) {
        let write = self.source_uses.unresolved(id, turn, failure, owner);
        let command = match (turn, write.owner) {
            (None, Some(owner)) => {
                WriteCmd::MarkTurnlessHistoryWriteFailed(id, write.failure, owner)
            }
            _ => WriteCmd::MarkHistoryWriteFailed(id, turn, write.failure),
        };
        let write_marker = async {
            let command = if let Some(turn) = turn {
                self.guard_dispatch_write(id, turn, false, command).await?
            } else {
                command
            };
            self.store().write(command).await
        };
        if matches!(
            tokio::time::timeout(RECONCILE_LIMIT, write_marker).await,
            Ok(Ok(_))
        ) {
            self.source_uses.clear_unresolved_write(id, turn, write);
        }
    }

    pub(super) async fn handoff_checkpoint_pending(&self, id: SessionId) -> bool {
        if self.source_uses.history_uncertain(id) {
            return true;
        }
        let lookup = self.read_handoff_checkpoint(id).await;
        lookup.unwrap_or_else(|error| {
            tracing::warn!(session = %id, %error, "deferring handoff after checkpoint lookup failed");
            true
        })
    }

    async fn read_handoff_checkpoint(&self, id: SessionId) -> fleet_store::Result<bool> {
        #[cfg(feature = "test-support")]
        if self
            .fail_handoff_checkpoint_lookup
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return Err(StoreError::Refused(
                "synthetic checkpoint lookup error".into(),
            ));
        }
        self.store()
            .read(move |conn| forks::handoff_history_pending(conn, id))
            .await
    }

    pub(super) async fn settlement_committed(&self, id: SessionId, turn: TurnId) -> bool {
        let read = self
            .store()
            .read(move |conn| forks::turn_checkpoint(conn, id, turn));
        matches!(
            tokio::time::timeout(RECONCILE_LIMIT, read).await,
            Ok(Ok(false))
        )
    }

    pub(super) async fn reconcile_dispatch_blocks(&self, id: SessionId) {
        let blocks = self.source_uses.dispatch_blocks(id);
        if blocks.is_empty() {
            return;
        }
        let read = self.store().read(move |conn| {
            let mut settled = Vec::new();
            for (turn, _) in blocks {
                if !forks::turn_checkpoint(conn, id, turn)? {
                    settled.push(turn);
                }
            }
            Ok(settled)
        });
        if let Ok(Ok(settled)) = tokio::time::timeout(RECONCILE_LIMIT, read).await {
            for turn in settled {
                self.source_uses.clear_dispatch_block(id, turn);
            }
        }
    }

    pub(super) async fn history_end_committed(&self, end: TurnRecord) -> bool {
        let read = self
            .store()
            .read(move |conn| Ok(turns::get(conn, end.session, end.turn)?.as_ref() == Some(&end)));
        matches!(
            tokio::time::timeout(RECONCILE_LIMIT, read).await,
            Ok(Ok(true))
        )
    }

    pub(super) async fn reconcile_dispatch_restore(
        &self,
        id: SessionId,
        restore: Restore,
    ) -> ServiceResult<()> {
        if !restore.confirmed(self, id).await {
            return Err(blocked(RESTORE_PENDING));
        }
        self.source_uses.clear_dispatch_restore(id, restore);
        self.source_uses
            .clear_unresolved(id, Some(restore.turn), HistoryWriteFailure::Checkpoint);
        Ok(())
    }

    pub(super) async fn dispatch_detail(
        &self,
        id: SessionId,
        live: bool,
    ) -> ServiceResult<(Option<String>, Option<TurnId>, Option<DispatchRepairResult>)> {
        let restoring = !self.source_uses.dispatch_restores(id).is_empty();
        let live_blocks = self.source_uses.dispatch_blocks(id);
        Ok(self
            .store()
            .read(move |conn| {
                let reason = if restoring {
                    Some(RESTORE_PENDING)
                } else if live {
                    let mut reason = None;
                    for (turn, candidate) in live_blocks {
                        if forks::turn_checkpoint(conn, id, turn)? {
                            reason = Some(candidate);
                            break;
                        }
                    }
                    reason
                } else if let Some(pending) = forks::pending_dispatch(conn, id)? {
                    let proof = pending.process_exited
                        || pending.native_closed
                        || turns::get(conn, id, pending.turn)?
                            .as_ref()
                            .is_some_and(has_native_end);
                    Some(if proof {
                        "checkpoint settlement not confirmed"
                    } else {
                        NO_EXIT_PROOF
                    })
                } else {
                    None
                };
                Ok((
                    reason.map(str::to_owned),
                    forks::unconfirmed_dispatch(conn, id)?,
                    fleet_store::dispatch_repair::receipt(conn, id)?
                        .map(|receipt| super::repair::receipt_result(id, receipt)),
                ))
            })
            .await?)
    }

    pub(super) async fn confirm_dispatch_exit(
        self: &Arc<Self>,
        id: SessionId,
        turns: &HashSet<TurnId>,
        owner: Option<HistoryMarkerOwner>,
        turnless_required: bool,
        started: Option<tokio::time::Instant>,
        handle: &dyn fleet_harness::HarnessSession,
    ) -> ServiceResult<()> {
        if !matches!(
            tokio::time::timeout(RECONCILE_LIMIT, handle.wait_history_process_exit()).await,
            Ok(true)
        ) || (turns.is_empty() && owner.is_none() && !turnless_required)
        {
            return Ok(());
        }
        // With no close in progress, the budget starts after the process exit wait.
        let started = started.unwrap_or_else(tokio::time::Instant::now);
        self.record_dispatch_exit(id, turns, owner, turnless_required, started)
            .await
    }

    pub(super) async fn record_dispatch_exit(
        self: &Arc<Self>,
        id: SessionId,
        turns: &HashSet<TurnId>,
        owner: Option<HistoryMarkerOwner>,
        turnless_required: bool,
        started: tokio::time::Instant,
    ) -> ServiceResult<()> {
        let marker = owner.map(|owner| WriteCmd::ConfirmTurnlessHistoryExit {
            session: id,
            owner: Some(owner),
            required: turnless_required,
        });
        if turns.is_empty() && marker.is_none() && !turnless_required {
            return Ok(());
        }
        let turns = Arc::new(turns.clone());
        let result = async {
            if turns.is_empty() {
                return Ok(());
            }
            let proof = self.guard_dispatch_exit(id, &turns).await?;
            if self.write_dispatch_exit(proof).await.is_ok() {
                return Ok(());
            }
            #[cfg(feature = "test-support")]
            self.checkpoint_retry_pause.pause(id).await;
            let proof = self.guard_dispatch_exit(id, &turns).await?;
            self.write_dispatch_exit(proof).await
        }
        .await;
        if result.is_err() && !turns.is_empty() {
            let env = Arc::clone(self);
            self.source_uses.keep_exit(id, Arc::clone(&turns));
            tokio::spawn(async move {
                env.retry_dispatch_exit(id, turns).await;
            });
        }
        // The marker proof never holds dispatch.
        let mut marked = Ok(());
        if marker.is_none() && turnless_required {
            tracing::warn!(session = %id, "turnless exit proof has no marker owner");
            marked = Err(ServiceError::unavailable(
                "turnless exit proof has no marker owner",
            ));
        }
        if let Some(marker) = marker {
            let mut transient = false;
            let tries = marker_inline_tries(started.elapsed());
            for attempt in 1..=tries {
                (marked, transient) = self.write_exit_proof(marker.clone()).await;
                match &marked {
                    Ok(()) => break,
                    Err(error) if attempt == tries => {
                        tracing::warn!(session = %id, %error, "turnless exit proof was not saved");
                    }
                    Err(_) => {
                        #[cfg(feature = "test-support")]
                        self.checkpoint_retry_pause.pause(id).await;
                    }
                }
            }
            if marked.is_err() && transient {
                let (env, claims) = (Arc::clone(self), self.index.claims(id));
                tokio::spawn(async move { env.retry_turnless_exit(id, marker, claims).await });
            }
        }
        result.and(marked)
    }

    async fn guard_dispatch_exit(
        &self,
        id: SessionId,
        turns: &Arc<HashSet<TurnId>>,
    ) -> fleet_store::Result<WriteCmd> {
        let turns = Arc::clone(turns);
        tokio::time::timeout(
            RECONCILE_LIMIT,
            self.store().read(move |conn| {
                let mut stamps = Vec::with_capacity(turns.len());
                let mut proofs = Vec::with_capacity(turns.len());
                for &turn in turns.iter() {
                    if let Some(stamp) = checkpoint_stamp(conn, id, Some(turn))? {
                        stamps.push(stamp);
                        proofs.push(WriteCmd::ConfirmHistoryExit(id, turn));
                    }
                }
                Ok(WriteCmd::GuardHistory(
                    stamps,
                    Box::new(WriteCmd::Batch(proofs)),
                ))
            }),
        )
        .await
        .map_err(|_| revision_timeout())?
    }

    async fn retry_dispatch_exit(&self, id: SessionId, turns: Arc<HashSet<TurnId>>) {
        for tries in 0u64.. {
            tokio::select! {
                () = self.deps.shutdown.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
            let _hold = self.source_uses.invalidate(id).await;
            let result = match self.guard_dispatch_exit(id, &turns).await {
                Ok(proof) => self.write_dispatch_exit(proof).await,
                Err(error) => Err(error.into()),
            };
            match result {
                Ok(()) => {
                    self.source_uses.clear_exit(id);
                    let _ = self.reconcile_cold_dispatch(id, false).await;
                    return;
                }
                Err(error) if tries % 60 == 0 => {
                    tracing::warn!(session = %id, %error, "checkpoint exit proof retry failed");
                }
                Err(_) => {}
            }
        }
    }

    // The marker proof retry needs a non-empty, unchanged claim count; it stops on success, on a
    // lasting store error and when the claim count changes. The owner guard stops a stale write.
    async fn retry_turnless_exit(&self, id: SessionId, marker: WriteCmd, claims: Option<u64>) {
        for tries in 0..600 {
            tokio::select! {
                () = self.deps.shutdown.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
            if claims.is_none() || self.index.claims(id) != claims {
                return;
            }
            match self.write_exit_proof(marker.clone()).await {
                (Ok(()), _) | (Err(_), false) => return,
                (Err(error), true) if tries % 60 == 0 => {
                    tracing::warn!(session = %id, %error, "turnless exit proof retry failed");
                }
                _ => {}
            }
        }
        tracing::warn!(session = %id, "turnless exit proof retry gave up");
    }

    async fn write_dispatch_exit(&self, proof: WriteCmd) -> ServiceResult<()> {
        self.write_exit_proof(proof).await.0
    }

    // The flag is true when a later attempt of the same write can succeed.
    async fn write_exit_proof(&self, proof: WriteCmd) -> (ServiceResult<()>, bool) {
        let Ok(write) = tokio::time::timeout(RECONCILE_LIMIT, self.store().write(proof)).await
        else {
            return (Err(ServiceError::unavailable(PROOF_TIMEOUT)), true);
        };
        let transient = write.as_ref().is_err_and(transient_store_error);
        (write.map(drop).map_err(Into::into), transient)
    }

    pub(super) async fn reconcile_cold_dispatch(
        &self,
        id: SessionId,
        may_exhaust: bool,
    ) -> ServiceResult<()> {
        tokio::time::timeout(
            RECONCILE_LIMIT,
            Box::pin(self.resolve_dispatch(id, may_exhaust)),
        )
        .await
        .unwrap_or_else(|_| Err(blocked("checkpoint settlement not confirmed")))
    }

    async fn resolve_dispatch(&self, id: SessionId, may_exhaust: bool) -> ServiceResult<()> {
        let mut blocked = None;
        for restore in self.source_uses.dispatch_restores(id) {
            if let Err(error) = self.reconcile_dispatch_restore(id, restore).await {
                blocked = Some(error);
            }
        }
        let pending = self
            .store()
            .read(move |conn| forks::pending_dispatches(conn, id))
            .await?;
        for checkpoint in pending {
            if self.source_uses.has_dispatch_restore(id, checkpoint.turn) {
                continue;
            }
            if let Err(error) = self
                .resolve_dispatch_turn(id, checkpoint, may_exhaust)
                .await
            {
                blocked = Some(error);
            }
        }
        self.reconcile_dispatch_blocks(id).await;
        blocked.map_or(Ok(()), Err)
    }

    pub(super) async fn resolve_dispatch_turn(
        &self,
        id: SessionId,
        pending: forks::PendingDispatch,
        may_exhaust: bool,
    ) -> ServiceResult<()> {
        let (row, record, prior, publish_pending) = self
            .store()
            .read(move |conn| {
                let row = sessions::get(conn, id)?;
                let prior = turns::last_visible_end(conn, id)?;
                let publish_pending = match &prior {
                    Some(last) if last.turn != pending.turn => {
                        turns::follows(conn, id, pending.turn, last.turn)?
                    }
                    _ => true,
                };
                Ok((
                    row,
                    turns::get(conn, id, pending.turn)?,
                    prior,
                    publish_pending,
                ))
            })
            .await?;
        let turn = pending.turn;
        let stamp = pending.stamp;
        let native_end = record.as_ref().is_some_and(has_native_end);
        let mut writes = Vec::new();
        if !pending.native_started && !native_end {
            writes.push(WriteCmd::RecordUnconfirmedDispatch(id, turn));
        }
        if !pending.process_exited {
            let closure = pending.native_closed || native_end;
            if may_exhaust
                && !closure
                && !pending.repair_marked
                && !self.source_uses.repair_turn_pending(id, turn)
                && row.as_ref().is_some_and(|row| !row.state.is_live())
            {
                writes.push(WriteCmd::MarkDispatchBlocked(id, turn));
            }
            if !writes.is_empty() {
                self.store()
                    .write(WriteCmd::GuardHistory(
                        vec![stamp],
                        Box::new(WriteCmd::Batch(writes)),
                    ))
                    .await?;
            }
            return Err(blocked(if closure {
                "checkpoint settlement not confirmed"
            } else {
                NO_EXIT_PROOF
            }));
        }
        if row.as_ref().is_some_and(|session| session.state.is_live()) {
            return Err(blocked("checkpoint settlement not confirmed"));
        }
        let mut updated_last = prior.filter(|last| {
            row.as_ref()
                .is_some_and(|row| row.last_turn.as_ref() != Some(last))
        });
        if record.as_ref().is_none_or(|turn| turn.ended_at.is_none())
            && let Some(row) = row.as_ref()
            && (pending.native_started
                || row.last_turn.as_ref().is_some_and(|last| last.turn == turn))
        {
            let has_start_record = record.is_some();
            let had_visible_end = row.last_turn.is_some();
            let known_end = row
                .last_turn
                .as_ref()
                .filter(|last| last.turn == turn)
                .cloned();
            let last = known_end.clone().unwrap_or_else(|| {
                LastTurn::new(
                    turn,
                    fleet_core::Timestamp::now(),
                    &fleet_core::event::TurnOutcome::Interrupted,
                )
            });
            writes.push(WriteCmd::UpsertTurn(fleet_store::TurnRecord {
                native_end: Some(fleet_store::NativeTurnEnd::Local),
                token_usage: None,
                session: id,
                turn,
                started_at: record.map_or(row.last_active_at, |record| record.started_at),
                ended_at: Some(last.ended_at),
                outcome: Some(last.outcome.clone()),
            }));
            if known_end.is_none() {
                writes.push(WriteCmd::UpsertItem {
                    session: id,
                    item: fleet_core::event::Item {
                        created_at: None,
                        source: None,
                        id: fleet_core::ItemId::new(),
                        turn: Some(turn),
                        body: fleet_core::event::ItemBody::TurnEnd(last.outcome.clone()),
                        order: None,
                        native_id: None,
                        parent: None,
                    },
                });
            } else {
                writes.push(WriteCmd::ConfirmHistoryTranscript(id, turn));
            }
            if publish_pending && (has_start_record || !had_visible_end) {
                updated_last = Some(last);
            }
        } else if let Some(record) = record
            && let (Some(ended), Some(outcome)) = (record.ended_at, record.outcome)
            && let Some(row) = row
            && row.last_turn.is_none()
            && updated_last.is_none()
        {
            updated_last = Some(LastTurn::new(turn, ended, &outcome));
        }
        writes.push(WriteCmd::FinishDispatchRecovery(id, turn, updated_last));
        match self
            .store()
            .write(WriteCmd::GuardHistory(
                vec![stamp],
                Box::new(WriteCmd::Batch(writes)),
            ))
            .await
        {
            Ok(_) => {}
            Err(StoreError::GuardRefused) if self.settlement_committed(id, turn).await => {}
            Err(error) => return Err(error.into()),
        }
        self.source_uses.clear_dispatch_block(id, turn);
        Ok(())
    }
}

// A store error that a later attempt of the same write can pass.
pub(super) fn transient_store_error(error: &StoreError) -> bool {
    matches!(
        error,
        StoreError::Sqlite(_) | StoreError::DiskFull(_) | StoreError::CommitFailed(_)
    )
}

// Checked once: up to two tries below the budget (the second may start after it), else one.
pub(super) fn marker_inline_tries(elapsed: Duration) -> u8 {
    if elapsed < MARKER_BUDGET { 2 } else { 1 }
}

fn revision_timeout() -> StoreError {
    StoreError::Refused("reading the checkpoint revision timed out".into())
}

pub(super) fn blocked(reason: &str) -> ServiceError {
    ServiceError::conflict(format!("dispatch blocked: {reason}")).not_sent()
}
