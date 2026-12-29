//! Crash recovery: sessions the previous daemon left in a live state.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fleet_core::event::{Item, ItemBody, TurnOutcome};
use fleet_core::model::{Interruption, InterruptionCause, LastTurn, Session, SessionState};
use fleet_core::{ItemId, RequestId, SessionId, Timestamp, TurnId};
use fleet_protocol::event::EventBody;
use fleet_store::dispatch_repair::{CheckpointStamp, restart_proof_targets};
use fleet_store::{Cursor, SessionStateTag, TurnRecord, WriteCmd, forks, sessions, turns};
use futures::{StreamExt as _, stream};

use super::actor::{Emitter, merge_interruption};
use super::env::Env;
use crate::error::{ServiceError, ServiceResult};

/// Rows recovered per transaction.
const BATCH: u32 = 200;
const RESTART_READ_TIMEOUT: Duration = Duration::from_secs(5);
const RESTART_READ_RETRY: Duration = Duration::from_millis(100);

/// A session found live on disk, with its open turn (if it had one).
type Orphan = (
    Session,
    Option<(TurnId, Option<TurnRecord>)>,
    Option<TurnId>,
);

#[derive(Clone)]
pub(super) struct RestartDispatches {
    session: SessionId,
    targets: Vec<(CheckpointStamp, RequestId)>,
}

async fn retry_startup_proof<T, F: Future<Output = ServiceResult<T>>>(
    mut attempt: impl FnMut() -> F,
) -> ServiceResult<T> {
    let mut remaining = 3;
    loop {
        let result = tokio::time::timeout(RESTART_READ_TIMEOUT, attempt())
            .await
            .unwrap_or_else(|_| Err(ServiceError::unavailable("startup exit proof timed out")));
        remaining -= 1;
        if result.is_ok() || remaining == 0 {
            return result;
        }
        tokio::time::sleep(RESTART_READ_RETRY).await;
    }
}

impl Env {
    /// Loads the session count and recovers orphaned sessions: open turns end
    /// as `Failed{retryable}`, and each session becomes `Parked` when it can be
    /// resumed (driver registered, `resume` capability, native id known) or
    /// `Failed` otherwise. No actors are started.
    pub(super) async fn recover(
        self: &Arc<Self>,
        previous_children_gone: Option<bool>,
    ) -> ServiceResult<usize> {
        let total = self
            .store()
            .read(|conn| {
                Ok(conn.query_row("SELECT COUNT(*) FROM sessions", [], |row| {
                    row.get::<_, i64>(0)
                })?)
            })
            .await?;
        self.recover_fork_reservations(previous_children_gone == Some(true))
            .await?;
        self.note_earlier_acp().await?;
        if previous_children_gone == Some(true)
            && let Err(error) = self.settle_earlier_acp().await
        {
            tracing::warn!(%error, "ACP attempts of the earlier run are not settled yet");
        }
        self.recover_compaction_markers().await?;
        self.counters
            .total
            .store(u64::try_from(total).unwrap_or(0), Ordering::Relaxed);

        let filter = fleet_store::SessionFilter {
            states: vec![
                SessionStateTag::Starting,
                SessionStateTag::Idle,
                SessionStateTag::Running,
                SessionStateTag::AwaitingApproval,
            ],
            // A closed tab can still have been live when the daemon died.
            include_hidden: true,
            ..fleet_store::SessionFilter::default()
        };
        let mut after: Option<String> = None;
        let mut recovered = 0;
        loop {
            let spage = fleet_store::Page {
                after: after.as_deref().map(Cursor::from_token),
                limit: BATCH,
            };
            let f = filter.clone();
            let (orphans, next): (Vec<Orphan>, _) = self
                .store()
                .read(move |conn| {
                    let paged = sessions::list(conn, &f, &spage)?;
                    let mut out = Vec::with_capacity(paged.rows.len());
                    for mut session in paged.rows {
                        if session.last_turn.is_none() {
                            session.last_turn = turns::last_visible_end(conn, session.id)?;
                        }
                        let open = match session.state {
                            SessionState::Running { turn }
                            | SessionState::AwaitingApproval { turn } => {
                                Some((turn, turns::get(conn, session.id, turn)?))
                            }
                            _ => None,
                        };
                        let restart = sessions::restart_turn(conn, session.id)?;
                        out.push((session, open, restart));
                    }
                    Ok((out, paged.next))
                })
                .await?;
            if !orphans.is_empty() {
                recovered += orphans.len();
                let mut generic = Vec::with_capacity(orphans.len());
                for orphan in orphans {
                    let row = &orphan.0;
                    if row.harness.kind == fleet_core::model::HarnessKind::Acp
                        && row.state == SessionState::Starting
                        && Box::pin(super::open::recover_abandoned_start(self, row.id, true))
                            .await?
                    {
                        continue;
                    }
                    generic.push(orphan);
                }
                if !generic.is_empty() {
                    self.recover_batch(generic).await?;
                }
            }
            match next {
                Some(cursor) => after = Some(cursor.as_str().to_owned()),
                None => break,
            }
        }
        self.recover_dispatch_checkpoints(previous_children_gone)
            .await?;
        self.recover_dispatch_repair_fences().await?;
        Ok(recovered)
    }

    async fn recover_dispatch_repair_fences(self: &Arc<Self>) -> ServiceResult<()> {
        let mut after = None;
        loop {
            let rows = self
                .store()
                .read(move |conn| fleet_store::dispatch_repair::fences_after(conn, after, BATCH))
                .await?;
            let Some(&last) = rows.last() else {
                return Ok(());
            };
            after = Some(last);
            stream::iter(rows)
                .for_each_concurrent(8, |session| async move {
                    if let Ok(_claim) = self.claim(session)
                        && let Ok(Ok(hold)) = tokio::time::timeout(
                            std::time::Duration::from_secs(5),
                            self.source_uses.repair(session),
                        )
                        .await
                        && let Ok(source) = self.get_session(session).await
                    {
                        self.reconcile_repair_history(&source, &hold, None).await;
                    }
                })
                .await;
        }
    }

    async fn recover_dispatch_checkpoints(&self, exit_proven: Option<bool>) -> ServiceResult<()> {
        self.store()
            .write(WriteCmd::ResetDispatchAssessment(exit_proven.is_some()))
            .await?;
        let mut after = None;
        loop {
            let ids = self
                .store()
                .read(move |conn| forks::dispatches_after(conn, after, BATCH))
                .await?;
            if ids.is_empty() {
                return Ok(());
            }
            after = ids.last().copied();
            for id in ids {
                if let Some(proven) = exit_proven {
                    let targets = retry_startup_proof(|| self.startup_target_read(id)).await?;
                    let targets: Vec<_> = targets
                        .into_iter()
                        .map(|stamp| (stamp, RequestId::new()))
                        .collect();
                    if proven {
                        retry_startup_proof(|| async {
                            self.store()
                                .write(WriteCmd::Batch(
                                    targets
                                        .iter()
                                        .map(|&(stamp, generation)| {
                                            WriteCmd::ConfirmRestartHistoryExit(stamp, generation)
                                        })
                                        .collect(),
                                ))
                                .await?;
                            Ok(())
                        })
                        .await?;
                    } else if !targets.is_empty() {
                        self.restart_dispatches.lock().push(RestartDispatches {
                            session: id,
                            targets,
                        });
                    }
                }
                if let Err(error) = self
                    .reconcile_cold_dispatch(id, exit_proven != Some(false))
                    .await
                {
                    tracing::debug!(session = %id, %error, "dispatch checkpoint remains pending");
                }
            }
        }
    }

    async fn startup_target_read(&self, id: SessionId) -> ServiceResult<Vec<CheckpointStamp>> {
        #[cfg(test)]
        if self.fail_restart_target_read.take(id) {
            return Err(ServiceError::unavailable("startup checkpoint read failed"));
        }
        Ok(self
            .store()
            .read(move |conn| restart_proof_targets(conn, id))
            .await?)
    }

    pub(super) async fn reconcile_restart_dispatches(&self) -> ServiceResult<()> {
        let captured_sessions = self.restart_dispatches.lock().clone();
        let mut pending = None;
        let mut settled = HashSet::new();
        let limit = std::time::Duration::from_secs(5);
        let timed_out =
            || crate::error::ServiceError::unavailable("restart checkpoint recovery timed out");
        for captured in captured_sessions.into_iter().rev() {
            let id = captured.session;
            let _hold = match tokio::time::timeout(limit, self.source_uses.repair(id))
                .await
                .map_err(|_| timed_out())
                .and_then(|result| result)
            {
                Ok(hold) => hold,
                Err(error) => {
                    pending = Some(error);
                    continue;
                }
            };
            for (stamp, generation) in captured.targets {
                let result = tokio::time::timeout(limit, async {
                    self.store()
                        .write(WriteCmd::ConfirmRestartHistoryExit(stamp, generation))
                        .await?;
                    if let Some(turn) = stamp.turn()
                        && let Some(checkpoint) = self
                            .store()
                            .read(move |conn| forks::pending_dispatch_for(conn, id, turn))
                            .await?
                        && checkpoint.stamp == stamp.after_restart_proof(generation)
                    {
                        self.resolve_dispatch_turn(id, checkpoint, false).await?;
                    }
                    Ok::<_, crate::error::ServiceError>(())
                })
                .await
                .map_err(|_| timed_out())
                .and_then(|result| result);
                match result {
                    Ok(()) => {
                        settled.insert((stamp, generation));
                    }
                    Err(error) => {
                        tracing::debug!(session = %id, turn = ?stamp.turn(), %error, "restart checkpoint recovery will retry");
                        pending = Some(error);
                    }
                }
            }
        }
        self.restart_dispatches.lock().retain_mut(|entry| {
            entry.targets.retain(|target| !settled.contains(target));
            !entry.targets.is_empty()
        });
        pending.map_or(Ok(()), Err)
    }

    async fn recover_batch(&self, orphans: Vec<Orphan>) -> ServiceResult<()> {
        let now = Timestamp::now();
        let mut cmds = Vec::with_capacity(orphans.len() * 2);
        let mut recovered = Vec::with_capacity(orphans.len());
        let mut fork_recovery = Vec::new();
        for (mut session, open, restart) in orphans {
            if session.native.id.is_some()
                && let Some(driver) = self.drivers.get(session.harness.kind)
                && super::fork::requires_checkpoint(
                    session.harness.kind,
                    &driver.capabilities(session.harness.agent.as_deref()),
                )
            {
                fork_recovery.push(session.id);
            }
            let continued = restart.is_some_and(|id| match &session.state {
                SessionState::Running { turn } | SessionState::AwaitingApproval { turn } => {
                    *turn == id
                }
                SessionState::Idle | SessionState::Starting => true,
                _ => false,
            });
            let mid_turn = continued
                || open.as_ref().is_some_and(|(_, record)| {
                    record
                        .as_ref()
                        .is_none_or(|record| record.ended_at.is_none())
                })
                || matches!(
                    &session.state,
                    SessionState::Running { .. } | SessionState::AwaitingApproval { .. }
                );
            let interrupted_turn = match session.state {
                SessionState::Running { turn } | SessionState::AwaitingApproval { turn } => {
                    Some(turn)
                }
                _ => open
                    .as_ref()
                    .filter(|(_, record)| record.as_ref().is_none_or(|r| r.ended_at.is_none()))
                    .map(|(turn, _)| *turn),
            };
            if let Some((turn, record)) = open {
                let record = record.unwrap_or(TurnRecord {
                    native_end: None,
                    token_usage: None,
                    session: session.id,
                    turn,
                    started_at: session.last_active_at,
                    ended_at: None,
                    outcome: None,
                });
                if record.ended_at.is_none()
                    && let Some(last) = session.last_turn.as_ref().filter(|last| last.turn == turn)
                {
                    cmds.push(WriteCmd::UpsertTurn(TurnRecord {
                        native_end: Some(fleet_store::NativeTurnEnd::Local),
                        ended_at: Some(last.ended_at),
                        outcome: Some(last.outcome.clone()),
                        ..record
                    }));
                    cmds.push(WriteCmd::ConfirmHistoryTranscript(session.id, turn));
                } else if record.ended_at.is_none() {
                    let outcome = TurnOutcome::Failed {
                        message: "daemon restarted".to_owned(),
                        retryable: true,
                    };
                    session.last_turn = Some(LastTurn::new(turn, now, &outcome));
                    cmds.push(WriteCmd::UpsertItem {
                        session: session.id,
                        item: Item {
                            id: ItemId::new(),
                            turn: Some(turn),
                            body: ItemBody::TurnEnd(outcome.clone()),
                            native_id: None,
                            parent: None,
                            order: None,
                            created_at: None,
                            source: None,
                            hosted_message_id: None,
                        },
                    });
                    cmds.push(WriteCmd::UpsertTurn(TurnRecord {
                        native_end: Some(fleet_store::NativeTurnEnd::Local),
                        ended_at: Some(now),
                        outcome: Some(outcome),
                        ..record
                    }));
                } else if let (Some(ended), Some(outcome)) = (record.ended_at, &record.outcome)
                    && session.last_turn.as_ref().is_none_or(|l| l.turn != turn)
                {
                    // The turn's end reached the store but the row's state
                    // change did not (the two are separate writes, and a crash
                    // can fall between them): the row still shows an older
                    // outcome, or none. The turn's own record is the truth.
                    session.last_turn = Some(LastTurn::new(turn, ended, outcome));
                }
            }
            let resumable = session.native.id.is_some()
                && (self
                    .drivers
                    .get(session.harness.kind)
                    .is_some_and(|d| d.capabilities(session.harness.agent.as_deref()).resume)
                    || self.check_recovery_harness(&session, None).is_err());
            let interruption_owner = (resumable && mid_turn).then_some(interrupted_turn);
            if resumable {
                session.interrupted = Some(Box::new(merge_interruption(
                    session.interrupted.take(),
                    Interruption {
                        at: now,
                        cause: InterruptionCause::Crash,
                        mid_turn,
                        cancelled_approvals: 0,
                        continued,
                        resume_error: None,
                        limit: None,
                    },
                )));
            }
            let previous = session.state.clone();
            // An interrupted handoff apply (`applying`) goes back to step 3
            // of the apply table whatever the old harness: parked, so the
            // next turn finishes the apply, rolls back or takes the way back.
            let applying = session
                .handoff
                .as_ref()
                .is_some_and(|h| h.applying.is_some());
            // After the commit (`due` set) on a harness that cannot resume:
            // still parked with its debt, opened fresh by the next turn,
            // which carries the full history (Rule B of the apply table).
            let owed = session.handoff.as_ref().is_some_and(|h| h.due.is_some());
            if owed && !resumable {
                session.native = fleet_core::model::NativeRef::default();
                let harness = session.harness.clone();
                if let Some(state) = session.handoff.as_mut() {
                    state.earlier.retain(|e| e.harness != harness);
                    state.due_sent = None;
                }
            }
            session.state = if resumable || applying || owed {
                SessionState::Parked
            } else {
                SessionState::Failed {
                    reason: "daemon restarted".to_owned(),
                }
            };
            if restart.is_some() {
                cmds.push(WriteCmd::SetRestartTurn {
                    session: session.id,
                    turn: None,
                });
            }
            session.last_active_at = now;
            // The restart dropped every pending question with the actor that
            // held it: none is open now (a resume asks again).
            session.open_questions = 0;
            cmds.push(WriteCmd::UpsertSession(session.clone()));
            if let Some(turn) = interruption_owner {
                cmds.push(WriteCmd::BindDispatchInterruption(session.id, turn));
            }
            let mut emitter = Emitter::restored(self.store(), self.bus().clone(), &session).await?;
            // Recovery may also append the turn-end row above. Reserve its
            // position even if the wall clock moved behind the previous actor.
            emitter.reserve_item();
            let item = emitter.state_item(Some(previous), &session);
            cmds.push(WriteCmd::UpsertItem {
                session: session.id,
                item: item.clone(),
            });
            cmds.push(WriteCmd::SetSessionEventSeq {
                session: session.id,
                seq: emitter.seq() + 2,
            });
            recovered.push((session, emitter, item));
        }
        self.store().write(WriteCmd::Batch(cmds)).await?;
        if !fork_recovery.is_empty() {
            let markers = fork_recovery
                .iter()
                .map(|id| WriteCmd::BeginHistory(*id, None))
                .collect();
            if !matches!(
                tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    self.store().write(WriteCmd::Batch(markers))
                )
                .await,
                Ok(Ok(_))
            ) {
                for id in fork_recovery {
                    self.source_uses.unresolved(
                        id,
                        None,
                        fleet_store::HistoryWriteFailure::Transcript,
                        None,
                    );
                }
            }
        }
        for (session, mut emitter, item) in recovered {
            emitter.publish_state(item, &session);
            self.bus().publish(EventBody::SessionUpserted(session));
        }
        Ok(())
    }
}
