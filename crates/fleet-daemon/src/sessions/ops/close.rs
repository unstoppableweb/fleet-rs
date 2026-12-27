use std::sync::Arc;
use std::time::Duration;

use fleet_core::event::{EventKind, Notice, Severity};
use fleet_core::model::{HarnessKind, SessionState};
use fleet_core::{SessionId, Timestamp};
use fleet_harness::CloseMode;
use fleet_protocol::event::EventBody;
use fleet_store::WriteCmd;

use super::super::actor::{CallError, CloseCmd, ClosePolicy, Command, Emitter, ParkGuard};
use super::super::env::{Claim, Env};
use super::super::index::{Generation, Slot};
use super::{MAX_ATTEMPTS, RETRY_PAUSE, check_live_admission, kind_of};
use crate::ctx::Caller;
use crate::error::{ServiceError, ServiceResult};
use crate::reach::Reach;

impl Env {
    #[expect(clippy::too_many_arguments, reason = "one close path for every caller")]
    pub(in crate::sessions) async fn close_session(
        self: &Arc<Self>,
        id: SessionId,
        mode: CloseMode,
        policy: ClosePolicy,
        ancestor: bool,
        tree_stop: Option<Arc<super::tree::TreeStop>>,
        admission: Option<(&Reach, &Caller)>,
        expected: Option<(&Generation, Option<&ParkGuard>)>,
    ) -> ServiceResult<Option<Generation>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
        let mut admitted = None;
        // Set when this stop goes on: then it ends the reopens that wait.
        let mut stop = None;
        for _ in 0..MAX_ATTEMPTS {
            let slot = self.index.get(id);
            #[cfg(feature = "test-support")]
            self.close_pauses.observed.pause(id).await;
            match slot {
                Some(Slot::Live(live)) => {
                    if expected.is_some_and(|(generation, _)| *generation != live.generation) {
                        return Err(ServiceError::conflict(
                            "the session was replaced; read its current state and try again",
                        ));
                    }
                    if let Some((reach, caller)) = admission
                        && admitted.as_ref() != Some(&live.generation)
                    {
                        check_live_admission(reach, caller, &live).await?;
                        admitted = Some(live.generation.clone());
                    }
                    if mode == CloseMode::Stop {
                        stop.get_or_insert_with(|| self.line_up(id, true));
                    }
                    let acp = live.row.lock().harness.kind == HarnessKind::Acp;
                    let accepted = crate::sessions::STOP_ACCEPTED
                        .try_with(|(_, flag)| Arc::clone(flag))
                        .ok();
                    let in_progress = || {
                        if !acp && policy != ClosePolicy::Stop {
                            return None;
                        }
                        let mut close = live.acp_close.lock();
                        let close = close.as_mut()?;
                        if let Some(flag) = accepted.as_ref().filter(|_| close.tree_stop_admitted) {
                            match &mut close.joined {
                                Some(joined) => joined.push(Arc::clone(flag)),
                                None => flag.store(true, std::sync::atomic::Ordering::Release),
                            }
                        }
                        if close.mode == CloseMode::Stop
                            && close.tree_stop_admitted
                            && let Some(stopping) = &tree_stop
                            && self
                                .index
                                .live(id)
                                .is_some_and(|current| Arc::ptr_eq(&current, &live))
                        {
                            stopping.announce(self);
                        }
                        Some((close.mode, close.result.subscribe()))
                    };
                    let mut wait_close = in_progress();
                    if wait_close.is_none() {
                        let call = live.call(|reply| {
                            Command::Close(Box::new(CloseCmd {
                                mode,
                                policy,
                                reply,
                                ancestor,
                                tree_stop: tree_stop.clone(),
                                accepted: accepted.clone(),
                                guard: expected.and_then(|(_, guard)| guard.cloned()),
                            }))
                        });
                        let closed = if acp {
                            tokio::time::timeout_at(deadline, call).await.map_err(|_| {
                                ServiceError::unavailable(
                                    "ACP close did not settle before the deadline",
                                )
                            })?
                        } else {
                            call.await
                        };
                        match closed {
                            Ok(()) => return Ok(expected.map(|(generation, _)| generation.clone())),
                            Err(CallError::Rejected(e) | CallError::Busy(e)) => return Err(e),
                            Err(CallError::Gone | CallError::Reopen) => wait_close = in_progress(),
                        }
                    }
                    if let Some((closing_mode, mut outcome)) = wait_close {
                        if !acp {
                            drop(live);
                            let lost = || ServiceError::unavailable("Stop result lost");
                            let result = outcome.wait_for(Option::is_some).await;
                            let value = result.map_err(|_| lost())?;
                            return value.clone().ok_or_else(lost)?.map(|()| None);
                        }
                        let result =
                            tokio::time::timeout_at(deadline, outcome.wait_for(Option::is_some))
                                .await
                                .map_err(|_| {
                                    ServiceError::unavailable(
                                        "ACP close did not settle before the deadline",
                                    )
                                })?
                                .ok()
                                .and_then(|result| result.clone())
                                .ok_or_else(|| {
                                    ServiceError::unavailable("ACP close result was not published")
                                })?;
                        result?;
                        if mode == closing_mode || mode == CloseMode::Park {
                            return Ok(None);
                        }
                    }
                    // The actor is gone. A reopen may bring a new one, which gets its
                    // own check; the reopens before this stop stay ended.
                    stop = None;
                    #[cfg(feature = "test-support")]
                    self.close_pauses.retrying.pause(id).await;
                }
                // A reopen waiting for the store or for room is
                // abandoned (the stop wins, and the claim is released at
                // once). Otherwise a tree stop waits for a descendant that is
                // still opening (its harness is being started); a plain stop
                // refuses.
                // (Only a stop: a park leaves the start in line and is
                // refused like any park of a session that is starting.)
                Some(Slot::Opening(_)) => {
                    if mode == CloseMode::Stop {
                        if stop.is_none()
                            && let Some((reach, caller)) = admission
                        {
                            let auth = reach.authority(caller).await;
                            reach.check_reach(&auth, id).await?;
                        }
                        stop = stop.or_else(|| self.cancel_queued_open(id));
                    }
                    if stop.is_none() && !ancestor {
                        return Err(ServiceError::conflict(format!("session {id} is starting")));
                    }
                }
                None => {
                    if let Ok(claim) = self.claim(id) {
                        let usage = if mode == CloseMode::Stop {
                            stop.get_or_insert_with(|| self.line_up(id, true));
                            self.usage_mark(id)
                        } else {
                            None
                        };
                        self.close_cold(claim, id, mode, ancestor, tree_stop.as_deref())
                            .await?;
                        self.supersede_usage_resume(id, usage).await;
                        return Ok(None);
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(RETRY_PAUSE).await;
        }
        Err(ServiceError::unavailable(format!(
            "session {id} is closing; retry"
        )))
    }

    /// `park`/`stop` of a session without an actor: only the row changes.
    async fn close_cold(
        self: &Arc<Self>,
        claim: Claim,
        id: SessionId,
        mode: CloseMode,
        ancestor: bool,
        tree_stop: Option<&super::tree::TreeStop>,
    ) -> ServiceResult<()> {
        let mut session = self.load(id).await?;
        self.require_managed_stdio_exit(id)?;
        if self.model_choice_phase(&session, false)
            != Some(fleet_core::model::ModelChoicePhase::Orphaned)
            && let Some(blocked) = super::choice::blocked(self, &session, false)
        {
            return Err(blocked);
        }
        if let Some(stopping) = tree_stop {
            stopping.announce(self);
        }
        if mode == CloseMode::Stop
            && session.harness.kind == HarnessKind::Acp
            && self
                .driver_for(HarnessKind::Acp)
                .is_ok_and(|driver| driver.uses_acp_journal())
        {
            let journal = super::acp::Journal::new(self, None);
            if let Some((key, record)) =
                tokio::time::timeout(Duration::from_secs(5), journal.close_retry_candidate(id))
                    .await
                    .map_err(|_| {
                        ServiceError::unavailable("ACP close recovery check timed out")
                    })??
            {
                let env = Arc::clone(self);
                return tokio::spawn(async move {
                    let _claim = claim;
                    let closed = env.retry_cold_acp_close(session, key, record).await;
                    // Also a close that fails can store the end of the session.
                    let row = env.load(id).await;
                    let told = row.map(|row| env.cold_closed(row, ancestor));
                    closed.and(told)
                })
                .await
                .map_err(|_| ServiceError::internal("ACP close recovery task failed"))?;
            }
        }
        if mode == CloseMode::Stop {
            self.jobs.stop(id).await;
        }
        if mode == CloseMode::Stop && session.interrupted.take().is_some() {
            self.store()
                .write(WriteCmd::UpsertSession(session.clone()))
                .await?;
            self.bus()
                .publish(EventBody::SessionUpserted(session.clone()));
        }
        let target = match (mode, &session.state) {
            // Already terminal: nothing to do. (A `Failed` session keeps its
            // reason; stopping it must not turn it into a plain `Stopped`.)
            (CloseMode::Stop, SessionState::Failed { .. }) => {
                self.store()
                    .write(WriteCmd::SetDispatchFailure(id, None))
                    .await?;
                return Ok(());
            }
            (CloseMode::Park, SessionState::Parked) | (CloseMode::Stop, SessionState::Stopped) => {
                return Ok(());
            }
            (CloseMode::Park, state) => {
                return Err(ServiceError::conflict(format!(
                    "session {id} is {}, not live; nothing to park",
                    kind_of(state)
                )));
            }
            (CloseMode::Stop, _) => SessionState::Stopped,
        };
        let previous = std::mem::replace(&mut session.state, target);
        let _history = self.source_uses.invalidate(id).await;
        session.last_active_at = Timestamp::now();
        let mut emitter = Emitter::restored(self.store(), self.bus().clone(), &session).await?;
        if ancestor {
            // Before the stop, like a live descendant's notice.
            emitter.emit(EventKind::Notice {
                notice: Notice {
                    severity: Severity::Info,
                    code: "ancestor_stopped".into(),
                    message: "an ancestor session was stopped".into(),
                    limit: None,
                    compaction: None,
                },
            });
        }
        emitter
            .state(
                self.store(),
                WriteCmd::UpsertSession(session.clone()),
                Some(previous),
                &session,
                None,
                &self.turn_signal_tap,
            )
            .await?;
        self.cold_closed(session, ancestor);
        Ok(())
    }

    /// Tells the clients and the broker what the close of a session without an actor stored.
    fn cold_closed(&self, row: fleet_core::model::Session, ancestor: bool) {
        let (session, parent, state) = (row.id, row.parent, row.state.clone());
        self.bus().publish(EventBody::SessionUpserted(row));
        if let Some(hooks) = self.hooks() {
            hooks.session_ended(super::SessionEnd {
                session,
                parent,
                state,
                ancestor,
                turn_cut: false,
                continued: false,
                owned: None,
                unused: None,
                writer_life: None,
            });
        }
    }
}
