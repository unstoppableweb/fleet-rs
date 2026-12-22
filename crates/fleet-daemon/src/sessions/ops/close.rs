use std::sync::Arc;
use std::time::Duration;

use fleet_core::event::{EventKind, Notice, Severity};
use fleet_core::model::{HarnessKind, SessionState};
use fleet_core::{SessionId, Timestamp};
use fleet_harness::CloseMode;
use fleet_protocol::event::EventBody;
use fleet_store::WriteCmd;

use super::super::actor::{CallError, ClosePolicy, Command, Emitter, ParkGuard};
use super::super::env::{Claim, Env};
use super::super::index::{Generation, Slot};
use super::{MAX_ATTEMPTS, RETRY_PAUSE, check_live_admission, kind_of};
use crate::attachments::DaemonCleanupTicket;
use crate::ctx::Caller;
use crate::error::{ServiceError, ServiceResult};
use crate::reach::Reach;

#[derive(Debug)]
pub(in crate::sessions) struct CloseOutcome {
    pub(in crate::sessions) generation: Option<Generation>,
    pub(in crate::sessions) stop_ticket: Option<DaemonCleanupTicket>,
}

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
    ) -> ServiceResult<CloseOutcome> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
        let mut admitted = None;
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
                    let acp = live.row.lock().harness.kind == HarnessKind::Acp;
                    let in_progress = || {
                        let close = live.acp_close.lock();
                        let close = close.as_ref()?;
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
                    let mut wait_close = if acp { in_progress() } else { None };
                    if wait_close.is_none() {
                        let call = live.call(|reply| Command::Close {
                            mode,
                            policy,
                            reply,
                            ancestor,
                            tree_stop: tree_stop.clone(),
                            guard: expected.and_then(|(_, guard)| guard.cloned()),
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
                            Ok(()) => {
                                let stop_ticket = live.stop_ticket.lock().take();
                                return Ok(CloseOutcome {
                                    generation: expected.map(|(generation, _)| generation.clone()),
                                    stop_ticket,
                                });
                            }
                            Err(CallError::Rejected(e) | CallError::Busy(e)) => return Err(e),
                            Err(CallError::Gone | CallError::Reopen) => wait_close = in_progress(),
                        }
                    }
                    if let Some((closing_mode, mut outcome)) = wait_close {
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
                            let stop_ticket = (mode == CloseMode::Stop)
                                .then(|| live.stop_ticket.lock().take())
                                .flatten();
                            return Ok(CloseOutcome {
                                generation: None,
                                stop_ticket,
                            });
                        }
                    }
                    #[cfg(feature = "test-support")]
                    self.close_pauses.retrying.pause(id).await;
                }
                // A reopen waiting in the delegates' queue for room is
                // abandoned (the stop wins, and the claim is released at
                // once). Otherwise a tree stop waits for a descendant that is
                // still opening (its harness is being started); a plain stop
                // refuses.
                // (Only a stop: a park leaves the start in line and is
                // refused like any park of a session that is starting.)
                Some(Slot::Opening(_)) if mode == CloseMode::Stop => {
                    if self.has_queued_open(id) {
                        if let Some((reach, caller)) = admission {
                            self.check_session_admission(id, reach, caller).await?;
                        }
                        let _ = self.cancel_queued_open(id);
                    } else if !ancestor {
                        return Err(ServiceError::conflict(format!("session {id} is starting")));
                    }
                }
                Some(Slot::Opening(_)) if !ancestor => {
                    return Err(ServiceError::conflict(format!("session {id} is starting")));
                }
                Some(Slot::Opening(_)) => {}
                None => {
                    if let Ok(claim) = self.claim(id) {
                        let usage = if mode == CloseMode::Stop {
                            self.usage_mark(id)
                        } else {
                            None
                        };
                        let stop_ticket = self
                            .close_cold(claim, id, mode, ancestor, tree_stop.as_deref(), admission)
                            .await?;
                        self.supersede_usage_resume(id, usage).await;
                        return Ok(CloseOutcome {
                            generation: None,
                            stop_ticket,
                        });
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
        admission: Option<(&Reach, &Caller)>,
    ) -> ServiceResult<Option<DaemonCleanupTicket>> {
        let mut session = self.load(id).await?;
        if let Some((reach, caller)) = admission {
            let auth = reach.authority(caller).await;
            let ceiling =
                super::super::settings::Autonomy::settled(session.permission_mode).ceiling;
            Reach::check_target_mode(&auth, id, ceiling)?;
        }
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
                tokio::spawn(async move {
                    let _claim = claim;
                    env.retry_cold_acp_close(session, key, record).await
                })
                .await
                .map_err(|_| ServiceError::internal("ACP close recovery task failed"))??;
                return Ok(None);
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
                return Ok((!ancestor).then(|| self.attachments.stop_ticket(id)));
            }
            (CloseMode::Park, SessionState::Parked) => {
                return Ok(None);
            }
            (CloseMode::Stop, SessionState::Stopped) => {
                return Ok((!ancestor).then(|| self.attachments.stop_ticket(id)));
            }
            (CloseMode::Park, state) => {
                return Err(ServiceError::conflict(format!(
                    "session {id} is {}, not live; nothing to park",
                    kind_of(state)
                )));
            }
            (CloseMode::Stop, _) => SessionState::Stopped,
        };
        let previous = std::mem::replace(&mut session.state, target.clone());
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
        let env = Arc::clone(self);
        tokio::spawn(async move {
            let _claim = claim;
            let mut stop_ticket = None;
            emitter
                .state_committed(
                    env.store(),
                    WriteCmd::UpsertSession(session.clone()),
                    Some(previous),
                    &session,
                    None,
                    &env.turn_signal_tap,
                    (None, || {
                        if target == SessionState::Stopped {
                            stop_ticket = Some(env.attachments.stop_ticket(id));
                        }
                    }),
                )
                .await?;
            let parent = session.parent;
            env.bus().publish(EventBody::SessionUpserted(session));
            if let Some(hooks) = env.hooks() {
                hooks.session_ended(super::SessionEnd {
                    session: id,
                    parent,
                    state: target,
                    ancestor,
                    turn_cut: false,
                    owned: None,
                    unused: None,
                    writer_life: None,
                });
            }
            Ok(stop_ticket)
        })
        .await
        .map_err(|_| ServiceError::internal("session close commit task failed"))?
    }
}
