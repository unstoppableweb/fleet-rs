//! `resume_session`: bringing a `stopped` session back.
//!
//! `stopped` ends the harness, not the conversation: the row keeps the native
//! id (Claude conversation id, Codex thread id), and a harness that can
//! resume can pick the conversation up again. Resuming the *named* session
//! reopens its row and starts its harness on the native conversation, so it
//! ends `idle` and ready, without sending a turn. With `scope: tree` the
//! stopped descendants are only reopened as `parked`: starting many agent
//! processes at once is exactly what the daemon's admission exists to avoid,
//! and a parked delegate resumes on its first message like any other.
//!
//! The same rule backs a message to a stopped session (see
//! [`Env::send_turn`]): a person's message reopens it and runs as the turn.
//!
//! It works for any stopped row that qualifies *now* (registered driver with
//! the `resume` capability, a native id), whatever stopped it: the user's own
//! Stop, a tree stop, a shutdown of an older build that stopped the sessions
//! it could have parked. Rows from older builds carry no stop reason and need
//! none.
//!
//! Whatever the session's delegates could not tell it while it was stopped is
//! held *before* the call returns (the hook is awaited), and waits for the
//! session's next turn from a person; it is not delivered as a turn of its
//! own. That is what keeps a message sent right after the resume from racing
//! a notice-only turn.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use fleet_core::SessionId;
use fleet_core::Timestamp;
use fleet_core::model::{HarnessKind, Interruption, InterruptionCause, Session, SessionState};
use fleet_protocol::event::EventBody;
use fleet_protocol::request::StopScope;
use fleet_protocol::response::{
    ModelChoiceState, ResumeOutcome, ResumeReaffirmation, ResumeRefusal,
};
use fleet_store::{SessionStateTag, WriteCmd};
use futures::stream::{self, StreamExt as _};

use super::actor::Emitter;
use super::admission::Wait;
use super::env::{Claim, Env};
use super::index::{Live, Phase, Slot};
use super::interrupted::{InterruptionKey, interruption_clear_authority_guard};
use super::open::OpenRequest;
use super::tabs::{InterruptionEdit, RowPatch, hidden_conflict};
use super::tree::TREE_CONCURRENCY;
use super::{Reopen, ReopenId, SharedHooks};
use crate::ctx::{Caller, OpenOrigin, RequestCtx};
use crate::error::{EarlierTurn, ServiceError, ServiceResult, UnsentCause};
use crate::reach::{CallerAuthority, Reach as CallerReach, SendGuard};
use crate::scheduled::UsageMark;

/// Pause between attempts when the session is being opened or closed.
const RETRY_PAUSE: Duration = Duration::from_millis(20);
/// Attempts before giving up on a session that stays busy (~1 s).
const MAX_ATTEMPTS: u32 = 50;
const ACP_REOPEN_GATE: Duration = Duration::from_secs(40);

/// What to do when an earlier turn of the session is not settled.
pub(crate) fn earlier_turn_message(turn: EarlierTurn) -> String {
    const RETRY: &str =
        "Fleet couldn't finish the previous turn. Try resuming this session again shortly.";
    let unknown = match turn {
        EarlierTurn::Delivery => {
            "Fleet can't tell whether the last message in this session was delivered. \
             Check the transcript before sending it again."
        }
        EarlierTurn::End => {
            "Fleet can't confirm that the previous turn in this session ended. \
             Check the transcript first."
        }
        EarlierTurn::NotSubmitted => {
            return format!("{RETRY} If that fails, it works after the person restarts Fleet.");
        }
        EarlierTurn::Settling => return RETRY.into(),
    };
    format!("{unknown} To continue, stop this session, then resume it.")
}

#[cfg(feature = "test-support")]
pub(super) static REOPEN_PREPARED_PAUSE: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);

type ResumeAuthority<'a> = (&'a Arc<CallerReach>, &'a CallerAuthority, &'a Caller);

/// The caller of an answer: compared where the session takes the answer, and
/// where an answer opens the session.
pub(super) type AnswerGuard<'a> = (SendGuard, ResumeAuthority<'a>);

/// How far reopening one session goes.
#[derive(Clone, Copy)]
enum Reach<'a> {
    /// Only the row: a stopped session becomes `parked`; no process starts.
    Row { origin: OpenOrigin },
    /// The harness too: the session ends `idle`.
    Open(OpenRequest<'a>),
}

/// What reopening one session did.
pub(super) struct Reopened {
    pub(super) session: Session,
    /// The session was brought back: it was `stopped` and is `parked` or
    /// `idle` now, or it was `parked` and has been started.
    changed: bool,
    pub(super) live: bool,
}

impl Reopened {
    fn live(live: &Live, changed: bool) -> Self {
        // Never the target of a handoff that is not committed yet.
        let row = live.shown_row();
        Self {
            live: true,
            session: row,
            changed,
        }
    }
}

fn model_choice_state(env: &Env, row: &Session, live: bool) -> Option<ModelChoiceState> {
    use fleet_core::model::ModelChoicePhase;
    Some(match env.model_choice_phase(row, live) {
        Some(ModelChoicePhase::Restoring) => ModelChoiceState::Restoring,
        Some(ModelChoicePhase::Orphaned) => ModelChoiceState::Orphaned,
        Some(ModelChoicePhase::Consuming) => ModelChoiceState::Consuming,
        Some(ModelChoicePhase::TimedOut) => ModelChoiceState::TimedOut,
        Some(ModelChoicePhase::PendingConfirmation) => ModelChoiceState::PendingConfirmation,
        None if row.model_hold.as_ref().is_some_and(|hold| hold.chosen) => ModelChoiceState::Parked,
        None if row.model_hold.is_some() => ModelChoiceState::ChoiceRequired,
        None if row.model_choice.is_some() => ModelChoiceState::Confirmed,
        None => return None,
    })
}

impl Env {
    /// Brings `id` back; with `StopScope::Tree` also reopens its stopped
    /// descendants as `parked` (one that cannot be is reported, not failed).
    /// The named session itself is refused with a reason when it cannot
    /// resume.
    pub(super) async fn resume_session(
        self: &Arc<Self>,
        id: SessionId,
        scope: StopScope,
        request: OpenRequest<'_>,
        authority: Option<ResumeAuthority<'_>>,
    ) -> ServiceResult<ResumeOutcome> {
        self.check_open()?;
        // Snapshot the exact stopped descendants before any row edits or
        // reopen. Tree-scope authorization and execution share this list.
        let mut failed = Vec::new();
        let stopped: Vec<SessionId> = if scope == StopScope::Tree {
            let nodes = self.subtree(id).await?;
            let state = SessionStateTag::Failed;
            failed.extend(nodes.iter().filter(|n| n.state == state).map(|n| n.id));
            nodes
                .into_iter()
                .filter(|node| node.state == SessionStateTag::Stopped)
                .map(|node| node.id)
                .collect()
        } else {
            Vec::new()
        };
        if let Some((reach, initial, _)) = authority {
            for target in std::iter::once(id).chain(stopped.iter().copied()) {
                self.check_resume_authority(reach, initial, target).await?;
            }
        }
        let interruption = self.get_session(id).await?.interrupted;
        let usage_mark = self.usage_mark(id);
        let guard = self.reopen_authority_guard(id, authority);
        let (mut first, model_choice_only) = match self
            .reopen(id, Reach::Open(request), None, false, guard.as_ref())
            .await
            .and_then(|first| {
                let model_choice_only = interruption.is_some()
                    && !first.live
                    && first.session.model_choice_attempt().is_some()
                    && self.is_antigravity_recovery_target(&first.session);
                if interruption.is_some() && !model_choice_only {
                    self.check_recovery_harness(&first.session, Some(first.live))?;
                }
                Ok((first, model_choice_only))
            }) {
            Ok(first) => first,
            Err(mut error) => {
                if !matches!(
                    error.unsent_cause,
                    Some(UnsentCause::AntigravityLaunchDisabled | UnsentCause::WaitExpiryCheck)
                ) && let Some(record) = &interruption
                {
                    self.edit_row(
                        id,
                        &RowPatch {
                            interruption: Some(InterruptionEdit::ResumeError {
                                at: record.at,
                                error: error.clone().for_resume().message,
                            }),
                            ..RowPatch::default()
                        },
                    )
                    .await?;
                }
                if let Some(message) = error.resume_reply.take() {
                    let code = if error.code == fleet_protocol::ErrorCode::Unauthorized {
                        "sign_in"
                    } else if *message == crate::error::SESSION_GONE {
                        "missing"
                    } else if *message == crate::error::OPEN_UNKNOWN {
                        "unknown"
                    } else {
                        error
                            .message
                            .rsplit_once(" (code ")
                            .and_then(|(_, tail)| tail.strip_suffix(')')?.parse::<i32>().ok())
                            .map_or("other", |code| match code {
                                -32700 | -32602 => "unreadable",
                                _ => "refused",
                            })
                    };
                    tracing::warn!(session = %id, %code, "ACP Resume failed");
                    error.message = (*message).into();
                }
                return Err(error);
            }
        };
        if !model_choice_only {
            if let Some(record) = &interruption {
                first.session = self
                    .clear_resumed_interruption(id, record, usage_mark, authority)
                    .await?;
            } else {
                self.supersede_usage_resume(id, usage_mark).await;
            }
        }
        let choice_state = model_choice_state(self, &first.session, first.live);
        let model_choice_candidate = if choice_state == Some(ModelChoiceState::Orphaned) {
            first
                .session
                .model_choice_attempt()
                .map(|attempt| attempt.intent.clone())
        } else {
            None
        };
        let mut outcome = ResumeOutcome {
            model_confirmation_pending: choice_state == Some(ModelChoiceState::PendingConfirmation),
            model_choice_state: choice_state,
            model_choice_candidate,
            session: first.session,
            resumed: Vec::new(),
            model_held: Vec::new(),
            model_reaffirm: Vec::new(),
            refused: Vec::new(),
        };
        if first.changed {
            outcome.resumed.push(id);
        }
        if scope == StopScope::Tree {
            let results: Vec<(SessionId, Option<Timestamp>, ServiceResult<Reopened>)> =
                stream::iter(stopped)
                    .map(|id| {
                        let env = Arc::clone(self);
                        async move {
                            match env.get_session(id).await {
                                Ok(row) => {
                                    let at = row.interrupted.as_ref().map(|record| record.at);
                                    let usage_mark = env.usage_mark(id);
                                    let result = async {
                                        let guard = env.reopen_authority_guard(id, authority);
                                        let reopened = env
                                            .reopen(
                                                id,
                                                Reach::Row {
                                                    origin: request.origin,
                                                },
                                                None,
                                                false,
                                                guard.as_ref(),
                                            )
                                            .await?;
                                        if let Some(record) = row.interrupted.as_deref() {
                                            if !reopened.live
                                                && env.is_antigravity_recovery_target(
                                                    &reopened.session,
                                                )
                                            {
                                                return Ok(reopened);
                                            }
                                            env.check_recovery_harness(
                                                &reopened.session,
                                                Some(reopened.live),
                                            )?;
                                            env.clear_resumed_interruption(
                                                id, record, usage_mark, authority,
                                            )
                                            .await?;
                                        } else {
                                            env.supersede_usage_resume(id, usage_mark).await;
                                        }
                                        Ok(reopened)
                                    }
                                    .await;
                                    (id, at, result)
                                }
                                Err(error) => (id, None, Err(error)),
                            }
                        }
                    })
                    .buffered(TREE_CONCURRENCY)
                    .collect()
                    .await;
            for (session, at, result) in results {
                match result {
                    Ok(reopened) => {
                        if reopened.changed {
                            outcome.resumed.push(session);
                            match model_choice_state(self, &reopened.session, reopened.live) {
                                Some(ModelChoiceState::ChoiceRequired) => {
                                    outcome.model_held.push(session);
                                }
                                Some(ModelChoiceState::Orphaned) => {
                                    if let Some(attempt) = reopened.session.model_choice_attempt() {
                                        outcome.model_reaffirm.push(ResumeReaffirmation {
                                            session,
                                            candidate: attempt.intent.clone(),
                                        });
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    Err(e) => {
                        if e.unsent_cause != Some(UnsentCause::WaitExpiryCheck)
                            && let Some(at) = at
                        {
                            let _ = self
                                .edit_row(
                                    session,
                                    &RowPatch {
                                        interruption: Some(InterruptionEdit::ResumeError {
                                            at,
                                            error: e.message.clone(),
                                        }),
                                        ..RowPatch::default()
                                    },
                                )
                                .await;
                        }
                        outcome.refused.push(ResumeRefusal {
                            session,
                            reason: e.message,
                        });
                    }
                }
            }
            // Named only: the person opens each of them by itself.
            for session in failed {
                let reason = match self.get_session(session).await.map(|row| row.state) {
                    Ok(SessionState::Failed { reason }) => {
                        format!("session {session} failed ({reason}); only a person can resume it")
                    }
                    Ok(_) => continue,
                    Err(error) => error.message,
                };
                outcome.refused.push(ResumeRefusal { session, reason });
            }
        }
        if !outcome.resumed.is_empty() {
            tracing::info!(
                session = %id,
                resumed = outcome.resumed.len(),
                refused = outcome.refused.len(),
                "reopened stopped sessions"
            );
        }
        Ok(outcome)
    }

    async fn check_resume_authority(
        &self,
        reach: &CallerReach,
        authority: &CallerAuthority,
        id: SessionId,
    ) -> ServiceResult<()> {
        CallerReach::check_mode(
            authority,
            self.get_session(id).await?.permission_mode,
            &format!("resume session {id}"),
        )?;
        reach.check_reach(authority, id).await
    }

    fn reopen_authority_guard(
        self: &Arc<Self>,
        id: SessionId,
        authority: Option<ResumeAuthority<'_>>,
    ) -> Option<SendGuard> {
        let (reach, initial, caller) = authority?;
        let env = Arc::clone(self);
        let reach = Arc::clone(reach);
        let initial = Arc::new(initial.clone());
        let caller = caller.clone();
        Some(Arc::new(move || {
            let env = Arc::clone(&env);
            let reach = Arc::clone(&reach);
            let initial = Arc::clone(&initial);
            let caller = caller.clone();
            Box::pin(async move {
                let current = reach.authority(&caller).await;
                env.check_resume_authority(&reach, &initial, id).await?;
                env.check_resume_authority(&reach, &current, id).await
            })
        }))
    }

    async fn clear_resumed_interruption(
        self: &Arc<Self>,
        id: SessionId,
        record: &Interruption,
        before: Option<UsageMark>,
        authority: Option<ResumeAuthority<'_>>,
    ) -> ServiceResult<Session> {
        let Some((reach, initial, caller)) = authority else {
            return self
                .clear_interruption_at_before(id, record.at, before)
                .await;
        };
        let guard = interruption_clear_authority_guard(
            Arc::clone(self),
            Arc::clone(reach),
            initial.clone(),
            caller.clone(),
            InterruptionKey {
                id,
                at: record.at,
                cause: record.cause,
            },
            "resume",
        );
        self.clear_interruption_at_before_guarded(id, record.at, before, guard)
            .await
    }

    /// Reopens only this interrupted row; no tree traversal and no clearing.
    /// Refused with `Conflict` unless the row still carries the record taken
    /// `at`, checked under the row's claim: a stop or dismiss that got there
    /// first wins, and the harness is never started for it.
    pub(super) async fn reopen_interrupted(
        self: &Arc<Self>,
        id: SessionId,
        at: Timestamp,
        row_only: bool,
        (ctx, origin): (&RequestCtx, OpenOrigin),
        guard: Option<&SendGuard>,
    ) -> ServiceResult<Reopened> {
        self.check_open()?;
        let wait = &super::create::wait_of(ctx);
        let reach = if row_only {
            Reach::Row { origin }
        } else {
            Reach::Open(OpenRequest::new(wait, &ctx.cancel, origin))
        };
        let reopened = self.reopen(id, reach, Some(at), false, guard).await?;
        // An open that finished during shutdown was immediately closed;
        // its new interruption must survive this in-flight recovery call.
        self.check_open()?;
        Ok(reopened)
    }

    /// Opens session `id` for the approved plan it keeps a record of
    ///: a parked row is started, and a live one is left as it
    /// is. Refused with `Conflict` when the row is stopped, checked under
    /// the row's claim: a person's stop after the answer wins over the
    /// answer's open, and the harness is never started for it.
    pub(super) async fn open_parked(
        self: &Arc<Self>,
        id: SessionId,
        request: OpenRequest<'_>,
        authority: Option<ResumeAuthority<'_>>,
    ) -> ServiceResult<Session> {
        self.check_open()?;
        let guard = self.reopen_authority_guard(id, authority);
        let interrupted_at = self
            .get_session(id)
            .await?
            .interrupted
            .as_ref()
            .map(|record| record.at);
        let usage_mark = self.usage_mark(id);
        let reopened = self
            .reopen(id, Reach::Open(request), None, true, guard.as_ref())
            .await?;
        if let Some(at) = interrupted_at {
            if let Err(error) = self.check_recovery_harness(&reopened.session, Some(reopened.live))
            {
                self.edit_row(
                    id,
                    &RowPatch {
                        interruption: Some(InterruptionEdit::ResumeError {
                            at,
                            error: error.message.clone(),
                        }),
                        ..RowPatch::default()
                    },
                )
                .await?;
                return Err(error);
            }
            self.clear_interruption_at_before(id, at, usage_mark)
                .await?;
        }
        Ok(reopened.session)
    }

    /// Reopens one session as far as `reach` says: a stopped one comes back,
    /// a parked one is started only when asked to open it, and a live one is
    /// left as it is.
    /// `interrupted_at`: refuse unless the row still carries the
    /// interruption record taken then (see [`Env::reopen_interrupted`]).
    /// `only_parked`: refuse a stopped row (see [`Env::open_parked`]).
    async fn reopen(
        self: &Arc<Self>,
        id: SessionId,
        reach: Reach<'_>,
        interrupted_at: Option<Timestamp>,
        only_parked: bool,
        guard: Option<&SendGuard>,
    ) -> ServiceResult<Reopened> {
        let started = tokio::time::Instant::now();
        let mut acp_wait = false;
        let mut attempts = 0;
        let caller_deadline = match reach {
            Reach::Open(request) => request.wait.response_deadline(),
            Reach::Row { .. } => None,
        };
        let gate_deadline = caller_deadline.map_or(started + ACP_REOPEN_GATE, |deadline| {
            deadline.min(started + ACP_REOPEN_GATE)
        });
        let place = self.line_up(id, false);
        let caller = match reach {
            Reach::Open(request) => Some(request.caller),
            Reach::Row { .. } => None,
        };
        loop {
            place.wait(gate_deadline, caller).await?;
            if tokio::time::Instant::now() >= gate_deadline
                || matches!(reach, Reach::Open(request) if request.caller.is_cancelled())
            {
                break;
            }
            match self.index.get(id) {
                Some(Slot::Live(live)) => {
                    if live.phase() == Phase::Closing {
                        self.require_managed_stdio_exit(id)?;
                    }
                    let reopened = Reopened::live(&live, false);
                    if reopened.session.parent.is_some() {
                        super::check_wait_expiry(self.store(), id).await?;
                    }
                    if reopened.session.harness.kind != HarnessKind::Acp
                        || (matches!(live.phase(), Phase::Idle | Phase::Busy)
                            && live.handle.ready_for_reuse())
                    {
                        check_interruption(
                            reopened.session.interrupted.as_deref(),
                            interrupted_at,
                        )?;
                        return Ok(reopened);
                    }
                    acp_wait = true;
                }
                Some(Slot::Opening(_)) => {
                    if attempts == 0 {
                        acp_wait = tokio::time::timeout_at(gate_deadline, self.load(id))
                            .await
                            .is_ok_and(|row| {
                                row.is_ok_and(|row| row.harness.kind == HarnessKind::Acp)
                            });
                    }
                }
                None => {
                    if matches!(reach, Reach::Open(_)) {
                        self.source_uses.check_priority(id)?;
                    }
                    // Asked with the claim held: a stop lines up before it
                    // ends the reopen that holds the claim.
                    if let Ok(claim) = self.claim(id)
                        && place.may_open()?
                    {
                        return Box::pin(self.reopen_cold(
                            claim,
                            id,
                            (reach, gate_deadline),
                            interrupted_at,
                            only_parked,
                            guard,
                        ))
                        .await;
                    }
                }
            }
            attempts += 1;
            if !acp_wait && attempts >= MAX_ATTEMPTS {
                break;
            }
            let now = tokio::time::Instant::now();
            if now >= gate_deadline {
                break;
            }
            let pause = tokio::time::sleep_until((now + RETRY_PAUSE).min(gate_deadline));
            if let Reach::Open(request) = reach {
                tokio::select! {
                    () = request.caller.cancelled() => break,
                    () = pause => {}
                }
            } else {
                pause.await;
            }
            if tokio::time::Instant::now() >= gate_deadline {
                break;
            }
        }
        let error = ServiceError::unavailable(format!("session {id} is changing state; retry"));
        if acp_wait
            && tokio::time::Instant::now() >= gate_deadline
            && matches!(reach, Reach::Open(request) if matches!(request.wait, Wait::Queued(_)) && !request.caller.is_cancelled())
        {
            Err(error.acp_admission_deferred())
        } else {
            Err(error)
        }
    }

    /// The cold path. The claim keeps every other operation (a resume by a
    /// turn, a stop) away from the row meanwhile.
    async fn reopen_cold(
        self: &Arc<Self>,
        claim: Claim,
        id: SessionId,
        (reach, gate_deadline): (Reach<'_>, tokio::time::Instant),
        interrupted_at: Option<Timestamp>,
        only_parked: bool,
        guard: Option<&SendGuard>,
    ) -> ServiceResult<Reopened> {
        let gate_error = || ServiceError::unavailable("session resume handoff timed out");
        let mut session = tokio::time::timeout_at(gate_deadline, self.load(id))
            .await
            .map_err(|_| gate_error())??;
        self.require_managed_stdio_exit(id)?;
        let applying = matches!(reach, Reach::Open(_))
            && session
                .handoff
                .as_ref()
                .is_some_and(|handoff| handoff.applying.is_some());
        let refuse = |error| super::ops::cold_open_refusal(id, applying, error);
        if session.parent.is_some() {
            super::check_wait_expiry(self.store(), id).await?;
        }
        check_interruption(session.interrupted.as_deref(), interrupted_at)?;
        let stopped = match &session.state {
            SessionState::Parked => false,
            SessionState::Stopped => true,
            SessionState::Failed { reason } => {
                let by_person = matches!(reach, Reach::Open(r) if r.origin == OpenOrigin::Person);
                if !by_person || only_parked || interrupted_at.is_some() {
                    return Err(refuse(ServiceError::conflict(format!(
                        "session {id} failed ({reason}); only a person can resume it"
                    ))));
                }
                self.check_old_program(id)?;
                // No open runs a claim: an approved plan waits for the person again.
                if let Some(plan) = &mut session.pending_plan {
                    plan.claim = plan.claim.or(plan.implementing.take());
                }
                true
            }
            // A live state with no actor is a leftover the next start
            // recovers; there is nothing sensible to reopen.
            other => {
                return Err(ServiceError::conflict(format!(
                    "session {id} is {}, not stopped",
                    super::ops::kind_of(other)
                )));
            }
        };
        if stopped && only_parked {
            return Err(ServiceError::conflict(format!("session {id} was stopped")));
        }
        if session.hidden && (stopped || matches!(reach, Reach::Open(_))) {
            return Err(hidden_conflict(id));
        }
        let origin = match reach {
            Reach::Row { origin } | Reach::Open(OpenRequest { origin, .. }) => origin,
        };
        self.check_harness_launch(&session.harness, origin)?;
        if session.interrupted.is_some() && matches!(reach, Reach::Row { .. }) {
            self.check_recovery_harness(&session, None)?;
        }
        match reach {
            // A parked session is already as reopened as a row gets.
            Reach::Row { .. } if !stopped => {
                tokio::time::timeout_at(gate_deadline, self.check_reopenable(&session, false))
                    .await
                    .map_err(|_| gate_error())??;
                Ok(Reopened {
                    session,
                    changed: false,
                    live: false,
                })
            }
            Reach::Row { .. } => {
                tokio::time::timeout_at(gate_deadline, self.check_reopenable(&session, false))
                    .await
                    .map_err(|_| gate_error())??;
                self.check_reopen_guard(guard).await?;
                self.stoppable_reopen(id, self.settle_stopped_reopen(id))
                    .await?;
                let mut writer_reopen = match self.hooks() {
                    Some(hooks) => hooks.begin_writer_reopen(id).await?,
                    None => None,
                };
                if writer_reopen.is_some() {
                    session = self.load(id).await?;
                    check_interruption(session.interrupted.as_deref(), interrupted_at)?;
                    if session.state != SessionState::Stopped || session.hidden {
                        return Err(ServiceError::conflict(
                            "the stopped session changed before reopen",
                        ));
                    }
                }
                // Announced before the row reads `parked`, as the hook
                // promises: what the broker held against the stopped session
                // (its end, its missed reports) is settled first, so nothing
                // sees it parked and still treated as stopped.
                let previous = std::mem::replace(&mut session.state, SessionState::Parked);
                session.last_active_at = Timestamp::now();
                let mut emitter =
                    Emitter::restored(self.store(), self.bus().clone(), &session).await?;
                #[cfg(feature = "test-support")]
                REOPEN_PREPARED_PAUSE.pause(id).await;
                let _reopening = self.announce_reopened(id, true, guard).await?;
                let mut row_write = WriteCmd::UpsertSession(session.clone());
                if let Some(fence) = &writer_reopen {
                    row_write = WriteCmd::Batch(vec![fence.finish_row(), row_write]);
                }
                let written = emitter
                    .state(
                        self.store(),
                        row_write,
                        Some(previous),
                        &session,
                        None,
                        &self.turn_signal_tap,
                    )
                    .await;
                if let Some(fence) = &mut writer_reopen {
                    if written.is_ok() {
                        fence.finished();
                    } else {
                        fence.abort().await;
                    }
                }
                written?;
                self.bus()
                    .publish(EventBody::SessionUpserted(session.clone()));
                Ok(Reopened {
                    session,
                    changed: true,
                    live: false,
                })
            }
            Reach::Open(request) => {
                if let Some(phase) = self.model_choice_phase(&session, false) {
                    self.check_reopen_guard(guard).await.map_err(refuse)?;
                    if phase != fleet_core::model::ModelChoicePhase::Restoring
                        || self.restore_model_choice(&mut session).await.is_err()
                    {
                        return Ok(Reopened {
                            session,
                            changed: false,
                            live: false,
                        });
                    }
                    self.bus()
                        .publish(EventBody::SessionUpserted(session.clone()));
                    return Ok(Reopened {
                        session,
                        changed: false,
                        live: false,
                    });
                }
                if session.interrupted.is_some() {
                    self.check_recovery_harness(&session, None)?;
                }
                let failed = matches!(session.state, SessionState::Failed { .. });
                tokio::time::timeout_at(gate_deadline, self.check_reopenable(&session, applying))
                    .await
                    .map_err(|_| refuse(gate_error()))?
                    .map_err(|error| if failed { with_next_step(error) } else { error })?;
                // A guarded start announces only after startup is authorized
                // and the driver opens, but before the actor can take a turn.
                let _reopening = if guard.is_none() {
                    Some(
                        tokio::time::timeout_at(
                            gate_deadline,
                            self.announce_reopened(id, stopped, None),
                        )
                        .await
                        .map_err(|_| refuse(gate_error()))?
                        .map_err(refuse)?,
                    )
                } else {
                    None
                };
                let live = self
                    .open_cold(
                        claim,
                        session,
                        None,
                        OpenRequest {
                            gate: Some(gate_deadline),
                            ..request
                        },
                        guard,
                    )
                    .await
                    .map_err(|mut e| {
                        if !applying && !matches!(e.unsent_cause, Some(UnsentCause::EarlierTurn(_)))
                        {
                            e.message = format!("session {id} could not be started: {}", e.message);
                        }
                        // A person reads only the first sentence.
                        let first = "The old Codex program may still run. Try again later. ";
                        if let Some((before, after)) = e.message.split_once(first) {
                            e.message = format!("{first}{before}{after}");
                        }
                        e
                    })?;
                // A reopen with its harness is a person's (or a client's)
                // request.
                live.seen_by_person();
                Ok(Reopened::live(&live, true))
            }
        }
    }

    /// Refuses while the agent program of `id` may still run and write. Its label
    /// ends with the session; drivers guard the programs that sessions share.
    fn check_old_program(&self, id: SessionId) -> ServiceResult<()> {
        let supervisor = &self.deps.supervisor;
        let ours = |label: &str| label.ends_with(&id.to_string());
        let earlier = supervisor.orphan_registry();
        if supervisor.children().iter().any(|child| ours(&child.label))
            || earlier.is_some_and(|l| l.has_unproven_inherited_matching(|r| ours(&r.label)))
        {
            return Err(ServiceError::conflict(format!(
                "The agent program of session {id} may still run. Wait until it ends, then resume \
                 the session. If an earlier Fleet run left it, `fleet daemon status` shows it."
            )));
        }
        Ok(())
    }

    /// Whether `session` (stopped or parked, without a harness) can have one
    /// started on its native conversation now.
    ///
    /// # Errors
    ///
    /// `Unsupported` with the reason when the harness cannot resume it;
    /// `Conflict` when its working directory is gone.
    pub(super) async fn check_reopenable(
        &self,
        session: &Session,
        applying_handoff: bool,
    ) -> ServiceResult<()> {
        let id = session.id;
        let refuse = |error| super::ops::cold_open_refusal(id, applying_handoff, error);
        // An interrupted handoff apply always has its way on or back (the
        // way back reopens a harness that cannot resume fresh).
        // An interrupted handoff apply, or a commit whose context is still
        // owed, opens fresh when its harness cannot resume.
        let applying = session
            .handoff
            .as_ref()
            .is_some_and(|h| h.applying.is_some() || h.due.is_some());
        let mut foreign_acp = false;
        let mut journaled_acp = false;
        if session.harness.kind == HarnessKind::Acp
            && let Some(driver) = self.drivers.get(HarnessKind::Acp)
        {
            let default_adapter = session
                .harness
                .agent
                .is_none()
                .then(|| driver.default_agent())
                .flatten();
            let adapter = session
                .harness
                .agent
                .as_deref()
                .or(default_adapter.as_deref());
            foreign_acp = super::ops::foreign_acp_identity(session, adapter);
            journaled_acp = driver.uses_acp_journal();
        }
        let fresh_acp = journaled_acp && (foreign_acp || session.native.id.is_none());
        let failed = matches!(session.state, SessionState::Failed { .. });
        let other = || foreign_acp.then(|| "its conversation is of another agent".to_owned());
        if (failed || !applying && !fresh_acp && !foreign_acp)
            && let Some(why) = self.resume_blocker(session).or_else(other)
        {
            return Err(ServiceError::unsupported(format!(
                "session {id} is {} and cannot be resumed: {why}",
                super::ops::kind_of(&session.state)
            )));
        }
        if journaled_acp && !foreign_acp && session.native.id.is_some() {
            let journal = super::acp::Journal::new(self, None);
            tokio::time::timeout(ACP_REOPEN_GATE, journal.check_clear(id))
                .await
                .map_err(|_| refuse(ServiceError::unavailable("ACP lifecycle check timed out")))?
                .map_err(|error| refuse(error.into()))?;
        }
        super::ops::cwd_exists(session, applying_handoff).await
    }

    /// Tells the hooks that session `id` is being reopened (and waits until
    /// they have done their part, so what was held for it is in place).
    /// Keep the returned guard until the reopen is over: dropping it tells
    /// the hooks so ([`SessionHooks::reopen_ended`](super::SessionHooks::reopen_ended)),
    /// however the reopen ends.
    pub(super) async fn announce_reopened(
        &self,
        id: SessionId,
        was_stopped: bool,
        guard: Option<&SendGuard>,
    ) -> ServiceResult<Reopening> {
        self.check_reopen_guard(guard).await?;
        // Made first, so a caller that goes away during the hook still ends
        // the reopen.
        let reopening = Reopening {
            hooks: self.hooks().cloned(),
            session: id,
            id: ReopenId(NEXT_REOPEN.fetch_add(1, Ordering::Relaxed)),
        };
        if let Some(hooks) = &reopening.hooks {
            hooks
                .session_resumed(
                    id,
                    Reopen {
                        id: reopening.id,
                        was_stopped,
                    },
                )
                .await;
        }
        Ok(reopening)
    }

    pub(super) async fn check_reopen_guard(&self, guard: Option<&SendGuard>) -> ServiceResult<()> {
        if let Some(guard) = guard {
            self.deps
                .credentials
                .settled_check(|| guard())
                .await
                .map_err(ServiceError::not_sent)?;
        }
        Ok(())
    }

    pub(super) async fn settle_stopped_reopen(&self, id: SessionId) -> ServiceResult<()> {
        if let Some(hooks) = self.hooks() {
            hooks.settle_stopped_reopen(id).await?;
        }
        Ok(())
    }

    /// Whether `row` has ended and automatic recovery will not continue it.
    pub(super) fn ended_for_restart(&self, row: &Session) -> bool {
        if matches!(row.state, SessionState::Failed { .. }) {
            return true;
        }
        let continues = row.interrupted.as_deref().is_some_and(|r| {
            r.cause != InterruptionCause::UsageLimit && r.mid_turn && !r.continued
        });
        let due = matches!(&row.handoff, Some(h) if h.applying.is_some() || h.due.is_some());
        let acp = row.harness.kind == HarnessKind::Acp
            && self.drivers.get(HarnessKind::Acp).is_some_and(|d| {
                let fallback = d.default_agent();
                let agent = row.harness.agent.as_deref().or(fallback.as_deref());
                super::ops::foreign_acp_identity(row, agent)
                    || (d.uses_acp_journal() && row.native.id.is_none())
            });
        row.state == SessionState::Stopped
            && row.interrupted.is_some()
            && (!continues || (!due && !acp && self.resume_blocker(row).is_some()))
    }

    /// Why `session` cannot be resumed, or `None` when it can.
    pub(super) fn resume_blocker(&self, session: &Session) -> Option<String> {
        let Some(driver) = self.drivers.get(session.harness.kind) else {
            return Some(format!(
                "no driver is registered for harness {:?}",
                session.harness.kind
            ));
        };
        if !driver.capabilities(session.harness.agent.as_deref()).resume {
            return Some(format!(
                "its harness ({:?}) cannot resume a conversation",
                session.harness.kind
            ));
        }
        if session.native.id.is_none() {
            return Some("it has no native conversation id recorded".to_owned());
        }
        None
    }
}

/// `error`, which refused the Resume of a failed session, with what to do next.
fn with_next_step(mut error: ServiceError) -> ServiceError {
    let next = match error.code {
        fleet_protocol::ErrorCode::Unavailable => {
            "Stop this session, then resume it. If that does not help, restart Fleet"
        }
        _ => "The transcript stays readable. To go on, start a new session",
    };
    // The refusal of an open native close already ends with this step.
    let said = (error.message).trim_end_matches("Stop this session, then resume it.");
    error.message = format!("{}. {next}.", said.trim_end_matches(['.', ' ']));
    error
}

/// Ids of reopens (see [`ReopenId`]).
static NEXT_REOPEN: AtomicU64 = AtomicU64::new(1);

/// A reopen announced to the hooks; see [`Env::announce_reopened`].
#[must_use = "the reopen ends when this is dropped"]
pub(super) struct Reopening {
    hooks: Option<SharedHooks>,
    session: SessionId,
    id: ReopenId,
}

impl Drop for Reopening {
    fn drop(&mut self) {
        if let Some(hooks) = &self.hooks {
            hooks.reopen_ended(self.session, self.id);
        }
    }
}

/// Fails unless `record` (the row's) is the interruption record taken at
/// `at` (no check when `at` is `None`).
fn check_interruption(
    record: Option<&fleet_core::model::Interruption>,
    at: Option<Timestamp>,
) -> ServiceResult<()> {
    match at {
        Some(at) if record.is_none_or(|r| r.at != at) => Err(ServiceError::conflict(
            "interruption changed or was dismissed",
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::model::{Interruption, InterruptionCause};

    use super::*;

    #[test]
    fn a_reopen_for_an_interruption_needs_that_same_record() {
        let record = Interruption {
            at: Timestamp(10),
            cause: InterruptionCause::Shutdown,
            mid_turn: false,
            cancelled_approvals: 0,
            continued: false,
            resume_error: None,
            limit: None,
        };
        assert!(check_interruption(None, None).is_ok(), "a plain resume");
        assert!(check_interruption(Some(&record), Some(Timestamp(10))).is_ok());
        // Stopped or dismissed meanwhile: the person's decision wins.
        assert!(check_interruption(None, Some(Timestamp(10))).is_err());
        // A newer interruption replaced it.
        assert!(check_interruption(Some(&record), Some(Timestamp(9))).is_err());
    }
}
