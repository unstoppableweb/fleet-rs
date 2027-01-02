//! Per-session operations: send a turn (resuming if parked), steer,
//! interrupt, respond, park, stop.
//!
//! Every operation resolves the session through the index first. A live
//! session is addressed through its actor. A session without an actor is
//! "cold": its row in the store is the truth, and the operations that change
//! it (resume, park, stop) first *claim* the index slot so they cannot race
//! each other or an actor start.

mod close;

use std::sync::Arc;
use std::time::Duration;

use crate::attachments::{InitialCopies, Resolved};
use crate::broker::MailClaimHandle;
use crate::ctx::{Caller, HoldPolicy, OpenOrigin};
use crate::reach::{CallerAuthority, Reach, SendGuard};
use fleet_core::acp_lifecycle::NativeKey;
use fleet_core::event::{ApprovalRequest, ContentBlock, ItemBody};
use fleet_core::event::{Decision, EventKind, Notice, Provenance, TurnInput};
use fleet_core::handoff::InputOrigin;
use fleet_core::model::{HarnessKind, PermissionMode, Session, SessionState};
use fleet_core::plan::{self, PendingPlan, PlanAnswer};
use fleet_core::source::SentSource;
use fleet_core::{RequestId, SessionId, Timestamp, TurnId};
use fleet_harness::CloseMode;
use fleet_protocol::StopScope;
use fleet_protocol::event::EventBody;
use fleet_protocol::request::{SendOptions, SessionStateKind};
use fleet_store::WriteCmd;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::actor::{
    CallError, ClosePolicy, Command, Emitter, FirstTurn, HandoffParkCmd, ParkGuard, RespondCmd,
    StartTurnCmd, StartTurnOutcome, initial_prompt_failed,
};
use super::admission::Wait;
use super::endpoint;
use super::env::{Claim, Env};
use super::index::{Live, Slot};
use super::open::{OnFailure, OpenParams, OpenRequest, Opened, spawn_open_guarded};
use super::source_use::SourceHold;
use super::tabs::hidden_conflict;
use super::{PreparedTurn, SessionEnd, TurnFrom, UsageStopGuard, acp, choice, tree};
use crate::scheduled::outcome::{DeliveryEvidence, DeliveryOutcome, classify_scheduled_send};

#[cfg(feature = "test-support")]
pub(super) static COLD_REOPEN_PREPARING_PAUSE: std::sync::LazyLock<super::env::TestPause> =
    std::sync::LazyLock::new(super::env::TestPause::default);
use crate::error::{ServiceError, ServiceResult, UnsentCause};

/// Pause between attempts when the actor is ending under us.
const RETRY_PAUSE: Duration = Duration::from_millis(20);
/// Attempts before giving up on a session that keeps closing (~1 s).
const MAX_ATTEMPTS: u32 = 50;
/// How long a start or a stop waits for the write of a notice in a parked chat.
const NOTICE_WAIT: Duration = Duration::from_secs(5);
/// How often a scheduled send asks a busy actor again.
const BUSY_POLL: Duration = Duration::from_millis(250);

/// The turn an opening session starts as its first act.
pub(super) struct FirstTurnSpec {
    send: Option<super::Waits>,
    initial_copies: Option<Arc<crate::attachments::InitialCopies>>,
    pub(super) turn: TurnId,
    pub(super) input: TurnInput,
    /// The caller's resolved input before broker notices or mail were added.
    pub(super) preflight_input: Box<TurnInput>,
    pub(super) provenance: Provenance,
    /// Re-evaluated immediately before the first turn of a cold resume.
    pub(super) guard: Option<SendGuard>,
    pub(super) commit_check: Option<crate::reach::CommitCheck>,
    pub(super) dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
    pub(super) followups: Arc<[uuid::Uuid]>,
    pub(super) launch_cancel: Option<fleet_harness::LaunchCancellation>,
    pub(super) choice_authority: Option<fleet_harness::AuthorityEpoch>,
    pub(super) usage_stop: Option<UsageStopGuard>,
    pub(super) riders: Vec<super::TurnRider>,
    pub(super) delivery: Option<super::hooks::PendingTurnClaim>,
    pub(super) mail: Option<crate::broker::MailClaimHandle>,
    /// A scheduled send (see [`TurnPlan::scheduled`]).
    pub(super) scheduled: bool,
    retry_busy: bool,
    pub(super) interactive_person: bool,
    reopen_history: Option<SourceHold>,
    /// Announce a refusal on the session (see `FirstTurn::announce_failure`).
    pub(super) announce_failure: bool,
    /// Keep the create's effort check with its initial prompt on retry.
    confirm_startup_effort: bool,
    /// The turn applies the session's pending harness handoff
    /// (`sessions::handoff::may_hand_off`): the open opens the new harness.
    pub(super) hand_off: bool,
    handoff_deferred: bool,
}

/// A first turn handed back for another open (see
/// `FirstTurnFailed::Reopen`).
impl From<FirstTurn> for FirstTurnSpec {
    fn from(turn: FirstTurn) -> Self {
        Self {
            initial_copies: turn.initial_copies,
            send: turn.send,
            turn: turn.turn,
            input: turn.input,
            preflight_input: turn.preflight_input,
            provenance: turn.provenance,
            guard: turn.guard,
            commit_check: turn.commit_check,
            dispatch_fence: turn.dispatch_fence,
            followups: turn.followups,
            launch_cancel: turn.launch_cancel,
            choice_authority: turn.choice_authority,
            usage_stop: turn.usage_stop,
            riders: turn.riders,
            delivery: turn.delivery,
            mail: turn.mail,
            scheduled: turn.scheduled,
            retry_busy: turn.retry_busy,
            interactive_person: turn.interactive_person,
            reopen_history: None,
            announce_failure: turn.announce_failure,
            confirm_startup_effort: turn.confirm_startup_effort,
            hand_off: false,
            handoff_deferred: false,
        }
    }
}

pub(super) fn kind_of(state: &SessionState) -> String {
    format!("{:?}", SessionStateKind::from(state)).to_lowercase()
}

/// How long answering the plan of a parked or stopped session waits for the
/// session to come back.
const RESUME_TO_ANSWER: Duration = Duration::from_secs(60);

/// How long an Implement answer waits for its attempt to end before it
/// reports `pending`.
#[cfg(not(test))]
const ATTEMPT_WAIT: Duration = Duration::from_secs(30);
#[cfg(test)]
const ATTEMPT_WAIT: Duration = Duration::from_secs(3);

#[cfg(test)]
tokio::task_local! {
    pub(super) static IGNORE_IMPLEMENT_DEADLINE: ();
}

#[cfg(test)]
impl super::SessionManager {
    pub(crate) fn start_mailbox_gates(&self) -> (&crate::test_gate::Gate, &crate::test_gate::Gate) {
        (
            &self.env.before_actor_mailbox_close,
            &self.env.scheduled_command_queued,
        )
    }
}

/// The answer for an attempt that ended.
fn attempt_report(outcome: super::env::AttemptOutcome, attempt: u64) -> ServiceResult<()> {
    match outcome {
        super::env::AttemptOutcome::Implemented => Ok(()),
        super::env::AttemptOutcome::OfferedAgain => Err(ServiceError::conflict(format!(
            "the plan was not implemented (implement attempt {attempt}: the mode changed, the plan could not be read back, or the agent refused it before it started); answer the plan again if the session still offers it"
        ))),
        super::env::AttemptOutcome::StartUnknown => Err(attempt_pending(attempt, None)),
    }
}

/// Why the wait for an implement attempt stopped before the attempt ended.
/// Its code goes into the `pending` answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitCause {
    /// The open, or a read it needed, failed.
    OpenFailed,
    /// The session refused to open (stopped after the answer, hidden,
    /// failed), or its actor refused the barrier.
    ResumeRefused,
    /// The deadline passed.
    Timeout,
    /// The open's task panicked.
    Panic,
}

impl WaitCause {
    const fn code(self) -> &'static str {
        match self {
            Self::OpenFailed => "open_failed",
            Self::ResumeRefused => "resume_refused",
            Self::Timeout => "timeout",
            Self::Panic => "panic",
        }
    }
}

/// What stopped a wait for an implement attempt: a fixed code, and a short
/// summary of the error behind it, if one may be shown.
#[derive(Debug)]
pub(super) struct WaitFailure {
    cause: WaitCause,
    summary: Option<String>,
}

impl WaitFailure {
    /// A failure with no summary.
    const fn bare(cause: WaitCause) -> Self {
        Self {
            cause,
            summary: None,
        }
    }

    /// A failure from `error`: `ResumeRefused` for a refusal (`Conflict`),
    /// else `OpenFailed`. Only a bounded, control-free summary of the
    /// message goes into the answer; the whole error is logged at debug.
    fn from_error(id: SessionId, attempt: u64, error: &ServiceError) -> Self {
        tracing::debug!(session = %id, attempt, error = %error, "an implement wait stopped");
        let cause = if error.code == fleet_protocol::error::ErrorCode::Conflict {
            WaitCause::ResumeRefused
        } else {
            WaitCause::OpenFailed
        };
        Self {
            cause,
            summary: Some(cause_summary(&error.message)),
        }
    }
}

/// The most characters of an error message a `pending` answer repeats.
const CAUSE_SUMMARY_CHARS: usize = 120;

pub(super) fn preflight_handoff_refusal(
    session: SessionId,
    error: &ServiceError,
    code: fleet_core::handoff::HandoffFailure,
) -> ServiceError {
    tracing::warn!(%session, ?code, class = ?error.code, "harness handoff refused");
    let mut refusal = super::handoff::handoff_refusal(error, code);
    refusal.acp_admission_deferred = error.acp_admission_deferred;
    refusal
}

pub(super) fn cold_open_refusal(
    session: SessionId,
    applying: bool,
    error: ServiceError,
) -> ServiceError {
    use fleet_protocol::error::{ErrorCode, RetryHolder};

    let daemon_preflight = error.unsent_cause == Some(UnsentCause::AntigravityLaunchDisabled)
        || match error.code {
            ErrorCode::StateMismatch => error.actual_state.is_some(),
            ErrorCode::Conflict => error.holder == Some(RetryHolder::Person),
            ErrorCode::Unsupported => error.unsupported_feature.is_some(),
            _ => false,
        };
    if applying && !daemon_preflight {
        let code = super::handoff::failure_code(&error, false);
        preflight_handoff_refusal(session, &error, code)
    } else {
        error
    }
}

/// `message` cut to `CAUSE_SUMMARY_CHARS`, with every control or
/// direction-changing character made a space.
fn cause_summary(message: &str) -> String {
    let hidden = |c: char| {
        c.is_control()
            || matches!(c, '\u{200b}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    };
    let mut summary: String = message
        .chars()
        .take(CAUSE_SUMMARY_CHARS)
        .map(|c| if hidden(c) { ' ' } else { c })
        .collect();
    if message.chars().nth(CAUSE_SUMMARY_CHARS).is_some() {
        summary.push_str("...");
    }
    summary
}

/// The answer while attempt `attempt` has not ended in the wait (or may or
/// may not have started), with what stopped the wait early, if anything.
/// The attempt's notice is best effort, so the answer also says how to read
/// the outcome from the session.
pub(super) fn attempt_pending(attempt: u64, failure: Option<&WaitFailure>) -> ServiceError {
    let cause = match failure {
        None => String::new(),
        Some(WaitFailure {
            cause,
            summary: None,
        }) => format!("; cause: {}", cause.code()),
        Some(WaitFailure {
            cause,
            summary: Some(summary),
        }) => format!("; cause: {}: {summary}", cause.code()),
    };
    ServiceError::new(
        fleet_protocol::error::ErrorCode::Timeout,
        format!(
            "the implementation is pending (implement attempt {attempt}{cause}). A plan_implemented, plan_offered_again or plan_start_unknown notice on the session can say how it ends (best effort). Otherwise read the session: a plan it still offers waits for an answer again; no plan means it was handed to the agent or dropped"
        ),
    )
}

/// How long settling a kept plan waits for an open or a close in progress.
const SETTLE_WAIT: Duration = Duration::from_secs(30);

/// The text of an answer as a message from who gave it: the person's words only when the person
/// sent them.
pub(super) fn answer_input(
    text: String,
    open: OpenOrigin,
    source: Option<SentSource>,
) -> TurnInput {
    let origin = match open {
        OpenOrigin::Person | OpenOrigin::Internal => InputOrigin::Person,
        _ => InputOrigin::Fleet,
    };
    let mut input = TurnInput::text(text).from_origin(origin);
    if let Some(source) = source {
        input.meta.set_source(source);
    }
    input
}

/// Checks an answer to a proposed plan as the actor does for a live one
/// (`PendingApproval::vet`): an offered option, with its offered effect;
/// free text is keeping planning with that text.
fn vet_plan_answer(decision: Decision) -> ServiceResult<Decision> {
    let offered = plan::options();
    match decision {
        Decision::Selected {
            option, message, ..
        } => {
            let effect = offered
                .iter()
                .find(|o| o.id == option)
                .map(|o| o.effect)
                .ok_or_else(|| {
                    ServiceError::invalid(format!(
                        "option `{option}` was not offered for this approval"
                    ))
                })?;
            Ok(Decision::Selected {
                option,
                effect,
                message,
            })
        }
        Decision::Answered { text } => {
            let keep = offered
                .iter()
                .find(|o| !o.effect.allows())
                .ok_or_else(|| ServiceError::invalid("this plan offers no way to keep planning"))?;
            Ok(Decision::Selected {
                option: keep.id.clone(),
                effect: keep.effect,
                message: Some(text),
            })
        }
        Decision::Cancelled => Ok(Decision::Cancelled),
        Decision::Answers { .. } => Err(ServiceError::invalid(
            "this approval is a proposed plan; implement it or keep planning with one of its options",
        )),
    }
}

pub(super) fn check_state(
    id: SessionId,
    actual: SessionStateKind,
    options: Option<&SendOptions>,
) -> ServiceResult<()> {
    if options
        .and_then(|o| o.if_state.as_ref())
        .is_some_and(|states| !states.contains(&actual))
    {
        let mut error = ServiceError::new(
            fleet_protocol::ErrorCode::StateMismatch,
            format!("session {id} state_mismatch: actual state is {actual:?}; no message sent"),
        );
        error.actual_state = Some(actual);
        return Err(error);
    }
    Ok(())
}

/// How [`Env::send_turn_inner`] starts its turn, beyond the input and options.
#[derive(Default)]
pub(super) struct TurnPlan {
    pub(super) send: Option<super::Waits>,
    pub(super) hold_policy: HoldPolicy,
    pub(super) interactive_person: bool,
    /// Re-evaluated before every attempt, including a cold resume's first turn.
    pub(super) guard: Option<SendGuard>,
    pub(super) commit_check: Option<crate::reach::CommitCheck>,
    pub(super) dispatch_fence: Option<Arc<crate::broker::FollowupDispatch>>,
    pub(super) usage_stop: Option<UsageStopGuard>,
    /// Independently guarded blocks already merged into the input.
    pub(super) riders: Vec<super::TurnRider>,
    pub(super) delivery: Option<super::hooks::PendingTurnClaim>,
    pub(super) mail: Option<crate::broker::MailClaimHandle>,
    /// The interruption generation a restart continuation continues (it
    /// folds held reports in while keeping `System` provenance).
    pub(super) restart_continuation: Option<Timestamp>,
    /// The turn id to use instead of a new one (a scheduled send writes it
    /// before delivery, so whatever reacts to the turn finds its record).
    pub(super) turn: Option<TurnId>,
    /// Let delegate reports held for the session lead the turn, as they lead
    /// a person's, whatever the provenance (a scheduled `System` send).
    pub(super) held_first: bool,
    /// A scheduled send: until then, a session that is starting or resuming,
    /// or a turn that is running, is waited for instead of refused (the send
    /// is due now, not when someone else's work is done).
    pub(super) wait_until: Option<Instant>,
    /// A scheduled send, written earlier: a `Human` one keeps a person's
    /// reopen and stop rules but is not their live reply, so it settles no
    /// open question or plan and does not mark the session seen.
    pub(super) scheduled: bool,
    /// An authorized explicit socket send or default peer wake can reopen a
    /// parked top-level session. Passive mail and held delegate reports wait
    /// for a turn on that tab. A peer message to a stopped session returns
    /// an error.
    pub(super) explicit: bool,
    pub(super) restarted_idle: bool,
    /// The turn applies a pending harness handoff (set by the cold path).
    pub(super) hand_off: bool,
    /// This send already deferred a handoff at the live park check.
    pub(super) handoff_deferred: bool,
}

impl TurnPlan {
    const fn held_first(&self) -> bool {
        self.held_first || self.restart_continuation.is_some()
    }

    fn restart_guard(&self) -> ParkGuard {
        ParkGuard {
            reach: self.guard.clone(),
            dispatch_fence: self.dispatch_fence.clone(),
            chosen: None,
        }
    }
}

/// Compares a caller with the session that it stops or interrupts: with the mode that the
/// live harness runs, else with the mode that the row shows. A reopen never runs a higher one.
pub(super) async fn check_target(
    env: &Env,
    auth: &CallerAuthority,
    id: SessionId,
    live: Option<&Live>,
) -> ServiceResult<()> {
    let refused = |error: ServiceError| error.unsent(UnsentCause::CallerRefused);
    let Some(live) = live else {
        let row = env.load(id).await.map_err(|mut error| {
            let text = format!("Fleet could not compare the permissions of session {id}");
            error.message = format!("{text}, so it went no further: {}", error.message);
            refused(error)
        })?;
        return Reach::check_target_mode(auth, id, row.permission_mode).map_err(refused);
    };
    let ceiling = {
        let settings = live.settings.lock();
        let turn = *live.turn_mode.lock();
        super::settings::Autonomy::of(settings.mode, settings.mode, turn).ceiling
    };
    Reach::check_target_mode(auth, live.id, ceiling).map_err(refused)
}

impl Env {
    /// Starts a turn, resuming the session first if it is parked, or stopped
    /// and able to resume (a message from a person reopens it).
    ///
    /// Input the broker holds for the session (completion notices that
    /// arrived while it was parked or stopped) is prepended, unless the turn
    /// is itself the broker's delivery or another agent's message to a
    /// top-level session (those reports are the person's). It is claimed at
    /// the last moment, once
    /// the session is known to be able to take the turn (see
    /// [`SessionHooks::prepare_turn`](super::SessionHooks::prepare_turn)), so
    /// the notices ride in *this* turn and no turn of their own starts ahead
    /// of it.
    pub(super) async fn send_turn_inner(
        self: &Arc<Self>,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        request: OpenRequest<'_>,
        options: Option<&SendOptions>,
        mut plan: TurnPlan,
    ) -> ServiceResult<(TurnId, bool, super::ActorLife)> {
        let restart_continuation = plan.restart_continuation;
        let continuation = options.is_some() && plan.dispatch_fence.is_some();
        self.check_open().map_err(ServiceError::not_sent)?;
        // Only the person goes before the continuation. Reports have their own hold, and
        // the scheduler holds a send before it reserves it.
        if restart_continuation.is_none()
            && !plan.scheduled
            && matches!(provenance, Provenance::Agent { .. } | Provenance::System)
            && let Some(refusal) = self.restart_refusal(id)
        {
            return Err(refusal);
        }
        let files = Some(input.attachments.clone());
        let mut hide = input.meta.is_stored_only();
        if !hide && !input.attachments.is_empty() {
            let may_apply = !matches!(&plan.dispatch_fence, Some(f) if f.capacity.is_some())
                && super::handoff::may_hand_off(
                    &provenance,
                    plan.held_first() || plan.usage_stop.is_some(),
                    plan.scheduled,
                );
            let st = self.store();
            let s = st.read(move |c| fleet_store::sessions::get(c, id)).await;
            hide = s.map_or(true, |s| {
                s.and_then(|s| s.handoff)
                    .is_some_and(|h| h.applying.is_some() || (may_apply && h.pending.is_some()))
            });
        }
        let staged = self.attachments.staged_uploads_for(id, files, hide).await;
        let _staged = staged.map_err(ServiceError::not_sent)?;
        if !plan.interactive_person {
            self.source_uses
                .check_priority(id)
                .map_err(ServiceError::not_sent)?;
        }
        let settling_deadline = Instant::now() + Duration::from_secs(30);
        // A busy actor is retried until this, if at all: the restart
        // continuation's settling window, or a scheduled send's deadline.
        let busy_until = restart_continuation.map_or(plan.wait_until, |_| Some(settling_deadline));
        let mut turn = plan.turn.unwrap_or_default();
        let mut attempts = 0;
        let mut restart_park = None;
        let mut again = false;
        let place = self.line_up(id, false);
        let notice_until = Instant::now() + NOTICE_WAIT;
        while attempts < MAX_ATTEMPTS {
            attempts += 1;
            let changed = self.index.slot_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let slot = self.slot(id, notice_until).await;
            if self.is_closing() || ((plan.scheduled || again) && request.caller.is_cancelled()) {
                return Err(self.send_cancelled());
            }
            if again {
                // The session can have a new life since the refusal.
                place.may_open()?;
            }
            match slot {
                Some(Slot::Live(live)) => {
                    let _pending = live.pending_send();
                    let sent = loop {
                        if let Some(guard) = &plan.guard {
                            guard().await.map_err(ServiceError::not_sent)?;
                        }
                        if live.row.lock().parent.is_some() {
                            super::check_wait_expiry(self.store(), id).await?;
                        }
                        let mut queued = false;
                        let dequeued = (plan.scheduled || continuation)
                            .then(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
                        let sent = live
                            .call_then(
                                |reply| {
                                    Command::StartTurn(Box::new(StartTurnCmd {
                                        turn,
                                        input: input.clone(),
                                        hold_policy: plan.hold_policy,
                                        send: plan.send.clone(),
                                        provenance: provenance.clone(),
                                        origin: request.origin,
                                        options: options.cloned(),
                                        restart_continuation,
                                        usage_stop: plan.usage_stop,
                                        held_first: plan.held_first(),
                                        scheduled: plan.scheduled,
                                        dequeued: dequeued.clone(),
                                        interactive_person: plan.interactive_person,
                                        handoff_deferred: plan.handoff_deferred,
                                        guard: plan.guard.clone(),
                                        commit_check: plan.commit_check.clone(),
                                        dispatch_fence: plan.dispatch_fence.clone(),
                                        riders: plan.riders.clone(),
                                        delivery: plan.delivery.clone(),
                                        mail: plan.mail.clone(),
                                        cancel: request.caller.clone(),
                                        reply,
                                    }))
                                },
                                || {
                                    queued = true;
                                    #[cfg(test)]
                                    if plan.scheduled || continuation {
                                        self.scheduled_command_queued.signal(id);
                                    }
                                },
                            )
                            .await;
                        let sent = match sent {
                            Err(CallError::Gone)
                                if dequeued.is_some_and(|read| {
                                    !read.load(std::sync::atomic::Ordering::Acquire)
                                }) =>
                            {
                                Err(live.undispatched_start_error(queued).into())
                            }
                            other => other,
                        };
                        let ended_unsent =
                            matches!(sent, Ok(StartTurnOutcome::RetryAfterUnsentEnd(_)));
                        if (!ended_unsent && !matches!(sent, Err(CallError::Busy(_))))
                            || (ended_unsent && plan.turn.is_some())
                            || busy_until.is_none_or(|until| Instant::now() >= until)
                        {
                            break sent;
                        }
                        if restart_continuation.is_some()
                            && live
                                .row
                                .lock()
                                .interrupted
                                .as_ref()
                                .is_none_or(|record| Some(record.at) != restart_continuation)
                        {
                            return Err(ServiceError::conflict(
                                "interruption changed or was dismissed",
                            ));
                        }
                        if ended_unsent {
                            turn = TurnId::new();
                        }
                        let pause = if restart_continuation.is_some() {
                            RETRY_PAUSE
                        } else {
                            BUSY_POLL
                        };
                        tokio::select! {
                            () = request.caller.cancelled() => return Err(self.send_cancelled()),
                            () = self.deps.shutdown.cancelled() => return Err(ServiceError::shutting_down()),
                            () = tokio::time::sleep(pause) => {}
                        }
                    };
                    let restart = match &sent {
                        Err(CallError::Rejected(error)) if plan.scheduled => {
                            Some(classify_scheduled_send(DeliveryEvidence::Error(error)))
                        }
                        Err(CallError::Reopen) | Ok(StartTurnOutcome::Handoff(_)) => {
                            Some(classify_scheduled_send(DeliveryEvidence::Reopen))
                        }
                        _ => None,
                    };
                    if restart == Some(DeliveryOutcome::ParkBeforeDispatch) {
                        #[cfg(test)]
                        self.scheduled_waiting_for_actor.signal(id);
                        Box::pin(self.wait_for_parked_actor(id, &live, request.caller)).await?;
                        attempts -= 1;
                        continue;
                    }
                    let life = || live.generation.clone();
                    match sent {
                        Ok(StartTurnOutcome::Started(turn)) => return Ok((turn, false, life())),
                        Ok(StartTurnOutcome::Held(turn)) => return Ok((turn, true, life())),
                        // Not sent: it goes again at once, without the old reports.
                        Err(CallError::Rejected(e))
                            if e.unsent_cause == Some(UnsentCause::ReportsLeft)
                                && plan.delivery.is_none()
                                && plan.mail.is_none() =>
                        {
                            again = true;
                            #[cfg(test)]
                            super::BEFORE_RESEND.pause(id).await;
                            continue;
                        }
                        Err(CallError::Rejected(e)) => return Err(e),
                        Err(CallError::Busy(e)) | Ok(StartTurnOutcome::RetryAfterUnsentEnd(e))
                            if plan.scheduled && options.is_none_or(|o| !o.steer) =>
                        {
                            return Err(e.unsent(UnsentCause::Busy));
                        }
                        Err(CallError::Busy(e)) | Ok(StartTurnOutcome::RetryAfterUnsentEnd(e)) => {
                            return Err(e.not_sent());
                        }
                        Err(CallError::Gone) if restart_continuation.is_some() => {
                            return Err(ServiceError::unavailable(
                                "the session closed before the restart continuation's dispatch verdict was known",
                            ));
                        }
                        Err(CallError::Gone) if continuation || plan.scheduled => {
                            return Err(ServiceError::unavailable(
                                "the session closed before the dispatch verdict was known",
                            ));
                        }
                        // Not again, with any turn ID: a new open would take a new one.
                        Err(CallError::Gone)
                            if plan.mail.as_ref().is_some_and(MailClaimHandle::is_spent) =>
                        {
                            return Err(ServiceError::unavailable(
                                "the session closed before the result of the mail was known",
                            ));
                        }
                        // The actor ended (evicted, exited): re-resolve.
                        Err(CallError::Gone) => {}
                        // The harness cannot take the new plugin selection in
                        // place: park it, then the retry resumes it with the
                        // selection in its spec (restart + resume).
                        reopen @ (Err(CallError::Reopen) | Ok(StartTurnOutcome::Handoff(_)))
                            if restart == Some(DeliveryOutcome::Restartable) =>
                        {
                            self.check_harness_launch(&live.row.lock().harness, request.origin)?;
                            // A turn that applies a pending harness handoff
                            // parks the old harness also with background work
                            // or no resume; any other reopen (a plugin or
                            // settings restart) parks only an idle one.
                            let parked = if let Ok(StartTurnOutcome::Handoff(pending)) = reopen {
                                #[cfg(feature = "test-support")]
                                self.handoff_park_pause.pause(id).await;
                                // The send's checks again, in the actor's
                                // order at the park itself: the sender's
                                // reach, the same pending handoff, its
                                // target's attachment support, coverage.
                                match live
                                    .call(|reply| {
                                        Command::HandoffPark(Box::new(HandoffParkCmd {
                                            pending,
                                            attachments: !input.attachments.is_empty(),
                                            guard: plan.restart_guard(),
                                            reply,
                                        }))
                                    })
                                    .await
                                {
                                    Ok(()) => {
                                        // `if_state: idle` stays true across this park.
                                        restart_park = Some(live.generation.clone());
                                        Ok(())
                                    }
                                    // Gone: ended meanwhile; the retry
                                    // re-resolves the slot.
                                    Err(CallError::Gone) => Ok(()),
                                    Err(CallError::Reopen) => {
                                        plan.handoff_deferred = true;
                                        Ok(())
                                    }
                                    Err(CallError::Rejected(e)) => return Err(e.not_sent()),
                                    Err(CallError::Busy(e)) => Err(e),
                                }
                            } else {
                                self.close_session(
                                    id,
                                    CloseMode::Park,
                                    ClosePolicy::Restart(request.origin),
                                    false,
                                    None,
                                    None,
                                    Some((&live.generation, Some(&plan.restart_guard()))),
                                )
                                .await
                                .map(|parked| restart_park = parked)
                            };
                            match parked {
                                Ok(()) => {}
                                Err(e) if e.unsent_cause == Some(UnsentCause::Superseded) => {
                                    return Err(e);
                                }
                                Err(e) if e.code == fleet_protocol::error::ErrorCode::Conflict => {
                                    // Became busy meanwhile, or the pending
                                    // handoff changed: try again.
                                }
                                Err(e) => return Err(e.not_sent()),
                            }
                        }
                        Err(CallError::Reopen) | Ok(StartTurnOutcome::Handoff(_)) => {
                            return Err(CallError::Reopen.into_service(id).not_sent());
                        }
                    }
                }
                Some(Slot::Opening(_)) => {
                    if self
                        .store()
                        .read(move |conn| fleet_store::forks::reserved(conn, id))
                        .await
                        .map_err(|error| ServiceError::from(error).not_sent())?
                    {
                        return Err(
                            ServiceError::not_found(format_args!("session {id}")).not_sent()
                        );
                    }
                    if let Some(fence) = &plan.dispatch_fence
                        && fence.retry_cancel.is_some()
                    {
                        attempts -= 1;
                        tokio::select! {
                            () = request.caller.cancelled() => return Err(self.send_cancelled().not_sent()),
                            () = self.deps.shutdown.cancelled() => return Err(ServiceError::shutting_down().not_sent()),
                            () = &mut changed => {}
                        }
                        continue;
                    }
                    // A scheduled send waits for the start to settle, then
                    // checks its predicate against the state it delivers in.
                    let restart_wait = restart_park.is_some().then_some(settling_deadline);
                    if let Some(until) = plan.wait_until.or(restart_wait)
                        && Instant::now() < until
                    {
                        attempts -= 1;
                        tokio::select! {
                            () = request.caller.cancelled() => return Err(self.send_cancelled()),
                            () = self.deps.shutdown.cancelled() => return Err(ServiceError::shutting_down()),
                            () = tokio::time::sleep_until(until) => {}
                            () = &mut changed => {}
                        }
                        continue;
                    }
                    check_state(id, SessionStateKind::Starting, options)
                        .map_err(ServiceError::not_sent)?;
                    return Err(ServiceError::conflict(format!(
                        "session {id} is starting or resuming"
                    ))
                    .unsent(UnsentCause::OpeningInProgress));
                }
                None => {
                    if restart_continuation.is_some() {
                        return Err(ServiceError::conflict(
                            "interrupted session closed before continuation",
                        ));
                    }
                    if let Ok(claim) = self.claim(id)
                        && place.may_open()?
                    {
                        plan.restarted_idle = restart_park
                            .as_ref()
                            .is_some_and(|parked| self.index.was_last_live(id, parked));
                        // Boxed: the cold path (and a handoff's open) would
                        // otherwise size every send's future.
                        return Box::pin(self.resume_and_start(
                            claim,
                            id,
                            input,
                            provenance,
                            request,
                            (options, plan),
                        ))
                        .await
                        .map(|(turn, life)| (turn, false, life));
                    }
                    // Someone claimed it between the lookup and the claim.
                }
            }
            tokio::time::sleep(RETRY_PAUSE).await;
        }
        Err(ServiceError::unavailable(format!("session {id} is closing; retry")).not_sent())
    }

    fn send_cancelled(&self) -> ServiceError {
        if self.is_closing() {
            ServiceError::shutting_down()
        } else {
            ServiceError::unavailable("the send was cancelled").not_sent()
        }
    }

    async fn wait_for_parked_actor(
        &self,
        id: SessionId,
        previous: &Arc<Live>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> ServiceResult<()> {
        loop {
            let changed = self.index.slot_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !matches!(self.index.get(id), Some(Slot::Live(live)) if Arc::ptr_eq(&live, previous))
            {
                return Ok(());
            }
            tokio::select! {
                () = cancel.cancelled() => return Err(self.send_cancelled()),
                () = &mut changed => {}
            }
        }
    }

    /// What a restart continuation sends: held delegate reports lead it, as
    /// they lead a person's turn, while the turn keeps `System` provenance.
    pub(super) fn prepare_restart_turn(
        &self,
        id: SessionId,
        input: TurnInput,
        ceiling: PermissionMode,
    ) -> PreparedTurn {
        // The continuation is fleet's text, though held reports lead it as
        // for a person's turn.
        let input = if input.meta.origins().is_empty() {
            input.from_origin(fleet_core::handoff::InputOrigin::Fleet)
        } else {
            input
        };
        match self.hooks() {
            Some(hooks) => hooks.prepare_turn(id, input, TurnFrom::Person, ceiling),
            None => PreparedTurn::unchanged(input),
        }
    }

    pub(super) async fn resolve_send(
        &self,
        id: SessionId,
        input: TurnInput,
        caps: &fleet_core::Capabilities,
        applying_handoff: bool,
        receiver: crate::attachments::ReferenceScope,
    ) -> ServiceResult<Resolved> {
        if !input.attachments.is_empty() && !caps.attachments {
            let error =
                ServiceError::unsupported("this session's agent cannot take attached files");
            return Err(if applying_handoff {
                error.not_sent()
            } else {
                error
            });
        }
        self.attachments
            .resolve_with_privacy(
                id,
                input,
                applying_handoff,
                Some((self.worktrees.clone(), receiver)),
            )
            .await
            .map_err(|error| {
                if applying_handoff {
                    error.not_sent()
                } else {
                    error
                }
            })
    }

    /// `input` with whatever the broker holds for `id` in front of it, for a
    /// turn someone else is starting (see [`Env::send_turn`]). `top_level`:
    /// `id` is not a delegate.
    pub(super) fn prepare_turn(
        &self,
        id: SessionId,
        input: TurnInput,
        provenance: &Provenance,
        (top_level, held_dispatch): (bool, bool),
        ceiling: PermissionMode,
    ) -> PreparedTurn {
        let from = match provenance {
            Provenance::Human if held_dispatch => TurnFrom::HeldPerson,
            Provenance::Human => TurnFrom::Person,
            Provenance::Agent { .. } => TurnFrom::Agent { top_level },
            _ => return PreparedTurn::unchanged(input),
        };
        match self.hooks() {
            Some(hooks) => hooks.prepare_turn(id, input, from, ceiling),
            None => PreparedTurn::unchanged(input),
        }
    }

    /// Cold path of `send_turn`: reopen a parked (or, for a person, stopped)
    /// session with the turn as its first act.
    async fn resume_and_start(
        self: &Arc<Self>,
        claim: Claim,
        id: SessionId,
        input: TurnInput,
        provenance: Provenance,
        request: OpenRequest<'_>,
        (options, plan): (Option<&SendOptions>, TurnPlan),
    ) -> ServiceResult<(TurnId, super::ActorLife)> {
        let origin = request.origin;
        // The last write of an actor that ended can still wait in the queue. A stop ends this wait.
        let flush = async { self.store().flush().await.map_err(ServiceError::from) };
        let flushed = self.stoppable_reopen(id, flush).await;
        flushed.map_err(ServiceError::not_sent)?;
        let session = self
            .store()
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await
            .map_err(|cause| {
                let mut error = ServiceError::from(cause);
                tracing::warn!(%id, class = ?error.code, "cold send row read failed");
                error.message = "the session could not be read; retry".into();
                error.not_sent()
            })?
            .ok_or_else(|| ServiceError::not_found(id).not_sent())?;
        if session.parent.is_some() {
            super::check_wait_expiry(self.store(), id).await?;
        }
        let mut plan = plan;
        let pending = session.handoff.as_ref().and_then(|h| h.pending.as_ref());
        plan.hand_off = pending.is_some()
            && !matches!(&plan.dispatch_fence, Some(fence) if fence.capacity.is_some())
            && super::handoff::may_hand_off(
                &provenance,
                plan.held_first() || plan.usage_stop.is_some(),
                plan.scheduled,
            );
        // As in `Actor::send_turn`: a conditional send never waits for a launch it may not make.
        plan.hand_off &= options.is_none_or(|o| o.if_state.is_none())
            || pending.is_some_and(|p| self.check_harness_launch(&p.harness, origin).is_ok());
        let returning = session
            .handoff
            .as_ref()
            .is_some_and(|h| h.applying.is_some());
        if options.is_some()
            && let Some(fence) = &plan.dispatch_fence
        {
            if matches!(
                session.state,
                SessionState::Stopped | SessionState::Failed { .. }
            ) {
                return Err(ServiceError::conflict("the delegate has stopped").not_sent());
            }
            fence.check().map_err(ServiceError::not_sent)?;
        }
        if let Some(guard) = plan.usage_stop {
            guard.check(&session)?;
        }
        let state = SessionStateKind::from(&session.state);
        plan.restarted_idle &= state == SessionStateKind::Parked;
        let send_state = if plan.restarted_idle {
            SessionStateKind::Idle
        } else {
            state
        };
        check_state(id, send_state, options).map_err(ServiceError::not_sent)?;
        if session.hidden {
            return Err(hidden_conflict(id).not_sent());
        }
        let handoff_deferred =
            plan.hand_off && (plan.handoff_deferred || self.handoff_checkpoint_pending(id).await);
        plan.hand_off &= !handoff_deferred;
        let applying = plan.hand_off || returning;
        // Attachments are checked against the harness that takes the turn.
        let takes = pending
            .filter(|_| plan.hand_off)
            .map_or(&session.harness, |pending| &pending.harness);
        self.check_harness_launch(takes, origin)
            .map_err(ServiceError::not_sent)?;
        let (input, undo) = if options.is_some() {
            let caps = self
                .driver_for(takes.kind)
                .map_err(ServiceError::not_sent)?
                .capabilities(takes.agent.as_deref());
            let (input, undo) = self
                .resolve_send(
                    id,
                    input,
                    &caps,
                    applying,
                    crate::attachments::ReferenceScope::new(&session, takes.kind),
                )
                .await
                .map_err(ServiceError::not_sent)?
                .into_parts();
            (input, Some(undo))
        } else {
            if input
                .content
                .iter()
                .any(crate::attachments::is_local_reference)
            {
                let receiver = (
                    Arc::clone(&self.worktrees),
                    crate::attachments::ReferenceScope::new(&session, takes.kind),
                );
                self.attachments
                    .reference_blocks(&input, Some(receiver), false)
                    .await
                    .map_err(ServiceError::not_sent)?;
            }
            (input, None)
        };
        let copies = undo.and_then(InitialCopies::arm);
        let retry_busy = plan.scheduled && options.is_none_or(|options| !options.steer);
        let sent = self
            .resume_and_start_inner(
                claim,
                session,
                (input, handoff_deferred, copies.clone()),
                provenance,
                request,
                (plan, retry_busy),
            )
            .await;
        if let Some(copies) = copies {
            InitialCopies::finish(copies, &self.attachments).await?;
        }
        sent
    }

    async fn resume_and_start_inner(
        self: &Arc<Self>,
        claim: Claim,
        mut session: Session,
        (input, handoff_deferred, initial_copies): (TurnInput, bool, Option<Arc<InitialCopies>>),
        provenance: Provenance,
        request: OpenRequest<'_>,
        (mut plan, retry_busy): (TurnPlan, bool),
    ) -> ServiceResult<(TurnId, super::ActorLife)> {
        let id = session.id;
        let applying = plan.hand_off
            || session
                .handoff
                .as_ref()
                .is_some_and(|h| h.applying.is_some());
        let refuse = |error: ServiceError| cold_open_refusal(id, applying, error.not_sent());
        if session.hidden {
            return Err(hidden_conflict(id).not_sent());
        }
        if let Some(error) = super::choice::blocked(self, &session, false) {
            return Err(error.not_sent());
        }
        // An idle or busy state and no actor: the session was open, and the row does not say how
        // it ended. `Stopped` and `Failed` are the person's to open, so only a message that the
        // person writes now opens this one. `Starting` says only that an open did not come to its
        // end, so it is as `Parked`. Not a `conflict`: the broker holds a message, or tries it
        // again, on that. Before the guard: that of a follow-up gives a `conflict` for such a row.
        let was_open = session.state.is_live() && session.state != SessionState::Starting;
        if was_open && (plan.scheduled || !matches!(provenance, Provenance::Human)) {
            // Fleet's own text, so also a pending handoff leaves it as it is.
            return Err(ServiceError::internal(format!(
                "Fleet could not save how session {id} ended. Not sent. Do not send it again: \
                 only a message that the person writes now opens this session"
            ))
            .not_sent());
        }
        // Check before the state-specific reopen path: a refused guarded
        // send must not announce a stopped session as reopened to the hooks.
        if let Some(guard) = &plan.guard {
            guard().await.map_err(refuse)?;
        }
        // Without the worktrees: refuse before an unguarded send dismisses the interruption.
        let available = match session.worktree_id {
            Some(worktree) => self.worktrees.lease(worktree).map(drop),
            None if plan.guard.is_none() => self.worktrees.lease_cwd(&session.cwd).await.map(drop),
            None => Ok(()),
        };
        if let Err(error) = available
            && error.code == fleet_protocol::ErrorCode::Unavailable
        {
            if self.deps.shutdown.is_cancelled() {
                return Err(refuse(ServiceError::shutting_down()));
            }
            return Err(refuse(error));
        }
        // Held until the turn has started (or the start failed).
        let mut reopening = None;
        let mut reopen_history = None;
        match &session.state {
            // A message from a person reopens a stopped session that can
            // resume: the same rule as `resume_session`, so there is one
            // answer to "can I just write to it". What the session missed
            // while it was stopped is held *before* the turn is prepared
            // below, so it leads this turn. Agents and the broker never wake
            // a stopped session.
            SessionState::Stopped if matches!(provenance, Provenance::Human) => {
                if plan.interactive_person {
                    let driver = self.driver_for(session.harness.kind)?;
                    endpoint::resolve_agent(&mut session.harness, &*driver);
                    reopen_history = self.source_uses.claim_person_retry(
                        id,
                        driver.confirms_settings(session.harness.agent.as_deref()),
                    )?;
                }
                // A turn that applies a pending handoff opens the target: the
                // old harness need not be able to resume.
                if plan.hand_off {
                    cwd_exists(&session, applying)
                        .await
                        .map_err(ServiceError::not_sent)?;
                } else {
                    self.check_reopenable(&session, applying)
                        .await
                        .map_err(ServiceError::not_sent)?;
                }
                reopening = Some(
                    self.announce_reopened(id, true, None)
                        .await
                        .map_err(refuse)?,
                );
            }
            SessionState::Stopped => {
                return Err(ServiceError::conflict(format!(
                    "session {id} is stopped; only a person's message or resume_session reopens it"
                ))
                .not_sent());
            }
            SessionState::Failed { reason } => {
                return Err(refuse(ServiceError::conflict(format!(
                    "session {id} failed: {reason}. Not sent. A person can resume it, then send"
                ))));
            }
            // A parent's follow-up takes the held reports, too. A retry only repeats
            // a turn, so it leaves them unread.
            SessionState::Parked
                if matches!(provenance, Provenance::Human)
                    || plan.held_first()
                    || matches!(&plan.dispatch_fence, Some(fence) if fence.retry_cancel.is_none()) =>
            {
                reopening = Some(
                    self.announce_reopened(id, false, None)
                        .await
                        .map_err(refuse)?,
                );
            }
            // `Parked`, `Starting`, or an idle or busy state that the person writes to (see above).
            _ => {}
        }
        // Passive mail and held delegate reports for a parked top-level
        // session wait for a turn.
        if session.parent.is_none()
            && !plan.explicit
            && !plan.restarted_idle
            && matches!(
                provenance,
                Provenance::DelegateNotice { .. } | Provenance::Agent { .. }
            )
        {
            return Err(ServiceError::conflict(format!(
                "session {id} is parked; what was sent waits for its person's next turn"
            ))
            .not_sent());
        }
        // An unguarded send keeps the established behavior of dismissing an
        // interruption before it opens. A guarded cold send leaves the
        // marker on the row until the actor accepts its turn.
        if plan.guard.is_none()
            && session.interrupted.as_ref().is_some_and(|record| {
                record.cause != fleet_core::model::InterruptionCause::UsageLimit
            })
        {
            session.interrupted = None;
            self.store()
                .write(WriteCmd::UpsertSession(session.clone()))
                .await
                .map_err(|error| refuse(error.into()))?;
            self.bus()
                .publish(EventBody::SessionUpserted(session.clone()));
        }
        let ceiling = self
            .index
            .live(id)
            .map_or(session.permission_mode, |live| live.autonomy().ceiling);
        let preflight_input = Box::new(input.clone());
        let capacity_retry =
            matches!(&plan.dispatch_fence, Some(fence) if fence.capacity.is_some());
        let prepared = if capacity_retry {
            PreparedTurn::unchanged(input)
        } else if plan.held_first() {
            self.prepare_restart_turn(id, input, ceiling)
        } else {
            let receiver = (session.parent.is_none(), false);
            self.prepare_turn(id, input, &provenance, receiver, ceiling)
        };
        plan.riders.extend(prepared.riders);
        let turn = plan.turn.unwrap_or_default();
        // The daemon checks sender authority before each launch attempt and again at dispatch.
        let launch = plan
            .guard
            .clone()
            .filter(|_| plan.explicit && reopening.is_none());
        let first = FirstTurnSpec {
            send: plan.send,
            initial_copies,
            turn,
            input: prepared.input,
            preflight_input,
            provenance,
            guard: plan.guard,
            commit_check: plan.commit_check,
            dispatch_fence: plan.dispatch_fence,
            followups: Arc::default(),
            launch_cancel: None,
            choice_authority: None,
            usage_stop: plan.usage_stop,
            riders: plan.riders,
            mail: plan.mail,
            delivery: plan.delivery.or_else(|| {
                prepared
                    .claim
                    .map(|claim| super::hooks::PendingTurnClaim::new(claim, request.caller.clone()))
            }),
            scheduled: plan.scheduled,
            retry_busy,
            interactive_person: plan.interactive_person,
            reopen_history,
            announce_failure: false,
            confirm_startup_effort: false,
            hand_off: plan.hand_off,
            handoff_deferred,
        };
        let by_person = matches!(first.provenance, Provenance::Human) && !plan.scheduled;
        let live = self
            .open_cold(claim, session, Some(first), request, launch.as_ref())
            .await?;
        if by_person {
            live.seen_by_person();
        }
        drop(reopening);
        Ok((turn, live.generation.clone()))
    }

    /// Opens the harness of a session that has none (parked, or a stopped one
    /// that qualifies), resuming its native conversation. With `first` the
    /// turn starts as the actor's first act; without it the session ends up
    /// `idle` and waits.
    ///
    /// Re-leases the checkout, waits for admission and runs the open in a
    /// detached task. A failed open leaves the row `parked`, so the caller
    /// can try again.
    ///
    /// A first turn that needs a restart of the harness before it can
    /// start (`CallError::Reopen`: a process held below the session's
    /// floor, a setting it cannot take in place) sent nothing: the session
    /// is parked and opened again with the same turn, once, as the send
    /// path does for a live session.
    pub(super) async fn open_cold(
        self: &Arc<Self>,
        claim: Claim,
        session: Session,
        first: Option<FirstTurnSpec>,
        request: OpenRequest<'_>,
        reopen_guard: Option<&SendGuard>,
    ) -> ServiceResult<Arc<Live>> {
        // Boxed: an open (with a handoff's preparation) would otherwise size
        // the future of every request that may resume a session.
        let opened =
            Box::pin(self.open_cold_once(claim, session, first, request, reopen_guard)).await?;
        let opened = self
            .reopen_first_turn(opened, request, reopen_guard)
            .await?;
        opened.first_turn?;
        Ok(opened.live)
    }

    /// The open again of a session whose first turn needs a restart of the
    /// harness (`Opened::reopen`): nothing was sent, so the
    /// session is parked and opened again with the same turn, once.
    ///
    /// The retry needs the session parked, claimed again, and still a
    /// visible `parked` row (a stop or a hide that came in meanwhile wins).
    /// When any of that fails, or the second open fails or needs a restart
    /// again, the turn's error stands in the returned `first_turn`, and a
    /// turn that announces its refusal (a create's initial prompt) says so on
    /// the session, through its actor or, when it has none, cold
    /// ([`Env::post_notice`]). `live` is then the first open's handle, which
    /// may have ended: read the row from the index or the store.
    pub(super) async fn reopen_first_turn(
        self: &Arc<Self>,
        mut opened: Opened,
        request: OpenRequest<'_>,
        reopen_guard: Option<&SendGuard>,
    ) -> ServiceResult<Opened> {
        let Some(turn) = opened.reopen.take() else {
            return Ok(opened);
        };
        let id = opened.live.id;
        let first = FirstTurnSpec::from(turn);
        let (announce, prompt) = (first.announce_failure, first.preflight_input.clone());
        let refused = match self
            .open_again(id, &opened.live.generation, first, request, reopen_guard)
            .await
        {
            Ok(mut again) => {
                // A second restart is not tried; the actor did not announce it.
                if again.reopen.take().is_none() {
                    return Ok(again);
                }
                let error = again
                    .first_turn
                    .clone()
                    .err()
                    .unwrap_or_else(|| CallError::Reopen.into_service(id));
                opened = again;
                error
            }
            Err(Some(error)) => error,
            Err(None) => opened
                .first_turn
                .clone()
                .err()
                .unwrap_or_else(|| CallError::Reopen.into_service(id)),
        };
        let notice = initial_prompt_failed(&refused, &prompt);
        if announce {
            let env = Arc::clone(self);
            let tell = tokio::spawn(async move { env.post_notice(id, notice).await });
            // As in `open_session`: the sender reads the error in time, and the write goes on.
            let told = tokio::time::timeout(NOTICE_WAIT, tell).await;
            if !matches!(told, Ok(Ok(Ok(())))) {
                tracing::warn!(session = %id, ?told, "a lost first prompt is not in the chat yet");
            }
        }
        opened.first_turn = Err(refused);
        Ok(opened)
    }

    /// Parks session `id`, claims it again, and opens it again with `first`
    /// when its row is still a visible `parked` one. `Err(None)`: the retry
    /// did not start (a turn raced in, someone else claimed it, or a stop or
    /// a hide came in): the first open's error stands. `Err(Some(e))`: the
    /// retry failed with `e`. It parks only the open of `generation`.
    async fn open_again(
        self: &Arc<Self>,
        id: SessionId,
        generation: &super::index::Generation,
        first: FirstTurnSpec,
        request: OpenRequest<'_>,
        reopen_guard: Option<&SendGuard>,
    ) -> Result<Opened, Option<ServiceError>> {
        if let Some(live) = self.index.live(id) {
            self.check_harness_launch(&live.row.lock().harness, request.origin)
                .map_err(Some)?;
        }
        if let Err(e) = self
            .close_session(
                id,
                CloseMode::Park,
                ClosePolicy::Restart(request.origin),
                false,
                None,
                None,
                Some((generation, None)),
            )
            .await
        {
            tracing::debug!(session = %id, error = %e, "a first turn that needs a restart could not park");
            return Err(None);
        }
        #[cfg(test)]
        self.reopen_gate.pause(id).await;
        let Ok(claim) = self.claim(id) else {
            tracing::debug!(session = %id, "a first turn that needs a restart lost its claim");
            return Err(None);
        };
        let session = self
            .load(id)
            .await
            .map_err(|error| Some(error.not_sent()))?;
        if !matches!(session.state, SessionState::Parked) || session.hidden {
            tracing::debug!(session = %id, state = ?session.state, hidden = session.hidden, "a first turn that needs a restart found its session changed");
            return Err(None);
        }
        Box::pin(self.open_cold_once(claim, session, Some(first), request, reopen_guard))
            .await
            .map_err(Some)
    }

    /// Posts `notice` on session `id`: through its actor while it is live,
    /// so it takes the actor's event sequence, or under a claim while it is
    /// cold. It waits out an open in progress.
    pub(super) async fn post_notice(
        self: &Arc<Self>,
        id: SessionId,
        notice: Notice,
    ) -> ServiceResult<()> {
        if let "held_turn_not_sent" | "delivery_unknown" | "scheduled_send_failed" = &*notice.code
            && let Some(hooks) = self.hooks()
        {
            hooks.told(id, notice.message.clone(), true);
        }
        loop {
            let changed = self.index.slot_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            // Another notice holds the chat: it goes in a moment, also at a stop.
            let mut soon = false;
            match self.index.get(id) {
                Some(Slot::Live(live)) => {
                    match live
                        .call(|reply| Command::Notice {
                            notice: Box::new(notice.clone()),
                            reply: Some(reply),
                        })
                        .await
                    {
                        Ok(()) => return Ok(()),
                        Err(CallError::Gone | CallError::Reopen) => {}
                        Err(CallError::Rejected(error) | CallError::Busy(error)) => {
                            return Err(error);
                        }
                    }
                }
                Some(Slot::Opening(by)) => soon = by.notice,
                None => {
                    if let Ok(_claim) = self.claim_for(id, true) {
                        let row = self.load(id).await?;
                        let floor = self
                            .store()
                            .read(move |conn| fleet_store::sessions::event_seq_floor(conn, id))
                            .await?;
                        let mut emitter = Emitter::seeded(
                            self.bus().clone(),
                            id,
                            row.project_id,
                            floor,
                            Timestamp::now(),
                        );
                        if crate::scheduled::retain_retry_notice(&notice) {
                            return emitter.retain_notice(self.store(), notice).await;
                        }
                        emitter.emit(EventKind::Notice { notice });
                        self.store()
                            .write(WriteCmd::SetSessionEventSeq {
                                session: id,
                                seq: emitter.seq(),
                            })
                            .await?;
                        return Ok(());
                    }
                    continue; // Another one took the chat just now: look who it is.
                }
            }
            tokio::select! {
                () = self.deps.shutdown.cancelled(), if !soon => return Err(ServiceError::unavailable("the notice was cancelled by shutdown")),
                () = &mut changed => {}
            }
        }
    }

    /// One open of [`Env::open_cold`]: the outcome of its first turn is
    /// left to the caller.
    async fn open_cold_once(
        self: &Arc<Self>,
        claim: Claim,
        session: Session,
        mut first: Option<FirstTurnSpec>,
        request: OpenRequest<'_>,
        reopen_guard: Option<&SendGuard>,
    ) -> ServiceResult<Opened> {
        let OpenRequest {
            wait,
            caller,
            origin,
            gate,
        } = request;
        let saved_row = session.clone();
        let current = super::replay::family(&session.harness);
        let id = session.id;
        let stopped = !session.state.is_live() && session.state != SessionState::Parked;
        let applying_handoff = session.handoff.as_ref().is_some_and(|handoff| {
            handoff.applying.is_some()
                || (handoff.pending.is_some() && first.as_ref().is_some_and(|turn| turn.hand_off))
        });
        let refuse_preflight =
            |error: ServiceError| cold_open_refusal(id, applying_handoff, error.not_sent());
        let gate = (session.harness.kind == HarnessKind::Acp).then(|| {
            gate.unwrap_or_else(|| {
                let limit = Instant::now() + Duration::from_secs(40);
                wait.response_deadline()
                    .map_or(limit, |deadline| deadline.min(limit))
            })
        });
        if let Some(error) = super::choice::blocked(self, &session, false) {
            return Err(error.not_sent());
        }
        let mut session = session;
        let driver = self
            .driver_for(session.harness.kind)
            .map_err(refuse_preflight)?;
        endpoint::resolve_agent(&mut session.harness, &*driver);
        let target = session
            .handoff
            .as_ref()
            .and_then(|handoff| handoff.pending.as_ref())
            .filter(|_| first.as_ref().is_some_and(|turn| turn.hand_off))
            .map_or(&session.harness, |pending| &pending.harness);
        self.check_harness_launch(target, origin)?;
        let reopen_history = match first.as_mut() {
            Some(first) if first.interactive_person => match first.reopen_history.take() {
                Some(hold) => Some(hold),
                None => self
                    .source_uses
                    .claim_person_retry(
                        id,
                        driver.confirms_settings(session.harness.agent.as_deref()),
                    )
                    .map_err(ServiceError::not_sent)?,
            },
            _ => None,
        };
        // Re-lease the checkout before anything else: it may have been
        // removed while the session was parked, and from here until the
        // harness is gone it cannot be.
        let hold = if let Some(worktree) = session.worktree_id {
            self.hold(Some(worktree))
                .map_err(|e| {
                    if applying_handoff || e.code == fleet_protocol::ErrorCode::Unavailable {
                        e
                    } else {
                        ServiceError::conflict(format!(
                            "worktree of session {id} is unavailable: {}",
                            e.message
                        ))
                    }
                })
                .map_err(ServiceError::not_sent)?
        } else {
            let (hold, cwd) = self
                .hold_for_cwd_preflight(&session.cwd, applying_handoff)
                .await
                .map_err(|e| {
                    if applying_handoff || e.unsent_cause == Some(UnsentCause::Shutdown) {
                        e
                    } else {
                        ServiceError::conflict(format!(
                            "working directory of session {id} is unavailable: {}",
                            e.message
                        ))
                    }
                })
                .map_err(ServiceError::not_sent)?;
            session.cwd = cwd;
            self.refuse_reused_checkout(&hold, &session, applying_handoff)
                .await
                .map_err(ServiceError::not_sent)?;
            hold
        };
        let held_project = match hold.worktree_id() {
            Some(worktree) => Some(
                self.worktrees
                    .get(worktree)
                    .await
                    .map_err(refuse_preflight)?
                    .project_id,
            ),
            None => None,
        };
        hold.set_project(session.project_id.or(held_project));
        cwd_exists(&session, applying_handoff)
            .await
            .map_err(ServiceError::not_sent)?;
        // A turn that applies the pending harness handoff opens the new
        // harness: the open uses the target row; the durable row keeps the
        // old harness until the new one is open (`sessions::handoff`). A
        // fork waits out the handoff (the hold a compaction takes).
        let mut handoff = None;
        let mut open_notices = Vec::new();
        if let Some(turn) = first.as_mut().filter(|f| f.hand_off)
            && session
                .handoff
                .as_ref()
                .is_some_and(|h| h.pending.is_some())
        {
            let hold = self.source_uses.compact(id)?;
            match Box::pin(self.prepare_handoff(&session, &turn.input)).await {
                Ok((target, mut open)) => {
                    self.jobs.stop(id).await;
                    if let Some(notice) = self.handoff_transcript_notice(id).await {
                        open_notices.push(notice);
                    }
                    session = target;
                    open.hold = Some(hold);
                    handoff = Some(Box::new(open));
                }
                Err((error, code)) => {
                    if code == fleet_core::handoff::HandoffFailure::Resume {
                        return Err(preflight_handoff_refusal(id, &error, code));
                    }
                    // The sender's reach, again, before the failure changes
                    // the row: a sender that lost it changes nothing.
                    if let Some(guard) = turn.guard.clone()
                        && let Err(e) = self.deps.credentials.settled_check(|| guard()).await
                    {
                        return Err(preflight_handoff_refusal(id, &e, code));
                    }
                    if let Some(pending) = session.handoff.as_ref().and_then(|h| h.pending.clone())
                    {
                        Box::pin(self.handoff_failed(id, &pending, false, code, &error, &[], true))
                            .await;
                    }
                    return Err(super::handoff::handoff_refusal(&error, code));
                }
            }
        }
        if first.as_ref().is_some_and(|turn| turn.handoff_deferred) {
            open_notices.push(super::handoff::checkpoint_pending_notice());
        }
        let mut rolled_back = false;
        // An interrupted or failed apply (`applying`) and no handoff to apply
        // now: an old harness that can resume rolls back to its conversation;
        // one that cannot takes the way back (W in the apply table).
        if handoff.is_none()
            && let Some(applying) = session.handoff.as_ref().and_then(|h| h.applying)
        {
            if self.resumes(&session) {
                rolled_back = true;
                // Nothing is written here: the row keeps `applying` and the
                // stopped list (their owner) until the reopen succeeded and
                // the actor emitted the notice; a failed reopen or a crash
                // leaves the interrupted attempt as it was.
                if let Some(state) = session.handoff.as_ref() {
                    // The work the interrupted park stopped is told, not
                    // dropped: a notice when the old harness is back.
                    let stopped = state.stopped.clone();
                    if !stopped.is_empty() {
                        let labels: Vec<String> = stopped
                            .iter()
                            .map(fleet_core::handoff::StoppedTask::label)
                            .collect();
                        open_notices.push(fleet_core::event::Notice {
                            severity: fleet_core::event::Severity::Warning,
                            code: "handoff_interrupted".into(),
                            message: format!(
                                "An interrupted harness handoff stopped {} background task{}: {}",
                                stopped.len(),
                                if stopped.len() == 1 { "" } else { "s" },
                                labels.join("; ")
                            ),
                            limit: None,
                            compaction: None,
                        });
                    }
                }
            } else {
                let (target, open) = Box::pin(self.prepare_way_back(&session, applying))
                    .await
                    .map_err(|error| {
                        preflight_handoff_refusal(
                            id,
                            &error,
                            super::handoff::failure_code(&error, false),
                        )
                    })?;
                session = target;
                handoff = Some(Box::new(open));
            }
        }
        self.check_harness_launch(&session.harness, origin)?;
        // Boxed: it lives across the waits below, in every open's future.
        let applying = handoff
            .as_ref()
            .filter(|h| !h.way_back)
            .map(|h| Box::new((h.pending.clone(), h.resumed, h.impacted.clone())));
        let way_back = handoff.as_ref().is_some_and(|h| h.way_back);
        let driver = self
            .driver_for(session.harness.kind)
            .map_err(refuse_preflight)?;
        if handoff.as_ref().is_none_or(|open| open.way_back) {
            endpoint::resolve_agent(&mut session.harness, &*driver);
        }
        self.validate_reopen_endpoint(&session)
            .await
            .map_err(refuse_preflight)?;
        let caps =
            driver.capabilities_for_route(session.harness.agent.as_deref(), session.endpoint);
        let foreign_acp = foreign_acp_identity(&session, session.harness.agent.as_deref());
        let saved_acp =
            session.harness.kind == HarnessKind::Acp && session.native.id.is_some() && !foreign_acp;
        if saved_acp && !caps.resume {
            return Err(refuse_preflight(ServiceError::unsupported(
                "the ACP adapter cannot resume its saved native conversation",
            )));
        }
        let archived_acp = handoff.as_ref().and_then(|open| open.archived_acp.clone());
        let existing_acp = if driver.uses_acp_journal() && (!saved_acp || archived_acp.is_some()) {
            let generation = self
                .store()
                .read(move |conn| {
                    let snapshot = conn.unchecked_transaction()?;
                    let current = fleet_store::sessions::get(&snapshot, id)?;
                    let generation = fleet_store::acp_lifecycle::row_generation(&snapshot, id)?;
                    Ok(generation
                        .filter(|_| current.as_ref() == Some(&saved_row))
                        .map(|generation| (saved_row, generation)))
                })
                .await
                .map_err(|error| refuse_preflight(error.into()))?
                .ok_or_else(|| {
                    ServiceError::conflict("the saved session changed before its ACP open")
                        .not_sent()
                })?;
            Some(Arc::new(
                super::acp::ExistingOpen::new(generation.0, generation.1, session.endpoint)
                    .with_archive(archived_acp),
            ))
        } else {
            None
        };
        #[cfg(feature = "test-support")]
        COLD_REOPEN_PREPARING_PAUSE.pause(id).await;
        // A restart that reset the model or effort selects the catalog
        // default itself where resuming would bring the old value back.
        let explicit = self.explicit_on_resume(&*driver, &session).await;
        let endpoint = endpoint::prepare(
            self,
            session.endpoint,
            true,
            &session.harness,
            session.model.as_deref().or(explicit.model.as_deref()),
        )
        .await
        .map_err(refuse_preflight)?;
        if stopped {
            self.check_reopen_guard(reopen_guard)
                .await
                .map_err(refuse_preflight)?;
        }
        // Nothing reaches the harness before admission: an admission that
        // shutdown (or the caller going away) ended sent nothing.
        let admitted = self
            .admit_reopen(id, stopped, wait, hold, caller, gate)
            .await;
        let admitted = match admitted {
            Ok(admitted) => admitted,
            // A stop is not a failed handoff: the pending one stays.
            Err(error)
                if caller.is_cancelled()
                    || self.deps.shutdown.is_cancelled()
                    || error.unsent_cause == Some(UnsentCause::ReopenStopped) =>
            {
                return Err(error.not_sent());
            }
            Err(e) => {
                // No slot came free: the apply failed, recorded as such.
                if existing_acp.is_none()
                    && let Some((pending, resumed, stopped)) = applying.as_deref()
                {
                    Box::pin(self.handoff_failed(
                        id,
                        pending,
                        *resumed,
                        fleet_core::handoff::HandoffFailure::Admission,
                        &e,
                        stopped,
                        true,
                    ))
                    .await;
                    return Err(super::handoff::handoff_refusal(
                        &e,
                        fleet_core::handoff::HandoffFailure::Admission,
                    ));
                }
                return Err(refuse_preflight(e));
            }
        };
        #[cfg(test)]
        self.open_gate.pause(id).await;
        if caller.is_cancelled() {
            return Err(self.send_cancelled());
        }
        // A guarded first turn (a scheduled send an agent made) is checked
        // again after the wait for admission, which can be long: a creator
        // narrowed meanwhile opens no harness. Dropping `admitted` frees the
        // slot, and the row is still as it was.
        if let Some(guard) = first.as_ref().and_then(|first| first.guard.as_ref()) {
            guard()
                .await
                .map_err(|error| refuse_preflight(error.not_sent()))?;
        }
        // A session parked before its first turn has a native id but no
        // conversation behind it (`claude --resume` answers "No conversation
        // found"): open it fresh instead, and the harness records a new id.
        let has_turns = self
            .store()
            .read(move |conn| fleet_store::turns::any(conn, id))
            .await
            .map_err(|error| refuse_preflight(error.into()))?;
        // A harness that cannot resume opens fresh (an owed handoff context
        // then carries the full history), except for a saved conversation the
        // active ACP adapter owns. That conversation must be resumed or refused.
        let resume = (saved_acp
            || (has_turns && caps.resume && session.native.id.is_some() && !foreign_acp))
            .then(|| session.native.clone());
        // A fresh conversation never takes the send record of the one before
        // it as proof that it got the owed context.
        if resume.is_none()
            && let Some(state) = session.handoff.as_mut()
        {
            state.due_sent = None;
        }
        self.check_reopen_guard(reopen_guard)
            .await
            .map_err(refuse_preflight)?;
        if caller.is_cancelled() {
            return Err(self.send_cancelled());
        }
        self.counters
            .resumes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let preserves_old_row = existing_acp.is_some();
        let params = OpenParams {
            env: Arc::clone(self),
            driver,
            origin,
            session,
            is_new: false,
            creation: None,
            existing_acp,
            acp_launch: None,
            acp_deadline: wait.response_deadline(),
            reopen_history,
            resume,
            resume_mode: fleet_harness::ResumeMode::Continue,
            fork_history: None,
            endpoint,
            route_choice: endpoint::DelegateRouteChoice::default(),
            explicit,
            caps,
            notices: open_notices,
            first_turn: first.map(|f| FirstTurn {
                send: f.send,
                initial_copies: f.initial_copies,
                turn: f.turn,
                input: f.input,
                preflight_input: f.preflight_input,
                provenance: f.provenance,
                guard: f.guard,
                commit_check: f.commit_check,
                dispatch_fence: f.dispatch_fence,
                followups: f.followups,
                launch_cancel: f.launch_cancel,
                choice_authority: f.choice_authority,
                usage_stop: f.usage_stop,
                riders: f.riders,
                delivery: f.delivery,
                mail: f.mail,
                announce_failure: f.announce_failure,
                confirm_startup_effort: f.confirm_startup_effort,
                scheduled: f.scheduled,
                retry_busy: f.retry_busy,
                interactive_person: f.interactive_person,
            }),
            on_failure: OnFailure::Repark,
            admitted,
            wait: wait.clone(),
            caller: caller.clone(),
            claim,
            handoff,
        };
        let opened = spawn_open_guarded(params, reopen_guard.cloned()).await;
        match (opened, applying.as_deref()) {
            (Err(error), _)
                if error.unsent_cause == Some(UnsentCause::AntigravityLaunchDisabled) =>
            {
                Err(error)
            }
            (Err(error), Some((pending, resumed, stopped))) => {
                let code = super::handoff::failure_code(&error, *resumed);
                if !preserves_old_row {
                    Box::pin(
                        self.handoff_failed(id, pending, *resumed, code, &error, stopped, false),
                    )
                    .await;
                    if error.unsent_cause == Some(UnsentCause::HistoryUnavailable) {
                        return Err(ServiceError::conflict(format!(
                            "{}. The message was not sent. The session stays with {current}. \
                             Fleet kept the Codex conversation but cleared the switch. \
                             Sending again, even with the same key, can reach {current}. \
                             To go back to Codex, fix the cause, then ask for the switch again.",
                            error.message.trim_end_matches('.')
                        ))
                        .unsent(UnsentCause::HistoryUnavailable));
                    }
                }
                // The caller gets the fixed code's words, as the transcript
                // does; log only the class, never a provider diagnostic.
                let mut refusal = if preserves_old_row {
                    preflight_handoff_refusal(id, &error, code)
                } else {
                    super::handoff::handoff_refusal(&error, code)
                };
                refusal.harness_open = preserves_old_row && error.harness_open;
                Err(refusal)
            }
            // The way back or the rollback after a failed handoff: fixed
            // words as well; the harness's text stays out of the reply and
            // the log.
            (Err(error), None) if way_back || rolled_back => {
                let code = super::handoff::failure_code(&error, false);
                Err(preflight_handoff_refusal(id, &error, code))
            }
            (opened, _) => opened,
        }
    }

    /// Sends `make` to the live session `id`; a session without an actor
    /// cannot take it.
    pub(super) async fn live_command<T>(
        &self,
        id: SessionId,
        what: &str,
        admission: Option<(&Reach, &Caller)>,
        make: impl FnOnce(tokio::sync::oneshot::Sender<Result<T, CallError>>) -> Command,
    ) -> ServiceResult<T> {
        match self.index.get(id) {
            Some(Slot::Live(live)) => {
                if let Some((reach, caller)) = admission {
                    let auth = reach.authority(caller).await;
                    check_target(self, &auth, id, Some(&live)).await?;
                }
                live.call(make).await.map_err(|e| e.into_service(id))
            }
            Some(Slot::Opening(_)) => Err(ServiceError::conflict(format!(
                "session {id} is starting; cannot {what} yet"
            ))
            .not_sent()),
            None => {
                let session = self.get_session(id).await.map_err(ServiceError::not_sent)?;
                Err(ServiceError::conflict(format!(
                    "session {id} is {}; cannot {what}",
                    kind_of(&session.state)
                ))
                .not_sent())
            }
        }
    }

    /// The source names who answered, for a text that goes to the chat. The
    /// guard of an agent is asked where the session takes the answer.
    pub(super) async fn respond(
        self: &Arc<Self>,
        id: SessionId,
        request: RequestId,
        decision: Decision,
        answer: (
            Option<SentSource>,
            OpenOrigin,
            Option<super::resume::AnswerGuard<'_>>,
        ),
    ) -> ServiceResult<()> {
        let row = self.get_session(id).await?;
        let kept = row.pending_plan.filter(|p| p.request == request);
        let recorded = kept.is_some_and(|p| p.implementing.is_some());
        #[cfg(test)]
        self.respond_gate.pause(id).await;
        let live = self.index.live(id).is_some();
        // An in-place claim that a crash left on a session that is not live
        //: answered like a record (a live actor settles its
        // own claim, so a live answer goes to it).
        let claimed = !live && kept.is_some_and(|p| p.claim.is_some());
        // An approved plan waits for an open to implement it.
        if recorded || claimed {
            if live {
                // That open is under way: it owns the plan.
                return Err(ServiceError::conflict(
                    "already implementing: the plan was approved, and the agent is starting to implement it",
                ));
            }
            // Nothing may be opening it (the answering call is gone, or its
            // open failed): another Implement opens it, and that open
            // implements it once. Keeping planning or dismissing it drops the
            // approval (see `answer_kept_plan`).
            let decision = vet_plan_answer(decision)?;
            if plan::read(&decision) == PlanAnswer::Implement {
                self.check_harness_launch(&row.harness, answer.1)?;
                // A crash left an in-place claim: this answer is the retry on
                // purpose.
                if let Some(claim) = kept.and_then(|p| p.claim) {
                    self.retry_in_place(id, request, claim.attempt).await?;
                    return self
                        .open_to_implement(id, request, claim.attempt, answer.1)
                        .await;
                }
                let attempt = kept.and_then(|p| p.implementing).map_or(0, |i| i.attempt);
                return self.open_to_implement(id, request, attempt, answer.1).await;
            }
            return self
                .answer_kept_plan(id, request, decision, true, answer)
                .await;
        }
        // A proposed plan outlives its session's process: the one a parked or
        // stopped session keeps is answered here (see `answer_kept_plan`).
        if !live && kept.is_some() {
            return self
                .answer_kept_plan(id, request, decision, false, answer)
                .await;
        }
        let answer = (answer.0, answer.1, answer.2.map(|(guard, _)| guard));
        self.respond_live(id, request, decision, answer).await
    }

    /// Answers an approval of a live session. An Implement answer that the
    /// agent cannot carry out in place (it cannot leave plan mode, or its
    /// turn needs a restart) is recorded on the row, and the actor parks
    /// itself. This then opens the session, and that open
    /// implements the plan. Any later open would do the same: the record,
    /// not this call, owns the implementation.
    async fn respond_live(
        self: &Arc<Self>,
        id: SessionId,
        request: RequestId,
        decision: Decision,
        (source, origin, guard): (Option<SentSource>, OpenOrigin, Option<SendGuard>),
    ) -> ServiceResult<()> {
        let recorded = self
            .live_command(id, "respond to an approval", None, |reply| {
                Command::Respond(Box::new(RespondCmd {
                    request,
                    decision,
                    source,
                    origin,
                    guard,
                    reply,
                }))
            })
            .await?;
        #[cfg(test)]
        self.answered_gate.pause(id).await;
        // Answered for good (implemented in place, kept planning, or another
        // approval): done. An attempt recorded for an open is reported from
        // that attempt.
        let Some(attempt) = recorded else {
            return Ok(());
        };
        self.open_to_implement(id, request, attempt, origin).await
    }

    /// Opens a session whose actor recorded an approved plan and parked
    /// itself, so the open implements it. Nothing to do when the answer
    /// implemented at once, or another open already did it.
    async fn open_to_implement(
        self: &Arc<Self>,
        id: SessionId,
        request: RequestId,
        attempt: u64,
        origin: OpenOrigin,
    ) -> ServiceResult<()> {
        let deadline = Instant::now() + ATTEMPT_WAIT;
        let wait = self.wait_for_attempt(id, request, attempt, origin);
        #[cfg(not(test))]
        let waited = tokio::time::timeout_at(deadline, wait).await;
        #[cfg(test)]
        let waited = if IGNORE_IMPLEMENT_DEADLINE.try_with(|()| ()).is_ok() {
            Ok(wait.await)
        } else {
            tokio::time::timeout_at(deadline, wait).await
        };
        // An outcome noted as the wait ended counts, whatever stopped it.
        if let Some(outcome) = self.attempt_outcome(id, attempt) {
            return attempt_report(outcome, attempt);
        }
        match waited {
            Ok(Ok(outcome)) => attempt_report(outcome, attempt),
            Ok(Err(failure)) => Err(attempt_pending(attempt, Some(&failure))),
            Err(_) => Err(attempt_pending(
                attempt,
                Some(&WaitFailure::bare(WaitCause::Timeout)),
            )),
        }
    }

    /// Waits for attempt `attempt` to end, and gives its outcome
    ///. `open_to_implement` bounds the whole wait, the open
    /// included, by `ATTEMPT_WAIT`. The outcome comes only from the
    /// attempt's own note, never from the plan's state now, which another
    /// attempt can change.
    ///
    /// The wait first lets the actor that recorded the attempt park. Whoever
    /// opens the session then ends the attempt; this call opens it if nobody
    /// has. An open ends a recorded attempt in `Actor::begin`, before its
    /// actor takes commands: a command answered by the actor (a flush) is
    /// the barrier. A person's stop after the answer wins: the session is
    /// not opened, and the record stays.
    async fn wait_for_attempt(
        self: &Arc<Self>,
        id: SessionId,
        request: RequestId,
        attempt: u64,
        origin: OpenOrigin,
    ) -> Result<super::env::AttemptOutcome, WaitFailure> {
        let failed = |e: ServiceError| WaitFailure::from_error(id, attempt, &e);
        let recorded = |row: &Session| {
            row.pending_plan.is_some_and(|p| {
                p.request == request && p.implementing.is_some_and(|i| i.attempt == attempt)
            })
        };
        let open = loop {
            if let Some(outcome) = self.attempt_outcome(id, attempt) {
                return Ok(outcome);
            }
            let row = self.get_session(id).await.map_err(failed)?;
            if !recorded(&row) {
                // Ended or dropped elsewhere: its outcome is noted.
                break false;
            }
            if self.index.live(id).is_none() {
                match row.state {
                    SessionState::Parked => break true,
                    SessionState::Stopped => {
                        return Err(failed(ServiceError::conflict(format!(
                            "session {id} was stopped"
                        ))));
                    }
                    // Only a person's Resume opens a failed session: no open can end
                    // the attempt, so the answer does not wait for one
                    //.
                    SessionState::Failed { reason } => {
                        return Err(failed(ServiceError::conflict(format!(
                            "session {id} failed ({reason}); only a person can resume it"
                        ))));
                    }
                    _ => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        if open {
            #[cfg(test)]
            self.implement_gate.pause(id).await;
            if recorded(&self.get_session(id).await.map_err(failed)?) {
                // In a task of its own, so that the open goes on (and ends
                // the attempt) when the wait stops at its deadline. A stop
                // since the check above refuses it (`open_parked`).
                let env = Arc::clone(self);
                let opening = tokio::spawn(async move {
                    #[cfg(test)]
                    {
                        env.implement_open_gate.pause(id).await;
                        if env.fail_implement_open.take(id) {
                            return Err(ServiceError::internal(
                                "the session did not open:\n\u{1b}[31m a long tail follows "
                                    .to_owned()
                                    + &"x".repeat(300)
                                    + " TAIL",
                            ));
                        }
                        assert!(!env.panic_implement_open.take(id), "secret panic payload");
                    }
                    env.open_parked(
                        id,
                        OpenRequest::new(
                            &Wait::Until(Instant::now() + RESUME_TO_ANSWER),
                            &CancellationToken::new(),
                            origin,
                        ),
                    )
                    .await
                });
                match opening.await {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => return Err(failed(e)),
                    Err(e) => {
                        // A panic's payload is never shown: only its code.
                        tracing::debug!(session = %id, attempt, error = %e, "an implement open stopped");
                        return Err(WaitFailure::bare(if e.is_panic() {
                            WaitCause::Panic
                        } else {
                            WaitCause::OpenFailed
                        }));
                    }
                }
            }
        }
        let mut crossed = false;
        loop {
            if let Some(outcome) = self.attempt_outcome(id, attempt) {
                return Ok(outcome);
            }
            if !crossed && let Some(Slot::Live(live)) = self.index.get(id) {
                #[cfg(test)]
                self.barrier_gate.pause(id).await;
                match live
                    .call(|reply| Command::Flush {
                        reply,
                        scope: super::actor::FlushScope::Accounts,
                    })
                    .await
                {
                    Err(CallError::Rejected(e) | CallError::Busy(e)) => {
                        return Err(WaitFailure {
                            cause: WaitCause::ResumeRefused,
                            ..failed(e)
                        });
                    }
                    // Past its startup, or ended (its last act was a durable
                    // write): an attempt it ended is noted.
                    _ => crossed = true,
                }
                continue;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Answers the plan a session that is not live keeps. Implementing
    /// brings the session back (its actor offers the plan again under the
    /// same id) and implements it there. Feedback is sent as the person's
    /// message, which resumes the session; its actor settles the plan as kept
    /// planning once that message's turn has started (it is not offered
    /// again first). An agent's first feedback takes the way of implementing,
    /// unless a handoff is pending. Keeping planning without feedback, or a
    /// dismissal, settles it on the row without starting the agent, so a
    /// session that cannot come back can still be cleared.
    async fn answer_kept_plan(
        self: &Arc<Self>,
        id: SessionId,
        request: RequestId,
        decision: Decision,
        saw_record: bool,
        (source, origin, guard): (
            Option<SentSource>,
            OpenOrigin,
            Option<super::resume::AnswerGuard<'_>>,
        ),
    ) -> ServiceResult<()> {
        let (guard, authority) = guard.unzip();
        let decision = vet_plan_answer(decision)?;
        // The first text of an agent goes the way of a yes: the open is compared, and then
        // the running session takes the answer. Only a message applies a pending handoff.
        let row = self.get_session(id).await?;
        let handoff = row.handoff.is_some_and(|h| h.pending.is_some());
        let first = authority.is_some() && !saw_record && !handoff;
        let read = match plan::read(&decision) {
            PlanAnswer::KeepPlanning { feedback: Some(_) } if first => PlanAnswer::Implement,
            read => read,
        };
        match read {
            PlanAnswer::Implement => {
                // A person's answer: their lane, with its deadline.
                Box::pin(self.resume_session(
                    id,
                    StopScope::Session,
                    OpenRequest::new(
                        &Wait::Until(Instant::now() + RESUME_TO_ANSWER),
                        &CancellationToken::new(),
                        origin,
                    ),
                    authority,
                ))
                .await?;
                // A pooled agent restarts once more, in the mode it
                // implements in (see `respond_live`).
                self.respond_live(id, request, decision, (source, origin, guard))
                    .await
            }
            // Feedback is the person's message: sent like any (it resumes the
            // session, whose actor settles the plan as kept planning once the
            // message's turn has started). Nothing is cleared first, so a
            // send that fails loses neither.
            PlanAnswer::KeepPlanning {
                feedback: Some(text),
            } => {
                self.check_harness_launch(&self.get_session(id).await?.harness, origin)?;
                // An approved plan would be implemented by the open this
                // message makes: drop its record first (under the claim).
                if saw_record {
                    self.drop_kept_implement(id, request).await?;
                }
                Box::pin(self.send_turn_inner(
                    id,
                    answer_input(text, origin, source),
                    Provenance::Human,
                    OpenRequest::new(
                        &Wait::Until(Instant::now() + RESUME_TO_ANSWER),
                        &CancellationToken::new(),
                        origin,
                    ),
                    None,
                    TurnPlan {
                        send: Some(super::Waits(None)),
                        guard: guard.filter(|_| !saw_record),
                        ..TurnPlan::default()
                    },
                ))
                .await
                .map(|_| ())
            }
            PlanAnswer::KeepPlanning { feedback: None } => self
                .settle_kept_answer(id, request, decision, saw_record)
                .await
                .map(|_| ()),
            PlanAnswer::Withdrawn => self
                .settle_kept_answer(id, request, Decision::Cancelled, saw_record)
                .await
                .map(|_| ()),
        }
    }

    /// A person's answer that settles a kept plan. Under the claim, an
    /// approved plan's record the answer did not see (written after it read
    /// the row) wins: the answer is refused. One it saw goes with the plan,
    /// and plan mode comes back if implementing had left it.
    async fn settle_kept_answer(
        self: &Arc<Self>,
        id: SessionId,
        request: RequestId,
        decision: Decision,
        saw_record: bool,
    ) -> ServiceResult<bool> {
        self.settle_kept(
            id,
            Some(request),
            decision,
            None,
            self.claim_cold(id, "answer the plan again").await?,
            Some(saw_record),
        )
        .await
    }

    /// Drops the record of an approved plan the answer saw, keeping the plan
    /// offered (and plan mode back, if implementing had left it). Refused
    /// only when the session is live (it was resumed meanwhile). Any record
    /// of this request is dropped, also one written after the answer read
    /// the row: `saw_record` (see `answer_kept_plan`) cannot tell a later
    /// record of the same request from the one the answer saw.
    async fn drop_kept_implement(
        self: &Arc<Self>,
        id: SessionId,
        request: RequestId,
    ) -> ServiceResult<()> {
        let _claim = self.claim(id).map_err(|_| {
            ServiceError::conflict(format!(
                "session {id} was resumed meanwhile; answer the plan again"
            ))
        })?;
        let mut row = self.load(id).await?;
        let Some(pending) = row.pending_plan.filter(|p| p.request == request) else {
            return Ok(());
        };
        let Some((implement, outcome)) = super::actor::kept_record(&row) else {
            return Ok(());
        };
        row.pending_plan = Some(fleet_core::plan::PendingPlan {
            implementing: None,
            claim: None,
            ..pending
        });
        let before = row.permission_mode;
        if implement.from_plan {
            row.set_permission_mode(fleet_core::model::PermissionMode::Plan);
            row.mode_before_plan = implement.before;
        }
        // In progress until the write is done, as for any cold mode change.
        let lowering = self.cold_lowering(before, row.permission_mode)?;
        if lowering.is_some() {
            self.jobs.revoke(id);
            self.jobs.stop(id).await;
        }
        self.store()
            .write(WriteCmd::UpsertSession(row.clone()))
            .await?;
        drop(lowering);
        self.bus().publish(EventBody::SessionUpserted(row.clone()));
        self.end_cold_attempt(&row, implement.attempt, outcome)
            .await
    }

    /// Ends attempt `attempt` of a session that is not live, whose record
    /// was dropped, with `outcome` (see `actor::kept_record`): notes it for
    /// the answers that wait for it, and emits the notice that names it,
    /// numbered above everything the session published before.
    pub(super) async fn end_cold_attempt(
        self: &Arc<Self>,
        row: &Session,
        attempt: u64,
        outcome: super::env::AttemptOutcome,
    ) -> ServiceResult<()> {
        let id = row.id;
        self.note_attempt(id, attempt, outcome);
        let floor = self
            .store()
            .read(move |conn| fleet_store::sessions::event_seq_floor(conn, id))
            .await?;
        let mut emitter = Emitter::seeded(
            self.bus().clone(),
            id,
            row.project_id,
            floor,
            Timestamp::now(),
        );
        emitter.emit(EventKind::Notice {
            notice: super::env::attempt_notice(outcome, attempt),
        });
        self.store()
            .write(WriteCmd::SetSessionEventSeq {
                session: id,
                seq: emitter.seq(),
            })
            .await?;
        Ok(())
    }

    /// Settles the plan a session that is not live keeps (the one asked by
    /// `request`, or any): clears `Session.pending_plan` and announces the
    /// request resolved with `decision`, then `notice` when given. `false`
    /// when the row keeps no such plan. `retry` says what to do when the
    /// session came back meanwhile.
    pub(super) async fn settle_kept_plan_or(
        self: &Arc<Self>,
        id: SessionId,
        request: Option<RequestId>,
        decision: Decision,
        notice: Option<Notice>,
        retry: &str,
    ) -> ServiceResult<bool> {
        let claim = self.claim_cold(id, retry).await?;
        self.settle_kept(id, request, decision, notice, claim, None)
            .await
    }

    /// The cold settle. `answer` is set for a person's answer to the plan
    /// (whether it saw an approved plan's record); `None` is cleanup (a
    /// closed tab), which settles whatever the row keeps.
    /// Claims the row of session `id`, which is not live, waiting out an
    /// open or a close in progress, as an edit does. Refused when the
    /// session was resumed meanwhile (`retry` says what to do then).
    pub(super) async fn claim_cold(
        self: &Arc<Self>,
        id: SessionId,
        retry: &str,
    ) -> ServiceResult<Claim> {
        let deadline = Instant::now() + SETTLE_WAIT;
        loop {
            let changed = self.index.slot_changed();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self.claim(id) {
                Ok(claim) => return Ok(claim),
                Err(Slot::Live(_)) => {
                    return Err(ServiceError::conflict(format!(
                        "session {id} was resumed meanwhile; {retry}"
                    )));
                }
                Err(_) => {}
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return Err(ServiceError::conflict(format!(
                    "session {id} is still starting or stopping; try again"
                )));
            }
        }
    }

    /// A person's Implement answer to an in-place claim that a crash left
    /// is the retry on purpose: under the row's claim, the
    /// claim of attempt `attempt` becomes an ordinary record, so the open
    /// implements it. A row changed meanwhile is left as it is.
    async fn retry_in_place(
        self: &Arc<Self>,
        id: SessionId,
        request: RequestId,
        attempt: u64,
    ) -> ServiceResult<()> {
        let _claim = self.claim_cold(id, "answer the plan again").await?;
        let mut row = self.load(id).await?;
        let Some(pending) = row.pending_plan.filter(|p| p.request == request) else {
            return Ok(());
        };
        let Some(claim) = pending.claim.filter(|c| c.attempt == attempt) else {
            return Ok(());
        };
        row.pending_plan = Some(fleet_core::plan::PendingPlan {
            implementing: Some(claim),
            claim: None,
            ..pending
        });
        self.store()
            .write(WriteCmd::UpsertSession(row.clone()))
            .await?;
        self.bus().publish(EventBody::SessionUpserted(row));
        Ok(())
    }

    pub(super) async fn settle_kept(
        self: &Arc<Self>,
        id: SessionId,
        request: Option<RequestId>,
        decision: Decision,
        notice: Option<Notice>,
        _claim: Claim,
        answer: Option<bool>,
    ) -> ServiceResult<bool> {
        let mut row = self.load(id).await?;
        let Some(pending) = row
            .pending_plan
            .filter(|p| request.is_none_or(|r| p.request == r))
        else {
            return Ok(false);
        };
        let mut dropped = None;
        let before = row.permission_mode;
        if let Some((implement, outcome)) = super::actor::kept_record(&row) {
            // A record written after the answer read the row wins over it.
            if answer == Some(false) {
                return Err(ServiceError::conflict(
                    "already implementing: the plan was approved meanwhile",
                ));
            }
            if implement.from_plan {
                row.set_permission_mode(fleet_core::model::PermissionMode::Plan);
                row.mode_before_plan = implement.before;
            }
            dropped = Some((implement.attempt, outcome));
        }
        row.pending_plan = None;
        // In progress until the write is done, as for any cold mode change.
        let lowering = self.cold_lowering(before, row.permission_mode)?;
        if lowering.is_some() {
            self.jobs.revoke(id);
            self.jobs.stop(id).await;
        }
        self.store()
            .write(WriteCmd::UpsertSession(row.clone()))
            .await?;
        drop(lowering);
        // Numbered above everything the session published before, and
        // recorded, so whoever opens it next numbers above these.
        let floor = self
            .store()
            .read(move |conn| fleet_store::sessions::event_seq_floor(conn, id))
            .await?;
        let mut emitter = Emitter::seeded(
            self.bus().clone(),
            id,
            row.project_id,
            floor,
            Timestamp::now(),
        );
        emitter.emit(EventKind::ApprovalResolved {
            request: pending.request,
            decision,
        });
        // The dropped record's attempt ends without an open.
        if let Some((attempt, outcome)) = dropped {
            self.note_attempt(id, attempt, outcome);
            emitter.emit(EventKind::Notice {
                notice: super::env::attempt_notice(outcome, attempt),
            });
        }
        if let Some(notice) = notice {
            emitter.emit(EventKind::Notice { notice });
        }
        self.store()
            .write(WriteCmd::SetSessionEventSeq {
                session: id,
                seq: emitter.seq(),
            })
            .await?;
        self.bus().publish(EventBody::SessionUpserted(row));
        Ok(true)
    }

    /// The request offering the proposed plan `pending` of session `id`
    /// again, read from its transcript item; `None` when the item is gone or
    /// holds no plan.
    pub(super) async fn plan_request(
        &self,
        id: SessionId,
        pending: PendingPlan,
    ) -> Option<ApprovalRequest> {
        let row = self
            .store()
            .read(move |conn| fleet_store::items::get(conn, id, pending.item))
            .await;
        match row {
            Ok(Some(row)) => match &row.item.body {
                ItemBody::Plan {
                    markdown: Some(plan),
                    ..
                } => Some(pending.request(plan)),
                // A `<proposed_plan>` block of an agent message (Codex that
                // did not make a plan item of it).
                ItemBody::Message { content, .. } => content.iter().find_map(|block| match block {
                    ContentBlock::Text { text } => fleet_core::plan::extract_proposed_plan(text)
                        .map(|plan| pending.request(plan)),
                    _ => None,
                }),
                _ => None,
            },
            Ok(None) => None,
            Err(e) => {
                tracing::warn!(session = %id, error = %e, "reading a proposed plan failed");
                None
            }
        }
    }

    /// Parks a session. Live: must be idle, parkable and resumable. Already
    /// parked: a no-op.
    pub(super) async fn park(
        self: &Arc<Self>,
        id: SessionId,
        policy: ClosePolicy,
        expected: Option<&super::index::Generation>,
    ) -> ServiceResult<()> {
        self.close_session(
            id,
            CloseMode::Park,
            policy,
            false,
            None,
            None,
            expected.map(|generation| (generation, None)),
        )
        .await
        .map(drop)
    }

    /// Stops a session from any state. Only this session: its children (if
    /// any) are untouched (see `tree` for the explicit tree stop).
    pub(super) async fn stop(self: &Arc<Self>, id: SessionId) -> ServiceResult<()> {
        self.stop_with_admission(id, None).await
    }

    pub(super) async fn stop_with_admission(
        self: &Arc<Self>,
        id: SessionId,
        admission: Option<(&Reach, &Caller)>,
    ) -> ServiceResult<()> {
        self.close_session(
            id,
            CloseMode::Stop,
            ClosePolicy::Stop,
            false,
            None,
            admission,
            None,
        )
        .await
        .map(drop)
    }

    /// Compares in the close itself. After a refusal the next round compares again and says why.
    pub(super) fn recheck(self: &Arc<Self>, auth: &CallerAuthority, live: &Arc<Live>) -> ParkGuard {
        let all = Arc::new((Arc::clone(self), auth.clone(), Arc::clone(live)));
        let reach: Option<SendGuard> = Some(Arc::new(move || {
            let all = Arc::clone(&all);
            Box::pin(async move { check_target(&all.0, &all.1, all.2.id, Some(&all.2)).await })
        }));
        ParkGuard {
            reach,
            dispatch_fence: None,
            chosen: None,
        }
    }

    /// Stops a session because an ancestor was stopped: it is told so with an
    /// `ancestor_stopped` notice first, and a session that is still opening
    /// is waited for instead of refused.
    pub(super) async fn stop_as_descendant(
        self: &Arc<Self>,
        id: SessionId,
        stopping: Arc<tree::TreeStop>,
        auth: Option<&CallerAuthority>,
    ) -> ServiceResult<()> {
        if let Some(auth) = auth {
            let live = self.index.live(id);
            check_target(self, auth, id, live.as_deref()).await?;
        }
        self.close_session(
            id,
            CloseMode::Stop,
            ClosePolicy::Stop,
            true,
            Some(stopping),
            None,
            None,
        )
        .await
        .map(drop)
    }

    /// Reads a session row from the store.
    pub(super) async fn load(&self, id: SessionId) -> ServiceResult<Session> {
        self.store()
            .read(move |conn| fleet_store::sessions::get(conn, id))
            .await?
            .ok_or_else(|| ServiceError::not_found(id))
    }
}

pub(super) fn foreign_acp_identity(session: &Session, adapter: Option<&str>) -> bool {
    session.harness.kind == HarnessKind::Acp
        && adapter.is_some_and(|adapter| {
            NativeKey::for_ref(&session.native, None)
                .is_some_and(|key| key.namespace.agent != adapter)
        })
}

pub(super) fn handoff_cwd_refusal(kind: std::io::ErrorKind) -> ServiceError {
    match kind {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory => {
            ServiceError::conflict("the working directory no longer exists")
        }
        _ => ServiceError::unavailable("the working directory could not be checked; retry"),
    }
    .not_sent()
}

/// Whether the working directory still exists. Only definite absence or a
/// path through a file are final; other errors advise a retry.
pub(super) async fn cwd_exists(session: &Session, applying_handoff: bool) -> ServiceResult<()> {
    let gone = || {
        Err(if applying_handoff {
            handoff_cwd_refusal(std::io::ErrorKind::NotFound)
        } else {
            ServiceError::conflict(format!(
                "working directory {} of session {} no longer exists",
                session.cwd.display(),
                session.id
            ))
        })
    };
    #[cfg(windows)]
    let exists = crate::projects::canonicalize_any_local(session.cwd.clone()).await;
    #[cfg(not(windows))]
    let exists = tokio::fs::try_exists(&session.cwd).await;
    match exists {
        Ok(true) => Ok(()),
        Ok(false) => gone(),
        Err(error) if applying_handoff => Err(handoff_cwd_refusal(error.kind())),
        Err(error) if error.kind() == std::io::ErrorKind::NotADirectory => gone(),
        #[cfg(windows)]
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => gone(),
        #[cfg(windows)]
        Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => Err(ServiceError::invalid(
            format!("working directory {}: {e}", session.cwd.display()),
        )),
        Err(error) => Err(ServiceError::unavailable(format!(
            "working directory {} of session {} could not be checked ({error}); try again",
            session.cwd.display(),
            session.id
        ))),
    }
}
