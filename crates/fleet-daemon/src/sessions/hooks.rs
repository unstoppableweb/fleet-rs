//! Hooks through which the delegation broker observes and shapes sessions.
//!
//! The session manager knows nothing about delegation. A service that needs
//! to (the broker) registers one [`SessionHooks`] with
//! [`SessionManager::set_hooks`](super::SessionManager::set_hooks); the
//! actors call it at the few points that matter:
//!
//! | hook | when |
//! |---|---|
//! | [`SessionHooks::opened`] | a harness is about to be opened (new or resumed): inject tools, pin |
//! | [`SessionHooks::open_failed`] | the harness `opened` was called for failed to open |
//! | [`SessionHooks::mail_ended`] | that failure is saved, and the session is `Stopped` or `Failed` |
//! | [`SessionHooks::turn_started`] | a delegate turn starts, including an unsolicited harness follow-up |
//! | [`SessionHooks::turn_ended`] | a turn ended and the session is `Idle` again (committed) |
//! | [`SessionHooks::session_ended`] | a live session left the live set (`Parked`/`Stopped`/`Failed`), or a cold one was stopped |
//! | [`SessionHooks::session_resumed`] | a `stopped` session is being reopened, or a `parked` one opened without a turn; awaited, so what was held for it is in place before the call that reopened it returns |
//! | [`SessionHooks::settle_stopped_reopen`] | before publishing a stopped session's reopened row or actor; awaited so the old run can settle first |
//! | [`SessionHooks::reopen_ended`] | that reopen is over (it succeeded, failed, or its caller went away) |
//! | [`SessionHooks::claim_released`] | an open is over and its actor is ready, or an open failed, or the edit of a cold session is over |
//! | [`SessionHooks::check_begins_again`] | before an actor ends the wait of its session: did an event meet the check of the hour? |
//! | [`SessionHooks::prepare_turn`] | before a turn is sent to a session: may prepend held input |
//! | [`SessionHooks::tree_stopping`] | a tree stop found its subtree, before anything is stopped |
//! | [`SessionHooks::user_echoed`] | the running turn's harness echoed a user message (a steer it took, or the turn's own input) |
//! | [`SessionHooks::native_wait_started`] | the running turn entered its harness's native wait ([`NATIVE_WAIT_TOOL`](fleet_core::event::NATIVE_WAIT_TOOL)) |
//! | [`SessionHooks::in_delegation_run`] | a delegate's turn failed on a usage limit: is it part of an active run (whose failure the parent hears of)? |
//!
//! # Contract
//!
//! Hooks run on the session actors' tasks (or on the caller's, for
//! `prepare_turn` and `session_resumed`), so they must **not block or await**
//! on an actor: they do a bounded amount of synchronous bookkeeping and hand
//! the real work to their own tasks. In particular they must never wait for an
//! actor, or an actor waiting on the hook could deadlock against the broker
//! waiting on that actor. `session_resumed` and `settle_stopped_reopen` run
//! before the actor and may await the store: the reopen needs their results
//! before it goes on. Per session the calls
//! arrive in order (`turn_ended` before the `session_ended` that follows it).

use std::sync::Arc;

use fleet_core::event::{TurnInput, TurnOutcome};
use fleet_core::model::{Session, SessionState, UsageLimitKind};
use fleet_core::{Capabilities, EndpointId, ItemId, SessionId, Timestamp, TurnId};
use fleet_harness::InjectedTools;
use futures::future::BoxFuture;

/// What a hook grants a session that is about to be opened.
#[derive(Debug, Default)]
pub struct OpenGrant {
    /// Fleet tools to inject (`None` = the agent gets none).
    pub tools: Option<InjectedTools>,
    /// Reasons the hook wants this session kept in memory (a top-level
    /// session waiting for its delegates, a completion notice still to be
    /// delivered): while above zero the session is never evicted or
    /// idle-parked (an explicit park still works). Zero for a delegate: it is
    /// resumed when something must be delivered to it.
    pub pinned: u32,
}

/// The evidence behind a turn's transcript end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnEndSource {
    Provider,
    ReportPark,
    AdapterLocal,
    DefinitelyUnsent,
}

/// The answer of a turn that completed with one.
pub(crate) type Answer = Option<ItemId>;

/// A turn that ended.
#[derive(Debug, Clone)]
pub struct TurnEnd {
    /// The session whose turn ended (now `Idle`).
    pub session: SessionId,
    /// The endpoint assigned to the turn when it ended.
    pub endpoint: Option<EndpointId>,
    /// Its delegating parent, if any.
    pub parent: Option<SessionId>,
    /// The turn.
    pub turn: TurnId,
    /// How it ended.
    pub outcome: TurnOutcome,
    pub(crate) retry: bool,
    /// A local transcript end does not prove the provider stopped.
    pub source: TurnEndSource,
    pub(crate) owned: Option<OwnedEnd>,
    /// The last non-empty assistant message of the turn: the answer.
    pub final_message: Option<ItemId>,
    /// The session is being closed (stopped, parked): the turn was cut short
    /// by that, and a `session_ended` follows with the reason.
    pub closing: bool,
    /// A confirmed harness end while closing an unresolved report wait.
    pub report_wait_close: bool,
    /// Background tasks were live when this turn ended (before a later clear).
    pub background: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OwnedEnd {
    pub(crate) key: fleet_store::broker_delivery::InputOwner,
    pub(crate) turn: fleet_store::broker_delivery::TurnStamp,
    pub(crate) evidence: fleet_store::broker_delivery::EndEvidence,
}

/// A live session that ended, or a cold one that was stopped.
#[derive(Debug, Clone)]
pub struct SessionEnd {
    /// The session.
    pub session: SessionId,
    /// Its delegating parent, if any.
    pub parent: Option<SessionId>,
    /// `Parked`, `Stopped` or `Failed`.
    pub state: SessionState,
    /// Stopped because an ancestor was stopped (a tree stop).
    pub ancestor: bool,
    /// A turn was cut short by the end (it never reported `turn_ended`).
    pub turn_cut: bool,
    /// That turn was a restart continuation, which recovery does not repeat.
    pub(crate) continued: bool,
    pub(crate) owned: Option<OwnedEnd>,
    pub(crate) unused: Option<Box<fleet_store::broker_delivery::InputOwner>>,
    pub(crate) writer_life: Option<(i64, i64)>,
}

/// Input held back for a session, claimed by [`SessionHooks::prepare_turn`]
/// until the turn it was prepended to is known to have started or not.
pub trait TurnClaim: Send {
    /// The queued mail prefix, when this turn carries mail.
    #[doc(hidden)]
    fn mail_claim(&self) -> Option<crate::broker::MailClaimHandle> {
        None
    }

    /// The mail attempt associated with this report or carrier input.
    #[doc(hidden)]
    fn set_mail_attempt(&mut self, _mail: Option<crate::broker::MailAttempt>) {}

    /// The exact slot owned by a broker wake, if this claim supplies it.
    fn reservation(&self) -> Option<crate::broker::ResumeAttempt> {
        None
    }

    /// Commits durable reports to this exact input before dispatch. Returns
    /// false when the claim has no durable reports and still needs a verdict.
    fn accept_before_dispatch<'claim>(
        &'claim mut self,
        _turn: fleet_core::TurnId,
        _input: &TurnInput,
        _cancel: &tokio_util::sync::CancellationToken,
        _attempt: Option<crate::broker::ResumeAttempt>,
        _deadline: Option<tokio::time::Instant>,
        _owner: Option<(
            fleet_store::broker_delivery::InputOwner,
            fleet_store::broker_delivery::InputConditions,
        )>,
    ) -> BoxFuture<'claim, crate::error::ServiceResult<bool>> {
        Box::pin(std::future::ready(Ok(false)))
    }

    /// For a start that the agent did not take: gives the lines of Fleet back (`true`: the agent
    /// refused it), and says if a report of a delegate was in it.
    fn unheard(&self) -> Option<Box<dyn FnOnce(bool) -> bool + Send + Sync>> {
        None
    }

    /// Tells the senders of the mail in this input that it is lost (`true`: it may have arrived).
    fn riders(&self) -> Option<Box<dyn FnOnce(bool) + Send + Sync>> {
        None
    }

    /// The turn started: the held input was delivered.
    fn commit(self: Box<Self>);
    /// The turn did not start: hand the held input back.
    fn undo(self: Box<Self>);
    /// The provider refused this prompt. Hold restored mail for a new send.
    fn provider_refused(self: Box<Self>);
    /// Retire the mail prefix when the provider may have received it.
    fn retire_unknown_mail(self: Box<Self>, wake_tail: bool);
}

#[derive(Clone)]
pub(super) struct PendingTurnClaim {
    state: Arc<PendingTurnClaimState>,
    cancel: tokio_util::sync::CancellationToken,
}

struct PendingTurnClaimState {
    claim: parking_lot::Mutex<Option<Box<dyn TurnClaim>>>,
    may_run: std::sync::atomic::AtomicBool,
}

impl PendingTurnClaim {
    pub(super) fn new(
        claim: Box<dyn TurnClaim>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> Self {
        Self {
            state: Arc::new(PendingTurnClaimState {
                claim: parking_lot::Mutex::new(Some(claim)),
                may_run: std::sync::atomic::AtomicBool::new(false),
            }),
            cancel,
        }
    }

    pub(super) fn mail_claim(&self) -> Option<crate::broker::MailClaimHandle> {
        self.state.claim.lock().as_ref()?.mail_claim()
    }

    pub(super) fn unheard(&self) -> Option<Box<dyn FnOnce(bool) -> bool + Send + Sync>> {
        self.state.claim.lock().as_ref()?.unheard()
    }

    pub(super) fn set_mail_attempt(&self, mail: crate::broker::MailAttempt) {
        if let Some(claim) = self.state.claim.lock().as_mut() {
            claim.set_mail_attempt(Some(mail));
        }
    }

    pub(super) async fn accept(
        &self,
        turn: fleet_core::TurnId,
        input: &TurnInput,
        attempt: Option<crate::broker::ResumeAttempt>,
        deadline: Option<tokio::time::Instant>,
        owner: Option<(
            fleet_store::broker_delivery::InputOwner,
            fleet_store::broker_delivery::InputConditions,
        )>,
    ) -> crate::error::ServiceResult<(Option<Box<dyn TurnClaim>>, bool)> {
        let claim = self.state.claim.lock().take();
        let Some(mut claim) = claim else {
            return Err(crate::error::ServiceError::conflict(
                "turn input no longer belongs to this attempt",
            ));
        };
        let committed = claim
            .accept_before_dispatch(turn, input, &self.cancel, attempt, deadline, owner)
            .await?;
        let pending = !committed || claim.mail_claim().is_some();
        Ok((pending.then_some(claim), committed))
    }

    pub(super) fn reservation(&self) -> Option<crate::broker::ResumeAttempt> {
        self.state.claim.lock().as_ref()?.reservation()
    }

    pub(super) fn set_may_run(&self, may_run: bool) {
        self.state
            .may_run
            .store(may_run, std::sync::atomic::Ordering::Release);
    }

    pub(super) fn may_run(&self) -> bool {
        self.state
            .may_run
            .load(std::sync::atomic::Ordering::Acquire)
    }
}

/// One reopen of a session, from [`SessionHooks::session_resumed`] to
/// [`SessionHooks::reopen_ended`]: unique within the process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReopenId(pub u64);

/// A reopen announced by [`SessionHooks::session_resumed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reopen {
    /// See [`ReopenId`].
    pub id: ReopenId,
    /// The row was `stopped` (otherwise `parked`).
    pub was_stopped: bool,
}

/// Whose turn [`SessionHooks::prepare_turn`] is preparing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnFrom {
    /// A person's message (`Provenance::Human`).
    Person,
    HeldPerson,
    /// Another agent's message (`Provenance::Agent`): a peer's
    /// `fleet_send_message`, or a delegate's follow-up from its parent.
    Agent {
        /// The recipient is a top-level session (a person's tab), not a
        /// delegate.
        top_level: bool,
    },
}

/// One independently authorized mail block riding another turn.
#[derive(Clone)]
pub struct TurnRider {
    /// The index of its own content block in the prepared input: a refusal
    /// removes that block (and its origin), never one with the same text.
    pub block: usize,
    /// Rechecked at the final harness boundary; refusal drops only this block.
    pub guard: crate::reach::SendGuard,
}

impl std::fmt::Debug for TurnRider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TurnRider").finish_non_exhaustive()
    }
}

/// A turn input ready to send.
pub struct PreparedTurn {
    pub refused_for_reports: bool,
    /// The input, with held input prepended.
    pub input: TurnInput,
    /// Present when held input was prepended.
    pub claim: Option<Box<dyn TurnClaim>>,
    /// Mail blocks that must be checked independently after any turn waits.
    pub riders: Vec<TurnRider>,
}

impl std::fmt::Debug for PreparedTurn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedTurn")
            .field("input", &self.input)
            .field("claimed", &self.claim.is_some())
            .field("riders", &self.riders.len())
            .finish_non_exhaustive()
    }
}

impl PreparedTurn {
    /// The input unchanged.
    #[must_use]
    pub fn unchanged(input: TurnInput) -> Self {
        Self {
            input,
            refused_for_reports: false,
            claim: None,
            riders: Vec::new(),
        }
    }
}

/// See the [module docs](self).
pub trait SessionHooks: Send + Sync + 'static {
    /// The agent of `session` is to read `text`: a message it sent is `lost`, or its job ended.
    fn told(&self, _session: SessionId, _text: String, _lost: bool) {}

    /// The agent of `parent` is to read `text` about its delegate, also in a run of its own.
    fn told_of_delegate(&self, _parent: SessionId, _text: String) {}

    /// Fleet stops: the chat of the sender gets `line` when the chats have closed.
    fn leave_line(&self, _sender_and_code: (SessionId, &'static str), _line: String) {}

    fn has_recovered_charge(&self, _session: SessionId) -> bool {
        false
    }

    fn writer_owns_input(&self) -> bool {
        false
    }

    /// A harness is about to be opened for `session`.
    fn opened(&self, session: &Session, caps: &Capabilities) -> OpenGrant;

    /// Installs the life of an actor before promotion.
    fn install_actor_life(
        &self,
        _session: SessionId,
        _reopen: Option<crate::broker::WriterReopen>,
    ) -> BoxFuture<'_, crate::error::ServiceResult<Option<fleet_store::broker_delivery::InputOwner>>>
    {
        Box::pin(std::future::ready(Ok(None)))
    }

    /// Re-arm durable broker reports after a rowless New becomes ready.
    fn fresh_actor_ready(&self, _session: SessionId) {}

    /// Fence delivery before the fresh actor is visible in the live index.
    fn prepare_fresh_actor_scan(
        &self,
        _session: SessionId,
        _owner: fleet_store::broker_delivery::InputOwner,
    ) {
    }

    /// Resume bounded scans abandoned before fetching the last report page.
    fn sweep_fresh_actor_reports<'a>(
        &'a self,
        _cursor: &'a mut Option<SessionId>,
    ) -> BoxFuture<'a, crate::error::ServiceResult<()>> {
        Box::pin(std::future::ready(Ok(())))
    }

    /// Commits the owner fence before the cold row or actor is reopened.
    fn begin_writer_reopen(
        &self,
        _session: SessionId,
    ) -> BoxFuture<'_, crate::error::ServiceResult<Option<crate::broker::WriterReopen>>> {
        Box::pin(std::future::ready(Ok(None)))
    }

    /// The harness [`SessionHooks::opened`] was called for could not be
    /// opened (it never became live, so no `session_ended` follows): release
    /// whatever `opened` granted.
    fn open_failed(&self, session: SessionId) {
        let _ = session;
    }

    /// Nothing takes the mail of the session: its open failed, and it is stopped or failed.
    fn mail_ended(&self, _session: SessionId) {}

    /// A turn started, including an unsolicited harness follow-up.
    fn turn_started(&self, session: SessionId, turn: fleet_core::TurnId, submitted: bool) {
        let _ = (session, turn, submitted);
    }

    /// The actor is about to dispatch this turn. A stale reservation refuses it.
    fn turn_submitting(
        &self,
        session: SessionId,
        turn: fleet_core::TurnId,
        attempt: Option<crate::broker::ResumeAttempt>,
    ) -> bool {
        let _ = (session, turn);
        attempt.is_none()
    }

    fn owned_turn_submitting(
        &self,
        _session: SessionId,
        _turn: fleet_core::TurnId,
        _owner: fleet_store::broker_delivery::InputOwner,
        _person: bool,
    ) {
    }

    fn uncharged_turn_committed(&self, _session: SessionId, _turn: fleet_core::TurnId) {}

    fn uncharged_turn_released(&self, _session: SessionId, _turn: fleet_core::TurnId, _wake: bool) {
    }

    fn provider_turn_ended(&self, _session: SessionId, _life: Option<(i64, i64)>, _: Answer) {}

    fn may_start_again(&self, _session: SessionId) {}

    fn start_refused(&self, _turn: TurnId) {}

    /// A turn without committed input was refused before submission.
    fn turn_refused(&self, session: SessionId, turn: fleet_core::TurnId) {
        let _ = (session, turn);
    }

    /// A turn ended.
    fn turn_ended(&self, event: TurnEnd);

    fn capacity_turn_ended(
        &self,
        event: TurnEnd,
        _harness: fleet_core::model::HarnessRef,
        _models: super::ModelEffort,
        _effort: Option<compact_str::CompactString>,
        _settings: (fleet_core::model::PermissionMode, fleet_core::SessionSpeed),
        _route: (Option<bool>, Option<u64>),
    ) {
        self.turn_ended(event);
    }

    fn cancel_delegate_retry(&self, _session: SessionId, _turn: TurnId) {}

    fn session_hidden(&self, _session: SessionId) {}

    fn background_reclaimed(&self, child: SessionId, parent: SessionId, _: crate::reach::Grant) {
        let _ = (child, parent);
    }

    /// A session ended.
    fn session_ended(&self, event: SessionEnd);

    /// Revoke the report route without releasing the turn.
    fn report_wait_exit(&self, session: SessionId, _parked: bool) {
        let _ = session;
    }

    /// Records a steer verdict before the actor publishes a matching end.
    fn report_steer_unresolved(
        &self,
        session: SessionId,
        turn: fleet_core::TurnId,
        reports: &[fleet_store::broker_delivery::GenerationId],
    ) {
        let _ = (session, turn, reports);
    }

    /// `session` is being reopened: a `stopped` one (`resume_session`, a
    /// tree resume, or a person's message to it), or a `parked` one that
    /// `resume_session` starts without a turn. Whatever was undeliverable
    /// while it was away is held for it now, until
    /// [`SessionHooks::reopen_ended`].
    ///
    /// The returned future completes once it is held. The caller awaits it
    /// while the row is still `stopped` (or `parked`) and before the session
    /// can be given a turn, so the turn that follows
    /// ([`SessionHooks::prepare_turn`]) always sees what was held: nothing
    /// is loaded in the background to race it.
    fn session_resumed(&self, session: SessionId, reopen: Reopen) -> BoxFuture<'_, ()> {
        let _ = (session, reopen);
        Box::pin(std::future::ready(()))
    }

    /// Confirms settlement of the stopped run before the new life can take turns.
    fn settle_stopped_reopen(
        &self,
        session: SessionId,
    ) -> BoxFuture<'_, crate::error::ServiceResult<()>> {
        let _ = session;
        Box::pin(std::future::ready(Ok(())))
    }

    /// A stop ends a reopen of the stopped `session` that still waits.
    fn reopen_stopped(&self, session: SessionId) {
        let _ = session;
    }

    /// The reopen [`SessionHooks::session_resumed`] was called for (`id`)
    /// is over: the session is live or `parked`, or the reopen failed or was
    /// abandoned. Called exactly once per `session_resumed` (also when the
    /// reopening future is dropped, even during `session_resumed` itself),
    /// on the reopening task, and never blocks.
    fn reopen_ended(&self, session: SessionId, id: ReopenId) {
        let _ = (session, id);
    }

    /// A turn is about to be sent to `session` on behalf of someone other
    /// than the hook's own delivery paths (`from` says whose it is).
    fn prepare_turn(
        &self,
        session: SessionId,
        input: TurnInput,
        from: TurnFrom,
        ceiling: fleet_core::model::PermissionMode,
    ) -> PreparedTurn {
        let _ = (session, from, ceiling);
        PreparedTurn::unchanged(input)
    }

    /// A tree stop is about to stop `sessions` (the named session and all its
    /// descendants known so far), all of them in the session tree rooted at
    /// `tree`. Called again for the sessions found by each re-walk. `stays` did not close:
    /// only the starts below it end.
    fn tree_stopping(&self, tree: SessionId, sessions: &[SessionId], stays: Option<SessionId>) {
        let _ = (tree, sessions, stays);
    }

    /// `session`'s running turn entered its harness's native wait for its
    /// own sub-agents, which no fleet notice ends (see
    /// [`SessionManager::in_native_wait`](super::SessionManager::in_native_wait)).
    fn native_wait_started(&self, session: SessionId) {
        let _ = session;
    }

    /// `session`'s running turn showed a user message whose first text block
    /// is `text`: what a harness echoes of the input it took, including a
    /// steer once the agent reads it. Called once per message.
    fn user_echoed(&self, session: SessionId, text: &str) {
        let _ = (session, text);
    }

    fn holds_followup(&self, _session: SessionId, _life: Option<(i64, i64)>) -> bool {
        false
    }

    /// Periodic Park: `None` for no exact wait, `Some(false)` to allow, `Some(true)` to refuse.
    fn protect_idle_wait(&self, _session: SessionId, _writer_life: (i64, i64)) -> Option<bool> {
        None
    }

    fn actor_unregistered(&self, _session: SessionId, _writer_life: (i64, i64)) {}

    /// An open is over, or the edit of a session that is not live.
    fn claim_released(&self, _session: SessionId) {}

    /// Whether an event met the check of the hour of `session`, so that it has to begin again.
    fn check_begins_again(&self, _session: SessionId) -> bool {
        false
    }

    /// Whether `session` is a delegate with an active delegation run: a
    /// turn of it that fails is reported to the parent, so the session gets
    /// no usage-limit resume of its own. A lookup; it must not block.
    fn in_delegation_run(&self, session: SessionId) -> bool {
        let _ = session;
        false
    }
}

/// Shared handle.
pub type SharedHooks = Arc<dyn SessionHooks>;

/// A turn that failed on a usage or rate limit (the harness said so with a
/// `rate_limited` error notice during it), unless it was a turn of an active
/// delegation run: the broker reports that one to the parent.
#[derive(Debug, Clone, Copy)]
pub struct UsageLimitHit {
    /// The session.
    pub session: SessionId,
    /// The turn that failed.
    pub turn: TurnId,
    /// Best reset estimate (Unix seconds), if known.
    pub resets_at: Option<i64>,
    /// Kind supported by the evidence for this turn.
    pub limit_kind: UsageLimitKind,
    /// The endpoint the turn used, not its last attributed account.
    pub endpoint: Option<EndpointId>,
    /// The durable stop identity this hit created.
    pub stop_at: Timestamp,
    /// The reset came from a short Retry-After for a rate limit.
    pub short_retry_after: bool,
}
