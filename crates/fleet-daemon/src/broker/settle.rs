//! Settling delegations: turn ends, session ends, cancellation, and the
//! startup recovery.
//!
//! A generation settles **exactly once**: [`Inner::settle`] removes (or
//! advances) the run under the state lock, and a second attempt finds nothing
//! to settle. Callers that must read the answer first (a turn end) mark the
//! run `settling` so that no other path settles it in between.
//! Before a change of the hour of a wait, its check or the look, run a model of all their orders.

use std::collections::{HashMap, HashSet};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::{Arc, Weak};
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::event::{Notice, Severity, TurnOutcome};
use fleet_core::model::{
    Delegation, DelegationPhase, DelegationResult, DelegationStatus, MAX_RESULT_EXCERPT, Session,
    SessionState,
};
use fleet_core::session_credential::cut_end;
use fleet_core::{Capabilities, ItemId, ReservationId, SessionId, Timestamp, TurnId};
use fleet_protocol::event::EventBody;
use fleet_store::WriteCmd;
use fleet_store::broker_delivery::OwnerSnapshot;
use fleet_store::broker_delivery::cutover::{SettlementCommit, StuckRun, stuck_run};
use fleet_store::broker_delivery::{
    EndDisposition, EndEvidence, EndOwner, Generation, GenerationId, OwnerPhase, Write,
    owner_snapshot, settlement_receipt, steer, unread, unread_generation, unread_wake_parents,
};
use fleet_store::delegations;
use fleet_store::slot_reservation::SlotReservation;
use parking_lot::MutexGuard;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::notice::{left_by_restart, restarted};
use super::persist::{SETTLEMENT_ACK_BUDGET, SettlementProof, SettlementTicket};
use super::read::{message_text, truncate_bytes};
use super::state::{
    Away, BackgroundWait, Caps, Continuation, ExpiryPhase, GrantedJob, Guard, Hold, Job, Life,
    Mail, NoticeEntry, ReportTiming, ResumeAttempt, ResumeJob, RetryWait, Seen, State, TurnStamp,
};
use super::{HookEvent, Inner};
use crate::error::{ServiceError, ServiceResult};
use crate::scheduled::{
    CAPACITY_RETRY_CODE, QUEUED_NOT_SENT, RETRY_EXHAUSTED_CODE, RETRY_EXHAUSTED_TEXT, RETRY_TRIES,
    short_retry_delay,
};
use crate::sessions::{
    Activity, OpenGrant, OwnedEnd, Reopen, ReopenId, SessionEnd, TurnEnd, TurnEndSource,
};
use crate::worktrees::ledger::KeyGuard;

/// Longest failure reason kept in a record, in characters.
const MAX_REASON_CHARS: usize = 300;
/// The reason of a delegation interrupted by the daemon going down.
pub(super) const DAEMON_RESTARTED: &str = "daemon_restarted";
/// The same for one that waited, with no turn of its own to continue.
pub(super) const DAEMON_RESTARTED_WAITING: &str = "daemon_restarted_waiting";
/// Why a delegate that a restart cut in its restart continuation is settled.
pub(super) const DAEMON_RESTARTED_AGAIN: &str = "daemon_restarted_again";
/// In-memory reason for a restart report whose delegate session has ended.
pub(super) const DAEMON_RESTARTED_ENDED: &str = "daemon_restarted_ended";
/// Only in the report of a delegate that a restart ended before it got its task.
pub(super) const DAEMON_RESTARTED_NOT_STARTED: &str = "daemon_restarted_not_started";
/// Only in the report of a cut delegate that had no turn for recovery to continue.
pub(super) const DAEMON_RESTARTED_LEFT: &str = "daemon_restarted_left";
/// The end of each such word if the delegate did not get one or more follow-ups (`tell_left`).
pub(super) const UNSENT: &str = "_unsent";
/// What Fleet knows of a cut delegate: no other run, recovery may start one, a later run exists.
pub(super) const CUT: [&str; 3] = [DAEMON_RESTARTED, "daemon_restarted_tried", "later_run"];
/// Rows read per store query while recovering; recovery pages through all.
const RECOVERY_PAGE: u32 = 2_000;
const UNREAD_PAGE: u32 = fleet_store::MAX_PAGE_LIMIT;
/// How long a chat that hangs holds up the next start or notice of a queued text.
const PLACE_LIMIT: Duration = Duration::from_secs(5);
const REPORT_REOPEN_READ_BUDGET: Duration = Duration::from_secs(5);
const REPORT_READ_RETRY_MIN: Duration = Duration::from_millis(100);
const REPORT_READ_RETRY_MAX: Duration = Duration::from_secs(2);
const STARTUP_WAKE_BUDGET: Duration = Duration::from_secs(30);
const REOPEN_SETTLEMENT_BUDGET: Duration = Duration::from_secs(60);
pub(super) const REFUSED: &str = "Its session refused it. You can send it again.";
const ENDED: &str = "Its session ended or was closed."; // It takes no second send.
const STOPPED: &str = "Fleet stopped. Unless its session ended, you can send it again.";
/// A harness must start its background-task follow-up within this wait.
pub(super) const BACKGROUND_WAIT_LIMIT: Duration = Duration::from_hours(1);
/// An own turn of the agent can follow the last one at once: a close waits this long for it.
pub(super) const OWN_TURN_QUIET: Duration = Duration::from_secs(5);
const RETRY_TEXT: &str = "The provider refused your last turn. Continue where you left off.";
/// Fleet looks at all runs this often, and ends a stuck one after this many equal looks.
const LOOK_EVERY: Duration = Duration::from_mins(5);
const STUCK_LOOKS: u8 = 3;
/// After this many looks with no sign of work (`last_active_at`), 4 hours, the row has the mark.
pub(super) const SILENT_LOOKS: u8 = 48;
pub(super) const STUCK: &str = "Fleet lost the start or the end of its last turn";
const NO_ANSWER: &str = "Fleet knows no complete answer of this run. Look at the transcript.";
const WAIT_OVER: &str = "The one-hour wait was over. The delegate's last complete answer is";
const NOT_FINAL: &str = "It may be not final.\nRead it with fleet_delegate_output.";
/// The two lines about the answer have this room in a [`MAX_RESULT_EXCERPT`].
const ANSWER_LINES: usize = 192;
const LAST_ANSWER: &str = "The delegate's last complete answer is";
const LATER_TURN: &str = "The run failed after it: a later turn can be without an answer.\nRead it with fleet_delegate_output.";
const CAPACITY_COUNT: &str = "5 retries; 6 tries";
pub(super) const AT_MAIL: &str = "the turn for a message of another agent failed, not its own task; send a follow-up to continue";

#[derive(Debug, PartialEq, Eq)]
pub(super) enum CutoverSeed {
    Complete,
    Superseded,
}

#[cfg(feature = "test-support")]
impl super::Broker {
    /// Returns the last notice generation assigned by the broker.
    pub fn notice_generation(&self) -> u64 {
        self.inner.state.lock().lives
    }
}

/// Drains the hook events in order until the broker is gone.
pub(super) async fn consume(inner: Weak<Inner>, mut rx: mpsc::UnboundedReceiver<HookEvent>) {
    while let Some(event) = rx.recv().await {
        let Some(inner) = inner.upgrade() else { break };
        match event {
            HookEvent::Started(child) => {
                if let Some(run) = inner.state.lock().runs.get_mut(&child) {
                    run.background_wait = None;
                }
            }
            HookEvent::BackgroundExpired {
                child,
                generation,
                epoch,
            } => {
                inner.background_expired(child, generation, epoch);
            }
            HookEvent::Turn(t, stamp) => {
                #[cfg(test)]
                inner.gates.turn.pause(t.session).await;
                inner.on_turn_end(t, stamp).await;
            }
            HookEvent::UnchargedReleased {
                session,
                turn,
                wake,
            } => {
                inner.on_uncharged_release(session, turn, wake);
            }
            HookEvent::BackgroundReclaimed {
                child,
                parent,
                processes,
            } => inner.queue_reclaim(child, parent, processes).await,
            HookEvent::End {
                event,
                scope,
                shutting_down,
            } => {
                #[cfg(test)]
                inner.gates.end.pause(event.session).await;
                inner.on_session_end(&event, scope, shutting_down);
                #[cfg(test)]
                inner.gates.ended.pause(event.session).await;
            }
            HookEvent::Barrier(ack) => {
                let _ = ack.send(());
            }
            HookEvent::RunEnded {
                attempt,
                life,
                reopen_revision,
                outcome,
                retry,
            } => {
                #[cfg(test)]
                inner
                    .gates
                    .resume_terminal_settlement
                    .pause(attempt.key.child)
                    .await;
                inner.run_ended(attempt, life, reopen_revision, outcome, retry);
            }
        }
    }
}

/// Looks at all runs until Fleet stops. An event can be lost, so no event starts a look.
pub(super) async fn watch_runs(inner: Weak<Inner>, shutdown: CancellationToken) {
    let mut looks = tokio::time::interval(LOOK_EVERY);
    looks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    while shutdown.run_until_cancelled(looks.tick()).await.is_some()
        && let Some(inner) = inner.upgrade()
    {
        inner.look_at_runs().await;
    }
}

impl Inner {
    fn run_ended(
        self: &Arc<Self>,
        attempt: ResumeAttempt,
        life: Uuid,
        reopen_revision: u64,
        outcome: Outcome,
        retry: oneshot::Sender<()>,
    ) {
        let child = attempt.key.child;
        let legacy = self.delivery.get().is_none();
        let legacy_waiting_for_end = legacy && self.sessions.has_slot(child);
        let st = self.state.lock();
        let Some(run) = st.runs.get(&child).filter(|run| attempt.can_send(run)) else {
            return;
        };
        if run.reopen_revision != reopen_revision {
            let _ = retry.send(());
            return;
        }
        if run.turn_life != life {
            return;
        }
        let outcome = if legacy {
            match st.ends.get(&child) {
                Some(ended) => {
                    Outcome::new(ended.status, Some(ended.reason.clone())).silent(ended.silent)
                }
                None if legacy_waiting_for_end => return,
                None => outcome,
            }
        } else {
            outcome
        };
        self.settle_locked(st, child, outcome);
    }

    /// How an end of `ev`'s kind settles a delegate's run: status, reason
    /// and whether its parent is told (`intent`: why a stop was asked for).
    fn end_outcome(
        ev: &SessionEnd,
        intent: Option<&super::state::StopIntent>,
        shutting_down: bool,
    ) -> Option<(DelegationStatus, CompactString, bool)> {
        match &ev.state {
            SessionState::Stopped => {
                let (reason, silent) = match intent {
                    Some(i) => (i.reason.clone(), i.silent),
                    None if ev.ancestor => ("ancestor_stopped".into(), true),
                    // Ended by the daemon going down (a session that cannot
                    // be parked): the parent is told it was the restart, not
                    // a decision.
                    None if shutting_down => (DAEMON_RESTARTED.into(), false),
                    None => ("stopped".into(), false),
                };
                Some((DelegationStatus::Stopped, reason, silent))
            }
            SessionState::Failed { reason } => {
                Some((DelegationStatus::Failed, reason_text(reason), false))
            }
            _ => None,
        }
    }
}

/// How a generation ends.
#[derive(Clone)]
pub(super) struct Outcome {
    capacity_exhausted: bool,
    pub(super) status: DelegationStatus,
    pub(super) reason: Option<CompactString>,
    pub(super) item: Option<ItemId>,
    pub(super) excerpt: String,
    /// The parent already knows (it stopped the delegate itself, or the
    /// launch failure was reported to its own tool call): no notice.
    pub(super) silent: bool,
    /// The ID of its end, from before the look asked the session. The store refuses the end if a
    /// turn of the agent began or ended after it.
    since: Option<Uuid>,
}

impl Outcome {
    pub(super) fn new(status: DelegationStatus, reason: Option<CompactString>) -> Self {
        Self {
            capacity_exhausted: false,
            status,
            reason,
            item: None,
            excerpt: String::new(),
            silent: false,
            since: None,
        }
    }

    pub(super) fn silent(mut self, silent: bool) -> Self {
        self.silent = silent;
        self
    }
}

#[derive(Clone, Copy)]
pub(super) enum EndScope {
    Legacy,
    IdlePark,
    Delivery(Option<(GenerationId, Uuid)>),
}

/// What a settlement leaves for the caller to do outside the lock.
struct Settled {
    legacy_ack: Option<oneshot::Receiver<bool>>,
    /// Parent to notify once the record is committed.
    notify: Option<SessionId>,
    /// Parent whose pin changed.
    repin: SessionId,
    launched: Vec<GrantedJob>,
}

#[derive(Clone, Copy)]
enum SettlementState {
    Legacy,
    Committed,
    Quarantined,
}

pub(super) fn not_started_line(child: SessionId, failed: bool, reason: &str) -> String {
    let end = ["stopped", "failed"][usize::from(failed)];
    format!("Delegate {child} did not start: {end} ({reason}). You can start it again.")
}

pub(super) fn reason_text(text: &str) -> CompactString {
    CompactString::from(
        truncate_bytes(text, MAX_REASON_CHARS * 4)
            .chars()
            .take(MAX_REASON_CHARS)
            .collect::<String>(),
    )
}

impl Inner {
    // ---- tools & pins ----------------------------------------------------------

    /// The hook for a harness about to be opened: inject the fleet tools and
    /// pin the session while it has active delegates.
    ///
    /// A harness that serves tools in-band gets the host. One that can reach
    /// HTTP MCP (`caps.mcp_http`) additionally gets a per-session route when
    /// the listener is up; that is the only projection for ACP agents and for
    /// resumed or forked Codex threads. A harness with neither gets nothing.
    pub(super) fn opened(self: &Arc<Self>, session: &Session, caps: &Capabilities) -> OpenGrant {
        if !self.deps.config.delegation {
            return OpenGrant::default();
        }
        let host = super::host::make(Arc::downgrade(self), session.id);
        let http = if caps.mcp_http {
            self.routes.grant(session.id, Arc::clone(&host))
        } else {
            None
        };
        if !caps.in_band_tools && http.is_none() {
            return OpenGrant::default();
        }
        let pinned = self.state.lock().pin_of(session.id);
        OpenGrant {
            tools: Some(fleet_harness::InjectedTools { host, http }),
            pinned,
        }
    }

    // ---- turn ends -------------------------------------------------------------

    fn on_uncharged_release(self: &Arc<Self>, session: SessionId, turn: TurnId, wake: bool) {
        let mut state = self.state.lock();
        if state.uncharged_turns.get(&session) != Some(&turn) {
            return;
        }
        state.uncharged_turns.remove(&session);
        if wake
            && !self.closing()
            && let Some(root) = state.runs.get(&session).map(|run| run.rec.root)
        {
            let launched = self.pump(&mut state, root, self.limits().tree_concurrency_cap());
            self.publish_waits(&mut state);
            drop(state);
            self.launch(launched);
        }
    }

    /// Test seam at a turn end hook. Reports whether an index writer got in in time.
    #[cfg(feature = "test-support")]
    pub(super) fn check_turn_end(self: &Arc<Self>, id: SessionId) {
        let armed = self
            .turn_end_check
            .lock()
            .take_if(|(armed, _)| *armed == id);
        let Some((_, result)) = armed else {
            return;
        };
        let bound = std::time::Duration::from_secs(5);
        let (state_held, held) = std::sync::mpsc::channel();
        let (go, read) = std::sync::mpsc::channel();
        let scan = Arc::clone(self);
        std::thread::spawn(move || {
            let _state = scan.state.lock();
            let _ = state_held.send(());
            if read.recv_timeout(bound).is_ok() {
                scan.sessions.writer_life(id);
            }
        });
        let state = held.recv_timeout(bound);
        assert!(state.is_ok(), "the scan did not start");
        self.sessions.queue_index_writer(id, result);
        let _ = go.send(());
    }

    pub(super) fn turn_stamp(&self, ev: &TurnEnd) -> Option<TurnStamp> {
        self.stamp_retry(ev, None)
    }

    pub(super) fn stamp_retry(
        &self,
        ev: &TurnEnd,
        capacity: Option<super::state::CapacitySettings>,
    ) -> Option<TurnStamp> {
        let mut st = self.state.lock();
        let State { runs, away, .. } = &mut *st;
        let run = runs.get_mut(&ev.session)?;
        let completed = matches!(ev.outcome, TurnOutcome::Completed);
        // A turn in the slot of a run belongs to it, also when the run had no turn yet.
        let ours = run.turn.is_some() || ev.owned.is_some_and(|end| run.matches_owner(end.key));
        run.answer = (ev.final_message).filter(|_| completed && ours);
        run.owed = None;
        let stamp = run.observed_turn().filter(|stamp| stamp.turn == ev.turn)?;
        if ev.background
            && !ev.closing
            && !ev.report_wait_close
            && !run.settling
            && ev.source == TurnEndSource::Provider
            && matches!(ev.outcome, TurnOutcome::Completed)
            && let Some(end) = ev.owned
            && matches!(end.evidence, EndEvidence::Confirmed(_))
            && run.matches_install(end)
        {
            run.installing = Some(end);
        }
        if ev.retry && !matches!(away.get(&run.rec.parent), Some(Away::Stopped)) {
            let sender = capacity.as_ref().and_then(|_| run.retry_sender.take());
            run.pending_retry = Some((stamp, capacity, sender));
        }
        Some(stamp)
    }

    pub(super) async fn on_turn_end(self: &Arc<Self>, ev: TurnEnd, stamp: Option<TurnStamp>) {
        if self.delivery.get().is_some() {
            self.on_cutover_turn_end(ev, stamp).await;
            return;
        }
        let mut launched = Vec::new();
        let plan = {
            let mut st = self.state.lock();
            // What the turn never echoed of the notices steered into it is
            // still owed: delivered as a notice turn now.
            if let Some(n) = st.notices.get_mut(&ev.session) {
                n.unsteer(Some(ev.turn));
            }
            let cap = self.limits().tree_concurrency_cap();
            match st.runs.get(&ev.session) {
                Some(run) if !run.settling => {
                    let root = run.rec.root;
                    st.release_slot(ev.session);
                    let waiting = matches!(ev.outcome, TurnOutcome::Completed)
                        && (ev.background
                            || st.kids_of(ev.session) > 0
                            || st
                                .notices
                                .get(&ev.session)
                                .is_some_and(|n| !n.is_empty() || n.delivering));
                    let mut plan = None;
                    if ev.closing {
                        // Cut short by a stop or park: `session_ended`
                        // follows and says why.
                    } else if waiting {
                        if let Some(run) = st.runs.get_mut(&ev.session) {
                            if ev.background {
                                self.wait_for_background(ev.session, run);
                            }
                            run.rec.phase = DelegationPhase::Idle;
                            run.rec.updated_at = Timestamp::now();
                            self.persist.upsert(run.rec.clone());
                        }
                        // A message that arrived during the turn continues
                        // the run now (same generation), while it waits.
                        if let Some((from, text, authority)) = st.take_followup(ev.session) {
                            st.enqueue_resume(root, ev.session, from, text, false, authority);
                        }
                    } else if let Some(run) = st.runs.get_mut(&ev.session) {
                        run.settling = true;
                        plan = Some(outcome_of(&ev.outcome));
                    }
                    launched = self.pump(&mut st, root, cap);
                    self.publish_waits(&mut st);
                    plan
                }
                _ => None,
            }
        };
        self.launch(launched);
        if let Some(mut outcome) = plan {
            if outcome.status == DelegationStatus::Completed
                && let Some(item) = ev.final_message
            {
                outcome.item = Some(item);
                outcome.excerpt = self.excerpt_of(ev.session, item).await;
            }
            self.settle_and_follow(ev.session, outcome);
        }
        // This session may itself be waiting for input: notices from its own
        // delegates, or messages from peers.
        self.after_idle(ev.session);
    }

    async fn on_cutover_turn_end(self: &Arc<Self>, ev: TurnEnd, stamp: Option<TurnStamp>) {
        let child = ev.session;
        if ev.source == TurnEndSource::AdapterLocal {
            tracing::debug!(session = %child, turn = %ev.turn, "end_unconfirmed");
            return;
        }
        let mut outcome = if ev.report_wait_close && ev.source != TurnEndSource::ReportPark {
            Outcome::new(DelegationStatus::Failed, Some("resume_failed".into()))
        } else {
            outcome_of(&ev.outcome)
        };
        if stamp.is_some()
            && outcome.status == DelegationStatus::Completed
            && let Some(item) = ev.final_message
        {
            outcome.item = Some(item);
            outcome.excerpt =
                tokio::time::timeout(SETTLEMENT_ACK_BUDGET, self.excerpt_of(child, item))
                    .await
                    .unwrap_or_default();
        }
        if let Some(proof) = ev.owned {
            self.on_owned_turn_end(&ev, stamp, proof, outcome);
            return;
        }
        {
            let mut st = self.state.lock();
            if let Some(n) = st.notices.get_mut(&child) {
                n.unsteer(Some(ev.turn));
            }
        }
        if !ev.closing {
            #[cfg(test)]
            if self.gates.skip_mail_end_wake.take(child) {
                return;
            }
            self.resume_held(child);
            self.after_idle(child);
        }
    }

    fn release_install(self: &Arc<Self>, run: &mut super::state::Run, proof: OwnedEnd) {
        if run.installing != Some(proof) || !run.matches_install(proof) {
            return;
        }
        run.installing = None;
        let inner = Arc::clone(self);
        let child = run.rec.child;
        tokio::spawn(async move {
            let sessions = &inner.sessions;
            if sessions.writer_life(child) == Some((proof.key.incarnation, proof.turn.life)) {
                let skip = |run: &super::state::Run| run.another_turn_waits(proof.turn);
                if inner.state.lock().runs.get(&child).is_some_and(skip) {
                    return;
                }
                let release = sessions.release_wait_install(child).await;
                #[cfg(test)]
                if release.is_ok() {
                    inner.gates.install_released.signal(child);
                }
                if let Err(error) = release {
                    tracing::warn!(%child, %error, "could not release the background wait");
                }
            }
        });
    }

    fn on_owned_turn_end(
        self: &Arc<Self>,
        ev: &TurnEnd,
        stamp: Option<TurnStamp>,
        proof: OwnedEnd,
        mut outcome: Outcome,
    ) {
        let child = ev.session;
        let mut st = self.state.lock();
        let Some(run) = st
            .runs
            .get(&child)
            .filter(|run| !run.settling && run.matches_owner(proof.key))
        else {
            return;
        };
        let Some(stamp) = stamp
            .filter(|stamp| run.observed_turn() == Some(*stamp) && stamp.turn == proof.turn.turn)
        else {
            return;
        };
        let root = run.rec.root;
        let parent = run.rec.parent;
        let retries = u32::from(run.retries);
        let mail = !ev.closing && run.mail_slot.is_some() && run.mail_slot == stamp.reservation;
        let pending = run.pending_retry.as_ref().filter(|(id, ..)| *id == stamp);
        let capacity = pending.and_then(|(_, settings, _)| settings.clone());
        let enabled = if capacity.is_some() {
            self.deps.config.delegate_capacity_retries
        } else {
            self.deps.config.delegate_retries
        };
        let eligible = enabled
            && (capacity.is_none() || pending.is_some_and(|(_, _, sender)| sender.is_some()))
            && pending.is_some()
            && !ev.closing
            && matches!(ev.outcome, TurnOutcome::Failed { .. })
            && matches!(proof.evidence, EndEvidence::Confirmed(_))
            && !self.closing();
        let retry_turn = eligible && retries < RETRY_TRIES;
        if let Some(notices) = st.notices.get_mut(&child) {
            notices.unsteer(Some(ev.turn));
        }
        if ev.closing && !ev.report_wait_close {
            outcome = st.ends.get(&child).map_or_else(
                || Outcome::new(DelegationStatus::Stopped, Some("interrupted".into())),
                |ended| Outcome::new(ended.status, Some(ended.reason.clone())).silent(ended.silent),
            );
        } else if ev.source == TurnEndSource::DefinitelyUnsent && self.closing() {
            // Fleet stops, so the agent did not get this input.
            outcome = Outcome::new(DelegationStatus::Stopped, Some(DAEMON_RESTARTED.into()));
        }
        if mail && outcome.status == DelegationStatus::Failed {
            let kids = st.kids_of(child);
            let list = format!("{kids} of its delegates still run: fleet_delegates, under {child}");
            let text = outcome.reason.unwrap_or_default();
            outcome.reason = Some(reason_text(&format!("{AT_MAIL} ({list}): {text}")));
        }
        let waiting = outcome.status == DelegationStatus::Completed
            && matches!(proof.evidence, EndEvidence::Confirmed(_))
            && (ev.background || Self::open_work(&st, child, None).1);
        if !waiting && !retry_turn && ev.source != TurnEndSource::ReportPark {
            if eligible && capacity.is_some() {
                outcome.capacity_exhausted = true;
                if let Some(reason) = &mut outcome.reason {
                    let mut suffix = format!(" ({CAPACITY_COUNT})");
                    let mut active = st
                        .kids
                        .get(&child)
                        .into_iter()
                        .flatten()
                        .filter(|&id| {
                            st.runs.get(id).is_some_and(|run| {
                                !run.settlement_pending
                                    || Self::continues(run, run.settlement_status)
                            })
                        })
                        .peekable();
                    if active.peek().is_some() {
                        use std::fmt::Write as _;
                        suffix += " Active children at failure (best-effort snapshot): ";
                        for (index, id) in active.by_ref().take(4).enumerate() {
                            if index > 0 {
                                suffix += ", ";
                            }
                            let _ = write!(suffix, "{id}");
                        }
                        let more = active.count();
                        if more > 0 {
                            let _ = write!(
                                suffix,
                                " (+{more} more). Use fleet_delegates under {child}."
                            );
                        } else {
                            suffix.push('.');
                        }
                    }
                    let limit = MAX_REASON_CHARS.saturating_sub(suffix.chars().count() + 1);
                    *reason = if limit == 0 {
                        fleet_core::event::clip_chars(&suffix, MAX_REASON_CHARS - 1)
                    } else {
                        fleet_core::event::clip_chars(reason, limit) + &suffix
                    }
                    .into();
                }
            }
            self.begin_durable_settlement_with(&mut st, child, outcome, Some(proof));
            return;
        }
        let Some(revision) = proof.key.revision.checked_add(1) else {
            if let Some(run) = st.runs.get_mut(&child) {
                run.report_park_pending = false;
                self.release_install(run, proof);
            }
            tracing::error!(session = %child, "owner_epoch_exhausted");
            return;
        };
        let Some(run) = st.runs.get_mut(&child) else {
            return;
        };
        let sender = run.pending_retry.take().and_then(|(_, _, sender)| sender);
        run.settling = true;
        let wait = Uuid::now_v7();
        let wait = if retry_turn {
            uuid::Builder::from_custom_bytes(*wait.as_bytes()).into_uuid()
        } else {
            wait
        };
        let (from, mut sender) = sender.map_or((parent, None), |(from, auth)| (from, Some(auth)));
        if let Some(sender) = &mut sender {
            sender.followups.clear();
        }
        let retry_wait = retry_turn.then(|| RetryWait {
            capacity,
            id: wait,
            cancel: self.deps.shutdown.child_token(),
            reopening: false,
        });
        run.retry_wait.clone_from(&retry_wait);
        if outcome.status == DelegationStatus::Completed {
            // A later turn of the agent refuses the end with this answer, as after a look.
            outcome.since = Some(Uuid::now_v7());
            run.retries = 0;
            run.capacity_progress = None;
        }
        let background = ev.background;
        let (inner, works) = (Arc::clone(self), run.works.clone());
        tokio::spawn(async move {
            let operation = Uuid::now_v7();
            let command = WriteCmd::BrokerDelivery(Box::new(Write::EndOwner(Box::new(EndOwner {
                operation,
                session: child,
                owner: proof.key,
                turn: proof.turn,
                evidence: proof.evidence,
                disposition: EndDisposition::Wait(wait),
            }))));
            let mut retry = Duration::from_millis(100);
            loop {
                let result = tokio::select! {
                    () = inner.deps.shutdown.cancelled() => return,
                    result = inner.deps.store.write(command.clone()) => result,
                };
                let Err(error) = result else { break };
                if let fleet_store::StoreError::Refused(reason) = error {
                    let mut state = inner.state.lock();
                    if let Some(run) = state.runs.get_mut(&child)
                        && run.matches_owner(proof.key)
                        && run.observed_turn() == Some(stamp)
                    {
                        run.settling = false;
                        run.report_park_pending = false;
                        inner.release_install(run, proof);
                        if run
                            .retry_wait
                            .as_ref()
                            .is_some_and(|retry| retry.id == wait)
                        {
                            run.retry_wait = None;
                            inner.arm_notice_locked(&mut state, child);
                        }
                    }
                    tracing::warn!(session = %child, %reason, "exact turn wait was refused");
                    return;
                }
                #[cfg(test)]
                inner
                    .gates
                    .wait_write_failed
                    .pause_with(child, (operation, wait))
                    .await;
                tracing::warn!(session = %child, %error, "retrying the exact turn wait; keeping the charge");
                tokio::select! {
                    () = inner.deps.shutdown.cancelled() => return,
                    () = tokio::time::sleep(retry) => {}
                }
                retry = (retry * 2).min(Duration::from_secs(2));
            }
            let (launched, deadline) = {
                let mut st = inner.state.lock();
                let Some(run) = st.runs.get_mut(&child).filter(|run| {
                    run.matches_owner(proof.key) && run.observed_turn() == Some(stamp)
                }) else {
                    return;
                };
                run.settling = false;
                run.report_park_pending = false;
                run.turn = Some(stamp);
                run.submitting = None;
                run.wait_completion = Some((stamp, outcome));
                run.installing.take_if(|end| *end == proof);
                run.owned_wait = Some(OwnedEnd {
                    key: fleet_store::broker_delivery::InputOwner {
                        revision,
                        ..proof.key
                    },
                    turn: proof.turn,
                    evidence: EndEvidence::Waiting(wait),
                });
                let deadline = retry_turn.then(|| {
                    run.retries += 1;
                    let number = u32::from(run.retries);
                    let delay =
                        Duration::from_millis(short_retry_delay(number, child).cast_unsigned());
                    let recipient = run.claim_capacity_progress(stamp, number);
                    let at = tokio::time::Instant::now() + delay;
                    (at, number, delay.as_secs(), recipient)
                });
                if background && !retry_turn {
                    inner.wait_for_background(child, run);
                }
                run.rec.phase = DelegationPhase::Idle;
                run.rec.updated_at = Timestamp::now();
                inner.persist.upsert(run.rec.clone());
                st.release_slot(child);
                st.mail_tries.entry(child).and_modify(|n| *n = 0);
                if retry_turn && let Some((_, _, Some(authority))) = st.take_followup(child) {
                    inner.report_unsent(&st, child, &authority.followups);
                    inner.tell_lost(&st, child, &authority.senders);
                }
                if let Some(ended) = st.ends.get(&child) {
                    let outcome =
                        Outcome::new(ended.status, Some(ended.reason.clone())).silent(ended.silent);
                    inner.begin_durable_settlement(&mut st, child, outcome);
                    return;
                }
                if let Some((from, text, authority)) = st.take_followup(child) {
                    st.enqueue_resume(root, child, from, text, false, authority);
                }
                inner.reconcile_parent_wait_locked(&mut st, child);
                let launched = inner.pump(&mut st, root, inner.limits().tree_concurrency_cap());
                inner.publish_waits(&mut st);
                (launched, deadline)
            };
            inner.launch(launched);
            inner.after_idle(child);
            let Some(((deadline, number, seconds, recipient), retry)) = deadline.zip(retry_wait)
            else {
                return;
            };
            if retry.capacity.is_some() {
                let message = format!("Capacity: retry {number}/{RETRY_TRIES} in {seconds} s");
                if let Some(recipient) = recipient {
                    let progress = format!(
                        "Delegate {child} generation {}: {message}",
                        stamp.generation
                    );
                    // Parent retry notices are best-effort once per turn stamp and dropped on write error.
                    let _ = inner
                        .capacity_notice(recipient, CAPACITY_RETRY_CODE, progress)
                        .await;
                }
                inner
                    .capacity_notice(child, CAPACITY_RETRY_CODE, message)
                    .await;
            }
            tokio::select! {
                () = retry.cancel.cancelled() => {
                    inner.reconcile_retry(child);
                    return;
                }
                () = tokio::time::sleep_until(deadline) => {}
            }
            let parent_visible = inner
                .sessions
                .get(parent)
                .await
                .is_ok_and(|row| !row.hidden);
            let launched = {
                let mut st = inner.state.lock();
                if inner.closing()
                    || !st.runs.get(&child).is_some_and(|run| {
                        !run.settling
                            && run.pending_end.is_none()
                            && run.rec.generation == stamp.generation
                            && run.turn == Some(stamp)
                            && run.observed_turn() == Some(stamp)
                            && run.owned_wait.is_some_and(|end| end.turn == proof.turn)
                    })
                {
                    return;
                }
                let limits = inner.limits();
                let caps = Caps::of(&limits);
                if !st.runs[&child].admits(Some(Continuation::Retry(&retry)))
                    || !parent_visible
                    || st.away.get(&parent) == Some(&Away::Stopped)
                    || st.retry_blocked(root, child)
                    || st.queue_full(root, caps.queue, false)
                    || !st.bytes_fit(RETRY_TEXT.len(), caps.budget)
                {
                    retry.cancel.cancel();
                    inner.reconcile_retry(child);
                    return;
                }
                st.push_job(
                    root,
                    Job::Resume(Box::new(ResumeJob {
                        retry: Some(retry),
                        child,
                        from,
                        text: RETRY_TEXT.into(),
                        restart: None,
                        authority: sender,
                    })),
                    false,
                );
                let launched = inner.pump(&mut st, root, limits.tree_concurrency_cap());
                inner.publish_waits(&mut st);
                launched
            };
            inner.launch(launched);
            drop(works);
        });
    }

    /// Tells `parent` why `child` ended before it had a session: such an end
    /// has no report. At a shutdown nothing is told.
    pub(super) async fn tell_not_started(
        &self,
        parent: SessionId,
        child: SessionId,
        status: DelegationStatus,
        reason: &str,
    ) {
        if !self.closing() {
            let message = not_started_line(child, status == DelegationStatus::Failed, reason);
            self.capacity_notice(parent, "delegate_not_started", message)
                .await;
        }
    }

    /// Tells the senders of mail that left the queue of `to`: the agent may have
    /// it (`true`), or does not have it.
    pub(super) fn tell_senders(self: &Arc<Self>, to: SessionId, all: Vec<(Mail, bool)>, why: &str) {
        for (mail, may_have) in all {
            let (code, end) = [
                ("held_turn_not_sent", "The agent did not get it."),
                ("delivery_unknown", "The agent may have it."),
            ][usize::from(may_have)];
            let words = &mail.text[..cut_end(&mail.text, 80)];
            let unknown = format!("It did not confirm it. {}", crate::scheduled::NEXT_STEP[1]);
            let why = [why, &unknown][usize::from(may_have)];
            let message = format!("Message to {to} ({words}): {end} {why}");
            self.leave_line((mail.from, code), message);
        }
    }

    /// Saves the line in the chat of its sender. At a stop that chat closes, too, and refuses it:
    /// then `Broker::shutdown` writes it when the chats have closed.
    pub(super) fn leave_line(self: &Arc<Self>, key: (SessionId, &'static str), line: String) {
        if self.closing() {
            self.left_mail.lock().entry(key).or_default().push(line);
            return;
        }
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            if !inner.capacity_notice(key.0, key.1, line.clone()).await && inner.closing() {
                inner.leave_line(key, line);
            }
        });
    }

    /// Each end of a session comes here: its queue is emptied, and each sender is told. `ran`: an
    /// agent may have a claimed message. Else the claim decides, as a lost start can hide a turn.
    /// No text of a person is in this queue: only `tool_send` and `queue_reclaim` fill it.
    pub(super) fn close_mail(self: &Arc<Self>, st: &mut State, session: SessionId, ran: bool) {
        st.terminal_epoch = st.terminal_epoch.wrapping_add(1);
        let claim = st.mail_claims.get(&session).map(|claim| claim.token);
        let sent = ran || claim.is_some_and(|id| st.claim_was_sent(session, id) == Some(true));
        let mut mail = st.take_mail(session);
        for (_, may_have) in &mut mail {
            *may_have &= sent;
        }
        self.tell_senders(session, mail, [ENDED, STOPPED][usize::from(self.closing())]);
        self.interest_changed(st, session);
    }

    /// Mail is in memory only: what still waits when the chats have closed ends here. Each sender
    /// gets one notice for each code. Only the wait has a limit.
    pub(super) async fn tell_left_mail(self: &Arc<Self>, until: tokio::time::Instant) {
        let waiting: Vec<_> = self.state.lock().mail.keys().copied().collect();
        for id in waiting {
            // A chat that did not close in time can still send a claimed message.
            let open = self.sessions.has_slot(id);
            self.close_mail(&mut self.state.lock(), id, open);
        }
        let notices = self.left_mail.lock().len();
        let inner = Arc::clone(self);
        let tell = tokio::spawn(async move {
            let next = || inner.left_mail.lock().pop_first();
            while let Some(((sender, code), lines)) = next() {
                inner.capacity_notice(sender, code, lines.join("\n")).await;
            }
        });
        if notices > 0 && tokio::time::timeout_at(until, tell).await.is_err() {
            let left = self.left_mail.lock().len();
            tracing::warn!(notices, left, "lost messages have no notice at the stop");
        }
    }

    /// Adds a line to the reports for `to`. Those about `lost` messages start one turn at most.
    pub(super) fn told(self: &Arc<Self>, to: SessionId, text: String, lost: bool) {
        self.tell(to, text, lost, false);
    }

    /// As `told`. The end of a `job` is no answer, but it starts a turn, also after a reopen.
    pub(super) fn tell(self: &Arc<Self>, to: SessionId, text: String, lost: bool, job: bool) {
        let mut st = self.state.lock();
        // In a run, a turn for a lost message would take the place of the delegate's answer.
        let skip = st.away.get(&to) == Some(&Away::Stopped) || (lost && st.runs.contains_key(&to));
        if skip || self.delivery.get().is_none() {
            return;
        }
        let news = if lost && !job { Hold::Lost } else { Hold::No };
        let held = [Hold::ForPerson, Hold::UntilOpen][usize::from(job)];
        st.told += 1;
        let entry = NoticeEntry {
            unconfirmed_children: Vec::new(),
            retried: false,
            child: to,
            generation: st.told,
            status: DelegationStatus::Failed,
            title: CompactString::default(),
            reason: None,
            timing: ReportTiming::Recovered(Timestamp(i64::MAX)), // never an overdue report
            busy_steer_at: None,
            hold: [news, held][usize::from(st.away.contains_key(&to))],
            told: Some((text, lost)),
        };
        let now = tokio::time::Instant::now().into_std();
        st.notices_of(to, now).add(entry, now);
        self.interest_changed(&st, to);
        self.arm_notice_locked(&mut st, to);
    }

    async fn capacity_notice(&self, child: SessionId, code: &str, message: String) -> bool {
        let notice = Notice {
            severity: Severity::Warning,
            code: code.into(),
            message,
            limit: None,
            compaction: None,
        };
        if let Err(error) = self.sessions.post_notice(child, notice).await {
            tracing::warn!(session = %child, %error, "could not save a notice");
            return false;
        }
        true
    }

    /// The start of a queued text and each notice of one: one at a time for each delegate.
    pub(super) async fn start_place(&self, child: SessionId) -> Option<KeyGuard> {
        let place = self.send_keys.lock(format!("start:{child}"));
        tokio::time::timeout(PLACE_LIMIT, place).await.ok()
    }

    /// Shows the oldest queued text of `child` that did not go. Only the wait has a limit.
    pub(super) async fn show_unsent(self: &Arc<Self>, child: SessionId) {
        let inner = Arc::clone(self);
        let write = tokio::spawn(async move {
            let _turn = inner.send_keys.lock(format!("unsent:{child}")).await;
            let line = {
                let mut unsent = inner.unsent.lock();
                let first = (child, TurnId::from_uuid(Uuid::nil()));
                let mut texts = unsent
                    .range_mut(first..)
                    .take_while(|((id, _), _)| *id == child);
                // The entry stays until the line is saved. The next task takes the next line.
                texts.find_map(|(key, line)| Some((*key, line.take()?)))
            };
            if let Some((key, line)) = line {
                let say = || inner.capacity_notice(child, QUEUED_NOT_SENT, line.clone());
                let first = say().await;
                // At a stop a chat that opens or closes takes nothing. A free one does.
                while !first && inner.closing() && inner.sessions.has_slot(child) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                if first || !inner.closing() || say().await {
                    inner.unsent.lock().remove(&key);
                }
            }
        });
        let _ = tokio::time::timeout(PLACE_LIMIT, write).await;
    }

    pub(super) fn reconcile_retry(self: &Arc<Self>, child: SessionId) {
        if self.closing() {
            return;
        }
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            let Ok(Some(owner)) = inner
                .deps
                .store
                .read(move |conn| owner_snapshot(conn, child))
                .await
            else {
                return;
            };
            #[cfg(test)]
            inner
                .gates
                .retry_checks
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if owner.provider_fence.is_some()
                || owner.reopening
                || owner.phase != OwnerPhase::Waiting
            {
                return;
            }
            let mut st = inner.state.lock();
            if let Some(run) = st.runs.get(&child)
                && let Some(retry) = &run.retry_wait
                && retry.cancel.is_cancelled()
                && !retry.reopening
                && owner.wait == Some(retry.id)
                && !run.settling
                && !st.retry_blocked(run.rec.root, child)
                && let Some(proof) = run
                    .owned_wait
                    .filter(|proof| proof.key == owner.key && Some(proof.turn) == owner.turn)
                && let Some((_, outcome)) = &run.wait_completion
            {
                let outcome = outcome.clone();
                inner.begin_durable_settlement_with(&mut st, child, outcome, Some(proof));
            }
        });
    }

    fn own_work(row: Option<&Session>) -> bool {
        row.is_some_and(|row| !row.background.is_empty() || row.open_questions > 0)
    }

    /// The one list of open work: of the agent itself (a job, a question) and of others. Only the
    /// look after an own turn asks for both, and for `waking_mail`. A normal end and
    /// `reconcile_parent_wait_locked` give no `row`. A held follow-up starts the next run.
    fn open_work(st: &State, parent: SessionId, row: Option<&Session>) -> (bool, bool) {
        let own = Self::own_work(row);
        let person = |run: &super::state::Run| st.has_waiting_person_send(run.rec.root, parent);
        let others = st.fresh_scans.contains_key(&parent)
            || st
                .notices
                .get(&parent)
                .is_some_and(|batch| batch.holds_run() || batch.delivering || batch.loading())
            || st.kids_of(parent) != 0
            || st.runs.get(&parent).is_some_and(person);
        (own, others)
    }

    pub(super) fn reconcile_parent_wait_locked(
        self: &Arc<Self>,
        st: &mut State,
        parent: SessionId,
    ) {
        self.ask_hour(st, parent);
        // A shutdown cuts the last delegate, too. The next start ends such a wait.
        if self.delivery.get().is_none()
            || self.closing()
            || Self::open_work(st, parent, None).1
            || st.intents.contains_key(&parent)
            || st.away.contains_key(&parent)
            // It opens or closes. Its own end settles the run, and each other way out asks again.
            || self.sessions.activity(parent) == Activity::Settling
        {
            return;
        }
        let Some(run) = st.runs.get_mut(&parent) else {
            return;
        };
        if run.settling
            || run.pending_end.is_some()
            || run.rec.phase != DelegationPhase::Idle
            || run.background_wait.is_some()
            || run.reservation.is_some()
            || run.queued_followup.is_some()
            || run.rec.waiting_on.is_some()
            || run.wake_queued
            || run.wait_completion.as_ref().is_none_or(|(stamp, outcome)| {
                outcome.status != DelegationStatus::Completed
                    || run.observed_turn() != Some(*stamp)
                    || stamp.generation != run.rec.generation
            })
        {
            return;
        }
        if let Some((_, outcome)) = run.wait_completion.take() {
            self.begin_durable_settlement(st, parent, outcome);
        }
    }

    /// One sleeping task per wait, never a scan over sessions. Starts and
    /// expiries use the same ordered hook queue as turn ends.
    fn wait_for_background(self: &Arc<Self>, child: SessionId, run: &mut super::state::Run) {
        run.background_epoch += 1;
        let epoch = run.background_epoch;
        let generation = run.rec.generation;
        #[cfg(test)]
        let limit = *self.background_wait_limit.lock();
        #[cfg(not(test))]
        let limit = BACKGROUND_WAIT_LIMIT;
        let weak = Arc::downgrade(self);
        let shutdown = self.deps.shutdown.clone();
        let timer = tokio::spawn(async move {
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = tokio::time::sleep(limit) => {
                    if let Some(inner) = weak.upgrade() {
                        let _ = inner.events.send(HookEvent::BackgroundExpired { child, generation, epoch });
                    }
                }
            }
        });
        run.background_wait = Some(BackgroundWait {
            epoch,
            timer: timer.abort_handle(),
            phase: ExpiryPhase::Armed,
            over: false,
            proof: run.owned_wait,
        });
    }

    pub(super) fn background_expired(
        self: &Arc<Self>,
        child: SessionId,
        generation: u32,
        epoch: u64,
    ) {
        let mut st = self.state.lock();
        if let Some(run) = st.runs.get_mut(&child)
            && run.rec.generation == generation
            && let Some(wait) = run.background_wait.as_mut().filter(|w| w.epoch == epoch)
        {
            wait.over = true;
            // The hour does not wait for a look that is on its way.
            run.owed.take_if(|(_, looking)| *looking);
            self.ask_hour(&mut st, child);
        }
    }

    /// The one question for a run that waits, in the lock of the event that asks it. An answer
    /// that is owed a look gets one look. Without one, an hour that is over gets its check. A
    /// check that runs begins again.
    pub(super) fn ask_hour(self: &Arc<Self>, st: &mut State, child: SessionId) {
        let (proof, epoch) = {
            let Some(run) = st.runs.get_mut(&child) else {
                return;
            };
            if let Some((item, false)) = run.owed {
                run.owed = Some((item, true));
                self.own_turn_ended(child, item);
            }
            if self.closing() || run.settling || run.pending_end.is_some() {
                return;
            }
            let Some(wait) = run.background_wait.as_mut().filter(|wait| wait.over) else {
                return;
            };
            if wait.phase == ExpiryPhase::Checking {
                wait.phase = ExpiryPhase::CheckingAgain;
            }
            let rests = matches!(wait.phase, ExpiryPhase::Armed | ExpiryPhase::Deferred);
            if !rests || run.owed.is_some() {
                return;
            }
            let epoch = wait.epoch;
            let proof = run.owned_wait;
            if self.delivery.get().is_some() && proof.is_none() {
                return;
            }
            if proof.is_some() {
                if let Some(waiting) = run.background_wait.as_mut() {
                    let identity = |end: OwnedEnd| (end.turn, end.evidence);
                    if waiting.proof.map(identity) != proof.map(identity) {
                        run.background_wait = None;
                        return;
                    }
                    waiting.proof = proof;
                    waiting.phase = ExpiryPhase::Checking;
                }
            } else {
                run.settling = true;
                run.background_wait = None;
            }
            (proof, epoch)
        };
        self.spawn_due(child, epoch, proof);
    }

    pub(super) fn spawn_due(
        self: &Arc<Self>,
        child: SessionId,
        epoch: u64,
        proof: Option<OwnedEnd>,
    ) {
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            if let Some(proof) = proof {
                inner.expire_owned_wait(child, epoch, proof).await;
                #[cfg(all(test, feature = "test-support"))]
                inner.gates.background_checked.signal(child);
                return;
            }
            let release = inner
                .sessions
                .expire_wait(child, None, Uuid::now_v7(), false, || {});
            if let Err(error) = release.await {
                tracing::warn!(%child, %error, "could not release the background wait");
            }
            inner.settle_and_follow(
                child,
                Outcome::new(
                    DelegationStatus::Failed,
                    Some("background_wait_timeout".into()),
                ),
            );
        });
    }

    async fn expire_owned_wait(self: &Arc<Self>, child: SessionId, epoch: u64, proof: OwnedEnd) {
        let operation = Uuid::now_v7();
        let mut refusal = None;
        let store = &self.deps.store;
        let mut delay = REPORT_READ_RETRY_MIN;
        let expired = 'check: loop {
            let Some(revision) = proof.key.revision.checked_add(1) else {
                tracing::error!(session = %child, "owner_epoch_exhausted");
                return;
            };
            let mut expired = proof;
            expired.key.revision = revision;
            let EndEvidence::Waiting(wait) = proof.evidence else {
                return;
            };
            let cold = !self.sessions.has_slot(child);
            let observation = store
                .read(move |conn| {
                    let parked = cold
                        && fleet_store::sessions::get(conn, child)?
                            .is_some_and(|row| row.state == SessionState::Parked);
                    Ok((owner_snapshot(conn, child)?, parked))
                })
                .await;
            #[cfg(all(test, feature = "test-support"))]
            self.gates.background_observed.pause_bounded(child).await;
            let phase = 'observe: {
                match observation {
                    Ok((Some(current), parked))
                        if current.turn == Some(proof.turn) && current.wait == Some(wait) =>
                    {
                        if current.key == expired.key && current.phase == OwnerPhase::WaitClosed {
                            break 'check expired;
                        }
                        let key = proof.key;
                        let life = key.life.map(|life| (key.incarnation, life));
                        let live = life.is_some() && self.sessions.writer_life(child) == life;
                        let available = !current.reopening && current.dispatch_attempt.is_none();
                        let waiting = available
                            && current.key == proof.key
                            && current.phase == OwnerPhase::Waiting
                            && !current.slot_held;
                        let expiring =
                            current.key == expired.key && current.phase == OwnerPhase::WaitExpiring;
                        if expiring && refusal.is_some() {
                            return;
                        }
                        let fenced = current.provider_fence.is_some();
                        let ready = waiting && !fenced && refusal.is_none();
                        let parked = ready && parked && !self.sessions.has_slot(child);
                        if !(live && (expiring || ready) || parked) {
                            break 'observe Some(current.phase);
                        }
                        #[cfg(test)]
                        self.gates.background_expiring.pause(child).await;
                        let weak = Arc::downgrade(self);
                        let projection = move || {
                            if let Some(inner) = weak.upgrade() {
                                let mut state = inner.state.lock();
                                if let Some(run) = state.runs.get_mut(&child)
                                    && run.owned_wait == Some(proof)
                                    && run.background_epoch == epoch
                                {
                                    run.settling = true;
                                    run.pending_expiry = Some(expired);
                                    if let Some(wait) = &mut run.background_wait
                                        && wait.epoch == epoch
                                        && wait.proof == Some(proof)
                                    {
                                        wait.phase = ExpiryPhase::Applying;
                                    }
                                }
                            }
                        };
                        if parked {
                            let end = Write::EndOwner(Box::new(EndOwner {
                                operation,
                                session: child,
                                owner: proof.key,
                                turn: proof.turn,
                                evidence: proof.evidence,
                                disposition: EndDisposition::FailParkedWait,
                            }));
                            match store.write(WriteCmd::BrokerDelivery(Box::new(end))).await {
                                Ok(_) => {
                                    #[cfg(test)]
                                    self.gates.background_expiring.pause(child).await;
                                    projection();
                                    break 'check expired;
                                }
                                Err(fleet_store::StoreError::Refused(_)) => {
                                    refusal = Some(false);
                                    continue 'check;
                                }
                                Err(error) => {
                                    tracing::debug!(%child, %error, "wait_expiry_unknown");
                                }
                            }
                        } else if let Err(error) = self
                            .sessions
                            .expire_wait(child, Some(proof), operation, expiring, projection)
                            .await
                        {
                            let active = error.message == "background_wait_blocked";
                            if active || error.message == "background_wait_stale" {
                                #[cfg(all(test, feature = "test-support"))]
                                self.gates.background_refused.pause_bounded(child).await;
                                refusal = Some(active);
                                continue 'check;
                            }
                            tracing::debug!(session = %child, %error, "wait_expiry_unknown");
                        } else {
                            break 'check expired;
                        }
                    }
                    Ok(_) => break 'observe None,
                    Err(error) => {
                        tracing::warn!(session = %child, %error, "retrying expired background owner lookup");
                    }
                }
                tokio::select! {
                    () = self.deps.shutdown.cancelled() => return,
                    () = tokio::time::sleep(delay) => {}
                }
                delay = (delay * 2).min(REPORT_READ_RETRY_MAX);
                continue 'check;
            };
            let mut state = self.state.lock();
            if let Some(run) = state.runs.get_mut(&child)
                && let Some(wait) = run.background_wait.as_mut().filter(|w| w.epoch == epoch)
            {
                let met = wait.phase == ExpiryPhase::CheckingAgain;
                wait.phase = ExpiryPhase::Deferred;
                // While the store has the wait, the end of what is in the way asks again.
                let waits = matches!(phase, Some(OwnerPhase::Waiting | OwnerPhase::Reserved));
                run.background_wait.take_if(|_| !waits);
                if met {
                    self.ask_hour(&mut state, child);
                }
            }
            return;
        };
        let mut state = self.state.lock();
        if let Some(run) = state.runs.get_mut(&child).filter(|run| {
            Some(run.rec.generation) == expired.key.generation && run.background_epoch == epoch
        }) {
            if run.settlement_pending {
                run.pending_expiry = Some(expired);
                return;
            }
            let reason = Some("background_wait_timeout".into());
            let outcome = Outcome::new(DelegationStatus::Failed, reason);
            self.begin_durable_settlement_with(&mut state, child, outcome, Some(expired));
        }
    }

    /// The agent ended a turn that it started itself. If no turn follows in the quiet time, its
    /// answer closes the run, or its own open work (`open_work`) starts the hour again.
    pub(super) fn own_turn_ended(self: &Arc<Self>, child: SessionId, item: ItemId) {
        let quiet = tokio::time::sleep(OWN_TURN_QUIET);
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            let mut over = inner.deps.shutdown.run_until_cancelled(quiet).await;
            #[cfg(test)]
            let now = Some(tokio::time::Instant::now());
            #[cfg(test)]
            inner.gates.own_turn_asks.pause_with(child, now).await;
            // A session that opens or closes is looked at when that is over.
            while over.is_some() && inner.sessions.activity(child) == Activity::Settling {
                let next = tokio::time::sleep(REPORT_READ_RETRY_MAX);
                over = inner.deps.shutdown.run_until_cancelled(next).await;
            }
            if over.is_some() {
                let text = inner.excerpt_of(child, item).await;
                let since = Some(Uuid::now_v7());
                // The row reads idle before the hook of a next turn. The actor answers after it.
                let asked = inner.sessions.actor_step(child).await;
                #[cfg(test)]
                inner.gates.own_turn_acts.pause(child).await;
                let mut st = inner.state.lock();
                let row = inner.sessions.live_row(child);
                let (own, _) = Self::open_work(&st, child, row.as_ref());
                let met = st.away.contains_key(&child)
                    || inner.sessions.activity(child) == Activity::Settling;
                let ours = |run: &mut super::state::Run| run.owed.take_if(|o| *o == (item, true));
                let mut again = st.runs.get_mut(&child).and_then(ours).is_some();
                if asked.is_ok()
                    && again
                    && !met
                    && inner.waking_mail(&st, child).is_none()
                    && row
                        .as_ref()
                        .is_some_and(|row| row.state == SessionState::Idle)
                    && let Some(run) = st.runs.get_mut(&child).filter(|run| !run.settling)
                    && let Some((_, saved)) = &mut run.wait_completion
                    && saved.status == DelegationStatus::Completed
                {
                    (saved.item, saved.excerpt, saved.since) = (Some(item), text, since);
                    let timer = (run.background_wait)
                        .take_if(|w| matches!(w.phase, ExpiryPhase::Armed | ExpiryPhase::Deferred));
                    again = run.background_wait.is_some();
                    if !own {
                        inner.reconcile_parent_wait_locked(&mut st, child);
                    } else if timer.is_some() {
                        inner.wait_for_background(child, run);
                    }
                    // Something else is open: the hour goes on.
                    if let Some(run) = st.runs.get_mut(&child).filter(|run| !run.settling) {
                        run.background_wait = run.background_wait.take().or(timer);
                        again |= !own;
                    }
                }
                // The run is still open: an hour that is over counts now. A start in line asks later.
                let starts = (st.runs.get(&child)).is_some_and(|run| run.reservation.is_some());
                if again && !met && !starts && row.is_none_or(|row| !row.state.is_busy()) {
                    inner.ask_hour(&mut st, child);
                }
                // The next event asks for this look again.
                if let Some(run) = st.runs.get_mut(&child).filter(|_| again) {
                    run.owed = Some((item, false));
                }
            }
            #[cfg(test)]
            inner.gates.own_turn_checked.signal(child);
        });
    }

    /// The start of the answer item `item` of `session`, bounded.
    async fn excerpt_of(&self, session: SessionId, item: ItemId) -> String {
        let row = self
            .deps
            .store
            .read(move |conn| fleet_store::items::get(conn, session, item))
            .await;
        match row {
            Ok(Some(row)) => message_text(&row.item)
                .map(|t| truncate_bytes(&t, MAX_RESULT_EXCERPT).to_owned())
                .unwrap_or_default(),
            Ok(None) => String::new(),
            Err(e) => {
                tracing::warn!(%session, error = %e, "reading a delegate's answer failed");
                String::new()
            }
        }
    }

    // ---- session ends ----------------------------------------------------------

    /// Release the idle scan grant for this exact actor life.
    pub(super) fn release_idle_grant(&self, session: SessionId, life: (i64, i64)) {
        let mut state = self.state.lock();
        state.idle_wait_grants.retain(|child, (proof, _)| {
            (*child, proof.key.incarnation, proof.key.life) != (session, life.0, Some(life.1))
        });
        if let Some(run) = state.runs.get_mut(&session) {
            run.notify_wake_undo();
        }
    }

    pub(super) fn cancel_child_retries(self: &Arc<Self>, st: &mut State, parent: SessionId) {
        let retries: Vec<_> = st
            .runs
            .values_mut()
            .filter(|run| run.rec.parent == parent)
            .filter_map(|run| {
                let wait = run.cancel_retry()?;
                Some((run.rec.root, run.rec.child, wait))
            })
            .collect();
        for (root, child, wait) in retries {
            st.remove_retry(root, child, wait);
            self.reconcile_retry(child);
        }
        self.publish_waits(st);
    }

    /// Apply session-end changes that must precede a reopen.
    pub(super) fn left(self: &Arc<Self>, ev: &SessionEnd, shutting_down: bool) -> EndScope {
        if let Some(life) = ev.writer_life.filter(|_| ev.state == SessionState::Parked) {
            self.release_idle_grant(ev.session, life);
        }
        let ended = matches!(
            ev.state,
            SessionState::Stopped | SessionState::Failed { .. }
        );
        let delivery = self.delivery.get().is_some();
        if !ended {
            if !delivery {
                return EndScope::Legacy;
            }
            if !ev.turn_cut {
                return EndScope::IdlePark;
            }
        }
        let mut st = self.state.lock();
        // Without any input in the store, the launch task ends the run, with its error. A reopen
        // waits for that.
        let note = st.intents.get(&ev.session).map(|note| &*note.reason);
        let launch = ev.unused.is_some() && note == Some("launch_failed");
        let scope = if delivery {
            EndScope::Delivery(st.runs.get_mut(&ev.session).map(|run| {
                run.notify_wake_undo();
                run.settling |= launch;
                // The cut turn came after the answer that is owed a look.
                run.owed = None;
                let stamp = Uuid::now_v7();
                run.pending_end = Some(stamp);
                (GenerationId::from(&run.rec), stamp)
            }))
        } else {
            EndScope::Legacy
        };
        if !ended {
            return scope;
        }
        if ev.state == SessionState::Stopped && !shutting_down {
            self.drop_waiting_messages(&mut st, ev.session);
            self.tell_held(ev.session);
        }
        if delivery {
            st.senders.remove(&ev.session);
            let why = if ev.state == SessionState::Stopped {
                "the delegate was stopped"
            } else {
                "the session of the delegate failed"
            };
            st.cancel_waiting_person_sends(ev.session, why, |_| true);
        }
        // It can no longer take notices or messages; delegates it started
        // keep running and their records stay unnotified until a reopen
        // loads them (a report the reopen could not load stays, held).
        st.drop_batch(ev.session);
        self.close_mail(&mut st, ev.session, true);
        if st.kids_of(ev.session) > 0 {
            st.away.insert(ev.session, Away::Stopped);
            self.cancel_child_retries(&mut st, ev.session);
        }
        // A delegate's end is recorded here, before anything can reopen it
        // (a reopen clears the record, `hold_undelivered`): a message that
        // read it as parked is refused under this lock, and a run that finds
        // it ended settles from it (`run_ended`).
        if ev.parent.is_some()
            && let Some((status, reason, silent)) =
                Self::end_outcome(ev, st.intents.get(&ev.session), shutting_down)
        {
            st.note_end(
                ev.session,
                super::state::Ended {
                    status,
                    reason,
                    silent,
                    at: std::time::Instant::now(),
                    proof: ev.owned,
                },
            );
        }
        if matches!(scope, EndScope::Delivery(None)) {
            st.intents.remove(&ev.session);
        }
        scope
    }

    fn on_session_end(self: &Arc<Self>, ev: &SessionEnd, scope: EndScope, shutting_down: bool) {
        if matches!(scope, EndScope::IdlePark) {
            self.state.lock().park_mail(ev.session);
            self.resume_held(ev.session);
            return;
        }
        let ended = matches!(
            ev.state,
            SessionState::Stopped | SessionState::Failed { .. }
        );
        let mut st = self.state.lock();
        match scope {
            EndScope::Legacy if ended => {
                st.senders.remove(&ev.session);
            }
            EndScope::Legacy | EndScope::IdlePark => {}
            EndScope::Delivery(target) => {
                let current = st.runs.get_mut(&ev.session);
                if current.is_none() && target.is_none() {
                    return;
                }
                match (current, target) {
                    (Some(run), Some((key, stamp)))
                        if GenerationId::from(&run.rec) == key
                            && run.pending_end == Some(stamp) =>
                    {
                        run.pending_end = None;
                    }
                    (current, target) => {
                        tracing::debug!(
                            session = %ev.session,
                            end_generation = ?target.map(|(key, _)| key.generation),
                            current_generation = ?current.map(|run| run.rec.generation),
                            "session end is outside the current delegation life"
                        );
                        return;
                    }
                }
            }
        }
        let mut intent = st.intents.remove(&ev.session);
        // Not the launch failed, but Fleet stops. Without a turn, the next start ends the run: the
        // store then proves that the delegate did not get its task, and the parent hears it.
        if shutting_down
            && intent.take_if(|i| i.reason == "launch_failed").is_some()
            && ev.owned.is_none()
        {
            return;
        }
        let ending = Self::end_outcome(ev, intent.as_ref(), shutting_down);
        if let Some(proof) = ev.owned {
            if st
                .runs
                .get(&ev.session)
                .is_some_and(|run| !run.settling && run.matches_owner(proof.key))
            {
                let outcome = ending.map_or_else(
                    || {
                        Outcome::new(
                            DelegationStatus::Stopped,
                            Some(
                                if shutting_down && ev.continued {
                                    DAEMON_RESTARTED_AGAIN
                                } else if shutting_down {
                                    DAEMON_RESTARTED
                                } else {
                                    "interrupted"
                                }
                                .into(),
                            ),
                        )
                    },
                    |(status, reason, silent)| Outcome::new(status, Some(reason)).silent(silent),
                );
                self.begin_durable_settlement_with(&mut st, ev.session, outcome, Some(proof));
            }
            return;
        }
        let outcome = match st.runs.get(&ev.session) {
            Some(run) if !run.settling => match &ev.state {
                SessionState::Stopped | SessionState::Failed { .. } => {
                    ending.map(|(status, reason, silent)| {
                        Outcome::new(status, Some(reason)).silent(silent)
                    })
                }
                // Parked while idle: still resumable, nothing ended. A
                // park that cut a turn short is a shutdown.
                SessionState::Parked if ev.turn_cut && !shutting_down => Some(Outcome::new(
                    DelegationStatus::Stopped,
                    Some("interrupted".into()),
                )),
                _ => None,
            },
            _ => None,
        };
        if let Some(outcome) = outcome {
            if let Some(owner) = &ev.unused {
                self.cancel_unused_reservation(&mut st, ev.session, outcome, **owner);
            } else {
                self.settle_locked(st, ev.session, outcome);
            }
        } else {
            self.reconcile_parent_wait_locked(&mut st, ev.session);
        }
    }

    // ---- stuck runs ------------------------------------------------------------

    /// What a look sees of a run that holds a slot or an end, or is first in line with a free slot,
    /// when nothing works on it. `None`: something works, or a helper can still wake the run.
    fn stuck(&self, st: &State, child: SessionId) -> Option<Seen> {
        let run = (st.runs.get(&child)).filter(|_| self.delivery.get().is_some())?;
        let first = st.trees.get(&run.rec.root).is_some_and(|tree| {
            tree.running < self.limits().tree_concurrency_cap()
                && tree.queue.front().is_some_and(|job| job.owner() == child)
        });
        let row = self.sessions.live_row(child);
        let works = Arc::strong_count(&run.works) > 1
            || (run.wake_undo.as_ref()).is_some_and(|undo| !undo.notify.is_closed())
            || st.kids_of(child) > 0
            || self.sessions.activity(child) == Activity::Settling
            || row.as_ref().is_some_and(|row| !row.background.is_empty())
            || row.is_some() && !self.sessions.idle_without_input(child);
        let seen = Seen {
            generation: run.rec.generation,
            slot: run.reservation.as_ref().map(SlotReservation::id),
            settling: run.settling,
            pending_end: run.pending_end.is_some(),
            active: row.map(|row| row.last_active_at),
        };
        let held = seen.slot.is_some() || seen.settling || seen.pending_end || first;
        (held && !works).then_some(seen)
    }

    /// One look at all runs. It starts nothing and writes nothing.
    pub(super) async fn look_at_runs(self: &Arc<Self>) {
        let runs: Vec<_> = self.state.lock().runs.keys().copied().collect();
        for child in runs {
            self.look_for_silence(child);
            if let Some(seen) = self.look(child) {
                let inner = Arc::clone(self);
                tokio::spawn(async move {
                    inner.end_stuck(child, seen).await;
                    #[cfg(test)]
                    inner.gates.stuck_checked.signal(child);
                });
            }
            tokio::task::yield_now().await;
        }
    }

    fn look(&self, child: SessionId) -> Option<Seen> {
        let mut st = self.state.lock();
        let seen = self.stuck(&st, child);
        let run = st.runs.get_mut(&child)?;
        let same = seen.is_some() && run.stuck.0 == seen;
        let looks = if same { run.stuck.1 + 1 } else { 1 };
        // Without a proof it is tried again later.
        run.stuck = (seen, looks % STUCK_LOOKS);
        seen.filter(|_| looks == STUCK_LOOKS)
    }

    /// Counts the looks that see no new sign of work. Tells the clients when the mark comes or goes,
    /// but no agent, and ends nothing.
    fn look_for_silence(&self, child: SessionId) {
        let mut st = self.state.lock();
        let row = self.sessions.live_row(child);
        let own = Self::own_work(row.as_ref());
        let Some(run) = st.runs.get(&child) else {
            return;
        };
        let waits = run.retry_wait.is_some() || run.rec.waiting_on.is_some();
        // A report behind a turn is no reason for the turn. A run that did not start has none.
        let reason = match row.as_ref().map(|row| &row.state) {
            _ if own || run.rec.status == DelegationStatus::Queued => true,
            Some(SessionState::AwaitingApproval { .. }) => true,
            Some(SessionState::Running { .. }) => st.kids_of(child) > 0,
            _ => waits || Self::open_work(&st, child, None).1,
        };
        let seen = (!reason).then(|| (run.rec.generation, row.map(|row| row.last_active_at)));
        if let Some(run) = st.runs.get_mut(&child) {
            let same = seen.is_some() && run.silence.0 == seen;
            let looks = run.silence.1.saturating_add(1);
            let was = run.silent();
            run.silence = (seen, if same { looks } else { 0 });
            if run.silent() != was {
                let mut rec = run.rec.clone();
                rec.silent = run.silent();
                st.index_wait(child);
                // Under the lock: the record of a later end comes after it.
                self.deps.bus.publish(EventBody::DelegationUpserted(rec));
            }
        }
    }

    /// Whether `run` shows no sign of work now: the last look said so, no sign came since, and its
    /// end is not being stored. `Run::silent` does not ask for the end: a run whose end is refused
    /// goes on, so it must stay in the index.
    pub(super) fn shows_silence(&self, run: &super::state::Run) -> bool {
        let (id, seen) = (run.rec.child, run.silence.0.map(|(_, sign)| sign));
        let last = || self.sessions.live_row(id).map(|row| row.last_active_at);
        run.silent() && !run.settling && seen == Some(last())
    }

    /// The delegates in `rows` whose run still shows no sign of work.
    pub(super) fn silent_delegates(&self, rows: &[Delegation]) -> HashSet<SessionId> {
        let st = self.state.lock();
        let runs = rows.iter().filter_map(|row| st.runs.get(&row.child));
        let silent = runs.filter(|run| self.shows_silence(run));
        silent.map(|run| run.rec.child).collect()
    }

    /// Ends a stuck run with the proof of the store. A turn, a start, a reopen or another end goes
    /// first. Without a proof the run stays.
    async fn end_stuck(self: &Arc<Self>, child: SessionId, seen: Seen) {
        let log = |proof: &dyn std::fmt::Debug| {
            tracing::warn!(session = %child, ?seen, looks = STUCK_LOOKS, ?proof, "stuck run");
        };
        #[cfg(test)]
        self.gates.stuck_acting.pause(child).await;
        let (id, jobs) = {
            let mut st = self.state.lock();
            if self.stuck(&st, child) != Some(seen) {
                return;
            }
            let rec = st.runs[&child].rec.clone();
            // Perhaps the line only missed its event.
            let jobs = self.pump(&mut st, rec.root, self.limits().tree_concurrency_cap());
            self.publish_waits(&mut st);
            (GenerationId::from(&rec), jobs)
        };
        if !jobs.is_empty() {
            log(&"a free slot");
            return self.launch(jobs);
        }
        let known = self.deps.store.read(move |conn| stuck_run(conn, id)).await;
        #[cfg(test)]
        self.gates.stuck_read.pause(child).await;
        let same = self.stuck(&self.state.lock(), child) == Some(seen);
        let proof = match known {
            Ok(StuckRun::Unused) => None,
            Ok(StuckRun::Proved(key, turn, evidence)) => Some(OwnedEnd {
                key,
                turn,
                evidence,
            }),
            Ok(StuckRun::Ended(row)) if same => {
                let Generation { record, report, .. } = *row;
                let finish = |st: &mut State| {
                    let end = self.stuck(st, child) == Some(seen);
                    end.then(|| self.finish_settlement(st, record, SettlementState::Committed))
                };
                let done = self.reconcile_settlement_report_with(id, report, finish);
                if let Some(settled) = done.await {
                    log(&"the stored end");
                    self.follow(settled);
                }
                return;
            }
            Ok(StuckRun::Open | StuckRun::Ended(_)) | Err(_) => return log(&"none, the run stays"),
        };
        let mut st = self.state.lock();
        let same = self.stuck(&st, child) == Some(seen);
        let Some(run) = st.runs.get_mut(&child).filter(|_| same) else {
            return;
        };
        let mut outcome = Outcome::new(DelegationStatus::Failed, Some(STUCK.into()));
        outcome.excerpt = (run.answer).map_or(NO_ANSWER.into(), |_| String::new());
        run.retire_wait_settlement();
        log(&proof.map(|end| (end.turn, end.evidence)));
        self.begin_durable_settlement_with(&mut st, child, outcome, proof);
    }

    // ---- settling --------------------------------------------------------------

    /// Settles `child` and performs the follow-up work outside the lock.
    pub(super) fn settle_and_follow(self: &Arc<Self>, child: SessionId, outcome: Outcome) {
        self.settle_locked(self.state.lock(), child, outcome);
    }

    pub(super) fn finish_rowless_launch(self: &Arc<Self>, child: SessionId, grant: ReservationId) {
        let settled = {
            let mut st = self.state.lock();
            let Some(run) = st.runs.get(&child).filter(|run| {
                run.reservation
                    .as_ref()
                    .is_some_and(|reservation| reservation.id() == grant)
            }) else {
                return;
            };
            let mut record = run.rec.clone();
            record.status = DelegationStatus::Failed;
            self.finish_settlement(&mut st, record, SettlementState::Committed)
        };
        self.follow(settled);
    }

    pub(super) fn settle_locked(
        self: &Arc<Self>,
        mut st: MutexGuard<'_, State>,
        child: SessionId,
        outcome: Outcome,
    ) {
        if self.delivery.get().is_none() {
            let Some(record) = self.settlement_record(&st, child, outcome) else {
                return;
            };
            let settled = self.finish_settlement(&mut st, record, SettlementState::Legacy);
            drop(st);
            self.follow(settled);
            return;
        }
        self.begin_durable_settlement(&mut st, child, outcome);
    }

    fn begin_durable_settlement(
        self: &Arc<Self>,
        st: &mut State,
        child: SessionId,
        outcome: Outcome,
    ) {
        let proof = st.runs.get(&child).and_then(|run| {
            st.ends
                .get(&child)
                .filter(|_| run.pending_end.is_some())
                .and_then(|ended| ended.proof)
                .filter(|proof| run.matches_owner(proof.key))
                .or(run.owned_wait)
        });
        self.begin_durable_settlement_with(st, child, outcome, proof);
    }

    pub(super) fn begin_durable_settlement_with(
        self: &Arc<Self>,
        st: &mut State,
        child: SessionId,
        outcome: Outcome,
        proof: Option<OwnedEnd>,
    ) {
        if let Some(run) = st.runs.get_mut(&child)
            && !run.settlement_pending
            && proof.is_some()
            && proof == run.owned_wait
            && let Some(undo) = &mut run.wake_undo
            && !undo.notify.is_closed()
        {
            run.settling = true;
            run.settlement_pending = true;
            run.settlement_status = outcome.status;
            undo.settlement = Some(Box::new(outcome));
            return;
        }
        self.begin_durable_settlement_proved(st, child, outcome, proof.map(SettlementProof::Turn));
    }

    pub(super) fn cancel_unused_reservation(
        self: &Arc<Self>,
        st: &mut State,
        child: SessionId,
        outcome: Outcome,
        owner: fleet_store::broker_delivery::InputOwner,
    ) {
        if st
            .runs
            .get(&child)
            .is_some_and(|run| !run.settling && run.matches_owner(owner))
        {
            if outcome.reason.as_deref() == Some("cancelled_before_submission")
                && let Some(run) = st.runs.get_mut(&child)
            {
                run.resume_after_stop = true;
            }
            self.begin_durable_settlement_proved(
                st,
                child,
                outcome,
                Some(SettlementProof::Unused(owner)),
            );
        }
    }

    fn begin_durable_settlement_proved(
        self: &Arc<Self>,
        st: &mut State,
        child: SessionId,
        outcome: Outcome,
        proof: Option<SettlementProof>,
    ) {
        let (exhausted, since) = (outcome.capacity_exhausted, outcome.since);
        let Some(record) = self.settlement_record(st, child, outcome) else {
            return;
        };
        let Some(run) = st.runs.get_mut(&child) else {
            return;
        };
        let proof = proof.or_else(|| {
            matches!(
                record.status,
                DelegationStatus::Stopped | DelegationStatus::Failed
            )
            .then(|| {
                run.reservation
                    .as_ref()
                    .map(|grant| SettlementProof::UnusedCandidate(grant.id()))
            })
            .flatten()
        });
        run.settling = true;
        run.report_park_pending = false;
        run.settlement_pending = true;
        run.settlement_status = record.status;
        if let Some(end) = run.installing {
            self.release_install(run, end);
        }
        run.background_wait
            .take_if(|wait| matches!(wait.phase, ExpiryPhase::Armed | ExpiryPhase::Deferred));
        run.wait_completion = None;
        run.settlement_retry = proof
            .and_then(SettlementProof::waiting)
            .map(|_| Arc::default());
        let ticket = self.persist.settle_tracked(record.clone(), proof, since);
        let signal = run.settlement_retry.clone();
        let inner = Arc::clone(self);
        // The store repeats an end until it has a verdict, but only an end with a proof.
        let works = proof.is_some().then(|| run.works.clone());
        tokio::spawn(inner.run_settlement(record, proof, ticket, exhausted, signal, works));
    }

    async fn run_settlement(
        self: Arc<Self>,
        record: Delegation,
        proof: Option<SettlementProof>,
        mut ticket: SettlementTicket,
        exhausted: bool,
        signal: Option<Arc<tokio::sync::Notify>>,
        _works: Option<Guard>,
    ) {
        let inner = self;
        let child = record.child;
        let waiting = proof
            .and_then(SettlementProof::waiting)
            .zip(signal.as_ref())
            .filter(|_| record.reason.as_deref() != Some("background_wait_timeout"));
        let mut failures = 0_u32;
        let mut backoff = REPORT_READ_RETRY_MIN;
        loop {
            let (operation, mut ack, activation_checked) = ticket;
            let generation = GenerationId::from(&record);
            let same_run = |run: &super::state::Run| {
                run.settlement_pending
                    && GenerationId::from(&run.rec) == generation
                    && match (&signal, &run.settlement_retry) {
                        (Some(ours), Some(active)) => Arc::ptr_eq(ours, active),
                        // One end of a generation is pending at a time, also after a reopen.
                        (None, None) => true,
                        _ => false,
                    }
            };
            let ack_result = tokio::time::timeout(SETTLEMENT_ACK_BUDGET, &mut ack).await;
            let mut verdict = if let Ok(Ok(verdict)) = ack_result {
                verdict
            } else if activation_checked.load(std::sync::atomic::Ordering::Acquire) {
                inner
                    .read_settlement_verdict(operation, generation, proof.is_some())
                    .await
            } else {
                SettlementCommit::Unresolved
            };
            if matches!(
                verdict,
                SettlementCommit::Unresolved | SettlementCommit::Refused
            ) {
                use fleet_store::broker_delivery::{GenerationState, generation as lookup};
                let store = &inner.deps.store;
                let stopped = record.status == DelegationStatus::Stopped;
                let retry_expiry = async || {
                    let waiting = inner.state.lock().runs.get(&child).and_then(|run| {
                        (same_run(run) && run.pending_expiry.is_none()).then_some(run.owned_wait?)
                    });
                    let mut observed = None;
                    if let Some(mut end) = waiting
                        && let Some(Ok(Some(owner))) = inner
                            .deps
                            .shutdown
                            .run_until_cancelled(store.read(move |db| owner_snapshot(db, child)))
                            .await
                        && owner.phase == OwnerPhase::WaitExpiring
                        && inner.released_wait(child).await
                        && owner.turn == Some(end.turn)
                        && owner.wait.map(EndEvidence::Waiting) == Some(end.evidence)
                    {
                        end.key.revision = owner.key.revision;
                        observed = (end.key == owner.key).then_some(end);
                    }
                    let mut st = inner.state.lock();
                    if let Some(run) = st.runs.get_mut(&child).filter(|run| same_run(run))
                        && let Some(end) = run.pending_expiry.or(observed)
                    {
                        run.pending_expiry = Some(end);
                        run.settlement_pending = false;
                        let reason = Some("background_wait_timeout".into());
                        let outcome = Outcome::new(DelegationStatus::Failed, reason);
                        inner.begin_durable_settlement_with(&mut st, child, outcome, Some(end));
                        return true;
                    }
                    false
                };
                if stopped && verdict == SettlementCommit::Refused && retry_expiry().await {
                    return;
                }
                if record.reason.as_deref() == Some("background_wait_timeout")
                    && let Ok(Some(row)) = store.read(move |db| lookup(db, generation)).await
                    && row.state == GenerationState::Settled
                    && row.record.status == DelegationStatus::Stopped
                    && row.record.reason.as_deref() == Some("stale_owner_released")
                {
                    return;
                }
                if verdict != SettlementCommit::Refused || waiting.is_none() {
                    tracing::error!(
                        ?generation,
                        ?operation,
                        ?verdict,
                        "storage_error: exact settlement unconfirmed; keeping the charge"
                    );
                }
                let waiters = inner
                    .state
                    .lock()
                    .runs
                    .get_mut(&child)
                    .filter(|run| same_run(run))
                    .filter(|_| verdict != SettlementCommit::Refused || waiting.is_none())
                    .map(|run| std::mem::take(&mut run.settlement_waiters))
                    .unwrap_or_default();
                for waiter in waiters {
                    let _ = waiter.send(false);
                }
                let mut ack_pending = ack_result.is_err();
                let mut delay = REPORT_READ_RETRY_MIN;
                while verdict == SettlementCommit::Unresolved {
                    if !inner.state.lock().runs.get(&child).is_some_and(same_run) {
                        return;
                    }
                    verdict = tokio::select! {
                        () = inner.deps.shutdown.cancelled() => return,
                        result = &mut ack, if ack_pending => {
                            ack_pending = false;
                            result.unwrap_or(SettlementCommit::Unresolved)
                        },
                        () = tokio::time::sleep(delay) => {
                            delay = (delay * 2).min(REPORT_READ_RETRY_MAX);
                            if activation_checked.load(std::sync::atomic::Ordering::Acquire) {
                                inner.read_settlement_verdict(operation, generation, proof.is_some()).await
                            } else {
                                SettlementCommit::Unresolved
                            }
                        }
                    };
                }
                if stopped && verdict == SettlementCommit::Refused && retry_expiry().await {
                    return;
                }
            }
            let confirmed = matches!(
                verdict,
                SettlementCommit::Committed { .. } | SettlementCommit::ClosedBeforeAdmission
            );
            let post_exhausted = async {
                let message = format!("{RETRY_EXHAUSTED_TEXT} ({CAPACITY_COUNT})");
                inner
                    .capacity_notice(child, RETRY_EXHAUSTED_CODE, message)
                    .await;
            };
            #[cfg(test)]
            inner.gates.settlement_receipt_ready.pause(child).await;
            if verdict == SettlementCommit::OwnTurn {
                let mut state = inner.state.lock();
                let ended = state.ends.get(&child).cloned();
                if let Some(run) = state.runs.get_mut(&child).filter(|run| same_run(run)) {
                    // Nothing looks at a session that has ended: its run ends as the session did.
                    if let Some(end) = ended {
                        run.settlement_pending = false;
                        let outcome = Outcome::new(end.status, Some(end.reason)).silent(end.silent);
                        inner.begin_durable_settlement(&mut state, child, outcome);
                        return;
                    }
                    // The run waits again. Only the look after that turn closes it.
                    run.retire_wait_settlement();
                    let outcome = Outcome::new(DelegationStatus::Completed, None);
                    run.wait_completion = run.observed_turn().map(|turn| (turn, outcome));
                    inner.wait_for_background(child, run);
                    // That turn can be over, and its look can have met the end on its way.
                    inner.ask_hour(&mut state, child);
                    drop(state);
                    inner.resume_held(child);
                    inner.after_idle(child);
                    return;
                }
                verdict = SettlementCommit::Refused;
            }
            if verdict == SettlementCommit::Refused
                && let Some((original, signal)) = waiting
            {
                failures = failures.saturating_add(1);
                if failures.is_power_of_two() {
                    tracing::warn!(?generation, failures, "retrying refused wait settlement");
                }
                let next = inner.retry_wait_settlement(
                    &record,
                    operation,
                    original,
                    signal,
                    same_run,
                    &mut backoff,
                );
                let retry = tokio::select! {
                    biased;
                    () = inner.deps.shutdown.cancelled() => None,
                    retry = next => retry,
                };
                if let Some(next) = retry {
                    ticket = next;
                    continue;
                }
                let mut state = inner.state.lock();
                if !inner.closing()
                    && let Some(run) = state.runs.get_mut(&child).filter(|run| same_run(run))
                {
                    run.retire_wait_settlement();
                }
                #[cfg(test)]
                inner.gates.settlement_exit.signal(child);
                return;
            }
            let not_started = (verdict == SettlementCommit::ClosedBeforeAdmission
                && !record.notified)
                .then(|| (record.status, record.reason.clone().unwrap_or_default()));
            if let Some((status, reason)) = &not_started {
                let line = not_started_line(child, *status == DelegationStatus::Failed, reason);
                inner.told(generation.parent, line, false);
            }
            let finish = |st: &mut State, state| {
                let run = st.runs.get_mut(&child).filter(|run| same_run(run))?;
                let waiters = std::mem::take(&mut run.settlement_waiters);
                Some((inner.finish_settlement(st, record, state), waiters))
            };
            let settlement = match verdict {
                SettlementCommit::Committed { report } => {
                    inner
                        .reconcile_settlement_report_with(generation, report, |st| {
                            finish(st, SettlementState::Committed)
                        })
                        .await
                }
                SettlementCommit::ClosedBeforeAdmission => {
                    finish(&mut inner.state.lock(), SettlementState::Committed)
                }
                SettlementCommit::Quarantined => {
                    finish(&mut inner.state.lock(), SettlementState::Quarantined)
                }
                _ => return,
            };
            let Some((settled, waiters)) = settlement else {
                return;
            };
            inner.follow(settled);
            // Mail that no turn of the run took. A follow-up takes it.
            if !inner.state.lock().runs.contains_key(&child) {
                inner.state.lock().mail_tries.remove(&child);
                inner.spawn_mail(child, true);
            }
            for waiter in waiters {
                let _ = waiter.send(confirmed);
            }
            #[cfg(test)]
            inner.gates.settlement_published.pause(child).await;
            if exhausted && confirmed {
                post_exhausted.await;
            }
            if let Some((status, reason)) = not_started {
                Box::pin(inner.tell_not_started(generation.parent, child, status, &reason)).await;
            }
            break;
        }
    }

    async fn released_wait(&self, child: SessionId) -> bool {
        use fleet_store::broker_delivery::{WaitExpiryState, wait_expiry_state};

        let read = self.deps.store.read(move |db| wait_expiry_state(db, child));
        let state = self.deps.shutdown.run_until_cancelled(read).await;
        matches!(state, Some(Ok(WaitExpiryState::Marked)))
    }

    async fn retry_wait_settlement(
        self: &Arc<Self>,
        record: &Delegation,
        operation: Uuid,
        original: OwnedEnd,
        retry: &tokio::sync::Notify,
        same_run: impl Fn(&super::state::Run) -> bool,
        delay: &mut Duration,
    ) -> Option<SettlementTicket> {
        use fleet_store::broker_delivery::{WaitingTurn, WakeReservation};

        let child = record.child;
        let EndEvidence::Waiting(wait) = original.evidence else {
            return None;
        };
        let store = &self.deps.store;
        while self.state.lock().runs.get(&child).is_some_and(&same_run) {
            let notified = tokio::select! {
                biased;
                () = retry.notified() => true,
                elapsed = self.retry_report_read(delay) => {
                    elapsed.then_some(())?;
                    false
                }
            };
            #[cfg(test)]
            self.gates
                .settlement_trigger
                .pause_with(child, notified)
                .await;
            let Ok(snapshot) = store.read(move |db| owner_snapshot(db, child)).await else {
                continue;
            };
            let owner = snapshot?;
            let awaiting_close =
                owner.phase == OwnerPhase::WaitExpiring && !self.released_wait(child).await;
            let claim = {
                let mut state = self.state.lock();
                let run = state.runs.get_mut(&child).filter(|run| same_run(run))?;
                let mut end = run.owned_wait?;
                if self.closing()
                    || end.turn != original.turn
                    || end.evidence != original.evidence
                    || end.key.incarnation != original.key.incarnation
                    || owner.key.incarnation != original.key.incarnation
                    || owner.key.generation != Some(record.generation)
                    || owner.key.generation != original.key.generation
                    || owner.key.parent != Some(record.parent)
                    || owner.key.parent_incarnation != original.key.parent_incarnation
                    || owner.turn != Some(original.turn)
                    || owner.wait != Some(wait)
                {
                    return None;
                }
                if owner.reopening || owner.provider_fence.is_some() || run.wake_undo.is_some() {
                    continue;
                }
                match owner.phase {
                    OwnerPhase::WaitExpiring | OwnerPhase::WaitClosed => {
                        end.key.revision = owner.key.revision;
                        if awaiting_close || end.key != owner.key {
                            continue;
                        }
                        run.pending_expiry = Some(end);
                        run.settlement_pending = false;
                        let reason = Some("background_wait_timeout".into());
                        let outcome = Outcome::new(DelegationStatus::Failed, reason);
                        self.begin_durable_settlement_with(&mut state, child, outcome, Some(end));
                        return None;
                    }
                    OwnerPhase::Waiting => {
                        if owner.key.revision < end.key.revision {
                            continue;
                        }
                        end.key = owner.key;
                        let proof = Some(SettlementProof::Turn(end));
                        // The same ID: the store still sees a turn since the first try.
                        let id = Some(operation);
                        return Some(self.persist.settle_tracked(record.clone(), proof, id));
                    }
                    OwnerPhase::Reserved if notified || !run.matches_owner(owner.key) => continue,
                    OwnerPhase::Reserved => WakeReservation {
                        operation: run.wake_operation?,
                        receiver: child,
                        predecessor: end.key,
                        waiting: WaitingTurn {
                            stamp: end.turn,
                            wait,
                        },
                        reservation: owner.key.reservation?,
                    },
                    _ => return None,
                }
            };
            if self.restore_continuation(&claim, None).await.is_ok() {
                let jobs = self.undo_wake_locked(&mut self.state.lock(), child, claim.reservation);
                self.launch(jobs);
            }
        }
        None
    }

    async fn read_settlement_verdict(
        &self,
        operation: Uuid,
        generation: GenerationId,
        owned: bool,
    ) -> SettlementCommit {
        let read = self.deps.store.read(move |conn| {
            if let Some(receipt) = settlement_receipt(conn, operation)? {
                return Ok(if GenerationId::from(&receipt.record) == generation {
                    SettlementCommit::Committed {
                        report: receipt.report,
                    }
                } else {
                    SettlementCommit::Refused
                });
            }
            if owned
                && fleet_store::broker_delivery::owned_quarantine_receipt(
                    conn, operation, generation,
                )?
            {
                return Ok(SettlementCommit::Quarantined);
            }
            Ok(SettlementCommit::Unresolved)
        });
        match tokio::time::timeout(REPORT_REOPEN_READ_BUDGET, read).await {
            Ok(Ok(verdict)) => verdict,
            Ok(Err(error)) => {
                tracing::debug!(?generation, %error, "settlement receipt read unavailable");
                SettlementCommit::Unresolved
            }
            Err(_) => SettlementCommit::Unresolved,
        }
    }

    pub(super) async fn finish_wait_stop(self: Arc<Self>, owner: OwnerSnapshot, row: Generation) {
        let id = GenerationId::from(&row.record);
        let finish = |st: &mut State| {
            let run = st.runs.get_mut(&id.child)?;
            let mut proof = run.owned_wait?;
            proof.key.revision = proof.key.revision.checked_add(1)?;
            if GenerationId::from(&run.rec) != id
                || run.background_wait.as_ref().is_some_and(|wait| {
                    matches!(wait.phase, ExpiryPhase::Armed | ExpiryPhase::Deferred)
                        || wait.epoch != run.background_epoch
                        || wait.proof != run.owned_wait
                })
                || (proof.key, Some(proof.turn)) != (owner.key, owner.turn)
                || proof.evidence != EndEvidence::Waiting(owner.wait?)
            {
                return None;
            }
            let waiters = std::mem::take(&mut run.settlement_waiters);
            let settled = self.finish_settlement(st, row.record, SettlementState::Committed);
            Some((settled, waiters))
        };
        let apply = self.reconcile_settlement_report_with(id, row.report, finish);
        if let Some((settled, waiters)) = apply.await {
            self.follow(settled);
            for waiter in waiters {
                let _ = waiter.send(true);
            }
        }
    }

    pub(super) async fn reconcile_settlement_report(
        self: &Arc<Self>,
        generation: GenerationId,
        report: bool,
    ) {
        self.reconcile_settlement_report_with(generation, report, |_| ())
            .await;
    }

    async fn reconcile_settlement_report_with<Output>(
        self: &Arc<Self>,
        generation: GenerationId,
        report: bool,
        finish: impl FnOnce(&mut State) -> Output,
    ) -> Output {
        let parent = generation.parent;
        let mut delay = REPORT_READ_RETRY_MIN;
        #[cfg(test)]
        let children_at_publication;
        let settled = {
            let (mut st, entry) = loop {
                let snapshot = {
                    let mut st = self.state.lock();
                    if !report || self.settlement_report_hold(&st, generation, None).is_none() {
                        break (st, None);
                    }
                    let batch = st.notices_of(parent, tokio::time::Instant::now().into_std());
                    (batch.life, batch.read_revision)
                };
                let result = tokio::select! {
                    () = self.deps.shutdown.cancelled() => return finish(&mut self.state.lock()),
                    result = tokio::time::timeout(REPORT_REOPEN_READ_BUDGET, self.read_late_report(generation)) => result,
                };
                let Ok(Ok(entry)) = result else {
                    if delay == REPORT_READ_RETRY_MIN {
                        tracing::warn!(?generation, "retrying a late settlement report read");
                    }
                    if !self.retry_report_read(&mut delay).await {
                        return finish(&mut self.state.lock());
                    }
                    continue;
                };
                #[cfg(test)]
                self.gates.late_snapshot.pause(parent).await;
                let st = self.state.lock();
                if st
                    .notices
                    .get(&parent)
                    .map(|batch| (batch.life, batch.read_revision))
                    != Some(snapshot)
                {
                    continue;
                }
                let entry = entry.and_then(|mut entry| {
                    entry.hold =
                        self.settlement_report_hold(&st, generation, Some(entry.status))?;
                    if st.runs.get(&generation.child).is_some_and(|run| {
                        run.settlement_pending && GenerationId::from(&run.rec) == generation
                    }) && let ReportTiming::Recovered(finished) = entry.timing
                    {
                        entry.timing = ReportTiming::Queued(finished);
                    }
                    if entry.retried {
                        entry.hold = Hold::ForPerson;
                    }
                    Some(entry)
                });
                break (st, entry);
            };
            self.apply_late_receipt(&mut st, generation, entry);
            let settled = finish(&mut st);
            #[cfg(test)]
            {
                children_at_publication = st.kids_of(parent);
            }
            settled
        };
        self.repin(parent);
        #[cfg(test)]
        self.gates
            .settlement_report_visible
            .pause_with(generation.child, children_at_publication)
            .await;
        settled
    }

    fn settlement_report_hold(
        &self,
        st: &State,
        generation: GenerationId,
        status: Option<DelegationStatus>,
    ) -> Option<Hold> {
        if self.closing() {
            return None;
        }
        match st.away.get(&generation.parent) {
            Some(Away::Stopped) => st.runs.get(&generation.child).and_then(|run| {
                (GenerationId::from(&run.rec) == generation
                    && Self::continues(run, status.unwrap_or(DelegationStatus::Completed)))
                .then_some(Hold::ForPerson)
            }),
            Some(Away::Reopening(_)) => Some(Hold::UntilOpen),
            None => Some(Hold::No),
        }
    }

    async fn read_late_report(
        &self,
        generation: GenerationId,
    ) -> fleet_store::Result<Option<NoticeEntry>> {
        #[cfg(test)]
        {
            self.gates.late_read.pause(generation.parent).await;
            if self.gates.late_lookup.take(generation.parent) {
                return Err(fleet_store::StoreError::ReadTask(
                    "test read failure".into(),
                ));
            }
        }
        self.deps
            .store
            .read(move |conn| {
                Ok(unread_generation(conn, generation)?
                    .as_ref()
                    .and_then(durable_entry))
            })
            .await
    }

    async fn retry_report_read(&self, delay: &mut Duration) -> bool {
        let wait = *delay;
        *delay = (wait * 2).min(REPORT_READ_RETRY_MAX);
        tokio::select! {
            () = self.deps.shutdown.cancelled() => false,
            () = tokio::time::sleep(wait) => true,
        }
    }

    fn apply_late_receipt(
        self: &Arc<Self>,
        st: &mut State,
        generation: GenerationId,
        entry: Option<NoticeEntry>,
    ) {
        let parent = generation.parent;
        if let Some(run) = st.runs.get_mut(&parent) {
            run.failed_reports
                .remove(&(generation.child, generation.generation));
        }
        if let Some(mut entry) = entry {
            Self::mark_released(st, parent, &mut entry);
            let now = tokio::time::Instant::now().into_std();
            if entry.hold == Hold::No {
                let limits = self.limits();
                entry.busy_steer_at =
                    NoticeEntry::busy_deadline(now, limits.notice_quiet, limits.notice_cap);
            }
            st.notices_of(parent, now).add_late(entry, now);
            st.mail_tries.entry(parent).and_modify(|n| *n = 0);
            self.arm_notice_locked(st, parent);
        } else if st.notices.get(&parent).is_some_and(|batch| {
            batch.is_idle() && !batch.delivering && !batch.loading() && batch.timer.is_none()
        }) {
            st.notices.remove(&parent);
        }
        self.interest_changed(st, parent);
        self.reconcile_parent_wait_locked(st, parent);
    }

    pub(super) async fn settle_stopped_queue(
        self: &Arc<Self>,
        child: SessionId,
        outcome: Outcome,
    ) -> ServiceResult<()> {
        if self.delivery.get().is_none() {
            self.settle_and_follow(child, outcome);
            return Ok(());
        }
        let completion = {
            let mut st = self.state.lock();
            self.begin_durable_settlement(&mut st, child, outcome);
            Self::observe_settlement(&mut st, child)
        };
        if let Some(completion) = completion
            && !self.settlement_confirmed(child, completion).await
        {
            return Err(ServiceError::unavailable(
                "could not confirm the queued delegation's settlement",
            ));
        }
        Ok(())
    }

    async fn settlement_confirmed(&self, child: SessionId, rx: oneshot::Receiver<bool>) -> bool {
        struct Prune<'a>(&'a Inner, SessionId);
        impl Drop for Prune<'_> {
            fn drop(&mut self) {
                if let Some(run) = self.0.state.lock().runs.get_mut(&self.1) {
                    run.settlement_waiters.retain(|sender| !sender.is_closed());
                }
            }
        }
        let _prune = Prune(self, child);
        let wait = tokio::time::timeout(REOPEN_SETTLEMENT_BUDGET, rx);
        let verdict = self.deps.shutdown.run_until_cancelled(wait).await;
        matches!(verdict, Some(Ok(Ok(true))))
    }

    /// The end of the run that is on its way. While the store writes the wait of a session that has
    /// ended, the look after that write ends the run.
    fn observe_settlement(st: &mut State, child: SessionId) -> Option<oneshot::Receiver<bool>> {
        let run = st.runs.get_mut(&child).filter(|run| run.settling)?;
        let (waiter, completion) = oneshot::channel();
        run.settlement_waiters.push(waiter);
        Some(completion)
    }

    fn follow(self: &Arc<Self>, settled: Settled) {
        let Settled {
            legacy_ack,
            notify,
            repin,
            launched,
        } = settled;
        self.repin(repin);
        self.launch(launched);
        if let Some(parent) = notify {
            if let Some(ack) = legacy_ack {
                let inner = Arc::clone(self);
                tokio::spawn(async move {
                    if matches!(
                        tokio::time::timeout(SETTLEMENT_ACK_BUDGET, ack).await,
                        Ok(Ok(true))
                    ) {
                        inner.arm_notice(parent);
                    }
                });
            } else {
                self.arm_notice(parent);
            }
        }
    }

    fn settlement_record(
        &self,
        st: &State,
        child: SessionId,
        outcome: Outcome,
    ) -> Option<Delegation> {
        let run = st.runs.get(&child).filter(|run| !run.settlement_pending)?;
        let mut outcome = if !run.unresolved_delivery.is_empty()
            && outcome.reason.as_deref() == Some("resume_failed")
        {
            let mut failed = Outcome::new(DelegationStatus::Failed, Some("resume_failed".into()));
            let ids = run.unresolved_delivery.iter().copied();
            failed.excerpt = steer::unresolved_detail(ids, ANSWER_LINES);
            failed
        } else if outcome.status == DelegationStatus::Completed && !run.failed_reports.is_empty() {
            Outcome::new(DelegationStatus::Failed, Some("storage_error".into()))
        } else {
            outcome
        };
        // Each failed end names the answer of the last turn that ended, if that turn gave one.
        if outcome.status == DelegationStatus::Failed
            && let Some(item) = run.answer
        {
            let (about, more) = match outcome.reason.as_deref() {
                Some("background_wait_timeout") => (WAIT_OVER, NOT_FINAL),
                _ => (LAST_ANSWER, LATER_TURN),
            };
            let text = format!("{about} {item}. {more}\n{}", outcome.excerpt);
            (outcome.item, outcome.excerpt) = (Some(item), text.trim_end().to_owned());
        }
        let mut record = run.rec.clone();
        let now = self.deps.clock.now();
        let parent = record.parent;
        let continues = Self::continues(run, outcome.status);
        // A silent settlement (the parent stopped it) still wakes a parent
        // waiting for its delegates when it was the last: nothing else would
        // ever end that parent's run. Not a tree stop's: that parent was asked to
        // stop, too. If it lives on, `reconcile_parent_wait_locked` ends its wait.
        let last_for_waiting = !continues
            && outcome.reason.as_deref() != Some("ancestor_stopped")
            && st.kids_of(parent) == 1
            && st
                .runs
                .get(&parent)
                .is_some_and(|p| p.rec.phase == DelegationPhase::Idle && !p.settling);
        record.status = outcome.status;
        record.phase = DelegationPhase::Idle;
        record.waiting_on = None;
        record.reason.clone_from(&outcome.reason);
        record.updated_at = now;
        record.push_result(DelegationResult {
            generation: record.generation,
            status: outcome.status,
            item: outcome.item,
            excerpt: outcome.excerpt,
            unconfirmed_children: if outcome.status == DelegationStatus::Completed {
                run.unread_unconfirmed()
            } else {
                Vec::new()
            },
            reason: outcome.reason,
            finished_at: now,
        });
        record.notified = outcome.silent && !last_for_waiting;
        Some(record)
    }

    fn can_follow(run: &super::state::Run, status: DelegationStatus) -> bool {
        status == DelegationStatus::Completed
            || (status == DelegationStatus::Stopped && run.resume_after_stop)
    }

    fn continues(run: &super::state::Run, status: DelegationStatus) -> bool {
        run.queued_followup.is_some() && Self::can_follow(run, status)
    }

    /// Gives each cut delegate its word of [`CUT`].
    pub(super) fn mark_cut(&self, st: &State, entries: &mut [NoticeEntry]) {
        let seen: HashSet<_> = entries.iter().map(|e| (e.child, e.generation)).collect();
        let tries = st.startup_wakes.is_some()
            && self.deps.on_restart.info().on_restart == fleet_core::model::OnRestart::AutoResume;
        let cut = |e: &&mut NoticeEntry| restarted(e) && !left_by_restart(e);
        for e in entries.iter_mut().filter(cut) {
            let run = st.runs.get(&e.child).map_or(0, |run| run.rec.generation);
            let later = run > e.generation || seen.contains(&(e.child, e.generation + 1));
            let now = if later { 2 } else { usize::from(tries) };
            let lost = if super::notice::unsent(e) { UNSENT } else { "" };
            e.reason = Some((format!("{}{lost}", CUT[now]).into(), false));
        }
    }

    /// Counts active children after applying the exact settlements in this batch.
    /// A store load can see a committed report before the live run leaves the count.
    pub(super) fn kids_after_reports(
        st: &State,
        parent: SessionId,
        entries: &[NoticeEntry],
    ) -> u32 {
        entries.iter().fold(st.kids_of(parent), |kids, entry| {
            let ends = st.runs.get(&entry.child).is_some_and(|run| {
                run.rec.parent == parent
                    && run.rec.generation == entry.generation
                    && !Self::continues(run, entry.status)
            });
            kids.saturating_sub(u32::from(ends))
        })
    }

    fn finish_settlement(
        self: &Arc<Self>,
        st: &mut State,
        record: Delegation,
        durability: SettlementState,
    ) -> Settled {
        let Delegation {
            child,
            parent,
            root,
            status,
            generation,
            ..
        } = record;
        let cap = self.limits().tree_concurrency_cap();
        let notify = matches!(durability, SettlementState::Legacy) && !record.notified;
        let can_follow = st
            .runs
            .get(&child)
            .is_some_and(|run| Self::can_follow(run, status));
        let mut followup = st.take_followup(child);
        if !can_follow || matches!(durability, SettlementState::Quarantined) {
            // Not at a shutdown: the next start tells the sender.
            if let Some((_, _, Some(authority))) = followup.take().filter(|_| !self.closing()) {
                self.report_unsent(st, child, &authority.followups);
                self.tell_lost(st, child, &authority.senders);
            }
        }
        let continues = followup.is_some();
        if !continues {
            // A follow-up in line, or with a slot and not sent yet, ends with its run.
            if let Some(job) = st.take_queued_message(child) {
                self.fail_unsent(child, job.followups());
                self.tell_lost(st, child, job.senders());
            }
            if let Some(run) = st.runs.get(&child)
                && let Some((_, sender)) = &run.retry_sender
            {
                self.fail_unsent(child, &sender.followups);
            }
        }
        // No slot could start a queued text of the person now: say it with the true reason.
        let why = match record.reason.as_deref() {
            Some("interrupted") if status == DelegationStatus::Stopped => {
                "the turn was interrupted".into()
            }
            Some("background_wait_timeout") => "the wait of the delegate ran out".into(),
            _ if status == DelegationStatus::Stopped => "the delegate was stopped".into(),
            Some(reason) => format!("the run of the delegate ended: {reason}"),
            None => super::state::RUN_OVER.to_owned(),
        };
        st.cancel_waiting_person_sends(child, &why, |_| true);
        st.waiting.remove(&child);
        st.release_slot(child);
        st.intents.remove(&child);

        let away = st.away.get(&parent).copied();
        // Stopped: the reopen loads it from the store, so it is not queued,
        // unless the run goes on with a follow-up: its record is `queued`
        // then, which a reopen does not load, so the report waits here.
        // Reopening: news once the reopen is over.
        let hold = match away {
            None => Some(Hold::No),
            Some(Away::Reopening(_)) => Some(Hold::UntilOpen),
            Some(Away::Stopped) => continues.then_some(Hold::ForPerson),
        };
        let hold = hold.filter(|_| notify);
        if let Some(hold) = hold {
            let quiet_start = std::time::Instant::now();
            let limits = self.limits();
            let busy_steer_at = (hold == Hold::No && self.delivery.get().is_some())
                .then(|| {
                    NoticeEntry::busy_deadline(quiet_start, limits.notice_quiet, limits.notice_cap)
                })
                .flatten();
            st.notices_of(parent, quiet_start).add(
                NoticeEntry {
                    child,
                    generation,
                    status,
                    title: record.description.clone(),
                    reason: record.reason.clone().map(|reason| (reason, false)),
                    unconfirmed_children: record
                        .latest_result()
                        .map(|result| result.unconfirmed_children.clone())
                        .unwrap_or_default(),
                    retried: false,
                    timing: ReportTiming::Queued(self.deps.clock.now()),
                    busy_steer_at,
                    hold,
                    told: None,
                },
                quiet_start,
            );
            self.interest_changed(st, parent);
        }
        let recheck = st
            .runs
            .get(&child)
            .is_some_and(|run| run.retries > 0 || !run.admits(Some(Continuation::Report)));
        if continues {
            if let Some(run) = st.runs.get_mut(&child) {
                run.rec = record.clone();
                run.rec.generation += 1;
                run.rec.status = DelegationStatus::Queued;
                run.rec.phase = DelegationPhase::Queued;
                run.rec.reason = None;
                run.dropped_reports.clear();
                run.failed_reports.clear();
                run.unresolved_delivery.clear();
                run.read_reports.clear();
                run.settling = false;
                run.settlement_pending = false;
                run.settlement_retry = None;
                run.resume_after_stop = false;
                run.pending_end = None;
                run.reset_turns(false);
                run.retry_wait = None;
                run.background_wait = None;
                run.wake_queued = false;
                run.live_ticket = None;
                run.retries = 0;
                run.capacity_progress = None;
                run.answer = None;
            }
            st.bind_notice_generation(child, generation + 1);
            if let Some((from, text, authority)) = followup {
                st.enqueue_resume(root, child, from, text, true, authority);
            }
        } else {
            if let Some(run) = st.remove_run(child)
                && away == Some(Away::Stopped)
                && record.reason.as_deref() == Some("background_wait_timeout")
                && run.expiry_active()
            {
                st.released_waits.truncate(255);
                st.released_waits.push_front((parent, child, generation));
            }
            // The run has ended, so its session need not stay for a turn after the last job.
            let inner = Arc::clone(self);
            tokio::spawn(async move { inner.sessions.release_wait_install(child).await });
            st.settlement_epoch += 1;
            if away == Some(Away::Stopped) && st.kids_of(parent) == 0 {
                st.away.remove(&parent);
            }
        }
        if recheck && st.notices.contains_key(&child) {
            self.arm_notice_locked(st, child);
        }
        if matches!(durability, SettlementState::Quarantined)
            && !record.notified
            && let Some(run) = st.runs.get_mut(&parent)
        {
            run.failed_reports.insert((child, generation));
        }
        if !matches!(durability, SettlementState::Legacy) {
            self.reconcile_parent_wait_locked(st, parent);
        }
        let launched = self.pump(st, root, cap);
        let next = if continues {
            st.runs.get(&child).map(|run| run.rec.clone())
        } else {
            None
        };
        if next.is_some() {
            st.waits_changed.retain(|id| *id != child);
        }
        let legacy_ack = if matches!(durability, SettlementState::Legacy) {
            Some(self.persist.settle(record, next))
        } else {
            if let Some(next) = next {
                self.persist.upsert(next);
            }
            None
        };
        self.publish_waits(st);
        Settled {
            legacy_ack,
            // A held entry's timer delivers it only to a delegate waiting
            // for it (a stopped parent takes nothing).
            notify: hold.filter(|h| *h != Hold::ForPerson).map(|_| parent),
            repin: parent,
            launched,
        }
    }

    // ---- tree stop -------------------------------------------------------------

    /// A tree stop is about to stop `ids`, which are in the session tree
    /// rooted at `tree`: cancel the delegations of those sessions that are
    /// still waiting in the queue, and the spawns that are starting a session
    /// under them right now (they would otherwise start under a stopped
    /// ancestor, past the stop's walk). Only that tree's state is touched. `false`: this
    /// session did not close, so its own start and work go on.
    pub(super) fn tree_stopping(self: &Arc<Self>, tree: SessionId, ids: &HashMap<SessionId, bool>) {
        let doomed = {
            let mut st = self.state.lock();
            let doomed = st.cancel_in(tree, ids);
            self.publish_waits(&mut st);
            for job in &doomed {
                self.report_unsent(&st, job.owner(), job.followups());
                self.tell_lost(&st, job.owner(), job.senders());
            }
            doomed
        };
        for job in doomed {
            self.settle_and_follow(
                job.owner(),
                Outcome::new(DelegationStatus::Stopped, Some("ancestor_stopped".into()))
                    .silent(true),
            );
        }
    }

    /// A stop ended a reopen of the stopped `session`. A run whose only work was
    /// a message in the queue ends with it: the session itself does not end again.
    pub(super) fn reopen_stopped(self: &Arc<Self>, session: SessionId) {
        self.tell_held(session);
        let mut st = self.state.lock();
        let queued = self.drop_waiting_messages(&mut st, session)
            && (st.runs.get(&session)).is_some_and(|run| run.rec.phase == DelegationPhase::Queued);
        if queued {
            let outcome = Outcome::new(DelegationStatus::Stopped, Some("stopped".into()));
            self.settle_locked(st, session, outcome);
        }
    }

    // ---- startup ---------------------------------------------------------------

    /// Settles what the previous daemon left running and loads held notices.
    /// Both are read in pages, so there is no limit on how many there are.
    pub(super) async fn recover(self: &Arc<Self>) -> ServiceResult<()> {
        let now = Timestamp::now();
        let mut settled = 0usize;
        let mut previous_first = None;
        loop {
            let page = self
                .deps
                .store
                .read(|conn| delegations::active(conn, RECOVERY_PAGE))
                .await?;
            let Some(first) = page.first().map(|rec| rec.child) else {
                break;
            };
            // A settled page leaves the active set; seeing the same head
            // again means the store refused the write: stop, don't spin.
            if previous_first == Some(first) {
                tracing::error!("could not settle delegations left running by the previous daemon");
                break;
            }
            previous_first = Some(first);
            settled += page.len();
            for mut rec in page {
                let reason = CompactString::from(DAEMON_RESTARTED);
                rec.push_result(DelegationResult {
                    unconfirmed_children: Vec::new(),
                    generation: rec.generation,
                    status: DelegationStatus::Stopped,
                    item: None,
                    excerpt: String::new(),
                    reason: Some(reason.clone()),
                    finished_at: now,
                });
                rec.status = DelegationStatus::Stopped;
                rec.phase = DelegationPhase::Idle;
                rec.waiting_on = None;
                rec.reason = Some(reason);
                rec.updated_at = now;
                rec.notified = false;
                self.persist.upsert(rec);
            }
            self.persist.flush().await;
        }
        if settled > 0 {
            tracing::info!(
                count = settled,
                "settled delegations left running by the previous daemon"
            );
        }

        let mut after = None;
        loop {
            let page = self
                .deps
                .store
                .read(move |conn| {
                    delegations::held_notices_after(conn, after, RECOVERY_PAGE)?
                        .into_iter()
                        .map(|(parent, child)| Ok((parent, child, delegations::get(conn, child)?)))
                        .collect::<Result<Vec<_>, fleet_store::StoreError>>()
                })
                .await?;
            let Some(last) = page.last().map(|(_, child, _)| *child) else {
                break;
            };
            after = Some(last);
            let mut st = self.state.lock();
            let at = std::time::Instant::now();
            for (parent, rec) in page
                .into_iter()
                .filter_map(|(parent, _, rec)| rec.map(|rec| (parent, rec)))
            {
                // Read once each, into an empty state: no duplicate scan.
                if let Some(entry) = missed_entry(&rec) {
                    st.notices_of(parent, at).add_unique(entry, at);
                    self.interest_changed(&st, parent);
                }
            }
        }
        Ok(())
    }

    pub(super) async fn seed_cutover_wakes(self: &Arc<Self>) -> ServiceResult<()> {
        tokio::time::timeout(STARTUP_WAKE_BUDGET, async {
            let store = &self.deps.store;
            let mut after = None;
            loop {
                let parents = store
                    .read(move |conn| unread_wake_parents(conn, after, RECOVERY_PAGE))
                    .await?;
                let Some(last) = parents.last().copied() else {
                    return Ok(());
                };
                after = Some(last);
                for parent in parents {
                    if !self.sessions.is_live(parent) {
                        continue;
                    }
                    self.seed_cutover_parent(parent).await?;
                }
            }
        })
        .await
        .map_err(|_| {
            ServiceError::unavailable("recovering delegation wakes reached its deadline")
        })?
    }

    pub(super) fn prepare_fresh_actor_scan(&self, parent: SessionId, owner: (i64, i64)) {
        let mut st = self.state.lock();
        let batch = st.notices_of(parent, tokio::time::Instant::now().into_std());
        if let Some(timer) = batch.timer.take() {
            timer.cancel();
        }
        let life = batch.life;
        st.fresh_scans.insert(
            parent,
            FreshScan {
                owner,
                life,
                cursor: None,
            },
        );
    }

    pub(super) fn fresh_actor_ready(self: &Arc<Self>, parent: SessionId) {
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            let _ = tokio::time::timeout(
                REPORT_REOPEN_READ_BUDGET,
                inner.seed_fresh_actor_reports(parent),
            )
            .await;
        });
    }

    pub(super) async fn sweep_fresh_actor_reports(
        self: &Arc<Self>,
        cursor: &mut Option<SessionId>,
    ) -> ServiceResult<()> {
        const PAGE: usize = 64;
        let start = cursor.map_or(Unbounded, Excluded);
        let parents: Vec<_> = self
            .state
            .lock()
            .fresh_scans
            .range((start, Unbounded))
            .take(PAGE)
            .map(|(parent, _)| *parent)
            .collect();
        let exhausted = parents.len() < PAGE;
        for parent in parents {
            *cursor = Some(parent);
            self.seed_fresh_actor_reports(parent).await?;
        }
        if exhausted {
            *cursor = None;
        }
        Ok(())
    }

    pub(super) async fn seed_fresh_actor_reports(
        self: &Arc<Self>,
        parent: SessionId,
    ) -> ServiceResult<()> {
        let superseded =
            || ServiceError::unavailable("the report recovery owner is no longer available");
        let fresh = {
            let mut st = self.state.lock();
            if st.away.contains_key(&parent) {
                st.fresh_scans.remove(&parent);
                return Err(superseded());
            }
            let Some(mut fresh) = st.fresh_scans.get(&parent).copied() else {
                return Ok(());
            };
            if self.sessions.writer_life(parent) != Some(fresh.owner) {
                if !self.sessions.is_opening(parent) {
                    st.fresh_scans.remove(&parent);
                }
                return Err(superseded());
            }
            if st.notices_in(parent, fresh.life).is_none() {
                fresh.life = st
                    .notices_of(parent, tokio::time::Instant::now().into_std())
                    .life;
                fresh.cursor = None;
                st.fresh_scans.insert(parent, fresh);
            }
            fresh
        };
        match self.seed_cutover_parent_for(parent, Some(fresh)).await? {
            CutoverSeed::Complete => Ok(()),
            CutoverSeed::Superseded => Err(superseded()),
        }
    }

    pub(super) async fn seed_cutover_parent(
        self: &Arc<Self>,
        parent: SessionId,
    ) -> ServiceResult<CutoverSeed> {
        self.seed_cutover_parent_for(parent, None).await
    }

    async fn seed_cutover_parent_for(
        self: &Arc<Self>,
        parent: SessionId,
        fresh: Option<FreshScan>,
    ) -> ServiceResult<CutoverSeed> {
        let at = tokio::time::Instant::now().into_std();
        let (life, mut cursor) = {
            let mut st = self.state.lock();
            if let Some(fresh) = fresh {
                if !fresh.current(&st, parent) {
                    return Ok(CutoverSeed::Superseded);
                }
                if st.away.contains_key(&parent) {
                    st.fresh_scans.remove(&parent);
                    return Ok(CutoverSeed::Superseded);
                }
                if st.notices_in(parent, fresh.life).is_none() {
                    return Ok(CutoverSeed::Superseded);
                }
            }
            if st.away.contains_key(&parent) {
                return Ok(CutoverSeed::Superseded);
            }
            let batch = st.notices_of(parent, at);
            if batch.loading() {
                return Err(ServiceError::unavailable(
                    "the parent's reports are already loading",
                ));
            }
            batch.begin_load();
            (batch.life, fresh.and_then(|fresh| fresh.cursor))
        };
        let loading = Loading {
            inner: self,
            parent,
            life,
        };
        let mut delay = REPORT_READ_RETRY_MIN;
        loop {
            let read = self.read_cutover_page(parent, cursor);
            let page = tokio::select! {
                () = self.deps.shutdown.cancelled() => return Err(ServiceError::unavailable("report recovery was cancelled")),
                page = tokio::time::timeout(REPORT_REOPEN_READ_BUDGET, read) => page,
            };
            let Ok(Ok(page)) = page else {
                if delay == REPORT_READ_RETRY_MIN {
                    tracing::warn!(%parent, "retrying an unread delegation report page for a newly opened session");
                }
                if !self.retry_report_read(&mut delay).await {
                    return Err(ServiceError::unavailable("report recovery was cancelled"));
                }
                continue;
            };
            #[cfg(test)]
            if cursor.is_some() {
                self.gates.seed_tail_read.pause(parent).await;
            }
            let mut st = self.state.lock();
            if let Some(fresh) = fresh {
                if !fresh.current(&st, parent) {
                    return Ok(CutoverSeed::Superseded);
                }
                if st.away.contains_key(&parent)
                    || self.sessions.writer_life(parent) != Some(fresh.owner)
                {
                    st.fresh_scans.remove(&parent);
                    return Ok(CutoverSeed::Superseded);
                }
            }
            if st.away.contains_key(&parent) {
                return Ok(CutoverSeed::Superseded);
            }
            let Some(batch) = st.notices_in(parent, life) else {
                return Ok(CutoverSeed::Superseded);
            };
            let limits = self.limits();
            let at = tokio::time::Instant::now().into_std();
            for mut entry in page.iter().filter_map(durable_entry) {
                entry.hold = Hold::No;
                entry.busy_steer_at =
                    NoticeEntry::busy_deadline(at, limits.notice_quiet, limits.notice_cap);
                batch.add_late(entry, at);
            }
            if page.len() < UNREAD_PAGE as usize {
                if fresh.is_some() {
                    st.fresh_scans.remove(&parent);
                }
                self.interest_changed(&st, parent);
                drop(st);
                drop(loading);
                self.arm_notice(parent);
                return Ok(CutoverSeed::Complete);
            }
            cursor = page.last().map(|last| GenerationId::from(&last.record));
            if fresh.is_some()
                && let Some(saved) = st.fresh_scans.get_mut(&parent)
            {
                saved.cursor = cursor;
            }
            delay = REPORT_READ_RETRY_MIN;
        }
    }

    async fn read_cutover_page(
        &self,
        parent: SessionId,
        cursor: Option<GenerationId>,
    ) -> Result<Vec<Generation>, fleet_store::StoreError> {
        #[cfg(test)]
        if cursor.is_some() && self.gates.seed_tail_read_error.take(parent) {
            return Err(fleet_store::StoreError::Closed);
        }
        self.deps
            .store
            .read(move |conn| unread(conn, parent, cursor, UNREAD_PAGE))
            .await
    }

    /// Holds what `parent` missed while it was away, for its next turn from
    /// a person: it is being reopened (`reopen`: stopped, or parked and
    /// started without a turn). Until [`Inner::reopen_ended`] with the same
    /// id it counts as [`Away::Reopening`]. A guarded reopen calls this only
    /// after it has room and its harness opened (for a row-only reopen, before
    /// the row changes). An authority refusal must not remove `ends` or change
    /// notice generations here.
    /// Keep the previous turn until a pending report park releases its slot.
    pub(super) async fn hold_undelivered(self: &Arc<Self>, parent: SessionId, reopen: Reopen) {
        let durable = self.delivery.get().is_some();
        let load = {
            let mut st = self.state.lock();
            st.away.insert(parent, Away::Reopening(reopen.id));
            st.mail_tries.remove(&parent);
            if !durable && let Some(run) = st.runs.get_mut(&parent) {
                run.reopen_revision += 1;
            }
            // Reopened (with its harness, or as a parked row by a tree
            // resume): an end recorded for it is over, and it takes messages
            // again.
            let current = st.runs.get(&parent);
            let pending = current.is_some_and(|run| run.report_park_pending);
            let line = current.and_then(|r| st.queue_position(r.rec.root, parent));
            if !(durable && (reopen.was_stopped || pending)) {
                st.ends.remove(&parent);
                if let Some(run) = st.runs.get_mut(&parent) {
                    run.reset_turns(true);
                    // The end of a cut turn still ends its wait. A run that starts a turn goes on.
                    let starts = line.is_some() || run.reservation.is_some();
                    let goes_on = starts || run.owned_wait.is_none();
                    run.pending_end.take_if(|_| goes_on);
                }
            }
            st.reopen_dropped_reports(parent);
            // A new life: a delivery or turn that took entries before this
            // point drops them instead of handing them back, since the load
            // below reads them again (they are unread).
            let life = st.new_life();
            if let Some(n) = st.notices.get_mut(&parent) {
                if let Some(timer) = n.timer.take() {
                    timer.cancel();
                }
                n.life = life;
                n.delivering = false;
                n.retries = 0;
                n.retry_at = None;
                // Steers into the session's earlier turns are over: queued
                // again, so the load below finds them (and lists each once)
                // and a late turn end has nothing to hand back a second time.
                n.unsteer(None);
                n.discard_in_flight_watches();
                let lines = std::mem::take(&mut n.park_lines);
                if !reopen.was_stopped && !lines.is_empty() {
                    n.restore(lines);
                }
                // A parked parent's queued news (a stopped one has none).
                n.hold_all();
            }
            // A parked parent with no delegations under way and nothing
            // queued has nothing the store could add.
            let load = durable
                || reopen.was_stopped
                || st.notices.contains_key(&parent)
                || st.kids_of(parent) > 0;
            if load {
                let n = st.notices_of(parent, std::time::Instant::now());
                n.begin_load();
                Some(n.life)
            } else {
                None
            }
        };
        #[cfg(test)]
        self.gates.load.pause(parent).await;
        let Some(life) = load else {
            return;
        };
        if durable {
            #[cfg(feature = "test-support")]
            self.reopen_load_pause.pause(parent).await;
            self.hold_cutover_unread(parent, life).await;
            return;
        }
        // Ends the load however this future ends (also when its caller goes
        // away).
        let _loading = Loading {
            inner: self,
            parent,
            life,
        };
        #[cfg(feature = "test-support")]
        self.reopen_load_pause.pause(parent).await;
        // Settlements recorded before the mark above, and the delivered
        // marks of notices it already had, are in the store before it is
        // read.
        self.persist.flush().await;
        // In pages, each held under its own short lock.
        let mut after = None;
        loop {
            let page = self
                .deps
                .store
                .read(move |conn| {
                    delegations::undelivered_of_after(conn, parent, after, RECOVERY_PAGE)
                })
                .await;
            let page = match page {
                Ok(page) => page,
                Err(e) => {
                    tracing::warn!(%parent, error = %e, "loading a reopened session's undelivered notices failed");
                    return;
                }
            };
            let Some(last) = page.last().map(|rec| rec.child) else {
                return;
            };
            after = Some(last);
            let full = page.len() == RECOVERY_PAGE as usize;
            #[cfg(test)]
            self.gates.load_read.pause(parent).await;
            {
                let mut st = self.state.lock();
                let at = std::time::Instant::now();
                // Gone or in a later life: stopped (or reopened) again since.
                let Some(n) = st.notices_in(parent, life) else {
                    return;
                };
                n.hold_loaded(page.iter().filter_map(missed_entry), at);
                self.interest_changed(&st, parent);
            }
            if !full {
                return;
            }
        }
    }

    pub(super) async fn settle_stopped_reopen(
        self: &Arc<Self>,
        child: SessionId,
    ) -> ServiceResult<()> {
        if self.delivery.get().is_none() {
            return Ok(());
        }
        let (ended_at, completion) = {
            let mut st = self.state.lock();
            let ended = st.ends.get(&child).cloned();
            if let Some(ended) = &ended
                && let Some(run) = st.runs.get_mut(&child)
            {
                if ended.status == DelegationStatus::Stopped {
                    run.resume_after_stop = true;
                }
                if !run.settling && run.pending_end.take().is_some() {
                    let outcome =
                        Outcome::new(ended.status, Some(ended.reason.clone())).silent(ended.silent);
                    let proof = ended
                        .proof
                        .filter(|proof| run.matches_owner(proof.key))
                        .or(run.owned_wait);
                    self.begin_durable_settlement_with(&mut st, child, outcome, proof);
                }
            }
            let completion = Self::observe_settlement(&mut st, child);
            (ended.map(|ended| ended.at), completion)
        };
        if let Some(completion) = completion
            && !self.settlement_confirmed(child, completion).await
        {
            return Err(ServiceError::unavailable(
                "could not confirm the stopped delegation's settlement before reopen",
            ));
        }
        let mut st = self.state.lock();
        if st
            .ends
            .get(&child)
            .is_some_and(|ended| Some(ended.at) == ended_at)
        {
            st.ends.remove(&child);
        }
        Ok(())
    }

    async fn hold_cutover_unread(self: &Arc<Self>, parent: SessionId, life: Life) {
        let inner = Arc::clone(self);
        // Its own task, so that its `Loading` outlives this future. The limit covers the row too.
        let scan = tokio::spawn(async move { inner.load_cutover_unread(parent, life).await });
        let _ = tokio::time::timeout(REPORT_REOPEN_READ_BUDGET, scan).await;
    }

    fn mark_released(st: &mut State, parent: SessionId, entry: &mut NoticeEntry) {
        if entry.status == DelegationStatus::Failed
            && let Some((reason, released)) = &mut entry.reason
            && reason.as_str() == "background_wait_timeout"
        {
            let key = (parent, entry.child, entry.generation);
            if let Some(index) = st.released_waits.iter().position(|id| *id == key) {
                st.released_waits.remove(index);
                *released = true;
            } else if let Some(run) = st.runs.get(&entry.child)
                && (run.rec.parent, run.rec.generation) == (parent, entry.generation)
            {
                *released = run.expiry_active();
            }
        }
    }

    async fn load_cutover_unread(self: &Arc<Self>, parent: SessionId, life: Life) {
        let _loading = Loading {
            inner: self,
            parent,
            life,
        };
        // With manual recovery, a person who only opens the tab starts no turn.
        let automatic =
            self.deps.on_restart.info().on_restart == fleet_core::model::OnRestart::AutoResume;
        #[cfg(test)]
        self.gates.load_row.pause(parent).await;
        // Nothing else starts a turn of a tab that the restart found idle.
        let wakes = automatic
            && matches!(self.sessions.get_optional(parent).await, Ok(Some(row))
            if row.parent.is_none()
                && row.interrupted.as_deref().is_some_and(|r| !r.mid_turn || r.continued));
        let mut cursor = None;
        let mut delay = REPORT_READ_RETRY_MIN;
        loop {
            if self.state.lock().notices_in(parent, life).is_none() {
                return;
            }
            let sessions = Arc::clone(&self.sessions);
            let read = self.deps.store.read(move |conn| {
                let page = unread(conn, parent, cursor, UNREAD_PAGE)?;
                let mut ended = HashSet::new();
                for entry in page.iter().filter_map(durable_entry) {
                    if super::notice::restarted(&entry)
                        && !super::notice::because(&entry, DAEMON_RESTARTED_NOT_STARTED)
                        && let Ok(Some(row)) = fleet_store::sessions::get(conn, entry.child)
                        && (sessions.ended_for_restart(&row)
                            || row.state == SessionState::Stopped
                                && super::notice::because(&entry, DAEMON_RESTARTED_LEFT))
                    {
                        ended.insert((entry.child, entry.generation));
                    }
                }
                Ok((page, ended))
            });
            let page = tokio::select! {
                () = self.deps.shutdown.cancelled() => return,
                page = tokio::time::timeout(REPORT_REOPEN_READ_BUDGET, read) => page,
            };
            let Ok(Ok((page, ended))) = page else {
                if delay == REPORT_READ_RETRY_MIN {
                    tracing::warn!(%parent, "retrying an unread delegation report page");
                }
                if !self.retry_report_read(&mut delay).await {
                    return;
                }
                continue;
            };
            #[cfg(test)]
            self.gates.load_read.pause(parent).await;
            let mut st = self.state.lock();
            if st.notices.get(&parent).map(|batch| batch.life) != Some(life) {
                return;
            }
            let now = tokio::time::Instant::now().into_std();
            for mut entry in page.iter().filter_map(durable_entry) {
                Self::mark_released(&mut st, parent, &mut entry);
                if ended.contains(&(entry.child, entry.generation)) {
                    entry.reason = Some((DAEMON_RESTARTED_ENDED.into(), false));
                }
                // A result of the last day that came too late for a turn before the restart.
                let new = matches!(entry.timing, ReportTiming::Recovered(at)
                    if Timestamp::now().since(at) < Duration::from_hours(24));
                let result = new && entry.status != DelegationStatus::Stopped;
                st.late_results |= wakes && result;
                entry.hold = if wakes && (result || super::notice::left_by_restart(&entry)) {
                    st.hold_startup_wake(parent);
                    Hold::UntilOpen
                } else if wakes && new && super::notice::restarted(&entry) {
                    st.hold_startup_wake(parent);
                    Hold::UntilRecovered
                } else {
                    Hold::ForPerson
                };
                st.notices_of(parent, now).add_late(entry, now);
            }
            self.interest_changed(&st, parent);
            // After a slow read the reopen is over, and nothing else makes this news.
            let over = !matches!(st.away.get(&parent), Some(Away::Reopening(_)));
            let limits = self.limits();
            let busy = NoticeEntry::busy_deadline(now, limits.notice_quiet, limits.notice_cap);
            let batch = st.notices.get_mut(&parent).filter(|_| over);
            if batch.is_some_and(|batch| batch.opened(busy)) || st.runs.contains_key(&parent) {
                self.arm_notice_locked(&mut st, parent);
            }
            drop(st);
            self.repin(parent);
            if page.len() < UNREAD_PAGE as usize {
                return;
            }
            cursor = page.last().map(|last| GenerationId::from(&last.record));
            delay = REPORT_READ_RETRY_MIN;
        }
    }

    /// The reopen `id` of `parent` is over: from now on it takes notices
    /// like any session in its state, and what settled during the reopen
    /// (and its turn, if it carried one, did not take) is news, so the
    /// batching timer wakes the agent. What it missed while away stays held
    /// for the person. A later reopen's mark is not this one's to remove.
    ///
    /// If the reopen failed or was abandoned, what it loaded stays in memory,
    /// held, until the next settlement's delivery finds the parent stopped
    /// and drops the batch (keeping what the store cannot give back), or the
    /// next reopen merges it. A dropped report's record stays unread for
    /// that next reopen.
    pub(super) fn reopen_ended(self: &Arc<Self>, parent: SessionId, id: ReopenId) {
        let wake = {
            let mut st = self.state.lock();
            if st.away.get(&parent) != Some(&Away::Reopening(id)) {
                return;
            }
            st.away.remove(&parent);
            let limits = self.limits();
            let busy_steer_at = self.delivery.get().and_then(|_| {
                NoticeEntry::busy_deadline(
                    std::time::Instant::now(),
                    limits.notice_quiet,
                    limits.notice_cap,
                )
            });
            let news = st
                .notices
                .get_mut(&parent)
                .is_some_and(|batch| batch.opened(busy_steer_at));
            self.reconcile_parent_wait_locked(&mut st, parent);
            // A delegate waiting for its reports: a delivery tried during
            // the reopen found it starting and scheduled nothing, and an
            // idle session gets no turn end to try again.
            let waiting = st.runs.contains_key(&parent)
                && st.notices.get(&parent).is_some_and(|n| !n.is_empty());
            news || waiting
        };
        self.repin(parent);
        self.resume_held(parent);
        if wake {
            self.arm_notice(parent);
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct FreshScan {
    owner: (i64, i64),
    life: Life,
    cursor: Option<GenerationId>,
}

impl FreshScan {
    fn current(self, st: &State, parent: SessionId) -> bool {
        st.fresh_scans
            .get(&parent)
            .is_some_and(|scan| (scan.owner, scan.life) == (self.owner, self.life))
    }
}

/// A reopen's load in progress (see `Notices::begin_load`); ends it when
/// dropped, and lets go of a batch that stayed empty.
struct Loading<'a> {
    inner: &'a Arc<Inner>,
    parent: SessionId,
    life: Life,
}

impl Drop for Loading<'_> {
    fn drop(&mut self) {
        let mut st = self.inner.state.lock();
        let Some(batch) = st.notices_in(self.parent, self.life) else {
            return;
        };
        batch.end_load();
        if batch.is_idle() && !batch.delivering {
            st.notices.remove(&self.parent);
        }
        self.inner.interest_changed(&st, self.parent);
        self.inner
            .reconcile_parent_wait_locked(&mut st, self.parent);
    }
}

/// The entry for the latest result of `rec`, held for the person.
fn missed_entry(rec: &Delegation) -> Option<NoticeEntry> {
    Some(recovered_entry(rec, rec.latest_result()?))
}

fn durable_entry(generation: &Generation) -> Option<NoticeEntry> {
    let record = &generation.record;
    let result = record
        .results
        .iter()
        .find(|item| item.generation == record.generation)?;
    let mut entry = recovered_entry(record, result);
    entry.retried = generation.repeat;
    Some(entry)
}

fn recovered_entry(rec: &Delegation, result: &DelegationResult) -> NoticeEntry {
    NoticeEntry {
        child: rec.child,
        generation: result.generation,
        status: result.status,
        title: rec.description.clone(),
        reason: result.reason.clone().map(|reason| (reason, false)),
        unconfirmed_children: result.unconfirmed_children.clone(),
        retried: false,
        timing: ReportTiming::Recovered(result.finished_at),
        busy_steer_at: None,
        hold: Hold::ForPerson,
        told: None,
    }
}

/// The settlement a turn outcome calls for.
fn outcome_of(outcome: &TurnOutcome) -> Outcome {
    match outcome {
        TurnOutcome::Completed => Outcome::new(DelegationStatus::Completed, None),
        TurnOutcome::Interrupted => {
            Outcome::new(DelegationStatus::Stopped, Some("interrupted".into()))
        }
        TurnOutcome::LimitReached { limit } => Outcome::new(
            DelegationStatus::Failed,
            Some(format!("limit_reached: {limit}").into()),
        ),
        TurnOutcome::Failed { message, .. } => {
            Outcome::new(DelegationStatus::Failed, Some(reason_text(message)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turn_outcomes_map_onto_delegation_outcomes() {
        let o = outcome_of(&TurnOutcome::Completed);
        assert_eq!((o.status, o.reason), (DelegationStatus::Completed, None));
        let o = outcome_of(&TurnOutcome::Interrupted);
        assert_eq!(o.status, DelegationStatus::Stopped);
        assert_eq!(o.reason.as_deref(), Some("interrupted"));
        let o = outcome_of(&TurnOutcome::LimitReached {
            limit: "turns".into(),
        });
        assert_eq!(o.status, DelegationStatus::Failed);
        assert_eq!(o.reason.as_deref(), Some("limit_reached: turns"));
        let o = outcome_of(&TurnOutcome::Failed {
            message: "x".repeat(1000),
            retryable: true,
        });
        assert_eq!(o.reason.unwrap().chars().count(), MAX_REASON_CHARS);
    }
}
