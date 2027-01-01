//! Completion notices: batching, delivery one level up, holding for parked
//! parents, and agent mail.
//!
//! When a delegate settles, its *immediate* parent is told with a compact
//! message (the answer is pulled with `fleet_delegate_output`). Notices that
//! arrive within `notice_quiet` of each other (but at most `notice_cap` after
//! the first) are delivered as one turn. By the parent's state:
//!
//! | parent | what happens |
//! |---|---|
//! | idle | a turn with `Provenance::DelegateNotice{child}` starts, unless every queued report is held for the person (below) |
//! | busy | the notice waits; the end of the parent's turn delivers it |
//! | busy in its harness's native wait (Codex's `collab_wait`, which no fleet notice ends) | the notice is **steered** into the running turn, headed [`HELD_NOTICE_MARK`], and is delivered once the turn echoes it; a wait that begins while a notice is due delivers it the same way, and the turn end delivers whatever was not echoed |
//! | parked, a top-level session (a user's tab) | the notice is **held**: it leads the next turn a person starts (an agent's message to the tab does not take it); a later delegate's notice turn carries it too |
//! | parked, a delegate with an active run | the delegate is **resumed** with a notice turn: it is waiting for exactly this, and nothing else would ever wake it |
//! | stopped, failed, hidden | undeliverable: the batch is dropped (except a report whose child went on to a later run, which the store cannot give back: it stays, held); the records stay `notified: false`, visible to tools and clients, and the next reopen loads them |
//! | being reopened | held; what settles during the reopen is news once it is over. A reopen that fails or is abandoned leaves what it loaded in memory, held, until the next settlement or reopen for that parent (at most its unread reports) |
//!
//! A held notice survives a restart (the `notified` column), and nobody
//! resumes a user's parked tab just to tell it something. One is news after an automatic
//! restart: a delegate's wait ended with it, and its tab was idle then, so
//! nothing else would start a turn there. Reports a tab
//! missed while it was stopped or parked stay held when it is reopened
//! without a turn; one that settles *during* a reopen is news once the
//! reopen is over. Each batch has a [`Life`]: a delivery or turn that took
//! entries before the parent was stopped or reopened drops them rather than
//! handing them back, since the reopen loaded them again. Resuming a parked
//! delegate takes the daemon-wide live-session admission like any resume;
//! when that is exhausted the delivery is retried with a backoff, and after
//! [`MAX_RESUME_RETRIES`] failures the delegation fails (`resume_failed`) so
//! that its own parent hears of it instead of waiting forever.
//!
//! A parent that is itself a delegate runs its notice turn as part of its own
//! run, so that turn takes a slot of the tree like any other delegate turn
//! (queued first-in-first-out when the tree is full).

use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use fleet_core::event::{ContentBlock, Notice, Provenance, Severity, TurnInput};
use fleet_core::handoff::{HELD_NOTICE_MARK, InputOrigin, MAIL_MARK};
use fleet_core::model::{DelegationPhase, DelegationStatus, Session, SessionState};
use fleet_core::session_credential::cut_end;
use fleet_core::source::{MessageSource, SentSource};
use fleet_core::{ReservationId, SessionId, TurnId};
use fleet_store::broker_delivery::cutover::InputCommit;
use fleet_store::broker_delivery::{
    GenerationId, NOT_UNREAD, WakeReservation, accepted, owner_snapshot, steer,
};
use fleet_store::slot_reservation::SlotReservationProof;

use super::settle::{
    CUT, DAEMON_RESTARTED_AGAIN, DAEMON_RESTARTED_ENDED, DAEMON_RESTARTED_LEFT,
    DAEMON_RESTARTED_NOT_STARTED, DAEMON_RESTARTED_WAITING, Outcome, REFUSED, UNSENT,
};
use super::state::{
    Away, Continuation, GrantedJob, Guard, Job, Key, Life, Mail, NoticeEntry, Notices, State,
};
use super::{Inner, ResumeAttempt};
use crate::ctx::{OpenOrigin, RequestCtx};
use crate::error::{ServiceError, UnsentCause};
use crate::sessions::{
    ActorLife, PreparedTurn, REPORT_STEER_BUDGET, ReportSteer, ReportSteerOutcome, TurnClaim,
    TurnFrom, TurnRider,
};
use fleet_protocol::error::ErrorCode;

/// In front of a line that the agent may have read: nothing in it is to be done two times.
const MAYBE_READ: &str = "You may have read this before. If you acted on it, do not do so again. ";
/// Notices listed individually in one message.
const MAX_NOTICE_LINES: usize = 32;
const REPORT_INSPECTION: &str = "Counts cover active delegates only. For other reports, call fleet_delegates with status: delivery.";
/// First pause before retrying a failed resume of a parked delegate; doubles
/// up to [`RESUME_RETRY_MAX`].
const RESUME_RETRY_BASE: Duration = Duration::from_millis(500);
/// Longest pause between those retries.
const RESUME_RETRY_MAX: Duration = Duration::from_secs(5);
/// Failed resumes after which the delegation fails.
pub(super) const MAX_RESUME_RETRIES: u32 = 8;
const RECEIVER_READ_BUDGET: Duration = Duration::from_secs(5);

/// Ends the turn that a message starts in the open run of a delegate.
pub(super) const OPEN_TASK: &str = "Your own task is still open; the last thing you say goes to the agent that waits for you, so repeat its result if you have one already.";

/// What a delivery attempt came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Delivery {
    /// A turn started; the notices are delivered.
    Delivered,
    /// A turn may still run. Its end or teardown owns the slot.
    InFlight,
    /// A steer may have reached its turn; its reports cannot be retried.
    Fenced,
    /// The parent is busy or its slot is queued: another trigger retries.
    Later,
    BusyCodex,
    BeforeWindow,
    /// The parent is parked: the notices wait for its next turn.
    Held,
    HeldByLaunchPolicy,
    /// Resuming the parked delegate failed for now (no capacity, ...): try
    /// again after a pause.
    Retry,
    ReadRetry,
    /// The parent will never take them.
    Undeliverable,
}

/// Whether the delegate was cut off by the daemon going down (it did not
/// finish, fail or get stopped by anyone).
pub(super) fn restarted(e: &NoticeEntry) -> bool {
    e.status == DelegationStatus::Stopped
        && (left_by_restart(e) || CUT.iter().any(|word| because(e, word)))
}

pub(super) fn because(e: &NoticeEntry, word: &str) -> bool {
    matches!(&e.reason, Some((reason, _)) if reason.strip_suffix(UNSENT).unwrap_or(reason) == word)
}

/// Whether the restart lost a follow-up for the delegate.
pub(super) fn unsent(e: &NoticeEntry) -> bool {
    matches!(&e.reason, Some((reason, _)) if reason.ends_with(UNSENT))
}

/// Whether recovery does not continue it: it waited, with no turn of its own,
/// this restart cut the turn that the last one had continued, its row owed no
/// turn, or its session has ended.
pub(super) fn left_by_restart(e: &NoticeEntry) -> bool {
    e.status == DelegationStatus::Stopped
        && (because(e, DAEMON_RESTARTED_WAITING)
            || because(e, DAEMON_RESTARTED_AGAIN)
            || because(e, DAEMON_RESTARTED_ENDED)
            || because(e, DAEMON_RESTARTED_LEFT)
            || because(e, DAEMON_RESTARTED_NOT_STARTED))
}

/// One notice as a line of text.
fn line(e: &NoticeEntry) -> String {
    if let Some((told, _)) = &e.told {
        return told.clone();
    }
    if restarted(e) && because(e, DAEMON_RESTARTED_NOT_STARTED) {
        return format!(
            "delegate {} ({}) did not start: the daemon restarted before it got its task. \
             Start it again with fleet_delegate if you still need it",
            e.title, e.child
        );
    }
    let mut s = if because(e, DAEMON_RESTARTED_WAITING) {
        format!(
            "delegate {} ({}) was waiting for its own delegates or background tasks \
             when the daemon restarted",
            e.title, e.child
        )
    } else if because(e, DAEMON_RESTARTED_AGAIN) {
        format!(
            "delegate {} ({}) stopped: the daemon restarted two times while it worked, \
             so Fleet does not continue it by itself",
            e.title, e.child
        )
    } else if restarted(e) {
        format!(
            "delegate {} ({}) was interrupted before it finished: the daemon restarted",
            e.title, e.child
        )
    } else {
        let mut s = format!(
            "delegate {} ({}) finished: {}",
            e.title,
            e.child,
            e.status.as_str()
        );
        if let Some((reason, released)) = &e.reason {
            let _ = write!(s, " ({reason})");
            if *released {
                s.push_str("; background wait timed out after 1 hour; the session continues");
            }
        }
        s
    };
    if e.generation > 1 {
        let _ = write!(s, ", run {}", e.generation);
    }
    if e.status == DelegationStatus::Stopped && because(e, DAEMON_RESTARTED_ENDED) {
        s.push_str(
            "; its session has ended, so it cannot be continued; \
             call fleet_delegate_output to see how far it got",
        );
    } else if restarted(e) && because(e, CUT[1]) {
        s.push_str(
            "; Fleet may continue it by itself, so send it no message now. When you have no other \
             work, look at fleet_delegates before you end your turn: if it still shows it as \
             stopped, call fleet_delegate_message",
        );
    } else if restarted(e) && because(e, CUT[2]) {
        s.push_str("; a later run of it exists: check it in fleet_delegates before you message it");
    } else if restarted(e) {
        s.push_str(
            "; its session is kept: call fleet_delegate_message to continue it, \
             or fleet_delegate_output to see how far it got",
        );
        if because(e, DAEMON_RESTARTED_WAITING) {
            s.push_str(". Stored reports of its delegates come first in its next turn");
        }
    } else {
        s.push_str("; call fleet_delegate_output for details");
    }
    if restarted(e) && unsent(e) {
        s.push_str(
            ". It did not get the follow-ups that still waited for it (one or more), and Fleet does \
             not keep their text",
        );
        s.push_str(if because(e, CUT[1]) || because(e, CUT[2]) {
            ". A run that Fleet continues has only the old task: its report does not answer them. \
             After that run, or if Fleet does not continue it, send each of them again if you still \
             need it"
        } else {
            ": send each of them again if you still need it"
        });
    }
    if because(e, "resume_failed") {
        s.push_str(". Look for an answer in its transcript before you start the work again");
    }
    for (index, child) in e.unconfirmed_children.iter().enumerate() {
        let start = if index == 0 {
            "\nIt may not have read the reports of "
        } else {
            ", "
        };
        let _ = write!(s, "{start}{child}");
    }
    match e.unconfirmed_children.len() {
        0 => {}
        fleet_core::model::MAX_UNCONFIRMED_CHILDREN => s.push_str(" and maybe others."),
        _ => s.push('.'),
    }
    s
}

/// What a notice adds about the recipient's active runs (running or queued).
fn remaining(kids: u32) -> String {
    match kids {
        0 => "(none of your delegates is still running)".to_owned(),
        1 => "(1 of your delegates is still running; its notice will come)".to_owned(),
        n => format!("({n} of your delegates are still running; their notices will come)"),
    }
}

/// The text of a notice turn for `entries`.
pub(super) fn notice_text(entries: &[NoticeEntry]) -> String {
    match entries {
        [one] => line(one),
        many => {
            let interrupted = many.iter().filter(|e| restarted(e)).count();
            let mut s = if interrupted == many.len() {
                format!(
                    "The daemon restarted; {} delegates did not finish:",
                    many.len()
                )
            } else if many.iter().any(|e| e.told.is_some()) {
                format!("{} updates from Fleet:", many.len())
            } else if interrupted > 0 {
                format!(
                    "{} delegates reported ({interrupted} interrupted because the daemon restarted):",
                    many.len()
                )
            } else {
                format!("{} delegates finished:", many.len())
            };
            for e in many.iter().take(MAX_NOTICE_LINES) {
                s.push_str("\n- ");
                s.push_str(&line(e));
            }
            if many.len() > MAX_NOTICE_LINES {
                let _ = write!(
                    s,
                    "\n- ... and {} more; call fleet_delegates for the full list",
                    many.len() - MAX_NOTICE_LINES
                );
            }
            s
        }
    }
}

fn notice_ctx() -> RequestCtx {
    RequestCtx::internal()
}

impl Inner {
    // ---- batching --------------------------------------------------------------

    /// Starts the batching timer of `parent`'s notices if none runs.
    pub(super) fn arm_notice(self: &Arc<Self>, parent: SessionId) {
        self.arm_notice_locked(&mut self.state.lock(), parent);
    }

    fn notice_wake_eligible(&self, st: &State, parent: SessionId) -> bool {
        !st.report_scan_held(parent)
            && (self.delivery.get().is_none()
                || (!self.closing()
                    && !st.away.contains_key(&parent)
                    && (st.runs.contains_key(&parent)
                        || st.notices.get(&parent).is_some_and(Notices::has_news))))
    }

    pub(super) fn arm_notice_locked(self: &Arc<Self>, st: &mut State, parent: SessionId) {
        let mut changed = self.deps.limits.subscribe();
        let (life, cancel) = {
            let eligible = self.notice_wake_eligible(st, parent);
            let Some(n) = st.notices.get_mut(&parent) else {
                return;
            };
            if !eligible || n.is_empty() {
                // The delivery that has the reports in its hands looks again at its end.
                n.redo |= n.delivering;
                if let Some(timer) = n.timer.take() {
                    timer.cancel();
                }
                return;
            }
            if n.timer.is_some() {
                return;
            }
            let cancel = self.deps.shutdown.child_token();
            n.timer = Some(cancel.clone());
            (n.life, cancel)
        };
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                #[cfg(test)]
                inner.gates.timer_claim.pause(parent).await;
                let busy_codex =
                    inner.delivery.get().is_some() && inner.sessions.in_busy_codex(parent);
                let (deadline, fallback_only) = {
                    #[cfg(feature = "test-support")]
                    let _notice_claim = inner.notice_claim_gate.read().await;
                    let mut st = inner.state.lock();
                    let limits = inner.limits();
                    let eligible = inner.notice_wake_eligible(&st, parent);
                    let Some(n) = st.notices_in(parent, life) else {
                        break;
                    };
                    if cancel.is_cancelled() {
                        break;
                    }
                    if !eligible || n.is_empty() {
                        n.timer = None;
                        break;
                    }
                    let ordinary = n.deadline(limits.notice_quiet, limits.notice_cap);
                    let deadline = if busy_codex {
                        n.fallback_deadline().map_or(ordinary, |fallback| {
                            if n.waiting_for_busy_steer {
                                fallback
                            } else {
                                ordinary.min(fallback)
                            }
                        })
                    } else {
                        ordinary
                    };
                    let fallback_only = deadline < ordinary;
                    let deadline = n.retry_at.map_or(deadline, |retry| deadline.max(retry));
                    let deadline = tokio::time::Instant::from_std(deadline);
                    if deadline > tokio::time::Instant::now() {
                        (Some(deadline), false)
                    } else {
                        n.retry_at = None;
                        n.timer = None;
                        if n.delivering {
                            n.redo = true;
                            break;
                        }
                        n.delivering = true;
                        (None, fallback_only)
                    }
                };
                let Some(deadline) = deadline else {
                    let _ = inner
                        .deliver_claimed(parent, None, life, fallback_only)
                        .await;
                    break;
                };
                #[cfg(test)]
                inner.gates.timer_wait.pause(parent).await;
                tokio::select! {
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep_until(deadline) => {},
                    _ = changed.changed() => {},
                }
            }
            #[cfg(test)]
            inner.gates.timer_exited.signal(parent);
        });
    }

    pub(super) async fn queue_reclaim(
        self: &Arc<Self>,
        child: SessionId,
        parent: SessionId,
        (floor, processes): crate::reach::Grant,
    ) {
        let skip = |reason: &str| tracing::debug!(%child, %parent, reason, "reclaim mail skipped");
        if self.closing() || processes.unresolved || self.state.lock().runs.contains_key(&child) {
            skip("shutdown or invalid sender");
            return;
        }
        let Ok(sender) = self.sessions.get(child).await else {
            skip("sender unavailable");
            return;
        };
        let before_epoch = self.state.lock().terminal_epoch;
        let Ok(Some(target)) = self.notice_receiver(parent).await else {
            skip("parent unavailable");
            return;
        };
        let modes = self.sessions.autonomy(parent, target.permission_mode);
        if sender.parent != Some(parent)
            || sender.state != SessionState::Stopped
            || sender.project_id.is_none()
            || sender.project_id != target.project_id
            || target.hidden
            || !(target.state.is_busy()
                || matches!(target.state, SessionState::Idle | SessionState::Parked))
            || !modes.ceiling.within(floor)
        {
            skip("state, project or authority");
            return;
        }
        let mail = Mail {
            from: child,
            text: format!(
                "Fleet stopped delegate {child} because background tasks remained five minutes after wait expiry."
            ),
            authority: Some(crate::reach::QueuedAuthority {
                floor,
                processes,
                senders: vec![(child, String::new())],
                followups: Vec::new(),
            }),
        };
        let Some(auth) = &mail.authority else { return };
        let limit = self.reach.queued_sender_floor(child, auth).await;
        let limit = limit.unwrap_or(fleet_core::model::PermissionMode::Plan);
        #[cfg(test)]
        self.gates.peer_sending.pause(parent).await;
        let mut st = self.state.lock();
        if st.terminal_epoch != before_epoch {
            let hooks = super::Hooks(Arc::downgrade(self));
            let cap = (floor, auth.processes.clone());
            return super::SessionHooks::background_reclaimed(&hooks, child, parent, cap);
        }
        let gone = st.away.get(&parent) == Some(&Away::Stopped) || st.ends.contains_key(&parent);
        if self.closing() || gone || st.runs.contains_key(&child) || !modes.ceiling.within(limit) {
            skip("shutdown, session or authority changed");
            return;
        }
        if self.worktrees.check_mail_target(&target).is_err() {
            skip("parent worktree unavailable");
            return;
        }
        if let Err(error) = st.push_mail(parent, mail, super::state::Caps::of(&self.limits())) {
            tracing::warn!(%child, %parent, reason = error.code, "reclaim mail refused");
            return;
        }
        self.interest_changed(&st, parent);
        drop(st);
        if self.sessions.is_live(parent) {
            self.after_idle(parent);
        }
    }

    /// Called when `session` just became idle: deliver what waits for it.
    pub(super) fn after_idle(self: &Arc<Self>, session: SessionId) {
        let (notices, mail) = {
            let st = self.state.lock();
            (
                st.notices.contains_key(&session),
                st.mail.contains_key(&session),
            )
        };
        if notices {
            let inner = Arc::clone(self);
            tokio::spawn(async move { inner.try_deliver(session).await });
        }
        if mail {
            self.spawn_mail(session, true);
        }
    }

    pub(super) fn spawn_mail(self: &Arc<Self>, session: SessionId, on_idle: bool) {
        if self.sessions.restart_refusal(session).is_some() {
            if let Some(actor) = self.sessions.mail_actor(session) {
                self.arm_mail_wait(&mut self.state.lock(), session, actor);
            }
            return;
        }
        self.launch_mail(session, self.claim_head(session, on_idle));
    }

    fn launch_mail(self: &Arc<Self>, session: SessionId, claim: Option<(Mail, Life)>) {
        let Some((mail, token)) = claim else {
            return;
        };
        let mut worker = MailWorker {
            inner: Arc::clone(self),
            session,
            token: Some(token),
            may_send: false,
            receipt_actor: None,
        };
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            inner.deliver_mail(mail, &mut worker).await;
            #[cfg(test)]
            inner.gates.mail_finished.signal(session);
        });
        #[cfg(test)]
        self.gates.mail_spawned.signal(session);
    }

    /// The sender of the first mail that may start a turn on `session` now.
    pub(super) fn waking_mail(&self, st: &State, session: SessionId) -> Option<SessionId> {
        self.sessions.idle_mail_actor(session, true)?;
        let person = |run: &super::state::Run| st.has_waiting_person_send(run.rec.root, session);
        let held = st.intents.contains_key(&session)
            || st.mail_refused.contains(&session)
            || st.mail_tries.get(&session) > Some(&MAX_RESUME_RETRIES)
            || st.check_followup(session).is_err()
            || st.runs.get(&session).is_some_and(person);
        let head = st.mail.get(&session)?.front()?;
        (!held).then_some(head.from)
    }

    /// As `waking_mail`, if no other send holds the mail. Else the end of that send wakes it.
    fn free_mail(&self, st: &mut State, session: SessionId) -> Option<SessionId> {
        let from = self.waking_mail(st, session)?;
        let token = st.claim_mail(session, 1, true, None)?;
        st.finish_mail(session, token, true)?;
        Some(from)
    }

    /// The last look of a message turn, until the store has its input.
    pub(super) fn mail_may_start(&self, session: SessionId) -> bool {
        let st = self.state.lock();
        let run = st.runs.get(&session);
        run.is_none_or(|run| run.owned_wait.is_none()) || self.waking_mail(&st, session).is_some()
    }

    /// In an owned wait mail needs a slot: queues a turn that takes it.
    fn queue_mail_turn(self: &Arc<Self>, st: &mut State, session: SessionId) -> bool {
        let Some(run) = st.runs.get(&session).filter(|r| r.owned_wait.is_some()) else {
            return false;
        };
        let root = run.rec.root;
        if !st.retry_blocked(root, session) && self.free_mail(st, session).is_some() {
            if let Some(run) = st.runs.get_mut(&session) {
                run.wake_queued = true;
            }
            st.push_job(root, Job::Wake { parent: session }, false);
            let cap = self.limits().tree_concurrency_cap();
            self.launch(self.pump(st, root, cap));
            self.publish_waits(st);
        }
        true
    }

    /// `session`'s running turn just entered its native wait: a notice that
    /// is due now would otherwise wait for a turn end that never comes.
    pub(super) fn native_wait_started(self: &Arc<Self>, session: SessionId) {
        if self.state.lock().notices.contains_key(&session) {
            self.spawn_delivery(session);
        }
    }

    /// Tries `parent`'s delivery on a task of its own.
    fn spawn_delivery(self: &Arc<Self>, parent: SessionId) {
        let inner = Arc::clone(self);
        tokio::spawn(async move { inner.try_deliver(parent).await });
    }

    // ---- delivery --------------------------------------------------------------

    /// Delivers `parent`'s batch if it is due and the parent can take it.
    pub(super) async fn try_deliver(self: &Arc<Self>, parent: SessionId) {
        let limits = self.limits();
        let life = {
            #[cfg(feature = "test-support")]
            let _notice_claim = self.notice_claim_gate.read().await;
            let mut st = self.state.lock();
            if st.report_scan_held(parent) {
                return;
            }
            let Some(n) = st.notices.get_mut(&parent) else {
                return;
            };
            if n.delivering {
                // That delivery may fail because of whatever asked for this
                // one (a turn end refusing its steer): it tries again.
                n.redo = true;
                return;
            }
            let now = tokio::time::Instant::now().into_std();
            if n.is_empty()
                || now < n.deadline(limits.notice_quiet, limits.notice_cap)
                || n.retry_at.is_some_and(|retry| now < retry)
            {
                return;
            }
            n.delivering = true;
            n.life
        };
        self.deliver_claimed(parent, None, life, false).await;
    }

    /// What `parent`'s batching timer does when it fires, done now (tests
    /// force the moment it happens at).
    /// `None`: nothing to deliver.
    #[cfg(test)]
    pub(super) async fn deliver_now(self: &Arc<Self>, parent: SessionId) -> Option<Delivery> {
        let life = self.claim_batch(parent)?;
        Some(self.deliver_claimed(parent, None, life, false).await)
    }

    /// Marks `parent`'s batch as being delivered: its life, or `None` if
    /// it is empty or claimed already.
    #[cfg(test)]
    fn claim_batch(&self, parent: SessionId) -> Option<Life> {
        let mut st = self.state.lock();
        match st.notices.get_mut(&parent) {
            Some(n) if !n.is_empty() && !n.delivering => {
                n.delivering = true;
                Some(n.life)
            }
            _ => None,
        }
    }

    /// A queued notice turn got its slot.
    pub(super) async fn run_wake(self: Arc<Self>, parent: SessionId, grant: SlotReservationProof) {
        let mail = self.free_mail(&mut self.state.lock(), parent);
        if let Some(from) = mail {
            let job = super::state::ResumeJob {
                retry: None,
                restart: None,
                child: parent,
                from,
                text: OPEN_TASK.into(),
                authority: None,
            };
            return Box::pin(self.run_resume(job, grant)).await;
        }
        let (held, life, launched) = {
            let mut st = self.state.lock();
            let Some(reservation) = grant
                .live_id_for(parent)
                .filter(|&id| Self::owns_wake(&st, parent, id))
            else {
                return;
            };
            let life = if !st.fresh_scans.contains_key(&parent)
                && let Some(batch) = st.notices.get_mut(&parent)
            {
                if batch.delivering {
                    batch.redo = true;
                    None
                } else if batch.is_empty() {
                    None
                } else {
                    batch.delivering = true;
                    Some(batch.life)
                }
            } else {
                None
            };
            let launched = if life.is_none() {
                self.undo_wake_locked(&mut st, parent, reservation)
            } else {
                Vec::new()
            };
            (
                (reservation, st.runs[&parent].works.clone()),
                life,
                launched,
            )
        };
        self.launch(launched);
        if let Some(life) = life {
            self.deliver_claimed(parent, Some(held), life, false).await;
        }
    }

    /// The part of a delivery after `delivering` was claimed in `life`;
    /// always ends by clearing the flag, unless the batch has a later life
    /// by then (the parent was stopped or reopened meanwhile), which is not
    /// this delivery's to touch.
    async fn deliver_claimed(
        self: &Arc<Self>,
        parent: SessionId,
        mut reservation: Option<(ReservationId, Guard)>,
        life: Life,
        fallback_only: bool,
    ) -> Delivery {
        let mut continuation = None;
        let mut outcome = self
            .deliver(
                parent,
                &mut reservation,
                life,
                fallback_only,
                &mut continuation,
            )
            .await;
        if !matches!(outcome, Delivery::Delivered | Delivery::InFlight)
            && let Some(claim) = continuation.as_ref()
            && let Err(error) = self.restore_continuation(claim, None).await
        {
            tracing::warn!(session = %parent, %error, "could not restore the exact report wait");
            outcome = Delivery::InFlight;
        }
        let (retries, redo, launched) = {
            let mut st = self.state.lock();
            let launched = match &reservation {
                Some((id, _)) if !matches!(outcome, Delivery::Delivered | Delivery::InFlight) => {
                    self.undo_wake_locked(&mut st, parent, *id)
                }
                _ => Vec::new(),
            };
            let mut retries = None;
            let mut remove = false;
            let mut redo = false;
            if let Some(n) = st.notices_in(parent, life) {
                n.delivering = false;
                n.park_lines.clear();
                redo = std::mem::take(&mut n.redo);
                n.waiting_for_busy_steer = outcome == Delivery::BusyCodex;
                redo |= matches!(outcome, Delivery::BusyCodex | Delivery::BeforeWindow);
                match outcome {
                    Delivery::ReadRetry => {
                        redo = true;
                        n.retry_at =
                            Some((tokio::time::Instant::now() + Self::retry_delay(1)).into_std());
                    }
                    Delivery::Retry => {
                        n.retries += 1;
                        retries = Some(n.retries);
                        if self.delivery.get().is_some() && n.retries <= MAX_RESUME_RETRIES {
                            n.retry_at = Some(
                                (tokio::time::Instant::now() + Self::retry_delay(n.retries))
                                    .into_std(),
                            );
                        }
                    }
                    Delivery::Delivered => n.retries = 0,
                    Delivery::HeldByLaunchPolicy => redo = false,
                    _ => {}
                }
                // Undeliverable: the parent was read as gone or stopped
                // within this life (a reopen would have started a new one).
                // An empty batch stays while a reopen is loading into it.
                remove = outcome == Delivery::Undeliverable || (n.is_idle() && !n.loading());
            }
            if remove {
                if outcome == Delivery::Undeliverable {
                    st.watch_dropped_reports(parent, self.limits().notice_quiet);
                }
                st.drop_batch(parent);
            }
            self.interest_changed(&st, parent);
            let redo = redo_now(redo, remove, retries);
            if (self.delivery.get().is_some()
                && (redo || retries.is_some_and(|attempt| attempt <= MAX_RESUME_RETRIES)))
                || (redo && outcome == Delivery::ReadRetry)
            {
                self.arm_notice_locked(&mut st, parent);
            }
            self.reconcile_parent_wait_locked(&mut st, parent);
            (retries, redo && self.delivery.get().is_none(), launched)
        };
        self.repin(parent);
        self.launch(launched);
        match retries {
            Some(n) if n > MAX_RESUME_RETRIES => self.give_up_resuming(parent, life),
            Some(n) if self.delivery.get().is_none() => self.retry_delivery(parent, n),
            _ => {}
        }
        if redo {
            self.spawn_delivery(parent);
        }
        outcome
    }

    /// Tries `parent`'s delivery again after the backoff of its `attempt`th
    /// failure.
    fn retry_delay(attempt: u32) -> Duration {
        RESUME_RETRY_BASE
            .saturating_mul(1u32 << attempt.saturating_sub(1).min(5))
            .min(RESUME_RETRY_MAX)
    }

    fn retry_delivery(self: &Arc<Self>, parent: SessionId, attempt: u32) {
        let delay = Self::retry_delay(attempt);
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            if !inner.closing() {
                inner.try_deliver(parent).await;
            }
        });
    }

    /// A parked delegate could not be resumed for its notices again and
    /// again: the delegation fails, so that its own parent hears of it. The
    /// notices stay `notified: false` in the store.
    fn give_up_resuming(self: &Arc<Self>, parent: SessionId, life: Life) {
        if self.delivery.get().is_some() {
            let mut st = self.state.lock();
            let exact_wait = st.runs.get(&parent).and_then(|run| {
                let proof = run.owned_wait?;
                (!run.settling
                    && run.pending_end.is_none()
                    && run.reservation.is_none()
                    && run.rec.phase == DelegationPhase::Idle
                    && proof.key.generation == Some(run.rec.generation)
                    && matches!(
                        proof.evidence,
                        fleet_store::broker_delivery::EndEvidence::Waiting(_)
                    )
                    && run.wait_completion.as_ref().is_some_and(|(stamp, _)| {
                        run.observed_turn() == Some(*stamp) && stamp.turn == proof.turn.turn
                    }))
                .then_some(proof)
            });
            if let Some(batch) = st.notices_in(parent, life)
                && !batch.delivering
                && batch.retries > MAX_RESUME_RETRIES
            {
                batch.retries = 0;
                batch.retry_at = None;
                batch.hold_all();
                self.interest_changed(&st, parent);
                if let Some(proof) = exact_wait {
                    self.begin_durable_settlement_with(
                        &mut st,
                        parent,
                        Outcome::new(DelegationStatus::Failed, Some("resume_failed".into())),
                        Some(proof),
                    );
                }
                drop(st);
                self.repin(parent);
            }
            return;
        }
        {
            let mut st = self.state.lock();
            if st.notices_in(parent, life).is_some() {
                st.drop_batch(parent);
            }
            self.interest_changed(&st, parent);
        }
        tracing::warn!(session = %parent, "could not resume a delegate to deliver its completion notices");
        self.repin(parent);
        self.settle_and_follow(
            parent,
            Outcome::new(
                DelegationStatus::Failed,
                Some(
                    "resume_failed: the delegate could not be resumed to hear from its delegates"
                        .into(),
                ),
            ),
        );
    }

    async fn notice_receiver(&self, parent: SessionId) -> Result<Option<Session>, ServiceError> {
        #[cfg(test)]
        {
            if self.gates.notice_read_error.take(parent) {
                return Err(
                    fleet_store::StoreError::ReadTask("test receiver read failure".into()).into(),
                );
            }
            if self.gates.notice_lookup.take(parent) {
                return Ok(None);
            }
        }
        tokio::time::timeout(RECEIVER_READ_BUDGET, self.sessions.get_optional(parent))
            .await
            .map_err(|_| {
                ServiceError::unavailable("reading the notice receiver reached its deadline")
            })?
    }

    async fn deliver(
        self: &Arc<Self>,
        parent: SessionId,
        reservation: &mut Option<(ReservationId, Guard)>,
        life: Life,
        fallback_only: bool,
        continuation: &mut Option<WakeReservation>,
    ) -> Delivery {
        let row = match self.notice_receiver(parent).await {
            Ok(Some(row)) => row,
            Ok(None) => return Delivery::Undeliverable,
            Err(_) => return Delivery::ReadRetry,
        };
        if row.hidden
            || matches!(
                row.state,
                SessionState::Stopped | SessionState::Failed { .. }
            )
        {
            // A reopen holds what it loads (and what settles meanwhile)
            // while its row still reads as ended, however long it waits for
            // room or its harness: that batch is not a stopped parent's to
            // drop.
            let reopening = !row.hidden
                && matches!(
                    self.state.lock().away.get(&parent),
                    Some(Away::Reopening(_))
                );
            return if reopening {
                Delivery::Held
            } else {
                Delivery::Undeliverable
            };
        }
        // At a usage limit the turn fails, and what it carries is used up. It stays news.
        let limit = fleet_core::model::InterruptionCause::UsageLimit;
        let stop = row.interrupted.as_ref().map(|stop| stop.cause);
        let limited = row.state == SessionState::Idle && self.sessions.limited(parent);
        if limited || stop == Some(limit) && !self.waits_for_notices(parent) {
            return Delivery::Held;
        }
        let parked = row.state == SessionState::Parked;
        let now = tokio::time::Instant::now().into_std();
        let fallback = if self.delivery.get().is_some() {
            let limits = self.limits();
            let mut st = self.state.lock();
            if st.fresh_scans.contains_key(&parent) {
                return Delivery::Later;
            }
            if let Some(run) = st.runs.get(&parent)
                && !run.admits(Some(Continuation::Report))
            {
                return Delivery::Later;
            }
            let run = st.runs.contains_key(&parent);
            let Some(batch) = st.notices_in(parent, life) else {
                return Delivery::Held;
            };
            // Here, before it takes a slot.
            if run && !batch.holds_run() {
                return Delivery::Held;
            }
            if fallback_only
                && matches!(row.state, SessionState::Parked | SessionState::Idle)
                && now < batch.deadline(limits.notice_quiet, limits.notice_cap)
            {
                return Delivery::BeforeWindow;
            }
            batch.fallback_deadline()
        } else {
            None
        };
        let steer = match row.state {
            // A user's tab is never resumed for a notice; a delegate that is
            // waiting for its delegates would otherwise never hear them.
            SessionState::Parked if self.closing() || !self.waits_for_notices(parent) => {
                return Delivery::Held;
            }
            SessionState::Parked | SessionState::Idle => None,
            // Its harness's own wait never ends for a fleet notice, so the
            // turn end this would wait for never comes. Delivered once the
            // turn echoes it (see `steer_notice`).
            // (A queued wake that got its slot meanwhile gives it back and
            // leaves this to a wait or turn end that holds none.)
            SessionState::Running { turn }
                if reservation.is_none() && self.sessions.in_native_wait(parent) =>
            {
                Some((turn, steer::Method::NativeWait))
            }
            SessionState::Running { turn }
                if reservation.is_none()
                    && self.sessions.in_busy_codex(parent)
                    && fallback.is_some() =>
            {
                if fallback.is_some_and(|deadline| now < deadline) {
                    return Delivery::BusyCodex;
                }
                Some((turn, steer::Method::CodexTransport))
            }
            _ => return Delivery::Later,
        };
        if row.state == SessionState::Parked
            && let Err(error) = self
                .sessions
                .check_open_origin(&row.harness, OpenOrigin::BrokerNotice)
        {
            return self.hold_launch_refusal(parent, life, error).await;
        }

        #[cfg(test)]
        self.gates.slot.pause(parent).await;
        // A delegate's notice turn is part of its run: it needs a slot (a
        // steered notice rides the turn that holds one).
        if steer.is_none() {
            match self.take_slot_for_wake(&row, life, reservation.clone()) {
                Ok(slot) => *reservation = slot,
                Err(later) => return later,
            }
        }
        if let Some((reservation, _)) = *reservation
            && self.delivery.get().is_some()
        {
            let attempt = self
                .state
                .lock()
                .runs
                .get(&parent)
                .and_then(|run| ResumeAttempt::new(run, reservation));
            let Some(attempt) = attempt else {
                return Delivery::Held;
            };
            let source = Some(Continuation::Report);
            match self.claim_continuation(attempt, source).await {
                Ok(claim) => *continuation = claim,
                Err(error) if error.not_sent => return Delivery::ReadRetry,
                Err(error) => {
                    tracing::warn!(session = %parent, %error, "report continuation charge is unresolved");
                    return Delivery::InFlight;
                }
            }
        }

        #[cfg(test)]
        self.gates.slot.pause(parent).await;
        // Reports the parent missed while it was stopped wait for its next
        // turn from a person, however late this timer fires: they become a
        // turn of their own only with a delegate that settled since (or for a
        // delegate that is waiting for them).
        // The count includes the settlements in this batch, not later ones.
        let (entries, kids, lost) = {
            let mut st = self.state.lock();
            // A run can have begun since the first look.
            let waiting = st.run_hears(parent, life);
            let limits = self.limits();
            let may_wake = steer.is_none() && st.line_may_wake(&row);
            // A steer names stored reports.
            let max = [0, MAX_NOTICE_LINES][usize::from(steer.is_none())];
            let mut entries = match st.notices_in(parent, life) {
                Some(n) if waiting || n.wakes(may_wake) => {
                    // Advice asks one time. If the turn is refused, it waits for the next one.
                    if !waiting && !n.wakes(false) {
                        n.hold_all();
                    }
                    let mut entries = n.take_for_delivery(limits.notice_quiet, max);
                    let lines = entries.iter().filter(|e| e.told.is_some());
                    n.park_lines = lines.cloned().collect();
                    // A second steer could end without an echo, too: a repeat waits for a turn.
                    // So does a delegate without a session, which the store refuses in a steer.
                    let repeat = |e: &mut NoticeEntry| {
                        steer.is_some() && (e.retried || because(e, DAEMON_RESTARTED_NOT_STARTED))
                    };
                    n.restore(entries.extract_if(.., repeat).collect());
                    let limit = fleet_store::MAX_PAGE_LIMIT as usize;
                    if self.delivery.get().is_some() && steer.is_some() && entries.len() > limit {
                        n.restore(entries.split_off(limit));
                        n.redo = true;
                    }
                    entries
                }
                Some(n) if steer.is_none() => {
                    n.hold_all();
                    Vec::new()
                }
                _ => Vec::new(),
            };
            self.mark_cut(&st, &mut entries);
            let kids = Self::kids_after_reports(&st, parent, &entries);
            let lost = !waiting && entries.iter().all(|e| e.hold != super::state::Hold::No);
            (entries, kids, lost)
        };
        if entries.is_empty() {
            return Delivery::Held;
        }
        #[cfg(test)]
        self.gates.send.pause(parent).await;
        let wake_attempt = {
            let mut st = self.state.lock();
            // Stopped while this delivery was being prepared: the batch it
            // took from is gone (a reopen may already have loaded these
            // reports again, unread). Not sent, not handed back.
            //
            // Remaining limit: a stop and reopen that both fit between this
            // check and the session accepting the turn (one 20 ms retry
            // pause of a send that found the actor gone) can still deliver a
            // report the reopen also loaded. Claiming the batch in the
            // session's own turn preparation would close it by construction.
            // The next refused turn takes that report out ([`Notices::put_back`]).
            let wake_attempt = reservation
                .as_ref()
                .and_then(|(id, _)| ResumeAttempt::new(st.runs.get(&parent)?, *id));
            if let Some(batch) = st.notices_in(parent, life) {
                if reservation.is_some() && wake_attempt.is_none() {
                    batch.restore(entries);
                    batch.redo = true;
                    return Delivery::Held;
                }
            } else {
                if self.delivery.get().is_none() {
                    st.drop_reports(parent, entries);
                }
                return Delivery::Held;
            }
            wake_attempt
        };
        #[cfg(test)]
        self.gates.send_checked.pause(parent).await;
        let first = entries[0].child;
        let text = self.report_batch(&entries, kids);
        if let Some((turn, method)) = steer
            && self.delivery.get().is_some()
        {
            return self
                .steer_cutover(parent, life, turn, method, &text, entries)
                .await;
        }
        if let Some((turn, _)) = steer {
            return self
                .steer_notice(parent, life, turn, first, &text, entries)
                .await;
        }
        // A delegate waiting for these is resumed like any of its turns: if
        // the daemon is at its live-session limit, it waits in line for a
        // session (and reads `queued` meanwhile) instead of failing.
        let ctx = if parked && self.waits_for_notices(parent) {
            super::spawn::queued_ctx(self, parent, false, None, self.deps.shutdown.child_token())
        } else {
            notice_ctx()
        };
        let input = TurnInput::generated_text(text, InputOrigin::Report)
            .with_source(report_source(&entries));
        let provenance = Provenance::DelegateNotice { child: first };
        let (sent, legacy_entries, may_run) = if self.delivery.get().is_some() {
            let claim = Box::new(Claim {
                inner: Arc::clone(self),
                session: parent,
                entries,
                life: Some(life),
                reservation: wake_attempt,
                mail: Vec::new(),
                mail_life: None,
                mail_attempt: None,
                accepting: false,
                accepted: HashSet::new(),
                sender_releases: true,
                lost,
            });
            let (sent, may_run) = self
                .sessions
                .send_claimed_turn(&ctx, parent, input, provenance, claim)
                .await;
            (sent, None, may_run)
        } else {
            let sent = self
                .sessions
                .send_turn_as(&ctx, parent, input, provenance)
                .await;
            (sent, Some(entries), false)
        };
        #[cfg(test)]
        let sent = sent.map_err(|error| {
            if self.gates.notice_dispatch_not_found.take(parent) {
                ServiceError::not_found(parent)
            } else {
                error
            }
        });
        match sent {
            Ok(_) => {
                if let Some((id, _)) = *reservation {
                    let mut st = self.state.lock();
                    if Self::owns_wake(&st, parent, id)
                        && let Some(run) = st.runs.get_mut(&parent)
                        && run.rec.phase == DelegationPhase::Starting
                    {
                        let rec = &mut run.rec;
                        rec.phase = DelegationPhase::Running;
                        rec.updated_at = fleet_core::Timestamp::now();
                        self.persist.upsert(rec.clone());
                    }
                }
                // Marked first: a reopen that flushes and reads in between
                // must find them delivered.
                if let Some(entries) = legacy_entries {
                    self.persist
                        .mark_notified(entries.iter().map(|e| e.child).collect());
                    self.delivered_now(parent, life, &entries);
                }
                Delivery::Delivered
            }
            Err(_) if may_run => Delivery::InFlight,
            Err(e) => {
                if let Some(entries) = legacy_entries {
                    let mut st = self.state.lock();
                    // In a later life the reopen loaded them again (they are
                    // unread): handing these back would list them twice.
                    if let Some(n) = st.notices_in(parent, life) {
                        n.restore(entries);
                    } else {
                        st.drop_reports(parent, entries);
                    }
                }
                if e.unsent_cause == Some(UnsentCause::AntigravityLaunchDisabled) {
                    return self.hold_launch_refusal(parent, life, e).await;
                }
                // A tab parked between the check above and the send (it is
                // never resumed for a report): held for its person's next
                // turn, like a report for a parked tab.
                if e.code == ErrorCode::NotFound {
                    return Delivery::ReadRetry;
                }
                let waiting = self.waits_for_notices(parent);
                let idle_recheck = self.delivery.get().is_some()
                    && e.not_sent
                    && e.unsent_cause != Some(UnsentCause::SettingsRefused)
                    && e.code == ErrorCode::Conflict
                    && self.sessions.is_live(parent);
                if !waiting || idle_recheck {
                    match self.notice_receiver(parent).await {
                        Ok(Some(row)) if !waiting && row.state == SessionState::Parked => {
                            if let Some(n) = self.state.lock().notices_in(parent, life) {
                                n.hold_all();
                            }
                            return Delivery::Held;
                        }
                        Ok(Some(row)) if idle_recheck && row.state == SessionState::Idle => {
                            return if lost {
                                Delivery::Held
                            } else {
                                Delivery::Retry
                            };
                        }
                        Ok(None) => return Delivery::Undeliverable,
                        Err(_) => return Delivery::ReadRetry,
                        Ok(Some(_)) => {}
                    }
                }
                let class = classify(&e);
                // Only a delegate that is waiting for these notices is
                // retried (nobody else would ever wake it, so for a parked one
                // whatever went wrong is worth another try); a user's tab
                // keeps them for its next turn.
                let retry = waiting
                    && (class == Delivery::Retry
                        || (parked && matches!(class, Delivery::Later | Delivery::Held)));
                if retry {
                    Delivery::Retry
                } else if class == Delivery::Retry {
                    Delivery::Held
                } else {
                    class
                }
            }
        }
    }

    async fn hold_launch_refusal(
        &self,
        parent: SessionId,
        life: Life,
        error: ServiceError,
    ) -> Delivery {
        let show = if let Some(batch) = self.state.lock().notices_in(parent, life) {
            let show = batch.has_news();
            batch.hold_all();
            batch.redo = false;
            batch.retry_at = None;
            batch.retries = 0;
            if let Some(timer) = batch.timer.take() {
                timer.cancel();
            }
            show
        } else {
            false
        };
        if show {
            let notice = Notice {
                severity: Severity::Warning,
                code: "antigravity_launch_disabled".into(),
                message: error.message,
                limit: None,
                compaction: None,
            };
            if let Err(error) = self.sessions.post_notice(parent, notice).await {
                tracing::warn!(session = %parent, %error, "could not record the report launch refusal");
            }
        }
        Delivery::HeldByLaunchPolicy
    }

    async fn steer_cutover(
        self: &Arc<Self>,
        parent: SessionId,
        life: Life,
        turn: TurnId,
        method: steer::Method,
        text: &str,
        entries: Vec<NoticeEntry>,
    ) -> Delivery {
        let owner = self
            .state
            .lock()
            .runs
            .get(&parent)
            .and_then(super::state::Run::observed_turn)
            .filter(|stamp| stamp.turn == turn);
        let started = Arc::new(AtomicBool::new(false));
        let inner = Arc::clone(self);
        let request = ReportSteer {
            turn,
            input: TurnInput::generated_text(
                format!("{HELD_NOTICE_MARK}\n{text}"),
                InputOrigin::Report,
            )
            .with_source(report_source(&entries)),
            reports: report_ids(parent, &entries),
            method,
            claim: Arc::new(move || {
                let mut st = inner.state.lock();
                !inner.closing()
                    && owner.is_none_or(|stamp| {
                        st.runs
                            .get(&parent)
                            .and_then(super::state::Run::observed_turn)
                            == Some(stamp)
                    })
                    && st
                        .notices_in(parent, life)
                        .is_some_and(|batch| batch.delivering)
            }),
            started: Arc::clone(&started),
        };
        let mut submission = std::pin::pin!(self.sessions.steer_reports(parent, request));
        let result = match tokio::time::timeout(REPORT_STEER_BUDGET, &mut submission).await {
            Ok(Ok(result)) => result,
            _ if !started.swap(true, Ordering::AcqRel) => {
                ReportSteerOutcome::Resolved(steer::Resolution::Released)
            }
            Err(_) => {
                tracing::warn!(%parent, %turn, ?method, reports = ?report_ids(parent, &entries), "report steer not confirmed yet");
                submission
                    .await
                    .unwrap_or(ReportSteerOutcome::Resolved(steer::Resolution::Unresolved))
            }
            Ok(Err(_)) => ReportSteerOutcome::Resolved(steer::Resolution::Unresolved),
        };
        tracing::info!(%parent, %turn, ?method, ?result, reports = ?report_ids(parent, &entries), "report steer settled");
        #[cfg(test)]
        self.gates.steer_answered.pause(parent).await;
        match result {
            ReportSteerOutcome::Resolved(steer::Resolution::Accepted) => {
                self.persist.reports_accepted(report_ids(parent, &entries));
                self.delivered_now(parent, life, &entries);
                Delivery::Delivered
            }
            ReportSteerOutcome::HeldForProviderEnd
            | ReportSteerOutcome::Refused
            | ReportSteerOutcome::Resolved(steer::Resolution::Released) => {
                let mut accepted = HashSet::new();
                if result == ReportSteerOutcome::Refused {
                    accepted = self.accepted_of(parent, &entries).await;
                }
                // After a reopen the store decides. It had this release before the reopen read it.
                if let Some(batch) = self.state.lock().notices_in(parent, life) {
                    batch.put_back(entries, &accepted);
                }
                if result == ReportSteerOutcome::HeldForProviderEnd {
                    Delivery::Later
                } else {
                    Delivery::Retry
                }
            }
            ReportSteerOutcome::ReleasedWithoutEcho => {
                if let Some(batch) = self.state.lock().notices_in(parent, life) {
                    batch.retry_unconfirmed(entries);
                    return Delivery::Later;
                }
                // The session ended meanwhile, and a later life may have used them already.
                for id in report_ids(parent, &entries) {
                    Box::pin(self.reconcile_settlement_report(id, true)).await;
                }
                Delivery::Later
            }
            _ if method == steer::Method::CodexTransport && self.closing() => Delivery::InFlight,
            ReportSteerOutcome::Resolved(steer::Resolution::Unresolved) => {
                let mut st = self.state.lock();
                let read = st
                    .notices_in(parent, life)
                    .map(|batch| batch.read_of(&entries));
                if let Some(stamp) = owner
                    && let Some(run) = st.runs.get_mut(&parent)
                {
                    if run.rec.generation == stamp.generation {
                        // Fleet can repeat this turn, so nothing ends the run here.
                        let ids = entries.iter().map(NoticeEntry::key);
                        run.unresolved_delivery.extend(ids);
                    }
                    run.read_reports.extend(read.into_iter().flatten());
                }
                Self::retire_claimed_reports(&mut st, parent, life, &entries);
                Delivery::Fenced
            }
        }
    }

    /// Steers `entries` (rendered as `text`) into `parent`'s running turn.
    ///
    /// The harness only queues a steer, so taking it is no proof the agent
    /// will read it: the entries count as delivered when the turn echoes the
    /// message ([`Inner::user_echoed`]), and the turn end hands back any it
    /// never echoed, to be delivered as a notice turn. They are recorded as
    /// steered before the send, so an echo or turn end that comes first finds
    /// them. Not a person's steer: it leaves their open questions alone.
    async fn steer_notice(
        self: &Arc<Self>,
        parent: SessionId,
        life: Life,
        turn: TurnId,
        first: SessionId,
        text: &str,
        entries: Vec<NoticeEntry>,
    ) -> Delivery {
        let source = report_source(&entries);
        let text = format!("{HELD_NOTICE_MARK}\n{text}");
        let id = {
            let mut st = self.state.lock();
            if let Some(n) = st.notices_in(parent, life) {
                n.steer_out(turn, text.clone(), entries)
            } else {
                st.drop_reports(parent, entries);
                return Delivery::Held;
            }
        };
        let sent = self
            .sessions
            .steer_as(
                parent,
                TurnInput::generated_text(text, InputOrigin::Report).with_source(source),
                Provenance::DelegateNotice { child: first },
                Some(turn),
            )
            .await;
        if sent.is_err() {
            // Refused (that turn ended meanwhile): the turn end delivers them
            // (it asked while this held the claim, so this retries).
            if let Some(n) = self.state.lock().notices_in(parent, life) {
                n.steer_refused(id);
            }
            return Delivery::Later;
        }
        Delivery::Delivered
    }

    /// `session`'s turn echoed a user message `text`: a steered batch the
    /// agent has now read, if it is one.
    pub(super) fn user_echoed(&self, session: SessionId, text: &str) {
        if self.delivery.get().is_some() {
            return;
        }
        let Some(delivered) = self.accept_echo(session, text) else {
            return;
        };
        self.persist
            .mark_notified(delivered.iter().map(|e| e.child).collect());
        self.repin(session);
    }

    pub(super) fn accept_echo(&self, session: SessionId, text: &str) -> Option<Vec<NoticeEntry>> {
        if !text.starts_with(HELD_NOTICE_MARK) {
            return None;
        }
        let mut st = self.state.lock();
        let batch = st.notices.get_mut(&session)?;
        let entries = batch.steer_echoed(text)?;
        batch.delivered(&entries);
        if batch.is_idle() && !batch.delivering && !batch.loading() {
            st.drop_batch(session);
        }
        st.unwatch_dropped_reports(session, &entries);
        self.interest_changed(&st, session);
        Some(entries)
    }

    /// `delivered` went out. In `life`, a reopen loading meanwhile must not
    /// bring them back; if the batch moved on from `life` (the parent was
    /// stopped and reopened), the reopen loaded the same reports again, so
    /// they leave the new batch.
    fn delivered_now(&self, parent: SessionId, life: Life, delivered: &[NoticeEntry]) {
        Self::retire_claimed_reports(&mut self.state.lock(), parent, life, delivered);
    }

    fn retire_claimed_reports(
        st: &mut State,
        parent: SessionId,
        life: Life,
        delivered: &[NoticeEntry],
    ) {
        st.unwatch_dropped_reports(parent, delivered);
        if let Some(n) = st.notices.get_mut(&parent) {
            if n.life == life {
                n.delivered(delivered);
            } else {
                n.forget(delivered);
            }
        }
    }

    /// The reports of `entries` that the store has accepted. Without its answer: none.
    async fn accepted_of(&self, parent: SessionId, entries: &[NoticeEntry]) -> HashSet<Key> {
        let ids = report_ids(parent, entries);
        #[cfg(test)]
        let fails = self.gates.accepted_read.take(parent);
        let read = self.deps.store.read(move |conn| {
            #[cfg(test)]
            if fails {
                return Err(fleet_store::StoreError::Closed);
            }
            accepted(conn, &ids)
        });
        match tokio::time::timeout(RECEIVER_READ_BUDGET, read).await {
            Ok(Ok(ids)) => ids.iter().map(|id| (id.child, id.generation)).collect(),
            _ => HashSet::new(),
        }
    }

    /// Whether `session` is a delegate with an active run, i.e. waiting for
    /// the notices it is owed (see `State::pin_of`).
    fn waits_for_notices(&self, session: SessionId) -> bool {
        self.state.lock().runs.contains_key(&session)
    }

    /// Makes room for a notice turn of `row` in its tree: a delegate with an
    /// active run takes a slot, or queues for one (`Err(Later)`; the queued
    /// wake delivers when it is admitted). Sessions that are not active
    /// delegates (roots, settled delegates) take none.
    fn take_slot_for_wake(
        &self,
        row: &Session,
        life: Life,
        reserved: Option<(ReservationId, Guard)>,
    ) -> Result<Option<(ReservationId, Guard)>, Delivery> {
        let parent = row.id;
        if row.depth == 0 && reserved.is_none() {
            return Ok(None);
        }
        let mut st = self.state.lock();
        let issuer = self.reservation_issuer.read();
        let Some(issuer) = issuer.as_ref() else {
            return Err(Delivery::Later);
        };
        let cap = self.limits().tree_concurrency_cap();
        let hears = st.run_hears(parent, life);
        let Some(run) = st.runs.get_mut(&parent) else {
            return if reserved.is_none() {
                Ok(None)
            } else {
                Err(Delivery::Later)
            };
        };
        if !hears || run.settlement_pending || !run.admits(Some(Continuation::Report)) {
            return Err(Delivery::Later);
        }
        let root = run.rec.root;
        if let Some((id, works)) = reserved {
            if run.reservation.as_ref().is_none_or(|slot| slot.id() != id) {
                return Err(Delivery::Later);
            }
            run.rec.phase = DelegationPhase::Starting;
            return Ok(Some((id, works)));
        }
        if run.reservation.is_some() {
            // A turn of this delegate is being started by someone else.
            return Err(Delivery::Later);
        }
        let queue_empty = st.trees.get(&root).is_none_or(|t| t.queue.is_empty());
        let running = st.trees.get(&root).map_or(0, |t| t.running);
        // A delegate has one job in line: if a follow-up of its own is queued
        // already, that turn starts with the held notices (`prepare_turn`).
        let in_line = st
            .trees
            .get(&root)
            .is_some_and(|t| t.queue.iter().any(|j| j.owner() == parent));
        let take = running < cap && queue_empty;
        let Some(run) = st.runs.get_mut(&parent) else {
            return Ok(None);
        };
        if take {
            let (slot, works) = run.reserve_slot(issuer);
            let id = slot.id();
            run.rec.status = DelegationStatus::Running;
            run.rec.phase = DelegationPhase::Starting;
            st.trees.entry(root).or_default().running += 1;
            Ok(Some((id, works)))
        } else if run.wake_queued || in_line {
            Err(Delivery::Later)
        } else {
            run.wake_queued = true;
            st.push_job(root, Job::Wake { parent }, false);
            self.publish_waits(&mut st);
            Err(Delivery::Later)
        }
    }

    fn owns_wake(st: &State, parent: SessionId, id: ReservationId) -> bool {
        st.runs
            .get(&parent)
            .and_then(|run| run.reservation.as_ref())
            .is_some_and(|slot| slot.id() == id)
    }

    pub(super) fn undo_wake_locked(
        self: &Arc<Self>,
        st: &mut State,
        parent: SessionId,
        id: ReservationId,
    ) -> Vec<GrantedJob> {
        self.undo_wake_at(st, parent, id, true)
    }

    /// Undoes a start. A held follow-up goes to the front or to the back of the line.
    pub(super) fn undo_wake_at(
        self: &Arc<Self>,
        st: &mut State,
        parent: SessionId,
        id: ReservationId,
        front: bool,
    ) -> Vec<GrantedJob> {
        if !Self::owns_wake(st, parent, id) {
            return Vec::new();
        }
        let cap = self.limits().tree_concurrency_cap();
        let root = st.runs[&parent].rec.root;
        st.release_slot(parent);
        if let Some(run) = st.runs.get_mut(&parent)
            && matches!(
                run.rec.phase,
                DelegationPhase::Starting | DelegationPhase::Queued
            )
        {
            run.rec.phase = DelegationPhase::Idle;
            run.live_ticket = None;
            if run.rec.waiting_on.take().is_some() {
                st.waits_changed.push(parent);
                st.waiting.remove(&parent);
            }
        }
        self.wake_held(st, parent, front);
        self.reconcile_parent_wait_locked(st, parent);
        if st.runs[&parent]
            .retry_wait
            .as_ref()
            .is_some_and(|retry| retry.cancel.is_cancelled())
        {
            self.reconcile_retry(parent);
        }
        if st.runs[&parent].mail_slot == Some(id) {
            *st.mail_tries.entry(parent).or_default() += 1;
            // A report that came due during this start looks again.
            self.arm_notice_locked(st, parent);
        }
        if let Some(actor) = self.sessions.mail_actor(parent) {
            self.arm_mail_wait(st, parent, actor);
        }
        let launched = self.pump(st, root, cap);
        self.publish_waits(st);
        launched
    }

    /// Puts the held follow-up of `child` in line if nothing works on its run, and gives the root
    /// of its tree. The phase does not say that. A slot, an open turn and an end on its way do:
    /// each of them asks here when it is over, or takes the text itself. A message of the person
    /// that waits for a slot goes first.
    fn wake_held(&self, st: &mut State, child: SessionId, front: bool) -> Option<SessionId> {
        let run = st.runs.get(&child)?;
        run.queued_followup.as_ref()?;
        let root = run.rec.root;
        let works = run.reservation.is_some()
            || run.settling
            || run.pending_end.is_some()
            || run.owned_wait.is_none() && run.observed_turn().is_some();
        let row = self.sessions.live_row(child);
        if works
            || row.is_some_and(|row| row.state.is_busy())
            || st.has_waiting_person_send(root, child)
        {
            return None;
        }
        let (from, text, authority) = st.take_followup(child)?;
        st.enqueue_resume(root, child, from, text, front, authority);
        Some(root)
    }

    /// What held the follow-up of `child` can be over: a turn without a slot, a close or a reopen.
    pub(super) fn resume_held(self: &Arc<Self>, child: SessionId) {
        let mut st = self.state.lock();
        if let Some(root) = self.wake_held(&mut st, child, false) {
            let launched = self.pump(&mut st, root, self.limits().tree_concurrency_cap());
            self.publish_waits(&mut st);
            self.launch(launched);
        }
    }

    // ---- notices held for a parked parent ----------------------------------------

    /// Prepends what is held for `session` (completion notices, agent
    /// messages sent while it was parked) to the turn about to start on it.
    ///
    /// A top-level session's notices are the person's: an agent's message
    /// to it takes only the queued mail, and the reports wait for the
    /// person's next turn (or ride along with a later delegate's notice
    /// turn). A delegate has no person; its parent's follow-up takes them.
    pub(super) fn prepare_turn(
        self: &Arc<Self>,
        session: SessionId,
        input: TurnInput,
        from: TurnFrom,
        ceiling: fleet_core::model::PermissionMode,
    ) -> PreparedTurn {
        if !self.interest.contains(session) {
            return PreparedTurn::unchanged(input);
        }
        let takes_notices = !matches!(from, TurnFrom::Agent { top_level: true });
        let mut outside = Vec::new();
        let (entries, life, mail, mail_life, kids, mail_turn) = {
            let mut st = self.state.lock();
            let limits = self.limits();
            let reports = st.notices.get(&session).is_some_and(Notices::has_reports);
            let wait =
                matches!(from, TurnFrom::HeldPerson) && (!reports || st.startup_wake_held(session));
            let (mut entries, life) = match st.notices.get_mut(&session) {
                Some(n) if takes_notices && !wait && !n.is_empty() && !n.delivering => {
                    if matches!(from, TurnFrom::HeldPerson) && self.delivery.get().is_some() {
                        return PreparedTurn {
                            refused_for_reports: true,
                            ..PreparedTurn::unchanged(input)
                        };
                    }
                    n.delivering = true;
                    let entries = n.take_for_delivery(limits.notice_quiet, MAX_NOTICE_LINES);
                    (entries, Some(n.life))
                }
                _ => (Vec::new(), None),
            };
            let mail_life = if self.closing() {
                None
            } else {
                if matches!(from, TurnFrom::Person | TurnFrom::HeldPerson) {
                    st.mail_refused.remove(&session);
                }
                st.claim_mail(
                    session,
                    usize::MAX,
                    false,
                    self.sessions.mail_actor(session),
                )
            };
            let mut mail = match mail_life.and_then(|_| st.mail.get(&session)) {
                Some(queue) => Vec::from(queue.clone()),
                None => Vec::new(),
            };
            mail.retain(|mail| {
                let Some(authority) = &mail.authority else {
                    return true;
                };
                let floor = self.reach.queued_floor_backstop(mail.from, authority);
                if ceiling.within(floor) {
                    return true;
                }
                tracing::warn!(target: "fleet::audit", sender = %mail.from, target_session = %session, ?floor, ?ceiling, "dropped queued mail outside sender reach");
                outside.push((mail.clone(), Arc::new(AtomicBool::new(true))));
                false
            });
            self.mark_cut(&st, &mut entries);
            let kids = Self::kids_after_reports(&st, session, &entries);
            let slot = st.runs.get(&session).and_then(|run| run.mail_slot);
            let mail_turn = slot.is_some_and(|id| Self::owns_wake(&st, session, id));
            (entries, life, mail, mail_life, kids, mail_turn)
        };
        // A message turn takes its message here, or it does not start.
        let refused = mail_turn && mail_life.is_none();
        if !refused && entries.is_empty() && mail_life.is_none() {
            return PreparedTurn::unchanged(input);
        }
        let mut lead = String::new();
        if !entries.is_empty() {
            // Marked, so the agent and the app can tell what fleet reports from
            // what the person typed after it. A turn of its own needs no mark.
            lead.push_str(HELD_NOTICE_MARK);
            lead.push('\n');
            lead.push_str(&self.report_batch(&entries, kids));
            lead.push_str("\n\n");
        }
        let mut content =
            Vec::with_capacity(usize::from(!lead.is_empty()) + mail.len() + input.content.len());
        // Each block's origin, for fleet's send record: the held lead is a
        // report, each mail block is mail, and the input's own blocks keep
        // theirs (by default its sender's).
        let mut origins = Vec::with_capacity(content.capacity());
        if !lead.is_empty() {
            content.push(ContentBlock::Text { text: lead });
            origins.push(InputOrigin::Report);
        }
        let mut starts = vec![None; origins.len()];
        let mut riders = Vec::with_capacity(mail.len());
        let mail = mail
            .into_iter()
            .map(|mail| {
                let (mut text, start) = mail_text(&mail.from, &mail.text);
                text.push_str("\n\n");
                starts.push(Some(start));
                let block = content.len();
                content.push(ContentBlock::Text { text });
                origins.push(InputOrigin::Mail);
                let refused = Arc::new(AtomicBool::new(false));
                if let Some(authority) = &mail.authority {
                    let check = self.queued_guard(mail.from, session, authority.clone());
                    let consumed = Arc::clone(&refused);
                    riders.push(TurnRider {
                        block,
                        guard: Arc::new(move || {
                            let check = Arc::clone(&check);
                            let consumed = Arc::clone(&consumed);
                            Box::pin(async move {
                                let result = check().await;
                                // The last check counts: Fleet can repeat them all.
                                consumed.store(result.is_err(), Ordering::Relaxed);
                                result
                            })
                        }),
                    });
                }
                (mail, refused)
            })
            .chain(outside)
            .collect();
        let own = match from {
            TurnFrom::Person | TurnFrom::HeldPerson => InputOrigin::Person,
            TurnFrom::Agent { .. } => InputOrigin::Fleet,
        };
        let mut own_origins = input.meta.origins().to_vec();
        own_origins.resize(input.content.len(), own);
        origins.extend(own_origins);
        content.extend(input.content);
        let mut prepared = TurnInput::blocks(content);
        prepared.attachments = input.attachments;
        prepared.meta = input.meta;
        prepared.meta.prepend_authorship(starts.into_iter());
        prepared.meta.set_origins(origins);
        PreparedTurn {
            refused_for_reports: refused,
            input: prepared,
            riders,
            claim: Some(Box::new(Claim {
                inner: Arc::clone(self),
                session,
                entries,
                life,
                reservation: None,
                mail,
                mail_life,
                mail_attempt: None,
                accepting: false,
                accepted: HashSet::new(),
                sender_releases: false,
                lost: false,
            })),
        }
    }

    fn report_batch(&self, entries: &[NoticeEntry], kids: u32) -> String {
        if kids == 0 && entries.iter().all(|entry| entry.told.is_some()) {
            return notice_text(entries);
        }
        let mut text = format!("{}\n{}", notice_text(entries), remaining(kids));
        let repeat = |entry: &NoticeEntry| entry.retried && entry.told.is_none();
        if entries.iter().any(repeat) {
            text.insert_str(0, "This result may have reached you before. If you have acted on it already, do not do the work again; give your last answer again.\n");
        }
        if self.delivery.get().is_some() {
            text.push('\n');
            text.push_str(REPORT_INSPECTION);
        }
        text
    }

    // ---- agent mail ------------------------------------------------------------

    #[cfg(test)]
    pub(super) fn claim_mail_worker(
        self: &Arc<Self>,
        session: SessionId,
    ) -> (Life, impl Future<Output = ()> + use<>) {
        let (mail, token) = self.claim_head(session, false).unwrap();
        let mut worker = MailWorker {
            inner: Arc::clone(self),
            session,
            token: Some(token),
            may_send: false,
            receipt_actor: None,
        };
        let inner = Arc::clone(self);
        (
            token,
            async move { inner.deliver_mail(mail, &mut worker).await },
        )
    }

    fn claim_head(self: &Arc<Self>, session: SessionId, on_idle: bool) -> Option<(Mail, Life)> {
        let mut st = self.state.lock();
        // After its last try mail rests, here as in an open wait (`waking_mail`).
        let last = st.mail_tries.get(&session) > Some(&MAX_RESUME_RETRIES);
        if self.closing() || self.queue_mail_turn(&mut st, session) || last {
            return None;
        }
        if let Some((actor, _)) = st.mail_waits.get(&session) {
            if self.sessions.mail_actor(session).as_ref() == Some(actor) {
                return None;
            }
            st.mail_waits.remove(&session);
        }
        let actor = self.sessions.idle_mail_actor(session, on_idle)?;
        let token = st.claim_mail(session, 1, on_idle, Some(actor))?;
        Some((st.mail.get(&session)?.front()?.clone(), token))
    }

    fn arm_mail_wait(self: &Arc<Self>, st: &mut State, session: SessionId, actor: ActorLife) {
        let tries = st.mail_tries.get(&session).copied().unwrap_or(0);
        if self.closing()
            || !st.mail.contains_key(&session)
            || self.sessions.mail_actor(session).as_ref() != Some(&actor)
        {
            return;
        }
        let cancel = self.deps.shutdown.child_token();
        st.mail_waits
            .insert(session, (actor.clone(), cancel.clone().drop_guard()));
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            let ready = || {
                inner.sessions.restart_refusal(session).is_none()
                    && inner.sessions.mail_timer_ready(session, &actor)
            };
            let poll = async {
                if tries > 0 {
                    tokio::time::sleep(Self::retry_delay(tries)).await;
                }
                loop {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    if inner.sessions.mail_actor(session).as_ref() != Some(&actor) {
                        break;
                    }
                    if !ready() {
                        continue;
                    }
                    let read = inner.deps.store.read(move |conn| {
                        Ok(owner_snapshot(conn, session)?
                            .is_none_or(|owner| !owner.has_execution_fence()))
                    });
                    #[cfg(test)]
                    let read = async {
                        inner.gates.mail_timer_read.pause(session).await;
                        read.await
                    };
                    let clear = tokio::select! {
                        biased;
                        () = inner.sessions.mail_actor_ended(session, &actor) => break,
                        result = read => result,
                    };
                    if !matches!(clear, Ok(true)) {
                        continue;
                    }
                    let mut st = inner.state.lock();
                    if cancel.is_cancelled() {
                        return;
                    }
                    if !ready() {
                        continue;
                    }
                    st.mail_waits.remove(&session);
                    drop(st);
                    inner.spawn_mail(session, true);
                    return;
                }
                let mut st = inner.state.lock();
                if !cancel.is_cancelled()
                    && st
                        .mail_waits
                        .get(&session)
                        .is_some_and(|(life, _)| life == &actor)
                {
                    st.mail_waits.remove(&session);
                }
            };
            let _ = cancel.run_until_cancelled(poll).await;
            #[cfg(test)]
            inner.gates.mail_timer_exited.signal(session);
        });
    }

    async fn deliver_mail(self: &Arc<Self>, mail: Mail, worker: &mut MailWorker) {
        let session = worker.session;
        let Some(token) = worker.token else {
            return;
        };
        if !self.state.lock().mail_claim_is_current(session, token) {
            return;
        }
        #[cfg(test)]
        self.gates.mail_taken.pause(session).await;
        let authority = mail
            .authority
            .clone()
            .map(|authority| self.queued_guard(mail.from, session, authority));
        let inner = Arc::clone(self);
        let guard: crate::reach::SendGuard = Arc::new(move || {
            let inner = Arc::clone(&inner);
            let authority = authority.clone();
            Box::pin(async move {
                if let Some(check) = authority {
                    check().await?;
                }
                let state = inner.state.lock();
                if !state.mail_claim_is_current(session, token) {
                    return Err(ServiceError::conflict("mail claim expired").not_sent());
                }
                state.check_followup(session)
            })
        });
        worker.may_send = true;
        let sent = self
            .sessions
            .send_queued_mail(
                &notice_ctx(),
                session,
                mail_input(&mail.from, &mail.text),
                Provenance::Agent { from: mail.from },
                guard,
                MailClaimHandle {
                    inner: Arc::clone(self),
                    session,
                    token,
                },
            )
            .await;
        // `Ok` can also be a turn that ended after refusals: then the claim decides.
        let later = |e| matches!(classify(e), Delivery::Later | Delivery::Retry);
        let retry = sent.as_ref().err().is_none_or(later);
        if let Err(e) = &sent
            && e.code == ErrorCode::Unauthorized
        {
            tracing::warn!(target: "fleet::audit", sender = %mail.from, target_session = %session, error = %e, "dropped queued mail refused at delivery");
        }
        #[cfg(test)]
        self.gates
            .mail_exiting
            .pause_with(session, sent.as_ref().err().map(|error| error.code))
            .await;
        let life = sent.as_ref().ok().map(|(_, life)| life.clone());
        let sent_by = life.or_else(|| self.sessions.mail_actor(session));
        let lost = sent.is_err().then_some(false);
        if let Some(idle) = worker.finish(retry, lost, sent_by)
            && (!retry || sent.as_ref().err().is_none_or(|e| idle && e.not_sent))
        {
            self.spawn_mail(session, idle);
        }
    }
}

/// Identifies the queued prefix that belongs to a turn.
#[derive(Clone)]
pub struct MailClaimHandle {
    inner: Arc<Inner>,
    session: SessionId,
    token: Life,
}

impl std::fmt::Debug for MailClaimHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MailClaimHandle")
            .field("session", &self.session)
            .finish_non_exhaustive()
    }
}

/// Connects actor and writer evidence to the mail claim.
#[derive(Clone, Debug)]
pub struct MailAttempt {
    claim: MailClaimHandle,
    actor: crate::sessions::MailActor,
    id: uuid::Uuid,
    writer: Arc<OnceLock<uuid::Uuid>>,
}

impl MailClaimHandle {
    /// Whether this mail may not go again: the agent may have it, or the claim is over.
    pub(crate) fn is_spent(&self) -> bool {
        let state = self.inner.state.lock();
        state.claim_was_sent(self.session, self.token) != Some(false)
    }

    pub(crate) fn bind(self, actor: crate::sessions::MailActor) -> MailAttempt {
        let attempt = MailAttempt {
            claim: self,
            actor,
            id: uuid::Uuid::now_v7(),
            writer: Arc::new(OnceLock::new()),
        };
        attempt.observe(super::MailEvidence::Bind);
        attempt
    }
}

impl MailAttempt {
    pub(crate) fn transfer_worker(&mut self) -> Option<Box<dyn TurnClaim>> {
        let claim = &mut self.claim;
        let token = claim
            .inner
            .state
            .lock()
            .transfer_mail(claim.session, claim.token)?;
        claim.token = token;
        Some(Box::new(MailWorker {
            inner: Arc::clone(&claim.inner),
            session: claim.session,
            token: Some(token),
            may_send: false,
            receipt_actor: Some(self.actor.clone()),
        }))
    }

    pub(crate) fn observe(&self, evidence: super::MailEvidence) {
        let claim = &self.claim;
        let mut state = claim.inner.state.lock();
        let mut transition =
            |event| state.transition_mail(claim.session, claim.token, &self.actor, self.id, event);
        if let super::MailEvidence::WriterResult(operation, verdict) = &evidence {
            match self.writer.get() {
                Some(winner) if winner == operation => {}
                None if matches!(verdict, InputCommit::Unresolved) => {}
                _ => return,
            }
            transition(super::MailEvidence::WriterAdmitted(*operation));
        }
        transition(evidence);
    }

    pub(crate) fn writer_admitted(
        &self,
        operation: uuid::Uuid,
        fence: fleet_store::broker_delivery::cutover::InputWriterFence<'_>,
    ) -> bool {
        fence.claim() && self.writer.set(operation).is_ok()
    }
}

struct MailWorker {
    inner: Arc<Inner>,
    session: SessionId,
    token: Option<Life>,
    may_send: bool,
    receipt_actor: Option<ActorLife>,
}

impl MailWorker {
    /// `lost`: the send had no success. The claim says whether the agent may have the
    /// mail, or `true` when nobody saw the end. Such mail never stays, also with `keep`.
    fn finish(&mut self, keep: bool, lost: Option<bool>, by: Option<ActorLife>) -> Option<bool> {
        let token = self.token.take()?;
        let mut st = self.inner.state.lock();
        let may_have = st.claim_was_sent(self.session, token)? || lost == Some(true);
        let keep = keep && !may_have;
        // Mail behind a lost one waits for the next wake.
        let by = by.filter(|_| keep || lost != Some(false));
        let head = st.mail.get(&self.session)?.front()?;
        let lost = lost.filter(|_| !keep).map(|_| (head.clone(), may_have));
        let idle = st.finish_mail(self.session, token, keep)?;
        self.inner
            .tell_senders(self.session, Vec::from_iter(lost), REFUSED);
        if !keep {
            st.mail_tries.remove(&self.session);
        }
        if let Some(actor) = by {
            if keep {
                *st.mail_tries.entry(self.session).or_default() += 1;
            }
            self.inner.arm_mail_wait(&mut st, self.session, actor);
        }
        self.inner.interest_changed(&st, self.session);
        Some(idle)
    }
}

impl TurnClaim for MailWorker {
    fn commit(mut self: Box<Self>) {
        let actor = self.receipt_actor.take();
        if let Some(idle) = self.finish(false, None, actor) {
            self.inner.spawn_mail(self.session, idle);
        }
    }

    fn undo(self: Box<Self>) {
        self.provider_refused();
    }

    fn provider_refused(mut self: Box<Self>) {
        if let Some(token) = self.token.take() {
            let mut state = self.inner.state.lock();
            if state.finish_mail(self.session, token, true).is_some() {
                state.mail_refused.insert(self.session);
                self.inner.interest_changed(&state, self.session);
            }
        }
    }

    fn retire_unknown_mail(mut self: Box<Self>, wake_tail: bool) {
        let actor = self.receipt_actor.take().filter(|_| wake_tail);
        let _ = self.finish(false, Some(true), actor);
    }
}

impl Drop for MailWorker {
    fn drop(&mut self) {
        if let Some(idle) = self.finish(!self.may_send, Some(self.may_send), None) {
            if self.may_send {
                tracing::warn!(session = %self.session, "queued mail delivery is unknown");
            }
            if idle {
                self.inner.spawn_mail(self.session, true);
            }
        }
    }
}

/// The text a recipient sees for an agent message.
fn mail_text(from: &SessionId, text: &str) -> (String, usize) {
    let mut message = format!("{MAIL_MARK}{from}]\n");
    let start = message.len();
    message.push_str(text);
    (message, start)
}

pub(super) fn mail_input(from: &SessionId, text: &str) -> TurnInput {
    let (text, start) = mail_text(from, text);
    let mut input = TurnInput::text(text).from_origin(InputOrigin::Mail);
    input.meta.prepend_authorship(std::iter::once(Some(start)));
    input
}

/// Whether a delivery asked for while one was in flight runs now: not for a
/// batch that is gone, nor when a failed resume has its backoff retry queued
/// (a second attempt now would spend the same retry budget twice).
fn redo_now(asked: bool, removed: bool, retry: Option<u32>) -> bool {
    asked && !removed && retry.is_none()
}

#[cfg(test)]
#[test]
fn a_redo_waits_for_a_queued_backoff_retry() {
    assert!(redo_now(true, false, None));
    assert!(
        !redo_now(true, false, Some(1)),
        "the backoff retry covers it"
    );
    assert!(!redo_now(true, true, None));
    assert!(!redo_now(false, false, None));
}

fn classify(e: &ServiceError) -> Delivery {
    match e.code {
        ErrorCode::Conflict => Delivery::Later,
        ErrorCode::NotFound => Delivery::Undeliverable,
        // No room for a resume right now, or the daemon is busy closing it.
        ErrorCode::ResourceExhausted | ErrorCode::Timeout | ErrorCode::Unavailable => {
            Delivery::Retry
        }
        _ => Delivery::Held,
    }
}

/// Held notices and messages claimed by a turn that is starting. Dropped
/// without a verdict (the caller's future was cancelled mid-send), they are
/// handed back.
struct Claim {
    inner: Arc<Inner>,
    session: SessionId,
    entries: Vec<NoticeEntry>,
    /// The batch's life the entries were taken in (`None`: no entries).
    life: Option<Life>,
    reservation: Option<ResumeAttempt>,
    mail: Vec<(Mail, Arc<AtomicBool>)>,
    mail_life: Option<Life>,
    mail_attempt: Option<MailAttempt>,
    accepting: bool,
    /// What the store has accepted already of a claim that it refused.
    accepted: HashSet<Key>,
    sender_releases: bool,
    /// Only lines about lost messages start this turn.
    lost: bool,
}

#[derive(Clone, Copy)]
enum ClaimDisposition {
    Restore,
    ProviderRefused,
    RetireUnknownMail { wake_tail: bool },
    Consumed,
    Committed,
}

impl Claim {
    fn release(&mut self, disposition: ClaimDisposition) {
        let delivered = matches!(
            disposition,
            ClaimDisposition::Consumed | ClaimDisposition::Committed
        );
        let entries = std::mem::take(&mut self.entries);
        // The store has the input, the agent does not: the mail stays claimed
        // until the verdict of the dispatch.
        let (mail_life, riders) = if matches!(disposition, ClaimDisposition::Committed) {
            (None, Vec::new())
        } else {
            (self.mail_life.take(), std::mem::take(&mut self.mail))
        };
        let unknown = matches!(disposition, ClaimDisposition::RetireUnknownMail { .. })
            || (self.accepting && matches!(disposition, ClaimDisposition::Consumed));
        if entries.is_empty() && mail_life.is_none() {
            return;
        }
        let inner = &self.inner;
        let mail_idle = {
            let mut st = inner.state.lock();
            // In a later life (the session was stopped and reopened while
            // this turn was being started) the batch is not this claim's:
            // the reopen loaded the same reports again, unread.
            let current = self.life.is_none_or(|life| {
                st.notices
                    .get(&self.session)
                    .is_some_and(|n| n.life == life)
            });
            if !entries.is_empty() {
                if delivered {
                    st.unwatch_dropped_reports(self.session, &entries);
                }
                let mut remove = false;
                let mut stale = false;
                let mut redo = false;
                match (st.notices.get_mut(&self.session), current, delivered) {
                    (Some(n), true, true) => {
                        n.park_lines.clear();
                        if !self.sender_releases {
                            n.delivering = false;
                            redo = std::mem::take(&mut n.redo);
                        }
                        n.delivered(&entries);
                        remove = !n.delivering && n.is_idle() && !n.loading();
                    }
                    (Some(n), true, false) => {
                        n.put_back(entries.clone(), &self.accepted);
                        if !self.sender_releases {
                            n.delivering = false;
                            n.redo = false;
                            redo = true;
                            remove = n.is_idle() && !n.loading();
                        }
                    }
                    (Some(n), false, true) => n.forget(&entries),
                    (_, _, false) => stale = true,
                    (None, _, true) => {}
                }
                if remove {
                    st.notices.remove(&self.session);
                }
                if stale && inner.delivery.get().is_none() {
                    st.drop_reports(self.session, entries.iter().cloned());
                }
                if inner.delivery.get().is_some()
                    && redo
                    && !inner.closing()
                    && !st.away.contains_key(&self.session)
                    && (st.runs.contains_key(&self.session)
                        || st.notices.get(&self.session).is_some_and(Notices::has_news))
                {
                    inner.arm_notice_locked(&mut st, self.session);
                }
            }
            // True also when a panic ends the actor in the submission.
            let was_sent = mail_life.and_then(|token| st.claim_was_sent(self.session, token));
            let unknown = unknown || (!delivered && was_sent == Some(true));
            let mail_idle = mail_life.and_then(|token| st.finish_mail(self.session, token, false));
            let mut mail = Vec::new();
            for (rider, refused) in riders {
                // A refused rider is consumed even if the surrounding turn fails.
                let refused = refused.load(Ordering::Relaxed);
                if !refused && !unknown {
                    mail.push(rider);
                } else if mail_idle.is_some() {
                    inner.tell_senders(self.session, vec![(rider, !refused)], REFUSED);
                }
            }
            if let ClaimDisposition::RetireUnknownMail { wake_tail } = disposition {
                if wake_tail
                    && mail_idle.is_some()
                    && let Some(attempt) = &self.mail_attempt
                {
                    inner.arm_mail_wait(&mut st, self.session, attempt.actor.clone());
                }
            } else if !delivered && mail_idle.is_some() && !mail.is_empty() {
                st.restore_mail(self.session, mail);
                if matches!(disposition, ClaimDisposition::ProviderRefused) {
                    st.mail_refused.insert(self.session);
                }
            }
            inner.interest_changed(&st, self.session);
            if current && !self.sender_releases {
                inner.reconcile_parent_wait_locked(&mut st, self.session);
            }
            mail_idle
        };
        if mail_idle == Some(true)
            && matches!(
                disposition,
                ClaimDisposition::Restore | ClaimDisposition::Consumed
            )
        {
            inner.spawn_mail(self.session, true);
        }
        if !entries.is_empty() {
            inner.repin(self.session);
            if matches!(disposition, ClaimDisposition::Committed) {
                inner
                    .persist
                    .reports_accepted(report_ids(self.session, &entries));
            } else if delivered && inner.delivery.get().is_none() {
                inner
                    .persist
                    .mark_notified(entries.iter().map(|e| e.child).collect());
            }
        }
    }
}

impl TurnClaim for Claim {
    fn mail_claim(&self) -> Option<MailClaimHandle> {
        self.mail_life.map(|token| MailClaimHandle {
            inner: Arc::clone(&self.inner),
            session: self.session,
            token,
        })
    }

    fn set_mail_attempt(&mut self, mail: Option<MailAttempt>) {
        self.mail_attempt = mail;
    }

    fn reservation(&self) -> Option<ResumeAttempt> {
        self.reservation
    }

    fn accept_before_dispatch<'claim>(
        &'claim mut self,
        turn: TurnId,
        input: &TurnInput,
        cancel: &tokio_util::sync::CancellationToken,
        _attempt: Option<ResumeAttempt>,
        _deadline: Option<tokio::time::Instant>,
        owner: Option<(
            fleet_store::broker_delivery::InputOwner,
            fleet_store::broker_delivery::InputConditions,
        )>,
    ) -> futures::future::BoxFuture<'claim, crate::error::ServiceResult<bool>> {
        use fleet_store::broker_delivery::{Acceptance, InputTarget, cutover};

        if self.life.is_none() || self.inner.delivery.get().is_none() {
            return Box::pin(std::future::ready(Ok(false)));
        }
        let Some((owner, conditions)) = owner else {
            return Box::pin(std::future::ready(Err(ServiceError::conflict(
                "turn_owner_required",
            )
            .not_sent())));
        };
        let parent = self.session;
        let acceptance = Acceptance {
            parent,
            target: InputTarget { turn, steer: None },
            input: input.clone(),
            reports: report_ids(parent, &self.entries),
        };
        let cancel = cancel.clone();
        Box::pin(async move {
            let inner = Arc::clone(&self.inner);
            self.accepting = true;
            let operation = uuid::Uuid::now_v7();
            #[cfg(test)]
            inner.gates.report_acceptance_writing.pause(parent).await;
            let mail = self.mail_attempt.clone();
            let notice = self.sender_releases && !inner.waits_for_notices(parent);
            let lost = self.lost;
            let own = self.sender_releases;
            let line = self.entries.iter().any(|e| e.told.is_some());
            let line_life = self.life.filter(|_| own && line);
            let verdict = cutover::commit_owned_input_with_fence(
                &self.inner.deps.store,
                operation,
                acceptance,
                owner,
                conditions,
                move |fence| {
                    // The last looks: since the first ones the tab can have come to its limit,
                    // and the person can have changed it.
                    let limit = fleet_core::model::InterruptionCause::UsageLimit;
                    let free = |row: Session| row.interrupted.is_none_or(|r| r.cause != limit);
                    let may_wake = |row: Session| inner.state.lock().line_may_wake(&row);
                    !cancel.is_cancelled()
                        && !inner.closing()
                        && (!own || !inner.sessions.limited(parent))
                        && (!notice || inner.sessions.live_row(parent).is_none_or(free))
                        && (!lost || inner.sessions.live_row(parent).is_some_and(may_wake))
                        && match (&mail, line_life) {
                            (Some(mail), _) => mail.writer_admitted(operation, fence),
                            (None, Some(life)) => inner
                                .state
                                .lock()
                                .notices_in(parent, life)
                                .is_some_and(|_| fence.claim()),
                            (None, None) => fence.claim(),
                        }
                },
                self.inner.deps.shutdown.cancelled(),
            )
            .await;
            if let Some(mail) = &self.mail_attempt {
                mail.observe(super::MailEvidence::WriterResult(
                    operation,
                    verdict.clone(),
                ));
            }
            let refused = matches!(verdict, InputCommit::Rejected | InputCommit::Refused(_));
            if self.sender_releases && line && !refused {
                self.inner.state.lock().told_turns.insert(parent, turn);
            }
            match verdict {
                cutover::InputCommit::Committed => {
                    #[cfg(test)]
                    self.inner
                        .gates
                        .report_acceptance_committed
                        .pause(parent)
                        .await;
                    self.release(ClaimDisposition::Committed);
                    self.accepting = false;
                    Ok(true)
                }
                cutover::InputCommit::Rejected => {
                    self.accepting = false;
                    Err(ServiceError::conflict("report input was not accepted").not_sent())
                }
                cutover::InputCommit::Refused(reason) => {
                    if reason == NOT_UNREAD {
                        self.accepted = self.inner.accepted_of(parent, &self.entries).await;
                    }
                    let reports = report_ids(parent, &self.entries).len();
                    tracing::warn!(session = %parent, %reason, reports, accepted = self.accepted.len(), "the store refused a turn");
                    #[cfg(test)]
                    self.inner
                        .gates
                        .report_acceptance_refused
                        .pause_with(parent, reason.clone())
                        .await;
                    self.accepting = false;
                    let mut error = ServiceError::conflict(reason).not_sent();
                    if !self.accepted.is_empty() {
                        error = error.unsent(UnsentCause::ReportsLeft);
                    }
                    Err(error)
                }
                cutover::InputCommit::Unresolved => {
                    Err(ServiceError::unavailable("input_verdict_unresolved"))
                }
            }
        })
    }

    fn unheard(&self) -> Option<Box<dyn FnOnce(bool) -> bool + Send + Sync>> {
        let (inner, session) = (Arc::clone(&self.inner), self.session);
        let mut lines = self.entries.clone();
        lines.retain(|entry| entry.told.is_some());
        let report = lines.len() < self.entries.len();
        Some(Box::new(move |refused| {
            // After an end of the session, a new batch would stay for ever.
            let here = |row: &Session| row.state.is_live() && !lines.is_empty();
            let Some(row) = inner.sessions.live_row(session).filter(here) else {
                return report;
            };
            // An ACP agent can have read a line without a sign.
            let unread = refused && row.harness.kind != fleet_core::model::HarnessKind::Acp;
            for line in &mut lines {
                // One more turn at most: then it waits for a turn that starts for another reason.
                let lost = line.hold == super::state::Hold::Lost;
                if std::mem::replace(&mut line.retried, true) || !refused || lost {
                    line.hold = super::state::Hold::ForPerson;
                }
                let told = line.told.as_mut().filter(|_| !unread);
                if let Some((text, _)) = told.filter(|told| !told.0.starts_with(MAYBE_READ)) {
                    text.insert_str(0, MAYBE_READ);
                }
            }
            let now = tokio::time::Instant::now().into_std();
            let mut st = inner.state.lock();
            st.notices_of(session, now).restore(lines);
            inner.interest_changed(&st, session);
            inner.arm_notice_locked(&mut st, session);
            drop(st);
            inner.repin(session);
            report
        }))
    }

    fn riders(&self) -> Option<Box<dyn FnOnce(bool) + Send + Sync>> {
        let (inner, to) = (Arc::clone(&self.inner), self.session);
        let mut mail = self.mail.clone();
        // `release` tells the mail that the last check refused.
        mail.retain(|(_, refused)| !refused.load(Ordering::Relaxed));
        // A turn can be long: keep only what `tell_senders` shows.
        for (mail, _) in &mut mail {
            (mail.text, mail.authority) = (mail.text[..cut_end(&mail.text, 80)].to_owned(), None);
        }
        Some(Box::new(move |may_have| {
            let all = mail.into_iter().map(|(mail, _)| (mail, may_have));
            inner.tell_senders(to, all.collect(), REFUSED);
        }))
    }

    fn commit(mut self: Box<Self>) {
        self.release(ClaimDisposition::Consumed);
    }

    fn undo(mut self: Box<Self>) {
        self.release(ClaimDisposition::Restore);
    }

    fn provider_refused(mut self: Box<Self>) {
        self.release(ClaimDisposition::ProviderRefused);
    }

    fn retire_unknown_mail(mut self: Box<Self>, wake_tail: bool) {
        self.release(ClaimDisposition::RetireUnknownMail { wake_tail });
    }
}

/// Who a batch of reports comes from: its delegate, or none for a batch from
/// several delegates.
fn report_source(entries: &[NoticeEntry]) -> SentSource {
    if entries.iter().all(|e| e.told.is_some()) {
        return SentSource::of(MessageSource::Fleet);
    }
    let first = entries.first().map(|e| e.child);
    SentSource::of(MessageSource::Delegate {
        child: first.filter(|f| entries.iter().all(|e| e.child == *f)),
    })
}

fn report_ids(parent: SessionId, entries: &[NoticeEntry]) -> Vec<GenerationId> {
    entries
        .iter()
        .filter(|entry| entry.told.is_none())
        .map(|entry| GenerationId {
            parent,
            child: entry.child,
            generation: entry.generation,
        })
        .collect()
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.release(if self.accepting {
            ClaimDisposition::Consumed
        } else {
            ClaimDisposition::Restore
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::settle::DAEMON_RESTARTED;
    use crate::broker::state::{Hold, ReportTiming};

    fn entry(title: &str, status: DelegationStatus, generation: u32) -> NoticeEntry {
        NoticeEntry {
            unconfirmed_children: Vec::new(),
            child: SessionId::new(),
            generation,
            status,
            title: title.into(),
            reason: None,
            retried: false,
            timing: ReportTiming::Queued(fleet_core::Timestamp(0)),
            busy_steer_at: None,
            hold: Hold::No,
            told: None,
        }
    }

    #[test]
    fn reasons_and_runs_are_shown_and_batches_are_bounded() {
        let mut e = entry("t", DelegationStatus::Stopped, 3);
        e.reason = Some(("ancestor_stopped".into(), false));
        let text = notice_text(&[e]);
        assert!(
            text.contains("finished: stopped (ancestor_stopped), run 3;"),
            "{text}"
        );

        let many: Vec<NoticeEntry> = (0..50)
            .map(|i| entry(&format!("t{i}"), DelegationStatus::Completed, 1))
            .collect();
        let text = notice_text(&many);
        assert!(
            text.starts_with("50 delegates finished:\n- delegate t0 ("),
            "{text}"
        );
        assert_eq!(text.lines().count(), 1 + MAX_NOTICE_LINES + 1);
        assert!(text.contains("and 18 more"));
    }

    #[test]
    fn a_delegate_cut_off_by_a_restart_is_not_reported_as_finished() {
        let mut e = entry("review", DelegationStatus::Stopped, 2);
        e.reason = Some((DAEMON_RESTARTED.into(), false));
        let text = notice_text(std::slice::from_ref(&e));
        assert!(text.contains("was interrupted before it finished: the daemon restarted"));
        assert!(text.contains(", run 2;"), "{text}");
        assert!(text.contains("fleet_delegate_message"), "{text}");
        assert!(!text.contains("finished: stopped"), "{text}");

        let done = entry("other", DelegationStatus::Completed, 1);
        let text = notice_text(&[e.clone(), e.clone()]);
        assert!(
            text.starts_with("The daemon restarted; 2 delegates did not finish:"),
            "{text}"
        );
        let cut = e.clone();
        let text = notice_text(&[e, done]);
        assert!(
            text.starts_with("2 delegates reported (1 interrupted because the daemon restarted):"),
            "{text}"
        );
        let mut own = entry("", DelegationStatus::Failed, 1);
        own.told = Some(("a line of Fleet.".into(), false));
        let text = notice_text(&[cut, own]);
        assert!(text.starts_with("2 updates from Fleet:\n- "), "{text}");
        assert!(
            text.contains("was interrupted before it finished"),
            "{text}"
        );
    }

    #[test]
    fn failed_turn_with_restart_reason_does_not_wake_or_use_ended_text() {
        for word in [DAEMON_RESTARTED_ENDED, CUT[1], CUT[2], "input_unsent"] {
            let mut e = entry("job", DelegationStatus::Failed, 1);
            e.reason = Some((word.into(), false));
            assert!(!left_by_restart(&e));
            let text = notice_text(std::slice::from_ref(&e));
            let end = format!("finished: failed ({word}); call fleet_delegate_output for details");
            assert!(text.ends_with(&end), "{text}");
        }
    }

    #[test]
    fn delivery_errors_classify_by_what_a_retry_can_do() {
        assert_eq!(classify(&ServiceError::conflict("busy")), Delivery::Later);
        assert_eq!(
            classify(&ServiceError::not_found("x")),
            Delivery::Undeliverable
        );
        assert_eq!(
            classify(&ServiceError::unavailable("down")),
            Delivery::Retry
        );
        assert_eq!(
            classify(&ServiceError::exhausted("full", 1)),
            Delivery::Retry
        );
        assert_eq!(classify(&ServiceError::invalid("no")), Delivery::Held);
    }
}
