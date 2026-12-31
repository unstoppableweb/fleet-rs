//! The delegation broker and the fleet tool family (ARCHITECTURE §9).
//!
//! Agents get nine tools (`fleet_delegate`, `fleet_delegate_output`,
//! `fleet_delegates`, `fleet_delegate_message`, `fleet_delegate_stop`,
//! `fleet_send_message`, `fleet_sessions`, `fleet_get_base_branch`,
//! `fleet_set_base_branch`) injected through the harness SPI.
//! Each session gets its own [`ToolHost`](fleet_harness::ToolHost) bound to
//! its id, so who is calling comes from the transport, never from arguments.
//!
//! # Model
//!
//! A *delegation* is the record of one child session started by a parent
//! ([`fleet_core::model::Delegation`]); it is keyed by the child's session
//! id, which is allocated when the delegation is accepted (a queued
//! delegation has an id before its session exists). It moves through
//! `status` (queued → running → completed | failed | stopped) and `phase`
//! (queued, starting, running, idle). Each task given to the child is a
//! *generation*; a generation settles exactly once, recording an immutable
//! [`DelegationResult`](fleet_core::model::DelegationResult) (the child's
//! final message id and an excerpt; the answer itself stays in the child's
//! transcript and is paged out by `fleet_delegate_output`).
//!
//! A child that started delegates of its own is *logically running* until
//! they have all reported: its turn ends but its delegation stays
//! `running`/`idle`; the completion notices of its delegates wake it (a turn
//! with `Provenance::DelegateNotice`), and only when it has no active
//! delegates and nothing pending does its own generation settle and its
//! parent hear about it. Notices therefore travel one level up at a time.
//! A completed turn with live harness background work also keeps its generation
//! running/idle until a follow-up ends without work. Clearing the task set alone
//! does not settle it. After one hour the wait fails with `background_wait_timeout`.
//! The session continues.
//!
//! # Where state lives
//!
//! - **Store**: the `delegations` table (one row per child, full record as
//!   JSON, `notified` as a column) is the truth for settled work. Only the
//!   [`persist`] task writes it, in the order the state changed.
//! - **Memory** ([`state`]): admission queues and counters per root tree, the
//!   active runs, delegate counts per parent, held notices and agent mail.
//!   All of it describes live work; it is rebuilt at startup from the store
//!   (work that was running then is settled `stopped`/`daemon_restarted`,
//!   unnotified settled work is loaded as held notices).
//! - **Session events** reach the broker through
//!   [`SessionHooks`](crate::sessions::SessionHooks): a delegate turn started,
//!   a turn ended, a session ended. One task consumes them in order ([`settle`]).
//!
//! # Admission
//!
//! Per root tree at most `AgentLimits::max_tree_concurrency` delegates run at once
//! (a slot is held from admission until the delegate's turn ends); work over
//! the limit waits in the tree's FIFO queue (spawns, follow-ups on idle
//! delegates, and notice turns of delegate parents), or fails fast with
//! `if_busy: reject`. A freed slot goes to the head of the queue. Starting a
//! delegate's turn on a session that is not live (its first, or a resume of
//! a parked delegate for a follow-up or a notice) additionally needs one of
//! the daemon's `max_live_sessions`: when there is none it waits, holding its
//! slot, in the daemon's queue for live sessions (after people's own starts,
//! oldest first across every tree; `sessions::pool`) for as long as it takes,
//! and its record says so (`queued`, `waiting_on: live_sessions`). Nothing in
//! either queue fails for want of room; a stop or a tree stop cancels it, and
//! a restart settles it `daemon_restarted`. A tree may create at most
//! `AgentLimits::max_tree_delegations` delegations over its lifetime, nested
//! at most `delegation_depth_cap()` deep.
//!
//! A delegate has at most one job in line: a follow-up (or a notice turn) that
//! arrives while one is queued joins it, and a follow-up whose delegate turns
//! out to be running already is held for the end of that run. Nothing that was
//! accepted is dropped.
//!
//! # Sharing the daemon with everyone else
//!
//! A tree cannot fill the daemon with sessions that merely wait. A delegate
//! (a session with an active run) is never pinned in memory: while it waits
//! for its own delegates it is an idle session like any other, evicted or
//! idle-parked when the daemon needs room, and a completion notice for a parked
//! delegate resumes it ([`notice`]; retried with a backoff when the daemon is
//! full, and the delegation fails `resume_failed` rather than waiting forever
//! if it never can). The broker keeps a live top-level tab available while it
//! has active delegates or a completion notice still needs its own turn.
//! What a tree pins is therefore its root, plus the turns it is running
//! (at most `max_tree_concurrency`).
//!
//! What is queued is bounded daemon-wide as well: prompts and messages held in
//! admission queues, behind runs and as agent mail count against
//! `AgentLimits::max_queued_bytes` (`State::queued_bytes`).
//!
//! A tree stop reaches spawns that are still waiting for the daemon's
//! admission (`Tree::spawning`): they are cancelled, and a session manager
//! that is about to create a child under a parent that was stopped meanwhile
//! refuses. `fleet_delegate_stop` cancels such a spawn the same way (it
//! settles `stopped_by_parent`), and a stop of a parked delegate whose resume
//! waits for room abandons the wait (`Env::cancel_queued_open`).
//!
//! # Stop semantics
//!
//! Stopping, interrupting or parking a parent never touches its children.
//! `fleet_delegate_stop { scope: tree }` and `StopSession { scope: Tree }`
//! stop a whole subtree; the delegations below the named one settle
//! `stopped` with reason `ancestor_stopped`, the named one
//! `stopped_by_parent` (when a tool stopped it) or `stopped`.
//!
//! # Locking
//!
//! One mutex ([`state::State`]) guards the memory state; it is never held
//! across an `.await`. Legacy store writes are enqueued on the unbounded
//! [`persist`] channel, and actors are never called under the mutex. A slot
//! release can wait for the SQLite commit of a reserved start for that slot;
//! the writer does not take the broker mutex.
//! Actor hooks do bounded bookkeeping or enqueue events. They never await the broker.

mod args;
mod catalog;
mod continuation;
pub use continuation::WriterReopen;
mod control;
mod error;
mod host;
mod legacy_recovery;
pub(crate) use legacy_recovery::{gone_processes, look_at_process};
mod notice;
#[doc(hidden)]
pub use notice::{MailAttempt, MailClaimHandle};
pub(crate) use state::{MailEvidence, MailVerdict};
mod persist;
mod person_send;
pub(crate) use person_send::{PersonSendResponse, UNCONFIRMED, UNSENT_LIMIT};
pub(crate) use person_send::{lost_text, whole_text};
mod read;
#[cfg(test)]
mod reopen_tests;
mod routes;
mod settle;
mod spawn;
mod state;

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, OnceLock, Weak};

use fleet_core::model::{Delegation, Session};
use fleet_core::{Capabilities, SessionId, TurnId, WorktreeId};
use fleet_harness::{InjectedTools, ToolHost};
use fleet_protocol::page::{Page, PageRequest};
use fleet_store::slot_reservation::ReservationIssuer;
use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use tokio::sync::{mpsc, oneshot};
use tokio_util::task::TaskTracker;

use crate::config::AgentLimits;
use crate::error::{ServiceError, ServiceResult};
use crate::kernel::{Deps, DriverRegistry};
use crate::sessions::{
    Answer, OpenGrant, PreparedTurn, Reopen, ReopenId, SessionEnd, SessionHooks, SessionManager,
    TurnEnd, TurnFrom,
};
use crate::worktrees::WorktreeService;
use persist::Persister;
pub use routes::ToolRoutes;
pub use state::ResumeAttempt;
use state::{GrantedJob, Job, State};

pub(crate) struct FollowupDispatch {
    pub(crate) capacity: Option<Arc<state::CapacitySettings>>,
    pub(crate) retry_cancel: Option<tokio_util::sync::CancellationToken>,
    owner: Weak<Inner>,
    pub(crate) attempt: ResumeAttempt,
    pub(crate) deadline: Option<tokio::time::Instant>,
    pub(crate) followups: Arc<[uuid::Uuid]>,
}

impl FollowupDispatch {
    pub(crate) fn check(&self) -> ServiceResult<()> {
        self.check_current()?;
        self.owner
            .upgrade()
            .ok_or_else(|| ServiceError::unavailable("the delegation broker is closing"))?
            .check_resume_owner(self.attempt)
    }

    /// The part of [`Self::check`] that takes no lock, for a decision under the row lock.
    pub(crate) fn check_current(&self) -> ServiceResult<()> {
        if self
            .retry_cancel
            .as_ref()
            .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
        {
            return Err(ServiceError::conflict("the follow-up retry was cancelled").not_sent());
        }
        if self
            .deadline
            .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
        {
            return Err(ServiceError::conflict("the follow-up retry deadline expired").not_sent());
        }
        Ok(())
    }
}

/// An event the session hooks hand to the consumer task.
enum HookEvent {
    Started(SessionId),
    BackgroundReclaimed {
        child: SessionId,
        parent: SessionId,
        processes: crate::reach::Grant,
    },
    BackgroundExpired {
        child: SessionId,
        generation: u32,
        epoch: u64,
    },
    Turn(TurnEnd, Option<state::TurnStamp>),
    UnchargedReleased {
        session: SessionId,
        turn: TurnId,
        wake: bool,
    },
    End {
        event: SessionEnd,
        scope: settle::EndScope,
        shutting_down: bool,
    },
    Barrier(oneshot::Sender<()>),
    /// A follow-up observed a terminal session before it could start.
    RunEnded {
        attempt: state::ResumeAttempt,
        life: uuid::Uuid,
        reopen_revision: u64,
        outcome: settle::Outcome,
        retry: tokio::sync::oneshot::Sender<()>,
    },
}

/// Counters of one tree, for status output and tests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TreeStats {
    /// Delegates holding a slot (a turn in flight or being started).
    pub running: u32,
    /// Delegations waiting in the tree's FIFO queue.
    pub queued: u32,
    /// Delegations the tree has ever created.
    pub created: u64,
    /// Active delegations (queued, running, or waiting for their delegates).
    pub active: u32,
}

/// Shared by the facade, the hooks, the tool hosts and every broker task.
pub(crate) struct Inner {
    pub(crate) deps: Deps,
    pub(crate) sessions: Arc<SessionManager>,
    pub(crate) worktrees: Arc<WorktreeService>,
    pub(crate) drivers: DriverRegistry,
    /// What a calling session may act on (`Reach::session_authority`): the
    /// same process and tree floor a socket caller from it is held to.
    pub(crate) reach: Arc<crate::reach::Reach>,
    pub(crate) state: Mutex<State>,
    send_keys: crate::worktrees::ledger::KeyedLocks,
    /// Queued texts of the person that have no saved notice yet. `None`: in its start, or a task
    /// has the line.
    unsent: Mutex<BTreeMap<(SessionId, TurnId), Option<String>>>,
    /// Lost messages of agents while Fleet stops: the lines for each sender and code.
    left_mail: Mutex<BTreeMap<(SessionId, &'static str), Vec<String>>>,
    reservation_issuer: RwLock<Option<ReservationIssuer>>,
    pub(crate) persist: Persister,
    delivery: OnceLock<uuid::Uuid>,
    /// Tokens of the per-session HTTP MCP route.
    pub(crate) routes: Arc<ToolRoutes>,
    // Unbounded on purpose: a few small events per turn / session end of a
    // delegate (or of a session with held input), enqueued by actors that
    // must never wait for the broker; a single task drains it, and the work
    // per event is one item read and one record update.
    events: mpsc::UnboundedSender<HookEvent>,
    /// The sessions with held notices or queued agent mail: lets the hooks
    /// skip the broker for the (vast majority of) turn ends and turn starts
    /// that concern nobody.
    interest: Interest,
    /// Pause points for tests (see [`Gates`]).
    #[cfg(test)]
    pub(crate) gates: Gates,
    #[cfg(feature = "test-support")]
    reopen_load_pause: crate::sessions::TestPause,
    #[cfg(feature = "test-support")]
    notice_claim_gate: tokio::sync::RwLock<()>,
    #[cfg(feature = "test-support")]
    turn_end_check: Mutex<Option<(SessionId, oneshot::Sender<bool>)>>,
    #[cfg(test)]
    background_wait_limit: Mutex<std::time::Duration>,
}

#[cfg(test)]
tokio::task_local! {
    /// Runs in `repin`, between the read of the pin and its store.
    pub(crate) static PIN_READ: Box<dyn Fn(&Inner)>;
}

/// Where a test can stop the broker for one session, to force an
/// interleaving (see `reopen_tests`).
#[cfg(test)]
#[derive(Default)]
pub(crate) struct Gates {
    pub(crate) run_tool_dispatch: crate::test_gate::Gate,
    pub(crate) run_tool_response: crate::test_gate::Gate,
    pub(crate) run_tool_entries: std::sync::atomic::AtomicUsize,
    pub(crate) retry_checks: std::sync::atomic::AtomicUsize,
    pub(crate) queue_visits: std::sync::atomic::AtomicUsize,
    /// A reopen, right after it marked the parent and before it loads.
    pub(crate) load: crate::test_gate::Gate,
    /// The same, before it reads the row of the parent.
    pub(crate) load_row: crate::test_gate::Gate,
    /// A reopen, after reading an unread page but before applying it.
    pub(crate) load_read: crate::test_gate::Gate,
    pub(crate) seed_tail_read: crate::test_gate::Gate,
    pub(crate) seed_tail_read_error: crate::test_gate::FailOnce,
    pub(crate) late_lookup: crate::test_gate::FailOnce,
    pub(crate) late_read: crate::test_gate::Gate,
    pub(crate) late_snapshot: crate::test_gate::Gate,
    /// A notice delivery, before it asks for a slot, and again before it takes its entries.
    pub(crate) slot: crate::test_gate::Gate,
    /// A notice delivery, with its entries taken, before the turn is sent.
    pub(crate) send: crate::test_gate::Gate,
    /// The same, after its last look at the life of the batch.
    pub(crate) send_checked: crate::test_gate::Gate,
    pub(crate) accepted_read: crate::test_gate::FailOnce,
    /// A report steer has its answer; its reports are not back in the batch yet.
    pub(crate) steer_answered: crate::test_gate::Gate,
    /// Signals when the broker spawns a peer-mail worker.
    pub(crate) mail_spawned: crate::test_gate::Gate,
    pub(crate) skip_mail_end_wake: crate::test_gate::FailOnce,
    pub(crate) skip_mail_turn_end: crate::test_gate::FailOnce,
    pub(crate) mail_taken: crate::test_gate::Gate,
    pub(crate) mail_exiting: crate::test_gate::Gate<Option<fleet_protocol::error::ErrorCode>>,
    pub(crate) mail_finished: crate::test_gate::Gate,
    pub(crate) mail_timer_read: crate::test_gate::Gate,
    pub(crate) mail_timer_exited: crate::test_gate::Gate,
    pub(crate) timer_claim: crate::test_gate::Gate,
    pub(crate) timer_wait: crate::test_gate::Gate,
    pub(crate) timer_exited: crate::test_gate::Gate,
    pub(crate) notice_lookup: crate::test_gate::FailOnce,
    pub(crate) notice_read_error: crate::test_gate::FailOnce,
    pub(crate) notice_dispatch_not_found: crate::test_gate::FailOnce,
    /// An overdue listing, after reading the delegation page.
    pub(crate) overdue: crate::test_gate::Gate,
    pub(crate) overdue_lookup: crate::test_gate::FailOnce,
    /// An overdue listing, after reading the dropped-report evidence.
    pub(crate) overdue_read: crate::test_gate::Gate,
    pub(crate) background_expiring: crate::test_gate::Gate,
    pub(crate) own_turn_asks: crate::test_gate::Gate<Option<tokio::time::Instant>>,
    pub(crate) own_turn_acts: crate::test_gate::Gate,
    pub(crate) own_turn_checked: crate::test_gate::Gate,
    pub(crate) wake_probing: crate::test_gate::Gate,
    pub(crate) wake_reading: crate::test_gate::Gate,
    pub(crate) before_wake_undo: crate::test_gate::Gate,
    pub(crate) wake_undo_lost: crate::test_gate::FailOnce,
    #[cfg(feature = "test-support")]
    pub(crate) background_observed: crate::test_gate::Gate,
    #[cfg(feature = "test-support")]
    pub(crate) background_checked: crate::test_gate::Gate,
    #[cfg(feature = "test-support")]
    pub(crate) background_refused: crate::test_gate::Gate,
    #[cfg(feature = "test-support")]
    pub(crate) wake_restored: crate::test_gate::Gate,
    #[cfg(feature = "test-support")]
    pub(crate) wake_blocked: crate::test_gate::Gate,
    pub(crate) wake_waiting: crate::test_gate::Gate,
    #[cfg(feature = "test-support")]
    pub(crate) wake_undo_unknown: crate::test_gate::FailOnce,
    #[cfg(feature = "test-support")]
    pub(crate) wake_undo_reply: crate::test_gate::Gate,
    /// The event task, before it handles a turn end of the session.
    pub(crate) turn: crate::test_gate::Gate,
    /// The event task, before it handles the session's end.
    pub(crate) end: crate::test_gate::Gate,
    /// The event task, right after it handled the session's end.
    pub(crate) ended: crate::test_gate::Gate,
    pub(crate) settlement_published: crate::test_gate::Gate,
    pub(crate) settlement_report_visible: crate::test_gate::Gate<u32>,
    pub(crate) wait_write_failed: crate::test_gate::Gate<(uuid::Uuid, uuid::Uuid)>,
    pub(crate) install_released: crate::test_gate::Gate,
    pub(crate) settlement_receipt_ready: crate::test_gate::Gate,
    pub(crate) settlement_trigger: crate::test_gate::Gate<bool>,
    pub(crate) settlement_exit: crate::test_gate::Gate,
    /// A run with equal looks, before the net does anything.
    pub(crate) stuck_acting: crate::test_gate::Gate,
    /// A run with equal looks, after the store was read and before the second look.
    pub(crate) stuck_read: crate::test_gate::Gate,
    pub(crate) stuck_checked: crate::test_gate::Gate,
    /// A `fleet_delegate` call of this parent, after its awaits and before
    /// it takes the state lock to decide admission.
    pub(crate) admit: crate::test_gate::Gate,
    /// A `fleet_delegate_message` to this delegate, right after it read the
    /// delegate's session row.
    pub(crate) message: crate::test_gate::Gate,
    pub(crate) retune_checked: crate::test_gate::Gate,
    pub(crate) peer_sending: crate::test_gate::Gate,
    pub(crate) person_key_busy: crate::test_gate::Gate,
    pub(crate) person_key_read: crate::test_gate::Gate,
    pub(crate) person_wake_claimed: crate::test_gate::Gate,
    pub(crate) followup_wake_claimed: crate::test_gate::Gate,
    pub(crate) peer_conflict_read: crate::test_gate::Gate,
    /// A follow-up that observed a reopen, while it waits for that reopen.
    pub(crate) reopening: crate::test_gate::Gate,
    pub(crate) resume_sending: crate::test_gate::Gate,
    pub(crate) resume_conflict_read: crate::test_gate::Gate,
    pub(crate) resume_taken: crate::test_gate::Gate,
    pub(crate) stop_refused: crate::test_gate::Gate,
    pub(crate) resume_terminal_settlement: crate::test_gate::Gate,
    pub(crate) reopen_before_begin: crate::test_gate::Gate,
    pub(crate) resume_read_error: crate::test_gate::FailOnce,
    pub(crate) resume_read_errors: crate::test_gate::Switch,
    pub(crate) resume_finished: crate::test_gate::Gate,
    pub(crate) report_acceptance_writing: crate::test_gate::Gate,
    pub(crate) report_acceptance_refused: crate::test_gate::Gate<String>,
    pub(crate) report_acceptance_committed: crate::test_gate::Gate,
    pub(crate) launch_granted: crate::test_gate::Gate<SessionId>,
    /// `run_spawn` of a child of this parent, after its launch and before it
    /// takes the spawn off the registry (where a late stop lands).
    pub(crate) launched: crate::test_gate::Gate,
    pub(crate) delegation_answer: crate::test_gate::Gate,
}

/// The set of sessions the broker holds something for (see [`Inner`]).
/// Changed under the state lock, read lock-free of it by the hooks.
#[derive(Default)]
struct Interest(RwLock<HashSet<SessionId>>);

impl Interest {
    fn contains(&self, id: SessionId) -> bool {
        let set = self.0.read();
        !set.is_empty() && set.contains(&id)
    }

    fn set(&self, id: SessionId, on: bool) {
        let mut set = self.0.write();
        if on {
            set.insert(id);
        } else {
            set.remove(&id);
        }
    }
}

impl Inner {
    /// The limits in force now. An admission decision reads them **under
    /// the state lock**: `set_limits` writes the new values before it pumps
    /// the queues (`admit_waiting`, which takes the lock), so a decision
    /// either sees the new cap or queues before that pump, which then
    /// admits it. Read outside the lock, a cap could be stale across an
    /// await and leave work queued under the old one until the next turn
    /// end.
    pub(crate) fn limits(&self) -> AgentLimits {
        self.deps.limits.current()
    }

    fn pump(&self, state: &mut State, root: SessionId, cap: u32) -> Vec<GrantedJob> {
        self.reservation_issuer
            .read()
            .as_ref()
            .map_or_else(Vec::new, |issuer| state.pump(root, cap, issuer))
    }

    /// Admits what waits in every tree that has a free slot under the
    /// concurrency in force (after a limits change: a higher limit admits at
    /// once, a lower one admits nothing and stops nothing). One pass over
    /// the trees, on a person's change only.
    pub(crate) fn admit_waiting(self: &Arc<Self>) {
        let launched = {
            let mut st = self.state.lock();
            let cap = self.limits().tree_concurrency_cap();
            let roots: Vec<SessionId> = st
                .trees
                .iter()
                .filter(|(_, t)| t.running < cap && !t.queue.is_empty())
                .map(|(root, _)| *root)
                .collect();
            let launched = roots
                .into_iter()
                .flat_map(|root| self.pump(&mut st, root, cap))
                .collect::<Vec<_>>();
            self.publish_waits(&mut st);
            launched
        };
        self.launch(launched);
    }

    /// Republishes the records whose `waiting_on` the queue methods changed
    /// (`State::waits_changed`). Call under the same lock, after them: the
    /// persister keeps the order of record changes.
    pub(crate) fn publish_waits(&self, st: &mut State) {
        if st.waits_changed.is_empty() {
            return;
        }
        let now = fleet_core::Timestamp::now();
        for id in std::mem::take(&mut st.waits_changed) {
            if let Some(run) = st.runs.get_mut(&id) {
                run.rec.updated_at = now;
                self.persist.upsert(run.rec.clone());
            }
        }
    }

    pub(crate) fn closing(&self) -> bool {
        self.deps.shutdown.is_cancelled()
    }

    /// Re-publishes whether the broker holds notices or mail for `session`;
    /// call after changing `notices` or `mail` of that session.
    pub(crate) fn interest_changed(&self, st: &State, session: SessionId) {
        self.interest.set(
            session,
            st.notices.contains_key(&session) || st.mail.contains_key(&session),
        );
    }

    /// Tells the live session `id` whether it is waiting for delegates or
    /// notices (see [`State::pin_of`]).
    pub(crate) fn repin(&self, id: SessionId) {
        // Stored under the lock: an older pin never replaces a newer one.
        let st = self.state.lock();
        let pinned = st.pin_of(id);
        #[cfg(test)]
        let _ = PIN_READ.try_with(|then| then(self));
        self.sessions.set_active_delegates(id, pinned);
    }

    /// Spawns the tasks of jobs a pump admitted.
    pub(crate) fn launch(self: &Arc<Self>, jobs: Vec<GrantedJob>) {
        for GrantedJob {
            job,
            reservation,
            works,
        } in jobs
        {
            let inner = Arc::clone(self);
            tokio::spawn(async move {
                tracing::trace!("dispatching admitted broker job");
                match job {
                    Job::Spawn(job) => inner.run_spawn(*job, reservation).await,
                    Job::Resume(job) => {
                        #[cfg(test)]
                        let (gates, child) = (Arc::clone(&inner), job.child);
                        inner.run_resume(*job, reservation).await;
                        #[cfg(test)]
                        gates.gates.resume_finished.pause(child).await;
                    }
                    Job::Wake { parent } => inner.run_wake(parent, reservation).await,
                    Job::Person(send) => inner.run_person_send(*send, reservation).await,
                }
                drop(works);
            });
        }
    }
}

/// What the session manager calls into. Holds the broker weakly: the broker
/// owns the manager, the manager owns these hooks.
struct Hooks(Weak<Inner>);

impl SessionHooks for Hooks {
    fn told(&self, session: SessionId, text: String, lost: bool) {
        if let Some(inner) = self.0.upgrade() {
            inner.tell(session, text, true, !lost);
            // Keeps the idle session open for its turn. A lost message can wait for the person.
            if !lost {
                inner.sessions.touch(session);
                inner.repin(session);
            }
        }
    }

    fn told_of_delegate(&self, parent: SessionId, text: String) {
        if let Some(inner) = self.0.upgrade() {
            inner.told(parent, text, false);
        }
    }

    fn leave_line(&self, key: (SessionId, &'static str), line: String) {
        if let Some(inner) = self.0.upgrade() {
            inner.left_mail.lock().entry(key).or_default().push(line);
        }
    }

    fn has_recovered_charge(&self, session: SessionId) -> bool {
        self.0
            .upgrade()
            .is_some_and(|inner| inner.state.lock().recovered_charges.contains_key(&session))
    }

    fn writer_owns_input(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|inner| inner.delivery.get().is_some())
    }

    fn opened(&self, session: &Session, caps: &Capabilities) -> OpenGrant {
        match self.0.upgrade() {
            Some(inner) => inner.opened(session, caps),
            None => OpenGrant::default(),
        }
    }

    fn install_actor_life(
        &self,
        session: SessionId,
        reopen: Option<WriterReopen>,
    ) -> BoxFuture<'_, ServiceResult<Option<fleet_store::broker_delivery::InputOwner>>> {
        use fleet_store::broker_delivery::{
            InputOwner, ReopenOwner, ReopenUpdate, Write, owner_snapshot,
        };
        use fleet_store::{StoreError, WriteCmd};

        Box::pin(async move {
            let Some(inner) = self.0.upgrade() else {
                return Err(ServiceError::unavailable(
                    "the delegation broker is closing",
                ));
            };
            if inner.delivery.get().is_none() {
                return Ok(None);
            }
            if let Some(reopen) = reopen {
                return inner.install_reopened_owner(session, reopen).await;
            }
            let store = &inner.deps.store;
            let expected = store
                .read(move |conn| owner_snapshot(conn, session))
                .await?
                .ok_or_else(|| ServiceError::internal("the session has no turn owner"))?;
            let revision = expected
                .key
                .revision
                .checked_add(1)
                .ok_or_else(|| ServiceError::conflict("owner_epoch_exhausted"))?;
            let command = Write::ReopenOwner(Box::new(ReopenOwner {
                operation: uuid::Uuid::now_v7(),
                session,
                expected,
                update: ReopenUpdate::InstallFreshLife,
            }));
            match store
                .write(WriteCmd::BrokerDelivery(Box::new(command)))
                .await
            {
                Ok(_) => Ok(Some(InputOwner {
                    revision,
                    life: Some(revision),
                    ..expected.key
                })),
                Err(StoreError::Refused(reason)) => Err(ServiceError::conflict(reason)),
                Err(error) => Err(error.into()),
            }
        })
    }

    fn fresh_actor_ready(&self, session: SessionId) {
        if let Some(inner) = self
            .0
            .upgrade()
            .filter(|inner| inner.delivery.get().is_some())
        {
            inner.fresh_actor_ready(session);
        }
    }

    fn prepare_fresh_actor_scan(
        &self,
        session: SessionId,
        owner: fleet_store::broker_delivery::InputOwner,
    ) {
        if let Some(inner) = self
            .0
            .upgrade()
            .filter(|inner| inner.delivery.get().is_some())
            && let Some(life) = owner.life
        {
            inner.prepare_fresh_actor_scan(session, (owner.incarnation, life));
        }
    }

    fn sweep_fresh_actor_reports<'a>(
        &'a self,
        cursor: &'a mut Option<SessionId>,
    ) -> BoxFuture<'a, ServiceResult<()>> {
        Box::pin(async move {
            if let Some(inner) = self
                .0
                .upgrade()
                .filter(|inner| inner.delivery.get().is_some())
            {
                inner.sweep_fresh_actor_reports(cursor).await?;
            }
            Ok(())
        })
    }

    fn begin_writer_reopen(
        &self,
        session: SessionId,
    ) -> BoxFuture<'_, ServiceResult<Option<WriterReopen>>> {
        Box::pin(async move {
            let Some(inner) = self.0.upgrade() else {
                return Err(ServiceError::unavailable(
                    "the delegation broker is closing",
                ));
            };
            if inner.delivery.get().is_none() {
                return Ok(None);
            }
            #[cfg(test)]
            inner.gates.reopen_before_begin.pause(session).await;
            let expected = inner
                .deps
                .store
                .read(move |conn| fleet_store::broker_delivery::owner_snapshot(conn, session))
                .await?
                .ok_or_else(|| ServiceError::internal("the session has no turn owner"))?;
            inner
                .begin_reopened_owner(session, expected)
                .await
                .map(Some)
        })
    }

    fn turn_started(&self, session: SessionId, turn: TurnId, submitted: bool) {
        if let Some(inner) = self.0.upgrade() {
            if inner.delivery.get().is_none() {
                let _ = inner.events.send(HookEvent::Started(session));
            } else if let Some(run) = inner.state.lock().runs.get_mut(&session)
                && (!submitted
                    || run.observed_turn().is_some_and(|stamp| {
                        stamp.turn == turn && run.matches_turn_reservation(stamp)
                    }))
            {
                run.start_turn(turn);
            }
        }
    }

    fn turn_submitting(
        &self,
        session: SessionId,
        turn: TurnId,
        attempt: Option<ResumeAttempt>,
    ) -> bool {
        let Some(inner) = self.0.upgrade() else {
            return attempt.is_none();
        };
        if inner.delivery.get().is_none() {
            return true;
        }
        let mut state = inner.state.lock();
        match state.runs.get_mut(&session) {
            Some(run) => run.submit_turn(turn, attempt),
            None => attempt.is_none(),
        }
    }

    fn owned_turn_submitting(
        &self,
        session: SessionId,
        turn: TurnId,
        owner: fleet_store::broker_delivery::InputOwner,
        person: bool,
    ) {
        let Some(inner) = self.0.upgrade() else {
            return;
        };
        let mut state = inner.state.lock();
        if let Some(run) = state.runs.get_mut(&session)
            && run.matches_owner(owner)
        {
            let saved = run.wake_undo.take().and_then(|undo| undo.settlement);
            let pending =
                run.settlement_pending && (run.settlement_retry.is_some() || saved.is_some());
            if pending {
                run.retire_wait_settlement();
            }
            if person {
                run.retries = 0;
                run.capacity_progress = None;
                // An end that is on its way still tells the sender of a start that did not go.
                run.retry_sender.take_if(|_| !run.settling);
            }
            run.submit_turn(turn, None);
            if run.owned_wait.take().is_some() || pending {
                run.pending_end = None;
                state.ends.remove(&session);
            }
        }
    }

    fn uncharged_turn_committed(&self, session: SessionId, turn: TurnId) {
        if let Some(inner) = self.0.upgrade() {
            inner.state.lock().uncharged_turns.insert(session, turn);
        }
    }

    fn uncharged_turn_released(&self, session: SessionId, turn: TurnId, wake: bool) {
        if let Some(inner) = self.0.upgrade() {
            let _ = inner.events.send(HookEvent::UnchargedReleased {
                session,
                turn,
                wake,
            });
        }
    }

    fn provider_turn_ended(&self, session: SessionId, life: Option<(i64, i64)>, answer: Answer) {
        if let Some(inner) = self.0.upgrade() {
            inner.arm_notice(session);
            (inner.state.lock().mail_tries.entry(session)).and_modify(|n| *n = 0);
            if inner.state.lock().mail.contains_key(&session) {
                inner.spawn_mail(session, true);
            }
            inner.resume_held(session);
            let mut st = inner.state.lock();
            let _ = st.runs.get_mut(&session).and_then(|run| {
                // A run that is queued and had no turn does not take the answer of another one.
                run.answer = answer.filter(|_| run.turn.is_some());
                run.owed = run.answer.map(|item| (item, false));
                run.notify_wake_undo();
                let proof = run.owned_wait?;
                let open = matches!(run.timed_wait(), Some(state::WaitView::Open(_)));
                if run.retry_wait.is_some() {
                    // A retry that was cancelled in this turn could not end the run.
                    inner.reconcile_retry(session);
                }
                let wait = run.background_wait.as_mut()?;
                let same_life = life == Some((proof.key.incarnation, proof.key.life?));
                if same_life && open {
                    wait.proof = Some(proof);
                }
                Some(())
            });
            inner.ask_hour(&mut st, session);
        }
    }

    fn may_start_again(&self, session: SessionId) {
        if let Some(inner) = self.0.upgrade() {
            inner.resume_held(session);
            // A look, the last delegate or a stop of the last message can have met the close.
            inner.reconcile_parent_wait_locked(&mut inner.state.lock(), session);
            inner.after_idle(session);
            inner.stop_over(session);
        }
    }

    fn start_refused(&self, turn: TurnId) {
        if let Some(inner) = self.0.upgrade() {
            inner
                .state
                .lock()
                .person_receipts
                .retain(|_, receipt| receipt.wake.turn != turn);
        }
    }

    fn turn_refused(&self, session: SessionId, turn: TurnId) {
        if let Some(inner) = self.0.upgrade()
            && inner.delivery.get().is_some()
        {
            let mut st = inner.state.lock();
            if let Some(run) = st.runs.get_mut(&session)
                && run.submitting.is_some_and(|stamp| stamp.turn == turn)
            {
                run.submitting = None;
                inner.reconcile_parent_wait_locked(&mut st, session);
            }
        }
    }

    fn turn_ended(&self, event: TurnEnd) {
        let Some(inner) = self.0.upgrade() else {
            return;
        };
        #[cfg(test)]
        if inner.gates.skip_mail_turn_end.take(event.session) {
            return;
        }
        if event.parent.is_some() || inner.interest.contains(event.session) {
            let stamp = if inner.delivery.get().is_some() {
                #[cfg(feature = "test-support")]
                inner.check_turn_end(event.session);
                inner.turn_stamp(&event)
            } else {
                None
            };
            let _ = inner.events.send(HookEvent::Turn(event, stamp));
        }
    }

    fn capacity_turn_ended(
        &self,
        event: TurnEnd,
        harness: fleet_core::model::HarnessRef,
        (model, resolved): crate::sessions::ModelEffort,
        effort: Option<compact_str::CompactString>,
        (mode, speed): (fleet_core::model::PermissionMode, fleet_core::SessionSpeed),
        (native_sign_in, route_digest): (Option<bool>, Option<u64>),
    ) {
        if let Some(inner) = self.0.upgrade() {
            let settings = state::CapacitySettings {
                harness,
                endpoint: event.endpoint,
                native_sign_in,
                route_digest,
                model,
                resolved,
                mode,
                effort,
                speed,
            };
            let stamp = inner.stamp_retry(&event, Some(settings));
            let _ = inner.events.send(HookEvent::Turn(event, stamp));
        }
    }

    fn cancel_delegate_retry(&self, session: SessionId, turn: TurnId) {
        let Some(inner) = self.0.upgrade() else {
            return;
        };
        let mut st = inner.state.lock();
        if let Some(run) = st.runs.get_mut(&session)
            && run.observed_turn().is_some_and(|stamp| stamp.turn == turn)
            && let Some(wait) = run.cancel_retry()
        {
            let root = run.rec.root;
            st.remove_retry(root, session, wait);
            inner.reconcile_retry(session);
            inner.publish_waits(&mut st);
        }
    }

    fn session_hidden(&self, session: SessionId) {
        if let Some(inner) = self.0.upgrade() {
            let mut st = inner.state.lock();
            if st.kids_of(session) > 0 {
                inner.cancel_child_retries(&mut st, session);
            }
            inner.close_mail(&mut st, session, false);
        }
    }

    fn background_reclaimed(&self, child: SessionId, parent: SessionId, cap: crate::reach::Grant) {
        if let Some(inner) = self.0.upgrade()
            && !inner.closing()
        {
            let _ = inner.events.send(HookEvent::BackgroundReclaimed {
                child,
                parent,
                processes: cap,
            });
        }
    }

    fn session_ended(&self, event: SessionEnd) {
        if let Some(inner) = self.0.upgrade() {
            // Synchronously: the harness is gone, so its token must stop
            // working now, not whenever the consumer task gets to the event;
            // and what it can no longer take is cleared before a reopen can
            // load anything for it.
            inner.routes.revoke(event.session);
            let shutting_down = inner.closing();
            let scope = inner.left(&event, shutting_down);
            let _ = inner.events.send(HookEvent::End {
                event,
                scope,
                shutting_down,
            });
        }
    }

    fn open_failed(&self, session: SessionId) {
        if let Some(inner) = self.0.upgrade() {
            inner.routes.revoke(session);
        }
    }

    fn mail_ended(&self, session: SessionId) {
        if let Some(inner) = self.0.upgrade() {
            inner.close_mail(&mut inner.state.lock(), session, false);
        }
    }

    fn report_wait_exit(&self, session: SessionId, parked: bool) {
        if let Some(inner) = self.0.upgrade() {
            inner.routes.revoke(session);
            let mut st = inner.state.lock();
            st.senders.remove(&session);
            if parked {
                if let Some(run) = st.runs.get_mut(&session) {
                    run.report_park_pending = run.reservation.is_some();
                }
                st.park_mail(session);
                return;
            }
            st.away.insert(session, state::Away::Stopped);
            st.drop_batch(session);
            inner.close_mail(&mut st, session, true);
        }
    }

    fn report_steer_unresolved(
        &self,
        session: SessionId,
        turn: TurnId,
        reports: &[fleet_store::broker_delivery::GenerationId],
    ) {
        if let Some(inner) = self.0.upgrade() {
            let mut st = inner.state.lock();
            if let Some(run) = st.runs.get_mut(&session)
                && !run.settling
                && run.observed_turn().is_some_and(|stamp| stamp.turn == turn)
            {
                let ids = reports.iter().map(|id| (id.child, id.generation));
                run.unresolved_delivery.extend(ids);
            }
        }
    }

    fn native_wait_started(&self, session: SessionId) {
        if let Some(inner) = self.0.upgrade() {
            inner.native_wait_started(session);
        }
    }

    fn user_echoed(&self, session: SessionId, text: &str) {
        if let Some(inner) = self.0.upgrade() {
            inner.user_echoed(session, text);
        }
    }

    fn in_delegation_run(&self, session: SessionId) -> bool {
        self.0
            .upgrade()
            .is_some_and(|inner| inner.state.lock().runs.contains_key(&session))
    }

    fn holds_followup(&self, session: SessionId, life: Option<(i64, i64)>) -> bool {
        use state::WaitView::{Installing, Open};

        self.0.upgrade().is_some_and(|inner| {
            let state = inner.state.lock();
            let run = state.runs.get(&session);
            if inner.delivery.get().is_none() {
                return run.is_some_and(|run| !run.settling);
            }
            matches!(
                run.and_then(state::Run::timed_wait),
                Some(Installing(key) | Open(key))
                    if life.is_some() && life == key.life.map(|id| (key.incarnation, id))
            )
        })
    }

    fn protect_idle_wait(&self, session: SessionId, life: (i64, i64)) -> Option<bool> {
        let inner = self.0.upgrade()?;
        let state = &mut *inner.state.lock();
        let wait = state.runs.get(&session)?.installed_timed_wait()?;
        if (wait.0.key.incarnation, wait.0.key.life) != (life.0, Some(life.1)) {
            return None;
        }
        let grants = &mut state.idle_wait_grants;
        let runs = &state.runs;
        grants.retain(|child, grant| {
            runs.get(child).and_then(state::Run::installed_timed_wait) == Some(*grant)
        });
        if !grants.contains_key(&session) && grants.len() == 8 {
            return Some(false);
        }
        grants.insert(session, wait);
        Some(true)
    }

    fn actor_unregistered(&self, session: SessionId, life: (i64, i64)) {
        if let Some(inner) = self.0.upgrade() {
            inner.release_idle_grant(session, life);
            inner.reconcile_parent_wait_locked(&mut inner.state.lock(), session);
        }
    }

    fn claim_released(&self, session: SessionId) {
        if let Some(inner) = self.0.upgrade() {
            inner.reconcile_parent_wait_locked(&mut inner.state.lock(), session);
        }
    }

    fn check_begins_again(&self, session: SessionId) -> bool {
        self.0.upgrade().is_some_and(|inner| {
            let state = inner.state.lock();
            let wait = (state.runs.get(&session)).and_then(|run| run.background_wait.as_ref());
            wait.is_some_and(|wait| wait.phase == state::ExpiryPhase::CheckingAgain)
        })
    }

    fn session_resumed(&self, session: SessionId, reopen: Reopen) -> BoxFuture<'_, ()> {
        // Awaited by the call that reopened the session (never on an actor's
        // task): the notices are held before it can be given a turn.
        Box::pin(async move {
            if let Some(inner) = self.0.upgrade() {
                inner.hold_undelivered(session, reopen).await;
            }
        })
    }

    fn settle_stopped_reopen(&self, session: SessionId) -> BoxFuture<'_, ServiceResult<()>> {
        Box::pin(async move {
            if let Some(inner) = self.0.upgrade() {
                inner.settle_stopped_reopen(session).await?;
            }
            Ok(())
        })
    }

    fn reopen_stopped(&self, session: SessionId) {
        if let Some(inner) = self.0.upgrade() {
            inner.reopen_stopped(session);
        }
    }

    fn reopen_ended(&self, session: SessionId, id: ReopenId) {
        if let Some(inner) = self.0.upgrade() {
            inner.reopen_ended(session, id);
        }
    }

    fn prepare_turn(
        &self,
        session: SessionId,
        input: fleet_core::event::TurnInput,
        from: TurnFrom,
        ceiling: fleet_core::model::PermissionMode,
    ) -> PreparedTurn {
        match self.0.upgrade() {
            Some(inner) => inner.prepare_turn(session, input, from, ceiling),
            None => PreparedTurn::unchanged(input),
        }
    }

    fn tree_stopping(&self, tree: SessionId, sessions: &[SessionId], stays: Option<SessionId>) {
        if let Some(inner) = self.0.upgrade() {
            let ends = sessions.iter().map(|id| (*id, Some(*id) != stays));
            inner.tree_stopping(tree, &ends.collect());
        }
    }
}

/// The delegation broker.
#[derive(Clone)]
pub struct Broker {
    inner: Arc<Inner>,
    tasks: TaskTracker,
}

impl std::fmt::Debug for Broker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Broker").finish_non_exhaustive()
    }
}

impl Broker {
    /// Checks held mail after the worktree has begun draining. With `force`, and when the row is
    /// gone, it ends the mail and tells each sender.
    pub(crate) async fn settle_worktree_mail(
        &self,
        worktree: WorktreeId,
        force: bool,
    ) -> ServiceResult<()> {
        let ids: Vec<_> = self.inner.state.lock().mail.keys().copied().collect();
        if ids.is_empty() {
            return Ok(());
        }
        let recipients = self
            .inner
            .deps
            .store
            .read(move |conn| {
                let mut recipients = Vec::new();
                for id in ids {
                    if let Some(row) = fleet_store::sessions::get(conn, id)?
                        && row.worktree_id.or(row.checkout) == Some(worktree)
                    {
                        recipients.push((id, row.title));
                    }
                }
                Ok(recipients)
            })
            .await?;
        let mut state = self.inner.state.lock();
        for (id, title) in recipients {
            if force {
                for (mail, may_have) in state.take_mail(id) {
                    tracing::warn!(target: "fleet::audit", sender = %mail.from, target_session = %id, %worktree, "dropped queued mail: its worktree goes away");
                    self.inner
                        .tell_senders(id, vec![(mail, may_have)], "Its worktree is gone.");
                }
                self.inner.close_mail(&mut state, id, true);
            } else if state.mail.contains_key(&id) {
                return Err(ServiceError::conflict(format!(
                    "session {id} ({title}) has a message waiting. Open the session and start a turn to receive it, or let the person decide"
                )));
            }
        }
        Ok(())
    }

    /// Pauses notice loading for the next reopen of a session.
    #[cfg(feature = "test-support")]
    pub fn reopen_load_pause(&self) -> &crate::sessions::TestPause {
        &self.inner.reopen_load_pause
    }

    #[cfg(feature = "test-support")]
    pub async fn pause_notice_claim_for_test(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
        self.inner.notice_claim_gate.write().await
    }

    #[cfg(feature = "test-support")]
    pub fn has_pending_report_for_test(&self, parent: SessionId) -> bool {
        self.inner
            .state
            .lock()
            .notices
            .get(&parent)
            .is_some_and(|batch| !batch.is_empty() && !batch.delivering)
    }

    /// Creates the broker and, if delegation is enabled, registers its hooks
    /// with `sessions`. Call [`Broker::start`] once afterwards.
    #[must_use]
    pub fn new(
        deps: Deps,
        sessions: Arc<SessionManager>,
        worktrees: Arc<WorktreeService>,
        drivers: DriverRegistry,
        reach: Arc<crate::reach::Reach>,
        reservation_issuer: ReservationIssuer,
        delivery: Option<uuid::Uuid>,
    ) -> Arc<Self> {
        let (events, rx) = mpsc::unbounded_channel();
        let tasks = TaskTracker::new();
        let persist = Persister::spawn(
            &tasks,
            deps.store.clone(),
            deps.bus.clone(),
            deps.shutdown.clone(),
        );
        let enabled = deps.config.delegation;
        let inner = Arc::new(Inner {
            deps,
            sessions,
            worktrees,
            drivers,
            reach,
            state: Mutex::new(State::starting()),
            send_keys: crate::worktrees::ledger::KeyedLocks::default(),
            unsent: Mutex::default(),
            left_mail: Mutex::default(),
            reservation_issuer: RwLock::new(Some(reservation_issuer)),
            persist,
            delivery: delivery.map_or_else(OnceLock::new, OnceLock::from),
            routes: Arc::new(ToolRoutes::default()),
            events,
            interest: Interest::default(),
            #[cfg(test)]
            gates: Gates::default(),
            #[cfg(feature = "test-support")]
            reopen_load_pause: crate::sessions::TestPause::default(),
            #[cfg(feature = "test-support")]
            notice_claim_gate: tokio::sync::RwLock::default(),
            #[cfg(feature = "test-support")]
            turn_end_check: Mutex::default(),
            #[cfg(test)]
            background_wait_limit: Mutex::new(settle::BACKGROUND_WAIT_LIMIT),
        });
        if enabled {
            inner
                .sessions
                .set_hooks(Arc::new(Hooks(Arc::downgrade(&inner))));
            tasks.spawn(settle::consume(Arc::downgrade(&inner), rx));
            let shutdown = inner.deps.shutdown.clone();
            tasks.spawn(settle::watch_runs(Arc::downgrade(&inner), shutdown));
        }
        Arc::new(Self { inner, tasks })
    }

    /// Settles delegations the previous daemon left running or queued and
    /// loads the completion notices that never reached a parent. Call after
    /// the session manager recovered its sessions.
    ///
    /// # Errors
    ///
    /// The store could not be read.
    pub async fn start(&self) -> ServiceResult<()> {
        if self.inner.deps.config.delegation {
            if self.inner.delivery.get().is_some() {
                self.inner.restore_recovery_charges().await?;
                self.inner.seed_cutover_wakes().await?;
            } else {
                self.inner.recover().await?;
            }
        }
        Ok(())
    }

    pub(crate) fn release_startup_wakes(&self, gave_up: &HashSet<SessionId>) {
        let mut state = self.inner.state.lock();
        if let Some(parents) = state.startup_wakes.take() {
            if std::mem::take(&mut state.late_results) {
                tracing::info!("loaded results from before the restart that can wake an idle tab");
            }
            for e in state.notices.values_mut().flat_map(|n| &mut n.entries) {
                if e.hold == state::Hold::UntilRecovered && gave_up.contains(&e.child) {
                    e.hold = state::Hold::No;
                }
            }
            drop(state);
            for parent in parents {
                self.inner.arm_notice(parent);
                self.inner.repin(parent);
            }
        }
    }

    /// Sends a restart continuation through the parent's ordinary follow-up
    /// path, including tree admission, a generation and completion notice.
    /// Carries the caller's stop and authority checks through the broker's
    /// tree queue to the child's serialized actor admission.
    pub(crate) async fn continue_interrupted_guarded(
        &self,
        parent: SessionId,
        child: SessionId,
        at: fleet_core::Timestamp,
        guard: Option<crate::reach::SendGuard>,
        origin: crate::ctx::OpenOrigin,
    ) -> ServiceResult<()> {
        if self
            .inner
            .sessions
            .get(child)
            .await?
            .interrupted
            .as_deref()
            .is_some_and(|record| {
                record.at == at && record.cause == fleet_core::model::InterruptionCause::UsageLimit
            })
        {
            return Err(crate::error::ServiceError::conflict(
                "usage-limit retries are dispatched by scheduled sends",
            ));
        }
        let text = crate::sessions::RESTART_CONTINUATION;
        let (reply, accepted) = tokio::sync::oneshot::channel();
        self.inner
            .message(
                parent,
                args::MessageArgs {
                    delegate: child.to_string(),
                    message: text.to_owned(),
                    operation: None,
                    if_busy: None,
                    model: None,
                    reasoning_effort: None,
                },
                Some(state::RestartContinuation {
                    at,
                    origin,
                    guard,
                    reply,
                }),
            )
            .await
            .map_err(|e| crate::error::ServiceError {
                not_sent: e.unsent_cause.is_some(),
                unsent_cause: e.unsent_cause,
                ..crate::error::ServiceError::conflict(e.message)
            })?;
        accepted.await.map_err(|_| {
            crate::error::ServiceError::unavailable("restart continuation was cancelled")
        })?
    }

    /// The tool host for `session`: serves the fleet tools on its behalf.
    /// The daemon injects one into every session whose harness can serve
    /// in-band tools; this is also the entry point for transports that
    /// authenticate a session some other way (an HTTP MCP route).
    #[must_use]
    pub fn tool_host(&self, session: SessionId) -> Arc<dyn ToolHost> {
        host::make(Arc::downgrade(&self.inner), session)
    }

    /// The token table of the per-session HTTP MCP route. Serve it with
    /// `fleet_mcp::bind_session_route` and announce the address with
    /// [`ToolRoutes::set_endpoint`]; until then sessions get no HTTP route.
    #[must_use]
    pub fn routes(&self) -> Arc<ToolRoutes> {
        Arc::clone(&self.inner.routes)
    }

    /// Why `row` cannot be in Focus Mode, if it cannot: its agent would not
    /// get `fleet_send_focused_response` (`caps` are its harness's;
    /// `granted`, for a running session, whether its open got the fleet
    /// tools).
    #[must_use]
    pub fn focus_unavailable(
        &self,
        row: &Session,
        caps: &fleet_core::Capabilities,
        granted: Option<bool>,
    ) -> Option<&'static str> {
        use crate::sessions::focus;
        focus::unavailable(row, self.inner.deps.config.delegation, || {
            let in_band = caps.in_band_tools && !focus::codex_route_only(row);
            let route = caps.mcp_http && self.inner.routes.is_serving();
            granted != Some(false) && (in_band || route)
        })
    }

    /// The tools injected into a session, or `None` when delegation is off.
    #[must_use]
    pub fn injected_tools(&self, session: SessionId) -> Option<InjectedTools> {
        self.inner.deps.config.delegation.then(|| InjectedTools {
            host: self.tool_host(session),
            http: None,
        })
    }

    /// The delegations `parent` started, in creation order.
    ///
    /// # Errors
    ///
    /// The store could not be read or the cursor is malformed.
    pub async fn list(
        &self,
        parent: SessionId,
        page: PageRequest,
    ) -> ServiceResult<Page<Delegation>> {
        self.inner.list_delegations(parent, page).await
    }

    pub(crate) async fn list_rows(
        &self,
        parent: SessionId,
        page: PageRequest,
    ) -> ServiceResult<Page<fleet_protocol::DelegationRow>> {
        let page = self.list(parent, page).await?;
        let overdue = self.inner.overdue_receivers(&page.items).await;
        let silent = self.inner.silent_delegates(&page.items);
        Ok(page.map_items(|delegation| fleet_protocol::DelegationRow {
            no_sign_of_work: silent
                .contains(&delegation.child)
                .then(|| read::NO_SIGN_OF_WORK.to_owned()),
            notice_overdue: overdue
                .contains(&delegation.child)
                .then(|| read::NOTICE_OVERDUE.to_owned()),
            delegation,
        }))
    }

    pub(crate) async fn list_delivery(
        &self,
        parent: SessionId,
        page: PageRequest,
    ) -> ServiceResult<Page<fleet_core::model::DelegationDeliveryOutcome>> {
        self.inner.delivery_page(parent, &page).await
    }

    /// Every delegation waiting for admission (`waiting_on` set), ordered by
    /// child id, one page at a time (the cursor is the last child id). Read
    /// from memory, from a sorted index: O(log n + page) per page.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` for a cursor that is not a session id.
    pub fn list_queued(&self, page: &PageRequest) -> ServiceResult<Page<Delegation>> {
        let after: Option<SessionId> = page
            .after
            .as_deref()
            .map(str::parse)
            .transpose()
            .map_err(|_| crate::error::ServiceError::invalid("malformed cursor"))?;
        let limit = usize::try_from(page.effective_limit()).unwrap_or(usize::MAX);
        let from = after.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        let st = self.inner.state.lock();
        // The sorted index: O(log n + page), and only the page is cloned.
        let mut items: Vec<Delegation> = st
            .waiting
            .range((from, std::ops::Bound::Unbounded))
            .filter_map(|child| st.runs.get(child))
            .map(|r| Delegation {
                silent: r.silent(),
                ..r.rec.clone()
            })
            .take(limit.saturating_add(1))
            .collect();
        drop(st);
        let next = (items.len() > limit).then(|| items[limit - 1].child.to_string());
        items.truncate(limit);
        Ok(Page { items, next })
    }

    /// Counters of the tree rooted at `root`.
    #[must_use]
    pub fn tree_stats(&self, root: SessionId) -> TreeStats {
        let st = self.inner.state.lock();
        let active = st
            .runs
            .values()
            .filter(|r| r.rec.root == root)
            .count()
            .saturating_add(
                st.recovered_charges
                    .values()
                    .filter(|charge| charge.root == root)
                    .count(),
            )
            .try_into()
            .unwrap_or(u32::MAX);
        st.trees.get(&root).map_or(
            TreeStats {
                active,
                ..TreeStats::default()
            },
            |t| TreeStats {
                running: t.running,
                queued: t.queue.len().try_into().unwrap_or(u32::MAX),
                created: t.created,
                active,
            },
        )
    }

    /// The agent limits changed (`set_limits`): admits the work a higher
    /// tree concurrency now has room for. Lowering a limit needs nothing
    /// here: every admission reads the limit in force, and nothing that runs
    /// is stopped. (The live-session cap is the session manager's:
    /// `SessionManager::limits_changed`.)
    pub fn limits_changed(&self) {
        self.inner.admit_waiting();
    }

    /// Waits until every record change made so far is committed.
    pub async fn flush(&self) {
        self.inner.persist.flush().await;
    }

    /// Stops issuing slot grants, drains queued hooks, and commits the resulting
    /// record changes before the writer closes. Call after session shutdown.
    pub async fn shutdown(&self) {
        self.end_queued_texts();
        let until = tokio::time::Instant::now() + UNSENT_LIMIT / 2;
        self.save_unsent(true).await;
        self.inner.tell_left_mail(until).await;
        let (ack, drained) = oneshot::channel();
        if self.inner.events.send(HookEvent::Barrier(ack)).is_ok() {
            let _ = drained.await;
        }
        self.inner.persist.flush().await;
    }

    pub(crate) async fn abort_start(self: Arc<Self>) {
        self.shutdown().await;
        let tasks = self.tasks.clone();
        drop(self);
        tasks.close();
        tasks.wait().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interest_is_per_session() {
        let interest = Interest::default();
        let (a, b) = (SessionId::new(), SessionId::new());
        assert!(!interest.contains(a), "empty: no lock-free hit");
        interest.set(a, true);
        assert!(interest.contains(a));
        assert!(!interest.contains(b), "another session's mail is not mine");
        interest.set(a, false);
        interest.set(a, false);
        assert!(!interest.contains(a));
    }
}
