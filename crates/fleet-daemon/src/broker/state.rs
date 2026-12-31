//! The broker's in-memory state: per-tree admission, active runs, held
//! notices and agent mail. One mutex guards all of it; it is only ever held
//! for short synchronous sections (never across an `.await`), and every
//! container is bounded:
//!
//! - `trees`: one small entry per root session that used delegation in this
//!   process (counters plus the tree's FIFO queue, itself capped);
//! - `runs`: delegations that are queued, running, or waiting for delegates
//!   of their own, i.e. exactly the live work; settled ones are dropped
//!   (their record lives in the store);
//! - `kids`: parents with at least one active delegate;
//! - `notices`: parents with a completion notice not yet delivered;
//! - `mail`: sessions with agent messages queued behind a running turn, or
//!   held for a parked one (at most `max_queued_messages` each);
//! - `senders`: one small rate-limit bucket per session that sent an agent
//!   message recently (pruned when full again and when the session ends);
//! - `intents`: why a stop in flight was asked for (expire after
//!   [`INTENT_TTL`], so a stop that never reports cannot leak one).
//!
//! On top of the per-container bounds there is one daemon-wide budget,
//! [`State::queued_bytes`]: the prompts and messages held anywhere in these
//! queues (queued spawns and follow-ups, follow-ups held behind a run, agent
//! mail) may not exceed `AgentLimits::max_queued_bytes`. Every path that adds or
//! removes such text goes through a `State` method that keeps the counter
//! exact, so it cannot drift.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Weak;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::model::{Delegation, DelegationStatus, DelegationWait, HarnessRef, PermissionMode};
use fleet_core::{EndpointId, ProjectId, ReservationId, SessionId, Timestamp, TurnId, WorktreeId};
use fleet_harness::LaunchCancellation;
use fleet_store::broker_delivery::cutover::InputCommit;
use fleet_store::broker_delivery::{EndEvidence, GenerationId, InputOwner};
use fleet_store::slot_reservation::{ReservationIssuer, SlotReservation, SlotReservationProof};
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::reach::QueuedAuthority;

use super::error::ToolError;
use crate::config::AgentLimits;
use crate::sessions::{ActorLife, DelegateRouteChoice, ReopenId};

/// How long a recorded stop reason is kept if the stop never reports.
pub(crate) const INTENT_TTL: Duration = Duration::from_secs(120);
/// Rate-limit buckets kept before full ones are pruned.
const MAX_SENDERS: usize = 1024;

/// What the queues and the message allowance check: the agent limits in
/// force when a request is decided (taken once per request, so a change
/// applies to the next one).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Caps {
    /// Daemon-wide budget for queued text, in bytes (`max_queued_bytes`).
    pub(crate) budget: u64,
    /// Longest prompt or message, and longest a delegate's queued or held
    /// follow-up may grow to by merging (`max_prompt_bytes`).
    pub(crate) prompt: usize,
    /// Delegations one tree may keep waiting (`max_tree_queue`).
    pub(crate) queue: usize,
    /// Agent messages held per recipient (`max_queued_messages`).
    pub(crate) mail: usize,
    /// Agent messages one session may send in a burst
    /// (`send_message_burst`)...
    pub(crate) burst: u32,
    /// ...then one more per this long (`send_message_interval`).
    pub(crate) interval: Duration,
}

impl Caps {
    /// No cap: for text that was accepted already and must not be lost.
    pub(crate) const UNBOUNDED: Self = Self {
        budget: u64::MAX,
        prompt: usize::MAX,
        queue: usize::MAX,
        mail: usize::MAX,
        burst: u32::MAX,
        interval: Duration::ZERO,
    };

    /// The caps of `limits`.
    pub(crate) fn of(limits: &AgentLimits) -> Self {
        let size = |n: u32| usize::try_from(n).unwrap_or(usize::MAX);
        Self {
            budget: limits.max_queued_bytes,
            prompt: size(limits.max_prompt_bytes),
            queue: size(limits.max_tree_queue),
            mail: size(limits.max_queued_messages),
            burst: limits.send_message_burst.max(1),
            interval: limits.send_message_interval,
        }
    }

    /// The default caps with a byte budget of `budget`.
    #[cfg(test)]
    pub(crate) fn budget(budget: u64) -> Self {
        Self {
            budget,
            ..Self::of(&AgentLimits::default())
        }
    }
}

/// Where a delegate works.
#[derive(Debug, Clone)]
pub(crate) enum Place {
    /// A lease on an existing worktree (inherited or named).
    Worktree(WorktreeId),
    /// A fresh worktree in the parent's project, created at launch; carries
    /// the worktree the parent works in, recorded as the new one's origin.
    NewWorktree(Option<WorktreeId>),
    /// A recycled worktree in the parent's project, reused at launch; carries
    /// the worktree the parent works in, recorded as the new one's origin.
    ReuseWorktree(Option<WorktreeId>),
    /// The parent's working directory, not bound to a worktree (a cwd
    /// inside a fleet-owned checkout still holds that checkout), and the
    /// fleet checkout it was in when the delegation was accepted: a queued
    /// delegate must still find that one there when it starts.
    Cwd(PathBuf, Option<WorktreeId>),
}

/// Everything needed to create a delegate's session, resolved when the
/// delegation was accepted.
#[derive(Debug, Clone)]
pub(crate) struct LaunchPlan {
    pub(crate) settings_revision: u64,
    pub(crate) harness: HarnessRef,
    pub(crate) model: Option<CompactString>,
    /// Thinking effort, already checked against the harness and model.
    pub(crate) reasoning_effort: Option<CompactString>,
    pub(crate) permission_mode: PermissionMode,
    pub(crate) place: Place,
    pub(crate) project: Option<ProjectId>,
    pub(crate) endpoint: Option<EndpointId>,
    pub(crate) no_endpoint: bool,
    pub(crate) route_choice: DelegateRouteChoice,
    pub(crate) base_ref: Option<CompactString>,
    pub(crate) title: CompactString,
    pub(crate) prompt: String,
    pub(crate) file_prompt: bool,
    /// The delegate works in another existing worktree, so its autonomy was
    /// lowered to `ask` (reported to the parent).
    pub(crate) permission_lowered: bool,
}

impl LaunchPlan {
    pub(super) fn check_prompt_merge(&self) -> Result<(), ToolError> {
        if self.file_prompt {
            return Err(ToolError::conflict(
                "cannot merge a follow-up into a queued file prompt",
            ));
        }
        Ok(())
    }
}

/// How far a launched spawn got, as told to the waiting tool call.
#[derive(Debug)]
pub(crate) enum Launched {
    /// The child session is up and its first turn started.
    Started {
        model: Option<CompactString>,
        reasoning_effort: Option<CompactString>,
    },
    /// The daemon is at `max_live_sessions`: the spawn waits in its queue
    /// for a live session (this ticket; see
    /// `SessionManager::live_queue_position`).
    Queued { ticket: u64 },
}

/// What a launched spawn reports back to the waiting tool call.
pub(crate) type LaunchReply = oneshot::Sender<Result<Launched, ToolError>>;

/// Sender, text and authority transferred together between follow-up queues.
pub(crate) type Followup = (SessionId, String, Option<QueuedAuthority>);

/// A new delegate waiting for (or holding) a slot.
pub(crate) struct SpawnJob {
    pub(crate) child: SessionId,
    pub(crate) parent: SessionId,
    pub(crate) lineage: Option<fleet_store::broker_delivery::LaunchLineage>,
    /// Root of the session tree (the key of its admission queue).
    pub(crate) root: SessionId,
    pub(crate) plan: LaunchPlan,
    pub(crate) reply: Option<LaunchReply>,
    /// Cancelled when a tree stop reaches the parent while the child is
    /// being started (admission can take a long time), and at shutdown.
    pub(crate) cancel: LaunchCancellation,
    /// The parent's authority when it asked (and that of anyone whose message
    /// was merged into the prompt while it waited): the launch checks the
    /// planned mode against it again, since a spawn can wait in its tree's
    /// queue while the parent is narrowed.
    pub(crate) authority: Option<QueuedAuthority>,
}

/// A turn to start on an existing delegate session.
pub(crate) struct RestartContinuation {
    pub(crate) at: fleet_core::Timestamp,
    pub(crate) origin: crate::ctx::OpenOrigin,
    /// Rechecked by the child actor at serialized turn admission.
    pub(crate) guard: Option<crate::reach::SendGuard>,
    pub(crate) reply: tokio::sync::oneshot::Sender<crate::error::ServiceResult<()>>,
}

pub(crate) struct ResumeJob {
    pub(super) retry: Option<RetryWait>,
    pub(crate) restart: Option<RestartContinuation>,
    pub(crate) child: SessionId,
    /// Who sent it (the follow-up's author).
    pub(crate) from: SessionId,
    pub(crate) text: String,
    pub(crate) authority: Option<QueuedAuthority>,
}

pub(super) type RetrySender = (SessionId, QueuedAuthority);
type StopAnswer = Weak<Mutex<Vec<Uuid>>>;

#[derive(Clone)]
pub(crate) struct CapacitySettings {
    pub(super) harness: HarnessRef,
    pub(super) endpoint: Option<EndpointId>,
    pub(super) native_sign_in: Option<bool>,
    pub(crate) route_digest: Option<u64>,
    pub(crate) model: Option<CompactString>,
    pub(crate) resolved: Option<CompactString>,
    pub(super) mode: PermissionMode,
    pub(super) effort: Option<CompactString>,
    pub(super) speed: fleet_core::SessionSpeed,
}

impl CapacitySettings {
    pub(crate) fn matches_mode(&self, requested: PermissionMode, applied: PermissionMode) -> bool {
        requested == self.mode && applied == self.mode
    }
}

#[derive(Clone)]
pub(super) struct RetryWait {
    pub(super) capacity: Option<CapacitySettings>,
    pub(super) id: Uuid,
    pub(super) cancel: CancellationToken,
    pub(super) reopening: bool,
}

#[derive(Clone, Copy)]
pub(super) enum Continuation<'a> {
    Report,
    Person,
    Retry(&'a RetryWait),
}

/// Work waiting for a slot of its tree, in FIFO order.
pub(crate) enum Job {
    Spawn(Box<SpawnJob>),
    Resume(Box<ResumeJob>),
    Person(Box<super::person_send::PersonSend>),
    /// Deliver held completion notices to a delegate parent (its notice turn
    /// is a run, so it needs a slot too).
    Wake {
        parent: SessionId,
    },
}

pub(crate) struct GrantedJob {
    pub(crate) job: Job,
    pub(crate) reservation: SlotReservationProof,
    pub(super) works: Guard,
}

impl Job {
    /// The delegation whose run takes the slot.
    pub(crate) fn owner(&self) -> SessionId {
        match self {
            Self::Spawn(j) => j.child,
            Self::Resume(j) => j.child,
            Self::Person(j) => j.generation.child,
            Self::Wake { parent } => *parent,
        }
    }

    /// The follow-ups in the text of the job.
    pub(super) fn followups(&self) -> &[Uuid] {
        let authority = match self {
            Self::Spawn(j) => j.authority.as_ref(),
            Self::Resume(j) => j.authority.as_ref(),
            Self::Person(_) | Self::Wake { .. } => None,
        };
        authority.map_or(&[], |authority| &authority.followups)
    }

    /// The senders of a follow-up, each with its own words.
    pub(super) fn senders(&self) -> &[(SessionId, String)] {
        match self {
            // Before a retry, the agent had the text.
            Self::Resume(j) if j.retry.is_none() => {
                j.authority.as_ref().map_or(&[], |auth| &auth.senders)
            }
            _ => &[],
        }
    }

    /// Bytes of prompt or message text the job holds while it waits.
    pub(crate) fn bytes(&self) -> usize {
        match self {
            Self::Spawn(j) => j.plan.prompt.len(),
            Self::Resume(j) => j.text.len(),
            Self::Person(j) => j.bytes,
            Self::Wake { .. } => 0,
        }
    }

    fn is_retry_for(&self, child: SessionId, wait: Uuid) -> bool {
        matches!(self, Self::Resume(resume) if resume.child == child && resume.retry.as_ref().is_some_and(|retry| retry.id == wait))
    }
}

/// A spawn that left the queue and is starting its session: it can be
/// cancelled until it is done.
#[derive(Debug)]
pub(crate) struct Spawning {
    pub(crate) parent: SessionId,
    pub(crate) cancel: LaunchCancellation,
    /// Set by a `fleet_delegate_stop { scope: tree }` that cancelled it: a
    /// session that comes up anyway is stopped with its subtree. Never
    /// cleared by a later, narrower stop.
    pub(crate) tree: bool,
    /// Set by the parent's `fleet_delegate_stop` that cancelled it: the
    /// reason (`stopped_by_parent`) and whether the parent is told. Kept
    /// here, not with the expiring stop intents, for as long as the launch
    /// takes; absent, a cancel is a tree stop's (`ancestor_stopped`).
    pub(crate) stop: Option<(CompactString, bool)>,
}

impl Spawning {
    /// Why it was cancelled, and whether silently (see `stop`).
    pub(crate) fn reason(&self) -> (CompactString, bool) {
        self.stop
            .clone()
            .unwrap_or_else(|| ("ancestor_stopped".into(), true))
    }

    pub(super) fn cancel_for_stop(
        &self,
        child: SessionId,
        intents: &mut HashMap<SessionId, StopIntent>,
    ) {
        let (reason, silent) = self.reason();
        intents.insert(
            child,
            StopIntent {
                reason,
                silent,
                at: Instant::now(),
                calls: None,
            },
        );
        self.cancel.cancel();
    }
}

/// An admission queue and its counters, per root session.
#[derive(Default)]
pub(crate) struct Tree {
    /// Slots in use: delegates with a turn in flight (or about to start one).
    pub(crate) running: u32,
    pub(crate) queue: VecDeque<Job>,
    /// Delegations ever created in this tree (the lifetime-cap counter).
    pub(crate) created: u64,
    /// Spawns admitted from the queue whose session is not up yet (at most
    /// `running`). A tree stop cancels the ones under the stopped sessions.
    pub(crate) spawning: HashMap<SessionId, Spawning>,
}

pub(super) struct WakeUndo {
    pub(super) notify: tokio::sync::mpsc::Sender<()>,
    pub(super) reopened: Option<Box<InputOwner>>,
    pub(super) settlement: Option<Box<super::settle::Outcome>>,
}

/// An active delegation.
pub(crate) struct Run {
    /// The authoritative record while the delegation is active.
    pub(crate) rec: Delegation,
    /// The permission mode selected before the first session row is available.
    /// This is in-memory broker state; the persisted `Delegation` stays unchanged.
    pub(crate) planned_mode: Option<PermissionMode>,
    pub(crate) reservation: Option<SlotReservation>,
    pub(super) wake_operation: Option<Uuid>,
    pub(super) settlement_retry: Option<std::sync::Arc<tokio::sync::Notify>>,
    pub(super) wake_undo: Option<WakeUndo>,
    pub(super) report_park_pending: bool,
    /// The run is being settled by the event consumer; other paths leave it.
    pub(crate) settling: bool,
    pub(crate) settlement_pending: bool,
    pub(super) settlement_status: DelegationStatus,
    pub(super) pending_expiry: Option<crate::sessions::OwnedEnd>,
    pub(super) settlement_waiters: Vec<oneshot::Sender<bool>>,
    pub(super) resume_after_stop: bool,
    pub(crate) pending_end: Option<Uuid>,
    pub(super) turn_life: Uuid,
    pub(super) reopen_revision: u64,
    pub(super) turn: Option<TurnStamp>,
    pub(super) retries: u8,
    pub(super) capacity_progress: Option<TurnStamp>,
    pub(super) retry_sender: Option<RetrySender>,
    pub(super) mail_slot: Option<ReservationId>,
    pub(super) pending_retry: Option<(TurnStamp, Option<CapacitySettings>, Option<RetrySender>)>,
    pub(super) retry_wait: Option<RetryWait>,
    pub(super) submitting: Option<TurnStamp>,
    pub(super) wait_completion: Option<(TurnStamp, super::settle::Outcome)>,
    /// The answer of the last turn that ended, also of one that the agent started itself.
    pub(super) answer: crate::sessions::Answer,
    /// The answer of an own turn that needs a look, and whether that look is on its way.
    pub(super) owed: Option<(fleet_core::ItemId, bool)>,
    pub(super) installing: Option<crate::sessions::OwnedEnd>,
    pub(super) owned_wait: Option<crate::sessions::OwnedEnd>,
    pub(super) failed_reports: HashSet<(SessionId, u32)>,
    pub(super) unresolved_delivery: BTreeSet<(SessionId, u32)>,
    pub(super) read_reports: HashSet<Key>,
    /// A follow-up received while a turn was in flight: starts the next
    /// generation when the current one settles.
    pub(crate) queued_followup: Option<Followup>,
    /// Claims for a follow-up that the store refused since the last turn.
    pub(super) refused_claims: u32,
    /// A `Job::Wake` for this delegate is queued.
    pub(crate) wake_queued: bool,
    /// While its turn waits in the daemon's queue for a live session: the
    /// ticket (for its place in line).
    pub(crate) live_ticket: Option<u64>,
    /// One bounded wait for a harness background-task follow-up.
    pub(crate) background_wait: Option<BackgroundWait>,
    pub(crate) background_epoch: u64,
    pub(super) works: Guard,
    /// What the last looks saw while nothing worked on the run, and how many saw the same.
    pub(super) stuck: (Option<Seen>, u8),
    /// The generation and the last sign of work while Fleet knows no reason for a silence, and how
    /// many looks saw the same.
    pub(super) silence: (Option<(u32, Option<Timestamp>)>, u8),
    /// Diagnostic timing for dropped reports; the store still decides if they are unread.
    pub(crate) dropped_reports: HashMap<Key, DroppedReport>,
}

/// Each task that starts or ends a turn of a run holds one (`Inner::stuck`).
pub(super) type Guard = std::sync::Arc<()>;

/// What a look sees of a stuck run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Seen {
    pub(super) generation: u32,
    pub(super) slot: Option<ReservationId>,
    pub(super) settling: bool,
    pub(super) pending_end: bool,
    /// The last event of its live session.
    pub(super) active: Option<Timestamp>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct TurnStamp {
    pub(super) life: Uuid,
    pub(super) generation: u32,
    pub(super) turn: TurnId,
    pub(super) reservation: Option<ReservationId>,
}

/// A follow-up's exact delegation generation and live slot reservation.
#[derive(Debug, Clone, Copy)]
pub struct ResumeAttempt {
    pub(super) key: GenerationId,
    pub(super) reservation: ReservationId,
}

impl ResumeAttempt {
    pub(crate) fn matches_input_owner(
        self,
        owner: fleet_store::broker_delivery::InputOwner,
    ) -> bool {
        owner.parent == Some(self.key.parent)
            && owner.generation == Some(self.key.generation)
            && owner.reservation == Some(self.reservation)
    }

    pub(super) fn new(run: &Run, reservation: ReservationId) -> Option<Self> {
        let attempt = Self {
            key: GenerationId::from(&run.rec),
            reservation,
        };
        attempt.can_send(run).then_some(attempt)
    }

    pub(super) fn owns(self, run: &Run) -> bool {
        GenerationId::from(&run.rec) == self.key
            && run.reservation.as_ref().map(SlotReservation::id) == Some(self.reservation)
    }

    pub(super) fn can_send(self, run: &Run) -> bool {
        self.owns(run) && !run.settling
    }
}

/// Why a queued text of the person does not go.
pub(super) const RUN_OVER: &str = "the run of the delegate ended or stops";

/// Dropping a wait cancels its sleeping task; queued expiries also check the epoch.
pub(crate) struct BackgroundWait {
    pub(crate) epoch: u64,
    pub(crate) timer: tokio::task::AbortHandle,
    pub(super) phase: ExpiryPhase,
    /// The hour ran out, and the wait is still there.
    pub(super) over: bool,
    pub(super) proof: Option<crate::sessions::OwnedEnd>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ExpiryPhase {
    Armed,
    Checking,
    CheckingAgain,
    Applying,
    Deferred,
}

pub(super) enum WaitView {
    Installing(InputOwner),
    Open(InputOwner),
    Applying,
}

impl Drop for BackgroundWait {
    fn drop(&mut self) {
        self.timer.abort();
    }
}

impl Run {
    /// The children whose unconfirmed reports the run did not read.
    pub(super) fn unread_unconfirmed(&self) -> Vec<SessionId> {
        let unread = |key: &&(SessionId, u32)| !self.read_reports.contains(*key);
        let mut children: Vec<_> = (self.unresolved_delivery.iter().filter(unread))
            .map(|key| key.0)
            .collect();
        children.dedup();
        children.truncate(fleet_core::model::MAX_UNCONFIRMED_CHILDREN);
        children
    }

    /// Whether the looks saw no sign of work of this generation for hours, and no reason.
    pub(super) fn silent(&self) -> bool {
        let seen = self.silence.0.map(|(generation, _)| generation);
        self.silence.1 >= super::settle::SILENT_LOOKS && seen == Some(self.rec.generation)
    }

    pub(crate) fn new(rec: Delegation) -> Self {
        Self {
            settlement_status: rec.status,
            rec,
            planned_mode: None,
            reservation: None,
            wake_undo: None,
            wake_operation: None,
            settlement_retry: None,
            report_park_pending: false,
            settling: false,
            settlement_pending: false,
            pending_expiry: None,
            settlement_waiters: Vec::new(),
            resume_after_stop: false,
            pending_end: None,
            turn_life: Uuid::now_v7(),
            reopen_revision: 0,
            turn: None,
            retries: 0,
            capacity_progress: None,
            retry_sender: None,
            mail_slot: None,
            pending_retry: None,
            retry_wait: None,
            submitting: None,
            wait_completion: None,
            answer: None,
            owed: None,
            installing: None,
            owned_wait: None,
            failed_reports: HashSet::new(),
            unresolved_delivery: BTreeSet::new(),
            read_reports: HashSet::new(),
            queued_followup: None,
            refused_claims: 0,
            wake_queued: false,
            live_ticket: None,
            background_wait: None,
            background_epoch: 0,
            works: Guard::default(),
            stuck: (None, 0),
            silence: (None, 0),
            dropped_reports: HashMap::new(),
        }
    }

    pub(super) fn observed_turn(&self) -> Option<TurnStamp> {
        self.submitting.or(self.turn)
    }

    pub(super) fn claim_capacity_progress(
        &mut self,
        stamp: TurnStamp,
        number: u32,
    ) -> Option<SessionId> {
        self.retry_wait.as_ref()?.capacity.as_ref()?;
        if self.rec.generation != stamp.generation
            || self.observed_turn() != Some(stamp)
            || u32::from(self.retries) != number
            || self.capacity_progress == Some(stamp)
        {
            return None;
        }
        self.capacity_progress = Some(stamp);
        Some(self.rec.parent)
    }

    pub(super) fn admits(&self, source: Option<Continuation<'_>>) -> bool {
        if let Some((stamp, Some(_), _)) = &self.pending_retry
            && self.observed_turn() == Some(*stamp)
        {
            return false;
        }
        let Some(wait) = &self.retry_wait else {
            return !matches!(source, Some(Continuation::Retry(_)));
        };
        let published = self
            .owned_wait
            .is_some_and(|end| end.evidence == EndEvidence::Waiting(wait.id));
        match source {
            Some(Continuation::Retry(retry)) => {
                published && wait.id == retry.id && !retry.cancel.is_cancelled()
            }
            Some(Continuation::Person) => published,
            Some(Continuation::Report) => published && wait.capacity.is_none(),
            None => !published && wait.capacity.is_none(),
        }
    }

    pub(super) fn cancel_retry(&mut self) -> Option<Uuid> {
        if let Some((_, Some(_), sender)) = &mut self.pending_retry {
            *sender = None;
        } else {
            self.pending_retry = None;
        }
        let retry = self.retry_wait.as_ref()?;
        retry.cancel.cancel();
        Some(retry.id)
    }

    pub(super) fn matches_install(&self, end: crate::sessions::OwnedEnd) -> bool {
        self.matches_owner(end.key)
            && end.key.life == Some(end.turn.life)
            && self.observed_turn() == Some(self.stamp(end.turn.turn))
    }

    pub(super) fn expiry_active(&self) -> bool {
        self.pending_expiry.is_some() || matches!(self.timed_wait(), Some(WaitView::Applying))
    }

    pub(super) fn timed_wait(&self) -> Option<WaitView> {
        if let Some(end) = self.installing
            && self.matches_install(end)
        {
            return Some(WaitView::Installing(end.key));
        }
        let end = self.owned_wait?;
        // An end that is on its way can still be refused.
        let Some(wait) = self.background_wait.as_ref() else {
            return self.settling.then_some(WaitView::Open(end.key));
        };
        let mut proof = wait.proof?;
        if wait.phase == ExpiryPhase::Armed
            && end.key.life == Some(end.key.revision)
            && u64::try_from(end.key.revision).ok() == Some(self.reopen_revision)
        {
            proof.key.life = end.key.life;
        }
        if wait.epoch != self.background_epoch
            || proof != end
            || !matches!(end.evidence, EndEvidence::Waiting(_))
            || end.key.reservation.is_none()
            || end.key.parent != Some(self.rec.parent)
            || end.key.generation != Some(self.rec.generation)
        {
            return None;
        }
        if wait.phase == ExpiryPhase::Applying {
            return Some(WaitView::Applying);
        }
        let (stamp, _) = self.wait_completion.as_ref()?;
        (stamp.generation == self.rec.generation
            && stamp.reservation == end.key.reservation
            && stamp.turn == end.turn.turn
            && self.observed_turn() == Some(*stamp))
        .then_some(WaitView::Open(end.key))
    }

    pub(super) fn another_turn_waits(&self, turn: fleet_store::broker_delivery::TurnStamp) -> bool {
        match self.timed_wait() {
            Some(WaitView::Installing(_)) => self.installing,
            Some(WaitView::Open(_)) => self.owned_wait,
            _ => None,
        }
        .is_some_and(|end| end.turn != turn)
    }

    pub(super) fn installed_timed_wait(&self) -> Option<(crate::sessions::OwnedEnd, u64)> {
        let proof = self.owned_wait?;
        let (stamp, _) = self.wait_completion.as_ref()?;
        let wait = self.background_wait.as_ref()?;
        (!self.settling
            && !self.settlement_pending
            && wait.epoch == self.background_epoch
            && wait.proof == Some(proof)
            && matches!(
                proof.evidence,
                fleet_store::broker_delivery::EndEvidence::Waiting(_)
            )
            && proof.key.parent == Some(self.rec.parent)
            && proof.key.generation == Some(self.rec.generation)
            && proof.key.reservation == stamp.reservation
            && proof.key.life == Some(proof.turn.life)
            && proof.turn.turn == stamp.turn
            && stamp.generation == self.rec.generation
            && stamp.life == self.turn_life
            && self.observed_turn() == Some(*stamp))
        .then_some((proof, wait.epoch))
    }

    pub(super) fn retire_wait_settlement(&mut self) {
        self.settlement_retry = None;
        self.settling = false;
        self.settlement_pending = false;
        self.settlement_waiters.clear();
        self.resume_after_stop = false;
    }

    pub(super) fn notify_wake_undo(&self) {
        if let Some(retry) = &self.settlement_retry {
            retry.notify_one();
        }
        if let Some(undo) = &self.wake_undo {
            let _ = undo.notify.try_send(());
        }
    }

    pub(super) fn matches_owner(&self, owner: fleet_store::broker_delivery::InputOwner) -> bool {
        owner.generation == Some(self.rec.generation)
            && owner.parent == Some(self.rec.parent)
            && owner.reservation.is_some()
            && owner.reservation == self.reservation.as_ref().map(SlotReservation::id)
    }

    fn stamp(&self, turn: TurnId) -> TurnStamp {
        TurnStamp {
            life: self.turn_life,
            generation: self.rec.generation,
            turn,
            reservation: self.reservation.as_ref().map(SlotReservation::id),
        }
    }

    pub(super) fn matches_turn_reservation(&self, stamp: TurnStamp) -> bool {
        stamp.reservation.is_none_or(|reserved| {
            self.reservation
                .as_ref()
                .is_none_or(|slot| slot.id() == reserved)
        })
    }

    pub(super) fn submit_turn(&mut self, turn: TurnId, attempt: Option<ResumeAttempt>) -> bool {
        if attempt.is_some_and(|attempt| !attempt.can_send(self)) {
            return false;
        }
        if !self.settling
            && self
                .observed_turn()
                .is_none_or(|current| current.turn != turn)
        {
            self.report_park_pending = false;
            self.submitting = Some(self.stamp(turn));
        }
        true
    }

    pub(super) fn start_turn(&mut self, turn: TurnId) {
        if self.settling || self.turn.is_some_and(|current| current.turn == turn) {
            return;
        }
        self.report_park_pending = false;
        self.turn = Some(
            self.submitting
                .take()
                .filter(|stamp| stamp.turn == turn)
                .unwrap_or_else(|| self.stamp(turn)),
        );
        self.refused_claims = 0;
        self.wait_completion = None;
        self.installing = None;
        self.pending_retry = None;
        self.retry_wait = None;
        self.background_wait = None;
    }

    pub(super) fn reset_turns(&mut self, keep_wait: bool) {
        self.turn_life = Uuid::now_v7();
        self.pending_expiry = None;
        self.installing = None;
        // The store can still refuse the end of a wait. The run then waits again for this turn.
        self.turn.take_if(|_| self.settlement_retry.is_none());
        self.submitting = None;
        self.pending_retry = None;
        if keep_wait {
            if let Some((stamp, _)) = &self.wait_completion {
                self.turn = Some(*stamp);
            }
        } else {
            self.report_park_pending = false;
            self.wait_completion = None;
            self.owned_wait = None;
            self.retry_sender = None;
        }
    }

    /// The one way to a slot. The task that uses it holds the guard until it is done.
    pub(super) fn reserve_slot(&mut self, issuer: &ReservationIssuer) -> (&SlotReservation, Guard) {
        debug_assert!(self.reservation.is_none());
        let slot = self.reservation.insert(issuer.grant(&self.rec));
        (slot, self.works.clone())
    }

    /// Adds `text` to the follow-up held for the end of the current run.
    /// Returns how many bytes the hold grew by.
    fn hold(&mut self, from: SessionId, text: &str, authority: Option<QueuedAuthority>) -> usize {
        if let Some(retry) = &self.retry_wait {
            retry.cancel.cancel();
        }
        if let Some((_, held, recorded)) = &mut self.queued_followup {
            merge_authority(recorded, authority);
            held.push_str("\n\n");
            held.push_str(text);
            text.len() + 2
        } else {
            self.queued_followup = Some((from, text.to_owned(), authority));
            text.len()
        }
    }

    /// The same for a text that was on its way already: it goes before what came later.
    fn hold_first(&mut self, from: SessionId, text: &str, auth: Option<QueuedAuthority>) -> usize {
        let later = self.queued_followup.take();
        let grew = self.hold(from, text, auth);
        later.map_or(grew, |(from, text, auth)| {
            self.hold(from, &text, auth);
            grew + 2
        })
    }
}

fn merge_authority(recorded: &mut Option<QueuedAuthority>, incoming: Option<QueuedAuthority>) {
    if let Some(incoming) = incoming {
        match recorded {
            Some(recorded) => recorded.merge(incoming),
            None => *recorded = Some(incoming),
        }
    }
}

/// One finished delegate a parent has not yet been told about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NoticeEntry {
    pub(super) unconfirmed_children: Vec<SessionId>,
    pub(super) retried: bool,
    pub(crate) child: SessionId,
    pub(crate) generation: u32,
    pub(crate) status: DelegationStatus,
    pub(crate) title: CompactString,
    pub(crate) reason: Option<(CompactString, bool)>,
    pub(crate) timing: ReportTiming,
    pub(crate) busy_steer_at: Option<Instant>,
    /// Whether it may be a notice turn of its own (see [`Hold`]).
    pub(crate) hold: Hold,
    /// A line of Fleet's own, not a report: the store does not have it. True: it is about a lost
    /// message.
    pub(super) told: Option<(String, bool)>,
}

/// Read-only timing for a report, independent of delivery ownership.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReportTiming {
    Queued(Timestamp),
    Claimed {
        first: Timestamp,
        quiet_at: Timestamp,
    },
    Recovered(Timestamp),
}

pub(crate) struct DroppedReport {
    pub(crate) revision: u64,
    pub(crate) timing: Option<ReportTiming>,
}

impl ReportTiming {
    pub(crate) fn is_overdue(self, now: Timestamp, cap: Duration, grace: Duration) -> bool {
        let deadline = match self {
            Self::Queued(_) => return false,
            Self::Claimed { first, quiet_at } => quiet_at.min(after(first, cap)),
            Self::Recovered(finished) => after(finished, cap),
        };
        now.since(deadline) >= grace
    }
}

fn after(at: Timestamp, delay: Duration) -> Timestamp {
    let millis = i64::try_from(delay.as_millis()).unwrap_or(i64::MAX);
    Timestamp(at.as_millis().saturating_add(millis))
}

impl NoticeEntry {
    pub(super) fn key(&self) -> (SessionId, u32) {
        (self.child, self.generation)
    }

    pub(super) fn busy_deadline(at: Instant, quiet: Duration, cap: Duration) -> Option<Instant> {
        at.checked_add(quiet.min(cap))?
            .checked_add(Duration::from_secs(30))
    }
}

/// Whether a queued report may be delivered as a notice turn of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Hold {
    /// News: the batching timer delivers it (with whatever else is queued).
    No,
    /// Missed while the parent was away (stopped, parked, or across a
    /// restart): it waits for the person's next turn, or rides along with
    /// news.
    ForPerson,
    /// A line about a lost message: news if the tab may take it (see [`State::line_may_wake`]).
    Lost,
    /// A restart cut it: news if recovery gave up on it, else as [`Hold::ForPerson`].
    UntilRecovered,
    /// Settled while the parent was being reopened, or a wait that a daemon
    /// restart ended: news once the reopen is over, unless the turn the reopen
    /// carries took it.
    UntilOpen,
}

/// One life of a parent's batch: a stop ends it (the batch goes) and a
/// reopen starts a new one. Work that took entries in an earlier life drops
/// them instead of handing them back (their records are still unread in the
/// store, and the reopen loaded them), and never touches the new batch's
/// flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Life(u64);

/// A report's identity: the child and the run it reports on.
pub(super) type Key = (SessionId, u32);

/// A batch steered into a running turn, not yet echoed.
#[derive(Debug)]
struct Steered {
    id: u64,
    turn: TurnId,
    /// The message sent: its echo is matched against it.
    text: String,
    entries: Vec<NoticeEntry>,
}

/// Completion notices waiting for one parent.
///
/// Every operation is linear in the batch and its argument at most (the
/// keys are indexed): a reopen may load every unread report of a parent,
/// and all of this runs under the broker's lock.
#[derive(Debug)]
pub(crate) struct Notices {
    pub(super) entries: Vec<NoticeEntry>,
    /// The keys of `entries`.
    keys: HashSet<Key>,
    /// Owed report times, including reports taken out of `entries` for a send.
    reports: HashMap<Key, ReportTiming>,
    outputs_read: HashSet<Key>,
    /// The receiving run that owns the live diagnostic watches.
    report_generation: Option<u32>,
    /// While a reopen loads this batch page by page: the reports delivered
    /// meanwhile (to a waiting delegate), which a later page must not bring
    /// back, since their delivered mark may not be written yet.
    loaded_away: Option<HashSet<Key>>,
    /// See [`Life`].
    pub(crate) life: Life,
    pub(super) read_revision: u64,
    pub(crate) first: Instant,
    pub(crate) last: Instant,
    /// A batching timer task is running.
    pub(crate) timer: Option<CancellationToken>,
    pub(super) waiting_for_busy_steer: bool,
    /// Entries were taken for a delivery that is in flight.
    pub(crate) delivering: bool,
    pub(super) park_lines: Vec<NoticeEntry>,
    /// A delivery was asked for while `delivering` was set: the one in
    /// flight tries again once it is over (it may have been refused because
    /// of the very turn end that asked).
    pub(crate) redo: bool,
    /// Batches steered into the running turn, oldest first, by steer number:
    /// delivered once the session echoes them, handed back at its turn end
    /// if it never does.
    steered: VecDeque<Steered>,
    /// The number of the latest steer.
    steers: u64,
    /// Consecutive failed attempts to resume a parked delegate for these
    /// notices (reset when a delivery succeeds).
    pub(crate) retries: u32,
    pub(super) retry_at: Option<Instant>,
}

impl Notices {
    pub(crate) fn new(now: Instant, life: Life) -> Self {
        Self {
            entries: Vec::new(),
            keys: HashSet::new(),
            reports: HashMap::new(),
            outputs_read: HashSet::new(),
            report_generation: None,
            loaded_away: None,
            life,
            read_revision: 0,
            first: now,
            last: now,
            timer: None,
            waiting_for_busy_steer: false,
            delivering: false,
            park_lines: Vec::new(),
            redo: false,
            steered: VecDeque::new(),
            steers: 0,
            retries: 0,
            retry_at: None,
        }
    }

    /// Whether nothing is queued or steered and unconfirmed.
    pub(crate) fn is_idle(&self) -> bool {
        self.entries.is_empty() && self.steered.is_empty()
    }

    pub(super) fn output_read(&mut self, key: Key) {
        if self.reports.contains_key(&key) {
            self.outputs_read.insert(key);
        }
    }

    /// The reports of `entries` whose output the parent has read.
    pub(super) fn read_of(&self, entries: &[NoticeEntry]) -> Vec<Key> {
        let keys = entries.iter().map(NoticeEntry::key);
        keys.filter(|key| self.outputs_read.contains(key)).collect()
    }

    pub(super) fn retry_unconfirmed(&mut self, mut entries: Vec<NoticeEntry>) {
        entries.retain_mut(|entry| {
            if self.outputs_read.remove(&entry.key()) {
                self.delivered(std::slice::from_ref(entry));
                return false;
            }
            entry.retried = true;
            entry.busy_steer_at = None;
            true
        });
        self.restore(entries);
        self.redo = true;
    }

    /// Records `entries` as steered into `turn` as `text`: the steer's
    /// number.
    pub(crate) fn steer_out(
        &mut self,
        turn: TurnId,
        text: String,
        entries: Vec<NoticeEntry>,
    ) -> u64 {
        self.steers += 1;
        self.steered.push_back(Steered {
            id: self.steers,
            turn,
            text,
            entries,
        });
        self.steers
    }

    /// Steer `id` was refused: its entries go back in front (unless a turn
    /// end handed them back already).
    pub(crate) fn steer_refused(&mut self, id: u64) {
        if let Some(i) = self.steered.iter().position(|s| s.id == id)
            && let Some(s) = self.steered.remove(i)
        {
            self.restore(s.entries);
        }
    }

    /// The session echoed `text`: the entries of the steer that sent it.
    pub(crate) fn steer_echoed(&mut self, text: &str) -> Option<Vec<NoticeEntry>> {
        let i = self
            .steered
            .iter()
            .position(|s| s.text.trim() == text.trim())?;
        self.steered.remove(i).map(|s| s.entries)
    }

    /// `turn` ended (`None`: the session's turns are over): whatever was
    /// steered into it and never echoed goes back in front. Steers into a
    /// later turn are that turn's.
    pub(crate) fn unsteer(&mut self, turn: Option<TurnId>) {
        let mut back = Vec::new();
        self.steered.retain_mut(|s| {
            if turn.is_some_and(|t| t != s.turn) {
                return true;
            }
            back.append(&mut s.entries);
            false
        });
        if !back.is_empty() {
            self.restore(back);
        }
    }

    /// The queued reports, oldest first.
    #[cfg(test)]
    pub(crate) fn entries(&self) -> &[NoticeEntry] {
        &self.entries
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether an open run must hear something of this. A turn for a line about a lost message would
    /// take the place of the answer of the run.
    pub(super) fn holds_run(&self) -> bool {
        let lost = |e: &NoticeEntry| matches!(e.told, Some((_, true)));
        !self.steered.is_empty() || !self.entries.iter().all(lost)
    }

    pub(super) fn has_reports(&self) -> bool {
        self.entries.iter().any(|e| e.told.is_none())
    }

    /// Takes every queued report (for a delivery or a turn).
    pub(crate) fn take(&mut self) -> Vec<NoticeEntry> {
        self.keys.clear();
        std::mem::take(&mut self.entries)
    }

    /// Takes the reports, and lines of Fleet's own after them, up to `max` entries: first the
    /// answers that a run must hear, also after a reopen held them all, then those that start this
    /// turn. So what it takes has such an answer or a report if the batch has one.
    pub(crate) fn take_for_delivery(&mut self, quiet: Duration, max: usize) -> Vec<NoticeEntry> {
        let claimed = self.queued_report_timing(quiet);
        let mut entries = self.take();
        for entry in &mut entries {
            if let Some(timing) = self.reports.get_mut(&entry.key()) {
                if let (ReportTiming::Queued(_), Some(claimed)) = (*timing, claimed) {
                    *timing = claimed;
                }
                entry.timing = *timing;
            }
        }
        entries.sort_by_key(|e| e.told.as_ref().map(|(_, lost)| (*lost, e.hold != Hold::No)));
        let reports = entries.partition_point(|entry| entry.told.is_none());
        self.restore(entries.split_off(reports.max(max).min(entries.len())));
        entries
    }

    fn queued_report_timing(&self, quiet: Duration) -> Option<ReportTiming> {
        let mut times = self.reports.values().filter_map(|timing| match timing {
            ReportTiming::Queued(at) => Some(*at),
            _ => None,
        });
        let first = times.next()?;
        let (first, last) = times.fold((first, first), |(first, last), at| {
            (first.min(at), last.max(at))
        });
        Some(ReportTiming::Claimed {
            first,
            quiet_at: after(last, quiet),
        })
    }

    pub(crate) fn has_overdue(
        &self,
        receiving_generation: u32,
        now: Timestamp,
        quiet: Duration,
        cap: Duration,
        grace: Duration,
    ) -> bool {
        if self.report_generation != Some(receiving_generation) {
            return false;
        }
        self.reports
            .values()
            .any(|timing| timing.is_overdue(now, cap, grace))
            || self
                .queued_report_timing(quiet)
                .is_some_and(|timing| timing.is_overdue(now, cap, grace))
    }

    pub(crate) fn discard_in_flight_watches(&mut self) {
        self.reports.retain(|key, _| self.keys.contains(key));
    }

    /// A new run adopts queued reports, not sends still claimed by the old run.
    fn bind_report_generation(&mut self, generation: Option<u32>) {
        if self.report_generation != generation {
            self.discard_in_flight_watches();
            self.report_generation = generation;
        }
    }

    /// Queues `entry`; a report already queued only counts as the latest
    /// activity (it is not listed twice).
    pub(crate) fn add(&mut self, entry: NoticeEntry, now: Instant) {
        if self.keys.contains(&entry.key()) {
            self.last = now;
        } else {
            self.add_unique(entry, now);
        }
    }

    pub(super) fn add_late(&mut self, entry: NoticeEntry, now: Instant) {
        let key = entry.key();
        if !self.reports.contains_key(&key)
            && self
                .loaded_away
                .as_ref()
                .is_none_or(|seen| !seen.contains(&key))
        {
            self.add_unique(entry, now);
        } else if matches!(entry.reason, Some((_, true)))
            && let Some(queued) = self.entries.iter_mut().find(|item| item.key() == key)
            && let Some((_, released)) = &mut queued.reason
        {
            *released = true;
        }
    }

    /// [`Notices::add`] for an entry known not to be in the batch yet.
    pub(crate) fn add_unique(&mut self, entry: NoticeEntry, now: Instant) {
        if self.entries.is_empty() {
            self.first = now;
        }
        self.last = now;
        self.keys.insert(entry.key());
        self.reports.entry(entry.key()).or_insert(entry.timing);
        self.entries.push(entry);
    }

    /// Where each queued key is.
    fn positions(&self) -> HashMap<Key, usize> {
        self.entries
            .iter()
            .enumerate()
            .map(|(i, e)| (e.key(), i))
            .collect()
    }

    /// A reopen starts loading this batch (see `loaded_away`).
    pub(crate) fn begin_load(&mut self) {
        self.loaded_away = Some(HashSet::new());
    }

    /// The load is over (or was abandoned).
    pub(crate) fn end_load(&mut self) {
        self.loaded_away = None;
    }

    /// Whether a reopen is loading this batch.
    pub(crate) fn loading(&self) -> bool {
        self.loaded_away.is_some()
    }

    /// `delivered` reached the parent: a page loaded later must not bring
    /// them back.
    pub(crate) fn delivered(&mut self, delivered: &[NoticeEntry]) {
        self.read_revision += 1;
        self.unwatch(delivered);
        // A read during the send can have queued them again.
        let gone: HashSet<Key> = delivered.iter().map(NoticeEntry::key).collect();
        self.entries.retain(|e| !gone.contains(&e.key()));
        self.keys.retain(|k| !gone.contains(k));
        if let Some(seen) = &mut self.loaded_away {
            seen.extend(delivered.iter().map(NoticeEntry::key));
        }
    }

    /// Holds `loaded` (distinct records read for a reopen) for the parent's
    /// next turn from a person. A report already queued is the same report:
    /// it is not listed twice, and news among them is held too (one that
    /// settled during this reopen keeps [`Hold::UntilOpen`]). One delivered
    /// since the load began is skipped.
    pub(crate) fn hold_loaded(
        &mut self,
        loaded: impl IntoIterator<Item = NoticeEntry>,
        now: Instant,
    ) {
        let queued = self.positions();
        for entry in loaded {
            if self
                .loaded_away
                .as_ref()
                .is_some_and(|seen| seen.contains(&entry.key()))
            {
                continue;
            }
            match queued.get(&entry.key()) {
                Some(&i) => {
                    let e = &mut self.entries[i];
                    if e.hold == Hold::No {
                        e.hold = Hold::ForPerson;
                    }
                }
                None => self.add_unique(
                    NoticeEntry {
                        hold: Hold::ForPerson,
                        ..entry
                    },
                    now,
                ),
            }
        }
    }

    /// Whether any entry may be delivered as a notice turn of its own (it
    /// carries the held ones with it).
    pub(crate) fn has_news(&self) -> bool {
        self.wakes(true)
    }

    /// [`Notices::has_news`], and whether [`Hold::Lost`] counts.
    pub(super) fn wakes(&self, lost: bool) -> bool {
        let news = |e: &NoticeEntry| e.hold == Hold::No || (lost && e.hold == Hold::Lost);
        self.entries.iter().any(news)
    }

    /// Holds every queued news entry for the parent's next turn from a
    /// person (it is being reopened without a turn of its own).
    pub(crate) fn hold_all(&mut self) {
        for e in &mut self.entries {
            if matches!(e.hold, Hold::No | Hold::Lost) {
                e.hold = Hold::ForPerson;
            }
        }
    }

    /// The reopen is over: what settled during it is news now. Whether
    /// anything changed.
    pub(crate) fn opened(&mut self, busy_steer_at: Option<Instant>) -> bool {
        let mut any = false;
        for e in &mut self.entries {
            if e.hold == Hold::UntilOpen {
                e.hold = Hold::No;
                e.busy_steer_at = busy_steer_at;
                any = true;
            }
        }
        any
    }

    /// Puts entries back in front after a delivery that did not happen. A
    /// report that is queued again meanwhile is kept once, held if either
    /// copy is.
    pub(crate) fn restore(&mut self, entries: Vec<NoticeEntry>) {
        let queued = self.positions();
        let mut back = Vec::with_capacity(entries.len() + self.entries.len());
        for e in entries {
            self.reports.entry(e.key()).or_insert(e.timing);
            if let Some(&i) = queued.get(&e.key()) {
                let q = &mut self.entries[i];
                q.retried |= e.retried;
                if matches!(e.reason, Some((_, true))) {
                    q.reason = e.reason;
                }
                if q.hold == Hold::No {
                    q.hold = e.hold;
                }
            } else {
                self.keys.insert(e.key());
                back.push(e);
            }
        }
        back.append(&mut self.entries);
        self.entries = back;
    }

    /// [`Notices::restore`], but what the store has `accepted` leaves the queue for good.
    pub(super) fn put_back(&mut self, mut entries: Vec<NoticeEntry>, accepted: &HashSet<Key>) {
        let gone: Vec<_> = (entries.extract_if(.., |e| accepted.contains(&e.key()))).collect();
        if !gone.is_empty() {
            self.delivered(&gone);
        }
        self.restore(entries);
    }

    /// Drops the entries for `delivered` (a delivery from an earlier life
    /// went out after all: the reopen loaded the same reports again).
    pub(crate) fn forget(&mut self, delivered: &[NoticeEntry]) {
        self.delivered(delivered);
    }

    fn unwatch(&mut self, delivered: &[NoticeEntry]) {
        for entry in delivered {
            self.reports.remove(&entry.key());
            self.outputs_read.remove(&entry.key());
        }
    }

    /// When the batch may be delivered: `quiet` after the latest notice, but
    /// never later than `cap` after the first.
    pub(crate) fn deadline(&self, quiet: Duration, cap: Duration) -> Instant {
        // Saturating: a window too long for the clock means "no sooner than
        // the other one", never a panic in the timer task.
        let after = |at: Instant, wait: Duration| at.checked_add(wait);
        match (after(self.last, quiet), after(self.first, cap)) {
            (Some(a), Some(b)) => a.min(b),
            (Some(at), None) | (None, Some(at)) => at,
            (None, None) => after(self.last, Duration::from_hours(24 * 365)).unwrap_or(self.last),
        }
    }

    pub(super) fn fallback_deadline(&self) -> Option<Instant> {
        self.entries
            .iter()
            .filter(|entry| entry.hold == Hold::No)
            .filter_map(|entry| entry.busy_steer_at)
            .min()
    }
}

impl Drop for Notices {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.cancel();
        }
    }
}

/// A message from one agent to another, waiting for the recipient's turn to
/// end.
#[derive(Debug, Clone)]
pub(crate) struct Mail {
    pub(crate) from: SessionId,
    pub(crate) text: String,
    pub(crate) authority: Option<QueuedAuthority>,
}

pub(super) struct MailClaim {
    pub(super) token: Life,
    count: usize,
    idle_pending: bool,
    actor: Option<crate::sessions::MailActor>,
    attempt: Option<Uuid>,
    phase: MailPhase,
}

enum MailPhase {
    Held,
    WriterAdmitted(Uuid),
    InputCommitted,
    Submitting {
        attempt: Uuid,
        outcome: Option<MailVerdict>,
    },
}

/// The verdict records the adapter or provider result for one submission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MailVerdict {
    Sent,
    Refused,
    Cancelled,
    Unknown,
}

pub(crate) enum MailEvidence {
    Bind,
    WriterAdmitted(Uuid),
    WriterResult(Uuid, InputCommit),
    Submit(Uuid),
    Adapter(Uuid, MailVerdict),
    Receipt(Uuid, MailVerdict),
}

pub(super) type MailWait = (ActorLife, tokio_util::sync::DropGuard);

/// Why a delegate is being stopped, recorded before the stop so the
/// settlement can name it.
#[derive(Debug, Clone)]
pub(crate) struct StopIntent {
    pub(crate) reason: CompactString,
    /// The stopper is the delegate's own parent: it knows, no notice.
    pub(crate) silent: bool,
    /// When it was recorded (see [`INTENT_TTL`]).
    pub(crate) at: Instant,
    /// For a note of `fleet_delegate_stop`: shared with each call that still holds it.
    pub(super) calls: Option<std::sync::Arc<()>>,
}

/// Rate limit of one sender of agent messages, as credit in milliseconds:
/// a message costs [`Caps::interval`], credit grows with time up to a full
/// burst.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Bucket {
    credit_ms: u64,
    at: Instant,
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// Why a parent cannot take a notice now. Kept only while it matters: a
/// stopped parent is listed while it has active delegates (only their
/// settlements consult it), a reopening one until its reopen is over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Away {
    /// Stopped or failed: a settlement is not queued for it. Its record
    /// stays `notified: false`, and a reopen loads it from the store (after
    /// flushing the persister, so the record is there).
    Stopped,
    /// Being reopened (by the reopen with this id): its row may still read
    /// `stopped` while the reopen waits for room or starts the harness. A
    /// settlement is queued [`Hold::UntilOpen`], and a delivery that reads
    /// the row as stopped keeps the batch instead of dropping it. Only that
    /// reopen's end removes the mark.
    Reopening(ReopenId),
}

/// Everything under the broker's mutex.
#[derive(Default)]
pub(crate) struct State {
    pub(super) terminal_epoch: u64,
    pub(crate) trees: HashMap<SessionId, Tree>,
    pub(crate) runs: HashMap<SessionId, Run>,
    pub(super) idle_wait_grants: HashMap<SessionId, (crate::sessions::OwnedEnd, u64)>,
    pub(super) uncharged_turns: HashMap<SessionId, TurnId>,
    pub(super) recovered_charges: HashMap<SessionId, fleet_store::broker_delivery::RecoveredCharge>,
    pub(super) person_receipts:
        HashMap<(SessionId, CompactString), std::sync::Arc<super::person_send::PersonSendReceipt>>,
    pub(super) settlement_epoch: u64,
    pub(super) released_waits: VecDeque<(SessionId, SessionId, u32)>,
    pub(super) kids: HashMap<SessionId, BTreeSet<SessionId>>,
    pub(crate) notices: HashMap<SessionId, Notices>,
    pub(super) told: u32,
    /// The last turn that Fleet started with a line of its own.
    pub(super) told_turns: HashMap<SessionId, TurnId>,
    pub(super) startup_wakes: Option<HashSet<SessionId>>,
    pub(super) late_results: bool,
    pub(super) fresh_scans: BTreeMap<SessionId, super::settle::FreshScan>,
    pub(crate) mail: HashMap<SessionId, VecDeque<Mail>>,
    // The claimed prefix stays in the queue and counts against both caps.
    pub(super) mail_claims: HashMap<SessionId, MailClaim>,
    // A refusal holds the prefix through idle wakes until new mail or a person turn.
    pub(super) mail_refused: HashSet<SessionId>,
    pub(super) mail_waits: HashMap<SessionId, MailWait>,
    /// How many times the first mail did not start its turn. Its timer waits longer each time.
    pub(super) mail_tries: HashMap<SessionId, u32>,
    /// Parents that cannot take a notice now (see [`Away`]).
    pub(crate) away: HashMap<SessionId, Away>,
    /// The last [`Life`] handed out.
    pub(crate) lives: u64,
    dropped_report_revision: u64,
    pub(crate) intents: HashMap<SessionId, StopIntent>,
    /// The messages that a running `fleet_delegate_stop` took, for its answer, and its callers.
    pub(super) stop_answers: HashMap<SessionId, (StopAnswer, Vec<SessionId>)>,
    /// Bytes of text held in queues (see the module docs). Only the methods
    /// below change it.
    pub(crate) queued_bytes: usize,
    pub(crate) senders: HashMap<SessionId, Bucket>,
    /// Runs whose `waiting_on` the queue methods changed and whose record
    /// is not republished yet (`Inner::publish_waits` drains it, under the
    /// same lock).
    pub(crate) waits_changed: Vec<SessionId>,
    /// The runs whose `waiting_on` is set or that are silent, by child id: what
    /// `list_queued_delegations` pages through (O(log n + page)). Kept by
    /// [`State::index_wait`] wherever one of the two changes.
    pub(crate) waiting: BTreeSet<SessionId>,
    /// How delegate sessions ended while they had no active run to settle
    /// (see [`Ended`]): a `fleet_delegate_message` that read the session as
    /// parked before the end is refused once the end is recorded (under this
    /// lock), and a run that finds its session ended settles from it.
    /// Expires after [`INTENT_TTL`], oldest first (`ends_order`).
    pub(crate) ends: HashMap<SessionId, Ended>,
    /// `ends` in the order recorded, for expiry in O(1) per record.
    pub(crate) ends_order: VecDeque<(Instant, SessionId)>,
}

/// How a session's end would settle a run (status, reason, silence), kept
/// for a run created after that end was handled (a follow-up accepted while
/// the stop was under way).
#[derive(Debug, Clone)]
pub(crate) struct Ended {
    pub(crate) status: DelegationStatus,
    pub(crate) reason: CompactString,
    pub(crate) silent: bool,
    pub(crate) at: Instant,
    pub(super) proof: Option<crate::sessions::OwnedEnd>,
}

impl State {
    pub(super) fn starting() -> Self {
        Self {
            startup_wakes: Some(HashSet::new()),
            ..Self::default()
        }
    }

    pub(super) fn hold_startup_wake(&mut self, parent: SessionId) {
        if let Some(parents) = &mut self.startup_wakes {
            parents.insert(parent);
        }
    }

    pub(super) fn startup_wake_held(&self, parent: SessionId) -> bool {
        self.startup_wakes
            .as_ref()
            .is_some_and(|parents| parents.contains(&parent))
    }

    pub(super) fn report_scan_held(&self, parent: SessionId) -> bool {
        self.startup_wake_held(parent) || self.fresh_scans.contains_key(&parent)
    }

    /// Records how delegate `session` ended (see `ends`), and forgets the
    /// records older than [`INTENT_TTL`].
    pub(crate) fn note_end(&mut self, session: SessionId, ended: Ended) {
        self.expire_ends();
        self.ends_order.push_back((ended.at, session));
        self.ends.insert(session, ended);
    }

    /// Whether delegate `session` ended within [`INTENT_TTL`] and was not
    /// reopened since (what refuses a message that read it as parked).
    pub(crate) fn ended_recently(&mut self, session: SessionId) -> bool {
        self.expire_ends();
        self.ends.contains_key(&session)
    }

    /// Forgets the end records older than [`INTENT_TTL`], oldest first:
    /// amortized O(1) per record.
    fn expire_ends(&mut self) {
        while let Some(&(at, id)) = self.ends_order.front() {
            if at.elapsed() < INTENT_TTL {
                break;
            }
            self.ends_order.pop_front();
            // A newer record of the same session stays.
            if self.ends.get(&id).is_some_and(|e| e.at == at) {
                self.ends.remove(&id);
            }
        }
    }
}

impl State {
    /// A [`Life`] no batch has had yet.
    pub(crate) fn new_life(&mut self) -> Life {
        self.lives += 1;
        Life(self.lives)
    }

    /// `parent`'s batch, created (in a new life) if it has none.
    pub(crate) fn notices_of(&mut self, parent: SessionId, now: Instant) -> &mut Notices {
        let generation = self.runs.get(&parent).map(|run| run.rec.generation);
        let lives = &mut self.lives;
        let batch = self.notices.entry(parent).or_insert_with(|| {
            *lives += 1;
            Notices::new(now, Life(*lives))
        });
        batch.bind_report_generation(generation);
        batch
    }

    pub(crate) fn bind_notice_generation(&mut self, parent: SessionId, generation: u32) {
        if let Some(batch) = self.notices.get_mut(&parent) {
            batch.bind_report_generation(Some(generation));
        }
    }

    /// `entries` of `parent` are dropped from memory (the parent was stopped,
    /// is gone, or they were taken in an earlier life): their records are
    /// unread, so a reopen loads them, except a report whose child has gone
    /// on to a later run (its record reads `queued` or `running`, which the
    /// reopen's query skips). Those move into `parent`'s current batch, held
    /// for the person.
    pub(crate) fn drop_reports(
        &mut self,
        parent: SessionId,
        entries: impl IntoIterator<Item = NoticeEntry>,
    ) {
        let kept: Vec<NoticeEntry> = entries
            .into_iter()
            .filter(|e| {
                self.runs
                    .get(&e.child)
                    .is_some_and(|r| r.rec.generation > e.generation)
                    || matches!(e.reason, Some((_, true)))
            })
            .map(|e| NoticeEntry {
                hold: Hold::ForPerson,
                ..e
            })
            .collect();
        if kept.is_empty() {
            return;
        }
        let batch = self.notices_of(parent, Instant::now());
        batch.restore(kept);
    }

    /// Keep the deadline basis when delivery discards the batch for an active run.
    pub(crate) fn watch_dropped_reports(&mut self, parent: SessionId, quiet: Duration) {
        if let (Some(run), Some(batch)) = (self.runs.get_mut(&parent), self.notices.get(&parent))
            && batch.report_generation == Some(run.rec.generation)
        {
            self.dropped_report_revision += 1;
            let queued = batch.queued_report_timing(quiet);
            for (&key, &timing) in &batch.reports {
                let timing = match timing {
                    ReportTiming::Queued(_) => queued.unwrap_or(timing),
                    _ => timing,
                };
                run.dropped_reports.entry(key).or_insert(DroppedReport {
                    revision: self.dropped_report_revision,
                    timing: Some(timing),
                });
            }
        }
    }

    /// Retire old watches. Only their exact keys remain eligible for a
    /// fresh diagnostic read, with timing recovered from the unread row.
    pub(crate) fn reopen_dropped_reports(&mut self, parent: SessionId) {
        if let Some(run) = self.runs.get_mut(&parent)
            && !run.dropped_reports.is_empty()
        {
            self.dropped_report_revision += 1;
            for watch in run.dropped_reports.values_mut() {
                *watch = DroppedReport {
                    revision: self.dropped_report_revision,
                    timing: None,
                };
            }
        }
    }

    /// A reloaded report can be accepted before its unread store row changes.
    pub(crate) fn unwatch_dropped_reports(&mut self, parent: SessionId, entries: &[NoticeEntry]) {
        if let Some(run) = self.runs.get_mut(&parent) {
            for entry in entries {
                run.dropped_reports.remove(&entry.key());
            }
        }
    }

    /// Removes `parent`'s batch (see [`State::drop_reports`] for what stays).
    pub(crate) fn drop_batch(&mut self, parent: SessionId) {
        if let Some(mut n) = self.notices.remove(&parent) {
            n.unsteer(None);
            let entries = n.take();
            self.drop_reports(parent, entries);
        }
    }

    /// `parent`'s batch if it is still in `life`.
    pub(crate) fn notices_in(&mut self, parent: SessionId, life: Life) -> Option<&mut Notices> {
        self.notices.get_mut(&parent).filter(|n| n.life == life)
    }

    /// Active delegates of `parent`.
    pub(crate) fn kids_of(&self, parent: SessionId) -> u32 {
        self.kids
            .get(&parent)
            .map_or(0, |kids| u32::try_from(kids.len()).unwrap_or(u32::MAX))
    }

    /// Why `id` must not be evicted or idle-parked.
    ///
    /// A **delegate** (it has an active run) never is held: while it waits
    /// for its own delegates or for a notice it is just an idle session, and
    /// parking it is safe because a notice for a parked delegate resumes it
    /// (see `notice.rs`). That is what lets one deep tree share a small
    /// `max_live_sessions` with everyone else instead of pinning interior
    /// sessions until the daemon is full.
    ///
    /// The broker keeps a live top-level tab available while it has active
    /// delegates or a completion notice still needs its own turn. Reports
    /// held for the person's next turn do not pin it: parked, it keeps them
    /// (they lead that turn either way), so a thousand reopened tabs with
    /// unread reports do not hold a thousand harnesses.
    pub(crate) fn pin_of(&self, id: SessionId) -> u32 {
        if self.runs.contains_key(&id) {
            return 0;
        }
        self.kids_of(id)
            + self.notices.get(&id).map_or(0, |n| {
                u32::from(n.delivering || n.has_news() || !n.steered.is_empty())
            })
    }

    /// Whether the open run of `parent` must hear something of its batch in `life`. Without that
    /// the batch gets no slot, no place in line and no turn in the run.
    pub(super) fn run_hears(&mut self, parent: SessionId, life: Life) -> bool {
        let run = self.runs.contains_key(&parent);
        run && (self.notices_in(parent, life)).is_some_and(|batch| batch.holds_run())
    }

    /// Whether a line about a lost message may start a turn of the idle tab `row`: not after
    /// such a turn, and not while the person is to act. Else lost messages could go in a circle.
    pub(super) fn line_may_wake(&self, row: &fleet_core::model::Session) -> bool {
        let last = |told: &TurnId| row.last_turn.as_ref().is_some_and(|l| l.turn == *told);
        row.parent.is_none()
            && row.interrupted.is_none()
            && row.permission_mode != PermissionMode::Plan
            && row.pending_plan.is_none()
            && row.open_questions == 0
            && !self.told_turns.get(&row.id).is_some_and(last)
    }

    pub(super) fn insert_run(&mut self, run: Run) -> Option<Run> {
        let child = run.rec.child;
        let previous = self.remove_run(child);
        self.kids.entry(run.rec.parent).or_default().insert(child);
        self.runs.insert(child, run);
        previous
    }

    pub(super) fn remove_run(&mut self, child: SessionId) -> Option<Run> {
        let run = self.runs.remove(&child)?;
        if let Some(kids) = self.kids.get_mut(&run.rec.parent)
            && kids.remove(&child)
            && kids.is_empty()
        {
            self.kids.remove(&run.rec.parent);
        }
        Some(run)
    }

    // ---- the byte budget ---------------------------------------------------

    /// Whether `extra` more queued bytes stay within `limit`.
    pub(crate) fn bytes_fit(&self, extra: usize, limit: u64) -> bool {
        self.bytes_fit_replacing(extra, limit, 0)
    }

    pub(super) fn bytes_fit_replacing(&self, extra: usize, limit: u64, replaced: usize) -> bool {
        let held = self.queued_bytes.saturating_sub(replaced);
        u64::try_from(held.saturating_add(extra)).is_ok_and(|n| n <= limit)
    }

    /// A wake holds no text, and a delegate has one at most: it takes no place.
    pub(super) fn queue_full(&self, root: SessionId, cap: usize, replacing: bool) -> bool {
        self.trees.get(&root).is_some_and(|tree| {
            let full = |jobs: usize| jobs.saturating_sub(usize::from(replacing)) >= cap;
            let other = |job: &&Job| !matches!(job, Job::Wake { .. });
            full(tree.queue.len()) && full(tree.queue.iter().filter(other).count())
        })
    }

    /// The refusal for work that would exceed the daemon-wide budget.
    pub(crate) fn budget_error() -> ToolError {
        ToolError::new(
            "capacity_exceeded",
            "the daemon is holding too many queued prompts and messages right now; try again later",
        )
        .retryable()
    }

    fn check_budget(&self, extra: usize, limit: u64) -> Result<(), ToolError> {
        if self.bytes_fit(extra, limit) {
            Ok(())
        } else {
            Err(Self::budget_error())
        }
    }

    // ---- the admission queue ------------------------------------------------

    /// 1-based position of `child`'s job in its tree's queue. A delegate has
    /// at most one job queued (follow-ups join it), so this is its place in
    /// line.
    pub(crate) fn queue_position(&self, root: SessionId, child: SessionId) -> Option<usize> {
        self.trees
            .get(&root)?
            .queue
            .iter()
            .position(|j| j.owner() == child)
            .map(|i| i + 1)
    }

    /// Brings `waiting` in line with `child`'s run (call after changing its
    /// `waiting_on` or whether it is silent, or removing it).
    pub(crate) fn index_wait(&mut self, child: SessionId) {
        if self
            .runs
            .get(&child)
            .is_some_and(|r| r.rec.waiting_on.is_some() || r.silent())
        {
            self.waiting.insert(child);
        } else {
            self.waiting.remove(&child);
        }
    }

    /// Records that `owner`'s run waits on `wait` (or on nothing), to be
    /// republished (see `waits_changed`).
    pub(crate) fn set_waiting(&mut self, owner: SessionId, wait: Option<DelegationWait>) {
        if let Some(run) = self.runs.get_mut(&owner)
            && run.rec.waiting_on != wait
        {
            run.rec.waiting_on = wait;
            self.waits_changed.push(owner);
            self.index_wait(owner);
        }
    }

    /// Puts `job` in the tree's queue (at the head for `front`).
    pub(crate) fn push_job(&mut self, root: SessionId, job: Job, front: bool) {
        if !matches!(&job, Job::Resume(resume) if resume.retry.is_some())
            && let Some(retry) = self
                .runs
                .get(&job.owner())
                .and_then(|run| run.retry_wait.as_ref())
        {
            retry.cancel.cancel();
        }
        self.set_waiting(job.owner(), Some(DelegationWait::TreeConcurrency));
        self.queued_bytes += job.bytes();
        let queue = &mut self.trees.entry(root).or_default().queue;
        if front {
            queue.push_front(job);
        } else {
            queue.push_back(job);
        }
    }

    /// Adds `text` to the work `child` already has waiting for a slot, so a
    /// delegate never has two jobs in line:
    ///
    /// - a queued spawn or follow-up takes the text on its prompt;
    /// - a queued notice turn (`Wake`) becomes the follow-up (the held
    ///   notices still lead the turn, see `prepare_turn`).
    ///
    /// `Ok(false)`: nothing of `child` is queued. The text counts against the
    /// daemon-wide budget, and the merged prompt may not outgrow one prompt.
    pub(crate) fn join_queued(
        &mut self,
        root: SessionId,
        child: SessionId,
        from: SessionId,
        text: &str,
        caps: Caps,
        authority: Option<QueuedAuthority>,
    ) -> Result<bool, ToolError> {
        let held = self.queued_bytes;
        let over_budget = |replaced| {
            u64::try_from(held.saturating_sub(replaced).saturating_add(text.len() + 2))
                .map_or(true, |n| n > caps.budget)
        };
        let Some(tree) = self.trees.get_mut(&root) else {
            return Ok(false);
        };
        if let Some(job) = tree.queue.iter_mut().find(|j| {
            j.owner() == child
                && (matches!(j, Job::Spawn(_))
                    || matches!(j, Job::Resume(resume) if resume.retry.is_none()))
        }) {
            let target = match job {
                Job::Spawn(spawn) => {
                    spawn.plan.check_prompt_merge()?;
                    &mut spawn.plan.prompt
                }
                Job::Resume(j) if j.restart.is_some() => {
                    return Err(ToolError::conflict(
                        "delegate is queued for restart recovery; nothing was sent: retry the follow-up once it starts",
                    ));
                }
                Job::Resume(j) => &mut j.text,
                Job::Wake { .. } | Job::Person(_) => return Ok(false),
            };
            if target.len() + text.len() + 2 > caps.prompt {
                return Err(ToolError::invalid("the queued task is too large to add to"));
            }
            if over_budget(0) {
                return Err(Self::budget_error());
            }
            target.push_str("\n\n");
            target.push_str(text);
            self.queued_bytes += text.len() + 2;
            match job {
                Job::Resume(job) => merge_authority(&mut job.authority, authority),
                Job::Spawn(job) => merge_authority(&mut job.authority, authority),
                Job::Wake { .. } | Job::Person(_) => {}
            }
            return Ok(true);
        }
        if let Some(job) = tree
            .queue
            .iter_mut()
            .find(|job| matches!(job, Job::Wake { .. }) && job.owner() == child)
        {
            let replaced = job.bytes();
            if over_budget(replaced) {
                return Err(Self::budget_error());
            }
            *job = Job::Resume(Box::new(ResumeJob {
                retry: None,
                restart: None,
                child,
                from,
                text: text.to_owned(),
                authority,
            }));
            self.queued_bytes = held.saturating_sub(replaced) + text.len();
            if let Some(run) = self.runs.get_mut(&child) {
                run.wake_queued = false;
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// Queues a follow-up turn for `child` that is already accepted (it must
    /// not be lost): joins what is queued, else takes a place in line.
    pub(crate) fn enqueue_resume(
        &mut self,
        root: SessionId,
        child: SessionId,
        from: SessionId,
        text: String,
        front: bool,
        authority: Option<QueuedAuthority>,
    ) {
        // Only an oversize merge can fail; the text then waits as a job of
        // its own, which the pump turns into a held follow-up.
        if !matches!(
            self.join_queued(root, child, from, &text, Caps::UNBOUNDED, authority.clone()),
            Ok(true)
        ) {
            self.push_job(
                root,
                Job::Resume(Box::new(ResumeJob {
                    retry: None,
                    child,
                    from,
                    text,
                    restart: None,
                    authority,
                })),
                front,
            );
        }
    }

    /// Gives back `owner`'s slot, if it holds one.
    pub(crate) fn release_slot(&mut self, owner: SessionId) {
        let Some(run) = self.runs.get_mut(&owner) else {
            return;
        };
        if run.reservation.take().is_some() {
            run.wake_operation = None;
            run.wake_undo = None;
            // The end of the run tells the sender of a start that it took back.
            if !run.settling && (run.wait_completion.is_none() || run.retry_wait.is_some()) {
                run.retry_sender = None;
            }
            let root = run.rec.root;
            if let Some(tree) = self.trees.get_mut(&root) {
                tree.running = tree.running.saturating_sub(1);
            }
        }
    }

    /// Admits queued jobs while the tree has free slots, oldest first. The
    /// jobs come back with their slot already held.
    ///
    /// A job that cannot start is never just dropped:
    /// - its delegation is gone (stopped, cancelled): nothing is owed;
    /// - a `Wake` for a delegate that already holds a slot: the holder's turn
    ///   end retries it;
    /// - a follow-up for a delegate that already holds a slot (another turn
    ///   of it started first): the text becomes the follow-up held for the
    ///   end of that run.
    pub(super) fn pump(
        &mut self,
        root: SessionId,
        cap: u32,
        issuer: &ReservationIssuer,
    ) -> Vec<GrantedJob> {
        let mut launched = Vec::new();
        while let Some(tree) = self.trees.get_mut(&root) {
            if tree.running >= cap {
                break;
            }
            let Some(position) = tree.queue.iter().position(|job| {
                !self.uncharged_turns.contains_key(&job.owner())
                    && !matches!(job, Job::Resume(job) if job.retry.as_ref().is_some_and(|retry|
                            self.runs.get(&job.child).and_then(|run| run.retry_wait.as_ref())
                                .is_some_and(|wait| wait.id == retry.id && wait.reopening)))
            }) else {
                break;
            };
            if let Some(Job::Person(send)) = tree.queue.get(position)
                && self.runs.get(&send.generation.child).is_some_and(|run| {
                    super::person_send::matches_generation(run, send) && run.reservation.is_some()
                })
            {
                break;
            }
            let Some(job) = tree.queue.remove(position) else {
                break;
            };
            self.queued_bytes = self.queued_bytes.saturating_sub(job.bytes());
            let owner = job.owner();
            // It leaves the tree's queue (whatever happens to it next).
            if let Some(run) = self.runs.get_mut(&owner)
                && run.rec.waiting_on == Some(DelegationWait::TreeConcurrency)
                && !tree.queue.iter().any(|queued| queued.owner() == owner)
            {
                run.rec.waiting_on = None;
                self.waits_changed.push(owner);
                self.waiting.remove(&owner);
            }
            let run = self.runs.get_mut(&owner);
            if let Job::Resume(resume) = &job
                && let Some(retry) = &resume.retry
                && !run.as_ref().is_some_and(|run| {
                    run.reservation.is_none()
                        && !run.settling
                        && run.admits(Some(Continuation::Retry(retry)))
                })
            {
                continue;
            }
            if let Job::Person(send) = &job
                && !run.as_ref().is_some_and(|run| {
                    super::person_send::matches_generation(run, send)
                        && run.wait_completion.is_some()
                        && !run.settling
                        && !run.settlement_pending
                        && run.pending_end.is_none()
                        && !self.intents.contains_key(&owner)
                })
            {
                if let Job::Person(send) = job {
                    send.refused(RUN_OVER);
                }
                continue;
            }
            let wake = matches!(job, Job::Wake { .. });
            match run {
                Some(run) if wake && !run.admits(Some(Continuation::Report)) => {
                    run.wake_queued = false;
                }
                Some(run) if run.reservation.is_none() && !run.settlement_pending => {
                    let (slot, works) = run.reserve_slot(issuer);
                    let reservation = slot.proof();
                    match &job {
                        Job::Wake { .. } => run.wake_queued = false,
                        Job::Spawn(j) => {
                            run.retry_sender = j.authority.clone().map(|auth| (j.parent, auth));
                            tree.spawning.insert(
                                j.child,
                                Spawning {
                                    parent: j.parent,
                                    cancel: j.cancel.clone(),
                                    tree: false,
                                    stop: None,
                                },
                            );
                        }
                        Job::Resume(j) if j.authority.is_some() => {
                            run.retry_sender = j.authority.clone().map(|auth| (j.from, auth));
                        }
                        Job::Person(send) => send.starts(), // A stop counts it until its `end`.
                        Job::Resume(_) => {}
                    }
                    tree.running += 1;
                    launched.push(GrantedJob {
                        job,
                        reservation,
                        works,
                    });
                }
                Some(run) => match job {
                    Job::Wake { .. } => run.wake_queued = false,
                    Job::Resume(j) => {
                        // Bounded: each queued follow-up was capped when it
                        // was accepted, and the daemon budget covers the sum.
                        self.queued_bytes += run.hold_first(j.from, &j.text, j.authority);
                    }
                    Job::Spawn(_) => {}
                    Job::Person(send) => send.refused(RUN_OVER),
                },
                None => {}
            }
        }
        launched
    }

    pub(super) fn has_waiting_person_send(&self, root: SessionId, child: SessionId) -> bool {
        self.trees.get(&root).is_some_and(|tree| {
            tree.queue
                .iter()
                .any(|job| matches!(job, Job::Person(send) if send.generation.child == child))
        })
    }

    pub(super) fn retry_blocked(&self, root: SessionId, child: SessionId) -> bool {
        let run = &self.runs[&child];
        run.reservation.is_some()
            || run.wake_queued
            || run.queued_followup.is_some()
            || self
                .trees
                .get(&root)
                .is_some_and(|tree| tree.queue.iter().any(|job| job.owner() == child))
    }

    pub(super) fn queued_retry(&self, root: SessionId, child: SessionId) -> Option<(Uuid, usize)> {
        let wait = self.runs.get(&child)?.retry_wait.as_ref()?.id;
        self.trees
            .get(&root)?
            .queue
            .iter()
            .find(|job| job.is_retry_for(child, wait))
            .map(|job| (wait, job.bytes()))
    }

    pub(super) fn remove_retry(&mut self, root: SessionId, child: SessionId, wait: Uuid) {
        if let Some(tree) = self.trees.get_mut(&root)
            && let Some(index) = tree
                .queue
                .iter()
                .position(|job| job.is_retry_for(child, wait))
            && let Some(job) = tree.queue.remove(index)
        {
            self.queued_bytes = self.queued_bytes.saturating_sub(job.bytes());
            if !tree.queue.iter().any(|job| job.owner() == child) {
                self.set_waiting(child, None);
            }
        }
    }

    pub(super) fn cancel_waiting_person_sends(
        &mut self,
        child: SessionId,
        reason: &str,
        ends: impl Fn(&super::person_send::PersonSend) -> bool,
    ) {
        let Some(root) = self.runs.get(&child).map(|run| run.rec.root) else {
            return;
        };
        let Some(tree) = self.trees.get_mut(&root) else {
            return;
        };
        let mut keep = VecDeque::with_capacity(tree.queue.len());
        for job in tree.queue.drain(..) {
            match job {
                Job::Person(send) if send.generation.child == child && ends(&send) => {
                    self.queued_bytes = self.queued_bytes.saturating_sub(send.bytes);
                    send.refused(reason);
                }
                other => keep.push_back(other),
            }
        }
        let queued = keep.iter().any(|job| job.owner() == child);
        tree.queue = keep;
        if !queued
            && self
                .runs
                .get(&child)
                .is_some_and(|run| run.rec.waiting_on == Some(DelegationWait::TreeConcurrency))
        {
            self.set_waiting(child, None);
        }
    }

    /// The launch plan of `child`'s spawn while it still waits for a slot
    /// (`None` once it has been admitted: its session is being created).
    pub(crate) fn queued_plan(
        &mut self,
        root: SessionId,
        child: SessionId,
    ) -> Option<&mut LaunchPlan> {
        self.trees
            .get_mut(&root)?
            .queue
            .iter_mut()
            .find_map(|job| match job {
                Job::Spawn(spawn) if spawn.child == child => Some(&mut spawn.plan),
                _ => None,
            })
    }

    /// Removes and returns the queued job of `owner`, if any.
    pub(crate) fn take_queued(&mut self, root: SessionId, owner: SessionId) -> Option<Job> {
        let tree = self.trees.get_mut(&root)?;
        // A text of the person ends with the run, and says so.
        let run = |j: &Job| j.owner() == owner && !matches!(j, Job::Person(_));
        let at = tree.queue.iter().position(run)?;
        let job = tree.queue.remove(at)?;
        self.queued_bytes = self.queued_bytes.saturating_sub(job.bytes());
        Some(job)
    }

    /// A tree stop reached `in_tree` (the sessions about to be stopped, all
    /// in the tree rooted at `root`): cancels the spawns of the tree that are
    /// starting a session under them, and removes the queued work of those
    /// sessions. `false`: this one did not close, so its own start and work stay.
    /// Returns the cancelled work of delegations (to settle); a
    /// queued notice turn just never happens.
    pub(crate) fn cancel_in(
        &mut self,
        root: SessionId,
        in_tree: &HashMap<SessionId, bool>,
    ) -> Vec<Job> {
        let Some(tree) = self.trees.get_mut(&root) else {
            return Vec::new();
        };
        let ends = |id: &SessionId| in_tree.get(id) == Some(&true);
        for (child, spawn) in &tree.spawning {
            if in_tree.contains_key(&spawn.parent) || ends(child) {
                spawn.cancel_for_stop(*child, &mut self.intents);
            }
        }
        let mut doomed = Vec::new();
        let mut keep = VecDeque::with_capacity(tree.queue.len());
        for job in tree.queue.drain(..) {
            let below = matches!(&job, Job::Spawn(j) if in_tree.contains_key(&j.parent));
            if !below && !ends(&job.owner()) {
                keep.push_back(job);
                continue;
            }
            self.queued_bytes = self.queued_bytes.saturating_sub(job.bytes());
            // Its run does not wait for a job that is gone.
            if let Some(run) = self.runs.get_mut(&job.owner()) {
                run.wake_queued = false;
                run.rec.waiting_on = None;
                self.waits_changed.push(job.owner());
                self.waiting.remove(&job.owner());
            }
            match job {
                Job::Person(send) => send.refused("a stop of the session tree was requested"),
                Job::Wake { .. } => {}
                other => doomed.push(other),
            }
        }
        tree.queue = keep;
        doomed
    }

    /// Takes the message for `child` that waits in the queue of its tree, if any.
    pub(super) fn take_queued_message(&mut self, child: SessionId) -> Option<Job> {
        let root = self.runs.get(&child)?.rec.root;
        let queue = &mut self.trees.get_mut(&root)?.queue;
        let at = queue.iter().position(|job| {
            matches!(job, Job::Resume(resume) if resume.child == child
                && resume.retry.is_none() && resume.restart.is_none())
        })?;
        let job = queue.remove(at)?;
        self.queued_bytes = self.queued_bytes.saturating_sub(job.bytes());
        if !queue.iter().any(|job| job.owner() == child) {
            self.set_waiting(child, None);
        }
        Some(job)
    }

    // ---- follow-ups held behind a run ------------------------------------------

    /// Holds `text` until `child`'s current run ends.
    pub(crate) fn hold_followup(
        &mut self,
        child: SessionId,
        from: SessionId,
        text: &str,
        caps: Caps,
        authority: Option<QueuedAuthority>,
    ) -> Result<(), ToolError> {
        self.check_budget(text.len() + 2, caps.budget)?;
        let Some(run) = self.runs.get_mut(&child) else {
            return Err(
                ToolError::conflict("that delegate just finished; send the message again")
                    .retryable(),
            );
        };
        if let Some((_, held, _)) = &run.queued_followup
            && held.len() + text.len() + 2 > caps.prompt
        {
            return Err(ToolError::new(
                "capacity_exceeded",
                "too many messages are already waiting for that delegate's current run",
            )
            .retryable());
        }
        self.queued_bytes += run.hold(from, text, authority);
        Ok(())
    }

    /// Holds a follow-up that was already accepted (so no cap applies: it
    /// must not be lost), before what came later.
    pub(crate) fn hold_accepted(
        &mut self,
        child: SessionId,
        from: SessionId,
        text: &str,
        authority: Option<QueuedAuthority>,
    ) {
        if let Some(run) = self.runs.get_mut(&child) {
            self.queued_bytes += run.hold_first(from, text, authority);
        }
    }

    /// Takes the follow-up held for `child`, if any.
    pub(crate) fn take_followup(&mut self, child: SessionId) -> Option<Followup> {
        let held = self.runs.get_mut(&child)?.queued_followup.take()?;
        self.queued_bytes = self.queued_bytes.saturating_sub(held.1.len());
        Some(held)
    }

    // ---- agent mail ----------------------------------------------------------------

    pub(super) fn park_mail(&mut self, to: SessionId) {
        if let Some(claim) = self.mail_claims.get_mut(&to)
            && claim.attempt.is_none()
        {
            claim.actor = None;
        }
    }

    pub(super) fn claim_mail(
        &mut self,
        to: SessionId,
        limit: usize,
        on_idle: bool,
        actor: Option<crate::sessions::MailActor>,
    ) -> Option<Life> {
        if self.mail_refused.contains(&to) {
            return None;
        }
        if let Some(claim) = self.mail_claims.get_mut(&to) {
            claim.idle_pending |= on_idle;
            return None;
        }
        let count = self.mail.get(&to)?.len().min(limit);
        if count == 0 {
            return None;
        }
        // A turn that gives the mail back also gives back the wake of its timer.
        let idle_pending = self.mail_waits.remove(&to).is_some();
        let token = self.new_life();
        self.mail_claims.insert(
            to,
            MailClaim {
                token,
                count,
                idle_pending,
                actor,
                attempt: None,
                phase: MailPhase::Held,
            },
        );
        Some(token)
    }

    pub(super) fn transition_mail(
        &mut self,
        session: SessionId,
        token: Life,
        actor: &crate::sessions::MailActor,
        attempt: Uuid,
        evidence: MailEvidence,
    ) -> bool {
        let Some(claim) = self.mail_claims.get_mut(&session) else {
            return false;
        };
        if claim.token != token {
            return false;
        }
        if matches!(evidence, MailEvidence::Bind) {
            if !matches!(claim.phase, MailPhase::Held) {
                return false;
            }
            claim.actor = Some(actor.clone());
            claim.attempt = Some(attempt);
            return true;
        }
        if claim.actor.as_ref() != Some(actor) || claim.attempt != Some(attempt) {
            return false;
        }
        match (&mut claim.phase, evidence) {
            (phase @ MailPhase::Held, MailEvidence::WriterAdmitted(operation)) => {
                *phase = MailPhase::WriterAdmitted(operation);
            }
            (
                phase @ MailPhase::WriterAdmitted(_),
                MailEvidence::WriterResult(operation, verdict),
            ) => {
                if !matches!(*phase, MailPhase::WriterAdmitted(current) if current == operation) {
                    return false;
                }
                *phase = match verdict {
                    InputCommit::Committed => MailPhase::InputCommitted,
                    InputCommit::Rejected | InputCommit::Refused(_) => MailPhase::Held,
                    InputCommit::Unresolved => MailPhase::WriterAdmitted(operation),
                };
            }
            (
                phase @ (MailPhase::Held
                | MailPhase::InputCommitted
                | MailPhase::Submitting {
                    outcome: Some(MailVerdict::Refused),
                    ..
                }),
                MailEvidence::Submit(submission),
            ) => {
                *phase = MailPhase::Submitting {
                    attempt: submission,
                    outcome: None,
                };
            }
            (
                MailPhase::Submitting {
                    attempt: current,
                    outcome,
                },
                MailEvidence::Adapter(submission, verdict)
                | MailEvidence::Receipt(submission, verdict),
            ) if *current == submission => {
                // In any order: taken wins, then unknown. Refused is only the first answer.
                let taken = *outcome == Some(MailVerdict::Sent);
                if outcome.is_none() || (verdict != MailVerdict::Refused && !taken) {
                    *outcome = Some(verdict);
                }
            }
            _ => return false,
        }
        true
    }

    pub(super) fn mail_claim_is_current(&self, to: SessionId, token: Life) -> bool {
        self.mail_claims
            .get(&to)
            .is_some_and(|claim| claim.token == token)
    }

    /// Whether the agent may have the mail of this claim. `None`: an old claim.
    /// Only this decides if mail may go again.
    pub(super) fn claim_was_sent(&self, to: SessionId, token: Life) -> Option<bool> {
        let claim = self.mail_claims.get(&to).filter(|c| c.token == token)?;
        let refused = Some(MailVerdict::Refused);
        Some(matches!(claim.phase, MailPhase::Submitting { outcome, .. } if outcome != refused))
    }

    /// Transfers the prefix to the receipt owner and fences the old worker.
    pub(super) fn transfer_mail(&mut self, to: SessionId, token: Life) -> Option<Life> {
        if !self.mail_claim_is_current(to, token) {
            return None;
        }
        let next = self.new_life();
        self.mail_claims.get_mut(&to)?.token = next;
        Some(next)
    }

    /// Returns the pending idle notice for the claim that settled.
    pub(super) fn finish_mail(&mut self, to: SessionId, token: Life, keep: bool) -> Option<bool> {
        if !self.mail_claim_is_current(to, token) {
            return None;
        }
        let claim = self.mail_claims.remove(&to)?;
        if !keep {
            for _ in 0..claim.count {
                self.pop_mail(to);
            }
        }
        Some(claim.idle_pending)
    }

    /// Queues `mail` for `to`.
    pub(crate) fn push_mail(
        &mut self,
        to: SessionId,
        mail: Mail,
        caps: Caps,
    ) -> Result<(), ToolError> {
        self.check_budget(mail.text.len(), caps.budget)?;
        let queue = self.mail.entry(to).or_default();
        if queue.len() >= caps.mail {
            if queue.is_empty() {
                self.mail.remove(&to);
            }
            return Err(ToolError::new(
                "capacity_exceeded",
                format!(
                    "that session already has {} messages waiting; try again later",
                    caps.mail
                ),
            )
            .retryable());
        }
        self.queued_bytes += mail.text.len();
        queue.push_back(mail);
        self.mail_refused.remove(&to);
        self.mail_tries.remove(&to);
        Ok(())
    }

    /// The oldest message waiting for `to`.
    pub(crate) fn pop_mail(&mut self, to: SessionId) -> Option<Mail> {
        let queue = self.mail.get_mut(&to)?;
        let mail = queue.pop_front();
        if queue.is_empty() {
            self.mail.remove(&to);
            self.mail_refused.remove(&to);
        }
        if let Some(m) = &mail {
            self.queued_bytes = self.queued_bytes.saturating_sub(m.text.len());
        }
        mail
    }

    /// Every message waiting for `to`, oldest first, and whether its agent may
    /// have it: a claimed one can be on its way.
    pub(crate) fn take_mail(&mut self, to: SessionId) -> Vec<(Mail, bool)> {
        let claimed = self.mail_claims.remove(&to).map_or(0, |claim| claim.count);
        self.mail_refused.remove(&to);
        self.mail_waits.remove(&to);
        let taken: Vec<Mail> = self.mail.remove(&to).map(Vec::from).unwrap_or_default();
        let bytes: usize = taken.iter().map(|m| m.text.len()).sum();
        self.queued_bytes = self.queued_bytes.saturating_sub(bytes);
        let taken = taken.into_iter().enumerate();
        taken.map(|(at, mail)| (mail, at < claimed)).collect()
    }

    /// Reinserts messages that were already accepted, in their original order.
    /// They go behind the prefix of an open claim, or at the front when the caller
    /// has settled its own claim. The caller checks the claim token. The caps and
    /// the byte budget do not apply.
    pub(crate) fn restore_mail(&mut self, to: SessionId, mails: Vec<Mail>) {
        if mails.is_empty() {
            return;
        }
        self.mail_waits.remove(&to);
        self.queued_bytes += mails.iter().map(|m| m.text.len()).sum::<usize>();
        let claimed = self.mail_claims.get(&to).map_or(0, |claim| claim.count);
        let queue = self.mail.entry(to).or_default();
        for mail in mails.into_iter().rev() {
            queue.insert(claimed, mail);
        }
    }

    // ---- stop reasons ----------------------------------------------------------------

    /// Records why a stop of `child` is being asked for.
    pub(crate) fn note_intent(&mut self, child: SessionId, reason: &str, silent: bool) {
        self.intents.retain(|_, i| i.at.elapsed() < INTENT_TTL);
        self.intents.insert(
            child,
            StopIntent {
                reason: reason.into(),
                silent,
                at: Instant::now(),
                calls: None,
            },
        );
    }

    // ---- rate limit ---------------------------------------------------------------------

    /// Takes one message from `sender`'s allowance under `caps`:
    /// `Err(wait)` when it is used up.
    pub(crate) fn take_send_token(
        &mut self,
        sender: SessionId,
        now: Instant,
        caps: Caps,
    ) -> Result<(), Duration> {
        let cost = millis(caps.interval);
        let full = cost.saturating_mul(u64::from(caps.burst));
        if self.senders.len() >= MAX_SENDERS {
            // A full bucket is the default: dropping it loses nothing.
            self.senders.retain(|_, b| {
                b.credit_ms
                    .saturating_add(millis(now.saturating_duration_since(b.at)))
                    < full
            });
        }
        let bucket = self.senders.entry(sender).or_insert(Bucket {
            credit_ms: full,
            at: now,
        });
        let credit = bucket
            .credit_ms
            .saturating_add(millis(now.saturating_duration_since(bucket.at)))
            .min(full);
        bucket.at = now;
        if credit >= cost {
            bucket.credit_ms = credit - cost;
            Ok(())
        } else {
            bucket.credit_ms = credit;
            Err(Duration::from_millis(cost - credit))
        }
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Timestamp;
    use fleet_core::model::DelegationPhase;

    use super::*;

    impl State {
        pub(in crate::broker) fn mail_input_committed(&self, session: SessionId) -> bool {
            match self.mail_claims[&session].phase {
                MailPhase::Held => false,
                MailPhase::InputCommitted => true,
                _ => panic!("expected a held or committed mail claim"),
            }
        }

        pub(in crate::broker) fn mail_idle_pending(&self, session: SessionId) -> bool {
            self.mail_claims
                .get(&session)
                .is_some_and(|claim| claim.idle_pending)
        }

        pub(in crate::broker) fn mail_submission(
            &self,
            session: SessionId,
        ) -> Option<(Uuid, Uuid, Option<MailVerdict>)> {
            let claim = self.mail_claims.get(&session)?;
            let MailPhase::Submitting { attempt, outcome } = claim.phase else {
                return None;
            };
            Some((claim.attempt?, attempt, outcome))
        }
    }

    fn reservation_issuer() -> ReservationIssuer {
        let directory = tempfile::tempdir().unwrap();
        let (_, issuer) = fleet_store::Store::open_with_broker_reservations(
            directory.path().join("fleet.db"),
            &fleet_store::StoreConfig::default(),
        )
        .unwrap();
        issuer
    }

    fn rec(child: SessionId, root: SessionId) -> Delegation {
        Delegation {
            child,
            parent: root,
            root,
            depth: 1,
            generation: 1,
            status: DelegationStatus::Queued,
            description: "t".into(),
            created_at: Timestamp(0),
            updated_at: Timestamp(0),
            project: None,
            phase: DelegationPhase::Queued,
            tool_item: None,
            reason: None,
            results: Vec::new(),
            notified: true,
            waiting_on: None,
            silent: false,
        }
    }

    fn queued(st: &mut State, root: SessionId, n: usize) -> Vec<SessionId> {
        let tree = st.trees.entry(root).or_default();
        let _ = tree;
        (0..n)
            .map(|_| {
                let child = SessionId::new();
                st.insert_run(Run::new(rec(child, root)));
                st.trees
                    .get_mut(&root)
                    .unwrap()
                    .queue
                    .push_back(Job::Wake { parent: child });
                child
            })
            .collect()
    }

    #[test]
    fn pump_admits_in_fifo_order_up_to_the_cap() {
        let issuer = reservation_issuer();
        let root = SessionId::new();
        let mut st = State::default();
        let ids = queued(&mut st, root, 5);
        let first = st.pump(root, 2, &issuer);
        assert_eq!(
            first
                .iter()
                .map(|grant| grant.job.owner())
                .collect::<Vec<_>>(),
            ids[..2]
        );
        assert_eq!(st.trees[&root].running, 2);
        assert_eq!(st.queue_position(root, ids[3]), Some(2));
        assert!(st.pump(root, 2, &issuer).is_empty(), "no slot free");
        st.release_slot(ids[0]);
        st.release_slot(ids[0]); // idempotent
        assert_eq!(st.trees[&root].running, 1);
        let next = st.pump(root, 2, &issuer);
        assert_eq!(
            next.iter()
                .map(|grant| grant.job.owner())
                .collect::<Vec<_>>(),
            [ids[2]]
        );
    }

    #[test]
    fn admitted_jobs_carry_distinct_reservations_across_slot_reuse() {
        let issuer = reservation_issuer();
        let root = SessionId::new();
        let mut st = State::default();
        let children = queued(&mut st, root, 2);
        let child = children[0];
        let other = children[1];
        assert!(st.runs[&child].reservation.is_none());
        let first = st.pump(root, 1, &issuer).pop().unwrap();
        assert_eq!(first.job.owner(), child);
        let first_id = first.reservation.live_id_for(child).unwrap();
        assert_eq!(st.runs[&child].reservation.as_ref().unwrap().id(), first_id);
        assert!(first.reservation.live_id_for(other).is_none());
        assert!(st.runs[&other].reservation.is_none());

        st.push_job(root, Job::Wake { parent: child }, false);
        assert!(st.pump(root, 1, &issuer).is_empty());
        st.release_slot(child);
        st.release_slot(child);
        assert!(st.runs[&child].reservation.is_none());
        assert!(first.reservation.live_id_for(child).is_none());
        let next = st.pump(root, 2, &issuer);
        assert_eq!(next[0].job.owner(), other);
        assert_eq!(next[1].job.owner(), child);
        let next_id = next[1].reservation.live_id_for(child).unwrap();
        assert_ne!(first_id, next_id);
        assert_ne!(next[0].reservation.live_id_for(other).unwrap(), next_id);
        assert_eq!(st.runs[&child].reservation.as_ref().unwrap().id(), next_id);
        assert_eq!(st.trees[&root].running, 2);
    }

    #[test]
    fn pump_skips_stale_jobs_and_take_queued_removes_one() {
        let issuer = reservation_issuer();
        let root = SessionId::new();
        let mut st = State::default();
        let ids = queued(&mut st, root, 3);
        st.remove_run(ids[0]); // cancelled
        assert!(st.take_queued(root, ids[1]).is_some());
        assert!(st.take_queued(root, ids[1]).is_none());
        let got = st.pump(root, 8, &issuer);
        assert_eq!(
            got.iter()
                .map(|grant| grant.job.owner())
                .collect::<Vec<_>>(),
            [ids[2]]
        );
        assert_eq!(st.trees[&root].running, 1);
    }

    fn resume(child: SessionId, text: &str) -> Job {
        Job::Resume(Box::new(ResumeJob {
            retry: None,
            restart: None,
            authority: None,
            child,
            from: SessionId::new(),
            text: text.to_owned(),
        }))
    }

    /// A delegate waiting for its own delegates: active, idle, no slot.
    fn idle_delegate(st: &mut State, root: SessionId) -> SessionId {
        let child = SessionId::new();
        let mut r = rec(child, root);
        r.status = DelegationStatus::Running;
        r.phase = fleet_core::model::DelegationPhase::Idle;
        st.insert_run(Run::new(r));
        child
    }

    fn spawn_job(child: SessionId, parent: SessionId, root: SessionId, prompt: &str) -> Job {
        Job::Spawn(Box::new(SpawnJob {
            child,
            parent,
            lineage: None,
            root,
            plan: LaunchPlan {
                settings_revision: 0,
                harness: HarnessRef::new(fleet_core::model::HarnessKind::Fake),
                model: None,
                reasoning_effort: None,
                permission_mode: PermissionMode::Ask,
                place: Place::Cwd(PathBuf::from("/"), None),
                project: None,
                endpoint: None,
                no_endpoint: false,
                route_choice: DelegateRouteChoice::default(),
                base_ref: None,
                title: "t".into(),
                prompt: prompt.to_owned(),
                file_prompt: false,
                permission_lowered: false,
            },
            reply: None,
            cancel: LaunchCancellation::new(tokio_util::sync::CancellationToken::new()),
            authority: None,
        }))
    }

    #[test]
    fn follow_ups_join_the_one_job_a_delegate_has_in_line() {
        let root = SessionId::new();
        let mut st = State::default();
        let d = idle_delegate(&mut st, root);
        let me = SessionId::new();
        // Nothing queued: nothing to join.
        assert!(
            !st.join_queued(root, d, me, "one", Caps::UNBOUNDED, None)
                .unwrap()
        );
        st.push_job(root, resume(d, "one"), false);
        assert!(
            st.join_queued(root, d, me, "two", Caps::UNBOUNDED, None)
                .unwrap()
        );
        assert!(
            st.join_queued(root, d, me, "three", Caps::UNBOUNDED, None)
                .unwrap()
        );
        let tree = &st.trees[&root];
        assert_eq!(tree.queue.len(), 1, "still one job");
        let Some(Job::Resume(j)) = tree.queue.front() else {
            panic!("a resume");
        };
        assert_eq!(j.text, "one\n\ntwo\n\nthree");
        assert_eq!(st.queued_bytes, j.text.len());
        assert_eq!(st.queue_position(root, d), Some(1));
        let got = st.pump(root, 1, &reservation_issuer());
        assert_eq!(got.len(), 1);
        assert_eq!(st.queued_bytes, 0, "a launched job leaves the budget");
    }

    #[test]
    fn a_queued_notice_turn_becomes_the_follow_up() {
        let root = SessionId::new();
        let mut st = State::default();
        let d = idle_delegate(&mut st, root);
        st.runs.get_mut(&d).unwrap().wake_queued = true;
        st.push_job(root, Job::Wake { parent: d }, false);
        assert!(
            st.join_queued(root, d, SessionId::new(), "go", Caps::UNBOUNDED, None)
                .unwrap()
        );
        assert!(!st.runs[&d].wake_queued);
        assert!(matches!(st.trees[&root].queue[0], Job::Resume(_)));
        assert_eq!(st.queued_bytes, 2);
        // A second follow-up joins that one.
        assert!(
            st.join_queued(root, d, SessionId::new(), "again", Caps::UNBOUNDED, None)
                .unwrap()
        );
        assert_eq!(st.trees[&root].queue.len(), 1);
    }

    #[test]
    fn a_follow_up_that_finds_its_delegate_running_is_held_not_dropped() {
        let root = SessionId::new();
        let mut st = State::default();
        let d = idle_delegate(&mut st, root);
        // Two jobs for one delegate (a wake behind a follow-up, or the other
        // way round): the second finds the slot taken.
        st.push_job(root, resume(d, "first"), false);
        st.push_job(root, resume(d, "second"), false);
        // One that came later is held already.
        st.hold_followup(d, root, "third", Caps::UNBOUNDED, None)
            .unwrap();
        assert_eq!(st.pump(root, 8, &reservation_issuer()).len(), 1);
        let (_, held, _) = st
            .take_followup(d)
            .expect("the second became a held follow-up");
        assert_eq!(held, "second\n\nthird");
        assert_eq!(st.queued_bytes, 0);
    }

    #[test]
    fn the_byte_budget_counts_every_queue_and_returns_to_zero() {
        let root = SessionId::new();
        let mut st = State::default();
        let d = idle_delegate(&mut st, root);
        let other = idle_delegate(&mut st, root);
        let me = SessionId::new();
        st.push_job(root, spawn_job(SessionId::new(), me, root, "abcd"), false);
        st.push_job(root, resume(other, "xy"), false);
        assert_eq!(st.queued_bytes, 6);
        // Merging into a queued prompt grows the queue and is budgeted too.
        let err = st
            .join_queued(root, other, me, "zzzz", Caps::budget(7), None)
            .unwrap_err();
        assert_eq!(err.code, "capacity_exceeded");
        assert_eq!(st.queued_bytes, 6, "refused: nothing changed");
        st.runs
            .get_mut(&d)
            .unwrap()
            .reserve_slot(&reservation_issuer());
        st.hold_followup(d, me, "hold", Caps::UNBOUNDED, None)
            .unwrap();
        assert_eq!(st.queued_bytes, 10);
        st.push_mail(
            me,
            Mail {
                authority: None,
                from: d,
                text: "mail".into(),
            },
            Caps::UNBOUNDED,
        )
        .unwrap();
        assert_eq!(st.queued_bytes, 14);
        // Over the budget: refused, nothing changes.
        let err = st
            .hold_followup(d, me, "more", Caps::budget(14), None)
            .unwrap_err();
        assert_eq!(err.code, "capacity_exceeded");
        assert!(
            st.push_mail(
                me,
                Mail {
                    authority: None,
                    from: d,
                    text: "z".into(),
                },
                Caps::budget(14)
            )
            .is_err()
        );
        assert_eq!(st.queued_bytes, 14);
        // Drain everything.
        assert!(st.take_queued(root, other).is_some());
        assert!(st.take_followup(d).is_some());
        assert_eq!(st.take_mail(me).len(), 1);
        let doomed = st.cancel_in(root, &HashMap::from([(me, true)]));
        assert_eq!(doomed.len(), 1, "the spawn of a stopped parent");
        assert_eq!(st.queued_bytes, 0);
        // Restoring taken mail puts it (and its bytes) back, in order.
        st.restore_mail(
            me,
            vec![
                Mail {
                    authority: None,
                    from: d,
                    text: "a".into(),
                },
                Mail {
                    authority: None,
                    from: d,
                    text: "b".into(),
                },
            ],
        );
        assert_eq!(st.queued_bytes, 2);
        assert_eq!(st.pop_mail(me).unwrap().text, "a");
        assert_eq!(st.pop_mail(me).unwrap().text, "b");
        assert_eq!((st.queued_bytes, st.mail.len()), (0, 0));
    }

    #[test]
    fn a_tree_stop_cancels_spawns_that_are_starting_under_the_stopped_sessions() {
        let root = SessionId::new();
        let mut st = State::default();
        let (under, elsewhere) = (SessionId::new(), SessionId::new());
        let (a, b) = (SessionId::new(), SessionId::new());
        for child in [a, b] {
            st.insert_run(Run::new(rec(child, root)));
        }
        let token = |st: &State, child| st.trees[&root].spawning[&child].cancel.clone();
        st.push_job(root, spawn_job(a, under, root, "p"), false);
        st.push_job(root, spawn_job(b, elsewhere, root, "p"), false);
        assert_eq!(st.pump(root, 8, &reservation_issuer()).len(), 2);
        let (ta, tb) = (token(&st, a), token(&st, b));
        st.note_intent(a, "launch_failed", true);
        assert_eq!(st.cancel_in(root, &HashMap::from([(under, true)])).len(), 0);
        assert!(ta.is_cancelled() && !tb.is_cancelled());
        assert_eq!(st.intents[&a].reason, "ancestor_stopped");
        assert!(st.intents[&a].silent);
        // Another tree's state is not looked at.
        let ts = token(&st, b);
        assert_eq!(
            st.cancel_in(SessionId::new(), &HashMap::from([(elsewhere, true)]))
                .len(),
            0
        );
        assert!(!ts.is_cancelled());
    }

    /// `stays` did not close: its work goes on, the start below it ends. `ends` waits no more. Its
    /// retry follows a text that the agent had, so nobody reads that the text was lost.
    #[test]
    fn a_tree_stop_keeps_the_work_of_a_session_that_did_not_close() {
        let (root, mut st) = (SessionId::new(), State::default());
        let (stays, ends) = (idle_delegate(&mut st, root), idle_delegate(&mut st, root));
        for parent in [stays, ends] {
            st.runs.get_mut(&parent).unwrap().wake_queued = true;
            st.push_job(root, Job::Wake { parent }, false);
        }
        st.push_job(root, spawn_job(SessionId::new(), stays, root, "p"), false);
        let mut retry = resume(ends, "again");
        if let Job::Resume(job) = &mut retry {
            job.retry = Some(RetryWait {
                capacity: None,
                id: Uuid::now_v7(),
                cancel: CancellationToken::new(),
                reopening: false,
            });
            job.authority = Some(QueuedAuthority {
                floor: PermissionMode::Ask,
                processes: crate::reach::HarnessProcesses::default(),
                senders: vec![(root, "sent before".into())],
                followups: Vec::new(),
            });
        }
        st.push_job(root, retry, false);
        st.waits_changed.clear();
        let doomed = st.cancel_in(root, &HashMap::from([(stays, false), (ends, true)]));
        assert_eq!((doomed.len(), st.trees[&root].queue.len()), (2, 1));
        assert_eq!(doomed.iter().flat_map(Job::senders).count(), 0);
        assert!(st.runs[&stays].wake_queued && !st.runs[&ends].wake_queued);
        assert_eq!(st.runs[&ends].rec.waiting_on, None);
        assert_eq!(st.waiting, BTreeSet::from([stays]));
        assert!(st.waits_changed.contains(&ends));
    }

    /// A held follow-up starts the next generation in the same run, before the next look.
    #[test]
    fn a_run_is_silent_only_in_the_generation_that_the_looks_saw() {
        let (child, mut st) = (SessionId::new(), State::default());
        st.insert_run(Run::new(rec(child, SessionId::new())));
        let run = st.runs.get_mut(&child).unwrap();
        run.silence = (Some((1, None)), u8::MAX);
        assert!(run.silent());
        st.index_wait(child);
        assert_eq!(st.waiting, BTreeSet::from([child]));
        st.runs.get_mut(&child).unwrap().rec.generation = 2;
        assert!(!st.runs[&child].silent());
        st.index_wait(child);
        assert_eq!(st.waiting.len(), 0);
    }

    #[test]
    fn delegates_are_never_pinned_but_top_level_sessions_are() {
        let root = SessionId::new();
        let mut st = State::default();
        let d = idle_delegate(&mut st, root);
        idle_delegate(&mut st, d);
        assert_eq!(st.pin_of(d), 0, "a waiting delegate may be parked");
        assert_eq!(st.pin_of(root), 1, "a user's tab stays");
        let now = Instant::now();
        let entry = |hold| NoticeEntry {
            unconfirmed_children: Vec::new(),
            child: SessionId::new(),
            generation: 1,
            status: DelegationStatus::Completed,
            title: "t".into(),
            reason: None,
            retried: false,
            timing: ReportTiming::Queued(Timestamp(0)),
            busy_steer_at: None,
            hold,
            told: None,
        };
        st.notices_of(d, now).add(entry(Hold::No), now);
        assert_eq!(st.pin_of(d), 0, "its notice resumes it instead");

        // A tab with only reports held for its person may be parked; news
        // (to be delivered as a turn) keeps it.
        let tab = SessionId::new();
        st.notices_of(tab, now).add(entry(Hold::ForPerson), now);
        assert_eq!(st.pin_of(tab), 0, "held reports survive parking");
        st.notices_of(tab, now).add(entry(Hold::No), now);
        assert_eq!(st.pin_of(tab), 1);
    }

    #[test]
    fn the_send_allowance_is_a_burst_that_refills_slowly_and_prunes_itself() {
        let caps = Caps::of(&AgentLimits::default());
        assert_eq!((caps.burst, caps.interval), (10, Duration::from_secs(3)));
        let refill = caps.interval;
        let mut st = State::default();
        let (a, b) = (SessionId::new(), SessionId::new());
        let t0 = Instant::now();
        for _ in 0..caps.burst {
            st.take_send_token(a, t0, caps).unwrap();
        }
        let wait = st.take_send_token(a, t0, caps).unwrap_err();
        assert_eq!(wait, refill);
        // Others are unaffected; time refills.
        st.take_send_token(b, t0, caps).unwrap();
        st.take_send_token(a, t0 + refill, caps).unwrap();
        assert!(st.take_send_token(a, t0 + refill, caps).is_err());
        // A long pause never banks more than a burst.
        let later = t0 + refill * 1000;
        for _ in 0..caps.burst {
            st.take_send_token(a, later, caps).unwrap();
        }
        assert!(st.take_send_token(a, later, caps).is_err());
        // Full buckets are dropped when the table fills up.
        for _ in 0..MAX_SENDERS {
            st.take_send_token(SessionId::new(), later, caps).unwrap();
        }
        st.take_send_token(SessionId::new(), later + refill * 1000, caps)
            .unwrap();
        assert!(st.senders.len() < 10, "{}", st.senders.len());
    }

    #[test]
    fn a_batching_window_too_long_for_the_clock_never_panics() {
        let mut st = State::default();
        let parent = SessionId::new();
        let now = Instant::now();
        let notices = st.notices_of(parent, now);
        assert_eq!(
            notices.deadline(Duration::MAX, Duration::from_secs(2)),
            now + Duration::from_secs(2),
            "the cap still bounds it"
        );
        assert_eq!(
            notices.deadline(Duration::from_secs(1), Duration::MAX),
            now + Duration::from_secs(1)
        );
        let _ = notices.deadline(Duration::MAX, Duration::MAX);
    }

    #[test]
    fn a_changed_allowance_applies_to_the_next_message() {
        let caps = Caps::of(&AgentLimits::default());
        let mut st = State::default();
        let a = SessionId::new();
        let t0 = Instant::now();
        for _ in 0..caps.burst {
            st.take_send_token(a, t0, caps).unwrap();
        }
        assert!(st.take_send_token(a, t0, caps).is_err());
        // A larger burst and a shorter interval: the credit already earned
        // counts against the new ones.
        let wider = Caps {
            burst: 20,
            interval: Duration::from_millis(100),
            ..caps
        };
        st.take_send_token(a, t0 + Duration::from_millis(100), wider)
            .unwrap();
        assert_eq!(
            st.take_send_token(a, t0 + Duration::from_millis(100), wider),
            Err(Duration::from_millis(100))
        );
    }

    #[test]
    fn the_message_and_prompt_caps_follow_the_limits() {
        let root = SessionId::new();
        let mut st = State::default();
        let d = idle_delegate(&mut st, root);
        let me = SessionId::new();
        let small = Caps {
            prompt: 8,
            mail: 1,
            ..Caps::UNBOUNDED
        };
        st.push_job(root, resume(d, "four"), false);
        // "four" + "\n\n" + "four" is 10 bytes: over a prompt of 8.
        let err = st
            .join_queued(root, d, me, "four", small, None)
            .unwrap_err();
        assert_eq!(err.code, "invalid_request");
        assert!(st.join_queued(root, d, me, "ab", small, None).unwrap());
        let mail = |text: &str| Mail {
            authority: None,
            from: d,
            text: text.into(),
        };
        st.push_mail(me, mail("one"), small).unwrap();
        let err = st.push_mail(me, mail("two"), small).unwrap_err();
        assert_eq!(err.code, "capacity_exceeded");
        assert!(
            err.message.contains("already has 1 messages"),
            "{}",
            err.message
        );
    }

    #[test]
    fn stop_reasons_expire() {
        let mut st = State::default();
        let (a, b) = (SessionId::new(), SessionId::new());
        st.note_intent(a, "stopped_by_parent", true);
        st.intents.get_mut(&a).unwrap().at = Instant::now()
            .checked_sub(INTENT_TTL + Duration::from_secs(1))
            .unwrap();
        st.note_intent(b, "stopped_by_parent", false);
        assert!(!st.intents.contains_key(&a), "swept by the next one");
        assert!(st.intents.contains_key(&b));
    }

    #[test]
    fn kids_count_up_and_down_without_leaking_entries() {
        let parent = SessionId::new();
        let mut st = State::default();
        let first = idle_delegate(&mut st, parent);
        assert_eq!(st.kids_of(parent), 1);
        let second = idle_delegate(&mut st, parent);
        assert_eq!(st.kids_of(parent), 2);
        st.remove_run(first);
        assert!(st.remove_run(first).is_none());
        assert_eq!(st.kids_of(parent), 1);
        let other = SessionId::new();
        st.insert_run(Run::new(rec(second, other)));
        assert_eq!(st.kids_of(parent), 0);
        assert_eq!(st.kids_of(other), 1);
        st.remove_run(second);
        assert_eq!(st.kids_of(parent), 0);
        assert_eq!(st.kids_of(other), 0);
        assert!(st.kids.is_empty());
    }

    /// A notice steered into a tab's turn and not echoed yet keeps the tab
    /// live: its turn end hands it back as news, for a notice turn.
    #[test]
    fn an_unechoed_steer_pins_its_tab() {
        let tab = SessionId::new();
        let mut st = State::default();
        let entry = NoticeEntry {
            unconfirmed_children: Vec::new(),
            child: SessionId::new(),
            generation: 1,
            status: DelegationStatus::Completed,
            title: "x".into(),
            reason: None,
            retried: false,
            timing: ReportTiming::Queued(Timestamp(0)),
            busy_steer_at: None,
            hold: Hold::No,
            told: None,
        };
        st.notices_of(tab, Instant::now())
            .steer_out(TurnId::new(), "x".into(), vec![entry]);
        assert_eq!(st.pin_of(tab), 1);
        assert!(
            st.notices
                .get_mut(&tab)
                .unwrap()
                .steer_echoed("x")
                .is_some()
        );
        assert_eq!(st.pin_of(tab), 0);
    }

    /// An echo confirms the steer that sent its text, not the oldest one;
    /// a turn end hands back only what was steered into that turn.
    #[test]
    fn steers_are_confirmed_by_their_own_echo_and_handed_back_by_their_turn() {
        let t0 = Instant::now();
        let mut n = Notices::new(t0, State::default().new_life());
        let entry = |child| NoticeEntry {
            unconfirmed_children: Vec::new(),
            child,
            generation: 1,
            status: DelegationStatus::Completed,
            title: "x".into(),
            reason: None,
            retried: false,
            timing: ReportTiming::Queued(Timestamp(0)),
            busy_steer_at: None,
            hold: Hold::No,
            told: None,
        };
        let (a, b, c) = (SessionId::new(), SessionId::new(), SessionId::new());
        let (t1, t2) = (TurnId::new(), TurnId::new());
        n.steer_out(t1, "about a".into(), vec![entry(a)]);
        n.steer_out(t1, "about b".into(), vec![entry(b)]);
        n.steer_out(t2, "about c".into(), vec![entry(c)]);
        assert!(n.is_empty() && !n.is_idle());

        assert_eq!(n.steer_echoed("other text"), None);
        let echoed = n.steer_echoed("about b\n").expect("b's echo");
        assert_eq!(echoed[0].child, b);

        n.unsteer(Some(t1));
        let back: Vec<SessionId> = n.entries().iter().map(|e| e.child).collect();
        assert_eq!(back, [a], "only t1's unechoed steer");
        assert_eq!(n.steer_echoed("about c").map(|e| e[0].child), Some(c));
        assert!(n.steer_echoed("about a").is_none());
    }

    #[test]
    fn notice_batches_wait_for_quiet_but_not_past_the_cap() {
        let t0 = Instant::now();
        let mut n = Notices::new(t0, State::default().new_life());
        let entry = |g| NoticeEntry {
            unconfirmed_children: Vec::new(),
            child: SessionId::new(),
            generation: g,
            status: DelegationStatus::Completed,
            title: "x".into(),
            reason: None,
            retried: false,
            timing: ReportTiming::Queued(Timestamp(0)),
            busy_steer_at: None,
            hold: Hold::No,
            told: None,
        };
        n.add(entry(1), t0);
        let quiet = Duration::from_millis(750);
        let cap = Duration::from_millis(2500);
        assert_eq!(n.deadline(quiet, cap), t0 + quiet);
        n.add(entry(1), t0 + Duration::from_millis(700));
        assert_eq!(n.deadline(quiet, cap), t0 + Duration::from_millis(1450));
        n.add(entry(1), t0 + Duration::from_millis(2400));
        assert_eq!(n.deadline(quiet, cap), t0 + cap, "capped");
        // Re-adding the same (child, generation) is idempotent.
        let again = n.entries[0].clone();
        n.add(again, t0 + Duration::from_millis(2401));
        assert_eq!(n.entries.len(), 3);
        let taken = n.take();
        assert!(n.is_empty());
        n.restore(taken.clone());
        assert_eq!(n.entries(), taken.as_slice());
        // Indexed again: re-adding is still idempotent.
        n.add(taken[0].clone(), t0 + Duration::from_millis(2402));
        assert_eq!(n.entries().len(), 3);
    }

    #[test]
    fn a_report_is_listed_once_however_its_copies_meet() {
        let t0 = Instant::now();
        let entry = |hold| NoticeEntry {
            unconfirmed_children: Vec::new(),
            child: SessionId::new(),
            generation: 1,
            status: DelegationStatus::Completed,
            title: "x".into(),
            reason: None,
            retried: false,
            timing: ReportTiming::Queued(Timestamp(0)),
            busy_steer_at: None,
            hold,
            told: None,
        };
        let mut st = State::default();
        let parent = SessionId::new();
        // Queued as news before the parent went away, then loaded again by
        // its reopen: one entry, held for the person.
        let queued = entry(Hold::No);
        let n = st.notices_of(parent, t0);
        n.add(queued.clone(), t0);
        assert!(n.has_news());
        let fresh = entry(Hold::ForPerson);
        n.hold_loaded([queued.clone(), fresh.clone()], t0);
        assert_eq!(n.entries().len(), 2);
        assert!(n.entries().iter().all(|e| e.hold == Hold::ForPerson));
        assert!(!n.has_news(), "the late timer must not deliver it alone");

        // A delivery hands back a copy of what is queued again meanwhile:
        // kept once, held if either copy is.
        let taken = vec![NoticeEntry {
            hold: Hold::No,
            told: None,
            ..fresh.clone()
        }];
        n.restore(taken);
        assert_eq!(n.entries().len(), 2);
        assert!(!n.has_news());

        // What settles during a reopen is news once it is over.
        let during = entry(Hold::UntilOpen);
        n.add(during.clone(), t0);
        n.hold_loaded([during.clone()], t0);
        assert!(!n.has_news(), "loaded again: still until open");
        assert!(n.opened(None));
        assert!(n.has_news());
        assert!(!n.opened(None), "nothing left to open");

        // A delivery of an earlier life went out after all: its reports
        // leave the reloaded batch.
        n.forget(&[queued]);
        assert_eq!(n.entries().len(), 2);

        // Reopening a parked parent holds its news.
        n.hold_all();
        assert!(!n.has_news());

        // Every batch gets its own life.
        let other = SessionId::new();
        let a = st.notices_of(parent, t0).life;
        let b = st.notices_of(other, t0).life;
        assert_ne!(a, b);
        assert!(st.notices_in(parent, a).is_some());
        assert!(st.notices_in(parent, b).is_none());
    }

    #[test]
    fn a_report_delivered_during_a_paged_load_is_not_loaded_back() {
        let t0 = Instant::now();
        let entry = || NoticeEntry {
            unconfirmed_children: Vec::new(),
            child: SessionId::new(),
            generation: 1,
            status: DelegationStatus::Completed,
            title: "x".into(),
            reason: None,
            retried: false,
            timing: ReportTiming::Queued(Timestamp(0)),
            busy_steer_at: None,
            hold: Hold::ForPerson,
            told: None,
        };
        let mut st = State::default();
        let parent = SessionId::new();
        let n = st.notices_of(parent, t0);
        n.begin_load();
        assert!(n.loading());
        // The first page, delivered at once to a waiting delegate.
        let (a, b) = (entry(), entry());
        n.hold_loaded([a.clone()], t0);
        let taken = n.take();
        n.delivered(&taken);
        // A later page still has it (its delivered mark is not written yet).
        n.hold_loaded([a, b.clone()], t0);
        assert_eq!(n.entries(), [b].as_slice());
        // After the load nothing is remembered.
        n.end_load();
        assert!(!n.loading());
        n.delivered(&taken);
        n.hold_loaded(taken, t0);
        assert_eq!(n.entries().len(), 2);
    }
}
