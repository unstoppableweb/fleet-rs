//! Session summary fields kept by the GUI, and per-parent counters.

use std::path::PathBuf;

use compact_str::CompactString;
use fleet_core::background::BackgroundTask;
use fleet_core::event::TurnOutcome;
use fleet_core::handoff::{Handoff, PendingHandoff};
use fleet_core::model::{HarnessRef, Interruption, PermissionMode, Session, SessionState};
use fleet_core::{EndpointId, ProjectId, SessionId, Timestamp, WorktreeId};

/// Coarse session state, for colours, badges and counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StateKind {
    /// Process being established.
    Starting,
    /// Ready for input.
    Idle,
    /// A turn is running.
    Running,
    /// A turn is blocked on a decision.
    AwaitingApproval,
    /// Process released; resumable.
    Parked,
    /// Ended normally.
    Stopped,
    /// Ended abnormally.
    Failed,
}

impl StateKind {
    /// The kind of `state`.
    #[must_use]
    pub const fn of(state: &SessionState) -> Self {
        match state {
            SessionState::Starting => Self::Starting,
            SessionState::Idle => Self::Idle,
            SessionState::Running { .. } => Self::Running,
            SessionState::AwaitingApproval { .. } => Self::AwaitingApproval,
            SessionState::Parked => Self::Parked,
            SessionState::Stopped => Self::Stopped,
            SessionState::Failed { .. } => Self::Failed,
        }
    }

    /// Whether the session is over (stopped or failed).
    #[must_use]
    pub const fn is_ended(self) -> bool {
        matches!(self, Self::Stopped | Self::Failed)
    }

    /// Short human label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Idle => "idle",
            Self::Running => "running",
            Self::AwaitingApproval => "awaiting approval",
            Self::Parked => "parked",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        }
    }
}

/// Sort key of a session among its siblings: `(tab_order, id)`.
pub type OrderKey = (i64, SessionId);

/// Where a session hangs in the sidebar tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// Nested under the session that delegated it, which works in the same
    /// place (a subagent; never a tab).
    Parent(SessionId),
    /// Listed under a worktree: a top-level session (a tab), or a delegate
    /// working there while its parent is elsewhere (not a tab).
    Worktree(WorktreeId),
    /// Directly under a project (no worktree).
    Project(ProjectId),
    /// Under the synthetic "unassigned" group.
    Unassigned,
}

/// The summary fields of a session; everything the sidebar and the detail
/// panel need, without the resume handle or transcript.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionRow {
    /// Identity.
    pub id: SessionId,
    /// Delegating parent, if a subagent.
    pub parent: Option<SessionId>,
    /// Top of its delegation tree (itself for a top-level session).
    pub root: SessionId,
    /// Depth in the delegation tree.
    pub depth: u16,
    /// Owning project.
    pub project: Option<ProjectId>,
    /// Worktree the session works in.
    pub worktree: Option<WorktreeId>,
    /// Working directory.
    pub cwd: PathBuf,
    /// Harness driving the session.
    pub harness: HarnessRef,
    /// Requested model.
    pub model: Option<CompactString>,
    /// Requested reasoning effort.
    pub reasoning_effort: Option<CompactString>,
    /// Requested inference speed.
    pub speed: fleet_core::SessionSpeed,
    /// Autonomy level.
    pub permission_mode: PermissionMode,
    /// The session's current endpoint profile (`Session.endpoint`); none for
    /// the harness's own sign-in.
    pub endpoint: Option<EndpointId>,
    /// Explicit or unknown native sign-in intent stays native during handoff.
    pub native_sign_in: bool,
    /// Display title.
    pub title: CompactString,
    /// Lifecycle state.
    pub state: SessionState,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last activity.
    pub last_active_at: Timestamp,
    /// Position among the worktree's tabs (`Session.tab_order`).
    pub tab_order: i64,
    /// Closed tab: kept in the model, hidden from tabs and the sidebar
    /// (`Session.hidden`).
    pub hidden: bool,
    /// Pinned to the sidebar's pinned section (`Session.pinned`).
    pub pinned: bool,
    /// Focus Mode is on (`Session.focus`): the history shows only the
    /// person's own messages and the agent's focused responses.
    pub focus: bool,
    /// The live agent's background work (`Session.background`): shell jobs and
    /// background subagents it started and is waiting on.
    pub background: Vec<BackgroundTask>,
    /// A queued harness change and the earlier conversations it can resume.
    pub handoff: Option<Box<Handoff>>,
    /// The daemon recorded a native conversation id (`Session.native.id`):
    /// without one a stopped session has nothing to resume.
    pub has_native: bool,
    /// A hash of the native conversation id (0 without one): it changes when
    /// the session moves to another native thread, without keeping the id.
    pub native_key: u64,
    /// A turn of the session has ended (`Session.last_turn`): there is a
    /// conversation to fork. False while a turn runs, and on rows from
    /// before the daemon recorded turn outcomes.
    pub has_history: bool,
    /// A plan the agent proposed waits for the person
    /// (`Session.pending_plan`): the session needs them though no turn is
    /// blocked.
    pub awaits_plan: bool,
    pub unanswered_plan: Option<fleet_core::RequestId>,
    /// The session's last turn failed or stopped at a limit
    /// (`Session.last_turn`): it is idle, but not because it finished its work.
    pub last_turn_failed: bool,
    /// What the last turn showed of the agent's sign-in, and when it ended
    /// (completed: accepted; refused with fleet's auth text: needed); for
    /// the Antigravity sign-in row, which keeps it once seen.
    pub last_turn_sign_in: Option<(Timestamp, super::AgentSignIn)>,
    /// A daemon shutdown cut it off and nothing has resumed or dismissed it
    /// yet (`Session.interrupted`).
    pub interrupted: Option<Box<Interruption>>,
    /// The delegate shows no sign of work for hours (`Delegation.silent`): the delegation says it,
    /// not the session, so [`super::Model`] keeps it while the state stays.
    pub silent: bool,
}

impl From<Session> for SessionRow {
    fn from(s: Session) -> Self {
        let last_turn_sign_in = s
            .last_turn
            .as_ref()
            .and_then(|l| Some((l.ended_at, super::harnesses::turn_sign_in(&l.outcome)?)));
        Self {
            id: s.id,
            parent: s.parent,
            root: s.root,
            depth: s.depth,
            project: s.project_id,
            worktree: s.worktree_id,
            cwd: s.cwd,
            harness: s.harness,
            model: s.model,
            reasoning_effort: s.reasoning_effort,
            speed: s.speed,
            permission_mode: s.permission_mode,
            endpoint: s.endpoint,
            native_sign_in: s.native_sign_in != Some(false),
            title: s.title,
            state: s.state,
            created_at: s.created_at,
            last_active_at: s.last_active_at,
            tab_order: s.tab_order,
            hidden: s.hidden,
            pinned: s.pinned,
            focus: s.focus,
            background: s.background,
            handoff: s.handoff,
            has_native: s.native.id.is_some(),
            native_key: s
                .native
                .id
                .as_deref()
                .map_or(0, crate::transcript::text::hash_of),
            has_history: s.last_turn.is_some(),
            awaits_plan: s.pending_plan.is_some(),
            unanswered_plan: s
                .pending_plan
                .filter(|plan| plan.implementing.is_none() && plan.claim.is_none())
                .map(|plan| plan.request),
            last_turn_failed: s
                .last_turn
                .is_some_and(|l| l.outcome.is_abnormal() && l.outcome != TurnOutcome::Interrupted),
            last_turn_sign_in,
            interrupted: s.interrupted,
            silent: false,
        }
    }
}

/// What a request to turn Focus Mode on was about, taken when it is sent: the
/// session's harness and native thread, and the connection it went out on.
/// The daemon's answer to it says nothing about another route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FocusRoute {
    harness: HarnessRef,
    native_key: u64,
    /// The app state's connection count when the request was sent.
    pub conn: u64,
}

impl FocusRoute {
    /// The route of the session in `row`, on connection `conn`.
    #[must_use]
    pub fn of(row: &SessionRow, conn: u64) -> Self {
        Self {
            harness: row.harness.clone(),
            native_key: row.native_key,
            conn,
        }
    }

    /// Whether a refusal on this route still holds for the session now in
    /// `row`: the session is there, Focus Mode is still off, and its harness
    /// and native thread are the ones the daemon refused (another may be able
    /// to use the tool).
    #[must_use]
    pub fn holds(&self, row: Option<&SessionRow>) -> bool {
        row.is_some_and(|row| {
            !row.focus && row.harness == self.harness && row.native_key == self.native_key
        })
    }
}

/// A daemon refusal of Focus Mode, and the route it was about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FocusRefusal {
    /// The daemon's reason.
    pub reason: String,
    /// The route the refused request was about.
    pub route: FocusRoute,
}

impl SessionRow {
    /// The requested harness change, if it has not applied yet.
    pub(crate) fn pending_handoff(&self) -> Option<&PendingHandoff> {
        self.handoff.as_deref()?.pending.as_ref()
    }

    /// Whether the agent has background work running.
    #[must_use]
    pub fn has_background(&self) -> bool {
        !self.background.is_empty()
    }

    /// Whether the session is doing, or about to do, something on its own:
    /// starting, running a turn, blocked on an approval, or holding background
    /// work. Idle, parked, stopped and failed sessions with nothing in the
    /// background are not. A tree with no busy session is "fully idle" (see the
    /// auto-collapse section of the [`model`](super) docs).
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.has_background()
            || matches!(
                self.kind(),
                StateKind::Starting | StateKind::Running | StateKind::AwaitingApproval
            )
    }

    /// Whether the session counts as an idle agent: idle, parked, stopped or
    /// failed, with no background work. Starting, running, awaiting approval
    /// and waiting on background work are not. A failed session is one, as in
    /// the auto-collapse of a fully idle tree: it is not doing anything, and
    /// the "Idle Agents" row it folds into flags it so it is still seen.
    #[must_use]
    pub fn is_idle_agent(&self) -> bool {
        !self.is_busy()
    }

    /// Not blocked on an approval, yet waiting on the person: a proposed
    /// plan nobody answered (idle, parked or stopped). It needs them like a
    /// blocked session does (the `NeedsYou` glyph, the attention count).
    #[must_use]
    pub const fn needs_plan_answer(&self) -> bool {
        fleet_core::model::plan_needs_answer(self.awaits_plan, &self.state)
    }

    /// This session needs an answer, independent of its delegates.
    #[must_use]
    pub const fn needs_you(&self) -> bool {
        matches!(self.kind(), StateKind::AwaitingApproval) || self.needs_plan_answer()
    }

    /// Whether the session is failed, or idle after a turn that stopped early:
    /// what the sidebar's "Idle Agents" row flags so a failure folded into it
    /// is still seen.
    #[must_use]
    pub fn is_failed(&self) -> bool {
        self.kind() == StateKind::Failed || self.is_idle_after_failure()
    }

    /// Idle, and the last turn failed or stopped at a limit. Background work
    /// does not count: a session that still has some is `Waiting`, which wins.
    #[must_use]
    pub fn is_idle_after_failure(&self) -> bool {
        self.kind() == StateKind::Idle && self.last_turn_failed && !self.has_background()
    }

    /// Coarse state.
    #[must_use]
    pub const fn kind(&self) -> StateKind {
        StateKind::of(&self.state)
    }

    /// Where the session works, whatever its parent: its worktree, else its
    /// project, else "Other Sessions". Never [`Placement::Parent`]; whether a
    /// delegate nests under its parent is the model's call
    /// (`Model::elsewhere_parent`).
    #[must_use]
    pub const fn own_place(&self) -> Placement {
        match (self.worktree, self.project) {
            (Some(w), _) => Placement::Worktree(w),
            (None, Some(p)) => Placement::Project(p),
            (None, None) => Placement::Unassigned,
        }
    }

    /// Ordering among siblings.
    #[must_use]
    pub const fn order_key(&self) -> OrderKey {
        (self.tab_order, self.id)
    }
}

/// Session counters of one parent (or of everything).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    /// All sessions.
    pub total: u32,
    /// Sessions holding a live harness process.
    pub live: u32,
    /// Sessions with a running turn.
    pub running: u32,
    /// Sessions that need the user: blocked on an approval, or holding a
    /// proposed plan to review (`SessionRow::needs_plan_answer`).
    pub attention: u32,
    /// Sessions blocked on an approval: a turn is in flight, waiting. Unlike
    /// `attention`, a plan to review is not one (its turn is over).
    pub blocked: u32,
    /// Sessions whose agent has background work running, whatever else they
    /// are doing.
    pub background: u32,
}

impl Counts {
    /// The contribution of one session in `state`.
    #[must_use]
    pub fn of(state: &SessionState) -> Self {
        let blocked = u32::from(matches!(state, SessionState::AwaitingApproval { .. }));
        Self {
            total: 1,
            live: u32::from(state.is_live()),
            running: u32::from(matches!(state, SessionState::Running { .. })),
            attention: blocked,
            blocked,
            background: 0,
        }
    }

    /// Sessions in the middle of a turn: running, or blocked on an approval.
    /// What a daemon restart would cut off; a plan waiting for review is not
    /// one.
    #[must_use]
    pub const fn turns_in_flight(&self) -> u32 {
        self.running + self.blocked
    }

    /// The contribution of one session row.
    #[must_use]
    pub fn of_row(row: &SessionRow) -> Self {
        let state = Self::of(&row.state);
        Self {
            background: u32::from(row.has_background()),
            attention: u32::from(row.needs_you()),
            ..state
        }
    }

    pub(crate) const fn add(&mut self, o: Self) {
        self.total += o.total;
        self.live += o.live;
        self.running += o.running;
        self.attention += o.attention;
        self.blocked += o.blocked;
        self.background += o.background;
    }

    pub(crate) const fn sub(&mut self, o: Self) {
        self.total = self.total.saturating_sub(o.total);
        self.live = self.live.saturating_sub(o.live);
        self.running = self.running.saturating_sub(o.running);
        self.attention = self.attention.saturating_sub(o.attention);
        self.blocked = self.blocked.saturating_sub(o.blocked);
        self.background = self.background.saturating_sub(o.background);
    }

    /// Whether every counter is zero.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.total == 0
    }
}
