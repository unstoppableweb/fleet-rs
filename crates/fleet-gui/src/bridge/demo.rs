//! Demo mode: a synthetic fleet and a synthetic event stream, no daemon.
//!
//! The generator plays the daemon's role: it owns "the truth" (full
//! `Session`/`Worktree` values), emits the same `EventBody`s a real daemon
//! would, and feeds them through the same mailbox as the live pump, so the
//! whole UI path (batching, apply, flatten, render) is exercised.

use std::sync::Arc;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::event::EventKind;
use fleet_core::model::{
    DiffStats, HarnessKind, HarnessRef, LineDelta, NativeRef, PermissionMode, Project,
    ProjectSource, ProjectState, Session, SessionState, Worktree, WorktreeState, WorktreeStatus,
};
use fleet_core::order::{Place, plan_move};
use fleet_core::pull_request::{
    ChecksState, MergeQueueEntry, MergeQueuePhase, PullRequest, PullRequestState,
};
use fleet_core::{ProjectId, SessionEvent, SessionId, Slug, Timestamp, TurnId, WorktreeId};
use fleet_protocol::StopScope;
use fleet_protocol::{
    DaemonCounters, DaemonStatus, Epoch, EventBody, GithubAuth, GithubStatus, RateLimit,
    WorktreeEntry, handshake::DaemonInfo,
};
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, interval};

use fleet_client::BuildMatch;

use super::demo_catalog;
use super::demo_import;
use super::demo_plugins::DemoPlugins;
use super::demo_session::{self, Msg, older_page};
use super::wanted::OpenSlot;
use super::{Action, Command, ConnState, DaemonSummary, Inbox, Mailbox, Update};
use crate::transcript::TranscriptUpdate;

use crate::model::{ExpandDefaults, IdMap, Model, SessionRow, Snapshot};

const SESSIONS_PER_WORKTREE: usize = 10;
const WORKTREES_PER_PROJECT: usize = 20;
/// Generator tick; events per tick = rate * tick.
const TICK: Duration = Duration::from_millis(5);
const STATUS_EVERY: Duration = Duration::from_secs(2);

/// Demo parameters.
#[derive(Debug, Clone, Copy)]
pub(super) struct Config {
    /// Target number of sessions.
    pub(super) sessions: usize,
    /// Synthetic events per second.
    pub(super) events_per_sec: u32,
}

/// A step of a demo project's preparation, sent back to the run loop by the
/// timer task that plays the daemon's clone.
#[derive(Debug, Clone, Copy)]
enum DemoStage {
    Cloning,
    Done(bool),
}

/// Plays a clone for demo project `id`: queued, cloning, then done (`ok`, or
/// failed).
fn play_prepare(tx: mpsc::UnboundedSender<(ProjectId, DemoStage)>, id: ProjectId, ok: bool) {
    tokio::spawn(async move {
        tokio::time::sleep(demo_catalog::QUEUED_FOR).await;
        let _ = tx.send((id, DemoStage::Cloning));
        tokio::time::sleep(demo_catalog::CLONES_FOR).await;
        let _ = tx.send((id, DemoStage::Done(ok)));
    });
}

/// The identity shown in the status bar in demo mode.
#[must_use]
pub fn demo_daemon_summary() -> DaemonSummary {
    // One start time per process, so the demo daemon is the same daemon on
    // every call (the account-change toast keys its baseline on it).
    static STARTED_AT: std::sync::OnceLock<Timestamp> = std::sync::OnceLock::new();
    DaemonSummary {
        pid: 0,
        version: "demo".into(),
        started_at: *STARTED_AT.get_or_init(Timestamp::now),
        build: BuildMatch::Same,
        reorder: true,
        pins: true,
        fork: true,
        dismiss_plan: true,
        created_by: true,
        created_by_session: true,
        focus: true,
        panel: false,
        connection: 0,
        session_endpoint: true,
        usage_limited: true,
        canopy_telemetry: true,
        canopy_ingest: true,
        canopy_web: true,
        mcp: crate::model::McpFeatures {
            catalog: true,
            selection: true,
            oauth: true,
        },
    }
}

/// Small xorshift64* generator; deterministic and dependency-free.
#[derive(Debug, Clone)]
struct Rng(u64);

impl Rng {
    const fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// Uniform in `0..n` (`n > 0`).
    fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % (n as u64)).unwrap_or(0)
    }
}

const WORDS: &[&str] = &[
    "cache", "parser", "auth", "retry", "schema", "lint", "queue", "index", "render", "bridge",
    "daemon", "stream", "config", "deploy", "flaky", "metrics",
];
const VERBS: &[&str] = &[
    "Fix",
    "Refactor",
    "Add",
    "Investigate",
    "Speed up",
    "Document",
    "Migrate",
    "Review",
];

/// A synthetic fleet that evolves by emitting events.
#[derive(Debug)]
pub struct DemoWorld {
    rng: Rng,
    projects: Vec<Project>,
    worktrees: Vec<Worktree>,
    statuses: Vec<WorktreeStatus>,
    sessions: Vec<Session>,
    dead_worktrees: Vec<WorktreeId>,
    /// Worktrees created after the initial snapshot (candidates for removal).
    added_worktrees: Vec<usize>,
    seq: u64,
    /// Events emitted since the start (the synthetic `events_published`).
    pub published: u64,
    /// When the synthetic daemon started (fixed, as a real daemon's is).
    started_at: Timestamp,
}

impl DemoWorld {
    /// A fleet of about `target_sessions` sessions: 10 per worktree, 20
    /// worktrees per project.
    #[must_use]
    pub fn new(target_sessions: usize) -> Self {
        let target = target_sessions.max(1);
        let n_worktrees = target.div_ceil(SESSIONS_PER_WORKTREE);
        let n_projects = n_worktrees.div_ceil(WORKTREES_PER_PROJECT);
        let mut world = Self {
            rng: Rng(0x9e37_79b9_7f4a_7c15),
            projects: Vec::with_capacity(n_projects),
            worktrees: Vec::with_capacity(n_worktrees),
            statuses: Vec::with_capacity(n_worktrees),
            sessions: Vec::with_capacity(target),
            dead_worktrees: Vec::new(),
            added_worktrees: Vec::new(),
            seq: 0,
            published: 0,
            started_at: Timestamp::now(),
        };
        for i in 0..n_projects {
            world.projects.push(make_project(i));
        }
        let mut made = 0;
        'outer: for p in 0..n_projects {
            for _ in 0..WORKTREES_PER_PROJECT {
                if made >= target {
                    break 'outer;
                }
                let wi = world.new_worktree(p);
                let first = world.sessions.len();
                for j in 0..SESSIONS_PER_WORKTREE {
                    if made >= target {
                        break;
                    }
                    // One in seven is a subagent of the worktree's first
                    // session; the rest are top-level tabs.
                    let parent = (j % 7 == 6).then_some(first);
                    world.new_session(wi, parent);
                    made += 1;
                }
            }
        }
        // Spread the initial state instead of everything being idle.
        for s in &mut world.sessions {
            s.state = random_state(&mut world.rng);
        }
        world
    }

    /// Every session of the fleet, as the daemon holds them.
    #[must_use]
    pub fn sessions(&self) -> &[Session] {
        &self.sessions
    }

    /// The whole fleet as a listing.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            projects: self.projects.clone(),
            worktrees: self
                .worktrees
                .iter()
                .zip(&self.statuses)
                .enumerate()
                .filter(|(_, (w, _))| !self.dead_worktrees.contains(&w.id))
                .map(|(index, (w, s))| WorktreeEntry {
                    worktree: w.clone(),
                    status: Some(s.clone()),
                    pull_request: demo_pull_request(index, self.started_at),
                    diff_provenance: None,
                })
                .collect(),
            sessions: self
                .sessions
                .iter()
                .filter(|s| {
                    s.worktree_id
                        .is_none_or(|w| !self.dead_worktrees.contains(&w))
                })
                .cloned()
                .map(SessionRow::from)
                .collect(),
        }
    }

    /// `(projects, worktrees, sessions)` currently alive.
    #[must_use]
    pub fn sizes(&self) -> (usize, usize, usize) {
        (
            self.projects.len(),
            self.worktrees.len() - self.dead_worktrees.len(),
            self.sessions.len(),
        )
    }

    fn new_worktree(&mut self, project: usize) -> usize {
        let p = &self.projects[project];
        let n = self.worktrees.len();
        let word = WORDS[self.rng.below(WORDS.len())];
        let w = Worktree {
            pinned: false,
            base_branch: None,
            rank: None,
            id: WorktreeId::new(),
            project_id: p.id,
            slug: Slug::generate(),
            branch: CompactString::from(format!("feat/{word}-{n}")),
            base_ref: "main".into(),
            path: format!("/work/{}/wt-{n}", p.slug.as_str()).into(),
            state: WorktreeState::Ready,
            created_at: Timestamp::now(),
            origin: fleet_core::model::WorktreeOrigin::Owned,
            label: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        };
        self.worktrees.push(w);
        let status = random_status(&mut self.rng);
        self.statuses.push(status);
        n
    }

    fn new_session(&mut self, worktree: usize, parent: Option<usize>) -> usize {
        let w = &self.worktrees[worktree];
        let id = SessionId::new();
        let (parent_id, root, depth) = match parent.and_then(|i| self.sessions.get(i)) {
            Some(p) => (Some(p.id), p.root, p.depth + 1),
            None => (None, id, 0),
        };
        let n = self.sessions.len();
        let kind = match n % 4 {
            0 => HarnessKind::Claude,
            1 => HarnessKind::Codex,
            2 => HarnessKind::Acp,
            _ => HarnessKind::Fake,
        };
        let verb = VERBS[self.rng.below(VERBS.len())];
        let word = WORDS[self.rng.below(WORDS.len())];
        let now = Timestamp::now();
        self.sessions.push(Session {
            pinned: false,
            background: Vec::new(),
            pending_plan: None,
            mode_before_plan: None,
            authorized_mode: None,
            model_hold: None,
            model_choice: None,
            handoff: None,
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: None,
            native_sign_in: None,
            id,
            parent: parent_id,
            root,
            depth,
            project_id: Some(w.project_id),
            worktree_id: Some(w.id),
            cwd: w.path.clone(),
            harness: HarnessRef::new(kind),
            model: Some("demo-model".into()),
            reasoning_effort: None,
            speed: fleet_core::SessionSpeed::Normal,
            permission_mode: PermissionMode::Ask,
            endpoint: super::demo_endpoints::endpoint_for(kind, n),
            title: CompactString::from(format!("{verb} {word} #{n}")),
            state: SessionState::Idle,
            native: NativeRef {
                id: Some(format!("demo-{id}")),
                extra: serde_json::Value::Null,
            },
            created_at: now,
            last_active_at: now,
            // Creation order, so tabs open left to right even when many
            // sessions share a millisecond.
            tab_order: i64::try_from(n).unwrap_or(i64::MAX),
            hidden: false,
            last_turn: None,
            interrupted: None,
            checkout: None,
            open_questions: 0,
            focus: false,
        });
        n
    }

    fn pick_session(&mut self) -> Option<usize> {
        for _ in 0..4 {
            let i = self.rng.below(self.sessions.len().max(1));
            let s = self.sessions.get(i)?;
            if s.worktree_id
                .is_none_or(|w| !self.dead_worktrees.contains(&w))
            {
                return Some(i);
            }
        }
        None
    }

    /// Appends `n` events to `out`: mostly state flips and status changes, a
    /// few structural changes.
    pub fn step(&mut self, n: usize, out: &mut Vec<EventBody>) {
        for _ in 0..n {
            let roll = self.rng.below(100);
            let body = match roll {
                0..70 => self.flip_state(),
                70..82 => self.touch_session(),
                82..97 => self.change_status(),
                _ => self.structural(),
            };
            if let Some(body) = body {
                self.published += 1;
                out.push(body);
            }
        }
    }

    fn flip_state(&mut self) -> Option<EventBody> {
        let i = self.pick_session()?;
        let state = random_state(&mut self.rng);
        self.seq += 1;
        let s = &mut self.sessions[i];
        s.state = state.clone();
        Some(EventBody::Session {
            project: s.project_id,
            event: SessionEvent {
                session: s.id,
                seq: self.seq,
                at: Timestamp::now(),
                kind: EventKind::State { state },
            },
        })
    }

    fn touch_session(&mut self) -> Option<EventBody> {
        let i = self.pick_session()?;
        let word = WORDS[self.rng.below(WORDS.len())];
        let s = &mut self.sessions[i];
        s.title = CompactString::from(format!("{word} #{i} ({})", self.seq));
        s.last_active_at = Timestamp::now();
        Some(EventBody::SessionUpserted(s.clone()))
    }

    fn change_status(&mut self) -> Option<EventBody> {
        let i = self.rng.below(self.worktrees.len().max(1));
        let w = self.worktrees.get(i)?;
        if self.dead_worktrees.contains(&w.id) {
            return None;
        }
        let status = random_status(&mut self.rng);
        self.statuses[i] = status.clone();
        Some(EventBody::WorktreeStatus {
            id: w.id,
            project: w.project_id,
            status,
        })
    }

    fn structural(&mut self) -> Option<EventBody> {
        match self.rng.below(5) {
            0..3 => {
                let wi = self.rng.below(self.worktrees.len().max(1));
                if self.dead_worktrees.contains(&self.worktrees.get(wi)?.id) {
                    return None;
                }
                let si = self.new_session(wi, None);
                Some(EventBody::SessionUpserted(self.sessions[si].clone()))
            }
            3 => {
                let p = self.rng.below(self.projects.len().max(1));
                if p >= self.projects.len() {
                    return None;
                }
                let wi = self.new_worktree(p);
                self.added_worktrees.push(wi);
                Some(EventBody::WorktreeUpserted(self.worktrees[wi].clone()))
            }
            _ => {
                let at = self.rng.below(self.added_worktrees.len().max(1));
                if at >= self.added_worktrees.len() {
                    return None;
                }
                let wi = self.added_worktrees.swap_remove(at);
                let w = &self.worktrees[wi];
                self.dead_worktrees.push(w.id);
                Some(EventBody::WorktreeRemoved {
                    id: w.id,
                    project: w.project_id,
                })
            }
        }
    }

    /// Creates a top-level session (a new tab) in the worktree with this id,
    /// as `create_session` would; returns its upsert event.
    pub fn create_session(
        &mut self,
        worktree: WorktreeId,
        harness: HarnessRef,
        model: Option<CompactString>,
        reasoning_effort: Option<CompactString>,
    ) -> Option<EventBody> {
        let wi = self.worktrees.iter().position(|w| w.id == worktree)?;
        if self.dead_worktrees.contains(&worktree) {
            return None;
        }
        let si = self.new_session(wi, None);
        self.sessions[si].harness = harness;
        self.sessions[si].model = model;
        self.sessions[si].reasoning_effort = reasoning_effort;
        self.sessions[si].title = "New session".into();
        self.published += 1;
        Some(EventBody::SessionUpserted(self.sessions[si].clone()))
    }

    fn session_index(&self, id: SessionId) -> Option<usize> {
        self.sessions.iter().position(|s| s.id == id)
    }

    /// The state of session `id`.
    #[must_use]
    pub fn session_state(&self, id: SessionId) -> Option<&SessionState> {
        self.session_index(id).map(|i| &self.sessions[i].state)
    }

    /// The endpoint profile session `id` was routed through, if any.
    #[must_use]
    pub fn session_endpoint(&self, id: SessionId) -> Option<fleet_core::EndpointId> {
        self.session_index(id)
            .and_then(|i| self.sessions[i].endpoint)
    }

    fn upsert(&mut self, ix: usize) -> EventBody {
        self.published += 1;
        self.sessions[ix].last_active_at = Timestamp::now();
        EventBody::SessionUpserted(self.sessions[ix].clone())
    }

    /// Applies a user action to the synthetic fleet, as the daemon would, and
    /// returns the events it caused.
    pub fn act(&mut self, action: &Action, out: &mut Vec<EventBody>) {
        match action {
            Action::Rename { session, title } => {
                if let Some(i) = self.session_index(*session) {
                    self.sessions[i].title.clone_from(title);
                    out.push(self.upsert(i));
                }
            }
            Action::SetSessionPinned { session, pinned } => {
                if let Some(i) = self.session_index(*session)
                    && self.sessions[i].pinned != *pinned
                {
                    self.sessions[i].pinned = *pinned;
                    out.push(self.upsert(i));
                }
            }
            Action::SetWorktreePinned { worktree, pinned } => {
                if let Some(i) = self.worktrees.iter().position(|w| w.id == *worktree)
                    && self.worktrees[i].pinned != *pinned
                {
                    self.worktrees[i].pinned = *pinned;
                    self.published += 1;
                    out.push(EventBody::WorktreeUpserted(self.worktrees[i].clone()));
                }
            }
            Action::SetFocus { session, on, .. } => {
                if let Some(i) = self.session_index(*session) {
                    self.sessions[i].focus = *on;
                    out.push(self.upsert(i));
                }
            }
            Action::SetHidden { session, hidden } => {
                if let Some(i) = self.session_index(*session) {
                    self.sessions[i].hidden = *hidden;
                    if *hidden && self.sessions[i].state.is_live() {
                        self.sessions[i].state = SessionState::Stopped;
                    }
                    out.push(self.upsert(i));
                }
            }
            Action::RemoveSession { session } => {
                let stop = Action::Stop {
                    session: *session,
                    scope: StopScope::Tree,
                };
                self.act(&stop, out);
                let hide = Action::SetHidden {
                    session: *session,
                    hidden: true,
                };
                self.act(&hide, out);
            }
            Action::ReorderTabs { sessions, .. } => {
                for (order, id) in sessions.iter().enumerate() {
                    if let Some(i) = self.session_index(*id) {
                        self.sessions[i].tab_order = i64::try_from(order).unwrap_or(0);
                        out.push(self.upsert(i));
                    }
                }
            }
            Action::MoveProject {
                project,
                anchor,
                place,
            } => self.move_project(*project, *anchor, *place, out),
            Action::MoveWorktree {
                worktree,
                anchor,
                place,
            } => self.move_worktree(*worktree, *anchor, *place, out),
            Action::MoveSession {
                session,
                anchor,
                place,
            } => self.move_session(*session, *anchor, *place, out),
            Action::Interrupt { session, scope } | Action::Stop { session, scope } => {
                let stopping = matches!(action, Action::Stop { .. });
                let next = if stopping {
                    SessionState::Stopped
                } else {
                    SessionState::Idle
                };
                let ids: Vec<SessionId> = self
                    .sessions
                    .iter()
                    .filter(|s| {
                        s.id == *session || (*scope == StopScope::Tree && s.root == *session)
                    })
                    .map(|s| s.id)
                    .collect();
                for id in ids {
                    if let Some(i) = self.session_index(id) {
                        self.sessions[i].state = next.clone();
                        out.push(self.upsert(i));
                    }
                }
            }
            Action::Fork(session) => {
                if let Some(i) = self.session_index(*session) {
                    let id = SessionId::new();
                    let mut fork = self.sessions[i].clone();
                    fork.id = id;
                    fork.root = id;
                    fork.title = format!("{} (fork)", fork.title).into();
                    fork.state = SessionState::Idle;
                    // Ties the source's order: it lists beside it.
                    self.sessions.insert(i + 1, fork);
                    out.push(self.upsert(i + 1));
                }
            }
            Action::Park(session) | Action::Resume(session) => {
                if let Some(i) = self.session_index(*session) {
                    self.sessions[i].state = if matches!(action, Action::Resume(_)) {
                        SessionState::Idle
                    } else {
                        SessionState::Parked
                    };
                    out.push(self.upsert(i));
                }
            }
            Action::SendTurn { session, .. } => {
                if let Some(i) = self.session_index(*session) {
                    self.sessions[i].state = SessionState::Running {
                        turn: TurnId::new(),
                    };
                    out.push(self.upsert(i));
                }
            }
            Action::CreateWorktree {
                project, branch, ..
            } => {
                if let Some(p) = self.projects.iter().position(|p| p.id == *project) {
                    let wi = self.new_worktree(p);
                    if let Some(branch) = branch {
                        self.worktrees[wi].branch.clone_from(branch);
                    }
                    self.added_worktrees.push(wi);
                    self.published += 1;
                    out.push(EventBody::WorktreeUpserted(self.worktrees[wi].clone()));
                }
            }
            Action::RemoveWorktree { worktree, .. } => {
                if let Some(w) = self.worktrees.iter().find(|w| w.id == *worktree)
                    && !self.dead_worktrees.contains(worktree)
                {
                    let removed = EventBody::WorktreeRemoved {
                        id: w.id,
                        project: w.project_id,
                    };
                    self.dead_worktrees.push(*worktree);
                    self.published += 1;
                    out.push(removed);
                }
            }
            Action::SetWorktreeLabel { worktree, label } => {
                if let Some(i) = self.worktrees.iter().position(|w| w.id == *worktree) {
                    // As the daemon judges it: trimmed, and empty clears.
                    let next = match label {
                        fleet_core::Change::Keep => self.worktrees[i].label.clone(),
                        fleet_core::Change::Reset => None,
                        // One the rules refuse is refused: the label stays.
                        fleet_core::Change::Set(text) => fleet_core::WorktreeLabel::parse(text)
                            .unwrap_or_else(|_| self.worktrees[i].label.clone()),
                    };
                    if next != self.worktrees[i].label {
                        self.worktrees[i].label = next;
                        self.published += 1;
                        out.push(EventBody::WorktreeUpserted(self.worktrees[i].clone()));
                    }
                }
            }
            Action::RefreshWorktree(worktree) => {
                if let Some(i) = self.worktrees.iter().position(|w| w.id == *worktree) {
                    let status = random_status(&mut self.rng);
                    self.statuses[i] = status.clone();
                    self.published += 1;
                    out.push(EventBody::WorktreeStatus {
                        id: *worktree,
                        project: self.worktrees[i].project_id,
                        status,
                    });
                }
            }
            Action::AddProject { path } => {
                let mut project = make_project(self.projects.len());
                let name = path.rsplit('/').find(|s| !s.is_empty()).unwrap_or(path);
                project.name = CompactString::from(name.trim_end_matches(".git"));
                if path.contains("://") {
                    project.source = ProjectSource::Remote { url: path.clone() };
                    project.local_repo = None;
                } else {
                    project.source = ProjectSource::Local { path: path.into() };
                    project.local_repo = Some(path.into());
                }
                // Registered at once; the run loop finishes the mirror later.
                let project = demo_catalog::preparing(project);
                self.projects.push(project.clone());
                self.published += 1;
                out.push(EventBody::ProjectUpserted(project));
            }
            Action::RemoveProject(id) => {
                if let Some(ix) = self.projects.iter().position(|p| p.id == *id) {
                    self.projects.remove(ix);
                    self.published += 1;
                    out.push(EventBody::ProjectRemoved { id: *id });
                }
            }
            Action::RetryProject(id) => {
                if let Some(p) = self.projects.iter_mut().find(|p| p.id == *id)
                    && matches!(p.state, ProjectState::Failed { .. })
                {
                    *p = demo_catalog::preparing(p.clone());
                    self.published += 1;
                    out.push(EventBody::ProjectUpserted(p.clone()));
                }
            }
            Action::SetSessionSettings {
                session,
                model,
                effort,
                permission_mode,
                speed,
            } => {
                if let Some(i) = self.session_index(*session) {
                    model.apply_to(&mut self.sessions[i].model);
                    effort.apply_to(&mut self.sessions[i].reasoning_effort);
                    if let Some(speed) = speed {
                        self.sessions[i].speed = *speed;
                    }
                    if let Some(mode) = permission_mode {
                        self.sessions[i].permission_mode = *mode;
                    }
                    out.push(self.upsert(i));
                }
            }
            // The demo world has no user repositories to attach from.
            Action::AttachWorktree { .. }
            | Action::AttachWorktrees { .. }
            | Action::DetachWorktree { .. }
            | Action::CreateSession(_)
            | Action::QueueHandoff { .. }
            | Action::Steer { .. }
            | Action::RespondApproval { .. }
            | Action::DismissPlan(..)
            // Answered by the run loop, which owns the plugin state.
            | Action::UpdateSessionPlugins { .. }
            | Action::UpdateProjectPlugins { .. }
            // The demo fleet has no worktree groups (its listing carries none).
            | Action::SetWorktreeGroup { .. }
            | Action::UpdateWorktreeGroup { .. }
            | Action::RemoveWorktreeGroup { .. }
            | Action::MoveWorktreeGroup { .. } => {}
        }
    }

    fn move_project(
        &mut self,
        moving: ProjectId,
        anchor: ProjectId,
        place: Place,
        out: &mut Vec<EventBody>,
    ) {
        let mut indices = IdMap::default();
        let mut siblings = Vec::with_capacity(self.projects.len());
        for (index, project) in self.projects.iter().enumerate() {
            indices.insert(project.id, index);
            siblings.push((
                project.id,
                project.rank.unwrap_or(project.created_at.as_millis()),
            ));
        }
        siblings.sort_unstable_by_key(|&(id, key)| (key, id));
        let writes = match plan_move(
            &siblings,
            moving,
            anchor,
            place,
            Timestamp::now().as_millis(),
        ) {
            Ok(writes) => writes,
            Err(error) => {
                tracing::debug!(%moving, %anchor, %error, "demo refused project move");
                return;
            }
        };
        for (id, rank) in writes {
            if let Some(index) = indices.get(&id).copied() {
                self.projects[index].rank = Some(rank);
                self.published += 1;
                out.push(EventBody::ProjectUpserted(self.projects[index].clone()));
            }
        }
    }

    fn move_worktree(
        &mut self,
        moving: WorktreeId,
        anchor: WorktreeId,
        place: Place,
        out: &mut Vec<EventBody>,
    ) {
        let Some(project) = self
            .worktrees
            .iter()
            .find(|worktree| worktree.id == moving)
            .map(|worktree| worktree.project_id)
        else {
            tracing::debug!(%moving, %anchor, "demo refused move of missing worktree");
            return;
        };
        let mut indices = IdMap::default();
        let mut siblings = Vec::new();
        for (index, worktree) in self.worktrees.iter().enumerate().filter(|(_, worktree)| {
            worktree.project_id == project && !self.dead_worktrees.contains(&worktree.id)
        }) {
            indices.insert(worktree.id, index);
            siblings.push((
                worktree.id,
                worktree.rank.unwrap_or(worktree.created_at.as_millis()),
            ));
        }
        siblings.sort_unstable_by_key(|&(id, key)| (key, id));
        let writes = match plan_move(
            &siblings,
            moving,
            anchor,
            place,
            Timestamp::now().as_millis(),
        ) {
            Ok(writes) => writes,
            Err(error) => {
                tracing::debug!(%moving, %anchor, %error, "demo refused worktree move");
                return;
            }
        };
        for (id, rank) in writes {
            if let Some(index) = indices.get(&id).copied() {
                self.worktrees[index].rank = Some(rank);
                self.published += 1;
                out.push(EventBody::WorktreeUpserted(self.worktrees[index].clone()));
            }
        }
    }

    fn move_session(
        &mut self,
        moving: SessionId,
        anchor: SessionId,
        place: Place,
        out: &mut Vec<EventBody>,
    ) {
        let Some(moving_ix) = self.session_index(moving) else {
            tracing::debug!(%moving, %anchor, "demo refused move of missing session");
            return;
        };
        let moving_row = &self.sessions[moving_ix];
        let (parent, worktree, project) = (
            moving_row.parent,
            moving_row.worktree_id,
            moving_row.project_id,
        );
        if parent.is_none() && worktree.is_none() {
            tracing::debug!(%moving, %anchor, "demo refused move of non-worktree session");
            return;
        }
        let mut indices = IdMap::default();
        let mut siblings = Vec::new();
        for (index, session) in self.sessions.iter().enumerate().filter(|(_, session)| {
            session.parent == parent
                && session.worktree_id == worktree
                && session.project_id == project
                && (parent.is_some() || worktree.is_some())
                && session
                    .worktree_id
                    .is_none_or(|id| !self.dead_worktrees.contains(&id))
        }) {
            indices.insert(session.id, index);
            siblings.push((session.id, session.tab_order));
        }
        siblings.sort_unstable_by_key(|&(id, key)| (key, id));
        let writes = match plan_move(
            &siblings,
            moving,
            anchor,
            place,
            Timestamp::now().as_millis(),
        ) {
            Ok(writes) => writes,
            Err(error) => {
                tracing::debug!(%moving, %anchor, %error, "demo refused session move");
                return;
            }
        };
        for (id, tab_order) in writes {
            if let Some(index) = indices.get(&id).copied() {
                self.sessions[index].tab_order = tab_order;
                self.published += 1;
                out.push(EventBody::SessionUpserted(self.sessions[index].clone()));
            }
        }
    }

    /// Moves a demo project along its preparation (the run loop calls this
    /// when a timer fires) and returns the event, if the project is still
    /// preparing.
    fn advance_project(&mut self, id: ProjectId, stage: DemoStage) -> Option<EventBody> {
        let p = self.projects.iter_mut().find(|p| p.id == id)?;
        if !matches!(p.state, ProjectState::Preparing { .. }) {
            return None;
        }
        *p = match stage {
            DemoStage::Cloning => demo_catalog::cloning(p.clone()),
            DemoStage::Done(ok) => demo_catalog::settled(p.clone(), ok),
        };
        self.published += 1;
        Some(EventBody::ProjectUpserted(p.clone()))
    }

    /// The closed top-level sessions of `worktree`.
    #[must_use]
    pub fn closed_tabs(&self, worktree: WorktreeId) -> Vec<SessionRow> {
        self.sessions
            .iter()
            .filter(|s| s.worktree_id == Some(worktree) && s.parent.is_none() && s.hidden)
            .cloned()
            .map(SessionRow::from)
            .collect()
    }

    /// A synthetic `daemon_status`.
    #[must_use]
    pub fn status(&self, started: Instant) -> DaemonStatus {
        let (live, running) = self.sessions.iter().fold((0u64, 0u64), |(l, r), s| {
            (
                l + u64::from(s.state.is_live()),
                r + u64::from(matches!(s.state, SessionState::Running { .. })),
            )
        });
        let (projects, worktrees, sessions) = self.sizes();
        DaemonStatus {
            daemon: DaemonInfo {
                pid: 0,
                version: "demo".into(),
                started_at: self.started_at,
                build: None,
            },
            epoch: Epoch(1),
            uptime_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            caller: None,
            shared_sessions: None,
            earlier_children: Vec::new(),
            earlier_children_total: 0,
            outside_callers_limited: false,
            earlier_registry_problem: None,
            codex_threads_problem: None,
            agent_build_error: None,
            store_copy: None,
            in_job: false,
            rss_bytes: None,
            counters: DaemonCounters {
                connections: 1,
                subscriptions: 1,
                projects: projects as u64,
                worktrees: worktrees as u64,
                sessions: sessions as u64,
                sessions_live: live,
                sessions_running: running,
                child_processes: live,
                events_published: self.published,
                ..DaemonCounters::default()
            },
            mcp_http: None,
            github: Some(GithubStatus {
                auth: GithubAuth::Ready,
                tracked: u32::try_from(worktrees).unwrap_or(u32::MAX),
                core: Some(RateLimit {
                    limit: 5_000,
                    remaining: 4_872,
                    reset_at: Timestamp(self.started_at.0.saturating_add(15 * 60 * 1_000)),
                }),
                graphql: Some(RateLimit {
                    limit: 5_000,
                    remaining: 4_961,
                    reset_at: Timestamp(self.started_at.0.saturating_add(15 * 60 * 1_000)),
                }),
                paused_until: None,
            }),
        }
    }
}

/// PRs are seeded in the initial demo snapshot only: every six rows show five
/// PR glyph states and one worktree with no PR, without per-event timestamps.
fn demo_pull_request(index: usize, started_at: Timestamp) -> Option<Box<PullRequest>> {
    // Keep the first detail page unchanged so the sidebar bench measures row costs.
    let kind = (index % 6).checked_sub(1)?;

    let (state, checks, merge_queue, minutes_ago, title, author) = match kind {
        0 => (
            PullRequestState::Open,
            Some(ChecksState::Pending),
            None,
            6,
            "Keep cache entries fresh after a push",
            "ava",
        ),
        1 => (
            PullRequestState::Draft,
            None,
            None,
            18,
            "Draft the new project settings flow",
            "milo",
        ),
        2 => (
            PullRequestState::Merged,
            Some(ChecksState::Passing),
            None,
            74,
            "Reduce allocations in the event reader",
            "jules",
        ),
        3 => (
            PullRequestState::Closed,
            Some(ChecksState::Failing),
            None,
            191,
            "Investigate the retry policy edge case",
            "ren",
        ),
        _ => (
            PullRequestState::Open,
            Some(ChecksState::Pending),
            Some(MergeQueueEntry {
                position: Some(2),
                phase: MergeQueuePhase::Queued,
                eta_secs: Some(1_800),
                enqueued_at: None,
            }),
            4,
            "Queue the bounded status refresh",
            "noor",
        ),
    };
    let updated_at = Timestamp(started_at.0.saturating_sub(i64::from(minutes_ago) * 60_000));
    let number = 700_u32.saturating_add(u32::try_from(index).unwrap_or(u32::MAX));

    Some(Box::new(PullRequest {
        number,
        url: format!("https://github.com/acme/fleet-rs/pull/{number}"),
        title: title.to_owned(),
        state,
        merge_queue,
        checks,
        body_preview: "This demo pull request includes a short body preview, an author, checks, and a stable updated time.".to_owned(),
        author: Some(CompactString::from(author)),
        updated_at,
        base_ref: "main".into(),
    }))
}

/// Answers an account proxy operation. After one that changed or checked the
/// connection (`refresh`) the card and the profile list are pushed afresh, as
/// the daemon's catalog event does, before the answer.
fn proxy_answered(
    mailbox: &Mailbox,
    endpoints: &super::demo_endpoints::DemoEndpoints,
    id: u64,
    refresh: bool,
    result: Result<crate::model::ProxyDone, String>,
) {
    if refresh && result.is_ok() {
        mailbox.push(Update::Endpoints {
            result: Ok(endpoints.list()),
            details: true,
        });
        mailbox.push(Update::AccountProxy(Some(Ok(endpoints.proxy()))));
    }
    mailbox.push(Update::AccountProxyDone { id, result });
}

fn make_project(i: usize) -> Project {
    Project {
        rank: None,
        id: ProjectId::new(),
        slug: Slug::generate(),
        name: CompactString::from(format!("project-{i:03}")),
        source: ProjectSource::Local {
            path: format!("/src/project-{i:03}").into(),
        },
        mirror_path: format!("/fleet/repos/project-{i:03}.git").into(),
        default_branch: "main".into(),
        local_repo: Some(format!("/src/project-{i:03}").into()),
        state: fleet_core::model::ProjectState::Ready,
        created_at: Timestamp::now(),
        reuse: fleet_core::model::WorktreeReuse::default(),
    }
}

fn random_state(rng: &mut Rng) -> SessionState {
    match rng.below(100) {
        0..30 => SessionState::Running {
            turn: TurnId::new(),
        },
        30..65 => SessionState::Idle,
        65..72 => SessionState::AwaitingApproval {
            turn: TurnId::new(),
        },
        72..90 => SessionState::Parked,
        90..96 => SessionState::Stopped,
        _ => SessionState::Failed {
            reason: "harness exited unexpectedly".to_owned(),
        },
    }
}

fn random_status(rng: &mut Rng) -> WorktreeStatus {
    let dirty = rng.below(3) == 0;
    let h = rng.next();
    let shape = (h >> 28) % 100;
    let lines = |sample: u64| match sample % 100 {
        0 => 1_200_000,
        1..=10 => 1_200 + u32::try_from((sample >> 8) % 10_801).unwrap_or(0),
        _ => 10 + u32::try_from((sample >> 8) % 991).unwrap_or(0),
    };
    let files = |sample: u64| 1 + u32::try_from(sample % 40).unwrap_or(0);
    let both = LineDelta {
        added: lines(h >> 40),
        removed: lines(h >> 52),
        files: files(h >> 32),
    };
    let removed_only = LineDelta {
        added: 0,
        removed: lines(h >> 52),
        files: files(h >> 32),
    };
    let (committed, uncommitted) = match shape {
        0..15 => (LineDelta::default(), LineDelta::default()),
        15..35 => (both, LineDelta::default()),
        35..45 if dirty => (LineDelta::default(), removed_only),
        35..45 => (removed_only, LineDelta::default()),
        _ => (
            both,
            if dirty {
                LineDelta {
                    added: lines(h >> 44),
                    removed: lines(h >> 48),
                    files: files(h >> 36),
                }
            } else {
                LineDelta::default()
            },
        ),
    };
    let ahead = u32::try_from(rng.below(4)).unwrap_or(0);
    let behind = u32::try_from(rng.below(3)).unwrap_or(0);
    let unstaged = if dirty {
        1 + u32::try_from(rng.below(5)).unwrap_or(0)
    } else {
        0
    };
    let untracked = dirty && rng.below(2) == 0;
    WorktreeStatus {
        branch: None,
        head: Some(CompactString::from(format!("{:07x}", h & 0x0fff_ffff))),
        upstream: Some("origin/main".into()),
        ahead,
        behind,
        staged: 0,
        unstaged,
        untracked: u32::from(untracked),
        conflicted: 0,
        observed_at: Some(Timestamp::now()),
        missing: false,
        rebasing: None,
        diff: Some(DiffStats {
            base: "origin/main".into(),
            committed,
            uncommitted,
            untracked_capped: untracked && (h >> 60).is_multiple_of(8),
        }),
    }
}

/// Runs the demo until aborted.
pub(super) async fn run(
    config: Config,
    mailbox: Arc<Mailbox>,
    mut inbox: Inbox,
    defaults: ExpandDefaults,
) {
    let started = Instant::now();
    mailbox.push(Update::Conn(ConnState::Connecting));
    let mut world = DemoWorld::new(config.sessions);
    let (p, w, s) = world.sizes();
    tracing::info!(
        projects = p,
        worktrees = w,
        sessions = s,
        "demo fleet generated"
    );
    mailbox.push(Update::Model(Box::new(Model::from_snapshot(
        world.snapshot(),
        defaults,
    ))));
    mailbox.push(Update::Conn(ConnState::Connected(demo_daemon_summary())));

    let per_tick = f64::from(config.events_per_sec) * TICK.as_secs_f64();
    let mut carry = 0.0f64;
    let mut ticker = interval(TICK);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Burst);
    let mut last_status = Instant::now()
        .checked_sub(STATUS_EVERY)
        .unwrap_or_else(Instant::now);
    let mut events = Vec::with_capacity(64);
    let mut batch: Vec<Update> = Vec::with_capacity(64);
    let mut plugins = DemoPlugins::new();
    let mut endpoints = super::demo_endpoints::DemoEndpoints::new();
    let mut mcp = super::demo_mcp::DemoMcp::new();
    // Claude's setting sources as the demo daemon stores them.
    let mut setting_sources: Option<fleet_core::setting_sources::SettingSources> = None;
    let mut on_restart = fleet_protocol::OnRestartInfo {
        on_restart: fleet_core::model::OnRestart::AutoResume,
        stored: false,
    };
    let mut usage_resume = fleet_protocol::UsageResumeInfo {
        enabled: true,
        stored: false,
    };
    // The agent limits the demo daemon stores.
    let mut limits = std::collections::BTreeMap::new();
    // The Canopy account the demo daemon is signed in to.
    let canopy = Arc::new(demo_catalog::DemoCanopy::default());
    // Demo projects being "cloned": the timer tasks report here.
    let (prepare_tx, mut prepare_rx) = mpsc::unbounded_channel::<(ProjectId, DemoStage)>();
    // The demo import fails one project, once (see `demo_import`).
    let import_fails_once = Arc::new(std::sync::atomic::AtomicBool::new(true));
    // The session open for viewing: the task serving it, and its inbox.
    let mut open = OpenSlot::<mpsc::UnboundedSender<Msg>>::default();
    loop {
        tokio::select! {
            Some((project, stage)) = prepare_rx.recv() => {
                if let Some(event) = world.advance_project(project, stage) {
                    mailbox.push(Update::Event(event));
                }
            }
            _ = ticker.tick() => {
                carry += per_tick;
                let whole = carry.floor();
                carry -= whole;
                #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "small non-negative count")]
                let n = whole as usize;
                events.clear();
                world.step(n, &mut events);
                batch.extend(events.drain(..).map(Update::Event));
                if last_status.elapsed() >= STATUS_EVERY {
                    last_status = Instant::now();
                    batch.push(Update::Status {
                        at: Instant::now(),
                        status: Box::new(world.status(started)),
                    });
                }
                mailbox.push_batch(&mut batch);
            }
            () = inbox.refresh.notified() => {
                mailbox.push(Update::Model(Box::new(Model::from_snapshot(world.snapshot(), defaults))));
            }
            settled = inbox.wanted.next() => match settled {
                Some(wanted) => {
                    open.reconcile(wanted, |target| {
                        let running = matches!(world.session_state(target.session), Some(SessionState::Running { .. }));
                        let (tx, rx) = mpsc::unbounded_channel();
                        let task = tokio::spawn(demo_session::run(Arc::clone(&mailbox), target, running, rx));
                        Some((task.abort_handle(), tx))
                    });
                }
                None => return,
            },
            command = inbox.commands.recv() => match command {
                Some(Command::Act(Action::CreateSession(new))) => {
                    if let Some(event) = world.create_session(new.worktree, new.harness, new.model, new.reasoning_effort) {
                        let EventBody::SessionUpserted(s) = &event else { continue };
                        let id = s.id;
                        batch.push(Update::Event(event));
                        batch.push(Update::SelectSession(id));
                        mailbox.push_batch(&mut batch);
                    }
                }
                Some(Command::Act(Action::UpdateSessionPlugins { session, patch })) => {
                    let live = world.session_state(session).is_some_and(SessionState::is_live);
                    let info = plugins.update_session(session, &patch, live);
                    // The reply and, as the daemon does, the event.
                    mailbox.push(Update::SessionPlugins(Box::new(info.clone())));
                    mailbox.push(Update::Event(EventBody::SessionPlugins(info)));
                }
                Some(Command::Act(Action::UpdateProjectPlugins { project, patch })) => {
                    let selection = plugins.update_project(project, &patch);
                    mailbox.push(Update::ProjectPlugins { project, selection });
                }
                // There is no daemon to restart, and the demo daemon never
                // shuts down, so it interrupts nothing.
                Some(
                    Command::RestartDaemon
                    | Command::ResumeInterrupted { .. }
                    | Command::DismissInterrupted { .. }
                    | Command::CancelScheduled(_)
                    | Command::UpdateScheduled { .. }
                    | Command::PressPanel(..)
                    | Command::ReadPanel(..),
                ) => {}
                // The demo daemon schedules nothing.
                Some(Command::LoadScheduled) => {
                    mailbox.push(Update::ScheduledSends(Ok(Some(Vec::new()))));
                }
                Some(Command::ListHarnesses(seq)) => {
                    mailbox.push(Update::Harnesses(seq, Box::new(demo_catalog::demo_harnesses())));
                }
                Some(Command::LoadSettingSources) => mailbox.push(Update::SettingSources(Ok(Some(
                    demo_catalog::demo_setting_sources(setting_sources),
                )))),
                Some(Command::SetSettingSources { id, sources }) => {
                    setting_sources = sources;
                    mailbox.push(Update::SettingSourcesSaved {
                        id,
                        result: Ok(demo_catalog::demo_setting_sources(setting_sources)),
                    });
                }
                Some(Command::LoadOnRestart) => mailbox.push(Update::OnRestart(Ok(Some(on_restart)))),
                Some(Command::SetOnRestart(choice)) => {
                    on_restart = fleet_protocol::OnRestartInfo { on_restart: choice, stored: true };
                    mailbox.push(Update::OnRestartSaved(Ok(on_restart)));
                }
                Some(
                    command @ (Command::ReadCanopy { .. }
                    | Command::RefreshCanopy { .. }
                    | Command::CanopySignIn { .. }
                    | Command::CancelCanopySignIn { .. }
                    | Command::CanopySignOut { .. }
                    | Command::SetCanopyTurnSignal { .. }
                    | Command::SetCanopyIngest { .. }
                    | Command::OpenCanopyWeb { .. }),
                ) => canopy.handle(&command, &mailbox),
                Some(Command::LoadUsageResume) => {
                    mailbox.push(Update::UsageResume(Ok(Some(usage_resume))));
                }
                Some(Command::SetUsageResume(enabled)) => {
                    usage_resume = fleet_protocol::UsageResumeInfo { enabled, stored: true };
                    mailbox.push(Update::UsageResumeSaved(Ok(usage_resume)));
                }
                Some(Command::LoadLimits) => {
                    mailbox.push(Update::Limits(Ok(Some(demo_catalog::demo_limits(&limits)))));
                }
                Some(Command::SetLimit { id, setting }) => {
                    match setting {
                        fleet_core::limits::LimitSetting::Set(key, value) => {
                            limits.insert(key, value);
                        }
                        fleet_core::limits::LimitSetting::Reset(key) => {
                            limits.remove(&key);
                        }
                    }
                    mailbox.push(Update::LimitSaved {
                        id,
                        result: Ok(demo_catalog::demo_limits(&limits)),
                    });
                }
                Some(Command::ListPlugins) => mailbox.push(Update::PluginCatalog(plugins.catalog())),
                Some(Command::ListApprovals(read, _)) => {
                    let page = fleet_core::plugins::ApprovalPage { session_totals: Some((0, 0)), ..fleet_core::plugins::ApprovalPage::default() };
                    mailbox.push(Update::Approvals(read, Ok(page)));
                }
                Some(Command::EditApproval(..)) => mailbox.push(Update::ApprovalEdited(Err("No approvals in demo mode".into()))),
                Some(Command::ListPluginUsage) => {
                    mailbox.push(Update::PluginUsage(plugins.usage(|s| {
                        world.session_state(s).is_some_and(SessionState::is_live)
                    })));
                }
                Some(Command::Plugin { id, request }) => {
                    let mutates = request.mutates();
                    let result = plugins.run_with_liveness(request, |s| {
                        world.session_state(s).is_some_and(SessionState::is_live)
                    });
                    if let Ok(crate::model::PluginDone::Enabled(offer)) = &result {
                        match offer.target {
                            crate::model::PluginTarget::Project(project) => mailbox.push(Update::ProjectPlugins { project, selection: plugins.project(project) }),
                            crate::model::PluginTarget::Session(session) => mailbox.push(Update::SessionPlugins(Box::new(plugins.session(session)))),
                        }
                    }
                    if result.is_ok() && (mutates || matches!(&result, Ok(crate::model::PluginDone::Enabled(_)))) {
                        if mutates {
                            mailbox.push(Update::PluginCatalog(plugins.catalog()));
                        }
                        mailbox.push(Update::PluginUsage(plugins.usage(|s| {
                            world.session_state(s).is_some_and(SessionState::is_live)
                        })));
                    }
                    mailbox.push(Update::PluginDone { id, result });
                }
                Some(Command::UpdateSessionEndpoint { session, endpoint }) => {
                    let result = if let Some(ix) = world.session_index(session) {
                        world.sessions[ix].endpoint = endpoint;
                        if world.sessions[ix].state == SessionState::Idle {
                            world.sessions[ix].state = SessionState::Parked;
                        }
                        mailbox.push(Update::Event(world.upsert(ix)));
                        Ok(())
                    } else {
                        Err("Session is no longer available.".to_owned())
                    };
                    mailbox.push(Update::SessionEndpointSettled { session, result });
                }
                Some(Command::ListEndpoints) => {
                    mailbox.push(Update::AccountProxy(Some(Ok(endpoints.proxy()))));
                    mailbox.push(Update::Endpoints {
                        result: Ok(endpoints.list()),
                        details: true,
                    });
                }
                Some(Command::SetAccountProxy { id, url, key }) => {
                    let result = endpoints.set_proxy(&url, key);
                    let saved = result.check.ok;
                    let result = Ok(crate::model::ProxyDone::Checked(Box::new(result)));
                    proxy_answered(&mailbox, &endpoints, id, saved, result);
                }
                Some(Command::TestAccountProxy { id }) => {
                    let result = endpoints
                        .test_proxy()
                        .map(|r| crate::model::ProxyDone::Checked(Box::new(r)));
                    proxy_answered(&mailbox, &endpoints, id, true, result);
                }
                Some(Command::RemoveAccountProxy { id }) => {
                    let result = endpoints.remove_proxy().map(|()| crate::model::ProxyDone::Removed);
                    proxy_answered(&mailbox, &endpoints, id, true, result);
                }
                Some(Command::SaveEndpoint { id, profile }) => {
                    let result = endpoints
                        .save(*profile)
                        .map(|info| crate::model::EndpointDone::Saved(Box::new(info)));
                    if result.is_ok() {
                        mailbox.push(Update::Endpoints { result: Ok(endpoints.list()), details: true });
                    }
                    mailbox.push(Update::EndpointDone { id, result });
                }
                Some(Command::RemoveEndpoint { id, endpoint }) => {
                    let result = endpoints
                        .remove(endpoint)
                        .map(|()| crate::model::EndpointDone::Removed(endpoint));
                    if result.is_ok() {
                        mailbox.push(Update::Endpoints { result: Ok(endpoints.list()), details: true });
                    }
                    mailbox.push(Update::EndpointDone { id, result });
                }
                Some(Command::TestEndpoint(endpoint)) => mailbox.push(Update::EndpointTested {
                    endpoint,
                    result: endpoints.test(endpoint),
                    details: true,
                }),
                Some(Command::LoadRoutes { generation, sessions }) => {
                    let listed = endpoints.list();
                    let routes = sessions
                        .into_iter()
                        .filter_map(|s| {
                            let endpoint = world.session_endpoint(s)?;
                            let name = &listed.iter().find(|e| e.profile.id == endpoint)?.profile.name;
                            Some(super::demo_endpoints::demo_route(s, endpoint, name))
                        })
                        .collect();
                    mailbox.push(Update::Routes { generation, routes });
                }
                Some(Command::LoadSessionPlugins(session)) => {
                    mailbox.push(Update::SessionPlugins(Box::new(plugins.session(session))));
                }
                Some(
                    command @ (Command::ListMcpServers
                    | Command::SaveMcpServer { .. }
                    | Command::RemoveMcpServer { .. }
                    | Command::McpSignOut { .. }
                    | Command::StartMcpSignIn { .. }
                    | Command::CancelMcpSignIn(_)
                    | Command::LoadMcpUsage(_)),
                ) => mcp.handle(command, &mailbox),
                Some(Command::LoadProjectPlugins(project)) => {
                    let selection = plugins.project(project);
                    mailbox.push(Update::ProjectPlugins { project, selection });
                }
                Some(Command::DetectImports { generation, extra_roots }) => {
                    tokio::spawn(demo_import::detect(Arc::clone(&mailbox), generation, extra_roots));
                }
                Some(Command::ScanImport { generation, install }) => {
                    tokio::spawn(demo_import::scan(Arc::clone(&mailbox), generation, install));
                }
                Some(Command::ApplyImport { generation, request }) => {
                    tokio::spawn(demo_import::apply(
                        Arc::clone(&mailbox),
                        generation,
                        *request,
                        Arc::clone(&import_fails_once),
                    ));
                }
                Some(Command::Act(action)) => {
                    // The demo world takes every message.
                    if let Action::QueueHandoff { session, .. } = &action {
                        mailbox.push(Update::HandoffSettled {
                            session: *session,
                            result: Ok(None),
                        });
                    }
                    if let Action::SendTurn { session, .. } | Action::Steer { session, .. } =
                        &action
                    {
                        mailbox.push(Update::MessageSettled {
                            session: *session,
                            result: Ok(()),
                        });
                    }
                    if let Action::SendTurn { session, text, .. } = &action {
                        if let Some(tx) = open.extra_for(*session) {
                            // Closed receiver = the session task ended; nothing to do.
                            let _ = tx.send(Msg::Prompt(text.clone()));
                        }
                        // The pending plugin selection is applied right before the turn.
                        if let Some(info) = plugins.turn_started(*session) {
                            batch.push(Update::Event(EventBody::SessionPlugins(info)));
                        }
                    }
                    events.clear();
                    world.act(&action, &mut events);
                    batch.extend(events.drain(..).map(Update::Event));
                    if let Action::Stop { session, .. } = &action {
                        batch.push(Update::StopSettled(*session, None));
                    }
                    mailbox.push_batch(&mut batch);
                    // A new (or retried) project gets its mirror "made".
                    match &action {
                        Action::AddProject { path } => {
                            if let Some(project) = world.projects.last() {
                                mailbox.push(Update::ProjectAdded {
                                    source: path.clone(),
                                    result: Ok(project.id),
                                });
                                play_prepare(prepare_tx.clone(), project.id, !demo_catalog::fails(path));
                            }
                        }
                        Action::RetryProject(id) => play_prepare(prepare_tx.clone(), *id, true),
                        _ => {}
                    }
                }
                Some(Command::LoadOlder { session, serial, before }) => {
                    let (items, next) = older_page(&before);
                    mailbox.push(Update::Transcript {
                        session,
                        serial,
                        update: TranscriptUpdate::Older { before, items, next },
                    });
                }
                Some(Command::DiscoverWorktrees { project, scan }) => {
                    mailbox.push(Update::Scan { project, scan, result: Ok(Vec::new()) });
                }
                Some(Command::ListClosedTabs(worktree)) => {
                    mailbox.push(Update::ClosedTabs { worktree, sessions: world.closed_tabs(worktree) });
                }
                None => return,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_demo_daemon_labels_and_clears_a_worktree_like_the_real_one() {
        use fleet_core::Change;

        let mut w = DemoWorld::new(10);
        let id = w.worktrees[0].id;
        let mut events = Vec::new();
        let set = |label| Action::SetWorktreeLabel {
            worktree: id,
            label,
        };
        w.act(&set(Change::Set("  Fix login  ".into())), &mut events);
        assert!(matches!(
            events.as_slice(),
            [EventBody::WorktreeUpserted(row)]
                if row.label.as_ref().map(fleet_core::WorktreeLabel::as_str) == Some("Fix login")
        ));
        // The same label again is no news; an invalid one changes nothing.
        events.clear();
        w.act(&set(Change::Set("Fix login".into())), &mut events);
        w.act(&set(Change::Set("two\nlines".into())), &mut events);
        assert!(events.is_empty(), "{events:?}");
        w.act(&set(Change::Reset), &mut events);
        assert!(matches!(
            events.as_slice(),
            [EventBody::WorktreeUpserted(row)] if row.label.is_none()
        ));
    }

    #[test]
    fn demo_moves_emit_only_changed_rows_and_reorder_by_the_new_key() {
        let mut world = DemoWorld::new(201);
        for (index, project) in world.projects.iter_mut().enumerate() {
            project.rank = Some(i64::try_from(index).unwrap_or(0) * 100);
        }
        let moving_project = world.projects[0].id;
        let anchor_project = world.projects[1].id;
        let mut events = Vec::new();
        world.act(
            &Action::MoveProject {
                project: moving_project,
                anchor: anchor_project,
                place: Place::After,
            },
            &mut events,
        );
        assert!(matches!(
            events.as_slice(),
            [EventBody::ProjectUpserted(project)]
                if project.id == moving_project && project.rank.is_some()
        ));
        let mut projects = world
            .projects
            .iter()
            .map(Project::order_key)
            .collect::<Vec<_>>();
        projects.sort_unstable();
        assert_eq!(projects.last().map(|(_, id)| *id), Some(moving_project));

        let project = world.worktrees[0].project_id;
        let mut worktrees = world
            .worktrees
            .iter_mut()
            .filter(|w| w.project_id == project)
            .collect::<Vec<_>>();
        worktrees.sort_unstable_by_key(|w| w.id);
        for (index, worktree) in worktrees.into_iter().enumerate() {
            worktree.rank = Some(i64::try_from(index).unwrap_or(0) * 100);
        }
        let mut siblings = world
            .worktrees
            .iter()
            .filter(|w| w.project_id == project)
            .map(|w| w.id)
            .collect::<Vec<_>>();
        siblings.sort_unstable();
        let moving_worktree = siblings[0];
        let anchor_worktree = *siblings.last().unwrap_or(&moving_worktree);
        events.clear();
        world.act(
            &Action::MoveWorktree {
                worktree: moving_worktree,
                anchor: anchor_worktree,
                place: Place::After,
            },
            &mut events,
        );
        assert!(matches!(
            events.as_slice(),
            [EventBody::WorktreeUpserted(worktree)]
                if worktree.id == moving_worktree && worktree.rank.is_some()
        ));
        let mut worktree_order = world
            .worktrees
            .iter()
            .filter(|w| w.project_id == project)
            .map(Worktree::order_key)
            .collect::<Vec<_>>();
        worktree_order.sort_unstable();
        assert_eq!(
            worktree_order.last().map(|(_, id)| *id),
            Some(moving_worktree)
        );

        let moving_session = world.sessions[0].id;
        let anchor_session = world.sessions[9].id;
        events.clear();
        world.act(
            &Action::MoveSession {
                session: moving_session,
                anchor: anchor_session,
                place: Place::After,
            },
            &mut events,
        );
        assert!(matches!(
            events.as_slice(),
            [EventBody::SessionUpserted(session)] if session.id == moving_session
        ));
        assert_ne!(world.sessions[0].tab_order, 0);
        let mut session_order = world
            .sessions
            .iter()
            .filter(|s| s.worktree_id == world.sessions[0].worktree_id && s.parent.is_none())
            .map(|s| (s.tab_order, s.id))
            .collect::<Vec<_>>();
        session_order.sort_unstable();
        assert_eq!(
            session_order.last().map(|(_, id)| *id),
            Some(moving_session)
        );
    }

    #[test]
    fn demo_refuses_session_moves_across_worktrees_and_delegate_parents() {
        let mut world = DemoWorld::new(20);
        let moving = world.sessions[6].id;
        let other_parent = world.sessions[16].id;
        let before = world
            .sessions
            .iter()
            .map(|session| (session.id, session.tab_order))
            .collect::<Vec<_>>();
        let mut events = Vec::new();
        world.act(
            &Action::MoveSession {
                session: moving,
                anchor: other_parent,
                place: Place::Before,
            },
            &mut events,
        );
        assert_eq!(events, Vec::new());
        assert_eq!(
            world
                .sessions
                .iter()
                .map(|session| (session.id, session.tab_order))
                .collect::<Vec<_>>(),
            before
        );
    }

    #[test]
    fn sizes_follow_the_target() {
        let w = DemoWorld::new(10_000);
        assert_eq!(w.sizes(), (50, 1000, 10_000));
        let w = DemoWorld::new(95);
        assert_eq!(w.sizes(), (1, 10, 95));
        let w = DemoWorld::new(0);
        assert_eq!(w.sizes().2, 1);
    }

    #[test]
    fn initial_demo_snapshot_seeds_pr_states_and_a_github_readout() {
        let world = DemoWorld::new(60);
        let snapshot = world.snapshot();
        let pull_requests = snapshot
            .worktrees
            .iter()
            .filter_map(|entry| entry.pull_request.as_deref())
            .collect::<Vec<_>>();

        assert_eq!(snapshot.worktrees.len(), 6);
        assert_eq!(pull_requests.len(), 5);
        for state in [
            PullRequestState::Open,
            PullRequestState::Draft,
            PullRequestState::Merged,
            PullRequestState::Closed,
        ] {
            assert!(pull_requests.iter().any(|pr| pr.state == state));
        }
        assert!(pull_requests.iter().any(|pr| {
            pr.merge_queue.is_some_and(|queue| {
                queue.position == Some(2) && queue.phase == MergeQueuePhase::Queued
            })
        }));
        assert!(pull_requests.iter().all(|pr| {
            !pr.body_preview.is_empty() && pr.author.is_some() && pr.updated_at < world.started_at
        }));
        assert!(pull_requests.iter().any(|pr| pr.checks.is_some()));
        assert!(pull_requests.iter().any(|pr| pr.checks.is_none()));

        let github = world.status(std::time::Instant::now()).github;
        assert!(matches!(
            github,
            Some(GithubStatus {
                auth: GithubAuth::Ready,
                tracked: 6,
                core: Some(_),
                graphql: Some(_),
                ..
            })
        ));
    }

    #[test]
    fn events_keep_the_model_consistent_with_the_world() {
        let mut world = DemoWorld::new(2_000);
        let mut model = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
        let mut events = Vec::new();
        for _ in 0..50 {
            events.clear();
            world.step(200, &mut events);
            model.apply_all(events.drain(..));
        }
        assert!(world.published > 9_000);
        let truth = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
        assert_eq!(model.entity_counts(), truth.entity_counts());
        assert_eq!(model.totals(), truth.totals());
        // Trees that went fully idle on the way closed themselves (view
        // state a fresh listing does not have); opened again, the rows agree.
        assert!(model.rows().len() <= truth.rows().len());
        model.expand_all();
        assert_eq!(model.rows().len(), truth.rows().len());
    }

    #[test]
    fn apply_cost_per_frame_batch() {
        use std::time::Instant;
        let mut world = DemoWorld::new(10_000);
        let mut model = Model::from_snapshot(world.snapshot(), ExpandDefaults::default());
        let mut events = Vec::new();
        let (mut apply, mut flatten) = (std::time::Duration::ZERO, 0u64);
        let batches = 500;
        for _ in 0..batches {
            events.clear();
            world.step(33, &mut events); // ~2,000 events/s at 60 batches/s
            let started = Instant::now();
            for e in events.drain(..) {
                model.apply(e);
            }
            if model.flush() {
                flatten += 1;
            }
            apply += started.elapsed();
        }
        eprintln!(
            "avg apply per 33-event batch: {:?} ({flatten} of {batches} batches re-flattened, {} rows)",
            apply / batches,
            model.rows().len()
        );
    }
}
