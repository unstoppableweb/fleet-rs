//! The GUI's in-memory mirror of the daemon's entities. Pure Rust: no GPUI.
//!
//! # Shape
//!
//! Entities live in hash maps keyed by id (O(1) upsert/lookup). Parent-to-child
//! relations are *separate* sorted order-key lists keyed by the parent id, so
//! events may arrive in any order (a session before its worktree, say) without
//! special cases. Projects, worktrees and sessions follow their daemon order
//! keys; rows therefore never jump when a session's state flips.
//!
//! Per-parent session counters are maintained incrementally, so showing "3
//! live" on a worktree row costs a lookup, not a scan.
//!
//! # Auto-collapse
//!
//! A session tree (a top-level session with delegates) that becomes *fully
//! idle* collapses once, on that transition. A session is busy when it is
//! starting, running, awaiting approval or holds background work
//! ([`SessionRow::is_busy`]); the model keeps, per session, how many busy
//! sessions are strictly below it (`below`, `Load::busy`). A change to one session's
//! busy flag walks its ancestor chain (at most [`MAX_NESTING`] links) adjusting
//! those counters, so the cost is O(changes x depth), never a scan of the tree
//! or of all sessions. When the flag fell to idle and the tree's root now has
//! nothing busy in or below it, the root's expansion is set to collapsed.
//! A tree that is already fully idle when the listing arrives (at startup or
//! on a relist) collapses too, unless the user set its expansion before.
//! Nothing re-collapses a tree the user expands afterwards: only another
//! busy-then-idle transition does. A tree that contains the selection (the
//! user is looking at a delegate) is left open, because collapsing would hide
//! the selected row; it is not retried when the selection moves away.
//!
//! # Idle agents
//!
//! Below a session, delegates whose whole subtree is idle are listed under one
//! "Idle Agents" row, after the delegates with something active in or below
//! them ([`NodeKey::IdleGroup`]). Idle here is [`SessionRow::is_idle_agent`]:
//! not busy, so idle, parked, stopped or failed with no background work. A
//! delegate is in the idle list exactly when it is an idle agent and nothing
//! below it is busy. When the chain walk that keeps the busy count takes a
//! session's tally across zero, that one session moves between its parent's two
//! sorted lists (`Kids`), so a state flip costs O(depth) and flattening reads
//! only the rows it shows.
//!
//! The row also says when a failure is folded into it. The walk keeps a second
//! tally, the failed sessions below each session (`Load::failed`), and each
//! parent's `Kids` sums it over the members of its idle list
//! (`Kids::idle_failed`, read by [`Model::failed_in_group`]). A member's share
//! of that sum is remembered in `credited`, so a state flip, a move or an
//! arrival adjusts it in O(1) per ancestor. The row is closed by
//! default, its state is an ordinary expansion that outlives its members, and
//! the flatten opens it when the selection is inside it.
//!
//! Groups never nest. A member's subtree is idle by definition, so below a
//! session that is itself inside a group its delegates are listed directly, in
//! their normal order, as ordinary expandable rows: a second row would only add
//! depth and a click. The flatten passes "inside a group" down as it goes, so
//! the model keeps no extra state for it and the lists below a member stay
//! split (they are read again if an ancestor turns active and the member leaves
//! the group).
//!
//! A closed (hidden) delegate is in neither list (`Kids::closed` keeps it for
//! tree removal), and its subtree's load leaves its ancestors' tallies until it
//! reopens: the walk stops at a closed session.
//!
//! # Placement
//!
//! A session is listed under the place it works in. A delegate nests under
//! its parent only when the parent's row is known and works in the same
//! place (worktree, else project, else directory); otherwise it is an
//! "elsewhere" delegate ([`Model::elsewhere_parent`]), listed under its own
//! worktree, project or directory after that place's own sessions, a visual
//! root (its own delegates nest under it, it auto-collapses like a top-level
//! tree) but never a tab or reorderable. `session_children` stays the
//! logical delegation index: an elsewhere delegate sits in its parent's
//! `Kids::away`, so [`Model::children`], [`Model::has_delegates`], the
//! drawer (`Kids::work`) and the ancestors' `below` tallies keep it, while
//! the parent's lists, idle group, failed credits and visual
//! [`Model::child_count`] do not. A parent that arrives late adopts its
//! matching children in O(children).
//!
//! With the `side_worktrees` preference `Nested` or `Flat`, a worktree a
//! session created is listed under the worktree its creator worked in, or
//! directly under the top-level origin of its chain; see `origin.rs`. [`Model::visual_parent`] is the one "listed under" relation
//! the flatten, reveal, reorder and open checks share.
//!
//! # Other sessions
//!
//! Top-level sessions with no project and no worktree are listed under the
//! "Other Sessions" row ([`NodeKey::Unassigned`]), one [`NodeKey::Directory`]
//! row per working directory (`dirs.rs`), each with its sessions as under a
//! worktree. Only shown sessions are members, so a directory whose last
//! session closes goes away, and the section with its last directory. Place
//! and unplace keep this per event (O(log n) plus a path hash); nothing scans.
//!
//! # Flattening
//!
//! The sidebar renders a virtual list over [`Model::rows`], the flattened
//! visible tree. Re-flattening is O(visible rows) and happens only when the
//! *structure* changed (a node was added/removed under an expanded ancestor,
//! or something was expanded/collapsed): state flips, status changes and
//! title edits, which dominate the event stream, never touch it. Event
//! application only marks the list dirty; [`Model::apply_all`] (or an explicit
//! [`Model::flush`]) re-flattens once per batch.

mod account_proxy;
pub mod attachments;
pub mod canopy;
mod catalogs;
mod dirs;
mod endpoint_form;
mod endpoint_report;
mod endpoints;
mod groups;
#[cfg(test)]
mod groups_tests;
mod harnesses;
mod idle;
mod idle_stats;
#[cfg(test)]
mod idle_tests;
mod ids;
mod import;
mod interrupted;
pub mod limits;
mod mcp_form;
mod mcp_servers;
pub mod nav_filter;
mod origin;
#[cfg(test)]
mod origin_tests;
mod pins;
#[cfg(test)]
mod pins_tests;
mod plugin_manager;
mod plugins;
mod project_input;
mod pull_request;
#[cfg(test)]
mod pull_request_tests;
mod queued;
mod reorder;
#[cfg(test)]
mod reorder_tests;
mod scan;
mod scheduled;
mod session;
mod settings;
#[cfg(test)]
mod tests;
mod toasts;
pub mod typeahead;
mod work;

use std::mem;
use std::path::Path;

use fleet_core::event::EventKind;
use fleet_core::model::{
    Project, SessionState, Worktree, WorktreeState, WorktreeStatus, abbreviate_count,
};
use fleet_core::{
    ProjectId, SessionId, Timestamp, WorktreeGroupId, WorktreeId, pull_request::PullRequest,
};
use fleet_protocol::{EventBody, WorktreeEntry};
use gpui::SharedString;

use crate::prefs::SideWorktrees;

pub use account_proxy::{
    AccountProxyModel, FailureCopy, Field as ProxyField, ProxyDone, ProxyForm, ProxyLoad, ProxyOp,
    ProxyOpKind, failure_copy,
};
pub use canopy::{
    CanopyCard, CanopyFailure, CanopyLoad, CanopyModel, CanopyOp, CanopyOpKind, CanopySignInUpdate,
    Ingest, IngestBlock, TurnSignal, TurnSignalBlock,
};
pub use catalogs::{Refetch as CatalogRefetch, Showing as CatalogsShowing};
pub use dirs::{DirId, short_path};
pub use endpoint_form::{
    AuthKind, BaseUrl, EndpointForm, FormErrors, MapError, NameError, SecretFault, SecretInput,
    SecretProblem, UrlError, classify_secret, parse_base_url, url_hint,
};
pub use endpoint_report::{Report as TestReport, Tone as ReportTone, host_of, report, summary};
pub use endpoints::{
    AccountShare, Done as EndpointDone, EndpointsModel, Finished as EndpointFinished,
    Op as EndpointOp, OpKind as EndpointOpKind, ROUTE_SAMPLE, Rollup, Routes, TestState, Usage,
    usage_of,
};
pub(crate) use harnesses::is_antigravity;
pub use harnesses::{
    ANTIGRAVITY, AgentSignIn, HarnessCatalog, HarnessEntry, effort_label, family_label,
};
pub use idle_stats::{IdleStats, IdleStatsCache, idle_stats};
pub use ids::{IdBuild, IdMap, IdSet, NodeKey, PinPlace, PinnedKey, Row};
pub use import::{
    FlatRow, FlowError, ImportApply, ImportFlow, ImportUpdate, Phase as ImportPhase,
    Retry as ImportRetry, Section as ImportSection, SectionStats, Summary as ImportSummary,
    counts_text, worktrees_text,
};
pub use interrupted::Interrupted;
pub(crate) use interrupted::InterruptedFilter;
pub use limits::{LimitsModel, LimitsState};
pub use mcp_form::{
    AuthKind as McpAuthKind, McpForm, McpFormErrors, McpSave, Pair as McpPair, PairList, SlotField,
    SlotKey, SlotMode, TransportKind,
};
pub use mcp_servers::{
    McpBadge, McpDone, McpFeatures, McpFinished, McpOp, McpOpKind, McpServersModel, McpToggle,
    PluginServer, Removal as McpRemoval, SignIn, SignInPhase, SignInUpdate, badge as mcp_badge,
    is_oauth, plugin_servers, sign_in_failure, toggles as mcp_toggles,
};
pub use nav_filter::NavFilter;
pub use plugin_manager::{
    EnableOffer, Finished, ManagerModel, Outcome, PluginDone, PluginRequest, Review, Running,
    SourceError, SourceForm, SourceKind, UpdateChange, describe_update, effect_label, layout_label,
    provides_summary, redact_url, source_kind, source_summary, usage_summary,
};
pub use plugins::{MemberKind, MemberView, PluginTarget, PluginView, PluginsModel};
pub use project_input::{
    FolderError, PLACEHOLDER as PROJECT_INPUT_PLACEHOLDER, ProjectInput, folder_root,
};
pub use pull_request::{PrInk, PrMark};
pub use queued::{QueuedDelegate, queued_label};
pub use reorder::DropTarget;
pub use scan::{Found, ScanModel, ScanPhase, attachable};
pub use scheduled::ScheduledModel;
pub use session::{Counts, FocusRefusal, FocusRoute, OrderKey, Placement, SessionRow, StateKind};
pub use settings::{
    DaemonPaths, OnRestartModel, PrefsState, Section as SettingsSection, SettingSourcesModel,
    SettingsModel, SourcesState,
};
pub use toasts::{MAX_TOASTS, TOAST_LIFETIME, Toast, ToastTone, Toasts};
pub use work::BackgroundWork;

use idle::{Delta, Kids, Load};
use origin::Origins;

/// A worktree with its observed git status.
#[derive(Debug, Clone, PartialEq)]
pub struct WorktreeNode {
    /// The persisted worktree.
    pub worktree: Worktree,
    /// Latest observed status. Set it with [`WorktreeNode::set_status`], which
    /// keeps [`WorktreeNode::diff_mark`] in step.
    pub status: Option<WorktreeStatus>,
    /// The sidebar's diff stat, formatted when the status arrives so no
    /// frame formats it.
    pub diff_mark: Option<DiffMark>,
    /// The pull request, as the daemon last saw it.
    pub pull_request: Option<Box<PullRequest>>,
    /// The PR glyph and tooltip, formatted when the PR arrives so no frame
    /// formats them.
    pub pr_mark: Option<PrMark>,
}

/// A worktree row's diff stat: the abbreviated `+x` and `−y` of
/// [`DiffStats::total`](fleet_core::model::DiffStats::total), each `None`
/// when zero.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiffMark {
    /// `+1.2k`: lines added.
    pub added: Option<SharedString>,
    /// `−87` (U+2212 MINUS SIGN, not a hyphen): lines removed.
    pub removed: Option<SharedString>,
}

impl DiffMark {
    /// The mark of `status`: `None` when missing, without diff stats (an older
    /// daemon, or not computed yet), or when no line was added or removed.
    #[must_use]
    pub fn of(status: Option<&WorktreeStatus>) -> Option<Self> {
        let status = status?;
        if status.missing {
            return None;
        }
        let total = status.diff.as_ref()?.total();
        let side = |n: u32, sign: char| {
            (n > 0).then(|| SharedString::from(format!("{sign}{}", abbreviate_count(n))))
        };
        let mark = Self {
            added: side(total.added, '+'),
            removed: side(total.removed, '\u{2212}'),
        };
        (mark.added.is_some() || mark.removed.is_some()).then_some(mark)
    }
}

/// Lifecycle feedback on a worktree's page, derived from the daemon's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorktreeNotice<'a> {
    /// Work is in progress; the page supplies the shared working indicator.
    Working {
        /// The operation's words.
        title: &'static str,
        /// What the user can do when it finishes, if needed.
        body: Option<&'static str>,
    },
    /// Setup failed; keep the daemon's reason.
    Failed(&'a str),
}

/// A missing checkout cannot have current diff stats; discard its last scan
/// before the detail page reads the status.
fn without_stale_missing_diff(mut status: WorktreeStatus) -> WorktreeStatus {
    if status.missing {
        status.diff = None;
    }
    status
}

impl WorktreeNode {
    /// A worktree and its status, with the status's diff mark.
    #[must_use]
    pub fn new(worktree: Worktree, status: Option<WorktreeStatus>) -> Self {
        let status = status.map(without_stale_missing_diff);
        let diff_mark = DiffMark::of(status.as_ref());
        Self {
            worktree,
            status,
            diff_mark,
            pull_request: None,
            pr_mark: None,
        }
    }

    /// Replaces the status and its diff mark.
    pub fn set_status(&mut self, status: WorktreeStatus) {
        let status = without_stale_missing_diff(status);
        self.diff_mark = DiffMark::of(Some(&status));
        self.status = Some(status);
    }

    /// Replaces the pull request and its cached sidebar mark.
    pub fn set_pull_request(&mut self, pull_request: Option<Box<PullRequest>>) {
        self.pr_mark = pull_request
            .as_deref()
            .map(|pr| PrMark::of(pr, Timestamp::now()));
        self.pull_request = pull_request;
    }

    /// The lifecycle banner; Ready and Archived need no operation notice.
    #[must_use]
    pub fn lifecycle_notice(&self) -> Option<WorktreeNotice<'_>> {
        match &self.worktree.state {
            WorktreeState::Creating { .. } => Some(WorktreeNotice::Working {
                title: "Setting up this worktree…",
                body: Some("You can start a session when it is ready."),
            }),
            WorktreeState::Removing { .. } => Some(WorktreeNotice::Working {
                title: "This worktree is being removed",
                body: None,
            }),
            WorktreeState::Failed { reason } => Some(WorktreeNotice::Failed(reason)),
            WorktreeState::Ready | WorktreeState::Archived => None,
        }
    }

    /// Why a new session cannot start here. All entry points use this gate.
    #[must_use]
    pub fn session_disabled_reason(&self) -> Option<&str> {
        match &self.worktree.state {
            WorktreeState::Creating { .. } => Some(
                "This worktree is still being set up. You can start a session when it is ready.",
            ),
            WorktreeState::Ready => None,
            WorktreeState::Removing { .. } => Some("This worktree is being removed"),
            WorktreeState::Archived => Some("This worktree is archived"),
            WorktreeState::Failed { reason } => Some(reason),
        }
    }

    /// The branch checked out now: what git last reported (during a rebase,
    /// when HEAD is detached, the branch being rebased), else what the row
    /// recorded.
    #[must_use]
    pub fn branch(&self) -> &str {
        self.status
            .as_ref()
            .and_then(WorktreeStatus::checked_out_branch)
            .unwrap_or(&self.worktree.branch)
    }

    /// The branch a rebase in progress is rewriting, if one is.
    #[must_use]
    pub fn rebasing(&self) -> Option<&str> {
        self.status.as_ref()?.rebasing.as_deref()
    }

    /// What names this worktree in a list or a header: the label the user
    /// gave it, else its branch.
    #[must_use]
    pub fn title(&self) -> &str {
        self.worktree
            .label
            .as_ref()
            .map_or_else(|| self.branch(), fleet_core::WorktreeLabel::as_str)
    }

    /// The branch, when the label took the title's place: the secondary line
    /// that keeps the branch in view. `None` for an unlabelled worktree,
    /// whose title already is the branch.
    #[must_use]
    pub fn secondary_branch(&self) -> Option<&str> {
        self.worktree.label.as_ref().map(|_| self.branch())
    }
}

/// A full listing from the daemon, already converted to model types.
#[derive(Debug, Default)]
pub struct Snapshot {
    /// Every project.
    pub projects: Vec<Project>,
    /// Every worktree with its status.
    pub worktrees: Vec<WorktreeEntry>,
    /// Every session.
    pub sessions: Vec<SessionRow>,
}

/// Which kinds of container start expanded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpandDefaults {
    /// Projects (and the unassigned group).
    pub projects: bool,
    /// Worktrees.
    pub worktrees: bool,
}

impl Default for ExpandDefaults {
    fn default() -> Self {
        Self {
            projects: true,
            worktrees: true,
        }
    }
}

/// What applying an event did, for the caller's bookkeeping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    /// Nothing the summary view tracks changed.
    Ignored,
    /// Content changed; the visible row list is unchanged.
    Content,
    /// The set or order of visible rows may have changed.
    Structure,
}

/// The mirror of the daemon's entities plus the sidebar tree state.
#[derive(Debug, Default)]
pub struct Model {
    projects: IdMap<ProjectId, Project>,
    worktrees: IdMap<WorktreeId, WorktreeNode>,
    sessions: IdMap<SessionId, SessionRow>,
    /// The Antigravity agent's newest sign-in evidence, kept as rows arrive
    /// and across re-lists.
    sign_in: harnesses::SignInWatch,

    /// Projects in daemon order.
    project_order: Vec<(i64, ProjectId)>,
    /// Worktrees in daemon order within each project.
    project_worktrees: IdMap<ProjectId, Vec<(i64, WorktreeId)>>,
    /// Sessions of a project that are in no worktree (top level only).
    project_sessions: IdMap<ProjectId, Vec<OrderKey>>,
    /// Top-level sessions of a worktree (its tabs), in tab order.
    worktree_sessions: IdMap<WorktreeId, Vec<OrderKey>>,
    /// Subagent sessions, nested under the session that delegated them, split
    /// into those with something active in their subtree and those whose whole
    /// subtree is idle (the "Idle Agents" group).
    session_children: IdMap<SessionId, Kids>,
    /// What each member of an idle list currently adds to its parent's
    /// `Kids::idle_failed`: the failed sessions in its subtree. Absent means
    /// nothing (it is not a member, or no failure is in it).
    credited: IdMap<SessionId, u32>,
    /// The "Other Sessions" section: shown top-level sessions with no project
    /// or worktree, by working directory.
    dirs: dirs::Dirs,
    /// Delegates listed under their own place instead of under their parent
    /// (they work elsewhere, or their parent's row is not known), with that
    /// logical parent. Each is in the parent's `Kids::away` and in its place's
    /// `away` list (or its directory's).
    elsewhere: IdMap<SessionId, SessionId>,
    /// Per worktree or project ([`NodeKey::Worktree`], [`NodeKey::Project`]):
    /// the `elsewhere` delegates listed there, after its own sessions, in
    /// order-key order. Not tabs.
    away: IdMap<NodeKey, Vec<OrderKey>>,
    /// Side-worktree grouping (see `origin.rs`).
    origins: Origins,
    /// Worktree groups (see `groups.rs`).
    groups: groups::Groups,
    /// Pinned sessions and worktrees (see `pins.rs`).
    pins: pins::Pins,

    /// Busy and failed sessions strictly below a session (its delegates, and
    /// theirs). Absent means zero. May hold an id whose row has not arrived
    /// yet (a delegate seen before its parent), so out-of-order events
    /// converge.
    below: IdMap<SessionId, Load>,

    project_counts: IdMap<ProjectId, Counts>,
    worktree_counts: IdMap<WorktreeId, Counts>,
    totals: Counts,

    /// Delegations waiting for admission, by delegate id (see `queued.rs`).
    queued: IdMap<SessionId, QueuedDelegate>,
    /// Per parent, its waiting delegates that have no session row yet,
    /// sorted (creation order). Each is a busy delegate in `below`.
    pending: IdMap<SessionId, Vec<SessionId>>,
    /// The sessions a daemon shutdown interrupted, and the page's ticks.
    interrupted: Interrupted,

    defaults: ExpandDefaults,
    /// Per-node overrides of [`Self::defaults`]: `true` = expanded.
    expansion: IdMap<NodeKey, bool>,
    /// The sidebar's search and filter (see `nav_filter.rs`).
    nav: nav_filter::NavState,

    rows: Vec<Row>,
    rows_dirty: bool,
    selection: Option<NodeKey>,
    selected_ix: Option<usize>,
    /// Counts every selection made, even onto the node that was already
    /// selected, so a page that sits over the selection can tell it was
    /// chosen again.
    selection_epoch: u64,

    generation: u64,
    structure_generation: u64,
}

impl Model {
    /// An empty model.
    #[must_use]
    pub fn new(defaults: ExpandDefaults) -> Self {
        Self {
            defaults,
            ..Self::default()
        }
    }

    /// Builds a model from a full listing. O(n log n) in the worst case, O(n)
    /// for lists that arrive in order-key order; meant to run off the UI thread.
    #[must_use]
    pub fn from_snapshot(snapshot: Snapshot, defaults: ExpandDefaults) -> Self {
        let Snapshot {
            projects,
            worktrees,
            sessions,
        } = snapshot;
        let mut m = Self::new(defaults);
        m.projects.reserve(projects.len());
        m.worktrees.reserve(worktrees.len());
        m.sessions.reserve(sessions.len());
        m.project_order.reserve(projects.len());
        for p in projects {
            m.projects.insert(p.id, p);
        }
        for w in worktrees {
            let fleet_protocol::WorktreeEntry {
                worktree,
                status,
                pull_request,
                ..
            } = w;
            let id = worktree.id;
            let mut node = WorktreeNode::new(worktree, status);
            node.set_pull_request(pull_request);
            m.worktrees.insert(id, node);
        }
        // Listing order, so directories are interned in the order they come.
        let listed: Vec<SessionId> = sessions.iter().map(|s| s.id).collect();
        for s in sessions {
            let b = Counts::of_row(&s);
            m.nav.track_closed_other(&s);
            m.account_parts(s.project, s.worktree, b, true);
            if let Some(interruption) = &s.interrupted {
                m.interrupted
                    .insert_with_cause(s.id, s.root, interruption.cause);
            }
            m.sign_in.observe(&s);
            m.sessions.insert(s.id, s);
        }
        // Placed once every row is in: whether a delegate nests depends on
        // its parent's row.
        let placed: Vec<_> = listed
            .iter()
            .filter_map(|id| m.sessions.get(id))
            .map(|s| {
                let place = m.desired_placement(s);
                let away = s.parent.filter(|_| !matches!(place, Placement::Parent(_)));
                let cwd = (place == Placement::Unassigned && !s.hidden).then(|| s.cwd.clone());
                (s.order_key(), place, s.hidden, away, cwd)
            })
            .collect();
        for (key, place, hidden, away, cwd) in placed {
            if let Some(p) = away {
                m.elsewhere.insert(key.1, p);
                m.session_children.entry(p).or_default().away.push(key);
            }
            match place {
                Placement::Parent(p) => {
                    let kids = m.session_children.entry(p).or_default();
                    let list = if hidden {
                        &mut kids.closed
                    } else {
                        &mut kids.active
                    };
                    list.push(key);
                }
                Placement::Worktree(w) if away.is_some() => {
                    m.away.entry(NodeKey::Worktree(w)).or_default().push(key);
                }
                Placement::Worktree(w) => m.worktree_sessions.entry(w).or_default().push(key),
                Placement::Project(p) if away.is_some() => {
                    m.away.entry(NodeKey::Project(p)).or_default().push(key);
                }
                Placement::Project(p) => m.project_sessions.entry(p).or_default().push(key),
                Placement::Unassigned => {
                    if let Some(cwd) = cwd {
                        let dir = m.dirs.intern(&cwd);
                        m.dirs.push_unsorted(dir, key, away.is_some());
                    }
                }
            }
        }
        // Delegates are tallied once every row is in, so the chain walk sees
        // the whole tree whatever order the listing came in.
        let loaded: Vec<(SessionId, Load)> = m
            .sessions
            .values()
            .filter_map(|s| {
                let load = Load::shown(s);
                (!load.is_zero()).then_some((s.parent?, load))
            })
            .collect();
        for (parent, load) in loaded {
            m.shift_direct_work(Some(parent), Delta::enter(load));
            m.shift_load_above(Some(parent), Delta::enter(load), false);
        }
        m.project_order
            .extend(m.projects.values().map(Project::order_key));
        m.project_order.sort_unstable();
        for node in m.worktrees.values() {
            m.project_worktrees
                .entry(node.worktree.project_id)
                .or_default()
                .push(node.worktree.order_key());
            if let Some(g) = node.worktree.group {
                m.groups
                    .members
                    .entry(g)
                    .or_default()
                    .push(node.worktree.order_key());
            }
        }
        for list in m.groups.members.values_mut() {
            list.sort_unstable();
            list.dedup();
        }
        for list in m.project_worktrees.values_mut() {
            list.sort_unstable();
            list.dedup();
        }
        for list in m.project_sessions.values_mut() {
            list.sort_unstable();
            list.dedup();
        }
        for list in m.worktree_sessions.values_mut().chain(m.away.values_mut()) {
            list.sort_unstable();
            list.dedup();
        }
        // Split each parent's delegates now that the tallies are whole.
        let mut kids = mem::take(&mut m.session_children);
        for list in kids.values_mut() {
            list.active.sort_unstable();
            list.active.dedup();
            list.closed.sort_unstable();
            list.closed.dedup();
            list.away.sort_unstable();
            list.away.dedup();
            list.partition(|id| m.idle_subtree(id));
            for &(_, id) in &list.idle {
                let failed = m.subtree_failed(id);
                if failed > 0 {
                    m.credited.insert(id, failed);
                    list.idle_failed += failed;
                }
            }
        }
        m.session_children = kids;
        m.index_pins();
        m.dirs.finish();
        m.origins.rebuild(&m.worktrees, &m.sessions);
        m.bump_structure();
        m.flush();
        m
    }

    /// Carries the user's view state (expansion, selection) over from the
    /// model this one replaces, then re-flattens.
    pub fn inherit_view_state(&mut self, old: &mut Self) {
        self.defaults = old.defaults;
        // A listing has only current rows: keep the sign-in evidence seen.
        self.sign_in.carry(old.sign_in);
        // Directory ids are per model: carry their state over by path, and
        // drop it for a directory this listing does not have.
        let remap =
            |key: NodeKey| key.map_dir(|d| old.dirs.path(d).and_then(|path| self.dirs.get(path)));
        let expansion = mem::take(&mut old.expansion)
            .into_iter()
            .filter_map(|(key, open)| Some((remap(key)?, open)))
            .collect();
        let selection = old.selection.and_then(remap);
        // The query and the filters stay; the results are rebuilt from this
        // listing (a closed directory result is remapped by path).
        let closed = mem::take(&mut old.nav.closed)
            .into_iter()
            .filter_map(remap)
            .collect();
        self.nav.filter = mem::take(&mut old.nav.filter);
        self.nav.closed = closed;
        self.nav.epoch = old.nav.epoch;
        // The kept selection and the selected copy follow it by path.
        self.nav.hold = old
            .nav
            .hold
            .and_then(remap)
            .filter(|&h| selection == Some(h));
        self.nav.pinned_from = old
            .nav
            .pinned_from
            .and_then(|c| match remap(NodeKey::Pinned(c))? {
                NodeKey::Pinned(c) => Some(c),
                _ => None,
            })
            .filter(|c| selection == Some(c.node()));
        self.expansion = expansion;
        self.selection = selection;
        self.selected_ix = old.selected_ix;
        self.selection_epoch = old.selection_epoch;
        self.interrupted.inherit_picks(&mut old.interrupted);
        // A listing can be older than a handoff edit already applied: the
        // record with the higher revision wins, as for single rows.
        for (id, row) in &mut self.sessions {
            if let Some(seen) = old.sessions.get(id)
                && handoff_rev(seen.handoff.as_deref()) > handoff_rev(row.handoff.as_deref())
            {
                row.handoff.clone_from(&seen.handoff);
                keep_routing(row, seen);
            }
        }
        self.origins.mode = old.origins.mode;
        self.carry_unread_groups(old);
        self.collapse_idle_trees();
        self.bump_structure();
        self.flush();
    }

    /// The listing's share of the auto-collapse: a tree that is already fully
    /// idle when it is listed (at startup, or on a relist) closes, as it would
    /// have on its last busy-then-idle transition. A tree the user opened or
    /// closed keeps that choice, and one holding the selection stays open.
    /// O(sessions), like the listing it follows.
    fn collapse_idle_trees(&mut self) {
        let idle: Vec<SessionId> = self
            .sessions
            .values()
            .filter(|row| !matches!(self.placement(row), Placement::Parent(_)) && !row.is_busy())
            .map(|row| row.id)
            .filter(|&id| {
                let key = NodeKey::Session(id);
                !self.expansion.contains_key(&key)
                    && self.tree_expanded(key)
                    && self.child_count(key) > 0
                    && self.busy_below_of(id) == 0
                    && !self.selection_is_delegate_of(id)
            })
            .collect();
        for id in idle {
            self.expansion.insert(NodeKey::Session(id), false);
        }
    }

    // -- accessors ------------------------------------------------------------

    /// Bumped by every applied change (content or structure).
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    /// Bumped whenever [`Self::rows`] changed.
    #[must_use]
    pub const fn structure_generation(&self) -> u64 {
        self.structure_generation
    }

    /// The flattened visible tree.
    #[must_use]
    pub fn rows(&self) -> &[Row] {
        &self.rows
    }

    /// Looks up a project.
    #[must_use]
    pub fn project(&self, id: ProjectId) -> Option<&Project> {
        self.projects.get(&id)
    }

    /// The project last in the user's order, if there is one.
    #[must_use]
    pub fn newest_project(&self) -> Option<ProjectId> {
        self.project_order.last().map(|&(_, id)| id)
    }

    /// Looks up a worktree.
    #[must_use]
    pub fn worktree(&self, id: WorktreeId) -> Option<&WorktreeNode> {
        self.worktrees.get(&id)
    }

    /// Looks up a session.
    #[must_use]
    pub fn session(&self, id: SessionId) -> Option<&SessionRow> {
        self.sessions.get(&id)
    }

    /// The session that created worktree `id` (`Worktree::created_by.session`),
    /// whether or not that session is still known. Views look it up with
    /// [`Model::session`] to tell "navigate to it" from "no longer exists".
    #[must_use]
    pub fn worktree_creator(&self, id: WorktreeId) -> Option<SessionId> {
        self.worktrees
            .get(&id)?
            .worktree
            .created_by
            .as_ref()?
            .session
    }

    /// The parent of session `id` when the session is a delegate listed under
    /// its own worktree instead of under that parent (it works in a different
    /// worktree or directory than its parent). `None` for a top-level session
    /// and for a delegate nested under its parent.
    #[must_use]
    pub fn elsewhere_parent(&self, id: SessionId) -> Option<SessionId> {
        self.elsewhere.get(&id).copied()
    }

    /// How worktrees created by a session are listed (the GUI preference
    /// `side_worktrees`, default off).
    #[must_use]
    pub const fn side_worktrees(&self) -> SideWorktrees {
        self.origins.mode
    }

    /// Chooses how side worktrees are listed; re-flattens the visible rows
    /// when it changes. O(1): the grouping is kept in every mode.
    pub fn set_side_worktrees(&mut self, mode: SideWorktrees) {
        if self.origins.mode == mode {
            return;
        }
        self.origins.mode = mode;
        // The selection's visual ancestors change: open them, so the
        // selected row stays listed instead of the selection moving away.
        if let Some(selected) = self.selection {
            self.open_ancestors(selected);
        }
        self.bump_structure();
        self.flush();
    }

    /// The node `key` is listed under in the sidebar: a nested delegate's
    /// parent; an elsewhere delegate's (or a top-level session's) worktree,
    /// project or directory; a grouped worktree's origin worktree (flat) or
    /// creator's worktree (nested); a worktree's group, else its project; a
    /// group's project. `None` at the top level, and for a node the
    /// model does not hold.
    #[must_use]
    pub fn visual_parent(&self, key: NodeKey) -> Option<NodeKey> {
        Some(match key {
            // The pinned section is not part of the tree's chain either.
            NodeKey::Project(_)
            | NodeKey::Unassigned
            | NodeKey::Pinned(_)
            | NodeKey::PinnedOthers(_)
            | NodeKey::PinDivider => return None,
            NodeKey::Directory(_) => NodeKey::Unassigned,
            NodeKey::Worktree(w) => {
                let project = self.worktrees.get(&w)?.worktree.project_id;
                match (self.origins.group_parent(w), self.group_of(w)) {
                    (Some(r), _) => NodeKey::Worktree(r),
                    (None, Some(g)) => NodeKey::Group(g),
                    (None, None) => NodeKey::Project(project),
                }
            }
            NodeKey::Group(g) => NodeKey::Project(self.groups.by_id.get(&g)?.project_id),
            NodeKey::GroupEmpty(g) => NodeKey::Group(g),
            NodeKey::Session(s) => match self.placement(self.sessions.get(&s)?) {
                Placement::Parent(p) => NodeKey::Session(p),
                Placement::Worktree(w) => NodeKey::Worktree(w),
                Placement::Project(p) => NodeKey::Project(p),
                Placement::Unassigned => self.directory_of(s),
            },
            NodeKey::IdleGroup(s) => NodeKey::Session(s),
            NodeKey::Queued(c) => NodeKey::Session(self.queued.get(&c)?.parent),
        })
    }

    /// Where session `row` is listed now: under its parent when nested, else
    /// its own place (see [`Self::elsewhere_parent`]).
    pub(super) fn placement(&self, row: &SessionRow) -> Placement {
        match row.parent {
            Some(p) if !self.elsewhere.contains_key(&row.id) => Placement::Parent(p),
            _ => row.own_place(),
        }
    }

    /// Where session `row` belongs: under its parent when the parent's row is
    /// known, shown (a closed parent is treated as unknown, as a listing that
    /// leaves closed sessions out would) and works in the same place
    /// (worktree, else project, else directory), else its own place.
    fn desired_placement(&self, row: &SessionRow) -> Placement {
        let place = row.own_place();
        match row.parent {
            Some(p)
                if p != row.id
                    && self.sessions.get(&p).is_some_and(|parent| {
                        !parent.hidden
                            && parent.own_place() == place
                            && (place != Placement::Unassigned || parent.cwd == row.cwd)
                    }) =>
            {
                Placement::Parent(p)
            }
            _ => place,
        }
    }

    /// Moves every direct delegate of `parent` to where it belongs now (its
    /// row arrived, or its place changed). O(children). Whether rows changed.
    fn reseat_children(&mut self, parent: SessionId) -> bool {
        let Some(kids) = self.session_children.get(&parent) else {
            return false;
        };
        let ids: Vec<SessionId> = kids.all().map(|(_, c)| c).collect();
        let mut visible = false;
        for id in ids {
            visible |= self.reseat(id);
        }
        visible
    }

    /// Moves session `id` to [`Self::desired_placement`] if it is elsewhere.
    fn reseat(&mut self, id: SessionId) -> bool {
        let Some(row) = self.sessions.get(&id) else {
            return false;
        };
        let (now, want) = (self.placement(row), self.desired_placement(row));
        if now == want {
            return false;
        }
        let (key, hidden) = (row.order_key(), row.hidden);
        let away_now = self.elsewhere.get(&id).copied();
        let away_want = row.parent.filter(|_| !matches!(want, Placement::Parent(_)));
        let dir_now = (now == Placement::Unassigned)
            .then(|| self.dirs.get(&row.cwd))
            .flatten();
        let dir_want = (want == Placement::Unassigned).then(|| self.dirs.intern(&row.cwd));
        let a = self.unplace_session(key, now, hidden, dir_now, away_now);
        let b = self.place_session(key, want, hidden, dir_want, away_want);
        a == Applied::Structure || b == Applied::Structure
    }

    /// The elsewhere delegates listed under `key` (a worktree or project).
    fn away_list(&self, key: NodeKey) -> &[OrderKey] {
        self.away.get(&key).map_or(&[], Vec::as_slice)
    }

    /// Whether a change of grouping roots shows (grouping on); marks the
    /// rows dirty if so.
    fn origins_changed(&mut self, changed: bool) -> bool {
        let visible = changed && self.origins.on();
        self.rows_dirty |= visible;
        visible
    }

    /// The sessions a daemon shutdown interrupted.
    #[must_use]
    pub const fn interrupted(&self) -> &Interrupted {
        &self.interrupted
    }

    /// The interrupted sessions, to tick and untick rows of the page.
    pub const fn interrupted_mut(&mut self) -> &mut Interrupted {
        &mut self.interrupted
    }

    /// Every session, in no particular order. A full scan: for what the user
    /// asks for (a page that tallies), never for a per-event path.
    pub fn sessions(&self) -> impl Iterator<Item = &SessionRow> {
        self.sessions.values()
    }

    /// The Antigravity agent's sign-in as its sessions' newest evidence
    /// shows it, kept up to date as events arrive (no scan).
    #[must_use]
    pub fn agy_sign_in(&self) -> AgentSignIn {
        self.sign_in.state()
    }

    /// The working directory a "Other Sessions" directory row stands for.
    #[must_use]
    pub fn directory_path(&self, id: DirId) -> Option<&Path> {
        self.dirs.path(id)
    }

    /// The directory row's label: [`short_path`] of its path, made once when
    /// the directory was first seen.
    #[must_use]
    pub fn directory_label(&self, id: DirId) -> Option<&SharedString> {
        self.dirs.label(id)
    }

    /// Session counters of a project (all its sessions, in any worktree).
    #[must_use]
    pub fn project_counts(&self, id: ProjectId) -> Counts {
        self.project_counts.get(&id).copied().unwrap_or_default()
    }

    /// Session counters of a worktree.
    #[must_use]
    pub fn worktree_counts(&self, id: WorktreeId) -> Counts {
        self.worktree_counts.get(&id).copied().unwrap_or_default()
    }

    /// Session counters of the whole model.
    #[must_use]
    pub const fn totals(&self) -> Counts {
        self.totals
    }

    /// Number of worktrees of a project.
    #[must_use]
    pub fn project_worktree_count(&self, id: ProjectId) -> usize {
        self.project_worktrees.get(&id).map_or(0, Vec::len)
    }

    /// `(projects, worktrees, sessions)` held.
    #[must_use]
    pub fn entity_counts(&self) -> (usize, usize, usize) {
        (
            self.projects.len(),
            self.worktrees.len(),
            self.sessions.len(),
        )
    }

    /// Number of direct children a container has in the model (visible or not).
    #[must_use]
    pub fn child_count(&self, key: NodeKey) -> usize {
        match key {
            NodeKey::Project(p) => {
                let groups = self.groups.top.get(&p).map_or(&[][..], Vec::as_slice);
                let in_groups: usize = groups
                    .iter()
                    .map(|&(_, g)| self.group_members(g).len())
                    .sum();
                self.project_worktrees
                    .get(&p)
                    .map_or(0, Vec::len)
                    .saturating_sub(self.origins.grouped_in(p) + in_groups)
                    + groups.len()
                    + self.project_sessions.get(&p).map_or(0, Vec::len)
                    + self.away_list(key).len()
            }
            NodeKey::Group(g) => self.group_members(g).len(),
            NodeKey::Worktree(w) => {
                self.worktree_sessions.get(&w).map_or(0, Vec::len)
                    + self.away_list(key).len()
                    + self.origins.members(w).len()
            }
            NodeKey::Unassigned => self.dirs.listed().len(),
            NodeKey::Directory(d) => self.dirs.sessions(d).len() + self.dirs.away(d).len(),
            // Its delegates, and those still queued without a session.
            NodeKey::Session(s) => {
                self.session_children.get(&s).map_or(0, Kids::len) + self.pending_of(s).len()
            }
            NodeKey::IdleGroup(s) => self.session_children.get(&s).map_or(0, |k| k.idle.len()),
            NodeKey::Pinned(k) => self.pinned_child_count(k),
            // Counted by the last flatten.
            NodeKey::PinnedOthers(_) => self.pins.children.get(&key).copied().unwrap_or(0),
            NodeKey::Queued(_) | NodeKey::GroupEmpty(_) | NodeKey::PinDivider => 0,
        }
    }

    /// Whether `key` is currently expanded.
    #[must_use]
    pub fn is_expanded(&self, key: NodeKey) -> bool {
        if self.nav.walk_all || self.filtering() {
            return self.nav_expanded(key);
        }
        self.tree_expanded(key)
    }

    /// Whether `key` is expanded in the ordinary tree (whatever the filter).
    fn tree_expanded(&self, key: NodeKey) -> bool {
        self.expansion.get(&key).copied().unwrap_or(match key {
            NodeKey::Project(_) | NodeKey::Unassigned => self.defaults.projects,
            NodeKey::Worktree(_) | NodeKey::Session(_) | NodeKey::Directory(_) => {
                self.defaults.worktrees
            }
            // Collapsed until the user (or the selection) opens it. A queued
            // delegate has nothing to open. So is a pinned "Other Sessions".
            NodeKey::IdleGroup(_)
            | NodeKey::Queued(_)
            | NodeKey::GroupEmpty(_)
            | NodeKey::PinnedOthers(_)
            | NodeKey::PinDivider => false,
            // Open unless this user collapsed it (`gui.json`).
            NodeKey::Group(_) => true,
            NodeKey::Pinned(k) => self.pinned_default(k),
        })
    }

    /// The selected node: the tree node when a pinned copy is selected.
    #[must_use]
    pub fn selection(&self) -> Option<NodeKey> {
        self.selection.map(NodeKey::unpinned)
    }

    /// The selected row's key as the row has it: a pinned copy stays one.
    #[must_use]
    pub const fn selected_key(&self) -> Option<NodeKey> {
        self.selection
    }

    /// How many selections have been made (see the field): a page shown over
    /// the selection is closed when this moves.
    #[must_use]
    pub const fn selection_epoch(&self) -> u64 {
        self.selection_epoch
    }

    /// Row index of the selected node, if it is visible.
    #[must_use]
    pub const fn selected_ix(&self) -> Option<usize> {
        self.selected_ix
    }

    // -- events ---------------------------------------------------------------

    /// Applies a batch of events and re-flattens once. Returns how many
    /// changed something.
    pub fn apply_all<I: IntoIterator<Item = EventBody>>(&mut self, events: I) -> usize {
        let mut changed = 0;
        for body in events {
            if self.apply(body) != Applied::Ignored {
                changed += 1;
            }
        }
        self.flush();
        changed
    }

    /// Applies one event. O(1) expected (O(log n + k) when a node is inserted
    /// into or removed from a sibling list of length k). Only *marks* the
    /// flattened rows dirty; call [`Self::flush`] (or use
    /// [`Self::apply_all`]) before reading [`Self::rows`] again.
    pub fn apply(&mut self, body: EventBody) -> Applied {
        let applied = match body {
            EventBody::Session { event, .. } => {
                let at = event.at;
                match event.kind {
                    EventKind::State { state } => self.set_session_state(event.session, state, at),
                    EventKind::TurnStarted { .. } | EventKind::TurnEnded { .. } => {
                        match self.sessions.get_mut(&event.session) {
                            Some(row) => {
                                row.last_active_at = at;
                                Applied::Content
                            }
                            None => Applied::Ignored,
                        }
                    }
                    _ => Applied::Ignored,
                }
            }
            EventBody::SessionUpserted(s) => self.upsert_session(SessionRow::from(s)),
            EventBody::ProjectUpserted(p) => self.upsert_project(p),
            EventBody::ProjectRemoved { id } => self.remove_project(id),
            EventBody::WorktreeUpserted(w) => self.upsert_worktree(w),
            EventBody::WorktreeStatus { id, status, .. } => match self.worktrees.get_mut(&id) {
                // The same status again changes nothing shown.
                Some(node) if node.status.as_ref() == Some(&status) => Applied::Ignored,
                Some(node) => {
                    node.set_status(status);
                    Applied::Content
                }
                None => Applied::Ignored,
            },
            EventBody::WorktreePullRequest {
                id, pull_request, ..
            } => match self.worktrees.get_mut(&id) {
                Some(node) if node.pull_request == pull_request => Applied::Ignored,
                Some(node) => {
                    node.set_pull_request(pull_request);
                    Applied::Content
                }
                None => Applied::Ignored,
            },
            EventBody::WorktreeRemoved { id, .. } => self.remove_worktree(id),
            // Delegation records: the sessions' own parent links and states
            // say most of what the GUI shows; the record adds whether the
            // delegate waits for admission (and is listed before it has a
            // session).
            EventBody::DelegationUpserted(d) => self.upsert_delegation(&d),
            // The plugins panel reads its own state (see `views::plugins`).
            // Both are per-session panels' data: the plugins panel and the
            // open session's slot take them from their own paths. The tree
            // shows no catalog either: the pages that do re-read it
            // (`AppState::refetch_catalogs`).
            //
            // `snapshot_required`: the bridge turns it into a re-list; the
            // model has nothing to do.
            EventBody::SessionPlugins(_)
            | EventBody::SessionCommands(_)
            | EventBody::CatalogChanged(_)
            | EventBody::ScheduledSendUpserted(_)
            | EventBody::BackgroundJobFinished { .. }
            | EventBody::SnapshotRequired { .. } => Applied::Ignored,
            EventBody::WorktreeGroupUpserted(g) => self.upsert_group(g),
            EventBody::WorktreeGroupRemoved { id, .. } => self.remove_group(id),
        };
        if applied != Applied::Ignored {
            self.generation += 1;
            self.nav_touched();
        }
        applied
    }

    /// A handoff edit's answered row. Only its handoff record is the edit's:
    /// the rest can be older than the event stream (a turn that ended since),
    /// so the current row keeps everything else. But a reply on another
    /// harness than the row shows proves a handoff committed (a cancel that
    /// came too late): its routing is the daemon's now, and the row takes it
    /// before the send guard is released, so the next message never goes
    /// to a provider the composer does not show. A reply for a row that is
    /// gone (its worktree was removed) brings nothing back.
    pub fn apply_handoff_reply(&mut self, reply: fleet_core::model::Session) -> Applied {
        let reply = SessionRow::from(reply);
        let Some(current) = self.sessions.get(&reply.id) else {
            return Applied::Ignored;
        };
        // Only a reply at least as new as the shown handoff (its revision;
        // a commit raises it) may change the route: a stale reply never
        // rolls a newer route back.
        let newer =
            handoff_rev(reply.handoff.as_deref()) >= handoff_rev(current.handoff.as_deref());
        let mut row = SessionRow {
            handoff: reply.handoff.clone(),
            ..current.clone()
        };
        if newer && reply.harness != current.harness {
            keep_routing(&mut row, &reply);
        }
        let applied = self.upsert_session(row);
        if applied != Applied::Ignored {
            self.generation += 1;
            self.nav_touched();
        }
        applied
    }

    /// Upserts a session (the model-level operation behind
    /// `SessionUpserted`). A pin or unpin moves no row of the tree, but it
    /// changes the pinned section: the rows are rebuilt.
    pub fn upsert_session(&mut self, new: SessionRow) -> Applied {
        let (id, pinned) = (new.id, new.pinned);
        // A pinned session closed, reopened, moved or reordered changes the
        // pinned section, also where the tree has its place collapsed.
        let moved = pinned
            && self.sessions.get(&id).is_some_and(|old| {
                old.hidden != new.hidden
                    || old.own_place() != new.own_place()
                    || old.order_key() != new.order_key()
                    || old.cwd != new.cwd
            });
        let applied = self.upsert_session_row(new);
        if applied == Applied::Ignored {
            return applied;
        }
        let changed = self.pins.set_session(id, pinned);
        if changed || moved {
            self.rows_dirty = true;
            return Applied::Structure;
        }
        applied
    }

    fn upsert_session_row(&mut self, mut new: SessionRow) -> Applied {
        let id = new.id;
        // Rows can arrive out of order (an answer and the event stream): the
        // handoff record with the highest revision wins, so a late row never
        // brings back a cancelled or replaced handoff.
        if let Some(old) = self.sessions.get(&id)
            && handoff_rev(old.handoff.as_deref()) > handoff_rev(new.handoff.as_deref())
        {
            // An older row than the shown handoff: its route is older too.
            new.handoff.clone_from(&old.handoff);
            keep_routing(&mut new, old);
        }
        // A row the daemon sent again unchanged changes nothing shown.
        if self.sessions.get(&id) == Some(&new) {
            return Applied::Ignored;
        }
        self.sign_in.observe(&new);
        if let Some(interruption) = &new.interrupted {
            self.interrupted
                .insert_with_cause(id, new.root, interruption.cause);
        } else {
            self.interrupted.remove(id);
        }
        let new_counts = Counts::of_row(&new);
        self.nav.track_closed_other(&new);
        let new_place = self.desired_placement(&new);
        let new_away = new
            .parent
            .filter(|_| !matches!(new_place, Placement::Parent(_)));
        let new_dir = (new_place == Placement::Unassigned).then(|| self.dirs.intern(&new.cwd));
        let (new_project, new_worktree) = (new.project, new.worktree);
        let new_key = new.order_key();
        let new_hidden = new.hidden;
        let (new_parent, new_load) = (new.parent, Load::shown(&new));
        // A waiting delegate's row of its own gives way to its session row.
        let unpended = self.session_arrives(id);
        match self
            .sessions
            .get(&id)
            .map(|old| (old.parent, Load::shown(old)))
        {
            Some((parent, load)) if parent == new_parent => {
                if load != new_load {
                    self.shift_direct_work(parent, Delta::between(load, new_load));
                }
            }
            old => {
                if let Some((parent, load)) = old {
                    self.shift_direct_work(parent, Delta::leave(load));
                }
                self.shift_direct_work(new_parent, Delta::enter(new_load));
            }
        }
        let Some(old) = self.sessions.insert(id, new) else {
            self.account_parts(new_project, new_worktree, new_counts, true);
            // Delegates may have arrived before it: their load joins its
            // ancestors' now that the chain is whole.
            let weight = self.weight(id, new_load, new_hidden);
            let moved = self
                .shift_load_above(new_parent, Delta::enter(weight), true)
                .moved;
            let placed = self.place_session(new_key, new_place, new_hidden, new_dir, new_away);
            // Delegates that arrived first, listed by their own place, nest
            // under it now if they work where it does.
            let adopted = self.reseat_children(id);
            let changed = self
                .origins
                .session_moved(id, &self.worktrees, &self.sessions);
            let grouped = self.origins_changed(changed);
            return if moved || unpended || adopted || grouped {
                Applied::Structure
            } else {
                placed
            };
        };
        let old_load = Load::shown(&old);
        let old_counts = Counts::of_row(&old);
        let old_place = self.placement(&old);
        let old_away = self.elsewhere.get(&id).copied();
        let old_dir = (old_place == Placement::Unassigned)
            .then(|| self.dirs.get(&old.cwd))
            .flatten();
        let unmoved = old_place == new_place
            && old_away == new_away
            && old.project == new_project
            && old.worktree == new_worktree
            && old.order_key() == new_key
            && old.hidden == new_hidden
            && old_dir == new_dir;
        if unmoved {
            if old_counts != new_counts {
                self.account_parts(new_project, new_worktree, old_counts, false);
                self.account_parts(new_project, new_worktree, new_counts, true);
            }
            if old_load != new_load && self.load_changed(id, old_load, new_load) {
                return Applied::Structure;
            }
            return Applied::Content;
        }
        self.account_parts(old.project, old.worktree, old_counts, false);
        self.account_parts(new_project, new_worktree, new_counts, true);
        // A moved session takes its load (itself and what is below it) from
        // the old chain to the new one; closing it takes its load out, and
        // reopening puts it back. A move is not an activity transition, so it
        // never auto-collapses.
        let left = self.weight(id, old_load, old.hidden);
        let joined = self.weight(id, new_load, new_hidden);
        let left = self.shift_load_above(old.parent, Delta::leave(left), true);
        let joined = self.shift_load_above(new_parent, Delta::enter(joined), true);
        let a = self.unplace_session(old.order_key(), old_place, old.hidden, old_dir, old_away);
        let b = self.place_session(new_key, new_place, new_hidden, new_dir, new_away);
        // Its own place changed, or it was closed or reopened: its
        // delegates may nest under it now, or no longer.
        let own_moved = self.sessions.get(&id).is_some_and(|new| {
            new.own_place() != old.own_place()
                || new.hidden != old.hidden
                || (new.own_place() == Placement::Unassigned && new.cwd != old.cwd)
        });
        let kids = own_moved && self.reseat_children(id);
        let changed = old.worktree != new_worktree
            && self
                .origins
                .session_moved(id, &self.worktrees, &self.sessions);
        let grouped = self.origins_changed(changed);
        if left.moved
            || joined.moved
            || kids
            || grouped
            || a == Applied::Structure
            || b == Applied::Structure
        {
            Applied::Structure
        } else {
            Applied::Content
        }
    }

    fn set_session_state(&mut self, id: SessionId, state: SessionState, at: Timestamp) -> Applied {
        let Some(row) = self.sessions.get_mut(&id) else {
            return Applied::Ignored;
        };
        let old_counts = Counts::of_row(row);
        let old_load = Load::shown(row);
        row.state = state;
        let new_counts = Counts::of_row(row);
        self.nav.track_closed_other(row);
        let new_load = Load::shown(row);
        row.last_active_at = at;
        self.sign_in.observe(row);
        let (p, w, parent) = (row.project, row.worktree, row.parent);
        self.shift_direct_work(parent, Delta::between(old_load, new_load));
        if old_counts != new_counts {
            self.account_parts(p, w, old_counts, false);
            self.account_parts(p, w, new_counts, true);
        }
        if old_load != new_load && self.load_changed(id, old_load, new_load) {
            return Applied::Structure;
        }
        Applied::Content
    }

    /// Adjusts only the direct parent's drawer count, never the ancestors'.
    fn shift_direct_work(&mut self, parent: Option<SessionId>, delta: Delta) {
        if let Some(parent) = parent {
            let kids = self.session_children.entry(parent).or_default();
            kids.work = kids.work.apply(delta);
        }
    }

    /// What session `id`'s subtree weighs in its ancestors' tallies: its own
    /// (shown) load and everything below it, or nothing while it is closed.
    fn weight(&self, id: SessionId, own: Load, hidden: bool) -> Load {
        if hidden {
            Load::default()
        } else {
            own.plus(self.below_of(id))
        }
    }

    /// The load strictly below `id`.
    fn below_of(&self, id: SessionId) -> Load {
        self.below.get(&id).copied().unwrap_or_default()
    }

    /// Busy sessions strictly below `id`.
    fn busy_below_of(&self, id: SessionId) -> u32 {
        self.below_of(id).busy
    }

    /// Whether `id`'s whole subtree is idle: it is shown, an idle agent, and
    /// so is everything below it. These are the delegates the "Idle Agents"
    /// row holds.
    fn idle_subtree(&self, id: SessionId) -> bool {
        self.sessions
            .get(&id)
            .is_some_and(|row| !row.hidden && row.is_idle_agent() && self.below_of(id).busy == 0)
    }

    /// Failed sessions in `id`'s subtree, itself included.
    fn subtree_failed(&self, id: SessionId) -> u32 {
        let own = self.sessions.get(&id).map_or(0, |row| Load::of(row).failed);
        own + self.below_of(id).failed
    }

    /// Failed sessions inside the "Idle Agents" row of `parent`: its members
    /// and everything folded below them.
    #[must_use]
    pub fn failed_in_group(&self, parent: SessionId) -> u32 {
        self.session_children
            .get(&parent)
            .map_or(0, |kids| kids.idle_failed)
    }

    /// Brings `id`'s share of its parent's `idle_failed` in line with its
    /// subtree now: its failed sessions while it is a member of the idle list,
    /// nothing otherwise. O(1). Call it after anything that can change either.
    fn recredit(&mut self, id: SessionId) {
        let Some(row) = self.sessions.get(&id) else {
            return;
        };
        let Some(parent) = row.parent else {
            return;
        };
        // Only a member of the parent's idle list is credited: an elsewhere
        // delegate is in no list of its parent.
        let key = row.order_key();
        let member = self
            .session_children
            .get(&parent)
            .is_some_and(|kids| kids.idle.binary_search(&key).is_ok());
        let now = if member { self.subtree_failed(id) } else { 0 };
        let before = if now == 0 {
            self.credited.remove(&id)
        } else {
            self.credited.insert(id, now)
        }
        .unwrap_or(0);
        if before != now
            && let Some(kids) = self.session_children.get_mut(&parent)
        {
            kids.idle_failed = (kids.idle_failed + now).saturating_sub(before);
        }
    }

    /// Takes `id`'s share back from `parent`'s `idle_failed`: it is leaving
    /// the parent's lists.
    fn uncredit(&mut self, id: SessionId, parent: SessionId) {
        let share = self.credited.remove(&id).unwrap_or(0);
        if let Some(kids) = self.session_children.get_mut(&parent) {
            kids.idle_failed = kids.idle_failed.saturating_sub(share);
        }
    }

    /// Applies `delta` to the load below `parent` and each of its ancestors.
    /// With `reseat`, an ancestor whose subtree just became idle (or busy)
    /// moves between its own parent's lists, and every ancestor's share of its
    /// parent's failed count follows. Bounded by [`MAX_NESTING`], so a
    /// parent cycle cannot hang it.
    fn shift_load_above(&mut self, parent: Option<SessionId>, delta: Delta, reseat: bool) -> Shift {
        let mut shift = Shift::default();
        let mut cur = parent;
        for _ in 0..=MAX_NESTING {
            let Some(id) = cur else { break };
            let old = self.below_of(id);
            let new = old.apply(delta);
            if new.is_zero() {
                self.below.remove(&id);
            } else if new != old {
                self.below.insert(id, new);
            }
            let Some(row) = self.sessions.get(&id) else {
                break;
            };
            let (parent, own_idle, hidden) = (row.parent, row.is_idle_agent(), row.hidden);
            if reseat {
                // The subtree of an idle agent crosses between idle and busy
                // exactly when the busy count under it crosses zero.
                if own_idle && (old.busy == 0) != (new.busy == 0) {
                    shift.moved |= self.settle(id, new.busy == 0);
                }
                self.recredit(id);
            }
            // A closed session's subtree is out of its ancestors' tallies.
            if hidden {
                break;
            }
            cur = parent;
        }
        shift
    }

    /// Files delegate `id` in its parent's idle or busy list. Returns
    /// whether that changed the visible rows.
    fn settle(&mut self, id: SessionId, idle: bool) -> bool {
        let Some(row) = self.sessions.get(&id) else {
            return false;
        };
        let (key, hidden) = (row.order_key(), row.hidden);
        let Placement::Parent(parent) = self.placement(row) else {
            return false;
        };
        let moved = self
            .session_children
            .get_mut(&parent)
            .is_some_and(|kids| kids.settle(key, idle));
        let visible = moved && !hidden && self.container_open(NodeKey::Session(parent));
        self.rows_dirty |= visible;
        visible
    }

    /// Session `id`'s own load changed from `old` to `new` (its row already
    /// holds the new state). Keeps the ancestors' tallies and idle groups and,
    /// when it stopped being busy and that left its whole tree idle, collapses
    /// the tree. Returns whether rows changed.
    fn load_changed(&mut self, id: SessionId, old: Load, new: Load) -> bool {
        let Some(parent) = self.sessions.get(&id).map(|row| row.parent) else {
            return false;
        };
        let mut moved = false;
        // With nothing busy below it, its own flip decides which list it is in.
        if (old.busy == 0) != (new.busy == 0) && self.below_of(id).busy == 0 {
            moved |= self.settle(id, new.busy == 0);
        }
        self.recredit(id);
        let shift = self.shift_load_above(parent, Delta::between(old, new), true);
        moved |= shift.moved;
        if old.busy > 0 && new.busy == 0 {
            moved |= self.collapse_roots_from(id);
        }
        moved
    }

    /// Tries the auto-collapse on each visual root at or above `id`: the
    /// root of the tree it is listed in (a top-level session, or a delegate
    /// listed under its own worktree), and those its logical ancestors are
    /// listed in. Stops at a closed session, as the tallies do. O(depth).
    fn collapse_roots_from(&mut self, id: SessionId) -> bool {
        let mut cur = Some(id);
        let mut moved = false;
        for _ in 0..=MAX_NESTING {
            let Some(row) = cur.and_then(|c| self.sessions.get(&c)) else {
                break;
            };
            let (sid, parent, hidden) = (row.id, row.parent, row.hidden);
            if !matches!(self.placement(row), Placement::Parent(_)) {
                moved |= self.collapse_if_idle(sid);
            }
            if hidden {
                break;
            }
            cur = parent;
        }
        moved
    }

    /// The auto-collapse: closes the tree rooted at `root` if it has
    /// delegates, is open, and nothing in it is busy, unless the selection is
    /// one of its delegates (collapsing would hide the selected row). Returns
    /// whether the flattened rows must be rebuilt.
    fn collapse_if_idle(&mut self, root: SessionId) -> bool {
        let key = NodeKey::Session(root);
        let Some(row) = self.sessions.get(&root) else {
            return false;
        };
        if matches!(self.placement(row), Placement::Parent(_))
            || row.is_busy()
            || self.busy_below_of(root) > 0
            || self.child_count(key) == 0
            || !self.tree_expanded(key)
            || self.selection_is_delegate_of(root)
        {
            return false;
        }
        let visible = self.container_open(key);
        self.expansion.insert(key, false);
        self.rows_dirty |= visible;
        visible
    }

    /// Whether the selection is a delegate (at any depth) listed in the tree
    /// of visual root `root`, or the "Idle Agents" row of one of its
    /// sessions.
    fn selection_is_delegate_of(&self, root: SessionId) -> bool {
        match self.selection {
            Some(NodeKey::Session(s)) => s != root && self.tab_root(s) == Some(root),
            Some(NodeKey::IdleGroup(parent)) => self.tab_root(parent) == Some(root),
            Some(NodeKey::Queued(child)) => self
                .queued
                .get(&child)
                .is_some_and(|q| self.tab_root(q.parent) == Some(root)),
            _ => false,
        }
    }

    fn upsert_project(&mut self, p: Project) -> Applied {
        let id = p.id;
        let Some(old_key) = self.projects.get(&id).map(Project::order_key) else {
            let key = p.order_key();
            self.projects.insert(id, p);
            insert_sorted(&mut self.project_order, key);
            self.rows_dirty = true;
            return Applied::Structure;
        };
        if self.projects.get(&id) == Some(&p) {
            return Applied::Ignored;
        }
        let new_key = p.order_key();
        self.projects.insert(id, p);
        if old_key == new_key {
            Applied::Content
        } else {
            remove_sorted(&mut self.project_order, old_key);
            insert_sorted(&mut self.project_order, new_key);
            self.rows_dirty = true;
            Applied::Structure
        }
    }

    fn upsert_worktree(&mut self, w: Worktree) -> Applied {
        let (id, pinned) = (w.id, w.pinned);
        let fresh = !self.worktrees.contains_key(&id);
        let applied = self.upsert_worktree_row(w);
        if applied == Applied::Ignored {
            return applied;
        }
        // A worktree that arrives after its pinned sessions (a re-list in
        // pages) lets the section list them.
        let changed = self.pins.set_worktree(id, pinned);
        if changed || (fresh && self.holds_pin(id)) {
            self.rows_dirty = true;
            return Applied::Structure;
        }
        applied
    }

    fn upsert_worktree_row(&mut self, w: Worktree) -> Applied {
        let id = w.id;
        let project = w.project_id;
        let Some(node) = self.worktrees.get(&id) else {
            let key = w.order_key();
            self.groups.add_member(w.group, key);
            self.worktrees.insert(id, WorktreeNode::new(w, None));
            insert_sorted(self.project_worktrees.entry(project).or_default(), key);
            // Sessions may have arrived first; their counters are keyed by
            // worktree id already, so nothing to recount.
            let changed = self
                .origins
                .worktree_changed(id, None, &self.worktrees, &self.sessions);
            if self.origins_changed(changed) || self.container_open(NodeKey::Project(project)) {
                self.rows_dirty = true;
                return Applied::Structure;
            }
            return Applied::Content;
        };
        if node.worktree == w {
            return Applied::Ignored;
        }
        // Read the old parent and key before replacing the stored entity.
        let old_project = node.worktree.project_id;
        let old_key = node.worktree.order_key();
        let new_key = w.order_key();
        let old_creator = node.worktree.created_by.as_ref().and_then(|c| c.session);
        let recreated = old_creator != w.created_by.as_ref().and_then(|c| c.session);
        let reparented = old_project != project;
        let reordered = old_key != new_key;
        let old_group = node.worktree.group;
        let regrouped_explicitly = old_group != w.group;
        // A grouped worktree tops its creation chain (`groups.rs`).
        let chain_top_changed = old_group.is_some() != w.group.is_some();
        if regrouped_explicitly || reordered {
            self.groups.drop_member(old_group, old_key);
            self.groups.add_member(w.group, new_key);
        }
        if let Some(node) = self.worktrees.get_mut(&id) {
            node.worktree = w;
        }
        // Only a new creator or project can change a grouping root.
        let regrouped = (recreated || reparented || chain_top_changed)
            && self
                .origins
                .worktree_changed(id, old_creator, &self.worktrees, &self.sessions);
        let resorted = reordered && self.origins.reordered(id, old_key, new_key);
        let grouped = self.origins_changed(regrouped || resorted);
        if reparented {
            if let Some(list) = self.project_worktrees.get_mut(&old_project) {
                remove_sorted(list, old_key);
            }
            insert_sorted(self.project_worktrees.entry(project).or_default(), new_key);
            self.rows_dirty = true;
            Applied::Structure
        } else if reordered {
            if let Some(list) = self.project_worktrees.get_mut(&project) {
                remove_sorted(list, old_key);
            }
            insert_sorted(self.project_worktrees.entry(project).or_default(), new_key);
            let visible = self.container_open(NodeKey::Project(project));
            self.structure_applied(visible || grouped)
        } else if regrouped_explicitly {
            let visible = self.container_open(NodeKey::Project(project));
            self.structure_applied(visible || grouped)
        } else {
            self.structure_applied(grouped)
        }
    }

    fn remove_worktree(&mut self, id: WorktreeId) -> Applied {
        let Some(node) = self.worktrees.remove(&id) else {
            return Applied::Ignored;
        };
        let project = node.worktree.project_id;
        let mut visible = self.container_open(NodeKey::Project(project));
        if let Some(list) = self.project_worktrees.get_mut(&project) {
            remove_sorted(list, node.worktree.order_key());
        }
        self.groups
            .drop_member(node.worktree.group, node.worktree.order_key());
        for (_, sid) in self.worktree_sessions.remove(&id).unwrap_or_default() {
            self.remove_session_tree(sid);
        }
        for (_, sid) in self.away.remove(&NodeKey::Worktree(id)).unwrap_or_default() {
            self.remove_session_tree(sid);
        }
        self.worktree_counts.remove(&id);
        self.expansion.remove(&NodeKey::Worktree(id));
        self.expansion.remove(&NodeKey::Worktree(id).pinned_copy());
        self.expansion
            .remove(&NodeKey::PinnedOthers(PinPlace::Worktree(id)));
        if self.pins.set_worktree(id, false) {
            visible = true;
        }
        let creator = node.worktree.created_by.as_ref().and_then(|c| c.session);
        let changed = self
            .origins
            .worktree_removed(id, creator, &self.worktrees, &self.sessions);
        visible |= self.origins_changed(changed);
        if visible {
            self.rows_dirty = true;
            Applied::Structure
        } else {
            Applied::Content
        }
    }

    fn remove_project(&mut self, id: ProjectId) -> Applied {
        let Some(project) = self.projects.remove(&id) else {
            return Applied::Ignored;
        };
        remove_sorted(&mut self.project_order, project.order_key());
        for (_, wid) in self.project_worktrees.remove(&id).unwrap_or_default() {
            self.remove_worktree(wid);
        }
        for (_, sid) in self.project_sessions.remove(&id).unwrap_or_default() {
            self.remove_session_tree(sid);
        }
        for (_, sid) in self.away.remove(&NodeKey::Project(id)).unwrap_or_default() {
            self.remove_session_tree(sid);
        }
        self.project_counts.remove(&id);
        self.expansion.remove(&NodeKey::Project(id));
        self.remove_project_groups(id);
        self.rows_dirty = true;
        Applied::Structure
    }

    /// Removes a session and the subagents nested under it from the maps.
    /// Delegates listed at their own place (in a parent's `away` list) stay
    /// there with an unknown parent, as a re-list would seat them. Not from
    /// the sibling list it was in (callers drop that list or unplace first),
    /// except that an elsewhere session leaves its place's list.
    fn remove_session_tree(&mut self, id: SessionId) {
        if let Some(row) = self.sessions.get(&id) {
            // The whole subtree leaves its ancestors' load.
            let (parent, own) = (row.parent, Load::shown(row));
            let weight = self.weight(id, own, row.hidden);
            self.shift_direct_work(parent, Delta::leave(own));
            self.shift_load_above(parent, Delta::leave(weight), true);
        }
        let mut stack = vec![id];
        while let Some(sid) = stack.pop() {
            if let Some(&parent) = self.elsewhere.get(&sid)
                && let Some(row) = self.sessions.get(&sid)
            {
                let (key, place, hidden) = (row.order_key(), row.own_place(), row.hidden);
                let dir = (place == Placement::Unassigned)
                    .then(|| self.dirs.get(&row.cwd))
                    .flatten();
                let gone = self.unplace_session(key, place, hidden, dir, Some(parent));
                self.rows_dirty |= gone == Applied::Structure;
            }
            self.below.remove(&sid);
            self.credited.remove(&sid);
            self.interrupted.remove(sid);
            self.forget_queued_under(sid);
            if let Some(row) = self.sessions.remove(&sid) {
                self.nav.closed_other_attention.remove(&sid);
                self.account_parts(row.project, row.worktree, Counts::of_row(&row), false);
                let changed = self
                    .origins
                    .session_moved(sid, &self.worktrees, &self.sessions);
                self.origins_changed(changed);
            }
            self.expansion.remove(&NodeKey::Session(sid));
            self.expansion.remove(&NodeKey::IdleGroup(sid));
            self.expansion.remove(&NodeKey::Session(sid).pinned_copy());
            self.expansion
                .remove(&NodeKey::IdleGroup(sid).pinned_copy());
            self.rows_dirty |= self.pins.set_session(sid, false);
            // Delegates listed at their own place stay there: their place
            // still exists, and a re-list would seat them there too.
            if let Some(children) = self.session_children.remove(&sid) {
                stack.extend(children.nested().map(|(_, c)| c));
            }
        }
    }

    // -- placement and counters -------------------------------------------------

    /// Files a session in its parent's list. A closed delegate goes to its
    /// parent's closed list and a closed "Other Sessions" one nowhere: neither
    /// is shown or counted. `dir` is the session's directory when `place` is
    /// [`Placement::Unassigned`]. `away` is the logical parent of a delegate
    /// listed at its own place: it goes to that place's `away` list, after
    /// the place's own sessions, and to the parent's `Kids::away`.
    fn place_session(
        &mut self,
        key: OrderKey,
        place: Placement,
        hidden: bool,
        dir: Option<DirId>,
        away: Option<SessionId>,
    ) -> Applied {
        if let Some(p) = away {
            self.elsewhere.insert(key.1, p);
            insert_sorted(&mut self.session_children.entry(p).or_default().away, key);
        }
        let open = match place {
            Placement::Parent(p) if hidden => {
                let kids = self.session_children.entry(p).or_default();
                insert_sorted(&mut kids.closed, key);
                false
            }
            Placement::Parent(p) => {
                let idle = self.idle_subtree(key.1);
                self.session_children
                    .entry(p)
                    .or_default()
                    .insert(key, idle);
                self.recredit(key.1);
                self.container_open(NodeKey::Session(p))
            }
            Placement::Worktree(w) => {
                let list = match away {
                    Some(_) => self.away.entry(NodeKey::Worktree(w)).or_default(),
                    None => self.worktree_sessions.entry(w).or_default(),
                };
                insert_sorted(list, key);
                self.container_open(NodeKey::Worktree(w))
            }
            Placement::Project(p) => {
                let list = match away {
                    Some(_) => self.away.entry(NodeKey::Project(p)).or_default(),
                    None => self.project_sessions.entry(p).or_default(),
                };
                insert_sorted(list, key);
                // The pinned section lists a project's own sessions apart
                // from its worktrees.
                self.container_open_at(NodeKey::Project(p), 0)
                    || self.pin_shows(NodeKey::PinnedOthers(PinPlace::Project(p)))
            }
            Placement::Unassigned => match dir.filter(|_| !hidden) {
                // A directory row appears with its first member, and the
                // section row with its first directory.
                Some(d) if self.dirs.insert(d, key, away.is_some()) => {
                    self.dirs.listed().len() == 1 || self.is_expanded(NodeKey::Unassigned)
                }
                Some(d) => self.container_open(NodeKey::Directory(d)),
                None => false,
            },
        };
        self.structure_applied(open && !hidden)
    }

    /// Takes a session out of the lists [`Self::place_session`] put it in.
    fn unplace_session(
        &mut self,
        key: OrderKey,
        place: Placement,
        hidden: bool,
        dir: Option<DirId>,
        away: Option<SessionId>,
    ) -> Applied {
        if let Some(p) = away {
            self.elsewhere.remove(&key.1);
            if let Some(kids) = self.session_children.get_mut(&p) {
                remove_sorted(&mut kids.away, key);
            }
        }
        let open = match place {
            Placement::Parent(p) => {
                if let Some(kids) = self.session_children.get_mut(&p) {
                    kids.remove(key);
                }
                self.uncredit(key.1, p);
                self.container_open(NodeKey::Session(p))
            }
            Placement::Worktree(w) => {
                let list = match away {
                    Some(_) => self.away.get_mut(&NodeKey::Worktree(w)),
                    None => self.worktree_sessions.get_mut(&w),
                };
                if let Some(list) = list {
                    remove_sorted(list, key);
                }
                self.container_open(NodeKey::Worktree(w))
            }
            Placement::Project(p) => {
                let list = match away {
                    Some(_) => self.away.get_mut(&NodeKey::Project(p)),
                    None => self.project_sessions.get_mut(&p),
                };
                if let Some(list) = list {
                    remove_sorted(list, key);
                }
                // The pinned section lists a project's own sessions apart
                // from its worktrees.
                self.container_open_at(NodeKey::Project(p), 0)
                    || self.pin_shows(NodeKey::PinnedOthers(PinPlace::Project(p)))
            }
            Placement::Unassigned => match dir.filter(|_| !hidden) {
                Some(d) if self.dirs.remove(d, key, away.is_some()) => {
                    self.dirs.listed().is_empty() || self.is_expanded(NodeKey::Unassigned)
                }
                Some(d) => self.container_open(NodeKey::Directory(d)),
                None => false,
            },
        };
        self.structure_applied(open && !hidden)
    }

    fn structure_applied(&mut self, visible: bool) -> Applied {
        if visible {
            self.rows_dirty = true;
            Applied::Structure
        } else {
            Applied::Content
        }
    }

    /// Whether the children of `key` are part of the flattened rows right now,
    /// in the tree or (possibly) in the pinned section.
    fn container_open(&self, key: NodeKey) -> bool {
        self.container_open_at(key, 0) || self.pin_shows(key)
    }

    /// [`Self::container_open`] at ancestor `depth`. A chain longer than
    /// [`MAX_NESTING`] is treated as closed: the daemon never nests that deep,
    /// so a longer chain is a parent cycle or corrupt data, and walking it
    /// would not terminate (or would overflow the stack).
    fn container_open_at(&self, key: NodeKey, depth: usize) -> bool {
        if depth > usize::from(MAX_ROW_DEPTH) {
            return false;
        }
        let held = match key {
            NodeKey::Project(p) => self.projects.contains_key(&p),
            NodeKey::Worktree(w) => self.worktrees.contains_key(&w),
            NodeKey::Session(s) => self.sessions.get(&s).is_some_and(|row| !row.hidden),
            NodeKey::Unassigned | NodeKey::Directory(_) | NodeKey::IdleGroup(_) => true,
            NodeKey::Group(g) => self.groups.by_id.contains_key(&g),
            NodeKey::Queued(_)
            | NodeKey::GroupEmpty(_)
            | NodeKey::Pinned(_)
            | NodeKey::PinnedOthers(_)
            | NodeKey::PinDivider => false,
        };
        held && self.is_expanded(key)
            && self
                .visual_parent(key)
                .is_none_or(|up| self.container_open_at(up, depth + 1))
    }

    fn account_parts(
        &mut self,
        project: Option<ProjectId>,
        worktree: Option<WorktreeId>,
        b: Counts,
        add: bool,
    ) {
        let apply = |c: &mut Counts| if add { c.add(b) } else { c.sub(b) };
        apply(&mut self.totals);
        if let Some(p) = project {
            apply(self.project_counts.entry(p).or_default());
        }
        if let Some(w) = worktree {
            apply(self.worktree_counts.entry(w).or_default());
        }
    }

    // -- flattening -----------------------------------------------------------

    /// Re-flattens if anything structural changed. Returns whether it did.
    pub fn flush(&mut self) -> bool {
        if !self.rows_dirty && !self.selection_lost() {
            return false;
        }
        self.flatten();
        true
    }

    // Nav selection: the state model.
    //
    // State: `filtering` (a query or filter is on); `selection` (a node, or
    // while filtering the node of a pinned copy, whose copy is kept in
    // `nav.pinned_from`); `expansion` (the tree's; while filtering only the
    // idle auto-collapse and Expand/Collapse All write it, never a reveal, a
    // chevron or a key); `nav.closed` (results the person
    // closed, written only by `set_expanded` while filtering, cleared by a
    // query or filter change); `nav.hold` (a live selection with no row).
    //
    // Transitions: filter on/change keeps the selection (no row if hidden);
    // filter off selects the pinned copy again, else holds a live selection
    // the tree hides; a chevron or Left/Right changes `nav.closed` while
    // filtering, else `expansion`; a reveal (a tab chosen, the keyboard)
    // opens `expansion` only when not filtering and never `nav.closed`; a
    // relist carries all of it for the same selection, directory ids
    // remapped by path; a close or removal moves the selection once the node
    // is no longer live (`node_live`: a row of the tree or the pinned section
    // with every row open).

    /// Whether the selection has no row and its node is no longer live: a
    /// change that moves no row still has to move the selection. O(depth).
    fn selection_lost(&self) -> bool {
        self.selected_ix.is_none() && self.selection_closed()
    }

    /// Whether the selected row is no longer live, judged as the pinned copy
    /// it stands for while filtering (`nav.pinned_from`).
    fn selection_closed(&self) -> bool {
        let key = match (self.selection, self.nav.pinned_from) {
            (Some(node), Some(copy)) if node == copy.node() => Some(NodeKey::Pinned(copy)),
            (key, _) => key,
        };
        key.is_some_and(|key| !self.node_live(key))
    }

    /// Whether `key` is a row of the unfiltered tree, or of the pinned
    /// section, with every container open: its node exists (a closed session
    /// does not) and so does every visual ancestor; an "Idle Agents" row also
    /// needs idle delegates and no outer group around its session (groups
    /// never nest). O(depth).
    fn node_live(&self, key: NodeKey) -> bool {
        match key {
            NodeKey::PinnedOthers(place) => return self.pinned_others_live(place),
            NodeKey::Pinned(PinnedKey::IdleGroup(s)) if self.pinned_idle_live(s) => return true,
            _ => {}
        }
        let mut cur = key.unpinned();
        for _ in 0..=MAX_ROW_DEPTH {
            let own = match cur {
                NodeKey::Session(id) => self.sessions.get(&id).is_some_and(|s| !s.hidden),
                NodeKey::Worktree(w) => self.worktrees.contains_key(&w),
                NodeKey::Project(p) => return self.projects.contains_key(&p),
                NodeKey::Group(g) => self.group(g).is_some(),
                NodeKey::GroupEmpty(g) => {
                    self.group(g).is_some() && self.group_members(g).is_empty()
                }
                NodeKey::IdleGroup(s) => {
                    self.session_children
                        .get(&s)
                        .is_some_and(|k| !k.idle.is_empty())
                        && !self.in_idle_group(s, false)
                }
                NodeKey::Queued(c) => self.queued.contains_key(&c),
                NodeKey::Directory(d) => return self.dirs.listed_at(d).is_ok(),
                NodeKey::Unassigned => return !self.dirs.listed().is_empty(),
                NodeKey::Pinned(_) | NodeKey::PinnedOthers(_) | NodeKey::PinDivider => {
                    return false;
                }
            };
            match self.visual_parent(cur) {
                Some(parent) if own => cur = parent,
                _ => return false,
            }
        }
        false
    }

    /// Whether session `s`, or a session above it, is a member of its
    /// parent's "Idle Agents" row. In the pinned section (`pinned`) the chain
    /// starts again at a pinned session. O(depth log delegates).
    fn in_idle_group(&self, s: SessionId, pinned: bool) -> bool {
        let mut cur = s;
        for _ in 0..=MAX_DEPTH {
            if pinned && self.pinned_session(cur) {
                return false;
            }
            let Some(parent) = self.nested_parent(cur) else {
                return false;
            };
            let member = self
                .sessions
                .get(&cur)
                .zip(self.session_children.get(&parent));
            if member.is_some_and(|(row, kids)| kids.idle.binary_search(&row.order_key()).is_ok()) {
                return true;
            }
            cur = parent;
        }
        false
    }

    fn bump_structure(&mut self) {
        self.rows_dirty = true;
        self.generation += 1;
    }

    /// Rebuilds [`Self::rows`] from the maps in O(visible rows).
    fn flatten(&mut self) {
        let filtering = self.filtering();
        // While filtering, the pinned section is not listed: a selected copy
        // stands for its node in the tree.
        // It is selected again when the filter clears, if still the node.
        if filtering {
            if let Some(NodeKey::Pinned(copy)) = self.selection {
                self.nav.pinned_from = Some(copy);
                self.selection = Some(copy.node());
            } else if self
                .nav
                .pinned_from
                .is_some_and(|c| self.selection != Some(c.node()))
            {
                self.nav.pinned_from = None;
            }
        } else if let Some(copy) = self.nav.pinned_from.take()
            && self.selection == Some(copy.node())
        {
            self.selection = Some(NodeKey::Pinned(copy));
        }
        self.reveal_selection();
        let pinned = self.pin_items();
        self.note_pins(&pinned);
        self.nav.walk_all = filtering;
        let mut flat = Flat {
            rows: mem::take(&mut self.rows),
            want: self.selection,
            found: None,
            group: None,
            pinned: false,
        };
        flat.rows.clear();
        if !filtering {
            self.flatten_pins(&mut flat, &pinned);
        }

        for &(_, p) in &self.project_order {
            let pkey = NodeKey::Project(p);
            flat.push(pkey, 0);
            if !self.is_expanded(pkey) {
                continue;
            }
            self.flatten_top_level(&mut flat, p);
            if let Some(sessions) = self.project_sessions.get(&p) {
                self.flatten_sessions(&mut flat, sessions, 1, false);
            }
            self.flatten_sessions(&mut flat, self.away_list(pkey), 1, false);
        }
        // "Other Sessions": one row per directory, then its sessions as under
        // a worktree. Closed sessions are not members, so an empty directory
        // (and an empty section) is not listed.
        let needs = self.nav.filter.includes_needs_you();
        if !self.dirs.listed().is_empty() || (needs && !self.nav.closed_other_attention.is_empty())
        {
            flat.push(NodeKey::Unassigned, 0);
            if self.is_expanded(NodeKey::Unassigned) {
                if needs {
                    for &id in &self.nav.closed_other_attention {
                        if self
                            .sessions
                            .get(&id)
                            .is_some_and(|row| self.placement(row) == Placement::Unassigned)
                        {
                            flat.push(NodeKey::Session(id), 1);
                        }
                    }
                }
                for &d in self.dirs.listed() {
                    let dkey = NodeKey::Directory(d);
                    flat.push(dkey, 1);
                    if self.is_expanded(dkey) {
                        self.flatten_sessions(&mut flat, self.dirs.sessions(d), 2, false);
                        self.flatten_sessions(&mut flat, self.dirs.away(d), 2, false);
                    }
                }
            }
        }
        self.nav.walk_all = false;
        let Flat {
            mut rows,
            mut found,
            ..
        } = flat;
        if filtering {
            (rows, found) = self.filter_rows(&rows);
        } else {
            self.clear_nav_results();
        }
        // The selection rule of the pinned section: a selected copy that is
        // hidden stays selected while its node is in the section (its pinned
        // rows open); a copy whose node left the section (an unpin, a
        // re-list) leaves the selection on the node's row in the tree. Either
        // way the page stays. (A collapse selects the collapsed row first.)
        if found.is_none()
            && let Some(NodeKey::Pinned(copy)) = self.selection
        {
            let node = copy.node();
            let in_pinned = match copy {
                PinnedKey::IdleGroup(s) => self.pinned_idle_live(s),
                _ => self.pin_shows(node),
            };
            let tree_live = match copy {
                PinnedKey::IdleGroup(_) => self.node_live(node),
                _ => self.listed_in_tree(node),
            };
            let again = if in_pinned {
                self.open_pinned_ancestors(node)
            } else if tree_live && self.open_ancestors(node) {
                self.selection = Some(node);
                true
            } else {
                false
            };
            if again {
                self.rows = rows;
                self.flatten();
                return;
            }
        }

        let previous_ix = self.selected_ix;
        self.rows = rows;
        self.rows_dirty = false;
        self.structure_generation += 1;
        self.selected_ix = found;
        self.index_parents();
        // A filter hides the selected row without choosing another: the
        // page stays, and the row is found again when the filter clears.
        // A session selected while filtering that the restored tree hides
        // stays selected too, with no row, until it is gone or closed.
        if mem::replace(&mut self.nav.last_filtered, filtering) && !filtering && found.is_none() {
            self.nav.hold = self.selection;
        }
        let held = self.nav.hold == self.selection && !self.selection_closed();
        // The kept selection ends once its row shows again or it is gone.
        if found.is_some() || !held {
            self.nav.hold = None;
        }
        // A filter keeps a hidden selection, but not a closed or removed one.
        if self.selection.is_some()
            && found.is_none()
            && (!filtering || self.selection_closed())
            && !held
        {
            // The selected node vanished or got hidden: stay near where it was.
            match previous_ix.map(|ix| ix.min(self.rows.len().saturating_sub(1))) {
                Some(ix) if !self.rows.is_empty() => {
                    // Never the divider: it is never the last row.
                    let ix = ix + usize::from(self.rows[ix].key == NodeKey::PinDivider);
                    self.selection = Some(self.rows[ix].key);
                    self.selected_ix = Some(ix);
                }
                _ => {
                    self.selection = None;
                    self.selected_ix = None;
                }
            }
        }
    }

    /// Pushes project `p`'s top-level blocks: its groups and its worktrees in
    /// no group (nor nested under another worktree), merged by
    /// `(order key, groups first)`. O(the project's worktrees).
    fn flatten_top_level(&self, flat: &mut Flat, p: ProjectId) {
        let worktrees = self
            .project_worktrees
            .get(&p)
            .map_or(&[][..], Vec::as_slice);
        let mut groups = self
            .groups
            .top
            .get(&p)
            .map_or(&[][..], Vec::as_slice)
            .iter()
            .peekable();
        for &(key, w) in worktrees {
            if !self.at_top_level(w) {
                continue;
            }
            while let Some(&(_, g)) = groups.next_if(|&&(gk, _)| gk <= key) {
                self.flatten_group(flat, g);
            }
            self.flatten_worktree(flat, w, 1);
        }
        for &(_, g) in groups {
            self.flatten_group(flat, g);
        }
    }

    /// Pushes group `g`'s header and, when it is open, its members (or the
    /// empty state). Every row pushed is tagged with the group.
    fn flatten_group(&self, flat: &mut Flat, g: WorktreeGroupId) {
        let key = NodeKey::Group(g);
        flat.group = Some(g);
        flat.push(key, 1);
        if self.is_expanded(key) {
            let members = self.group_members(g);
            if members.is_empty() {
                flat.push(NodeKey::GroupEmpty(g), 2);
            }
            for &(_, w) in members {
                self.flatten_worktree(flat, w, 2);
            }
        }
        flat.group = None;
    }

    /// Pushes worktree `w` and, when it is expanded, its tabs, the delegates
    /// listed there away from their parent, and the worktrees grouped under
    /// it (flat: only under an origin; nested: under each parent, recursing).
    fn flatten_worktree(&self, flat: &mut Flat, w: WorktreeId, depth: u8) {
        let wkey = NodeKey::Worktree(w);
        flat.push(wkey, depth);
        if !self.is_expanded(wkey) {
            return;
        }
        if let Some(tabs) = self.worktree_sessions.get(&w) {
            self.flatten_sessions(flat, tabs, depth + 1, false);
        }
        self.flatten_sessions(flat, self.away_list(wkey), depth + 1, false);
        for &(_, member) in self.origins.members(w) {
            self.flatten_worktree(flat, member, depth + 1);
        }
    }

    /// Pushes `list` (visible sessions only) and, below each expanded one, its
    /// subagents. `grouped` says `list` is inside an "Idle Agents" row (see
    /// [`Self::flatten_session`]).
    /// In the pinned section a pinned session is listed at its place, so it
    /// is left out of these lists there.
    fn flatten_sessions(&self, flat: &mut Flat, list: &[OrderKey], depth: u8, grouped: bool) {
        for &(_, sid) in list {
            if flat.pinned && self.pinned_session(sid) {
                continue;
            }
            self.flatten_session(flat, sid, depth, grouped);
        }
    }

    /// Pushes session `sid` and, when it is expanded, its subagents.
    ///
    /// Outside any idle group the delegates with something active come first,
    /// in order, and the fully idle ones sit under one "Idle Agents" row after
    /// them. Both lists are kept split, so only shown rows are visited. A
    /// session inside a group (`grouped`, passed down from the member) has an
    /// idle subtree by definition, so its delegates are listed directly in
    /// their normal order: a second row would only add depth and a click.
    fn flatten_session(&self, flat: &mut Flat, sid: SessionId, depth: u8, grouped: bool) {
        let Some(row) = self.sessions.get(&sid) else {
            return;
        };
        if row.hidden && !(row.needs_you() && self.nav.filter.includes_needs_you()) {
            return;
        }
        let key = NodeKey::Session(sid);
        flat.push(key, depth);
        if depth >= MAX_ROW_DEPTH || !self.is_expanded(flat.key(key)) {
            return;
        }
        let Some(kids) = self.session_children.get(&sid) else {
            self.flatten_queued(flat, sid, depth + 1);
            return;
        };
        if self.nav.filter.includes_needs_you() {
            self.flatten_sessions(flat, &kids.closed, depth + 1, true);
        }
        if grouped {
            for (_, kid) in kids.iter() {
                if !(flat.pinned && self.pinned_session(kid)) {
                    self.flatten_session(flat, kid, depth + 1, true);
                }
            }
            self.flatten_queued(flat, sid, depth + 1);
            return;
        }
        self.flatten_sessions(flat, &kids.active, depth + 1, false);
        // Queued delegates are busy: after the working ones, before the idle.
        self.flatten_queued(flat, sid, depth + 1);
        if !kids.idle.is_empty() && (!flat.pinned || self.unpinned_kids(&kids.idle) > 0) {
            let group = NodeKey::IdleGroup(sid);
            flat.push(group, depth + 1);
            if depth + 1 < MAX_ROW_DEPTH && self.is_expanded(flat.key(group)) {
                self.flatten_sessions(flat, &kids.idle, depth + 2, true);
            }
        }
    }

    /// Pushes the waiting delegates of `parent` that have no session yet.
    fn flatten_queued(&self, flat: &mut Flat, parent: SessionId, depth: u8) {
        for &child in self.pending_of(parent) {
            flat.push(NodeKey::Queued(child), depth);
        }
    }

    /// Opens the "Idle Agents" row that hides the selected session, so the
    /// selection is never in a closed group. O(depth). Only the outermost row
    /// exists: groups never nest, so the members below its member show
    /// directly. The opening is an ordinary expansion, so it stays until the
    /// user closes the group.
    /// A selected pinned copy opens only the pinned section's row: there its
    /// chain stops at a pinned session (listed at the top of its place).
    fn reveal_selection(&mut self) {
        let (mut cur, pinned) = match self.selection {
            Some(NodeKey::Session(s)) => (s, false),
            Some(NodeKey::Pinned(PinnedKey::Session(s))) => (s, true),
            _ => return,
        };
        let mut outermost = None;
        for _ in 0..=MAX_DEPTH {
            if pinned && self.pinned_session(cur) {
                break;
            }
            let Some(parent) = self.nested_parent(cur) else {
                break;
            };
            if self.idle_subtree(cur) {
                outermost = Some(parent);
            }
            cur = parent;
        }
        if let Some(parent) = outermost {
            let group = NodeKey::IdleGroup(parent);
            let group = if pinned { group.pinned_copy() } else { group };
            if !self.filtering() {
                self.expansion.insert(group, true);
            }
        }
    }

    /// The parent session `id` is listed under, when it is nested.
    fn nested_parent(&self, id: SessionId) -> Option<SessionId> {
        match self.placement(self.sessions.get(&id)?) {
            Placement::Parent(p) => Some(p),
            _ => None,
        }
    }

    /// Whether the selected session is one of the members of `parent`'s idle
    /// group (a delegate with an idle subtree, or something below one). In
    /// the pinned section (`pinned`) a pinned session is listed at its place,
    /// so the chain stops there.
    fn selection_in_idle_group(&self, parent: SessionId, pinned: bool) -> bool {
        let Some(NodeKey::Session(mut cur)) = self.selection() else {
            return false;
        };
        for _ in 0..=MAX_DEPTH {
            if pinned && self.pinned_session(cur) {
                return false;
            }
            let Some(up) = self.nested_parent(cur) else {
                return false;
            };
            if up == parent {
                return self.idle_subtree(cur);
            }
            cur = up;
        }
        false
    }

    // -- expansion and selection ------------------------------------------------

    /// Selects row `ix`. Returns the index selected.
    pub fn select_ix(&mut self, ix: usize) -> Option<usize> {
        let row = *self.rows.get(ix)?;
        self.selection = Some(row.key);
        self.selected_ix = Some(ix);
        self.nav.pinned_from = self
            .nav
            .pinned_from
            .filter(|c| self.selection == Some(c.node()));
        self.selection_epoch += 1;
        Some(ix)
    }

    /// Moves the selection by `delta` rows (clamped). Returns the new index.
    pub fn move_selection(&mut self, delta: isize) -> Option<usize> {
        let last = self.rows.len().checked_sub(1)?;
        let next = match self.selected_ix {
            None if delta >= 0 => 0,
            None => last,
            Some(ix) => ix.saturating_add_signed(delta).min(last),
        };
        // The pinned section's divider is never selected: step over it. It
        // is never the first or the last row.
        let next = match self.rows.get(next) {
            Some(row) if row.key == NodeKey::PinDivider && delta < 0 => next - 1,
            Some(row) if row.key == NodeKey::PinDivider => next + 1,
            _ => next,
        };
        self.select_ix(next)
    }

    /// Selects the first row.
    pub fn select_first(&mut self) -> Option<usize> {
        self.select_ix(0)
    }

    /// Selects the last row.
    pub fn select_last(&mut self) -> Option<usize> {
        self.select_ix(self.rows.len().checked_sub(1)?)
    }

    fn has_visible_children(&self, ix: usize) -> bool {
        match (self.rows.get(ix), self.rows.get(ix + 1)) {
            (Some(row), Some(next)) => next.depth > row.depth,
            _ => false,
        }
    }

    fn parent_ix(&self, ix: usize) -> Option<usize> {
        let depth = self.rows.get(ix)?.depth;
        if depth == 0 {
            return None;
        }
        self.rows[..ix].iter().rposition(|r| r.depth < depth)
    }

    /// Sets the expansion of a container and re-flattens. Returns the new
    /// index of the selection.
    pub fn set_expanded(&mut self, key: NodeKey, expanded: bool) -> Option<usize> {
        if !key.is_container() || self.is_expanded(key) == expanded {
            return self.selected_ix;
        }
        // Closing the group the selection is in selects the group row, which
        // stays: the selection is never in a closed group.
        if !expanded
            && let NodeKey::IdleGroup(parent) = key.unpinned()
            && self
                .selection
                .is_some_and(|s| s.in_pinned_section() == key.in_pinned_section())
            && self.selection_in_idle_group(parent, key.in_pinned_section())
        {
            self.selection = Some(key);
        }
        // A collapse in the pinned section that hides the selected copy
        // selects the collapsed row, as a tree does.
        if !expanded
            && key.in_pinned_section()
            && let Some(sel) = self.selected_ix
            && let Some(at) = self.rows.iter().position(|r| r.key == key)
            && sel > at
            && self.rows[at + 1..=sel]
                .iter()
                .all(|r| r.depth > self.rows[at].depth)
        {
            self.selection = Some(key);
        }
        if self.filtering() {
            // The results open and close on their own; the tree keeps its
            // state for when the filter is cleared.
            self.nav_set_expanded(key, expanded);
        } else {
            self.expansion.insert(key, expanded);
            self.groups.collapsed_changed |= matches!(key, NodeKey::Group(_));
        }
        self.bump_structure();
        self.flush();
        self.selected_ix
    }

    /// Toggles a container's expansion.
    pub fn toggle(&mut self, key: NodeKey) -> Option<usize> {
        self.set_expanded(key, !self.is_expanded(key))
    }

    /// Left arrow: collapse the selected container, else select its parent.
    pub fn collapse_or_parent(&mut self) -> Option<usize> {
        let ix = self.selected_ix?;
        let key = self.rows[ix].key;
        if key.is_container() && self.has_visible_children(ix) {
            return self.set_expanded(key, false);
        }
        match self.parent_ix(ix) {
            Some(parent) => self.select_ix(parent),
            None => Some(ix),
        }
    }

    /// Right arrow: expand the selected container, else select its first child.
    pub fn expand_or_child(&mut self) -> Option<usize> {
        let ix = self.selected_ix?;
        let key = self.rows[ix].key;
        if !key.is_container() {
            return Some(ix);
        }
        if !self.is_expanded(key) {
            if self.child_count(key) > 0 {
                return self.set_expanded(key, true);
            }
            return Some(ix);
        }
        if self.has_visible_children(ix) {
            return self.select_ix(ix + 1);
        }
        Some(ix)
    }

    /// Enter: toggle a container; sessions are "opened" by the caller.
    pub fn activate(&mut self) -> Option<usize> {
        let key = self.selection?;
        if key.is_container() {
            self.toggle(key)
        } else {
            self.selected_ix
        }
    }

    // -- tabs -------------------------------------------------------------------

    /// The top-level (non-hidden) sessions of a worktree in tab order: the
    /// worktree's tab bar. Subagents are never tabs.
    pub fn tabs(&self, worktree: WorktreeId) -> impl Iterator<Item = &SessionRow> {
        self.worktree_sessions
            .get(&worktree)
            .into_iter()
            .flatten()
            .filter_map(|(_, sid)| self.sessions.get(sid))
            .filter(|s| !s.hidden)
    }

    /// The closed (hidden) top-level sessions of a worktree, in tab order.
    pub fn closed_tabs(&self, worktree: WorktreeId) -> impl Iterator<Item = &SessionRow> {
        self.worktree_sessions
            .get(&worktree)
            .into_iter()
            .flatten()
            .filter_map(|(_, sid)| self.sessions.get(sid))
            .filter(|s| s.hidden)
    }

    /// The members of `parent`'s "Idle Agents" row, in order: its shown
    /// delegates whose whole subtree is idle. Closed delegates are not members.
    pub fn idle_members(&self, parent: SessionId) -> impl Iterator<Item = &SessionRow> {
        self.session_children
            .get(&parent)
            .into_iter()
            .flat_map(|kids| &kids.idle)
            .filter_map(|(_, sid)| self.sessions.get(sid))
    }

    /// The shown sessions `id` delegated to directly (its subagents), oldest
    /// first, wherever they are listed: nested under it, or under their own
    /// worktree ([`Self::elsewhere_parent`]). The logical delegation tree.
    pub fn children(&self, id: SessionId) -> impl Iterator<Item = &SessionRow> {
        self.session_children
            .get(&id)
            .into_iter()
            .flat_map(Kids::iter_with_away)
            .filter_map(|(_, sid)| self.sessions.get(&sid))
            .filter(|row| !row.hidden)
    }

    /// The shown delegates nested under `id` in the sidebar (not the ones
    /// listed under their own worktree): the visual tree, oldest first.
    pub fn nested_children(&self, id: SessionId) -> impl Iterator<Item = &SessionRow> {
        self.session_children
            .get(&id)
            .into_iter()
            .flat_map(Kids::iter)
            .filter_map(|(_, sid)| self.sessions.get(&sid))
            .filter(|row| !row.hidden)
    }

    /// How many delegates `id` has directly, wherever they are listed (the
    /// logical count, unlike [`Self::child_count`]), queued ones included.
    #[must_use]
    pub fn direct_delegate_count(&self, id: SessionId) -> usize {
        self.children(id).count() + self.pending_of(id).len()
    }

    /// Whether `id` has delegates at all: shown, closed (not in
    /// [`Self::children`], but a closed delegate may still have running
    /// children of its own), listed under their own worktree, or queued
    /// without a session yet.
    #[must_use]
    pub fn has_delegates(&self, id: SessionId) -> bool {
        self.session_children
            .get(&id)
            .is_some_and(|kids| kids.all().next().is_some())
            || !self.pending_of(id).is_empty()
    }

    /// Whether a collapsed tree holds work: O(1) from the incremental tally,
    /// including delegates even when no agent has its own background tasks.
    #[must_use]
    pub fn has_background_below(&self, id: SessionId) -> bool {
        self.below_of(id).busy > 0
    }

    /// Names of the ACP agents sessions already use, sorted (the agents the
    /// new-session picker can offer without inventing any).
    #[must_use]
    pub fn acp_agents(&self) -> Vec<compact_str::CompactString> {
        use fleet_core::model::HarnessKind;
        let mut agents: Vec<_> = self
            .sessions
            .values()
            .filter(|s| s.harness.kind == HarnessKind::Acp)
            .filter_map(|s| s.harness.agent.clone())
            .collect();
        agents.sort_unstable();
        agents.dedup();
        agents
    }

    /// The worktrees of a project, in the user's order.
    pub fn project_worktrees(&self, id: ProjectId) -> impl Iterator<Item = &WorktreeNode> {
        self.project_worktrees
            .get(&id)
            .into_iter()
            .flatten()
            .filter_map(|&(_, wid)| self.worktrees.get(&wid))
    }

    /// The root of the sidebar tree `id` is listed in: the top-level session
    /// above it, or the delegate listed under its own worktree that it is
    /// nested in (itself when it is either). An elsewhere delegate is a root
    /// but not a tab.
    #[must_use]
    pub fn tab_root(&self, id: SessionId) -> Option<SessionId> {
        let mut cur = self.sessions.get(&id)?;
        for _ in 0..=MAX_DEPTH {
            match self.placement(cur) {
                Placement::Parent(parent) => cur = self.sessions.get(&parent)?,
                _ => return Some(cur.id),
            }
        }
        Some(cur.id)
    }

    /// The worktree whose tab bar the current selection belongs to.
    #[must_use]
    pub fn selected_worktree(&self) -> Option<WorktreeId> {
        match self.selection()? {
            NodeKey::Worktree(w) => Some(w),
            NodeKey::Session(s) | NodeKey::IdleGroup(s) => {
                let root = self.sessions.get(&self.tab_root(s)?)?;
                root.worktree
            }
            NodeKey::Queued(c) => {
                let root = self
                    .sessions
                    .get(&self.tab_root(self.queued.get(&c)?.parent)?)?;
                root.worktree
            }
            NodeKey::Project(_)
            | NodeKey::Unassigned
            | NodeKey::Directory(_)
            | NodeKey::Group(_)
            | NodeKey::GroupEmpty(_)
            | NodeKey::Pinned(_)
            | NodeKey::PinnedOthers(_)
            | NodeKey::PinDivider => None,
        }
    }

    /// The row a top-level "Other Sessions" session `id` is listed under: its
    /// directory, or the section when its directory is not known (a closed
    /// session's never was).
    pub(super) fn directory_of(&self, id: SessionId) -> NodeKey {
        self.sessions
            .get(&id)
            .and_then(|row| self.dirs.get(&row.cwd))
            .map_or(NodeKey::Unassigned, NodeKey::Directory)
    }

    /// The active tab: the top-level session of the selected session.
    #[must_use]
    pub fn active_tab(&self) -> Option<SessionId> {
        match self.selection()? {
            NodeKey::Session(s) | NodeKey::IdleGroup(s) => self.tab_root(s),
            NodeKey::Queued(c) => self.tab_root(self.queued.get(&c)?.parent),
            _ => None,
        }
    }

    /// Selects `key`, expanding whatever hides it. Returns its row index. A
    /// shown pinned copy of `key` that is selected stays the selected row.
    pub fn select_key(&mut self, key: NodeKey) -> Option<usize> {
        let copy = key.pinned_copy();
        let key = if key.in_pinned_section() {
            // A pinned-section row is selected only where it is listed.
            if !self.rows.iter().any(|r| r.key == key) {
                return None;
            }
            key
        } else if self.selection == Some(copy) && self.selected_ix.is_some() {
            copy
        } else if self.open_ancestors(key) {
            key
        } else {
            return None;
        };
        self.selection = Some(key);
        self.nav.pinned_from = self
            .nav
            .pinned_from
            .filter(|c| self.selection == Some(c.node()));
        self.selection_epoch += 1;
        self.bump_structure();
        self.flush();
        self.selected_ix
    }

    /// Expands every visual ancestor of `key`. Returns false when a link of
    /// its chain is unknown to the model.
    fn open_ancestors(&mut self, key: NodeKey) -> bool {
        let mut cur = key;
        for _ in 0..=MAX_ROW_DEPTH {
            let parent = match cur {
                NodeKey::Project(_) | NodeKey::Unassigned => break,
                _ => match self.visual_parent(cur) {
                    Some(parent) => parent,
                    None => return false,
                },
            };
            // While filtering a reveal opens nothing: the results keep what
            // the person closed, and the selection stays with no row.
            if !self.filtering() && self.expansion.insert(parent, true) == Some(false) {
                self.groups.collapsed_changed |= matches!(parent, NodeKey::Group(_));
            }
            cur = parent;
        }
        true
    }

    /// Expands every project and worktree.
    pub fn expand_all(&mut self) {
        self.defaults = ExpandDefaults {
            projects: true,
            worktrees: true,
        };
        // A group's collapsed state is the user's saved choice, not a
        // default: it outlives a bulk expand or collapse.
        self.expansion
            .retain(|key, _| matches!(key, NodeKey::Group(_)));
        self.bump_structure();
        self.flush();
    }

    /// Collapses everything to the project level.
    pub fn collapse_all(&mut self) {
        self.defaults = ExpandDefaults {
            projects: false,
            worktrees: false,
        };
        // A group's collapsed state is the user's saved choice, not a
        // default: it outlives a bulk expand or collapse.
        self.expansion
            .retain(|key, _| matches!(key, NodeKey::Group(_)));
        // The pinned section's places open by their own defaults: close them,
        // also while a filter hides the section.
        for key in self.pinned_places() {
            self.expansion.insert(key, false);
        }
        self.bump_structure();
        self.flush();
    }
}

/// Longest session chain followed (guards against delegation cycles).
const MAX_DEPTH: u8 = 8;

/// Deepest row rendered: room for the deepest delegation any configuration
/// allows under worktrees nested as deep as a creation chain can resolve, so
/// nesting side worktrees never hides a delegate. Still bounds a cycle.
const MAX_ROW_DEPTH: u8 = 47;
// Project, a group header, then the deepest worktree and delegation nesting.
const _: () = assert!(
    MAX_ROW_DEPTH as usize == fleet_core::limits::MAX_DELEGATION_DEPTH as usize + MAX_NESTING + 3
);

/// Longest chain of session links walked for load tallies, and of creation
/// links followed to a side worktree's origin (`origin.rs`).
const MAX_NESTING: usize = MAX_DEPTH as usize + 4;

/// What walking a load change up the ancestor chain found.
#[derive(Debug, Default)]
struct Shift {
    /// Whether an ancestor moved between idle and active lists in rows that
    /// are showing.
    moved: bool,
}

/// Accumulator for [`Model::flatten`].
struct Flat {
    rows: Vec<Row>,
    want: Option<NodeKey>,
    found: Option<usize>,
    /// The group whose block is being pushed.
    group: Option<WorktreeGroupId>,
    /// The pinned section is being pushed: keys become pinned copies.
    pinned: bool,
}

impl Flat {
    /// `key` as the section being pushed has it.
    const fn key(&self, key: NodeKey) -> NodeKey {
        if self.pinned { key.pinned_copy() } else { key }
    }

    fn push(&mut self, key: NodeKey, depth: u8) {
        let key = self.key(key);
        if self.want == Some(key) {
            self.found = Some(self.rows.len());
        }
        self.rows.push(Row {
            key,
            depth,
            group: self.group,
        });
    }
}

fn insert_sorted<T: Ord + Copy>(list: &mut Vec<T>, id: T) {
    match list.last() {
        None => list.push(id),
        Some(last) if *last < id => list.push(id),
        Some(_) => {
            if let Err(at) = list.binary_search(&id) {
                list.insert(at, id);
            }
        }
    }
}

fn remove_sorted<T: Ord + Copy>(list: &mut Vec<T>, id: T) {
    if let Ok(at) = list.binary_search(&id) {
        list.remove(at);
    }
}

/// The revision of a session's handoff record (0 without one).
fn handoff_rev(handoff: Option<&fleet_core::handoff::Handoff>) -> u64 {
    handoff.map_or(0, |h| h.rev)
}

/// Gives `row` the route of `from`: the harness and what it runs with.
fn keep_routing(row: &mut SessionRow, from: &SessionRow) {
    row.harness.clone_from(&from.harness);
    row.model.clone_from(&from.model);
    row.reasoning_effort.clone_from(&from.reasoning_effort);
    row.speed = from.speed;
    row.permission_mode = from.permission_mode;
    row.endpoint = from.endpoint;
    row.native_sign_in = from.native_sign_in;
    row.has_native = from.has_native;
    row.native_key = from.native_key;
}
