//! `AppState`: the one entity all views read. Owns the model, the connection
//! state and the daemon status, and is the only place bridge updates are
//! applied.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use compact_str::CompactString;
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, WorktreeState};
use fleet_core::order::Place;
use fleet_core::plugins::{ApprovalAction, ApprovalCursor, ApprovalKey, ApprovalScope};
use fleet_core::{EndpointId, ProjectId, SessionId, WorktreeId};
use fleet_protocol::handshake::DaemonInfo;
use fleet_protocol::{DaemonStatus, EventBody, McpHttpInfo};
use gpui::{Bounds, Context, Pixels, Point, SharedString, Task};

use fleet_client::BuildMatch;
use fleet_protocol::{GithubAuth, GithubStatus};

use crate::bridge::{Action, Bridge, Command, ConnState, Mailbox, Update, Wanted};
use crate::model::{
    Applied, CatalogRefetch, CatalogsShowing, EndpointDone, ExpandDefaults, HarnessCatalog,
    ImportFlow, ImportPhase, ImportRetry, InterruptedFilter, ManagerModel, McpServersModel, Model,
    NodeKey, PinPlace, PluginDone, PluginRequest, PluginTarget, PluginsModel, PrefsState,
    ScanModel, SessionRow, SettingsModel, SettingsSection, approval_subject,
};
use crate::perf::Perf;
use crate::prefs::{Locks, Prefs};
use crate::theme::ThemeMode;
use crate::transcript::{Phase, SessionSlot, UsageDismissal};

/// Minimum spacing between drains: at most one apply + render per frame.
pub const DRAIN_INTERVAL: Duration = Duration::from_millis(16);

mod canopy;
mod ext_panel;
mod groups;
mod interrupted;
mod mcp_servers;
mod scheduled;
pub(crate) mod session_auth;
mod settings;
mod toasts;

/// What the app shows of the daemon's latest `daemon_status` (the status bar
/// and the Daemon settings), at the precision it is shown. Views read this,
/// never the raw poll, so a poll that changes nothing on screen leaves it equal
/// and draws no frame (`docs/design/motion.md`, "An idle window draws
/// nothing"). Uptime is not here: it is read from `daemon.started_at` on the
/// [`clock`](crate::clock), which redraws when it next changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonReadout {
    /// Daemon identity (version, build, pid, start time).
    pub daemon: DaemonInfo,
    /// The HTTP MCP endpoint, when served.
    pub mcp_http: Option<McpHttpInfo>,
    /// Resident set size as shown: it moves only when the daemon's RSS moved
    /// by [`RSS_STEP`] of it, so allocator noise does not redraw the window.
    pub rss_bytes: Option<u64>,
    /// Live child processes under supervision.
    pub child_processes: u64,
    /// Events per second, rounded, while there are some: `None` when idle (the
    /// status bar says nothing then) or until two polls have been seen.
    pub events_per_sec: Option<u64>,
    /// The GitHub status as displayed in Settings. Poll-only timestamps such
    /// as bucket resets do not redraw the window when this line is unchanged.
    pub github: Option<SharedString>,
    /// True when Windows `fleetd` runs inside a caller-owned Job Object.
    pub in_job: bool,
}

/// The fraction of the shown memory figure the daemon's RSS must move by
/// before the figure follows (one twentieth: 5 %).
pub const RSS_STEP: u64 = 20;

impl DaemonReadout {
    /// The readout of `status`, with `rate` events per second, keeping the
    /// memory figure of `prev` while the RSS stays within [`RSS_STEP`] of it.
    #[must_use]
    pub fn of(status: DaemonStatus, rate: Option<f64>, prev: Option<&Self>) -> Self {
        let github = status.github.as_ref().map(github_line);
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a non-negative display rate"
        )]
        let events_per_sec = rate
            .map(|r| r.round().max(0.0) as u64)
            .filter(|&rate| rate > 0);
        let rss_bytes = match (prev.and_then(|p| p.rss_bytes), status.rss_bytes) {
            (Some(shown), Some(now)) if now.abs_diff(shown) < shown / RSS_STEP => Some(shown),
            (_, now) => now,
        };
        Self {
            daemon: status.daemon,
            mcp_http: status.mcp_http,
            rss_bytes,
            child_processes: status.counters.child_processes,
            events_per_sec,
            github,
            in_job: status.in_job,
        }
    }
}

/// The GitHub status exactly as it appears on Settings > Daemon.
fn github_line(status: &GithubStatus) -> SharedString {
    match status.auth {
        GithubAuth::NoToken => "off: no token (run gh auth login)".into(),
        GithubAuth::Rejected => "token rejected".into(),
        GithubAuth::Ready => {
            let mut line = format!(
                "ready · tracking {} branches",
                crate::format::int(u64::from(status.tracked))
            );
            if let Some(core) = status.core {
                let _ = write!(
                    line,
                    " · REST {}/{}",
                    crate::format::int(u64::from(core.remaining)),
                    crate::format::int(u64::from(core.limit))
                );
            }
            if let Some(graphql) = status.graphql {
                let _ = write!(
                    line,
                    " · GraphQL {}/{}",
                    crate::format::int(u64::from(graphql.remaining)),
                    crate::format::int(u64::from(graphql.limit))
                );
            }
            line.into()
        }
    }
}

/// The daemon's answer to the add-project request an open dialog is waiting
/// on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddedProject {
    /// The path or URL that was sent.
    pub source: String,
    /// The registered project, or the failure's words.
    pub result: Result<ProjectId, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanDismissal {
    pub session: SessionId,
    pub request: fleet_core::RequestId,
    pub listed: bool,
}

/// A floating surface a view asked for. The workspace builds it and clears the
/// request, so views never need a window to open one.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum OverlayRequest {
    /// The new-session picker of a worktree (the tab bar's "+").
    NewSession(WorktreeId),
    /// The new-worktree form of a project.
    NewWorktree(ProjectId),
    /// The add-project form.
    AddProject,
    /// The menu behind the sidebar's "+": add a project, import from Canopy.
    ProjectsMenu,
    /// The sidebar's Filter menu, its top-left corner here.
    NavFilter {
        /// Where the menu opens.
        at: Point<Pixels>,
    },
    /// The remove-worktree confirmation.
    RemoveWorktree(WorktreeId),
    /// The confirmation that removes a project whose preparation failed.
    RemoveProject(ProjectId),
    /// The "open existing worktree" form of a project (a path field).
    AttachWorktree(ProjectId),
    /// The detach confirmation of an attached worktree.
    DetachWorktree(WorktreeId),
    /// The plugins & skills panel of a session.
    SessionPlugins(SessionId),
    /// The default plugins & skills of a project's new sessions.
    ProjectPlugins(ProjectId),
    /// The "Import from Canopy" flow.
    ImportFromCanopy,
    /// The form that adds one plugin to the catalog (plugin manager).
    AddPlugin,
    /// The form that adds a marketplace's plugins to the catalog.
    AddMarketplace,
    /// The confirmation that removes the plugin staged in
    /// [`ManagerModel::stage_removal`] (a request stays `Copy`, so the name
    /// is staged beside it).
    RemovePlugin,
    /// The confirmation before restarting the daemon while turns are running.
    RestartDaemon,
    /// The add or edit form of an endpoint profile, staged in
    /// [`EndpointsModel::stage_form`](crate::model::EndpointsModel::stage_form).
    EndpointForm,
    /// The confirmation that removes the endpoint profile staged in
    /// [`EndpointsModel::stage_removal`](crate::model::EndpointsModel::stage_removal).
    RemoveEndpoint,
    /// The add or edit form of a managed MCP server, staged in
    /// [`McpServersModel::stage_form`](crate::model::McpServersModel::stage_form).
    McpServerForm,
    /// The confirmation before signing out of Canopy (the key is revoked).
    CanopySignOut,
    /// The confirmation that removes the managed MCP server staged in
    /// [`McpServersModel::stage_removal`](crate::model::McpServersModel::stage_removal).
    RemoveMcpServer,
    /// The dialog that moves a scheduled send and replaces its text.
    EditScheduled(fleet_core::ScheduledSendId),
    /// A tab's context menu, at this window position.
    TabMenu {
        /// The tab's session.
        session: SessionId,
        /// Where the menu opens.
        at: Point<Pixels>,
    },
    /// A session header's actions menu (its `…` button), under `anchor`.
    SessionMenu {
        /// The session.
        session: SessionId,
        /// The button's window bounds; the menu opens under it, against its
        /// right edge.
        anchor: Bounds<Pixels>,
    },
    /// The worktree's installed-application menu, anchored to its split control.
    OpenIn {
        /// The worktree to open.
        worktree: WorktreeId,
        /// The button's bounds in the window.
        anchor: Bounds<Pixels>,
    },
    /// A sidebar row's context menu (move a reorderable row, remove a
    /// session), at this window position.
    RowMenu {
        /// The row.
        key: NodeKey,
        /// Where the menu opens.
        at: Point<Pixels>,
    },
    /// The confirmation before a harness handoff that stops background work
    /// (the target is staged in [`AppState::handoff_confirm`]).
    ConfirmHandoff,
    ConfirmDismissPlan(PlanDismissal),
    /// The confirmation that removes a session (stops it and its delegates,
    /// then hides it).
    ConfirmRemoveSession {
        /// The session.
        session: SessionId,
    },
    /// A worktree group's configure popover (name, color, remove when
    /// empty, Ungroup), opening at this window position.
    GroupEditor {
        /// The group.
        group: fleet_core::WorktreeGroupId,
        /// Where it opens.
        at: Point<Pixels>,
    },
}

/// How the connected daemon differs from this app's build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaleKind {
    /// It announced no build id: it predates them.
    Predates,
    /// It announced another build.
    Differs,
    /// Its build id says nothing, but it refused a call it cannot serve.
    Refused,
}

/// A daemon that is not the build this app came with (see
/// [`AppState::stale_daemon`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StaleDaemon {
    /// How.
    pub kind: StaleKind,
    /// When that daemon process started.
    pub started_at: fleet_core::Timestamp,
}

impl StaleDaemon {
    /// What to say about a daemon whose build compares as `build`, which did
    /// (`refused`) or did not refuse a call it cannot serve.
    #[must_use]
    pub const fn of(
        build: BuildMatch,
        refused: bool,
        started_at: fleet_core::Timestamp,
    ) -> Option<Self> {
        let kind = match build {
            BuildMatch::DaemonPredates => StaleKind::Predates,
            BuildMatch::Differs => StaleKind::Differs,
            BuildMatch::Same | BuildMatch::Unknown if refused => StaleKind::Refused,
            BuildMatch::Same | BuildMatch::Unknown => return None,
        };
        Some(Self { kind, started_at })
    }
}

/// What the "+" picker offers first: the choice of the last new session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSessionDefaults {
    /// The harness.
    pub harness: HarnessRef,
    /// The model id (empty: the harness default).
    pub model: String,
    /// The route the model came from (`None`: native).
    pub endpoint: Option<EndpointId>,
    /// The reasoning effort (empty: the model's default).
    pub effort: String,
    /// The autonomy level.
    pub permission_mode: PermissionMode,
}

/// Shortest wait before the open session is reopened again after its stream
/// ended, so a flapping connection cannot cause a reopen storm.
const REOPEN_AFTER: Duration = Duration::from_secs(2);

/// How long a session may stay `Loading` before it is shown as failed (with a
/// retry) instead of a skeleton forever.
pub const OPEN_TIMEOUT: Duration = Duration::from_secs(20);

/// Minimum time between automatic refreshes of the same worktree.
pub const OPEN_REFRESH_DEBOUNCE: Duration = Duration::from_secs(30);

/// Decides when opening a page asks for a status refresh: once per *opening*
/// of a ready worktree's page, including a new window focus,
/// and not again within [`OPEN_REFRESH_DEBOUNCE`] of the last one for the same
/// worktree. Pure: no GPUI.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct OpenRefresh {
    /// The worktree page showing now.
    page: Option<WorktreeId>,
    /// Recent refresh requests in time order.
    recent: Vec<(WorktreeId, Instant)>,
}

impl OpenRefresh {
    fn on_view(
        &mut self,
        worktree: Option<&fleet_core::model::Worktree>,
        focused: bool,
        visible: bool,
        conn: &ConnState,
        now: Instant,
    ) -> Option<WorktreeId> {
        if focused {
            self.page = None;
        }
        let available = visible && matches!(conn, ConnState::Connected(_));
        let page = worktree
            .filter(|w| available && matches!(w.state, WorktreeState::Ready))
            .map(|w| (w.id, true));
        self.on_page(page, now)
    }

    /// The page showing now: `Some((worktree, refreshable))` for a worktree
    /// page (`refreshable`: eligible to send), `None` for anything else.
    /// Returns the worktree whose status to refresh, if opening this page
    /// asks for it.
    pub fn on_page(
        &mut self,
        page: Option<(WorktreeId, bool)>,
        now: Instant,
    ) -> Option<WorktreeId> {
        let showing = page.map(|(id, _)| id);
        if self.page == showing {
            return None;
        }
        self.page = showing;
        let (id, refreshable) = page?;
        if !refreshable {
            return None;
        }
        self.recent
            .retain(|&(_, at)| now.saturating_duration_since(at) < OPEN_REFRESH_DEBOUNCE);
        if self.recent.iter().any(|&(last, _)| last == id) {
            return None;
        }
        self.recent.push((id, now));
        Some(id)
    }

    /// The worktree whose refresh was last asked for.
    #[must_use]
    pub fn last(&self) -> Option<WorktreeId> {
        self.recent.last().map(|&(id, _)| id)
    }
}

/// The session error a Focus Mode refusal shows (and that goes with it).
fn focus_refused_banner(reason: &str) -> String {
    format!("Could not turn Focus Mode on: {reason}")
}

/// Where a failed action is reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorScope {
    /// On this session's page and nowhere else: the message that was refused,
    /// the approval that could not be answered. Another tab never shows it.
    Session(SessionId),
    /// On the page that was showing when it failed, identified by the model's
    /// selection epoch: it goes away when anything else is selected.
    Page(u64),
    /// A project action, including a sidebar action on an unselected row.
    Project(ProjectId),
    /// A worktree action, including a sidebar action on an unselected row.
    Worktree(WorktreeId),
}

impl ErrorScope {
    /// Whether a failure with this scope shows on the page of `session`
    /// (`None`: a page that is not a session's) while the model's selection
    /// is at `epoch`.
    #[must_use]
    pub fn shows_on(self, session: Option<SessionId>, epoch: u64) -> bool {
        match self {
            Self::Session(id) => session == Some(id),
            Self::Page(at) => at == epoch,
            Self::Project(_) | Self::Worktree(_) => false,
        }
    }
}

/// The last failed action, with the page it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionError {
    /// Where it is shown.
    pub scope: ErrorScope,
    /// The reason, in words for the user.
    pub message: String,
    condition: Option<PageCondition>,
}

/// Preconditions of actions on the project/worktree pages. Identity changes
/// (labels, rank, timestamps) do not resolve a failure.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PageCondition {
    WorktreeLifecycle {
        id: WorktreeId,
        state: WorktreeState,
    },
    Worktree {
        id: WorktreeId,
        state: WorktreeState,
        dirty: Option<bool>,
        missing: bool,
        live: u32,
    },
    ProjectLifecycle {
        id: ProjectId,
        state: fleet_core::model::ProjectState,
    },
    ProjectRemoval {
        id: ProjectId,
        state: fleet_core::model::ProjectState,
        live: u32,
        worktrees: usize,
    },
}

impl PageCondition {
    fn worktree_lifecycle(model: &Model, id: WorktreeId) -> Option<Self> {
        Some(Self::WorktreeLifecycle {
            id,
            state: model.worktree(id)?.worktree.state.clone(),
        })
    }

    fn of(model: &Model, key: NodeKey) -> Option<Self> {
        match key {
            NodeKey::Worktree(id) => Self::worktree(model, id),
            NodeKey::Project(id) => Some(Self::ProjectLifecycle {
                id,
                state: model.project(id)?.state.clone(),
            }),
            _ => None,
        }
    }

    // Only project removal requires an empty project. Create and attach can
    // publish their own row changes before their refusal reaches the GUI.
    fn project_removal(model: &Model, id: ProjectId) -> Option<Self> {
        Some(Self::ProjectRemoval {
            id,
            state: model.project(id)?.state.clone(),
            live: model.project_counts(id).live,
            worktrees: model.project_worktree_count(id),
        })
    }

    fn worktree(model: &Model, id: WorktreeId) -> Option<Self> {
        let node = model.worktree(id)?;
        Some(Self::Worktree {
            id,
            state: node.worktree.state.clone(),
            dirty: node
                .status
                .as_ref()
                .map(fleet_core::model::WorktreeStatus::is_dirty),
            missing: node.status.as_ref().is_some_and(|s| s.missing),
            live: model.worktree_counts(id).live,
        })
    }

    fn holds(&self, model: &Model) -> bool {
        match self {
            Self::WorktreeLifecycle { id, state } => model
                .worktree(*id)
                .is_some_and(|node| node.worktree.state == *state),
            Self::Worktree {
                id,
                state,
                dirty,
                missing,
                live,
            } => model.worktree(*id).is_some_and(|node| {
                node.worktree.state == *state
                    && node
                        .status
                        .as_ref()
                        .map(fleet_core::model::WorktreeStatus::is_dirty)
                        == *dirty
                    && node.status.as_ref().is_some_and(|s| s.missing) == *missing
                    && model.worktree_counts(*id).live == *live
            }),
            Self::ProjectLifecycle { id, state } => model
                .project(*id)
                .is_some_and(|project| project.state == *state),
            Self::ProjectRemoval {
                id,
                state,
                live,
                worktrees,
            } => model.project(*id).is_some_and(|p| {
                p.state == *state
                    && model.project_counts(*id).live == *live
                    && model.project_worktree_count(*id) == *worktrees
            }),
        }
    }
}

/// Everything the views show.
#[derive(Debug)]
pub struct AppState {
    /// The entity mirror and sidebar tree.
    pub model: Model,
    /// Daemon connection state.
    pub conn: ConnState,
    /// What is shown of the latest `daemon_status`.
    pub daemon: Option<DaemonReadout>,
    /// Events per second, from deltas of `events_published`.
    events_per_sec: Option<f64>,
    /// Whether this is a synthetic demo run.
    pub demo: bool,
    /// Durable events applied since start.
    pub events_applied: u64,
    /// Times a full re-list replaced the model.
    pub relists: u64,
    /// Set when the selection changed from outside the sidebar; the sidebar
    /// scrolls it into view and clears the flag.
    pub reveal: bool,
    /// The session open in the detail pane (one at a time, so transcript
    /// memory is bounded by one window).
    pub session: Option<SessionSlot>,
    /// The extension panel of the open session.
    pub panel: ext_panel::ExtPanel,
    /// Of sessions that are not open: a press without an answer, or its notice.
    left_panels: HashMap<SessionId, ext_panel::ExtPanel>,
    /// The usage windows each closed session dismissed a banner for, so that a
    /// banner stays dismissed when the session is opened again. Kept only for
    /// sessions with a dismissal; an entry goes when its window crosses again or
    /// resets while the session is open.
    usage_dismissed: HashMap<SessionId, HashMap<CompactString, UsageDismissal>>,
    /// The last ended turn whose notice the user dismissed, per session.
    closed_ends: HashMap<SessionId, fleet_core::TurnId>,
    /// Why the daemon refused Focus Mode, per session: the toggle stays off
    /// and says why, also after the person switches away and back. One entry
    /// per refused session, dropped when its row turns Focus Mode on or the
    /// session goes away.
    focus_refused: HashMap<SessionId, crate::model::FocusRefusal>,
    /// Worktrees whose removal without force was sent and that still exist:
    /// their dialog offers force, because the daemon may have refused.
    removal_tried: HashSet<WorktreeId>,
    /// New connections made so far: a Focus Mode request names the one it
    /// went out on.
    conn_count: u64,
    /// The last failed action, shown as a notice on the page it belongs to
    /// ([`ErrorScope`]) until dismissed. Read it through
    /// [`AppState::page_error`] and [`AppState::session_error`].
    pub action_error: Option<ActionError>,
    /// Number of interrupted-session continuations the daemon queued.
    pub(crate) interrupted_queued: Option<usize>,
    /// The toast stack's cards (`state/toasts.rs`).
    pub toasts: crate::model::Toasts,
    /// The daemon's latest answer to a message the composer sent, kept until
    /// the composer takes it ([`AppState::take_message_outcome`]).
    message_outcome: Option<(SessionId, bool)>,
    /// The authentication switch currently waiting for the daemon.
    pub session_endpoint_pending: Option<SessionId>,
    pub(crate) stopping: Vec<SessionId>,
    /// One entry per handoff edit sent and not yet answered: the session's
    /// composer holds Send until its edits settle.
    pub handoffs_settling: Vec<SessionId>,
    /// One entry per message (turn or steer) sent and not yet answered: the
    /// harness chip waits, so a handoff never lands before that message.
    pub messages_in_flight: Vec<SessionId>,
    /// The handoff waiting for the person's yes to the background-work
    /// warning ([`OverlayRequest::ConfirmHandoff`]).
    /// With the background tasks the warning shows (staged when it opens):
    /// the accept covers exactly these.
    pub handoff_confirm: Option<(
        SessionId,
        fleet_core::model::HarnessRef,
        Vec<fleet_core::background::BackgroundTask>,
    )>,
    /// The session whose info drawer is open; refresh its endpoint catalog.
    session_details: Option<SessionId>,
    /// A floating surface to open (consumed by the workspace).
    pub overlay: Option<OverlayRequest>,
    /// The session whose title is being edited in its header.
    pub renaming: Option<SessionId>,
    /// The worktree whose label is being edited in its page header.
    pub labelling: Option<WorktreeId>,
    /// A session whose composer should take the keyboard once it is open:
    /// set when the user chooses that session ([`AppState::select_session`],
    /// [`AppState::focus_selected_composer`]) and taken by the workspace after
    /// the change settles. The workspace drops it if an overlay holds the
    /// keyboard, a title is being edited, or the selection has moved on.
    pub focus_composer: Option<SessionId>,
    /// Closed tabs of a worktree, as last listed.
    pub closed_tabs: Option<(WorktreeId, Vec<SessionRow>)>,
    /// What the user found in a project's own repository when they asked to
    /// scan it (nothing scans unless they do).
    pub scan: ScanModel,
    /// When the shown worktree needs a status refresh.
    pub refresh: OpenRefresh,
    /// The new-session picker's starting choice.
    pub new_session: NewSessionDefaults,
    /// The plugins & skills panel's data.
    pub plugins: PluginsModel,
    /// The managed MCP servers (Settings > MCP servers, the panel's toggles).
    pub mcp: McpServersModel,
    /// The harnesses the daemon listed, with their models and efforts (what
    /// the pickers and the composer's model and effort controls offer).
    pub harnesses: HarnessCatalog,
    /// The source of the add-project request the open dialog is waiting on.
    /// Only that request's answer goes to the dialog; any other failure is a
    /// notice on the page.
    pub adding_project: Option<String>,
    /// The answer to [`Self::adding_project`], until the dialog takes it.
    pub added_project: Option<AddedProject>,
    /// Counts the catalogs received, so a view can tell "the same list" from
    /// "a new one" without comparing them.
    pub harnesses_rev: u64,
    /// Whether the scripted test harness (`fake`) is offered in pickers: a
    /// launch option (`--dev-harnesses`), and always in demo mode.
    pub dev_harnesses: bool,
    /// The harness list is due: the connection just came up.
    harnesses_due: bool,
    pub(crate) harnesses_failed: bool,
    harnesses_seen: u64,
    /// Every action the UI asked for, in order (the headless harness checks
    /// what a click sends, and so do the GUI tests; there is no bridge to
    /// receive it).
    #[cfg(any(test, feature = "headless"))]
    pub sent: Vec<Action>,
    /// How many daemon restarts the UI asked for (the headless harness).
    #[cfg(feature = "headless")]
    pub restarts: u32,
    /// The "Import from Canopy" flow.
    pub import: ImportFlow,
    /// A call was refused because the daemon does not serve that method:
    /// whatever its build id says, it is older than this app. Cleared when a
    /// different daemon process connects.
    daemon_outdated: bool,
    /// The daemon process the connection last came up to (`pid`, start time).
    seen_daemon: Option<(u32, fleet_core::Timestamp)>,
    /// The plugin manager page's data.
    pub manager: ManagerModel,
    /// The selection epoch the plugin manager page was opened at: it shows
    /// in the detail pane until the user selects anything in the tree.
    plugins_page: Option<u64>,
    /// The Settings page's data.
    pub settings: SettingsModel,
    /// Installed local applications; inert unless an OS backend or fake is installed.
    pub open_in: crate::open_in::OpenIn,
    /// The selection epoch the Settings page was opened at (like
    /// `plugins_page`: one page at a time, the tree's selection closes it).
    settings_page: Option<u64>,
    /// The selection epoch the Interrupted Sessions page was opened at (like
    /// `plugins_page`).
    interrupted_page: Option<u64>,
    /// The cause filter shown on the Interrupted Sessions page.
    pub(crate) interrupted_filter: InterruptedFilter,
    /// The selection epoch the Scheduled page was opened at (like
    /// `plugins_page`).
    scheduled_page: Option<u64>,
    /// The scheduled sends still to come (the Scheduled page and the chips).
    pub scheduled: crate::model::ScheduledModel,
    /// The save the open edit dialog waits on, or why it was refused. `None`
    /// after a save: the daemon has taken it.
    pub(crate) scheduled_save: Option<Result<fleet_core::ScheduledSendId, String>>,
    /// A "New group" whose editor opens when its group arrives.
    pending_group_editor: Option<groups::PendingEditor>,
    /// The group whose configure popover is open, and the refusal of its
    /// last rename, shown under the name field.
    group_editing: Option<(fleet_core::WorktreeGroupId, Option<String>)>,
    /// A preferences write is in flight; one more follows it when
    /// [`Self::prefs_resave`] says the choice changed meanwhile.
    prefs_saving: bool,
    prefs_write: Option<futures::future::Shared<Task<Result<(), String>>>>,
    prefs_quitting: bool,
    window_save: Option<Task<()>>,
    prefs_resave: bool,
    /// Every command the UI sent (the headless harness checks what a click
    /// sends; there is no bridge to receive it).
    #[cfg(feature = "headless")]
    pub commands: Vec<Command>,
    opened_at: Option<Instant>,
    /// A session to select once it is listed and shown, and whether its
    /// composer then takes the keyboard.
    pending_select: Option<(SessionId, bool)>,
    initial_select: Option<usize>,
    last_status: Option<(Instant, u64)>,
    /// Fails the open session if it is still `Loading` after [`OPEN_TIMEOUT`].
    open_timeout: Option<Task<()>>,
    _drain: Task<()>,
}

impl AppState {
    pub(crate) fn picker_ready(&self) -> bool {
        let ConnState::Connected(daemon) = &self.conn else {
            return false;
        };
        !self.harnesses.awaiting_refresh
            && self
                .harnesses
                .select_source
                .is_none_or(|source| source == daemon.select_source())
    }

    pub(crate) fn can_offer_select(&self) -> bool {
        self.harnesses.select_source.is_some() && self.picker_ready()
    }

    /// Whether the connected daemon can fork sessions
    /// (`feature::SESSION_FORK`).
    #[must_use]
    pub fn can_fork(&self) -> bool {
        matches!(&self.conn, ConnState::Connected(summary) if summary.fork)
    }

    /// Whether the connected daemon serves Focus Mode (`feature::SESSION_FOCUS`).
    #[must_use]
    pub fn can_focus(&self) -> bool {
        matches!(&self.conn, ConnState::Connected(summary) if summary.focus)
    }

    /// Whether the connected daemon records worktree creation origins
    /// (`feature::WORKTREE_CREATED_BY`).
    #[must_use]
    pub fn records_origins(&self) -> bool {
        matches!(&self.conn, ConnState::Connected(summary) if summary.created_by)
    }

    /// Whether the connected daemon names the session (or "an agent") behind
    /// a CLI or MCP worktree creation (`feature::WORKTREE_CREATED_BY_SESSION`).
    #[must_use]
    pub fn attributes_creators(&self) -> bool {
        matches!(&self.conn, ConnState::Connected(summary) if summary.created_by_session)
    }

    /// Whether the connected daemon keeps pins (`feature::PINS`).
    #[must_use]
    pub fn can_pin(&self) -> bool {
        matches!(&self.conn, ConnState::Connected(summary) if summary.pins)
    }

    /// Pins or unpins the session or worktree of row `key` (either copy).
    /// The pinned section changes when the daemon's upsert event arrives.
    pub fn set_pinned(&mut self, key: NodeKey, pinned: bool, cx: &mut Context<'_, Self>) {
        if !self.can_pin() {
            return;
        }
        let action = match key.unpinned() {
            NodeKey::Session(session) => Action::SetSessionPinned { session, pinned },
            NodeKey::Worktree(worktree) => Action::SetWorktreePinned { worktree, pinned },
            _ => return,
        };
        self.act(action, cx);
    }

    /// Whether the connected daemon can reorder rows (`feature::REORDER`).
    #[must_use]
    pub fn can_reorder(&self) -> bool {
        matches!(&self.conn, ConnState::Connected(summary) if summary.reorder)
    }

    /// Asks the daemon to put `moving` immediately `place` `anchor`, its
    /// sibling (both projects, both worktrees, or both sessions). Does
    /// nothing without the feature or for a mismatched pair. The new order
    /// shows when the daemon's event arrives.
    pub fn request_move(
        &mut self,
        moving: NodeKey,
        anchor: NodeKey,
        place: Place,
        cx: &mut Context<'_, Self>,
    ) {
        if !self.can_reorder() {
            return;
        }
        if let Some(action) = move_action(&self.model, moving, anchor, place) {
            self.act(action, cx);
        }
    }

    /// Moves the selected sidebar row to its previous or next sibling when
    /// the connected daemon supports reordering.
    pub fn move_row(&mut self, key: NodeKey, down: bool, cx: &mut Context<'_, Self>) {
        if !self.can_reorder() || !self.model.can_reorder(key) {
            return;
        }
        let Some((previous, next)) = self.model.reorder_neighbours(key) else {
            return;
        };
        let (anchor, place) = if down {
            (next, Place::After)
        } else {
            (previous, Place::Before)
        };
        if let Some(anchor) = anchor {
            self.request_move(key, anchor, place, cx);
        }
    }

    /// Reports a failed action on the page showing now: it goes when the
    /// selection moves.
    pub fn fail_on_page(&mut self, message: String) {
        self.action_error = Some(ActionError {
            scope: ErrorScope::Page(self.model.selection_epoch()),
            message,
            condition: None,
        });
    }

    /// Reports a failed action on `session`'s page only.
    pub fn fail_in_session(&mut self, session: SessionId, message: String) {
        self.action_error = Some(ActionError {
            scope: ErrorScope::Session(session),
            message,
            condition: None,
        });
    }

    /// Retains a refusal on its target, even when a sidebar action did not
    /// select that row. There is still only one last action error.
    fn fail_for_row(&mut self, key: NodeKey, message: String, precondition: bool) -> bool {
        let scope = match key {
            NodeKey::Project(id) if self.model.project(id).is_some() => ErrorScope::Project(id),
            NodeKey::Worktree(id) if self.model.worktree(id).is_some() => ErrorScope::Worktree(id),
            _ => return false,
        };
        self.action_error = Some(ActionError {
            scope,
            message,
            condition: precondition
                .then(|| PageCondition::of(&self.model, key))
                .flatten(),
        });
        true
    }

    /// The retained action failure marked on this sidebar row.
    #[must_use]
    pub fn row_error(&self, key: NodeKey) -> Option<&str> {
        self.action_error
            .as_ref()
            .filter(|error| match (error.scope, key) {
                (ErrorScope::Project(a), NodeKey::Project(b)) => a == b,
                (ErrorScope::Worktree(a), NodeKey::Worktree(b)) => a == b,
                _ => false,
            })
            .map(|error| error.message.as_str())
    }

    /// A failure for the showing page. Targeted failures never leak into
    /// Settings or the plugin manager that covers that selection.
    #[must_use]
    pub fn page_error(&self) -> Option<&str> {
        self.action_error
            .as_ref()
            .filter(|error| {
                error.scope.shows_on(None, self.model.selection_epoch())
                    || (!self.settings_page_open()
                        && !self.plugins_page_open()
                        && !self.interrupted_page_open()
                        && !self.scheduled_page_open()
                        && match error.scope {
                            ErrorScope::Project(id) => {
                                self.model.selection() == Some(NodeKey::Project(id))
                            }
                            ErrorScope::Worktree(id) => self.model.selected_worktree() == Some(id),
                            _ => false,
                        })
            })
            .map(|error| error.message.as_str())
    }

    /// Whether the last failure is a start that the daemon refused while the
    /// checkout was marked as missing. Its words name that state, too.
    pub(crate) fn start_refused_missing(&self) -> bool {
        use PageCondition::Worktree;
        self.action_error.as_ref().is_some_and(|e| {
            matches!(e.scope, ErrorScope::Page(_))
                && matches!(e.condition, Some(Worktree { missing: true, .. }))
        })
    }

    /// A failure on this session, the current page, or its worktree.
    #[must_use]
    pub fn session_error(&self, session: SessionId) -> Option<&str> {
        self.action_error
            .as_ref()
            .filter(|error| {
                error
                    .scope
                    .shows_on(Some(session), self.model.selection_epoch())
                    || matches!(error.scope, ErrorScope::Worktree(id)
                    if self.model.session(session).and_then(|row| row.worktree) == Some(id))
            })
            .map(|error| error.message.as_str())
    }

    /// Creates the state and starts the drain task for `mailbox`.
    pub fn new(
        cx: &mut Context<'_, Self>,
        mailbox: Arc<Mailbox>,
        defaults: ExpandDefaults,
        demo: bool,
    ) -> Self {
        let drain = cx.spawn(async move |this, cx| {
            let mut buf: Vec<Update> = Vec::with_capacity(1024);
            loop {
                mailbox.wait().await;
                let taken = mailbox.take(&mut buf);
                let alive = this
                    .update(cx, |state, cx| {
                        state.apply_updates(&mut buf, taken.overflowed, cx);
                    })
                    .is_ok();
                buf.clear();
                if !alive {
                    break;
                }
                // One apply + notify per frame, however fast updates arrive.
                cx.background_executor().timer(DRAIN_INTERVAL).await;
            }
        });
        Self {
            model: Model::new(defaults),
            conn: ConnState::Connecting,
            daemon: None,
            events_per_sec: None,
            demo,
            events_applied: 0,
            relists: 0,
            reveal: false,
            session: None,
            panel: ext_panel::ExtPanel::default(),
            left_panels: HashMap::new(),
            usage_dismissed: HashMap::new(),
            closed_ends: HashMap::new(),
            focus_refused: HashMap::new(),
            removal_tried: HashSet::new(),
            conn_count: 0,
            action_error: None,
            interrupted_queued: None,
            toasts: crate::model::Toasts::default(),
            message_outcome: None,
            session_endpoint_pending: None,
            handoffs_settling: Vec::new(),
            stopping: Vec::new(),
            messages_in_flight: Vec::new(),
            handoff_confirm: None,
            session_details: None,
            #[cfg(any(test, feature = "headless"))]
            sent: Vec::new(),
            #[cfg(feature = "headless")]
            restarts: 0,
            overlay: None,
            renaming: None,
            labelling: None,
            focus_composer: None,
            closed_tabs: None,
            scan: ScanModel::default(),
            refresh: OpenRefresh::default(),
            new_session: NewSessionDefaults {
                harness: HarnessRef::new(if demo {
                    HarnessKind::Fake
                } else {
                    HarnessKind::Claude
                }),
                model: String::new(),
                endpoint: None,
                effort: String::new(),
                permission_mode: PermissionMode::Ask,
            },
            plugins: PluginsModel::default(),
            mcp: McpServersModel::default(),
            harnesses: HarnessCatalog::default(),
            harnesses_rev: 0,
            adding_project: None,
            added_project: None,
            dev_harnesses: demo,
            harnesses_due: false,
            harnesses_failed: false,
            harnesses_seen: 0,
            import: ImportFlow::new(),
            daemon_outdated: false,
            seen_daemon: None,
            manager: ManagerModel::default(),
            plugins_page: None,
            settings: SettingsModel::new(
                PrefsState::new(Prefs::default(), Locks::default(), ThemeMode::Dark, None),
                None,
            ),
            open_in: crate::open_in::OpenIn::default(),
            settings_page: None,
            interrupted_page: None,
            interrupted_filter: InterruptedFilter::All,
            scheduled_page: None,
            scheduled: crate::model::ScheduledModel::default(),
            scheduled_save: None,
            pending_group_editor: None,
            group_editing: None,
            prefs_saving: false,
            prefs_write: None,
            prefs_quitting: false,
            window_save: None,
            prefs_resave: false,
            #[cfg(feature = "headless")]
            commands: Vec::new(),
            opened_at: None,
            pending_select: None,
            initial_select: None,
            last_status: None,
            open_timeout: None,
            _drain: drain,
        }
    }

    /// Applies a drained backlog in order, then notifies once if anything
    /// shown changed.
    fn apply_updates(
        &mut self,
        updates: &mut Vec<Update>,
        overflowed: bool,
        cx: &mut Context<'_, Self>,
    ) {
        let started = Instant::now();
        let count = updates.len();
        let mut relist_catalog = false;
        let mut test_after: Vec<fleet_core::EndpointId> = Vec::new();
        // What the open pages show that this batch made stale: each list is
        // read again once, after the loop, however many events said so. The
        // pages cannot open or close while a batch applies.
        let showing = self.catalogs_showing();
        let mut refetch = CatalogRefetch::default();
        // Whether anything shown changed. The frequent updates (events, status
        // polls, connection ticks, transcript deliveries) say so themselves;
        // the rest answer something the user did and always count. Nothing
        // changed means no notify and so no frame (`docs/design/motion.md`).
        let mut changed = overflowed;
        // Whether the open session's panel may be out of date (events lost too).
        let mut panel_due = overflowed;
        if overflowed {
            self.panel.gap();
            // Events were dropped, catalog changes among them perhaps.
            refetch.note_all(&showing);
        }
        for update in updates.drain(..) {
            changed |= match update {
                Update::Event(EventBody::SessionPlugins(info))
                | Update::SessionPluginsChanged(info) => {
                    // Only the session the panel is open for is tracked; the
                    // rest of the fleet's selections are of no interest here.
                    refetch.note_usage_changed(&showing);
                    if self.is_open(info.session) {
                        panel_due = self.panel.select(&info, panel_due);
                    }
                    self.plugins.apply_session(info);
                    true
                }
                Update::Event(EventBody::SessionPanelChanged { session, .. }) => {
                    panel_due |= self.panel.open && self.is_open(session);
                    false
                }
                Update::PanelGap => self.panel.gap(),
                Update::Pressed(id, outcome) => {
                    panel_due |= self.panel.pressed(id, &outcome);
                    self.left_panels.retain(|_, panel| {
                        panel.pressed(id, &outcome);
                        panel.unsettled()
                    });
                    true
                }
                Update::Panel {
                    session,
                    tab,
                    after,
                    outcome,
                } => self.is_open(session) && self.panel.apply(tab.as_ref(), after, outcome),
                Update::Event(EventBody::ScheduledSendUpserted(send)) => {
                    self.scheduled.apply(*send)
                }
                Update::Event(EventBody::CatalogChanged(catalog)) => {
                    // Nothing shown changes until the re-read answers (and a
                    // closed page reads nothing).
                    if catalog == fleet_protocol::Catalog::Harnesses {
                        self.harnesses_seen = crate::bridge::next_harness_read();
                    }
                    refetch.note(catalog, &showing);
                    false
                }
                Update::Event(body) => {
                    if showing.manager && changes_usage(&self.model, &body) {
                        refetch.note_usage_changed(&showing);
                    }
                    // A worktree appeared or went away: the scan results on
                    // screen (if the user scanned) follow, without scanning
                    // again.
                    self.scan.apply_event(&body);
                    let applied = self.model.apply(body) != Applied::Ignored;
                    if applied {
                        self.events_applied += 1;
                    }
                    applied
                }
                Update::Model(new) => {
                    let mut new = *new;
                    new.inherit_view_state(&mut self.model);
                    new.set_side_worktrees(self.settings.prefs.effective().side_worktrees);
                    new.seed_collapsed_groups(&self.settings.prefs.prefs().collapsed_groups);
                    self.model = new;
                    self.relists += 1;
                    // A re-list follows a gap in the events (a lagged or
                    // expired subscription, a new connection): catalog
                    // changes in it are lost, so every open list is stale.
                    refetch.note_all(&showing);
                    panel_due = true;
                    true
                }
                Update::Conn(state) => {
                    // A page opened before the daemon was reachable asked
                    // for a catalog nobody answered: ask again once connected.
                    let differs = state != self.conn;
                    relist_catalog |= self.set_conn(state);
                    differs
                }
                Update::Transcript {
                    session,
                    serial,
                    update,
                } => {
                    // A delivery for another slot (the session was closed,
                    // reopened or retried meanwhile) is stale: drop it.
                    if let Some(slot) = self.slot_for(session, serial) {
                        slot.apply(update);
                        true
                    } else {
                        false
                    }
                }
                Update::ApprovalFailed {
                    session,
                    request,
                    message,
                } => {
                    if let Some(slot) = self.session.as_mut().filter(|s| s.id() == session) {
                        slot.answer_failed(request);
                    }
                    self.fail_in_session(session, message);
                    true
                }
                Update::ClosedTabs { worktree, sessions } => {
                    self.closed_tabs = Some((worktree, sessions));
                    true
                }
                Update::Scan {
                    project,
                    scan,
                    result,
                } => {
                    self.scan.finish(project, scan, result);
                    true
                }
                Update::Attached { project, results } => {
                    let message = self.scan.attached(&results);
                    if let Some(message) = message {
                        // A success can reach the model after this reply. Its
                        // upsert is not recovery for another path's refusal,
                        // so partial batches keep their dismissible outcome.
                        let precondition = results.iter().all(|result| {
                            matches!(
                                &result.outcome,
                                fleet_protocol::response::AttachOutcome::Failed(error)
                                    if error.code == fleet_protocol::ErrorCode::Conflict
                            )
                        });
                        self.fail_for_row(NodeKey::Project(project), message, precondition);
                    }
                    true
                }
                Update::PluginCatalog(catalog) => {
                    self.plugins.set_catalog(catalog);
                    true
                }
                Update::PluginUsage(usage) => {
                    self.manager.set_usage(usage);
                    true
                }
                Update::Approvals(read, result) => {
                    let first = self.manager.approval_floor;
                    let latest = self.manager.approval_read;
                    let cursor = read == first && self.manager.after.is_some();
                    if !(first..=latest).contains(&read) || (cursor && read != latest) {
                        continue;
                    }
                    let closed = "The list is no longer open, load it again.";
                    if cursor && result.as_ref().is_err_and(|error| error == closed) {
                        self.load_approvals(None, cx);
                        changed = true;
                        continue;
                    }
                    self.manager.refresh_note = None;
                    if read > first {
                        if result.is_err() && matches!(self.manager.approvals, Some(Ok(_))) {
                            self.manager.approval_floor = read;
                            self.manager.refresh_note = Some("Could not refresh approvals.");
                            changed = true;
                            continue;
                        }
                        self.manager.after = None;
                        if let (Some(staged), Ok(page)) = (&self.manager.disable, &result) {
                            let key = &staged.key;
                            let current = page
                                .rows
                                .iter()
                                .find(|row| row.key.scope == key.scope && row.key.id == key.id);
                            if current.map_or(page.next.is_none(), |row| row != staged) {
                                let subject = approval_subject(staged);
                                let time = crate::format::approval_time(crate::clock::now(cx));
                                self.clear_approval_confirmation();
                                let reason =
                                    format!("{subject}, {time}: Approval changed. Check it again.");
                                self.manager.approval_note = Some(Ok(reason));
                            }
                        }
                    }
                    self.manager.approval_floor = read;
                    self.manager.approvals = Some(result);
                    true
                }
                Update::ApprovalEdited(mut result) => {
                    let edited = self.manager.editing.take();
                    if let (Some((subject, true)), Ok(text)) = (&edited, &mut result) {
                        let copies = text
                            .split_once(": session approvals: ")
                            .and_then(|(_, rest)| rest.split_once('.'))
                            .map_or("count unavailable", |(counts, _)| counts);
                        let time = crate::format::approval_time(crate::clock::now(cx));
                        *text = format!(
                            "{subject} was removed at {time}. Session copies at removal: {copies}. You can remove their approvals below."
                        );
                    } else if let Some((subject, _)) = edited {
                        let time = crate::format::approval_time(crate::clock::now(cx));
                        let (Ok(text) | Err(text)) = &mut result;
                        *text = format!("{subject}, {time}: {text}");
                    }
                    self.manager.approval_note = Some(result);
                    if self.plugins_page_open() {
                        self.load_approvals(None, cx);
                    }
                    true
                }
                Update::PluginDone { id, result } => {
                    // The answer carries the catalog's new state (or fully
                    // determines it): the page shows it with the outcome,
                    // not a quarter of a second later when the re-read the
                    // daemon's event asks for answers.
                    if let Ok(done) = &result {
                        self.apply_plugin_done(done);
                    }
                    if self.manager.finish(id, result)
                        && self.settings_page_open()
                        && self.settings.section == SettingsSection::Plugins
                        && let Some(finished) = self.manager.finished()
                        && matches!(&finished.request, PluginRequest::Enable(_))
                        && let crate::model::Outcome::Failed(message) = &finished.outcome
                    {
                        // Settings links to the manager but does not render its
                        // operation notice. Keep this current refusal visible.
                        self.fail_on_page(format!("{}: {message}", finished.request.failure()));
                    }
                    true
                }
                Update::SessionPlugins(info) => {
                    if self.is_open(info.session) {
                        panel_due = self.panel.select(&info, panel_due);
                    }
                    self.plugins.apply_session(*info);
                    true
                }
                Update::ProjectPlugins { project, selection } => {
                    self.plugins.apply_project(project, selection);
                    true
                }
                Update::Harnesses(seq, _) | Update::HarnessesFailed(seq)
                    if seq <= self.harnesses_seen =>
                {
                    false
                }
                Update::HarnessesFailed(seq) => {
                    self.harnesses_seen = seq;
                    self.harnesses_failed = true;
                    true
                }
                Update::Harnesses(seq, catalog) => {
                    self.harnesses_seen = seq;
                    // A re-read after a `harnesses` change that brought the
                    // same list changes nothing shown.
                    let differs = *catalog != self.harnesses;
                    if differs {
                        self.harnesses = *catalog;
                        self.harnesses_rev += 1;
                    }
                    std::mem::take(&mut self.harnesses_failed) || differs
                }
                Update::SettingSources(result) => {
                    self.settings.setting_sources.loaded(result);
                    true
                }
                Update::SettingSourcesSaved { id, result } => {
                    self.settings.setting_sources.finish(id, result);
                    true
                }
                Update::Limits(result) => {
                    self.settings.limits.loaded(result);
                    true
                }
                Update::LimitSaved { id, result } => {
                    self.settings.limits.finish(id, result);
                    true
                }
                Update::OnRestart(result) => {
                    self.settings.on_restart.loaded(result);
                    true
                }
                Update::OnRestartSaved(result) => {
                    self.settings.on_restart.finish(result);
                    true
                }
                Update::UsageResume(result) => {
                    self.settings.usage_resume.loaded(result);
                    true
                }
                Update::UsageResumeSaved(result) => {
                    self.settings.usage_resume.finish(result);
                    true
                }
                Update::ScheduledSends(result) => {
                    match result {
                        Ok(sends) => self.scheduled.loaded(sends),
                        Err(error) => {
                            self.scheduled.load_failed();
                            tracing::warn!(%error, "could not list scheduled sends");
                        }
                    }
                    true
                }
                Update::Import { generation, update } => {
                    self.import.apply_update(generation, update);
                    true
                }
                Update::Endpoints { result, details } => {
                    self.settings
                        .endpoints
                        .set_list(result.map(|list| (list, details)));
                    if self.settings_page_open()
                        && self.settings.section == SettingsSection::Endpoints
                    {
                        self.recount_endpoint_use();
                    }
                    true
                }
                Update::EndpointDone { id, result } => {
                    // Likewise: the saved profile, or the removal, shows
                    // with the outcome.
                    match &result {
                        Ok(EndpointDone::Saved(info)) => {
                            self.settings.endpoints.upsert((**info).clone());
                        }
                        Ok(EndpointDone::Removed(endpoint)) => {
                            self.settings.endpoints.remove(*endpoint);
                        }
                        Err(_) => {}
                    }
                    test_after.extend(self.settings.endpoints.finish_op(id, result));
                    true
                }
                Update::AccountProxy(read) => {
                    self.settings.endpoints.proxy_mut().loaded(read);
                    true
                }
                Update::AccountProxyDone { id, result } => {
                    self.settings.endpoints.proxy_mut().finish(id, result);
                    true
                }
                Update::EndpointTested {
                    endpoint,
                    result,
                    details,
                } => {
                    self.settings
                        .endpoints
                        .finish_test(endpoint, result.map(|test| (test, details)));
                    true
                }
                Update::Routes { generation, routes } => {
                    self.settings.endpoints.finish_routes(generation, &routes);
                    true
                }
                Update::McpServers(result) => {
                    self.mcp.set_list(result);
                    true
                }
                Update::McpDone { id, result } => self.apply_mcp_done(id, result),
                Update::McpSignIn { id, update } => {
                    self.apply_mcp_sign_in(id, update, cx);
                    true
                }
                Update::CanopyAccount {
                    seq,
                    result,
                    daemon,
                } => {
                    let before = self.settings.canopy.applied();
                    let load_before = self.settings.canopy.load().clone();
                    if self.settings.canopy.loaded(seq, result) {
                        self.reread_canopy(cx);
                    }
                    let toasted = self.settings.canopy.applied() != before
                        && self.canopy_account_read(daemon, cx);
                    // An unchanged reply draws nothing off the Canopy page.
                    toasted
                        || self.catalogs_showing().canopy
                        || self.settings.canopy.load() != &load_before
                }
                Update::CanopySignIn { id, update } => {
                    self.apply_canopy_sign_in(id, update, cx);
                    true
                }
                Update::CanopyCancelled { id, result } => {
                    if self.settings.canopy.cancelled(id, result) {
                        self.reread_canopy(cx);
                    }
                    true
                }
                Update::CanopySignedOut { id, result } => {
                    if self.settings.canopy.signed_out(id, result) {
                        self.reread_canopy(cx);
                    }
                    true
                }
                Update::CanopyWebOpened { id, result } => {
                    self.apply_canopy_web(id, result, cx);
                    true
                }
                Update::CanopyTurnSignal { id, result } => {
                    if self.settings.canopy.turn_signal_set(id, result) {
                        self.reread_canopy(cx);
                    }
                    true
                }
                Update::CanopyIngest { id, result } => {
                    if self.settings.canopy.ingest_set(id, result) {
                        self.reread_canopy(cx);
                    }
                    true
                }
                Update::McpUsage { server, result } => {
                    self.mcp.set_usage(&server, result);
                    true
                }
                Update::WorktreeActionFailed {
                    worktree,
                    message,
                    precondition,
                } => self.fail_for_row(NodeKey::Worktree(worktree), message, precondition),
                Update::SessionStartFailed {
                    worktree,
                    message,
                    precondition,
                } => {
                    // Cmd-T also works while Settings or the manager covers
                    // the selected worktree. A start failure belongs there too.
                    if self.model.selected_worktree() == Some(worktree) {
                        self.fail_on_page(message);
                        if precondition && let Some(error) = &mut self.action_error {
                            error.condition = PageCondition::worktree(&self.model, worktree);
                        }
                        true
                    } else {
                        false
                    }
                }
                Update::ProjectRemovalFailed {
                    project,
                    message,
                    precondition,
                } => {
                    let changed = self.fail_for_row(NodeKey::Project(project), message, false);
                    if changed
                        && precondition
                        && let Some(error) = &mut self.action_error
                    {
                        error.condition = PageCondition::project_removal(&self.model, project);
                    }
                    changed
                }
                Update::ProjectActionFailed {
                    project,
                    message,
                    precondition,
                } => self.fail_for_row(NodeKey::Project(project), message, precondition),
                Update::GroupRenameFailed {
                    project,
                    group,
                    message,
                } => self.group_rename_failed(project, group, message),
                Update::WorktreeNotReady(worktree) => {
                    // The event may have overtaken the refused request.
                    if self.model.selected_worktree() == Some(worktree)
                        && let Some(reason) =
                            self.session_disabled_reason(worktree).map(str::to_owned)
                    {
                        self.fail_on_page(reason);
                        if let Some(error) = &mut self.action_error {
                            error.condition =
                                PageCondition::worktree_lifecycle(&self.model, worktree);
                        }
                        true
                    } else {
                        false
                    }
                }
                Update::ActionFailed(message) => {
                    self.fail_on_page(message);
                    true
                }
                Update::ScheduledSaved(id, result) => {
                    if self.scheduled_save == Some(Ok(id)) {
                        self.scheduled_save = result.err().map(Err);
                    } else if let Err(why) = result {
                        // The dialog was closed meanwhile.
                        self.fail_on_page(format!("Could not change the scheduled message: {why}"));
                    }
                    true
                }
                Update::RemovalWarning(message) => {
                    // No clock: it stays until the person closes it.
                    self.toasts.push(
                        crate::model::ToastTone::Attention,
                        "Worktree removal".into(),
                        Some(message),
                    );
                    true
                }
                Update::InterruptedQueued(count) => {
                    self.interrupted_queued = (count > 0).then_some(count);
                    true
                }
                Update::FocusRefused {
                    session,
                    reason,
                    route,
                } => {
                    // A late answer about an earlier route (another harness or
                    // thread, or a past connection) says nothing about now:
                    // no disabled toggle and no error on the session.
                    if route.conn == self.conn_count && route.holds(self.model.session(session)) {
                        self.fail_in_session(session, focus_refused_banner(&reason));
                        let refusal = crate::model::FocusRefusal { reason, route };
                        self.focus_refused.insert(session, refusal);
                        true
                    } else {
                        false
                    }
                }
                Update::StopSettled(session, error) => {
                    if let Some(at) = self.stopping.iter().position(|id| *id == session) {
                        self.stopping.swap_remove(at);
                    }
                    if let Some(message) = error {
                        self.fail_in_session(session, message);
                    }
                    true
                }
                Update::SessionActionFailed { session, message } => {
                    // A reopen that failed never shows the session: do not
                    // jump to it if it is reopened some other way later.
                    // Its error goes on the page in view: the session's own
                    // page never opens.
                    if self.pending_select.is_some_and(|(id, _)| id == session) {
                        self.pending_select = None;
                        self.fail_on_page(message);
                    } else {
                        self.fail_in_session(session, message);
                    }
                    true
                }
                Update::SessionEndpointSettled { session, result } => {
                    if self.session_endpoint_pending == Some(session) {
                        self.session_endpoint_pending = None;
                        if let Err(reason) = result {
                            self.fail_in_session(
                                session,
                                format!("Could not change authentication: {reason}"),
                            );
                        }
                    }
                    true
                }
                Update::HandoffSettled { session, result } => {
                    // The answered row first: the guard is released only once
                    // the model holds the edit (a cancel included).
                    match result {
                        Ok(Some(row)) => {
                            self.model.apply_handoff_reply(*row);
                        }
                        Ok(None) => {}
                        Err(message) => self.fail_in_session(session, message),
                    }
                    if let Some(at) = self.handoffs_settling.iter().position(|s| *s == session) {
                        self.handoffs_settling.swap_remove(at);
                    }
                    true
                }
                Update::MessageSettled { session, result } => {
                    if let Some(at) = self.messages_in_flight.iter().position(|s| *s == session) {
                        self.messages_in_flight.swap_remove(at);
                    }
                    self.message_outcome = Some((session, result.is_ok()));
                    if let Err(message) = result {
                        self.fail_in_session(session, message);
                    }
                    true
                }
                Update::DaemonOutdated => {
                    self.daemon_outdated = true;
                    true
                }
                Update::ProjectAdded { source, result } => {
                    if self.adding_project.as_deref() == Some(source.as_str()) {
                        self.added_project = Some(AddedProject { source, result });
                    } else if let Err(message) = result {
                        // No dialog is waiting (it was closed): the page
                        // behind says it, as for any failed action.
                        self.fail_on_page(message);
                    }
                    true
                }
                Update::SelectSession(id) => {
                    self.pending_select = Some((id, true));
                    true
                }
                Update::Status { at, status } => self.record_status(at, *status),
            };
        }
        if std::mem::take(&mut self.harnesses_due) {
            self.refresh_harnesses(cx);
        }
        if !refetch.is_empty() {
            self.refetch_catalogs(refetch, cx);
        }
        if relist_catalog && self.plugins_page_open() {
            self.list_catalog(cx);
        }
        if relist_catalog && self.settings_page_open() {
            self.load_settings_section(cx);
        }
        for endpoint in test_after {
            self.test_endpoint(endpoint, cx);
        }
        // One re-flatten for the whole batch (a no-op if only content changed).
        self.model.flush();
        changed |= self.after_group_updates(cx);
        if !self.model.rows().is_empty()
            && let Some(ix) = self.initial_select.take()
        {
            let ix = ix.min(self.model.rows().len() - 1);
            self.model.select_ix(ix);
            self.reveal = true;
            changed = true;
        }
        if let Some((id, focus)) = self.pending_select
            && self.model.session(id).is_some_and(|s| !s.hidden)
        {
            self.pending_select = None;
            if focus {
                self.select_session(id);
            } else {
                self.reveal_session(id);
            }
            changed = true;
        }
        if overflowed {
            tracing::warn!("UI fell behind; events dropped, re-listing");
            if let Some(bridge) = cx.try_global::<Bridge>() {
                bridge.refresh();
            }
            // Dropped deliveries leave the open transcript inconsistent.
            if let Some(slot) = &mut self.session {
                slot.apply(crate::transcript::TranscriptUpdate::Closed);
            }
        }
        changed |= self.clear_stale_error();
        // A session that opens reads its panel itself. A new connection hid the
        // list, and not each one opens the session or lists again.
        if self.sync_session(cx) {
            changed = true;
        } else if panel_due || relist_catalog {
            self.read_panel(cx);
        }
        if overflowed && let Some(slot) = &self.session {
            self.send_command(Command::LoadSessionPlugins(slot.id()), cx);
        }
        changed |= self.sync_focus();
        self.removal_tried
            .retain(|id| self.model.worktree(*id).is_some());
        if !self.focus_refused.is_empty() {
            let expired: Vec<SessionId> = self
                .focus_refused
                .iter()
                .filter(|(id, refusal)| !refusal.route.holds(self.model.session(**id)))
                .map(|(id, _)| *id)
                .collect();
            for id in expired {
                changed |= self.expire_refusal(id);
            }
        }
        if let Some(perf) = cx.try_global::<Perf>() {
            perf.record_apply(started.elapsed(), count);
            perf.set_rows(self.model.rows().len());
        }
        if changed {
            cx.notify();
        }
    }

    /// Turns Focus Mode on or off for `session`, naming the route the request
    /// is about (see [`crate::model::FocusRoute`]).
    pub fn set_focus_mode(&mut self, session: SessionId, on: bool, cx: &mut Context<'_, Self>) {
        let Some(route) = self.focus_route(session) else {
            return;
        };
        self.act(Action::SetFocus { session, on, route }, cx);
    }

    /// The route of `session` now, for a Focus Mode request.
    #[must_use]
    pub fn focus_route(&self, session: SessionId) -> Option<crate::model::FocusRoute> {
        let row = self.model.session(session)?;
        Some(crate::model::FocusRoute::of(row, self.conn_count))
    }

    /// Forgets the refusal of Focus Mode for `session`, and its error on the
    /// session's page if that is still the one shown: it was about a route or
    /// connection that is gone. Any other action error stays. Returns whether
    /// anything shown changed.
    fn expire_refusal(&mut self, session: SessionId) -> bool {
        let Some(refusal) = self.focus_refused.remove(&session) else {
            return false;
        };
        let banner = focus_refused_banner(&refusal.reason);
        if self
            .action_error
            .as_ref()
            .is_some_and(|e| e.scope == ErrorScope::Session(session) && e.message == banner)
        {
            self.action_error = None;
        }
        true
    }

    /// Why the daemon refused Focus Mode for `session`, if it did.
    #[must_use]
    pub fn focus_refused(&self, session: SessionId) -> Option<&str> {
        self.focus_refused.get(&session).map(|r| r.reason.as_str())
    }

    /// Shows the open session's history in Focus Mode or not, as the
    /// daemon's row says: O(1), and one rebuild of the projection when it
    /// changed. Returns whether it did.
    pub fn sync_focus(&mut self) -> bool {
        let Some(slot) = self.session.as_mut() else {
            return false;
        };
        // A daemon without `session.focus` offers no toggle, so a stored flag
        // it still returns must not leave the history filtered. While no
        // daemon is connected, what it serves is unknown: keep the view.
        let ConnState::Connected(summary) = &self.conn else {
            return false;
        };
        let on = summary.focus && self.model.session(slot.id()).is_some_and(|row| row.focus);
        if slot.focus() == on {
            return false;
        }
        slot.set_focus(on);
        true
    }

    /// The open slot, if it is the one `serial` of `session` was issued for.
    fn slot_for(&mut self, session: SessionId, serial: u64) -> Option<&mut SessionSlot> {
        self.session
            .as_mut()
            .filter(|slot| slot.is_for(session, serial))
    }

    fn set_conn(&mut self, state: ConnState) -> bool {
        // Another daemon process is a fresh start for what we hold against it.
        if let ConnState::Connected(daemon) = &state {
            let process = (daemon.pid, daemon.started_at);
            if self.seen_daemon != Some(process) {
                self.seen_daemon = Some(process);
                self.daemon_outdated = false;
            }
        }
        // A new connection: from a disconnected state, or another connection
        // seen without one (a client replaced between two bridge ticks).
        let fresh = match (&state, &self.conn) {
            (ConnState::Connected(new), ConnState::Connected(old)) => {
                new.connection != old.connection
            }
            (ConnState::Connected(_), _) => true,
            _ => false,
        };
        // A new connection has none of our subscriptions: reopen the session.
        if fresh && let Some(slot) = &mut self.session {
            slot.connection_replaced();
            self.opened_at = None;
        }
        // The harness list comes with every new connection (a restarted
        // daemon may have other agents and models).
        if fresh {
            self.harnesses.awaiting_refresh = self.harnesses.select_source.is_some();
            self.harnesses_due = true;
            // A refusal was about the daemon of the last connection: a new
            // or restarted one may serve Focus Mode, so the toggle tries again.
            let refused: Vec<SessionId> = self.focus_refused.keys().copied().collect();
            for id in refused {
                self.expire_refusal(id);
            }
            self.conn_count += 1;
        }
        if fresh || !matches!(state, ConnState::Connected(_)) {
            self.panel.gap();
            self.panel.lose_press();
            self.left_panels
                .values_mut()
                .for_each(ext_panel::ExtPanel::lose_press);
        }
        self.conn = state;
        self.sync_mcp_section();
        fresh
    }

    /// Opens the selected session's transcript and drops the previous one;
    /// reopens it when its stream ended. Returns whether anything changed.
    /// Call after anything that can move the selection.
    /// Drops the open session, keeping the usage banners the user dismissed in
    /// it for when it is opened again.
    fn park_slot(&mut self) {
        if let Some(slot) = self.session.as_mut() {
            let windows = slot.take_usage_dismissed();
            if !windows.is_empty() {
                self.usage_dismissed.insert(slot.id(), windows);
            }
            let closed = slot.closed_end.map(|turn| (slot.id(), turn));
            self.closed_ends.extend(closed);
        }
        self.session = None;
    }

    /// Keeps the open session's press without an answer, or its notice, for
    /// when the session is opened again.
    fn leave_panel(&mut self) {
        let mut left = std::mem::take(&mut self.panel);
        left.clear();
        if let Some(slot) = &self.session
            && left.unsettled()
        {
            self.left_panels.insert(slot.id(), left);
        }
    }

    pub(crate) fn plan_dismissal(&self, session: SessionId) -> Option<PlanDismissal> {
        let row = self.model.session(session)?;
        let request = row.unanswered_plan?;
        let slot = self.session.as_ref()?;
        if !matches!(&self.conn, ConnState::Connected(daemon) if daemon.dismiss_plan)
            || row.kind() != crate::model::StateKind::Stopped
            || self.session_page() != Some(session)
            || slot.id() != session
            || *slot.phase() != Phase::Ready
            || slot.answering().is_some()
        {
            return None;
        }
        let offer = slot.approvals().iter().find(|offer| offer.id == request);
        if offer.is_some_and(|offer| offer.subject.plan().is_none()) {
            return None;
        }
        Some(PlanDismissal {
            session,
            request,
            listed: offer.is_some(),
        })
    }

    pub(crate) fn request_plan_dismissal(
        &mut self,
        plan: PlanDismissal,
        cx: &mut Context<'_, Self>,
    ) {
        if self.plan_dismissal(plan.session) == Some(plan) {
            self.overlay = Some(OverlayRequest::ConfirmDismissPlan(plan));
            cx.notify();
        }
    }

    pub fn sync_session(&mut self, cx: &mut Context<'_, Self>) -> bool {
        let want = match self.model.selection() {
            Some(NodeKey::Session(id)) if self.model.session(id).is_some() => Some(id),
            _ => None,
        };
        let have = self.session.as_ref().map(SessionSlot::id);
        let stale = self
            .session
            .as_ref()
            .is_some_and(|s| *s.phase() == Phase::Stale);
        let connected = matches!(self.conn, ConnState::Connected(_));
        let due = self.opened_at.is_none_or(|at| at.elapsed() >= REOPEN_AFTER);
        if want == have && !(stale && connected && due) {
            return false;
        }
        self.session_details = None;
        if want != have {
            self.leave_panel();
            let next = want.and_then(|id| self.left_panels.remove(&id));
            self.panel = next.unwrap_or_default();
        }
        self.park_slot();
        self.session = want.map(|id| {
            let mut slot = SessionSlot::new(id);
            slot.closed_end = self.closed_ends.get(&id).copied();
            if let Some(windows) = self.usage_dismissed.remove(&id) {
                slot.restore_usage_dismissed(windows);
            }
            slot
        });
        self.renaming = self.renaming.filter(|r| Some(*r) == want);
        self.opened_at = want.map(|_| Instant::now());
        self.open_timeout = None;
        self.read_panel(cx);
        // Say what is wanted now: the bridge closes the previous session and
        // opens this one once the choice has held still for a moment (so
        // arrowing through the sidebar opens only where it stops).
        let wanted = self.session.as_ref().map(Self::wanted);
        let sent = cx.try_global::<Bridge>().map(|b| b.want(wanted)).is_some();
        if sent && let Some(Wanted { serial, .. }) = wanted {
            self.open_timeout = Some(cx.spawn(async move |this, cx| {
                cx.background_executor().timer(OPEN_TIMEOUT).await;
                this.update(cx, |state, cx| {
                    if state.expire_open(serial) {
                        cx.notify();
                    }
                })
                .ok();
            }));
        }
        true
    }

    fn wanted(slot: &SessionSlot) -> Wanted {
        Wanted {
            session: slot.id(),
            serial: slot.serial(),
        }
    }

    /// Fails the slot issued as `serial` if it is still loading; returns
    /// whether it did.
    fn expire_open(&mut self, serial: u64) -> bool {
        self.session
            .as_mut()
            .filter(|slot| slot.serial() == serial)
            .is_some_and(SessionSlot::time_out)
    }

    /// Closes a tab: hides the session (stopping it if live) and moves the
    /// selection to a neighbouring tab when it was the active one.
    pub fn close_tab(&mut self, id: SessionId, cx: &mut Context<'_, Self>) {
        let Some(worktree) = self.model.session(id).and_then(|s| s.worktree) else {
            return;
        };
        // `active_tab` can be a delegate listed under its own worktree, which
        // is not a tab: closing "the tab" must not hide it.
        if !self.model.tabs(worktree).any(|t| t.id == id) {
            return;
        }
        let next = self.tab_neighbour(worktree, id);
        let was_active = self.model.active_tab() == Some(id);
        self.act(
            Action::SetHidden {
                session: id,
                hidden: true,
            },
            cx,
        );
        if was_active {
            self.model.select_key(next);
            self.reveal = true;
        }
        cx.notify();
    }

    /// Where the selection goes when `id`'s tab goes: the next tab, else the
    /// previous one, else the worktree.
    fn tab_neighbour(&self, worktree: WorktreeId, id: SessionId) -> NodeKey {
        let tabs: Vec<SessionId> = self.model.tabs(worktree).map(|s| s.id).collect();
        tabs.iter()
            .position(|t| *t == id)
            .and_then(|p| {
                tabs.get(p + 1)
                    .or_else(|| p.checked_sub(1).and_then(|q| tabs.get(q)))
            })
            .map_or(NodeKey::Worktree(worktree), |next| NodeKey::Session(*next))
    }

    /// Asks the person to accept that a handoff of `session` to `harness`
    /// stops its background work; only their yes sends it, with `force`.
    pub fn confirm_handoff(
        &mut self,
        session: SessionId,
        harness: fleet_core::model::HarnessRef,
        cx: &mut Context<'_, Self>,
    ) {
        let shown = self
            .model
            .session(session)
            .map(|row| row.background.clone())
            .unwrap_or_default();
        self.handoff_confirm = Some((session, harness, shown));
        self.overlay = Some(OverlayRequest::ConfirmHandoff);
        cx.notify();
    }

    /// Opens the confirmation that removes `id` (its "Remove…" in the
    /// session menu, the tab menu and the sidebar row menu).
    pub fn request_remove(&mut self, id: SessionId, cx: &mut Context<'_, Self>) {
        if self.model.session(id).is_some() {
            self.overlay = Some(OverlayRequest::ConfirmRemoveSession { session: id });
            cx.notify();
        }
    }

    /// Removes `id` once confirmed: stops its whole tree (so nothing keeps
    /// running under a hidden parent) and hides it.
    /// When the selection is on it or below it, it moves to the next or
    /// previous tab, a delegate's parent, or the nearest sibling row.
    pub fn remove_session(&mut self, id: SessionId, cx: &mut Context<'_, Self>) {
        if self.model.session(id).is_none() {
            return;
        }
        let next = self.after_removal(id);
        self.act(Action::RemoveSession { session: id }, cx);
        if let Some(key) = next {
            self.model.select_key(key);
            self.reveal = true;
        }
        cx.notify();
    }

    /// The row to select instead when `id` is removed, if the selection is on
    /// it or below it.
    fn after_removal(&self, id: SessionId) -> Option<NodeKey> {
        let rows = self.model.rows();
        // The copy the person chose: a pinned one has its own rows.
        let key = match self.model.selected_key() {
            Some(k) if k.in_pinned_section() => NodeKey::Session(id).pinned_copy(),
            _ => NodeKey::Session(id),
        };
        let at = rows.iter().position(|r| r.key == key)?;
        let depth = rows[at].depth;
        // `id`'s subtree is the run of deeper rows after it.
        let end = rows[at + 1..]
            .iter()
            .position(|r| r.depth <= depth)
            .map_or(rows.len(), |n| at + 1 + n);
        if !self
            .model
            .selected_ix()
            .is_some_and(|ix| (at..end).contains(&ix))
        {
            return None;
        }
        let row = self.model.session(id)?;
        let next = match (row.parent, row.worktree) {
            (Some(parent), _) => NodeKey::Session(parent),
            (None, Some(worktree)) => self.tab_neighbour(worktree, id),
            // The next sibling, else the previous one, else the row holding it.
            (None, None) => {
                match rows
                    .get(end)
                    .filter(|r| r.depth == depth)
                    .or_else(|| rows[..at].iter().rfind(|r| r.depth <= depth))?
                    .key
                {
                    // A pinned "Other Sessions" row stands for its place.
                    NodeKey::PinnedOthers(PinPlace::Project(p)) => NodeKey::Project(p),
                    NodeKey::PinnedOthers(PinPlace::Worktree(w)) => NodeKey::Worktree(w),
                    NodeKey::PinnedOthers(PinPlace::Directory(d)) => NodeKey::Directory(d),
                    key => key.unpinned(),
                }
            }
        };
        if !key.in_pinned_section() {
            return Some(next);
        }
        // Removed from the pinned section: stay there, on a row the removal
        // leaves in place (the copy of a pinned node other than `id`): the
        // next row's copy when it is one, else the nearest one after, then
        // before. With none left, the tree row.
        let survives = |r: &&crate::model::Row| {
            matches!(r.key, NodeKey::Pinned(_))
                && self.model.is_pinned(r.key)
                && r.key.unpinned() != NodeKey::Session(id)
        };
        let copy = next.pinned_copy();
        let after = rows[end..]
            .iter()
            .take_while(|r| r.key != NodeKey::PinDivider);
        rows[end..]
            .iter()
            .filter(|r| r.key == copy)
            .chain(after)
            .chain(rows[..at].iter().rev())
            .find(survives)
            .map_or(Some(next), |r| Some(r.key))
    }

    /// Every delegate below `id` at any depth, queued ones included (what a
    /// removal stops with it).
    #[must_use]
    pub fn delegate_count(&self, id: SessionId) -> usize {
        let mut total = 0;
        let mut level = vec![id];
        // Bounded like the model's nesting, in case of a delegation cycle.
        for _ in 0..16 {
            total += level
                .iter()
                .map(|s| self.model.direct_delegate_count(*s))
                .sum::<usize>();
            level = level
                .iter()
                .flat_map(|s| self.model.children(*s).map(|c| c.id))
                .collect();
            if level.is_empty() {
                break;
            }
        }
        total
    }

    /// Whether a sidebar row has a context menu: a row that can move now, or
    /// any session or worktree, in either section (Pin or Unpin; a session
    /// can also be removed, a worktree grouped).
    #[must_use]
    pub fn row_menu_available(&self, key: NodeKey) -> bool {
        matches!(key.unpinned(), NodeKey::Session(_) | NodeKey::Worktree(_))
            || (self.can_reorder() && self.model.can_reorder(key))
    }

    /// Moves a tab one place left (`-1`) or right (`1`).
    pub fn move_tab(&mut self, id: SessionId, delta: isize, cx: &mut Context<'_, Self>) {
        let Some(worktree) = self.model.session(id).and_then(|s| s.worktree) else {
            return;
        };
        let mut order: Vec<SessionId> = self.model.tabs(worktree).map(|s| s.id).collect();
        let Some(at) = order.iter().position(|t| *t == id) else {
            return;
        };
        let Some(to) = at.checked_add_signed(delta).filter(|to| *to < order.len()) else {
            return;
        };
        order.swap(at, to);
        self.act(
            Action::ReorderTabs {
                worktree,
                sessions: order,
            },
            cx,
        );
    }

    /// Opens the selected session again (after a failed open).
    pub fn retry_session(&mut self, cx: &mut Context<'_, Self>) {
        // A fresh slot has a new serial, so the bridge reopens it (and
        // replies for the failed one are dropped).
        self.leave_panel();
        self.park_slot();
        self.opened_at = None;
        self.sync_session(cx);
        cx.notify();
    }

    /// Queues a mutation for the daemon. With no bridge (the headless
    /// harness) it is dropped.
    pub fn act(&mut self, action: Action, cx: &mut Context<'_, Self>) {
        if let Action::CreateSession(new) = &action
            && self.session_disabled_reason(new.worktree).is_some()
        {
            return;
        }
        self.action_error = None;
        match &action {
            Action::Stop { session, .. } => {
                self.stopping.push(*session);
                cx.notify();
            }
            Action::QueueHandoff { session, .. } => {
                self.handoffs_settling.push(*session);
                // The chips show the wait at once.
                cx.notify();
            }
            Action::SendTurn { session, .. } | Action::Steer { session, .. } => {
                self.messages_in_flight.push(*session);
                cx.notify();
            }
            Action::RemoveWorktree {
                worktree,
                force: false,
            } => {
                self.removal_tried.insert(*worktree);
            }
            _ => {}
        }
        #[cfg(any(test, feature = "headless"))]
        self.sent.push(action.clone());
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.act(action);
        }
    }

    /// Whether a removal of `worktree` without force was sent before.
    pub(crate) fn removal_tried(&self, worktree: WorktreeId) -> bool {
        self.removal_tried.contains(&worktree)
    }

    /// Takes the daemon's answer to the message sent to `session`, if one
    /// arrived: `true` when it was accepted, `false` when it was refused (the
    /// reason is in [`AppState::action_error`]). An answer about another
    /// session is left for its own composer.
    pub fn take_message_outcome(&mut self, session: SessionId) -> Option<bool> {
        match self.message_outcome {
            Some((id, accepted)) if id == session => {
                self.message_outcome = None;
                Some(accepted)
            }
            _ => None,
        }
    }

    /// Asks for the page of history older than the loaded window.
    pub fn load_older(&mut self, cx: &mut Context<'_, Self>) {
        // Without a bridge (the headless harness) nothing could answer.
        if cx.try_global::<Bridge>().is_none() {
            return;
        }
        let Some(slot) = &mut self.session else {
            return;
        };
        if let Some(before) = slot.begin_older() {
            let (session, serial) = (slot.id(), slot.serial());
            if let Some(bridge) = cx.try_global::<Bridge>() {
                bridge.send(Command::LoadOlder {
                    session,
                    serial,
                    before,
                });
            }
        }
    }

    /// The user pressed "Scan for existing worktrees" on a project's page:
    /// asks the daemon to list the worktrees of the project's own repository.
    /// The only way a scan starts (there is no scan on adding a project, on
    /// selecting one, or on connecting).
    pub fn scan_project(&mut self, project: ProjectId, cx: &mut Context<'_, Self>) {
        let Some(scan) = self.scan.begin(project) else {
            return;
        };
        self.action_error = None;
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.send(Command::DiscoverWorktrees { project, scan });
        }
        cx.notify();
    }

    /// Picks or unpicks a scan result.
    pub fn toggle_scan_result(&mut self, path: &Path, cx: &mut Context<'_, Self>) {
        self.scan.toggle(path);
        cx.notify();
    }

    /// Attaches these scan results (the picked ones, or all of them) to
    /// `project` in one request.
    pub fn attach_scanned(
        &mut self,
        project: ProjectId,
        paths: Vec<PathBuf>,
        cx: &mut Context<'_, Self>,
    ) {
        if paths.is_empty() {
            return;
        }
        self.act(Action::AttachWorktrees { project, paths }, cx);
        cx.notify();
    }

    /// Refreshes a shown worktree on open or focus.
    pub fn sync_refresh(&mut self, visible: bool, focused: bool, cx: &mut Context<'_, Self>) {
        let page = match self.model.selection() {
            Some(NodeKey::Worktree(id)) => self.model.worktree(id).map(|node| &node.worktree),
            _ => None,
        }
        .filter(|_| {
            !self.settings_page_open()
                && !self.plugins_page_open()
                && !self.interrupted_page_open()
                && !self.scheduled_page_open()
        });
        if let Some(id) = self
            .refresh
            .on_view(page, focused, visible, &self.conn, Instant::now())
            && let Some(bridge) = cx.try_global::<Bridge>()
        {
            // Not `act`: opening a page is not a new action and must not clear
            // the error a previous one left on screen.
            bridge.act(Action::RefreshWorktree(id));
        }
    }

    /// Drops the scan results when their project's page is no longer the one
    /// showing or its mirror is no longer ready. A scan is a moment-in-time
    /// view, so coming back starts at the offer to scan. Cheap on every change.
    pub fn sync_scan(&mut self) {
        let showing = match self.model.selection() {
            Some(NodeKey::Project(project))
                if self
                    .model
                    .project(project)
                    .is_some_and(fleet_core::model::Project::is_ready) =>
            {
                Some(project)
            }
            _ => None,
        };
        if self.scan.project().is_some() && self.scan.project() != showing {
            self.scan.leave();
        }
    }

    /// Starts editing the plugins of `target`: asks for the catalog and the
    /// selection (what is already known stays on screen until they arrive).
    pub fn begin_plugins(&mut self, target: PluginTarget, cx: &mut Context<'_, Self>) {
        self.plugins.begin(target);
        self.action_error = None;
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.send(Command::ListPlugins);
            bridge.send(match target {
                PluginTarget::Session(id) => Command::LoadSessionPlugins(id),
                PluginTarget::Project(id) => Command::LoadProjectPlugins(id),
            });
            if self.mcp_features().toggles() {
                bridge.send(Command::ListMcpServers);
            }
        }
    }

    /// Flips a plugin in the selection being edited: applied to the screen at
    /// once, sent to the daemon as a one-entry patch.
    pub fn toggle_plugin(&mut self, plugin: &str, cx: &mut Context<'_, Self>) {
        if let Some(patch) = self.plugins.plugin_patch(plugin) {
            self.send_plugin_patch(patch, cx);
        }
    }

    /// Flips one skill (or command, or agent) of a plugin.
    pub fn toggle_skill(&mut self, plugin: &str, skill: &str, cx: &mut Context<'_, Self>) {
        if let Some(patch) = self.plugins.skill_patch(plugin, skill) {
            self.send_plugin_patch(patch, cx);
        }
    }

    fn send_plugin_patch(
        &mut self,
        patch: fleet_core::plugins::PluginPatch,
        cx: &mut Context<'_, Self>,
    ) {
        let Some(target) = self.plugins.target() else {
            return;
        };
        self.plugins.apply_local(&patch);
        self.act(
            match target {
                PluginTarget::Session(session) => Action::UpdateSessionPlugins { session, patch },
                PluginTarget::Project(project) => Action::UpdateProjectPlugins { project, patch },
            },
            cx,
        );
        cx.notify();
    }

    /// Asks the daemon for its harnesses and their models (cheap: it answers
    /// from caches). Called when the connection comes up and whenever a
    /// picker opens, so a model list the daemon refreshed meanwhile shows.
    pub fn refresh_harnesses(&mut self, cx: &mut Context<'_, Self>) {
        self.send_command(Command::list_harnesses(), cx);
    }

    /// Opens the import flow: looks for Canopy data (an import still running
    /// is shown as it is instead).
    pub fn begin_import(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(generation) = self.import.open() {
            self.send_detect(generation, cx);
        }
        cx.notify();
    }

    /// Looks again, also in `extra_roots` (a directory the user named).
    pub fn import_detect(&mut self, extra_roots: Vec<PathBuf>, cx: &mut Context<'_, Self>) {
        let generation = self.import.begin_detect(extra_roots);
        self.send_detect(generation, cx);
        cx.notify();
    }

    fn send_detect(&self, generation: u64, cx: &Context<'_, Self>) {
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.send(Command::DetectImports {
                generation,
                extra_roots: self.import.extra_roots().to_vec(),
            });
        }
    }

    /// Reads an install into a plan.
    pub fn import_scan(
        &mut self,
        install: fleet_core::import::ImportInstall,
        cx: &mut Context<'_, Self>,
    ) {
        let generation = self.import.begin_scan(install.clone());
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.send(Command::ScanImport {
                generation,
                install,
            });
        }
        cx.notify();
    }

    /// Imports the ticked items.
    pub fn import_apply(&mut self, cx: &mut Context<'_, Self>) {
        let request = self.import.begin_apply();
        self.send_apply(request, cx);
    }

    /// Imports again what failed.
    pub fn import_retry_failed(&mut self, cx: &mut Context<'_, Self>) {
        let request = self.import.retry_failed();
        self.send_apply(request, cx);
    }

    fn send_apply(
        &mut self,
        request: Option<crate::model::ImportApply>,
        cx: &mut Context<'_, Self>,
    ) {
        if let Some(request) = request
            && let Some(bridge) = cx.try_global::<Bridge>()
        {
            bridge.send(Command::ApplyImport {
                generation: self.import.generation(),
                request: Box::new(request),
            });
        }
        cx.notify();
    }

    /// Runs what Retry means on the error screen.
    pub fn import_retry(&mut self, cx: &mut Context<'_, Self>) {
        let ImportPhase::Failed(error) = self.import.phase().clone() else {
            return;
        };
        match error.retry {
            ImportRetry::Detect => self.import_detect(self.import.extra_roots().to_vec(), cx),
            ImportRetry::Scan => {
                if let Some(install) = self.import.install().cloned() {
                    self.import_scan(install, cx);
                }
            }
        }
    }

    /// The session whose page the detail pane shows: the selected session,
    /// unless the plugin manager or Settings covers it (the rule
    /// `views::Detail` draws by), and only while the model still has it.
    #[must_use]
    pub fn session_page(&self) -> Option<SessionId> {
        match self.model.selection() {
            Some(NodeKey::Session(id))
                if !self.plugins_page_open()
                    && !self.settings_page_open()
                    && !self.interrupted_page_open()
                    && !self.scheduled_page_open()
                    && self.model.session(id).is_some() =>
            {
                Some(id)
            }
            _ => None,
        }
    }

    /// Whether the plugin manager is showing in the detail pane.
    #[must_use]
    pub fn plugins_page_open(&self) -> bool {
        self.plugins_page == Some(self.model.selection_epoch())
    }

    /// Shows the plugin manager in the detail pane and lists the catalog and
    /// its usage afresh; while it shows, a `catalog_changed` event lists them
    /// again ([`Self::refetch_catalogs`]). `from` is the plugins panel the
    /// user came from, if any: what they add can then be switched on there in
    /// one click.
    pub fn open_plugins_page(&mut self, from: Option<PluginTarget>, cx: &mut Context<'_, Self>) {
        self.plugins_page = Some(self.model.selection_epoch());
        self.settings_page = None;
        self.interrupted_page = None;
        self.scheduled_page = None;
        self.manager.set_origin(from);
        self.action_error = None;
        self.list_catalog(cx);
        cx.notify();
    }

    /// Lists the catalog and where its plugins are used.
    pub fn list_catalog(&mut self, cx: &mut Context<'_, Self>) {
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.send(Command::ListPlugins);
            bridge.send(Command::ListPluginUsage);
        }
        if self.plugins_page_open() {
            self.load_approvals(None, cx);
        }
    }

    pub(crate) fn read_approvals(
        &mut self,
        after: Option<ApprovalCursor>,
        cx: &mut Context<'_, Self>,
    ) {
        self.manager.approval_note = None;
        self.load_approvals(after, cx);
        cx.notify();
    }

    fn load_approvals(&mut self, after: Option<ApprovalCursor>, cx: &mut Context<'_, Self>) {
        self.manager.approval_read += 1;
        let read = self.manager.approval_read;
        self.manager.approval_floor = read;
        self.manager.after.clone_from(&after);
        self.manager.refresh_note = Some("Loading approvals…");
        self.manager.approvals = None;
        self.clear_approval_confirmation();
        self.send_command(Command::ListApprovals(read, after), cx);
    }

    fn clear_approval_confirmation(&mut self) {
        if self.manager.disable.take().is_some()
            && matches!(self.overlay, Some(OverlayRequest::RemovePlugin))
        {
            self.overlay = None;
        }
    }

    pub(crate) fn request_approval(
        &mut self,
        key: ApprovalKey,
        action: ApprovalAction,
        cx: &mut Context<'_, Self>,
    ) {
        if action == ApprovalAction::Disable && matches!(key.scope, ApprovalScope::Project(_)) {
            let Some(row) = self.manager.approval(&key) else {
                return;
            };
            self.manager.disable = Some(row.clone());
            self.manager.approval_note = None;
            self.overlay = Some(OverlayRequest::RemovePlugin);
            cx.notify();
        } else {
            self.edit_approval(key, action, cx);
        }
    }

    pub(crate) fn edit_approval(
        &mut self,
        key: ApprovalKey,
        action: ApprovalAction,
        cx: &mut Context<'_, Self>,
    ) {
        if action == ApprovalAction::Disable
            && matches!(key.scope, ApprovalScope::Project(_))
            && self.manager.confirmation(&key).is_none()
        {
            return;
        }
        if !self.manager.is_busy() {
            let staged = self.manager.disable.as_ref().filter(|row| row.key == key);
            let row = staged.or_else(|| self.manager.approval(&key));
            let subject = row.map_or_else(|| format!("Approval for {}", key.id), approval_subject);
            let project_removal =
                action == ApprovalAction::Disable && matches!(key.scope, ApprovalScope::Project(_));
            self.manager.editing = Some((subject, project_removal));
            self.manager.approval_note = None;
            self.send_command(Command::EditApproval(key, action), cx);
            cx.notify();
        }
    }

    /// Applies what a catalog operation made here did to the catalog and its
    /// usage, from the daemon's answer: an added, replaced or updated entry
    /// as stored, a removed one gone (with its usage: the daemon scrubbed it
    /// from every selection).
    fn apply_plugin_done(&mut self, done: &PluginDone) {
        match done {
            PluginDone::Added(entry) => self.plugins.upsert_entry(entry.clone()),
            PluginDone::MarketplaceAdded(entries) => {
                for entry in entries {
                    self.plugins.upsert_entry(entry.clone());
                }
            }
            PluginDone::Updated(update) => self.plugins.upsert_entry(update.plugin.clone()),
            PluginDone::Removed(name) => {
                self.plugins.remove_entry(name);
                self.manager.remove_usage(name);
            }
            PluginDone::Previewed(_) | PluginDone::Enabled(_) => {}
        }
    }

    /// Which of the pages that show a catalog are open now.
    #[must_use]
    pub fn catalogs_showing(&self) -> CatalogsShowing {
        let section = self.settings_page_open().then_some(self.settings.section);
        CatalogsShowing {
            manager: self.plugins_page_open() || section == Some(SettingsSection::Plugins),
            panel: self.plugins.showing(),
            endpoints: section == Some(SettingsSection::Endpoints)
                || (section.is_none()
                    && !self.plugins_page_open()
                    && !self.interrupted_page_open()
                    && !self.scheduled_page_open()
                    && self
                        .session_details
                        .is_some_and(|id| self.model.selection() == Some(NodeKey::Session(id)))),
            setting_sources: section == Some(SettingsSection::Harnesses),
            limits: section == Some(SettingsSection::Limits),
            canopy: section == Some(SettingsSection::Canopy),
            mcp_servers: self.mcp_page_open() || self.mcp_panel_open(),
        }
    }

    /// Reads again what a batch of catalog changes made stale on the open
    /// pages: one request per list, however many events the batch held, and
    /// none at all for a page that is closed. The answers notify when they
    /// arrive; the events themselves never do.
    pub fn refetch_catalogs(&mut self, refetch: CatalogRefetch, cx: &mut Context<'_, Self>) {
        let CatalogRefetch {
            plugins,
            usage,
            project_plugins,
            endpoints,
            setting_sources,
            limits,
            harnesses,
            mcp_servers,
            on_restart,
            canopy,
            usage_resume,
            scheduled,
        } = refetch;
        let commands = [
            plugins.then_some(Command::ListPlugins),
            usage.then_some(Command::ListPluginUsage),
            project_plugins.map(Command::LoadProjectPlugins),
            endpoints.then_some(Command::ListEndpoints),
            setting_sources.then_some(Command::LoadSettingSources),
            limits.then_some(Command::LoadLimits),
            harnesses.then(Command::list_harnesses),
            mcp_servers.then_some(Command::ListMcpServers),
            on_restart.then_some(Command::LoadOnRestart),
            usage_resume.then_some(Command::LoadUsageResume),
            scheduled.then_some(Command::LoadScheduled),
        ];
        if scheduled {
            self.scheduled.begin_load();
        }
        for command in commands.into_iter().flatten() {
            self.send_command(command, cx);
        }
        if usage && self.plugins_page_open() {
            self.manager.approval_read += 1;
            self.send_command(Command::ListApprovals(self.manager.approval_read, None), cx);
        }
        // Numbered by the page, so not in the list above.
        if canopy {
            self.read_canopy(cx);
        }
    }

    /// Starts a plugin-manager operation. `None` when another is still running (the
    /// page disables its buttons then, so this is a guard). The daemon's
    /// answer settles the operation in [`ManagerModel`]; the returned number
    /// names it.
    pub fn run_plugin(
        &mut self,
        request: PluginRequest,
        cx: &mut Context<'_, Self>,
    ) -> Option<u64> {
        let id = self
            .manager
            .begin(request.clone(), self.plugins.catalog())?;
        self.action_error = None;
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.send(Command::Plugin { id, request });
        }
        cx.notify();
        Some(id)
    }

    /// Opens or closes a catalog plugin's details on the manager page.
    pub fn toggle_plugin_details(&mut self, plugin: &str, cx: &mut Context<'_, Self>) {
        self.manager.toggle_expanded(plugin);
        cx.notify();
    }

    /// Asks to remove a catalog plugin: stages it and opens the confirmation.
    pub fn request_remove_plugin(&mut self, plugin: CompactString, cx: &mut Context<'_, Self>) {
        self.manager.stage_removal(plugin);
        self.overlay = Some(OverlayRequest::RemovePlugin);
        cx.notify();
    }

    /// Switches the plugins just added on where the user came from (a
    /// project's defaults for new sessions, or a session), as the notice
    /// offered.
    pub fn enable_added_plugins(&mut self, cx: &mut Context<'_, Self>) {
        let Some(offer) = self.manager.enable_offer() else {
            return;
        };
        self.run_plugin(PluginRequest::Enable(offer), cx);
    }

    /// Why the daemon we are connected to is not the one this app came with,
    /// if it is not (`None`: nothing to say, or nothing known). Demo mode has
    /// no daemon.
    #[must_use]
    pub fn stale_daemon(&self) -> Option<StaleDaemon> {
        let ConnState::Connected(daemon) = &self.conn else {
            return None;
        };
        if self.demo {
            return None;
        }
        StaleDaemon::of(daemon.build, self.daemon_outdated, daemon.started_at)
    }

    /// Sessions in the middle of a turn (running, or blocked on an approval):
    /// what a daemon restart would cut off.
    #[must_use]
    pub fn turns_in_flight(&self) -> u32 {
        self.model.totals().turns_in_flight()
    }

    /// The user pressed **Restart daemon**: restarts at once, or, when turns
    /// are in flight, asks first (they are cut off).
    pub fn request_restart_daemon(&mut self, cx: &mut Context<'_, Self>) {
        if self.turns_in_flight() > 0 {
            self.overlay = Some(OverlayRequest::RestartDaemon);
            cx.notify();
        } else {
            self.restart_daemon(cx);
        }
    }

    /// Shuts the daemon down gracefully and starts the one next to the app.
    pub fn restart_daemon(&mut self, cx: &mut Context<'_, Self>) {
        self.action_error = None;
        #[cfg(feature = "headless")]
        {
            self.restarts += 1;
        }
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.send(Command::RestartDaemon);
        }
    }

    /// Opens the new-session picker for the selected worktree (or the one of
    /// the selected session), as `cmd-t` and the worktree page's button do.
    /// Quiet when the selection is not one.
    pub fn request_new_session(&mut self, cx: &mut Context<'_, Self>) {
        let Some(worktree) = self.model.selected_worktree() else {
            tracing::info!("new session: select a worktree or one of its sessions first");
            return;
        };
        self.request_session_in(worktree, cx);
    }

    /// Opens the picker only while the target worktree is ready.
    pub fn request_session_in(&mut self, worktree: WorktreeId, cx: &mut Context<'_, Self>) {
        if self.session_disabled_reason(worktree).is_none() {
            self.overlay = Some(OverlayRequest::NewSession(worktree));
            cx.notify();
        }
    }

    /// The shared session gate, including a worktree removed while a picker was open.
    #[must_use]
    pub fn session_disabled_reason(&self, worktree: WorktreeId) -> Option<&str> {
        self.model.worktree(worktree).map_or(
            Some("This worktree is no longer available"),
            crate::model::WorktreeNode::session_disabled_reason,
        )
    }

    /// Drops a page failure when the state it described changed. O(1) even
    /// for unrelated events; never scans the fleet or schedules a timer.
    fn clear_stale_error(&mut self) -> bool {
        if self.action_error.as_ref().is_some_and(|error| {
            let removed = match error.scope {
                ErrorScope::Project(id) => self.model.project(id).is_none(),
                ErrorScope::Worktree(id) => self.model.worktree(id).is_none(),
                _ => false,
            };
            removed
                || error
                    .condition
                    .as_ref()
                    .is_some_and(|condition| !condition.holds(&self.model))
        }) {
            self.action_error = None;
            return true;
        }
        false
    }

    /// Asks for a worktree's closed tabs (for the "+" picker).
    pub fn list_closed_tabs(&mut self, worktree: WorktreeId, cx: &mut Context<'_, Self>) {
        if let Some(bridge) = cx.try_global::<Bridge>() {
            bridge.send(Command::ListClosedTabs(worktree));
        }
    }

    /// Selects this row once the first listing arrives (`--select`).
    pub const fn select_initially(&mut self, ix: usize) {
        self.initial_select = Some(ix);
    }

    /// Opens session `id` from a link to it (the origin glyph and the
    /// worktree page), leaving the keyboard where it is: a closed or not
    /// loaded one is reopened first and selected once the daemon shows it,
    /// since it has no row to select yet. The caller notifies.
    pub fn go_to_session(&mut self, id: SessionId, cx: &mut Context<'_, Self>) {
        if self.model.session(id).is_some_and(|s| !s.hidden) {
            self.reveal_session(id);
        } else {
            self.act(
                Action::SetHidden {
                    session: id,
                    hidden: false,
                },
                cx,
            );
            self.pending_select = Some((id, false));
        }
    }

    /// Selects a session and reveals it in the sidebar, without moving the
    /// keyboard.
    fn reveal_session(&mut self, id: SessionId) {
        self.model.select_key(NodeKey::Session(id));
        self.reveal = true;
    }

    /// Selects a session (revealing it in the sidebar) and asks for its
    /// composer to take the keyboard. The user's choices of a session that
    /// are not sidebar rows (a tab, an Idle Agents or Subagents row) and a
    /// session created for them come here. A rename started on it keeps the
    /// keyboard (see the workspace's focus routing).
    pub fn select_session(&mut self, id: SessionId) {
        self.model.select_key(NodeKey::Session(id));
        self.reveal = true;
        self.focus_composer = Some(id);
    }

    /// Asks for the selected session's composer to take the keyboard, if the
    /// selection is a session (a click, Enter or a tab on a row). The caller
    /// notifies. Any other selection drops the request.
    pub fn focus_selected_composer(&mut self) {
        self.focus_composer = match self.model.selection() {
            Some(NodeKey::Session(id)) => Some(id),
            _ => None,
        };
    }

    /// Takes a `daemon_status` poll; returns whether anything shown changed
    /// (most polls change nothing: the readout is compared, not the poll).
    fn record_status(&mut self, at: Instant, status: DaemonStatus) -> bool {
        let published = status.counters.events_published;
        if let Some((prev_at, prev)) = self.last_status {
            let dt = at.saturating_duration_since(prev_at).as_secs_f64();
            if dt > 0.05 && published >= prev {
                #[expect(clippy::cast_precision_loss, reason = "rate for display")]
                let rate = (published - prev) as f64 / dt;
                self.events_per_sec = Some(rate);
            }
        }
        self.last_status = Some((at, published));
        let readout = DaemonReadout::of(status, self.events_per_sec, self.daemon.as_ref());
        if self.daemon.as_ref() == Some(&readout) {
            return false;
        }
        self.daemon = Some(readout);
        true
    }
}

/// The request that moves `moving` next to `anchor`. Callers pass an anchor
/// from [`Model::drop_target`] or [`Model::reorder_neighbours`]; the daemon
/// refuses a pair that is not siblings.
fn move_action(model: &Model, moving: NodeKey, anchor: NodeKey, place: Place) -> Option<Action> {
    if moving == anchor || !model.can_reorder(moving) || !model.can_reorder(anchor) {
        return None;
    }
    // In a project with groups the daemon orders top-level blocks and group
    // members itself: a worktree moves by `set_worktree_group` with a position.
    let grouped_project = match moving {
        NodeKey::Group(_) => true,
        NodeKey::Worktree(w) => model
            .worktree(w)
            .is_some_and(|n| model.project_has_groups(n.worktree.project_id)),
        _ => false,
    };
    if grouped_project {
        return groups::group_move_action(model, moving, anchor, place);
    }
    match (moving, anchor) {
        (NodeKey::Project(project), NodeKey::Project(anchor)) => Some(Action::MoveProject {
            project,
            anchor,
            place,
        }),
        (NodeKey::Worktree(worktree), NodeKey::Worktree(anchor)) => Some(Action::MoveWorktree {
            worktree,
            anchor,
            place,
        }),
        (NodeKey::Session(session), NodeKey::Session(anchor)) => Some(Action::MoveSession {
            session,
            anchor,
            place,
        }),
        _ => None,
    }
}

/// Whether `body`, about to be applied to `model`, changes what the plugin
/// manager's "used by" counts: a project going away takes its defaults, a
/// worktree its sessions, and a session starting or ending moves it between
/// the live and the stored ones. Plugin selections have their own events.
fn changes_usage(model: &Model, body: &EventBody) -> bool {
    match body {
        EventBody::ProjectRemoved { .. } | EventBody::WorktreeRemoved { .. } => true,
        EventBody::SessionUpserted(session) => {
            let was_live = model
                .session(session.id)
                .is_some_and(|row| row.state.is_live());
            was_live != session.state.is_live()
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_protocol::RateLimit;

    /// However often the queue overflows, a page that failed to open waits for
    /// the person. A loaded page opens again.
    #[gpui::test]
    fn an_overflow_never_opens_a_failed_page(cx: &mut gpui::TestAppContext) {
        use crate::transcript::{TranscriptUpdate as Told, sample};
        use gpui::AppContext as _;

        let (mailbox, defaults) = (Mailbox::new(1), ExpandDefaults::default());
        let state = cx.new(|cx| AppState::new(cx, Arc::clone(&mailbox), defaults, true));
        let id = state.update(cx, |s, cx| {
            s.model = Model::from_snapshot(crate::bridge::DemoWorld::new(80).snapshot(), defaults);
            s.conn = ConnState::Connected(crate::bridge::demo_daemon_summary());
            let mut rows = s.model.rows().iter();
            let row = rows.find(|row| matches!(row.key, NodeKey::Session(_)));
            let key = row.unwrap().key;
            s.model.select_key(key);
            s.sync_session(cx);
            s.session.as_ref().unwrap().id()
        });
        let tell = |cx: &mut gpui::TestAppContext, told| {
            state.update(cx, |s, _| s.session.as_mut().unwrap().apply(told));
        };
        // Two events for a queue of one, and no wait since the last open.
        let overflow = |cx: &mut gpui::TestAppContext| {
            state.update(cx, |s, _| s.opened_at = None);
            let id = ProjectId::new();
            let event = || Update::Event(EventBody::ProjectRemoved { id });
            mailbox.push_batch(&mut vec![event(), event()]);
            cx.executor().advance_clock(DRAIN_INTERVAL);
            cx.run_until_parked();
            let slot = state.read_with(cx, |s, _| s.session.as_ref().unwrap().serial());
            (
                slot,
                state.read_with(cx, |s, _| s.session.as_ref().unwrap().phase().clone()),
            )
        };
        let serial = state.read_with(cx, |s, _| s.session.as_ref().unwrap().serial());
        tell(cx, Told::Failed("refused".into()));
        for _ in 0..10 {
            assert_eq!(overflow(cx), (serial, Phase::Failed("refused".into())));
        }
        let idle = fleet_core::model::SessionState::Idle;
        let loaded = sample::model_in(id, idle, sample::showcase(), None);
        tell(cx, Told::Opened(Box::new(loaded)));
        let (again, phase) = overflow(cx);
        assert_ne!(again, serial);
        assert_eq!(phase, Phase::Loading);
        assert_eq!(mailbox.dropped(), 22, "each one was an overflow");
    }

    #[test]
    fn page_error_preconditions_change_only_with_relevant_events() {
        let world = crate::bridge::DemoWorld::new(80);
        let mut snapshot = world.snapshot();
        let mut worktree = snapshot.worktrees[0].worktree.clone();
        worktree.state = WorktreeState::Creating {
            op: fleet_core::OperationId::new(),
        };
        snapshot.worktrees[0].worktree = worktree.clone();
        let mut model = Model::from_snapshot(snapshot, ExpandDefaults::default());
        let condition = PageCondition::worktree_lifecycle(&model, worktree.id).unwrap();
        assert!(condition.holds(&model));
        // Replays and identity edits do not resolve the readiness failure.
        model.apply(EventBody::WorktreeUpserted(worktree.clone()));
        worktree.label = fleet_core::WorktreeLabel::parse("A label").unwrap();
        worktree.rank = Some(4);
        model.apply(EventBody::WorktreeUpserted(worktree.clone()));
        assert!(condition.holds(&model));
        model.apply(EventBody::WorktreeStatus {
            id: worktree.id,
            project: worktree.project_id,
            status: fleet_core::model::WorktreeStatus::default(),
        });
        assert!(
            condition.holds(&model),
            "git status does not resolve readiness"
        );
        worktree.state = WorktreeState::Ready;
        model.apply(EventBody::WorktreeUpserted(worktree));
        assert!(
            !condition.holds(&model),
            "Ready resolves the not-ready banner"
        );
    }

    #[test]
    fn removal_conflict_resolves_when_dirty_or_live_preconditions_change() {
        let mut snapshot = crate::bridge::DemoWorld::new(80).snapshot();
        let entry = &mut snapshot.worktrees[0];
        let id = entry.worktree.id;
        let project = entry.worktree.project_id;
        let status = fleet_core::model::WorktreeStatus {
            staged: 1,
            ..Default::default()
        };
        entry.status = Some(status.clone());
        let mut model = Model::from_snapshot(snapshot, ExpandDefaults::default());
        let condition = PageCondition::worktree(&model, id).unwrap();
        let mut status = status;
        status.observed_at = Some(fleet_core::Timestamp(20));
        model.apply(EventBody::WorktreeStatus {
            id,
            project,
            status: status.clone(),
        });
        assert!(condition.holds(&model), "a new timestamp is not recovery");
        status.staged = 0;
        model.apply(EventBody::WorktreeStatus {
            id,
            project,
            status,
        });
        assert!(
            !condition.holds(&model),
            "clean checkout resolves removal refusal"
        );
    }

    #[test]
    fn removal_conflicts_follow_session_liveness_and_project_worktree_count() {
        let mut snapshot = crate::bridge::DemoWorld::new(80).snapshot();
        let mut session = snapshot
            .sessions
            .iter()
            .find(|s| s.state.is_live() && s.worktree.is_some())
            .unwrap()
            .clone();
        snapshot.sessions.retain(|row| row.id == session.id);
        let worktree = session.worktree.unwrap();
        let project = snapshot
            .worktrees
            .iter()
            .find(|w| w.worktree.id == worktree)
            .unwrap()
            .worktree
            .project_id;
        let mut model = Model::from_snapshot(snapshot, ExpandDefaults::default());
        let condition = PageCondition::worktree(&model, worktree).unwrap();
        session.state = fleet_core::model::SessionState::Stopped;
        // Snapshot rows are the GUI projection; use its corresponding durable event.
        model.apply(EventBody::Session {
            project: Some(project),
            event: fleet_core::SessionEvent {
                session: session.id,
                seq: 1,
                at: fleet_core::Timestamp(1),
                kind: fleet_core::event::EventKind::State {
                    state: session.state,
                },
            },
        });
        assert!(
            !condition.holds(&model),
            "session stopping resolves the live-lease refusal"
        );
        assert_eq!(model.project_counts(project).live, 0);
        model.select_key(NodeKey::Project(project));
        let condition = PageCondition::project_removal(&model, project).unwrap();
        model.apply(EventBody::WorktreeRemoved {
            id: worktree,
            project,
        });
        assert!(
            !condition.holds(&model),
            "project removal follows its worktree count"
        );
    }

    #[test]
    fn move_requests_map_matching_node_pairs_and_reject_mixed_kinds() {
        let demo = crate::bridge::DemoWorld::new(401);
        let snapshot = demo.snapshot();
        let mut projects = snapshot
            .projects
            .iter()
            .map(fleet_core::model::Project::order_key)
            .collect::<Vec<_>>();
        projects.sort_unstable();
        let project = projects[0].1;
        let project_anchor = projects[projects.len() - 1].1;
        let mut worktrees = snapshot
            .worktrees
            .iter()
            .filter(|entry| entry.worktree.project_id == project)
            .map(|entry| entry.worktree.order_key())
            .collect::<Vec<_>>();
        worktrees.sort_unstable();
        let worktree = worktrees[0].1;
        let worktree_anchor = worktrees[worktrees.len() - 1].1;
        let mut sessions = snapshot
            .sessions
            .iter()
            .filter(|session| session.worktree == Some(worktree) && session.parent.is_none())
            .map(SessionRow::order_key)
            .collect::<Vec<_>>();
        sessions.sort_unstable();
        let session = sessions[0].1;
        let session_anchor = sessions[sessions.len() - 1].1;
        let mut model = Model::from_snapshot(snapshot, ExpandDefaults::default());
        model.expand_all();

        assert_eq!(
            move_action(
                &model,
                NodeKey::Project(project),
                NodeKey::Project(project_anchor),
                Place::Before,
            ),
            Some(Action::MoveProject {
                project,
                anchor: project_anchor,
                place: Place::Before,
            })
        );
        assert_eq!(
            move_action(
                &model,
                NodeKey::Worktree(worktree),
                NodeKey::Worktree(worktree_anchor),
                Place::After,
            ),
            Some(Action::MoveWorktree {
                worktree,
                anchor: worktree_anchor,
                place: Place::After,
            })
        );
        assert_eq!(
            move_action(
                &model,
                NodeKey::Session(session),
                NodeKey::Session(session_anchor),
                Place::Before,
            ),
            Some(Action::MoveSession {
                session,
                anchor: session_anchor,
                place: Place::Before,
            })
        );
        assert_eq!(
            move_action(
                &model,
                NodeKey::Project(project),
                NodeKey::Worktree(worktree_anchor),
                Place::Before,
            ),
            None
        );
        assert_eq!(
            move_action(
                &model,
                NodeKey::Session(session),
                NodeKey::Session(session),
                Place::Before,
            ),
            None
        );
    }

    #[test]
    fn a_failure_shows_on_the_page_it_came_from_and_nowhere_else() {
        let (claude, codex) = (SessionId::new(), SessionId::new());
        // The Claude tab's "could not steer" is the Claude tab's alone.
        let steer = ErrorScope::Session(claude);
        assert!(steer.shows_on(Some(claude), 7));
        assert!(!steer.shows_on(Some(codex), 7), "not on the Codex tab");
        assert!(
            !steer.shows_on(None, 7),
            "nor on a worktree or settings page"
        );
        // It outlasts a visit elsewhere: the tab shows it again on return.
        assert!(steer.shows_on(Some(claude), 12));

        // A failure on a page goes when the selection moves, and shows on
        // whichever page was showing (a session's too), never on another.
        let page = ErrorScope::Page(7);
        assert!(page.shows_on(None, 7) && page.shows_on(Some(codex), 7));
        assert!(!page.shows_on(None, 8) && !page.shows_on(Some(claude), 8));
    }

    fn poll(rss: u64, procs: u64) -> DaemonStatus {
        DaemonStatus {
            daemon: DaemonInfo {
                pid: 7,
                version: "1.0".into(),
                started_at: fleet_core::Timestamp(1_000),
                build: None,
            },
            epoch: fleet_protocol::Epoch(1),
            uptime_ms: 5_000,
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
            rss_bytes: Some(rss),
            counters: fleet_protocol::DaemonCounters {
                child_processes: procs,
                ..fleet_protocol::DaemonCounters::default()
            },
            mcp_http: None,
            github: None,
        }
    }

    fn github_status(
        auth: GithubAuth,
        tracked: u32,
        core: Option<RateLimit>,
        graphql: Option<RateLimit>,
    ) -> GithubStatus {
        GithubStatus {
            auth,
            tracked,
            core,
            graphql,
            paused_until: None,
        }
    }

    fn rate_limit(remaining: u32, limit: u32, reset_at: i64) -> RateLimit {
        RateLimit {
            limit,
            remaining,
            reset_at: fleet_core::Timestamp(reset_at),
        }
    }

    #[test]
    fn github_readout_formats_auth_and_available_budgets() {
        const MB: u64 = 1024 * 1024;
        let ready = github_status(
            GithubAuth::Ready,
            7,
            Some(rate_limit(4_321, 5_000, 1)),
            Some(rate_limit(321, 5_000, 1)),
        );
        assert_eq!(
            github_line(&ready).to_string(),
            "ready · tracking 7 branches · REST 4,321/5,000 · GraphQL 321/5,000"
        );

        let no_budgets = github_status(GithubAuth::Ready, 1_234, None, None);
        assert_eq!(
            github_line(&no_budgets).to_string(),
            "ready · tracking 1,234 branches"
        );
        assert_eq!(
            github_line(&github_status(GithubAuth::NoToken, 0, None, None)).to_string(),
            "off: no token (run gh auth login)"
        );
        assert_eq!(
            github_line(&github_status(GithubAuth::Rejected, 0, None, None)).to_string(),
            "token rejected"
        );
        assert!(
            DaemonReadout::of(poll(30 * MB, 2), None, None)
                .github
                .is_none()
        );
    }

    #[test]
    fn github_poll_timestamps_do_not_change_the_displayed_readout() {
        const MB: u64 = 1024 * 1024;
        let first_github = GithubStatus {
            auth: GithubAuth::Ready,
            tracked: 12,
            core: Some(rate_limit(4_500, 5_000, 1_000)),
            graphql: Some(rate_limit(4_200, 5_000, 2_000)),
            paused_until: Some(fleet_core::Timestamp(3_000)),
        };
        let mut later_github = first_github.clone();
        later_github.core = Some(rate_limit(4_500, 5_000, 9_000));
        later_github.graphql = Some(rate_limit(4_200, 5_000, 10_000));
        later_github.paused_until = Some(fleet_core::Timestamp(11_000));

        let with_github = |github| {
            let mut status = poll(30 * MB, 2);
            status.github = Some(github);
            status
        };
        let first = DaemonReadout::of(with_github(first_github), Some(0.0), None);
        let later = DaemonReadout::of(with_github(later_github), Some(0.0), Some(&first));

        assert_eq!(first.github, later.github);
        assert_eq!(first, later);
    }

    /// An idle daemon's polls differ (uptime, a little memory) but nothing
    /// shown does: the readouts compare equal, so no frame is drawn.
    #[test]
    fn an_idle_poll_reads_the_same() {
        const MB: u64 = 1024 * 1024;
        let first = DaemonReadout::of(poll(30 * MB, 2), Some(0.0), None);
        let mut later = poll(30 * MB + 700 * 1024, 2);
        later.uptime_ms += 60_000;
        let second = DaemonReadout::of(later, Some(0.2), Some(&first));
        assert_eq!(first, second);
        assert_eq!(second.events_per_sec, None);

        // Memory follows once it moved by a twentieth, and the new figure is
        // the one held from then on.
        let grown = DaemonReadout::of(poll(32 * MB, 2), Some(0.0), Some(&second));
        assert_eq!(grown.rss_bytes, Some(32 * MB));
        // A shown value changes the readout.
        let spawned = DaemonReadout::of(poll(32 * MB, 3), Some(0.0), Some(&grown));
        assert_ne!(spawned, grown);
        let busy = DaemonReadout::of(poll(32 * MB, 3), Some(41.6), Some(&spawned));
        assert_eq!(busy.events_per_sec, Some(42));
        assert!(!busy.in_job);
        let mut job = poll(32 * MB, 3);
        job.in_job = true;
        assert!(DaemonReadout::of(job, None, None).in_job);
    }

    #[test]
    fn opening_a_ready_owned_worktree_refreshes_its_status() {
        let snapshot = crate::bridge::DemoWorld::new(80).snapshot();
        let owned = &snapshot.worktrees[0].worktree;
        let (a, b) = (owned.id, WorktreeId::new());
        let page = Some(owned);
        let t0 = Instant::now();
        let mut open = OpenRefresh::default();
        assert_eq!(open.on_page(None, t0), None, "no page, nothing to refresh");
        let conn = ConnState::Connected(crate::bridge::demo_daemon_summary());
        assert_eq!(open.on_view(page, true, false, &conn, t0), None);
        assert_eq!(open.on_view(page, false, true, &conn, t0), Some(a));
        let early = t0 + Duration::from_secs(29);
        let due = t0 + Duration::from_secs(30);
        assert_eq!(open.on_view(page, false, false, &conn, early), None);
        assert_eq!(open.on_view(page, false, true, &conn, early), None);
        assert_eq!(open.on_page(Some((b, true)), early), Some(b));
        assert_eq!(open.on_view(page, false, true, &conn, early), None);
        assert_eq!(open.on_view(page, true, true, &conn, early), None);
        let offline = ConnState::Connecting;
        assert_eq!(open.on_view(page, true, true, &offline, due), None);
        assert_eq!(open.on_view(page, false, true, &conn, due), Some(a));
        // Staying on the page through later updates does not ask again.
        let later = t0 + OPEN_REFRESH_DEBOUNCE * 3;
        assert_eq!(open.on_page(Some((a, true)), later), None);
        assert_eq!(open.on_view(page, true, true, &conn, later), Some(a));
        // Another attached worktree is its own opening.
        assert_eq!(open.on_page(Some((b, true)), later), Some(b));
        assert_eq!(open.last(), Some(b));
    }

    #[test]
    fn coming_back_soon_does_not_refresh_again_but_coming_back_later_does() {
        let a = WorktreeId::new();
        let t0 = Instant::now();
        let mut open = OpenRefresh::default();
        assert_eq!(open.on_page(Some((a, true)), t0), Some(a));
        // Away (to a project page) and back within the debounce window.
        assert_eq!(open.on_page(None, t0 + Duration::from_secs(1)), None);
        assert_eq!(
            open.on_page(Some((a, true)), t0 + Duration::from_secs(2)),
            None
        );
        // Away and back after it.
        assert_eq!(open.on_page(None, t0 + Duration::from_secs(40)), None);
        assert_eq!(
            open.on_page(Some((a, true)), t0 + Duration::from_secs(41)),
            Some(a)
        );
    }

    #[test]
    fn worktrees_that_are_not_ready_are_not_refreshed_on_open() {
        let a = WorktreeId::new();
        let t0 = Instant::now();
        let mut open = OpenRefresh::default();
        assert_eq!(open.on_page(Some((a, false)), t0), None);
        assert_eq!(open.last(), None);
        // Once it is, a later opening does refresh.
        assert_eq!(open.on_page(None, t0), None);
        assert_eq!(open.on_page(Some((a, true)), t0), Some(a));
    }
}

mod open_in;
mod window;
