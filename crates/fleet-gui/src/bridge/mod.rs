//! The bridge between `fleet-client` (tokio) and the GPUI thread.
//!
//! ```text
//!  tokio worker                              UI thread (GPUI foreground)
//!  ------------                              ---------------------------
//!  connect_or_spawn / subscribe  --batch-->  Mailbox  --swap-->  drain task
//!  daemon_status poll (2 s)                  (bounded,            apply all, at most ONE
//!  re-list (own task, off the pump)          coalescing)          cx.notify(), sleep 1 frame
//!  demo event generator
//! ```
//!
//! * One tokio task owns the connection ([`live`]) or the synthetic world
//!   ([`demo`]); it never touches GPUI.
//! * Items are drained from the subscription in bursts (everything already
//!   queued, up to a cap) and appended to the [`Mailbox`] under one lock.
//! * The UI side waits for a wake, swaps the backlog out, applies every
//!   update to the model, notifies once, then sleeps one frame so a storm
//!   costs at most one apply+render per frame. A backlog that changed
//!   nothing shown (an idle daemon's status poll, an entity re-sent
//!   unchanged) does not notify at all, so it draws no frame.
//! * A full re-list runs as its own task and is converted into a ready-made
//!   [`Model`] on the tokio side and swapped in, so a 100k-row resync costs
//!   the UI thread one flatten, not 100k inserts, and the pump keeps
//!   draining the subscription while it runs.
//! * What the UI wants open is a latest-wins [`Wanted`] watch and a re-list
//!   request is a coalescing [`Notify`] permit: neither can be lost to a full
//!   command queue, and neither can pile up.

mod canopy_ops;
mod demo;
mod demo_catalog;
mod demo_endpoints;
mod demo_import;
mod demo_mcp;
mod demo_plugins;
mod demo_session;
mod endpoint_ops;
mod error;
mod import;
mod live;
mod mailbox;
mod mcp_ops;
mod plugin_ops;
mod reads;
mod resync;
mod session;
pub(crate) use session::OLDER_PAGE;
mod wanted;

use std::sync::Arc;
use std::time::Instant;

use compact_str::CompactString;
use fleet_client::{BuildMatch, Paths, SpawnOptions};
use fleet_core::WorktreeGroupId;
use fleet_core::endpoint::{EndpointProfile, SecretRef};
use fleet_core::event::Decision;
use fleet_core::group::{GroupColor, GroupPosition, TopBlock};
use fleet_core::mcp_servers::{McpServerEntry, McpServerName, McpServerUsage};
use fleet_core::model::{HarnessRef, PermissionMode, WorktreeCandidate};
use fleet_core::order::Place;
use fleet_core::plugins::{
    ApprovalAction, ApprovalCursor, ApprovalKey, ApprovalPage, PluginEntry, PluginPatch,
    PluginSelection, PluginUsage, SessionPluginsInfo,
};
use fleet_core::{Change, EndpointId, ProjectId, RequestId, SessionId, Timestamp, WorktreeId};
use fleet_protocol::response::{AttachResult, ExtensionOutcome};
use fleet_protocol::{
    AccountProxy, DaemonStatus, EndpointInfo, EndpointTest, EventBody, SessionRoute, StopScope,
};
use gpui::{App, Global, Task};
use gpui_tokio::{JoinError, Tokio};
use tokio::sync::{Notify, mpsc, watch};

pub use demo::{DemoWorld, demo_daemon_summary};
pub use demo_catalog::{
    DEMO_CANOPY_KEY_NAME, DEMO_CANOPY_ORIGIN, demo_canopy_account, demo_canopy_signed_in,
    demo_harnesses, demo_limits, demo_setting_sources,
};
pub use demo_endpoints::{
    DemoEndpoints, cpa_claude_id, cpa_codex_id, demo_proxy_check, demo_route, endpoint_for,
};
pub use demo_import::{demo_import_installs, demo_import_plan, demo_import_results};
pub use demo_mcp::demo_mcp_servers;
pub use demo_plugins::demo_plugin_catalog;
pub use mailbox::{Mailbox, Taken};
pub use wanted::Wanted;

use crate::model::attachments::TrayItem;
use crate::model::{
    EndpointDone, ExpandDefaults, ImportApply, ImportUpdate, McpDone, McpFeatures, McpSave, Model,
    PluginDone, PluginRequest, ProxyDone, SessionRow, SignInUpdate,
};
use crate::transcript::TranscriptUpdate;

/// Largest backlog the mailbox holds before dropping events and asking for a
/// re-list.
pub const MAILBOX_CAPACITY: usize = 32_768;

/// Commands the UI may have queued before the bridge task catches up.
pub const COMMAND_QUEUE: usize = 64;

/// Identity of the daemon we talk to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonSummary {
    /// Process id (0 in demo mode).
    pub pid: u32,
    /// Build version.
    pub version: CompactString,
    /// When the daemon process started.
    pub started_at: Timestamp,
    /// How its build relates to this app's own (the daemon announces it in
    /// the handshake).
    pub build: BuildMatch,
    /// Whether the daemon serves `move_project`, `move_worktree` and
    /// `move_session` (`feature::REORDER`).
    pub reorder: bool,
    /// Whether the daemon serves `fork_session` (`feature::SESSION_FORK`).
    pub fork: bool,
    pub dismiss_plan: bool,
    /// Whether the daemon keeps pins on sessions and worktrees
    /// (`feature::PINS`). An older one ignores the field and keeps none.
    pub pins: bool,
    /// Whether the daemon records how worktrees were created
    /// (`feature::WORKTREE_CREATED_BY`): without it, a worktree's missing
    /// origin means "not recorded", not "from before recording".
    pub created_by: bool,
    /// Whether the daemon attributes a CLI or MCP caller's worktree to its
    /// session, or to "an agent" (`feature::WORKTREE_CREATED_BY_SESSION`).
    pub created_by_session: bool,
    /// Whether the daemon serves Focus Mode (`feature::SESSION_FOCUS`): the
    /// chat header offers the toggle only then.
    pub focus: bool,
    /// Whether the daemon serves a session's extension panel, its presses and
    /// its change events: the session page reads a panel only then.
    pub panel: bool,
    /// Which connection to this daemon the summary describes: the count of
    /// new clients the bridge's subscription moved to (not its retries on
    /// the same client). Another value is another connection (its manifest
    /// and its subscriptions are new), even with no disconnected state seen
    /// between them.
    pub connection: u64,
    /// Whether an existing session can change its authentication route.
    pub session_endpoint: bool,
    /// Whether the daemon supports cause-filtered interrupted-session actions
    /// (`feature::SESSIONS_USAGE_LIMITED`).
    pub usage_limited: bool,
    /// Whether the daemon serves `set_canopy_telemetry` (the Canopy page's
    /// turn-signal switch; an older one does not show it).
    pub canopy_telemetry: bool,
    /// Whether the daemon serves `set_canopy_ingest` (the Canopy page's
    /// telemetry-ingest switch; an older one does not show it).
    pub canopy_ingest: bool,
    /// Whether the daemon serves `open_canopy_web` (the Canopy page's
    /// **Open Canopy web**; an older one does not show it).
    pub canopy_web: bool,
    /// What it serves of managed MCP servers (`mcp_servers.*` features).
    pub mcp: McpFeatures,
}

/// A daemon process: its pid and when it started (a restart is another one).
pub type DaemonId = (u32, fleet_core::Timestamp);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SelectSource {
    pub daemon: DaemonId,
    pub connection: u64,
}

impl DaemonSummary {
    pub(crate) fn select_source(&self) -> SelectSource {
        SelectSource {
            daemon: (self.pid, self.started_at),
            connection: self.connection,
        }
    }
}

/// Connection state shown in the status bar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnState {
    /// First connection attempt in progress.
    Connecting,
    /// Connected and subscribed.
    Connected(DaemonSummary),
    /// The user asked for the daemon to be restarted: it is shutting down and
    /// a new one is started next.
    Restarting,
    /// The connection dropped; trying to get it back.
    Reconnecting {
        /// Attempts so far.
        attempt: u32,
    },
    /// Could not connect; will retry.
    Failed {
        /// Why.
        error: String,
    },
}

/// Something the UI thread must apply, in order.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "events are the common case; boxing would cost an allocation per event"
)]
pub enum Update {
    /// A durable event from the subscription.
    Event(EventBody),
    /// A freshly listed model that replaces the current one.
    Model(Box<Model>),
    /// A new connection state.
    Conn(ConnState),
    /// Select this session once it is in the model (after "+").
    SelectSession(SessionId),
    /// Something about the open session's transcript.
    Transcript {
        /// The session it concerns.
        session: SessionId,
        /// The serial of the UI slot it was requested for; a delivery for any
        /// other slot (an earlier open of the same session) is dropped.
        serial: u64,
        /// What arrived.
        update: TranscriptUpdate,
    },
    /// Answering an approval failed: the card must come back.
    ApprovalFailed {
        /// The session that asked.
        session: SessionId,
        /// The request that is still waiting.
        request: RequestId,
        /// Why, for the notice.
        message: String,
    },
    /// The closed (hidden) tabs of a worktree, for the reopen list.
    ClosedTabs {
        /// The worktree.
        worktree: WorktreeId,
        /// Its closed top-level sessions.
        sessions: Vec<SessionRow>,
    },
    /// The answer to a scan the user asked for: the existing worktrees of a
    /// project's local repository, or why they could not be listed.
    Scan {
        /// The project.
        project: ProjectId,
        /// The number of the scan this answers (see `ScanModel`): an answer
        /// to a scan that was superseded is dropped.
        scan: u64,
        /// What the scan found there, or the daemon's message.
        result: Result<Vec<WorktreeCandidate>, String>,
    },
    /// The per-path answer to attaching several worktrees at once.
    Attached {
        project: ProjectId,
        results: Vec<AttachResult>,
    },
    /// The plugin catalog, as last listed.
    PluginCatalog(Vec<PluginEntry>),
    /// A read of a session's plugin selection.
    SessionPlugins(Box<SessionPluginsInfo>),
    /// The reply to a plugin change, kept even if the mailbox overflows.
    SessionPluginsChanged(SessionPluginsInfo),
    /// A project's default plugin selection.
    ProjectPlugins {
        /// The project.
        project: ProjectId,
        /// Its default selection.
        selection: PluginSelection,
    },
    /// The harnesses the daemon can run, with their models and efforts.
    Harnesses(u64, Box<crate::model::HarnessCatalog>),
    HarnessesFailed(u64),
    /// Claude's setting sources as the daemon last said them
    /// ([`Command::LoadSettingSources`]): `Ok(None)` from a daemon that
    /// cannot store a choice.
    SettingSources(Result<Option<fleet_protocol::ClaudeSettingSources>, String>),
    /// The answer to [`Command::SetSettingSources`] with the same `id`: what
    /// is now in force, or the daemon's reason.
    SettingSourcesSaved {
        /// The page's number for the change.
        id: u64,
        /// The outcome.
        result: Result<fleet_protocol::ClaudeSettingSources, String>,
    },
    /// The agent limits as the daemon last said them ([`Command::LoadLimits`]):
    /// `Ok(None)` from a daemon that cannot store limits.
    Limits(Result<Option<fleet_protocol::LimitsInfo>, String>),
    /// The answer to [`Command::SetLimit`] with the same `id`: every limit as
    /// now in force, or the daemon's reason.
    LimitSaved {
        /// The page's number for the change.
        id: u64,
        /// The outcome.
        result: Result<fleet_protocol::LimitsInfo, String>,
    },
    /// What the daemon does at its next start with interrupted sessions
    /// ([`Command::LoadOnRestart`]): `Ok(None)` from a daemon without the
    /// `sessions.interrupted` feature.
    OnRestart(Result<Option<fleet_protocol::OnRestartInfo>, String>),
    /// The answer to [`Command::SetOnRestart`]: the choice now in force, or
    /// the daemon's reason.
    OnRestartSaved(Result<fleet_protocol::OnRestartInfo, String>),
    /// Whether a turn that fails on a usage limit gets a resume scheduled
    /// ([`Command::LoadUsageResume`]): `Ok(None)` from a daemon without the
    /// `scheduled_sends.usage_resume` feature.
    UsageResume(Result<Option<fleet_protocol::UsageResumeInfo>, String>),
    /// The answer to [`Command::SetUsageResume`]: the choice now in force, or
    /// the daemon's reason.
    UsageResumeSaved(Result<fleet_protocol::UsageResumeInfo, String>),
    /// The open scheduled sends ([`Command::LoadScheduled`]): `Ok(None)` from
    /// a daemon without the `scheduled_sends` feature.
    ScheduledSends(Result<Option<Vec<fleet_core::scheduled::ScheduledSend>>, String>),
    /// The answer to [`Command::UpdateScheduled`]: taken, or why not.
    ScheduledSaved(fleet_core::ScheduledSendId, Result<(), String>),
    /// An answer in the "Import from Canopy" flow.
    Import {
        /// The request it answers (see `ImportFlow`): an answer to one the
        /// user has moved on from is dropped.
        generation: u64,
        /// What arrived.
        update: ImportUpdate,
    },
    /// Where each catalog plugin is selected, as last listed.
    PluginUsage(Vec<PluginUsage>),
    Approvals(u64, Result<ApprovalPage, String>),
    PanelGap,
    /// The answer to [`Command::ReadPanel`], with the session and the tab it
    /// asked for.
    Panel {
        session: SessionId,
        tab: Option<String>,
        after: Option<RequestId>,
        outcome: ExtensionOutcome,
    },
    Pressed(RequestId, ExtensionOutcome),
    ApprovalEdited(Result<String, String>),
    /// The answer to a catalog operation the plugin manager asked for
    /// ([`Command::Plugin`]): what the daemon did, or its reason for refusing.
    PluginDone {
        /// The number the page gave the operation.
        id: u64,
        /// The outcome.
        result: Result<PluginDone, String>,
    },
    /// The endpoint profiles, as last listed (Settings > Account proxy).
    Endpoints {
        /// The profiles, or the failure's words.
        result: Result<Vec<EndpointInfo>, String>,
        /// The daemon reports defaults, connections and test details.
        details: bool,
    },
    /// The answer to a save or removal ([`Command::SaveEndpoint`],
    /// [`Command::RemoveEndpoint`]): an answer for any other number is stale.
    EndpointDone {
        /// The number the page gave the operation.
        id: u64,
        /// What the daemon did, or its reason.
        result: Result<EndpointDone, String>,
    },
    /// The account proxy connection, as last read (Settings > Endpoints):
    /// `None` when the daemon lacks the feature, else the connection (or
    /// none) or the failure's words. Pushed with every endpoints listing.
    AccountProxy(Option<Result<Option<AccountProxy>, String>>),
    /// The answer to a connect, refresh or disconnect
    /// ([`Command::SetAccountProxy`], [`Command::TestAccountProxy`],
    /// [`Command::RemoveAccountProxy`]): an answer for any other number is
    /// stale.
    AccountProxyDone {
        /// The number the page gave the operation.
        id: u64,
        /// What the daemon did, or why the request failed.
        result: Result<ProxyDone, String>,
    },
    /// The answer to a test ([`Command::TestEndpoint`]).
    EndpointTested {
        /// The profile that was tested.
        endpoint: EndpointId,
        /// What the daemon found, or why the request itself failed.
        result: Result<EndpointTest, String>,
        /// The daemon reports test details.
        details: bool,
    },
    /// The routes of the sampled sessions ([`Command::LoadRoutes`]).
    Routes {
        /// The question's number: an answer to an older one is stale.
        generation: u64,
        /// The sessions' live routes (sessions without one are absent).
        routes: Vec<SessionRoute>,
    },
    /// The managed MCP servers, as last listed ([`Command::ListMcpServers`]),
    /// or the failure's words.
    McpServers(Result<Vec<McpServerEntry>, String>),
    /// The answer to a managed-server operation ([`Command::SaveMcpServer`],
    /// [`Command::RemoveMcpServer`], [`Command::McpSignOut`]) with the same
    /// `id`: an answer for any other number is stale.
    McpDone {
        /// The number the page gave the operation.
        id: u64,
        /// What the daemon did, or its reason.
        result: Result<McpDone, String>,
    },
    /// An answer about the sign-in [`Command::StartMcpSignIn`] numbered `id`:
    /// first `Started` (open the page), then how it ended.
    McpSignIn {
        /// The sign-in's number.
        id: u64,
        /// What happened.
        update: SignInUpdate,
    },
    /// The Canopy account as a read numbered `seq` found it
    /// ([`Command::ReadCanopy`] or [`Command::RefreshCanopy`]).
    CanopyAccount {
        /// The read's number.
        seq: u64,
        /// The account, or why not.
        result: Result<fleet_core::canopy::CanopyAccount, crate::model::CanopyFailure>,
        /// The daemon process that answered, as `(pid, start time)`; `None`
        /// when none did (a refusal). The account-change toast keys its
        /// baseline on it: `last_change.seq` restarts with the daemon.
        daemon: Option<DaemonId>,
    },
    /// An answer about the sign-in [`Command::CanopySignIn`] numbered `id`:
    /// first `Started` (open the page), then how it ended.
    CanopySignIn {
        /// The sign-in's number.
        id: u64,
        /// What happened.
        update: crate::model::CanopySignInUpdate,
    },
    /// The answer to [`Command::CancelCanopySignIn`] numbered `id`.
    CanopyCancelled {
        /// The cancel's number.
        id: u64,
        /// Whether fleetd took it.
        result: Result<(), crate::model::CanopyFailure>,
    },
    /// The answer to [`Command::CanopySignOut`] numbered `id`.
    CanopySignedOut {
        /// The sign-out's number.
        id: u64,
        /// The outcome.
        result: Result<fleet_core::canopy::CanopySignedOut, crate::model::CanopyFailure>,
    },
    /// The answer to [`Command::SetCanopyTurnSignal`] numbered `id`: the
    /// account fleetd stored (the page reads it again; replies never set it).
    CanopyTurnSignal {
        /// The change's number.
        id: u64,
        /// The outcome.
        result: Result<fleet_core::canopy::CanopyAccount, crate::model::CanopyFailure>,
    },
    /// The answer to [`Command::SetCanopyIngest`] numbered `id`, as
    /// [`Update::CanopyTurnSignal`].
    CanopyIngest {
        /// The change's number.
        id: u64,
        /// The outcome.
        result: Result<fleet_core::canopy::CanopyAccount, crate::model::CanopyFailure>,
    },
    /// The answer to [`Command::OpenCanopyWeb`] numbered `id`. The link's
    /// `Debug` is redacted: it is a single-use signed-in credential.
    CanopyWebOpened {
        /// The request's number.
        id: u64,
        /// The link, or why not.
        result: Result<fleet_core::canopy::CanopyWebLink, crate::model::CanopyFailure>,
    },
    /// Where a managed server is enabled ([`Command::LoadMcpUsage`]), for the
    /// removal confirmation.
    McpUsage {
        /// The server.
        server: McpServerName,
        /// Its usage, or the failure's words.
        result: Result<McpServerUsage, String>,
    },
    /// An action failed; shown as a notice on the page showing when it
    /// arrived.
    ActionFailed(String),
    RemovalWarning(String),
    /// Interrupted sessions whose continuation will be sent later.
    InterruptedQueued(usize),
    /// Failure of an action on a particular worktree, wherever the answer arrives.
    WorktreeActionFailed {
        worktree: WorktreeId,
        message: String,
        precondition: bool,
    },
    /// A session could not start in this worktree. The picker can also be
    /// opened from Settings or the plugin manager with Cmd-T.
    SessionStartFailed {
        worktree: WorktreeId,
        message: String,
        precondition: bool,
    },
    /// Failure of an action on a particular project.
    ProjectActionFailed {
        project: ProjectId,
        message: String,
        precondition: bool,
    },
    /// A worktree group's rename was refused (a label in use, one that reads
    /// as an id...): the open configure popover shows it under the name.
    GroupRenameFailed {
        project: ProjectId,
        group: WorktreeGroupId,
        message: String,
    },
    /// Project removal also depends on session and worktree counts.
    ProjectRemovalFailed {
        project: ProjectId,
        message: String,
        precondition: bool,
    },
    /// Session admission lost a race with worktree readiness.
    WorktreeNotReady(WorktreeId),
    /// The daemon refused to turn Focus Mode on for this session
    /// (`Unsupported`): the toggle stays off and says why.
    FocusRefused {
        /// The session.
        session: SessionId,
        /// The daemon's reason.
        reason: String,
        /// The route the request was about.
        route: crate::model::FocusRoute,
    },
    StopSettled(SessionId, Option<String>),
    /// An action on a session failed; shown as a notice on that session's
    /// page and no other.
    SessionActionFailed {
        /// The session the action was for.
        session: SessionId,
        /// The failure's words.
        message: String,
    },
    /// The authentication switch has finished; the updated row arrives as an event.
    SessionEndpointSettled {
        /// The session being changed.
        session: SessionId,
        /// Acceptance, or the daemon's refusal.
        result: Result<(), String>,
    },
    /// The daemon's answer to a harness handoff edit (queue, change or
    /// cancel). The composer holds Send until it arrives, so a message never
    /// reaches the daemon before the edit it follows.
    HandoffSettled {
        /// The session being changed.
        session: SessionId,
        /// The row the daemon answered with (applied before the guard is
        /// released, so no later edit reads the row from before), or the
        /// daemon's refusal.
        result: Result<Option<Box<fleet_core::model::Session>>, String>,
    },
    /// The daemon's answer to a message the composer sent (a turn or a
    /// steer): accepted, or refused with its reason. The composer keeps the
    /// text until this arrives and clears it only for an acceptance.
    MessageSettled {
        /// The session it was sent to.
        session: SessionId,
        /// `Ok` once the daemon accepted it; the failure's words otherwise.
        result: Result<(), String>,
    },
    /// The daemon refused a call locally because it does not serve that
    /// method: it is older than this app, whatever its build id says.
    DaemonOutdated,
    /// The daemon's answer to an add-project request: the project it made, or
    /// why not. Carries the request's source text so the dialog that asked
    /// takes its own answer and no one else's.
    ProjectAdded {
        /// The path or URL that was sent.
        source: String,
        /// The registered project, or the failure's words.
        result: Result<ProjectId, String>,
    },
    /// A `daemon_status` poll result.
    Status {
        /// When it was polled (for rate computation).
        at: Instant,
        /// The status.
        status: Box<DaemonStatus>,
    },
}

/// Which route a create request asks the daemon to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NewSessionRoute {
    /// Resolve the daemon's current default.
    Default,
    /// Use the harness's native authentication.
    Native,
    /// Use this endpoint profile, or fail if it is no longer available.
    Profile(EndpointId),
}

/// Parameters of a new session (the "+" picker).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSession {
    /// The worktree the session works in.
    pub worktree: WorktreeId,
    /// The harness to run.
    pub harness: HarnessRef,
    /// The route selected by the picker, if the catalog is route-specific.
    pub route: NewSessionRoute,
    pub select: Option<Box<(SelectSource, fleet_core::capabilities::SelectChoice)>>,
    /// Model id; `None` is the harness default.
    pub model: Option<CompactString>,
    /// Reasoning effort; `None` is the model's default.
    pub reasoning_effort: Option<CompactString>,
    /// Autonomy level; `None` is the daemon default.
    pub permission_mode: Option<PermissionMode>,
}

/// A mutation the user asked for. Each is one daemon request; a failure comes
/// back as [`Update::ActionFailed`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Create a top-level session and focus it.
    CreateSession(NewSession),
    /// Start a turn.
    SendTurn {
        /// Target session.
        session: SessionId,
        /// The prompt.
        text: String,
        /// Files the message carries (uploaded or named by path first).
        attachments: Vec<TrayItem>,
    },
    /// Inject input into the running turn.
    Steer {
        /// Target session.
        session: SessionId,
        /// The text.
        text: String,
        /// Files the message carries.
        attachments: Vec<TrayItem>,
    },
    /// Interrupt the running turn.
    Interrupt {
        /// Target session.
        session: SessionId,
        /// Just this session, or its whole delegation tree.
        scope: StopScope,
    },
    /// End a session.
    Stop {
        /// The session.
        session: SessionId,
        /// Just this session, or its whole delegation tree.
        scope: StopScope,
    },
    /// Release the session's process, keeping it resumable.
    Park(SessionId),
    /// Bring a stopped session back: its agent starts on the conversation
    /// and the session is idle, with nothing sent.
    Resume(SessionId),
    /// Fork a settled session into a new one beside it, then select that.
    Fork(SessionId),
    /// Rename a tab.
    Rename {
        /// The session.
        session: SessionId,
        /// The new title.
        title: CompactString,
    },
    /// Pin (`true`) or unpin (`false`) a session in the sidebar's pinned
    /// section. Shown when the daemon's upsert event arrives.
    SetSessionPinned {
        /// The session.
        session: SessionId,
        /// Whether it is pinned.
        pinned: bool,
    },
    /// Pin (`true`) or unpin (`false`) a worktree, as for a session.
    SetWorktreePinned {
        /// The worktree.
        worktree: WorktreeId,
        /// Whether it is pinned.
        pinned: bool,
    },
    /// Turn Focus Mode on or off (`update_session { focus }`).
    SetFocus {
        /// The session.
        session: SessionId,
        /// Whether Focus Mode is on.
        on: bool,
        /// What the request is about, for a refusal to name.
        route: crate::model::FocusRoute,
    },
    /// Close (`true`) or reopen (`false`) a tab. Closing a live session stops it.
    SetHidden {
        /// The session.
        session: SessionId,
        /// Whether the tab is closed.
        hidden: bool,
    },
    /// Remove a session from fleet: stop its whole delegation tree, then hide
    /// it. Always the tree: closed delegates are not in the GUI's lists but
    /// may still have running children, and a tree stop of a session with no
    /// delegates (or one already stopped) is a plain stop or a no-op. History
    /// is kept; `fleet session reopen` brings it back. A failed stop leaves
    /// it shown.
    RemoveSession {
        /// The session.
        session: SessionId,
    },
    /// Set the order of a worktree's tabs.
    ReorderTabs {
        /// The worktree.
        worktree: WorktreeId,
        /// Tabs in their new order.
        sessions: Vec<SessionId>,
    },
    /// Move a project immediately before or after a sibling project.
    MoveProject {
        /// The project to move.
        project: ProjectId,
        /// Its project sibling to place it relative to.
        anchor: ProjectId,
        /// Where the project lands relative to `anchor`.
        place: Place,
    },
    /// Move a worktree immediately before or after a sibling in its project.
    MoveWorktree {
        /// The worktree to move.
        worktree: WorktreeId,
        /// Its worktree sibling to place it relative to.
        anchor: WorktreeId,
        /// Where the worktree lands relative to `anchor`.
        place: Place,
    },
    /// Put a worktree in a group (an id, or a label: a new label creates the
    /// group), or take it out of every group (`None`), optionally placing it
    /// next to an anchor in the destination (`worktree.groups`).
    SetWorktreeGroup {
        /// The worktree.
        worktree: WorktreeId,
        /// The group's id or label; `None` ungroups.
        group: Option<String>,
        /// Where it lands: next to a member of the destination group, or a
        /// top-level block when it leaves every group.
        position: Option<GroupPosition>,
    },
    /// Change a worktree group's label, color or retain-when-empty flag
    /// (`None` keeps each).
    UpdateWorktreeGroup {
        /// The group's project.
        project: ProjectId,
        /// The group.
        group: WorktreeGroupId,
        /// New label.
        label: Option<String>,
        /// New color.
        color: Option<GroupColor>,
        /// New retain-when-empty flag.
        retain: Option<bool>,
    },
    /// "Ungroup": delete a worktree group, leaving its worktrees ungrouped.
    RemoveWorktreeGroup {
        /// The group's project.
        project: ProjectId,
        /// The group.
        group: WorktreeGroupId,
    },
    /// Move a worktree group immediately before or after another top-level
    /// block of its project.
    MoveWorktreeGroup {
        /// The group to move.
        group: WorktreeGroupId,
        /// The block it lands next to.
        anchor: TopBlock,
        /// Which side of `anchor`.
        place: Place,
    },
    /// Move a session immediately before or after a sibling session.
    MoveSession {
        /// The session to move.
        session: SessionId,
        /// Its sibling to place it relative to.
        anchor: SessionId,
        /// Where the session lands relative to `anchor`.
        place: Place,
    },
    DismissPlan(SessionId, RequestId),
    /// Answer an approval with one of its options.
    RespondApproval {
        /// The session that asked.
        session: SessionId,
        /// The request.
        request: RequestId,
        /// The decision.
        decision: Decision,
    },
    /// Create a worktree of a project.
    CreateWorktree {
        /// The project.
        project: ProjectId,
        /// Branch name; `None` is derived from a generated slug.
        branch: Option<CompactString>,
        /// Ref to branch from; `None` is the project's default branch.
        base_ref: Option<CompactString>,
    },
    /// Remove a worktree.
    RemoveWorktree {
        /// The worktree.
        worktree: WorktreeId,
        /// Also remove one with changes or live sessions.
        force: bool,
    },
    /// Re-scan a worktree's git status.
    RefreshWorktree(WorktreeId),
    /// Track an existing worktree of the user's own repository.
    AttachWorktree {
        /// The project.
        project: ProjectId,
        /// The worktree's root directory.
        path: String,
    },
    /// Track several existing worktrees at once (the picked scan results, or
    /// all of them).
    AttachWorktrees {
        /// The project.
        project: ProjectId,
        /// Root directories, as listed by the scan.
        paths: Vec<std::path::PathBuf>,
    },
    /// Set, change or clear a worktree's label (fleet metadata only). The
    /// page shows the new title once the daemon has accepted it and says so
    /// (the worktree's upsert event); nothing is shown before that.
    SetWorktreeLabel {
        /// The worktree.
        worktree: WorktreeId,
        /// The label text (the daemon trims and validates it), or `Reset`
        /// to take it off.
        label: Change<String>,
    },
    /// Stop tracking an attached worktree; its files are never touched.
    DetachWorktree {
        /// The worktree.
        worktree: WorktreeId,
        /// Also stop its live sessions.
        force: bool,
    },
    /// Register a repository as a project: a local path, or a git URL. The
    /// project appears at once (preparing) and its mirror is made afterwards.
    AddProject {
        /// Path of the repository, or its URL.
        path: String,
    },
    /// Prepare the mirror of a project whose preparation failed again.
    RetryProject(ProjectId),
    /// Remove a project (the GUI offers it for one whose preparation failed).
    RemoveProject(ProjectId),
    /// Change a session's model, effort, speed and/or permission mode. A
    /// model, effort or speed applies before its next turn (`Reset` goes back to
    /// the default); a permission mode at once when the agent can switch in
    /// place, else the session restarts in it before its next turn.
    SetSessionSettings {
        /// The session.
        session: SessionId,
        /// The new model, if it changes.
        model: Change<CompactString>,
        /// The new reasoning effort, if it changes.
        effort: Change<CompactString>,
        /// The new permission mode, if it changes.
        permission_mode: Option<PermissionMode>,
        /// The speed requested for the next turn.
        speed: Option<fleet_core::SessionSpeed>,
    },
    /// Queue, edit, or cancel a session's harness change.
    QueueHandoff {
        /// The session that keeps its identity.
        session: SessionId,
        /// The target or a cancellation.
        handoff: fleet_protocol::HandoffChange,
        /// The model for the new harness.
        model: Change<CompactString>,
        /// The reasoning effort for the new harness.
        effort: Change<CompactString>,
    },
    /// Toggle plugins or skills of one session; applied at its next turn.
    UpdateSessionPlugins {
        /// The session.
        session: SessionId,
        /// What to switch.
        patch: PluginPatch,
    },
    /// Toggle plugins or skills of a project's default selection.
    UpdateProjectPlugins {
        /// The project.
        project: ProjectId,
        /// What to switch.
        patch: PluginPatch,
    },
}

/// Requests from the UI to the bridge task.
#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    /// Change the route for the same conversation, between turns.
    UpdateSessionEndpoint {
        /// The session.
        session: SessionId,
        /// Native sign-in (`None`) or an explicit profile.
        endpoint: Option<EndpointId>,
    },
    /// A mutation.
    Act(Action),
    /// Load the page of history before `before`. The reply carries both back.
    LoadOlder {
        /// The session.
        session: SessionId,
        /// The serial of the UI slot asking.
        serial: u64,
        /// The cursor from the loaded window.
        before: String,
    },
    /// List a worktree's closed tabs.
    ListClosedTabs(WorktreeId),
    /// Scan a project's local repository for existing worktrees. Only ever
    /// sent because the user asked; `scan` is echoed in the answer.
    DiscoverWorktrees {
        /// The project.
        project: ProjectId,
        /// The scan's number.
        scan: u64,
    },
    /// List the plugin catalog.
    ListPlugins,
    /// Fetch a session's plugin selection.
    LoadSessionPlugins(SessionId),
    /// Fetch a project's default plugin selection.
    LoadProjectPlugins(ProjectId),
    /// List the harnesses with their models and efforts.
    ListHarnesses(u64),
    /// Read Claude's setting sources (the answer is
    /// [`Update::SettingSources`]).
    LoadSettingSources,
    /// Store Claude's setting sources in the daemon (`None`: forget the
    /// stored choice). The answer is [`Update::SettingSourcesSaved`].
    SetSettingSources {
        /// The page's number for the change.
        id: u64,
        /// What to store.
        sources: Option<fleet_core::setting_sources::SettingSources>,
    },
    /// Read the agent limits (the answer is [`Update::Limits`]).
    LoadLimits,
    /// Store one limit's value in the daemon, or forget it. The answer is
    /// [`Update::LimitSaved`].
    SetLimit {
        /// The page's number for the change.
        id: u64,
        /// The change, checked against the limit's bounds.
        setting: fleet_core::limits::LimitSetting,
    },
    /// Read what the daemon does at its next start with interrupted sessions
    /// (the answer is [`Update::OnRestart`]).
    LoadOnRestart,
    /// Store that choice (the answer is [`Update::OnRestartSaved`]).
    SetOnRestart(fleet_core::model::OnRestart),
    /// Read whether a usage-limit failure schedules a resume (the answer is
    /// [`Update::UsageResume`]).
    LoadUsageResume,
    /// Store that choice (the answer is [`Update::UsageResumeSaved`]).
    SetUsageResume(bool),
    /// Resume interrupted sessions (`None`: every one), continuing the
    /// mid-turn ones. A cause narrows `None` to records with that cause. The
    /// records clear through `session_upserted` events; failures come back as
    /// [`Update::ActionFailed`].
    ResumeInterrupted {
        /// The selected sessions, or `None` for every matching session.
        sessions: Option<Vec<SessionId>>,
        /// Restricts the request to records with this cause.
        cause: Option<fleet_core::model::InterruptionCause>,
    },
    /// Clear the interrupted record of sessions without resuming them.
    DismissInterrupted {
        /// The selected sessions, or `None` for every matching session.
        sessions: Option<Vec<SessionId>>,
        /// Restricts the request to records with this cause.
        cause: Option<fleet_core::model::InterruptionCause>,
    },
    /// Read the open scheduled sends (the answer is
    /// [`Update::ScheduledSends`]; the changes after it are events).
    LoadScheduled,
    /// Cancel a pending scheduled send. It leaves through its event; a
    /// refusal comes back as [`Update::ActionFailed`].
    CancelScheduled(fleet_core::ScheduledSendId),
    /// Move a pending scheduled send and/or replace its text, if it is still
    /// at `revision`. The change arrives as its event; the answer is
    /// [`Update::ScheduledSaved`].
    UpdateScheduled {
        /// The scheduled send.
        id: fleet_core::ScheduledSendId,
        /// The new due time.
        due_at: Option<fleet_core::Timestamp>,
        /// The new text.
        text: Option<String>,
        /// The revision the edit was made against.
        revision: u64,
    },
    /// Shut the daemon down gracefully and start the one next to the app (the
    /// "Restart daemon" action). Live sessions are parked (a running turn is
    /// interrupted first), or stopped when they cannot be resumed.
    RestartDaemon,
    /// Look for Canopy data on the daemon's machine (also in `extra_roots`).
    DetectImports {
        /// The request's number, echoed in the answer.
        generation: u64,
        /// Directories the user named.
        extra_roots: Vec<std::path::PathBuf>,
    },
    /// Read one install into a plan. Changes nothing.
    ScanImport {
        /// The request's number, echoed in the answer.
        generation: u64,
        /// The install to read.
        install: fleet_core::import::ImportInstall,
    },
    /// Import the chosen items, step by step; each step is an
    /// [`ImportUpdate::Step`], the end an [`ImportUpdate::Applied`].
    ApplyImport {
        /// The request's number, echoed in every answer.
        generation: u64,
        /// What to import.
        request: Box<ImportApply>,
    },
    /// List the endpoint profiles.
    ListEndpoints,
    /// Create or update a stored endpoint profile. The answer is
    /// [`Update::EndpointDone`] with the same `id`.
    SaveEndpoint {
        /// The page's number for the operation.
        id: u64,
        /// The profile (credentials are references, never values).
        profile: Box<EndpointProfile>,
    },
    /// Delete a stored endpoint profile. The answer is
    /// [`Update::EndpointDone`] with the same `id`.
    RemoveEndpoint {
        /// The page's number for the operation.
        id: u64,
        /// The profile.
        endpoint: EndpointId,
    },
    /// Test an endpoint profile: one request through its resolved route.
    TestEndpoint(EndpointId),
    /// Check the account proxy at `url` and save it when it works. The answer
    /// is [`Update::AccountProxyDone`] with the same `id`.
    SetAccountProxy {
        /// The page's number for the operation.
        id: u64,
        /// The address as typed (the daemon normalizes it).
        url: String,
        /// A reference to the client key, never the key.
        key: Option<SecretRef>,
    },
    /// Check the saved account proxy again. The answer is
    /// [`Update::AccountProxyDone`] with the same `id`.
    TestAccountProxy {
        /// The page's number for the operation.
        id: u64,
    },
    /// Forget the saved account proxy. The answer is
    /// [`Update::AccountProxyDone`] with the same `id`.
    RemoveAccountProxy {
        /// The page's number for the operation.
        id: u64,
    },
    /// Read the live routes of these sessions (the answer is
    /// [`Update::Routes`]).
    LoadRoutes {
        /// The question's number, echoed in the answer.
        generation: u64,
        /// The sessions to ask about.
        sessions: Vec<SessionId>,
    },
    /// List where each catalog plugin is selected.
    ListPluginUsage,
    ListApprovals(u64, Option<ApprovalCursor>),
    /// Read the extension panel of a session: `tab`, or its first one.
    ReadPanel(SessionId, Option<String>, Option<RequestId>),
    PressPanel(u64, RequestId, Box<fleet_protocol::request::RunExtension>),
    EditApproval(ApprovalKey, ApprovalAction),
    /// List the managed MCP servers (the answer is [`Update::McpServers`]).
    ListMcpServers,
    /// Add or save a managed server: `put`, then set each typed value with
    /// the revision the previous step answered. The values leave with this
    /// command and are dropped once sent. The answer is [`Update::McpDone`].
    SaveMcpServer {
        /// The page's number for the operation.
        id: u64,
        /// The config, the revision it replaces and the values to set.
        save: Box<McpSave>,
    },
    /// Remove a managed server. The answer is [`Update::McpDone`].
    RemoveMcpServer {
        /// The page's number for the operation.
        id: u64,
        /// The server.
        server: McpServerName,
    },
    /// Sign out of a managed server. The answer is [`Update::McpDone`].
    McpSignOut {
        /// The page's number for the operation.
        id: u64,
        /// The server.
        server: McpServerName,
    },
    /// Start a sign-in and wait for it (up to the daemon's 10 minutes, on its
    /// own task). Answers [`Update::McpSignIn`] twice: started, then ended.
    StartMcpSignIn {
        /// The sign-in's number.
        id: u64,
        /// The server.
        server: McpServerName,
    },
    /// Cancel a waiting sign-in attempt (its wait then answers `Cancelled`).
    CancelMcpSignIn(fleet_core::McpSignInId),
    /// Read where a managed server is enabled (the answer is
    /// [`Update::McpUsage`]).
    LoadMcpUsage(McpServerName),
    /// Read the Canopy account from fleetd's memory (`get_canopy_account`).
    /// The answer is [`Update::CanopyAccount`] with the same `seq`.
    ReadCanopy {
        /// The read's number.
        seq: u64,
    },
    /// Refresh the Canopy account from Canopy (`refresh_canopy_account`, a
    /// network request). The answer is [`Update::CanopyAccount`].
    RefreshCanopy {
        /// The read's number.
        seq: u64,
    },
    /// Start a Canopy sign-in and wait for it (up to fleetd's 10 minutes, on
    /// its own task). Answers [`Update::CanopySignIn`] twice: started, then
    /// ended.
    CanopySignIn {
        /// The sign-in's number.
        id: u64,
    },
    /// Cancel a waiting Canopy sign-in (its wait then answers `Cancelled`).
    CancelCanopySignIn {
        /// The cancel's number.
        id: u64,
        /// The attempt.
        attempt: fleet_core::CanopySignInId,
    },
    /// Revoke the Canopy key and forget the sign-in.
    CanopySignOut {
        /// The sign-out's number.
        id: u64,
    },
    /// Store the turn-signal choice (`set_canopy_telemetry`). The answer is
    /// [`Update::CanopyTurnSignal`].
    SetCanopyTurnSignal {
        /// The change's number.
        id: u64,
        /// Whether turns the person starts are counted.
        on: bool,
    },
    /// Store the telemetry-ingest choice (`set_canopy_ingest`). The answer is
    /// [`Update::CanopyIngest`].
    SetCanopyIngest {
        /// The change's number.
        id: u64,
        /// Whether per-turn metadata is sent to the person's Canopy account.
        on: bool,
    },
    /// Ask for a signed-in Canopy web link to `/` (`open_canopy_web`). The
    /// answer is [`Update::CanopyWebOpened`].
    OpenCanopyWeb {
        /// The request's number.
        id: u64,
    },
    /// Run a catalog operation for the plugin manager. It may take a while
    /// (a clone), so it never blocks anything else; the answer is
    /// [`Update::PluginDone`] with the same `id`.
    Plugin {
        /// The page's number for the operation.
        id: u64,
        /// What to do.
        request: PluginRequest,
    },
}

pub(crate) fn next_harness_read() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

impl Command {
    pub(crate) fn list_harnesses() -> Self {
        Self::ListHarnesses(next_harness_read())
    }

    /// The copy the headless harness keeps: a save's typed values are
    /// redacted, so no secret outlives its request.
    #[cfg(any(test, feature = "headless"))]
    #[must_use]
    pub fn recorded(&self) -> Self {
        match self {
            Self::ListHarnesses(_) => Self::ListHarnesses(0),
            Self::ListApprovals(_, after) => Self::ListApprovals(0, after.clone()),
            Self::SaveMcpServer { id, save } => Self::SaveMcpServer {
                id: *id,
                save: Box::new(save.redacted()),
            },
            other => other.clone(),
        }
    }
}

/// What to run.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant, reason = "constructed once at startup")]
pub enum Mode {
    /// Talk to a real `fleetd`.
    Live {
        /// Identity of the calling binary.
        build_id: &'static str,
        /// Data root.
        paths: Paths,
        /// How to start a daemon when none runs.
        spawn: SpawnOptions,
    },
    /// Generate `sessions` sessions locally and a synthetic event stream.
    Demo {
        /// Target number of sessions.
        sessions: usize,
        /// Synthetic events per second.
        events_per_sec: u32,
    },
}

/// Handle to the running bridge task. Stored as a GPUI global.
#[derive(Debug)]
pub struct Bridge {
    mailbox: Arc<Mailbox>,
    commands: mpsc::Sender<Command>,
    wanted: watch::Sender<Option<Wanted>>,
    refresh: Arc<Notify>,
    /// Dropping this aborts the tokio task.
    _task: Task<Result<(), JoinError>>,
}

impl Global for Bridge {}

/// The bridge task's side of everything the UI sends.
#[derive(Debug)]
pub(crate) struct Inbox {
    commands: mpsc::Receiver<Command>,
    wanted: wanted::WantedWatch,
    refresh: Arc<Notify>,
}

/// Where a failed action is reported. Computed before the action is consumed.
#[derive(Debug, Clone)]
enum FailureTarget {
    Stop(SessionId),
    Worktree(WorktreeId),
    Project(ProjectId),
    /// A rename of a worktree group, shown in its configure popover.
    GroupRename {
        project: ProjectId,
        group: WorktreeGroupId,
    },
    ProjectRemoval(ProjectId),
    CreateSession(WorktreeId),
    /// A notice on the page.
    General,
    /// The add-project dialog that asked, if it is still open.
    AddProject {
        /// The path or URL that was sent.
        source: String,
    },
    /// The approval card that must be restored.
    Approval {
        session: SessionId,
        request: RequestId,
    },
    /// The composer that sent a message and still holds its text.
    Message {
        session: SessionId,
    },
    /// The page of the session the action was for (stop, park, resume,
    /// rename, settings...), whichever page shows when the answer arrives.
    Session {
        session: SessionId,
    },
    /// A harness handoff edit, whose answer releases the held composer.
    Handoff {
        session: SessionId,
    },
}

impl FailureTarget {
    fn of(action: &Action) -> Self {
        match action {
            Action::UpdateWorktreeGroup {
                project,
                group,
                label: Some(_),
                ..
            } => Self::GroupRename {
                project: *project,
                group: *group,
            },
            Action::CreateSession(new) => Self::CreateSession(new.worktree),
            Action::RemoveWorktree { worktree, .. }
            | Action::DetachWorktree { worktree, .. }
            | Action::RefreshWorktree(worktree)
            | Action::SetWorktreeLabel { worktree, .. }
            | Action::SetWorktreePinned { worktree, .. }
            | Action::MoveWorktree { worktree, .. }
            | Action::SetWorktreeGroup { worktree, .. }
            | Action::ReorderTabs { worktree, .. } => Self::Worktree(*worktree),
            Action::CreateWorktree { project, .. }
            | Action::AttachWorktree { project, .. }
            | Action::AttachWorktrees { project, .. }
            | Action::RetryProject(project)
            | Action::MoveProject { project, .. }
            | Action::UpdateWorktreeGroup { project, .. }
            | Action::RemoveWorktreeGroup { project, .. }
            | Action::UpdateProjectPlugins { project, .. } => Self::Project(*project),
            Action::RemoveProject(project) => Self::ProjectRemoval(*project),
            Action::RespondApproval {
                session, request, ..
            }
            | Action::DismissPlan(session, request) => Self::Approval {
                session: *session,
                request: *request,
            },
            Action::AddProject { path } => Self::AddProject {
                source: path.clone(),
            },
            Action::SendTurn { session, .. } | Action::Steer { session, .. } => {
                Self::Message { session: *session }
            }
            Action::Stop { session, .. } => Self::Stop(*session),
            Action::Interrupt { session, .. }
            | Action::Park(session)
            | Action::Resume(session)
            | Action::Fork(session)
            | Action::Rename { session, .. }
            | Action::SetFocus { session, .. }
            | Action::SetHidden { session, .. }
            | Action::SetSessionPinned { session, .. }
            | Action::RemoveSession { session, .. }
            | Action::SetSessionSettings { session, .. } => Self::Session { session: *session },
            Action::QueueHandoff { session, .. } => Self::Handoff { session: *session },
            _ => Self::General,
        }
    }

    /// What to tell the UI when the action went through, if it is waiting
    /// to hear. A handoff edit is answered by the action itself, with the
    /// daemon's row (`session::run`).
    fn accepted(&self) -> Option<Update> {
        match self {
            Self::Stop(session) => Some(Update::StopSettled(*session, None)),
            Self::Message { session } => Some(Update::MessageSettled {
                session: *session,
                result: Ok(()),
            }),
            _ => None,
        }
    }

    fn update(self, message: String) -> Update {
        self.refused(message, false)
    }

    fn refused(self, message: String, precondition: bool) -> Update {
        match self {
            Self::Stop(session) => Update::StopSettled(session, Some(message)),
            Self::General => Update::ActionFailed(message),
            Self::Worktree(worktree) => Update::WorktreeActionFailed {
                worktree,
                message,
                precondition,
            },
            Self::CreateSession(worktree) => Update::SessionStartFailed {
                worktree,
                message,
                precondition,
            },
            Self::Project(project) => Update::ProjectActionFailed {
                project,
                message,
                precondition,
            },
            Self::GroupRename { project, group } => Update::GroupRenameFailed {
                project,
                group,
                message,
            },
            Self::ProjectRemoval(project) => Update::ProjectRemovalFailed {
                project,
                message,
                precondition,
            },
            Self::AddProject { source } => Update::ProjectAdded {
                source,
                result: Err(message),
            },
            Self::Approval { session, request } => Update::ApprovalFailed {
                session,
                request,
                message,
            },
            Self::Message { session } => Update::MessageSettled {
                session,
                result: Err(message),
            },
            Self::Session { session } => Update::SessionActionFailed { session, message },
            Self::Handoff { session } => Update::HandoffSettled {
                session,
                result: Err(message),
            },
        }
    }
}

impl Bridge {
    /// Spawns the bridge task on the tokio runtime ([`gpui_tokio`] must have
    /// been initialised).
    pub fn start(cx: &mut App, mode: Mode, defaults: ExpandDefaults) -> Self {
        let mailbox = Mailbox::new(MAILBOX_CAPACITY);
        let (commands, rx) = mpsc::channel(COMMAND_QUEUE);
        let (wanted, wanted_rx) = watch::channel(None);
        let refresh = Arc::new(Notify::new());
        let inbox = Inbox {
            commands: rx,
            wanted: wanted::WantedWatch::new(wanted_rx, wanted::SETTLE),
            refresh: Arc::clone(&refresh),
        };
        let task = {
            let mailbox = Arc::clone(&mailbox);
            match mode {
                Mode::Live {
                    paths,
                    spawn,
                    build_id,
                } => Tokio::spawn(
                    cx,
                    live::run(
                        live::Config {
                            build_id,
                            paths,
                            spawn,
                        },
                        mailbox,
                        inbox,
                        defaults,
                    ),
                ),
                Mode::Demo {
                    sessions,
                    events_per_sec,
                } => Tokio::spawn(
                    cx,
                    demo::run(
                        demo::Config {
                            sessions,
                            events_per_sec,
                        },
                        mailbox,
                        inbox,
                        defaults,
                    ),
                ),
            }
        };
        Self {
            mailbox,
            commands,
            wanted,
            refresh,
            _task: task,
        }
    }

    /// The mailbox the UI drains.
    #[must_use]
    pub fn mailbox(&self) -> Arc<Mailbox> {
        Arc::clone(&self.mailbox)
    }

    #[cfg(feature = "headless")]
    pub(crate) fn single_slot() -> (Self, mpsc::Receiver<Command>) {
        let (commands, receiver) = mpsc::channel(1);
        let bridge = Self {
            commands,
            mailbox: Mailbox::new(4),
            wanted: watch::channel(None).0,
            refresh: Arc::default(),
            _task: Task::ready(Ok(())),
        };
        (bridge, receiver)
    }

    /// Queues `command`; the UI never blocks on the bridge. A full queue
    /// rejects it: a mutation is reported to the user as failed (never lost
    /// silently), anything else is dropped with a warning (the UI asks again).
    pub fn send(&self, command: Command) {
        if let Err(error) = self.commands.try_send(command) {
            tracing::warn!(%error, "bridge busy; command dropped");
            let busy = "The app is busy; try again in a moment.";
            let (mpsc::error::TrySendError::Full(command)
            | mpsc::error::TrySendError::Closed(command)) = error;
            match command {
                Command::ListHarnesses(seq) => self.mailbox.push(Update::HarnessesFailed(seq)),
                Command::UpdateSessionEndpoint { session, .. } => {
                    self.mailbox.push(Update::SessionEndpointSettled {
                        session,
                        result: Err(busy.to_owned()),
                    });
                }
                Command::Act(action) => self
                    .mailbox
                    .push(FailureTarget::of(&action).update(busy.to_owned())),
                Command::EditApproval(..) => {
                    self.mailbox.push(Update::ApprovalEdited(Err(busy.into())));
                }
                Command::ListApprovals(read, _) => {
                    self.mailbox.push(Update::Approvals(read, Err(busy.into())));
                }
                Command::PressPanel(_, id, _) => self
                    .mailbox
                    .push(Update::Pressed(id, ExtensionOutcome::Busy)),
                Command::ReadPanel(session, tab, after) => self.mailbox.push(Update::Panel {
                    session,
                    tab,
                    after,
                    outcome: ExtensionOutcome::Unavailable,
                }),
                // The edit dialog waits for this one.
                Command::UpdateScheduled { id, .. } => self
                    .mailbox
                    .push(Update::ScheduledSaved(id, Err(busy.into()))),
                // The plugin manager's page is waiting for this one: answer it.
                Command::Plugin { id, .. } => self.mailbox.push(Update::PluginDone {
                    id,
                    result: Err(busy.to_owned()),
                }),
                // So is the endpoints section.
                Command::SaveEndpoint { id, .. } | Command::RemoveEndpoint { id, .. } => {
                    self.mailbox.push(Update::EndpointDone {
                        id,
                        result: Err(busy.to_owned()),
                    });
                }
                Command::TestEndpoint(endpoint) => self.mailbox.push(Update::EndpointTested {
                    endpoint,
                    result: Err(busy.to_owned()),
                    details: false,
                }),
                Command::SetAccountProxy { id, .. }
                | Command::TestAccountProxy { id }
                | Command::RemoveAccountProxy { id } => {
                    self.mailbox.push(Update::AccountProxyDone {
                        id,
                        result: Err(busy.to_owned()),
                    });
                }
                // So is the Canopy section: its pending read or action ends.
                command @ (Command::ReadCanopy { .. }
                | Command::RefreshCanopy { .. }
                | Command::CanopySignIn { .. }
                | Command::CancelCanopySignIn { .. }
                | Command::CanopySignOut { .. }
                | Command::SetCanopyTurnSignal { .. }
                | Command::SetCanopyIngest { .. }
                | Command::OpenCanopyWeb { .. }) => {
                    if let Some(update) = canopy_ops::refused(&command, busy) {
                        self.mailbox.push(update);
                    }
                }
                // The import screens wait for an answer: give them one.
                other => {
                    if let Some(update) = import::refused(other, busy) {
                        self.mailbox.push(update);
                    }
                }
            }
        }
    }

    /// Says which session the UI wants open (`None`: none). Latest wins: the
    /// bridge opens it once the value has held still for a moment, closes the
    /// previous one, and never loses a change.
    pub fn want(&self, wanted: Option<Wanted>) {
        self.wanted.send_replace(wanted);
    }

    /// Queues a mutation.
    pub fn act(&self, action: Action) {
        self.send(Command::Act(action));
    }

    /// Asks the bridge to create a top-level session in `worktree`.
    pub fn new_session(&self, worktree: WorktreeId, harness: HarnessRef) {
        self.act(Action::CreateSession(NewSession {
            worktree,
            harness,
            route: NewSessionRoute::Default,
            select: None,
            model: None,
            reasoning_effort: None,
            permission_mode: None,
        }));
    }

    /// Asks the bridge to re-list everything and replace the model.
    /// Coalesces: any number of requests before the bridge picks one up are
    /// one re-list (a stored [`Notify`] permit), and none is ever dropped.
    pub fn refresh(&self) {
        self.refresh.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::event::Decision;

    use super::*;

    #[test]
    fn a_queued_select_rejects_client_swaps_and_outer_reconnects() {
        let daemon = demo_daemon_summary();
        let mut replacement = daemon.clone();
        replacement.connection = live::generation(daemon.connection, 1);
        let mut outer = daemon.clone();
        outer.connection = live::next_generation(daemon.connection, 1);
        let choice = fleet_core::capabilities::SelectChoice {
            id: "review".into(),
            value: "deep".into(),
        };
        let start = |catalog: &DaemonSummary| NewSession {
            worktree: WorktreeId::new(),
            harness: HarnessRef::new(fleet_core::model::HarnessKind::Acp),
            route: NewSessionRoute::Default,
            select: Some(Box::new((catalog.select_source(), choice.clone()))),
            model: None,
            reasoning_effort: None,
            permission_mode: None,
        };
        let send = |new: NewSession, active: &DaemonSummary| {
            new.send_to(
                active.select_source(),
                &fleet_protocol::Manifest::current(),
                |request| fleet_protocol::CreateSession::from(request).select,
            )
        };
        for (old, active) in [(&daemon, &replacement), (&replacement, &outer)] {
            let stale = send(start(old), active);
            assert!(stale.is_none(), "sent on a replacement connection");
            let fresh = send(start(active), active);
            let expected = fleet_core::capabilities::HarnessSelection::Acp(choice.clone());
            assert_eq!(fresh, Some(Some(Box::new(expected))));
        }
    }

    #[test]
    fn a_recorded_save_keeps_its_slots_and_none_of_its_values() {
        use fleet_core::mcp_servers::McpSecretSlotId;

        let config = demo_mcp_servers().remove(0).config;
        let typed = "example-typed-value";
        let sent = Command::SaveMcpServer {
            id: 7,
            save: Box::new(McpSave {
                config: config.clone(),
                expected_revision: Some(3),
                secrets: vec![(McpSecretSlotId::Bearer, typed.into())],
            }),
        };
        let Command::SaveMcpServer { id, save } = sent.recorded() else {
            panic!("a save is recorded as a save");
        };
        assert_eq!(
            (id, &save.config, save.expected_revision),
            (7, &config, Some(3))
        );
        assert_eq!(save.secrets.len(), 1);
        assert_eq!(save.secrets[0].0, McpSecretSlotId::Bearer);
        assert_eq!(save.secrets[0].1.expose(), McpSave::REDACTED);
        // The original still carries the value to the bridge.
        let Command::SaveMcpServer { save, .. } = &sent else {
            unreachable!()
        };
        assert_eq!(save.secrets[0].1.expose(), typed);
        assert_eq!(Command::ListMcpServers.recorded(), Command::ListMcpServers);
    }

    #[test]
    fn failed_actions_name_their_target() {
        let (session, request) = (SessionId::new(), RequestId::new());
        let answer = Action::RespondApproval {
            session,
            request,
            decision: Decision::Cancelled,
        };
        let update = FailureTarget::of(&answer).update("nope".to_owned());
        assert!(matches!(
            update,
            Update::ApprovalFailed { session: s, request: r, ref message }
                if s == session && r == request && message == "nope"
        ));
        // A failure of something done to a session is that session's, not
        // whichever page shows when the answer arrives.
        let update = FailureTarget::of(&Action::Park(session)).update("x".to_owned());
        assert!(matches!(
            update,
            Update::SessionActionFailed { session: s, ref message } if s == session && message == "x"
        ));
        let update =
            FailureTarget::of(&Action::RefreshWorktree(WorktreeId::new())).update("y".to_owned());
        assert!(
            matches!(update, Update::WorktreeActionFailed { message, precondition: false, .. } if message == "y")
        );
        let worktree = WorktreeId::new();
        let action = Action::CreateSession(NewSession {
            worktree,
            harness: HarnessRef::new(fleet_core::model::HarnessKind::Fake),
            route: NewSessionRoute::Default,
            select: None,
            model: None,
            reasoning_effort: None,
            permission_mode: None,
        });
        assert!(matches!(
            FailureTarget::of(&action).refused("This worktree is being removed".to_owned(), true),
            Update::SessionStartFailed { worktree: at, precondition: true, .. } if at == worktree
        ));
        let project = ProjectId::new();
        let create = Action::CreateWorktree {
            project,
            branch: None,
            base_ref: None,
        };
        assert!(matches!(
            FailureTarget::of(&create).refused("branch already checked out".to_owned(), true),
            Update::ProjectActionFailed { project: at, precondition: true, .. } if at == project
        ));
        assert!(
            matches!(
                FailureTarget::of(&Action::RemoveProject(project)).refused("project still has worktrees".to_owned(), true),
                Update::ProjectRemovalFailed { project: at, precondition: true, .. } if at == project
            ),
            "removal conflicts need session/worktree-count context"
        );
    }

    #[tokio::test]
    async fn refresh_requests_coalesce_into_one_stored_permit() {
        let refresh = Notify::new();
        for _ in 0..50 {
            refresh.notify_one();
        }
        refresh.notified().await;
        let again = tokio::time::timeout(std::time::Duration::from_millis(20), refresh.notified());
        assert!(again.await.is_err(), "fifty requests were one re-list");
    }
}
