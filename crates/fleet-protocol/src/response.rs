//! Responses and their payloads.

use std::path::PathBuf;

use compact_str::CompactString;
use fleet_core::acp_lifecycle::Fence;
use fleet_core::attachment::Attachment;
use fleet_core::capabilities::{ModelInfo, SelectOptionInfo};
use fleet_core::commands::SessionCommands;
use fleet_core::endpoint::{AntigravityPreset, EndpointApi};
use fleet_core::event::{ApprovalRequest, Item};
use fleet_core::group::WorktreeGroup;
use fleet_core::import::{ImportInstall, ImportPlan, ImportReport};
use fleet_core::limits::{LimitApplies, LimitKey, LimitUnit};
use fleet_core::mcp_servers::McpServerEntry;
use fleet_core::model::{
    Delegation, DelegationDeliveryOutcome, HarnessKind, Project, Session, Worktree,
    WorktreeCandidate, WorktreeStatus,
};
use fleet_core::plugins::{
    MarketplacePreview, PluginEntry, PluginSelection, PluginUpdate, PluginUsage, SessionPluginsInfo,
};
use fleet_core::setting_sources::SettingSources;
use fleet_core::{Capabilities, EndpointId, OperationId, SessionId, TurnId, WorktreeId};
use serde::{Deserialize, Serialize};

use crate::error::ProtoError;
use crate::event::{Cursor, Epoch, SubscriptionId};
use crate::handshake::DaemonInfo;
use crate::page::Page;
use crate::routing::{AccountProxy, AccountProxyResult, EndpointInfo, EndpointTest, SessionRoute};

/// Daemon job state. Exit code zero means success.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Running,
    Exited(i32),
    Signaled(i32),
    Unknown,
    TimedOut,
    Stopped,
    ReapUnconfirmed,
}

impl std::fmt::Display for JobStatus {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReapUnconfirmed => fmt.write_str("end not known"),
            status => std::fmt::Debug::fmt(status, fmt),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSummary {
    pub id: String,
    pub status: JobStatus,
}

/// Owner-only result. Jobs return empty tails until completion.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundJob {
    pub id: String,
    pub status: JobStatus,
    pub stdout: String,
    pub stderr: String,
    pub stdout_cut: bool,
    pub stderr_cut: bool,
}

impl std::fmt::Debug for BackgroundJob {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("BackgroundJob")
            .field("id", &self.id)
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

/// Coarse readiness of a permitted managed MCP server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum McpReadiness {
    /// All static secret slots have values.
    Configured,
    /// At least one static secret slot is unset.
    NeedsValue,
}

/// One permitted managed MCP server in a session-scoped list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMcpServer {
    /// Catalog name.
    pub name: fleet_core::mcp_servers::McpServerName,
    /// Static readiness only. This does not promise liveness.
    pub readiness: McpReadiness,
}

/// Session-scoped managed MCP server list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMcpServers {
    /// Permitted servers, sorted by name.
    pub servers: Vec<SessionMcpServer>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMcpToolResult {
    pub content: Vec<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_error: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_content: Option<serde_json::Map<String, serde_json::Value>>,
}

impl std::fmt::Debug for SessionMcpToolResult {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SessionMcpToolResult(<redacted>)")
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GithubRead {
    View {
        login: String,
        fields: serde_json::Map<String, serde_json::Value>,
    },
    Quota {
        retry_at: fleet_core::Timestamp,
    },
    HeadChanged,
}

impl std::fmt::Debug for GithubRead {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("GithubRead(<redacted>)")
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ExtensionTool {
    pub name: String,
    pub description: String,
    pub input_schema: serde_json::Map<String, serde_json::Value>,
}

impl std::fmt::Debug for ExtensionTool {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ExtensionTool(<redacted>)")
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[expect(missing_debug_implementations, reason = "panel data is private")]
pub struct PanelNode {
    pub id: u32,
    pub parent: Option<u32>,
    pub key: Option<String>,
    pub element: PanelElement,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[expect(missing_debug_implementations, reason = "panel data is private")]
pub enum PanelElement {
    Box(PanelDirection),
    Text(String),
    Button { label: String, handle: u32 },
    List,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PanelDirection {
    Row,
    Column,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExtensionOutcome {
    Panel {
        tabs: Vec<fleet_core::plugins::PanelTab>,
        tab: String,
        nodes: Vec<PanelNode>,
        version: String,
    },
    InvalidPanel,
    Pressed,
    PanelChanged,
    StateUnreadable,
    StateNotSaved,
    StateTooLarge,
    Extensions {
        extensions: Vec<String>,
        temporary: bool,
    },
    Tools {
        tools: Vec<ExtensionTool>,
        temporary: bool,
    },
    Result {
        text: String,
        is_error: bool,
        temporary: bool,
    },
    InvalidInput,
    Unavailable,
    Busy,
    SessionBusy,
    EarlierWorker,
    StartFailed,
    ComponentRefused,
    Refused {
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        outside_input: bool,
    },
    MissingSession,
    SessionOverride,
    Unknown,
    ReplyBusy,
    NotReleased,
}

impl ExtensionOutcome {
    pub const USAGE: &str = "Supply a tool and a JSON object or -.";

    pub fn error_note(&self) -> Option<(u8, &'static str)> {
        Some(match self {
            Self::Panel { .. }
            | Self::Pressed
            | Self::Result { .. }
            | Self::Extensions { .. }
            | Self::Tools { .. } => return None,
            Self::InvalidPanel => (3, "Fleet cannot show this panel."),
            Self::PanelChanged => (1, "The list changed."),
            Self::StateUnreadable => (3, "Fleet cannot read the saved list. The tool did not run."),
            Self::StateNotSaved => (1, "Fleet did not save the change. Try again."),
            Self::StateTooLarge => (
                1,
                "The list exceeds 1 MiB or a part exceeds 128 KiB. Fleet kept the previous list. Shorten the edit and try again.",
            ),
            Self::InvalidInput => (2, Self::USAGE),
            Self::Unavailable => (3, "Extension unavailable. The tool did not run."),
            Self::Busy => (3, "Busy, try again."),
            Self::SessionBusy => (3, "Busy, try again. This session has two waiting calls."),
            Self::EarlierWorker => (3, "An earlier worker may still be running."),
            Self::StartFailed => (3, "The extension worker could not start."),
            Self::ComponentRefused => (3, "The extension worker refused the component."),
            Self::Refused {
                outside_input: true,
            } => (
                4,
                "Fleet refuses extension calls in chats marked as having outside input. Ask the person to start a new chat in the Fleet app.",
            ),
            Self::Refused { .. } => (4, "Extension tool call refused."),
            Self::MissingSession => (4, "A person must specify --session."),
            Self::SessionOverride => (4, "An agent cannot specify --session."),
            Self::Unknown => (5, "The tool may have run. Do not repeat the call."),
            Self::NotReleased => (
                5,
                "The call may have run. The answer was not released. Do not repeat the call.",
            ),
            Self::ReplyBusy => (
                5,
                "The call may have run. The answer could not be checked. Do not repeat the call.",
            ),
        })
    }
}

impl std::fmt::Debug for ExtensionOutcome {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ExtensionOutcome(<redacted>)")
    }
}

/// A thread-level compaction does not have a Fleet turn identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactThreadResult {
    /// Target session.
    pub session: SessionId,
    /// Opaque operation id.
    pub operation: String,
    /// Submission status, not a completion claim.
    pub status: CompactThreadStatus,
    /// Whether a separate compaction item was observed on the thread.
    pub observed: bool,
    /// A description of the independent observation, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation: Option<String>,
    /// Provider-specific warning.
    pub warning: String,
}

/// Submission status for a thread-level compaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompactThreadStatus {
    /// The provider acknowledged the submission only.
    Submitted,
    /// The request outcome is not known.
    Unknown,
}

/// A created session and the result of submitting its initial prompt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionCreateReceipt {
    /// The session that was created, even if its prompt was refused.
    pub session: Session,
    /// The exact accepted turn or the submission error. Absent when there was
    /// no prompt or the replayed receipt does not contain its outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_turn: Option<Result<TurnId, ProtoError>>,
}

/// The daemon's answer to one [`Request`](crate::Request).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Response {
    /// Id of the request being answered.
    pub id: u64,
    /// Outcome. On the wire: `{"ok": <body>}` or `{"err": <error>}`.
    #[serde(with = "result_repr")]
    pub result: Result<ResponseBody, ProtoError>,
}

impl Response {
    /// A success response.
    #[must_use]
    pub const fn ok(id: u64, body: ResponseBody) -> Self {
        Self {
            id,
            result: Ok(body),
        }
    }

    /// An error response.
    #[must_use]
    pub const fn err(id: u64, error: ProtoError) -> Self {
        Self {
            id,
            result: Err(error),
        }
    }
}

/// Serde adapter giving `Result` a codec-independent `{"ok": ..}` /
/// `{"err": ..}` representation (an externally tagged enum, which both JSON
/// and `MessagePack` handle natively).
mod result_repr {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize)]
    #[serde(rename_all = "snake_case")]
    enum RefRepr<'a, T, E> {
        Ok(&'a T),
        Err(&'a E),
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Repr<T, E> {
        Ok(T),
        Err(E),
    }

    pub(super) fn serialize<T: Serialize, E: Serialize, S: Serializer>(
        value: &Result<T, E>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Ok(v) => RefRepr::<T, E>::Ok(v).serialize(serializer),
            Err(e) => RefRepr::<T, E>::Err(e).serialize(serializer),
        }
    }

    pub(super) fn deserialize<
        'de,
        T: Deserialize<'de>,
        E: Deserialize<'de>,
        D: Deserializer<'de>,
    >(
        deserializer: D,
    ) -> Result<Result<T, E>, D::Error> {
        Ok(match Repr::<T, E>::deserialize(deserializer)? {
            Repr::Ok(v) => Ok(v),
            Repr::Err(e) => Err(e),
        })
    }
}

/// Legacy payload of `add_project`: the project plus the existing worktrees of
/// its local repository that could be attached. Daemons no longer scan when a
/// project is added and answer `Project`; this shape is still decoded for
/// clients that talk to an older daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectAdded {
    /// The registered project.
    pub project: Project,
    /// Attachable worktrees of `project.local_repo` (empty without one).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidates: Vec<WorktreeCandidate>,
}

/// A worktree's tracked base override and resolved base used for diffs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeBase {
    /// Worktree whose base was read or changed.
    pub worktree: WorktreeId,
    /// Tracked override; `None` uses the project default.
    pub base_branch: Option<CompactString>,
    /// Resolved diff base; `None` when no usable base is available.
    pub effective_base: Option<CompactString>,
}

/// A worktree group with how many worktrees are in it
/// (`list_worktree_groups`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeGroupEntry {
    /// The group.
    pub group: WorktreeGroup,
    /// Worktrees in it.
    pub worktrees: u32,
}

/// A worktree together with its observed git status, if one is known.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeEntry {
    /// The persisted worktree.
    pub worktree: Worktree,
    /// Latest observed status (`None` until first observed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<WorktreeStatus>,
    /// Revisions used by tracking and the committed diff cache, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_provenance: Option<Box<DiffProvenance>>,
    /// The GitHub pull request of its branch, as the daemon's poller last saw
    /// it (`None`: none, not looked up yet, the project is not on GitHub, or
    /// the feature is off). Absent from older daemons
    /// (`feature::WORKTREE_PULL_REQUEST`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_request: Option<Box<fleet_core::pull_request::PullRequest>>,
}

/// Comparison diagnostics included in worktree listings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffProvenance {
    /// Object ID of the daemon's current comparison base.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_base_oid: Option<CompactString>,
    /// Base object ID associated with the cached committed counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_base_oid: Option<CompactString>,
    /// HEAD commit ID associated with the cached committed counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_head: Option<CompactString>,
}

/// Most entries one `worktree_hints` answer lists; beyond it the answer is
/// marked incomplete.
pub const MAX_WORKTREE_HINTS: usize = 20_000;

/// Answer to `worktree_hints`: what fleet's own worktrees are doing, for an
/// external tool that trims build output (ARCHITECTURE section 6, "Worktree
/// reuse"). Advisory: read from the daemon's memory in one pass, never a
/// lock on anything; a tool revalidates before it deletes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeHints {
    /// The directory fleet creates its checkouts in
    /// (`<root>/<project slug>/<slug>`).
    pub root: PathBuf,
    /// Every fleet-owned worktree (of the project asked for) is listed: the
    /// daemon's index was loaded and the list was not cut at
    /// [`MAX_WORKTREE_HINTS`]. Only a complete answer for all projects lets
    /// a tool conclude that a directory under `root` is gone.
    pub complete: bool,
    /// When the answer was taken.
    pub observed_at: fleet_core::Timestamp,
    /// One entry per fleet-owned worktree (attached checkouts are never
    /// listed: they are the user's).
    pub worktrees: Vec<WorktreeHint>,
}

/// One fleet-owned worktree in [`WorktreeHints`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeHint {
    /// The worktree.
    pub id: WorktreeId,
    /// Its project.
    pub project: fleet_core::ProjectId,
    /// Its checkout directory.
    pub path: PathBuf,
    /// What it is doing.
    pub state: WorktreeHintState,
    /// When it was recycled (`recyclable` and `surplus` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recyclable_since: Option<fleet_core::Timestamp>,
}

/// What a worktree is doing, as [`WorktreeHint`] reports it.
///
/// Forward-compatible: a value this build does not know decodes as
/// [`WorktreeHintState::Unknown`] (treat it as `live`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeHintState {
    /// In use for a task: keep its build output warm.
    Live,
    /// Its task is finished and the checkout waits to be reused: its
    /// incremental state may be trimmed, `deps/` and `build/` kept.
    Recyclable,
    /// Recyclable but beyond the project's `warm_pool`: the longest
    /// recycled; a tool may remove its build output entirely.
    Surplus,
    /// Being created, reset for reuse or removed right now: leave it alone.
    Busy,
    /// Creation, reuse or removal failed; needs a person.
    Failed,
    /// A state newer than this build.
    #[serde(other)]
    Unknown,
}

/// What happened to one path of an `attach_worktrees` request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachResult {
    /// The path as the client sent it (the entry carries the canonical one).
    pub path: PathBuf,
    /// What became of it.
    pub outcome: AttachOutcome,
}

/// How one path of an `attach_worktrees` request was settled. Wire shape:
/// `{"status": "attached", "data": {..}}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", content = "data", rename_all = "snake_case")]
pub enum AttachOutcome {
    /// Newly tracked.
    Attached(WorktreeEntry),
    /// Already tracked for this project (including an earlier path of the same
    /// request that names the same checkout); nothing changed.
    AlreadyAttached(WorktreeEntry),
    /// Refused: not a worktree of the project's repository, already attached
    /// to another project, a relative or missing path, and so on. The error
    /// is the one `attach_worktree` would have answered with.
    Failed(ProtoError),
}

impl AttachOutcome {
    /// The tracked worktree, if the path ended up attached (newly or not).
    #[must_use]
    pub const fn entry(&self) -> Option<&WorktreeEntry> {
        match self {
            Self::Attached(entry) | Self::AlreadyAttached(entry) => Some(entry),
            Self::Failed(_) => None,
        }
    }
}

/// Monotonic daemon counters, for `fleet status`. Unknown fields are zero.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DaemonCounters {
    /// Open client connections.
    pub connections: u64,
    /// Active subscriptions.
    pub subscriptions: u64,
    /// Registered projects.
    pub projects: u64,
    /// Known worktrees.
    pub worktrees: u64,
    /// Known sessions (all states).
    pub sessions: u64,
    /// Sessions holding a live harness process.
    pub sessions_live: u64,
    /// Sessions with a running turn.
    pub sessions_running: u64,
    /// Live child processes under supervision.
    pub child_processes: u64,
    /// Events published to the bus since start.
    pub events_published: u64,
    /// Streaming deltas coalesced away under backpressure.
    pub deltas_coalesced: u64,
    /// Subscriptions reset because they lagged.
    pub subscriber_resets: u64,
    /// Git processes spawned since start.
    pub git_spawns: u64,
    /// Highest number of simultaneously live (or starting) sessions.
    pub sessions_peak_live: u64,
    /// Idle sessions parked to make room for another (admission eviction).
    pub evictions: u64,
    /// Idle sessions parked by the idle-parking task.
    pub idle_parks: u64,
    /// Parked sessions resumed by a turn.
    pub resumes: u64,
    /// Turns that have ended (any outcome).
    pub turns_ended: u64,
    /// Item upserts received from harnesses.
    pub item_upserts: u64,
    /// Item rows sent to the store (after coalescing).
    pub item_writes: u64,
    /// Timed transcript flushes postponed because the store was behind.
    pub item_flush_deferrals: u64,
    /// Children ever spawned under supervision.
    pub children_spawned: u64,
    /// Store commands applied (including failed ones).
    pub store_ops: u64,
    /// Store group-commit transactions.
    pub store_batches: u64,
    /// Store commands that failed individually.
    pub store_failed_ops: u64,
    /// Microseconds the store writer spent applying and committing.
    pub store_busy_us: u64,
    /// Store commands currently queued for the writer.
    pub store_queue_depth: u64,
    /// Streaming deltas dropped because a subscriber's cap was reached.
    pub deltas_dropped: u64,
    /// Canopy turn signals accepted by the sender.
    #[serde(
        rename = "canopy.signals_sent",
        default,
        skip_serializing_if = "is_zero"
    )]
    pub canopy_signals_sent: u64,
    /// Canopy turn signals dropped by channel backpressure.
    #[serde(
        rename = "canopy.signals_dropped",
        default,
        skip_serializing_if = "is_zero"
    )]
    pub canopy_signals_dropped: u64,
    /// Canopy turn signals that failed after their retry policy.
    #[serde(
        rename = "canopy.signals_failed",
        default,
        skip_serializing_if = "is_zero"
    )]
    pub canopy_signals_failed: u64,
    /// Canopy turn signals refused by the local rate limit.
    #[serde(
        rename = "canopy.signals_rate_limited",
        default,
        skip_serializing_if = "is_zero"
    )]
    pub canopy_signals_rate_limited: u64,
    /// Turns Canopy accepted through telemetry ingest.
    #[serde(
        rename = "canopy.ingest_sent",
        default,
        skip_serializing_if = "is_zero"
    )]
    pub canopy_ingest_sent: u64,
    /// Ingest turns lost to backpressure (the tap or the store queue) or to a
    /// closed eligibility generation.
    #[serde(
        rename = "canopy.ingest_dropped",
        default,
        skip_serializing_if = "is_zero"
    )]
    pub canopy_ingest_dropped: u64,
    /// Ingest turns in batches Canopy refused for good or that were abandoned.
    #[serde(
        rename = "canopy.ingest_failed",
        default,
        skip_serializing_if = "is_zero"
    )]
    pub canopy_ingest_failed: u64,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde skip_serializing_if requires a field reference"
)]
const fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// Payload of `daemon_status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonStatus {
    /// Daemon identity.
    pub daemon: DaemonInfo,
    /// Current journal epoch.
    pub epoch: Epoch,
    /// Milliseconds since start.
    pub uptime_ms: u64,
    /// Resident set size of the daemon, when the platform reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rss_bytes: Option<u64>,
    /// Counters.
    pub counters: DaemonCounters,
    /// The daemon's opt-in HTTP MCP endpoint (`[daemon.mcp_http]`), when it
    /// is serving one. The bearer token is in `run/mcp.token`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_http: Option<McpHttpInfo>,
    /// The GitHub pull-request poller (`feature::WORKTREE_PULL_REQUEST`):
    /// whether it can talk to GitHub, and its rate-limit view. Absent from
    /// older daemons.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github: Option<GithubStatus>,
    /// Who the daemon takes this connection for (ARCHITECTURE §4 "Callers"):
    /// the person, an agent session (with its id when known), or a caller it
    /// cannot verify.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<CallerView>,
    /// Unix session leadership, the number of recorded sessions that remain
    /// unverified, and the [unknown state](SharedSessionsView::unknown).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_sessions: Option<SharedSessionsView>,
    /// Children of an earlier daemon run that were still running when this
    /// daemon started: the first [`EARLIER_CHILDREN_SHOWN`] of them (the
    /// list is bounded so the reply stays far below the frame limit;
    /// [`earlier_children_total`](Self::earlier_children_total) counts them
    /// all). The daemon sent them no signal: a saved pid is not its child.
    /// Absent when there are none, and from older daemons.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub earlier_children: Vec<EarlierChild>,
    /// How many children of an earlier run were running at start, including
    /// those beyond [`earlier_children`](Self::earlier_children). Absent when
    /// zero.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub earlier_children_total: u64,
    /// Processes of an earlier fleetd run may still be alive (a child in
    /// [`earlier_children`](Self::earlier_children), or a damaged registry):
    /// no caller outside fleetd's own process tree and session is treated as
    /// the person until every one is proven gone. fleetd never signals them.
    /// Absent when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub outside_callers_limited: bool,
    /// The earlier run's child registry (`run/children.json`) could not be
    /// read or parsed, so what it left is unknown. Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earlier_registry_problem: Option<String>,
    /// The list of the Codex threads that an earlier run may still hold could
    /// not be read or parsed: each resume and fork of a Codex thread is
    /// refused, also without the limit. Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codex_threads_problem: Option<String>,
    /// Why the agent build environment could not be prepared at startup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_build_error: Option<String>,
    /// The daily copy of the store. Absent from older daemons.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_copy: Option<Box<fleet_core::store_copy::StoreCopy>>,
    /// Whether `fleetd` is running inside a Windows job object.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_job: bool,
}

/// How each reader learns what to do about an earlier run's leftovers or a
/// damaged list of them. It can be an agent, so the way itself stands only in
/// `fleet daemon status`, in a terminal of the person.
pub const LEFTOVER_ASK: &str = "An agent asks the person at this computer and changes nothing. The \
     person runs `fleet daemon status` in a terminal (same `--home`, if used): it says what to do.";

/// Why an [`EarlierChild`] is listed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LeftoverReason {
    /// It runs (its pid and start time match the record).
    Survivor,
    /// It could not be proven gone (see [`EarlierChild::why`]).
    Unknown,
}

/// At most this many entries are in [`DaemonStatus::earlier_children`].
pub const EARLIER_CHILDREN_SHOWN: usize = 50;

/// At most this many bytes are in each text field of an [`EarlierChild`]
/// (escaped, cut at a character boundary). With
/// [`EARLIER_CHILDREN_SHOWN`] rows the list stays under about 85 KB of JSON:
/// 3 fields of at most 256 bytes, which JSON escaping can at most double,
/// plus about 100 bytes of keys and numbers, per row.
pub const EARLIER_CHILD_TEXT_BYTES: usize = 256;

/// A child of an earlier daemon run that was still running at this
/// daemon's start (see [`DaemonStatus::earlier_children`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EarlierChild {
    /// Its pid, as text for a person to read (not a handle to act on).
    pub pid: String,
    /// The program that was started (empty when the record predates it).
    /// Escaped (`escape_debug`) and cut to [`EARLIER_CHILD_TEXT_BYTES`].
    pub program: String,
    /// The supervisor's label for it; escaped and cut like `program`.
    pub label: String,
    /// Its start time as recorded (opaque; per-OS encoding, comparable only
    /// on the same host and boot), when one was read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<u64>,
    /// Wall-clock spawn time, milliseconds since the Unix epoch.
    pub spawned_at_ms: u64,
    /// For a survivor, the second its process started, in seconds since the
    /// Unix epoch (what `ps -o lstart=` shows), when it could be worked out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_unix_secs: Option<i64>,
    /// Why it is listed.
    pub reason: LeftoverReason,
    /// For an unknown one, why it could not be proven gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
}

/// A connection's caller as established by the daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallerView {
    /// The caller category.
    pub kind: CallerKind,
    /// The attributed agent session, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionId>,
}

/// The kind of caller the daemon established for a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallerKind {
    Person,
    Session,
    Unverified,
    Internal,
    Remote,
    /// A caller kind introduced by a newer daemon.
    #[serde(other)]
    Unknown,
}

/// The daemon's view of its Unix-session relationship to older daemons.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedSessionsView {
    /// Whether this daemon leads its own Unix session.
    pub leads_own_session: bool,
    /// Earlier terminal sessions that remain unverified while their leader is alive.
    pub recorded: u32,
    /// True if the record is unreadable, is damaged, or contains an
    /// `unknown leader` line. Also true if the marker exists or fleetd
    /// cannot check for it.
    pub unknown: bool,
}

/// The daemon's GitHub poller, for `fleet status` and the settings page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GithubStatus {
    /// Whether it has a credential GitHub accepts.
    pub auth: GithubAuth,
    /// Branches it tracks (worktrees of GitHub projects).
    pub tracked: u32,
    /// The REST (`core`) bucket, once a response reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core: Option<RateLimit>,
    /// The GraphQL bucket, once a response reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graphql: Option<RateLimit>,
    /// Background polling is paused (rate limited) until then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused_until: Option<fleet_core::Timestamp>,
}

/// Whether the poller can talk to GitHub.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GithubAuth {
    /// A token from `gh auth token` that GitHub accepts (or not yet refused).
    Ready,
    /// No token: `gh` is missing or not logged in. The feature is off; no
    /// request is made.
    NoToken,
    /// GitHub refused the token (two 401s); re-read after `gh auth login`.
    Rejected,
}

/// One rate-limit bucket as GitHub last reported it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RateLimit {
    /// Requests (REST) or points (GraphQL) per window.
    pub limit: u32,
    /// Left in this window.
    pub remaining: u32,
    /// When the window resets.
    pub reset_at: fleet_core::Timestamp,
}

/// Where the daemon serves its HTTP MCP endpoint (loopback only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpHttpInfo {
    /// Full URL of the streamable-HTTP MCP endpoint (`http://127.0.0.1:<port>/mcp`).
    /// Empty when the endpoint is enabled but could not start (see `error`).
    pub url: String,
    /// Why the endpoint is not serving although `[daemon.mcp_http]` enables
    /// it (the address is taken, the token file is unwritable, ...). The
    /// daemon keeps running without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// A listed delegation and its read-time diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelegationRow {
    /// The delegation itself, with the existing wire fields.
    #[serde(flatten)]
    pub delegation: Delegation,
    /// This delegate is overdue to receive a report from one of its children.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice_overdue: Option<String>,
    /// This delegate has shown no sign of work for hours, and Fleet sees no reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_sign_of_work: Option<String>,
}

impl From<Delegation> for DelegationRow {
    fn from(delegation: Delegation) -> Self {
        Self {
            delegation,
            notice_overdue: None,
            no_sign_of_work: None,
        }
    }
}

/// Owner-visible page of ACP lifecycle fences.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpFencePage {
    /// Current records, including records without a Fleet row.
    pub entries: Vec<Fence>,
    /// Cursor for the next page, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<OperationId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum TurnReplay {
    Running,
    Ended {
        outcome: fleet_core::event::TurnOutcome,
    },
    /// Handed to the adapter; neither agent acceptance nor execution is known.
    EndUnknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectPluginsReply {
    #[serde(flatten)]
    pub selection: PluginSelection,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub copies: String,
}

impl From<PluginSelection> for ProjectPluginsReply {
    fn from(selection: PluginSelection) -> Self {
        let copies = String::new();
        Self { selection, copies }
    }
}

/// Successful result of a request. Wire shape:
/// `{"type": "sessions", "data": {..}}`; payload-less variants omit `data`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
pub enum ResponseBody {
    /// Answer to `background_job`.
    BackgroundJob(BackgroundJob),
    BackgroundJobs(Vec<JobSummary>),
    /// Answer to `ping`.
    Pong,
    /// Generic success with no payload.
    Ok,
    /// Answer to `daemon_status`.
    DaemonStatus(DaemonStatus),
    /// Answer to `subscribe`.
    Subscribed {
        /// Handle used in events and `unsubscribe`.
        sub: SubscriptionId,
        /// Journal position at subscription time.
        cursor: Cursor,
    },
    /// Answer to `list_projects`.
    Projects(Page<Project>),
    /// Answer to `add_project` and `update_project`.
    Project(Project),
    /// Answer to `add_project` from daemons that scanned the new project's
    /// repository. Current daemons answer `Project`; kept so a newer client
    /// still decodes an older daemon.
    ProjectAdded(ProjectAdded),
    /// Answer to `discover_worktrees`.
    WorktreeCandidates(Vec<WorktreeCandidate>),
    /// Answer to `attach_worktrees`: one result per requested path, in order.
    WorktreesAttached(Vec<AttachResult>),
    /// Answer to `list_worktrees`.
    Worktrees(Page<WorktreeEntry>),
    /// Answer to `create_worktree`.
    Worktree(WorktreeEntry),
    /// The tracked and effective base of a worktree.
    WorktreeBase(WorktreeBase),
    /// Answer to `list_worktree_groups`.
    WorktreeGroups(Vec<WorktreeGroupEntry>),
    /// Answer to `update_worktree_group`.
    WorktreeGroup(WorktreeGroup),
    /// Answer to `worktree_hints`.
    WorktreeHints(WorktreeHints),
    /// Answer to `list_sessions`.
    Sessions(Page<Session>),
    /// Answer to `get_session` and `create_session`.
    Session(Session),
    /// Answer to `create_session_with_turn` or `create_session` with `meta.include_initial_turn`.
    SessionCreated(SessionCreateReceipt),
    /// A create result and a live subscription registered before the session opened.
    SessionCreatedAndSubscribed {
        /// The new session and the submission result of its initial prompt.
        receipt: SessionCreateReceipt,
        /// Handle used in events and `unsubscribe`.
        sub: SubscriptionId,
        /// Journal position at subscription time.
        cursor: Cursor,
    },
    /// Owner-visible bounded list of ACP fence records.
    AcpFences(AcpFencePage),
    /// Answer to `get_transcript`.
    Transcript(Page<Item>),
    /// Answer to `send_turn`.
    TurnStarted {
        /// The new turn.
        turn: TurnId,
    },
    TurnReplayed {
        turn: TurnId,
        state: TurnReplay,
    },
    /// Answer to `send_turn` when it is queued for a delegation slot. Only
    /// sent to a client that lists `send_turn.queued_reply` in its hello.
    TurnQueued {
        /// The turn allocated to this send; input is not yet committed.
        turn: TurnId,
        /// One-based place in the tree's slot queue at admission.
        queue_position: u32,
    },
    /// The daemon accepts a message to send when its turn can start.
    TurnHeld {
        /// The turn reserved for this message.
        turn: TurnId,
        message: CompactString,
    },
    /// Answer to `compact_session`.
    CompactStarted {
        /// The compaction's turn: started now, or when the running turn ends.
        turn: TurnId,
        /// The session was running a turn, so the compaction waits for it.
        queued: bool,
        /// The caller is the compacted session's own agent. A queued
        /// compaction then starts only when the caller's own turn ends, so
        /// the caller must not wait for it from that turn. Absent from an
        /// older daemon (read as `false`).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        own_session: bool,
    },
    /// Answer to `compact_session` for a thread-level compaction.
    CompactThread(CompactThreadResult),
    /// A dry-run confirmation for the exact stranded marker of a session.
    CompactionMarkerRepair {
        /// Exact session the confirmation applies to.
        session: SessionId,
        /// One-use confirmation.
        confirmation: String,
    },
    /// Answer to `open_session`.
    SessionOpened(SessionOpened),
    /// Answer to `list_delegations`.
    Delegations(Page<DelegationRow>),
    /// Answer to `list_delegation_delivery`.
    DelegationDelivery(Page<DelegationDeliveryOutcome>),
    /// Answer to `get_blob`.
    Blob(BlobChunk),
    /// Answer to `get_session_detail`.
    SessionDetail(Box<SessionDetail>),
    /// The repair target and the connection-local, single-use challenge.
    DispatchRepairPreview {
        session: SessionId,
        turn: TurnId,
        challenge: fleet_core::RequestId,
        attempt: fleet_core::RequestId,
    },
    /// The committed result of a dispatch repair.
    DispatchRepaired(DispatchRepairResult),
    /// The status of an exact repair attempt.
    DispatchRepairOutcome(DispatchRepairOutcome),
    /// Durable session totals and a bounded page of turn usage.
    SessionUsage(SessionUsage),
    /// The broker's JSON result, including any tool error.
    ToolResult {
        text: String,
        is_error: bool,
    },
    /// Answer to `list_session_mcp_servers`.
    SessionMcpServers(SessionMcpServers),
    SessionMcpToolResult(
        #[serde(deserialize_with = "crate::decode_mcp_payload")] SessionMcpToolResult,
    ),
    GithubRead(GithubRead),
    ExtensionOutcome(
        #[serde(deserialize_with = "crate::request::decode_extension")] ExtensionOutcome,
    ),
    /// Answer to `list_harnesses`.
    Harnesses(Vec<HarnessInfo>),
    /// Answer to `list_endpoints`.
    Endpoints(Vec<EndpointInfo>),
    /// Answer to `put_endpoint`.
    Endpoint(EndpointInfo),
    /// Answer to `test_endpoint`.
    EndpointTest(EndpointTest),
    /// Answer to `get_session_route`.
    SessionRoute(Option<SessionRoute>),
    /// Answer to `list_plugins` and `add_marketplace`.
    Plugins(Vec<PluginEntry>),
    ExtensionApprovals(fleet_core::plugins::ApprovalPage),
    ExtensionApprovalEdited(String),
    /// Answer to `add_plugin`.
    Plugin(PluginEntry),
    /// Answer to `preview_marketplace`.
    MarketplacePreview(MarketplacePreview),
    /// Answer to `update_plugin`.
    PluginUpdated(PluginUpdate),
    /// Answer to `list_plugin_usage`.
    PluginUsage(Vec<PluginUsage>),
    /// Where a managed server is enabled.
    McpServerUsage(fleet_core::mcp_servers::McpServerUsage),
    /// Answer to `get_session_plugins`, `set_session_plugins` and
    /// `update_session_plugins`.
    SessionPlugins(SessionPluginsInfo),
    /// Answer to `get_session_commands`.
    SessionCommands(SessionCommands),
    /// Answer to the project-default requests.
    ProjectPlugins(ProjectPluginsReply),
    /// Answer to `detect_imports`.
    ImportInstalls(Vec<ImportInstall>),
    /// Answer to `scan_import`.
    ImportPlan(ImportPlan),
    /// Answer to `apply_import`.
    ImportReport(ImportReport),
    /// Answer to `resume_session`.
    Resumed(ResumeOutcome),
    /// Answer to `stage_attachment`.
    AttachmentStaged(StagedAttachment),
    /// Answer to `get_claude_setting_sources` and
    /// `set_claude_setting_sources`.
    ClaudeSettingSources(ClaudeSettingSources),
    /// Answer to `get_limits` and `set_limits`.
    Limits(LimitsInfo),
    /// Answer to `get_on_restart` and `set_on_restart`.
    OnRestart(OnRestartInfo),
    /// Answer to `resume_interrupted` and `dismiss_interrupted`.
    InterruptedOutcome(InterruptedOutcome),
    /// Answer to `schedule_send`, `get_scheduled_send`,
    /// `update_scheduled_send` and `cancel_scheduled_send`.
    ScheduledSend(Box<fleet_core::scheduled::ScheduledSend>),
    /// Answer to `list_scheduled_sends`.
    ScheduledSends(Page<fleet_core::scheduled::ScheduledSend>),
    /// Answer to `get_usage_resume` and `set_usage_resume`.
    UsageResume(UsageResumeInfo),
    /// Answer to `get_account_proxy`: the saved connection, if any.
    AccountProxy(Option<AccountProxy>),
    /// Answer to `set_account_proxy` and `test_account_proxy`.
    AccountProxyResult(AccountProxyResult),
    /// Authorization URL and attempt deadline.
    McpSignInStarted(fleet_core::mcp_servers::McpSignInStarted),
    /// Terminal loopback or pasted sign-in outcome.
    McpSignInResult(fleet_core::mcp_servers::McpSignInResult),
    /// Local sign-out and best-effort revocation outcome.
    McpSignOutResult(fleet_core::mcp_servers::McpSignOutResult),
    /// Answer to `get_canopy_account`: the account from memory.
    CanopyAccount(fleet_core::canopy::CanopyAccount),
    /// Answer to the Remote Control methods.
    RemoteControl(fleet_core::remote::RemoteControl),
    /// Answer to `get_remote_messaging` and `set_remote_messaging`.
    RemoteMessaging(fleet_core::remote::RemoteMessaging),
    /// The one-time answer to `open_remote_pairing`. `Debug` redacts the link.
    RemotePairingLink(fleet_core::remote::RemotePairingLink),
    /// Authorization URL and attempt deadline.
    CanopySignInStarted(fleet_core::canopy::CanopySignInStarted),
    /// Terminal sign-in outcome.
    CanopySignInResult(fleet_core::canopy::CanopySignInResult),
    /// Local sign-out and best-effort revocation outcome.
    CanopySignedOut(fleet_core::canopy::CanopySignedOut),
    /// Single-use URL returned by `open_canopy_web`. Its `Debug` output is
    /// redacted with the nested core type.
    CanopyWebLink(fleet_core::canopy::CanopyWebLink),
    /// Answer to `list_mcp_servers`.
    McpServers(Vec<McpServerEntry>),
    /// Answer to managed MCP server read and mutation requests.
    McpServer(McpServerEntry),
    RemovalWarning(String),
}

pub const HANDOFF_NOTE: &str =
    "Fleet gave this to the agent, but does not know if it ran. Look at the chat first.";
pub const HELD_TURN_MESSAGE: &str = "Message accepted. Fleet sends it when its turn can start. If a notice says Fleet did not send the message, it was not sent. Otherwise, check the session before you send the message again.";

impl ResponseBody {
    /// Hides the key in each address of a repository. A new answer with a
    /// source belongs here, with a sample that has the shared project or plugin.
    pub fn hide_keys(&mut self) {
        match self {
            Self::Project(project) => project.source.hide_key(),
            Self::ProjectAdded(added) => added.project.source.hide_key(),
            Self::Projects(page) => page.items.iter_mut().for_each(|p| p.source.hide_key()),
            Self::Plugin(plugin) => plugin.source.hide_key(),
            Self::Plugins(list) => list.iter_mut().for_each(|p| p.source.hide_key()),
            Self::PluginUpdated(update) => update.plugin.source.hide_key(),
            Self::MarketplacePreview(found) => {
                found.plugins.iter_mut().for_each(|p| p.source.hide_key());
            }
            _ => {}
        }
    }

    /// Leaves only endpoint APIs understood by clients without endpoint API extensions.
    pub fn retain_legacy_endpoint_apis(&mut self) {
        if let Self::Endpoints(endpoints) = self {
            endpoints.retain(|info| {
                matches!(
                    info.profile.api,
                    EndpointApi::Anthropic | EndpointApi::OpenAiResponses | EndpointApi::OpenAiChat
                )
            });
        }
    }
}

/// Where the value of a limit comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitOrigin {
    /// Chosen through a client (the app, the CLI) and stored in the daemon.
    Stored,
    /// `config.toml`'s `[daemon.limits]`.
    Config,
    /// Neither: the built-in default.
    Default,
    /// An origin newer than this build.
    #[serde(other)]
    Unknown,
}

/// One limit as `get_limits` reports it. Precedence: the stored value, else
/// `config.toml`, else the default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitInfo {
    /// The limit's name ([`fleet_core::limits::LimitKey::as_str`]); a name
    /// this build does not know is a limit of a newer daemon.
    pub key: CompactString,
    /// The value chosen, in `unit`.
    pub value: u64,
    /// Where `value` comes from.
    pub origin: LimitOrigin,
    /// What `config.toml` sets, when it sets something other than the
    /// default (what a reset goes back to; absent: the default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<u64>,
    /// The built-in value.
    pub default: u64,
    /// The smallest value `set_limits` accepts.
    pub min: u64,
    /// The largest value `set_limits` accepts.
    pub max: u64,
    /// What the numbers count.
    pub unit: LimitUnit,
    /// When a change takes effect.
    pub applies: LimitApplies,
    /// What the daemon runs with now, when that differs from `value`: a
    /// limit that applies at the next start, changed since this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<u64>,
}

impl LimitInfo {
    /// The limit, when this build knows it.
    #[must_use]
    pub fn known_key(&self) -> Option<LimitKey> {
        self.key.parse().ok()
    }

    /// What the daemon runs with now.
    #[must_use]
    pub fn in_force(&self) -> u64 {
        self.running.unwrap_or(self.value)
    }
}

/// Payload of `get_limits` and `set_limits`: every agent limit, in the
/// daemon's order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitsInfo {
    /// One entry per limit.
    pub limits: Vec<LimitInfo>,
    /// What the chosen values together cost, in a sentence each (a tree
    /// concurrency near the live-session budget). Informational: no
    /// combination is refused.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

impl LimitsInfo {
    /// The entry of `key`, if the daemon reported it.
    #[must_use]
    pub fn get(&self, key: LimitKey) -> Option<&LimitInfo> {
        self.limits.iter().find(|l| l.key == key.as_str())
    }
}

/// Where the Claude setting sources in force come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettingSourcesOrigin {
    /// Chosen through a client (the app, the CLI) and stored in the daemon.
    Stored,
    /// `config.toml`'s `[claude] setting_sources`.
    Config,
    /// Neither says: none are loaded.
    Default,
    /// An origin newer than this build.
    #[serde(other)]
    Unknown,
}

/// Payload of `get_claude_setting_sources`: what every Claude process started
/// from now on loads (`--setting-sources`), and why.
///
/// Precedence: the stored choice, else `config.toml`, else none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaudeSettingSources {
    /// The sources in force.
    pub sources: SettingSources,
    /// Where they come from.
    pub origin: SettingSourcesOrigin,
    /// What `config.toml` sets, when it sets the key (what a reset goes back
    /// to; absent: a reset loads none).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<SettingSources>,
}

/// Payload of `get_on_restart`: what the daemon does at its next start with
/// the sessions a shutdown interrupted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OnRestartInfo {
    /// The choice in force.
    pub on_restart: fleet_core::model::OnRestart,
    /// Whether a client stored it (false: the default applies).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stored: bool,
}

/// Payload of `get_usage_resume`: whether a turn that fails on a usage or
/// rate limit gets a resume scheduled for when the limit resets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageResumeInfo {
    /// The choice in force.
    pub enabled: bool,
    /// Whether a client stored it (false: the default, on, applies).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stored: bool,
}

/// Payload of `resume_interrupted` and `dismiss_interrupted`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InterruptedOutcome {
    /// Sessions resumed (their records cleared), delegates brought back with
    /// their root included.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resumed: Vec<SessionId>,
    /// Mid-turn sessions that were sent the continuation turn.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub continued: Vec<SessionId>,
    /// Usage-limit sessions with a separate caller-owned send scheduled.
    /// The send uses fixed continuation text and the same stop guard.
    /// The first send is due now. Each next send is due 10 s after the
    /// previous one. The automatic retry stays unchanged. The first send to
    /// run clears the stop. Its sibling is cancelled as superseded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub queued: Vec<SessionId>,
    /// Sessions whose record was dismissed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dismissed: Vec<SessionId>,
    /// Sessions that could not be resumed or dismissed, and why (a failed
    /// resume keeps the record, with `resume_error` set).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed: Vec<ResumeRefusal>,
}

/// Payload of `stage_attachment`: uploaded bytes, stored for a message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedAttachment {
    /// Where the daemon stored them: name it in `TurnInput::attachments`.
    pub path: PathBuf,
    /// What clients show about it.
    pub attachment: Attachment,
}

/// Payload of `resume_session`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResumeOutcome {
    /// The named session after the call (`parked` if it was reopened).
    pub session: Session,
    /// The named session's live actor is saving a confirmed model choice.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub model_confirmation_pending: bool,
    /// Durable model-choice lifecycle state, if it applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_choice_state: Option<ModelChoiceState>,
    /// The exact candidate the person may reaffirm after an orphaned attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_choice_candidate: Option<fleet_core::model::ModelChoiceCandidate>,
    /// Every session this call reopened, the named one first when it was
    /// stopped. Empty when nothing was stopped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resumed: Vec<SessionId>,
    /// Descendants that still need a model choice before a prompt.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub model_held: Vec<SessionId>,
    /// Newly reopened descendants with saved choices to reaffirm.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub model_reaffirm: Vec<ResumeReaffirmation>,
    /// Stopped descendants that could not be reopened, and failed ones, which
    /// only the person resumes, one by one (tree scope only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refused: Vec<ResumeRefusal>,
}

/// The exact saved choice a reopened descendant needs the person to reaffirm.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResumeReaffirmation {
    pub session: SessionId,
    pub candidate: fleet_core::model::ModelChoiceCandidate,
}

/// The next available action for a guarded model choice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelChoiceState {
    /// The person must make a new choice.
    ChoiceRequired,
    /// A saved choice awaits the next harness open.
    Parked,
    /// The harness has not reported its result yet.
    Consuming,
    /// A refused attempt awaits restore of the saved choice.
    Restoring,
    /// The harness request exceeded its time budget and has not settled.
    TimedOut,
    /// The harness confirmed the choice; its store commit remains.
    PendingConfirmation,
    /// Recovery requires the person to reaffirm the most recent saved intent.
    Orphaned,
    /// The session is ready for a message.
    Confirmed,
}

impl ResumeOutcome {
    /// Model choice state, with a fallback for older daemons.
    #[must_use]
    pub fn effective_model_choice_state(&self) -> ModelChoiceState {
        self.model_choice_state
            .unwrap_or(match self.session.model_hold.as_deref() {
                Some(_) if self.model_confirmation_pending => ModelChoiceState::PendingConfirmation,
                Some(hold) if hold.chosen => ModelChoiceState::Parked,
                Some(_) => ModelChoiceState::ChoiceRequired,
                None => ModelChoiceState::Confirmed,
            })
    }
}

impl ModelChoiceState {
    /// Shared CLI and MCP guidance for a choice in progress.
    #[must_use]
    pub const fn guidance(self) -> &'static str {
        match self {
            Self::ChoiceRequired => "choose a model or reasoning effort before sending a message",
            Self::Parked => "the agent still needs to confirm the saved choice",
            Self::Consuming => "the agent is confirming the model choice; wait for the result",
            Self::Restoring => {
                "the model choice awaits restore; retry resume before sending a message"
            }
            Self::TimedOut => {
                "the model choice timed out; wait for the last request to settle, then reaffirm it"
            }
            Self::PendingConfirmation => {
                "the confirmed choice is being saved; wait before sending a message"
            }
            Self::Orphaned => "reaffirm the saved model choice before sending a message",
            Self::Confirmed => "the session is ready for a message",
        }
    }
}

/// A stopped session `resume_session` could not reopen, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeRefusal {
    /// The session.
    pub session: SessionId,
    /// Human-readable reason.
    pub reason: String,
}

/// Payload of `open_session`: a bounded snapshot plus the subscription that
/// continues it.
///
/// # Consistency
///
/// The subscription is registered **before** the snapshot is read, and every
/// transcript write the session actor still holds back (it coalesces them)
/// is flushed in between, so the snapshot contains every item upsert the
/// session published up to `event_seq`, and the subscription delivers every
/// event after the registration point. Events with `seq <= event_seq` may
/// therefore arrive on the subscription although the snapshot already
/// reflects them: a client drops `ItemUpserted` events of this session whose
/// `seq <= event_seq` (applying them anyway is harmless, since upserts are
/// full-entity and ordered, but may flash an older version). Nothing is
/// lost; nothing newer than the snapshot is dropped. Duplicates are therefore
/// possible (and harmless), gaps are not.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionOpened {
    /// The session row (live state if it has a running actor).
    pub session: Session,
    /// The newest items, oldest first.
    pub items: Vec<Item>,
    /// Cursor for older history (`get_transcript` with `before`); `None` when
    /// `items` reaches the start of the transcript.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
    /// The subscription that continues this snapshot.
    pub sub: SubscriptionId,
    /// Journal position when the subscription was registered.
    pub cursor: Cursor,
    /// Session event sequence number the snapshot is complete up to (0 when
    /// the session has no live actor: nothing newer can arrive).
    #[serde(default)]
    pub event_seq: u64,
    /// Approval requests the session is blocked on, oldest first (empty when
    /// it has no live actor or nothing is pending). Absent from older
    /// daemons: clients then rebuild them from the journal.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_approvals: Vec<ApprovalRequest>,
    /// What the session's harness reported it can do; `None` when the session
    /// is not live (and from older daemons).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Capabilities>,
    /// The session's skills and commands at the snapshot (the same set
    /// `get_session_commands` answers), present when the request asked for
    /// command sets (`include_commands`); later changes arrive as
    /// `session_commands` events. Absent otherwise (a client that did not ask
    /// pays for no computation and can still ask with `get_session_commands`)
    /// and from older daemons. Boxed: unboxed it makes `ServerMessage`'s `Response`
    /// variant the largest by more than clippy's margin, and every message
    /// pays for the largest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commands: Option<Box<SessionCommands>>,
}

/// Payload of `get_session_detail`: the row plus live-only facts that are
/// deliberately not part of the persisted [`Session`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionDetail {
    /// The session row (live state if it has a running actor).
    pub session: Session,
    /// Approval requests the session is blocked on, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_approvals: Vec<ApprovalRequest>,
    /// What the session's harness reported it can do; `None` when the session
    /// is not live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Capabilities>,
    /// The session's plugin selection and whether its harness has applied it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugins: Option<SessionPluginsInfo>,
    /// True while an old, potentially executing provider session is fenced.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stale_legacy_owner: bool,
    /// A temporary snapshot status while Fleet checks the fork's store receipt.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fork_commit_unconfirmed: bool,
    /// Why Fleet is refusing dispatch while it checks a checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_blocked: Option<String>,
    /// A dispatch that recovery cannot confirm reached the harness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_unconfirmed: Option<TurnId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_repair: Option<DispatchRepairResult>,
    /// The user item that started the row's last turn (`last_turn`): the id
    /// a remote controller names that turn by. Read from the store when the
    /// detail is asked for. `None` when no turn ended, when the turn's prompt
    /// was never stored, for a turn the provider started without fleet's
    /// input, when the stored id is malformed (the daemon logs it), and from a
    /// daemon that predates the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_user_item: Option<fleet_core::ItemId>,
    /// The remote client's message ID for the row's last turn (`last_turn`),
    /// when that turn came from a hosted send and its opening user item is
    /// stored (`last_turn_user_item` is `Some`). Carries an opaque message
    /// identity only: never an account, email, token, sender name, or message
    /// text. Absent for non-hosted turns and from daemons that predate the
    /// field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_hosted_message_id: Option<String>,
    /// The user item that started the turn the row's state names as running
    /// (`Running` or `AwaitingApproval`), read from the store like
    /// `last_turn_user_item`. `None` when no turn runs, when the running
    /// turn's prompt is not stored yet (it is written at a flush shortly
    /// after the start), when the stored id is malformed, and from a daemon
    /// that predates the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_turn_user_item: Option<fleet_core::ItemId>,
    /// The remote client's message ID for the running turn, when that turn
    /// came from a hosted send and its opening user item is stored
    /// (`running_turn_user_item` is `Some`). Carries an opaque message
    /// identity only: never an account, email, token, sender name, or message
    /// text. Absent for non-hosted turns and from daemons that predate the
    /// field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running_turn_hosted_message_id: Option<String>,
    /// Whether an authorized CLI read found a command that blocks automatic park.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub background_command: bool,
}

/// A repair receipt without the local principal or confirmation challenge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatchRepairResult {
    pub session: SessionId,
    pub turn: TurnId,
    pub at: fleet_core::Timestamp,
    pub state: String,
    pub parked: bool,
    pub fenced: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchRepairOutcome {
    Committed(DispatchRepairResult),
    Pending,
    NotCommitted,
}

/// One registered harness driver (`list_harnesses`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HarnessInfo {
    /// The harness family.
    pub kind: HarnessKind,
    /// Agents the driver can run (ACP: the configured agents; empty for
    /// families with a single implicit agent).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub agents: Vec<HarnessAgentInfo>,
    /// The agent used when a session names none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_agent: Option<String>,
    /// Static capabilities of the family (what the driver knows without
    /// opening a session; per-agent values are on the agents).
    pub capabilities: Capabilities,
    /// Models the family offers, default first when it names one. Empty when
    /// the driver knows none (a family with agents lists them per agent);
    /// pickers still accept any id typed in.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<ModelInfo>,
    /// Reasoning-effort levels the family accepts whatever the model, weakest
    /// first, when the set is fixed (Claude Code's `--effort`). Empty when the
    /// harness does not say (Codex and ACP list levels per model). What a
    /// picker offers for "Default" when no listed model is the default.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effort_levels: Vec<CompactString>,
}

/// One agent of a [`HarnessInfo`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HarnessAgentInfo {
    /// Additional selects for native sign-in. Empty until learned.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub select_options: Vec<SelectOptionInfo>,
    /// Agent id as used in `HarnessRef::agent`.
    pub id: String,
    /// Name for pickers.
    pub display_name: String,
    /// A known reason the agent cannot run. Older daemons omit this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    /// Identifies the built-in preset independently of its name and availability.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub antigravity_preset: Option<AntigravityPreset>,
    /// Static capabilities of this agent.
    pub capabilities: Capabilities,
    /// Models this agent advertised in a session it opened since the daemon
    /// started (empty until one has).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<ModelInfo>,
    /// Reasoning-effort levels this agent accepts whatever the model (see
    /// [`HarnessInfo::effort_levels`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effort_levels: Vec<CompactString>,
    /// Separate route catalogs, when the endpoint changes the agent's models.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routed_catalogs: Option<RoutedCatalogs>,
}

/// Endpoint-specific model and effort catalogs for one harness agent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoutedCatalogs {
    /// Whether an unlearned endpoint uses the shared model and effort lists.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub shared_models: bool,
    /// What new sessions use if no endpoint is named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_endpoint: Option<EndpointId>,
    /// Learned route catalogs. A missing route has no known models or efforts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routes: Vec<RoutedCatalog>,
}

/// What an agent offers when using one endpoint profile.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoutedCatalog {
    /// Additional selects learned for this endpoint only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub select_options: Vec<SelectOptionInfo>,
    /// Stable profile id, not a per-session route token.
    pub endpoint: EndpointId,
    /// Models and per-model efforts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<ModelInfo>,
    /// Whether a session on this route has an effort selector.
    pub reasoning_effort: bool,
}

/// One chunk of a blob (`get_blob`). Blobs served this way are UTF-8 text;
/// a chunk always ends on a character boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobChunk {
    /// The text of `[offset, offset + text.len())`.
    pub text: String,
    /// Offset the chunk starts at.
    pub offset: u64,
    /// Size of the whole blob in bytes.
    pub total: u64,
    /// Offset of the next chunk; `None` at the end of the blob.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<u64>,
}

/// Session consumption from durable turn reports, excluding inherited history.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionUsage {
    /// Strict sums. A counter is null if any recorded turn lacks that counter.
    pub total: fleet_core::usage::TokenUsage,
    /// Number of recorded turns, including turns with no usage report.
    pub recorded_turns: u64,
    /// Number of turns with a native usage report.
    pub reported_turns: u64,
    /// Bounded page in turn-id order, independent of the total's coverage.
    pub turns: Page<TurnUsage>,
}

/// One durable turn's consumption. Missing reports stay null.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnUsage {
    /// Turn identity.
    pub turn: fleet_core::TurnId,
    /// Turn start time.
    pub started_at: fleet_core::Timestamp,
    /// Turn end time, absent while running or after a crash.
    pub ended_at: Option<fleet_core::Timestamp>,
    /// How the turn ended, from its stored end; a failure message is clipped.
    /// Absent without a stored end, from an older daemon, and when only Fleet
    /// observed a `completed` end or an older turn has no native evidence for
    /// it. Absent never means "completed".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<fleet_core::event::TurnOutcome>,
    /// Native counts, model and effort for this turn.
    pub usage: Option<Box<fleet_core::usage::TokenUsage>>,
}
