//! The request catalog: one [`RequestBody`] variant per daemon method.
//!
//! Wire shape (adjacently tagged): `{"method": "list_sessions", "params": {..}}`.
//! Methods without parameters omit `params`. The doc on each variant names the
//! [`ResponseBody`](crate::ResponseBody) it is answered with.

pub use fleet_core::event::TurnInput;
pub use fleet_core::model::{SendOptions, SessionStateKind};
use std::path::PathBuf;

use compact_str::CompactString;
use fleet_core::endpoint::{EndpointProfile, SecretRef};
use fleet_core::event::Decision;
use fleet_core::group::{GroupColor, GroupPosition, TopBlock};
use fleet_core::import::{ImportItemId, ImportOptions, ImportSourceKind};
use fleet_core::mcp_servers::{McpServerConfig, McpServerName};
use fleet_core::model::HarnessRef;
use fleet_core::model::{HarnessKind, PermissionMode, ProjectSource};
use fleet_core::order::Place;
use fleet_core::plugins::{PluginPatch, PluginSelection, PluginSource, SkillRef};
use fleet_core::session_labels::SessionLabels;
use fleet_core::setting_sources::SettingSources;
use fleet_core::{
    Change, EndpointId, OperationId, ProjectId, RequestId, SessionId, Slug, TurnId,
    WorktreeGroupId, WorktreeId,
};
use serde::{Deserialize, Deserializer, Serialize};

use crate::error::ProtoError;
use crate::event::{Cursor, SubscriptionFilter, SubscriptionId};
use crate::page::PageRequest;
use crate::routing::{McpSecretSlotId, McpSecretValue};

/// Longest accepted [`RequestMeta::idempotency_key`], in bytes.
pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 128;

/// Longest accepted [`RequestMeta::trace_id`], in bytes.
pub const MAX_TRACE_ID_LEN: usize = 128;

/// Cross-cutting request metadata, kept out of [`RequestBody`] so that every
/// method gets it uniformly and the daemon can implement it once, as
/// middleware in front of dispatch, instead of once per method.
///
/// All fields are optional and the whole struct is omitted from the wire when
/// empty, so a client that sends no metadata produces the same bytes as before
/// it existed. Read-only methods ignore `idempotency_key`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RequestMeta {
    /// Makes a mutating request safe to retry. The daemon remembers the
    /// outcome of the first request with a given key (per client, for a
    /// bounded time) and answers a retry with that same outcome instead of
    /// executing it again. Meaningful for `add_project`, `remove_project`,
    /// `create_worktree`, `remove_worktree`, `create_session` and
    /// `send_turn`. At most [`MAX_IDEMPOTENCY_KEY_LEN`] bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<CompactString>,
    /// How long the client is still willing to wait, in milliseconds
    /// **relative to receipt** (a relative budget avoids clock skew). The
    /// daemon may abandon the request and answer `Timeout` once it elapses.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
    /// Opaque correlation id for tracing, propagated into daemon logs/spans.
    /// At most [`MAX_TRACE_ID_LEN`] bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<CompactString>,
    /// Accept a held reply for this send.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub hold_if_busy: bool,
    /// Explicitly hold a busy send for the next turn on any harness.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub next_turn: bool,
    /// Use this key only on the delegate send path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delegate_fallback_key: Option<CompactString>,
    /// Return a `SessionCreated` receipt from `create_session`.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub include_initial_turn: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub include_removal_warning: bool,
}

impl RequestMeta {
    /// Whether no metadata is set (such metadata is not serialized).
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.idempotency_key.is_none()
            && self.deadline_ms.is_none()
            && self.trace_id.is_none()
            && !self.hold_if_busy
            && !self.next_turn
            && self.delegate_fallback_key.is_none()
            && !self.include_initial_turn
            && !self.include_removal_warning
    }

    /// Metadata carrying only an idempotency key.
    #[must_use]
    pub fn idempotent(key: impl Into<CompactString>) -> Self {
        Self {
            idempotency_key: Some(key.into()),
            ..Self::default()
        }
    }

    /// Checks the length bounds and compatibility of send metadata.
    ///
    /// # Errors
    ///
    /// [`ProtoError`] with [`ErrorCode::InvalidRequest`](crate::ErrorCode::InvalidRequest) when a field is
    /// empty, longer than its limit, or incompatible with `next_turn`.
    pub fn validate(&self) -> Result<(), ProtoError> {
        if self.next_turn && (self.idempotency_key.is_some() || self.deadline_ms.is_some()) {
            return Err(ProtoError::invalid_request(
                "next_turn cannot be combined with an idempotency key or deadline",
            ));
        }
        for (name, value, max) in [
            (
                "idempotency_key",
                &self.idempotency_key,
                MAX_IDEMPOTENCY_KEY_LEN,
            ),
            (
                "delegate_fallback_key",
                &self.delegate_fallback_key,
                MAX_IDEMPOTENCY_KEY_LEN,
            ),
            ("trace_id", &self.trace_id, MAX_TRACE_ID_LEN),
        ] {
            if let Some(v) = value
                && (v.is_empty() || v.len() > max)
            {
                return Err(ProtoError::invalid_request(format!(
                    "meta.{name} must be 1-{max} bytes"
                )));
            }
        }
        Ok(())
    }
}

/// A client request. `id` is chosen by the client and echoed in the
/// [`Response`](crate::Response); it only needs to be unique among the
/// client's in-flight requests on this connection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Request {
    /// Correlation id.
    pub id: u64,
    /// What to do.
    pub body: RequestBody,
    /// Idempotency key, deadline and trace id; omitted when empty.
    #[serde(default, skip_serializing_if = "RequestMeta::is_empty")]
    pub meta: RequestMeta,
}

impl Request {
    /// A request with no metadata.
    #[must_use]
    pub const fn new(id: u64, body: RequestBody) -> Self {
        Self {
            id,
            body,
            meta: RequestMeta {
                idempotency_key: None,
                deadline_ms: None,
                trace_id: None,
                hold_if_busy: false,
                next_turn: false,
                delegate_fallback_key: None,
                include_initial_turn: false,
                include_removal_warning: false,
            },
        }
    }

    /// Attaches metadata.
    #[must_use]
    pub fn with_meta(mut self, meta: RequestMeta) -> Self {
        self.meta = meta;
        self
    }
}

/// Server-side filter for `list_sessions`. All set fields must match; empty
/// or `None` fields do not restrict.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionFilter {
    /// Only sessions of this project.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,
    /// Only sessions in this worktree.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree: Option<WorktreeId>,
    /// Only sessions of this harness family.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub harness: Option<HarnessKind>,
    /// Only sessions in one of these states.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub states: Vec<SessionStateKind>,
    /// Only direct children of this session.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<SessionId>,
    /// Only sessions in this delegation tree.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<SessionId>,
    /// Only sessions whose title contains this text (case-insensitive).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title_contains: Option<String>,
    /// Only top-level sessions (`parent` is none). Combined with `worktree`
    /// the listing is a worktree's tabs, ordered by `tab_order` instead of
    /// creation order.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub top_level: bool,
    /// Also list hidden (closed) sessions. Off by default: a hidden session
    /// is left out of every listing unless asked for.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub include_hidden: bool,
    /// Only sessions a daemon shutdown or crash interrupted
    /// (`Session.interrupted` is set). A daemon without the
    /// `sessions.interrupted` feature ignores it and lists everything, so a
    /// client checks the feature first.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub interrupted: bool,
    /// Only interrupted sessions whose record has this cause (implies
    /// `interrupted`). Needs the `sessions.usage_limited` feature: an older
    /// daemon ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupted_cause: Option<fleet_core::model::InterruptionCause>,
    /// Only pinned sessions (`Session.pinned`). A daemon without the `pins`
    /// feature ignores it and lists everything, so a client checks the
    /// feature first.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pinned: bool,
}

/// How far a stop or interrupt reaches in a delegation tree.
///
/// Stopping is per-session by default: a parent's children keep running.
/// A tree stop is a separate, explicit action.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopScope {
    /// Only the named session.
    #[default]
    Session,
    /// The named session and every descendant.
    Tree,
}

impl StopScope {
    /// Whether this is the default scope (omitted from the wire).
    #[must_use]
    pub const fn is_session(&self) -> bool {
        matches!(self, Self::Session)
    }
}

/// What to do when a delegated receiver needs to wait for a turn slot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendTurnIfBusy {
    /// Wait in the existing FIFO when a slot is unavailable.
    #[default]
    Queue,
    /// Refuse before queueing when a slot is unavailable.
    Reject,
}

impl SendTurnIfBusy {
    /// Whether this is the default policy (omitted from the wire).
    #[must_use]
    pub const fn is_queue(&self) -> bool {
        matches!(self, Self::Queue)
    }
}

/// Most sessions one `reorder_tabs` call may list.
pub const MAX_REORDER_TABS: usize = 1024;

/// Most paths one `attach_worktrees` call may list (a client with more sends
/// several requests).
pub const MAX_ATTACH_PATHS: usize = 256;

/// Most tail items `open_session` returns.
pub const MAX_OPEN_TAIL: u32 = 500;

/// Largest chunk one `get_blob` call returns, in bytes.
pub const MAX_BLOB_CHUNK: u32 = 64 * 1024;

/// Parameters of `create_session`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateSession {
    /// Managed MCP override, independent of plugins; absent uses project defaults.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<Vec<CompactString>>,
    /// Harness to run.
    pub harness: HarnessRef,
    /// Worktree to work in; its path becomes the cwd.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<WorktreeId>,
    /// Explicit working directory (required when no worktree is given).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
    /// Model id; `None` = harness default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<CompactString>,
    /// Reasoning effort (`low`, `high`, ...; the levels a model accepts are in
    /// `list_harnesses`); `None` = the model's default. A harness that cannot
    /// set it (`capabilities.reasoning_effort` is false) answers
    /// `Unsupported`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<CompactString>,
    /// ACP select choice or native subagent override; absent inherits the harness default.
    #[serde(
        flatten,
        deserialize_with = "fleet_core::capabilities::HarnessSelection::deserialize_flat"
    )]
    pub select: Option<Box<fleet_core::capabilities::HarnessSelection>>,
    /// Inference speed; absent = normal. Requires `session.speed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<fleet_core::SessionSpeed>,
    /// Autonomy level; `None` = daemon default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<PermissionMode>,
    /// Endpoint profile to route through; `None` = harness default auth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<EndpointId>,
    /// Display title; `None` = derived from the first prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<CompactString>,
    /// Initial session labels. Nonempty maps require `session.labels`.
    #[serde(default, skip_serializing_if = "SessionLabels::is_empty")]
    pub labels: SessionLabels,
    /// Prompt to start the first turn with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_prompt: Option<TurnInput>,
    /// Do not apply the harness's default endpoint / account proxy
    /// (`[claude] account_proxy`, `[codex] endpoint`, ...): the session uses
    /// the harness's own authentication. Ignored when `endpoint` is set.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_endpoint: bool,
    /// Plugins to enable for the session. `None` = the project's default
    /// selection (its enabled plugins *and* its disabled skills); `Some`
    /// replaces the default plugin list (`Some(vec![])` = none) and the
    /// project's disabled-skill choices with `disabled_skills` alone.
    /// This list does not grant or remove extension consent. The daemon copies
    /// current project approvals at admission. An unselected plugin stays inactive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugins: Option<Vec<CompactString>>,
    /// Skills (`plugin:skill`) to switch off on top of the plugin list, for
    /// plugins that are enabled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_skills: Vec<SkillRef>,
}

/// Deserializes an optional [`Slug`], checking slug syntax: `Slug`'s own
/// `TryFrom` accepts syntax-valid stored slugs, while new worktree inserts
/// apply platform reserved-name checks in the daemon.
fn optional_valid_slug<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Slug>, D::Error> {
    let raw: Option<CompactString> = Option::deserialize(d)?;
    raw.map(|s| Slug::try_from(s).map_err(serde::de::Error::custom))
        .transpose()
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct CallSessionMcpTool {
    pub server: McpServerName,
    pub tool: String,
    #[serde(deserialize_with = "object_arguments")]
    pub arguments: serde_json::Map<String, serde_json::Value>,
}

fn object_arguments<'de, D: Deserializer<'de>>(
    input: D,
) -> Result<serde_json::Map<String, serde_json::Value>, D::Error> {
    let serde_json::Value::Object(arguments) = serde_json::Value::deserialize(input)? else {
        return Err(serde::de::Error::custom("expected a JSON object"));
    };
    Ok(arguments)
}

impl std::fmt::Debug for CallSessionMcpTool {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("CallSessionMcpTool(<redacted>)")
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunExtension {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionId>,
    pub action: ExtensionAction,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExtensionAction {
    List,
    Panel {
        extension: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tab: Option<String>,
    },
    Press {
        extension: String,
        tab: String,
        handle: u32,
        version: String,
    },
    Tools {
        extension: String,
    },
    Call {
        extension: String,
        tool: String,
        #[serde(deserialize_with = "object_arguments")]
        arguments: serde_json::Map<String, serde_json::Value>,
    },
}

impl std::fmt::Debug for RunExtension {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RunExtension(<redacted>)")
    }
}

impl std::fmt::Debug for ExtensionAction {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ExtensionAction(<redacted>)")
    }
}

pub(crate) fn decode_extension<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    input: D,
) -> Result<T, D::Error> {
    T::deserialize(input).map_err(|_| serde::de::Error::custom("invalid extension payload"))
}

/// A daemon job belongs to one session, not its harness process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BackgroundAction {
    Start { argv: Vec<String> },
    Get { id: String },
    List,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum BackgroundCommand {
    Start {
        argv: Vec<String>,
        cwd: PathBuf,
        path: Option<String>,
        timeout: Option<std::time::Duration>,
    },
    Get(String),
    Stop(String),
}

impl std::fmt::Debug for BackgroundCommand {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("BackgroundCommand(<redacted>)")
    }
}

/// Every method a client can call.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "method", content = "params", rename_all = "snake_case")]
pub enum RequestBody {
    /// Answered with `BackgroundJob` or `BackgroundJobs` for a list.
    BackgroundJob {
        session: SessionId,
        action: BackgroundAction,
    },
    /// A job of the calling session. Answered with `BackgroundJob`.
    BackgroundCommand(BackgroundCommand),
    // -- daemon ------------------------------------------------------------
    /// Liveness probe. Answered with `Pong`.
    Ping,
    /// Daemon identity and counters. Answered with `DaemonStatus`.
    DaemonStatus,
    /// Graceful daemon shutdown. Answered with `Ok` before the daemon exits.
    Shutdown,
    /// Start receiving events. Answered with `Subscribed`; events follow as
    /// `ServerMessage::Event`. With `after`, the journal is replayed from that
    /// cursor (or `SnapshotRequired` is sent if it is no longer retained).
    Subscribe {
        /// Which events to deliver.
        filter: SubscriptionFilter,
        /// Resume position from an earlier subscription.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<Cursor>,
    },
    /// Stop a subscription. Answered with `Ok`.
    Unsubscribe {
        /// Subscription to cancel.
        sub: SubscriptionId,
    },

    // -- projects ----------------------------------------------------------
    /// Answered with `Projects`.
    ListProjects {
        /// Page to return.
        #[serde(default)]
        page: PageRequest,
    },
    /// Registers a repository and creates its mirror. Answered with `Project`.
    /// Nothing is scanned for existing worktrees: that is the explicit
    /// `discover_worktrees` request. (Daemons before that change answered with
    /// `ProjectAdded`, which clients still accept.)
    ///
    /// By default the answer comes once the mirror exists (the project is
    /// `ready`). With `background` it comes at once, with the project in
    /// state `preparing`; the mirror is created afterwards, announced by
    /// `project_upserted` events (`ready`, or `failed` with the reason, which
    /// `retry_project` tries again). A daemon that predates `background`
    /// ignores it and answers once the mirror exists, so a client handles
    /// either answer.
    AddProject {
        /// Display name; `None` = derived from the source.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<CompactString>,
        /// Where the repository comes from.
        source: ProjectSource,
        /// Default branch; `None` = detected from the source.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default_branch: Option<CompactString>,
        /// Answer as soon as the project is registered and create the mirror
        /// afterwards.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        background: bool,
        /// A local clone of the same repository to build the mirror from
        /// instead of downloading it: an absolute path, outside fleet's own
        /// data directory, whose `origin` is the `source` URL (or that has
        /// the remote's `HEAD` commit). Its objects are hard-linked (copied
        /// across file systems) and its upstream branches become the mirror's;
        /// the repository itself is only read. It becomes the project's
        /// `local_repo`. A seed that cannot be used (missing, corrupt, another
        /// repository) is not an error: the mirror is cloned from the URL and
        /// the project's `preparing` state carries a `note` saying so. Only
        /// for a `Remote` source. A daemon without the
        /// `add_project.seed_from` manifest feature ignores the field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seed_from: Option<PathBuf>,
    },
    /// Tries again to create the mirror of a project whose preparation
    /// `failed`. Answered with `Project` (state `preparing`) at once; the
    /// outcome arrives as `project_upserted` events. A project that is not
    /// `failed` answers `Conflict`.
    RetryProject {
        /// The failed project.
        id: ProjectId,
        /// Replaces the project's default branch before trying again (an
        /// empty string = detect it from the repository). For a project that
        /// failed because the branch it was added with does not exist. A
        /// daemon without the `retry_project.default_branch` manifest feature
        /// ignores the field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        default_branch: Option<CompactString>,
    },
    /// Answered with `Ok`. `Conflict` with `ProtoError::local_work` when the
    /// project's mirror has work that no known remote branch has.
    RemoveProject {
        /// Project to remove.
        id: ProjectId,
        /// Remove it with that work. Only the person's is honoured. Requires
        /// the manifest feature `remove_project.force`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        force: bool,
    },
    /// Updates a project's source or local checkout. Without `source`, sets
    /// (`Some`) or clears (`None`) the local repository. With `source`, an
    /// omitted checkout is kept. Answered with `Project`.
    UpdateProject {
        /// Project to update.
        id: ProjectId,
        /// Switch to a git URL, preserving worktrees and settings. With a
        /// source, an omitted `local_repo` is kept.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
        /// Person-only opt-in to a `source` URL with no shared history. Does
        /// not rebase or merge worktree branches. Requires the manifest
        /// feature `update_project.allow_unrelated_history`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        allow_unrelated_history: bool,
        /// The user's checkout; must belong to the project's repository.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        local_repo: Option<PathBuf>,
        /// Replace the project's worktree-reuse policy; absent = keep it.
        /// Manifest-gated (`worktree.reuse`): an older daemon ignores it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reuse: Option<fleet_core::model::WorktreeReuse>,
    },

    // -- worktrees ---------------------------------------------------------
    /// Answered with `Worktrees`.
    ListWorktrees {
        /// Restrict to one project.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<ProjectId>,
        /// Page to return.
        #[serde(default)]
        page: PageRequest,
        /// Only pinned worktrees (`Worktree.pinned`), in the same order. A
        /// daemon without the `pins` feature ignores it and lists
        /// everything, so a client checks the feature first.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        pinned: bool,
    },
    /// Answered with `Worktree` once the row exists (state `Creating`); the
    /// checkout completes asynchronously and is announced by events.
    CreateWorktree {
        /// Owning project.
        project: ProjectId,
        /// Slug; `None` = generated.
        #[serde(
            default,
            deserialize_with = "optional_valid_slug",
            skip_serializing_if = "Option::is_none"
        )]
        slug: Option<Slug>,
        /// Ref to branch from; `None` = project default branch.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base_ref: Option<CompactString>,
        /// Branch name; `None` = derived from the slug.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch: Option<CompactString>,
        /// Group to put the new worktree in: a group id or a label in the
        /// project, created when no group has that label (`worktree.groups`;
        /// a client refuses to send it to a daemon without the feature, which
        /// would ignore it).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        group: Option<String>,
    },
    /// Marks a fleet-owned `Ready` worktree as finished, so its checkout and
    /// warm build output can be reused by the next task (`recyclable`), or
    /// clears the mark. Answered with `Worktree`. Without `force` it is
    /// refused while sessions hold the worktree or it has uncommitted work;
    /// with `force` its sessions are stopped first. Manifest-gated
    /// (`worktree.reuse`).
    RecycleWorktree {
        /// Worktree to mark.
        id: WorktreeId,
        /// `true` marks it recyclable, `false` clears the mark.
        #[serde(default = "yes", skip_serializing_if = "is_yes")]
        recyclable: bool,
        /// Stop its sessions and discard uncommitted work.
        #[serde(default)]
        force: bool,
    },
    /// Takes over a recyclable worktree's checkout for a new task: the old
    /// row is retired and a new one (new id, branch and base, same path and
    /// slug) is answered with `Worktree` once the checkout is reset and
    /// `Ready`. Manifest-gated (`worktree.reuse`).
    ReuseWorktree {
        /// Project to reuse a worktree of.
        project: ProjectId,
        /// This worktree; absent = the most recently recycled one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worktree: Option<WorktreeId>,
        /// Ref to branch from; `None` = project default branch.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base_ref: Option<CompactString>,
        /// New branch name; `None` = `fleet/<generated name>`. Must not exist.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch: Option<CompactString>,
        /// Label of the new task's worktree; the old label is dropped.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        /// With no worktree named and none recyclable, create a new one
        /// instead of answering `NotFound`.
        #[serde(default)]
        create_if_none: bool,
        /// A named worktree that is not recyclable is taken even with
        /// uncommitted work (its sessions must be stopped either way).
        #[serde(default)]
        force: bool,
    },
    /// What fleet's own worktrees are doing (live, recyclable, surplus,
    /// busy, failed), for an external build-output pruner. Answered with
    /// `WorktreeHints`, unpaged. Manifest-gated (`worktree.reuse`).
    WorktreeHints {
        /// Only this project's worktrees (the answer then says nothing about
        /// directories of other projects).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<ProjectId>,
    },
    /// Returns `Ok` or, with `meta.include_removal_warning`, `RemovalWarning` on incomplete
    /// cleanup or when programs still work in the folder.
    RemoveWorktree {
        /// Worktree to remove.
        id: WorktreeId,
        /// Remove even with uncommitted changes or live sessions.
        #[serde(default)]
        force: bool,
    },
    /// Re-scan git status now. Answered with `Ok`; results arrive as
    /// `WorktreeStatus` events.
    RefreshWorktreeStatus {
        /// Worktrees to refresh.
        ids: Vec<WorktreeId>,
    },
    /// Scans the project's local repository for worktrees that could be
    /// attached (`git worktree list`), flagging those already tracked. This is
    /// the only thing that ever scans: the daemon runs it on request, never as
    /// a side effect of adding a project or starting up. Answered with
    /// `WorktreeCandidates`.
    DiscoverWorktrees {
        /// Project whose `local_repo` is inspected.
        project: ProjectId,
    },
    /// Attaches an existing worktree of the user's repository to a project
    /// (idempotent per canonical path). Answered with `Worktree`.
    AttachWorktree {
        /// Owning project.
        project: ProjectId,
        /// Checkout directory (root of the worktree).
        path: PathBuf,
        /// Slug; `None` = derived from the directory name.
        #[serde(
            default,
            deserialize_with = "optional_valid_slug",
            skip_serializing_if = "Option::is_none"
        )]
        slug: Option<Slug>,
    },
    /// Attaches several existing worktrees of the user's repository to a
    /// project in one request (what a client does with the results of
    /// `discover_worktrees`). Each path is judged on its own, by the rules of
    /// `attach_worktree`, and reported in the same order: one bad path never
    /// fails the others. At most [`MAX_ATTACH_PATHS`] paths (`InvalidRequest`
    /// beyond that); an unknown project fails the whole request. Answered with
    /// `WorktreesAttached`.
    AttachWorktrees {
        /// Owning project.
        project: ProjectId,
        /// Checkout directories (roots of the worktrees).
        paths: Vec<PathBuf>,
    },
    /// Stops tracking an attached worktree; the checkout and the user's
    /// repository are never touched. Answered with `Ok`.
    DetachWorktree {
        /// Worktree to detach.
        id: WorktreeId,
        /// Stop live sessions in it instead of refusing.
        #[serde(default)]
        force: bool,
    },

    // -- sessions ----------------------------------------------------------
    /// Call an available Fleet tool as the authenticated local session.
    RunTool {
        name: String,
        args: serde_json::Value,
    },
    RunExtension(#[serde(deserialize_with = "decode_extension")] RunExtension),
    /// Lists managed MCP servers permitted to the authenticated Claude session.
    ListSessionMcpServers,
    CallSessionMcpTool(#[serde(deserialize_with = "crate::decode_mcp_payload")] CallSessionMcpTool),
    GithubPrView {
        repo: String,
        number: i32,
        fields: Vec<String>,
    },
    /// Answered with `Sessions`.
    ListSessions {
        /// Server-side filter.
        #[serde(default)]
        filter: SessionFilter,
        /// Page to return.
        #[serde(default)]
        page: PageRequest,
    },
    /// Durable session totals and a bounded page of turn usage.
    GetSessionUsage {
        /// Session to fetch.
        session: SessionId,
        /// Turns in start order.
        #[serde(default)]
        page: PageRequest,
    },
    /// Answered with `Session`.
    GetSession {
        /// Session to fetch.
        id: SessionId,
    },
    /// Answered with `Session`, or `SessionCreated` with `meta.include_initial_turn`.
    CreateSession(CreateSession),
    /// Creates a session and returns the result of submitting its initial prompt.
    CreateSessionWithTurn(CreateSession),
    /// Create with a live subscription to the new session. Does not take an idempotency key.
    CreateSessionWithTurnAndSubscribe(CreateSession),
    /// Starts a turn. Answered with `TurnStarted`. Files named in
    /// `input.attachments` are checked and copied first (see
    /// `fleet_core::attachment`); one that cannot be attached fails the whole
    /// request with `InvalidRequest` and the reason, and nothing is sent. A
    /// client checks the `turn.attachments` feature before attaching.
    SendTurn {
        /// Target session.
        session: SessionId,
        /// User input.
        input: TurnInput,
        /// Conditional and mid-turn delivery (requires `send_turn.options`).
        #[serde(flatten)]
        options: SendOptions,
        /// Slot admission policy for a waiting delegated receiver.
        #[serde(default, skip_serializing_if = "SendTurnIfBusy::is_queue")]
        if_busy: SendTurnIfBusy,
        /// A short name the sending program gives itself, shown as "Sent from
        /// <label>" (`fleet session send --source`). Display text only: the
        /// daemon cleans it (`fleet_core::source::clean_label`) and decides
        /// nothing from it. An older daemon ignores it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_label: Option<CompactString>,
    },
    /// Injects input into the running turn. Answered with `Ok`.
    Steer {
        /// Target session.
        session: SessionId,
        /// User input.
        input: TurnInput,
        /// As for `SendTurn`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_label: Option<CompactString>,
    },
    /// Interrupts the running turn. Answered with `Ok`. With
    /// [`StopScope::Tree`] every busy descendant is interrupted too (and told
    /// so with an `ancestor_interrupted` notice); the default only touches
    /// `session`.
    Interrupt {
        /// Target session.
        session: SessionId,
        /// How far the interrupt reaches.
        #[serde(default, skip_serializing_if = "StopScope::is_session")]
        scope: StopScope,
    },
    /// Answers a pending approval. Answered with `Ok`.
    RespondApproval {
        /// Session that asked.
        session: SessionId,
        /// The approval request.
        request: RequestId,
        /// The decision.
        decision: Decision,
    },
    /// Withdraws an unanswered plan without opening a session. Person only.
    DismissPlan {
        /// The session keeping the plan.
        session: SessionId,
        /// The exact proposal to withdraw.
        request: RequestId,
    },
    /// Releases the harness process, keeping the session resumable. `Ok`.
    ParkSession {
        /// Session to park.
        id: SessionId,
    },
    /// Ends the session. Answered with `Ok`. With [`StopScope::Tree`] every
    /// descendant is stopped too (each is told with an `ancestor_stopped`
    /// notice first); the default never touches children.
    StopSession {
        /// Session to stop.
        id: SessionId,
        /// How far the stop reaches.
        #[serde(default, skip_serializing_if = "StopScope::is_session")]
        scope: StopScope,
    },
    /// Answered with `Transcript`. Without `before` the transcript is paged
    /// forward from the start (`page.after`); with `before` it is paged
    /// backward, newest to oldest: the page holds the newest `page.limit`
    /// items older than the cursor (the cursor is the previous page's `next`;
    /// an empty string starts at the newest item), ascending within the page,
    /// and `next` is the cursor for the next older page. Large items make a
    /// page shorter than `page.limit`: only an absent `next` ends the history.
    GetTranscript {
        /// Session whose items to read.
        session: SessionId,
        /// Page to return.
        #[serde(default)]
        page: PageRequest,
        /// Backward paging position (see above).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before: Option<String>,
    },
    /// Renames, hides/unhides, reorders or pins/unpins one session. Answered
    /// with `Session`.
    /// Hiding a live session stops it first (`StopSession`, scope `Session`)
    /// and hides it only once that succeeded; un-hiding does not restart it.
    /// A hidden session answers `send_turn` and `steer` with `Conflict`
    /// (reopen it first). An edit of a session that is starting or ending
    /// waits for that (up to 30 s) instead of failing.
    UpdateSession {
        /// Session to change.
        id: SessionId,
        /// New title.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<CompactString>,
        /// Close (`true`) or reopen (`false`) the tab.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hidden: Option<bool>,
        /// New position among the worktree's tabs.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tab_order: Option<i64>,
        /// Pin (`true`) or unpin (`false`) the session; absent = keep.
        /// Setting the current value changes nothing and sends no event.
        /// Needs the `pins` feature: an older daemon ignores it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pinned: Option<bool>,
        /// Turn Focus Mode on or off (`Session.focus`). Turning it on is
        /// refused with `Unsupported` for a session that cannot use
        /// `fleet_send_focused_response`. An older daemon ignores the field:
        /// check [`feature::SESSION_FOCUS`].
        ///
        /// [`feature::SESSION_FOCUS`]: crate::handshake::feature::SESSION_FOCUS
        #[serde(default, skip_serializing_if = "Option::is_none")]
        focus: Option<bool>,
    },
    /// Changes a session's model, reasoning effort and/or permission mode.
    /// `model` and `reasoning_effort` are each left alone when absent, set to
    /// a value, or reset to the harness / model default with `null`. The
    /// change is stored at once (answered with the updated `Session`).
    ///
    /// A model or effort reaches the harness before the **next** turn: a
    /// running turn is never touched. A harness that cannot switch in place
    /// is parked and resumed with the new values; one that cannot do either
    /// (`capabilities.reasoning_effort` false) answers `Unsupported` for the
    /// effort. Names a model only the session's harness knows are not
    /// validated here: the harness reports one it rejects.
    ///
    /// A `permission_mode` (absent = keep) is applied to a live harness at
    /// once, even mid-turn, when it can switch in place; otherwise (e.g.
    /// full access on a session not launched in it) the session is parked
    /// and resumed in the new mode before its next turn. A mode the harness
    /// does not offer (`capabilities.permission_modes`), or one above a
    /// delegated session's parent, is refused. An older daemon ignores the
    /// field: check [`feature::SESSION_SETTINGS_PERMISSION_MODE`].
    ///
    /// [`feature::SESSION_SETTINGS_PERMISSION_MODE`]: crate::handshake::feature::SESSION_SETTINGS_PERMISSION_MODE
    UpdateSessionSettings {
        /// Session to change.
        id: SessionId,
        /// New model.
        #[serde(default, skip_serializing_if = "Change::is_keep")]
        model: Change<CompactString>,
        /// New reasoning effort.
        #[serde(default, skip_serializing_if = "Change::is_keep")]
        reasoning_effort: Change<CompactString>,
        /// New permission mode.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        permission_mode: Option<PermissionMode>,
        /// New inference speed, applied with the next message; absent = keep.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        speed: Option<fleet_core::SessionSpeed>,
        /// Queue or cancel a harness handoff; absent = keep. With `queue`,
        /// `model` and `reasoning_effort` are for the new harness. An older
        /// daemon ignores the field: check [`feature::SESSION_HANDOFF`].
        ///
        /// [`feature::SESSION_HANDOFF`]: crate::handshake::feature::SESSION_HANDOFF
        #[serde(default, skip_serializing_if = "Option::is_none")]
        handoff: Option<HandoffChange>,
    },
    /// Save an orphaned model choice for the next open. Only a person may do
    /// this, and only for the revision that resume reports. Answered with `Session`.
    ReaffirmModelChoice {
        /// Session whose saved choice to reaffirm.
        id: SessionId,
        /// Exact intent revision displayed by resume.
        revision: RequestId,
    },
    /// Confirms an unambiguous saved ACP binding. Only the daemon's person
    /// may call this. Answered with `Session`; no attachment is opened.
    RepairAcpBinding {
        /// Saved session to repair.
        id: SessionId,
    },
    /// Inspect or recheck ACP fences. Only the verified local owner may call it.
    AcpFences {
        /// Continue an attempt-ordered page. Omit for the first page.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<OperationId>,
        /// Recheck one exact rowless close or provably unsent fork discard.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry: Option<OperationId>,
    },
    /// Selects the authentication for an existing conversation. `null`
    /// explicitly selects native harness authentication, bypassing defaults.
    /// A live session must be idle, resumable and parkable; it is left
    /// parked and resumes the same conversation on its next message.
    /// Answered with `Session`. Check `session.endpoint` before offering it.
    UpdateSessionEndpoint {
        /// Session whose authentication to change.
        id: SessionId,
        /// Explicit profile, or `null` for native authentication.
        #[serde(deserialize_with = "Option::deserialize")]
        endpoint: Option<EndpointId>,
    },
    /// Sets the tab order of a worktree: the listed top-level sessions get
    /// `tab_order` `0..n` in the order given; unlisted tabs keep theirs (and
    /// sort after). Every listed session must be a top-level session of
    /// `worktree`, with no duplicates, at most [`MAX_REORDER_TABS`].
    /// Reorders of one worktree are serialized and every listed session is
    /// validated before any is written. Answered with `Ok`.
    ReorderTabs {
        /// The worktree whose tabs are ordered.
        worktree: WorktreeId,
        /// Tabs in their new order.
        sessions: Vec<SessionId>,
    },
    /// Moves a project to just before or after `anchor` in the user's
    /// project order (`fleet_core::order`). Writes the moved project's
    /// `rank` (rarely, a rebalance re-ranks the other projects too), and
    /// announces every changed row with `project_upserted`. A move to where
    /// it already is changes nothing. Answered with `Ok`; gated by
    /// `feature::REORDER`.
    MoveProject {
        /// Project to move.
        project: ProjectId,
        /// The project it lands next to.
        anchor: ProjectId,
        /// Which side of `anchor`.
        place: Place,
    },
    /// Moves a worktree next to `anchor` among its project's worktrees, like
    /// `MoveProject` (`worktree_upserted`). `anchor` must be a worktree of
    /// the same project: a worktree never changes project.
    MoveWorktree {
        /// Worktree to move.
        worktree: WorktreeId,
        /// The worktree it lands next to.
        anchor: WorktreeId,
        /// Which side of `anchor`.
        place: Place,
    },
    /// Moves a session next to `anchor` among its siblings by rewriting its
    /// `tab_order` (`session_upserted`). Siblings are the top-level sessions
    /// of the same worktree, or the delegates of the same parent: a session
    /// never changes worktree or parent. Its delegates keep their parent and
    /// order, so the whole subtree moves with it.
    MoveSession {
        /// Session to move.
        session: SessionId,
        /// The sibling it lands next to.
        anchor: SessionId,
        /// Which side of `anchor`.
        place: Place,
    },
    /// Opens a session for viewing: a bounded snapshot (the session row and
    /// its newest `tail` items) plus a live subscription that is consistent
    /// with it. Connection-level (it creates a subscription). Answered with
    /// `SessionOpened`; events follow as for `subscribe`.
    OpenSession {
        /// Session to open.
        session: SessionId,
        /// Newest items to return (at most [`MAX_OPEN_TAIL`]); large items make
        /// them fewer.
        tail: u32,
        /// Whether streaming deltas are wanted on the subscription.
        #[serde(default)]
        include_deltas: bool,
        /// Whether `session_commands` events are wanted on the subscription
        /// (the answer carries the current set either way).
        #[serde(default)]
        include_commands: bool,
    },
    /// The delegations `parent` started, in creation order: queued, running
    /// and settled, with phase, generation, result excerpts and whether the
    /// parent has been told. Answered with `Delegations`. Changes are
    /// announced by `delegation_upserted` events.
    ListDelegations {
        /// The delegating session.
        parent: SessionId,
        /// Page to return.
        #[serde(default)]
        page: PageRequest,
    },
    /// Delivery outcomes for a parent's exact child generations; does not
    /// accept a report or change its wake. Answered with `DelegationDelivery`.
    ListDelegationDelivery {
        parent: SessionId,
        #[serde(default)]
        page: PageRequest,
    },
    /// Every delegation waiting for admission right now (its `waiting_on`
    /// is set: a slot of its tree, or a live session of the daemon), across
    /// the daemon, ordered by child id, and every one that shows no sign of
    /// work (its `silent` is set). For a client that shows queued delegates,
    /// most of which have no session row yet, and silent ones: read once on
    /// connect, then follow `delegation_upserted`. Answered with
    /// `Delegations`. Served by daemons that advertise
    /// `delegation.waiting_on`.
    ListQueuedDelegations {
        /// Page to return.
        #[serde(default)]
        page: PageRequest,
    },
    /// Reads part of a content-addressed blob (a tool output that was too
    /// large to keep inline). Answered with `Blob`.
    GetBlob {
        /// Blob reference as found on the item (`sha256:<hex>`).
        blob: String,
        /// Byte offset to start at (`next` of the previous chunk).
        #[serde(default)]
        offset: u64,
        /// Most bytes wanted (clamped to [`MAX_BLOB_CHUNK`]); 0 = the maximum.
        #[serde(default)]
        limit: u32,
    },
    /// Like `get_session`, plus what only a live session knows: its pending
    /// approval requests and the capabilities its harness reported. Answered
    /// with `SessionDetail`.
    GetSessionDetail {
        /// Session to fetch.
        id: SessionId,
    },
    /// The registered harness drivers with their agents and static
    /// capabilities, so a client can offer agents nobody has used yet.
    /// Answered with `Harnesses`.
    ListHarnesses,

    // -- plugins -----------------------------------------------------------
    /// Every plugin in the catalog with its inventory (skills, commands,
    /// agents, MCP servers). Answered with `Plugins`.
    ListPlugins,
    ListExtensionApprovals {
        after: Option<fleet_core::plugins::ApprovalCursor>,
    },
    EditExtensionApproval {
        key: fleet_core::plugins::ApprovalKey,
        action: fleet_core::plugins::ApprovalAction,
    },
    /// Ingests a plugin (Claude, Codex, agent-plugins source or Antigravity)
    /// from a directory or a git URL into the content-addressed store and
    /// the catalog. Adding a plugin that is already in the catalog (same
    /// name) replaces it; sessions pick the new content up at their next
    /// turn. Answered with `Plugin`.
    AddPlugin {
        /// Where to read it from.
        source: PluginSource,
    },
    /// Removes a plugin from the catalog and from every stored selection.
    /// Live sessions keep running with the roots they already loaded until
    /// their next turn. Answered with `Ok`.
    RemovePlugin {
        /// Plugin name.
        name: CompactString,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        delete_lists: bool,
    },
    /// Ingests every plugin of a marketplace repository (agent-plugins
    /// `plugins/*`, or a Claude/Codex marketplace's plugin directories), or
    /// only those named in `only`. Answered with `Plugins` (the plugins it
    /// added).
    AddMarketplace {
        /// Where to read it from.
        source: PluginSource,
        /// Manifest names of the plugins to add; empty adds every plugin the
        /// source holds. A name the source does not hold is an
        /// `InvalidRequest` and nothing is added. Daemons that list
        /// `preview_marketplace` in their manifest honour it; older ones
        /// ignore it and add everything, so clients send a non-empty `only`
        /// only to a daemon that lists that method.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        only: Vec<CompactString>,
    },
    /// Reads a marketplace source and reports the plugins `add_marketplace`
    /// would add, without storing anything or touching the catalog: each
    /// plugin's inventory and whether adding it is new, a no-op or a
    /// replacement, and the directories that looked like plugins but could
    /// not be read. A git source is cloned into a scratch directory that is
    /// removed afterwards. Answered with `MarketplacePreview`.
    PreviewMarketplace {
        /// Where to read it from.
        source: PluginSource,
    },
    /// Re-reads a catalog plugin from the source it was added from (a
    /// folder is read again, a git repository is cloned again) and replaces
    /// the entry. The source must still provide a plugin of the same name.
    /// Sessions that enabled the plugin pick up changed content at their
    /// next turn. Answered with `PluginUpdated`.
    UpdatePlugin {
        /// Plugin name.
        name: CompactString,
    },
    /// Where each catalog plugin is selected: the projects whose default
    /// enables it and the sessions that enable it (counts exact, ids
    /// bounded). Only plugins that are selected somewhere are listed.
    /// Answered with `PluginUsage`.
    ListPluginUsage,
    /// Where one managed MCP server is enabled. Answered with `McpServerUsage`.
    ListMcpServerUsage {
        /// Catalog name.
        name: fleet_core::mcp_servers::McpServerName,
    },
    /// A session's plugin selection and whether its harness has applied it.
    /// Answered with `SessionPlugins`.
    GetSessionPlugins {
        /// The session.
        session: SessionId,
    },
    /// A session's skills and commands (what the composer's `/` menu lists),
    /// as its harness reported them with the session's plugin selection laid
    /// over. Answered with `SessionCommands`; `open_session` carries the same
    /// set, and `session_commands` events announce changes to subscriptions
    /// that asked for them.
    GetSessionCommands {
        /// The session.
        session: SessionId,
    },
    /// Replaces a session's selection. Applied at the next turn boundary: a
    /// running turn is never touched. Answered with `SessionPlugins`;
    /// changes are announced by `session_plugins` events.
    /// Replacement always preserves extension approvals, including stale ones.
    SetSessionPlugins {
        /// Absent preserves stored managed server choices; present replaces them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mcp_servers: Option<Vec<CompactString>>,
        /// The session.
        session: SessionId,
        /// Plugins to enable.
        enabled_plugins: Vec<CompactString>,
        /// Skills to switch off.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        disabled_skills: Vec<SkillRef>,
    },
    /// Changes a session's selection incrementally (the convenience toggles:
    /// enable/disable a plugin, enable/disable one skill). Same semantics as
    /// `set_session_plugins`; answered with `SessionPlugins`.
    /// A nonempty `patch.extensions` requires the person and `extensions.consent`.
    UpdateSessionPlugins {
        /// The session.
        session: SessionId,
        /// What to change.
        patch: PluginPatch,
    },
    /// A project's default selection (what new sessions start with).
    /// Answered with `ProjectPlugins`.
    GetProjectPlugins {
        /// The project.
        project: ProjectId,
    },
    /// Replaces a project's default selection. Existing sessions are not
    /// touched. Answered with `ProjectPlugins`.
    /// The daemon ignores `selection.extensions` and preserves stored approvals.
    SetProjectPlugins {
        /// Absent preserves stored managed server choices; present replaces them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mcp_servers: Option<Vec<CompactString>>,
        /// The project.
        project: ProjectId,
        /// The new default.
        #[serde(deserialize_with = "PluginSelection::deserialize_request")]
        selection: PluginSelection,
    },
    /// Changes a project's default selection incrementally. Answered with
    /// `ProjectPlugins`.
    /// Use `patch.extensions` with `extensions.consent` to change future approvals.
    UpdateProjectPlugins {
        /// The project.
        project: ProjectId,
        /// What to change.
        patch: PluginPatch,
    },

    // -- endpoint profiles -------------------------------------------------
    /// Every endpoint profile (stored and from `config.toml`). Answered with
    /// `Endpoints`.
    ListEndpoints,
    /// Creates a profile, or updates the stored profile with the same id.
    /// Validates the URL, the wire API, the auth and its secret reference
    /// syntax; names are unique. Profiles declared in `config.toml` cannot be
    /// replaced. Applies to sessions created afterwards. Answered with
    /// `Endpoint`.
    PutEndpoint {
        /// The profile.
        profile: EndpointProfile,
    },
    /// Deletes a stored profile. Answered with `Ok`.
    RemoveEndpoint {
        /// Profile to delete.
        id: EndpointId,
    },
    /// Sends one cheap request (`GET /v1/models`) through the profile's
    /// resolved route and reports the status. Answered with `EndpointTest`.
    TestEndpoint {
        /// Profile to test.
        id: EndpointId,
    },
    /// Live statistics of the gateway route of a session that is routed
    /// through one. Answered with `SessionRoute` (`None` when the session has
    /// no live route).
    GetSessionRoute {
        /// The session.
        id: SessionId,
    },

    // -- import --------------------------------------------------------------
    /// Looks for other tools' data on this machine (the standard locations,
    /// plus `extra_roots`): which data roots exist and roughly what each holds.
    /// Reads only a few index files; nothing is imported. Answered with
    /// `ImportInstalls`.
    DetectImports {
        /// Restrict to one source; `None` = every source this daemon knows.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<ImportSourceKind>,
        /// Absolute paths to inspect in addition to the standard locations
        /// (`fleet import canopy --home PATH`).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        extra_roots: Vec<PathBuf>,
    },
    /// Reads one data root into a plan: every importable item with what fleet
    /// already has for it. Read-only on the source and on fleet. Answered with
    /// `ImportPlan`.
    ScanImport {
        /// The tool.
        source: ImportSourceKind,
        /// Absolute path of the data root (from `detect_imports`).
        root: PathBuf,
    },
    /// Imports the named items of a root. Each item succeeds or fails on its
    /// own (a failure never stops the others) and applying twice changes
    /// nothing the second time. The items are looked up again in the source,
    /// so a client names ids from an earlier plan, not data. Answered with
    /// `ImportReport`, one result per id in request order; at most
    /// [`MAX_IMPORT_ITEMS`](fleet_core::import::MAX_IMPORT_ITEMS) ids.
    ApplyImport {
        /// The tool.
        source: ImportSourceKind,
        /// Absolute path of the data root.
        root: PathBuf,
        /// Items to import.
        items: Vec<ImportItemId>,
        /// Switches.
        #[serde(default)]
        options: ImportOptions,
    },
    /// Brings a `stopped` (or `parked`) session back: its harness is started
    /// on the native conversation and the session ends `idle`, without a turn.
    /// Only a session whose harness can resume and that has a native id
    /// qualifies; any other is refused with `Unsupported` and the reason. A
    /// live session is left as it is. What the session's delegates reported
    /// while it was stopped waits for its next turn from a person. With
    /// [`StopScope::Tree`] the stopped descendants are reopened too, as
    /// `parked` (each starts on its first message); those that cannot be are
    /// listed in the answer, not failed. Answered with `Resumed`.
    /// Manifest-gated: a daemon from before the method answers `Unsupported`,
    /// and a client checks the `Welcome` manifest first.
    ///
    /// `send_turn` from a person does the same for a stopped session that
    /// qualifies and runs the message as the turn.
    ResumeSession {
        /// Session to reopen.
        id: SessionId,
        /// How far the resume reaches.
        #[serde(default, skip_serializing_if = "StopScope::is_session")]
        scope: StopScope,
    },
    /// Forks a top-level session: a new session in the same worktree (or
    /// cwd), with the same harness, model, effort, permission mode, endpoint
    /// and plugin selection, opened on a native fork of the source's
    /// conversation (its whole history; the source is left as it is) and
    /// holding a copy of the source's transcript. It is titled
    /// "<title> (fork)", placed right after the source among the worktree's
    /// tabs, and ends `idle` without a turn. Refused with `Unsupported` when
    /// the harness cannot fork or the session has no history yet, and with
    /// `Conflict` while a turn runs or waits on an approval, or for a
    /// delegate, a closed tab or a session that is starting or failed.
    /// Answered with `Session` (the new row); announced like a create
    /// (`session_upserted`, then the move). Manifest-gated
    /// (`session.fork`): a daemon from before the method answers
    /// `Unsupported`.
    ForkSession {
        /// Session to fork.
        id: SessionId,
    },
    /// Opens a new conversation from a repaired source, without history.
    ForkFreshHistory {
        id: SessionId,
    },
    /// Previews a permanently blocked checkpoint on the local connection.
    PreviewDispatchRepair {
        session: SessionId,
    },
    /// Consumes a preview with the exact ids typed by the local person.
    RepairDispatch {
        challenge: fleet_core::RequestId,
        session: String,
        turn: String,
    },
    /// Reads the exact outcome of a local repair without retrying the mutation.
    GetDispatchRepairOutcome {
        session: SessionId,
        turn: TurnId,
        attempt: fleet_core::RequestId,
    },
    /// Compacts a top-level session's conversation in place: the harness
    /// summarizes its history and the session keeps its id, worktree,
    /// delegates, board delivery and pending approvals. Turn-based harnesses
    /// answer with `CompactStarted` (a turn id and queue status). Codex
    /// requires an idle session and answers with `CompactThread` (an operation
    /// id and submission or observation information, not a turn result).
    /// Codex requires the client's `session.compact.thread` opt-in.
    ///
    /// Refused with `Unsupported` when the harness cannot compact, or takes
    /// no `instructions` and some were given; with `InvalidRequest` for
    /// `instructions` over 2,000 characters; and with `Conflict` for a
    /// delegate, a closed tab, a session that is not open (parked, stopped,
    /// starting or failed), a session with a compaction already queued, or
    /// one with a pending approval, question or proposed plan unless
    /// `confirm` is set (the approval stays pending). An agent may compact
    /// only a session it may reach. Manifest-gated (`session.compact`): a
    /// daemon from before the method answers `Unsupported`.
    CompactSession {
        /// Session to compact.
        id: SessionId,
        /// What the summary should keep, for a harness that takes it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        instructions: Option<String>,
        /// Compact even with a pending approval, question or proposed plan.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        confirm: bool,
        /// Wait for an independent thread-level observation when supported.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        observe: bool,
    },
    /// Inspect a stranded Codex compaction marker, or apply its dry-run confirmation.
    RepairCompactionMarker {
        /// Exact session, not an alias or prefix.
        session: SessionId,
        /// One-use confirmation issued by a dry run.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        apply: Option<String>,
    },
    /// Edits a worktree's fleet metadata: its display label
    /// (`fleet_core::WorktreeLabel`) and its pin. `label` is left alone when absent, set
    /// with text, or cleared with `null`; the daemon trims the text, treats
    /// an empty result as a clear, and answers `InvalidRequest` for one over
    /// 120 characters or with control characters. The label is never written
    /// to git or to the checkout, so it works for attached worktrees too, and
    /// it is refused with `Conflict` only while the worktree is being created
    /// or removed. Answered with `Worktree` (the updated row); a change is
    /// announced with `worktree_upserted`, and setting what is already there
    /// is a no-op without an event. Manifest-gated: a daemon from before the
    /// method answers `Unsupported`, and a client checks the `Welcome`
    /// manifest first.
    UpdateWorktree {
        /// Worktree to edit.
        id: WorktreeId,
        /// The new label.
        #[serde(default, skip_serializing_if = "Change::is_keep")]
        label: Change<String>,
        /// Pin (`true`) or unpin (`false`) the worktree; absent = keep. Same
        /// rules as the label (`Conflict` while created or removed; no event
        /// when nothing changes). Needs the `pins` feature: an older daemon
        /// ignores it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pinned: Option<bool>,
    },
    /// Uploads the bytes of a file that has no path the daemon can read (a
    /// pasted screenshot) for a message to `session`. The daemon checks the
    /// size (at most `fleet_core::attachment::MAX_STAGED_BYTES`) and how many
    /// uploads the session holds unsent (at most `MAX_STAGED_PER_SESSION`),
    /// stores the bytes in the session's attachment folder and answers with
    /// `AttachmentStaged`: the path to name in `TurnInput::attachments` and
    /// what clients show. An upload that is never sent stays for a day, also
    /// when the session stops; `DiscardStagedUploads` removes it at once.
    /// Manifest-gated (`stage_attachment`).
    StageAttachment {
        /// The session the message is for.
        session: SessionId,
        /// The file's name (`Screenshot 1.png`); the stored copy gets a safe
        /// name derived from it.
        name: String,
        /// The bytes (a `MessagePack` `bin`).
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
    },
    /// Removes unsent uploads for one session. Person-only and manifest-gated.
    DiscardStagedUploads {
        session: SessionId,
    },
    /// Starts one copy of the daemon's store. Answered with `Ok` when it runs;
    /// `DaemonStatus` has the result. Person-only and manifest-gated.
    CopyStore,
    /// Where Claude Code sessions read settings, memory (`CLAUDE.md`) and
    /// skills from (`--setting-sources`): the sources in force, where they
    /// come from, and what `config.toml` says. Read-only. Answered with
    /// `ClaudeSettingSources`. Manifest-gated (and the daemon advertises the
    /// `claude.setting_sources` feature).
    GetClaudeSettingSources,
    /// Chooses the Claude setting sources, stored in the daemon (never in
    /// `config.toml`); `null` (or absent) forgets the stored choice, so
    /// `config.toml`'s `[claude] setting_sources` applies again, else none.
    /// Every Claude process started afterwards (a new session, a resume, a
    /// restart, a delegate) gets them; a running one keeps its flags until it
    /// next starts. Answered with `ClaudeSettingSources` (what is now in
    /// force). Manifest-gated.
    SetClaudeSettingSources {
        /// The sources to load, or `None` to go back to the configuration.
        #[serde(default)]
        sources: Option<SettingSources>,
    },
    /// The agent limits (delegation depth and concurrency, prompt sizes,
    /// agent messaging, session caps): each one's value, where it comes from,
    /// its bounds and when a change applies. Read-only. Answered with
    /// `Limits`. Manifest-gated (and the daemon advertises the
    /// `daemon.limits` feature).
    GetLimits,
    /// Changes agent limits, stored in the daemon (never in `config.toml`):
    /// each change sets one limit, or with `value: null` (or absent) forgets
    /// the stored value, so `config.toml`'s `[daemon.limits]` key applies
    /// again, else the default. All or nothing: an unknown name, a repeated
    /// one or a value outside a limit's bounds refuses the request and
    /// changes nothing. A live limit applies to the next admission or check
    /// (lowering one stops nothing that runs); the others at the next start.
    /// Answered with `Limits` (what is now in force). Manifest-gated.
    /// Deliberately not an MCP tool: an agent must not widen its own limits.
    /// A caller other than the person may only tighten them: a change that
    /// would loosen any limit (a higher cap, a shorter message interval, or
    /// forgetting a stored value when what then applies is looser) refuses the
    /// whole request with `Unauthorized`.
    SetLimits {
        /// The changes, at most one per limit.
        changes: Vec<LimitChange>,
    },
    /// What the daemon does at start with the sessions the last shutdown
    /// interrupted. Read-only. Answered with `OnRestart`. Manifest-gated (and
    /// the daemon advertises the `sessions.interrupted` feature).
    GetOnRestart,
    /// Chooses what the daemon does at start with interrupted sessions,
    /// stored in the daemon; `null` (or absent) forgets the choice, so the
    /// default (`auto_resume`) applies. Applies at the next start. Announced
    /// with a `catalog_changed` event (`on_restart`). Answered with
    /// `OnRestart`. Manifest-gated. Deliberately not an MCP tool: it decides
    /// whether agents start on their own.
    SetOnRestart {
        /// The choice, or `None` to go back to the default.
        #[serde(default)]
        on_restart: Option<fleet_core::model::OnRestart>,
    },
    /// Resumes interrupted sessions (`Session.interrupted`) through the
    /// ordinary resume path (admission, `max_starting`); a top-level one
    /// brings its tree back as `resume_session` with `scope: tree` does. A
    /// mid-turn one is then sent one continuation turn (provenance
    /// `system`) unless `continue_turns` is false. A session that fails
    /// keeps its record with `resume_error` set. Exactly one of `sessions`
    /// (non-empty) and `all` is given. Answered with `InterruptedOutcome`.
    /// Manifest-gated.
    ResumeInterrupted {
        /// The sessions to resume; each must be interrupted.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        sessions: Vec<SessionId>,
        /// Resume every interrupted session instead.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        all: bool,
        /// Send the continuation turn to mid-turn sessions (default true).
        #[serde(default = "yes", skip_serializing_if = "is_yes")]
        continue_turns: bool,
        /// Only sessions whose record has this cause (with `all`, or as a
        /// check on `sessions`). A `usage_limit` session is not reopened by
        /// the request. With continuation, it schedules a separate send. The
        /// caller owns it. It uses fixed continuation text and the same stop
        /// guard. The first send is due now. Each next send is due 10 s after
        /// the previous one. The automatic retry stays unchanged. Needs
        /// `sessions.usage_limited`. The first send to run clears the stop.
        /// The other is cancelled as superseded.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<fleet_core::model::InterruptionCause>,
    },
    /// Clears the interrupted record of sessions without resuming them.
    /// Exactly one of `sessions` (non-empty) and `all` is given. Answered
    /// with `InterruptedOutcome`. Manifest-gated.
    DismissInterrupted {
        /// The sessions to dismiss.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        sessions: Vec<SessionId>,
        /// Dismiss every interrupted session instead.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        all: bool,
        /// Only sessions whose record has this cause. Needs
        /// `sessions.usage_limited`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<fleet_core::model::InterruptionCause>,
    },
    /// The account-proxy (`CLIProxyAPI`) connection, if one is saved, with its
    /// last check. Read-only. Answered with `AccountProxy`. Manifest-gated
    /// (and the daemon advertises the `account_proxy.connection` feature).
    GetAccountProxy,
    /// Checks an account proxy and saves it only when the check is ok: the
    /// daemon asks the proxy for its model list (with the key the reference
    /// names), and a failed check saves nothing. Answered with
    /// `AccountProxyResult` (the check, and the connection when saved).
    /// Manifest-gated.
    SetAccountProxy {
        /// The proxy's base URL.
        url: String,
        /// A reference to the client key (`env:`, `file:`, `keychain:`),
        /// never the key itself; absent for a proxy that wants none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key: Option<SecretRef>,
    },
    /// Re-checks the saved account proxy and refreshes its models. Answered
    /// with `AccountProxyResult`. Manifest-gated.
    TestAccountProxy,
    /// Forgets the saved account proxy. Answered with `Ok`. Manifest-gated.
    RemoveAccountProxy,
    /// Starts fleet-owned OAuth. Answered with `McpSignInStarted`.
    /// Probe, discovery, registration and callback-bind failures happen before
    /// an attempt is returned and use a safe protocol error. Those failures
    /// are not returned by `wait_mcp_sign_in`.
    StartMcpSignIn {
        /// Catalog name.
        name: McpServerName,
    },
    /// Waits for the attempt's terminal result. A disconnected caller stops
    /// waiting without cancelling the underlying attempt.
    WaitMcpSignIn {
        /// Attempt identity.
        attempt: fleet_core::McpSignInId,
    },
    /// Completes an attempt using a pasted loopback callback URL. A malformed,
    /// stale or mismatched callback returns `InvalidRequest` and leaves the
    /// current attempt available for another callback.
    FinishMcpSignIn {
        /// Attempt identity.
        attempt: fleet_core::McpSignInId,
        /// Exact callback URL pasted by the person.
        callback_url: String,
    },
    /// Cancels an attempt. Answered with `Ok`.
    CancelMcpSignIn {
        /// Attempt identity.
        attempt: fleet_core::McpSignInId,
    },
    /// Deletes the local grant, then best-effort revokes it.
    McpSignOut {
        /// Catalog name.
        name: McpServerName,
    },
    /// Reads the Canopy account from memory. Makes no network request.
    /// Answered with `CanopyAccount`.
    GetCanopyAccount,
    /// Re-reads the account and entitlements from Canopy (network). Answered
    /// with `CanopyAccount`.
    RefreshCanopyAccount,
    /// Sets the member's Canopy turn-signal preference. Answered with
    /// `CanopyAccount`. Manifest-gated.
    SetCanopyTelemetry {
        /// Whether to report one-way hashes of person-started turns.
        turn_signal: bool,
    },
    /// Sets the member's Canopy telemetry-ingest preference (metadata only,
    /// default off). Answered with `CanopyAccount`. Manifest-gated.
    SetCanopyIngest {
        /// Whether to send per-turn metadata of person-started turns.
        ingest: bool,
    },
    /// Starts a Canopy sign-in. Answered with `CanopySignInStarted`.
    StartCanopySignIn,
    /// Waits up to the attempt's expiry for its terminal result. A
    /// disconnected caller stops waiting without cancelling the attempt.
    /// Answered with `CanopySignInResult`.
    WaitCanopySignIn {
        /// Attempt identity.
        attempt: fleet_core::CanopySignInId,
    },
    /// Completes an attempt using a pasted callback URL. A malformed or
    /// mismatched URL returns `InvalidRequest` and leaves the attempt open.
    /// Answered with `CanopySignInResult`.
    FinishCanopySignIn {
        /// Attempt identity.
        attempt: fleet_core::CanopySignInId,
        /// Exact callback URL pasted by the person.
        callback_url: String,
    },
    /// Cancels a pending attempt. Answered with `Ok`.
    CancelCanopySignIn {
        /// Attempt identity.
        attempt: fleet_core::CanopySignInId,
    },
    /// Signs out with a best-effort revoke. Answered with `CanopySignedOut`.
    /// Without `force`, a locked OS keychain that hides the stored key is
    /// `Unavailable`, so fleet can still revoke the key itself once it opens.
    /// Absent params are no options, as older clients send.
    CanopySignOut(Option<fleet_core::canopy::CanopySignOutOptions>),
    /// Every managed MCP server in the catalog. Answered with `McpServers`.
    /// Manifest-gated by `mcp_servers.catalog`.
    ListMcpServers,
    /// Reads one managed MCP server. Answered with `McpServer`.
    GetMcpServer {
        /// Catalog name.
        name: McpServerName,
    },
    /// Creates a managed MCP server, or replaces it if `expected_revision`
    /// matches its current revision. With no revision, the name must be new.
    /// Answered with `McpServer`.
    PutMcpServer {
        /// The configuration, which contains references and slot states but
        /// never secret values.
        config: McpServerConfig,
        /// Current revision for a replacement; `None` creates only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_revision: Option<u64>,
    },
    /// Deletes a managed MCP server and its stored values. Answered with
    /// `Ok`.
    RemoveMcpServer {
        /// Catalog name.
        name: McpServerName,
    },
    /// Stores a value in one secret slot. The value is redacted from Debug
    /// output and is never echoed in the response. Answered with `McpServer`.
    SetMcpServerSecret {
        /// Catalog name.
        name: McpServerName,
        /// The slot to set.
        slot: McpSecretSlotId,
        /// The new secret value.
        value: McpSecretValue,
        /// Current server revision.
        expected_revision: u64,
    },
    /// Reads tracked and effective comparison bases. Answered with `WorktreeBase`.
    /// Requires `worktree.base_branch`.
    GetWorktreeBase {
        /// Worktree whose base to inspect.
        id: WorktreeId,
    },
    /// Sets the tracked comparison base, or clears it with explicit null.
    /// The ref must exist. Answered with `WorktreeBase`; requires `worktree.base_branch`.
    SetWorktreeBase {
        /// Worktree whose base to change.
        id: WorktreeId,
        /// Existing ref to track, or null to use the project default.
        /// Required on the wire: omission must never silently clear tracking.
        #[serde(deserialize_with = "Option::deserialize")]
        base_branch: Option<CompactString>,
    },
    /// Lists a project's worktree groups in nav order (at most
    /// `fleet_core::group::MAX_GROUPS_PER_PROJECT`), each with its number of
    /// worktrees. Answered with `WorktreeGroups`; gated by
    /// `feature::WORKTREE_GROUPS`.
    ListWorktreeGroups {
        /// The project.
        project: ProjectId,
    },
    /// Puts a worktree in a group, moves it to another, or takes it out of
    /// every group (`group: null`). `group` is a group id or a label of the
    /// worktree's project; a label no group has creates the group. A
    /// non-retained group the worktree leaves is deleted when it was the last
    /// member. `position` also places it next to an anchor (a member of the
    /// destination group, or a top-level block when ungrouping), in the same
    /// transaction; without it the worktree keeps its order key. Setting the
    /// group it is already in (and no position) is a quiet no-op. `Conflict`
    /// while the worktree is being created or removed. Answered with
    /// `Worktree`; announced with `worktree_group_upserted`,
    /// `worktree_upserted` and `worktree_group_removed` as they apply. Gated
    /// by `feature::WORKTREE_GROUPS`.
    SetWorktreeGroup {
        /// The worktree.
        worktree: WorktreeId,
        /// The group, or null for none. Required on the wire: omitting it
        /// must never ungroup.
        #[serde(deserialize_with = "Option::deserialize")]
        group: Option<String>,
        /// Where it lands.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        position: Option<GroupPosition>,
    },
    /// Changes a group's label, color or retain flag. `group` is an id or a
    /// label; a label no group has creates the group with these settings,
    /// unless `label` renames (then it is `NotFound`, so a retried rename
    /// never creates). A rename to another group's label is `Conflict`;
    /// turning `retain` off on an empty group deletes it. Identical settings
    /// are a quiet no-op. Answered with `WorktreeGroup` (the group as it is
    /// afterwards, also when it was just deleted). Gated by
    /// `feature::WORKTREE_GROUPS`.
    UpdateWorktreeGroup {
        /// The project.
        project: ProjectId,
        /// Group id or label.
        group: String,
        /// New label.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        /// New color.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        color: Option<GroupColor>,
        /// New retain-when-empty flag.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retain: Option<bool>,
    },
    /// Deletes a group. Refused with `Conflict` while worktrees are in it,
    /// unless `ungroup`, which takes them out first in the same transaction.
    /// `NotFound` for an unknown group. Answered with `Ok`. Gated by
    /// `feature::WORKTREE_GROUPS`.
    RemoveWorktreeGroup {
        /// The project.
        project: ProjectId,
        /// Group id or label.
        group: String,
        /// Take its worktrees out of it instead of refusing.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ungroup: bool,
    },
    /// Moves a group next to `anchor` among its project's top-level blocks
    /// (groups and ungrouped worktrees), like `move_worktree`. A move to
    /// where it already is publishes nothing. Answered with `Ok`; gated by
    /// `feature::WORKTREE_GROUPS`.
    MoveWorktreeGroup {
        /// The group.
        group: WorktreeGroupId,
        /// The block it lands next to: another group, or an ungrouped
        /// worktree, of the same project.
        anchor: TopBlock,
        /// Which side of `anchor`.
        place: Place,
    },
    /// Clears a stored value from one secret slot. Answered with `McpServer`.
    ClearMcpServerSecret {
        /// Catalog name.
        name: McpServerName,
        /// The slot to clear.
        slot: McpSecretSlotId,
        /// Current server revision.
        expected_revision: u64,
    },
    /// Schedules `input` to be sent to `session` at `due_at`, through the
    /// same path as `send_turn` (attachments are read and `options` checked
    /// when it is sent). `input` holds text blocks and attachments only. `due_at` must be in the future and at most 366 days
    /// ahead; the session must exist and not be a closed tab. Answered with
    /// `ScheduledSend`. Manifest-gated (and the daemon advertises the
    /// `scheduled_sends` feature).
    ScheduleSend {
        /// Target session.
        session: SessionId,
        /// What to send.
        input: TurnInput,
        /// Conditional and mid-turn delivery, checked when it is sent.
        #[serde(default, skip_serializing_if = "is_default_options")]
        options: SendOptions,
        /// When to send it.
        due_at: fleet_core::Timestamp,
        /// Repeat at this fixed interval in seconds.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        every_s: Option<u64>,
    },
    /// Scheduled sends, soonest due first. Answered with `ScheduledSends`.
    /// Manifest-gated.
    ListScheduledSends {
        /// Only this session's.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<SessionId>,
        /// Only these states (empty: every state).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        states: Vec<fleet_core::scheduled::ScheduledState>,
        /// Page to return.
        #[serde(default)]
        page: PageRequest,
    },
    /// One scheduled send. Answered with `ScheduledSend`. Manifest-gated.
    GetScheduledSend {
        /// The scheduled send.
        id: fleet_core::ScheduledSendId,
    },
    /// Moves a pending scheduled send and/or replaces its text (its other
    /// content, attachments and options are kept). A send that is no longer
    /// pending, or whose revision is not `expected_revision` when one is
    /// given, answers `Conflict`. Answered with `ScheduledSend`.
    /// Manifest-gated.
    UpdateScheduledSend {
        /// The scheduled send.
        id: fleet_core::ScheduledSendId,
        /// The new due time.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        due_at: Option<fleet_core::Timestamp>,
        /// The new text.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        /// Refuse unless the send is at this revision.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_revision: Option<u64>,
    },
    /// Cancels a pending scheduled send. One that is no longer pending
    /// answers `Conflict`. Answered with `ScheduledSend`. Manifest-gated.
    CancelScheduledSend {
        /// The scheduled send.
        id: fleet_core::ScheduledSendId,
    },
    /// Whether the daemon schedules a resume when a session's turn fails on a
    /// usage or rate limit. Read-only. Answered with `UsageResume`.
    /// Manifest-gated (and the daemon advertises the
    /// `scheduled_sends.usage_resume` feature).
    GetUsageResume,
    /// Turns that on or off, stored in the daemon; `null` (or absent) forgets
    /// the choice, so the default (on) applies. Applies to the next limit
    /// (pending resumes stay; cancel them). Announced with a
    /// `catalog_changed` event (`usage_resume`). Answered with
    /// `UsageResume`. Manifest-gated. Deliberately not an MCP tool: it
    /// decides whether agents start on their own.
    SetUsageResume {
        /// The choice, or `None` to go back to the default.
        #[serde(default)]
        enabled: Option<bool>,
    },
    /// Mints a single-use Canopy web URL for `path`. `path` must start with
    /// one `/` and must not start with `//`. Answered with `CanopyWebLink`.
    /// Manifest-gated.
    OpenCanopyWeb {
        /// The Canopy web path to open.
        path: String,
    },
    /// Reads Remote Control state from memory. Answered with `RemoteControl`.
    /// Manifest-gated.
    GetRemoteControl,
    /// Reads this origin's messaging settings. Person-only.
    GetRemoteMessaging,
    /// Changes the master switch or one channel. Person-only.
    SetRemoteMessaging(fleet_core::remote::MessagingChange),
    /// Enables or disables Remote Control, and optionally sets the host name.
    /// Answered with `RemoteControl`. Manifest-gated.
    SetRemoteControl {
        /// Whether Remote Control is enabled; absent leaves it unchanged.
        #[serde(default)]
        enabled: Option<bool>,
        /// The name controllers see; absent leaves it unchanged.
        #[serde(default)]
        name: Option<String>,
    },
    /// Approves or declines a pending code pairing request. Answered with
    /// `RemoteControl`. Manifest-gated.
    DecideRemotePairing {
        /// The pending request id.
        request: String,
        /// Whether to approve the pairing.
        approve: bool,
    },
    /// Removes a paired Remote Control device. Answered with `RemoteControl`.
    /// Manifest-gated.
    RemoveRemoteDevice {
        /// The relay device id.
        device: String,
    },
    /// Ends a Remote Control session. Answered with `RemoteControl`.
    /// Manifest-gated.
    DisconnectRemoteSession {
        /// The host session id.
        session: String,
    },
    /// Opens a ten-minute pairing link. Answered with `RemotePairingLink`.
    /// Manifest-gated. The link carries a secret and must not be logged.
    OpenRemotePairing,
    /// Closes the pairing link, if open. Answered with `Ok`. Manifest-gated.
    CloseRemotePairing,
}

/// One change of [`RequestBody::SetLimits`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LimitChange {
    /// The limit's name (`max_tree_concurrency`; see
    /// [`fleet_core::limits::LimitKey`]). A name rather than an enum, so a
    /// newer client's change reaches an older daemon as a refusal naming it.
    pub key: CompactString,
    /// The value in the limit's unit, or `None` to forget the stored one.
    #[serde(default)]
    pub value: Option<u64>,
}

impl RequestBody {
    /// Every method name, in declaration order: the source for the
    /// `Welcome` manifest and for telling an unknown method from malformed
    /// params. A test constructs every variant to keep this in sync with
    /// [`RequestBody::method`].
    pub const METHODS: &'static [&'static str] = &[
        "ping",
        "daemon_status",
        "shutdown",
        "subscribe",
        "unsubscribe",
        "list_projects",
        "add_project",
        "retry_project",
        "remove_project",
        "update_project",
        "list_worktrees",
        "create_worktree",
        "recycle_worktree",
        "reuse_worktree",
        "worktree_hints",
        "remove_worktree",
        "refresh_worktree_status",
        "discover_worktrees",
        "attach_worktree",
        "attach_worktrees",
        "detach_worktree",
        "list_sessions",
        "get_session",
        "create_session",
        "create_session_with_turn",
        "create_session_with_turn_and_subscribe",
        "send_turn",
        "steer",
        "interrupt",
        "respond_approval",
        "park_session",
        "stop_session",
        "get_transcript",
        "update_session",
        "update_session_settings",
        "reorder_tabs",
        "move_project",
        "move_worktree",
        "move_session",
        "open_session",
        "list_delegations",
        "get_blob",
        "get_session_detail",
        "list_harnesses",
        "list_endpoints",
        "put_endpoint",
        "remove_endpoint",
        "test_endpoint",
        "get_session_route",
        "list_plugins",
        "add_plugin",
        "remove_plugin",
        "add_marketplace",
        "preview_marketplace",
        "update_plugin",
        "list_plugin_usage",
        "get_session_plugins",
        "set_session_plugins",
        "update_session_plugins",
        "get_project_plugins",
        "set_project_plugins",
        "update_project_plugins",
        "detect_imports",
        "scan_import",
        "apply_import",
        "get_session_commands",
        "resume_session",
        "update_worktree",
        "stage_attachment",
        "get_claude_setting_sources",
        "set_claude_setting_sources",
        "get_limits",
        "set_limits",
        "get_on_restart",
        "set_on_restart",
        "resume_interrupted",
        "dismiss_interrupted",
        "get_account_proxy",
        "set_account_proxy",
        "test_account_proxy",
        "remove_account_proxy",
        "list_queued_delegations",
        "list_mcp_servers",
        "get_mcp_server",
        "put_mcp_server",
        "remove_mcp_server",
        "set_mcp_server_secret",
        "clear_mcp_server_secret",
        "list_mcp_server_usage",
        "start_mcp_sign_in",
        "wait_mcp_sign_in",
        "finish_mcp_sign_in",
        "cancel_mcp_sign_in",
        "mcp_sign_out",
        "get_canopy_account",
        "refresh_canopy_account",
        "set_canopy_telemetry",
        "set_canopy_ingest",
        "start_canopy_sign_in",
        "wait_canopy_sign_in",
        "finish_canopy_sign_in",
        "cancel_canopy_sign_in",
        "canopy_sign_out",
        "fork_session",
        "compact_session",
        "repair_compaction_marker",
        "update_session_endpoint",
        "schedule_send",
        "list_scheduled_sends",
        "get_scheduled_send",
        "update_scheduled_send",
        "cancel_scheduled_send",
        "get_worktree_base",
        "set_worktree_base",
        "get_usage_resume",
        "set_usage_resume",
        "list_worktree_groups",
        "set_worktree_group",
        "update_worktree_group",
        "remove_worktree_group",
        "move_worktree_group",
        "open_canopy_web",
        "get_session_usage",
        "get_remote_control",
        "set_remote_control",
        "decide_remote_pairing",
        "remove_remote_device",
        "disconnect_remote_session",
        "open_remote_pairing",
        "close_remote_pairing",
        "reaffirm_model_choice",
        "list_delegation_delivery",
        "fork_fresh_history",
        "preview_dispatch_repair",
        "repair_dispatch",
        "get_dispatch_repair_outcome",
        "repair_acp_binding",
        "acp_fences",
        "discard_staged_uploads",
        "run_tool",
        "list_session_mcp_servers",
        "get_remote_messaging",
        "set_remote_messaging",
        "background_job",
        "background_command",
        "call_session_mcp_tool",
        "github_pr_view",
        "dismiss_plan",
        "list_extension_approvals",
        "edit_extension_approval",
        "copy_store",
        "run_extension",
    ];

    /// Whether `method` names a request this build knows.
    #[must_use]
    pub fn is_known_method(method: &str) -> bool {
        Self::METHODS.contains(&method)
    }

    /// The method name as it appears on the wire (for logs and metrics).
    #[must_use]
    pub const fn method(&self) -> &'static str {
        match self {
            Self::Ping => "ping",
            Self::DaemonStatus => "daemon_status",
            Self::Shutdown => "shutdown",
            Self::Subscribe { .. } => "subscribe",
            Self::Unsubscribe { .. } => "unsubscribe",
            Self::ListProjects { .. } => "list_projects",
            Self::AddProject { .. } => "add_project",
            Self::RetryProject { .. } => "retry_project",
            Self::RemoveProject { .. } => "remove_project",
            Self::UpdateProject { .. } => "update_project",
            Self::ListWorktrees { .. } => "list_worktrees",
            Self::CreateWorktree { .. } => "create_worktree",
            Self::RecycleWorktree { .. } => "recycle_worktree",
            Self::ReuseWorktree { .. } => "reuse_worktree",
            Self::WorktreeHints { .. } => "worktree_hints",
            Self::RemoveWorktree { .. } => "remove_worktree",
            Self::RefreshWorktreeStatus { .. } => "refresh_worktree_status",
            Self::DiscoverWorktrees { .. } => "discover_worktrees",
            Self::AttachWorktree { .. } => "attach_worktree",
            Self::AttachWorktrees { .. } => "attach_worktrees",
            Self::DetachWorktree { .. } => "detach_worktree",
            Self::RunTool { .. } => "run_tool",
            Self::RunExtension(_) => "run_extension",
            Self::ListSessionMcpServers => "list_session_mcp_servers",
            Self::CallSessionMcpTool(_) => "call_session_mcp_tool",
            Self::GithubPrView { .. } => "github_pr_view",
            Self::ListSessions { .. } => "list_sessions",
            Self::GetSession { .. } => "get_session",
            Self::GetSessionUsage { .. } => "get_session_usage",
            Self::CreateSession(_) => "create_session",
            Self::CreateSessionWithTurn(_) => "create_session_with_turn",
            Self::CreateSessionWithTurnAndSubscribe(_) => "create_session_with_turn_and_subscribe",
            Self::SendTurn { .. } => "send_turn",
            Self::Steer { .. } => "steer",
            Self::Interrupt { .. } => "interrupt",
            Self::RespondApproval { .. } => "respond_approval",
            Self::DismissPlan { .. } => "dismiss_plan",
            Self::ParkSession { .. } => "park_session",
            Self::StopSession { .. } => "stop_session",
            Self::GetTranscript { .. } => "get_transcript",
            Self::UpdateSession { .. } => "update_session",
            Self::UpdateSessionSettings { .. } => "update_session_settings",
            Self::ReaffirmModelChoice { .. } => "reaffirm_model_choice",
            Self::RepairAcpBinding { .. } => "repair_acp_binding",
            Self::AcpFences { .. } => "acp_fences",
            Self::UpdateSessionEndpoint { .. } => "update_session_endpoint",
            Self::ReorderTabs { .. } => "reorder_tabs",
            Self::MoveProject { .. } => "move_project",
            Self::MoveWorktree { .. } => "move_worktree",
            Self::MoveSession { .. } => "move_session",
            Self::OpenSession { .. } => "open_session",
            Self::ListDelegations { .. } => "list_delegations",
            Self::ListDelegationDelivery { .. } => "list_delegation_delivery",
            Self::ListQueuedDelegations { .. } => "list_queued_delegations",
            Self::GetBlob { .. } => "get_blob",
            Self::GetSessionDetail { .. } => "get_session_detail",
            Self::ListHarnesses => "list_harnesses",
            Self::ListEndpoints => "list_endpoints",
            Self::PutEndpoint { .. } => "put_endpoint",
            Self::RemoveEndpoint { .. } => "remove_endpoint",
            Self::TestEndpoint { .. } => "test_endpoint",
            Self::GetSessionRoute { .. } => "get_session_route",
            Self::ListPlugins => "list_plugins",
            Self::ListExtensionApprovals { .. } => "list_extension_approvals",
            Self::EditExtensionApproval { .. } => "edit_extension_approval",
            Self::AddPlugin { .. } => "add_plugin",
            Self::RemovePlugin { .. } => "remove_plugin",
            Self::AddMarketplace { .. } => "add_marketplace",
            Self::PreviewMarketplace { .. } => "preview_marketplace",
            Self::UpdatePlugin { .. } => "update_plugin",
            Self::ListPluginUsage => "list_plugin_usage",
            Self::ListMcpServerUsage { .. } => "list_mcp_server_usage",
            Self::GetSessionPlugins { .. } => "get_session_plugins",
            Self::GetSessionCommands { .. } => "get_session_commands",
            Self::SetSessionPlugins { .. } => "set_session_plugins",
            Self::UpdateSessionPlugins { .. } => "update_session_plugins",
            Self::GetProjectPlugins { .. } => "get_project_plugins",
            Self::SetProjectPlugins { .. } => "set_project_plugins",
            Self::UpdateProjectPlugins { .. } => "update_project_plugins",
            Self::DetectImports { .. } => "detect_imports",
            Self::ScanImport { .. } => "scan_import",
            Self::ApplyImport { .. } => "apply_import",
            Self::ResumeSession { .. } => "resume_session",
            Self::ForkSession { .. } => "fork_session",
            Self::ForkFreshHistory { .. } => "fork_fresh_history",
            Self::PreviewDispatchRepair { .. } => "preview_dispatch_repair",
            Self::RepairDispatch { .. } => "repair_dispatch",
            Self::GetDispatchRepairOutcome { .. } => "get_dispatch_repair_outcome",
            Self::CompactSession { .. } => "compact_session",
            Self::RepairCompactionMarker { .. } => "repair_compaction_marker",
            Self::UpdateWorktree { .. } => "update_worktree",
            Self::StageAttachment { .. } => "stage_attachment",
            Self::CopyStore => "copy_store",
            Self::DiscardStagedUploads { .. } => "discard_staged_uploads",
            Self::GetClaudeSettingSources => "get_claude_setting_sources",
            Self::SetClaudeSettingSources { .. } => "set_claude_setting_sources",
            Self::GetLimits => "get_limits",
            Self::SetLimits { .. } => "set_limits",
            Self::GetOnRestart => "get_on_restart",
            Self::SetOnRestart { .. } => "set_on_restart",
            Self::ResumeInterrupted { .. } => "resume_interrupted",
            Self::DismissInterrupted { .. } => "dismiss_interrupted",
            Self::GetAccountProxy => "get_account_proxy",
            Self::SetAccountProxy { .. } => "set_account_proxy",
            Self::TestAccountProxy => "test_account_proxy",
            Self::RemoveAccountProxy => "remove_account_proxy",
            Self::StartMcpSignIn { .. } => "start_mcp_sign_in",
            Self::WaitMcpSignIn { .. } => "wait_mcp_sign_in",
            Self::FinishMcpSignIn { .. } => "finish_mcp_sign_in",
            Self::CancelMcpSignIn { .. } => "cancel_mcp_sign_in",
            Self::McpSignOut { .. } => "mcp_sign_out",
            Self::GetCanopyAccount => "get_canopy_account",
            Self::RefreshCanopyAccount => "refresh_canopy_account",
            Self::SetCanopyTelemetry { .. } => "set_canopy_telemetry",
            Self::SetCanopyIngest { .. } => "set_canopy_ingest",
            Self::StartCanopySignIn => "start_canopy_sign_in",
            Self::WaitCanopySignIn { .. } => "wait_canopy_sign_in",
            Self::FinishCanopySignIn { .. } => "finish_canopy_sign_in",
            Self::CancelCanopySignIn { .. } => "cancel_canopy_sign_in",
            Self::CanopySignOut(_) => "canopy_sign_out",
            Self::ScheduleSend { .. } => "schedule_send",
            Self::ListScheduledSends { .. } => "list_scheduled_sends",
            Self::GetScheduledSend { .. } => "get_scheduled_send",
            Self::UpdateScheduledSend { .. } => "update_scheduled_send",
            Self::CancelScheduledSend { .. } => "cancel_scheduled_send",
            Self::GetUsageResume => "get_usage_resume",
            Self::SetUsageResume { .. } => "set_usage_resume",
            Self::ListMcpServers => "list_mcp_servers",
            Self::GetMcpServer { .. } => "get_mcp_server",
            Self::PutMcpServer { .. } => "put_mcp_server",
            Self::RemoveMcpServer { .. } => "remove_mcp_server",
            Self::SetMcpServerSecret { .. } => "set_mcp_server_secret",
            Self::ClearMcpServerSecret { .. } => "clear_mcp_server_secret",
            Self::GetWorktreeBase { .. } => "get_worktree_base",
            Self::SetWorktreeBase { .. } => "set_worktree_base",
            Self::ListWorktreeGroups { .. } => "list_worktree_groups",
            Self::SetWorktreeGroup { .. } => "set_worktree_group",
            Self::UpdateWorktreeGroup { .. } => "update_worktree_group",
            Self::RemoveWorktreeGroup { .. } => "remove_worktree_group",
            Self::MoveWorktreeGroup { .. } => "move_worktree_group",
            Self::OpenCanopyWeb { .. } => "open_canopy_web",
            Self::GetRemoteControl => "get_remote_control",
            Self::GetRemoteMessaging => "get_remote_messaging",
            Self::SetRemoteMessaging(_) => "set_remote_messaging",
            Self::BackgroundJob { .. } => "background_job",
            Self::BackgroundCommand(_) => "background_command",
            Self::SetRemoteControl { .. } => "set_remote_control",
            Self::DecideRemotePairing { .. } => "decide_remote_pairing",
            Self::RemoveRemoteDevice { .. } => "remove_remote_device",
            Self::DisconnectRemoteSession { .. } => "disconnect_remote_session",
            Self::OpenRemotePairing => "open_remote_pairing",
            Self::CloseRemotePairing => "close_remote_pairing",
        }
    }
}

const fn yes() -> bool {
    true
}

fn is_default_options(options: &SendOptions) -> bool {
    *options == SendOptions::default()
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if signature"
)]
const fn is_yes(b: &bool) -> bool {
    *b
}

/// A harness handoff edit in `update_session_settings`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum HandoffChange {
    /// Hand the session to `harness` with its next turn of a person or an agent,
    /// replacing any pending handoff. Picking the current harness cancels.
    Queue {
        /// The harness to hand off to.
        harness: fleet_core::model::HarnessRef,
        /// Accept that the handoff stops the session's background work;
        /// without it, a session with background work is refused with a
        /// `conflict` that lists the work.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        force: bool,
        /// With `force`: the tokens (`BackgroundTask::token`) of the
        /// background tasks the person named from what they were shown (the
        /// CLI's `--stop`, MCP's `stop_tasks`, the GUI's warning). The force
        /// covers exactly these, and a running task not among them refuses
        /// the request. `None` keeps the list of a pending force to the same
        /// target (an edit of its model or effort); otherwise it names no
        /// task. The daemon never adds one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        covers: Option<Vec<fleet_core::ItemId>>,
    },
    /// Drop the pending handoff.
    Cancel,
}

#[cfg(test)]
mod slug_tests {
    use super::*;

    #[test]
    fn worktree_request_slug_checks_syntax_at_protocol_boundary() {
        let project = ProjectId::new();
        let syntax_json = format!(
            r#"{{"method":"create_worktree","params":{{"project":"{project}","slug":"BAD"}}}}"#
        );
        let syntax_err = serde_json::from_str::<RequestBody>(&syntax_json)
            .unwrap_err()
            .to_string();
        assert!(syntax_err.contains("1-64 chars"), "{syntax_err}");

        let attach_json = format!(
            r#"{{"method":"attach_worktree","params":{{"project":"{project}","path":"/repo","slug":"aux"}}}}"#
        );
        let RequestBody::AttachWorktree { slug, .. } =
            serde_json::from_str::<RequestBody>(&attach_json).unwrap()
        else {
            panic!("expected attach_worktree");
        };
        assert_eq!(slug.as_ref().map(Slug::as_str), Some("aux"));

        let create_json = format!(
            r#"{{"method":"create_worktree","params":{{"project":"{project}","slug":"con"}}}}"#
        );
        let RequestBody::CreateWorktree { slug, .. } =
            serde_json::from_str::<RequestBody>(&create_json).unwrap()
        else {
            panic!("expected create_worktree");
        };
        assert_eq!(slug.as_ref().map(Slug::as_str), Some("con"));
    }
}
