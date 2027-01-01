//! Subscriptions: cursors, filters, and the event envelope pushed to clients.

use fleet_core::commands::SessionCommands;
use fleet_core::event::{ApprovalRequest, ApprovalShapes, Delta, EventKind, Item};
use fleet_core::group::WorktreeGroup;
use fleet_core::model::{Delegation, Project, Session, Worktree, WorktreeStatus};
use fleet_core::plugins::SessionPluginsInfo;
use fleet_core::pull_request::PullRequest;
use fleet_core::{ItemId, ProjectId, SessionEvent, SessionId, WorktreeGroupId, WorktreeId};
use serde::{Deserialize, Serialize};

/// Identifies one daemon run of the event journal.
///
/// A new epoch starts whenever journal sequence numbers restart (daemon
/// restart), which invalidates every [`Cursor`] from the previous one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Epoch(pub u64);

/// Position in the daemon's event journal. Ordered by `(epoch, seq)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Cursor {
    /// Journal epoch.
    pub epoch: Epoch,
    /// Monotonic sequence number within the epoch.
    pub seq: u64,
}

/// Connection-scoped handle for a subscription, assigned by the daemon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SubscriptionId(pub u64);

/// A **durable** event pushed to a subscriber.
///
/// Every envelope carries a journal [`Cursor`]. Streaming deltas are not
/// journaled and therefore never travel in an envelope: they are sent as a
/// [`DeltaBatch`] (`ServerMessage::Deltas`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventEnvelope {
    /// Subscription this event belongs to.
    pub sub: SubscriptionId,
    /// Journal position; resume with `Subscribe { after: Some(cursor) }`.
    pub cursor: Cursor,
    /// Payload.
    pub body: EventBody,
}

/// Why a client must discard its view and re-list.
///
/// Forward-compatible: unknown reasons decode as [`SnapshotReason::Unknown`],
/// which a client handles like any other reason (discard and re-list).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotReason {
    /// The requested cursor is older than the journal ring retains.
    CursorExpired,
    /// The cursor belongs to a previous daemon epoch.
    EpochChanged,
    /// The subscriber fell behind and its lifecycle lane overflowed.
    Lagged,
    /// Reconciled history requires a fresh transcript snapshot.
    HistoryReconciled,
    /// A reason newer than this build; re-list anyway.
    #[serde(other)]
    Unknown,
}

/// A group of streaming deltas for one subscription (`ServerMessage::Deltas`).
///
/// Deltas are lossy, coalesced per item, and not journaled, so they have no
/// cursor of their own. `after` ties the batch to the durable stream: it is
/// the journal position the deltas are consistent with, i.e. the client must
/// have applied every event up to and including `after` for `items` to apply
/// cleanly. The daemon sets it to the cursor of the last durable event it has
/// sent on this subscription when it emits the batch, and drops pending
/// deltas for any item a later durable upsert supersedes, so a client that
/// handles messages in order always satisfies the rule. A client whose applied
/// cursor is behind `after` (it skipped an event) must drop the batch and
/// resubscribe or re-list instead of applying it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeltaBatch {
    /// Subscription the batch belongs to.
    pub sub: SubscriptionId,
    /// Journal position the deltas are consistent with.
    pub after: Cursor,
    /// The deltas, at most one coalesced run per item, in delivery order.
    pub items: Vec<DeltaEntry>,
}

/// One streaming increment inside a [`DeltaBatch`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaEntry {
    /// Session the item belongs to.
    pub session: SessionId,
    /// Project of that session, when it has one (carried so filtering never
    /// needs a lookup).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,
    /// The streaming item.
    pub item: ItemId,
    /// The increment to append.
    pub delta: Delta,
}

/// A daemon-wide (or per-project) list a client loads on demand, named by a
/// [`EventBody::CatalogChanged`] invalidation.
///
/// Forward-compatible: a catalog newer than this build decodes as
/// [`Catalog::Unknown`], which a client ignores (nothing it shows depends on
/// a list it does not know), so kinds can be added at any protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Catalog {
    /// The plugin catalog (`list_plugins`): a plugin added, replaced, updated
    /// or removed, a marketplace's included (a marketplace is its plugins).
    Plugins,
    /// The endpoint and account-proxy profiles (`list_endpoints`).
    Endpoints,
    /// Claude's setting sources (`get_claude_setting_sources`).
    ClaudeSettingSources,
    /// The harnesses with their models and efforts (`list_harnesses`): a
    /// harness reported a model list that differs from the one known.
    Harnesses,
    /// A project's default plugin selection (`get_project_plugins`).
    /// Filtered by project like the project's other events.
    ProjectPlugins {
        /// The project.
        project: ProjectId,
    },
    /// The agent limits (`get_limits`): a stored value set or forgotten.
    Limits,
    /// The managed MCP server catalog (`list_mcp_servers`).
    McpServers,
    /// What the daemon does at start with interrupted sessions
    /// (`get_on_restart`): the stored choice set or forgotten.
    OnRestart,
    /// Whether usage-limit failures schedule a resume (`get_usage_resume`):
    /// the stored choice set or forgotten.
    UsageResume,
    /// The Canopy account (`get_canopy_account`): sign-in, sign-out, a session marked expired or cleared.
    Canopy,
    /// Remote Control: published on enable/disable, a state change, a device
    /// paired or removed, a session started or ended, or a pairing request
    /// arriving or settling.
    RemoteControl,
    /// A catalog newer than this build: ignore it.
    #[serde(other)]
    Unknown,
}

impl Catalog {
    /// The wire `kind` tag (for logs and the CLI).
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Plugins => "plugins",
            Self::Endpoints => "endpoints",
            Self::ClaudeSettingSources => "claude_setting_sources",
            Self::Harnesses => "harnesses",
            Self::ProjectPlugins { .. } => "project_plugins",
            Self::Limits => "limits",
            Self::McpServers => "mcp_servers",
            Self::OnRestart => "on_restart",
            Self::UsageResume => "usage_resume",
            Self::Canopy => "canopy",
            Self::RemoteControl => "remote_control",
            Self::Unknown => "unknown",
        }
    }

    /// The project of a per-project catalog.
    #[must_use]
    pub const fn project(&self) -> Option<ProjectId> {
        match self {
            Self::ProjectPlugins { project } => Some(*project),
            _ => None,
        }
    }
}

/// Payload of an [`EventEnvelope`].
///
/// Entity events are full-entity upserts, so a client that processes them in
/// order converges without needing the history.
///
/// # Compatibility
///
/// This enum is **version-gated**, not forward-compatible: the daemon must
/// never send a variant newer than the protocol version negotiated in
/// `Welcome` (its manifest lists the event types it may send), or one the
/// subscription did not opt into (`session_commands`, `catalog_changed`). A
/// client that nevertheless fails to decode an event skips it and treats the
/// subscription as needing a snapshot (see
/// [`DecodeFailure`](crate::DecodeFailure)); it does not drop the connection
/// (unless 32 arrive in a row).
///
/// `Session` bodies never carry [`fleet_core::EventKind::ItemDelta`] on the
/// wire; deltas use [`DeltaBatch`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "data", rename_all = "snake_case")]
#[allow(
    clippy::large_enum_variant,
    reason = "`SessionUpserted` is the most frequent body; boxing it would add an allocation to \
              every session update to save the 8 bytes `Session::model_hold` added. `allow`, not \
              `expect`: the size gap crosses the lint's limit only in some feature sets"
)]
pub enum EventBody {
    SessionPanelChanged {
        session: SessionId,
        project: Option<ProjectId>,
    },
    /// Output-free completion for an opted-in session subscriber.
    BackgroundJobFinished {
        session: SessionId,
        project: Option<ProjectId>,
        id: String,
        status: crate::response::JobStatus,
    },
    /// A session emitted a normalized event.
    Session {
        /// Project of the emitting session, when it has one. Carried so
        /// subscription filtering never needs a per-event lookup.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        project: Option<ProjectId>,
        /// The event.
        event: SessionEvent,
    },
    /// A session was created or its row changed.
    SessionUpserted(Session),
    /// A project was added or changed.
    ProjectUpserted(Project),
    /// A project was removed.
    ProjectRemoved {
        /// The removed project.
        id: ProjectId,
    },
    /// A worktree was created or its row changed.
    WorktreeUpserted(Worktree),
    /// Observed git status of a worktree changed.
    WorktreeStatus {
        /// The worktree.
        id: WorktreeId,
        /// Its project (for filtering).
        project: ProjectId,
        /// New observed status.
        status: WorktreeStatus,
    },
    /// The GitHub pull request of a worktree's branch changed: it appeared,
    /// changed (state, merge queue, checks, title, ...), or went away
    /// (`None`). Published by the daemon's GitHub poller only on change. Sent
    /// only to connections that listed `feature::WORKTREE_PULL_REQUEST` in
    /// `Hello::features` (an older client cannot decode it); the same value
    /// is in `WorktreeEntry::pull_request` for every client.
    WorktreePullRequest {
        /// The worktree.
        id: WorktreeId,
        /// Its project (for filtering).
        project: ProjectId,
        /// The pull request now, or `None` when the branch has none.
        pull_request: Option<Box<PullRequest>>,
    },
    /// A worktree was removed.
    WorktreeRemoved {
        /// The removed worktree.
        id: WorktreeId,
        /// Its project (for filtering).
        project: ProjectId,
    },
    /// A delegation was accepted or its record changed (phase, generation,
    /// result, notice delivery). Filtered like a session event of the
    /// delegating parent.
    DelegationUpserted(Delegation),
    /// A session's plugin selection changed, or its harness applied it.
    /// Filtered like an upsert of that session.
    SessionPlugins(SessionPluginsInfo),
    /// A session's skills and commands changed (its harness reported a new
    /// list, or its plugin selection did). Sent only to subscriptions that
    /// list the session in [`SubscriptionFilter::sessions`] **and** set
    /// [`SubscriptionFilter::include_commands`]: the set is large next to
    /// every other event and only the session on screen needs it.
    SessionCommands(SessionCommands),
    /// A catalog changed: re-read it if it is on screen, else do nothing. An
    /// **invalidation** (which list, not the new list): the lists are large
    /// next to every other event or rarely shown, and the read a page makes
    /// when it opens is the one that refreshes it. Sent only to subscriptions
    /// that set [`SubscriptionFilter::include_catalogs`], so an older client
    /// never receives it; a per-project catalog is filtered like the
    /// project's other events. A request announces each catalog it changed
    /// once, however many entries it touched.
    CatalogChanged(Catalog),
    /// A scheduled send was created or changed state, time or text. Filtered
    /// like an event of its session. Sent only to connections that listed
    /// `feature::SCHEDULED_SENDS` in `Hello::features` (an older client
    /// cannot decode it).
    ScheduledSendUpserted(Box<fleet_core::scheduled::ScheduledSend>),
    /// A worktree group was created or changed (label, color, retain,
    /// order). Filtered like a worktree event of its project. Sent only to
    /// connections that listed `feature::WORKTREE_GROUPS` in
    /// `Hello::features` (an older client cannot decode it).
    WorktreeGroupUpserted(WorktreeGroup),
    /// A worktree group was deleted (its worktrees had left it, or were
    /// taken out first; their `worktree_upserted` events come before this).
    /// Gated like `worktree_group_upserted`.
    WorktreeGroupRemoved {
        /// The deleted group.
        id: WorktreeGroupId,
        /// Its project (for filtering).
        project: ProjectId,
    },
    /// The client's view is stale: discard it and re-list.
    SnapshotRequired {
        /// Why.
        reason: SnapshotReason,
    },
}

impl EventBody {
    /// Every `type` tag an event can have on the wire, in declaration order.
    pub const TYPES: &'static [&'static str] = &[
        "session",
        "session_upserted",
        "project_upserted",
        "project_removed",
        "worktree_upserted",
        "worktree_status",
        "worktree_pull_request",
        "worktree_removed",
        "delegation_upserted",
        "session_plugins",
        "snapshot_required",
        "session_commands",
        "catalog_changed",
        "scheduled_send_upserted",
        "worktree_group_upserted",
        "worktree_group_removed",
        "background_job_finished",
        "session_panel_changed",
    ];

    /// The wire `type` tag of this event (for logs and metrics).
    #[must_use]
    pub const fn type_name(&self) -> &'static str {
        match self {
            Self::SessionPanelChanged { .. } => "session_panel_changed",
            Self::Session { .. } => "session",
            Self::SessionUpserted(_) => "session_upserted",
            Self::ProjectUpserted(_) => "project_upserted",
            Self::ProjectRemoved { .. } => "project_removed",
            Self::WorktreeUpserted(_) => "worktree_upserted",
            Self::WorktreeStatus { .. } => "worktree_status",
            Self::WorktreePullRequest { .. } => "worktree_pull_request",
            Self::WorktreeRemoved { .. } => "worktree_removed",
            Self::DelegationUpserted(_) => "delegation_upserted",
            Self::SessionPlugins(_) => "session_plugins",
            Self::SessionCommands(_) => "session_commands",
            Self::CatalogChanged(_) => "catalog_changed",
            Self::ScheduledSendUpserted(_) => "scheduled_send_upserted",
            Self::WorktreeGroupUpserted(_) => "worktree_group_upserted",
            Self::WorktreeGroupRemoved { .. } => "worktree_group_removed",
            Self::BackgroundJobFinished { .. } => "background_job_finished",
            Self::SnapshotRequired { .. } => "snapshot_required",
        }
    }
}

impl EventBody {
    /// The form of this event for a connection that decodes only `shapes`
    /// (its `Hello` features), or `None` when the connection decodes it as
    /// it is. Without structured questions (`feature::APPROVAL_QUESTIONS`)
    /// an approval with the `questions` subject, or resolved with `answers`,
    /// is downgraded (see `fleet_core::question`); without proposed plans
    /// (`feature::APPROVAL_PLAN`) an approval with the `plan` subject is (see
    /// `fleet_core::plan`). Checked per event on the way out; allocates only
    /// for the events it changes.
    #[must_use]
    pub fn downgraded_for(&self, shapes: ApprovalShapes) -> Option<Self> {
        let Self::Session { project, event } = self else {
            return None;
        };
        let kind = match &event.kind {
            EventKind::ApprovalRequested { request } => EventKind::ApprovalRequested {
                request: request.downgraded_for(shapes)?,
            },
            EventKind::ApprovalResolved { request, decision } if !shapes.questions => {
                EventKind::ApprovalResolved {
                    request: *request,
                    decision: decision.downgraded()?,
                }
            }
            _ => return None,
        };
        Some(Self::Session {
            project: *project,
            event: SessionEvent {
                session: event.session,
                seq: event.seq,
                at: event.at,
                kind,
            },
        })
    }
}

impl EventBody {
    /// Hides the key in the address of a repository.
    pub fn hide_keys(&mut self) {
        if let Self::ProjectUpserted(project) = self {
            project.source.hide_key();
        }
    }

    /// Downgrades lifecycle items without changing their identity or ordering.
    #[must_use]
    pub fn downgraded_for_lifecycle(&self) -> Option<Self> {
        let Self::Session { project, event } = self else {
            return None;
        };
        let EventKind::ItemUpserted { item } = &event.kind else {
            return None;
        };
        Some(Self::Session {
            project: *project,
            event: SessionEvent {
                kind: EventKind::ItemUpserted {
                    item: item.downgraded_lifecycle()?,
                },
                ..event.clone()
            },
        })
    }

    /// The form of this event for a connection that does not understand the
    /// turn-end and notice rows (`feature::TURN_OUTCOMES`), or `None` when it
    /// already is one such a connection decodes (see
    /// `fleet_core::event::Item::downgraded`). Checked per event on the way
    /// out; allocates only for the items it changes.
    #[must_use]
    pub fn downgraded_for_turn_outcomes(&self) -> Option<Self> {
        let Self::Session { project, event } = self else {
            return None;
        };
        let EventKind::ItemUpserted { item } = &event.kind else {
            return None;
        };
        Some(Self::Session {
            project: *project,
            event: SessionEvent {
                session: event.session,
                seq: event.seq,
                at: event.at,
                kind: EventKind::ItemUpserted {
                    item: item.downgraded()?,
                },
            },
        })
    }
}

/// Downgrades every turn-end and notice item in `items` in place (a page of
/// transcript, for a connection that does not understand them; see
/// [`EventBody::downgraded_for_turn_outcomes`]).
pub fn downgrade_items(items: &mut [Item]) {
    for item in items {
        if let Some(older) = item.downgraded() {
            *item = older;
        }
    }
}

/// Downgrades, in place, every request in `requests` a connection that
/// decodes only `shapes` does not understand (the pending approvals of a
/// snapshot; see [`EventBody::downgraded_for`]).
pub fn downgrade_approvals(requests: &mut [ApprovalRequest], shapes: ApprovalShapes) {
    if shapes.all() {
        return;
    }
    for request in requests {
        if let Some(older) = request.downgraded_for(shapes) {
            *request = older;
        }
    }
}

/// Which entity families a subscription wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default)]
pub struct Topics {
    /// Session upserts and session events.
    pub sessions: bool,
    /// Project upserts/removals.
    pub projects: bool,
    /// Worktree upserts, status changes and removals.
    pub worktrees: bool,
    /// Session rows only, including hidden rows. Does not enable session
    /// events, items, deltas or command sets. Omitted while off so existing
    /// subscriptions keep their wire shape.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub session_rows: bool,
}

impl Topics {
    /// Every original topic. The additive row-only topic stays off so
    /// missing fields retain the behavior of existing subscriptions.
    pub const ALL: Self = Self {
        sessions: true,
        projects: true,
        worktrees: true,
        session_rows: false,
    };
    /// No topic (only `SnapshotRequired` is ever delivered, and catalog
    /// changes when [`SubscriptionFilter::include_catalogs`] asks for them).
    pub const NONE: Self = Self {
        sessions: false,
        projects: false,
        worktrees: false,
        session_rows: false,
    };
}

impl Default for Topics {
    fn default() -> Self {
        Self::ALL
    }
}

/// Server-side event filter for a subscription.
///
/// Scoping rules (`matches` allocates nothing and does at most two binary
/// searches):
///
/// - `projects` and `sessions` narrow *scope*. Both empty means everything.
///   Project and worktree events match on `projects` alone (empty = all).
///   Session upserts and session events match when the session is listed in
///   `sessions` **or** belongs to a listed project; when both lists are empty
///   they match.
/// - [`Topics`] switch entity families off. `session_rows` adds session
///   upserts without session events; `sessions` still delivers both.
/// - Streaming deltas ([`fleet_core::EventKind::ItemDelta`]) are delivered
///   only when `include_deltas` is set.
/// - [`EventBody::SessionCommands`] is delivered only when `include_commands`
///   is set **and** the session is listed in `sessions` (never by project
///   scope or "everything"): a fleet of thousands of sessions must not
///   broadcast every session's command list to every subscriber.
/// - [`EventBody::CatalogChanged`] is delivered only when `include_catalogs`
///   is set (an older client never sets it, so it never receives a variant
///   it cannot decode). A daemon-wide catalog then always matches; a
///   project's catalog matches on `projects` alone, like the project's own
///   events. [`Topics`] do not apply: the opt-in is the switch.
/// - [`EventBody::SnapshotRequired`] always matches.
///
/// # Bounds and ordering
///
/// `projects` and `sessions` hold at most [`SubscriptionFilter::MAX_IDS`]
/// entries each ([`SubscriptionFilter::validate`]; the daemon answers
/// `InvalidRequest` beyond that), because every published event is matched
/// against every subscription's filter under the bus lock. The lists are
/// searched by binary search, so they must be **sorted ascending without
/// duplicates**: [`SubscriptionFilter::normalize`] does that (the daemon
/// normalizes at subscribe, so clients may send them in any order; the wire
/// shape is a plain list either way). `matches` debug-asserts the invariant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SubscriptionFilter {
    /// Projects to follow (empty = all). At most [`Self::MAX_IDS`].
    pub projects: Vec<ProjectId>,
    /// Sessions to follow in addition to the sessions of `projects`
    /// (empty = no extra restriction). At most [`Self::MAX_IDS`].
    pub sessions: Vec<SessionId>,
    /// Whether lossy streaming deltas are wanted.
    pub include_deltas: bool,
    /// Whether `session_commands` events are wanted for the listed
    /// `sessions` (see the type docs).
    pub include_commands: bool,
    /// Whether `catalog_changed` events are wanted (see the type docs). Left
    /// off the wire when unset, so a filter that does not ask encodes as it
    /// did before the field.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub include_catalogs: bool,
    /// Opt in to daemon-owned job completions.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub include_jobs: bool,
    /// Entity families wanted.
    pub topics: Topics,
}

impl Default for SubscriptionFilter {
    fn default() -> Self {
        Self {
            projects: Vec::new(),
            sessions: Vec::new(),
            include_deltas: false,
            include_commands: false,
            include_catalogs: false,
            include_jobs: false,
            topics: Topics::ALL,
        }
    }
}

impl SubscriptionFilter {
    /// Most entries `projects` and `sessions` may each hold.
    pub const MAX_IDS: usize = 256;

    /// Checks the size bounds.
    ///
    /// # Errors
    ///
    /// A message naming the list that is too long.
    pub fn validate(&self) -> Result<(), String> {
        for (name, len) in [
            ("projects", self.projects.len()),
            ("sessions", self.sessions.len()),
        ] {
            if len > Self::MAX_IDS {
                return Err(format!(
                    "subscription filter lists at most {} {name}, got {len}",
                    Self::MAX_IDS
                ));
            }
        }
        Ok(())
    }

    /// Sorts and de-duplicates both lists (the form `matches` requires).
    pub fn normalize(&mut self) {
        self.projects.sort_unstable();
        self.projects.dedup();
        self.sessions.sort_unstable();
        self.sessions.dedup();
    }

    /// Whether `body` should be delivered to a subscription with this filter.
    #[must_use]
    pub fn matches(&self, body: &EventBody) -> bool {
        match body {
            EventBody::SessionPanelChanged { session, project } => {
                self.matches_session_activity(*session, *project)
            }
            EventBody::BackgroundJobFinished {
                session, project, ..
            } => {
                self.include_jobs
                    && self.topics.sessions
                    && self.session_in_scope(*session, *project)
            }
            EventBody::Session { project, event } => {
                self.topics.sessions
                    && (self.include_deltas || !event.kind.is_delta())
                    && self.session_in_scope(event.session, *project)
            }
            EventBody::SessionUpserted(session) => {
                (self.topics.sessions || self.topics.session_rows)
                    && self.session_in_scope(session.id, session.project_id)
            }
            EventBody::ProjectUpserted(Project { id, .. }) | EventBody::ProjectRemoved { id } => {
                self.topics.projects && self.project_in_scope(*id)
            }
            EventBody::WorktreeUpserted(Worktree {
                project_id: project,
                ..
            })
            | EventBody::WorktreeStatus { project, .. }
            | EventBody::WorktreePullRequest { project, .. }
            | EventBody::WorktreeRemoved { project, .. }
            | EventBody::WorktreeGroupUpserted(WorktreeGroup {
                project_id: project,
                ..
            })
            | EventBody::WorktreeGroupRemoved { project, .. } => {
                self.topics.worktrees && self.project_in_scope(*project)
            }
            EventBody::DelegationUpserted(d) => {
                self.topics.sessions && self.session_in_scope(d.parent, d.project)
            }
            EventBody::SessionPlugins(info) => {
                self.topics.sessions && self.session_in_scope(info.session, info.project)
            }
            EventBody::ScheduledSendUpserted(send) => {
                self.topics.sessions && self.session_in_scope(send.session, send.project)
            }
            EventBody::SessionCommands(set) => self.wants_commands(set.session),
            EventBody::CatalogChanged(catalog) => {
                self.include_catalogs
                    && catalog
                        .project()
                        .is_none_or(|project| self.project_in_scope(project))
            }
            EventBody::SnapshotRequired { .. } => true,
        }
    }

    /// Whether `session_commands` events of `session` are wanted: it is
    /// listed in `sessions` and the subscription asked for command sets.
    #[must_use]
    pub fn wants_commands(&self, session: SessionId) -> bool {
        self.topics.sessions
            && self.include_commands
            && self.sessions.binary_search(&session).is_ok()
    }

    /// Whether a streaming delta for `session` should be delivered to a
    /// subscription with this filter (the delta-lane counterpart of
    /// [`SubscriptionFilter::matches`]).
    #[must_use]
    pub fn matches_delta(&self, session: SessionId, project: Option<ProjectId>) -> bool {
        self.include_deltas && self.matches_session_activity(session, project)
    }

    /// Whether the subscription follows the session's transcript and events.
    #[must_use]
    pub fn matches_session_activity(&self, session: SessionId, project: Option<ProjectId>) -> bool {
        self.topics.sessions && self.session_in_scope(session, project)
    }

    fn project_in_scope(&self, project: ProjectId) -> bool {
        self.debug_check_sorted();
        self.projects.is_empty() || self.projects.binary_search(&project).is_ok()
    }

    fn session_in_scope(&self, session: SessionId, project: Option<ProjectId>) -> bool {
        self.debug_check_sorted();
        if self.projects.is_empty() && self.sessions.is_empty() {
            return true;
        }
        self.sessions.binary_search(&session).is_ok()
            || project.is_some_and(|p| self.projects.binary_search(&p).is_ok())
    }

    fn debug_check_sorted(&self) {
        debug_assert!(
            self.projects.is_sorted() && self.sessions.is_sorted(),
            "SubscriptionFilter lists must be normalized (sorted) before matching"
        );
    }
}
