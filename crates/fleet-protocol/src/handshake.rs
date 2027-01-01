//! Handshake messages: `Hello` -> `Challenge` -> `Auth` -> `Welcome`.

use std::fmt;

use compact_str::CompactString;
use fleet_core::{SessionId, Timestamp};
use rand::RngExt as _;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::auth::{Nonce, Proof};
use crate::event::{Epoch, EventBody};
use crate::frame::Codec;
use crate::request::RequestBody;
use crate::version::ProtocolRange;

/// What kind of program is connecting.
///
/// Forward-compatible: kinds this build does not know decode as
/// [`ClientKind::Other`] (which is what "anything else" means).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientKind {
    /// The desktop app.
    Gui,
    /// The `fleet` command line.
    Cli,
    /// `fleet serve mcp`, the stdio MCP bridge.
    McpStdio,
    /// An HTTP MCP bridge.
    McpHttp,
    /// fleetd's in-process Remote Control host (`fleet-remote`).
    /// Self-described: the daemon treats a connection as remote only when it
    /// proves the per-run remote secret (`Auth.remote`). It refuses this kind
    /// at the handshake without that proof.
    Remote,
    /// Anything else, including kinds newer than this build.
    #[serde(other)]
    Other,
}

/// Self-description a client sends in [`Hello`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientInfo {
    /// Kind of client.
    pub kind: ClientKind,
    /// Program name (for logs and status output).
    pub name: CompactString,
    /// Program version.
    pub version: CompactString,
}

/// First message from a client.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    /// Protocol versions the client can speak.
    pub protocol: ProtocolRange,
    /// Codec the client will use for its frames; the daemon answers in kind.
    pub codec: Codec,
    /// Who is connecting.
    pub client: ClientInfo,
    /// Optional [`feature`]s this client understands, for the ones that
    /// change what the daemon *sends* (e.g. [`feature::APPROVAL_QUESTIONS`]):
    /// a connection that does not list one gets the older shape. Absent from
    /// older clients, and left off the wire when empty so a client that
    /// lists none encodes as before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<CompactString>,
    /// Random per-connection nonce chosen by the client for challenge proof binding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_nonce: Option<Nonce>,
    /// Session id for a session-credential caller, selecting the matching server proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionId>,
}

impl Hello {
    /// Whether the client listed `feature`.
    #[must_use]
    pub fn understands(&self, feature: &str) -> bool {
        self.features.iter().any(|f| f == feature)
    }

    /// The approval shapes the client decodes (what the daemon downgrades
    /// for it is the rest).
    #[must_use]
    pub fn approval_shapes(&self) -> fleet_core::event::ApprovalShapes {
        fleet_core::event::ApprovalShapes {
            questions: self.understands(feature::APPROVAL_QUESTIONS),
            plans: self.understands(feature::APPROVAL_PLAN),
        }
    }
}

/// The daemon's reply to [`Hello`]: a nonce to be proven against the token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Challenge {
    /// Random per-connection nonce.
    pub nonce: Nonce,
    /// Protocol versions the daemon supports.
    pub server_protocol: ProtocolRange,
    /// Daemon process id bound into the challenge server proofs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_pid: Option<u32>,
    /// Per-instance identifier bound into `server_proof`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<Nonce>,
    /// Server-side token proof bound to `client_nonce`, `nonce`, `daemon_pid`, and `instance_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_proof: Option<Proof>,
    /// Server-side session proof when `Hello.session` names a known session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_server_proof: Option<Proof>,
    /// Server-side remote proof when the daemon holds a remote credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_server_proof: Option<Proof>,
}

/// The client's answer to a [`Challenge`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Auth {
    /// `HMAC-SHA256(token, nonce)`.
    pub proof: Proof,
    /// Proof of a session credential; a valid one makes this connection that session's, whatever `proof` says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionProof>,
    /// Proof that fleetd's in-process Remote Control host holds this run's
    /// remote secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteProof>,
}

/// Proof of the per-run Remote Control secret over the daemon's challenge
/// nonce.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteProof {
    /// `HMAC-SHA256(remote secret, nonce)`.
    pub proof: Proof,
    /// The paired device and remote session this connection acts for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub controller: Option<RemoteController>,
}

/// A remote controller authenticated by the relay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteController {
    /// The paired device the connection acts for.
    pub device: String,
    /// The kind authenticated by the relay.
    pub kind: fleet_core::remote::RemoteKind,
    /// The host's session id.
    pub session: String,
    /// True only for a hosted session admitted through a valid delegation.
    /// A browser and the undelegated hosted root are `false`. Nothing reads
    /// it yet; later phases refuse writes to the undelegated hosted root by
    /// it. Additive: an older shape decodes as `false`, and `false` is left
    /// off the wire.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delegated: bool,
}

/// Per-run secret shared only with fleetd's in-process Remote Control host.
pub struct RemoteSecret(Zeroizing<[u8; 32]>);

impl RemoteSecret {
    /// Generates a fresh 32-byte secret.
    #[must_use]
    pub fn generate() -> Self {
        let mut bytes = Zeroizing::new([0; 32]);
        rand::rng().fill(&mut *bytes);
        Self(bytes)
    }

    /// Computes `HMAC-SHA256(remote secret, nonce)`.
    #[must_use]
    pub fn proof(&self, nonce: &Nonce) -> Proof {
        Proof::compute(&self.0[..], nonce)
    }

    /// Checks the proof in constant time.
    #[must_use]
    pub fn verify(&self, nonce: &Nonce, proof: &Proof) -> bool {
        proof.verify(&self.0[..], nonce)
    }

    /// Computes the server-side challenge proof bound to both nonces and `daemon_pid`.
    #[must_use]
    pub fn server_proof(
        &self,
        client_nonce: &Nonce,
        server_nonce: &Nonce,
        daemon_pid: u32,
    ) -> Proof {
        crate::auth::server_remote_proof(&self.0[..], client_nonce, server_nonce, daemon_pid)
    }

    /// Checks a server-side remote challenge proof in constant time.
    #[must_use]
    pub fn verify_server_proof(
        &self,
        client_nonce: &Nonce,
        server_nonce: &Nonce,
        daemon_pid: u32,
        proof: &Proof,
    ) -> bool {
        crate::auth::verify_server_remote_proof(
            &self.0[..],
            client_nonce,
            server_nonce,
            daemon_pid,
            proof,
        )
    }
}

impl fmt::Debug for RemoteSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RemoteSecret([redacted])")
    }
}

/// Proof of a session-scoped credential over the daemon's challenge nonce.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionProof {
    /// The session this connection represents.
    pub session: SessionId,
    /// `HMAC-SHA256(session secret, nonce)`.
    pub proof: Proof,
}

/// Identity of the running daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonInfo {
    /// Process id.
    pub pid: u32,
    /// Build version.
    pub version: CompactString,
    /// When this daemon process started.
    pub started_at: Timestamp,
    /// The build supplied at runtime by the daemon entrypoint, so a
    /// client can tell a daemon left running from an older build from its own.
    /// Absent from a daemon that predates the field, which is itself the
    /// answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build: Option<CompactString>,
}

/// What this daemon serves, so a client can adapt instead of probing.
///
/// Names are the wire tags: request `method` names ([`RequestBody::METHODS`]),
/// [`EventBody`] type tags, and daemon-defined feature flags (opt-in
/// capabilities such as extra lanes; none are defined yet). A client must
/// ignore entries it does not recognise. An empty manifest (an older daemon)
/// means "unknown", not "nothing supported".
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Manifest {
    /// Request methods the daemon serves.
    pub methods: Vec<CompactString>,
    /// Event types the daemon may push at the negotiated version.
    pub events: Vec<CompactString>,
    /// Optional feature flags.
    pub features: Vec<CompactString>,
}

impl Manifest {
    /// The manifest of this build: every method and event it knows, and the
    /// optional [`feature`]s it serves.
    #[must_use]
    pub fn current() -> Self {
        Self {
            methods: RequestBody::METHODS.iter().map(|m| (*m).into()).collect(),
            events: EventBody::TYPES.iter().map(|e| (*e).into()).collect(),
            features: feature::ALL.iter().map(|f| (*f).into()).collect(),
        }
    }

    /// Whether the daemon advertises `method`.
    #[must_use]
    pub fn serves_method(&self, method: &str) -> bool {
        self.methods.iter().any(|m| m == method)
    }

    /// Whether the daemon may push events of type `event` (an
    /// [`EventBody::TYPES`] tag), e.g. `catalog_changed`: a client that
    /// would otherwise re-read a list after its own change leaves that to
    /// the event.
    #[must_use]
    pub fn serves_event(&self, event: &str) -> bool {
        self.events.iter().any(|e| e == event)
    }

    /// Whether the daemon advertises `feature`.
    #[must_use]
    pub fn has_feature(&self, feature: &str) -> bool {
        self.features.iter().any(|f| f == feature)
    }
}

/// Optional features a daemon advertises in [`Manifest::features`]: behavior
/// of an existing method that an older daemon silently lacks (it ignores the
/// new field), so a client cannot tell from the method list alone.
pub mod feature {
    /// `add_project` honours `seed_from`.
    pub const ADD_PROJECT_SEED_FROM: &str = "add_project.seed_from";

    /// `retry_project` honours `default_branch`.
    pub const RETRY_PROJECT_DEFAULT_BRANCH: &str = "retry_project.default_branch";

    /// `Session.background`: sessions carry the live agent's background
    /// tasks. An older daemon sends none, which a client cannot tell from
    /// "nothing is running in the background".
    pub const SESSION_BACKGROUND: &str = "session.background";

    /// `list_endpoints` carries each profile's `default_for` and
    /// `connection`, and `test_endpoint` the failure reason, the models the
    /// upstream listed and the proxy version. An older daemon sends none,
    /// which a client cannot tell from "no defaults" and "no models".
    pub const ENDPOINT_DETAILS: &str = "endpoint.details";

    /// Client accepts Gemini and unknown API values in endpoint listings.
    pub const ENDPOINT_API_EXTENSIONS: &str = "endpoint.api_extensions";

    /// `send_turn` atomically honours `if_state` and `steer`.
    pub const SEND_TURN_OPTIONS: &str = "send_turn.options";

    /// The client understands a `TurnQueued` reply instead of waiting for
    /// `TurnStarted` when a person's send needs a delegate slot.
    /// A daemon advertising this feature also honours `send_turn.if_busy`.
    pub const QUEUED_TURN_REPLIES: &str = "send_turn.queued_reply";
    pub const REPLAYED_TURN_REPLIES: &str = "send_turn.replayed_reply";

    /// The peer supports held replies to `send_turn`.
    pub const HELD_TURN_REPLIES: &str = "send_turn.held_reply";

    /// `send_turn` supports explicit `meta.next_turn` on every harness.
    pub const NEXT_TURN: &str = "send_turn.next_turn";

    /// `send_turn` and `steer` honour `TurnInput::attachments` (and
    /// `stage_attachment` takes uploads). An older daemon ignores the field
    /// and would send the text without the files, so a client never attaches
    /// without this feature.
    pub const TURN_ATTACHMENTS: &str = "turn.attachments";

    /// Session rows, creation and settings honour inference speed.
    pub const SESSION_SPEED: &str = "session.speed";
    pub const SESSION_NATIVE_SUBAGENTS: &str = "session.disable_native_subagents";
    pub const SESSION_SELECT: &str = "session.select";
    pub const SESSION_ROUTED_SELECT: &str = "session.routed_select";

    /// `update_session_settings` honours `permission_mode`.
    pub const SESSION_SETTINGS_PERMISSION_MODE: &str = "update_session_settings.permission_mode";

    /// The daemon stores a choice of Claude setting sources
    /// (`get_claude_setting_sources`, `set_claude_setting_sources`) and
    /// passes it to every Claude process it starts afterwards. What a client
    /// gates its control on: without it the sources are whatever
    /// `config.toml` says, fixed for the daemon's life.
    pub const CLAUDE_SETTING_SOURCES: &str = "claude.setting_sources";

    /// `remove_project` refuses to delete local work, and honours `force`.
    pub const REMOVE_PROJECT_FORCE: &str = "remove_project.force";
    /// `update_project` honours `source` (a git URL of the same repository).
    pub const UPDATE_PROJECT_SOURCE: &str = "update_project.source";
    /// `update_project` accepts an explicit opt-in for unrelated source history.
    pub const UPDATE_PROJECT_ALLOW_UNRELATED_HISTORY: &str =
        "update_project.allow_unrelated_history";

    /// The daemon stores agent limits (`get_limits`, `set_limits`) over
    /// `config.toml` and applies a change without a restart where it can.
    /// What a client gates its editor on: without it the limits are whatever
    /// `config.toml` says, fixed for the daemon's life.
    pub const DAEMON_LIMITS: &str = "daemon.limits";

    /// The daemon stores one account-proxy (`CLIProxyAPI`) connection
    /// (`get_account_proxy`, `set_account_proxy`, `test_account_proxy`,
    /// `remove_account_proxy`): a base URL and an optional client-key
    /// reference, checked before it is saved and used to discover models.
    /// What a client gates its connection editor on.
    pub const ACCOUNT_PROXY_CONNECTION: &str = "account_proxy.connection";

    /// Managed MCP selection and injection.
    pub const MCP_SERVERS_SELECTION: &str = "mcp_servers.selection";
    /// Person-only changes to session and project extension approvals.
    pub const EXTENSION_CONSENT: &str = "extensions.consent";
    pub const EXTENSION_COPIES: &str = "extensions.copies";
    pub const EXTENSION_PANEL: &str = "extensions.panel";
    pub const EXTENSION_PANEL_CHANGED: &str = "extensions.panel_changed";
    pub const EXTENSION_PRESS: &str = "extensions.press";
    pub const EXTENSION_APPROVAL_SNAPSHOT: &str = "extensions.approval_snapshot";
    /// The daemon stores a catalog of managed MCP servers and supports the
    /// catalog read and mutation requests.
    pub const MCP_SERVERS_CATALOG: &str = "mcp_servers.catalog";

    /// Fleet-owned managed MCP sign-in, refresh and auth gateway.
    pub const MCP_SERVERS_OAUTH: &str = "mcp_servers.oauth";

    /// Structured questions: approvals with the `questions` subject
    /// (`fleet_core::question`) and the `answers` decision. Both ways: the
    /// daemon advertises it, and a client lists it in `Hello::features` to be
    /// sent the new shapes; a connection that does not gets each question
    /// downgraded to the `question` subject and each answer to `answered`
    /// text, and may answer in those forms. A client sends `answers` only to
    /// a daemon that advertises it (an older one cannot decode them).
    pub const APPROVAL_QUESTIONS: &str = "approval.questions";

    /// Proposed plans: approvals with the `plan` subject (`fleet_core::plan`,
    /// a Codex plan-mode proposal), which the daemon answers by implementing
    /// the plan or sending feedback. Both ways, like
    /// [`APPROVAL_QUESTIONS`]: a connection that does not list it gets each
    /// one as a `question` subject with the same options (implement, keep
    /// planning) and may answer with those or with free text (read as
    /// feedback).
    pub const APPROVAL_PLAN: &str = "approval.plan";

    /// `move_project`, `move_worktree` and `move_session`: the user's order
    /// of projects, worktrees and sessions is daemon state
    /// (`Project::rank`, `Worktree::rank`, `Session::tab_order`). A client
    /// offers reordering only when this is advertised.
    pub const REORDER: &str = "reorder";

    /// Turn outcomes after the fact. The daemon keeps how each session's last
    /// turn ended on the row (`Session.last_turn`) and writes a turn-end row
    /// (`ItemBody::TurnEnd`) into the transcript for a turn that failed or was
    /// interrupted, and an item for each error notice (`ItemBody::Notice`).
    /// Both ways: the daemon advertises it, and a client lists it in
    /// `Hello::features` to be sent the new item kinds; a connection that does
    /// not gets each one as a system message with the same words
    /// (`fleet_core::event::Item::downgraded`). A client that does not see it
    /// advertised talks to a daemon that never reports a last turn, which is
    /// not the same as "it completed".
    pub const TURN_OUTCOMES: &str = "turn.outcomes";

    /// Timestamped session creation and state-change transcript entries.
    /// Clients opt in through `Hello::features`; older clients receive system messages.
    pub const SESSION_LIFECYCLE: &str = "session.lifecycle";
    /// Durable proxy account transitions, with labels only on local GUI connections.
    pub const SESSION_ACCOUNTS: &str = "session.accounts";
    /// Harness handoff: `update_session_settings` takes `handoff` (a tagged
    /// [`HandoffChange`](crate::HandoffChange): `queue` with `harness` and
    /// `force`, or `cancel`); `Session.handoff` holds the pending record; and
    /// `ItemBody::HarnessTransition` marks each handoff in the transcript.
    /// Both ways: a client lists it to receive the item (an older client gets
    /// a system message with the same words), and checks that the daemon
    /// advertises it before it sends a handoff (an older daemon ignores the
    /// fields, and would apply a model meant for the new harness to the old
    /// one).
    pub const SESSION_HANDOFF: &str = "session.handoff";
    /// The daemon accepts labels on create. A client that lists the feature also
    /// reads `session_labels` transcript items.
    pub const SESSION_LABELS: &str = "session.labels";
    /// A forced handoff stops only the tasks its `covers` names (the daemon
    /// never adds one), and none while the harness reports more work than
    /// it lists. A client checks it before it sends `force`: an older daemon
    /// takes the running tasks for a missing list and has no truncation
    /// check, so its force can stop work nobody was shown.
    pub const SESSION_HANDOFF_NAMED_FORCE: &str = "session.handoff_named_force";
    /// Opt-in read-time account labels, restricted to the local GUI Unix socket.
    pub const SESSION_ACCOUNT_LABELS: &str = "session.account_labels";
    /// `Delegation.waiting_on`: a delegation waiting for admission names the
    /// limit it waits on (a slot of its tree, or a live session of the
    /// daemon), and one blocked by the daemon's live-session limit waits
    /// `queued` instead of failing. An older daemon sends none, which a
    /// client cannot tell from "waits on nothing". Old clients ignore the
    /// field, so nothing is gated on `Hello::features`.
    pub const DELEGATION_WAITING_ON: &str = "delegation.waiting_on";
    /// `WorktreeStatus.diff`: lines changed in a worktree, committed since
    /// the merge base with the default branch and uncommitted. Old clients
    /// ignore the field and an older daemon never sends it, so nothing is
    /// gated on `Hello::features`; a client tells "not computed yet" from
    /// "not served" by this flag.
    pub const WORKTREE_DIFF_STATS: &str = "worktree.diff_stats";
    /// `Worktree.created_by`: how a worktree was first created or attached.
    /// The field is sent to everyone and ignored by old clients. An older
    /// daemon omits it, so clients use this flag to distinguish legacy rows
    /// with unknown attribution from a daemon that does not record it.
    pub const WORKTREE_CREATED_BY: &str = "worktree.created_by";
    /// `Worktree.created_by.session` records the daemon-attributed session
    /// caller for CLI and MCP worktree requests, and `agent` identifies agent
    /// callers that could not be attributed to a session. An older daemon
    /// omits these fields, so clients should only rely on them when this is
    /// advertised.
    pub const WORKTREE_CREATED_BY_SESSION: &str = "worktree.created_by.session";
    /// GitHub pull requests of worktree branches: `WorktreeEntry.pull_request`,
    /// `DaemonStatus.github`, and the `worktree_pull_request` event. Both
    /// ways: the daemon advertises it, and a client lists it in
    /// `Hello::features` to be sent the event (an older client cannot decode
    /// a new event variant); the fields are sent to everyone and ignored by
    /// older clients.
    pub const WORKTREE_PULL_REQUEST: &str = "worktree.pull_request";
    /// Tracked worktree comparison overrides and the get/set base methods.
    pub const WORKTREE_BASE_BRANCH: &str = "worktree.base_branch";
    /// Worktree reuse: `recycle_worktree`, `reuse_worktree`,
    /// `worktree_hints`, `UpdateProject.reuse`, `Worktree.recyclable_since`, `Project.reuse`
    /// and `CreationKind::Reuse`. The fields are sent to everyone and ignored
    /// by older clients; a client checks this before sending the requests
    /// (an older daemon ignores `UpdateProject.reuse`).
    pub const WORKTREE_REUSE: &str = "worktree.reuse";
    /// Worktree groups: `list_worktree_groups`, `set_worktree_group`,
    /// `update_worktree_group`, `remove_worktree_group`,
    /// `move_worktree_group`, `create_worktree.group`, `Worktree.group`, and
    /// the `worktree_group_upserted` / `worktree_group_removed` events. Both
    /// ways: the daemon advertises it, and a client lists it in
    /// `Hello::features` to be sent the events (an older client cannot
    /// decode a new event variant); `Worktree.group` is sent to everyone and
    /// ignored by older clients. A client refuses to send
    /// `create_worktree.group` without it, since an older daemon ignores it.
    pub const WORKTREE_GROUPS: &str = "worktree.groups";
    /// Sessions a daemon shutdown (or crash) interrupted: `Session.interrupted`,
    /// `SessionFilter.interrupted`, `get_on_restart` / `set_on_restart`,
    /// `resume_interrupted`, `dismiss_interrupted` and the `on_restart`
    /// catalog event. The field is sent to everyone and ignored by older
    /// clients; a client checks this before filtering on it (an older daemon
    /// ignores the filter) or offering the requests.
    pub const SESSIONS_INTERRUPTED: &str = "sessions.interrupted";
    /// Sessions a usage or rate limit stopped: `InterruptionCause::UsageLimit`
    /// with `Interruption.limit`, `SessionFilter.interrupted_cause`, the
    /// `cause` of `resume_interrupted` / `dismiss_interrupted`, and
    /// `InterruptedOutcome.queued`. A client refuses to send a `cause` (or
    /// `interrupted_cause`) without it: an older daemon ignores the field and
    /// would act on every interrupted session.
    pub const SESSIONS_USAGE_LIMITED: &str = "sessions.usage_limited";
    /// `fork_session`: a new session on a native fork of a session's
    /// conversation. A client offers forking only when this is advertised.
    pub const SESSION_FORK: &str = "session.fork";
    /// `compact_session`: compact a session's conversation in place, and
    /// `Notice::compaction` on compaction notices. A client offers compacting
    /// only when this is advertised.
    pub const SESSION_COMPACT: &str = "session.compact";
    /// Daemon can return a Codex thread-operation receipt; client can decode it.
    pub const SESSION_COMPACT_THREAD: &str = "session.compact.thread";
    /// Explicit authentication switching for an existing conversation.
    pub const SESSION_ENDPOINT: &str = "session.endpoint";
    /// The daemon classifies callers and accepts `Auth.session` proofs.
    pub const SESSION_CREDENTIALS: &str = "session.credentials";
    /// Scheduled sends: `schedule_send`, `list_scheduled_sends`,
    /// `get_scheduled_send`, `update_scheduled_send`, `cancel_scheduled_send`
    /// and the `scheduled_send_upserted` event. Both ways: the daemon
    /// advertises it, and a client lists it in `Hello::features` to be sent
    /// the event (an older client cannot decode a new event variant).
    pub const SCHEDULED_SENDS: &str = "scheduled_sends";

    /// Fixed intervals on `schedule_send`.
    pub const SCHEDULED_SENDS_RECURRING: &str = "scheduled_sends.recurring";
    /// A turn that fails on a usage or rate limit gets a resume scheduled
    /// (`ScheduledBy::UsageLimit`), and `get_usage_resume` /
    /// `set_usage_resume` with the `usage_resume` catalog event turn it on
    /// and off.
    pub const SCHEDULED_SENDS_USAGE_RESUME: &str = "scheduled_sends.usage_resume";
    /// Focused responses (`ItemBody::FocusedResponse`, written by the
    /// `fleet_send_focused_response` agent tool). Both ways: a client lists it
    /// in `Hello::features` to receive the item as it is; an older client
    /// gets an assistant message with the same text
    /// (`Item::downgraded_focused`).
    pub const ITEM_FOCUSED_RESPONSE: &str = "item.focused_response";
    /// Focus Mode: `Session.focus`, set with `update_session { focus }`. An
    /// older daemon ignores the field, so a client offers the toggle only when
    /// the daemon advertises this.
    pub const SESSION_FOCUS: &str = "session.focus";
    /// Pins: `Session.pinned`, `Worktree.pinned`, `update_session.pinned`,
    /// `update_worktree.pinned`, `SessionFilter.pinned` and
    /// `list_worktrees.pinned`. The fields are sent to everyone and ignored
    /// by older clients; a client checks this before it sends a pin or a
    /// pinned filter (an older daemon ignores them).
    pub const PINS: &str = "pins";

    /// Every feature this build serves.
    pub const ALL: &[&str] = &[
        ADD_PROJECT_SEED_FROM,
        REMOVE_PROJECT_FORCE,
        UPDATE_PROJECT_SOURCE,
        UPDATE_PROJECT_ALLOW_UNRELATED_HISTORY,
        RETRY_PROJECT_DEFAULT_BRANCH,
        SESSION_BACKGROUND,
        ENDPOINT_DETAILS,
        ENDPOINT_API_EXTENSIONS,
        TURN_ATTACHMENTS,
        SEND_TURN_OPTIONS,
        QUEUED_TURN_REPLIES,
        REPLAYED_TURN_REPLIES,
        HELD_TURN_REPLIES,
        NEXT_TURN,
        SESSION_SETTINGS_PERMISSION_MODE,
        SESSION_SPEED,
        SESSION_NATIVE_SUBAGENTS,
        SESSION_SELECT,
        SESSION_ROUTED_SELECT,
        CLAUDE_SETTING_SOURCES,
        DAEMON_LIMITS,
        ACCOUNT_PROXY_CONNECTION,
        APPROVAL_QUESTIONS,
        APPROVAL_PLAN,
        REORDER,
        TURN_OUTCOMES,
        SESSION_LIFECYCLE,
        SESSION_ACCOUNTS,
        SESSION_ACCOUNT_LABELS,
        SESSION_HANDOFF,
        SESSION_LABELS,
        SESSION_HANDOFF_NAMED_FORCE,
        DELEGATION_WAITING_ON,
        MCP_SERVERS_CATALOG,
        MCP_SERVERS_OAUTH,
        MCP_SERVERS_SELECTION,
        EXTENSION_CONSENT,
        EXTENSION_COPIES,
        EXTENSION_PANEL_CHANGED,
        EXTENSION_APPROVAL_SNAPSHOT,
        WORKTREE_DIFF_STATS,
        WORKTREE_CREATED_BY,
        WORKTREE_CREATED_BY_SESSION,
        WORKTREE_PULL_REQUEST,
        WORKTREE_BASE_BRANCH,
        WORKTREE_REUSE,
        SESSIONS_INTERRUPTED,
        SESSIONS_USAGE_LIMITED,
        SESSION_FORK,
        SESSION_COMPACT,
        SESSION_COMPACT_THREAD,
        SESSION_ENDPOINT,
        SESSION_CREDENTIALS,
        SCHEDULED_SENDS,
        SCHEDULED_SENDS_RECURRING,
        SCHEDULED_SENDS_USAGE_RESUME,
        WORKTREE_GROUPS,
        PINS,
        SESSION_FOCUS,
        ITEM_FOCUSED_RESPONSE,
    ];

    /// Whether this build serves `feature` (what a daemon advertises).
    #[must_use]
    pub fn serves(feature: &str) -> bool {
        ALL.contains(&feature)
    }
}

/// Sent once authentication succeeds; requests may follow.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Welcome {
    /// Negotiated protocol version for this connection.
    pub protocol: u32,
    /// Event-journal epoch; cursors from other epochs need a snapshot.
    pub epoch: Epoch,
    /// The daemon.
    pub daemon: DaemonInfo,
    /// What the daemon serves (empty when talking to a daemon without one).
    #[serde(default)]
    pub manifest: Manifest,
}
