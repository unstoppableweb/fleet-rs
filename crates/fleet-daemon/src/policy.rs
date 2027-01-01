//! What each method may be asked by whom (ARCHITECTURE §4, "Callers").
//!
//! [`authority`] classifies every [`RequestBody`] with no catch-all arm, so a
//! new method does not compile until it picks a row: in particular remote
//! control's `remote enable` and `pair` belong in
//! [`PersonOnly::AccountBinding`], and `OpenCanopyWeb` in
//! [`PersonOnly::AccountAccess`]. [`enforce`] refuses every person-only
//! method to a non-person caller, except the MCP sign-in methods on
//! [`AGENT_MCP_SIGN_IN`] to a local agent session when the person opted in
//! ([`AgentGrants`]). Remote Control reads and changes also require an
//! explicit entry in [`REMOTE_READS`] or [`REMOTE_CHANGES`].

use fleet_core::mcp_servers::McpServerName;
use fleet_protocol::RequestBody;
use fleet_protocol::error::ErrorCode;
use fleet_protocol::handshake::ClientInfo;

use crate::ctx::{Caller, Evidence};
use crate::error::{ServiceError, ServiceResult};

/// The only reads Remote Control may call. They read rows the mirror and
/// controllers show. Every other read is refused: several use stored
/// credentials, the network or the person's files (`refresh_canopy_account`,
/// `test_endpoint`, `scan_import`), or do work for the caller
/// (`refresh_worktree_status`, `discover_worktrees`).
pub const REMOTE_READS: &[&str] = &[
    "ping",
    "daemon_status",
    "subscribe",
    "unsubscribe",
    "list_projects",
    "list_worktrees",
    "list_sessions",
    "get_session",
    "get_session_detail",
    "get_transcript",
    "list_harnesses",
    "get_session_commands",
    "get_worktree_base",
    "list_worktree_groups",
];

/// Changes Remote Control may make. Later phases add `send_turn`,
/// `create_session`, `respond_approval`, `interrupt`, and `create_worktree`.
/// Until then, every remote change fails closed.
pub const REMOTE_CHANGES: &[&str] = &[];

/// These methods require a local agent's session ID, harness root and verified
/// process tree for the opt-in exception. The person enables it with
/// `[mcp_servers] agent_sign_in = true` in
/// `config.toml` ([`AgentGrants::mcp_sign_in`]): starting, waiting for,
/// finishing and cancelling a managed MCP server's OAuth sign-in. The person
/// still approves the sign-in in the browser. Signing out (`mcp_sign_out`)
/// stays the person's: it deletes a grant the person's sessions use and
/// revokes it at the provider. Every other account binding (Canopy, Remote
/// Control) stays the person's too.
pub const AGENT_MCP_SIGN_IN: &[&str] = &[
    "start_mcp_sign_in",
    "wait_mcp_sign_in",
    "finish_mcp_sign_in",
    "cancel_mcp_sign_in",
];

/// One exact operator grant for a read-only managed MCP tool.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpCliReadGrant {
    /// Managed MCP server name.
    pub server: McpServerName,
    /// Catalog revision captured by the operator.
    pub revision: std::num::NonZeroU64,
    /// Exact MCP tool name.
    #[serde(deserialize_with = "exact_tool")]
    pub tool: String,
}

fn exact_tool<'de, D: serde::Deserializer<'de>>(input: D) -> Result<String, D::Error> {
    let tool = <String as serde::Deserialize>::deserialize(input)?;
    if !(1..=128).contains(&tool.len())
        || !tool
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    {
        return Err(serde::de::Error::custom(
            "expected an exact MCP tool name of 1 to 128 ASCII letters, digits, dots, underscores or hyphens",
        ));
    }
    Ok(tool)
}

/// Permissions the person grants to local agent sessions. Set from
/// `config.toml` at start only: no method, MCP tool or stored setting changes
/// it, so an agent cannot turn it on through fleetd. Off by default.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgentGrants {
    /// `[mcp_servers] agent_sign_in`: the methods on [`AGENT_MCP_SIGN_IN`].
    pub mcp_sign_in: bool,
    /// Exact managed MCP grants. Empty means default deny.
    pub mcp_cli_read: Vec<McpCliReadGrant>,
}

/// How [`enforce`] let a request through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admitted {
    /// The caller may call the method in its own right.
    Caller,
    /// A local agent session calls a method on [`AGENT_MCP_SIGN_IN`] because
    /// the person turned on [`AgentGrants::mcp_sign_in`]. The kernel writes a
    /// `fleet::audit` line naming the session and the server.
    AgentMcpSignIn,
}

/// What a method needs from its caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Authority {
    /// Reads (and probes) that change no state. Remote Control additionally
    /// needs an entry in [`REMOTE_READS`].
    Read,
    /// Changes subject to the per-target rules of the owning services.
    /// Remote Control additionally needs an entry in [`REMOTE_CHANGES`].
    Change,
    /// Only the person may ask: agents and unverified callers are refused.
    Person(PersonOnly),
}

/// Why a method is the person's alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersonOnly {
    /// Binds this machine, or a managed MCP server, to an account, or changes
    /// what fleet sends to it: Canopy and MCP sign-in and sign-out, Canopy
    /// telemetry and ingest; Remote Control enable, pairing decisions,
    /// device removals and session disconnects. The person can let local
    /// agent sessions start MCP sign-in ([`AGENT_MCP_SIGN_IN`]).
    AccountBinding,
    /// Hands out access to the person's account: canopy Phase 10a's
    /// `OpenCanopyWeb`, which mints a single-use signed-in Canopy web link.
    AccountAccess,
    /// Credentials and where traffic goes: endpoint profiles, the account
    /// proxy, managed MCP servers and their secrets.
    Routing,
    /// Code that loads into the person's sessions: the plugin catalog,
    /// extension consent, project defaults, the Claude settings sources (hooks and
    /// permission allow rules), and imports (which can add all of these).
    Code,
    /// The daemon's own lifecycle: shutdown (after which a daemon started by
    /// an agent would forget what it knew about agent processes), and the
    /// automatic resumes (what a start does with interrupted sessions, and
    /// resuming after a usage limit), which reopen sessions with no caller to
    /// hold to the reach rule.
    Lifecycle,
    /// Confirms a saved native binding for an ACP session.
    NativeBinding,
    DeliveryInspection,
    /// Releases a permanently blocked checkpoint or opens a fresh fork.
    DispatchRepair,
}

impl Authority {
    /// A short label for logs.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Change => "change",
            Self::Person(PersonOnly::AccountBinding) => "person:account_binding",
            Self::Person(PersonOnly::AccountAccess) => "person:account_access",
            Self::Person(PersonOnly::Routing) => "person:routing",
            Self::Person(PersonOnly::Code) => "person:code",
            Self::Person(PersonOnly::Lifecycle) => "person:lifecycle",
            Self::Person(PersonOnly::NativeBinding) => "person:native-binding",
            Self::Person(PersonOnly::DeliveryInspection) => "person:delivery_inspection",
            Self::Person(PersonOnly::DispatchRepair) => "person:dispatch_repair",
        }
    }
}

/// The authority `body` needs.
#[must_use]
pub fn authority(body: &RequestBody) -> Authority {
    use RequestBody as R;
    use fleet_protocol::request::ExtensionAction;
    match body {
        R::RunExtension(request) => match request.action {
            ExtensionAction::List | ExtensionAction::Tools { .. } => Authority::Read,
            ExtensionAction::Call { .. } => Authority::Change,
            ExtensionAction::Panel { .. } | ExtensionAction::Press { .. } => {
                Authority::Person(PersonOnly::Code)
            }
        },
        R::StartMcpSignIn { .. }
        | R::WaitMcpSignIn { .. }
        | R::FinishMcpSignIn { .. }
        | R::CancelMcpSignIn { .. }
        | R::McpSignOut { .. }
        | R::StartCanopySignIn
        | R::SetCanopyTelemetry { .. }
        | R::SetCanopyIngest { .. }
        | R::WaitCanopySignIn { .. }
        | R::FinishCanopySignIn { .. }
        | R::CancelCanopySignIn { .. }
        | R::CanopySignOut(..)
        | R::SetRemoteControl { .. }
        | R::GetRemoteMessaging
        | R::SetRemoteMessaging(_)
        | R::OpenRemotePairing
        | R::CloseRemotePairing
        | R::DecideRemotePairing { .. }
        | R::RemoveRemoteDevice { .. }
        | R::DisconnectRemoteSession { .. } => Authority::Person(PersonOnly::AccountBinding),
        R::OpenCanopyWeb { .. } => Authority::Person(PersonOnly::AccountAccess),
        R::PreviewDispatchRepair { .. }
        | R::RepairDispatch { .. }
        | R::GetDispatchRepairOutcome { .. }
        | R::ForkFreshHistory { .. } => Authority::Person(PersonOnly::DispatchRepair),
        R::PutEndpoint { .. }
        | R::RemoveEndpoint { .. }
        | R::SetAccountProxy { .. }
        | R::RemoveAccountProxy
        | R::PutMcpServer { .. }
        | R::RemoveMcpServer { .. }
        | R::SetMcpServerSecret { .. }
        | R::ClearMcpServerSecret { .. } => Authority::Person(PersonOnly::Routing),
        R::UpdateSessionPlugins { patch, .. } if !patch.extensions.is_empty() => {
            Authority::Person(PersonOnly::Code)
        }
        R::AddPlugin { .. }
        | R::ListExtensionApprovals { .. }
        | R::EditExtensionApproval { .. }
        | R::RemovePlugin { .. }
        | R::AddMarketplace { .. }
        | R::UpdatePlugin { .. }
        | R::SetProjectPlugins { .. }
        | R::UpdateProjectPlugins { .. }
        | R::ApplyImport { .. }
        | R::SetClaudeSettingSources { .. } => Authority::Person(PersonOnly::Code),
        R::Shutdown
        | R::CopyStore
        | R::DiscardStagedUploads { .. }
        | R::DismissPlan { .. }
        | R::RepairCompactionMarker { .. }
        | R::SetOnRestart { .. }
        | R::SetUsageResume { .. }
        | R::ReaffirmModelChoice { .. } => Authority::Person(PersonOnly::Lifecycle),
        R::RepairAcpBinding { .. } | R::AcpFences { .. } => {
            Authority::Person(PersonOnly::NativeBinding)
        }
        R::ListDelegationDelivery { .. } => Authority::Person(PersonOnly::DeliveryInspection),
        R::Ping
        | R::DaemonStatus
        | R::Subscribe { .. }
        | R::Unsubscribe { .. }
        | R::ListProjects { .. }
        | R::ListWorktrees { .. }
        | R::WorktreeHints { .. }
        | R::RefreshWorktreeStatus { .. }
        | R::DiscoverWorktrees { .. }
        | R::ListSessions { .. }
        | R::RunTool { .. }
        | R::ListSessionMcpServers
        | R::CallSessionMcpTool(_)
        | R::GithubPrView { .. }
        | R::GetSession { .. }
        | R::BackgroundJob {
            action:
                fleet_protocol::request::BackgroundAction::Get { .. }
                | fleet_protocol::request::BackgroundAction::List,
            ..
        }
        | R::BackgroundCommand(fleet_protocol::request::BackgroundCommand::Get(_))
        | R::GetSessionUsage { .. }
        | R::GetTranscript { .. }
        | R::OpenSession { .. }
        | R::ListDelegations { .. }
        | R::ListQueuedDelegations { .. }
        | R::GetBlob { .. }
        | R::GetSessionDetail { .. }
        | R::ListHarnesses
        | R::ListPlugins
        | R::PreviewMarketplace { .. }
        | R::ListPluginUsage
        | R::ListMcpServerUsage { .. }
        | R::GetSessionPlugins { .. }
        | R::GetSessionCommands { .. }
        | R::GetProjectPlugins { .. }
        | R::ListEndpoints
        | R::TestEndpoint { .. }
        | R::GetSessionRoute { .. }
        | R::DetectImports { .. }
        | R::ScanImport { .. }
        | R::GetClaudeSettingSources
        | R::GetLimits
        | R::GetOnRestart
        | R::GetUsageResume
        | R::GetAccountProxy
        | R::TestAccountProxy
        | R::GetCanopyAccount
        | R::RefreshCanopyAccount
        | R::GetRemoteControl
        | R::ListMcpServers
        | R::GetMcpServer { .. }
        | R::GetWorktreeBase { .. }
        | R::ListWorktreeGroups { .. }
        | R::ListScheduledSends { .. }
        | R::GetScheduledSend { .. } => Authority::Read,
        R::AddProject { .. }
        | R::RetryProject { .. }
        | R::RemoveProject { .. }
        | R::UpdateProject { .. }
        | R::CreateWorktree { .. }
        | R::RemoveWorktree { .. }
        | R::RecycleWorktree { .. }
        | R::ReuseWorktree { .. }
        | R::AttachWorktree { .. }
        | R::AttachWorktrees { .. }
        | R::DetachWorktree { .. }
        | R::CreateSession(..)
        | R::CreateSessionWithTurn(..)
        | R::CreateSessionWithTurnAndSubscribe(..)
        | R::SendTurn { .. }
        | R::Steer { .. }
        | R::Interrupt { .. }
        | R::RespondApproval { .. }
        | R::ParkSession { .. }
        | R::StopSession { .. }
        | R::BackgroundJob {
            action: fleet_protocol::request::BackgroundAction::Start { .. },
            ..
        }
        | R::BackgroundCommand(_)
        | R::UpdateSession { .. }
        | R::UpdateSessionSettings { .. }
        | R::UpdateSessionEndpoint { .. }
        | R::ReorderTabs { .. }
        | R::MoveProject { .. }
        | R::MoveWorktree { .. }
        | R::MoveSession { .. }
        | R::SetSessionPlugins { .. }
        | R::UpdateSessionPlugins { .. }
        | R::ResumeSession { .. }
        | R::ForkSession { .. }
        | R::CompactSession { .. }
        | R::UpdateWorktree { .. }
        | R::StageAttachment { .. }
        | R::SetLimits { .. }
        | R::ResumeInterrupted { .. }
        | R::DismissInterrupted { .. }
        | R::SetWorktreeBase { .. }
        | R::SetWorktreeGroup { .. }
        | R::UpdateWorktreeGroup { .. }
        | R::RemoveWorktreeGroup { .. }
        | R::MoveWorktreeGroup { .. }
        | R::ScheduleSend { .. }
        | R::UpdateScheduledSend { .. }
        | R::CancelScheduledSend { .. } => Authority::Change,
    }
}

/// Writes the audit line for a request, when it is one worth auditing: every
/// person-only method, and every change from a caller that is not the person.
/// Reads and the person's own changes are not audited (they are the common
/// case and the connection log already names the client).
///
/// `client` is the client's own name for itself, so it is logged escaped
/// (`?`): a newline in it cannot forge a line in a text log.
pub fn audit(
    caller: &Caller,
    conn: u64,
    client: &ClientInfo,
    body: &RequestBody,
    authority: Authority,
) {
    let method = body.method();
    let audited = match authority {
        Authority::Read => false,
        Authority::Change => !caller.is_person(),
        Authority::Person(_) => !matches!(caller, Caller::Internal),
    };
    if audited {
        // A pin or unpin also names its row and the requested value (written
        // before dispatch: the request, not the result). Absent otherwise.
        let pin = pin_request(body);
        let target = pin.map(|(id, _)| tracing::field::display(id));
        let pinned = pin.map(|(_, pinned)| pinned);
        if let Caller::Remote(remote) = caller {
            tracing::info!(
                target: "fleet::audit",
                method,
                target,
                pinned,
                authority = authority.label(),
                caller = caller.kind(),
                device = ?remote.controller.as_ref().map(|controller| &controller.device),
                kind = ?remote.controller.as_ref().map(|controller| controller.kind.as_str()),
                conn,
                client = ?client.name,
                "request"
            );
            return;
        }
        tracing::info!(
            target: "fleet::audit",
            method,
            target,
            pinned,
            authority = authority.label(),
            caller = caller.kind(),
            session = ?caller.session(),
            conn,
            client = ?client.name,
            "request"
        );
    }
}

/// The row and the requested value of a pin or unpin: `update_session` or
/// `update_worktree` with `pinned` set.
fn pin_request(body: &RequestBody) -> Option<(&dyn std::fmt::Display, bool)> {
    match body {
        RequestBody::UpdateSession {
            id,
            pinned: Some(pinned),
            ..
        } => Some((id, *pinned)),
        RequestBody::UpdateWorktree {
            id,
            pinned: Some(pinned),
            ..
        } => Some((id, *pinned)),
        _ => None,
    }
}

/// Refuses `method` to `caller` when its `authority` is the person's alone and
/// the caller is not the person: an agent session (by its process tree or its
/// credential) or a caller the daemon cannot verify. The refusal is
/// `Unauthorized`, written for the agent that gets it: what the method does,
/// that only the person may do it, and what to ask them. The refusal names
/// the connection and the client, so it can be tied to the `request` line.
/// A Remote Control read or change also needs its entry in [`REMOTE_READS`]
/// or [`REMOTE_CHANGES`], even when called directly through the kernel.
/// `grants` lets a local agent session through the methods the person opted
/// in to; it never admits a Remote Control or unverified caller.
pub fn enforce(
    caller: &Caller,
    conn: u64,
    client: &ClientInfo,
    method: &'static str,
    authority: Authority,
    grants: &AgentGrants,
) -> ServiceResult<Admitted> {
    if matches!(caller, Caller::Remote(_)) {
        let refused = match authority {
            _ if method == "run_extension" => Some((
                "refused: remote extension",
                "Remote Control may not call `run_extension`.".to_owned(),
            )),
            Authority::Read if !REMOTE_READS.contains(&method) => Some((
                "refused: remote read",
                format!(
                    "Remote Control may not call `{method}`. The person can call it in their \
                     own terminal or in the fleet app."
                ),
            )),
            Authority::Change if !REMOTE_CHANGES.contains(&method) => Some((
                "refused: remote change",
                format!(
                    "Remote Control may not make this change: `{method}`. The person can do it \
                     in their own terminal or in the fleet app."
                ),
            )),
            _ => None,
        };
        if let Some((line, message)) = refused {
            warn_refused(caller, conn, client, method, authority, line);
            return Err(ServiceError::new(ErrorCode::Unauthorized, message));
        }
    }
    let Authority::Person(why) = authority else {
        return Ok(Admitted::Caller);
    };
    if why == PersonOnly::DispatchRepair {
        if matches!(caller, Caller::Person)
            && client.kind == fleet_protocol::handshake::ClientKind::Cli
        {
            return Ok(Admitted::Caller);
        }
        warn_refused(
            caller,
            conn,
            client,
            method,
            authority,
            "refused: local person only",
        );
        let message = if matches!(caller, Caller::Remote(_)) {
            refusal(method, why, caller)
        } else {
            "only the person can do this. Ask the person to use the local Fleet CLI".into()
        };
        return Err(ServiceError::new(ErrorCode::Unauthorized, message));
    }
    if matches!(caller, Caller::Person) || (why != PersonOnly::NativeBinding && caller.is_person())
    {
        return Ok(Admitted::Caller);
    }
    // Only a local agent session: never Remote Control or an unverified
    // caller, whatever the person opted in to.
    if grants.mcp_sign_in
        && why == PersonOnly::AccountBinding
        && let Caller::Session(agent) = caller
        && agent.session.is_some()
        && agent.harness.is_some()
        && matches!(agent.evidence, Evidence::Tree | Evidence::Both)
        && AGENT_MCP_SIGN_IN.contains(&method)
    {
        return Ok(Admitted::AgentMcpSignIn);
    }
    warn_refused(
        caller,
        conn,
        client,
        method,
        authority,
        "refused: person-only",
    );
    Err(ServiceError::new(
        ErrorCode::Unauthorized,
        refusal(method, why, caller),
    ))
}

/// Writes the `warn` audit line for a refusal: the device and kind for a
/// Remote Control caller, the session for any other.
fn warn_refused(
    caller: &Caller,
    conn: u64,
    client: &ClientInfo,
    method: &'static str,
    authority: Authority,
    line: &'static str,
) {
    if let Caller::Remote(remote) = caller {
        let controller = remote.controller.as_ref();
        tracing::warn!(
            target: "fleet::audit",
            method,
            authority = authority.label(),
            caller = caller.kind(),
            device = ?controller.map(|controller| &controller.device),
            kind = ?controller.map(|controller| controller.kind.as_str()),
            conn,
            client = ?client.name,
            "{line}"
        );
        return;
    }
    tracing::warn!(
        target: "fleet::audit",
        method,
        authority = authority.label(),
        caller = caller.kind(),
        session = ?caller.session(),
        conn,
        client = ?client.name,
        "{line}"
    );
}

/// The refusal's words (ARCHITECTURE §4, "Callers").
fn refusal(method: &str, why: PersonOnly, caller: &Caller) -> String {
    let what = match why {
        PersonOnly::AccountBinding => {
            "binds this machine or a managed MCP server to an account, or changes what fleet \
             sends to that account"
        }
        PersonOnly::AccountAccess => "hands out access to the person's account",
        PersonOnly::Routing => "changes credentials or where model traffic goes",
        PersonOnly::Code if method == "run_extension" => "uses a session panel",
        PersonOnly::Code => "changes code or settings that load into the person's sessions",
        PersonOnly::Lifecycle if method == "discard_staged_uploads" => {
            "removes unsent staged uploads"
        }
        PersonOnly::Lifecycle if method == "copy_store" => "copies everything that Fleet stores",
        PersonOnly::Lifecycle if method == "dismiss_plan" => "dismisses a person's pending plan",
        PersonOnly::Lifecycle => "stops the daemon, or changes how it resumes sessions on its own",
        PersonOnly::NativeBinding => "confirms a saved ACP native binding",
        PersonOnly::DeliveryInspection => {
            "reads delivery outcomes outside the caller's delegation tree"
        }
        PersonOnly::DispatchRepair if method == "fork_fresh_history" => {
            "creates a fresh-history fork from a repaired session"
        }
        PersonOnly::DispatchRepair => "repairs a dispatch checkpoint",
    };
    match caller {
        Caller::Remote(_) => {
            let location = if why == PersonOnly::DispatchRepair {
                "in their own terminal with the Fleet CLI"
            } else {
                "in their own terminal or in the fleet app"
            };
            format!(
                "`{method}` {what}, so only the person can do it, and this request comes from a \
                 Remote Control controller. The person can do it {location}."
            )
        }
        Caller::Session(_) => format!(
            "`{method}` {what}, so only the person can do it, and this request comes from an \
             agent session. Ask the person to do it themselves (in their own terminal or in the \
             fleet app); do not try to work around this."
        ),
        // The person can land here too: a terminal fleetd shares a session
        // with (`fleetd --foreground`, a shell job) or an HTTP MCP host.
        _ => format!(
            "`{method}` {what}, so only the person can do it, and fleetd cannot verify this \
             caller. Ask the person to do it themselves (in their own terminal or in the fleet \
             app); do not try to work around this. If you are the person, run it from a new \
             terminal window: `fleet status` there says why fleetd could not place this one."
        ),
    }
}
