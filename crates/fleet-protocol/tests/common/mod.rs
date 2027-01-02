//! Deterministic sample messages shared by the integration tests.
#![allow(dead_code, reason = "each test binary uses a different subset")]

use std::path::PathBuf;

use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, ContentBlock, Decision, DecisionEffect,
    Delta, EventKind, Item, ItemBody, Role, ToolKind,
};
use fleet_core::model::{
    Delegation, DelegationPhase, DelegationResult, DelegationStatus, HarnessKind, HarnessRef,
    NativeRef, PermissionMode, Project, ProjectSource, Session, SessionState, Worktree,
    WorktreeState, WorktreeStatus,
};
use fleet_core::{
    Capabilities, EndpointId, ItemId, OperationId, ProjectId, RequestId, SessionEvent, SessionId,
    Slug, Timestamp, TurnId, WorktreeId,
};
use fleet_protocol::*;
use uuid::Uuid;

pub(crate) const T0: Timestamp = Timestamp(1_700_000_000_000);

pub(crate) fn project_id() -> ProjectId {
    ProjectId::from_uuid(Uuid::from_u128(0x0101))
}
pub(crate) fn worktree_id() -> WorktreeId {
    WorktreeId::from_uuid(Uuid::from_u128(0x0202))
}
pub(crate) fn session_id() -> SessionId {
    SessionId::from_uuid(Uuid::from_u128(0x0303))
}
pub(crate) fn turn_id() -> TurnId {
    TurnId::from_uuid(Uuid::from_u128(0x0404))
}
pub(crate) fn item_id() -> ItemId {
    ItemId::from_uuid(Uuid::from_u128(0x0505))
}
pub(crate) fn request_id() -> RequestId {
    RequestId::from_uuid(Uuid::from_u128(0x0606))
}
pub(crate) fn endpoint_id() -> EndpointId {
    EndpointId::from_uuid(Uuid::from_u128(0x0707))
}

fn gemini_endpoint_id() -> EndpointId {
    EndpointId::from_uuid(Uuid::from_u128(1))
}
pub(crate) fn op_id() -> OperationId {
    OperationId::from_uuid(Uuid::from_u128(0x0808))
}

pub(crate) fn scheduled_send() -> Box<fleet_core::scheduled::ScheduledSend> {
    use fleet_core::scheduled::{ScheduledBy, ScheduledError, ScheduledSend, ScheduledState};
    Box::new(ScheduledSend {
        id: fleet_core::ScheduledSendId::from_uuid(Uuid::from_u128(0x0909)),
        session: session_id(),
        project: Some(project_id()),
        input: fleet_core::event::TurnInput::text("check the build"),
        options: fleet_protocol::request::SendOptions {
            if_state: Some(vec![fleet_protocol::SessionStateKind::Idle]),
            steer: false,
        },
        due_at: T0,
        every_s: None,
        last_occurrence: None,
        created_by: ScheduledBy::Client {
            client: "fleet".into(),
        },
        state: ScheduledState::Failed,
        turn: Some(turn_id()),
        error: Some(ScheduledError {
            code: "state_mismatch".into(),
            message: "the session was running".into(),
        }),
        created_at: T0,
        updated_at: T0,
        revision: 3,
        by_person: false,
        client: None,
        creator: None,
    })
}

pub(crate) fn mcp_server_entry() -> fleet_core::mcp_servers::McpServerEntry {
    use fleet_core::mcp_servers::{
        McpAuth, McpServerConfig, McpServerEntry, McpServerSource, McpServerStatus,
        McpServerTransport, SecretSlot,
    };

    McpServerEntry {
        config: McpServerConfig {
            name: "sample-mcp".parse().unwrap(),
            description: Some("Sample MCP server".into()),
            transport: McpServerTransport::Http {
                url: "https://mcp.example.com/mcp".into(),
                headers: vec![("x-api-key".into(), SecretSlot::Unset)],
            },
            auth: McpAuth::None,
            source: McpServerSource::User,
        },
        auth_state: fleet_core::mcp_servers::McpAuthState::None,
        revision: 4,
        created_at: T0,
        updated_at: T0,
        status: McpServerStatus::NeedsValue {
            keys: vec!["header/x-api-key".into()],
        },
    }
}

pub(crate) fn mcp_oauth_entry(signed_in: bool) -> fleet_core::mcp_servers::McpServerEntry {
    use fleet_core::mcp_servers::{McpAuth, McpAuthState, SecretSlot, SignOutReason};
    let mut entry = mcp_server_entry();
    entry.config.auth = McpAuth::OAuth {
        scopes: vec!["tools.read".into()],
        client_id: Some("public-client".into()),
        client_secret: SecretSlot::Unset,
        callback: None,
    };
    if let fleet_core::mcp_servers::McpServerTransport::Http { headers, .. } =
        &mut entry.config.transport
    {
        headers.clear();
    }
    entry.auth_state = if signed_in {
        McpAuthState::SignedIn {
            expires_at: Some(Timestamp(T0.0 + 3_600_000)),
            scopes: vec!["tools.read".into()],
        }
    } else {
        McpAuthState::SignedOut {
            reason: Some(SignOutReason::Revoked),
        }
    };
    entry.derive_status();
    entry
}

pub(crate) fn canopy_account() -> fleet_core::canopy::CanopyAccount {
    use fleet_core::canopy::{
        CanopyAccount, CanopyAccountState, CanopyOrganization, CanopyRole, CanopySignedIn,
        CanopyTelemetry, CanopyUser,
    };

    CanopyAccount {
        origin: "https://canopy.example".into(),
        last_change: None,
        state: CanopyAccountState::SignedIn(Box::new(CanopySignedIn {
            account: CanopyUser {
                id: "acct_1".into(),
                name: "Example User".into(),
                email: "user@example.com".into(),
                role: CanopyRole::Developer,
            },
            key_id: "key_1".into(),
            key_name: Some("Fleet (example.test)".into()),
            organizations: vec![CanopyOrganization {
                id: "org_1".into(),
                name: "Example Org".into(),
            }],
            personal_organization: Some("org_1".into()),
            teams: Vec::new(),
            capabilities: vec!["chat".into()],
            entitlements: None,
            telemetry: CanopyTelemetry::default(),
            signed_in_at: T0,
            expired: false,
        })),
    }
}

pub(crate) fn canopy_account_with_turn_signal(
    turn_signal: bool,
) -> fleet_core::canopy::CanopyAccount {
    let mut account = canopy_account();
    if let fleet_core::canopy::CanopyAccountState::SignedIn(signed_in) = &mut account.state {
        signed_in.telemetry.turn_signal = Some(turn_signal);
    }
    account
}

pub(crate) fn remote_pairing_link() -> fleet_core::remote::RemotePairingLink {
    fleet_core::remote::RemotePairingLink {
        link: "https://canopy.example/portal/pair#device=fixture-device&secret=fixture-secret"
            .into(),
        expires_at: Timestamp(T0.0 + 600_000),
    }
}

pub(crate) fn remote_control() -> fleet_core::remote::RemoteControl {
    use fleet_core::remote::{
        RemoteControl, RemoteDevice, RemoteErrorReason, RemoteKind, RemotePairing,
        RemotePairingRequest, RemoteSession, RemoteState,
    };

    RemoteControl {
        enabled: true,
        name: "demo host (fleet)".into(),
        state: RemoteState::Error {
            reason: RemoteErrorReason::StorageUnavailable,
            detail: Some("OS keychain unavailable".into()),
        },
        devices: vec![RemoteDevice {
            device: "device_1".into(),
            name: "Canopy browser".into(),
            platform: "darwin".into(),
            kind: RemoteKind::Browser,
            paired_at: T0,
        }],
        sessions: vec![RemoteSession {
            session: "session_1".into(),
            device: "device_1".into(),
            name: "Canopy browser".into(),
            kind: RemoteKind::Browser,
            started_at: T0,
        }],
        pairing: RemotePairing {
            link_expires_at: None,
            pending: vec![RemotePairingRequest {
                request: "pairing_1".into(),
                controller_name: "Canopy hosted agent".into(),
                kind: RemoteKind::Hosted,
                code: "123456".into(),
                expires_at: Timestamp(T0.0 + 180_000),
            }],
        },
    }
}

pub(crate) fn project() -> Project {
    Project {
        rank: None,
        id: project_id(),
        slug: Slug::parse("otter-k3vq").unwrap(),
        name: "demo".into(),
        source: ProjectSource::Remote {
            url: "https://example.com/demo.git".into(),
        },
        mirror_path: PathBuf::from("/fleet/repos/demo.git"),
        default_branch: "main".into(),
        local_repo: Some(PathBuf::from("/src/demo")),
        state: fleet_core::model::ProjectState::Preparing {
            step: fleet_core::model::PrepareStep::Cloning,
            note: None,
        },
        created_at: T0,
        reuse: fleet_core::model::WorktreeReuse::default(),
    }
}

pub(crate) fn model_info() -> fleet_core::capabilities::ModelInfo {
    fleet_core::capabilities::ModelInfo::new("sonnet", "Sonnet")
        .describe("Everyday coding")
        .with_efforts(["low", "medium", "high"])
        .default_model()
}

pub(crate) fn worktree() -> Worktree {
    Worktree {
        base_branch: None,
        rank: None,
        id: worktree_id(),
        project_id: project_id(),
        slug: Slug::parse("fern-a1b2").unwrap(),
        branch: "fleet/fern-a1b2".into(),
        base_ref: "main".into(),
        path: PathBuf::from("/fleet/worktrees/fern-a1b2"),
        state: WorktreeState::Creating { op: op_id() },
        created_at: T0,
        origin: fleet_core::model::WorktreeOrigin::Owned,
        label: None,
        created_by: None,
        recyclable_since: None,
        group: None,
        pinned: true,
    }
}

pub(crate) fn group_id() -> fleet_core::WorktreeGroupId {
    fleet_core::WorktreeGroupId::from_uuid(Uuid::from_u128(0x0c0c))
}

pub(crate) fn worktree_group() -> fleet_core::WorktreeGroup {
    fleet_core::WorktreeGroup {
        id: group_id(),
        project_id: project_id(),
        label: fleet_core::GroupLabel::parse("In Progress").unwrap(),
        color: fleet_core::GroupColor::Categorical2,
        retain: true,
        rank: Some(T0.0),
        created_at: T0,
    }
}

pub(crate) fn attached_worktree() -> Worktree {
    Worktree {
        path: PathBuf::from("/src/demo-feature"),
        state: WorktreeState::Ready,
        origin: fleet_core::model::WorktreeOrigin::Attached,
        ..worktree()
    }
}

pub(crate) fn candidate() -> fleet_core::model::WorktreeCandidate {
    fleet_core::model::WorktreeCandidate {
        path: PathBuf::from("/src/demo-feature"),
        branch: Some("feature".into()),
        head: Some("abc123".into()),
        detached: false,
        locked: false,
        prunable: false,
        unverified: false,
        is_main_checkout: false,
        tracked: Some(worktree_id()),
    }
}

pub(crate) fn pull_request() -> Box<fleet_core::pull_request::PullRequest> {
    use fleet_core::pull_request::{
        ChecksState, MergeQueueEntry, MergeQueuePhase, PullRequest, PullRequestState,
    };
    Box::new(PullRequest {
        number: 42,
        url: "https://github.com/octo-org/widgets/pull/42".into(),
        title: "Add the widget".into(),
        state: PullRequestState::Open,
        merge_queue: Some(MergeQueueEntry {
            position: Some(2),
            phase: MergeQueuePhase::AwaitingChecks,
            eta_secs: Some(600),
            enqueued_at: Some(T0),
        }),
        checks: Some(ChecksState::Pending),
        body_preview: "Adds the widget.".into(),
        author: Some("octocat".into()),
        updated_at: T0,
        base_ref: "main".into(),
    })
}

pub(crate) fn worktree_status() -> WorktreeStatus {
    WorktreeStatus {
        branch: Some("fleet/fern-a1b2".into()),
        head: Some("abc123".into()),
        upstream: None,
        ahead: 2,
        behind: 0,
        staged: 1,
        unstaged: 3,
        untracked: 0,
        conflicted: 0,
        observed_at: Some(T0),
        missing: false,
        rebasing: None,
        diff: Some(fleet_core::model::DiffStats {
            base: "origin/main".into(),
            committed: fleet_core::model::LineDelta {
                added: 1234,
                removed: 87,
                files: 9,
            },
            uncommitted: fleet_core::model::LineDelta {
                added: 12,
                removed: 0,
                files: 1,
            },
            untracked_capped: false,
        }),
    }
}

pub(crate) fn session() -> Session {
    Session {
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
        id: session_id(),
        parent: None,
        root: session_id(),
        depth: 0,
        project_id: Some(project_id()),
        worktree_id: Some(worktree_id()),
        cwd: PathBuf::from("/fleet/worktrees/fern-a1b2"),
        harness: HarnessRef::new(HarnessKind::Claude),
        model: Some("sonnet".into()),
        reasoning_effort: Some("high".into()),
        speed: fleet_core::SessionSpeed::Normal,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: "fix the bug".into(),
        state: SessionState::Running { turn: turn_id() },
        native: NativeRef::default(),
        created_at: T0,
        last_active_at: T0,
        tab_order: 3,
        hidden: true,
        pinned: true,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

/// An idle session waiting on two background tasks.
pub(crate) fn session_with_background() -> Session {
    use fleet_core::background::{BackgroundKind, BackgroundTask};
    Session {
        state: SessionState::Idle,
        background: vec![
            BackgroundTask::new("b1", BackgroundKind::Shell, "npm run gate").started(T0),
            BackgroundTask::new("a1", BackgroundKind::Agent, "Review the diff")
                .started(T0)
                .with_parent("b1")
                .with_agent_type("reviewer"),
        ],
        ..session()
    }
}

pub(crate) fn delegation() -> Delegation {
    Delegation {
        child: SessionId::from_uuid(Uuid::from_u128(0x0909)),
        parent: session_id(),
        root: session_id(),
        depth: 1,
        generation: 2,
        status: DelegationStatus::Completed,
        description: "audit the parser".into(),
        created_at: T0,
        updated_at: T0,
        project: Some(project_id()),
        phase: DelegationPhase::Idle,
        tool_item: Some(item_id()),
        reason: None,
        results: vec![DelegationResult {
            unconfirmed_children: Vec::new(),
            generation: 1,
            status: DelegationStatus::Completed,
            item: Some(item_id()),
            excerpt: "found two issues".into(),
            reason: None,
            finished_at: T0,
        }],
        notified: false,
        waiting_on: None,
        silent: false,
    }
}

pub(crate) fn item() -> Item {
    Item {
        id: item_id(),
        turn: Some(turn_id()),
        body: ItemBody::Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text: "hello".into(),
            }],
        },
        native_id: None,
        parent: None,
        order: None,
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

pub(crate) fn session_event(kind: EventKind) -> SessionEvent {
    SessionEvent {
        session: session_id(),
        seq: 9,
        at: T0,
        kind,
    }
}

pub(crate) fn decision() -> Decision {
    Decision::Selected {
        option: "allow".into(),
        effect: DecisionEffect::AllowOnce,
        message: None,
    }
}

pub(crate) fn approval_request() -> ApprovalRequest {
    ApprovalRequest {
        id: request_id(),
        turn: turn_id(),
        item: None,
        subject: ApprovalSubject::Tool {
            name: "Bash".into(),
            tool_kind: ToolKind::Execute,
            title: "ls".into(),
            input: serde_json::json!({"command": "ls"}),
        },
        options: vec![ApprovalOption {
            id: "allow".into(),
            label: "Allow".into(),
            effect: DecisionEffect::AllowOnce,
        }],
    }
}

pub(crate) fn daemon_info() -> DaemonInfo {
    DaemonInfo {
        pid: 4242,
        version: "0.1.0".into(),
        started_at: T0,
        build: Some("1a2b3c4d5e".into()),
    }
}

pub(crate) fn cursor() -> Cursor {
    Cursor {
        epoch: Epoch(3),
        seq: 77,
    }
}

pub(crate) fn fixed_nonce() -> Nonce {
    let mut b = [0u8; 32];
    for (i, v) in b.iter_mut().enumerate() {
        *v = u8::try_from(i).unwrap();
    }
    Nonce(b)
}

pub(crate) fn delta_batch() -> DeltaBatch {
    DeltaBatch {
        sub: SubscriptionId(5),
        after: cursor(),
        items: vec![
            DeltaEntry {
                session: session_id(),
                project: Some(project_id()),
                item: item_id(),
                delta: Delta::Text { text: "he".into() },
            },
            DeltaEntry {
                session: session_id(),
                project: None,
                item: item_id(),
                delta: Delta::ToolOutput { text: "ls".into() },
            },
        ],
    }
}

/// One of every `RequestBody` variant.
pub(crate) fn all_requests() -> Vec<RequestBody> {
    let create = CreateSession {
        labels: fleet_core::session_labels::SessionLabels::default(),
        select: None,
        mcp_servers: None,
        harness: HarnessRef::new(HarnessKind::Codex),
        worktree: Some(worktree_id()),
        cwd: Some(PathBuf::from("/tmp/x")),
        model: Some("gpt".into()),
        reasoning_effort: Some("xhigh".into()),
        speed: Some(fleet_core::SessionSpeed::Fast),
        permission_mode: Some(PermissionMode::AcceptEdits),
        endpoint: Some(endpoint_id()),
        title: Some("t".into()),
        no_endpoint: true,
        plugins: None,
        disabled_skills: Vec::new(),
        initial_prompt: Some(TurnInput::text("go")),
    };
    vec![
        RequestBody::Ping,
        RequestBody::DaemonStatus,
        RequestBody::Shutdown,
        RequestBody::Subscribe {
            filter: SubscriptionFilter {
                projects: vec![project_id()],
                sessions: vec![session_id()],
                include_deltas: true,
                include_commands: true,
                // Off, so the `requests` snapshot keeps the bytes it had before
                // the field; `subscribe_catalogs` has the one that asks.
                include_catalogs: false,
                include_jobs: false,
                topics: Topics {
                    sessions: true,
                    projects: false,
                    worktrees: true,
                    session_rows: false,
                },
            },
            after: Some(cursor()),
        },
        RequestBody::Unsubscribe {
            sub: SubscriptionId(5),
        },
        RequestBody::ListProjects {
            page: PageRequest::first(50),
        },
        RequestBody::AddProject {
            name: Some("demo".into()),
            source: ProjectSource::Local {
                path: PathBuf::from("/src/demo"),
            },
            default_branch: Some("main".into()),
            background: true,
            seed_from: None,
        },
        RequestBody::RetryProject {
            id: project_id(),
            default_branch: None,
        },
        RequestBody::RemoveProject {
            id: project_id(),
            force: false,
        },
        RequestBody::UpdateProject {
            source: Some("https://example.com/demo.git".into()),
            allow_unrelated_history: false,
            id: project_id(),
            local_repo: Some(PathBuf::from("/src/demo")),
            reuse: Some(fleet_core::model::WorktreeReuse {
                warm_pool: Some(4),
                keep: vec!["references/".into()],
            }),
        },
        RequestBody::ListWorktrees {
            project: Some(project_id()),
            page: PageRequest {
                limit: 10,
                after: Some("cur".into()),
            },
            pinned: true,
        },
        RequestBody::CreateWorktree {
            project: project_id(),
            slug: Slug::parse("fern-a1b2"),
            base_ref: Some("main".into()),
            branch: None,
            group: None,
        },
        RequestBody::RecycleWorktree {
            id: worktree_id(),
            recyclable: false,
            force: true,
        },
        RequestBody::ReuseWorktree {
            project: project_id(),
            worktree: Some(worktree_id()),
            base_ref: Some("main".into()),
            branch: Some("feature/next".into()),
            label: Some("Next task".into()),
            create_if_none: true,
            force: true,
        },
        RequestBody::WorktreeHints {
            project: Some(project_id()),
        },
        RequestBody::RemoveWorktree {
            id: worktree_id(),
            force: true,
        },
        RequestBody::RefreshWorktreeStatus {
            ids: vec![worktree_id()],
        },
        RequestBody::DiscoverWorktrees {
            project: project_id(),
        },
        RequestBody::AttachWorktree {
            project: project_id(),
            path: PathBuf::from("/src/demo-feature"),
            slug: Slug::parse("feature"),
        },
        RequestBody::AttachWorktrees {
            project: project_id(),
            paths: vec![
                PathBuf::from("/src/demo-feature"),
                PathBuf::from("/src/demo-fix"),
            ],
        },
        RequestBody::DetachWorktree {
            id: worktree_id(),
            force: false,
        },
        RequestBody::ListSessions {
            filter: SessionFilter {
                project: Some(project_id()),
                states: vec![SessionStateKind::Idle, SessionStateKind::Running],
                title_contains: Some("bug".into()),
                pinned: true,
                ..SessionFilter::default()
            },
            page: PageRequest::default(),
        },
        RequestBody::GetSession { id: session_id() },
        RequestBody::CreateSession(create.clone()),
        RequestBody::CreateSessionWithTurn(create.clone()),
        RequestBody::CreateSessionWithTurnAndSubscribe(create),
        RequestBody::SendTurn {
            if_busy: fleet_protocol::request::SendTurnIfBusy::Queue,
            options: fleet_protocol::request::SendOptions::default(),
            session: session_id(),
            input: TurnInput::text("hi"),
            source_label: Some("fleet board".into()),
        },
        RequestBody::Steer {
            session: session_id(),
            input: TurnInput::text("left"),
            source_label: None,
        },
        RequestBody::Interrupt {
            session: session_id(),
            scope: StopScope::Tree,
        },
        RequestBody::RespondApproval {
            session: session_id(),
            request: request_id(),
            decision: decision(),
        },
        RequestBody::ParkSession { id: session_id() },
        RequestBody::StopSession {
            id: session_id(),
            scope: StopScope::Session,
        },
        RequestBody::GetTranscript {
            session: session_id(),
            page: PageRequest::default(),
            before: Some("41".into()),
        },
        RequestBody::UpdateSession {
            id: session_id(),
            title: Some("renamed".into()),
            hidden: Some(true),
            tab_order: Some(2),
            pinned: Some(true),
            focus: Some(true),
        },
        RequestBody::UpdateSessionSettings {
            id: session_id(),
            model: fleet_core::Change::Set("opus".into()),
            reasoning_effort: fleet_core::Change::Reset,
            speed: Some(fleet_core::SessionSpeed::Fast),
            permission_mode: None,
            handoff: None,
        },
        RequestBody::ReorderTabs {
            worktree: worktree_id(),
            sessions: vec![session_id()],
        },
        RequestBody::MoveProject {
            project: project_id(),
            anchor: ProjectId::from_uuid(Uuid::from_u128(0x0102)),
            place: fleet_core::order::Place::Before,
        },
        RequestBody::MoveWorktree {
            worktree: worktree_id(),
            anchor: WorktreeId::from_uuid(Uuid::from_u128(0x0203)),
            place: fleet_core::order::Place::After,
        },
        RequestBody::MoveSession {
            session: session_id(),
            anchor: SessionId::from_uuid(Uuid::from_u128(0x0304)),
            place: fleet_core::order::Place::Before,
        },
        RequestBody::OpenSession {
            session: session_id(),
            tail: 200,
            include_deltas: true,
            include_commands: true,
        },
        RequestBody::ListDelegations {
            parent: session_id(),
            page: PageRequest::default(),
        },
        RequestBody::GetBlob {
            blob: "sha256:abcd".into(),
            offset: 65_536,
            limit: 0,
        },
        RequestBody::GetSessionDetail { id: session_id() },
        RequestBody::ListHarnesses,
        RequestBody::ListEndpoints,
        RequestBody::PutEndpoint {
            profile: endpoint_profile(),
        },
        RequestBody::RemoveEndpoint { id: endpoint_id() },
        RequestBody::TestEndpoint { id: endpoint_id() },
        RequestBody::GetSessionRoute { id: session_id() },
        RequestBody::ListPlugins,
        RequestBody::AddPlugin {
            source: fleet_core::plugins::PluginSource::Git {
                url: "https://example.com/plugins.git".into(),
                rev: Some("main".into()),
                subdir: Some("plugins/ud-perf".into()),
            },
        },
        RequestBody::RemovePlugin {
            delete_lists: false,
            name: "ud-perf".into(),
        },
        RequestBody::AddMarketplace {
            source: fleet_core::plugins::PluginSource::Path {
                path: "/src/agent-plugins".into(),
                root: None,
            },
            only: vec!["ud-perf".into()],
        },
        RequestBody::PreviewMarketplace {
            source: fleet_core::plugins::PluginSource::Path {
                path: "/src/agent-plugins".into(),
                root: None,
            },
        },
        RequestBody::UpdatePlugin {
            name: "ud-perf".into(),
        },
        RequestBody::ListPluginUsage,
        RequestBody::GetSessionPlugins {
            session: session_id(),
        },
        RequestBody::SetSessionPlugins {
            mcp_servers: None,
            session: session_id(),
            enabled_plugins: vec!["ud-perf".into()],
            disabled_skills: vec![fleet_core::plugins::SkillRef::new(
                "ud-perf",
                "memory-audit",
            )],
        },
        RequestBody::UpdateSessionPlugins {
            session: session_id(),
            patch: plugin_patch(),
        },
        RequestBody::GetProjectPlugins {
            project: project_id(),
        },
        RequestBody::SetProjectPlugins {
            mcp_servers: None,
            project: project_id(),
            selection: plugin_selection(),
        },
        RequestBody::UpdateProjectPlugins {
            project: project_id(),
            patch: plugin_patch(),
        },
        RequestBody::DetectImports {
            source: Some(fleet_core::import::ImportSourceKind::Canopy),
            extra_roots: vec!["/home/me/.canopy-dev".into()],
        },
        RequestBody::ScanImport {
            source: fleet_core::import::ImportSourceKind::Canopy,
            root: "/home/me/.canopy".into(),
        },
        RequestBody::ApplyImport {
            source: fleet_core::import::ImportSourceKind::Canopy,
            root: "/home/me/.canopy".into(),
            items: vec!["project:demo".into(), "skill:custom:app/notes".into()],
            options: fleet_core::import::ImportOptions {
                attach_worktrees: true,
                dry_run: false,
            },
        },
        RequestBody::GetSessionCommands {
            session: session_id(),
        },
        RequestBody::ResumeSession {
            id: session_id(),
            scope: StopScope::Tree,
        },
        RequestBody::UpdateWorktree {
            id: worktree_id(),
            label: fleet_core::Change::Set("Fix login".into()),
            pinned: Some(false),
        },
        RequestBody::StageAttachment {
            session: session_id(),
            name: "Screenshot 1.png".into(),
            data: vec![0x89, b'P', b'N', b'G'],
        },
        RequestBody::GetClaudeSettingSources,
        RequestBody::SetClaudeSettingSources {
            sources: Some(fleet_core::setting_sources::SettingSources {
                project: true,
                local: true,
                ..fleet_core::setting_sources::SettingSources::NONE
            }),
        },
        RequestBody::GetLimits,
        RequestBody::SetLimits {
            changes: vec![
                fleet_protocol::LimitChange {
                    key: "max_tree_concurrency".into(),
                    value: Some(128),
                },
                fleet_protocol::LimitChange {
                    key: "max_delegation_depth".into(),
                    value: None,
                },
            ],
        },
        RequestBody::GetOnRestart,
        RequestBody::SetOnRestart {
            on_restart: Some(fleet_core::model::OnRestart::Manual),
        },
        RequestBody::ResumeInterrupted {
            sessions: vec![SessionId::from_uuid(Uuid::from_u128(0x5e55))],
            all: false,
            continue_turns: false,
            cause: Some(fleet_core::model::InterruptionCause::UsageLimit),
        },
        RequestBody::DismissInterrupted {
            sessions: Vec::new(),
            all: true,
            cause: None,
        },
        RequestBody::GetAccountProxy,
        RequestBody::SetAccountProxy {
            url: "http://127.0.0.1:8317".into(),
            key: Some(fleet_core::endpoint::SecretRef("env:CPA_KEY".into())),
        },
        RequestBody::TestAccountProxy,
        RequestBody::RemoveAccountProxy,
        RequestBody::ListQueuedDelegations {
            page: PageRequest::default(),
        },
        RequestBody::ListMcpServers,
        RequestBody::GetMcpServer {
            name: "sample-mcp".parse().unwrap(),
        },
        RequestBody::PutMcpServer {
            config: mcp_server_entry().config,
            expected_revision: Some(3),
        },
        RequestBody::RemoveMcpServer {
            name: "sample-mcp".parse().unwrap(),
        },
        RequestBody::SetMcpServerSecret {
            name: "sample-mcp".parse().unwrap(),
            slot: McpSecretSlotId::Header {
                name: "x-api-key".into(),
            },
            // Keep the all-requests golden fixture free of secret material.
            value: McpSecretValue::from(String::new()),
            expected_revision: 4,
        },
        RequestBody::ClearMcpServerSecret {
            name: "sample-mcp".parse().unwrap(),
            slot: McpSecretSlotId::Header {
                name: "x-api-key".into(),
            },
            expected_revision: 4,
        },
        RequestBody::ListMcpServerUsage {
            name: "docs".parse().unwrap(),
        },
        RequestBody::StartMcpSignIn {
            name: "docs".parse().unwrap(),
        },
        RequestBody::WaitMcpSignIn {
            attempt: fleet_core::McpSignInId::from_uuid(Uuid::from_u128(0x0909)),
        },
        RequestBody::FinishMcpSignIn {
            attempt: fleet_core::McpSignInId::from_uuid(Uuid::from_u128(0x0909)),
            callback_url: "http://127.0.0.1:3118/callback?code=example&state=example".into(),
        },
        RequestBody::CancelMcpSignIn {
            attempt: fleet_core::McpSignInId::from_uuid(Uuid::from_u128(0x0909)),
        },
        RequestBody::McpSignOut {
            name: "docs".parse().unwrap(),
        },
        RequestBody::GetCanopyAccount,
        RequestBody::RefreshCanopyAccount,
        RequestBody::SetCanopyTelemetry { turn_signal: true },
        RequestBody::SetCanopyIngest { ingest: true },
        RequestBody::StartCanopySignIn,
        RequestBody::WaitCanopySignIn {
            attempt: fleet_core::CanopySignInId::from_uuid(Uuid::from_u128(0x0a0a)),
        },
        RequestBody::FinishCanopySignIn {
            attempt: fleet_core::CanopySignInId::from_uuid(Uuid::from_u128(0x0a0a)),
            callback_url: "http://127.0.0.1:4118/callback?code=example&state=example".into(),
        },
        RequestBody::CancelCanopySignIn {
            attempt: fleet_core::CanopySignInId::from_uuid(Uuid::from_u128(0x0a0a)),
        },
        RequestBody::CanopySignOut(None),
        RequestBody::ForkSession { id: session_id() },
        RequestBody::CompactSession {
            id: session_id(),
            instructions: Some("keep the plan".into()),
            confirm: true,
            observe: true,
        },
        RequestBody::RepairCompactionMarker {
            session: session_id(),
            apply: Some(Uuid::from_u128(0x0102).to_string()),
        },
        RequestBody::UpdateSessionEndpoint {
            id: session_id(),
            endpoint: None,
        },
        RequestBody::ScheduleSend {
            session: session_id(),
            input: fleet_core::event::TurnInput::text("check the build"),
            options: fleet_protocol::request::SendOptions {
                if_state: Some(vec![fleet_protocol::SessionStateKind::Running]),
                steer: true,
            },
            due_at: T0,
            every_s: None,
        },
        RequestBody::ListScheduledSends {
            session: Some(session_id()),
            states: vec![fleet_core::scheduled::ScheduledState::Pending],
            page: PageRequest::default(),
        },
        RequestBody::GetScheduledSend {
            id: scheduled_send().id,
        },
        RequestBody::UpdateScheduledSend {
            id: scheduled_send().id,
            due_at: Some(T0),
            text: Some("check it again".into()),
            expected_revision: Some(3),
        },
        RequestBody::CancelScheduledSend {
            id: scheduled_send().id,
        },
        RequestBody::GetWorktreeBase { id: worktree_id() },
        RequestBody::SetWorktreeBase {
            id: worktree_id(),
            base_branch: Some("feature/parent".into()),
        },
        RequestBody::GetUsageResume,
        RequestBody::SetUsageResume {
            enabled: Some(false),
        },
        RequestBody::ListWorktreeGroups {
            project: project_id(),
        },
        RequestBody::SetWorktreeGroup {
            worktree: worktree_id(),
            group: Some("In Progress".into()),
            position: Some(fleet_core::group::GroupPosition {
                anchor: fleet_core::group::TopBlock::Worktree(worktree_id()),
                place: fleet_core::order::Place::After,
            }),
        },
        RequestBody::UpdateWorktreeGroup {
            project: project_id(),
            group: "In Progress".into(),
            label: Some("Almost done".into()),
            color: Some(fleet_core::GroupColor::Categorical4),
            retain: Some(false),
        },
        RequestBody::RemoveWorktreeGroup {
            project: project_id(),
            group: group_id().to_string(),
            ungroup: true,
        },
        RequestBody::MoveWorktreeGroup {
            group: group_id(),
            anchor: fleet_core::group::TopBlock::Group(group_id()),
            place: fleet_core::order::Place::Before,
        },
        RequestBody::OpenCanopyWeb {
            path: "/projects/demo".into(),
        },
        RequestBody::GetSessionUsage {
            session: session_id(),
            page: PageRequest::default(),
        },
        RequestBody::GetRemoteControl,
        RequestBody::SetRemoteControl {
            enabled: Some(true),
            name: Some("Office fleet".into()),
        },
        RequestBody::DecideRemotePairing {
            request: "pairing_1".into(),
            approve: true,
        },
        RequestBody::RemoveRemoteDevice {
            device: "device_1".into(),
        },
        RequestBody::DisconnectRemoteSession {
            session: "session_1".into(),
        },
        RequestBody::OpenRemotePairing,
        RequestBody::CloseRemotePairing,
        RequestBody::ReaffirmModelChoice {
            id: session_id(),
            revision: request_id(),
        },
        RequestBody::ListDelegationDelivery {
            parent: session_id(),
            page: PageRequest::default(),
        },
        RequestBody::ForkFreshHistory { id: session_id() },
        RequestBody::PreviewDispatchRepair {
            session: session_id(),
        },
        RequestBody::RepairDispatch {
            challenge: fleet_core::RequestId::from_uuid(Uuid::from_u128(0x0a0a)),
            session: session_id().to_string(),
            turn: turn_id().to_string(),
        },
        RequestBody::GetDispatchRepairOutcome {
            session: session_id(),
            turn: turn_id(),
            attempt: request_id(),
        },
        RequestBody::RepairAcpBinding { id: session_id() },
        RequestBody::AcpFences {
            after: None,
            retry: None,
        },
        RequestBody::DiscardStagedUploads {
            session: session_id(),
        },
        RequestBody::RunTool {
            name: "fleet_sessions".into(),
            args: serde_json::json!({"scope": "tree"}),
        },
        RequestBody::ListSessionMcpServers,
        RequestBody::GetRemoteMessaging,
        RequestBody::SetRemoteMessaging(fleet_core::remote::MessagingChange::Channel {
            channel: fleet_core::remote::MessagingChannel::Slack,
            enabled: None,
            worktree: fleet_core::Change::Set(worktree_id()),
            model: fleet_core::Change::Reset,
        }),
        RequestBody::BackgroundJob {
            session: session_id(),
            action: fleet_protocol::request::BackgroundAction::Start {
                argv: vec!["true".into()],
            },
        },
        RequestBody::BackgroundCommand(fleet_protocol::request::BackgroundCommand::Start {
            argv: vec!["true".into()],
            cwd: "/work".into(),
            path: Some("/bin".into()),
            timeout: Some(std::time::Duration::from_mins(30)),
        }),
        RequestBody::CallSessionMcpTool(CallSessionMcpTool {
            server: "docs".parse().unwrap(),
            tool: "search".into(),
            arguments: serde_json::Map::new(),
        }),
        RequestBody::GithubPrView {
            repo: "acme/widgets".into(),
            number: 42,
            fields: vec!["title".into()],
        },
        RequestBody::DismissPlan {
            session: session_id(),
            request: request_id(),
        },
        RequestBody::ListExtensionApprovals { after: None },
        RequestBody::EditExtensionApproval {
            key: fleet_core::plugins::ApprovalKey {
                scope: fleet_core::plugins::ApprovalScope::Project(project_id()),
                id: "notes".into(),
                generation: 1,
            },
            action: fleet_core::plugins::ApprovalAction::Seen,
        },
        RequestBody::CopyStore,
        RequestBody::RunExtension(fleet_protocol::request::RunExtension {
            session: None,
            action: fleet_protocol::request::ExtensionAction::Call {
                extension: "notes".into(),
                tool: "add".into(),
                arguments: serde_json::Map::new(),
            },
        }),
    ]
}

pub(crate) fn import_install() -> fleet_core::import::ImportInstall {
    use fleet_core::import::{ImportCounts, ImportInstall, ImportNote, ImportSourceKind};
    ImportInstall {
        source: ImportSourceKind::Canopy,
        root: "/home/me/.canopy".into(),
        label: "Canopy".into(),
        counts: ImportCounts {
            projects: 2,
            marketplaces: 1,
            plugins: 1,
            skills: 3,
            mcp_servers: 1,
        },
        notes: vec![ImportNote::info("version 1")],
    }
}

pub(crate) fn import_plan() -> fleet_core::import::ImportPlan {
    use fleet_core::import::{
        ImportFact, ImportItem, ImportItemKind, ImportNote, ImportPlan, ImportSourceKind,
        ImportState,
    };
    ImportPlan {
        source: ImportSourceKind::Canopy,
        install: import_install(),
        items: vec![
            ImportItem {
                id: "project:demo".into(),
                kind: ImportItemKind::Project,
                name: "demo".into(),
                group: Some("Demo workspace".into()),
                state: ImportState::AlreadyImported,
                reason: Some("already a fleet project".into()),
                fleet_ref: Some("demo-ab12".into()),
                selected: false,
                facts: vec![ImportFact::new("Remote", "https://example.test/o/demo.git")],
                notes: vec![],
                worktrees: 3,
            },
            ImportItem {
                id: "mcp:s1/c1".into(),
                kind: ImportItemKind::McpServer,
                name: "search".into(),
                group: None,
                state: ImportState::New,
                reason: None,
                fleet_ref: None,
                selected: true,
                facts: vec![ImportFact::new("Command", "npx -y search-mcp")],
                notes: vec![ImportNote::warning(
                    "API_KEY is unfilled; set it through fleet mcp-server secret set",
                )],
                worktrees: 0,
            },
            ImportItem {
                id: "mcp_migration:canopy-mcp-legacy".into(),
                kind: ImportItemKind::McpMigration,
                name: "canopy-mcp-legacy".into(),
                group: None,
                state: ImportState::New,
                reason: None,
                fleet_ref: None,
                selected: false,
                facts: vec![ImportFact::new("Target", "https://mcp.example.test/mcp")],
                notes: vec![ImportNote::info("Preserves project and session selections")],
                worktrees: 0,
            },
        ],
        notes: vec![ImportNote::warning(
            "workspaces/x/workspace.json: unsupported version 2",
        )],
        truncated: 0,
    }
}

pub(crate) fn import_report() -> fleet_core::import::ImportReport {
    use fleet_core::import::{
        ImportItemKind, ImportItemResult, ImportNote, ImportOutcome, ImportReport,
        ImportSourceKind, ImportWorktrees,
    };
    ImportReport {
        source: ImportSourceKind::Canopy,
        dry_run: false,
        results: vec![
            ImportItemResult {
                id: "project:demo".into(),
                kind: ImportItemKind::Project,
                name: "demo".into(),
                outcome: ImportOutcome::Imported,
                message: None,
                fleet_ref: Some("demo-ab12".into()),
                notes: vec![],
                worktrees: Some(ImportWorktrees {
                    found: 3,
                    attached: 2,
                    already: 0,
                    failed: 1,
                }),
            },
            ImportItemResult {
                id: "mcp:s1/c1".into(),
                kind: ImportItemKind::McpServer,
                name: "search".into(),
                outcome: ImportOutcome::Failed,
                message: Some("the managed server name is taken".into()),
                fleet_ref: None,
                notes: vec![ImportNote::info("retry after renaming")],
                worktrees: None,
            },
            ImportItemResult {
                id: "mcp_migration:canopy-mcp-legacy".into(),
                kind: ImportItemKind::McpMigration,
                name: "canopy-mcp-legacy".into(),
                outcome: ImportOutcome::Imported,
                message: None,
                fleet_ref: Some("canopy-mcp-legacy".into()),
                notes: vec![ImportNote::info("Project and session selections preserved")],
                worktrees: None,
            },
        ],
    }
}

pub(crate) fn plugin_selection() -> fleet_core::plugins::PluginSelection {
    fleet_core::plugins::PluginSelection {
        extensions: Vec::new(),
        mcp_servers: Vec::new(),
        enabled: vec!["ud-perf".into()],
        disabled_skills: vec![fleet_core::plugins::SkillRef::new(
            "ud-perf",
            "memory-audit",
        )],
    }
}

pub(crate) fn plugin_patch() -> fleet_core::plugins::PluginPatch {
    fleet_core::plugins::PluginPatch {
        extensions: Vec::new(),
        enable_mcp: Vec::new(),
        disable_mcp: Vec::new(),
        enable: vec!["ud-perf".into()],
        disable: vec![],
        enable_skills: vec![],
        disable_skills: vec![fleet_core::plugins::SkillRef::new(
            "ud-perf",
            "memory-audit",
        )],
    }
}

pub(crate) fn session_plugins_info() -> fleet_core::plugins::SessionPluginsInfo {
    fleet_core::plugins::SessionPluginsInfo {
        session: session_id(),
        project: Some(project_id()),
        selection: plugin_selection(),
        generation: 3,
        pending: true,
        supported: true,
    }
}

pub(crate) fn session_commands() -> fleet_core::commands::SessionCommands {
    use fleet_core::commands::{CommandInfo, CommandKind, CommandSyntax, SessionCommands};
    SessionCommands {
        session: session_id(),
        project: Some(project_id()),
        rev: 12,
        loaded: true,
        syntax: CommandSyntax::Dollar,
        commands: vec![
            CommandInfo::new("review", CommandKind::Skill)
                .described("Review the diff")
                .hinted("<pr>"),
            CommandInfo::new("ud-perf:memory-audit", CommandKind::Command),
        ],
        truncated: false,
    }
}

pub(crate) fn plugin_entry() -> fleet_core::plugins::PluginEntry {
    use fleet_core::plugins::{
        PluginEntry, PluginInventory, PluginLayoutKind, PluginMcpServer, PluginMember, PluginSource,
    };
    PluginEntry {
        builtin: false,
        name: "ud-perf".into(),
        version: Some("1.2.0".into()),
        description: Some("Performance helpers".into()),
        source: PluginSource::Path {
            path: "/src/agent-plugins/plugins/ud-perf".into(),
            root: None,
        },
        root: "ab".repeat(32),
        layouts: vec![PluginLayoutKind::Source],
        agy_layout: false,
        inventory: PluginInventory {
            skills: vec![PluginMember {
                name: "react-memory-patterns".into(),
                description: "Find leaks".into(),
            }],
            commands: vec![PluginMember {
                name: "memory-audit".into(),
                description: String::new(),
            }],
            agents: vec![],
            mcp_servers: vec![PluginMcpServer {
                name: "perf-mcp".into(),
                transport: "stdio".into(),
            }],
            hooks: 0,
            extension: None,
        },
        warnings: vec!["a warning".into()],
        added_at: T0,
    }
}

pub(crate) fn marketplace_preview() -> fleet_core::plugins::MarketplacePreview {
    use fleet_core::plugins::{CatalogEffect, MarketplacePreview, PluginPreview, SkippedPlugin};
    let entry = plugin_entry();
    MarketplacePreview {
        plugins: vec![PluginPreview {
            name: entry.name,
            version: entry.version,
            description: entry.description,
            source: entry.source,
            layouts: entry.layouts,
            agy_layout: entry.agy_layout,
            inventory: entry.inventory,
            warnings: entry.warnings,
            effect: CatalogEffect::Replaces,
        }],
        skipped: vec![SkippedPlugin {
            path: "plugins/broken".into(),
            reason: "not a plugin".into(),
        }],
        truncated: false,
    }
}

pub(crate) fn endpoint_profile() -> fleet_core::EndpointProfile {
    use fleet_core::endpoint::{EndpointApi, EndpointAuth, EndpointCompat, EndpointVia, SecretRef};
    fleet_core::EndpointProfile {
        id: endpoint_id(),
        name: "cpa".into(),
        api: EndpointApi::Anthropic,
        base_url: "http://127.0.0.1:8317".into(),
        auth: EndpointAuth::Bearer {
            secret: SecretRef("env:CPA_KEY".into()),
        },
        headers: std::collections::BTreeMap::new(),
        model_map: std::collections::BTreeMap::new(),
        compat: EndpointCompat::default(),
        via: EndpointVia::Gateway,
    }
}

/// One of every `ResponseBody` variant.
pub(crate) fn all_responses() -> Vec<ResponseBody> {
    let entry = WorktreeEntry {
        worktree: worktree(),
        status: Some(worktree_status()),
        pull_request: Some(pull_request()),
        diff_provenance: None,
    };
    vec![
        ResponseBody::Pong,
        ResponseBody::Ok,
        ResponseBody::DaemonStatus(DaemonStatus {
            daemon: daemon_info(),
            epoch: Epoch(3),
            uptime_ms: 1234,
            rss_bytes: Some(50_000_000),
            counters: DaemonCounters {
                connections: 2,
                sessions: 1000,
                ..Default::default()
            },
            mcp_http: Some(McpHttpInfo {
                url: "http://127.0.0.1:7777/mcp".into(),
                error: None,
            }),
            github: Some(GithubStatus {
                auth: GithubAuth::Ready,
                tracked: 12,
                core: Some(RateLimit {
                    limit: 5000,
                    remaining: 4990,
                    reset_at: T0,
                }),
                graphql: None,
                paused_until: None,
            }),
            caller: None,
            shared_sessions: None,
            earlier_children: Vec::new(),
            earlier_children_total: 0,
            outside_callers_limited: false,
            earlier_registry_problem: None,
            codex_threads_problem: None,
            agent_build_error: None,
            store_copy: Some(Box::new(fleet_core::store_copy::StoreCopy {
                path: Some("/home/me/.fleet/copies/fleet.db".into()),
                taken_at: Some(T0),
                bytes: Some(21_000_000_000),
                ..Default::default()
            })),
            in_job: false,
        }),
        ResponseBody::Subscribed {
            sub: SubscriptionId(5),
            cursor: cursor(),
        },
        ResponseBody::Projects(Page {
            items: vec![project()],
            next: Some("n".into()),
        }),
        ResponseBody::Project(project()),
        ResponseBody::ProjectAdded(fleet_protocol::response::ProjectAdded {
            project: project(),
            candidates: vec![candidate()],
        }),
        ResponseBody::WorktreeCandidates(vec![candidate()]),
        ResponseBody::WorktreesAttached(vec![
            AttachResult {
                path: PathBuf::from("/src/demo-feature"),
                outcome: AttachOutcome::Attached(entry.clone()),
            },
            AttachResult {
                path: PathBuf::from("/src/demo-again"),
                outcome: AttachOutcome::AlreadyAttached(entry.clone()),
            },
            AttachResult {
                path: PathBuf::from("/src/elsewhere"),
                outcome: AttachOutcome::Failed(ProtoError::new(
                    ErrorCode::InvalidRequest,
                    "/src/elsewhere is not a worktree of project demo's repository",
                )),
            },
        ]),
        ResponseBody::Worktrees(Page::last(vec![entry.clone()])),
        ResponseBody::Worktree(entry),
        ResponseBody::Sessions(Page::last(vec![session()])),
        ResponseBody::Session(session()),
        ResponseBody::Transcript(Page::last(vec![item()])),
        ResponseBody::TurnStarted { turn: turn_id() },
        ResponseBody::CompactStarted {
            turn: turn_id(),
            queued: true,
            own_session: true,
        },
        ResponseBody::SessionOpened(SessionOpened {
            session: session(),
            items: vec![item()],
            before: Some("41".into()),
            sub: SubscriptionId(5),
            cursor: cursor(),
            event_seq: 1_700_000_000_000_042,
            pending_approvals: vec![approval_request()],
            capabilities: Some(Capabilities {
                interrupt: true,
                in_band_tools: true,
                // An agent's plan (`agy`'s `_meta.antigravity.tier`).
                account_plan: Some(Box::new(fleet_core::AccountPlan {
                    name: "Plan Tier".into(),
                    id: "tier-id".into(),
                })),
                ..Capabilities::default()
            }),
            commands: Some(Box::new(session_commands())),
        }),
        ResponseBody::Delegations(Page::last(vec![fleet_protocol::DelegationRow {
            delegation: delegation(),
            notice_overdue: Some("OVERDUE".into()),
            no_sign_of_work: Some("silent".into()),
        }])),
        ResponseBody::Blob(BlobChunk {
            text: "tool output".into(),
            offset: 0,
            total: 100_000,
            next: Some(11),
        }),
        ResponseBody::SessionDetail(Box::new(SessionDetail {
            session: session(),
            pending_approvals: vec![approval_request()],
            capabilities: Some(Capabilities::default()),
            plugins: Some(session_plugins_info()),
            stale_legacy_owner: false,
            fork_commit_unconfirmed: false,
            dispatch_blocked: None,
            dispatch_unconfirmed: None,
            dispatch_repair: None,
            last_turn_user_item: Some(item_id()),
            last_turn_hosted_message_id: None,
            running_turn_user_item: Some(ItemId::from_uuid(Uuid::from_u128(0x0506))),
            running_turn_hosted_message_id: None,
            background_command: false,
        })),
        ResponseBody::Plugins(vec![plugin_entry()]),
        ResponseBody::Plugin(plugin_entry()),
        ResponseBody::MarketplacePreview(marketplace_preview()),
        ResponseBody::PluginUpdated(fleet_core::plugins::PluginUpdate {
            plugin: plugin_entry(),
            changed: true,
        }),
        ResponseBody::PluginUsage(vec![fleet_core::plugins::PluginUsage {
            plugin: "ud-perf".into(),
            projects: vec![project_id()],
            sessions: vec![session_id()],
            sessions_total: 1,
            sessions_live: 1,
        }]),
        ResponseBody::SessionPlugins(session_plugins_info()),
        ResponseBody::ProjectPlugins(plugin_selection().into()),
        ResponseBody::Harnesses(vec![HarnessInfo {
            kind: HarnessKind::Acp,
            agents: vec![
                HarnessAgentInfo {
                    select_options: Vec::new(),
                    id: "claude-acp".into(),
                    display_name: "Claude (ACP)".into(),
                    unavailable_reason: Some("adapter binary not found".into()),
                    antigravity_preset: None,
                    capabilities: Capabilities::default(),
                    models: vec![model_info()],
                    effort_levels: Vec::new(),
                    routed_catalogs: None,
                },
                HarnessAgentInfo {
                    select_options: Vec::new(),
                    unavailable_reason: None,
                    antigravity_preset: None,
                    id: "antigravity".into(),
                    display_name: "Antigravity".into(),
                    capabilities: Capabilities::default(),
                    models: Vec::new(),
                    effort_levels: Vec::new(),
                    routed_catalogs: Some(fleet_protocol::response::RoutedCatalogs {
                        shared_models: false,
                        default_endpoint: Some(gemini_endpoint_id()),
                        routes: vec![fleet_protocol::response::RoutedCatalog {
                            select_options: Vec::new(),
                            endpoint: gemini_endpoint_id(),
                            models: vec![fleet_core::capabilities::ModelInfo::new(
                                "synthetic-gemini",
                                "Synthetic Gemini",
                            )],
                            reasoning_effort: true,
                        }],
                    }),
                },
            ],
            default_agent: Some("claude-acp".into()),
            capabilities: Capabilities::default(),
            models: vec![model_info()],
            effort_levels: vec!["low".into(), "high".into()],
        }]),
        ResponseBody::Endpoints(vec![
            EndpointInfo {
                profile: endpoint_profile(),
                source: EndpointSource::Config,
                shadowed: true,
                default_for: vec![HarnessKind::Claude],
                default_for_agents: Vec::new(),
                connection: Some("cpa".into()),
            },
            EndpointInfo {
                profile: fleet_core::endpoint::EndpointProfile {
                    id: gemini_endpoint_id(),
                    name: "cpa-gemini".into(),
                    api: fleet_core::endpoint::EndpointApi::Gemini,
                    ..endpoint_profile()
                },
                source: EndpointSource::Config,
                shadowed: false,
                default_for: Vec::new(),
                default_for_agents: vec![fleet_core::model::HarnessRef {
                    kind: HarnessKind::Acp,
                    agent: Some("antigravity".into()),
                }],
                connection: Some("cpa".into()),
            },
        ]),
        ResponseBody::Endpoint(EndpointInfo {
            profile: endpoint_profile(),
            source: EndpointSource::Store,
            shadowed: false,
            default_for: Vec::new(),
            default_for_agents: Vec::new(),
            connection: None,
        }),
        ResponseBody::EndpointTest(EndpointTest {
            endpoint: endpoint_id(),
            name: "cpa".into(),
            via: fleet_core::endpoint::EndpointVia::Gateway,
            path: "/v1/models".into(),
            ok: true,
            status: Some(200),
            elapsed_ms: 12,
            attribution: vec![RouteAttribution {
                header: "x-cpa-trace-id".into(),
                last_value: Some("1-2-3".into()),
                count: 1,
            }],
            error: None,
            failure: None,
            models: vec!["claude-sonnet-4-5".into(), "gpt-5".into()],
            models_total: 2,
            proxy_version: Some("8.0.27".into()),
        }),
        ResponseBody::SessionRoute(Some(SessionRoute {
            session: session_id(),
            endpoint: endpoint_id(),
            name: "cpa".into(),
            requests: 3,
            in_flight: 0,
            success: 2,
            client_errors: 1,
            server_errors: 0,
            upstream_errors: 0,
            credential_rejections: 1,
            observation_drops: 0,
            bytes_in: 100,
            bytes_out: 200,
            attribution: vec![],
            connection: Some("cpa".into()),
            cpa_version: Some("8.0.27".into()),
            accounts: vec![RouteAccount {
                auth_index: "abc123".into(),
                responses: 3,
                current: true,
            }],
        })),
        ResponseBody::ImportInstalls(vec![import_install()]),
        ResponseBody::ImportPlan(import_plan()),
        ResponseBody::ImportReport(import_report()),
        ResponseBody::SessionCommands(session_commands()),
        ResponseBody::Resumed(fleet_protocol::ResumeOutcome {
            session: session(),
            model_confirmation_pending: false,
            model_choice_state: None,
            model_choice_candidate: None,
            resumed: vec![session_id()],
            model_held: Vec::new(),
            model_reaffirm: Vec::new(),
            refused: vec![fleet_protocol::ResumeRefusal {
                session: session_id(),
                reason: "it has no native conversation id recorded".into(),
            }],
        }),
        ResponseBody::AttachmentStaged(fleet_protocol::StagedAttachment {
            path: "/home/me/.fleet/attachments/s/staged/screenshot-1.png".into(),
            attachment: attachment(),
        }),
        ResponseBody::ClaudeSettingSources(fleet_protocol::ClaudeSettingSources {
            sources: fleet_core::setting_sources::SettingSources {
                project: true,
                ..fleet_core::setting_sources::SettingSources::NONE
            },
            origin: fleet_protocol::SettingSourcesOrigin::Stored,
            config: Some(fleet_core::setting_sources::SettingSources::NONE),
        }),
        ResponseBody::Limits(fleet_protocol::LimitsInfo {
            limits: vec![
                fleet_protocol::LimitInfo {
                    key: "max_tree_concurrency".into(),
                    value: 128,
                    origin: fleet_protocol::LimitOrigin::Stored,
                    config: Some(32),
                    default: 64,
                    min: 1,
                    max: 1024,
                    unit: fleet_core::limits::LimitUnit::Count,
                    applies: fleet_core::limits::LimitApplies::Live,
                    running: None,
                },
                fleet_protocol::LimitInfo {
                    key: "max_live_sessions".into(),
                    value: 512,
                    origin: fleet_protocol::LimitOrigin::Stored,
                    config: None,
                    default: 256,
                    min: 1,
                    max: 8192,
                    unit: fleet_core::limits::LimitUnit::Count,
                    applies: fleet_core::limits::LimitApplies::Restart,
                    running: Some(256),
                },
            ],
            notes: Vec::new(),
        }),
        ResponseBody::OnRestart(fleet_protocol::OnRestartInfo {
            on_restart: fleet_core::model::OnRestart::Manual,
            stored: true,
        }),
        ResponseBody::InterruptedOutcome(fleet_protocol::InterruptedOutcome {
            resumed: vec![SessionId::from_uuid(Uuid::from_u128(0x5e55))],
            continued: vec![SessionId::from_uuid(Uuid::from_u128(0x5e55))],
            queued: vec![SessionId::from_uuid(Uuid::from_u128(0x5e57))],
            dismissed: Vec::new(),
            failed: vec![fleet_protocol::ResumeRefusal {
                session: SessionId::from_uuid(Uuid::from_u128(0x5e56)),
                reason: "the harness exited before it was ready".into(),
            }],
        }),
        ResponseBody::AccountProxy(None),
        ResponseBody::AccountProxyResult(account_proxy_result()),
        ResponseBody::McpServers(vec![mcp_server_entry()]),
        ResponseBody::McpServer(mcp_server_entry()),
        ResponseBody::McpServerUsage(fleet_core::mcp_servers::McpServerUsage {
            project_defaults: vec![project_id()],
            sessions: vec![session_id()],
            session_total: 1,
            live_sessions: 1,
        }),
        ResponseBody::McpSignInStarted(fleet_core::mcp_servers::McpSignInStarted {
            attempt: fleet_core::McpSignInId::from_uuid(Uuid::from_u128(0x0909)),
            authorize_url: "https://auth.example.com/authorize?state=example".into(),
            redirect_uri: "http://127.0.0.1:3118/callback".into(),
            expires_at: Timestamp(T0.0 + 600_000),
        }),
        ResponseBody::McpSignInResult(fleet_core::mcp_servers::McpSignInResult::SignedIn {
            entry: Box::new(mcp_oauth_entry(true)),
        }),
        ResponseBody::McpSignOutResult(fleet_core::mcp_servers::McpSignOutResult {
            entry: mcp_oauth_entry(false),
            revoked: true,
        }),
        ResponseBody::ScheduledSend(scheduled_send()),
        ResponseBody::ScheduledSends(fleet_protocol::Page {
            items: vec![*scheduled_send()],
            next: Some("1700000000000:00".into()),
        }),
        ResponseBody::WorktreeHints(fleet_protocol::response::WorktreeHints {
            root: PathBuf::from("/fleet/worktrees"),
            complete: true,
            observed_at: T0,
            worktrees: vec![fleet_protocol::response::WorktreeHint {
                id: worktree_id(),
                project: project_id(),
                path: PathBuf::from("/fleet/worktrees/demo/fern-a1b2"),
                state: fleet_protocol::response::WorktreeHintState::Surplus,
                recyclable_since: Some(T0),
            }],
        }),
        ResponseBody::WorktreeBase(fleet_protocol::WorktreeBase {
            worktree: worktree_id(),
            base_branch: Some("feature/parent".into()),
            effective_base: Some("refs/heads/feature/parent".into()),
        }),
        ResponseBody::CanopyAccount(canopy_account()),
        ResponseBody::CanopySignInStarted(fleet_core::canopy::CanopySignInStarted {
            attempt: fleet_core::CanopySignInId::from_uuid(Uuid::from_u128(0x0a0a)),
            authorize_url: "https://canopy.example/consent?state=example".into(),
            redirect_uri: "http://127.0.0.1:4118/callback".into(),
            expires_at: Timestamp(T0.0 + 600_000),
        }),
        ResponseBody::CanopySignInResult(fleet_core::canopy::CanopySignInResult::SignedIn {
            account: Box::new(canopy_account()),
            cleanup: None,
        }),
        ResponseBody::CanopySignedOut(fleet_core::canopy::CanopySignedOut {
            revoked: true,
            error: None,
        }),
        ResponseBody::UsageResume(fleet_protocol::UsageResumeInfo {
            enabled: false,
            stored: true,
        }),
        ResponseBody::CanopyAccount(canopy_account_with_turn_signal(true)),
        ResponseBody::WorktreeGroups(vec![fleet_protocol::WorktreeGroupEntry {
            group: worktree_group(),
            worktrees: 3,
        }]),
        ResponseBody::WorktreeGroup(worktree_group()),
        ResponseBody::CanopyWebLink(fleet_core::canopy::CanopyWebLink {
            url: "https://canopy.example/api/v1/desktop-app/auth-link/consume".into(),
        }),
        ResponseBody::RemoteControl(remote_control()),
        ResponseBody::RemotePairingLink(remote_pairing_link()),
        ResponseBody::CompactThread(fleet_protocol::response::CompactThreadResult {
            session: session_id(),
            operation: "synthetic-operation".into(),
            status: fleet_protocol::response::CompactThreadStatus::Unknown,
            observed: true,
            observation: Some("Compaction observed; trigger unknown".into()),
            warning: "Codex can interrupt a turn that races the idle check.".into(),
        }),
        ResponseBody::DelegationDelivery(Page::last(vec![
            fleet_core::model::DelegationDeliveryOutcome {
                parent: session_id(),
                child: SessionId::from_uuid(Uuid::from_u128(0x0304)),
                generation: 7,
                outcome: fleet_core::model::DelegationDeliveryState::DeliveryUnresolved,
            },
        ])),
        ResponseBody::CompactionMarkerRepair {
            session: session_id(),
            confirmation: Uuid::from_u128(0x0102).to_string(),
        },
        ResponseBody::DispatchRepairPreview {
            session: session_id(),
            turn: turn_id(),
            challenge: fleet_core::RequestId::from_uuid(Uuid::from_u128(0x0a0a)),
            attempt: request_id(),
        },
        ResponseBody::DispatchRepaired(fleet_protocol::response::DispatchRepairResult {
            session: session_id(),
            turn: turn_id(),
            at: Timestamp(1_700_000_000_000),
            state: "parked".into(),
            parked: true,
            fenced: true,
        }),
        ResponseBody::DispatchRepairOutcome(
            fleet_protocol::response::DispatchRepairOutcome::Pending,
        ),
        ResponseBody::SessionCreated(fleet_protocol::response::SessionCreateReceipt {
            session: session(),
            initial_turn: Some(Ok(turn_id())),
        }),
        ResponseBody::SessionCreatedAndSubscribed {
            receipt: fleet_protocol::response::SessionCreateReceipt {
                session: session(),
                initial_turn: Some(Ok(turn_id())),
            },
            sub: SubscriptionId(2),
            cursor: Cursor {
                epoch: Epoch(3),
                seq: 17,
            },
        },
        ResponseBody::ToolResult {
            text: r#"{"ok":true,"sessions":[],"next_cursor":null}"#.into(),
            is_error: false,
        },
        ResponseBody::SessionMcpServers(SessionMcpServers {
            servers: vec![SessionMcpServer {
                name: "docs".parse().unwrap(),
                readiness: McpReadiness::Configured,
            }],
        }),
        ResponseBody::RemoteMessaging(fleet_core::remote::RemoteMessaging::default()),
        ResponseBody::SessionMcpToolResult(SessionMcpToolResult {
            content: vec![],
            is_error: Some(false),
            structured_content: None,
        }),
        ResponseBody::GithubRead(response::GithubRead::Quota { retry_at: T0 }),
        ResponseBody::ExtensionApprovals(fleet_core::plugins::ApprovalPage::default()),
        ResponseBody::ExtensionApprovalEdited("Marked as seen".into()),
    ]
}

/// A failed check of a saved connection: the shape `test_account_proxy`
/// answers when the proxy rejects its key.
pub(crate) fn account_proxy_result() -> fleet_protocol::AccountProxyResult {
    let check = fleet_protocol::ProxyCheck {
        ok: false,
        failure: Some(fleet_protocol::ProxyFailure::Unauthorized),
        status: Some(401),
        version: Some("6.1.0".into()),
        models: vec![
            fleet_protocol::ProxyModel {
                id: "claude-sonnet-4-5".into(),
                owned_by: Some("anthropic".into()),
            },
            fleet_protocol::ProxyModel {
                id: "gpt-5".into(),
                owned_by: None,
            },
        ],
        checked_at: fleet_core::Timestamp(1_700_000_000_000),
        elapsed_ms: 42,
        message: Some("the proxy rejected the client key".into()),
    };
    fleet_protocol::AccountProxyResult {
        proxy: Some(fleet_protocol::AccountProxy {
            name: "cpa".into(),
            url: "http://127.0.0.1:8317".into(),
            key: Some(fleet_core::endpoint::SecretRef("env:CPA_KEY".into())),
            source: fleet_protocol::EndpointSource::Store,
            routes: vec![fleet_core::model::HarnessKind::Claude],
            check: Some(check.clone()),
        }),
        check,
    }
}

pub(crate) fn attachment() -> fleet_core::attachment::Attachment {
    fleet_core::attachment::Attachment {
        name: "Screenshot 1.png".into(),
        kind: fleet_core::attachment::AttachmentKind::Image,
        mime: "image/png".into(),
        size: 48_213,
    }
}

/// One of every `EventBody` variant.
pub(crate) fn all_events() -> Vec<EventBody> {
    vec![
        EventBody::Session {
            project: Some(project_id()),
            event: session_event(EventKind::ApprovalRequested {
                request: approval_request(),
            }),
        },
        EventBody::Session {
            project: None,
            event: session_event(EventKind::ItemUpserted { item: item() }),
        },
        // A compaction notice with its counts (`session.compact`).
        EventBody::Session {
            project: None,
            event: session_event(EventKind::Notice {
                notice: fleet_core::event::Notice {
                    severity: fleet_core::event::Severity::Info,
                    code: "compact_boundary".into(),
                    message: "conversation history was compacted".into(),
                    limit: None,
                    compaction: Some(fleet_core::event::Compaction {
                        trigger: fleet_core::event::CompactTrigger::Manual,
                        tokens_before: Some(512_000),
                        tokens_after: Some(41_000),
                    }),
                },
            }),
        },
        EventBody::SessionUpserted(session()),
        EventBody::SessionUpserted(Session {
            interrupted: Some(Box::new(fleet_core::model::Interruption {
                at: T0,
                cause: fleet_core::model::InterruptionCause::Shutdown,
                mid_turn: true,
                cancelled_approvals: 1,
                continued: false,
                resume_error: Some("the harness exited before it was ready".into()),
                limit: None,
            })),
            ..session()
        }),
        EventBody::ProjectUpserted(project()),
        EventBody::ProjectRemoved { id: project_id() },
        EventBody::WorktreeUpserted(worktree()),
        EventBody::WorktreeStatus {
            id: worktree_id(),
            project: project_id(),
            status: worktree_status(),
        },
        EventBody::WorktreePullRequest {
            id: worktree_id(),
            project: project_id(),
            pull_request: Some(pull_request()),
        },
        EventBody::WorktreeRemoved {
            id: worktree_id(),
            project: project_id(),
        },
        EventBody::DelegationUpserted(delegation()),
        EventBody::SessionPlugins(session_plugins_info()),
        EventBody::SnapshotRequired {
            reason: SnapshotReason::CursorExpired,
        },
        EventBody::SessionCommands(session_commands()),
        EventBody::CatalogChanged(Catalog::Plugins),
        EventBody::CatalogChanged(Catalog::ProjectPlugins {
            project: project_id(),
        }),
        EventBody::CatalogChanged(Catalog::McpServers),
        EventBody::CatalogChanged(Catalog::OnRestart),
        EventBody::CatalogChanged(Catalog::Canopy),
        EventBody::CatalogChanged(Catalog::UsageResume),
        EventBody::ScheduledSendUpserted(scheduled_send()),
        EventBody::ScheduledSendUpserted({
            let mut auto = scheduled_send();
            auto.created_by = fleet_core::scheduled::ScheduledBy::UsageLimit {
                attempt: 2,
                resets_at: Some(1_700_003_600),
                limit_kind: fleet_core::model::UsageLimitKind::Unknown,
                stop_at: None,
            };
            auto
        }),
        EventBody::WorktreeGroupUpserted(worktree_group()),
        EventBody::WorktreeGroupRemoved {
            id: group_id(),
            project: project_id(),
        },
        EventBody::BackgroundJobFinished {
            session: session_id(),
            project: Some(project_id()),
            id: "job".into(),
            status: fleet_protocol::response::JobStatus::Exited(7),
        },
        EventBody::SessionPanelChanged {
            session: session_id(),
            project: Some(project_id()),
        },
    ]
}

/// Every top-level client message (and every request body).
pub(crate) fn all_client_messages() -> Vec<ClientMessage> {
    let mut out = vec![
        ClientMessage::Hello(Hello {
            protocol: ProtocolRange { min: 1, max: 2 },
            codec: Codec::MessagePack,
            client: ClientInfo {
                kind: ClientKind::McpStdio,
                name: "fleet".into(),
                version: "0.1.0".into(),
            },
            features: Vec::new(),
            client_nonce: None,
            session: None,
        }),
        ClientMessage::Auth(Auth {
            proof: Proof(auth_proof(b"token", fixed_nonce().as_bytes())),
            session: None,
            remote: None,
        }),
        ClientMessage::Auth(Auth {
            proof: Proof(auth_proof(b"token", fixed_nonce().as_bytes())),
            session: None,
            remote: Some(handshake::RemoteProof {
                proof: Proof(auth_proof(
                    b"remote secret fixture",
                    fixed_nonce().as_bytes(),
                )),
                controller: Some(handshake::RemoteController {
                    device: "device_1".into(),
                    kind: fleet_core::remote::RemoteKind::Hosted,
                    session: "session_1".into(),
                    delegated: true,
                }),
            }),
        }),
        ClientMessage::LeaseRenew,
        ClientMessage::Goodbye,
    ];
    out.extend(all_requests().into_iter().enumerate().map(|(i, body)| {
        let request = Request::new(u64::try_from(i).unwrap(), body);
        // Exercise the metadata on every other request.
        ClientMessage::Request(if i % 2 == 0 {
            request
        } else {
            request.with_meta(RequestMeta {
                idempotency_key: Some(format!("key-{i}").into()),
                deadline_ms: Some(5_000),
                trace_id: Some("trace-1".into()),
                ..RequestMeta::default()
            })
        })
    }));
    out
}

/// Every top-level server message (every response body, event body and an error).
pub(crate) fn all_server_messages() -> Vec<ServerMessage> {
    let mut out = vec![
        ServerMessage::Challenge(Challenge {
            nonce: fixed_nonce(),
            server_protocol: ProtocolRange::CURRENT,
            daemon_pid: None,
            instance_id: None,
            server_proof: None,
            session_server_proof: None,
            remote_server_proof: None,
        }),
        ServerMessage::Welcome(Welcome {
            protocol: PROTOCOL_VERSION,
            epoch: Epoch(3),
            daemon: daemon_info(),
            manifest: Manifest::current(),
        }),
        ServerMessage::Deltas(delta_batch()),
        ServerMessage::Response(Response::err(
            9,
            ProtoError::resource_exhausted("too many sessions").retry_after_ms(500),
        )),
        ServerMessage::Goodbye {
            reason: GoodbyeReason::Shutdown,
        },
    ];
    out.extend(
        all_responses().into_iter().enumerate().map(|(i, body)| {
            ServerMessage::Response(Response::ok(u64::try_from(i).unwrap(), body))
        }),
    );
    out.extend(all_events().into_iter().enumerate().map(|(i, body)| {
        ServerMessage::Event(EventEnvelope {
            sub: SubscriptionId(5),
            cursor: Cursor {
                epoch: Epoch(3),
                seq: u64::try_from(i).unwrap(),
            },
            body,
        })
    }));
    out
}
