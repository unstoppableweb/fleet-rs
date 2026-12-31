//! Shared fixtures for the integration tests.

use std::collections::BTreeMap;
use std::path::PathBuf;

use fleet_core::endpoint::{
    EndpointApi, EndpointAuth, EndpointCompat, EndpointProfile, EndpointVia,
};
use fleet_core::event::{ContentBlock, Item, ItemBody, Role, ToolCall, ToolKind, ToolStatus};
use fleet_core::model::{
    Delegation, DelegationPhase, DelegationStatus, HarnessKind, HarnessRef, NativeRef,
    PermissionMode, Project, ProjectSource, Session, SessionState, Worktree, WorktreeState,
};
use fleet_core::{EndpointId, ItemId, ProjectId, SessionId, Slug, Timestamp, TurnId, WorktreeId};
use fleet_store::{Store, StoreConfig};

pub(crate) fn open(dir: &tempfile::TempDir) -> Store {
    open_with(dir, StoreConfig::default())
}

pub(crate) fn open_with(dir: &tempfile::TempDir, config: StoreConfig) -> Store {
    Store::open(dir.path().join("fleet.db"), config).unwrap()
}

pub(crate) fn db_path(dir: &tempfile::TempDir) -> PathBuf {
    dir.path().join("fleet.db")
}

pub(crate) fn project(name: &str) -> Project {
    Project {
        rank: None,
        id: ProjectId::new(),
        slug: Slug::generate(),
        name: name.into(),
        source: ProjectSource::Remote {
            url: "https://example.com/r.git".into(),
        },
        mirror_path: PathBuf::from("/tmp/mirror.git"),
        default_branch: "main".into(),
        local_repo: None,
        state: fleet_core::model::ProjectState::Ready,
        created_at: Timestamp::now(),
        reuse: fleet_core::model::WorktreeReuse::default(),
    }
}

pub(crate) fn worktree(project: ProjectId) -> Worktree {
    Worktree {
        pinned: false,
        base_branch: None,
        rank: None,
        id: WorktreeId::new(),
        project_id: project,
        slug: Slug::generate(),
        branch: "feature".into(),
        base_ref: "main".into(),
        path: PathBuf::from("/tmp/wt"),
        state: WorktreeState::Ready,
        created_at: Timestamp::now(),
        origin: fleet_core::model::WorktreeOrigin::Owned,
        label: None,
        created_by: None,
        recyclable_since: None,
        group: None,
    }
}

pub(crate) fn session() -> Session {
    let id = SessionId::new();
    Session {
        pinned: false,
        speed: fleet_core::SessionSpeed::Normal,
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
        parent: None,
        root: id,
        depth: 0,
        project_id: None,
        worktree_id: None,
        cwd: PathBuf::from("/tmp/wt"),
        harness: HarnessRef::new(HarnessKind::Fake),
        model: None,
        reasoning_effort: None,
        permission_mode: PermissionMode::Ask,
        endpoint: None,
        title: "t".into(),
        state: SessionState::Idle,
        native: NativeRef::default(),
        created_at: Timestamp::now(),
        last_active_at: Timestamp::now(),
        tab_order: 0,
        hidden: false,
        last_turn: None,
        interrupted: None,
        checkout: None,
        open_questions: 0,
        focus: false,
    }
}

pub(crate) fn message_item(text: &str) -> Item {
    Item {
        id: ItemId::new(),
        turn: Some(TurnId::new()),
        body: ItemBody::Message {
            role: Role::Assistant,
            content: vec![ContentBlock::Text {
                text: text.to_owned(),
            }],
        },
        native_id: Some("native-1".into()),
        parent: None,
        order: None,
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

pub(crate) fn tool_item(status: ToolStatus) -> Item {
    Item {
        id: ItemId::new(),
        turn: None,
        body: ItemBody::ToolCall(ToolCall {
            name: "Bash".into(),
            kind: ToolKind::Execute,
            title: "ls -la".into(),
            input: serde_json::json!({"command": "ls -la", "n": 3, "nested": {"a": [1, 2.5, null]}}),
            status,
            output: Some("total 0".into()),
            output_blob: None,
        }),
        native_id: None,
        parent: None,
        order: None,
        created_at: None,
        source: None,
        hosted_message_id: None,
    }
}

pub(crate) fn delegation(
    parent: SessionId,
    child: SessionId,
    status: DelegationStatus,
) -> Delegation {
    Delegation {
        child,
        parent,
        root: parent,
        depth: 1,
        generation: 1,
        status,
        description: "do the thing".into(),
        created_at: Timestamp::now(),
        updated_at: Timestamp::now(),
        project: None,
        phase: DelegationPhase::default(),
        tool_item: None,
        reason: None,
        results: Vec::new(),
        notified: true,
        waiting_on: None,
        silent: false,
    }
}

pub(crate) fn endpoint(name: &str) -> EndpointProfile {
    EndpointProfile {
        id: EndpointId::new(),
        name: name.into(),
        api: EndpointApi::Anthropic,
        base_url: "http://127.0.0.1:8317".into(),
        auth: EndpointAuth::None,
        headers: BTreeMap::default(),
        model_map: BTreeMap::default(),
        compat: EndpointCompat::default(),
        via: EndpointVia::Gateway,
    }
}
