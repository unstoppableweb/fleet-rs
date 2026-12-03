//! Cached Canopy rows. These are shell entities and chat summaries, never
//! chat transcripts.

use fleet_core::{
    ProjectId, SessionId, Timestamp, WorktreeId,
    model::{Project, ProjectState, Session, SessionState, Worktree, WorktreeState},
    pull_request::{ChecksState, PullRequest},
};
use fleet_protocol::WorktreeEntry;
use fleet_relay::codec::Value;
use serde_json::json;

pub(crate) fn workspace(project: &Project) -> Value {
    json!({
        "localId": project.id.to_string(), "name": project.name,
        "type": "single-repo", "layout": "tree", "owner": {"type": "personal"},
        "status": match project.state { ProjectState::Ready => "ready", ProjectState::Preparing {..} => "preparing", ProjectState::Failed {..} => "failed", ProjectState::Unknown => "unknown" },
        "rootPath": project.local_repo.as_ref().unwrap_or(&project.mirror_path).to_string_lossy(),
        "order": project.order_key().0, "itemSortMode": "manual", "itemGroups": [], "repos": []
    }).into()
}

#[derive(Default, Clone, Copy)]
pub(crate) struct Activity {
    pub(crate) streaming: usize,
    pub(crate) approval: usize,
}

impl Activity {
    pub(crate) fn of(state: &SessionState, pending_plan: bool) -> Self {
        Self {
            streaming: usize::from(matches!(
                state,
                SessionState::Running { .. } | SessionState::AwaitingApproval { .. }
            )),
            approval: usize::from(
                pending_plan || matches!(state, SessionState::AwaitingApproval { .. }),
            ),
        }
    }
}

pub(crate) fn worktree(
    entry: &WorktreeEntry,
    project: &Project,
    activity: Activity,
    checked_at: &str,
) -> Value {
    let worktree = &entry.worktree;
    let mut row = json!({
        "localId": worktree.id.to_string(), "workspaceLocalId": worktree.project_id.to_string(),
        "branch": worktree.branch, "trackedBaseBranch": worktree.base_branch.as_ref().unwrap_or(&project.default_branch),
        "order": worktree.order_key().0, "createdAt": iso(worktree.created_at),
        "status": status(worktree), "hidden": matches!(worktree.state, WorktreeState::Archived | WorktreeState::Removing {..}),
        "isStreaming": activity.streaming > 0, "awaitingApproval": activity.approval > 0,
        // Canopy's PortalWorktreeSetupPhase: a checkout still being made is not ready.
        "setupPhase": match worktree.state { WorktreeState::Creating { .. } => "git-pending", WorktreeState::Removing { .. } => "running-teardown", _ => "idle" },
    });
    if let Some(label) = &worktree.label {
        row["label"] = json!(label.as_str());
    }
    if let Some(diff) = entry
        .status
        .as_ref()
        .and_then(|status| status.diff.as_ref())
    {
        let total = diff.total();
        row["diffStats"] = json!({"insertions": total.added, "deletions": total.removed});
    }
    if let Some(pr) = &entry.pull_request {
        row["lastKnownPrStatus"] = pull_request(pr, project, checked_at);
    }
    row.into()
}

fn status(worktree: &Worktree) -> &'static str {
    match worktree.state {
        WorktreeState::Ready => "active",
        WorktreeState::Creating { .. } => "creating",
        WorktreeState::Removing { .. } => "removing",
        WorktreeState::Archived => "archived",
        WorktreeState::Failed { .. } => "failed",
    }
}

fn pull_request(pr: &PullRequest, project: &Project, checked_at: &str) -> serde_json::Value {
    let mut status = json!({
        "prNumber": pr.number, "prUrl": pr.url, "title": pr.title, "state": pr.state,
        "checkStatus": match pr.checks { Some(ChecksState::Passing) => "passing", Some(ChecksState::Failing) => "failing", Some(ChecksState::Pending) => "pending", None => "none" },
        "reviewStatus": "none", "hasConflicts": false, "commentCount": 0, "updatedAt": iso(pr.updated_at),
    });
    if let Some(queue) = &pr.merge_queue {
        status["mergeQueue"] = json!({"inQueue": true, "phase": queue.phase});
        if let Some(position) = queue.position {
            status["mergeQueue"]["position"] = json!(position);
        }
    }
    json!({"repos": [{"repoId": project.id.to_string(), "repoName": project.name, "status": status}], "lastCheckedAt": checked_at})
}

pub(crate) fn shell(workspaces: Vec<Value>, worktrees: Vec<Value>, summaries: Vec<Value>) -> Value {
    let mut fields = Vec::with_capacity(25);
    fields.push(("workspaces".to_owned(), Value::Array(workspaces)));
    fields.push(("worktrees".to_owned(), Value::Array(worktrees)));
    fields.push(("chatSummaries".to_owned(), Value::Array(summaries)));
    for key in [
        "chatProjects",
        "standaloneChats",
        "scriptDescriptors",
        "scriptRuns",
        "hookDescriptors",
        "hookRuns",
        "plans",
        "pipelines",
        "pipelineRuns",
        "chatMessages",
        "terminalSessions",
        "fileRoots",
    ] {
        fields.push((key.to_owned(), Value::Array(Vec::new())));
    }
    for key in [
        "terminalBuffers",
        "changedFiles",
        "diffSnapshots",
        "prStatuses",
        "fileTree",
        "filePreviews",
    ] {
        fields.push((key.to_owned(), Value::Object(Vec::new())));
    }
    fields.push(("refreshing".to_owned(), Value::Bool(false)));
    fields.push(("connectionStatus".to_owned(), Value::from("active")));
    Value::Object(fields)
}

/// Characters of a session's title a summary keeps: whole characters, no
/// ellipsis, as the daemon derives a title from a prompt. An explicit title
/// has no limit, and every summary goes in one answer.
const TITLE_CHARS: usize = 60;

/// What a chat summary needs from a visible top-level session row.
#[derive(Clone)]
pub(crate) struct Chat {
    pub(crate) worktree: WorktreeId,
    title: String,
    state: SessionState,
    background: bool,
    pending_plan: bool,
    model: Option<String>,
    last_active_at: Timestamp,
}

impl Chat {
    pub(crate) fn of(session: &Session, worktree: WorktreeId) -> Self {
        Self {
            worktree,
            title: session.title.chars().take(TITLE_CHARS).collect(),
            state: session.state.clone(),
            background: !session.background.is_empty(),
            pending_plan: session.pending_plan.is_some(),
            model: session.model.as_ref().map(ToString::to_string),
            last_active_at: session.last_active_at,
        }
    }

    pub(crate) fn activity(&self) -> Activity {
        Activity::of(&self.state, self.pending_plan)
    }
}

/// Canopy's `PortalChatSummaryEntity` for one visible top-level session,
/// from its row alone. The row does not name the questions or a turn's user
/// item, so `pendingQuestions` is always empty, and `lastTurnEnd` and
/// `chatTurnGroups` are not sent: they come with the session detail reads of
/// a later change. `availableModels` is always empty: the model catalog
/// comes with a later change, and an empty list makes Canopy show its
/// disabled "managed in ..." model chip.
pub(crate) fn summary(id: SessionId, project: ProjectId, chat: &Chat) -> Value {
    let active = chat.state.is_busy();
    let mut row = json!({
        "scope": "worktree", "workspaceLocalId": project.to_string(), "worktreeLocalId": chat.worktree.to_string(),
        "localId": id.to_string(), "chatId": id.to_string(), "title": chat.title,
        "turnActive": active, "turnPhase": if active { "foreground" } else if chat.background { "background" } else { "idle" },
        "awaitingApproval": chat.activity().approval > 0, "pendingQuestions": [],
        "availableModels": [], "lastMessageAt": iso(chat.last_active_at),
    });
    if let Some(model) = &chat.model {
        row["model"] = json!(model);
    }
    row.into()
}

pub(crate) fn iso(timestamp: Timestamp) -> String {
    // A timestamp out of range shows as the epoch, as before.
    jiff::Timestamp::from_millisecond(timestamp.as_millis())
        .unwrap_or_default()
        .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}
