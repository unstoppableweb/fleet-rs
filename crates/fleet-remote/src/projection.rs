//! Cached shell rows and uncached transcript pages. Pages contain only top-level
//! user and assistant text, never tools, resources, images, reasoning or metadata.

use fleet_core::{
    ProjectId, SessionId, Timestamp, TurnId, WorktreeId,
    event::{ContentBlock, Item, ItemBody, Role, TurnOutcome},
    model::{LastTurn, Project, ProjectState, Session, SessionState, Worktree, WorktreeState},
    pull_request::{ChecksState, PullRequest},
};
use fleet_protocol::{Page, WorktreeEntry};
use fleet_relay::codec::{Value, write};
use serde_json::json;

use crate::{
    channels::{MAX_ORDINAL, REVISION},
    outbound::Prepared,
    reader::{self, Shown},
};

const MESSAGE_BYTES: usize = 16 * 1024;
const PAGE_BYTES: usize = 256 * 1024;
const CUT: &str = "[text cut at 16384 bytes]";

fn message(item: Item, id: &str) -> Option<Value> {
    let (role, content) = match item.body {
        ItemBody::Message { role, content } => (role, content),
        ItemBody::FocusedResponse { text } => (Role::Assistant, vec![ContentBlock::Text { text }]),
        _ => return None,
    };
    if item.parent.is_some() || !matches!(role, Role::User | Role::Assistant) {
        return None;
    }
    let mut text = String::new();
    let mut truncated = false;
    for block in content {
        let ContentBlock::Text { text: part } = block else {
            continue;
        };
        let room = MESSAGE_BYTES - text.len();
        if part.len() > room {
            text.push_str(&part[..part.floor_char_boundary(room)]);
            text.truncate(text.floor_char_boundary(MESSAGE_BYTES - CUT.len()));
            text.push_str(CUT);
            truncated = true;
            break;
        }
        text.push_str(&part);
    }
    (!text.is_empty()).then(|| {
        let mut message = json!({
            "id": id, "role": role, "timestamp": item.created_at.map_or(0, Timestamp::as_millis),
            "blocks": [{"type": "text", "text": text}]
        });
        if truncated {
            message["textTruncated"] = json!(true);
        }
        message.into()
    })
}

pub(crate) fn page(messages: Vec<Value>, before: Option<u64>) -> Value {
    let mut fields = vec![
        ("messages".into(), Value::Array(messages)),
        ("transcriptRevision".into(), Value::from(REVISION)),
    ];
    if let Some(order) = before {
        fields.push(("before".into(), json!(order).into()));
    }
    Value::Object(fields)
}

pub(crate) fn transcript(rows: Page<Item>) -> Option<Prepared> {
    slack_page(rows.map_items(|item| (item.id.to_string(), item))).map(Prepared::new)
}

pub fn slack_page(rows: Page<(String, Item)>) -> Option<Value> {
    let mut messages = Vec::new();
    let mut bytes = 256;
    let mut oldest = rows.next.as_ref().and_then(|cursor| cursor.parse().ok());
    let mut more = rows.next.is_some();
    for (id, item) in rows.items.into_iter().rev() {
        let order = item
            .order
            .filter(|order| (1..=MAX_ORDINAL).contains(order))?;
        if let Some(row) = message(item, &id) {
            bytes += write(&row).ok()?.len();
            if bytes > PAGE_BYTES {
                more = true;
                break;
            }
            messages.push(row);
        }
        oldest = Some(order);
    }
    messages.reverse();
    let value = page(messages, if more { Some(oldest?) } else { None });
    (write(&value).ok()?.len() <= PAGE_BYTES).then_some(value)
}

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
        "localId": worktree.id.as_uuid().to_string(), "workspaceLocalId": worktree.project_id.to_string(),
        "displayName": worktree.slug.as_str(),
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
const QUESTION_PLACEHOLDER: &str = "A question is waiting. Open Fleet to answer it.";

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
    last_turn: Option<LastTurn>,
    open_questions: u32,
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
            last_turn: session.last_turn.clone(),
            open_questions: session.open_questions,
        }
    }

    pub(crate) fn activity(&self) -> Activity {
        Activity::of(&self.state, self.pending_plan)
    }

    /// The facts the detail reader acts on.
    pub(crate) fn row(&self) -> reader::Row {
        reader::Row {
            worktree: self.worktree,
            running: running(&self.state),
            last: self.last_turn.as_ref().map(|last| last.turn),
            end: self
                .last_turn
                .as_ref()
                .map(|last| (outcome(&last.outcome), last.ended_at)),
            questions: self.open_questions,
        }
    }
}

/// The turn the state names as running.
pub(crate) const fn running(state: &SessionState) -> Option<TurnId> {
    match state {
        SessionState::Running { turn } | SessionState::AwaitingApproval { turn } => Some(*turn),
        _ => None,
    }
}

/// Canopy's `PortalChatSummaryEntity` for one visible top-level session: the
/// row's fields, and what the detail reader may show. `availableModels` is
/// always empty: the model catalog comes with a later change, and an empty
/// list makes Canopy show its disabled "managed in ..." model chip.
pub(crate) fn summary(id: SessionId, project: ProjectId, chat: &Chat, shown: &Shown<'_>) -> Value {
    let active = chat.state.is_busy();
    let mut row = json!({
        "scope": "worktree", "workspaceLocalId": project.to_string(), "worktreeLocalId": chat.worktree.as_uuid().to_string(),
        "localId": id.to_string(), "chatId": id.to_string(), "title": chat.title,
        "turnActive": active, "turnPhase": if active { "foreground" } else if chat.background { "background" } else { "idle" },
        "awaitingApproval": chat.activity().approval > 0,
        "availableModels": [], "lastMessageAt": iso(chat.last_active_at),
    });
    row["pendingQuestions"] = serde_json::Value::Array(
        shown
            .questions
            .iter()
            .map(|id| {
                json!({
                    "requestId": id,
                    "questions": [{"question": QUESTION_PLACEHOLDER, "options": []}],
                    "answered": false,
                })
            })
            .collect(),
    );
    if let Some(model) = &chat.model {
        row["model"] = json!(model);
    }
    if let (Some((_, item)), Some((outcome, at))) = (shown.last, shown.end) {
        row["lastTurnEnd"] =
            json!({"userMessageId": item.to_string(), "outcome": outcome, "endedAt": iso(at)});
    }
    // Oldest first: the last ended turn's group, then the running turn's.
    let group = |item: fleet_core::ItemId, complete| json!({"userMessageId": item.to_string(), "intermediateMessageIds": [], "finalMessageIds": [], "complete": complete});
    let groups: Vec<_> = [
        shown.last.map(|(_, item)| group(item, true)),
        shown.running.map(|item| group(item, false)),
    ]
    .into_iter()
    .flatten()
    .collect();
    if !groups.is_empty() {
        row["chatTurnGroups"] = json!(groups);
    }
    row.into()
}

const fn outcome(outcome: &TurnOutcome) -> &'static str {
    match outcome {
        TurnOutcome::Completed => "completed",
        TurnOutcome::Interrupted => "cancelled",
        TurnOutcome::Failed { .. } | TurnOutcome::LimitReached { .. } => "failed",
    }
}

pub(crate) fn iso(timestamp: Timestamp) -> String {
    // A timestamp out of range shows as the epoch, as before.
    jiff::Timestamp::from_millisecond(timestamp.as_millis())
        .unwrap_or_default()
        .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}
