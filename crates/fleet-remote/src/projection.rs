//! Cached Canopy rows. These are shell entities and chat summaries, never
//! chat transcripts.

use fleet_core::{
    ProjectId, SessionId, Timestamp, TurnId, WorktreeId,
    event::{ApprovalRequest, ApprovalSubject, TurnOutcome},
    model::{LastTurn, Project, ProjectState, Session, SessionState, Worktree, WorktreeState},
    pull_request::{ChecksState, PullRequest},
    question::{Question, QuestionInput},
};
use fleet_protocol::WorktreeEntry;
use fleet_relay::codec::Value;
use serde_json::json;

use crate::reader::{self, Shown};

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
    last_turn: Option<LastTurn>,
    kept: Option<LastTurn>,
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
            kept: None,
            open_questions: session.open_questions,
        }
    }

    pub(crate) fn keep_last_from(&mut self, old: Self) {
        if self.last_turn.is_none() && self.kept.is_none() && running(&self.state).is_some() {
            self.kept = old.last_turn.or(old.kept);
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
        "scope": "worktree", "workspaceLocalId": project.to_string(), "worktreeLocalId": chat.worktree.to_string(),
        "localId": id.to_string(), "chatId": id.to_string(), "title": chat.title,
        "turnActive": active, "turnPhase": if active { "foreground" } else if chat.background { "background" } else { "idle" },
        "awaitingApproval": chat.activity().approval > 0, "pendingQuestions": shown.questions,
        "availableModels": [], "lastMessageAt": iso(chat.last_active_at),
    });
    if let Some(model) = &chat.model {
        row["model"] = json!(model);
    }
    if let Some((turn, item)) = shown.last
        && let Some(last) = chat
            .last_turn
            .as_ref()
            .or(chat.kept.as_ref())
            .filter(|last| last.turn == turn)
    {
        row["lastTurnEnd"] = json!({"userMessageId": item.to_string(), "outcome": outcome(&last.outcome), "endedAt": iso(last.ended_at)});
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

const QUESTIONS: usize = 8;
const OPTIONS: usize = 8;
const PROMPT_CHARS: usize = 2_000;
const LABEL_CHARS: usize = 100;

/// Counts question approvals and projects the questions that fit the session limit.
pub(crate) fn question_states(approvals: &[ApprovalRequest]) -> (usize, Vec<serde_json::Value>) {
    let mut left = QUESTIONS;
    let mut count = 0;
    let mut states = Vec::new();
    for request in approvals {
        let questions: Vec<_> = match &request.subject {
            ApprovalSubject::Questions { questions, .. } => {
                questions.iter().take(left).map(question).collect()
            }
            ApprovalSubject::Question { prompt } if left > 0 => {
                let options: Vec<_> = request
                    .options
                    .iter()
                    .take(OPTIONS)
                    .map(|option| clip(&option.label, LABEL_CHARS))
                    .collect();
                vec![json!({"question": clip(prompt, PROMPT_CHARS), "options": options})]
            }
            ApprovalSubject::Question { .. } => Vec::new(),
            ApprovalSubject::Tool { .. } | ApprovalSubject::Plan { .. } => continue,
        };
        count += 1;
        left -= questions.len();
        if !questions.is_empty() {
            states.push(json!({"requestId": request.id.to_string(), "questions": questions, "answered": false}));
        }
    }
    (count, states)
}

fn clip(text: &str, chars: usize) -> &str {
    text.char_indices()
        .nth(chars)
        .map_or(text, |(end, _)| &text[..end])
}

fn question(question: &Question) -> serde_json::Value {
    let options: Vec<&str> = question
        .options()
        .iter()
        .take(OPTIONS)
        .map(|option| clip(&option.label, LABEL_CHARS))
        .collect();
    let mut row = json!({"id": question.id.as_str(), "question": clip(&question.prompt, PROMPT_CHARS), "options": options});
    if !question.header.is_empty() {
        row["header"] = json!(clip(&question.header, LABEL_CHARS));
    }
    let control = match &question.input {
        QuestionInput::Choice {
            multi_select,
            other,
            ..
        } => {
            if *multi_select {
                row["multiSelect"] = json!(true);
            }
            if *other {
                row["allowOther"] = json!(true);
            }
            None
        }
        QuestionInput::Text { multiline: true } => Some("textarea"),
        QuestionInput::Text { multiline: false } | QuestionInput::Unknown => Some("text"),
        QuestionInput::Number => Some("number"),
        QuestionInput::Date => Some("date"),
    };
    if let Some(control) = control {
        row["control"] = json!(control);
    }
    if question.required {
        row["required"] = json!(true);
    }
    if question.secret {
        row["secret"] = json!(true);
    }
    if let Some(placeholder) = &question.placeholder {
        row["placeholder"] = json!(placeholder);
    }
    row
}

pub(crate) fn iso(timestamp: Timestamp) -> String {
    // A timestamp out of range shows as the epoch, as before.
    jiff::Timestamp::from_millisecond(timestamp.as_millis())
        .unwrap_or_default()
        .strftime("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}
