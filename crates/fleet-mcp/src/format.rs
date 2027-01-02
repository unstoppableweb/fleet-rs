//! Compact result views and text truncation.
//!
//! Tool results are small JSON documents (one line, no pretty printing) built
//! from these view types rather than from the full domain types, so a result
//! carries what a model needs and nothing it has to wade through. Every free
//! text field is truncated with an explicit note.

use fleet_core::attachment::Size;
use fleet_core::background::BackgroundTask;
use fleet_core::event::{
    ApprovalOption, ApprovalRequest, ApprovalSubject, ContentBlock, Item, ItemBody, Role, ToolCall,
    TurnOutcome,
};
use fleet_core::model::{
    DiffStats, HarnessRef, Interruption, InterruptionCause, LastTurn, Project, ProjectSource,
    ProjectState, Session, SessionState, WorktreeCandidate, WorktreeCreation, WorktreeState,
    WorktreeStatus,
};
use fleet_core::pull_request::{ChecksState, MergeQueueEntry, PullRequest, PullRequestState};
use fleet_core::{Timestamp, WorktreeGroup};
use fleet_protocol::response::DiffProvenance;
use fleet_protocol::{
    AttachOutcome, AttachResult, DaemonStatus, GithubStatus, Page, WorktreeEntry,
    WorktreeGroupEntry,
};
use serde::Serialize;

use crate::error::ToolError;

/// Clips `text` to at most `max` characters, marking the cut with `…`.
/// For short identifiers in error messages; see [`truncate`] for content.
pub(crate) fn clip(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        None => text.to_owned(),
        Some((cut, _)) => format!("{}…", &text[..cut]),
    }
}

/// Truncates content text to `max` characters. A cut is announced in the
/// text itself (`… [truncated: N more chars]`) and reported in the flag.
pub(crate) fn truncate(text: &str, max: usize) -> (String, bool) {
    let Some((cut, _)) = text.char_indices().nth(max) else {
        return (text.to_owned(), false);
    };
    let omitted = text[cut..].chars().count();
    (
        format!("{}… [truncated: {omitted} more chars]", &text[..cut]),
        true,
    )
}

/// Serializes a view compactly.
pub(crate) fn to_text<T: Serialize>(value: &T) -> Result<String, ToolError> {
    serde_json::to_string(value)
        .map_err(|e| ToolError::failed(format!("could not encode the result: {e}")))
}

/// A page of views plus the cursor for the next one.
#[derive(Debug, Serialize)]
pub(crate) struct PageView<T> {
    pub items: Vec<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

impl<T> PageView<T> {
    pub(crate) fn map<S>(page: Page<S>, f: impl FnMut(S) -> T) -> Self {
        Self {
            items: page.items.into_iter().map(f).collect(),
            next_cursor: page.next,
        }
    }
}

/// A model a harness offers.
#[derive(Debug, Serialize)]
pub(crate) struct ModelView {
    pub id: String,
    pub name: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub default: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub efforts: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub speed_levels: Vec<fleet_core::SessionSpeed>,
}

/// A harness family (or one of its agents) with what it can choose between.
#[derive(Debug, Serialize)]
pub(crate) struct HarnessView {
    pub harness: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    /// Whether a session can be given a model / a reasoning effort.
    pub model_select: bool,
    pub reasoning_effort: bool,
    pub speed: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<ModelView>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub select_options: Vec<fleet_core::capabilities::SelectOptionInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub routed_catalogs: Option<fleet_protocol::response::RoutedCatalogs>,
}

fn model_views(models: Vec<fleet_core::capabilities::ModelInfo>) -> Vec<ModelView> {
    models
        .into_iter()
        .map(|m| ModelView {
            id: m.id.to_string(),
            name: m.name,
            default: m.is_default,
            efforts: m.efforts.into_iter().map(|e| e.to_string()).collect(),
            speed_levels: m.speed_levels,
        })
        .collect()
}

/// One entry per harness family and per configured agent.
pub(crate) fn harness_views(harnesses: Vec<fleet_protocol::HarnessInfo>) -> Vec<HarnessView> {
    let mut out = Vec::new();
    for h in harnesses {
        let family = harness_label(&HarnessRef::new(h.kind));
        out.push(HarnessView {
            harness: family.clone(),
            agent: None,
            unavailable_reason: None,
            model_select: h.capabilities.model_select,
            reasoning_effort: h.capabilities.reasoning_effort,
            speed: h.capabilities.speed,
            models: model_views(h.models),
            select_options: Vec::new(),
            routed_catalogs: None,
        });
        for agent in h.agents {
            out.push(HarnessView {
                harness: family.clone(),
                agent: Some(agent.id),
                unavailable_reason: agent.unavailable_reason,
                model_select: agent.capabilities.model_select,
                reasoning_effort: agent.capabilities.reasoning_effort,
                speed: agent.capabilities.speed,
                models: model_views(agent.models),
                select_options: agent.select_options,
                routed_catalogs: agent.routed_catalogs,
            });
        }
    }
    out
}

/// Daemon health and counters.
#[derive(Debug, Serialize)]
pub(crate) struct StatusView {
    pub version: String,
    pub pid: u32,
    pub uptime_s: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rss_mb: Option<u64>,
    pub projects: u64,
    pub worktrees: u64,
    pub sessions: u64,
    pub sessions_live: u64,
    pub sessions_running: u64,
    pub child_processes: u64,
    pub connections: u64,
    pub subscriptions: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub github: Option<GithubStatus>,
}

impl From<DaemonStatus> for StatusView {
    fn from(s: DaemonStatus) -> Self {
        Self {
            version: s.daemon.version.to_string(),
            pid: s.daemon.pid,
            uptime_s: s.uptime_ms / 1000,
            rss_mb: s.rss_bytes.map(|b| b / (1024 * 1024)),
            projects: s.counters.projects,
            worktrees: s.counters.worktrees,
            sessions: s.counters.sessions,
            sessions_live: s.counters.sessions_live,
            sessions_running: s.counters.sessions_running,
            child_processes: s.counters.child_processes,
            connections: s.counters.connections,
            subscriptions: s.counters.subscriptions,
            github: s.github,
        }
    }
}

/// A project.
#[derive(Debug, Serialize)]
pub(crate) struct ProjectView {
    pub id: String,
    pub slug: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub default_branch: String,
    /// `preparing` or `failed` while the mirror is not usable; absent when
    /// the project is ready.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<&'static str>,
    /// Why preparing failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl From<Project> for ProjectView {
    fn from(p: Project) -> Self {
        let (path, url) = match p.source {
            ProjectSource::Local { path } => (Some(path.display().to_string()), None),
            ProjectSource::Remote { url } => (None, Some(url)),
        };
        let (state, reason) = match p.state {
            ProjectState::Ready => (None, None),
            ProjectState::Preparing { .. } => (Some("preparing"), None),
            ProjectState::Failed { reason } => (Some("failed"), Some(truncate(&reason, 300).0)),
            ProjectState::Unknown => (Some("unknown"), None),
        };
        Self {
            state,
            reason,
            id: p.id.to_string(),
            slug: p.slug.to_string(),
            name: p.name.to_string(),
            path,
            url,
            default_branch: p.default_branch.to_string(),
        }
    }
}

/// Observed git status of a worktree.
#[derive(Debug, Serialize)]
pub(crate) struct GitView {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    pub dirty: bool,
    pub ahead: u32,
    pub behind: u32,
    pub staged: u32,
    pub unstaged: u32,
    pub untracked: u32,
    pub conflicted: u32,
    /// Fleet can't use the checkout directory (deleted, moved or not readable).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub missing: bool,
    /// A rebase is in progress on this branch (HEAD is detached, so `branch`
    /// is absent until it ends).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rebasing: Option<String>,
    /// Line and file counts grouped into committed and uncommitted changes.
    /// An empty `base` means no base ref was found; `untracked_capped` marks
    /// the uncommitted counts as a lower bound.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diff: Option<DiffStats>,
}

impl From<&WorktreeStatus> for GitView {
    fn from(s: &WorktreeStatus) -> Self {
        Self {
            rebasing: s.rebasing.as_ref().map(ToString::to_string),
            branch: s.branch.as_ref().map(ToString::to_string),
            head: s.head.as_ref().map(|h| clip(h, 10)),
            dirty: s.is_dirty(),
            ahead: s.ahead,
            behind: s.behind,
            staged: s.staged,
            unstaged: s.unstaged,
            untracked: s.untracked,
            conflicted: s.conflicted,
            missing: s.missing,
            diff: if s.missing { None } else { s.diff.clone() },
        }
    }
}

/// A worktree with its status summary.
#[derive(Debug, Serialize)]
pub(crate) struct WorktreeView {
    pub id: String,
    pub project: String,
    pub slug: String,
    /// What the user calls it, when they named it; absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Group membership, including its label when it can be resolved.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<WorktreeGroupRefView>,
    pub branch: String,
    pub base_ref: String,
    /// Tracked comparison override; absent when using the project default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_branch: Option<String>,
    /// How the row was first created or tracked, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_by: Option<WorktreeCreation>,
    pub path: String,
    pub state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// When the checkout was marked as finished and reusable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recyclable_since: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git: Option<GitView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diff_provenance: Option<Box<DiffProvenance>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pull_request: Option<PullRequestView>,
}

/// A worktree's group reference. A failed group listing leaves the label absent.
#[derive(Debug, Serialize)]
pub(crate) struct WorktreeGroupRefView {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// A group and, when listed, its current worktree count.
#[derive(Debug, Serialize)]
pub(crate) struct WorktreeGroupView {
    pub id: String,
    pub label: String,
    /// The color's wire name (for example `categorical_2`).
    pub color: String,
    pub retain: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktrees: Option<u32>,
}

impl WorktreeGroupView {
    pub(crate) fn new(group: &WorktreeGroup, worktrees: Option<u32>) -> Self {
        Self {
            id: group.id.to_string(),
            label: group.label.to_string(),
            color: group.color.name().to_owned(),
            retain: group.retain,
            worktrees,
        }
    }
}

impl From<WorktreeGroupEntry> for WorktreeGroupView {
    fn from(entry: WorktreeGroupEntry) -> Self {
        Self::new(&entry.group, Some(entry.worktrees))
    }
}

/// A bounded PR summary for an MCP worktree result.
#[derive(Debug, Serialize)]
pub(crate) struct PullRequestView {
    pub number: u32,
    pub url: String,
    pub title: String,
    pub state: PullRequestState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merge_queue: Option<MergeQueueEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checks: Option<ChecksState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body_preview: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    pub updated_at: Timestamp,
}

impl From<&PullRequest> for PullRequestView {
    fn from(pull_request: &PullRequest) -> Self {
        Self {
            number: pull_request.number,
            // The GitHub broker bounds the URL; preserving it keeps the MCP
            // value usable as a link.
            url: pull_request.url.clone(),
            title: truncate(&pull_request.title, 300).0,
            state: pull_request.state,
            merge_queue: pull_request.merge_queue,
            checks: pull_request.checks,
            body_preview: (!pull_request.body_preview.is_empty())
                .then(|| truncate(&pull_request.body_preview, 240).0),
            author: pull_request
                .author
                .as_deref()
                .map(|author| truncate(author, 100).0),
            updated_at: pull_request.updated_at,
        }
    }
}

/// Name of a worktree state (the wire tag).
pub(crate) const fn worktree_state(state: &WorktreeState) -> &'static str {
    match state {
        WorktreeState::Creating { .. } => "creating",
        WorktreeState::Ready => "ready",
        WorktreeState::Removing { .. } => "removing",
        WorktreeState::Archived => "archived",
        WorktreeState::Failed { .. } => "failed",
    }
}

impl From<WorktreeEntry> for WorktreeView {
    fn from(entry: WorktreeEntry) -> Self {
        let WorktreeEntry {
            worktree,
            status,
            pull_request,
            diff_provenance,
        } = entry;
        let reason = match &worktree.state {
            WorktreeState::Failed { reason } => Some(truncate(reason, 300).0),
            _ => None,
        };
        Self {
            id: worktree.id.to_string(),
            project: worktree.project_id.to_string(),
            slug: worktree.slug.to_string(),
            label: worktree.label.as_ref().map(ToString::to_string),
            group: worktree.group.map(|id| WorktreeGroupRefView {
                id: id.to_string(),
                label: None,
            }),
            branch: worktree.branch.to_string(),
            base_ref: worktree.base_ref.to_string(),
            base_branch: worktree.base_branch.as_ref().map(ToString::to_string),
            created_by: worktree.created_by,
            path: worktree.path.display().to_string(),
            state: worktree_state(&worktree.state),
            reason,
            recyclable_since: worktree.recyclable_since,
            git: status.as_ref().map(GitView::from),
            diff_provenance,
            pull_request: pull_request.as_deref().map(PullRequestView::from),
        }
    }
}

/// Most worktrees of a scan one result lists.
pub(crate) const SCAN_LISTED: usize = 200;

/// One existing worktree of the user's repository, as a scan found it.
#[derive(Debug, Serialize)]
pub(crate) struct ScanEntry {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    pub detached: bool,
    pub locked: bool,
    /// Git lists the registration but the checkout directory is gone.
    pub prunable: bool,
    /// Fleet could not verify the checkout path.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub unverified: bool,
    pub main_checkout: bool,
    /// The fleet worktree id when it is already tracked, else absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tracked: Option<String>,
}

impl From<WorktreeCandidate> for ScanEntry {
    fn from(c: WorktreeCandidate) -> Self {
        Self {
            path: c.path.display().to_string(),
            branch: c.branch.map(|b| b.to_string()),
            head: c.head.map(|h| clip(&h, 10)),
            detached: c.detached,
            locked: c.locked,
            prunable: c.prunable,
            unverified: c.unverified,
            main_checkout: c.is_main_checkout,
            tracked: c.tracked.map(|id| id.to_string()),
        }
    }
}

/// The result of a scan: counts for all of it, entries for the first part.
#[derive(Debug, Serialize)]
pub(crate) struct ScanView {
    /// Worktrees found.
    pub total: usize,
    /// How many of them could be attached now (not tracked, not missing).
    pub attachable: usize,
    pub worktrees: Vec<ScanEntry>,
    /// More were found than listed; `fleet_worktree_attach` with `all` takes
    /// them all.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

impl ScanView {
    /// Summarises a scan.
    pub(crate) fn new(found: Vec<WorktreeCandidate>) -> Self {
        let total = found.len();
        let attachable = found.iter().filter(|c| is_attachable(c)).count();
        Self {
            total,
            attachable,
            worktrees: found
                .into_iter()
                .take(SCAN_LISTED)
                .map(ScanEntry::from)
                .collect(),
            truncated: total > SCAN_LISTED,
        }
    }
}

/// Whether a scan result can be attached now: not tracked yet and the
/// checkout is there.
pub(crate) const fn is_attachable(c: &WorktreeCandidate) -> bool {
    c.tracked.is_none() && !c.prunable && !c.unverified
}

/// Most newly attached worktrees / failures one result lists.
const ATTACH_LISTED: usize = 50;

/// One path that could not be attached.
#[derive(Debug, Serialize)]
pub(crate) struct AttachError {
    pub path: String,
    pub error: String,
}

/// The result of attaching several worktrees: counts for all of it, details
/// for the first part.
#[derive(Debug, Default, Serialize)]
pub(crate) struct AttachView {
    pub attached: usize,
    pub already_attached: usize,
    pub failed: usize,
    /// The newly attached worktrees (ids to use in `fleet_session_create`).
    pub worktrees: Vec<WorktreeView>,
    /// Why paths were refused.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<AttachError>,
}

impl AttachView {
    /// Summarises per-path results.
    pub(crate) fn new(results: Vec<AttachResult>) -> Self {
        let mut view = Self::default();
        for AttachResult { path, outcome } in results {
            match outcome {
                AttachOutcome::Attached(entry) => {
                    view.attached += 1;
                    if view.worktrees.len() < ATTACH_LISTED {
                        view.worktrees.push(WorktreeView::from(entry));
                    }
                }
                AttachOutcome::AlreadyAttached(_) => view.already_attached += 1,
                AttachOutcome::Failed(error) => {
                    view.failed += 1;
                    if view.errors.len() < ATTACH_LISTED {
                        view.errors.push(AttachError {
                            path: path.display().to_string(),
                            error: truncate(&error.message, 300).0,
                        });
                    }
                }
            }
        }
        view
    }
}

/// A session.
#[derive(Debug, Serialize)]
pub(crate) struct SessionView {
    /// Durable usage, populated on a single-session read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Box<fleet_protocol::SessionUsage>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dispatch_blocked: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dispatch_unconfirmed: Option<fleet_core::TurnId>,
    pub id: String,
    pub title: String,
    pub labels: fleet_core::session_labels::SessionLabels,
    pub state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub harness: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub select: Option<Box<fleet_core::capabilities::SelectChoice>>,
    pub speed: fleet_core::SessionSpeed,
    pub permission_mode: String,
    /// Selected endpoint profile id, or null for the harness's native sign-in.
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    pub cwd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    pub last_active_ms: i64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub pending_approvals: Vec<ApprovalView>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub stale_legacy_owner: bool,
    /// Work the agent started that is still running (shell jobs, background
    /// subagents). A session whose `state` is `idle` and that lists some is
    /// waiting, not finished. Absent when there is none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub background: Vec<BackgroundView>,
    /// A plan the agent proposed waits for the user (`kind: plan` in
    /// `pending_approvals`): the session needs them though its `state` is
    /// `idle`, `parked` or `stopped`. Absent otherwise.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub plan_waiting: bool,
    /// How the last turn ended, when it did not complete (it failed, was
    /// interrupted or hit a limit): an `idle` session with this did not finish
    /// its work. Absent when the last turn completed or none has ended.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_turn: Option<LastTurnView>,
    /// The daemon shut this session down, recovered it after a crash, or
    /// recorded a usage limit. Absent when the session has no interruption record.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interrupted: Option<InterruptionView>,
    /// A harness handoff the next message applies (not a scheduled message, a
    /// report, or a message from a phone or Slack). Absent when none is pending.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_handoff: Option<PendingHandoffView>,
}

/// A pending harness handoff shown on an MCP session row.
#[derive(Debug, Serialize)]
pub(crate) struct PendingHandoffView {
    /// The harness the session moves to (`codex`, or the ACP agent).
    pub harness: String,
    /// Its model; absent for its default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// The handoff stops the session's background work.
    pub force: bool,
}

/// Interruption details shown on an MCP session row.
#[derive(Debug, Serialize)]
pub(crate) struct InterruptionView {
    /// When the interruption was recorded, in milliseconds since the Unix epoch.
    pub at: i64,
    pub cause: &'static str,
    pub mid_turn: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<LimitView>,
}

impl From<&Interruption> for InterruptionView {
    fn from(interruption: &Interruption) -> Self {
        Self {
            at: interruption.at.as_millis(),
            cause: match interruption.cause {
                InterruptionCause::Shutdown => "shutdown",
                InterruptionCause::Crash => "crash",
                InterruptionCause::UsageLimit => "usage_limit",
                InterruptionCause::Unknown => "unknown",
            },
            mid_turn: interruption.mid_turn,
            resume_error: interruption
                .resume_error
                .as_deref()
                .map(|error| truncate(error, 500).0),
            limit: interruption.limit.as_ref().map(LimitView::from),
        }
    }
}

/// Usage-limit details shown on an MCP interruption row.
#[derive(Debug, Serialize)]
pub(crate) struct LimitView {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resets_at: Option<i64>,
    pub kind: &'static str,
}

impl From<&fleet_core::model::UsageLimitStop> for LimitView {
    fn from(limit: &fleet_core::model::UsageLimitStop) -> Self {
        Self {
            resets_at: limit.resets_at,
            kind: match limit.kind {
                fleet_core::model::UsageLimitKind::Account => "account",
                fleet_core::model::UsageLimitKind::Rate => "rate",
                fleet_core::model::UsageLimitKind::Unknown => "unknown",
            },
        }
    }
}

/// How a turn that did not complete ended (`SessionView::last_turn`).
#[derive(Debug, Serialize)]
pub(crate) struct LastTurnView {
    /// `failed`, `interrupted` or `limit_reached`.
    pub outcome: &'static str,
    /// The failure message, or the limit that was reached; truncated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Whether trying again may help (failures only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    /// When it ended, in milliseconds since the Unix epoch.
    pub ended_ms: i64,
}

impl LastTurnView {
    /// The view of `last`, or `None` for a turn that completed.
    pub(crate) fn of(last: &LastTurn) -> Option<Self> {
        let (outcome, reason, retryable) = outcome_parts(&last.outcome)?;
        Some(Self {
            outcome,
            reason: reason.map(|r| truncate(&r, 500).0),
            retryable,
            ended_ms: last.ended_at.as_millis(),
        })
    }
}

/// The name, reason (whole: callers cut it to their own limit) and retry hint
/// of a turn outcome that is not `Completed`.
pub(crate) fn outcome_parts(
    outcome: &TurnOutcome,
) -> Option<(&'static str, Option<String>, Option<bool>)> {
    match outcome {
        TurnOutcome::Completed => None,
        TurnOutcome::Interrupted => Some(("interrupted", None, None)),
        TurnOutcome::LimitReached { limit } => {
            Some(("limit_reached", Some(limit.to_string()), None))
        }
        TurnOutcome::Failed { message, retryable } => {
            Some(("failed", Some(message.clone()), Some(*retryable)))
        }
    }
}

/// One live background task of a session.
#[derive(Debug, Serialize)]
pub(crate) struct BackgroundView {
    pub task: String,
    pub kind: &'static str,
    /// One scrubbed line: the command or the agent's description.
    pub description: String,
    /// Seconds since fleet first saw it running.
    pub running_secs: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// Fleet's token for the task: a forced handoff names the tasks it stops
    /// by it (`fleet_session_set` `stop_tasks`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

impl BackgroundView {
    /// The views of a session's tasks, with ages as of now.
    pub(crate) fn list(tasks: &[BackgroundTask]) -> Vec<Self> {
        let now = Timestamp::now();
        tasks.iter().map(|t| Self::new(t, now)).collect()
    }

    fn new(task: &BackgroundTask, now: Timestamp) -> Self {
        Self {
            task: task.id.to_string(),
            kind: task.kind.as_str(),
            description: task.description.clone(),
            running_secs: now.since(task.started_at).as_secs(),
            parent: task.parent.as_ref().map(ToString::to_string),
            token: task.token.map(|t| t.to_string()),
        }
    }
}

/// Name of a session state (the wire tag).
pub(crate) const fn session_state(state: &SessionState) -> &'static str {
    match state {
        SessionState::Starting => "starting",
        SessionState::Idle => "idle",
        SessionState::Running { .. } => "running",
        SessionState::AwaitingApproval { .. } => "awaiting_approval",
        SessionState::Parked => "parked",
        SessionState::Stopped => "stopped",
        SessionState::Failed { .. } => "failed",
    }
}

fn harness_label(h: &HarnessRef) -> String {
    let kind = serde_json::to_value(h.kind)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("{:?}", h.kind).to_lowercase());
    match &h.agent {
        Some(agent) => format!("{kind}:{agent}"),
        None => kind,
    }
}

impl From<Session> for SessionView {
    fn from(s: Session) -> Self {
        let plan_waiting = s.needs_plan_answer();
        let (turn, reason) = match &s.state {
            SessionState::Running { turn } | SessionState::AwaitingApproval { turn } => {
                (Some(turn.to_string()), None)
            }
            SessionState::Failed { reason } => (None, Some(truncate(reason, 300).0)),
            _ => (None, None),
        };
        Self {
            usage: None,
            dispatch_blocked: None,
            dispatch_unconfirmed: None,
            id: s.id.to_string(),
            title: clip(&s.title, 160),
            labels: s.labels,
            state: session_state(&s.state),
            turn,
            reason,
            harness: harness_label(&s.harness),
            model: s.model.map(|m| m.to_string()),
            reasoning_effort: s.reasoning_effort.map(|e| e.to_string()),
            select: match s.select.map(|choice| *choice) {
                Some(fleet_core::capabilities::HarnessSelection::Acp(choice)) => {
                    Some(Box::new(choice))
                }
                _ => None,
            },
            speed: s.speed,
            permission_mode: serde_json::to_value(s.permission_mode)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_default(),
            endpoint: s.endpoint.map(|id| id.to_string()),
            project: s.project_id.map(|p| p.to_string()),
            worktree: s.worktree_id.map(|w| w.to_string()),
            cwd: s.cwd.display().to_string(),
            parent: s.parent.map(|p| p.to_string()),
            last_active_ms: s.last_active_at.as_millis(),
            pending_approvals: Vec::new(),
            stale_legacy_owner: false,
            background: BackgroundView::list(&s.background),
            plan_waiting,
            last_turn: s.last_turn.as_ref().and_then(LastTurnView::of),
            interrupted: s.interrupted.as_deref().map(InterruptionView::from),
            pending_handoff: s
                .handoff
                .as_ref()
                .and_then(|h| h.pending.as_ref())
                .map(|p| PendingHandoffView {
                    harness: fleet_core::handoff::harness_name(&p.harness).to_owned(),
                    model: p.model.as_ref().map(ToString::to_string),
                    force: p.force,
                }),
        }
    }
}

/// An option of an approval request.
#[derive(Debug, Serialize)]
pub(crate) struct OptionView {
    pub id: String,
    pub label: String,
    pub effect: &'static str,
}

fn option_view(o: &ApprovalOption) -> OptionView {
    use fleet_core::event::DecisionEffect as E;
    OptionView {
        id: o.id.to_string(),
        label: clip(&o.label, 80),
        effect: match o.effect {
            E::AllowOnce => "allow_once",
            E::AllowAlways => "allow_always",
            E::DenyOnce => "deny_once",
            E::DenyAlways => "deny_always",
        },
    }
}

/// A pending approval request.
#[derive(Debug, Serialize)]
pub(crate) struct ApprovalView {
    pub request: String,
    pub turn: String,
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    /// What is being asked: the tool's title or the question text.
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    pub options: Vec<OptionView>,
    /// `blocking` (the turn waits) or `async` (asked while the agent works;
    /// the answer is sent as a message), for `kind: questions`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery: Option<&'static str>,
    /// The questions, for `kind: questions` (answer with
    /// `fleet_session_answer`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub questions: Option<Vec<fleet_core::question::Question>>,
    /// The transcript item the request is about (for `kind: plan`, the plan
    /// itself, whole in `fleet_session_transcript`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item: Option<String>,
}

impl ApprovalView {
    pub(crate) fn new(r: &ApprovalRequest, preview_chars: usize) -> Self {
        let (kind, tool, summary, input) = match &r.subject {
            ApprovalSubject::Tool {
                name, title, input, ..
            } => {
                let raw = input.to_string();
                let input = (raw != "null" && raw != "{}").then(|| truncate(&raw, preview_chars).0);
                (
                    "tool",
                    Some(name.to_string()),
                    truncate(title, preview_chars).0,
                    input,
                )
            }
            ApprovalSubject::Question { prompt } => {
                ("question", None, truncate(prompt, preview_chars).0, None)
            }
            ApprovalSubject::Questions { questions, .. } => {
                let prompts: Vec<&str> = questions.iter().map(|q| q.prompt.as_str()).collect();
                (
                    "questions",
                    None,
                    truncate(&prompts.join(" / "), preview_chars).0,
                    None,
                )
            }
            // A proposed plan: its title, and the plan cut like any input.
            ApprovalSubject::Plan { plan } => (
                "plan",
                None,
                truncate(
                    fleet_core::plan::title(plan).unwrap_or("Proposed plan"),
                    preview_chars,
                )
                .0,
                Some(truncate(plan, preview_chars).0),
            ),
        };
        let (delivery, questions) = match r.subject.questions() {
            Some((delivery, questions)) => (
                Some(if delivery.is_blocking() {
                    "blocking"
                } else {
                    "async"
                }),
                Some(questions.to_vec()),
            ),
            None => (None, None),
        };
        Self {
            request: r.id.to_string(),
            turn: r.turn.to_string(),
            kind,
            tool,
            summary,
            input,
            options: r.options.iter().map(option_view).collect(),
            delivery,
            questions,
            item: r.item.map(|i| i.to_string()),
        }
    }
}

/// One transcript item.
#[derive(Debug, Serialize)]
pub(crate) struct ItemView {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<String>,
    #[serde(rename = "type")]
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_blob: Option<String>,
    /// A notice's code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

/// Plain text of a message: text blocks verbatim, other blocks as markers.
pub(crate) fn message_text(content: &[ContentBlock]) -> String {
    let mut out = String::new();
    for block in content {
        if !out.is_empty() {
            out.push('\n');
        }
        match block {
            ContentBlock::Text { text } => out.push_str(text),
            ContentBlock::Image { mime, .. } => {
                out.push_str("[image ");
                out.push_str(mime);
                out.push(']');
            }
            ContentBlock::Resource {
                uri,
                attachment: Some(meta),
            } => {
                use std::fmt::Write as _;
                let path = fleet_core::file_uri::strip_literal_uri(uri);
                let path = path.as_deref().unwrap_or(uri);
                let _ = write!(
                    out,
                    "[attachment {} ({}, {}) {path}]",
                    meta.name,
                    meta.kind.label(),
                    Size(meta.size)
                );
            }
            ContentBlock::Resource {
                uri,
                attachment: None,
            } => {
                out.push_str("[resource ");
                out.push_str(uri);
                out.push(']');
            }
        }
    }
    out
}

const fn role_name(role: Role) -> &'static str {
    match role {
        Role::User => "user",
        Role::Assistant => "assistant",
        Role::System => "system",
    }
}

fn tool_status(call: &ToolCall) -> &'static str {
    use fleet_core::event::ToolStatus as S;
    match call.status {
        S::Pending => "pending",
        S::AwaitingApproval => "awaiting_approval",
        S::Running => "running",
        S::Completed => "completed",
        S::Failed => "failed",
        S::Denied => "denied",
    }
}

impl ItemView {
    /// A view of `item` with free text cut to `max_chars`.
    pub(crate) fn new(item: &Item, max_chars: usize) -> Self {
        let mut view = Self {
            id: item.id.to_string(),
            turn: item.turn.map(|t| t.to_string()),
            kind: "message",
            role: None,
            text: None,
            tool: None,
            status: None,
            output: None,
            output_blob: None,
            code: None,
            truncated: false,
        };
        match &item.body {
            ItemBody::Message { role, content } => {
                let (text, cut) = truncate(&message_text(content), max_chars);
                view.role = Some(role_name(*role));
                view.text = Some(text);
                view.truncated = cut;
            }
            ItemBody::FocusedResponse { text } => {
                let (text, cut) = truncate(text, max_chars);
                view.kind = "focused_response";
                view.role = Some(role_name(Role::Assistant));
                view.text = Some(text);
                view.truncated = cut;
            }
            ItemBody::Reasoning { text } => {
                let (text, cut) = truncate(text, max_chars);
                view.kind = "reasoning";
                view.text = Some(text);
                view.truncated = cut;
            }
            ItemBody::ToolCall(call) => {
                let (title, cut_title) = truncate(&call.title, max_chars.min(300));
                view.kind = "tool";
                view.tool = Some(call.name.to_string());
                view.status = Some(tool_status(call));
                view.text = Some(title);
                if let Some(output) = &call.output {
                    let (output, cut) = truncate(output, max_chars);
                    view.output = Some(output);
                    view.truncated = cut;
                }
                view.truncated |= cut_title;
                view.output_blob = call.output_blob.as_ref().map(ToString::to_string);
            }
            ItemBody::Plan {
                entries,
                markdown,
                explanation,
            } => {
                // A proposed plan reads as written; a todo list as entries.
                let joined = markdown.clone().unwrap_or_else(|| {
                    explanation
                        .iter()
                        .cloned()
                        .chain(
                            entries
                                .iter()
                                .map(|e| format!("[{:?}] {}", e.status, e.text)),
                        )
                        .collect::<Vec<_>>()
                        .join("\n")
                });
                let (text, cut) = truncate(&joined, max_chars);
                view.kind = "plan";
                view.text = Some(text);
                view.truncated = cut;
            }
            // `status` is the outcome and `text` its reason, so a failed turn
            // reads as the row it is in the transcript.
            ItemBody::TurnEnd(outcome) => {
                view.kind = "turn_end";
                match outcome_parts(outcome) {
                    Some((name, reason, _)) => {
                        view.status = Some(name);
                        let (text, cut) = reason.map_or((None, false), |r| {
                            let (text, cut) = truncate(&r, max_chars);
                            (Some(text), cut)
                        });
                        view.text = text;
                        view.truncated = cut;
                    }
                    None => view.status = Some("completed"),
                }
            }
            ItemBody::AccountTransition(c) => {
                view.kind = "account_transition";
                view.text = Some(format!(
                    "Switched to {} · {}",
                    c.to.get(..8).unwrap_or(&c.to),
                    c.at.as_millis()
                ));
            }
            ItemBody::HarnessTransition(t) => {
                view.kind = "harness_transition";
                let (text, cut) = truncate(
                    &format!("{} · {}", t.describe(), t.at.as_millis()),
                    max_chars,
                );
                view.text = Some(text);
                view.truncated = cut;
            }
            ItemBody::SessionCreated { at } => {
                view.kind = "session_created";
                view.text = Some(format!("Session created · {}", at.as_millis()));
            }
            ItemBody::SessionLabels { at, .. } => {
                view.kind = "session_labels";
                view.text = Some(format!("Session labels changed · {}", at.as_millis()));
            }
            ItemBody::SessionState { at, state, .. } => {
                view.kind = "session_state";
                view.status = Some(session_state(state));
                view.text = Some(format!(
                    "Session is now {} · {}",
                    state.label(),
                    at.as_millis()
                ));
            }
            ItemBody::Notice(notice) => {
                let (text, cut) = truncate(&notice.message, max_chars);
                view.kind = "notice";
                view.status = Some(notice.severity.as_str());
                view.code = Some(notice.code.to_string());
                view.text = Some(text);
                view.truncated = cut;
            }
        }
        view
    }
}

#[cfg(test)]
mod tests {
    use fleet_core::Capabilities;
    use fleet_core::event::{ToolKind, ToolStatus};
    use fleet_core::model::Worktree;
    use fleet_core::pull_request::{MergeQueuePhase, PullRequestState};
    use fleet_core::{ItemId, RequestId, TurnId};
    use fleet_protocol::{DaemonCounters, DaemonInfo, Epoch, GithubAuth, RateLimit};

    use super::*;

    #[test]
    fn harness_view_keeps_native_and_routed_selects() {
        let select = serde_json::json!({"id": "extra", "name": "Extra", "values": [{"id": "only", "name": "Only"}]});
        let harnesses = serde_json::from_value(serde_json::json!([{
            "kind": "acp", "capabilities": Capabilities::default(), "agents": [{
                "id": "example", "display_name": "Example", "capabilities": Capabilities::default(),
                "select_options": [select],
                "routed_catalogs": {"routes": [{"endpoint": fleet_core::EndpointId::new(), "reasoning_effort": false, "select_options": [select]}]}
            }]
        }])).unwrap();
        let views = serde_json::to_value(harness_views(harnesses)).unwrap();
        assert!(views[0].get("select_options").is_none());
        assert_eq!(views[1]["select_options"][0], select);
        assert_eq!(
            views[1]["routed_catalogs"]["routes"][0]["select_options"][0],
            select
        );
    }

    fn pull_request() -> PullRequest {
        PullRequest {
            number: 42,
            url: "https://github.com/acme/widgets/pull/42".to_owned(),
            title: "Add the widget".to_owned(),
            state: PullRequestState::Open,
            merge_queue: Some(MergeQueueEntry {
                position: Some(2),
                phase: MergeQueuePhase::AwaitingChecks,
                eta_secs: Some(300),
                enqueued_at: Some(Timestamp(1_700_000_000_000)),
            }),
            checks: Some(ChecksState::Pending),
            body_preview: "Adds the widget.".to_owned(),
            author: Some("octocat".into()),
            updated_at: Timestamp(1_700_000_000_100),
            base_ref: "main".into(),
        }
    }

    fn worktree_entry(pull_request: Option<PullRequest>) -> WorktreeEntry {
        WorktreeEntry {
            worktree: Worktree {
                pinned: false,
                base_branch: None,
                id: fleet_core::WorktreeId::new(),
                project_id: fleet_core::ProjectId::new(),
                slug: fleet_core::Slug::parse("sample-worktree").unwrap(),
                branch: "feature/widget".into(),
                base_ref: "main".into(),
                path: "/tmp/sample-worktree".into(),
                state: WorktreeState::Ready,
                created_at: Timestamp(1_700_000_000_000),
                origin: fleet_core::model::WorktreeOrigin::Owned,
                label: None,
                rank: None,
                created_by: None,
                recyclable_since: None,
                group: None,
            },
            status: None,
            pull_request: pull_request.map(Box::new),
            diff_provenance: None,
        }
    }

    fn daemon_status(github: Option<GithubStatus>) -> DaemonStatus {
        DaemonStatus {
            daemon: DaemonInfo {
                pid: 17,
                version: "0.1.0".into(),
                started_at: Timestamp(1_700_000_000_000),
                build: None,
            },
            epoch: Epoch(1),
            uptime_ms: 1_000,
            rss_bytes: None,
            counters: DaemonCounters::default(),
            mcp_http: None,
            github,
            caller: None,
            shared_sessions: None,
            earlier_children: Vec::new(),
            earlier_children_total: 0,
            outside_callers_limited: false,
            earlier_registry_problem: None,
            codex_threads_problem: None,
            agent_build_error: None,
            store_copy: None,
            in_job: false,
        }
    }

    fn github_status(auth: GithubAuth) -> GithubStatus {
        GithubStatus {
            auth,
            tracked: 12,
            core: Some(RateLimit {
                limit: 5_000,
                remaining: 4_876,
                reset_at: Timestamp(1_700_000_000_000),
            }),
            graphql: Some(RateLimit {
                limit: 5_000,
                remaining: 4_321,
                reset_at: Timestamp(1_700_000_000_000),
            }),
            paused_until: None,
        }
    }

    #[test]
    fn worktree_view_serializes_bounded_pull_request_details() {
        let mut pull_request = pull_request();
        pull_request.title = "t".repeat(400);
        pull_request.body_preview = "b".repeat(300);
        pull_request.author = Some("a".repeat(150).into());

        let json =
            serde_json::to_value(WorktreeView::from(worktree_entry(Some(pull_request)))).unwrap();
        let pr = &json["pull_request"];
        assert_eq!(pr["number"], 42);
        assert_eq!(pr["state"], "open");
        assert_eq!(pr["merge_queue"]["position"], 2);
        assert_eq!(pr["merge_queue"]["phase"], "awaiting_checks");
        assert_eq!(pr["checks"], "pending");
        assert_eq!(pr["url"], "https://github.com/acme/widgets/pull/42");
        assert_eq!(pr["updated_at"], 1_700_000_000_100_i64);
        assert!(
            pr["title"]
                .as_str()
                .unwrap()
                .contains("truncated: 100 more chars")
        );
        assert!(
            pr["body_preview"]
                .as_str()
                .unwrap()
                .contains("truncated: 60 more chars")
        );
        assert!(
            pr["author"]
                .as_str()
                .unwrap()
                .contains("truncated: 50 more chars")
        );
    }

    #[test]
    fn worktree_view_omits_a_missing_pull_request() {
        let json = serde_json::to_value(WorktreeView::from(worktree_entry(None))).unwrap();
        assert!(json.get("pull_request").is_none(), "{json}");
    }

    #[test]
    fn status_view_preserves_github_auth_and_quota_and_omits_unknown_status() {
        for (auth, expected) in [
            (GithubAuth::Ready, "ready"),
            (GithubAuth::NoToken, "no_token"),
            (GithubAuth::Rejected, "rejected"),
        ] {
            let json =
                serde_json::to_value(StatusView::from(daemon_status(Some(github_status(auth)))))
                    .unwrap();
            assert_eq!(json["github"]["auth"], expected);
            assert_eq!(json["github"]["tracked"], 12);
            assert_eq!(json["github"]["core"]["remaining"], 4_876);
            assert_eq!(json["github"]["graphql"]["limit"], 5_000);
        }

        let json = serde_json::to_value(StatusView::from(daemon_status(None))).unwrap();
        assert!(json.get("github").is_none(), "{json}");
    }

    #[test]
    fn git_view_names_a_rebase_in_progress_only_when_there_is_one() {
        let on = WorktreeStatus {
            branch: Some("fix/x".into()),
            ..WorktreeStatus::default()
        };
        let json = serde_json::to_value(GitView::from(&on)).unwrap();
        assert_eq!(json["branch"], "fix/x");
        assert!(json.get("rebasing").is_none(), "{json}");
        assert!(json.get("diff").is_none(), "{json}");
        let rebasing = WorktreeStatus {
            rebasing: Some("fix/x".into()),
            ..WorktreeStatus::default()
        };
        let json = serde_json::to_value(GitView::from(&rebasing)).unwrap();
        assert_eq!(json["rebasing"], "fix/x");
        assert!(json.get("branch").is_none(), "{json}");
    }

    #[test]
    fn git_view_preserves_split_diff_counts_base_and_lower_bound_marker() {
        let status = WorktreeStatus {
            diff: Some(DiffStats {
                base: "origin/main".into(),
                committed: fleet_core::model::LineDelta {
                    added: 12,
                    removed: 4,
                    files: 1,
                },
                uncommitted: fleet_core::model::LineDelta {
                    added: 8,
                    removed: 3,
                    files: 2,
                },
                untracked_capped: true,
            }),
            ..WorktreeStatus::default()
        };
        let json = serde_json::to_value(GitView::from(&status)).unwrap();
        assert_eq!(json["diff"]["base"], "origin/main");
        assert_eq!(json["diff"]["committed"]["files"], 1);
        assert_eq!(json["diff"]["committed"]["added"], 12);
        assert_eq!(json["diff"]["uncommitted"]["files"], 2);
        assert_eq!(json["diff"]["uncommitted"]["removed"], 3);
        assert!(json["diff"]["untracked_capped"].as_bool().unwrap());
    }

    #[test]
    fn git_view_keeps_an_empty_base_meaning_no_base_was_found() {
        let status = WorktreeStatus {
            diff: Some(DiffStats::default()),
            ..WorktreeStatus::default()
        };
        let json = serde_json::to_value(GitView::from(&status)).unwrap();
        assert_eq!(json["diff"]["base"], "");
        assert_eq!(json["diff"]["committed"]["files"], 0);
        assert!(json.get("diff").is_some(), "{json}");
    }

    #[test]
    fn git_view_omits_stale_diff_for_a_missing_checkout() {
        let status = WorktreeStatus {
            missing: true,
            diff: Some(DiffStats {
                committed: fleet_core::model::LineDelta {
                    added: 80,
                    removed: 3,
                    files: 2,
                },
                ..DiffStats::default()
            }),
            ..WorktreeStatus::default()
        };
        let json = serde_json::to_value(GitView::from(&status)).unwrap();
        assert_eq!(json["missing"], true);
        assert!(json.get("diff").is_none(), "{json}");
    }

    #[test]
    fn truncate_leaves_short_text_alone() {
        assert_eq!(truncate("hello", 5), ("hello".to_owned(), false));
        assert_eq!(truncate("", 0), (String::new(), false));
    }

    #[test]
    fn truncate_cuts_on_char_boundaries_and_says_so() {
        let (text, cut) = truncate("héllo wörld", 5);
        assert!(cut);
        assert!(text.starts_with("héllo"), "{text}");
        assert!(text.contains("[truncated: 6 more chars]"), "{text}");
        // Multi-byte at the cut point must not panic or split.
        let (text, cut) = truncate("日本語のテキスト", 3);
        assert!(cut);
        assert!(text.starts_with("日本語…"), "{text}");
    }

    #[test]
    fn clip_marks_the_cut() {
        assert_eq!(clip("abcdef", 3), "abc…");
        assert_eq!(clip("abc", 3), "abc");
    }

    fn message(role: Role, text: &str) -> Item {
        Item {
            id: ItemId::new(),
            turn: Some(TurnId::new()),
            body: ItemBody::Message {
                role,
                content: vec![ContentBlock::Text { text: text.into() }],
            },
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        }
    }

    #[test]
    fn message_items_are_truncated_and_flagged() {
        let view = ItemView::new(&message(Role::Assistant, &"x".repeat(50)), 10);
        assert_eq!(view.role, Some("assistant"));
        assert!(view.truncated);
        assert!(view.text.unwrap().contains("[truncated: 40 more chars]"));
        let json = serde_json::to_value(ItemView::new(&message(Role::User, "hi"), 10)).unwrap();
        assert_eq!(json["type"], "message");
        assert_eq!(json["text"], "hi");
        assert!(json.get("truncated").is_none());
    }

    #[test]
    fn tool_items_carry_status_and_bounded_output() {
        let item = Item {
            id: ItemId::new(),
            turn: None,
            body: ItemBody::ToolCall(ToolCall {
                name: "Bash".into(),
                kind: ToolKind::Execute,
                title: "ls -la".into(),
                input: serde_json::json!({"command": "ls -la"}),
                status: ToolStatus::Completed,
                output: Some("o".repeat(100)),
                output_blob: Some("sha256:abc".into()),
            }),
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        let view = ItemView::new(&item, 20);
        assert_eq!(view.kind, "tool");
        assert_eq!(view.status, Some("completed"));
        assert_eq!(view.output_blob.as_deref(), Some("sha256:abc"));
        assert!(view.truncated);
    }

    #[test]
    fn a_proposed_plan_shows_its_title_its_start_and_its_item() {
        let item = ItemId::new();
        let plan = format!("# Clamp retry backoff\n\n{}", "step ".repeat(200));
        let req = ApprovalRequest {
            id: RequestId::new(),
            turn: TurnId::new(),
            item: Some(item),
            subject: ApprovalSubject::Plan { plan: plan.clone() },
            options: fleet_core::plan::options(),
        };
        let json = serde_json::to_value(ApprovalView::new(&req, 100)).unwrap();
        assert_eq!(json["kind"], "plan");
        assert_eq!(json["summary"], "Clamp retry backoff");
        assert!(
            json["input"]
                .as_str()
                .unwrap()
                .starts_with("# Clamp retry backoff")
        );
        assert_eq!(json["item"], item.to_string());
        assert_eq!(json["options"][0]["id"], "implement");
        assert_eq!(json["options"][1]["effect"], "deny_once");
        // The transcript item reads as written.
        let body = Item {
            id: item,
            turn: None,
            body: ItemBody::Plan {
                entries: Vec::new(),
                markdown: Some(plan.clone()),
                explanation: None,
            },
            native_id: None,
            parent: None,
            order: None,
            created_at: None,
            source: None,
            hosted_message_id: None,
        };
        let view = ItemView::new(&body, 50_000);
        assert_eq!(view.kind, "plan");
        assert_eq!(view.text.as_deref(), Some(plan.as_str()));
    }

    #[test]
    fn approval_view_lists_options_with_effects() {
        use fleet_core::event::{ApprovalOption, DecisionEffect};
        let req = ApprovalRequest {
            id: RequestId::new(),
            turn: TurnId::new(),
            item: None,
            subject: ApprovalSubject::Tool {
                name: "Bash".into(),
                tool_kind: ToolKind::Execute,
                title: "rm -rf /tmp/x".into(),
                input: serde_json::json!({"command": "rm -rf /tmp/x"}),
            },
            options: vec![ApprovalOption {
                id: "allow".into(),
                label: "Allow".into(),
                effect: DecisionEffect::AllowOnce,
            }],
        };
        let json = serde_json::to_value(ApprovalView::new(&req, 100)).unwrap();
        assert_eq!(json["kind"], "tool");
        assert_eq!(json["tool"], "Bash");
        assert_eq!(json["options"][0]["effect"], "allow_once");
        assert!(json["request"].as_str().unwrap().starts_with("req_"));
    }

    #[test]
    fn message_text_marks_non_text_blocks() {
        let text = message_text(&[
            ContentBlock::Text { text: "see".into() },
            ContentBlock::Image {
                mime: "image/png".into(),
                blob: "sha256:1".into(),
            },
            ContentBlock::resource("file:///a"),
            ContentBlock::attached(
                "/fleet/attachments/s/shot.png",
                fleet_core::attachment::Attachment {
                    name: "Shot 1.png".into(),
                    kind: fleet_core::attachment::AttachmentKind::Image,
                    mime: "image/png".into(),
                    size: 2048,
                },
            ),
        ]);
        assert_eq!(
            text,
            "see\n[image image/png]\n[resource file:///a]\n\
             [attachment Shot 1.png (image, 2.0 KB) /fleet/attachments/s/shot.png]"
        );
    }

    #[test]
    fn scan_view_unverified_not_attachable() {
        let j = r#"[{"path":"/u","unverified":true},{"path":"/o"}]"#;
        let v = serde_json::to_value(ScanView::new(serde_json::from_str(j).unwrap())).unwrap();
        assert!(v["total"] == 2 && v["attachable"] == 1 && v["worktrees"][0]["unverified"] == true);
        assert!(v["worktrees"][1].get("unverified").is_none());
    }
}
