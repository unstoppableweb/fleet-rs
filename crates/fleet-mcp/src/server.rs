//! The MCP server: tool definitions over `fleet-client`.
//!
//! Each tool is a thin translation: parse and bound the arguments
//! ([`crate::args`]), make one or two daemon calls, and render a compact view
//! ([`crate::format`]). Nothing here touches the store or the filesystem.
//!
//! Queries are read-only tools, mutations are scoped tools that accept an
//! `idempotency_key`, and long work returns promptly with a way to keep
//! waiting (`fleet_session_wait`) instead of blocking a host indefinitely.

use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use fleet_client::{Client, SubscriptionItem, TurnSubmission, UpdateWorktreeGroup};
use fleet_core::event::{ApprovalRequest, Decision, TurnInput};
use fleet_core::group::{TopBlock, label_key};
use fleet_core::model::{HarnessRef, PermissionMode, SessionState, WorktreeState};
use fleet_core::order::Place;
use fleet_core::question::{self, Answer, Question, Reply, Unanswered};
use fleet_core::{Change, GroupColor, ProjectId, SessionId, Slug, WorktreeGroupId, WorktreeId};
use fleet_protocol::{
    CreateSession, EventBody, RequestBody, RequestMeta, ResponseBody, SessionFilter,
    SubscriptionFilter, Topics, WorktreeEntry, WorktreeGroupEntry,
};
use futures::stream::{self, StreamExt};
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{
    CallToolResult, ContentBlock, Implementation, ListResourceTemplatesResult, ListResourcesResult,
    PaginatedRequestParams, ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult,
    ResourceContents, ServerCapabilities, ServerConfig,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler, tool, tool_handler, tool_router};
use serde::Serialize;
use tokio::time::{Instant, timeout_at};

use crate::args::{
    absolute_path, attachment_paths, meta, non_empty, opt_text, page, parse_id, parse_opt_id,
    project_source, wait_budget,
};
use crate::backend::{Backend, WaitLease};
use crate::error::ToolError;
use crate::format::{
    AttachView, ItemView, PageView, ProjectView, ScanView, SessionView, StatusView,
    WorktreeGroupView, WorktreeView, is_attachable, outcome_parts, to_text, truncate,
};
use crate::import::{ImportApplyArgs, ImportScanArgs};
use crate::options::McpOptions;
use crate::params::{
    AnswerArg, ProjectAddArgs, ProjectsArgs, ScheduleSendArgs, ScheduledCancelArgs,
    ScheduledIdArgs, ScheduledSendsArgs, ScheduledUpdateArgs, SessionAnswerArgs,
    SessionApproveArgs, SessionArgs, SessionCompactArgs, SessionCreateArgs, SessionEndpointArgs,
    SessionForkArgs, SessionParkArgs, SessionScopedArgs, SessionSendArgs, SessionSetArgs,
    SessionSteerArgs, SessionTranscriptArgs, SessionUsageArgs, SessionWaitArgs, SessionsArgs,
    SessionsResumeInterruptedArgs, WorktreeAttachArgs, WorktreeCreateArgs, WorktreeGetBaseArgs,
    WorktreeGroupArgs, WorktreeGroupMoveArgs, WorktreeGroupRemoveArgs, WorktreeGroupUpdateArgs,
    WorktreeGroupsArgs, WorktreeHintsArgs, WorktreeLabelArgs, WorktreeRecycleArgs,
    WorktreeRemoveArgs, WorktreeReuseArgs, WorktreeScanArgs, WorktreeSetBaseArgs, WorktreesArgs,
};
use crate::resource::{self, ResourceUri};
use crate::wait::{
    TurnWatch, await_turn, last_reply, pending_approvals, retry_busy, session_filter,
};

/// Transcript page size when the caller gives none, and its ceiling.
const TRANSCRIPT_DEFAULT: u32 = 20;
const TRANSCRIPT_MAX: u32 = 100;
/// Most paths one `fleet_worktree_attach` call lists.
const ATTACH_PATHS_MAX: usize = 512;

/// The fleet MCP server. Cheap to clone; clones share one daemon connection.
///
/// Serve it on any rmcp transport, or use [`crate::serve_stdio`] /
/// [`crate::http_router`].
#[derive(Debug, Clone)]
pub struct FleetMcp {
    backend: Arc<Backend>,
    tool_router: ToolRouter<Self>,
}

impl FleetMcp {
    #[cfg(feature = "test-support")]
    pub fn test_error_reply(error: fleet_protocol::ProtoError) -> CallToolResult {
        reply(Err(fleet_client::ClientError::Daemon(error).into()))
    }

    /// A server that talks to the daemon described by `options`.
    #[must_use]
    pub fn new(options: McpOptions) -> Self {
        Self::from_backend(Arc::new(Backend::new(options)))
    }

    pub(crate) fn from_backend(backend: Arc<Backend>) -> Self {
        Self {
            backend,
            tool_router: Self::tool_router(),
        }
    }

    pub(crate) async fn client(&self) -> Result<Client, ToolError> {
        Ok(self.backend.client().await?)
    }

    /// A client for a call that holds a daemon subscription while it waits
    /// (`watch`): a pooled connection with a wait slot, queued for at most
    /// `queue`. Keep the returned lease for as long as the subscription
    /// lives. Without `watch` it is the ordinary client and no lease.
    async fn watching(
        &self,
        watch: bool,
        queue: std::time::Duration,
    ) -> Result<(Client, Option<WaitLease>), ToolError> {
        if watch {
            let lease = self.backend.waiter(queue).await?;
            Ok((lease.client().clone(), Some(lease)))
        } else {
            Ok((self.client().await?, None))
        }
    }
}

/// Renders an operation's outcome as a tool result (errors are tool-level, so
/// the model sees the message).
fn reply(result: Result<String, ToolError>) -> CallToolResult {
    match result {
        Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]),
        Err(ToolError::Client(fleet_client::ClientError::Daemon(error)))
            if error.code == fleet_protocol::ErrorCode::Timeout && error.stop_accepted =>
        {
            CallToolResult::success(vec![ContentBlock::text(
                r#"{"state":"Stopping","status":"in_progress"}"#,
            )])
        }
        Err(ToolError::Client(fleet_client::ClientError::Daemon(error)))
            if error.code == fleet_protocol::ErrorCode::StateMismatch
                || error.code == fleet_protocol::ErrorCode::Conflict && error.holder.is_some() =>
        {
            CallToolResult::error(vec![ContentBlock::text(
                serde_json::to_string(&error).unwrap_or_else(|_| error.to_string()),
            )])
        }
        Err(error) => CallToolResult::error(vec![ContentBlock::text(error.message())]),
    }
}

/// `at` (RFC 3339, or a local `HH:MM` on the daemon's machine, as the CLI
/// takes it) or `in_s` (seconds from now) as a due time; giving both is
/// refused.
fn due_at(at: Option<&str>, in_s: Option<u64>) -> Result<Option<fleet_core::Timestamp>, ToolError> {
    match (at, in_s) {
        (Some(_), Some(_)) => Err(ToolError::invalid("give `at` or `in_s`, not both")),
        (Some(at), None) => fleet_client::when::at_local(at)
            .map(Some)
            .map_err(ToolError::invalid),
        (None, Some(secs)) => {
            let ms = i64::try_from(secs)
                .ok()
                .and_then(|s| s.checked_mul(1000))
                .and_then(|ms| fleet_core::Timestamp::now().as_millis().checked_add(ms))
                .ok_or_else(|| ToolError::invalid("`in_s` is too large"))?;
            Ok(Some(fleet_core::Timestamp(ms)))
        }
        (None, None) => Ok(None),
    }
}

fn unexpected(method: &str, got: &ResponseBody) -> ToolError {
    let name: String = format!("{got:?}")
        .chars()
        .take_while(|c| c.is_alphanumeric() || *c == '_')
        .collect();
    ToolError::failed(format!("unexpected daemon response to {method}: {name}"))
}

async fn mutate(
    client: &Client,
    meta: RequestMeta,
    body: RequestBody,
) -> Result<ResponseBody, ToolError> {
    Ok(client.request_with(meta, body).await?)
}

async fn worktree_views(client: &Client, entries: Vec<WorktreeEntry>) -> Vec<WorktreeView> {
    let mut views: Vec<_> = entries.into_iter().map(WorktreeView::from).collect();
    add_worktree_group_labels(client, &mut views).await;
    views
}

/// Resolve labels in batches: one groups request per represented project,
/// with at most eight requests in flight. A listing failure leaves ids intact.
async fn add_worktree_group_labels(client: &Client, views: &mut [WorktreeView]) {
    if !client
        .manifest()
        .has_feature(fleet_protocol::handshake::feature::WORKTREE_GROUPS)
    {
        return;
    }
    let projects: HashSet<_> = views
        .iter()
        .filter(|view| view.group.is_some())
        .filter_map(|view| view.project.parse::<ProjectId>().ok())
        .collect();
    if projects.is_empty() {
        return;
    }

    let labels = stream::iter(projects)
        .map(|project| {
            let client = client.clone();
            async move {
                client
                    .list_worktree_groups(project)
                    .await
                    .ok()
                    .map(|groups| {
                        (
                            project.to_string(),
                            groups
                                .into_iter()
                                .map(|entry| {
                                    (entry.group.id.to_string(), entry.group.label.to_string())
                                })
                                .collect::<HashMap<_, _>>(),
                        )
                    })
            }
        })
        .buffer_unordered(8)
        .filter_map(futures::future::ready)
        .collect::<HashMap<_, _>>()
        .await;

    for view in views {
        if let Some(group) = &mut view.group {
            group.label = labels
                .get(&view.project)
                .and_then(|by_id| by_id.get(&group.id))
                .cloned();
        }
    }
}

fn group_in_project(groups: &[WorktreeGroupEntry], text: &str) -> Option<WorktreeGroupId> {
    if let Ok(id) = text.trim().parse::<WorktreeGroupId>() {
        return groups
            .iter()
            .find(|entry| entry.group.id == id)
            .map(|entry| entry.group.id);
    }
    let key = label_key(text);
    groups
        .iter()
        .find(|entry| label_key(entry.group.label.as_str()) == key)
        .map(|entry| entry.group.id)
}

/// Resolves a group-move anchor like `fleet group move`: a typed id first,
/// then a group label of the project, then a worktree slug or exact label of
/// the same project. A name matching both a group and a worktree is refused.
async fn group_anchor(
    client: &Client,
    project: ProjectId,
    groups: &[WorktreeGroupEntry],
    text: &str,
) -> Result<TopBlock, ToolError> {
    let text = text.trim();
    if let Ok(id) = text.parse::<WorktreeId>() {
        return Ok(TopBlock::Worktree(id));
    }
    if let Ok(id) = text.parse::<WorktreeGroupId>() {
        return group_in_project(groups, &id.to_string())
            .map(TopBlock::Group)
            .ok_or_else(|| ToolError::invalid(format!("no group `{id}` in this project")));
    }
    let group = group_in_project(groups, text);
    let worktrees = client.all_worktrees(Some(project)).await?;
    let named: Vec<_> = worktrees
        .iter()
        .filter(|entry| {
            entry.worktree.slug.as_str() == text
                || entry
                    .worktree
                    .label
                    .as_ref()
                    .is_some_and(|l| l.as_str() == text)
        })
        .map(|entry| entry.worktree.id)
        .collect();
    match (group, named.as_slice()) {
        (Some(_), [_, ..]) => Err(ToolError::invalid(format!(
            "`{text}` names both a group and a worktree in this project; use an id"
        ))),
        (Some(id), []) => Ok(TopBlock::Group(id)),
        (None, [id]) => Ok(TopBlock::Worktree(*id)),
        (None, []) => Err(ToolError::invalid(
            "anchor must be a worktree id (`wt_…`), group id (`grp_…`), group label, or worktree slug or label in this project",
        )),
        (None, _) => Err(ToolError::invalid(format!(
            "`{text}` names several worktrees in this project; use an id"
        ))),
    }
}

/// `{"ok":true,...}` acknowledgements.
#[derive(Debug, Serialize)]
struct Ack<'a> {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    session: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<&'a str>,
}

fn ack(session: Option<&str>, note: Option<&str>) -> Result<String, ToolError> {
    to_text(&Ack {
        ok: true,
        session,
        note,
    })
}

/// Result of `fleet_session_resume`.
#[derive(Debug, Serialize)]
struct ResumedView {
    ok: bool,
    session: String,
    /// The named session's state after the call.
    state: &'static str,
    /// Sessions reopened by this call (empty: nothing was stopped).
    resumed: Vec<String>,
    /// Stopped descendants that could not be reopened, and failed ones, with the reason.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    refused: Vec<RefusedView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model_choice_state: Option<fleet_protocol::response::ModelChoiceState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model_choice_candidate: Option<fleet_core::model::ModelChoiceCandidate>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model_hold: Option<Box<fleet_core::model::ModelHold>>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    model_confirmation_pending: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    model_held: Vec<SessionId>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    model_reaffirm: Vec<fleet_protocol::response::ResumeReaffirmation>,
    next: String,
}

/// Result of `fleet_sessions_resume_interrupted`.
#[derive(Debug, Serialize)]
struct InterruptedResumeView {
    resumed: Vec<String>,
    continued: Vec<String>,
    queued: Vec<String>,
    failed: Vec<InterruptedResumeFailureView>,
}

#[derive(Debug, Serialize)]
struct InterruptedResumeFailureView {
    id: String,
    reason: String,
}

impl From<fleet_protocol::InterruptedOutcome> for InterruptedResumeView {
    fn from(outcome: fleet_protocol::InterruptedOutcome) -> Self {
        Self {
            resumed: outcome
                .resumed
                .into_iter()
                .map(|id| id.to_string())
                .collect(),
            continued: outcome
                .continued
                .into_iter()
                .map(|id| id.to_string())
                .collect(),
            queued: outcome
                .queued
                .into_iter()
                .map(|id| id.to_string())
                .collect(),
            failed: outcome
                .failed
                .into_iter()
                .map(|failure| InterruptedResumeFailureView {
                    id: failure.session.to_string(),
                    reason: failure.reason,
                })
                .collect(),
        }
    }
}

#[derive(Debug, Serialize)]
struct RefusedView {
    session: String,
    reason: String,
}

impl From<fleet_protocol::ResumeOutcome> for ResumedView {
    fn from(outcome: fleet_protocol::ResumeOutcome) -> Self {
        use fleet_protocol::response::ModelChoiceState;
        let next = match outcome.effective_model_choice_state() {
            ModelChoiceState::Confirmed => "the named session is ready: send a message with fleet_session_send (delegate reports it missed lead that turn)".into(),
            ModelChoiceState::ChoiceRequired => format!("{} with fleet_session_set", ModelChoiceState::ChoiceRequired.guidance()),
            ModelChoiceState::Orphaned => match &outcome.model_choice_candidate {
                Some(candidate) => format!("{}: use fleet_session_set with reaffirm_model_choice `{}`", ModelChoiceState::Orphaned.guidance(), candidate.revision),
                None => ModelChoiceState::Orphaned.guidance().into(),
            },
            state => state.guidance().into(),
        };
        Self {
            ok: true,
            session: outcome.session.id.to_string(),
            state: crate::format::session_state(&outcome.session.state),
            resumed: outcome.resumed.iter().map(ToString::to_string).collect(),
            refused: outcome
                .refused
                .into_iter()
                .map(|r| RefusedView {
                    session: r.session.to_string(),
                    reason: r.reason,
                })
                .collect(),
            model_choice_state: outcome.model_choice_state,
            model_choice_candidate: outcome.model_choice_candidate,
            model_hold: outcome.session.model_hold,
            model_confirmation_pending: outcome.model_confirmation_pending,
            model_held: outcome.model_held,
            model_reaffirm: outcome.model_reaffirm,
            next,
        }
    }
}

#[derive(Debug, Serialize)]
struct StartedView {
    session: String,
    turn: String,
    status: &'static str,
    next: &'static str,
}

#[derive(Debug, Serialize)]
struct WorktreeCreated {
    worktree: WorktreeView,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<&'static str>,
}

/// Result of `fleet_worktree_reuse`.
#[derive(Debug, Serialize)]
struct WorktreeReused {
    worktree: WorktreeView,
    note: String,
}

#[derive(Debug, Serialize)]
struct TranscriptView {
    session: String,
    /// Oldest first, so the newest item is last.
    items: Vec<ItemView>,
    /// Pass as `before` to read earlier history; absent at the start.
    #[serde(skip_serializing_if = "Option::is_none")]
    older_cursor: Option<String>,
}

#[tool_router]
impl FleetMcp {
    #[tool(
        name = "fleet_status",
        description = "Health and counters of the fleet daemon (version, uptime, number of projects, worktrees, sessions and how many are live or running). Starts the daemon if needed.",
        annotations(title = "Fleet status", read_only_hint = true, open_world_hint = false)
    )]
    async fn fleet_status(&self) -> CallToolResult {
        reply(self.status().await)
    }

    #[tool(
        name = "fleet_harnesses",
        description = "The harnesses (claude, codex, acp agents) registered with this daemon. An agent with unavailable_reason cannot start. The result lists models, reasoning efforts, account-advertised speed_levels and whether a session's model, effort or speed can be chosen (see fleet_session_create and fleet_session_set). An empty model list means any model id may be tried for a runnable agent.",
        annotations(
            title = "List harnesses",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_harnesses(&self) -> CallToolResult {
        reply(self.harnesses().await)
    }

    #[tool(
        name = "fleet_projects",
        description = "List registered projects (git repositories fleet manages worktrees for). Paged: pass next_cursor back as cursor.",
        annotations(
            title = "List projects",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_projects(&self, Parameters(args): Parameters<ProjectsArgs>) -> CallToolResult {
        reply(self.projects(args).await)
    }

    #[tool(
        name = "fleet_project_add",
        description = "Register a repository as a project, from an absolute local `path` or a git `url`. fleet mirrors it; the original checkout is never modified. Nothing is scanned for worktrees the user already has: use fleet_worktree_scan for that. Returns the project id for fleet_worktree_create.",
        annotations(
            title = "Add project",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn fleet_project_add(
        &self,
        Parameters(args): Parameters<ProjectAddArgs>,
    ) -> CallToolResult {
        reply(self.project_add(args).await)
    }

    #[tool(
        name = "fleet_worktrees",
        description = "List git worktrees with a git status summary (branch, ahead/behind, staged/unstaged/untracked counts, dirty flag; during a rebase `rebasing` names the branch being rebased). Optionally only those of one project. Paged.",
        annotations(
            title = "List worktrees",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktrees(&self, Parameters(args): Parameters<WorktreesArgs>) -> CallToolResult {
        reply(self.worktrees(args).await)
    }

    #[tool(
        name = "fleet_worktree_groups",
        description = "List a project's groups in navigation order with color, retain flag, and worktree count. Labels are at most 80 characters and unique per project, case-insensitively; a project has at most 100 groups. A non-retained group disappears when its last worktree leaves.",
        annotations(
            title = "List worktree groups",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_groups(
        &self,
        Parameters(args): Parameters<WorktreeGroupsArgs>,
    ) -> CallToolResult {
        reply(self.worktree_groups(args).await)
    }

    #[tool(
        name = "fleet_worktree_create",
        description = "Create a git worktree (an isolated checkout on its own branch) for a project, optionally in a group by id or label. An unknown group label creates the group. By default waits until the checkout is ready, so the returned id can be used right away in fleet_session_create.",
        annotations(
            title = "Create worktree",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_create(
        &self,
        Parameters(args): Parameters<WorktreeCreateArgs>,
    ) -> CallToolResult {
        reply(self.worktree_create(args).await)
    }

    #[tool(
        name = "fleet_worktree_group",
        description = "Put a worktree in a group by id or label (an unknown label creates it), or ungroup it with clear=true. Give exactly one nonblank group or clear=true. Group labels are at most 80 characters and unique per project, case-insensitively; a project has at most 100 groups. A non-retained group disappears when its last worktree leaves.",
        annotations(
            title = "Assign worktree group",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_group(
        &self,
        Parameters(args): Parameters<WorktreeGroupArgs>,
    ) -> CallToolResult {
        reply(self.worktree_group(args).await)
    }

    #[tool(
        name = "fleet_worktree_group_update",
        description = "Create a group or change its label, color, or retain flag. A rename requires an existing group. Colors are neutral or categorical_1 through categorical_6. Labels are at most 80 characters and unique per project, case-insensitively; a project has at most 100 groups. A non-retained group disappears when its last worktree leaves.",
        annotations(
            title = "Update worktree group",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_group_update(
        &self,
        Parameters(args): Parameters<WorktreeGroupUpdateArgs>,
    ) -> CallToolResult {
        reply(self.worktree_group_update(args).await)
    }

    #[tool(
        name = "fleet_worktree_group_remove",
        description = "Delete a group. A non-empty group is refused unless ungroup=true first removes its worktrees from the group.",
        annotations(
            title = "Remove worktree group",
            read_only_hint = false,
            destructive_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_group_remove(
        &self,
        Parameters(args): Parameters<WorktreeGroupRemoveArgs>,
    ) -> CallToolResult {
        reply(self.worktree_group_remove(args).await)
    }

    #[tool(
        name = "fleet_worktree_group_move",
        description = "Move an existing group before or after a group or an ungrouped worktree of the same project. An anchor is a worktree id, a group id, a group label, or a worktree slug or label, tried in that order; a name matching both a group and a worktree is refused (use an id). Give exactly one of before or after.",
        annotations(
            title = "Move worktree group",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_group_move(
        &self,
        Parameters(args): Parameters<WorktreeGroupMoveArgs>,
    ) -> CallToolResult {
        reply(self.worktree_group_move(args).await)
    }

    #[tool(
        name = "fleet_worktree_recycle",
        description = "Mark a fleet-owned worktree as recyclable, or clear the mark with undo=true. This keeps the checkout in place for later reuse. Without force, it is refused while sessions are live, or while uncommitted changes or a file that Git ignores directly in the main folder (not a path in Project.reuse.keep) exist. DESTRUCTIVE with force=true: it stops live sessions and permits uncommitted work to be discarded as part of recycling/reuse. Confirm with the user before using force. Requires the daemon's worktree.reuse feature.",
        annotations(
            title = "Recycle worktree",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_recycle(
        &self,
        Parameters(args): Parameters<WorktreeRecycleArgs>,
    ) -> CallToolResult {
        reply(self.worktree_recycle(args).await)
    }

    #[tool(
        name = "fleet_worktree_reuse",
        description = "DESTRUCTIVE: take a fleet-owned checkout for a new task, keeping its path and slug. Without force=true a named checkout must be recycled, idle and unchanged since, with no file that Git ignores directly in the main folder; force=true needs a named worktree, stops its sessions and permits discarding uncommitted changes. Confirm with the user before using force. Recycled checkouts are reset as finished tasks. Every reuse discards tracked changes and deletes untracked and ignored files, preserving target/ and paths in Project.reuse.keep. If worktree is absent, the most recently recycled checkout is selected; create_if_none defaults true only in that case and creates a fresh worktree when none is recyclable. Returns the worktree Ready directly, with a note identifying the retired worktree id or fresh-worktree fallback. Requires the daemon's worktree.reuse feature.",
        annotations(
            title = "Reuse worktree",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_reuse(
        &self,
        Parameters(args): Parameters<WorktreeReuseArgs>,
    ) -> CallToolResult {
        reply(self.worktree_reuse(args).await)
    }

    #[tool(
        name = "fleet_worktree_hints",
        description = "Return one advisory snapshot of fleet-owned worktree checkout paths and their live, recyclable, surplus, busy or failed state, at most `limit` entries (default 200, at most 2000; `truncated: true` beyond). Optionally filter by project. It is intended for external build-output cleanup; revalidate before deleting anything. Requires the daemon's worktree.reuse feature.",
        annotations(
            title = "Worktree cleanup hints",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_hints(
        &self,
        Parameters(args): Parameters<WorktreeHintsArgs>,
    ) -> CallToolResult {
        reply(self.worktree_hints(args).await)
    }

    #[tool(
        name = "fleet_worktree_scan",
        description = "Scan a project's own repository for worktrees that already exist (git worktree list) and report which fleet already tracks. Read-only: nothing is tracked until fleet_worktree_attach, and fleet never scans on its own. The project needs a local repository.",
        annotations(
            title = "Scan for existing worktrees",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_scan(
        &self,
        Parameters(args): Parameters<WorktreeScanArgs>,
    ) -> CallToolResult {
        reply(self.worktree_scan(args).await)
    }

    #[tool(
        name = "fleet_worktree_attach",
        description = "Start tracking worktrees that already exist in the user's own repository, so sessions can run in them. Pass absolute `paths` from fleet_worktree_scan and/or all=true to take everything a fresh scan finds untracked. Each path is judged on its own; the result counts what was attached and says why others were refused. fleet never moves, copies or deletes these checkouts.",
        annotations(
            title = "Attach existing worktrees",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_attach(
        &self,
        Parameters(args): Parameters<WorktreeAttachArgs>,
    ) -> CallToolResult {
        reply(self.worktree_attach(args).await)
    }

    #[tool(
        name = "fleet_import_scan",
        description = "Find what can be imported from Canopy (code projects, standalone skills, managed MCP servers, migrations of importer-created canopy-mcp-* wrapper plugins, plugin marketplaces and the plugins the user selected there). Without `root`: lists the Canopy data directories found on this machine. With `root`: reads it into a plan; every item has an id, kind, state (new, already_imported, conflict, unavailable), facts and notes (warnings say what the user must do, e.g. fill a managed server secret slot or sign in). Read-only on Canopy and on fleet. Secret values are never returned.",
        annotations(
            title = "Scan Canopy data for import",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_import_scan(
        &self,
        Parameters(args): Parameters<ImportScanArgs>,
    ) -> CallToolResult {
        reply(self.import_scan(args).await)
    }

    #[tool(
        name = "fleet_import_apply",
        description = "Import the named items (ids from fleet_import_scan) from a Canopy data directory into fleet. Each item succeeds or fails on its own and importing twice changes nothing. Projects become fleet projects (cloning can take a while); skills are wrapped in local plugins; MCP servers become managed catalog entries with unfilled secret slots and scanned public OAuth settings. Explicitly selected mcp_migration items atomically replace importer-created wrapper plugins and preserve every project and session selection. Secrets are never copied; fill slots or sign in through fleet mcp-server. Canopy is never modified. Use dry_run=true first to preview. Ask the user before importing items they did not select.",
        annotations(
            title = "Import from Canopy",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = true
        )
    )]
    async fn fleet_import_apply(
        &self,
        Parameters(args): Parameters<ImportApplyArgs>,
    ) -> CallToolResult {
        reply(self.import_apply(args).await)
    }

    #[tool(
        name = "fleet_worktree_get_base",
        description = "Read a worktree's tracked base override and effective diff base without changing them. Returns {worktree, base_branch, effective_base}, with null for absent values. Inspect this before stacked, phase or feature work and PRs targeting a nondefault base. Requires the worktree.base_branch daemon feature.",
        annotations(
            title = "Read worktree base",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_get_base(
        &self,
        Parameters(args): Parameters<WorktreeGetBaseArgs>,
    ) -> CallToolResult {
        reply(self.worktree_get_base(args).await)
    }

    #[tool(
        name = "fleet_worktree_set_base",
        description = "Track an existing ref as a worktree's base_branch, or remove its override with clear=true to use the project default. Names normalize to full refs; choosing the resolved default ref also clears the override. Explicit local refs stay tracked while origin supplies the default. Revision expressions and the worktree's checked-out or rebasing local branch are refused. Supply a nonempty base_branch or clear=true; omission or null alone never clears. Set the base for stacked, phase or feature work and PRs targeting a nondefault base; inspect it with fleet_worktree_get_base. Changes fleet metadata without switching the checkout. Returns {worktree, base_branch, effective_base}. Requires the worktree.base_branch daemon feature.",
        annotations(
            title = "Set worktree base",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_set_base(
        &self,
        Parameters(args): Parameters<WorktreeSetBaseArgs>,
    ) -> CallToolResult {
        reply(self.worktree_set_base(args).await)
    }

    #[tool(
        name = "fleet_worktree_label",
        description = "Give a worktree a label (a name for people, shown as its title with the branch beneath it) or remove it with clear=true. Fleet metadata only: the branch, the checkout and the user's repository are never touched, so it works for attached worktrees too. Labels are trimmed, at most 120 characters, without control characters. Returns the updated worktree.",
        annotations(
            title = "Label worktree",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_label(
        &self,
        Parameters(args): Parameters<WorktreeLabelArgs>,
    ) -> CallToolResult {
        reply(self.worktree_label(args).await)
    }

    #[tool(
        name = "fleet_worktree_remove",
        description = "DESTRUCTIVE: remove a worktree and its checkout directory. Without force it is refused if there are uncommitted changes, live sessions, waiting peer messages, a file that Git ignores directly in the main folder, or a program that Fleet started before its last restart and that still works there; ignored files in folders, and paths in Project.reuse.keep, are deleted without a refusal. With force=true waiting peer messages and uncommitted work are permanently lost. Local submodule data blocks the removal too, even after git submodule deinit: save it first. Confirm with the user before using force.",
        annotations(
            title = "Remove worktree",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_worktree_remove(
        &self,
        Parameters(args): Parameters<WorktreeRemoveArgs>,
    ) -> CallToolResult {
        reply(self.worktree_remove(args).await)
    }

    #[tool(
        name = "fleet_sessions",
        description = "List agent sessions (conversations) with filters: project, worktree, harness, states, title text, parent, top_level, include_hidden, and interrupted. Set interrupted=true to list only sessions interrupted by shutdown, crash or a usage limit; this requires a fleetd that advertises sessions.interrupted. Set interrupted_cause to shutdown, crash or usage_limit to filter by cause; this implies interrupted=true, and usage_limit requires sessions.usage_limited. Interrupted rows include at, cause, mid_turn, resume_error and limit details when present. Newest activity details include state, harness, model, cwd, and last_turn when the last turn failed or was interrupted (an idle session with it did not finish). Paged.",
        annotations(
            title = "List sessions",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_sessions(&self, Parameters(args): Parameters<SessionsArgs>) -> CallToolResult {
        reply(self.sessions(args).await)
    }

    #[tool(
        name = "fleet_session",
        description = "Get one session with durable token totals and the first page of turn usage (use fleet_session_usage for more). Unknown counters are null. The response includes state, harness, model, worktree and cwd. Pending requests are included: approvals with their options, and questions the agent asked (kind `questions`, answer with fleet_session_answer), which an agent can also ask while it keeps working.",
        annotations(title = "Get session", read_only_hint = true, open_world_hint = false)
    )]
    async fn fleet_session(&self, Parameters(args): Parameters<SessionArgs>) -> CallToolResult {
        reply(self.session(args).await)
    }

    #[tool(
        name = "fleet_session_usage",
        description = "Read durable session token totals and a bounded page of turn reports. Counters include input, output, cache reads, cache writes and reasoning. Each report includes model and effort, and `outcome` if the turn has a known end. `models` lists each model when a Claude turn used several. Unknown values are null. Category flags describe cache and reasoning overlap. Generic ACP flags are null. Totals exclude history inherited at fork. Use cursor for the next page. A total counter is null if any recorded turn lacks it.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    async fn fleet_session_usage(
        &self,
        Parameters(args): Parameters<SessionUsageArgs>,
    ) -> CallToolResult {
        reply(self.session_usage(args).await)
    }

    #[tool(
        name = "fleet_session_create",
        description = "Start a new agent session in a worktree (or an absolute cwd) with a harness (claude, codex, acp, fake), optional model, permission mode, plugins and title. With `prompt`, check `initial_turn_status` and `initial_turn_error` before waiting. Call fleet_session_wait for the reply when the status is `started`. Do not combine `select` and `prompt`. Create the session with `select`, then call `fleet_session_send`.",
        annotations(
            title = "Create session",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = true
        )
    )]
    async fn fleet_session_create(
        &self,
        Parameters(args): Parameters<SessionCreateArgs>,
    ) -> CallToolResult {
        reply(self.session_create(args).await)
    }

    #[tool(
        name = "fleet_session_send",
        description = "Send a message, starting a turn when idle; attachments names files to attach by absolute path. Without full access, a caller cannot attach a file by path. Write the path into the text, or the person can attach the file in the app or with the CLI. An HTTP MCP client is such a caller. A parked session is resumed by it, and so is a stopped one that can resume (refused with the reason otherwise); delegate reports the session missed while it was away lead the same turn. if_state limits delivery to the listed session states, checked atomically; a mismatch returns state_mismatch and actual_state without resuming or copying attachments. steer=true adds guidance to the running turn of a Claude or Codex session, or of an ACP agent that advertises steering (one steer per turn). Other ACP agents, and the Antigravity preset, return unsupported. Running and awaiting_approval in if_state require steer=true. Use next_turn=true to hold plain text on a busy top-level Codex or ACP session instead of steering; for a Claude session use fleet_send_message. Omit steer, attachments and idempotency_key. A held send returns status held and its turn immediately even with wait=true; do not resend. Otherwise a busy plain send returns Conflict. A person's send to an idle waiting delegate can queue for a slot; it returns status queued, turn, and queue_position immediately, even with wait=true. Reuse idempotency_key for the same start or queued send. A steer stores no key and can add the message again. The turn ID alone does not distinguish a start from a steer. Otherwise with wait=true (up to timeout_s) it returns when the turn ends: outcome plus the final assistant message (truncated), or pending_approvals if the agent needs a decision (answer with fleet_session_approve). Without wait it returns the turn id immediately; use fleet_session_wait later. A repeated start with a known end returns its original outcome immediately; end_unknown: Fleet gave this to the agent, but does not know if it ran. Look at the chat first.",
        annotations(
            title = "Send message to session",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = true
        )
    )]
    async fn fleet_session_send(
        &self,
        Parameters(args): Parameters<SessionSendArgs>,
    ) -> CallToolResult {
        reply(self.session_send(args).await)
    }

    #[tool(
        name = "fleet_session_steer",
        description = "Add guidance to a running turn of a Claude or Codex session, or of an ACP agent that advertises steering (one steer per turn). Other ACP agents, and the Antigravity preset, return unsupported. For them, wait with fleet_session_wait or interrupt with fleet_session_interrupt, then use fleet_session_send. For an idle session, use fleet_session_send. A steer stores no key. Each accepted call adds the message again.",
        annotations(
            title = "Steer running turn",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_session_steer(
        &self,
        Parameters(args): Parameters<SessionSteerArgs>,
    ) -> CallToolResult {
        reply(self.session_steer(args).await)
    }

    #[tool(
        name = "fleet_session_wait",
        description = "Wait (up to timeout_s, default 60) for a session's running turn to finish or to need an approval. Returns the outcome and final assistant message. Returns immediately for a settled session or a pending approval. If the latest turn failed or was interrupted, returns its outcome and reason, not a reply from an earlier turn. Use after a send that timed out or did not wait.",
        annotations(
            title = "Wait for session",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_session_wait(
        &self,
        Parameters(args): Parameters<SessionWaitArgs>,
    ) -> CallToolResult {
        reply(self.session_wait(args).await)
    }

    #[tool(
        name = "fleet_session_transcript",
        description = "Read a session's transcript: messages, tool calls (with truncated output), plans, and turn_end / notice items where a turn failed or was interrupted or the harness reported an error, newest-last. Returns the latest `limit` items; pass older_cursor as `before` to page back in time. Long text is truncated (see max_chars).",
        annotations(
            title = "Read transcript",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_session_transcript(
        &self,
        Parameters(args): Parameters<SessionTranscriptArgs>,
    ) -> CallToolResult {
        reply(self.session_transcript(args).await)
    }

    #[tool(
        name = "fleet_session_interrupt",
        description = "Interrupt the session's running turn (the session stays usable). scope=tree also interrupts delegated child sessions.",
        annotations(
            title = "Interrupt turn",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_session_interrupt(
        &self,
        Parameters(args): Parameters<SessionScopedArgs>,
    ) -> CallToolResult {
        reply(self.session_interrupt(args).await)
    }

    #[tool(
        name = "fleet_session_stop",
        description = "DESTRUCTIVE: end a session's agent for good unless someone reopens it with fleet_session_resume (use fleet_session_park to keep it resumable). Its transcript is kept. scope=tree also stops every delegated descendant. Stopping means the daemon accepted Stop but has not returned the result. Check the session before resuming.",
        annotations(
            title = "Stop session",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_session_stop(
        &self,
        Parameters(args): Parameters<SessionScopedArgs>,
    ) -> CallToolResult {
        reply(self.session_stop(args).await)
    }

    #[tool(
        name = "fleet_session_resume",
        description = "Bring a stopped or parked session back without sending a turn. Native sign-in bypasses configured default endpoints. A running session is left as it is. The next field gives the named session's next step. scope=tree also reopens stopped descendants as parked. model_held lists descendants that need a new choice. model_reaffirm gives the saved pair and revision for descendants that need reaffirmation. Other parked descendants can start on their first message. refused lists sessions that could not reopen and the reason. Not required before fleet_session_send, which resumes a stopped session itself when it can send the message.",
        annotations(
            title = "Resume stopped session",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_session_resume(
        &self,
        Parameters(args): Parameters<SessionScopedArgs>,
    ) -> CallToolResult {
        reply(self.session_resume(args).await)
    }

    #[tool(
        name = "fleet_sessions_resume_interrupted",
        description = "Resume interrupted sessions. Requires a fleetd that advertises sessions.interrupted. Give exactly one of `sessions` (a non-empty list of session ids) or `all=true`. Set `cause` to select one interruption cause; this filter requires a newer fleetd that advertises sessions.usage_limited. Shutdown and crash resumes wait for the worktree index if the daemon is still loading it. Requests that select only usage-limit sessions do not wait for the index. With `continue=true` (the default), continuation turns queued for usage-limit sessions are sent later, one at a time about 10 seconds apart. Usage-limit sessions are not auto-resumed at daemon start.",
        annotations(
            title = "Resume interrupted sessions",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_sessions_resume_interrupted(
        &self,
        Parameters(args): Parameters<SessionsResumeInterruptedArgs>,
    ) -> CallToolResult {
        reply(self.sessions_resume_interrupted(args).await)
    }

    #[tool(
        name = "fleet_session_fork",
        description = "Fork a settled (idle, parked or stopped) top-level session in the same worktree with the same harness and settings. Copies the conversation and transcript through the recorded native point. Titled \"<title> (fork)\"; it ends idle with no turn sent, and the source is untouched. Returns the new session. Refused with the reason when the harness cannot fork at the point, no point is recorded, a turn is active, or it is a delegate or a closed tab. Each call makes a new fork.",
        annotations(
            title = "Fork session",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_session_fork(
        &self,
        Parameters(args): Parameters<SessionForkArgs>,
    ) -> CallToolResult {
        reply(self.session_fork(args).await)
    }

    #[tool(
        name = "fleet_session_compact",
        description = "Compact a top-level session's conversation in place. Claude and supported ACP agents return `turn` and `queued`. The antigravity preset requires the agent to advertise /compact. Codex is a thread operation with no turn and no queue. It requires an idle session with no pending input. Codex can interrupt a turn that races the idle check. Its result has `operation`, `status` (`submitted` or `unknown`), `observed`, and `warning`; it does not claim completion. A thread observation does not identify which operation triggered compaction. Delegates, unavailable sessions, unsupported harnesses, and sessions outside your reach are refused. `instructions` is Claude only. Pending approvals, questions and plans are protected unless `confirm: true`.",
        annotations(
            title = "Compact session",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_session_compact(
        &self,
        Parameters(args): Parameters<SessionCompactArgs>,
    ) -> CallToolResult {
        reply(self.session_compact(args).await)
    }

    #[tool(
        name = "fleet_session_answer",
        description = "Answer a pending request of kind `questions` (from pending_approvals): one entry per question, naming it by 1-based number or id, picking options by label or number and/or typing text; questions left out are skipped. `dismiss: true` closes them unanswered. Questions with `delivery: async` were asked while the agent keeps working: the answers reach it as a message from you. Optionally wait=true to follow the turn.",
        annotations(
            title = "Answer questions",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = true
        )
    )]
    async fn fleet_session_answer(
        &self,
        Parameters(args): Parameters<SessionAnswerArgs>,
    ) -> CallToolResult {
        reply(self.session_answer(args).await)
    }

    #[tool(
        name = "fleet_session_approve",
        description = "Answer a pending approval request (from pending_approvals) by option id or effect, or give a free-text answer to a question. Optionally wait=true to follow the turn to its end (or its next approval).",
        annotations(
            title = "Answer approval",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = true
        )
    )]
    async fn fleet_session_approve(
        &self,
        Parameters(args): Parameters<SessionApproveArgs>,
    ) -> CallToolResult {
        reply(self.session_approve(args).await)
    }

    #[tool(
        name = "fleet_session_set",
        description = "Change an existing session's model, reasoning effort (`default` resets either), speed or permission_mode. Codex alone offers speed: normal, fast, or ultrafast when the native account's model catalog advertises it. A model, effort or speed takes effect before the session's next turn; a running turn is never touched. A permission_mode reaches a live agent at once, even mid-turn; `full_access` on a session not created in it restarts the agent before its next turn. Harnesses that cannot switch in place restart the agent (it stays resumable). Valid models and efforts are listed by fleet_harnesses.",
        annotations(
            title = "Set session model, effort, speed or permission mode",
            read_only_hint = false,
            // A forced handoff stops background work, and each queue request
            // makes a fresh pending record.
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_session_set(
        &self,
        Parameters(args): Parameters<SessionSetArgs>,
    ) -> CallToolResult {
        reply(self.session_set(args).await)
    }

    #[tool(
        name = "fleet_session_endpoint",
        description = "Change an existing session's auth. Use a profile name/id or explicit null for native sign-in. Only the person, as verified by the daemon, can change to an endpoint or clear a native choice. An agent within reach can select native sign-in. A changed route requires a settled, resumable session. The change parks a live idle session with no background work. Parked and stopped sessions stay cold. The next message resumes the conversation with the chosen auth. Native and Gemini-routed Antigravity use separate homes. Create a new session to change between them. Requires daemon feature session.endpoint.",
        annotations(
            title = "Change session auth",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_session_endpoint(
        &self,
        Parameters(args): Parameters<SessionEndpointArgs>,
    ) -> CallToolResult {
        reply(self.session_endpoint(args).await)
    }

    #[tool(
        name = "fleet_session_park",
        description = "Release the session's agent process to save resources while keeping the session resumable: the next fleet_session_send resumes it with its recorded endpoint or native sign-in, without selecting harness defaults again.",
        annotations(
            title = "Park session",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_session_park(
        &self,
        Parameters(args): Parameters<SessionParkArgs>,
    ) -> CallToolResult {
        reply(self.session_park(args).await)
    }

    #[tool(
        name = "fleet_schedule_send",
        description = "Schedule a message to a session. Use `at` for RFC 3339 or HH:MM in the Fleet host's local time. \
            If HH:MM already passed today, Fleet uses tomorrow. Use `in_s` for seconds from now. The limit is 366 days. \
            Fleet uses the fleet_session_send path at delivery. Fleet resumes a parked session, checks `if_state` and `steer`, and reads attachments. \
            Fleet waits for the session to start, resume, or complete another scheduled send, up to the settling deadline. \
            Fleet waits for the running turn to end unless `steer` is enabled and the harness can steer it. \
            A send whose session is deleted fails `not_found`, unless its outcome is already known. \
            Deletion removes the stored record but does not change a `sent` or `outcome_unknown` outcome. \
            A scheduled message does not answer open questions or plans. Use only text and files on disk. Fleet refuses pasted uploads. \
            Without full access, a caller cannot attach a file by path. \
            Write the path into the text, or the person can attach the file in the app or with the CLI. An HTTP MCP client is such a caller. \
            Set `every_s` to repeat at a fixed interval until cancelled. `at` or `in_s` sets the first due time. \
            Fleet returns `id` (sch_…), `state` (pending), `due_at` (ms since the epoch), and `revision`. \
            Use fleet_scheduled_sends to list sends. Use fleet_scheduled_update to change a send. Use fleet_scheduled_cancel to cancel a send. \
            This tool is not idempotent. After an error without an answer, check fleet_scheduled_sends before you schedule again. \
            This tool requires fleetd with scheduled_sends.",
        annotations(
            title = "Schedule message to session",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = true
        )
    )]
    async fn fleet_schedule_send(
        &self,
        Parameters(args): Parameters<ScheduleSendArgs>,
    ) -> CallToolResult {
        reply(self.schedule_send(args).await)
    }

    #[tool(
        name = "fleet_scheduled_sends",
        description = "List scheduled sends, soonest due first. For recurring sends, `due_at` is the next due time, `every_s` is the interval, and `last_occurrence` is the latest outcome. Use all=true to include final records. Optionally limit the list to one session. Paged.",
        annotations(
            title = "List scheduled sends",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_scheduled_sends(
        &self,
        Parameters(args): Parameters<ScheduledSendsArgs>,
    ) -> CallToolResult {
        reply(self.scheduled_sends(args).await)
    }

    #[tool(
        name = "fleet_scheduled_send",
        description = "Get one scheduled send by id (sch_…): its session, text, attachments, if_state and steer, `due_at`, `state` (pending, sending, sent, failed, outcome_unknown, cancelled), `turn` when known, an optional `error`, and `revision`. Do not reschedule a sending or outcome_unknown delivery without checking the session.",
        annotations(
            title = "Get scheduled send",
            read_only_hint = true,
            open_world_hint = false
        )
    )]
    async fn fleet_scheduled_send(
        &self,
        Parameters(args): Parameters<ScheduledIdArgs>,
    ) -> CallToolResult {
        reply(self.scheduled_send(args).await)
    }

    #[tool(
        name = "fleet_scheduled_update",
        description = "Move a pending scheduled send (`at` RFC 3339, or `in_s` seconds from now) and/or replace its text; attachments and options are kept. Refused (conflict) once it is no longer pending, or when `expected_revision` is given and the send has changed since. Returns the updated send.",
        annotations(
            title = "Update scheduled send",
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_scheduled_update(
        &self,
        Parameters(args): Parameters<ScheduledUpdateArgs>,
    ) -> CallToolResult {
        reply(self.scheduled_update(args).await)
    }

    #[tool(
        name = "fleet_scheduled_cancel",
        description = "Cancel a pending scheduled send so it is never sent. Refused (conflict) in any other state. Returns the cancelled send.",
        annotations(
            title = "Cancel scheduled send",
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = false,
            open_world_hint = false
        )
    )]
    async fn fleet_scheduled_cancel(
        &self,
        Parameters(args): Parameters<ScheduledCancelArgs>,
    ) -> CallToolResult {
        reply(self.scheduled_cancel(args).await)
    }
}

const INSTRUCTIONS: &str = "Fleet runs coding agents (Claude Code, Codex, ACP agents) in git worktrees. \
Typical flow: fleet_projects (or fleet_project_add), then fleet_worktree_create (or \
fleet_worktree_reuse after fleet_worktree_recycle), then \
fleet_session_create, then fleet_session_send with wait=true. \
A waiting call returns the reply, or pending_approvals to answer with fleet_session_approve; \
if it times out the turn keeps running: use fleet_session_wait. \
All lists are paged (pass next_cursor back as cursor) and long text is truncated. \
Ids are strings like prj_..., wt_..., ses_..., req_...; copy them from tool results. \
The same read-only views are also available as fleet:// resources.";

#[allow(
    clippy::unused_async_trait_impl,
    reason = "the async fns are generated by #[tool_handler]"
)]
#[tool_handler(router = self.tool_router)]
impl ServerHandler for FleetMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .build(),
        )
        .with_server_info(Implementation::new("fleet-mcp", env!("CARGO_PKG_VERSION")))
        .with_instructions(INSTRUCTIONS)
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        Ok(ListResourcesResult::with_all_items(resource::resources()))
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        Ok(ListResourceTemplatesResult::with_all_items(
            resource::templates(),
        ))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        let text = self
            .read(ResourceUri::parse(&request.uri))
            .await
            .map_err(|e| resource_error(&e))?;
        Ok(ReadResourceResult::new(vec![
            ResourceContents::text(text, request.uri).with_mime_type("application/json"),
        ])
        .into())
    }
}

fn resource_error(error: &ToolError) -> ErrorData {
    let message = error.message();
    match error {
        ToolError::Invalid(_) => ErrorData::invalid_params(message, None),
        ToolError::Client(e) if e.is_not_found() => ErrorData::resource_not_found(message, None),
        _ => ErrorData::internal_error(message, None),
    }
}

// -- operations ---------------------------------------------------------------

impl FleetMcp {
    async fn read(&self, uri: Result<ResourceUri, ToolError>) -> Result<String, ToolError> {
        match uri? {
            ResourceUri::Status => self.status().await,
            ResourceUri::Projects => self.projects(ProjectsArgs::default()).await,
            ResourceUri::Worktrees(project) => {
                self.worktrees(WorktreesArgs {
                    project: Some(project),
                    ..WorktreesArgs::default()
                })
                .await
            }
            ResourceUri::Sessions => self.sessions(SessionsArgs::default()).await,
            ResourceUri::Session(session) => self.session(SessionArgs { session }).await,
            ResourceUri::Transcript(session) => {
                self.session_transcript(SessionTranscriptArgs {
                    session,
                    ..SessionTranscriptArgs::default()
                })
                .await
            }
        }
    }

    fn limits(&self) -> &crate::options::Limits {
        self.backend.limits()
    }

    async fn status(&self) -> Result<String, ToolError> {
        let status = self.client().await?.daemon_status().await?;
        to_text(&StatusView::from(status))
    }

    async fn harnesses(&self) -> Result<String, ToolError> {
        let harnesses = self.client().await?.list_harnesses().await?;
        to_text(&crate::format::harness_views(harnesses))
    }

    async fn projects(&self, args: ProjectsArgs) -> Result<String, ToolError> {
        let request = page(args.limit, args.cursor, self.limits());
        let listing = self.client().await?.list_projects(request).await?;
        to_text(&PageView::map(listing, ProjectView::from))
    }

    async fn project_add(&self, args: ProjectAddArgs) -> Result<String, ToolError> {
        let source = project_source(args.path.as_deref(), args.url.as_deref())?;
        let meta = meta(args.idempotency_key)?;
        let body = RequestBody::AddProject {
            name: opt_text(args.name).map(Into::into),
            source,
            default_branch: opt_text(args.default_branch).map(Into::into),
            // A tool call waits for the mirror, so the caller can use the
            // project it gets back.
            background: false,
            seed_from: None,
        };
        let client = self.client().await?;
        match mutate(&client, meta, body).await? {
            ResponseBody::Project(project) => to_text(&ProjectView::from(project)),
            // A daemon from before scanning became on-demand also reports
            // what it found; that is not part of this tool's reply.
            ResponseBody::ProjectAdded(added) => to_text(&ProjectView::from(added.project)),
            other => Err(unexpected("add_project", &other)),
        }
    }

    async fn worktree_scan(&self, args: WorktreeScanArgs) -> Result<String, ToolError> {
        let project = parse_id::<ProjectId>("project", "prj", &args.project)?;
        let found = self.client().await?.discover_worktrees(project).await?;
        to_text(&ScanView::new(found))
    }

    async fn worktree_attach(&self, args: WorktreeAttachArgs) -> Result<String, ToolError> {
        let project = parse_id::<ProjectId>("project", "prj", &args.project)?;
        let all = args.all.unwrap_or(false);
        if args.paths.is_empty() && !all {
            return Err(ToolError::invalid(
                "give `paths` (absolute paths from fleet_worktree_scan) and/or `all`: true",
            ));
        }
        if args.paths.len() > ATTACH_PATHS_MAX {
            return Err(ToolError::invalid(format!(
                "`paths` lists at most {ATTACH_PATHS_MAX} worktrees; use `all`: true to take everything a scan finds"
            )));
        }
        let mut wanted = Vec::with_capacity(args.paths.len());
        for path in &args.paths {
            #[cfg(windows)]
            if !std::path::Path::new(path).is_absolute() {
                return Err(ToolError::invalid("`paths` must be an absolute path"));
            }
            #[cfg(windows)]
            wanted.push(std::path::PathBuf::from(path));
            #[cfg(not(windows))]
            wanted.push(absolute_path("paths", path)?);
        }
        let client = self.client().await?;
        if all {
            // A fresh scan, now: what is attached is what exists.
            let found = client.discover_worktrees(project).await?;
            wanted.extend(
                found
                    .into_iter()
                    .filter(is_attachable)
                    .map(|candidate| candidate.path),
            );
        }
        let mut seen = std::collections::HashSet::new();
        wanted.retain(|path| seen.insert(path.clone()));
        let results = client.attach_worktrees(project, wanted).await?;
        let mut view = AttachView::new(results);
        add_worktree_group_labels(&client, &mut view.worktrees).await;
        to_text(&view)
    }

    async fn worktrees(&self, args: WorktreesArgs) -> Result<String, ToolError> {
        let project = parse_opt_id::<ProjectId>("project", "prj", args.project.as_deref())?;
        let request = page(args.limit, args.cursor, self.limits());
        let client = self.client().await?;
        let listing = client.list_worktrees(project, request).await?;
        let items = worktree_views(&client, listing.items).await;
        to_text(&PageView {
            items,
            next_cursor: listing.next,
        })
    }

    async fn worktree_groups(&self, args: WorktreeGroupsArgs) -> Result<String, ToolError> {
        let project = parse_id::<ProjectId>("project", "prj", &args.project)?;
        let groups = self.client().await?.list_worktree_groups(project).await?;
        let views: Vec<_> = groups.into_iter().map(WorktreeGroupView::from).collect();
        to_text(&views)
    }

    async fn worktree_create(&self, args: WorktreeCreateArgs) -> Result<String, ToolError> {
        let project = parse_id::<ProjectId>("project", "prj", &args.project)?;
        let slug = parse_worktree_slug(args.slug)?;
        let meta = meta(args.idempotency_key)?;
        let wait = args.wait.unwrap_or(true);
        let budget = wait_budget(args.timeout_s.or(Some(60)), self.limits());
        let (client, _lease) = self.watching(wait, budget).await?;
        // Subscribe first: the checkout can finish before the create returns.
        let mut sub = if wait {
            Some(
                client
                    .subscribe(
                        SubscriptionFilter {
                            projects: vec![project],
                            topics: Topics {
                                sessions: false,
                                projects: false,
                                worktrees: true,
                                session_rows: false,
                            },
                            ..SubscriptionFilter::default()
                        },
                        None,
                    )
                    .await?,
            )
        } else {
            None
        };
        let body = RequestBody::CreateWorktree {
            project,
            slug,
            base_ref: opt_text(args.base_ref).map(Into::into),
            branch: opt_text(args.branch).map(Into::into),
            group: args.group,
        };
        let entry = match mutate(&client, meta, body).await? {
            ResponseBody::Worktree(entry) => entry,
            other => return Err(unexpected("create_worktree", &other)),
        };
        let mut worktree = entry.worktree.clone();
        let mut note = None;
        if let (Some(sub), WorktreeState::Creating { .. }) = (sub.as_mut(), &worktree.state) {
            let deadline = Instant::now() + budget;
            match settle_worktree(&client, sub, &worktree.id, project, deadline).await? {
                Some(settled) => worktree = settled,
                None => {
                    note = Some(
                        "still being created; check state with fleet_worktrees before using it",
                    );
                }
            }
        }
        if let WorktreeState::Failed { reason } = &worktree.state {
            return Err(ToolError::failed(format!(
                "worktree creation failed: {}",
                truncate(reason, 500).0
            )));
        }
        // Keep the status the create answered with if the state did not move.
        let mut view = if worktree == entry.worktree {
            WorktreeView::from(entry)
        } else {
            WorktreeView::from(fleet_protocol::WorktreeEntry {
                worktree,
                status: None,
                pull_request: None,
                diff_provenance: None,
            })
        };
        add_worktree_group_labels(&client, std::slice::from_mut(&mut view)).await;
        to_text(&WorktreeCreated {
            worktree: view,
            note,
        })
    }

    async fn worktree_recycle(&self, args: WorktreeRecycleArgs) -> Result<String, ToolError> {
        let id = parse_id::<WorktreeId>("worktree", "wt", &args.worktree)?;
        let meta = meta(args.idempotency_key)?;
        let client = self.client().await?;
        let body = RequestBody::RecycleWorktree {
            id,
            recyclable: !args.undo.unwrap_or(false),
            force: args.force.unwrap_or(false),
        };
        match mutate(&client, meta, body).await? {
            ResponseBody::Worktree(entry) => {
                let mut view = WorktreeView::from(entry);
                add_worktree_group_labels(&client, std::slice::from_mut(&mut view)).await;
                to_text(&view)
            }
            other => Err(unexpected("recycle_worktree", &other)),
        }
    }

    async fn worktree_reuse(&self, args: WorktreeReuseArgs) -> Result<String, ToolError> {
        let project = parse_id::<ProjectId>("project", "prj", &args.project)?;
        let worktree = parse_opt_id::<WorktreeId>("worktree", "wt", args.worktree.as_deref())?;
        let create_if_none = args.create_if_none.unwrap_or(worktree.is_none());
        let meta = meta(args.idempotency_key)?;
        let client = self.client().await?;
        let body = RequestBody::ReuseWorktree {
            project,
            worktree,
            base_ref: opt_text(args.base_ref).map(Into::into),
            branch: opt_text(args.branch).map(Into::into),
            label: opt_text(args.label),
            create_if_none,
            force: args.force.unwrap_or(false),
        };
        let entry = match mutate(&client, meta, body).await? {
            ResponseBody::Worktree(entry) => entry,
            other => return Err(unexpected("reuse_worktree", &other)),
        };
        let note = entry
            .worktree
            .created_by
            .as_ref()
            .and_then(|creation| creation.reused_from.as_ref())
            .map_or_else(
                || "created a new worktree because no recyclable checkout was available".into(),
                |old| format!("reused the checkout from worktree {old}; the returned worktree has a new id"),
            );
        let mut worktree = WorktreeView::from(entry);
        add_worktree_group_labels(&client, std::slice::from_mut(&mut worktree)).await;
        to_text(&WorktreeReused { worktree, note })
    }

    async fn worktree_hints(&self, args: WorktreeHintsArgs) -> Result<String, ToolError> {
        let project = parse_opt_id::<ProjectId>("project", "prj", args.project.as_deref())?;
        let client = self.client().await?;
        match client
            .request(RequestBody::WorktreeHints { project })
            .await?
        {
            ResponseBody::WorktreeHints(mut hints) => {
                // An agent's context is not the place for 8 MiB of paths.
                const DEFAULT_LIMIT: usize = 200;
                const MAX_LIMIT: usize = 2_000;
                let limit = args
                    .limit
                    .map_or(DEFAULT_LIMIT, |n| usize::try_from(n).unwrap_or(MAX_LIMIT))
                    .clamp(1, MAX_LIMIT);
                let truncated = hints.worktrees.len() > limit;
                hints.worktrees.truncate(limit);
                hints.complete &= !truncated;
                let mut value = serde_json::to_value(&hints)
                    .map_err(|e| ToolError::failed(format!("encoding hints: {e}")))?;
                if truncated && let Some(object) = value.as_object_mut() {
                    object.insert("truncated".into(), serde_json::Value::Bool(true));
                }
                to_text(&value)
            }
            other => Err(unexpected("worktree_hints", &other)),
        }
    }

    async fn worktree_get_base(&self, args: WorktreeGetBaseArgs) -> Result<String, ToolError> {
        let id = parse_id::<WorktreeId>("worktree", "wt", &args.worktree)?;
        to_text(&self.client().await?.get_worktree_base(id).await?)
    }

    async fn worktree_set_base(&self, args: WorktreeSetBaseArgs) -> Result<String, ToolError> {
        let id = parse_id::<WorktreeId>("worktree", "wt", &args.worktree)?;
        let branch = match (args.base_branch, args.clear.unwrap_or(false)) {
            (Some(branch), false) if !branch.trim().is_empty() => Some(branch.into()),
            (None, true) => None,
            _ => {
                return Err(ToolError::invalid(
                    "provide a nonempty base_branch or clear=true, not both",
                ));
            }
        };
        to_text(&self.client().await?.set_worktree_base(id, branch).await?)
    }

    async fn worktree_label(&self, args: WorktreeLabelArgs) -> Result<String, ToolError> {
        let id = parse_id::<WorktreeId>("worktree", "wt", &args.worktree)?;
        let meta = meta(args.idempotency_key)?;
        // Exactly one of the two: a label to set, or `clear`. Empty text is a
        // mistake here (it would silently clear), so it is refused.
        let label = match (args.label, args.clear.unwrap_or(false)) {
            (Some(text), false) if !text.trim().is_empty() => Change::Set(text),
            (None, true) => Change::Reset,
            _ => {
                return Err(ToolError::invalid(
                    "give either `label` (non-empty text) or `clear`: true, not both",
                ));
            }
        };
        let client = self.client().await?;
        match mutate(
            &client,
            meta,
            RequestBody::UpdateWorktree {
                id,
                label,
                pinned: None,
            },
        )
        .await?
        {
            ResponseBody::Worktree(entry) => {
                let mut view = WorktreeView::from(entry);
                add_worktree_group_labels(&client, std::slice::from_mut(&mut view)).await;
                to_text(&view)
            }
            other => Err(unexpected("update_worktree", &other)),
        }
    }

    async fn worktree_group(&self, args: WorktreeGroupArgs) -> Result<String, ToolError> {
        let id = parse_id::<WorktreeId>("worktree", "wt", &args.worktree)?;
        let group = match (args.group, args.clear) {
            (Some(_), Some(true)) => {
                return Err(ToolError::invalid(
                    "give either a nonblank `group` or `clear`: true, not both",
                ));
            }
            (Some(group), _) if !group.trim().is_empty() => Some(group),
            (None, Some(true)) => None,
            _ => {
                return Err(ToolError::invalid(
                    "give either a nonblank `group` or `clear`: true",
                ));
            }
        };
        let client = self.client().await?;
        let entry = client.set_worktree_group(id, group, None).await?;
        let mut view = WorktreeView::from(entry);
        add_worktree_group_labels(&client, std::slice::from_mut(&mut view)).await;
        to_text(&view)
    }

    async fn worktree_group_update(
        &self,
        args: WorktreeGroupUpdateArgs,
    ) -> Result<String, ToolError> {
        let project = parse_id::<ProjectId>("project", "prj", &args.project)?;
        let group = non_empty("group", args.group)?;
        let color = args
            .color
            .map(|color| {
                GroupColor::from_str(&color)
                    .map_err(|error| ToolError::invalid(format!("`color` {error}")))
            })
            .transpose()?;
        let client = self.client().await?;
        let updated = client
            .update_worktree_group(UpdateWorktreeGroup {
                project,
                group,
                label: args.label,
                color,
                retain: args.retain,
            })
            .await?;
        let worktrees = client
            .list_worktree_groups(project)
            .await
            .ok()
            .and_then(|groups| {
                groups
                    .into_iter()
                    .find(|entry| entry.group.id == updated.id)
                    .map(|entry| entry.worktrees)
            });
        to_text(&WorktreeGroupView::new(&updated, worktrees))
    }

    async fn worktree_group_remove(
        &self,
        args: WorktreeGroupRemoveArgs,
    ) -> Result<String, ToolError> {
        let project = parse_id::<ProjectId>("project", "prj", &args.project)?;
        let group = non_empty("group", args.group)?;
        self.client()
            .await?
            .remove_worktree_group(project, group, args.ungroup.unwrap_or(false))
            .await?;
        ack(None, None)
    }

    async fn worktree_group_move(&self, args: WorktreeGroupMoveArgs) -> Result<String, ToolError> {
        let project = parse_id::<ProjectId>("project", "prj", &args.project)?;
        let group = non_empty("group", args.group)?;
        let (anchor_text, place) = match (args.before, args.after) {
            (Some(before), None) if !before.trim().is_empty() => (before, Place::Before),
            (None, Some(after)) if !after.trim().is_empty() => (after, Place::After),
            _ => {
                return Err(ToolError::invalid(
                    "give exactly one nonblank `before` or `after` anchor",
                ));
            }
        };
        let client = self.client().await?;
        let groups = client.list_worktree_groups(project).await?;
        let moving = group_in_project(&groups, &group).ok_or_else(|| {
            ToolError::invalid("`group` must be an existing group id or label in this project")
        })?;
        let anchor = group_anchor(&client, project, &groups, &anchor_text).await?;
        client.move_worktree_group(moving, anchor, place).await?;
        ack(None, None)
    }

    async fn worktree_remove(&self, args: WorktreeRemoveArgs) -> Result<String, ToolError> {
        let id = parse_id::<WorktreeId>("worktree", "wt", &args.worktree)?;
        let mut meta = meta(args.idempotency_key)?;
        meta.include_removal_warning = true;
        let client = self.client().await?;
        let body = RequestBody::RemoveWorktree {
            id,
            force: args.force.unwrap_or(false),
        };
        match mutate(&client, meta, body).await? {
            ResponseBody::Ok => ack(
                None,
                Some("removal accepted; the checkout is deleted in the background"),
            ),
            ResponseBody::RemovalWarning(text) => ack(None, Some(&text)),
            other => Err(unexpected("remove_worktree", &other)),
        }
    }

    async fn sessions(&self, args: SessionsArgs) -> Result<String, ToolError> {
        let client = self.client().await?;
        let interrupted_cause = args.interrupted_cause.map(Into::into);
        let interrupted = args.interrupted.unwrap_or(false) || interrupted_cause.is_some();
        if interrupted
            && !client
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::SESSIONS_INTERRUPTED)
        {
            return Err(ToolError::failed(
                "this older fleetd does not track interrupted sessions; it works after the person restarts Fleet",
            ));
        }
        let filter = SessionFilter {
            pinned: false,
            project: parse_opt_id("project", "prj", args.project.as_deref())?,
            worktree: parse_opt_id("worktree", "wt", args.worktree.as_deref())?,
            harness: args.harness.map(Into::into),
            states: args.states.into_iter().map(Into::into).collect(),
            parent: parse_opt_id("parent", "ses", args.parent.as_deref())?,
            root: None,
            title_contains: opt_text(args.title_contains),
            top_level: args.top_level.unwrap_or(false),
            include_hidden: args.include_hidden.unwrap_or(false),
            interrupted,
            interrupted_cause,
        };
        let request = page(args.limit, args.cursor, self.limits());
        let listing = client.list_sessions(filter, request).await?;
        to_text(&PageView::map(listing, SessionView::from))
    }

    async fn session(&self, args: SessionArgs) -> Result<String, ToolError> {
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let client = self.client().await?;
        // One read gives the row and what is pending: an approval, or
        // questions, which an agent may also ask while it keeps working
        // (async), so they are listed whatever the state says.
        let (detail, real) = client.get_session_detail_or_row(id).await?;
        let awaiting = matches!(detail.session.state, SessionState::AwaitingApproval { .. });
        let pending = if real {
            detail.pending_approvals
        } else if awaiting {
            // An older daemon: rebuilt from the journal, as before.
            pending_approvals(&client, id).await?
        } else {
            Vec::new()
        };
        let mut view = SessionView::from(detail.session);
        view.stale_legacy_owner = detail.stale_legacy_owner;
        view.dispatch_blocked = detail.dispatch_blocked;
        view.dispatch_unconfirmed = detail.dispatch_unconfirmed;
        match client
            .session_usage(id, fleet_protocol::PageRequest::default())
            .await
        {
            Ok(usage) => view.usage = Some(Box::new(usage)),
            Err(fleet_client::ClientError::Unsupported { .. }) => {}
            Err(error) => return Err(error.into()),
        }
        let preview = self.limits().max_preview_chars;
        view.pending_approvals = pending
            .iter()
            .map(|r| crate::format::ApprovalView::new(r, preview))
            .collect();
        to_text(&view)
    }

    async fn session_usage(&self, args: SessionUsageArgs) -> Result<String, ToolError> {
        let session = parse_id::<SessionId>("session", "ses", &args.session)?;
        let usage = self
            .client()
            .await?
            .session_usage(
                session,
                fleet_protocol::PageRequest {
                    after: args.cursor,
                    limit: args.limit.unwrap_or(100),
                },
            )
            .await?;
        to_text(&usage)
    }

    async fn session_create(&self, args: SessionCreateArgs) -> Result<String, ToolError> {
        let worktree = parse_opt_id::<WorktreeId>("worktree", "wt", args.worktree.as_deref())?;
        let cwd = opt_text(args.cwd);
        let cwd = match (&worktree, cwd) {
            (Some(_), Some(_)) => {
                return Err(ToolError::invalid(
                    "give either `worktree` or `cwd`, not both",
                ));
            }
            (None, None) => {
                return Err(ToolError::invalid(
                    "give `worktree` (a wt_… id from fleet_worktrees) or an absolute `cwd`",
                ));
            }
            (None, Some(cwd)) => Some(absolute_path("cwd", &cwd)?),
            (Some(_), None) => None,
        };
        let mut meta = meta(args.idempotency_key)?;
        let has_select = args.select.is_some();
        let params = CreateSession {
            select: fleet_core::capabilities::HarnessSelection::from_parts(
                args.select
                    .map(|choice| fleet_core::capabilities::SelectChoice {
                        id: choice.id,
                        value: choice.value,
                    }),
                args.disable_native_subagents,
            )
            .map_err(ToolError::invalid)?,
            labels: fleet_core::session_labels::SessionLabels::default(),
            harness: HarnessRef {
                kind: args
                    .harness
                    .unwrap_or(crate::params::HarnessArg::Claude)
                    .into(),
                agent: opt_text(args.agent).map(Into::into),
            },
            worktree,
            cwd,
            model: opt_text(args.model).map(Into::into),
            reasoning_effort: opt_text(args.effort).map(Into::into),
            speed: args.speed.map(Into::into),
            permission_mode: args.permission_mode.map(Into::into),
            endpoint: None,
            title: opt_text(args.title).map(Into::into),
            no_endpoint: false,
            plugins: args
                .plugins
                .map(|names| names.into_iter().map(Into::into).collect()),
            mcp_servers: None,
            disabled_skills: Vec::new(),
            initial_prompt: opt_text(args.prompt).map(TurnInput::text),
        };
        let has_prompt = params.initial_prompt.is_some();
        if has_prompt && has_select {
            return Err(ToolError::invalid("Use select without a prompt."));
        }
        meta.include_initial_turn = has_prompt;
        let client = self.client().await?;
        let response = mutate(&client, meta, RequestBody::CreateSession(params)).await?;
        let (session, initial_turn) = match response {
            ResponseBody::SessionCreated(receipt) => (receipt.session, receipt.initial_turn),
            ResponseBody::Session(session) => (session, None),
            other => return Err(unexpected("create_session", &other)),
        };
        let mut value = serde_json::to_value(SessionView::from(session))
            .map_err(|e| ToolError::failed(e.to_string()))?;
        if has_prompt {
            let status = match initial_turn {
                Some(Ok(turn)) => {
                    value["initial_turn"] = turn.to_string().into();
                    value["next"] =
                        "first turn started; call fleet_session_wait to get the reply".into();
                    "started"
                }
                Some(Err(error)) => {
                    value["initial_turn_error"] = serde_json::to_value(error)
                        .map_err(|e| ToolError::failed(e.to_string()))?;
                    "error"
                }
                None => "unknown",
            };
            value["initial_turn_status"] = status.into();
        }
        to_text(&value)
    }

    async fn session_send(&self, args: SessionSendArgs) -> Result<String, ToolError> {
        let session = parse_id::<SessionId>("session", "ses", &args.session)?;
        let attachments = attachment_paths(args.attachments.as_deref().unwrap_or_default())?;
        let text = if attachments.is_empty() {
            non_empty("text", args.text)?
        } else {
            args.text
        };
        let mut meta = meta(args.idempotency_key)?;
        meta.next_turn = args.next_turn.unwrap_or(false);
        let wait = args.wait.unwrap_or(false);
        let budget = wait_budget(args.timeout_s, self.limits());
        let (client, _lease) = self.watching(wait, budget).await?;
        // Subscribe before sending: the turn's first events must not be missed.
        let sub = if wait {
            Some(client.subscribe(session_filter(session), None).await?)
        } else {
            None
        };
        let submission = client
            .submit_turn(
                session,
                TurnInput::text(text).with_attachments(attachments),
                fleet_protocol::request::SendOptions {
                    if_state: args
                        .if_state
                        .map(|states| states.into_iter().map(Into::into).collect()),
                    steer: args.steer.unwrap_or(false),
                },
                args.if_busy.map(Into::into).unwrap_or_default(),
                meta,
                None,
            )
            .await?;
        let turn = match submission {
            TurnSubmission::Started(turn) => turn,
            TurnSubmission::Replayed(turn, state) => {
                let mut watch = TurnWatch::new(session, Some(turn));
                let ended = matches!(state, fleet_protocol::response::TurnReplay::Ended { .. });
                if watch.replay(state, wait) {
                    if ended
                        && wait
                        && let Ok(Some(text)) = last_reply(&client, session, Some(turn)).await
                    {
                        watch.set_reply(text);
                    }
                    return to_text(&watch.view(self.limits()));
                }
                turn
            }
            TurnSubmission::Held(turn) => {
                return to_text(&serde_json::json!({
                    "session": session,
                    "turn": turn,
                    "status": "held",
                    "message": fleet_protocol::response::HELD_TURN_MESSAGE,
                }));
            }
            TurnSubmission::Queued {
                turn,
                queue_position,
            } => {
                return to_text(&serde_json::json!({
                    "session": session,
                    "turn": turn,
                    "status": "queued",
                    "queue_position": queue_position,
                    "next": "the send starts when a slot is free; do not send it again",
                }));
            }
        };
        match sub {
            Some(sub) => {
                let mut watch = TurnWatch::new(session, Some(turn)).through_restart();
                if args.steer.unwrap_or(false) {
                    // This approval may predate the subscription. Keep the
                    // subscription for anything that happens after the read.
                    let pending = retry_busy(Instant::now() + budget, || {
                        pending_approvals(&client, session)
                    })
                    .await?
                    .into_iter()
                    .filter(|request| request.turn == turn && request.subject.blocks_turn())
                    .collect::<Vec<_>>();
                    if !pending.is_empty() {
                        watch.set_pending(pending);
                        return to_text(&watch.view(self.limits()));
                    }
                }
                let view = await_turn(&client, sub, watch, budget, self.limits()).await?;
                to_text(&view)
            }
            None => to_text(&StartedView {
                session: session.to_string(),
                turn: turn.to_string(),
                status: if args.steer.unwrap_or(false) {
                    "accepted"
                } else {
                    "started"
                },
                next: "call fleet_session_wait to get the reply",
            }),
        }
    }

    async fn session_steer(&self, args: SessionSteerArgs) -> Result<String, ToolError> {
        let session = parse_id::<SessionId>("session", "ses", &args.session)?;
        let text = non_empty("text", args.text)?;
        let meta = meta(args.idempotency_key)?;
        let client = self.client().await?;
        let body = RequestBody::Steer {
            session,
            input: TurnInput::text(text),
            source_label: None,
        };
        match mutate(&client, meta, body).await? {
            ResponseBody::Ok => ack(Some(&session.to_string()), None),
            other => Err(unexpected("steer", &other)),
        }
    }

    async fn session_wait(&self, args: SessionWaitArgs) -> Result<String, ToolError> {
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let budget = wait_budget(args.timeout_s, self.limits());
        let (client, _lease) = self.watching(true, budget).await?;
        self.wait_on(&client, id, budget).await
    }

    /// What `fleet_session_wait` answers for session `id`, on `client` (a
    /// watching connection the caller holds for `budget`).
    async fn wait_on(
        &self,
        client: &Client,
        id: SessionId,
        budget: Duration,
    ) -> Result<String, ToolError> {
        // Live subscription first, then read the state: nothing is missed
        // between the two. Many waits start at once on a shared connection, so
        // a "busy, retry in N ms" answer to the reads is waited out.
        let deadline = Instant::now() + budget;
        let sub = client.subscribe(session_filter(id), None).await?;
        let session = retry_busy(deadline, || client.get_session(id)).await?;
        let limits = self.limits();
        match session.state {
            SessionState::Running { turn } => {
                let watch = TurnWatch::new(id, Some(turn));
                to_text(&await_turn(client, sub, watch, budget, limits).await?)
            }
            SessionState::Starting => {
                // Resumed with a message: its turn. Resumed with nothing to
                // run (or a kept plan to review): idle, as when it was idle.
                let watch = TurnWatch::new(id, None).ending_when_idle();
                let mut view = await_turn(client, sub, watch, budget, limits).await?;
                if view.status == "idle"
                    && let Some(text) =
                        retry_busy(deadline, || last_reply(client, id, None)).await?
                {
                    let (reply, truncated) = truncate(&text, limits.max_reply_chars);
                    view.reply = Some(reply);
                    view.reply_truncated = truncated;
                }
                to_text(&view)
            }
            SessionState::AwaitingApproval { turn } => {
                drop(sub);
                let mut watch = TurnWatch::new(id, Some(turn));
                watch.set_pending(retry_busy(deadline, || pending_approvals(client, id)).await?);
                to_text(&watch.view(limits))
            }
            ref settled => {
                drop(sub);
                let mut watch = TurnWatch::new(id, None);
                let ended = session
                    .last_turn
                    .as_ref()
                    .and_then(|last| outcome_parts(&last.outcome).map(|parts| (last.turn, parts)));
                if ended.is_none()
                    && let Some(text) =
                        retry_busy(deadline, || last_reply(client, id, None)).await?
                {
                    watch.set_reply(text);
                }
                let mut view = watch.view(limits);
                view.status = match settled {
                    SessionState::Idle => "idle",
                    other => crate::format::session_state(other),
                };
                view.next = None;
                if let Some((turn, (name, reason, retryable))) = ended {
                    view.status = name;
                    view.turn = Some(turn.to_string());
                    view.detail = reason.map(|r| match retryable {
                        Some(true) => format!("{} (retryable)", truncate(&r, 500).0),
                        _ => truncate(&r, 500).0,
                    });
                }
                to_text(&view)
            }
        }
    }

    async fn session_transcript(&self, args: SessionTranscriptArgs) -> Result<String, ToolError> {
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let limits = self.limits();
        let count = args
            .limit
            .unwrap_or(TRANSCRIPT_DEFAULT)
            .clamp(1, TRANSCRIPT_MAX);
        let before = args.before.filter(|b| !b.is_empty());
        let requested = args
            .max_chars
            .unwrap_or(limits.max_item_chars)
            .clamp(100, limits.max_item_chars_cap);
        let listing = self
            .client()
            .await?
            .transcript_before(id, before, count)
            .await?;
        // A full page must fit the budget: shrink per-item text, never drop items.
        let per_item = (limits.transcript_budget / listing.items.len().max(1)).max(100);
        let max_chars = requested.min(per_item);
        to_text(&TranscriptView {
            session: id.to_string(),
            items: listing
                .items
                .iter()
                .map(|item| ItemView::new(item, max_chars))
                .collect(),
            older_cursor: listing.next,
        })
    }

    async fn session_interrupt(&self, args: SessionScopedArgs) -> Result<String, ToolError> {
        let session = parse_id::<SessionId>("session", "ses", &args.session)?;
        let meta = meta(args.idempotency_key)?;
        let client = self.client().await?;
        let body = RequestBody::Interrupt {
            session,
            scope: args.scope.map(Into::into).unwrap_or_default(),
        };
        match mutate(&client, meta, body).await? {
            ResponseBody::Ok => ack(Some(&session.to_string()), None),
            other => Err(unexpected("interrupt", &other)),
        }
    }

    async fn session_stop(&self, args: SessionScopedArgs) -> Result<String, ToolError> {
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let mut meta = meta(args.idempotency_key)?;
        meta.deadline_ms = Some(25_000);
        let client = self.client().await?;
        let body = RequestBody::StopSession {
            id,
            scope: args.scope.map(Into::into).unwrap_or_default(),
        };
        match mutate(&client, meta, body).await? {
            ResponseBody::Ok => ack(Some(&id.to_string()), None),
            other => Err(unexpected("stop_session", &other)),
        }
    }

    async fn session_resume(&self, args: SessionScopedArgs) -> Result<String, ToolError> {
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let meta = meta(args.idempotency_key)?;
        let client = self.client().await?;
        let body = RequestBody::ResumeSession {
            id,
            scope: args.scope.map(Into::into).unwrap_or_default(),
        };
        match mutate(&client, meta, body).await? {
            ResponseBody::Resumed(outcome) => to_text(&ResumedView::from(outcome)),
            other => Err(unexpected("resume_session", &other)),
        }
    }

    async fn sessions_resume_interrupted(
        &self,
        args: SessionsResumeInterruptedArgs,
    ) -> Result<String, ToolError> {
        let all = args.all.unwrap_or(false);
        let sessions = match (args.sessions, all) {
            (Some(ids), false) if !ids.is_empty() => Some(
                ids.into_iter()
                    .map(|id| parse_id::<SessionId>("session", "ses", &id))
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            (None, true) => None,
            _ => {
                return Err(ToolError::invalid(
                    "give exactly one of `sessions` (a non-empty list) or `all=true`",
                ));
            }
        };

        let client = self.client().await?;
        if !client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSIONS_INTERRUPTED)
        {
            return Err(ToolError::failed(
                "this older fleetd does not track interrupted sessions; it works after the person restarts Fleet",
            ));
        }
        let outcome = client
            .resume_interrupted(
                sessions,
                args.continue_turns.unwrap_or(true),
                args.cause.map(Into::into),
            )
            .await?;
        to_text(&InterruptedResumeView::from(outcome))
    }

    async fn session_fork(&self, args: SessionForkArgs) -> Result<String, ToolError> {
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let client = self.client().await?;
        match mutate(
            &client,
            RequestMeta::default(),
            RequestBody::ForkSession { id },
        )
        .await?
        {
            ResponseBody::Session(session) => to_text(&SessionView::from(session)),
            other => Err(unexpected("fork_session", &other)),
        }
    }

    async fn session_compact(&self, args: SessionCompactArgs) -> Result<String, ToolError> {
        #[derive(serde::Serialize)]
        struct Compacting {
            session: SessionId,
            turn: fleet_core::TurnId,
            queued: bool,
            /// Only when true: the caller is the session's own agent.
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            own_session: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            warning: Option<&'static str>,
        }
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let client = self.client().await?;
        match mutate(
            &client,
            RequestMeta::default(),
            RequestBody::CompactSession {
                id,
                instructions: args.instructions,
                confirm: args.confirm,
                observe: false,
            },
        )
        .await?
        {
            ResponseBody::CompactStarted {
                turn,
                queued,
                own_session,
            } => to_text(&Compacting {
                session: id,
                turn,
                queued,
                own_session,
                // Review finding (Opus F8): a wait from the caller's own
                // turn would never end.
                warning: (queued && own_session).then_some(
                    "this is your own session's compaction: it starts only when your current turn ends; do not wait for it (fleet_session_wait) from this turn",
                ),
            }),
            ResponseBody::CompactThread(result) => to_text(&result),
            other => Err(unexpected("compact_session", &other)),
        }
    }

    async fn session_set(&self, mut args: SessionSetArgs) -> Result<String, ToolError> {
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let meta = meta(args.idempotency_key.take())?;
        if let Some(revision) = args.reaffirm_model_choice {
            if args.model.is_some()
                || args.effort.is_some()
                || args.speed.is_some()
                || args.permission_mode.is_some()
                || args.harness.is_some()
                || args.agent.is_some()
                || args.force.is_some()
                || args.stop_tasks.is_some()
                || args.cancel_handoff
            {
                return Err(ToolError::invalid(
                    "use reaffirm_model_choice without other settings",
                ));
            }
            let revision =
                parse_id::<fleet_core::RequestId>("model choice revision", "req", &revision)?;
            let client = self.client().await?;
            return match mutate(
                &client,
                meta,
                RequestBody::ReaffirmModelChoice { id, revision },
            )
            .await?
            {
                ResponseBody::Session(session) => to_text(&SessionView::from(session)),
                other => Err(unexpected("reaffirm_model_choice", &other)),
            };
        }
        // `default` (or an empty string) goes back to the default.
        let setting = |value: Option<String>| {
            opt_text(value).map_or(Change::Keep, |v| {
                if v.eq_ignore_ascii_case("default") {
                    Change::Reset
                } else {
                    Change::Set(v.into())
                }
            })
        };
        // Checked before a blank or null value reads as "keep":
        // `cancel_handoff` takes no `model` or `effort` field at all.
        if args.cancel_handoff && (args.model.is_some() || args.effort.is_some()) {
            return Err(ToolError::invalid("`cancel_handoff` goes alone"));
        }
        let (model, reasoning_effort) = (
            setting(args.model.take().flatten()),
            setting(args.effort.take().flatten()),
        );
        let permission_mode = args.permission_mode.map(PermissionMode::from);
        let speed = args.speed.map(Into::into);
        if args.harness.is_some() || args.cancel_handoff {
            return self
                .session_handoff(id, meta, &args, model, reasoning_effort)
                .await;
        }
        if args.agent.is_some() || args.force.is_some() || args.stop_tasks.is_some() {
            return Err(ToolError::invalid(
                "`agent`, `force` and `stop_tasks` go with `harness`",
            ));
        }
        if model.is_keep()
            && reasoning_effort.is_keep()
            && permission_mode.is_none()
            && speed.is_none()
        {
            return Err(ToolError::invalid(
                "give `model`, `effort`, `speed` or `permission_mode` (or several)",
            ));
        }
        let client = self.client().await?;
        if permission_mode.is_some()
            && !client
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::SESSION_SETTINGS_PERMISSION_MODE)
        {
            // An older daemon would ignore the field and answer success.
            return Err(ToolError::failed(
                "this older daemon cannot change a session's permission mode; it works after the person restarts Fleet",
            ));
        }
        let body = RequestBody::UpdateSessionSettings {
            id,
            model,
            reasoning_effort,
            permission_mode,
            speed,
            handoff: None,
        };
        match mutate(&client, meta, body).await? {
            ResponseBody::Session(session) => {
                let mut value = serde_json::to_value(SessionView::from(session))
                    .map_err(|e| ToolError::failed(e.to_string()))?;
                if let Some(object) = value.as_object_mut() {
                    object.insert(
                        "next".into(),
                        if permission_mode.is_some() {
                            "stored; a permission mode is applied at once when the agent can switch in place (otherwise before its next turn), a model, effort or speed before its next turn"
                        } else {
                            "stored; the agent switches before its next turn (a running turn is not touched)"
                        }
                        .into(),
                    );
                }
                to_text(&value)
            }
            other => Err(unexpected("update_session_settings", &other)),
        }
    }

    /// `fleet_session_set` with `harness` or `cancel_handoff`.
    async fn session_handoff(
        &self,
        id: SessionId,
        meta: RequestMeta,
        args: &SessionSetArgs,
        model: Change<compact_str::CompactString>,
        reasoning_effort: Change<compact_str::CompactString>,
    ) -> Result<String, ToolError> {
        if args.speed.is_some() || args.permission_mode.is_some() {
            return Err(ToolError::invalid(
                "`harness` and `cancel_handoff` do not go with `speed` or `permission_mode`; change those in another call",
            ));
        }
        let change = match (args.harness, args.cancel_handoff) {
            (Some(_), true) => {
                return Err(ToolError::invalid(
                    "give `harness` or `cancel_handoff`, not both",
                ));
            }
            (Some(kind), false) => {
                let kind: fleet_core::model::HarnessKind = kind.into();
                let agent = opt_text(args.agent.clone());
                // An agent names an ACP agent; on another family it would
                // make a different harness than the one named.
                if agent.is_some()
                    && !matches!(
                        kind,
                        fleet_core::model::HarnessKind::Acp | fleet_core::model::HarnessKind::Fake
                    )
                {
                    return Err(ToolError::invalid("`agent` goes only with harness `acp`"));
                }
                let force = args.force.unwrap_or(false);
                // Only the tasks the caller named (the wire's `covers`). A
                // force always sends its list, empty without `stop_tasks`: a
                // daemon from before this rule takes the running tasks for a
                // missing list.
                let covers = match &args.stop_tasks {
                    None => force.then(Vec::new),
                    Some(_) if !force => {
                        return Err(ToolError::invalid(
                            "`stop_tasks` goes only with `force: true`",
                        ));
                    }
                    Some(tokens) => Some(
                        tokens
                            .iter()
                            .map(|t| {
                                t.parse::<fleet_core::ItemId>().map_err(|_| {
                                    ToolError::invalid(format!(
                                        "`stop_tasks`: {t:?} is not a task token (item_…)"
                                    ))
                                })
                            })
                            .collect::<Result<Vec<_>, _>>()?,
                    ),
                };
                fleet_protocol::HandoffChange::Queue {
                    harness: fleet_core::model::HarnessRef {
                        kind,
                        agent: agent.map(Into::into),
                    },
                    force,
                    covers,
                }
            }
            (None, _) => {
                if !(model.is_keep() && reasoning_effort.is_keep())
                    || args.agent.is_some()
                    || args.force.is_some()
                    || args.stop_tasks.is_some()
                {
                    return Err(ToolError::invalid("`cancel_handoff` goes alone"));
                }
                fleet_protocol::HandoffChange::Cancel
            }
        };
        let client = self.client().await?;
        if !client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSION_HANDOFF)
        {
            // An older daemon would ignore the field and apply the model to
            // the current harness.
            return Err(ToolError::failed(
                "this older daemon cannot change a session's harness; it works after the person restarts Fleet",
            ));
        }
        let body = RequestBody::UpdateSessionSettings {
            id,
            model,
            reasoning_effort,
            permission_mode: None,
            speed: None,
            handoff: Some(change),
        };
        match mutate(&client, meta, body).await? {
            ResponseBody::Session(session) => {
                let pending = session.handoff.as_ref().and_then(|h| h.pending.clone());
                // From what the daemon returned: a pick of the current harness
                // cancels (no pending record), and then nothing stops.
                let stopping: Vec<String> = fleet_core::handoff::stopped_by(&session)
                    .map(fleet_core::background::BackgroundTask::stop_label)
                    .collect();
                let mut value = serde_json::to_value(SessionView::from(session))
                    .map_err(|e| ToolError::failed(e.to_string()))?;
                // Never a task's description in a handoff's result (it can
                // hold a command line with credentials).
                if let Some(tasks) = value.get_mut("background").and_then(|v| v.as_array_mut()) {
                    for task in tasks {
                        if let Some(task) = task.as_object_mut() {
                            task.remove("description");
                        }
                    }
                }
                if let Some(object) = value.as_object_mut() {
                    object.insert(
                        "next".into(),
                        match &pending {
                            Some(p) => format!(
                                "handoff queued: the next message (not a scheduled message, a report, or a message from a phone or Slack) parks this agent and hands the session to {} with selected recent history. A conditional message applies the change when nothing stands in its way; otherwise it runs on the present agent and the change waits",
                                fleet_core::handoff::harness_name(&p.harness)
                            ),
                            None => "no handoff pending; the session stays on its harness".into(),
                        }
                        .into(),
                    );
                    if !stopping.is_empty() {
                        object.insert("stops_background_work".into(), stopping.into());
                    }
                }
                to_text(&value)
            }
            other => Err(unexpected("update_session_settings", &other)),
        }
    }

    async fn session_endpoint(&self, args: SessionEndpointArgs) -> Result<String, ToolError> {
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let meta = meta(args.idempotency_key)?;
        let client = self.client().await?;
        if !client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSION_ENDPOINT)
        {
            return Err(ToolError::failed(
                "this older daemon cannot change a session's auth; it works after the person restarts Fleet",
            ));
        }
        let endpoint = match args.endpoint {
            Some(text) => {
                let text = non_empty("endpoint", text)?;
                let by_id = text.parse::<fleet_core::EndpointId>().ok();
                let profile = client
                    .list_endpoints()
                    .await?
                    .into_iter()
                    .find(|info| Some(info.profile.id) == by_id || info.profile.name == text)
                    .ok_or_else(|| {
                        ToolError::invalid(format!(
                            "no endpoint profile named or numbered `{}`; use an existing profile name/id, or null for native sign-in",
                            crate::format::clip(&text, 80)
                        ))
                    })?;
                Some(profile.profile.id)
            }
            None => None,
        };
        match mutate(
            &client,
            meta,
            RequestBody::UpdateSessionEndpoint { id, endpoint },
        )
        .await?
        {
            ResponseBody::Session(session) => to_text(&SessionView::from(session)),
            other => Err(unexpected("update_session_endpoint", &other)),
        }
    }

    async fn scheduling_client(&self) -> Result<Client, ToolError> {
        let client = self.client().await?;
        if !client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SCHEDULED_SENDS)
        {
            return Err(ToolError::failed(
                "this older fleetd cannot schedule sends; it works after the person restarts Fleet",
            ));
        }
        Ok(client)
    }

    async fn schedule_send(&self, args: ScheduleSendArgs) -> Result<String, ToolError> {
        let session = parse_id::<SessionId>("session", "ses", &args.session)?;
        let due_at = due_at(args.at.as_deref(), args.in_s)?
            .ok_or_else(|| ToolError::invalid("give `at` or `in_s`"))?;
        let attachments = attachment_paths(args.attachments.as_deref().unwrap_or_default())?;
        let text = if attachments.is_empty() {
            non_empty("text", args.text)?
        } else {
            args.text
        };
        let client = self.scheduling_client().await?;
        let body = RequestBody::ScheduleSend {
            session,
            input: TurnInput::text(text).with_attachments(attachments),
            options: fleet_protocol::request::SendOptions {
                if_state: args
                    .if_state
                    .map(|states| states.into_iter().map(Into::into).collect()),
                steer: args.steer.unwrap_or(false),
            },
            due_at,
            every_s: args.every_s,
        };
        match mutate(&client, RequestMeta::default(), body).await? {
            ResponseBody::ScheduledSend(send) => to_text(&*send),
            other => Err(unexpected("schedule_send", &other)),
        }
    }

    async fn scheduled_sends(&self, args: ScheduledSendsArgs) -> Result<String, ToolError> {
        let session = args
            .session
            .as_deref()
            .map(|s| parse_id::<SessionId>("session", "ses", s))
            .transpose()?;
        let states = if args.all.unwrap_or(false) {
            Vec::new()
        } else {
            vec![
                fleet_core::scheduled::ScheduledState::Pending,
                fleet_core::scheduled::ScheduledState::Sending,
            ]
        };
        let page = page(args.limit, args.cursor, self.limits());
        let client = self.scheduling_client().await?;
        let found = client.list_scheduled_sends(session, states, page).await?;
        to_text(&PageView::map(found, |send| send))
    }

    async fn scheduled_send(&self, args: ScheduledIdArgs) -> Result<String, ToolError> {
        let id = parse_id::<fleet_core::ScheduledSendId>("scheduled send", "sch", &args.id)?;
        let client = self.scheduling_client().await?;
        to_text(&client.get_scheduled_send(id).await?)
    }

    async fn scheduled_update(&self, args: ScheduledUpdateArgs) -> Result<String, ToolError> {
        let id = parse_id::<fleet_core::ScheduledSendId>("scheduled send", "sch", &args.id)?;
        let due_at = due_at(args.at.as_deref(), args.in_s)?;
        if due_at.is_none() && args.text.is_none() {
            return Err(ToolError::invalid("give `at`, `in_s` or `text`"));
        }
        let client = self.scheduling_client().await?;
        let body = RequestBody::UpdateScheduledSend {
            id,
            due_at,
            text: args.text,
            expected_revision: args.expected_revision,
        };
        match mutate(&client, RequestMeta::default(), body).await? {
            ResponseBody::ScheduledSend(send) => to_text(&*send),
            other => Err(unexpected("update_scheduled_send", &other)),
        }
    }

    async fn scheduled_cancel(&self, args: ScheduledCancelArgs) -> Result<String, ToolError> {
        let id = parse_id::<fleet_core::ScheduledSendId>("scheduled send", "sch", &args.id)?;
        let client = self.scheduling_client().await?;
        match mutate(
            &client,
            RequestMeta::default(),
            RequestBody::CancelScheduledSend { id },
        )
        .await?
        {
            ResponseBody::ScheduledSend(send) => to_text(&*send),
            other => Err(unexpected("cancel_scheduled_send", &other)),
        }
    }

    async fn session_park(&self, args: SessionParkArgs) -> Result<String, ToolError> {
        let id = parse_id::<SessionId>("session", "ses", &args.session)?;
        let meta = meta(args.idempotency_key)?;
        let client = self.client().await?;
        match mutate(&client, meta, RequestBody::ParkSession { id }).await? {
            ResponseBody::Ok => ack(Some(&id.to_string()), None),
            other => Err(unexpected("park_session", &other)),
        }
    }

    async fn session_answer(&self, args: SessionAnswerArgs) -> Result<String, ToolError> {
        let session = parse_id::<SessionId>("session", "ses", &args.session)?;
        let request = parse_id::<fleet_core::RequestId>("request", "req", &args.request)?;
        let meta_value = meta(args.idempotency_key.clone())?;
        let wait = args.wait.unwrap_or(false);
        let budget = wait_budget(args.timeout_s, self.limits());
        let (client, _lease) = self.watching(wait, budget).await?;
        if !client.can_answer_questions() {
            return Err(ToolError::invalid(
                "this older fleetd cannot take answers to questions; it works after the person \
                 restarts Fleet. Until then, answer in words with fleet_session_approve and `answer`",
            ));
        }
        let pending = pending_approvals(&client, session).await?;
        let found = pending.iter().find(|r| r.id == request).ok_or_else(|| {
            ToolError::invalid(format!(
                "no pending request `{request}` for this session (already answered?); check fleet_session"
            ))
        })?;
        let asked_wait = wait;
        let Some((_, questions)) = found.subject.questions() else {
            return Err(ToolError::invalid(
                "this request asks for a permission, not answers: use fleet_session_approve",
            ));
        };
        let answers = answers_of(
            questions,
            args.answers.unwrap_or_default(),
            args.dismiss.unwrap_or(false),
        )?;
        let decision = Decision::Answers { answers };
        // Nothing follows answers that send nothing (a dismissal): say how
        // the session is now instead of waiting for a turn.
        let settled_wait = asked_wait && starts_nothing(found, &decision);
        let sub = if asked_wait && !settled_wait {
            Some(client.subscribe(session_filter(session), None).await?)
        } else {
            None
        };
        let body = RequestBody::RespondApproval {
            session,
            request,
            decision,
        };
        match mutate(&client, meta_value, body).await? {
            ResponseBody::Ok => {}
            other => return Err(unexpected("respond_approval", &other)),
        }
        self.after_answer(&client, session, sub, settled_wait, budget)
            .await
    }

    async fn session_approve(&self, args: SessionApproveArgs) -> Result<String, ToolError> {
        let session = parse_id::<SessionId>("session", "ses", &args.session)?;
        let request = parse_id::<fleet_core::RequestId>("request", "req", &args.request)?;
        let meta_value = meta(args.idempotency_key.clone())?;
        let wait = args.wait.unwrap_or(false);
        let budget = wait_budget(args.timeout_s, self.limits());
        let (client, _lease) = self.watching(wait, budget).await?;
        let decision = resolve_decision(&client, session, request, &args).await?;
        // Nothing follows an answer that starts no turn (keeping a plan
        // without a message, a dismissal): say how the session is now
        // instead of waiting for one.
        let settled_wait = wait
            && pending_approvals(&client, session)
                .await?
                .iter()
                .find(|r| r.id == request)
                .is_some_and(|found| starts_nothing(found, &decision));
        let sub = if wait && !settled_wait {
            Some(client.subscribe(session_filter(session), None).await?)
        } else {
            None
        };
        let body = RequestBody::RespondApproval {
            session,
            request,
            decision,
        };
        match mutate(&client, meta_value, body).await? {
            ResponseBody::Ok => {}
            other => return Err(unexpected("respond_approval", &other)),
        }
        self.after_answer(&client, session, sub, settled_wait, budget)
            .await
    }

    /// The result of an answer: the turn it started, followed on `sub`; or,
    /// for one that starts nothing (`settled`) with a wait asked for, what
    /// `fleet_session_wait` says of the session now; else a bare ack.
    async fn after_answer(
        &self,
        client: &Client,
        session: SessionId,
        sub: Option<fleet_client::Subscription>,
        settled: bool,
        budget: Duration,
    ) -> Result<String, ToolError> {
        match sub {
            Some(sub) => {
                let watch = TurnWatch::new(session, None).through_restart();
                to_text(&await_turn(client, sub, watch, budget, self.limits()).await?)
            }
            None if settled => self.wait_on(client, session, budget).await,
            None => ack(
                Some(&session.to_string()),
                Some("answered; use fleet_session_wait to follow the turn"),
            ),
        }
    }
}

/// Whether answering `request` with `decision` starts nothing for the agent:
/// a request that blocks no turn (a proposed plan, async questions) answered
/// without a message to send. Keeping a plan without feedback, dismissing
/// one, and dismissing async questions settle them and nothing more;
/// implementing, feedback and given answers start (or steer) a turn.
fn starts_nothing(request: &ApprovalRequest, decision: &Decision) -> bool {
    use fleet_core::plan::{self, PlanAnswer};
    if request.subject.blocks_turn() {
        return false;
    }
    if request.subject.plan().is_some() {
        return !matches!(
            plan::read(decision),
            PlanAnswer::Implement | PlanAnswer::KeepPlanning { feedback: Some(_) }
        );
    }
    match decision {
        Decision::Cancelled => true,
        Decision::Answers { answers } => !answers
            .iter()
            .any(|a| matches!(a.reply, fleet_core::question::Reply::Given { .. })),
        // Free text or an option on async questions is read as an answer.
        Decision::Selected { .. } | Decision::Answered { .. } => false,
    }
}

/// Waits for a worktree to leave `Creating`; `None` on timeout.
async fn settle_worktree(
    client: &Client,
    sub: &mut fleet_client::Subscription,
    id: &WorktreeId,
    project: ProjectId,
    deadline: Instant,
) -> Result<Option<fleet_core::model::Worktree>, ToolError> {
    loop {
        match timeout_at(deadline, sub.next()).await {
            Err(_) => return Ok(None),
            Ok(None) => {
                return Err(ToolError::failed(
                    "lost the connection to fleetd while the worktree was being created; \
                     check fleet_worktrees before retrying",
                ));
            }
            Ok(Some(SubscriptionItem::Event(envelope))) => {
                if let EventBody::WorktreeUpserted(w) = envelope.body
                    && w.id == *id
                    && !matches!(w.state, WorktreeState::Creating { .. })
                {
                    return Ok(Some(w));
                }
            }
            Ok(Some(SubscriptionItem::SnapshotRequired(_))) => {
                // Events were lost: look the worktree up instead.
                let all = client.all_worktrees(Some(project)).await?;
                if let Some(entry) = all.into_iter().find(|e| e.worktree.id == *id)
                    && !matches!(entry.worktree.state, WorktreeState::Creating { .. })
                {
                    return Ok(Some(entry.worktree));
                }
            }
            Ok(Some(SubscriptionItem::Deltas(_))) => {}
        }
    }
}

/// The answers `given` make for `questions` (see `fleet_session_answer`):
/// one per question, in order, the ones not given skipped.
fn answers_of(
    questions: &[Question],
    given: Vec<AnswerArg>,
    dismiss: bool,
) -> Result<Vec<Answer>, ToolError> {
    if dismiss {
        if !given.is_empty() {
            return Err(ToolError::invalid("give `answers` or `dismiss`, not both"));
        }
        return Ok(question::unanswered(questions, Unanswered::Dismissed));
    }
    let mut out = Vec::with_capacity(given.len());
    for arg in given {
        let q = match (arg.question.as_deref(), questions) {
            (Some(key), _) => question::find(questions, key).ok_or_else(|| {
                ToolError::invalid(format!(
                    "no question `{key}`: name one by number (1-{}) or id",
                    questions.len()
                ))
            })?,
            (None, [only]) => only,
            (None, _) => {
                return Err(ToolError::invalid(
                    "this request has several questions: give `question` in each answer",
                ));
            }
        };
        let mut chosen = Vec::new();
        for key in arg.choose.unwrap_or_default() {
            let label = q.option_label(&key).ok_or_else(|| {
                let options: Vec<String> = q
                    .options()
                    .iter()
                    .enumerate()
                    .map(|(i, o)| format!("{}) {}", i + 1, o.label))
                    .collect();
                ToolError::invalid(format!(
                    "question `{}` has no option `{key}`; options: {}",
                    q.id,
                    if options.is_empty() {
                        "none (answer with `text`)".to_owned()
                    } else {
                        options.join(", ")
                    }
                ))
            })?;
            chosen.push(label.to_owned());
        }
        let text = opt_text(arg.text);
        let reply = if arg.skip.unwrap_or(false) || (chosen.is_empty() && text.is_none()) {
            Reply::skipped()
        } else {
            Reply::Given {
                chosen,
                text,
                notes: opt_text(arg.notes),
            }
        };
        out.push(Answer {
            question: q.id.clone(),
            reply,
        });
    }
    // The daemon checks the rest (an option a single-select question cannot
    // take twice, text a choice does not take, a required question) and says
    // which question it was.
    Ok(out)
}

/// Turns the caller's `option` / `effect` / `answer` into a [`Decision`],
/// looking the request up when the caller named only one half.
async fn resolve_decision(
    client: &Client,
    session: SessionId,
    request: fleet_core::RequestId,
    args: &SessionApproveArgs,
) -> Result<Decision, ToolError> {
    let message = opt_text(args.message.clone());
    let option = opt_text(args.option.clone());
    let effect = args.effect.map(fleet_core::event::DecisionEffect::from);
    match (option, effect, opt_text(args.answer.clone())) {
        (None, None, Some(text)) => Ok(Decision::Answered { text }),
        (_, _, Some(_)) => Err(ToolError::invalid(
            "`answer` is for question-type requests and cannot be combined with `option` or `effect`",
        )),
        (Some(option), Some(effect), None) => Ok(Decision::Selected {
            option: option.into(),
            effect,
            message,
        }),
        (option, effect, None) => {
            let pending = pending_approvals(client, session).await?;
            let found = pending.iter().find(|r| r.id == request).ok_or_else(|| {
                ToolError::invalid(format!(
                    "no pending approval `{request}` found for this session (already answered?). \
                     Check fleet_session; if you know the option, pass both `option` and `effect`."
                ))
            })?;
            choose(found, option.as_deref(), effect, message)
        }
    }
}

fn choose(
    request: &ApprovalRequest,
    option: Option<&str>,
    effect: Option<fleet_core::event::DecisionEffect>,
    message: Option<String>,
) -> Result<Decision, ToolError> {
    let chosen = match (option, effect) {
        (Some(id), _) => request.options.iter().find(|o| o.id == id),
        (None, Some(effect)) => request.options.iter().find(|o| o.effect == effect),
        (None, None) => None,
    };
    let Some(o) = chosen else {
        let options = request
            .options
            .iter()
            .map(|o| format!("`{}` ({:?})", o.id, o.effect))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(ToolError::invalid(format!(
            "give `option` or `effect` matching one of this request's options: {options}"
        )));
    };
    Ok(Decision::Selected {
        option: o.id.clone(),
        effect: o.effect,
        message,
    })
}

fn parse_worktree_slug(raw: Option<String>) -> Result<Option<Slug>, ToolError> {
    opt_text(raw)
        .map(|s| {
            Slug::parse_reason(s.trim())
                .map_err(|reason| ToolError::invalid(format!("invalid `slug`: {reason}")))
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use fleet_core::TurnId;
    use fleet_core::event::{ApprovalOption, ApprovalSubject, DecisionEffect, ToolKind};
    use serde_json::json;

    use super::*;

    #[test]
    fn resume_shows_the_saved_revision_instead_of_reporting_ready() {
        let id = SessionId::new();
        let child = SessionId::new();
        let revision = fleet_core::RequestId::new();
        let candidate =
            json!({"revision": revision, "model": "replacement", "reasoning_effort": null});
        let reply = serde_json::from_value::<fleet_protocol::ResumeOutcome>(json!({
            "session": {
                "id": id, "root": id, "depth": 0, "cwd": ".", "harness": {"kind": "acp"},
                "permission_mode": "ask", "title": "Held", "state": {"state": "parked"},
                "native": {}, "speed": "normal", "tab_order": 0, "created_at": 0, "last_active_at": 0,
                "model_hold": {"reason": "the choice awaits reaffirmation"}
            },
            "model_choice_state": "orphaned",
            "model_choice_candidate": candidate,
            "resumed": [child],
            "model_reaffirm": [{"session": child, "candidate": candidate}],
        })).unwrap();
        let view = json!(ResumedView::from(reply));
        assert_eq!(view["model_choice_candidate"], candidate);
        assert_eq!(
            view["model_reaffirm"],
            json!([{"session": child, "candidate": candidate}])
        );
        assert!(
            view["next"]
                .as_str()
                .unwrap()
                .contains(&format!("reaffirm_model_choice `{revision}`"))
        );
        assert!(view.get("model_confirmation_pending").is_none());
    }

    #[test]
    fn base_tools_have_scoped_management_schemas() {
        let tools = FleetMcp::tool_router().list_all();
        let read = tools
            .iter()
            .find(|tool| tool.name == "fleet_worktree_get_base")
            .expect("management base read");
        assert_eq!(
            read.annotations.as_ref().unwrap().read_only_hint,
            Some(true)
        );
        let write = tools
            .iter()
            .find(|tool| tool.name == "fleet_worktree_set_base")
            .expect("management base write");
        assert_eq!(
            write.annotations.as_ref().unwrap().read_only_hint,
            Some(false)
        );
        let props = write.input_schema["properties"].as_object().unwrap();
        assert!(props.contains_key("base_branch"));
        assert!(props.contains_key("clear"));
        assert!(!props.contains_key("session"));
    }

    fn request() -> ApprovalRequest {
        ApprovalRequest {
            id: fleet_core::RequestId::new(),
            turn: TurnId::new(),
            item: None,
            subject: ApprovalSubject::Tool {
                name: "Bash".into(),
                tool_kind: ToolKind::Execute,
                title: "ls".into(),
                input: serde_json::Value::Null,
            },
            options: vec![
                ApprovalOption {
                    id: "allow".into(),
                    label: "Allow".into(),
                    effect: DecisionEffect::AllowOnce,
                },
                ApprovalOption {
                    id: "deny".into(),
                    label: "Deny".into(),
                    effect: DecisionEffect::DenyOnce,
                },
            ],
        }
    }

    #[test]
    fn choose_by_option_id_takes_its_effect() {
        let d = choose(&request(), Some("deny"), None, Some("no".into())).unwrap();
        assert_eq!(
            d,
            Decision::Selected {
                option: "deny".into(),
                effect: DecisionEffect::DenyOnce,
                message: Some("no".into())
            }
        );
    }

    #[test]
    fn choose_by_effect_takes_the_first_matching_option() {
        let d = choose(&request(), None, Some(DecisionEffect::AllowOnce), None).unwrap();
        assert!(matches!(d, Decision::Selected { option, .. } if option == "allow"));
    }

    #[test]
    fn choose_lists_valid_options_on_a_miss() {
        let err = choose(&request(), Some("nope"), None, None).unwrap_err();
        let m = err.message();
        assert!(m.contains("`allow`") && m.contains("`deny`"), "{m}");
        assert!(choose(&request(), None, None, None).is_err());
    }

    #[test]
    fn unexpected_responses_name_the_variant_only() {
        let e = unexpected("ping", &ResponseBody::Pong);
        assert_eq!(e.message(), "unexpected daemon response to ping: Pong");
    }

    #[test]
    fn replies_mark_errors() {
        let ok = reply(Ok("{}".into()));
        assert_eq!(ok.is_error, Some(false));
        let err = reply(Err(ToolError::invalid("x")));
        assert_eq!(err.is_error, Some(true));
    }

    #[test]
    fn send_priority_conflict_reports_holder_and_retry_delay() {
        let mut error =
            fleet_protocol::ProtoError::conflict("input was not sent").retry_after_ms(1_000);
        error.holder = Some(fleet_protocol::error::RetryHolder::Person);
        let result = reply(Err(ToolError::from(fleet_client::ClientError::Daemon(
            error,
        ))));
        assert_eq!(result.is_error, Some(true));
        let content = serde_json::to_value(result.content).unwrap();
        let error: serde_json::Value =
            serde_json::from_str(content[0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(error["code"], "conflict");
        assert_eq!(error["holder"], "person");
        assert_eq!(error["retry_after_ms"], 1_000);
    }

    fn questions() -> Vec<Question> {
        serde_json::from_value(serde_json::json!([
            {"id": "planet", "prompt": "Which planet?", "input": {"kind": "choice",
             "options": [{"label": "Venus"}, {"label": "Mercury"}]}},
            {"id": "colors", "prompt": "Colors?", "input": {"kind": "choice",
             "options": [{"label": "Red"}, {"label": "Blue"}], "multi_select": true, "other": true}},
            {"id": "name", "prompt": "Name?", "input": {"kind": "text"}}
        ]))
        .unwrap()
    }

    #[test]
    fn answers_are_built_per_question_by_number_or_id() {
        let qs = questions();
        let arg = |question: Option<&str>, choose: &[&str], text: Option<&str>| AnswerArg {
            question: question.map(str::to_owned),
            choose: Some(choose.iter().map(|s| (*s).to_owned()).collect()),
            text: text.map(str::to_owned),
            notes: None,
            skip: None,
        };
        let out = answers_of(
            &qs,
            vec![
                arg(Some("2"), &["blue", "1"], None),
                arg(Some("planet"), &["Mercury"], None),
                arg(Some("3"), &[], Some("Sam")),
            ],
            false,
        )
        .unwrap();
        assert_eq!(out[0].question, "colors");
        assert_eq!(
            out[0].reply,
            Reply::chosen(vec!["Blue".into(), "Red".into()])
        );
        assert_eq!(out[1].reply, Reply::chosen(vec!["Mercury".into()]));
        assert_eq!(out[2].reply, Reply::text("Sam"));
        assert!(answers_of(&qs, vec![arg(None, &["1"], None)], false).is_err());
        assert!(answers_of(&qs, vec![arg(Some("9"), &[], None)], false).is_err());
        assert!(answers_of(&qs, vec![arg(Some("1"), &["Pluto"], None)], false).is_err());
        assert!(answers_of(&qs, vec![arg(Some("1"), &[], Some("x"))], true).is_err());
        assert_eq!(answers_of(&qs, Vec::new(), true).unwrap().len(), 3);
        assert_eq!(
            answers_of(&qs[..1], vec![arg(None, &["2"], None)], false)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn parse_worktree_slug_reports_reason() {
        let syntax_err = parse_worktree_slug(Some("BAD".into())).unwrap_err();
        assert!(
            syntax_err.message().contains("1-64 chars"),
            "{}",
            syntax_err.message()
        );

        #[cfg(windows)]
        {
            let err = parse_worktree_slug(Some("aux".into())).unwrap_err();
            assert!(
                err.message().contains("Windows reserved device name"),
                "{}",
                err.message()
            );
        }
        #[cfg(not(windows))]
        {
            assert_eq!(
                parse_worktree_slug(Some("aux".into()))
                    .unwrap()
                    .as_ref()
                    .map(Slug::as_str),
                Some("aux")
            );
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_worktree_attach_refuses_relative_and_passes_raw_absolute() {
        let tmp = tempfile::tempdir().unwrap();
        let opt = crate::McpOptions::stdio(fleet_client::Paths::new(tmp.path())).without_spawn();
        let (mcp, id) = (FleetMcp::new(opt), ProjectId::new().to_string());
        let (a, b) = ([r"rel\sec"], [r"C:\good", r"\\192.0.2.1\s\sec"]);
        for (ps, rel) in [(a.as_slice(), true), (b.as_slice(), false)] {
            let a = serde_json::from_value(serde_json::json!({"project": &id, "paths": ps}));
            let e = mcp.worktree_attach(a.unwrap()).await.unwrap_err();
            let m = e.message();
            assert!(m.contains("absolute") == rel && !m.contains("sec") && !m.contains("UNC"));
        }
    }
}
