//! Live-daemon work that is not the main pump: opening a session for viewing,
//! paging older history, listing closed tabs and running the user's actions.
//! Each runs as its own tokio task with a clone of the `Client`, so a slow
//! request never delays the subscription pump.

use std::sync::Arc;
use std::time::Duration;

use fleet_client::{
    AddProject, Client, ClientError, CreateWorktree, OpenOptions, UpdateWorktreeGroup,
};
use fleet_core::attachment::AttachmentRequest;
use fleet_core::event::{ContentBlock, TurnInput};
use fleet_core::{ProjectId, SessionId, WorktreeId};
use fleet_protocol::request::{ExtensionAction, RunExtension};
use fleet_protocol::response::ExtensionOutcome;
use fleet_protocol::{
    CreateSession, ErrorCode, EventBody, RequestBody, ResponseBody, SessionFilter, StopScope,
};
use futures::FutureExt as _;

use super::error::explain;
use super::reads::{List, Reads};
use super::{
    Action, FailureTarget, Mailbox, NewSession, NewSessionRoute, SelectSource, Update, Wanted,
};
use crate::model::attachments::{Source, TrayItem};
use crate::model::{HarnessCatalog, PluginTarget, ProjectInput, SessionRow};
use crate::transcript::TranscriptUpdate;

/// Newest items fetched when a session is opened (the protocol caps it at 500).
pub(super) const OPEN_TAIL: u32 = 200;
/// Items fetched per scroll-up page.
pub(crate) const OLDER_PAGE: u32 = 200;
/// Deliveries moved to the mailbox per append.
const BURST: usize = 256;
/// Longest wait for `open_session` before the open is reported as failed (the
/// UI has its own, later, backstop).
const OPEN_TIMEOUT: Duration = Duration::from_secs(15);
/// Longest wait for a panel. The daemon ends each read after five seconds.
const PANEL_TIMEOUT: Duration = Duration::from_secs(6);

fn send(mailbox: &Mailbox, target: Wanted, update: TranscriptUpdate) {
    mailbox.push(Update::Transcript {
        session: target.session,
        serial: target.serial,
        update,
    });
}

/// Opens the wanted session and forwards its subscription until the stream
/// ends or the task is aborted.
pub(super) async fn open(client: Client, mailbox: Arc<Mailbox>, target: Wanted) {
    let id = target.session;
    // Deltas for the streaming rows, and the session's skills and commands
    // (its composer's `/` menu) both ride the one subscription.
    let options = OpenOptions {
        include_deltas: true,
        include_commands: true,
    };
    let opened = match tokio::time::timeout(
        OPEN_TIMEOUT,
        client.open_session_with(id, OPEN_TAIL, options),
    )
    .await
    {
        Ok(Ok(opened)) => opened,
        Ok(Err(error)) => {
            let why = explain(&error, &mailbox);
            send(&mailbox, target, TranscriptUpdate::Failed(why));
            return;
        }
        Err(_) => {
            send(
                &mailbox,
                target,
                TranscriptUpdate::Failed("fleetd did not answer in time".to_owned()),
            );
            return;
        }
    };
    let mut opened = opened;
    let commands = opened.take_commands();
    let approvals = opened.take_approvals();
    let plan = opened.take_plan();
    let (model, mut events) = opened.into_parts();
    send(&mailbox, target, TranscriptUpdate::Opened(Box::new(model)));
    send(&mailbox, target, TranscriptUpdate::Plan(plan));
    if !approvals.is_empty() {
        send(&mailbox, target, TranscriptUpdate::Approvals(approvals));
    }
    if let Some(set) = commands {
        send(&mailbox, target, TranscriptUpdate::Commands(Box::new(set)));
    }
    let mut batch = Vec::with_capacity(BURST);
    while let Some(first) = events.next().await {
        batch.push(first);
        while batch.len() < BURST {
            match events.next().now_or_never() {
                Some(Some(item)) => batch.push(item),
                _ => break,
            }
        }
        send(
            &mailbox,
            target,
            TranscriptUpdate::Items(std::mem::take(&mut batch)),
        );
    }
    send(&mailbox, target, TranscriptUpdate::Closed);
}

/// Fetches the page before `before`. The reply names the cursor it answers
/// and the slot that asked, so the slot can tell a stale reply from its own.
pub(super) async fn load_older(
    client: Client,
    mailbox: Arc<Mailbox>,
    asker: Wanted,
    before: String,
) {
    let update = match client
        .transcript_before(asker.session, Some(before.clone()), OLDER_PAGE)
        .await
    {
        Ok(page) => TranscriptUpdate::Older {
            before,
            items: page.items,
            next: page.next,
        },
        Err(error) => TranscriptUpdate::OlderFailed {
            before,
            error: explain(&error, &mailbox),
        },
    };
    send(&mailbox, asker, update);
}

/// Lists a worktree's closed tabs.
pub(super) async fn closed_tabs(client: Client, mailbox: Arc<Mailbox>, worktree: WorktreeId) {
    let filter = SessionFilter {
        worktree: Some(worktree),
        top_level: true,
        include_hidden: true,
        ..SessionFilter::default()
    };
    match client.all_sessions(filter).await {
        Ok(sessions) => mailbox.push(Update::ClosedTabs {
            worktree,
            sessions: sessions
                .into_iter()
                .filter(|s| s.hidden)
                .map(SessionRow::from)
                .collect(),
        }),
        Err(error) => tracing::debug!(%error, "listing closed tabs failed"),
    }
}

/// What the user was trying to do, for the failure message.
const fn verb(action: &Action) -> &'static str {
    match action {
        Action::CreateSession(_) => "create the session",
        Action::SendTurn { .. } => "send the message",
        Action::Steer { .. } => "steer the session",
        Action::Interrupt { .. } => "interrupt the session",
        Action::Stop { .. } => "stop the session",
        Action::Park(_) => "park the session",
        Action::Resume(_) => "resume the session",
        Action::Fork(_) => "fork the session",
        Action::Rename { .. } => "rename the session",
        Action::SetSessionPinned { pinned: true, .. } => "pin the session",
        Action::SetSessionPinned { pinned: false, .. } => "unpin the session",
        Action::SetWorktreePinned { pinned: true, .. } => "pin the worktree",
        Action::SetWorktreePinned { pinned: false, .. } => "unpin the worktree",
        Action::SetFocus { on: true, .. } => "turn Focus Mode on",
        Action::SetFocus { on: false, .. } => "turn Focus Mode off",
        Action::SetHidden { hidden: true, .. } => "close the tab",
        Action::SetHidden { hidden: false, .. } => "reopen the tab",
        Action::RemoveSession { .. } => "remove the session",
        Action::ReorderTabs { .. } => "reorder the tabs",
        Action::MoveProject { .. } => "move the project",
        Action::MoveWorktree { .. } => "move the worktree",
        Action::SetWorktreeGroup { group: Some(_), .. } => "move the worktree to the group",
        Action::SetWorktreeGroup { group: None, .. } => "remove the worktree from its group",
        Action::UpdateWorktreeGroup { .. } => "change the group",
        Action::RemoveWorktreeGroup { .. } => "ungroup the group",
        Action::MoveWorktreeGroup { .. } => "move the group",
        Action::MoveSession { .. } => "move the session",
        Action::DismissPlan(..) | Action::RespondApproval { .. } => "answer the approval",
        Action::CreateWorktree { .. } => "create the worktree",
        Action::RemoveWorktree { .. } => "remove the worktree",
        Action::RefreshWorktree(_) => "refresh the worktree status",
        Action::AddProject { .. } => "add the project",
        Action::RetryProject(_) => "prepare the project again",
        Action::RemoveProject(_) => "remove the project",
        Action::SetSessionSettings {
            permission_mode: Some(_),
            ..
        } => "change the session's permission mode",
        Action::SetSessionSettings { .. } => "change the session's model, thinking effort or speed",
        Action::QueueHandoff { .. } => "change the session's pending harness handoff",
        Action::AttachWorktree { .. } => "attach the worktree",
        Action::AttachWorktrees { .. } => "attach the worktrees",
        Action::SetWorktreeLabel { .. } => "label the worktree",
        Action::DetachWorktree { .. } => "detach the worktree",
        Action::UpdateSessionPlugins { .. } => "change the session's plugins",
        Action::UpdateProjectPlugins { .. } => "change the project's default plugins",
    }
}

/// Runs one action; a failure becomes an [`Update::ActionFailed`].
pub(super) async fn act(client: Client, mailbox: Arc<Mailbox>, reads: Arc<Reads>, action: Action) {
    let what = verb(&action);
    let target = FailureTarget::of(&action);
    let focus_on = match &action {
        Action::SetFocus {
            session,
            on: true,
            route,
        } => Some((*session, route.clone())),
        _ => None,
    };
    match run(&client, &mailbox, &reads, action).await {
        Ok(()) => {
            if let Some(update) = target.accepted() {
                mailbox.push(update);
            }
        }
        Err(error) => {
            if let Some((session, route)) = focus_on
                && let ClientError::Daemon(refusal) = &error
                && refusal.code == fleet_protocol::ErrorCode::Unsupported
            {
                mailbox.push(Update::FocusRefused {
                    session,
                    reason: refusal.message.clone(),
                    route,
                });
                return;
            }
            if let FailureTarget::CreateSession(worktree) = target
                && super::error::is_worktree_not_ready(&error, worktree)
            {
                mailbox.push(Update::WorktreeNotReady(worktree));
                return;
            }
            if let FailureTarget::CreateSession(worktree) = target
                && super::error::is_worktree_being_removed(&error, worktree)
            {
                mailbox.push(target.refused("This worktree is being removed".to_owned(), true));
                return;
            }
            let precondition = matches!(&error, ClientError::Daemon(error)
                if error.code == fleet_protocol::ErrorCode::Conflict);
            let message = if error.is_disconnected() {
                format!(
                    "Connection to fleetd lost. It is unclear whether it could {what}. Check before you try again."
                )
            } else {
                format!("Could not {what}: {}", explain(&error, &mailbox))
            };
            mailbox.push(target.refused(message, precondition));
        }
    }
}

/// The input for a message: its text (none when empty) and its files. Pasted
/// images are uploaded first (`stage_attachment`); files on disk are named by
/// path for the daemon to copy. A daemon that takes no attachments is not
/// sent anything.
async fn turn_input(
    client: &Client,
    session: SessionId,
    text: String,
    attachments: Vec<TrayItem>,
) -> Result<TurnInput, ClientError> {
    let content = if text.is_empty() {
        Vec::new()
    } else {
        vec![ContentBlock::Text { text }]
    };
    if !attachments.is_empty() && !client.can_attach() {
        return Err(ClientError::Unsupported {
            method: "stage_attachment",
        });
    }
    let mut requests = Vec::with_capacity(attachments.len());
    for item in attachments {
        let request = match item.source {
            Source::Path(path) => AttachmentRequest::new(path),
            Source::Pasted { bytes, staged, .. } => {
                let cached = staged.lock().clone();
                let path = if let Some((owner, path)) = cached
                    && owner == session
                    && !matches!(tokio::fs::try_exists(&path).await, Ok(false))
                {
                    path
                } else {
                    let upload = client
                        .stage_attachment(session, item.name.to_string(), bytes.to_vec())
                        .await?;
                    *staged.lock() = Some((session, upload.path.clone()));
                    upload.path
                };
                AttachmentRequest::new(path).named(item.name.as_str())
            }
        };
        requests.push(request);
    }
    Ok(TurnInput::blocks(content).with_attachments(requests))
}

/// Removes a session: awaits `stop` (its tree's), and only once it succeeded
/// awaits `hide`. Futures do nothing until awaited, so a failed stop never
/// sends the hide. `discard` (its unsent uploads) runs last: a session that
/// stays shown keeps them. Answers its failure when uploads can remain.
async fn stop_then_hide<T, U>(
    stop: impl Future<Output = Result<(), ClientError>>,
    hide: impl Future<Output = Result<T, ClientError>>,
    discard: impl Future<Output = Result<U, ClientError>>,
) -> Result<Option<ClientError>, ClientError> {
    stop.await?;
    hide.await?;
    let failed = discard.await.err();
    // An older daemon removed them at the stop.
    Ok(failed.filter(|error| !matches!(error, ClientError::Unsupported { .. })))
}

impl NewSession {
    pub(crate) fn send_to<T>(
        self,
        source: SelectSource,
        manifest: &fleet_protocol::Manifest,
        send: impl FnOnce(Self) -> T,
    ) -> Option<T> {
        let valid = self
            .select
            .as_ref()
            .is_none_or(|choice| choice.0 == source && HarnessCatalog::supports_select(manifest));
        valid.then(|| send(self))
    }
}

impl From<NewSession> for CreateSession {
    fn from(new: NewSession) -> Self {
        let (endpoint, no_endpoint) = match new.route {
            NewSessionRoute::Default => (None, false),
            NewSessionRoute::Native => (None, true),
            NewSessionRoute::Profile(endpoint) => (Some(endpoint), false),
        };
        Self {
            mcp_servers: None,
            labels: fleet_core::session_labels::SessionLabels::default(),
            select: new
                .select
                .map(|choice| Box::new(fleet_core::capabilities::HarnessSelection::Acp(choice.1))),
            harness: new.harness,
            worktree: Some(new.worktree),
            cwd: None,
            model: new.model,
            reasoning_effort: new.reasoning_effort,
            speed: None,
            permission_mode: new.permission_mode,
            endpoint,
            title: None,
            no_endpoint,
            plugins: None,
            disabled_skills: Vec::new(),
            initial_prompt: None,
        }
    }
}

async fn run(
    client: &Client,
    mailbox: &Mailbox,
    reads: &Reads,
    action: Action,
) -> Result<(), ClientError> {
    match action {
        Action::CreateSession(new) => {
            let session = client.create_session(new.into()).await?;
            mailbox.push(Update::SelectSession(session.id));
        }
        Action::SendTurn {
            session,
            text,
            attachments,
        } => {
            let input = turn_input(client, session, text, attachments).await?;
            client.send_turn(session, input).await?;
        }
        Action::Steer {
            session,
            text,
            attachments,
        } => {
            let input = turn_input(client, session, text, attachments).await?;
            client.steer(session, input).await?;
        }
        Action::Interrupt { session, scope } => client.interrupt_scoped(session, scope).await?,
        Action::Stop { session, scope } => client.stop_session_scoped(session, scope).await?,
        Action::Park(session) => client.park_session(session).await?,
        Action::Resume(session) => {
            client.resume_session(session).await?;
        }
        Action::Fork(session) => {
            let fork = client.fork_session(session).await?;
            mailbox.push(Update::SelectSession(fork.id));
        }
        Action::Rename { session, title } => {
            client
                .update_session(session, Some(title), None, None)
                .await?;
        }
        Action::SetFocus { session, on, .. } => {
            client.set_session_focus(session, on).await?;
        }
        Action::SetHidden { session, hidden } => {
            client
                .update_session(session, None, Some(hidden), None)
                .await?;
        }
        // The row reaches the sidebar by the daemon's upsert event.
        Action::SetSessionPinned { session, pinned } => {
            client.set_session_pinned(session, pinned).await?;
        }
        Action::SetWorktreePinned { worktree, pinned } => {
            client.set_worktree_pinned(worktree, pinned).await?;
        }
        Action::RemoveSession { session } => {
            let failed = Box::pin(stop_then_hide(
                client.stop_session_scoped(session, StopScope::Tree),
                client.update_session(session, None, Some(true), None),
                client.request(fleet_protocol::RequestBody::DiscardStagedUploads { session }),
            ))
            .await?;
            if let Some(error) = failed {
                tracing::warn!(%error, "could not remove a removed session's unsent uploads");
                let stay = "The session was removed. Any unsent files stay for up to a day.";
                mailbox.push(Update::ActionFailed(stay.to_owned()));
            }
        }
        Action::ReorderTabs { worktree, sessions } => {
            client.reorder_tabs(worktree, sessions).await?;
        }
        Action::MoveProject {
            project,
            anchor,
            place,
        } => client.move_project(project, anchor, place).await?,
        Action::MoveWorktree {
            worktree,
            anchor,
            place,
        } => client.move_worktree(worktree, anchor, place).await?,
        Action::MoveSession {
            session,
            anchor,
            place,
        } => client.move_session(session, anchor, place).await?,
        Action::SetWorktreeGroup {
            worktree,
            group,
            position,
        } => {
            client.set_worktree_group(worktree, group, position).await?;
        }
        Action::UpdateWorktreeGroup {
            project,
            group,
            label,
            color,
            retain,
        } => {
            let mut params = UpdateWorktreeGroup::new(project, group.to_string());
            params.label = label;
            params.color = color;
            params.retain = retain;
            client.update_worktree_group(params).await?;
        }
        Action::RemoveWorktreeGroup { project, group } => {
            client
                .remove_worktree_group(project, group.to_string(), true)
                .await?;
        }
        Action::MoveWorktreeGroup {
            group,
            anchor,
            place,
        } => client.move_worktree_group(group, anchor, place).await?,
        Action::DismissPlan(id, request) => client.dismiss_plan(id, request).await?,
        Action::RespondApproval {
            session,
            request,
            decision,
        } => client.respond_approval(session, request, decision).await?,
        Action::CreateWorktree {
            project,
            branch,
            base_ref,
        } => {
            let mut params = CreateWorktree::new(project);
            params.branch = branch;
            params.base_ref = base_ref;
            client.create_worktree(params).await?;
        }
        Action::RemoveWorktree { worktree, force } => {
            if let Some(text) = client.remove_worktree(worktree, force).await? {
                mailbox.push(Update::RemovalWarning(text));
            }
        }
        Action::RefreshWorktree(worktree) => {
            client.refresh_worktree_status(vec![worktree]).await?;
        }
        Action::AddProject { path } => {
            // The project shows up in the sidebar at once, preparing; its
            // mirror is made in the background (an older daemon ignores
            // that and answers when the mirror exists).
            let home = std::env::home_dir();
            let params = match ProjectInput::parse(&path, home.as_deref()) {
                Some(ProjectInput::Remote(url)) => AddProject::remote(url),
                Some(ProjectInput::Local(path)) => AddProject::local(path),
                None => return Ok(()),
            };
            let project = client.add_project(params.in_background()).await?;
            mailbox.push(Update::ProjectAdded {
                source: path,
                result: Ok(project.id),
            });
        }
        Action::RetryProject(project) => {
            client.retry_project(project).await?;
        }
        Action::RemoveProject(project) => client.remove_project(project, false).await?,
        Action::SetSessionSettings {
            session,
            model,
            effort,
            permission_mode,
            speed,
        } => {
            client
                .update_session_settings(session, model, effort, permission_mode, speed)
                .await?;
        }
        Action::QueueHandoff {
            session,
            handoff,
            model,
            effort,
        } => {
            let row = client
                .queue_handoff(session, handoff, model, effort)
                .await?;
            mailbox.push(Update::HandoffSettled {
                session,
                result: Ok(Some(Box::new(row))),
            });
        }
        Action::AttachWorktree { project, path } => {
            client.attach_worktree(project, path, None).await?;
        }
        Action::AttachWorktrees { project, paths } => {
            // One request for the lot (the client splits it if it must); each
            // path is judged on its own, and the answer says which were not.
            let results = client.attach_worktrees(project, paths).await?;
            mailbox.push(Update::Attached { project, results });
        }
        Action::SetWorktreeLabel { worktree, label } => {
            // The new title reaches the page by the upsert event the daemon
            // publishes before it answers; nothing is applied here first.
            client.update_worktree(worktree, label).await?;
        }
        Action::DetachWorktree { worktree, force } => {
            client.detach_worktree(worktree, force).await?;
        }
        Action::UpdateSessionPlugins { session, patch } => {
            update_plugins(
                client,
                mailbox,
                reads,
                PluginTarget::Session(session),
                patch,
            )
            .await?;
        }
        Action::UpdateProjectPlugins { project, patch } => {
            update_plugins(
                client,
                mailbox,
                reads,
                PluginTarget::Project(project),
                patch,
            )
            .await?;
        }
    }
    Ok(())
}

/// Applies a panel toggle or a manager enable through the same reply path.
pub(super) async fn update_plugins(
    client: &Client,
    mailbox: &Mailbox,
    reads: &Reads,
    target: PluginTarget,
    patch: fleet_core::plugins::PluginPatch,
) -> Result<(), ClientError> {
    match target {
        PluginTarget::Session(session) => {
            let info = client.update_session_plugins(session, patch).await?;
            // As the event, which can come later: the page hides a list at once.
            mailbox.push(Update::Event(EventBody::SessionPlugins(info)));
        }
        PluginTarget::Project(project) => {
            let selection = client.update_project_plugins(project, patch).await?;
            // The reply is the selection as stored: the panel takes it at
            // once. Numbered now, it drops every read that started before
            // it arrived and yields to every read that starts after.
            let number = reads.begin(List::ProjectPlugins);
            reads.deliver(
                List::ProjectPlugins,
                number,
                mailbox,
                Update::ProjectPlugins { project, selection },
            );
        }
    }
    Ok(())
}

/// Lists the harnesses with their models and efforts for the pickers.
pub(super) async fn harnesses(client: Client, source: SelectSource, seq: u64) -> Option<Update> {
    match client.list_harnesses().await {
        Ok(list) => {
            let can_update = client.manifest().serves_method("update_session_settings");
            let can_set_mode = client
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::SESSION_SETTINGS_PERMISSION_MODE);
            let can_set_speed = client
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::SESSION_SPEED);
            let can_handoff = client
                .manifest()
                .has_feature(fleet_protocol::handshake::feature::SESSION_HANDOFF);
            let catalog = Box::new(
                HarnessCatalog::from_list(list, can_update)
                    .with_routed_select(source, client.manifest())
                    .with_mode_switching(can_set_mode)
                    .with_speed_selection(can_set_speed)
                    .with_handoff(can_handoff),
            );
            Some(Update::Harnesses(seq, catalog))
        }
        Err(error) => {
            tracing::debug!(%error, "listing harnesses failed");
            Some(Update::HarnessesFailed(seq))
        }
    }
}

/// Reads Claude's setting sources for Settings > Harnesses; a daemon without
/// the `claude.setting_sources` feature is answered locally (nothing sent).
pub(super) async fn setting_sources(client: Client, mailbox: Arc<Mailbox>) -> Option<Update> {
    let supported = client
        .manifest()
        .has_feature(fleet_protocol::handshake::feature::CLAUDE_SETTING_SOURCES);
    let result = if supported {
        client
            .claude_setting_sources()
            .await
            .map(Some)
            .map_err(|e| explain(&e, &mailbox))
    } else {
        Ok(None)
    };
    Some(Update::SettingSources(result))
}

/// Stores Claude's setting sources (`None`: forgets the stored choice).
pub(super) async fn set_setting_sources(
    client: Client,
    mailbox: Arc<Mailbox>,
    id: u64,
    sources: Option<fleet_core::setting_sources::SettingSources>,
) {
    let result = client
        .set_claude_setting_sources(sources)
        .await
        .map_err(|e| explain(&e, &mailbox));
    mailbox.push(Update::SettingSourcesSaved { id, result });
}

/// Reads the agent limits for Settings > Limits; a daemon without the
/// `daemon.limits` feature is answered locally (nothing sent).
pub(super) async fn limits(client: Client, mailbox: Arc<Mailbox>) -> Option<Update> {
    let supported = client
        .manifest()
        .has_feature(fleet_protocol::handshake::feature::DAEMON_LIMITS);
    let result = if supported {
        client
            .limits()
            .await
            .map(Some)
            .map_err(|e| explain(&e, &mailbox))
    } else {
        Ok(None)
    };
    Some(Update::Limits(result))
}

/// Stores one limit's value, or forgets it.
pub(super) async fn set_limit(
    client: Client,
    mailbox: Arc<Mailbox>,
    id: u64,
    setting: fleet_core::limits::LimitSetting,
) {
    let result = client
        .set_limits([setting])
        .await
        .map_err(|e| explain(&e, &mailbox));
    mailbox.push(Update::LimitSaved { id, result });
}

/// Reads what the daemon does at its next start with interrupted sessions;
/// a daemon without the `sessions.interrupted` feature is answered locally
/// (nothing sent), which keeps the sidebar row and the Settings choice away.
pub(super) async fn on_restart(client: Client, mailbox: Arc<Mailbox>) -> Option<Update> {
    let supported = client
        .manifest()
        .has_feature(fleet_protocol::handshake::feature::SESSIONS_INTERRUPTED);
    let result = if supported {
        client
            .on_restart()
            .await
            .map(Some)
            .map_err(|e| explain(&e, &mailbox))
    } else {
        Ok(None)
    };
    Some(Update::OnRestart(result))
}

/// Stores what the daemon does at its next start with interrupted sessions.
pub(super) async fn set_on_restart(
    client: Client,
    mailbox: Arc<Mailbox>,
    choice: fleet_core::model::OnRestart,
) {
    let result = client
        .set_on_restart(Some(choice))
        .await
        .map_err(|e| explain(&e, &mailbox));
    mailbox.push(Update::OnRestartSaved(result));
}

/// Reads whether a usage-limit failure schedules a resume; a daemon without
/// the `scheduled_sends.usage_resume` feature is answered locally (nothing
/// sent), which keeps the Settings choice away.
pub(super) async fn usage_resume(client: Client, mailbox: Arc<Mailbox>) -> Option<Update> {
    let supported = client
        .manifest()
        .has_feature(fleet_protocol::handshake::feature::SCHEDULED_SENDS_USAGE_RESUME);
    let result = if supported {
        client
            .usage_resume()
            .await
            .map(Some)
            .map_err(|e| explain(&e, &mailbox))
    } else {
        Ok(None)
    };
    Some(Update::UsageResume(result))
}

/// Stores whether a usage-limit failure schedules a resume.
pub(super) async fn set_usage_resume(client: Client, mailbox: Arc<Mailbox>, enabled: bool) {
    let result = client
        .set_usage_resume(Some(enabled))
        .await
        .map_err(|e| explain(&e, &mailbox));
    mailbox.push(Update::UsageResumeSaved(result));
}

/// Reads the open (pending and sending) scheduled sends, every page; a
/// daemon without the `scheduled_sends` feature is answered locally (nothing
/// sent), which keeps the Scheduled row and the chips away.
pub(super) async fn scheduled(client: Client, mailbox: Arc<Mailbox>) -> Option<Update> {
    if !client
        .manifest()
        .has_feature(fleet_protocol::handshake::feature::SCHEDULED_SENDS)
    {
        return Some(Update::ScheduledSends(Ok(None)));
    }
    let states = vec![
        fleet_core::scheduled::ScheduledState::Pending,
        fleet_core::scheduled::ScheduledState::Sending,
    ];
    let mut all = Vec::new();
    let mut page = fleet_protocol::PageRequest::default();
    loop {
        match client
            .list_scheduled_sends(None, states.clone(), page.clone())
            .await
        {
            Ok(got) => {
                all.extend(got.items);
                match got.next {
                    Some(next) => page.after = Some(next),
                    None => break,
                }
            }
            Err(e) => return Some(Update::ScheduledSends(Err(explain(&e, &mailbox)))),
        }
    }
    Some(Update::ScheduledSends(Ok(Some(all))))
}

/// Cancels a pending scheduled send; it leaves through its event.
pub(super) async fn cancel_scheduled(
    client: Client,
    mailbox: Arc<Mailbox>,
    id: fleet_core::ScheduledSendId,
) {
    if let Err(e) = client.cancel_scheduled_send(id).await {
        let why = explain(&e, &mailbox);
        mailbox.push(Update::ActionFailed(format!(
            "Could not cancel the scheduled message: {why}"
        )));
    }
}

/// Moves a pending scheduled send and/or replaces its text, if it is still
/// at `revision`; the change arrives as its event, after or before the answer
/// to the dialog that waits for it.
pub(super) async fn update_scheduled(
    client: Client,
    mailbox: Arc<Mailbox>,
    id: fleet_core::ScheduledSendId,
    due_at: Option<fleet_core::Timestamp>,
    text: Option<String>,
    revision: u64,
) {
    let save = client.update_scheduled_send(id, due_at, text, Some(revision));
    let result = save.await.map(drop).map_err(|e| match e {
        // The daemon may have stored it before the connection ended.
        ClientError::Disconnected(_) => "Not confirmed: check the list before saving again".into(),
        e => explain(&e, &mailbox),
    });
    mailbox.push(Update::ScheduledSaved(id, result));
}

/// Resumes interrupted sessions (`None`: all), continuing mid-turn ones. The
/// rows go away through the events; a refusal, or the sessions that failed,
/// is reported on the page.
pub(super) async fn resume_interrupted(
    client: Client,
    mailbox: Arc<Mailbox>,
    sessions: Option<Vec<SessionId>>,
    cause: Option<fleet_core::model::InterruptionCause>,
) {
    let result = client.resume_interrupted(sessions, true, cause).await;
    report_interrupted(&mailbox, "resume", result);
}

/// Clears the interrupted record of sessions (`None`: all).
pub(super) async fn dismiss_interrupted(
    client: Client,
    mailbox: Arc<Mailbox>,
    sessions: Option<Vec<SessionId>>,
    cause: Option<fleet_core::model::InterruptionCause>,
) {
    let result = client.dismiss_interrupted(sessions, cause).await;
    report_interrupted(&mailbox, "dismiss", result);
}

fn report_interrupted(
    mailbox: &Mailbox,
    verb: &str,
    result: Result<fleet_protocol::InterruptedOutcome, ClientError>,
) {
    let (message, queued) = match result {
        Err(error) => (
            Some(format!("Could not {verb}: {}", explain(&error, mailbox))),
            None,
        ),
        Ok(outcome) => (
            interrupted_failures(verb, &outcome.failed),
            (!outcome.queued.is_empty()).then_some(outcome.queued.len()),
        ),
    };
    if let Some(message) = message {
        mailbox.push(Update::ActionFailed(message));
    }
    if let Some(queued) = queued {
        mailbox.push(Update::InterruptedQueued(queued));
    }
}

/// One sentence for the sessions an interrupted-sessions action could not
/// handle, in the daemon's words: the first reason, and how many more.
fn interrupted_failures(verb: &str, failed: &[fleet_protocol::ResumeRefusal]) -> Option<String> {
    let first = failed.first()?;
    Some(match failed.len() {
        1 => format!("Could not {verb} 1 session: {}", first.reason),
        n => format!("Could not {verb} {n} sessions. The first: {}", first.reason),
    })
}

/// Lists the plugin catalog for the panel.
pub(super) async fn plugin_catalog(client: Client, mailbox: Arc<Mailbox>) -> Option<Update> {
    Some(match client.list_plugins().await {
        Ok(catalog) => Update::PluginCatalog(catalog),
        Err(error) => {
            let why = explain(&error, &mailbox);
            Update::ActionFailed(format!("Could not list plugins: {why}"))
        }
    })
}

/// Fetches a session's plugin selection for the panel.
pub(super) async fn session_plugins(client: Client, mailbox: Arc<Mailbox>, session: SessionId) {
    match client.session_plugins(session).await {
        Ok(info) => mailbox.push(Update::SessionPlugins(Box::new(info))),
        Err(error) => {
            let why = explain(&error, &mailbox);
            mailbox.push(Update::ActionFailed(format!(
                "Could not read the session's plugins: {why}"
            )));
        }
    }
}

/// Reads the extension panel of `session`. A lost connection gives no answer:
/// the next one opens the session again, and that reads.
pub(super) async fn panel(
    client: Client,
    session: SessionId,
    tab: Option<String>,
    after: Option<fleet_core::RequestId>,
) -> Option<Update> {
    let body = RunExtension {
        session: Some(session),
        action: ExtensionAction::Panel {
            extension: "checklist".into(),
            tab: tab.clone(),
        },
    };
    let outcome = extension(client, body).await?;
    Some(Update::Panel {
        session,
        tab,
        after,
        outcome,
    })
}

pub(super) async fn extension(client: Client, call: RunExtension) -> Option<ExtensionOutcome> {
    let client = client.with_timeout(Some(PANEL_TIMEOUT));
    let body = RequestBody::RunExtension(call);
    let outcome = match client.request(body).await {
        Ok(ResponseBody::ExtensionOutcome(outcome)) => outcome,
        Err(ClientError::Disconnected(_)) => return None,
        // The daemon takes this app for an agent: no panel, and no failure.
        Err(ClientError::Daemon(error)) if error.code == ErrorCode::Unauthorized => {
            ExtensionOutcome::Refused {
                outside_input: false,
            }
        }
        _ => ExtensionOutcome::Unknown,
    };
    Some(outcome)
}

/// Fetches a project's default plugin selection for the panel.
pub(super) async fn project_plugins(
    client: Client,
    mailbox: Arc<Mailbox>,
    project: ProjectId,
) -> Option<Update> {
    Some(match client.project_plugins(project).await {
        Ok(selection) => Update::ProjectPlugins { project, selection },
        Err(error) => {
            let why = explain(&error, &mailbox);
            Update::ActionFailed(format!(
                "Could not read the project's default plugins: {why}"
            ))
        }
    })
}

/// Scans a project's local repository for existing worktrees. Runs only
/// because the user asked (`Command::DiscoverWorktrees`).
pub(super) async fn scan(client: Client, mailbox: &Mailbox, project: ProjectId, scan: u64) {
    let result = client.discover_worktrees(project).await.map_err(|error| {
        format!(
            "Could not scan the repository: {}",
            explain(&error, mailbox)
        )
    });
    mailbox.push(Update::Scan {
        project,
        scan,
        result,
    });
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use fleet_protocol::ProtoError;

    use super::*;

    /// A step that records its name when it runs (is awaited) and answers
    /// `ok`.
    #[expect(clippy::unused_async, reason = "stands in for an async client call")]
    async fn step(
        log: &RefCell<Vec<&'static str>>,
        name: &'static str,
        ok: bool,
    ) -> Result<(), ClientError> {
        log.borrow_mut().push(name);
        if ok {
            Ok(())
        } else {
            Err(ClientError::Daemon(ProtoError::conflict("refused")))
        }
    }

    #[tokio::test]
    async fn remove_hides_only_after_the_tree_stopped() {
        let log = RefCell::new(Vec::new());
        let discard = step(&log, "discard", false);
        let failed = stop_then_hide(step(&log, "stop", true), step(&log, "hide", true), discard)
            .await
            .expect("a failed discard does not fail the removal");
        assert_eq!(*log.borrow(), ["stop", "hide", "discard"]);
        assert!(failed.is_some(), "the app says that files stay");
        let old = async { Err::<(), _>(ClientError::Unsupported { method: "" }) };
        let failed = stop_then_hide(async { Ok(()) }, async { Ok(()) }, old).await;
        assert!(matches!(failed, Ok(None)), "an older daemon kept no files");
    }

    #[tokio::test]
    async fn a_failed_stop_does_not_hide() {
        let log = RefCell::new(Vec::new());
        let discard = step(&log, "discard", true);
        let result =
            stop_then_hide(step(&log, "stop", false), step(&log, "hide", true), discard).await;
        assert!(result.is_err(), "the stop's failure is the action's");
        assert_eq!(*log.borrow(), ["stop"], "the hide was never sent");
    }

    #[test]
    fn a_failed_remove_is_the_sessions_and_says_what_failed() {
        let session = SessionId::new();
        let action = Action::RemoveSession { session };
        assert_eq!(verb(&action), "remove the session");
        assert!(matches!(
            FailureTarget::of(&action).update("x".to_owned()),
            Update::SessionActionFailed { session: s, .. } if s == session
        ));
    }
}
