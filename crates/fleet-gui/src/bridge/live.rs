//! The real-daemon pump: connect, subscribe, list, poll status, reconnect.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context as _, anyhow};
use fleet_client::{
    Client, ConnectOptions, Connector, Paths, ResumableSubscription, ResumeOptions, SpawnOptions,
    SubscriptionItem,
};
use fleet_protocol::{ClientKind, EventBody, SessionFilter, SubscriptionFilter, Topics};
use futures::FutureExt as _;
use futures::future::OptionFuture;
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};

use super::reads::{List, Reads, ReadsOwner};
use super::resync::{Finish, Resync};
use super::wanted::OpenSlot;
use super::{
    Action, Command, ConnState, DaemonSummary, FailureTarget, Inbox, MAILBOX_CAPACITY, Mailbox,
    Update, Wanted, canopy_ops, endpoint_ops, import, mcp_ops, session as work,
};
use crate::model::{ExpandDefaults, Model, SessionRow, Snapshot};

/// What a request made between connections answers.
const NOT_CONNECTED: &str = "Not connected to fleetd; try again once it reconnects.";

/// Items taken from the subscription per mailbox append.
const BURST: usize = 1024;
/// How often the pump checks the connection and polls `daemon_status`.
const TICK: Duration = Duration::from_millis(500);
/// How often `daemon_status` is polled.
const STATUS_EVERY: Duration = Duration::from_secs(2);
/// Longest wait for one `daemon_status`.
const STATUS_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_BACKOFF: Duration = Duration::from_secs(5);
/// Re-lists after a listing that could not read some project's groups: the
/// waits before each try. Then none until the next re-list for another
/// reason (a reconnect, a gap in the events).
const GROUP_RETRIES: [Duration; 3] = [
    Duration::from_secs(2),
    Duration::from_secs(10),
    Duration::from_secs(60),
];
/// Longest wait for the old daemon's process to exit when restarting it
/// (parking its live sessions comes first).
const RESTART_WAIT: Duration = Duration::from_secs(30);

/// How a connected stretch ended, when it did not fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Exit {
    /// The UI went away.
    UiGone,
    /// The daemon was shut down at the user's request: start the next one.
    Restarted,
}

/// Where to connect.
#[derive(Debug, Clone)]
pub(super) struct Config {
    /// Identity of the calling binary.
    pub(super) build_id: &'static str,
    /// Data root.
    pub(super) paths: Paths,
    /// How to start a daemon when none runs.
    pub(super) spawn: SpawnOptions,
}

/// Runs until the task is aborted (the bridge handle dropped).
pub(super) async fn run(
    config: Config,
    mailbox: Arc<Mailbox>,
    mut inbox: Inbox,
    defaults: ExpandDefaults,
) {
    let mut options = ConnectOptions::new(ClientKind::Gui, "fleet-gui").build_id(config.build_id);
    options
        .features
        .push(fleet_protocol::handshake::feature::SESSION_ACCOUNT_LABELS.into());
    options
        .features
        .push(fleet_protocol::handshake::feature::ITEM_FOCUSED_RESPONSE.into());
    options
        .features
        .push(fleet_protocol::handshake::feature::EXTENSION_PANEL_CHANGED.into());
    let connector = Connector::new(config.paths.clone(), options);
    let mut backoff = Duration::from_millis(250);
    let mut attempt = 0u32;
    let mut was_connected = false;
    let mut restarting = false;
    let mut next_connection = 0;
    loop {
        attempt += 1;
        mailbox.push(Update::Conn(if restarting {
            ConnState::Restarting
        } else if was_connected {
            ConnState::Reconnecting { attempt }
        } else {
            ConnState::Connecting
        }));
        restarting = false;
        let outcome = match connector.connect_or_spawn(&config.spawn).await {
            Ok(client) => {
                tracing::info!(pid = client.daemon().pid, version = %client.daemon().version, "connected to fleetd");
                backoff = Duration::from_millis(250);
                attempt = 0;
                was_connected = true;
                session(client, &mailbox, &mut inbox, defaults, &mut next_connection).await
            }
            Err(error) => Err(anyhow::Error::new(error).context("connect to fleetd")),
        };
        match outcome {
            Ok(Exit::UiGone) => return,
            // The old daemon is gone: the next pass starts the one next to
            // the app, without a backoff.
            Ok(Exit::Restarted) => {
                restarting = true;
                backoff = Duration::from_millis(250);
            }
            Err(error) => {
                let error = format!("{error:#}");
                tracing::warn!(%error, ?backoff, "fleetd connection failed; retrying");
                mailbox.push(Update::Conn(ConnState::Failed { error }));
                sleep(backoff).await;
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
    }
}

/// A running re-list: it builds the model on its own task and is aborted with
/// the connection.
#[derive(Debug, Default)]
struct RelistTask(Option<JoinHandle<anyhow::Result<Model>>>);

impl RelistTask {
    fn start(&mut self, client: Client, defaults: ExpandDefaults) {
        self.0 = Some(tokio::spawn(
            async move { list_model(&client, defaults).await },
        ));
    }
}

impl Drop for RelistTask {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

/// Asks for a re-list over the subscription's current connection, unless one
/// is already running (then it is followed by another). With no connection
/// the resumable subscription will say when to re-list.
fn request_relist(
    sub: &ResumableSubscription,
    resync: &mut Resync,
    task: &mut RelistTask,
    defaults: ExpandDefaults,
) {
    let Some(client) = sub.client() else { return };
    if resync.request() {
        task.start(client.clone(), defaults);
    }
}

pub(super) fn generation(first: u64, swaps: u64) -> u64 {
    first + swaps
}

pub(super) fn next_generation(first: u64, swaps: u64) -> u64 {
    generation(first, swaps) + 1
}

/// One connected stretch. `Ok` = the UI is gone; `Err` = reconnect.
async fn session(
    client: Client,
    mailbox: &Arc<Mailbox>,
    inbox: &mut Inbox,
    defaults: ExpandDefaults,
    next_connection: &mut u64,
) -> anyhow::Result<Exit> {
    let filter = SubscriptionFilter {
        topics: Topics::ALL,
        include_deltas: false,
        // Catalog changes (plugins, endpoints, setting sources, a project's
        // defaults, harness models): the open pages read them again.
        include_catalogs: true,
        ..SubscriptionFilter::default()
    };
    // Subscribe first, then list: nothing between the two can be missed.
    let mut sub = client
        .subscribe_resumable(filter, None, ResumeOptions::default())
        .await
        .context("subscribe")?;
    let first = *next_connection;
    let shown = ConnState::Connected(summary(&client, first));
    let result = pump(&mut sub, first, shown, mailbox, inbox, defaults).await;
    *next_connection = next_generation(first, sub.clients());
    result
}

async fn pump(
    sub: &mut ResumableSubscription,
    first: u64,
    mut shown: ConnState,
    mailbox: &Arc<Mailbox>,
    inbox: &mut Inbox,
    defaults: ExpandDefaults,
) -> anyhow::Result<Exit> {
    mailbox.push(Update::Conn(shown.clone()));

    // The re-list runs on its own task; this loop keeps draining the
    // subscription meanwhile (events are held back until the model lands).
    let mut resync = Resync::new(MAILBOX_CAPACITY);
    let mut relist = RelistTask::default();
    // A re-list due because a project's groups could not be read, and how
    // many of those ran since the last listing that read them all.
    let mut group_retry: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    let mut group_retries = 0;
    request_relist(sub, &mut resync, &mut relist, defaults);

    let mut ticker = interval(TICK);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_status: Option<Instant> = None;
    let mut batch: Vec<Update> = Vec::with_capacity(BURST);
    // The session open for viewing on this connection; aborted with it.
    let mut open = OpenSlot::<()>::default();
    // The reads of the lists the pages show (single-flight, numbered per
    // list); closed with the connection, which aborts what is in flight.
    let reads_owner = ReadsOwner::default();
    let reads = reads_owner.reads();

    loop {
        tokio::select! {
            item = sub.next() => {
                let Some(item) = item else {
                    let why = sub.error().map_or_else(|| "subscription ended".to_owned(), ToString::to_string);
                    return Err(anyhow!(why));
                };
                let mut resync_wanted = absorb(item, &mut batch);
                while !resync_wanted && batch.len() < BURST {
                    match sub.next().now_or_never() {
                        Some(Some(item)) => resync_wanted = absorb(item, &mut batch),
                        _ => break,
                    }
                }
                if !resync.hold(&mut batch) {
                    mailbox.push_batch(&mut batch);
                }
                if resync_wanted {
                    request_relist(sub, &mut resync, &mut relist, defaults);
                }
            }
            Some(joined) = OptionFuture::from(relist.0.as_mut()) => {
                relist.0 = None;
                let model = joined.context("re-list task")??;
                match resync.finish() {
                    Finish::Apply(mut held) => {
                        if let Some(wait) =
                            next_group_retry(model.has_unread_groups(), &mut group_retries)
                        {
                            group_retry = Some(Box::pin(sleep(wait)));
                        }
                        mailbox.push(Update::Model(Box::new(model)));
                        mailbox.push_batch(&mut held);
                    }
                    Finish::Rerun => match sub.client() {
                        Some(client) => {
                            mailbox.push(Update::PanelGap);
                            relist.start(client.clone(), defaults);
                        }
                        // Reconnecting: the subscription asks again once back.
                        None => resync.abandon(),
                    },
                }
            }
            Some(()) = OptionFuture::from(group_retry.as_mut()) => {
                group_retry = None;
                request_relist(sub, &mut resync, &mut relist, defaults);
            }
            _ = ticker.tick() => {
                tick(sub, generation(first, sub.clients()), mailbox, reads, &mut shown, &mut last_status).await;
            }
            () = inbox.refresh.notified() => {
                request_relist(sub, &mut resync, &mut relist, defaults);
            }
            command = inbox.commands.recv() => match command {
                Some(Command::RestartDaemon) => {
                    if restart_daemon(sub.client(), generation(first, sub.clients()), mailbox).await {
                        return Ok(Exit::Restarted);
                    }
                }
                Some(command) => dispatch(command, sub.client(), generation(first, sub.clients()), mailbox, reads),
                None => return Ok(Exit::UiGone),
            },
            settled = inbox.wanted.next() => match settled {
                Some(wanted) => reconcile_open(&mut open, wanted, sub.client(), mailbox),
                None => return Ok(Exit::UiGone),
            },
        }
    }
}

/// After a listing: how long until the next re-list for unread groups
/// (`unread`: some project's groups could not be read), counting the tries
/// in `retries`; `None` once [`GROUP_RETRIES`] are spent or all were read
/// (which resets the count).
fn next_group_retry(unread: bool, retries: &mut usize) -> Option<Duration> {
    if !unread {
        *retries = 0;
        return None;
    }
    let wait = GROUP_RETRIES.get(*retries).copied()?;
    *retries += 1;
    Some(wait)
}

/// Shuts the daemon down gracefully (it parks the sessions that can resume and
/// stops the rest) and waits for its process to exit, so the next connection
/// attempt finds the data root free and starts a fresh one. Returns whether
/// the daemon is gone; on failure the user is told and the connection stays.
async fn restart_daemon(client: Option<&Client>, connection: u64, mailbox: &Arc<Mailbox>) -> bool {
    let Some(client) = client else {
        mailbox.push(Update::ActionFailed(
            "Not connected to fleetd; try again once it reconnects.".to_owned(),
        ));
        return false;
    };
    mailbox.push(Update::Conn(ConnState::Restarting));
    match client.shutdown_and_wait(RESTART_WAIT).await {
        Ok(()) => true,
        Err(error) => {
            tracing::warn!(%error, "restarting fleetd failed");
            mailbox.push(Update::ActionFailed(format!(
                "Could not restart fleetd: {error}"
            )));
            // Whatever state it is in, the pump reports the real one next tick.
            mailbox.push(Update::Conn(ConnState::Connected(summary(
                client, connection,
            ))));
            false
        }
    }
}

/// Makes `wanted` the open session: the previous one is closed, the new one
/// opened (or reported failed when there is no connection to open it on).
fn reconcile_open(
    open: &mut OpenSlot<()>,
    wanted: Option<Wanted>,
    client: Option<&Client>,
    mailbox: &Arc<Mailbox>,
) {
    open.reconcile(wanted, |target| {
        let Some(client) = client else {
            // Between connections: the UI reopens once we are back.
            mailbox.push(Update::Transcript {
                session: target.session,
                serial: target.serial,
                update: crate::transcript::TranscriptUpdate::Failed("not connected".to_owned()),
            });
            return None;
        };
        let task = tokio::spawn(work::open(client.clone(), Arc::clone(mailbox), target));
        Some((task.abort_handle(), ()))
    });
}

/// Starts the work a UI command asks for as its own task.
fn dispatch(
    command: Command,
    client: Option<&Client>,
    connection: u64,
    mailbox: &Arc<Mailbox>,
    reads: &Arc<Reads>,
) {
    let Some(client) = client.cloned() else {
        // Between connections: the UI reopens and retries once we are back.
        match &command {
            Command::Act(action) => mailbox.push(
                FailureTarget::of(action)
                    .update("Not connected to fleetd; try again once it reconnects.".to_owned()),
            ),
            // The scan button waits for an answer: give it one.
            Command::DiscoverWorktrees { project, scan } => mailbox.push(Update::Scan {
                project: *project,
                scan: *scan,
                result: Err("Not connected to fleetd; try again once it reconnects.".to_owned()),
            }),
            // So does the import flow.
            Command::DetectImports { .. }
            | Command::ScanImport { .. }
            | Command::ApplyImport { .. } => {
                let why = "Not connected to fleetd; try again once it reconnects.";
                if let Some(update) = import::refused(command, why) {
                    mailbox.push(update);
                }
            }
            // So does the plugin manager.
            Command::EditApproval(..) => mailbox.push(Update::ApprovalEdited(Err(NOT_CONNECTED.into()))),
            Command::ListApprovals(read, _) => mailbox.push(Update::Approvals(*read, Err(NOT_CONNECTED.into()))),
            Command::Plugin { id, .. } => mailbox.push(Update::PluginDone {
                id: *id,
                result: Err("Not connected to fleetd; try again once it reconnects.".to_owned()),
            }),
            // And the endpoints section.
            Command::SaveEndpoint { id, .. } | Command::RemoveEndpoint { id, .. } => {
                mailbox.push(Update::EndpointDone {
                    id: *id,
                    result: Err(
                        "Not connected to fleetd; try again once it reconnects.".to_owned()
                    ),
                });
            }
            Command::SetAccountProxy { id, .. }
            | Command::TestAccountProxy { id }
            | Command::RemoveAccountProxy { id } => mailbox.push(Update::AccountProxyDone {
                id: *id,
                result: Err("Not connected to fleetd; try again once it reconnects.".to_owned()),
            }),
            Command::TestEndpoint(endpoint) => mailbox.push(Update::EndpointTested {
                endpoint: *endpoint,
                result: Err("Not connected to fleetd; try again once it reconnects.".to_owned()),
                details: false,
            }),
            Command::UpdateSessionEndpoint { session, .. } => mailbox.push(
                Update::SessionEndpointSettled {
                    session: *session,
                    result: Err("Not connected to fleetd; try again once it reconnects.".to_owned()),
                },
            ),
            Command::ListHarnesses(seq) => mailbox.push(Update::HarnessesFailed(*seq)),
            Command::ListEndpoints => mailbox.push(Update::Endpoints {
                result: Err("Not connected to fleetd; try again once it reconnects.".to_owned()),
                details: false,
            }),
            Command::LoadRoutes { generation, .. } => mailbox.push(Update::Routes {
                generation: *generation,
                routes: Vec::new(),
            }),
            // And the MCP servers section and panel.
            Command::ListMcpServers => mailbox.push(Update::McpServers(Err(
                "Not connected to fleetd; try again once it reconnects.".to_owned(),
            ))),
            Command::SaveMcpServer { id, .. }
            | Command::RemoveMcpServer { id, .. }
            | Command::McpSignOut { id, .. } => mailbox.push(Update::McpDone {
                id: *id,
                result: Err("Not connected to fleetd; try again once it reconnects.".to_owned()),
            }),
            Command::StartMcpSignIn { id, .. } => mailbox.push(Update::McpSignIn {
                id: *id,
                update: crate::model::SignInUpdate::Failed(
                    "Not connected to fleetd; try again once it reconnects.".to_owned(),
                ),
            }),
            Command::LoadMcpUsage(server) => mailbox.push(Update::McpUsage {
                server: server.clone(),
                result: Err("Not connected to fleetd; try again once it reconnects.".to_owned()),
            }),
            // And the Canopy page.
            command @ (Command::ReadCanopy { .. }
            | Command::RefreshCanopy { .. }
            | Command::CanopySignIn { .. }
            | Command::CancelCanopySignIn { .. }
            | Command::CanopySignOut { .. }
            | Command::SetCanopyTurnSignal { .. }
            | Command::SetCanopyIngest { .. }
            | Command::OpenCanopyWeb { .. }) => {
                if let Some(update) = canopy_ops::refused(command, NOT_CONNECTED) {
                    mailbox.push(update);
                }
            }
            Command::SetOnRestart(_) => mailbox.push(Update::OnRestartSaved(Err(
                "Not connected to fleetd; try again once it reconnects.".to_owned(),
            ))),
            Command::SetUsageResume(_) => mailbox.push(Update::UsageResumeSaved(Err(
                "Not connected to fleetd; try again once it reconnects.".to_owned(),
            ))),
            Command::ResumeInterrupted { .. }
            | Command::DismissInterrupted { .. }
            | Command::CancelScheduled(_) => {
                mailbox.push(Update::ActionFailed(
                    "Not connected to fleetd; try again once it reconnects.".to_owned(),
                ));
            }
            Command::UpdateScheduled { id, .. } => {
                mailbox.push(Update::ScheduledSaved(*id, Err(NOT_CONNECTED.to_owned())));
            }
            _ => {}
        }
        return;
    };
    let mailbox = Arc::clone(mailbox);
    let source = super::SelectSource {
        daemon: (client.daemon().pid, client.daemon().started_at),
        connection,
    };
    match command {
        Command::Act(action) => {
            let action = match action {
                Action::CreateSession(new) => {
                    let target = FailureTarget::CreateSession(new.worktree);
                    let Some(action) =
                        new.send_to(source, client.manifest(), Action::CreateSession)
                    else {
                        mailbox.push(
                            target.update("Reopen the session picker to check the model.".into()),
                        );
                        return;
                    };
                    action
                }
                other => other,
            };
            tokio::spawn(work::act(client, mailbox, Arc::clone(reads), action));
        }
        Command::LoadOlder {
            session,
            serial,
            before,
        } => {
            tokio::spawn(work::load_older(
                client,
                mailbox,
                Wanted { session, serial },
                before,
            ));
        }
        Command::ListClosedTabs(worktree) => {
            tokio::spawn(work::closed_tabs(client, mailbox, worktree));
        }
        Command::DiscoverWorktrees { project, scan } => {
            tokio::spawn(async move { work::scan(client, &mailbox, project, scan).await });
        }
        // The lists the pages show are read latest-wins (`Reads`): a
        // slower, older answer never replaces a newer one.
        Command::ListPlugins => {
            let read = work::plugin_catalog(client, Arc::clone(&mailbox));
            reads.spawn(List::Plugins, mailbox, read);
        }
        Command::LoadSessionPlugins(session) => {
            tokio::spawn(work::session_plugins(client, mailbox, session));
        }
        Command::LoadProjectPlugins(project) => {
            let read = work::project_plugins(client, Arc::clone(&mailbox), project);
            reads.spawn(List::ProjectPlugins, mailbox, read);
        }
        Command::ListHarnesses(seq) => {
            let read = work::harnesses(client, source, seq);
            reads.spawn(List::Harnesses, mailbox, read);
        }
        Command::LoadSettingSources => {
            let read = work::setting_sources(client, Arc::clone(&mailbox));
            reads.spawn(List::SettingSources, mailbox, read);
        }
        Command::SetSettingSources { id, sources } => {
            tokio::spawn(work::set_setting_sources(client, mailbox, id, sources));
        }
        Command::LoadLimits => {
            let read = work::limits(client, Arc::clone(&mailbox));
            reads.spawn(List::Limits, mailbox, read);
        }
        Command::SetLimit { id, setting } => {
            tokio::spawn(work::set_limit(client, mailbox, id, setting));
        }
        Command::LoadOnRestart => {
            let read = work::on_restart(client, Arc::clone(&mailbox));
            reads.spawn(List::OnRestart, mailbox, read);
        }
        Command::SetOnRestart(choice) => {
            tokio::spawn(work::set_on_restart(client, mailbox, choice));
        }
        Command::LoadUsageResume => {
            let read = work::usage_resume(client, Arc::clone(&mailbox));
            reads.spawn(List::UsageResume, mailbox, read);
        }
        Command::SetUsageResume(enabled) => {
            tokio::spawn(work::set_usage_resume(client, mailbox, enabled));
        }
        Command::ResumeInterrupted { sessions, cause } => {
            tokio::spawn(work::resume_interrupted(client, mailbox, sessions, cause));
        }
        Command::DismissInterrupted { sessions, cause } => {
            tokio::spawn(work::dismiss_interrupted(client, mailbox, sessions, cause));
        }
        Command::LoadScheduled => {
            let read = work::scheduled(client, Arc::clone(&mailbox));
            reads.spawn(List::Scheduled, mailbox, read);
        }
        Command::CancelScheduled(id) => {
            tokio::spawn(work::cancel_scheduled(client, mailbox, id));
        }
        Command::UpdateScheduled {
            id,
            due_at,
            text,
            revision,
        } => {
            tokio::spawn(work::update_scheduled(
                client, mailbox, id, due_at, text, revision,
            ));
        }
        Command::DetectImports {
            generation,
            extra_roots,
        } => {
            tokio::spawn(import::detect(client, mailbox, generation, extra_roots));
        }
        Command::ScanImport {
            generation,
            install,
        } => {
            tokio::spawn(import::scan(client, mailbox, generation, install));
        }
        Command::ApplyImport {
            generation,
            request,
        } => {
            tokio::spawn(import::apply(client, mailbox, generation, *request));
        }
        Command::ListPluginUsage => {
            reads.spawn(List::Usage, mailbox, super::plugin_ops::usage(client));
        }
        Command::ListApprovals(read, after) => {
            let report = Arc::clone(&mailbox);
            reads.spawn(List::Approvals, mailbox, async move {
                let result = client
                    .extension_approvals(after)
                    .await
                    .map_err(|error| super::plugin_ops::message(&error, &report));
                Some(Update::Approvals(read, result))
            });
        }
        Command::PressPanel(sent, id, press) if sent == connection => {
            reads.panel(mailbox, true, async move {
                Some(Update::Pressed(id, work::extension(client, *press).await?))
            });
        }
        Command::RestartDaemon | Command::PressPanel(..) => {}
        Command::ReadPanel(session, tab, after) => {
            reads.panel(mailbox, false, work::panel(client, session, tab, after));
        }
        Command::EditApproval(key, action) => {
            let reads = Arc::clone(reads);
            tokio::spawn(async move {
                let result = client
                    .edit_extension_approval(key, action)
                    .await
                    .map_err(|error| super::plugin_ops::message(&error, &mailbox));
                reads.supersede(List::Approvals);
                mailbox.push(Update::ApprovalEdited(result));
            });
        }
        Command::Plugin { id, request } => {
            let reads = Arc::clone(reads);
            tokio::spawn(super::plugin_ops::run(client, mailbox, reads, id, request));
        }
        Command::UpdateSessionEndpoint { session, endpoint } => {
            tokio::spawn(endpoint_ops::update_session(
                client, mailbox, session, endpoint,
            ));
        }
        Command::ListEndpoints => {
            let read = endpoint_ops::list(client, Arc::clone(&mailbox));
            reads.spawn(List::Endpoints, mailbox, read);
        }
        Command::SaveEndpoint { id, profile } => {
            let reads = Arc::clone(reads);
            tokio::spawn(endpoint_ops::save(client, mailbox, reads, id, profile));
        }
        Command::RemoveEndpoint { id, endpoint } => {
            let reads = Arc::clone(reads);
            tokio::spawn(endpoint_ops::remove(client, mailbox, reads, id, endpoint));
        }
        Command::TestEndpoint(endpoint) => {
            tokio::spawn(endpoint_ops::test(client, mailbox, endpoint));
        }
        Command::SetAccountProxy { id, url, key } => {
            let reads = Arc::clone(reads);
            tokio::spawn(endpoint_ops::set_proxy(
                client, mailbox, reads, id, url, key,
            ));
        }
        Command::TestAccountProxy { id } => {
            let reads = Arc::clone(reads);
            tokio::spawn(endpoint_ops::test_proxy(client, mailbox, reads, id));
        }
        Command::RemoveAccountProxy { id } => {
            let reads = Arc::clone(reads);
            tokio::spawn(endpoint_ops::remove_proxy(client, mailbox, reads, id));
        }
        Command::LoadRoutes {
            generation,
            sessions,
        } => {
            tokio::spawn(endpoint_ops::routes(client, mailbox, generation, sessions));
        }
        Command::ListMcpServers => {
            let read = mcp_ops::list(client, Arc::clone(&mailbox));
            reads.spawn(List::McpServers, mailbox, read);
        }
        Command::SaveMcpServer { id, save } => {
            let reads = Arc::clone(reads);
            tokio::spawn(mcp_ops::save(client, mailbox, reads, id, save));
        }
        Command::RemoveMcpServer { id, server } => {
            let reads = Arc::clone(reads);
            tokio::spawn(mcp_ops::remove(client, mailbox, reads, id, server));
        }
        Command::McpSignOut { id, server } => {
            let reads = Arc::clone(reads);
            tokio::spawn(mcp_ops::sign_out(client, mailbox, reads, id, server));
        }
        // Waits up to ten minutes for the browser, on its own task.
        Command::StartMcpSignIn { id, server } => {
            let reads = Arc::clone(reads);
            tokio::spawn(mcp_ops::sign_in(client, mailbox, reads, id, server));
        }
        Command::CancelMcpSignIn(attempt) => {
            tokio::spawn(mcp_ops::cancel_sign_in(client, attempt));
        }
        Command::LoadMcpUsage(server) => {
            tokio::spawn(mcp_ops::usage(client, mailbox, server));
        }
        // Each on its own task; the page drops stale answers by number.
        Command::ReadCanopy { seq } => {
            tokio::spawn(canopy_ops::read(client, mailbox, seq, false));
        }
        Command::RefreshCanopy { seq } => {
            tokio::spawn(canopy_ops::read(client, mailbox, seq, true));
        }
        // Waits up to ten minutes for the browser, on its own task.
        Command::CanopySignIn { id } => {
            tokio::spawn(canopy_ops::sign_in(client, mailbox, id));
        }
        Command::CancelCanopySignIn { id, attempt } => {
            tokio::spawn(canopy_ops::cancel(client, mailbox, id, attempt));
        }
        Command::CanopySignOut { id } => {
            tokio::spawn(canopy_ops::sign_out(client, mailbox, id));
        }
        Command::SetCanopyTurnSignal { id, on } => {
            tokio::spawn(canopy_ops::turn_signal(client, mailbox, id, on));
        }
        Command::SetCanopyIngest { id, on } => {
            tokio::spawn(canopy_ops::ingest(client, mailbox, id, on));
        }
        Command::OpenCanopyWeb { id } => {
            tokio::spawn(canopy_ops::open_web(client, mailbox, id));
        }
    }
}

/// Converts one subscription item; returns whether a re-list is needed.
fn absorb(item: SubscriptionItem, batch: &mut Vec<Update>) -> bool {
    match item {
        SubscriptionItem::Event(envelope) => match envelope.body {
            EventBody::SnapshotRequired { .. } => {
                batch.push(Update::PanelGap);
                true
            }
            body => {
                batch.push(Update::Event(body));
                false
            }
        },
        // Deltas are not requested; ignore any that arrive anyway.
        SubscriptionItem::Deltas(_) => false,
        SubscriptionItem::SnapshotRequired(reason) => {
            tracing::info!(?reason, "snapshot required; re-listing");
            batch.push(Update::PanelGap);
            true
        }
    }
}

/// Connection-state bookkeeping and status polling.
async fn tick(
    sub: &ResumableSubscription,
    connection: u64,
    mailbox: &Mailbox,
    reads: &Reads,
    shown: &mut ConnState,
    last_status: &mut Option<Instant>,
) {
    let Some(client) = sub.client() else {
        if !matches!(shown, ConnState::Reconnecting { .. }) {
            *shown = ConnState::Reconnecting {
                attempt: u32::try_from(sub.reconnects())
                    .unwrap_or(u32::MAX)
                    .saturating_add(1),
            };
            mailbox.push(Update::Conn(shown.clone()));
        }
        return;
    };
    // A replacement client installed between two ticks is another
    // connection: its manifest is read again. A retry on the same client
    // (after a lag) is not: the transcript and refusals stay.
    if needs_summary(shown, connection) {
        reads.supersede(List::Harnesses);
        *shown = ConnState::Connected(summary(client, connection));
        mailbox.push(Update::Conn(shown.clone()));
    }
    if last_status.is_none_or(|at| at.elapsed() >= STATUS_EVERY) {
        *last_status = Some(Instant::now());
        match timeout(STATUS_TIMEOUT, client.daemon_status()).await {
            Ok(Ok(status)) => mailbox.push(Update::Status {
                at: Instant::now(),
                status: Box::new(status),
            }),
            Ok(Err(error)) => tracing::debug!(%error, "daemon_status failed"),
            Err(_) => tracing::debug!("daemon_status timed out"),
        }
    }
}

/// Whether `shown` does not describe connection `connection` (a disconnected
/// state, or another connection's summary).
fn needs_summary(shown: &ConnState, connection: u64) -> bool {
    !matches!(shown, ConnState::Connected(summary) if summary.connection == connection)
}

/// A panel needs all three: an app that misses changes would show an old list.
fn serves_panel(manifest: &fleet_protocol::Manifest) -> bool {
    use fleet_protocol::handshake::feature::{
        EXTENSION_PANEL, EXTENSION_PANEL_CHANGED, EXTENSION_PRESS,
    };
    [EXTENSION_PANEL, EXTENSION_PRESS, EXTENSION_PANEL_CHANGED]
        .iter()
        .all(|name| manifest.has_feature(name))
}

fn summary(client: &Client, connection: u64) -> DaemonSummary {
    let daemon = client.daemon();
    DaemonSummary {
        connection,
        pid: daemon.pid,
        version: daemon.version.clone(),
        started_at: daemon.started_at,
        build: client.build_match(),
        reorder: client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::REORDER),
        pins: client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::PINS),
        session_endpoint: client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSION_ENDPOINT),
        usage_limited: client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSIONS_USAGE_LIMITED),
        canopy_telemetry: client.manifest().serves_method("set_canopy_telemetry"),
        canopy_ingest: client.manifest().serves_method("set_canopy_ingest"),
        canopy_web: client.manifest().serves_method("open_canopy_web"),
        dismiss_plan: client.manifest().serves_method("dismiss_plan"),
        fork: client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSION_FORK),
        created_by: client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::WORKTREE_CREATED_BY),
        created_by_session: client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::WORKTREE_CREATED_BY_SESSION),
        focus: client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::SESSION_FOCUS),
        panel: serves_panel(client.manifest()),
        mcp: {
            use fleet_protocol::handshake::feature;
            let manifest = client.manifest();
            crate::model::McpFeatures {
                catalog: manifest.has_feature(feature::MCP_SERVERS_CATALOG),
                selection: manifest.has_feature(feature::MCP_SERVERS_SELECTION),
                oauth: manifest.has_feature(feature::MCP_SERVERS_OAUTH),
            }
        },
    }
}

/// The sessions that created listed worktrees but are not in `sessions`
/// (the listing leaves closed sessions out): fetched one by one, so the
/// origin glyph and page can name them and reopen them. One that cannot be
/// read is left out, and shows as closed or not loaded.
async fn closed_creators(
    client: &Client,
    worktrees: &[fleet_protocol::WorktreeEntry],
    sessions: &[fleet_core::model::Session],
) -> Vec<fleet_core::model::Session> {
    use futures::StreamExt as _;
    let listed: std::collections::HashSet<_> = sessions.iter().map(|s| s.id).collect();
    let missing: std::collections::HashSet<_> = worktrees
        .iter()
        .filter_map(|e| e.worktree.created_by.as_ref()?.session)
        .filter(|id| !listed.contains(id))
        .collect();
    futures::stream::iter(missing)
        .map(|id| client.get_session(id))
        .buffer_unordered(16)
        .filter_map(|r| async move { r.ok() })
        .collect()
        .await
}

/// Every project's worktree groups (`list_worktree_groups` per project, a
/// few at a time), from a daemon that serves them (`worktree.groups`), and
/// the projects whose read failed; `None` from an older daemon, so the
/// sidebar shows no groups at all.
async fn list_groups(
    client: &Client,
    projects: &[fleet_core::model::Project],
) -> Option<(
    Vec<fleet_core::group::WorktreeGroup>,
    Vec<fleet_core::ProjectId>,
)> {
    use futures::{FutureExt as _, StreamExt as _};
    if !client
        .manifest()
        .has_feature(fleet_protocol::handshake::feature::WORKTREE_GROUPS)
    {
        return None;
    }
    // Only a ready project has worktrees (the daemon refuses the others).
    // One whose read fails is returned as unread, so the listing is not
    // taken as complete. Built eagerly: closures inside the stream would not
    // be `Send` for every lifetime the spawned re-list needs.
    let reads: Vec<_> = projects
        .iter()
        .filter(|p| p.is_ready())
        .map(|p| {
            let id = p.id;
            client
                .list_worktree_groups(id)
                .map(move |listed| (id, listed))
        })
        .collect();
    let results: Vec<_> = futures::stream::iter(reads)
        .buffer_unordered(16)
        .collect()
        .await;
    let mut groups = Vec::new();
    let mut unread = Vec::new();
    for (project, listed) in results {
        match listed {
            Ok(list) => groups.extend(list.into_iter().map(|entry| entry.group)),
            Err(error) => {
                tracing::debug!(%error, %project, "list_worktree_groups failed");
                unread.push(project);
            }
        }
    }
    Some((groups, unread))
}

/// Lists projects, worktrees, sessions and the delegations waiting for
/// admission (concurrently, each paged) and builds a ready [`Model`]. The
/// waiting delegations are read only from a daemon that serves them
/// (`delegation.waiting_on`); an older one has none to show.
async fn list_model(client: &Client, defaults: ExpandDefaults) -> anyhow::Result<Model> {
    let started = Instant::now();
    let queued = async {
        if client
            .manifest()
            .has_feature(fleet_protocol::handshake::feature::DELEGATION_WAITING_ON)
        {
            client.all_queued_delegations().await
        } else {
            Ok(Vec::new())
        }
    };
    let (projects, worktrees, sessions, queued) = tokio::try_join!(
        client.all_projects(),
        client.all_worktrees(None),
        client.all_sessions(SessionFilter::default()),
        queued,
    )
    .context("list entities")?;
    let mut sessions = sessions;
    sessions.extend(closed_creators(client, &worktrees, &sessions).await);
    let groups = list_groups(client, &projects).await;
    let snapshot = Snapshot {
        projects,
        worktrees,
        sessions: sessions.into_iter().map(SessionRow::from).collect(),
    };
    let (p, w, s) = (
        snapshot.projects.len(),
        snapshot.worktrees.len(),
        snapshot.sessions.len(),
    );
    let mut model = Model::from_snapshot(snapshot, defaults);
    if !queued.is_empty() {
        model.set_queued(&queued);
    }
    if let Some((groups, unread)) = groups {
        model.set_groups(groups);
        model.set_unread_groups(unread);
    }
    tracing::info!(
        projects = p,
        worktrees = w,
        sessions = s,
        queued = queued.len(),
        elapsed_ms = started.elapsed().as_millis(),
        "listed entities"
    );
    Ok(model)
}

#[cfg(test)]
mod tests {
    use fleet_core::SessionId;
    use fleet_core::plugins::{PluginSelection, SessionPluginsInfo};
    use fleet_protocol::SnapshotReason;

    use super::*;

    #[test]
    fn a_lost_or_held_approval_change_hides_the_panel_at_once() {
        let changed = Update::Event(EventBody::SessionPlugins(SessionPluginsInfo {
            session: SessionId::new(),
            project: None,
            selection: PluginSelection::default(),
            generation: 1,
            pending: false,
            supported: true,
        }));
        let (mut resync, mut batch) = (Resync::new(8), Vec::new());
        let lagged = || SubscriptionItem::SnapshotRequired(SnapshotReason::Lagged);
        for running in [false, true] {
            assert!(absorb(lagged(), &mut batch));
            assert!(!resync.hold(&mut batch));
            assert!(matches!(batch.as_slice(), [Update::PanelGap]));
            batch.clear();
            assert_eq!(resync.request(), !running);
        }
        assert!(matches!(resync.finish(), Finish::Rerun));
        batch.push(changed);
        assert!(!resync.hold(&mut batch));
        assert!(matches!(batch.as_slice(), [Update::PanelGap]));
        assert!(matches!(resync.finish(), Finish::Apply(held)
            if matches!(held.as_slice(), [Update::Event(EventBody::SessionPlugins(_))])));
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_press_of_an_earlier_connection_never_goes_to_the_new_one() {
        let (client, daemon) =
            super::super::plugin_ops::tests::fake_daemon(fleet_protocol::ResponseBody::Ok).await;
        let (mailbox, reads) = (Mailbox::new(8), Arc::default());
        for (sent, version) in [(1, "earlier"), (2, "current")] {
            let action = fleet_protocol::request::ExtensionAction::Press {
                extension: "checklist".into(),
                tab: "a".into(),
                handle: 8,
                version: version.into(),
            };
            let session = Some(SessionId::new());
            let press = Box::new(fleet_protocol::request::RunExtension { session, action });
            let command = Command::PressPanel(sent, fleet_core::RequestId::new(), press);
            dispatch(command, Some(&client), 2, &mailbox, &reads);
        }
        let first = daemon.await.unwrap().to_string();
        assert!(first.contains("current"), "{first}");
    }
}
