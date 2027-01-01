//! The kernel: owns every service and dispatches requests to them.
//!
//! Transport (sockets, handshake, subscriptions) lives in [`crate::server`];
//! it calls [`Kernel::handle`] for every request that is not a
//! connection-level method (ping, status, shutdown, subscribe/unsubscribe).

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::poll_fn;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use fleet_core::capabilities::SelectOptionInfo;
use fleet_core::event::TurnInput;
use fleet_core::model::{HarnessKind, HarnessRef, PermissionMode, WorktreeState};
use fleet_core::plugins::PluginSelection;
use fleet_core::{SessionId, Timestamp, WorktreeId};
use fleet_git::{GitRunner, RunnerConfig};
#[cfg(not(feature = "test-support"))]
use fleet_github::GhCli;
use fleet_github::{Config as GithubConfig, Github};
#[cfg(feature = "test-support")]
use fleet_github::{StaticToken, TokenSource};
use fleet_harness::HarnessDriver;
use fleet_proc::Supervisor;
use fleet_protocol::event::Epoch;
use fleet_protocol::handshake::DaemonInfo;
use fleet_protocol::request::RequestBody;
use fleet_protocol::response::{
    DaemonCounters, DaemonStatus, EarlierChild, HarnessAgentInfo, HarnessInfo, LeftoverReason,
    McpHttpInfo, ResponseBody, RoutedCatalog, RoutedCatalogs, SessionDetail,
};
use fleet_store::broker_delivery::TransportProcess;
use fleet_store::{Store, StoreConfig};
use tokio_util::sync::CancellationToken;

use crate::attachments::{Attachments, Resolved};
use crate::broker::Broker;
use crate::bus::{BusConfig, EventBus};
use crate::catalog_events::CatalogEvents;
use crate::config::{DaemonConfig, Paths};
use crate::credentials::{ToolBusy, ToolRetry};
use crate::ctx::{Caller, RequestCtx};
use crate::endpoints::{EndpointService, RoutingConfig};
use crate::error::{ServiceError, ServiceResult};
use crate::import::ImportService;
use crate::limits::{LimitChanges, LimitsService};
use crate::mcp_servers::McpServerService;
use crate::on_restart::OnRestartService;
use crate::plugins::{PluginService, SelectionChange};
use crate::projects::ProjectService;
use crate::reach::SendGuard;
use crate::secrets::SecretStore;
use crate::secrets::sealed::SealedVault;
use crate::secrets::vault::FileVault;
use crate::sessions::SessionManager;
use crate::setting_sources::SettingSourcesService;
use crate::watch_source::{FsWatchSource, WatchSource};
use crate::worktrees::WorktreeService;
use crate::worktrees::ledger::KeyGuard;

#[cfg(any(windows, test))]
const REAPER_STARTUP_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// A status that waits longer for the store reports the last project count: the
/// connection that asked reads nothing else in this time.
const PROJECT_COUNT_WAIT: Duration = Duration::from_millis(250);
/// The longest time that the startup wakes wait for restart recovery to end.
const RECOVERY_WAKE_LIMIT: Duration = Duration::from_mins(2);
/// The longest time that restart recovery holds other messages back.
const RECOVERY_TURN_LIMIT: Duration = Duration::from_mins(5);

#[cfg(any(windows, test))]
async fn open_shared_reaper_with<F>(probe: F, timeout: Duration) -> ServiceResult<fleet_git::Reaper>
where
    F: FnOnce() -> fleet_git::Reaper + Send + 'static,
{
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("fleet-reaper-probe".to_owned())
        .spawn(move || {
            let reaper = probe();
            // If the receiver was dropped on timeout, dropping `Err(reaper)`
            // releases the unstarted handle without touching the trash folder.
            let _ = tx.send(reaper);
        })
        .map_err(|error| {
            ServiceError::internal(format!(
                "trash directory identity probe thread failed to start: {error}"
            ))
        })?;
    match tokio::time::timeout(timeout, rx).await {
        Ok(Ok(reaper)) => Ok(reaper),
        Ok(Err(_)) => Err(ServiceError::internal(
            "trash directory identity probe did not return a result",
        )),
        Err(_) => Err(ServiceError::new(
            fleet_protocol::ErrorCode::Timeout,
            "trash directory identity probe timed out",
        )),
    }
}

/// Harness drivers by family. Built by the binary (which knows the concrete
/// adapters) so the kernel stays adapter-agnostic and testable with the fake
/// harness.
#[derive(Clone, Default)]
pub struct DriverRegistry {
    drivers: HashMap<HarnessKind, Arc<dyn HarnessDriver>>,
}

impl DriverRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers (or replaces) the driver for its family.
    #[must_use]
    pub fn with(mut self, driver: Arc<dyn HarnessDriver>) -> Self {
        self.drivers.insert(driver.kind(), driver);
        self
    }

    /// The driver for `kind`.
    #[must_use]
    pub fn get(&self, kind: HarnessKind) -> Option<&Arc<dyn HarnessDriver>> {
        self.drivers.get(&kind)
    }

    /// Every registered driver.
    pub fn iter(&self) -> impl Iterator<Item = &Arc<dyn HarnessDriver>> {
        self.drivers.values()
    }
}

impl fmt::Debug for DriverRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.drivers.keys()).finish()
    }
}

/// Shared dependencies handed to every service. Cheap to clone.
#[derive(Debug, Clone)]
pub struct Deps {
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(crate) extension_kernel: Arc<OnceLock<std::sync::Weak<Kernel>>>,
    /// On-disk layout.
    pub paths: Arc<Paths>,
    /// Kernel configuration.
    pub config: Arc<DaemonConfig>,
    /// Persistence.
    pub store: Store,
    /// Event bus.
    pub bus: EventBus,
    /// Shared GitHub pull-request poller and its cached read model.
    pub github: crate::github::Service,
    /// Git execution.
    pub git: GitRunner,
    /// Child process supervision (shared with harness drivers).
    pub supervisor: Supervisor,
    /// Cancelled when the daemon shuts down.
    pub shutdown: CancellationToken,
    /// Endpoint profiles, secrets, and the loopback gateway's session routes.
    pub endpoints: Arc<EndpointService>,
    /// Managed MCP server configurations and fleet-owned credential slots.
    pub mcp_servers: Arc<McpServerService>,
    /// Canopy account and sealed sign-in credentials.
    pub canopy: Arc<crate::canopy::CanopyService>,
    /// The plugin catalog and the materialization of plugin selections.
    pub plugins: Arc<PluginService>,
    /// Where Claude Code sessions read settings from, resolved per launch.
    pub setting_sources: Arc<SettingSourcesService>,
    /// The agent limits in force (stored, else `config.toml`, else the
    /// default). Read them here, never from `config.limits`.
    pub limits: Arc<LimitsService>,
    /// What the next daemon start does with interrupted sessions.
    pub on_restart: Arc<OnRestartService>,
    /// Whether a turn that fails on a usage limit gets a resume scheduled.
    pub usage_resume: Arc<crate::usage_resume::UsageResumeService>,
    pub(crate) clock: Arc<dyn crate::scheduled::Clock>,
    /// Where catalog changes are announced (coalesced; see `catalog_events`).
    pub catalogs: CatalogEvents,
    /// Where the worktree service gets its filesystem watchers from: the OS
    /// watcher, or in tests a channel (see [`crate::watch_source`]).
    pub watch_source: Arc<dyn WatchSource>,
    /// Session credentials and which harness process serves which session
    /// (who is calling; ARCHITECTURE §4 "Callers").
    pub credentials: Arc<crate::credentials::Credentials>,
    /// Per-run secret for fleetd's in-process Remote Control host.
    pub remote_secret: Arc<fleet_protocol::handshake::RemoteSecret>,
}

impl Deps {
    async fn stop_before_sessions(&self) {
        self.shutdown.cancel();
        // Watchers still proving their stream (up to 30 s under load) would
        // hold the runtime's shutdown: let them go.
        self.watch_source.stop_probing();
        self.mcp_servers.calls.drain().await;
        if let Some(auth) = self.mcp_servers.auth() {
            auth.shutdown().await;
        }
        self.canopy.shutdown().await;
    }
}

async fn close_store(store: &Store) {
    if let Err(e) = store.clone().close().await
        && !matches!(e, fleet_store::StoreError::Closed)
    {
        tracing::warn!(error = %e, "store close on shutdown failed");
    }
}

/// What [`Kernel::open_inner`] takes from the OS in a release and from a test
/// in the daemon's own tests.
struct Seams {
    restart_children_gone: Option<HashSet<TransportProcess>>,
    watch_source: Arc<dyn WatchSource>,
    github: Option<Github>,
    clock: Arc<dyn crate::scheduled::Clock>,
    previous_children_gone: Option<bool>,
    #[cfg(windows)]
    vault_sweep_lock: Option<crate::server::VaultSweepGuard>,
    #[cfg(feature = "test-support")]
    worktree_wait_observer: Option<Arc<tokio::sync::Notify>>,
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static LEGACY_BROKER_FIXTURE: ();
}

async fn recover_broker_delivery(
    store: &Store,
    restart_children_gone: Option<HashSet<TransportProcess>>,
) -> ServiceResult<Option<uuid::Uuid>> {
    use fleet_store::broker_delivery::cutover;

    #[cfg(test)]
    if LEGACY_BROKER_FIXTURE.try_with(|()| ()).is_ok()
        && store.read(fleet_store::broker_delivery::activation).await?
            == fleet_store::broker_delivery::Activation::Inactive
    {
        return Ok(None);
    }

    let import = cutover::activate_store(store).await?;
    cutover::recover_launch_grants(store).await?;
    cutover::recover_steers(store).await?;
    let now = Timestamp::now();
    let failed = if let Some(mut gone) = restart_children_gone {
        // No list names a process that ended before the last Fleet did.
        let open = store.read(cutover::open_turn_processes).await?;
        gone.extend(crate::broker::gone_processes(open).await);
        cutover::recover_generations_after_restart(store, import, now, gone).await?
    } else {
        cutover::recover_generations(store, import, now).await?
    };
    cutover::recover_held_followups(store).await?;
    for generation in failed {
        tracing::error!(
            ?generation,
            "storage_error: delivery recovery did not commit"
        );
    }
    Ok(Some(import))
}

/// The daemon kernel.
#[derive(Debug)]
pub struct Kernel {
    /// Shared dependencies.
    pub deps: Deps,
    /// Projects.
    pub projects: Arc<ProjectService>,
    /// Worktrees.
    pub worktrees: Arc<WorktreeService>,
    /// Sessions.
    pub sessions: Arc<SessionManager>,
    /// The delegation broker and the fleet tool family.
    pub broker: Arc<Broker>,
    /// Import from other tools (Canopy).
    pub imports: Arc<ImportService>,
    /// Files attached to messages.
    pub attachments: Attachments,
    /// Messages sent to sessions at a due time.
    pub scheduled: Arc<crate::scheduled::ScheduledSendService>,
    /// What a caller may act on: its autonomy floor from its process tree
    /// (session-credentials phase 04, ARCHITECTURE section 4 "Callers").
    pub reach: Arc<crate::reach::Reach>,
    drivers: DriverRegistry,
    mcp_http: OnceLock<McpHttpInfo>,
    #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
    pub(crate) extension_queue: OnceLock<Arc<crate::ext_scope::Queue>>,
    /// What the restart sweep, and each read-only recheck after it, found
    /// of an earlier fleetd run: see [`Leftovers`].
    leftovers: tokio::sync::watch::Sender<Leftovers>,
    #[cfg(feature = "test-support")]
    steer_test_gate: SteerTestGate,
    restart_started: std::sync::atomic::AtomicBool,
    /// Cancelled when restart recovery ends, in whatever way.
    recovered: CancellationToken,
    /// The project count of the last status.
    projects_seen: parking_lot::Mutex<Option<i64>>,
    started: Instant,
    info: DaemonInfo,
    in_job: bool,
}

/// A one-shot test gate for the direct steer authorization race.
///
/// It lets an integration test hold a caller after the kernel's first reach
/// check, narrow its authority, and then release it to the actor's guard.
#[cfg(feature = "test-support")]
#[derive(Debug, Default)]
struct SteerTestGate {
    armed: std::sync::atomic::AtomicBool,
    authorized: tokio::sync::Notify,
    proceed: tokio::sync::Notify,
}

/// Clears a worktree's caller-owned draining mark on every exit path.
struct ClearWorktreeDraining {
    worktrees: Arc<WorktreeService>,
    id: WorktreeId,
}

impl Drop for ClearWorktreeDraining {
    fn drop(&mut self) {
        let _ = self.worktrees.set_draining(self.id, false);
    }
}

/// Removes, on a task of its own, the attachment folders of sessions that are
/// gone (their row, or their worktree's) and uploads never sent for a day.
fn start_sweeps(attachments: &Attachments, store: &Store, shutdown: CancellationToken) {
    let wake = attachments.sweep_requested.clone();
    let attachments = attachments.clone();
    let store = store.clone();
    let sweep = async move || {
        // Which of the sessions with a folder are gone, or their worktree
        // is: one keyed lookup per folder.
        let gone = |folders: Vec<SessionId>| {
            let read = store.read(move |conn| {
                let mut stmt = conn.prepare_cached(
                    "SELECT 1 FROM sessions s WHERE s.id = ?1 \
                     AND (s.worktree_id IS NULL \
                          OR EXISTS (SELECT 1 FROM worktrees w WHERE w.id = s.worktree_id))",
                )?;
                let mut gone = HashSet::new();
                for id in folders {
                    if !stmt.exists([id.as_bytes().as_slice()])? {
                        gone.insert(id);
                    }
                }
                Ok(gone)
            });
            async move {
                let warn = "attachment sweep skipped: sessions unreadable";
                (read
                    .await
                    .inspect_err(|e| tracing::warn!(error = %e, "{warn}")))
                .ok()
            }
        };
        let removed = attachments.sweep(gone).await;
        if removed > 0 {
            tracing::info!(removed, "removed attachments of sessions that are gone");
        }
    };
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_hours(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = wake.notified() => sweep().await,
                _ = tick.tick() => sweep().await,
            }
        }
    });
}

fn default_github() -> Github {
    #[cfg(feature = "test-support")]
    {
        Github::new(GithubConfig::default(), Arc::new(StaticToken(None)))
    }
    #[cfg(not(feature = "test-support"))]
    {
        Github::new(GithubConfig::default(), Arc::new(GhCli::new()))
    }
}

/// Daemon tests never touch the real OS keychain.
#[cfg(feature = "test-support")]
fn test_vault_keys(config: DaemonConfig) -> DaemonConfig {
    DaemonConfig {
        vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
        ..config
    }
}

/// What is known of an earlier fleetd run's processes (ARCHITECTURE §4,
/// "Callers"). Nothing here is ever signalled.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Leftovers {
    /// Some may still be alive: the server limits outside callers (no
    /// person) while this holds.
    may_be_alive: bool,
    /// The `daemon_status.earlier_children` rows (bounded).
    rows: Vec<EarlierChild>,
    /// All of them, beyond the rows shown.
    total: u64,
    /// The registry could not be read or parsed (escaped, bounded).
    registry_problem: Option<String>,
}

/// One consistent copy of `leftovers`, under one read guard.
fn snapshot(leftovers: &tokio::sync::watch::Sender<Leftovers>) -> Leftovers {
    leftovers.borrow().clone()
}

/// The leftovers a sweep or recheck reports: survivors and records not
/// proven gone, each with its reason, bounded for the status reply.
fn leftovers_from(report: &fleet_proc::SweepReport) -> Leftovers {
    let row = |rec: &fleet_proc::OrphanRecord, reason, why: Option<&str>| EarlierChild {
        pid: rec.pid.to_string(),
        program: rec.program.clone(),
        label: rec.label.clone(),
        start_time: rec.start_time,
        spawned_at_ms: rec.spawned_at,
        started_unix_secs: None,
        reason,
        why: why.map(str::to_owned),
    };
    // A survivor is listed by the processes that run now: the leader when
    // it runs, else the live members of its group (a launcher that exited
    // leaves its program running there), each with its own pid.
    let spawned_at = |pgid: u32| {
        report
            .survivors
            .iter()
            .find(|rec| rec.pgid == pgid)
            .map_or(0, |rec| rec.spawned_at)
    };
    let rows: Vec<EarlierChild> = report
        .running
        .iter()
        .map(|p| EarlierChild {
            pid: p.pid.to_string(),
            program: p.program.clone(),
            label: p.label.clone(),
            start_time: Some(p.start_time),
            spawned_at_ms: spawned_at(p.pgid),
            started_unix_secs: fleet_proc::start_time_unix_secs(p.start_time),
            reason: LeftoverReason::Survivor,
            why: None,
        })
        .chain(
            report
                .incomplete
                .iter()
                .map(|i| row(&i.record, LeftoverReason::Unknown, Some(i.why))),
        )
        .collect();
    Leftovers {
        may_be_alive: report.may_be_alive(),
        total: u64::try_from(rows.len()).unwrap_or(u64::MAX),
        rows: bounded_earlier_children(rows),
        registry_problem: report.registry_problem.as_deref().map(bounded_text),
    }
}

/// The `daemon_status.earlier_children` rows: at most
/// `EARLIER_CHILDREN_SHOWN`, each program and label escaped and cut to
/// `EARLIER_CHILD_TEXT_BYTES`, so the rows stay far below the frame limit
/// whatever the earlier run's registry file holds.
fn bounded_earlier_children(children: Vec<EarlierChild>) -> Vec<EarlierChild> {
    children
        .into_iter()
        .take(fleet_protocol::EARLIER_CHILDREN_SHOWN)
        .map(|child| EarlierChild {
            pid: bounded_text(&child.pid),
            program: bounded_text(&child.program),
            label: bounded_text(&child.label),
            ..child
        })
        .collect()
}

/// `text` with control and other special characters escaped
/// (`escape_debug`), cut at a character boundary to at most
/// `EARLIER_CHILD_TEXT_BYTES`.
fn bounded_text(text: &str) -> String {
    let mut out = String::new();
    for c in text.escape_debug() {
        if out.len() + c.len_utf8() > fleet_protocol::EARLIER_CHILD_TEXT_BYTES {
            break;
        }
        out.push(c);
    }
    out
}

fn harness_select_lists(
    harnesses: &mut [HarnessInfo],
) -> impl Iterator<Item = &mut Vec<SelectOptionInfo>> {
    harnesses
        .iter_mut()
        .flat_map(|harness| &mut harness.agents)
        .flat_map(|agent| {
            std::iter::once(&mut agent.select_options).chain(
                agent
                    .routed_catalogs
                    .iter_mut()
                    .flat_map(|catalog| &mut catalog.routes)
                    .map(|route| &mut route.select_options),
            )
        })
}

fn bound_harness_selects(harnesses: &mut [HarnessInfo]) {
    use fleet_protocol::{Codec, Frame, MAX_FRAME_LEN};
    const SELECT_BUDGET: usize = MAX_FRAME_LEN / 8;
    let mut remaining = SELECT_BUDGET;
    for selects in harness_select_lists(harnesses) {
        let mut route_remaining = 128 * 1024;
        selects.retain(|option| {
            let cost = serde_json::to_vec(option).map_or(usize::MAX, |encoded| encoded.len() + 32);
            if cost > route_remaining.min(remaining) {
                return false;
            }
            route_remaining -= cost;
            remaining -= cost;
            true
        });
    }
    let oversized = |harnesses: &[HarnessInfo]| {
        [Codec::Json, Codec::MessagePack].into_iter().any(|codec| {
            Frame::encode_message(codec, harnesses)
                .map_or(true, |frame| frame.payload.len() >= MAX_FRAME_LEN - 128)
        })
    };
    if (remaining != SELECT_BUDGET
        || harnesses
            .iter()
            .flat_map(|h| &h.agents)
            .any(|agent| agent.routed_catalogs.is_some()))
        && oversized(harnesses)
    {
        for agent in harnesses.iter_mut().flat_map(|h| &mut h.agents) {
            if let Some(catalog) = &mut agent.routed_catalogs {
                catalog.routes.clear();
                if catalog.shared_models && catalog.default_endpoint.is_none() {
                    agent.routed_catalogs = None;
                }
            }
        }
        if remaining != SELECT_BUDGET && oversized(harnesses) {
            harness_select_lists(harnesses).for_each(Vec::clear);
        }
    }
}

#[derive(Debug)]
pub(crate) struct LocalReadGuard {
    github: bool,
    origin: Option<(Arc<crate::canopy::remote::RemoteService>, SessionId)>,
    call: Option<Arc<crate::reach::Reach>>,
    #[cfg(unix)]
    peer: Option<crate::server::ListPeer>,
    deadline: tokio::time::Instant,
    cancel: CancellationToken,
    server_stop: CancellationToken,
    shutdown: CancellationToken,
    epochs: Option<(u64, u64)>,
}

impl LocalReadGuard {
    pub(crate) fn github_admitted(&self) -> bool {
        self.github && self.epochs.is_some()
    }

    fn github_refused() -> ServiceError {
        ServiceError::new(
            fleet_protocol::ErrorCode::Unauthorized,
            "GitHub reads require a local person or verified full-access session",
        )
    }

    fn call_refused() -> ServiceError {
        ServiceError::new(
            fleet_protocol::ErrorCode::Unauthorized,
            "this session cannot call this managed MCP tool",
        )
    }

    fn request_error(&self, error: ServiceError) -> ServiceError {
        if self.github && error.code == fleet_protocol::ErrorCode::Unauthorized {
            Self::github_refused()
        } else if self.call.is_some() && error.code == fleet_protocol::ErrorCode::Unauthorized {
            Self::call_refused()
        } else {
            error
        }
    }

    fn refused() -> ServiceError {
        ServiceError::new(
            fleet_protocol::ErrorCode::Unauthorized,
            "this session cannot list managed MCP servers",
        )
    }

    fn check_time(&self) -> ServiceResult<()> {
        self.check_time_with(tokio::time::Instant::now)
    }

    fn check_time_with(&self, now: impl FnOnce() -> tokio::time::Instant) -> ServiceResult<()> {
        let expired = now() >= self.deadline;
        if self.github {
            if self.shutdown.is_cancelled()
                || self.server_stop.is_cancelled()
                || self.cancel.is_cancelled()
            {
                return Err(ServiceError::unavailable("GitHub read cancelled"));
            }
            if expired {
                return Err(ServiceError::new(
                    fleet_protocol::ErrorCode::Timeout,
                    "GitHub read timed out",
                ));
            }
            return Ok(());
        }
        if self.call.is_some() {
            return crate::mcp_servers::stdio::check_call(
                &self.shutdown,
                &self.server_stop,
                &self.cancel,
                expired,
            );
        }
        let cancelled = self.cancel.is_cancelled();
        if self.server_stop.is_cancelled() || self.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("daemon is shutting down"));
        }
        if cancelled {
            return Err(ServiceError::unavailable("managed MCP list cancelled"));
        }
        if expired {
            return Err(ServiceError::new(
                fleet_protocol::ErrorCode::Timeout,
                "managed MCP list deadline exceeded",
            ));
        }
        Ok(())
    }

    pub(crate) async fn stopped(&self) -> ServiceError {
        loop {
            if let Err(error) = self.check_time() {
                return error;
            }
            tokio::select! {
                () = self.server_stop.cancelled() => {},
                () = self.shutdown.cancelled() => {},
                () = self.cancel.cancelled() => {},
                () = tokio::time::sleep_until(self.deadline) => {},
            }
        }
    }

    fn poll_caller<T>(
        &self,
        cx: &mut Context<'_>,
        retry: &mut ToolRetry,
        check: impl FnOnce(&mut ToolRetry, &mut Context<'_>) -> Result<Option<T>, ToolBusy>,
    ) -> Poll<ServiceResult<T>> {
        self.check_time()?;
        let result = ready!(retry.poll(cx, Self::refused, check));
        if result.is_err() {
            self.check_time()?;
        }
        Poll::Ready(result)
    }

    fn check_release(&self, peer_current: bool, selection_current: bool) -> ServiceResult<()> {
        self.check_time()?;
        if !peer_current || !selection_current {
            return Err(Self::refused());
        }
        Ok(())
    }

    async fn refresh_authority(&mut self, caller: &Caller) -> ServiceResult<bool> {
        let (Some(reach), Some((epoch, _))) = (&self.call, self.epochs) else {
            return Ok(false);
        };
        if reach.authority_settled(epoch) {
            return Ok(false);
        }
        let current = tokio::select! {
            biased;
            error = self.stopped() => return Err(error),
            current = Kernel::full_access_authority(reach, caller) => current,
        };
        self.check_time()?;
        self.epochs.as_mut().ok_or_else(Self::refused)?.0 = current?;
        Ok(true)
    }

    pub(crate) async fn guarded<T>(
        &mut self,
        sessions: &SessionManager,
        caller: &Caller,
        generation: Option<u64>,
        mut write: impl FnMut(&mut Context<'_>) -> Poll<T>,
    ) -> ServiceResult<T> {
        let mut origin = self
            .origin
            .clone()
            .map(|(remote, root)| Kernel::root_check(remote, root));
        self.retry_guarded(caller, |guard, cx, retry| {
            let mut _lock = None;
            if let Some(check) = &mut origin {
                let (lock, marked) = ready!(check(cx));
                if marked.map_err(|_| Self::github_refused())? != Some(false) {
                    let message = fleet_core::pull_request::EXTERNAL_ROOT_GITHUB_REFUSAL;
                    let error = ServiceError::new(fleet_protocol::ErrorCode::Unauthorized, message);
                    return Poll::Ready(Ok(Err(error)));
                }
                _lock = Some(lock);
            }
            let released = guard.release(cx, retry, sessions, caller, generation, &mut write);
            ready!(released)?.map(|value| Ok(Ok(value)))
        })
        .await
        .map_err(|error| self.request_error(error))?
    }

    pub(crate) async fn spawn(
        &mut self,
        sessions: &SessionManager,
        ctx: &RequestCtx,
        supervisor: &Supervisor,
        spec: &fleet_proc::SpawnSpec,
    ) -> ServiceResult<fleet_proc::Child> {
        self.retry_guarded(&ctx.caller, |guard, cx, retry| {
            let mut status = Poll::Ready(Ok(()));
            let child = supervisor.spawn_guarded(spec, |start| {
                #[cfg(all(test, unix))]
                crate::mcp_servers::stdio::START_ATTEMPT
                    .try_with(|probe| probe())
                    .unwrap_or(Ok(()))?;
                status = guard.release(
                    cx,
                    retry,
                    sessions,
                    &ctx.caller,
                    ctx.tool_credential_generation,
                    |_| start(),
                );
                Ok(())
            });
            ready!(status)?;
            Poll::Ready(child.map_err(|_| {
                ServiceError::unavailable(fleet_harness::managed_mcp::MANAGED_STDIO_UNAVAILABLE)
            }))
        })
        .await
        .map_err(|error| self.request_error(error))
    }

    async fn retry_guarded<T>(
        &mut self,
        caller: &Caller,
        mut attempt: impl FnMut(&Self, &mut Context<'_>, &mut ToolRetry) -> Poll<ServiceResult<T>>,
    ) -> ServiceResult<T> {
        let mut refreshes = 0;
        let mut retry = ToolRetry::default();
        loop {
            let result: ServiceResult<T> = tokio::select! {
                biased;
                error = self.stopped() => return Err(error),
                result = poll_fn(|cx| attempt(self, cx, &mut retry)) => result,
            };
            if let Err(error) = &result
                && error.code == fleet_protocol::ErrorCode::Unauthorized
                && refreshes < crate::credentials::AUTHORITY_RECHECKS
                && self.refresh_authority(caller).await?
            {
                refreshes += 1;
                continue;
            }
            return result;
        }
    }

    fn release<T>(
        &self,
        cx: &mut Context<'_>,
        retry: &mut ToolRetry,
        sessions: &SessionManager,
        caller: &Caller,
        generation: Option<u64>,
        write: impl FnOnce(&mut Context<'_>) -> T,
    ) -> Poll<ServiceResult<T>> {
        self.check_time()?;
        if self.github && matches!(caller, Caller::Person) {
            return Poll::Ready(Ok(write(cx)));
        }
        let (authority, selection) = self.epochs.ok_or_else(Self::refused)?;
        self.poll_caller(cx, retry, |retry, cx| {
            #[cfg(unix)]
            let Some(recheck) = self.peer.and_then(|peer| peer.sample(caller)) else {
                return Ok(None);
            };
            #[cfg(not(unix))]
            let recheck = || true;
            sessions.with_full_access_caller(
                retry,
                caller,
                generation,
                authority,
                !self.github,
                |current, _, _| {
                    self.check_release(recheck(), selection == current)?;
                    Ok(write(cx))
                },
            )
        })
        .map(Result::flatten)
    }
}

impl Kernel {
    pub(crate) fn local_read_guard(
        &self,
        ctx: &RequestCtx,
        body: &RequestBody,
        server_stop: &CancellationToken,
    ) -> Option<LocalReadGuard> {
        let max_ms = match body {
            RequestBody::ListSessionMcpServers => 5000,
            RequestBody::CallSessionMcpTool(_) | RequestBody::GithubPrView { .. } => 60_000,
            _ => return None,
        };
        Some(LocalReadGuard {
            github: matches!(body, RequestBody::GithubPrView { .. }),
            origin: None,
            call: matches!(
                body,
                RequestBody::CallSessionMcpTool(_) | RequestBody::GithubPrView { .. }
            )
            .then(|| Arc::clone(&self.reach)),
            #[cfg(unix)]
            peer: ctx.list_peer,
            deadline: tokio::time::Instant::now()
                + Duration::from_millis(ctx.meta.deadline_ms.unwrap_or(max_ms).min(max_ms)),
            cancel: ctx.cancel.clone(),
            server_stop: server_stop.clone(),
            shutdown: self.deps.shutdown.clone(),
            epochs: None,
        })
    }

    pub(crate) fn root_check(
        remote: Arc<crate::canopy::remote::RemoteService>,
        root: SessionId,
    ) -> impl FnMut(&mut Context<'_>) -> Poll<(KeyGuard, ServiceResult<Option<bool>>)> {
        let mut pending = None;
        move |cx| {
            let check = pending.get_or_insert_with(|| {
                let remote = Arc::clone(&remote);
                Box::pin(async move {
                    let lock = remote.root_lock(root).await;
                    (lock, remote.root_mark(root).await)
                })
            });
            let result = ready!(check.as_mut().poll(cx));
            pending = None;
            Poll::Ready(result)
        }
    }

    pub(crate) async fn full_access_authority(
        reach: &crate::reach::Reach,
        caller: &Caller,
    ) -> ServiceResult<u64> {
        let id = *caller.session().ok_or_else(LocalReadGuard::refused)?;
        reach
            .settled_check(|| async {
                let authority = reach.authority(caller).await;
                if authority.tree != [id]
                    || authority.floor != Some(fleet_core::model::PermissionMode::FullAccess)
                {
                    return Err(LocalReadGuard::refused());
                }
                Ok(())
            })
            .await
    }

    async fn admit_session_mcp(
        &self,
        ctx: &RequestCtx,
        guard: &mut LocalReadGuard,
    ) -> ServiceResult<(SessionId, Vec<(compact_str::CompactString, u64)>)> {
        guard.check_time()?;
        let caller = &ctx.caller;
        let id = *caller.session().ok_or_else(LocalReadGuard::refused)?;
        let generation = ctx.tool_credential_generation;
        let read = async {
            let epoch = Self::full_access_authority(&self.reach, caller).await?;
            let lock = self.deps.plugins.selection_lock();
            let mut retry = ToolRetry::default();
            let (selection, opened) = loop {
                let snapshot = poll_fn(|cx| {
                    guard.poll_caller(cx, &mut retry, |retry, _| {
                        #[cfg(unix)]
                        if !guard
                            .peer
                            .and_then(|peer| peer.sample(caller))
                            .is_some_and(|recheck| recheck())
                        {
                            return Ok(None);
                        }
                        self.sessions.with_mcp_caller(
                            retry,
                            caller,
                            generation,
                            epoch,
                            |selection, opened| {
                                let _held = lock.try_lock().ok()?;
                                Some(guard.check_time().map(|()| (selection, opened.to_vec())))
                            },
                        )
                    })
                })
                .await?;
                if let Some(result) = snapshot {
                    break result?;
                }
                drop(lock.lock().await);
                tokio::task::yield_now().await;
            };
            Ok::<_, ServiceError>((epoch, selection, opened))
        };
        let (epoch, selection, opened) = tokio::select! {
            biased;
            error = guard.stopped() => return Err(error),
            result = read => result?,
        };
        guard.epochs = Some((epoch, selection));
        Ok((id, opened))
    }

    async fn github_pr_view(
        &self,
        ctx: &RequestCtx,
        guard: &mut LocalReadGuard,
        repo: &str,
        number: i32,
        fields: &[String],
    ) -> ServiceResult<ResponseBody> {
        use fleet_core::pull_request::PR_VIEW_FIELDS;

        if number <= 0
            || fields.is_empty()
            || fields.len() > PR_VIEW_FIELDS.len()
            || fields
                .iter()
                .any(|name| !PR_VIEW_FIELDS.contains(&name.as_str()))
        {
            return Err(ServiceError::invalid(
                "invalid GitHub pull request number or fields",
            ));
        }
        let (owner, name) = fleet_core::pull_request::github_repo_parts(repo)
            .ok_or_else(|| ServiceError::invalid("expected OWNER/REPO"))?;
        let repo = fleet_github::RepoId::new(owner, name);
        if !matches!(ctx.caller, Caller::Person) {
            if cfg!(windows) {
                return Err(ServiceError::new(
                    fleet_protocol::ErrorCode::Unauthorized,
                    "Windows sessions are refused",
                ));
            }
            let epoch = tokio::select! {
                biased;
                error = guard.stopped() => return Err(error),
                epoch = Self::full_access_authority(&self.reach, &ctx.caller) => epoch.map_err(|_| LocalReadGuard::github_refused())?,
            };
            let id = *ctx.caller.session().ok_or_else(LocalReadGuard::refused)?;
            let session = tokio::select! {
                error = guard.stopped() => return Err(error),
                row = self.sessions.get(id) => row.map_err(|_| LocalReadGuard::github_refused())?,
            };
            guard.origin = Some((self.remote_control(), session.root));
            guard.epochs = Some((epoch, 0));
        }
        self.recheck_local_read(ctx, guard).await?;
        let result = tokio::select! {
            biased;
            error = guard.stopped() => return Err(error),
            result = self.deps.github.pr_view(&repo, number, fields) => result?,
        };
        Ok(ResponseBody::GithubRead(result))
    }

    #[cfg(all(unix, feature = "test-support"))]
    pub(crate) async fn fixture_read(
        &self,
        ctx: &RequestCtx,
        body: RequestBody,
        change: impl Future,
    ) -> ServiceResult<ResponseBody> {
        let mut guard = self.local_read_guard(ctx, &body, &self.deps.shutdown);
        let read = self.handle_with_create_id(ctx, body, None, None, guard.as_mut());
        let result = read.await;
        if let Some(mut guard) = guard.filter(LocalReadGuard::github_admitted) {
            change.await;
            self.recheck_local_read(ctx, &mut guard).await?;
        }
        result
    }

    pub(crate) async fn recheck_local_read(
        &self,
        ctx: &RequestCtx,
        guard: &mut LocalReadGuard,
    ) -> ServiceResult<()> {
        guard
            .guarded(
                &self.sessions,
                &ctx.caller,
                ctx.tool_credential_generation,
                |_| Poll::Ready(()),
            )
            .await
    }

    async fn list_session_mcp_servers(
        &self,
        ctx: &RequestCtx,
        guard: &mut LocalReadGuard,
    ) -> ServiceResult<ResponseBody> {
        let (id, opened) = self.admit_session_mcp(ctx, guard).await?;
        let servers = tokio::select! {
            biased;
            error = guard.stopped() => return Err(error),
            result = self.deps.mcp_servers.permitted_metadata(id, opened, Arc::clone(&self.deps.config)) => result?,
        };
        self.recheck_local_read(ctx, guard).await?;
        Ok(ResponseBody::SessionMcpServers(
            fleet_protocol::SessionMcpServers { servers },
        ))
    }

    async fn call_session_mcp_tool(
        &self,
        ctx: &RequestCtx,
        guard: &mut LocalReadGuard,
        mut call: fleet_protocol::CallSessionMcpTool,
    ) -> ServiceResult<ResponseBody> {
        use crate::mcp_servers::stdio::{Dispatch, StdioCall, call_line, call_stdio};

        let (id, opened) = self
            .admit_session_mcp(ctx, guard)
            .await
            .map_err(|error| guard.request_error(error))?;
        let service = &self.deps.mcp_servers;
        let _permit = service.calls.admit(id)?;
        let line = call_line(&call.tool, std::mem::take(&mut call.arguments));
        if line.len() > fleet_harness::managed_mcp::MAX_MANAGED_MCP_LINE {
            return Err(ServiceError::invalid("invalid managed MCP payload"));
        }
        let grants = &self.deps.config.agent_grants.mcp_cli_read;
        let (cwd, excluded, transport) = tokio::select! {
            biased;
            error = guard.stopped() => return Err(error),
            result = service.prepare_call(id, &opened, grants, &call) => result?,
        };
        let call = StdioCall {
            transport,
            line,
            deadline: guard.deadline,
            cancel: guard.cancel.clone(),
            shutdown: guard.shutdown.clone(),
            server_stop: guard.server_stop.clone(),
        };
        let result = call_stdio(
            &self.deps.supervisor,
            &cwd,
            &excluded,
            call,
            Dispatch::Guarded(guard, &self.sessions, ctx),
        )
        .await?;
        let result = serde_json::from_value(result)
            .map_err(|_| ServiceError::unavailable("invalid managed MCP result"))?;
        self.recheck_local_read(ctx, guard).await?;
        Ok(ResponseBody::SessionMcpToolResult(result))
    }

    /// Origin-scoped Remote Control state for fleetd's host adapter.
    pub fn remote_control(&self) -> Arc<crate::canopy::remote::RemoteService> {
        self.deps.canopy.remote_control()
    }

    /// Opens the store, builds services and starts their background work.
    /// `supervisor` must be the same one the harness drivers spawn with.
    pub async fn open(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
    ) -> ServiceResult<Arc<Self>> {
        Self::open_with(paths, config, drivers, supervisor, RoutingConfig::default()).await
    }

    /// [`Kernel::open`] with the `[[endpoints]]` / `[[account_proxy]]` part of
    /// `config.toml`.
    ///
    /// # Errors
    ///
    /// As `open`, plus `InvalidRequest` for an invalid routing configuration.
    pub async fn open_with(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        routing: RoutingConfig,
    ) -> ServiceResult<Arc<Self>> {
        Self::open_with_sweep(paths, config, drivers, supervisor, routing, None).await
    }

    /// Opens the kernel with exit proof from the read-only restart sweep.
    pub async fn open_with_sweep(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        routing: RoutingConfig,
        sweep: Option<&fleet_proc::SweepReport>,
    ) -> ServiceResult<Arc<Self>> {
        Self::open_with_startup_evidence(
            paths,
            config,
            drivers,
            supervisor,
            routing,
            (sweep, None),
            #[cfg(windows)]
            None,
        )
        .await
    }

    /// Open under the daemon instance fence after its read-only orphan sweep.
    ///
    /// # Errors
    /// As [`Kernel::open_with`].
    pub async fn open_after_sweep(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        routing: RoutingConfig,
        sweep: &fleet_proc::SweepReport,
        instance: &crate::server::InstanceLock,
    ) -> ServiceResult<Arc<Self>> {
        let gone = sweep
            .gone
            .iter()
            .map(|&(pid, start_time)| TransportProcess { pid, start_time });
        #[cfg(not(windows))]
        let _ = instance;
        Self::open_with_startup_evidence(
            paths,
            config,
            drivers,
            supervisor,
            routing,
            (Some(sweep), Some(gone.collect())),
            #[cfg(windows)]
            Some(instance.vault_sweep_guard()),
        )
        .await
    }

    async fn open_with_startup_evidence(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        routing: RoutingConfig,
        (sweep, restart_children_gone): (
            Option<&fleet_proc::SweepReport>,
            Option<HashSet<TransportProcess>>,
        ),
        #[cfg(windows)] vault_sweep_lock: Option<crate::server::VaultSweepGuard>,
    ) -> ServiceResult<Arc<Self>> {
        Self::open_inner(
            paths,
            config,
            drivers,
            supervisor,
            routing,
            Seams {
                restart_children_gone,
                watch_source: Arc::new(FsWatchSource::default()),
                github: None,
                clock: Arc::new(crate::scheduled::SystemClock),
                previous_children_gone: sweep.map(|report| !report.may_be_alive()),
                #[cfg(windows)]
                vault_sweep_lock,
                #[cfg(feature = "test-support")]
                worktree_wait_observer: None,
            },
        )
        .await
    }

    /// [`Kernel::open`] with the filesystem watchers supplied by `source`
    /// instead of the OS (see [`crate::test_support`]). Only for tests of the
    /// daemon: not part of what a release exposes.
    ///
    /// # Errors
    ///
    /// As `open`.
    #[cfg(feature = "test-support")]
    pub async fn open_with_watch_source(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        source: Arc<dyn WatchSource>,
    ) -> ServiceResult<Arc<Self>> {
        Self::open_inner(
            paths,
            test_vault_keys(config),
            drivers,
            supervisor,
            RoutingConfig::default(),
            Seams {
                restart_children_gone: None,
                watch_source: source,
                github: None,
                clock: Arc::new(crate::scheduled::SystemClock),
                previous_children_gone: None,
                #[cfg(windows)]
                vault_sweep_lock: None,
                worktree_wait_observer: None,
            },
        )
        .await
    }

    /// Opens the kernel without starting the worktree service. The test starts
    /// it explicitly after observing a restart request wait for the index.
    ///
    /// # Errors
    ///
    /// As [`Kernel::open`].
    #[cfg(feature = "test-support")]
    pub async fn open_with_deferred_worktrees(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        wait_entered: Arc<tokio::sync::Notify>,
    ) -> ServiceResult<Arc<Self>> {
        Self::open_inner(
            paths,
            test_vault_keys(config),
            drivers,
            supervisor,
            RoutingConfig::default(),
            Seams {
                restart_children_gone: None,
                watch_source: crate::test_support::FakeWatchSource::new(),
                github: None,
                clock: Arc::new(crate::scheduled::SystemClock),
                worktree_wait_observer: Some(wait_entered),
                previous_children_gone: None,
                #[cfg(windows)]
                vault_sweep_lock: None,
            },
        )
        .await
    }

    /// [`Kernel::open`] with a stub-friendly GitHub broker and watcher source.
    /// Only available to daemon tests; a release exposes neither injection
    /// point.
    ///
    /// # Errors
    ///
    /// As [`Kernel::open`].
    #[cfg(feature = "test-support")]
    pub async fn open_with_github(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        github_config: fleet_github::Config,
        token_source: Arc<dyn TokenSource>,
    ) -> ServiceResult<Arc<Self>> {
        Self::open_inner(
            paths,
            test_vault_keys(config),
            drivers,
            supervisor,
            RoutingConfig::default(),
            Seams {
                restart_children_gone: None,
                watch_source: crate::test_support::FakeWatchSource::new(),
                github: Some(Github::new(github_config, token_source)),
                clock: Arc::new(crate::scheduled::SystemClock),
                previous_children_gone: None,
                #[cfg(windows)]
                vault_sweep_lock: None,
                worktree_wait_observer: None,
            },
        )
        .await
    }

    /// [`Kernel::open`] with the scheduled-send timer on `clock` (see
    /// [`crate::test_support::ManualClock`]) and the test watcher source.
    /// Only available to daemon tests.
    ///
    /// # Errors
    ///
    /// As [`Kernel::open`].
    #[cfg(feature = "test-support")]
    pub async fn open_with_clock(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        clock: Arc<dyn crate::scheduled::Clock>,
    ) -> ServiceResult<Arc<Self>> {
        Self::open_with_routing_and_clock(
            paths,
            config,
            drivers,
            supervisor,
            RoutingConfig::default(),
            clock,
        )
        .await
    }

    /// Opens the daemon with an injected clock and gateway routes in tests.
    #[cfg(feature = "test-support")]
    pub async fn open_with_routing_and_clock(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        routing: RoutingConfig,
        clock: Arc<dyn crate::scheduled::Clock>,
    ) -> ServiceResult<Arc<Self>> {
        Self::open_inner(
            paths,
            test_vault_keys(config),
            drivers,
            supervisor,
            routing,
            Seams {
                restart_children_gone: None,
                watch_source: crate::test_support::FakeWatchSource::new(),
                github: None,
                clock,
                previous_children_gone: None,
                #[cfg(windows)]
                vault_sweep_lock: None,
                worktree_wait_observer: None,
            },
        )
        .await
    }

    fn open_inner(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        routing: RoutingConfig,
        seams: Seams,
    ) -> impl Future<Output = ServiceResult<Arc<Self>>> + Send {
        Box::pin(Self::open_services(
            paths, config, drivers, supervisor, routing, seams,
        ))
    }

    async fn open_services(
        paths: Paths,
        config: DaemonConfig,
        drivers: DriverRegistry,
        supervisor: Supervisor,
        mut routing: RoutingConfig,
        seams: Seams,
    ) -> ServiceResult<Arc<Self>> {
        let Seams {
            restart_children_gone,
            watch_source,
            github,
            clock,
            previous_children_gone,
            #[cfg(windows)]
            vault_sweep_lock,
            #[cfg(feature = "test-support")]
            worktree_wait_observer,
        } = seams;
        // The home and everything under it are private to the user: the
        // database, logs, mirrors and checkouts must not be world-readable.
        paths
            .create_private_dirs()
            .map_err(|e| ServiceError::internal(format!("create {}: {e}", paths.home.display())))?;
        // Backup/migration can take minutes on a large database. Keep it off
        // the async workers while fleetd's startup marker remains visible.
        let db = paths.db.clone();
        let (store, reservation_issuer) = tokio::task::spawn_blocking(move || {
            Store::open_with_broker_reservations(db, &StoreConfig::default())
        })
        .await
        .map_err(|error| ServiceError::internal(format!("store open task failed: {error}")))??;
        let warnings = store.read(|conn| fleet_store::kv::job_warnings(conn, "agent-job:*"));
        for message in warnings.await? {
            tracing::warn!("{message}");
        }
        let delivery = recover_broker_delivery(&store, restart_children_gone).await?;
        let started_at = Timestamp::now();
        let epoch = Epoch(u64::try_from(started_at.as_millis()).unwrap_or(0));
        let bus = EventBus::new(epoch, BusConfig::default());
        let mut runner = RunnerConfig {
            max_concurrency: config.git_budget.max(1),
            ..RunnerConfig::default()
        };
        if let Some(bin) = &config.git_bin {
            runner.git_bin.clone_from(bin);
        }
        let git = GitRunner::new(runner);
        // The services that own a catalog announce its changes on the bus
        // (`catalog_changed`), whoever made them.
        let tuning = config.limits.tuning();
        let catalogs = CatalogEvents::new(bus.clone(), tuning.catalog_quiet, tuning.catalog_cap);
        let limits = Arc::new(
            LimitsService::open(store.clone(), config.limits.agent(), catalogs.clone()).await,
        );
        // The account-proxy tracker must hold every live session, sized from
        // the cap in force (a stored one may differ from config.toml's).
        let live = limits.current().max_live_sessions;
        let tracked = crate::endpoints::tracked_sessions_for(routing.tracked_sessions, live);
        if let Some(explicit) = routing.tracked_sessions
            && explicit < tracked
        {
            tracing::warn!(
                configured = explicit,
                using = tracked,
                max_live_sessions = live,
                "[gateway] tracked_sessions is below twice the live-session cap; raised"
            );
        }
        routing.tracked_sessions = Some(tracked);
        let endpoints = Arc::new(
            EndpointService::new(
                store.clone(),
                Arc::new(SecretStore::new().with_vault_dir(paths.secrets.clone())),
                routing,
                catalogs.clone(),
            )
            .await?
            .with_acp_defaults(drivers.get(HarnessKind::Acp).map(Arc::as_ref))
            .with_clock(Arc::clone(&clock)),
        );
        #[cfg(windows)]
        let attachment_sweep_lock = vault_sweep_lock.clone();
        let vault_dir = paths.secrets.clone();
        let vault = tokio::task::spawn_blocking(move || {
            let vault = FileVault::open(vault_dir)?;
            #[cfg(windows)]
            if let Some(guard) = vault_sweep_lock
                && let Err(err) = vault.sweep_with_guard(&guard)
            {
                tracing::warn!(
                    step = "vault_startup_sweep",
                    error = %err,
                    "MCP vault startup sweep failed"
                );
                return Err(err);
            }
            Ok::<_, crate::secrets::SecretError>(vault)
        })
        .await
        .map_err(|_| ServiceError::internal("MCP vault open interrupted"))?
        .map_err(|_| ServiceError::internal("MCP vault is unavailable or not private"))?;
        #[cfg(windows)]
        if let Some(guard) = attachment_sweep_lock {
            let attachments = crate::attachments::Attachments::new(&paths);
            let summary = tokio::task::spawn_blocking(move || {
                attachments.sweep_startup_leftovers_with_guard(&guard)
            })
            .await
            .map_err(|_| ServiceError::internal("attachment startup sweep interrupted"))?
            .map_err(|err| {
                tracing::warn!(
                    step = "attachment_startup_sweep",
                    kind = ?err.kind(),
                    "attachment startup sweep failed"
                );
                ServiceError::internal("attachments store is unavailable or not private")
            })?;
            if summary.disposed > 0
                || summary.recovered > 0
                || summary.unconfirmed_record_unlinks > 0
                || summary.retained_records > 0
                || summary.kept_leftovers > 0
                || summary.skipped_sessions > 0
                || summary.refused_subtrees > 0
            {
                tracing::info!(
                    disposed = summary.disposed,
                    recovered = summary.recovered,
                    records_cleared = summary.records_cleared,
                    unconfirmed_record_unlinks = summary.unconfirmed_record_unlinks,
                    retained_records = summary.retained_records,
                    kept_leftovers = summary.kept_leftovers,
                    skipped_sessions = summary.skipped_sessions,
                    refused_subtrees = summary.refused_subtrees,
                    "attachment startup sweep completed"
                );
            }
        }
        // OAuth records are sealed with a key from the OS keychain, read on
        // first use (never at boot unless a stored sign-in exists).
        // After the open: the account is derived from the created, canonical path.
        let vault: Arc<dyn crate::secrets::vault::Vault> = Arc::new(SealedVault::new(
            vault,
            config.vault_keys.store_for(&paths.secrets),
        ));
        let plugins = Arc::new(
            PluginService::new(
                store.clone(),
                &paths,
                git.clone(),
                config.plugins,
                catalogs.clone(),
                &config.build_id,
            )
            .await?,
        );
        let mcp_servers = Arc::new(McpServerService::new_with_selection(
            store.clone(),
            Arc::clone(&vault),
            catalogs.clone(),
            Arc::new(SecretStore::new().with_vault_dir(paths.secrets.clone())),
            plugins.selection_lock(),
        ));
        let shutdown = CancellationToken::new();
        let mcp_auth = crate::mcp_servers::auth::McpAuthService::new(
            Arc::downgrade(&mcp_servers),
            shutdown.clone(),
        );
        mcp_servers.attach_auth(Arc::clone(&mcp_auth));
        let canopy = async {
            mcp_auth.initialize().await?;
            crate::canopy::CanopyService::open(
                store.clone(),
                vault,
                config.canopy_origin.clone(),
                &config.build_id,
                catalogs.clone(),
                shutdown.clone(),
            )
            .await
        }
        .await;
        let canopy = match canopy {
            Ok(canopy) => canopy,
            Err(error) => {
                shutdown.cancel();
                mcp_auth.shutdown().await;
                endpoints.shutdown();
                close_store(&store).await;
                return Err(error);
            }
        };
        let setting_sources = Arc::new(
            SettingSourcesService::open(
                store.clone(),
                config.claude_setting_sources,
                catalogs.clone(),
            )
            .await,
        );
        let on_restart = Arc::new(OnRestartService::open(store.clone(), catalogs.clone()).await);
        let usage_resume = Arc::new(
            crate::usage_resume::UsageResumeService::open(store.clone(), catalogs.clone()).await,
        );
        let github = github.unwrap_or_else(default_github);
        let github_service = crate::github::Service::new(
            github,
            git.clone(),
            store.clone(),
            bus.clone(),
            shutdown.clone(),
        );
        let credentials = crate::credentials::Credentials::from_env(&paths.home);
        let deps = Deps {
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            extension_kernel: Arc::default(),
            credentials,
            remote_secret: Arc::new(fleet_protocol::handshake::RemoteSecret::generate()),
            paths: Arc::new(paths),
            config: Arc::new(config),
            store,
            bus,
            github: github_service,
            git,
            supervisor,
            shutdown,
            endpoints,
            mcp_servers,
            canopy,
            plugins,
            setting_sources,
            on_restart,
            usage_resume,
            clock: Arc::clone(&clock),
            limits,
            catalogs,
            watch_source,
        };
        let saved_models = crate::model_catalog::load(&deps.store, &drivers).await;
        #[cfg(windows)]
        let reaper = {
            let trash_dir = deps.paths.trash.clone();
            match open_shared_reaper_with(
                move || fleet_git::Reaper::shared(trash_dir, crate::worktrees::REAPER_CONCURRENCY),
                REAPER_STARTUP_PROBE_TIMEOUT,
            )
            .await
            {
                Ok(reaper) => reaper,
                Err(error) => {
                    deps.stop_before_sessions().await;
                    deps.endpoints.shutdown();
                    close_store(&deps.store).await;
                    return Err(error);
                }
            }
        };
        #[cfg(not(windows))]
        let reaper = fleet_git::Reaper::shared_async(
            deps.paths.trash.clone(),
            crate::worktrees::REAPER_CONCURRENCY,
        )
        .await;
        let worktrees = WorktreeService::with_reaper(deps.clone(), reaper.clone());
        #[cfg(feature = "test-support")]
        let start_worktrees = worktree_wait_observer.is_none();
        #[cfg(not(feature = "test-support"))]
        let start_worktrees = true;
        #[cfg(feature = "test-support")]
        let worktrees = worktrees.with_ready_wait_observer(worktree_wait_observer);
        let worktrees = Arc::new(worktrees);
        let projects = Arc::new(ProjectService::new(
            deps.clone(),
            Arc::clone(&worktrees),
            reaper,
        ));
        let sessions = Arc::new(SessionManager::new(
            deps.clone(),
            drivers.clone(),
            Arc::clone(&worktrees),
        ));
        deps.canopy
            .attach_turn_signal_tap(sessions.turn_signal_tap());
        deps.canopy.attach_ingest_tap(sessions.ingest_tap());
        let remote = deps.canopy.remote_control();
        let _ = remote.sessions.set(Arc::downgrade(&sessions));
        deps.mcp_servers
            .register_sessions(Arc::downgrade(&sessions));
        deps.plugins.register_sessions(Arc::downgrade(&sessions));
        let reach = crate::reach::Reach::new(Arc::clone(&deps.credentials), Arc::clone(&sessions));
        let broker = Broker::new(
            deps.clone(),
            Arc::clone(&sessions),
            Arc::clone(&worktrees),
            drivers.clone(),
            Arc::clone(&reach),
            reservation_issuer,
            delivery,
        );
        worktrees.register_broker(&broker);
        let _ = remote.broker.set(Arc::downgrade(&broker));
        let scheduled = async {
            for driver in drivers.iter() {
                driver
                    .set_gateway_env_names(deps.endpoints.gateway_env_names_for(driver.kind()))
                    .map_err(|error| ServiceError::conflict(error.to_string()))?;
            }
            sessions.recover(previous_children_gone).await?;
            broker.start().await?;
            crate::scheduled::ScheduledSendService::open(
                deps.store.clone(),
                deps.bus.clone(),
                clock,
                Arc::clone(&sessions),
                Arc::clone(&reach),
                deps.paths.attachments.clone(),
                deps.usage_resume.enabled(),
                deps.shutdown.clone(),
            )
            .await
        }
        .await;
        let scheduled = match scheduled {
            Ok(scheduled) => scheduled,
            Err(error) => {
                deps.stop_before_sessions().await;
                broker.abort_start().await;
                deps.endpoints.shutdown();
                close_store(&deps.store).await;
                return Err(error);
            }
        };
        crate::model_catalog::attach(&deps.store, &drivers, &deps.catalogs, saved_models);
        sessions.attach_scheduled(&scheduled);
        sessions.start_idle_parker();
        sessions.start_program_watch();
        projects.start();
        if start_worktrees {
            worktrees.start();
        }
        deps.github.start(Arc::clone(&worktrees));
        deps.plugins.start_gc(deps.shutdown.clone());
        crate::blobs::start_gc(
            deps.store.clone(),
            deps.paths.blobs.clone(),
            tuning.blob_gc_interval,
            tuning.blob_gc_min_age,
            deps.shutdown.clone(),
        );
        if let Some(at) = deps.config.daily_copy {
            let (store, shutdown) = (deps.store.clone(), deps.shutdown.clone());
            tokio::spawn(crate::daily_copy::run(store, at, shutdown));
        }
        let imports = Arc::new(ImportService::new(
            deps.clone(),
            Arc::clone(&projects),
            Arc::clone(&worktrees),
            Arc::clone(&sessions),
        ));
        let attachments = sessions.attachment_store().clone();
        start_sweeps(&attachments, &deps.store, deps.shutdown.clone());
        let build_id = deps.config.build_id.clone();
        let kernel = Arc::new(Self {
            deps,
            projects,
            worktrees,
            sessions,
            broker,
            imports,
            attachments,
            scheduled,
            reach,
            drivers,
            mcp_http: OnceLock::new(),
            #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
            extension_queue: OnceLock::new(),
            leftovers: tokio::sync::watch::Sender::new(Leftovers::default()),
            #[cfg(feature = "test-support")]
            steer_test_gate: SteerTestGate::default(),
            restart_started: std::sync::atomic::AtomicBool::new(false),
            recovered: CancellationToken::new(),
            projects_seen: parking_lot::Mutex::new(None),
            started: Instant::now(),
            #[cfg(windows)]
            in_job: crate::server::win_pipe::current_process_in_job(),
            #[cfg(not(windows))]
            in_job: false,
            info: DaemonInfo {
                pid: std::process::id(),
                version: env!("CARGO_PKG_VERSION").into(),
                started_at,
                build: Some(build_id.into()),
            },
        });
        #[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
        let _ = kernel.deps.extension_kernel.set(Arc::downgrade(&kernel));
        Ok(kernel)
    }

    /// Daemon identity.
    #[must_use]
    pub fn info(&self) -> &DaemonInfo {
        &self.info
    }

    /// The per-run secret that `fleetd` hands only to its in-process Remote
    /// Control host; never logged or sent.
    #[must_use]
    pub fn remote_secret(&self) -> Arc<fleet_protocol::handshake::RemoteSecret> {
        Arc::clone(&self.deps.remote_secret)
    }

    /// Arms a one-shot pause after the next direct steer's initial reach check
    /// in integration tests.
    #[cfg(feature = "test-support")]
    pub fn test_gate_next_steer(&self) {
        self.steer_test_gate
            .armed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Waits until the gated steer has passed its initial reach check.
    #[cfg(feature = "test-support")]
    pub async fn test_wait_steer_authorized(&self) {
        self.steer_test_gate.authorized.notified().await;
    }

    /// Lets the gated steer continue toward its session actor.
    #[cfg(feature = "test-support")]
    pub fn test_release_steer_authorized(&self) {
        self.steer_test_gate.proceed.notify_one();
    }

    /// Records where the daemon serves its HTTP MCP endpoint, for
    /// `daemon_status` and the discovery file. Call once, before the server
    /// binds; later calls are ignored.
    pub fn set_mcp_http(&self, info: McpHttpInfo) {
        let _ = self.mcp_http.set(info);
    }

    /// Records what the restart sweep, or a read-only recheck after it,
    /// found of an earlier fleetd run (none of it is ever signalled). Call
    /// it with the sweep's report before the server binds, then with each
    /// recheck's.
    pub fn set_leftovers(&self, report: &fleet_proc::SweepReport) {
        let before = self.leftovers.send_replace(leftovers_from(report));
        if before.may_be_alive && !report.may_be_alive() {
            tracing::info!(
                "every process of the earlier fleetd run is proven gone: callers outside \
                 fleetd's tree are placed as usual again"
            );
        }
    }

    /// Apply exact process cessation evidence discovered after startup.
    ///
    /// # Errors
    /// Keep the proof pending if a read or ownership transition fails.
    pub async fn reconcile_leftover_owners(
        &self,
        report: &fleet_proc::SweepReport,
    ) -> ServiceResult<()> {
        let gone = report
            .gone
            .iter()
            .map(|&(pid, start_time)| TransportProcess { pid, start_time })
            .collect();
        self.broker.reconcile_process_recovery(gone).await?;
        if !report.may_be_alive() {
            self.sessions.reconcile_restart_dispatches().await?;
        }
        Ok(())
    }

    /// The leftovers as one consistent copy, taken under one read guard.
    fn leftovers_snapshot(&self) -> Leftovers {
        snapshot(&self.leftovers)
    }

    /// Whether processes of an earlier run may still be alive: while this
    /// holds, no caller outside fleetd's own tree and session is the person.
    #[must_use]
    pub fn leftovers_may_be_alive(&self) -> bool {
        self.leftovers.borrow().may_be_alive
    }

    /// Waits until [`Self::leftovers_may_be_alive`] is false. Looks at the
    /// value first, so an end before this call is not missed.
    pub(crate) async fn leftovers_gone(&self) {
        let mut leftovers = self.leftovers.subscribe();
        let _ = leftovers.wait_for(|now| !now.may_be_alive).await;
    }

    /// Where the HTTP MCP endpoint is served, if it is.
    #[must_use]
    pub fn mcp_http(&self) -> Option<&McpHttpInfo> {
        self.mcp_http.get()
    }

    /// The registered harness drivers with their agents and static
    /// capabilities, in a fixed family order (real harnesses first).
    pub async fn harnesses(&self) -> Vec<HarnessInfo> {
        let mut out: Vec<HarnessInfo> =
            futures::future::join_all(self.drivers.iter().map(|driver| async move {
                let agents = futures::future::join_all(driver.agents().into_iter().map(
                    |agent| async move {
                        let harness = HarnessRef {
                            kind: driver.kind(),
                            agent: Some(agent.id.as_str().into()),
                        };
                        let required = driver.required_account_proxy(Some(&agent.id));
                        let default_endpoint = self
                            .deps
                            .endpoints
                            .default_for_create(&harness, required)
                            .await
                            .ok()
                            .flatten();
                        driver.warm_select_catalog(&agent.id);
                        let selects = |endpoint| {
                            self.deps.endpoints.select_options(
                                driver.as_ref(),
                                Some(&agent.id),
                                endpoint,
                            )
                        };
                        let ids = driver.catalog_routes(&agent.id);
                        let explicit = match required {
                            Some((api, None)) if !driver.select_templates(&agent.id).is_empty() => {
                                self.deps.endpoints.proxy_routes_for_api(api)
                            }
                            _ => Vec::new(),
                        };
                        let routed_catalogs = if ids.is_some()
                            || default_endpoint.is_some()
                            || !explicit.is_empty()
                        {
                            let ids = ids.unwrap_or_default();
                            let cold = default_endpoint
                                .into_iter()
                                .chain(explicit)
                                .filter(|id| !ids.contains(id));
                            let mut routes = Vec::with_capacity(ids.len());
                            for (index, endpoint) in ids.iter().copied().chain(cold).enumerate() {
                                let select_options = selects(Some(endpoint));
                                if index >= ids.len() && select_options.is_empty() {
                                    continue;
                                }
                                routes.push(RoutedCatalog {
                                    select_options,
                                    endpoint,
                                    models: driver
                                        .models_for_route(Some(&agent.id), Some(endpoint))
                                        .await,
                                    reasoning_effort: driver
                                        .capabilities_for_route(Some(&agent.id), Some(endpoint))
                                        .reasoning_effort,
                                });
                            }
                            Some(RoutedCatalogs {
                                shared_models: driver.shares_route_models(&agent.id),
                                default_endpoint,
                                routes,
                            })
                        } else {
                            None
                        };
                        let mut capabilities = driver.capabilities(Some(&agent.id));
                        capabilities.reasoning_effort |= agent.antigravity_preset.is_some();
                        HarnessAgentInfo {
                            select_options: selects(None),
                            capabilities,
                            models: driver.models(Some(&agent.id)).await,
                            effort_levels: effort_levels(driver.effort_levels(Some(&agent.id))),
                            id: agent.id,
                            display_name: agent.display_name,
                            unavailable_reason: agent.unavailable_reason,
                            antigravity_preset: agent.antigravity_preset,
                            routed_catalogs,
                        }
                    },
                ))
                .await;
                HarnessInfo {
                    kind: driver.kind(),
                    agents,
                    default_agent: driver.default_agent(),
                    capabilities: driver.capabilities(None),
                    models: driver.models(None).await,
                    effort_levels: effort_levels(driver.effort_levels(None)),
                }
            }))
            .await;
        // The account proxy's models (last ok check, in memory) join the
        // lists of the harnesses it routes, after the driver's own.
        for harness in &mut out {
            for model in self.deps.endpoints.proxy_models(harness.kind) {
                if harness.models.iter().any(|m| m.id == model.id.as_str()) {
                    continue;
                }
                harness.models.push(
                    fleet_core::capabilities::ModelInfo::new(model.id.as_str(), model.id.as_str())
                        .describe(match &model.owned_by {
                            Some(owner) => format!("via account proxy ({owner})"),
                            None => "via account proxy".to_owned(),
                        }),
                );
            }
        }
        out.sort_by_key(|h| match h.kind {
            HarnessKind::Claude => 0,
            HarnessKind::Codex => 1,
            HarnessKind::Acp => 2,
            HarnessKind::Fake => 3,
        });
        bound_harness_selects(&mut out);
        out
    }

    /// Event bus.
    #[must_use]
    pub fn bus(&self) -> &EventBus {
        &self.deps.bus
    }

    /// Status snapshot. `connections`/`subscriptions` come from the server.
    ///
    /// # Errors
    ///
    /// The store could not be read (project count).
    pub async fn status(
        &self,
        connections: u64,
        subscriptions: u64,
    ) -> ServiceResult<DaemonStatus> {
        let count = self.deps.store.read(|conn| {
            Ok(conn.query_row("SELECT COUNT(*) FROM projects", [], |row| {
                row.get::<_, i64>(0)
            })?)
        });
        let seen = *self.projects_seen.lock();
        let projects = match seen {
            Some(seen) => match tokio::time::timeout(PROJECT_COUNT_WAIT, count).await {
                Ok(count) => count?,
                Err(_) => seen,
            },
            None => count.await?,
        };
        *self.projects_seen.lock() = Some(projects);
        let bus = self.deps.bus.stats();
        let stats = self.sessions.stats();
        let sessions = stats.counters;
        let store = self.deps.store.stats();
        let canopy = self.deps.canopy.signal_counters();
        let ingest = self.deps.canopy.ingest_counters();
        // One read guard: a second one, taken behind a waiting recheck
        // writer, would deadlock on this fair lock.
        let leftovers = self.leftovers_snapshot();
        let codex_threads = self.drivers.iter().find_map(|d| d.thread_problem());
        Ok(DaemonStatus {
            daemon: self.info.clone(),
            epoch: self.deps.bus.epoch(),
            uptime_ms: u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
            rss_bytes: None,
            counters: DaemonCounters {
                connections,
                subscriptions,
                projects: u64::try_from(projects).unwrap_or(0),
                worktrees: self.worktrees.count(),
                sessions: sessions.total,
                sessions_live: sessions.live,
                sessions_running: sessions.running,
                child_processes: u64::try_from(self.deps.supervisor.live_count()).unwrap_or(0),
                events_published: bus.published,
                deltas_coalesced: bus.deltas_coalesced,
                deltas_dropped: bus.deltas_dropped,
                subscriber_resets: bus.lagged,
                git_spawns: self.deps.git.stats().spawned_total,
                children_spawned: self.deps.supervisor.spawned_total(),
                sessions_peak_live: stats.peak_live,
                evictions: stats.evictions,
                idle_parks: stats.idle_parks,
                resumes: stats.resumes,
                turns_ended: stats.turns_ended,
                item_upserts: stats.item_upserts,
                item_writes: stats.item_writes,
                item_flush_deferrals: stats.item_flush_deferrals,
                store_ops: store.ops,
                store_batches: store.batches,
                store_failed_ops: store.failed_ops,
                store_busy_us: store.busy_micros,
                store_queue_depth: u64::try_from(store.queue_depth).unwrap_or(u64::MAX),
                canopy_signals_sent: canopy.sent,
                canopy_signals_dropped: canopy.dropped,
                canopy_signals_failed: canopy.failed,
                canopy_signals_rate_limited: canopy.rate_limited,
                canopy_ingest_sent: ingest.sent,
                canopy_ingest_dropped: ingest.dropped,
                canopy_ingest_failed: ingest.failed,
            },
            mcp_http: self.mcp_http.get().cloned(),
            github: Some(self.deps.github.status()),
            caller: None,
            shared_sessions: None,
            earlier_children: leftovers.rows,
            earlier_children_total: leftovers.total,
            outside_callers_limited: leftovers.may_be_alive,
            earlier_registry_problem: leftovers.registry_problem,
            codex_threads_problem: codex_threads.as_deref().map(bounded_text),
            agent_build_error: match &self.deps.config.agent_build {
                crate::config::AgentBuild::Unavailable(error) => Some(error.clone()),
                _ => None,
            },
            store_copy: Some(Box::new(self.deps.store.copier().status())),
            in_job: self.in_job,
        })
    }

    /// Writes the `fleet::audit` line for an agent session that
    /// `[mcp_servers] agent_sign_in` let through a person-only MCP sign-in
    /// method, naming the session and the server (looked up from the attempt
    /// for wait, finish and cancel; absent for an unknown attempt).
    fn audit_agent_mcp_sign_in(&self, ctx: &RequestCtx, body: &RequestBody) {
        use RequestBody as R;
        let attempt_server = |attempt| {
            self.deps
                .mcp_servers
                .auth()
                .and_then(|auth| auth.attempt_server(attempt))
        };
        let server = match body {
            R::StartMcpSignIn { name } => Some(name.clone()),
            R::WaitMcpSignIn { attempt }
            | R::FinishMcpSignIn { attempt, .. }
            | R::CancelMcpSignIn { attempt } => attempt_server(*attempt),
            _ => None,
        };
        tracing::info!(
            target: "fleet::audit",
            method = body.method(),
            server = server.as_ref().map(tracing::field::display),
            caller = ctx.caller.kind(),
            session = ?ctx.caller.session(),
            conn = ctx.conn,
            client = ?ctx.client.name,
            "allowed: agent MCP sign-in ([mcp_servers] agent_sign_in)"
        );
    }

    /// Dispatches a service request. Connection-level methods (ping, status,
    /// shutdown, subscribe, unsubscribe) are handled by the server and are
    /// rejected here.
    pub async fn handle(&self, ctx: &RequestCtx, body: RequestBody) -> ServiceResult<ResponseBody> {
        let mut list = self.local_read_guard(ctx, &body, &self.deps.shutdown);
        self.handle_with_create_id(ctx, body, None, None, list.as_mut())
            .await
    }

    pub(crate) fn handle_with_create_id(
        &self,
        ctx: &RequestCtx,
        body: RequestBody,
        create_id: Option<SessionId>,
        lifecycle_caller: Option<&Caller>,
        list: Option<&mut LocalReadGuard>,
    ) -> impl Future<Output = ServiceResult<ResponseBody>> {
        use RequestBody as R;
        use fleet_protocol::handshake::ClientKind;
        let origin = match &body {
            R::ApplyImport { .. } => "import",
            R::AddPlugin { .. } | R::AddMarketplace { .. } | R::UpdatePlugin { .. } => "catalog",
            _ => match ctx.client.kind {
                ClientKind::Cli => "cli",
                ClientKind::Gui => "app",
                ClientKind::McpStdio | ClientKind::McpHttp => "mcp",
                _ => "other",
            },
        };
        let answer = Box::pin(self.dispatch(ctx, body, create_id, lifecycle_caller, list));
        let work = async move {
            let mut answer = answer.await;
            if let Ok(answer) = &mut answer {
                answer.hide_keys();
            }
            answer
        };
        crate::plugins::attributed(ctx, None, origin, work)
    }

    async fn dispatch(
        &self,
        ctx: &RequestCtx,
        body: RequestBody,
        create_id: Option<SessionId>,
        lifecycle_caller: Option<&Caller>,
        list: Option<&mut LocalReadGuard>,
    ) -> ServiceResult<ResponseBody> {
        use RequestBody as R;
        use ResponseBody as S;
        if self.deps.shutdown.is_cancelled() {
            return Err(ServiceError::unavailable("daemon is shutting down"));
        }
        // The connection audits and gates every request before it gets here
        // (`server::conn`); this second check covers any other way in.
        let method = body.method();
        let admitted = crate::policy::enforce(
            &ctx.caller,
            ctx.conn,
            &ctx.client,
            method,
            crate::policy::authority(&body),
            &self.deps.config.agent_grants,
        )?;
        if let R::UpdateSessionPlugins { patch, .. } | R::UpdateProjectPlugins { patch, .. } = &body
            && !patch.extensions.is_empty()
            && !matches!(ctx.caller, Caller::Person)
        {
            return Err(ServiceError::new(
                fleet_protocol::ErrorCode::Unauthorized,
                "Only the person can change extension consent.",
            ));
        }
        if admitted == crate::policy::Admitted::AgentMcpSignIn {
            self.audit_agent_mcp_sign_in(ctx, &body);
        }
        let create_and_subscribe = matches!(&body, R::CreateSessionWithTurnAndSubscribe(_));
        let create_with_turn = create_and_subscribe || matches!(&body, R::CreateSessionWithTurn(_));
        let admission = lifecycle_caller
            .filter(|caller| match caller {
                Caller::Session(_) => true,
                Caller::Unverified {
                    conflicting_session_evidence,
                } => *conflicting_session_evidence,
                _ => false,
            })
            .map(|caller| (self.reach.as_ref(), caller));
        let explicit = matches!(body, R::Steer { .. }) && ctx.meta.idempotency_key.is_some();
        let body = match body {
            R::Steer {
                session,
                input,
                source_label,
            } if explicit => {
                use fleet_protocol::SessionStateKind::{AwaitingApproval, Running};
                let options = fleet_protocol::request::SendOptions {
                    steer: true,
                    if_state: Some(vec![Running, AwaitingApproval]),
                };
                R::SendTurn {
                    session,
                    input,
                    options,
                    if_busy: fleet_protocol::request::SendTurnIfBusy::default(),
                    source_label,
                }
            }
            other => other,
        };
        #[cfg(all(
            test,
            feature = "ext-host",
            any(target_os = "linux", target_os = "macos")
        ))]
        if let R::GetSession { id } = &body {
            crate::ext_scope::tests::socket::before_session_read(*id, ctx).await;
        }
        match body {
            body @ (R::GetRemoteControl
            | R::GetRemoteMessaging
            | R::SetRemoteMessaging(_)
            | R::SetRemoteControl { .. }
            | R::OpenRemotePairing
            | R::CloseRemotePairing
            | R::DecideRemotePairing { .. }
            | R::RemoveRemoteDevice { .. }
            | R::DisconnectRemoteSession { .. }) => {
                crate::canopy::remote::handle(&self.deps.canopy.remote_control(), ctx, body).await
            }
            R::ListProjects { page } => self.projects.list(page).await.map(S::Projects),
            R::MoveProject {
                project,
                anchor,
                place,
            } => self
                .projects
                .move_project(project, anchor, place)
                .await
                .map(|()| S::Ok),
            R::MoveWorktree {
                worktree,
                anchor,
                place,
            } => self
                .worktrees
                .move_worktree(worktree, anchor, place)
                .await
                .map(|()| S::Ok),
            R::MoveSession {
                session,
                anchor,
                place,
            } => self
                .sessions
                .move_session(session, anchor, place)
                .await
                .map(|()| S::Ok),
            R::AddProject {
                name,
                source,
                default_branch,
                background,
                seed_from,
            } => {
                // Adding a project never scans the user's repository for
                // existing worktrees; `DiscoverWorktrees` does, when asked.
                self.projects
                    .add_with(ctx, name, source, default_branch, background, seed_from)
                    .await
                    .map(S::Project)
            }
            R::RetryProject { id, default_branch } => self
                .projects
                .retry_with(id, default_branch)
                .await
                .map(S::Project),
            R::UpdateProject {
                id,
                local_repo,
                source,
                reuse,
                allow_unrelated_history,
            } => self
                .projects
                .update_with_options(
                    id,
                    local_repo,
                    source,
                    reuse,
                    allow_unrelated_history,
                    &ctx.caller,
                )
                .await
                .map(S::Project),
            R::RemoveProject { id, force } => {
                // Sessions bound to a worktree of the project are normally
                // caught by "the project still has worktrees"; this also
                // covers ones that are only queued or opening.
                if self.sessions.live_in_project(id) {
                    return Err(ServiceError::conflict(
                        "sessions are live in this project; end them when their work is finished, or let the person decide",
                    ));
                }
                self.projects.remove_as(id, force, &ctx.caller).await?;
                self.sessions.acp_binding_released();
                self.attachments.sweep_requested.notify_one();
                Ok(S::Ok)
            }
            R::ListWorktrees {
                project,
                page,
                pinned,
            } => self
                .worktrees
                .list_filtered(project, page, pinned)
                .await
                .map(S::Worktrees),
            R::CreateWorktree {
                project,
                slug,
                base_ref,
                branch,
                group,
            } => self
                .worktrees
                .create_grouped(ctx, project, slug, base_ref, branch, group)
                .await
                .map(S::Worktree),
            R::RecycleWorktree {
                id,
                recyclable,
                force,
            } => self
                .recycle_worktree(ctx, id, recyclable, force, admission)
                .await
                .map(S::Worktree),
            R::ReuseWorktree {
                project,
                worktree,
                base_ref,
                branch,
                label,
                create_if_none,
                force,
            } => {
                crate::worktrees::check_reuse_supported()?;
                if let Some(entry) = self.worktrees.replay_reuse(ctx).await? {
                    Ok(S::Worktree(entry))
                } else {
                    let label = label
                        .map(|l| {
                            fleet_core::WorktreeLabel::parse(&l)
                                .map_err(|e| ServiceError::invalid(e.to_string()))
                        })
                        .transpose()?
                        .flatten();
                    let req = crate::worktrees::ReuseRequest {
                        project,
                        worktree,
                        base_ref,
                        branch,
                        label,
                        create_if_none,
                        force,
                    };
                    // Keep this cold future off the frame shared by every request.
                    Box::pin(self.reuse_worktree(ctx, req, admission))
                        .await
                        .map(S::Worktree)
                }
            }
            R::WorktreeHints { project } => {
                self.worktrees.hints(project).await.map(S::WorktreeHints)
            }
            R::RemoveWorktree { id, force } => {
                let warning = self.remove_worktree(id, force, admission).await?;
                // Its sessions' attachments go with it.
                self.attachments.sweep_requested.notify_one();
                Ok(warning
                    .filter(|_| ctx.meta.include_removal_warning)
                    .map_or(S::Ok, S::RemovalWarning))
            }
            R::ListWorktreeGroups { project } => self
                .worktrees
                .list_worktree_groups(project)
                .await
                .map(S::WorktreeGroups),
            R::SetWorktreeGroup {
                worktree,
                group,
                position,
            } => self
                .worktrees
                .set_worktree_group(worktree, group, position)
                .await
                .map(S::Worktree),
            R::UpdateWorktreeGroup {
                project,
                group,
                label,
                color,
                retain,
            } => self
                .worktrees
                .update_worktree_group(project, group, label, color, retain)
                .await
                .map(S::WorktreeGroup),
            R::RemoveWorktreeGroup {
                project,
                group,
                ungroup,
            } => self
                .worktrees
                .remove_worktree_group(project, group, ungroup)
                .await
                .map(|()| S::Ok),
            R::MoveWorktreeGroup {
                group,
                anchor,
                place,
            } => self
                .worktrees
                .move_worktree_group(group, anchor, place)
                .await
                .map(|()| S::Ok),
            R::UpdateWorktree { id, label, pinned } => self
                .worktrees
                .update_meta(id, label, pinned)
                .await
                .map(S::Worktree),
            R::GetWorktreeBase { id } => self.worktrees.read_base(id).await.map(S::WorktreeBase),
            R::SetWorktreeBase { id, base_branch } => self
                .worktrees
                .set_base(id, base_branch)
                .await
                .map(S::WorktreeBase),
            R::RefreshWorktreeStatus { ids } => {
                self.worktrees.refresh(ids.clone()).await?;
                self.deps.github.refresh(&ids);
                Ok(S::Ok)
            }
            R::DiscoverWorktrees { project } => self
                .worktrees
                .discover(project)
                .await
                .map(S::WorktreeCandidates),
            R::AttachWorktree {
                project,
                path,
                slug,
            } => self
                .worktrees
                .attach(ctx, project, path, slug)
                .await
                .map(S::Worktree),
            R::AttachWorktrees { project, paths } => self
                .worktrees
                .attach_many(ctx, project, paths)
                .await
                .map(S::WorktreesAttached),
            R::DetachWorktree { id, force } => {
                self.detach_worktree(id, force, admission).await?;
                self.attachments.sweep_requested.notify_one();
                Ok(S::Ok)
            }
            R::GithubPrView {
                repo,
                number,
                fields,
            } => {
                Box::pin(self.github_pr_view(
                    ctx,
                    list.ok_or_else(LocalReadGuard::github_refused)?,
                    &repo,
                    number,
                    &fields,
                ))
                .await
            }
            R::ListSessionMcpServers => {
                self.list_session_mcp_servers(ctx, list.ok_or_else(LocalReadGuard::refused)?)
                    .await
            }
            R::CallSessionMcpTool(call) => {
                Box::pin(self.call_session_mcp_tool(
                    ctx,
                    list.ok_or_else(LocalReadGuard::call_refused)?,
                    call,
                ))
                .await
            }
            R::RunExtension(_) => Err(ServiceError::new(
                fleet_protocol::ErrorCode::Unauthorized,
                "Extension tool call refused.",
            )),
            R::RunTool { name, args } => {
                let result = self.broker.run_read_tool(ctx, &name, args).await?;
                Ok(S::ToolResult {
                    text: result.text,
                    is_error: result.is_error,
                })
            }
            R::ListSessions { filter, page } => {
                self.sessions.list(filter, page).await.map(S::Sessions)
            }
            R::GetSessionUsage { session, page } => self
                .sessions
                .usage(session, page)
                .await
                .map(S::SessionUsage),
            R::GetSession { id } => self.sessions.get(id).await.map(S::Session),
            R::GetSessionDetail { id } => {
                let detail = self.sessions.detail(id).await?;
                let background_command = ctx.client.kind == fleet_protocol::ClientKind::Cli
                    && match ctx.caller {
                        Caller::Person => self.sessions.has_park_blocking_command(id),
                        Caller::Session(_) => {
                            let epoch = self.deps.credentials.authority_generation();
                            let auth = self.reach.authority(&ctx.caller).await;
                            auth.floor == Some(PermissionMode::FullAccess)
                                && self.reach.verified_sender(&ctx.caller, &auth)
                                && self.sessions.has_park_blocking_command(id)
                                && self.reach.authority_settled(epoch)
                        }
                        _ => false,
                    };
                Ok(S::SessionDetail(Box::new(SessionDetail {
                    session: detail.session,
                    pending_approvals: detail.pending_approvals,
                    capabilities: detail.capabilities,
                    plugins: detail.plugins,
                    stale_legacy_owner: detail.stale_legacy_owner,
                    fork_commit_unconfirmed: detail.fork_commit_unconfirmed,
                    dispatch_blocked: detail.dispatch_blocked,
                    dispatch_unconfirmed: detail.dispatch_unconfirmed,
                    dispatch_repair: detail.dispatch_repair,
                    last_turn_user_item: detail.last_turn_user_item,
                    last_turn_hosted_message_id: detail.last_turn_hosted_message_id,
                    running_turn_user_item: detail.running_turn_user_item,
                    running_turn_hosted_message_id: detail.running_turn_hosted_message_id,
                    background_command,
                })))
            }
            R::ListHarnesses => Ok(S::Harnesses(self.harnesses().await)),
            R::CreateSession(req)
            | R::CreateSessionWithTurn(req)
            | R::CreateSessionWithTurnAndSubscribe(req) => {
                if create_and_subscribe != create_id.is_some() {
                    return Err(ServiceError::invalid(
                        "this create requires a connection subscription",
                    ));
                }
                let receipt = Box::pin(self.sessions.create_with_authority_for_method(
                    ctx,
                    req,
                    &self.reach,
                    create_id,
                    method,
                ))
                .await?;
                Ok(if create_with_turn || ctx.meta.include_initial_turn {
                    S::SessionCreated(receipt)
                } else {
                    S::Session(receipt.session)
                })
            }
            R::SendTurn {
                session,
                mut input,
                options,
                if_busy,
                source_label,
            } => {
                let hold_policy = ctx.hold_policy(&input, &options, if_busy)?;
                if let Some(source) = ctx.sent_source(source_label.as_deref()) {
                    input.meta.set_source(source);
                }
                let auth = self.reach.authority(&ctx.caller).await;
                self.reach.check_reach(&auth, session).await?;
                let files = Box::pin(self.limit_files(&auth, &mut input)).await;
                let keyed = ctx.meta.idempotency_key.is_some()
                    && (ctx.caller.is_person() || self.reach.verified_sender(&ctx.caller, &auth));
                let guard =
                    request_send_guard(&self.reach, &ctx.caller, session, keyed, files, None);
                let before = self.scheduled.usage_mark(session);
                let mut send = None;
                let continuation = if keyed || ctx.caller.is_person() {
                    Box::pin(
                        self.broker
                            .route_send(ctx, session, &input, &options, if_busy, &mut send),
                    )
                    .await
                } else {
                    Ok(None)
                };
                if keyed && let Some(check) = &guard {
                    check().await.map_err(ServiceError::not_sent)?;
                }
                let replay = async |turn| {
                    if ctx.replayed_turn_replies {
                        let state = self.sessions.turn_replay(session, turn).await?;
                        return Ok(S::TurnReplayed { turn, state });
                    }
                    if explicit {
                        return Ok(S::Ok);
                    }
                    Ok(S::TurnStarted { turn })
                };
                let response = match continuation? {
                    Some(crate::broker::PersonSendResponse::Replayed(turn)) => {
                        let reply = replay(turn).await;
                        if let Some(check) = guard {
                            check().await.map_err(ServiceError::not_sent)?;
                        }
                        return reply;
                    }
                    Some(crate::broker::PersonSendResponse::QueueReplay(turn, queue_position)) => {
                        return Ok(S::TurnQueued {
                            turn,
                            queue_position,
                        });
                    }
                    Some(crate::broker::PersonSendResponse::Started(turn)) => {
                        S::TurnStarted { turn }
                    }
                    Some(crate::broker::PersonSendResponse::Queued {
                        turn,
                        queue_position,
                    }) => S::TurnQueued {
                        turn,
                        queue_position,
                    },
                    None => {
                        let result = Box::pin(self.sessions.submit_send(
                            ctx,
                            session,
                            input,
                            options,
                            guard.clone(),
                            (hold_policy, send.clone()),
                        ))
                        .await;
                        if let (Some((binding, _owner)), Err(error)) = (send, &result) {
                            let stored = self
                                .broker
                                .stored_send(session, &binding, Some(error))
                                .await;
                            let reply = match stored {
                                Ok(Some(turn)) => replay(turn).await,
                                Ok(None) => Err(error.clone()),
                                Err(reason) => Err(reason),
                            };
                            if let Some(check) = guard
                                && check().await.is_err()
                            {
                                if error.message == "send_key_in_use" {
                                    return Err(ServiceError::conflict("send refused").not_sent());
                                }
                                return Err(error.clone());
                            }
                            return reply;
                        }
                        let (turn, held) = result?;
                        if held {
                            return Ok(S::TurnHeld {
                                turn,
                                message: fleet_protocol::response::HELD_TURN_MESSAGE.into(),
                            });
                        }
                        S::TurnStarted { turn }
                    }
                };
                self.scheduled.supersede_usage_resume(session, before).await;
                Ok(if explicit { S::Ok } else { response })
            }
            R::Steer {
                session,
                mut input,
                source_label,
            } => {
                if let Some(source) = ctx.sent_source(source_label.as_deref()) {
                    input.meta.set_source(source);
                }
                let auth = self.reach.authority(&ctx.caller).await;
                self.reach.check_reach(&auth, session).await?;
                let files = Box::pin(self.limit_files(&auth, &mut input)).await;
                let guard =
                    request_send_guard(&self.reach, &ctx.caller, session, false, files, None);
                let _staged = self
                    .attachments
                    .staged_uploads_for(
                        session,
                        Some(input.attachments.clone()),
                        input.meta.is_stored_only(),
                    )
                    .await
                    .map_err(ServiceError::not_sent)?;
                let (input, undo) = self
                    .attach(session, input)
                    .await
                    .map_err(ServiceError::not_sent)?
                    .into_parts();
                #[cfg(feature = "test-support")]
                let test_gate = self
                    .steer_test_gate
                    .armed
                    .swap(false, std::sync::atomic::Ordering::AcqRel);
                #[cfg(feature = "test-support")]
                if test_gate {
                    self.steer_test_gate.authorized.notify_one();
                    self.steer_test_gate.proceed.notified().await;
                }
                let before = self.scheduled.usage_mark(session);
                let provenance = ctx.caller.provenance();
                let steered = self
                    .sessions
                    .steer_explicit_guarded(session, input, provenance, guard)
                    .await;
                if steered.as_ref().is_err_and(|error| error.not_sent) {
                    self.attachments.undo(undo).await?;
                } else if steered.is_ok() {
                    self.scheduled.supersede_usage_resume(session, before).await;
                }
                steered.map(|()| S::Ok)
            }
            R::StageAttachment {
                session,
                name,
                data,
            } => {
                self.attachable(session).await?;
                self.attachments
                    .stage(session, name, data)
                    .await
                    .map(S::AttachmentStaged)
            }
            R::CopyStore => crate::daily_copy::ask(self.deps.store.clone(), self.started.elapsed())
                .await
                .map(|()| S::Ok),
            R::DiscardStagedUploads { session } => {
                self.sessions.get(session).await?;
                self.attachments.staged_uploads(session, None).await?;
                Ok(S::Ok)
            }
            R::Interrupt { session, scope } => self
                .sessions
                .interrupt_from_request(session, scope, admission)
                .await
                .map(|()| S::Ok),
            R::DismissPlan { session, request } => {
                let auth = self.reach.authority(&ctx.caller).await;
                self.reach.check_approval(&auth, session).await?;
                self.sessions.dismiss_plan(session, request).await?;
                Ok(S::Ok)
            }
            R::RespondApproval {
                session,
                request,
                decision,
            } => {
                let auth = self.reach.authority(&ctx.caller).await;
                self.reach.check_approval(&auth, session).await?;
                // Asked again where the session takes the answer. Its own session was refused
                // above: the open for this answer can put another one into its process.
                let (reach, caller) = (Arc::clone(&self.reach), ctx.caller.clone());
                let guard: SendGuard = Arc::new(move || {
                    let (reach, caller) = (Arc::clone(&reach), caller.clone());
                    Box::pin(async move {
                        let auth = reach.authority(&caller).await;
                        let full = PermissionMode::FullAccess;
                        crate::reach::Reach::check_mode(&auth, full, "answer an approval")?;
                        reach.check_reach(&auth, session).await
                    })
                });
                // An open for the answer is compared like an explicit resume.
                let guard = (guard, (&self.reach, &auth, &ctx.caller));
                let guard = matches!(ctx.caller, Caller::Session(_)).then_some(guard);
                self.sessions
                    .respond_from(session, request, decision, (&ctx.caller, guard))
                    .await
                    .map(|()| S::Ok)
            }
            R::BackgroundJob { session, action } => {
                self.sessions
                    .background_job(&self.reach, ctx, session, action)
                    .await
            }
            R::BackgroundCommand(command) => Box::pin(self.run_background_command(ctx, command))
                .await
                .map(S::BackgroundJob),
            R::ParkSession { id } => self
                .sessions
                .close_from_request(
                    ctx,
                    id,
                    fleet_protocol::StopScope::Session,
                    fleet_harness::CloseMode::Park,
                    admission,
                )
                .await
                .map(|()| S::Ok),
            R::StopSession { id, scope } => {
                Box::pin(self.broker.stop_session_request(ctx, id, scope, admission)).await?;
                Ok(S::Ok)
            }
            R::ResumeSession { id, scope } => {
                let auth = self.reach.authority(&ctx.caller).await;
                self.sessions
                    .resume_with_authority(ctx, id, scope, &auth)
                    .await
                    .map(S::Resumed)
            }
            R::ForkSession { id } => {
                let auth = self.reach.authority(&ctx.caller).await;
                Box::pin(
                    self.sessions
                        .fork_with_authority(ctx, id, &self.reach, &auth),
                )
                .await
                .map(S::Session)
            }
            R::ForkFreshHistory { id } => Box::pin(self.sessions.fresh_fork(ctx, id))
                .await
                .map(S::Session),
            R::PreviewDispatchRepair { session } => {
                self.sessions.preview_dispatch_repair(ctx, session).await
            }
            R::RepairDispatch {
                challenge,
                session,
                turn,
            } => Box::pin(
                self.sessions
                    .repair_dispatch(ctx, challenge, &session, &turn),
            )
            .await
            .map(S::DispatchRepaired),
            R::GetDispatchRepairOutcome {
                session,
                turn,
                attempt,
            } => self
                .sessions
                .dispatch_repair_outcome(ctx, session, turn, attempt)
                .await
                .map(S::DispatchRepairOutcome),
            R::CompactSession {
                id,
                instructions,
                confirm,
                observe,
            } => {
                // An agent compacts only a session it may reach (its own
                // included), checked now and again right before it starts.
                let auth = self.reach.authority(&ctx.caller).await;
                self.reach.check_reach(&auth, id).await?;
                let request = crate::sessions::CompactRequest {
                    instructions,
                    confirm,
                    provenance: ctx.caller.provenance(),
                    guard: request_send_guard(&self.reach, &ctx.caller, id, false, false, None),
                };
                let own = ctx.caller.session() == Some(&id);
                self.sessions
                    .compact_request(id, request, observe, own, ctx)
                    .await
            }
            R::RepairCompactionMarker { session, apply } => {
                self.sessions
                    .repair_compaction_marker(ctx, session, apply)
                    .await
            }
            R::GetTranscript {
                session,
                page,
                before,
            } => self
                .sessions
                .transcript_paged(session, page, before)
                .await
                .map(S::Transcript),
            R::UpdateSession {
                id,
                title,
                hidden,
                tab_order,
                pinned,
                focus,
            } => {
                // The same reach rule as `UpdateSessionSettings`, for every field.
                let auth = self.reach.authority(&ctx.caller).await;
                self.reach.check_reach(&auth, id).await?;
                if focus == Some(true) {
                    let row = self.sessions.get(id).await?;
                    let caps = self
                        .drivers
                        .get(row.harness.kind)
                        .map(|d| d.capabilities(row.harness.agent.as_deref()))
                        .unwrap_or_default();
                    let granted = self.sessions.fleet_tools(id);
                    if let Some(reason) = self.broker.focus_unavailable(&row, &caps, granted) {
                        return Err(crate::sessions::focus::unsupported(reason));
                    }
                }
                self.sessions
                    .update_with_pin(id, title, hidden, tab_order, pinned, focus)
                    .await
                    .map(S::Session)
            }
            R::UpdateSessionSettings {
                id,
                model,
                reasoning_effort,
                permission_mode,
                speed,
                handoff,
            } => {
                if let Some(change) = handoff {
                    // Boxed: inline, its state would size every request's future.
                    return Box::pin(self.handoff_request(
                        ctx,
                        id,
                        change,
                        (model, reasoning_effort),
                        permission_mode.is_some() || speed.is_some(),
                    ))
                    .await;
                }
                let caller = &ctx.caller;
                let guard =
                    request_send_guard(&self.reach, caller, id, false, false, permission_mode);
                if let Some(check) = &guard {
                    check().await?;
                }
                // Boxed: a settings edit is rare, and its row patch would size
                // every request's future.
                Box::pin(self.sessions.update_settings_from(
                    (caller, guard),
                    id,
                    model,
                    reasoning_effort,
                    permission_mode,
                    speed,
                ))
                .await
                .map(S::Session)
            }
            R::UpdateSessionEndpoint { id, endpoint } => {
                let auth = self.reach.authority(&ctx.caller).await;
                self.reach.check_reach(&auth, id).await?;
                self.sessions
                    .update_endpoint_from(&ctx.caller, id, endpoint)
                    .await
                    .map(S::Session)
            }
            R::RepairAcpBinding { id } => {
                self.sessions.repair_acp_binding(id).await.map(S::Session)
            }
            R::AcpFences { after, retry } => {
                if let Some(attempt) = retry {
                    if after.is_some() {
                        return Err(ServiceError::invalid(
                            "select an ACP fence cursor or retry, not both",
                        ));
                    }
                    self.sessions.retry_acp_fence(attempt).await.map(|()| S::Ok)
                } else {
                    self.sessions.acp_fences(after).await.map(S::AcpFences)
                }
            }
            R::ReaffirmModelChoice { id, revision } => {
                if !ctx.caller.is_person() {
                    return Err(ServiceError::new(
                        fleet_protocol::error::ErrorCode::Unauthorized,
                        "only the person can reaffirm a model choice",
                    ));
                }
                self.sessions
                    .reaffirm_model_choice(id, revision)
                    .await
                    .map(S::Session)
            }
            R::ReorderTabs { worktree, sessions } => self
                .sessions
                .reorder_tabs(worktree, sessions)
                .await
                .map(|()| S::Ok),
            R::ListDelegations { parent, page } => self
                .broker
                .list_rows(parent, page)
                .await
                .map(S::Delegations),
            R::ListDelegationDelivery { parent, page } => self
                .broker
                .list_delivery(parent, page)
                .await
                .map(S::DelegationDelivery),
            R::ListQueuedDelegations { page } => self
                .broker
                .list_queued(&page)
                .map(|page| S::Delegations(page.map_items(fleet_protocol::DelegationRow::from))),
            R::GetBlob {
                blob,
                offset,
                limit,
            } => {
                let dir = self.deps.paths.blobs.clone();
                tokio::task::spawn_blocking(move || {
                    crate::blobs::read_chunk(&dir, &blob, offset, limit)
                })
                .await
                .map_err(|e| ServiceError::internal(format!("blob read task failed: {e}")))?
                .map(S::Blob)
                .map_err(ServiceError::from)
            }
            R::ListMcpServerUsage { name } => self
                .deps
                .plugins
                .mcp_usage(&name, |id| self.sessions.is_live(id))
                .await
                .map(S::McpServerUsage),
            R::StartMcpSignIn { name } => self
                .deps
                .mcp_servers
                .auth()
                .ok_or_else(|| ServiceError::internal("MCP OAuth service unavailable"))?
                .start(name)
                .await
                .map(S::McpSignInStarted),
            R::WaitMcpSignIn { attempt } => {
                let auth = self
                    .deps
                    .mcp_servers
                    .auth()
                    .ok_or_else(|| ServiceError::internal("MCP OAuth service unavailable"))?;
                tokio::select! {
                    biased;
                    () = ctx.cancel.cancelled() => Err(ServiceError::new(
                        fleet_protocol::error::ErrorCode::Unavailable, "MCP sign-in wait cancelled")),
                    result = auth.wait(attempt) => result.map(S::McpSignInResult),
                }
            }
            R::FinishMcpSignIn {
                attempt,
                callback_url,
            } => self
                .deps
                .mcp_servers
                .auth()
                .ok_or_else(|| ServiceError::internal("MCP OAuth service unavailable"))?
                .finish(attempt, callback_url)
                .await
                .map(S::McpSignInResult),
            R::CancelMcpSignIn { attempt } => self
                .deps
                .mcp_servers
                .auth()
                .ok_or_else(|| ServiceError::internal("MCP OAuth service unavailable"))?
                .cancel(attempt)
                .await
                .map(|()| S::Ok),
            R::McpSignOut { name } => self
                .deps
                .mcp_servers
                .auth()
                .ok_or_else(|| ServiceError::internal("MCP OAuth service unavailable"))?
                .sign_out(name)
                .await
                .map(S::McpSignOutResult),
            R::GetCanopyAccount => Ok(S::CanopyAccount(self.deps.canopy.account().await)),
            R::SetCanopyTelemetry { turn_signal } => self
                .deps
                .canopy
                .set_telemetry(turn_signal)
                .await
                .map(S::CanopyAccount),
            R::SetCanopyIngest { ingest } => self
                .deps
                .canopy
                .set_ingest(ingest)
                .await
                .map(S::CanopyAccount),
            R::RefreshCanopyAccount => self.deps.canopy.refresh().await.map(S::CanopyAccount),
            R::OpenCanopyWeb { path } => {
                self.deps.canopy.open_web(path).await.map(S::CanopyWebLink)
            }
            R::StartCanopySignIn => self.deps.canopy.start().await.map(S::CanopySignInStarted),
            R::WaitCanopySignIn { attempt } => {
                tokio::select! {
                    biased;
                    () = ctx.cancel.cancelled() => Err(ServiceError::unavailable("Canopy sign-in wait cancelled")),
                    result = self.deps.canopy.wait(attempt) => result.map(S::CanopySignInResult),
                }
            }
            R::FinishCanopySignIn {
                attempt,
                callback_url,
            } => self
                .deps
                .canopy
                .finish(attempt, callback_url)
                .await
                .map(S::CanopySignInResult),
            R::CancelCanopySignIn { attempt } => {
                self.deps.canopy.cancel(attempt).await.map(|()| S::Ok)
            }
            R::CanopySignOut(options) => self
                .deps
                .canopy
                .sign_out(options.unwrap_or_default().force)
                .await
                .map(S::CanopySignedOut),
            R::ListMcpServers => self.deps.mcp_servers.list().await.map(S::McpServers),
            R::GetMcpServer { name } => self.deps.mcp_servers.get(&name).await.map(S::McpServer),
            R::PutMcpServer {
                config,
                expected_revision,
            } => self
                .deps
                .mcp_servers
                .put(config, expected_revision)
                .await
                .map(S::McpServer),
            R::RemoveMcpServer { name } => self.deps.mcp_servers.remove(name).await.map(|()| S::Ok),
            R::SetMcpServerSecret {
                name,
                slot,
                value,
                expected_revision,
            } => self
                .deps
                .mcp_servers
                .set_secret(
                    name,
                    slot,
                    fleet_harness::endpoint::Secret::new(value.expose()),
                    expected_revision,
                )
                .await
                .map(S::McpServer),
            R::ClearMcpServerSecret {
                name,
                slot,
                expected_revision,
            } => self
                .deps
                .mcp_servers
                .clear_secret(name, slot, expected_revision)
                .await
                .map(S::McpServer),
            R::ListEndpoints => {
                let mut profiles = self.deps.endpoints.list().await?;
                if let Some(agent) = self
                    .drivers
                    .get(HarnessKind::Acp)
                    .and_then(|driver| driver.default_agent())
                    && let Some(profile) = profiles.iter_mut().find(|profile| {
                        profile.default_for_agents.iter().any(|harness| {
                            harness.kind == HarnessKind::Acp
                                && harness.agent.as_deref() == Some(agent.as_str())
                        })
                    })
                {
                    profile
                        .default_for_agents
                        .push(HarnessRef::new(HarnessKind::Acp));
                }
                Ok(S::Endpoints(profiles))
            }
            R::PutEndpoint { profile } => self.deps.endpoints.put(profile).await.map(S::Endpoint),
            R::RemoveEndpoint { id } => self.deps.endpoints.remove(id).await.map(|()| S::Ok),
            R::TestEndpoint { id } => self.deps.endpoints.test(id).await.map(S::EndpointTest),
            R::GetSessionRoute { id } => {
                // Reject unknown sessions rather than answering "no route".
                self.sessions.get(id).await?;
                Ok(S::SessionRoute(self.deps.endpoints.route_stats(id)))
            }
            R::ListPlugins => self.deps.plugins.list_shown().await.map(S::Plugins),
            R::ListExtensionApprovals { .. } | R::EditExtensionApproval { .. }
                if !matches!(ctx.caller, Caller::Person) =>
            {
                Err(ServiceError::new(
                    fleet_protocol::ErrorCode::Unauthorized,
                    "Only the local person can manage extension approvals.",
                ))
            }
            R::ListExtensionApprovals { after } => self
                .deps
                .plugins
                .approvals(ctx, after)
                .await
                .map(S::ExtensionApprovals),
            R::EditExtensionApproval { key, action } => self
                .deps
                .plugins
                .edit_approval(key, action)
                .await
                .map(S::ExtensionApprovalEdited),
            R::AddPlugin { source } => {
                let (entry, change) = self.deps.plugins.add(source).await?;
                self.sessions
                    .plugins_catalog_changed(change.affected_sessions)
                    .await;
                Ok(S::Plugin(entry))
            }
            R::RemovePlugin { name, delete_lists } => {
                let plugins = &self.deps.plugins;
                let change = plugins.remove_with_lists(&name, delete_lists).await?;
                self.sessions
                    .plugins_catalog_changed(change.affected_sessions)
                    .await;
                Ok(S::Ok)
            }
            R::AddMarketplace { source, only } => {
                let (entries, change) = self.deps.plugins.add_marketplace(source, &only).await?;
                self.sessions
                    .plugins_catalog_changed(change.affected_sessions)
                    .await;
                Ok(S::Plugins(entries))
            }
            R::PreviewMarketplace { source } => self
                .deps
                .plugins
                .preview_marketplace(source)
                .await
                .map(S::MarketplacePreview),
            R::UpdatePlugin { name } => {
                let (update, change) = self.deps.plugins.update(&name).await?;
                self.sessions
                    .plugins_catalog_changed(change.affected_sessions)
                    .await;
                Ok(S::PluginUpdated(update))
            }
            R::ListPluginUsage => {
                let sessions = &self.sessions;
                self.deps
                    .plugins
                    .usage(|id| sessions.is_live(id))
                    .await
                    .map(S::PluginUsage)
            }
            R::GetSessionPlugins { session } => {
                self.sessions.plugins(session).await.map(S::SessionPlugins)
            }
            R::GetSessionCommands { session } => self
                .sessions
                .commands(session)
                .await
                .map(S::SessionCommands),
            R::SetSessionPlugins {
                session,
                enabled_plugins,
                disabled_skills,
                mcp_servers,
            } => {
                let auth = self.reach.authority(&ctx.caller).await;
                self.reach.check_reach(&auth, session).await?;
                self.sessions
                    .change_plugins_from(
                        session,
                        SelectionChange::ReplaceKeepingMcp {
                            selection: PluginSelection {
                                enabled: enabled_plugins,
                                disabled_skills,
                                ..Default::default()
                            },
                            mcp_servers,
                        },
                        &ctx.caller,
                    )
                    .await
                    .map(S::SessionPlugins)
            }
            R::UpdateSessionPlugins { session, patch } => {
                let auth = self.reach.authority(&ctx.caller).await;
                self.reach.check_reach(&auth, session).await?;
                self.sessions
                    .change_plugins_from(session, SelectionChange::Patch(patch), &ctx.caller)
                    .await
                    .map(S::SessionPlugins)
            }
            R::GetProjectPlugins { project } => {
                self.projects.get(project).await?;
                Ok(S::ProjectPlugins(
                    self.deps
                        .plugins
                        .project_selection(project)
                        .await?
                        .selection
                        .into(),
                ))
            }
            R::SetProjectPlugins {
                project,
                selection,
                mcp_servers,
            } => {
                self.projects.get(project).await?;
                self.deps
                    .plugins
                    .change_project_selection(
                        project,
                        SelectionChange::ReplaceKeepingMcp {
                            selection,
                            mcp_servers,
                        },
                    )
                    .await
                    .map(|record| S::ProjectPlugins(record.selection.into()))
            }
            R::UpdateProjectPlugins { project, patch } => {
                use fleet_protocol::response::ProjectPluginsReply;
                self.projects.get(project).await?;
                let plugins = &self.deps.plugins;
                let ids = patch.disabled_extensions().cloned().collect();
                let change = SelectionChange::Patch(patch);
                let _guard = plugins.selection_lock().lock_owned().await;
                let record = plugins.change_project_locked(project, change).await?;
                let selection = record.selection;
                let copies = plugins.copy_report(project, ids).await;
                Ok(S::ProjectPlugins(ProjectPluginsReply { selection, copies }))
            }
            R::DetectImports {
                source,
                extra_roots,
            } => self
                .imports
                .detect(source, extra_roots)
                .await
                .map(S::ImportInstalls),
            R::ScanImport { source, root } => {
                self.imports.scan(source, &root).await.map(S::ImportPlan)
            }
            R::ApplyImport {
                source,
                root,
                items,
                options,
            } => {
                // An import adds many plugins: announce each catalog it
                // changed once, when it is done.
                crate::catalog_events::batched(
                    &self.deps.catalogs,
                    // Avoid carrying the cold import future in every request's frame.
                    Box::pin(self.imports.apply(ctx, source, &root, items, options)),
                )
                .await
                .map(S::ImportReport)
            }
            R::GetClaudeSettingSources => {
                Ok(S::ClaudeSettingSources(self.deps.setting_sources.info()))
            }
            R::SetClaudeSettingSources { sources } => self
                .deps
                .setting_sources
                .set(sources)
                .await
                .map(S::ClaudeSettingSources),
            R::GetOnRestart => Ok(S::OnRestart(self.deps.on_restart.info())),
            R::GetUsageResume => Ok(S::UsageResume(self.deps.usage_resume.info())),
            R::SetUsageResume { enabled } => self
                .deps
                .usage_resume
                .set(enabled)
                .await
                .map(S::UsageResume),
            R::ScheduleSend {
                session,
                input,
                options,
                due_at,
                every_s,
            } => {
                let send = self
                    .scheduled
                    .schedule(ctx, session, input, options, due_at, every_s)
                    .await?;
                Ok(S::ScheduledSend(Box::new(send)))
            }
            R::ListScheduledSends {
                session,
                states,
                page,
            } => self
                .scheduled
                .list(session, states, page)
                .await
                .map(S::ScheduledSends),
            R::GetScheduledSend { id } => self
                .scheduled
                .get(id)
                .await
                .map(|send| S::ScheduledSend(Box::new(send))),
            R::UpdateScheduledSend {
                id,
                due_at,
                text,
                expected_revision,
            } => self
                .scheduled
                .update_by(
                    ctx,
                    id,
                    crate::scheduled::ScheduledUpdate {
                        due_at,
                        text,
                        expected_revision,
                    },
                )
                .await
                .map(|send| S::ScheduledSend(Box::new(send))),
            R::CancelScheduledSend { id } => self
                .scheduled
                .cancel_by(ctx, id)
                .await
                .map(|send| S::ScheduledSend(Box::new(send))),
            R::SetOnRestart { on_restart } => {
                self.deps.on_restart.set(on_restart).await.map(S::OnRestart)
            }
            R::ResumeInterrupted {
                sessions,
                all,
                continue_turns,
                cause,
            } => self
                .sessions
                .resume_interrupted_filtered(
                    ctx,
                    &self.broker,
                    sessions,
                    all,
                    continue_turns,
                    cause,
                    &self.reach,
                )
                .await
                .map(S::InterruptedOutcome),
            R::DismissInterrupted {
                sessions,
                all,
                cause,
            } => self
                .sessions
                .dismiss_interrupted_filtered(ctx, sessions, all, cause, &self.reach)
                .await
                .map(S::InterruptedOutcome),
            R::GetLimits => Ok(S::Limits(self.deps.limits.info())),
            R::SetLimits { changes } => {
                let changes = LimitChanges::parse(&changes)?;
                let (info, changed) = self.deps.limits.set(changes, &ctx.caller).await?;
                if changed {
                    // A higher cap admits what waits at once: the live
                    // sessions first, so delegates the trees admit next find
                    // the room.
                    self.sessions.limits_changed();
                    self.broker.limits_changed();
                }
                Ok(S::Limits(info))
            }
            R::GetAccountProxy => Ok(S::AccountProxy(self.deps.endpoints.account_proxy())),
            R::SetAccountProxy { url, key } => self
                .deps
                .endpoints
                .set_account_proxy(&url, key)
                .await
                .map(S::AccountProxyResult),
            R::TestAccountProxy => self
                .deps
                .endpoints
                .test_account_proxy()
                .await
                .map(S::AccountProxyResult),
            R::RemoveAccountProxy => self
                .deps
                .endpoints
                .remove_account_proxy()
                .await
                .map(|()| S::Ok),
            // These create a subscription, which only the connection can own.
            R::Ping
            | R::DaemonStatus
            | R::Shutdown
            | R::Subscribe { .. }
            | R::Unsubscribe { .. }
            | R::OpenSession { .. } => Err(ServiceError::invalid(
                "connection-level method routed to the kernel",
            )),
        }
    }

    /// Resolves what `input` attaches for `session` (copies made; see
    /// [`Attachments::resolve`]). Input without attachments costs nothing.
    async fn attach(&self, session: SessionId, input: TurnInput) -> ServiceResult<Resolved> {
        let row = if !input.attachments.is_empty() {
            self.attachable(session).await?
        } else if input
            .content
            .iter()
            .any(crate::attachments::is_local_reference)
        {
            self.sessions.get(session).await?
        } else {
            return self.attachments.resolve(session, input).await;
        };
        self.attachments
            .resolve_with_privacy(
                session,
                input,
                false,
                Some((
                    self.worktrees.clone(),
                    crate::attachments::ReferenceScope::new(&row, row.harness.kind),
                )),
            )
            .await
    }

    /// Fails unless `session` exists and its harness takes attachments.
    async fn attachable(&self, session: SessionId) -> ServiceResult<fleet_core::model::Session> {
        let row = self.sessions.get(session).await?;
        let takes = self
            .drivers
            .get(row.harness.kind)
            .is_some_and(|d| d.capabilities(row.harness.agent.as_deref()).attachments);
        if takes {
            Ok(row)
        } else {
            Err(ServiceError::unsupported(
                "this session's agent cannot take attached files",
            ))
        }
    }

    /// Compares the caller, drains, compares again (no session can come in now), and stops all.
    async fn stop_for_force(
        &self,
        id: WorktreeId,
        admission: Option<(&crate::reach::Reach, &Caller)>,
    ) -> ServiceResult<ClearWorktreeDraining> {
        self.sessions.check_worktree(id, admission).await?;
        self.worktrees.begin_draining(id)?;
        let worktrees = Arc::clone(&self.worktrees);
        let draining = ClearWorktreeDraining { worktrees, id };
        let compared = self.sessions.check_worktree(id, admission).await?;
        self.sessions.stop_in_worktree(id, compared).await?;
        Ok(draining)
    }

    /// Marks a worktree recyclable (or clears the mark). Forced: drain,
    /// stop its sessions, then mark, like a forced removal.
    async fn recycle_worktree(
        &self,
        ctx: &RequestCtx,
        id: WorktreeId,
        recyclable: bool,
        force: bool,
        admission: Option<(&crate::reach::Reach, &Caller)>,
    ) -> ServiceResult<fleet_protocol::response::WorktreeEntry> {
        // A keyed retry replays before anything is drained or stopped: by
        // then the worktree may be back in use by another task.
        let key = crate::worktrees::WorktreeService::recycle_key(ctx);
        let _key = match &key {
            Some(key) => Some(self.worktrees.lock_key(key).await),
            None => None,
        };
        if let Some(key) = &key
            && let Some(entry) = self.worktrees.replay_recycle(key).await?
        {
            return Ok(entry);
        }
        if recyclable && force {
            let row = self.worktrees.get(id).await?;
            if row.origin.is_attached() {
                return Err(ServiceError::invalid(
                    "attached worktrees cannot be recycled or reused",
                ));
            }
            if !matches!(&row.state, WorktreeState::Ready) {
                return Err(ServiceError::conflict("worktree is not ready"));
            }
            let _draining = Box::pin(self.stop_for_force(id, admission)).await?;
            return self
                .worktrees
                .recycle_keyed(key, id, recyclable, force)
                .await;
        }
        self.worktrees
            .recycle_keyed(key, id, recyclable, force)
            .await
    }

    /// Takes over a recyclable worktree for a new task (see
    /// `WorktreeService::reuse`).
    async fn reuse_worktree(
        &self,
        ctx: &RequestCtx,
        req: crate::worktrees::ReuseRequest,
        admission: Option<(&crate::reach::Reach, &Caller)>,
    ) -> ServiceResult<fleet_protocol::response::WorktreeEntry> {
        crate::worktrees::check_reuse_supported()?;
        if let Some(entry) = self.worktrees.replay_reuse(ctx).await? {
            return Ok(entry);
        }
        let origin = crate::worktrees::creation_origin(ctx, fleet_core::model::CreationKind::Reuse);
        if req.force
            && let Some(id) = req.worktree
        {
            let row = self.worktrees.get(id).await?;
            if row.origin.is_attached() {
                return Err(ServiceError::invalid(
                    "attached worktrees cannot be recycled or reused",
                ));
            }
            if row.project_id != req.project {
                return Err(ServiceError::invalid("worktree belongs to another project"));
            }
            let failed_reuse = matches!(&row.state, WorktreeState::Failed { .. })
                && row
                    .created_by
                    .as_ref()
                    .is_some_and(|created| created.kind == fleet_core::model::CreationKind::Reuse);
            if !matches!(&row.state, WorktreeState::Ready) && !failed_reuse {
                return Err(ServiceError::conflict("worktree is not ready"));
            }
            let _draining = self.stop_for_force(id, admission).await?;
            let entry = self.worktrees.reuse(ctx, origin, req).await?;
            self.sessions.acp_binding_released();
            return Ok(entry);
        }
        let entry = self.worktrees.reuse(ctx, origin, req).await?;
        self.sessions.acp_binding_released();
        Ok(entry)
    }

    /// Removes a worktree, coordinating with the sessions that use it through
    /// the worktree lease.
    ///
    /// - Not forced: `WorktreeService::remove` refuses while any session holds
    ///   a lease (queued, opening or live), and checks for local changes.
    /// - Forced: mark the worktree draining first (no new session can lease
    ///   it), stop every session holding it — including ones still queued for
    ///   admission or opening — wait until the leases are gone, then remove.
    ///   If anything fails the draining mark is cleared, so the worktree is
    ///   usable again.
    async fn remove_worktree(
        &self,
        id: WorktreeId,
        force: bool,
        admission: Option<(&crate::reach::Reach, &Caller)>,
    ) -> ServiceResult<Option<String>> {
        // Checked before anything is drained or stopped: an attached
        // worktree is the user's, so a forced removal must not even stop its
        // sessions.
        if self.worktrees.get(id).await?.origin.is_attached() {
            return Err(ServiceError::invalid(
                "this worktree is attached from your own repository and is never deleted by \
                 fleet; detach it instead",
            ));
        }
        let mut draining = None;
        if force {
            draining = Some(Box::pin(self.stop_for_force(id, admission)).await?);
        }
        let warning = self.worktrees.remove(id, force).await?;
        drop(draining);
        self.sessions.acp_binding_released();
        if !force {
            self.sessions.stop_worktree_jobs(id).await;
        }
        if let Err(error) = self.sessions.clear_removed_worktree_usage(id).await {
            tracing::warn!(worktree = %id, %error, "could not clear usage limits after worktree removal");
        }
        Ok(warning)
    }

    /// Stops tracking an attached worktree (the checkout is never touched).
    ///
    /// Not forced: refused while any session holds a lease. Forced: drain
    /// first (no new leases), stop the sessions, wait for the leases, then
    /// detach; the draining mark is cleared again if anything fails.
    async fn detach_worktree(
        &self,
        id: WorktreeId,
        force: bool,
        admission: Option<(&crate::reach::Reach, &Caller)>,
    ) -> ServiceResult<()> {
        // Checked before anything is drained or stopped: detaching a worktree
        // fleet owns is refused, and must not have stopped its sessions first.
        if !self.worktrees.get(id).await?.origin.is_attached() {
            return Err(ServiceError::invalid(
                "this worktree is owned by fleet; use remove instead of detach",
            ));
        }
        if !force {
            self.worktrees.detach(id, false).await?;
            self.sessions.acp_binding_released();
            return Ok(());
        }
        let _draining = Box::pin(self.stop_for_force(id, admission)).await?;
        self.worktrees.detach(id, true).await?;
        self.sessions.acp_binding_released();
        Ok(())
    }

    /// Starts restart recovery once the server is bound and serving. It never
    /// delays accepting connections and shutdown cancels admission waits.
    pub fn start_restart_recovery(self: &Arc<Self>) {
        use std::sync::atomic::Ordering;
        if self.restart_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let recovered = self.recovered.clone().drop_guard();
        let policy = self.deps.on_restart.info();
        tracing::info!(on_restart = ?policy.on_restart, stored = policy.stored, "restart recovery policy selected");
        if policy.on_restart != fleet_core::model::OnRestart::AutoResume {
            return;
        }
        *self.sessions.restart_turns().lock() = None;
        let ended = self.recovered.clone().cancelled_owned();
        let ended = tokio::time::timeout(RECOVERY_TURN_LIMIT, ended);
        let sessions = Arc::clone(&self.sessions);
        tokio::spawn(async move {
            let ended = ended.await;
            let left = sessions.restart_turns().lock().replace(HashSet::new());
            if ended.is_err() {
                tracing::warn!(sessions = ?left, held = ?RECOVERY_TURN_LIMIT, "restart recovery still runs: Fleet holds messages back no longer, and did not finish these cut turns by now");
            }
        });
        let kernel = Arc::clone(self);
        tokio::spawn(async move {
            let _recovered = recovered;
            let started = std::time::Instant::now();
            tracing::info!("restart recovery started; waiting for worktrees");
            let mut ctx = RequestCtx::internal();
            ctx.cancel = kernel.deps.shutdown.child_token();
            if let Err(error) = kernel.worktrees.wait_ready().await {
                tracing::warn!(%error, "restart recovery could not wait for worktrees");
                return;
            }
            let result = kernel
                .sessions
                .resume_interrupted(&ctx, &kernel.broker, Vec::new(), true, true, true)
                .await;
            match result {
                Ok(outcome) => tracing::info!(
                    resumed = outcome.resumed.len(),
                    continued = outcome.continued.len(),
                    failed = outcome.failed.len(),
                    elapsed_ms = started.elapsed().as_millis(),
                    "restart recovery finished"
                ),
                Err(error) => tracing::warn!(%error, "restart recovery failed"),
            }
        });
    }

    /// The state of a restart recovery that does not know the cut turns yet, without its end.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn hold_restart_turns(&self) {
        *self.sessions.restart_turns().lock() = None;
    }

    /// Starts firing scheduled sends (later calls do nothing). Called once the
    /// server serves, as restart recovery is: the session MCP listener exists
    /// by then, so a session an overdue send opens gets its fleet tools.
    pub fn start_scheduled_sends(&self) {
        self.scheduled.start(Arc::clone(&self.worktrees));
    }

    /// Releases held notices when the worktrees are ready and a started recovery has ended.
    /// Call after publishing the per-session MCP route. Kernel open has already
    /// bound the gateway environment removal set. Embedded hosts without HTTP
    /// call this after kernel open. Repeated releases do nothing.
    pub async fn release_startup_wakes(&self) {
        use std::sync::atomic::Ordering::Acquire;
        if self.worktrees.wait_ready().await.is_ok() {
            if self.restart_started.load(Acquire) {
                let _ = tokio::time::timeout(RECOVERY_WAKE_LIMIT, self.recovered.cancelled()).await;
            }
            self.broker
                .release_startup_wakes(&self.sessions.gave_up().await);
        }
    }

    /// Begins shutdown: rejects new requests, parks sessions, shuts drivers
    /// down, and closes the store.
    pub async fn shutdown(&self) {
        self.broker.end_queued_texts(); // No wait between this and the token.
        self.deps.stop_before_sessions().await;
        self.broker.save_unsent(false).await;
        self.sessions.shutdown().await;
        self.broker.shutdown().await;
        // Sends cut off by shutdown record their outcome before the flush.
        self.scheduled.drain().await;
        self.deps.endpoints.shutdown();
        close_store(&self.deps.store).await;
    }

    /// Limits the files of `input` to stored copies, unless the caller may attach by path.
    /// Whether the check must run again before the agent gets them.
    async fn limit_files(
        &self,
        auth: &crate::reach::CallerAuthority,
        input: &mut TurnInput,
    ) -> bool {
        let files = !input.attachments.is_empty();
        let full = self.reach.check_files(auth, files).await.is_ok();
        *input.meta.stored_only() = !full;
        files && full
    }

    /// Whether shutdown has begun.
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        self.deps.shutdown.is_cancelled()
    }
}

fn request_send_guard(
    reach: &Arc<crate::reach::Reach>,
    caller: &Caller,
    target: SessionId,
    keyed: bool,
    files: bool,
    mode: Option<PermissionMode>,
) -> Option<SendGuard> {
    if caller.is_person() {
        return None;
    }
    let reach = Arc::clone(reach);
    let caller = caller.clone();
    Some(Arc::new(move || {
        let reach = Arc::clone(&reach);
        let caller = caller.clone();
        Box::pin(async move {
            let auth = reach.authority(&caller).await;
            reach.check_reach(&auth, target).await?;
            if let Some(mode) = mode {
                let action = format!("change the mode of session {target}");
                crate::reach::Reach::check_mode(&auth, mode, &action)?;
            }
            reach.check_files(&auth, files).await?;
            if keyed && !reach.verified_sender(&caller, &auth) {
                return Err(ServiceError::conflict("sender no longer verified").not_sent());
            }
            Ok(())
        })
    }))
}

/// A driver's fixed effort levels as the wire carries them.
fn effort_levels(levels: &[&str]) -> Vec<compact_str::CompactString> {
    levels.iter().map(|l| (*l).into()).collect()
}

impl Kernel {
    /// `update_session_settings` with `handoff` (`sessions::handoff`). A
    /// handoff changes no permission mode, so it cannot raise authority; a
    /// mode or speed edit is its own request.
    async fn handoff_request(
        &self,
        ctx: &RequestCtx,
        id: fleet_core::SessionId,
        change: fleet_protocol::HandoffChange,
        (model, reasoning_effort): (
            fleet_core::Change<compact_str::CompactString>,
            fleet_core::Change<compact_str::CompactString>,
        ),
        other_settings: bool,
    ) -> ServiceResult<ResponseBody> {
        let auth = self.reach.authority(&ctx.caller).await;
        self.reach.check_reach(&auth, id).await?;
        if other_settings {
            return Err(ServiceError::invalid(
                "`handoff` takes only `model` and `reasoning_effort` (for the new harness); change the mode or speed in another request",
            ));
        }
        self.sessions
            .queue_handoff_from(
                &ctx.caller,
                id,
                change,
                model,
                reasoning_effort,
                // Reach again where the row changes, after any wait.
                request_send_guard(&self.reach, &ctx.caller, id, false, false, None),
            )
            .await
            .map(ResponseBody::Session)
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn reaper_startup_probe_enforces_deadline() {
    use fleet_protocol::ErrorCode::Timeout;
    use std::pin::pin;

    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let tmp = tempfile::tempdir().unwrap();
    let blocked_trash = tmp.path().join("blocked-trash");

    let mut pending = pin!(open_shared_reaper_with(
        move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
            let reaper = fleet_git::Reaper::shared(blocked_trash, 1);
            let _ = done_tx.send(());
            reaper
        },
        REAPER_STARTUP_PROBE_TIMEOUT,
    ));
    assert!(futures::poll!(pending.as_mut()).is_pending());
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    tokio::time::advance(REAPER_STARTUP_PROBE_TIMEOUT.saturating_sub(Duration::from_millis(1)))
        .await;
    assert!(futures::poll!(pending.as_mut()).is_pending());
    tokio::time::advance(Duration::from_millis(1)).await;
    let Poll::Ready(Err(err)) = futures::poll!(pending.as_mut()) else {
        panic!("expected startup probe timeout at deadline");
    };
    assert_eq!(err.code, Timeout);
    assert!(err.message.contains("trash"));
    assert!(!err.message.contains('\\') && !err.message.contains('/'));
    let _ = release_tx.send(());
    done_rx.recv_timeout(Duration::from_secs(2)).unwrap();
}

#[cfg(test)]
#[test]
fn reaper_startup_probe_timeout_does_not_block_runtime_shutdown() {
    use fleet_protocol::ErrorCode::Timeout;

    let tmp = tempfile::tempdir().unwrap();
    let ready_trash = tmp.path().join("ready-trash");
    let trash = tmp.path().join("absent-trash");
    let trash_probe = trash.clone();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let ready = rt.block_on(open_shared_reaper_with(
        move || fleet_git::Reaper::shared(ready_trash, 1),
        REAPER_STARTUP_PROBE_TIMEOUT,
    ));
    assert!(ready.is_ok());

    let err = rt
        .block_on(open_shared_reaper_with(
            move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv();
                let reaper = fleet_git::Reaper::shared(trash_probe, 1);
                let _ = done_tx.send(());
                reaper
            },
            Duration::from_millis(20),
        ))
        .unwrap_err();
    assert_eq!(err.code, Timeout);
    assert!(err.message.contains("trash"));
    assert!(!err.message.contains('\\') && !err.message.contains('/'));
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let (cancel_tx, cancel_rx) = std::sync::mpsc::channel::<()>();
    let watchdog_tx = release_tx.clone();
    let watchdog = std::thread::spawn(move || {
        if cancel_rx.recv_timeout(Duration::from_secs(1)).is_err() {
            let _ = watchdog_tx.send(());
        }
    });
    let drop_start = Instant::now();
    drop(rt);
    let drop_elapsed = drop_start.elapsed();
    let _ = cancel_tx.send(());
    let _ = release_tx.send(());
    done_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let _ = watchdog.join();

    assert!(
        drop_elapsed < Duration::from_millis(500),
        "runtime shutdown waited on stalled probe thread ({drop_elapsed:?})"
    );
    assert!(!trash.exists());
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn mcp_list_guard_stop_order() {
    use fleet_protocol::ErrorCode::{Timeout, Unavailable};
    use futures::{StreamExt as _, stream::FuturesUnordered};

    let timeout = (Timeout, "managed MCP list deadline exceeded");
    let cancelled = (Unavailable, "managed MCP list cancelled");
    let shutting_down = (Unavailable, "daemon is shutting down");
    for (server, shutdown, cancel, expired, expected) in [
        (false, false, false, true, timeout),
        (false, false, true, true, cancelled),
        (false, false, true, false, cancelled),
        (false, true, false, false, shutting_down),
        (false, true, true, false, shutting_down),
        (false, true, false, true, shutting_down),
        (false, true, true, true, shutting_down),
        (true, false, false, false, shutting_down),
        (true, false, true, true, shutting_down),
    ] {
        let guard = LocalReadGuard {
            github: false,
            origin: None,
            call: None,
            #[cfg(unix)]
            peer: None,
            deadline: tokio::time::Instant::now() + Duration::from_secs(1),
            server_stop: CancellationToken::new(),
            cancel: CancellationToken::new(),
            shutdown: CancellationToken::new(),
            epochs: None,
        };
        let mut stopped = FuturesUnordered::new();
        stopped.push(guard.stopped());
        assert!(futures::poll!(stopped.next()).is_pending());
        if expired {
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        let check = guard.check_time_with(|| {
            if cancel {
                guard.cancel.cancel();
            }
            if shutdown {
                guard.shutdown.cancel();
            }
            if server {
                guard.server_stop.cancel();
            }
            tokio::time::Instant::now()
        });
        let current = guard.check_time().unwrap_err();
        let wake = stopped.next().await.unwrap();
        assert!(expired || tokio::time::Instant::now() < guard.deadline);
        let peer_refused = guard.check_release(false, true).unwrap_err();
        for error in [check.unwrap_err(), current, wake, peer_refused] {
            assert_eq!((error.code, error.message.as_str()), expected);
        }
    }
}

#[cfg(test)]
mod harness_catalog_tests {
    use super::{
        HarnessAgentInfo, HarnessInfo, RoutedCatalog, RoutedCatalogs, bound_harness_selects,
    };
    use fleet_core::{Capabilities, EndpointId, capabilities::ModelInfo, model::HarnessKind};
    use fleet_protocol::{Codec, Frame, MAX_FRAME_LEN, Response, ResponseBody};

    #[test]
    fn routed_models_do_not_overflow_list_harnesses() {
        let models = vec![ModelInfo::new("shared", "Shared").describe("x".repeat(1024 * 1024))];
        let mut harnesses = vec![HarnessInfo {
            kind: HarnessKind::Acp,
            agents: vec![HarnessAgentInfo {
                id: "scripted".into(),
                display_name: "Scripted".into(),
                unavailable_reason: None,
                antigravity_preset: None,
                capabilities: Capabilities::default(),
                models: models.clone(),
                effort_levels: vec![],
                select_options: vec![],
                routed_catalogs: Some(RoutedCatalogs {
                    shared_models: false,
                    default_endpoint: None,
                    routes: (0..8)
                        .map(|_| RoutedCatalog {
                            endpoint: EndpointId::new(),
                            models: models.clone(),
                            reasoning_effort: true,
                            select_options: vec![],
                        })
                        .collect(),
                }),
            }],
            default_agent: None,
            capabilities: Capabilities::default(),
            models: vec![],
            effort_levels: vec![],
        }];

        let routes = harnesses[0].agents[0].routed_catalogs.take();
        let native = Response::ok(u64::MAX, ResponseBody::Harnesses(harnesses.clone()));
        let size = serde_json::to_vec(&native).map_or(0, |bytes| bytes.len());
        harnesses[0].agents[0].routed_catalogs = routes;
        harnesses[0].agents[0].models[0]
            .description
            .push_str(&"x".repeat(MAX_FRAME_LEN - size - 2));
        let mut shared = harnesses.clone();
        if let Some(catalog) = &mut shared[0].agents[0].routed_catalogs {
            catalog.shared_models = true;
        }
        let model = &mut harnesses[0].agents[0].models[0];
        model.description.truncate(model.description.len() - 128);
        for (mut list, shared_models) in [(harnesses, false), (shared, true)] {
            bound_harness_selects(&mut list);
            assert_eq!(list[0].agents[0].models[0].id, "shared");
            let catalog = list[0].agents[0].routed_catalogs.as_ref();
            assert_eq!(
                catalog.map(|catalog| catalog.routes.len()),
                (!shared_models).then_some(0)
            );
            let response = Response::ok(u64::MAX, ResponseBody::Harnesses(list));
            for codec in [Codec::Json, Codec::MessagePack] {
                assert!(
                    Frame::encode_message(codec, &response)
                        .is_ok_and(|frame| frame.payload.len() < MAX_FRAME_LEN)
                );
            }
        }
    }
}

#[cfg(test)]
mod earlier_children_tests {
    use super::{
        EarlierChild, LeftoverReason, Leftovers, bounded_earlier_children, bounded_text,
        leftovers_from, snapshot,
    };

    #[test]
    fn text_is_escaped_and_cut_at_a_character_boundary() {
        assert_eq!(bounded_text("a\u{1b}[2Jb"), "a\\u{1b}[2Jb");
        let long = "é".repeat(400);
        let cut = bounded_text(&long);
        assert!(cut.len() <= fleet_protocol::EARLIER_CHILD_TEXT_BYTES);
        assert!(cut.chars().all(|c| c == 'é'));
    }

    #[test]
    fn rows_are_capped_by_count_and_bytes() {
        let child = EarlierChild {
            pid: "4242".into(),
            program: "p".repeat(10_000),
            label: "l\n".repeat(10_000),
            start_time: Some(1),
            spawned_at_ms: 2,
            started_unix_secs: None,
            reason: LeftoverReason::Survivor,
            why: None,
        };
        let rows = bounded_earlier_children(vec![child; 1_000]);
        assert_eq!(rows.len(), fleet_protocol::EARLIER_CHILDREN_SHOWN);
        let bytes: usize = rows
            .iter()
            .map(|r| r.pid.len() + r.program.len() + r.label.len())
            .sum();
        assert!(
            bytes <= 3 * 256 * fleet_protocol::EARLIER_CHILDREN_SHOWN,
            "{bytes}"
        );
        assert!(!rows[0].label.contains('\n'), "escaped");
    }

    fn record(pid: u32) -> fleet_proc::OrphanRecord {
        fleet_proc::OrphanRecord {
            pid,
            pgid: pid,
            start_time: Some(7),
            label: "agent".into(),
            program: "agy".into(),
            spawned_at: 3,
            job_owned: false,
        }
    }

    /// The status rows and the limit come from the report alone: a fake
    /// report, no process.
    #[test]
    fn leftovers_list_each_survivor_and_unknown_with_its_reason() {
        // The launcher (500) exited; its program (501) runs in its group.
        let report = fleet_proc::SweepReport {
            survivors: vec![record(500)],
            running: vec![fleet_proc::RunningProcess {
                pid: 501,
                start_time: 9,
                pgid: 500,
                sid: None,
                label: "agent".into(),
                program: "agy".into(),
            }],
            incomplete: vec![fleet_proc::Incomplete {
                record: record(600),
                why: "the leader's state cannot be read",
            }],
            ..fleet_proc::SweepReport::default()
        };
        let leftovers = leftovers_from(&report);
        assert!(leftovers.may_be_alive);
        assert_eq!(leftovers.total, 2);
        let rows: Vec<_> = leftovers
            .rows
            .iter()
            .map(|r| {
                (
                    r.pid.as_str(),
                    r.program.as_str(),
                    r.reason,
                    r.why.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                ("501", "agy", LeftoverReason::Survivor, None),
                (
                    "600",
                    "agy",
                    LeftoverReason::Unknown,
                    Some("the leader's state cannot be read")
                ),
            ]
        );
    }

    #[test]
    fn a_damaged_registry_limits_callers_and_nothing_left_lifts_it() {
        let damaged = fleet_proc::SweepReport {
            registry_problem: Some("it cannot be parsed (\u{1b}[2J)".into()),
            ..fleet_proc::SweepReport::default()
        };
        let leftovers = leftovers_from(&damaged);
        assert!(leftovers.may_be_alive);
        assert_eq!(leftovers.rows.len(), 0);
        assert!(
            !leftovers.registry_problem.unwrap().contains('\u{1b}'),
            "escaped"
        );
        let gone = leftovers_from(&fleet_proc::SweepReport::default());
        assert!(!gone.may_be_alive);
        assert_eq!(gone.total, 0);
    }

    /// A status read while a recheck writes sees one consistent state,
    /// never parts of two (one guard; a second guard behind a waiting
    /// writer would also deadlock on this fair lock).
    #[test]
    fn a_status_snapshot_is_consistent_while_rechecks_write() {
        let limited = leftovers_from(&fleet_proc::SweepReport {
            survivors: vec![record(500)],
            running: vec![fleet_proc::RunningProcess {
                pid: 500,
                start_time: 7,
                pgid: 500,
                sid: None,
                label: "agent".into(),
                program: "agy".into(),
            }],
            ..fleet_proc::SweepReport::default()
        });
        let clear = Leftovers::default();
        let lock = std::sync::Arc::new(tokio::sync::watch::Sender::new(limited.clone()));
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let (lock, stop, limited) = (lock.clone(), stop.clone(), limited.clone());
            std::thread::spawn(move || {
                let mut flip = false;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    lock.send_replace(if flip { limited.clone() } else { clear.clone() });
                    flip = !flip;
                }
            })
        };
        for _ in 0..20_000 {
            let seen = snapshot(&lock);
            assert_eq!(seen.may_be_alive, !seen.rows.is_empty(), "{seen:?}");
            assert_eq!(seen.total, u64::try_from(seen.rows.len()).unwrap());
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        writer.join().expect("writer");
    }
}
