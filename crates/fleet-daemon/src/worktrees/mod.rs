//! Worktree service: lifecycle and observed status of checkouts.
//!
//! # Design
//!
//! * **State.** One [`Index`] behind a single `parking_lot::RwLock`: id to
//!   row (+ admin name, + cached status), and per project `admin name -> id`.
//!   Every lookup the hot paths need (`status`, `touched`, `get`, watcher
//!   events, status results) is a hash lookup; the lock is only ever held for
//!   the lookup or one in-place update, never across `.await`, git or I/O.
//! * **Persistence.** The store is the source of truth and is written first
//!   (durable ack), then memory, then the event is published, so a reader
//!   that sees an event can read the same state back.
//! * **Status.** One [`fleet_git::MirrorWatcher`] per project mirror marks
//!   dirty worktrees into a single [`StatusScheduler`]; one consumer task
//!   folds results into the cache and publishes `WorktreeStatus` only when
//!   something other than `observed_at` changed. `RefsChanged` (a fetch moved
//!   `refs/remotes/**`, or `packed-refs` changed) is answered with one
//!   repository-wide tracking pass that resolves the project base and refreshes
//!   ahead/behind. A cold repository discovers the selected base ref before
//!   querying ahead counts against it; steady refreshes use one exact-ref
//!   `for-each-ref`. Fast-forward base moves reuse committed diff stats only
//!   when that branch's own head and ahead count prove they are stable.
//! * **Restart.** Statuses are persisted as a [`snapshot`] with a cheap
//!   fingerprint (admin-dir mtimes); boot rescans only worktrees whose
//!   fingerprint changed. That holds for attached worktrees too: where their
//!   git state lives is recorded when they are attached, so boot runs no git
//!   process per worktree (see `resume.rs`, which also marks checkouts that
//!   vanished).
//! * **Leases.** A session holds a [`WorktreeLease`] for as long as a harness
//!   may run in the checkout. `remove` first marks the worktree `draining`
//!   (refusing new leases) atomically with checking the lease count, so no
//!   session can slip in between the check and the removal.
//! * **Removal.** Rename into the trash, hand to the shared
//!   [`fleet_git::Reaper`] with the proven registration, then delete the row.
//! * **Cancellation.** Mutations run as detached tasks, so a client that
//!   disconnects mid-request cannot leave a half-applied operation behind.

mod attach;
mod base;
mod base_poll;
mod boot;
mod coalesce;
mod groups;
mod hints;
mod index;
mod label;
pub(crate) mod ledger;
mod lifecycle;
mod listing;
mod order;
mod resume;
mod reuse;
mod snapshot;
mod status;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};

use compact_str::CompactString;
use fleet_core::group::{GroupColor, GroupPosition, TopBlock, WorktreeGroup};
use fleet_core::model::{
    CreatedVia, CreationKind, Project, Worktree, WorktreeCreation, WorktreeStatus,
};
use fleet_core::{ProjectId, Slug, WorktreeGroupId, WorktreeId};
use fleet_git::{DiffInputs, GitError, Priority, Reaper, StatusScheduler, StatusUpdate};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::handshake::ClientKind;
use fleet_protocol::page::{Page, PageRequest};
use fleet_protocol::response::{WorktreeEntry, WorktreeGroupEntry};
use fleet_store::projects;
use parking_lot::{Mutex, RwLock};
#[cfg(feature = "test-support")]
use tokio::sync::oneshot;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::ctx::{Caller, RequestCtx};
use crate::error::{ServiceError, ServiceResult};
use crate::kernel::Deps;

use self::attach::AttachItem;
use self::hints::LabelHints;
use self::index::Index;
use self::ledger::KeyedLocks;

pub(crate) use self::snapshot::key as status_snapshot_key;

/// Concurrent trash deletions.
pub(crate) const REAPER_CONCURRENCY: usize = 2;
/// Capacity of the status-result channel (workers pause when it is full).
const STATUS_RESULTS: usize = 256;
/// Repository-wide tracking passes, across all sources of refreshes.
const BASE_RESOLUTION_CONCURRENCY: usize = 4;

/// Records which client asked for a worktree. Internal requests have no
/// client identity; other requests retain the client's advertised kind, name
/// and version, which the client reports about itself (unverified).
pub(crate) fn creation_origin(ctx: &RequestCtx, kind: CreationKind) -> WorktreeCreation {
    let internal = ctx.is_internal();
    let via = if internal {
        CreatedVia::Daemon
    } else {
        match ctx.client.kind {
            ClientKind::Gui => CreatedVia::Gui,
            ClientKind::Cli => CreatedVia::Cli,
            ClientKind::McpStdio | ClientKind::McpHttp => CreatedVia::Mcp,
            ClientKind::Remote | ClientKind::Other => CreatedVia::Daemon,
        }
    };
    let client = (!internal)
        .then(|| CompactString::from(format!("{} {}", ctx.client.name, ctx.client.version)));
    let (session, agent) = match &ctx.caller {
        Caller::Session(caller) => (caller.session, caller.session.is_none()),
        Caller::Internal | Caller::Person | Caller::Remote(_) | Caller::Unverified { .. } => {
            (None, false)
        }
    };
    WorktreeCreation {
        via,
        kind,
        client,
        session,
        worktree: None,
        agent,
        reused_from: None,
        reused_branch: None,
    }
}

pub(crate) fn check_reuse_supported() -> ServiceResult<()> {
    const MSG: &str = "Fleet can't reuse a worktree on Windows yet. Create a new one.";
    (!cfg!(windows))
        .then_some(())
        .ok_or_else(|| ServiceError::unsupported(MSG))
}

type TrackingBases = HashMap<std::path::PathBuf, HashMap<CompactString, Option<CompactString>>>;
type PackedRefCaches = HashMap<std::path::PathBuf, Arc<status::RepoRefCache>>;
type DiffInputProvider = Arc<dyn Fn(&WorktreeId) -> Option<DiffInputs> + Send + Sync>;

/// Aborts the wrapped task when dropped.
#[derive(Debug)]
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A running mirror watcher and the task draining its events.
#[derive(Debug)]
struct Watch {
    watcher: Arc<dyn crate::watch_source::WatchHandle>,
    _task: AbortOnDrop,
    /// The re-read while the stream is not known to deliver (see
    /// `status::unproven_sweep`).
    _sweep: AbortOnDrop,
}

/// Shared state of the service; background tasks hold an `Arc` of it.
#[derive(Debug)]
struct Inner {
    deps: Deps,
    state: RwLock<Index>,
    broker: OnceLock<Weak<crate::broker::Broker>>,
    /// Canonical checkout root, fixed when the service is constructed.
    owned_root: PathBuf,
    #[cfg(feature = "test-support")]
    unresolved_worktrees_root: std::sync::atomic::AtomicBool,
    /// Flips to `true` once the index is loaded.
    ready: watch::Sender<bool>,
    /// A failed boot read must never advertise a complete empty hint snapshot.
    index_complete: std::sync::atomic::AtomicBool,
    scheduler: StatusScheduler<WorktreeId>,
    /// Taken by `start` for the consumer task.
    status_rx: Mutex<Option<mpsc::Receiver<StatusUpdate<WorktreeId>>>>,
    /// Git's `%(ahead-behind:<ref>)` atom appeared in 2.41; checked once per
    /// runner and reused by repository-wide tracking refreshes.
    git_ahead_behind: tokio::sync::OnceCell<bool>,
    /// Last selected full base refs, keyed by repository and project default
    /// branch. This lets steady-state tracking use one exact-ref atom pass.
    tracking_bases: Mutex<TrackingBases>,
    base_probes: Mutex<base_poll::BaseProbes>,
    ref_checks: Arc<base_poll::RefChecks>,
    tracking_slots: tokio::sync::Semaphore,
    #[cfg(feature = "test-support")]
    tracking_waiting: tokio::sync::Notify,
    /// Parsed packed local refs, shared by every checkout of a repository.
    packed_refs: Mutex<PackedRefCaches>,
    /// Coalesces retries while a repository's base is unresolved.
    resolving_diff: coalesce::Coalescer<status::WatchKey>,
    watchers: tokio::sync::Mutex<HashMap<ProjectId, Watch>>,
    /// One watcher per user repository common dir (attached worktrees).
    repo_watchers: tokio::sync::Mutex<HashMap<std::path::PathBuf, Watch>>,
    /// Watchers whose start is in flight (one start per watcher at a time).
    watch_starting: Mutex<HashMap<status::WatchKey, watch::Receiver<bool>>>,
    /// Bounds how many watchers are being set up at once.
    watch_slots: tokio::sync::Semaphore,
    /// The slots of creates and attaches, so they never queue behind boot's.
    interactive_watch_slots: tokio::sync::Semaphore,
    /// Catch-ups in progress, by scope; `true` when another was asked for
    /// meanwhile (it is then run once more, not once per request).
    catching_up: coalesce::Coalescer<resume::Scope>,
    /// Serialises attach/detach (rare; keeps path uniqueness trivial).
    attach_lock: tokio::sync::Mutex<()>,
    /// What other tools called the checkouts being attached (`hints.rs`).
    label_hints: LabelHints,
    reaper: Reaper,
    locks: KeyedLocks,
    /// Projects whose status snapshot has unsaved changes.
    snapshots: snapshot::Dirty,
}

/// A session's claim on a worktree checkout; see [`WorktreeService::lease`].
/// Released on drop.
pub struct WorktreeLease {
    inner: Arc<Inner>,
    id: WorktreeId,
    path: std::path::PathBuf,
}

impl WorktreeLease {
    /// The leased worktree.
    #[must_use]
    pub fn id(&self) -> WorktreeId {
        self.id
    }

    /// Its checkout directory.
    #[must_use]
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    pub(crate) fn check_available(&self) -> ServiceResult<()> {
        let state = self.inner.state.read();
        let entry = state
            .get(self.id)
            .ok_or_else(|| ServiceError::not_found(self.id))?;
        check_leaseable(entry)
    }
}

impl std::fmt::Debug for WorktreeLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorktreeLease")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Drop for WorktreeLease {
    fn drop(&mut self) {
        if let Some(entry) = self.inner.state.write().get_mut(self.id) {
            entry.leases = entry.leases.saturating_sub(1);
        }
    }
}

fn check_leaseable(entry: &index::Entry) -> ServiceResult<()> {
    let id = entry.row.id;
    if entry.draining || entry.busy {
        return Err(ServiceError::conflict(format!(
            "worktree {id} is being removed"
        )));
    }
    if entry.row.recyclable_since.is_some() {
        return Err(ServiceError::conflict(format!(
            "worktree {id} is recycled; reuse it or clear the mark"
        )));
    }
    if entry.row.state != fleet_core::model::WorktreeState::Ready {
        return Err(ServiceError::conflict(format!(
            "worktree {id} is not ready"
        )));
    }
    if entry.status.as_ref().is_some_and(|s| s.missing) {
        return Err(ServiceError::conflict(format!(
            "Fleet can't use the folder of worktree {id}: {}. Check that it is there, that it is still a worktree of its project and that Fleet may open it, then try again.",
            entry.row.path.display()
        )));
    }
    Ok(())
}

/// What `reuse_worktree` asked for (ARCHITECTURE section 6, "Worktree
/// reuse").
#[derive(Debug, Clone)]
pub struct ReuseRequest {
    /// Project to reuse a worktree of.
    pub project: ProjectId,
    /// This worktree; `None` = the most recently recycled one.
    pub worktree: Option<WorktreeId>,
    /// Ref to branch from; `None` = the project default branch.
    pub base_ref: Option<CompactString>,
    /// New branch; `None` = `fleet/<generated name>`.
    pub branch: Option<CompactString>,
    /// Label of the new task's worktree.
    pub label: Option<fleet_core::WorktreeLabel>,
    /// With none recyclable (and none named), create a new worktree.
    pub create_if_none: bool,
    /// Take a named, non-recyclable worktree even with uncommitted work.
    pub force: bool,
}

pub(crate) type CheckoutIdentity = (ProjectId, PathBuf, bool, PathBuf);

/// Creates, removes and tracks worktrees.
#[derive(Debug)]
pub struct WorktreeService {
    inner: Arc<Inner>,
    #[cfg(feature = "test-support")]
    ready_wait_observer: Option<Arc<tokio::sync::Notify>>,
    #[cfg(feature = "test-support")]
    checkout_pause: Mutex<Option<(oneshot::Sender<WorktreeId>, oneshot::Receiver<()>)>>,
}

#[cfg(windows)]
fn owned_relative(cwd: &Path, root: &Path) -> Option<PathBuf> {
    use fleet_core::win_fs as wf;
    crate::projects::windows_path_within_dir_deny(cwd, root).then(|| {
        wf::parse_local_drive_path(cwd)
            .ok()
            .and_then(|_| wf::strip_prefix_ci(&wf::canonicalize_best_effort(cwd), root))
            .unwrap_or_default()
    })
}

#[cfg_attr(not(windows), allow(clippy::pedantic, reason = "win"))]
async fn spawn_owned_rel(c: &Path, r: &Path) -> ServiceResult<Option<PathBuf>> {
    #[cfg(windows)]
    {
        let (c, r) = (c.to_path_buf(), r.to_path_buf());
        let res = tokio::task::spawn_blocking(move || owned_relative(&c, &r)).await;
        res.map_err(|_| ServiceError::unavailable("failed to inspect worktree directory"))
    }
    #[cfg(not(windows))]
    Ok(c.strip_prefix(r).ok().map(Path::to_path_buf))
}

impl WorktreeService {
    /// Creates the service.
    #[must_use]
    pub fn new(deps: Deps) -> Self {
        let reaper = Reaper::shared(deps.paths.trash.clone(), REAPER_CONCURRENCY);
        Self::with_reaper(deps, reaper)
    }

    #[must_use]
    pub(crate) fn with_reaper(deps: Deps, reaper: Reaper) -> Self {
        let (tx, rx) = mpsc::channel(STATUS_RESULTS);
        #[cfg(windows)]
        let owned_root = fleet_core::win_fs::canonicalize_best_effort(&deps.paths.worktrees);
        #[cfg(not(windows))]
        let owned_root = std::fs::canonicalize(&deps.paths.worktrees)
            .unwrap_or_else(|_| deps.paths.worktrees.clone());
        let canopy_roots = deps.config.canopy_roots.clone();
        let runner = deps.git.clone();
        let concurrency = deps.config.git_budget.max(2);
        let inner = Arc::new_cyclic(move |weak: &std::sync::Weak<Inner>| {
            let weak = weak.clone();
            let diff_inputs: DiffInputProvider =
                Arc::new(move |id| weak.upgrade()?.diff_inputs(*id));
            Inner {
                deps: deps.clone(),
                state: RwLock::new(Index::default()),
                broker: OnceLock::new(),
                owned_root,
                #[cfg(feature = "test-support")]
                unresolved_worktrees_root: std::sync::atomic::AtomicBool::new(false),
                ready: watch::channel(false).0,
                index_complete: std::sync::atomic::AtomicBool::new(false),
                scheduler: StatusScheduler::with_diff_inputs(runner, concurrency, tx, diff_inputs),
                status_rx: Mutex::new(Some(rx)),
                git_ahead_behind: tokio::sync::OnceCell::new(),
                tracking_bases: Mutex::new(HashMap::new()),
                base_probes: Mutex::new(HashMap::new()),
                ref_checks: Arc::default(),
                tracking_slots: tokio::sync::Semaphore::new(BASE_RESOLUTION_CONCURRENCY),
                #[cfg(feature = "test-support")]
                tracking_waiting: tokio::sync::Notify::new(),
                packed_refs: Mutex::new(HashMap::new()),
                resolving_diff: coalesce::Coalescer::new(),
                watchers: tokio::sync::Mutex::new(HashMap::new()),
                repo_watchers: tokio::sync::Mutex::new(HashMap::new()),
                watch_starting: Mutex::new(HashMap::new()),
                watch_slots: tokio::sync::Semaphore::new(status::WATCH_START_CONCURRENCY),
                interactive_watch_slots: tokio::sync::Semaphore::new(
                    status::INTERACTIVE_WATCH_CONCURRENCY,
                ),
                catching_up: coalesce::Coalescer::new(),
                attach_lock: tokio::sync::Mutex::new(()),
                label_hints: LabelHints::new(canopy_roots),
                reaper,
                locks: KeyedLocks::default(),
                snapshots: snapshot::Dirty::default(),
            }
        });
        Self {
            inner,
            #[cfg(feature = "test-support")]
            ready_wait_observer: None,
            #[cfg(feature = "test-support")]
            checkout_pause: Mutex::default(),
        }
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn with_ready_wait_observer(
        mut self,
        observer: Option<Arc<tokio::sync::Notify>>,
    ) -> Self {
        self.ready_wait_observer = observer;
        self
    }

    pub(crate) fn register_broker(&self, broker: &Arc<crate::broker::Broker>) {
        let _ = self.inner.broker.set(Arc::downgrade(broker));
    }

    /// Called with the mail queue locked, so a removal that has begun draining
    /// can see every insertion that passed this check.
    pub(crate) fn check_mail_target(
        &self,
        target: &fleet_core::model::Session,
    ) -> ServiceResult<()> {
        if let Some(id) = target.worktree_id.or(target.checkout) {
            let state = self.inner.state.read();
            let entry = state.get(id).ok_or_else(|| ServiceError::not_found(id))?;
            if entry.draining {
                return Err(ServiceError::conflict(format!(
                    "worktree {id} is being removed"
                )));
            }
        }
        Ok(())
    }

    /// Starts background work: loads the index, recovers `Creating` /
    /// `Removing` rows, sweeps the trash, starts mirror watchers and the
    /// status consumer, and schedules an initial background status pass.
    pub fn start(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::error!("WorktreeService::start called outside a tokio runtime");
            return;
        };
        let inner = &self.inner;
        // Subscribe before spawning so no `ProjectRemoved` can be missed.
        let projects_sub = inner.deps.bus.subscribe(projects_only(), None);
        if let Some(rx) = inner.status_rx.lock().take() {
            handle.spawn(status::status_consumer(Arc::clone(inner), rx));
            handle.spawn(base_poll::run(Arc::clone(inner)));
        }
        if let Ok(sub) = projects_sub {
            handle.spawn(status::project_events(Arc::clone(inner), sub));
        }
        handle.spawn(snapshot::writer(Arc::clone(inner)));
        handle.spawn(boot::boot(Arc::clone(inner)));
    }

    /// Starts the mirror watcher of `project` if it is not running yet.
    /// Called lazily by `create`; callable by anyone who learns of a project
    /// earlier.
    pub async fn watch_project(&self, project: &Project) {
        self.inner.ensure_watcher(project).await;
    }

    pub(crate) async fn refresh_source_tracking(&self, project: ProjectId, mirror: &Path) {
        let has_owned_worktrees = self.inner.state.read().has_live_owned(project);
        if has_owned_worktrees {
            self.inner.refresh_tracking(project, mirror, true).await;
        }
    }

    /// Waits until a repository tracking pass has to wait for a slot.
    #[cfg(feature = "test-support")]
    pub async fn wait_for_tracking_slot_waiter(&self) {
        self.inner.tracking_waiting.notified().await;
    }

    /// Waits until all queued Git status scans finish.
    #[cfg(feature = "test-support")]
    pub async fn wait_for_status_idle(&self) {
        self.inner.scheduler.wait_idle().await;
    }

    /// Lists worktrees (optionally of one project) with cached status.
    pub async fn list(
        &self,
        project: Option<ProjectId>,
        page: PageRequest,
    ) -> ServiceResult<Page<WorktreeEntry>> {
        self.inner.list(project, page, false).await
    }

    /// [`Self::list`], only the pinned worktrees with `pinned`.
    pub async fn list_filtered(
        &self,
        project: Option<ProjectId>,
        page: PageRequest,
        pinned: bool,
    ) -> ServiceResult<Page<WorktreeEntry>> {
        self.inner.list(project, page, pinned).await
    }

    /// Waits for restored worktree leases before restart recovery opens agents.
    pub(crate) async fn wait_ready(&self) -> ServiceResult<()> {
        #[cfg(feature = "test-support")]
        if let Some(observer) = &self.ready_wait_observer {
            observer.notify_one();
        }
        self.inner.ready().await
    }

    /// Startup snapshot for the GitHub poller. This takes one pass over the
    /// in-memory index after it is ready; subsequent tracking follows bus
    /// events.
    pub(crate) async fn github_snapshot(&self) -> ServiceResult<Vec<WorktreeEntry>> {
        self.inner.ready().await?;
        let state = self.inner.state.read();
        Ok(state
            .iter()
            .map(|entry| WorktreeEntry {
                worktree: entry.row.clone(),
                status: entry.status.clone(),
                pull_request: self.inner.deps.github.pull_request(entry.row.id),
                diff_provenance: None,
            })
            .collect())
    }

    /// Fetches one worktree row.
    pub async fn get(&self, id: WorktreeId) -> ServiceResult<Worktree> {
        self.inner
            .worktree_row(id)
            .await?
            .ok_or_else(|| ServiceError::not_found(id))
    }

    /// Completes a session caller's provenance with the worktree from the
    /// daemon's stored session row. Store reads run on its blocking pool.
    async fn resolve_creation_worktree(
        &self,
        mut origin: WorktreeCreation,
    ) -> ServiceResult<WorktreeCreation> {
        if origin.worktree.is_none()
            && let Some(session) = origin.session
        {
            origin.worktree = self
                .inner
                .deps
                .store
                .read(move |conn| fleet_store::sessions::get(conn, session))
                .await?
                .and_then(|session| session.worktree_id);
        }
        Ok(origin)
    }

    /// Creates a worktree (two-phase: reserve row, then materialize).
    pub async fn create(
        &self,
        ctx: &RequestCtx,
        project: ProjectId,
        slug: Option<Slug>,
        base_ref: Option<CompactString>,
        branch: Option<CompactString>,
    ) -> ServiceResult<WorktreeEntry> {
        self.create_grouped(ctx, project, slug, base_ref, branch, None)
            .await
    }

    /// Creates a worktree and optionally places it in a group.
    pub async fn create_grouped(
        &self,
        ctx: &RequestCtx,
        project: ProjectId,
        slug: Option<Slug>,
        base_ref: Option<CompactString>,
        branch: Option<CompactString>,
        group: Option<String>,
    ) -> ServiceResult<WorktreeEntry> {
        let origin = self
            .resolve_creation_worktree(creation_origin(ctx, CreationKind::Create))
            .await?;
        self.create_with_origin_grouped(ctx, origin, project, slug, base_ref, branch, group)
            .await
    }

    /// Creates a worktree with an explicitly supplied origin.
    pub(crate) async fn create_with_origin(
        &self,
        ctx: &RequestCtx,
        origin: WorktreeCreation,
        project: ProjectId,
        slug: Option<Slug>,
        base_ref: Option<CompactString>,
        branch: Option<CompactString>,
    ) -> ServiceResult<WorktreeEntry> {
        self.create_with_origin_grouped(ctx, origin, project, slug, base_ref, branch, None)
            .await
    }

    /// Creates a worktree with an explicitly supplied origin and optional
    /// group assignment.
    #[expect(
        clippy::too_many_arguments,
        reason = "preserves the existing create inputs while adding optional group metadata"
    )]
    pub(crate) async fn create_with_origin_grouped(
        &self,
        ctx: &RequestCtx,
        origin: WorktreeCreation,
        project: ProjectId,
        slug: Option<Slug>,
        base_ref: Option<CompactString>,
        branch: Option<CompactString>,
        group: Option<String>,
    ) -> ServiceResult<WorktreeEntry> {
        let inner = Arc::clone(&self.inner);
        let key = ledger::ledger_key(lifecycle::KIND_CREATE, ctx);
        let created = ledger::detached(async move {
            inner
                .create(key, origin, project, slug, base_ref, branch, group)
                .await
        });
        created
            .await
            .map_err(|mut error| match error.for_person.take() {
                Some(person) if ctx.is_direct_person() => *person,
                _ => error,
            })
    }

    /// Lists a project's groups in navigation order with their member counts.
    pub async fn list_worktree_groups(
        &self,
        project: ProjectId,
    ) -> ServiceResult<Vec<WorktreeGroupEntry>> {
        self.inner.list_worktree_groups(project).await
    }

    /// Sets a worktree's group and optional position in one operation.
    pub async fn set_worktree_group(
        &self,
        worktree: WorktreeId,
        group: Option<String>,
        position: Option<GroupPosition>,
    ) -> ServiceResult<WorktreeEntry> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.set_worktree_group(worktree, group, position).await })
            .await
    }

    /// Updates a group's label, color or retain policy.
    pub async fn update_worktree_group(
        &self,
        project: ProjectId,
        group: String,
        label: Option<String>,
        color: Option<GroupColor>,
        retain: Option<bool>,
    ) -> ServiceResult<WorktreeGroup> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move {
            inner
                .update_worktree_group(project, group, label, color, retain)
                .await
        })
        .await
    }

    /// Removes a group, optionally ungrouping every member first.
    pub async fn remove_worktree_group(
        &self,
        project: ProjectId,
        group: String,
        ungroup: bool,
    ) -> ServiceResult<()> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.remove_worktree_group(project, group, ungroup).await })
            .await
    }

    /// Moves a group among the top-level groups and ungrouped worktrees.
    pub(crate) async fn move_worktree_group(
        &self,
        group: WorktreeGroupId,
        anchor: TopBlock,
        place: fleet_core::order::Place,
    ) -> ServiceResult<()> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.move_worktree_group(group, anchor, place).await }).await
    }

    /// Marks a worktree recyclable or clears the mark (`force`: the caller,
    /// the kernel, has drained and stopped its sessions).
    pub async fn recycle(
        &self,
        id: WorktreeId,
        recyclable: bool,
        force: bool,
    ) -> ServiceResult<WorktreeEntry> {
        self.recycle_keyed(None, id, recyclable, force).await
    }

    /// [`WorktreeService::recycle`] recorded under a ledger key (from
    /// [`WorktreeService::recycle_key`]), so a retry replays instead.
    pub(crate) async fn recycle_keyed(
        &self,
        key: Option<String>,
        id: WorktreeId,
        recyclable: bool,
        force: bool,
    ) -> ServiceResult<WorktreeEntry> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.recycle(id, recyclable, force, key).await }).await
    }

    /// The ledger key of this request's recycle, if it carries an
    /// idempotency key.
    pub(crate) fn recycle_key(ctx: &RequestCtx) -> Option<String> {
        ledger::ledger_key(reuse::RECYCLE_KIND, ctx)
    }

    /// Serialises requests sharing a ledger key; hold it across the whole
    /// (kernel-side) operation.
    pub(crate) async fn lock_key(&self, key: &str) -> ledger::KeyGuard {
        self.inner.locks.lock(key.to_owned()).await
    }

    /// What a keyed recycle that already ran recorded, without draining,
    /// stopping or changing anything. Call it under [`Self::lock_key`].
    pub(crate) async fn replay_recycle(&self, key: &str) -> ServiceResult<Option<WorktreeEntry>> {
        self.inner.ready().await?;
        self.inner.replay_recycle(key).await
    }

    /// Retires a recyclable worktree's row and gives its checkout, reset, to
    /// a new row (new id and branch, same path and slug). `origin` is
    /// recorded with `kind: Reuse` and `reused_from` filled in.
    pub async fn reuse(
        &self,
        ctx: &RequestCtx,
        origin: WorktreeCreation,
        req: ReuseRequest,
    ) -> ServiceResult<WorktreeEntry> {
        check_reuse_supported()?;
        let inner = Arc::clone(&self.inner);
        let key = ledger::ledger_key(reuse::KIND, ctx);
        ledger::detached(async move { inner.reuse(key, origin, req).await }).await
    }

    /// What every fleet-owned worktree (of `project`) is doing, from the
    /// index in one read lock (see `fleet_protocol::response::WorktreeHints`).
    pub async fn hints(
        &self,
        project: Option<ProjectId>,
    ) -> ServiceResult<fleet_protocol::response::WorktreeHints> {
        self.inner.reuse_hints(project).await
    }

    pub(crate) fn with_verified_checkout(
        &self,
        id: WorktreeId,
        expected: &CheckoutIdentity,
        action: &mut dyn FnMut(),
    ) -> bool {
        let state = self.inner.state.read();
        if self.checkout(&state, id).as_ref() != Some(expected) {
            return false;
        }
        action();
        true
    }

    pub(crate) fn checkout_current(&self, id: WorktreeId, expected: &CheckoutIdentity) -> bool {
        self.inner
            .state
            .try_read()
            .is_some_and(|state| self.checkout(&state, id).as_ref() == Some(expected))
    }

    fn checkout(&self, state: &Index, id: WorktreeId) -> Option<CheckoutIdentity> {
        let entry = state.get(id)?;
        check_leaseable(entry).ok()?;
        let path = entry.row.path.clone();
        let attached = entry.row.origin.is_attached();
        let expected = if attached {
            let link = entry.attachment.as_ref()?;
            fleet_git::attach::admin_dir(&link.common, &link.admin)
        } else {
            let name = entry.admin.as_ref()?;
            let mirror = self.inner.deps.paths.mirror(entry.row.project_id);
            fleet_git::worktree::admin_dir(&mirror, name)
        };
        Some((entry.row.project_id, path, attached, expected))
    }

    pub(crate) fn index_incomplete_for(&self, id: WorktreeId) -> bool {
        !self
            .inner
            .index_complete
            .load(std::sync::atomic::Ordering::Acquire)
            && self.inner.state.read().get(id).is_none()
    }

    pub(crate) async fn verify_checkout(&self, id: WorktreeId) -> Option<CheckoutIdentity> {
        self.verify_with(id, || {}).await
    }

    #[cfg(feature = "test-support")]
    pub fn pause_checkout(&self) -> (oneshot::Receiver<WorktreeId>, oneshot::Sender<()>) {
        let (send, ready) = oneshot::channel();
        let (resume, wait) = oneshot::channel();
        *self.checkout_pause.lock() = Some((send, wait));
        (ready, resume)
    }

    async fn verify_with(
        &self,
        id: WorktreeId,
        observe: impl FnOnce() + Send + 'static,
    ) -> Option<CheckoutIdentity> {
        use fleet_git::attach::{CheckoutLink, resolve_link};
        let snapshot = self.checkout(&self.inner.state.read(), id)?;
        let check = move || {
            let (_, path, attached, expected) = &snapshot;
            observe();
            #[cfg(windows)]
            crate::projects::canonicalize_local_sync(path, true).ok()?;
            let CheckoutLink::GitDir(dir) = resolve_link(path) else {
                return None;
            };
            #[cfg(windows)]
            let real = |p| crate::projects::canonicalize_local_sync(p, true);
            #[cfg(not(windows))]
            let real = Path::canonicalize;
            let valid = *expected == dir || (!attached && real(expected).is_ok_and(|r| r == dir));
            valid.then_some(snapshot)
        };
        let result = tokio::task::spawn_blocking(check).await.ok().flatten();
        #[cfg(feature = "test-support")]
        {
            let pause = self.checkout_pause.lock().take();
            if let Some((ready, wait)) = pause {
                let _ = ready.send(id);
                let _ = wait.await;
            }
        }
        result.filter(|item| self.checkout(&self.inner.state.read(), id).as_ref() == Some(item))
    }

    #[cfg(feature = "test-support")]
    pub async fn observe_checkout(
        &self,
        id: WorktreeId,
        observe: impl FnOnce() + Send + 'static,
    ) -> bool {
        self.verify_with(id, observe).await.is_some()
    }

    #[cfg(feature = "test-support")]
    pub async fn indexed_admin(&self, id: WorktreeId) -> ServiceResult<Option<CompactString>> {
        self.inner.ready().await?;
        let state = self.inner.state.read();
        let entry = state.get(id).ok_or_else(|| ServiceError::not_found(id))?;
        Ok(entry.admin.clone())
    }

    #[cfg(feature = "test-support")]
    pub fn change_admin(&self, id: WorktreeId, name: Option<&str>) {
        self.inner.state.write().set_admin(id, name.map(Into::into));
    }

    #[cfg(feature = "test-support")]
    pub async fn catch_up_project(&self, project: ProjectId) {
        let scope = resume::Scope::Project(project);
        self.inner.catch_up(scope.clone()).await;
        self.inner.catching_up.wait_idle(&scope).await;
    }

    #[cfg(feature = "test-support")]
    pub fn seed_recycle_mark(&self, id: WorktreeId) {
        if let Some(entry) = self.inner.state.write().get_mut(id) {
            entry.row.recyclable_since = Some(fleet_core::Timestamp::now());
        }
    }

    #[cfg(feature = "test-support")]
    pub fn set_unresolved_worktrees_root(&self, unresolved: bool) {
        self.inner
            .unresolved_worktrees_root
            .store(unresolved, std::sync::atomic::Ordering::Relaxed);
    }

    /// Holds the project's order lock: a removal stops between its check and
    /// its record. Also returns whether one waits there.
    #[cfg(feature = "test-support")]
    pub async fn hold_order(
        &self,
        project: ProjectId,
    ) -> (impl Send + use<>, impl Fn() -> bool + use<>) {
        let guard = self.inner.order_lock(project).await;
        let waits = guard.contended();
        (guard, waits)
    }

    #[cfg(feature = "test-support")]
    pub fn index_held(&self) -> bool {
        self.inner.state.try_write().is_none()
    }

    /// Leases a `Ready` worktree for use by a session. While any lease is
    /// held, a non-forced removal is refused; once removal begins
    /// (`draining`), new leases are refused. Acquire the lease *before*
    /// resolving the cwd or waiting for admission, and keep it for as long as
    /// a harness may run in the checkout.
    pub fn lease(&self, id: WorktreeId) -> ServiceResult<WorktreeLease> {
        let mut st = self.inner.state.write();
        self.lease_locked(&mut st, id)
    }

    fn lease_locked(&self, st: &mut Index, id: WorktreeId) -> ServiceResult<WorktreeLease> {
        let entry = st.get_mut(id).ok_or_else(|| self.inner.unknown(id))?;
        // The mark refuses this start. The folder can be back, and nothing else may look again.
        if !entry.draining && !entry.busy && entry.status.as_ref().is_some_and(|s| s.missing) {
            let path = entry.row.path.clone();
            self.inner.scheduler.mark_dirty(id, path, Priority::Visible);
        }
        check_leaseable(entry)?;
        entry.leases += 1;
        Ok(WorktreeLease {
            inner: Arc::clone(&self.inner),
            id,
            path: entry.row.path.clone(),
        })
    }

    /// The owned checkout containing an already canonical cwd, without
    /// leasing it (the same two-component lookup as [`Self::lease_cwd`]).
    pub(crate) async fn checkout_at(&self, cwd: &std::path::Path) -> Option<WorktreeId> {
        let root = &self.inner.owned_root;
        let relative = spawn_owned_rel(cwd, root).await.ok()??;
        let mut parts = relative.components();
        let (project, slug) = (parts.next()?, parts.next()?);
        self.inner
            .state
            .read()
            .owned_at_path(&root.join(project).join(slug))
    }

    pub(crate) fn job_directory_matches(&self, cwd: &Path, admitted: Option<WorktreeId>) -> bool {
        let index = self.inner.state.read();
        let owner = cwd.ancestors().find_map(|path| {
            index
                .owned_at_path(path)
                .or_else(|| index.by_attached_path(path))
        });
        match owner {
            Some(id) => admitted == Some(id),
            #[cfg(windows)]
            None => admitted.is_none() && owned_relative(cwd, &self.inner.owned_root).is_none(),
            #[cfg(not(windows))]
            None => admitted.is_none() && !cwd.starts_with(&self.inner.owned_root),
        }
    }

    pub(crate) async fn wait_for_reference_index(&self) -> ServiceResult<()> {
        self.inner.ready().await?;
        if self
            .inner
            .index_complete
            .load(std::sync::atomic::Ordering::Acquire)
        {
            Ok(())
        } else {
            Err(ServiceError::unavailable(
                "the worktree index is unavailable for file references",
            ))
        }
    }

    pub(crate) fn reference_checkout(
        &self,
        path: &std::path::Path,
        receiver: Option<WorktreeId>,
        canonical_cwd: &std::path::Path,
    ) -> ServiceResult<Option<std::path::PathBuf>> {
        let index = self.inner.state.read();
        let receiver = receiver.or_else(|| {
            canonical_cwd
                .ancestors()
                .find_map(|ancestor| index.by_attached_path(ancestor))
        });
        for ancestor in path.ancestors() {
            if let Some(owner) = index
                .owned_at_path(ancestor)
                .or_else(|| index.by_attached_path(ancestor))
            {
                if Some(owner) != receiver {
                    return Err(ServiceError::invalid(
                        "the reference is in another worktree",
                    ));
                }
                return Ok(Some(ancestor.to_owned()));
            }
        }
        Ok(None)
    }

    /// Leases the owned checkout containing an already canonical cwd.
    /// Only its two directory components below the worktree root are looked up.
    /// A cwd under the root waits for the index to load first: before that
    /// no checkout is known, and a session admitted then would hold nothing.
    pub(crate) async fn lease_cwd(
        &self,
        cwd: &std::path::Path,
    ) -> ServiceResult<Option<WorktreeLease>> {
        let root = &self.inner.owned_root;
        #[cfg(windows)]
        let Some(relative) = spawn_owned_rel(cwd, root).await? else {
            return Ok(None);
        };
        #[cfg(not(windows))]
        let Ok(relative) = cwd.strip_prefix(root) else {
            return Ok(None);
        };
        self.inner.ready().await?;
        // A boot whose store read failed is ready with an empty index: no
        // checkout under the root can be found, so none can be held.
        if !self
            .inner
            .index_complete
            .load(std::sync::atomic::Ordering::Acquire)
        {
            #[cfg(windows)]
            return Err(ServiceError::unavailable(
                "Fleet can't check this folder: its worktree list isn't complete, or the drive does not support Windows file IDs (for example exFAT). Restart Fleet. If that does not help, move the folder to an NTFS drive.",
            ));
            #[cfg(not(windows))]
            return Err(ServiceError::unavailable(
                "Fleet could not load the worktrees at its start. It works after the person restarts Fleet. If not, its log says why",
            ));
        }
        let mut parts = relative.components();
        let (Some(project), Some(slug)) = (parts.next(), parts.next()) else {
            return Ok(None);
        };
        let checkout = root.join(project).join(slug);
        let mut st = self.inner.state.write();
        let Some(id) = st.owned_at_path(&checkout) else {
            return Ok(None);
        };
        self.lease_locked(&mut st, id).map(Some)
    }

    /// Returns a keyed reuse result before a forced caller drains any checkout.
    pub(crate) async fn replay_reuse(
        &self,
        ctx: &RequestCtx,
    ) -> ServiceResult<Option<WorktreeEntry>> {
        self.inner.ready().await?;
        let Some(key) = ledger::ledger_key(reuse::KIND, ctx) else {
            return Ok(None);
        };
        let _key = self.inner.locks.lock(key.clone()).await;
        self.inner.replay_reuse(&key).await
    }

    /// Acquires the kernel's draining mark without taking another operation's mark.
    pub(crate) fn begin_draining(&self, id: WorktreeId) -> ServiceResult<()> {
        let mut state = self.inner.state.write();
        let entry = state.get_mut(id).ok_or_else(|| self.inner.unknown(id))?;
        if entry.busy || entry.draining {
            return Err(ServiceError::conflict(
                "worktree lifecycle operation already in progress",
            ));
        }
        entry.draining = true;
        Ok(())
    }

    /// Marks a worktree as draining (no new leases) or clears the mark.
    /// The kernel's forced-removal path drains first, stops the sessions in
    /// the worktree, then calls [`WorktreeService::remove`] with `force`.
    pub fn set_draining(&self, id: WorktreeId, draining: bool) -> ServiceResult<()> {
        let mut st = self.inner.state.write();
        let entry = st.get_mut(id).ok_or_else(|| ServiceError::not_found(id))?;
        entry.draining = draining;
        Ok(())
    }

    /// Outstanding leases on a worktree.
    #[must_use]
    pub fn lease_count(&self, id: WorktreeId) -> u32 {
        self.inner.state.read().get(id).map_or(0, |e| e.leases)
    }

    /// Removes a worktree.
    ///
    /// The worktree is first marked `draining` (new leases refused),
    /// atomically with checking its leases. Without `force` the removal is
    /// then refused with `Conflict` while any lease is held ("in use by N
    /// sessions") or the tree is dirty; the draining mark is cleared again on
    /// refusal or failure unless the caller had set it with
    /// [`WorktreeService::set_draining`]. With `force`, held leases do not
    /// block: the caller is expected to have drained and stopped the sessions.
    pub async fn remove(&self, id: WorktreeId, force: bool) -> ServiceResult<Option<String>> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.remove(id, force).await }).await
    }

    /// Lists the worktrees of the project's local repository that could be
    /// attached (`git worktree list`), flagging those already tracked.
    pub async fn discover(
        &self,
        project: ProjectId,
    ) -> ServiceResult<Vec<fleet_core::model::WorktreeCandidate>> {
        self.inner.discover(project).await
    }

    /// Attaches an existing worktree of the user's repository to `project`
    /// (idempotent per canonical path). See `attach.rs` for the rules.
    pub async fn attach(
        &self,
        ctx: &RequestCtx,
        project: ProjectId,
        path: std::path::PathBuf,
        slug: Option<Slug>,
    ) -> ServiceResult<WorktreeEntry> {
        let inner = Arc::clone(&self.inner);
        let origin = self
            .resolve_creation_worktree(creation_origin(ctx, CreationKind::Attach))
            .await?;
        ledger::detached(async move { inner.attach(origin, project, path, slug).await }).await
    }

    /// Attaches several existing worktrees of the user's repository to
    /// `project` (at most [`fleet_protocol::MAX_ATTACH_PATHS`]); one result
    /// per path, in order, so a bad path never fails the others. A checkout
    /// that is newly tracked gets the label Canopy's user gave it, when
    /// Canopy knows it (`hints.rs`); one already tracked is left as it is.
    pub async fn attach_many(
        &self,
        ctx: &RequestCtx,
        project: ProjectId,
        paths: Vec<std::path::PathBuf>,
    ) -> ServiceResult<Vec<fleet_protocol::response::AttachResult>> {
        let items = paths.into_iter().map(AttachItem::new).collect();
        let origin = self
            .resolve_creation_worktree(creation_origin(ctx, CreationKind::Attach))
            .await?;
        self.attach_items(origin, project, items).await
    }

    /// [`WorktreeService::attach_many`] with the label each path should get
    /// if it is newly tracked (what an import read from its source). A path
    /// with no label asks the other tools' names as usual.
    pub async fn attach_many_labelled(
        &self,
        origin: WorktreeCreation,
        project: ProjectId,
        paths: Vec<(std::path::PathBuf, Option<fleet_core::WorktreeLabel>)>,
    ) -> ServiceResult<Vec<fleet_protocol::response::AttachResult>> {
        let origin = self.resolve_creation_worktree(origin).await?;
        let items = paths
            .into_iter()
            .map(|(path, label)| AttachItem {
                label,
                ..AttachItem::new(path)
            })
            .collect();
        self.attach_items(origin, project, items).await
    }

    async fn attach_items(
        &self,
        origin: WorktreeCreation,
        project: ProjectId,
        items: Vec<AttachItem>,
    ) -> ServiceResult<Vec<fleet_protocol::response::AttachResult>> {
        if items.len() > fleet_protocol::MAX_ATTACH_PATHS {
            return Err(ServiceError::invalid(format!(
                "attach_worktrees takes at most {} paths, got {}",
                fleet_protocol::MAX_ATTACH_PATHS,
                items.len()
            )));
        }
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.attach_many(origin, project, items).await }).await
    }

    /// Untracks an attached worktree. Without `force` this is refused while
    /// any session holds a lease; with `force` the caller (the kernel) has
    /// already drained and stopped the sessions. Never touches the checkout.
    pub async fn detach(&self, id: WorktreeId, force: bool) -> ServiceResult<()> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.detach(id, force).await }).await
    }

    /// Sets, clears or leaves the display label of a worktree (owned or
    /// attached; fleet metadata only). See `label.rs`.
    pub async fn update(
        &self,
        id: WorktreeId,
        label: fleet_core::Change<String>,
    ) -> ServiceResult<WorktreeEntry> {
        self.update_meta(id, label, None).await
    }

    /// [`Self::update`], and pins (`Some(true)`), unpins (`Some(false)`) or
    /// leaves (`None`) the worktree's pin in the same edit.
    pub async fn update_meta(
        &self,
        id: WorktreeId,
        label: fleet_core::Change<String>,
        pinned: Option<bool>,
    ) -> ServiceResult<WorktreeEntry> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.update(id, label, pinned).await }).await
    }

    /// Reads the tracked comparison choice and its resolved diff-stat base.
    pub async fn read_base(
        &self,
        id: WorktreeId,
    ) -> ServiceResult<fleet_protocol::response::WorktreeBase> {
        self.inner.read_base(id).await
    }

    /// Sets a validated comparison ref, or restores default comparison.
    pub async fn set_base(
        &self,
        id: WorktreeId,
        base_branch: Option<CompactString>,
    ) -> ServiceResult<fleet_protocol::response::WorktreeBase> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.set_base(id, base_branch).await }).await
    }

    /// Moves a worktree within its project's persisted user order.
    pub(crate) async fn move_worktree(
        &self,
        worktree: WorktreeId,
        anchor: WorktreeId,
        place: fleet_core::order::Place,
    ) -> ServiceResult<()> {
        self.inner.move_worktree(worktree, anchor, place).await
    }

    /// Requests an immediate status refresh (results arrive as events).
    /// Unknown ids are ignored.
    pub async fn refresh(&self, ids: Vec<WorktreeId>) -> ServiceResult<()> {
        self.inner.ready().await?;
        let mut refused = Vec::new();
        let (targets, commons) = {
            let st = self.inner.state.read();
            let mut commons = std::collections::HashSet::<PathBuf>::new();
            let targets: Vec<(WorktreeId, PathBuf, ProjectId, Option<PathBuf>)> = ids
                .into_iter()
                .filter_map(|id| {
                    let e = st.get(id)?;
                    if e.refused {
                        let ok = matches!(e.row.state, fleet_core::model::WorktreeState::Ready);
                        refused.extend(ok.then(|| (id, e.row.path.clone())));
                        return None;
                    }
                    let common = e.attachment.as_ref().map(|attachment| {
                        commons.insert(attachment.common.clone());
                        attachment.common.clone()
                    });
                    matches!(e.row.state, fleet_core::model::WorktreeState::Ready)
                        .then(|| (id, e.row.path.clone(), e.row.project_id, common))
                })
                .collect();
            (targets, commons)
        };
        for (id, path, project, common) in targets {
            if let Some(common) = common {
                self.inner.ensure_user_diff_base_for_id(&common, id).await;
            } else {
                let mirror = self.inner.deps.paths.mirror(project);
                self.inner
                    .ensure_project_diff_base_for_id(project, id, &mirror)
                    .await;
            }
            self.inner.scheduler.mark_dirty(id, path, Priority::Visible);
        }
        // Someone is looking at this repository: if its watcher has not yet
        // shown that it delivers, re-read the whole repository's worktrees too
        // (stats only), not just the ones asked for.
        if !commons.is_empty() {
            let inner = Arc::clone(&self.inner);
            tokio::spawn(async move { inner.reread_unproven(commons).await });
        }
        self.inner.resolve_rows(refused).await;
        Ok(())
    }

    /// Cached observed status, if computed.
    #[must_use]
    pub fn status(&self, id: WorktreeId) -> Option<WorktreeStatus> {
        self.inner.state.read().get(id)?.status.clone()
    }

    /// Hint from the session manager: a turn ended in this worktree, so its
    /// work tree probably changed.
    pub fn touched(&self, id: WorktreeId) {
        let path = {
            let st = self.inner.state.read();
            let Some(e) = st.get(id) else { return };
            if !matches!(e.row.state, fleet_core::model::WorktreeState::Ready) {
                return;
            }
            e.row.path.clone()
        };
        self.inner
            .scheduler
            .mark_dirty(id, path, Priority::Background);
    }

    /// Total worktrees (for status counters).
    #[must_use]
    pub fn count(&self) -> u64 {
        u64::try_from(self.inner.state.read().len()).unwrap_or(u64::MAX)
    }

    /// Worktrees with a cached observed status (O(worktrees); for tests and
    /// diagnostics, not hot paths).
    #[must_use]
    pub fn status_count(&self) -> usize {
        self.inner
            .state
            .read()
            .iter()
            .filter(|e| e.status.is_some())
            .count()
    }
}

impl Inner {
    /// Supplies the status worker with the comparison base and its previous
    /// git-side cache. `None` means the repository-wide base lookup has not
    /// completed yet; an absent base inside `Some` is a resolved no-base case.
    fn diff_inputs(&self, id: WorktreeId) -> Option<DiffInputs> {
        let state = self.state.read();
        let entry = state.get(id)?;
        entry.diff_base_ready.then(|| DiffInputs {
            base: entry.diff_base.clone(),
            cache: entry.diff_cache.clone(),
            previous_diff: entry.status.as_ref().and_then(|status| status.diff.clone()),
        })
    }
}

impl Inner {
    /// Waits until the index is loaded (or the daemon is shutting down).
    async fn ready(&self) -> ServiceResult<()> {
        let mut rx = self.ready.subscribe();
        tokio::select! {
            biased;
            () = self.deps.shutdown.cancelled() => Err(ServiceError::shutting_down()),
            r = rx.wait_for(|ready| *ready) => {
                r.map(|_| ()).map_err(|_| ServiceError::unavailable("worktree service stopped"))
            }
        }
    }

    /// The answer for a worktree that is not in the index. Call it with the
    /// index locked: boot fills the index before it sets `ready`.
    fn unknown(&self, id: WorktreeId) -> ServiceError {
        if *self.ready.borrow() {
            if !(self.index_complete).load(std::sync::atomic::Ordering::Acquire) {
                return ServiceError::unavailable(format!(
                    "Fleet could not load the worktrees at its start and does not know {id}. It works after the person restarts Fleet. If not, its log says why"
                ));
            }
            return ServiceError::not_found(id);
        }
        let mut error = ServiceError::unavailable(format!(
            "Fleet still loads the worktrees after its start; {id} is not loaded yet, try again"
        ));
        error.retry_after_ms = Some(5_000);
        error
    }

    /// The row of `id` has left the index, so no session can open there again: what waits for its
    /// sessions ends, and each sender is told. No message comes after it (`check_mail_target`).
    /// Call it without the order lock and the index lock: it reads the store, and a send holds
    /// the queue when it looks at the index.
    async fn end_mail(&self, id: WorktreeId) {
        if let Some(broker) = self.broker.get().and_then(Weak::upgrade)
            && let Err(error) = broker.settle_worktree_mail(id, true).await
        {
            tracing::warn!(worktree = %id, %error, "could not end the messages of a worktree that is gone");
        }
    }

    async fn worktree_row(&self, id: WorktreeId) -> ServiceResult<Option<Worktree>> {
        if let Some(entry) = self.state.read().get(id) {
            return Ok(Some(entry.row.clone()));
        }
        Ok(self
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get(conn, id))
            .await?)
    }

    async fn project(&self, id: ProjectId) -> ServiceResult<Project> {
        self.deps
            .store
            .read(move |conn| projects::get(conn, id))
            .await?
            .ok_or_else(|| ServiceError::not_found(id))
    }

    /// [`Self::project`], refusing one whose mirror is not made yet (or
    /// could not be): nothing can be checked out of it.
    async fn ready_project(&self, id: ProjectId) -> ServiceResult<Project> {
        let project = self.project(id).await?;
        crate::projects::require_ready(&project)?;
        Ok(project)
    }
}

/// Maps a store failure of a paged read (a bad client cursor is the
/// client's fault, not ours).
pub(crate) fn map_store_page(e: fleet_store::StoreError) -> ServiceError {
    match e {
        fleet_store::StoreError::BadCursor => ServiceError::invalid("malformed page cursor"),
        other => other.into(),
    }
}

/// Subscription filter for project lifecycle events only.
fn projects_only() -> fleet_protocol::event::SubscriptionFilter {
    fleet_protocol::event::SubscriptionFilter {
        topics: fleet_protocol::event::Topics {
            projects: true,
            ..fleet_protocol::event::Topics::NONE
        },
        ..Default::default()
    }
}

/// The refusal `text`, with the Git command only in the message for the person:
/// nobody else runs Git in Fleet's own copy. A quote is not safe to paste.
fn missing_checkout(text: &str, mirror: &Path, path: &Path) -> ServiceError {
    let mut person = format!("{text}. If its disk is not connected, connect it");
    let run = format!(
        "git --git-dir='{}' worktree remove '{}'",
        mirror.display(),
        path.display()
    );
    if run.matches('\'').count() == 4 && !text.contains(fleet_git::worktree::LOCKED) {
        person += ". If you deleted the folder and need nothing from it, run: ";
        person += &run;
    }
    let mut error = ServiceError::conflict(format!("{text}. Ask the person"));
    error.for_person = Some(Box::new(ServiceError::conflict(person)));
    error
}

/// Maps a git failure onto the wire error classes.
pub(crate) fn map_git(e: GitError) -> ServiceError {
    match e {
        GitError::BranchExists(b) => ServiceError::conflict(format!(
            "branch {b} already exists in the project mirror; choose another branch or slug"
        )),
        GitError::BranchInUse(b) => ServiceError::conflict(format!(
            "branch {b} is already checked out in another worktree"
        )),
        GitError::PathExists(p) => {
            ServiceError::conflict(format!("path already exists: {}", p.display()))
        }
        GitError::BadRef(r) => ServiceError::invalid(format!("unknown ref: {r}")),
        GitError::InvalidInput(m) => ServiceError::invalid(m),
        GitError::MissingCheckout {
            ref mirror,
            ref path,
            ..
        } => missing_checkout(&e.to_string(), mirror, path),
        e @ GitError::Timeout { .. } => ServiceError::new(ErrorCode::Timeout, e.to_string()),
        other => ServiceError::internal(format!("git: {other}")),
    }
}

impl Inner {
    /// Serializes order changes and full-row writers within one project.
    pub(super) async fn order_lock(
        &self,
        project: ProjectId,
    ) -> crate::worktrees::ledger::KeyGuard {
        self.locks.lock(format!("worktree.order:{project}")).await
    }

    /// Keeps lifecycle writes and events from restoring stale order or membership.
    /// Callers hold [`Inner::order_lock`] across the write and publication.
    pub(super) async fn preserve_rank(&self, row: &mut Worktree) -> ServiceResult<()> {
        let preserved = self
            .state
            .read()
            .get(row.id)
            .map(|entry| (entry.row.rank, entry.row.group));
        if let Some((rank, group)) = preserved {
            row.rank = rank;
            row.group = group;
            return Ok(());
        }
        let id = row.id;
        if let Some(current) = self
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get(conn, id))
            .await?
        {
            row.rank = current.rank;
            row.group = current.group;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::event::TurnInput;

    #[tokio::test]
    async fn scheduled_cold_open_stays_pending_on_shutdown_during_the_cwd_lease() {
        check_scheduled_shutdown(TurnInput::text("later"), None).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn scheduled_cold_open_with_attachment_stays_pending_on_shutdown() {
        let files = crate::test_tempdir::tempdir().unwrap();
        let note = files.path().canonicalize().unwrap().join("note.txt");
        std::fs::write(&note, b"note").unwrap();
        let input = TurnInput::text("later")
            .with_attachments([fleet_core::attachment::AttachmentRequest::new(note)]);
        check_scheduled_shutdown(input, None).await;
    }

    #[tokio::test]
    async fn scheduled_cold_open_with_guard_stays_pending_on_shutdown_at_the_second_lease() {
        let guard: crate::reach::SendGuard = Arc::new(|| Box::pin(async { Ok(()) }));
        check_scheduled_shutdown(TurnInput::text("later"), Some(guard)).await;
    }

    async fn check_scheduled_shutdown(input: TurnInput, guard: Option<crate::reach::SendGuard>) {
        use crate::error::UnsentCause;
        use fleet_core::event::Provenance;
        use fleet_core::scheduled::ScheduledState;
        use fleet_core::{Timestamp, TurnId};
        use fleet_harness::fake::{FakeConfig, FakeDriver};

        let home = crate::test_tempdir::tempdir().unwrap();
        let paths = crate::Paths::new(home.path());
        let cwd = paths.worktrees.join("project/checkout");
        std::fs::create_dir_all(&cwd).unwrap();
        let kernel = crate::test_support::open(
            paths,
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new().with(Arc::new(FakeDriver::new(FakeConfig::default()))),
            fleet_proc::Supervisor::default(),
        )
        .await
        .unwrap();
        let ctx = RequestCtx::internal();
        let request = serde_json::from_value(serde_json::json!({
            "harness": { "kind": "fake" }, "cwd": cwd,
        }))
        .unwrap();
        let session = kernel.sessions.create(&ctx, request).await.unwrap();
        assert!(session.worktree_id.is_none());
        kernel.sessions.park(session.id).await.unwrap();
        let mut send = kernel
            .scheduled
            .schedule(
                &ctx,
                session.id,
                input,
                fleet_protocol::request::SendOptions::default(),
                Timestamp(Timestamp::now().0 + 60_000),
                None,
            )
            .await
            .unwrap();
        let index = &kernel.worktrees.inner;
        index
            .index_complete
            .store(false, std::sync::atomic::Ordering::Release);
        let deliver = |turn| {
            kernel.sessions.send_turn_scheduled(
                &ctx,
                session.id,
                send.input.clone(),
                &send.options,
                Provenance::Human,
                turn,
                guard.clone(),
            )
        };
        let error = deliver(TurnId::new()).await.unwrap_err();
        let expected = if guard.is_some() {
            ErrorCode::Conflict
        } else {
            ErrorCode::Unavailable
        };
        assert_eq!(error.code, expected);
        assert!(error.not_sent && error.unsent_cause.is_none());

        index.ready.send_replace(false);
        let turn = TurnId::new();
        let error = {
            let mut delivery = Box::pin(deliver(turn));
            let stop_at_index = std::future::poll_fn(|cx| {
                let before = index.ready.receiver_count();
                let result = delivery.as_mut().poll(cx);
                if index.ready.receiver_count() > before {
                    kernel.deps.shutdown.cancel();
                }
                result
            });
            tokio::time::timeout(std::time::Duration::from_secs(10), stop_at_index)
                .await
                .expect("scheduled send reached the worktree index")
                .unwrap_err()
        };
        assert_eq!(error.unsent_cause, Some(UnsentCause::Shutdown));
        let id = send.id;
        send.state = ScheduledState::Sending;
        send.turn = Some(turn);
        kernel.scheduled.finish_test_delivery(send, error).await;
        let stored = kernel.scheduled.get(id).await.unwrap();
        assert_eq!(stored.state, ScheduledState::Pending);
        assert_eq!((stored.turn, stored.error), (None, None));
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_takes_priority_over_a_ready_worktree_index() {
        let home = crate::test_tempdir::tempdir().unwrap();
        let kernel = crate::test_support::open(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::default(),
        )
        .await
        .unwrap();
        kernel.worktrees.wait_ready().await.unwrap();
        kernel.deps.shutdown.cancel();
        for _ in 0..32 {
            let error = kernel.worktrees.wait_ready().await.unwrap_err();
            assert_eq!(error.code, fleet_protocol::ErrorCode::Unavailable);
        }
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn project_catch_up_waits_for_the_requested_pass() {
        let home = crate::test_tempdir::tempdir().unwrap();
        let kernel = crate::test_support::open(
            crate::Paths::new(home.path()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::default(),
        )
        .await
        .unwrap();
        let service = &kernel.worktrees;
        let project = ProjectId::new();
        let scope = resume::Scope::Project(project);
        let mut run = service.inner.catching_up.enter(scope).unwrap();
        let mut request = std::pin::pin!(service.catch_up_project(project));
        assert!(futures::poll!(&mut request).is_pending());
        assert!(run.again());
        assert!(futures::poll!(&mut request).is_pending());
        assert!(!run.again());
        assert!(futures::poll!(&mut request).is_ready());
    }

    #[test]
    fn a_quote_in_a_path_leaves_the_command_out() {
        for text in ["text", fleet_git::worktree::LOCKED] {
            for path in ["/a b", "/a'b"] {
                let error = missing_checkout(text, Path::new("/m"), Path::new(path));
                let person = error.for_person.unwrap().message;
                let command = text == "text" && path == "/a b";
                assert_eq!(person.contains("git --git-dir="), command, "{person}");
            }
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_verify_checkout_refuses_non_local_junctions() {
        use crate::win_fs::tests::{create_raw_ntfs_junction as rj, vol_guid_target as vg};
        use crate::{DaemonConfig, DriverRegistry, Paths, test_support, test_tempdir};
        let (tmp, pid) = (test_tempdir::tempdir().unwrap(), ProjectId::new());
        let (drv, sup) = (DriverRegistry::new(), fleet_proc::Supervisor::new());
        let (paths, cfg) = (Paths::new(tmp.path().join("f")), DaemonConfig::default());
        let kn = test_support::open(paths, cfg, drv, sup).await.unwrap();
        let [dir, uj, vj] = ["co", "u", "v"].map(|s| tmp.path().join(s));
        let wd = kn.deps.paths.mirror(pid).join("worktrees");
        let (admin, va) = (wd.join("wt"), wd.join("va"));
        std::fs::create_dir_all(&admin).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(".git"), format!("gitdir: {}", admin.display())).unwrap();
        rj(&uj, r"\??\UNC\192.0.2.1\s\r", r"\\192.0.2.1\s\r").unwrap();
        rj(&vj, &vg(&dir), &vg(&dir)).unwrap();
        rj(&va, &vg(&admin), &vg(&admin)).unwrap();
        let [ok, uw, vw, ev] = std::array::from_fn(|_| WorktreeId::new());
        let (co, wt) = (&dir, "wt");
        for (id, path, adm) in [(ok, co, wt), (uw, &uj, wt), (vw, &vj, wt), (ev, co, "va")] {
            let row = serde_json::json!({"id":id,"project_id":pid,"slug":"s","branch":"b","base_ref":"main","path":path,"origin":"owned","state":{"state":"ready"},"created_at":1});
            let mut st = kn.worktrees.inner.state.write();
            st.insert(serde_json::from_value(row).unwrap(), None);
            st.set_admin(id, Some(adm.into()));
        }
        for (id, want) in [(ok, true), (uw, false), (vw, false), (ev, false)] {
            assert_eq!(kn.worktrees.verify_checkout(id).await.is_some(), want);
        }
        let v = format!(r"gitdir: \\?\{}", &vg(&admin)[4..]);
        std::fs::write(dir.join(".git"), v).unwrap();
        assert!(kn.worktrees.verify_checkout(ok).await.is_none());
        kn.shutdown().await;
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_owned_root_and_containment_handle_path_forms_and_undecidable() {
        use crate::{DaemonConfig, DriverRegistry, Paths, test_support, test_tempdir};
        use std::sync::atomic::Ordering::Release;
        let (td, id) = (test_tempdir::tempdir().unwrap(), WorktreeId::new());
        let (drv, sup) = (DriverRegistry::new(), fleet_proc::Supervisor::new());
        let (cfg, hp) = (DaemonConfig::default(), Paths::new(td.path().join("H")));
        let kn = test_support::open(hp, cfg, drv, sup).await.unwrap();
        let (mut dp, p) = (kn.deps.clone(), Paths::new(td.path().join("Fresh")));
        dp.paths = Arc::new(p.clone());
        let w = WorktreeService::new(dp);
        assert!(!p.worktrees.exists() && w.inner.owned_root.to_string_lossy().starts_with(r"\\?\"));
        let (wt, sb) = (p.worktrees.join("proj/slug"), p.home.join("worktrees2/p/s"));
        std::fs::create_dir_all(&wt).unwrap();
        std::fs::create_dir_all(&sb).unwrap();
        let cn = wt.canonicalize().unwrap();
        let row = serde_json::json!({"id":id,"project_id":ProjectId::new(),"slug":"slug","branch":"b","base_ref":"main","path":cn,"origin":"owned","state":{"state":"ready"},"created_at":1});
        let rw = serde_json::from_value(row).unwrap();
        w.inner.state.write().insert(rw, None);
        w.inner.ready.send_replace(true);
        w.inner.index_complete.store(true, Release);
        let sl = crate::projects::tests::windows_slash_path(&cn);
        let (m, u) = (p.worktrees.join("m"), Path::new(r"\\192.0.2.1\share\x"));
        assert_eq!(w.checkout_at(&sl).await, Some(id));
        assert!(w.checkout_at(&sb).await.is_none() && w.checkout_at(u).await.is_none());
        let jm = |pt| w.job_directory_matches(pt, None);
        assert!(jm(&sb) && !jm(&sl) && !jm(&m) && !jm(u) && w.job_directory_matches(&cn, Some(id)));
        assert_eq!(w.lease_cwd(&sl).await.unwrap().map(|l| l.id()), Some(id));
        w.inner.index_complete.store(false, Release);
        let err = w.lease_cwd(u).await.unwrap_err();
        assert!(err.code == ErrorCode::Unavailable && err.message.contains("Windows file IDs"));
        assert!(err.message.contains("Restart Fleet") && err.message.contains("NTFS drive"));
        assert!(w.lease_cwd(&sb).await.unwrap().is_none());
        kn.shutdown().await;
    }
}
