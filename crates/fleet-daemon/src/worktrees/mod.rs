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
//!   [`fleet_git::Reaper`], delete the row, and *debounce* `git worktree
//!   prune` per mirror (it is O(worktrees)); `create` flushes a pending prune
//!   only when it reuses a user-chosen slug or branch.
//! * **Cancellation.** Mutations run as detached tasks, so a client that
//!   disconnects mid-request cannot leave a half-applied operation behind.

mod attach;
mod base;
mod base_poll;
mod boot;
mod coalesce;
mod groups;
mod hints;
mod identity;
mod index;
mod label;
pub(crate) mod ledger;
mod lifecycle;
mod listing;
mod order;
mod prune;
mod resume;
mod reuse;
mod snapshot;
mod status;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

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
use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::ctx::{Caller, RequestCtx};
use crate::error::{ServiceError, ServiceResult};
use crate::kernel::Deps;

use self::attach::AttachItem;
use self::hints::LabelHints;
use self::index::Index;
use self::ledger::KeyedLocks;
use self::prune::Pruner;

pub(crate) use self::snapshot::key as status_snapshot_key;

/// Concurrent trash deletions.
const REAPER_CONCURRENCY: usize = 2;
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

type TrackingBases = index::PathMap<HashMap<CompactString, Option<CompactString>>>;
type PackedRefCaches = index::PathMap<Arc<Mutex<fleet_git::attach::PackedRefsCache>>>;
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
    state: identity::GuardedRwLock<Index>,
    /// Canonical checkout root, fixed when the service is constructed.
    owned_root: PathBuf,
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
    tracking_bases: identity::GuardedMutex<TrackingBases>,
    base_probes: identity::GuardedMutex<base_poll::BaseProbes>,
    ref_checks: Arc<base_poll::RefChecks>,
    tracking_slots: tokio::sync::Semaphore,
    #[cfg(feature = "test-support")]
    tracking_waiting: tokio::sync::Notify,
    /// Parsed packed local refs, shared by every checkout of a repository.
    packed_refs: identity::GuardedMutex<PackedRefCaches>,
    /// Coalesces retries while a repository's base is unresolved.
    resolving_diff: coalesce::Coalescer<status::WatchKey>,
    watchers: tokio::sync::Mutex<HashMap<ProjectId, Watch>>,
    /// One watcher per user repository common dir (attached worktrees).
    repo_watchers: identity::GuardedAsyncMutex<index::PathMap<Watch>>,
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
    pruner: Pruner,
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
            "the checkout of worktree {id} is missing (deleted, moved, or no longer a worktree of its project); restore it and refresh, or detach the worktree"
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
}

impl WorktreeService {
    /// Creates the service.
    #[must_use]
    pub fn new(deps: Deps) -> Self {
        let (tx, rx) = mpsc::channel(STATUS_RESULTS);
        // One reaper per trash directory, shared with the project service.
        let reaper = Reaper::shared(deps.paths.trash.clone(), REAPER_CONCURRENCY);
        let pruner = Pruner::new(deps.clone());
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
                state: identity::GuardedRwLock::new(Index::default()),
                owned_root,
                ready: watch::channel(false).0,
                index_complete: std::sync::atomic::AtomicBool::new(false),
                scheduler: StatusScheduler::with_diff_inputs(runner, concurrency, tx, diff_inputs),
                status_rx: Mutex::new(Some(rx)),
                git_ahead_behind: tokio::sync::OnceCell::new(),
                tracking_bases: identity::GuardedMutex::new(index::PathMap::new()),
                base_probes: identity::GuardedMutex::new(base_poll::BaseProbes::default()),
                ref_checks: Arc::default(),
                tracking_slots: tokio::sync::Semaphore::new(BASE_RESOLUTION_CONCURRENCY),
                #[cfg(feature = "test-support")]
                tracking_waiting: tokio::sync::Notify::new(),
                packed_refs: identity::GuardedMutex::new(index::PathMap::new()),
                resolving_diff: coalesce::Coalescer::new(),
                watchers: tokio::sync::Mutex::new(HashMap::new()),
                repo_watchers: identity::GuardedAsyncMutex::new(index::PathMap::new()),
                watch_starting: Mutex::new(HashMap::new()),
                watch_slots: tokio::sync::Semaphore::new(status::WATCH_START_CONCURRENCY),
                interactive_watch_slots: tokio::sync::Semaphore::new(
                    status::INTERACTIVE_WATCH_CONCURRENCY,
                ),
                catching_up: coalesce::Coalescer::new(),
                attach_lock: tokio::sync::Mutex::new(()),
                label_hints: LabelHints::new(canopy_roots),
                reaper,
                pruner,
                locks: KeyedLocks::default(),
                snapshots: snapshot::Dirty::default(),
            }
        });
        Self {
            inner,
            #[cfg(feature = "test-support")]
            ready_wait_observer: None,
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
        if let Some(entry) = self.inner.state.read().get(id) {
            return Ok(entry.row.clone());
        }
        self.inner
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get(conn, id))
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
        ledger::detached(async move {
            inner
                .create(key, origin, project, slug, base_ref, branch, group)
                .await
        })
        .await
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

    pub(crate) async fn verify_checkout(&self, id: WorktreeId) -> Option<CheckoutIdentity> {
        self.verify_with(id, || {}).await
    }

    async fn verify_with(
        &self,
        id: WorktreeId,
        observe: impl FnOnce() + Send + 'static,
    ) -> Option<CheckoutIdentity> {
        use fleet_git::attach::{CheckoutLink, resolve_link};
        let snapshot = self.checkout(&self.inner.state.read(), id)?;
        let check = move || {
            identity::with_blocking_probe_scope(|| {
                let (_, path, attached, expected) = &snapshot;
                observe();
                let CheckoutLink::GitDir(dir) = resolve_link(path) else {
                    return None;
                };
                let valid = verify_git_dir(expected, &dir, *attached);
                valid.then_some(snapshot)
            })
        };
        let result = tokio::task::spawn_blocking(check).await.ok().flatten();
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
    pub fn change_admin(&self, id: WorktreeId, name: Option<&str>) {
        self.inner.state.write().set_admin(id, name.map(Into::into));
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
        let entry = st.get_mut(id).ok_or_else(|| ServiceError::not_found(id))?;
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
        let Ok(OwnedContainment::Checkout(checkout)) =
            owned_containment_async(cwd, &self.inner.owned_root).await
        else {
            return None;
        };
        let resolved = identity::ResolvedPath::resolve_async(&checkout).await;
        self.inner.state.read().owned_at_path(&resolved)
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
        self.reference_checkout_with(path, receiver, canonical_cwd, |p| {
            identity::with_blocking_probe_scope(|| identity::ResolvedPath::resolve_blocking(p))
        })
    }

    fn reference_checkout_with(
        &self,
        path: &std::path::Path,
        receiver: Option<WorktreeId>,
        canonical_cwd: &std::path::Path,
        mut probe: impl FnMut(&std::path::Path) -> identity::ResolvedPath,
    ) -> ServiceResult<Option<std::path::PathBuf>> {
        let cwd_ancestors: Vec<identity::ResolvedPath> = if receiver.is_some() {
            Vec::new()
        } else {
            canonical_cwd.ancestors().map(&mut probe).collect()
        };
        let path_ancestors: Vec<identity::ResolvedPath> = path.ancestors().map(probe).collect();
        let index = self.inner.state.read();
        let cwd_attached: &[WorktreeId] = if receiver.is_some() {
            &[]
        } else {
            cwd_ancestors
                .iter()
                .find_map(|ancestor| {
                    let ids = index.attached_ids_at_path(ancestor);
                    (!ids.is_empty()).then_some(ids)
                })
                .unwrap_or(&[])
        };
        for (idx, ancestor) in path_ancestors.iter().enumerate() {
            #[cfg(not(windows))]
            let _ = idx;
            let owned = index.owned_ids_at_path(ancestor);
            let attached = index.attached_ids_at_path(ancestor);
            if !owned.is_empty() || !attached.is_empty() {
                let allowed = match receiver {
                    Some(id) => owned.contains(&id) || attached.contains(&id),
                    None => {
                        !cwd_attached.is_empty()
                            && cwd_attached
                                .iter()
                                .any(|id| owned.contains(id) || attached.contains(id))
                    }
                };
                if !allowed {
                    return Err(ServiceError::invalid(
                        "the reference is in another worktree",
                    ));
                }
                return Ok(Some(ancestor.as_path().to_owned()));
            }
            #[cfg(windows)]
            if matches!(
                ancestor.probe(),
                identity::DirProbe::Indeterminate(kind)
                    if !(idx == 0 && *kind == std::io::ErrorKind::NotADirectory)
            ) {
                return Err(ServiceError::unavailable(
                    "cannot verify worktree ownership for path",
                ));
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
        let containment = owned_containment_async(cwd, &self.inner.owned_root).await?;
        let checkout = match containment {
            OwnedContainment::Outside => return Ok(None),
            OwnedContainment::InsideRoot => None,
            OwnedContainment::Checkout(path) => Some(path),
        };
        self.inner.ready().await?;
        // A boot whose store read failed is ready with an empty index: no
        // checkout under the root can be found, so none can be held.
        if !self
            .inner
            .index_complete
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ServiceError::unavailable(
                "the worktree index did not load; a session cannot start inside a fleet checkout",
            ));
        }
        let Some(checkout) = checkout else {
            return Ok(None);
        };
        let checkout_resolved = identity::ResolvedPath::resolve_async(&checkout).await;
        let mut st = self.inner.state.write();
        let Some(id) = st.owned_at_path(&checkout_resolved) else {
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
        let entry = state
            .get_mut(id)
            .ok_or_else(|| ServiceError::not_found(id))?;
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
    pub async fn remove(&self, id: WorktreeId, force: bool) -> ServiceResult<()> {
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
        let (targets, commons) = {
            let st = self.inner.state.read();
            let mut commons = std::collections::HashSet::<PathBuf>::new();
            let targets: Vec<(WorktreeId, PathBuf, ProjectId, Option<PathBuf>)> = ids
                .into_iter()
                .filter_map(|id| {
                    let e = st.get(id)?;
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
            r = rx.wait_for(|ready| *ready) => {
                r.map(|_| ()).map_err(|_| ServiceError::unavailable("worktree service stopped"))
            }
            () = self.deps.shutdown.cancelled() => {
                Err(ServiceError::unavailable("daemon is shutting down"))
            }
        }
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

use self::identity::{same_dir_identity, same_dir_identity_async, same_file_identity_async};

#[derive(Debug, Clone, PartialEq, Eq)]
enum OwnedContainment {
    Outside,
    InsideRoot,
    Checkout(PathBuf),
}

#[cfg(windows)]
fn owned_containment_async(
    cwd: &Path,
    root: &Path,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ServiceResult<OwnedContainment>> + Send>> {
    let cwd = cwd.to_path_buf();
    let root = root.to_path_buf();
    Box::pin(async move {
        identity::run_bounded_probe(identity::IDENTITY_PROBE_DEADLINE, move || {
            owned_containment(&cwd, &root)
        })
        .await
        .unwrap_or_else(|| {
            Err(ServiceError::unavailable(
                "cannot verify worktree containment for cwd",
            ))
        })
    })
}

#[cfg(not(windows))]
fn owned_containment_async(
    cwd: &Path,
    root: &Path,
) -> std::future::Ready<ServiceResult<OwnedContainment>> {
    std::future::ready(Ok(owned_containment(cwd, root)))
}

#[cfg(windows)]
fn owned_containment(cwd: &Path, root: &Path) -> ServiceResult<OwnedContainment> {
    owned_containment_with(cwd, root, |p| identity::ResolvedPath::resolve_blocking(p))
}

#[cfg(windows)]
fn owned_containment_with(
    cwd: &Path,
    root: &Path,
    mut probe: impl FnMut(&Path) -> identity::ResolvedPath,
) -> ServiceResult<OwnedContainment> {
    use std::path::Component;

    if cwd
        .components()
        .any(|c| matches!(c, Component::CurDir | Component::ParentDir))
    {
        return Err(ServiceError::unavailable(
            "cannot verify worktree containment for non-canonical cwd",
        ));
    }
    let root_probe = probe(root);
    match root_probe.probe() {
        identity::DirProbe::NotFound => return Ok(OwnedContainment::Outside),
        identity::DirProbe::Indeterminate(_) => {
            return Err(ServiceError::unavailable(
                "cannot verify worktree root identity",
            ));
        }
        identity::DirProbe::Live { .. } => {}
    }
    let ancestors: Vec<&Path> = cwd.ancestors().collect();
    for (depth, ancestor) in ancestors.iter().enumerate() {
        let anc_probe = probe(ancestor);
        match identity::compare_dir_probes(&anc_probe, &root_probe) {
            identity::DirMatch::Same => {
                return Ok(if depth >= 2 {
                    OwnedContainment::Checkout(ancestors[depth - 2].to_path_buf())
                } else {
                    OwnedContainment::InsideRoot
                });
            }
            identity::DirMatch::Indeterminate => {
                return Err(ServiceError::unavailable(
                    "cannot verify worktree containment for cwd",
                ));
            }
            identity::DirMatch::Distinct => {}
        }
    }
    Ok(OwnedContainment::Outside)
}

#[cfg(not(windows))]
fn owned_containment(cwd: &Path, root: &Path) -> OwnedContainment {
    let Ok(relative) = cwd.strip_prefix(root) else {
        return OwnedContainment::Outside;
    };
    let mut parts = relative.components();
    match (parts.next(), parts.next()) {
        (Some(project), Some(slug)) => OwnedContainment::Checkout(root.join(project).join(slug)),
        _ => OwnedContainment::InsideRoot,
    }
}

fn verify_git_dir(expected: &Path, dir: &Path, attached: bool) -> bool {
    #[cfg(windows)]
    {
        verify_git_dir_with(expected, dir, attached, same_dir_identity)
    }
    #[cfg(not(windows))]
    {
        expected == dir || (!attached && expected.canonicalize().is_ok_and(|real| real == dir))
    }
}

#[cfg(windows)]
fn verify_git_dir_with(
    expected: &Path,
    dir: &Path,
    attached: bool,
    same_dir: impl FnOnce(&Path, &Path) -> bool,
) -> bool {
    if !same_dir(expected, dir) {
        return false;
    }
    path_eq(expected, dir)
        || (!attached
            && expected
                .canonicalize()
                .is_ok_and(|real| path_eq(&real, dir)))
}

pub(super) fn path_eq(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        fleet_core::win_fs::path_eq_ci(a, b)
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

#[cfg(test)]
#[cfg(windows)]
mod windows_tests {
    use fleet_core::Timestamp;
    use fleet_core::model::{
        ProjectSource, ProjectState, WorktreeOrigin, WorktreeReuse, WorktreeState,
    };

    use super::identity::{DirProbe, ExactNormPath, ResolvedPath, WindowsAuthority};
    use super::*;

    pub(super) async fn open_test_kernel(home: &Path) -> Arc<crate::Kernel> {
        crate::Kernel::open(
            crate::Paths::new(home),
            crate::config::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
        )
        .await
        .expect("open daemon kernel")
    }

    pub(super) fn toggle_ascii_case(path: &Path) -> PathBuf {
        let stripped = fleet_core::win_fs::strip_verbatim(&path.to_string_lossy());
        PathBuf::from(
            stripped
                .chars()
                .map(|c| {
                    if c.is_ascii_lowercase() {
                        c.to_ascii_uppercase()
                    } else {
                        c.to_ascii_lowercase()
                    }
                })
                .collect::<String>(),
        )
    }

    pub(super) fn verbatim_form(path: &Path) -> PathBuf {
        let stripped = fleet_core::win_fs::strip_verbatim(&path.to_string_lossy());
        PathBuf::from(format!(r"\\?\{stripped}"))
    }

    pub(super) fn try_enable_case_sensitive(dir: &Path) -> bool {
        use std::os::windows::process::CommandExt as _;
        std::process::Command::new("fsutil.exe")
            .args(["file", "setCaseSensitiveInfo"])
            .arg(dir)
            .arg("enable")
            .creation_flags(0x0800_0000)
            .output()
            .is_ok_and(|out| out.status.success())
    }

    pub(super) fn test_project(
        slug: &str,
        source_path: PathBuf,
        mirror_path: PathBuf,
        local_repo: Option<PathBuf>,
    ) -> Project {
        Project {
            id: ProjectId::new(),
            slug: Slug::parse(slug).unwrap(),
            name: slug.into(),
            source: ProjectSource::Local { path: source_path },
            default_branch: "main".into(),
            mirror_path,
            local_repo,
            state: ProjectState::Ready,
            created_at: Timestamp(1),
            rank: None,
            reuse: WorktreeReuse::default(),
        }
    }

    pub(super) fn test_row(
        project_id: ProjectId,
        slug: &str,
        path: PathBuf,
        origin: WorktreeOrigin,
    ) -> Worktree {
        Worktree {
            pinned: false,
            base_branch: None,
            id: WorktreeId::new(),
            project_id,
            slug: Slug::parse(slug).unwrap(),
            branch: format!("fleet/{slug}").into(),
            base_ref: "refs/heads/main".into(),
            path,
            state: WorktreeState::Ready,
            created_at: Timestamp(1),
            origin,
            label: None,
            rank: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        }
    }

    pub(super) fn run_git(cwd: &Path, args: &[&str]) {
        use std::os::windows::process::CommandExt as _;
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(cwd)
            .creation_flags(0x0800_0000)
            .output()
            .expect("run git");
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    pub(super) fn init_git_repo(repo: &Path) {
        std::fs::create_dir_all(repo).unwrap();
        run_git(repo, &["init", "-b", "main"]);
        run_git(repo, &["config", "user.name", "Test"]);
        run_git(repo, &["config", "user.email", "test@example.com"]);
        std::fs::write(repo.join("README.md"), "hello\n").unwrap();
        run_git(repo, &["add", "README.md"]);
        run_git(repo, &["commit", "-m", "initial"]);
    }

    pub(super) fn live_probe(path: impl AsRef<Path>, fid: u128) -> ResolvedPath {
        let p = path.as_ref();
        ResolvedPath::from_probe(
            p,
            DirProbe::Live {
                id: (WindowsAuthority::Local, (1, fid)),
                final_exact: ExactNormPath::from_path(p),
            },
        )
    }

    pub(super) fn nf_probe(path: impl AsRef<Path>) -> ResolvedPath {
        ResolvedPath::from_probe(path.as_ref(), DirProbe::NotFound)
    }

    pub(super) fn ind_probe(path: impl AsRef<Path>) -> ResolvedPath {
        ResolvedPath::from_probe(
            path.as_ref(),
            DirProbe::Indeterminate(std::io::ErrorKind::PermissionDenied),
        )
    }

    #[tokio::test]
    async fn checkout_at_lease_cwd_reference_and_verify_enforce_identity_and_fail_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let kernel = open_test_kernel(tmp.path()).await;
        let service = &kernel.worktrees;
        service.inner.ready().await.unwrap();

        let project_id = ProjectId::new();
        let checkout = service.inner.owned_root.join("alpha").join("beta");
        std::fs::create_dir_all(checkout.join("nested")).unwrap();
        let mirror = service.inner.deps.paths.mirror(project_id);
        let admin_dir = fleet_git::worktree::admin_dir(&mirror, "beta-admin");
        std::fs::create_dir_all(&admin_dir).unwrap();
        let plain = fleet_core::win_fs::strip_verbatim(&admin_dir.to_string_lossy());
        std::fs::write(
            checkout.join(".git"),
            format!("gitdir: {}\n", plain.replace('\\', "/")),
        )
        .unwrap();

        let row = test_row(
            project_id,
            "beta",
            toggle_ascii_case(&checkout),
            WorktreeOrigin::Owned,
        );
        let row_res = ResolvedPath::resolve_async(&row.path).await;
        service.inner.state.write().insert_resolved(
            row.clone(),
            row_res,
            Some("beta-admin".into()),
        );

        let nested_alt = toggle_ascii_case(&checkout.join("nested"));
        let nested_verb = verbatim_form(&checkout.join("nested"));
        assert_eq!(service.checkout_at(&nested_alt).await, Some(row.id));
        assert_eq!(service.checkout_at(&nested_verb).await, Some(row.id));
        for cwd in [&nested_alt, &nested_verb] {
            assert_eq!(service.lease_cwd(cwd).await.unwrap().unwrap().id(), row.id);
        }
        let ref_file = nested_alt.join("note.txt");
        assert!(
            service
                .reference_checkout(&ref_file, Some(row.id), &nested_verb)
                .unwrap()
                .is_some()
        );
        assert!(
            service
                .reference_checkout(&ref_file, None, &nested_verb)
                .is_err()
        );
        assert!(service.verify_checkout(row.id).await.is_some());

        // Offline roots differing only in case stay isolated.
        let (off_u, off_l) = (
            tmp.path().join("Off").join("Alpha"),
            tmp.path().join("Off").join("alpha"),
        );
        let off_a = test_row(project_id, "off-a", off_u.clone(), WorktreeOrigin::Attached);
        let off_b = test_row(project_id, "off-b", off_l.clone(), WorktreeOrigin::Attached);
        {
            let mut st = service.inner.state.write();
            st.insert(off_a.clone(), None);
            st.insert(off_b, None);
        }
        assert!(
            service
                .reference_checkout(&off_l.join("f"), Some(off_a.id), &off_u)
                .is_err()
        );
        assert!(
            service
                .reference_checkout(&off_u.join("f"), Some(off_a.id), &off_u)
                .unwrap()
                .is_some()
        );

        // owned_containment_with returns Unavailable on non-canonical cwd and Indeterminate probes.
        let root = Path::new(r"C:\home\worktrees");
        let probe = |p: &Path| match p.to_str() {
            Some(r"C:\home\worktrees" | r"Z:\" | r"\\?\c:\home\worktrees") => live_probe(p, 1),
            Some(r"C:\home\WORKTREES") => live_probe(p, 2),
            Some(r"C:\home\worktrees\alpha" | r"Z:\alpha") => live_probe(p, 3),
            Some(r"C:\home\worktrees\alpha\beta" | r"Z:\alpha\beta") => live_probe(p, 4),
            Some(r"C:\home\worktrees\alpha\beta\nested" | r"Z:\alpha\beta\nested") => {
                live_probe(p, 5)
            }
            Some(r"C:\home\WORKTREES\alpha\beta\nested") => live_probe(p, 23),
            Some(r"C:\home\worktrees\ind") => ind_probe(p),
            Some(r"C:\home\worktrees\ind\beta") => live_probe(p, 30),
            _ => nf_probe(p),
        };
        for (cwd, want) in [
            (
                r"C:\home\WORKTREES\alpha\beta\nested",
                Ok(OwnedContainment::Outside),
            ),
            (
                r"C:\home\worktrees\..\WORKTREES\a\b",
                Err(ErrorCode::Unavailable),
            ),
            (r"C:\home\worktrees\ind\beta", Err(ErrorCode::Unavailable)),
            (
                r"C:\home\worktrees\alpha\beta\nested",
                Ok(OwnedContainment::Checkout(PathBuf::from(
                    r"C:\home\worktrees\alpha\beta",
                ))),
            ),
            (r"C:\home\worktrees\alpha", Ok(OwnedContainment::InsideRoot)),
            (
                r"Z:\alpha\beta\nested",
                Ok(OwnedContainment::Checkout(PathBuf::from(r"Z:\alpha\beta"))),
            ),
        ] {
            assert_eq!(
                owned_containment_with(Path::new(cwd), root, probe).map_err(|e| e.code),
                want
            );
        }
        assert_eq!(
            owned_containment_with(Path::new(r"C:\other"), Path::new(r"C:\missing"), |p| {
                nf_probe(p)
            })
            .unwrap(),
            OwnedContainment::Outside
        );
        assert_eq!(
            owned_containment_with(Path::new(r"C:\other"), root, |p| ind_probe(p))
                .unwrap_err()
                .code,
            ErrorCode::Unavailable
        );

        // verify_git_dir_with rejects distinct case-only git dir.
        let loc = |fid: u128| -> identity::WindowsDirId { (WindowsAuthority::Local, (9, fid)) };
        let distinct = |p: &Path| match p.to_str() {
            Some(r"C:\cs\Repo\.git\worktrees\wt" | r"\\?\c:\cs\Repo\.git\worktrees\wt") => {
                Ok(loc(100))
            }
            Some(r"C:\cs\repo\.git\worktrees\wt") => Ok(loc(200)),
            _ => Err(std::io::ErrorKind::NotFound.into()),
        };
        assert!(!verify_git_dir_with(
            Path::new(r"C:\cs\Repo\.git\worktrees\wt"),
            Path::new(r"C:\cs\repo\.git\worktrees\wt"),
            true,
            |a, b| identity::same_dir_identity_with(a, b, distinct)
        ));
        assert!(verify_git_dir_with(
            Path::new(r"C:\cs\Repo\.git\worktrees\wt"),
            Path::new(r"\\?\c:\cs\Repo\.git\worktrees\wt"),
            true,
            |a, b| identity::same_dir_identity_with(a, b, distinct)
        ));

        let cs_home = tmp.path().join("cs-home");
        std::fs::create_dir(&cs_home).unwrap();
        if try_enable_case_sensitive(&cs_home) {
            let (managed, sibling) = (
                cs_home.join("worktrees/alpha/beta/nested"),
                cs_home.join("WORKTREES/alpha/beta/nested"),
            );
            std::fs::create_dir_all(&managed).unwrap();
            std::fs::create_dir_all(&sibling).unwrap();
            let cs_kernel = open_test_kernel(&cs_home).await;
            let cs_svc = &cs_kernel.worktrees;
            cs_svc.inner.ready().await.unwrap();
            let cs_co = cs_svc.inner.owned_root.join("alpha/beta");
            let cs_row = test_row(
                ProjectId::new(),
                "beta",
                cs_co.clone(),
                WorktreeOrigin::Owned,
            );
            let cs_res = ResolvedPath::resolve_async(&cs_co).await;
            cs_svc
                .inner
                .state
                .write()
                .insert_resolved(cs_row.clone(), cs_res, None);
            assert_eq!(cs_svc.checkout_at(&sibling).await, None);
            assert!(cs_svc.lease_cwd(&sibling).await.unwrap().is_none());
            assert_eq!(cs_svc.checkout_at(&managed).await, Some(cs_row.id));
            assert_eq!(
                cs_svc.lease_cwd(&managed).await.unwrap().unwrap().id(),
                cs_row.id
            );
            assert_eq!(
                cs_svc
                    .reference_checkout(&sibling.join("f"), Some(cs_row.id), &managed)
                    .unwrap(),
                None
            );
            cs_kernel.shutdown().await;
        }
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn windows_lock_and_async_worker_probe_guards_enforce_invariants() {
        fn check_under<G>(path: &Path, guard: G) {
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                identity::with_blocking_probe_scope(|| {
                    let _ = identity::probe_dir(path);
                });
            }));
            drop(guard);
            assert!(res.is_err());
        }

        let tmp = tempfile::tempdir().unwrap();
        let kernel = open_test_kernel(tmp.path()).await;
        let inner = &kernel.worktrees.inner;
        let path = tmp.path();

        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = identity::probe_dir(path);
            }))
            .is_err()
        );
        check_under(path, inner.state.read());
        check_under(path, inner.state.write());
        check_under(path, inner.base_probes.lock());
        check_under(path, inner.tracking_bases.lock());
        check_under(path, inner.packed_refs.lock());
        check_under(path, inner.repo_watchers.lock().await);

        assert!(ResolvedPath::resolve_async(path).await.dir_id().is_some());
        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn reference_checkout_enforces_full_depth_and_rejects_indeterminate() {
        let tmp = tempfile::tempdir().unwrap();
        let kernel = open_test_kernel(tmp.path()).await;
        let service = &kernel.worktrees;
        service.inner.ready().await.unwrap();

        let owner_a = ProjectId::new();
        let row_a = test_row(
            owner_a,
            "deep-wt",
            PathBuf::from(r"C:\wt\alpha\deep-wt"),
            WorktreeOrigin::Owned,
        );
        let row_other = WorktreeId::new();
        service.inner.state.write().insert_resolved(
            row_a.clone(),
            live_probe(&row_a.path, 700),
            None,
        );

        // Path nested 70 directory levels below the worktree root.
        let mut deep = row_a.path.clone();
        for level in 0..70 {
            deep.push(format!("d{level}"));
        }
        deep.push("secret.txt");
        let deep_probe = |p: &Path| {
            if p == row_a.path {
                live_probe(p, 700)
            } else if p == deep {
                ResolvedPath::from_probe(
                    p,
                    DirProbe::Indeterminate(std::io::ErrorKind::NotADirectory),
                )
            } else {
                live_probe(p, 701)
            }
        };
        assert_eq!(
            service
                .reference_checkout_with(&deep, Some(row_other), &row_a.path, deep_probe)
                .unwrap_err()
                .code,
            ErrorCode::InvalidRequest
        );
        assert_eq!(
            service
                .reference_checkout_with(&deep, Some(row_a.id), &row_a.path, deep_probe)
                .unwrap(),
            Some(row_a.path.clone())
        );

        // An indeterminate intermediate directory probe refuses admission
        // with Unavailable instead of returning Ok(None).
        let unverified = Path::new(r"C:\wt\alpha\blocked\sub\file.txt");
        let blocked_probe = |p: &Path| match p.to_str() {
            Some(r"C:\wt\alpha\blocked\sub\file.txt") => ResolvedPath::from_probe(
                p,
                DirProbe::Indeterminate(std::io::ErrorKind::NotADirectory),
            ),
            Some(r"C:\wt\alpha\blocked") => ind_probe(p),
            _ => live_probe(p, 702),
        };
        assert_eq!(
            service
                .reference_checkout_with(
                    unverified,
                    Some(row_other),
                    Path::new(r"C:\cwd"),
                    blocked_probe
                )
                .unwrap_err()
                .code,
            ErrorCode::Unavailable
        );
        kernel.shutdown().await;
    }
}
