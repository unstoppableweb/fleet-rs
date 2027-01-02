//! Project service: registering repositories and their bare mirrors.
//!
//! * **add** validates the source, clones the mirror (a detached task, so a
//!   dropped request cannot strand a half-registered project), persists the
//!   row only after the clone succeeded, and honours the idempotency key via
//!   the operations ledger. A failed clone leaves neither a row nor a
//!   directory.
//! * **add in the background** (`background: true`, what the GUI sends)
//!   registers the row first, in state `Preparing`, answers at once and
//!   creates the mirror afterwards on a task of its own: `Preparing{Queued}`
//!   while it waits for one of [`PREPARE_CONCURRENCY`] slots, `Preparing
//!   {Cloning}` while git works, then `Ready`, or `Failed{reason}` (partial
//!   mirror removed) for `retry_project` or removal. Every transition is
//!   persisted and announced with `ProjectUpserted`. A `Preparing` row found
//!   at start-up (the daemon died mid-clone) is prepared again. A project that
//!   is not `Ready` takes no worktrees and is not fetched; removing one
//!   cancels its clone. Two adds of the same repository cannot be in flight at
//!   once: the second is refused until the first has settled.
//! * **seeded add** (`seed_from`, a `Remote` source only): the mirror is built
//!   from a local clone of the repository with no network
//!   (`fleet_git::seed`), the clone becomes the project's `local_repo`, and a
//!   first fetch from the URL is scheduled soon (the seed is as stale as it
//!   is). A seed that cannot be used is not an error: the mirror is cloned
//!   from the URL and the `Preparing` state carries a `note` saying why. The
//!   seed is only ever read, and never lives inside fleet's own directories.
//!   Imports from another tool use [`ProjectService::add_imported`] instead:
//!   the seed (that tool's private clone) builds the mirror and is then
//!   forgotten, never becoming the project's `local_repo`.
//! * **fetch loop**: one task wakes when the earliest project is due, runs at
//!   most [`FETCH_CONCURRENCY`] background fetches at once, jitters every
//!   deadline (so hundreds of projects do not fetch in lockstep) and backs
//!   off exponentially per project on failure.
//! * **fetch freshness** (time of the last successful fetch) is persisted in
//!   the `kv` table, so a restart neither re-fetches every project at once nor
//!   postpones a fetch that was already due.
//! * **remove** refuses while worktrees exist, deletes the row (and the
//!   project's `kv` rows), then moves the mirror into the trash for the
//!   shared reaper.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use compact_str::CompactString;
use fleet_core::address::{check_full, check_no_key, check_stored_no_key};
use fleet_core::model::{
    LocalWork, LocalWorkKind, PrepareStep, Project, ProjectSource, ProjectState, WorktreeReuse,
    WorktreeState,
};
use fleet_core::{Change, OperationId, ProjectId, Slug, Timestamp};
use fleet_git::mirror::CloneOutcome;
use fleet_git::seed::SeedError;
use fleet_git::{GitError, GitRunner, Priority, Reaper, mirror};
use fleet_protocol::error::ErrorCode;
use fleet_protocol::event::EventBody;
use fleet_protocol::page::{Page as WirePage, PageRequest};
use fleet_store::{
    Cursor, MAX_PAGE_LIMIT, OperationState, Page, StoreError, WriteCmd, projects, worktrees,
};
use parking_lot::Mutex;
use rand::RngExt as _;
use tokio::sync::{Notify, Semaphore};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::ctx::{Caller, RequestCtx};
use crate::error::{ServiceError, ServiceResult};
use crate::kernel::Deps;
use crate::worktrees::WorktreeService;
use crate::worktrees::ledger::{self, KeyedLocks};

mod order;

/// Ledger kind of `add_project`.
const KIND_ADD: &str = "project.add";
/// Serializes project order changes with whole-row project writes.
pub(super) const PROJECT_ORDER_LOCK: &str = "project.order";
/// Concurrent background fetches.
const FETCH_CONCURRENCY: usize = 2;
/// Mirrors created at once in the background; further projects wait in
/// `Preparing{Queued}`. A clone can hold a git slot for minutes, and the
/// runner's slots are shared with every interactive git call.
const PREPARE_CONCURRENCY: usize = 3;
/// How long a removal waits for a fetch or a source change of its project.
const REMOVE_WAIT: Duration = Duration::from_secs(10);
/// Window over which overdue first fetches are spread after a restart.
const OVERDUE_SPREAD: Duration = Duration::from_secs(60);
/// Slug retries when a concurrent add took the same one.
const MAX_SLUG_ATTEMPTS: usize = 8;
/// Longest wait between fetches of a failing project (never below the
/// configured interval).
const MAX_BACKOFF: Duration = Duration::from_hours(1);
/// Failures after which the backoff stops doubling.
const MAX_BACKOFF_DOUBLINGS: u32 = 8;

/// `kv` key holding a project's fetch freshness.
fn fetch_key(id: ProjectId) -> String {
    format!("project.fetch.v1.{id}")
}

/// The persisted freshness record.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct FetchRecord {
    /// When the mirror last fetched (or was cloned) successfully.
    last_ok: Timestamp,
}

fn fetch_record_cmd(id: ProjectId, last_ok: Timestamp) -> Option<WriteCmd> {
    let value = serde_json::to_vec(&FetchRecord { last_ok }).ok()?;
    Some(WriteCmd::PutKv {
        key: fetch_key(id),
        value,
    })
}

/// When the first fetch after a restart is due, relative to now.
///
/// * fetched within the last `interval`: when the interval since that fetch
///   elapses (jittered);
/// * overdue: soon, spread over [`OVERDUE_SPREAD`] so many overdue projects do
///   not stampede (the fetch concurrency limit bounds the rest);
/// * never recorded (projects from before freshness was persisted): spread
///   over one whole interval.
fn first_fetch_in(last_ok: Option<Timestamp>, now: Timestamp, interval: Duration) -> Duration {
    let unit: f64 = rand::rng().random_range(0.0..1.0);
    match last_ok.and_then(|t| interval.checked_sub(now.since(t))) {
        Some(remaining) if !remaining.is_zero() => jitter(remaining),
        _ if last_ok.is_some() => OVERDUE_SPREAD.min(interval).mul_f64(unit),
        _ => interval.mul_f64(unit),
    }
}

#[derive(Debug)]
struct FetchSlot {
    due: Instant,
    failures: u32,
    running: bool,
}

/// Per-project fetch deadlines.
#[derive(Debug, Default)]
struct Fetches {
    slots: Mutex<HashMap<ProjectId, FetchSlot>>,
    wake: Notify,
}

impl Fetches {
    fn schedule(&self, id: ProjectId, due: Instant) {
        self.slots.lock().entry(id).or_insert(FetchSlot {
            due,
            failures: 0,
            running: false,
        });
        self.wake.notify_one();
    }

    fn forget(&self, id: ProjectId) {
        self.slots.lock().remove(&id);
    }

    /// Marks every due project as running and returns them, earliest first,
    /// plus the next deadline among the rest.
    fn take_due(&self, now: Instant) -> (Vec<ProjectId>, Option<Instant>) {
        let mut slots = self.slots.lock();
        let mut due: Vec<(Instant, ProjectId)> = Vec::new();
        let mut next: Option<Instant> = None;
        for (id, slot) in slots.iter_mut().filter(|(_, s)| !s.running) {
            if slot.due <= now {
                slot.running = true;
                due.push((slot.due, *id));
            } else {
                next = Some(next.map_or(slot.due, |n| n.min(slot.due)));
            }
        }
        due.sort_unstable();
        (due.into_iter().map(|(_, id)| id).collect(), next)
    }

    /// Records the outcome and schedules the next attempt.
    fn finish(&self, id: ProjectId, ok: bool, interval: Duration) -> u32 {
        let mut slots = self.slots.lock();
        let Some(slot) = slots.get_mut(&id) else {
            return 0;
        };
        slot.running = false;
        slot.failures = if ok {
            0
        } else {
            slot.failures.saturating_add(1)
        };
        slot.due = Instant::now() + jitter(backoff(interval, slot.failures));
        let failures = slot.failures;
        drop(slots);
        self.wake.notify_one();
        failures
    }
}

/// `interval * 2^failures`, capped.
fn backoff(interval: Duration, failures: u32) -> Duration {
    if failures == 0 {
        return interval;
    }
    let cap = interval.max(MAX_BACKOFF);
    interval
        .saturating_mul(1 << failures.min(MAX_BACKOFF_DOUBLINGS))
        .min(cap)
}

/// +-10 % so fetches of many projects drift apart.
fn jitter(d: Duration) -> Duration {
    d.mul_f64(rand::rng().random_range(0.9..1.1))
}

#[derive(Debug)]
struct Inner {
    deps: Deps,
    worktrees: Arc<WorktreeService>,
    locks: KeyedLocks,
    reaper: Reaper,
    fetches: Fetches,
    /// Projects whose mirror is being created in the background, so removing
    /// one can cancel its clone.
    preparing: Mutex<HashMap<ProjectId, PrepareRun>>,
    /// Numbers [`PrepareRun`]s.
    next_run: AtomicU64,
    /// Repositories being added right now (see [`Inner::claim`]).
    claims: Mutex<HashSet<ClaimKey>>,
    /// Bounds mirror creations running at once.
    prepare_slots: Arc<Semaphore>,
}

/// One background preparation of a project's mirror.
#[derive(Debug)]
struct PrepareRun {
    /// Tells a run from the one that replaced it (a retry can start while the
    /// failed run is still winding down).
    run: u64,
    cancel: CancellationToken,
}

/// The lock that orders a background preparation's last step (ready or
/// failed) against a removal or retry of the same project.
fn prepare_lock_key(id: ProjectId) -> String {
    format!("project.prepare.{id}")
}

/// Held by a fetch, an update or a removal; taken after [`prepare_lock_key`].
fn update_lock_key(id: ProjectId) -> String {
    format!("project.update.{id}")
}

/// Registers projects and owns their mirrors.
#[derive(Debug)]
pub struct ProjectService {
    inner: Arc<Inner>,
}

impl ProjectService {
    /// Creates the service.
    #[must_use]
    pub(crate) fn new(deps: Deps, worktrees: Arc<WorktreeService>, reaper: Reaper) -> Self {
        Self {
            inner: Arc::new(Inner {
                deps,
                worktrees,
                locks: KeyedLocks::default(),
                reaper,
                fetches: Fetches::default(),
                preparing: Mutex::new(HashMap::new()),
                next_run: AtomicU64::new(0),
                claims: Mutex::new(HashSet::new()),
                prepare_slots: Arc::new(Semaphore::new(PREPARE_CONCURRENCY)),
            }),
        }
    }

    /// Starts background work (periodic fetches, and finishing mirrors a
    /// previous run left half made). Called once after open.
    pub fn start(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::error!("ProjectService::start called outside a tokio runtime");
            return;
        };
        handle.spawn(fetch_loop(Arc::clone(&self.inner)));
        handle.spawn(backfill_local_repo(Arc::clone(&self.inner)));
        handle.spawn(resume_preparing(Arc::clone(&self.inner)));
    }

    /// Lists projects.
    pub async fn list(&self, page: PageRequest) -> ServiceResult<WirePage<Project>> {
        let store_page = Page {
            after: page.after.as_deref().map(Cursor::from_token),
            limit: page.effective_limit(),
        };
        let paged = self
            .inner
            .deps
            .store
            .read(move |conn| projects::list(conn, &store_page))
            .await
            .map_err(crate::worktrees::map_store_page)?;
        Ok(crate::paging::to_wire(paged, |p| p))
    }

    /// Fetches one project.
    pub async fn get(&self, id: ProjectId) -> ServiceResult<Project> {
        self.inner
            .find(id)
            .await?
            .ok_or_else(|| ServiceError::not_found(id))
    }

    /// Adds a project: clones its mirror, detects the default branch,
    /// persists and publishes it, and returns it ready.
    pub async fn add(
        &self,
        ctx: &RequestCtx,
        name: Option<CompactString>,
        source: ProjectSource,
        default_branch: Option<CompactString>,
    ) -> ServiceResult<Project> {
        self.add_with(ctx, name, source, default_branch, false, None)
            .await
    }

    /// [`ProjectService::add`], or with `background` the project is
    /// registered (state `Preparing`) and returned at once and its mirror is
    /// created afterwards. With `seed_from` (a `Remote` source) the mirror is
    /// built from that local clone instead of downloaded, and the clone
    /// becomes the project's `local_repo`; see the module docs.
    pub async fn add_with(
        &self,
        ctx: &RequestCtx,
        name: Option<CompactString>,
        source: ProjectSource,
        default_branch: Option<CompactString>,
        background: bool,
        seed_from: Option<PathBuf>,
    ) -> ServiceResult<Project> {
        let request = AddRequest {
            name,
            source,
            default_branch,
            background,
            seed_from,
            adopt_seed: true,
        };
        self.add_request(ctx, request)
            .await
            .map(|added| added.project)
    }

    /// Adds a project on behalf of an import from another tool, and returns
    /// once its mirror exists. `seed_from` (a `Remote` source) is the other
    /// tool's own clone: it builds the mirror (nothing is downloaded) and is
    /// then forgotten. Unlike [`ProjectService::add_with`] it does **not**
    /// become the project's `local_repo`, so nothing in fleet ever lists,
    /// attaches or runs git in a clone that belongs to another tool.
    pub async fn add_imported(
        &self,
        ctx: &RequestCtx,
        name: Option<CompactString>,
        source: ProjectSource,
        seed_from: Option<PathBuf>,
    ) -> ServiceResult<Added> {
        let request = AddRequest {
            name,
            source,
            default_branch: None,
            background: false,
            seed_from,
            adopt_seed: false,
        };
        self.add_request(ctx, request).await
    }

    async fn add_request(&self, ctx: &RequestCtx, request: AddRequest) -> ServiceResult<Added> {
        let inner = Arc::clone(&self.inner);
        let key = ledger::ledger_key(KIND_ADD, ctx);
        ledger::detached(async move { inner.add(key, request).await }).await
    }

    /// Tries again to create the mirror of a project whose preparation
    /// failed.
    pub async fn retry(&self, id: ProjectId) -> ServiceResult<Project> {
        self.retry_with(id, None).await
    }

    /// [`ProjectService::retry`], first replacing the project's default
    /// branch (an empty name = detect it). A project added in the background
    /// with a branch that does not exist fails on it every time; this is the
    /// way to correct it without removing and adding the project again.
    pub async fn retry_with(
        &self,
        id: ProjectId,
        default_branch: Option<CompactString>,
    ) -> ServiceResult<Project> {
        let inner = Arc::clone(&self.inner);
        ledger::detached(async move { inner.retry(id, default_branch).await }).await
    }

    /// Sets or clears the project's local repository (the checkout whose
    /// worktrees can be attached). The path is canonicalised and must belong
    /// to the same repository as the project's source.
    pub async fn update(
        &self,
        id: ProjectId,
        local_repo: Option<PathBuf>,
    ) -> ServiceResult<Project> {
        self.update_with_source(id, local_repo, None).await
    }

    /// Updates a checkout or switches the source to a related git URL. With
    /// a source, an omitted checkout is preserved (legacy calls may clear it).
    pub async fn update_with_source(
        &self,
        id: ProjectId,
        local_repo: Option<PathBuf>,
        source: Option<String>,
    ) -> ServiceResult<Project> {
        self.update_with_reuse(id, local_repo, source, None).await
    }

    /// Updates a project without allowing an unrelated source. `reuse`
    /// replaces the worktree-reuse policy when present.
    pub async fn update_with_reuse(
        &self,
        id: ProjectId,
        local_repo: Option<PathBuf>,
        source: Option<String>,
        reuse: Option<WorktreeReuse>,
    ) -> ServiceResult<Project> {
        self.update_with_options(id, local_repo, source, reuse, false, &Caller::Internal)
            .await
    }

    /// Updates a project. Only the person can explicitly accept a source with
    /// unrelated history. `reuse` replaces the policy when present. A
    /// policy-only update preserves the project's local repository.
    pub async fn update_with_options(
        &self,
        id: ProjectId,
        local_repo: Option<PathBuf>,
        source: Option<String>,
        reuse: Option<WorktreeReuse>,
        allow_unrelated_history: bool,
        caller: &Caller,
    ) -> ServiceResult<Project> {
        if allow_unrelated_history {
            if !matches!(caller, Caller::Person) {
                return Err(ServiceError::new(
                    ErrorCode::Unauthorized,
                    "Only the person can allow unrelated source history.",
                ));
            }
            if source.is_none() {
                return Err(ServiceError::invalid(
                    "allow_unrelated_history requires a source URL",
                ));
            }
        }
        if let Some(reuse) = &reuse {
            validate_reuse(reuse)?;
        }
        let inner = Arc::clone(&self.inner);
        let caller = caller.clone();
        ledger::detached(async move {
            inner
                .update(
                    id,
                    local_repo,
                    source,
                    reuse,
                    allow_unrelated_history,
                    &caller,
                )
                .await
        })
        .await
    }

    /// Removes a project. Refused while it has worktrees, or work that no
    /// known remote branch has. Sessions are not
    /// consulted here: whether live sessions block a project removal is the
    /// kernel's call (Gate 2a #17 tracks a `live_in_project` check there).
    pub async fn remove(&self, id: ProjectId) -> ServiceResult<()> {
        self.remove_as(id, false, &Caller::Internal).await
    }

    /// Only the person's `force` counts: an agent gets the refusal.
    pub(crate) async fn remove_as(
        &self,
        id: ProjectId,
        force: bool,
        caller: &Caller,
    ) -> ServiceResult<()> {
        let inner = Arc::clone(&self.inner);
        let person = matches!(caller, Caller::Person);
        ledger::detached(async move { inner.remove(id, person, force && person).await }).await
    }

    /// Stops a removal between its check and the move. Also returns whether one waits there.
    #[cfg(feature = "test-support")]
    pub async fn hold_order(&self) -> (impl Send + use<>, impl Fn() -> bool + use<>) {
        let guard = self.inner.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
        let waits = guard.contended();
        (guard, waits)
    }

    /// Whether a fetch of the project could start now.
    #[cfg(feature = "test-support")]
    pub fn fetch_can_start(&self, id: ProjectId) -> bool {
        self.inner.locks.try_lock(update_lock_key(id)).is_some()
    }
}

impl Inner {
    async fn find(&self, id: ProjectId) -> ServiceResult<Option<Project>> {
        Ok(self
            .deps
            .store
            .read(move |conn| projects::get(conn, id))
            .await?)
    }

    // ---- add ------------------------------------------------------------

    async fn add(
        self: &Arc<Self>,
        key: Option<String>,
        request: AddRequest,
    ) -> ServiceResult<Added> {
        let AddRequest {
            name,
            source,
            default_branch,
            background,
            seed_from,
            adopt_seed,
        } = request;
        // Only here: a retry and a restart prepare a stored address again. Before
        // the replay below: a repeated request brings in no hidden address, too.
        if let ProjectSource::Remote { url } = &source {
            check_no_key(url).map_err(ServiceError::invalid)?;
        }
        let _key_guard = match &key {
            Some(k) => Some(self.locks.lock(k.clone()).await),
            None => None,
        };
        let mut id = ProjectId::new();
        let mut op = OperationId::new();
        let mut op_created = Timestamp::now();
        if let Some(k) = &key
            && let Some(prior) = ledger::lookup(&self.deps.store, k).await?
        {
            op = prior.id;
            op_created = prior.created_at;
            if let Some(recorded) = ledger::recorded_id::<ProjectId>(&prior, "project") {
                if let Some(project) = self.find(recorded).await? {
                    return Ok(Added {
                        project,
                        seed_used: None,
                    });
                }
                // An earlier attempt died before persisting: reuse its id so
                // its (unowned) mirror directory can be recognised and reset.
                id = recorded;
            }
        }
        let ledger_op = |state, data| {
            key.as_deref().map(|k| {
                WriteCmd::UpsertOperation(ledger::operation(
                    op,
                    KIND_ADD,
                    Some(k),
                    state,
                    data,
                    op_created,
                ))
            })
        };
        let mut prepared = prepare_on(&self.deps.git, source, self.fleet_dirs()).await?;
        // After the idempotency replay above, which must still answer.
        #[cfg(windows)]
        let claim_key = match &prepared.source {
            ProjectSource::Local { path } => {
                let owned = path.clone();
                let key = tokio::task::spawn_blocking(move || checkout_key(&owned))
                    .await
                    .unwrap_or_else(|_| checkout_key_spelling(path));
                ClaimKey::Path(key)
            }
            ProjectSource::Remote { url } => ClaimKey::Url(fleet_git::attach::normalize_url(url)),
        };
        #[cfg(not(windows))]
        let claim_key = match &prepared.source {
            ProjectSource::Local { path } => ClaimKey::Path(checkout_key(path)),
            ProjectSource::Remote { url } => ClaimKey::Url(fleet_git::attach::normalize_url(url)),
        };
        let claim = self.claim(&prepared.source, claim_key)?;
        prepared.seeding = self
            .resolve_seed(&prepared.source, seed_from.as_deref())
            .await?;
        prepared.adopt_seed = adopt_seed;
        let seed_offered = !matches!(prepared.seeding, Seeding::Off);
        let mirror_path = self.deps.paths.mirror(id);
        remove_dir_blocking(&mirror_path).await;
        if background {
            // The request is done once the project is registered; the ledger
            // says so now, and the project's own state carries the rest.
            let recorded = ledger_op(
                OperationState::Succeeded,
                serde_json::json!({ "project": id }),
            );
            let _serial = self.locks.lock(prepare_lock_key(id)).await;
            let project = self
                .register_preparing(id, &prepared, name, default_branch, &mirror_path, recorded)
                .await?;
            self.spawn_prepare(id, Some(claim));
            return Ok(Added {
                project,
                seed_used: None,
            });
        }
        if let Some(cmd) = ledger_op(
            OperationState::Running,
            serde_json::json!({ "project": id }),
        ) && let Err(e) = self.deps.store.write(cmd).await
        {
            return Err(e.into());
        }

        let result = self
            .clone_and_register(
                id,
                prepared,
                name,
                default_branch,
                &mirror_path,
                |project, seeded| {
                    let mut cmds: Vec<WriteCmd> = ledger_op(
                        OperationState::Succeeded,
                        serde_json::json!({ "project": id }),
                    )
                    .into_iter()
                    .collect();
                    cmds.push(WriteCmd::UpsertProject(project.clone()));
                    // The clone just fetched: that is the first freshness
                    // (a seed is only as fresh as it was: nothing recorded).
                    if !seeded {
                        cmds.extend(fetch_record_cmd(id, project.created_at));
                    }
                    WriteCmd::Batch(cmds)
                },
            )
            .await;
        match result {
            Ok((project, seeded)) => {
                self.fetches
                    .schedule(project.id, Instant::now() + self.first_fetch_in(seeded));
                Ok(Added {
                    project,
                    seed_used: seed_offered.then_some(seeded),
                })
            }
            Err(e) => {
                remove_dir_blocking(&mirror_path).await;
                if let Some(cmd) = ledger_op(
                    OperationState::Failed,
                    serde_json::json!({ "project": id, "error": e.message }),
                ) && let Err(werr) = self.deps.store.write(cmd).await
                {
                    tracing::warn!(error = %werr, "could not record failed add_project");
                }
                Err(e)
            }
        }
    }

    /// Clone, pick the default branch, persist (retrying the slug on a
    /// collision). The caller removes the mirror on any error.
    async fn clone_and_register(
        &self,
        id: ProjectId,
        prepared: Prepared,
        name: Option<CompactString>,
        default_branch: Option<CompactString>,
        mirror_path: &Path,
        persist: impl Fn(&Project, bool) -> WriteCmd,
    ) -> ServiceResult<(Project, bool)> {
        let Prepared {
            clone_source,
            source,
            default_name,
            seeding,
            adopt_seed,
        } = prepared;
        let name = name
            .map(|n| CompactString::from(n.trim()))
            .filter(|n| !n.is_empty())
            .unwrap_or(default_name);

        let (cloned, seed) = match &seeding {
            Seeding::Use(seed) => match self.try_seed(&clone_source, seed, mirror_path).await {
                SeedTry::Seeded(cloned) => (cloned, Some(seed.clone())),
                SeedTry::Refused(err) => return Err(*err),
                SeedTry::Fallback(note) => {
                    tracing::warn!(project = %id, "{note}");
                    let cloned = self.clone_from_url(&clone_source, mirror_path).await;
                    (cloned.map_err(|error| after_seed(&note, error))?, None)
                }
            },
            Seeding::Missing(note) => {
                tracing::warn!(project = %id, "{note}");
                let cloned = self.clone_from_url(&clone_source, mirror_path).await;
                (cloned.map_err(|error| after_seed(note, error))?, None)
            }
            Seeding::Off => (self.clone_from_url(&clone_source, mirror_path).await?, None),
        };
        let default_branch = self
            .settle_default_branch(mirror_path, default_branch, cloned.default_branch)
            .await?;

        let preferred = slug_from_name(&name);
        for attempt in 0..MAX_SLUG_ATTEMPTS {
            let mut project = project_row(
                id,
                attempt_slug(preferred.as_ref(), attempt),
                &name,
                &source,
                mirror_path,
                default_branch.clone(),
                ProjectState::Ready,
            );
            // An import's seed belongs to another tool: it built the mirror
            // and is not kept (nothing in fleet may use it afterwards).
            if adopt_seed && seed.is_some() {
                project.local_repo.clone_from(&seed);
            }
            let _order = self.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
            if let Some(current) = self.find(id).await? {
                project.rank = current.rank;
            }
            match self
                .deps
                .store
                .write(persist(&project, seed.is_some()))
                .await
            {
                Ok(_) => {
                    self.deps
                        .bus
                        .publish(EventBody::ProjectUpserted(project.clone()));
                    return Ok((project, seed.is_some()));
                }
                Err(StoreError::Constraint(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Err(slug_exhausted())
    }

    /// Marks the repository as being added, or refuses when another add of
    /// the same one (same normalised URL, same path) has not settled yet: a
    /// double submit (the GUI's, a script's) would otherwise make two
    /// projects of one repository. The claim ends when the returned guard is
    /// dropped: with the request, or, for a background add, with the task
    /// that makes the mirror.
    fn claim(self: &Arc<Self>, source: &ProjectSource, key: ClaimKey) -> ServiceResult<Claim> {
        if !self.claims.lock().insert(key.clone()) {
            return Err(ServiceError::conflict(match source {
                ProjectSource::Local { path } => {
                    format!(
                        "{} is already being added; wait for that to finish",
                        path.display()
                    )
                }
                ProjectSource::Remote { .. } => {
                    "this repository is already being added; wait for that to finish".to_owned()
                }
            }));
        }
        Ok(Claim {
            inner: Arc::clone(self),
            key,
        })
    }

    fn fleet_dirs(&self) -> [&Path; 2] {
        [&self.deps.paths.home, &self.deps.paths.run_dir]
    }

    /// Reads `seed_from` as far as is cheap, before anything is registered.
    ///
    /// What is refused outright: a seed for a local source, a relative path,
    /// anything inside fleet's own directories. A seed that does not exist is
    /// not refused; the mirror is cloned from the URL and the project says so.
    /// Whether a seed that exists is the right repository is judged when the
    /// mirror is made (`fleet_git::seed`).
    async fn resolve_seed(
        &self,
        source: &ProjectSource,
        seed_from: Option<&Path>,
    ) -> ServiceResult<Seeding> {
        let g = &self.deps.git;
        Self::resolve_seed_checked(g, source, seed_from, self.fleet_dirs(), |p| async move {
            canonicalize_path(&p).await
        })
        .await
    }

    #[cfg(all(windows, test))]
    async fn resolve_seed_against(
        source: &ProjectSource,
        seed_from: Option<&Path>,
        dirs: [&Path; 2],
    ) -> ServiceResult<Seeding> {
        Self::resolve_seed_checked(
            &tests::test_git(),
            source,
            seed_from,
            dirs,
            |p| async move { canonicalize_path(&p).await },
        )
        .await
    }

    #[cfg(all(windows, test))]
    async fn resolve_seed_against_with<Fut>(
        source: &ProjectSource,
        seed_from: Option<&Path>,
        dirs: [&Path; 2],
        canon_fn: impl FnOnce(PathBuf) -> Fut,
        is_local_drive: impl Fn(u8) -> bool,
    ) -> ServiceResult<Seeding>
    where
        Fut: std::future::Future<Output = std::io::Result<PathBuf>>,
    {
        let (is_local, g) = (&is_local_drive, tests::test_git());
        Self::resolve_seed_checked(&g, source, seed_from, dirs, move |p| async move {
            canonicalize_path_with(&p, canon_fn, is_local).await
        })
        .await
    }

    async fn resolve_seed_checked<Fut>(
        git: &fleet_git::GitRunner,
        source: &ProjectSource,
        seed_from: Option<&Path>,
        dirs: [&Path; 2],
        canon_fn: impl FnOnce(PathBuf) -> Fut,
    ) -> ServiceResult<Seeding>
    where
        Fut: std::future::Future<Output = std::io::Result<PathBuf>>,
    {
        use std::io::ErrorKind::{NotADirectory, NotFound};
        let Some(path) = seed_from else {
            return Ok(Seeding::Off);
        };
        if !matches!(source, ProjectSource::Remote { .. }) {
            return Err(ServiceError::invalid(
                "seed_from only applies to a project from a URL; a local repository is mirrored directly",
            ));
        }
        require_local_path_syntax(path, "seed path")?;
        #[cfg(windows)]
        fleet_git::check_win_path_components(path)
            .map_err(|e| ServiceError::invalid(e.to_string()))?;
        let canon = match canon_fn(path.to_path_buf()).await {
            Ok(canon) => canon,
            Err(e) if e.kind() == NotFound => {
                // Logged and stored, and what was typed can be an address: no path here.
                return Ok(Seeding::Missing(
                    "The local clone does not exist; cloning from the network instead.".into(),
                ));
            }
            Err(e) => return Err(ServiceError::invalid(format!("seed path: {e}"))),
        };
        Self::refuse_fleet_dirs(&canon, dirs).await?;
        fleet_git::git_path_arg(&canon).map_err(|e| ServiceError::invalid(e.to_string()))?;
        match git_path_for_on(git, &canon).await {
            Ok(git_path) => {
                Self::check_candidates(git, &git_path, true, dirs, canonicalize_candidate).await?;
                Ok(Seeding::Use(canon))
            }
            Err(e) if e.kind() != NotFound && (REFUSAL_IS_FINAL || e.kind() != NotADirectory) => {
                Err(seed_refusal_err(path, &e))
            }
            Err(e) => Ok(Seeding::Missing(format!(
                "The local clone at {} cannot be used as a git seed ({e}); cloning from the network instead.",
                path.display()
            ))),
        }
    }

    /// Fleet's own data is never "the user's checkout" (the same rule as
    /// `AttachWorktree`): its mirrors and trash would be offered for
    /// attaching and `git worktree list` run inside them.
    async fn refuse_fleet_dirs(canon: &Path, dirs: [&Path; 2]) -> ServiceResult<()> {
        for dir in dirs {
            #[cfg(windows)]
            let inside = {
                let canon = canon.to_path_buf();
                let dir = dir.to_path_buf();
                tokio::task::spawn_blocking(move || windows_path_within_dir_deny(&canon, &dir))
                    .await
                    .unwrap_or(true)
            };
            #[cfg(not(windows))]
            let inside = {
                let dir = canonicalize_path(dir)
                    .await
                    .unwrap_or_else(|_| dir.to_path_buf());
                canon.starts_with(&dir)
            };
            if inside {
                return Err(ServiceError::invalid(format!(
                    "{} is inside fleet's own data directory; only your own repository can be used",
                    canon.display()
                )));
            }
        }
        Ok(())
    }

    /// Builds the mirror from `seed`, or says why not (the caller clones from
    /// the URL).
    async fn try_seed(&self, url: &str, seed: &Path, mirror_path: &Path) -> SeedTry {
        let git = &self.deps.git;
        Self::try_seed_with(
            seed,
            |p| async move { stored_git_path_on(git, &p).await },
            |s| async move {
                fleet_git::seed::seed_mirror(&self.deps.git, url, &s, mirror_path).await
            },
            || remove_dir_blocking(mirror_path),
        )
        .await
    }

    async fn try_seed_with<PFut, SFut, RFut>(
        seed: &Path,
        resolve_path: impl FnOnce(PathBuf) -> PFut,
        seed_fn: impl FnOnce(PathBuf) -> SFut,
        cleanup: impl FnOnce() -> RFut,
    ) -> SeedTry
    where
        PFut: std::future::Future<Output = std::io::Result<PathBuf>>,
        SFut: std::future::Future<Output = Result<CloneOutcome, SeedError>>,
        RFut: std::future::Future<Output = ()>,
    {
        let res = match resolve_path(seed.to_path_buf()).await {
            Ok(s) => seed_fn(s).await,
            Err(e) if !REFUSAL_IS_FINAL || e.kind() == std::io::ErrorKind::NotFound => {
                Err(SeedError::Unusable(e.to_string()))
            }
            Err(e) => {
                cleanup().await;
                return SeedTry::Refused(Box::new(seed_refusal_err(seed, &e)));
            }
        };
        let error = match res {
            Ok(cloned) => return SeedTry::Seeded(cloned),
            Err(SeedError::Git(err))
                if REFUSAL_IS_FINAL
                    && !matches!(&err, GitError::Io { source, .. } if source.kind() == std::io::ErrorKind::NotFound) =>
            {
                cleanup().await;
                let mut e = clone_error(&err);
                let shown = seed.display().to_string();
                if !e.message.contains(&shown) {
                    e.message = format!("{shown}: {}", e.message);
                }
                return SeedTry::Refused(Box::new(e));
            }
            Err(e) => e,
        };
        let why = match &error {
            SeedError::Unusable(why) => why.clone(),
            SeedError::Git(GitError::Failed { stderr, .. }) => stderr
                .lines()
                .find(|l| !l.trim().is_empty())
                .map_or_else(|| "git failed".to_owned(), |l| l.trim().to_owned()),
            SeedError::Git(other) => other.to_string(),
        };
        // A partly made mirror must not be in the way of the clone.
        cleanup().await;
        SeedTry::Fallback(format!(
            "The local clone at {} could not be used ({why}); cloning from the network instead.",
            seed.display()
        ))
    }

    async fn clone_from_url(&self, url: &str, mirror_path: &Path) -> ServiceResult<CloneOutcome> {
        mirror::clone_mirror(&self.deps.git, url, mirror_path)
            .await
            .map_err(|e| clone_error(&e))
    }

    /// When the first fetch of a new mirror is due: a cloned one is fresh and
    /// waits out the interval; a seeded one is as old as its seed and is
    /// brought up to date soon (spread, so a batch of imports does not fetch
    /// in lockstep).
    fn first_fetch_in(&self, seeded: bool) -> Duration {
        let interval = self.deps.config.fetch_interval;
        if seeded {
            let unit: f64 = rand::rng().random_range(0.0..1.0);
            OVERDUE_SPREAD.min(interval).mul_f64(unit)
        } else {
            jitter(interval)
        }
    }

    /// The default branch for a freshly cloned mirror: the one asked for (it
    /// must exist in the clone), else the one the clone's `HEAD` named.
    async fn settle_default_branch(
        &self,
        mirror_path: &Path,
        requested: Option<CompactString>,
        detected: CompactString,
    ) -> ServiceResult<CompactString> {
        let Some(branch) = requested.filter(|b| !b.trim().is_empty()) else {
            return Ok(detected);
        };
        mirror::default_base_ref(&self.deps.git, mirror_path, &branch, Priority::Interactive)
            .await
            .map_err(|e| match e {
                GitError::BadRef(_) => ServiceError::invalid(format!(
                    "default branch {branch:?} does not exist in the repository"
                )),
                e => crate::worktrees::map_git(e),
            })?;
        Ok(branch)
    }

    // ---- add in the background ------------------------------------------

    /// Writes the row of a project whose mirror is still to be made (and the
    /// ledger entry that goes with it, if the request has a key), retrying
    /// the slug when a concurrent add took it.
    async fn register_preparing(
        &self,
        id: ProjectId,
        prepared: &Prepared,
        name: Option<CompactString>,
        requested_branch: Option<CompactString>,
        mirror_path: &Path,
        ledger: Option<WriteCmd>,
    ) -> ServiceResult<Project> {
        let name = name
            .map(|n| CompactString::from(n.trim()))
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| prepared.default_name.clone());
        // The branch asked for rides on the row until the mirror can check
        // it; empty means "detect".
        let branch = requested_branch
            .filter(|b| !b.trim().is_empty())
            .unwrap_or_default();
        let preferred = slug_from_name(&name);
        for attempt in 0..MAX_SLUG_ATTEMPTS {
            let mut project = project_row(
                id,
                attempt_slug(preferred.as_ref(), attempt),
                &name,
                &prepared.source,
                mirror_path,
                branch.clone(),
                ProjectState::Preparing {
                    step: PrepareStep::Queued,
                    note: match &prepared.seeding {
                        Seeding::Missing(note) => Some(note.clone()),
                        _ => None,
                    },
                },
            );
            // The seed rides on the row as the project's local repository, so
            // a retry or a restart builds from it too.
            if let Seeding::Use(seed) = &prepared.seeding {
                project.local_repo = Some(seed.clone());
            }
            let _order = self.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
            if let Some(current) = self.find(id).await? {
                project.rank = current.rank;
            }
            let mut cmds: Vec<WriteCmd> = ledger.iter().cloned().collect();
            cmds.push(WriteCmd::UpsertProject(project.clone()));
            match self.deps.store.write(WriteCmd::Batch(cmds)).await {
                Ok(_) => {
                    self.deps
                        .bus
                        .publish(EventBody::ProjectUpserted(project.clone()));
                    return Ok(project);
                }
                Err(StoreError::Constraint(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Err(slug_exhausted())
    }

    /// Creates the mirror of project `id` on a task of its own. A removal
    /// cancels it through the token filed here.
    fn spawn_prepare(self: &Arc<Self>, id: ProjectId, claim: Option<Claim>) {
        let run = self.next_run.fetch_add(1, Ordering::Relaxed);
        let cancel = CancellationToken::new();
        self.preparing.lock().insert(
            id,
            PrepareRun {
                run,
                cancel: cancel.clone(),
            },
        );
        let inner = Arc::clone(self);
        tokio::spawn(async move {
            // Held until the mirror is settled, so a second add of the same
            // repository is refused meanwhile.
            let _claim = claim;
            inner.prepare_mirror(id, &cancel).await;
            let mut runs = inner.preparing.lock();
            // A retry may already have filed its own run under this id.
            if runs.get(&id).is_some_and(|r| r.run == run) {
                runs.remove(&id);
            }
        });
    }

    /// Cancels the preparation of `id`; whether one was running.
    fn cancel_prepare(&self, id: ProjectId) -> bool {
        self.preparing.lock().get(&id).is_some_and(|run| {
            run.cancel.cancel();
            true
        })
    }

    /// Records what a preparing project is doing now (and, unless told to
    /// keep it, a note for the user) and announces it. See [`Recorded`] for
    /// what the caller must do with the answer.
    async fn set_step(&self, id: ProjectId, step: PrepareStep, change: Change<String>) -> Recorded {
        let _serial = self.locks.lock(prepare_lock_key(id)).await;
        let _order = self.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
        let project = match self.find(id).await {
            Ok(Some(p)) if matches!(p.state, ProjectState::Preparing { .. }) => p,
            Ok(_) => return Recorded::Gone,
            Err(e) => {
                tracing::warn!(project = %id, error = %e.message, "could not read a preparing project");
                return Recorded::StoreFailed;
            }
        };
        let mut note = match &project.state {
            ProjectState::Preparing { note, .. } => note.clone(),
            _ => None,
        };
        change.apply_to(&mut note);
        let project = Project {
            state: ProjectState::Preparing { step, note },
            ..project
        };
        match self
            .deps
            .store
            .write(WriteCmd::UpsertProject(project.clone()))
            .await
        {
            Ok(_) => {
                self.deps.bus.publish(EventBody::ProjectUpserted(project));
                Recorded::Yes
            }
            Err(e) => {
                tracing::warn!(project = %id, error = %e, "could not record a project's state");
                Recorded::StoreFailed
            }
        }
    }

    /// Waits for a slot, clones the mirror, and settles the project as ready
    /// or failed. Never panics on a vanished project: removal is a normal
    /// way for this to end.
    async fn prepare_mirror(&self, id: ProjectId, cancel: &CancellationToken) {
        let started = std::time::Instant::now();
        let mirror_path = self.deps.paths.mirror(id);
        let permit = tokio::select! {
            () = cancel.cancelled() => return,
            () = self.deps.shutdown.cancelled() => return,
            p = Arc::clone(&self.prepare_slots).acquire_owned() => match p {
                Ok(p) => p,
                Err(_) => return,
            },
        };
        let queued = started.elapsed();
        let step = match self.find(id).await {
            Ok(Some(p)) if seed_of(&p).is_some() => PrepareStep::Seeding,
            _ => PrepareStep::Cloning,
        };
        match self.set_step(id, step, Change::Keep).await {
            Recorded::Yes => {}
            Recorded::Gone => return,
            // Nothing else will prepare it (a retry or a restart would), and
            // a project left `Preparing` with no task looks busy for good.
            Recorded::StoreFailed => {
                self.finish_failed(
                    id,
                    "the project's progress could not be saved; try again".to_owned(),
                )
                .await;
                return;
            }
        }
        let outcome = tokio::select! {
            () = cancel.cancelled() => None,
            () = self.deps.shutdown.cancelled() => None,
            r = self.clone_registered(id, &mirror_path) => Some(r),
        };
        drop(permit);
        let Some(outcome) = outcome else {
            // Removed (or the daemon is stopping, in which case the next start
            // prepares it again): the clone was dropped half way.
            remove_dir_blocking(&mirror_path).await;
            return;
        };
        let cloned_in = started.elapsed().saturating_sub(queued);
        match outcome {
            Ok(made) => {
                self.finish_ready(id, &mirror_path, made, queued, cloned_in)
                    .await;
            }
            Err(e) => {
                remove_dir_blocking(&mirror_path).await;
                tracing::info!(project = %id, error = %e.message, "project mirror failed");
                self.finish_failed(id, e.message).await;
            }
        }
    }

    /// Makes the mirror of the registered project `id` (from its seed when it
    /// has one that works, else from the URL) and settles its default branch
    /// (the one asked for when the row was made, else detected).
    async fn clone_registered(&self, id: ProjectId, mirror_path: &Path) -> ServiceResult<Made> {
        let project = self
            .find(id)
            .await?
            .ok_or_else(|| ServiceError::not_found(id))?;
        // The source is checked again: it may have moved since the row was
        // made (a retry, or a start-up that resumes a clone).
        let Prepared { clone_source, .. } =
            prepare_on(&self.deps.git, project.source.clone(), self.fleet_dirs()).await?;
        remove_dir_blocking(mirror_path).await;
        let stored = seed_of(&project);
        let seed = self.resolve_seed(&project.source, stored).await;
        let attempt = match seed {
            Ok(Seeding::Off) => None,
            Ok(Seeding::Use(path)) => Some(self.try_seed(&clone_source, &path, mirror_path).await),
            Ok(Seeding::Missing(note)) => Some(SeedTry::Fallback(note)),
            Err(err) if REFUSAL_IS_FINAL => return Err(stored_seed_refusal(stored, err)),
            Err(err) => Some(SeedTry::Fallback(format!(
                "The stored seed cannot be used ({}). Cloning from the URL instead.",
                err.message
            ))),
        };
        let (cloned, origin) = match attempt {
            Some(SeedTry::Seeded(cloned)) => (cloned, Origin::Seeded),
            Some(SeedTry::Refused(err)) => return Err(stored_seed_refusal(stored, *err)),
            Some(SeedTry::Fallback(note)) => {
                tracing::warn!(project = %id, "{note}");
                self.set_step(id, PrepareStep::Cloning, Change::Set(note.clone()))
                    .await;
                let cloned = self.clone_from_url(&clone_source, mirror_path).await;
                (
                    cloned.map_err(|error| after_seed(&note, error))?,
                    Origin::FellBack,
                )
            }
            None => (
                self.clone_from_url(&clone_source, mirror_path).await?,
                Origin::Cloned,
            ),
        };
        let requested = Some(project.default_branch).filter(|b| !b.is_empty());
        let default_branch = self
            .settle_default_branch(mirror_path, requested, cloned.default_branch)
            .await?;
        Ok(Made {
            default_branch,
            origin,
        })
    }

    async fn finish_ready(
        &self,
        id: ProjectId,
        mirror_path: &Path,
        made: Made,
        queued: Duration,
        cloned_in: Duration,
    ) {
        let serial = self.locks.lock(prepare_lock_key(id)).await;
        let order = self.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
        let project = match self.find(id).await {
            Ok(Some(p)) if matches!(p.state, ProjectState::Preparing { .. }) => p,
            // Removed while the clone was finishing: its directory is ours.
            Ok(_) => {
                remove_dir_blocking(mirror_path).await;
                return;
            }
            Err(e) => {
                tracing::warn!(project = %id, error = %e.message, "could not read a preparing project");
                return;
            }
        };
        let now = Timestamp::now();
        let seeded = made.origin == Origin::Seeded;
        let project = Project {
            default_branch: made.default_branch,
            // A seed that could not be used was not a checkout of this
            // repository after all.
            local_repo: match made.origin {
                Origin::FellBack => None,
                Origin::Seeded | Origin::Cloned => project.local_repo,
            },
            state: ProjectState::Ready,
            ..project
        };
        let mut cmds = vec![WriteCmd::UpsertProject(project.clone())];
        // A clone just fetched: that is the first freshness. A seed is only
        // as fresh as it was, so nothing is recorded and a fetch is due soon.
        if !seeded {
            cmds.extend(fetch_record_cmd(id, now));
        }
        if let Err(e) = self.deps.store.write(WriteCmd::Batch(cmds)).await {
            tracing::warn!(project = %id, error = %e, "could not record a prepared project");
            // The mirror exists but the row still says `Preparing` and no
            // task is left to finish it: say so rather than look busy.
            drop(serial);
            drop(order);
            self.finish_failed(
                id,
                "the mirror was made but the project could not be saved; try again".to_owned(),
            )
            .await;
            return;
        }
        tracing::info!(
            project = %id,
            queued_ms = queued.as_millis(),
            clone_ms = cloned_in.as_millis(),
            seeded,
            "project mirror ready"
        );
        self.deps.bus.publish(EventBody::ProjectUpserted(project));
        self.fetches
            .schedule(id, Instant::now() + self.first_fetch_in(seeded));
    }

    async fn finish_failed(&self, id: ProjectId, reason: String) {
        let _serial = self.locks.lock(prepare_lock_key(id)).await;
        let _order = self.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
        let project = match self.find(id).await {
            Ok(Some(p)) if matches!(p.state, ProjectState::Preparing { .. }) => p,
            Ok(_) => return,
            Err(e) => {
                tracing::warn!(project = %id, error = %e.message, "could not read a preparing project");
                return;
            }
        };
        let project = Project {
            state: ProjectState::Failed { reason },
            ..project
        };
        match self
            .deps
            .store
            .write(WriteCmd::UpsertProject(project.clone()))
            .await
        {
            Ok(_) => self.deps.bus.publish(EventBody::ProjectUpserted(project)),
            Err(e) => {
                tracing::warn!(project = %id, error = %e, "could not record a failed project");
            }
        }
    }

    /// `retry_project`: a failed project is prepared again.
    async fn retry(
        self: &Arc<Self>,
        id: ProjectId,
        default_branch: Option<CompactString>,
    ) -> ServiceResult<Project> {
        let _serial = self.locks.lock(prepare_lock_key(id)).await;
        let _order = self.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
        let project = self
            .find(id)
            .await?
            .ok_or_else(|| ServiceError::not_found(id))?;
        // A lost end leaves a project preparing with nothing that prepares it.
        let left = matches!(project.state, ProjectState::Preparing { .. })
            && !self.preparing.lock().contains_key(&id);
        if !left && !matches!(project.state, ProjectState::Failed { .. }) {
            return Err(ServiceError::conflict(format!(
                "project {} is not failed; only a failed project can be retried",
                project.slug
            )));
        }
        check_stored_source(&project.source)?;
        // The branch rides on the row until the mirror can check it; empty
        // means "detect".
        let default_branch = default_branch.map_or(project.default_branch.clone(), |b| {
            CompactString::from(b.trim())
        });
        let project = Project {
            default_branch,
            state: ProjectState::Preparing {
                step: PrepareStep::Queued,
                note: None,
            },
            ..project
        };
        self.deps
            .store
            .write(WriteCmd::UpsertProject(project.clone()))
            .await?;
        self.deps
            .bus
            .publish(EventBody::ProjectUpserted(project.clone()));
        self.spawn_prepare(id, None);
        Ok(project)
    }

    // ---- update ---------------------------------------------------------

    async fn update(
        &self,
        id: ProjectId,
        local_repo: Option<PathBuf>,
        source: Option<String>,
        reuse: Option<WorktreeReuse>,
        allow_unrelated_history: bool,
        caller: &Caller,
    ) -> ServiceResult<Project> {
        // Serialize with removal/retry and with background fetches. The git
        // guard below also excludes worktree adds until the row is durable.
        let _serial = self.locks.lock(prepare_lock_key(id)).await;
        let _guard = self.locks.lock(update_lock_key(id)).await;
        let mut project = self
            .find(id)
            .await?
            .ok_or_else(|| ServiceError::not_found(id))?;
        require_ready(&project)?;
        let local_repo = match local_repo {
            Some(path) => Some(self.validate_local_repo(&project, &path).await?),
            None if source.is_some() => {
                project
                    .local_repo
                    .clone()
                    .or_else(|| match &project.source {
                        ProjectSource::Local { path } => Some(path.clone()),
                        ProjectSource::Remote { .. } => None,
                    })
            }
            None if reuse.is_some() => project.local_repo.clone(),
            None => None,
        };
        if let Some(url) = source {
            let (url, same_source) =
                validate_update_source(&project.source, &url, |u| async move {
                    Self::validate_source_url_on(&self.deps.git, &u, self.fleet_dirs()).await
                })
                .await?;
            let reuse_changed = reuse
                .as_ref()
                .is_some_and(|requested| project.reuse != *requested);
            if same_source {
                if project.local_repo == local_repo && !reuse_changed {
                    return Ok(project);
                }
                return self.update_fields(id, local_repo, reuse).await;
            }
            let mirror = self.deps.paths.mirror(id);
            let guard = self.deps.git.lock_repo(&mirror).await;
            let scratch = self
                .deps
                .paths
                .home
                .join("repos")
                .join(format!(".source-{}", OperationId::new()));
            let previous = fleet_git::source::set_source(
                &self.deps.git,
                &guard,
                &mirror,
                &project.default_branch,
                &url,
                &scratch,
                allow_unrelated_history,
            )
            .await
            .map_err(|e| match e {
                GitError::InvalidInput(why) => ServiceError::invalid(why),
                other => ServiceError::from(other),
            })?;
            project.source = ProjectSource::Remote { url };
            project.local_repo = local_repo;
            if let Some(reuse) = reuse {
                project.reuse = reuse;
            }
            // The git work above can take a while; take the order lock only
            // for the write, with the rank a concurrent move may have set.
            let order = self.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
            // Either step failing puts the mirror's old source back.
            let written = match self.find(id).await {
                Ok(current) => {
                    if let Some(current) = current {
                        project.rank = current.rank;
                    }
                    self.deps
                        .store
                        .write(WriteCmd::UpsertProject(project.clone()))
                        .await
                        .map(|_| ())
                        .map_err(ServiceError::from)
                }
                Err(error) => Err(error),
            };
            if let Err(error) = written {
                fleet_git::source::restore_source(&guard, &mirror, previous).await?;
                return Err(error);
            }
            if allow_unrelated_history {
                tracing::info!(
                    target: "fleet::audit",
                    project = %id,
                    caller = caller.kind(),
                    session = ?caller.session(),
                    allow_unrelated_history,
                    "project source changed"
                );
            }
            self.deps
                .bus
                .publish(EventBody::ProjectUpserted(project.clone()));
            drop(order);
            drop(guard);
            if allow_unrelated_history {
                self.worktrees.refresh_source_tracking(id, &mirror).await;
            }
            return Ok(project);
        }
        self.update_fields(id, local_repo, reuse).await
    }

    /// Applies local-repository and policy fields under the project-order
    /// lock, publishing only when the persisted row changes.
    async fn update_fields(
        &self,
        id: ProjectId,
        local_repo: Option<PathBuf>,
        reuse: Option<WorktreeReuse>,
    ) -> ServiceResult<Project> {
        let _order = self.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
        let mut project = self
            .find(id)
            .await?
            .ok_or_else(|| ServiceError::not_found(id))?;
        require_ready(&project)?;
        let reuse_changed = reuse
            .as_ref()
            .is_some_and(|requested| project.reuse != *requested);
        if project.local_repo == local_repo && !reuse_changed {
            return Ok(project);
        }
        project.local_repo = local_repo;
        if let Some(reuse) = reuse {
            project.reuse = reuse;
        }
        self.deps
            .store
            .write(WriteCmd::UpsertProject(project.clone()))
            .await?;
        self.deps
            .bus
            .publish(EventBody::ProjectUpserted(project.clone()));
        Ok(project)
    }

    /// Check each local path Git can open. A seed can supply the mirror
    /// when the origin is missing. Refuse encoded file URLs so Git cannot
    /// decode them to a different path.
    async fn validate_source_url_on(
        git: &GitRunner,
        url: &str,
        dirs: [&Path; 2],
    ) -> ServiceResult<()> {
        Self::validate_source_url_on_with(git, url, dirs, canonicalize_candidate).await
    }

    async fn validate_source_url_on_with<Fut>(
        git: &fleet_git::GitRunner,
        url: &str,
        dirs: [&Path; 2],
        canon_fn: impl Fn(PathBuf) -> Fut,
    ) -> ServiceResult<()>
    where
        Fut: std::future::Future<Output = std::io::Result<PathBuf>>,
    {
        if let Some((path, plain)) = remote_source_path(url)? {
            Self::check_candidates(git, &path, plain, dirs, canon_fn).await?;
        }
        Ok(())
    }

    async fn check_candidates<Fut>(
        git: &fleet_git::GitRunner,
        path: &Path,
        plain: bool,
        dirs: [&Path; 2],
        canon_fn: impl Fn(PathBuf) -> Fut,
    ) -> ServiceResult<()>
    where
        Fut: std::future::Future<Output = std::io::Result<PathBuf>>,
    {
        for candidate in git_source_candidates(path, plain) {
            match canon_fn(candidate.clone()).await {
                Ok(canon) => {
                    Self::refuse_fleet_dirs(&canon, dirs).await?;
                    Self::check_git_dirs(git, &candidate, &canon, dirs).await?;
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err)
                    if err.kind() == std::io::ErrorKind::NotADirectory
                        && candidate.ends_with(".git")
                        && candidate != path => {}
                Err(err) => return Err(source_path_error(&err)),
            }
        }
        Ok(())
    }

    async fn check_git_dirs(
        git: &GitRunner,
        candidate: &Path,
        canon: &Path,
        dirs: [&Path; 2],
    ) -> ServiceResult<()> {
        let meta = tokio::fs::metadata(canon)
            .await
            .map_err(|e| source_path_error(&e))?;
        let git_dir = if meta.is_file() {
            let bytes = read_git_file(canon, POINTER_LIMIT).await?;
            let Some(target) = parse_git_pointer(&bytes, b"gitdir: ")? else {
                return Ok(());
            };
            let parent = candidate
                .parent()
                .ok_or_else(|| ServiceError::invalid("missing Git file parent"))?;
            let resolved = match canonicalize_path(&parent.join(target)).await {
                Ok(resolved) => resolved,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(err) => return Err(source_path_error(&err)),
            };
            Self::refuse_fleet_dirs(&resolved, dirs).await?;
            git_path_for_on(git, &resolved)
                .await
                .map_err(|e| source_path_error(&e))?
        } else if meta.is_dir() {
            git_path_for_on(git, canon)
                .await
                .map_err(|e| source_path_error(&e))?
        } else {
            return Err(ServiceError::invalid(
                "source path is not a regular file or directory",
            ));
        };
        let common_file = git_dir.join("commondir");
        match tokio::fs::symlink_metadata(&common_file).await {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(source_path_error(&err)),
            Ok(_) => {}
        }
        let pointer = canonicalize_path(&common_file)
            .await
            .map_err(|e| source_path_error(&e))?;
        Self::refuse_fleet_dirs(&pointer, dirs).await?;
        let bytes = read_git_file(&pointer, POINTER_LIMIT).await?;
        let common = match parse_git_pointer(&bytes, b"") {
            Ok(Some(common)) => common,
            _ if meta.is_dir()
                && !candidate.ends_with(".git")
                && !has_git_head(&git_dir.join("HEAD")).await? =>
            {
                return Ok(());
            }
            _ => return Err(ServiceError::invalid("invalid Git common directory")),
        };
        let resolved = match canonicalize_path(&git_dir.join(common)).await {
            Ok(resolved) => resolved,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(source_path_error(&err)),
        };
        Self::refuse_fleet_dirs(&resolved, dirs).await
    }

    /// Canonicalises `path` and checks that it is a checkout of the
    /// project's repository: same git common dir as a `Local` source, or an
    /// `origin` matching a `Remote` source's URL.
    async fn validate_local_repo(&self, project: &Project, path: &Path) -> ServiceResult<PathBuf> {
        require_local_path_syntax(path, "local repository path")?;
        let canon = canonicalize_path(path)
            .await
            .map_err(|e| ServiceError::invalid(format!("{}: {e}", path.display())))?;
        Self::refuse_fleet_dirs(&canon, self.fleet_dirs()).await?;
        let git = &self.deps.git;
        let git_path = git_path_for_on(git, &canon)
            .await
            .map_err(|e| checkout_io_error(path, &e))?;
        let not_repo =
            |_| ServiceError::invalid(format!("{} is not a git repository", git_path.display()));
        let common = fleet_git::attach::common_dir(git, &git_path, Priority::Interactive)
            .await
            .map_err(not_repo)?;
        let same = match &project.source {
            ProjectSource::Local { path: source } => {
                Self::same_stored_local_source_with(
                    source,
                    &common,
                    |p| async move { stored_git_path_on(git, &p).await },
                    |s| async move {
                        fleet_git::attach::common_dir(git, &s, Priority::Interactive).await
                    },
                )
                .await?
            }
            ProjectSource::Remote { url } => {
                fleet_git::attach::origin_url(git, &git_path, Priority::Interactive)
                    .await
                    .ok()
                    .flatten()
                    .is_some_and(|o| {
                        fleet_git::attach::normalize_url(&o)
                            == fleet_git::attach::normalize_url(url)
                    })
            }
        };
        if !same {
            return Err(ServiceError::invalid(format!(
                "{} is not a checkout of project {}{}",
                git_path.display(),
                project.slug,
                match &project.source {
                    ProjectSource::Local { path } => format!(" ({})", path.display()),
                    ProjectSource::Remote { .. } => String::new(),
                }
            )));
        }
        Ok(canon)
    }

    async fn same_stored_local_source_with<PFut, CFut>(
        source: &Path,
        common: &Path,
        resolve_path: impl FnOnce(PathBuf) -> PFut,
        common_dir_fn: impl FnOnce(PathBuf) -> CFut,
    ) -> ServiceResult<bool>
    where
        PFut: std::future::Future<Output = std::io::Result<PathBuf>>,
        CFut: std::future::Future<Output = Result<PathBuf, GitError>>,
    {
        let resolved = match resolve_path(source.to_path_buf()).await {
            Ok(s) => s,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(checkout_io_error(source, &e)),
        };
        match common_dir_fn(resolved).await {
            Ok(c) => {
                #[cfg(windows)]
                {
                    Ok(same_windows_dir(c, common.to_path_buf()).await)
                }
                #[cfg(not(windows))]
                {
                    Ok(c.as_path() == common)
                }
            }
            Err(_) => Ok(false),
        }
    }

    // ---- remove ---------------------------------------------------------

    async fn remove(&self, id: ProjectId, person: bool, force: bool) -> ServiceResult<()> {
        let locks = async {
            // The last step of a clone takes this one: one of them goes first.
            let clone = self.locks.lock(prepare_lock_key(id)).await;
            if force {
                return (clone, None);
            }
            // No fetch may change the mirror between the check and the move.
            let fetch = self.locks.lock(update_lock_key(id)).await;
            (clone, Some(fetch))
        };
        let locks = tokio::time::timeout(REMOVE_WAIT, locks).await;
        let _locks = locks.map_err(|_| {
            ServiceError::conflict(
                "the project was not removed: Fleet is still reading from its source. Try again \
                 later. Only a person can use --force, which does not wait for a fetch",
            )
        })?;
        let project = self
            .find(id)
            .await?
            .ok_or_else(|| ServiceError::not_found(id))?;
        let (blocking, archived) = self
            .deps
            .store
            .read(move |conn| {
                let mut blocking = 0usize;
                let mut archived = Vec::new();
                let mut cursor = None;
                loop {
                    let page = worktrees::list_by_project(
                        conn,
                        id,
                        &Page {
                            after: cursor.take(),
                            limit: MAX_PAGE_LIMIT,
                        },
                        false,
                    )?;
                    for w in page.rows {
                        if matches!(w.state, WorktreeState::Archived) {
                            archived.push((w.id, w.slug, w.path));
                        } else {
                            blocking += 1;
                        }
                    }
                    match page.next {
                        Some(c) if blocking == 0 => cursor = Some(c),
                        _ => break,
                    }
                }
                Ok((blocking, archived))
            })
            .await?;
        if blocking > 0 {
            return Err(ServiceError::conflict(format!(
                "project {} still has worktrees; remove them first",
                project.slug
            )));
        }
        for (id, slug, path) in &archived {
            // A link that leads nowhere is something at the path, too.
            let found = tokio::fs::symlink_metadata(path).await;
            if !found.is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
                return Err(ServiceError::conflict(format!(
                    "archived worktree {slug} exists or cannot be checked; remove it first with \
                     fleet wt rm {id}"
                )));
            }
        }
        if !force {
            self.refuse_local_work(&project).await?;
        }
        // Not held for the git calls above: every project shares it.
        let project_order = self.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
        let mut cmds = Vec::new();
        if !person {
            cmds.push(WriteCmd::RequireNoProjectApprovals(id));
        }
        cmds.extend(archived.into_iter().map(|w| WriteCmd::DeleteWorktree(w.0)));
        cmds.push(WriteCmd::DeleteProject(id));
        cmds.push(WriteCmd::DeleteKv(fetch_key(id)));
        cmds.push(WriteCmd::DeleteKv(crate::worktrees::status_snapshot_key(
            id,
        )));
        match self.deps.store.write(WriteCmd::Batch(cmds)).await {
            Ok(_) => {}
            Err(StoreError::GuardRefused) => {
                return Err(ServiceError::new(
                    ErrorCode::Unauthorized,
                    "Only a person can remove a project with extension approvals.",
                ));
            }
            // A worktree was created between the check and the delete.
            Err(StoreError::Constraint(_)) => {
                return Err(ServiceError::conflict(format!(
                    "project {} still has worktrees; remove them first",
                    project.slug
                )));
            }
            Err(e) => return Err(e.into()),
        }
        self.fetches.forget(id);
        self.deps.bus.publish(EventBody::ProjectRemoved { id });
        drop(project_order);
        // A clone still running for this project stops now, and only now: a
        // removal that is refused or fails must not leave a project
        // `Preparing` with nothing preparing it. The cancelled task removes
        // the half-made mirror itself.
        if !self.cancel_prepare(id) {
            self.trash_mirror(id, &project.mirror_path).await;
        }
        Ok(())
    }

    /// Refuses when the mirror has work that no known remote branch has, or
    /// when Fleet cannot find out. Reads only.
    async fn refuse_local_work(&self, project: &Project) -> ServiceResult<()> {
        let mirror = &project.mirror_path;
        // A project that was never ready never had a worktree, and maybe no
        // mirror. For a ready one, a missing mirror can be on an offline disk.
        if matches!(
            project.state,
            ProjectState::Preparing { .. } | ProjectState::Failed { .. }
        ) {
            return Ok(());
        }
        let refuse = |why: String| {
            let slug = &project.slug;
            ServiceError::conflict(format!(
                "project {slug} was not removed: {why}\nOnly a person can remove it anyway: \
                 `fleet project rm {slug} --force`"
            ))
        };
        let work = mirror::local_work(&self.deps.git, mirror).await;
        let work = work.map_err(|e| {
            refuse(format!(
                "Fleet could not check its mirror for commits that no remote has: {e}"
            ))
        })?;
        if work.is_empty() {
            return Ok(());
        }
        let mut refused = refuse(describe_local_work(&work));
        refused.local_work = work.into();
        Err(refused)
    }

    /// Moves the mirror into the trash (one rename) and queues it for
    /// background deletion. The row is already gone, so a failure here only
    /// leaks disk, never state.
    async fn trash_mirror(&self, id: ProjectId, mirror_path: &Path) {
        let trash = &self.deps.paths.trash;
        if let Err(e) = tokio::fs::create_dir_all(trash).await {
            tracing::warn!(error = %e, "could not create trash dir; mirror left in place");
            return;
        }
        let dest = trash.join(format!("{:x}-{id}.git", Timestamp::now().as_millis()));
        match fleet_git::reaper::rename_into_trash(mirror_path, &dest).await {
            Ok(()) => {
                self.reaper.enqueue(dest).await;
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    && tokio::fs::symlink_metadata(mirror_path)
                        .await
                        .is_err_and(|check| check.kind() == std::io::ErrorKind::NotFound) => {}
            Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {
                let path = mirror_path.to_owned();
                tokio::spawn(async move { remove_dir_blocking(&path).await });
            }
            Err(e) => {
                tracing::warn!(mirror = %mirror_path.display(), error = %e, "could not trash mirror");
            }
        }
    }
}

/// The counts and the 10 newest entries, for a refusal.
fn describe_local_work(work: &[LocalWork]) -> String {
    let count = |kind| work.iter().filter(|w| w.kind == kind).count();
    let (branches, tags) = (count(LocalWorkKind::Branch), count(LocalWorkKind::Tag));
    let other = work.len() - branches - tags;
    let mut lines = vec![format!(
        "its mirror has work that no known remote branch has \
         (branches: {branches}, tags: {tags}, other: {other}).",
    )];
    lines.extend(work.iter().take(10).map(|w| {
        let kind = match w.kind {
            LocalWorkKind::Branch => "branch",
            LocalWorkKind::Tag => "tag",
            LocalWorkKind::Stash => "newest stash",
            LocalWorkKind::DetachedCommit => "detached commit",
            LocalWorkKind::StagedFile | LocalWorkKind::Unknown => "staged file",
        };
        format!("  {kind} {} (commits: {})", w.name, w.commits)
    }));
    if work.len() > 10 {
        lines.push(format!(
            "  and {} more; `--json` lists all",
            work.len() - 10
        ));
    }
    lines.push("Some of them can be merged already; Fleet cannot tell.".to_owned());
    if tags > 0 {
        lines.push("A tag can also come from the remote.".to_owned());
    }
    lines.join("\n")
}

/// Prepares again every project a previous run left `Preparing` (the daemon
/// stopped, or died, while its mirror was being made).
async fn resume_preparing(inner: Arc<Inner>) {
    let mut cursor = None;
    loop {
        let after = cursor.take();
        let page = match inner
            .deps
            .store
            .read(move |conn| {
                projects::list(
                    conn,
                    &Page {
                        after,
                        limit: MAX_PAGE_LIMIT,
                    },
                )
            })
            .await
        {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(error = %e, "could not scan projects for unfinished mirrors");
                return;
            }
        };
        for project in page
            .rows
            .iter()
            .filter(|p| matches!(p.state, ProjectState::Preparing { .. }))
        {
            if let Err(err) = check_stored_source(&project.source) {
                remove_dir_blocking(&inner.deps.paths.mirror(project.id)).await;
                inner.finish_failed(project.id, err.message).await;
                continue;
            }
            // An add or a retry since the start has its own run. A second one would end it.
            let _serial = inner.locks.lock(prepare_lock_key(project.id)).await;
            let settled = matches!(inner.find(project.id).await, Ok(Some(now))
                if !matches!(now.state, ProjectState::Preparing { .. }));
            if settled || inner.preparing.lock().contains_key(&project.id) {
                continue;
            }
            tracing::info!(project = %project.id, "resuming an unfinished project mirror");
            inner.spawn_prepare(project.id, None);
        }
        match page.next {
            Some(c) => cursor = Some(c),
            None => return,
        }
    }
}

/// Fills `local_repo` of `Local` projects that predate the field (the store
/// migration backfills existing rows; this covers rows written by builds
/// that did not know the field).
async fn backfill_local_repo(inner: Arc<Inner>) {
    let mut cursor = None;
    loop {
        let after = cursor.take();
        let page = match inner
            .deps
            .store
            .read(move |conn| {
                projects::list(
                    conn,
                    &Page {
                        after,
                        limit: MAX_PAGE_LIMIT,
                    },
                )
            })
            .await
        {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(error = %e, "could not scan projects for local_repo backfill");
                return;
            }
        };
        for project in page.rows {
            let ProjectSource::Local { .. } = &project.source else {
                continue;
            };
            if project.local_repo.is_some() {
                continue;
            }
            let _order = inner.locks.lock(PROJECT_ORDER_LOCK.to_owned()).await;
            let current = match inner.find(project.id).await {
                Ok(Some(project)) => project,
                Ok(None) => continue,
                Err(error) => {
                    tracing::warn!(project = %project.id, error = %error.message, "could not read project for local_repo backfill");
                    continue;
                }
            };
            let path = match (&current.source, current.local_repo.is_none()) {
                (ProjectSource::Local { path }, true) => Some(path.clone()),
                _ => None,
            };
            if let Some(path) = path {
                let mut current = current;
                current.local_repo = Some(path);
                if let Err(e) = inner
                    .deps
                    .store
                    .write(WriteCmd::UpsertProject(current))
                    .await
                {
                    tracing::warn!(error = %e, "could not backfill project local_repo");
                }
            }
        }
        match page.next {
            Some(c) => cursor = Some(c),
            None => return,
        }
    }
}

/// Validates update source syntax and policy before the same-source shortcut.
async fn validate_update_source<F, Fut>(
    current: &ProjectSource,
    raw_url: &str,
    validate: F,
) -> ServiceResult<(String, bool)>
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = ServiceResult<()>>,
{
    let url = raw_url.trim().to_owned();
    validate_source_syntax(&url)?;
    validate(url.clone()).await?;
    let same = *current == ProjectSource::Remote { url: url.clone() };
    Ok((url, same))
}

fn remote_url_parts_for(url: &str, windows: bool) -> Option<(&str, &str)> {
    let (prefix, rest) = url.split_once(':')?;
    // Git treats a slash before the first colon as a local path. An SCP
    // username is optional: host:repo is just as remote as git@host:repo.
    if prefix.is_empty()
        || prefix.starts_with('~')
        || prefix.contains(['/', '\\'])
        || rest.is_empty()
    {
        return None;
    }
    if windows && prefix.len() == 1 && prefix.as_bytes()[0].is_ascii_alphabetic() {
        return None;
    }
    Some((prefix, rest))
}

/// Checks URL shape before a source can reach git or a project event.
fn validate_source_syntax(url: &str) -> ServiceResult<()> {
    validate_source_syntax_for(url, cfg!(windows))
}

fn validate_source_shape_for(url: &str, windows: bool) -> ServiceResult<()> {
    let invalid = || {
        ServiceError::invalid(
            "source must be a git URL; switching to a local path is not supported",
        )
    };
    if url.starts_with('-') || url.chars().any(char::is_control) || Path::new(url).is_absolute() {
        return Err(invalid());
    }
    let (prefix, rest) = remote_url_parts_for(url, windows).ok_or_else(invalid)?;
    // Git's transport::address form invokes a remote helper, which can
    // interpret the address differently and bypass the URI checks below.
    if rest.starts_with(':') {
        return Err(ServiceError::invalid(
            "remote-helper source syntax is not supported; use a direct git URL",
        ));
    }
    if windows && prefix.eq_ignore_ascii_case("file") && !rest.starts_with("//") {
        return Err(invalid());
    }
    let is_scheme = prefix.starts_with(|c: char| c.is_ascii_alphabetic())
        && prefix
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    if is_scheme && let Some(authority_and_path) = rest.strip_prefix("//") {
        let authority = authority_and_path.split('/').next().unwrap_or_default();
        // libcurl accepts extra slashes before a host; do not let its
        // authority interpretation bypass the userinfo check below.
        // file:///path is the intentional hostless local-file exception.
        if authority.is_empty() && !prefix.eq_ignore_ascii_case("file") {
            return Err(ServiceError::invalid(
                "source URL must name a host immediately after ://",
            ));
        }
    }
    Ok(())
}

fn validate_source_syntax_for(url: &str, windows: bool) -> ServiceResult<()> {
    validate_source_shape_for(url, windows)?;
    // Authentication belongs in git's credential helper / SSH agent, not
    // durable project rows or events. A user name alone is public.
    check_no_key(url).map_err(ServiceError::invalid)
}

// ---- source validation ------------------------------------------------------

/// What one add asks for.
#[derive(Debug)]
struct AddRequest {
    name: Option<CompactString>,
    source: ProjectSource,
    default_branch: Option<CompactString>,
    background: bool,
    seed_from: Option<PathBuf>,
    /// Whether the seed, once the mirror is built from it, becomes the
    /// project's `local_repo`. Only the user's own clone does; an import's
    /// seed belongs to another tool.
    adopt_seed: bool,
}

/// A project that was added.
#[derive(Debug)]
pub struct Added {
    /// The project (`Preparing` after a background add).
    pub project: Project,
    /// For an add that waited for its mirror and was given a seed that
    /// exists: whether the mirror was built from it (`false`: it could not
    /// be used and the repository was cloned from its URL). `None` when no
    /// seed was given, the add ran in the background, or the answer replays
    /// an earlier request.
    pub seed_used: Option<bool>,
}

/// What recording a preparing project's step came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Recorded {
    /// Written and announced.
    Yes,
    /// The project is gone or no longer preparing (removed, or retried by
    /// someone else): the caller stops.
    Gone,
    /// The store failed; the caller settles the project as failed.
    StoreFailed,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ClaimKey {
    Path(CheckoutKey),
    Url(String),
}

/// A repository being added, until dropped.
#[derive(Debug)]
struct Claim {
    inner: Arc<Inner>,
    key: ClaimKey,
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.inner.claims.lock().remove(&self.key);
    }
}

/// What `seed_from` asked for, once read.
#[derive(Debug)]
enum Seeding {
    /// No seed.
    Off,
    /// A seed that exists (canonical path); whether it can be used is judged
    /// when the mirror is made.
    Use(PathBuf),
    /// A seed that does not exist: the project says so and clones from the
    /// URL.
    Missing(String),
}

const REFUSAL_IS_FINAL: bool = fleet_git::WINDOWS_SEED_REFUSAL_IS_FINAL;

/// The outcome of trying to build a mirror from a seed.
#[derive(Debug)]
enum SeedTry {
    Seeded(CloneOutcome),
    /// Not usable; the text tells the user why the URL is cloned instead.
    Fallback(String),
    /// Refused by policy or a non-missing I/O error; stops without URL clone.
    Refused(Box<ServiceError>),
}

/// How a mirror came to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    /// Cloned from the URL.
    Cloned,
    /// Built from the seed.
    Seeded,
    /// A seed was offered and could not be used; cloned from the URL.
    FellBack,
}

/// A finished mirror.
#[derive(Debug)]
struct Made {
    default_branch: CompactString,
    origin: Origin,
}

/// The local clone a project's mirror is built from: a `Remote` project's
/// `local_repo`, which only a seed can set while the project is not ready.
fn seed_of(project: &Project) -> Option<&Path> {
    match (&project.source, &project.local_repo) {
        (ProjectSource::Remote { .. }, Some(path)) => Some(path),
        _ => None,
    }
}

/// A validated, normalised source.
#[derive(Debug)]
struct Prepared {
    /// What `git clone` is given.
    clone_source: String,
    /// What is stored on the project (local paths canonicalised).
    source: ProjectSource,
    /// Name used when the caller gave none.
    default_name: CompactString,
    /// The local clone to build the mirror from, if one was offered.
    seeding: Seeding,
    /// Whether that clone becomes the project's `local_repo` (see
    /// [`AddRequest::adopt_seed`]).
    adopt_seed: bool,
}

fn source_path_error(err: &std::io::Error) -> ServiceError {
    ServiceError::invalid(format!("source path: {err}"))
}

async fn read_git_file(path: &Path, limit: u64) -> ServiceResult<Vec<u8>> {
    use tokio::io::AsyncReadExt as _;

    let invalid = || ServiceError::invalid("invalid Git metadata file");
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(
        i32::try_from((rustix::fs::OFlags::NONBLOCK | rustix::fs::OFlags::NOFOLLOW).bits())
            .map_err(|_| invalid())?,
    );
    let file = options
        .open(path)
        .await
        .map_err(|e| source_path_error(&e))?;
    if !file
        .metadata()
        .await
        .map_err(|e| source_path_error(&e))?
        .is_file()
    {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    file.take(limit)
        .read_to_end(&mut bytes)
        .await
        .map_err(|e| source_path_error(&e))?;
    Ok(bytes)
}

async fn has_git_head(path: &Path) -> ServiceResult<bool> {
    match tokio::fs::symlink_metadata(path).await {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(source_path_error(&err)),
        Ok(meta) if meta.is_symlink() => {
            let target = tokio::fs::read_link(path)
                .await
                .map_err(|e| source_path_error(&e))?;
            return Ok(target.as_os_str().as_encoded_bytes().starts_with(b"refs/"));
        }
        Ok(meta) if !meta.is_file() => return Ok(false),
        Ok(_) => {}
    }
    let bytes = read_git_file(path, 255).await?;
    Ok(bytes
        .strip_prefix(b"ref:")
        .is_some_and(|name| name.trim_ascii_start().starts_with(b"refs/"))
        || bytes
            .get(..40)
            .is_some_and(|oid| oid.iter().all(u8::is_ascii_hexdigit)))
}

const POINTER_LIMIT: u64 = 16 * 1024;

fn parse_git_pointer(bytes: &[u8], prefix: &[u8]) -> ServiceResult<Option<PathBuf>> {
    let invalid = || ServiceError::invalid("invalid Git directory pointer");
    let Some(raw) = bytes.strip_prefix(prefix) else {
        return Ok(None);
    };
    let target = std::str::from_utf8(raw)
        .map_err(|_| invalid())?
        .trim_end_matches(['\r', '\n']);
    if target.is_empty() || target.contains(['\r', '\n']) || bytes.len() as u64 == POINTER_LIMIT {
        return Err(invalid());
    }
    Ok(Some(PathBuf::from(target)))
}

fn git_source_candidates(path: &Path, plain: bool) -> impl Iterator<Item = PathBuf> {
    let root = path
        .to_str()
        .map(|text| Path::new(text.trim_end_matches(std::path::is_separator)))
        .filter(|base| base.is_absolute())
        .unwrap_or(path);
    let mut suffixed = root.to_owned();
    suffixed.as_mut_os_string().push(".git");
    [
        root.join(".git"),
        root.to_owned(),
        suffixed.join(".git"),
        suffixed,
    ]
    .into_iter()
    .chain((plain && path.as_os_str() != root.as_os_str()).then(|| root.join(".git").join(".git")))
    .chain(plain.then(|| {
        let mut bundle = path.to_owned();
        bundle.as_mut_os_string().push(".bundle");
        bundle
    }))
}

fn check_stored_source(source: &ProjectSource) -> ServiceResult<()> {
    match source {
        ProjectSource::Local { path } => require_local_path_syntax(path, "source path"),
        ProjectSource::Remote { url } => remote_source_path(url.trim()).map(|_| ()),
    }
}

fn remote_source_path(url: &str) -> ServiceResult<Option<(PathBuf, bool)>> {
    remote_source_path_for(url, cfg!(windows))
}

fn remote_source_path_for(url: &str, windows: bool) -> ServiceResult<Option<(PathBuf, bool)>> {
    check_full(url).map_err(ServiceError::invalid)?;
    if windows {
        validate_source_shape_for(url, true)?;
        check_stored_no_key(url).map_err(ServiceError::invalid)?;
        if let Some((scheme, _)) = url.split_once("://")
            && scheme.eq_ignore_ascii_case("file")
        {
            return parse_local_file_url_for(url, true).map(|path| Some((path, false)));
        }
        return Ok(None);
    }
    if let Some((scheme, _)) = url.split_once("://")
        && scheme.eq_ignore_ascii_case("file")
    {
        return parse_local_file_url_for(url, false).map(|path| Some((path, false)));
    }
    let path = Path::new(url);
    if !path.is_absolute() && remote_url_parts_for(url, false).is_some() {
        return Ok(None);
    }
    require_local_path_syntax(path, "source path")?;
    Ok(Some((path.to_owned(), true)))
}

#[cfg(all(not(windows), test))]
fn parse_local_file_url(url: &str) -> ServiceResult<PathBuf> {
    parse_local_file_url_for(url, cfg!(windows))
}

fn parse_local_file_url_for(url: &str, windows: bool) -> ServiceResult<PathBuf> {
    #[cfg(windows)]
    if windows {
        fleet_git::git_clone_source_arg(url).map_err(|e| {
            let s = e.to_string();
            let s = s.strip_prefix("invalid argument: ").unwrap_or(&s);
            ServiceError::invalid(s.split_once(": ").map_or(s, |(h, _)| h))
        })?;
    }
    if windows {
        let local = url
            .split_once("://")
            .and_then(|(_, rest)| rest.split_once('/'))
            .is_some_and(|(auth, _)| auth.is_empty() || auth.eq_ignore_ascii_case("localhost"));
        let path = local
            .then(|| fleet_core::file_uri::parse_unencoded_local_file_url(url))
            .flatten();
        #[cfg(windows)]
        let path = path.filter(|p| windows_local_drive_letter(p).is_some());
        path.ok_or_else(|| {
            ServiceError::invalid("use an absolute local file:// URL without percent encoding")
        })
    } else {
        let path = url.split_once("://").map_or("", |(_, rest)| rest);
        if !path.starts_with('/') || path.contains('%') {
            return Err(ServiceError::invalid(
                "use an absolute file:// URL without percent encoding",
            ));
        }
        Ok(PathBuf::from(path))
    }
}

#[cfg(windows)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum WindowsAuthority {
    Local,
    Unc(String),
}

#[cfg(windows)]
type WindowsDirId = (WindowsAuthority, fleet_core::win_fs::StableFileId);

#[cfg(windows)]
fn windows_authority_from_final(final_path: &Path) -> std::io::Result<WindowsAuthority> {
    use std::path::{Component, Prefix};
    let bad = |msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg);
    let Some(Component::Prefix(p)) = final_path.components().next() else {
        return Err(bad("missing Windows filesystem authority"));
    };
    match p.kind() {
        Prefix::Disk(_) | Prefix::VerbatimDisk(_) => Ok(WindowsAuthority::Local),
        Prefix::UNC(s, _) | Prefix::VerbatimUNC(s, _) => s
            .to_str()
            .filter(|h| !h.is_empty())
            .map(|h| WindowsAuthority::Unc(h.to_ascii_lowercase()))
            .ok_or_else(|| bad("invalid UNC server authority")),
        _ => Err(bad("unrecognized Windows filesystem authority")),
    }
}

#[cfg(windows)]
fn lookup_dir_id_with(
    path: &Path,
    id_of: impl FnOnce(&std::fs::File) -> std::io::Result<WindowsDirId>,
) -> std::io::Result<Option<WindowsDirId>> {
    use std::os::windows::fs::OpenOptionsExt as _;

    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    match std::fs::OpenOptions::new()
        .access_mode(fleet_core::win_fs::FILE_READ_ATTRIBUTES)
        .share_mode(fleet_core::win_fs::SHARE_ALL)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
    {
        Ok(file) => id_of(&file).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(windows)]
fn handle_dir_id(file: &std::fs::File) -> std::io::Result<WindowsDirId> {
    let final_path = fleet_core::win_fs::handle_final_path(file)?;
    let id = fleet_core::win_fs::file_identity(file)?.stable_id()?;
    Ok((windows_authority_from_final(&final_path)?, id))
}

#[cfg(windows)]
fn path_stable_id(path: &Path) -> std::io::Result<WindowsDirId> {
    lookup_dir_id_with(path, handle_dir_id)?.ok_or_else(|| std::io::ErrorKind::NotFound.into())
}

#[cfg(windows)]
fn same_windows_dir_with(
    a: &Path,
    b: &Path,
    mut id_fn: impl FnMut(&Path) -> std::io::Result<WindowsDirId>,
) -> bool {
    matches!((id_fn(a), id_fn(b)), (Ok(ia), Ok(ib)) if ia == ib)
}

#[cfg(windows)]
async fn same_windows_dir(a: PathBuf, b: PathBuf) -> bool {
    tokio::task::spawn_blocking(move || same_windows_dir_with(&a, &b, path_stable_id))
        .await
        .unwrap_or(false)
}

#[cfg(windows)]
fn deepest_existing_anchor_with(
    path: &Path,
    mut id_fn: impl FnMut(&Path) -> std::io::Result<Option<WindowsDirId>>,
) -> std::io::Result<(WindowsDirId, Vec<std::ffi::OsString>)> {
    let abs = std::path::absolute(path)?;
    let mut cur = abs.as_path();
    let mut tail = Vec::new();
    loop {
        if let Some(id) = id_fn(cur)? {
            tail.reverse();
            return Ok((id, tail));
        }
        let Some(name) = cur.file_name() else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no existing ancestor",
            ));
        };
        tail.push(name.to_os_string());
        let Some(parent) = cur.parent() else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "no existing ancestor",
            ));
        };
        cur = parent;
    }
}

#[cfg(windows)]
fn windows_path_within_dir_mode(
    canon: &Path,
    dir: &Path,
    on_undecidable: bool,
    mut id_fn: impl FnMut(&Path) -> std::io::Result<Option<WindowsDirId>>,
) -> bool {
    let Ok(abs_canon) = std::path::absolute(canon) else {
        return on_undecidable;
    };
    let is_unc = |id: &WindowsDirId| matches!(id.0, WindowsAuthority::Unc(_));
    let unc = matches!(
        abs_canon.components().next(),
        Some(std::path::Component::Prefix(p))
            if matches!(p.kind(), std::path::Prefix::UNC(..) | std::path::Prefix::VerbatimUNC(..))
    );
    match id_fn(dir) {
        _ if unc => return on_undecidable,
        Ok(Some(dir_id)) if is_unc(&dir_id) => return on_undecidable,
        Ok(Some(dir_id)) => {
            let mut saw_existing = false;
            for anc in abs_canon.ancestors() {
                match id_fn(anc) {
                    Ok(Some(id)) if is_unc(&id) => return on_undecidable,
                    Ok(Some(id)) => {
                        saw_existing = true;
                        if id == dir_id {
                            return true;
                        }
                    }
                    Ok(None) => {}
                    Err(_) => return on_undecidable,
                }
            }
            return !saw_existing && on_undecidable;
        }
        Err(_) => return on_undecidable,
        Ok(None) => {}
    }
    let Ok((dir_anchor, dir_tail)) = deepest_existing_anchor_with(dir, &mut id_fn) else {
        return on_undecidable;
    };
    let Ok((canon_anchor, canon_tail)) = deepest_existing_anchor_with(&abs_canon, &mut id_fn)
    else {
        return on_undecidable;
    };
    if is_unc(&dir_anchor) || is_unc(&canon_anchor) {
        return on_undecidable;
    }
    if dir_anchor != canon_anchor || canon_tail.len() < dir_tail.len() {
        return false;
    }
    dir_tail
        .iter()
        .zip(&canon_tail)
        .all(|(a, b)| fleet_core::win_fs::path_eq_ci(Path::new(a), Path::new(b)))
}

#[cfg(windows)]
pub(crate) fn windows_path_within_dir_tri(canon: &Path, dir: &Path) -> Option<bool> {
    if !windows_path_within_dir_deny(canon, dir) {
        return Some(false);
    }
    windows_path_within_dir_allow(canon, dir).then_some(true)
}

#[cfg(windows)]
pub(crate) fn windows_path_within_dir_deny(canon: &Path, dir: &Path) -> bool {
    windows_path_within_dir_mode(canon, dir, true, |p| lookup_dir_id_with(p, handle_dir_id))
}

#[cfg(windows)]
pub(crate) fn windows_path_within_dir_allow(canon: &Path, dir: &Path) -> bool {
    windows_path_within_dir_mode(canon, dir, false, |p| lookup_dir_id_with(p, handle_dir_id))
}

#[cfg(windows)]
fn ordinary_git_path_with(
    canon: &Path,
    mut is_local_drive: impl FnMut(u8) -> bool,
    mut id_fn: impl FnMut(&Path) -> std::io::Result<WindowsDirId>,
) -> std::io::Result<PathBuf> {
    if !is_local_windows_path_with(canon, &mut is_local_drive) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must be on a local drive",
        ));
    }
    let Some(raw) = canon.to_str() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path is not valid UTF-8",
        ));
    };
    let stripped = fleet_core::win_fs::strip_verbatim(raw);
    if stripped == raw {
        return Ok(canon.to_path_buf());
    }
    let ordinary = PathBuf::from(&stripped);
    if !is_local_windows_path_with(&ordinary, &mut is_local_drive)
        || ordinary.components().any(|c| {
            matches!(
                c,
                std::path::Component::Normal(s)
                    if s.to_str().is_some_and(fleet_core::win_fs::is_reserved_device_name)
            )
        })
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path segment changes meaning without the verbatim prefix",
        ));
    }
    let expected_id = id_fn(canon)?;
    let actual_id = id_fn(&ordinary)?;
    if expected_id != actual_id || !matches!(expected_id.0, WindowsAuthority::Local) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "ordinary path resolves to a different filesystem object",
        ));
    }
    Ok(ordinary)
}

fn stored_seed_refusal(seed: Option<&Path>, mut err: ServiceError) -> ServiceError {
    let pre = seed
        .map(|p| p.display().to_string())
        .filter(|s| !err.message.contains(s))
        .map_or_else(String::new, |s| format!("{s}: "));
    let fix = "fix the folder and retry, or remove the project in Fleet and add it again";
    err.message = format!("{pre}{}; {fix}", err.message);
    err
}

fn seed_refusal_err(path: &Path, e: &std::io::Error) -> ServiceError {
    let err = checkout_io_error(path, e);
    let shown = path.display().to_string();
    if err.message.contains(&shown) {
        err
    } else {
        ServiceError::invalid(format!("{shown}: {}", err.message))
    }
}

#[cfg(windows)]
fn windows_refusal_with_path(pre: &str, path: &Path, msg: &str) -> ServiceError {
    let s = path.display().to_string();
    ServiceError::invalid(if msg.contains(&s) {
        msg.to_owned()
    } else {
        format!("{pre}{s}: {msg}")
    })
}

pub(crate) fn checkout_io_error(path: &Path, e: &std::io::Error) -> ServiceError {
    #[cfg(windows)]
    if let Some(msg) = fleet_import::windows_checkout_refusal(e) {
        return windows_refusal_with_path("", path, msg);
    }
    ServiceError::invalid(format!("{}: {e}", path.display()))
}

#[cfg(windows)]
const WIN_CFG_OUT_LIMIT: usize = 2 * 1024 * 1024;
#[cfg(windows)]
fn classify_git_config_result(
    res: Result<fleet_git::GitOutput, fleet_git::GitError>,
) -> fleet_import::GitConfigCheck {
    use fleet_git::GitError as E;
    use fleet_import::{GitConfigCheck as C, validate_git_config_list};
    match res {
        Ok(o) if validate_git_config_list(&o.stdout, WIN_CFG_OUT_LIMIT) => C::Good,
        Ok(_) | Err(E::OutputTooLarge { .. }) => C::Refused,
        Err(E::Failed { code: Some(c), .. }) if (1..=128).contains(&c) => C::Refused,
        Err(_) => C::NoAnswer,
    }
}
/// Checks Windows Git config byte buffers asynchronously via `GitRunner::list_config_stdin`.
#[cfg(windows)]
pub(crate) async fn check_windows_git_configs(
    git: &fleet_git::GitRunner,
    configs: Vec<Vec<u8>>,
) -> std::io::Result<()> {
    use fleet_import::{
        GitConfigCheck as C, WINDOWS_GIT_CONFIG_ERROR, WINDOWS_GIT_NO_ANSWER_ERROR,
    };
    use std::{
        io::{Error, ErrorKind},
        time::Duration,
    };
    let (wait, lim) = (Duration::from_secs(60), Duration::from_secs(10));
    for bytes in configs {
        let res = git
            .list_config_stdin(bytes, WIN_CFG_OUT_LIMIT, wait, lim)
            .await;
        match classify_git_config_result(res) {
            C::Good => {}
            C::Refused => return Err(Error::new(ErrorKind::InvalidData, WINDOWS_GIT_CONFIG_ERROR)),
            C::NoAnswer => {
                return Err(Error::new(ErrorKind::TimedOut, WINDOWS_GIT_NO_ANSWER_ERROR));
            }
        }
    }
    Ok(())
}

#[cfg(windows)]
fn ordinary_git_path(canon: &Path) -> std::io::Result<(PathBuf, Vec<Vec<u8>>)> {
    let mut cache = DriveCache::new(is_local_windows_drive);
    let ordinary = ordinary_git_path_with(canon, |d| cache.check(d), path_stable_id)?;
    let cfgs = fleet_import::verify_windows_git_entry_with(canon, false, &mut |d| cache.check(d))?;
    Ok((ordinary, cfgs))
}

#[cfg(windows)]
async fn stored_git_path_with<T, P, C, D, I>(
    path: &Path,
    precheck_fn: P,
    canon_fn: C,
    is_local_drive: D,
    id_fn: I,
) -> std::io::Result<PathBuf>
where
    P: FnOnce(&Path, &mut dyn FnMut(u8) -> bool) -> std::io::Result<T> + Send + 'static,
    C: FnOnce(T) -> std::io::Result<PathBuf> + Send + 'static,
    D: FnMut(u8) -> bool + Send + 'static,
    I: FnMut(&Path) -> std::io::Result<WindowsDirId> + Send + 'static,
{
    let owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut cache = DriveCache::new(is_local_drive);
        let canon =
            canonicalize_local_windows_sync(&owned, precheck_fn, canon_fn, |d| cache.check(d))?;
        ordinary_git_path_with(&canon, |d| cache.check(d), id_fn)
    })
    .await
    .map_err(std::io::Error::other)?
}

async fn stored_git_path_on(git: &fleet_git::GitRunner, path: &Path) -> std::io::Result<PathBuf> {
    #[cfg(windows)]
    {
        let cfgs = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let slot = Arc::clone(&cfgs);
        let ord = stored_git_path_with(
            path,
            fleet_core::win_fs::resolve_local_reparse_handle_with,
            move |file| {
                let c = fleet_core::win_fs::handle_final_path(&file)?;
                *slot.lock() = fleet_import::verify_windows_git_entry_with(
                    &c,
                    false,
                    &mut is_local_windows_drive,
                )?;
                Ok(c)
            },
            is_local_windows_drive,
            path_stable_id,
        )
        .await?;
        let taken = std::mem::take(&mut *cfgs.lock());
        check_windows_git_configs(git, taken).await?;
        Ok(ord)
    }
    #[cfg(not(windows))]
    {
        git_path_for_on(git, path).await
    }
}

#[cfg_attr(
    not(windows),
    expect(
        clippy::unused_async,
        reason = "Windows checks ordinary path identity on a blocking task"
    )
)]
async fn git_path_for_on(git: &fleet_git::GitRunner, canon: &Path) -> std::io::Result<PathBuf> {
    #[cfg(windows)]
    {
        let owned = canon.to_path_buf();
        let (ordinary, cfgs) = tokio::task::spawn_blocking(move || ordinary_git_path(&owned))
            .await
            .map_err(std::io::Error::other)??;
        check_windows_git_configs(git, cfgs).await?;
        Ok(ordinary)
    }
    #[cfg(not(windows))]
    {
        let _ = git;
        Ok(canon.to_path_buf())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct CheckoutKey(CheckoutKeyInner);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CheckoutKeyInner {
    #[cfg(windows)]
    WindowsId(WindowsDirId),
    #[cfg(windows)]
    WindowsSpelling(Vec<u16>),
    #[cfg(not(windows))]
    Path(PathBuf),
}

#[cfg(windows)]
fn is_safe_verbatim_wide(path: &Path, raw: &[u16]) -> bool {
    use std::os::windows::ffi::OsStrExt as _;
    use std::path::{Component, Prefix};
    if raw.contains(&u16::from(b'/')) {
        return false;
    }
    let mut comps = path.components();
    let root_ok = matches!(
        comps.next(),
        Some(Component::Prefix(p))
            if matches!(p.kind(), Prefix::VerbatimDisk(_) | Prefix::VerbatimUNC(..))
    );
    if !root_ok {
        return false;
    }
    !comps.any(|c| match c {
        Component::RootDir => false,
        Component::Normal(s) => {
            let units: Vec<u16> = s.encode_wide().collect();
            units
                .last()
                .is_some_and(|&u| u == u16::from(b'.') || u == u16::from(b' '))
                || s.to_str()
                    .is_some_and(fleet_core::win_fs::is_reserved_device_name)
        }
        _ => true,
    })
}

#[cfg(windows)]
fn checkout_key_spelling(path: &Path) -> CheckoutKey {
    use std::os::windows::ffi::OsStrExt as _;
    let raw: Vec<u16> = path.as_os_str().encode_wide().collect();
    let eq_ascii = |slice: &[u16], lit: &[u8]| {
        slice.len() == lit.len()
            && slice
                .iter()
                .zip(lit)
                .all(|(&u, &b)| u8::try_from(u).is_ok_and(|c| c.eq_ignore_ascii_case(&b)))
    };
    let verbatim = raw.len() >= 4 && eq_ascii(&raw[..4], br"\\?\");
    let mut out = if verbatim {
        if !is_safe_verbatim_wide(path, &raw) {
            raw
        } else if raw.len() >= 8 && eq_ascii(&raw[..8], br"\\?\UNC\") {
            [&[u16::from(b'\\'), u16::from(b'\\')][..], &raw[8..]].concat()
        } else {
            raw[4..].to_vec()
        }
    } else {
        let mut norm = raw;
        for u in &mut norm {
            if *u == u16::from(b'/') {
                *u = u16::from(b'\\');
            }
        }
        norm
    };
    let sep = u16::from(b'\\');
    let mut end = out.len();
    while end > 0 && out[end - 1] == sep {
        end -= 1;
    }
    let drv = end == 2
        && u8::try_from(out[0]).is_ok_and(|c| c.is_ascii_alphabetic())
        && out[1] == u16::from(b':');
    if end == 0 && out.first() == Some(&sep) {
        out.truncate(1);
    } else if drv && out.len() > 2 {
        out.truncate(3);
    } else {
        out.truncate(end);
    }
    let folded = fleet_core::win_fs::fold_utf16_ordinal(&out);
    CheckoutKey(CheckoutKeyInner::WindowsSpelling(folded))
}

pub(crate) fn checkout_key(path: &Path) -> CheckoutKey {
    #[cfg(windows)]
    {
        let mut cache = DriveCache::new(is_local_windows_drive);
        if windows_local_drive_letter(path).is_some_and(|d| cache.check(d))
            && let Ok(file) =
                fleet_core::win_fs::resolve_local_reparse_handle_with(path, &mut |d| cache.check(d))
            && let Ok(id) = handle_dir_id(&file)
            && matches!(id.0, WindowsAuthority::Local)
        {
            return CheckoutKey(CheckoutKeyInner::WindowsId(id));
        }
        checkout_key_spelling(path)
    }
    #[cfg(not(windows))]
    {
        CheckoutKey(CheckoutKeyInner::Path(path.to_path_buf()))
    }
}

#[cfg(windows)]
fn resolve_local_entry_with(
    path: &Path,
    cache: &mut DriveCache<impl FnMut(u8) -> bool>,
) -> std::io::Result<(PathBuf, WindowsDirId, bool)> {
    let mut meta_out = None;
    let canon = canonicalize_local_windows_sync(
        path,
        fleet_core::win_fs::resolve_local_reparse_handle_with,
        |file| {
            fleet_core::win_fs::ensure_handle_on_local_disk(&file)?;
            let id = handle_dir_id(&file)?;
            if !matches!(id.0, WindowsAuthority::Local) {
                return Err(std::io::ErrorKind::InvalidInput.into());
            }
            let is_file = file.metadata()?.is_file();
            meta_out = Some((id, is_file));
            fleet_core::win_fs::handle_final_path(&file)
        },
        |d| cache.check(d),
    )?;
    let (id, is_file) = meta_out.ok_or(std::io::ErrorKind::InvalidInput)?;
    Ok((canon, id, is_file))
}

#[cfg(windows)]
pub(crate) fn resolve_local_checkout_with_config(
    path: &Path,
    override_drive: Option<fn(u8) -> bool>,
) -> std::io::Result<(PathBuf, CheckoutKey, Vec<Vec<u8>>)> {
    let mut cache = DriveCache::new(override_drive.unwrap_or(is_local_windows_drive));
    let (canon, id, _) = resolve_local_entry_with(path, &mut cache)?;
    let cfgs = fleet_import::verify_windows_git_entry_with(&canon, false, &mut |d| cache.check(d))?;
    Ok((canon, CheckoutKey(CheckoutKeyInner::WindowsId(id)), cfgs))
}

#[cfg(windows)]
struct DriveCache<F> {
    check_fn: F,
    seen: [Option<bool>; 26],
}

#[cfg(windows)]
impl<F: FnMut(u8) -> bool> DriveCache<F> {
    fn new(check_fn: F) -> Self {
        Self {
            check_fn,
            seen: [None; 26],
        }
    }

    fn check(&mut self, drive: u8) -> bool {
        if !drive.is_ascii_alphabetic() {
            return false;
        }
        let idx = usize::from(drive.to_ascii_uppercase() - b'A');
        if let Some(cached) = self.seen[idx] {
            return cached;
        }
        let ok = (self.check_fn)(drive);
        self.seen[idx] = Some(ok);
        ok
    }
}

#[cfg(windows)]
fn windows_local_drive_letter(path: &Path) -> Option<u8> {
    use std::path::{Component, Prefix};
    if !path.is_absolute() {
        return None;
    }
    match path.components().next()? {
        Component::Prefix(p) => match p.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => Some(drive),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(windows)]
fn is_local_windows_path_with(path: &Path, is_local_drive: impl FnOnce(u8) -> bool) -> bool {
    windows_local_drive_letter(path).is_some_and(is_local_drive)
}

#[cfg(windows)]
fn is_local_windows_drive(drive: u8) -> bool {
    fleet_core::win_fs::ensure_fixed_local_drive_letter(drive).is_ok()
}

fn require_local_path_syntax(path: &Path, what: &str) -> ServiceResult<()> {
    #[cfg(windows)]
    fleet_core::check_local_path(path, true, true)
        .map_err(|e| ServiceError::invalid(e.to_string()))?;
    require_absolute(path, what)
}

#[cfg(windows)]
fn canonicalize_local_windows_sync<T>(
    path: &Path,
    precheck_fn: impl FnOnce(&Path, &mut dyn FnMut(u8) -> bool) -> std::io::Result<T>,
    canon_fn: impl FnOnce(T) -> std::io::Result<PathBuf>,
    is_local_drive: impl FnMut(u8) -> bool,
) -> std::io::Result<PathBuf> {
    let Some(in_drive) = windows_local_drive_letter(path) else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must be on a local drive",
        ));
    };
    let mut cache = DriveCache::new(is_local_drive);
    if !cache.check(in_drive) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must be on a local drive",
        ));
    }
    let resolved = precheck_fn(path, &mut |d| cache.check(d))?;
    let canon = canon_fn(resolved)?;
    let Some(out_drive) = windows_local_drive_letter(&canon) else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must resolve to a local drive",
        ));
    };
    if !cache.check(out_drive) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must resolve to a local drive",
        ));
    }
    Ok(canon)
}

#[cfg(all(windows, test))]
async fn canonicalize_path_with<Fut>(
    path: &Path,
    canon_fn: impl FnOnce(PathBuf) -> Fut,
    is_local_drive: impl Fn(u8) -> bool,
) -> std::io::Result<PathBuf>
where
    Fut: std::future::Future<Output = std::io::Result<PathBuf>>,
{
    let Some(in_drive) = windows_local_drive_letter(path) else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must be on a local drive",
        ));
    };
    let mut cache = DriveCache::new(is_local_drive);
    if !cache.check(in_drive) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must be on a local drive",
        ));
    }
    let canon = canon_fn(path.to_path_buf()).await?;
    let Some(out_drive) = windows_local_drive_letter(&canon) else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must resolve to a local drive",
        ));
    };
    if !cache.check(out_drive) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path must resolve to a local drive",
        ));
    }
    Ok(canon)
}

async fn canonicalize_candidate(candidate: PathBuf) -> std::io::Result<PathBuf> {
    canonicalize_path(&candidate).await
}

#[cfg(windows)]
async fn canonicalize_local_windows_async(
    path: &Path,
    is_local_drive: impl FnMut(u8) -> bool + Send + 'static,
) -> std::io::Result<PathBuf> {
    let owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        canonicalize_local_windows_sync(
            &owned,
            fleet_core::win_fs::resolve_local_reparse_handle_with,
            |file| fleet_core::win_fs::handle_final_path(&file),
            is_local_drive,
        )
    })
    .await
    .map_err(std::io::Error::other)?
}

#[cfg(windows)]
pub(crate) fn canonicalize_local_sync(p: &Path, fixed: bool) -> std::io::Result<PathBuf> {
    use fleet_core::win_fs::{self as w, ensure_local_drive_letter as el};
    let d = windows_local_drive_letter(p).and_then(|d| el(d).err());
    let nf = d.filter(|e| e.to_string() == "drive not mounted");
    nf.map_or(Ok(()), |_| Err(std::io::ErrorKind::NotFound))?;
    let mut ok = |d| (fixed && is_local_windows_drive(d)) || (!fixed && el(d).is_ok());
    w::handle_final_path(&w::resolve_local_reparse_handle_with(p, &mut ok)?)
}
#[cfg(windows)]
pub(crate) async fn canonicalize_any_local(p: PathBuf) -> std::io::Result<bool> {
    let r = tokio::task::spawn_blocking(move || canonicalize_local_sync(&p, false)).await;
    r.map_err(std::io::Error::other)?.map(|_| true)
}
pub(crate) async fn canonicalize_path(path: &Path) -> std::io::Result<PathBuf> {
    #[cfg(windows)]
    {
        canonicalize_local_windows_async(path, is_local_windows_drive).await
    }
    #[cfg(not(windows))]
    {
        tokio::fs::canonicalize(path).await
    }
}

async fn prepare_on(
    git: &GitRunner,
    source: ProjectSource,
    dirs: [&Path; 2],
) -> ServiceResult<Prepared> {
    prepare_checked(git, source, dirs, canonicalize_candidate).await
}

#[cfg(all(windows, test))]
async fn prepare_with<Fut>(
    source: ProjectSource,
    dirs: [&Path; 2],
    canon_fn: impl Fn(PathBuf) -> Fut,
    is_local_drive: impl Fn(u8) -> bool,
) -> ServiceResult<Prepared>
where
    Fut: std::future::Future<Output = std::io::Result<PathBuf>>,
{
    let (canon_ref, drive_ref, g) = (&canon_fn, &is_local_drive, tests::test_git());
    prepare_checked(&g, source, dirs, |p| async move {
        canonicalize_path_with(&p, canon_ref, drive_ref).await
    })
    .await
}

async fn prepare_checked<Fut>(
    git: &fleet_git::GitRunner,
    source: ProjectSource,
    dirs: [&Path; 2],
    canon_fn: impl Fn(PathBuf) -> Fut,
) -> ServiceResult<Prepared>
where
    Fut: std::future::Future<Output = std::io::Result<PathBuf>>,
{
    match source {
        ProjectSource::Local { path } => {
            require_local_path_syntax(&path, "source path")?;
            #[cfg(windows)]
            fleet_git::check_win_path_components(&path)
                .map_err(|e| ServiceError::invalid(e.to_string()))?;
            let canon = canon_fn(path.clone()).await.map_err(|e| {
                ServiceError::invalid(format!("source path {}: {e}", path.display()))
            })?;
            Inner::refuse_fleet_dirs(&canon, dirs).await?;
            let git_path = git_path_for_on(git, &canon).await.map_err(|e| {
                #[cfg(windows)]
                if let Some(msg) = fleet_import::windows_checkout_refusal(&e) {
                    return windows_refusal_with_path("source path ", &path, msg);
                }
                ServiceError::invalid(format!("source path {}: {e}", path.display()))
            })?;
            let clone_source = git_path
                .to_str()
                .ok_or_else(|| ServiceError::invalid("source path is not valid UTF-8"))?
                .to_owned();
            Inner::check_candidates(git, &git_path, true, dirs, &canon_fn).await?;
            let is_dir = tokio::fs::metadata(&canon).await.is_ok_and(|m| m.is_dir());
            if !is_dir || !looks_like_git_repo(&canon).await {
                return Err(ServiceError::invalid(format!(
                    "{} is not a git repository",
                    canon.display()
                )));
            }
            let default_name = git_path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .map(|n| n.strip_suffix(".git").map_or(n.clone(), str::to_owned))
                .filter(|n| !n.is_empty())
                .map_or_else(|| CompactString::from("project"), CompactString::from);
            Ok(Prepared {
                clone_source,
                source: ProjectSource::Local { path: canon },
                default_name,
                seeding: Seeding::Off,
                adopt_seed: true,
            })
        }
        ProjectSource::Remote { url } => {
            #[cfg(windows)]
            if url
                .trim_start()
                .get(..7)
                .is_some_and(|p| p.eq_ignore_ascii_case("file://"))
                && url.ends_with(char::is_whitespace)
            {
                return Err(ServiceError::invalid("invalid repository URL"));
            }
            let url = url.trim().to_owned();
            if url.is_empty() || url.starts_with('-') || url.chars().any(char::is_control) {
                return Err(ServiceError::invalid("invalid repository URL"));
            }
            Inner::validate_source_url_on_with(git, &url, dirs, &canon_fn).await?;
            // The name and the slug show everywhere: they come from the path only.
            let named = if url.contains("://") {
                url.split(['?', '#']).next().unwrap_or(&url)
            } else {
                &url
            };
            let default_name = fleet_git::error::redact(named)
                .trim_end_matches('/')
                .rsplit(['/', ':'])
                .next()
                .map(|n| n.strip_suffix(".git").unwrap_or(n))
                .filter(|n| !n.is_empty())
                .map_or_else(|| CompactString::from("project"), CompactString::from);
            Ok(Prepared {
                clone_source: url.clone(),
                source: ProjectSource::Remote { url },
                default_name,
                seeding: Seeding::Off,
                adopt_seed: true,
            })
        }
    }
}

/// Refuses a relative path: it would be resolved against the daemon's working
/// directory, not the caller's. Clients resolve paths before sending. The text
/// does not repeat the path: it can be an address without its scheme.
pub(crate) fn require_absolute(path: &Path, what: &str) -> ServiceResult<()> {
    if path.is_absolute() {
        Ok(())
    } else {
        Err(ServiceError::invalid(format!(
            "the {what} is relative; send an absolute path (the daemon's working directory is not yours)"
        )))
    }
}

/// A work tree (`.git` entry) or a bare repository (`HEAD` + `objects/`).
async fn looks_like_git_repo(dir: &Path) -> bool {
    if tokio::fs::symlink_metadata(dir.join(".git")).await.is_ok() {
        return true;
    }
    tokio::fs::symlink_metadata(dir.join("HEAD")).await.is_ok()
        && tokio::fs::metadata(dir.join("objects"))
            .await
            .is_ok_and(|m| m.is_dir())
}

fn clone_error(e: &GitError) -> ServiceError {
    match e {
        GitError::Failed { stderr, .. } => {
            ServiceError::invalid(format!("could not clone the repository: {}", stderr.trim()))
        }
        GitError::Timeout { .. } => ServiceError::new(ErrorCode::Timeout, e.to_string()),
        GitError::InvalidInput(m) => ServiceError::invalid(m.clone()),
        other => ServiceError::internal(format!("could not clone the repository: {other}")),
    }
}

/// The seed was no help and the URL failed too: the error says both.
fn after_seed(note: &str, mut error: ServiceError) -> ServiceError {
    error.message = format!("{note} That failed, too: {}", error.message);
    error
}

/// A project row, as stored.
fn project_row(
    id: ProjectId,
    slug: Slug,
    name: &CompactString,
    source: &ProjectSource,
    mirror_path: &Path,
    default_branch: CompactString,
    state: ProjectState,
) -> Project {
    Project {
        rank: None,
        id,
        slug,
        name: name.clone(),
        source: source.clone(),
        mirror_path: mirror_path.to_owned(),
        default_branch,
        local_repo: match source {
            ProjectSource::Local { path } => Some(path.clone()),
            ProjectSource::Remote { .. } => None,
        },
        state,
        created_at: Timestamp::now(),
        reuse: WorktreeReuse::default(),
    }
}

/// The slug to try on attempt `attempt`: the name's own first, then ones with
/// a random suffix (a concurrent add may have taken it), else a generated one.
fn attempt_slug(preferred: Option<&Slug>, attempt: usize) -> Slug {
    match (preferred, attempt) {
        (Some(s), 0) => s.clone(),
        (Some(s), _) => suffixed(s),
        (None, _) => Slug::generate(),
    }
}

fn slug_exhausted() -> ServiceError {
    ServiceError::conflict("could not find a free project slug; retry")
}

/// A project takes worktrees (and a new local repository) only once its
/// mirror exists.
pub(crate) fn require_ready(project: &Project) -> ServiceResult<()> {
    match &project.state {
        ProjectState::Ready => Ok(()),
        ProjectState::Preparing { .. } => Err(ServiceError::conflict(format!(
            "project {} is still being prepared; wait for it to finish",
            project.slug
        ))),
        ProjectState::Failed { reason } => Err(ServiceError::conflict(format!(
            "project {} could not be prepared ({reason}); retry it or remove it",
            project.slug
        ))),
        ProjectState::Unknown => Err(ServiceError::conflict(format!(
            "project {} is in a state this version does not know",
            project.slug
        ))),
    }
}

/// Lower-cases and collapses everything but `[a-z0-9]` into single dashes.
pub(crate) fn slug_from_name(name: &str) -> Option<Slug> {
    let mut s = String::with_capacity(name.len());
    for c in name.chars().flat_map(char::to_lowercase) {
        if c.is_ascii_alphanumeric() {
            s.push(c);
        } else if !s.is_empty() && !s.ends_with('-') {
            s.push('-');
        }
    }
    s.truncate(64);
    Slug::parse(s.trim_end_matches('-'))
}

/// `<base>-<4 random chars>`, within the slug length limit.
pub(crate) fn suffixed(base: &Slug) -> Slug {
    let generated = Slug::generate();
    let g = generated.as_str();
    let suffix = &g[g.len().saturating_sub(4)..];
    let stem = base.as_str();
    let stem = stem[..stem.len().min(59)].trim_end_matches('-');
    Slug::parse(&format!("{stem}-{suffix}")).unwrap_or(generated)
}

async fn remove_dir_blocking(path: &Path) {
    let path: PathBuf = path.to_owned();
    let result = tokio::task::spawn_blocking(move || match std::fs::remove_dir_all(&path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err((path, e)),
        _ => Ok(()),
    })
    .await;
    match result {
        Ok(Err((path, e))) => {
            tracing::warn!(path = %path.display(), error = %e, "could not remove directory");
        }
        Err(e) => tracing::warn!(error = %e, "directory removal task failed"),
        Ok(Ok(())) => {}
    }
}

// ---- periodic fetch -----------------------------------------------------------

async fn fetch_loop(inner: Arc<Inner>) {
    let interval = inner
        .deps
        .config
        .fetch_interval
        .max(Duration::from_millis(10));
    // First fetch of every existing project, from its persisted freshness.
    match load_freshness(&inner).await {
        Ok(projects) => {
            let now = Timestamp::now();
            for (id, last_ok) in projects {
                inner
                    .fetches
                    .schedule(id, Instant::now() + first_fetch_in(last_ok, now, interval));
            }
        }
        Err(e) => tracing::error!(error = %e, "could not load projects for fetch scheduling"),
    }
    let permits = Arc::new(Semaphore::new(FETCH_CONCURRENCY));
    loop {
        let (due, next) = inner.fetches.take_due(Instant::now());
        for id in due {
            let permit = tokio::select! {
                () = inner.deps.shutdown.cancelled() => return,
                p = Arc::clone(&permits).acquire_owned() => match p {
                    Ok(p) => p,
                    Err(_) => return,
                },
            };
            let inner = Arc::clone(&inner);
            tokio::spawn(async move {
                fetch_one(&inner, id).await;
                drop(permit);
            });
        }
        let sleep_until = next.unwrap_or_else(|| Instant::now() + Duration::from_hours(1));
        tokio::select! {
            () = inner.deps.shutdown.cancelled() => return,
            () = inner.fetches.wake.notified() => {}
            () = tokio::time::sleep_until(sleep_until) => {}
        }
    }
}

/// Every project with the time of its last successful fetch, if recorded.
async fn load_freshness(inner: &Inner) -> Result<Vec<(ProjectId, Option<Timestamp>)>, StoreError> {
    inner
        .deps
        .store
        .read(|conn| {
            let mut out = Vec::new();
            let mut cursor = None;
            loop {
                let page = projects::list(
                    conn,
                    &Page {
                        after: cursor.take(),
                        limit: MAX_PAGE_LIMIT,
                    },
                )?;
                // A mirror that is not made yet has nothing to fetch.
                for p in page.rows.iter().filter(|p| p.is_ready()) {
                    let last_ok = fleet_store::kv::get(conn, &fetch_key(p.id))?
                        .and_then(|v| serde_json::from_slice::<FetchRecord>(&v).ok())
                        .map(|r| r.last_ok);
                    out.push((p.id, last_ok));
                }
                match page.next {
                    Some(c) => cursor = Some(c),
                    None => break,
                }
            }
            Ok(out)
        })
        .await
}

async fn fetch_one(inner: &Inner, id: ProjectId) {
    let _serial = inner.locks.lock(update_lock_key(id)).await;
    let mirror_path = inner.deps.paths.mirror(id);
    let result = tokio::select! {
        () = inner.deps.shutdown.cancelled() => return,
        r = mirror::fetch(&inner.deps.git, &mirror_path, Priority::Background) => r,
    };
    let failures = inner
        .fetches
        .finish(id, result.is_ok(), inner.deps.config.fetch_interval);
    if result.is_ok()
        && let Some(cmd) = fetch_record_cmd(id, Timestamp::now())
        && let Err(e) = inner.deps.store.write(cmd).await
    {
        tracing::warn!(project = %id, error = %e, "could not persist fetch freshness");
    }
    match result {
        Ok(()) => tracing::debug!(project = %id, "mirror fetched"),
        Err(e) if failures <= 1 => {
            tracing::warn!(project = %id, error = %e, "mirror fetch failed; backing off");
        }
        Err(e) => tracing::debug!(project = %id, failures, error = %e, "mirror fetch failed again"),
    }
}

/// Policy paths are literal top-level entries; a trailing slash denotes a directory.
pub(crate) fn validate_reuse(reuse: &WorktreeReuse) -> ServiceResult<()> {
    reuse.validate().map_err(ServiceError::invalid)?;
    for path in &reuse.keep {
        let root = path.trim_end_matches('/');
        if root == "." || root.contains('/') {
            return Err(ServiceError::invalid(format!(
                "bad reuse keep path {path:?}: only top-level paths are kept"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[cfg(windows)]
    pub(super) fn test_git() -> GitRunner {
        GitRunner::new(fleet_git::RunnerConfig::default())
    }
    #[cfg(windows)]
    async fn stored_git_path(p: &Path) -> std::io::Result<PathBuf> {
        stored_git_path_on(&test_git(), p).await
    }
    #[cfg(windows)]
    async fn git_path_for(c: &Path) -> std::io::Result<PathBuf> {
        git_path_for_on(&test_git(), c).await
    }
    #[cfg(windows)]
    async fn prepare(s: ProjectSource, d: [&Path; 2]) -> ServiceResult<Prepared> {
        prepare_on(&test_git(), s, d).await
    }
    #[cfg(windows)]
    impl Inner {
        async fn validate_source_url(u: &str, d: [&Path; 2]) -> ServiceResult<()> {
            Self::validate_source_url_on(&test_git(), u, d).await
        }
        async fn validate_source_url_against_with<F: Future<Output = std::io::Result<PathBuf>>>(
            u: &str,
            d: [&Path; 2],
            f: impl Fn(PathBuf) -> F,
        ) -> ServiceResult<()> {
            Self::validate_source_url_on_with(&test_git(), u, d, f).await
        }
    }

    #[test]
    fn source_url_syntax_accepts_ssh_aliases_and_refuses_paths_and_credentials() {
        for url in [
            "host:repo.git",
            "git@host:repo.git",
            "ssh://git@host/repo.git",
            "https://host/repo.git",
            "file:///repo.git",
        ] {
            assert!(validate_source_syntax(url).is_ok(), "{url}");
        }
        for url in [
            "/x/a@b:c",
            "./a@b:c",
            "dir/repo://local",
            "https:///host/repo.git",
            "ssh:///git@host/repo.git",
        ] {
            assert!(validate_source_syntax(url).is_err(), "accepted {url}");
        }
    }

    // Windows refuses such an address at the add.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_default_name_holds_no_key() {
        let git = GitRunner::new(fleet_git::RunnerConfig::default());
        let home = Path::new("/nonexistent");
        for (url, name) in [
            ("https://h/o/r.git?t=made/up-key", "r"),
            ("https://h/o/r.git#made-up-key", "r"),
            ("https://made-up-key@h", "***@h"),
            ("host:o/c#", "c#"),
        ] {
            let source = ProjectSource::Remote { url: url.into() };
            let made = prepare_on(&git, source, [home, home]).await;
            assert_eq!(made.unwrap().default_name, name);
        }
    }

    #[test]
    fn source_url_syntax_refuses_credentials_without_echoing_them() {
        for url in [
            "https://name:placeholder@host/repo.git",
            "https://ghp_placeholder@host/repo.git",
            "ssh://git:placeholder@host/repo.git",
            "https://host/repo.git?access_token=placeholder",
            "https:///name:placeholder@host/repo.git",
            "https:////name:placeholder@host/repo.git",
            "HTTPS:///placeholder@host/repo.git",
            "ssh:///git:placeholder@host/repo.git",
        ] {
            let error = validate_source_syntax(url).expect_err("credentials must be refused");
            assert!(!error.message.contains("placeholder"));
        }
    }

    #[test]
    fn source_url_syntax_refuses_remote_helper_wrappers() {
        for url in [
            "https::https://name:placeholder@host/repo.git",
            "https::https://host/repo.git?access_token=placeholder",
            "https::https://host/repo.git#placeholder",
            "https::https::https://placeholder@host/repo.git",
            "file::/repo.git",
            "https::https://host/repo.git",
        ] {
            let error = validate_source_syntax(url).expect_err("helpers must be refused");
            assert!(!error.message.contains("placeholder"));
        }
    }

    #[test]
    fn slugs_from_names() {
        let s = |n| slug_from_name(n).map(|s| s.to_string());
        assert_eq!(s("My Repo_v2"), Some("my-repo-v2".into()));
        assert_eq!(s("--Hello  World--"), Some("hello-world".into()));
        assert_eq!(s("日本語"), None);
        assert_eq!(s(""), None);
        assert_eq!(s(&"a".repeat(100)).map(|s| s.len()), Some(64));
    }

    #[test]
    fn first_fetch_follows_persisted_freshness() {
        let now = Timestamp(10_000_000_000);
        let ago = |d: Duration| Timestamp(now.as_millis() - i64::try_from(d.as_millis()).unwrap());
        let interval = Duration::from_mins(10);
        // Fetched 9 minutes ago: due in about a minute, not an interval.
        for _ in 0..50 {
            let d = first_fetch_in(Some(ago(Duration::from_mins(9))), now, interval);
            assert!(
                d <= Duration::from_secs(66) && d >= Duration::from_secs(54),
                "{d:?}"
            );
        }
        // Overdue: soon, within the spread window.
        for _ in 0..50 {
            let d = first_fetch_in(Some(ago(Duration::from_hours(5))), now, interval);
            assert!(d <= OVERDUE_SPREAD, "{d:?}");
        }
        // Unknown: anywhere in the interval.
        for _ in 0..50 {
            assert!(first_fetch_in(None, now, interval) <= interval);
        }
    }

    #[test]
    fn suffix_keeps_slug_valid() {
        let base = Slug::parse(&"a".repeat(64)).unwrap();
        let s = suffixed(&base);
        assert!(s.as_str().len() <= 64);
        assert!(Slug::parse(s.as_str()).is_some());
        assert_ne!(s, base);
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let i = Duration::from_mins(10);
        assert_eq!(backoff(i, 0), i);
        assert_eq!(backoff(i, 1), Duration::from_mins(20));
        assert_eq!(backoff(i, 2), Duration::from_mins(40));
        assert_eq!(backoff(i, 6), MAX_BACKOFF);
        assert_eq!(backoff(Duration::from_hours(3), 4), Duration::from_hours(3));
    }

    #[tokio::test(start_paused = true)]
    async fn due_projects_are_taken_once_and_rescheduled() {
        let f = Fetches::default();
        let (a, b) = (ProjectId::new(), ProjectId::new());
        let now = Instant::now();
        f.schedule(a, now);
        f.schedule(b, now + Duration::from_secs(30));
        let (due, next) = f.take_due(now);
        assert_eq!(due, vec![a]);
        assert_eq!(next, Some(now + Duration::from_secs(30)));
        assert!(f.take_due(now).0.is_empty(), "running projects are not due");
        assert_eq!(f.finish(a, false, Duration::from_secs(60)), 1);
        assert_eq!(f.finish(a, true, Duration::from_secs(60)), 0);
        f.forget(a);
        assert_eq!(f.finish(a, true, Duration::from_secs(60)), 0);
    }

    #[test]
    fn unix_local_file_url_rejects_localhost_authority() {
        assert_eq!(
            parse_local_file_url_for("file:///tmp/repo", false).unwrap(),
            PathBuf::from("/tmp/repo")
        );
        for bad in [
            "file://localhost/tmp/repo",
            "FILE://LOCALHOST/tmp/repo",
            "file:///tmp/a%20b",
            "file://server/share/repo",
            "file://relative/repo",
        ] {
            assert!(parse_local_file_url_for(bad, false).is_err(), "{bad}");
        }
        #[cfg(not(windows))]
        assert!(parse_local_file_url("file://localhost/tmp/repo").is_err());
    }

    #[test]
    fn unix_file_colon_scp_remote_is_accepted_without_windows_guard() {
        assert!(validate_source_syntax_for("file:team/repo.git", false).is_ok());
        assert_eq!(
            remote_source_path_for("file:team/repo.git", false).unwrap(),
            None
        );
        assert!(validate_source_syntax_for("file:C:/r", true).is_err());
        assert!(remote_source_path_for("file:C:/r", true).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn unix_file_colon_scp_remote_entry_points_accept_alias() {
        let url = "file:team/repo.git";
        assert!(validate_source_syntax(url).is_ok());
        assert_eq!(remote_source_path(url).unwrap(), None);
        assert!(
            check_stored_source(&ProjectSource::Remote {
                url: url.to_owned(),
            })
            .is_ok()
        );
    }

    #[cfg(windows)]
    fn flip_drive_case(path: &Path) -> PathBuf {
        let mut s = path.to_string_lossy().into_owned();
        if let Some(first) = s.as_bytes().first().copied()
            && first.is_ascii_alphabetic()
            && s.as_bytes().get(1) == Some(&b':')
        {
            let flipped = if first.is_ascii_uppercase() {
                first.to_ascii_lowercase()
            } else {
                first.to_ascii_uppercase()
            };
            s.replace_range(0..1, &(flipped as char).to_string());
        }
        PathBuf::from(s)
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn refuse_fleet_dirs_is_case_insensitive_and_handles_missing_home() {
        let tmp = tempfile::tempdir().unwrap();
        let root = git_path_for(&canonicalize_path(tmp.path()).await.unwrap())
            .await
            .unwrap();
        let (home, run) = (root.join("FleetHome"), root.join(r"FleetHome\RunDir"));
        std::fs::create_dir_all(&home).unwrap();
        let flipped_home = flip_drive_case(&home).join(r"mirrors\repo");
        let miss = root.join("MissingFleetHome");
        let miss_dotdot = home.join(r"..\MissingFleetHome");
        let flipped_miss = flip_drive_case(&miss).join("sub");
        assert!(
            Inner::refuse_fleet_dirs(&flipped_home, [home.as_path(), run.as_path()])
                .await
                .is_err()
        );
        assert!(
            Inner::refuse_fleet_dirs(&flipped_miss, [miss.as_path(), run.as_path()])
                .await
                .is_err()
        );
        assert!(
            Inner::refuse_fleet_dirs(&flipped_miss, [miss_dotdot.as_path(), run.as_path()])
                .await
                .is_err()
        );
        assert!(
            Inner::refuse_fleet_dirs(
                &root.join(r"FleetHomeOther\repo"),
                [home.as_path(), run.as_path()]
            )
            .await
            .is_ok()
        );
        // Host-independent case folding for directory segments via injected identity lookup.
        let loc = |fid| Some((WindowsAuthority::Local, (1u64, fid)));
        let ci_lookup = |p: &Path| {
            let low = p.to_string_lossy().to_ascii_lowercase();
            match low.as_str() {
                r"c:\root" => Ok(loc(1)),
                r"c:\root\fleethome" => Ok(loc(2)),
                r"c:\root\fleethome\mirrors\repo" => Ok(loc(3)),
                _ => Ok(None),
            }
        };
        assert!(windows_path_within_dir_with(
            Path::new(r"C:\ROOT\FLEETHOME\MIRRORS\repo"),
            Path::new(r"C:\root\FleetHome"),
            ci_lookup,
        ));
        assert!(windows_path_within_dir_with(
            Path::new(r"c:\root\missingfleethome\sub"),
            Path::new(r"C:\root\MissingFleetHome"),
            ci_lookup,
        ));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_canonicalize_and_local_file_urls_enforce_host_rules() {
        let tmp = tempfile::tempdir().unwrap();
        let root = git_path_for(&canonicalize_path(tmp.path()).await.unwrap())
            .await
            .unwrap();
        let home = root.join("FleetHome");
        let run = home.join("RunDir");
        let repo = root.join("ExternalRepo");
        let inside = home.join("InsideRepo");
        std::fs::create_dir_all(&inside).unwrap();
        std::fs::create_dir_all(&repo).unwrap();

        let canon_repo = canonicalize_path(&repo).await.unwrap();
        assert!(
            canon_repo.to_string_lossy().starts_with(r"\\?\"),
            "verbatim prefix retained: {}",
            canon_repo.display()
        );
        let git_repo = git_path_for(&canon_repo).await.unwrap();
        assert!(
            !git_repo.to_string_lossy().starts_with(r"\\?\"),
            "ordinary git spelling: {}",
            git_repo.display()
        );
        assert_eq!(
            path_stable_id(&canon_repo).unwrap(),
            path_stable_id(&git_repo).unwrap()
        );
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        let dirs = [home.as_path(), run.as_path()];
        let prep = prepare(ProjectSource::Local { path: repo }, dirs)
            .await
            .unwrap();
        assert_eq!(prep.source, ProjectSource::Local { path: canon_repo });
        assert_eq!(prep.clone_source, git_repo.to_str().unwrap());

        let repo_slash = git_repo.to_string_lossy().replace('\\', "/");
        let git_inside = git_path_for(&canonicalize_path(&inside).await.unwrap())
            .await
            .unwrap();
        let inside_slash = flip_drive_case(&git_inside)
            .to_string_lossy()
            .replace('\\', "/");

        for ok_url in [
            format!("file:///{repo_slash}"),
            format!("file://localhost/{repo_slash}"),
            "https://host/repo.git".to_owned(),
        ] {
            assert!(
                Inner::validate_source_url(&ok_url, dirs).await.is_ok(),
                "{ok_url}"
            );
        }

        for bad_url in [
            format!("file:///{inside_slash}"),
            "file:///tmp/posix-repo".to_owned(),
            format!("file:///{repo_slash}%20encoded"),
            "file://server/".to_owned(),
            "file://server/share/../escape".to_owned(),
            "file:////./pipe/x".to_owned(),
            "file://localhost//server/share".to_owned(),
        ] {
            assert!(
                Inner::validate_source_url(&bad_url, dirs).await.is_err(),
                "{bad_url}"
            );
        }
        let url = format!("file:///{repo_slash} ");
        assert!(prepare(ProjectSource::Remote { url }, dirs).await.is_err());
        let ue = parse_local_file_url_for("file:///C:/sec:tok/r", true).unwrap_err();
        assert!(!ue.message.contains("sec") && !ue.message.starts_with("invalid arg"));

        for bad_syntax in ["C:repo.git", r"C:\repo.git", "C:/repo.git"] {
            assert!(
                validate_source_syntax(bad_syntax).is_err(),
                "accepted {bad_syntax}"
            );
        }

        assert_eq!(
            fleet_core::file_uri::parse_unencoded_local_file_url("file://server/share/repo"),
            Some(PathBuf::from(r"\\server\share\repo"))
        );
        let is_local = mock_local_drive;
        assert!(!is_local_windows_path_with(Path::new(r"Z:\repo"), is_local));
        assert!(!is_local_windows_path_with(
            Path::new(r"\\?\Z:\repo"),
            is_local
        ));
        assert!(is_local_windows_path_with(Path::new(r"C:\repo"), is_local));
        assert!(is_local_windows_path_with(
            &git_repo,
            is_local_windows_drive
        ));
        let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        for url in [
            "file://evil.example/share/repo",
            "file://localhost/c$/repo",
            "file:///Z:/repo",
            "file://localhost/Z:/repo",
        ] {
            let hit = Arc::clone(&called);
            let res =
                Inner::validate_source_url_against_with(url, dirs, move |p| {
                    let h = Arc::clone(&hit);
                    async move {
                        canonicalize_path_with(&p, move |_| mark_unexpected(&h), is_local).await
                    }
                })
                .await;
            assert!(res.is_err() && !called.load(std::sync::atomic::Ordering::Acquire));
            let hit = Arc::clone(&called);
            let prep = prepare_with(
                ProjectSource::Remote { url: url.into() },
                dirs,
                move |_| mark_unexpected(&hit),
                is_local,
            )
            .await;
            assert!(
                prep.is_err() && !called.load(std::sync::atomic::Ordering::Acquire),
                "{url}"
            );
        }
        let remote = ProjectSource::Remote {
            url: "https://example.invalid/r.git".into(),
        };
        for unc in [
            r"\\evil.example\share\repo",
            r"\\?\UNC\evil.example\share\repo",
            "//evil.example/share/repo",
            r"\\.\pipe\repo",
            r"Z:\repo",
            r"\\?\Z:\repo",
        ] {
            let p = PathBuf::from(unc);
            let hit = Arc::clone(&called);
            let prep = prepare_with(
                ProjectSource::Local { path: p.clone() },
                dirs,
                move |_| mark_unexpected(&hit),
                is_local,
            )
            .await;
            let hit = Arc::clone(&called);
            let sd = Inner::resolve_seed_against_with(
                &remote,
                Some(&p),
                dirs,
                move |_| mark_unexpected(&hit),
                is_local,
            )
            .await;
            let hit = Arc::clone(&called);
            let cn = canonicalize_path_with(&p, move |_| mark_unexpected(&hit), is_local)
                .await
                .unwrap_err()
                .kind();
            assert!(
                prep.is_err()
                    && sd.is_err()
                    && cn == std::io::ErrorKind::InvalidInput
                    && !called.load(std::sync::atomic::Ordering::Acquire),
                "{unc}"
            );
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_verbatim_dot_dir_retains_identity_and_fails_closed_for_git() {
        struct RemoveVerbatim(PathBuf);
        impl Drop for RemoveVerbatim {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir(&self.0);
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let root_canon = canonicalize_path(tmp.path()).await.unwrap();
        let plain = root_canon.join("dot");
        let dot = PathBuf::from(format!(r"{}\dot.", root_canon.display()));
        std::fs::create_dir(&plain).unwrap();
        std::fs::create_dir(&dot).unwrap();
        let _cleanup = RemoveVerbatim(dot.clone());

        let canon_dot = canonicalize_path(&dot).await.unwrap();
        assert!(canon_dot.to_string_lossy().starts_with(r"\\?\"));
        assert_ne!(
            path_stable_id(&canon_dot).unwrap(),
            path_stable_id(&plain).unwrap()
        );
        let err = git_path_for(&canon_dot).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        let git_plain = git_path_for(&plain).await.unwrap();
        assert_eq!(
            path_stable_id(&git_plain).unwrap(),
            path_stable_id(&plain).unwrap()
        );

        let remote = ProjectSource::Remote {
            url: "https://example.invalid/repo.git".to_owned(),
        };
        let home = root_canon.join("FleetHome");
        let run = home.join("RunDir");
        std::fs::create_dir_all(&run).unwrap();
        let dirs = [home.as_path(), run.as_path()];
        assert!(
            Inner::resolve_seed_against(&remote, Some(&run), dirs)
                .await
                .is_err()
        );
        let (bad, unc) = (root_canon.join("b"), root_canon.join("u"));
        std::fs::create_dir_all(bad.join(".git")).unwrap();
        std::fs::write(bad.join(".git/config"), "[core]\nworktree = x\n").unwrap();
        std::fs::create_dir_all(&unc).unwrap();
        std::fs::write(unc.join(".git"), "gitdir: \\\\s\\sh\\r\n").unwrap();
        let r = |p| Inner::resolve_seed_against(&remote, Some(p), dirs);
        for (s, w) in [
            (&dot, "ends with a dot or space"),
            (&bad, fleet_import::WINDOWS_GIT_CONFIG_ERROR),
            (&unc, "local drive"),
        ] {
            let e = r(s).await.unwrap_err();
            assert!(e.code == ErrorCode::InvalidRequest && e.message.contains(w));
        }
        let no = root_canon.join("n");
        let (u, m) = (r(&plain).await, r(&no).await);
        assert!(matches!(u, Ok(Seeding::Use(_))) && matches!(m, Ok(Seeding::Missing(_))));
        let f = Inner::try_seed_with(
            &bad,
            |d| async move { stored_git_path(&d).await },
            |_| async { panic!() },
            || async {},
        )
        .await;
        assert!(matches!(f, SeedTry::Refused(_)));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_common_dir_identity_distinguishes_case_sensitive_siblings() {
        let tmp = tempfile::tempdir().unwrap();
        let dir_a = tmp.path().join("RepoA");
        let dir_b = tmp.path().join("RepoB");
        std::fs::create_dir(&dir_a).unwrap();
        std::fs::create_dir(&dir_b).unwrap();
        let dir_a_flipped = flip_drive_case(&dir_a);
        assert!(same_windows_dir(dir_a.clone(), dir_a_flipped).await);
        assert!(!same_windows_dir(dir_a, dir_b).await);

        let loc = |fid| (WindowsAuthority::Local, (1u64, fid));
        let unc = |h: &str, fid| (WindowsAuthority::Unc(h.to_owned()), (1u64, fid));
        assert_eq!(
            windows_authority_from_final(Path::new(r"\\?\UNC\SrvA\s\r")).unwrap(),
            windows_authority_from_final(Path::new(r"\\?\UNC\srva\s\r")).unwrap()
        );
        assert!(windows_authority_from_final(Path::new(r"\\.\pipe\x")).is_err());
        let lookup = |p: &Path| match p.to_str() {
            Some(r"C:\cs\Repo\.git" | r"C:\cs\REPO\.git") => Ok(loc(100)),
            Some(r"C:\cs\repo\.git") => Ok(loc(200)),
            Some(r"\\srv-a\s\r\.git") => Ok(unc("srv-a", 100)),
            Some(r"\\srv-b\s\r\.git") => Ok(unc("srv-b", 100)),
            _ => Err(std::io::Error::from(std::io::ErrorKind::NotFound)),
        };
        assert!(!same_windows_dir_with(
            Path::new(r"C:\cs\Repo\.git"),
            Path::new(r"C:\cs\repo\.git"),
            lookup,
        ));
        assert!(same_windows_dir_with(
            Path::new(r"C:\cs\Repo\.git"),
            Path::new(r"C:\cs\REPO\.git"),
            lookup,
        ));
        for (a, b) in [
            (r"C:\cs\Repo\.git", r"\\srv-a\s\r\.git"),
            (r"\\srv-a\s\r\.git", r"\\srv-b\s\r\.git"),
        ] {
            assert!(!same_windows_dir_with(Path::new(a), Path::new(b), lookup));
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_refuse_dirs_distinguishes_case_sensitive_siblings() {
        let loc = |fid| Some((WindowsAuthority::Local, (1u64, fid)));
        let unc = |h: &str, fid| Some((WindowsAuthority::Unc(h.to_owned()), (1u64, fid)));
        let lookup = |p: &Path| match p.to_str() {
            Some(r"C:\cs") => Ok(loc(10)),
            Some(r"C:\cs\FleetHome") => Ok(loc(100)),
            Some(r"C:\cs\fleethome") => Ok(loc(200)),
            Some(r"C:\cs\fleethome\repo") => Ok(loc(300)),
            Some(r"C:\cs\missinghome\repo") => Ok(loc(400)),
            Some(r"C:\cs\DeniedHome\sub" | r"C:\cs\NoDos\sub") => Ok(loc(500)),
            Some(r"C:\cs\DeniedHome") => Err(std::io::ErrorKind::PermissionDenied.into()),
            Some(r"C:\cs\NoDos") => Err(std::io::ErrorKind::NotFound.into()),
            Some(r"\\localhost\c$\F\r" | r"\\?\UNC\srv\s\r" | r"Z:\mapped\r") => Ok(unc("srv", 9)),
            _ => Ok(None),
        };
        assert!(!windows_path_within_dir_with(
            Path::new(r"C:\cs\fleethome\repo"),
            Path::new(r"C:\cs\FleetHome"),
            lookup,
        ));
        assert!(windows_path_within_dir_with(
            Path::new(r"C:\cs\FleetHome\sub"),
            Path::new(r"C:\cs\FleetHome"),
            lookup,
        ));
        assert!(!windows_path_within_dir_with(
            Path::new(r"C:\cs\missinghome\repo"),
            Path::new(r"C:\cs\MissingHome"),
            lookup,
        ));
        assert!(windows_path_within_dir_with(
            Path::new(r"C:\cs\missinghome\new_sub"),
            Path::new(r"C:\cs\MissingHome"),
            lookup,
        ));
        assert!(windows_path_within_dir_with(
            Path::new(r"C:\cs\DeniedHome\sub"),
            Path::new(r"C:\cs\DeniedHome"),
            lookup,
        ));
        let has = |ca, dr| windows_path_within_dir_with(Path::new(ca), Path::new(dr), lookup);
        let (home, miss) = (r"C:\cs\FleetHome", r"C:\cs\MissingHome");
        assert!(has(r"C:\cs\NoDos\sub", r"C:\cs\NoDos") && has(r"C:\cs\NoDos\sub", home));
        assert!(has(r"C:\cs\NoDos\new", miss) && has(r"Z:\mapped\r", home));
        assert!(has(r"\\localhost\c$\F\r", home) && has(r"\\?\UNC\srv\s\r", miss));
        let tmp = tempfile::tempdir().unwrap();
        let err = lookup_dir_id_with(tmp.path(), |_| Err(std::io::ErrorKind::NotFound.into()));
        assert_eq!(err.unwrap_err().kind(), std::io::ErrorKind::NotFound);
        let no = tmp.path().join("no");
        assert!(matches!(lookup_dir_id_with(&no, handle_dir_id), Ok(None)));
    }

    #[cfg(windows)]
    fn mock_local_drive(drive: u8) -> bool {
        let kind = match drive.to_ascii_uppercase() {
            b'Z' => fleet_core::win_fs::DRIVE_REMOTE,
            b'E' => fleet_core::win_fs::DRIVE_REMOVABLE,
            b'Q' => 1,
            b'R' => fleet_core::win_fs::DRIVE_RAMDISK,
            _ => fleet_core::win_fs::DRIVE_FIXED,
        };
        fleet_core::win_fs::is_fixed_local_drive_type(kind)
    }

    #[cfg(windows)]
    fn mark_unexpected(
        hit: &std::sync::atomic::AtomicBool,
    ) -> std::future::Ready<std::io::Result<PathBuf>> {
        hit.store(true, std::sync::atomic::Ordering::Release);
        std::future::ready(Err(std::io::Error::other("unexpected")))
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_remote_prepare_refuses_raw_paths_and_unc() {
        let tmp = tempfile::tempdir().unwrap();
        let root = git_path_for(&canonicalize_path(tmp.path()).await.unwrap())
            .await
            .unwrap();
        let home = root.join("FleetHome");
        let run = home.join("Run");
        let repo = root.join("demo.git");
        std::fs::create_dir_all(&repo).unwrap();
        let dirs = [home.as_path(), run.as_path()];

        let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        for bad in [
            r"\\evil.example\share\repo",
            "//evil.example/share/repo",
            r"\\?\UNC\evil.example\share\repo",
            r"\\.\pipe\repo",
            r"\\.\C:\repo",
            r"\\?\C:\repo",
            r"\\?\Volume{00000000-0000-0000-0000-000000000000}\repo",
            "Z:/repo",
            r"Z:\repo",
            "Z:repo",
            "C:/repo",
            r"file:\\evil.example\share\repo",
            "file:/Z:/repo",
            "file:C:/r",
            r"file::\\evil.example\share\repo",
            "file:///Z:/repo",
            "file://localhost/Z:/repo",
        ] {
            let hit = Arc::clone(&called);
            let res = prepare_with(
                ProjectSource::Remote { url: bad.into() },
                dirs,
                move |_| mark_unexpected(&hit),
                mock_local_drive,
            )
            .await;
            assert!(
                res.is_err() && !called.load(std::sync::atomic::Ordering::Acquire),
                "accepted {bad}"
            );
            if !bad.starts_with("file:///Z:") && !bad.starts_with("file://localhost/Z:") {
                assert!(
                    check_stored_source(&ProjectSource::Remote { url: bad.into() }).is_err(),
                    "stored accepted {bad}"
                );
            }
        }
        for ok in [
            "https://host.example/org/repo.git",
            "ssh://git@host.example/org/repo.git",
            "git@host.example:org/repo.git",
        ] {
            let hit = Arc::clone(&called);
            let res = prepare_with(
                ProjectSource::Remote { url: ok.into() },
                dirs,
                move |_| mark_unexpected(&hit),
                mock_local_drive,
            )
            .await;
            assert!(
                res.is_ok() && !called.load(std::sync::atomic::Ordering::Acquire),
                "refused {ok}: {res:?}"
            );
        }
        let repo_slash = repo.to_string_lossy().replace('\\', "/");
        for ok_file in [
            format!("file:///{repo_slash}"),
            format!("file://localhost/{repo_slash}"),
        ] {
            let res = prepare(
                ProjectSource::Remote {
                    url: ok_file.clone(),
                },
                dirs,
            )
            .await;
            assert!(res.is_ok(), "refused {ok_file}: {res:?}");
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_post_canonicalize_and_stored_paths_require_local_drives() {
        fn fail_called<T>(h: &Arc<std::sync::atomic::AtomicBool>) -> std::io::Result<T> {
            h.store(true, std::sync::atomic::Ordering::Release);
            Err(std::io::Error::other("unexpected"))
        }
        fn first_rejected_drive_with(mut is_local_drive: impl FnMut(u8) -> bool) -> Option<u8> {
            (b'A'..=b'Z').rev().find(|&d| !is_local_drive(d))
        }
        async fn assert_stored_rejected<F, Fut>(
            seed_path: &Path,
            source_path: &Path,
            common: &Path,
            called: &Arc<std::sync::atomic::AtomicBool>,
            resolve: F,
            label: &str,
        ) where
            F: FnMut(PathBuf) -> Fut + Clone,
            Fut: std::future::Future<Output = std::io::Result<PathBuf>>,
        {
            let (h1, h2) = (Arc::clone(called), Arc::clone(called));
            let seed_res = Inner::try_seed_with(
                seed_path,
                resolve.clone(),
                move |_| async move {
                    h1.store(true, std::sync::atomic::Ordering::Release);
                    Err(SeedError::Unusable("unexpected".into()))
                },
                || async {},
            )
            .await;
            let same = Inner::same_stored_local_source_with(
                source_path,
                common,
                resolve,
                move |_| async move {
                    h2.store(true, std::sync::atomic::Ordering::Release);
                    Ok(common.to_path_buf())
                },
            )
            .await;
            assert!(
                matches!(seed_res, SeedTry::Refused(_))
                    && same.is_err()
                    && !called.load(std::sync::atomic::Ordering::Acquire),
                "{label}"
            );
        }

        let dirs = [Path::new(r"C:\FleetHome"), Path::new(r"C:\FleetHome\Run")];
        let remote = ProjectSource::Remote {
            url: "https://example.invalid/r.git".into(),
        };
        let link = PathBuf::from(r"C:\links\repo");
        for target in [
            r"\\?\UNC\evil.example\share\repo",
            r"\\evil.example\share\repo",
            r"\\?\Z:\repo",
            r"\\.\pipe\repo",
            r"\\?\Volume{00000000-0000-0000-0000-000000000000}\repo",
        ] {
            let dst = PathBuf::from(target);
            let ret_once = || {
                let d = dst.clone();
                move |_| async move { Ok(d) }
            };
            let ret_many = || {
                let d = dst.clone();
                move |_| {
                    let out = d.clone();
                    async move { Ok(out) }
                }
            };
            let cn = canonicalize_path_with(&link, ret_once(), mock_local_drive)
                .await
                .unwrap_err()
                .kind();
            let prep = prepare_with(
                ProjectSource::Local { path: link.clone() },
                dirs,
                ret_many(),
                mock_local_drive,
            )
            .await;
            let rem = prepare_with(
                ProjectSource::Remote {
                    url: "file:///C:/links/repo".into(),
                },
                dirs,
                ret_many(),
                mock_local_drive,
            )
            .await;
            let sd = Inner::resolve_seed_against_with(
                &remote,
                Some(&link),
                dirs,
                ret_once(),
                mock_local_drive,
            )
            .await;
            let url = Inner::validate_source_url_against_with("file:///C:/links/repo", dirs, {
                let d = dst.clone();
                move |p| {
                    let out = d.clone();
                    async move {
                        canonicalize_path_with(
                            &p,
                            move |_| async move { Ok(out) },
                            mock_local_drive,
                        )
                        .await
                    }
                }
            })
            .await;
            assert!(
                cn == std::io::ErrorKind::InvalidInput
                    && prep.is_err()
                    && rem.is_err()
                    && sd.is_err()
                    && url.is_err(),
                "{target}"
            );
        }

        let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let common = Path::new(r"C:\repos\demo\.git");
        for stored in [
            r"\\evil.example\share\repo",
            r"\\?\UNC\evil.example\share\repo",
            r"Z:\repo",
            r"\\?\Z:\repo",
            r"\\.\pipe\repo",
        ] {
            let p = Path::new(stored);
            let id_err = ordinary_git_path_with(p, mock_local_drive, |_| {
                called.store(true, std::sync::atomic::Ordering::Release);
                Ok((WindowsAuthority::Local, (1, 1)))
            })
            .unwrap_err()
            .kind();
            assert_eq!(id_err, std::io::ErrorKind::InvalidInput, "{stored}");

            let proj = Project {
                rank: None,
                id: ProjectId::new(),
                slug: Slug::parse("demo").unwrap(),
                name: CompactString::from("demo"),
                source: remote.clone(),
                mirror_path: PathBuf::from(r"C:\FleetHome\repos\demo.git"),
                default_branch: CompactString::from("main"),
                local_repo: Some(p.to_path_buf()),
                state: ProjectState::Ready,
                created_at: Timestamp::now(),
                reuse: WorktreeReuse::default(),
            };
            let hit = Arc::clone(&called);
            assert_stored_rejected(
                seed_of(&proj).unwrap(),
                p,
                common,
                &called,
                move |path| {
                    let (h1, h2, h3) = (Arc::clone(&hit), Arc::clone(&hit), Arc::clone(&hit));
                    async move {
                        stored_git_path_with(
                            &path,
                            move |_, _| fail_called::<()>(&h1),
                            move |()| fail_called(&h2),
                            mock_local_drive,
                            move |_| fail_called(&h3),
                        )
                        .await
                    }
                },
                stored,
            )
            .await;
        }

        let unc_id =
            ordinary_git_path_with(Path::new(r"\\?\C:\links\repo"), mock_local_drive, |_| {
                Ok((WindowsAuthority::Unc("evil.example".into()), (1, 1)))
            })
            .unwrap_err()
            .kind();
        assert_eq!(unc_id, std::io::ErrorKind::InvalidInput);

        for redirected in [r"\\?\UNC\evil.example\share\repo", r"\\?\Z:\repo"] {
            let dst = PathBuf::from(redirected);
            let hit = Arc::clone(&called);
            assert_stored_rejected(
                &link,
                &link,
                common,
                &called,
                move |path| {
                    let (dst, h) = (dst.clone(), Arc::clone(&hit));
                    async move {
                        stored_git_path_with(
                            &path,
                            |_, _| Ok(()),
                            move |()| Ok(dst),
                            mock_local_drive,
                            move |_| fail_called(&h),
                        )
                        .await
                    }
                },
                redirected,
            )
            .await;
        }

        assert_eq!(first_rejected_drive_with(|d| d == b'Z'), Some(b'Y'));
        assert_eq!(first_rejected_drive_with(|_| true), None);

        // Production stored_git_path refuses real NTFS UNC and non-local drive junctions before canonicalize.
        let tmp = tempfile::tempdir().unwrap();
        let root_canon = canonicalize_path(tmp.path()).await.unwrap();
        let root = git_path_for(&root_canon).await.unwrap();
        let stored_unc_junc = root.join("stored_unc_junc");
        crate::win_fs::tests::create_raw_ntfs_junction(
            &stored_unc_junc,
            r"\??\UNC\192.0.2.1\share\repo",
            r"\\192.0.2.1\share\repo",
        )
        .unwrap();
        let mut stored_juncs = Vec::new();
        if let Some(drive) = first_rejected_drive_with(is_local_windows_drive) {
            let letter = char::from(drive);
            let stored_rem_junc = root.join("stored_rem_junc");
            crate::win_fs::tests::create_raw_ntfs_junction(
                &stored_rem_junc,
                &format!(r"\??\{letter}:\repo"),
                &format!(r"{letter}:\repo"),
            )
            .unwrap();
            stored_juncs.push(stored_rem_junc);
        } else {
            eprintln!("skipping non-local drive junction check: all A-Z drives are local");
        }
        stored_juncs.push(stored_unc_junc);
        for stored_junc in &stored_juncs {
            assert_eq!(
                stored_git_path(stored_junc).await.unwrap_err().kind(),
                std::io::ErrorKind::InvalidInput
            );
            assert_stored_rejected(
                stored_junc,
                stored_junc,
                common,
                &called,
                |p| async move { stored_git_path(&p).await },
                "production stored_git_path",
            )
            .await;
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_file_url_reparse_precheck_refuses_unc_and_non_fixed_before_canonicalize() {
        struct RemoveVerbatimDir(PathBuf);
        impl Drop for RemoveVerbatimDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir(&self.0);
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let root_canon = canonicalize_path(tmp.path()).await.unwrap();
        let root = git_path_for(&root_canon).await.unwrap();
        let home = root.join("FleetHome");
        let run = home.join("Run");
        let dirs = [home.as_path(), run.as_path()];

        let unc_junc = root.join("unc_junc");
        crate::win_fs::tests::create_raw_ntfs_junction(
            &unc_junc,
            r"\??\UNC\192.0.2.1\share\repo",
            r"\\192.0.2.1\share\repo",
        )
        .unwrap();
        let rem_junc = root.join("rem_junc");
        crate::win_fs::tests::create_raw_ntfs_junction(&rem_junc, r"\??\Z:\repo", r"Z:\repo")
            .unwrap();
        std::fs::create_dir_all(root.join("spdir").join("unc_junc")).unwrap();
        let spdir_space = PathBuf::from(format!(r"{}\spdir ", root_canon.display()));
        std::fs::create_dir(&spdir_space).unwrap();
        let _cleanup_spdir_space = RemoveVerbatimDir(spdir_space.clone());
        let spdir_space_unc = spdir_space.join("unc_junc");
        crate::win_fs::tests::create_raw_ntfs_junction(
            &spdir_space_unc,
            r"\??\UNC\192.0.2.1\share\repo",
            r"\\192.0.2.1\share\repo",
        )
        .unwrap();
        let _cleanup_spdir_space_unc = RemoveVerbatimDir(spdir_space_unc);

        let resolver = |entered: &Arc<std::sync::atomic::AtomicUsize>,
                        called: &Arc<std::sync::atomic::AtomicBool>| {
            let (ent, hit) = (Arc::clone(entered), Arc::clone(called));
            move |p: PathBuf| {
                let (e, h) = (Arc::clone(&ent), Arc::clone(&hit));
                async move {
                    e.fetch_add(1, std::sync::atomic::Ordering::Release);
                    tokio::task::spawn_blocking(move || {
                        canonicalize_local_windows_sync(
                            &p,
                            fleet_core::win_fs::resolve_local_reparse_handle_with,
                            |_| {
                                h.store(true, std::sync::atomic::Ordering::Release);
                                Err(std::io::Error::other("unexpected canonicalize"))
                            },
                            mock_local_drive,
                        )
                    })
                    .await
                    .unwrap()
                }
            }
        };

        let unc_slash = unc_junc.to_string_lossy().replace('\\', "/");
        let rem_slash = rem_junc.to_string_lossy().replace('\\', "/");
        for url in [
            format!("file:///{unc_slash}"),
            format!("file:///{unc_slash}/sub"),
            format!("file:///{rem_slash}"),
            format!("file:///{rem_slash}/sub"),
        ] {
            let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let res =
                Inner::validate_source_url_against_with(&url, dirs, resolver(&entered, &called))
                    .await;
            assert!(
                res.is_err()
                    && entered.load(std::sync::atomic::Ordering::Acquire) > 0
                    && !called.load(std::sync::atomic::Ordering::Acquire),
                "reparse precheck failed for {url}"
            );
        }

        // Local-path entry point exercises Win32 interior trailing dot and space normalization.
        for local_path in [
            PathBuf::from(format!(r"{}.\sub", unc_junc.display())),
            PathBuf::from(format!(r"{}\spdir \unc_junc", root.display())),
        ] {
            let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let loc = ProjectSource::Local {
                path: local_path.clone(),
            };
            let pre = prepare_checked(&test_git(), loc, dirs, resolver(&entered, &called)).await;
            assert!(pre.is_err() && entered.load(std::sync::atomic::Ordering::Acquire) == 0);
            let res = resolver(&entered, &called)(local_path.clone()).await;
            assert!(
                res.is_err()
                    && entered.load(std::sync::atomic::Ordering::Acquire) > 0
                    && !called.load(std::sync::atomic::Ordering::Acquire),
                "local reparse precheck failed for {}",
                local_path.display()
            );
        }
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_project_path_policy_covers_fixed_drives_update_seed_utf8_and_blocking() {
        use std::ffi::OsString;
        use std::os::windows::ffi::OsStringExt as _;

        // Removable drive is refused on input, file:// URL, and post-canonicalization target;
        // RAM disk is accepted.
        let dirs = [Path::new(r"C:\FleetHome"), Path::new(r"C:\FleetHome\Run")];
        let remote = ProjectSource::Remote {
            url: "https://example.invalid/r.git".into(),
        };
        for removable in [r"E:\repo", r"\\?\E:\repo"] {
            let p = PathBuf::from(removable);
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let hit = Arc::clone(&called);
            let cn = canonicalize_path_with(&p, move |_| mark_unexpected(&hit), mock_local_drive)
                .await
                .unwrap_err()
                .kind();
            let hit = Arc::clone(&called);
            let prep = prepare_with(
                ProjectSource::Local { path: p.clone() },
                dirs,
                move |_| mark_unexpected(&hit),
                mock_local_drive,
            )
            .await;
            let hit = Arc::clone(&called);
            let sd = Inner::resolve_seed_against_with(
                &remote,
                Some(&p),
                dirs,
                move |_| mark_unexpected(&hit),
                mock_local_drive,
            )
            .await;
            assert!(
                cn == std::io::ErrorKind::InvalidInput
                    && prep.is_err()
                    && sd.is_err()
                    && !called.load(std::sync::atomic::Ordering::Acquire),
                "{removable}"
            );
        }
        for rem_url in ["file:///E:/repo", "file://localhost/E:/repo"] {
            let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let hit = Arc::clone(&called);
            let res = Inner::validate_source_url_against_with(rem_url, dirs, move |p| {
                let h = Arc::clone(&hit);
                async move {
                    canonicalize_path_with(&p, move |_| mark_unexpected(&h), mock_local_drive).await
                }
            })
            .await;
            assert!(
                res.is_err() && !called.load(std::sync::atomic::Ordering::Acquire),
                "{rem_url}"
            );
        }
        assert_eq!(
            canonicalize_local_windows_sync(
                Path::new(r"C:\link\repo"),
                |_, _| Ok(()),
                |()| Ok(PathBuf::from(r"\\?\E:\repo")),
                mock_local_drive,
            )
            .unwrap_err()
            .kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            canonicalize_local_windows_sync(
                Path::new(r"R:\ram\repo"),
                |_, _| Ok(()),
                |()| Ok(PathBuf::from(r"\\?\R:\ram\repo")),
                mock_local_drive,
            )
            .unwrap(),
            PathBuf::from(r"\\?\R:\ram\repo")
        );

        // file: without // is rejected, and update same-source shortcut still runs validation.
        for bad_file in ["file:C:/r", "file:/C:/r"] {
            assert!(validate_source_syntax(bad_file).is_err(), "{bad_file}");
        }
        let same_url = "file:///C:/FleetHome/repo";
        let current = ProjectSource::Remote {
            url: same_url.to_owned(),
        };
        let validated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let v_hit = Arc::clone(&validated);
        let err = validate_update_source(&current, same_url, move |_| {
            v_hit.store(true, std::sync::atomic::Ordering::Release);
            async { Err(ServiceError::invalid("refused")) }
        })
        .await
        .unwrap_err();
        assert!(validated.load(std::sync::atomic::Ordering::Acquire));
        assert_eq!(err.message, "refused");
        let (ok_url, is_same) = validate_update_source(&current, same_url, |_| async { Ok(()) })
            .await
            .unwrap();
        assert_eq!(ok_url, same_url);
        assert!(is_same);

        // All-NotFound ancestors fail closed in windows_path_within_dir_with; non-NotFound
        // seed canonicalization errors fail closed instead of falling back to Seeding::Missing.
        let dir_only = |p: &Path| {
            if p == Path::new(r"C:\FleetHome") {
                Ok(Some((WindowsAuthority::Local, (1u64, 10))))
            } else {
                Ok(None)
            }
        };
        assert!(windows_path_within_dir_with(
            Path::new(r"C:\ghost\sub\repo"),
            Path::new(r"C:\FleetHome"),
            dir_only,
        ));
        let seed_path = PathBuf::from(r"C:\seeds\repo");
        let missing = Inner::resolve_seed_against_with(
            &remote,
            Some(&seed_path),
            dirs,
            |_| async { Err(std::io::Error::from(std::io::ErrorKind::NotFound)) },
            mock_local_drive,
        )
        .await
        .unwrap();
        assert!(matches!(missing, Seeding::Missing(_)));
        for kind in [
            std::io::ErrorKind::PermissionDenied,
            std::io::ErrorKind::Other,
        ] {
            let err = Inner::resolve_seed_against_with(
                &remote,
                Some(&seed_path),
                dirs,
                move |_| async move { Err(std::io::Error::from(kind)) },
                mock_local_drive,
            )
            .await
            .unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidRequest, "{kind:?}");
        }

        // Non-UTF-8 verbatim path fails closed in ordinary_git_path_with.
        let mut wide: Vec<u16> = r"\\?\C:\repos\".encode_utf16().collect();
        wide.push(0xD800);
        let non_utf8 = PathBuf::from(OsString::from_wide(&wide));
        let utf8_err = ordinary_git_path_with(&non_utf8, mock_local_drive, |_| {
            Ok((WindowsAuthority::Local, (1, 1)))
        })
        .unwrap_err();
        assert_eq!(utf8_err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(utf8_err.to_string().contains("UTF-8"));

        // Drive checks deduplicate when canonical drive letter matches input drive letter
        // and run off the async worker thread.
        let count = std::cell::Cell::new(0usize);
        let counting_drive = |d: u8| {
            count.set(count.get() + 1);
            mock_local_drive(d)
        };
        let _ = canonicalize_local_windows_sync(
            Path::new(r"c:\link\repo"),
            |_, _| Ok(()),
            |()| Ok(PathBuf::from(r"\\?\C:\real\repo")),
            counting_drive,
        )
        .unwrap();
        assert_eq!(count.get(), 1);
        count.set(0);
        let _ = canonicalize_local_windows_sync(
            Path::new(r"C:\link\repo"),
            |_, _| Ok(()),
            |()| Ok(PathBuf::from(r"\\?\R:\real\repo")),
            counting_drive,
        )
        .unwrap();
        assert_eq!(count.get(), 2);

        // Ordinal UTF-16 spelling keys keep sharp-s distinct from SS and match ASCII/BMP pairs.
        assert_ne!(
            checkout_key_spelling(Path::new("C:\\repos\\Stra\u{00DF}e")),
            checkout_key_spelling(Path::new(r"C:\repos\Strasse"))
        );
        assert_eq!(
            checkout_key_spelling(Path::new(r"C:\repos\Foo")),
            checkout_key_spelling(Path::new(r"C:\repos\FOO"))
        );
        assert_eq!(
            checkout_key_spelling(Path::new("C:\\repos\\\u{1F80}")),
            checkout_key_spelling(Path::new("C:\\repos\\\u{1F88}"))
        );

        let async_tid = std::thread::current().id();
        let tmp = tempfile::tempdir().unwrap();
        let probe_path = tmp.path().to_path_buf();
        let observed = Arc::new(Mutex::new(None));
        let slot = Arc::clone(&observed);
        let _ = canonicalize_local_windows_async(&probe_path, move |d| {
            *slot.lock() = Some(std::thread::current().id());
            is_local_windows_drive(d)
        })
        .await
        .unwrap();
        let drive_tid = observed.lock().expect("drive check ran");
        assert_ne!(drive_tid, async_tid);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_add_refuses_seed_path_rejected_by_git_path_arg() {
        use fleet_core::plugins::PluginSource::Git as PGit;
        use std::io::{Error, ErrorKind as K};
        use std::os::windows::ffi::OsStrExt as _;
        let tmp = crate::test_tempdir::tempdir().unwrap();
        let (p, sup) = (
            crate::Paths::new(tmp.path().join("h")),
            fleet_proc::Supervisor::new(),
        );
        let k = crate::Kernel::open(
            p,
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            sup,
        )
        .await
        .unwrap();
        let (base, lim) = (
            std::fs::canonicalize(tmp.path()).unwrap(),
            fleet_git::MAX_WIN_GIT_PATH_UNITS,
        );
        let plain_len = |p: &Path| p.as_os_str().encode_wide().count().saturating_sub(4);
        let mut seed = tmp.path().to_path_buf();
        while plain_len(&std::fs::canonicalize(&seed).unwrap()) <= lim {
            seed.push("s".repeat(40));
            std::fs::create_dir_all(&seed).unwrap();
        }
        assert!(plain_len(&std::fs::canonicalize(&seed).unwrap()) > lim);
        let remote = ProjectSource::Remote {
            url: "https://example.invalid/org/repo.git".into(),
        };
        let long_miss = seed.join("missing");
        let ctx = crate::ctx::RequestCtx::internal();
        let err = k
            .projects
            .add_with(&ctx, None, remote.clone(), None, true, Some(seed))
            .await
            .unwrap_err();
        assert!(
            err.code == ErrorCode::InvalidRequest && err.message.contains("200"),
            "{err}"
        );
        let dot = base.join("repo.");
        std::fs::create_dir(&dot).unwrap();
        let add = |src, sf| k.projects.add_with(&ctx, None, src, None, true, sf);
        let res = add(remote.clone(), Some(dot.clone())).await;
        let _ = std::fs::remove_dir(&dot);
        assert_eq!(res.unwrap_err().code, ErrorCode::InvalidRequest);
        let sib = tmp.path().join("sib");
        std::fs::create_dir_all(sib.join(".git")).unwrap();
        for s in [tmp.path().join("sib."), base.join("miss.")] {
            assert!(add(remote.clone(), Some(s)).await.is_err());
        }
        let dirs = [k.deps.paths.home.as_path(), k.deps.paths.run_dir.as_path()];
        let ms = Inner::resolve_seed_against(&remote, Some(&long_miss), dirs).await;
        assert!(matches!(ms, Ok(Seeding::Missing(_))));
        let sib_s = sib.display().to_string();
        let ok = |d| async move { Ok(d) };
        let (no, nop) = (|_| async { panic!() }, || async {});
        let te = |e: Error| Inner::try_seed_with(&sib, |_| async { Err(e) }, no, nop);
        let na_m = fleet_import::WINDOWS_GIT_NO_ANSWER_ERROR;
        let is_ref = |r, s: &str| matches!(r, SeedTry::Refused(e) if e.message.contains(s));
        assert!(is_ref(te(Error::from(K::PermissionDenied)).await, &sib_s));
        assert!(is_ref(te(Error::new(K::TimedOut, na_m)).await, "try again"));
        let nf = te(Error::from(K::NotFound)).await;
        assert!(matches!(nf, SeedTry::Fallback(_)));
        let tg = |g| Inner::try_seed_with(&sib, ok, |_| async { Err(SeedError::Git(g)) }, nop);
        let to_e = GitError::Timeout {
            argv: "g".into(),
            timeout: Duration::from_secs(1),
        };
        let gio = |k| GitError::Io {
            context: "s".into(),
            source: Error::from(k),
        };
        assert!(is_ref(tg(to_e).await, &sib_s));
        assert!(is_ref(tg(gio(K::PermissionDenied)).await, &sib_s));
        assert!(matches!(tg(gio(K::NotFound)).await, SeedTry::Fallback(_)));
        // Stored seed refusal on retry/resume stops without URL clone and keeps local_repo.
        let (pid, sb) = (ProjectId::new(), base.join("stored."));
        let (mp, n) = (k.deps.paths.mirror(pid), CompactString::from("stored"));
        let st = ProjectState::Failed {
            reason: "old".into(),
        };
        let sl = Slug::parse("stored").unwrap();
        let mut row = project_row(pid, sl, &n, &remote, &mp, "main".into(), st);
        row.local_repo = Some(sb.clone());
        let (store, inner) = (&k.deps.store, &k.projects.inner);
        store.write(WriteCmd::UpsertProject(row)).await.unwrap();
        let ret = inner.clone_registered(pid, &mp).await.unwrap_err();
        let sb_s = sb.display().to_string();
        let rec = "remove the project in Fleet and add it again";
        assert!(ret.message.contains("dot or space") && ret.message.contains(&sb_s));
        assert!(ret.message.contains(rec), "{ret}");
        assert_eq!(k.projects.get(pid).await.unwrap().local_repo, Some(sb));
        // Local pre-check before canon_fn, refusal path UX, and retry/resume settlement.
        let lsrc = ProjectSource::Local {
            path: PathBuf::from(r"C:\w\repo."),
        };
        let lm = prepare_checked(&k.deps.git, lsrc, dirs, |_| async { panic!() })
            .await
            .unwrap_err()
            .message;
        assert!(lm.contains("dot or space") && !lm.contains(r"C:\w\repo."));
        let m = require_local_path_syntax(Path::new(r"\\srv\sh\r"), "s")
            .unwrap_err()
            .message;
        assert!(m.contains("UNC") && !m.contains(r"\\srv\sh\r"));
        let cio = checkout_io_error(Path::new(r"C:\w\r"), &Error::new(K::TimedOut, na_m));
        assert!(cio.message.contains(r"C:\w\r") && cio.message.contains("try again"));
        let (rsrc, git) = (tmp.path().join("rsrc"), &k.deps.git);
        std::fs::create_dir(&rsrc).unwrap();
        let ci = "init -b main|-c user.name=a -c user.email=a@b commit --allow-empty -m x";
        for args in ci.split('|') {
            let call = fleet_git::GitCall::new(args.split(' ')).cwd(&rsrc);
            git.run(call).await.unwrap();
        }
        let raw = std::fs::canonicalize(&rsrc).unwrap();
        let ps = fleet_core::win_fs::strip_verbatim(&raw.to_string_lossy());
        let mut rrow = k.projects.get(pid).await.unwrap();
        let sb_exp = rrow.local_repo.clone();
        rrow.source = ProjectSource::Remote {
            url: format!("file:///{}", ps.replace('\\', "/")),
        };
        for res in [false, true] {
            let (step, note, reason) = (PrepareStep::Queued, None, "old".into());
            rrow.state = if res {
                ProjectState::Preparing { step, note }
            } else {
                ProjectState::Failed { reason }
            };
            let cmd = WriteCmd::UpsertProject(rrow.clone());
            store.write(cmd).await.unwrap();
            if res {
                resume_preparing(Arc::clone(inner)).await;
            } else {
                k.projects.retry(pid).await.unwrap();
            }
            while inner.preparing.lock().contains_key(&pid) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let got = k.projects.get(pid).await.unwrap();
            let ok = matches!(&got.state, ProjectState::Failed { reason } if reason.contains(&sb_s) && reason.contains(rec));
            assert!(ok && got.local_repo == sb_exp && !mp.exists());
        }
        // Project + plugin file:// refusals (percent-encoded guidance, reserved, overlong).
        let guide = "without percent encoding";
        let over = "a".repeat(fleet_git::MAX_WIN_GIT_PATH_UNITS);
        let over_u = format!("file:///C:/{over}");
        let cases = [
            ("file:///C:/My%20Repos/x", guide),
            ("file:///C:/work/CON", "file://"),
            (over_u.as_str(), "200"),
        ];
        for (u, want) in cases {
            let src = ProjectSource::Remote { url: u.into() };
            let pe = add(src, None).await.unwrap_err();
            let ps = PGit {
                url: u.into(),
                rev: None,
                subdir: None,
            };
            let ge = k.deps.plugins.add(ps).await.unwrap_err();
            assert!(pe.message.contains(want) && ge.message.contains(want));
            let no_bad = |m: &str| !m.contains("plain path") && !m.contains("local drive path");
            assert!(no_bad(&pe.message) && no_bad(&ge.message));
        }
        let listed = k.projects.list(PageRequest::default()).await.unwrap();
        assert_eq!(listed.items.len(), 1);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_git_config_three_way_classification_and_real_git_enforcement() {
        use fleet_git::{GitError as E, GitOutput};
        use fleet_import::{GitConfigCheck as C, windows_checkout_refusal as rf};
        use std::io::ErrorKind;
        let (cl, s) = (classify_git_config_result, String::new);
        let out = |b: &[u8]| {
            Ok(GitOutput {
                code: 0,
                stdout: b.to_vec(),
                stderr: vec![],
                stdout_capped: false,
            })
        };
        let fail = |c| {
            cl(Err(E::Failed {
                argv: s(),
                code: Some(c),
                stderr: s(),
            }))
        };
        let ool = cl(Err(E::OutputTooLarge {
            argv: s(),
            limit: 1,
        }));
        let to = cl(Err(E::InvalidInput(s())));
        assert_eq!(cl(out(b"core.bare\nfalse\0")), C::Good);
        assert_eq!(cl(out(b"core.worktree\nx\0")), C::Refused);
        assert_eq!((ool, fail(128)), (C::Refused, C::Refused));
        assert_eq!((fail(-1), to), (C::NoAnswer, C::NoAnswer));
        let mg = GitRunner::new(fleet_git::RunnerConfig {
            git_bin: "no-git.exe".into(),
            ..Default::default()
        });
        let okb = vec![b"[core]\nbare = false\n".to_vec()];
        let na = check_windows_git_configs(&mg, okb).await.unwrap_err();
        assert_eq!(na.kind(), ErrorKind::TimedOut);
        assert_eq!(rf(&na), Some(fleet_import::WINDOWS_GIT_NO_ANSWER_ERROR));
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("r");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        let canon = canonicalize_path(&repo).await.unwrap();
        let cf = repo.join(".git/config");
        let bads = "[include]\npath = x\n|[core]\nworktree = ../w\n|[core\nbare = false\n";
        for cfg in bads.split('|') {
            std::fs::write(&cf, cfg).unwrap();
            let err = git_path_for(&canon).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData);
            assert_eq!(rf(&err), Some(fleet_import::WINDOWS_GIT_CONFIG_ERROR));
        }
        std::fs::write(&cf, "# [include]\n[core]\nbare = false\n").unwrap();
        assert!(git_path_for(&canon).await.is_ok());
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn unix_try_seed_keeps_url_fallback_on_permission_and_invalid_input() {
        let p = Path::new("/tmp/seed");
        let pd = || std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        let (ok, nop) = (|d| async move { Ok(d) }, || async {});
        let no = |_| async { panic!() };
        let perm = Inner::try_seed_with(p, |_| async { Err(pd()) }, no, nop).await;
        assert!(matches!(perm, SeedTry::Fallback(_)));
        let tg = |g| Inner::try_seed_with(p, ok, |_| async { Err(SeedError::Git(g)) }, nop);
        let to = GitError::Timeout {
            argv: "g".into(),
            timeout: Duration::from_secs(1),
        };
        let gio = GitError::Io {
            context: "s".into(),
            source: pd(),
        };
        for g in [GitError::InvalidInput("b".into()), to, gio] {
            assert!(matches!(tg(g).await, SeedTry::Fallback(_)));
        }
    }

    #[test]
    fn windows_new_and_stored_source_checks() {
        let key = fleet_core::address::HOLDS_KEY;
        let ssh40 = format!("ssh://{}@ex.test/o/r.git", "a".repeat(40));
        let rows = [
            (ssh40.as_str(), false, true),
            ("ex.test:r@2", false, true),
            ("https://alice@ex.test/o/r.git", true, true),
            ("user:pwval@ex.test:r", false, false),
        ];
        for (url, new_ok, stored_ok) in rows {
            let new_res = validate_source_syntax_for(url, true);
            let got = remote_source_path_for(url, true);
            assert_eq!((new_res.is_ok(), got.is_ok()), (new_ok, stored_ok), "{url}");
            if let Err(e) = got {
                assert_eq!(e.message, key, "{url}");
                assert!(!e.to_string().contains("ex.test") && !e.to_string().contains("pwval"));
            }
        }
    }

    #[cfg(windows)]
    fn windows_path_within_dir_with(
        canon: &Path,
        dir: &Path,
        id_fn: impl FnMut(&Path) -> std::io::Result<Option<WindowsDirId>>,
    ) -> bool {
        windows_path_within_dir_mode(canon, dir, true, id_fn)
    }

    #[cfg(windows)]
    pub(crate) fn windows_slash_path(p: &Path) -> PathBuf {
        let s = fleet_core::win_fs::strip_verbatim(&p.to_string_lossy());
        PathBuf::from(s.replace('\\', "/").to_ascii_lowercase())
    }

    #[cfg(windows)]
    pub(crate) fn windows_path_fixture() -> (tempfile::TempDir, [PathBuf; 4]) {
        let t = tempfile::tempdir().unwrap();
        let (d, sib) = (t.path().join("Fleet"), t.path().join("Fleet2"));
        std::fs::create_dir_all(d.join("sub")).unwrap();
        std::fs::create_dir_all(&sib).unwrap();
        let c = d.join("sub").canonicalize().unwrap();
        (t, [d, c.clone(), windows_slash_path(&c), sib])
    }

    #[cfg(windows)]
    #[test]
    fn windows_path_within_dir_deny_and_allow_handle_forms_and_undecidable() {
        use std::io::ErrorKind as K;
        let (_t, [d, c, s, sib]) = windows_path_fixture();
        let (dn, al) = (windows_path_within_dir_deny, windows_path_within_dir_allow);
        let u = Path::new(r"\\192.0.2.1\share\x");
        assert!(dn(&c, &d) && al(&c, &d) && dn(&s, &d) && al(&s, &d));
        assert!(dn(&d.join("m"), &d) && al(&d.join("m"), &d) && !dn(&sib, &d) && !al(&sib, &d));
        assert!(dn(u, &d) && !al(u, &d));
        let (dr, id) = (Path::new(r"C:\dir"), || (WindowsAuthority::Local, (1, 1)));
        let (oth, mis) = (Path::new(r"C:\other\sub"), Path::new(r"Z:\unplugged\sub"));
        let ef = |k: K| move |p: &Path| (p == dr).then(|| Some(id())).ok_or_else(|| k.into());
        let (f1, f2) = (ef(K::PermissionDenied), ef(K::Unsupported));
        let nf = |p: &Path| Ok((p == dr).then(id));
        assert!(!windows_path_within_dir_mode(oth, dr, false, f1));
        assert!(!windows_path_within_dir_mode(oth, dr, false, f2));
        assert!(!windows_path_within_dir_mode(mis, dr, false, nf));
        let tri = windows_path_within_dir_tri;
        let vol = Path::new(r"\\?\Volume{00000000-0000-0000-0000-000000000000}\x");
        assert!(tri(&c, &d) == Some(true) && tri(&sib, &d) == Some(false) && tri(u, &d).is_none());
        assert!(tri(vol, &d).is_none() && windows_path_within_dir_with(mis, dr, nf));
        assert!(windows_path_within_dir_with(oth, dr, f1));
        assert!(windows_path_within_dir_with(oth, dr, f2));
    }
}
