//! Attached worktrees across restarts, and checkouts that vanish or change.
//!
//! # Retention
//!
//! When a worktree is attached, the store keeps where its git state lives (the
//! canonical common dir of the user's repository and the admin name; see
//! migration 0009). Booting therefore needs no git process per worktree:
//!
//! * the repository watchers start from the recorded common dirs (one per
//!   repository, not per worktree);
//! * statuses come back from the project's status snapshot, judged by the same
//!   mtime fingerprint as owned worktrees (`snapshot.rs`), with the admin dir
//!   taken from the record.
//!
//! # Watchers first, then a re-check
//!
//! A status adopted from the snapshot is only as fresh as the fingerprint read
//! at boot, and nothing reports a change made before the watchers are up. So
//! once every watcher runs (owned and attached), [`Inner::recheck_adopted`]
//! reads the fingerprints again (four `stat`s per worktree, no git) and queues
//! a scan for each one that moved. A change after that is the watchers' to
//! report; a change before it is the re-check's. No window is left. Rows that
//! need a scan of their own (resolved after an upgrade, or re-resolved) start
//! their watcher *before* their scan is queued, for the same reason.
//!
//! # Revalidation
//!
//! A record can go stale while the daemon is down (the user pruned and re-added
//! a worktree, moved a checkout, deleted a repository, put another repository
//! where the checkout was). [`Inner::link_check`] compares every record with
//! the checkout's own `.git` (one `stat` and, for a linked worktree, one small
//! bounded read each, no git process; each checkout has its own deadline so a
//! bad one cannot stall the rest). A mismatch costs that worktree one
//! `rev-parse`, and the result is **vetted** like an attach request: the path
//! must still be canonical, nothing may be inside fleet's own directories, the
//! repository must be the old one or still belong to the project, and no other
//! row may hold the same git state. A worktree that fails any of these is marked
//! missing and keeps its old record: a path is never repointed at whatever
//! repository happens to be there now. The same vetting applies to rows
//! resolved for the first time after the upgrade to migration 0009.
//!
//! # Vanished checkouts
//!
//! A checkout that is gone (or whose git state is, or that is no longer a
//! worktree of its project) is *marked*: its status keeps the last known values
//! with `missing` set, it is announced and snapshotted like any status change,
//! sessions are refused in it, and nothing is touched on disk (the checkout is
//! the user's). A successful scan of the right checkout clears the mark, so
//! restoring the directory and refreshing is enough; detaching is the other way
//! out.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_core::model::{Project, WorktreeState, WorktreeStatus};
use fleet_core::{ProjectId, Timestamp, WorktreeId};
use fleet_git::attach::{self, CheckoutLink, Probe};
use fleet_git::{GitError, Priority, worktree};
use fleet_protocol::event::EventBody;
use fleet_store::WriteCmd;
use futures::StreamExt as _;

use super::Inner;
use super::attach::inside_any_async;
use super::identity::{ResolvedPath, same_resolved_slot, with_blocking_probe_scope};
use super::index::Attachment;
use super::snapshot::Fingerprint;
use super::status::{WatchTarget, WatchUrgency};

/// How long the filesystem checks of one checkout may take. A checkout on a
/// dead mount (or anywhere else a `stat` can block) costs its own slot, not
/// the batch.
pub(super) const CHECK_DEADLINE: Duration = Duration::from_secs(5);
/// Checkouts checked at once.
const CHECK_CONCURRENCY: usize = 16;
/// Worktrees resolved (`rev-parse`) at once; the git runner's own budget
/// bounds the processes.
const RESOLVE_CONCURRENCY: usize = 16;

/// Runs `check` for every item on the blocking pool, `CHECK_CONCURRENCY` at a
/// time, each with its own `deadline`. An item that does not finish in time (or
/// whose check panicked) comes back as `None`; its blocking thread is
/// abandoned, the others are not held up.
async fn check_each<K, I, R>(
    items: Vec<(K, I)>,
    check: fn(I) -> R,
    deadline: Duration,
) -> Vec<(K, Option<R>)>
where
    K: Send + 'static,
    I: Send + 'static,
    R: Send + 'static,
{
    // A loop, not a closure: see `attach_many`.
    let mut tasks = Vec::with_capacity(items.len());
    for (key, item) in items {
        tasks.push(async move {
            let run =
                tokio::task::spawn_blocking(move || with_blocking_probe_scope(|| check(item)));
            let out = tokio::time::timeout(deadline, run)
                .await
                .ok()
                .and_then(Result::ok);
            (key, out)
        });
    }
    futures::stream::iter(tasks)
        .buffer_unordered(CHECK_CONCURRENCY)
        .collect()
        .await
}

/// Why a recorded attachment no longer holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stale {
    /// The checkout (or its `.git` entry) is gone.
    Gone,
    /// The checkout is there but its `.git` does not lead where the record
    /// says: the record needs re-resolving (and vetting).
    Moved,
}

/// Compares a recorded attachment with the checkout's own `.git` entry
/// (blocking; no git process). `None` = still valid.
fn stale((checkout, attachment): (PathBuf, Attachment)) -> Option<Stale> {
    match attach::resolve_link(&checkout) {
        CheckoutLink::Missing => Some(Stale::Gone),
        CheckoutLink::GitDir(dir)
            if super::same_dir_identity(
                &dir,
                &attach::admin_dir(&attachment.common, &attachment.admin),
            ) =>
        {
            None
        }
        CheckoutLink::GitDir(_) | CheckoutLink::Broken => Some(Stale::Moved),
    }
}

/// Why a freshly resolved location was not taken over.
#[derive(Debug, thiserror::Error)]
enum Refusal {
    /// The recorded path is not the canonical path of what is there now (a
    /// symlink, or a directory renamed in its place).
    #[error("{} is not the canonical path of that checkout", .0.display())]
    NotCanonical(PathBuf),
    /// The checkout, or the repository it names, is inside fleet's own data
    /// directory.
    #[error("{} is inside fleet's own data directory", .0.display())]
    InsideFleetDirs(PathBuf),
    /// It is a worktree of some other repository than the project's.
    #[error("it is not a worktree of project {0}'s repository any more")]
    ForeignRepository(String),
    /// Another tracked worktree already holds that git state.
    #[error("worktree {0} already tracks that git state")]
    Taken(WorktreeId),
}

/// What the vetting of one project's worktrees needs, looked up once.
struct Vetter {
    project: Project,
    /// Common dir of the project's local repository, if it has one.
    local_common: Option<PathBuf>,
    /// `$FLEET_HOME` and the runtime dir.
    fleet_dirs: Vec<PathBuf>,
}

/// Why a worktree could not be re-resolved.
#[derive(Debug)]
enum Unresolved {
    /// The row or its project is gone (detached or removed meanwhile).
    Gone,
    /// git could not resolve the checkout.
    Probe(GitError),
    /// It resolved to something that must not be adopted.
    Refused(Refusal),
}

/// Which worktrees a catch-up re-reads: a late watcher covers only its own.
#[derive(Debug, Clone)]
#[cfg_attr(not(windows), derive(PartialEq, Eq, Hash))]
pub(super) enum Scope {
    /// Every worktree (boot, once all watchers are up).
    All,
    /// The owned worktrees of a project (its mirror watcher).
    Project(ProjectId),
    /// The attached worktrees of a user repository (by common dir).
    Repo(ResolvedPath),
}

impl Scope {
    pub(super) fn repo_resolved(resolved: ResolvedPath) -> Self {
        Self::Repo(resolved)
    }
}

#[cfg(windows)]
impl PartialEq for Scope {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::All, Self::All) => true,
            (Self::Project(a), Self::Project(b)) => a == b,
            (Self::Repo(a), Self::Repo(b)) => a.dir_key() == b.dir_key(),
            _ => false,
        }
    }
}

#[cfg(windows)]
impl Eq for Scope {}

#[cfg(windows)]
impl std::hash::Hash for Scope {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            Self::All => 0_u8.hash(state),
            Self::Project(project) => {
                1_u8.hash(state);
                project.hash(state);
            }
            Self::Repo(resolved) => {
                2_u8.hash(state);
                resolved.dir_key().hash(state);
            }
        }
    }
}

impl Scope {
    /// Whether the worktree is one this scope covers (pure in-memory).
    pub(super) fn contains(&self, e: &super::index::Entry) -> bool {
        match self {
            Self::All => true,
            Self::Project(p) => e.row.project_id == *p && !e.row.origin.is_attached(),
            #[cfg(windows)]
            Self::Repo(resolved) => e
                .attachment
                .as_ref()
                .is_some_and(|a| same_resolved_slot(&a.common_resolved, resolved)),
            #[cfg(not(windows))]
            Self::Repo(resolved) => e
                .attachment
                .as_ref()
                .is_some_and(|a| a.common == resolved.as_path()),
        }
    }
}

/// What [`Inner::link_check`] found.
#[derive(Debug, Default)]
pub(super) struct Revalidated {
    /// Worktrees that must not be scanned yet: gone, moved or timed out.
    pub(super) held: HashSet<WorktreeId>,
    /// The ones whose record needs re-resolving.
    moved: Vec<(WorktreeId, PathBuf)>,
}

impl Inner {
    /// Boot (the repositories' watchers are already started): resolves the
    /// attached worktrees that have no recorded location yet
    /// (attached by a build before migration 0009), vetting each. A resolved
    /// worktree's watcher is running before its scan is queued.
    pub(super) async fn start_attached(self: &Arc<Self>) {
        let unresolved: Vec<(WorktreeId, PathBuf)> = {
            let st = self.state.read();
            st.unresolved_attached()
                .into_iter()
                .filter_map(|id| Some((id, st.get(id)?.row.path.clone())))
                .collect()
        };
        self.resolve_rows(unresolved).await;
    }

    /// Resolves where each of these attached worktrees keeps its git state
    /// (`rev-parse`, [`RESOLVE_CONCURRENCY`] at a time), vets the answer, and
    /// takes it over: records it, starts the repository watcher, and only then
    /// queues the scan. A refusal marks the worktree missing and leaves its
    /// old record (if any) alone.
    pub(super) async fn resolve_rows(self: &Arc<Self>, rows: Vec<(WorktreeId, PathBuf)>) {
        if rows.is_empty() {
            return;
        }
        let vetters = self.vetters(&rows).await;
        let mut tasks = Vec::with_capacity(rows.len());
        for (id, path) in &rows {
            tasks.push(self.resolve_row(&vetters, *id, path));
        }
        // Claim every resolved row first, then start the watchers of all their
        // repositories together (one concurrent batch behind one deadline, not
        // one wait per row or per repository), and only then queue the scans:
        // each scan is queued with its watcher up.
        let mut claimed: Vec<(WorktreeId, PathBuf, PathBuf)> = Vec::new();
        let mut commons: Vec<PathBuf> = Vec::new();
        let mut resolved = futures::stream::iter(tasks).buffer_unordered(RESOLVE_CONCURRENCY);
        while let Some((id, outcome)) = resolved.next().await {
            match outcome {
                Ok(new) => {
                    let common = new.common.clone();
                    if let Some(path) = self.claim_resolved(id, new).await {
                        if !commons.contains(&common) {
                            commons.push(common.clone());
                        }
                        claimed.push((id, path, common));
                    }
                }
                Err(Unresolved::Gone) => {}
                Err(Unresolved::Probe(e)) => {
                    tracing::warn!(worktree = %id, error = %e,
                        "attached worktree no longer resolves to a repository");
                    self.note_scan_failed(id).await;
                }
                Err(Unresolved::Refused(why)) => {
                    tracing::warn!(worktree = %id, reason = %why,
                        "not taking over the git state found at an attached worktree's path");
                    self.mark_missing(id).await;
                }
            }
        }
        drop(resolved);
        self.ensure_watchers(
            commons.iter().cloned().map(WatchTarget::Repo).collect(),
            WatchUrgency::Boot,
        )
        .await;
        for (id, _, common) in &claimed {
            self.ensure_user_diff_base_for_id(common, *id).await;
        }
        for (id, path, _) in claimed {
            // Its fingerprint (if any) was taken from the old location.
            self.scheduler.mark_dirty(id, path, Priority::Background);
        }
    }

    /// The vetting context of every project these rows belong to.
    async fn vetters(&self, rows: &[(WorktreeId, PathBuf)]) -> HashMap<ProjectId, Arc<Vetter>> {
        let projects: HashSet<ProjectId> = {
            let st = self.state.read();
            rows.iter()
                .filter_map(|(id, _)| Some(st.get(*id)?.row.project_id))
                .collect()
        };
        let fleet_dirs = self.fleet_dirs().await;
        let mut out = HashMap::with_capacity(projects.len());
        for id in projects {
            match self.project(id).await {
                Ok(project) => {
                    let local_common = self.local_common(&project).await;
                    out.insert(
                        id,
                        Arc::new(Vetter {
                            project,
                            local_common,
                            fleet_dirs: fleet_dirs.clone(),
                        }),
                    );
                }
                Err(e) => {
                    tracing::warn!(project = %id, error = %e.message, "could not look up a project");
                }
            }
        }
        out
    }

    /// Probes one worktree and vets what git says.
    async fn resolve_row(
        &self,
        vetters: &HashMap<ProjectId, Arc<Vetter>>,
        id: WorktreeId,
        path: &Path,
    ) -> (WorktreeId, Result<Attachment, Unresolved>) {
        let known = {
            let st = self.state.read();
            st.get(id).map(|e| (e.row.project_id, e.attachment.clone()))
        };
        let Some((project, old)) = known else {
            return (id, Err(Unresolved::Gone));
        };
        let Some(vetter) = vetters.get(&project) else {
            return (id, Err(Unresolved::Gone));
        };
        let probe = match attach::probe(&self.deps.git, path, Priority::Background).await {
            Ok(probe) => probe,
            Err(e) => return (id, Err(Unresolved::Probe(e))),
        };
        let vetted = self.vet(vetter, path, &probe, old.as_ref()).await;
        (id, vetted.map_err(Unresolved::Refused))
    }

    /// The rules an attach request applies, applied again to a re-resolved
    /// location: the recorded path is still canonical, nothing is inside
    /// fleet's own directories, and the repository is the one the worktree was
    /// attached from or still belongs to the project.
    async fn vet(
        &self,
        vetter: &Vetter,
        path: &Path,
        probe: &Probe,
        old: Option<&Attachment>,
    ) -> Result<Attachment, Refusal> {
        let canonical = tokio::fs::canonicalize(path).await.ok();
        let is_canonical = match canonical.as_deref() {
            Some(real) => {
                #[cfg(windows)]
                {
                    let exact_ok = super::identity::ExactNormPath::from_path(real)
                        == super::identity::ExactNormPath::from_path(path);
                    if exact_ok {
                        let (r_real, r_path) = tokio::join!(
                            ResolvedPath::resolve_async(real),
                            ResolvedPath::resolve_async(path),
                        );
                        matches!(r_real.probe(), super::identity::DirProbe::Live { .. })
                            && super::identity::compare_dir_probes(&r_real, &r_path)
                                == super::identity::DirMatch::Same
                    } else {
                        false
                    }
                }
                #[cfg(not(windows))]
                {
                    real == path
                }
            }
            None => false,
        };
        if !is_canonical {
            return Err(Refusal::NotCanonical(path.to_owned()));
        }
        for inside in [path, probe.common_dir.as_path()] {
            if inside_any_async(inside, &vetter.fleet_dirs).await {
                return Err(Refusal::InsideFleetDirs(inside.to_owned()));
            }
        }
        let same_repository = match old {
            Some(old) => super::same_dir_identity_async(&old.common, &probe.common_dir).await,
            None => false,
        };
        if !same_repository
            && self
                .check_belongs(&vetter.project, vetter.local_common.as_deref(), path, probe)
                .await
                .is_err()
        {
            return Err(Refusal::ForeignRepository(vetter.project.slug.to_string()));
        }
        let common_resolved = ResolvedPath::resolve_async(&probe.common_dir).await;
        Ok(Attachment::new(common_resolved, probe.admin_name()))
    }

    /// Takes over a vetted location: claims it (no other row may hold it) and
    /// persists it; the checkout's path if it was taken. Its watcher and its
    /// scan are the caller's to start, in that order.
    async fn claim_resolved(self: &Arc<Self>, id: WorktreeId, new: Attachment) -> Option<PathBuf> {
        let claimed = {
            let mut st = self.state.write();
            let path = st.get(id).map(|e| e.row.path.clone());
            path.map(|path| {
                let claim = st.claim_attachment(id, new.clone());
                if claim.as_ref().is_ok_and(|old| {
                    old.as_ref().is_none_or(|old| {
                        !same_resolved_slot(&old.common_resolved, &new.common_resolved)
                    })
                }) && let Some(entry) = st.get_mut(id)
                {
                    // A cache key is meaningful only inside its repository.
                    // Keep the published diff until the next scan replaces it.
                    entry.diff_cache = fleet_git::DiffCache::default();
                    entry.diff_base = None;
                    entry.base_ahead = None;
                    entry.diff_base_ready = false;
                    entry.diff_local_ref = None;
                    entry.diff_tracked_local_ref = None;
                }
                (path, claim)
            })
        };
        let (path, claim) = claimed?;
        let old = match claim {
            Ok(old) => old,
            Err(holder) => {
                let why = Refusal::Taken(holder);
                tracing::warn!(worktree = %id, reason = %why,
                    "not taking over the git state found at an attached worktree's path");
                self.mark_missing(id).await;
                return None;
            }
        };
        if old.as_ref() != Some(&new) {
            let cmd = WriteCmd::SetWorktreeGit {
                id,
                common: new.common.clone(),
                admin: new.admin.to_string(),
            };
            // A failed write only costs a `rev-parse` at the next start.
            if let Err(e) = self.deps.store.write(cmd).await {
                tracing::warn!(worktree = %id, error = %e,
                    "could not record where the worktree keeps its git state");
            }
            if let Some(old) = old {
                self.release_repo_watcher(&old.common).await;
            }
        }
        Some(path)
    }

    /// After boot, before any scan: compares every recorded attachment with
    /// its checkout's `.git` (see the module docs). A checkout that is gone is
    /// marked missing; one whose `.git` leads elsewhere is returned for
    /// [`Inner::resolve_rows`]. Both are held back from the initial scan.
    /// Cheap when nothing changed: no process is started.
    pub(super) async fn link_check(self: &Arc<Self>) -> Revalidated {
        let targets: Vec<((WorktreeId, PathBuf), (PathBuf, Attachment))> = {
            let st = self.state.read();
            st.iter()
                .filter(|e| {
                    e.row.origin.is_attached() && matches!(e.row.state, WorktreeState::Ready)
                })
                .filter_map(|e| {
                    Some((
                        (e.row.id, e.row.path.clone()),
                        (e.row.path.clone(), e.attachment.clone()?),
                    ))
                })
                .collect()
        };
        let mut out = Revalidated::default();
        for ((id, path), verdict) in check_each(targets, stale, CHECK_DEADLINE).await {
            match verdict {
                Some(None) => {}
                Some(Some(Stale::Gone)) => {
                    out.held.insert(id);
                    self.mark_missing(id).await;
                }
                Some(Some(Stale::Moved)) => {
                    out.held.insert(id);
                    out.moved.push((id, path));
                }
                None => {
                    tracing::warn!(worktree = %id, path = %path.display(),
                        "checking the checkout took too long; not scanning it now");
                    out.held.insert(id);
                }
            }
        }
        out
    }

    /// Re-resolves the worktrees [`Inner::link_check`] found moved.
    pub(super) async fn resolve_moved(self: &Arc<Self>, found: Revalidated) {
        self.resolve_rows(found.moved).await;
    }

    async fn refresh_scope_identity(&self, scope: &Scope) -> Scope {
        match scope {
            Scope::Repo(resolved) => {
                let fresh = ResolvedPath::resolve_async(resolved.as_path()).await;
                self.state.write().reconcile_attached_common(&fresh);
                Scope::Repo(fresh)
            }
            Scope::All | Scope::Project(_) => scope.clone(),
        }
    }

    /// Once every watcher is up: reads the fingerprint of every worktree
    /// whose status was adopted (or scanned) before that point, and queues a
    /// scan for each one that moved. Together with the watchers this leaves no
    /// window in which a change goes unreported. Four `stat`s per worktree, no
    /// git process.
    pub(super) async fn recheck_adopted(
        self: &Arc<Self>,
        held: &HashSet<WorktreeId>,
        scope: &Scope,
    ) {
        // (admin dir, checkout, the fingerprint that was adopted)
        type Adopted = (PathBuf, PathBuf, Fingerprint);
        let targets: Vec<((WorktreeId, PathBuf), Adopted)> = {
            let st = self.state.read();
            let collect_entry = |e: &super::index::Entry| {
                if !matches!(e.row.state, WorktreeState::Ready) || held.contains(&e.row.id) {
                    return None;
                }
                let admin_dir = if e.row.origin.is_attached() {
                    let a = e.attachment.as_ref()?;
                    attach::admin_dir(&a.common, &a.admin)
                } else {
                    let mirror = self.deps.paths.mirror(e.row.project_id);
                    worktree::admin_dir(&mirror, e.admin.as_ref()?)
                };
                Some((
                    (e.row.id, e.row.path.clone()),
                    (admin_dir, e.row.path.clone(), e.fingerprint?),
                ))
            };
            if let Scope::Repo(resolved) = scope {
                st.attached_in_resolved(resolved)
                    .into_iter()
                    .filter_map(|id| collect_entry(st.get(id)?))
                    .collect()
            } else {
                st.iter()
                    .filter(|e| scope.contains(e))
                    .filter_map(collect_entry)
                    .collect()
            }
        };
        for ((id, path), changed) in check_each(targets, fingerprint_moved, CHECK_DEADLINE).await {
            if changed == Some(true) {
                self.scheduler.mark_dirty(id, path, Priority::Background);
            }
        }
    }

    /// Catches up a watcher that became live after its batch stopped waiting.
    /// Refreshes repository tracking first to cover missed default/upstream
    /// ref moves, then checks worktree fingerprints through [`Self::catch_up`].
    /// The periodic unproven-stream sweep remains metadata-only.
    pub(super) async fn catch_up_late(self: &Arc<Self>, scope: Scope) {
        let scope = self.refresh_scope_identity(&scope).await;
        match &scope {
            // Boot's `All` pass reads tracking itself.
            Scope::All => {}
            Scope::Project(project) => {
                self.refresh_tracking(*project, &self.deps.paths.mirror(*project), true)
                    .await;
            }
            Scope::Repo(resolved) => {
                self.refresh_user_tracking(resolved.as_path(), true).await;
            }
        }
        self.catch_up(scope).await;
    }

    /// Rechecks fingerprints only for `scope`, queuing scans for changed or
    /// unverified worktrees. Concurrent requests coalesce into one extra pass;
    /// unchanged entries spawn no git. Late startup uses [`Self::catch_up_late`]
    /// to cover repository ref changes before entering this metadata pass.
    pub(super) async fn catch_up(self: &Arc<Self>, scope: Scope) {
        // Dropping the run (this future cancelled) frees the scope.
        let Some(mut run) = self.catching_up.enter(scope.clone()) else {
            return;
        };
        loop {
            let active = self.refresh_scope_identity(&scope).await;
            self.recheck_adopted(&HashSet::new(), &active).await;
            let unverified: Vec<(WorktreeId, PathBuf)> = {
                let st = self.state.read();
                let ready_unverified = |e: &super::index::Entry| {
                    (matches!(e.row.state, WorktreeState::Ready) && e.fingerprint.is_none())
                        .then(|| (e.row.id, e.row.path.clone()))
                };
                if let Scope::Repo(resolved) = &active {
                    st.attached_in_resolved(resolved)
                        .into_iter()
                        .filter_map(|id| ready_unverified(st.get(id)?))
                        .collect()
                } else {
                    st.iter()
                        .filter(|e| active.contains(e))
                        .filter_map(ready_unverified)
                        .collect()
                }
            };
            for (id, path) in unverified {
                self.scheduler.mark_dirty(id, path, Priority::Background);
            }
            if !run.again() {
                break;
            }
        }
    }

    /// Whether attached worktree `id`'s checkout no longer matches its record
    /// (so a status just read from it describes something else, or nothing).
    pub(super) async fn stale_link(&self, id: WorktreeId) -> Option<(PathBuf, Stale)> {
        let (path, attachment) = {
            let st = self.state.read();
            let e = st.get(id)?;
            if !e.row.origin.is_attached() {
                return None;
            }
            // No vetted location yet (a row from before migration 0009 that
            // has not been resolved): there is nothing to compare, so resolve
            // it instead of trusting what a scan found.
            let Some(attachment) = e.attachment.clone() else {
                return Some((e.row.path.clone(), Stale::Moved));
            };
            (e.row.path.clone(), attachment)
        };
        let checked = check_each(
            vec![((), (path.clone(), attachment))],
            stale,
            CHECK_DEADLINE,
        )
        .await;
        checked
            .into_iter()
            .next()
            .and_then(|((), verdict)| verdict.flatten())
            .map(|why| (path, why))
    }

    /// Acts on [`Inner::stale_link`]: a checkout that is gone is marked, one
    /// that moved is re-resolved (and vetted) in the background.
    pub(super) async fn handle_stale_link(
        self: &Arc<Self>,
        id: WorktreeId,
        path: PathBuf,
        why: Stale,
    ) {
        match why {
            Stale::Gone => self.mark_missing(id).await,
            Stale::Moved => {
                let inner = Arc::clone(self);
                tokio::spawn(async move { inner.resolve_rows(vec![(id, path)]).await });
            }
        }
    }

    /// A scan of attached worktree `id` failed: if the checkout (or its git
    /// state) is gone, mark it; any other failure leaves the status alone.
    pub(super) async fn note_scan_failed(&self, id: WorktreeId) {
        let path = {
            let st = self.state.read();
            st.get(id)
                .filter(|e| {
                    e.row.origin.is_attached() && matches!(e.row.state, WorktreeState::Ready)
                })
                .map(|e| e.row.path.clone())
        };
        let Some(path) = path else { return };
        let gone = check_each(vec![((), path)], checkout_gone, CHECK_DEADLINE).await;
        if gone.into_iter().next().and_then(|((), g)| g) == Some(true) {
            self.mark_missing(id).await;
        }
    }

    /// Marks attached worktree `id` as having lost its checkout: the last
    /// status stays, flagged `missing`, with the fingerprint of whatever is
    /// left so that the next start adopts this without a scan. Never touches
    /// the disk.
    pub(super) async fn mark_missing(&self, id: WorktreeId) {
        let target = {
            let st = self.state.read();
            st.get(id)
                .filter(|e| {
                    e.row.origin.is_attached() && matches!(e.row.state, WorktreeState::Ready)
                })
                .map(|e| (e.row.path.clone(), e.attachment.clone()))
        };
        let Some((path, attachment)) = target else {
            return;
        };
        let fingerprint = match attachment {
            Some(a) => tokio::task::spawn_blocking(move || {
                Fingerprint::read(&attach::admin_dir(&a.common, &a.admin), &path)
            })
            .await
            .ok(),
            None => None,
        };
        let (event, project) = {
            let mut st = self.state.write();
            let Some(entry) = st.get_mut(id) else { return };
            if entry
                .status
                .as_ref()
                .is_some_and(|s| s.missing && s.diff.is_none())
            {
                return;
            }
            let status = entry.status.get_or_insert_with(WorktreeStatus::default);
            status.missing = true;
            status.diff = None;
            status.observed_at = Some(Timestamp::now());
            entry.fingerprint = fingerprint;
            (
                EventBody::WorktreeStatus {
                    id,
                    project: entry.row.project_id,
                    status: status.clone(),
                },
                entry.row.project_id,
            )
        };
        tracing::info!(worktree = %id, "attached worktree's checkout is missing");
        self.snapshots.mark(project);
        self.deps.bus.publish(event);
    }
}

/// Whether the fingerprint of a worktree is no longer the adopted one.
fn fingerprint_moved((admin, checkout, adopted): (PathBuf, PathBuf, Fingerprint)) -> bool {
    Fingerprint::read(&admin, &checkout) != adopted
}

/// Whether the checkout's `.git` is gone or leads nowhere.
#[expect(
    clippy::needless_pass_by_value,
    reason = "`check_each` hands each item to the blocking pool by value"
)]
fn checkout_gone(path: PathBuf) -> bool {
    matches!(
        attach::resolve_link(&path),
        CheckoutLink::Missing | CheckoutLink::Broken
    )
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    #[tokio::test]
    async fn one_slow_checkout_does_not_hold_up_the_rest() {
        fn check(millis: u64) -> u64 {
            std::thread::sleep(Duration::from_millis(millis));
            millis
        }
        let started = Instant::now();
        let items = vec![("slow", 3_000), ("a", 0), ("b", 0), ("c", 10)];
        let out: HashMap<_, _> = check_each(items, check, Duration::from_millis(200))
            .await
            .into_iter()
            .collect();
        assert_eq!(out["slow"], None, "past its deadline");
        assert_eq!((out["a"], out["b"], out["c"]), (Some(0), Some(0), Some(10)));
        assert!(
            started.elapsed() < Duration::from_millis(1_500),
            "the batch waited for the slow one: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn a_record_is_valid_only_while_the_checkouts_git_leads_to_it() {
        let tmp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let common = root.join("repo/.git");
        std::fs::create_dir_all(common.join("worktrees/feat")).unwrap();
        let checkout = root.join("feat");
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::write(
            checkout.join(".git"),
            format!("gitdir: {}\n", common.join("worktrees/feat").display()),
        )
        .unwrap();
        let record =
            |admin: &str| Attachment::new(ResolvedPath::from_unprobed(&common), admin.into());
        assert_eq!(stale((checkout.clone(), record("feat"))), None);
        assert_eq!(
            stale((checkout.clone(), record("pruned-and-re-added"))),
            Some(Stale::Moved)
        );
        assert_eq!(
            stale((root.join("gone"), record("feat"))),
            Some(Stale::Gone)
        );
        // An unrelated repository put at the same path: its `.git` is a
        // directory that is not the recorded admin dir.
        std::fs::remove_file(checkout.join(".git")).unwrap();
        std::fs::create_dir_all(checkout.join(".git")).unwrap();
        assert_eq!(stale((checkout, record("feat"))), Some(Stale::Moved));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn vet_accepts_case_and_verbatim_variants_and_rejects_foreign_repo() {
        use super::super::windows_tests::{
            open_test_kernel, test_project, toggle_ascii_case, verbatim_form,
        };

        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("fleet-home");
        let kernel = open_test_kernel(&home).await;
        let inner = &kernel.worktrees.inner;

        let (repo_root, checkout) = (
            tmp.path().join("user-repo"),
            tmp.path().join("user-checkout"),
        );
        let (common, admin_dir) = (
            repo_root.join(".git"),
            repo_root.join(".git/worktrees/feat"),
        );
        std::fs::create_dir_all(&admin_dir).unwrap();
        std::fs::create_dir_all(&checkout).unwrap();

        let (c_co, c_common, c_admin) = (
            std::fs::canonicalize(&checkout).unwrap(),
            std::fs::canonicalize(&common).unwrap(),
            std::fs::canonicalize(&admin_dir).unwrap(),
        );
        let vetter = Vetter {
            project: test_project("demo", repo_root, home.join("mirrors/demo.git"), None),
            local_common: None,
            fleet_dirs: vec![std::fs::canonicalize(&home).unwrap()],
        };
        let probe = Probe {
            toplevel: c_co.clone(),
            git_dir: c_admin,
            common_dir: c_common.clone(),
        };
        let old = Attachment::new(
            ResolvedPath::resolve_async(toggle_ascii_case(&c_common)).await,
            "feat".into(),
        );
        let v_co = verbatim_form(&c_co);
        let vetted = inner.vet(&vetter, &v_co, &probe, Some(&old)).await.unwrap();
        assert_eq!(vetted.admin.as_str(), "feat");
        assert!(super::super::path_eq(&vetted.common, &c_common));
        assert!(matches!(
            inner
                .vet(&vetter, &toggle_ascii_case(&c_co), &probe, Some(&old))
                .await,
            Err(Refusal::NotCanonical(_))
        ));

        let foreign = Probe {
            common_dir: verbatim_form(&tmp.path().join("other-repo/.git")),
            ..probe.clone()
        };
        assert!(matches!(
            inner.vet(&vetter, &v_co, &foreign, Some(&old)).await,
            Err(Refusal::ForeignRepository(_))
        ));

        let inside = home.join("inside-wt");
        std::fs::create_dir_all(&inside).unwrap();
        let inside_c = std::fs::canonicalize(&inside).unwrap();
        assert!(matches!(
            inner.vet(&vetter, &inside_c, &probe, Some(&old)).await,
            Err(Refusal::InsideFleetDirs(_))
        ));
        kernel.shutdown().await;
    }
}
