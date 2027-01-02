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
//! the user's). A checkout that the system does not let Fleet read is marked
//! too. A successful scan of the right checkout clears the mark, so restoring
//! the directory (or the access) and refreshing is enough; a session start that
//! the mark refuses asks for one such scan itself.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fleet_core::model::{Project, Worktree, WorktreeState, WorktreeStatus};
use fleet_core::{ProjectId, Timestamp, WorktreeId};
use fleet_git::attach::{self, CheckoutLink, Probe};
use fleet_git::{GitError, Priority, worktree};
use fleet_protocol::event::EventBody;
use fleet_store::WriteCmd;
use futures::StreamExt as _;

use super::Inner;
use super::attach::inside_any_async;
use super::index::Attachment;
use super::snapshot::Fingerprint;
use super::status::{WatchTarget, WatchUrgency};

/// How long the filesystem checks of one checkout may take. A checkout on a
/// dead mount (or anywhere else a `stat` can block) costs its own slot, not
/// the batch.
pub(super) const CHECK_DEADLINE: Duration = Duration::from_secs(5);
/// Checkouts checked at once.
pub(super) const CHECK_CONCURRENCY: usize = 16;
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
            let run = tokio::task::spawn_blocking(move || check(item));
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
    #[cfg(windows)]
    match crate::projects::canonicalize_local_sync(&checkout, true) {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Some(Stale::Gone),
        _ => return Some(Stale::Moved),
    }
    match attach::resolve_link(&checkout) {
        CheckoutLink::Missing => Some(Stale::Gone),
        CheckoutLink::GitDir(dir)
            if dir == attach::admin_dir(&attachment.common, &attachment.admin) =>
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
    #[cfg(windows)]
    #[error("Fleet cannot verify {} as a local path", .0.display())]
    NonLocal(PathBuf),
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

async fn check_canonical(p: &Path) -> Result<(), Refusal> {
    match crate::projects::canonicalize_path(p).await {
        Ok(c) if c == p => Ok(()),
        #[cfg(windows)]
        Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => Err(Refusal::NonLocal(p.into())),
        _ => Err(Refusal::NotCanonical(p.into())),
    }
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
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum Scope {
    /// Every worktree (boot, once all watchers are up).
    All,
    /// The owned worktrees of a project (its mirror watcher).
    Project(ProjectId),
    /// The attached worktrees of a user repository (by common dir).
    Repo(PathBuf),
}

impl Scope {
    /// Whether the worktree is one this scope covers.
    pub(super) fn contains(&self, e: &super::index::Entry) -> bool {
        match self {
            Self::All => true,
            Self::Project(p) => e.row.project_id == *p && !e.row.origin.is_attached(),
            Self::Repo(common) => e.attachment.as_ref().is_some_and(|a| a.common == *common),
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
                    #[cfg(windows)]
                    if matches!(why, Refusal::NonLocal(_)) {
                        if let Some(e) = self.state.write().get_mut(id) {
                            (e.refused, e.fingerprint) = (true, None);
                        }
                        continue;
                    }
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
        // The fingerprints (if any) were taken from the old locations.
        let claimed = claimed.into_iter().map(|(id, path, _)| (id, path));
        self.mark_group("claimed", 0, claimed.collect());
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
        #[cfg(windows)]
        if let Err(e) = check_canonical(path).await.map_err(Unresolved::Refused) {
            return (id, Err(e));
        }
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
        check_canonical(path).await?;
        #[cfg(windows)]
        for p in [&probe.git_dir, &probe.common_dir] {
            check_canonical(p).await?;
        }
        for inside in [path, probe.common_dir.as_path()] {
            if inside_any_async(inside, &vetter.fleet_dirs).await {
                return Err(Refusal::InsideFleetDirs(inside.to_owned()));
            }
        }
        let same_repository = old.is_some_and(|o| o.common == probe.common_dir);
        if !same_repository
            && self
                .check_belongs(&vetter.project, vetter.local_common.as_deref(), path, probe)
                .await
                .is_err()
        {
            return Err(Refusal::ForeignRepository(vetter.project.slug.to_string()));
        }
        Ok(Attachment {
            common: probe.common_dir.clone(),
            admin: probe.admin_name(),
        })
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
                if claim
                    .as_ref()
                    .is_ok_and(|old| old.as_ref().is_none_or(|old| old.common != new.common))
                    && let Some(entry) = st.get_mut(id)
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

    pub(super) async fn retry_admins(self: Arc<Self>, ids: Vec<WorktreeId>) {
        use WorktreeState::{Archived, Failed};

        let signal = self.state.read().admin_changed.clone();
        let start = tokio::time::Instant::now();
        let retry = async {
            let mut delays = [5, 30, 120].into_iter().peekable();
            loop {
                let changed = signal.notified();
                let mut groups = HashMap::<ProjectId, Vec<Worktree>>::new();
                {
                    let st = self.state.read();
                    for entry in ids.iter().filter_map(|id| st.get(*id)) {
                        let row = &entry.row;
                        let active = !matches!(row.state, Archived | Failed { .. });
                        if active && row.origin.is_owned() && entry.admin.is_none() {
                            groups.entry(row.project_id).or_default().push(row.clone());
                        }
                    }
                }
                if groups.is_empty() {
                    return;
                }
                let Some(&secs) = delays.peek() else {
                    let count: usize = groups.values().map(Vec::len).sum();
                    tracing::warn!(count, "managed worktrees still lack registration names");
                    return;
                };
                let at = start + Duration::from_secs(secs);
                if at > tokio::time::Instant::now() {
                    tokio::select! { () = changed => (), () = tokio::time::sleep_until(at) => () }
                    continue;
                }
                delays.next();
                for (id, mut rows) in groups {
                    rows.retain(|row| row.state == WorktreeState::Ready);
                    if rows.is_empty() {
                        continue;
                    }
                    let mut targets: Vec<_> = rows.iter().map(|r| (r.id, r.path.clone())).collect();
                    self.restore_admins(id, rows).await;
                    targets.retain(|(id, _)| {
                        let st = self.state.read();
                        st.get(*id)
                            .is_some_and(|e| e.admin.is_some() && e.fingerprint.is_none())
                    });
                    self.mark_group("unverified", 0, targets);
                }
            }
        };
        self.deps.shutdown.run_until_cancelled(retry).await;
    }

    async fn restore_admins(&self, id: ProjectId, rows: Vec<Worktree>) {
        use super::boot::{admin_path_key, index_admins};

        let Ok(project) = self.ready_project(id).await else {
            return;
        };
        let mut skipped = None;
        let listing = worktree::discover_admin_dirs(&project.mirror_path, &mut skipped, false);
        let Ok(Ok(list)) = tokio::time::timeout(CHECK_DEADLINE, listing).await else {
            return;
        };
        let mut admins = index_admins(list, &rows);
        let mut checks = Vec::new();
        let project = &project;
        for row in rows {
            let Some(name) = admins.remove(&admin_path_key(&row.path)).flatten() else {
                continue;
            };
            checks.push(async move {
                let proof = self.owned_admin(project, &row);
                let expected = worktree::admin_dir(&self.deps.paths.mirror(id), &name);
                let result = tokio::time::timeout(CHECK_DEADLINE, proof).await;
                if !matches!(result, Ok(Some(dir)) if admin_path_key(&dir) == admin_path_key(&expected))
                {
                    return;
                }
                let mut st = self.state.write();
                if st.by_admin(id, &name).is_none()
                    && st.owned_at_path(&row.path) == Some(row.id)
                    && let Some(entry) = st.get(row.id)
                    && entry.row == row
                    && entry.admin.is_none()
                    && !entry.busy
                    && !entry.draining
                {
                    st.set_admin(row.id, Some(name));
                }
            });
        }
        let stream = futures::stream::iter(checks).buffer_unordered(CHECK_CONCURRENCY);
        stream.collect::<()>().await;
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
        let mut missing = HashMap::<ProjectId, Vec<Worktree>>::new();
        let targets: Vec<((WorktreeId, PathBuf), Adopted)> = {
            let st = self.state.read();
            st.iter()
                .filter(|e| matches!(e.row.state, WorktreeState::Ready))
                .filter(|e| !held.contains(&e.row.id))
                .filter(|e| scope.contains(e))
                .filter_map(|e| {
                    let admin_dir = if e.row.origin.is_attached() {
                        let a = e.attachment.as_ref()?;
                        attach::admin_dir(&a.common, &a.admin)
                    } else {
                        let Some(name) = &e.admin else {
                            let row = &e.row;
                            missing.entry(row.project_id).or_default().push(row.clone());
                            return None;
                        };
                        let mirror = self.deps.paths.mirror(e.row.project_id);
                        worktree::admin_dir(&mirror, name)
                    };
                    Some((
                        (e.row.id, e.row.path.clone()),
                        (admin_dir, e.row.path.clone(), e.fingerprint?),
                    ))
                })
                .collect()
        };
        let checked = check_each(targets, fingerprint_moved, CHECK_DEADLINE).await;
        let moved = checked
            .into_iter()
            .filter(|(_, moved)| *moved == Some(true));
        self.mark_group("moved", 0, moved.map(|(target, _)| target).collect());
        for (id, rows) in missing {
            self.restore_admins(id, rows).await;
        }
    }

    /// Catches up a watcher that became live after its batch stopped waiting.
    /// Refreshes repository tracking first to cover missed default/upstream
    /// ref moves, then checks worktree fingerprints through [`Self::catch_up`].
    /// The periodic unproven-stream sweep remains metadata-only.
    pub(super) async fn catch_up_late(self: &Arc<Self>, scope: Scope) {
        match &scope {
            // Boot's `All` pass reads tracking itself.
            Scope::All => {}
            Scope::Project(project) => {
                self.refresh_tracking(*project, &self.deps.paths.mirror(*project), true)
                    .await;
            }
            Scope::Repo(common) => {
                self.refresh_user_tracking(common, true).await;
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
            self.recheck_adopted(&HashSet::new(), &scope).await;
            let unverified: Vec<(WorktreeId, PathBuf)> = {
                let st = self.state.read();
                st.iter()
                    .filter(|e| matches!(e.row.state, WorktreeState::Ready))
                    .filter(|e| e.fingerprint.is_none() && scope.contains(e))
                    .map(|e| (e.row.id, e.row.path.clone()))
                    .collect()
            };
            self.mark_group("unverified", 0, unverified);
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
    #[cfg(windows)]
    if let Err(e) = crate::projects::canonicalize_local_sync(&path, true) {
        return e.kind() == std::io::ErrorKind::NotFound;
    }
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
    async fn registration_retries_end_on_removal_exhaustion_and_shutdown() {
        let home = crate::test_tempdir::tempdir().unwrap();
        let kernel = crate::test_support::open(
            crate::Paths::new(home.path().canonicalize().unwrap()),
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::default(),
        )
        .await
        .unwrap();
        kernel.worktrees.wait_ready().await.unwrap();
        let inner = &kernel.worktrees.inner;
        let path = inner.deps.paths.worktrees.join("demo/test");
        let insert = || {
            let id = WorktreeId::new();
            let row = serde_json::json!({
                "id": id, "project_id": ProjectId::new(), "slug": "test", "branch": "topic",
                "base_ref": "refs/heads/main", "path": path, "origin": "owned",
                "state": WorktreeState::Ready, "created_at": 1
            });
            let row = serde_json::from_value(row).unwrap();
            inner.state.write().insert(row, None);
            id
        };
        tokio::time::pause();
        let id = insert();
        let mut removed = std::pin::pin!(inner.clone().retry_admins(vec![id]));
        assert!(futures::poll!(&mut removed).is_pending());
        inner.state.write().remove(id).unwrap();
        assert!(futures::poll!(&mut removed).is_ready());
        assert!(inner.state.read().get(id).is_none());

        let id = insert();
        let project = inner.state.read().get(id).unwrap().row.project_id;
        let mirror = inner.deps.paths.mirror(project);
        let record = serde_json::json!({
            "id": project, "slug": "demo", "name": "demo", "mirror_path": mirror,
            "source": {"kind": "local", "path": path}, "default_branch": "main", "created_at": 1
        });
        let write = WriteCmd::UpsertProject(serde_json::from_value(record).unwrap());
        inner.deps.store.write(write).await.unwrap();
        let admin = mirror.join("worktrees/test");
        std::fs::create_dir_all(&admin).unwrap();
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join(".git"), format!("gitdir: {}", admin.display())).unwrap();
        std::fs::write(admin.join("gitdir"), path.join(".git").to_str().unwrap()).unwrap();
        let mut last = inner.state.read().get(id).unwrap().row.clone();
        last.id = WorktreeId::new();
        last.slug = fleet_core::Slug::parse("last").unwrap();
        last.path.set_file_name("last");
        inner.state.write().insert(last.clone(), None);
        let mut refused = std::pin::pin!(inner.clone().retry_admins(vec![id, last.id]));
        assert!(futures::poll!(&mut refused).is_pending());
        inner.state.write().get_mut(id).unwrap().row.state = WorktreeState::Removing {
            op: fleet_core::OperationId::new(),
        };
        tokio::time::advance(Duration::from_secs(6)).await;
        assert!(futures::poll!(&mut refused).is_pending());
        inner.state.write().get_mut(id).unwrap().row.state = WorktreeState::Ready;
        tokio::time::advance(Duration::from_secs(25)).await;
        let started = Instant::now();
        while inner.state.read().get(id).unwrap().admin.is_none() {
            assert!(futures::poll!(&mut refused).is_pending(), "third retry due");
            assert!(started.elapsed() < Duration::from_secs(10));
            tokio::task::yield_now().await;
        }
        let dir = mirror.join("worktrees/last");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&last.path).unwrap();
        let dotgit = last.path.join(".git");
        std::fs::write(&dotgit, format!("gitdir: {}", dir.display())).unwrap();
        std::fs::write(dir.join("gitdir"), dotgit.to_str().unwrap()).unwrap();
        tokio::time::advance(Duration::from_secs(90)).await;
        while futures::poll!(&mut refused).is_pending() {
            assert!(started.elapsed() < Duration::from_secs(10));
            tokio::task::yield_now().await;
        }
        let (restored, _) = inner.state.write().remove(id).unwrap();
        assert_eq!(restored.admin.as_deref(), Some("test"));
        let (last, _) = inner.state.write().remove(last.id).unwrap();
        assert_eq!(last.admin.as_deref(), Some("last"));

        let id = insert();
        let mut exhausted = std::pin::pin!(inner.clone().retry_admins(vec![id]));
        assert!(futures::poll!(&mut exhausted).is_pending());
        tokio::time::advance(Duration::from_secs(119)).await;
        assert!(futures::poll!(&mut exhausted).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        let started = Instant::now();
        while futures::poll!(&mut exhausted).is_pending() {
            assert!(started.elapsed() < Duration::from_secs(10));
            tokio::task::yield_now().await;
        }
        assert!(inner.state.read().get(id).unwrap().admin.is_none());

        tokio::time::resume();
        let mut stopped = std::pin::pin!(inner.clone().retry_admins(vec![id]));
        assert!(futures::poll!(&mut stopped).is_pending());
        tokio::time::timeout(Duration::from_secs(4), kernel.shutdown())
            .await
            .unwrap();
        assert!(futures::poll!(&mut stopped).is_ready());
    }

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
        let record = |admin: &str| Attachment {
            common: common.clone(),
            admin: admin.into(),
        };
        assert_eq!(stale((checkout.clone(), record("feat"))), None);
        assert!(!checkout_gone(checkout.clone()));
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
    async fn windows_vet_refuses_unc_junction_and_keeps_local_target() {
        let (tmp, sup) = (tempfile::tempdir().unwrap(), fleet_proc::Supervisor::new());
        let (tp, mk_l) = (tmp.path(), fleet_core::win_fs::create_ntfs_junction);
        let (dir, uj, lj) = (tp.join("r"), tp.join("u"), tp.join("l"));
        std::fs::create_dir_all(dir.join(".git")).unwrap();
        mk_l(&lj, &dir).unwrap();
        let rj = crate::win_fs::tests::create_raw_ntfs_junction;
        rj(&uj, r"\??\UNC\192.0.2.1\s\r", r"\\192.0.2.1\s\r").unwrap();
        let canon = crate::projects::canonicalize_path(&lj).await.unwrap();
        let paths = crate::config::Paths::new(tp.join("f"));
        let (cfg, drv) = (crate::DaemonConfig::default(), crate::DriverRegistry::new());
        let kn = crate::test_support::open(paths, cfg, drv, sup)
            .await
            .unwrap();
        let js = serde_json::json!({"id":ProjectId::new(),"slug":"d","name":"d","source":{"kind":"local","path":&canon},"local_repo":&canon,"mirror_path":&canon,"default_branch":"main","created_at":0,"state":{"state":"ready"}});
        let (project, git) = (serde_json::from_value(js).unwrap(), canon.join(".git"));
        let vet = Vetter {
            project,
            local_common: None,
            fleet_dirs: vec![],
        };
        let pr = Probe {
            toplevel: canon.clone(),
            git_dir: git.clone(),
            common_dir: git.clone(),
        };
        let old = Attachment {
            common: git,
            admin: ".".into(),
        };
        let bad = kn.worktrees.inner.vet(&vet, &uj, &pr, Some(&old)).await;
        let loc = kn.worktrees.inner.vet(&vet, &lj, &pr, Some(&old)).await;
        let ok = kn.worktrees.inner.vet(&vet, &canon, &pr, Some(&old)).await;
        assert!(matches!(bad, Err(Refusal::NonLocal(_))) && ok.is_ok());
        let msg = bad.unwrap_err().to_string();
        assert!(msg.starts_with("Fleet cannot verify "));
        assert!(matches!(loc, Err(Refusal::NotCanonical(_))));
        let (pid, wid) = (vet.project.id, WorktreeId::new());
        let up = WriteCmd::UpsertProject(vet.project.clone());
        kn.deps.store.write(up).await.unwrap();
        let wj = serde_json::json!({"id":wid,"project_id":pid,"slug":"u","branch":"b","base_ref":"main","path":&uj,"state":{"state":"ready"},"created_at":0,"origin":"attached"});
        let wt = serde_json::from_value(wj).unwrap();
        let wi = &kn.worktrees.inner;
        wi.state.write().insert(wt, None);
        wi.resolve_rows(vec![(wid, uj.clone())]).await;
        assert!(wi.state.read().get(wid).unwrap().status.is_none());
        let vs = HashMap::from([(pid, Arc::new(vet))]);
        let (_, rr) = kn.worktrees.inner.resolve_row(&vs, wid, &uj).await;
        let (_, lrr) = kn.worktrees.inner.resolve_row(&vs, wid, &lj).await;
        let refused = matches!(rr, Err(Unresolved::Refused(Refusal::NonLocal(_))));
        let lref = matches!(lrr, Err(Unresolved::Refused(Refusal::NotCanonical(_))));
        let el = fleet_core::win_fs::ensure_local_drive_letter;
        let nm = |d: &u8| el(*d).is_err_and(|e| e.to_string() == "drive not mounted");
        let drv = (b'M'..=b'Z').rev().find(nm).unwrap();
        let md = PathBuf::from(format!(r"{}:\missing-wt", char::from(drv)));
        let (vj, vt) = (tp.join("v"), crate::win_fs::tests::vol_guid_target(&dir));
        rj(&vj, &vt, &vt).unwrap();
        let vbad = kn.worktrees.inner.vet(&vs[&pid], &vj, &pr, Some(&old));
        let (_, vrr) = kn.worktrees.inner.resolve_row(&vs, wid, &vj).await;
        assert!(matches!(vbad.await, Err(Refusal::NonLocal(_))));
        let vref = matches!(vrr, Err(Unresolved::Refused(Refusal::NonLocal(_))));
        assert!(refused && lref && vref && stale((uj.clone(), old.clone())) == Some(Stale::Moved));
        assert!(stale((lj.clone(), old.clone())).is_none() && !checkout_gone(lj));
        kn.worktrees.wait_ready().await.unwrap();
        let [w2, wb] = ["w2", "wb"].map(|s| tp.join(s));
        let cm = "-c|user.name=t|-c|user.email=t@t|commit|--allow-empty|-m|i";
        for s in ["init|-b|main", cm, "worktree|add|-b|w|../w2"] {
            let call = fleet_git::GitCall::new(s.split('|')).cwd(&dir);
            kn.deps.git.run(call).await.unwrap();
        }
        let (w2c, mut b) = (std::fs::canonicalize(&w2).unwrap(), pr);
        for p in [vj.join(".git"), uj.join(".git")] {
            (b.git_dir, b.common_dir) = (p.clone(), p);
            let r = wi.vet(&vs[&pid], &canon, &b, None).await;
            assert!(matches!(r, Err(Refusal::NonLocal(_))));
        }
        assert!(std::fs::rename(&w2, &wb).is_ok() && rj(&w2, &vt, &vt).is_ok());
        let mut sr = wi.state.read().get(wid).unwrap().row.clone();
        let (mut va, sib) = (old.clone(), WorktreeId::new());
        (sr.id, sr.path, va.common) = (sib, canon.clone(), vj.clone());
        wi.state.write().insert(sr, None);
        wi.state.write().set_attachment(sib, old.clone());
        wi.state.write().set_attachment(wid, va);
        wi.state.write().get_mut(wid).unwrap().row.path = w2c.clone();
        super::super::boot::boot(Arc::clone(wi)).await;
        wi.scheduler.wait_idle().await;
        assert!(wi.repo_watchers.lock().await.keys().eq([&old.common]));
        let rf = || wi.state.read().get(wid).unwrap().refused;
        let g0 = wi.deps.git.stats().spawned_total;
        wi.catch_up(Scope::Repo(vj.clone())).await;
        wi.mark_group("names", 0, vec![(wid, w2c.clone())]);
        wi.scheduler.wait_idle().await;
        assert!(wi.deps.git.stats().spawned_total == g0 && rf());
        kn.worktrees.refresh(vec![wid]).await.unwrap();
        wi.mark_group("names", 0, vec![(wid, w2c), (sib, canon)]);
        wi.scheduler.wait_idle().await;
        let g1 = wi.deps.git.stats().spawned_total;
        assert!(g1 > g0 && rf() && wi.state.read().get(wid).unwrap().status.is_none());
        assert!(std::fs::remove_dir(&w2).is_ok() && std::fs::rename(&wb, &w2).is_ok());
        kn.worktrees.refresh(vec![wid]).await.unwrap();
        assert!(!rf() && wi.deps.git.stats().spawned_total > g1);
        wi.scheduler.wait_idle().await;
        assert!(stale((vj.clone(), old.clone())) == Some(Stale::Moved) && !checkout_gone(vj));
        assert_eq!(stale((tp.join("gone"), old.clone())), Some(Stale::Gone));
        assert_eq!(stale((md.clone(), old)), Some(Stale::Gone));
        assert!(!checkout_gone(uj) && checkout_gone(md));
        kn.shutdown().await;
    }

    #[cfg(windows)]
    #[test]
    fn windows_admin_path_key_matches_unc_and_missing_paths_lexically() {
        use super::super::boot::{admin_path_key, index_admins};

        assert_eq!(
            admin_path_key(Path::new(r"\\?\UNC\Server\Share\Repo\")),
            admin_path_key(Path::new(r"\\server\share\repo"))
        );
        assert_eq!(
            admin_path_key(Path::new(r"\\?\unc\server\share\repo")),
            admin_path_key(Path::new(r"\\server\share\repo"))
        );
        assert_eq!(
            admin_path_key(Path::new(r"\\?\C:\")),
            admin_path_key(Path::new("C:/"))
        );
        let missing = index_admins(vec![("wt".into(), PathBuf::from("Z:/no/such/WT/"))], &[]);
        assert_eq!(
            missing.get(&admin_path_key(Path::new(r"\\?\z:\no\such\wt"))),
            Some(&Some("wt".into()))
        );
        let case_key = admin_path_key(Path::new(r"\\?\Z:\no\such\case"));
        let collided = index_admins(
            vec![
                ("a".into(), PathBuf::from("Z:/no/such/Case")),
                ("b".into(), PathBuf::from(r"\\?\Z:\no\such\case")),
            ],
            &[],
        );
        assert_eq!(collided.get(&case_key), Some(&None));
        let row = |path: &str| -> Worktree {
            let j = serde_json::json!({"id":WorktreeId::new(),"project_id":ProjectId::new(),"slug":"wt","branch":"wt","base_ref":"main","path":path,"origin":"owned","state":WorktreeState::Ready,"created_at":1});
            serde_json::from_value(j).unwrap()
        };
        let row_collided = index_admins(
            vec![("a".into(), PathBuf::from("Z:/no/such/case"))],
            &[row(r"\\?\Z:\no\such\Case"), row(r"\\?\Z:\no\such\case")],
        );
        assert_eq!(row_collided.get(&case_key), Some(&None));
        let expect_case = Some(&Some("case".into()));
        let stale = vec![
            ("case-stale".into(), PathBuf::from("Z:/no/such/Case")),
            ("case".into(), PathBuf::from(r"\\?\Z:\no\such\case")),
        ];
        let rev: Vec<_> = stale.iter().cloned().rev().collect();
        assert_eq!(index_admins(stale, &[]).get(&case_key), expect_case);
        assert_eq!(index_admins(rev, &[]).get(&case_key), expect_case);
        let same = [row(r"\\?\Z:\no\such\case"), row(r"\\?\Z:\no\such\case")];
        let one = vec![("case".into(), PathBuf::from("Z:/no/such/case"))];
        assert_eq!(index_admins(one, &same).get(&case_key), expect_case);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_boot_and_restore_admins_handle_path_forms_and_collisions() {
        use WorktreeState::{Creating, Failed, Ready};

        let home = crate::test_tempdir::tempdir().unwrap();
        let project_id = ProjectId::new();
        let canon = home.path().canonicalize().unwrap();
        let paths = crate::Paths::new(home.path());
        let mirror = crate::Paths::new(&canon).mirror(project_id);
        let git_slash = |path: &Path| {
            fleet_core::file_uri::strip_verbatim(&path.to_string_lossy()).replace('\\', "/")
        };
        let store =
            fleet_store::Store::open(&paths.db, fleet_store::StoreConfig::default()).unwrap();
        let project: Project = serde_json::from_value(serde_json::json!({
            "id": project_id, "slug": "demo", "name": "demo", "mirror_path": mirror,
            "source": {"kind": "local", "path": &canon}, "default_branch": "main", "created_at": 1
        }))
        .unwrap();
        store.write(WriteCmd::UpsertProject(project)).await.unwrap();

        let mut creating_ids: [WorktreeId; 3] = std::array::from_fn(|_| WorktreeId::new());
        creating_ids.sort();
        let creating = || Creating {
            op: fleet_core::OperationId::new(),
        };
        let specs = [
            (creating_ids[0], "good", creating(), &["good"][..], false),
            (creating_ids[1], "dup", creating(), &["d1", "d2"][..], false),
            (creating_ids[2], "half", creating(), &["half"][..], true),
            (WorktreeId::new(), "rdup", Ready, &["r1", "r2"][..], false),
            (WorktreeId::new(), "unmatched", Ready, &[][..], false),
        ];
        let mut rows = Vec::new();
        for (id, slug, state, admins, lock) in specs {
            let checkout = canon.join("worktrees/demo").join(slug);
            std::fs::create_dir_all(&checkout).unwrap();
            if let Some(first) = admins.first() {
                let first_admin = mirror.join("worktrees").join(first);
                std::fs::write(
                    checkout.join(".git"),
                    format!("gitdir: {}\n", git_slash(&first_admin)),
                )
                .unwrap();
            }
            for (idx, name) in admins.iter().enumerate() {
                let admin_dir = mirror.join("worktrees").join(name);
                std::fs::create_dir_all(&admin_dir).unwrap();
                let target = if idx > 0 {
                    git_slash(&checkout).to_uppercase()
                } else {
                    git_slash(&checkout)
                };
                std::fs::write(admin_dir.join("gitdir"), format!("{target}/.git\n")).unwrap();
                if lock {
                    std::fs::write(admin_dir.join("locked"), "initializing").unwrap();
                }
            }
            let row: Worktree = serde_json::from_value(serde_json::json!({
                "id": id, "project_id": project_id, "slug": slug, "branch": slug,
                "base_ref": "main", "path": checkout, "origin": "owned",
                "state": state, "created_at": 1
            }))
            .unwrap();
            store
                .write(WriteCmd::UpsertWorktree(row.clone()))
                .await
                .unwrap();
            rows.push(row);
        }
        std::fs::write(rows[1].path.join("keep"), "1").unwrap();
        drop(store);

        let kernel = crate::test_support::open(
            paths,
            crate::DaemonConfig::default(),
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
        )
        .await
        .unwrap();
        kernel.worktrees.wait_ready().await.unwrap();
        let inner = &kernel.worktrees.inner;
        let snapshot = |idx: usize| {
            let state = inner.state.read();
            let entry = state.get(rows[idx].id).unwrap();
            (
                entry.row.state.clone(),
                entry.admin.clone(),
                entry.status.as_ref().is_some_and(|s| s.missing),
            )
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            while matches!(snapshot(0).0, Creating { .. })
                || matches!(snapshot(2).0, Creating { .. })
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();

        assert_eq!(snapshot(0), (Ready, Some("good".into()), false));
        assert!(matches!(snapshot(2).0, Failed { .. }));
        assert!(matches!(snapshot(1).0, Creating { .. }));
        assert_eq!(snapshot(1).1, None);
        assert!(rows[1].path.join("keep").exists());

        let adopted_good = inner.state.read().get(rows[0].id).unwrap().row.clone();
        inner.state.write().set_admin(rows[0].id, None);
        inner
            .restore_admins(
                project_id,
                vec![adopted_good, rows[3].clone(), rows[4].clone()],
            )
            .await;
        assert_eq!(snapshot(0).1.as_deref(), Some("good"));
        assert!(kernel.worktrees.verify_checkout(rows[0].id).await.is_some());
        for idx in [3, 4] {
            assert_eq!(snapshot(idx), (Ready, None, false));
            assert!(
                kernel
                    .worktrees
                    .verify_checkout(rows[idx].id)
                    .await
                    .is_none()
            );
        }
        assert_eq!(
            crate::canopy::remote::HostedError::Missing.to_string(),
            "This chat is not available."
        );
        kernel.shutdown().await;
    }
}
