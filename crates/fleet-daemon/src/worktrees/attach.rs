//! Attached (existing) worktrees: discovery, attach and detach.
//!
//! The user's own repository is only ever *read*: discovery runs
//! `git worktree list`, validation runs `rev-parse`/`config --get`, and
//! tracking watches the common dir and runs `status` / `for-each-ref`. Fleet
//! never adds, removes or prunes anything there, and detaching only deletes
//! fleet's own row.
//!
//! Nothing here runs unless a client asks: a project is never scanned for
//! existing worktrees as a side effect of being added or of the daemon
//! starting. `discover` is the scan; `attach_many` is "load these scan results
//! into tracking". What a restart needs to know about an attached worktree
//! (where its git state lives) is written together with its row, so booting
//! does not rediscover it (see `resume.rs`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::model::{
    Project, ProjectSource, Worktree, WorktreeCandidate, WorktreeCreation, WorktreeOrigin,
    WorktreeState,
};
use fleet_core::{ProjectId, Slug, Timestamp, WorktreeId, WorktreeLabel};
use fleet_git::attach::{self, Probe};
use fleet_git::{GitCall, Priority};
use fleet_protocol::event::EventBody;
use fleet_protocol::response::{AttachOutcome, AttachResult, WorktreeEntry};
use fleet_store::{StoreError, WriteCmd};
use futures::StreamExt as _;

use super::index::Attachment;
use super::{Inner, map_git};
use crate::error::{ServiceError, ServiceResult};

/// Most candidates one discovery returns (a repository with more linked
/// worktrees is truncated, with a warning).
const MAX_CANDIDATES: usize = 4096;
/// Tries to find a free slug for an attached worktree.
const MAX_SLUG_ATTEMPTS: usize = 8;
/// Branch name recorded for a detached `HEAD`.
const DETACHED: &str = "(detached)";
/// Paths of one attach request validated at once (the runner's own budget
/// bounds the processes this starts).
const PROBE_CONCURRENCY: usize = 16;

/// What one attach request shares across its paths.
struct Batch {
    project: Project,
    /// Common dir of the project's local repository, if it has one.
    local_common: Option<PathBuf>,
    #[cfg(windows)]
    local_common_err: Option<ServiceError>,
    /// `$FLEET_HOME` and the runtime dir.
    fleet_dirs: Vec<PathBuf>,
}

/// A path that passed validation.
enum Checked {
    /// Already tracked when it was looked at (re-checked under the lock).
    Tracked(PathBuf),
    /// A worktree of the project's repository that is not tracked yet.
    New(NewCheckout),
}

/// A validated, untracked checkout, ready to be inserted.
struct NewCheckout {
    canonical: PathBuf,
    probe: Probe,
    branch: CompactString,
    /// The new row's label (see [`AttachItem::label`]), settled once the
    /// request's hints are read.
    label: Option<WorktreeLabel>,
}

/// One path of an attach request.
pub(super) struct AttachItem {
    pub(super) path: PathBuf,
    pub(super) slug: Option<Slug>,
    /// The label to give the row if the path is newly tracked. `None` asks the
    /// other tools' names for it (`hints.rs`: Canopy's label for that
    /// checkout, if it has one). Never applied to a row that already exists.
    pub(super) label: Option<WorktreeLabel>,
}

impl AttachItem {
    pub(super) fn new(path: PathBuf) -> Self {
        Self {
            path,
            slug: None,
            label: None,
        }
    }
}
#[cfg(windows)]
async fn resolve_windows_checkout(
    git: &fleet_git::GitRunner,
    path: &Path,
) -> std::io::Result<PathBuf> {
    let owned = path.to_path_buf();
    let (canon, _, cfgs) = tokio::task::spawn_blocking(move || {
        crate::projects::resolve_local_checkout_with_config(&owned, None)
    })
    .await
    .map_err(|_| std::io::Error::other("cannot inspect checkout path"))??;
    crate::projects::check_windows_git_configs(git, cfgs).await?;
    Ok(canon)
}

impl Inner {
    /// Candidates of `project`: the worktrees of its local repository.
    pub(super) async fn discover(
        &self,
        project: ProjectId,
    ) -> ServiceResult<Vec<WorktreeCandidate>> {
        let project = self.ready_project(project).await?;
        let repo = project.local_repo.clone().ok_or_else(|| {
            ServiceError::invalid(format!(
                "project {} has no local repository; set one with `fleet project set-repo`",
                project.slug
            ))
        })?;
        #[cfg(windows)]
        let repo = resolve_windows_checkout(&self.deps.git, &repo)
            .await
            .map_err(|e| crate::projects::checkout_io_error(&repo, &e))?;
        let entries = attach::list(&self.deps.git, &repo, Priority::Interactive)
            .await
            .map_err(map_git)?;
        let home = self.fleet_dirs().await;
        let mut out = Vec::with_capacity(entries.len().min(MAX_CANDIDATES));
        for (i, entry) in entries.into_iter().enumerate() {
            // Git lists the main checkout first; a bare repository has none.
            if entry.bare {
                continue;
            }
            let is_main_checkout = i == 0;
            if out.len() >= MAX_CANDIDATES {
                tracing::warn!(project = %project.id, cap = MAX_CANDIDATES, "worktree discovery truncated");
                break;
            }
            let path = crate::projects::canonicalize_path(&entry.path)
                .await
                .unwrap_or_else(|_| entry.path.clone());
            let inside = inside_any_tri_async(&path, &home).await;
            if inside == Some(true) {
                continue;
            }
            let tracked = {
                let st = self.state.read();
                st.by_attached_path(&path)
                    .filter(|id| st.get(*id).is_some_and(|e| e.row.project_id == project.id))
            };
            out.push(WorktreeCandidate {
                path,
                branch: entry.branch_short().map(CompactString::from),
                head: entry.head,
                detached: entry.detached,
                locked: entry.locked.is_some(),
                prunable: inside.is_some() && entry.prunable.is_some(),
                unverified: inside.is_none(),
                is_main_checkout,
                tracked,
            });
        }
        Ok(out)
    }

    /// `$FLEET_HOME` and the runtime dir, canonicalised where they exist.
    pub(super) async fn fleet_dirs(&self) -> Vec<PathBuf> {
        let mut out = Vec::with_capacity(2);
        for p in [&self.deps.paths.home, &self.deps.paths.run_dir] {
            out.push(
                tokio::fs::canonicalize(p)
                    .await
                    .unwrap_or_else(|_| p.clone()),
            );
        }
        out
    }

    /// Attaches one worktree (idempotent per canonical path): a batch of one.
    pub(super) async fn attach(
        self: &Arc<Self>,
        origin: WorktreeCreation,
        project_id: ProjectId,
        path: PathBuf,
        slug: Option<Slug>,
    ) -> ServiceResult<WorktreeEntry> {
        let item = AttachItem {
            slug,
            ..AttachItem::new(path)
        };
        let mut results = self.attach_many(origin, project_id, vec![item]).await?;
        match results.pop().map(|r| r.outcome) {
            Some(AttachOutcome::Attached(entry) | AttachOutcome::AlreadyAttached(entry)) => {
                Ok(entry)
            }
            Some(AttachOutcome::Failed(e)) => Err(ServiceError {
                code: e.code,
                message: e.message,
                retry_after_ms: e.retry_after_ms,
                holder: e.holder,
                actual_state: e.actual_state,
                unsupported_feature: e.unsupported_feature.map(Into::into),
                local_work: e.local_work.into(),
                not_sent: false,
                unsent_cause: None,
                harness_open: false,
                resume_reply: None,
                acp_admission_deferred: false,
                stale_settings: false,
                stop_accepted: false,
                for_person: None,
            }),
            None => Err(ServiceError::internal("attach produced no result")),
        }
    }

    /// Attaches several worktrees; every path is judged on its own and
    /// reported in the order given.
    ///
    /// The slow part, validating a path (`rev-parse`, `symbolic-ref`), runs
    /// for many paths at once and outside the attach lock; only inserting
    /// the rows (a store write each, group-committed by the writer) happens
    /// under it. What is shared across the batch is looked up once: the
    /// project and the common dir of its local repository.
    pub(super) async fn attach_many(
        self: &Arc<Self>,
        origin: WorktreeCreation,
        project_id: ProjectId,
        items: Vec<AttachItem>,
    ) -> ServiceResult<Vec<AttachResult>> {
        self.ready().await?;
        let project = self.ready_project(project_id).await?;
        if items.is_empty() {
            return Ok(Vec::new());
        }
        #[cfg(windows)]
        let (local_common, local_common_err) = self
            .local_common_checked(&project)
            .await
            .map_or_else(|e| (None, Some(e)), |c| (c, None));
        #[cfg(not(windows))]
        let local_common = self.local_common(&project).await;
        let batch = Batch {
            local_common,
            #[cfg(windows)]
            local_common_err,
            fleet_dirs: self.fleet_dirs().await,
            project,
        };
        // A loop, not a closure: a closure over the borrowed items trips
        // rustc's higher-ranked lifetime inference in a spawned (`Send`)
        // future.
        let mut checks = Vec::with_capacity(items.len());
        for item in &items {
            checks.push(self.check_path(&batch, &item.path));
        }
        let checked: Vec<ServiceResult<Checked>> = futures::stream::iter(checks)
            .buffered(PROBE_CONCURRENCY)
            .collect()
            .await;

        // What other tools call the new checkouts, resolved before the lock is
        // taken and off the async worker thread (a read of a few small files at
        // most, kept for a while).
        let mut checked = checked;
        let needs_hint = items
            .iter()
            .zip(&checked)
            .any(|(item, c)| item.label.is_none() && matches!(c, Ok(Checked::New(_))));
        if needs_hint {
            let hints = self.label_hints.labels().await;
            if !hints.is_empty() {
                let paths: Vec<(usize, PathBuf)> = items
                    .iter()
                    .zip(&checked)
                    .enumerate()
                    .filter_map(|(i, (item, c))| match c {
                        Ok(Checked::New(new)) if item.label.is_none() => {
                            Some((i, new.canonical.clone()))
                        }
                        _ => None,
                    })
                    .collect();
                if let Ok(resolved) = tokio::task::spawn_blocking(move || {
                    paths
                        .into_iter()
                        .filter_map(|(i, path)| hints.get(&path).cloned().map(|label| (i, label)))
                        .collect::<Vec<_>>()
                })
                .await
                {
                    for (i, label) in resolved {
                        if let Ok(Checked::New(new)) = &mut checked[i] {
                            new.label = Some(label);
                        }
                    }
                }
            }
        }

        let _guard = self.attach_lock.lock().await;
        let mut outcomes: Vec<Option<AttachOutcome>> = vec![None; items.len()];
        let mut work: Vec<(usize, NewCheckout, Option<Slug>)> = Vec::new();
        // The first request index naming each new checkout; later ones follow it.
        let mut first: HashMap<PathBuf, usize> = HashMap::new();
        let mut followers: Vec<(usize, usize)> = Vec::new();
        for (i, (item, checked)) in items.iter().zip(checked).enumerate() {
            let new = match checked {
                Err(e) => {
                    outcomes[i] = Some(AttachOutcome::Failed(e.into()));
                    continue;
                }
                Ok(Checked::New(mut new)) => {
                    if let Some(label) = item.label.clone() {
                        new.label = Some(label);
                    }
                    new
                }
                Ok(Checked::Tracked(canonical)) => {
                    outcomes[i] = Some(
                        self.tracked_outcome(&batch.project, &canonical)
                            .unwrap_or_else(|| {
                                // Detached between the check and the lock.
                                AttachOutcome::Failed(
                                    ServiceError::conflict(format!(
                                        "{} was detached while it was being attached; try again",
                                        canonical.display()
                                    ))
                                    .into(),
                                )
                            }),
                    );
                    continue;
                }
            };
            // Another request may have attached it since the check.
            if let Some(outcome) = self.tracked_outcome(&batch.project, &new.canonical) {
                outcomes[i] = Some(outcome);
                continue;
            }
            if let Some(&j) = first.get(&new.canonical) {
                followers.push((i, j));
                continue;
            }
            first.insert(new.canonical.clone(), i);
            work.push((i, new, item.slug.clone()));
        }

        let mut inserts = Vec::with_capacity(work.len());
        for (_, new, slug) in &work {
            inserts.push(self.insert_attached(&batch.project, new, slug.clone(), origin.clone()));
        }
        let inserted = futures::future::join_all(inserts).await;
        let mut commons: Vec<&Path> = Vec::new();
        let mut fresh: Vec<(WorktreeId, PathBuf, PathBuf)> = Vec::new();
        for ((i, new, _), inserted) in work.iter().zip(inserted) {
            outcomes[*i] = Some(match inserted {
                Ok(row) => {
                    if !commons.contains(&new.probe.common_dir.as_path()) {
                        commons.push(&new.probe.common_dir);
                    }
                    fresh.push((row.id, row.path.clone(), new.probe.common_dir.clone()));
                    let pull_request = self.deps.github.pull_request(row.id);
                    AttachOutcome::Attached(WorktreeEntry {
                        worktree: row,
                        status: None,
                        pull_request,
                        diff_provenance: None,
                    })
                }
                Err(e) => AttachOutcome::Failed(e.into()),
            });
        }
        for (i, j) in followers {
            outcomes[i] = outcomes[j].as_ref().map(|first| match first {
                AttachOutcome::Attached(entry) | AttachOutcome::AlreadyAttached(entry) => {
                    AttachOutcome::AlreadyAttached(entry.clone())
                }
                failed @ AttachOutcome::Failed(_) => failed.clone(),
            });
        }
        // Watchers first, so no change after the first scan goes unseen.
        for common in &commons {
            self.ensure_repo_watcher(common).await;
        }
        for (id, _, common) in &fresh {
            self.ensure_user_diff_base_for_id(common, *id).await;
        }
        for (id, path, _) in fresh {
            self.scheduler.mark_dirty(id, path, Priority::Visible);
        }
        {
            let state = self.state.read();
            for outcome in outcomes.iter_mut().flatten() {
                let entry = match outcome {
                    AttachOutcome::Attached(entry) | AttachOutcome::AlreadyAttached(entry) => entry,
                    AttachOutcome::Failed(_) => continue,
                };
                if let Some(current) = state.get(entry.worktree.id) {
                    entry.worktree = current.row.clone();
                }
            }
        }
        Ok(items
            .into_iter()
            .zip(outcomes)
            .map(|(item, outcome)| AttachResult {
                path: if cfg!(windows) && matches!(outcome, None | Some(AttachOutcome::Failed(_))) {
                    PathBuf::new()
                } else {
                    item.path
                },
                outcome: outcome.unwrap_or_else(|| {
                    AttachOutcome::Failed(ServiceError::internal("path was not processed").into())
                }),
            })
            .collect())
    }

    /// Validates one path of an attach request, without touching any state.
    async fn check_path(&self, batch: &Batch, path: &Path) -> ServiceResult<Checked> {
        #[cfg(windows)]
        fleet_core::check_local_path(path, true, true)
            .map_err(|e| ServiceError::invalid(e.to_string()))?;
        crate::projects::require_absolute(path, "worktree path")?;
        #[cfg(windows)]
        let canonical = resolve_windows_checkout(&self.deps.git, path)
            .await
            .map_err(|e| crate::projects::checkout_io_error(path, &e))?;
        #[cfg(not(windows))]
        let canonical = tokio::fs::canonicalize(path)
            .await
            .map_err(|e| ServiceError::invalid(format!("{}: {e}", path.display())))?;
        if inside_any_async(&canonical, &batch.fleet_dirs).await {
            return Err(ServiceError::invalid(format!(
                "{} is inside fleet's own data directory; only worktrees of your own repository can be attached",
                canonical.display()
            )));
        }
        if self.attached_entry(&canonical).is_some() {
            return Ok(Checked::Tracked(canonical));
        }
        let probe = attach::probe(&self.deps.git, &canonical, Priority::Interactive)
            .await
            .map_err(map_git)?;
        let (proj, lc) = (&batch.project, batch.local_common.as_deref());
        let belongs = self.check_belongs(proj, lc, &canonical, &probe).await;
        #[cfg(windows)]
        let belongs = belongs.map_err(|err| batch.local_common_err.clone().unwrap_or(err));
        belongs?;
        let branch = self.current_branch(&canonical).await;
        Ok(Checked::New(NewCheckout {
            canonical,
            probe,
            branch,
            label: None,
        }))
    }

    #[cfg(windows)]
    async fn local_common_checked(&self, project: &Project) -> ServiceResult<Option<PathBuf>> {
        let Some(repo) = project.local_repo.as_deref() else {
            return Ok(None);
        };
        let v = match resolve_windows_checkout(&self.deps.git, repo).await {
            Ok(v) => v,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(crate::projects::checkout_io_error(repo, &e)),
        };
        let git = &self.deps.git;
        Ok(attach::common_dir(git, &v, Priority::Interactive)
            .await
            .ok())
    }

    /// The common dir of the project's local repository, if it has one that
    /// git can still resolve.
    pub(super) async fn local_common(&self, project: &Project) -> Option<PathBuf> {
        #[cfg(windows)]
        {
            self.local_common_checked(project).await.ok().flatten()
        }
        #[cfg(not(windows))]
        {
            let repo = project.local_repo.as_ref()?;
            attach::common_dir(&self.deps.git, repo, Priority::Interactive)
                .await
                .ok()
        }
    }

    fn attached_entry(&self, path: &Path) -> Option<WorktreeEntry> {
        let st = self.state.read();
        let e = st.get(st.by_attached_path(path)?)?;
        Some(WorktreeEntry {
            worktree: e.row.clone(),
            status: e.status.clone(),
            pull_request: self.deps.github.pull_request(e.row.id),
            diff_provenance: None,
        })
    }

    /// The result for a checkout that is already tracked: idempotent for the
    /// same project, a conflict for another one. `None` when it is not
    /// tracked.
    fn tracked_outcome(&self, project: &Project, canonical: &Path) -> Option<AttachOutcome> {
        let existing = self.attached_entry(canonical)?;
        Some(if existing.worktree.project_id == project.id {
            AttachOutcome::AlreadyAttached(existing)
        } else {
            AttachOutcome::Failed(
                ServiceError::conflict(format!(
                    "{} is already attached to another project",
                    canonical.display()
                ))
                .into(),
            )
        })
    }

    /// The path must be a worktree of the project's repository: same git
    /// common dir as the project's local repo (`local_common`), or an
    /// `origin` that matches a `Remote` source's URL.
    pub(super) async fn check_belongs(
        &self,
        project: &Project,
        local_common: Option<&Path>,
        path: &Path,
        probe: &Probe,
    ) -> ServiceResult<()> {
        if local_common == Some(probe.common_dir.as_path()) {
            return Ok(());
        }
        if let ProjectSource::Remote { url } = &project.source
            && let Ok(Some(origin)) =
                attach::origin_url(&self.deps.git, path, Priority::Interactive).await
            && attach::normalize_url(&origin) == attach::normalize_url(url)
        {
            return Ok(());
        }
        Err(ServiceError::invalid(format!(
            "{} is not a worktree of project {}'s repository",
            path.display(),
            project.slug
        )))
    }

    /// Short branch of the checkout at `path`, or [`DETACHED`].
    async fn current_branch(&self, path: &Path) -> CompactString {
        let mut call = GitCall::new(["symbolic-ref", "--quiet", "--short", "HEAD"])
            .cwd(path)
            .priority(Priority::Interactive)
            .check(false);
        if let Some(parent) = path.parent() {
            call = call.env("GIT_CEILING_DIRECTORIES", parent);
        }
        match self.deps.git.run(call).await {
            Ok(out) if out.code == 0 && !out.stdout_trimmed().is_empty() => {
                CompactString::from(out.stdout_trimmed())
            }
            _ => CompactString::from(DETACHED),
        }
    }

    /// Persists, indexes and announces the new `Ready` attached row. The row
    /// and where its git state lives are written together, so a restart can
    /// start watching and adopt a saved status without running git.
    async fn insert_attached(
        &self,
        project: &Project,
        new: &NewCheckout,
        slug: Option<Slug>,
        origin: WorktreeCreation,
    ) -> ServiceResult<Worktree> {
        if let Some(slug) = &slug {
            Slug::parse_reason(slug.as_str()).map_err(|reason| {
                ServiceError::invalid(format!("invalid slug `{slug}`: {reason}"))
            })?;
        }
        let explicit = slug.is_some();
        let preferred = slug.or_else(|| {
            new.canonical
                .file_name()
                .and_then(|n| crate::projects::slug_from_name(&n.to_string_lossy()))
        });
        let attachment = Attachment {
            common: new.probe.common_dir.clone(),
            admin: new.probe.admin_name(),
        };
        for attempt in 0..MAX_SLUG_ATTEMPTS {
            let slug = match (&preferred, attempt) {
                (Some(s), 0) => s.clone(),
                (Some(s), _) if !explicit => crate::projects::suffixed(s),
                (None, _) => Slug::generate(),
                (Some(_), _) => break,
            };
            let mut row = Worktree {
                pinned: false,
                base_branch: None,
                rank: None,
                id: WorktreeId::new(),
                project_id: project.id,
                slug,
                branch: new.branch.clone(),
                base_ref: project.default_branch.clone(),
                path: new.canonical.clone(),
                state: WorktreeState::Ready,
                created_at: Timestamp::now(),
                origin: WorktreeOrigin::Attached,
                label: new.label.clone(),
                created_by: Some(origin.clone()),
                recyclable_since: None,
                group: None,
            };
            let _order = self.order_lock(project.id).await;
            self.preserve_rank(&mut row).await?;
            let write = WriteCmd::Batch(vec![
                WriteCmd::UpsertWorktree(row.clone()),
                WriteCmd::SetWorktreeGit {
                    id: row.id,
                    common: attachment.common.clone(),
                    admin: attachment.admin.to_string(),
                },
            ]);
            match self.deps.store.write(write).await {
                Ok(_) => {
                    {
                        let mut st = self.state.write();
                        st.insert(row.clone(), None);
                        st.set_attachment(row.id, attachment);
                    }
                    self.deps
                        .bus
                        .publish(EventBody::WorktreeUpserted(row.clone()));
                    return Ok(row);
                }
                Err(StoreError::Constraint(_)) => {
                    // A removed project looks like a slug collision.
                    self.project(project.id).await?;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(ServiceError::conflict(format!(
            "worktree {} already exists in project {}",
            preferred.as_ref().map_or("", Slug::as_str),
            project.slug
        )))
    }

    // ---- detach ---------------------------------------------------------

    /// Untracks an attached worktree: deletes fleet's row, nothing else.
    pub(super) async fn detach(self: &Arc<Self>, id: WorktreeId, force: bool) -> ServiceResult<()> {
        self.ready().await?;
        let _guard = self.attach_lock.lock().await;
        let (row, common) = {
            let mut st = self.state.write();
            let entry = st.get_mut(id).ok_or_else(|| self.unknown(id))?;
            if !entry.row.origin.is_attached() {
                return Err(ServiceError::invalid(format!(
                    "worktree {} is owned by fleet; use remove",
                    entry.row.slug
                )));
            }
            if !force && entry.leases > 0 {
                return Err(ServiceError::conflict(format!(
                    "worktree {} is in use by {} session{}; end them when their work is finished, \
                     or let the person decide",
                    entry.row.slug,
                    entry.leases,
                    if entry.leases == 1 { "" } else { "s" }
                )));
            }
            // No new leases from here on; the row is about to disappear.
            entry.draining = true;
            (
                entry.row.clone(),
                entry.attachment.as_ref().map(|a| a.common.clone()),
            )
        };
        self.scheduler.forget(&id);
        let order = self.order_lock(row.project_id).await;
        let current = self
            .state
            .read()
            .get(id)
            .map_or_else(|| row.clone(), |entry| entry.row.clone());
        let group_change = self.plan_group_leave(&current);
        let mut cmds: Vec<WriteCmd> = group_change
            .as_ref()
            .map(super::groups::GroupChange::command)
            .into_iter()
            .collect();
        cmds.push(WriteCmd::DeleteWorktree(id));
        if let Err(e) = self.deps.store.write(WriteCmd::Batch(cmds)).await {
            if let Some(entry) = self.state.write().get_mut(id) {
                entry.draining = false;
            }
            return Err(e.into());
        }
        self.state.write().remove(id);
        if let Some(change) = &group_change {
            self.apply_group_change(change);
        }
        self.deps.bus.publish(EventBody::WorktreeRemoved {
            id,
            project: row.project_id,
        });
        if let Some(change) = &group_change {
            self.publish_group_removals(change);
        }
        drop(order);
        self.end_mail(id).await;
        if let Some(common) = common {
            self.release_repo_watcher(&common).await;
        }
        Ok(())
    }
}

fn inside_any_tri(path: &Path, dirs: &[PathBuf]) -> Option<bool> {
    #[cfg(windows)]
    let within = crate::projects::windows_path_within_dir_tri;
    #[cfg(not(windows))]
    let within = |p: &Path, d: &Path| Some(p.starts_with(d));
    dirs.iter()
        .try_fold(Some(false), |a, d| match within(path, d) {
            Some(true) => Err(()),
            v => Ok(a.and(v)),
        })
        .unwrap_or(Some(true))
}

#[cfg_attr(not(windows), allow(clippy::unused_async, reason = "win"))]
async fn inside_any_tri_async(p: &Path, d: &[PathBuf]) -> Option<bool> {
    #[cfg(windows)]
    {
        let (p, d) = (p.to_path_buf(), d.to_vec());
        let t = tokio::task::spawn_blocking(move || inside_any_tri(&p, &d));
        t.await.ok().flatten()
    }
    #[cfg(not(windows))]
    inside_any_tri(p, d)
}

pub(super) async fn inside_any_async(p: &Path, d: &[PathBuf]) -> bool {
    inside_any_tri_async(p, d).await.unwrap_or(true)
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use std::process::Command;

    use fleet_core::model::{ProjectState, WorktreeReuse};
    use fleet_protocol::error::ErrorCode;
    use fleet_protocol::request::RequestBody;

    use crate::ctx::RequestCtx;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn run_git(dir: &Path, args: &[&str]) -> TestResult {
        let out = Command::new("git")
            .args([
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "-c",
                "commit.gpgsign=false",
                "-c",
                "init.defaultBranch=main",
                "-c",
                "core.hooksPath=nul",
            ])
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_GLOBAL", "nul")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .output()?;
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(())
    }

    #[tokio::test]
    async fn windows_repeat_attach_allows_stored_reserved_slug_while_new_inserts_refuse_it()
    -> TestResult {
        let repo_root = crate::test_tempdir::tempdir()?;
        let main_checkout = repo_root.path().join("main");
        let second_checkout = repo_root.path().join("second");
        std::fs::create_dir_all(&main_checkout)?;
        run_git(&main_checkout, &["init", "-q", "-b", "main"])?;
        std::fs::write(main_checkout.join("README"), "hello\n")?;
        run_git(&main_checkout, &["add", "."])?;
        run_git(&main_checkout, &["commit", "-q", "-m", "initial"])?;
        let second_str = second_checkout.to_str().ok_or("non-utf8 checkout path")?;
        run_git(
            &main_checkout,
            &["worktree", "add", "-q", "-b", "second", second_str],
        )?;

        let canonical_main = std::fs::canonicalize(&main_checkout)?;
        let canonical_git = std::fs::canonicalize(main_checkout.join(".git"))?;

        let base = crate::test_tempdir::tempdir()?;
        let paths = crate::config::Paths::new(base.path());
        std::fs::create_dir_all(&paths.home)?;
        let project_id = ProjectId::new();
        let worktree_id = WorktreeId::new();
        let stored_slug = Slug::try_from(CompactString::from("aux"))?;
        let mirror = paths.repos.join("demo.git");
        std::fs::create_dir_all(&mirror)?;
        let project = Project {
            id: project_id,
            slug: Slug::parse("demo").ok_or("demo slug")?,
            name: CompactString::from("demo"),
            source: ProjectSource::Local {
                path: canonical_main.clone(),
            },
            local_repo: Some(canonical_main.clone()),
            mirror_path: mirror,
            default_branch: CompactString::from("main"),
            state: ProjectState::Ready,
            created_at: Timestamp::now(),
            rank: None,
            reuse: WorktreeReuse::default(),
        };
        let row = Worktree {
            pinned: false,
            base_branch: None,
            rank: None,
            id: worktree_id,
            project_id,
            slug: stored_slug.clone(),
            branch: CompactString::from("main"),
            base_ref: CompactString::from("main"),
            path: canonical_main.clone(),
            state: WorktreeState::Ready,
            created_at: Timestamp::now(),
            origin: WorktreeOrigin::Attached,
            label: None,
            created_by: None,
            recyclable_since: None,
            group: None,
        };
        {
            let store = fleet_store::Store::open(&paths.db, fleet_store::StoreConfig::default())?;
            store
                .write(WriteCmd::Batch(vec![
                    WriteCmd::UpsertProject(project),
                    WriteCmd::UpsertWorktree(row),
                    WriteCmd::SetWorktreeGit {
                        id: worktree_id,
                        common: canonical_git,
                        admin: String::new(),
                    },
                ]))
                .await?;
        }

        let lock = crate::server::InstanceLock::acquire(&paths).await?;
        let kernel = crate::kernel::Kernel::open_after_sweep(
            paths,
            crate::config::DaemonConfig {
                vault_keys: crate::secrets::sealed::VaultKeys::Ephemeral,
                ..crate::config::DaemonConfig::default()
            },
            crate::DriverRegistry::new(),
            fleet_proc::Supervisor::new(),
            crate::endpoints::RoutingConfig::default(),
            &fleet_proc::SweepReport::default(),
            &lock,
        )
        .await?;

        let repeat_json = serde_json::json!({
            "method": "attach_worktree",
            "params": {
                "project": project_id,
                "path": main_checkout,
                "slug": "aux",
            }
        });
        let RequestBody::AttachWorktree {
            project: req_project,
            path: req_path,
            slug: req_slug,
        } = serde_json::from_value::<RequestBody>(repeat_json)?
        else {
            panic!("expected attach_worktree");
        };
        let ctx = RequestCtx::internal();
        let repeated = kernel
            .worktrees
            .attach(&ctx, req_project, req_path, req_slug)
            .await?;
        assert_eq!(repeated.worktree.id, worktree_id);
        assert_eq!(repeated.worktree.slug.as_str(), "aux");

        let Err(new_attach_err) = kernel
            .worktrees
            .attach(&ctx, project_id, second_checkout, Some(stored_slug))
            .await
        else {
            panic!("expected new reserved attach slug to fail");
        };
        assert_eq!(new_attach_err.code, ErrorCode::InvalidRequest);
        assert!(
            new_attach_err
                .message
                .contains("Windows reserved device name"),
            "{}",
            new_attach_err.message
        );

        let Err(create_err) = kernel
            .worktrees
            .create(
                &ctx,
                project_id,
                Some(Slug::try_from(CompactString::from("con"))?),
                None,
                None,
            )
            .await
        else {
            panic!("expected new reserved create slug to fail");
        };
        assert_eq!(create_err.code, ErrorCode::InvalidRequest);
        assert!(
            create_err.message.contains("Windows reserved device name"),
            "{}",
            create_err.message
        );

        let msg = fleet_import::WINDOWS_GIT_CONFIG_ERROR;
        let r = repo_root.path();
        let att = |p| kernel.worktrees.attach(&ctx, project_id, p, None);
        let (junc, cfg, oth) = (r.join("j"), r.join("c"), r.join("o"));
        std::fs::create_dir_all(&junc)?;
        let (nt, unc) = (r"\??\UNC\192.0.2.1\s\r\.git", r"\\192.0.2.1\s\r\.git");
        crate::win_fs::tests::create_raw_ntfs_junction(&junc.join(".git"), nt, unc)?;
        let de = att(junc).await.unwrap_err();
        assert!(de.code == ErrorCode::InvalidRequest && de.message.contains("local drive"));
        std::fs::create_dir_all(cfg.join(".git"))?;
        std::fs::write(cfg.join(".git/config"), "[core]\nworktree = ../wt\n")?;
        let ce = att(cfg).await.unwrap_err();
        assert!(ce.code == ErrorCode::InvalidRequest && ce.message.ends_with(msg));
        std::fs::create_dir_all(&oth)?;
        run_git(&oth, &["init", "-q", "-b", "main"])?;
        let inh = format!("{}/inh", kernel.deps.paths.home.display());
        run_git(&main_checkout, &["worktree", "add", "-b", "inh", &inh])?;
        let off = main_checkout.join(".git/worktrees/off");
        std::fs::create_dir_all(&off)?;
        std::fs::write(off.join("HEAD"), "ref: refs/heads/main\n")?;
        let v = r"\\?\Volume{00000000-0000-0000-0000-000000000000}\w\.git";
        std::fs::write(off.join("gitdir"), v)?;
        let found = kernel.worktrees.discover(project_id).await?;
        assert!(!found.iter().any(|c| c.path.ends_with("inh")));
        assert!(found.iter().any(|c| c.unverified && !c.prunable));
        let wc = main_checkout.join(".git/config.worktree");
        std::fs::write(wc, "[include]\npath = x\n")?;
        let ae = att(oth.clone()).await.unwrap_err();
        let upd = |p| kernel.projects.update(project_id, Some(p));
        let pe = upd(oth).await.unwrap_err();
        assert!(ae.code == ErrorCode::InvalidRequest && ae.message.ends_with(msg));
        assert!(pe.code == ErrorCode::InvalidRequest && pe.message.ends_with(msg));

        kernel.deps.shutdown.cancel();
        drop((kernel, lock));
        Ok(())
    }

    #[test]
    fn inside_any_handles_windows_path_forms_and_undecidable() {
        let (_t, [d, c, s, sib]) = crate::projects::tests::windows_path_fixture();
        let (u, dirs) = (Path::new(r"\\192.0.2.1\share\x"), [d.clone()]);
        let inside_any = |p: &Path, d: &[PathBuf]| inside_any_tri(p, d).unwrap_or(true);
        assert!(inside_any(&c, &dirs) && inside_any(&s, &dirs) && inside_any(&d.join("m"), &dirs));
        assert!(inside_any(u, &dirs) && !inside_any(&sib, &dirs));
    }
}
