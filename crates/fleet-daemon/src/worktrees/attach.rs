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

use super::index::{Attachment, PathMap};
use super::{Inner, map_git, path_starts_with, same_dir_identity_async};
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
            let path = tokio::fs::canonicalize(&entry.path)
                .await
                .unwrap_or_else(|_| entry.path.clone());
            if inside_any(&path, &home) {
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
                prunable: entry.prunable.is_some(),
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
                unsupported_feature: e.unsupported_feature,
                not_sent: false,
                unsent_cause: None,
                harness_open: false,
                acp_admission_deferred: false,
                stale_settings: false,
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
        let batch = Batch {
            local_common: self.local_common(&project).await,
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

        // What other tools call the new checkouts, read before the lock is
        // taken (a read of a few small files at most, and kept for a while).
        let hints = if checked.iter().any(|c| matches!(c, Ok(Checked::New(_)))) {
            Some(self.label_hints.labels().await)
        } else {
            None
        };

        let _guard = self.attach_lock.lock().await;
        let mut outcomes: Vec<Option<AttachOutcome>> = vec![None; items.len()];
        let mut work: Vec<(usize, NewCheckout, Option<Slug>)> = Vec::new();
        // The first request index naming each new checkout; later ones follow it.
        let mut first: PathMap<usize> = PathMap::new();
        let mut followers: Vec<(usize, usize)> = Vec::new();
        for (i, (item, checked)) in items.iter().zip(checked).enumerate() {
            let new = match checked {
                Err(e) => {
                    outcomes[i] = Some(AttachOutcome::Failed(e.into()));
                    continue;
                }
                Ok(Checked::New(mut new)) => {
                    new.label = item.label.clone().or_else(|| {
                        hints
                            .as_ref()
                            .and_then(|hints| hints.get(&new.canonical).cloned())
                    });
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
            first.insert(&new.canonical, i);
            work.push((i, new, item.slug.clone()));
        }

        let mut inserts = Vec::with_capacity(work.len());
        for (_, new, slug) in &work {
            inserts.push(self.insert_attached(&batch.project, new, slug.clone(), origin.clone()));
        }
        let inserted = futures::future::join_all(inserts).await;
        let mut seen_commons: PathMap<()> = PathMap::new();
        let mut commons: Vec<&Path> = Vec::new();
        let mut fresh: Vec<(WorktreeId, PathBuf, PathBuf)> = Vec::new();
        for ((i, new, _), inserted) in work.iter().zip(inserted) {
            outcomes[*i] = Some(match inserted {
                Ok(row) => {
                    if !seen_commons.contains_key(&new.probe.common_dir) {
                        seen_commons.insert(&new.probe.common_dir, ());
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
                path: item.path,
                outcome: outcome.unwrap_or_else(|| {
                    AttachOutcome::Failed(ServiceError::internal("path was not processed").into())
                }),
            })
            .collect())
    }

    /// Validates one path of an attach request, without touching any state.
    async fn check_path(&self, batch: &Batch, path: &Path) -> ServiceResult<Checked> {
        crate::projects::require_absolute(path, "worktree path")?;
        let canonical = tokio::fs::canonicalize(path)
            .await
            .map_err(|e| ServiceError::invalid(format!("{}: {e}", path.display())))?;
        if inside_any(&canonical, &batch.fleet_dirs) {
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
        self.check_belongs(
            &batch.project,
            batch.local_common.as_deref(),
            &canonical,
            &probe,
        )
        .await?;
        let branch = self.current_branch(&canonical).await;
        Ok(Checked::New(NewCheckout {
            canonical,
            probe,
            branch,
            label: None,
        }))
    }

    /// The common dir of the project's local repository, if it has one that
    /// git can still resolve.
    pub(super) async fn local_common(&self, project: &Project) -> Option<PathBuf> {
        let repo = project.local_repo.as_ref()?;
        attach::common_dir(&self.deps.git, repo, Priority::Interactive)
            .await
            .ok()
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
        if let Some(local) = local_common
            && same_dir_identity_async(local, &probe.common_dir).await
        {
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
            let entry = st.get_mut(id).ok_or_else(|| ServiceError::not_found(id))?;
            if !entry.row.origin.is_attached() {
                return Err(ServiceError::invalid(format!(
                    "worktree {} is owned by fleet; use remove",
                    entry.row.slug
                )));
            }
            if !force && entry.leases > 0 {
                return Err(ServiceError::conflict(format!(
                    "worktree {} is in use by {} session{}; stop them or use force",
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
        if let Some(common) = common {
            self.release_repo_watcher(&common).await;
        }
        Ok(())
    }
}

pub(super) fn inside_any(path: &Path, dirs: &[PathBuf]) -> bool {
    dirs.iter().any(|d| path_starts_with(path, d))
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;

    #[test]
    fn inside_any_matches_case_separators_and_verbatim_prefixes() {
        let fleet_dirs = vec![
            PathBuf::from(r"\\?\C:\Users\Alice\.fleet"),
            PathBuf::from(r"C:\Users\Alice\AppData\Local\Fleet\run"),
        ];
        assert!(inside_any(
            Path::new(r"c:\users\alice\.fleet\worktrees\proj\wt"),
            &fleet_dirs
        ));
        assert!(inside_any(Path::new(r"C:/USERS/ALICE/.FLEET"), &fleet_dirs));
        assert!(inside_any(
            Path::new(r"\\?\c:\users\alice\appdata\local\fleet\run\nested"),
            &fleet_dirs
        ));
        assert!(!inside_any(
            Path::new(r"C:\Users\Alice\.fleet-extra\repo"),
            &fleet_dirs
        ));
        assert!(!inside_any(
            Path::new(r"C:\Users\Alice\Projects\repo"),
            &fleet_dirs
        ));
    }

    #[tokio::test]
    async fn check_belongs_compares_directory_identity_for_local_common() {
        use fleet_core::model::{ProjectState, WorktreeReuse};
        use fleet_core::{ProjectId, Timestamp};

        use super::super::identity::{WindowsAuthority, WindowsDirId, same_dir_identity_with};
        use super::super::windows_tests::{
            open_test_kernel, toggle_ascii_case, try_enable_case_sensitive, verbatim_form,
        };

        let loc = |fid: u128| -> WindowsDirId { (WindowsAuthority::Local, (1u64, fid)) };
        let unc = |host: &str, fid: u128| -> WindowsDirId {
            (WindowsAuthority::Unc(host.to_owned()), (1u64, fid))
        };
        let lookup = |p: &Path| match p.to_str() {
            Some(r"C:\cs\Repo\.git" | r"\\?\c:\cs\Repo\.git") => Ok(loc(100)),
            Some(r"C:\cs\repo\.git") => Ok(loc(200)),
            Some(r"\\srv\share\Repo\.git") => Ok(unc("srv", 100)),
            _ => Err(std::io::ErrorKind::NotFound.into()),
        };
        assert!(!same_dir_identity_with(
            Path::new(r"C:\cs\Repo\.git"),
            Path::new(r"C:\cs\repo\.git"),
            lookup,
        ));
        assert!(same_dir_identity_with(
            Path::new(r"C:\cs\Repo\.git"),
            Path::new(r"\\?\c:\cs\Repo\.git"),
            lookup,
        ));
        assert!(!same_dir_identity_with(
            Path::new(r"C:\cs\Repo\.git"),
            Path::new(r"\\srv\share\Repo\.git"),
            lookup,
        ));

        let tmp = tempfile::tempdir().unwrap();
        let kernel = open_test_kernel(tmp.path()).await;
        let inner = &kernel.worktrees.inner;

        let repo_a = tmp.path().join("RepoA");
        let common_a = repo_a.join(".git");
        let repo_b = tmp.path().join("RepoB");
        let common_b = repo_b.join(".git");
        std::fs::create_dir_all(&common_a).unwrap();
        std::fs::create_dir_all(&common_b).unwrap();

        let project = Project {
            id: ProjectId::new(),
            slug: Slug::parse("alpha").unwrap(),
            name: "Alpha".into(),
            source: ProjectSource::Local {
                path: repo_a.clone(),
            },
            default_branch: "main".into(),
            mirror_path: tmp.path().join("mirror.git"),
            local_repo: Some(repo_a.clone()),
            state: ProjectState::Ready,
            created_at: Timestamp(1),
            rank: None,
            reuse: WorktreeReuse::default(),
        };

        let probe_same_alias = Probe {
            git_dir: verbatim_form(&toggle_ascii_case(&common_a)),
            common_dir: verbatim_form(&toggle_ascii_case(&common_a)),
            toplevel: repo_a.clone(),
        };
        assert!(
            inner
                .check_belongs(&project, Some(&common_a), &repo_a, &probe_same_alias)
                .await
                .is_ok()
        );

        let probe_other = Probe {
            git_dir: common_b.clone(),
            common_dir: common_b.clone(),
            toplevel: repo_b.clone(),
        };
        assert!(
            inner
                .check_belongs(&project, Some(&common_a), &repo_b, &probe_other)
                .await
                .is_err()
        );

        // Real case-sensitive NTFS siblings differing only in case must be refused.
        let cs_parent = tmp.path().join("cs-attach");
        std::fs::create_dir(&cs_parent).unwrap();
        if try_enable_case_sensitive(&cs_parent) {
            let cs_upper = cs_parent.join("Repo");
            let cs_lower = cs_parent.join("repo");
            let cs_upper_git = cs_upper.join(".git");
            let cs_lower_git = cs_lower.join(".git");
            std::fs::create_dir_all(&cs_upper_git).unwrap();
            std::fs::create_dir_all(&cs_lower_git).unwrap();

            let probe_lower = Probe {
                git_dir: cs_lower_git.clone(),
                common_dir: cs_lower_git.clone(),
                toplevel: cs_lower.clone(),
            };
            assert!(
                inner
                    .check_belongs(&project, Some(&cs_upper_git), &cs_lower, &probe_lower)
                    .await
                    .is_err()
            );
        }

        kernel.shutdown().await;
    }

    #[tokio::test]
    async fn attach_after_same_volume_rename_attaches_new_path() {
        use std::os::windows::process::CommandExt as _;

        use fleet_core::model::{CreatedVia, CreationKind, ProjectState, WorktreeReuse};

        use super::super::identity;
        use super::super::windows_tests::{open_test_kernel, toggle_ascii_case};

        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        let run_git = |cwd: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .creation_flags(CREATE_NO_WINDOW)
                .output()
                .expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };

        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().join("home");
        let repo = tmp.path().join("main-repo");
        let wt_old = tmp.path().join("wt-old");
        let wt_new = tmp.path().join("wt-new");
        std::fs::create_dir_all(&repo).unwrap();
        run_git(&repo, &["init", "-b", "main"]);
        run_git(&repo, &["config", "user.name", "Test"]);
        run_git(&repo, &["config", "user.email", "test@example.com"]);
        std::fs::write(repo.join("README.md"), "hello\n").unwrap();
        run_git(&repo, &["add", "README.md"]);
        run_git(&repo, &["commit", "-m", "initial"]);
        run_git(
            &repo,
            &["worktree", "add", "-b", "feat", wt_old.to_str().unwrap()],
        );

        let kernel = open_test_kernel(&home).await;
        let inner = Arc::clone(&kernel.worktrees.inner);
        inner.ready().await.unwrap();

        let project = Project {
            id: ProjectId::new(),
            slug: Slug::parse("rename-proj").unwrap(),
            name: "Rename".into(),
            source: ProjectSource::Local { path: repo.clone() },
            default_branch: "main".into(),
            mirror_path: inner.deps.paths.mirror(ProjectId::new()),
            local_repo: Some(repo.clone()),
            state: ProjectState::Ready,
            created_at: Timestamp(1),
            rank: None,
            reuse: WorktreeReuse::default(),
        };
        inner
            .deps
            .store
            .write(WriteCmd::UpsertProject(project.clone()))
            .await
            .unwrap();

        let origin = WorktreeCreation {
            via: CreatedVia::Daemon,
            kind: CreationKind::Attach,
            client: None,
            session: None,
            worktree: None,
            agent: false,
            reused_from: None,
            reused_branch: None,
        };

        let first = inner
            .attach_many(
                origin.clone(),
                project.id,
                vec![AttachItem::new(wt_old.clone())],
            )
            .await
            .unwrap();
        let old_entry = match &first[0].outcome {
            AttachOutcome::Attached(entry) => entry.clone(),
            other => panic!("expected Attached for initial path, got {other:?}"),
        };
        let old_dir_id = identity::dir_id(&wt_old).unwrap();

        // Same-volume rename keeps the NTFS directory id while removing the old path.
        std::fs::rename(&wt_old, &wt_new).unwrap();
        assert!(!wt_old.exists());
        assert_eq!(identity::dir_id(&wt_new).unwrap(), old_dir_id);

        let second = inner
            .attach_many(
                origin.clone(),
                project.id,
                vec![AttachItem::new(wt_new.clone())],
            )
            .await
            .unwrap();
        let new_entry = match &second[0].outcome {
            AttachOutcome::Attached(entry) => entry.clone(),
            other => panic!("expected Attached after same-volume rename, got {other:?}"),
        };
        assert_ne!(new_entry.worktree.id, old_entry.worktree.id);
        assert_eq!(
            new_entry.worktree.path,
            std::fs::canonicalize(&wt_new).unwrap()
        );

        // Attaching the live renamed path via a case-toggled alias is idempotent.
        let third = inner
            .attach_many(
                origin,
                project.id,
                vec![AttachItem::new(toggle_ascii_case(&wt_new))],
            )
            .await
            .unwrap();
        match &third[0].outcome {
            AttachOutcome::AlreadyAttached(entry) => {
                assert_eq!(entry.worktree.id, new_entry.worktree.id);
            }
            other => panic!("expected AlreadyAttached for live alias, got {other:?}"),
        }

        kernel.shutdown().await;
    }
}
