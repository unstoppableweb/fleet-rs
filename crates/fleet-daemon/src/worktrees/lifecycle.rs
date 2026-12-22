//! Create, remove and crash-recovery of single worktrees.

use std::sync::Arc;

use compact_str::CompactString;
use fleet_core::model::{Project, Worktree, WorktreeCreation, WorktreeState};
use fleet_core::{OperationId, Slug, Timestamp, WorktreeId};
use fleet_git::{GitCall, GitError, Priority, mirror, worktree};
use fleet_protocol::event::EventBody;
use fleet_protocol::response::WorktreeEntry;
use fleet_store::{OperationState, StoreError, WriteCmd};

use super::base::{is_default_base, normalize_base};
use super::{Inner, ledger, map_git};
use crate::error::{ServiceError, ServiceResult};

/// Result of verifying whether a worktree row's path is the directory fleet
/// allocated for that row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DirOwnership {
    Owned,
    NotOwned,
    #[cfg(windows)]
    Indeterminate,
}

/// Ledger kind of `create_worktree`.
pub(super) const KIND_CREATE: &str = "worktree.create";
/// Tries to find a free generated slug before giving up.
const MAX_SLUG_ATTEMPTS: usize = 8;

/// Clears a worktree's `busy` flag when dropped.
struct Busy {
    inner: Arc<Inner>,
    id: WorktreeId,
}

impl Drop for Busy {
    fn drop(&mut self) {
        if let Some(entry) = self.inner.state.write().get_mut(self.id) {
            entry.busy = false;
        }
    }
}

/// Clears a worktree's `draining` mark when dropped, unless the caller had
/// already set it (then it is theirs to clear).
struct Draining {
    inner: Arc<Inner>,
    id: WorktreeId,
    clear: bool,
}

impl Drop for Draining {
    fn drop(&mut self) {
        if self.clear
            && let Some(entry) = self.inner.state.write().get_mut(self.id)
        {
            entry.draining = false;
        }
    }
}

/// Outcome of trying to claim a worktree for crash recovery.
enum Claimed {
    Yes(Busy, Box<Worktree>),
    /// Someone else (boot or a retried create) is settling it right now.
    Busy,
    /// Nothing to settle (gone, or no longer `Creating`/`Removing`).
    Settled,
}

/// How long a retried create waits for a concurrent recovery of its row.
const SETTLE_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
const SETTLE_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// What a create needs to keep its ledger row current.
struct CreateOp<'a> {
    key: Option<&'a str>,
    id: OperationId,
    created_at: Timestamp,
    /// What asked for the worktree, recorded on the row it reserves.
    origin: &'a WorktreeCreation,
    label: Option<fleet_core::WorktreeLabel>,
    group: Option<String>,
}

impl CreateOp<'_> {
    fn cmd(&self, state: OperationState, worktree: WorktreeId) -> Option<WriteCmd> {
        self.key.map(|key| {
            WriteCmd::UpsertOperation(ledger::operation(
                self.id,
                KIND_CREATE,
                Some(key),
                state,
                serde_json::json!({ "worktree": worktree }),
                self.created_at,
            ))
        })
    }

    /// `[group change?, ledger row?, worktree row]` as one atomic batch.
    fn batch(
        &self,
        state: OperationState,
        row: &Worktree,
        group_change: Option<WriteCmd>,
    ) -> WriteCmd {
        let mut cmds: Vec<WriteCmd> = group_change.into_iter().collect();
        cmds.extend(self.cmd(state, row.id));
        cmds.push(WriteCmd::UpsertWorktree(row.clone()));
        WriteCmd::Batch(cmds)
    }
}

impl Inner {
    // ---- create ---------------------------------------------------------

    #[expect(
        clippy::too_many_arguments,
        reason = "the lifecycle entrypoint forwards the distinct fields of one create request"
    )]
    pub(super) async fn create(
        self: &Arc<Self>,
        key: Option<String>,
        origin: WorktreeCreation,
        project_id: fleet_core::ProjectId,
        slug: Option<Slug>,
        base_ref: Option<CompactString>,
        branch: Option<CompactString>,
        group: Option<String>,
    ) -> ServiceResult<WorktreeEntry> {
        match self
            .create_flow(key, origin, project_id, slug, base_ref, branch, group)
            .await
        {
            // A project removed mid-request takes its mirror with it, which
            // surfaces as arbitrary git/validation errors; report what
            // actually happened.
            Err(e) if e.code != fleet_protocol::error::ErrorCode::NotFound => {
                match self.project(project_id).await {
                    Err(gone) if gone.code == fleet_protocol::error::ErrorCode::NotFound => {
                        Err(gone)
                    }
                    _ => Err(e),
                }
            }
            other => other,
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the lifecycle flow forwards the distinct fields of one create request"
    )]
    async fn create_flow(
        self: &Arc<Self>,
        key: Option<String>,
        origin: WorktreeCreation,
        project_id: fleet_core::ProjectId,
        slug: Option<Slug>,
        base_ref: Option<CompactString>,
        branch: Option<CompactString>,
        group: Option<String>,
    ) -> ServiceResult<WorktreeEntry> {
        self.ready().await?;
        let _key_guard = match &key {
            Some(k) => Some(self.locks.lock(k.clone()).await),
            None => None,
        };
        self.create_with_key_held(key, origin, project_id, slug, base_ref, branch, None, group)
            .await
    }

    /// Ordinary create used by reuse fallback while its ledger-key lock is held.
    #[expect(
        clippy::too_many_arguments,
        reason = "ordinary create arguments plus the label persisted by reuse fallback"
    )]
    pub(super) async fn create_with_key_held(
        self: &Arc<Self>,
        key: Option<String>,
        origin: WorktreeCreation,
        project_id: fleet_core::ProjectId,
        slug: Option<Slug>,
        base_ref: Option<CompactString>,
        branch: Option<CompactString>,
        label: Option<fleet_core::WorktreeLabel>,
        group: Option<String>,
    ) -> ServiceResult<WorktreeEntry> {
        let mut op = CreateOp {
            key: key.as_deref(),
            id: OperationId::new(),
            created_at: Timestamp::now(),
            origin: &origin,
            label,
            group,
        };
        if let Some(k) = op.key
            && let Some(prior) = ledger::lookup(&self.deps.store, k).await?
        {
            op.id = prior.id;
            op.created_at = prior.created_at;
            if let Some(id) = ledger::recorded_id::<WorktreeId>(&prior, "worktree") {
                // A crash can leave the recorded row `Creating`; boot
                // recovery may not have reached it yet. Settle it here so
                // the retry sees its true outcome instead of creating a
                // second worktree under the same operation.
                self.settle_interrupted(id).await;
                if self.ready_entry(id).is_some() {
                    if prior.state != OperationState::Succeeded
                        && let Some(cmd) = op.cmd(OperationState::Succeeded, id)
                        && let Err(e) = self.deps.store.write(cmd).await
                    {
                        tracing::warn!(error = %e, "could not mark recovered create as succeeded");
                    }
                    return self
                        .ready_entry(id)
                        .ok_or_else(|| ServiceError::not_found(id));
                }
            }
        }

        let project = self.ready_project(project_id).await?;
        let explicit_slug = slug.is_some();
        self.ensure_watcher(&project).await;
        if let Some(b) = &branch {
            self.check_branch(b).await?;
        }
        // A branch that already exists (`rm foo` then `new foo`) is reattached
        // rather than refused.
        let reattach = match &branch {
            Some(b) => self.local_branch_exists(&project, b).await?,
            None => false,
        };
        let (base, base_branch) = if let (true, Some(b)) = (reattach, &branch) {
            if base_ref.is_some() {
                return Err(ServiceError::invalid(format!(
                    "branch {b} already exists; base_ref only applies to new branches"
                )));
            }
            (CompactString::from(format!("refs/heads/{b}")), None)
        } else {
            self.resolve_base(&project, base_ref).await?
        };
        // A pending prune only matters when the new checkout can collide with
        // a stale registration: a caller-chosen slug (path) or branch.
        // Generated slugs and `fleet/<slug>` branches are fresh by
        // construction, so the common create never pays the O(worktrees)
        // prune.
        let reuses_name = explicit_slug || branch.is_some();
        let row = self
            .reserve(&project, &op, slug, branch, base, base_branch)
            .await?;
        if reuses_name {
            self.pruner.flush(project.id).await;
        }
        let added = if reattach {
            worktree::add_existing_branch(
                &self.deps.git,
                &project.mirror_path,
                &row.path,
                &row.branch,
                Priority::Interactive,
            )
            .await
        } else {
            worktree::add(
                &self.deps.git,
                &project.mirror_path,
                &row.path,
                &row.branch,
                &row.base_ref,
                Priority::Interactive,
            )
            .await
        };
        match added {
            Ok(()) => self.finish_create(&project, &op, row).await,
            Err(e) => Err(self.fail_create(&project, &op, row, e).await),
        }
    }

    pub(super) fn ready_entry(&self, id: WorktreeId) -> Option<WorktreeEntry> {
        let st = self.state.read();
        let e = st.get(id)?;
        matches!(e.row.state, WorktreeState::Ready).then(|| WorktreeEntry {
            worktree: e.row.clone(),
            status: e.status.clone(),
            pull_request: self.deps.github.pull_request(id),
            diff_provenance: None,
        })
    }

    pub(super) async fn check_branch(&self, branch: &str) -> ServiceResult<()> {
        if branch.starts_with('-') {
            return Err(ServiceError::invalid(format!("bad branch name {branch:?}")));
        }
        let out = self
            .deps
            .git
            .run(
                GitCall::new(["check-ref-format", "--branch", branch])
                    .priority(Priority::Interactive)
                    .check(false),
            )
            .await
            .map_err(map_git)?;
        if out.code == 0 {
            Ok(())
        } else {
            Err(ServiceError::invalid(format!("bad branch name {branch:?}")))
        }
    }

    /// Whether `refs/heads/<branch>` exists in the mirror.
    pub(super) async fn local_branch_exists(
        &self,
        project: &Project,
        branch: &str,
    ) -> ServiceResult<bool> {
        let refname = format!("refs/heads/{branch}");
        let out = self
            .deps
            .git
            .run(
                GitCall::new(["rev-parse", "--verify", "--quiet", refname.as_str()])
                    .git_dir(&project.mirror_path)
                    .priority(Priority::Interactive)
                    .check(false),
            )
            .await
            .map_err(map_git)?;
        Ok(out.code == 0)
    }

    /// The verified creation startpoint and optional named comparison override.
    pub(super) async fn resolve_base(
        &self,
        project: &Project,
        requested: Option<CompactString>,
    ) -> ServiceResult<(CompactString, Option<CompactString>)> {
        let git = &self.deps.git;
        let mirror_path = &project.mirror_path;
        let Some(base) = requested else {
            return mirror::default_base_ref(
                git,
                mirror_path,
                &project.default_branch,
                Priority::Interactive,
            )
            .await
            .map(|reference| (CompactString::from(reference), None))
            .map_err(|e| match e {
                GitError::BadRef(b) => ServiceError::invalid(format!(
                    "default branch {b} has no commit in the project mirror"
                )),
                e => map_git(e),
            });
        };
        if let Some(reference) = normalize_base(git, mirror_path, &base).await? {
            let tracked =
                if is_default_base(git, mirror_path, &reference, &project.default_branch).await? {
                    None
                } else {
                    Some(reference.clone())
                };
            return Ok((reference, tracked));
        }
        // Revision expressions and commit IDs are valid creation startpoints,
        // but are never comparison metadata for the shared ref scanner.
        let candidates = [
            mirror::remote_ref(&base),
            base.to_string(),
            format!("refs/heads/{base}"),
        ];
        for candidate in candidates {
            let probe = format!("{candidate}^{{commit}}");
            let out = git
                .run(
                    GitCall::new(["rev-parse", "--verify", "--quiet", probe.as_str()])
                        .git_dir(mirror_path)
                        .priority(Priority::Interactive)
                        .check(false),
                )
                .await
                .map_err(map_git)?;
            if out.code == 0 {
                return Ok((CompactString::from(candidate), None));
            }
        }
        Err(ServiceError::invalid(format!(
            "unknown base ref {base:?} in project {}",
            project.slug
        )))
    }

    /// Phase 1: picks a free slug/path and persists the `Creating` row.
    async fn reserve(
        &self,
        project: &Project,
        op: &CreateOp<'_>,
        slug: Option<Slug>,
        branch: Option<CompactString>,
        base: CompactString,
        base_branch: Option<CompactString>,
    ) -> ServiceResult<Worktree> {
        let parent = self.deps.paths.worktrees.join(project.slug.as_str());
        tokio::fs::create_dir_all(&parent)
            .await
            .map_err(|e| ServiceError::internal(format!("create {}: {e}", parent.display())))?;
        // Git stores real paths; keep ours identical so lookups by path agree.
        let parent = tokio::fs::canonicalize(&parent)
            .await
            .map_err(|e| ServiceError::internal(format!("resolve {}: {e}", parent.display())))?;
        let explicit = slug.is_some();
        for _ in 0..MAX_SLUG_ATTEMPTS {
            let slug = slug.clone().unwrap_or_else(Slug::generate);
            let path = parent.join(slug.as_str());
            if tokio::fs::symlink_metadata(&path).await.is_ok() {
                if explicit {
                    let message = format!("path already exists: {}", path.display());
                    return Err(self.slug_conflict(project, slug, message).await);
                }
                continue;
            }
            let mut row = Worktree {
                pinned: false,
                base_branch: base_branch.clone(),
                rank: None,
                id: WorktreeId::new(),
                project_id: project.id,
                branch: branch
                    .clone()
                    .unwrap_or_else(|| CompactString::from(format!("fleet/{slug}"))),
                slug,
                base_ref: base.clone(),
                path,
                state: WorktreeState::Creating { op: op.id },
                created_at: Timestamp::now(),
                origin: fleet_core::model::WorktreeOrigin::Owned,
                label: op.label.clone(),
                created_by: Some(op.origin.clone()),
                recyclable_since: None,
                group: None,
            };
            let _order = self.order_lock(project.id).await;
            let group_change = self.plan_group_join(&mut row, op.group.as_deref())?;
            let cmd = op.batch(
                OperationState::Running,
                &row,
                group_change
                    .as_ref()
                    .map(super::groups::GroupChange::command),
            );
            match self.deps.store.write(cmd).await {
                Ok(_) => {
                    let path_resolved = super::identity::ResolvedPath::from_unprobed(&row.path);
                    self.state
                        .write()
                        .insert_resolved(row.clone(), path_resolved, None);
                    if let Some(change) = &group_change {
                        self.apply_group_change(change);
                        self.publish_group_upserts(change);
                    }
                    self.deps
                        .bus
                        .publish(EventBody::WorktreeUpserted(row.clone()));
                    return Ok(row);
                }
                Err(StoreError::Constraint(_)) => {
                    // A foreign-key failure (the project was removed since we
                    // looked it up) looks the same as a slug collision.
                    self.project(project.id).await?;
                    if explicit {
                        let message = format!(
                            "worktree {} already exists in project {}",
                            row.slug, project.slug
                        );
                        return Err(self.slug_conflict(project, row.slug, message).await);
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(ServiceError::conflict(
            "could not find a free worktree slug; retry",
        ))
    }

    async fn slug_conflict(&self, project: &Project, slug: Slug, fallback: String) -> ServiceError {
        let project_id = project.id;
        if let Ok(Some(row)) = self
            .deps
            .store
            .read(move |conn| fleet_store::worktrees::get_by_slug(conn, project_id, slug.as_str()))
            .await
            && matches!(row.state, WorktreeState::Failed { .. })
            && !row.origin.is_attached()
        {
            return ServiceError::conflict(format!(
                "retained failed worktree {}/{} reserves this slug; retry with another slug \
                 or remove it with `fleet wt rm {}`",
                project.slug, row.slug, row.id
            ));
        }
        ServiceError::conflict(fallback)
    }

    /// Phase 2 succeeded: `Ready`, durable, announced, status requested.
    async fn finish_create(
        self: &Arc<Self>,
        project: &Project,
        op: &CreateOp<'_>,
        mut row: Worktree,
    ) -> ServiceResult<WorktreeEntry> {
        let admin = match worktree::admin_for_path(&project.mirror_path, &row.path).await {
            Ok(admin) => admin,
            Err(e) => {
                tracing::warn!(worktree = %row.id, error = %e, "could not read admin dir name");
                None
            }
        };
        if admin.is_none() {
            tracing::warn!(worktree = %row.id, "created worktree is not registered in the mirror");
        }
        row.state = WorktreeState::Ready;
        let order = self.order_lock(row.project_id).await;
        self.preserve_rank(&mut row).await?;
        if let Err(e) = self
            .deps
            .store
            .write(op.batch(OperationState::Succeeded, &row, None))
            .await
        {
            // The in-memory row still says `Creating`, and nothing would ever
            // settle it in this process: surface it as `Failed` (removable).
            // If the store is down so that even this is not persisted, the
            // row stays `Creating` on disk and the next start adopts the
            // complete checkout.
            drop(order);
            self.mark_failed(&row, format!("could not record completion: {e}"))
                .await;
            return Err(e.into());
        }
        let path_resolved = super::identity::ResolvedPath::resolve_async(&row.path).await;
        let published = {
            let mut st = self.state.write();
            st.set_row(row.clone());
            st.rebind_owned_path(row.id, path_resolved);
            st.set_admin(row.id, admin);
            st.get(row.id)
                .map_or_else(|| row.clone(), |entry| entry.row.clone())
        };
        self.deps
            .bus
            .publish(EventBody::WorktreeUpserted(published.clone()));
        drop(order);
        // The first scan needs its repository-wide base inputs installed.
        // Starting the watcher first also closes the change window around it.
        self.ensure_watcher(project).await;
        self.ensure_project_diff_base_for_id(
            published.project_id,
            published.id,
            &project.mirror_path,
        )
        .await;
        self.scheduler
            .mark_dirty(published.id, published.path.clone(), Priority::Visible);
        let worktree = self
            .state
            .read()
            .get(published.id)
            .map_or(published, |entry| entry.row.clone());
        let pull_request = self.deps.github.pull_request(worktree.id);
        Ok(WorktreeEntry {
            worktree,
            status: None,
            pull_request,
            diff_provenance: None,
        })
    }

    /// Phase 2 failed. Operational failures leave a `Failed` row for the
    /// user to inspect or remove; request errors (taken branch, bad ref)
    /// give the reservation back, as nothing happened that needs attention.
    async fn fail_create(
        &self,
        project: &Project,
        op: &CreateOp<'_>,
        mut row: Worktree,
        error: GitError,
    ) -> ServiceError {
        let request_error = matches!(
            error,
            GitError::BranchExists(_)
                | GitError::BranchInUse(_)
                | GitError::BadRef(_)
                | GitError::InvalidInput(_)
                | GitError::PathExists(_)
        );
        if request_error {
            let order = self.order_lock(row.project_id).await;
            let current = self
                .state
                .read()
                .get(row.id)
                .map_or_else(|| row.clone(), |entry| entry.row.clone());
            let group_change = self.plan_group_leave(&current);
            let mut cmds: Vec<WriteCmd> = group_change
                .as_ref()
                .map(super::groups::GroupChange::command)
                .into_iter()
                .collect();
            cmds.extend(op.cmd(OperationState::Failed, row.id));
            cmds.push(WriteCmd::DeleteWorktree(row.id));
            let stored = match self.deps.store.write(WriteCmd::Batch(cmds)).await {
                Ok(_) => true,
                Err(e) => {
                    tracing::error!(worktree = %row.id, error = %e, "could not release reserved worktree row");
                    false
                }
            };
            if stored && let Some(change) = &group_change {
                self.apply_group_change(change);
            }
            let empty = self.state.write().remove(row.id).is_some_and(|(_, e)| e);
            self.deps.bus.publish(EventBody::WorktreeRemoved {
                id: row.id,
                project: project.id,
            });
            if stored && let Some(change) = &group_change {
                self.publish_group_removals(change);
            }
            drop(order);
            if empty {
                self.drop_watcher(project.id).await;
            }
        } else {
            tracing::warn!(worktree = %row.id, error = %error, "worktree creation failed");
            row.state = WorktreeState::Failed {
                reason: error.to_string(),
            };
            let _order = self.order_lock(row.project_id).await;
            if let Err(e) = self.preserve_rank(&mut row).await {
                tracing::error!(worktree = %row.id, error = %e, "could not read the worktree rank before recording failure");
            }
            let current = self
                .state
                .read()
                .get(row.id)
                .map_or_else(|| row.clone(), |entry| entry.row.clone());
            let group_change = self.plan_group_leave(&current);
            let failed = Worktree {
                group: None,
                ..row.clone()
            };
            let stored = match self
                .deps
                .store
                .write(
                    op.batch(
                        OperationState::Failed,
                        &failed,
                        group_change
                            .as_ref()
                            .map(super::groups::GroupChange::command),
                    ),
                )
                .await
            {
                Ok(_) => true,
                Err(e) => {
                    tracing::error!(worktree = %row.id, error = %e, "could not persist failed worktree");
                    false
                }
            };
            let worktree_id = row.id;
            let settled = if stored { failed } else { row };
            let published = {
                let mut state = self.state.write();
                state.set_row(settled.clone());
                state
                    .get(settled.id)
                    .map_or(settled, |entry| entry.row.clone())
            };
            if stored && let Some(change) = &group_change {
                self.apply_group_change(change);
            }
            let published = self
                .state
                .read()
                .get(worktree_id)
                .map_or(published, |entry| entry.row.clone());
            self.deps
                .bus
                .publish(EventBody::WorktreeUpserted(published));
            if stored && let Some(change) = &group_change {
                self.publish_group_removals(change);
            }
        }
        map_git(error)
    }

    // ---- remove ---------------------------------------------------------

    /// Claims `id` for removal: marks it `busy` and `draining` (no new
    /// leases) in one critical section with the lease check, so a session
    /// cannot lease between the check and the mark.
    fn claim(
        self: &Arc<Self>,
        id: WorktreeId,
        force: bool,
    ) -> ServiceResult<(Busy, Draining, Worktree)> {
        let mut st = self.state.write();
        let entry = st.get_mut(id).ok_or_else(|| ServiceError::not_found(id))?;
        if entry.busy || (entry.draining && !force) {
            return Err(ServiceError::conflict(
                "worktree removal already in progress",
            ));
        }
        match entry.row.state {
            WorktreeState::Creating { .. } => {
                return Err(ServiceError::conflict("worktree is still being created"));
            }
            WorktreeState::Removing { .. } => {
                return Err(ServiceError::conflict(
                    "worktree removal already in progress",
                ));
            }
            WorktreeState::Ready | WorktreeState::Archived | WorktreeState::Failed { .. } => {}
        }
        if !force && entry.leases > 0 {
            // Refused: leave `draining` as the caller had it.
            return Err(ServiceError::conflict(format!(
                "worktree {} is in use by {} session{}; stop them or use force",
                entry.row.slug,
                entry.leases,
                if entry.leases == 1 { "" } else { "s" }
            )));
        }
        entry.busy = true;
        let clear = !std::mem::replace(&mut entry.draining, true);
        let row = entry.row.clone();
        drop(st);
        Ok((
            Busy {
                inner: Arc::clone(self),
                id,
            },
            Draining {
                inner: Arc::clone(self),
                id,
                clear,
            },
            row,
        ))
    }

    pub(super) async fn remove(self: &Arc<Self>, id: WorktreeId, force: bool) -> ServiceResult<()> {
        self.ready().await?;
        if let Some(e) = self.state.read().get(id)
            && e.row.origin.is_attached()
        {
            return Err(ServiceError::invalid(format!(
                "worktree {} is attached from your own repository and is never deleted by fleet; \
                 use detach to stop tracking it",
                e.row.slug
            )));
        }
        // Lease check + draining first, then the (slow) dirty check: a session
        // that starts meanwhile is refused instead of landing in a checkout
        // that is about to be trashed.
        let (_busy, _draining, row) = self.claim(id, force)?;
        let project = self.project(row.project_id).await?;
        if !force && matches!(row.state, WorktreeState::Ready) {
            self.refuse_if_dirty(&row).await?;
        }
        let order = self.order_lock(row.project_id).await;
        // A metadata write may have held the order lock when claim copied
        // the row. Preserve its publication before rewriting the whole row.
        let row = self
            .state
            .read()
            .get(id)
            .ok_or_else(|| ServiceError::not_found(id))?
            .row
            .clone();
        let mut removing = Worktree {
            state: WorktreeState::Removing {
                op: OperationId::new(),
            },
            ..row
        };
        self.preserve_rank(&mut removing).await?;
        self.deps
            .store
            .write(WriteCmd::UpsertWorktree(removing.clone()))
            .await?;
        removing = {
            let mut state = self.state.write();
            state.set_row(removing.clone());
            state.get(id).map_or(removing, |entry| entry.row.clone())
        };
        self.deps
            .bus
            .publish(EventBody::WorktreeUpserted(removing.clone()));
        drop(order);
        self.finish_removal(&project, &removing).await
    }

    /// Fresh `git status` (the cache may be stale): uncommitted work is
    /// never discarded without `force`.
    pub(super) async fn refuse_if_dirty(&self, row: &Worktree) -> ServiceResult<()> {
        match fleet_git::status(&self.deps.git, &row.path, Priority::Interactive).await {
            Ok(st) if st.is_dirty() => Err(ServiceError::conflict(format!(
                "worktree {} has uncommitted changes ({} staged, {} unstaged, {} untracked, \
                 {} conflicted); use force to remove it anyway",
                row.slug, st.staged, st.unstaged, st.untracked, st.conflicted
            ))),
            Ok(_) => Ok(()),
            // A checkout that is already gone has nothing to lose.
            Err(_) if !tokio::fs::try_exists(&row.path).await.unwrap_or(true) => Ok(()),
            Err(e) => Err(map_git(e)),
        }
    }

    /// Trash the checkout, reap it in the background, drop the row. The
    /// row is deleted rather than archived: the table stays proportional to
    /// live worktrees (the branch and its commits remain in the mirror).
    /// Replayable after a crash at any point.
    pub(super) async fn finish_removal(
        self: &Arc<Self>,
        project: &Project,
        row: &Worktree,
    ) -> ServiceResult<()> {
        // An attached checkout is the user's: nothing here may ever trash it,
        // whatever state its row claims to be in.
        if row.origin.is_attached() {
            return Err(ServiceError::invalid(format!(
                "worktree {} is attached from your own repository and is never deleted by fleet",
                row.slug
            )));
        }
        let ownership = self.owns_dir(project, row).await;
        self.finish_removal_with_ownership(project, row, ownership)
            .await
    }

    async fn finish_removal_with_ownership(
        self: &Arc<Self>,
        project: &Project,
        row: &Worktree,
        ownership: DirOwnership,
    ) -> ServiceResult<()> {
        #[cfg(windows)]
        if ownership == DirOwnership::Indeterminate {
            let reason = format!(
                "cannot verify ownership of worktree {} directory; retry removal",
                row.slug
            );
            self.mark_failed(row, reason.clone()).await;
            return Err(ServiceError::unavailable(reason));
        }
        self.scheduler.forget(&row.id);
        // Only the directory fleet allocated for this row is ever moved to
        // the trash; a row whose path points anywhere else (a hand-edited or
        // corrupt store) just loses its row.
        let trashed = if ownership == DirOwnership::Owned {
            worktree::trash_checkout(&row.path, &self.deps.paths.trash).await
        } else {
            tracing::warn!(
                path = %row.path.display(),
                worktree = %row.id,
                "worktree path is not the directory fleet allocated for it; leaving it in place"
            );
            Ok(None)
        };
        match trashed {
            Ok(Some(entry)) => {
                self.reaper.enqueue(entry);
            }
            Ok(None) => {}
            Err(GitError::InvalidInput(_)) => {
                // Not a linked worktree: the leftovers of a failed create.
                // `owns_dir` held above, so the directory is the one fleet
                // allocated for this row: clear it (otherwise its slug stays
                // blocked forever).
                match worktree::trash_path(&row.path, &self.deps.paths.trash).await {
                    Ok(Some(entry)) => {
                        self.reaper.enqueue(entry);
                    }
                    Ok(None) => {}
                    Err(e) => {
                        self.mark_failed(row, format!("removal failed: {e}")).await;
                        return Err(map_git(e));
                    }
                }
            }
            Err(e) => {
                self.mark_failed(row, format!("removal failed: {e}")).await;
                return Err(map_git(e));
            }
        }
        self.pruner.request(project.id, project.mirror_path.clone());
        let order = self.order_lock(row.project_id).await;
        let current = self
            .state
            .read()
            .get(row.id)
            .map_or_else(|| row.clone(), |entry| entry.row.clone());
        let group_change = self.plan_group_leave(&current);
        let mut cmds: Vec<WriteCmd> = group_change
            .as_ref()
            .map(super::groups::GroupChange::command)
            .into_iter()
            .collect();
        cmds.push(WriteCmd::DeleteWorktree(row.id));
        self.deps.store.write(WriteCmd::Batch(cmds)).await?;
        let empty = self.state.write().remove(row.id).is_some_and(|(_, e)| e);
        if let Some(change) = &group_change {
            self.apply_group_change(change);
        }
        self.deps.bus.publish(EventBody::WorktreeRemoved {
            id: row.id,
            project: project.id,
        });
        if let Some(change) = &group_change {
            self.publish_group_removals(change);
        }
        drop(order);
        if empty {
            // No worktrees left: stop watching so the mirror can be deleted
            // (a live watcher would recreate its `worktrees/` directory).
            self.drop_watcher(project.id).await;
        }
        Ok(())
    }

    /// Whether `row.path` is exactly the directory fleet allocates for this
    /// row: `<worktrees>/<project slug>/<slug>`.
    pub(super) async fn owns_dir(&self, project: &Project, row: &Worktree) -> DirOwnership {
        let root = &self.deps.paths.worktrees;
        let root = tokio::fs::canonicalize(root)
            .await
            .unwrap_or_else(|_| root.clone());
        let expected = root.join(project.slug.as_str()).join(row.slug.as_str());
        #[cfg(windows)]
        {
            let (row_probe, expected_probe) = tokio::join!(
                super::identity::ResolvedPath::resolve_async(&row.path),
                super::identity::ResolvedPath::resolve_async(&expected),
            );
            owns_dir_probes(&row_probe, &expected_probe)
        }
        #[cfg(not(windows))]
        {
            if row.path == expected {
                DirOwnership::Owned
            } else {
                DirOwnership::NotOwned
            }
        }
    }

    /// Persists and announces `Failed{reason}`.
    pub(super) async fn mark_failed(&self, row: &Worktree, reason: String) {
        self.mark_failed_with_group_leave(row, reason, false).await;
    }

    async fn mark_failed_with_group_leave(
        &self,
        row: &Worktree,
        reason: String,
        leave_group: bool,
    ) {
        let mut failed = Worktree {
            state: WorktreeState::Failed { reason },
            ..row.clone()
        };
        let _order = self.order_lock(failed.project_id).await;
        if let Err(e) = self.preserve_rank(&mut failed).await {
            tracing::error!(worktree = %row.id, error = %e, "could not read the worktree rank before recording failure");
            return;
        }
        let current = self
            .state
            .read()
            .get(row.id)
            .map_or_else(|| row.clone(), |entry| entry.row.clone());
        let group_change = leave_group
            .then(|| self.plan_group_leave(&current))
            .flatten();
        let persisted = if leave_group {
            Worktree {
                group: None,
                ..failed.clone()
            }
        } else {
            failed.clone()
        };
        let command = group_change.as_ref().map_or_else(
            || WriteCmd::UpsertWorktree(persisted.clone()),
            |change| {
                WriteCmd::Batch(vec![
                    change.command(),
                    WriteCmd::UpsertWorktree(persisted.clone()),
                ])
            },
        );
        let stored = match self.deps.store.write(command).await {
            Ok(_) => true,
            Err(e) => {
                // Still settle it in memory: a row left `Creating`/`Removing`
                // until a restart is worse than one the store has not caught up
                // with (the next write of the row or recovery persists it).
                tracing::error!(worktree = %row.id, error = %e, "could not persist failed worktree");
                false
            }
        };
        let settled = if stored { persisted } else { failed };
        let published = {
            let mut state = self.state.write();
            state.set_row(settled.clone());
            state
                .get(settled.id)
                .map_or(settled, |entry| entry.row.clone())
        };
        if stored && let Some(change) = &group_change {
            self.apply_group_change(change);
        }
        let published = self
            .state
            .read()
            .get(row.id)
            .map_or(published, |entry| entry.row.clone());
        self.deps
            .bus
            .publish(EventBody::WorktreeUpserted(published));
        if stored && let Some(change) = &group_change {
            self.publish_group_removals(change);
        }
    }

    // ---- crash recovery -------------------------------------------------

    /// Settles a row left `Creating`/`Removing` by a previous run. `admin` is
    /// the admin-dir name registered for the row's checkout path, if any.
    /// Returns `false` when another task is settling the row right now.
    pub(super) async fn recover_row(
        self: &Arc<Self>,
        project: &Project,
        id: WorktreeId,
        admin: Option<CompactString>,
    ) -> bool {
        let (_busy, row) = match self.claim_for_recovery(id) {
            Claimed::Yes(busy, row) => (busy, *row),
            Claimed::Busy => return false,
            Claimed::Settled => return true,
        };
        if row.origin.is_attached() {
            // Attached rows are never `Creating`/`Removing`; if one is, the
            // store is damaged. Recovery must not touch the user's checkout
            // (it neither discards nor trashes), so the row is left as is.
            tracing::warn!(worktree = %row.id, "attached worktree row in a transient state; leaving it alone");
            return true;
        }
        match row.state {
            WorktreeState::Creating { .. }
                if row.created_by.as_ref().is_some_and(|origin| {
                    origin.kind == fleet_core::model::CreationKind::Reuse
                }) =>
            {
                self.recover_reuse(project, row, admin).await;
            }
            WorktreeState::Creating { .. } => {
                let checked_out = tokio::fs::symlink_metadata(row.path.join(".git"))
                    .await
                    .is_ok();
                if let (Some(admin), true) = (admin, checked_out) {
                    let mut ready = Worktree {
                        state: WorktreeState::Ready,
                        ..row
                    };
                    let _order = self.order_lock(ready.project_id).await;
                    if let Err(e) = self.preserve_rank(&mut ready).await {
                        tracing::error!(worktree = %ready.id, error = %e, "recovery could not read the worktree rank");
                        return true;
                    }
                    if let Err(e) = self
                        .deps
                        .store
                        .write(WriteCmd::UpsertWorktree(ready.clone()))
                        .await
                    {
                        tracing::error!(worktree = %ready.id, error = %e, "recovery write failed");
                        return true;
                    }
                    let path_resolved =
                        super::identity::ResolvedPath::resolve_async(&ready.path).await;
                    let published = {
                        let mut st = self.state.write();
                        st.set_row(ready.clone());
                        st.rebind_owned_path(ready.id, path_resolved);
                        st.set_admin(ready.id, Some(admin));
                        st.get(ready.id)
                            .map_or_else(|| ready.clone(), |entry| entry.row.clone())
                    };
                    tracing::info!(worktree = %ready.id, "recovered interrupted create: checkout is complete");
                    self.deps
                        .bus
                        .publish(EventBody::WorktreeUpserted(published));
                } else {
                    self.discard_partial(project, &row).await;
                    self.mark_failed_with_group_leave(&row, "interrupted".to_owned(), true)
                        .await;
                    tracing::warn!(worktree = %row.id, "recovered interrupted create: marked failed");
                }
            }
            WorktreeState::Removing { .. } => {
                if let Err(e) = self.finish_removal(project, &row).await {
                    tracing::warn!(worktree = %row.id, error = %e.message, "could not finish interrupted removal");
                }
            }
            WorktreeState::Ready | WorktreeState::Archived | WorktreeState::Failed { .. } => {}
        }
        true
    }

    /// Settles `id` if a previous run left it `Creating`/`Removing`, waiting
    /// for a concurrent settler (boot recovery) if there is one. Used by a
    /// retried idempotent create, which must see the final state of the row
    /// its first attempt recorded.
    pub(super) async fn settle_interrupted(self: &Arc<Self>, id: WorktreeId) {
        let deadline = tokio::time::Instant::now() + SETTLE_WAIT;
        loop {
            let Some(row) = self.state.read().get(id).map(|e| e.row.clone()) else {
                return;
            };
            if !matches!(
                row.state,
                WorktreeState::Creating { .. } | WorktreeState::Removing { .. }
            ) {
                return;
            }
            let Ok(project) = self.project(row.project_id).await else {
                return;
            };
            let admin = match worktree::admin_for_path(&project.mirror_path, &row.path).await {
                Ok(admin) => admin,
                Err(e) => {
                    tracing::warn!(worktree = %id, error = %e, "could not look up admin dir");
                    None
                }
            };
            if self.recover_row(&project, id, admin).await
                || tokio::time::Instant::now() >= deadline
            {
                return;
            }
            tokio::time::sleep(SETTLE_POLL).await;
        }
    }

    /// Claims the *current* row of `id` for recovery, if it still needs it.
    fn claim_for_recovery(self: &Arc<Self>, id: WorktreeId) -> Claimed {
        let mut st = self.state.write();
        let Some(entry) = st.get_mut(id) else {
            return Claimed::Settled;
        };
        if !matches!(
            entry.row.state,
            WorktreeState::Creating { .. } | WorktreeState::Removing { .. }
        ) {
            return Claimed::Settled;
        }
        if entry.busy {
            return Claimed::Busy;
        }
        entry.busy = true;
        let row = entry.row.clone();
        drop(st);
        Claimed::Yes(
            Busy {
                inner: Arc::clone(self),
                id,
            },
            Box::new(row),
        )
    }

    /// Deletes what an interrupted create left behind, but only inside the
    /// `<project>/<slug>` directory this row owns.
    async fn discard_partial(&self, project: &Project, row: &Worktree) {
        let owned =
            !row.origin.is_attached() && self.owns_dir(project, row).await == DirOwnership::Owned;
        if owned && tokio::fs::symlink_metadata(&row.path).await.is_ok() {
            let path = row.path.clone();
            match tokio::task::spawn_blocking(move || std::fs::remove_dir_all(path)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::warn!(path = %row.path.display(), error = %e, "could not delete partial checkout");
                }
                Err(e) => tracing::warn!(error = %e, "partial checkout cleanup task failed"),
            }
        }
        self.pruner.request(project.id, project.mirror_path.clone());
    }
}

#[cfg(windows)]
fn owns_dir_probes(
    row: &super::identity::ResolvedPath,
    expected: &super::identity::ResolvedPath,
) -> DirOwnership {
    match super::identity::compare_dir_probes(row, expected) {
        super::identity::DirMatch::Same
            if matches!(row.probe(), super::identity::DirProbe::Live { .. }) =>
        {
            DirOwnership::Owned
        }
        super::identity::DirMatch::Indeterminate => DirOwnership::Indeterminate,
        _ => DirOwnership::NotOwned,
    }
}

#[cfg(test)]
#[cfg(windows)]
mod windows_tests {
    use fleet_core::model::{Worktree, WorktreeOrigin, WorktreeState};
    use fleet_protocol::error::ErrorCode;
    use fleet_store::WriteCmd;

    use super::super::identity::{DirProbe, ResolvedPath};
    use super::super::windows_tests::{
        ind_probe, live_probe, nf_probe, open_test_kernel, test_project, test_row,
        toggle_ascii_case, verbatim_form,
    };
    use super::DirOwnership;

    #[tokio::test]
    async fn owns_dir_requires_live_identity_and_preserves_indeterminate_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let kernel = open_test_kernel(tmp.path()).await;
        let inner = &kernel.worktrees.inner;
        let checkout = inner.owned_root.join("alpha").join("beta");
        std::fs::create_dir_all(&checkout).unwrap();

        let project = test_project(
            "alpha",
            tmp.path().join("src"),
            tmp.path().join("mirror.git"),
            None,
        );
        inner
            .deps
            .store
            .write(WriteCmd::UpsertProject(project.clone()))
            .await
            .unwrap();
        let base_row = test_row(
            project.id,
            "beta",
            toggle_ascii_case(&checkout),
            WorktreeOrigin::Owned,
        );
        for (path, want) in [
            (base_row.path.clone(), DirOwnership::Owned),
            (verbatim_form(&checkout), DirOwnership::Owned),
            (tmp.path().join("other"), DirOwnership::NotOwned),
        ] {
            let row = Worktree {
                path,
                ..base_row.clone()
            };
            assert_eq!(inner.owns_dir(&project, &row).await, want);
        }

        // Indeterminate ownership during removal returns a retryable Unavailable
        // error while leaving the durable row, index entry, and checkout intact.
        inner
            .deps
            .store
            .write(WriteCmd::UpsertWorktree(base_row.clone()))
            .await
            .unwrap();
        let res = ResolvedPath::resolve_async(&base_row.path).await;
        inner
            .state
            .write()
            .insert_resolved(base_row.clone(), res, None);
        let err = inner
            .finish_removal_with_ownership(&project, &base_row, DirOwnership::Indeterminate)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert!(checkout.exists());
        assert!(matches!(
            inner.state.read().get(base_row.id).map(|e| &e.row.state),
            Some(WorktreeState::Failed { .. })
        ));
        let stored = inner
            .deps
            .store
            .read({
                let id = base_row.id;
                move |conn| fleet_store::worktrees::get(conn, id)
            })
            .await
            .unwrap();
        assert!(stored.is_some());

        // Retrying once ownership resolves to Owned completes removal cleanly.
        inner
            .finish_removal_with_ownership(&project, &base_row, DirOwnership::Owned)
            .await
            .unwrap();
        assert!(!checkout.exists());
        assert!(inner.state.read().get(base_row.id).is_none());

        assert_eq!(
            inner.owns_dir(&project, &base_row).await,
            DirOwnership::NotOwned
        );
        let (l1, l2, nf, ind, timed_out) = (
            live_probe(r"C:\wt\a\b", 1),
            live_probe(r"C:\wt\a\B", 2),
            nf_probe(r"C:\wt\a\b"),
            ind_probe(r"C:\wt\a\b"),
            ResolvedPath::from_probe(
                r"C:\wt\a\b",
                DirProbe::Indeterminate(std::io::ErrorKind::TimedOut),
            ),
        );
        for (a, b, want) in [
            (&l1, &l1, DirOwnership::Owned),
            (&l2, &l1, DirOwnership::NotOwned),
            (&nf, &nf, DirOwnership::NotOwned),
            (&ind, &l1, DirOwnership::Indeterminate),
            (&l1, &ind, DirOwnership::Indeterminate),
            (&timed_out, &l1, DirOwnership::Indeterminate),
            (&l1, &timed_out, DirOwnership::Indeterminate),
        ] {
            assert_eq!(super::owns_dir_probes(a, b), want);
        }
        kernel.shutdown().await;
    }
}
